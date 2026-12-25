from contextlib import nullcontext
from typing import Any, Dict, Iterator, List, Optional, Tuple

import pyarrow as pa
import pytest

import dlt
from dlt.common.utils import uniq_id
from dlt.sources.helpers.replication.cdcx import (
    NativeReplication,
    is_initial_snapshot_pending,
    replication_resource,
)


TABLES = {"a": [[1, 2], [3, 4], [5]], "b": [[6], [7, 8]]}
"""Row ids of each snapshot chunk per table."""


def _make_batch(ids: List[int], op: str = "read", position: int = 1) -> pa.RecordBatch:
    return pa.RecordBatch.from_arrays(
        [
            pa.array(ids, pa.int64()),
            pa.array([op] * len(ids)),
            pa.array([position * 10**6] * len(ids), pa.timestamp("us", tz="UTC")),
            pa.array([position] * len(ids), pa.int64()),
            pa.array([[]] * len(ids), pa.list_(pa.string())),
        ],
        schema=pa.schema(
            [
                pa.field("id", pa.int64(), metadata={b"cdcx.identity": b"true"}),
                pa.field("_cdc_op", pa.string()),
                pa.field("_cdc_commit_ts", pa.timestamp("us", tz="UTC")),
                pa.field("_cdc_position", pa.int64()),
                pa.field("_cdc_unavailable", pa.list_(pa.string())),
            ]
        ),
    )


class FakeChanges:
    def __init__(self, items: List[Tuple[Tuple[str, str], pa.RecordBatch, str]], stop: str):
        self.items = items
        self.position: Optional[str] = stop

    def __iter__(self) -> Iterator[Tuple[Tuple[str, str], pa.RecordBatch, str]]:
        return iter(self.items)


class FakeCdcx:
    """Serves snapshot chunks and a change log as cdcx does."""

    def __init__(self) -> None:
        self.pipeline_name = "snapshot_chunks_" + uniq_id()
        self.log_position = 10
        self.changes: List[Tuple[int, str, int]] = []
        self.plans: List[str] = []
        self.chunks_read: List[Tuple[str, List[int]]] = []
        self.change_windows: List[Tuple[str, str]] = []

    def create_native(self, _connection: str, _snapshot: Optional[str]) -> NativeReplication:
        def plan_snapshot(table: Tuple[str, str], _position: str) -> List[Dict[str, Any]]:
            self.plans.append(table[1])
            return [{"table": list(table), "ids": ids} for ids in TABLES[table[1]]]

        def snapshot_chunk(chunk: Dict[str, Any], _position: str) -> Iterator[pa.RecordBatch]:
            self.chunks_read.append((chunk["table"][1], chunk["ids"]))
            yield _make_batch(chunk["ids"])

        def read_changes(
            tables: List[Tuple[str, str]], start: str, stop: str, _stored: Optional[str]
        ) -> FakeChanges:
            self.change_windows.append((start, stop))
            items = [
                (("public", "a"), _make_batch([row_id], op, position), str(position))
                for position, op, row_id in self.changes
                if int(start) < position <= int(stop)
            ]
            return FakeChanges(items, stop)

        return NativeReplication(
            lambda _: str(self.log_position),
            lambda _: str(self.log_position),
            plan_snapshot,
            snapshot_chunk,
            read_changes,
            lambda _: None,
        )


def _create_resource(cdcx: FakeCdcx, max_chunks: Optional[int], reset: bool = False) -> Any:
    return replication_resource(
        cdcx.create_native,
        "public",
        lambda _connection, _enrolled: sorted(TABLES),
        {},
        True,
        "merge",
        reset,
        lambda: nullcontext("connection"),
        max_snapshot_chunks_per_run=max_chunks,
    )


def _run(cdcx: FakeCdcx, max_chunks: Optional[int], resource: Any = None) -> dlt.Pipeline:
    if resource is None:
        resource = _create_resource(cdcx, max_chunks)
    pipeline = dlt.pipeline(cdcx.pipeline_name, destination="duckdb")
    load_info = pipeline.run(resource)
    assert not load_info.has_failed_jobs
    return pipeline


def _get_ids(pipeline: dlt.Pipeline, table: str) -> List[int]:
    with pipeline.sql_client() as client:
        return [row[0] for row in client.execute_sql(f"SELECT id FROM {table} ORDER BY id")]


def test_snapshot_resumes_from_pending_chunks() -> None:
    cdcx = FakeCdcx()
    pipeline = _run(cdcx, 2)
    assert cdcx.chunks_read == [("a", [1, 2]), ("a", [3, 4])]
    assert _get_ids(pipeline, "a") == [1, 2, 3, 4]
    state = pipeline.state["sources"][pipeline.default_schema_name]["resources"]["cdc"]
    assert state["position"] == "10"
    assert state["snapshot_chunks"]["a"] == [{"table": ["public", "a"], "ids": [5]}]
    assert cdcx.change_windows == []

    # rows change while the snapshot is in progress
    cdcx.changes = [(11, "update", 1), (12, "delete", 3)]
    cdcx.log_position = 12
    pipeline = _run(cdcx, 2)
    assert cdcx.chunks_read[2:] == [("a", [5]), ("b", [6])]
    assert _get_ids(pipeline, "b") == [6]
    assert cdcx.change_windows == []

    pipeline = _run(cdcx, 2)
    assert cdcx.chunks_read[4:] == [("b", [7, 8])]
    # each table is planned once, changes are read from the position of the first run
    assert cdcx.plans == ["a", "b"]
    assert cdcx.change_windows == [("10", "12")]
    assert _get_ids(pipeline, "a") == [1, 2, 4, 5]
    assert _get_ids(pipeline, "b") == [6, 7, 8]
    state = pipeline.state["sources"][pipeline.default_schema_name]["resources"]["cdc"]
    assert state["position"] == "12"
    assert "snapshot_chunks" not in state

    # snapshots are not repeated
    _run(cdcx, 2)
    assert len(cdcx.chunks_read) == 5


def test_snapshot_stops_before_planning_next_table() -> None:
    cdcx = FakeCdcx()
    pipeline = _run(cdcx, 3)
    assert cdcx.plans == ["a"]
    assert is_initial_snapshot_pending(pipeline)
    pipeline = _run(cdcx, 3)
    assert cdcx.plans == ["a", "b"]
    assert _get_ids(pipeline, "b") == [6, 7, 8]
    assert cdcx.change_windows == [("10", "10")]


def test_snapshot_without_chunk_limit_completes_in_one_run() -> None:
    cdcx = FakeCdcx()
    pipeline = _run(cdcx, None)
    assert len(cdcx.chunks_read) == 5
    assert _get_ids(pipeline, "a") == [1, 2, 3, 4, 5]
    assert cdcx.change_windows == [("10", "10")]
    state = pipeline.state["sources"][pipeline.default_schema_name]["resources"]["cdc"]
    assert "snapshot_chunks" not in state


def test_max_snapshot_chunks_per_run_must_be_positive() -> None:
    with pytest.raises(ValueError):
        replication_resource(
            FakeCdcx().create_native,
            "public",
            lambda _connection, _enrolled: [],
            {},
            True,
            "merge",
            False,
            lambda: nullcontext("connection"),
            max_snapshot_chunks_per_run=0,
        )


def test_loop_runs_until_snapshot_completes() -> None:
    cdcx = FakeCdcx()
    runs = 0
    while True:
        pipeline = _run(cdcx, 1)
        runs += 1
        if not is_initial_snapshot_pending(pipeline):
            break
    assert runs == 5
    assert _get_ids(pipeline, "a") == [1, 2, 3, 4, 5]
    assert _get_ids(pipeline, "b") == [6, 7, 8]
    assert cdcx.change_windows == [("10", "10")]


def test_split_reset_snapshots_all_tables_again() -> None:
    cdcx = FakeCdcx()
    _run(cdcx, None)
    assert len(cdcx.chunks_read) == 5

    # the reset run stops inside table a, a new resource without reset continues
    cdcx.log_position = 20
    pipeline = _run(cdcx, 2, _create_resource(cdcx, 2, reset=True))
    assert cdcx.chunks_read[5:] == [("a", [1, 2]), ("a", [3, 4])]
    assert is_initial_snapshot_pending(pipeline)
    while is_initial_snapshot_pending(pipeline):
        pipeline = _run(cdcx, 2)
    assert cdcx.chunks_read[7:] == [("a", [5]), ("b", [6]), ("b", [7, 8])]
    # changes are read from the reset position
    assert cdcx.change_windows[-1] == ("20", "20")


def test_snapshot_pending_of_renamed_resource() -> None:
    cdcx = FakeCdcx()
    resource = _create_resource(cdcx, 1).with_name("orders")
    pipeline = _run(cdcx, 1, resource)
    assert "orders" in pipeline.state["sources"][pipeline.default_schema_name]["resources"]
    assert is_initial_snapshot_pending(pipeline)


@pytest.mark.parametrize("refresh", ["drop_sources", "drop_resources", "drop_data"])
def test_refresh_takes_snapshot_again(refresh: str) -> None:
    cdcx = FakeCdcx()
    _run(cdcx, None)
    assert len(cdcx.chunks_read) == 5

    pipeline = dlt.pipeline(cdcx.pipeline_name, destination="duckdb")
    load_info = pipeline.run(_create_resource(cdcx, None), refresh=refresh)  # type: ignore[arg-type]
    assert not load_info.has_failed_jobs
    assert len(cdcx.chunks_read) == 10
    assert _get_ids(pipeline, "a") == [1, 2, 3, 4, 5]
    assert _get_ids(pipeline, "b") == [6, 7, 8]


@pytest.mark.parametrize("refresh", [None, "drop_resources"], ids=["no-refresh", "drop-resources"])
def test_legacy_snapshot_markers_in_source_state(refresh: Optional[str]) -> None:
    cdcx = FakeCdcx()
    pipeline = _run(cdcx, None)
    # store the completed snapshots as older versions did
    with pipeline.managed_state() as state:
        source_state = state["sources"][pipeline.default_schema_name]
        del source_state["resources"]["cdc"]["snapshots_completed"]
        source_state["snapshots_completed_public_a"] = True
        source_state["snapshots_completed_public_b"] = True

    load_info = pipeline.run(_create_resource(cdcx, None), refresh=refresh)  # type: ignore[arg-type]
    assert not load_info.has_failed_jobs
    # markers are honored while the position is kept and moved into the resource state
    assert len(cdcx.chunks_read) == (5 if refresh is None else 10)
    assert _get_ids(pipeline, "a") == [1, 2, 3, 4, 5]
    source_state = pipeline.state["sources"][pipeline.default_schema_name]
    assert "snapshots_completed_public_a" not in source_state
    assert source_state["resources"]["cdc"]["snapshots_completed"] == ["a", "b"]
