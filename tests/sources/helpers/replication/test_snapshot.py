from typing import Any, Dict, Iterator, List

import dlt
import pyarrow as pa
import pytest

from dlt.common.schema.typing import TTableSchemaColumns
from dlt.sources.helpers.replication import (
    add_dlt_row_columns,
    replication_columns,
    snapshot_table_resource,
)
from dlt.sources.helpers.replication import snapshot as snapshot_module

COLUMNS: TTableSchemaColumns = {
    "id": {"name": "id", "data_type": "bigint"},
    "name": {"name": "name", "data_type": "text"},
}


def test_add_dlt_row_columns() -> None:
    table = pa.table({"id": [1, 2, 3]})
    out = add_dlt_row_columns(table, "123.4")
    assert out.column_names == ["id", "_dlt_load_id", "_dlt_id"]
    assert out["_dlt_load_id"].to_pylist() == ["123.4"] * 3
    ids = out["_dlt_id"].to_pylist()
    assert len(set(ids)) == 3 and all(isinstance(i, str) and i for i in ids)
    assert not out.schema.field("_dlt_id").nullable
    # columns already present are left alone
    assert add_dlt_row_columns(out, "999").equals(out)


@pytest.fixture
def fake_connectorx(monkeypatch: pytest.MonkeyPatch) -> List[pa.Table]:
    batches: List[pa.Table] = []

    def read(conn: str, query: str, batch_size: int) -> Iterator[pa.Table]:
        yield from batches

    monkeypatch.setattr(snapshot_module, "read_connectorx_arrow", read)
    return batches


def _replication(rows: List[Dict[str, Any]]) -> Any:
    @dlt.resource(name="cdc", standalone=True)
    def cdc() -> Iterator[Any]:
        yield dlt.mark.with_hints(
            [],
            dlt.mark.make_hints(
                table_name="t",
                write_disposition="merge",
                columns={**COLUMNS, **replication_columns()},
                primary_key=["id"],
            ),
            create_table_variant=True,
        )
        yield dlt.mark.with_table_name(rows, "t")

    return cdc()


def test_snapshot_then_replication_same_table(fake_connectorx: List[pa.Table]) -> None:
    """Snapshot (Arrow) and replication (dicts) load into one table without pipeline config."""
    fake_connectorx.extend(
        [
            pa.table({"id": pa.array([1, 2], pa.int64()), "name": ["a", "b"]}),
            pa.table({"id": pa.array([3], pa.int64()), "name": ["c"]}),
        ]
    )
    pipeline = dlt.pipeline("snap_cdc", destination="duckdb", dev_mode=True)
    snapshot = snapshot_table_resource("conn", "s", "t", "SELECT", COLUMNS, "id", batch_size=2)

    info = pipeline.run(snapshot)
    snapshot_load_id = info.loads_ids[0]
    info = pipeline.run(
        _replication(
            [
                {"id": 2, "name": "B", "_dlt_lsn": 10},
                {
                    "id": 3,
                    "name": "c",
                    "_dlt_lsn": 11,
                    "_dlt_deleted_ts": "2026-01-01T00:00:00+00:00",
                },
                {"id": 4, "name": "d", "_dlt_lsn": 12},
            ]
        )
    )
    replication_load_id = info.loads_ids[0]

    with pipeline.sql_client() as client:
        rows = client.execute_sql("SELECT id, name, _dlt_load_id, _dlt_id FROM t ORDER BY id")
    assert [(r[0], r[1]) for r in rows] == [(1, "a"), (2, "B"), (4, "d")]
    assert [r[2] for r in rows] == [
        snapshot_load_id,
        replication_load_id,
        replication_load_id,
    ]
    assert len({r[3] for r in rows}) == 3

    columns = pipeline.default_schema.get_table_columns("t")
    assert columns["_dlt_id"]["unique"] and columns["_dlt_id"]["row_key"]
    assert not columns["_dlt_load_id"]["nullable"]


def test_snapshot_skipped_after_completion(fake_connectorx: List[pa.Table]) -> None:
    fake_connectorx.append(pa.table({"id": pa.array([1], pa.int64()), "name": ["a"]}))
    pipeline = dlt.pipeline("snap_once", destination="duckdb", dev_mode=True)

    @dlt.source
    def src() -> Any:
        return snapshot_table_resource("conn", "s", "t", "SELECT", COLUMNS, "id")

    pipeline.run(src())
    pipeline.run(src())
    with pipeline.sql_client() as client:
        assert client.execute_sql("SELECT count(*) FROM t")[0][0] == 1


def test_snapshot_with_parquet_normalizer_config(
    fake_connectorx: List[pa.Table],
) -> None:
    """Pipelines that already enable the Arrow dlt columns keep working."""
    fake_connectorx.append(pa.table({"id": pa.array([1, 2], pa.int64()), "name": ["a", "b"]}))
    dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = True
    dlt.config["normalize.parquet_normalizer.add_dlt_id"] = True
    try:
        pipeline = dlt.pipeline("snap_cfg", destination="duckdb", dev_mode=True)
        info = pipeline.run(snapshot_table_resource("conn", "s", "t", "SELECT", COLUMNS, "id"))
        with pipeline.sql_client() as client:
            rows = client.execute_sql("SELECT _dlt_load_id, _dlt_id FROM t")
        assert {r[0] for r in rows} == {info.loads_ids[0]}
        assert len({r[1] for r in rows}) == 2
    finally:
        dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = False
        dlt.config["normalize.parquet_normalizer.add_dlt_id"] = False


def test_snapshot_reader_lazy_arguments_and_reset() -> None:
    """`conn` and `query` are evaluated when the snapshot runs; `reset` reads again."""
    calls: List[Any] = []
    evaluated: List[str] = []

    def conn() -> str:
        evaluated.append("conn")
        return f"conn-{len(calls)}"

    def query() -> str:
        evaluated.append("query")
        return "SELECT 1"

    def reader(conn: str, query: str, batch_size: int) -> Iterator[pa.Table]:
        calls.append((conn, query, batch_size))
        yield pa.table({"id": pa.array([len(calls)], pa.int64()), "name": ["x"]})

    @dlt.source
    def src(reset: bool) -> Any:
        return snapshot_table_resource(
            conn, "s", "t", query, COLUMNS, "id", batch_size=5, reader=reader, reset=reset
        )

    pipeline = dlt.pipeline("snap_lazy", destination="duckdb", dev_mode=True)
    source = src(False)
    assert evaluated == []  # nothing runs when the resource is created
    pipeline.run(source)
    pipeline.run(src(False))  # completed: the reader is not called again
    pipeline.run(src(True))
    assert calls == [("conn-0", "SELECT 1", 5), ("conn-1", "SELECT 1", 5)]
    with pipeline.sql_client() as client:
        assert client.execute_sql("SELECT id FROM t ORDER BY id") == [(1,), (2,)]
