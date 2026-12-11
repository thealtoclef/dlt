import os
from datetime import datetime, timezone  # noqa: I251
from typing import Any, Dict, List

import pytest

import dlt
from dlt.common.schema.typing import TTableReferenceInline
from dlt.common.utils import uniq_id
from dlt.destinations.adapters import doris_adapter
from dlt.destinations.impl.doris.doris import DorisClient, DorisStagingReplaceJob
from dlt.destinations.impl.doris.stream_load import (
    StreamLoader,
    StreamLoadTerminalException,
    make_label,
)
from dlt.extract import DltResource
from dlt.helpers.dbt.reverse_etl import (
    ReverseEtlJob,
    ReverseEtlSpec,
    run_reverse_etl_job,
)

from tests.load.utils import DestinationTestConfiguration, destinations_configs
from tests.pipeline.utils import assert_load_info, load_table_counts, load_tables_to_dicts


def select_rows(pipeline: dlt.Pipeline, query: str) -> List[Any]:
    with pipeline.sql_client() as client:
        return [tuple(r) for r in client.execute_sql(query)]


def get_create_table(pipeline: dlt.Pipeline, table_name: str) -> str:
    with pipeline.sql_client() as client:
        return str(
            client.execute_sql(f"SHOW CREATE TABLE {client.make_qualified_table_name(table_name)}")[
                0
            ][1]
        )


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["doris"]),
    ids=lambda x: x.name,
)
def test_append_into_unique_table_upserts(destination_config: DestinationTestConfiguration) -> None:
    """Appends into a UNIQUE table replace rows by key, `hard_delete` applies only to merges."""
    pipeline = destination_config.setup_pipeline(f"doris_unique_{uniq_id()}", dev_mode=True)

    @dlt.resource(
        columns={"deleted": {"data_type": "bool", "hard_delete": True}},
        write_disposition="append",
    )
    def accounts(data: List[Dict[str, Any]]) -> Any:
        yield data

    def load(data: List[Dict[str, Any]]) -> None:
        resource = doris_adapter(accounts(data), table_model="unique", key_columns="id")
        assert_load_info(pipeline.run(resource, **destination_config.run_kwargs))

    load([{"id": 1, "name": "a", "deleted": False}, {"id": 2, "name": "b", "deleted": False}])
    load([{"id": 1, "name": "a2", "deleted": False}, {"id": 2, "name": "b", "deleted": True}])

    assert "UNIQUE KEY(`id`)" in get_create_table(pipeline, "accounts")
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            f"SELECT id, name FROM {client.make_qualified_table_name('accounts')} ORDER BY id"
        )
    assert [tuple(r) for r in rows] == [(1, "a2"), (2, "b")]


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["doris"]),
    ids=lambda x: x.name,
)
def test_table_layout_hints(destination_config: DestinationTestConfiguration) -> None:
    os.environ["DESTINATION__DORIS__JSON_TYPE"] = "json"
    pipeline = destination_config.setup_pipeline(f"doris_layout_{uniq_id()}", dev_mode=True)

    @dlt.resource(columns={"created_at": {"data_type": "timestamp"}, "doc": {"data_type": "json"}})
    def events() -> Any:
        yield [
            {"id": 1, "created_at": "2026-01-01T10:00:00Z", "doc": {"a": 1}, "note": "x"},
            {"id": 2, "created_at": "2026-02-01T10:00:00Z", "doc": {"a": 2}, "note": "y"},
        ]

    resource = doris_adapter(
        events,
        key_columns="id",
        auto_partition=("created_at", "month"),
        buckets=2,
        column_types={"note": "VARCHAR(16)"},
    )
    assert_load_info(pipeline.run(resource, **destination_config.run_kwargs))

    ddl = get_create_table(pipeline, "events")
    assert "DUPLICATE KEY(`id`, `created_at`)" in ddl
    assert "AUTO PARTITION BY RANGE" in ddl
    assert "`doc` json NULL" in ddl.lower() or "`doc` json" in ddl.lower()
    assert "varchar(16)" in ddl.lower()
    assert "BUCKETS 2" in ddl
    assert load_table_counts(pipeline, "events") == {"events": 2}
    # one partition per month
    with pipeline.sql_client() as client:
        partitions = client.execute_sql(
            f"SHOW PARTITIONS FROM {client.make_qualified_table_name('events')}"
        )
    assert len(partitions) == 2


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["doris"]),
    ids=lambda x: x.name,
)
def test_stream_load_label_is_idempotent(
    destination_config: DestinationTestConfiguration, tmp_path: Any
) -> None:
    pipeline = destination_config.setup_pipeline(f"doris_label_{uniq_id()}", dev_mode=True)
    assert_load_info(pipeline.run([{"id": 1}], table_name="items"))

    client: DorisClient
    with pipeline.destination_client() as client:  # type: ignore[assignment]
        database, table = client.sql_client.make_qualified_table_name_path("items", quote=False)
        file_path = os.path.join(tmp_path, "items.jsonl")
        with open(file_path, "w", encoding="utf-8") as f:
            f.write('{"id": 2, "_dlt_load_id": "x", "_dlt_id": "y"}\n')
        headers = {
            "format": "json",
            "read_json_by_line": "true",
            "label": make_label("test", uniq_id()),
        }
        loader = StreamLoader(client.config.credentials, 60)
        try:
            loader.load(database, table, file_path, headers)
            # a retried load with the same label does not load the file again
            loader.load(database, table, file_path, headers)
            with open(file_path, "w", encoding="utf-8") as f:
                f.write('{"id": "not a number", "_dlt_load_id": "x", "_dlt_id": "y"}\n')
            with pytest.raises(StreamLoadTerminalException):
                loader.load(
                    database,
                    table,
                    file_path,
                    {**headers, "label": make_label("test", uniq_id()), "strict_mode": "true"},
                )
        finally:
            loader.close()
    assert load_table_counts(pipeline, "items") == {"items": 2}


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["doris"]),
    ids=lambda x: x.name,
)
def test_reverse_etl_job_atomic_replace(
    destination_config: DestinationTestConfiguration,
    mocker: Any,
) -> None:
    """Runs a dbt reverse etl job that replaces a UNIQUE table with `INSERT OVERWRITE`."""
    os.environ["DESTINATION__REPLACE_STRATEGY"] = "staging-optimized"
    replace_spy = mocker.spy(DorisStagingReplaceJob, "generate_sql")
    pipeline = destination_config.setup_pipeline(f"doris_retl_{uniq_id()}", dev_mode=True)
    job = ReverseEtlJob(
        model_name="orders",
        unique_id="model.shop.orders",
        database="proj",
        schema="marts",
        identifier="orders",
        materialized="table",
        spec=ReverseEtlSpec(
            destination="doris",
            primary_key=["id"],
            adapter_args={"table_model": "unique"},
        ),
    )
    rows: List[Dict[str, Any]] = [{"id": i} for i in range(10)]

    def read_rows(job: ReverseEtlJob, row_filter: Any, incremental: Any) -> DltResource:
        return dlt.resource(list(rows), name="rows")

    assert_load_info(run_reverse_etl_job(job, pipeline=pipeline, reader=read_rows))
    assert load_table_counts(pipeline, "orders") == {"orders": 10}
    assert replace_spy.call_count == 1
    assert "UNIQUE KEY(`id`)" in get_create_table(pipeline, "orders")

    rows = rows[:6]
    assert_load_info(run_reverse_etl_job(job, pipeline=pipeline, reader=read_rows))
    assert load_table_counts(pipeline, "orders") == {"orders": 6}
    assert replace_spy.call_count == 2


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["doris"]),
    ids=lambda x: x.name,
)
def test_scd2_retires_reinserted_record_again(
    destination_config: DestinationTestConfiguration,
) -> None:
    """A record retired twice keeps the validity of its first version."""
    pipeline = destination_config.setup_pipeline(f"doris_scd2_{uniq_id()}", dev_mode=True)

    @dlt.resource(table_name="dim", write_disposition={"disposition": "merge", "strategy": "scd2"})
    def dim(rows: List[Dict[str, Any]]) -> Any:
        yield rows

    def load(rows: List[Dict[str, Any]], day: int) -> None:
        resource = dim(rows)
        resource.apply_hints(
            write_disposition={
                "disposition": "merge",
                "strategy": "scd2",
                "boundary_timestamp": datetime(2026, 1, day, tzinfo=timezone.utc),
            }
        )
        assert_load_info(pipeline.run(resource, **destination_config.run_kwargs))

    a, b = {"id": 1, "v": "a"}, {"id": 2, "v": "b"}
    load([a, b], 1)
    load([b], 2)
    load([a, b], 3)
    load([b], 4)
    rows = select_rows(
        pipeline,
        "SELECT _dlt_valid_from, _dlt_valid_to FROM"
        f" {pipeline.sql_client().make_qualified_table_name('dim')} WHERE id = 1 ORDER BY"
        " _dlt_valid_from",
    )
    assert [(r[0].day, r[1].day) for r in rows] == [(1, 2), (3, 4)]


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["doris"]),
    ids=lambda x: x.name,
)
def test_upsert_into_appended_tables(destination_config: DestinationTestConfiguration) -> None:
    """Upserts into `DUPLICATE` tables created by append replace rows and delete flagged rows,
    nested tables included."""
    pipeline = destination_config.setup_pipeline(f"doris_dup_{uniq_id()}", dev_mode=True)

    @dlt.resource(primary_key="id", columns={"deleted": {"data_type": "bool", "hard_delete": True}})
    def items(rows: List[Dict[str, Any]]) -> Any:
        yield rows

    # a root key links nested rows to their root rows after the switch to merge
    @dlt.source(root_key=True)
    def items_source(rows: List[Dict[str, Any]], write_disposition: Any) -> Any:
        resource = items(rows)
        resource.apply_hints(write_disposition=write_disposition)
        return resource

    def load(rows: List[Dict[str, Any]], write_disposition: Any) -> None:
        source = items_source(rows, write_disposition)
        assert_load_info(pipeline.run(source, **destination_config.run_kwargs))

    load(
        [
            {"id": 1, "v": "a", "deleted": False},
            {"id": 2, "v": "b", "deleted": False},
            {"id": 3, "v": "c", "deleted": False, "tags": ["w"]},
        ],
        "append",
    )
    assert "UNIQUE KEY" not in get_create_table(pipeline, "items")
    assert "UNIQUE KEY" not in get_create_table(pipeline, "items__tags")
    upsert = {"disposition": "merge", "strategy": "upsert"}
    rows = [
        {"id": 1, "v": "a2", "deleted": False, "tags": ["x", "y"]},
        {"id": 2, "v": "b", "deleted": True},
        {"id": 4, "v": "d", "deleted": False, "tags": ["v"]},
    ]
    # repeated upserts do not duplicate rows. like a merge, an unmatched deleted row is inserted
    for i in range(2):
        load(rows if i == 0 else [r for r in rows if not r["deleted"]], upsert)
        tables = load_tables_to_dicts(pipeline, "items", "items__tags")
        assert sorted((r["id"], r["v"]) for r in tables["items"]) == [
            (1, "a2"),
            (3, "c"),
            (4, "d"),
        ]
        assert sorted(r["value"] for r in tables["items__tags"]) == ["v", "w", "x", "y"]
    # a removed list element is deleted
    load([{"id": 1, "v": "a3", "deleted": False, "tags": ["x"]}], upsert)
    tables = load_tables_to_dicts(pipeline, "items", "items__tags")
    assert sorted(r["value"] for r in tables["items__tags"]) == ["v", "w", "x"]


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["doris"]),
    ids=lambda x: x.name,
)
def test_upsert_with_partition_in_key(destination_config: DestinationTestConfiguration) -> None:
    """The auto partition column joins the `UNIQUE KEY`, an upsert still keeps one row per
    primary key when the partition column changes."""
    pipeline = destination_config.setup_pipeline(f"doris_part_{uniq_id()}", dev_mode=True)

    @dlt.resource(
        primary_key="id",
        write_disposition={"disposition": "merge", "strategy": "upsert"},
        columns={"created_at": {"data_type": "timestamp"}},
    )
    def events(rows: List[Dict[str, Any]]) -> Any:
        yield rows

    def load(rows: List[Dict[str, Any]]) -> None:
        resource = doris_adapter(events(rows), auto_partition=("created_at", "month"))
        assert_load_info(pipeline.run(resource, **destination_config.run_kwargs))

    load([{"id": 1, "created_at": "2026-01-05T00:00:00Z", "v": "a"}])
    assert "UNIQUE KEY(`id`, `created_at`)" in get_create_table(pipeline, "events")
    load([{"id": 1, "created_at": "2026-02-05T00:00:00Z", "v": "b"}])
    rows = select_rows(
        pipeline, f"SELECT id, v FROM {pipeline.sql_client().make_qualified_table_name('events')}"
    )
    assert rows == [(1, "b")]


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["doris"]),
    ids=lambda x: x.name,
)
def test_ibis_window_without_order(destination_config: DestinationTestConfiguration) -> None:
    """Windows over a partition compile without a frame, which Doris rejects without ORDER BY."""
    ibis = pytest.importorskip("ibis")
    pipeline = destination_config.setup_pipeline(f"doris_ibis_{uniq_id()}", dev_mode=True)
    assert_load_info(
        pipeline.run(
            [{"id": 1}, {"id": 1}, {"id": 2}], table_name="items", **destination_config.run_kwargs
        )
    )
    items = pipeline.dataset().table("items").to_ibis()
    copies = items.mutate(copies=items.count().over(group_by="id"))
    numbered = items.mutate(rn=ibis.row_number().over(group_by="id"))
    assert sorted(copies.select("id", "copies").to_pyarrow().to_pylist(), key=str) == sorted(
        [{"id": 1, "copies": 2}, {"id": 1, "copies": 2}, {"id": 2, "copies": 1}], key=str
    )
    assert sorted(r["rn"] for r in numbered.to_pyarrow().to_pylist()) == [0, 0, 1]


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["doris"]),
    ids=lambda x: x.name,
)
def test_validate_data_quality(destination_config: DestinationTestConfiguration) -> None:
    pytest.importorskip("pointblank")
    from dlt.helpers.data_quality import read_validations, steps, validate

    pipeline = destination_config.setup_pipeline(f"doris_dq_{uniq_id()}", dev_mode=True)
    orders = [
        {"id": 1, "customer_id": 1, "status": "paid"},
        {"id": 2, "customer_id": 7, "status": "lost"},
        {"id": 2, "customer_id": 1, "status": None},
    ]
    assert_load_info(
        pipeline.run([{"id": 1}], table_name="customers", **destination_config.run_kwargs)
    )
    references: List[TTableReferenceInline] = [
        {"columns": ["customer_id"], "referenced_table": "customers", "referenced_columns": ["id"]}
    ]
    orders_resource = dlt.resource(orders, name="orders", references=references)
    assert_load_info(pipeline.run(orders_resource, **destination_config.run_kwargs))
    info = validate(
        pipeline,
        tables={
            "orders": (
                steps.rows_distinct(columns_subset=["id"])
                .col_vals_not_null(columns="status")
                .col_vals_in_set(columns="status", set=["paid", "new"])
                .col_vals_in_table(columns="customer_id", ref_table="customers", ref_column="id")
            )
        },
    )
    assert [(r["assertion_type"], r["n_failed"]) for r in info.results] == [
        ("rows_distinct", 2),
        ("col_vals_not_null", 1),
        ("col_vals_in_set", 2),
        ("col_vals_in_table", 1),
    ]
    assert len(read_validations(pipeline.dataset()).fetchall()) == 4

    # the derived reference step runs as a semi join in the destination
    info = validate(pipeline, include_schema_hints=True)
    assert [(r["step_name"], r["n_failed"]) for r in info.results] == [
        ("customer_id__references", 1)
    ]
