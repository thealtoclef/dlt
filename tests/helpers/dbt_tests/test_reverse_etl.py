import json
import os
from typing import Any, Dict

import pytest

import dlt
from dlt.extract import DltResource
from dlt.helpers.dbt.reverse_etl import (
    ReverseEtlJob,
    ReverseEtlSpecError,
    generate_exposures,
    get_model_reader,
    get_reverse_etl_jobs,
    load_manifest,
    main,
    parse_reverse_etl_specs,
    read_model_with_sql_database,
    render_template,
    run_reverse_etl_job,
)


def make_node(
    name: str,
    reverse_etl: Any,
    materialized: str = "table",
    tags: Any = None,
) -> Dict[str, Any]:
    return {
        "resource_type": "model",
        "name": name,
        "unique_id": f"model.shop.{name}",
        "database": "proj",
        "schema": "marts",
        "alias": name,
        "tags": tags or [],
        "config": {"materialized": materialized, "meta": {"reverse_etl": reverse_etl}},
    }


@pytest.fixture
def manifest() -> Dict[str, Any]:
    nodes = [
        make_node(
            "orders",
            [
                {
                    "destination": "doris",
                    "write_disposition": "append",
                    "primary_key": ["order_id"],
                    "incremental": {"cursor_path": "updated_at"},
                    "engine": "dlt",
                    "engine_args": {"schedule": "@hourly"},
                    "adapter_args": {
                        "table_model": "unique",
                        "auto_partition": ["created_at", "day"],
                        "buckets": "auto",
                        "column_types": {"note": "VARCHAR(256)"},
                    },
                }
            ],
            tags=["hourly"],
        ),
        make_node(
            "customers",
            [
                {
                    "destination": "postgres",
                    "primary_key": ["id"],
                    "row_filter": "updated_at >= '{{ data_interval_start }}'",
                }
            ],
            materialized="view",
        ),
        make_node("plain", None),
    ]
    nodes.append({"resource_type": "test", "name": "t", "unique_id": "test.shop.t"})
    return {"nodes": {n["unique_id"]: n for n in nodes}}


def test_parse_specs_rejects_unknown_fields() -> None:
    node = make_node("x", [{"destination": "doris", "not_a_field": 1}])
    with pytest.raises(ReverseEtlSpecError, match="not_a_field"):
        parse_reverse_etl_specs(node)
    with pytest.raises(ReverseEtlSpecError, match="destination"):
        parse_reverse_etl_specs(make_node("x", [{"primary_key": ["id"]}]))
    # a single mapping is accepted as a list of one block
    assert len(parse_reverse_etl_specs(make_node("x", {"destination": "doris"}))) == 1
    assert parse_reverse_etl_specs(make_node("x", None)) == []


def test_select_jobs(manifest: Dict[str, Any]) -> None:
    assert [j.model_name for j in get_reverse_etl_jobs(manifest)] == ["orders", "customers"]
    assert [j.model_name for j in get_reverse_etl_jobs(manifest, ["tag:hourly"])] == ["orders"]
    assert [j.model_name for j in get_reverse_etl_jobs(manifest, ["model.shop.customers"])] == [
        "customers"
    ]
    assert [j.model_name for j in get_reverse_etl_jobs(manifest, engine="dlt")] == ["orders"]
    assert [j.model_name for j in get_reverse_etl_jobs(manifest, destination="postgres")] == [
        "customers"
    ]
    assert [j.model_name for j in get_reverse_etl_jobs(manifest, ["customers"])] == ["customers"]


def test_job_plan(manifest: Dict[str, Any]) -> None:
    orders, customers = get_reverse_etl_jobs(manifest)

    plan = orders.get_plan()
    assert plan["source"] == "proj.marts.orders"
    assert plan["row_filter"] is None
    assert plan["incremental"] == {"cursor_path": "updated_at"}
    assert plan["write_disposition"] == "append"
    assert plan["replace_strategy"] is None
    assert plan["adapter_args"]["table_model"] == "unique"
    assert plan["dataset_name"] == "marts"
    assert plan["table_name"] == "orders"

    plan = customers.get_plan({"data_interval_start": "2026-01-01"})
    assert plan["row_filter"] == "updated_at >= '2026-01-01'"
    assert plan["write_disposition"] == "replace"
    assert plan["replace_strategy"] == "staging-optimized"
    # full refresh drops the filter
    assert customers.get_plan(full_refresh=True)["row_filter"] is None
    # full refresh replaces a table that is appended to, without the cursor
    plan = orders.get_plan(full_refresh=True)
    assert plan["write_disposition"] == "replace"
    assert plan["replace_strategy"] == "staging-optimized"
    assert plan["incremental"] is None
    assert orders.get_incremental(full_refresh=True) is None


def test_write_disposition() -> None:
    merge = {"disposition": "merge", "strategy": "upsert"}
    node = make_node(
        "x",
        [
            {
                "destination": "duckdb",
                "write_disposition": merge,
                "primary_key": ["id"],
                "incremental": {"cursor_path": "updated_at", "lag": 3600},
            },
            {"destination": "duckdb", "replace_strategy": "insert-from-staging"},
            # scd2 does not need a primary key
            {"destination": "duckdb", "write_disposition": {**merge, "strategy": "scd2"}},
        ],
    )
    merge_job, replace_job, _ = get_reverse_etl_jobs({"nodes": {"x": node}})
    assert merge_job.get_write_disposition() == merge
    assert merge_job.get_replace_strategy() is None
    assert merge_job.get_incremental().lag == 3600
    assert replace_job.get_replace_strategy() == "insert-from-staging"


@pytest.mark.parametrize(
    "block,error",
    [
        ({"write_disposition": "delete"}, "delete"),
        ({"incremental": {"cursor_path": "updated_at"}}, "new rows only"),
        ({"write_disposition": {"disposition": "merge"}}, "needs `primary_key`"),
        ({"loader_file_format": "xlsx"}, "xlsx"),
        ({"replace_strategy": "swap"}, "swap"),
        ({"write_disposition": "append", "incremental": {"lag": 1}}, "needs `cursor_path`"),
        ({"write_disposition": "append", "incremental": {"cursor_path": "a", "x": 1}}, "x"),
    ],
    ids=[
        "unknown_disposition",
        "incremental_with_replace",
        "merge_without_key",
        "unknown_file_format",
        "unknown_replace_strategy",
        "incremental_without_cursor",
        "unknown_incremental_argument",
    ],
)
def test_reject_invalid_spec(block: Dict[str, Any], error: str) -> None:
    with pytest.raises(ReverseEtlSpecError, match=error):
        parse_reverse_etl_specs(make_node("x", [{"destination": "doris", **block}]))


def read_rows(job: ReverseEtlJob, row_filter: Any, incremental: Any) -> DltResource:
    return dlt.resource([{"order_id": 1}], name="rows")


def test_create_resource_applies_adapter_args(manifest: Dict[str, Any]) -> None:
    orders = get_reverse_etl_jobs(manifest)[0]
    resource = orders.create_resource(read_rows)
    assert resource.name == "orders"
    schema = resource.compute_table_schema()
    assert schema["write_disposition"] == "append"
    assert schema["columns"]["order_id"]["primary_key"] is True
    assert schema["x-doris-table-model"] == "unique"  # type: ignore[typeddict-item]
    assert schema["x-doris-partition"] == {  # type: ignore[typeddict-item]
        "auto": "created_at",
        "unit": "day",
    }
    assert schema["x-doris-buckets"] == "auto"  # type: ignore[typeddict-item]
    assert schema["columns"]["note"]["x-doris-type"] == "VARCHAR(256)"  # type: ignore[typeddict-item]


@pytest.mark.parametrize(
    "block,error",
    [
        ({"destination": "doris", "adapter_args": {"hash_columns": ["id"]}}, "hash_columns"),
        ({"destination": "doris", "adapter_args": {"table_model": "aggregate"}}, "aggregate"),
        ({"destination": "duckdb", "adapter_args": {"table_model": "unique"}}, "has no adapter"),
    ],
    ids=["unknown_argument", "invalid_value", "no_adapter"],
)
def test_create_resource_rejects_adapter_args(block: Dict[str, Any], error: str) -> None:
    job = get_reverse_etl_jobs({"nodes": {"x": make_node("x", [block])}})[0]
    with pytest.raises(ReverseEtlSpecError, match=error):
        job.create_resource(read_rows)


def test_create_resource_without_adapter_args(manifest: Dict[str, Any]) -> None:
    customers = get_reverse_etl_jobs(manifest)[1]
    resource = customers.create_resource(read_rows, {"data_interval_start": "2026-01-01"})
    assert resource.compute_table_schema()["write_disposition"] == "replace"
    assert "x-doris-table-model" not in resource.compute_table_schema()


def test_model_readers() -> None:
    assert get_model_reader("sql_database") is read_model_with_sql_database
    assert get_model_reader(read_rows) is read_rows
    with pytest.raises(ValueError, match="unknown_reader"):
        get_model_reader("unknown_reader")


def test_render_template() -> None:
    assert render_template("WHERE x = 1", {}) == "WHERE x = 1"
    assert render_template("WHERE d = '{{ ds }}'", {"ds": "2026-01-01"}) == "WHERE d = '2026-01-01'"
    with pytest.raises(Exception):
        render_template("WHERE d = '{{ missing }}'", {})


def test_generate_exposures(manifest: Dict[str, Any]) -> None:
    exposures = generate_exposures(get_reverse_etl_jobs(manifest), {"name": "data"})
    assert exposures["version"] == 2
    assert [e["depends_on"] for e in exposures["exposures"]] == [
        ["ref('orders')"],
        ["ref('customers')"],
    ]
    assert exposures["exposures"][0]["name"] == "reverse_etl__doris__marts__orders"
    assert exposures["exposures"][0]["meta"]["pipeline_name"] == "reverse_etl__doris__marts__orders"


def test_cli_dry_run(
    manifest: Dict[str, Any], tmp_path: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    manifest_path = os.path.join(tmp_path, "manifest.json")
    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(manifest, f)
    assert load_manifest(manifest_path) == manifest

    assert (
        main(
            [
                "--manifest",
                manifest_path,
                "--dry-run",
                "--select",
                "customers",
                "--var",
                "data_interval_start=2026-02-01",
            ]
        )
        == 0
    )
    plan = json.loads(capsys.readouterr().out.strip())
    assert plan["row_filter"] == "updated_at >= '2026-02-01'"

    assert main(["--manifest", manifest_path, "--exposures", "data"]) == 0
    assert "ref('orders')" in capsys.readouterr().out

    # variables must be key=value
    with pytest.raises(SystemExit):
        main(["--manifest", manifest_path, "--dry-run", "--var", "data_interval_start"])

    # an invalid block is reported without a traceback
    manifest["nodes"]["model.shop.orders"]["config"]["meta"]["reverse_etl"][0][
        "loader_file_format"
    ] = "xlsx"
    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(manifest, f)
    assert main(["--manifest", manifest_path, "--dry-run"]) == 2
    assert "xlsx" in capsys.readouterr().err


def test_run_jobs_from_sql_database(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """Copies models of a SQLite warehouse to duckdb with the `sql_database` reader."""
    sa = pytest.importorskip("sqlalchemy")
    pytest.importorskip("duckdb")
    warehouse_url = f"sqlite:///{os.path.join(tmp_path, 'warehouse.db')}"
    monkeypatch.setenv("SOURCES__SQL_DATABASE__CREDENTIALS", warehouse_url)
    engine = sa.create_engine(warehouse_url)

    def execute(*statements: str) -> None:
        with engine.begin() as conn:
            for statement in statements:
                conn.execute(sa.text(statement))

    execute(
        "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, status TEXT, updated_at INTEGER)",
        "INSERT INTO orders VALUES (1, 'new', 1), (2, 'draft', 2), (3, 'paid', 3)",
    )
    orders_block = {
        "destination": "duckdb",
        "write_disposition": {"disposition": "merge", "strategy": "upsert"},
        "primary_key": ["order_id"],
        "incremental": {"cursor_path": "updated_at"},
        "row_filter": "status != '{{ skipped_status }}'",
    }
    nodes = [
        make_node("orders", [orders_block]),
        make_node("statuses", [{"destination": "duckdb", "columns": ["status"]}]),
    ]
    for node in nodes:
        node["schema"] = "main"
    orders, statuses = get_reverse_etl_jobs({"nodes": {n["unique_id"]: n for n in nodes}})
    assert statuses.identifier == "statuses"
    execute("CREATE VIEW statuses AS SELECT DISTINCT status FROM orders")

    def run(job: ReverseEtlJob) -> dlt.Pipeline:
        pipeline = dlt.pipeline(
            job.pipeline_name,
            destination=dlt.destinations.duckdb(os.path.join(tmp_path, "out.duckdb")),
            dataset_name=job.dataset_name,
            pipelines_dir=os.path.join(tmp_path, "pipelines"),
        )
        run_reverse_etl_job(job, pipeline=pipeline, template_vars={"skipped_status": "draft"})
        return pipeline

    def select_rows(pipeline: dlt.Pipeline, table_name: str, *columns: str) -> Any:
        return sorted(pipeline.dataset().table(table_name).select(*columns).fetchall())

    pipeline = run(orders)
    assert select_rows(pipeline, "orders", "order_id", "status") == [(1, "new"), (3, "paid")]
    execute(
        "UPDATE orders SET status = 'paid', updated_at = 4 WHERE order_id = 1",
        "INSERT INTO orders VALUES (4, 'new', 5)",
    )
    pipeline = run(orders)
    assert select_rows(pipeline, "orders", "order_id", "status") == [
        (1, "paid"),
        (3, "paid"),
        (4, "new"),
    ]

    pipeline = run(statuses)
    assert select_rows(pipeline, "statuses", "status") == [("draft",), ("new",), ("paid",)]
    # an empty model empties the destination table
    execute("DELETE FROM orders")
    run(statuses)
    assert select_rows(pipeline, "statuses", "status") == []
