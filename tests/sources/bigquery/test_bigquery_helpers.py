import datetime  # noqa: I251
from decimal import Decimal
from typing import Any

import pytest

import dlt
from dlt.common.configuration.specs import GcpServiceAccountCredentials

pytest.importorskip("google.cloud.bigquery_storage")

from dlt.sources.bigquery import bigquery_resource, bigquery_source
from dlt.sources.bigquery.helpers import (
    coerce_cursor_value,
    format_literal,
    get_cursor_query_parameter,
    get_incremental_filter,
    get_query_parameter,
)


UTC = datetime.timezone.utc


def bind_incremental(incremental: dlt.sources.incremental[Any]) -> dlt.sources.incremental[Any]:
    """Returns `incremental` bound to a resource, as the source resources receive it."""
    bound = []

    @dlt.resource
    def items(cursor: dlt.sources.incremental[Any] = incremental) -> Any:
        bound.append(cursor)
        yield []

    list(items())
    return bound[0]


def test_format_literal() -> None:
    ts = datetime.datetime(2026, 1, 2, 3, 4, 5, 600000, tzinfo=UTC)
    assert format_literal(ts, "TIMESTAMP") == "TIMESTAMP '2026-01-02T03:04:05.600000+00:00'"
    assert format_literal(ts, "DATETIME") == "DATETIME '2026-01-02T03:04:05.600000'"
    assert format_literal(ts, "DATE") == "DATE '2026-01-02'"
    assert format_literal(datetime.date(2026, 1, 2), "DATE") == "DATE '2026-01-02'"
    # iso strings from config are coerced to the type of the column
    assert format_literal("2026-01-02", "DATE") == "DATE '2026-01-02'"
    assert format_literal("2026-01-02T03:04:05", "DATETIME") == "DATETIME '2026-01-02T03:04:05'"
    assert (
        format_literal("2026-01-02T10:04:05+07:00", "TIMESTAMP")
        == "TIMESTAMP '2026-01-02T03:04:05+00:00'"
    )
    assert format_literal(Decimal("1.50"), "NUMERIC") == "NUMERIC '1.50'"
    assert format_literal(10, "INT64") == "10"
    assert format_literal(1.5, "FLOAT64") == "1.5"
    assert format_literal(float("inf"), "FLOAT64") == "CAST('inf' AS FLOAT64)"
    assert format_literal(True, "BOOL") == "TRUE"
    assert format_literal("it's \\\n", "STRING") == "'it\\'s \\\\\\n'"
    with pytest.raises(ValueError, match="RECORD"):
        format_literal("x", "RECORD")


def test_incremental_filter() -> None:
    field_types = {"updated_at": "TIMESTAMP", "id": "INT64"}
    assert get_incremental_filter(None, field_types, format_literal) is None

    incremental = bind_incremental(
        dlt.sources.incremental(
            "updated_at",
            initial_value=datetime.datetime(2026, 1, 1, tzinfo=UTC),
            end_value=datetime.datetime(2026, 2, 1, tzinfo=UTC),
        )
    )
    assert (
        get_incremental_filter(incremental, field_types, format_literal)
        == "`updated_at` >= TIMESTAMP '2026-01-01T00:00:00+00:00' AND `updated_at` < TIMESTAMP"
        " '2026-02-01T00:00:00+00:00'"
    )

    incremental = bind_incremental(
        dlt.sources.incremental("id", initial_value=10, range_start="open")
    )
    assert get_incremental_filter(incremental, field_types, format_literal) == "`id` > 10"

    incremental = bind_incremental(
        dlt.sources.incremental(
            "id", initial_value=10, end_value=1, last_value_func=min, range_end="closed"
        )
    )
    assert (
        get_incremental_filter(incremental, field_types, format_literal)
        == "`id` <= 10 AND `id` >= 1"
    )

    # rows without a cursor value are kept or dropped by bigquery as incremental would
    incremental = bind_incremental(
        dlt.sources.incremental("id", initial_value=10, on_cursor_value_missing="include")
    )
    assert (
        get_incremental_filter(incremental, field_types, format_literal)
        == "(`id` >= 10) OR `id` IS NULL"
    )
    incremental = bind_incremental(dlt.sources.incremental("id", on_cursor_value_missing="exclude"))
    assert get_incremental_filter(incremental, field_types, format_literal) == "`id` IS NOT NULL"

    # custom last value functions are not pushed down
    incremental = bind_incremental(
        dlt.sources.incremental("id", initial_value=10, last_value_func=lambda v: max(v))
    )
    assert get_incremental_filter(incremental, field_types, format_literal) is None

    incremental = bind_incremental(dlt.sources.incremental("doc.id", initial_value=10))
    with pytest.raises(ValueError, match="not a top level column"):
        get_incremental_filter(incremental, field_types, format_literal)


def test_cursor_query_parameter() -> None:
    # a naive cursor value matches a TIMESTAMP column as UTC
    parameter = get_cursor_query_parameter("p", datetime.datetime(2026, 1, 1), "TIMESTAMP")
    assert parameter.type_ == "TIMESTAMP"
    assert parameter.value == datetime.datetime(2026, 1, 1, tzinfo=UTC)
    parameter = get_cursor_query_parameter("p", "2026-01-01", "DATE")
    assert (parameter.type_, parameter.value) == ("DATE", datetime.date(2026, 1, 1))
    parameter = get_cursor_query_parameter("p", 1, "INTEGER")
    assert (parameter.type_, parameter.value) == ("INT64", 1)
    assert coerce_cursor_value(1.5, "NUMERIC") == Decimal("1.5")


def test_query_parameter_types() -> None:
    assert get_query_parameter("p", True).type_ == "BOOL"
    assert get_query_parameter("p", 1).type_ == "INT64"
    assert get_query_parameter("p", 1.5).type_ == "FLOAT64"
    assert get_query_parameter("p", Decimal("1.5")).type_ == "BIGNUMERIC"
    assert get_query_parameter("p", datetime.datetime(2026, 1, 1, tzinfo=UTC)).type_ == "TIMESTAMP"
    assert get_query_parameter("p", datetime.datetime(2026, 1, 1)).type_ == "DATETIME"
    assert get_query_parameter("p", datetime.date(2026, 1, 1)).type_ == "DATE"
    assert get_query_parameter("p", "x").type_ == "STRING"


def test_bigquery_resource_factory() -> None:
    credentials = {"project_id": "proj"}
    table = bigquery_resource(
        "proj.ds.orders", primary_key="id", write_disposition="merge", credentials=credentials
    )
    assert table.name == "orders"
    assert table.write_disposition == "merge"
    assert table.compute_table_schema()["columns"]["id"]["primary_key"] is True

    query = bigquery_resource(
        "  with x as (select 1) select * from x", name="q", credentials=credentials
    )
    assert query.name == "q"


def test_bigquery_source_names_resources(monkeypatch: pytest.MonkeyPatch) -> None:
    class Table:
        def __init__(self, table_id: str, table_type: str) -> None:
            self.table_id = table_id
            self.table_type = table_type

    class Client:
        def list_tables(self, dataset_ref: str) -> Any:
            assert dataset_ref == "proj.ds"
            return [Table("orders", "TABLE"), Table("users", "TABLE"), Table("v", "VIEW")]

    monkeypatch.setattr("dlt.sources.bigquery.create_clients", lambda *args: (Client(), None))
    credentials = GcpServiceAccountCredentials()
    credentials.project_id = "proj"
    source = bigquery_source(dataset="ds", credentials=credentials)
    # views cannot be read with the storage read api
    assert list(source.resources) == ["orders", "users"]
