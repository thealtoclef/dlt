"""JSON column flattening (`x-json-flatten` hints) of Arrow items.

Arrow items must produce the same tables, columns, types and values as Python objects with the
same JSON, so both kinds of items can load into one table.
"""

from typing import Any, Dict, Iterator, List, Optional, Tuple

import pyarrow as pa
import pytest

import dlt
from dlt.common import json, pendulum
from dlt.common.destination import TLoaderFileFormat
from dlt.common.schema.typing import TColumnSchema, TSimpleRegex, TTableSchemaColumns
from dlt.common.schema.utils import new_table
from dlt.normalize.items_normalizers.arrow import ArrowItemsNormalizer
from dlt.pipeline.exceptions import PipelineStepFailed

TABLE = "t"

# JSON documents as stored in a database column
DOCS: List[Optional[str]] = [
    '{"a": {"b": 1, "c": {"d": true}}, "s": "x", "f": 1.5, "n": null}',
    '{"a": {"b": 2}, "s": "y", "ts": "2026-01-01T00:00:00Z"}',
    # type change of `a.b` creates a variant column
    '{"a": {"b": "two"}, "s": "z"}',
    None,
    # roots that are not objects are not expanded
    "[1, 2]",
    "7",
    "{}",
]


def _columns(**hints: Any) -> TTableSchemaColumns:
    doc: TColumnSchema = {"name": "doc", "data_type": "json", "x-json-flatten": True}
    doc.update(hints)  # type: ignore[typeddict-item]
    return {"id": {"name": "id", "data_type": "bigint"}, "doc": doc}


def _arrow_resource(
    batches: List[List[Tuple[int, Optional[str]]]], columns: TTableSchemaColumns, **kwargs: Any
) -> Any:
    @dlt.resource(name=TABLE, columns=columns, **kwargs)
    def arrow_items() -> Iterator[pa.Table]:
        for batch in batches:
            yield pa.table(
                {
                    "id": pa.array([row[0] for row in batch], pa.int64()),
                    "doc": pa.array([row[1] for row in batch], pa.string()),
                }
            )

    return arrow_items


def _object_resource(
    rows: List[Tuple[int, Any]], columns: TTableSchemaColumns, **kwargs: Any
) -> Any:
    @dlt.resource(name=TABLE, columns=columns, **kwargs)
    def object_items() -> Iterator[List[Dict[str, Any]]]:
        yield [{"id": id_, "doc": doc} for id_, doc in rows]

    return object_items


def _shape(pipeline: dlt.Pipeline) -> Dict[str, Dict[str, Any]]:
    """Tables and their user columns with data type and variant flag."""
    return {
        table["name"]: {
            col_name: (col.get("data_type"), col.get("variant", False))
            for col_name, col in table["columns"].items()
            if not col_name.startswith("_dlt")
        }
        for table in pipeline.default_schema.data_tables()
    }


def _rows(pipeline: dlt.Pipeline) -> List[Dict[str, Any]]:
    """Rows of the table with JSON values parsed and nulls removed, ordered by id."""
    columns = pipeline.default_schema.get_table_columns(TABLE)
    names = [name for name in columns if not name.startswith("_dlt")]
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            f"SELECT {', '.join(names)} FROM {client.make_qualified_table_name(TABLE)} ORDER BY id"
        )
    result = []
    for row in rows:
        record = {}
        for name, value in zip(names, row):
            if value is None:
                continue
            if columns[name]["data_type"] == "json" and isinstance(value, str):
                value = json.loads(value)
            record[name] = value
        result.append(record)
    return result


def _pipeline(name: str, **kwargs: Any) -> dlt.Pipeline:
    return dlt.pipeline(pipeline_name=name, destination="duckdb", dev_mode=True, **kwargs)


@pytest.mark.parametrize(
    "hints",
    [
        {},
        {"x-json-keep-original": True},
        {"x-json-flatten": ["a.b", "s"]},
        {"x-json-flatten-force-string": True},
        {"x-json-flatten-max-depth": 1},
    ],
    ids=["all", "keep_original", "paths", "force_string", "max_depth"],
)
@pytest.mark.parametrize("loader_file_format", ["parquet", "insert_values"])
def test_arrow_flatten_same_as_objects(
    hints: Dict[str, Any], loader_file_format: TLoaderFileFormat
) -> None:
    columns = _columns(**hints)
    rows = list(enumerate(DOCS))

    p_objects = _pipeline("objects")
    p_objects.run(_object_resource(rows, columns), loader_file_format=loader_file_format)
    p_arrow = _pipeline("arrow")
    # several batches: columns of later batches are added to earlier rows as nulls
    p_arrow.run(
        _arrow_resource([rows[:2], rows[2:]], columns), loader_file_format=loader_file_format
    )

    assert _shape(p_arrow) == _shape(p_objects)
    assert _rows(p_arrow) == _rows(p_objects)


def test_arrow_flatten_values_and_types() -> None:
    """Pins the result so the parity test above cannot pass with both paths broken."""
    p = _pipeline("pinned")
    p.run(_arrow_resource([list(enumerate(DOCS))], _columns()))

    assert _shape(p)[TABLE] == {
        "id": ("bigint", False),
        "doc": ("json", False),
        "doc__a__b": ("bigint", False),
        "doc__a__b__v_text": ("text", True),
        "doc__a__c__d": ("bool", False),
        "doc__s": ("text", False),
        "doc__f": ("double", False),
        # ISO timestamps are detected like for Python objects
        "doc__ts": ("timestamp", False),
    }
    assert _rows(p) == [
        {"id": 0, "doc__a__b": 1, "doc__a__c__d": True, "doc__s": "x", "doc__f": 1.5},
        {"id": 1, "doc__a__b": 2, "doc__s": "y", "doc__ts": pendulum.datetime(2026, 1, 1)},
        {"id": 2, "doc__a__b__v_text": "two", "doc__s": "z"},
        {"id": 3},
        # not expanded: the original value is kept
        {"id": 4, "doc": [1, 2]},
        {"id": 5, "doc": 7},
        # expanded to nothing
        {"id": 6},
    ]


def test_arrow_flatten_keep_original_force_string_max_depth() -> None:
    p = _pipeline("options")
    columns = _columns(
        **{
            "x-json-keep-original": True,
            "x-json-flatten-force-string": True,
            "x-json-flatten-max-depth": 1,
        }
    )
    p.run(_arrow_resource([[(1, '{"a": {"b": 1}, "n": 5}')]], columns))

    assert _shape(p)[TABLE] == {
        "id": ("bigint", False),
        "doc": ("json", False),
        "doc__a": ("text", False),
        "doc__n": ("text", False),
    }
    assert _rows(p) == [
        {"id": 1, "doc": {"a": {"b": 1}, "n": 5}, "doc__a": '{"b":1}', "doc__n": "5"}
    ]


def test_arrow_flatten_then_objects_into_same_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """A snapshot as Arrow followed by changes as Python objects, like database replication."""
    # Python objects always get the dlt columns, Arrow tables only when configured
    monkeypatch.setenv("NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_ID", "true")
    monkeypatch.setenv("NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_LOAD_ID", "true")
    columns = _columns()
    p = _pipeline("snapshot_then_changes")
    p.run(
        _arrow_resource(
            [[(1, '{"a": {"b": 1}, "tags": ["x", "y"]}')]],
            columns,
            write_disposition="merge",
            primary_key="id",
        )
    )
    snapshot_shape = _shape(p)
    # Arrow items cannot create nested tables, lists are stored in json columns
    assert snapshot_shape == {
        TABLE: {
            "id": ("bigint", False),
            "doc": ("json", False),
            "doc__a__b": ("bigint", False),
            "doc__tags": ("json", False),
        }
    }

    p.run(
        _object_resource(
            [(1, {"a": {"b": 2}, "tags": ["z"]}), (2, '{"a": {"b": 3}, "tags": []}')],
            columns,
            write_disposition="merge",
            primary_key="id",
        )
    )
    # no variants and no nested table: Python objects follow the existing json column
    assert _shape(p) == snapshot_shape
    assert _rows(p) == [
        {"id": 1, "doc__a__b": 2, "doc__tags": ["z"]},
        {"id": 2, "doc__a__b": 3, "doc__tags": []},
    ]


@pytest.mark.parametrize(
    "hints",
    [{}, {"x-json-flatten": False}, {"x-json-keep-original": True}],
    ids=["no_hints", "flatten_false", "keep_original_only"],
)
def test_arrow_without_flatten_is_not_rewritten(
    hints: Dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Arrow files without JSON columns to flatten are imported without being rewritten."""

    def no_rewrite(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("the Arrow file was rewritten")

    monkeypatch.setattr(ArrowItemsNormalizer, "_write_with_dlt_columns", no_rewrite)
    p = _pipeline("no_flatten")
    doc: TColumnSchema = {"name": "doc", "data_type": "json"}
    doc.update(hints)  # type: ignore[typeddict-item]
    p.run(_arrow_resource([[(1, '{"a": 1}')]], {"doc": doc}))

    assert _shape(p)[TABLE] == {"id": ("bigint", False), "doc": ("json", False)}
    assert _rows(p) == [{"id": 1, "doc": {"a": 1}}]


def test_arrow_flatten_into_existing_arrow_column() -> None:
    """Flattened values win over a column of the same name, other rows keep their value."""

    @dlt.resource(name=TABLE, columns=_columns())
    def items() -> Iterator[pa.Table]:
        yield pa.table(
            {
                "id": pa.array([1, 2], pa.int64()),
                "doc": pa.array(['{"a": 10}', None], pa.string()),
                "doc__a": pa.array([1, 2], pa.int32()),
            }
        )

    p = _pipeline("existing_column")
    p.run(items())
    assert _rows(p) == [{"id": 1, "doc__a": 10}, {"id": 2, "doc__a": 2}]

    # the column type wins, flattened values are coerced like for Python objects
    @dlt.resource(name=TABLE, columns=_columns())
    def text_column() -> Iterator[pa.Table]:
        yield pa.table(
            {
                "id": pa.array([1, 2], pa.int64()),
                "doc": pa.array(['{"a": 10}', None], pa.string()),
                "doc__a": pa.array(["x", "y"], pa.string()),
            }
        )

    p = _pipeline("existing_text_column")
    p.run(text_column())
    assert _shape(p)[TABLE]["doc__a"] == ("text", False)
    assert _rows(p) == [{"id": 1, "doc__a": "10"}, {"id": 2, "doc__a": "y"}]


@pytest.mark.parametrize("arrow", [True, False], ids=["arrow", "objects"])
def test_arrow_flatten_schema_contract(arrow: bool) -> None:
    columns = _columns()

    def load(p: dlt.Pipeline, doc: str, contract: Any) -> None:
        rows: List[Tuple[int, Optional[str]]] = [(1, doc)]
        if arrow:
            p.run(_arrow_resource([rows], columns, schema_contract=contract))
        else:
            p.run(_object_resource(rows, columns, schema_contract=contract))

    p = _pipeline("contract_freeze")
    load(p, '{"a": 1}', None)
    with pytest.raises(PipelineStepFailed) as exc:
        load(p, '{"a": 2, "new": 1}', {"columns": "freeze"})
    assert exc.value.step == "normalize"

    p = _pipeline("contract_discard_value")
    load(p, '{"a": 1}', None)
    load(p, '{"a": 2, "new": 1}', {"columns": "discard_value"})
    assert "doc__new" not in _shape(p)[TABLE]
    assert _rows(p) == [{"id": 1, "doc__a": 1}, {"id": 1, "doc__a": 2}]


def test_arrow_flatten_discard_row_contract_not_supported() -> None:
    p = _pipeline("contract_discard_row")
    columns = _columns()
    p.run(_arrow_resource([[(1, '{"a": 1}')]], columns))
    with pytest.raises(PipelineStepFailed) as exc:
        p.run(
            _arrow_resource(
                [[(2, '{"new": 1}')]], columns, schema_contract={"columns": "discard_row"}
            )
        )
    assert "Discarding rows is not supported" in str(exc.value)


@pytest.mark.parametrize("arrow", [True, False], ids=["arrow", "objects"])
def test_arrow_flatten_schema_excludes(arrow: bool) -> None:
    schema = dlt.Schema("excludes")
    table = new_table(TABLE)
    table["filters"] = {"excludes": [TSimpleRegex("re:^doc__secret")], "includes": []}
    schema.update_table(table)
    rows: List[Tuple[int, Optional[str]]] = [(1, '{"a": 1, "secret": {"key": "x"}}')]

    @dlt.source(schema=schema)
    def source() -> Any:
        if arrow:
            return _arrow_resource([rows], _columns())
        return _object_resource(rows, _columns())

    p = _pipeline("excludes")
    p.run(source())
    assert _shape(p)[TABLE] == {
        "id": ("bigint", False),
        "doc": ("json", False),
        "doc__a": ("bigint", False),
    }
    assert _rows(p) == [{"id": 1, "doc__a": 1}]


def _flatten_source(resource: Any, **kwargs: Any) -> Any:
    @dlt.source(**kwargs)
    def flatten_source() -> Any:
        return resource

    return flatten_source()


@pytest.mark.parametrize("arrow", [True, False], ids=["arrow", "objects"])
def test_source_json_flatten_same_as_column_hints(arrow: bool) -> None:
    """`json_flatten` on the source flattens declared `json` columns like `x-json-flatten`."""
    rows = list(enumerate(DOCS))

    def resource(columns: TTableSchemaColumns) -> Any:
        if arrow:
            return _arrow_resource([rows], columns)
        return _object_resource(rows, columns)

    declared: TTableSchemaColumns = {
        "id": {"name": "id", "data_type": "bigint"},
        "doc": {"name": "doc", "data_type": "json"},
    }
    p_auto = _pipeline("auto")
    source = _flatten_source(resource(declared))
    source.json_flatten = {"keep_original": True, "max_depth": 1}
    p_auto.run(source)

    p_hints = _pipeline("hints")
    p_hints.run(resource(_columns(**{"x-json-keep-original": True, "x-json-flatten-max-depth": 1})))

    assert "doc__a" in _shape(p_auto)[TABLE]
    assert _shape(p_auto) == _shape(p_hints)
    assert _rows(p_auto) == _rows(p_hints)


def test_source_json_flatten_skips_opted_out_and_inferred_columns() -> None:
    columns: TTableSchemaColumns = {
        "id": {"name": "id", "data_type": "bigint"},
        "doc": {"name": "doc", "data_type": "json"},
        "raw": {"name": "raw", "data_type": "json", "x-json-flatten": False},
    }
    row = {"id": 1, "doc": {"a": 1}, "raw": {"b": 2}, "extra": {"c": 3}}
    p = _pipeline("opt_out")
    # `extra` is not declared: the normalizer makes it a `json` column at the nesting limit
    for _ in range(2):
        source = _flatten_source(
            dlt.resource([row], name=TABLE, columns=columns), max_table_nesting=0
        )
        source.json_flatten = True
        p.run(source)

    assert _shape(p)[TABLE] == {
        "id": ("bigint", False),
        # declared, flattened: the column stays in the schema without values
        "doc": ("json", False),
        "doc__a": ("bigint", False),
        "raw": ("json", False),
        "extra": ("json", False),
    }


def test_source_json_flatten_setting() -> None:
    source = _flatten_source(dlt.resource([], name=TABLE))
    assert source.json_flatten is None
    source.json_flatten = True
    assert source.json_flatten == {}
    source.json_flatten = {"keep_original": True, "max_depth": 2}
    source.json_flatten = {"force_string": True}
    # replaced, not merged
    assert source.json_flatten == {"force_string": True}
    assert source.schema._normalizers_config["json"]["config"]["json_flatten"] == {
        "force_string": True
    }
    source.json_flatten = False
    assert source.json_flatten is None
