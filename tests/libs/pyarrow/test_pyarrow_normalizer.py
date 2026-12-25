from decimal import Decimal
from typing import Dict, List, Any, Optional
from datetime import timezone, datetime, timedelta  # noqa: I251
from zoneinfo import ZoneInfo

import pyarrow as pa
import pytest

from dlt.common.json import json
from dlt.common.libs.pyarrow import (
    ArrowDurationConversionException,
    normalize_py_arrow_item,
    normalize_py_arrow_item_column,
    remove_null_columns,
    NameNormalizationCollision,
    py_arrow_to_table_schema_columns,
    should_normalize_arrow_schema,
    add_constant_column,
    add_dlt_load_id_column,
    InvalidTimezoneException,
    ArrowDecimalConversionException,
    find_out_of_range_timestamp_columns,
    get_timestamp_bounds_in_unit,
    replace_out_of_range_timestamps_with_null,
)
from dlt.common.destination.configuration import ParquetFormatConfiguration

from dlt.common.schema.utils import new_column, TColumnSchema
from dlt.common.schema.normalizers import configured_normalizers, import_normalizers
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.time import set_context_timezone


def _normalize(item: Any, columns: List[TColumnSchema]) -> Any:
    _, naming, _ = import_normalizers(configured_normalizers())
    caps = DestinationCapabilitiesContext()
    columns_schema = {c["name"]: c for c in columns}

    # first normalization
    result = normalize_py_arrow_item(item, columns_schema, naming, caps)
    columns_schema = py_arrow_to_table_schema_columns(result.schema)

    # verify that should_normalize_arrow_schema returns False after first normalization
    norm_info = should_normalize_arrow_schema(result.schema, columns_schema, naming)
    assert not norm_info[0], "should_normalize_arrow_schema should return False after normalization"

    # second normalization should return exactly the same object
    second_result = normalize_py_arrow_item(result, columns_schema, naming, caps)
    assert second_result is result, "Second normalization should return the same object"

    return result


def _row_at_index(item: Any, index: int) -> List[Any]:
    # works for both pa.Table and pa.RecordBatch
    return [item.column(i)[index].as_py() for i in range(item.num_columns)]


def _make_item(rows: List[Dict[str, Any]], use_record_batch: bool) -> Any:
    table = pa.Table.from_pylist(rows)
    if use_record_batch:
        return table.to_batches(max_chunksize=len(rows))[0]
    return table


def _with_load_id(rows: List[Dict[str, Any]], include: bool) -> List[Dict[str, Any]]:
    if not include:
        return rows
    new_rows: List[Dict[str, Any]] = []
    for r in rows:
        r2 = dict(r)
        r2["_dlt_load_id"] = "L1"
        new_rows.append(r2)
    return new_rows


def test_quick_return_if_nothing_to_do() -> None:
    table = pa.Table.from_pylist(
        [
            {"a": 1, "b": 2},
        ]
    )
    columns = [new_column("a", "bigint"), new_column("b", "bigint")]
    result = _normalize(table, columns)
    # same object returned
    assert result == table


@pytest.mark.parametrize("use_record_batch", [False, True])
@pytest.mark.parametrize("with_load_id", [False, True])
def test_quick_return_if_nothing_to_do_param(use_record_batch: bool, with_load_id: bool) -> None:
    rows = _with_load_id(
        [
            {"a": 1, "b": 2},
        ],
        with_load_id,
    )
    item = _make_item(rows, use_record_batch)
    columns = [new_column("a", "bigint"), new_column("b", "bigint")]
    result = _normalize(item, columns)
    # same object returned
    assert result == item


@pytest.mark.parametrize("use_record_batch", [False, True])
@pytest.mark.parametrize("with_load_id", [False, True])
def test_normalize_drops_null_columns(use_record_batch: bool, with_load_id: bool) -> None:
    """Null-typed columns are removed by normalize and double-normalization is stable."""
    rows = _with_load_id([{"a": 1, "b": "x"}], with_load_id)
    item = _make_item(rows, use_record_batch)
    # append a pa.null() column
    null_array = pa.nulls(item.num_rows)
    if use_record_batch:
        null_field = pa.field("null_col", pa.null())
        item = pa.RecordBatch.from_arrays(
            item.columns + [null_array], schema=item.schema.append(null_field)
        )
    else:
        item = item.append_column("null_col", null_array)

    columns = [new_column("a", "bigint"), new_column("b", "text")]
    result = _normalize(item, columns)

    # null column is gone, data columns preserved
    assert "null_col" not in result.column_names
    expected_cols = ["a", "b"] + (["_dlt_load_id"] if with_load_id else [])
    assert result.column_names == expected_cols
    assert _row_at_index(result, 0)[:2] == [1, "x"]

    # dlt.null_columns metadata survives the round-trip
    assert result.schema.metadata is not None
    assert b"dlt.null_columns" in result.schema.metadata
    stored = json.loadb(result.schema.metadata[b"dlt.null_columns"])
    assert stored == ["null_col"]


@pytest.mark.parametrize("use_record_batch", [False, True])
@pytest.mark.parametrize("with_load_id", [False, True])
def test_pyarrow_reorder_columns(use_record_batch: bool, with_load_id: bool) -> None:
    rows = _with_load_id(
        [
            {"col_new": "hello", "col1": 1, "col2": "a"},
        ],
        with_load_id,
    )
    item = _make_item(rows, use_record_batch)
    columns = [new_column("col2", "text"), new_column("col1", "bigint")]
    result = _normalize(item, columns)
    # new columns appear at the end
    expected_cols = ["col2", "col1", "col_new"] + (["_dlt_load_id"] if with_load_id else [])
    assert result.column_names == expected_cols
    expected_row = ["a", 1, "hello"] + (["L1"] if with_load_id else [])
    assert _row_at_index(result, 0) == expected_row


@pytest.mark.parametrize("use_record_batch", [False, True])
@pytest.mark.parametrize("with_load_id", [False, True])
def test_pyarrow_add_empty_types(use_record_batch: bool, with_load_id: bool) -> None:
    rows = _with_load_id(
        [
            {"col1": 1},
        ],
        with_load_id,
    )
    item = _make_item(rows, use_record_batch)
    columns = [new_column("col1", "bigint"), new_column("col2", "text")]
    result = _normalize(item, columns)
    # new columns appear at the end
    expected_cols = ["col1", "col2"] + (["_dlt_load_id"] if with_load_id else [])
    assert result.column_names == expected_cols
    expected_row = [1, None] + (["L1"] if with_load_id else [])
    assert _row_at_index(result, 0) == expected_row
    assert result.schema.field(1).type == "string"


@pytest.mark.parametrize("use_record_batch", [False, True])
@pytest.mark.parametrize("with_load_id", [False, True])
def test_field_normalization_clash(use_record_batch: bool, with_load_id: bool) -> None:
    rows = _with_load_id(
        [
            {"col^New": "hello", "col_new": 1},
        ],
        with_load_id,
    )
    item = _make_item(rows, use_record_batch)
    with pytest.raises(NameNormalizationCollision):
        _normalize(item, [])


@pytest.mark.parametrize("use_record_batch", [False, True])
@pytest.mark.parametrize("with_load_id", [False, True])
def test_field_normalization(use_record_batch: bool, with_load_id: bool) -> None:
    rows = _with_load_id(
        [
            {"col^New": "hello", "col2": 1},
        ],
        with_load_id,
    )
    item = _make_item(rows, use_record_batch)
    result = _normalize(item, [])
    expected_cols = ["col_new", "col2"] + (["_dlt_load_id"] if with_load_id else [])
    assert result.column_names == expected_cols
    expected_row = ["hello", 1] + (["L1"] if with_load_id else [])
    assert _row_at_index(result, 0) == expected_row


@pytest.mark.parametrize("use_record_batch", [False, True])
@pytest.mark.parametrize("with_load_id", [False, True])
def test_default_dlt_columns_not_added(use_record_batch: bool, with_load_id: bool) -> None:
    rows = _with_load_id(
        [
            {"col1": 1},
        ],
        with_load_id,
    )
    item = _make_item(rows, use_record_batch)
    columns = [
        new_column("_dlt_something", "bigint"),
        new_column("_dlt_id", "text"),
        new_column("_dlt_load_id", "text"),
        new_column("col2", "text"),
        new_column("col1", "text"),
    ]
    result = _normalize(item, columns)
    # no dlt_id column; _dlt_load_id only present when in input
    if with_load_id:
        assert result.column_names == ["_dlt_something", "_dlt_load_id", "col2", "col1"]
        assert _row_at_index(result, 0) == [None, "L1", None, 1]
    else:
        assert result.column_names == ["_dlt_something", "col2", "col1"]
        assert _row_at_index(result, 0) == [None, None, 1]


@pytest.mark.parametrize("use_record_batch", [False, True])
@pytest.mark.parametrize("with_load_id", [False, True])
def test_non_nullable_columns(use_record_batch: bool, with_load_id: bool) -> None:
    """Tests the case where arrow table is created with incomplete schema info,
    such as when converting pandas dataframe to arrow. In this case normalize
    should update not-null constraints in the arrow schema.
    """
    rows = _with_load_id(
        [
            {
                "col1": 1,
                "col2": "hello",
                # include column that will be renamed by normalize
                # to ensure nullable flag mapping is correct
                "Col 3": "world",
            },
        ],
        with_load_id,
    )
    item = _make_item(rows, use_record_batch)
    columns = [
        new_column("col1", "bigint", nullable=False),
        new_column("col2", "text"),
        new_column("col_3", "text", nullable=False),
    ]
    result = _normalize(item, columns)

    expected_cols = ["col1", "col2", "col_3"] + (["_dlt_load_id"] if with_load_id else [])
    assert result.column_names == expected_cols
    # not-null columns are updated in arrow
    assert result.schema.field("col1").nullable is False
    assert result.schema.field("col_3").nullable is False
    # col2 is still nullable
    assert result.schema.field("col2").nullable is True


@pytest.mark.parametrize("use_record_batch", [False, True])
@pytest.mark.parametrize("with_load_id", [False, True])
def test_passthrough_if_adding_non_nullable_column(
    use_record_batch: bool, with_load_id: bool
) -> None:
    rows = _with_load_id(
        [
            {"col1": 1},
        ],
        with_load_id,
    )
    item = _make_item(rows, use_record_batch)
    columns = [
        new_column("col1", "bigint", nullable=False),
        new_column("col2", "text", nullable=False),
    ]
    _normalize(item, columns)


@pytest.mark.parametrize("use_record_batch", [False, True])
@pytest.mark.parametrize("with_load_id", [False, True])
def test_passthrough_if_passing_null_in_non_nullable_column(
    use_record_batch: bool, with_load_id: bool
) -> None:
    rows = _with_load_id(
        [
            {"col1": None},
        ],
        with_load_id,
    )
    item = _make_item(rows, use_record_batch)
    columns = [new_column("col1", "bigint", nullable=False)]
    _normalize(item, columns)


def _ts_columns(timezone_setting: Optional[Any]) -> List[TColumnSchema]:
    col = new_column("ts_col", "timestamp")
    if timezone_setting is not None:
        col["timezone"] = timezone_setting
    return [col]


def _ts_field_and_array(
    source_tz: Optional[str], values: List[datetime]
) -> tuple[pa.Field, pa.Array]:
    field = pa.field("ts_col", pa.timestamp("us", tz=source_tz))
    column = pa.array(values, type=field.type)
    return field, column


def _ts_schema(timezone_setting: bool) -> TColumnSchema:
    schema: TColumnSchema = {"name": "ts_col", "data_type": "timestamp"}
    if timezone_setting is not None:
        schema["timezone"] = timezone_setting
    return schema


def _make_ts_item(value: datetime, use_record_batch: bool, with_load_id: bool) -> Any:
    row: Dict[str, Any] = {"ts_col": value}
    if with_load_id:
        row["_dlt_load_id"] = "L1"
    table = pa.Table.from_pylist([row])
    if use_record_batch:
        return table.to_batches(max_chunksize=1)[0]
    return table


@pytest.mark.parametrize(
    "value, timezone_setting, expected_tz, expected_value",
    [
        # explicit timezone=False - should convert aware UTC to naive
        (
            datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
            False,
            None,
            datetime(2021, 1, 1, 12, 0, 0),
        ),
        # implicit timezone (default True) - should convert naive to UTC-aware
        (
            datetime(2021, 1, 1, 12, 0, 0),
            None,  # omitted in schema => defaults to True
            "UTC",
            datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
        ),
    ],
)
@pytest.mark.parametrize("use_record_batch", [False, True])
@pytest.mark.parametrize("with_load_id", [False, True])
def test_normalize_py_arrow_item_timestamp_type_casting_param(
    value: datetime,
    timezone_setting: Optional[Any],
    expected_tz: Any,
    expected_value: datetime,
    use_record_batch: bool,
    with_load_id: bool,
) -> None:
    item = _make_ts_item(value, use_record_batch, with_load_id)
    columns = _ts_columns(timezone_setting)

    result = _normalize(item, columns)

    assert result.schema.field("ts_col").type.tz == expected_tz
    assert _row_at_index(result, 0)[0] == expected_value


@pytest.mark.parametrize(
    "source_tz, values, timezone_setting, expected_tz, expected_values",
    [
        # naive timestamp with timezone=True (should become UTC)
        (
            None,
            [datetime(2021, 1, 1, 12, 0, 0)],
            True,
            "UTC",
            [datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone.utc)],
        ),
        # UTC timestamp with timezone=False (should become naive)
        (
            "UTC",
            [datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone.utc)],
            False,
            None,
            [datetime(2021, 1, 1, 12, 0, 0)],
        ),
        # Berlin timestamp with timezone=False (should become naive in UTC)
        (
            "Europe/Berlin",
            [datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone(timedelta(hours=2)))],
            False,
            None,
            [datetime(2021, 1, 1, 10, 0, 0)],
        ),
        # default timezone in schema (omitted) should behave like True
        (
            None,
            [datetime(2021, 1, 1, 12, 0, 0)],
            None,  # omitted => default True
            "UTC",
            [datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone.utc)],
        ),
    ],
)
def test_normalize_py_arrow_item_column_timestamp_param(
    source_tz: Optional[str],
    values: List[datetime],
    timezone_setting: Optional[Any],
    expected_tz: Any,
    expected_values: List[datetime],
) -> None:
    field, column = _ts_field_and_array(source_tz, values)
    column_schema = _ts_schema(timezone_setting)

    modified_type, modified_column = normalize_py_arrow_item_column(
        column_schema, field.type, column
    )

    assert modified_type.tz == expected_tz
    for i, expected in enumerate(expected_values):
        assert modified_column[i].as_py() == expected


_INSTANT = datetime(2024, 1, 15, 23, 30, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    "context_tz, timezone_hint, supports_tz, supports_naive, expected_tz, expected_value",
    [
        pytest.param(
            "Europe/Berlin", True, True, True, "Europe/Berlin", _INSTANT, id="berlin-caps-both"
        ),
        # a destination without tz support gets the context wall clock, naive, UTC included
        pytest.param(
            "UTC", True, False, True, None, datetime(2024, 1, 15, 23, 30), id="utc-caps-no-tz"
        ),
        pytest.param(
            "Europe/Berlin",
            True,
            False,
            True,
            None,
            datetime(2024, 1, 16, 0, 30),
            id="berlin-caps-no-tz",
        ),
        # a destination without naive support keeps the instant of a `timezone=False` column
        pytest.param("UTC", False, True, False, "UTC", _INSTANT, id="utc-caps-no-naive"),
        pytest.param(
            "Europe/Berlin",
            False,
            True,
            False,
            "Europe/Berlin",
            _INSTANT,
            id="berlin-caps-no-naive",
        ),
    ],
)
def test_normalize_py_arrow_item_column_follows_destination_tz_support(
    context_tz: str,
    timezone_hint: bool,
    supports_tz: bool,
    supports_naive: bool,
    expected_tz: Optional[str],
    expected_value: datetime,
) -> None:
    set_context_timezone(ZoneInfo(context_tz))
    caps = DestinationCapabilitiesContext.generic_capabilities()
    caps.supports_tz_aware_datetime = supports_tz
    caps.supports_naive_datetime = supports_naive
    column_schema = _ts_schema(timezone_hint)

    field, column = _ts_field_and_array("UTC", [_INSTANT])
    modified_type, modified_column = normalize_py_arrow_item_column(
        column_schema, field.type, column, caps=caps
    )
    assert modified_type.tz == expected_tz
    assert modified_column[0].as_py() == expected_value

    # a naive input is never converted, only labelled when the column stays aware
    naive_field, naive_column = _ts_field_and_array(None, [datetime(2024, 1, 15, 23, 30)])
    naive_type, naive_out = normalize_py_arrow_item_column(
        column_schema, naive_field.type, naive_column, caps=caps
    )
    assert naive_type.tz == expected_tz
    assert naive_out[0].as_py().replace(tzinfo=None) == datetime(2024, 1, 15, 23, 30)


@pytest.mark.parametrize(
    "source_tz, values, timezone_setting",
    [
        # no change needed - UTC with timezone=True
        ("UTC", [datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone.utc)], True),
        # no change needed - naive with timezone=False
        (None, [datetime(2021, 1, 1, 12, 0, 0)], False),
    ],
)
def test_normalize_py_arrow_item_column_timestamp_identity(
    source_tz: Optional[str], values: List[datetime], timezone_setting: Any
) -> None:
    field, column = _ts_field_and_array(source_tz, values)
    column_schema = _ts_schema(timezone_setting)

    original_type, original_column = normalize_py_arrow_item_column(
        column_schema, field.type, column
    )

    # should return original objects unchanged
    assert original_type is field.type
    assert original_column is column


def test_normalize_py_arrow_item_column_non_timestamp() -> None:
    """Test normalize_py_arrow_item_column with non-timestamp columns."""
    # test time column - should return unchanged (time columns don't have timezone info)
    time_field = pa.field("time_col", pa.time64("us"))
    time_column = pa.array([12345678])
    column_schema: TColumnSchema = {"name": "time_col", "data_type": "time"}

    original_type, original_column = normalize_py_arrow_item_column(
        column_schema, time_field.type, time_column
    )

    assert original_type is time_field.type
    assert original_column is time_column


@pytest.mark.parametrize("tz", ["utc", "Nowhere/Bogus"])
def test_normalize_py_arrow_item_column_unknown_timezone(tz: str) -> None:
    """`pyarrow.timestamp` takes any string, so an unresolvable name must be caught here."""
    field, column = _ts_field_and_array(None, [datetime(2021, 1, 1, 12, 0, 0)])

    with pytest.raises(InvalidTimezoneException) as exc:
        normalize_py_arrow_item_column(_ts_schema(True), field.type, column, tz)

    assert tz in str(exc.value)
    assert "canonical IANA name" in str(exc.value)
    assert exc.value.tz == tz


def test_normalize_py_arrow_item_column_timezone_conversion() -> None:
    """Test timezone conversion scenarios with actual timezone data."""
    # test Europe/Berlin to UTC conversion
    berlin_field = pa.field("ts_col", pa.timestamp("us", tz="Europe/Berlin"))
    # create a timestamp that would be affected by timezone conversion
    berlin_time = datetime(
        2021, 6, 15, 14, 30, 0, tzinfo=ZoneInfo("Europe/Berlin")
    )  # 2:30 PM Berlin time (summer)
    berlin_column = pa.array([berlin_time], type=berlin_field.type)

    column_schema: TColumnSchema = {"name": "ts_col", "data_type": "timestamp", "timezone": True}

    modified_type, modified_column = normalize_py_arrow_item_column(
        column_schema, berlin_field.type, berlin_column
    )

    # should be converted to UTC
    assert modified_type.tz == "UTC"
    # the actual timestamp value should now be in UTC
    assert modified_column[0].as_py().tzinfo.tzname(None) == "UTC"
    assert modified_column[0].as_py() == berlin_time


def test_normalize_py_arrow_item_column_with_multiple_timestamps() -> None:
    """Test normalize_py_arrow_item_column with multiple timestamp values."""
    # test with multiple timestamp values
    naive_field = pa.field("ts_col", pa.timestamp("us", tz=None))
    timestamps = [
        datetime(2021, 1, 1, 12, 0, 0),
        datetime(2021, 6, 15, 14, 30, 0),
        datetime(2022, 12, 31, 23, 59, 59),
    ]
    naive_column = pa.array(timestamps, type=naive_field.type)
    column_schema: TColumnSchema = {"name": "ts_col", "data_type": "timestamp", "timezone": True}

    modified_type, modified_column = normalize_py_arrow_item_column(
        column_schema, naive_field.type, naive_column
    )

    # should be UTC timezone
    assert modified_type.tz == "UTC"

    # all timestamps should be converted to UTC-aware
    for i, original_ts in enumerate(timestamps):
        converted_ts = modified_column[i].as_py()
        assert converted_ts == original_ts.replace(tzinfo=timezone.utc)
        assert converted_ts.tzinfo.tzname(None) == "UTC"


# Tests for supports_dictionary_encoding option


@pytest.mark.parametrize("use_record_batch", [False, True])
def test_add_constant_column_with_dictionary_encoding(use_record_batch: bool) -> None:
    """Test add_constant_column creates DictionaryArray when use_dictionary=True."""
    item = _make_item([{"col1": 1}, {"col1": 2}, {"col1": 3}], use_record_batch)

    result = add_constant_column(
        item,
        name="load_id",
        data_type=pa.string(),
        value="test_load_123",
        nullable=True,
        use_dictionary=True,
    )

    assert "load_id" in result.column_names
    load_id_col = result.column("load_id")
    # Check that the column is dictionary-encoded
    assert pa.types.is_dictionary(load_id_col.type)
    # Check all values are correct
    for i in range(result.num_rows):
        assert load_id_col[i].as_py() == "test_load_123"


@pytest.mark.parametrize("use_record_batch", [False, True])
def test_add_constant_column_without_dictionary_encoding(use_record_batch: bool) -> None:
    """Test add_constant_column creates regular array when use_dictionary=False."""
    item = _make_item([{"col1": 1}, {"col1": 2}, {"col1": 3}], use_record_batch)

    result = add_constant_column(
        item,
        name="load_id",
        data_type=pa.string(),
        value="test_load_123",
        nullable=True,
        use_dictionary=False,
    )

    assert "load_id" in result.column_names
    load_id_col = result.column("load_id")
    # Check that the column is NOT dictionary-encoded (regular string type)
    assert not pa.types.is_dictionary(load_id_col.type)
    assert pa.types.is_string(load_id_col.type) or pa.types.is_large_string(load_id_col.type)
    # Check all values are correct
    for i in range(result.num_rows):
        assert load_id_col[i].as_py() == "test_load_123"


@pytest.mark.parametrize("use_record_batch", [False, True])
def test_add_constant_column_at_specific_index(use_record_batch: bool) -> None:
    """Test add_constant_column inserts column at specified index."""
    item = _make_item([{"col1": 1, "col2": "a"}], use_record_batch)

    # Insert at index 1 (between col1 and col2)
    result = add_constant_column(
        item,
        name="inserted",
        data_type=pa.string(),
        value="middle",
        index=1,
        use_dictionary=False,
    )

    assert result.column_names == ["col1", "inserted", "col2"]
    assert result.column("inserted")[0].as_py() == "middle"


@pytest.mark.parametrize("use_record_batch", [False, True])
def test_add_dlt_load_id_column_with_dictionary_encoding(use_record_batch: bool) -> None:
    """Test add_dlt_load_id_column creates DictionaryArray when supports_dictionary_encoding=True."""
    _, naming, _ = import_normalizers(configured_normalizers())
    caps = DestinationCapabilitiesContext()
    # Default: supports_dictionary_encoding=True (no parquet_format set means default behavior)

    item = _make_item([{"col1": 1}, {"col1": 2}], use_record_batch)
    columns = {"_dlt_load_id": new_column("_dlt_load_id", "text")}

    result = add_dlt_load_id_column(item, columns, caps, naming, "load_123")

    load_id_col = result.column("_dlt_load_id")
    # Should be dictionary-encoded by default
    assert pa.types.is_dictionary(load_id_col.type)
    for i in range(result.num_rows):
        assert load_id_col[i].as_py() == "load_123"


@pytest.mark.parametrize("use_record_batch", [False, True])
def test_add_dlt_load_id_column_without_dictionary_encoding(use_record_batch: bool) -> None:
    """Test add_dlt_load_id_column creates regular array when supports_dictionary_encoding=False."""
    _, naming, _ = import_normalizers(configured_normalizers())
    caps = DestinationCapabilitiesContext()
    # Simulate MSSQL-like destination that doesn't support dictionary encoding
    caps.parquet_format = ParquetFormatConfiguration(supports_dictionary_encoding=False)

    item = _make_item([{"col1": 1}, {"col1": 2}], use_record_batch)
    columns = {"_dlt_load_id": new_column("_dlt_load_id", "text")}

    result = add_dlt_load_id_column(item, columns, caps, naming, "load_123")

    load_id_col = result.column("_dlt_load_id")
    # Should NOT be dictionary-encoded
    assert not pa.types.is_dictionary(load_id_col.type)
    assert pa.types.is_string(load_id_col.type) or pa.types.is_large_string(load_id_col.type)
    for i in range(result.num_rows):
        assert load_id_col[i].as_py() == "load_123"


@pytest.mark.parametrize("use_record_batch", [False, True])
def test_add_dlt_load_id_column_replaces_existing(use_record_batch: bool) -> None:
    """Test add_dlt_load_id_column replaces existing _dlt_load_id column."""
    _, naming, _ = import_normalizers(configured_normalizers())
    caps = DestinationCapabilitiesContext()
    caps.parquet_format = ParquetFormatConfiguration(supports_dictionary_encoding=False)

    # Create item with existing _dlt_load_id
    item = _make_item([{"col1": 1, "_dlt_load_id": "old_load"}], use_record_batch)
    columns = {"_dlt_load_id": new_column("_dlt_load_id", "text")}

    result = add_dlt_load_id_column(item, columns, caps, naming, "new_load_456")

    # Should have replaced the old value
    load_id_col = result.column("_dlt_load_id")
    assert load_id_col[0].as_py() == "new_load_456"
    # Should not be dictionary-encoded
    assert not pa.types.is_dictionary(load_id_col.type)


@pytest.mark.parametrize("use_record_batch", [False, True])
def test_add_dlt_load_id_column_keeps_columns_named_like_load_id(use_record_batch: bool) -> None:
    """Replacing _dlt_load_id must not drop columns whose name is a substring of it."""
    _, naming, _ = import_normalizers(configured_normalizers())
    caps = DestinationCapabilitiesContext()
    caps.parquet_format = ParquetFormatConfiguration(supports_dictionary_encoding=False)

    item = _make_item(
        [{"_dlt_load_id": "old_load", "id": 1, "load_id": "L1", "keep": "x"}], use_record_batch
    )
    columns = {"_dlt_load_id": new_column("_dlt_load_id", "text")}

    result = add_dlt_load_id_column(item, columns, caps, naming, "new_load_456")

    assert result.column("_dlt_load_id")[0].as_py() == "new_load_456"
    assert result.column("id")[0].as_py() == 1
    assert result.column("load_id")[0].as_py() == "L1"
    assert result.column("keep")[0].as_py() == "x"


@pytest.mark.parametrize("use_record_batch", [False, True])
def test_remove_null_columns_stores_metadata(use_record_batch: bool) -> None:
    """remove_null_columns should store removed column names in dlt.null_columns metadata."""
    item = _make_item([{"a": 1, "b": "x"}], use_record_batch)
    # add a null-typed column
    null_array = pa.nulls(item.num_rows)
    if use_record_batch:
        null_field = pa.field("null_col", pa.null())
        item = pa.RecordBatch.from_arrays(
            item.columns + [null_array], schema=item.schema.append(null_field)
        )
    else:
        item = item.append_column("null_col", null_array)

    assert "null_col" in item.column_names
    result = remove_null_columns(item)

    # null column removed
    assert "null_col" not in result.column_names
    assert "a" in result.column_names
    assert "b" in result.column_names

    # metadata stored
    metadata = result.schema.metadata
    assert metadata is not None
    assert b"dlt.null_columns" in metadata
    stored_names = json.loadb(metadata[b"dlt.null_columns"])
    assert stored_names == ["null_col"]


@pytest.mark.parametrize("use_record_batch", [False, True])
def test_remove_null_columns_multiple(use_record_batch: bool) -> None:
    """remove_null_columns should store all removed null column names."""
    schema = pa.schema(
        [
            pa.field("a", pa.int64()),
            pa.field("n1", pa.null()),
            pa.field("b", pa.string()),
            pa.field("n2", pa.null()),
        ]
    )
    arrays = [
        pa.array([1]),
        pa.nulls(1),
        pa.array(["x"]),
        pa.nulls(1),
    ]
    if use_record_batch:
        item = pa.RecordBatch.from_arrays(arrays, schema=schema)
    else:
        item = pa.Table.from_arrays(arrays, schema=schema)

    result = remove_null_columns(item)
    assert result.column_names == ["a", "b"]
    stored_names = json.loadb(result.schema.metadata[b"dlt.null_columns"])
    assert set(stored_names) == {"n1", "n2"}


@pytest.mark.parametrize("use_record_batch", [False, True])
def test_remove_null_columns_no_nulls(use_record_batch: bool) -> None:
    """remove_null_columns should return item unchanged when no null columns exist."""
    item = _make_item([{"a": 1, "b": "x"}], use_record_batch)
    result = remove_null_columns(item)
    # same object returned, no metadata added
    assert result is item


@pytest.mark.parametrize("use_record_batch", [False, True])
def test_normalize_preserves_null_columns_metadata(use_record_batch: bool) -> None:
    """normalize_py_arrow_item should preserve dlt.null_columns metadata through rebuild."""
    schema = pa.schema(
        [
            pa.field("Col^A", pa.int64()),
            pa.field("n1", pa.null()),
            pa.field("col_b", pa.string()),
        ]
    )
    arrays = [pa.array([1]), pa.nulls(1), pa.array(["x"])]
    if use_record_batch:
        item = pa.RecordBatch.from_arrays(arrays, schema=schema)
    else:
        item = pa.Table.from_arrays(arrays, schema=schema)

    # first remove null columns (which adds metadata)
    item = remove_null_columns(item)
    assert b"dlt.null_columns" in item.schema.metadata

    # now normalize (renames Col^A -> col_a, reorders)
    _, naming, _ = import_normalizers(configured_normalizers())
    caps = DestinationCapabilitiesContext()
    columns = [new_column("col_b", "text"), new_column("col_a", "bigint")]
    columns_schema = {c["name"]: c for c in columns}
    result = normalize_py_arrow_item(item, columns_schema, naming, caps)

    # columns are reordered/renamed
    assert result.column_names == ["col_b", "col_a"]

    # metadata is preserved through the rebuild
    assert result.schema.metadata is not None
    assert b"dlt.null_columns" in result.schema.metadata
    stored_names = json.loadb(result.schema.metadata[b"dlt.null_columns"])
    assert stored_names == ["n1"]


@pytest.mark.parametrize("item_type", ["table", "batch"])
def test_normalize_canonical_extension_types_to_storage(item_type: str) -> None:
    uid = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
    item = pa.table(
        {
            "doc": pa.array(['{"a": 1}', None], type=pa.json_()),
            "uid": pa.array([bytes.fromhex(uid.replace("-", "")), None], type=pa.uuid()),
            "span": pa.array(
                ["[1,5)", None], type=pa.opaque(pa.string(), "range", "example.source")
            ),
        }
    )
    if item_type == "batch":
        item = item.to_batches()[0]
    else:
        # one chunk per row, so each chunk of a chunked extension column is converted
        item = pa.concat_tables([item.slice(0, 1), item.slice(1)])
        assert item.column("uid").num_chunks == 2
    columns = [
        new_column("doc", "json", nullable=True),
        new_column("uid", "text", nullable=True),
        new_column("span", "text", nullable=True),
    ]

    result = _normalize(item, columns)

    assert result.schema.field("doc").type == pa.string()
    assert result.schema.field("uid").type == pa.string()
    assert result.schema.field("span").type == pa.string()
    assert result.to_pydict() == {
        "doc": ['{"a": 1}', None],
        "uid": [uid, None],
        "span": ["[1,5)", None],
    }


@pytest.mark.parametrize("item_type", ["table", "batch"])
@pytest.mark.parametrize(
    "dtype",
    [
        pa.string(),
        pa.large_string(),
        pa.string_view(),
        pa.opaque(pa.string(), "numeric(50,8)", "example.source"),
        pa.opaque(pa.large_string(), "fixed_point", "another.source"),
    ],
    ids=["utf8", "large-utf8", "utf8-view", "opaque-utf8", "opaque-large-utf8"],
)
def test_normalize_arrow_strings_with_decimal_hint(item_type: str, dtype: pa.DataType) -> None:
    item = pa.table(
        {
            "amount": pa.array(["-1234.50", "0", None, "99999999.99", "0.01"], type=dtype),
            "units": pa.array(["-7", "0", None, "123456789012345678", "1"], type=dtype),
        }
    )
    if item_type == "batch":
        item = item.to_batches()[0]
    else:
        item = pa.concat_tables([item.slice(0, 2), item.slice(2)])
        assert item.column("amount").num_chunks == 2
    columns = [
        new_column("amount", "decimal", precision=10, scale=2),
        new_column("units", "decimal", precision=40, scale=0),
    ]

    result = _normalize(item, columns)

    assert result.schema.field("amount").type == pa.decimal128(10, 2)
    assert result.schema.field("units").type == pa.decimal256(40, 0)
    # parsed from text, never through a float
    assert result.to_pydict() == {
        "amount": [
            Decimal("-1234.50"),
            Decimal("0.00"),
            None,
            Decimal("99999999.99"),
            Decimal("0.01"),
        ],
        "units": [Decimal("-7"), Decimal("0"), None, Decimal("123456789012345678"), Decimal("1")],
    }


@pytest.mark.parametrize(
    "value",
    ["NaN", "Infinity", "-Infinity", "1.234", "123456789.12"],
    ids=["nan", "infinity", "negative-infinity", "fractional-digits", "overflow"],
)
def test_normalize_arrow_string_value_not_fitting_decimal_hint(value: str) -> None:
    item = pa.table({"amount": ["1.00", None, value]})

    with pytest.raises(ArrowDecimalConversionException) as exc_info:
        _normalize(item, [new_column("amount", "decimal", precision=10, scale=2)])

    assert exc_info.value.column_name == "amount"
    assert exc_info.value.value == value
    msg = str(exc_info.value)
    assert f"`{value}`" in msg
    assert "decimal128(10, 2)" in msg
    assert 'columns={"amount": {"data_type": "text"}}' in msg


def test_normalize_opaque_numeric_hinted_text_keeps_text() -> None:
    dtype = pa.opaque(pa.string(), "numeric(10,2)", "example.source")
    item = pa.table({"amount": pa.array(["NaN", "-1.50", None], type=dtype)})

    result = _normalize(item, [new_column("amount", "text", nullable=True)])

    assert result.schema.field("amount").type == pa.string()
    assert result.to_pydict() == {"amount": ["NaN", "-1.50", None]}


INT32_MAX, INT64_MAX = 2**31 - 1, 2**63 - 1


@pytest.mark.parametrize("item_type", ["table", "batch"])
def test_normalize_intervals_to_iso8601(item_type: str) -> None:
    interval = pa.month_day_nano_interval()
    mdn = pa.MonthDayNano
    item = pa.table(
        {
            "duration": pa.array(
                [
                    mdn([1, 2, 3_600_500_000_000]),
                    None,
                    mdn([-1, 0, -500]),
                    mdn([14, -3, -86_400_000_000_001]),
                    mdn([0, 0, 0]),
                    mdn([INT32_MAX, INT32_MAX, INT64_MAX]),
                    mdn([-INT32_MAX - 1, -INT32_MAX - 1, -INT64_MAX - 1]),
                ],
                type=interval,
            ),
            "durations": pa.array(
                [[mdn([0, 1, 1_000_000_000]), None], None, [], None, None, None, None],
                type=pa.list_(interval),
            ),
        }
    )
    if item_type == "batch":
        item = item.to_batches()[0]
    else:
        # sliced chunks keep their offsets into the interval buffers
        item = pa.concat_tables([item.slice(0, 3), item.slice(3)])
        assert item.column("duration").num_chunks == 2
    columns = py_arrow_to_table_schema_columns(item.schema)
    assert columns["duration"]["data_type"] == "text"
    assert columns["durations"]["data_type"] == "json"

    result = _normalize(item, list(columns.values()))

    assert result.schema.field("duration").type == pa.string()
    assert result.schema.field("durations").type == pa.list_(pa.string())
    assert result.to_pydict() == {
        "duration": [
            "P1M2DT3600.5S",
            None,
            "P-1M0DT-0.0000005S",
            "P14M-3DT-86400.000000001S",
            "P0M0DT0S",
            "infinity",
            "-infinity",
        ],
        "durations": [["P0M1DT1S", None], None, [], None, None, None, None],
    }


def test_normalize_nested_intervals_to_iso8601() -> None:
    interval = pa.month_day_nano_interval()
    one_month = pa.MonthDayNano([1, 0, 0])
    item = pa.table(
        {
            "s": pa.array(
                [None, {"d": one_month, "n": 1}, {"d": None, "n": 2}],
                type=pa.struct([("d", interval), ("n", pa.int64())]),
            ),
            "m": pa.array([[("k", one_month)], None, []], type=pa.map_(pa.string(), interval)),
            "f": pa.array([[one_month, None], None, [None, None]], type=pa.list_(interval, 2)),
            "l": pa.array([[one_month], None, [None]], type=pa.large_list(interval)),
        }
    ).slice(1)
    columns = py_arrow_to_table_schema_columns(item.schema)

    result = _normalize(item, list(columns.values()))

    assert result.to_pydict() == {
        "s": [{"d": "P1M0DT0S", "n": 1}, {"d": None, "n": 2}],
        "m": [None, []],
        "f": [None, [None, None]],
        "l": [None, [None]],
    }
    assert pa.types.is_map(result.schema.field("m").type)


INT64_MIN = -(2**63)


@pytest.mark.parametrize(
    "unit,values,expected",
    [
        ("s", [90061, -1, 0], [90061000000, -1000000, 0]),
        ("ms", [1500, -1, 2000], [1500000, -1000, 2000000]),
        ("us", [90061000005, -500000, INT64_MIN], [90061000005, -500000, INT64_MIN]),
        ("ns", [-1000, INT64_MAX - 807], [-1, 9223372036854775]),
    ],
    ids=["seconds", "milliseconds", "microseconds", "nanoseconds"],
)
def test_normalize_durations_to_microseconds(
    unit: str, values: List[int], expected: List[int]
) -> None:
    dtype = pa.duration(unit)
    item = pa.table(
        {
            "duration": pa.array(values + [None], type=dtype),
            "durations": pa.array([values, None] + [[]] * (len(values) - 1), type=pa.list_(dtype)),
        }
    )
    columns = py_arrow_to_table_schema_columns(item.schema)
    assert columns["duration"]["data_type"] == "bigint"

    result = _normalize(item, list(columns.values()))

    assert result.schema.field("duration").type == pa.int64()
    assert result.to_pydict() == {
        "duration": expected + [None],
        "durations": [expected, None] + [[]] * (len(values) - 1),
    }


@pytest.mark.parametrize(
    "unit,value,reason",
    [
        ("ns", 1, "are not whole microseconds"),
        ("s", INT64_MAX // 10**6 + 1, "do not fit int64 microseconds"),
        ("ms", INT64_MIN // 10**3 - 1, "do not fit int64 microseconds"),
    ],
    ids=["sub-microsecond", "seconds-overflow", "milliseconds-overflow"],
)
def test_normalize_durations_fails_when_not_exact(unit: str, value: int, reason: str) -> None:
    dtype = pa.duration(unit)
    item = pa.table({"elapsed": pa.array([0, value], type=dtype)})
    columns = py_arrow_to_table_schema_columns(item.schema)

    with pytest.raises(ArrowDurationConversionException) as py_ex:
        _normalize(item, list(columns.values()))
    assert py_ex.value.column_name == "elapsed"
    assert reason in str(py_ex.value)


def _create_bounded_caps() -> DestinationCapabilitiesContext:
    caps = DestinationCapabilitiesContext()
    caps.min_timestamp = datetime.min.replace(tzinfo=timezone.utc)
    caps.max_timestamp = datetime.max.replace(tzinfo=timezone.utc)
    return caps


def test_get_timestamp_bounds_in_unit() -> None:
    caps = _create_bounded_caps()
    assert get_timestamp_bounds_in_unit(caps, "us") == (-62135596800000000, 253402300799999999)
    # ceil for the lower bound, floor for the upper bound
    assert get_timestamp_bounds_in_unit(caps, "s") == (-62135596800, 253402300799)
    # every nanosecond timestamp fits
    assert get_timestamp_bounds_in_unit(caps, "ns") == (None, None)
    assert get_timestamp_bounds_in_unit(DestinationCapabilitiesContext(), "us") == (None, None)


@pytest.mark.parametrize("use_record_batch", (True, False))
def test_replace_out_of_range_timestamps_with_null(use_record_batch: bool) -> None:
    caps = _create_bounded_caps()
    min_us, max_us = get_timestamp_bounds_in_unit(caps, "us")
    values = [1750699403691000000, 1_700_000_000_000_000, None, min_us, max_us, min_us - 1]
    table = pa.table(
        {
            "id": pa.array(range(len(values))),
            "ended_at": pa.array(values, pa.timestamp("us", tz="UTC")),
            "naive_at": pa.array(values, pa.timestamp("us")),
            "ns_at": pa.array([1] * len(values), pa.timestamp("ns")),
        }
    )
    item = table.to_batches()[0] if use_record_batch else table
    result, replaced = replace_out_of_range_timestamps_with_null(
        item, ["ended_at", "naive_at", "ns_at", "missing"], caps
    )
    assert type(result) is type(item)
    assert result.schema == item.schema
    expected = [None, 1_700_000_000_000_000, None, min_us, max_us, None]
    assert result.column("ended_at").cast(pa.int64()).to_pylist() == expected
    assert result.column("naive_at").cast(pa.int64()).to_pylist() == expected
    assert result.column("ns_at").equals(item.column("ns_at"))
    assert result.column("id").equals(item.column("id"))
    assert set(replaced) == {"ended_at", "naive_at"}
    assert replaced["ended_at"].to_pylist() == [1750699403691000000, min_us - 1]


def test_replace_in_range_timestamps_returns_same_item() -> None:
    table = pa.table({"at": pa.array([1, None], pa.timestamp("us", tz="UTC"))})
    result, replaced = replace_out_of_range_timestamps_with_null(
        table, ["at"], _create_bounded_caps()
    )
    assert result is table
    assert replaced == {}


def test_find_out_of_range_timestamp_columns() -> None:
    import io
    import pyarrow.parquet as pq

    table = pa.table(
        {
            "bad_at": pa.array([1750699403691000000, 1], pa.timestamp("us", tz="UTC")),
            "good_at": pa.array([1, 2], pa.timestamp("us", tz="UTC")),
            "null_at": pa.array([None, None], pa.timestamp("us", tz="UTC")),
            "seconds_at": pa.array([253402300800, 1], pa.timestamp("s")),
            "ns_at": pa.array([1, 2], pa.timestamp("ns")),
            "nested": pa.array(
                [{"at": datetime(2020, 1, 1, tzinfo=timezone.utc)}, None],
                pa.struct([("at", pa.timestamp("us", tz="UTC"))]),
            ),
        }
    )
    buffer = io.BytesIO()
    pq.write_table(table, buffer, row_group_size=1)
    buffer.seek(0)
    assert find_out_of_range_timestamp_columns(pq.ParquetFile(buffer), _create_bounded_caps()) == [
        "bad_at",
        "seconds_at",
    ]
    buffer.seek(0)
    assert (
        find_out_of_range_timestamp_columns(
            pq.ParquetFile(buffer), DestinationCapabilitiesContext()
        )
        == []
    )

    # without statistics the column must be checked
    buffer = io.BytesIO()
    pq.write_table(table.select(["good_at"]), buffer, write_statistics=False)
    buffer.seek(0)
    assert find_out_of_range_timestamp_columns(pq.ParquetFile(buffer), _create_bounded_caps()) == [
        "good_at"
    ]
