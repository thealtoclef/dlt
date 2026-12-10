"""Type mapping for Spanner replication (GoogleSQL dialect).

Types are described like the `column_types` of change stream records:
`{"code": "ARRAY", "array_element_type": {"code": "INT64"}}`. The snapshot reads the same shape
from query metadata, so both paths produce the same dlt column types.

Change streams encode values the way the Spanner API does: INT64, NUMERIC and ENUM as strings,
FLOAT64 as numbers (or `"NaN"`, `"Infinity"`, `"-Infinity"`), BYTES and PROTO as base64, JSON as
JSON text, DATE and TIMESTAMP as RFC 3339 text.
"""

import base64
import datetime
import json  # noqa: I251 - stdlib parser and formatting of JSON text are part of the output
from typing import Any, Dict, List, Mapping, Optional, Sequence

from dlt.common import Decimal, logger
from dlt.common.schema.typing import TColumnType
from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.time import ensure_pendulum_datetime

TSpannerType = Mapping[str, Any]
"""A Spanner type, for example `{"code": "ARRAY", "array_element_type": {"code": "STRING"}}`."""

NUMERIC_PRECISION = 38
NUMERIC_SCALE = 9

_SCALAR_TYPES: Dict[str, TColumnType] = {
    "BOOL": {"data_type": "bool"},
    "INT64": {"data_type": "bigint"},
    "FLOAT64": {"data_type": "double"},
    "FLOAT32": {"data_type": "double"},
    "NUMERIC": {"data_type": "decimal", "precision": NUMERIC_PRECISION, "scale": NUMERIC_SCALE},
    "STRING": {"data_type": "text"},
    "BYTES": {"data_type": "binary"},
    "DATE": {"data_type": "date"},
    "TIMESTAMP": {"data_type": "timestamp", "timezone": True},
    "JSON": {"data_type": "json"},
    "UUID": {"data_type": "text"},
    "INTERVAL": {"data_type": "text"},
    # ENUM values are their int64 numbers, PROTO values their serialized bytes
    "ENUM": {"data_type": "bigint"},
    "PROTO": {"data_type": "binary"},
}


def type_code(spanner_type: TSpannerType) -> str:
    return str(spanner_type.get("code", "")).upper()


def to_dlt_column_type(spanner_type: TSpannerType) -> TColumnType:
    """Converts a Spanner type to a dlt column type. Arrays map to `json`, unknown types to `text`."""
    code = type_code(spanner_type)
    if code == "ARRAY":
        return {"data_type": "json"}
    if code not in _SCALAR_TYPES:
        logger.warning(f"Spanner type {code} is unknown and will be converted to `text` dlt type")
        return {"data_type": "text"}
    return dict(_SCALAR_TYPES[code])  # type: ignore[return-value]


def to_dlt_val(val: Any, spanner_type: TSpannerType) -> Any:
    """Converts a change stream value to the value the snapshot produces for the same column."""
    if val is None:
        return None
    code = type_code(spanner_type)
    if code in ("INT64", "ENUM"):
        return int(val)
    if code in ("FLOAT64", "FLOAT32"):
        return float(val)
    if code == "NUMERIC":
        return Decimal(val)
    if code == "BOOL":
        return val if isinstance(val, bool) else str(val).lower() == "true"
    if code in ("BYTES", "PROTO"):
        return base64.b64decode(val)
    if code == "DATE":
        return datetime.date.fromisoformat(val)
    if code == "TIMESTAMP":
        return ensure_pendulum_datetime(val)
    if code == "JSON":
        return json.loads(val) if isinstance(val, str) else val
    if code == "ARRAY":
        return array_to_json(val, spanner_type.get("array_element_type") or {})
    return val if isinstance(val, str) else json.dumps(val)


_NON_FINITE = {float("inf"): "Infinity", float("-inf"): "-Infinity"}


def array_to_json(values: Sequence[Any], element_type: TSpannerType) -> List[Any]:
    """Converts array elements to JSON values. Snapshot and change stream arrays both pass here.

    Accepts the change stream encoding (INT64 and NUMERIC as strings, NaN as `"NaN"`) and the
    values ConnectorX reads (ints, floats, decimals). Numbers become JSON numbers, NaN and
    infinities strings like in the Spanner API, BYTES stay base64, DATE and TIMESTAMP RFC 3339.
    """
    return [_to_json_element(v, element_type) for v in values]


def _to_json_element(val: Any, spanner_type: TSpannerType) -> Any:
    code = type_code(spanner_type)
    if val is None or (val == "NULL" and code != "STRING"):
        # the emulator encodes NULL elements of non-string arrays as "NULL"
        return None
    if code in ("INT64", "ENUM"):
        return int(val)
    if code in ("FLOAT64", "FLOAT32", "NUMERIC"):
        number = float(val)
        if number != number:
            return "NaN"
        return _NON_FINITE.get(number, number)
    if code == "JSON":
        return json.loads(val) if isinstance(val, str) else val
    if code == "ARRAY":
        return array_to_json(val, spanner_type.get("array_element_type") or {})
    if code == "BYTES" and isinstance(val, (bytes, bytearray)):
        return base64.b64encode(val).decode("ascii")
    # BOOL, STRING, BYTES (base64), DATE and TIMESTAMP keep their JSON form
    return val


def snapshot_select_expression(escaped_name: str, spanner_type: TSpannerType) -> str:
    """Returns the SELECT expression that reads a column like the change stream encodes it.

    ENUM is read as its number, PROTO as its bytes. Arrays are read as they are and converted
    to JSON text by `arrays_to_json_text`, because the emulator lacks `TO_JSON_STRING` on
    arrays.
    """
    code = type_code(spanner_type)
    if code == "ENUM":
        return f"CAST({escaped_name} AS INT64) AS {escaped_name}"
    if code == "PROTO":
        return f"CAST({escaped_name} AS BYTES) AS {escaped_name}"
    return escaped_name


def arrays_to_json_text(table: pa.Table, array_types: Mapping[str, TSpannerType]) -> pa.Table:
    """Replaces the array columns of a snapshot batch with JSON text.

    ConnectorX reads arrays of BOOL, INT64, FLOAT32, FLOAT64, NUMERIC and STRING as Arrow lists
    and other arrays as their API encoding in JSON text. `array_types` maps column names to the
    array types.
    """
    for name, spanner_type in array_types.items():
        index = table.schema.get_field_index(name)
        if index < 0:
            continue
        element_type = spanner_type.get("array_element_type") or {}
        texts = []
        for value in table.column(index).to_pylist():
            if isinstance(value, str):
                value = json.loads(value)
            texts.append(
                None
                if value is None
                else json.dumps(array_to_json(value, element_type), separators=(",", ":"))
            )
        table = table.set_column(index, pa.field(name, pa.string()), pa.array(texts, pa.string()))
    return table


def from_type_proto(type_pb: Any) -> Dict[str, Any]:
    """Converts a `google.cloud.spanner_v1.Type` to the dict shape of change stream types."""
    from google.cloud.spanner_v1 import TypeCode

    result: Dict[str, Any] = {"code": TypeCode(type_pb.code).name}
    if result["code"] == "ARRAY":
        result["array_element_type"] = from_type_proto(type_pb.array_element_type)
    return result


def parse_duration(value: Optional[str]) -> Optional[datetime.timedelta]:
    """Parses Spanner retention durations like `7d`, `36h`, `90m` or `3600s`."""
    if not value:
        return None
    value = value.strip().strip("'\"").lower()
    units = {"d": "days", "h": "hours", "m": "minutes", "s": "seconds"}
    unit = units.get(value[-1])
    if unit is None:
        raise ValueError(f"Cannot parse Spanner duration {value!r}")
    return datetime.timedelta(**{unit: float(value[:-1])})
