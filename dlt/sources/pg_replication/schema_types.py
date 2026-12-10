"""Type mapping for Postgres replication.

The same mapping serves the snapshot hints (read from `pg_catalog`) and the replication hints
(read from pgoutput Relation messages), so both paths produce the same column types.
"""

import json  # noqa: I251 - stdlib parser accepts big ints and NaN like Postgres json
import re
from functools import lru_cache
from typing import Any, Callable, Dict, List, Optional

from dlt.common import Decimal, logger
from dlt.common.data_types.type_helpers import coerce_value
from dlt.common.data_types.typing import TDataType
from dlt.common.schema.typing import TColumnSchema, TColumnType
from dlt.destinations.impl.postgres.factory import PostgresTypeMapper

from .decoders import ColumnType

_DUMMY_VALS: Dict[TDataType, Any] = {
    "bigint": 0,
    "binary": b" ",
    "bool": True,
    "json": [0],
    "date": "2000-01-01",
    "decimal": Decimal(0),
    "double": 0.0,
    "text": "",
    "time": "00:00:00",
    "timestamp": "2000-01-01T00:00:00",
    "wei": 0,
}
"""Dummy values used to replace NULLs in NOT NULL columns in key-only delete records."""

INTERVAL_OID = 1186

_PG_TYPES: Dict[int, str] = {
    16: "boolean",
    17: "bytea",
    20: "bigint",
    21: "smallint",
    23: "integer",
    25: "character varying",  # text
    26: "bigint",  # oid
    701: "double precision",
    1042: "character varying",  # bpchar
    1043: "character varying",
    1082: "date",
    1083: "time without time zone",
    1114: "timestamp without time zone",
    1184: "timestamp with time zone",
    1700: "numeric",
    2950: "character varying",  # uuid
    3802: "jsonb",
    114: "json",
}
"""Maps postgres type OID to type string. Only includes types present in PostgresTypeMapper."""

_DIRECT_TYPES: Dict[int, TColumnType] = {
    700: {"data_type": "double"},  # real; PostgresTypeMapper reads it as text
    INTERVAL_OID: {"data_type": "double"},  # seconds, see `interval_to_seconds`
}


def _get_precision(type_id: int, atttypmod: int) -> Optional[int]:
    """Get precision from postgres type attributes."""
    # https://stackoverflow.com/a/3351120
    if type_id == 21:  # smallint
        return 16
    elif type_id == 23:  # integer
        return 32
    elif type_id == 20:  # bigint
        return 64
    if atttypmod != -1:
        if type_id == 1700:  # numeric
            return ((atttypmod - 4) >> 16) & 65535
        elif type_id in (1083, 1114, 1184):  # time, timestamp, timestamptz
            return atttypmod
        elif type_id == 1043:  # character varying
            return atttypmod - 4
    return None


def _get_scale(type_id: int, atttypmod: int) -> Optional[int]:
    """Get scale from postgres type attributes."""
    # https://stackoverflow.com/a/3351120
    if atttypmod != -1:
        if type_id in (21, 23, 20):  # smallint, integer, bigint
            return 0
        if type_id == 1700:  # numeric
            return (atttypmod - 4) & 65535
    return None


@lru_cache(maxsize=None)
def _type_mapper() -> PostgresTypeMapper:
    from dlt.destinations import postgres

    return PostgresTypeMapper(postgres().capabilities())


def to_dlt_column_type(type_id: int, atttypmod: int, is_array: bool = False) -> TColumnType:
    """Converts a postgres type OID to a dlt column type.

    Arrays map to `json`. Type OIDs not in the mapping default to `text`.
    """
    if is_array:
        return {"data_type": "json"}
    if type_id in _DIRECT_TYPES:
        return dict(_DIRECT_TYPES[type_id])  # type: ignore[return-value]
    pg_type = _PG_TYPES.get(type_id)
    if pg_type is None:
        logger.warning(f"Type OID {type_id} is unknown and will be converted to `text` dlt type")
        pg_type = "character varying"
    precision = _get_precision(type_id, atttypmod)
    scale = _get_scale(type_id, atttypmod)
    dlt_type = _type_mapper().from_destination_type(pg_type, precision, scale)

    if type_id == 1114:  # timestamp without time zone
        dlt_type["timezone"] = False
    elif type_id == 1184:  # timestamp with time zone
        dlt_type["timezone"] = True

    return dlt_type


def to_dlt_column_schema(col: ColumnType, is_array: bool = False) -> TColumnSchema:
    """Converts pypgoutput ColumnType to dlt column schema."""
    return {**to_dlt_column_type(col.type_id, col.atttypmod, is_array), "name": col.name}


def to_dlt_val(
    val: Optional[str],
    data_type: TDataType,
    byte1: str,
    for_delete: bool,
    type_id: Optional[int] = None,
    array_element_type: Optional[TDataType] = None,
) -> Any:
    """Converts pgoutput's text-formatted value into a dlt-compatible value.

    Args:
        val: Text value of the column.
        data_type: dlt data type of the column.
        byte1: `n` (null), `t` (text) or `u` (unchanged TOAST value, not sent).
        for_delete: Replace nulls with dummy values to keep NOT NULL columns valid.
        type_id: Postgres type OID of the column.
        array_element_type: dlt data type of the elements if the column is an array.
    """
    if byte1 == "n":
        # replace None with dummy value to prevent NOT NULL violations in staging table
        return _DUMMY_VALS.get(data_type) if for_delete else None
    if byte1 == "u":
        # unchanged TOAST value that pgoutput does not send; the caller fills it if it can
        return None
    if byte1 != "t":
        raise ValueError(f"Byte1 in replication message must be 'n', 't' or 'u', not '{byte1}'.")

    if array_element_type is not None:
        return parse_array(val, _element_parser(array_element_type))
    if type_id == INTERVAL_OID:
        return interval_to_seconds(val)
    if data_type == "binary":
        # https://www.postgresql.org/docs/current/datatype-binary.html#DATATYPE-BINARY-BYTEA-HEX-FORMAT
        return bytes.fromhex(val.replace("\\x", ""))
    if data_type == "json":
        return json.loads(val)
    return coerce_value(data_type, "text", val)


def _element_parser(data_type: TDataType) -> Callable[[str], Any]:
    """Returns a parser that converts array elements like `to_jsonb` does."""
    if data_type == "bigint":
        return int
    if data_type in ("double", "decimal"):
        return lambda v: (
            float(v)
            if v in ("NaN", "Infinity", "-Infinity") or "." in v or "e" in v.lower()
            else int(v)
        )
    if data_type == "bool":
        return lambda v: v == "t"
    if data_type == "json":
        return json.loads
    return str


def parse_array(value: str, parse_element: Callable[[str], Any] = str) -> List[Any]:
    """Parses a Postgres array literal like `{1,2,NULL}` or `{{a,"b c"},{d,e}}` into lists.

    Bounds decorations (`[1:2]={...}`) are ignored. Unquoted `NULL` becomes `None`.
    """
    if value.startswith("["):
        value = value[value.index("=") + 1 :]
    pos = 0

    def parse() -> List[Any]:
        nonlocal pos
        assert value[pos] == "{"
        pos += 1
        result: List[Any] = []
        if value[pos] == "}":
            pos += 1
            return result
        while True:
            if value[pos] == "{":
                result.append(parse())
            elif value[pos] == '"':
                pos += 1
                chars = []
                while value[pos] != '"':
                    if value[pos] == "\\":
                        pos += 1
                    chars.append(value[pos])
                    pos += 1
                pos += 1
                result.append(parse_element("".join(chars)))
            else:
                start = pos
                while value[pos] not in ",}":
                    pos += 1
                token = value[start:pos].strip()
                result.append(None if token.upper() == "NULL" else parse_element(token))
            if value[pos] == ",":
                pos += 1
                continue
            assert value[pos] == "}"
            pos += 1
            return result

    return parse()


_INTERVAL_UNITS = {
    "year": 365.25 * 86400,
    "mon": 30 * 86400,
    "day": 86400,
}
_INTERVAL_RE = re.compile(r"(-?\d+)\s+(years?|mons?|days?)")
_INTERVAL_TIME_RE = re.compile(r"([+-])?(\d+):(\d{2}):(\d{2}(?:\.\d+)?)")


def interval_to_seconds(value: str) -> float:
    """Converts an interval in the default `postgres` IntervalStyle to seconds.

    Uses the same unit lengths as `EXTRACT(EPOCH FROM interval)`: a month is 30 days and a
    year is 365.25 days.
    """
    total = 0.0
    for amount, unit in _INTERVAL_RE.findall(value):
        total += int(amount) * _INTERVAL_UNITS[unit.rstrip("s")]
    time_match = _INTERVAL_TIME_RE.search(value)
    if time_match:
        sign, hours, minutes, seconds = time_match.groups()
        seconds_total = int(hours) * 3600 + int(minutes) * 60 + float(seconds)
        total += -seconds_total if sign == "-" else seconds_total
    elif not _INTERVAL_RE.search(value):
        raise ValueError(f"Cannot parse interval {value!r}. Set IntervalStyle to 'postgres'.")
    return total
