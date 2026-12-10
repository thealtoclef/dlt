"""Type mapping for MySQL replication.

Column types come from two places that must agree, otherwise dlt creates variant columns:
- `INFORMATION_SCHEMA.COLUMNS` (`catalog_column_type`): used for snapshot and replication hints.
- binlog column metadata (`to_dlt_column_schema`): fallback for columns the catalog misses.
The binlog cannot tell TEXT from BLOB or give DATETIME precision, so catalog hints take precedence.
"""

import codecs
import datetime
import json  # noqa: I251 - stdlib formatting of GeoJSON text is part of the output
from functools import lru_cache
from typing import Any, Dict, List, Optional

from dlt.common import Decimal, logger
from dlt.common.pendulum import pendulum
from dlt.common.data_types.typing import TDataType
from dlt.common.schema.typing import TColumnSchema, TColumnType
from plpygis import Geometry  # type: ignore[import-untyped]
from pymysqlreplication.column import Column  # type: ignore[import-untyped]
from pymysqlreplication.constants import FIELD_TYPE  # type: ignore[import-untyped]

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

DEFAULT_DECIMAL_PRECISION = 38
DEFAULT_DECIMAL_SCALE = 9

INTEGER_TYPES = {"tinyint", "smallint", "mediumint", "int", "integer", "bigint", "year", "bit"}
FLOAT_TYPES = {"float", "double", "real"}
DECIMAL_TYPES = {"decimal", "numeric"}
TEXT_TYPES = {"char", "varchar", "tinytext", "text", "mediumtext", "longtext", "enum", "set"}
BINARY_TYPES = {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"}
GEOMETRY_TYPES = {
    "geometry",
    "point",
    "linestring",
    "polygon",
    "multipoint",
    "multilinestring",
    "multipolygon",
    "geometrycollection",
    "geomcollection",
}


_UNSIGNED_PRECISION = {"tinyint": 16, "smallint": 32, "mediumint": 32, "int": 64, "bigint": 64}


def catalog_column_type(
    data_type: str,
    numeric_precision: Optional[int] = None,
    numeric_scale: Optional[int] = None,
    datetime_precision: Optional[int] = None,
    unsigned: bool = False,
) -> TColumnType:
    """Maps an `INFORMATION_SCHEMA.COLUMNS.DATA_TYPE` to a dlt column type.

    Unsigned integers get the precision of the next wider signed type: ConnectorX reads them
    as unsigned Arrow types, whose bit width would otherwise size the destination column.
    """
    dt = data_type.lower()
    if dt in INTEGER_TYPES:
        if unsigned and dt in _UNSIGNED_PRECISION:
            return {"data_type": "bigint", "precision": _UNSIGNED_PRECISION[dt]}
        return {"data_type": "bigint"}
    if dt in FLOAT_TYPES:
        return {"data_type": "double"}
    if dt in DECIMAL_TYPES:
        return {
            "data_type": "decimal",
            "precision": numeric_precision or DEFAULT_DECIMAL_PRECISION,
            "scale": numeric_scale if numeric_scale is not None else DEFAULT_DECIMAL_SCALE,
        }
    if dt in ("datetime", "timestamp"):
        return {"data_type": "timestamp", "precision": _time_precision(datetime_precision)}
    if dt == "time":
        return {"data_type": "time", "precision": _time_precision(datetime_precision)}
    if dt == "date":
        return {"data_type": "date"}
    if dt == "json":
        return {"data_type": "json"}
    if dt in BINARY_TYPES:
        return {"data_type": "binary"}
    # text types, geometry (as GeoJSON text) and anything unknown
    return {"data_type": "text"}


def _time_precision(datetime_precision: Optional[int]) -> int:
    # number of fractional second digits, as in MySQL
    return 6 if datetime_precision is None else datetime_precision


@lru_cache(maxsize=None)
def _type_mapper(type_id: int) -> TColumnType:
    """Maps a binlog field type id to a dlt column type."""
    if type_id in {
        FIELD_TYPE.TINY,
        FIELD_TYPE.SHORT,
        FIELD_TYPE.INT24,
        FIELD_TYPE.LONG,
        FIELD_TYPE.LONGLONG,
        FIELD_TYPE.YEAR,
        FIELD_TYPE.BIT,
    }:
        return {"data_type": "bigint"}
    if type_id in {FIELD_TYPE.FLOAT, FIELD_TYPE.DOUBLE}:
        return {"data_type": "double"}
    if type_id in {FIELD_TYPE.DECIMAL, FIELD_TYPE.NEWDECIMAL}:
        return {
            "data_type": "decimal",
            "precision": DEFAULT_DECIMAL_PRECISION,
            "scale": DEFAULT_DECIMAL_SCALE,
        }
    if type_id in {
        FIELD_TYPE.DATETIME,
        FIELD_TYPE.DATETIME2,
        FIELD_TYPE.TIMESTAMP,
        FIELD_TYPE.TIMESTAMP2,
    }:
        return {"data_type": "timestamp", "precision": 6}
    if type_id == FIELD_TYPE.DATE:
        return {"data_type": "date"}
    if type_id in {FIELD_TYPE.TIME, FIELD_TYPE.TIME2}:
        return {"data_type": "time", "precision": 6}
    if type_id in {
        FIELD_TYPE.STRING,
        FIELD_TYPE.VAR_STRING,
        FIELD_TYPE.VARCHAR,
        FIELD_TYPE.CHAR,
        FIELD_TYPE.ENUM,
        FIELD_TYPE.SET,
        FIELD_TYPE.GEOMETRY,
    }:
        return {"data_type": "text"}
    if type_id in {
        FIELD_TYPE.TINY_BLOB,
        FIELD_TYPE.MEDIUM_BLOB,
        FIELD_TYPE.LONG_BLOB,
        FIELD_TYPE.BLOB,
    }:
        # TEXT columns share these type ids. Catalog hints tell them apart.
        return {"data_type": "binary"}
    if type_id == FIELD_TYPE.JSON:
        return {"data_type": "json"}

    logger.warning(f"MySQL type ID {type_id} is not explicitly handled, mapping to 'text'")
    return {"data_type": "text"}


def to_dlt_column_type(type_id: int) -> TColumnType:
    """Converts a binlog field type id to a dlt column type. Unknown types map to `text`."""
    return dict(_type_mapper(type_id))  # type: ignore[return-value]


def to_dlt_column_schema(col: Column) -> TColumnSchema:
    """Converts a binlog column to a dlt column schema."""
    column_type = to_dlt_column_type(col.type)
    if column_type["data_type"] == "decimal" and getattr(col, "precision", None):
        column_type["precision"] = col.precision
        column_type["scale"] = getattr(col, "decimals", DEFAULT_DECIMAL_SCALE)
    return {**column_type, "name": col.name}


def to_dlt_val(
    val: Any,
    type_id: int,
    data_type: TDataType,
    for_delete: bool,
    set_values: Optional[List[str]] = None,
) -> Any:
    """Converts a value decoded from the binlog into a dlt-compatible value.

    SET members are joined in the order of `set_values`, the definition order, like MySQL
    shows them.
    """
    if val is None:
        if for_delete:
            # replace None with dummy value to prevent NOT NULL violations in staging table
            return _DUMMY_VALS.get(data_type)
        return None

    if isinstance(val, datetime.datetime):
        # pymysqlreplication builds TIMESTAMP values with `utcfromtimestamp`, in UTC. DATETIME
        # has no time zone; it is read as UTC like the snapshot does.
        return pendulum.instance(val, "UTC")

    if isinstance(val, datetime.date):
        return val

    if isinstance(val, datetime.timedelta):
        if type_id in (FIELD_TYPE.TIME, FIELD_TYPE.TIME2) and datetime.timedelta(
            0
        ) <= val < datetime.timedelta(days=1):
            return (datetime.datetime.min + val).time()
        # out-of-range TIME values ('-01:00:00', '838:59:59') do not fit a time of day
        return str(val)

    if type_id == FIELD_TYPE.JSON:
        return _json_bytes_to_string(val)

    if type_id == FIELD_TYPE.GEOMETRY:
        srid = int.from_bytes(val[:4], byteorder="little")
        return json.dumps(Geometry(val[4:], srid=srid).geojson)

    if type_id == FIELD_TYPE.BIT:
        return int(val, 2) if isinstance(val, str) else int(val)

    if isinstance(val, set):
        if set_values:
            return ",".join(v for v in set_values if v in val)
        return ",".join(sorted(val))

    if isinstance(val, bytes):
        if data_type == "binary":
            return val
        if data_type == "text":
            return val.decode("utf-8", errors="replace")
        return codecs.encode(val, "hex").decode("utf-8")

    return val


def _json_bytes_to_string(data: Any) -> Any:
    if isinstance(data, bytes):
        return data.decode()

    if isinstance(data, dict):
        return dict(map(_json_bytes_to_string, data.items()))

    if isinstance(data, tuple):
        return tuple(map(_json_bytes_to_string, data))

    if isinstance(data, list):
        return list(map(_json_bytes_to_string, data))

    return data
