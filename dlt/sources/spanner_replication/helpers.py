"""Snapshot and change stream helpers for Spanner replication.

A run replicates the changes committed after the saved position (`last_commit_ts`) up to the
time the run starts. Every change stream query gets that time as `end_timestamp`, so each
partition query ends by itself and the run finishes once all partitions are read. The position
moves only when the run completes, like the slot position of `pg_replication`.

Snapshots read the current data with ConnectorX in primary key chunks, each chunk its own short
read after the replication position was captured. The change stream replays the changes since the
position, also those a chunk already holds (at-least-once).
"""

import base64
import contextlib
import fnmatch
import datetime
import os
import queue
import re
import tempfile
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import (
    Any,
    Callable,
    Deque,
    Dict,
    Generator,
    Iterable,
    Iterator,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    Set,
    Tuple,
    Type,
    Union,
)
from urllib.parse import quote

import dlt
from dlt.common import Decimal, logger
from dlt.common.configuration.specs import GcpServiceAccountCredentials
from dlt.common.configuration.specs.config_section_context import ConfigSectionContext
from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.schema.typing import TTableSchemaColumns, TWriteDisposition
from dlt.common.schema.utils import merge_column
from dlt.common.storages.load_package import load_package_state
from dlt.common.typing import TDataItem
from dlt.extract import DltResource
from dlt.extract.items import DataItemWithMeta
from dlt.sources.config import with_config
from google.api_core.datetime_helpers import DatetimeWithNanoseconds
from google.api_core.exceptions import (
    Aborted,
    DeadlineExceeded,
    InternalServerError,
    InvalidArgument,
    NotFound,
    ResourceExhausted,
    ServiceUnavailable,
)
from google.cloud import spanner
from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.database import Database

from dlt.sources.helpers.replication import (
    C_DLT_DELETED_TS,
    C_DLT_LSN,
    DataLossError,
    DEFAULT_RETRY_POLICY,
    RetryPolicy,
    TArrowReader,
    filter_tables,
    read_connectorx_arrow,
    replication_columns,
    snapshot_table_resource,
)
from .exceptions import NullKeyError
from .schema_types import (
    TSpannerType,
    arrays_to_json_text,
    from_type_proto,
    parse_duration,
    snapshot_select_expression,
    to_dlt_column_type,
    to_dlt_val,
    type_code,
)

LAST_COMMIT_TS = "last_commit_ts"
"""Resource state key: commit timestamp up to which all changes were replicated (RFC 3339)."""

FULL_ROW_VALUE_CAPTURE_TYPES = ("NEW_ROW", "NEW_ROW_AND_OLD_VALUES")
"""Value capture types whose records hold all tracked columns of inserted and updated rows."""

DEFAULT_VALUE_CAPTURE_TYPE = "NEW_ROW_AND_OLD_VALUES"
DEFAULT_CHANGE_STREAM_RETENTION = datetime.timedelta(days=7)
DEFAULT_SNAPSHOT_CHUNK_SIZE = 500_000
"""Rows per snapshot chunk. Each chunk is its own short read, so no read can outlive the
version retention period of the database (one hour by default)."""

CHUNKABLE_KEY_TYPES = ("INT64", "STRING", "BYTES", "TIMESTAMP", "DATE", "NUMERIC", "BOOL", "UUID")
"""Key types the snapshot pages by. Float keys (NaN compares false) and ENUM keys are not."""

EMULATOR_HOST_ENV = "SPANNER_EMULATOR_HOST"

_IDENTIFIER = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")


class ColumnInfo(NamedTuple):
    """Column metadata of a table: name, type (change stream shape) and nullability."""

    name: str
    spanner_type: Dict[str, Any]
    nullable: bool


# ---------------------------------------------------------------------------
# Connections
# ---------------------------------------------------------------------------


def get_database(
    credentials: GcpServiceAccountCredentials,
    instance_id: str,
    database_id: str,
    project_id: Optional[str] = None,
) -> Database:
    """Returns a Spanner database handle.

    With `SPANNER_EMULATOR_HOST` set, the client connects to the emulator without credentials.
    """
    project = project_id or credentials.project_id
    if not project:
        raise ValueError("Set `project_id` or the `project_id` of the credentials.")
    if os.environ.get(EMULATOR_HOST_ENV):
        client = spanner.Client(project=project)
    else:
        client = spanner.Client(project=project, credentials=credentials.to_native_credentials())
    database: Database = client.instance(instance_id).database(database_id)
    return database


def connectorx_conn(
    project_id: str,
    instance_id: str,
    database_id: str,
    read_timestamp: Optional[datetime.datetime] = None,
    data_boost: bool = False,
) -> str:
    """Returns the ConnectorX connection string of the database."""
    options = {}
    if read_timestamp is not None:
        options["read_timestamp"] = to_rfc3339(read_timestamp)
    if data_boost:
        options["data_boost"] = "true"
    query = "&".join(f"{k}={quote(v, safe='')}" for k, v in options.items())
    conn = f"spanner://projects/{project_id}/instances/{instance_id}/databases/{database_id}"
    return f"{conn}?{query}" if query else conn


@contextlib.contextmanager
def application_credentials(credentials: GcpServiceAccountCredentials) -> Iterator[None]:
    """Points `GOOGLE_APPLICATION_CREDENTIALS` at the service account for the duration.

    ConnectorX authenticates with Application Default Credentials. Default credentials and the
    emulator need nothing; a service account from the dlt config is written to a private
    temporary file.
    """
    if (
        os.environ.get(EMULATOR_HOST_ENV)
        or credentials.has_default_credentials()
        or not credentials.private_key
    ):
        yield
        return
    previous = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    with tempfile.TemporaryDirectory() as tmp_dir:
        path = os.path.join(tmp_dir, "credentials.json")
        with open(os.open(path, os.O_CREAT | os.O_WRONLY, 0o600), "w", encoding="utf-8") as f:
            f.write(credentials.to_native_representation())
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = path
        try:
            yield
        finally:
            if previous is None:
                os.environ.pop("GOOGLE_APPLICATION_CREDENTIALS", None)
            else:
                os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = previous


def _query(
    database: Database,
    sql: str,
    params: Optional[Dict[str, Any]] = None,
    types: Optional[Dict[str, Any]] = None,
) -> List[List[Any]]:
    with database.snapshot() as snapshot:
        return [list(row) for row in snapshot.execute_sql(sql, params=params, param_types=types)]


def current_timestamp(database: Database) -> DatetimeWithNanoseconds:
    """Returns the current time of the database (strong read)."""
    return _query(database, "SELECT CURRENT_TIMESTAMP()")[0][0]  # type: ignore[no-any-return]


# ---------------------------------------------------------------------------
# Setup and catalog
# ---------------------------------------------------------------------------


def source_setup(
    database: Database,
    schema_name: str,
    change_stream_name: str,
    include_tables: Optional[Union[str, List[str]]] = None,
    exclude_tables: Optional[Union[str, List[str]]] = None,
) -> Dict[str, Any]:
    """Validates the database and the change stream, and discovers the tables.

    Returns:
        Dict[str, Any]:
            - 'tables': table names after filtering
            - 'columns_info': column metadata per table
            - 'primary_keys': primary key columns per table
            - 'change_stream_retention': how long the change stream keeps records
    """
    _check_identifier(change_stream_name, "change stream name")
    dialect = _database_option(database, "database_dialect") or "GOOGLE_STANDARD_SQL"
    if dialect != "GOOGLE_STANDARD_SQL":
        raise ValueError(
            f"Database dialect {dialect} is not supported. spanner_replication reads GoogleSQL"
            " databases."
        )

    tables = discover_tables(database, schema_name, include_tables, exclude_tables)
    if not tables:
        raise ValueError(f"No tables found in schema '{schema_name}' after filtering")

    if not change_stream_exists(database, change_stream_name):
        raise ValueError(
            f"Change stream '{change_stream_name}' does not exist. Create it, for example with"
            f" `CREATE CHANGE STREAM {change_stream_name} FOR ALL OPTIONS (value_capture_type ="
            f" '{DEFAULT_VALUE_CAPTURE_TYPE}', retention_period = '7d')`."
        )
    validate_change_stream(database, change_stream_name, schema_name, tables)

    return {
        "tables": tables,
        "columns_info": get_columns_info(database, schema_name, tables),
        "primary_keys": get_primary_keys(database, schema_name, tables),
        "change_stream_retention": get_change_stream_retention(database, change_stream_name),
    }


def discover_tables(
    database: Database,
    schema_name: str,
    include_tables: Optional[Union[str, List[str]]] = None,
    exclude_tables: Optional[Union[str, List[str]]] = None,
) -> List[str]:
    """Returns the base tables of `schema_name` that pass the include/exclude globs."""
    rows = _query(
        database,
        "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES"
        " WHERE TABLE_SCHEMA = @schema AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME",
        {"schema": schema_name},
        {"schema": param_types.STRING},
    )
    if not rows:
        logger.warning(f"Schema '{schema_name}' has no tables")
    return filter_tables([row[0] for row in rows], include_tables, exclude_tables)


def get_columns_info(
    database: Database,
    schema_name: str,
    tables: Sequence[str],
) -> Dict[str, List[ColumnInfo]]:
    """Reads column names and types from query metadata, nullability from the catalog.

    Query metadata gives the type codes the change stream uses (also for PROTO and ENUM
    columns, whose catalog type is the proto name). Leaves out tables dropped since they were
    discovered.
    """
    catalog = _query(
        database,
        "SELECT TABLE_NAME, COLUMN_NAME, IS_NULLABLE, IS_GENERATED"
        " FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = @schema",
        {"schema": schema_name},
        {"schema": param_types.STRING},
    )
    nullable = {(row[0], row[1]): row[2] == "YES" for row in catalog}
    keys = get_primary_keys(database, schema_name, tables)
    # change streams do not watch generated columns, except key columns: replicated rows would
    # write NULL into them
    generated = {
        (row[0], row[1])
        for row in catalog
        if (row[3] or "NEVER") != "NEVER" and row[1] not in keys.get(row[0], [])
    }
    columns_info: Dict[str, List[ColumnInfo]] = {}
    for table_name in tables:
        with database.snapshot() as snapshot:
            result = snapshot.execute_sql(
                f"SELECT * FROM {qualified_table_name(schema_name, table_name)} LIMIT 0"
            )
            try:
                list(result)
            except (InvalidArgument, NotFound) as ex:
                if "Table not found" not in str(ex):
                    raise
                logger.warning(f"Table {table_name} no longer exists.")
                continue
            skipped = [f.name for f in result.fields if (table_name, f.name) in generated]
            if skipped:
                logger.warning(
                    f"Generated columns {skipped} of table {table_name} are not replicated:"
                    " change streams do not record them."
                )
            columns_info[table_name] = [
                ColumnInfo(
                    field.name,
                    from_type_proto(field.type_),
                    nullable.get((table_name, field.name), True),
                )
                for field in result.fields
                if (table_name, field.name) not in generated
            ]
    return columns_info


def get_primary_keys(
    database: Database, schema_name: str, tables: Sequence[str]
) -> Dict[str, List[str]]:
    rows = _query(
        database,
        "SELECT TABLE_NAME, COLUMN_NAME FROM INFORMATION_SCHEMA.INDEX_COLUMNS"
        " WHERE TABLE_SCHEMA = @schema AND INDEX_NAME = 'PRIMARY_KEY'"
        " ORDER BY TABLE_NAME, ORDINAL_POSITION",
        {"schema": schema_name},
        {"schema": param_types.STRING},
    )
    wanted = set(tables)
    keys: Dict[str, List[str]] = {}
    for table_name, column_name in rows:
        if table_name in wanted:
            keys.setdefault(table_name, []).append(column_name)
    return keys


def build_column_hints(
    columns_info: Mapping[str, Sequence[ColumnInfo]],
) -> Dict[str, TTableSchemaColumns]:
    """Builds dlt column hints from column metadata. Shared by snapshot and replication."""
    return {
        table_name: {
            col.name: {"name": col.name, **to_dlt_column_type(col.spanner_type)} for col in columns
        }
        for table_name, columns in columns_info.items()
    }


def build_snapshot_query(
    table_name: str, schema_name: str, columns: Sequence[ColumnInfo], where: str = ""
) -> str:
    """Builds the snapshot SELECT. It must stay root-partitionable for partitioned reads, so it
    filters a chunk by a key range and has no ORDER BY or LIMIT."""
    if not columns:
        raise ValueError(f"Table {qualified_table_name(schema_name, table_name)} has no columns")
    select = ", ".join(
        snapshot_select_expression(escape_identifier(col.name), col.spanner_type) for col in columns
    )
    query = f"SELECT {select} FROM {qualified_table_name(schema_name, table_name)}"
    return f"{query} WHERE {where}" if where else query


# ---------------------------------------------------------------------------
# Snapshot chunks: keyset pagination over the primary key
# ---------------------------------------------------------------------------

TKey = Tuple[Any, ...]
"""Values of the primary key columns of a row. NULL is a valid key value in Spanner."""


def sql_literal(value: Any, spanner_type: TSpannerType) -> str:
    """GoogleSQL literal of a key value as the Python client returns it.

    Strings and bytes travel base64 encoded, so no value needs escaping.
    """
    code = type_code(spanner_type)
    if value is None:
        return f"CAST(NULL AS {code})"
    if code == "INT64":
        return str(int(value))
    if code == "BOOL":
        return "TRUE" if value else "FALSE"
    if code == "STRING":
        encoded = base64.b64encode(str(value).encode("utf-8")).decode("ascii")
        return f"CAST(FROM_BASE64('{encoded}') AS STRING)"
    if code == "BYTES":
        # the client returns BYTES values base64 encoded already
        encoded = value.decode("ascii") if isinstance(value, bytes) else str(value)
        return f"FROM_BASE64('{encoded}')"
    if code == "TIMESTAMP":
        return f"TIMESTAMP '{to_rfc3339(value)}'"
    if code == "DATE":
        return f"DATE '{value.isoformat()}'"
    if code == "NUMERIC":
        return f"NUMERIC '{format(Decimal(value), 'f')}'"
    if code == "UUID":
        return f"CAST('{uuid.UUID(str(value))}' AS UUID)"
    raise ValueError(f"No literal for key type {code}")


def _key_eq(column: str, value: Any, spanner_type: TSpannerType) -> str:
    return (
        f"{column} IS NULL" if value is None else f"{column} = {sql_literal(value, spanner_type)}"
    )


def _key_gt(column: str, value: Any, spanner_type: TSpannerType) -> str:
    # NULL sorts first: every non-NULL value is greater
    return (
        f"{column} IS NOT NULL"
        if value is None
        else f"{column} > {sql_literal(value, spanner_type)}"
    )


def _key_lt(column: str, value: Any, spanner_type: TSpannerType) -> str:
    if value is None:
        return "FALSE"
    return f"({column} IS NULL OR {column} < {sql_literal(value, spanner_type)})"


def _lexicographic(
    keys: Sequence[ColumnInfo],
    values: TKey,
    compare: Callable[[str, Any, TSpannerType], str],
    or_equal: bool,
) -> str:
    """Row comparison `keys <op> values` in ascending order with NULLs first, written as an OR
    chain: Spanner has no tuple comparison."""
    columns = [escape_identifier(k.name) for k in keys]
    terms = []
    for i, (column, key) in enumerate(zip(columns, keys)):
        prefix = [_key_eq(columns[j], values[j], keys[j].spanner_type) for j in range(i)]
        terms.append(" AND ".join(prefix + [compare(column, values[i], key.spanner_type)]))
    if or_equal:
        terms.append(
            " AND ".join(_key_eq(c, v, k.spanner_type) for c, v, k in zip(columns, values, keys))
        )
    return " OR ".join(f"({t})" for t in terms)


def key_range_filter(
    keys: Sequence[ColumnInfo], after: Optional[TKey], up_to: Optional[TKey]
) -> str:
    """Filter of the chunk `after < key <= up_to`; None leaves that end open."""
    parts = []
    if after is not None:
        parts.append(f"({_lexicographic(keys, after, _key_gt, or_equal=False)})")
    if up_to is not None:
        parts.append(f"({_lexicographic(keys, up_to, _key_lt, or_equal=True)})")
    return " AND ".join(parts)


def chunk_boundary_query(
    table_name: str,
    schema_name: str,
    keys: Sequence[ColumnInfo],
    after: Optional[TKey],
    chunk_size: int,
) -> str:
    """Query of the last key of the chunk that starts after `after`. Reads key columns only."""
    columns = ", ".join(escape_identifier(k.name) for k in keys)
    where = key_range_filter(keys, after, None)
    return (
        f"SELECT {columns} FROM {qualified_table_name(schema_name, table_name)}"
        + (f" WHERE {where}" if where else "")
        + f" ORDER BY {columns} LIMIT 1 OFFSET {int(chunk_size) - 1}"
    )


def iter_key_chunks(
    next_boundary: Callable[[Optional[TKey]], Optional[TKey]],
) -> Iterator[Tuple[Optional[TKey], Optional[TKey]]]:
    """Yields `(after, up_to)` key ranges that cover the whole key space without overlap.

    `next_boundary(after)` returns the last key of the next full chunk, or None when fewer rows
    than a chunk remain; that range is left open at the top, so rows inserted meanwhile are read.
    """
    after: Optional[TKey] = None
    while True:
        up_to = next_boundary(after)
        if up_to is not None and up_to == after:
            # the key filter did not exclude the previous boundary: paging would never end
            raise RuntimeError(f"Snapshot chunk boundary did not advance past key {after!r}")
        yield after, up_to
        if up_to is None:
            return
        after = up_to


def chunk_keys(
    columns: Sequence[ColumnInfo], primary_key: Sequence[str]
) -> Optional[List[ColumnInfo]]:
    """Key columns to page by, or None if the table must be read in one query."""
    by_name = {c.name: c for c in columns}
    if not primary_key or any(k not in by_name for k in primary_key):
        return None
    keys = [by_name[k] for k in primary_key]
    if any(type_code(k.spanner_type) not in CHUNKABLE_KEY_TYPES for k in keys):
        return None
    return keys


def change_stream_exists(database: Database, change_stream_name: str) -> bool:
    rows = _query(
        database,
        "SELECT 1 FROM INFORMATION_SCHEMA.CHANGE_STREAMS WHERE CHANGE_STREAM_NAME = @name",
        {"name": change_stream_name},
        {"name": param_types.STRING},
    )
    return bool(rows)


def change_stream_options(database: Database, change_stream_name: str) -> Dict[str, str]:
    rows = _query(
        database,
        "SELECT OPTION_NAME, OPTION_VALUE FROM INFORMATION_SCHEMA.CHANGE_STREAM_OPTIONS"
        " WHERE CHANGE_STREAM_NAME = @name",
        {"name": change_stream_name},
        {"name": param_types.STRING},
    )
    return {name: value for name, value in rows}


def validate_change_stream(
    database: Database, change_stream_name: str, schema_name: str, tables: Sequence[str]
) -> None:
    """Checks that the change stream records full rows of all columns of `tables`."""
    options = change_stream_options(database, change_stream_name)
    partition_mode = options.get("partition_mode", "IMMUTABLE_KEY_RANGE")
    if partition_mode != "IMMUTABLE_KEY_RANGE":
        raise ValueError(
            f"Change stream '{change_stream_name}' uses partition_mode '{partition_mode}'."
            " Only IMMUTABLE_KEY_RANGE change streams (the default) are supported."
        )
    excluded = [
        option
        for option in ("exclude_insert", "exclude_update", "exclude_delete")
        if _option_true(options.get(option))
    ]
    if excluded:
        raise ValueError(
            f"Change stream '{change_stream_name}' sets {excluded}, so it does not record all"
            " changes. Use a change stream that records inserts, updates and deletes."
        )
    if _option_true(options.get("exclude_ttl_deletes")):
        logger.warning(
            f"Change stream '{change_stream_name}' excludes TTL deletes: rows that Spanner"
            " deletes by their row deletion policy stay in the destination."
        )
    if _option_true(options.get("allow_txn_exclusion")):
        logger.warning(
            f"Change stream '{change_stream_name}' allows transactions to exclude themselves"
            " (allow_txn_exclusion): their changes are not replicated."
        )
    value_capture_type = options.get("value_capture_type", "OLD_AND_NEW_VALUES")
    if value_capture_type not in FULL_ROW_VALUE_CAPTURE_TYPES:
        raise ValueError(
            f"Change stream '{change_stream_name}' uses value_capture_type"
            f" '{value_capture_type}', which records only the changed columns of updates."
            f" Run `ALTER CHANGE STREAM {change_stream_name} SET OPTIONS (value_capture_type ="
            f" '{DEFAULT_VALUE_CAPTURE_TYPE}')`."
        )

    watches_all = _query(
        database,
        "SELECT `ALL` FROM INFORMATION_SCHEMA.CHANGE_STREAMS WHERE CHANGE_STREAM_NAME = @name",
        {"name": change_stream_name},
        {"name": param_types.STRING},
    )[0][0]
    if watches_all:
        return
    watched = {
        row[0]: row[1]
        for row in _query(
            database,
            "SELECT TABLE_NAME, ALL_COLUMNS FROM INFORMATION_SCHEMA.CHANGE_STREAM_TABLES"
            " WHERE CHANGE_STREAM_NAME = @name AND TABLE_SCHEMA = @schema",
            {"name": change_stream_name, "schema": schema_name},
            {"name": param_types.STRING, "schema": param_types.STRING},
        )
    }
    missing = [table for table in tables if table not in watched]
    if missing:
        raise ValueError(
            f"Change stream '{change_stream_name}' does not watch tables {missing}. Add them to"
            " the change stream or exclude them with exclude_tables."
        )
    partial = [table for table in tables if not watched[table]]
    if partial:
        raise ValueError(
            f"Change stream '{change_stream_name}' watches only some columns of tables"
            f" {partial}. Watch all columns of these tables or exclude them."
        )


def _option_true(value: Optional[str]) -> bool:
    return (value or "").strip().strip("'\"").lower() == "true"


def get_change_stream_retention(database: Database, change_stream_name: str) -> datetime.timedelta:
    value = change_stream_options(database, change_stream_name).get("retention_period")
    return parse_duration(value) or DEFAULT_CHANGE_STREAM_RETENTION


def _database_option(database: Database, option_name: str) -> Optional[str]:
    rows = _query(
        database,
        "SELECT OPTION_VALUE FROM INFORMATION_SCHEMA.DATABASE_OPTIONS WHERE OPTION_NAME = @name",
        {"name": option_name},
        {"name": param_types.STRING},
    )
    value: Optional[str] = rows[0][0] if rows else None
    return value


# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------


def snapshot_scope(schema_name: str) -> str:
    """Name under which snapshot flags are saved. The default schema has an empty name."""
    return schema_name or "default"


class ReplicationPosition:
    """Where a run starts, decided when the run extracts and shared by all its resources.

    The source function cannot write the state, and `refresh="drop_sources"` clears it only
    when extraction starts, so the position is read from the state at extract time. It is
    computed once per load package.

    On the first run (and with `reset`) the position is captured now, before any snapshot reads.
    Snapshots read current data in chunks, each chunk at its own time after the position, and
    the change stream replays the changes since the position: changes a chunk already holds
    come again (at-least-once), none is missed. A table snapshotted in a later run (newly
    included or created, or added to the change stream) is read the same way; reading current
    data matters there, because the change stream may watch it only since a later time.
    """

    def __init__(
        self,
        database: Database,
        change_stream_name: str,
        schema_name: str,
        reset: bool = False,
    ) -> None:
        self.database = database
        self.change_stream_name = change_stream_name
        self.schema_name = schema_name
        self.reset = reset
        self._lock = threading.Lock()
        self._load_id: Optional[str] = None
        self._start: Optional[DatetimeWithNanoseconds] = None
        self._columns: Dict[str, Optional[List[ColumnInfo]]] = {}

    def _for_current_load(self) -> None:
        load_id = load_package_state()["load_id"]
        if load_id != self._load_id:
            self._load_id = load_id
            self._start = None
            self._columns = {}

    def start(self) -> DatetimeWithNanoseconds:
        """The saved position, or now on the first run and with `reset`."""
        with self._lock:
            self._for_current_load()
            if self._start is None:
                saved = None if self.reset else saved_position(self.change_stream_name)
                # the change stream watched the tables when the source validated them, which
                # was before now
                self._start = saved or current_timestamp(self.database)
                logger.info(
                    f"Change stream {self.change_stream_name} replicates from {self._start}"
                )
            return self._start

    def snapshot_columns(self, table_name: str) -> Optional[List[ColumnInfo]]:
        """Current columns of the table; None if it no longer exists.

        Captures the position first: snapshots must read after it.
        """
        self.start()
        with self._lock:
            if table_name not in self._columns:
                self._columns[table_name] = get_columns_info(
                    self.database, self.schema_name, [table_name]
                ).get(table_name)
            return self._columns[table_name]


def saved_position(change_stream_name: str) -> Optional[DatetimeWithNanoseconds]:
    """Returns the saved replication position, or None before the first completed run."""
    saved = (
        dlt.current.source_state()
        .get("resources", {})
        .get(change_stream_name, {})
        .get(LAST_COMMIT_TS)
    )
    position: Optional[DatetimeWithNanoseconds] = (
        DatetimeWithNanoseconds.from_rfc3339(saved) if saved else None
    )
    return position


# ---------------------------------------------------------------------------
# Snapshot
# ---------------------------------------------------------------------------


@with_config(
    sections=("sources", "spanner_replication"),
    sections_merge_style=ConfigSectionContext.resource_merge_style,
    section_arg_name="change_stream_name",
)
def create_snapshot_resources(
    credentials: GcpServiceAccountCredentials,
    project_id: str,
    instance_id: str,
    database_id: str,
    schema_name: str,
    change_stream_name: str,
    tables: List[str],
    position: ReplicationPosition,
    primary_keys: Dict[str, List[str]],
    columns: Optional[Dict[str, TTableSchemaColumns]] = None,
    batch_size: int = 1000,
    data_boost: bool = False,
    write_disposition: TWriteDisposition = "append",
    chunk_size: int = DEFAULT_SNAPSHOT_CHUNK_SIZE,
) -> List[DltResource]:
    """Creates ConnectorX snapshot resources for `tables`.

    A snapshot reads the current rows in chunks of `chunk_size` rows by primary key, each chunk
    one ConnectorX query and so one short strong read, after the replication position was
    captured. Tables without a primary key, or with float or ENUM key columns, are read in one
    query. `position.reset` snapshots tables again although they completed earlier.
    `write_disposition` must be the one of the replication: a table has one.
    """
    if chunk_size < 1:
        raise ValueError("snapshot_chunk_size must be at least 1")
    database = position.database

    def conn() -> str:
        return connectorx_conn(project_id, instance_id, database_id, data_boost=data_boost)

    def query_for(table_name: str) -> Callable[[], str]:
        def query() -> str:
            table_columns = position.snapshot_columns(table_name)
            if table_columns is None:
                return ""
            return build_snapshot_query(table_name, schema_name, table_columns)

        return query

    def reader_for(table_name: str) -> TArrowReader:
        def read(conn: str, query: str, batch_size: int) -> Iterator[pa.Table]:
            table_columns = position.snapshot_columns(table_name)
            if table_columns is None:
                return
            array_types = {
                col.name: col.spanner_type
                for col in table_columns
                if type_code(col.spanner_type) == "ARRAY"
            }
            keys = chunk_keys(table_columns, primary_keys.get(table_name) or [])
            if keys is None:
                logger.info(
                    f"Snapshot of {table_name} reads in one query: it has no primary key to page"
                    " by. The read must finish within the version retention period."
                )
                queries: Iterable[str] = [query]
            else:
                queries = (
                    build_snapshot_query(
                        table_name, schema_name, table_columns, key_range_filter(keys, after, up_to)
                    )
                    for after, up_to in iter_key_chunks(
                        lambda after: next_chunk_boundary(
                            database, schema_name, table_name, keys, after, chunk_size
                        )
                    )
                )
            with application_credentials(credentials):
                key_names = primary_keys.get(table_name) or []
                for chunk_query in queries:
                    for table in read_connectorx_arrow(conn, chunk_query, batch_size):
                        _check_null_keys(table_name, table, key_names)
                        yield arrays_to_json_text(table, array_types)

        return read

    columns = columns or {}
    return [
        snapshot_table_resource(
            conn=conn,
            schema_name=snapshot_scope(schema_name),
            table_name=table_name,
            query=query_for(table_name),
            columns=columns.get(table_name),
            primary_key=primary_keys.get(table_name) or None,
            write_disposition=write_disposition,
            batch_size=batch_size,
            reader=reader_for(table_name),
            reset=position.reset,
        )
        for table_name in tables
    ]


def _check_null_keys(table_name: str, table: pa.Table, key_names: Sequence[str]) -> None:
    """Raises `NullKeyError` if a snapshot batch has NULL in a primary key column."""
    null_keys = [
        name for name in key_names if name in table.column_names and table.column(name).null_count
    ]
    if null_keys:
        raise NullKeyError(
            f"Table {table_name} has rows with NULL in primary key column(s) {null_keys}. Rows"
            " with NULL keys cannot be merged: updates and deletes would not find them."
        )


def next_chunk_boundary(
    database: Database,
    schema_name: str,
    table_name: str,
    keys: Sequence[ColumnInfo],
    after: Optional[TKey],
    chunk_size: int,
) -> Optional[TKey]:
    """Last key of the chunk after `after`, or None if fewer than `chunk_size` rows remain."""
    rows = _query(database, chunk_boundary_query(table_name, schema_name, keys, after, chunk_size))
    return tuple(rows[0]) if rows else None


# ---------------------------------------------------------------------------
# Change stream
# ---------------------------------------------------------------------------


TPartitionReader = Callable[
    [Optional[str], datetime.datetime, datetime.datetime], Iterable[Dict[str, Any]]
]
"""Reads one partition `(token, start, end)` and returns its change records as dicts."""


def change_stream_partition_reader(
    database: Database, change_stream_name: str, heartbeat_milliseconds: int = 10_000
) -> TPartitionReader:
    """Returns a reader that queries one partition of the change stream."""
    _check_identifier(change_stream_name, "change stream name")

    def read(
        token: Optional[str], start: datetime.datetime, end: datetime.datetime
    ) -> Iterator[Dict[str, Any]]:
        params: Dict[str, Any] = {"start": start, "end": end, "heartbeat": heartbeat_milliseconds}
        types: Dict[str, Any] = {
            "start": param_types.TIMESTAMP,
            "end": param_types.TIMESTAMP,
            "heartbeat": param_types.INT64,
        }
        if token is not None:
            params["token"] = token
            types["token"] = param_types.STRING
        sql = (
            f"SELECT ChangeRecord FROM READ_{change_stream_name}(start_timestamp => @start,"
            f" end_timestamp => @end, partition_token => {'@token' if token else 'NULL'},"
            " heartbeat_milliseconds => @heartbeat)"
        )
        with database.snapshot() as snapshot:
            result = snapshot.execute_sql(sql, params=params, param_types=types)
            for row in result:
                record_type = result.fields[0].type_
                yield from decode_value(row[0], record_type)

    return read


def decode_value(value: Any, type_pb: Any) -> Any:
    """Turns STRUCT values, which the client returns as lists, into dicts by field name."""
    from google.cloud.spanner_v1 import TypeCode

    if value is None:
        return None
    if type_pb.code == TypeCode.ARRAY:
        return [decode_value(v, type_pb.array_element_type) for v in value]
    if type_pb.code == TypeCode.STRUCT:
        return {
            field.name: decode_value(v, field.type_)
            for field, v in zip(type_pb.struct_type.fields, value)
        }
    return value


class PartitionStalled(Exception):
    """A partition query sent neither records nor heartbeats within the stall timeout."""


RETRYABLE_ERRORS: Tuple[Type[BaseException], ...] = (
    Aborted,
    DeadlineExceeded,
    InternalServerError,
    ResourceExhausted,
    ServiceUnavailable,
    ConnectionError,
    PartitionStalled,
)
"""Errors after which a partition query is repeated from the position it reached."""


class _Attempt:
    """One query of a partition. The worker thread updates `last_activity` and `blocked`."""

    def __init__(self, start: datetime.datetime) -> None:
        self.start = start
        self.cancelled = False
        self.blocked = False
        self.progressed = False
        self.last_activity = time.monotonic()


@dataclass(eq=False)
class _Partition:
    token: Optional[str]
    """None for the root partition."""
    parents: Tuple[Optional[str], ...]
    offset: datetime.datetime
    """Timestamp of the last record read; a retry queries from here."""
    seen: Set[Tuple[Any, ...]] = field(default_factory=set)
    """Records read at `offset`, skipped when a retry reads them again."""
    retries: int = 0
    attempt: Optional[_Attempt] = None
    finished: bool = False


class ChangeStreamReader:
    """Reads all partitions of a change stream between `start` and `end`.

    Follows the partition lineage like the Spanner documentation asks: a child partition is
    queried only after all its parents finished, so the changes of a key come in commit
    timestamp order. A child that several parents announce (merge) is read once. Up to
    `max_workers` partitions are read at the same time.

    A query that fails with a transient error, or stalls for `stall_timeout` seconds, is
    repeated from the last record it returned, skipping the records already read. The retries
    of a partition start over after a query that made progress.
    """

    def __init__(
        self,
        read_partition: TPartitionReader,
        start: datetime.datetime,
        end: datetime.datetime,
        max_workers: int = 8,
        queue_size: int = 1000,
        retry_policy: RetryPolicy = DEFAULT_RETRY_POLICY,
        stall_timeout: Optional[float] = None,
        name: str = "change stream",
        progress_interval: float = 60.0,
        poll_interval: float = 1.0,
    ) -> None:
        self.read_partition = read_partition
        self.start = start
        self.end = end
        self.max_workers = max_workers
        self.queue_size = queue_size
        self.retry_policy = retry_policy
        self.stall_timeout = stall_timeout
        self.name = name
        self.progress_interval = progress_interval
        self.poll_interval = poll_interval
        self.partitions_read = 0
        self.retries = 0
        self.records_read = 0

    def __iter__(self) -> Generator[Dict[str, Any], None, None]:
        """Yields the data change records of all partitions."""
        self._out: "queue.Queue[Tuple[str, _Partition, _Attempt, Any]]" = queue.Queue(
            self.queue_size
        )
        self._stop = threading.Event()
        root = _Partition(None, (), self.start)
        self._known: Dict[Optional[str], _Partition] = {None: root}
        self._ready: Deque[_Partition] = deque([root])
        self._waiting: List[_Partition] = []
        self._running: Set[_Partition] = set()
        self._delayed: List[Tuple[float, _Partition]] = []
        next_progress = time.monotonic() + self.progress_interval
        try:
            while self._ready or self._running or self._delayed:
                self._start_due()
                try:
                    kind, partition, attempt, payload = self._out.get(timeout=self.poll_interval)
                except queue.Empty:
                    kind = ""
                if kind and attempt is partition.attempt:  # drops output of cancelled queries
                    if kind == "record":
                        yield from self._process(partition, payload)
                    else:
                        self._ended(partition, payload)
                self._check_stalls()
                if time.monotonic() >= next_progress:
                    next_progress = time.monotonic() + self.progress_interval
                    self._log_progress()
            if self._waiting:
                raise RuntimeError(
                    f"Partitions {[p.token for p in self._waiting]} of {self.name} wait for"
                    " parent partitions that were never announced."
                )
        finally:
            self._stop.set()
            for partition in self._running:
                if partition.attempt:
                    partition.attempt.cancelled = True

    def watermark(self) -> Optional[datetime.datetime]:
        """Oldest position of the partitions that are not finished."""
        offsets = [p.offset for p in self._known.values() if not p.finished]
        return min(offsets) if offsets else None

    def _start_due(self) -> None:
        now = time.monotonic()
        due = [entry for entry in self._delayed if entry[0] <= now]
        for entry in due:
            self._delayed.remove(entry)
            self._ready.append(entry[1])
        while self._ready and len(self._running) < self.max_workers:
            partition = self._ready.popleft()
            attempt = _Attempt(partition.offset)
            partition.attempt = attempt
            self._running.add(partition)
            threading.Thread(
                target=self._work,
                args=(partition, attempt),
                name=f"spanner-cs-{len(self._known)}",
                daemon=True,  # a stalled query must not block the end of the run
            ).start()

    def _work(self, partition: _Partition, attempt: _Attempt) -> None:
        try:
            for record in self.read_partition(partition.token, attempt.start, self.end):
                attempt.last_activity = time.monotonic()
                if not self._put(("record", partition, attempt, record), attempt):
                    return
            self._put(("end", partition, attempt, None), attempt)
        except BaseException as ex:  # noqa: B036 - handed to the consumer thread, which raises it
            self._put(("end", partition, attempt, ex), attempt)

    def _put(self, item: Tuple[str, _Partition, _Attempt, Any], attempt: _Attempt) -> bool:
        attempt.blocked = True  # waiting for the consumer does not count as a stall
        try:
            while not self._stop.is_set() and not attempt.cancelled:
                try:
                    self._out.put(item, timeout=0.2)
                    return True
                except queue.Full:
                    continue
            return False
        finally:
            attempt.last_activity = time.monotonic()
            attempt.blocked = False

    def _process(
        self, partition: _Partition, record: Mapping[str, Any]
    ) -> Iterator[Dict[str, Any]]:
        for data_change in record.get("data_change_record") or []:
            key: Tuple[Any, ...] = (
                "data",
                data_change["server_transaction_id"],
                data_change["record_sequence"],
            )
            if self._advance(partition, data_change["commit_timestamp"], key):
                self.records_read += 1
                yield data_change
        for heartbeat in record.get("heartbeat_record") or []:
            self._advance(partition, heartbeat["timestamp"], ("heartbeat",))
        for children in record.get("child_partitions_record") or []:
            key = ("children", children["record_sequence"])
            if self._advance(partition, children["start_timestamp"], key):
                for child in children.get("child_partitions") or []:
                    self._add_child(partition, child, children["start_timestamp"])

    @staticmethod
    def _advance(partition: _Partition, ts: datetime.datetime, key: Tuple[Any, ...]) -> bool:
        """Moves the partition position to a record; False if the record was read before."""
        if ts < partition.offset:
            return False
        if ts == partition.offset:
            if key in partition.seen:
                return False
            partition.seen.add(key)
        else:
            partition.offset = ts
            partition.seen = {key}
        if partition.attempt:
            partition.attempt.progressed = True
        return True

    def _add_child(
        self, parent: _Partition, child: Mapping[str, Any], start: datetime.datetime
    ) -> None:
        token = child["token"]
        if token in self._known:  # a merged partition is announced by each of its parents
            return
        parents = tuple(child.get("parent_partition_tokens") or ()) or (parent.token,)
        partition = _Partition(token, parents, start)
        self._known[token] = partition
        if self._parents_finished(partition):
            self._ready.append(partition)
        else:
            self._waiting.append(partition)

    def _parents_finished(self, partition: _Partition) -> bool:
        return all(
            token in self._known and self._known[token].finished for token in partition.parents
        )

    def _ended(self, partition: _Partition, error: Optional[BaseException]) -> None:
        self._running.discard(partition)
        attempt, partition.attempt = partition.attempt, None
        if error is not None:
            self._retry(partition, attempt, error)
            return
        partition.finished = True
        partition.seen = set()
        self.partitions_read += 1
        promoted = [p for p in self._waiting if self._parents_finished(p)]
        for child in promoted:
            self._waiting.remove(child)
            self._ready.append(child)

    def _retry(
        self, partition: _Partition, attempt: Optional[_Attempt], error: BaseException
    ) -> None:
        if attempt is not None and attempt.progressed:
            partition.retries = 0
        if (
            not isinstance(error, RETRYABLE_ERRORS)
            or partition.retries >= self.retry_policy.attempts
        ):
            raise error
        delay = self.retry_policy.delay(partition.retries)
        partition.retries += 1
        self.retries += 1
        logger.warning(
            f"Query of partition {partition.token or 'root'} of {self.name} failed (retry"
            f" {partition.retries} of {self.retry_policy.attempts} in {delay:.1f}s from"
            f" {partition.offset}): {error}"
        )
        self._delayed.append((time.monotonic() + delay, partition))

    def _check_stalls(self) -> None:
        if not self.stall_timeout:
            return
        now = time.monotonic()
        for partition in list(self._running):
            attempt = partition.attempt
            if attempt is None or attempt.blocked:
                continue
            idle = now - attempt.last_activity
            if idle > self.stall_timeout:
                attempt.cancelled = True
                self._ended(
                    partition,
                    PartitionStalled(f"no records or heartbeats for {idle:.0f}s"),
                )

    def _log_progress(self) -> None:
        watermark = self.watermark()
        behind = f", {self.end - watermark} behind the end of the run" if watermark else ""
        logger.info(
            f"Reading {self.name}: {len(self._running)} partitions running,"
            f" {len(self._waiting)} waiting for their parents, {self.partitions_read} finished,"
            f" {self.records_read} records; read up to {watermark}{behind}"
        )


@dataclass
class _Segment:
    """Rows of one table that share one table schema. Starts with a meta item."""

    table_name: str
    column_types: Dict[str, TSpannerType]
    items: List[Union[TDataItem, DataItemWithMeta]]


class ChangeConsumer:
    """Turns data change records into rows, grouped by table and schema.

    A record whose columns differ from the current segment of its table (schema change) starts
    a new segment with new column hints. Records at or before `after` are skipped: they were
    replicated by the previous run, or are contained in the snapshot. Transactions can be
    skipped by their tag (glob patterns), and system transactions, like TTL deletes, on request.
    """

    def __init__(
        self,
        schema_name: str,
        tables: Iterable[str],
        after: datetime.datetime,
        columns: Optional[Mapping[str, TTableSchemaColumns]] = None,
        write_disposition: TWriteDisposition = "merge",
        exclude_system_transactions: bool = False,
        exclude_transaction_tags: Optional[Sequence[str]] = None,
    ) -> None:
        self.after_ns = timestamp_ns(after)
        self.exclude_system_transactions = exclude_system_transactions
        self.exclude_transaction_tags = list(exclude_transaction_tags or [])
        self.columns = columns or {}
        self.write_disposition = write_disposition
        self.table_names = {qualified_change_table(schema_name, t): t for t in tables}
        self.segments: List[_Segment] = []
        self._current: Dict[str, _Segment] = {}
        self.n_rows = 0

    def process(self, record: Mapping[str, Any]) -> None:
        table_name = self.table_names.get(record["table_name"])
        if table_name is None or self._excluded(record):
            return
        lsn = timestamp_ns(record["commit_timestamp"])
        if lsn <= self.after_ns:
            return
        segment = self._segment(table_name, record["column_types"])
        for mod in record["mods"]:
            null_keys = [name for name, value in (mod.get("keys") or {}).items() if value is None]
            if null_keys:
                raise NullKeyError(
                    f"A change of table {table_name} at {record['commit_timestamp']} has NULL in"
                    f" primary key column(s) {null_keys}. Rows with NULL keys cannot be merged."
                )
            segment.items.append(
                self.gen_data_item(
                    mod, record["mod_type"], segment.column_types, lsn, record["commit_timestamp"]
                )
            )
        self.n_rows += len(record["mods"])

    def _excluded(self, record: Mapping[str, Any]) -> bool:
        if self.exclude_system_transactions and record.get("is_system_transaction"):
            return True
        tag = record.get("transaction_tag") or ""
        return bool(tag) and any(fnmatch.fnmatchcase(tag, p) for p in self.exclude_transaction_tags)

    def take_items(self) -> Iterator[Union[TDataItem, DataItemWithMeta]]:
        """Yields the collected items and starts over; the next rows get new meta items."""
        segments, self.segments, self._current, self.n_rows = self.segments, [], {}, 0
        for segment in segments:
            if len(segment.items) > 1:
                yield segment.items[0]  # meta item with column hints only, no data
                yield dlt.mark.with_table_name(segment.items[1:], segment.table_name)

    def _segment(self, table_name: str, column_types: Sequence[Mapping[str, Any]]) -> _Segment:
        ordered = sorted(column_types, key=lambda c: c["ordinal_position"])
        types = {c["name"]: c["type"] for c in ordered}
        current = self._current.get(table_name)
        if current is not None and current.column_types == types:
            return current

        columns: TTableSchemaColumns = {
            name: {"name": name, **to_dlt_column_type(t)} for name, t in types.items()
        }
        for column_name, hints in self.columns.get(table_name, {}).items():
            # hints of columns dropped since the catalog was read do not apply
            if column_name in columns:
                columns[column_name] = merge_column(columns[column_name], dict(hints))  # type: ignore[arg-type]
        columns.update(replication_columns())

        meta_item = dlt.mark.with_hints(
            [],
            dlt.mark.make_hints(
                table_name=table_name,
                write_disposition=self.write_disposition,
                columns=columns,
                primary_key=[c["name"] for c in ordered if c["is_primary_key"]],
            ),
            create_table_variant=True,
        )
        segment = _Segment(table_name, types, [meta_item])
        self._current[table_name] = segment
        self.segments.append(segment)
        return segment

    @staticmethod
    def gen_data_item(
        mod: Mapping[str, Any],
        mod_type: str,
        column_types: Mapping[str, TSpannerType],
        lsn: int,
        commit_ts: datetime.datetime,
    ) -> TDataItem:
        """Builds a row from a mod. Deletes carry the keys and the old values, if recorded."""
        for_delete = mod_type == "DELETE"
        values = {**((mod["old_values"] if for_delete else mod["new_values"]) or {}), **mod["keys"]}
        item: Dict[str, Any] = {
            name: to_dlt_val(value, column_types[name])
            for name, value in values.items()
            if name in column_types
        }
        item[C_DLT_LSN] = lsn
        if for_delete:
            item[C_DLT_DELETED_TS] = commit_ts
        return item


@dlt.resource(
    name=lambda args: args["change_stream_name"],
    standalone=True,
)
def replication_resource(
    credentials: GcpServiceAccountCredentials,
    instance_id: str,
    database_id: str,
    change_stream_name: str,
    schema_name: str,
    tables: List[str],
    position: Optional[ReplicationPosition] = None,
    project_id: Optional[str] = None,
    columns: Optional[Dict[str, TTableSchemaColumns]] = None,
    batch_size: int = 1000,
    write_disposition: TWriteDisposition = "merge",
    heartbeat_milliseconds: int = 10_000,
    max_concurrent_partitions: int = 8,
    max_window: Optional[Union[str, datetime.timedelta]] = None,
    retry_attempts: int = 3,
    retry_backoff_seconds: float = 1.0,
    max_missed_heartbeats: int = 30,
    exclude_system_transactions: bool = False,
    exclude_transaction_tags: Optional[List[str]] = None,
) -> Iterable[Union[TDataItem, DataItemWithMeta]]:
    """Resource yielding data items for the changes of Spanner tables from a change stream.

    - Replicates commits after the saved position up to the time the run starts, or up to
      `max_window` after the saved position.
    - Reads a child partition only after all its parents, retries failed or stalled partition
      queries from where they stopped.
    - Saves the new position only when all partitions are read.
    - Raises `DataLossError` when the saved position is older than the change stream retention.

    Args:
        credentials: Google Cloud credentials.
        instance_id: Spanner instance ID.
        database_id: Spanner database ID.
        change_stream_name: Change stream to read.
        schema_name: Named schema of the tables, empty for the default schema.
        tables: Table names to replicate.
        position: Start position shared with the snapshots of the run. Without it, the run
            starts at the saved position, or now.
        project_id: Google Cloud project, defaults to the project of the credentials.
        columns: Column hints per table. They override the types of the change stream.
        batch_size: Number of changed rows after which the collected items are yielded.
        write_disposition: "merge" for final state tables, "append" for a change stream.
        heartbeat_milliseconds: Heartbeat interval of the change stream queries.
        max_concurrent_partitions: Number of partitions read at the same time.
        max_window: Longest time span replicated by one run, like `"6h"`. A run that would
            read more stops there; the next run continues. None reads up to now.
        retry_attempts: Retries of a partition query after transient errors or stalls. They
            start over after a retry that made progress.
        retry_backoff_seconds: Delay before the first retry; it doubles with each retry, up
            to 30 seconds.
        max_missed_heartbeats: A partition query that returns nothing for this many heartbeat
            intervals counts as stalled and is repeated. 0 disables the check.
        exclude_system_transactions: Skip changes of system transactions, like TTL deletes.
        exclude_transaction_tags: Skip transactions whose tag matches one of these glob
            patterns.

    Yields:
        Data items for the changes of the tables.
    """
    resource_state = dlt.current.resource_state()
    database = get_database(credentials, instance_id, database_id, project_id)
    if position is None:
        position = ReplicationPosition(database, change_stream_name, schema_name)
    start = position.start()
    now = current_timestamp(database)

    retention = get_change_stream_retention(database, change_stream_name)
    if now - start > retention:
        raise DataLossError(
            f"The saved position {to_rfc3339(start)} of change stream {change_stream_name} is"
            f" older than its retention period ({retention}). Changes in between are no longer"
            " available. Reset the source (reset=True) to take new snapshots."
        )
    end: datetime.datetime = now
    window = parse_duration(max_window) if isinstance(max_window, str) else max_window
    if window is not None and start + window < now:
        end = start + window
        logger.info(
            f"Change stream {change_stream_name} is {now - start} behind; this run replicates"
            f" {window} of it (max_window), the next run continues."
        )
    logger.info(f"Replicating change stream {change_stream_name} from {start} to {end}")

    consumer = ChangeConsumer(
        schema_name,
        tables,
        start,
        columns,
        write_disposition,
        exclude_system_transactions=exclude_system_transactions,
        exclude_transaction_tags=exclude_transaction_tags,
    )
    reader = ChangeStreamReader(
        change_stream_partition_reader(database, change_stream_name, heartbeat_milliseconds),
        start,
        end,
        max_workers=max_concurrent_partitions,
        retry_policy=RetryPolicy(attempts=retry_attempts, backoff=retry_backoff_seconds),
        stall_timeout=(
            heartbeat_milliseconds / 1000 * max_missed_heartbeats if max_missed_heartbeats else None
        ),
        name=f"change stream {change_stream_name}",
    )
    n_rows = 0
    for record in reader:
        consumer.process(record)
        if consumer.n_rows >= batch_size:
            n_rows += consumer.n_rows
            yield from consumer.take_items()
    n_rows += consumer.n_rows
    yield from consumer.take_items()
    logger.info(
        f"Replicated change stream {change_stream_name} up to {end}: {n_rows} rows from"
        f" {reader.records_read} records of {reader.partitions_read} partitions,"
        f" {reader.retries} retries"
    )
    resource_state[LAST_COMMIT_TS] = to_rfc3339(end)


# ---------------------------------------------------------------------------
# Utilities
# ---------------------------------------------------------------------------


def timestamp_ns(ts: datetime.datetime) -> int:
    """Nanoseconds since the epoch. Orders the changes of a key: Spanner writes a key at most
    once per commit timestamp, and a transaction yields one mod per key."""
    whole_seconds = int(ts.replace(microsecond=0).timestamp())
    nanos = ts.nanosecond if isinstance(ts, DatetimeWithNanoseconds) else ts.microsecond * 1000
    return whole_seconds * 1_000_000_000 + nanos


def to_rfc3339(ts: datetime.datetime) -> str:
    if isinstance(ts, DatetimeWithNanoseconds):
        rfc3339: str = ts.rfc3339()
        return rfc3339
    return ts.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def escape_identifier(name: str) -> str:
    return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`"


def qualified_table_name(schema_name: str, table_name: str) -> str:
    """Escaped table reference; the default schema has an empty name."""
    if schema_name:
        return f"{escape_identifier(schema_name)}.{escape_identifier(table_name)}"
    return escape_identifier(table_name)


def qualified_change_table(schema_name: str, table_name: str) -> str:
    """Table name as change stream records carry it."""
    return f"{schema_name}.{table_name}" if schema_name else table_name


def _check_identifier(name: str, what: str) -> None:
    if not _IDENTIFIER.match(name):
        raise ValueError(f"Invalid {what} {name!r}: use letters, digits and underscores.")
