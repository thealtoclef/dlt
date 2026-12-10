import fnmatch
import socket
from dataclasses import dataclass, field
from typing import (
    Any,
    Dict,
    Iterable,
    Iterator,
    List,
    NamedTuple,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)

import dlt
import pymysql  # type: ignore[import-untyped]
from dlt.common.pendulum import pendulum
from dlt.common import logger
from dlt.common.configuration.specs.config_section_context import ConfigSectionContext
from dlt.common.data_writers.escape import (
    escape_hive_identifier as escape_mysql_identifier,
)
from dlt.common.schema.typing import (
    TColumnNames,
    TTableSchemaColumns,
    TWriteDisposition,
)
from dlt.common.schema.utils import merge_column
from dlt.common.storages.load_package import load_package_state
from dlt.common.typing import TDataItem
from dlt.extract import DltResource
from dlt.extract.items import DataItemWithMeta
from dlt.sources.config import with_config
from dlt.sources.credentials import ConnectionStringCredentials
from pymysqlreplication import BinLogStreamReader  # type: ignore[import-untyped]
from pymysqlreplication.event import (  # type: ignore[import-untyped]
    BinLogEvent,
    GtidEvent,
    QueryEvent,
    RotateEvent,
    XAPrepareEvent,
    XidEvent,
)
from pymysqlreplication.gtid import Gtid, GtidSet  # type: ignore[import-untyped]
from pymysqlreplication.constants import FIELD_TYPE  # type: ignore[import-untyped]
from pymysqlreplication.row_event import (  # type: ignore[import-untyped]
    DeleteRowsEvent,
    RowsEvent,
    TableMapEvent,
    UpdateRowsEvent,
    WriteRowsEvent,
    find_charset,
)

from dlt.sources.helpers.replication import (
    C_DLT_DELETED_TS,
    C_DLT_LSN,
    DataLossError,
    DEFAULT_RETRY_POLICY,
    RetryPolicy,
    call_with_retry,
    clear_resnapshot,
    pending_resnapshots,
    read_connectorx_arrow,
    replication_columns,
    request_resnapshot,
    resnapshot_items,
    snapshot_table_resource,
)
from .constants import CONNECTORX_SUPPORTED_MYSQL_TYPES
from .exceptions import StopReplication
from .schema_history import (
    SCHEMA_HISTORY_STATE_KEY,
    SchemaHistory,
    TColumn,
    catalog_column,
    check_table_map,
)
from .schema_types import (
    GEOMETRY_TYPES,
    catalog_column_type,
    to_dlt_column_schema,
    to_dlt_val,
)

INIT_POSITION_STATE_KEYS = ("init_gtid", "init_log_file", "init_log_pos")
RESET_LOAD_ID_STATE_KEY = "init_position_reset_load_id"
"""Load package in which `reset=True` captured the start position, so it is captured once."""


class ColumnInfo(NamedTuple):
    """Column metadata read from `INFORMATION_SCHEMA.COLUMNS`."""

    name: str
    data_type: str
    column_type: str
    numeric_precision: Optional[int]
    numeric_scale: Optional[int]
    datetime_precision: Optional[int]
    comment: Optional[str]


def source_setup(
    credentials: ConnectionStringCredentials,
    schema_name: str,
    include_tables: Optional[Union[str, List[str]]] = None,
    exclude_tables: Optional[Union[str, List[str]]] = None,
    reset: bool = False,
) -> Dict[str, Any]:
    """Setup for mysql_replication source.

    Verifies the replication configuration and privileges, discovers the tables and reads
    their column metadata.

    Args:
        credentials: MySQL database credentials.
        schema_name: MySQL database/schema name.
        include_tables: Glob patterns for tables to include.
        exclude_tables: Glob patterns for tables to exclude.
        reset: Capture a new start position although one is saved.

    Returns:
        Dict[str, Any]: Dictionary containing the following derived information:
            - 'tables': List of table names after filtering
            - 'columns_info': Column metadata per table
            - 'setup_resources': List of setup resources
    """
    table_names = discover_schema_tables(schema_name, credentials, include_tables, exclude_tables)
    if not table_names:
        raise ValueError(f"No tables found in schema '{schema_name}' after filtering.")

    _verify_replication_config(credentials)
    _verify_replication_privileges(credentials)

    return {
        "tables": table_names,
        "columns_info": get_columns_info(credentials, schema_name, table_names),
        "setup_resources": [
            save_init_position_resource(
                schema_name=schema_name, credentials=credentials, reset=reset
            )
        ],
    }


def get_columns_info(
    credentials: ConnectionStringCredentials,
    schema_name: str,
    tables: Sequence[str],
) -> Dict[str, List[ColumnInfo]]:
    """Reads column metadata of `tables` from `INFORMATION_SCHEMA.COLUMNS` in one query."""
    if not tables:
        return {}
    placeholders = ", ".join(["%s"] * len(tables))
    with _get_conn(credentials) as conn, conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, NUMERIC_PRECISION,
                NUMERIC_SCALE, DATETIME_PRECISION, COLUMN_COMMENT
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = %s AND TABLE_NAME IN ({placeholders})
            ORDER BY TABLE_NAME, ORDINAL_POSITION
            """,
            [schema_name, *tables],
        )
        rows = cur.fetchall()

    columns_info: Dict[str, List[ColumnInfo]] = {}
    for table_name, *column in rows:
        columns_info.setdefault(table_name, []).append(ColumnInfo(*column))
    return columns_info


def get_layouts(
    credentials: ConnectionStringCredentials,
    schema_name: str,
    tables: Optional[Sequence[str]] = None,
) -> Dict[str, List[TColumn]]:
    """Column layouts of the tables of a schema (all if `tables` is None) for the schema history."""
    filter_sql, params = "", [schema_name]
    if tables is not None:
        if not tables:
            return {}
        filter_sql = f" AND TABLE_NAME IN ({', '.join(['%s'] * len(tables))})"
        params.extend(tables)
    with _get_conn(credentials) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, CHARACTER_SET_NAME"
            " FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = %s"
            + filter_sql
            + " ORDER BY TABLE_NAME, ORDINAL_POSITION",
            params,
        )
        rows = cur.fetchall()
    layouts: Dict[str, List[TColumn]] = {}
    for row in rows:
        table_name, name, data_type, column_type, charset = (
            v.decode() if isinstance(v, bytes) else v for v in row
        )
        layouts.setdefault(table_name, []).append(
            catalog_column(name, data_type, column_type, charset)
        )
    return layouts


def _seed_schema_history(
    credentials: ConnectionStringCredentials,
    schema_name: str,
    source_state: Dict[str, Any],
    lsn: Optional[int] = None,
    seed: bool = True,
) -> None:
    """Starts the schema history with the layouts in the catalog.

    The binlog position is read before the catalog: a DDL statement in between is in the
    catalog and also read from the binlog, where it conflicts with the layout (a column added
    twice), which makes the layout unknown and snapshots the table again. The reverse order
    would apply it to no layout at all.
    """
    if lsn is None:
        lsn = _make_lsn(*_get_current_log_file_and_pos(credentials))
    history = SchemaHistory(schema_name)
    for table_name, columns in get_layouts(credentials, schema_name).items():
        history.seed(table_name, columns, lsn, seed=seed)
    source_state[SCHEMA_HISTORY_STATE_KEY] = history.to_state()


def build_column_hints(
    columns_info: Dict[str, List[ColumnInfo]],
) -> Dict[str, TTableSchemaColumns]:
    """Builds dlt column hints from catalog metadata. Shared by snapshot and replication."""
    hints: Dict[str, TTableSchemaColumns] = {}
    for table_name, columns in columns_info.items():
        table_hints: TTableSchemaColumns = {}
        for col in columns:
            hint: Dict[str, Any] = {
                "name": col.name,
                **catalog_column_type(
                    col.data_type,
                    col.numeric_precision,
                    col.numeric_scale,
                    col.datetime_precision,
                    unsigned="unsigned" in col.column_type.lower().split(),
                ),
            }
            if col.comment and col.comment.strip():
                hint["description"] = col.comment.strip()
            table_hints[col.name] = hint  # type: ignore[assignment]
        hints[table_name] = table_hints
    return hints


def build_snapshot_query(
    table_name: str,
    schema_name: str,
    columns: List[ColumnInfo],
) -> str:
    """Builds the snapshot SELECT with casts for types that ConnectorX cannot read.

    - BIT is read as an unsigned integer, like the binlog value.
    - Spatial types are read as GeoJSON text, like the binlog value.
    - ENUM, SET and other unsupported types are read as text.
    """
    if not columns:
        raise ValueError(f"Table {schema_name}.{table_name} not found or has no columns")

    select_parts = []
    for col in columns:
        mysql_type = col.data_type.lower()
        escaped = escape_mysql_identifier(col.name)
        if mysql_type == "bit":
            select_parts.append(f"CAST({escaped} AS UNSIGNED) AS {escaped}")
        elif mysql_type in GEOMETRY_TYPES:
            select_parts.append(f"ST_AsGeoJSON({escaped}) AS {escaped}")
        elif mysql_type in CONNECTORX_SUPPORTED_MYSQL_TYPES:
            select_parts.append(escaped)
        else:
            select_parts.append(f"CAST({escaped} AS CHAR) AS {escaped}")

    query = (
        f"SELECT {', '.join(select_parts)} FROM"
        f" {_make_qualified_table_name(table_name, schema_name)}"
    )
    logger.debug(f"Built snapshot query: {query}")
    return query


@with_config(
    sections=("sources", "mysql_replication"),
    sections_merge_style=ConfigSectionContext.resource_merge_style,
    section_arg_name="server_id",
)
def create_snapshot_resources(
    credentials: ConnectionStringCredentials,
    schema_name: str,
    tables: List[str],
    columns_info: Dict[str, List[ColumnInfo]],
    columns: Optional[Dict[str, TTableSchemaColumns]] = None,
    batch_size: int = 1000,
    reset: bool = False,
    write_disposition: TWriteDisposition = "append",
) -> List[DltResource]:
    """Creates snapshot resources for the specified tables.

    Args:
        credentials: MySQL database credentials.
        schema_name: MySQL database/schema name.
        tables: Table names to create snapshot resources for.
        columns_info: Catalog metadata per table, from `get_columns_info`.
        columns: Column hints per table to apply on the snapshot tables.
        batch_size: Number of rows per Arrow batch.
        reset: Snapshot again although the snapshot completed in an earlier run.
        write_disposition: The write disposition of the replication. A table has one; merge
            upserts snapshot rows by primary key, also into tables that already hold rows.
    """
    columns = columns or {}
    resources = []
    for table_name in tables:
        primary_key = _get_pk(credentials, schema_name, table_name)
        resources.append(
            snapshot_table_resource(
                conn=credentials.to_native_representation(),
                schema_name=schema_name,
                table_name=table_name,
                query=build_snapshot_query(
                    table_name, schema_name, columns_info.get(table_name, [])
                ),
                columns=columns.get(table_name),
                primary_key=primary_key,
                # a table without a primary key cannot be merged: its changes are appended
                write_disposition="append" if not primary_key else write_disposition,
                batch_size=batch_size,
                reset=reset,
            )
        )
    return resources


def save_init_position_resource(
    schema_name: str,
    credentials: ConnectionStringCredentials,
    reset: bool = False,
) -> DltResource:
    """Returns a resource that saves the replication start position on the first run.

    The position is captured before the snapshots run, so changes made during the snapshot
    are replicated afterwards. The replication resource captures it too if it runs first;
    whichever runs first wins. `reset` captures a new position.
    """
    state_key = f"init_position_completed_{schema_name}"

    def save_init_position() -> Iterator[TDataItem]:
        source_state = dlt.current.source_state()
        if not reset and source_state.get(state_key, False):
            logger.info(f"Initial position already saved for {schema_name}. Skipping.")
            return

        _ensure_init_position(credentials, source_state, reset, schema_name)
        yield []
        source_state[state_key] = True

    return dlt.resource(
        save_init_position,
        name=f"{schema_name}_init_position",
        table_name="init_position",
        write_disposition="replace",
    )


def check_schema_exists(schema_name: str, credentials: ConnectionStringCredentials) -> bool:
    """Check if a schema exists in the MySQL database.

    Args:
        schema_name: Database schema name to check
        credentials: MySQL connection credentials

    Returns:
        bool: True if schema exists, False otherwise
    """
    try:
        with _get_conn(credentials) as conn:
            with conn.cursor() as cur:
                query = """
                    SELECT SCHEMA_NAME
                    FROM INFORMATION_SCHEMA.SCHEMATA
                    WHERE SCHEMA_NAME = %s
                """
                cur.execute(query, (schema_name,))
                return bool(cur.fetchone())
    except Exception as e:
        logger.error(f"Failed to check if schema {schema_name} exists: {e}")
        return False


def discover_schema_tables(
    schema_name: str,
    credentials: ConnectionStringCredentials,
    include_tables: Optional[Union[str, List[str]]] = None,
    exclude_tables: Optional[Union[str, List[str]]] = None,
) -> List[str]:
    """Discover tables in the specified schema.

    Args:
        schema_name: Database schema name
        credentials: MySQL connection credentials
        include_tables: Glob patterns for tables to include
        exclude_tables: Glob patterns for tables to exclude

    Returns:
        List of table names that match the include/exclude patterns.
        Raises ValueError if schema doesn't exist.
    """
    if not check_schema_exists(schema_name, credentials):
        raise ValueError(f"Schema {schema_name} does not exist")

    # Get all tables in schema
    try:
        with _get_conn(credentials) as conn:
            with conn.cursor() as cur:
                query = """
                    SELECT TABLE_NAME
                    FROM INFORMATION_SCHEMA.TABLES
                    WHERE TABLE_SCHEMA = %s AND TABLE_TYPE = 'BASE TABLE'
                    ORDER BY TABLE_NAME
                """
                cur.execute(query, (schema_name,))
                all_tables = [row[0] for row in cur.fetchall()]

                if not all_tables:
                    logger.warning(f"Schema {schema_name} has no tables")
                    return []

        # Apply table filtering
        return filter_tables(all_tables, include_tables, exclude_tables)
    except Exception as e:
        logger.error(f"Failed to discover tables in schema {schema_name}: {e}")
        return []


def filter_tables(
    all_tables: List[str],
    include_tables: Optional[Union[str, Sequence[str]]] = None,
    exclude_tables: Optional[Union[str, Sequence[str]]] = None,
) -> List[str]:
    """Filter table names using include/exclude patterns.

    Args:
        all_tables: List of table names to filter
        include_tables: Glob patterns for tables to include
        exclude_tables: Glob patterns for tables to exclude

    Returns:
        Filtered list of table names
    """
    if include_tables is None and exclude_tables is None:
        return all_tables

    # Convert single patterns to lists
    if isinstance(include_tables, str):
        include_tables = [include_tables]
    if isinstance(exclude_tables, str):
        exclude_tables = [exclude_tables]

    filtered_tables = all_tables.copy()

    # Apply include filters
    if include_tables:
        included = []
        for table in filtered_tables:
            for pattern in include_tables:
                if fnmatch.fnmatch(table, pattern):
                    included.append(table)
                    break
        filtered_tables = included

    # Apply exclude filters
    if exclude_tables:
        excluded = []
        for table in filtered_tables:
            should_exclude = False
            for pattern in exclude_tables:
                if fnmatch.fnmatch(table, pattern):
                    should_exclude = True
                    break
            if not should_exclude:
                excluded.append(table)
        filtered_tables = excluded

    logger.info(f"Filtered {len(all_tables)} tables to {len(filtered_tables)} tables")

    if not filtered_tables:
        logger.warning("No tables matched the include/exclude patterns")
        return []

    return filtered_tables


def _get_mysql_settings(credentials: ConnectionStringCredentials) -> Dict[str, Any]:
    """Parse MySQL credentials into settings dict."""
    import urllib.parse

    # Parse connection string
    parsed = urllib.parse.urlparse(credentials.to_native_representation())

    return {
        "host": parsed.hostname,
        "port": parsed.port or 3306,
        "user": parsed.username,
        "password": parsed.password,
        "database": parsed.path.lstrip("/") if parsed.path else None,
        "charset": "utf8mb4",
        "autocommit": True,
        "connect_timeout": 15,
    }


def _get_pk(
    credentials: ConnectionStringCredentials,
    schema_name: str,
    table_name: str,
) -> Optional[Union[str, List[str]]]:
    """Returns primary key column(s) for MySQL table.

    Returns None if no primary key columns exist.
    """

    with _get_conn(credentials) as conn:
        with conn.cursor() as cur:
            # Query to get primary key columns for MySQL
            query = """
                SELECT COLUMN_NAME
                FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
                WHERE TABLE_SCHEMA = %s
                AND TABLE_NAME = %s
                AND CONSTRAINT_NAME = 'PRIMARY'
                ORDER BY ORDINAL_POSITION
            """
            cur.execute(query, (schema_name, table_name))
            result: List[str] = [row[0] for row in cur.fetchall()]
            if len(result) == 0:
                return None
            elif len(result) == 1:
                return result[0]
            else:
                return result


def _get_conn(credentials: ConnectionStringCredentials) -> pymysql.Connection:
    """Returns a pymysql connection to interact with MySQL.

    The connection is configured with autocommit=True for metadata queries.
    Use as a context manager for automatic cleanup.
    """
    mysql_settings = _get_mysql_settings(credentials)
    return pymysql.connect(**mysql_settings)


@dlt.resource(
    name=lambda args: str(args["server_id"]),
    standalone=True,
)
def replication_resource(
    credentials: ConnectionStringCredentials,
    schema_name: str,
    server_id: int,
    tables: List[str],
    columns: Optional[Dict[str, TTableSchemaColumns]] = None,
    batch_size: int = 1000,
    write_disposition: TWriteDisposition = "merge",
    reset: bool = False,
    max_batches: Optional[int] = None,
    retry_policy: RetryPolicy = DEFAULT_RETRY_POLICY,
) -> Iterable[Union[TDataItem, DataItemWithMeta]]:
    """Resource yielding data items for changes in MySQL tables via binlog replication.

    - Uses GTID auto-positioning when GTID mode is ON, binlog coordinates otherwise.
    - Reads from the saved position up to the server position at the start of the run.
    - Stops batches only at transaction boundaries, so a saved position never splits a
      transaction.
    - Raises `DataLossError` when the saved position was purged from the binlog.
    - Keeps a history of the column layouts from the DDL statements in the binlog, because
      row events carry no column names (`binlog_row_metadata=MINIMAL`).
    - A TRUNCATE, or rows of a table whose layout is unknown, mark the table for a new
      snapshot. The next run skips the changes of the table up to its end position, then
      reads the table again and loads it with `replace`.
    - Tables without a primary key are append-only: every change is a new row.

    Args:
        credentials: MySQL database credentials.
        schema_name: MySQL database/schema name.
        server_id: Unique server ID for the replication connection.
        tables: Table names to replicate.
        columns: Column hints per table. They override the types read from the binlog.
        batch_size: Number of changed rows after which a batch ends at the next commit.
        write_disposition: "merge" for final state tables, "append" for a change stream.
        reset: Ignore the saved position and replicate from a newly captured one.
        max_batches: Stops the run after this many batches; the next run continues there.
        retry_policy: Retries of a batch after connection errors, from the last commit.

    Yields:
        Data items for changes in the MySQL tables
    """
    source_state = dlt.current.source_state()
    resource_state = dlt.current.resource_state()
    _ensure_init_position(credentials, source_state, reset, schema_name)
    if reset:
        for key in ("last_event_gtid", "last_event_log_file", "last_event_log_pos"):
            resource_state.pop(key, None)
    if not source_state.get(SCHEMA_HISTORY_STATE_KEY):
        # state of an earlier version: the layouts at the saved position are not known. The
        # catalog seeds them as valid from the start, so DDL statements read again conflict
        # and snapshot their tables again.
        logger.warning(
            f"No schema history for {schema_name} in the pipeline state; seeding it from the"
            " current catalog."
        )
        _seed_schema_history(credentials, schema_name, source_state, lsn=0, seed=False)
    history = SchemaHistory(schema_name, source_state[SCHEMA_HISTORY_STATE_KEY])
    table_keys: Dict[str, List[str]] = {}
    append_tables: Set[str] = set()
    for table_name in tables:
        pk = _get_pk(credentials=credentials, schema_name=schema_name, table_name=table_name)
        if pk:
            table_keys[table_name] = [pk] if isinstance(pk, str) else list(pk)
        else:
            append_tables.add(table_name)  # no key to merge by: append-only
    # tables truncated in an earlier run: their changes up to the end position are replaced by
    # a new snapshot after it
    resnapshot = {t: r for t, r in pending_resnapshots(resource_state).items() if t in tables}
    skip_tables = set(resnapshot)

    options: Dict[str, Any] = {
        "connection_settings": _get_mysql_settings(credentials),
        "server_id": server_id,
        "report_slave": socket.gethostname() or "dlt-mysql-replication",
        "only_events": [
            TableMapEvent,
            WriteRowsEvent,
            UpdateRowsEvent,
            DeleteRowsEvent,
            XidEvent,
            XAPrepareEvent,
            QueryEvent,
            RotateEvent,
        ],
        "only_schemas": [schema_name],
        "only_tables": tables,
    }

    start_gtid: Optional[str] = None
    start_log_file: Optional[str] = None
    start_log_pos: Optional[int] = None
    use_gtid = _check_gtid_enabled(credentials)
    if use_gtid:
        start_gtid = resource_state.get("last_event_gtid") or source_state.get("init_gtid")
        if not start_gtid:
            raise ValueError("GTID mode is ON but no GTID set is saved in the pipeline state.")
        _validate_gtid_set(credentials, start_gtid)
        options["only_events"].append(GtidEvent)
    else:
        start_log_file = resource_state.get("last_event_log_file") or source_state.get(
            "init_log_file"
        )
        start_log_pos = resource_state.get("last_event_log_pos") or source_state.get("init_log_pos")
        if not start_log_file:
            raise ValueError("No binlog position is saved in the pipeline state.")
        _validate_binlog_file(credentials, start_log_file)
        options["resume_stream"] = True

    end_log_file, end_log_pos = _get_current_log_file_and_pos(credentials)

    n_batches = 0
    while True:
        gen = ItemGenerator(
            credentials=credentials,
            options=options,
            end_log_file=end_log_file,
            end_log_pos=end_log_pos,
            start_gtid=start_gtid,
            start_log_file=start_log_file,
            start_log_pos=start_log_pos,
            batch_size=batch_size,
            columns=columns,
            write_disposition=write_disposition,
            retry_policy=retry_policy,
            schema_name=schema_name,
            tables=tables,
            history=history,
            table_keys=table_keys,
            append_tables=append_tables,
            skip_tables=skip_tables,
        )
        yield from gen
        n_batches += 1
        history = gen.history
        for table_name in sorted(gen.truncated):
            request_resnapshot(resource_state, table_name, "TRUNCATE")
        for table_name in sorted(gen.unknown_layout - gen.truncated):
            request_resnapshot(resource_state, table_name, "unknown column layout")
        start_gtid = gen.last_event_gtid
        start_log_file = gen.last_event_log_file
        start_log_pos = gen.last_event_log_pos
        stop_early = bool(max_batches) and n_batches >= max_batches
        if gen.generated_all or stop_early:
            resource_state["last_event_gtid"] = start_gtid
            resource_state["last_event_log_file"] = start_log_file
            resource_state["last_event_log_pos"] = start_log_pos
            if not gen.generated_all:
                logger.info(
                    f"Stopping after {n_batches} batches (max_batches); the next run continues"
                    " from there."
                )
            else:
                yield from _resnapshot(
                    resnapshot,
                    resource_state,
                    history,
                    credentials,
                    schema_name,
                    columns,
                    table_keys,
                    append_tables,
                    batch_size,
                )
            if start_log_file and start_log_pos is not None:
                history.prune(_make_lsn(start_log_file, start_log_pos))
            source_state[SCHEMA_HISTORY_STATE_KEY] = history.to_state()
            break


def _resnapshot(
    tables: Dict[str, str],
    resource_state: Dict[str, Any],
    history: SchemaHistory,
    credentials: ConnectionStringCredentials,
    schema_name: str,
    columns: Optional[Dict[str, TTableSchemaColumns]],
    table_keys: Dict[str, List[str]],
    append_tables: Set[str],
    batch_size: int,
) -> Iterator[DataItemWithMeta]:
    """Snapshots `tables` again, loads them with `replace` and seeds their layouts.

    Runs after the changes up to the end position of the run were read, with the changes of
    these tables skipped. The rows are read later than that position, and the next run replays
    the changes in between (at-least-once); rows in between with an unknown layout are skipped
    as the snapshot holds them.
    """

    def read(table_name: str) -> Iterator[Any]:
        lsn = _make_lsn(*_get_current_log_file_and_pos(credentials))
        layout = get_layouts(credentials, schema_name, [table_name]).get(table_name)
        history.seed(table_name, layout, lsn, seed=True)
        info = get_columns_info(credentials, schema_name, [table_name]).get(table_name)
        if not info:
            logger.warning(f"Table {schema_name}.{table_name} no longer exists")
            return
        yield from read_connectorx_arrow(
            credentials.to_native_representation(),
            build_snapshot_query(table_name, schema_name, info),
            batch_size,
        )

    for table_name, reason in tables.items():
        logger.info(f"Snapshotting {schema_name}.{table_name} again after {reason}")
        yield from resnapshot_items(
            table_name,
            read,
            (columns or {}).get(table_name),
            table_keys.get(table_name),
        )
        clear_resnapshot(resource_state, table_name)


def _ensure_init_position(
    credentials: ConnectionStringCredentials,
    source_state: Dict[str, Any],
    reset: bool = False,
    schema_name: Optional[str] = None,
) -> None:
    """Captures the replication start position if the state has none yet.

    With `reset`, captures a new position once per load package, so the setup and the
    replication resource of one run share it. Seeds the schema history of `schema_name` at
    that position.
    """
    if reset:
        load_id = load_package_state()["load_id"]
        if source_state.get(RESET_LOAD_ID_STATE_KEY) == load_id:
            return
        source_state[RESET_LOAD_ID_STATE_KEY] = load_id
        for key in INIT_POSITION_STATE_KEYS:
            source_state.pop(key, None)
    elif any(source_state.get(key) for key in INIT_POSITION_STATE_KEYS):
        return
    if _check_gtid_enabled(credentials):
        source_state["init_gtid"] = _get_current_gtid(credentials)
        logger.info(f"Captured initial GTID set: {source_state['init_gtid']}")
    else:
        log_file, log_pos = _get_current_log_file_and_pos(credentials)
        source_state["init_log_file"] = log_file
        source_state["init_log_pos"] = log_pos
        logger.info(f"Captured initial binlog position: {log_file}:{log_pos}")
    if schema_name is not None:
        _seed_schema_history(credentials, schema_name, source_state)


def _validate_gtid_set(credentials: ConnectionStringCredentials, gtid_set: str) -> None:
    """Raises `DataLossError` if transactions missing from `gtid_set` were purged.

    `GTID_SUBTRACT(@@gtid_purged, gtid_set)` is empty when the server still has every
    transaction that `gtid_set` lacks.
    """
    with _get_conn(credentials) as conn, conn.cursor() as cur:
        cur.execute("SELECT GTID_SUBTRACT(@@GLOBAL.gtid_purged, %s)", (gtid_set,))
        missing = cur.fetchone()[0]
    if missing:
        raise DataLossError(
            f"The binlog no longer contains transactions {missing} that follow the saved GTID"
            f" set {gtid_set}. Reset the source (reset=True) to take new snapshots."
        )


def _validate_binlog_file(credentials: ConnectionStringCredentials, log_file: str) -> None:
    """Raises `DataLossError` if the binlog file to resume from was purged."""
    with _get_conn(credentials) as conn, conn.cursor() as cur:
        cur.execute("SHOW BINARY LOGS")
        log_files = {row[0] for row in cur.fetchall()}
    if log_file not in log_files:
        raise DataLossError(
            f"Binlog file {log_file} to resume from was purged. Reset the source"
            " (reset=True) to take new snapshots."
        )


def _verify_replication_config(credentials: ConnectionStringCredentials) -> None:
    """Verify MySQL server configuration for replication.

    Checks:
    - Binary logging is enabled
    - binlog_format is set to 'ROW'
    - binlog_row_image is set to 'FULL' (MySQL 5.6.2+)
    """
    with _get_conn(credentials) as conn:
        with conn.cursor() as cur:
            # Check if binary logging is enabled
            cur.execute("SHOW MASTER STATUS")
            result = cur.fetchone()
            if result is None:
                raise ValueError(
                    "MySQL binary logging is not enabled. Please enable binary logging."
                )

            # Check binlog_format
            cur.execute("SELECT @@binlog_format")
            binlog_format = cur.fetchone()[0]
            if binlog_format != "ROW":
                raise ValueError(
                    "Unable to replicate binlog stream because binlog_format is "
                    f"not set to 'ROW': {binlog_format}. Please set binlog_format=ROW."
                )

            # Check binlog_row_image (MySQL 5.6.2+)
            try:
                cur.execute("SELECT @@binlog_row_image")
                binlog_row_image = cur.fetchone()[0]
                if binlog_row_image != "FULL":
                    raise ValueError(
                        "Unable to replicate binlog stream because binlog_row_image is "
                        f"not set to 'FULL': {binlog_row_image}. Please set binlog_row_image=FULL."
                    )
            except pymysql.err.InternalError as ex:
                if ex.args[0] == 1193:
                    raise ValueError(
                        "Unable to replicate binlog stream because binlog_row_image "
                        "system variable does not exist. MySQL version must be at "
                        "least 5.6.2 to use binlog replication."
                    ) from ex
                raise

            # settings whose events the binlog reader cannot decode: it would skip the rows
            for variable, unsupported in (
                ("binlog_transaction_compression", ("1", "ON")),
                ("binlog_row_value_options", ("PARTIAL_JSON",)),
            ):
                try:
                    cur.execute(f"SELECT @@{variable}")
                except (pymysql.err.InternalError, pymysql.err.OperationalError) as ex:
                    if ex.args[0] == 1193:  # older server without the variable
                        continue
                    raise
                value = str(cur.fetchone()[0]).upper()
                if value in unsupported:
                    raise ValueError(
                        f"Unable to replicate binlog stream because {variable} is {value}."
                        " The binlog reader cannot decode these events and would skip their"
                        " rows. Disable it."
                    )


def _verify_replication_privileges(credentials: ConnectionStringCredentials) -> None:
    """Verify that the MySQL user has the necessary privileges for replication.

    Required privileges:
    - REPLICATION SLAVE
    - REPLICATION CLIENT
    - SELECT (on tables to be replicated)
    """
    with _get_conn(credentials) as conn:
        with conn.cursor() as cur:
            # Get current user
            cur.execute("SELECT USER()")
            current_user = cur.fetchone()[0]

            # Check privileges
            cur.execute("SHOW GRANTS")
            grants = [row[0] for row in cur.fetchall()]

            has_replication_slave = False
            has_replication_client = False
            has_select = False

            for grant in grants:
                grant_upper = grant.upper()
                if "REPLICATION SLAVE" in grant_upper:
                    has_replication_slave = True
                if "REPLICATION CLIENT" in grant_upper:
                    has_replication_client = True
                if "SELECT" in grant_upper or "ALL PRIVILEGES" in grant_upper:
                    has_select = True

            missing_privileges = []
            if not has_replication_slave:
                missing_privileges.append("REPLICATION SLAVE")
            if not has_replication_client:
                missing_privileges.append("REPLICATION CLIENT")
            if not has_select:
                missing_privileges.append("SELECT")

            if missing_privileges:
                raise ValueError(
                    f"User {current_user} is missing required privileges for replication: "
                    f"{', '.join(missing_privileges)}. Please grant these privileges."
                )


def _check_gtid_enabled(credentials: ConnectionStringCredentials) -> bool:
    """Check if GTID is enabled on the MySQL server."""
    try:
        with _get_conn(credentials) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT @@gtid_mode")
                result = cur.fetchone()
                if result and result[0] == "ON":
                    return True
                return False
    except Exception as e:
        logger.warning(f"Could not check GTID mode: {e}")
        return False


def _get_current_gtid(credentials: ConnectionStringCredentials) -> str:
    """Get the current GTID from the MySQL server."""
    with _get_conn(credentials) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT @@gtid_executed")
            result = cur.fetchone()
            if result and result[0]:
                gtid: str = result[0]
                return gtid
            raise ValueError("No GTID available")


def _get_current_log_file_and_pos(
    credentials: ConnectionStringCredentials,
) -> Tuple[str, int]:
    """Get the current binlog file and position from the MySQL server."""
    with _get_conn(credentials) as conn:
        with conn.cursor() as cur:
            cur.execute("SHOW MASTER STATUS")
            result = cur.fetchone()
            if result:
                return result[0], result[1]
            raise ValueError("No master status available")


LSN_POSITION_BITS = 40
"""Bits of the position within a binlog file. A transaction larger than 4 GiB moves positions
past 32 bits; 40 bits leave 23 bits for the file number in a signed 64-bit `_dlt_lsn`.
Every LSN of this encoding is larger than the one of the earlier `<< 32` encoding at the same
or an earlier position, so `_dlt_lsn` keeps growing across the change."""


def _xa_id(query: str) -> str:
    """The XID of an `XA START|END|COMMIT|ROLLBACK <xid>` statement, as logged."""
    words = query.split(None, 2)
    return words[2].strip() if len(words) > 2 else ""


def _make_lsn(log_file: str, log_pos: int) -> int:
    """Create a single comparable integer (Log Sequence Number) from log file and position.

    The LSN is `(file_number << 40) | log_pos`: comparing two LSNs compares the file numbers
    first, then the positions.

    Example:
        _make_lsn('binlog.000001', 100) < _make_lsn('binlog.000002', 0)  # True
        _make_lsn('binlog.000001', 100) < _make_lsn('binlog.000001', 200)  # True
    """
    file_number = int(log_file.split(".")[-1])
    if log_pos >= 1 << LSN_POSITION_BITS:
        raise ValueError(f"Binlog position {log_pos} of {log_file} does not fit into the LSN")
    return (file_number << LSN_POSITION_BITS) | log_pos


def _empty_sets(
    values: Optional[Dict[str, Any]], none_sources: Optional[Dict[str, str]]
) -> Optional[Dict[str, Any]]:
    """Restores empty SET values, which the binlog reader decodes as None like NULL."""
    if not values or not none_sources:
        return values
    empty = [name for name, source in none_sources.items() if source == "empty set"]
    if not empty:
        return values
    return {**values, **{name: "" for name in empty}}


def _make_qualified_table_name(table_name: str, schema_name: str) -> str:
    """Escapes and combines a schema and table name."""
    return escape_mysql_identifier(schema_name) + "." + escape_mysql_identifier(table_name)


@dataclass
class ItemGenerator:
    """Reads one batch of binlog events and yields the resulting data items.

    After iteration, `last_event_*` hold the position to resume from and `generated_all`
    tells whether the end position was reached.
    """

    credentials: ConnectionStringCredentials
    options: Dict[str, Any]
    end_log_file: str
    end_log_pos: int
    start_gtid: Optional[str] = None
    start_log_file: Optional[str] = None
    start_log_pos: Optional[int] = None
    batch_size: int = 1000
    columns: Optional[Dict[str, TTableSchemaColumns]] = None
    write_disposition: TWriteDisposition = "merge"
    last_event_gtid: Optional[str] = field(default=None, init=False)
    last_event_log_file: Optional[str] = field(default=None, init=False)
    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)
    last_event_log_pos: Optional[int] = field(default=None, init=False)
    generated_all: bool = False
    schema_name: str = ""
    tables: List[str] = field(default_factory=list)
    history: SchemaHistory = field(default_factory=lambda: SchemaHistory(""))
    """Layouts at the start position; after iteration, at the end of the batch"""
    table_keys: Dict[str, List[str]] = field(default_factory=dict)
    append_tables: Set[str] = field(default_factory=set)
    skip_tables: Set[str] = field(default_factory=set)
    """Tables whose changes are skipped; a TRUNCATE or an unknown layout adds its table"""
    truncated: Set[str] = field(default_factory=set, init=False)
    unknown_layout: Set[str] = field(default_factory=set, init=False)

    def __iter__(self) -> Iterator[Union[TDataItem, DataItemWithMeta]]:
        # a batch that fails with a connection error is read again from the start position;
        # nothing of it was yielded yet
        consumer = call_with_retry(
            self._consume,
            (pymysql.err.OperationalError, pymysql.err.InterfaceError),
            self.retry_policy,
            "Reading the binlog",
        )

        yield from consumer.iter_data_items()

        self.last_event_gtid = consumer.last_event_gtid
        self.last_event_log_file = consumer.last_event_log_file
        self.last_event_log_pos = consumer.last_event_log_pos
        self.generated_all = consumer.consumed_all
        self.history = consumer.history
        self.truncated = consumer.truncated
        self.unknown_layout = consumer.unknown_layout
        self.skip_tables.update(consumer.truncated, consumer.unknown_layout)

    def _consume(self) -> "MessageConsumer":
        reader = BinLogStreamReader(
            **self.options,
            auto_position=self.start_gtid,
            log_file=self.start_log_file,
            log_pos=self.start_log_pos,
        )
        consumer = MessageConsumer(
            end_log_file=self.end_log_file,
            end_log_pos=self.end_log_pos,
            batch_size=self.batch_size,
            columns=self.columns,
            write_disposition=self.write_disposition,
            credentials=self.credentials,
            start_gtid=self.start_gtid,
            start_log_file=self.start_log_file,
            start_log_pos=self.start_log_pos,
            schema_name=self.schema_name,
            tables=self.tables,
            history=self.history.copy(),  # a retry starts from the layouts at the start
            table_keys=self.table_keys,
            append_tables=self.append_tables,
            skip_tables=self.skip_tables,
        )
        try:
            for event in reader:
                consumer.process_msg(event, reader)
            # the stream is exhausted: everything up to the end position was read
            consumer.finish()
        except StopReplication:
            pass
        finally:
            reader.close()
        return consumer


@dataclass
class _Segment:
    """Rows of one table that share one table schema. Starts with a meta item."""

    table_name: str
    column_names: List[str]
    columns: TTableSchemaColumns
    items: List[Union[TDataItem, DataItemWithMeta]]


class MessageConsumer:
    """Consumes MySQL binlog events and converts them to dlt-compatible data items.

    Batches end at a commit once `batch_size` rows were collected, or at the end position.
    A table schema change inside a batch starts a new segment with new column hints.
    """

    def __init__(
        self,
        end_log_file: str,
        end_log_pos: int,
        batch_size: int = 1000,
        columns: Optional[Dict[str, TTableSchemaColumns]] = None,
        write_disposition: TWriteDisposition = "merge",
        credentials: Optional[ConnectionStringCredentials] = None,
        start_gtid: Optional[str] = None,
        start_log_file: Optional[str] = None,
        start_log_pos: Optional[int] = None,
        schema_name: Optional[str] = None,
        tables: Optional[Sequence[str]] = None,
        history: Optional[SchemaHistory] = None,
        table_keys: Optional[Dict[str, List[str]]] = None,
        append_tables: Optional[Set[str]] = None,
        skip_tables: Optional[Set[str]] = None,
    ) -> None:
        self.end_log_file = end_log_file
        self.end_log_pos = end_log_pos
        self.end_lsn = _make_lsn(end_log_file, end_log_pos)
        self.batch_size = batch_size
        self.columns = columns or {}
        self.write_disposition = write_disposition
        self.credentials = credentials

        self.schema_name = schema_name
        self.tables = set(tables) if tables is not None else None
        self.history = history
        self.table_keys = table_keys or {}
        self.append_tables = append_tables or set()
        self.skip_tables = set(skip_tables or ())
        self.truncated: Set[str] = set()
        self.unknown_layout: Set[str] = set()
        self._skip_table_ids: Set[int] = set()

        self._pk_cache: Dict[Tuple[str, str], List[str]] = {}
        self.segments: List[_Segment] = []
        self._current_segment: Dict[str, int] = {}
        self._n_rows = 0
        self._in_transaction = False
        # XA transactions: their rows wait for XA COMMIT, which can come much later
        self._xa_current: Optional[str] = None
        self._xa_rows: Dict[str, List[Tuple[RowsEvent, int]]] = {}
        self._xa_pending: Dict[str, Tuple[Optional[str], Optional[int], Optional[str]]] = {}
        """Prepared XA transactions: position before XA START and the GTID of the prepare."""

        self.gtid_set: Optional[GtidSet] = GtidSet(start_gtid) if start_gtid else None
        self._pending_gtid: Optional[str] = None
        self.consumed_all = False
        # position of the last commit; a batch resumes from here
        self.last_event_gtid = start_gtid
        self.last_event_log_file = start_log_file
        self.last_event_log_pos = start_log_pos

    def process_msg(self, event: BinLogEvent, reader: BinLogStreamReader) -> None:
        """Routes a binlog event to its handler.

        Raises StopReplication when the end position or the batch size is reached.
        """
        event_lsn = _make_lsn(reader.log_file, reader.log_pos)
        if event_lsn > self.end_lsn:
            # the event belongs to a transaction committed after the run started
            self.finish()
            raise StopReplication("End position reached")

        if isinstance(event, TableMapEvent):
            self.process_table_map(event, event_lsn)
        elif isinstance(event, GtidEvent):
            # a transaction without a commit event (DDL) ends at the next GTID
            self._commit_gtid()
            self._pending_gtid = event.gtid
        elif isinstance(event, RotateEvent):
            if not self._in_transaction:
                self.last_event_log_file = event.next_binlog
                self.last_event_log_pos = event.position
        elif isinstance(event, (WriteRowsEvent, UpdateRowsEvent, DeleteRowsEvent)):
            self._in_transaction = True
            if self._xa_current is not None:
                self._xa_rows[self._xa_current].append((event, event_lsn))
            else:
                self._apply(event, event_lsn)
        elif isinstance(event, XidEvent):
            self._commit(reader)
        elif isinstance(event, XAPrepareEvent):
            xid, self._xa_current = self._xa_current, None
            if xid is None:
                pass
            elif event.one_phase:  # XA COMMIT ... ONE PHASE
                self._xa_resolve(xid, commit=True)
                self._commit(reader)
            else:
                # prepared: the rows wait for XA COMMIT. Its GTID joins the saved GTID set only
                # when the transaction is resolved, so a resumed batch reads it again.
                gtid, self._pending_gtid = self._pending_gtid, None
                file, pos, _ = self._xa_pending[xid]
                self._xa_pending[xid] = (file, pos, gtid)
                self._in_transaction = False
        elif isinstance(event, QueryEvent):
            query = " ".join(event.query.split())
            verb = query.upper()
            if verb.startswith("XA START"):
                xid = _xa_id(query)
                self._xa_current = xid
                self._xa_rows[xid] = []
                self._xa_pending[xid] = (
                    self.last_event_log_file,
                    self.last_event_log_pos,
                    None,
                )
                self._in_transaction = True
            elif verb.startswith("XA COMMIT") or verb.startswith("XA ROLLBACK"):
                self._xa_resolve(_xa_id(query), commit=verb.startswith("XA COMMIT"))
                self._commit(reader)
            elif verb == "BEGIN":
                self._in_transaction = True
            elif self._in_transaction and verb not in ("COMMIT", "ROLLBACK"):
                # SAVEPOINT, ROLLBACK TO SAVEPOINT, XA END/PREPARE: inside the transaction.
                # A batch must not end here: with GTIDs the rest of the transaction would be
                # skipped by the next batch.
                pass
            else:
                # COMMIT of a non-transactional engine, or a DDL statement
                if verb != "COMMIT":
                    self.process_ddl(event, event_lsn)
                self._commit(reader)

        if event_lsn == self.end_lsn:
            self.finish()
            raise StopReplication("End position reached")

    def finish(self) -> None:
        """Marks the batch as complete up to the end position."""
        self._commit_gtid()
        self.consumed_all = True
        self.last_event_log_file = self.end_log_file
        self.last_event_log_pos = self.end_log_pos
        if self.gtid_set is not None:
            self.last_event_gtid = str(self.gtid_set)
        self._hold_pending_xa()

    def _replicated(self, schema: Any, table: str) -> bool:
        if self.schema_name is not None and schema != self.schema_name:
            return False
        return self.tables is None or table in self.tables

    def process_table_map(self, event: TableMapEvent, lsn: int) -> None:
        """Names the columns of the table from the schema history, after checking the layout.

        Row events carry no column names, ENUM and SET labels with the default
        `binlog_row_metadata=MINIMAL`; the binlog reader decodes rows with the column objects
        of the table map, so they are completed here. Signedness and character sets come with
        the event. Rows of a table whose layout is unknown or does not match are skipped and
        the table is snapshotted again.
        """
        self._skip_table_ids.discard(event.table_id)
        if not self._replicated(event.schema, event.table) or self.history is None:
            return
        table_name = event.table
        if table_name in self.skip_tables:
            self._skip_table_ids.add(event.table_id)
            return
        metadata = getattr(event, "optional_metadata", None)
        if metadata is not None and metadata.column_name_list:
            return  # binlog_row_metadata=FULL: the reader named the columns
        unsigned = list(metadata.unsigned_column_list) if metadata is not None else []
        version = self.history.version_at(table_name, lsn)
        columns = version["columns"] if version is not None else None
        if columns is None:
            reason = "no column layout" if version is None else "the column layout is unknown"
            ok = False
        else:
            ok, reason = check_table_map(columns, event.columns, unsigned)
        if not ok:
            self._skip_table_ids.add(event.table_id)
            if self.history.seeded_after(table_name, lsn):
                return  # a later snapshot of the table holds these rows
            self.history.mark_unknown(table_name, lsn, reason)
            logger.warning(
                f"Rows of {self.schema_name}.{table_name} cannot be decoded from binlog position"
                f" {lsn} ({reason}); the table is snapshotted again."
            )
            self.unknown_layout.add(table_name)
            self.skip_tables.add(table_name)
            return

        charsets = list(getattr(metadata, "charset_collation_list", None) or [])
        enum_set_charsets = list(getattr(metadata, "enum_and_set_collation_list", None) or [])
        for i, (column, layout) in enumerate(zip(event.columns, columns)):
            column.name = layout["name"]
            if unsigned:
                column.unsigned = bool(unsigned[i])
            else:
                column.unsigned = bool(layout["unsigned"])
            charset = layout["charset"]
            if column.type in (
                FIELD_TYPE.STRING,
                FIELD_TYPE.VAR_STRING,
                FIELD_TYPE.VARCHAR,
                FIELD_TYPE.BLOB,
            ):
                if charsets:
                    charset = find_charset(str(charsets.pop(0)))[0]
                column.character_set_name = charset
            elif column.type in (FIELD_TYPE.ENUM, FIELD_TYPE.SET):
                if enum_set_charsets:
                    charset = find_charset(str(enum_set_charsets.pop(0)))[0]
                column.character_set_name = charset
                values = list(layout["values"] or [])
                if column.type == FIELD_TYPE.ENUM:
                    column.enum_values = [""] + values  # index 0 is the invalid value ''
                else:
                    column.set_values = values

    def process_ddl(self, event: QueryEvent, lsn: int) -> None:
        """Applies a DDL statement to the schema history. TRUNCATE snapshots the table again."""
        if self.history is None:
            return
        schema = event.schema.decode() if isinstance(event.schema, bytes) else event.schema
        for table_name in self.history.apply_ddl(event.query, schema or None, lsn):
            if self.tables is None or table_name in self.tables:
                logger.warning(
                    f"Table {self.schema_name}.{table_name} was truncated; it is snapshotted again."
                )
                self.truncated.add(table_name)
                self.skip_tables.add(table_name)

    def _apply(self, event: RowsEvent, lsn: int) -> None:
        if (
            getattr(event, "table_id", None) in self._skip_table_ids
            or event.table in self.skip_tables
        ):
            return
        segment = self.process_relation(event)
        self.process_change(event, segment, lsn)

    def _xa_resolve(self, xid: str, commit: bool) -> None:
        """Applies (XA COMMIT) or drops (XA ROLLBACK) the rows of a prepared XA transaction."""
        rows = self._xa_rows.pop(xid, None)
        _, _, gtid = self._xa_pending.pop(xid, (None, None, None))
        if gtid is not None and self.gtid_set is not None:
            self.gtid_set.merge_gtid(Gtid(gtid))
        if rows is None:
            if commit:
                logger.warning(
                    f"XA transaction {xid} was prepared before the replication position; its"
                    " rows are not replicated."
                )
            return
        if commit:
            for event, lsn in rows:
                self._apply(event, lsn)

    def _hold_pending_xa(self) -> None:
        """Keeps the resume position before the oldest XA transaction that is not resolved."""
        if not self._xa_pending:
            return
        file, pos, _ = next(iter(self._xa_pending.values()))
        if file is not None:
            self.last_event_log_file, self.last_event_log_pos = file, pos

    def _commit_gtid(self) -> None:
        if self._pending_gtid is None or self.gtid_set is None:
            return
        gtid = Gtid(self._pending_gtid)
        if gtid not in self.gtid_set:
            self.gtid_set.merge_gtid(gtid)
        self._pending_gtid = None

    def _commit(self, reader: BinLogStreamReader) -> None:
        """Records a transaction boundary and ends the batch if it is full."""
        self._in_transaction = False
        self._commit_gtid()
        self.last_event_log_file = reader.log_file
        self.last_event_log_pos = reader.log_pos
        if self.gtid_set is not None:
            self.last_event_gtid = str(self.gtid_set)
            # resume from here if the connection drops
            reader.auto_position = self.last_event_gtid
        self._hold_pending_xa()
        # while an XA transaction is prepared, the resume position cannot move: a batch that
        # ended now would start over at the same position. Read on to the end position.
        if self._n_rows >= self.batch_size and not self._xa_pending:
            raise StopReplication("Batch size reached")

    def iter_data_items(self) -> Iterator[Union[TDataItem, DataItemWithMeta]]:
        for segment in self.segments:
            if len(segment.items) > 1:
                yield segment.items[0]  # meta item with column hints only, no data
                yield dlt.mark.with_table_name(segment.items[1:], segment.table_name)

    def _get_primary_keys(self, schema_name: str, table_name: str) -> List[str]:
        if table_name in self.append_tables:
            return []
        if table_name in self.table_keys:
            return self.table_keys[table_name]
        cache_key = (schema_name, table_name)
        if cache_key not in self._pk_cache and self.credentials:
            pk = _get_pk(
                credentials=self.credentials, schema_name=schema_name, table_name=table_name
            )
            self._pk_cache[cache_key] = [pk] if isinstance(pk, str) else (pk or [])
        return self._pk_cache.get(cache_key, [])

    def process_relation(self, event: RowsEvent) -> _Segment:
        """Returns the segment for the table of `event`.

        Starts a new segment with a meta item when the table is new in this batch or its
        columns changed.
        """
        relation_id = f"{event.schema}.{event.table}"
        column_names = [col.name for col in event.columns]
        index = self._current_segment.get(relation_id)
        if index is not None and self.segments[index].column_names == column_names:
            return self.segments[index]

        columns: TTableSchemaColumns = {c.name: to_dlt_column_schema(c) for c in event.columns}
        for column_name, hints in self.columns.get(event.table, {}).items():
            if column_name in columns:
                columns[column_name] = merge_column(columns[column_name], dict(hints))  # type: ignore[arg-type]
        columns.update(replication_columns())

        meta_item = dlt.mark.with_hints(
            [],
            dlt.mark.make_hints(
                table_name=event.table,
                write_disposition=(
                    "append" if event.table in self.append_tables else self.write_disposition
                ),
                columns=columns,
                primary_key=self._get_primary_keys(event.schema, event.table) or None,
            ),
            create_table_variant=True,
        )
        segment = _Segment(event.table, column_names, columns, [meta_item])
        self._current_segment[relation_id] = len(self.segments)
        self.segments.append(segment)
        return segment

    def process_change(self, event: RowsEvent, segment: _Segment, lsn: int) -> None:
        """Adds data items for the rows of an insert, update, or delete event."""
        is_update = isinstance(event, UpdateRowsEvent)
        values_key = "after_values" if is_update else "values"
        type_ids = {col.name: col.type for col in event.columns}
        set_values = {
            col.name: col.set_values
            for col in event.columns
            if col.type == FIELD_TYPE.SET and getattr(col, "set_values", None)
        }
        event_ts = pendulum.from_timestamp(event.timestamp, tz="UTC")
        for_delete = isinstance(event, DeleteRowsEvent)
        keyless = event.table in self.append_tables
        keys = self._get_primary_keys(event.schema, event.table) if is_update else []

        def item(data: Dict[str, Any], deleted: bool) -> TDataItem:
            return self.gen_data_item(
                data=data,
                column_type_ids=type_ids,
                column_schema=segment.columns,
                lsn=lsn,
                event_ts=event_ts,
                for_delete=deleted,
                full_row=keyless,
                set_values=set_values,
            )

        for row in event.rows:
            before = _empty_sets(row.get("before_values"), row.get("before_none_sources"))
            values = _empty_sets(
                row[values_key], row.get("after_none_sources" if is_update else "none_sources")
            )
            after = item(values, for_delete)
            if keys and before and any(before.get(k) != values.get(k) for k in keys):
                # the primary key changed: the row under the old key is gone
                segment.items.append(item(before, True))
            segment.items.append(after)
        self._n_rows += len(event.rows)

    @staticmethod
    def gen_data_item(
        data: Dict[str, Any],
        column_type_ids: Dict[str, int],
        column_schema: TTableSchemaColumns,
        lsn: int,
        event_ts: pendulum.DateTime,
        for_delete: bool,
        full_row: bool = False,
        set_values: Optional[Dict[str, List[str]]] = None,
    ) -> TDataItem:
        """Generates a data item from row event data and its metadata.

        `full_row`: a delete of an append-only table keeps its values, NULLs stay NULL.
        """
        data_item = {
            col_name: to_dlt_val(
                val=col_value,
                type_id=column_type_ids[col_name],
                data_type=column_schema[col_name]["data_type"],
                for_delete=for_delete and not full_row,
                set_values=(set_values or {}).get(col_name),
            )
            for col_name, col_value in data.items()
        }
        data_item[C_DLT_LSN] = lsn
        if for_delete:
            data_item[C_DLT_DELETED_TS] = event_ts
        return data_item
