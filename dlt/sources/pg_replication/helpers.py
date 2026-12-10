import fnmatch
from dataclasses import dataclass, field
from datetime import datetime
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
import psycopg2
from dlt.common import logger
from dlt.common.configuration.specs.config_section_context import ConfigSectionContext
from dlt.common.data_types.typing import TDataType
from dlt.common.data_writers.escape import escape_postgres_identifier
from dlt.common.schema.typing import (
    TColumnNames,
    TTableSchemaColumns,
    TWriteDisposition,
)
from dlt.common.schema.utils import merge_column
from dlt.common.typing import TDataItem
from dlt.extract import DltResource
from dlt.extract.items import DataItemWithMeta
from dlt.sources.config import with_config
from dlt.sources.credentials import ConnectionStringCredentials
from psycopg2.extensions import connection as ConnectionExt
from psycopg2.extensions import cursor
from psycopg2.extras import (
    LogicalReplicationConnection,
    ReplicationCursor,
    ReplicationMessage,
    StopReplication,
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
from .constants import CONNECTORX_SUPPORTED_PG_TYPES
from .decoders import (
    Begin,
    ColumnData,
    Delete,
    Insert,
    Relation,
    Truncate,
    Update,
)
from .exceptions import PublicationNotFoundError
from .schema_types import INTERVAL_OID, to_dlt_column_schema, to_dlt_column_type, to_dlt_val


class ColumnInfo(NamedTuple):
    """Column metadata read from `pg_catalog`."""

    name: str
    type_id: int
    atttypmod: int
    type_name: str
    is_array: bool
    element_type_id: int
    description: Optional[str]


def source_setup(
    credentials: ConnectionStringCredentials,
    publication_name: str,
    slot_name: str,
    schema_name: str,
    include_tables: Optional[Union[str, List[str]]] = None,
    exclude_tables: Optional[Union[str, List[str]]] = None,
    reset: bool = False,
    manage_publication: bool = True,
) -> Dict[str, Any]:
    """Setup for pg_replication source.

    Args:
        credentials (ConnectionStringCredentials): Database connection credentials.
        schema_name (str): The schema to replicate tables from.
        publication_name (str): The name of the publication to create or use.
        slot_name (str): The name of the replication slot to create or use.
        reset (bool): If set to True, the existing slot and publication are dropped
            and recreated. The resources ignore the saved position and snapshot flags.
        include_tables (Optional[Union[str, List[str]]]): Glob patterns for tables to include.
            If not provided, all tables in the schema are included.
        exclude_tables (Optional[Union[str, List[str]]]): Glob patterns for tables to exclude.
            These patterns are applied after include_tables.
        manage_publication (bool): Whether to create and drop publication
            automatically. If set to False, the publication must exist before
            running the pipeline.

    Returns:
        Dict[str, Any]: Dictionary containing the following derived information:
            - 'tables': List of table names after filtering
            - 'columns_info': Column metadata per table
            - 'keys': Key columns per table (primary key or replica identity index)
            - 'append_tables': Tables without a key, loaded append-only
            - 'setup_resources': List of setup resources
    """
    tables = discover_schema_tables(
        credentials=credentials,
        schema_name=schema_name,
        include_tables=include_tables,
        exclude_tables=exclude_tables,
    )
    if not tables:
        raise ValueError(f"No tables found in schema '{schema_name}' after filtering")
    keys, append_tables, skipped = get_table_keys(credentials, schema_name, tables)
    for table_name, reason in skipped.items():
        logger.warning(f"Table {schema_name}.{table_name} is not replicated: {reason}")
    tables = [t for t in tables if t not in skipped]
    if not tables:
        raise ValueError(f"No replicable tables in schema '{schema_name}' after filtering")

    rep_conn = _get_rep_conn(credentials)
    try:
        with rep_conn.cursor() as rep_cur:
            if reset:
                drop_replication_slot(slot_name, rep_cur)
                if manage_publication:
                    drop_publication(publication_name, rep_cur)

            publication = get_publication(publication_name, rep_cur)
            if publication is None:
                if not manage_publication:
                    raise ValueError(
                        f"Publication '{publication_name}' does not exist and manage_publication"
                        " is False. Please create the publication manually or set"
                        " manage_publication=True."
                    )
                create_publication(publication_name, rep_cur, schema_name, tables)
            else:
                all_tables, publishes_truncate, publication_tables = publication
                if all_tables and skipped:
                    logger.warning(
                        f"Publication '{publication_name}' is FOR ALL TABLES: Postgres rejects"
                        " UPDATE and DELETE on its tables without a replica identity"
                        f" ({sorted(skipped)}). Run with reset=True to recreate it for the"
                        " replicated tables only."
                    )
                missing_tables = [
                    table
                    for table in tables
                    if not all_tables and f"{schema_name}.{table}" not in publication_tables
                ]
                if missing_tables and manage_publication:
                    add_publication_tables(publication_name, rep_cur, schema_name, missing_tables)
                elif missing_tables:
                    raise ValueError(
                        f"Publication '{publication_name}' is missing required tables:"
                        f" {[f'{schema_name}.{t}' for t in missing_tables]}. Please ensure the"
                        " publication includes these tables before proceeding."
                    )
                if not publishes_truncate:
                    logger.warning(
                        f"Publication '{publication_name}' does not publish TRUNCATE: truncated"
                        " tables keep their rows in the destination."
                    )

            create_replication_slot(slot_name, rep_cur)

    except Exception:
        rep_conn.rollback()
        raise
    else:
        rep_conn.commit()
    finally:
        rep_conn.close()

    return {
        "tables": tables,
        "columns_info": get_columns_info(credentials, schema_name, tables),
        "keys": keys,
        "append_tables": append_tables,
        "setup_resources": [],
    }


PUBLISHED_OPERATIONS = "insert, update, delete, truncate"


def create_publication(
    name: str,
    cur: cursor,
    schema_name: str,
    tables: Sequence[str],
) -> None:
    """Creates a publication for the replicated tables.

    Only these tables: a publication that publishes updates and deletes makes Postgres reject
    UPDATE and DELETE on tables without a replica identity, so `FOR ALL TABLES` could break
    writes to unrelated tables. Requires ownership of the tables.
    """
    esc_name = escape_postgres_identifier(name)
    table_list = ", ".join(_make_qualified_table_name(schema_name, t) for t in tables)
    try:
        cur.execute(
            f"CREATE PUBLICATION {esc_name} FOR TABLE {table_list}"
            f" WITH (publish = '{PUBLISHED_OPERATIONS}');"
        )
        logger.info(f"Created publication {esc_name} for {len(tables)} tables")
    except psycopg2.errors.DuplicateObject:  # the publication already exists
        logger.info(f'Publication "{name}" already exists.')


def add_publication_tables(name: str, cur: cursor, schema_name: str, tables: Sequence[str]) -> None:
    """Adds tables to a publication the source manages."""
    esc_name = escape_postgres_identifier(name)
    table_list = ", ".join(_make_qualified_table_name(schema_name, t) for t in tables)
    cur.execute(f"ALTER PUBLICATION {esc_name} ADD TABLE {table_list};")
    logger.info(f"Added tables {list(tables)} to publication {esc_name}")


def get_publication(name: str, cur: cursor) -> Optional[Tuple[bool, bool, Set[str]]]:
    """Returns (for all tables, publishes truncate, `schema.table` names), None if missing."""
    cur.execute("SELECT puballtables, pubtruncate FROM pg_publication WHERE pubname = %s", (name,))
    row = cur.fetchone()
    if row is None:
        return None
    cur.execute(
        "SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = %s", (name,)
    )
    return bool(row[0]), bool(row[1]), {f"{r[0]}.{r[1]}" for r in cur.fetchall()}


def get_table_keys(
    credentials: ConnectionStringCredentials,
    schema_name: str,
    tables: Sequence[str],
) -> Tuple[Dict[str, List[str]], Set[str], Dict[str, str]]:
    """Decides how the changes of each table are keyed, from its replica identity.

    Returns key columns per table, tables without a key that are loaded append-only, and tables
    that cannot be replicated with the reason:
    - primary key: key, unless REPLICA IDENTITY NOTHING (changes carry no key)
    - REPLICA IDENTITY USING INDEX: the index columns
    - REPLICA IDENTITY FULL without a primary key: no key; every change is appended
    - otherwise: not replicated. Such a table must stay out of the publication: Postgres
      rejects UPDATE and DELETE on it if a publication publishes them.
    """
    with _get_conn(credentials) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.relname, c.relreplident,
                (SELECT array_agg(a.attname ORDER BY k.ord)
                 FROM pg_index i
                 CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
                 JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                 WHERE i.indrelid = c.oid AND i.indisprimary),
                (SELECT array_agg(a.attname ORDER BY k.ord)
                 FROM pg_index i
                 CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
                 JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                 WHERE i.indrelid = c.oid AND i.indisreplident)
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s AND c.relname = ANY(%s)
            """,
            (schema_name, list(tables)),
        )
        rows = cur.fetchall()
    keys: Dict[str, List[str]] = {}
    append_tables: Set[str] = set()
    skipped: Dict[str, str] = {}
    for table_name, identity, primary_key, identity_index in rows:
        if identity == "n":
            skipped[table_name] = "REPLICA IDENTITY NOTHING: its updates and deletes carry no key"
        elif identity == "i" and identity_index:
            keys[table_name] = list(identity_index)
        elif primary_key:
            keys[table_name] = list(primary_key)
        elif identity == "f":
            append_tables.add(table_name)
        else:
            skipped[table_name] = (
                "no primary key and no REPLICA IDENTITY FULL or USING INDEX, so its updates"
                " and deletes cannot be matched"
            )
    return keys, append_tables, skipped


def create_replication_slot(  # type: ignore[return]
    name: str, cur: ReplicationCursor, output_plugin: str = "pgoutput"
) -> Optional[Dict[str, str]]:
    """Creates a replication slot if it doesn't exist yet."""
    try:
        cur.create_replication_slot(name, output_plugin=output_plugin)
        logger.info(f'Successfully created replication slot "{name}".')
        result = cur.fetchone()
        return {
            "slot_name": result[0],
            "consistent_point": result[1],
            "snapshot_name": result[2],
            "output_plugin": result[3],
        }
    except psycopg2.errors.DuplicateObject:  # the replication slot already exists
        logger.info(f'Replication slot "{name}" cannot be created because it already exists.')


def drop_replication_slot(name: str, cur: ReplicationCursor) -> None:
    """Drops a replication slot if it exists."""
    try:
        cur.drop_replication_slot(name)
        logger.info(f'Successfully dropped replication slot "{name}".')
    except psycopg2.errors.UndefinedObject:  # the replication slot does not exist
        logger.info(f'Replication slot "{name}" cannot be dropped because it does not exist.')


def drop_publication(name: str, cur: ReplicationCursor) -> None:
    """Drops a publication if it exists."""
    esc_name = escape_postgres_identifier(name)
    try:
        cur.execute(f"DROP PUBLICATION {esc_name};")
        logger.info(f"Successfully dropped publication {esc_name}.")
    except psycopg2.errors.UndefinedObject:  # the publication does not exist
        logger.info(f"Publication {esc_name} cannot be dropped because it does not exist.")


def get_columns_info(
    credentials: ConnectionStringCredentials,
    schema_name: str,
    tables: Sequence[str],
) -> Dict[str, List[ColumnInfo]]:
    """Reads column metadata of `tables` from `pg_catalog` in one query.

    Generated columns are left out: pgoutput does not publish them, so a snapshot with them
    would load values that replicated changes set to NULL.
    """
    if not tables:
        return {}
    with _get_conn(credentials) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.relname, a.attname, a.atttypid, a.atttypmod, t.typname,
                t.typcategory = 'A', t.typelem, col_description(c.oid, a.attnum)
            FROM pg_attribute a
            JOIN pg_class c ON a.attrelid = c.oid
            JOIN pg_namespace n ON c.relnamespace = n.oid
            JOIN pg_type t ON a.atttypid = t.oid
            WHERE n.nspname = %s AND c.relname = ANY(%s)
                AND a.attnum > 0 AND NOT a.attisdropped
                -- pgoutput does not publish generated columns
                AND a.attgenerated = ''
            ORDER BY c.relname, a.attnum
            """,
            (schema_name, list(tables)),
        )
        rows = cur.fetchall()

    columns_info: Dict[str, List[ColumnInfo]] = {}
    for table_name, *column in rows:
        columns_info.setdefault(table_name, []).append(ColumnInfo(*column))
    return columns_info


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
                **to_dlt_column_type(col.type_id, col.atttypmod, col.is_array),
            }
            if col.description and col.description.strip():
                hint["description"] = col.description.strip()
            table_hints[col.name] = hint  # type: ignore[assignment]
        hints[table_name] = table_hints
    return hints


def get_array_element_types(
    columns_info: Dict[str, List[ColumnInfo]],
) -> Dict[str, Dict[str, TDataType]]:
    """Returns the dlt data type of the elements of each array column, per table."""
    return {
        table_name: {
            col.name: to_dlt_column_type(col.element_type_id, -1)["data_type"]
            for col in columns
            if col.is_array
        }
        for table_name, columns in columns_info.items()
    }


def build_snapshot_query(
    table_name: str,
    schema_name: str,
    columns: List[ColumnInfo],
) -> str:
    """Builds the snapshot SELECT with casts for types that ConnectorX cannot read.

    - Arrays are read as JSON (`to_jsonb`), like the replicated values.
    - Intervals are read as seconds (`EXTRACT(EPOCH ...)`), like the replicated values.
    - `real` is read through its text, like the replicated values.
    - Other unsupported types (enums, domains, ranges, ...) are read as text.
    """
    if not columns:
        raise ValueError(f"Table {schema_name}.{table_name} not found or has no columns")

    select_parts = []
    for col in columns:
        escaped = escape_postgres_identifier(col.name)
        if col.is_array:
            select_parts.append(f"to_jsonb({escaped}) AS {escaped}")
        elif col.type_id == INTERVAL_OID:
            select_parts.append(f"EXTRACT(EPOCH FROM {escaped})::float8 AS {escaped}")
        elif col.type_name in ("float4", "real"):
            # through text like the replicated value: 1.1 and not 1.100000023841858
            select_parts.append(f"{escaped}::text::float8 AS {escaped}")
        elif col.type_name in CONNECTORX_SUPPORTED_PG_TYPES:
            select_parts.append(escaped)
        else:
            select_parts.append(f"{escaped}::text AS {escaped}")

    query = (
        f"SELECT {', '.join(select_parts)} FROM"
        f" {_make_qualified_table_name(schema_name, table_name)}"
    )
    logger.debug(f"Built snapshot query: {query}")
    return query


@with_config(
    sections=("sources", "pg_replication"),
    sections_merge_style=ConfigSectionContext.resource_merge_style,
    section_arg_name="slot_name",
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
    table_keys: Optional[Dict[str, List[str]]] = None,
    append_tables: Optional[Set[str]] = None,
) -> List[DltResource]:
    """Creates snapshot resources for the specified tables.

    Args:
        credentials: Database connection credentials.
        schema_name: Name of the schema containing the tables.
        tables: Table names to create snapshot resources for.
        columns_info: Catalog metadata per table, from `get_columns_info`.
        columns: Column hints per table to apply on the snapshot tables.
        batch_size: Number of rows per Arrow batch.
        reset: Snapshot again although the snapshot completed in an earlier run.
        write_disposition: The write disposition of the replication. A table has one; merge
            upserts snapshot rows by primary key, also into tables that already hold rows.
        table_keys: Key columns per table, from `get_table_keys`. Read from the catalog if None.
        append_tables: Tables without a key: append-only, whatever `write_disposition` is.
    """
    columns = columns or {}
    if table_keys is None:
        table_keys, append_tables, _ = get_table_keys(credentials, schema_name, tables)
    keys = table_keys
    append_tables = append_tables or set()
    resources = []
    for table_name in tables:
        primary_key = keys.get(table_name)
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
                # a table without a key cannot be merged: its changes are appended
                write_disposition="append" if table_name in append_tables else write_disposition,
                batch_size=batch_size,
                reset=reset,
            )
        )
    return resources


def get_max_lsn(
    slot_name: str,
    options: Dict[str, str],
    credentials: ConnectionStringCredentials,
) -> Optional[int]:
    """Returns maximum Log Sequence Number (LSN) in replication slot.

    Returns None if the replication slot is empty.
    Does not consume the slot, i.e. messages are not flushed.
    Raises error if the replication slot or publication does not exist.
    """
    # comma-separated value string
    options_str = ", ".join(f"'{x}'" for xs in list(map(list, options.items())) for x in xs)
    with _get_conn(credentials) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT MAX(lsn) - '0/0' AS max_lsn FROM"
                f" pg_logical_slot_peek_binary_changes('{slot_name}', NULL, NULL, {options_str});"  # subtract '0/0' to convert pg_lsn type to int (https://stackoverflow.com/a/73738472)
            )
            lsn: int = cur.fetchone()[0]
        return lsn


def lsn_int_to_hex(lsn: int) -> str:
    """Convert integer LSN to postgres' hexadecimal representation."""
    # https://stackoverflow.com/questions/66797767/lsn-external-representation.
    return f"{lsn >> 32 & 4294967295:X}/{lsn & 4294967295:08X}"


def advance_slot(
    end_lsn: int,
    slot_name: str,
    credentials: ConnectionStringCredentials,
) -> None:
    """Advances position in the replication slot.

    Flushes all messages upto (and including) the message with LSN = `end_lsn`.
    This function is used as alternative to psycopg2's `send_feedback` method, because
    the behavior of that method seems odd when used outside of `consume_stream`.
    """
    if end_lsn != 0:
        with _get_conn(credentials) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT * FROM pg_replication_slot_advance('{slot_name}',"
                    f" '{lsn_int_to_hex(end_lsn)}');"
                )


def get_confirmed_flush_lsn(
    slot_name: str, credentials: ConnectionStringCredentials
) -> Optional[int]:
    """Returns the position up to which the slot confirmed changes, None if it has none."""
    with _get_conn(credentials) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT confirmed_flush_lsn - '0/0' FROM pg_replication_slots WHERE slot_name = %s",
                (slot_name,),
            )
            row = cur.fetchone()
    return int(row[0]) if row and row[0] is not None else None


def _get_conn(
    credentials: ConnectionStringCredentials,
    connection_factory: Optional[Any] = None,
) -> ConnectionExt:
    """Returns a psycopg2 connection to interact with postgres."""
    conn = psycopg2.connect(
        dsn=credentials.to_native_representation(),
        connection_factory=connection_factory,
        connect_timeout=15,
    )
    if connection_factory is not LogicalReplicationConnection:
        conn.autocommit = False
    return conn  # type: ignore[no-any-return]


def _get_rep_conn(
    credentials: ConnectionStringCredentials,
) -> LogicalReplicationConnection:
    """Returns a psycopg2 LogicalReplicationConnection to interact with postgres replication functionality.

    Raises error if the user does not have the REPLICATION attribute assigned.
    """
    return _get_conn(credentials, LogicalReplicationConnection)  # type: ignore[return-value]


def _make_qualified_table_name(schema_name: str, table_name: str) -> str:
    """Escapes and combines a schema and table name."""
    return escape_postgres_identifier(schema_name) + "." + escape_postgres_identifier(table_name)


def _get_pk(
    credentials: ConnectionStringCredentials,
    schema_name: str,
    table_name: str,
) -> Optional[Union[str, List[str]]]:
    """Returns primary key column(s) for postgres table.

    Returns None if no primary key columns exist.
    """
    qual_name = _make_qualified_table_name(schema_name, table_name)

    with _get_conn(credentials) as conn:
        with conn.cursor() as cur:
            # https://wiki.postgresql.org/wiki/Retrieve_primary_key_columns
            query = """
                SELECT a.attname
                FROM   pg_index i
                JOIN   pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
                WHERE  i.indrelid = %s::regclass
                AND    i.indisprimary;
            """
            cur.execute(query, (qual_name,))
            result: List[str] = [tup[0] for tup in cur.fetchall()]
            if len(result) == 0:
                return None
            elif len(result) == 1:
                return result[0]
            return result


def get_publication_tables(
    publication_name: str,
    cur: cursor,
) -> List[str]:
    """Returns list of tables in a publication.

    Args:
        publication_name: Name of the publication
        cur: Database cursor

    Returns:
        List of table names in the publication, or None if the publication doesn't exist
    """
    # First check if publication exists
    cur.execute("SELECT 1 FROM pg_publication WHERE pubname = %s", (publication_name,))
    if cur.fetchone() is None:
        raise PublicationNotFoundError(f"Publication {publication_name} does not exist.")

    query = """
        SELECT schemaname, tablename
        FROM pg_publication_tables
        WHERE pubname = %s
        ORDER BY schemaname, tablename;
    """
    cur.execute(query, (publication_name,))
    result = cur.fetchall()
    return [f"{row[0]}.{row[1]}" for row in result]


@dlt.resource(
    name=lambda args: args["slot_name"],
    standalone=True,
)
def replication_resource(
    credentials: ConnectionStringCredentials,
    schema_name: str,
    publication_name: str,
    slot_name: str,
    tables: List[str],
    columns: Optional[Dict[str, TTableSchemaColumns]] = None,
    array_element_types: Optional[Dict[str, Dict[str, TDataType]]] = None,
    batch_size: int = 1000,
    write_disposition: TWriteDisposition = "merge",
    flush_slot: bool = True,
    reset: bool = False,
    max_batches: Optional[int] = None,
    retry_policy: RetryPolicy = DEFAULT_RETRY_POLICY,
    table_keys: Optional[Dict[str, List[str]]] = None,
    append_tables: Optional[Set[str]] = None,
) -> Iterable[Union[TDataItem, DataItemWithMeta]]:
    """Resource yielding data items for changes in one or more postgres tables.

    - Relies on a replication slot and publication that publishes DML operations
      (`insert`, `update`, and/or `delete`).
    - Maintains LSN of last consumed commit in state to track progress.
    - At start of the run, advances the slot up to the last commit consumed in the previous run.
    - Skips changes of tables that are not in `tables`, e.g. from a `FOR ALL TABLES` publication.
    - Raises `DataLossError` when the slot already moved past the saved position.
    - A TRUNCATE marks the table for a new snapshot. The next run skips the changes of the
      table up to its end position, then reads the table again and loads it with `replace`.
    - Unchanged TOAST values that pgoutput does not send are read again by key.

    Args:
        credentials (ConnectionStringCredentials): Postgres database credentials.
        schema_name (str): Name of the schema to replicate tables from.
        publication_name (str): Name of the publication that publishes DML operations.
        slot_name (str): Name of the replication slot to consume replication messages from.
        tables (List[str]): Table names to replicate.
        columns (Optional[Dict[str, TTableSchemaColumns]]): Column hints per table. They
            override the types read from the replication stream. For example:
            ```
            columns={
                "table_x": {"col_a": {"data_type": "json"}},
                "table_y": {"col_y": {"precision": 32}},
            }
            ```
        array_element_types (Optional[Dict[str, Dict[str, TDataType]]]): dlt data type of the
            elements of array columns, per table. Array columns are loaded as JSON lists.
        batch_size (int): Number of changed rows after which a batch ends at the next commit.
            All changes of one transaction are always in the same batch.
        write_disposition (TWriteDisposition): "merge" for final state tables, "append" for a
            change stream.
        flush_slot (bool): Whether processed messages are discarded from the replication
            slot. Recommended value is True. Be careful when setting False—not flushing
            can eventually lead to a "disk full" condition on the server, because
            the server retains all the WAL segments that might be needed to stream
            the changes via all of the currently open replication slots.
        reset (bool): Ignore the saved position and read the slot from its start, after the
            source recreated it.
        max_batches: Stops the run after this many batches; the next run continues there.
        retry_policy: Retries of a batch after connection errors, from the last commit.
        table_keys: Key columns per table, from `get_table_keys`. Read from the catalog if None.
        append_tables: Tables without a key: append-only, whatever `write_disposition` is.

    Yields:
        Data items for changes published in the publication.
    """
    resource_state = dlt.current.resource_state()
    if reset:
        # the source recreated the slot; the saved position belongs to the old one
        resource_state.pop("last_commit_lsn", None)
    start_lsn = resource_state.get("last_commit_lsn", 0)
    if start_lsn:
        confirmed = get_confirmed_flush_lsn(slot_name, credentials)
        if confirmed is not None and confirmed > start_lsn:
            # the server streams from `confirmed_flush_lsn`; changes before it are gone
            raise DataLossError(
                f"Replication slot {slot_name} confirmed {lsn_int_to_hex(confirmed)}, past the"
                f" saved position {lsn_int_to_hex(start_lsn)}. Changes in between are no longer"
                " available. Reset the source (reset=True) to take new snapshots."
            )
    if flush_slot and start_lsn:
        try:
            advance_slot(start_lsn, slot_name, credentials)
        except psycopg2.errors.ObjectNotInPrerequisiteState as ex:
            if "cannot advance replication slot" not in str(ex):
                raise
            raise DataLossError(
                f"Replication slot {slot_name} moved past the saved position"
                f" {lsn_int_to_hex(start_lsn)}. Changes in between are no longer available."
                f" Reset the source (reset=True) to take new snapshots. Details: {ex}"
            ) from ex

    if table_keys is None:
        table_keys, append_tables, _ = get_table_keys(credentials, schema_name, tables)
    keys = table_keys
    append_tables = append_tables or set()
    # tables truncated in an earlier run: their changes up to `end_lsn` are replaced by a new
    # snapshot after it
    resnapshot = {t: r for t, r in pending_resnapshots(resource_state).items() if t in tables}
    skip_tables = set(resnapshot)

    options = {"publication_names": publication_name, "proto_version": "1"}
    end_lsn = get_max_lsn(slot_name, options, credentials)
    if end_lsn is None:
        yield from _resnapshot(
            resnapshot,
            resource_state,
            credentials,
            schema_name,
            columns,
            keys,
            append_tables,
            batch_size,
        )
        return
    logger.info(
        f"Replicating slot {slot_name} publication {publication_name} from {start_lsn} to {end_lsn}"
    )

    n_batches = 0
    while True:
        gen = ItemGenerator(
            credentials=credentials,
            slot_name=slot_name,
            options=options,
            end_lsn=end_lsn,
            start_lsn=start_lsn,
            batch_size=batch_size,
            columns=columns,
            array_element_types=array_element_types,
            write_disposition=write_disposition,
            schema_name=schema_name,
            tables=tables,
            retry_policy=retry_policy,
            keys=keys,
            append_tables=append_tables,
            skip_tables=skip_tables,
        )
        yield from gen
        n_batches += 1
        for table_name in gen.truncated:
            # rows of the table may be in this package already, so the new snapshot is loaded
            # by the next run: `replace` would also load them
            request_resnapshot(resource_state, table_name, "TRUNCATE")
        if gen.last_commit_lsn is not None:
            start_lsn = gen.last_commit_lsn
        if gen.generated_all:
            resource_state["last_commit_lsn"] = start_lsn
            yield from _resnapshot(
                resnapshot,
                resource_state,
                credentials,
                schema_name,
                columns,
                keys,
                append_tables,
                batch_size,
            )
            break
        if max_batches and n_batches >= max_batches:
            resource_state["last_commit_lsn"] = start_lsn
            logger.info(
                f"Stopping after {n_batches} batches (max_batches) at"
                f" {lsn_int_to_hex(start_lsn)}; the next run continues from there."
            )
            break


def _resnapshot(
    tables: Dict[str, str],
    resource_state: Dict[str, Any],
    credentials: ConnectionStringCredentials,
    schema_name: str,
    columns: Optional[Dict[str, TTableSchemaColumns]],
    keys: Dict[str, List[str]],
    append_tables: Set[str],
    batch_size: int,
) -> Iterator[DataItemWithMeta]:
    """Snapshots `tables` again and loads them with `replace`.

    Runs after the changes up to the end position of the run were read, with the changes of
    these tables skipped. The rows are read later than that position, and the next run replays
    the changes in between (at-least-once).
    """

    def read(table_name: str) -> Iterator[Any]:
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
            keys.get(table_name),
        )
        clear_resnapshot(resource_state, table_name)


def check_schema_exists(schema_name: str, credentials: ConnectionStringCredentials) -> bool:
    """Check if a schema exists in the database.

    Args:
        schema_name: Name of the schema to check
        credentials: Database credentials

    Returns:
        bool: True if schema exists, False otherwise
    """
    try:
        with _get_conn(credentials) as conn:
            with conn.cursor() as cur:
                query = """
                    SELECT 1
                    FROM information_schema.schemata
                    WHERE schema_name = %s
                """
                cur.execute(query, (schema_name,))
                return bool(cur.fetchone())
    except Exception as e:
        logger.error(f"Failed to check if schema {schema_name} exists: {e}")
        raise


def discover_schema_tables(
    credentials: ConnectionStringCredentials,
    schema_name: str,
    include_tables: Optional[Union[str, List[str]]] = None,
    exclude_tables: Optional[Union[str, List[str]]] = None,
) -> List[str]:
    """Discover tables in a schema with optional filtering.

    Args:
        schema_name: Name of the schema
        credentials: Database credentials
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
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = %s
                    AND table_type = 'BASE TABLE'
                    ORDER BY table_name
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
        raise


def filter_tables(
    table_names: List[str],
    include_tables: Optional[Union[str, List[str]]] = None,
    exclude_tables: Optional[Union[str, List[str]]] = None,
) -> List[str]:
    """Filter table names using include/exclude patterns.

    Args:
        table_names: List of table names to filter
        include_tables: Glob patterns for tables to include
        exclude_tables: Glob patterns for tables to exclude

    Returns:
        Filtered list of table names
    """
    if include_tables is None and exclude_tables is None:
        return table_names

    # Convert single patterns to lists
    if isinstance(include_tables, str):
        include_tables = [include_tables]
    if isinstance(exclude_tables, str):
        exclude_tables = [exclude_tables]

    filtered_tables = table_names.copy()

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

    logger.info(f"Filtered {len(table_names)} tables to {len(filtered_tables)} tables")

    if not filtered_tables:
        logger.warning("No tables matched the include/exclude patterns")
        return []

    return filtered_tables


@dataclass
class ItemGenerator:
    credentials: ConnectionStringCredentials
    slot_name: str
    tables: List[str]
    options: Dict[str, str]
    end_lsn: int
    start_lsn: int = 0
    batch_size: int = 1000
    columns: Optional[Dict[str, TTableSchemaColumns]] = None
    array_element_types: Optional[Dict[str, Dict[str, TDataType]]] = None
    write_disposition: TWriteDisposition = "merge"
    schema_name: str = "public"
    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)
    keys: Dict[str, List[str]] = field(default_factory=dict)
    append_tables: Set[str] = field(default_factory=set)
    skip_tables: Set[str] = field(default_factory=set)
    """Tables whose changes are skipped; a TRUNCATE adds its tables"""
    last_commit_lsn: Optional[int] = field(default=None, init=False)
    generated_all: bool = False
    truncated: Set[str] = field(default_factory=set, init=False)

    def __iter__(self) -> Iterator[Union[TDataItem, DataItemWithMeta]]:
        """Yields replication messages from MessageConsumer.

        Starts replication of messages published by the publication from the replication slot.
        Maintains LSN of last consumed Commit message in object state.
        Does not advance the slot. A batch that fails with a connection error is read again
        from `start_lsn`; nothing of it was yielded yet.
        """
        consumer = call_with_retry(
            self._consume,
            (psycopg2.OperationalError, psycopg2.InterfaceError),
            self.retry_policy,
            f"Reading replication slot {self.slot_name} from {lsn_int_to_hex(self.start_lsn)}",
        )

        yield from consumer.iter_data_items()

        self.last_commit_lsn = consumer.last_commit_lsn
        self.generated_all = consumer.consumed_all
        self.truncated = consumer.truncated
        self.skip_tables.update(consumer.truncated)

    def _consume(self) -> "MessageConsumer":
        consumer = MessageConsumer(
            end_lsn=self.end_lsn,
            batch_size=self.batch_size,
            columns=self.columns,
            array_element_types=self.array_element_types,
            write_disposition=self.write_disposition,
            credentials=self.credentials,
            schema_name=self.schema_name,
            tables=self.tables,
            keys=self.keys,
            append_tables=self.append_tables,
            skip_tables=self.skip_tables,
        )
        cur = _get_rep_conn(self.credentials).cursor()
        try:
            cur.start_replication(
                slot_name=self.slot_name,
                start_lsn=self.start_lsn,
                decode=False,
                options=self.options,
            )
            cur.consume_stream(consumer)
        except StopReplication:  # completed batch or reached `end_lsn`
            pass
        finally:
            cur.connection.close()
        consumer.read_unchanged_toast()
        return consumer


@dataclass
class _Segment:
    """Rows of one table that share one table schema. Starts with a meta item."""

    table_name: str
    columns: TTableSchemaColumns
    column_names: List[str]
    type_ids: List[int]
    array_element_types: Dict[str, TDataType]
    items: List[Union[TDataItem, DataItemWithMeta]]


class MessageConsumer:
    """Consumes messages from a ReplicationCursor sequentially.

    Generates data item for each `insert`, `update`, and `delete` message.
    Ends a batch at a commit once `batch_size` rows were collected, or at `end_lsn`.
    A Relation message for a table already seen in the batch (schema change) starts a new
    segment with new column hints.

    Keys: the primary key or the replica identity index (`keys`). Tables in `append_tables`
    (REPLICA IDENTITY FULL without a primary key) have no key: every change is appended.
    A TRUNCATE adds its tables to `truncated` and `skip_tables`.
    """

    def __init__(
        self,
        tables: List[str],
        end_lsn: int,
        batch_size: int = 1000,
        columns: Optional[Dict[str, TTableSchemaColumns]] = None,
        array_element_types: Optional[Dict[str, Dict[str, TDataType]]] = None,
        write_disposition: TWriteDisposition = "merge",
        credentials: Optional[ConnectionStringCredentials] = None,
        schema_name: str = "public",
        keys: Optional[Dict[str, List[str]]] = None,
        append_tables: Optional[Set[str]] = None,
        skip_tables: Optional[Set[str]] = None,
    ) -> None:
        self.end_lsn = end_lsn
        self.batch_size = batch_size
        self.columns = columns or {}
        self.array_element_types = array_element_types or {}
        self.write_disposition = write_disposition
        self.credentials = credentials
        self.schema_name = schema_name
        self.tables = set(tables)
        self.keys = keys if keys is not None else {}
        self.append_tables = append_tables or set()
        self.skip_tables = set(skip_tables or ())
        self.truncated: Set[str] = set()

        self._pk_cache: Dict[str, List[str]] = {}
        self._relation_names: Dict[int, str] = {}  # relation_id -> table in `schema_name`
        # updates without unchanged TOAST values: (segment, item, key values, columns)
        self._unchanged_toast: List[Tuple[_Segment, Dict[str, Any], Tuple[str, ...], List[str]]] = (
            []
        )
        self.segments: List[_Segment] = []
        self._current_segment: Dict[int, _Segment] = {}  # relation_id -> segment
        self._ignored_relations: Set[int] = set()
        self._toast_warned: Set[str] = set()
        self._n_rows = 0

        self.consumed_all: bool = False
        self.last_commit_ts: datetime
        self.last_commit_lsn: Optional[int] = None

    def __call__(self, msg: ReplicationMessage) -> None:
        """Processes message received from stream."""
        self.process_msg(msg)

    def process_msg(self, msg: ReplicationMessage) -> None:
        """Processes encoded replication message.

        Breaks out of stream with StopReplication exception when
        - `end_lsn` is reached
        - `batch_size` is reached at a commit
        """
        op = msg.payload[0]
        if op == 73:  # 'I' - Insert
            self.process_change(Insert(msg.payload), msg.data_start)
        elif op == 85:  # 'U' - Update
            self.process_change(Update(msg.payload), msg.data_start)
        elif op == 68:  # 'D' - Delete
            self.process_change(Delete(msg.payload), msg.data_start)
        elif op == 66:  # 'B' - Begin
            self.last_commit_ts = Begin(msg.payload).commit_ts
        elif op == 67:  # 'C' - Commit
            self.process_commit(msg)
        elif op == 82:  # 'R' - Relation
            self.process_relation(Relation(msg.payload))
        elif op == 84:  # 'T' - Truncate
            self.process_truncate(Truncate(msg.payload))
        elif op in (
            89,  # 'Y' (Type)
            79,  # 'O' (Origin)
            83,  # 'S' (Savepoint)
            77,  # 'M' (Message)
        ):
            logger.debug(f"Skipping message type: {chr(op)} (0x{op:02x})")
        else:
            raise ValueError(
                f"Unknown or unsupported replication message type: {chr(op)} (0x{op:02x})"
            )

    def process_commit(self, msg: ReplicationMessage) -> None:
        """Updates object state when Commit message is observed.

        Raises StopReplication when `end_lsn` or `batch_size` is reached.
        """
        self.last_commit_lsn = msg.data_start
        if msg.data_start >= self.end_lsn:
            self.consumed_all = True
        if self.consumed_all or self._n_rows >= self.batch_size:
            raise StopReplication

    def iter_data_items(self) -> Iterator[Union[TDataItem, DataItemWithMeta]]:
        for segment in self.segments:
            if len(segment.items) > 1:
                yield segment.items[0]  # meta item with column hints only, no data
                yield dlt.mark.with_table_name(segment.items[1:], segment.table_name)

    def _get_primary_keys(self, schema_name: str, table_name: str) -> List[str]:
        """Key columns of a table; none for tables without a key."""
        if table_name in self.append_tables:
            return []
        if table_name in self.keys:
            return self.keys[table_name]
        if table_name not in self._pk_cache and self.credentials:
            pk = _get_pk(
                credentials=self.credentials, schema_name=schema_name, table_name=table_name
            )
            self._pk_cache[table_name] = [pk] if isinstance(pk, str) else (pk or [])
        return self._pk_cache.get(table_name, [])

    def process_truncate(self, decoded_msg: Truncate) -> None:
        """Marks truncated tables for a new snapshot and skips their later changes.

        pgoutput sends the Relation of each table before the Truncate.
        """
        for relation_id in decoded_msg.relation_ids:
            if relation_id in self._ignored_relations and relation_id not in self._relation_names:
                continue  # not replicated
            table_name = self._relation_names.get(relation_id)
            if table_name is None:
                raise ValueError(f"Truncate of relation {relation_id} without Relation message.")
            if table_name in self.tables:
                logger.warning(f"Table {self.schema_name}.{table_name} was truncated")
                self.truncated.add(table_name)
                self.skip_tables.add(table_name)

    def process_relation(self, decoded_msg: Relation) -> None:
        """Processes a replication message of type Relation.

        Starts a new segment with a meta item that emits the column hints of the table.
        Relations of tables outside `schema_name` and `tables` are ignored.
        """
        schema_name = decoded_msg.namespace or "public"
        table_name = decoded_msg.relation_name
        if schema_name != self.schema_name or table_name not in self.tables:
            logger.debug(f"Ignoring changes of {schema_name}.{table_name}: not replicated.")
            self._ignored_relations.add(decoded_msg.relation_id)
            self._relation_names.pop(decoded_msg.relation_id, None)
            return
        self._ignored_relations.discard(decoded_msg.relation_id)
        self._relation_names[decoded_msg.relation_id] = table_name

        array_element_types = self.array_element_types.get(table_name, {})
        columns: TTableSchemaColumns = {
            c.name: to_dlt_column_schema(c, c.name in array_element_types)
            for c in decoded_msg.columns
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
                write_disposition=(
                    "append" if table_name in self.append_tables else self.write_disposition
                ),
                columns=columns,
                primary_key=self._get_primary_keys(schema_name, table_name) or None,
            ),
            create_table_variant=True,
        )
        segment = _Segment(
            table_name=table_name,
            columns=columns,
            column_names=[c.name for c in decoded_msg.columns],
            type_ids=[c.type_id for c in decoded_msg.columns],
            array_element_types=array_element_types,
            items=[meta_item],
        )
        self._current_segment[decoded_msg.relation_id] = segment
        self.segments.append(segment)

    def process_change(
        self, decoded_msg: Union[Insert, Update, Delete], msg_start_lsn: int
    ) -> None:
        """Processes replication message of type Insert, Update, or Delete.

        Adds data item for inserted/updated/deleted record to the current segment.
        """
        if decoded_msg.relation_id in self._ignored_relations:
            return
        segment = self._current_segment.get(decoded_msg.relation_id)
        if segment is None:
            raise ValueError(
                f"Change for relation {decoded_msg.relation_id} without Relation message."
            )
        if segment.table_name in self.skip_tables:
            return  # truncated: a new snapshot replaces the table

        old_data: Optional[List[ColumnData]] = None
        if isinstance(decoded_msg, Delete):
            column_data = decoded_msg.old_tuple.column_data
        else:
            column_data = decoded_msg.new_tuple.column_data
            if isinstance(decoded_msg, Update) and decoded_msg.optional_tuple_identifier == "O":
                old_data = decoded_msg.old_tuple.column_data

        unchanged: List[str] = []
        if any(c.col_data_category == "u" for c in column_data):
            column_data, unchanged = self._fill_unchanged_toast(segment, column_data, old_data)

        keyless = segment.table_name in self.append_tables
        if (
            not keyless
            and isinstance(decoded_msg, Update)
            and decoded_msg.optional_tuple_identifier in ("K", "O")
        ):
            # the old tuple comes with a changed key ("K") or with REPLICA IDENTITY FULL ("O")
            old_tuple = decoded_msg.old_tuple.column_data
            keys = self._get_primary_keys(self.schema_name, segment.table_name)
            positions = [segment.column_names.index(k) for k in keys if k in segment.column_names]
            if positions and any(
                old_tuple[i].col_data != column_data[i].col_data for i in positions
            ):
                # the key changed: the row under the old key is gone
                segment.items.append(
                    self.gen_data_item(
                        old_tuple, segment, msg_start_lsn, self.last_commit_ts, for_delete=True
                    )
                )
                self._n_rows += 1

        item = self.gen_data_item(
            data=column_data,
            segment=segment,
            lsn=msg_start_lsn,
            commit_ts=self.last_commit_ts,
            for_delete=isinstance(decoded_msg, Delete),
            full_row=keyless,
        )
        segment.items.append(item)
        self._n_rows += 1
        if unchanged:
            key_values = self._key_values(segment, column_data)
            if key_values is not None:
                self._unchanged_toast.append((segment, item, key_values, unchanged))

    def _key_values(
        self, segment: _Segment, column_data: List[ColumnData]
    ) -> Optional[Tuple[str, ...]]:
        keys = self.keys.get(segment.table_name) or []
        if not keys or any(k not in segment.column_names for k in keys):
            return None
        values = [column_data[segment.column_names.index(k)] for k in keys]
        if any(v.col_data_category != "t" for v in values):
            return None
        return tuple(str(v.col_data) for v in values)

    def _fill_unchanged_toast(
        self,
        segment: _Segment,
        column_data: List[ColumnData],
        old_data: Optional[List[ColumnData]],
    ) -> Tuple[List[ColumnData], List[str]]:
        """Takes unchanged TOAST values from the old row when the table logs full rows.

        Without `REPLICA IDENTITY FULL` pgoutput sends neither the new nor the old value. Returns
        the names of these columns; `read_unchanged_toast` reads their values by key.
        """
        if old_data is not None:
            return [
                old if new.col_data_category == "u" else new
                for new, old in zip(column_data, old_data, strict=True)
            ], []
        unchanged = [
            name
            for name, col in zip(segment.column_names, column_data, strict=True)
            if col.col_data_category == "u"
        ]
        return column_data, unchanged

    def read_unchanged_toast(self) -> None:
        """Reads the unchanged TOAST values that pgoutput did not send, by key.

        Like the reselect post processor of Debezium: the value is the current one, which may
        be newer than the change. A later change of the row loads its own values, so the
        table ends up equal to the source (at-least-once). Rows deleted since keep NULL until
        their delete is replicated.
        """
        if not self._unchanged_toast:
            return
        pending: Dict[str, List[Tuple[_Segment, Dict[str, Any], Tuple[str, ...], List[str]]]] = {}
        for entry in self._unchanged_toast:
            pending.setdefault(entry[0].table_name, []).append(entry)
        with _get_conn(self.credentials) as conn, conn.cursor() as cur:
            for table_name, entries in pending.items():
                self._read_table_toast(cur, table_name, entries)
        self._unchanged_toast = []

    def _read_table_toast(
        self,
        cur: cursor,
        table_name: str,
        entries: List[Tuple[_Segment, Dict[str, Any], Tuple[str, ...], List[str]]],
    ) -> None:
        qual_name = _make_qualified_table_name(self.schema_name, table_name)
        keys = self.keys[table_name]
        cur.execute(
            "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute"
            " WHERE attrelid = %s::regclass AND attnum > 0 AND NOT attisdropped",
            (qual_name,),
        )
        types = dict(cur.fetchall())
        columns = sorted({c for entry in entries for c in entry[3] if c in types})
        if not columns or any(k not in types for k in keys):
            return
        esc_keys = [escape_postgres_identifier(k) for k in keys]
        select = ", ".join(
            [f"{k}::text" for k in esc_keys]
            + [f"{escape_postgres_identifier(c)}::text" for c in columns]
        )
        placeholder = "(" + ", ".join(f"%s::{types[k]}" for k in keys) + ")"
        key_list = sorted({entry[2] for entry in entries})
        found: Dict[Tuple[str, ...], Tuple[Any, ...]] = {}
        for start in range(0, len(key_list), 1000):
            chunk = key_list[start : start + 1000]
            cur.execute(
                f"SELECT {select} FROM {qual_name} WHERE ({', '.join(esc_keys)}) IN"
                f" (VALUES {', '.join([placeholder] * len(chunk))})",
                [v for key in chunk for v in key],
            )
            for row in cur.fetchall():
                found[tuple(row[: len(keys)])] = row[len(keys) :]
        n_missing = 0
        for segment, item, key_values, unchanged in entries:
            row = found.get(key_values)
            if row is None:
                n_missing += 1
                continue
            for name in unchanged:
                if name not in columns or name not in segment.columns:
                    continue
                value = row[columns.index(name)]
                idx = segment.column_names.index(name)
                item[name] = to_dlt_val(
                    val=value,
                    data_type=segment.columns[name]["data_type"],
                    byte1="n" if value is None else "t",
                    for_delete=False,
                    type_id=segment.type_ids[idx],
                    array_element_type=segment.array_element_types.get(name),
                )
        logger.info(
            f"Read unchanged TOAST values of {len(entries) - n_missing} updates of {qual_name}"
            + (f"; {n_missing} rows no longer exist" if n_missing else "")
        )

    @staticmethod
    def gen_data_item(
        data: List[ColumnData],
        segment: _Segment,
        lsn: int,
        commit_ts: datetime,
        for_delete: bool,
        full_row: bool = False,
    ) -> TDataItem:
        """Generates data item from replication message data and corresponding metadata.

        `full_row`: a delete carries the whole row (REPLICA IDENTITY FULL), so NULLs stay NULL.
        """
        data_item: Dict[str, Any] = {}
        for name, type_id, col in zip(segment.column_names, segment.type_ids, data, strict=True):
            data_item[name] = to_dlt_val(
                val=col.col_data,
                data_type=segment.columns[name]["data_type"],
                byte1=col.col_data_category,
                for_delete=for_delete and not full_row,
                type_id=type_id,
                array_element_type=segment.array_element_types.get(name),
            )
        data_item[C_DLT_LSN] = lsn
        if for_delete:
            data_item[C_DLT_DELETED_TS] = commit_ts
        return data_item
