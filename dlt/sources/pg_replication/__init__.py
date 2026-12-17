from contextlib import closing
from typing import Any, Dict, Iterator, List, Literal, Optional, Tuple, Union

import dlt
from dlt.common import logger
from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract import DltResource
from dlt.sources.credentials import ConnectionStringCredentials
from dlt.sources.helpers.replication.exceptions import DataLossError
from dlt.sources.helpers.replication.hints import TWriteDispositionArg, resolve_write_disposition
from dlt.sources.helpers.replication.native import (
    ChangeStream,
    NativeReplication,
    missing_cdcx,
    replication_resource,
)
from dlt.sources.helpers.replication.tables import filter_tables

__all__ = ["DataLossError", "pg_replication"]


@dlt.source
def pg_replication(
    credentials: ConnectionStringCredentials = dlt.secrets.value,
    schema_name: str = dlt.config.value,
    publication_name: str = dlt.config.value,
    slot_name: str = dlt.config.value,
    include_tables: Optional[Union[str, List[str]]] = None,
    exclude_tables: Optional[Union[str, List[str]]] = None,
    columns: Optional[Dict[str, TTableSchemaColumns]] = None,
    reset: bool = False,
    initial_snapshots: bool = True,
    batch_size: int = 1000,
    write_disposition: TWriteDispositionArg = "merge",
    flush_slot: bool = True,
    max_batches: Optional[int] = None,
    write_mode: Optional[Literal["merge", "append-only"]] = None,
    slot_wait: float = 5.0,
    snapshot_credentials: Optional[ConnectionStringCredentials] = None,
    snapshot_position_wait: float = 30.0,
) -> List[DltResource]:
    """Read PostgreSQL snapshots and logical replication as Arrow with cdcx.

    Args:
        credentials (ConnectionStringCredentials): PostgreSQL connection credentials.
        schema_name (str): Schema containing the source tables.
        publication_name (str): Existing publication covering the selected tables. dlt never alters it.
        slot_name (str): Logical replication slot. cdcx prepares it if absent.
        include_tables: Glob patterns for tables to include.
        exclude_tables: Glob patterns applied after inclusion.
        columns: dlt column hints per table.
        reset (bool): Start from the current WAL position and repeat initial snapshots, if enabled.
        initial_snapshots (bool): Backfill selected tables before reading their changes.
        batch_size (int): Target Arrow batch size in rows.
        write_disposition: Merge by row identity, or append change events.
        flush_slot (bool): Allow PostgreSQL to discard WAL up to the previously stored position.
        max_batches: Stop after this many batches when there is a safe resume position.
        write_mode: Deprecated spelling of `write_disposition`.
        slot_wait (float): Seconds to wait for another reader to release the slot.
        snapshot_credentials (ConnectionStringCredentials): Optional physical standby for snapshots.
        snapshot_position_wait (float): Seconds a standby snapshot waits for WAL replay.

    Returns:
        List[DltResource]: The Arrow replication resource.
    """
    try:
        from cdcx import postgres
    except ModuleNotFoundError as ex:
        raise missing_cdcx("pg_replication") from ex

    connection = credentials.to_native_representation()
    snapshot_connection = (
        snapshot_credentials.to_native_representation() if snapshot_credentials else connection
    )
    table_names = _select_tables(connection, schema_name, include_tables, exclude_tables)
    tables = [(schema_name, name) for name in table_names]

    def prepare() -> str:
        prepared = postgres.prepare(
            connection=connection, slot=slot_name, publication=publication_name, tables=tables
        )
        return postgres.current_position(connection) if reset else prepared

    def snapshot(table: Tuple[str, str], position: str) -> Iterator[pa.RecordBatch]:
        for chunk in postgres.plan_snapshot(
            connection=snapshot_connection,
            table=table,
            position=position,
            position_wait=snapshot_position_wait,
        ):
            yield from postgres.snapshot(
                connection=snapshot_connection,
                chunk=chunk,
                position=position,
                position_wait=snapshot_position_wait,
                batch_rows=batch_size,
            )

    def changes(
        tables: List[Tuple[str, str]], start: str, stop: str, stored: Optional[str]
    ) -> ChangeStream:
        return postgres.read(
            connection=connection,
            slot=slot_name,
            publication=publication_name,
            tables=tables,
            start=start,
            stop=stop,
            stored=stored if flush_slot else None,
            slot_wait=slot_wait,
            batch_rows=batch_size,
        )

    def legacy_position(state: Dict[str, Any]) -> Optional[str]:
        lsn = state.get("last_commit_lsn")
        return f"{lsn >> 32:X}/{lsn & 0xFFFFFFFF:X}" if lsn else None

    native = NativeReplication(
        lambda: postgres.current_position(connection), prepare, snapshot, changes, legacy_position
    )
    return [
        replication_resource(
            native,
            slot_name,
            schema_name,
            table_names,
            columns or {},
            initial_snapshots,
            resolve_write_disposition(write_disposition, write_mode),
            reset,
            max_batches,
        )
    ]


def _select_tables(
    connection: str,
    schema_name: str,
    include_tables: Optional[Union[str, List[str]]],
    exclude_tables: Optional[Union[str, List[str]]],
) -> List[str]:
    """Select tables with a primary key or replica identity index."""
    import psycopg2

    with closing(psycopg2.connect(connection, connect_timeout=15)) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.relname, EXISTS (
                SELECT FROM pg_index i
                WHERE i.indrelid = c.oid AND (i.indisprimary OR i.indisreplident)
            )
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s AND c.relkind IN ('r', 'p') AND NOT c.relispartition
            ORDER BY c.relname
            """,
            (schema_name,),
        )
        has_identity = dict(cur.fetchall())
    selected = []
    for name in filter_tables(list(has_identity), include_tables, exclude_tables):
        if has_identity[name]:
            selected.append(name)
        else:
            logger.warning(
                f"Skipping {schema_name}.{name}: no primary key or replica identity index"
            )
    if not selected:
        raise ValueError(
            f"No tables with a row identity selected in PostgreSQL schema {schema_name!r}"
        )
    return selected
