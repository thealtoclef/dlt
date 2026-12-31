from typing import Any, Dict, Iterator, List, Literal, Optional, Set, Tuple, Union

import dlt
from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract import DltResource
from dlt.sources.credentials import ConnectionStringCredentials
from dlt.sources.helpers.replication.cdcx import (
    ChangeStream,
    NativeReplication,
    is_initial_snapshot_pending,
    missing_cdcx,
    replication_resource,
)
from dlt.sources.helpers.replication.cloud_sql import (
    CloudSqlConfiguration,
    cloud_sql_connection,
    validate_cloud_sql_config,
)
from dlt.sources.helpers.replication.exceptions import DataLossError
from dlt.sources.helpers.replication.hints import TWriteDispositionArg, resolve_write_disposition
from dlt.sources.helpers.replication.tables import select_discovered_tables

__all__ = [
    "CloudSqlConfiguration",
    "DataLossError",
    "is_initial_snapshot_pending",
    "pg_replication",
]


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
    batch_size: int = 10_000,
    write_disposition: TWriteDispositionArg = "merge",
    flush_slot: bool = True,
    write_mode: Optional[Literal["merge", "append-only"]] = None,
    slot_wait: float = 5.0,
    snapshot_credentials: Optional[ConnectionStringCredentials] = None,
    snapshot_position_wait: float = 30.0,
    cloud_sql: Optional[CloudSqlConfiguration] = None,
    snapshot_cloud_sql: Optional[CloudSqlConfiguration] = None,
    max_snapshot_chunks_per_run: Optional[int] = None,
) -> List[DltResource]:
    """Read PostgreSQL snapshots and logical replication as Arrow with cdcx.

    Args:
        credentials (ConnectionStringCredentials): PostgreSQL connection credentials.
        schema_name (str): Schema from which to select published tables.
        publication_name (str): Existing publication defining the source tables. dlt never alters it.
        slot_name (str): Logical replication slot. cdcx prepares it if absent.
        include_tables: Glob patterns for tables to include.
        exclude_tables: Glob patterns applied after inclusion.
        columns: dlt column hints per table.
        reset (bool): Start from the current WAL position and repeat initial snapshots, if enabled.
        initial_snapshots (bool): Backfill selected tables before reading their changes.
        batch_size (int): Target Arrow batch size in rows.
        write_disposition: Merge by row identity, or append change events. Tables without a row identity are always appended.
        flush_slot (bool): Allow PostgreSQL to discard WAL up to the previously stored position.
        write_mode: Deprecated spelling of `write_disposition`.
        slot_wait (float): Seconds to wait for another reader to release the slot.
        snapshot_credentials (ConnectionStringCredentials): Optional physical standby for snapshots.
        snapshot_position_wait (float): Seconds a standby snapshot waits for WAL replay.
        cloud_sql: Optional Cloud SQL transport settings for the primary. Uses Google Application Default Credentials.
        snapshot_cloud_sql: Optional Cloud SQL transport settings for snapshots. When set, snapshot planning and
            reads use a separate bridge for this instance; omitted snapshot_credentials reuse the primary credentials.
        max_snapshot_chunks_per_run (Optional[int]): Split initial snapshots across runs. Each run takes at most this many
            chunks and the next run continues. Changes are read once all initial snapshots complete.
            Snapshots of tables added later and resnapshots are not split. Loop runs with
            `is_initial_snapshot_pending` to finish in one task. To reset a split snapshot, pass
            `reset=True` to the first run only; orchestrators should reset with `refresh` instead.

    Returns:
        List[DltResource]: The Arrow replication resource.
    """
    cloud_sql_config = validate_cloud_sql_config(cloud_sql)
    snapshot_cloud_sql_config = validate_cloud_sql_config(
        snapshot_cloud_sql, name="snapshot_cloud_sql"
    )
    try:
        from cdcx import postgres
        from cdcx.postgres import discover_tables
    except ImportError as ex:
        raise missing_cdcx("pg_replication") from ex

    def select_tables(connection: str, enrolled: Set[str]) -> List[str]:
        return select_discovered_tables(
            discover_tables(connection=connection, publication=publication_name),
            schema_name,
            f"PostgreSQL publication {publication_name!r}, schema {schema_name!r}",
            include_tables,
            exclude_tables,
            enrolled,
        )

    def legacy_position(state: Dict[str, Any]) -> Optional[str]:
        lsn = state.get("last_commit_lsn")
        return f"{lsn >> 32:X}/{lsn & 0xFFFFFFFF:X}" if lsn else None

    def native_factory(connection: str, snapshot_connection: Optional[str]) -> NativeReplication:
        snapshot_connection = (
            snapshot_connection
            if snapshot_connection is not None
            else (
                snapshot_credentials.to_native_representation()
                if snapshot_credentials
                else connection
            )
        )

        def prepare(tables: List[Tuple[str, str]]) -> str:
            prepared = postgres.prepare(
                connection=connection,
                slot=slot_name,
                publication=publication_name,
                tables=tables,
            )
            return postgres.current_position(connection) if reset else prepared

        def plan_snapshot(table: Tuple[str, str], position: str) -> List[Any]:
            return list(
                postgres.plan_snapshot(
                    connection=snapshot_connection,
                    table=table,
                    position=position,
                    position_wait=snapshot_position_wait,
                )
            )

        def snapshot_chunk(chunk: Any, position: str) -> Iterator[pa.RecordBatch]:
            return postgres.snapshot(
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

        return NativeReplication(
            lambda _: postgres.current_position(connection),
            prepare,
            plan_snapshot,
            snapshot_chunk,
            changes,
            legacy_position,
        )

    snapshot_connection_scope = (
        (
            lambda: cloud_sql_connection(
                snapshot_credentials or credentials,
                snapshot_cloud_sql_config,
                engine="postgres",
                source="pg_replication",
                name="snapshot_cloud_sql",
            )
        )
        if snapshot_cloud_sql_config is not None
        else None
    )
    return [
        replication_resource(
            native_factory,
            schema_name,
            select_tables,
            columns or {},
            initial_snapshots,
            resolve_write_disposition(write_disposition, write_mode),
            reset,
            lambda: cloud_sql_connection(
                credentials,
                cloud_sql_config,
                engine="postgres",
                source="pg_replication",
            ),
            snapshot_connection_scope=snapshot_connection_scope,
            max_snapshot_chunks_per_run=max_snapshot_chunks_per_run,
        )
    ]
