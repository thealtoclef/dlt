from typing import Any, Dict, Iterator, List, Literal, Optional, Set, Tuple, Union

import dlt
from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract import DltResource
from dlt.sources.credentials import ConnectionStringCredentials
from dlt.sources.helpers.replication.cdcx import (
    ChangeStream,
    NativeReplication,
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

__all__ = ["CloudSqlConfiguration", "DataLossError", "mysql_replication"]


@dlt.source
def mysql_replication(
    credentials: ConnectionStringCredentials = dlt.secrets.value,
    schema_name: str = dlt.config.value,
    server_id: int = dlt.config.value,
    include_tables: Optional[Union[str, List[str]]] = None,
    exclude_tables: Optional[Union[str, List[str]]] = None,
    columns: Optional[Dict[str, TTableSchemaColumns]] = None,
    initial_snapshots: bool = True,
    batch_size: int = 1000,
    write_disposition: TWriteDispositionArg = "merge",
    reset: bool = False,
    max_batches: Optional[int] = None,
    write_mode: Optional[Literal["merge", "append-only"]] = None,
    position_kind: Literal["file", "gtid"] = "file",
    cloud_sql: Optional[CloudSqlConfiguration] = None,
) -> List[DltResource]:
    """Read MySQL snapshots and binlog changes as Arrow with cdcx.

    Args:
        credentials (ConnectionStringCredentials): MySQL URL and TLS settings.
        schema_name (str): Database containing the source tables.
        server_id (int): Unique server ID for the binlog reader.
        include_tables: Glob patterns for tables to include.
        exclude_tables: Glob patterns applied after inclusion.
        columns: dlt column hints per table.
        initial_snapshots (bool): Backfill selected tables before reading their changes.
        batch_size (int): Target Arrow batch size in rows.
        write_disposition: Merge by row identity, or append change events.
        reset (bool): Start from the current binlog position and repeat initial snapshots, if enabled.
        max_batches: Stop after this many batches when there is a safe resume position.
        write_mode: Deprecated spelling of `write_disposition`.
        position_kind: Cursor format for a new or reset run. Resumes use the stored format.
        cloud_sql: Optional Cloud SQL transport settings. Uses Google Application Default Credentials.

    Returns:
        List[DltResource]: The Arrow replication resource.
    """
    cloud_sql_config = validate_cloud_sql_config(cloud_sql)
    try:
        from cdcx import mysql
        from cdcx.mysql import discover_tables
    except ImportError as ex:
        raise missing_cdcx("mysql_replication") from ex

    def select_tables(connection: str, enrolled: Set[str]) -> List[str]:
        return select_discovered_tables(
            discover_tables(connection=connection, schema=schema_name),
            schema_name,
            f"MySQL database {schema_name!r}",
            include_tables,
            exclude_tables,
            enrolled,
        )

    def legacy_position(state: Dict[str, Any]) -> Optional[str]:
        for checkpoint, prefix in ((state, "last_event"), (dlt.current.source_state(), "init")):
            if gtid := checkpoint.get(f"{prefix}_gtid"):
                return f"gtid:{gtid}"
            log_file = checkpoint.get(f"{prefix}_log_file")
            offset = checkpoint.get(f"{prefix}_log_pos")
            if log_file is not None and offset is not None:
                return f"file:{log_file}:{offset}"
        return None

    def native_factory(connection: str, _snapshot_connection: Optional[str]) -> NativeReplication:
        def initial(_tables: List[Tuple[str, str]]) -> str:
            return mysql.current_position(connection=connection, kind=position_kind)

        def current(start: str) -> str:
            kind: Literal["file", "gtid"] = "gtid" if start.startswith("gtid:") else "file"
            return mysql.current_position(connection=connection, kind=kind)

        def snapshot(table: Tuple[str, str], _position: str) -> Iterator[pa.RecordBatch]:
            for chunk in mysql.plan_snapshot(connection=connection, table=table):
                yield from mysql.snapshot(connection=connection, chunk=chunk, batch_rows=batch_size)

        def changes(
            tables: List[Tuple[str, str]], start: str, stop: str, stored: Optional[str]
        ) -> ChangeStream:
            return mysql.read(
                connection=connection,
                tables=tables,
                start=start,
                stop=stop,
                server_id=server_id,
                batch_rows=batch_size,
            )

        return NativeReplication(current, initial, snapshot, changes, legacy_position)

    return [
        replication_resource(
            native_factory,
            schema_name,
            select_tables,
            columns or {},
            initial_snapshots,
            resolve_write_disposition(write_disposition, write_mode),
            reset,
            max_batches,
            lambda: cloud_sql_connection(
                credentials,
                cloud_sql_config,
                engine="mysql",
                source="mysql_replication",
            ),
        )
    ]
