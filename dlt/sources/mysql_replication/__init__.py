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

__all__ = ["DataLossError", "mysql_replication"]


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

    Returns:
        List[DltResource]: The Arrow replication resource.
    """
    try:
        from cdcx import mysql
    except ModuleNotFoundError as ex:
        raise missing_cdcx("mysql_replication") from ex

    connection = credentials.to_native_representation()
    table_names, kind = _select_tables(credentials, schema_name, include_tables, exclude_tables)

    def current() -> str:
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

    def legacy_position(state: Dict[str, Any]) -> Optional[str]:
        source_state = dlt.current.source_state()
        if kind == "gtid":
            gtid = state.get("last_event_gtid") or source_state.get("init_gtid")
            return f"gtid:{gtid}" if gtid else None
        log_file = state.get("last_event_log_file") or source_state.get("init_log_file")
        offset = state.get("last_event_log_pos") or source_state.get("init_log_pos")
        return f"file:{log_file}:{offset}" if log_file is not None and offset is not None else None

    return [
        replication_resource(
            NativeReplication(current, current, snapshot, changes, legacy_position),
            str(server_id),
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
    credentials: ConnectionStringCredentials,
    schema_name: str,
    include_tables: Optional[Union[str, List[str]]],
    exclude_tables: Optional[Union[str, List[str]]],
) -> Tuple[List[str], Literal["file", "gtid"]]:
    """Select tables with a usable row identity and the binlog cursor kind."""
    import pymysql
    from pymysql.constants import CLIENT

    class CatalogConnection(pymysql.Connection):
        def _request_authentication(self) -> None:
            # PyMySQL otherwise falls back to cleartext when the server does not offer TLS.
            if self.ssl and not self.server_capabilities & CLIENT.SSL:
                raise pymysql.OperationalError(2026, "MySQL server does not support required TLS")
            super()._request_authentication()

    options = credentials.get_query()
    ca = options.get("ssl_ca")
    require_tls = str(options.get("require_ssl", False)).lower() == "true"
    if ca is not None and not require_tls:
        raise ValueError("ssl_ca requires require_ssl=true in the MySQL connection URL")
    tls = (
        {
            "ca": ca,
            "verify_mode": str(options.get("verify_ca", True)).lower() != "false",
            "check_hostname": str(options.get("verify_identity", True)).lower() != "false",
        }
        if require_tls
        else None
    )
    with (
        CatalogConnection(
            host=credentials.host,
            port=credentials.port or 3306,
            user=credentials.username,
            password=credentials.password,
            database=schema_name,
            connect_timeout=15,
            autocommit=True,
            ssl=tls,
        ) as conn,
        conn.cursor() as cur,
    ):
        cur.execute("SELECT @@GLOBAL.gtid_mode")
        kind: Literal["file", "gtid"] = "gtid" if cur.fetchone()[0] == "ON" else "file"
        cur.execute(
            """
            SELECT DISTINCT t.TABLE_NAME, COALESCE(k.usable, 0)
            FROM information_schema.TABLES t
            LEFT JOIN (
                SELECT s.TABLE_NAME, 1 AS usable
                FROM information_schema.STATISTICS s
                LEFT JOIN information_schema.COLUMNS c ON c.TABLE_SCHEMA = s.TABLE_SCHEMA
                  AND c.TABLE_NAME = s.TABLE_NAME AND c.COLUMN_NAME = s.COLUMN_NAME
                WHERE s.TABLE_SCHEMA = %s AND s.NON_UNIQUE = 0
                GROUP BY s.TABLE_NAME, s.INDEX_NAME
                HAVING COUNT(*) = COUNT(CASE WHEN s.INDEX_NAME = 'PRIMARY' OR (
                    s.NULLABLE = '' AND s.SUB_PART IS NULL AND s.EXPRESSION IS NULL
                    AND c.EXTRA NOT LIKE '%%VIRTUAL GENERATED%%')
                    THEN 1 END)
            ) k ON k.TABLE_NAME = t.TABLE_NAME
            WHERE t.TABLE_SCHEMA = %s AND t.TABLE_TYPE = 'BASE TABLE'
            ORDER BY t.TABLE_NAME
            """,
            (schema_name, schema_name),
        )
        has_identity = dict(cur.fetchall())
    selected = []
    for name in filter_tables(list(has_identity), include_tables, exclude_tables):
        if has_identity[name]:
            selected.append(name)
        else:
            logger.warning(f"Skipping {schema_name}.{name}: no primary key or usable unique index")
    if not selected:
        raise ValueError(
            f"No tables with a row identity selected in MySQL database {schema_name!r}"
        )
    return selected, kind
