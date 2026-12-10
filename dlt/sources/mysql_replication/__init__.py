from typing import Dict, List, Literal, Optional, Union

import dlt
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract import DltResource
from dlt.sources.credentials import ConnectionStringCredentials

from dlt.sources.helpers.replication import (
    RetryPolicy,
    TWriteDispositionArg,
    merge_table_columns,
    resolve_write_disposition,
)
from .exceptions import DataLossError
from .helpers import (
    build_column_hints,
    create_snapshot_resources,
    replication_resource,
    source_setup,
)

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
    retry_attempts: int = 3,
    retry_backoff_seconds: float = 1.0,
    write_mode: Optional[Literal["merge", "append-only"]] = None,
) -> List[DltResource]:
    """MySQL replication source with initial snapshots and ongoing replication.

    Combines initial table snapshots (read with ConnectorX) with binlog replication using GTID
    or binlog coordinates. Column types, precision and comments come from
    `INFORMATION_SCHEMA` and are shared by snapshot and replication tables.

    Args:
        credentials (ConnectionStringCredentials): MySQL database credentials.
        schema_name (str): MySQL database/schema name.
        server_id (int): Unique server ID for MySQL replication connection.
        include_tables (Optional[Union[str, List[str]]]): Glob patterns for tables to include.
          If not provided, all tables in the schema are included.
        exclude_tables (Optional[Union[str, List[str]]]): Glob patterns for tables to exclude.
          These patterns are applied after include_tables.
        columns (Optional[Dict[str, TTableSchemaColumns]]): Maps table name(s) to column
          hints. They override the detected hints on snapshot and replication tables.
        initial_snapshots (bool): Whether to load the existing rows of each table with
          ConnectorX before replicating changes.
        batch_size (int): Number of rows per snapshot batch, and number of changed rows after
          which a replication batch ends at the next commit.
        write_disposition (TWriteDispositionArg): How changes are written.
            - "merge": Default. Tables are replicas of the source tables.
            - "append": Tables hold every change event (insert, update, delete).
        reset (bool): Ignores the saved replication position and snapshot flags. The run
          captures a new start position and takes new snapshots, which `merge` tables upsert.
          Rows deleted in between stay; to rebuild the tables run the pipeline with
          `refresh="drop_sources"` instead.
        max_batches (Optional[int]): Stops a run after this many replication batches; the
          next run continues from there. A failed run repeats at most this much work. None
          (default) replicates up to the position at the start of the run.
        retry_attempts (int): Retries of a replication batch after a connection error. A retry
          continues from the last commit of the previous batch.
        retry_backoff_seconds (float): Delay before the first retry; it doubles per retry, up
          to 30 seconds.
        write_mode (Optional[Literal["merge", "append-only"]]): Deprecated, use `write_disposition`.

    Returns:
        List[DltResource]: Setup, snapshot and replication resources.
    """
    write_disposition = resolve_write_disposition(write_disposition, write_mode)

    setup_info = source_setup(
        credentials=credentials,
        schema_name=schema_name,
        include_tables=include_tables,
        exclude_tables=exclude_tables,
        reset=reset,
    )
    tables = setup_info["tables"]
    detected_columns = build_column_hints(setup_info["columns_info"])
    table_columns = merge_table_columns(detected_columns, columns)

    resources: List[DltResource] = list(setup_info["setup_resources"])
    if initial_snapshots:
        resources.extend(
            create_snapshot_resources(
                credentials=credentials,
                schema_name=schema_name,
                tables=tables,
                columns_info=setup_info["columns_info"],
                columns=table_columns,
                batch_size=batch_size,
                reset=reset,
                # a new snapshot of a merge table upserts the rows loaded before
                # the table has one write disposition, shared with the replicated changes
                write_disposition=write_disposition,
            )
        )
    resources.append(
        replication_resource(
            credentials=credentials,
            schema_name=schema_name,
            server_id=server_id,
            tables=tables,
            columns=table_columns,
            batch_size=batch_size,
            write_disposition=write_disposition,
            reset=reset,
            max_batches=max_batches,
            retry_policy=RetryPolicy(attempts=retry_attempts, backoff=retry_backoff_seconds),
        )
    )
    return resources
