from typing import Dict, List, Optional, Union

import dlt
from dlt.common.configuration.specs import GcpServiceAccountCredentials
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract import DltResource

from dlt.sources.helpers.replication import (
    TWriteDispositionArg,
    merge_table_columns,
    resolve_write_disposition,
)
from .exceptions import DataLossError, NullKeyError
from .helpers import (
    DEFAULT_SNAPSHOT_CHUNK_SIZE,
    ReplicationPosition,
    build_column_hints,
    create_snapshot_resources,
    get_database,
    replication_resource,
    source_setup,
)

__all__ = ["DataLossError", "NullKeyError", "spanner_replication"]


@dlt.source
def spanner_replication(
    credentials: GcpServiceAccountCredentials = dlt.secrets.value,
    instance_id: str = dlt.config.value,
    database_id: str = dlt.config.value,
    change_stream_name: str = dlt.config.value,
    project_id: Optional[str] = None,
    schema_name: str = "",
    include_tables: Optional[Union[str, List[str]]] = None,
    exclude_tables: Optional[Union[str, List[str]]] = None,
    columns: Optional[Dict[str, TTableSchemaColumns]] = None,
    reset: bool = False,
    initial_snapshots: bool = True,
    batch_size: int = 1000,
    write_disposition: TWriteDispositionArg = "merge",
    snapshot_data_boost: bool = False,
    snapshot_chunk_size: int = DEFAULT_SNAPSHOT_CHUNK_SIZE,
    max_concurrent_partitions: int = 8,
    heartbeat_milliseconds: int = 10_000,
    max_window: Optional[str] = None,
    retry_attempts: int = 3,
    retry_backoff_seconds: float = 1.0,
    max_missed_heartbeats: int = 30,
    exclude_system_transactions: bool = False,
    exclude_transaction_tags: Optional[List[str]] = None,
) -> List[DltResource]:
    """Google Cloud Spanner replication source with initial snapshots and change streams.

    Combines initial table snapshots (read with ConnectorX) with a change stream. Each run
    replicates the changes committed since the previous run up to the time the run starts. The
    position is kept in the dlt pipeline state. Snapshots read at the replication position, so
    snapshot and changes neither overlap nor leave a gap.

    Supports GoogleSQL databases. ConnectorX must be built with the Spanner source
    (thealtoclef/connector-x).

    Args:
        credentials (GcpServiceAccountCredentials): Google Cloud credentials. Without a service
          account, Application Default Credentials are used. `SPANNER_EMULATOR_HOST` selects
          the emulator.
        instance_id (str): Spanner instance ID.
        database_id (str): Spanner database ID.
        change_stream_name (str): Existing change stream to read. It must watch all columns of
          the tables and record full rows (`NEW_ROW` or `NEW_ROW_AND_OLD_VALUES`). Also names
          the replication resource and its state.
        project_id (Optional[str]): Google Cloud project, defaults to the credentials project.
        schema_name (str): Named schema of the tables. Empty (default) for the default schema.
        include_tables (Optional[Union[str, List[str]]]): Glob patterns for tables to include.
          If not provided, all tables in the schema are included.
        exclude_tables (Optional[Union[str, List[str]]]): Glob patterns for tables to exclude.
          These patterns are applied after include_tables.
        columns (Optional[Dict[str, TTableSchemaColumns]]): Maps table name(s) to column
          hints. They override the detected hints on snapshot and replication tables.
        reset (bool): Ignores the saved replication position and snapshot flags. The run
          starts replicating from now and takes new snapshots, which `merge` tables upsert.
          Rows deleted in between stay; to rebuild the tables run the pipeline with
          `refresh="drop_sources"` instead.
        initial_snapshots (bool): Whether to load the existing rows of each table with
          ConnectorX before replicating changes.
        batch_size (int): Number of rows per snapshot batch, and number of changed rows after
          which replicated items are yielded.
        write_disposition (TWriteDispositionArg): How changes are written.
            - "merge": Default. Tables are replicas of the source tables.
            - "append": Tables hold every change event (insert, update, delete).
        snapshot_data_boost (bool): Read snapshots with Data Boost.
        snapshot_chunk_size (int): Rows per snapshot chunk. A snapshot reads a table in chunks
          by primary key, each chunk its own short read, so a large table never outlives the
          version retention period of the database.
        max_concurrent_partitions (int): Number of change stream partitions read at once.
        heartbeat_milliseconds (int): Heartbeat interval of the change stream queries.
        max_window (Optional[str]): Longest time span one run replicates, like "6h". A run
          that is further behind stops there and the next run continues, so a failed run
          repeats at most this much. None (default) replicates up to the start of the run.
        retry_attempts (int): Retries of a partition query after a transient error or a stall.
          A retry continues from the last record the query returned.
        retry_backoff_seconds (float): Delay before the first retry; it doubles per retry, up
          to 30 seconds.
        max_missed_heartbeats (int): A partition query that returns nothing for this many
          heartbeat intervals counts as stalled and is retried. 0 disables the check.
        exclude_system_transactions (bool): Skip changes made by system transactions, like
          TTL deletes. Default False keeps the tables replicas.
        exclude_transaction_tags (Optional[List[str]]): Skip transactions whose tag matches
          one of these glob patterns.

    Returns:
        List[DltResource]: Snapshot and replication resources.
    """
    write_disposition = resolve_write_disposition(write_disposition)
    database = get_database(credentials, instance_id, database_id, project_id)
    setup_info = source_setup(
        database=database,
        schema_name=schema_name,
        change_stream_name=change_stream_name,
        include_tables=include_tables,
        exclude_tables=exclude_tables,
    )
    tables = setup_info["tables"]
    detected_columns = build_column_hints(setup_info["columns_info"])
    table_columns = merge_table_columns(detected_columns, columns)
    position = ReplicationPosition(database, change_stream_name, schema_name, reset=reset)

    resources: List[DltResource] = []
    if initial_snapshots:
        resources.extend(
            create_snapshot_resources(
                credentials=credentials,
                project_id=project_id or credentials.project_id,
                instance_id=instance_id,
                database_id=database_id,
                schema_name=schema_name,
                change_stream_name=change_stream_name,
                tables=tables,
                position=position,
                primary_keys=setup_info["primary_keys"],
                columns=table_columns,
                batch_size=batch_size,
                data_boost=snapshot_data_boost,
                chunk_size=snapshot_chunk_size,
                # a new snapshot of a merge table upserts the rows loaded before
                # the table has one write disposition, shared with the replicated changes
                write_disposition=write_disposition,
            )
        )
    resources.append(
        replication_resource(
            credentials=credentials,
            instance_id=instance_id,
            database_id=database_id,
            change_stream_name=change_stream_name,
            schema_name=schema_name,
            tables=tables,
            position=position,
            project_id=project_id,
            columns=table_columns,
            batch_size=batch_size,
            write_disposition=write_disposition,
            heartbeat_milliseconds=heartbeat_milliseconds,
            max_concurrent_partitions=max_concurrent_partitions,
            max_window=max_window,
            retry_attempts=retry_attempts,
            retry_backoff_seconds=retry_backoff_seconds,
            max_missed_heartbeats=max_missed_heartbeats,
            exclude_system_transactions=exclude_system_transactions,
            exclude_transaction_tags=exclude_transaction_tags,
        )
    )
    return resources
