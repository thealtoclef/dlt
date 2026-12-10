"""Building blocks shared by the database replication sources (`mysql_replication`,
`pg_replication`, `spanner_replication`).

Only destination-agnostic logic lives here. Destination layout (partitioning, clustering,
insert APIs) and organisation specific metadata columns belong to the caller.
"""

from .exceptions import DataLossError
from .hints import (
    C_DLT_DELETED_TS,
    C_DLT_LSN,
    TWriteDispositionArg,
    merge_table_columns,
    replication_columns,
    resolve_write_disposition,
)
from .resnapshot import (
    clear_resnapshot,
    pending_resnapshots,
    request_resnapshot,
    resnapshot_items,
)
from .retry import DEFAULT_RETRY_POLICY, RetryPolicy, call_with_retry
from .snapshot import (
    TArrowReader,
    add_dlt_row_columns,
    clear_snapshot_state,
    is_snapshot_done,
    mark_snapshot_done,
    read_connectorx_arrow,
    snapshot_state_key,
    snapshot_table_resource,
)
from .tables import filter_tables

__all__ = [
    "clear_resnapshot",
    "pending_resnapshots",
    "request_resnapshot",
    "resnapshot_items",
    "C_DLT_DELETED_TS",
    "C_DLT_LSN",
    "DataLossError",
    "TArrowReader",
    "add_dlt_row_columns",
    "TWriteDispositionArg",
    "clear_snapshot_state",
    "filter_tables",
    "is_snapshot_done",
    "mark_snapshot_done",
    "merge_table_columns",
    "read_connectorx_arrow",
    "replication_columns",
    "DEFAULT_RETRY_POLICY",
    "RetryPolicy",
    "call_with_retry",
    "resolve_write_disposition",
    "snapshot_state_key",
    "snapshot_table_resource",
]
