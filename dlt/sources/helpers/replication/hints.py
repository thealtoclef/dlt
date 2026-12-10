"""Column hint helpers shared by the replication sources."""

import warnings
from typing import Dict, Literal, Mapping, Optional

from dlt.common.schema.typing import TColumnSchema, TTableSchemaColumns
from dlt.common.schema.utils import merge_column

C_DLT_LSN = "_dlt_lsn"
"""Position of the change in the source log. Orders changes of the same record."""
C_DLT_DELETED_TS = "_dlt_deleted_ts"
"""Commit time of a delete. A non-null value deletes the record on `merge`."""

TWriteDispositionArg = Literal["merge", "append"]


def resolve_write_disposition(
    write_disposition: Optional[str], write_mode: Optional[str] = None
) -> TWriteDispositionArg:
    """Returns the write disposition, translating the deprecated `write_mode` argument."""
    if write_mode is not None:
        warnings.warn(
            "`write_mode` is deprecated, use `write_disposition` ('merge' or 'append').",
            DeprecationWarning,
            stacklevel=3,
        )
        write_disposition = "append" if write_mode == "append-only" else write_mode
    write_disposition = write_disposition or "merge"
    if write_disposition not in ("merge", "append"):
        raise ValueError(
            f"write_disposition must be 'merge' or 'append', got {write_disposition!r}"
        )
    return write_disposition  # type: ignore[return-value]


def replication_columns() -> TTableSchemaColumns:
    """Hints for the columns that every replicated row carries."""
    return {
        C_DLT_LSN: {
            "name": C_DLT_LSN,
            "data_type": "bigint",
            "nullable": True,
            "dedup_sort": "desc",
        },
        C_DLT_DELETED_TS: {
            "name": C_DLT_DELETED_TS,
            "data_type": "timestamp",
            "nullable": True,
            "hard_delete": True,
        },
    }


def merge_table_columns(
    *table_columns: Optional[Mapping[str, TTableSchemaColumns]],
) -> Dict[str, TTableSchemaColumns]:
    """Merges per-table column hints. Later arguments take precedence, column by column."""
    merged: Dict[str, TTableSchemaColumns] = {}
    for tables in table_columns:
        for table_name, columns in (tables or {}).items():
            target = merged.setdefault(table_name, {})
            for column_name, hints in columns.items():
                base: TColumnSchema = dict(target.get(column_name, {"name": column_name}))  # type: ignore[assignment]
                target[column_name] = merge_column(base, dict(hints))  # type: ignore[arg-type]
    return merged
