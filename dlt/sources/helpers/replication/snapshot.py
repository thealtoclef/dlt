"""Snapshot completion state and dlt row metadata."""

from typing import Any, Dict, Iterable

import dlt
from dlt.common import logger
from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.normalizers.utils import generate_dlt_ids
from dlt.common.schema.typing import C_DLT_ID, C_DLT_LOAD_ID


SNAPSHOTS_COMPLETED = "snapshots_completed"


def _get_legacy_snapshot_state_key(schema_name: str, table_name: str) -> str:
    return f"snapshots_completed_{schema_name}_{table_name}"


def is_snapshot_done(resource_state: Dict[str, Any], table_name: str) -> bool:
    """Check whether the snapshot completed in a previous run."""
    return table_name in resource_state.get(SNAPSHOTS_COMPLETED, ())


def mark_snapshot_done(resource_state: Dict[str, Any], schema_name: str, table_name: str) -> None:
    """Record a completed snapshot."""
    completed = resource_state.setdefault(SNAPSHOTS_COMPLETED, [])
    if table_name not in completed:
        completed.append(table_name)
    logger.info(f"Snapshot of {schema_name}.{table_name} completed.")


def move_legacy_snapshot_markers(
    resource_state: Dict[str, Any], schema_name: str, table_names: Iterable[str], keep: bool
) -> None:
    """Moves completed snapshot markers of `table_names` from the source state into
    `resource_state`. With `keep` set to False they are removed instead.
    """
    source_state = dlt.current.source_state()
    for name in table_names:
        if source_state.pop(_get_legacy_snapshot_state_key(schema_name, name), None) and keep:
            completed = resource_state.setdefault(SNAPSHOTS_COMPLETED, [])
            if name not in completed:
                completed.append(name)


def add_dlt_row_columns(table: pa.Table, load_id: str) -> pa.Table:
    """Append the dlt row and load identifiers required by merge destinations."""
    if C_DLT_LOAD_ID not in table.column_names:
        table = table.append_column(
            pa.field(C_DLT_LOAD_ID, pa.string(), nullable=False),
            pa.repeat(pa.scalar(load_id, type=pa.string()), table.num_rows),
        )
    if C_DLT_ID not in table.column_names:
        table = table.append_column(
            pa.field(C_DLT_ID, pa.string(), nullable=False),
            pa.array(generate_dlt_ids(table.num_rows), type=pa.string()),
        )
    return table
