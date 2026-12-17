"""Snapshot completion state and dlt row metadata."""

import dlt
from dlt.common import logger
from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.normalizers.utils import generate_dlt_ids
from dlt.common.schema.typing import C_DLT_ID, C_DLT_LOAD_ID


def _snapshot_state_key(schema_name: str, table_name: str) -> str:
    return f"snapshots_completed_{schema_name}_{table_name}"


def is_snapshot_done(schema_name: str, table_name: str) -> bool:
    """Check whether the snapshot completed in a previous run."""
    return bool(dlt.current.source_state().get(_snapshot_state_key(schema_name, table_name)))


def mark_snapshot_done(schema_name: str, table_name: str) -> None:
    """Record a completed snapshot."""
    dlt.current.source_state()[_snapshot_state_key(schema_name, table_name)] = True
    logger.info(f"Snapshot of {schema_name}.{table_name} completed.")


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
