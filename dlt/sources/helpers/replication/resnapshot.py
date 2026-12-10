"""Snapshots of single tables taken again while the replication runs.

Some changes cannot be replicated row by row: a TRUNCATE, or (MySQL) rows whose column layout
is unknown after a schema change. The replication marks the table in its resource state and
skips its later changes in the run. The next run skips the changes of the table in its window,
reads the table again after the window and loads it with `replace`. Changes committed while the table
is read are replayed by the run after, which merge tables absorb (at-least-once).

The replication must not load rows of the table in the same package as the `replace`: dlt keeps
one write disposition per table and would replace the table with all rows of the package.
"""

from typing import Any, Callable, Dict, Iterator, Optional, Sequence

import dlt
from dlt.common import logger
from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.common.schema.utils import dlt_id_column, dlt_load_id_column
from dlt.common.storages.load_package import load_package_state
from dlt.extract.items import DataItemWithMeta

from .hints import replication_columns
from .snapshot import C_DLT_ID, C_DLT_LOAD_ID, add_dlt_row_columns, add_snapshot_lsn

RESNAPSHOT_STATE_KEY = "resnapshot_tables"

TTableReader = Callable[[str], Iterator[pa.Table]]
"""Reads the current rows of a table as Arrow tables."""


def request_resnapshot(resource_state: Dict[str, Any], table_name: str, reason: str) -> None:
    """Marks `table_name` for a new snapshot in the next run."""
    pending = resource_state.setdefault(RESNAPSHOT_STATE_KEY, {})
    if table_name not in pending:
        logger.warning(f"Table {table_name} is snapshotted again in the next run: {reason}")
    pending[table_name] = reason


def pending_resnapshots(resource_state: Dict[str, Any]) -> Dict[str, str]:
    return dict(resource_state.get(RESNAPSHOT_STATE_KEY) or {})


def clear_resnapshot(resource_state: Dict[str, Any], table_name: str) -> None:
    pending = resource_state.get(RESNAPSHOT_STATE_KEY) or {}
    pending.pop(table_name, None)
    if not pending:
        resource_state.pop(RESNAPSHOT_STATE_KEY, None)


def resnapshot_items(
    table_name: str,
    read: TTableReader,
    columns: Optional[TTableSchemaColumns],
    primary_key: Optional[Sequence[str]],
) -> Iterator[DataItemWithMeta]:
    """Reads `table_name` and yields its rows with `replace`, also when it is empty."""
    load_id = load_package_state()["load_id"]
    hints = dlt.mark.make_hints(
        table_name=table_name,
        write_disposition="replace",
        columns={
            **(columns or {}),
            **replication_columns(),
            C_DLT_LOAD_ID: dlt_load_id_column(),
            C_DLT_ID: dlt_id_column(),
        },
        primary_key=list(primary_key) if primary_key else None,
    )
    n_rows = 0
    for table in read(table_name):
        table = add_snapshot_lsn(add_dlt_row_columns(table, load_id))
        n_rows += table.num_rows
        yield dlt.mark.with_hints(table, hints)
    if n_rows == 0:
        # an empty Arrow table still replaces (empties) the destination table; the column
        # types come from the hints
        empty = pa.table({name: pa.array([], pa.string()) for name in (columns or {})})
        yield dlt.mark.with_hints(add_snapshot_lsn(add_dlt_row_columns(empty, load_id)), hints)
    logger.info(f"Snapshotted {table_name} again: {n_rows} rows")
