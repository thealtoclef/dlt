"""Initial snapshot helpers shared by the replication sources.

Snapshots are read with ConnectorX as Arrow record batches. Type workarounds for ConnectorX
belong in the SQL query each source builds, not in post-processing here.
"""

from typing import Any, Callable, Iterator, Optional, Union

import dlt
from dlt.common import logger
from dlt.common.libs.pyarrow import cast_connectorx_temporal_columns
from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.normalizers.utils import generate_dlt_ids
from dlt.common.schema.typing import (
    C_DLT_ID,
    C_DLT_LOAD_ID,
    TColumnNames,
    TTableSchemaColumns,
    TWriteDisposition,
)
from dlt.common.schema.utils import dlt_id_column, dlt_load_id_column
from dlt.common.storages.load_package import load_package_state
from dlt.extract import DltResource

from .hints import C_DLT_LSN, replication_columns

_SNAPSHOT_STATE_PREFIX = "snapshots_completed_"

TArrowReader = Callable[[str, str, int], Iterator[pa.Table]]
"""Reads `(conn, query, batch_size)` as Arrow tables. `read_connectorx_arrow` by default."""


def snapshot_state_key(schema_name: str, table_name: str) -> str:
    return f"{_SNAPSHOT_STATE_PREFIX}{schema_name}_{table_name}"


def is_snapshot_done(schema_name: str, table_name: str) -> bool:
    """Returns True if the snapshot of the table completed in a previous run."""
    done = bool(dlt.current.source_state().get(snapshot_state_key(schema_name, table_name)))
    if done:
        logger.info(f"Snapshot of {schema_name}.{table_name} already completed. Skipping.")
    return done


def mark_snapshot_done(schema_name: str, table_name: str) -> None:
    dlt.current.source_state()[snapshot_state_key(schema_name, table_name)] = True
    logger.info(f"Snapshot of {schema_name}.{table_name} completed.")


def clear_snapshot_state(schema_name: str) -> int:
    """Removes the snapshot completion flags of all tables in `schema_name`. Returns the count."""
    source_state = dlt.current.source_state()
    prefix = snapshot_state_key(schema_name, "")
    keys = [key for key in source_state if key.startswith(prefix)]
    for key in keys:
        del source_state[key]
    if keys:
        logger.info(f"Cleared {len(keys)} snapshot flags of schema {schema_name}.")
    return len(keys)


def read_connectorx_arrow(conn: str, query: str, batch_size: int) -> Iterator[pa.Table]:
    """Streams query results with ConnectorX as Arrow tables of up to `batch_size` rows.

    Temporal columns are normalized to the microsecond precision that destinations expect, the
    same way as the `sql_database` ConnectorX backend does.
    """
    logger.info(f"Executing snapshot query on ConnectorX: {query}")
    import connectorx as cx

    reader = cx.read_sql(
        conn,
        query,
        protocol="binary",
        return_type="arrow_stream",
        batch_size=batch_size,
    )
    for record_batch in reader:
        if record_batch.num_rows == 0:
            continue
        table = pa.Table.from_batches((record_batch,), schema=record_batch.schema)
        yield cast_connectorx_temporal_columns(table)


def add_dlt_row_columns(table: pa.Table, load_id: str) -> pa.Table:
    """Appends `_dlt_load_id` and a fresh `_dlt_id` to every row of `table`.

    Replicated rows are Python dicts and always get both columns from the normalizer. Arrow
    tables get them only if `normalize.parquet_normalizer.add_dlt_id/add_dlt_load_id` are
    enabled for the whole pipeline. Without them the snapshot creates the table without the
    columns, and the first replicated batch fails to add NOT NULL / UNIQUE columns to it.
    Existing `_dlt_id` values are kept by the Arrow normalizer and `_dlt_load_id` is replaced by
    the extractor if `add_dlt_load_id` is enabled, so both settings remain safe to use.
    """
    n_rows = table.num_rows
    for name, values in (
        (C_DLT_LOAD_ID, pa.array([load_id] * n_rows, pa.string())),
        (C_DLT_ID, pa.array(generate_dlt_ids(n_rows), pa.string())),
    ):
        if name in table.column_names:
            continue
        table = table.append_column(pa.field(name, pa.string(), nullable=False), values)
    return table


SNAPSHOT_LSN = 0
"""`_dlt_lsn` of snapshot rows: older than every replicated change.

Merge deduplicates the rows of a key by `_dlt_lsn` descending. A NULL would sort first on
destinations that put NULLs first in descending order (Postgres, Snowflake, Redshift) and let a
snapshot row win over a newer change loaded in the same package.
"""


def add_snapshot_lsn(table: pa.Table) -> pa.Table:
    if C_DLT_LSN in table.column_names:
        return table
    return table.append_column(
        pa.field(C_DLT_LSN, pa.int64()), pa.array([SNAPSHOT_LSN] * table.num_rows, pa.int64())
    )


def snapshot_table_resource(
    conn: Union[str, Callable[[], str]],
    schema_name: str,
    table_name: str,
    query: Union[str, Callable[[], str]],
    columns: Optional[TTableSchemaColumns],
    primary_key: Optional[TColumnNames],
    write_disposition: TWriteDisposition = "append",
    batch_size: int = 1000,
    reader: Optional[TArrowReader] = None,
    reset: bool = False,
) -> DltResource:
    """Returns a state-aware resource that snapshots a table with ConnectorX.

    `write_disposition` must be the one of the replication resource: dlt keeps one write
    disposition per table, taken from the resource extracted last, so a snapshot that appends
    in the same package as replicated changes turns a merge table into an append table.

    Loads all rows that existed before replication started and skips tables whose snapshot
    completed in a previous run. Rows carry `_dlt_id` and `_dlt_load_id` like replicated rows,
    so the snapshot and the replication can load into the same table. `reader` replaces
    `read_connectorx_arrow`, for example to read with source specific settings. `reset` takes
    the snapshot again although it completed in an earlier run. `conn` and `query` may be
    callables, evaluated when the snapshot runs, for values that depend on the pipeline state.
    """

    def read_snapshot() -> Iterator[Any]:
        if not reset and is_snapshot_done(schema_name, table_name):
            return
        load_id = load_package_state()["load_id"]
        read = reader or read_connectorx_arrow
        for table in read(
            conn() if callable(conn) else conn,
            query() if callable(query) else query,
            batch_size,
        ):
            yield add_snapshot_lsn(add_dlt_row_columns(table, load_id))
        mark_snapshot_done(schema_name, table_name)

    return dlt.resource(
        read_snapshot,
        name=f"{schema_name}_{table_name}",
        table_name=table_name,
        write_disposition=write_disposition,
        columns={
            **(columns or {}),
            # the same dedup and delete hints as replicated rows: the snapshot and the
            # replication may load into the table in the same package
            **replication_columns(),
            C_DLT_LOAD_ID: dlt_load_id_column(),
            C_DLT_ID: dlt_id_column(),
        },
        primary_key=primary_key,
    )
