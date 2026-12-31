from dataclasses import dataclass
from contextlib import AbstractContextManager
from typing import (
    Any,
    Callable,
    Dict,
    Generator,
    Iterator,
    List,
    Optional,
    Protocol,
    Set,
    Tuple,
    cast,
)

import dlt
from dlt.common import logger
from dlt.common.exceptions import MissingDependencyException
from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.pipeline import SupportsPipeline
from dlt.common.schema.typing import (
    TColumnSchema,
    TTableSchema,
    TTableSchemaColumns,
    TWriteDisposition,
)
from dlt.common.schema.utils import (
    dlt_id_column,
    dlt_load_id_column,
    get_columns_names_with_prop,
)
from dlt.common.storages.load_package import load_package_state
from dlt.extract import DltResource
from dlt.extract.items import DataItemWithMeta
from dlt.sources.helpers.replication.exceptions import DataLossError
from dlt.sources.helpers.replication.hints import (
    C_DLT_DELETED_TS,
    C_DLT_LSN,
    TWriteDispositionArg,
    replication_columns,
)
from dlt.sources.helpers.replication.resnapshot import (
    clear_resnapshot,
    pending_resnapshots,
    request_resnapshot,
)
from dlt.sources.helpers.replication.snapshot import (
    C_DLT_ID,
    C_DLT_LOAD_ID,
    add_dlt_row_columns,
    SNAPSHOTS_COMPLETED,
    is_snapshot_done,
    mark_snapshot_done,
    move_legacy_snapshot_markers,
)

_TABLE = Tuple[str, str]
CDC_RESOURCE_NAME = "cdc"
SNAPSHOT_PENDING = "cdcx_snapshot_pending"
# dlt's integer types are signed; decimal is the only exact type for the full uint64 domain.
_UNSIGNED_TYPES = {
    pa.uint8(): pa.int16(),
    pa.uint16(): pa.int32(),
    pa.uint32(): pa.int64(),
    pa.uint64(): pa.decimal128(20, 0),
}


class ChangeStream(Protocol):
    @property
    def position(self) -> Optional[str]: ...

    def __iter__(self) -> Iterator[Tuple[_TABLE, pa.RecordBatch, str]]: ...


@dataclass(frozen=True)
class NativeReplication:
    current_position: Callable[[str], str]
    initial_position: Callable[[List[_TABLE]], str]
    plan_snapshot: Callable[[_TABLE, str], List[Any]]
    """Splits a table snapshot into chunks that can be stored as JSON."""
    snapshot_chunk: Callable[[Any, str], Iterator[pa.RecordBatch]]
    changes: Callable[[List[_TABLE], str, str, Optional[str]], ChangeStream]
    legacy_position: Callable[[Dict[str, Any]], Optional[str]]


def missing_cdcx(source: str) -> MissingDependencyException:
    return MissingDependencyException(source, ["cdcx"], "cdcx requires Python 3.11 or newer.")


def replication_resource(
    native_factory: Callable[[str, Optional[str]], NativeReplication],
    schema_name: str,
    select_tables: Callable[[str, Set[str]], List[str]],
    columns: Dict[str, TTableSchemaColumns],
    initial_snapshots: bool,
    write_disposition: TWriteDispositionArg,
    reset: bool,
    connection_scope: Callable[[], AbstractContextManager[str]],
    snapshot_connection_scope: Optional[Callable[[], AbstractContextManager[str]]] = None,
    max_snapshot_chunks_per_run: Optional[int] = None,
) -> DltResource:
    """Load Arrow streams and retain only positions safe to resume after extraction.

    With `max_snapshot_chunks_per_run`, initial snapshots are split across runs. Each run keeps
    the remaining chunks in the resource state and changes are read once all snapshots complete.
    """
    if max_snapshot_chunks_per_run is not None and max_snapshot_chunks_per_run < 1:
        raise ValueError("max_snapshot_chunks_per_run must be at least 1")

    ignored_identity: Set[str] = set()

    def get_loaded_table(name: str) -> Optional[TTableSchema]:
        schema = dlt.current.source_schema()
        return schema.tables.get(schema.naming.normalize_table_identifier(name))

    def with_table(
        item: Any, name: str, identity: Optional[List[str]] = None, replace: bool = False
    ) -> DataItemWithMeta:
        disposition: TWriteDisposition
        if replace:
            disposition = "replace"
        elif identity:
            disposition = write_disposition
        else:
            # there is no key to merge by
            disposition = "append"
        user_columns = columns.get(name, {})
        if not identity:
            # a primary key hint would make the table look keyed in the schema
            user_columns = {
                column_name: cast(
                    TColumnSchema, {k: v for k, v in column.items() if k != "primary_key"}
                )
                for column_name, column in user_columns.items()
            }
        hints = dlt.mark.make_hints(
            table_name=name,
            write_disposition=disposition,
            primary_key=identity,
            columns={
                **user_columns,
                **replication_columns(),
                C_DLT_ID: dlt_id_column(),
                C_DLT_LOAD_ID: dlt_load_id_column(),
            },
        )
        return dlt.mark.with_hints(item, hints, create_table_variant=True)

    def with_batch(
        batch: pa.RecordBatch, name: str, load_id: str, replace: bool = False
    ) -> DataItemWithMeta:
        identity = [
            field.name
            for field in batch.schema
            if field.metadata and field.metadata.get(b"cdcx.identity") == b"true"
        ]
        table = get_loaded_table(name)
        if table is None:
            keyed = bool(identity)
            if not keyed:
                logger.warning(
                    f"{schema_name}.{name} has no row identity: its rows and changes are appended"
                )
        else:
            # a loaded table keeps its row identity until it is dropped from the schema
            keyed = bool(get_columns_names_with_prop(table, "primary_key"))
            if not keyed and identity and write_disposition == "merge":
                if name not in ignored_identity:
                    ignored_identity.add(name)
                    logger.warning(
                        f"{schema_name}.{name} was loaded without a row identity and is still"
                        ' appended. Load it again with `refresh="drop_sources"` to merge it.'
                    )
        if keyed and not identity:
            raise DataLossError(
                f"cdcx did not supply a row identity for {schema_name}.{name}, which is loaded"
                " by its row identity. Restore the identity, or load the table again with"
                ' `refresh="drop_sources"` or exclude it.'
            )
        return with_table(_load_batch(batch, load_id), name, identity if keyed else None, replace)

    def snapshot(
        native: NativeReplication, name: str, position: str, load_id: str, replace: bool = False
    ) -> Iterator[DataItemWithMeta]:
        empty = True
        for chunk in native.plan_snapshot((schema_name, name), position):
            for batch in native.snapshot_chunk(chunk, position):
                empty = False
                yield with_batch(batch, name, load_id, replace)
        # a table that is not loaded yet has nothing to replace and no row identity to keep
        if empty and replace and get_loaded_table(name) is not None:
            yield with_table(dlt.mark.materialize_table_schema(), name, replace=True)

    def snapshot_in_chunks(
        native: NativeReplication,
        name: str,
        position: str,
        load_id: str,
        max_chunks: Optional[int],
    ) -> Generator[DataItemWithMeta, None, int]:
        """Yields up to `max_chunks` pending chunks of the table snapshot.

        Returns the number of chunks taken. The pending chunks are kept in the resource state.
        """
        state = dlt.current.resource_state()
        pending_chunks = state.setdefault("snapshot_chunks", {})
        if name not in pending_chunks:
            pending_chunks[name] = native.plan_snapshot((schema_name, name), position)
        chunks = pending_chunks[name]
        taken = 0
        while chunks and (max_chunks is None or taken < max_chunks):
            for batch in native.snapshot_chunk(chunks[0], position):
                yield with_batch(batch, name, load_id)
            # the chunk rows and the shorter list are committed together with the load package
            chunks.pop(0)
            taken += 1
        if not chunks:
            del pending_chunks[name]
            if not pending_chunks:
                del state["snapshot_chunks"]
        return taken

    def _batches(connection: str, snapshot_connection: Optional[str]) -> Iterator[DataItemWithMeta]:
        native = native_factory(connection, snapshot_connection)
        state = dlt.current.resource_state()
        enrolled = state.get("tables")
        ignored_identity.clear()
        known = set(enrolled or ())
        table_names = select_tables(connection, known)
        tables = [(schema_name, name) for name in table_names]
        stored = None if reset else state.get("position") or native.legacy_position(state)
        start = native.initial_position(tables) if stored is None else stored
        load_id = load_package_state()["load_id"]
        # a run without a stored position starts over, also after a refresh that kept source state
        move_legacy_snapshot_markers(state, schema_name, table_names, keep=stored is not None)
        replace = set(pending_resnapshots(state)).intersection(table_names)
        if reset:
            for name in replace:
                clear_resnapshot(state, name)
            replace.clear()
            state.pop("snapshot_chunks", None)
            state.pop(SNAPSHOTS_COMPLETED, None)
        chunks_left = max_snapshot_chunks_per_run
        new = set()
        if initial_snapshots:
            for name in table_names:
                if name in replace or is_snapshot_done(state, name):
                    continue
                if stored is not None and enrolled is not None and name not in known:
                    new.add(name)
                else:
                    completed = False
                    if chunks_left != 0:
                        taken = yield from snapshot_in_chunks(
                            native, name, start, load_id, chunks_left
                        )
                        if chunks_left is not None:
                            chunks_left -= taken
                        completed = name not in state.get("snapshot_chunks", {})
                    if not completed:
                        # changes from `start` also cover the chunks taken in earlier runs
                        state["position"] = start
                        state[SNAPSHOT_PENDING] = True
                        logger.info(
                            f"Snapshot of {schema_name}.{name} continues in the next run:"
                            f" {max_snapshot_chunks_per_run} chunks were taken in this run."
                        )
                        return
                    mark_snapshot_done(state, schema_name, name)

        state.pop(SNAPSHOT_PENDING, None)
        # A new table's snapshot substitutes for its old log window. Reading that
        # window could include changes to a different table that used its name.
        if new:
            tables = [table for table in tables if table[1] not in new]
        stop = native.current_position(start)
        position = stop
        state["tables"] = [name for _, name in tables]
        if tables:
            stream = native.changes(tables, start, stop, stored)
            skip = set(replace)
            try:
                for (_, name), batch, position in stream:
                    if name not in skip:
                        if _contains(batch["_cdc_op"], "truncate"):
                            request_resnapshot(state, name, "TRUNCATE")
                            skip.add(name)
                        else:
                            missing = pa.compute.greater(
                                pa.compute.list_value_length(batch["_cdc_unavailable"]), 0
                            )
                            # Key-only tombstones can delete rows without the missing payload.
                            if pa.compute.any(
                                pa.compute.and_(
                                    missing, pa.compute.not_equal(batch["_cdc_op"], "delete")
                                )
                            ).as_py():
                                raise DataLossError(
                                    f"Change batch for {schema_name}.{name} at {position} has"
                                    " unavailable values on a non-delete row. Use a replica"
                                    " identity that supplies the old values before resuming or"
                                    " take a new snapshot."
                                )
                            yield with_batch(batch, name, load_id)
                position = stream.position
            finally:
                # A traceback can retain this frame, but must not keep the replication connection.
                del stream
            if position is None:
                raise RuntimeError("cdcx ended without a resume position")
        state["position"] = position
        if position != stop:
            # An undecided transaction can keep the resume point before the snapshot boundary.
            return
        for name in sorted(new):
            yield from snapshot(native, name, stop, load_id)
            mark_snapshot_done(state, schema_name, name)
        state["tables"] = table_names
        for name in sorted(replace):
            yield from snapshot(native, name, stop, load_id, replace=True)
            clear_resnapshot(state, name)

    def batches() -> Iterator[DataItemWithMeta]:
        with connection_scope() as connection:
            if snapshot_connection_scope is None:
                yield from _batches(connection, None)
            else:
                with snapshot_connection_scope() as snapshot_connection:
                    yield from _batches(connection, snapshot_connection)

    return dlt.resource(batches, name=CDC_RESOURCE_NAME)


def is_initial_snapshot_pending(pipeline: SupportsPipeline) -> bool:
    """Tells if the last run of a replication pipeline left initial snapshots for the next run.

    Use it to run the pipeline in a loop until the snapshots split with
    `max_snapshot_chunks_per_run` complete. Renamed replication resources are also checked.
    """
    for source_state in pipeline.state.get("sources", {}).values():
        for resource_state in source_state.get("resources", {}).values():
            if resource_state.get(SNAPSHOT_PENDING):
                return True
    return False


def _contains(values: pa.Array, value: str) -> bool:
    return bool(pa.compute.any(pa.compute.equal(values, value)).as_py())


def _load_batch(batch: pa.RecordBatch, load_id: str) -> pa.Table:
    deleted_at = pa.compute.if_else(
        pa.compute.equal(batch["_cdc_op"], "delete"), batch["_cdc_commit_ts"], None
    ).cast(pa.timestamp("us", tz="UTC"))
    lsn = batch["_cdc_position"].cast(pa.int64())
    table = pa.Table.from_batches([batch]).drop_columns(
        ["_cdc_op", "_cdc_commit_ts", "_cdc_position", "_cdc_unavailable"]
    )
    for index, field in enumerate(table.schema):
        if (target := _UNSIGNED_TYPES.get(field.type)) is not None:
            table = table.set_column(
                index, field.with_type(target), table.column(index).cast(target)
            )
    return add_dlt_row_columns(
        table.append_column(C_DLT_LSN, lsn).append_column(C_DLT_DELETED_TS, deleted_at), load_id
    )
