from typing import List, Dict, Optional, Set, Any, Tuple

from dlt.common import logger
from dlt.common.data_types.type_helpers import json_to_str
from dlt.common.data_writers.writers import ArrowToObjectAdapter
from dlt.common.json import json
from dlt.common.metrics import DataWriterMetrics
from dlt.common.normalizers.json.relational import DataItemNormalizer as RelationalNormalizer
from dlt.common.normalizers.utils import generate_dlt_ids
from dlt.common.schema.typing import C_DLT_ID
from dlt.common.schema.utils import dlt_id_column, normalize_table_identifiers
from dlt.common.schema import TSchemaUpdate, Schema
from dlt.common.storages.load_storage import LoadStorage
from dlt.common.storages import NormalizeStorage
from dlt.common.storages.data_item_storage import DataItemStorage
from dlt.common.storages.load_package import ParsedLoadJobFileName

from dlt.common.runtime.collector import Collector, NULL_COLLECTOR
from dlt.normalize.configuration import NormalizeConfiguration
from dlt.normalize.exceptions import TimestampOutOfRangeException
from dlt.normalize.items_normalizers.base import ItemsNormalizer
from dlt.normalize.items_normalizers.jsonl import JsonLItemsNormalizer


class ArrowItemsNormalizer(ItemsNormalizer):
    REWRITE_ROW_GROUPS = 1

    def __init__(
        self,
        item_storage: DataItemStorage,
        load_storage: LoadStorage,
        normalize_storage: NormalizeStorage,
        schema: Schema,
        load_id: str,
        config: NormalizeConfiguration,
        report_progress: bool = False,
        collector: Collector = NULL_COLLECTOR,
    ) -> None:
        super().__init__(
            item_storage,
            load_storage,
            normalize_storage,
            schema,
            load_id,
            config,
            report_progress=report_progress,
            collector=collector,
        )
        self._null_only_columns: Dict[str, Set[str]] = {}
        self._json_coercer: Optional[JsonLItemsNormalizer] = None

    @property
    def null_only_columns(self) -> Dict[str, Set[str]]:
        if self._json_coercer:
            for table_name, columns in self._json_coercer.null_only_columns.items():
                self._null_only_columns.setdefault(table_name, set()).update(columns)
        return self._null_only_columns

    def _get_json_flatten_columns(self, root_table_name: str, arrow_names: List[str]) -> List[str]:
        """Returns the columns of the Arrow table with an `x-json-flatten` hint.

        `x-json-keep-original` alone does not change JSON strings, so it needs no rewrite.
        """
        data_normalizer = self.schema.data_item_normalizer
        if not isinstance(data_normalizer, RelationalNormalizer):
            return []
        expansion_columns = data_normalizer._get_json_expansion_columns(root_table_name)
        return [
            name
            for name in arrow_names
            if name in expansion_columns and expansion_columns[name].flatten_spec
        ]

    def _flatten_json_columns(
        self,
        batch: Any,
        root_table_name: str,
        json_columns: List[str],
        schema_update: TSchemaUpdate,
    ) -> Any:
        """Expands JSON columns of `batch` into flattened columns, like for Python objects.

        Each row of the JSON columns goes through the same expansion and flattening as a Python
        object row, and the flattened values through the same type inference, coercion and
        schema contract. Both paths therefore create the same columns, types and variants.

        Arrow items cannot create nested tables: lists inside the expanded JSON are stored as
        `json` columns, as if `max_table_nesting` was reached. Python object rows that arrive
        later keep the lists in those columns too, because the columns exist with `json` type.

        Expanded rows of a JSON column are set to null unless `x-json-keep-original` is set.
        Rows whose value is null, not valid JSON, or not a JSON object keep their value.
        """
        from dlt.common.libs.pyarrow import pyarrow as pa
        from dlt.common.libs.pyarrow import get_py_arrow_datatype
        import pyarrow.compute as pc

        data_normalizer: RelationalNormalizer = self.schema.data_item_normalizer  # type: ignore[assignment]
        if self._json_coercer is None:
            # provides the filters, type inference, coercion and schema contract of Python
            # objects, it does not write any items
            self._json_coercer = JsonLItemsNormalizer(
                self.item_storage,
                self.load_storage,
                self.normalize_storage,
                self.schema,
                self.load_id,
                self.config,
            )
        coercer = self._json_coercer
        shorten_fragments = self.schema.naming.shorten_fragments
        max_nesting = data_normalizer._get_table_nesting_level(
            root_table_name, data_normalizer.max_nesting
        )

        num_rows = batch.num_rows
        flattened: Dict[str, List[Any]] = {}
        expanded_mask: Dict[str, List[bool]] = {name: [False] * num_rows for name in json_columns}
        for idx, json_row in enumerate(batch.select(json_columns).to_pylist()):
            expanded_row, originals = data_normalizer._expand_json_columns(
                root_table_name, json_row
            )
            flat_row: Dict[str, Any] = {}
            for name in json_columns:
                expanded = expanded_row[name]
                if not isinstance(expanded, dict):
                    continue
                expanded_mask[name][idx] = name not in originals
                values, lists = data_normalizer._flatten(
                    root_table_name, {name: expanded}, max_nesting
                )
                flat_row.update(values)
                for path, value in lists.items():
                    flat_row[shorten_fragments(*path)] = value
            # same order as for Python objects: filters, coercion, schema contract
            flat_row = coercer._filter_row(root_table_name, flat_row)  # type: ignore[assignment]
            if filtered_columns := coercer._filtered_tables_columns.get(root_table_name):
                flat_row = coercer._filter_columns(filtered_columns, flat_row)
            if flat_row is None:
                self._raise_discard_row_not_supported(root_table_name)
            if not flat_row:
                continue
            flat_row, partial_table = coercer._coerce_row(root_table_name, None, flat_row)
            if partial_table:
                flat_row = coercer._evolve_schema(
                    root_table_name, None, flat_row, partial_table, schema_update
                )
                if flat_row is None:
                    self._raise_discard_row_not_supported(root_table_name)
            for name, value in flat_row.items():
                if name not in flattened:
                    flattened[name] = [None] * num_rows
                flattened[name][idx] = value

        # null out expanded values, keep the rest
        for name in json_columns:
            mask = expanded_mask[name]
            if any(mask):
                idx = batch.schema.get_field_index(name)
                json_values = batch.column(idx)
                batch = batch.set_column(
                    idx,
                    batch.schema.field(name).with_nullable(True),
                    pc.if_else(pa.array(mask), pa.scalar(None, type=json_values.type), json_values),
                )

        columns_schema = self.schema.get_table_columns(root_table_name)
        caps = self.config.destination_capabilities
        for name, column_values in flattened.items():
            column = columns_schema[name]
            if column["data_type"] == "json":
                column_values = [None if v is None else json_to_str(v) for v in column_values]
            data = pa.array(column_values, type=get_py_arrow_datatype(column, caps, "UTC"))
            idx = batch.schema.get_field_index(name)
            if idx == -1:
                batch = batch.append_column(name, data)
                continue
            # the Arrow table already has a column with the flattened name: flattened values
            # win, like for Python objects, and the other rows keep their value
            existing = batch.column(idx).combine_chunks().cast(data.type)
            batch = batch.set_column(idx, batch.schema.field(name), pc.coalesce(data, existing))
        return batch

    @staticmethod
    def _raise_discard_row_not_supported(table_name: str) -> None:
        raise NotImplementedError(
            f"Schema contract of table `{table_name}` discards rows with new columns. Discarding"
            " rows is not supported when JSON columns of Arrow items are flattened."
        )

    def _collect_null_columns_from_arrow_metadata(
        self, arrow_schema: Any, root_table_name: str
    ) -> None:
        """Read dlt.null_columns from arrow schema metadata, normalize names, add to tracker."""
        metadata = arrow_schema.metadata or {}
        null_cols_json = metadata.get(b"dlt.null_columns")
        if not null_cols_json:
            return
        null_col_names = json.loadb(null_cols_json)
        if not null_col_names:
            return
        normalized_names = set()
        for name in null_col_names:
            normalized_names.add(self.schema.naming.normalize_path(name))
        self._null_only_columns.setdefault(root_table_name, set()).update(normalized_names)

    def _replace_out_of_range_timestamps(
        self,
        batch: Any,
        root_table_name: str,
        timestamp_columns: Set[str],
        replaced_values: Dict[str, Tuple[str, int, List[int]]],
    ) -> Any:
        """Replaces timestamps the destination cannot store with NULL and collects what was replaced.

        Fails when configured to or when the column is not nullable.
        """
        from dlt.common.libs import pyarrow

        caps = self.config.destination_capabilities
        batch, replaced = pyarrow.replace_out_of_range_timestamps_with_null(
            batch, timestamp_columns, caps
        )
        columns_schema = self.schema.get_table_columns(root_table_name, include_incomplete=True)
        for name, values in replaced.items():
            unit = batch.schema.field(name).type.unit
            sample = values.slice(0, 5).to_pylist()
            column = columns_schema.get(self.schema.naming.normalize_identifier(name), {})
            if self.config.parquet_normalizer.out_of_range_timestamps == "fail":
                raise TimestampOutOfRangeException(
                    root_table_name,
                    name,
                    sample,
                    unit,
                    "Set `out_of_range_timestamps` to `null` to replace them with NULL.",
                )
            if not column.get("nullable", True) or column.get("primary_key"):
                raise TimestampOutOfRangeException(
                    root_table_name,
                    name,
                    sample,
                    unit,
                    "They cannot be replaced with NULL because the column is not nullable.",
                )
            _, count, kept_sample = replaced_values.get(name, (unit, 0, []))
            replaced_values[name] = (unit, count + len(values), (kept_sample + sample)[:5])
        return batch

    def _log_replaced_timestamps(
        self, root_table_name: str, replaced_values: Dict[str, Tuple[str, int, List[int]]]
    ) -> None:
        caps = self.config.destination_capabilities
        for name, (unit, count, sample) in replaced_values.items():
            logger.warning(
                f"Replaced {count} timestamps in column `{name}` of table `{root_table_name}` with"
                f" NULL because they are outside of the destination range {caps.min_timestamp} to"
                f" {caps.max_timestamp}. Sample of original values in {unit} since the Unix"
                f" epoch: {sample}"
            )

    def _write_with_dlt_columns(
        self,
        extracted_items_file: str,
        root_table_name: str,
        add_dlt_id: bool,
        json_columns: List[str] = None,
        timestamp_columns: List[str] = None,
    ) -> List[TSchemaUpdate]:
        from dlt.common.libs import pyarrow
        from dlt.common.libs.pyarrow import pyarrow as pa

        new_columns: List[Any] = []
        schema = self.schema
        load_id = self.load_id
        schema_update: TSchemaUpdate = {}
        data_normalizer = schema.data_item_normalizer

        if add_dlt_id and isinstance(data_normalizer, RelationalNormalizer):
            # hints of an existing column win, ie. the `scd2` row hash in `_dlt_id` is not unique
            existing_column = schema.get_table_columns(
                root_table_name, include_incomplete=True
            ).get(data_normalizer.c_dlt_id, {})
            partial_table = normalize_table_identifiers(
                {
                    "name": root_table_name,
                    "columns": {C_DLT_ID: {**dlt_id_column(), **existing_column}},
                },
                schema.naming,
            )
            schema.update_table(partial_table, normalize_identifiers=False)
            table_updates = schema_update.setdefault(root_table_name, [])
            table_updates.append(partial_table)
            # TODO: use get_root_row_id_type to get row id type and generate deterministic
            #  row ids as well (using pandas helper function prepared for scd2)
            #  we could also generate random columns with pandas or duckdb if present
            new_columns.append(
                (
                    -1,
                    pa.field(data_normalizer.c_dlt_id, pyarrow.pyarrow.string(), nullable=False),
                    lambda batch: pa.array(generate_dlt_ids(batch.num_rows), type=pa.string()),
                )
            )

        items_count = 0
        columns_schema = schema.get_table_columns(root_table_name)
        # if we use adapter to convert arrow to dicts, then normalization is not necessary
        is_native_arrow_writer = not issubclass(self.item_storage.writer_cls, ArrowToObjectAdapter)
        should_normalize: bool = None
        # match columns before and after the arrow schema is normalized
        timestamp_names = {
            name
            for column in timestamp_columns or []
            for name in (column, schema.naming.normalize_identifier(column))
        }
        replaced_values: Dict[str, Tuple[str, int, List[int]]] = {}
        self._maybe_cancel()
        with self.normalize_storage.extracted_packages.storage.open_file(
            extracted_items_file, "rb"
        ) as f:
            for batch in pyarrow.pq_stream_with_new_columns(
                f, new_columns, row_groups_per_read=self.REWRITE_ROW_GROUPS
            ):
                self._maybe_cancel()
                items_count += batch.num_rows
                self._report_progress(root_table_name, batch.num_rows)
                if json_columns:
                    batch = self._flatten_json_columns(
                        batch, root_table_name, json_columns, schema_update
                    )
                    # flattening may add columns to the schema: order and fill each batch
                    columns_schema = schema.get_table_columns(root_table_name)
                    should_normalize = is_native_arrow_writer
                # we may need to normalize
                if is_native_arrow_writer and should_normalize is None:
                    should_normalize = pyarrow.should_normalize_arrow_schema(
                        batch.schema,
                        columns_schema,
                        schema.naming,
                        self.config.destination_capabilities,
                    )[0]
                    if should_normalize:
                        logger.info(
                            f"When writing arrow table to {root_table_name} the schema requires"
                            " normalization because its shape does not match the actual schema of"
                            " destination table. Arrow table columns will be reordered and missing"
                            " columns will be added if needed."
                        )
                if should_normalize:
                    batch = pyarrow.normalize_py_arrow_item(
                        batch, columns_schema, schema.naming, self.config.destination_capabilities
                    )
                    # normalize may remove null columns and set dlt.null_columns metadata
                    self._collect_null_columns_from_arrow_metadata(batch.schema, root_table_name)
                if timestamp_names:
                    batch = self._replace_out_of_range_timestamps(
                        batch, root_table_name, timestamp_names, replaced_values
                    )
                self.item_storage.write_data_item(
                    load_id,
                    schema.name,
                    root_table_name,
                    batch,
                    columns_schema,
                )
        self._log_replaced_timestamps(root_table_name, replaced_values)
        # TODO: better to check if anything is in the buffer and skip writing file
        if items_count == 0 and not is_native_arrow_writer:
            self.item_storage.write_empty_items_file(
                load_id,
                schema.name,
                root_table_name,
                columns_schema,
            )

        return [schema_update]

    def __call__(self, extracted_items_file: str, root_table_name: str) -> List[TSchemaUpdate]:
        self._maybe_cancel()
        # read schema and counts from file metadata
        from dlt.common.libs import pyarrow
        from dlt.common.libs.pyarrow import pyarrow as pa

        with self.normalize_storage.extracted_packages.storage.open_file(
            extracted_items_file, "rb"
        ) as f:
            with pa.parquet.ParquetFile(f) as reader:
                num_rows, arrow_schema = reader.metadata.num_rows, reader.schema_arrow
                timestamp_columns = pyarrow.find_out_of_range_timestamp_columns(
                    reader, self.config.destination_capabilities
                )
            file_metrics = DataWriterMetrics(extracted_items_file, num_rows, f.tell(), 0, 0)

        # collect null column metadata from arrow schema
        self._collect_null_columns_from_arrow_metadata(arrow_schema, root_table_name)

        # existing ids are kept, like for Python objects
        add_dlt_id = (
            self.config.parquet_normalizer.add_dlt_id
            and self.schema.naming.normalize_identifier(C_DLT_ID) not in arrow_schema.names
        )
        json_columns = self._get_json_flatten_columns(root_table_name, arrow_schema.names)
        # if we need to add any columns or the file format is not parquet, we can't just import files
        must_rewrite = (
            add_dlt_id
            or bool(json_columns)
            or self.item_storage.writer_spec.file_format != "parquet"
            or bool(timestamp_columns)
        )
        if not must_rewrite:
            # in rare cases normalization may be needed
            must_rewrite = pyarrow.should_normalize_arrow_schema(
                arrow_schema,
                self.schema.get_table_columns(root_table_name),
                self.schema.naming,
                self.config.destination_capabilities,
            )[0]
        if must_rewrite:
            logger.info(
                f"Table {root_table_name} parquet file {extracted_items_file} must be rewritten:"
                f" add_dlt_id: {add_dlt_id}, flatten JSON columns: {json_columns}, destination file"
                f" format: {self.item_storage.writer_spec.file_format}, timestamps outside of"
                f" destination range: {timestamp_columns} or due to required normalization"
            )
            schema_update = self._write_with_dlt_columns(
                extracted_items_file, root_table_name, add_dlt_id, json_columns, timestamp_columns
            )
            return schema_update

        logger.info(
            f"Table {root_table_name} parquet file {extracted_items_file} will be directly imported"
            " without normalization"
        )
        parts = ParsedLoadJobFileName.parse(extracted_items_file)
        self.item_storage.import_items_file(
            self.load_id,
            self.schema.name,
            parts.table_name,
            self.normalize_storage.extracted_packages.storage.make_full_path(extracted_items_file),
            file_metrics,
        )
        self._report_progress(root_table_name, num_rows)

        return []
