from typing import Any, Dict, Optional, Sequence, Tuple, cast

from dlt.common.exceptions import ValueErrorWithKnownValues
from dlt.common.schema.typing import TColumnNames, TTableSchemaColumns
from dlt.common.schema.utils import merge_columns
from dlt.destinations.impl.doris.typing import (
    AUTO_PARTITION_UNITS,
    BUCKETS_HINT,
    COLUMN_TYPE_HINT,
    DISTRIBUTION_HINT,
    KEY_COLUMNS_HINT,
    PARTITION_HINT,
    PROPERTIES_HINT,
    SEQUENCE_COLUMN_HINT,
    TABLE_MODEL_HINT,
    TABLE_MODELS,
    TAutoPartitionUnit,
    TBuckets,
    TTableModel,
)
from dlt.destinations.utils import get_resource_for_adapter
from dlt.extract import DltResource
from dlt.extract.items import TTableHintTemplate


def doris_adapter(
    data: Any,
    table_model: Optional[TTableModel] = None,
    key_columns: Optional[TColumnNames] = None,
    partition: Optional[str] = None,
    auto_partition: Optional[Tuple[str, TAutoPartitionUnit]] = None,
    distribution: Optional[TColumnNames] = None,
    buckets: Optional[TBuckets] = None,
    properties: Optional[Dict[str, str]] = None,
    sequence_column: Optional[str] = None,
    column_types: Optional[Dict[str, str]] = None,
) -> DltResource:
    """Applies Apache Doris table hints to a resource or raw data.

    Args:
        data (Any): Data or a `DltResource` to adapt.
        table_model (TTableModel, optional): Doris data model of the table: `duplicate` keeps
            every row, `unique` keeps the last row per key so loads into it are upserts.
        key_columns (TColumnNames, optional): Columns of the `DUPLICATE KEY` or `UNIQUE KEY`.
            Default to the primary key of a `unique` table and to the sort or primary key
            columns of a `duplicate` table. Keep the primary key as the key of tables that
            are merged, other keys do not identify rows.
        partition (str, optional): Full partition clause, ie.
            `PARTITION BY RANGE(dt) ()`. Use normalized column names.
        auto_partition (Tuple[str, TAutoPartitionUnit], optional): Column and time unit of
            an `AUTO PARTITION BY RANGE` clause, ie. `("created_at", "day")`.
        distribution (TColumnNames, optional): Columns of `DISTRIBUTED BY HASH`. Defaults to
            the key columns of `unique` tables and `RANDOM` for others.
        buckets (TBuckets, optional): Number of buckets or `auto`.
        properties (Dict[str, str], optional): Table `PROPERTIES`.
        sequence_column (str, optional): Column that orders the writes of a `unique` table, the
            row with the highest value wins.
        column_types (Dict[str, str], optional): Doris types of columns that override the types
            derived from data, ie. `{"amount": "DECIMAL(20, 4)"}`.

    Returns:
        DltResource: A resource with Doris hints applied.

    Raises:
        ValueError: If `table_model` or the `auto_partition` unit is invalid or both
            `partition` and `auto_partition` are set.

    Example:
        >>> doris_adapter(
        >>>     orders,
        >>>     table_model="unique",
        >>>     key_columns=["id"],
        >>>     auto_partition=("created_at", "day"),
        >>> )
    """
    resource = get_resource_for_adapter(data)
    hints: Dict[str, TTableHintTemplate[Any]] = {}

    if table_model is not None:
        if table_model not in TABLE_MODELS:
            raise ValueErrorWithKnownValues("table_model", table_model, TABLE_MODELS)
        hints[TABLE_MODEL_HINT] = table_model
    if key_columns:
        hints[KEY_COLUMNS_HINT] = _ensure_list(key_columns)
    if partition and auto_partition:
        raise ValueError("Set either `partition` or `auto_partition`, not both.")
    if partition:
        hints[PARTITION_HINT] = partition
    if auto_partition:
        column, unit = auto_partition
        if unit not in AUTO_PARTITION_UNITS:
            raise ValueErrorWithKnownValues("auto_partition", unit, AUTO_PARTITION_UNITS)
        hints[PARTITION_HINT] = {"auto": column, "unit": unit}
    if distribution:
        hints[DISTRIBUTION_HINT] = _ensure_list(distribution)
    if buckets is not None:
        hints[BUCKETS_HINT] = buckets
    if properties:
        hints[PROPERTIES_HINT] = {k: str(v) for k, v in properties.items()}
    if sequence_column:
        hints[SEQUENCE_COLUMN_HINT] = sequence_column

    columns: Optional[TTableSchemaColumns] = None
    if column_types:
        type_columns: TTableSchemaColumns = {
            name: {"name": name, COLUMN_TYPE_HINT: db_type}  # type: ignore[typeddict-unknown-key]
            for name, db_type in column_types.items()
        }
        columns = merge_columns(
            dict(cast(TTableSchemaColumns, resource.columns) or {}), type_columns
        )

    resource.apply_hints(columns=columns, additional_table_hints=hints)
    return resource


def _ensure_list(columns: TColumnNames) -> Sequence[str]:
    return [columns] if isinstance(columns, str) else list(columns)
