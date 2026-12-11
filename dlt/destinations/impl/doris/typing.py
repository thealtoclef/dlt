from typing import Dict, Literal, Set, Union

from dlt.common.typing import get_args


TTableModel = Literal["duplicate", "unique"]
TJsonType = Literal["variant", "json"]
TAutoPartitionUnit = Literal["year", "quarter", "month", "week", "day", "hour"]
TBuckets = Union[int, Literal["auto"]]

TABLE_MODELS: Set[TTableModel] = set(get_args(TTableModel))
AUTO_PARTITION_UNITS: Set[TAutoPartitionUnit] = set(get_args(TAutoPartitionUnit))

TABLE_MODEL_HINT: Literal["x-doris-table-model"] = "x-doris-table-model"
KEY_COLUMNS_HINT: Literal["x-doris-key-columns"] = "x-doris-key-columns"
PARTITION_HINT: Literal["x-doris-partition"] = "x-doris-partition"
DISTRIBUTION_HINT: Literal["x-doris-distribution"] = "x-doris-distribution"
BUCKETS_HINT: Literal["x-doris-buckets"] = "x-doris-buckets"
PROPERTIES_HINT: Literal["x-doris-properties"] = "x-doris-properties"
SEQUENCE_COLUMN_HINT: Literal["x-doris-sequence-column"] = "x-doris-sequence-column"
COLUMN_TYPE_HINT: Literal["x-doris-type"] = "x-doris-type"

STREAM_LOAD_FORMATS: Dict[str, str] = {"parquet": "parquet", "jsonl": "json"}
"""Maps dlt loader file formats to Stream Load `format` header values"""

MAX_VARCHAR_LENGTH = 65533
"""Max length of `VARCHAR` in bytes. `STRING` columns cannot be keys, so text keys use it"""
