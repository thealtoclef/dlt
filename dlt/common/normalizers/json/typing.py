from typing import Dict, Optional

from dlt.common.schema.typing import TColumnName, TypedDict


class RelationalNormalizerConfigPropagation(TypedDict, total=False):
    root: Optional[Dict[TColumnName, TColumnName]]
    tables: Optional[Dict[str, Dict[TColumnName, TColumnName]]]


class RelationalNormalizerConfigJsonFlatten(TypedDict, total=False):
    """Flattening of all declared `json` columns, see `DltSource.json_flatten`."""

    keep_original: Optional[bool]
    force_string: Optional[bool]
    max_depth: Optional[int]


class RelationalNormalizerConfig(TypedDict, total=False):
    max_nesting: Optional[int]
    json_flatten: Optional[RelationalNormalizerConfigJsonFlatten]
    propagation: Optional[RelationalNormalizerConfigPropagation]
    root_key_propagation: Optional[bool]
