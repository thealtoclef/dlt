from typing import Dict

import dlt
import pytest

from dlt.common.schema.typing import TTableSchemaColumns

from dlt.sources.helpers.config import set_dlt_config
from dlt.sources.helpers.replication import (
    merge_table_columns,
    resolve_write_disposition,
)


def test_resolve_write_disposition() -> None:
    assert resolve_write_disposition("merge") == "merge"
    assert resolve_write_disposition("append") == "append"
    with pytest.deprecated_call():
        assert resolve_write_disposition("merge", "append-only") == "append"
    with pytest.deprecated_call():
        assert resolve_write_disposition("append", "merge") == "merge"
    with pytest.raises(ValueError):
        resolve_write_disposition("replace")


def test_merge_table_columns_later_wins() -> None:
    detected: Dict[str, TTableSchemaColumns] = {
        "t": {"a": {"name": "a", "data_type": "text", "description": "x"}}
    }
    user: Dict[str, TTableSchemaColumns] = {
        "t": {"a": {"data_type": "json"}},
        "u": {"b": {"data_type": "bigint"}},
    }
    merged = merge_table_columns(detected, None, user)
    assert merged["t"]["a"] == {"name": "a", "data_type": "json", "description": "x"}
    assert merged["u"]["b"] == {"name": "b", "data_type": "bigint"}
    # inputs are not modified
    assert detected["t"]["a"]["data_type"] == "text"


def test_set_dlt_config_keeps_dotted_keys() -> None:
    set_dlt_config({"sources": {"my_source": {"api.key": "secret", "plain": "value"}}})
    provider = dlt.secrets.writable_provider
    assert provider.get_value("api.key", None, None, "sources", "my_source")[0] == "secret"
    assert dlt.secrets["sources.my_source.plain"] == "value"
