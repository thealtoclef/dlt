import pytest

from dlt.sources.helpers.replication.hints import resolve_write_disposition


def test_resolve_write_disposition() -> None:
    assert resolve_write_disposition("merge") == "merge"
    assert resolve_write_disposition("append") == "append"
    with pytest.deprecated_call():
        assert resolve_write_disposition("merge", "append-only") == "append"
    with pytest.deprecated_call():
        assert resolve_write_disposition("append", "merge") == "merge"
    with pytest.raises(ValueError):
        resolve_write_disposition("replace")
