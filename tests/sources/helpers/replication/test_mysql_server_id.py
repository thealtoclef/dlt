import sys
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

import dlt
from dlt.common.utils import uniq_id
from dlt.sources.mysql_replication import _derive_server_id, mysql_replication


class EmptyStream:
    def __init__(self, position: str) -> None:
        self.position = position

    def __iter__(self) -> Iterator[None]:
        return iter(())


@pytest.mark.parametrize("database", ["sales", "cake_onboarding", "cake_partner_lending", ""])
def test_derive_server_id_is_stable_unsigned_32_bit(database: str) -> None:
    value = _derive_server_id(database)
    assert value == _derive_server_id(database)
    assert 2 <= value < 2**32


def test_derive_server_id_differs_between_databases() -> None:
    assert _derive_server_id("cake_onboarding") != _derive_server_id("cake_partner_lending")


def test_mysql_replication_derives_server_id_from_schema(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package = ModuleType("cdcx")
    native = ModuleType("cdcx.mysql")
    monkeypatch.setitem(sys.modules, "cdcx", package)
    monkeypatch.setitem(sys.modules, "cdcx.mysql", native)
    monkeypatch.setattr(package, "mysql", native, raising=False)

    reads: list[dict[str, Any]] = []
    positions = iter(("initial", "stop"))

    def discover_tables(**kwargs: Any) -> list[Any]:
        return [(("sales", "orders"), None)]

    def current_position(*args: Any, **kwargs: Any) -> str:
        return next(positions)

    def read(**kwargs: Any) -> EmptyStream:
        reads.append(kwargs)
        return EmptyStream(kwargs["stop"])

    for name, fn in {
        "discover_tables": discover_tables,
        "current_position": current_position,
        "read": read,
    }.items():
        monkeypatch.setattr(native, name, fn, raising=False)

    source = mysql_replication(
        credentials="mysql://reader@localhost/sales",
        schema_name="sales",
        initial_snapshots=False,
    )
    pipeline = dlt.pipeline(
        f"mysql_server_id_{uniq_id()}",
        destination="dummy",
        pipelines_dir=str(tmp_path),
    )
    pipeline.extract(source)

    assert reads
    assert reads[0]["server_id"] == _derive_server_id("sales")
