from pathlib import Path
import sys
from types import ModuleType
from typing import Any, Dict, Iterator, List

import pytest

import dlt
from dlt.common.utils import uniq_id
from dlt.sources import DltSource
from dlt.sources.mysql_replication import mysql_replication
from dlt.sources.pg_replication import pg_replication


def _source(engine: str) -> DltSource:
    if engine == "mysql":
        return mysql_replication(
            credentials="mysql://reader@localhost/sales",
            schema_name="sales",
            server_id=123456,
            initial_snapshots=False,
        )
    return pg_replication(
        credentials="postgresql://reader@localhost/sales",
        schema_name="sales",
        publication_name="orders_pub",
        slot_name="orders_slot",
        initial_snapshots=False,
    )


@pytest.mark.parametrize(
    "engine,initial,resume,first_stop,second_stop",
    [
        pytest.param(
            "mysql",
            "file:bin.000001:4",
            "file:bin.000001:105",
            "file:bin.000001:200",
            "file:bin.000001:300",
            id="mysql",
        ),
        pytest.param("postgres", "0/4", "0/105", "0/200", "0/300", id="postgres"),
    ],
)
def test_cdc_resource_name_is_stable_and_can_be_changed(
    engine: str,
    initial: str,
    resume: str,
    first_stop: str,
    second_stop: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class EmptyStream:
        def __init__(self, position: str) -> None:
            self.position = position

        def __iter__(self) -> Iterator[None]:
            return iter(())

    package = ModuleType("cdcx")
    native = ModuleType(f"cdcx.{engine}")
    monkeypatch.setitem(sys.modules, "cdcx", package)
    monkeypatch.setitem(sys.modules, native.__name__, native)
    monkeypatch.setattr(package, engine, native, raising=False)
    reads: List[Dict[str, Any]] = []
    prepares: List[Dict[str, Any]] = []

    positions = iter(
        (first_stop, initial, second_stop) if engine == "mysql" else (first_stop, second_stop)
    )

    def discover_tables(**kwargs: Any) -> List[Any]:
        return [(("sales", "orders"), None)]

    def current_position(*args: Any, **kwargs: Any) -> str:
        return next(positions)

    def prepare(**kwargs: Any) -> str:
        prepares.append(kwargs)
        return initial

    def read(**kwargs: Any) -> EmptyStream:
        reads.append(kwargs)
        return EmptyStream(kwargs["stop"])

    for method in (discover_tables, current_position, prepare, read):
        monkeypatch.setattr(native, method.__name__, method, raising=False)

    source = _source(engine)
    assert source.name == ("pg_replication" if engine == "postgres" else "mysql_replication")
    assert list(source.resources) == ["cdc"]
    assert list(source.selected_resources) == ["cdc"]
    renamed = source.with_resource_names({"cdc": "orders_changes"})
    assert list(renamed.resources) == ["orders_changes"]
    assert list(renamed.selected_resources) == ["orders_changes"]
    assert list(source.resources) == ["cdc"]

    name = f"replication_{uniq_id()}"
    pipeline = dlt.pipeline(
        name, destination="dummy", pipelines_dir=str(tmp_path), dataset_name=name
    )
    with pipeline.managed_state() as state:
        state["sources"] = {source.name: {"resources": {"cdc": {"position": resume}}}}

    pipeline.extract(source)
    pipeline.extract(renamed)

    assert [call["start"] for call in reads] == [resume, initial]
    assert [call["tables"] for call in reads] == [[("sales", "orders")]] * 2
    if engine == "mysql":
        assert [call["server_id"] for call in reads] == [123456, 123456]
    else:
        assert [call["slot"] for call in reads] == ["orders_slot", "orders_slot"]
        assert [call["publication"] for call in reads] == ["orders_pub", "orders_pub"]
        assert [call["slot"] for call in prepares] == ["orders_slot"]
    states = pipeline.state["sources"][source.name]["resources"]
    assert states["cdc"]["position"] == first_stop
    assert states["orders_changes"]["position"] == second_stop
