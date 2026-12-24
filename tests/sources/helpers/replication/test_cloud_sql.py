from pathlib import Path
import sys
from types import ModuleType
from typing import Any, Dict, Iterator, List, Optional
from urllib.parse import parse_qs, urlsplit

import pytest

import dlt
from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.common.exceptions import MissingDependencyException
from dlt.common.utils import uniq_id
from dlt.sources.helpers.replication.cloud_sql import (
    CloudSqlConfiguration,
    cloud_sql_connection,
)
from dlt.sources.mysql_replication import mysql_replication
from dlt.sources.pg_replication import pg_replication


class FakeStream:
    def __init__(self, position: str) -> None:
        self.position = position

    def __iter__(self) -> Iterator[None]:
        return iter(())


def _fake_cdcx(
    monkeypatch: pytest.MonkeyPatch,
    engine: str,
    *,
    read_error: Optional[Exception] = None,
) -> Dict[str, Any]:
    calls: Dict[str, Any] = {
        "connections": [],
        "prepare": [],
        "reads": [],
        "snapshots": [],
        "bridge_events": [],
    }

    class FakeBridge:
        next_port = 15432

        def __init__(
            self,
            *,
            instance: str,
            ip_type: str,
            iam_database_authentication: bool = False,
        ) -> None:
            self.port = FakeBridge.next_port
            FakeBridge.next_port += 1
            self.instance = instance
            self.ip_type = ip_type
            self.iam_database_authentication = iam_database_authentication
            calls["bridge_events"].append(("init", instance, ip_type, iam_database_authentication))

        def __enter__(self) -> "FakeBridge":
            calls["bridge_events"].append(("enter", self.instance))
            return self

        def __exit__(self, *args: Any) -> None:
            calls["bridge_events"].append(("exit", self.instance))

    bridge_module = ModuleType("cdcx.cloud_sql")
    setattr(bridge_module, "CloudSqlBridge", FakeBridge)
    monkeypatch.setitem(sys.modules, "cdcx.cloud_sql", bridge_module)

    package = ModuleType("cdcx")
    native = ModuleType(f"cdcx.{engine}")
    monkeypatch.setitem(sys.modules, "cdcx", package)
    monkeypatch.setitem(sys.modules, native.__name__, native)
    monkeypatch.setattr(package, engine, native, raising=False)
    monkeypatch.setattr(package, "cloud_sql", bridge_module, raising=False)

    positions = iter(["start", "stop", "start2", "stop2", "start3", "stop3"])

    def discover_tables(**kwargs: Any) -> List[Any]:
        calls["connections"].append(("discover", kwargs["connection"]))
        return [(("sales", "orders"), None)]

    def current_position(*args: Any, **kwargs: Any) -> str:
        connection = kwargs.get("connection", args[0] if args else None)
        calls["connections"].append(("current", connection))
        return next(positions)

    def prepare(**kwargs: Any) -> str:
        calls["prepare"].append(kwargs)
        calls["connections"].append(("prepare", kwargs["connection"]))
        return "initial"

    def plan_snapshot(**kwargs: Any) -> Iterator[object]:
        calls["snapshots"].append(("plan", kwargs["connection"]))
        return iter((object(),))

    def snapshot(**kwargs: Any) -> Iterator[object]:
        calls["snapshots"].append(("read", kwargs["connection"]))
        return iter(())

    def read(**kwargs: Any) -> FakeStream:
        calls["reads"].append(kwargs)
        calls["connections"].append(("read", kwargs["connection"]))
        if read_error:
            raise read_error
        return FakeStream(kwargs["stop"])

    for name, fn in {
        "discover_tables": discover_tables,
        "current_position": current_position,
        "prepare": prepare,
        "plan_snapshot": plan_snapshot,
        "snapshot": snapshot,
        "read": read,
    }.items():
        monkeypatch.setattr(native, name, fn, raising=False)
    return calls


def _source(engine: str, *, credentials: Any, cloud_sql: Any = None, **kwargs: Any) -> Any:
    params: Dict[str, Any] = {"credentials": credentials, "schema_name": "sales"}
    params.update(kwargs)
    if cloud_sql is not None:
        params["cloud_sql"] = cloud_sql
    if engine == "mysql":
        params.setdefault("server_id", 123456)
        params.setdefault("initial_snapshots", False)
        return mysql_replication(**params)
    params.setdefault("publication_name", "orders_pub")
    params.setdefault("slot_name", "orders_slot")
    params.setdefault("initial_snapshots", False)
    return pg_replication(**params)


def _pipeline(tmp_path: Path) -> dlt.Pipeline:
    name = f"cloud_sql_{uniq_id()}"
    return dlt.pipeline(
        pipeline_name=name,
        destination="dummy",
        pipelines_dir=str(tmp_path),
        dataset_name=name,
    )


@pytest.mark.parametrize("engine", ["mysql", "postgres"])
def test_cloud_sql_requires_complete_configuration(engine: str) -> None:
    with pytest.raises(ValueError, match="ip_type"):
        _source(
            engine,
            credentials="mysql://user:pass@localhost/sales",
            cloud_sql=CloudSqlConfiguration(instance="project:region:instance"),
        )
    with pytest.raises(ValueError, match="instance"):
        _source(
            engine,
            credentials="mysql://user:pass@localhost/sales",
            cloud_sql=CloudSqlConfiguration(ip_type="private"),
        )
    with pytest.raises(ValueError, match="project:region:instance"):
        _source(
            engine,
            credentials="mysql://user:pass@localhost/sales",
            cloud_sql=CloudSqlConfiguration(instance="project:region", ip_type="private"),
        )
    with pytest.raises(ValueError, match="public"):
        _source(
            engine,
            credentials="mysql://user:pass@localhost/sales",
            cloud_sql=CloudSqlConfiguration(
                instance="project:region:instance",
                ip_type="psc",  # type: ignore[arg-type]
            ),
        )


@pytest.mark.parametrize("engine", ["mysql", "postgres"])
def test_cloud_sql_configuration_resolves_from_environment(
    engine: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _fake_cdcx(monkeypatch, engine)
    source_name = "mysql_replication" if engine == "mysql" else "pg_replication"
    prefix = f"SOURCES__{source_name.upper()}__CLOUD_SQL__"
    monkeypatch.setenv(f"{prefix}INSTANCE", "project:region:instance")
    monkeypatch.setenv(f"{prefix}IP_TYPE", "private")
    monkeypatch.setenv(f"{prefix}IAM_DATABASE_AUTHENTICATION", "true")
    pipeline = _pipeline(tmp_path)
    source = _source(
        engine,
        credentials=(
            "mysql://user@db.example.com/sales"
            if engine == "mysql"
            else "postgresql://user@db.example.com/sales"
        ),
    )
    pipeline.extract(source)
    assert calls["bridge_events"][0] == (
        "init",
        "project:region:instance",
        "private",
        True,
    )
    assert calls["bridge_events"][-1] == ("exit", "project:region:instance")


def test_partial_cloud_sql_environment_does_not_fall_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(
        "SOURCES__MYSQL_REPLICATION__CLOUD_SQL__INSTANCE",
        "project:region:instance",
    )
    with pytest.raises(ValueError, match="ip_type"):
        _source(
            "mysql",
            credentials="mysql://user:pass@db.example.com/sales",
        )


def test_direct_mysql_source_does_not_start_cloud_sql_bridge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _fake_cdcx(monkeypatch, "mysql")
    pipeline = _pipeline(tmp_path)
    source = _source("mysql", credentials="mysql://user:pass@db.example.com/sales")
    pipeline.extract(source)
    assert calls["bridge_events"] == []
    assert calls["connections"][0][1] == "mysql://user:pass@db.example.com/sales"


def test_mysql_cloud_sql_rewrites_url_and_closes_bridge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _fake_cdcx(monkeypatch, "mysql")
    credentials = ConnectionStringCredentials(
        "mysql://user:pass@db.example.com:3306/sales?connect_timeout=5"
    )
    original = credentials.to_native_representation()
    pipeline = _pipeline(tmp_path)
    source = _source(
        "mysql",
        credentials=credentials,
        cloud_sql=CloudSqlConfiguration(
            instance="project:region:instance",
            ip_type="private",
        ),
    )
    pipeline.extract(source)
    assert calls["bridge_events"] == [
        ("init", "project:region:instance", "private", False),
        ("enter", "project:region:instance"),
        ("exit", "project:region:instance"),
    ]
    connection = urlsplit(calls["connections"][0][1])
    assert connection.hostname == "127.0.0.1"
    assert connection.port == 15432
    assert parse_qs(connection.query) == {
        "connect_timeout": ["5"],
        "prefer_socket": ["false"],
    }
    assert credentials.to_native_representation() == original


def test_mysql_cloud_sql_iam_login_omits_password(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _fake_cdcx(monkeypatch, "mysql")
    pipeline = _pipeline(tmp_path)
    source = _source(
        "mysql",
        credentials="mysql://iam-user@db.example.com/sales",
        cloud_sql=CloudSqlConfiguration(
            instance="project:region:instance",
            ip_type="private",
            iam_database_authentication=True,
        ),
    )
    pipeline.extract(source)
    assert calls["bridge_events"][0] == (
        "init",
        "project:region:instance",
        "private",
        True,
    )
    connection = urlsplit(calls["connections"][0][1])
    assert connection.username == "iam-user"
    assert connection.password is None
    assert parse_qs(connection.query) == {"prefer_socket": ["false"]}


def test_cloud_sql_bridge_is_created_for_each_extraction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _fake_cdcx(monkeypatch, "mysql")
    pipeline = _pipeline(tmp_path)
    source = _source(
        "mysql",
        credentials="mysql://user:pass@db.example.com/sales",
        cloud_sql=CloudSqlConfiguration(
            instance="project:region:instance",
            ip_type="private",
        ),
    )
    pipeline.extract(source)
    pipeline.extract(source)
    assert [event[0] for event in calls["bridge_events"]] == [
        "init",
        "enter",
        "exit",
        "init",
        "enter",
        "exit",
    ]


def test_cloud_sql_reports_old_cdcx_without_bridge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "cdcx.cloud_sql", None)
    with pytest.raises(MissingDependencyException, match="CloudSqlBridge"):
        with cloud_sql_connection(
            ConnectionStringCredentials("mysql://user:pass@db.example.com/sales"),
            CloudSqlConfiguration(
                instance="project:region:instance",
                ip_type="private",
            ),
            engine="mysql",
            source="mysql_replication",
        ):
            pass


def test_postgres_cloud_sql_rewrites_primary_and_keeps_standby(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _fake_cdcx(monkeypatch, "postgres")
    pipeline = _pipeline(tmp_path)
    standby = "postgresql://standby@standby.example.com:5432/sales?sslmode=require"
    source = _source(
        "postgres",
        credentials="postgresql://user:pass@db.example.com:5432/sales?application_name=test",
        cloud_sql=CloudSqlConfiguration(
            instance="project:region:instance",
            ip_type="public",
        ),
        snapshot_credentials=standby,
        initial_snapshots=True,
    )
    pipeline.extract(source)
    primary_urls = [
        connection
        for name, connection in calls["connections"]
        if name in ("discover", "prepare", "current", "read")
    ]
    assert primary_urls
    for connection in primary_urls:
        parsed = urlsplit(connection)
        assert parsed.hostname == "127.0.0.1"
        assert parsed.port == 15432
        assert parse_qs(parsed.query)["application_name"] == ["test"]
        assert parse_qs(parsed.query)["sslmode"] == ["disable"]
    assert calls["snapshots"] == [
        ("plan", standby),
        ("read", standby),
    ]
    assert calls["bridge_events"][-1] == ("exit", "project:region:instance")


def test_postgres_snapshot_cloud_sql_uses_separate_bridge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _fake_cdcx(monkeypatch, "postgres")
    pipeline = _pipeline(tmp_path)
    source = _source(
        "postgres",
        credentials="postgresql://user@db.example.com:5432/sales?application_name=primary",
        cloud_sql=CloudSqlConfiguration(
            instance="project:region:primary",
            ip_type="public",
        ),
        snapshot_credentials=(
            "postgresql://standby@replica.example.com:5432/sales?application_name=snapshot"
        ),
        snapshot_cloud_sql=CloudSqlConfiguration(
            instance="project:region:replica",
            ip_type="private",
            iam_database_authentication=True,
        ),
        initial_snapshots=True,
    )
    pipeline.extract(source)

    assert calls["bridge_events"] == [
        ("init", "project:region:primary", "public", False),
        ("enter", "project:region:primary"),
        ("init", "project:region:replica", "private", True),
        ("enter", "project:region:replica"),
        ("exit", "project:region:replica"),
        ("exit", "project:region:primary"),
    ]
    for name, connection in calls["connections"]:
        if name in ("discover", "prepare", "current", "read"):
            parsed = urlsplit(connection)
            assert parsed.hostname == "127.0.0.1"
            assert parsed.port == 15432
            assert parse_qs(parsed.query)["sslmode"] == ["disable"]
    assert len(calls["snapshots"]) == 2
    for _, connection in calls["snapshots"]:
        parsed = urlsplit(connection)
        assert parsed.hostname == "127.0.0.1"
        assert parsed.port == 15433
        assert parsed.username == "standby"
        assert parse_qs(parsed.query)["application_name"] == ["snapshot"]
        assert parse_qs(parsed.query)["sslmode"] == ["disable"]


def test_postgres_snapshot_cloud_sql_resolves_from_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _fake_cdcx(monkeypatch, "postgres")
    prefix = "SOURCES__PG_REPLICATION__SNAPSHOT_CLOUD_SQL__"
    monkeypatch.setenv(f"{prefix}INSTANCE", "project:region:standby")
    monkeypatch.setenv(f"{prefix}IP_TYPE", "private")
    monkeypatch.setenv(f"{prefix}IAM_DATABASE_AUTHENTICATION", "true")
    pipeline = _pipeline(tmp_path)
    source = _source(
        "postgres",
        credentials="postgresql://user@db.example.com:5432/sales",
        initial_snapshots=True,
    )
    pipeline.extract(source)
    assert ("init", "project:region:standby", "private", True) in calls["bridge_events"]
    assert all(urlsplit(connection).port == 15432 for _, connection in calls["snapshots"])


def test_postgres_snapshot_cloud_sql_requires_complete_configuration() -> None:
    with pytest.raises(ValueError, match="snapshot_cloud_sql.ip_type"):
        _source(
            "postgres",
            credentials="postgresql://user:pass@db.example.com/sales",
            snapshot_cloud_sql=CloudSqlConfiguration(instance="project:region:replica"),
        )


@pytest.mark.parametrize(
    "engine,url,key",
    [
        (
            "mysql",
            "mysql://user:pass@db.example.com/sales?socket=/tmp/mysql.sock",
            "socket",
        ),
        (
            "mysql",
            "mysql://user:pass@db.example.com/sales?ssl_ca=/tmp/ca.pem",
            "ssl_ca",
        ),
        (
            "mysql",
            "mysql://user:pass@db.example.com/sales?prefer_socket=true",
            "prefer_socket",
        ),
        (
            "postgres",
            "postgresql://user:pass@db.example.com/sales?host=other",
            "host",
        ),
        (
            "postgres",
            "postgresql://user:pass@db.example.com/sales?sslmode=require",
            "sslmode",
        ),
        (
            "postgres",
            "postgresql://user:pass@db.example.com/sales?channel_binding=require",
            "channel_binding",
        ),
        (
            "postgres",
            "postgresql://user:pass@db.example.com/sales?sslrootcert=/tmp/ca.pem",
            "sslrootcert",
        ),
    ],
)
def test_cloud_sql_rejects_conflicting_connection_options_before_bridge(
    engine: str,
    url: str,
    key: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _fake_cdcx(monkeypatch, engine)
    pipeline = _pipeline(tmp_path)
    source = _source(
        engine,
        credentials=url,
        cloud_sql=CloudSqlConfiguration(
            instance="project:region:instance",
            ip_type="private",
        ),
    )
    with pytest.raises(Exception, match=key):
        pipeline.extract(source)
    assert calls["bridge_events"] == []


@pytest.mark.parametrize("engine", ["mysql", "postgres"])
def test_cloud_sql_bridge_closes_and_state_rolls_back_on_read_error(
    engine: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _fake_cdcx(monkeypatch, engine, read_error=RuntimeError("read failed"))
    pipeline = _pipeline(tmp_path)
    source = _source(
        engine,
        credentials=(
            "mysql://user:pass@db.example.com/sales"
            if engine == "mysql"
            else "postgresql://user:pass@db.example.com/sales"
        ),
        cloud_sql=CloudSqlConfiguration(
            instance="project:region:instance",
            ip_type="private",
        ),
    )
    with pytest.raises(Exception, match="read failed"):
        pipeline.extract(source)
    assert calls["bridge_events"][-1] == ("exit", "project:region:instance")
    assert (
        pipeline.state.get("sources", {})
        .get(source.name, {})
        .get("resources", {})
        .get("cdc", {})
        .get("position")
        is None
    )
