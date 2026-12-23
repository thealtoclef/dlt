"""Cloud SQL transport configuration and connection scope for replication sources."""

from contextlib import contextmanager
from typing import Any, Dict, Iterator, Literal, Optional, Tuple, cast

from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.common.configuration.specs.base_configuration import BaseConfiguration, configspec
from dlt.common.exceptions import MissingDependencyException


@configspec
class CloudSqlConfiguration(BaseConfiguration):
    """Connection settings for a native cdcx Cloud SQL bridge.

    Fields are optional so dlt can resolve a complete configuration object. Call `validate` before
    starting a bridge; a partially configured object must not silently fall back to a direct connection.
    """

    instance: Optional[str] = None
    """Cloud SQL instance connection name as `project:region:instance`."""
    ip_type: Optional[Literal["public", "private"]] = None
    """Cloud SQL IP address type to use through the native connector."""
    iam_database_authentication: bool = False
    """Use Cloud SQL IAM database authentication instead of a database password."""

    def is_configured(self) -> bool:
        """Return whether any Cloud SQL setting was supplied."""
        return (
            self.instance is not None
            or self.ip_type is not None
            or bool(self.iam_database_authentication)
        )

    def validate(self, *, name: str = "cloud_sql") -> None:
        """Reject incomplete or malformed Cloud SQL connection settings."""
        if not self.is_configured():
            return
        if not isinstance(self.instance, str) or not self.instance:
            raise ValueError(f"{name}.instance is required when Cloud SQL is configured")
        parts = self.instance.split(":")
        if len(parts) != 3 or any(
            not part or any(character.isspace() for character in part) for part in parts
        ):
            raise ValueError(
                f"{name}.instance must use the project:region:instance Cloud SQL connection name"
            )
        if self.ip_type is None:
            raise ValueError(f"{name}.ip_type is required when Cloud SQL is configured")
        if self.ip_type not in ("public", "private"):
            raise ValueError(f"{name}.ip_type must be 'public' or 'private'")


def validate_cloud_sql_config(
    cloud_sql: Optional[CloudSqlConfiguration],
    *,
    name: str = "cloud_sql",
) -> Optional[CloudSqlConfiguration]:
    """Validate and normalize optional Cloud SQL configuration without starting a bridge."""
    if cloud_sql is None:
        return None
    if not isinstance(cloud_sql, CloudSqlConfiguration):
        raise TypeError(f"{name} must be a CloudSqlConfiguration")
    if not cloud_sql.is_configured():
        return None
    cloud_sql.validate(name=name)
    return cloud_sql


_MYSQL_FORBIDDEN_QUERY_KEYS = {
    "socket",
    "require_ssl",
    "verify_ca",
    "verify_identity",
    "built_in_roots",
    "disable_tls_resumption",
    "ssl_ca",
}
_POSTGRES_FORBIDDEN_QUERY_KEYS = {
    "host",
    "hostaddr",
    "port",
    "user",
    "password",
    "dbname",
    "channel_binding",
    "passfile",
}


def _single_query_value(value: Any) -> Optional[str]:
    if isinstance(value, (tuple, list)):
        if len(value) != 1:
            return None
        value = value[0]
    return str(value).strip().lower()


def _prepare_cloud_sql_url(
    credentials: ConnectionStringCredentials, engine: Literal["mysql", "postgres"]
) -> Tuple[Any, Dict[str, Any]]:
    url = credentials.to_url()
    query = dict(url.query)
    for key in list(query):
        lowered = key.lower()
        if engine == "mysql":
            if lowered == "prefer_socket":
                value = _single_query_value(query[key])
                if value not in ("false", "0", "no"):
                    raise ValueError("Cloud SQL MySQL connections require prefer_socket=false")
                query.pop(key)
                continue
            if lowered in _MYSQL_FORBIDDEN_QUERY_KEYS or lowered.startswith("ssl"):
                raise ValueError(f"Cloud SQL MySQL connections do not support query option {key!r}")
        else:
            if lowered == "sslmode":
                value = _single_query_value(query[key])
                if value != "disable":
                    raise ValueError("Cloud SQL PostgreSQL connections require sslmode=disable")
                query.pop(key)
                continue
            if lowered in _POSTGRES_FORBIDDEN_QUERY_KEYS or lowered.startswith("ssl"):
                raise ValueError(
                    f"Cloud SQL PostgreSQL connections do not support query option {key!r}"
                )
    if engine == "mysql":
        query["prefer_socket"] = "false"
    else:
        query["sslmode"] = "disable"
    return url, query


def _cloud_sql_url(url: Any, query: Dict[str, Any], port: int) -> str:
    return cast(
        str,
        url.set(host="127.0.0.1", port=port, query=query).render_as_string(hide_password=False),
    )


def missing_cloud_sql(source: str) -> MissingDependencyException:
    """Raise an actionable dependency error for a cdcx build without Cloud SQL support."""
    return MissingDependencyException(
        source,
        ["cdcx>=202612.23.0"],
        "Cloud SQL support requires cdcx 202612.23.0 or newer with cdcx.cloud_sql.CloudSqlBridge.",
    )


@contextmanager
def cloud_sql_connection(
    credentials: ConnectionStringCredentials,
    cloud_sql: Optional[CloudSqlConfiguration],
    *,
    engine: Literal["mysql", "postgres"],
    source: str,
    name: str = "cloud_sql",
) -> Iterator[str]:
    """Provide a connection URL for direct access or a lazily started Cloud SQL bridge."""
    config = validate_cloud_sql_config(cloud_sql, name=name)
    if config is None:
        yield credentials.to_native_representation()
        return

    url, query = _prepare_cloud_sql_url(credentials, engine)
    try:
        from cdcx.cloud_sql import CloudSqlBridge
    except ImportError as ex:
        raise missing_cloud_sql(source) from ex

    assert config.instance is not None and config.ip_type is not None
    with CloudSqlBridge(
        instance=config.instance,
        ip_type=config.ip_type,
        iam_database_authentication=config.iam_database_authentication,
    ) as bridge:
        yield _cloud_sql_url(url, query, bridge.port)
