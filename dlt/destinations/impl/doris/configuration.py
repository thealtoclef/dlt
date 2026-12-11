import dataclasses
from typing import Any, ClassVar, Dict, Final, List, Optional

from dlt.common.configuration import configspec
from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.common.destination.client import DestinationClientDwhWithStagingConfiguration
from dlt.common.utils import digest128
from dlt.destinations.impl.doris.typing import TJsonType


@configspec(init=False)
class DorisCredentials(ConnectionStringCredentials):
    drivername: str = dataclasses.field(default="doris", init=False, repr=False, compare=False)
    host: str = None
    """Host of the Doris frontend (FE)."""
    port: int = 9030
    """MySQL protocol port of the FE, used for DDL and SQL jobs."""
    http_port: int = 8030
    """HTTP port of the FE. Stream Load requests are sent here and redirected to a backend."""
    username: str = "root"
    use_https: bool = False
    """Use https for Stream Load requests."""
    stream_load_url: Optional[str] = None
    """Base url (ie. `http://be-host:8040`) that receives Stream Load requests directly, without
    the FE redirect. Use when the backends are not reachable at the address the FE reports."""
    connect_timeout: int = 15
    read_timeout: Optional[int] = None
    """Timeout of a SQL statement in seconds. `None` waits until the server responds."""

    __config_gen_annotations__: ClassVar[List[str]] = [
        "host",
        "port",
        "http_port",
        "username",
        "password",
    ]

    def parse_native_representation(self, native_value: Any) -> None:
        super().parse_native_representation(native_value)
        query = self.query or {}
        self.http_port = int(query.get("http_port", self.http_port))
        if "use_https" in query:
            self.use_https = str(query["use_https"]).lower() in ("1", "true", "yes")
        self.stream_load_url = query.get("stream_load_url", self.stream_load_url)
        self.connect_timeout = int(query.get("connect_timeout", self.connect_timeout))
        if "read_timeout" in query:
            self.read_timeout = int(query["read_timeout"])

    def get_query(self) -> Dict[str, Any]:
        query = dict(super().get_query())
        query["http_port"] = self.http_port
        if self.use_https:
            query["use_https"] = "true"
        if self.stream_load_url:
            query["stream_load_url"] = self.stream_load_url
        query["connect_timeout"] = self.connect_timeout
        if self.read_timeout is not None:
            query["read_timeout"] = self.read_timeout
        return query

    def get_http_base_url(self) -> str:
        scheme = "https" if self.use_https else "http"
        return f"{scheme}://{self.host}:{self.http_port}"


@configspec
class DorisClientConfiguration(DestinationClientDwhWithStagingConfiguration):
    destination_type: Final[str] = dataclasses.field(  # type: ignore[misc]
        default="doris", init=False, repr=False, compare=False
    )
    credentials: DorisCredentials = None

    json_type: TJsonType = "variant"
    """Doris type of `json` columns. `variant` (Doris 2.1+) stores nested fields as columns,
    `json` stores binary JSON."""
    replication_num: Optional[int] = None
    """Number of replicas of created tables. `None` uses the cluster default."""
    buckets: str = "auto"
    """Number of buckets of created tables or `auto`."""
    table_properties: Optional[Dict[str, str]] = None
    """Properties added to the `PROPERTIES` clause of all created tables."""
    strict_mode: bool = True
    """Fails a load when any row is filtered out because of a type or nullability mismatch."""
    stream_load_timeout: int = 3600
    """Timeout of a single Stream Load in seconds."""
    stream_load_headers: Optional[Dict[str, str]] = None
    """Additional headers sent with each Stream Load request."""
    staging_use_https: bool = True
    """Connect to the staging bucket via https when loading with the S3 table function."""

    __config_gen_annotations__: ClassVar[List[str]] = ["replication_num"]

    def fingerprint(self) -> str:
        if self.credentials and self.credentials.host:
            return digest128(self.credentials.host)
        return ""

    def data_location(self) -> str:
        if not self.credentials or not self.credentials.host:
            self._no_data_location("the configuration has no host")
        return f"doris://{self.credentials.host}:{self.credentials.port}"

    def get_table_properties(self) -> Dict[str, str]:
        properties: Dict[str, str] = {}
        if self.replication_num is not None:
            properties["replication_num"] = str(self.replication_num)
        properties.update(self.table_properties or {})
        return properties
