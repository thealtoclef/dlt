import hashlib
import re
from typing import Any, Dict, Optional
from urllib.parse import quote, urlsplit, urlunsplit

import requests

from dlt.common import logger
from dlt.common.exceptions import DltException, TerminalException, TransientException
from dlt.common.json import json
from dlt.destinations.impl.doris.configuration import DorisCredentials


MAX_LABEL_LENGTH = 128
LOCAL_HOSTS = ("127.0.0.1", "localhost", "0.0.0.0")
TERMINAL_FAILURE_MARKERS = (
    "DATA_QUALITY_ERROR",
    "too many filtered rows",
    "ANALYSIS_ERROR",
    "unknown column",
    "INVALID_ARGUMENT",
    "NOT_IMPLEMENTED",
)


class StreamLoadException(DltException):
    def __init__(self, table: str, message: str, response: Optional[Dict[str, Any]] = None):
        self.table = table
        self.response = response
        super().__init__(f"Stream Load into `{table}` failed: {message}")


class StreamLoadTerminalException(StreamLoadException, TerminalException):
    pass


class StreamLoadTransientException(StreamLoadException, TransientException):
    pass


def make_label(*parts: str) -> str:
    """Builds a Stream Load label from `parts`. Doris rejects a label used in the last 3 days
    (by default), so a deterministic label makes a retried load idempotent."""
    label = re.sub(r"[^A-Za-z0-9_\-:]", "_", "_".join(parts))
    if len(label) > MAX_LABEL_LENGTH:
        digest = hashlib.sha256(label.encode("utf-8")).hexdigest()[:16]
        label = label[: MAX_LABEL_LENGTH - len(digest) - 1] + "_" + digest
    return label


class StreamLoader:
    """Loads files into Doris tables with Stream Load (HTTP PUT to the backend)."""

    def __init__(self, credentials: DorisCredentials, timeout: int) -> None:
        self.credentials = credentials
        self.timeout = timeout
        self.session = requests.Session()
        self.session.auth = (credentials.username, credentials.password or "")

    def load(
        self, database: str, table: str, file_path: str, headers: Dict[str, str]
    ) -> Dict[str, Any]:
        """Loads `file_path` into `database`.`table` and returns the Stream Load response."""
        url = self._resolve_backend_url(database, table)
        # the backend rejects loads without it. requests does not wait for `100 Continue`
        headers = {**headers, "Expect": "100-continue", "timeout": str(self.timeout)}
        with open(file_path, "rb") as f:
            try:
                response = self.session.put(
                    url,
                    data=f,
                    headers=headers,
                    timeout=(self.credentials.connect_timeout, self.timeout + 60),
                    allow_redirects=False,
                )
            except requests.RequestException as ex:
                raise StreamLoadTransientException(table, str(ex)) from ex
        return self._check_response(table, response, headers.get("label"))

    def _resolve_backend_url(self, database: str, table: str) -> str:
        path = f"/api/{quote(database, safe='')}/{quote(table, safe='')}/_stream_load"
        if self.credentials.stream_load_url:
            return self.credentials.stream_load_url.rstrip("/") + path
        fe_url = self.credentials.get_http_base_url() + path
        # the FE answers an empty request with a redirect to a backend and does not start a load
        try:
            response = self.session.put(
                fe_url,
                data=b"",
                headers={"Expect": "100-continue"},
                timeout=(self.credentials.connect_timeout, self.credentials.connect_timeout),
                allow_redirects=False,
            )
        except requests.RequestException as ex:
            raise StreamLoadTransientException(table, f"cannot reach FE at {fe_url}: {ex}") from ex
        if response.status_code in (301, 302, 307, 308) and "Location" in response.headers:
            return self._rewrite_backend_location(response.headers["Location"])
        if response.status_code in (401, 403):
            raise StreamLoadTerminalException(
                table, f"authentication failed with HTTP {response.status_code}"
            )
        if response.status_code == 200:
            # the url points to a backend (ie. a load balancer in front of backends)
            return fe_url
        raise StreamLoadTransientException(
            table, f"FE did not redirect to a backend, HTTP {response.status_code}"
        )

    def _rewrite_backend_location(self, location: str) -> str:
        parts = urlsplit(location)
        # the redirect carries the user and password in the netloc
        host = parts.hostname or ""
        port = parts.port
        if host in LOCAL_HOSTS and self.credentials.host not in LOCAL_HOSTS:
            # a backend registered by a loopback address is reachable at the FE host
            host = self.credentials.host
        if ":" in host:
            host = f"[{host}]"
        netloc = f"{host}:{port}" if port else host
        return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))

    def _check_response(
        self, table: str, response: requests.Response, label: Optional[str]
    ) -> Dict[str, Any]:
        if response.status_code in (401, 403):
            raise StreamLoadTerminalException(
                table, f"authentication failed with HTTP {response.status_code}"
            )
        if response.status_code != 200:
            raise StreamLoadTransientException(
                table, f"HTTP {response.status_code}: {response.text[:1000]}"
            )
        try:
            result: Dict[str, Any] = json.loads(response.text)
        except ValueError as ex:
            raise StreamLoadTransientException(
                table, f"unexpected response: {response.text[:1000]}"
            ) from ex
        status = result.get("Status")
        if status == "Success":
            logger.info(
                f"Stream Load into {table} with label {result.get('Label')} loaded"
                f" {result.get('NumberLoadedRows')} rows in {result.get('LoadTimeMs')} ms"
            )
            return result
        if status == "Label Already Exists":
            existing_status = result.get("ExistingJobStatus")
            if existing_status == "FINISHED":
                logger.info(f"Stream Load with label {label} was already committed, skipping")
                return result
            raise StreamLoadTransientException(
                table,
                f"load with label {label} is still {existing_status}",
                result,
            )
        if status == "Publish Timeout":
            # committed but not yet visible, the retry with the same label waits for it
            raise StreamLoadTransientException(
                table, f"load with label {label} is not visible yet", result
            )
        message = f"{status}: {result.get('Message') or result.get('msg') or response.text[:1000]}"
        is_terminal = any(marker.lower() in message.lower() for marker in TERMINAL_FAILURE_MARKERS)
        if error_url := result.get("ErrorURL"):
            message += f". First errors: {self._fetch_error_log(error_url)}"
        if is_terminal:
            raise StreamLoadTerminalException(table, message, result)
        raise StreamLoadTransientException(table, message, result)

    def _fetch_error_log(self, error_url: str) -> str:
        try:
            response = self.session.get(
                self._rewrite_backend_location(error_url),
                timeout=(self.credentials.connect_timeout, self.credentials.connect_timeout),
            )
            return response.text[:1000]
        except requests.RequestException as ex:
            return f"cannot fetch error log from {error_url}: {ex}"

    def close(self) -> None:
        self.session.close()
