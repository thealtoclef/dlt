from base64 import b64decode
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import math
import re
import time
from typing import Any, Dict, Iterator, List, Literal, Optional, Set, Tuple
from urllib.parse import urljoin, urlsplit

from requests import PreparedRequest, Request, Response
from requests.exceptions import RequestException

from dlt.common.configuration import resolve_configuration
from dlt.common.configuration.specs import RuntimeConfiguration
from dlt.common.exceptions import DltException
from dlt.common.jsonpath import TJsonPath
from dlt.sources.github.settings import REST_API_BASE_URL
from dlt.sources.helpers.requests.retry import DEFAULT_RETRY_EXCEPTIONS, DEFAULT_RETRY_STATUS
from dlt.sources.helpers.requests.session import Session
from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.auth import BearerTokenAuth
from dlt.sources.helpers.rest_client.paginators import HeaderLinkPaginator


_HEADERS = {
    "Accept": "application/vnd.github+json",
    "X-GitHub-Api-Version": "2022-11-28",
}
_REDIRECTS = (301, 302, 303, 307, 308)
_HTTP_TOKEN = r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+"
_LINK_VALUE = re.compile(r"[ \t]*<([^<>\s]+)>")
_LINK_PARAM = re.compile(
    rf'[ \t]*;[ \t]*({_HTTP_TOKEN})(?:[ \t]*=[ \t]*("(?:[^"\\\r\n]|\\.)*"|{_HTTP_TOKEN}))?'
)
_LINK_SEPARATOR = re.compile(r"[ \t]*(,|$)")
_UNSAFE_URL = re.compile(r"[\s\\\x00-\x1f\x7f#]|%(?![a-fA-F0-9]{2})")
_ORIGIN = urlsplit(REST_API_BASE_URL)
_UrlKey = Tuple[str, str]
_Page = Tuple[List[Dict[str, Any]], Optional[int]]


class _InvalidResponse(Exception):
    """Invalid GitHub response with a message safe to report."""


@dataclass
class _RequestContext:
    path: str
    attempts: int
    attempt: int = 0
    status: Optional[int] = None

    def error(self, reason: str) -> DltException:
        status = f"HTTP {self.status}, " if self.status is not None else ""
        return DltException(
            f"GitHub {self.path}: {status}attempt {self.attempt}/{self.attempts}: {reason}"
        )


def _checked_url(target: str, *, base: str, source: str) -> str:
    if not target or _UNSAFE_URL.search(target):
        raise _InvalidResponse(f"malformed {source} URL")
    try:
        reference = urlsplit(target)
        if (reference.scheme or target.startswith("//")) and not reference.netloc:
            raise ValueError
        url = urljoin(base, target)
        parsed = urlsplit(url)
        if parsed.scheme != _ORIGIN.scheme or parsed.hostname != _ORIGIN.hostname:
            raise _InvalidResponse(f"off-origin {source} URL")
        if parsed.port not in (None, 443) or parsed.username is not None:
            raise _InvalidResponse(f"off-origin {source} URL")
        return url
    except ValueError:
        raise _InvalidResponse(f"malformed {source} URL") from None


def _url_key(url: str) -> _UrlKey:
    parsed = urlsplit(url)
    return parsed.path, parsed.query


class _GitHubLinkPaginator(HeaderLinkPaginator):
    """Reject invalid or cyclic next Links before accepting a page."""

    def __init__(self, seen: Set[_UrlKey]) -> None:
        super().__init__()
        self._seen = seen

    def update_state(self, response: Response, data: Optional[List[Any]] = None) -> None:
        self._next_reference = None
        link = response.headers.get("Link")
        if link is None:
            return

        pos = 0
        while True:
            target = _LINK_VALUE.match(link, pos)
            if target is None:
                raise _InvalidResponse("malformed Link header")
            pos = target.end()
            relations = None
            while parameter := _LINK_PARAM.match(link, pos):
                name, value = parameter.groups()
                if name.lower() == "rel":
                    if relations is not None or not value:
                        raise _InvalidResponse("malformed Link relation")
                    relations = value.strip('"').lower().split()
                pos = parameter.end()
            if not relations:
                raise _InvalidResponse("malformed Link relation")
            if self.links_next_key in relations:
                if self._next_reference is not None:
                    raise _InvalidResponse("multiple next Links")
                url = _checked_url(target[1], base=response.url, source="next Link")
                # Use the same normalization as the actual prepared request.
                prepared = PreparedRequest()
                try:
                    prepared.prepare_url(url, None)
                except (RequestException, ValueError):
                    raise _InvalidResponse("malformed next Link URL") from None
                if _url_key(prepared.url) in self._seen:
                    raise _InvalidResponse("cyclic next Link")
                self._next_reference = prepared.url
            separator = _LINK_SEPARATOR.match(link, pos)
            if separator is None:
                raise _InvalidResponse("malformed Link header")
            if not separator[1]:
                return
            pos = separator.end()


def _header_number(value: str) -> Optional[float]:
    if value.isascii() and value.isdecimal():
        number = float(value)
        if math.isfinite(number):
            return number
    return None


def _retry_after(response: Response, now: float) -> Optional[float]:
    value = response.headers.get("Retry-After", "").strip()
    if not value:
        return None
    seconds = _header_number(value)
    if seconds is not None:
        return now + seconds
    try:
        date = parsedate_to_datetime(value)
        if date.tzinfo is None:
            date = date.replace(tzinfo=timezone.utc)
        return date.timestamp()
    except (ValueError, OverflowError):
        return None


def _secondary_rate_limit(response: Response) -> bool:
    try:
        payload = response.json()
    except ValueError:
        return False
    message = payload.get("message") if isinstance(payload, dict) else None
    if not isinstance(message, str):
        return False
    message = message.lower()
    return "secondary rate limit" in message or "api rate limit exceeded" in message


def _valid_token(value: object) -> bool:
    return isinstance(value, str) and bool(value) and all(33 <= ord(char) <= 126 for char in value)


class _GitHubClient(RESTClient):
    """Serial GitHub REST traversal with request-scoped pacing and App authentication."""

    def __init__(
        self,
        *,
        auth_type: Literal["pat", "gha"],
        access_token: Optional[str],
        gha_installation_id: Optional[str],
        gha_client_id: Optional[str],
        gha_private_key: Optional[str],
        gha_private_key_base64: Optional[str],
        max_retries: Optional[int] = None,
        initial_delay: Optional[float] = None,
        backoff_factor: Optional[float] = None,
        max_delay: Optional[float] = None,
    ) -> None:
        runtime = resolve_configuration(RuntimeConfiguration())
        self._attempts = runtime.request_max_attempts if max_retries is None else max_retries + 1
        self._initial_delay = (
            runtime.request_backoff_factor if initial_delay is None else initial_delay
        )
        self._factor = 2.0 if backoff_factor is None else backoff_factor
        self._max_delay = runtime.request_max_retry_delay if max_delay is None else max_delay
        if self._attempts < 1:
            raise DltException("GitHub request configuration requires at least one attempt")
        if not all(
            math.isfinite(value) and value >= 0
            for value in (self._initial_delay, self._factor, self._max_delay)
        ):
            raise DltException(
                "GitHub retry delays and backoff factor must be finite and nonnegative"
            )

        self._app_token: Optional[Tuple[BearerTokenAuth, float]] = None
        auth = None
        if auth_type == "pat":
            if access_token is None or not _valid_token(access_token):
                raise DltException("GitHub PAT authentication requires a valid access_token")
            auth = BearerTokenAuth(token=access_token)
        elif auth_type == "gha":
            if not gha_installation_id or not re.fullmatch(r"[0-9]+", gha_installation_id):
                raise DltException(
                    "GitHub App authentication requires a numeric gha_installation_id"
                )
            if not gha_client_id or not gha_client_id.strip():
                raise DltException("GitHub App authentication requires gha_client_id")
            self._app_client_id = gha_client_id
            self._app_token_path = f"/app/installations/{gha_installation_id}/access_tokens"
            if not gha_private_key:
                if not gha_private_key_base64:
                    raise DltException("GitHub App authentication requires a private key")
                try:
                    encoded = "".join(gha_private_key_base64.split())
                    gha_private_key = b64decode(encoded, validate=True).decode("utf-8")
                except ValueError:
                    raise DltException("Invalid GitHub App gha_private_key_base64") from None
            self._app_private_key = gha_private_key
        else:
            raise DltException("GitHub auth_type must be 'pat' or 'gha'")
        self._uses_app = auth_type == "gha"

        super().__init__(
            base_url=REST_API_BASE_URL,
            headers=_HEADERS,
            auth=auth,
            session=Session(timeout=runtime.request_timeout, raise_for_status=False),
            config=runtime,
        )

    def pages(
        self,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        *,
        selector: str = "$",
        key: str = "id",
    ) -> Iterator[_Page]:
        """Yield validated page rows and, for workflow runs, the reported total count."""
        context = _RequestContext(path, self._attempts)
        seen: Set[_UrlKey] = set()
        try:
            for page in self.paginate(
                path,
                params=params,
                paginator=_GitHubLinkPaginator(seen),
                data_selector=selector,
                hooks={"response": []},
                context=context,
                seen=seen,
            ):
                rows, total_count = page[0]
                if not all(
                    isinstance(row, dict)
                    and (
                        type(row.get(key)) is int
                        if key == "id"
                        else isinstance(row.get(key), str) and bool(row[key].strip())
                    )
                    for row in rows
                ):
                    raise _InvalidResponse(f"invalid or missing row {key}")
                yield rows, total_count
        except _InvalidResponse as exc:
            raise context.error(str(exc)) from None

    def extract_response(self, response: Response, data_selector: TJsonPath) -> List[_Page]:
        try:
            payload = response.json()
        except ValueError:
            raise _InvalidResponse("invalid JSON response") from None
        total_count = None
        rows = payload
        if data_selector != "$":
            if not isinstance(payload, dict):
                raise _InvalidResponse(f"expected an object containing {data_selector}")
            rows = payload.get(data_selector)
            if data_selector == "workflow_runs":
                total_count = payload.get("total_count")
                if type(total_count) is not int or total_count < 0:
                    raise _InvalidResponse("invalid or missing total_count")
        if not isinstance(rows, list):
            raise _InvalidResponse(f"expected an array at {data_selector}")
        # HeaderLinkPaginator does not inspect items. Keep the rows and count together
        # without decoding the response again or copying its row array.
        return [(rows, total_count)]

    def _send_request(self, request: Request, **kwargs: Any) -> Response:
        return self._request_with_retries(
            request, context=kwargs["context"], seen=kwargs["seen"], expected_status=200
        )

    def _send_chain(
        self,
        request: Request,
        context: _RequestContext,
        seen: Set[_UrlKey],
        visited: Set[_UrlKey],
    ) -> Response:
        _checked_url(request.url, base=self.base_url, source="request")
        prepared = self.session.prepare_request(request)

        def check_redirect(response: Response, **kwargs: Any) -> None:
            context.status = response.status_code
            if response.status_code in _REDIRECTS:
                try:
                    _checked_url(
                        response.headers.get("Location", ""), base=response.url, source="redirect"
                    )
                except _InvalidResponse:
                    response.close()
                    raise

        # Validate Location before Requests prepares the redirect.
        prepared.register_hook("response", check_redirect)
        for _ in range(self.session.max_redirects + 1):
            url = prepared.url
            key = _url_key(url)
            if key in visited or key in seen:
                raise _InvalidResponse("cyclic redirect or next Link")
            visited.add(key)
            context.status = None
            settings = self.session.merge_environment_settings(url, {}, None, None, None)
            response = self.session.send(prepared, allow_redirects=False, **settings)
            if response.status_code not in _REDIRECTS:
                return response

            # Requests prepares but does not send the redirect when allow_redirects=False.
            prepared = response.next
        raise _InvalidResponse("too many redirects")

    def _request_with_retries(
        self,
        request: Request,
        *,
        context: _RequestContext,
        seen: Set[_UrlKey],
        expected_status: int,
    ) -> Response:
        data_request_with_app = self._uses_app and expected_status == 200
        refreshed = False
        backoff = self._initial_delay
        secondary_backoff = max(60.0, backoff)
        context.attempt = 0
        while True:
            context.attempt += 1
            context.status = None
            if data_request_with_app:
                request.auth = self._get_app_token()

            visited: Set[_UrlKey] = set()
            deadline = None
            fallback = False
            try:
                response = self._send_chain(request, context, seen, visited)
            except DEFAULT_RETRY_EXCEPTIONS:
                reason = "transient transport error"
                retryable = True
            except (RequestException, ValueError):
                raise context.error("invalid HTTP request or response") from None
            else:
                status = response.status_code
                if status == expected_status:
                    seen.update(visited)
                    return response
                if status == 401 and data_request_with_app and not refreshed:
                    self._app_token = None
                    if context.attempt < context.attempts:
                        refreshed = True
                        continue

                retryable = status in DEFAULT_RETRY_STATUS
                reason = f"expected HTTP {expected_status}"
                if retryable or status == 403:
                    now = time.time()
                    after = _retry_after(response, now)
                    primary = response.headers.get("X-RateLimit-Remaining") == "0"
                    limited = status == 429 or (
                        status == 403
                        and (primary or after is not None or _secondary_rate_limit(response))
                    )
                    if limited:
                        reset = (
                            _header_number(response.headers.get("X-RateLimit-Reset", "").strip())
                            if primary
                            else None
                        )
                        if after is not None and reset is not None:
                            deadline = max(after, reset)
                        elif after is not None or reset is not None:
                            deadline = after if after is not None else reset
                        else:
                            deadline = now + 60
                            fallback = True
                        retryable = True
                        reason = "rate limited"
                    elif retryable:
                        deadline = after

            if deadline is not None:
                reason += f"; earliest permitted retry at Unix time {deadline:.3f}"
            if not retryable or context.attempt == context.attempts:
                raise context.error(reason)
            required = max(0.0, deadline - time.time()) if deadline is not None else 0.0
            if required > self._max_delay:
                raise context.error(f"{reason}; wait exceeds maximum retry delay")
            delay = max(required, min(self._max_delay, secondary_backoff if fallback else backoff))
            if delay:
                time.sleep(delay)
            backoff *= self._factor
            secondary_backoff *= self._factor

    def _get_app_token(self) -> BearerTokenAuth:
        if self._app_token is not None and time.time() + 60 < self._app_token[1]:
            return self._app_token[0]

        from dlt.common.libs.jwt import jwt

        path = self._app_token_path
        now = int(time.time())
        try:
            signed = jwt.encode(
                {"iss": self._app_client_id, "iat": now - 60, "exp": now + 540},
                self._app_private_key,
                algorithm="RS256",
            )
        except (jwt.PyJWTError, TypeError, ValueError):
            raise DltException(
                f"GitHub {path}: could not sign App JWT with the private key"
            ) from None

        context = _RequestContext(path, self._attempts)
        try:
            response = self._request_with_retries(
                self._create_request(path, "POST", auth=BearerTokenAuth(token=signed)),
                context=context,
                seen=set(),
                expected_status=201,
            )
            payload = response.json()
            if not isinstance(payload, dict):
                raise ValueError
            token = payload.get("token")
            expires_at = payload.get("expires_at")
            if not _valid_token(token) or not isinstance(expires_at, str):
                raise ValueError
            expiry = datetime.fromisoformat(expires_at.replace("Z", "+00:00"))
            if expiry.tzinfo is None:
                raise ValueError
            expires = expiry.timestamp()
            if expires <= time.time():
                raise ValueError
        except _InvalidResponse as exc:
            raise context.error(str(exc)) from None
        except (ValueError, OverflowError):
            raise context.error("invalid App token or expires_at") from None

        auth = BearerTokenAuth(token=token)
        self._app_token = auth, expires
        return auth
