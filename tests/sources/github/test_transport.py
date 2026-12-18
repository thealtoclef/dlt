from base64 import b64encode
from datetime import datetime, timezone
from email.utils import formatdate
from pathlib import Path
import sys
from traceback import format_exception
from typing import Any, Dict, Iterator, List

import pytest
import requests_mock
from requests.exceptions import Timeout

import dlt
from dlt.common.exceptions import DltException
from dlt.extract.exceptions import ResourceExtractionError
from dlt.sources import DltSource
from dlt.sources.github import github, helpers


_API = "https://api.github.com"
_REPOS_PATH = "/orgs/octo/repos"
_REPOS = f"{_API}{_REPOS_PATH}?per_page=100&sort=updated&direction=desc"
_NEXT = f"{_API}{_REPOS_PATH}?cursor=opaque%2Fnext&per_page=81"
_REPO = {"id": 1, "full_name": "octo/fixture"}
_PAT = "fixture-pat"
_START = 1_704_067_200
_APP_EXCHANGE = f"{_API}/app/installations/42/access_tokens"


class _Clock:
    def __init__(self) -> None:
        self.now = float(_START)
        self.sleeps: List[float] = []

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    clock = _Clock()
    monkeypatch.setattr(helpers, "time", clock)
    return clock


@pytest.fixture
def api() -> Iterator[requests_mock.Mocker]:
    with requests_mock.Mocker(case_sensitive=True) as api:
        yield api


@pytest.fixture
def app_key() -> str:
    pytest.importorskip("dlt.common.libs.jwt")
    key_path = Path(__file__).parents[1] / "helpers" / "rest_client" / "private_key.pem"
    return key_path.read_text(encoding="utf-8")


def _repositories(**kwargs: Any) -> DltSource:
    return github(org="octo", access_token=_PAT, **kwargs).with_resources("repositories")


def _next(target: str) -> Dict[str, str]:
    return {"Link": f'<{target}>; rel="next"'}


def _expiry(at: float) -> str:
    return datetime.fromtimestamp(at, timezone.utc).isoformat().replace("+00:00", "Z")


@pytest.mark.parametrize("rows", [[], [_REPO]], ids=["empty", "populated"])
def test_terminal_first_page_has_no_probe(
    api: requests_mock.Mocker, monkeypatch: pytest.MonkeyPatch, rows: List[Dict[str, Any]]
) -> None:
    monkeypatch.setitem(sys.modules, "dlt.common.libs.jwt", None)
    api.get(_REPOS, complete_qs=True, json=rows)

    source = _repositories(gha_private_key_base64="not a key")
    assert not api.request_history
    assert list(source) == rows
    (request,) = api.request_history
    assert request.url == _REPOS
    assert request.headers["Accept"] == "application/vnd.github+json"
    assert request.headers["X-GitHub-Api-Version"] == "2022-11-28"
    assert request.headers["Authorization"] == f"Bearer {_PAT}"


def test_next_links_preserve_opaque_urls_and_use_final_redirect_base(
    api: requests_mock.Mocker,
) -> None:
    moved = f"{_API}/moved/repositories?redirect=canonical"
    relative = f"{_API}/moved/page?after=opaque%2Fvalue"
    api.get(_REPOS, complete_qs=True, status_code=301, headers={"Location": moved})
    api.get(
        moved,
        complete_qs=True,
        json=[_REPO],
        headers={"Link": f'<page?after=opaque%2Fvalue>; rel="next", <{_NEXT}>; rel="last"'},
    )
    repo_2 = {"id": 2, "full_name": "octo/other"}
    repo_3 = {"id": 3, "full_name": "octo/third"}
    api.get(relative, complete_qs=True, json=[repo_2], headers=_next(_NEXT))
    api.get(_NEXT, complete_qs=True, json=[repo_3], headers={"Link": f'<{relative}>; rel="prev"'})

    assert list(_repositories()) == [_REPO, repo_2, repo_3]
    assert [request.url for request in api.request_history] == [_REPOS, moved, relative, _NEXT]
    assert [request.headers["Authorization"] for request in api.request_history] == [
        f"Bearer {_PAT}"
    ] * 4


@pytest.mark.parametrize(
    ("status", "headers", "error"),
    [
        pytest.param(200, {"Link": 'broken; rel="next"'}, "malformed Link", id="malformed-link"),
        pytest.param(
            200,
            {"Link": f'<{_NEXT}>; rel="next", <{_NEXT}>; rel="next"'},
            "multiple next Links",
            id="duplicate-next",
        ),
        pytest.param(200, _next(_REPOS), "cyclic next Link", id="self-link"),
        pytest.param(
            200,
            _next("//other.invalid/?private=link-secret"),
            "off-origin next Link",
            id="off-origin-link",
        ),
        pytest.param(
            200, _next("https://api.github.com:8080/"), "off-origin next Link", id="off-port-link"
        ),
        pytest.param(
            302,
            {"Location": "https://other.invalid/?private=link-secret"},
            "off-origin redirect",
            id="off-origin-redirect",
        ),
        pytest.param(
            302, {"Location": "https://["}, "malformed redirect URL", id="malformed-redirect"
        ),
        pytest.param(307, {"Location": _REPOS}, "cyclic redirect", id="self-redirect"),
    ],
)
def test_bad_links_and_redirects_fail_before_following(
    api: requests_mock.Mocker, status: int, headers: Dict[str, str], error: str
) -> None:
    api.get(_REPOS, complete_qs=True, json=[_REPO], status_code=status, headers=headers)
    # Register the other host so a broken guard gives an observable credential-bearing request.
    api.get("https://other.invalid/", json=[])

    with pytest.raises(ResourceExtractionError, match=error) as failure:
        list(_repositories(max_retries=0))
    assert "link-secret" not in str(failure.value)
    assert [request.url for request in api.request_history] == [_REPOS]


def test_retry_resends_only_failed_page_at_expected_times(
    api: requests_mock.Mocker, clock: _Clock
) -> None:
    api.get(_REPOS, complete_qs=True, json=[_REPO], headers=_next(_NEXT))
    attempted_at = []
    repo = {"id": 2, "full_name": "octo/second"}

    def timeout(request: Any, context: Any) -> Any:
        attempted_at.append(clock.now)
        raise Timeout("private transport details")

    def response(request: Any, context: Any) -> Any:
        attempted_at.append(clock.now)
        return [repo]

    api.get(
        _NEXT,
        [
            {"json": timeout},
            {"status_code": 503, "json": response},
            {"json": response},
        ],
        complete_qs=True,
    )

    source = _repositories(max_retries=2, initial_delay=1.5, backoff_factor=3, max_delay=4)
    assert list(source) == [_REPO, repo]
    assert [request.url for request in api.request_history] == [_REPOS, _NEXT, _NEXT, _NEXT]
    assert attempted_at == [_START, _START + 1.5, _START + 5.5]
    assert clock.sleeps == [1.5, 4]


@pytest.mark.parametrize(
    ("status", "headers", "message", "expected_waits"),
    [
        pytest.param(
            403,
            {
                "X-RateLimit-Remaining": "0",
                "X-RateLimit-Reset": str(_START + 12),
                "Retry-After": "4",
            },
            "API rate limit exceeded",
            [12],
            id="primary-reset-wins",
        ),
        pytest.param(
            429,
            {"Retry-After": formatdate(_START + 15, usegmt=True)},
            "server pacing",
            [15],
            id="retry-after-http-date",
        ),
        pytest.param(
            403, {}, "You exceeded a secondary rate limit", [60, 120], id="secondary-backoff"
        ),
        pytest.param(429, {}, "Too Many Requests", [60], id="bare-429"),
    ],
)
def test_rate_limits_wait_for_server_deadlines(
    api: requests_mock.Mocker,
    clock: _Clock,
    status: int,
    headers: Dict[str, str],
    message: str,
    expected_waits: List[int],
) -> None:
    visits = []

    def response(request: Any, context: Any) -> Any:
        visits.append(clock.now)
        if len(visits) <= len(expected_waits):
            context.status_code = status
            context.headers.update(headers)
            return {"message": message}
        return [_REPO]

    api.get(_REPOS, complete_qs=True, json=response)
    assert list(_repositories(max_retries=2)) == [_REPO]
    assert clock.sleeps == expected_waits
    assert visits[-1] == _START + sum(expected_waits)
    assert [request.url for request in api.request_history] == [_REPOS] * (len(expected_waits) + 1)


def test_rate_limit_beyond_budget_reports_deadline_without_early_retry(
    api: requests_mock.Mocker, clock: _Clock
) -> None:
    api.get(_REPOS, status_code=429, headers={"Retry-After": "120"}, json={})

    with pytest.raises(ResourceExtractionError, match=rf"HTTP 429.*attempt 1/3.*{_START + 120}"):
        list(_repositories(max_retries=2, max_delay=60))
    assert [request.url for request in api.request_history] == [_REPOS]
    assert clock.sleeps == []


@pytest.mark.parametrize(
    ("options", "attempts", "waits"),
    [
        pytest.param({}, 2, [4], id="runtime-attempts-and-delay"),
        pytest.param(
            {"max_retries": 3, "initial_delay": 1, "backoff_factor": 3, "max_delay": 60},
            4,
            [1, 3, 9],
            id="explicit-overrides-even-legacy-defaults",
        ),
    ],
)
def test_runtime_and_explicit_request_settings(
    api: requests_mock.Mocker,
    clock: _Clock,
    monkeypatch: pytest.MonkeyPatch,
    options: Dict[str, Any],
    attempts: int,
    waits: List[int],
) -> None:
    monkeypatch.setenv("RUNTIME__REQUEST_TIMEOUT", "8")
    monkeypatch.setenv("RUNTIME__REQUEST_MAX_ATTEMPTS", "2")
    monkeypatch.setenv("RUNTIME__REQUEST_BACKOFF_FACTOR", "7")
    monkeypatch.setenv("RUNTIME__REQUEST_MAX_RETRY_DELAY", "4")
    api.get(_REPOS, status_code=503, text="private error body")

    with pytest.raises(
        ResourceExtractionError, match=rf"{_REPOS_PATH}: HTTP 503, attempt {attempts}/{attempts}"
    ):
        list(_repositories(**options))
    assert [request.url for request in api.request_history] == [_REPOS] * attempts
    assert [request.timeout for request in api.request_history] == [8] * attempts
    assert clock.sleeps == waits


@pytest.mark.parametrize("status", [401, 403, 404, 409, 422], ids=lambda status: f"http-{status}")
def test_permanent_errors_report_context_without_leaking_response(
    api: requests_mock.Mocker,
    clock: _Clock,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    status: int,
) -> None:
    monkeypatch.setenv("RUNTIME__HTTP_SHOW_ERROR_BODY", "true")
    leaked_body, leaked_query, leaked_reason = "secret-body", "secret-query", "secret-reason"
    api.get(_REPOS, json=[_REPO], headers=_next(f"?opaque={leaked_query}"))
    api.get(
        f"{_API}{_REPOS_PATH}?opaque={leaked_query}",
        complete_qs=True,
        status_code=status,
        json={"message": f"Resource inaccessible: {leaked_body}"},
        reason=leaked_reason,
    )

    with pytest.raises(
        ResourceExtractionError, match=rf"{_REPOS_PATH}: HTTP {status}, attempt 1/5"
    ) as failure:
        list(_repositories(max_retries=4))
    diagnostic = caplog.text + "".join(format_exception(failure.value))
    assert not any(
        secret in diagnostic for secret in (_PAT, leaked_body, leaked_query, leaked_reason)
    )
    assert [request.url for request in api.request_history] == [
        _REPOS,
        f"{_API}{_REPOS_PATH}?opaque={leaked_query}",
    ]
    assert clock.sleeps == []


@pytest.mark.parametrize(
    ("payload", "error"),
    [
        pytest.param({"json": {"id": 1}}, "expected an array", id="wrong-root"),
        pytest.param({"json": ["row"]}, "row id", id="wrong-row"),
        pytest.param({"json": [{"id": True}]}, "row id", id="boolean-id"),
        pytest.param({"text": "invalid JSON"}, "invalid JSON", id="malformed-json"),
        pytest.param(
            {"status_code": 201, "json": [_REPO]}, "expected HTTP 200", id="wrong-success-status"
        ),
    ],
)
def test_malformed_list_response_fails_instead_of_claiming_no_work(
    api: requests_mock.Mocker, clock: _Clock, payload: Dict[str, Any], error: str
) -> None:
    api.get(_REPOS, **payload)
    with pytest.raises(ResourceExtractionError, match=error):
        list(_repositories(max_retries=2))
    assert [request.url for request in api.request_history] == [_REPOS]
    assert clock.sleeps == []


@pytest.mark.parametrize(
    ("resource", "path", "payload", "error"),
    [
        pytest.param("commits", "/commits", [{"sha": 42}], "row sha", id="invalid-commit-sha"),
        pytest.param(
            "pull_requests", "/pulls", [{"id": "1"}], "row id", id="invalid-pull-request-id"
        ),
        pytest.param(
            "workflow_runs",
            "/actions/runs",
            {"total_count": 0, "jobs": []},
            "array at workflow_runs",
            id="missing-runs-selector",
        ),
    ],
)
def test_malformed_child_response_cannot_masquerade_as_no_work(
    api: requests_mock.Mocker, resource: str, path: str, payload: Any, error: str
) -> None:
    child_url = f"{_API}/repos/octo/fixture{path}"
    api.get(_REPOS, json=[_REPO])
    api.get(child_url, json=payload)
    source = github(org="octo", access_token=_PAT, max_retries=0).with_resources(resource)

    with pytest.raises(ResourceExtractionError, match=error) as failure:
        list(source)
    assert f"/repos/octo/fixture{path}: HTTP 200" in str(failure.value)
    assert [request.url.split("?", 1)[0] for request in api.request_history] == [
        f"{_API}{_REPOS_PATH}",
        child_url,
    ]


@pytest.mark.parametrize("key_mode", ["raw", "base64"])
def test_app_auth_is_lazy_reuses_and_refreshes_installation_tokens(
    api: requests_mock.Mocker,
    clock: _Clock,
    app_key: str,
    monkeypatch: pytest.MonkeyPatch,
    key_mode: str,
) -> None:
    from dlt.common.libs.jwt import jwt

    public_key = jwt.get_algorithm_by_name("RS256").prepare_key(app_key).public_key()
    app_jwts: List[Dict[str, Any]] = []
    tokens = [
        "first-opaque-installation-token",
        "second-opaque-installation-token",
        "third-opaque-installation-token",
    ]
    second = f"{_API}{_REPOS_PATH}?after=second"
    third = f"{_API}{_REPOS_PATH}?after=third"
    rows = [_REPO, {"id": 2, "full_name": "octo/second"}, {"id": 3, "full_name": "octo/third"}]

    def exchange(request: Any, context: Any) -> Dict[str, str]:
        assert request.headers["X-GitHub-Api-Version"] == "2022-11-28"
        assert request.headers["Accept"] == "application/vnd.github+json"
        prefix, signed = request.headers["Authorization"].split(" ", 1)
        assert prefix == "Bearer"
        claims = jwt.decode(
            signed,
            public_key,
            algorithms=["RS256"],
            options={"verify_exp": False, "verify_iat": False},
        )
        assert claims == {
            "iss": "fixture-app",
            "iat": int(clock.now) - 60,
            "exp": int(clock.now) + 540,
        }
        token = tokens[len(app_jwts)]
        app_jwts.append(claims)
        return {"token": token, "expires_at": _expiry(clock.now + 120)}

    def second_page(request: Any, context: Any) -> Any:
        assert request.headers["Authorization"] == f"Bearer {tokens[0]}"
        clock.now += 61
        return [rows[1]]

    monkeypatch.setenv("SOURCES__GITHUB__GHA_INSTALLATION_ID", "42")
    monkeypatch.setenv("SOURCES__GITHUB__GHA_CLIENT_ID", "fixture-app")
    monkeypatch.setenv(
        "SOURCES__GITHUB__GHA_PRIVATE_KEY_BASE64",
        "ignored-invalid-base64" if key_mode == "raw" else b64encode(app_key.encode()).decode(),
    )
    monkeypatch.setenv("SOURCES__GITHUB__CREDENTIALS__TOKEN", "unrelated-secret")
    api.post(_APP_EXCHANGE, status_code=201, json=exchange)
    api.get(_REPOS, complete_qs=True, json=[rows[0]], headers=_next(second))
    api.get(second, complete_qs=True, json=second_page, headers=_next(third))
    api.get(third, [{"status_code": 401, "json": {}}, {"json": [rows[2]]}], complete_qs=True)

    source = github(
        org="octo",
        auth_type="gha",
        gha_private_key=app_key if key_mode == "raw" else None,
        max_retries=1,
    ).with_resources("repositories")
    assert not api.request_history
    assert list(source) == rows
    assert [(request.method, request.url) for request in api.request_history] == [
        ("POST", _APP_EXCHANGE),
        ("GET", _REPOS),
        ("GET", second),
        ("POST", _APP_EXCHANGE),
        ("GET", third),
        ("POST", _APP_EXCHANGE),
        ("GET", third),
    ]
    assert [
        request.headers["Authorization"]
        for request in api.request_history
        if request.method == "GET"
    ] == [
        f"Bearer {tokens[0]}",
        f"Bearer {tokens[0]}",
        f"Bearer {tokens[1]}",
        f"Bearer {tokens[2]}",
    ]
    assert dlt.secrets.get("sources.github.credentials.token") == "unrelated-secret"
    assert clock.sleeps == []


@pytest.mark.parametrize("max_retries", [0, 4], ids=["budget-exhausted", "one-invalidation-only"])
def test_app_401_does_not_invalidate_twice_or_exceed_attempt_budget(
    api: requests_mock.Mocker, clock: _Clock, app_key: str, max_retries: int
) -> None:
    api.post(
        _APP_EXCHANGE,
        status_code=201,
        json={"token": "opaque", "expires_at": _expiry(clock.now + 120)},
    )
    api.get(_REPOS, status_code=401, json={"message": "invalid token"})
    source = github(
        org="octo",
        auth_type="gha",
        gha_client_id="fixture-app",
        gha_installation_id="42",
        gha_private_key=app_key,
        max_retries=max_retries,
    ).with_resources("repositories")

    attempts = 1 if max_retries == 0 else 2
    with pytest.raises(
        ResourceExtractionError, match=rf"HTTP 401, attempt {attempts}/{max_retries + 1}"
    ):
        list(source)
    assert [request.url for request in api.request_history] == [_APP_EXCHANGE, _REPOS] * attempts
    assert clock.sleeps == []


@pytest.mark.parametrize(
    ("status", "expiry", "error"),
    [
        pytest.param(200, _expiry(_START + 120), "expected HTTP 201", id="wrong-status"),
        pytest.param(
            201, "response-expiry-secret", "invalid App token or expires_at", id="invalid-expiry"
        ),
        pytest.param(
            201, _expiry(_START - 1), "invalid App token or expires_at", id="already-expired"
        ),
        pytest.param(403, _expiry(_START + 120), "HTTP 403", id="missing-permission"),
    ],
)
def test_app_exchange_failures_do_not_expose_credentials(
    api: requests_mock.Mocker,
    clock: _Clock,
    app_key: str,
    caplog: pytest.LogCaptureFixture,
    status: int,
    expiry: str,
    error: str,
) -> None:
    api.post(
        _APP_EXCHANGE,
        status_code=status,
        json={"token": "response-token-secret", "expires_at": expiry},
    )
    source = github(
        org="octo",
        auth_type="gha",
        gha_client_id="fixture-app",
        gha_installation_id="42",
        gha_private_key=app_key,
    ).with_resources("repositories")

    with pytest.raises(ResourceExtractionError, match=error) as failure:
        list(source)
    (request,) = api.request_history
    assert request.url == _APP_EXCHANGE and clock.sleeps == []
    diagnostic = caplog.text + "".join(format_exception(failure.value))
    assert not any(
        secret in diagnostic
        for secret in (
            app_key.strip(),
            request.headers["Authorization"],
            "response-token-secret",
            "response-expiry-secret",
        )
    )


def test_app_rejects_malformed_key_config_without_request(api: requests_mock.Mocker) -> None:
    with pytest.raises(DltException, match="gha_private_key_base64") as failure:
        github(
            org="octo",
            auth_type="gha",
            gha_client_id="fixture-app",
            gha_installation_id="42",
            gha_private_key_base64="%private-fixture-value%",
        )
    assert "private-fixture-value" not in str(failure.value)
    assert not api.request_history
