from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Sequence, Set, Tuple
from urllib.parse import parse_qs, urlencode, urlsplit

import pytest
import requests_mock

import dlt
from dlt.common.utils import uniq_id
from dlt.extract.exceptions import ResourceExtractionError
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.sources import DltSource
from dlt.sources.github import github

from tests.pipeline.utils import assert_load_info, load_table_counts


_START = datetime(2024, 1, 1, tzinfo=timezone.utc)
_DAY = 86_400
_ONE = "octo/one"
_TWO = "octo/two"
_RUNS = "workflow_runs"
_JOBS = "workflow_jobs"
_WITHOUT_JOBS = ("repositories", "commits", _RUNS, "pull_requests")
_Row = Dict[str, Any]
_Request = Tuple[str, str, int]


def _time(seconds: int) -> datetime:
    return _START + timedelta(seconds=seconds)


def _stamp(seconds: int) -> str:
    return _time(seconds).isoformat().replace("+00:00", "Z")


def _window(lower: int, upper: int) -> str:
    return f"{_stamp(lower)}..{_stamp(upper)}"


def _run(run_id: int, second: int, name: str = "CI") -> _Row:
    return {"id": run_id, "created_at": _stamp(second), "name": name, "status": "completed"}


def _job(job_id: int, run_id: int, attempt: int = 1) -> _Row:
    return {"id": job_id, "run_id": run_id, "run_attempt": attempt, "name": "test"}


def _source(*resources: str, lookback_days: int = 0) -> DltSource:
    return github(
        org="octo",
        access_token="fixture-pat",
        start_date="2024-01-01",
        lookback_days=lookback_days,
        max_retries=0,
    ).with_resources(*resources)


class _ActionsAPI:
    def __init__(self) -> None:
        self.now = _time(101) + timedelta(microseconds=500_000)
        self.runs: Dict[str, List[_Row]] = {_ONE: []}
        self.jobs: Dict[int, List[_Row]] = {}
        self.run_requests: List[_Request] = []
        self.job_requests: List[Tuple[int, int]] = []
        self.run_pages: Dict[_Request, _Row] = {}
        self.failures: Set[_Request] = set()
        self.capped_count: Optional[int] = None
        self.omit_capped_links = False

    def reset_requests(self) -> None:
        self.run_requests.clear()
        self.job_requests.clear()

    def respond(self, request, context) -> Any:
        parsed = urlsplit(request.url)
        query = parse_qs(parsed.query)
        assert parsed.netloc == "api.github.com"
        assert query["per_page"] == ["100"]
        page = int(query.get("page", ["1"])[0])
        path = parsed.path
        if path == "/orgs/octo/repos":
            return [{"full_name": repo, "id": i} for i, repo in enumerate(self.runs, 1)]
        _, root, org, repo, *endpoint = path.split("/")
        full_name = f"{org}/{repo}"
        assert root == "repos" and full_name in self.runs
        if endpoint in (["commits"], ["pulls"]):
            return []

        suppress_link = False
        if endpoint == ["actions", "runs"]:
            (interval,) = query["created"]
            self.run_requests.append((full_name, interval, page))
            assert len(self.run_requests) <= 24, "unbounded Actions requests"
            lower, upper = interval.split("..")
            for stamp in (lower, upper):
                assert len(stamp) == 20 and stamp.endswith("Z"), interval
            assert lower <= upper
            start, end = (datetime.fromisoformat(s.replace("Z", "+00:00")) for s in (lower, upper))
            rows = [
                row
                for row in self.runs[full_name]
                if start <= datetime.fromisoformat(row["created_at"].replace("Z", "+00:00")) <= end
            ]
            count = len(rows)
            if count >= 1000:
                suppress_link = self.omit_capped_links
                if self.capped_count is not None:
                    count = self.capped_count
            rows = rows[:1000]
            selector = "workflow_runs"
        else:
            assert endpoint[:2] == ["actions", "runs"] and endpoint[3:] == ["jobs"]
            assert query["filter"] == ["all"]
            run_id = int(endpoint[2])
            self.job_requests.append((run_id, page))
            rows = self.jobs.get(run_id, [])
            count = len(rows)
            interval = ""
            selector = "jobs"

        if (path, interval, page) in self.failures:
            context.status_code = 503
            return {"message": "Service unavailable"}

        if not suppress_link and page * 100 < len(rows):
            next_query = {**query, "page": [str(page + 1)]}
            next_url = f"{path}?{urlencode(next_query, doseq=True)}"
            context.headers["Link"] = f'<{next_url}>; rel="next"'
        payload = {"total_count": count, selector: rows[(page - 1) * 100 : page * 100]}
        if selector == "workflow_runs":
            return self.run_pages.get((full_name, interval, page), payload)
        return payload


@pytest.fixture
def actions_api(monkeypatch: pytest.MonkeyPatch) -> Iterator[_ActionsAPI]:
    api = _ActionsAPI()
    monkeypatch.setattr("dlt.sources.github._utc_now", lambda: api.now)
    with requests_mock.Mocker() as mock:
        mock.get(requests_mock.ANY, json=api.respond)
        yield api


@pytest.fixture
def actions_pipeline(tmp_path: Path) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name=f"github_actions_{uniq_id(6)}",
        pipelines_dir=str(tmp_path / "pipelines"),
        destination=dlt.destinations.duckdb(str(tmp_path / "actions.duckdb")),
        dataset_name="github_actions",
    )


def _resource_states(pipeline: dlt.Pipeline) -> Dict[str, _Row]:
    return pipeline.state.get("sources", {}).get("github", {}).get("resources", {})


def _query(pipeline: dlt.Pipeline, sql: str) -> Sequence[Sequence[Any]]:
    with pipeline.sql_client() as client:
        return client.execute_sql(sql)


@pytest.mark.parametrize(
    "count,capped_count,omit_capped_links,root_pages",
    [
        pytest.param(0, None, False, 1, id="empty"),
        pytest.param(999, None, False, 10, id="999-with-links"),
        pytest.param(1000, None, False, 1, id="1000-reported-with-links"),
        pytest.param(1001, 1000, True, 1, id="1001-clipped-without-links"),
        pytest.param(1001, 999, False, 10, id="1000-observed-without-next-link"),
    ],
)
def test_actions_windows_cover_capped_ranges(
    actions_api: _ActionsAPI,
    count: int,
    capped_count: Optional[int],
    omit_capped_links: bool,
    root_pages: int,
) -> None:
    actions_api.now = _time(8) + timedelta(microseconds=700_000)
    actions_api.capped_count = capped_count
    actions_api.omit_capped_links = omit_capped_links
    # Ties on both sides of the split must survive; the current second must never be fetched.
    rows = [_run(i, (7, 4, 3, 0)[i % 4]) for i in range(1, count + 1)]
    rows.sort(key=lambda row: row["created_at"], reverse=True)
    actions_api.runs[_ONE] = [_run(50_000, 8), *rows]

    actual = list(_source(_RUNS))

    assert sorted(actual, key=lambda row: row["id"]) == sorted(rows, key=lambda row: row["id"])
    requests_by_window = Counter(interval for _, interval, _ in actions_api.run_requests)
    assert requests_by_window == (
        {_window(0, 7): root_pages, _window(0, 3): 5, _window(4, 7): 5 + (count == 1001)}
        if count >= 1000
        else {_window(0, 7): root_pages}
    )


def test_actions_uses_one_completed_second_ceiling_for_all_repositories(
    actions_api: _ActionsAPI, monkeypatch: pytest.MonkeyPatch
) -> None:
    def advancing_clock() -> datetime:
        return _time(8 if not actions_api.run_requests else 80) + timedelta(microseconds=900_000)

    monkeypatch.setattr("dlt.sources.github._utc_now", advancing_clock)
    actions_api.runs = {_ONE: [_run(1, 7), _run(2, 8)], _TWO: [_run(3, 7), _run(4, 8)]}

    assert sorted(row["id"] for row in _source(_RUNS)) == [1, 3]
    assert actions_api.run_requests == [(_ONE, _window(0, 7), 1), (_TWO, _window(0, 7), 1)]


@pytest.mark.parametrize(
    "reported,duplicate_second,include_last_id,error",
    [
        pytest.param(101, 4, True, None, id="consistent-duplicate"),
        pytest.param(101, 5, True, "inconsistent timestamps", id="duplicate-id-different-second"),
        pytest.param(102, 4, True, "inconsistent count", id="changed-count-across-pages"),
        pytest.param(101, 4, False, "inconsistent count", id="missing-distinct-run"),
    ],
)
def test_actions_repeated_ids_must_prove_coverage_before_job_fanout(
    actions_api: _ActionsAPI,
    reported: int,
    duplicate_second: int,
    include_last_id: bool,
    error: Optional[str],
) -> None:
    rows = [_run(i, 4) for i in range(1, 102)]
    actions_api.runs[_ONE] = rows
    final_page = [_run(100, duplicate_second)]
    if include_last_id:
        final_page.append(rows[-1])
    actions_api.run_pages[(_ONE, _window(0, 100), 2)] = {
        "total_count": reported,
        "workflow_runs": final_page,
    }
    raw_job = {**_job(1, 100, attempt=2), "steps": [{"number": 1, "name": "Build"}]}
    actions_api.jobs[100] = [raw_job]

    if error:
        with pytest.raises(ResourceExtractionError, match=error):
            list(_source(_JOBS))
        assert not actions_api.job_requests
    else:
        assert list(_source(_JOBS)) == [raw_job]
        assert Counter(actions_api.job_requests) == {(row["id"], 1): 1 for row in rows}
    assert actions_api.run_requests == [(_ONE, _window(0, 100), page) for page in (1, 2)]


@pytest.mark.parametrize(
    "metadata,created_at,error",
    [
        pytest.param({}, _stamp(0), "count", id="missing-count"),
        pytest.param({"total_count": True}, _stamp(0), "count", id="boolean-count"),
        pytest.param({"total_count": 1.0}, _stamp(0), "count", id="fractional-type-count"),
        pytest.param({"total_count": 1}, "2024-01-01T00:00:00.100Z", "interval", id="subsecond"),
        pytest.param({"total_count": 1}, _stamp(1), "interval", id="out-of-range"),
        pytest.param({"total_count": 1000}, _stamp(0), "1000", id="saturated-single-second"),
    ],
)
def test_actions_rejects_unprovable_single_second_coverage(
    actions_api: _ActionsAPI, metadata: _Row, created_at: str, error: str
) -> None:
    actions_api.now = _time(1)
    actions_api.run_pages[(_ONE, _window(0, 0), 1)] = {
        **metadata,
        "workflow_runs": [{**_run(1, 0), "created_at": created_at}],
    }

    with pytest.raises(ResourceExtractionError, match=error) as failure:
        list(_source(_RUNS))
    assert _ONE in str(failure.value)
    assert actions_api.run_requests == [(_ONE, _window(0, 0), 1)]


def test_actions_jobs_catch_up_independently_and_share_discovery_when_enabled(
    actions_api: _ActionsAPI, actions_pipeline: dlt.Pipeline
) -> None:
    api, pipeline = actions_api, actions_pipeline
    api.runs[_ONE] = [_run(1, 10), _run(2, 20)]
    for latest in (20, 30):
        if latest == 30:
            api.runs[_ONE].insert(0, _run(3, 30))
        assert_load_info(pipeline.run(_source(*_WITHOUT_JOBS)))
        assert _resource_states(pipeline)[_RUNS]["checkpoints"] == {
            f"{_ONE}_{_RUNS}": _stamp(latest)
        }
        assert _JOBS not in _resource_states(pipeline)
    assert api.run_requests == [(_ONE, _window(0, 100), 1), (_ONE, _window(20, 100), 1)]
    assert not api.job_requests
    assert load_table_counts(pipeline) == {"repositories": 1, _RUNS: 3}

    # Jobs adoption must start at start_date, not the existing runs watermark.
    api.reset_requests()
    api.runs[_ONE].append(_run(4, 40))
    api.jobs = {i: [_job(100 + i, i)] for i in range(1, 5)}
    assert_load_info(pipeline.run(_source(_JOBS)))
    assert api.run_requests == [(_ONE, _window(0, 100), 1)]
    assert Counter(api.job_requests) == {(i, 1): 1 for i in range(1, 5)}
    assert _resource_states(pipeline)[_RUNS]["checkpoints"] == {f"{_ONE}_{_RUNS}": _stamp(30)}
    assert _resource_states(pipeline)[_JOBS]["checkpoints"] == {f"{_ONE}_{_JOBS}": _stamp(40)}
    assert _query(pipeline, "SELECT id FROM workflow_runs ORDER BY id") == [(1,), (2,), (3,)]

    # Another runs-only load can move past both newly discovered and old, completed runs.
    api.reset_requests()
    api.runs[_ONE] = [_run(6, 60), _run(3, 30), _run(5, 50)]
    assert_load_info(pipeline.run(_source(*_WITHOUT_JOBS)))
    assert api.run_requests == [(_ONE, _window(30, 100), 1)]
    assert not api.job_requests
    assert _resource_states(pipeline)[_JOBS]["checkpoints"] == {f"{_ONE}_{_JOBS}": _stamp(40)}

    # Re-enabling jobs must resume from its own cursor and not write older run rows.
    api.reset_requests()
    api.runs[_ONE] = [
        _run(1, 10),
        _run(4, 40),
        _run(5, 50, "not a runs update"),
        _run(6, 60),
        _run(7, 70),
    ]
    api.jobs[1].append(_job(201, 1, attempt=2))
    api.jobs[4].append(_job(204, 4, attempt=2))
    api.jobs.update({i: [_job(100 + i, i)] for i in range(5, 8)})
    assert_load_info(pipeline.run(_source(_RUNS, _JOBS)))
    assert api.run_requests == [(_ONE, _window(40, 100), 1)]
    assert Counter(api.job_requests) == {(i, 1): 1 for i in range(4, 8)}
    assert _query(pipeline, "SELECT id, name FROM workflow_runs ORDER BY id") == [
        (i, "CI") for i in (1, 2, 3, 5, 6, 7)
    ]
    assert _query(pipeline, "SELECT id, run_id, run_attempt FROM workflow_jobs ORDER BY id") == [
        *((100 + i, i, 1) for i in range(1, 8)),
        (204, 4, 2),
    ]
    assert load_table_counts(pipeline) == {"repositories": 1, _RUNS: 6, _JOBS: 8}
    for resource in (_RUNS, _JOBS):
        assert _resource_states(pipeline)[resource]["checkpoints"] == {
            f"{_ONE}_{resource}": _stamp(70)
        }
    for resource, expected in [
        (_RUNS, {"id", "created_at", "name", "status"}),
        (_JOBS, {"id", "run_id", "run_attempt", "name"}),
    ]:
        columns = pipeline.default_schema.tables[resource]["columns"]
        assert {name for name in columns if not name.startswith("_dlt_")} == expected
        assert columns["id"]["primary_key"]

    api.reset_requests()
    api.runs[_ONE] = []
    baseline = _resource_states(pipeline)
    pipeline.run(_source(_RUNS, _JOBS))
    assert api.run_requests == [(_ONE, _window(70, 100), 1)]
    assert not api.job_requests
    assert _resource_states(pipeline) == baseline
    assert load_table_counts(pipeline) == {"repositories": 1, _RUNS: 6, _JOBS: 8}


def _assert_rollback(
    pipeline: dlt.Pipeline, source: DltSource, match: str, states: Dict[str, _Row]
) -> None:
    with pytest.raises(PipelineStepFailed, match=match) as failure:
        pipeline.run(source)
    assert failure.value.step == "extract"
    restored = dlt.attach(
        pipeline.pipeline_name,
        pipelines_dir=pipeline.pipelines_dir,
        destination=pipeline.destination,
    )
    assert _resource_states(restored) == states
    assert not restored.has_pending_data


def test_actions_rolls_back_failed_later_job_page_and_retries_all_attempts(
    actions_api: _ActionsAPI, actions_pipeline: dlt.Pipeline
) -> None:
    api, pipeline = actions_api, actions_pipeline
    first, missed, latest = _DAY + 10, _DAY + 20, 3 * _DAY + 30
    api.now = _time(latest + 1)
    api.runs[_ONE] = [_run(1, first)]
    api.jobs[1] = [_job(1, 1)]
    assert_load_info(pipeline.run(_source(_RUNS, _JOBS, lookback_days=1)))
    baseline = _resource_states(pipeline)

    api.reset_requests()
    api.runs[_ONE] = [_run(3, latest), _run(2, missed), _run(1, first)]
    api.jobs[3] = [_job(3, 3)]
    api.jobs[2] = [_job(100 + i, 2, attempt=1 + i // 100) for i in range(101)]
    api.failures = {(f"/repos/{_ONE}/actions/runs/2/jobs", "", 2)}
    _assert_rollback(pipeline, _source(_RUNS, _JOBS, lookback_days=1), "runs/2/jobs", baseline)
    assert api.job_requests == [(3, 1), (2, 1), (2, 2)]
    assert _query(pipeline, "SELECT id FROM workflow_runs") == [(1,)]
    assert _query(pipeline, "SELECT id FROM workflow_jobs") == [(1,)]

    # The missed run would be outside the lookback of an incorrectly advanced cursor.
    api.reset_requests()
    api.now += timedelta(days=2)
    api.failures.clear()
    assert_load_info(pipeline.run(_source(_RUNS, _JOBS, lookback_days=1)))
    assert api.run_requests == [(_ONE, _window(10, latest + 2 * _DAY), 1)]
    assert api.job_requests == [(3, 1), (2, 1), (2, 2), (1, 1)]
    assert _query(pipeline, "SELECT id FROM workflow_runs ORDER BY id") == [(1,), (2,), (3,)]
    assert _query(pipeline, "SELECT id, run_attempt FROM workflow_jobs ORDER BY id") == [
        (1, 1),
        (3, 1),
        *((100 + i, 1 + i // 100) for i in range(101)),
    ]
    for resource in (_RUNS, _JOBS):
        assert _resource_states(pipeline)[resource]["checkpoints"] == {
            f"{_ONE}_{resource}": _stamp(latest)
        }


@pytest.mark.parametrize("failure", ["later-repository", "older-subrange"])
def test_actions_rolls_back_preceding_successful_runs(
    actions_api: _ActionsAPI, actions_pipeline: dlt.Pipeline, failure: str
) -> None:
    api, pipeline = actions_api, actions_pipeline
    api.now = _time(9)
    api.runs[_ONE] = [_run(1, 1)]
    if failure == "later-repository":
        api.runs[_TWO] = [_run(2, 2)]
    assert_load_info(pipeline.run(_source(_RUNS)))
    baseline = _resource_states(pipeline)
    baseline_ids = _query(pipeline, "SELECT id FROM workflow_runs ORDER BY id")
    api.reset_requests()

    if failure == "later-repository":
        api.runs[_ONE].append(_run(3, 3))
        api.failures = {(f"/repos/{_TWO}/actions/runs", _window(2, 8), 1)}
        expected_requests = [(_ONE, _window(1, 8), 1), (_TWO, _window(2, 8), 1)]
    else:
        api.runs[_ONE] += [_run(i, 5 if i <= 501 else 3) for i in range(2, 1002)]
        api.failures = {(f"/repos/{_ONE}/actions/runs", _window(1, 4), 1)}
        expected_requests = [
            (_ONE, _window(1, 8), 1),
            *((_ONE, _window(5, 8), page) for page in range(1, 6)),
            (_ONE, _window(1, 4), 1),
        ]
    _assert_rollback(pipeline, _source(_RUNS), "/actions/runs", baseline)
    assert api.run_requests == expected_requests
    assert _query(pipeline, "SELECT id FROM workflow_runs ORDER BY id") == baseline_ids
