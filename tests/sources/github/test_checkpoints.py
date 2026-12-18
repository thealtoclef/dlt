from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

import pytest
from requests_mock import Mocker

import dlt
from dlt.common.utils import uniq_id
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.sources.github import github


API = "https://api.github.com"
REPOS = f"{API}/orgs/acme/repos"
A = f"{API}/repos/acme/a"
B = f"{API}/repos/acme/b"
DISCOVERY = [{"id": 1, "full_name": "acme/a"}, {"id": 2, "full_name": "acme/b"}]


@pytest.fixture
def pipeline(tmp_path: Path) -> dlt.Pipeline:
    name = uniq_id()
    return dlt.pipeline(
        pipeline_name=f"github_{name}",
        destination=dlt.destinations.duckdb(str(tmp_path / "github.duckdb")),
        pipelines_dir=str(tmp_path / "pipelines"),
        dataset_name=f"github_{name}",
    )


def test_default_branch_commits_keep_ties_and_advance_to_maximum(
    requests_mock: Mocker, pipeline: dlt.Pipeline
) -> None:
    with pipeline.managed_state() as state:
        state["sources"] = {
            "github": {
                "resources": {
                    "commits": {
                        "checkpoints": {
                            "acme/a_commits": "2026-01-03T10:00:00-02:00",
                            "acme/b_commits": "2026-01-07T12:00:00Z",
                        }
                    }
                }
            }
        }

    def commit(sha: str, date: str) -> Dict[str, Any]:
        return {"sha": sha, "commit": {"committer": {"date": date}}, "parents": []}

    requests_mock.get(REPOS, json=DISCOVERY)
    requests_mock.get(
        f"{A}/commits?per_page=100&since=2026-01-02T11%3A59%3A59Z",
        complete_qs=True,
        json=[commit("older", "2026-01-02T11:59:59Z"), commit("tie1", "2026-01-02T12:00:00Z")],
        headers={"Link": '</repositories/1/commits?page=2>; rel="next"'},
    )
    requests_mock.get(
        f"{API}/repositories/1/commits?page=2",
        complete_qs=True,
        json=[
            commit("tie2", "2026-01-02T13:00:00+01:00"),
            commit("new", "2026-01-06T14:00:00+02:00"),
        ],
    )
    requests_mock.get(
        f"{B}/commits?per_page=100&since=2026-01-06T11%3A59%3A59Z",
        complete_qs=True,
        json=[commit("b", "2026-01-06T12:00:00Z")],
    )
    pipeline.run(
        github(org="acme", access_token="fake", start_date="2026-01-01").with_resources("commits")
    )
    with pipeline.sql_client() as client:
        rows = client.execute_sql("SELECT sha FROM commits ORDER BY sha")
    assert rows == [("b",), ("new",), ("tie1",), ("tie2",)]
    assert pipeline.state["sources"]["github"]["resources"]["commits"]["checkpoints"] == {
        "acme/a_commits": "2026-01-06T12:00:00Z",
        "acme/b_commits": "2026-01-07T12:00:00Z",
    }
    assert requests_mock.call_count == 4


def test_null_committer_is_loaded_without_moving_checkpoint(
    requests_mock: Mocker, pipeline: dlt.Pipeline
) -> None:
    saved = "2026-01-01T00:00:00Z"
    with pipeline.managed_state() as state:
        state["sources"] = {
            "github": {"resources": {"commits": {"checkpoints": {"acme/a_commits": saved}}}}
        }
    requests_mock.get(REPOS, json=DISCOVERY[:1])
    requests_mock.get(
        f"{A}/commits?per_page=100&since=2025-12-31T23%3A59%3A59Z",
        complete_qs=True,
        json=[
            {"sha": "undated", "commit": {"committer": None, "message": "undated row"}},
            {"sha": "dated", "commit": {"committer": {"date": "2026-01-03T00:00:00Z"}}},
        ],
    )
    pipeline.run(
        github(org="acme", access_token="fake", start_date="2026-01-01").with_resources("commits")
    )
    with pipeline.sql_client() as client:
        rows = client.execute_sql("SELECT sha, commit__message FROM commits ORDER BY sha")
    assert rows == [("dated", None), ("undated", "undated row")]
    assert pipeline.state["sources"]["github"]["resources"]["commits"]["checkpoints"] == {
        "acme/a_commits": saved,
    }


def test_pull_requests_keep_equal_instants_and_stop_before_older_pages(
    requests_mock: Mocker, pipeline: dlt.Pipeline
) -> None:
    old_saved = "2026-01-03T00:00:00Z"
    with pipeline.managed_state() as state:
        state["sources"] = {
            "github": {
                "resources": {"pull_requests": {"checkpoints": {"acme/b_pull_requests": old_saved}}}
            }
        }
    requests_mock.get(REPOS, json=DISCOVERY)
    query = "per_page=100&state=all&sort=updated&direction=desc"
    requests_mock.get(
        f"{A}/pulls?{query}",
        complete_qs=True,
        json=[{"id": 2, "updated_at": "2026-01-01T01:00:00+01:00"}],
        headers={"Link": f'<{A}/pulls?page=2>; rel="next"'},
    )
    requests_mock.get(
        f"{A}/pulls?page=2",
        complete_qs=True,
        json=[
            {"id": 3, "updated_at": "2026-01-01T00:00:00Z"},
            {"id": 1, "updated_at": "2025-12-31T23:59:59Z"},
        ],
        headers={"Link": f'<{A}/pulls?page=3>; rel="next"'},
    )
    requests_mock.get(
        f"{B}/pulls?{query}",
        complete_qs=True,
        json=[{"id": 4, "updated_at": "2026-01-02T23:59:59Z"}],
        headers={"Link": f'<{B}/pulls?page=2>; rel="next"'},
    )
    for _ in range(2):
        pipeline.run(
            github(
                org="acme", access_token="fake", start_date="2026-01-01", lookback_days=0
            ).with_resources("pull_requests")
        )
    with pipeline.sql_client() as client:
        rows = client.execute_sql("SELECT id FROM pull_requests ORDER BY id")
    assert rows == [(2,), (3,)]
    assert pipeline.state["sources"]["github"]["resources"]["pull_requests"]["checkpoints"] == {
        "acme/a_pull_requests": "2026-01-01T00:00:00Z",
        "acme/b_pull_requests": old_saved,
    }
    assert requests_mock.call_count == 8


def test_pull_requests_do_not_early_exit_after_observed_sort_violation(
    requests_mock: Mocker,
) -> None:
    requests_mock.get(REPOS, json=DISCOVERY[:1])
    requests_mock.get(
        f"{A}/pulls?per_page=100&state=all&sort=updated&direction=desc",
        complete_qs=True,
        json=[
            {"id": 1, "updated_at": "2025-12-31T00:00:00Z"},
            {"id": 2, "updated_at": "2026-01-01T00:00:00Z"},
        ],
        headers={"Link": f'<{A}/pulls?page=2>; rel="next"'},
    )
    requests_mock.get(
        f"{A}/pulls?page=2",
        complete_qs=True,
        json=[{"id": 3, "updated_at": "2026-01-02T00:00:00Z"}],
    )
    data = list(
        github(org="acme", access_token="fake", start_date="2026-01-01T00:00:00Z").with_resources(
            "pull_requests"
        )
    )
    assert [row["id"] for row in data] == [2, 3]
    assert requests_mock.call_count == 3


@pytest.mark.parametrize(
    "status", [404, 409], ids=["permissions-or-missing", "unverified-conflict"]
)
def test_failed_repository_commit_does_not_publish_earlier_repo(
    requests_mock: Mocker, pipeline: dlt.Pipeline, status: int
) -> None:
    requests_mock.get(REPOS, json=DISCOVERY)
    requests_mock.get(
        f"{A}/commits",
        json=[{"sha": "new", "commit": {"committer": {"date": "2026-01-02T00:00:00Z"}}}],
    )
    requests_mock.get(f"{B}/commits", status_code=status, json={"message": "unexpected failure"})
    source = github(org="acme", access_token="fake").with_resources("commits")
    before = pipeline.state.get("sources", {})
    with pytest.raises(PipelineStepFailed, match=rf"(acme/b.*{status}|{status}.*acme/b)"):
        pipeline.extract(source)
    assert pipeline.state.get("sources", {}) == before
    assert pipeline.list_extracted_load_packages() == []
    assert requests_mock.call_count == 3


def test_jobs_only_refresh_preserves_runs_table_and_checkpoint(
    requests_mock: Mocker, pipeline: dlt.Pipeline, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "dlt.sources.github._utc_now", lambda: datetime(2026, 1, 5, tzinfo=timezone.utc)
    )
    requests_mock.get(REPOS, json=DISCOVERY[:1])
    requests_mock.get(
        f"{A}/actions/runs",
        json={"total_count": 1, "workflow_runs": [{"id": 4, "created_at": "2026-01-02T00:00:00Z"}]},
    )
    jobs_url = f"{A}/actions/runs/4/jobs"
    requests_mock.get(
        jobs_url,
        json={"jobs": [{"id": 41, "run_id": 4, "steps": [{"number": 1, "name": "build"}]}]},
    )

    def source(*resources: str) -> dlt.sources.DltSource:
        return github(org="acme", access_token="fake", start_date="2026-01-01").with_resources(
            *resources
        )

    pipeline.run(source("repositories", "workflow_runs", "workflow_jobs"))
    requests_mock.get(
        jobs_url, json={"jobs": [{"id": 42, "run_id": 4, "steps": [{"number": 2, "name": "test"}]}]}
    )
    pipeline.run(source("workflow_jobs"), refresh="drop_resources")

    with pipeline.sql_client() as client:
        assert client.execute_sql("SELECT id FROM workflow_runs") == [(4,)]
        assert client.execute_sql("SELECT id FROM workflow_jobs") == [(42,)]
        assert client.execute_sql("SELECT name FROM workflow_jobs__steps") == [("test",)]
    state = pipeline.state["sources"]["github"]["resources"]
    assert state["workflow_runs"]["checkpoints"] == {"acme/a_workflow_runs": "2026-01-02T00:00:00Z"}
