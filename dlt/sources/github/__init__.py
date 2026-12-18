from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, Iterator, List, Literal, Optional, Tuple, Union
from urllib.parse import quote

import dlt
from dlt.common import logger
from dlt.common.exceptions import DltException
from dlt.extract.items import DataItemWithMeta
from dlt.sources import DltResource
from dlt.sources.github.helpers import _GitHubClient
from dlt.sources.github.settings import DEFAULT_START_DATE


_Row = Dict[str, Any]
_SECOND = timedelta(seconds=1)
_COMMIT_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_RUN_LIMIT = 1000


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _timestamp(value: Any, context: str, *, allow_date: bool = False) -> datetime:
    try:
        if isinstance(value, str):
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if parsed.tzinfo is not None:
                return parsed.astimezone(timezone.utc)
            if allow_date and len(value) == 10:
                return parsed.replace(tzinfo=timezone.utc)
    except (ValueError, OverflowError):
        pass
    raise DltException(
        f"GitHub {context}: invalid timestamp (expected an ISO 8601 date or instant)"
    )


def _utc_string(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _repository_name(row: _Row, org: str) -> str:
    name = row.get("full_name")
    if isinstance(name, str):
        parts = name.split("/")
        if len(parts) == 2 and all(parts) and not any(part in (".", "..") for part in parts):
            return name
    raise DltException(f"GitHub repositories for {org}: invalid repository full_name")


def _repo_path(repo: str) -> str:
    return "/repos/" + quote(repo, safe="/")


@dataclass(frozen=True)
class _Checkpoint:
    resource: str
    key: str
    lower: datetime
    previous: Optional[datetime]

    @classmethod
    def for_repo(
        cls, repo: str, resource: str, start: datetime, lookback: timedelta
    ) -> "_Checkpoint":
        key = f"{repo}_{resource}"
        state = dlt.current.source_state().get("resources", {}).get(resource, {})
        checkpoints = state.get("checkpoints", {})
        previous = (
            _timestamp(checkpoints[key], f"{resource} checkpoint for {repo}", allow_date=True)
            if key in checkpoints
            else None
        )
        lower = start
        if previous is not None and previous - start > lookback:
            lower = previous - lookback
        return cls(resource, key, lower, previous)

    def advance(self, latest: Optional[datetime]) -> None:
        if (
            latest is None
            or latest < self.lower
            or (self.previous is not None and latest <= self.previous)
        ):
            return
        checkpoints = dlt.current.resource_state(self.resource).setdefault("checkpoints", {})
        current = checkpoints.get(self.key)
        # Repository discovery is mutable and may return a repository twice.
        if current is None or latest > _timestamp(
            current, f"checkpoint {self.key}", allow_date=True
        ):
            checkpoints[self.key] = _utc_string(latest)


_Run = Tuple[datetime, _Row]


@dataclass
class _RunProgress:
    checkpoint: _Checkpoint
    pending_batches: int = 0
    discovery_complete: bool = False
    latest: Optional[datetime] = None

    def finish_batch(self) -> None:
        self.pending_batches -= 1
        if self.discovery_complete and not self.pending_batches:
            self.checkpoint.advance(self.latest)

    def finish_discovery(self, latest: Optional[datetime]) -> None:
        self.latest = latest
        self.discovery_complete = True
        if not self.pending_batches:
            self.checkpoint.advance(latest)


@dataclass(frozen=True)
class _RunBatch:
    repo: str
    runs: Iterable[_Run]
    runs_progress: Optional[_RunProgress]
    jobs_progress: Optional[_RunProgress]


@dataclass(frozen=True)
class _RunComplete:
    latest: Optional[datetime]
    runs_progress: Optional[_RunProgress]
    jobs_progress: Optional[_RunProgress]


def _run_batches(
    client: _GitHubClient, repo: str, lower: datetime, upper: datetime
) -> Iterator[Iterable[_Run]]:
    """Yield complete sub-cap windows without depending on API result order."""
    if lower > upper:
        return
    path = f"{_repo_path(repo)}/actions/runs"
    # Split on the clock, not observed timestamps; a capped response hides records.
    pending = [(lower.replace(microsecond=0), upper)]
    while pending:
        start, end = pending.pop()
        interval = f"{_utc_string(start)}..{_utc_string(end)}"
        runs: Dict[int, _Run] = {}
        total = None
        observed = 0
        for rows, count in client.pages(
            path, {"per_page": 100, "created": interval}, selector="workflow_runs"
        ):
            if count is None:
                raise DltException(f"GitHub workflow_runs for {repo}: missing count in {interval}")
            observed += len(rows)
            if count >= _RUN_LIMIT or observed >= _RUN_LIMIT:
                if start == end:
                    raise DltException(
                        f"GitHub workflow_runs for {repo}: {interval} reached the 1000-result limit"
                        " and cannot be split further"
                    )
                midpoint = start + _SECOND * ((end - start) // _SECOND // 2)
                pending.append((start, midpoint))
                pending.append((midpoint + _SECOND, end))
                break
            if total is not None and total != count:
                raise DltException(
                    f"GitHub workflow_runs for {repo}: inconsistent count in {interval}"
                )
            total = count
            for run in rows:
                run_id = run["id"]
                created = _timestamp(run.get("created_at"), f"workflow run {run_id} in {repo}")
                if created.microsecond or not start <= created <= end:
                    raise DltException(
                        f"GitHub workflow run {run_id} in {repo}: timestamp outside or not aligned"
                        f" with interval {interval}"
                    )
                previous = runs.get(run_id)
                if previous is not None and previous[0] != created:
                    raise DltException(
                        f"GitHub workflow run {run_id} in {repo}: inconsistent timestamps in"
                        f" {interval}"
                    )
                runs[run_id] = (created, run)
        else:
            if total != len(runs):
                raise DltException(
                    f"GitHub workflow_runs for {repo}: inconsistent count in {interval}"
                    f" (reported {total}, received {len(runs)} distinct runs)"
                )
            if runs:
                yield runs.values()


@dlt.source(max_table_nesting=2)
def github(
    org: str = dlt.secrets.value,
    auth_type: Literal["pat", "gha"] = "pat",
    access_token: Optional[str] = dlt.secrets.value,
    gha_installation_id: Optional[str] = dlt.secrets.value,
    gha_client_id: Optional[str] = dlt.secrets.value,
    gha_private_key: Optional[str] = dlt.secrets.value,
    gha_private_key_base64: Optional[str] = dlt.secrets.value,
    start_date: str = DEFAULT_START_DATE,
    lookback_days: int = 1,
    max_retries: Optional[int] = None,
    initial_delay: Optional[float] = None,
    backoff_factor: Optional[float] = None,
    max_delay: Optional[float] = None,
) -> Iterable[DltResource]:
    """Load repositories, commits, pull requests, and Actions data for a GitHub organization.

    Args:
        org (str): GitHub organization name.
        auth_type (Literal["pat", "gha"]): Personal access token or GitHub App authentication.
        access_token (Optional[str]): Personal access token for `pat` authentication.
        gha_installation_id (Optional[str]): Installation ID for `gha` authentication.
        gha_client_id (Optional[str]): App client ID for `gha` authentication.
        gha_private_key (Optional[str]): App private key in PEM format; preferred over base64.
        gha_private_key_base64 (Optional[str]): Base64-encoded App private key in PEM format.
        start_date (str): Inclusive UTC start date or timestamp for incremental resources.
        lookback_days (int): Days to re-read before each repository's checkpoint.
        max_retries (Optional[int]): Retries after the first request attempt. Defaults to runtime settings.
        initial_delay (Optional[float]): Initial retry delay in seconds. Defaults to runtime settings.
        backoff_factor (Optional[float]): Exponential retry base. Defaults to two.
        max_delay (Optional[float]): Maximum acceptable delay in seconds. Defaults to runtime settings.

    Returns:
        Iterable[DltResource]: The five GitHub resources, with merge enabled.

    Raises:
        DltException: Configuration is invalid or selected data could not be extracted completely.
    """
    if lookback_days < 0:
        raise DltException("GitHub lookback_days must be nonnegative")
    start = _timestamp(start_date, "start_date", allow_date=True)
    lookback = timedelta(days=lookback_days)
    client = _GitHubClient(
        auth_type=auth_type,
        access_token=access_token,
        gha_installation_id=gha_installation_id,
        gha_client_id=gha_client_id,
        gha_private_key=gha_private_key,
        gha_private_key_base64=gha_private_key_base64,
        max_retries=max_retries,
        initial_delay=initial_delay,
        backoff_factor=backoff_factor,
        max_delay=max_delay,
    )

    @dlt.resource(write_disposition="merge", primary_key="id")
    def repositories() -> Iterator[DataItemWithMeta]:
        """Load repositories visible to the selected credentials."""
        cutoff = _utc_now().replace(microsecond=0) - _SECOND
        for rows, _ in client.pages(
            f"/orgs/{quote(org, safe='')}/repos",
            {"per_page": 100, "sort": "updated", "direction": "desc"},
        ):
            for row in rows:
                _repository_name(row, org)
            if rows:
                yield DataItemWithMeta(cutoff, rows)

    @dlt.transformer(data_from=repositories, primary_key="sha", write_disposition="merge")
    def commits(repositories: List[_Row]) -> Iterator[List[_Row]]:
        """Load default-branch commits incrementally for each repository."""
        for repository in repositories:
            repo = repository["full_name"]
            checkpoint = _Checkpoint.for_repo(repo, "commits", start, lookback)
            params: Dict[str, Any] = {"per_page": 100}
            since = checkpoint.lower.replace(microsecond=0)
            if since > _COMMIT_EPOCH:
                params["since"] = _utc_string(since - _SECOND)
            latest = None
            undated = False
            for rows, _ in client.pages(f"{_repo_path(repo)}/commits", params, key="sha"):
                eligible = None
                for index, row in enumerate(rows):
                    context = f"commits for {repo} (SHA {row['sha']})"
                    commit = row.get("commit")
                    if not isinstance(commit, dict) or "committer" not in commit:
                        raise DltException(f"GitHub {context}: invalid commit object")
                    committer = commit["committer"]
                    if committer is None:
                        undated = True
                        if eligible is not None:
                            eligible.append(row)
                        continue
                    if not isinstance(committer, dict):
                        raise DltException(f"GitHub {context}: invalid committer object")
                    changed = _timestamp(committer.get("date"), context)
                    if changed >= checkpoint.lower:
                        if eligible is not None:
                            eligible.append(row)
                        if latest is None or changed > latest:
                            latest = changed
                    elif eligible is None:
                        eligible = rows[:index]
                output = rows if eligible is None else eligible
                if output:
                    yield output
            if undated:
                logger.warning(f"GitHub commits for {repo}: checkpoint unchanged; null committer")
            else:
                checkpoint.advance(latest)

    @dlt.transformer(data_from=repositories)
    def _run_candidates(
        repositories: List[_Row], meta: datetime
    ) -> Iterator[Union[_RunBatch, _RunComplete]]:
        """Share run discovery without loading a helper table or coupling checkpoints."""
        selected = dlt.current.source().selected_resources
        for repository in repositories:
            repo = repository["full_name"]
            runs_progress = (
                _RunProgress(_Checkpoint.for_repo(repo, "workflow_runs", start, lookback))
                if "workflow_runs" in selected
                else None
            )
            jobs_progress = (
                _RunProgress(_Checkpoint.for_repo(repo, "workflow_jobs", start, lookback))
                if "workflow_jobs" in selected
                else None
            )
            progress = [p for p in (runs_progress, jobs_progress) if p is not None]
            lower = min(p.checkpoint.lower for p in progress)
            latest = None
            for runs in _run_batches(client, repo, lower, meta):
                newest = max(created for created, _ in runs)
                if latest is None or newest > latest:
                    latest = newest
                for consumer in progress:
                    consumer.pending_batches += 1
                yield _RunBatch(repo, runs, runs_progress, jobs_progress)
            yield _RunComplete(latest, runs_progress, jobs_progress)

    @dlt.transformer(data_from=_run_candidates, primary_key="id", write_disposition="merge")
    def workflow_runs(candidate: Union[_RunBatch, _RunComplete]) -> Iterator[List[_Row]]:
        """Load workflow runs incrementally for each repository."""
        progress = candidate.runs_progress
        if progress is None:
            return
        if isinstance(candidate, _RunComplete):
            progress.finish_discovery(candidate.latest)
        else:
            rows = [row for created, row in candidate.runs if created >= progress.checkpoint.lower]
            if rows:
                yield rows
            progress.finish_batch()

    @dlt.transformer(data_from=_run_candidates, primary_key="id", write_disposition="merge")
    def workflow_jobs(candidate: Union[_RunBatch, _RunComplete]) -> Iterator[List[_Row]]:
        """Load all attempts' jobs using an independent repository checkpoint."""
        progress = candidate.jobs_progress
        if progress is None:
            return
        if isinstance(candidate, _RunComplete):
            progress.finish_discovery(candidate.latest)
            return
        for created, run in candidate.runs:
            if created < progress.checkpoint.lower:
                continue
            run_id = run["id"]
            for rows, _ in client.pages(
                f"{_repo_path(candidate.repo)}/actions/runs/{run_id}/jobs",
                {"filter": "all", "per_page": 100},
                selector="jobs",
            ):
                for row in rows:
                    if row.get("run_id") != run_id:
                        raise DltException(
                            f"GitHub workflow_jobs for {candidate.repo} run {run_id}: invalid"
                            " run_id"
                        )
                if rows:
                    yield rows
        progress.finish_batch()

    @dlt.transformer(data_from=repositories, primary_key="id", write_disposition="merge")
    def pull_requests(repositories: List[_Row]) -> Iterator[List[_Row]]:
        """Load new and updated pull requests for each repository."""
        for repository in repositories:
            repo = repository["full_name"]
            checkpoint = _Checkpoint.for_repo(repo, "pull_requests", start, lookback)
            latest = previous = None
            descending = True
            for rows, _ in client.pages(
                f"{_repo_path(repo)}/pulls",
                {"per_page": 100, "state": "all", "sort": "updated", "direction": "desc"},
            ):
                eligible = None
                for index, row in enumerate(rows):
                    changed = _timestamp(
                        row.get("updated_at"), f"pull request {row['id']} in {repo}"
                    )
                    if previous is not None and changed > previous:
                        descending = False
                    previous = changed
                    if changed >= checkpoint.lower:
                        if eligible is not None:
                            eligible.append(row)
                        if latest is None or changed > latest:
                            latest = changed
                    elif eligible is None:
                        eligible = rows[:index]
                output = rows if eligible is None else eligible
                if output:
                    yield output
                if descending and eligible is not None:
                    break
            checkpoint.advance(latest)

    return [repositories, commits, workflow_runs, workflow_jobs, pull_requests]
