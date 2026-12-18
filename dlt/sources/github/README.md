# GitHub organization source

`dlt.sources.github.github` loads repositories visible to your GitHub credentials and their data. This is not the [dltHub verified GitHub source](https://dlthub.com/docs/dlt-ecosystem/verified-sources/github) installed by `dlt init github`: that source focuses on repository issues, reactions, and events.

| Resource | Scope | Merge key |
| --- | --- | --- |
| `repositories` | Repositories visible in the organization | `id` |
| `commits` | Commits on each repository's default branch | `sha` |
| `workflow_runs` | GitHub Actions runs | `id` |
| `workflow_jobs` | Jobs from all attempts of selected Actions runs | `id` |
| `pull_requests` | Open and closed pull requests | `id` |

```python
import dlt
from dlt.sources.github import github

pipeline = dlt.pipeline(pipeline_name="github_org", destination="duckdb")
pipeline.run(
    github(org="my-org", start_date="2026-01-01").with_resources(
        "repositories", "commits", "workflow_runs", "pull_requests"
    )
)
```

Select `workflow_jobs` to load jobs. Runs are discovered even when `workflow_jobs` is selected alone; that does not load or advance the `workflow_runs` table. The first jobs extract can be expensive because it starts at `start_date`, not at the runs checkpoint.

## Authentication

For a personal access token, set `SOURCES__GITHUB__ACCESS_TOKEN` or use `[sources.github]` in `.dlt/secrets.toml`. For a GitHub App, install the `github` extra and set `auth_type = "gha"`, `gha_installation_id`, `gha_client_id`, and either `gha_private_key` or `gha_private_key_base64` under `[sources.github]`. If both keys are set, the PEM value takes precedence. For private repositories, grant the App read access to Metadata plus Contents, Pull requests, and Actions as needed by the selected resources.

## Progress and limits

- Each incremental resource tracks progress per repository. `start_date` is an inclusive UTC lower bound; a date without a time means midnight UTC. `lookback_days` (default: `1`) re-reads recent data and merges it by the keys above. Lowering `start_date` does not rewind saved checkpoints.
- Workflow polling selects runs by creation time. A rerun or job update outside the selected lookback can be missed. Use a scoped replay to reconcile older changes; do not reset the existing destination tables to backfill them.
- Requests are serial. Omitted retry settings inherit dlt's runtime attempt count, initial delay, and maximum delay; explicit `max_retries` counts retries after the first attempt. `backoff_factor` sets the exponent base (default: `2`). If GitHub's rate-limit wait exceeds the configured maximum, extraction fails and reports when another request is allowed.
- Unexpected API errors or Actions intervals that cannot be fetched completely fail extraction without committing new progress. Review the endpoint and repository in the error; a `404` can indicate missing permissions, not an empty repository.
