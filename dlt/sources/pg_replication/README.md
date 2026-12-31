# PostgreSQL replication

`pg_replication` loads tables from PostgreSQL 15+ using cdcx. Both the initial snapshot and logical replication are read as Arrow batches. dlt stores the resume position in pipeline state. In `merge` mode it applies changes by row identity, including deletes. `append` records change events; a key-only delete has NULL in columns PostgreSQL did not send.

## Run a pipeline

The replication extra installs cdcx from PyPI on Python 3.11 or newer. No separate PostgreSQL driver is needed.

```sh
pip install 'dlt-core[replication,duckdb]'
```

Enable `wal_level=logical`, grant replication and read permissions, and have a database owner provision a publication covering the selected tables. dlt does not manage the publication or change replica identities. cdcx can prepare a missing pgoutput slot; use a separate slot for each pipeline.

The source is named `pg_replication` and exposes a single dlt resource named `cdc`, independent of `slot_name`. Its checkpoint is stored under that resource name; destination table names are the database table names. Use `source.with_resource_names({"cdc": "orders"})` to explicitly rename it, for example in a multi-source pipeline. Renaming does not resume state saved under another resource name.

Set `SOURCES__PG_REPLICATION__CREDENTIALS` to your PostgreSQL connection URL through your environment or secret manager. For example, `postgresql://replicator:<password>@db.example.com:5432/sales`.

For Cloud SQL for PostgreSQL, set `cloud_sql` as well. The source starts a native cdcx loopback bridge for the primary database and replaces the URL host and port with the bridge endpoint; database username, password, and non-transport query options remain in your credentials. The worker must have Google Application Default Credentials with Cloud SQL Admin and login permissions, plus network access to the selected IP type.

```python
from dlt.sources.pg_replication import CloudSqlConfiguration, pg_replication

pipeline.run(
    pg_replication(
        schema_name="public",
        publication_name="orders_pub",
        slot_name="orders_slot",
        include_tables=["orders"],
        cloud_sql=CloudSqlConfiguration(
            instance="project:region:instance",
            ip_type="private",
        ),
    ),
    loader_file_format="parquet",
)
```

For IAM database authentication, set `iam_database_authentication=True`, omit the database password, and use the matching IAM database username. Cloud SQL logical decoding, publications, slots, and replication grants are still required. To offload snapshots to a separate Cloud SQL instance, set `snapshot_cloud_sql` as well as `snapshot_credentials` (or omit `snapshot_credentials` to reuse the primary credentials). The source keeps a bridge open for each configured instance and routes snapshot planning and reads through the snapshot bridge. Cloud SQL support requires cdcx `202612.23.0` or newer with `cdcx.cloud_sql.CloudSqlBridge`; the native bridge listens on loopback without client authentication, so run it only in a trusted worker or container namespace. Unsupported Cloud SQL instances with Common Name-only certificates, private service connect, or custom CA modes require Google's Cloud SQL Auth Proxy instead.

```python
import dlt
from dlt.sources.pg_replication import pg_replication

pipeline = dlt.pipeline("orders_replication", destination="duckdb")
pipeline.run(
    pg_replication(schema_name="public", publication_name="orders_pub", slot_name="orders_slot",
                   include_tables=["orders"]),
    loader_file_format="parquet",
)
```

- A table is merged by its row identity: an explicit `REPLICA IDENTITY USING INDEX`, or else its primary key. A table without one, including one with only `REPLICA IDENTITY FULL`, is loaded append-only whatever `write_disposition` is: its snapshot and every change cdcx reads are new rows. A table keeps how it is loaded until you load it again with `refresh="drop_sources"`: if a table loaded by its row identity loses it, the run fails. Indexed snapshot pages use ordinary reads without an exported snapshot. Changes that overlap the snapshot may be replayed; use `merge` to converge. A table without a row identity cannot converge and keeps such changes as duplicate rows.
- Discovery considers only tables in the configured publication and schema. It skips new tables with a warning if cdcx reports a table-level blocker, such as a publication row filter or a publication column list. It does not validate replication permissions. If a previously selected table is removed from the publication or becomes ineligible, the run fails without advancing its checkpoint unless you explicitly exclude it.
- To offload snapshots, pass `snapshot_credentials` for a physical standby of the primary. Add `snapshot_cloud_sql` when the standby is a Cloud SQL instance. cdcx waits up to `snapshot_position_wait` seconds for its WAL replay to reach the snapshot's starting position. Logical replication and catalog discovery still use the primary.
- PostgreSQL can omit unchanged TOAST values from an update. Set `REPLICA IDENTITY FULL` on tables that need the old values, accepting the extra WAL volume. If a non-delete row lacks a value, dlt fails without advancing its saved position instead of loading a false NULL.
- `reset=True` starts at the current WAL position and takes fresh snapshots if enabled. Merge does not erase older destination rows that are absent from a reset snapshot; use `refresh="drop_sources"` to rebuild the destination tables.
- `max_snapshot_chunks_per_run` splits initial snapshots across runs; run until `is_initial_snapshot_pending(pipeline)` is False. `reset` applies to every run it is passed to, so to reset a split snapshot pass `reset=True` to the first run only. Orchestrators that create the source for each run should reset with `refresh` instead.
- The previously stored WAL position is acknowledged on the next run, not as rows are extracted. Leaving `flush_slot=False` retains WAL; monitor slot lag and retention.

## Schedule with Airflow

Install the source and destination extras in Airflow (`dlt-core[replication,bigquery]` for this example). Use a persistent destination so workers can restore the last successful checkpoint. Keep the pipeline name, dataset, slot, and resource name stable across runs.

```python
import dlt
from airflow.decorators import dag
from pendulum import datetime

from dlt.helpers.airflow_helper import PipelineTasksGroup
from dlt.sources.pg_replication import pg_replication


@dag(schedule="*/5 * * * *", start_date=datetime(2025, 1, 1, tz="UTC"),
     catchup=False, max_active_runs=1)
def postgres_orders():
    tasks = PipelineTasksGroup("replicate_orders")
    pipeline = dlt.pipeline(
        "postgres_orders", destination="bigquery", dataset_name="postgres_orders"
    )
    tasks.add_run(
        pipeline,
        lambda: pg_replication(schema_name="public", publication_name="orders_pub",
                               slot_name="orders_slot", include_tables=["orders"]),
        loader_file_format="parquet",
    )


postgres_orders()
```

Pass a callable, not an already constructed source, so catalog discovery and credentials resolution happen on the worker, not while Airflow parses the DAG. `max_active_runs=1` keeps runs from competing for the slot. Do not share that slot with another pipeline.
