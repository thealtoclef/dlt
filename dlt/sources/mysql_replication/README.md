# MySQL replication

`mysql_replication` loads tables from MySQL 8.4 LTS or 9.7 LTS using cdcx. Both snapshots and binlog changes are read as Arrow batches. dlt stores the binlog file position or GTID set in pipeline state. `merge` applies changes by row identity, including deletes; `append` records change events.

## Run a pipeline

The replication extra installs cdcx from PyPI on Python 3.11 or newer. No separate MySQL driver is needed.

```sh
pip install 'dlt-core[replication,duckdb]'
```

The source requires a row-based binlog with full row images, plus `SELECT`, `REPLICATION SLAVE` and `REPLICATION CLIENT` privileges. `server_id` is optional: when omitted, dlt derives a stable unsigned 32-bit value from `schema_name`. Set it explicitly when multiple readers read the same database on one server, or to avoid the server's own ID.

The source is named `mysql_replication` and exposes a single dlt resource named `cdc`, independent of `server_id`. Its checkpoint is stored under that resource name; destination table names are the database table names. Use `source.with_resource_names({"cdc": "orders"})` to explicitly rename it, for example in a multi-source pipeline. Renaming does not resume state saved under another resource name.

Set `SOURCES__MYSQL_REPLICATION__CREDENTIALS` to your MySQL connection URL through your environment or secret manager. For example, `mysql://replicator:<password>@db.example.com:3306/sales`.

For Cloud SQL for MySQL, set `cloud_sql` as well. The source starts a native cdcx loopback bridge and replaces the URL host and port with the bridge endpoint; database username, password, and non-transport query options remain in your credentials. The worker must have Google Application Default Credentials with Cloud SQL Admin and login permissions, plus network access to the selected IP type.

```python
from dlt.sources.mysql_replication import CloudSqlConfiguration, mysql_replication

pipeline.run(
    mysql_replication(
        schema_name="sales",
        server_id=123456,
        include_tables=["orders"],
        cloud_sql=CloudSqlConfiguration(
            instance="project:region:instance",
            ip_type="private",
        ),
    ),
    loader_file_format="parquet",
)
```

For IAM database authentication, set `iam_database_authentication=True`, omit the database password, and use the matching IAM database username. The normal MySQL binlog, replication grants, and unique `server_id` requirements still apply. Cloud SQL support requires cdcx `202612.23.0` or newer with `cdcx.cloud_sql.CloudSqlBridge`; the native bridge listens on loopback without client authentication, so run it only in a trusted worker or container namespace. Unsupported Cloud SQL instances with Common Name-only certificates, private service connect, or custom CA modes require Google's Cloud SQL Auth Proxy instead.

```python
import dlt
from dlt.sources.mysql_replication import mysql_replication

pipeline = dlt.pipeline("orders_replication", destination="duckdb")
pipeline.run(
    mysql_replication(schema_name="sales", server_id=123456, include_tables=["orders"]),
    loader_file_format="parquet",
)
```

- A table is merged by its row identity: its primary key, or else a unique index on whole, stored, non-null columns. A table without one is loaded append-only whatever `write_disposition` is: its snapshot and every change, including deletes marked by `_dlt_deleted_ts`, are new rows, and replayed changes or changes that overlap the snapshot load as duplicate rows. A table keeps how it is loaded until you load it again with `refresh="drop_sources"`: if a table loaded by its row identity loses it, the run fails. If a previously selected table disappears, the run fails unless you explicitly exclude it. Discovery does not validate the binlog or replication permissions.
- New or reset runs use file positions by default. Set `position_kind="gtid"` on a server with `gtid_mode=ON` to use GTID positions instead. Resumes use the saved format regardless of this setting.
- XA changes load on commit, not on prepare, and rolled-back changes never load. An unresolved prepare can hold back the resume position and defer snapshots for newly added tables. With file positions, intervening committed changes may be replayed; use `merge` to avoid duplicate destination rows.
- cdcx fails on schema transitions where the old row layout cannot be recovered, such as unread rows written before a column was dropped. dlt does not advance the saved position on a failed read.
- `reset=True` takes fresh snapshots from the current binlog position if snapshots are enabled. Merge does not erase destination rows absent from a reset snapshot; use `refresh="drop_sources"` to rebuild the destination tables.
- `max_snapshot_chunks_per_run` splits initial snapshots across runs; run until `is_initial_snapshot_pending(pipeline)` is False. `reset` applies to every run it is passed to, so to reset a split snapshot pass `reset=True` to the first run only. Orchestrators that create the source for each run should reset with `refresh` instead.

## Schedule with Airflow

Install the source and destination extras in Airflow (`dlt-core[replication,bigquery]` for this example). Use a persistent destination so workers can restore the last successful checkpoint. Keep the pipeline name, dataset, `server_id`, and resource name stable across runs.

```python
import dlt
from airflow.decorators import dag
from pendulum import datetime

from dlt.helpers.airflow_helper import PipelineTasksGroup
from dlt.sources.mysql_replication import mysql_replication


@dag(schedule="*/5 * * * *", start_date=datetime(2025, 1, 1, tz="UTC"),
     catchup=False, max_active_runs=1)
def mysql_orders():
    tasks = PipelineTasksGroup("replicate_orders")
    pipeline = dlt.pipeline(
        "mysql_orders", destination="bigquery", dataset_name="mysql_orders"
    )
    tasks.add_run(
        pipeline,
        lambda: mysql_replication(schema_name="sales", server_id=123456,
                                  include_tables=["orders"]),
        loader_file_format="parquet",
    )


mysql_orders()
```

Pass a callable, not an already constructed source, so catalog discovery and credentials resolution happen on the worker. `max_active_runs=1` prevents overlapping reads of the same pipeline checkpoint. Assign distinct `server_id` values to different readers of the same server.
