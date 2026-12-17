# MySQL replication

`mysql_replication` loads tables from MySQL 8.4 LTS or 9.7 LTS using cdcx. Both snapshots and binlog changes are read as Arrow batches. dlt stores the binlog file position or GTID set in pipeline state. `merge` applies changes by row identity, including deletes; `append` records change events.

## Run a pipeline

Install a cdcx build whose `mysql.discover_tables` returns schema-qualified table names on Python 3.11+ before installing the source extra with pip. The source does not need a separate MySQL driver. In this checkout, `uv sync --extra mysql_replication --extra duckdb` uses the revision recorded in `uv.lock`. Run `uv lock --upgrade-package cdcx` to refresh it.

```sh
pip install 'cdcx @ git+https://github.com/thealtoclef/cdcx.git#subdirectory=crates/cdcx-python'
pip install 'dlt-core[mysql_replication,duckdb]'
```

The source requires a row-based binlog with full row images, plus `SELECT`, `REPLICATION SLAVE` and `REPLICATION CLIENT` privileges. Give each reader a unique `server_id`.

Set `SOURCES__MYSQL_REPLICATION__CREDENTIALS` to your MySQL connection URL through your environment or secret manager. For example, `mysql://replicator:<password>@db.example.com:3306/sales`.

```python
import dlt
from dlt.sources.mysql_replication import mysql_replication

pipeline = dlt.pipeline("orders_replication", destination="duckdb")
pipeline.run(
    mysql_replication(schema_name="sales", server_id=123456, include_tables=["orders"]),
    loader_file_format="parquet",
)
```

- Tables need a primary key or a unique index on whole, stored, non-null columns. Discovery skips new keyless tables with a warning. If a previously selected table loses its key or disappears, the run fails unless you explicitly exclude it. Discovery does not validate the binlog or replication permissions.
- New or reset runs use file positions by default. Set `position_kind="gtid"` on a server with `gtid_mode=ON` to use GTID positions instead. Resumes use the saved format regardless of this setting.
- XA changes load on commit, not on prepare, and rolled-back changes never load. An unresolved prepare can hold back the resume position and defer snapshots for newly added tables. With file positions, intervening committed changes may be replayed; use `merge` to avoid duplicate destination rows.
- cdcx fails on schema transitions where the old row layout cannot be recovered, such as unread rows written before a column was dropped. dlt does not advance the saved position on a failed read.
- `reset=True` takes fresh snapshots from the current binlog position if snapshots are enabled. Merge does not erase destination rows absent from a reset snapshot; use `refresh="drop_sources"` to rebuild the destination tables.

## Schedule with Airflow

Install the source and destination extras plus cdcx in the Airflow environment. Use a persistent destination (BigQuery in this example; install `dlt-core[bigquery]` and configure its credentials) so workers can restore the last successful checkpoint. Keep the pipeline name, dataset, and `server_id` stable across runs.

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
