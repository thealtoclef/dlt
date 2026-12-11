---
title: Reverse ETL of dbt models
description: Copy dbt models from the warehouse to any dlt destination, declared in the dbt project
keywords: [dbt, reverse etl, manifest, exposures, sql_database, bigquery]
---
# Reverse ETL of dbt models

`dlt.helpers.dbt.reverse_etl` copies dbt models from the warehouse of a dbt project to any dlt
destination. Each copy is declared next to the model, in its `meta`, so the dbt project stays the
single place that describes the data:

```yaml
models:
  - name: orders
    config:
      meta:
        reverse_etl:
          - destination: postgres
            write_disposition: {disposition: merge, strategy: upsert}
            primary_key: [order_id]
            incremental: {cursor_path: updated_at}
            row_filter: "updated_at >= '{{ data_interval_start }}'"
```

The helper reads the `manifest.json` of the project, finds the declared copies and runs each of
them in its own dlt pipeline.

## Fields

The fields have the names and values that they have in dlt:

| field                | meaning                                                                                                                            |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `destination`        | destination name or [named destination](../../../general-usage/destination.md), required                                           |
| `write_disposition`  | [write disposition](../../../general-usage/incremental-loading.md), `replace` (default), `append` or `merge` with its strategy     |
| `primary_key`        | primary key of the destination table, required by `merge`                                                                          |
| `replace_strategy`   | [replace strategy](../../../general-usage/full-loading.md), `staging-optimized` (default)                                          |
| `incremental`        | arguments of [`dlt.sources.incremental`](../../../general-usage/incremental/cursor.md), ie. `{cursor_path: updated_at, lag: 3600}` |
| `row_filter`         | SQL condition on the model in the warehouse dialect, may use Jinja variables                                                       |
| `columns`            | columns to copy, all by default                                                                                                    |
| `dataset_name`       | destination dataset, the schema of the model by default                                                                            |
| `table_name`         | destination table, the alias of the model by default                                                                               |
| `loader_file_format` | [file format](../../file-formats.md) of the load, the preferred one of the destination by default                                  |
| `adapter_args`       | arguments of the adapter of the destination, ie. [`doris_adapter`](../../destinations/doris.md#reverse-etl-of-dbt-models)          |
| `engine`             | free text to select jobs, ie. `airflow`                                                                                            |
| `engine_args`        | arguments of the runner of the jobs, ie. the schedule of a DAG, not used by dlt                                                    |

The default `replace` with `staging-optimized` swaps the destination table with a full copy of
the model. A block is rejected when the manifest is read if it cannot run or would lose data:

* `incremental` with `replace`, which would replace the table with the new rows only.
* `merge` without `primary_key`, except the `scd2` strategy.
* unknown fields, write dispositions, replace strategies, file formats and `incremental`
  arguments.

`adapter_args` are checked against the adapter of the destination when the job runs.

## Model readers

A model reader creates the resource that reads the model from the warehouse. The built-in readers
are:

* `sql_database` (default): reads with the [sql_database source](../../verified-sources/sql_database/index.md)
  from any database that SQLAlchemy supports. Set the credentials of the warehouse in
  `sources.sql_database.credentials`.
* `bigquery`: reads tables with the [BigQuery source](../../verified-sources/bigquery.md) and the
  Storage Read API, without query jobs. Set the credentials in `sources.bigquery.credentials`.

Both push `row_filter` and the range of the incremental cursor down to the warehouse. A reader is
a function of the job, the rendered `row_filter` and the incremental, so you can pass your own:

```py
from dlt.helpers.dbt.reverse_etl import get_reverse_etl_jobs, load_manifest, run_reverse_etl_job
from dlt.sources.sql_database import sql_table

def read_model(job, row_filter, incremental):
    return sql_table(
        credentials="postgresql://loader@localhost/analytics",
        table=job.identifier,
        schema=job.schema,
        incremental=incremental,
    )

for job in get_reverse_etl_jobs(load_manifest("target/manifest.json"), select=["orders"]):
    print(run_reverse_etl_job(job, reader=read_model))
```

## Run the jobs

Run the jobs from the command line after `dbt build`:

```sh
# show what would be copied
python -m dlt.helpers.dbt.reverse_etl --manifest target/manifest.json --dry-run
# copy the models tagged `hourly`, reading from BigQuery
python -m dlt.helpers.dbt.reverse_etl --select tag:hourly --reader bigquery \
  --var data_interval_start=2026-01-01
# read the whole models and replace the tables
python -m dlt.helpers.dbt.reverse_etl --select orders --full-refresh
# print dbt exposures of the copies
python -m dlt.helpers.dbt.reverse_etl --exposures "data team" > models/reverse_etl_exposures.yml
```

`--select` takes model names, unique ids and `tag:<tag>`. The
command exits with `1` when a job fails and with `2` when a block is invalid.

Each job runs in a pipeline named `reverse_etl__<destination>__<dataset>__<table>`, so incremental
cursors are kept per table. `--full-refresh` (`full_refresh=True`) reads the whole model, without
`row_filter` and the cursor, and replaces the table.

## Check the models before copying

Each job is a dlt pipeline. Its loads are recorded in the `_dlt_loads` table of the destination
dataset and `run_reverse_etl_job` returns the `LoadInfo`. A replace copies the model as it is, an
empty model empties the destination table. Check the models with
[dbt tests](https://docs.getdbt.com/docs/build/data-tests) in `dbt build` and run the reverse ETL
only when they pass.

The exposures generated with `--exposures` add the copies to the lineage of the dbt project.
