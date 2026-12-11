---
title: Apache Doris
description: Apache Doris `dlt` destination
keywords: [doris, destination, data warehouse, stream load]
---
# Apache Doris

## Install dlt with Apache Doris

```sh
pip install "dlt[doris]"
```

The destination talks to Doris in two ways:

* SQL statements (DDL, merges, replaces) go to the frontend (FE) over the MySQL protocol with `pymysql`.
* Data files are loaded with [Stream Load](https://doris.apache.org/docs/data-operate/import/import-way/stream-load-manual), an HTTP `PUT` of the file to the FE, which redirects it to a backend (BE).

Doris 2.1 or newer is required. Doris 4.x is recommended.

<!--@@@DLT_DESTINATION_CAPABILITIES doris-->

## Setup guide

### 1. Initialize the dlt project

```sh
dlt init chess doris
```

### 2. Create a user

Create a user that can create databases (`dlt` creates a database per dataset) and load data:

```sql
CREATE USER 'loader'@'%' IDENTIFIED BY '<password>';
GRANT CREATE_PRIV, SELECT_PRIV, LOAD_PRIV, ALTER_PRIV, DROP_PRIV ON *.*.* TO 'loader'@'%';
```

### 3. Add credentials

```toml
[destination.doris.credentials]
host = "doris-fe.example.com"  # FE host
port = 9030                    # FE MySQL protocol port
http_port = 8030               # FE HTTP port used by Stream Load
username = "loader"
password = "<password>"
```

or as a connection string:

```toml
destination.doris.credentials = "doris://loader:<password>@doris-fe.example.com:9030/?http_port=8030"
```

The FE redirects Stream Load requests to a BE at the address that the BE registered with. When
that address is not reachable from where the pipeline runs (ie. Docker or Kubernetes), set
`stream_load_url` to a BE or a load balancer that `dlt` can reach. Requests then skip the FE:

```toml
[destination.doris.credentials]
stream_load_url = "http://doris-be.example.com:8040"
```

Other credential options: `use_https`, `connect_timeout` and `read_timeout`.

### 4. Configure the destination

```toml
[destination.doris]
replication_num = 3        # replicas of created tables, defaults to the cluster default
buckets = "auto"           # buckets of created tables
json_type = "variant"      # Doris type of nested data: variant or json
strict_mode = true         # fail a load when a row is filtered out
stream_load_timeout = 3600 # seconds
table_properties = { "compression" = "zstd" }
```

## Datasets

A dataset is a Doris database. Use the dataset name to choose the database.

## Data loading

Files are loaded with Stream Load. `dlt` prefers **parquet**: the file is uploaded as is and Doris
matches columns by name. **jsonl** works as well:

```py
pipeline.run(data, loader_file_format="jsonl")
```

Each file gets a label derived from the load id and the file id, for Stream Load and for staged
loads. When a job is retried after a load was committed, Doris reports that the label exists and the
job does not load the file again. Doris keeps labels for 3 days by default (`label_keep_max_second`).

Timestamps are loaded as UTC into `DATETIME(6)` columns, Doris has no time zone aware type. The
SQL connection uses the `+00:00` time zone.

## Data types

| dlt type    | Doris type                                     |
| ----------- | ---------------------------------------------- |
| `text`      | `STRING`, `VARCHAR(65533)` in key columns      |
| `bigint`    | `TINYINT` to `LARGEINT` by precision, `BIGINT` |
| `double`    | `DOUBLE`                                       |
| `bool`      | `BOOLEAN`                                      |
| `decimal`   | `DECIMAL(38, 9)`, max. precision is 38         |
| `wei`       | `DECIMAL(38, 0)`                               |
| `timestamp` | `DATETIME(6)`                                  |
| `date`      | `DATE`                                         |
| `time`      | `STRING`                                       |
| `binary`    | `STRING`                                       |
| `json`      | `VARIANT` or `JSON` (`json_type`)              |

Override the type of single columns with `column_types` of `doris_adapter`.

## Table models

Doris stores tables in one of several [data models](https://doris.apache.org/docs/table-design/data-model/overview):

* `DUPLICATE KEY` tables keep every row. `dlt` creates them for `append` and `replace`.
* `UNIQUE KEY` tables keep the last row of each key. `dlt` creates them for `merge`, keyed by the
  primary key, by `_dlt_id` for nested tables and by the row hash and `_dlt_valid_from` for `scd2`.
  Merge-on-write is enabled.

A `UNIQUE KEY` table keeps one row per key, so appending to it replaces the rows with the same key.
Like on other destinations, the `hard_delete` column hint deletes rows only with `merge`.

Key columns come first in a Doris table, so `dlt` moves them to the front. Text key columns are
`VARCHAR(65533)`, which holds at most 65533 bytes.

## Write dispositions

All write dispositions are supported.

### Replace

* `truncate-and-insert` truncates the tables and loads them.
* `insert-from-staging` loads a staging dataset and copies it with `INSERT INTO`.
* `staging-optimized` loads a staging dataset and replaces the tables with an atomic
  `INSERT OVERWRITE TABLE`. Readers see the old or the new data, never a partial table.

### Merge

The `delete-insert`, `upsert`, `insert-only`, `scd2` and `cdc` strategies are supported.

* `upsert` inserts into the `UNIQUE KEY` table and lets Doris replace the rows. When the key of the
  table is not the primary key, ie. it includes an auto partition column, or the table is a
  `DUPLICATE KEY` table, the matched rows are deleted before the insert.
* Doris accepts only simple conditions in a `DELETE` from a `DUPLICATE KEY` table, ie. a table that
  was created with `append` before. `dlt` rewrites such deletes as an `INSERT OVERWRITE` of the rows
  that are kept, which rewrites the whole table.

## Doris adapter

Use `doris_adapter` to set the table model, keys, partitioning, distribution and properties:

```py
import dlt
from dlt.destinations.adapters import doris_adapter

@dlt.resource
def orders():
    ...

doris_adapter(
    orders,
    table_model="unique",
    key_columns=["order_id"],
    auto_partition=("created_at", "day"),
    distribution=["order_id"],
    buckets=16,
    sequence_column="updated_at",
    properties={"compression": "zstd"},
    column_types={"note": "VARCHAR(256)"},
)
```

* `table_model`: `duplicate` or `unique`.
* `key_columns`: columns of the key. Default to the primary key. Merged tables should keep the
  primary key as the key, other keys make upserts delete rows before inserting them.
* `auto_partition`: column and unit (`year`, `quarter`, `month`, `week`, `day`, `hour`) of an
  `AUTO PARTITION BY RANGE` clause. The column becomes a key column and cannot be `NULL`.
* `partition`: a full partition clause, ie. `PARTITION BY RANGE(dt) ()`.
* `distribution` and `buckets`: `DISTRIBUTED BY HASH(...) BUCKETS n`. Without `distribution`,
  `UNIQUE KEY` tables are hashed by their keys and other tables are distributed randomly.
* `sequence_column`: the row with the highest value wins in a `UNIQUE KEY` table.
* `properties`: table `PROPERTIES`.
* `column_types`: Doris types of columns.

## Staging support

Doris can read staged parquet files from S3 compatible buckets with the
[S3 table function](https://doris.apache.org/docs/sql-manual/sql-functions/table-valued-functions/s3).
This avoids sending large loads through the pipeline host:

```py
pipeline = dlt.pipeline(
    pipeline_name="orders",
    destination="doris",
    staging="filesystem",
    dataset_name="shop",
)
```

Configure the bucket with S3 credentials. For Google Cloud Storage, create
[HMAC keys](https://cloud.google.com/storage/docs/authentication/hmackeys) and use the S3
compatible endpoint:

```toml
[destination.filesystem]
bucket_url = "s3://my-bucket/dlt"

[destination.filesystem.credentials]
aws_access_key_id = "<HMAC access id>"
aws_secret_access_key = "<HMAC secret>"
endpoint_url = "https://storage.googleapis.com"
```

## Copy BigQuery tables

The [BigQuery source](../verified-sources/bigquery.md) reads BigQuery tables with the Storage Read
API and yields arrow tables. Combined with Doris it copies BigQuery tables to Doris:

```py
import dlt
from dlt.sources.bigquery import bigquery_table
from dlt.destinations.adapters import doris_adapter

orders = bigquery_table(
    table="project.marts.orders",
    incremental=dlt.sources.incremental("updated_at"),
).with_name("orders")
doris_adapter(orders, table_model="unique", key_columns=["order_id"])

pipeline = dlt.pipeline("orders_to_doris", destination="doris", dataset_name="marts")
pipeline.run(orders)
```

## Reverse ETL of dbt models

[Reverse ETL of dbt models](../transformations/dbt/dbt-reverse-etl.md) copies dbt models to Doris.
Its `adapter_args` are the arguments of `doris_adapter`:

```yaml
reverse_etl:
  - destination: doris
    write_disposition: {disposition: merge, strategy: upsert}
    primary_key: [order_id]
    adapter_args:
      table_model: unique
      auto_partition: [created_at, day]
      buckets: auto
```

## Data access

`pipeline.dataset()` reads Doris with SQL and with ibis. The ibis `mysql` backend runs on a
`pymysql` connection, `mysqlclient` is not required.

## Limitations

* Database names must start with a letter. Use a dataset name such as `shop`, not `1_shop`.
* Doris updates rows only in `UNIQUE KEY` tables. The `scd2` strategy fails on a table that was
  created with `append` and later switched to `merge`. Drop such a table or load it again with
  `replace`.
* The replace strategy comes from the destination configuration, ie.
  `destination.doris.replace_strategy="staging-optimized"`. Reverse ETL of dbt models sets it
  itself.
* Staged loads need an S3 compatible bucket that the Doris backends can reach. The `staging_use_https`
  option of the destination switches the endpoint to `http`, ie. for MinIO.

## dbt support

The [dbt-doris](https://github.com/apache/doris/tree/master/extension/dbt-doris) adapter is
supported by the dbt runner.

## Syncing of dlt state

This destination fully supports [dlt state sync](../../general-usage/state#syncing-state-with-destination).
