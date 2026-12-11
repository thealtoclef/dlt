---
title: BigQuery
description: Read BigQuery tables and query results with the BigQuery Storage Read API
keywords: [bigquery, bigquery source, storage read api, reverse etl, arrow]
---
# BigQuery

import Header from './_source-info-header.md';

<Header/>

[BigQuery](https://cloud.google.com/bigquery) is the data warehouse of Google Cloud. This source reads BigQuery tables with the [Storage Read API](https://cloud.google.com/bigquery/docs/reference/storage) and yields Arrow tables. Reading a table runs no query job.

| Name                | Description                                                |
| ------------------- | ---------------------------------------------------------- |
| `bigquery_source`   | A resource per table of a dataset                          |
| `bigquery_table`    | Reads a table, optionally filtered and limited to columns  |
| `bigquery_query`    | Runs a query and reads its result                          |
| `bigquery_resource` | Creates `bigquery_query` or `bigquery_table` from a string |

## Setup

Install the BigQuery libraries:

```sh
pip install "dlt[bigquery]"
```

The credentials need the `bigquery.readsessions.create` permission on the billing project and read access to the tables, ie. the `BigQuery Read Session User` and `BigQuery Data Viewer` roles. Running queries also needs `bigquery.jobs.create`.

Add the credentials to `.dlt/secrets.toml`:

```toml
[sources.bigquery.credentials]
project_id = "project_id"
private_key = "private_key"
client_email = "client_email"
```

## Read tables

```py
import dlt
from dlt.sources.bigquery import bigquery_source, bigquery_table

pipeline = dlt.pipeline("bigquery_copy", destination="duckdb", dataset_name="marts")

# all tables of a dataset
pipeline.run(bigquery_source(dataset="marts"))

# a single table, filtered and incremental
orders = bigquery_table(
    table="project.marts.orders",
    selected_fields=["order_id", "status", "updated_at"],
    row_restriction="status != 'draft'",
    incremental=dlt.sources.incremental("updated_at"),
)
pipeline.run(orders.with_name("orders"))
```

Views cannot be read with the Storage Read API. `bigquery_source` skips them, read them with `bigquery_query`.

## Read query results

```py
import dlt
from dlt.sources.bigquery import bigquery_query

pipeline = dlt.pipeline("bigquery_copy", destination="duckdb", dataset_name="marts")
recent = bigquery_query(
    query="SELECT * FROM `project.marts.orders` WHERE country = @country",
    query_parameters={"country": "VN"},
    incremental=dlt.sources.incremental("updated_at"),
)
pipeline.run(recent.with_name("orders"))
```

The query runs as a query job, its result table is read with the Storage Read API.

## Incremental loading

The range of `dlt.sources.incremental` is pushed down to BigQuery when its `last_value_func` is `max` or `min`. `bigquery_table` adds it to the row restriction of the read session. `bigquery_query` wraps the query in a `SELECT` filtered with query parameters. Cursor values are converted to the type of the cursor column, so an `initial_value` may be an ISO string.

* The cursor must be a top level column.
* `on_cursor_value_missing="include"` keeps rows without a cursor value, `"exclude"` drops them.
* Other last value functions read all rows and `incremental` filters them.
