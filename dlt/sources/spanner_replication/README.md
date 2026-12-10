# Spanner replication

Replicates tables of a [Google Cloud Spanner](https://cloud.google.com/spanner) database
(GoogleSQL dialect) with an initial snapshot and a
[change stream](https://cloud.google.com/spanner/docs/change-streams).

| Resource | Description |
| --- | --- |
| `{schema}_{table}` per table | Initial snapshot, read with ConnectorX |
| `{change_stream_name}` | Changes of all tables from the change stream |

## How it works

- Each run replicates the changes committed after the saved position up to the time the run
  starts, or at most `max_window` (like `"6h"`) after the saved position. The change stream
  queries get that time as `end_timestamp`, so every partition query ends by itself and the
  run ends when all partitions, including split and merged child partitions, are read.
- Partitions follow their lineage as the Spanner documentation asks: a child partition is read
  only after all its parents finished, so the changes of a key come in commit timestamp order.
  Up to `max_concurrent_partitions` partitions are read at the same time.
- A partition query that fails with a transient error, or returns nothing for
  `max_missed_heartbeats` heartbeat intervals, is repeated from the last record it returned
  (`retry_attempts`, `retry_backoff_seconds`). Records already read are skipped.
- The position is the dlt resource state `last_commit_ts` of the replication resource. dlt
  saves state and data together at the end of the extract step, so the position moves only
  when the run completes; a run that fails after its retries starts over at the saved
  position. `max_window` bounds how much such a run repeats.
- Snapshots read with ConnectorX in primary key chunks (see Consistency). Each chunk is read with
  partitioned queries, optionally on Data Boost.
- Rows carry `_dlt_lsn` (commit timestamp in nanoseconds) and, for deletes,
  `_dlt_deleted_ts`. With `merge` (default) the tables are replicas of the source tables;
  with `append` they hold every insert, update and delete.
- Column types come from the database and from each change record. New columns appear in the
  destination with the next change; dropped columns stay and get NULL. New tables are picked up
  on the next run with a snapshot.

## Change stream

The change stream must exist; the source does not create it. For example:

```sql
CREATE CHANGE STREAM <change_stream_name> FOR ALL
  OPTIONS (value_capture_type = 'NEW_ROW_AND_OLD_VALUES', retention_period = '7d')
```

The source checks it on every run and fails if it:

- records only changed columns (`value_capture_type` must be `NEW_ROW` or
  `NEW_ROW_AND_OLD_VALUES`),
- does not watch all columns of a replicated table,
- excludes inserts, updates or deletes (`exclude_insert`, `exclude_update`, `exclude_delete`),
- uses `partition_mode = 'MUTABLE_KEY_RANGE'`.

It warns if the stream excludes TTL deletes or allows transactions to exclude themselves
(`allow_txn_exclusion`): those changes do not reach the destination.

Runs must be more frequent than the change stream retention period. If the saved position is
older, the run raises `DataLossError`.

## Consistency

Delivery is at-least-once: a change can load twice, never zero times. `merge` tables absorb
duplicates by primary key, ordered by `_dlt_lsn`; `append` tables keep them.

- The first run (and a run with `reset=True`) captures its position before any snapshot reads.
  The change stream replays every change after the position.
- Snapshots read the current data in chunks of `snapshot_chunk_size` rows (500,000 by default)
  by primary key. Each chunk is one ConnectorX query, so one short read: a large table never
  has to finish within the version retention period of the database
  (`version_retention_period`, one hour by default). The ranges of the chunks cover all keys,
  including rows inserted while the snapshot runs.
- Every chunk reads after the position, so the change stream also replays changes that a chunk
  already holds. `merge` tables absorb them; `append` tables hold those changes twice.
- Snapshots in later runs, for tables included or created later, read the same way. Reading
  current data matters there: the change stream may watch such a table only since a time after
  the saved position.
- Tables without a primary key, or with FLOAT or ENUM key columns, are read in one query, which
  must finish within the version retention period.
- A snapshot, like any run, must finish within the change stream retention period: the change
  stream must still hold the changes since the position.
- NULL in a primary key column (Spanner allows it unless the column is `NOT NULL`) fails the
  run with `NullKeyError`, in snapshots and in changes: merge matches rows with `key = key`,
  which is never true for NULL, so updates and deletes of such rows would be lost.
- Snapshot rows carry `_dlt_lsn = 0` and use the write disposition of the replication, so
  snapshot rows and changes in the same load merge correctly.
- Change streams do not record generated columns; non-key generated columns are not
  replicated. Dropping a table is not recorded either: its rows stay in the destination.

## Filters

- `exclude_system_transactions=True` skips changes of system transactions, like TTL deletes.
- `exclude_transaction_tags=["backfill-*"]` skips transactions by their tag (glob patterns).

## Permissions

- `spanner.databases.select` and `spanner.databases.beginReadOnlyTransaction` (role
  `roles/spanner.databaseReader`) to read tables and change streams.
- `spanner.databases.useDataBoost` for `snapshot_data_boost=True`.

## Configuration

```toml
[sources.spanner_replication]
instance_id = "my-instance"
database_id = "my-database"
change_stream_name = "dlt_changes"

[sources.spanner_replication.credentials]
project_id = "my-project"
client_email = "loader@my-project.iam.gserviceaccount.com"
private_key = "-----BEGIN PRIVATE KEY-----\n..."
```

Without a service account, Application Default Credentials are used; set `project_id` on the
source if the credentials carry none. ConnectorX authenticates with Application Default
Credentials too; a service account from the config is passed to it through a temporary
`GOOGLE_APPLICATION_CREDENTIALS` file while a snapshot runs.

```python
import dlt
from dlt.sources.spanner_replication import spanner_replication

pipeline = dlt.pipeline("spanner", destination="bigquery", dataset_name="replica")
pipeline.run(spanner_replication(include_tables=["orders", "customers"]))
```

## Reset

- `reset=True` starts replicating from now and takes new snapshots, which `merge` tables
  upsert. Rows deleted in between stay in the destination.
- `pipeline.run(source, refresh="drop_sources")` drops the tables and the state of the source
  and rebuilds everything from new snapshots.

## Requirements and limits

- ConnectorX built with the Spanner source
  ([thealtoclef/connector-x](https://github.com/thealtoclef/connector-x)) and the
  `spanner_replication` extra (`google-cloud-spanner`).
- GoogleSQL databases only.
- Arrays load as `json` columns. NUMERIC elements of arrays become JSON numbers.
- ENUM columns load as their numbers, PROTO columns as their bytes.
- The emulator crashes on `ARRAY<STRING>` values with NULL elements while a change stream
  watches the table, and writes NULL elements of other arrays as `"NULL"`, which the source
  reads as NULL.

## JSON columns

JSON columns load as `json`. To flatten them into columns, enable it on the source:

```python
source.json_flatten = True  # or {"keep_original": True, "force_string": True, "max_depth": 2}
```

Snapshot and replicated rows are flattened the same way. Per column settings go through the
`columns` argument (`dlt.mark.with_json_flatten`).
