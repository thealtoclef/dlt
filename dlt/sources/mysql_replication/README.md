# MySQL replication

Replicates MySQL tables with initial snapshots (ConnectorX) and the binlog
([python-mysql-replication](https://github.com/julien-duponchelle/python-mysql-replication)
1.x for the replication protocol and the row decoding). Guarantee: at-least-once; `merge`
tables end up equal to the source.

## Server requirements

Checked at setup; nothing is changed on the server.

- `binlog_format=ROW` and `binlog_row_image=FULL`
- `binlog_transaction_compression=OFF` and `binlog_row_value_options` without
  `PARTIAL_JSON`: the reader cannot decode these events
- `binlog_row_metadata` may stay at its default `MINIMAL` (see below)
- user privileges: `REPLICATION SLAVE`, `REPLICATION CLIENT`, `SELECT` on the tables

## Column layouts (schema history)

With `binlog_row_metadata=MINIMAL`, row events carry column types, signedness and character
sets, but no column names and no ENUM/SET labels. The catalog only knows the current layout:
rows logged before an `ALTER TABLE` would get the names of the new one. Like Debezium, the
source keeps a history of the layouts in the pipeline state:

- seeded from `INFORMATION_SCHEMA` when the start position is captured;
- every DDL statement read from the binlog is applied to it (`ALTER TABLE` with `ADD`,
  `DROP`, `MODIFY`, `CHANGE`, `RENAME COLUMN`, `RENAME TO`, `CONVERT TO`; `CREATE TABLE`,
  `CREATE TABLE ... LIKE`, `RENAME TABLE`, `DROP TABLE`); index, option and partition clauses
  do not change columns;
- every table map event is checked against it (column count, types, signedness).

A statement that cannot be parsed, a conflict (adding a column that exists) or a failed check
makes the layout unknown: the rows of the table are skipped and the table is snapshotted again
in the next run, which seeds a new layout. With `binlog_row_metadata=FULL` the binlog names
the columns itself.

## Tables

- **Keys**: the primary key. A table without one is loaded append-only, whatever
  `write_disposition` is: every insert, update and delete is a new row (deletes keep the row
  values and carry `_dlt_deleted_ts`).
- **TRUNCATE**: the table is snapshotted again. The next run skips the changes of the table up
  to its end position, reads the table and loads it with `replace`.
- **DROP TABLE** is not replicated; the destination keeps the rows (a warning is logged).
- **XA transactions** load when committed; rolled back ones never.
- `BIGINT UNSIGNED` values above 2^63 - 1 do not fit the destination `bigint`.

## JSON columns

JSON columns load as `json`. To flatten them into columns, enable it on the source:

```python
source.json_flatten = True  # or {"keep_original": True, "force_string": True, "max_depth": 2}
```

Snapshot and replicated rows are flattened the same way. Per column settings go through the
`columns` argument (`dlt.mark.with_json_flatten`).
