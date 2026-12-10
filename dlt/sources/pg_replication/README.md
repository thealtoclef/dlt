# Postgres replication
[Postgres](https://www.postgresql.org/) is one of the most popular relational database management systems. This verified source uses Postgres' replication functionality to efficiently process changes in tables (a process often referred to as _Change Data Capture_ or CDC). It uses [logical decoding](https://www.postgresql.org/docs/current/logicaldecoding.html) and the standard built-in `pgoutput` [output plugin](https://www.postgresql.org/docs/current/logicaldecoding-output-plugin.html).

Resources that can be loaded using this verified source are:

| Name                 | Description                                     |
|----------------------|-------------------------------------------------|
| replication_resource | Load published messages from a replication slot |

## Initialize the pipeline

```bash
dlt init pg_replication duckdb
```

This uses `duckdb` as destination, but you can choose any of the supported [destinations](https://dlthub.com/docs/dlt-ecosystem/destinations/).

## Set up user

The Postgres user needs to have the `LOGIN` and `REPLICATION` attributes assigned:

```sql
CREATE ROLE replication_user WITH LOGIN REPLICATION;
```

It also needs `CREATE` privilege on the database:

```sql
GRANT CREATE ON DATABASE dlt_data TO replication_user;
```

### Set up RDS
1. You must enable replication for RDS Postgres instance via **Parameter Group**: https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/USER_PostgreSQL.Replication.ReadReplicas.html
2. `WITH LOGIN REPLICATION;` does not work on RDS, instead do:
```sql
GRANT rds_replication TO replication_user;
```
3. Do not fallback to non SSL connection by setting connection parameters:
```toml
sources.pg_replication.credentials="postgresql://loader:password@host.rds.amazonaws.com:5432/dlt_data?sslmode=require&connect_timeout=300"
```


## How tables are replicated

Nothing on the server is changed besides the replication slot and, with
`manage_publication=True`, the publication. Replica identities and server settings stay as
they are.

- **Publication**: created `FOR TABLE` with the replicated tables only, publishing `insert,
  update, delete, truncate`. A table in a publication that publishes updates and deletes
  rejects `UPDATE` and `DELETE` when it has no replica identity, so tables that cannot be
  replicated are kept out of it. Tables discovered later are added with
  `ALTER PUBLICATION ... ADD TABLE`. A publication you manage yourself must include the
  tables; without `truncate` in its `publish` list, truncated tables keep their rows.
- **Keys**: the primary key, or the index of `REPLICA IDENTITY USING INDEX`. A table without
  either but with `REPLICA IDENTITY FULL` is loaded append-only, whatever `write_disposition`
  is: no key to merge by, so every insert, update and delete is a new row (deletes keep the
  row values and carry `_dlt_deleted_ts`). Tables without a primary key and with the default
  replica identity, and tables with `REPLICA IDENTITY NOTHING`, are not replicated (a warning
  names them): their updates and deletes carry nothing that identifies the row.
- **TRUNCATE**: the table is snapshotted again. The run that reads the TRUNCATE skips the
  later changes of the table; the next run skips its changes up to its end position, reads
  the table and loads it with `replace`.
- **Unchanged TOAST values**: with the default replica identity, an update that does not
  change a large (TOASTed) value does not carry it. It is read again by primary key after the
  batch, like the Debezium reselect post processor. The value read is the current one, which
  can be newer than the change; later changes of the row correct it. With
  `REPLICA IDENTITY FULL` it comes from the old row.
- **Generated columns** are not published by `pgoutput` and are left out of snapshots too.

## Add credentials
1. Open `.dlt/secrets.toml`.
2. Enter your Postgres credentials:

    ```toml
    [sources.pg_replication]
    credentials="postgresql://replication_user:<<password>>@localhost:5432/dlt_data"
    ```
3. Enter credentials for your chosen destination as per the [docs](https://dlthub.com/docs/dlt-ecosystem/destinations/).

## Run the pipeline

1. Install the necessary dependencies by running the following command:

   ```bash
   pip install "dlt-core[pg_replication]"
   ```

1. Now the pipeline can be run by using the command:

   ```bash
   python pg_replication_pipeline.py
   ```

1. To make sure that everything is loaded as expected, use the command:

   ```bash
   dlt pipeline pg_replication_pipeline show
   ```

## JSON columns

JSON columns load as `json`. To flatten them into columns, enable it on the source:

```python
source.json_flatten = True  # or {"keep_original": True, "force_string": True, "max_depth": 2}
```

Snapshot and replicated rows are flattened the same way. Per column settings go through the
`columns` argument (`dlt.mark.with_json_flatten`).
