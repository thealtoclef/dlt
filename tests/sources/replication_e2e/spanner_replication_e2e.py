"""E2E test of spanner_replication against the Spanner emulator, loading into DuckDB.

Needs Docker, `google-cloud-spanner` and ConnectorX with the Spanner source
(thealtoclef/connector-x).
"""

import datetime
import os
import tempfile
import time
from typing import Any, Dict, List, Tuple

import dlt
from base_dlt_e2e import DltE2eTest  # type: ignore[import-not-found]
from dlt.common.configuration.specs import GcpServiceAccountCredentials

os.environ["SPANNER_EMULATOR_HOST"] = "localhost:9010"

from google.auth.credentials import AnonymousCredentials  # noqa: E402
from google.cloud import spanner  # noqa: E402
from google.api_core.datetime_helpers import DatetimeWithNanoseconds  # noqa: E402

from dlt.sources.spanner_replication import spanner_replication  # noqa: E402

PROJECT, INSTANCE, DATABASE = "test-project", "test-instance", "test-db"
STREAM = "dlt_stream"

CUSTOMERS_DDL = """
CREATE TABLE customers (
    id INT64 NOT NULL,
    name STRING(MAX),
    score NUMERIC,
    ratio FLOAT64,
    small FLOAT32,
    active BOOL,
    born DATE,
    seen TIMESTAMP,
    avatar BYTES(MAX),
    profile JSON,
    tags ARRAY<STRING(MAX)>,
    lucky ARRAY<INT64>,
    weights ARRAY<FLOAT64>,
) PRIMARY KEY (id)
"""
ORDERS_DDL = (
    "CREATE TABLE orders (id INT64 NOT NULL, customer_id INT64, total NUMERIC) PRIMARY KEY (id)"
)

# every type, written before the snapshot (id 1) and again as a change (id 101): both rows
# must load identically
FULL_ROW = (
    "'Ann', NUMERIC '12.345', 1.5, 2.5, true, DATE '1990-05-06',"
    " TIMESTAMP '2024-01-02T03:04:05.123456Z', b'\\x00\\x01',"
    ' JSON \'{"address": {"city": "Hanoi", "zip": "10000"}, "vip": true}\','
    " ['a', 'b'], [7, NULL, 9007199254740993], [0.5, CAST('nan' AS FLOAT64)]"
)
CUSTOMER_COLUMNS = (
    "id, name, score, ratio, small, active, born, seen, avatar, profile, tags, lucky, weights"
)


class SpannerReplicationE2eTest(DltE2eTest):
    """Runs snapshot, merge, append, schema evolution and reset scenarios."""

    def check_source_ready(self) -> bool:
        try:
            client = spanner.Client(project=PROJECT, credentials=AnonymousCredentials())
            list(client.list_instance_configs())
            return True
        except Exception:
            return False

    # ------------------------------------------------------------------
    # Spanner helpers
    # ------------------------------------------------------------------

    def _database(self) -> Any:
        client = spanner.Client(project=PROJECT, credentials=AnonymousCredentials())
        return client.instance(INSTANCE).database(DATABASE)

    def _create_database(self) -> None:
        client = spanner.Client(project=PROJECT, credentials=AnonymousCredentials())
        instance = client.instance(
            INSTANCE,
            configuration_name=f"{client.project_name}/instanceConfigs/emulator-config",
            node_count=1,
        )
        instance.create().result(120)
        instance.database(DATABASE, ddl_statements=[CUSTOMERS_DDL, ORDERS_DDL]).create().result(120)

    def _dml(self, *statements: str) -> None:
        def run(transaction: Any) -> None:
            for statement in statements:
                transaction.execute_update(statement)

        self._database().run_in_transaction(run)

    def _ddl(self, *statements: str) -> None:
        self._database().update_ddl(list(statements)).result(120)

    def _source_rows(self, sql: str) -> List[List[Any]]:
        with self._database().snapshot() as snapshot:
            return [list(row) for row in snapshot.execute_sql(sql)]

    # ------------------------------------------------------------------
    # pipeline helpers
    # ------------------------------------------------------------------

    def _credentials(self) -> GcpServiceAccountCredentials:
        # the emulator ignores credentials; the source still needs a project
        credentials = GcpServiceAccountCredentials()
        credentials.project_id = PROJECT
        credentials.client_email = "e2e@test-project.iam.gserviceaccount.com"
        credentials.private_key = "unused by the emulator"
        return credentials

    def _source(self, **kwargs: Any) -> Any:
        return spanner_replication(
            credentials=self._credentials(),
            instance_id=INSTANCE,
            database_id=DATABASE,
            change_stream_name=kwargs.pop("change_stream_name", STREAM),
            **kwargs,
        )

    def _run(self, dataset: str, **kwargs: Any) -> None:
        # the source reads the pipeline state, so the pipeline must exist first
        pipeline = dlt.pipeline(
            pipeline_name=f"spanner_e2e_{dataset}",
            dataset_name=dataset,
            pipelines_dir=self._pipelines_dir,
            destination=dlt.destinations.duckdb(self.duckdb_connection),
        )
        print(f"ℹ️  {pipeline.run(self._source(**kwargs))}")

    def _dest(self, sql: str) -> List[Tuple[Any, ...]]:
        return self.query_duckdb(sql).fetchall()

    def _columns(self, dataset: str, table: str) -> Dict[str, str]:
        rows = self._dest(
            "SELECT column_name, data_type FROM information_schema.columns"
            f" WHERE table_schema = '{dataset}' AND table_name = '{table}'"
        )
        return dict(rows)

    def _expect(self, label: str, actual: Any, expected: Any) -> None:
        if actual != expected:
            raise AssertionError(f"{label}: expected {expected!r}, got {actual!r}")
        print(f"   ✓ {label}")

    def _expect_error(self, label: str, needle: str, **kwargs: Any) -> None:
        try:
            self._source(**kwargs)
        except Exception as error:
            ex: BaseException = error
            message = str(ex)
            while needle not in message and ex.__cause__ is not None:
                ex = ex.__cause__
                message = str(ex)
            if needle not in message:
                raise AssertionError(f"{label}: unexpected error {message}") from ex
            print(f"   ✓ {label}")
            return
        raise AssertionError(f"{label}: no error raised")

    # ------------------------------------------------------------------
    # scenarios
    # ------------------------------------------------------------------

    def test_phase(self) -> bool:
        self._pipelines_dir = tempfile.mkdtemp(prefix="spanner_e2e_")
        self._create_database()
        steps = [
            self.step_change_stream_management,
            self.step_snapshot,
            self.step_no_changes,
            self.step_merge_changes,
            self.step_max_window,
            self.step_snapshot_and_change_types_match,
            self.step_schema_evolution,
            self.step_new_table,
            self.step_append,
            self.step_reset,
            self.step_refresh_drop_sources,
            self.step_chunked_snapshot_keys,
        ]
        for step in steps:
            print(f"\n📊 {step.__name__}")
            step()
        print("\n🎉 ALL SPANNER REPLICATION TESTS PASSED")
        return True

    def step_change_stream_management(self) -> None:
        self._expect_error("missing change stream", "does not exist")
        self._ddl(
            "CREATE CHANGE STREAM partial_values FOR customers"
            " OPTIONS (value_capture_type = 'OLD_AND_NEW_VALUES')"
        )
        self._expect_error(
            "change stream recording only changed columns",
            "value_capture_type",
            change_stream_name="partial_values",
        )
        self._ddl(
            "CREATE CHANGE STREAM customers_only FOR customers"
            " OPTIONS (value_capture_type = 'NEW_ROW')"
        )
        self._expect_error(
            "change stream missing a table",
            "does not watch tables ['orders']",
            change_stream_name="customers_only",
        )
        try:
            self._ddl(
                "CREATE CHANGE STREAM no_deletes FOR ALL"
                " OPTIONS (value_capture_type = 'NEW_ROW', exclude_delete = true)"
            )
        except Exception as ex:  # older emulators lack the option
            print(f"   - exclude_delete not supported by the emulator: {str(ex)[:80]}")
        else:
            self._expect_error(
                "change stream excluding deletes", "exclude_delete", change_stream_name="no_deletes"
            )
        self._expect_error(
            "invalid change stream name", "Invalid change stream name", change_stream_name="x;DROP"
        )
        # Spanner allows three change streams per table
        existing = [
            r[0]
            for r in self._source_rows(
                "SELECT CHANGE_STREAM_NAME FROM INFORMATION_SCHEMA.CHANGE_STREAMS"
            )
        ]
        self._ddl(*[f"DROP CHANGE STREAM {name}" for name in existing])
        self._ddl(
            f"CREATE CHANGE STREAM {STREAM} FOR ALL"
            " OPTIONS (value_capture_type = 'NEW_ROW_AND_OLD_VALUES')"
        )

    def step_snapshot(self) -> None:
        self._dml(
            f"INSERT customers ({CUSTOMER_COLUMNS}) VALUES (1, {FULL_ROW})",
            "INSERT customers (id, name) VALUES (2, 'Bob'), (3, 'Cid')",
            "INSERT orders (id, customer_id, total) VALUES (1, 1, NUMERIC '10.5'), (2, 2, NUMERIC"
            " '3')",
        )
        self._run("merge", snapshot_chunk_size=2)  # several chunks per table
        self._expect(
            "customers snapshot",
            self._dest("SELECT id, name FROM merge.customers ORDER BY id"),
            [(1, "Ann"), (2, "Bob"), (3, "Cid")],
        )
        self._expect(
            "orders snapshot",
            self._dest("SELECT id, total::VARCHAR FROM merge.orders ORDER BY id"),
            [(1, "10.500000000"), (2, "3.000000000")],
        )
        columns = self._columns("merge", "customers")
        self._expect(
            "column types",
            {
                k: columns[k]
                for k in (
                    "id",
                    "score",
                    "ratio",
                    "small",
                    "active",
                    "born",
                    "seen",
                    "avatar",
                    "profile",
                    "tags",
                )
            },
            {
                "id": "BIGINT",
                "score": "DECIMAL(38,9)",
                "ratio": "DOUBLE",
                "small": "DOUBLE",
                "active": "BOOLEAN",
                "born": "DATE",
                "seen": "TIMESTAMP WITH TIME ZONE",
                "avatar": "BLOB",
                "profile": "JSON",
                "tags": "JSON",
            },
        )

    def step_no_changes(self) -> None:
        self._run("merge")
        self._expect(
            "no changes keep the counts", self._dest("SELECT count(*) FROM merge.customers"), [(3,)]
        )

    def step_merge_changes(self) -> None:
        self._dml(
            "INSERT customers (id, name) VALUES (4, 'Dan')",
            "UPDATE customers SET name = 'Bobby' WHERE id = 2",
        )
        self._dml("DELETE FROM customers WHERE id = 3")
        # several changes of one key in separate transactions: the last one wins
        for name in ("v1", "v2", "v3"):
            self._dml(f"UPDATE customers SET name = '{name}' WHERE id = 4")
        self._dml(
            "DELETE FROM orders WHERE id = 2", "INSERT orders (id, customer_id) VALUES (3, 4)"
        )
        self._run("merge")
        self._expect(
            "customers after insert, update, delete",
            self._dest("SELECT id, name FROM merge.customers ORDER BY id"),
            [(1, "Ann"), (2, "Bobby"), (4, "v3")],
        )
        self._expect(
            "orders after delete and insert",
            self._dest("SELECT id FROM merge.orders ORDER BY id"),
            [(1,), (3,)],
        )
        self._expect(
            "untouched snapshot row keeps its values",
            self._dest("SELECT score::VARCHAR, born::VARCHAR FROM merge.customers WHERE id = 1"),
            [("12.345000000", "1990-05-06")],
        )

    def _saved_position(self, dataset: str) -> Any:
        pipeline = dlt.pipeline(
            pipeline_name=f"spanner_e2e_{dataset}", pipelines_dir=self._pipelines_dir
        )
        saved = pipeline.state["sources"]["spanner_replication"]["resources"][STREAM]
        return DatetimeWithNanoseconds.from_rfc3339(saved["last_commit_ts"])

    def step_max_window(self) -> None:
        position = self._saved_position("merge")
        self._dml("UPDATE customers SET name = 'w1' WHERE id = 1")
        after_first = self._source_rows("SELECT CURRENT_TIMESTAMP()")[0][0]
        time.sleep(3)
        self._dml("UPDATE customers SET name = 'w2' WHERE id = 1")
        # a window that ends between the two changes
        window = (after_first - position).total_seconds() + 1
        self._run("merge", max_window=f"{window:.3f}s")
        self._expect(
            "max_window replicates only the first change",
            self._dest("SELECT name FROM merge.customers WHERE id = 1"),
            [("w1",)],
        )
        self._expect(
            "position moves to the end of the window",
            self._saved_position("merge") - position,
            datetime.timedelta(seconds=round(window, 3)),
        )
        self._run("merge")
        self._expect(
            "the next run continues",
            self._dest("SELECT name FROM merge.customers WHERE id = 1"),
            [("w2",)],
        )
        self._dml("UPDATE customers SET name = 'Ann' WHERE id = 1")
        self._run("merge")

    def step_snapshot_and_change_types_match(self) -> None:
        self._dml(f"INSERT customers ({CUSTOMER_COLUMNS}) VALUES (101, {FULL_ROW})")
        self._run("merge")
        columns = [c.strip() for c in CUSTOMER_COLUMNS.split(",")[1:]]
        select = ", ".join(f"{c}::VARCHAR" for c in columns)
        snapshot_row, change_row = self._dest(
            f"SELECT {select} FROM merge.customers WHERE id IN (1, 101) ORDER BY id"
        )
        self._expect("snapshot row equals replicated row", change_row, snapshot_row)
        self._expect(
            "values",
            snapshot_row,
            (
                "Ann",
                "12.345000000",
                "1.5",
                "2.5",
                "true",
                "1990-05-06",
                "2024-01-02 03:04:05.123456+00",
                "\\x00\\x01",
                '{"address":{"city":"Hanoi","zip":"10000"},"vip":true}',
                '["a","b"]',
                "[7,null,9007199254740993]",
                '[0.5,"NaN"]',
            ),
        )

    def step_schema_evolution(self) -> None:
        self._ddl("ALTER TABLE customers ADD COLUMN tier INT64")
        self._dml(
            "UPDATE customers SET tier = 3 WHERE id = 2",
            "INSERT customers (id, name, tier) VALUES (5, 'Eve', 1)",
        )
        self._run("merge")
        self._expect("added column type", self._columns("merge", "customers").get("tier"), "BIGINT")
        self._expect(
            "added column values",
            self._dest("SELECT id, tier FROM merge.customers WHERE id IN (1, 2, 5) ORDER BY id"),
            [(1, None), (2, 3), (5, 1)],
        )
        self._ddl("ALTER TABLE customers DROP COLUMN tier")
        self._dml("UPDATE customers SET name = 'Eva' WHERE id = 5")
        self._run("merge")
        self._expect(
            "dropped column stays in the destination, new rows load without it",
            self._dest("SELECT name, tier FROM merge.customers WHERE id = 5"),
            [("Eva", None)],
        )

    def step_new_table(self) -> None:
        self._ddl(
            "CREATE TABLE products (sku STRING(20) NOT NULL, price FLOAT64,"
            " price2 FLOAT64 AS (price * 2) STORED) PRIMARY KEY (sku)"
        )
        self._dml("INSERT products (sku, price) VALUES ('a', 1.0), ('b', 2.0)")
        self._run("merge")
        self._expect(
            "new table snapshot",
            self._dest("SELECT sku, price FROM merge.products ORDER BY sku"),
            [("a", 1.0), ("b", 2.0)],
        )
        self._dml(
            "UPDATE products SET price = 3.0 WHERE sku = 'b'", "INSERT products (sku) VALUES ('c')"
        )
        self._run("merge")
        self._expect(
            "new table replicated",
            self._dest("SELECT sku, price FROM merge.products ORDER BY sku"),
            [("a", 1.0), ("b", 3.0), ("c", None)],
        )
        self._expect(
            "generated column is not replicated",
            "price2" in self._columns("merge", "products"),
            False,
        )

    def step_append(self) -> None:
        self._run("events", write_disposition="append", include_tables="orders")
        self._expect(
            "append snapshot", self._dest("SELECT id FROM events.orders ORDER BY id"), [(1,), (3,)]
        )
        self._dml("UPDATE orders SET total = NUMERIC '1' WHERE id = 3")
        self._dml("UPDATE orders SET total = NUMERIC '2' WHERE id = 3")
        self._dml("DELETE FROM orders WHERE id = 3")
        self._run("events", write_disposition="append", include_tables="orders")
        rows = self._dest(
            "SELECT total::VARCHAR, _dlt_deleted_ts IS NOT NULL FROM events.orders"
            " WHERE id = 3 AND _dlt_lsn > 0 ORDER BY _dlt_lsn"
        )
        self._expect(
            "every change is a row, the delete keeps the old values",
            rows,
            [("1.000000000", False), ("2.000000000", False), ("2.000000000", True)],
        )
        self._expect("other tables are not loaded", self._columns("events", "customers"), {})

    def _source_customers(self) -> List[Tuple[Any, ...]]:
        return [tuple(r) for r in self._source_rows("SELECT id, name FROM customers ORDER BY id")]

    def step_reset(self) -> None:
        self._dml("UPDATE customers SET name = 'Reset' WHERE id = 1")
        self._run("merge", reset=True)
        self._expect(
            "reset upserts a new snapshot",
            self._dest("SELECT id, name FROM merge.customers ORDER BY id"),
            self._source_customers(),
        )
        self._expect(
            "all rows come from the new snapshot",
            self._dest(
                "SELECT count(DISTINCT _dlt_load_id), count(*) FILTER (WHERE _dlt_lsn > 0) FROM"
                " merge.customers"
            ),
            [(1, 0)],
        )
        # the position saved by the reset run is used by the next run
        self._dml("UPDATE customers SET name = 'After' WHERE id = 1")
        self._run("merge")
        self._expect(
            "replication continues after reset",
            self._dest("SELECT name FROM merge.customers WHERE id = 1"),
            [("After",)],
        )
        self._expect(
            "snapshot is not taken again",
            self._dest(
                "SELECT count(DISTINCT _dlt_load_id), count(*) FROM merge.customers"
                " WHERE _dlt_lsn = 0"
            ),
            [(1, len(self._source_customers()) - 1)],
        )

    def step_refresh_drop_sources(self) -> None:
        pipeline = dlt.pipeline(
            pipeline_name="spanner_e2e_merge",
            dataset_name="merge",
            pipelines_dir=self._pipelines_dir,
            destination=dlt.destinations.duckdb(self.duckdb_connection),
        )
        pipeline.run(self._source(), refresh="drop_sources")
        self._expect(
            "drop_sources rebuilds the tables from a new snapshot",
            self._dest("SELECT id, name FROM merge.customers ORDER BY id"),
            self._source_customers(),
        )
        columns = self._columns("merge", "customers")
        self._expect(
            "rebuilt table has no dropped columns",
            "tier" in columns,
            False,
        )
        self._expect(
            "rebuilt table holds only snapshot rows",
            self._dest("SELECT count(*) FROM merge.customers WHERE _dlt_lsn <> 0"),
            [(0,)],
        )
        self._dml("DELETE FROM customers WHERE id = 1")
        self._run("merge")
        self._expect(
            "replication continues after drop_sources",
            self._dest("SELECT id FROM merge.customers WHERE id = 1"),
            [],
        )

    def _expect_run_error(self, label: str, needle: str, dataset: str, **kwargs: Any) -> None:
        try:
            self._run(dataset, **kwargs)
        except Exception as ex:
            cause: BaseException
            text, cause = str(ex), ex
            while needle not in text and cause.__cause__ is not None:
                cause = cause.__cause__
                text = str(cause)
            if needle not in text:
                raise AssertionError(f"{label}: expected {needle!r}, got {ex!r}") from ex
            print(f"   ✓ {label}")
            return
        raise AssertionError(f"{label}: the run did not fail")

    def step_chunked_snapshot_keys(self) -> None:
        # a composite key over every key type the chunks page by, NULL in non-first columns
        self._ddl(
            "CREATE TABLE keyed (k_str STRING(50), k_bytes BYTES(20), k_ts TIMESTAMP, k_date DATE,"
            " k_num NUMERIC, k_bool BOOL, k_int INT64, v STRING(20))"
            " PRIMARY KEY (k_str, k_bytes, k_ts, k_date, k_num, k_bool, k_int)"
        )
        ts, day = "TIMESTAMP '2026-01-02T03:04:05.123456789Z'", "DATE '2026-01-02'"
        values = [
            f"(\"it's\", b'\\x00\\'', {ts}, {day}, NUMERIC '1.5', TRUE, 1, 'quote 1')",
            f"(\"it's\", b'\\x00\\'', {ts}, {day}, NUMERIC '1.5', TRUE, 2, 'quote 2')",
            f"(\"it's\", b'\\x00\\'', {ts}, {day}, NUMERIC '1.5', FALSE, -5, 'quote false')",
            f"(\"it's\", b'\\x01', {ts}, {day}, NUMERIC '-3', TRUE, 1, 'quote other bytes')",
            (
                "('back\\\\slash', b'b', TIMESTAMP '2000-01-01T00:00:00Z', DATE '1999-12-31',"
                " NUMERIC '0', TRUE, 7, 'backslash')"
            ),
            (
                "('✓ unicode', b'', TIMESTAMP '1970-01-01T00:00:00Z', DATE '1970-01-01',"
                " NUMERIC '0.000000001', FALSE, -1, 'unicode')"
            ),
            (
                "('z', b'z', TIMESTAMP '2001-01-01T00:00:00Z', DATE '2001-01-01', NUMERIC '9',"
                " TRUE, 0, 'z')"
            ),
        ]
        self._dml(
            "INSERT keyed (k_str, k_bytes, k_ts, k_date, k_num, k_bool, k_int, v) VALUES "
            + ", ".join(values)
        )
        expected = sorted(row[0] for row in self._source_rows("SELECT v FROM keyed"))
        self._expect("keyed source rows", len(expected), len(values))
        for chunk_size in (1, 3):
            dataset = f"chunks{chunk_size}"
            self._run(dataset, include_tables="keyed", snapshot_chunk_size=chunk_size)
            self._expect(
                f"chunks of {chunk_size} read every row once",
                sorted(row[0] for row in self._dest(f"SELECT v FROM {dataset}.keyed")),
                expected,
            )

        # NULL key values cannot be merged: fail fast, in the change stream and in snapshots
        self._dml(
            "INSERT keyed (k_str, k_bytes, k_ts, k_date, k_num, k_bool, k_int, v)"
            " VALUES ('n', NULL, NULL, NULL, NULL, NULL, NULL, 'null keys')"
        )
        self._expect_run_error(
            "a change with NULL key values fails the run",
            "NULL in primary key",
            "chunks1",
            include_tables="keyed",
            snapshot_chunk_size=1,
        )
        self._expect_run_error(
            "a snapshot with NULL key values fails the run",
            "NULL in primary key",
            "nullkeys",
            include_tables="keyed",
            snapshot_chunk_size=3,
        )


def main() -> None:
    test = SpannerReplicationE2eTest(
        test_name="spanner_replication_e2e_test",
        docker_config={
            "image": "gcr.io/cloud-spanner-emulator/emulator:latest",
            "name": "spanner-emulator",
            "ports": {"9010/tcp": 9010, "9020/tcp": 9020},
        },
        source_ready_timeout=120,
        source_ready_delay=2,
    )
    if not test.run_test_suite():
        exit(1)


if __name__ == "__main__":
    main()
