import time
from typing import Any, List, Literal, Tuple

import pymysql  # type: ignore[import-untyped]
from cdcx import CdcxError

from dlt.extract.source import DltSource
from dlt.sources.credentials import ConnectionStringCredentials
from dlt.sources.mysql_replication import mysql_replication

from base_dlt_e2e import DltE2eTest, assert_checkpoint_survives_load_failure  # type: ignore[import-not-found]


class MySQLReplicationE2eTest(DltE2eTest):
    """E2E test for MySQL replication using the base DLT E2E framework."""

    # MySQL configuration
    server_id: int = 123456
    schema_name: str = "inventory"
    test_table: str = "customers"

    @property
    def mysql_credentials(self) -> ConnectionStringCredentials:
        return ConnectionStringCredentials(
            f"mysql://debezium:dbz@127.0.0.1:{self.source_port('3306/tcp')}/inventory"
        )

    def check_source_ready(self) -> bool:
        """Check if MySQL is ready to accept connections."""
        try:
            conn = self._get_mysql_connection()
            cursor = conn.cursor()
            cursor.execute("SELECT 1")
            cursor.close()
            conn.close()
            return True
        except Exception:
            return False

    def test_phase(self) -> bool:
        """Run the main test phase with comprehensive replication testing."""
        print("\n🧪 Starting MySQL replication test phase...")

        try:
            # Run the sequential test flow
            return self._run_sequential_test_flow()

        except Exception as e:
            print(f"❌ Test phase failed: {e}")
            import traceback

            traceback.print_exc()
            return False

    def _run_sequential_test_flow(self) -> bool:
        """Run the sequential procedural test flow as specified."""
        print("\n🔄 Starting sequential procedural test flow...")

        # Track row counts for validation
        baseline_count = 0

        try:
            # 1st run (snapshot) - assert by row count of source and destination
            print("\n📊 STEP 1: Initial snapshot")
            if not self._run_pipeline("append-only"):
                return False

            # First, check that all source tables exist in destination
            if not self._check_all_tables_replicated():
                print("❌ STEP 1 FAILED: Not all source tables replicated to destination")
                return False

            # Get baseline counts
            source_count = self._get_source_count()
            dest_count = self._get_dest_count()

            # Show table description before assertion for debugging
            self._describe_destination_table()

            if source_count != dest_count:
                print(
                    f"❌ STEP 1 FAILED: Source count ({source_count}) != Destination count"
                    f" ({dest_count})"
                )
                return False

            baseline_count = dest_count
            print(f"✅ STEP 1 PASSED: Snapshot validation (count: {baseline_count})")

            # 2nd run without changes - assert by row count of destination not change
            print("\n📊 STEP 2: No changes run")
            time.sleep(2)
            if not self._run_pipeline("append-only"):
                return False

            dest_count = self._get_dest_count()

            # Show table description before assertion for debugging
            self._describe_destination_table()

            if dest_count != baseline_count:
                print(f"❌ STEP 2 FAILED: Expected={baseline_count}, actual={dest_count}")
                return False

            print(f"✅ STEP 2 PASSED: No changes validation (count: {dest_count})")

            # 3rd run with insert - assert by row count increase
            print("\n📊 STEP 3: Insert data replication")
            inserted_ids = self._insert_test_data()
            if not inserted_ids:
                print("❌ STEP 3 FAILED: Could not insert test data")
                return False

            time.sleep(2)
            if not self._run_pipeline("append-only"):
                return False

            dest_count = self._get_dest_count()

            # Show table description before assertion for debugging
            self._describe_destination_table()

            if dest_count <= baseline_count:
                print(
                    f"❌ STEP 3 FAILED: count did not increase (before={baseline_count},"
                    f" after={dest_count})"
                )
                return False

            baseline_count = dest_count
            print(f"✅ STEP 3 PASSED: Insert validation (count increased to: {dest_count})")

            # 4th run with update (merge mode) - assert by changed data and same row count
            print("\n📊 STEP 4: Update data replication (merge mode)")
            updated_ids = self._update_test_data()
            if not updated_ids:
                print("❌ STEP 4 FAILED: Could not update test data")
                return False

            time.sleep(2)
            if not self._run_pipeline("merge"):
                return False

            dest_count = self._get_dest_count()

            # Show table description before assertion for debugging
            self._describe_destination_table()

            if dest_count != baseline_count:
                print(
                    f"❌ STEP 4 FAILED: count changed (before={baseline_count}, after={dest_count})"
                )
                return False

            # Verify the updated data
            if not self._verify_updated_data(updated_ids[0]):
                print("❌ STEP 4 FAILED: data not updated")
                return False

            print(f"✅ STEP 4 PASSED: Update merge validation (count: {dest_count})")

            # 5th run with delete (merge mode) - assert by row count decrease
            print("\n📊 STEP 5: Delete data replication (merge mode)")
            deleted_ids = self._delete_test_data()
            if not deleted_ids:
                print("❌ STEP 5 FAILED: Could not delete test data")
                return False

            time.sleep(2)
            if not self._run_pipeline("merge"):
                return False

            dest_count = self._get_dest_count()

            # Show table description before assertion for debugging
            self._describe_destination_table()

            if dest_count >= baseline_count:
                print(
                    f"❌ STEP 5 FAILED: count did not decrease (before={baseline_count},"
                    f" after={dest_count})"
                )
                return False

            baseline_count = dest_count
            print(f"✅ STEP 5 PASSED: Delete merge validation (count decreased to: {dest_count})")

            # 6th run with update (append-only mode) - assert by latest record and count increase
            print("\n📊 STEP 6: Update data replication (append-only mode)")
            updated_ids_append = self._update_test_data()
            if not updated_ids_append:
                print("❌ STEP 6 FAILED: Could not update test data")
                return False

            time.sleep(2)
            if not self._run_pipeline("append-only"):
                return False

            dest_count = self._get_dest_count()

            # Show table description before assertion for debugging
            self._describe_destination_table()

            if dest_count <= baseline_count:
                print(
                    f"❌ STEP 6 FAILED: count did not increase (before={baseline_count},"
                    f" after={dest_count})"
                )
                return False

            # Verify the updated data in append-only mode
            if not self._verify_latest_record_updated(updated_ids_append[0]):
                print("❌ STEP 6 FAILED: updated data not found in append-only mode")
                return False

            baseline_count = dest_count
            print(
                "✅ STEP 6 PASSED: Update append-only validation (count increased to:"
                f" {dest_count})"
            )

            # 7th run with delete (append-only mode) - assert by latest record and count increase
            print("\n📊 STEP 7: Delete data replication (append-only mode)")
            deleted_ids_append = self._delete_test_data()
            if not deleted_ids_append:
                print("❌ STEP 7 FAILED: Could not delete test data")
                return False

            time.sleep(2)
            if not self._run_pipeline("append-only"):
                return False

            dest_count = self._get_dest_count()

            # Show table description before assertion for debugging
            self._describe_destination_table()

            if dest_count <= baseline_count:
                print(
                    f"❌ STEP 7 FAILED: count did not increase (before={baseline_count},"
                    f" after={dest_count})"
                )
                return False

            # Verify the deleted data in append-only mode
            if not self._verify_latest_record_deleted(deleted_ids_append[0]):
                print("❌ STEP 7 FAILED: deleted record not marked in append-only mode")
                return False

            print(
                "✅ STEP 7 PASSED: Delete append-only validation (count increased to:"
                f" {dest_count})"
            )

            # STEP 8: reset takes a new snapshot, which merge upserts by key
            print("\n📊 STEP 8: Reset (merge mode)")
            if not self._run_pipeline("merge", reset=True):
                return False
            source_count = self._get_source_count()
            snapshot = self._reset_snapshot_counts()
            if snapshot != (source_count, source_count, source_count):
                print(
                    "❌ STEP 8 FAILED: expected one snapshot row per source row"
                    f" ({source_count}), got (rows, keys, rows of those keys) = {snapshot}"
                )
                return False
            updated_ids = self._update_test_data()
            if not updated_ids:
                print("❌ STEP 8 FAILED: Could not update test data")
                return False
            time.sleep(2)
            if not self._run_pipeline("merge"):
                return False
            if not self._verify_updated_data(updated_ids[0]):
                print("❌ STEP 8 FAILED: replication did not continue after reset")
                return False
            print(f"✅ STEP 8 PASSED: Reset snapshot validation (rows: {source_count})")

            # STEP 9: a run stops after max_batches; the next run continues
            print("\n📊 STEP 9: max_batches (merge mode)")
            new_ids = self._insert_test_data()
            time.sleep(2.1)  # the next insert gets new ids
            new_ids += self._insert_test_data()
            if len(new_ids) != 4:
                print("❌ STEP 9 FAILED: Could not insert test data")
                return False
            time.sleep(2)

            def replicated() -> int:
                ids = ", ".join(str(i) for i in new_ids)
                return self.query_duckdb(
                    f"SELECT count(DISTINCT id) FROM {self.test_table} WHERE id IN ({ids})"
                ).fetchone()[0]

            if not self._run_pipeline("merge", batch_size=1, max_batches=1):
                return False
            partial = replicated()
            if not 0 < partial < 4:
                print(f"❌ STEP 9 FAILED: expected a partial run, got {partial} of 4 new rows")
                return False
            if not self._run_pipeline("merge"):
                return False
            if replicated() != 4:
                print(f"❌ STEP 9 FAILED: the next run did not continue ({replicated()} of 4 rows)")
                return False
            print(f"✅ STEP 9 PASSED: max_batches ({partial} of 4 new rows, then all)")

            # STEP 10: primary key update and a savepoint inside one transaction
            print("\n📊 STEP 10: Primary key update and savepoint (merge mode)")
            time.sleep(2.1)  # new ids
            ids = self._insert_test_data()
            if len(ids) != 2:
                print("❌ STEP 10 FAILED: Could not insert test data")
                return False
            moved_id = ids[0] + 500000
            conn = self._get_mysql_admin_connection()
            cursor = conn.cursor()
            cursor.execute("START TRANSACTION")
            cursor.execute(
                f"UPDATE {self.test_table} SET id = %s WHERE id = %s", (moved_id, ids[0])
            )
            cursor.execute("SAVEPOINT s1")
            cursor.execute(
                f"UPDATE {self.test_table} SET last_name = 'SP' WHERE id = %s", (ids[1],)
            )
            conn.commit()
            cursor.close()
            conn.close()
            time.sleep(2)
            if not self._run_pipeline("merge", batch_size=1):
                return False
            rows = self.query_duckdb(
                f"SELECT id, last_name FROM {self.test_table}"
                f" WHERE id IN ({ids[0]}, {moved_id}, {ids[1]}) ORDER BY id"
            ).fetchall()
            expected = sorted([(ids[1], "SP"), (moved_id, "User")])
            if sorted(rows) != expected:
                print(f"❌ STEP 10 FAILED: expected {expected}, got {rows}")
                return False
            print("✅ STEP 10 PASSED: old key deleted, savepoint did not split the transaction")

            print("\n📊 STEP 11: XA transactions (merge mode)")
            base = int(time.time()) % 100000 + 700000
            committed_id, plain_id, rolled_back_id, one_phase_id = range(base, base + 4)

            def execute(*statements: str) -> None:
                conn = self._get_mysql_admin_connection()
                cursor = conn.cursor()
                for statement in statements:
                    cursor.execute(statement)
                conn.commit()
                cursor.close()
                conn.close()

            def insert(row_id: int) -> str:
                return (
                    f"INSERT INTO {self.test_table} (id, first_name, last_name, email)"
                    f" VALUES ({row_id}, 'XA', 'User', 'xa.{row_id}@example.com')"
                )

            def loaded() -> List[int]:
                return sorted(
                    r[0]
                    for r in self.query_duckdb(
                        f"SELECT id FROM {self.test_table}"
                        f" WHERE id BETWEEN {base} AND {one_phase_id}"
                    ).fetchall()
                )

            execute(
                f"XA START 'dlt{base}'",
                insert(committed_id),
                f"XA END 'dlt{base}'",
                f"XA PREPARE 'dlt{base}'",
            )
            execute(
                insert(plain_id),
                "CREATE TABLE t_xa_new (id int PRIMARY KEY)",
                "INSERT INTO t_xa_new VALUES (1)",
            )
            execute(
                f"XA START 'dlt{base}r'",
                insert(rolled_back_id),
                f"XA END 'dlt{base}r'",
                f"XA PREPARE 'dlt{base}r'",
            )
            if not self._run_pipeline("merge", batch_size=1):
                return False
            if loaded() != [plain_id]:
                print(f"❌ STEP 11 FAILED: only the unrelated transaction should load: {loaded()}")
                return False
            if ("t_xa_new",) in self.query_duckdb("SHOW TABLES").fetchall():
                print("❌ STEP 11 FAILED: a new table was snapshotted ahead of its CDC checkpoint")
                return False
            execute(
                f"XA COMMIT 'dlt{base}'",
                f"XA ROLLBACK 'dlt{base}r'",
                f"XA START 'dlt{base}o'",
                insert(one_phase_id),
                f"XA END 'dlt{base}o'",
                f"XA COMMIT 'dlt{base}o' ONE PHASE",
            )
            for _ in range(2):
                if not self._run_pipeline("merge", batch_size=1):
                    return False
                if loaded() != [committed_id, plain_id, one_phase_id]:
                    print(f"❌ STEP 11 FAILED: expected only committed rows, got {loaded()}")
                    return False
                if self.query_duckdb("SELECT id FROM t_xa_new").fetchall() != [(1,)]:
                    print("❌ STEP 11 FAILED: new table did not converge after XA resolved")
                    return False
            print("✅ STEP 11 PASSED: XA commit, rollback and one-phase commit without reset")

            if not self._step_ddl():
                return False
            if not self._step_truncate():
                return False
            if not self._step_keyless():
                return False
            self._step_load_failure()

            # If we got here, all tests passed
            print("\n🎉 All tests passed successfully!")
            return True

        except Exception as e:
            print(f"❌ Test failed with error: {e}")
            import traceback

            traceback.print_exc()
            return False

        return True

    def _exec_mysql(self, *statements) -> None:
        conn = self._get_mysql_admin_connection()
        cursor = conn.cursor()
        for statement in statements:
            cursor.execute(statement)
        conn.commit()
        cursor.close()
        conn.close()

    def _query_mysql(self, sql: str) -> List[Tuple[Any, ...]]:
        conn = self._get_mysql_admin_connection()
        cursor = conn.cursor()
        cursor.execute(sql)
        rows = list(cursor.fetchall())
        cursor.close()
        conn.close()
        return rows

    def _step_ddl(self) -> bool:
        """STEP 12: rows logged before DDL statements decode with the layout of their time."""
        print("\n📊 STEP 12: DDL between replicated rows (merge mode)")
        self._exec_mysql(
            "DROP TABLE IF EXISTS t_ddl",
            "CREATE TABLE t_ddl (id int unsigned NOT NULL PRIMARY KEY, a varchar(10),"
            " st enum('x','y','z'), tags set('r','g','b'), u int unsigned, w bigint unsigned)",
            "INSERT INTO t_ddl VALUES (1, 'a', 'x', 'g', 1, 18446744073709551615)",
        )
        time.sleep(1)
        if not self._run_pipeline("merge"):
            return False
        self._exec_mysql(
            "INSERT INTO t_ddl VALUES (2, 'b', 'y', 'b,r', 4294967295, 18446744073709551614)",
            "ALTER TABLE t_ddl ADD COLUMN c int AFTER id",
            "INSERT INTO t_ddl (id, c, a, st, tags, u, w) VALUES (3, 7, 'c', 'z', '', 3, 0)",
            "INSERT INTO t_ddl (id, c, a, st, tags, u, w) VALUES (4, 8, 'd', 'x', 'r,g,b', 4, 1)",
        )
        time.sleep(1)
        if not self._run_pipeline("merge"):
            return False
        rows = {
            r[0]: r[1:]
            for r in self.query_duckdb(
                "SELECT id, a, c, st, tags, u, w FROM t_ddl ORDER BY id"
            ).fetchall()
        }
        expected = {
            1: ("a", None, "x", "g", 1, 18446744073709551615),
            2: ("b", None, "y", "r,b", 4294967295, 18446744073709551614),
            3: ("c", 7, "z", "", 3, 0),
            4: ("d", 8, "x", "r,g,b", 4, 1),
        }
        if {k: tuple(v) for k, v in rows.items()} != expected:
            print(f"❌ STEP 12 FAILED: expected {expected}, got {rows}")
            return False
        self._exec_mysql(
            "UPDATE t_ddl SET st = 'z' WHERE id = 3",
            "ALTER TABLE t_ddl RENAME COLUMN st TO st2",
            "UPDATE t_ddl SET st2 = 'y' WHERE id = 4",
        )
        if not self._run_pipeline("merge"):
            return False
        renamed = self.query_duckdb("SELECT st, st2 FROM t_ddl WHERE id IN (3, 4) ORDER BY id")
        if renamed.fetchall() != [("z", None), (None, "y")]:
            print("❌ STEP 12 FAILED: renaming an enum column changed historical decoding")
            return False
        self._exec_mysql(
            "INSERT INTO t_ddl (id, c, a, st2, tags, u) VALUES (5, 9, 'e', 'y', NULL, 5)",
            "ALTER TABLE t_ddl DROP COLUMN a, ALGORITHM=INPLACE",
        )
        if not self._run_pipeline("merge", native_error="snapshot"):
            return False
        if self.query_duckdb("SELECT count(*) FROM t_ddl WHERE id = 5").fetchone()[0]:
            print("❌ STEP 12 FAILED: unread rows before DROP COLUMN were loaded")
            return False
        if not self._run_pipeline("merge", reset=True):
            return False
        if self.query_duckdb("SELECT c, st2, u FROM t_ddl WHERE id = 5").fetchone() != (9, "y", 5):
            print("❌ STEP 12 FAILED: fresh snapshot did not recover the row after DROP COLUMN")
            return False
        print(
            "✅ STEP 12 PASSED: additive DDL and rename replayed; destructive DDL failed explicitly"
        )
        return True

    def _step_truncate(self) -> bool:
        """STEP 13: TRUNCATE replaces the table with a new snapshot in the next run."""
        print("\n📊 STEP 13: TRUNCATE (merge mode)")
        self._exec_mysql(
            "DROP TABLE IF EXISTS t_trunc",
            "CREATE TABLE t_trunc (id int PRIMARY KEY, v varchar(10))",
            "INSERT INTO t_trunc VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        )
        time.sleep(1)
        if not self._run_pipeline("merge"):
            return False
        self._exec_mysql(
            "INSERT INTO t_trunc VALUES (4, 'd')",
            "TRUNCATE TABLE t_trunc",
            "INSERT INTO t_trunc VALUES (10, 'x'), (11, 'y')",
        )
        time.sleep(1)
        if not self._run_pipeline("merge"):
            return False
        self._exec_mysql("INSERT INTO t_trunc VALUES (12, 'z')")
        time.sleep(1)
        if not self._run_pipeline("merge"):  # new snapshot
            return False
        source = sorted(self._query_mysql("SELECT id, v FROM t_trunc"))
        dest = sorted(self.query_duckdb("SELECT id, v FROM t_trunc").fetchall())
        if source != dest:
            print(f"❌ STEP 13 FAILED: source {source} != destination {dest}")
            return False
        self._exec_mysql(
            "INSERT INTO t_trunc VALUES (13, 'w')", "DELETE FROM t_trunc WHERE id = 10"
        )
        time.sleep(1)
        if not self._run_pipeline("merge"):
            return False
        source = sorted(self._query_mysql("SELECT id, v FROM t_trunc"))
        dest = sorted(self.query_duckdb("SELECT id, v FROM t_trunc").fetchall())
        if source != dest:
            print(f"❌ STEP 13 FAILED: after the new snapshot {source} != {dest}")
            return False
        print(f"✅ STEP 13 PASSED: TRUNCATE replaced by a new snapshot ({dest})")
        return True

    def _step_keyless(self) -> bool:
        """A usable unique index can identify rows; a nullable unique index cannot."""
        print("\n📊 STEP 14: Tables without a primary key")
        self._exec_mysql(
            "DROP TABLE IF EXISTS t_nokey",
            "CREATE TABLE t_nokey (a int, b varchar(10), d decimal(10, 2), f float,"
            " ts timestamp(6) NULL, dt datetime, j json, e enum('p','q'), s set('m','n'),"
            " bl varbinary(4), u bigint unsigned, UNIQUE KEY nullable_key (a))",
            "CREATE TABLE t_index_identity (tenant int NOT NULL, id int NOT NULL, v varchar(10),"
            " UNIQUE KEY identity_key (id, tenant), UNIQUE KEY nullable_key (v))",
            "INSERT INTO t_index_identity VALUES (1, 1, 'one'), (2, 1, 'two'), (1, 2, 'delete')",
            "INSERT INTO t_nokey VALUES"
            " (1, 'x', 10.50, 1.1, '2024-01-02 03:04:05.123456', '2024-01-02 03:04:05',"
            "  '{\"k\": [1, 2]}', 'p', 'n,m', 0x00ff, 5),"
            " (2, 'y', 0, 2.5, NULL, NULL, '[]', 'q', '', 0x01, NULL),"
            " (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
        )
        time.sleep(1)
        if not self._run_pipeline("merge"):
            return False
        query = "SELECT tenant, id, v FROM t_index_identity ORDER BY tenant, id"
        rows = self.query_duckdb(query).fetchall()
        if rows != [(1, 1, "one"), (1, 2, "delete"), (2, 1, "two")]:
            print(f"❌ STEP 14 FAILED: the indexed snapshot contained {rows}")
            return False
        self._exec_mysql(
            "UPDATE t_index_identity SET id = 3, v = 'moved' WHERE tenant = 1 AND id = 1",
            "DELETE FROM t_index_identity WHERE tenant = 1 AND id = 2",
            "UPDATE t_nokey SET b = 'z' WHERE a = 2",
            "DELETE FROM t_nokey WHERE a = 1",
            "UPDATE t_nokey SET b = 'n' WHERE a = 3",
            "INSERT INTO t_nokey (a, b) VALUES (4, 'w')",
        )
        time.sleep(1)
        if not self._run_pipeline("merge"):
            return False
        rows = self.query_duckdb(query).fetchall()
        if rows != [(1, 3, "moved"), (2, 1, "two")]:
            print(f"❌ STEP 14 FAILED: composite unique index changes produced {rows}")
            return False
        if ("t_nokey",) in self.query_duckdb("SHOW TABLES").fetchall():
            print("❌ STEP 14 FAILED: table with only a nullable unique index was replicated")
            return False
        print("✅ STEP 14 PASSED: composite unique index merged; truly keyless table skipped")
        return True

    def _step_load_failure(self) -> None:
        print("\n📊 STEP 15: CDC checkpoint after a destination load failure")
        server_id = self.server_id + 1
        self._exec_mysql(
            "CREATE TABLE t_checkpoint (id int PRIMARY KEY, v varchar(10) NOT NULL)",
            "INSERT INTO t_checkpoint VALUES (1, 'same')",
        )

        def source() -> DltSource:
            return mysql_replication(
                credentials=self.mysql_credentials,
                server_id=server_id,
                schema_name=self.schema_name,
                include_tables=["t_checkpoint"],
                write_disposition="append",
            )

        assert_checkpoint_survives_load_failure(
            self,
            source,
            str(server_id),
            lambda: self._exec_mysql("INSERT INTO t_checkpoint VALUES (2, 'same')"),
        )
        print("✅ STEP 15 PASSED: failed load preserved the checkpoint; fresh worker replayed")

    def _reset_snapshot_counts(self) -> Tuple[int, int, int]:
        """Rows and keys of the latest load, and destination rows with those keys."""
        latest = f"(SELECT max(_dlt_load_id) FROM {self.test_table})"
        return self.query_duckdb(
            "SELECT count(*), count(DISTINCT id),"
            f" (SELECT count(*) FROM {self.test_table} WHERE id IN"
            f"   (SELECT id FROM {self.test_table} WHERE _dlt_load_id = {latest}))"
            f" FROM {self.test_table} WHERE _dlt_load_id = {latest}"
        ).fetchone()

    def _run_pipeline(
        self,
        write_mode: Literal["merge", "append-only"],
        reset: bool = False,
        native_error: str | None = None,
        **kwargs: Any,
    ) -> bool:
        """Run the DLT pipeline with specified write mode."""
        try:
            # Create source
            source = mysql_replication(
                credentials=self.mysql_credentials,
                server_id=self.server_id,
                schema_name=self.schema_name,
                write_disposition="append" if write_mode == "append-only" else write_mode,
                reset=reset,
                **kwargs,
            )

            # Run pipeline using base class helper
            load_info = self.run_dlt_pipeline(
                pipeline_kwargs={
                    "pipeline_name": "mysql_replication_e2e_test",
                    "dataset_name": "mysql_replication",
                },
                run_kwargs={
                    "data": source,
                    "loader_file_format": "parquet",
                    "schema_contract": "evolve",
                },
            )

            if native_error:
                print(f"❌ Expected cdcx to fail with {native_error!r}")
                return False
            if load_info.has_failed_jobs:
                print("❌ Pipeline has failed jobs:")
                for job in load_info.failed_jobs:
                    print(f"  - {job}")
                return False

            return True

        except Exception as e:
            cause = e
            while cause is not None:
                if isinstance(cause, CdcxError) and native_error and native_error in str(cause):
                    return True
                cause = cause.__cause__ or cause.__context__
            print(f"❌ Pipeline execution failed: {e}")
            return False

    def _get_source_count(self) -> int:
        """Get row count from MySQL source."""
        try:
            mysql_conn = self._get_mysql_connection()
            mysql_cursor = mysql_conn.cursor()
            mysql_cursor.execute(f"SELECT COUNT(*) FROM {self.schema_name}.{self.test_table}")
            count = mysql_cursor.fetchone()[0]
            mysql_cursor.close()
            mysql_conn.close()
            return count
        except Exception as e:
            print(f"⚠️  Could not get source count: {e}")
            return 0

    def _get_dest_count(self) -> int:
        """Get row count from DuckDB destination."""
        try:
            result = self.query_duckdb(f"SELECT COUNT(*) FROM {self.test_table}")
            return result.fetchone()[0]
        except Exception as e:
            print(f"⚠️  Could not get destination count: {e}")
            return 0

    def _verify_updated_data(self, record_id: int) -> bool:
        """Verify that a record has been updated in the destination."""
        try:
            # Get the record from source
            mysql_conn = self._get_mysql_connection()
            mysql_cursor = mysql_conn.cursor()
            mysql_cursor.execute(
                f"SELECT email FROM {self.schema_name}.{self.test_table} WHERE id = %s",
                (record_id,),
            )
            source_result = mysql_cursor.fetchone()
            mysql_cursor.close()
            mysql_conn.close()

            if not source_result:
                return False

            source_email = source_result[0]

            # Get the record from destination
            dest_result = self.query_duckdb(
                f"SELECT email FROM {self.test_table} WHERE id = {record_id}"
            )
            dest_row = dest_result.fetchone()

            if not dest_row:
                return False

            dest_email = dest_row[0]

            # Check if emails match (indicating update was replicated)
            return source_email == dest_email

        except Exception as e:
            print(f"⚠️  Could not verify updated data: {e}")
            return False

    def _verify_latest_record_updated(self, record_id: int) -> bool:
        """Verify that the latest record for an ID has updated data in append-only mode."""
        try:
            # Get the latest record for this ID ordered by _dlt_load_id
            result = self.query_duckdb(
                f"SELECT email FROM {self.test_table} WHERE id = {record_id} "
                "ORDER BY CAST(_dlt_load_id AS BIGINT) DESC LIMIT 1"
            )
            latest_row = result.fetchone()

            if not latest_row:
                return False

            # Get the record from source to compare
            mysql_conn = self._get_mysql_connection()
            mysql_cursor = mysql_conn.cursor()
            mysql_cursor.execute(
                f"SELECT email FROM {self.schema_name}.{self.test_table} WHERE id = %s",
                (record_id,),
            )
            source_result = mysql_cursor.fetchone()
            mysql_cursor.close()
            mysql_conn.close()

            if not source_result:
                return False

            # Check if the latest record matches the source
            return latest_row[0] == source_result[0]

        except Exception as e:
            print(f"⚠️  Could not verify latest record updated: {e}")
            return False

    def _verify_latest_record_deleted(self, record_id: int) -> bool:
        """Verify that the latest record for an ID has _dlt_deleted_ts set in append-only mode."""
        try:
            # Get the latest record for this ID ordered by _dlt_load_id
            result = self.query_duckdb(
                f"SELECT _dlt_deleted_ts FROM {self.test_table} WHERE id = {record_id} "
                "ORDER BY CAST(_dlt_load_id AS BIGINT) DESC LIMIT 1"
            )
            latest_row = result.fetchone()

            if not latest_row:
                return False

            # Check if _dlt_deleted_ts is not null
            return latest_row[0] is not None

        except Exception as e:
            print(f"⚠️  Could not verify latest record deleted: {e}")
            return False

    def _validate_data_consistency(
        self, write_mode: str, test_type: str, test_ids: List[int] = None
    ) -> bool:
        """Validate data consistency with specialized validation based on test type."""
        print(
            f"🔍 Validating data consistency (write_mode: {write_mode}, test_type: {test_type},"
            f" test_ids: {test_ids})..."
        )

        try:
            # Check if table exists in DuckDB
            tables_result = self.query_duckdb("SHOW TABLES")
            tables = tables_result.fetchall()
            table_exists = any(self.test_table in str(table) for table in tables)
            if not table_exists:
                print(f"❌ Table '{self.test_table}' not found in DuckDB")
                return False

            # Dispatch to specialized validation methods based on test type
            if test_type == "snapshot":
                return self._validate_snapshot_data()
            elif test_type == "insert":
                return self._validate_insert_data(test_ids)
            elif test_type == "update":
                return self._validate_update_data(write_mode, test_ids)
            elif test_type == "delete":
                return self._validate_delete_data(write_mode, test_ids)
            else:
                print(f"❌ Unknown test type: {test_type}")
                return False

        except Exception as e:
            print(f"❌ Data validation failed: {e}")
            return False

    def _validate_snapshot_data(self) -> bool:
        """Validate snapshot data using count-based comparison."""
        print("📊 Performing count-based validation for snapshot...")

        # Get MySQL data count
        mysql_conn = self._get_mysql_connection()
        mysql_cursor = mysql_conn.cursor()
        mysql_cursor.execute(f"SELECT COUNT(*) FROM {self.test_table}")
        mysql_count = mysql_cursor.fetchone()[0]
        mysql_cursor.close()
        mysql_conn.close()

        # Get DuckDB data count
        duckdb_result = self.query_duckdb(f"SELECT COUNT(*) FROM {self.test_table}")
        duckdb_count = duckdb_result.fetchone()[0]

        print(f"📊 MySQL rows: {mysql_count}, DuckDB rows: {duckdb_count}")
        if mysql_count != duckdb_count:
            print(f"❌ Row count mismatch: MySQL={mysql_count}, DuckDB={duckdb_count}")
            return False

        print("✅ Snapshot validation passed")
        return True

    def _validate_insert_data(self, test_ids: List[int]) -> bool:
        """Validate inserted data by checking presence of specific IDs."""
        if not test_ids:
            print("⚠️  No test IDs provided for insert validation")
            return True

        print(f"🔍 Validating presence of inserted IDs: {test_ids}")

        for test_id in test_ids:
            duckdb_result = self.query_duckdb(
                f"SELECT COUNT(*) FROM {self.test_table} WHERE id = {test_id}"
            )
            count = duckdb_result.fetchone()[0]
            if count == 0:
                print(f"❌ Inserted ID {test_id} not found in DuckDB")
                return False
            print(f"✅ Found inserted ID {test_id} in DuckDB")

        print("✅ Insert validation passed")
        return True

    def _validate_update_data(self, write_mode: str, test_ids: List[int]) -> bool:
        """Validate updated data based on write mode."""
        if not test_ids:
            print("⚠️  No test IDs provided for update validation")
            return True

        print(f"🔍 Validating updates for IDs: {test_ids} in {write_mode} mode")

        if write_mode == "append-only":
            # Check for _dlt_deleted_ts column and multiple rows for updated IDs
            try:
                # Check if _dlt_deleted_ts column exists
                duckdb_result = self.query_duckdb(
                    "SELECT column_name FROM information_schema.columns WHERE table_name ="
                    f" '{self.test_table}' AND column_name = '_dlt_deleted_ts'"
                )
                if not duckdb_result.fetchall():
                    print("❌ _dlt_deleted_ts column not found in append-only mode")
                    return False
                print("✅ _dlt_deleted_ts column exists")

                # Check for multiple rows for updated IDs (old + new)
                for test_id in test_ids:
                    duckdb_result = self.query_duckdb(
                        f"SELECT COUNT(*) FROM {self.test_table} WHERE id = {test_id}"
                    )
                    count = duckdb_result.fetchone()[0]
                    if count < 2:
                        print(f"❌ Expected multiple rows for updated ID {test_id}, found {count}")
                        return False
                    print(f"✅ Found {count} rows for updated ID {test_id} (append-only)")

            except Exception as e:
                print(f"❌ Error validating append-only updates: {e}")
                return False

        elif write_mode == "merge":
            # Direct source-destination comparison
            for test_id in test_ids:
                # Get data from MySQL
                mysql_conn = self._get_mysql_connection()
                mysql_cursor = mysql_conn.cursor()
                mysql_cursor.execute(
                    f"SELECT id, first_name, last_name, email FROM {self.test_table} WHERE id ="
                    f" {test_id}"
                )
                mysql_row = mysql_cursor.fetchone()
                mysql_cursor.close()
                mysql_conn.close()

                # Get data from DuckDB
                duckdb_result = self.query_duckdb(
                    f"SELECT id, first_name, last_name, email FROM {self.test_table} WHERE id ="
                    f" {test_id}"
                )
                duckdb_row = duckdb_result.fetchone()

                if mysql_row != duckdb_row:
                    print(
                        f"❌ Data mismatch for updated ID {test_id}: MySQL={mysql_row},"
                        f" DuckDB={duckdb_row}"
                    )
                    return False
                print(f"✅ Data matches for updated ID {test_id}")

        print("✅ Update validation passed")
        return True

    def _validate_delete_data(self, write_mode: str, test_ids: List[int]) -> bool:
        """Validate deleted data based on write mode."""
        if not test_ids:
            print("⚠️  No test IDs provided for delete validation")
            return True

        print(f"🔍 Validating deletes for IDs: {test_ids} in {write_mode} mode")

        if write_mode == "append-only":
            # Check for _dlt_deleted_ts and presence of deleted records
            try:
                # Check if _dlt_deleted_ts column exists
                duckdb_result = self.query_duckdb(
                    "SELECT column_name FROM information_schema.columns WHERE table_name ="
                    f" '{self.test_table}' AND column_name = '_dlt_deleted_ts'"
                )
                if not duckdb_result.fetchall():
                    print("❌ _dlt_deleted_ts column not found in append-only mode")
                    return False
                print("✅ _dlt_deleted_ts column exists")

                # Check for deleted records with _dlt_deleted_ts set
                for test_id in test_ids:
                    duckdb_result = self.query_duckdb(
                        f"SELECT COUNT(*) FROM {self.test_table} WHERE id = {test_id} AND"
                        " _dlt_deleted_ts IS NOT NULL"
                    )
                    count = duckdb_result.fetchone()[0]
                    if count == 0:
                        print(
                            f"❌ No deleted record found for ID {test_id} with _dlt_deleted_ts set"
                        )
                        return False
                    print(f"✅ Found deleted record for ID {test_id} with _dlt_deleted_ts")

            except Exception as e:
                print(f"❌ Error validating append-only deletes: {e}")
                return False

        elif write_mode == "merge":
            # Check absence of deleted IDs
            for test_id in test_ids:
                duckdb_result = self.query_duckdb(
                    f"SELECT COUNT(*) FROM {self.test_table} WHERE id = {test_id}"
                )
                count = duckdb_result.fetchone()[0]
                if count > 0:
                    print(f"❌ Deleted ID {test_id} still found in DuckDB (merge mode)")
                    return False
                print(f"✅ Deleted ID {test_id} not found in DuckDB (merge mode)")

        print("✅ Delete validation passed")
        return True

    def _get_mysql_connection(self):
        """Get a direct MySQL connection for testing (replication user)."""
        return pymysql.connect(
            host="127.0.0.1",
            port=self.source_port("3306/tcp"),
            user="debezium",
            password="dbz",
            database="inventory",
            autocommit=True,
        )

    def _get_mysql_admin_connection(self):
        """Get a MySQL connection with admin privileges for data modifications."""
        return pymysql.connect(
            host="127.0.0.1",
            port=self.source_port("3306/tcp"),
            user="mysqluser",
            password="mysqlpw",
            database="inventory",
            autocommit=True,
        )

    def _insert_test_data(self) -> List[int]:
        """Insert test data to trigger replication using admin credentials."""
        print("📝 Attempting to insert test data...")
        test_ids = []

        try:
            conn = self._get_mysql_admin_connection()
            cursor = conn.cursor()

            # Insert two new customer records with high IDs to avoid conflicts
            base_id = int(time.time()) % 100000 + 10000  # Generate a base unique ID

            # First record
            test_id1 = base_id
            cursor.execute(
                f"INSERT INTO {self.test_table} (id, first_name, last_name, email) VALUES (%s, %s,"
                " %s, %s)",
                (test_id1, "Test", "User", f"test.user.{test_id1}@example.com"),
            )
            test_ids.append(test_id1)
            print(f"✅ Inserted test record with ID {test_id1}")

            # Second record with different ID and email
            test_id2 = base_id + 1
            cursor.execute(
                f"INSERT INTO {self.test_table} (id, first_name, last_name, email) VALUES (%s, %s,"
                " %s, %s)",
                (test_id2, "Test", "User2", f"test.user2.{test_id2}@example.com"),
            )
            test_ids.append(test_id2)
            print(f"✅ Inserted test record with ID {test_id2}")

            cursor.close()
            conn.close()
            return test_ids

        except Exception as e:
            print(f"⚠️  Could not insert test data: {e}")
            print("   This might be due to permission restrictions")
            return []

    def _update_test_data(self) -> List[int]:
        """Update test data to trigger replication using admin credentials."""
        print("✏️  Attempting to update test data...")

        try:
            conn = self._get_mysql_admin_connection()
            cursor = conn.cursor()

            # Try to update an existing record
            cursor.execute(f"SELECT id FROM {self.test_table} LIMIT 1")
            result = cursor.fetchone()
            if result:
                test_id = result[0]
                new_email = f"updated.{int(time.time())}.{test_id}@example.com"
                cursor.execute(
                    f"UPDATE {self.test_table} SET email = %s WHERE id = %s",
                    (new_email, test_id),
                )
                print(f"✅ Updated record ID {test_id} with new email: {new_email}")
                cursor.close()
                conn.close()
                return [test_id]
            else:
                print("⚠️  No records found to update")
                cursor.close()
                conn.close()
                return []

        except Exception as e:
            print(f"⚠️  Could not update test data: {e}")
            print("   This might be due to permission restrictions")
            return []

    def _delete_test_data(self) -> List[int]:
        """Delete test data to trigger replication using admin credentials."""
        print("🗑️  Attempting to delete test data...")

        try:
            conn = self._get_mysql_admin_connection()
            cursor = conn.cursor()

            # Find records that we can safely delete (test records we inserted)
            cursor.execute(
                f"SELECT id FROM {self.test_table} WHERE first_name = 'Test' AND last_name = 'User'"
                " LIMIT 1"
            )
            result = cursor.fetchone()
            if result:
                test_id = result[0]
                cursor.execute(f"DELETE FROM {self.test_table} WHERE id = %s", (test_id,))
                print(f"✅ Deleted test record with ID {test_id}")
                cursor.close()
                conn.close()
                return [test_id]
            else:
                # If no test records found, delete the oldest record as a fallback
                cursor.execute(f"SELECT id FROM {self.test_table} ORDER BY id DESC LIMIT 1")
                result = cursor.fetchone()
                if result:
                    test_id = result[0]
                    cursor.execute(f"DELETE FROM {self.test_table} WHERE id = %s", (test_id,))
                    print(f"✅ Deleted record with ID {test_id}")
                    cursor.close()
                    conn.close()
                    return [test_id]
                else:
                    print("⚠️  No records found to delete")
                    cursor.close()
                    conn.close()
                    return []

        except Exception as e:
            print(f"⚠️  Could not delete test data: {e}")
            print("   This might be due to permission restrictions")
            return []

    def _check_all_tables_replicated(self) -> bool:
        """Check that all source tables exist in destination."""
        try:
            # Get source tables
            mysql_conn = self._get_mysql_connection()
            mysql_cursor = mysql_conn.cursor()
            mysql_cursor.execute(f"SHOW TABLES FROM {self.schema_name}")
            source_tables = [row[0] for row in mysql_cursor.fetchall()]
            mysql_cursor.close()
            mysql_conn.close()

            # Get destination tables
            dest_result = self.query_duckdb("SHOW TABLES")
            dest_tables = [row[0] for row in dest_result.fetchall()]

            print(f"📊 Source tables: {source_tables}")
            print(f"📊 Destination tables: {dest_tables}")

            # Check if all source tables exist in destination
            missing_tables = [table for table in source_tables if table not in dest_tables]
            if missing_tables:
                print(f"❌ Missing tables in destination: {missing_tables}")
                return False

            print("✅ All source tables replicated to destination")
            return True

        except Exception as e:
            print(f"⚠️  Could not check table replication: {e}")
            return False

    def _describe_destination_table(self) -> None:
        """Describe the destination table structure and sample data using DuckDB native formatting."""
        try:
            print(f"\n📋 Destination Table Description: {self.test_table}")

            # Use DuckDB's native DESCRIBE for better formatting
            print("\n📊 Table Schema:")
            describe_result = self.query_duckdb(f"DESCRIBE {self.test_table}")
            # Print the result in DuckDB's native table format
            print(describe_result.df().to_string(index=False))

            # Get row count
            count = self._get_dest_count()
            print(f"\n📈 Total rows: {count}")

            # Show sample data if table has rows
            if count > 0:
                print("\n📄 Data:")
                sample_result = self.query_duckdb(f"SELECT * FROM {self.test_table}")
                print(sample_result.df().to_string(index=False))

        except Exception as e:
            print(f"⚠️  Could not describe destination table: {e}")


def main():
    """Run the MySQL replication E2E test suite."""
    test = MySQLReplicationE2eTest(
        test_name="mysql_replication_e2e_test",
        docker_config={
            "image": (
                "quay.io/debezium/example-mysql@sha256:"
                "3ab62da2abdfd6752e52b8b0fd6b5856eccb1fa23a6a1fedb6d5a84aae3e65ba"
            ),
            "ports": {"3306/tcp": ("127.0.0.1", None)},
            "environment": {
                "MYSQL_ROOT_PASSWORD": "debezium",
                "MYSQL_USER": "mysqluser",
                "MYSQL_PASSWORD": "mysqlpw",
            },
        },
        source_ready_timeout=60,
        source_ready_delay=2,
    )

    success = test.run_test_suite()
    if not success:
        exit(1)


if __name__ == "__main__":
    main()
