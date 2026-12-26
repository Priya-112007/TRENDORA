"""Synthetic integration tests for TRENDORA Phase 6 ETL infrastructure.

Uses a completely isolated temporary database (``TRENDORA_ETL_TEST``) placed
strictly on ``D:\\SQLServer\\{Data,Logs}\\`` so ``TRENDORA_DW`` and its
``meta.etl_batch_ledger`` are never touched or polluted. The test database is
created in ``setUpClass`` and dropped in ``tearDownClass``.
"""

from __future__ import annotations

import re
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pyodbc

from src import config as project_config
from src.etl import checkpoints, config as etl_config, db, load_amazon, load_retailrocket, safety

TEST_DB_NAME = "TRENDORA_ETL_TEST"
TEST_DATA_PATH = r"D:\SQLServer\Data\TRENDORA_ETL_TEST.mdf"
TEST_LOG_PATH = r"D:\SQLServer\Logs\TRENDORA_ETL_TEST_log.ldf"

TARGET_TABLE = "dbo.syn_target"
SOURCE_FILE = "synthetic_batch_source.parquet"
FP_V1 = "a" * 64
FP_V2 = "b" * 64

INSERT_SQL = (
    f"INSERT INTO {TARGET_TABLE} (row_id, label, body, amount, rating, event_ts) "
    "VALUES (?, ?, ?, ?, ?, ?)"
)
INPUTSIZES = [
    None,
    (pyodbc.SQL_WVARCHAR, 256, 0),
    (pyodbc.SQL_WVARCHAR, 0, 0),  # 0 => NVARCHAR(MAX)
    (pyodbc.SQL_DECIMAL, 10, 2),
    (pyodbc.SQL_DECIMAL, 2, 1),
    None,
]


def _split_go_batches(sql_text: str) -> list[str]:
    return [b.strip() for b in re.split(r"(?im)^\s*GO\s*$", sql_text) if b.strip()]


class TestETLInfrastructure(unittest.TestCase):
    """End-to-end synthetic tests covering all 9 required Phase 6 scenarios."""

    @classmethod
    def _drop_test_db_if_exists(cls) -> None:
        master = db.connect(database="master", autocommit=True)
        try:
            cur = master.cursor()
            cur.execute(f"SELECT DB_ID(N'{TEST_DB_NAME}')")
            if cur.fetchone()[0] is not None:
                cur.execute(
                    f"ALTER DATABASE [{TEST_DB_NAME}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE"
                )
                cur.execute(f"DROP DATABASE [{TEST_DB_NAME}]")
        finally:
            master.close()

    @classmethod
    def setUpClass(cls) -> None:
        etl_config.configure_session_env_and_dirs()
        cls._drop_test_db_if_exists()

        master = db.connect(database="master", autocommit=True)
        try:
            cur = master.cursor()
            cur.execute(
                f"""
                CREATE DATABASE [{TEST_DB_NAME}]
                ON PRIMARY (
                    NAME = N'{TEST_DB_NAME}_Data',
                    FILENAME = N'{TEST_DATA_PATH}',
                    SIZE = 16MB,
                    FILEGROWTH = 16MB
                )
                LOG ON (
                    NAME = N'{TEST_DB_NAME}_Log',
                    FILENAME = N'{TEST_LOG_PATH}',
                    SIZE = 16MB,
                    FILEGROWTH = 16MB
                )
                """
            )
        finally:
            master.close()

        conn = db.connect(database=TEST_DB_NAME, autocommit=True)
        try:
            cur = conn.cursor()
            ledger_sql = (
                project_config.PROJECT_ROOT / "sql" / "05_create_meta_batch_ledger.sql"
            ).read_text(encoding="utf-8")
            for batch in _split_go_batches(ledger_sql):
                cur.execute(batch)

            cur.execute(
                f"""
                CREATE TABLE {TARGET_TABLE} (
                    row_id    INT                 NOT NULL,
                    label     NVARCHAR(256)       NOT NULL,
                    body      NVARCHAR(MAX)       NOT NULL,
                    amount    DECIMAL(10, 2)      NULL,
                    rating    DECIMAL(2, 1)       NULL,
                    event_ts  DATETIMEOFFSET(3)   NULL,
                    CONSTRAINT PK_syn_target PRIMARY KEY CLUSTERED (row_id),
                    CONSTRAINT CK_syn_amount_nonneg CHECK (amount IS NULL OR amount >= 0)
                )
                """
            )
        finally:
            conn.close()

    @classmethod
    def tearDownClass(cls) -> None:
        cls._drop_test_db_if_exists()

    def setUp(self) -> None:
        conn = db.connect(database=TEST_DB_NAME, autocommit=True)
        try:
            cur = conn.cursor()
            cur.execute(f"DELETE FROM {TARGET_TABLE}")
            cur.execute("DELETE FROM meta.etl_batch_ledger")
        finally:
            conn.close()

    def _count_rows(self) -> int:
        conn = db.connect(database=TEST_DB_NAME, autocommit=True)
        try:
            return db.get_table_row_count(conn, TARGET_TABLE)
        finally:
            conn.close()

    def _count_ledger(self, status: str) -> int:
        conn = db.connect(database=TEST_DB_NAME, autocommit=True)
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT COUNT(*) FROM meta.etl_batch_ledger WHERE [status] = ?",
                (status,),
            )
            return int(cur.fetchone()[0])
        finally:
            conn.close()

    def _run_batch(
        self,
        conn: pyodbc.Connection,
        rows: list[tuple],
        batch_number: int,
        row_offset: int,
        fingerprint: str = FP_V1,
        simulate_ack_loss: bool = False,
        commit: bool = True,
        inputsizes: list | None = None,
    ) -> None:
        cur = conn.cursor()
        db.execute_batch_insert(
            cur,
            INSERT_SQL,
            rows,
            fast_executemany=True,
            inputsizes=INPUTSIZES if inputsizes is None else inputsizes,
        )
        checkpoints.record_committed_batch(
            cur,
            target_table=TARGET_TABLE,
            source_file=SOURCE_FILE,
            source_fingerprint=fingerprint,
            batch_number=batch_number,
            row_offset=row_offset,
            expected_row_count=len(rows),
            committed_row_count=len(rows),
            first_key=str(rows[0][0]),
            last_key=str(rows[-1][0]),
            elapsed_ms=10,
        )
        if commit:
            conn.commit()
            if simulate_ack_loss:
                raise ConnectionResetError("Simulated client ACK loss after SQL COMMIT")

    # 1. Successful insert and ledger commit
    def test_01_successful_batch_insert_and_ledger_commit(self) -> None:
        rows = [
            (1, "item-1", "hello", Decimal("19.99"), Decimal("5.0"), None),
            (2, "item-2", "world", Decimal("0.00"), Decimal("4.0"), None),
            (3, "item-3", "", None, Decimal("3.0"), None),
        ]
        conn = db.connect(database=TEST_DB_NAME, autocommit=False)
        try:
            self._run_batch(conn, rows, batch_number=0, row_offset=0)
        finally:
            conn.close()

        self.assertEqual(self._count_rows(), 3)
        self.assertEqual(self._count_ledger("COMMITTED"), 1)
        self.assertEqual(self._count_ledger("FAILED"), 0)

    # 2. Failed batch rollback (CHECK constraint violation mid-batch)
    def test_02_failed_batch_rollback(self) -> None:
        rows = [
            (1, "ok", "valid row", Decimal("10.00"), Decimal("5.0"), None),
            (2, "bad", "negative amount violates CHECK", Decimal("-1.00"), Decimal("1.0"), None),
        ]
        conn = db.connect(database=TEST_DB_NAME, autocommit=False)
        try:
            with self.assertRaises(pyodbc.IntegrityError):
                self._run_batch(conn, rows, batch_number=0, row_offset=0)
            conn.rollback()
            checkpoints.record_failed_attempt(
                conn, TARGET_TABLE, SOURCE_FILE, FP_V1, 0, 0, len(rows), "Simulated CHECK failure"
            )
        finally:
            conn.close()

        self.assertEqual(self._count_rows(), 0)
        self.assertEqual(self._count_ledger("COMMITTED"), 0)
        self.assertEqual(self._count_ledger("FAILED"), 1)

    # 3. Crash before commit (uncommitted connection closed)
    def test_03_crash_before_commit(self) -> None:
        rows = [
            (10, "uncommitted", "should disappear", Decimal("5.00"), Decimal("4.0"), None),
            (11, "uncommitted-2", "should disappear too", Decimal("6.00"), Decimal("3.0"), None),
        ]
        conn = db.connect(database=TEST_DB_NAME, autocommit=False)
        self._run_batch(conn, rows, batch_number=0, row_offset=0, commit=False)
        # Simulate abrupt process crash: close without calling commit()
        conn.close()

        self.assertEqual(self._count_rows(), 0)
        self.assertEqual(self._count_ledger("COMMITTED"), 0)

    # 4. Commit succeeds but client loses acknowledgement
    def test_04_commit_succeeds_lost_ack_recovered_on_restart(self) -> None:
        rows = [
            (20, "ack-loss", "committed on server", Decimal("12.50"), Decimal("5.0"), None),
            (21, "ack-loss-2", "also committed", Decimal("99.95"), Decimal("2.0"), None),
        ]
        conn = db.connect(database=TEST_DB_NAME, autocommit=False)
        try:
            with self.assertRaises(ConnectionResetError):
                self._run_batch(conn, rows, batch_number=0, row_offset=0, simulate_ack_loss=True)
        finally:
            conn.close()

        # On restart, fresh connection reads ledger and skips batch 0
        conn2 = db.connect(database=TEST_DB_NAME, autocommit=False)
        try:
            state = checkpoints.fetch_committed_state(conn2, TARGET_TABLE, SOURCE_FILE, FP_V1)
            self.assertEqual(state.committed_batch_numbers, frozenset({0}))
            self.assertEqual(state.total_committed_rows, 2)
        finally:
            conn2.close()

        self.assertEqual(self._count_rows(), 2)
        self.assertEqual(self._count_ledger("COMMITTED"), 1)

    # 5. Restart discovers committed batch 0 and skips to batch 1 (no duplicates)
    def test_05_restart_skips_committed_batch(self) -> None:
        batches = {
            0: [(1, "b0-1", "a", Decimal("1.00"), Decimal("5.0"), None), (2, "b0-2", "b", Decimal("2.00"), Decimal("4.0"), None)],
            1: [(3, "b1-1", "c", Decimal("3.00"), Decimal("3.0"), None), (4, "b1-2", "d", Decimal("4.00"), Decimal("2.0"), None)],
        }
        conn = db.connect(database=TEST_DB_NAME, autocommit=False)
        try:
            self._run_batch(conn, batches[0], batch_number=0, row_offset=0)
        finally:
            conn.close()

        # Simulate restart over all batches
        conn2 = db.connect(database=TEST_DB_NAME, autocommit=False)
        try:
            state = checkpoints.fetch_committed_state(conn2, TARGET_TABLE, SOURCE_FILE, FP_V1)
            for bnum, brows in batches.items():
                if bnum in state.committed_batch_numbers:
                    continue
                self._run_batch(conn2, brows, batch_number=bnum, row_offset=bnum * 2)
        finally:
            conn2.close()

        self.assertEqual(self._count_rows(), 4)
        self.assertEqual(self._count_ledger("COMMITTED"), 2)

    # 6. Changed source fingerprint is rejected
    def test_06_changed_source_fingerprint_rejected(self) -> None:
        rows = [(1, "fp-test", "v1", Decimal("1.00"), Decimal("5.0"), None)]
        conn = db.connect(database=TEST_DB_NAME, autocommit=False)
        try:
            self._run_batch(conn, rows, batch_number=0, row_offset=0, fingerprint=FP_V1)
            with self.assertRaises(checkpoints.SourceFingerprintMismatchError):
                checkpoints.fetch_committed_state(conn, TARGET_TABLE, SOURCE_FILE, FP_V2)
        finally:
            conn.close()

    # 7. Unicode, emoji (> U+FFFF), and long NVARCHAR(MAX) survive round-trip
    def test_07_unicode_emoji_and_long_nvarchar_max_round_trip(self) -> None:
        short_row0 = "hi"  # Deliberately tiny row 0 to catch fast_executemany truncation bugs
        emoji_text = "Love these sneakers! 👟🔥🏃‍♂️💨 — très confortable, 日本語テスト, café\u0301"
        long_text = ("A" * 4500) + "👟🔥" + ("中" * 1500) + ("Z" * 7000)  # 13,002 chars > 8,000 UTF-16 B LOB
        rows = [
            (1, "tiny", short_row0, Decimal("0.01"), Decimal("5.0"), None),
            (2, "emoji-👟🔥", emoji_text, Decimal("123.45"), Decimal("4.0"), None),
            (3, "long-" + ("é" * 100), long_text, Decimal("99999.99"), Decimal("5.0"), None),
        ]
        conn = db.connect(database=TEST_DB_NAME, autocommit=False)
        try:
            self._run_batch(conn, rows, batch_number=0, row_offset=0)
            cur = conn.cursor()
            cur.execute(
                f"SELECT row_id, label, body, DATALENGTH(label), DATALENGTH(body), amount, rating FROM {TARGET_TABLE} ORDER BY row_id"
            )
            fetched = cur.fetchall()
        finally:
            conn.close()

        self.assertEqual(len(fetched), 3)
        for orig, got in zip(rows, fetched):
            self.assertEqual(got[0], orig[0])
            self.assertEqual(got[1], orig[1])
            self.assertEqual(got[2], orig[2])
            self.assertEqual(int(got[3]), len(orig[1].encode("utf-16-le")))
            self.assertEqual(int(got[4]), len(orig[2].encode("utf-16-le")))
            self.assertEqual(got[5], orig[3])
            self.assertEqual(got[6], orig[4])

    # 8. Duplicate primary keys handled safely (rollback + no COMMITTED row)
    def test_08_duplicate_primary_key_handled_safely(self) -> None:
        batch0 = [(100, "orig", "first insert", Decimal("10.00"), Decimal("5.0"), None)]
        batch1_dup = [
            (101, "new", "should also roll back", Decimal("20.00"), Decimal("4.0"), None),
            (100, "dup", "collides with PK 100", Decimal("30.00"), Decimal("3.0"), None),
        ]
        conn = db.connect(database=TEST_DB_NAME, autocommit=False)
        try:
            self._run_batch(conn, batch0, batch_number=0, row_offset=0)
            with self.assertRaises(pyodbc.IntegrityError):
                self._run_batch(conn, batch1_dup, batch_number=1, row_offset=1)
            conn.rollback()
        finally:
            conn.close()

        # Only batch 0 survived; row 101 rolled back cleanly
        self.assertEqual(self._count_rows(), 1)
        self.assertEqual(self._count_ledger("COMMITTED"), 1)

    # 9. Disk/log/backup-path safety checks abort correctly
    def test_09_safety_checks_abort_correctly(self) -> None:
        with patch("src.etl.safety.get_drive_free_gib", side_effect=[19.9, 10.0]):
            with self.assertRaises(safety.SafetyAbortError):
                safety.check_disk_safety(min_d_gib=20.0, min_c_gib=2.0)

        with patch("src.etl.safety.get_drive_free_gib", side_effect=[50.0, 1.5]):
            with self.assertRaises(safety.SafetyAbortError):
                safety.check_disk_safety(min_d_gib=20.0, min_c_gib=2.0)

        with self.assertRaises(safety.SafetyAbortError):
            safety.check_log_space_safety(used_log_mb=4096.1, max_log_mb=4096.0)

        with self.assertRaises(safety.SafetyAbortError):
            safety.assert_backup_path_not_on_c(r"C:\Program Files\Microsoft SQL Server\backup.bak")

        # Valid D: backup path must pass
        safety.assert_backup_path_not_on_c(r"D:\SQLServer\Backups\TRENDORA_DW.bak")

    # 10. Amazon Decimal(10,2) and rating Decimal(2,1) strict validators
    def test_10_amazon_decimal_validators(self) -> None:
        self.assertIsNone(load_amazon._to_decimal_10_2(None))
        self.assertEqual(load_amazon._to_decimal_10_2(0.0), Decimal("0.00"))
        self.assertEqual(load_amazon._to_decimal_10_2(49.99), Decimal("49.99"))
        with self.assertRaises(ValueError):
            load_amazon._to_decimal_10_2(-0.01)
        with self.assertRaises(ValueError):
            load_amazon._to_decimal_10_2(12.345)  # rounding loss rejected
        with self.assertRaises(ValueError):
            load_amazon._to_decimal_10_2(1e10)  # overflow rejected

        self.assertEqual(load_amazon._to_decimal_2_1(5.0), Decimal("5.0"))
        with self.assertRaises(ValueError):
            load_amazon._to_decimal_2_1(4.5)

    # 11. Verify DATETIMEOFFSET(3) binding with fast_executemany=True
    def test_11_datetimeoffset_utc_fast_executemany_round_trip(self) -> None:
        ts_utc = datetime(2015, 5, 3, 21, 59, 59, 123000, tzinfo=timezone.utc)
        rows = [(1, "dto-test", "ts", Decimal("1.00"), Decimal("5.0"), ts_utc)]
        conn = db.connect(database=TEST_DB_NAME, autocommit=False)
        try:
            self._run_batch(conn, rows, batch_number=0, row_offset=0)
            cur = conn.cursor()
            cur.execute(f"SELECT CAST(event_ts AS VARCHAR(40)) FROM {TARGET_TABLE} WHERE row_id = 1")
            got = cur.fetchone()[0]
        finally:
            conn.close()
        self.assertIn("2015-05-03 21:59:59.123", got)

    # 12. RetailRocket dim_category exact int | None types & self-FK ordering
    def test_12_dim_category_nullable_int_types_and_self_fk_order(self) -> None:
        _, pq_path, cols, _ = load_retailrocket.RR_LOAD_ORDER[0]
        rows = load_retailrocket.prepare_dim_category_rows(pq_path, cols)
        self.assertEqual(len(rows), 1670)
        # First row must be Unknown (-1, parent=None, depth=-1)
        self.assertEqual(rows[0][cols.index("categoryid")], -1)
        self.assertIsNone(rows[0][cols.index("parentid")])
        self.assertEqual(rows[0][cols.index("depth")], -1)

        int_cols = ("categoryid", "parentid", "root_categoryid", "depth", "level_0", "level_1", "level_2", "level_3", "level_4", "level_5")
        int_idxs = [cols.index(c) for c in int_cols]
        seen_ids: set[int] = set()
        for row in rows:
            for idx in int_idxs:
                val = row[idx]
                if val is not None:
                    self.assertIs(type(val), int)  # Never float!
            seen_ids.add(row[cols.index("categoryid")])
            pid = row[cols.index("parentid")]
            if pid is not None:
                self.assertIn(pid, seen_ids)

    # 13. Real SQL Server fast_executemany round-trip with nullable INT self-FK table
    def test_13_dim_category_nullable_int_sql_round_trip(self) -> None:
        _, pq_path, cols, _ = load_retailrocket.RR_LOAD_ORDER[0]
        rows = load_retailrocket.prepare_dim_category_rows(pq_path, cols)
        conn = db.connect(database=TEST_DB_NAME, autocommit=False)
        try:
            cur = conn.cursor()
            cur.execute(
                """
                CREATE TABLE dbo.syn_dim_category (
                    categoryid      INT          NOT NULL PRIMARY KEY CLUSTERED,
                    parentid        INT          NULL,
                    root_categoryid INT          NOT NULL,
                    depth           SMALLINT     NOT NULL,
                    level_0         INT          NULL,
                    level_1         INT          NULL,
                    level_2         INT          NULL,
                    level_3         INT          NULL,
                    level_4         INT          NULL,
                    level_5         INT          NULL,
                    path_str        VARCHAR(128) NOT NULL,
                    is_unknown      BIT          NOT NULL,
                    CONSTRAINT FK_syn_cat_parent FOREIGN KEY (parentid) REFERENCES dbo.syn_dim_category (categoryid)
                )
                """
            )
            sql = load_retailrocket._format_insert_sql("dbo.syn_dim_category", cols)
            db.execute_batch_insert(cur, sql, rows, fast_executemany=True)
            conn.commit()
            cur.execute("SELECT COUNT(*), SUM(CASE WHEN parentid IS NULL THEN 1 ELSE 0 END) FROM dbo.syn_dim_category")
            cnt, null_parents = cur.fetchone()
            self.assertEqual(cnt, 1670)
            self.assertGreater(null_parents, 1)  # Unknown + root categories
        finally:
            conn.close()

    # 14. Guarded rollback does not mask original exception on dropped connection
    def test_14_safe_rollback_does_not_mask_original_error(self) -> None:
        fake_conn = MagicMock()
        fake_conn.rollback.side_effect = pyodbc.OperationalError("08S01", "Communication link failure")
        fake_logger = MagicMock()
        orig = RuntimeError("original batch error")
        load_retailrocket._safe_rollback_and_log_failure(
            fake_conn, "rr.dim_item", "dim_item.parquet", FP_V1, 0, 0, 10, orig, fake_logger
        )
        fake_conn.rollback.assert_called_once()
        fake_logger.warning.assert_called_once()


if __name__ == "__main__":
    unittest.main(verbosity=2)
