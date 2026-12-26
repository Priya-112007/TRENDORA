"""Unit and isolated-DB integration tests for Phase 8A Amazon loader hardening.

Database tests use a temporary isolated database (``TRENDORA_ETL_TEST_AMZ``)
under ``D:\\SQLServer\\{Data,Logs}\\`` and drop it cleanly in ``tearDownClass``.
``TRENDORA_DW`` is never modified.
"""

from __future__ import annotations

import io
import tempfile
import unittest
from contextlib import redirect_stderr
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pyarrow.parquet as pq
import pyodbc

from src.etl import checkpoints, config as etl_config, db, load_amazon, safety

TEST_DB_NAME = "TRENDORA_ETL_TEST_AMZ"
TEST_DATA_PATH = r"D:\SQLServer\Data\TRENDORA_ETL_TEST_AMZ.mdf"
TEST_LOG_PATH = r"D:\SQLServer\Logs\TRENDORA_ETL_TEST_AMZ_log.ldf"


class TestAmazonLoaderHardeningUnit(unittest.TestCase):
    """Pure unit tests for safety guards, CLI validation, and failure handling."""

    def test_01_safe_rollback_disconnected_does_not_mask(self) -> None:
        fake_conn = MagicMock()
        fake_conn.rollback.side_effect = pyodbc.OperationalError("08S01", "Link failure")
        fake_logger = MagicMock()
        orig = RuntimeError("original insert error")
        load_amazon._safe_rollback_and_log_failure(
            fake_conn, "amz.footwear_metadata", "meta.parquet", "a" * 64, 0, 0, 10, orig, fake_logger
        )
        fake_conn.rollback.assert_called_once()
        fake_logger.warning.assert_called_once()

    def test_02_failed_audit_logging_does_not_mask_original(self) -> None:
        fake_conn = MagicMock()
        fake_logger = MagicMock()
        orig = ValueError("original batch failure")
        with patch.object(
            checkpoints, "record_failed_attempt", side_effect=pyodbc.Error("HY000", "audit DB failure")
        ):
            load_amazon._safe_rollback_and_log_failure(
                fake_conn, "amz.fact_reviews_analytics", "rev.parquet", "b" * 64, 2, 100, 50, orig, fake_logger
            )
        fake_conn.rollback.assert_called_once()
        fake_logger.warning.assert_called_once()

    def test_03_benchmark_250000_accepted(self) -> None:
        load_amazon.validate_benchmark_row_limit(250_000, 10_000)
        args = load_amazon.parse_and_validate_args(["--benchmark-text", "250000"])
        self.assertEqual(args.benchmark_text, 250_000)
        self.assertFalse(args.execute)

    def test_04_benchmark_non_multiple_rejected(self) -> None:
        for bad in (1, 9_999, 12_345, 255_000):
            with self.assertRaises(ValueError):
                load_amazon.validate_benchmark_row_limit(bad, 10_000)
            with redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as ctx:
                    load_amazon.parse_and_validate_args(["--benchmark-text", str(bad)])
            self.assertEqual(ctx.exception.code, 2)

    def test_05_benchmark_zero_and_negative_rejected(self) -> None:
        for bad in (0, -10_000):
            with self.assertRaises(ValueError):
                load_amazon.validate_benchmark_row_limit(bad, 10_000)
            with redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as ctx:
                    load_amazon.parse_and_validate_args(["--benchmark-text", str(bad)])
            self.assertEqual(ctx.exception.code, 2)

    def test_06_invalid_benchmark_and_bare_execute_never_trigger_nontext(self) -> None:
        with patch.object(load_amazon, "load_metadata") as m_meta, patch.object(db, "connect") as m_conn:
            with redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as ctx:
                    load_amazon.main(["--benchmark-text", "0", "--execute"])
            self.assertEqual(ctx.exception.code, 2)
            with redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as ctx2:
                    load_amazon.main(["--execute"])
            self.assertEqual(ctx2.exception.code, 2)
            m_meta.assert_not_called()
            m_conn.assert_not_called()

    def test_07_conflicting_cli_modes_rejected(self) -> None:
        conflicts = [
            ["--all-nontext", "--benchmark-text", "250000"],
            ["--benchmark-text", "250000", "--load-text-full"],
            ["--all-nontext", "--load-text-full"],
            ["--verify-boundaries", "--execute"],
            ["--verify-boundaries", "--all-nontext"],
        ]
        for argv in conflicts:
            with redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as ctx:
                    load_amazon.parse_and_validate_args(argv)
            self.assertEqual(ctx.exception.code, 2)


class TestAmazonLoaderHardeningDB(unittest.TestCase):
    """Isolated SQL Server tests for scoped benchmark, boundaries, resume, and DECIMAL(2,1)."""

    @classmethod
    def _drop_test_db_if_exists(cls) -> None:
        master = db.connect(database="master", autocommit=True)
        try:
            cur = master.cursor()
            cur.execute(f"SELECT DB_ID(N'{TEST_DB_NAME}')")
            if cur.fetchone()[0] is not None:
                cur.execute(f"ALTER DATABASE [{TEST_DB_NAME}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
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
                ON PRIMARY (NAME = N'{TEST_DB_NAME}_Data', FILENAME = N'{TEST_DATA_PATH}', SIZE = 16MB, FILEGROWTH = 16MB)
                LOG ON (NAME = N'{TEST_DB_NAME}_Log', FILENAME = N'{TEST_LOG_PATH}', SIZE = 16MB, FILEGROWTH = 16MB)
                """
            )
        finally:
            master.close()

        conn = db.connect(database=TEST_DB_NAME, autocommit=True)
        try:
            cur = conn.cursor()
            cur.execute(
                """
                CREATE TABLE dbo.syn_amz_analytics (
                    review_id CHAR(32) NOT NULL PRIMARY KEY,
                    rating DECIMAL(2,1) NOT NULL
                );
                CREATE TABLE dbo.syn_amz_text (
                    review_id CHAR(32) NOT NULL PRIMARY KEY,
                    title NVARCHAR(256) NOT NULL,
                    [text] NVARCHAR(MAX) NOT NULL
                );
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
            cur.execute("DELETE FROM dbo.syn_amz_text")
            cur.execute("DELETE FROM dbo.syn_amz_analytics")
        finally:
            conn.close()

    def test_08_scoped_benchmark_verification_fresh_and_preexisting(self) -> None:
        conn = db.connect(database=TEST_DB_NAME, autocommit=False)
        try:
            cur = conn.cursor()
            bench_rows = [
                ("1" * 32, "hi", "body 1 👟🔥"),
                ("2" * 32, "title é", "body 2 " + ("X" * 9000)),
            ]
            cur.executemany("INSERT INTO dbo.syn_amz_analytics (review_id, rating) VALUES (?, ?)", [(r[0], Decimal("5.0")) for r in bench_rows])
            cur.setinputsizes([(pyodbc.SQL_CHAR, 32, 0), (pyodbc.SQL_WVARCHAR, 256, 0), (pyodbc.SQL_WVARCHAR, 0, 0)])
            cur.fast_executemany = True
            cur.executemany("INSERT INTO dbo.syn_amz_text (review_id, title, [text]) VALUES (?, ?, ?)", bench_rows)
            conn.commit()

            exp_ti = sum(len(r[1].encode("utf-16-le")) for r in bench_rows)
            exp_tx = sum(len(r[2].encode("utf-16-le")) for r in bench_rows)

            res_fresh = load_amazon._verify_benchmark_window(
                conn, "dbo.syn_amz_text", "dbo.syn_amz_analytics",
                [r[0] for r in bench_rows], exp_ti, exp_tx, preexisting_rows=0,
            )
            self.assertEqual(res_fresh["scope_mode"], "fresh_table")
            self.assertTrue(res_fresh["row_count_ok"])
            self.assertTrue(res_fresh["utf16_title_parity_ok"])
            self.assertTrue(res_fresh["utf16_text_parity_ok"])
            self.assertEqual(res_fresh["orphan_review_ids"], 0)
            self.assertFalse(res_fresh["boundary_records_verified"])

            # Add an unrelated pre-existing row and verify scoped_temp_join ignores it!
            cur.execute("INSERT INTO dbo.syn_amz_text (review_id, title, [text]) VALUES (?, ?, ?)", ("9" * 32, "extra", "unrelated row"))
            conn.commit()

            res_scoped = load_amazon._verify_benchmark_window(
                conn, "dbo.syn_amz_text", "dbo.syn_amz_analytics",
                [r[0] for r in bench_rows], exp_ti, exp_tx, preexisting_rows=1,
            )
            self.assertEqual(res_scoped["scope_mode"], "scoped_temp_join")
            self.assertEqual(res_scoped["sql_total_table_row_count"], 3)
            self.assertEqual(res_scoped["sql_benchmark_row_count"], 2)
            self.assertTrue(res_scoped["row_count_ok"])
            self.assertTrue(res_scoped["utf16_title_parity_ok"])
            self.assertTrue(res_scoped["utf16_text_parity_ok"])
        finally:
            conn.close()

    def test_09_existing_committed_batch_skipped_on_resume(self) -> None:
        fake_state = checkpoints.CommittedBatchState(
            target_table="amz.footwear_reviews_text",
            source_file="footwear_reviews_text_2021_2023.parquet",
            source_fingerprint="f" * 64,
            committed_batch_numbers=frozenset({0}),
            total_committed_rows=10_000,
        )
        inserted_batches: list[int] = []
        fake_conn = MagicMock()
        fake_logger = MagicMock()

        def _fake_exec(cur, sql, rows, fast_executemany=True, inputsizes=None):
            inserted_batches.append(len(rows))

        with patch.object(db, "get_log_space_usage", return_value={"total_log_mb": 512.0, "used_log_mb": 10.0, "used_log_pct": 2.0, "log_reuse_wait_desc": "NOTHING"}), \
             patch.object(safety, "run_all_safety_checks", return_value={}), \
             patch.object(load_amazon, "_get_text_space_stats", return_value={"row_count": 10_000, "in_row_data_pages": 1, "lob_used_pages": 0, "used_pages": 1, "reserved_pages": 1}), \
             patch.object(checkpoints, "compute_file_sha256", return_value="f" * 64), \
             patch.object(checkpoints, "fetch_committed_state", return_value=fake_state), \
             patch.object(checkpoints, "record_committed_batch") as m_rec, \
             patch.object(db, "execute_batch_insert", side_effect=_fake_exec), \
             patch.object(load_amazon, "_verify_benchmark_window", return_value={"row_count_ok": True}) as m_ver:
            res = load_amazon.load_reviews_text(
                fake_conn, execute=True, logger=fake_logger,
                max_rows=20_000, batch_size=10_000, verify_benchmark=True,
            )

        # Batch 0 skipped, only batch 1 (10,000 rows) inserted; benchmark window STILL covers all 20,000 rows!
        self.assertEqual(inserted_batches, [10_000])
        self.assertEqual(res["rows_loaded_this_run"], 10_000)
        m_rec.assert_called_once()
        self.assertEqual(m_rec.call_args.args[4], 1)  # batch_number == 1
        self.assertEqual(len(m_ver.call_args.kwargs["expected_ids"]), 20_000)
        self.assertEqual(m_ver.call_args.kwargs["preexisting_rows"], 10_000)

    def test_10_boundary_verification_exact_missing_and_mismatch(self) -> None:
        id_ti = "a" * 32
        id_tx = "b" * 32
        src_rows = {
            id_ti: ("T" * 135, "short 👟"),
            id_tx: ("normal", "L" * 12_766),
        }
        with tempfile.TemporaryDirectory(dir=str(etl_config.ETL_TMP_DIR)) as tmpdir:
            pq_path = Path(tmpdir) / "syn_text.parquet"
            tbl = pa.table({
                "review_id": [id_ti, id_tx],
                "parent_asin": ["B000000001", "B000000002"],
                "review_date": [date(2022, 1, 1), date(2022, 1, 2)],
                "title": [src_rows[id_ti][0], src_rows[id_tx][0]],
                "text": [src_rows[id_ti][1], src_rows[id_tx][1]],
            })
            pq.write_table(tbl, pq_path)

            conn = db.connect(database=TEST_DB_NAME, autocommit=False)
            try:
                cur = conn.cursor()
                # Missing in SQL must fail clearly
                with self.assertRaises(load_amazon.BoundaryVerificationError):
                    load_amazon.verify_boundary_records(conn, pq_path, "dbo.syn_amz_text", (id_ti, id_tx))

                # Insert exact rows -> PASS
                cur.setinputsizes([(pyodbc.SQL_CHAR, 32, 0), (pyodbc.SQL_WVARCHAR, 256, 0), (pyodbc.SQL_WVARCHAR, 0, 0)])
                cur.fast_executemany = True
                cur.executemany(
                    "INSERT INTO dbo.syn_amz_text (review_id, title, [text]) VALUES (?, ?, ?)",
                    [(id_ti, *src_rows[id_ti]), (id_tx, *src_rows[id_tx])],
                )
                conn.commit()
                res = load_amazon.verify_boundary_records(conn, pq_path, "dbo.syn_amz_text", (id_ti, id_tx))
                self.assertTrue(res["all_matched"])

                # Corrupt text -> must fail clearly
                cur.execute("UPDATE dbo.syn_amz_text SET [text] = 'truncated' WHERE review_id = ?", (id_tx,))
                conn.commit()
                with self.assertRaises(load_amazon.BoundaryVerificationError):
                    load_amazon.verify_boundary_records(conn, pq_path, "dbo.syn_amz_text", (id_ti, id_tx))
            finally:
                conn.close()

    def test_11_decimal_2_1_rating_explicit_binding_round_trip(self) -> None:
        ratings = [1.0, 2.0, 3.0, 4.0, 5.0]
        rows = [(f"{i:032d}", load_amazon._to_decimal_2_1(r)) for i, r in enumerate(ratings)]
        conn = db.connect(database=TEST_DB_NAME, autocommit=False)
        try:
            cur = conn.cursor()
            db.execute_batch_insert(
                cur,
                "INSERT INTO dbo.syn_amz_analytics (review_id, rating) VALUES (?, ?)",
                rows,
                fast_executemany=True,
                inputsizes=[(pyodbc.SQL_CHAR, 32, 0), (pyodbc.SQL_DECIMAL, 2, 1)],
            )
            conn.commit()
            cur.execute("SELECT review_id, rating FROM dbo.syn_amz_analytics ORDER BY review_id")
            fetched = cur.fetchall()
            self.assertEqual([r[1] for r in fetched], [Decimal(f"{x:.1f}") for x in ratings])
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
