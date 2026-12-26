"""Loader for ``shared.dim_date`` (4,383 generated dates) and Google Trends tables.

By default runs in safe ``--dry-run`` mode. Pass ``--execute`` only when
authorized to load data into ``TRENDORA_DW``.
"""

from __future__ import annotations

import argparse
import hashlib
import time
from datetime import date, timedelta

import pyarrow.parquet as pq

from src import config as project_config
from src.etl import checkpoints, config as etl_config, db, safety

DIM_DATE_START = date(2015, 1, 1)
DIM_DATE_END = date(2026, 12, 31)
RR_WIN = (date(2015, 5, 3), date(2015, 9, 18))
AMZ_WIN = (date(2021, 1, 1), date(2023, 9, 12))
GT_WIN = (date(2021, 12, 1), date(2026, 12, 1))

MONTH_NAMES = (
    "",
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
)


def generate_dim_date_rows() -> list[tuple]:
    """Generate the exact 4,383 calendar rows for 2015-01-01 through 2026-12-31."""
    rows: list[tuple] = []
    cur = DIM_DATE_START
    while cur <= DIM_DATE_END:
        date_key = cur.year * 10000 + cur.month * 100 + cur.day
        year_month = f"{cur.year:04d}-{cur.month:02d}"
        quarter_num = (cur.month - 1) // 3 + 1
        rows.append(
            (
                cur,
                date_key,
                year_month,
                cur.year,
                quarter_num,
                cur.month,
                MONTH_NAMES[cur.month],
                cur.day,
                cur.isoweekday(),
                cur.day == 1,
                RR_WIN[0] <= cur <= RR_WIN[1],
                AMZ_WIN[0] <= cur <= AMZ_WIN[1],
                GT_WIN[0] <= cur <= GT_WIN[1],
            )
        )
        cur += timedelta(days=1)
    return rows


def load_dim_date(conn, execute: bool, logger) -> None:
    target = "shared.dim_date"
    source_id = "generated:shared.dim_date:2015-01-01_2026-12-31"
    rows = generate_dim_date_rows()
    fp = hashlib.sha256(f"{source_id}:{len(rows)}".encode("utf-8")).hexdigest()
    logger.info("Table %s: prepared %d rows (fp=%s...)", target, len(rows), fp[:12])
    if not execute:
        return

    safety.run_all_safety_checks(db.get_log_space_usage(conn), logger=logger)
    state = checkpoints.fetch_committed_state(conn, target, source_id, fp)
    if 0 in state.committed_batch_numbers:
        logger.info("Table %s batch 0 already COMMITTED — skipping.", target)
        return

    sql = """
        INSERT INTO shared.dim_date (
            full_date, date_key, year_month, year_num, quarter_num, month_num,
            month_name, day_of_month, day_of_week_iso, is_month_start,
            in_retailrocket_window, in_amazon_window, in_google_trends_window
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """
    t0 = time.time()
    cur = conn.cursor()
    try:
        db.execute_batch_insert(cur, sql, rows, fast_executemany=True)
        elapsed_ms = int((time.time() - t0) * 1000)
        checkpoints.record_committed_batch(
            cur, target, source_id, fp, 0, 0, len(rows), len(rows),
            first_key=str(rows[0][0]), last_key=str(rows[-1][0]), elapsed_ms=elapsed_ms,
        )
        conn.commit()
        logger.info("COMMITTED %s: %d rows in %d ms", target, len(rows), elapsed_ms)
    except Exception as exc:
        conn.rollback()
        checkpoints.record_failed_attempt(conn, target, source_id, fp, 0, 0, len(rows), str(exc))
        raise
    safety.run_all_safety_checks(db.get_log_space_usage(conn), logger=logger)


def _load_parquet_single_batch(conn, target: str, parquet_path, cols: list[str], sql: str, execute: bool, logger) -> None:
    fp = checkpoints.compute_file_sha256(parquet_path)
    tbl = pq.read_table(parquet_path, columns=cols)
    py_cols = [tbl.column(c).to_pylist() for c in cols]
    rows = list(zip(*py_cols))
    logger.info("Table %s: source=%s rows=%d fp=%s...", target, parquet_path.name, len(rows), fp[:12])
    if not execute:
        return

    safety.run_all_safety_checks(db.get_log_space_usage(conn), logger=logger)
    state = checkpoints.fetch_committed_state(conn, target, parquet_path.name, fp)
    if 0 in state.committed_batch_numbers:
        logger.info("Table %s batch 0 already COMMITTED — skipping.", target)
        return

    t0 = time.time()
    cur = conn.cursor()
    try:
        db.execute_batch_insert(cur, sql, rows, fast_executemany=True)
        elapsed_ms = int((time.time() - t0) * 1000)
        checkpoints.record_committed_batch(
            cur, target, parquet_path.name, fp, 0, 0, len(rows), len(rows),
            first_key=str(rows[0][0]), last_key=str(rows[-1][0]), elapsed_ms=elapsed_ms,
        )
        conn.commit()
        logger.info("COMMITTED %s: %d rows in %d ms", target, len(rows), elapsed_ms)
    except Exception as exc:
        conn.rollback()
        checkpoints.record_failed_attempt(conn, target, parquet_path.name, fp, 0, 0, len(rows), str(exc))
        raise
    safety.run_all_safety_checks(db.get_log_space_usage(conn), logger=logger)


def main() -> None:
    parser = argparse.ArgumentParser(description="Load shared.dim_date and Google Trends tables into TRENDORA_DW.")
    parser.add_argument("--execute", action="store_true", help="Actually execute SQL inserts (default is dry-run).")
    args = parser.parse_args()

    etl_config.configure_session_env_and_dirs()
    logger = etl_config.get_etl_logger("etl.shared_gt", "etl_shared_gt.log")
    logger.info("Starting load_shared_and_gt (execute=%s)", args.execute)

    conn = db.connect(autocommit=False) if args.execute else None
    try:
        load_dim_date(conn, args.execute, logger)

        kw_cols = [
            "keyword", "keyword_slug", "source_file", "is_independently_normalized",
            "export_date", "first_date", "last_date", "total_months", "complete_months",
            "series_min", "series_max", "peak_date", "peak_interest_index",
            "peak_is_partial_month", "normalization_warning",
        ]
        kw_sql = f"INSERT INTO gt.keywords ({', '.join(kw_cols)}) VALUES ({', '.join('?' * len(kw_cols))})"
        _load_parquet_single_batch(
            conn, "gt.keywords", project_config.GOOGLE_TRENDS_KEYWORDS_PARQUET, kw_cols, kw_sql, args.execute, logger
        )

        fm_cols = [
            "date", "year_month", "year", "month", "keyword", "keyword_slug",
            "interest_index", "is_partial_month", "is_independently_normalized",
            "mom_pct_change", "yoy_pct_change", "source_file",
        ]
        quoted = [f"[{c}]" if c in ("date", "year", "month") else c for c in fm_cols]
        fm_sql = f"INSERT INTO gt.fact_monthly ({', '.join(quoted)}) VALUES ({', '.join('?' * len(fm_cols))})"
        _load_parquet_single_batch(
            conn, "gt.fact_monthly", project_config.GOOGLE_TRENDS_OUTPUT_PARQUET, fm_cols, fm_sql, args.execute, logger
        )
    finally:
        if conn is not None:
            conn.close()


if __name__ == "__main__":
    main()
