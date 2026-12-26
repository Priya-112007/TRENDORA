"""Streaming, restart-safe loader for Amazon Reviews 2023 tables + prepared text benchmark.

By default runs in safe ``--dry-run`` mode. Pass ``--execute`` only when
authorized to load data into ``TRENDORA_DW``.

Key design features:
- Explicit lossless decimal validation for ``price -> DECIMAL(10,2)`` and
  ``rating -> DECIMAL(2,1)``.
- Serializes ``categories`` list to ``categories_json NVARCHAR(400)`` with
  ``ensure_ascii=False``; drops ``features`` (deferred).
- Uses explicit ``setinputsizes([(pyodbc.SQL_WVARCHAR, 0, 0)])`` for
  ``NVARCHAR(MAX)`` text so ``fast_executemany=True`` never truncates long
  reviews or emoji/surrogate-pair strings.
- Includes prepared ``--benchmark-text 250000`` mode measuring throughput,
  Python RSS/peak RSS, SQL ``in_row_data_page_count`` & ``lob_used_page_count``,
  transaction-log growth, exact ``review_id`` 1:1 alignment, ``DATALENGTH()``
  UTF-16 byte parity, and exact string equality on max-length boundary records.
"""

from __future__ import annotations

import argparse
import json
import math
import time
from decimal import Decimal, InvalidOperation
from pathlib import Path

import pyarrow.parquet as pq
import pyodbc

from src import config as project_config
from src.etl import checkpoints, config as etl_config, db, safety

MAX_DECIMAL_10_2 = Decimal("99999999.99")
ALLOWED_RATINGS = frozenset({1.0, 2.0, 3.0, 4.0, 5.0})


class BoundaryVerificationError(RuntimeError):
    """Raised when a required max-length boundary record is missing or mismatched."""


def _to_decimal_10_2(val: float | None) -> Decimal | None:
    if val is None:
        return None
    if not math.isfinite(val):
        raise ValueError(f"Non-finite price value for DECIMAL(10,2): {val!r}")
    try:
        dec = Decimal(str(val))
    except InvalidOperation as exc:
        raise ValueError(f"Invalid price value for DECIMAL(10,2): {val!r}") from exc
    if dec < 0 or dec > MAX_DECIMAL_10_2:
        raise ValueError(f"Price out of DECIMAL(10,2) range: {val!r}")
    rounded = dec.quantize(Decimal("0.01"))
    if rounded != dec:
        raise ValueError(f"Unexpected price rounding loss: {val!r} -> {rounded}")
    return rounded


def _to_decimal_2_1(val: float) -> Decimal:
    if val not in ALLOWED_RATINGS:
        raise ValueError(f"Unexpected review rating outside {{1,2,3,4,5}}: {val!r}")
    return Decimal(str(val)).quantize(Decimal("0.1"))


def _safe_rollback_and_log_failure(
    conn,
    target: str,
    source_file: str,
    fingerprint: str,
    batch_number: int,
    row_offset: int,
    expected_row_count: int,
    orig_exc: BaseException,
    logger,
) -> None:
    """Roll back and optionally record FAILED status without masking ``orig_exc``."""
    try:
        conn.rollback()
    except Exception as rb_exc:
        logger.warning(
            "Rollback failed after %s error on %s batch %d (preserving original exception): %s",
            type(orig_exc).__name__, target, batch_number, rb_exc,
        )
        return

    try:
        checkpoints.record_failed_attempt(
            conn, target, source_file, fingerprint, batch_number,
            row_offset, expected_row_count, str(orig_exc),
        )
    except Exception as log_exc:
        logger.warning(
            "Could not record FAILED ledger entry for %s batch %d (preserving original exception): %s",
            target, batch_number, log_exc,
        )


def validate_benchmark_row_limit(max_rows: int, batch_size: int) -> None:
    """Ensure ``--benchmark-text N`` is positive and aligned to full batches.

    Prevents committing a partial final batch that a later ``--load-text-full``
    resume would treat as complete and silently skip remaining rows.
    """
    if max_rows <= 0:
        raise ValueError(f"Benchmark row limit must be > 0, got {max_rows}.")
    if max_rows % batch_size != 0:
        raise ValueError(
            f"Benchmark row limit ({max_rows}) must be an exact multiple of "
            f"batch_size ({batch_size}) to prevent partial-batch checkpoint skips."
        )


def _get_text_space_stats(conn: pyodbc.Connection, target_table: str = "amz.footwear_reviews_text") -> dict[str, int]:
    cur = conn.cursor()
    cur.execute(
        """
        SELECT
            SUM(row_count),
            SUM(in_row_data_page_count),
            SUM(lob_used_page_count),
            SUM(used_page_count),
            SUM(reserved_page_count)
        FROM sys.dm_db_partition_stats
        WHERE object_id = OBJECT_ID(?)
          AND index_id IN (0, 1)
        """,
        (target_table,),
    )
    row = cur.fetchone()
    return {
        "row_count": int(row[0] or 0),
        "in_row_data_pages": int(row[1] or 0),
        "lob_used_pages": int(row[2] or 0),
        "used_pages": int(row[3] or 0),
        "reserved_pages": int(row[4] or 0),
    }


def _verify_benchmark_window(
    conn: pyodbc.Connection,
    target_table: str,
    analytics_table: str,
    expected_ids: list[str],
    expected_title_u16: int,
    expected_text_u16: int,
    preexisting_rows: int,
) -> dict:
    """Scope-safe benchmark reconciliation comparing ONLY ``expected_ids``."""
    cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM {target_table}")
    total_table_rows = int(cur.fetchone()[0] or 0)

    expected_count = len(expected_ids)
    expected_unique = len(set(expected_ids))
    if expected_unique != expected_count:
        raise ValueError(
            f"Duplicate review_id values detected in expected benchmark set: "
            f"{expected_count - expected_unique}"
        )

    if preexisting_rows == 0 and total_table_rows == expected_count:
        scope_mode = "fresh_table"
        cur.execute(
            f"""
            SELECT
                COUNT(*),
                COUNT(DISTINCT t.review_id),
                SUM(CAST(DATALENGTH(t.title) AS BIGINT)),
                SUM(CAST(DATALENGTH(t.[text]) AS BIGINT)),
                MAX(DATALENGTH(t.title)),
                MAX(DATALENGTH(t.[text])),
                SUM(CASE WHEN a.review_id IS NULL THEN 1 ELSE 0 END)
            FROM {target_table} t
            LEFT JOIN {analytics_table} a ON t.review_id = a.review_id
            """
        )
        cnt, uniq_cnt, sum_ti, sum_tx, max_ti, max_tx, orphans = cur.fetchone()
    else:
        scope_mode = "scoped_temp_join"
        cur.execute(
            """
            IF OBJECT_ID('tempdb..#trendora_bench_ids') IS NOT NULL
                DROP TABLE #trendora_bench_ids;
            CREATE TABLE #trendora_bench_ids (
                review_id CHAR(32) NOT NULL PRIMARY KEY
            );
            """
        )
        try:
            cur.fast_executemany = True
            cur.setinputsizes([(pyodbc.SQL_CHAR, 32, 0)])
            for start in range(0, expected_count, 50_000):
                chunk = [(rid,) for rid in expected_ids[start : start + 50_000]]
                cur.executemany("INSERT INTO #trendora_bench_ids (review_id) VALUES (?)", chunk)
            cur.execute(
                f"""
                SELECT
                    COUNT(*),
                    COUNT(DISTINCT t.review_id),
                    SUM(CAST(DATALENGTH(t.title) AS BIGINT)),
                    SUM(CAST(DATALENGTH(t.[text]) AS BIGINT)),
                    MAX(DATALENGTH(t.title)),
                    MAX(DATALENGTH(t.[text])),
                    SUM(CASE WHEN a.review_id IS NULL THEN 1 ELSE 0 END)
                FROM #trendora_bench_ids b
                INNER JOIN {target_table} t ON t.review_id = b.review_id
                LEFT JOIN {analytics_table} a ON t.review_id = a.review_id
                """
            )
            cnt, uniq_cnt, sum_ti, sum_tx, max_ti, max_tx, orphans = cur.fetchone()
        finally:
            cur.execute("IF OBJECT_ID('tempdb..#trendora_bench_ids') IS NOT NULL DROP TABLE #trendora_bench_ids;")
            conn.commit()

    cnt_i = int(cnt or 0)
    uniq_i = int(uniq_cnt or 0)
    sum_ti_i = int(sum_ti or 0)
    sum_tx_i = int(sum_tx or 0)
    orphans_i = int(orphans or 0)

    return {
        "scope_mode": scope_mode,
        "preexisting_table_rows": preexisting_rows,
        "sql_total_table_row_count": total_table_rows,
        "expected_benchmark_row_count": expected_count,
        "sql_benchmark_row_count": cnt_i,
        "sql_unique_benchmark_review_ids": uniq_i,
        "row_count_ok": cnt_i == expected_count and uniq_i == expected_count,
        "sql_sum_title_datalength": sum_ti_i,
        "expected_title_u16_bytes": expected_title_u16,
        "utf16_title_parity_ok": sum_ti_i == expected_title_u16,
        "sql_sum_text_datalength": sum_tx_i,
        "expected_text_u16_bytes": expected_text_u16,
        "utf16_text_parity_ok": sum_tx_i == expected_text_u16,
        "max_title_datalength": int(max_ti or 0),
        "max_text_datalength": int(max_tx or 0),
        "orphan_review_ids": orphans_i,
        "boundary_records_verified": False,
        "boundary_note": (
            "Max-length boundary IDs lie outside the first 250,000 rows; "
            "run --verify-boundaries after the full text load."
        ),
        "boundary_ids_for_full_load_check": [
            etl_config.AMZ_BOUNDARY_MAX_TITLE_REVIEW_ID,
            etl_config.AMZ_BOUNDARY_MAX_TEXT_REVIEW_ID,
        ],
    }


def verify_boundary_records(
    conn: pyodbc.Connection,
    parquet_path: Path = project_config.AMAZON_PROCESSED_REVIEWS_TEXT_PARQUET,
    target_table: str = "amz.footwear_reviews_text",
    boundary_ids: tuple[str, ...] | None = None,
) -> dict:
    """Read-only verification of exact string & UTF-16 byte parity on max-length rows.

    Raises ``BoundaryVerificationError`` if any boundary record is missing from
    Parquet or SQL Server, or differs in exact string value or ``DATALENGTH()``.
    """
    ids = boundary_ids or (
        etl_config.AMZ_BOUNDARY_MAX_TITLE_REVIEW_ID,
        etl_config.AMZ_BOUNDARY_MAX_TEXT_REVIEW_ID,
    )
    wanted = set(ids)
    source_rows: dict[str, tuple[str, str]] = {}

    pf = pq.ParquetFile(parquet_path)
    for batch in pf.iter_batches(batch_size=100_000, columns=["review_id", "title", "text"]):
        rids = batch.column("review_id").to_pylist()
        for idx, rid in enumerate(rids):
            if rid in wanted:
                source_rows[rid] = (
                    batch.column("title")[idx].as_py(),
                    batch.column("text")[idx].as_py(),
                )
        if len(source_rows) == len(wanted):
            break

    missing_in_source = sorted(wanted - set(source_rows))
    if missing_in_source:
        raise BoundaryVerificationError(
            f"Boundary review_id(s) missing from source Parquet: {missing_in_source}"
        )

    placeholders = ", ".join("?" for _ in ids)
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT review_id, title, [text], DATALENGTH(title), DATALENGTH([text])
        FROM {target_table}
        WHERE review_id IN ({placeholders})
        """,
        list(ids),
    )
    sql_rows = {
        str(r[0]).strip(): (r[1], r[2], int(r[3]), int(r[4]))
        for r in cur.fetchall()
    }

    missing_in_sql = sorted(wanted - set(sql_rows))
    if missing_in_sql:
        raise BoundaryVerificationError(
            f"Boundary review_id(s) missing from SQL table {target_table}: {missing_in_sql}"
        )

    results = []
    for rid in ids:
        src_ti, src_tx = source_rows[rid]
        sql_ti, sql_tx, sql_ti_len, sql_tx_len = sql_rows[rid]
        exp_ti_len = len(src_ti.encode("utf-16-le"))
        exp_tx_len = len(src_tx.encode("utf-16-le"))
        if sql_ti != src_ti or sql_ti_len != exp_ti_len:
            raise BoundaryVerificationError(
                f"Title mismatch for boundary review_id={rid}: "
                f"sql_bytes={sql_ti_len} expected_bytes={exp_ti_len} eq={sql_ti == src_ti}"
            )
        if sql_tx != src_tx or sql_tx_len != exp_tx_len:
            raise BoundaryVerificationError(
                f"Text mismatch for boundary review_id={rid}: "
                f"sql_bytes={sql_tx_len} expected_bytes={exp_tx_len} eq={sql_tx == src_tx}"
            )
        results.append({
            "review_id": rid,
            "title_u16_bytes": sql_ti_len,
            "text_u16_bytes": sql_tx_len,
            "exact_match": True,
        })

    return {"target_table": target_table, "all_matched": True, "records": results}


def load_metadata(conn, execute: bool, logger, batch_size: int = etl_config.BATCH_SIZE_WIDE_META) -> None:
    target = "amz.footwear_metadata"
    path = project_config.AMAZON_PROCESSED_META_PARQUET
    pf = pq.ParquetFile(path)
    fp = checkpoints.compute_file_sha256(path)
    logger.info("AMZ %s: source=%s rows=%d batch_size=%d fp=%s...", target, path.name, pf.metadata.num_rows, batch_size, fp[:12])
    if not execute:
        return

    cols = [
        "parent_asin", "title", "store", "main_category", "categories",
        "footwear_subcategory", "average_rating", "rating_number", "price",
        "price_is_zero", "price_was_placeholder", "is_nike", "is_adidas",
        "is_running", "is_sneaker", "is_sports_athletic",
    ]
    sql = """
        INSERT INTO amz.footwear_metadata (
            parent_asin, title, store, main_category, categories_json,
            footwear_subcategory, average_rating, rating_number, price,
            price_is_zero, price_was_placeholder, is_nike, is_adidas,
            is_running, is_sneaker, is_sports_athletic
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """
    inputsizes = [
        (pyodbc.SQL_CHAR, 10, 0),
        (pyodbc.SQL_WVARCHAR, 2000, 0),
        (pyodbc.SQL_WVARCHAR, 800, 0),
        (pyodbc.SQL_VARCHAR, 64, 0),
        (pyodbc.SQL_WVARCHAR, 400, 0),
        (pyodbc.SQL_VARCHAR, 64, 0),
        None,
        None,
        (pyodbc.SQL_DECIMAL, 10, 2),
        None, None, None, None, None, None, None,
    ]
    safety.run_all_safety_checks(db.get_log_space_usage(conn), logger=logger)
    state = checkpoints.fetch_committed_state(conn, target, path.name, fp)

    offset = 0
    for batch_num, batch in enumerate(pf.iter_batches(batch_size=batch_size, columns=cols)):
        n_rows = batch.num_rows
        if batch_num in state.committed_batch_numbers:
            logger.info("SKIP %s batch %d (offset=%d)", target, batch_num, offset)
            offset += n_rows
            continue
        data = {c: batch.column(c).to_pylist() for c in cols}
        rows = [
            (
                data["parent_asin"][i],
                data["title"][i],
                data["store"][i],
                data["main_category"][i],
                json.dumps(data["categories"][i], ensure_ascii=False),
                data["footwear_subcategory"][i],
                data["average_rating"][i],
                data["rating_number"][i],
                _to_decimal_10_2(data["price"][i]),
                data["price_is_zero"][i],
                data["price_was_placeholder"][i],
                data["is_nike"][i],
                data["is_adidas"][i],
                data["is_running"][i],
                data["is_sneaker"][i],
                data["is_sports_athletic"][i],
            )
            for i in range(n_rows)
        ]
        t0 = time.time()
        cur = conn.cursor()
        try:
            db.execute_batch_insert(cur, sql, rows, fast_executemany=True, inputsizes=inputsizes)
            elapsed_ms = int((time.time() - t0) * 1000)
            checkpoints.record_committed_batch(
                cur, target, path.name, fp, batch_num, offset, n_rows, n_rows,
                first_key=rows[0][0], last_key=rows[-1][0], elapsed_ms=elapsed_ms,
            )
            conn.commit()
            logger.info("COMMITTED %s batch %d (%d rows, %d ms, %.0f rows/s)", target, batch_num, n_rows, elapsed_ms, n_rows / max(time.time() - t0, 1e-6))
        except Exception as exc:
            _safe_rollback_and_log_failure(
                conn, target, path.name, fp, batch_num, offset, n_rows, exc, logger,
            )
            logger.error("FAILED %s batch %d (offset=%d): %s", target, batch_num, offset, exc)
            raise
        offset += n_rows
        safety.run_all_safety_checks(db.get_log_space_usage(conn), logger=logger)


def load_reviews_analytics(conn, execute: bool, logger, batch_size: int = etl_config.BATCH_SIZE_STANDARD) -> None:
    target = "amz.fact_reviews_analytics"
    path = project_config.AMAZON_PROCESSED_REVIEWS_ANALYTICS_PARQUET
    pf = pq.ParquetFile(path)
    fp = checkpoints.compute_file_sha256(path)
    logger.info("AMZ %s: source=%s rows=%d batch_size=%d fp=%s...", target, path.name, pf.metadata.num_rows, batch_size, fp[:12])
    if not execute:
        return

    cols = [
        "review_id", "parent_asin", "asin", "user_id", "review_date",
        "review_year", "review_month", "rating", "helpful_vote",
        "verified_purchase", "has_review_text", "has_images",
        "is_negative_helpful_vote", "is_partial_period",
    ]
    sql = f"INSERT INTO {target} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})"
    # Explicit inputsizes matching sql/04_create_amz_tables.sql, including DECIMAL(2,1) rating
    inputsizes = [
        (pyodbc.SQL_CHAR, 32, 0),      # review_id
        (pyodbc.SQL_CHAR, 10, 0),      # parent_asin
        (pyodbc.SQL_CHAR, 10, 0),      # asin
        (pyodbc.SQL_VARCHAR, 32, 0),   # user_id
        None,                          # review_date (DATE)
        None,                          # review_year (SMALLINT)
        (pyodbc.SQL_CHAR, 7, 0),       # review_month
        (pyodbc.SQL_DECIMAL, 2, 1),    # rating DECIMAL(2,1)
        None,                          # helpful_vote (INT)
        None,                          # verified_purchase (BIT)
        None,                          # has_review_text (BIT)
        None,                          # has_images (BIT)
        None,                          # is_negative_helpful_vote (BIT)
        None,                          # is_partial_period (BIT)
    ]
    safety.run_all_safety_checks(db.get_log_space_usage(conn), logger=logger)
    state = checkpoints.fetch_committed_state(conn, target, path.name, fp)

    offset = 0
    for batch_num, batch in enumerate(pf.iter_batches(batch_size=batch_size, columns=cols)):
        n_rows = batch.num_rows
        if batch_num in state.committed_batch_numbers:
            logger.info("SKIP %s batch %d (offset=%d, rows=%d) — already COMMITTED", target, batch_num, offset, n_rows)
            offset += n_rows
            continue
        data = {c: batch.column(c).to_pylist() for c in cols}
        rows = [
            (
                data["review_id"][i], data["parent_asin"][i], data["asin"][i],
                data["user_id"][i], data["review_date"][i], data["review_year"][i],
                data["review_month"][i], _to_decimal_2_1(data["rating"][i]),
                data["helpful_vote"][i], data["verified_purchase"][i],
                data["has_review_text"][i], data["has_images"][i],
                data["is_negative_helpful_vote"][i], data["is_partial_period"][i],
            )
            for i in range(n_rows)
        ]
        t0 = time.time()
        cur = conn.cursor()
        try:
            db.execute_batch_insert(cur, sql, rows, fast_executemany=True, inputsizes=inputsizes)
            elapsed_ms = int((time.time() - t0) * 1000)
            checkpoints.record_committed_batch(
                cur, target, path.name, fp, batch_num, offset, n_rows, n_rows,
                first_key=rows[0][0], last_key=rows[-1][0], elapsed_ms=elapsed_ms,
            )
            conn.commit()
            elapsed = max(time.time() - t0, 1e-6)
            logger.info(
                "COMMITTED %s batch %d (offset=%d, rows=%d, %.2fs, %.0f rows/s, mem=%s)",
                target, batch_num, offset, n_rows, elapsed, n_rows / elapsed,
                safety.get_process_memory_mib(),
            )
        except Exception as exc:
            _safe_rollback_and_log_failure(
                conn, target, path.name, fp, batch_num, offset, n_rows, exc, logger,
            )
            logger.error("FAILED %s batch %d (offset=%d): %s", target, batch_num, offset, exc)
            raise
        offset += n_rows
        safety.run_all_safety_checks(db.get_log_space_usage(conn), logger=logger)


def load_simple_table(conn, target: str, path: Path, cols: list[str], batch_size: int, execute: bool, logger) -> None:
    pf = pq.ParquetFile(path)
    fp = checkpoints.compute_file_sha256(path)
    logger.info("AMZ %s: source=%s rows=%d batch_size=%d fp=%s...", target, path.name, pf.metadata.num_rows, batch_size, fp[:12])
    if not execute:
        return
    sql = f"INSERT INTO {target} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})"
    safety.run_all_safety_checks(db.get_log_space_usage(conn), logger=logger)
    state = checkpoints.fetch_committed_state(conn, target, path.name, fp)
    offset = 0
    for batch_num, batch in enumerate(pf.iter_batches(batch_size=batch_size, columns=cols)):
        n_rows = batch.num_rows
        if batch_num in state.committed_batch_numbers:
            logger.info("SKIP %s batch %d (offset=%d, rows=%d) — already COMMITTED", target, batch_num, offset, n_rows)
            offset += n_rows
            continue
        rows = list(zip(*[batch.column(c).to_pylist() for c in cols]))
        t0 = time.time()
        cur = conn.cursor()
        try:
            db.execute_batch_insert(cur, sql, rows, fast_executemany=True)
            elapsed_ms = int((time.time() - t0) * 1000)
            checkpoints.record_committed_batch(
                cur, target, path.name, fp, batch_num, offset, n_rows, n_rows,
                first_key=str(rows[0][0]), last_key=str(rows[-1][0]), elapsed_ms=elapsed_ms,
            )
            conn.commit()
            elapsed = max(time.time() - t0, 1e-6)
            logger.info(
                "COMMITTED %s batch %d (offset=%d, rows=%d, %.2fs, %.0f rows/s, mem=%s)",
                target, batch_num, offset, n_rows, elapsed, n_rows / elapsed,
                safety.get_process_memory_mib(),
            )
        except Exception as exc:
            _safe_rollback_and_log_failure(
                conn, target, path.name, fp, batch_num, offset, n_rows, exc, logger,
            )
            logger.error("FAILED %s batch %d (offset=%d): %s", target, batch_num, offset, exc)
            raise
        offset += n_rows
        safety.run_all_safety_checks(db.get_log_space_usage(conn), logger=logger)


def load_reviews_text(
    conn,
    execute: bool,
    logger,
    max_rows: int | None = None,
    batch_size: int = etl_config.BATCH_SIZE_LOB_TEXT,
    verify_benchmark: bool = False,
) -> dict:
    """Prepared loader & benchmark mode for ``amz.footwear_reviews_text``."""
    if max_rows is not None:
        validate_benchmark_row_limit(max_rows, batch_size)

    target = "amz.footwear_reviews_text"
    path = project_config.AMAZON_PROCESSED_REVIEWS_TEXT_PARQUET
    pf = pq.ParquetFile(path)
    fp = checkpoints.compute_file_sha256(path)
    limit = max_rows if max_rows is not None else pf.metadata.num_rows
    if limit > pf.metadata.num_rows:
        raise ValueError(f"Requested limit ({limit}) exceeds source rows ({pf.metadata.num_rows}).")

    logger.info(
        "AMZ %s (benchmark=%s): limit=%d/%d batch_size=%d fp=%s...",
        target, verify_benchmark, limit, pf.metadata.num_rows, batch_size, fp[:12],
    )
    if not execute:
        return {"mode": "dry_run", "limit": limit, "batch_size": batch_size, "source_rows": pf.metadata.num_rows}

    cols = ["review_id", "parent_asin", "review_date", "title", "text"]
    sql = "INSERT INTO amz.footwear_reviews_text (review_id, parent_asin, review_date, title, [text]) VALUES (?, ?, ?, ?, ?)"
    # Explicit inputsizes prevents fast_executemany right-truncation on NVARCHAR(MAX)
    inputsizes = [
        (pyodbc.SQL_CHAR, 32, 0),
        (pyodbc.SQL_CHAR, 10, 0),
        None,
        (pyodbc.SQL_WVARCHAR, 256, 0),
        (pyodbc.SQL_WVARCHAR, 0, 0),  # 0 => NVARCHAR(MAX)
    ]

    log_before = db.get_log_space_usage(conn)
    space_before = _get_text_space_stats(conn, target)
    preexisting_rows = space_before["row_count"]
    safety.run_all_safety_checks(log_before, logger=logger)
    state = checkpoints.fetch_committed_state(conn, target, path.name, fp)

    t_start = time.time()
    loaded_now = 0
    expected_bench_ids: list[str] = []
    expected_title_u16 = 0
    expected_text_u16 = 0
    offset = 0

    for batch_num, batch in enumerate(pf.iter_batches(batch_size=batch_size, columns=cols)):
        if offset >= limit:
            break
        n_rows = min(batch.num_rows, limit - offset)
        data = None
        if verify_benchmark:
            data = {c: batch.column(c).slice(0, n_rows).to_pylist() for c in cols}
            expected_bench_ids.extend(data["review_id"])
            expected_title_u16 += sum(len(s.encode("utf-16-le")) for s in data["title"])
            expected_text_u16 += sum(len(s.encode("utf-16-le")) for s in data["text"])

        if batch_num in state.committed_batch_numbers:
            logger.info("SKIP %s batch %d (offset=%d, rows=%d) — already COMMITTED", target, batch_num, offset, n_rows)
            offset += n_rows
            continue

        if data is None:
            data = {c: batch.column(c).slice(0, n_rows).to_pylist() for c in cols}
        rows = list(zip(data["review_id"], data["parent_asin"], data["review_date"], data["title"], data["text"]))

        t0 = time.time()
        cur = conn.cursor()
        try:
            db.execute_batch_insert(cur, sql, rows, fast_executemany=True, inputsizes=inputsizes)
            elapsed_ms = int((time.time() - t0) * 1000)
            checkpoints.record_committed_batch(
                cur, target, path.name, fp, batch_num, offset, n_rows, n_rows,
                first_key=rows[0][0], last_key=rows[-1][0], elapsed_ms=elapsed_ms,
            )
            conn.commit()
            loaded_now += n_rows
            elapsed = max(time.time() - t0, 1e-6)
            logger.info(
                "COMMITTED %s batch %d (offset=%d, rows=%d, %.2fs, %.0f rows/s, mem=%s)",
                target, batch_num, offset, n_rows, elapsed, n_rows / elapsed,
                safety.get_process_memory_mib(),
            )
        except Exception as exc:
            _safe_rollback_and_log_failure(
                conn, target, path.name, fp, batch_num, offset, n_rows, exc, logger,
            )
            logger.error("FAILED %s batch %d (offset=%d): %s", target, batch_num, offset, exc)
            raise
        offset += n_rows
        safety.run_all_safety_checks(db.get_log_space_usage(conn), logger=logger)

    total_sec = max(time.time() - t_start, 1e-6)
    log_after = db.get_log_space_usage(conn)
    space_after = _get_text_space_stats(conn, target)
    report = {
        "rows_loaded_this_run": loaded_now,
        "elapsed_sec": round(total_sec, 2),
        "throughput_rows_per_sec": round(loaded_now / total_sec, 1),
        "memory": safety.get_process_memory_mib(),
        "log_before": log_before,
        "log_after": log_after,
        "space_before": space_before,
        "space_after": space_after,
    }

    if verify_benchmark:
        report["verification"] = _verify_benchmark_window(
            conn=conn,
            target_table=target,
            analytics_table="amz.fact_reviews_analytics",
            expected_ids=expected_bench_ids,
            expected_title_u16=expected_title_u16,
            expected_text_u16=expected_text_u16,
            preexisting_rows=preexisting_rows,
        )
        logger.info("BENCHMARK REPORT: %s", json.dumps(report, indent=2))
    return report


def parse_and_validate_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse and strictly validate Amazon ETL CLI arguments before touching SQL Server."""
    parser = argparse.ArgumentParser(description="Load Amazon Reviews 2023 tables into TRENDORA_DW.")
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument("--all-nontext", action="store_true", help="Load metadata, analytics, monthly, and product summary.")
    mode_group.add_argument("--benchmark-text", type=int, metavar="N", help=f"Benchmark first N rows of review text (positive multiple of {etl_config.BATCH_SIZE_LOB_TEXT}, e.g. {etl_config.AMZ_BENCHMARK_ROWS}).")
    mode_group.add_argument("--load-text-full", action="store_true", help="Resume/load all remaining review text rows.")
    mode_group.add_argument("--verify-boundaries", action="store_true", help="Read-only exact string/UTF-16 verification of max-length boundary review records.")
    parser.add_argument("--execute", action="store_true", help="Actually execute SQL inserts (default is dry-run).")
    args = parser.parse_args(argv)

    has_mode = (
        args.all_nontext
        or (args.benchmark_text is not None)
        or args.load_text_full
        or args.verify_boundaries
    )
    if args.execute and not has_mode:
        parser.error("An explicit mode (--all-nontext, --benchmark-text N, or --load-text-full) is required with --execute.")
    if args.verify_boundaries and args.execute:
        parser.error("--verify-boundaries is strictly read-only and cannot be combined with --execute.")
    if args.benchmark_text is not None:
        try:
            validate_benchmark_row_limit(args.benchmark_text, etl_config.BATCH_SIZE_LOB_TEXT)
        except ValueError as exc:
            parser.error(str(exc))
    return args


def main(argv: list[str] | None = None) -> None:
    args = parse_and_validate_args(argv)

    etl_config.configure_session_env_and_dirs()
    logger = etl_config.get_etl_logger("etl.amazon", "etl_amazon.log")
    logger.info("Starting load_amazon (execute=%s)", args.execute)

    if args.verify_boundaries:
        conn = db.connect(autocommit=True)
        try:
            result = verify_boundary_records(conn)
            print(json.dumps(result, indent=2))
        finally:
            conn.close()
        return

    conn = db.connect(autocommit=False) if args.execute else None
    try:
        if args.all_nontext or (args.benchmark_text is None and not args.load_text_full):
            load_metadata(conn, args.execute, logger)
            load_reviews_analytics(conn, args.execute, logger)
            load_simple_table(
                conn, "amz.fact_monthly_trends", project_config.AMAZON_PROCESSED_MONTHLY_TRENDS_PARQUET,
                ["review_month", "review_year", "review_count", "distinct_product_count", "average_rating", "verified_purchase_count", "helpful_vote_total", "empty_text_count", "is_partial_month", "is_partial_year"],
                etl_config.BATCH_SIZE_SMALL, args.execute, logger,
            )
            load_simple_table(
                conn, "amz.fact_product_summary", project_config.AMAZON_PROCESSED_PRODUCT_SUMMARY_PARQUET,
                ["parent_asin", "review_count", "average_rating", "rating_1_count", "rating_2_count", "rating_3_count", "rating_4_count", "rating_5_count", "verified_purchase_count", "helpful_vote_total", "first_review_date", "last_review_date"],
                etl_config.BATCH_SIZE_STANDARD, args.execute, logger,
            )
        elif args.benchmark_text is not None:
            load_reviews_text(conn, args.execute, logger, max_rows=args.benchmark_text, verify_benchmark=True)
        elif args.load_text_full:
            load_reviews_text(conn, args.execute, logger, max_rows=None, verify_benchmark=False)
    finally:
        if conn is not None:
            conn.close()


if __name__ == "__main__":
    main()
