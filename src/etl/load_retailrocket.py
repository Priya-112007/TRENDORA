"""Streaming, restart-safe loader for all 9 RetailRocket tables in topological FK order.

By default runs in safe ``--dry-run`` mode. Pass ``--execute`` only when
authorized to load data into ``TRENDORA_DW``.
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import pyarrow.parquet as pq

from src import config as project_config
from src.etl import checkpoints, config as etl_config, db, safety

# Exact topological FK loading order
RR_LOAD_ORDER: tuple[tuple[str, Path, list[str], int], ...] = (
    (
        "rr.dim_category",
        project_config.RETAILROCKET_DIM_CATEGORY_PARQUET,
        ["categoryid", "parentid", "root_categoryid", "depth", "level_0", "level_1", "level_2", "level_3", "level_4", "level_5", "path_str", "is_unknown"],
        etl_config.BATCH_SIZE_SMALL,
    ),
    (
        "rr.dim_item",
        project_config.RETAILROCKET_DIM_ITEM_PARQUET,
        ["itemid", "in_item_properties", "in_events", "latest_categoryid", "latest_category_snapshot_ms", "latest_available", "latest_available_snapshot_ms", "category_changed_flag", "available_changed_flag"],
        etl_config.BATCH_SIZE_STANDARD,
    ),
    (
        "rr.item_category_snapshots",
        project_config.RETAILROCKET_CAT_SNAPSHOTS_PARQUET,
        ["itemid", "snapshot_timestamp_ms", "snapshot_ts_utc", "snapshot_date", "categoryid"],
        etl_config.BATCH_SIZE_STANDARD,
    ),
    (
        "rr.item_available_snapshots",
        project_config.RETAILROCKET_AVAIL_SNAPSHOTS_PARQUET,
        ["itemid", "snapshot_timestamp_ms", "snapshot_ts_utc", "snapshot_date", "available"],
        etl_config.BATCH_SIZE_STANDARD,
    ),
    (
        "rr.fact_events",
        project_config.RETAILROCKET_FACT_EVENTS_PARQUET,
        ["event_id", "timestamp_ms", "event_ts_utc", "event_date", "visitorid", "itemid", "event", "transactionid"],
        etl_config.BATCH_SIZE_STANDARD,
    ),
    (
        "rr.fact_event_state_history",
        project_config.RETAILROCKET_EVENT_STATE_HISTORY_PARQUET,
        ["event_id", "itemid", "event_timestamp_ms", "categoryid_at_event", "category_snapshot_ts_ms", "category_status", "available_at_event", "available_snapshot_ts_ms", "available_status"],
        etl_config.BATCH_SIZE_STANDARD,
    ),
    (
        "rr.fact_daily_funnel",
        project_config.RETAILROCKET_FACT_DAILY_FUNNEL_PARQUET,
        ["event_date", "event_type", "event_count", "unique_visitors", "unique_items", "distinct_transaction_count"],
        etl_config.BATCH_SIZE_SMALL,
    ),
    (
        "rr.fact_daily_sequential",
        project_config.RETAILROCKET_FACT_DAILY_SEQUENTIAL_PARQUET,
        ["event_date", "view_count", "addtocart_count", "transaction_event_count", "distinct_transaction_count", "agg_ratio_cart_to_view", "agg_ratio_tx_event_to_view", "carts_with_prior_view", "tx_events_with_prior_view", "tx_events_with_prior_cart", "tx_events_with_prior_view_and_cart"],
        etl_config.BATCH_SIZE_SMALL,
    ),
    (
        "rr.fact_item_funnel",
        project_config.RETAILROCKET_FACT_ITEM_FUNNEL_PARQUET,
        ["itemid", "view_count", "addtocart_count", "transaction_event_count", "distinct_transaction_count", "unique_visitors_total", "unique_view_visitors", "repeat_view_pairs", "has_view", "has_addtocart", "has_transaction", "agg_ratio_cart_to_view", "agg_ratio_tx_event_to_view", "carts_with_prior_view", "tx_events_with_prior_view", "tx_events_with_prior_cart", "tx_events_with_prior_view_and_cart"],
        etl_config.BATCH_SIZE_STANDARD,
    ),
)


def _format_insert_sql(target: str, cols: list[str]) -> str:
    quoted = [f"[{c}]" if c == "event" else c for c in cols]
    return f"INSERT INTO {target} ({', '.join(quoted)}) VALUES ({', '.join('?' * len(cols))})"


_DIM_CATEGORY_INT_COLS = frozenset({
    "categoryid", "parentid", "root_categoryid", "depth",
    "level_0", "level_1", "level_2", "level_3", "level_4", "level_5",
})


def prepare_dim_category_rows(parquet_path: Path, cols: list[str]) -> list[tuple]:
    """Read ``dim_category.parquet`` via PyArrow preserving exact ``int | None`` types.

    Sorts by ``(depth, categoryid)`` ascending and validates that every non-null
    ``parentid`` appears earlier in the load order (self-referencing FK safety).
    """
    tbl = pq.read_table(parquet_path, columns=cols)
    py_cols = [tbl.column(c).to_pylist() for c in cols]
    rows = list(zip(*py_cols))

    depth_idx = cols.index("depth")
    cat_idx = cols.index("categoryid")
    parent_idx = cols.index("parentid")

    rows.sort(key=lambda r: (r[depth_idx], r[cat_idx]))

    seen_ids: set[int] = set()
    for row in rows:
        for col_name, val in zip(cols, row):
            if col_name in _DIM_CATEGORY_INT_COLS and val is not None:
                if type(val) is not int:
                    raise TypeError(
                        f"rr.dim_category column '{col_name}' expected exact int | None, "
                        f"got {type(val).__name__} ({val!r})"
                    )
        cat_id = row[cat_idx]
        parent_id = row[parent_idx]
        seen_ids.add(cat_id)
        if parent_id is not None and parent_id not in seen_ids:
            raise ValueError(
                f"Self-FK order violation in rr.dim_category: categoryid={cat_id} "
                f"references parentid={parent_id} before parent is inserted"
            )
    return rows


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


def load_rr_table(conn, target: str, parquet_path: Path, cols: list[str], batch_size: int, execute: bool, logger) -> None:
    pf = pq.ParquetFile(parquet_path)
    total_rows = pf.metadata.num_rows
    fp = checkpoints.compute_file_sha256(parquet_path)
    logger.info("RR %s: source=%s rows=%d batch_size=%d fp=%s...", target, parquet_path.name, total_rows, batch_size, fp[:12])
    if not execute:
        return

    safety.run_all_safety_checks(db.get_log_space_usage(conn), logger=logger)
    state = checkpoints.fetch_committed_state(conn, target, parquet_path.name, fp)
    sql = _format_insert_sql(target, cols)

    # Self-FK table rr.dim_category MUST load depth ASC (-1 Unknown, 0 roots, 1..5)
    if target == "rr.dim_category":
        if 0 in state.committed_batch_numbers:
            logger.info("RR %s batch 0 already COMMITTED — skipping.", target)
            return
        rows = prepare_dim_category_rows(parquet_path, cols)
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
            _safe_rollback_and_log_failure(
                conn, target, parquet_path.name, fp, 0, 0, len(rows), exc, logger,
            )
            logger.error("FAILED %s batch 0: %s", target, exc)
            raise
        safety.run_all_safety_checks(db.get_log_space_usage(conn), logger=logger)
        return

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
            def _do_insert() -> None:
                db.execute_batch_insert(cur, sql, rows, fast_executemany=True)
                elapsed_ms_inner = int((time.time() - t0) * 1000)
                checkpoints.record_committed_batch(
                    cur, target, parquet_path.name, fp, batch_num, offset, n_rows, n_rows,
                    first_key=str(rows[0][0]), last_key=str(rows[-1][0]), elapsed_ms=elapsed_ms_inner,
                )
                conn.commit()

            db.with_transient_retry(_do_insert, logger=logger, operation=f"{target}[b{batch_num}]")
            elapsed = max(time.time() - t0, 1e-6)
            logger.info(
                "COMMITTED %s batch %d (offset=%d, rows=%d, %.2fs, %.0f rows/s, mem=%s)",
                target, batch_num, offset, n_rows, elapsed, n_rows / elapsed, safety.get_process_memory_mib(),
            )
        except Exception as exc:
            _safe_rollback_and_log_failure(
                conn, target, parquet_path.name, fp, batch_num, offset, n_rows, exc, logger,
            )
            logger.error("FAILED %s batch %d (offset=%d): %s", target, batch_num, offset, exc)
            raise
        offset += n_rows
        safety.run_all_safety_checks(db.get_log_space_usage(conn), logger=logger)


def main() -> None:
    parser = argparse.ArgumentParser(description="Load RetailRocket tables into TRENDORA_DW in FK order.")
    parser.add_argument("--table", choices=[x[0] for x in RR_LOAD_ORDER], help="Load a single table.")
    parser.add_argument("--all", action="store_true", help="Process all 9 RetailRocket tables in order.")
    parser.add_argument("--execute", action="store_true", help="Actually execute SQL inserts (default is dry-run).")
    args = parser.parse_args()

    etl_config.configure_session_env_and_dirs()
    logger = etl_config.get_etl_logger("etl.retailrocket", "etl_retailrocket.log")

    selected = [x for x in RR_LOAD_ORDER if (args.all or not args.table or x[0] == args.table)]
    logger.info("Starting load_retailrocket (tables=%d, execute=%s)", len(selected), args.execute)

    conn = db.connect(autocommit=False) if args.execute else None
    try:
        for target, path, cols, bs in selected:
            load_rr_table(conn, target, path, cols, bs, args.execute, logger)
    finally:
        if conn is not None:
            conn.close()


if __name__ == "__main__":
    main()
