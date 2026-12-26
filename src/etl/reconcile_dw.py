"""Read-only reconciliation checker comparing TRENDORA_DW against processed Parquet files."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pyarrow.parquet as pq

from src import config as project_config
from src.etl import config as etl_config, db

EXPECTED_TABLES: tuple[tuple[str, Path | None, int], ...] = (
    ("shared.dim_date", None, 4_383),
    ("gt.keywords", project_config.GOOGLE_TRENDS_KEYWORDS_PARQUET, 5),
    ("gt.fact_monthly", project_config.GOOGLE_TRENDS_OUTPUT_PARQUET, 305),
    ("rr.dim_category", project_config.RETAILROCKET_DIM_CATEGORY_PARQUET, 1_670),
    ("rr.dim_item", project_config.RETAILROCKET_DIM_ITEM_PARQUET, 466_868),
    ("rr.item_category_snapshots", project_config.RETAILROCKET_CAT_SNAPSHOTS_PARQUET, 788_214),
    ("rr.item_available_snapshots", project_config.RETAILROCKET_AVAIL_SNAPSHOTS_PARQUET, 1_503_639),
    ("rr.fact_events", project_config.RETAILROCKET_FACT_EVENTS_PARQUET, 2_755_641),
    ("rr.fact_event_state_history", project_config.RETAILROCKET_EVENT_STATE_HISTORY_PARQUET, 2_755_641),
    ("rr.fact_daily_funnel", project_config.RETAILROCKET_FACT_DAILY_FUNNEL_PARQUET, 417),
    ("rr.fact_daily_sequential", project_config.RETAILROCKET_FACT_DAILY_SEQUENTIAL_PARQUET, 139),
    ("rr.fact_item_funnel", project_config.RETAILROCKET_FACT_ITEM_FUNNEL_PARQUET, 235_061),
    ("amz.footwear_metadata", project_config.AMAZON_PROCESSED_META_PARQUET, 1_689_680),
    ("amz.fact_reviews_analytics", project_config.AMAZON_PROCESSED_REVIEWS_ANALYTICS_PARQUET, 3_962_125),
    ("amz.footwear_reviews_text", project_config.AMAZON_PROCESSED_REVIEWS_TEXT_PARQUET, 3_962_125),
    ("amz.fact_monthly_trends", project_config.AMAZON_PROCESSED_MONTHLY_TRENDS_PARQUET, 33),
    ("amz.fact_product_summary", project_config.AMAZON_PROCESSED_PRODUCT_SUMMARY_PARQUET, 362_434),
)


def reconcile(check_constraints: bool = False) -> dict:
    conn = db.connect(autocommit=True)
    try:
        rows = []
        mismatches = 0
        for target, pq_path, fallback_expected in EXPECTED_TABLES:
            expected = pq.ParquetFile(pq_path).metadata.num_rows if pq_path else fallback_expected
            actual = db.get_table_row_count(conn, target)
            matched = actual == expected
            if not matched:
                mismatches += 1
            rows.append({
                "table": target,
                "expected_rows": expected,
                "sql_rows": actual,
                "match": matched,
            })

        cur = conn.cursor()
        constraint_violations = None
        if check_constraints:
            cur.execute("DBCC CHECKCONSTRAINTS WITH ALL_CONSTRAINTS, NO_INFOMSGS")
            constraint_violations = []
            while True:
                if cur.description is not None:
                    constraint_violations.extend([list(r) for r in cur.fetchall()])
                if not cur.nextset():
                    break

        return {
            "table_count": len(rows),
            "mismatched_tables": mismatches,
            "all_matched": mismatches == 0,
            "log_space": db.get_log_space_usage(conn),
            "tables": rows,
            "constraint_violations": constraint_violations,
        }
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Read-only reconciliation between Parquet and TRENDORA_DW.")
    parser.add_argument("--check-constraints", action="store_true", help="Also run DBCC CHECKCONSTRAINTS WITH ALL_CONSTRAINTS, NO_INFOMSGS.")
    args = parser.parse_args()
    etl_config.configure_session_env_and_dirs()
    result = reconcile(check_constraints=args.check_constraints)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
