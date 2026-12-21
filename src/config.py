"""Project paths and approved processing configuration for TRENDORA.

Design guardrails:
- Raw datasets under ``datasets/raw/`` are strictly read-only and immutable.
- Processed analytical datasets are written under ``datasets/processed/``.
- Temporary processing files use ``D:\\All_Projects\\TRENDORA\\.tmp`` configured
  *only* within the current Python process (global Windows environment variables
  are never modified).
- Export/snapshot reference dates are pinned explicitly so rerunning pipelines
  on a later calendar date never silently alters historical flags.
"""

from __future__ import annotations

import os
import tempfile
from datetime import date
from pathlib import Path

# ---------------------------------------------------------------------------
# Core project paths
# ---------------------------------------------------------------------------
PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent
DATASETS_DIR: Path = PROJECT_ROOT / "datasets"
RAW_DIR: Path = DATASETS_DIR / "raw"
PROCESSED_DIR: Path = DATASETS_DIR / "processed"
REPORTS_DIR: Path = PROJECT_ROOT / "reports"
TMP_DIR: Path = PROJECT_ROOT / ".tmp"

# Raw source directories (read-only)
RAW_GOOGLE_TRENDS_DIR: Path = RAW_DIR / "google_trends"
RAW_RETAILROCKET_DIR: Path = RAW_DIR / "retailrocket"
RAW_AMAZON_DIR: Path = RAW_DIR / "amazon_reviews"

# Processed output directories
PROCESSED_GOOGLE_TRENDS_DIR: Path = PROCESSED_DIR / "google_trends"
PROCESSED_GOOGLE_TRENDS_SAMPLES_DIR: Path = PROCESSED_GOOGLE_TRENDS_DIR / "samples"
PROCESSED_RETAILROCKET_DIR: Path = PROCESSED_DIR / "retailrocket"
PROCESSED_AMAZON_DIR: Path = PROCESSED_DIR / "amazon_reviews"

# ---------------------------------------------------------------------------
# Storage & file format settings
# ---------------------------------------------------------------------------
PARQUET_ENGINE: str = "pyarrow"
PARQUET_COMPRESSION: str = "snappy"
CSV_CHUNK_SIZE: int = 200_000

# ---------------------------------------------------------------------------
# Google Trends configuration
# ---------------------------------------------------------------------------
# Pinned snapshot/export date for the currently downloaded Google Trends CSVs.
# Update this ONLY when genuinely refreshed CSV exports are placed in
# datasets/raw/google_trends/.
GOOGLE_TRENDS_EXPORT_DATE: date = date(2026, 12, 20)

GOOGLE_TRENDS_OUTPUT_PARQUET: Path = (
    PROCESSED_GOOGLE_TRENDS_DIR / "google_trends_monthly.parquet"
)
GOOGLE_TRENDS_KEYWORDS_PARQUET: Path = (
    PROCESSED_GOOGLE_TRENDS_DIR / "google_trends_keywords.parquet"
)
GOOGLE_TRENDS_SAMPLE_CSV: Path = (
    PROCESSED_GOOGLE_TRENDS_SAMPLES_DIR / "google_trends_monthly_sample.csv"
)
GOOGLE_TRENDS_REPORT_PATH: Path = REPORTS_DIR / "google_trends_processing.md"

# Expected keywords as they appear in the raw CSV header columns
EXPECTED_GOOGLE_TRENDS_KEYWORDS: tuple[str, ...] = (
    "Adidas Shoes",
    "Nike Shoes",
    "Running Shoes",
    "Sneakers",
    "Sports Shoes",
)

# ---------------------------------------------------------------------------
# Future Amazon Reviews 2023 scope (approved; NOT executed in current step)
# ---------------------------------------------------------------------------
AMAZON_RAW_REVIEWS_FILE: Path = RAW_AMAZON_DIR / "Clothing_Shoes_and_Jewelry.jsonl.gz"
AMAZON_RAW_META_FILE: Path = (
    RAW_AMAZON_DIR / "meta_Clothing_Shoes_and_Jewelry.jsonl.gz"
)
AMAZON_JOIN_KEY: str = "parent_asin"
AMAZON_TARGET_YEAR_START: int = 2021
AMAZON_TARGET_YEAR_END: int = 2023
AMAZON_FOOTWEAR_SEARCH_TERMS: tuple[str, ...] = (
    "nike shoes",
    "adidas shoes",
    "running shoes",
    "sneakers",
    "sports shoes",
)
AMAZON_FOOTWEAR_CATEGORY_TERMS: tuple[str, ...] = (
    "shoes",
    "footwear",
    "sneakers",
    "running",
    "athletic",
    "boots",
    "sandals",
    "loafers",
    "flats",
    "heels",
    "slippers",
)
AMAZON_PROCESSED_META_PARQUET: Path = (
    PROCESSED_AMAZON_DIR / "footwear_metadata.parquet"
)
AMAZON_PROCESSED_REVIEWS_ANALYTICS_PARQUET: Path = (
    PROCESSED_AMAZON_DIR / "footwear_reviews_analytics_2021_2023.parquet"
)
AMAZON_PROCESSED_REVIEWS_TEXT_PARQUET: Path = (
    PROCESSED_AMAZON_DIR / "footwear_reviews_text_2021_2023.parquet"
)
AMAZON_PROCESSED_MONTHLY_TRENDS_PARQUET: Path = (
    PROCESSED_AMAZON_DIR / "footwear_monthly_trends.parquet"
)
AMAZON_PROCESSED_PRODUCT_SUMMARY_PARQUET: Path = (
    PROCESSED_AMAZON_DIR / "footwear_product_summary.parquet"
)
AMAZON_REPORT_PATH: Path = REPORTS_DIR / "amazon_reviews_processing.md"

# ---------------------------------------------------------------------------
# RetailRocket configuration (2015 historical behavioral dataset)
# ---------------------------------------------------------------------------
RETAILROCKET_EVENTS_FILE: Path = RAW_RETAILROCKET_DIR / "events.csv"
RETAILROCKET_CATEGORY_TREE_FILE: Path = RAW_RETAILROCKET_DIR / "category_tree.csv"
RETAILROCKET_ITEM_PROPS_FILES: tuple[Path, ...] = (
    RAW_RETAILROCKET_DIR / "item_properties_part1.csv",
    RAW_RETAILROCKET_DIR / "item_properties_part2.csv",
)
RETAILROCKET_UNKNOWN_CATEGORY_ID: int = -1
RETAILROCKET_EXPECTED_EXACT_EVENT_DUPS: int = 460

RETAILROCKET_FACT_EVENTS_PARQUET: Path = PROCESSED_RETAILROCKET_DIR / "fact_events.parquet"
RETAILROCKET_CAT_SNAPSHOTS_PARQUET: Path = (
    PROCESSED_RETAILROCKET_DIR / "item_category_snapshots.parquet"
)
RETAILROCKET_AVAIL_SNAPSHOTS_PARQUET: Path = (
    PROCESSED_RETAILROCKET_DIR / "item_available_snapshots.parquet"
)
RETAILROCKET_DIM_CATEGORY_PARQUET: Path = PROCESSED_RETAILROCKET_DIR / "dim_category.parquet"
RETAILROCKET_DIM_ITEM_PARQUET: Path = PROCESSED_RETAILROCKET_DIR / "dim_item.parquet"
RETAILROCKET_EVENT_STATE_HISTORY_PARQUET: Path = (
    PROCESSED_RETAILROCKET_DIR / "fact_event_state_history.parquet"
)
RETAILROCKET_FACT_DAILY_FUNNEL_PARQUET: Path = (
    PROCESSED_RETAILROCKET_DIR / "fact_daily_funnel.parquet"
)
RETAILROCKET_FACT_DAILY_SEQUENTIAL_PARQUET: Path = (
    PROCESSED_RETAILROCKET_DIR / "fact_daily_sequential.parquet"
)
RETAILROCKET_FACT_ITEM_FUNNEL_PARQUET: Path = (
    PROCESSED_RETAILROCKET_DIR / "fact_item_funnel.parquet"
)
RETAILROCKET_REPORT_PATH: Path = REPORTS_DIR / "retailrocket_processing.md"


# ---------------------------------------------------------------------------
# Session-local temporary directory configuration
# ---------------------------------------------------------------------------
def configure_session_temp_dir(tmp_dir: Path = TMP_DIR) -> Path:
    """Create ``tmp_dir``, verify writability, and point Python's temp dir to it
    for the current process only (never alters global OS environment variables).
    """
    resolved = Path(tmp_dir).resolve()
    resolved.mkdir(parents=True, exist_ok=True)

    # Verify writability using an ephemeral probe file that is deleted immediately.
    with tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        prefix=".trendora_write_check_",
        suffix=".tmp",
        dir=resolved,
        delete=True,
    ) as probe:
        probe.write("ok")
        probe.flush()

    tmp_str = str(resolved)
    os.environ["TEMP"] = tmp_str
    os.environ["TMP"] = tmp_str
    os.environ["TMPDIR"] = tmp_str
    tempfile.tempdir = tmp_str
    return resolved


def default_reference_date() -> date:
    """Return the pinned Google Trends export/snapshot date (never date.today()).

    Update ``GOOGLE_TRENDS_EXPORT_DATE`` when genuinely refreshed exports are
    downloaded into ``datasets/raw/google_trends/``.
    """
    return GOOGLE_TRENDS_EXPORT_DATE
