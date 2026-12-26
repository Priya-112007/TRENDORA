"""ETL-specific configuration reusing ``src.config`` project paths."""

from __future__ import annotations

import logging
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path

from src import config as project_config

# SQL Server connection defaults (Windows Authentication, ODBC Driver 18)
SQL_SERVER_HOST: str = os.environ.get("TRENDORA_SQL_HOST", "localhost")
SQL_SERVER_DATABASE: str = os.environ.get("TRENDORA_SQL_DB", "TRENDORA_DW")
SQL_ODBC_DRIVER: str = "ODBC Driver 18 for SQL Server"
SQL_CONNECTION_TIMEOUT_SEC: int = 15

# Safety thresholds (hard abort before next batch)
MIN_FREE_SPACE_D_GIB: float = 20.0
MIN_FREE_SPACE_C_GIB: float = 2.0
MAX_LOG_USED_MB: float = 4096.0
DEFAULT_BACKUP_DIR: Path = Path(r"D:\SQLServer\Backups")

# Logging & temp locations (strictly on D:)
ETL_LOG_DIR: Path = project_config.PROJECT_ROOT / "logs"
ETL_TMP_DIR: Path = project_config.TMP_DIR

# Retry settings for transient SQL/network errors only
MAX_TRANSIENT_RETRIES: int = 3
RETRY_BACKOFF_SECONDS: tuple[float, ...] = (2.0, 4.0, 8.0)

# Default batch sizes per table class
BATCH_SIZE_SMALL: int = 5_000
BATCH_SIZE_STANDARD: int = 50_000
BATCH_SIZE_WIDE_META: int = 20_000
BATCH_SIZE_LOB_TEXT: int = 10_000

# Amazon review-text benchmark settings
AMZ_BENCHMARK_ROWS: int = 250_000
AMZ_BOUNDARY_MAX_TITLE_REVIEW_ID: str = "b0b04a6332cc9f4ec853c6e8179c7f12"
AMZ_BOUNDARY_MAX_TEXT_REVIEW_ID: str = "9882a75af3af84a2ff6a5c8124e572cd"


@dataclass(frozen=True)
class TableLoadSpec:
    target_table: str
    parquet_path: Path
    batch_size: int
    key_column: str
    expected_rows: int


def configure_session_env_and_dirs() -> Path:
    """Ensure session TEMP/TMP/TMPDIR/PIP_CACHE_DIR and logs directory use D:."""
    tmp_dir = project_config.configure_session_temp_dir(ETL_TMP_DIR)
    os.environ["PIP_CACHE_DIR"] = str(tmp_dir)
    tempfile.tempdir = str(tmp_dir)
    ETL_LOG_DIR.mkdir(parents=True, exist_ok=True)
    return tmp_dir


def build_connection_string(database: str = SQL_SERVER_DATABASE, host: str = SQL_SERVER_HOST) -> str:
    """Build an ODBC Driver 18 Windows Authentication connection string."""
    return (
        f"DRIVER={{{SQL_ODBC_DRIVER}}};"
        f"SERVER={host};"
        f"DATABASE={database};"
        "Trusted_Connection=yes;"
        "TrustServerCertificate=yes;"
    )


def get_etl_logger(name: str, log_filename: str = "etl.log") -> logging.Logger:
    """Return a structured logger writing to both D:\\All_Projects\\TRENDORA\\logs and stdout."""
    ETL_LOG_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger

    logger.setLevel(logging.INFO)
    fmt = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    fh = logging.FileHandler(ETL_LOG_DIR / log_filename, encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)

    logger.addHandler(fh)
    logger.addHandler(sh)
    logger.propagate = False
    return logger
