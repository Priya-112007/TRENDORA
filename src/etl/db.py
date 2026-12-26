"""Database connection, transient retry, log monitoring, and batch insert helpers."""

from __future__ import annotations

import logging
import time
from typing import Callable, Sequence, TypeVar

import pyodbc

from src.etl import config as etl_config

T = TypeVar("T")

# Transient ODBC SQLSTATE codes eligible for retry (connection loss, deadlock, timeout)
TRANSIENT_SQLSTATES = frozenset({"08S01", "08001", "08007", "40001", "HYT00", "HYT01"})


def connect(
    database: str = etl_config.SQL_SERVER_DATABASE,
    host: str = etl_config.SQL_SERVER_HOST,
    autocommit: bool = False,
    timeout: int = etl_config.SQL_CONNECTION_TIMEOUT_SEC,
) -> pyodbc.Connection:
    """Open an ODBC Driver 18 connection using Windows Authentication."""
    conn_str = etl_config.build_connection_string(database=database, host=host)
    return pyodbc.connect(conn_str, autocommit=autocommit, timeout=timeout)


def _extract_sqlstate(exc: BaseException) -> str | None:
    if isinstance(exc, pyodbc.Error) and exc.args:
        first = str(exc.args[0])
        if len(first) == 5:
            return first
    return None


def is_transient_error(exc: BaseException) -> bool:
    """Return True only for transient connectivity/timeout/deadlock errors."""
    state = _extract_sqlstate(exc)
    return state in TRANSIENT_SQLSTATES


def with_transient_retry(
    fn: Callable[[], T],
    logger: logging.Logger | None = None,
    operation: str = "sql_op",
) -> T:
    """Retry ``fn`` ONLY on transient SQLSTATE errors with bounded exponential backoff."""
    attempts = etl_config.MAX_TRANSIENT_RETRIES + 1
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except Exception as exc:
            if not is_transient_error(exc) or attempt >= attempts:
                raise
            delay = etl_config.RETRY_BACKOFF_SECONDS[
                min(attempt - 1, len(etl_config.RETRY_BACKOFF_SECONDS) - 1)
            ]
            if logger:
                logger.warning(
                    "Transient error on %s (attempt %d/%d, SQLSTATE=%s): %s; retrying in %.1fs",
                    operation,
                    attempt,
                    attempts,
                    _extract_sqlstate(exc),
                    exc,
                    delay,
                )
            time.sleep(delay)
    raise RuntimeError("Unreachable retry loop exit")  # pragma: no cover


def get_log_space_usage(conn: pyodbc.Connection) -> dict[str, object]:
    """Read current transaction-log size, usage, and reuse wait reason."""
    cur = conn.cursor()
    cur.execute(
        """
        SELECT
            CAST(l.total_log_size_in_bytes / 1048576.0 AS FLOAT) AS total_log_mb,
            CAST(l.used_log_space_in_bytes / 1048576.0 AS FLOAT) AS used_log_mb,
            CAST(l.used_log_space_in_percent AS FLOAT) AS used_log_pct,
            d.log_reuse_wait_desc
        FROM sys.dm_db_log_space_usage l
        JOIN sys.databases d ON d.database_id = l.database_id
        """
    )
    row = cur.fetchone()
    if row is None:
        raise RuntimeError("Unable to read sys.dm_db_log_space_usage")
    return {
        "total_log_mb": round(float(row[0]), 2),
        "used_log_mb": round(float(row[1]), 2),
        "used_log_pct": round(float(row[2]), 2),
        "log_reuse_wait_desc": str(row[3]),
    }


def get_table_row_count(conn: pyodbc.Connection, target_table: str) -> int:
    """Return exact row count of ``target_table`` via ``sys.partitions``."""
    cur = conn.cursor()
    cur.execute(
        """
        SELECT ISNULL(SUM(p.rows), 0)
        FROM sys.partitions p
        WHERE p.object_id = OBJECT_ID(?)
          AND p.index_id IN (0, 1)
        """,
        (target_table,),
    )
    val = cur.fetchone()[0]
    return int(val or 0)


def execute_batch_insert(
    cursor: pyodbc.Cursor,
    insert_sql: str,
    rows: Sequence[tuple],
    fast_executemany: bool = True,
    inputsizes: Sequence[tuple | int | None] | None = None,
) -> None:
    """Execute a parameterized batch insert using optional explicit ``setinputsizes``."""
    if not rows:
        return
    if inputsizes is not None:
        cursor.setinputsizes(list(inputsizes))
    cursor.fast_executemany = fast_executemany
    cursor.executemany(insert_sql, rows)
