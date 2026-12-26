"""Authoritative SQL-side transactional batch ledger (``meta.etl_batch_ledger``).

Every committed batch writes its target-table rows AND its ``'COMMITTED'``
ledger record inside the EXACT SAME SQL Server transaction. External JSON
files are NEVER used as authoritative restart checkpoints.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path

import pyodbc


class SourceFingerprintMismatchError(RuntimeError):
    """Raised when resuming a load whose source file SHA-256 differs from committed batches."""


class LedgerIntegrityError(RuntimeError):
    """Raised when committed ledger row totals diverge from actual target table rows."""


@dataclass(frozen=True)
class CommittedBatchState:
    target_table: str
    source_file: str
    source_fingerprint: str
    committed_batch_numbers: frozenset[int]
    total_committed_rows: int


def compute_file_sha256(path: Path, chunk_bytes: int = 8 * 1024 * 1024) -> str:
    """Compute a streaming SHA-256 hex digest (64 chars) without loading the file into RAM."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(chunk_bytes)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def fetch_committed_state(
    conn: pyodbc.Connection,
    target_table: str,
    source_file: str,
    expected_fingerprint: str,
    ledger_table: str = "meta.etl_batch_ledger",
) -> CommittedBatchState:
    """Read committed ledger entries for ``(target_table, source_file)`` and guard fingerprint."""
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT batch_number, source_fingerprint, committed_row_count
        FROM {ledger_table}
        WHERE target_table = ?
          AND source_file = ?
          AND [status] = 'COMMITTED'
        ORDER BY batch_number ASC
        """,
        (target_table, source_file),
    )
    rows = cur.fetchall()
    batch_nums: set[int] = set()
    total_rows = 0
    for batch_num, fp, committed_cnt in rows:
        fp_str = str(fp).strip().lower()
        if fp_str != expected_fingerprint.lower():
            raise SourceFingerprintMismatchError(
                f"Source fingerprint mismatch for {target_table} ({source_file}), "
                f"batch {batch_num}: ledger={fp_str} != current={expected_fingerprint.lower()}. "
                "Refusing unsafe resume!"
            )
        batch_nums.add(int(batch_num))
        total_rows += int(committed_cnt)

    return CommittedBatchState(
        target_table=target_table,
        source_file=source_file,
        source_fingerprint=expected_fingerprint.lower(),
        committed_batch_numbers=frozenset(batch_nums),
        total_committed_rows=total_rows,
    )


def record_committed_batch(
    cursor: pyodbc.Cursor,
    target_table: str,
    source_file: str,
    source_fingerprint: str,
    batch_number: int,
    row_offset: int,
    expected_row_count: int,
    committed_row_count: int,
    first_key: str | None = None,
    last_key: str | None = None,
    elapsed_ms: int | None = None,
    ledger_table: str = "meta.etl_batch_ledger",
) -> None:
    """Insert a ``COMMITTED`` ledger row inside the caller's ACTIVE transaction.

    Uses a fresh cursor on ``cursor.connection`` so ``setinputsizes`` or
    ``fast_executemany`` settings from the preceding batch insert can never
    truncate or mis-bind ledger columns, while remaining in the exact same
    SQL Server transaction. Caller MUST call ``conn.commit()`` afterward.
    """
    ledger_cur = cursor.connection.cursor()
    try:
        ledger_cur.fast_executemany = False
        ledger_cur.execute(
            f"""
            INSERT INTO {ledger_table} (
                target_table, source_file, source_fingerprint,
                batch_number, row_offset, expected_row_count, committed_row_count,
                first_key, last_key, [status], elapsed_ms, error_detail
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'COMMITTED', ?, NULL)
            """,
            (
                target_table,
                source_file,
                source_fingerprint.lower(),
                batch_number,
                row_offset,
                expected_row_count,
                committed_row_count,
                None if first_key is None else str(first_key)[:128],
                None if last_key is None else str(last_key)[:128],
                elapsed_ms,
            ),
        )
    finally:
        ledger_cur.close()


def record_failed_attempt(
    conn: pyodbc.Connection,
    target_table: str,
    source_file: str,
    source_fingerprint: str,
    batch_number: int,
    row_offset: int,
    expected_row_count: int,
    error_detail: str,
    elapsed_ms: int | None = None,
    ledger_table: str = "meta.etl_batch_ledger",
) -> None:
    """Optionally log a post-rollback ``FAILED`` diagnostic entry in its own transaction."""
    cur = conn.cursor()
    cur.execute(
        f"""
        INSERT INTO {ledger_table} (
            target_table, source_file, source_fingerprint,
            batch_number, row_offset, expected_row_count, committed_row_count,
            first_key, last_key, [status], elapsed_ms, error_detail
        )
        VALUES (?, ?, ?, ?, ?, ?, 0, NULL, NULL, 'FAILED', ?, ?)
        """,
        (
            target_table,
            source_file,
            source_fingerprint.lower(),
            batch_number,
            row_offset,
            expected_row_count,
            elapsed_ms,
            str(error_detail)[:2000],
        ),
    )
    conn.commit()
