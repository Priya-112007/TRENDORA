"""Read-only, memory-efficient dataset inspector for TRENDORA.

Scans datasets/raw/ (google_trends, amazon_reviews, retailrocket, and any other
subfolders) and reports file metadata, shapes, column names, data types, missing
values, duplicate counts, date/timestamp ranges, and basic numeric descriptive
statistics without modifying raw files or fabricating missing data.

Usage:
    python src/inspect_datasets.py
    python src/inspect_datasets.py --chunk-size 50000 --max-rows 200000
    python src/inspect_datasets.py --save-report reports/dataset_inspection.md
"""

from __future__ import annotations

import argparse
import csv
import gzip
import json
import math
import re
import sys
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterator

import numpy as np
import pandas as pd


DEFAULT_RAW_DIR = Path("datasets/raw")
EXPECTED_SOURCES = ("google_trends", "amazon_reviews", "retailrocket")
IGNORED_FILENAMES = {".gitkeep", ".DS_Store", "Thumbs.db", "desktop.ini"}

SUPPORTED_SUFFIXES = (
    ".csv.gz",
    ".tsv.gz",
    ".jsonl.gz",
    ".ndjson.gz",
    ".json.gz",
    ".csv",
    ".tsv",
    ".jsonl",
    ".ndjson",
    ".json",
    ".parquet",
    ".xlsx",
    ".xls",
)

DATE_COL_HINTS = (
    "date",
    "time",
    "timestamp",
    "week",
    "month",
    "year",
    "day",
    "created",
    "updated",
    "reviewtime",
    "review_time",
    "datetime",
)

# Plausible epoch bounds (1995-01-01 to 2035-01-01 UTC) to avoid treating
# arbitrary numeric IDs as Unix timestamps.
EPOCH_SECONDS_MIN = 788_918_400
EPOCH_SECONDS_MAX = 2_051_222_400


@dataclass
class OnlineNumericStats:
    """Streaming accumulator for exact count, mean, sample std, min, and max."""

    count: int = 0
    mean: float = 0.0
    m2: float = 0.0
    min_val: float = math.inf
    max_val: float = -math.inf

    def update_array(self, values: np.ndarray) -> None:
        clean = values[np.isfinite(values)]
        n = int(clean.size)
        if n == 0:
            return

        batch_mean = float(np.mean(clean))
        batch_min = float(np.min(clean))
        batch_max = float(np.max(clean))
        batch_m2 = float(np.sum((clean - batch_mean) ** 2))

        if self.count == 0:
            self.count = n
            self.mean = batch_mean
            self.m2 = batch_m2
            self.min_val = batch_min
            self.max_val = batch_max
            return

        total = self.count + n
        delta = batch_mean - self.mean
        self.mean += delta * (n / total)
        self.m2 += batch_m2 + (delta ** 2) * (self.count * n / total)
        self.count = total
        self.min_val = min(self.min_val, batch_min)
        self.max_val = max(self.max_val, batch_max)

    def to_dict(self) -> dict[str, Any]:
        if self.count == 0:
            return {"count": 0, "mean": None, "std": None, "min": None, "max": None}
        std = math.sqrt(self.m2 / (self.count - 1)) if self.count > 1 else 0.0
        return {
            "count": self.count,
            "mean": round(self.mean, 4),
            "std": round(std, 4),
            "min": round(self.min_val, 4),
            "max": round(self.max_val, 4),
        }


@dataclass
class DateTracker:
    """Tracks min/max timestamps and invalid counts across streamed chunks."""

    interpretation: str | None = None
    min_ts: pd.Timestamp | None = None
    max_ts: pd.Timestamp | None = None
    valid_count: int = 0
    invalid_count: int = 0
    decided_not_date: bool = False

    def update(self, series: pd.Series, col_name: str) -> None:
        if self.decided_not_date:
            return

        non_null = series.dropna()
        if non_null.empty:
            return

        if self.interpretation is None:
            detected = detect_date_interpretation(non_null, col_name)
            if detected is None:
                self.decided_not_date = True
                return
            self.interpretation = detected

        parsed = parse_datetime_series(non_null, self.interpretation)
        valid = parsed.dropna()
        self.valid_count += int(valid.shape[0])
        self.invalid_count += int(non_null.shape[0] - valid.shape[0])

        if not valid.empty:
            chunk_min = valid.min()
            chunk_max = valid.max()
            if self.min_ts is None or chunk_min < self.min_ts:
                self.min_ts = chunk_min
            if self.max_ts is None or chunk_max > self.max_ts:
                self.max_ts = chunk_max

    def to_dict(self) -> dict[str, Any] | None:
        if self.interpretation is None or self.valid_count == 0:
            return None
        return {
            "interpretation": self.interpretation,
            "min": self.min_ts.isoformat() if self.min_ts is not None else None,
            "max": self.max_ts.isoformat() if self.max_ts is not None else None,
            "valid_count": self.valid_count,
            "invalid_count": self.invalid_count,
        }


@dataclass
class FileInspection:
    """Structured inspection result for a single dataset file."""

    source_group: str
    file_name: str
    relative_path: str
    file_format: str
    size_bytes: int
    size_human: str
    status: str = "ok"
    note: str | None = None
    preamble_lines_skipped: int = 0
    rows: int | None = None
    sampled: bool = False
    columns: list[str] = field(default_factory=list)
    dtypes: dict[str, str] = field(default_factory=dict)
    missing_values: dict[str, int] = field(default_factory=dict)
    duplicate_records: int | None = None
    duplicate_method: str | None = None
    date_ranges: dict[str, dict[str, Any]] = field(default_factory=dict)
    numeric_stats: dict[str, dict[str, Any]] = field(default_factory=dict)


def format_bytes(num_bytes: int) -> str:
    """Return a human-readable file size."""
    units = ("B", "KB", "MB", "GB", "TB")
    value = float(num_bytes)
    for unit in units:
        if value < 1024 or unit == units[-1]:
            return f"{value:.2f} {unit}" if unit != "B" else f"{int(value)} B"
        value /= 1024
    return f"{num_bytes} B"


def detect_format(path: Path) -> str | None:
    lower = path.name.lower()
    for suffix in SUPPORTED_SUFFIXES:
        if lower.endswith(suffix):
            return suffix.lstrip(".").upper()
    return None


def looks_like_date_column(col_name: str) -> bool:
    normalized = col_name.strip().lower()
    return any(hint in normalized for hint in DATE_COL_HINTS)


def detect_epoch_unit(series: pd.Series) -> str | None:
    """Infer Unix epoch unit from numeric values within plausible years."""
    numeric = pd.to_numeric(series, errors="coerce").dropna()
    if numeric.empty:
        return None
    median_abs = float(numeric.abs().median())
    for unit, scale in (("s", 1), ("ms", 1_000), ("us", 1_000_000), ("ns", 1_000_000_000)):
        if (EPOCH_SECONDS_MIN * scale) <= median_abs <= (EPOCH_SECONDS_MAX * scale):
            return unit
    return None


def is_numeric_dtype(dtype: Any) -> bool:
    return bool(pd.api.types.is_numeric_dtype(dtype) and not pd.api.types.is_bool_dtype(dtype))


def detect_date_interpretation(series: pd.Series, col_name: str) -> str | None:
    """Determine whether a column should be tracked as a date or timestamp."""
    if pd.api.types.is_datetime64_any_dtype(series):
        return "datetime"

    name_hint = looks_like_date_column(col_name)
    sample = series.dropna().head(200)
    if sample.empty:
        return None

    if is_numeric_dtype(series.dtype):
        if not name_hint:
            return None
        unit = detect_epoch_unit(sample)
        if unit:
            return f"epoch_{unit}"
        # Handle YYYYMMDD integers (e.g., 20240115) when column name hints at a date.
        int_like = pd.to_numeric(sample, errors="coerce").dropna()
        if not int_like.empty and int_like.between(19900101, 20351231).mean() >= 0.8:
            return "yyyymmdd"
        return None

    if not (pd.api.types.is_object_dtype(series.dtype) or pd.api.types.is_string_dtype(series.dtype)):
        return None

    str_sample = sample.astype(str).str.strip()
    str_sample = str_sample[str_sample != ""]
    if str_sample.empty:
        return None

    # Require either a date-like column name or strict ISO/year-month-day pattern
    # so arbitrary text columns are not parsed unnecessarily.
    date_pattern = re.compile(r"^\d{4}[-/]\d{1,2}([-/]\d{1,2})?([T\s]\d{1,2}:\d{2}(:\d{2})?.*)?$")
    pattern_match_ratio = float(str_sample.str.match(date_pattern).mean())
    if not name_hint and pattern_match_ratio < 0.8:
        return None

    # Also allow numeric Unix timestamps stored as strings when hinted by column name.
    if name_hint and pattern_match_ratio < 0.5:
        numeric_strings = pd.to_numeric(str_sample, errors="coerce").dropna()
        if len(numeric_strings) / len(str_sample) >= 0.8:
            unit = detect_epoch_unit(numeric_strings)
            if unit:
                return f"epoch_{unit}"

    parsed = pd.to_datetime(str_sample, errors="coerce", format="mixed")
    if float(parsed.notna().mean()) >= 0.8:
        return "date_string"
    return None


def parse_datetime_series(series: pd.Series, interpretation: str) -> pd.Series:
    if interpretation == "datetime":
        return pd.to_datetime(series, errors="coerce")
    if interpretation.startswith("epoch_"):
        unit = interpretation.split("_", 1)[1]
        numeric = pd.to_numeric(series, errors="coerce")
        return pd.to_datetime(numeric, unit=unit, utc=True, errors="coerce")
    if interpretation == "yyyymmdd":
        return pd.to_datetime(series.astype("Int64").astype(str), format="%Y%m%d", errors="coerce")
    return pd.to_datetime(series.astype(str), errors="coerce", format="mixed")


def promote_dtype(current: str | None, incoming: str) -> str:
    """Merge column dtypes observed across multiple chunks honestly."""
    if current is None or current == incoming:
        return incoming

    int_types = {"int8", "int16", "int32", "int64", "uint8", "uint16", "uint32", "uint64", "Int64"}
    float_types = {"float16", "float32", "float64", "Float64"}

    if current in int_types and incoming in int_types:
        return "int64"
    if (current in int_types and incoming in float_types) or (
        current in float_types and incoming in int_types
    ):
        return "float64"
    if current in float_types and incoming in float_types:
        return "float64"
    if "datetime" in current and "datetime" in incoming:
        return "datetime64[ns]"
    return "object (mixed)"


def detect_google_trends_skiprows(path: Path, sep: str) -> int:
    """Detect optional Google Trends preamble lines (e.g., 'Category: ...' + blank line).

    Does not modify the file. Only skips preamble lines if the first line matches
    Google Trends' standard metadata header followed by a blank line.
    """
    opener = gzip.open if path.name.lower().endswith(".gz") else open
    try:
        with opener(path, "rt", encoding="utf-8-sig", errors="replace") as fh:
            lines = [fh.readline() for _ in range(5)]
    except OSError:
        return 0

    if len(lines) < 3:
        return 0

    first = lines[0].strip()
    second = lines[1].strip()
    third = lines[2].strip()
    if first.lower().startswith("category:") and second == "" and sep in third:
        return 2
    return 0


def open_text_stream(path: Path):
    if path.name.lower().endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8-sig", errors="replace")
    return open(path, "rt", encoding="utf-8-sig", errors="replace")


def normalize_chunk_for_hashing(chunk: pd.DataFrame) -> pd.DataFrame:
    """Align column order and normalize integer/whole-float dtypes across chunks.

    Prevents false non-matches when chunk 1 has int64 (no NaNs) and chunk 2 has
    float64 (NaNs present) or smaller integer widths.
    """
    ordered = chunk[sorted(chunk.columns, key=str)].copy()
    max_safe_int = 9_007_199_254_740_991  # 2**53 - 1 (exact in float64)

    for col in ordered.columns:
        series = ordered[col]
        if pd.api.types.is_integer_dtype(series) and str(series.dtype) not in ("int64", "Int64"):
            ordered[col] = series.astype("Int64")
        elif pd.api.types.is_float_dtype(series):
            non_null = series.dropna()
            if not non_null.empty:
                arr = non_null.to_numpy(dtype=np.float64)
                if np.all(np.isfinite(arr)) and np.all(np.abs(arr) <= max_safe_int) and np.all(arr == np.trunc(arr)):
                    ordered[col] = series.astype("Int64")
            else:
                ordered[col] = series.astype("Int64")
        elif pd.api.types.is_object_dtype(series):
            if series.map(lambda v: isinstance(v, (dict, list, set))).any():
                ordered[col] = series.map(
                    lambda v: json.dumps(v, sort_keys=True, ensure_ascii=False, default=str)
                    if isinstance(v, (dict, list, set))
                    else v
                )
    return ordered


def inspect_dataframe_chunks(
    inspection: FileInspection,
    chunk_iter: Iterator[pd.DataFrame],
    max_rows: int | None,
    max_dup_rows: int,
    show_progress: bool,
) -> FileInspection:
    """Compute inspection metrics over an iterator of DataFrame chunks."""
    total_rows = 0
    seen_columns: list[str] = []
    dtypes: dict[str, str] = {}
    missing: Counter[str] = Counter()
    num_stats: dict[str, OnlineNumericStats] = {}
    date_trackers: dict[str, DateTracker] = {}

    chunk_count = 0
    first_chunk_df: pd.DataFrame | None = None
    seen_hashes: set[int] | None = set()
    dup_count = 0
    dup_tracking_aborted = False
    schema_varied = False
    first_chunk_cols: tuple[str, ...] | None = None
    is_large_file = inspection.size_bytes >= 100 * 1024 * 1024

    for chunk in chunk_iter:
        if max_rows is not None and total_rows >= max_rows:
            inspection.sampled = True
            break

        if max_rows is not None and (total_rows + len(chunk)) > max_rows:
            chunk = chunk.iloc[: max_rows - total_rows]
            inspection.sampled = True

        chunk_count += 1
        total_rows += len(chunk)

        chunk_cols = tuple(sorted(str(c) for c in chunk.columns))
        if chunk_count == 1:
            first_chunk_df = chunk
            first_chunk_cols = chunk_cols
        elif chunk_cols != first_chunk_cols:
            schema_varied = True

        for col in chunk.columns:
            col_name = str(col)
            if col_name not in dtypes:
                seen_columns.append(col_name)
                dtypes[col_name] = str(chunk[col].dtype)
                num_stats[col_name] = OnlineNumericStats()
                date_trackers[col_name] = DateTracker()
            else:
                dtypes[col_name] = promote_dtype(dtypes[col_name], str(chunk[col].dtype))

            missing[col_name] += int(chunk[col].isna().sum())

            series = chunk[col]
            if is_numeric_dtype(series.dtype):
                arr = pd.to_numeric(series, errors="coerce").to_numpy(dtype=np.float64, na_value=np.nan)
                num_stats[col_name].update_array(arr)

            date_trackers[col_name].update(series, col_name)

        # Duplicate detection: exact in-memory for single chunk; 64-bit hash set for multi-chunk.
        if not dup_tracking_aborted and seen_hashes is not None:
            if total_rows > max_dup_rows:
                dup_tracking_aborted = True
                seen_hashes = None
            else:
                normalized_chunk = normalize_chunk_for_hashing(chunk)
                row_hashes = pd.util.hash_pandas_object(normalized_chunk, index=False).to_numpy()
                for h in row_hashes:
                    h_int = int(h)
                    if h_int in seen_hashes:
                        dup_count += 1
                    else:
                        seen_hashes.add(h_int)

        if show_progress and is_large_file and chunk_count % 5 == 0:
            print(f"    ... processed {total_rows:,} rows of {inspection.file_name}", flush=True)

    inspection.rows = total_rows
    inspection.columns = seen_columns
    inspection.dtypes = dtypes
    inspection.missing_values = {col: int(missing.get(col, 0)) for col in seen_columns}

    if total_rows == 0:
        inspection.duplicate_records = 0
        inspection.duplicate_method = "exact"
    elif chunk_count == 1 and first_chunk_df is not None and not dup_tracking_aborted:
        try:
            inspection.duplicate_records = int(first_chunk_df.duplicated().sum())
            inspection.duplicate_method = "exact"
        except TypeError:
            inspection.duplicate_records = dup_count
            inspection.duplicate_method = "hash-based (64-bit, nested values serialized)"
    elif dup_tracking_aborted:
        inspection.duplicate_records = None
        inspection.duplicate_method = f"skipped (exceeds --max-dup-rows={max_dup_rows:,})"
    else:
        inspection.duplicate_records = dup_count
        if schema_varied:
            inspection.duplicate_method = (
                "hash-based (64-bit, streamed; note: column schema varied across chunks)"
            )
        else:
            inspection.duplicate_method = "hash-based exact-match (64-bit, streamed)"

    for col in seen_columns:
        date_info = date_trackers[col].to_dict()
        if date_info is not None:
            inspection.date_ranges[col] = date_info

    for col in seen_columns:
        stats = num_stats[col]
        if stats.count > 0 and dtypes[col] != "object (mixed)":
            col_stats = stats.to_dict()
            # Provide exact quartiles when the entire file fit into a single chunk.
            if chunk_count == 1 and first_chunk_df is not None and col in first_chunk_df.columns:
                q_series = pd.to_numeric(first_chunk_df[col], errors="coerce").dropna()
                if not q_series.empty:
                    col_stats["25%"] = round(float(q_series.quantile(0.25)), 4)
                    col_stats["50%"] = round(float(q_series.quantile(0.50)), 4)
                    col_stats["75%"] = round(float(q_series.quantile(0.75)), 4)
            inspection.numeric_stats[col] = col_stats

    return inspection


def inspect_csv_like(
    path: Path,
    inspection: FileInspection,
    sep: str,
    chunk_size: int,
    max_rows: int | None,
    max_dup_rows: int,
    show_progress: bool,
) -> FileInspection:
    skiprows = detect_google_trends_skiprows(path, sep) if sep == "," else 0
    inspection.preamble_lines_skipped = skiprows

    def chunk_generator() -> Iterator[pd.DataFrame]:
        with pd.read_csv(
            path,
            sep=sep,
            chunksize=chunk_size,
            skiprows=skiprows,
            low_memory=False,
            on_bad_lines="warn",
        ) as reader:
            yield from reader

    try:
        return inspect_dataframe_chunks(
            inspection=inspection,
            chunk_iter=chunk_generator(),
            max_rows=max_rows,
            max_dup_rows=max_dup_rows,
            show_progress=show_progress,
        )
    except pd.errors.EmptyDataError:
        inspection.status = "empty"
        inspection.note = "File contains no parseable data or headers."
        inspection.rows = 0
        return inspection
    except (csv.Error, UnicodeDecodeError, OSError, ValueError) as exc:
        inspection.status = "error"
        inspection.note = f"Failed to inspect delimited file: {exc}"
        return inspection


def inspect_jsonl(
    path: Path,
    inspection: FileInspection,
    chunk_size: int,
    max_rows: int | None,
    max_dup_rows: int,
    show_progress: bool,
) -> FileInspection:
    malformed_lines = 0

    def chunk_generator() -> Iterator[pd.DataFrame]:
        nonlocal malformed_lines
        batch: list[dict[str, Any]] = []
        with open_text_stream(path) as fh:
            for line in fh:
                stripped = line.strip()
                if not stripped:
                    continue
                try:
                    record = json.loads(stripped)
                except json.JSONDecodeError:
                    malformed_lines += 1
                    continue
                if isinstance(record, dict):
                    batch.append(record)
                else:
                    batch.append({"_value": record})
                if len(batch) >= chunk_size:
                    yield pd.DataFrame(batch)
                    batch = []
        if batch:
            yield pd.DataFrame(batch)

    try:
        result = inspect_dataframe_chunks(
            inspection=inspection,
            chunk_iter=chunk_generator(),
            max_rows=max_rows,
            max_dup_rows=max_dup_rows,
            show_progress=show_progress,
        )
        if malformed_lines > 0:
            result.note = f"Skipped {malformed_lines:,} malformed JSON line(s)."
        return result
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        inspection.status = "error"
        inspection.note = f"Failed to inspect JSONL file: {exc}"
        return inspection


def inspect_json(
    path: Path,
    inspection: FileInspection,
    chunk_size: int,
    max_rows: int | None,
    max_dup_rows: int,
    show_progress: bool,
) -> FileInspection:
    # Guard against loading gigantic JSON array files entirely into RAM unintentionally.
    if inspection.size_bytes > 512 * 1024 * 1024:
        inspection.status = "skipped"
        inspection.note = (
            "Standard JSON file exceeds 512 MB. Convert to JSONL (.jsonl/.jsonl.gz) "
            "or inspect in chunks with a streaming JSON parser (e.g., ijson)."
        )
        return inspection

    try:
        with open_text_stream(path) as fh:
            payload = json.load(fh)
    except json.JSONDecodeError as exc:
        # Some files carry a .json extension but actually contain newline-delimited JSON.
        inspection.note = f"Standard JSON parse failed ({exc.msg}); retried as JSONL."
        return inspect_jsonl(path, inspection, chunk_size, max_rows, max_dup_rows, show_progress)
    except (OSError, UnicodeDecodeError) as exc:
        inspection.status = "error"
        inspection.note = f"Failed to read JSON file: {exc}"
        return inspection

    if isinstance(payload, list):
        df = pd.DataFrame(payload)
    elif isinstance(payload, dict):
        # Use list-of-dicts value if present under a single top-level key; else wrap record.
        if len(payload) == 1 and isinstance(next(iter(payload.values())), list):
            key, val = next(iter(payload.items()))
            df = pd.DataFrame(val)
            inspection.note = f"Expanded top-level JSON array key '{key}'."
        else:
            df = pd.DataFrame([payload])
    else:
        df = pd.DataFrame([{"_value": payload}])

    chunks = (df.iloc[i : i + chunk_size] for i in range(0, len(df), chunk_size))
    return inspect_dataframe_chunks(inspection, chunks, max_rows, max_dup_rows, show_progress)


def inspect_parquet(
    path: Path,
    inspection: FileInspection,
    max_rows: int | None,
    max_dup_rows: int,
    show_progress: bool,
) -> FileInspection:
    try:
        df = pd.read_parquet(path)
    except ImportError:
        inspection.status = "skipped"
        inspection.note = "Optional Parquet engine missing. Install 'pyarrow' to inspect .parquet files."
        return inspection
    except (OSError, ValueError) as exc:
        inspection.status = "error"
        inspection.note = f"Failed to inspect Parquet file: {exc}"
        return inspection

    return inspect_dataframe_chunks(inspection, iter([df]), max_rows, max_dup_rows, show_progress)


def inspect_excel(
    path: Path,
    inspection: FileInspection,
    max_rows: int | None,
    max_dup_rows: int,
    show_progress: bool,
) -> FileInspection:
    try:
        excel_file = pd.ExcelFile(path)
        sheet_names = excel_file.sheet_names
        df = excel_file.parse(sheet_names[0])
    except ImportError:
        inspection.status = "skipped"
        inspection.note = "Optional Excel engine missing. Install 'openpyxl' to inspect .xlsx files."
        return inspection
    except (OSError, ValueError) as exc:
        inspection.status = "error"
        inspection.note = f"Failed to inspect Excel file: {exc}"
        return inspection

    if len(sheet_names) > 1:
        inspection.note = f"Inspected first sheet '{sheet_names[0]}' of {len(sheet_names)} sheets: {sheet_names}."
    return inspect_dataframe_chunks(inspection, iter([df]), max_rows, max_dup_rows, show_progress)


def inspect_file(
    path: Path,
    raw_dir: Path,
    chunk_size: int,
    max_rows: int | None,
    max_dup_rows: int,
    show_progress: bool,
) -> FileInspection:
    rel_path = path.relative_to(raw_dir)
    source_group = rel_path.parts[0] if len(rel_path.parts) > 1 else "(root)"
    size_bytes = path.stat().st_size
    file_format = detect_format(path) or path.suffix.lstrip(".").upper() or "UNKNOWN"

    inspection = FileInspection(
        source_group=source_group,
        file_name=path.name,
        relative_path=str(rel_path.as_posix()),
        file_format=file_format,
        size_bytes=size_bytes,
        size_human=format_bytes(size_bytes),
    )

    if size_bytes == 0:
        inspection.status = "empty"
        inspection.note = "File is 0 bytes."
        inspection.rows = 0
        return inspection

    lower = path.name.lower()
    if lower.endswith((".csv", ".csv.gz")):
        return inspect_csv_like(path, inspection, ",", chunk_size, max_rows, max_dup_rows, show_progress)
    if lower.endswith((".tsv", ".tsv.gz")):
        return inspect_csv_like(path, inspection, "\t", chunk_size, max_rows, max_dup_rows, show_progress)
    if lower.endswith((".jsonl", ".jsonl.gz", ".ndjson", ".ndjson.gz")):
        return inspect_jsonl(path, inspection, chunk_size, max_rows, max_dup_rows, show_progress)
    if lower.endswith((".json", ".json.gz")):
        return inspect_json(path, inspection, chunk_size, max_rows, max_dup_rows, show_progress)
    if lower.endswith(".parquet"):
        return inspect_parquet(path, inspection, max_rows, max_dup_rows, show_progress)
    if lower.endswith((".xlsx", ".xls")):
        return inspect_excel(path, inspection, max_rows, max_dup_rows, show_progress)

    inspection.status = "skipped"
    inspection.note = "Unsupported file format."
    return inspection


def discover_files(raw_dir: Path) -> tuple[list[Path], list[Path]]:
    """Return (supported_files, unsupported_files) inside raw_dir."""
    supported: list[Path] = []
    unsupported: list[Path] = []
    if not raw_dir.exists():
        return supported, unsupported

    for item in sorted(raw_dir.rglob("*")):
        if not item.is_file():
            continue
        if item.name in IGNORED_FILENAMES or item.name.startswith("."):
            continue
        if detect_format(item) is not None:
            supported.append(item)
        else:
            unsupported.append(item)
    return supported, unsupported


def render_markdown_report(
    results: list[FileInspection],
    unsupported: list[Path],
    raw_dir: Path,
) -> str:
    lines: list[str] = [
        "# TRENDORA — Raw Dataset Inspection Report",
        "",
        f"- **Scanned directory:** `{raw_dir.as_posix()}`",
        f"- **Supported files inspected:** {len(results)}",
        f"- **Unsupported files ignored:** {len(unsupported)}",
        "",
    ]

    if not results:
        lines.append("No dataset files were found. Place raw files under `datasets/raw/` and re-run.")
        return "\n".join(lines) + "\n"

    lines.append("## Summary")
    lines.append("")
    lines.append("| Source | File | Format | Size | Rows | Columns | Duplicates | Status |")
    lines.append("| :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- |")
    for item in results:
        row_str = f"{item.rows:,}" + (" (sampled)" if item.sampled else "") if item.rows is not None else "N/A"
        col_str = str(len(item.columns)) if item.columns else "N/A"
        dup_str = f"{item.duplicate_records:,}" if item.duplicate_records is not None else "N/A"
        lines.append(
            f"| `{item.source_group}` | `{item.file_name}` | {item.file_format} | {item.size_human} "
            f"| {row_str} | {col_str} | {dup_str} | {item.status} |"
        )
    lines.append("")

    for item in results:
        lines.append(f"## `{item.relative_path}`")
        lines.append("")
        lines.append(f"- **Source group:** `{item.source_group}`")
        lines.append(f"- **Format:** {item.file_format}")
        lines.append(f"- **Size:** {item.size_human} ({item.size_bytes:,} bytes)")
        if item.rows is not None:
            suffix = " *(sampled)*" if item.sampled else ""
            lines.append(f"- **Rows:** {item.rows:,}{suffix}")
        lines.append(f"- **Columns:** {len(item.columns)}")
        if item.preamble_lines_skipped:
            lines.append(f"- **Preamble lines skipped:** {item.preamble_lines_skipped} (read-only detection)")
        if item.duplicate_records is not None:
            lines.append(f"- **Duplicate records:** {item.duplicate_records:,} ({item.duplicate_method})")
        elif item.duplicate_method:
            lines.append(f"- **Duplicate records:** {item.duplicate_method}")
        if item.note:
            lines.append(f"- **Note:** {item.note}")
        lines.append("")

        if item.columns:
            lines.append("### Columns, Data Types & Missing Values")
            lines.append("")
            lines.append("| Column | Data Type | Missing Values | Missing % |")
            lines.append("| :--- | :--- | ---: | ---: |")
            for col in item.columns:
                miss = item.missing_values.get(col, 0)
                pct = f"{(miss / item.rows) * 100:.2f}%" if item.rows else "0.00%"
                lines.append(f"| `{col}` | `{item.dtypes[col]}` | {miss:,} | {pct} |")
            lines.append("")

        if item.date_ranges:
            lines.append("### Date / Timestamp Ranges")
            lines.append("")
            lines.append("| Column | Interpretation | Min | Max | Valid | Invalid |")
            lines.append("| :--- | :--- | :--- | :--- | ---: | ---: |")
            for col, info in item.date_ranges.items():
                lines.append(
                    f"| `{col}` | `{info['interpretation']}` | `{info['min']}` | `{info['max']}` "
                    f"| {info['valid_count']:,} | {info['invalid_count']:,} |"
                )
            lines.append("")

        if item.numeric_stats:
            lines.append("### Basic Descriptive Statistics (Numeric Columns)")
            lines.append("")
            has_quartiles = any("50%" in stats for stats in item.numeric_stats.values())
            if has_quartiles:
                lines.append("| Column | Count | Mean | Std | Min | 25% | 50% | 75% | Max |")
                lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
                for col, stats in item.numeric_stats.items():
                    lines.append(
                        f"| `{col}` | {stats['count']:,} | {stats['mean']} | {stats['std']} "
                        f"| {stats['min']} | {stats.get('25%', '—')} | {stats.get('50%', '—')} "
                        f"| {stats.get('75%', '—')} | {stats['max']} |"
                    )
            else:
                lines.append("| Column | Count | Mean | Std | Min | Max |")
                lines.append("| :--- | ---: | ---: | ---: | ---: | ---: |")
                for col, stats in item.numeric_stats.items():
                    lines.append(
                        f"| `{col}` | {stats['count']:,} | {stats['mean']} | {stats['std']} "
                        f"| {stats['min']} | {stats['max']} |"
                    )
                lines.append("")
                lines.append(
                    "_Note: Quartiles are computed only for single-chunk files to avoid unbounded memory use._"
                )
            lines.append("")

    if unsupported:
        lines.append("## Unsupported Files Found (Not Inspected)")
        lines.append("")
        for path in unsupported:
            lines.append(f"- `{path.relative_to(raw_dir).as_posix()}`")
        lines.append("")

    return "\n".join(lines) + "\n"


def print_console_report(
    results: list[FileInspection],
    unsupported: list[Path],
    raw_dir: Path,
) -> None:
    separator = "=" * 78
    print(separator)
    print("TRENDORA — RAW DATASET INSPECTION")
    print(separator)
    print(f"Directory scanned : {raw_dir.resolve()}")
    print(f"Files inspected   : {len(results)}")
    print(f"Unsupported files : {len(unsupported)}")
    print()

    for item in results:
        print("-" * 78)
        print(f"File              : {item.relative_path}")
        print(f"Source group      : {item.source_group}")
        print(f"Format            : {item.file_format}")
        print(f"Size              : {item.size_human} ({item.size_bytes:,} bytes)")
        print(f"Status            : {item.status}")
        if item.preamble_lines_skipped:
            print(f"Preamble skipped  : {item.preamble_lines_skipped} line(s) (read-only)")
        if item.note:
            print(f"Note              : {item.note}")

        if item.rows is not None:
            sampled_tag = " [SAMPLED]" if item.sampled else ""
            print(f"Rows x Columns    : {item.rows:,} x {len(item.columns)}{sampled_tag}")

        if item.duplicate_records is not None:
            print(f"Duplicate records : {item.duplicate_records:,} ({item.duplicate_method})")
        elif item.duplicate_method:
            print(f"Duplicate records : {item.duplicate_method}")

        if item.columns:
            print("\nColumns, dtypes & missing values:")
            col_width = max(len("Column"), max(len(c) for c in item.columns))
            col_width = min(col_width, 40)
            print(f"  {'Column':<{col_width}}  {'Dtype':<18}  {'Missing':>12}  {'Missing %':>9}")
            for col in item.columns:
                miss = item.missing_values.get(col, 0)
                pct = (miss / item.rows) * 100 if item.rows else 0.0
                display_col = col if len(col) <= col_width else col[: col_width - 3] + "..."
                print(f"  {display_col:<{col_width}}  {item.dtypes[col]:<18}  {miss:>12,}  {pct:>8.2f}%")

        if item.date_ranges:
            print("\nDate / timestamp ranges:")
            for col, info in item.date_ranges.items():
                print(
                    f"  - {col} ({info['interpretation']}): {info['min']} -> {info['max']} "
                    f"(valid={info['valid_count']:,}, invalid={info['invalid_count']:,})"
                )

        if item.numeric_stats:
            print("\nBasic descriptive statistics (numeric columns):")
            for col, stats in item.numeric_stats.items():
                if "50%" in stats:
                    print(
                        f"  - {col}: count={stats['count']:,}, mean={stats['mean']}, std={stats['std']}, "
                        f"min={stats['min']}, 25%={stats['25%']}, 50%={stats['50%']}, "
                        f"75%={stats['75%']}, max={stats['max']}"
                    )
                else:
                    print(
                        f"  - {col}: count={stats['count']:,}, mean={stats['mean']}, std={stats['std']}, "
                        f"min={stats['min']}, max={stats['max']}"
                    )
        print()

    if unsupported:
        print("-" * 78)
        print("Unsupported files found (not inspected):")
        for path in unsupported:
            print(f"  - {path.relative_to(raw_dir).as_posix()}")
        print()

    print(separator)
    print("Note: Inspection is strictly read-only. Raw datasets were not modified.")
    print(separator)


def print_no_datasets_message(raw_dir: Path) -> None:
    separator = "=" * 78
    print(separator)
    print("TRENDORA — NO DATASETS FOUND")
    print(separator)
    print(f"No supported dataset files were found in: {raw_dir.resolve()}")
    print("No sample or fake data has been generated.")
    print()
    print("Expected dataset directories:")
    for source in EXPECTED_SOURCES:
        source_dir = raw_dir / source
        exists_label = "ready" if source_dir.exists() else "missing"
        print(f"  - {source_dir.as_posix()}/ ({exists_label})")
    print()
    print("Supported formats:")
    print("  .csv, .csv.gz, .tsv, .tsv.gz, .jsonl, .jsonl.gz, .json, .json.gz, .parquet, .xlsx, .xls")
    print()
    print("See README.md for download links and exact dataset placement instructions.")
    print(separator)


def save_report(
    output_path: Path,
    results: list[FileInspection],
    unsupported: list[Path],
    raw_dir: Path,
) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if output_path.suffix.lower() == ".json":
        payload = {
            "scanned_directory": raw_dir.as_posix(),
            "supported_files_count": len(results),
            "unsupported_files": [p.relative_to(raw_dir).as_posix() for p in unsupported],
            "files": [
                {
                    "source_group": r.source_group,
                    "file_name": r.file_name,
                    "relative_path": r.relative_path,
                    "file_format": r.file_format,
                    "size_bytes": r.size_bytes,
                    "size_human": r.size_human,
                    "status": r.status,
                    "note": r.note,
                    "preamble_lines_skipped": r.preamble_lines_skipped,
                    "rows": r.rows,
                    "sampled": r.sampled,
                    "columns": r.columns,
                    "dtypes": r.dtypes,
                    "missing_values": r.missing_values,
                    "duplicate_records": r.duplicate_records,
                    "duplicate_method": r.duplicate_method,
                    "date_ranges": r.date_ranges,
                    "numeric_stats": r.numeric_stats,
                }
                for r in results
            ],
        }
        output_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    else:
        markdown = render_markdown_report(results, unsupported, raw_dir)
        output_path.write_text(markdown, encoding="utf-8")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Read-only inspection of downloaded raw datasets for TRENDORA."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_RAW_DIR,
        help="Path to raw datasets directory (default: datasets/raw).",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=100_000,
        help="Number of rows per chunk when streaming CSV/TSV/JSONL files (default: 100000).",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=None,
        help="Optional cap on rows inspected per file (for quick previews of huge datasets).",
    )
    parser.add_argument(
        "--max-dup-rows",
        type=int,
        default=5_000_000,
        help="Maximum rows per file for hash-based duplicate tracking (default: 5000000).",
    )
    parser.add_argument(
        "--save-report",
        type=Path,
        default=None,
        help="Optional path to save the report (.md or .json), e.g., reports/dataset_inspection.md.",
    )
    parser.add_argument(
        "--quiet-progress",
        action="store_true",
        help="Disable chunk progress messages for large files.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.chunk_size <= 0:
        print("Error: --chunk-size must be a positive integer.", file=sys.stderr)
        return 2
    if args.max_rows is not None and args.max_rows <= 0:
        print("Error: --max-rows must be a positive integer.", file=sys.stderr)
        return 2

    raw_dir: Path = args.data_dir
    if not raw_dir.exists():
        print(f"Error: Directory not found: {raw_dir.resolve()}", file=sys.stderr)
        print_no_datasets_message(raw_dir)
        return 0

    supported, unsupported = discover_files(raw_dir)
    if not supported:
        print_no_datasets_message(raw_dir)
        if unsupported:
            print("Unsupported files found in datasets/raw/:")
            for path in unsupported:
                print(f"  - {path.relative_to(raw_dir).as_posix()}")
        return 0

    results: list[FileInspection] = []
    for path in supported:
        print(f"Inspecting: {path.relative_to(raw_dir).as_posix()} ...", flush=True)
        results.append(
            inspect_file(
                path=path,
                raw_dir=raw_dir,
                chunk_size=args.chunk_size,
                max_rows=args.max_rows,
                max_dup_rows=args.max_dup_rows,
                show_progress=not args.quiet_progress,
            )
        )

    print()
    print_console_report(results, unsupported, raw_dir)

    if args.save_report is not None:
        save_report(args.save_report, results, unsupported, raw_dir)
        print(f"Report saved to: {args.save_report.resolve()}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
