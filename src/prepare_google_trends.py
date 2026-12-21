"""Standardize the five raw Google Trends CSV files into Power BI–ready Parquet tables.

Read-only with respect to ``datasets/raw/google_trends/``.
Outputs:
- ``datasets/processed/google_trends/google_trends_monthly.parquet`` (fact table)
- ``datasets/processed/google_trends/google_trends_keywords.parquet`` (keyword dimension/metadata)
- ``datasets/processed/google_trends/samples/google_trends_monthly_sample.csv`` (sample preview)

Analytical guardrails:
1. Each Google Trends CSV was downloaded separately and normalized independently
   on a 0–100 scale relative to its own peak. Raw ``interest_index`` magnitudes
   must NOT be compared across keywords as absolute popularity.
2. Original ``interest_index`` values are preserved unmodified. Because Google
   Trends rescales each export over the entire selected period, an incomplete
   latest month's peak (e.g., partial December 2026 for Running Shoes and Sports
   Shoes) may influence the retrospective normalization of earlier observations.
3. Full-month ``mom_pct_change`` and ``yoy_pct_change`` are set to NaN for
   incomplete months so partial observations are never compared against full months.
4. Retrospective summary fields (``series_min``, ``series_max``, ``peak_date``,
   ``peak_interest_index``, ``peak_is_partial_month``) live strictly in the
   keyword dimension table and must NOT be used as historical model features.
"""

from __future__ import annotations

import re
import warnings
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

try:
    from src import config
except ImportError:  # pragma: no cover - supports direct `python src/prepare_google_trends.py`
    import config  # type: ignore


MONTHLY_PARQUET_SCHEMA = pa.schema(
    [
        ("date", pa.date32()),
        ("year_month", pa.string()),
        ("year", pa.int16()),
        ("month", pa.int8()),
        ("keyword", pa.string()),
        ("keyword_slug", pa.string()),
        ("interest_index", pa.int16()),
        ("is_partial_month", pa.bool_()),
        ("is_independently_normalized", pa.bool_()),
        ("mom_pct_change", pa.float64()),
        ("yoy_pct_change", pa.float64()),
        ("source_file", pa.string()),
    ]
)

KEYWORDS_PARQUET_SCHEMA = pa.schema(
    [
        ("keyword", pa.string()),
        ("keyword_slug", pa.string()),
        ("source_file", pa.string()),
        ("is_independently_normalized", pa.bool_()),
        ("export_date", pa.date32()),
        ("first_date", pa.date32()),
        ("last_date", pa.date32()),
        ("total_months", pa.int16()),
        ("complete_months", pa.int16()),
        ("series_min", pa.int16()),
        ("series_max", pa.int16()),
        ("peak_date", pa.date32()),
        ("peak_interest_index", pa.int16()),
        ("peak_is_partial_month", pa.bool_()),
        ("normalization_warning", pa.string()),
    ]
)


def slugify_keyword(keyword: str) -> str:
    """Convert a keyword label such as ``'Nike Shoes'`` to ``'nike_shoes'``."""
    return re.sub(r"[^a-z0-9]+", "_", keyword.strip().lower()).strip("_")


def safe_pct_change(series: pd.Series, periods: int) -> pd.Series:
    """Compute percentage change with zero-denominator protection (returns NaN, never inf)."""
    curr = series.astype("float64")
    prev = curr.shift(periods=periods)
    valid = prev.notna() & (prev != 0.0) & curr.notna()
    result = pd.Series(np.nan, index=series.index, dtype="float64")
    result.loc[valid] = np.round((curr.loc[valid] - prev.loc[valid]) / prev.loc[valid] * 100.0, 2)
    return result


def load_google_trends_file(path: Path) -> pd.DataFrame:
    """Load a single two-column Google Trends CSV without altering the raw file."""
    df = pd.read_csv(path, encoding="utf-8-sig")
    if df.shape[1] != 2:
        raise ValueError(
            f"Expected exactly 2 columns in {path.name}, found {df.shape[1]}: {list(df.columns)}"
        )

    time_col, keyword_col = str(df.columns[0]).strip(), str(df.columns[1]).strip()
    if time_col.lower() != "time":
        raise ValueError(f"Expected first column 'Time' in {path.name}, found {time_col!r}")
    if not keyword_col:
        raise ValueError(f"Empty keyword column header in {path.name}")

    parsed_dates = pd.to_datetime(df.iloc[:, 0], format="%Y-%m-%d", errors="raise")
    numeric_values = pd.to_numeric(df.iloc[:, 1], errors="raise")

    if numeric_values.isna().any():
        raise ValueError(f"Missing numeric values detected in {path.name}")

    if ((numeric_values < 0) | (numeric_values > 100)).any():
        raise ValueError(f"Google Trends values outside [0, 100] in {path.name}")

    if int(numeric_values.max()) != 100:
        warnings.warn(
            f"Keyword {keyword_col!r} in {path.name} has max={int(numeric_values.max())} != 100; "
            "verify whether it was exported independently.",
            UserWarning,
            stacklevel=2,
        )

    keyword_series = pd.DataFrame(
        {
            "date": parsed_dates,
            "keyword": keyword_col,
            "keyword_slug": slugify_keyword(keyword_col),
            "interest_index": numeric_values.astype("int16"),
            "source_file": path.name,
        }
    )
    keyword_series = keyword_series.sort_values("date", kind="mergesort").reset_index(drop=True)

    if keyword_series["date"].duplicated().any():
        dups = keyword_series.loc[keyword_series["date"].duplicated(), "date"].tolist()
        raise ValueError(f"Duplicate dates in {path.name}: {dups}")

    return keyword_series


def validate_monthly_alignment(df: pd.DataFrame) -> None:
    """Ensure every keyword shares the exact same contiguous monthly date sequence."""
    grouped = df.groupby("keyword", sort=True)["date"].apply(lambda s: list(s.sort_values()))
    if grouped.empty:
        raise ValueError("No Google Trends records loaded.")

    ref_keyword = grouped.index[0]
    ref_dates = grouped.iloc[0]

    for kw, dates in grouped.items():
        if dates != ref_dates:
            missing = sorted(set(ref_dates) - set(dates))
            extra = sorted(set(dates) - set(ref_dates))
            raise ValueError(
                f"Date mismatch for keyword {kw!r} vs {ref_keyword!r}: "
                f"missing={missing}, extra={extra}"
            )

    expected = pd.date_range(start=ref_dates[0], end=ref_dates[-1], freq="MS")
    if list(expected) != ref_dates:
        missing = sorted(set(expected) - set(ref_dates))
        extra = sorted(set(ref_dates) - set(expected))
        raise ValueError(
            f"Monthly series is not contiguous: missing={missing}, extra={extra}"
        )


def compute_keyword_pct_changes(df: pd.DataFrame) -> pd.DataFrame:
    """Compute MoM and YoY % changes strictly within each keyword, excluding partial months."""
    out = df.sort_values(["keyword_slug", "date"], kind="mergesort").reset_index(drop=True).copy()
    mom_parts: list[pd.Series] = []
    yoy_parts: list[pd.Series] = []

    for _, grp in out.groupby("keyword_slug", sort=False):
        mom = safe_pct_change(grp["interest_index"], periods=1)
        yoy = safe_pct_change(grp["interest_index"], periods=12)

        # Do not compare incomplete months against complete months.
        # Note: if an earlier row were ever partial, also mask lags referencing it.
        is_partial = grp["is_partial_month"].astype(bool)
        mom_ref_partial = is_partial.shift(1, fill_value=False)
        yoy_ref_partial = is_partial.shift(12, fill_value=False)

        mom = mom.mask(is_partial | mom_ref_partial, np.nan)
        yoy = yoy.mask(is_partial | yoy_ref_partial, np.nan)

        mom_parts.append(mom)
        yoy_parts.append(yoy)

    out["mom_pct_change"] = pd.concat(mom_parts).reindex(out.index).astype("float64")
    out["yoy_pct_change"] = pd.concat(yoy_parts).reindex(out.index).astype("float64")
    return out


def build_google_trends_tables(
    raw_dir: Path = config.RAW_GOOGLE_TRENDS_DIR,
    reference_date: date | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Build the monthly fact table and the separate keyword metadata/dimension table."""
    ref_date = reference_date if reference_date is not None else config.default_reference_date()
    csv_files = sorted(
        p for p in Path(raw_dir).iterdir() if p.is_file() and p.suffix.lower() == ".csv"
    )
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {raw_dir}")

    frames = [load_google_trends_file(p) for p in csv_files]
    combined = pd.concat(frames, ignore_index=True)

    # Check uniqueness of keywords across files
    kw_to_files = combined.groupby("keyword")["source_file"].nunique()
    dup_kws = kw_to_files[kw_to_files > 1].index.tolist()
    if dup_kws:
        raise ValueError(f"Duplicate keyword(s) found across multiple files: {dup_kws}")

    validate_monthly_alignment(combined)

    combined = combined.sort_values(["keyword_slug", "date"], kind="mergesort").reset_index(
        drop=True
    )
    combined["year_month"] = combined["date"].dt.strftime("%Y-%m")
    combined["year"] = combined["date"].dt.year.astype("int16")
    combined["month"] = combined["date"].dt.month.astype("int8")

    # Flag the in-progress/future month relative to the pinned export date
    combined["is_partial_month"] = (
        (combined["year"] > ref_date.year)
        | ((combined["year"] == ref_date.year) & (combined["month"] >= ref_date.month))
    ).astype("bool")

    # Explicit guardrail: each raw CSV is independently normalized to its own peak
    combined["is_independently_normalized"] = True

    combined = compute_keyword_pct_changes(combined)

    # Build separate keyword dimension/metadata table (keeps retrospective stats off fact table)
    keyword_rows: list[dict[str, object]] = []
    for kw_slug, grp in combined.groupby("keyword_slug", sort=True):
        grp_sorted = grp.sort_values("date", kind="mergesort")
        max_val = int(grp_sorted["interest_index"].max())
        min_val = int(grp_sorted["interest_index"].min())
        peak_row = grp_sorted.loc[grp_sorted["interest_index"] == max_val].iloc[0]
        peak_is_partial = bool(peak_row["is_partial_month"])

        warning_text = (
            "Independently normalized (0-100); do not compare raw interest_index "
            "magnitudes across keywords. Retrospective statistics must not be used "
            "as historical model features."
        )
        if peak_is_partial:
            warning_text += (
                f" Peak (100) falls in partial month {peak_row['date'].strftime('%Y-%m')}, "
                "which may influence retrospective normalization of earlier observations."
            )

        keyword_rows.append(
            {
                "keyword": str(peak_row["keyword"]),
                "keyword_slug": str(kw_slug),
                "source_file": str(peak_row["source_file"]),
                "is_independently_normalized": True,
                "export_date": ref_date,
                "first_date": grp_sorted["date"].min().date(),
                "last_date": grp_sorted["date"].max().date(),
                "total_months": int(len(grp_sorted)),
                "complete_months": int((~grp_sorted["is_partial_month"]).sum()),
                "series_min": min_val,
                "series_max": max_val,
                "peak_date": peak_row["date"].date(),
                "peak_interest_index": max_val,
                "peak_is_partial_month": peak_is_partial,
                "normalization_warning": warning_text,
            }
        )

    keywords_df = pd.DataFrame(keyword_rows)
    keywords_df = keywords_df.sort_values("keyword_slug", kind="mergesort").reset_index(drop=True)

    fact_columns = [
        "date",
        "year_month",
        "year",
        "month",
        "keyword",
        "keyword_slug",
        "interest_index",
        "is_partial_month",
        "is_independently_normalized",
        "mom_pct_change",
        "yoy_pct_change",
        "source_file",
    ]
    fact_df = (
        combined[fact_columns]
        .sort_values(["date", "keyword_slug"], kind="mergesort")
        .reset_index(drop=True)
    )
    return fact_df, keywords_df


def _write_typed_parquet(df: pd.DataFrame, schema: pa.Schema, path: Path) -> None:
    """Write a DataFrame to Parquet enforcing exact Arrow schema (date32 & UTF-8 string)."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)

    arrays: list[pa.Array] = []
    for field in schema:
        col = df[field.name]
        if pa.types.is_date32(field.type):
            if pd.api.types.is_datetime64_any_dtype(col):
                values = col.dt.date.tolist()
            else:
                values = col.tolist()
            arrays.append(pa.array(values, type=pa.date32()))
        elif pa.types.is_string(field.type):
            arrays.append(pa.array(col.astype("object").tolist(), type=pa.string()))
        else:
            arrays.append(pa.array(col.tolist(), type=field.type, from_pandas=True))

    table = pa.Table.from_arrays(arrays, schema=schema)
    pq.write_table(table, path, compression=config.PARQUET_COMPRESSION)


def write_google_trends_outputs(
    fact_df: pd.DataFrame,
    keywords_df: pd.DataFrame,
    output_parquet: Path = config.GOOGLE_TRENDS_OUTPUT_PARQUET,
    keywords_parquet: Path = config.GOOGLE_TRENDS_KEYWORDS_PARQUET,
    sample_csv: Path = config.GOOGLE_TRENDS_SAMPLE_CSV,
    sample_months: int = 3,
) -> tuple[Path, Path, Path]:
    """Write monthly fact Parquet, keyword metadata Parquet, and sample CSV."""
    output_parquet = Path(output_parquet)
    keywords_parquet = Path(keywords_parquet)
    sample_csv = Path(sample_csv)

    _write_typed_parquet(fact_df, MONTHLY_PARQUET_SCHEMA, output_parquet)
    _write_typed_parquet(keywords_df, KEYWORDS_PARQUET_SCHEMA, keywords_parquet)

    sample_csv.parent.mkdir(parents=True, exist_ok=True)
    sample_dates = sorted(fact_df["date"].unique())[:sample_months]
    sample_df = fact_df[fact_df["date"].isin(sample_dates)].copy()
    sample_df.to_csv(sample_csv, index=False, encoding="utf-8")

    return output_parquet, keywords_parquet, sample_csv


def verify_outputs(
    output_parquet: Path,
    keywords_parquet: Path,
    sample_csv: Path,
) -> tuple[pa.Table, pa.Table, pd.DataFrame]:
    """Read back all outputs as Arrow tables / DataFrame to verify round-trip integrity."""
    fact_table = pq.read_table(output_parquet)
    kw_table = pq.read_table(keywords_parquet)
    sm_df = pd.read_csv(sample_csv, parse_dates=["date"], encoding="utf-8")
    return fact_table, kw_table, sm_df


def main() -> None:
    tmp_dir = config.configure_session_temp_dir()
    print(f"Session temp directory verified writable: {tmp_dir}")
    print(f"Using pinned Google Trends export date: {config.GOOGLE_TRENDS_EXPORT_DATE.isoformat()}")

    fact_df, keywords_df = build_google_trends_tables()
    output_parquet, keywords_parquet, sample_csv = write_google_trends_outputs(
        fact_df, keywords_df
    )
    fact_table, kw_table, sm_df = verify_outputs(output_parquet, keywords_parquet, sample_csv)

    fact_pd = fact_table.to_pandas()
    print(f"Fact Parquet written & verified: {output_parquet} ({output_parquet.stat().st_size} bytes)")
    print(
        f"Keywords Parquet written & verified: {keywords_parquet} "
        f"({keywords_parquet.stat().st_size} bytes)"
    )
    print(f"Sample CSV written & verified: {sample_csv} ({sample_csv.stat().st_size} bytes)")
    print(
        f"Fact rows: {fact_table.num_rows} | Keywords: {kw_table.num_rows} | "
        f"Dates: {fact_pd['date'].min()} to {fact_pd['date'].max()} | "
        f"Sample rows: {len(sm_df)} | Partial rows: {int(fact_pd['is_partial_month'].sum())}"
    )


if __name__ == "__main__":
    main()
