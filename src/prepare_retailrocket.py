"""TRENDORA — RetailRocket Processing Pipeline (Phase 1).

Read-only with respect to ``datasets/raw/retailrocket/``.
Writes Snappy-compressed Parquet tables with explicit PyArrow schemas to
``datasets/processed/retailrocket/``.

Tables produced:
1. ``fact_events.parquet``              — Deduplicated event log (grain: event_id)
2. ``item_category_snapshots.parquet``  — Historical categoryid snapshots (itemid, snapshot_timestamp_ms)
3. ``item_available_snapshots.parquet`` — Historical available snapshots (itemid, snapshot_timestamp_ms)
4. ``dim_category.parquet``             — Flattened numeric category hierarchy + reserved Unknown (-1)
5. ``dim_item.parquet``                 — Descriptive item catalog (latest snapshot metadata ONLY)
6. ``fact_event_state_history.parquet`` — Strict backward as-of state at event time (grain: event_id)
7. ``fact_daily_funnel.parquet``        — Daily event counts (grain: event_date, event_type)
8. ``fact_daily_sequential.parquet``    — Daily aggregate ratios vs. sequential metrics (grain: event_date)
9. ``fact_item_funnel.parquet``         — Item-level counts, repeat views, aggregate ratios & sequential metrics

Guardrails:
- Raw CSVs are never modified.
- ``item_properties_part{1,2}.csv`` are streamed with ``csv.reader``; only
  ``categoryid`` and ``available`` rows are retained in memory (2.29M vs. 20.28M).
- Backward as-of enrichment uses ``snapshot_timestamp_ms <= event_timestamp_ms``,
  never peeks at future snapshots, and never silently forward-fills past the
  last snapshot timestamp (explicit ``after_last_snapshot`` status).
- RetailRocket covers May–Sep 2015 only; never combine with Google Trends (2021–2026).
- Aggregate ratios are never labeled as conversion probabilities; revenue, GMV,
  prices, and brand names are never inferred.
"""

from __future__ import annotations

import csv
import json
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

try:
    from src import config
except ImportError:  # pragma: no cover - supports direct script execution
    import config  # type: ignore

MS_PER_DAY = 86_400_000
VALID_EVENTS = ("view", "addtocart", "transaction")
EVENT_SORT_ORDER = {"view": 0, "addtocart": 1, "transaction": 2}
REQUIRED_EVENT_COLS = ("timestamp", "visitorid", "event", "itemid", "transactionid")
REQUIRED_PROP_COLS = ("timestamp", "itemid", "property", "value")
REQUIRED_CAT_COLS = ("categoryid", "parentid")

STATUS_KNOWN = "known_at_event_time"
STATUS_BEFORE_FIRST = "unknown_before_first_snapshot"
STATUS_AFTER_LAST = "after_last_snapshot"
STATUS_UNAVAILABLE = "unavailable_item_metadata"

# ---------------------------------------------------------------------------
# Explicit PyArrow Schemas (Power BI friendly: date32, UTF-8 string, UTC ms)
# ---------------------------------------------------------------------------
FACT_EVENTS_SCHEMA = pa.schema(
    [
        ("event_id", pa.int32()),
        ("timestamp_ms", pa.int64()),
        ("event_ts_utc", pa.timestamp("ms", tz="UTC")),
        ("event_date", pa.date32()),
        ("visitorid", pa.int64()),
        ("itemid", pa.int64()),
        ("event", pa.string()),
        ("transactionid", pa.int64()),
    ]
)

CAT_SNAPSHOTS_SCHEMA = pa.schema(
    [
        ("itemid", pa.int64()),
        ("snapshot_timestamp_ms", pa.int64()),
        ("snapshot_ts_utc", pa.timestamp("ms", tz="UTC")),
        ("snapshot_date", pa.date32()),
        ("categoryid", pa.int32()),
    ]
)

AVAIL_SNAPSHOTS_SCHEMA = pa.schema(
    [
        ("itemid", pa.int64()),
        ("snapshot_timestamp_ms", pa.int64()),
        ("snapshot_ts_utc", pa.timestamp("ms", tz="UTC")),
        ("snapshot_date", pa.date32()),
        ("available", pa.int8()),
    ]
)

DIM_CATEGORY_SCHEMA = pa.schema(
    [
        ("categoryid", pa.int32()),
        ("parentid", pa.int32()),
        ("root_categoryid", pa.int32()),
        ("depth", pa.int8()),
        ("level_0", pa.int32()),
        ("level_1", pa.int32()),
        ("level_2", pa.int32()),
        ("level_3", pa.int32()),
        ("level_4", pa.int32()),
        ("level_5", pa.int32()),
        ("path_str", pa.string()),
        ("is_unknown", pa.bool_()),
    ]
)

DIM_ITEM_SCHEMA = pa.schema(
    [
        ("itemid", pa.int64()),
        ("in_item_properties", pa.bool_()),
        ("in_events", pa.bool_()),
        ("latest_categoryid", pa.int32()),
        ("latest_category_snapshot_ms", pa.int64()),
        ("latest_available", pa.int8()),
        ("latest_available_snapshot_ms", pa.int64()),
        ("category_changed_flag", pa.bool_()),
        ("available_changed_flag", pa.bool_()),
    ]
)

EVENT_STATE_HISTORY_SCHEMA = pa.schema(
    [
        ("event_id", pa.int32()),
        ("itemid", pa.int64()),
        ("event_timestamp_ms", pa.int64()),
        ("categoryid_at_event", pa.int32()),
        ("category_snapshot_ts_ms", pa.int64()),
        ("category_status", pa.string()),
        ("available_at_event", pa.int8()),
        ("available_snapshot_ts_ms", pa.int64()),
        ("available_status", pa.string()),
    ]
)

FACT_DAILY_FUNNEL_SCHEMA = pa.schema(
    [
        ("event_date", pa.date32()),
        ("event_type", pa.string()),
        ("event_count", pa.int32()),
        ("unique_visitors", pa.int32()),
        ("unique_items", pa.int32()),
        ("distinct_transaction_count", pa.int32()),
    ]
)

FACT_DAILY_SEQUENTIAL_SCHEMA = pa.schema(
    [
        ("event_date", pa.date32()),
        ("view_count", pa.int32()),
        ("addtocart_count", pa.int32()),
        ("transaction_event_count", pa.int32()),
        ("distinct_transaction_count", pa.int32()),
        ("agg_ratio_cart_to_view", pa.float64()),
        ("agg_ratio_tx_event_to_view", pa.float64()),
        ("carts_with_prior_view", pa.int32()),
        ("tx_events_with_prior_view", pa.int32()),
        ("tx_events_with_prior_cart", pa.int32()),
        ("tx_events_with_prior_view_and_cart", pa.int32()),
    ]
)

FACT_ITEM_FUNNEL_SCHEMA = pa.schema(
    [
        ("itemid", pa.int64()),
        ("view_count", pa.int32()),
        ("addtocart_count", pa.int32()),
        ("transaction_event_count", pa.int32()),
        ("distinct_transaction_count", pa.int32()),
        ("unique_visitors_total", pa.int32()),
        ("unique_view_visitors", pa.int32()),
        ("repeat_view_pairs", pa.int32()),
        ("has_view", pa.bool_()),
        ("has_addtocart", pa.bool_()),
        ("has_transaction", pa.bool_()),
        ("agg_ratio_cart_to_view", pa.float64()),
        ("agg_ratio_tx_event_to_view", pa.float64()),
        ("carts_with_prior_view", pa.int32()),
        ("tx_events_with_prior_view", pa.int32()),
        ("tx_events_with_prior_cart", pa.int32()),
        ("tx_events_with_prior_view_and_cart", pa.int32()),
    ]
)


# ---------------------------------------------------------------------------
# Helper: fast typed Parquet writer (no large_string, exact UTC ms & date32)
# ---------------------------------------------------------------------------
def _ms_to_utc_arrow(ms_series: pd.Series) -> pa.Array:
    arr = pa.array(ms_series.to_numpy(dtype="int64"), type=pa.int64())
    return arr.cast(pa.timestamp("ms", tz="UTC"))


def _days_to_date32_arrow(days_series: pd.Series) -> pa.Array:
    return pa.array(days_series.to_numpy(dtype="int32"), type=pa.date32())


def _write_table(df: pd.DataFrame, schema: pa.Schema, path: Path) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    arrays: list[pa.Array] = []
    for field in schema:
        name = field.name
        ftype = field.type
        col = df[name]
        if pa.types.is_timestamp(ftype):
            if pd.api.types.is_integer_dtype(col.dtype):
                arrays.append(_ms_to_utc_arrow(col))
            else:
                arrays.append(pa.array(col, type=ftype, from_pandas=True))
        elif pa.types.is_date32(ftype):
            if pd.api.types.is_integer_dtype(col.dtype):
                arrays.append(_days_to_date32_arrow(col))
            else:
                # Series of datetime.date or datetime64
                if pd.api.types.is_datetime64_any_dtype(col.dtype):
                    days = (col.astype("int64") // (MS_PER_DAY * 1_000_000)).astype("int32")
                    arrays.append(pa.array(days, type=pa.date32()))
                else:
                    arrays.append(pa.array(col.tolist(), type=pa.date32()))
        elif pa.types.is_string(ftype):
            arrays.append(pa.array(col, type=pa.string(), from_pandas=True))
        else:
            arrays.append(pa.array(col, type=ftype, from_pandas=True))
    table = pa.Table.from_arrays(arrays, schema=schema)
    pq.write_table(table, path, compression=config.PARQUET_COMPRESSION)


# ---------------------------------------------------------------------------
# Stage 1: Events processing (chunked streaming + global exact dedup)
# ---------------------------------------------------------------------------
def process_events(
    events_path: Path = config.RETAILROCKET_EVENTS_FILE,
    chunk_size: int = config.CSV_CHUNK_SIZE,
) -> tuple[pd.DataFrame, dict[str, int]]:
    """Read events.csv in chunks, validate, globally deduplicate exact rows, and sort."""
    chunks: list[pd.DataFrame] = []
    reader = pd.read_csv(
        events_path,
        chunksize=chunk_size,
        dtype={
            "timestamp": "int64",
            "visitorid": "int64",
            "event": "str",
            "itemid": "int64",
            "transactionid": "Int64",
        },
        encoding="utf-8-sig",
    )

    raw_rows = 0
    for chunk in reader:
        if tuple(chunk.columns) != REQUIRED_EVENT_COLS:
            raise ValueError(
                f"Unexpected columns in {events_path.name}: {list(chunk.columns)}"
            )
        raw_rows += len(chunk)
        chunks.append(chunk)

    df = pd.concat(chunks, ignore_index=True)

    # Validate required non-null columns and event types
    for col in ("timestamp", "visitorid", "event", "itemid"):
        n_null = int(df[col].isna().sum())
        if n_null > 0:
            raise ValueError(f"Unexpected {n_null} nulls in events.{col}")

    unknown_events = set(df["event"].unique()) - set(VALID_EVENTS)
    if unknown_events:
        raise ValueError(f"Unexpected event types: {sorted(unknown_events)}")

    tx_missing = int(((df["event"] == "transaction") & df["transactionid"].isna()).sum())
    non_tx_present = int(((df["event"] != "transaction") & df["transactionid"].notna()).sum())
    if tx_missing > 0 or non_tx_present > 0:
        raise ValueError(
            f"Transaction ID invariant violated: tx_missing={tx_missing}, "
            f"non_tx_present={non_tx_present}"
        )

    # Global exact full-row deduplication across all 5 original columns
    before_dedup = len(df)
    df = df.drop_duplicates(
        subset=["timestamp", "visitorid", "event", "itemid", "transactionid"],
        keep="first",
    ).copy()
    removed_dups = before_dedup - len(df)

    df = df.rename(columns={"timestamp": "timestamp_ms"})
    df = df.sort_values(
        by=["timestamp_ms", "visitorid", "itemid", "event", "transactionid"],
        na_position="first",
        kind="mergesort",
    ).reset_index(drop=True)

    df["event_id"] = np.arange(len(df), dtype=np.int32)
    df["event_ts_utc"] = pd.to_datetime(df["timestamp_ms"], unit="ms", utc=True)
    df["event_date"] = df["timestamp_ms"] // MS_PER_DAY  # converted to date32 on write

    stats = {
        "raw_event_rows": raw_rows,
        "exact_duplicate_rows_removed": removed_dups,
        "deduped_event_rows": len(df),
    }
    return df, stats


# ---------------------------------------------------------------------------
# Stage 2: Stream item_properties_part{1,2}.csv for categoryid & available ONLY
# ---------------------------------------------------------------------------
def extract_item_property_snapshots(
    prop_files: tuple[Path, ...] = config.RETAILROCKET_ITEM_PROPS_FILES,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    """Stream item property CSVs keeping only categoryid and available snapshots."""
    cat_ts: list[int] = []
    cat_item: list[int] = []
    cat_val: list[int] = []

    avail_ts: list[int] = []
    avail_item: list[int] = []
    avail_val: list[int] = []

    total_raw_rows = 0
    for path in prop_files:
        with open(path, "r", encoding="utf-8-sig", newline="") as f:
            reader = csv.reader(f)
            header = tuple(next(reader))
            if header != REQUIRED_PROP_COLS:
                raise ValueError(f"Unexpected header in {path.name}: {header}")
            for row in reader:
                total_raw_rows += 1
                prop = row[2]
                if prop == "categoryid":
                    cat_ts.append(int(row[0]))
                    cat_item.append(int(row[1]))
                    cat_val.append(int(row[3]))
                elif prop == "available":
                    av = int(row[3])
                    if av not in (0, 1):
                        raise ValueError(f"Unexpected available value {av!r} for item {row[1]}")
                    avail_ts.append(int(row[0]))
                    avail_item.append(int(row[1]))
                    avail_val.append(av)

    cat_df = pd.DataFrame(
        {
            "itemid": np.array(cat_item, dtype=np.int64),
            "snapshot_timestamp_ms": np.array(cat_ts, dtype=np.int64),
            "categoryid": np.array(cat_val, dtype=np.int32),
        }
    ).sort_values(["itemid", "snapshot_timestamp_ms"], kind="mergesort").reset_index(drop=True)

    avail_df = pd.DataFrame(
        {
            "itemid": np.array(avail_item, dtype=np.int64),
            "snapshot_timestamp_ms": np.array(avail_ts, dtype=np.int64),
            "available": np.array(avail_val, dtype=np.int8),
        }
    ).sort_values(["itemid", "snapshot_timestamp_ms"], kind="mergesort").reset_index(drop=True)

    # Assert uniqueness of (itemid, snapshot_timestamp_ms)
    cat_dups = int(cat_df.duplicated(subset=["itemid", "snapshot_timestamp_ms"]).sum())
    avail_dups = int(avail_df.duplicated(subset=["itemid", "snapshot_timestamp_ms"]).sum())
    if cat_dups > 0 or avail_dups > 0:
        raise ValueError(
            f"Non-unique (itemid, snapshot_timestamp_ms): cat_dups={cat_dups}, avail_dups={avail_dups}"
        )

    cat_df["snapshot_ts_utc"] = pd.to_datetime(cat_df["snapshot_timestamp_ms"], unit="ms", utc=True)
    cat_df["snapshot_date"] = cat_df["snapshot_timestamp_ms"] // MS_PER_DAY
    avail_df["snapshot_ts_utc"] = pd.to_datetime(
        avail_df["snapshot_timestamp_ms"], unit="ms", utc=True
    )
    avail_df["snapshot_date"] = avail_df["snapshot_timestamp_ms"] // MS_PER_DAY

    stats = {
        "raw_property_rows_scanned": total_raw_rows,
        "category_snapshot_rows": len(cat_df),
        "available_snapshot_rows": len(avail_df),
        "category_distinct_snapshots": int(cat_df["snapshot_timestamp_ms"].nunique()),
        "available_distinct_snapshots": int(avail_df["snapshot_timestamp_ms"].nunique()),
        "global_first_snapshot_ms": int(
            min(cat_df["snapshot_timestamp_ms"].min(), avail_df["snapshot_timestamp_ms"].min())
        ),
        "global_last_snapshot_ms": int(
            max(cat_df["snapshot_timestamp_ms"].max(), avail_df["snapshot_timestamp_ms"].max())
        ),
    }
    return cat_df, avail_df, stats


# ---------------------------------------------------------------------------
# Stage 3: Category hierarchy flattening
# ---------------------------------------------------------------------------
def build_dim_category(
    cat_tree_path: Path = config.RETAILROCKET_CATEGORY_TREE_FILE,
    unknown_id: int = config.RETAILROCKET_UNKNOWN_CATEGORY_ID,
) -> pd.DataFrame:
    """Flatten category_tree.csv into levels 0..5 plus a reserved Unknown record (-1)."""
    raw = pd.read_csv(
        cat_tree_path,
        dtype={"categoryid": "int32", "parentid": "Int32"},
        encoding="utf-8-sig",
    )
    if tuple(raw.columns) != REQUIRED_CAT_COLS:
        raise ValueError(f"Unexpected columns in {cat_tree_path.name}: {list(raw.columns)}")

    if (raw["categoryid"] == unknown_id).any():
        raise ValueError(f"Reserved Unknown ID {unknown_id} collides with real categoryid!")
    if raw["categoryid"].duplicated().any():
        raise ValueError("Duplicate categoryid values in category_tree.csv")

    parent_map: dict[int, int | None] = {
        int(cid): (None if pd.isna(pid) else int(pid))
        for cid, pid in zip(raw["categoryid"].tolist(), raw["parentid"].tolist())
    }

    rows: list[dict[str, object]] = []
    for cid in sorted(parent_map.keys()):
        chain: list[int] = []
        visited: set[int] = set()
        cur: int | None = cid
        while cur is not None:
            if cur in visited:
                raise ValueError(f"Cycle detected in category_tree at categoryid={cur}")
            visited.add(cur)
            chain.append(cur)
            parent = parent_map.get(cur)
            if parent is not None and parent not in parent_map:
                raise ValueError(f"Missing parent reference {parent} for categoryid={cur}")
            cur = parent
        chain.reverse()  # root -> ... -> cid
        depth = len(chain) - 1
        if depth > 5:
            raise ValueError(f"Category depth {depth} exceeds expected level_0..level_5 schema")

        levels = [chain[i] if i < len(chain) else pd.NA for i in range(6)]
        rows.append(
            {
                "categoryid": cid,
                "parentid": parent_map[cid] if parent_map[cid] is not None else pd.NA,
                "root_categoryid": chain[0],
                "depth": depth,
                "level_0": levels[0],
                "level_1": levels[1],
                "level_2": levels[2],
                "level_3": levels[3],
                "level_4": levels[4],
                "level_5": levels[5],
                "path_str": " > ".join(str(x) for x in chain),
                "is_unknown": False,
            }
        )

    # Reserved Unknown category record (no invented category names)
    rows.append(
        {
            "categoryid": unknown_id,
            "parentid": pd.NA,
            "root_categoryid": unknown_id,
            "depth": -1,
            "level_0": pd.NA,
            "level_1": pd.NA,
            "level_2": pd.NA,
            "level_3": pd.NA,
            "level_4": pd.NA,
            "level_5": pd.NA,
            "path_str": "Unknown",
            "is_unknown": True,
        }
    )

    df = pd.DataFrame(rows).sort_values("categoryid", kind="mergesort").reset_index(drop=True)
    for col in ("categoryid", "root_categoryid"):
        df[col] = df[col].astype("int32")
    for col in ("parentid", "level_0", "level_1", "level_2", "level_3", "level_4", "level_5"):
        df[col] = df[col].astype("Int32")
    df["depth"] = df["depth"].astype("int8")
    df["is_unknown"] = df["is_unknown"].astype("bool")
    return df


# ---------------------------------------------------------------------------
# Stage 4: Item dimension (latest snapshot descriptive metadata ONLY)
# ---------------------------------------------------------------------------
def build_dim_item(
    events_df: pd.DataFrame,
    cat_df: pd.DataFrame,
    avail_df: pd.DataFrame,
) -> pd.DataFrame:
    """Build dim_item across all unique itemids in events union item_properties."""
    event_items = np.unique(events_df["itemid"].to_numpy(dtype=np.int64))
    prop_items = np.union1d(
        np.unique(cat_df["itemid"].to_numpy(dtype=np.int64)),
        np.unique(avail_df["itemid"].to_numpy(dtype=np.int64)),
    )
    all_items = np.union1d(event_items, prop_items)

    dim = pd.DataFrame({"itemid": all_items})
    dim["in_item_properties"] = np.isin(all_items, prop_items)
    dim["in_events"] = np.isin(all_items, event_items)

    # Latest category snapshot & change flag
    cat_sorted = cat_df.sort_values(["itemid", "snapshot_timestamp_ms"], kind="mergesort")
    cat_latest = (
        cat_sorted.groupby("itemid", sort=False)
        .tail(1)[["itemid", "categoryid", "snapshot_timestamp_ms"]]
        .rename(
            columns={
                "categoryid": "latest_categoryid",
                "snapshot_timestamp_ms": "latest_category_snapshot_ms",
            }
        )
    )
    cat_changed = (
        cat_sorted.groupby("itemid", sort=False)["categoryid"]
        .nunique()
        .gt(1)
        .rename("category_changed_flag")
        .reset_index()
    )

    # Latest available snapshot & change flag
    avail_sorted = avail_df.sort_values(["itemid", "snapshot_timestamp_ms"], kind="mergesort")
    avail_latest = (
        avail_sorted.groupby("itemid", sort=False)
        .tail(1)[["itemid", "available", "snapshot_timestamp_ms"]]
        .rename(
            columns={
                "available": "latest_available",
                "snapshot_timestamp_ms": "latest_available_snapshot_ms",
            }
        )
    )
    avail_changed = (
        avail_sorted.groupby("itemid", sort=False)["available"]
        .nunique()
        .gt(1)
        .rename("available_changed_flag")
        .reset_index()
    )

    dim = (
        dim.merge(cat_latest, on="itemid", how="left")
        .merge(cat_changed, on="itemid", how="left")
        .merge(avail_latest, on="itemid", how="left")
        .merge(avail_changed, on="itemid", how="left")
    )

    dim["latest_categoryid"] = dim["latest_categoryid"].astype("Int32")
    dim["latest_category_snapshot_ms"] = dim["latest_category_snapshot_ms"].astype("Int64")
    dim["latest_available"] = dim["latest_available"].astype("Int8")
    dim["latest_available_snapshot_ms"] = dim["latest_available_snapshot_ms"].astype("Int64")
    dim["category_changed_flag"] = dim["category_changed_flag"].fillna(False).astype("bool")
    dim["available_changed_flag"] = dim["available_changed_flag"].fillna(False).astype("bool")

    return dim.sort_values("itemid", kind="mergesort").reset_index(drop=True)


# ---------------------------------------------------------------------------
# Stage 5: Strict backward as-of historical event enrichment (separate table)
# ---------------------------------------------------------------------------
def build_event_state_history(
    events_df: pd.DataFrame,
    cat_df: pd.DataFrame,
    avail_df: pd.DataFrame,
    unknown_category_id: int = config.RETAILROCKET_UNKNOWN_CATEGORY_ID,
) -> pd.DataFrame:
    """Build backward as-of state history per event_id without future leakage or silent forward-fill."""
    ev_slim = events_df[["event_id", "itemid", "timestamp_ms"]].rename(
        columns={"timestamp_ms": "event_timestamp_ms"}
    )
    # merge_asof requires global sort by key ("event_timestamp_ms")
    ev_sorted = ev_slim.sort_values("event_timestamp_ms", kind="mergesort").reset_index(drop=True)

    prop_items = np.union1d(
        np.unique(cat_df["itemid"].to_numpy(dtype=np.int64)),
        np.unique(avail_df["itemid"].to_numpy(dtype=np.int64)),
    )
    in_props = np.isin(ev_sorted["itemid"].to_numpy(dtype=np.int64), prop_items)

    # Category as-of backward join
    cat_last_ms = int(cat_df["snapshot_timestamp_ms"].max())
    cat_rhs = (
        cat_df[["itemid", "snapshot_timestamp_ms", "categoryid"]]
        .rename(columns={"snapshot_timestamp_ms": "category_snapshot_ts_ms"})
        .sort_values("category_snapshot_ts_ms", kind="mergesort")
        .reset_index(drop=True)
    )
    m_cat = pd.merge_asof(
        ev_sorted,
        cat_rhs,
        left_on="event_timestamp_ms",
        right_on="category_snapshot_ts_ms",
        by="itemid",
        direction="backward",
        allow_exact_matches=True,
    )

    # Available as-of backward join
    avail_last_ms = int(avail_df["snapshot_timestamp_ms"].max())
    avail_rhs = (
        avail_df[["itemid", "snapshot_timestamp_ms", "available"]]
        .rename(columns={"snapshot_timestamp_ms": "available_snapshot_ts_ms"})
        .sort_values("available_snapshot_ts_ms", kind="mergesort")
        .reset_index(drop=True)
    )
    m_avail = pd.merge_asof(
        ev_sorted,
        avail_rhs,
        left_on="event_timestamp_ms",
        right_on="available_snapshot_ts_ms",
        by="itemid",
        direction="backward",
        allow_exact_matches=True,
    )

    ev_ts = ev_sorted["event_timestamp_ms"].to_numpy(dtype=np.int64)

    # Category status & explicit masking (no silent forward-fill after last snapshot)
    cat_matched = m_cat["category_snapshot_ts_ms"].notna().to_numpy()
    cat_after_last = ev_ts > cat_last_ms
    cat_status = np.where(
        ~in_props,
        STATUS_UNAVAILABLE,
        np.where(
            ~cat_matched,
            STATUS_BEFORE_FIRST,
            np.where(cat_after_last, STATUS_AFTER_LAST, STATUS_KNOWN),
        ),
    )
    cat_known_mask = cat_status == STATUS_KNOWN
    cat_val = pd.Series(
        np.where(cat_known_mask, m_cat["categoryid"].fillna(unknown_category_id), unknown_category_id),
        dtype="int32",
    )
    cat_snap_ts = pd.Series(m_cat["category_snapshot_ts_ms"], dtype="Int64").where(
        cat_known_mask, pd.NA
    )

    # Available status & explicit masking (no silent forward-fill after last snapshot)
    avail_matched = m_avail["available_snapshot_ts_ms"].notna().to_numpy()
    avail_after_last = ev_ts > avail_last_ms
    avail_status = np.where(
        ~in_props,
        STATUS_UNAVAILABLE,
        np.where(
            ~avail_matched,
            STATUS_BEFORE_FIRST,
            np.where(avail_after_last, STATUS_AFTER_LAST, STATUS_KNOWN),
        ),
    )
    avail_known_mask = avail_status == STATUS_KNOWN
    avail_val = pd.Series(m_avail["available"], dtype="Int8").where(avail_known_mask, pd.NA)
    avail_snap_ts = pd.Series(m_avail["available_snapshot_ts_ms"], dtype="Int64").where(
        avail_known_mask, pd.NA
    )

    # Hard invariant: zero future snapshot leakage
    valid_cat_ts = cat_snap_ts.dropna().to_numpy(dtype=np.int64)
    if valid_cat_ts.size and not bool(np.all(valid_cat_ts <= ev_ts[cat_known_mask])):
        raise AssertionError("Future snapshot leakage detected in categoryid as-of join!")
    valid_avail_ts = avail_snap_ts.dropna().to_numpy(dtype=np.int64)
    if valid_avail_ts.size and not bool(np.all(valid_avail_ts <= ev_ts[avail_known_mask])):
        raise AssertionError("Future snapshot leakage detected in available as-of join!")

    out = pd.DataFrame(
        {
            "event_id": ev_sorted["event_id"].astype("int32"),
            "itemid": ev_sorted["itemid"].astype("int64"),
            "event_timestamp_ms": ev_sorted["event_timestamp_ms"].astype("int64"),
            "categoryid_at_event": cat_val,
            "category_snapshot_ts_ms": cat_snap_ts,
            "category_status": pd.Series(cat_status, dtype="str"),
            "available_at_event": avail_val,
            "available_snapshot_ts_ms": avail_snap_ts,
            "available_status": pd.Series(avail_status, dtype="str"),
        }
    )
    return out.sort_values("event_id", kind="mergesort").reset_index(drop=True)


# ---------------------------------------------------------------------------
# Stage 6: Analytical tables (aggregate ratios kept distinct from sequences)
# ---------------------------------------------------------------------------
def compute_global_sequence_flags(events_df: pd.DataFrame) -> pd.DataFrame:
    """Compute global sequential flags per (visitorid, itemid) ordered by timestamp_ms.

    Same-millisecond tie-break: view (0) < addtocart (1) < transaction (2).
    """
    seq = events_df[["event_id", "visitorid", "itemid", "timestamp_ms", "event_date", "event"]].copy()
    seq["ev_ord"] = seq["event"].map(EVENT_SORT_ORDER).astype("int8")
    seq = seq.sort_values(
        ["visitorid", "itemid", "timestamp_ms", "ev_ord", "event_id"], kind="mergesort"
    ).reset_index(drop=True)

    is_view = (seq["ev_ord"] == 0).to_numpy(dtype=np.int32)
    is_cart = (seq["ev_ord"] == 1).to_numpy(dtype=np.int32)
    is_tx = (seq["ev_ord"] == 2).to_numpy(dtype=np.int32)

    vid = seq["visitorid"].to_numpy(dtype=np.int64)
    iid = seq["itemid"].to_numpy(dtype=np.int64)
    new_pair = np.empty(len(seq), dtype=bool)
    new_pair[0] = True
    if len(seq) > 1:
        new_pair[1:] = (vid[1:] != vid[:-1]) | (iid[1:] != iid[:-1])

    pair_id = np.cumsum(new_pair, dtype=np.int64)
    # Vectorized cumulative flags within each (visitorid, itemid) pair
    grp = pd.DataFrame({"p": pair_id, "v": is_view, "c": is_cart}).groupby("p", sort=False)
    cum_views = grp["v"].cumsum().to_numpy(dtype=np.int32)
    cum_carts = grp["c"].cumsum().to_numpy(dtype=np.int32)

    seq["cart_has_prior_view"] = (is_cart == 1) & (cum_views > 0)
    seq["tx_has_prior_view"] = (is_tx == 1) & (cum_views > 0)
    seq["tx_has_prior_cart"] = (is_tx == 1) & (cum_carts > 0)
    seq["tx_has_prior_view_and_cart"] = seq["tx_has_prior_view"] & seq["tx_has_prior_cart"]
    return seq


def build_analytical_tables(
    events_df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Build fact_daily_funnel, fact_daily_sequential, and fact_item_funnel."""
    # 1. fact_daily_funnel (grain: event_date, event_type)
    daily_funnel = (
        events_df.groupby(["event_date", "event"], sort=True)
        .agg(
            event_count=("event_id", "count"),
            unique_visitors=("visitorid", "nunique"),
            unique_items=("itemid", "nunique"),
            distinct_transaction_count=("transactionid", "nunique"),
        )
        .reset_index()
        .rename(columns={"event": "event_type"})
    )
    for col in ("event_count", "unique_visitors", "unique_items", "distinct_transaction_count"):
        daily_funnel[col] = daily_funnel[col].astype("int32")
    daily_funnel = daily_funnel.sort_values(
        ["event_date", "event_type"], kind="mergesort"
    ).reset_index(drop=True)

    # Global sequential flags (never chunk-local!)
    seq = compute_global_sequence_flags(events_df)

    # 2. fact_daily_sequential (grain: event_date)
    daily_ev = (
        events_df.groupby("event_date", sort=True)
        .agg(
            view_count=("event", lambda s: int((s == "view").sum())),
            addtocart_count=("event", lambda s: int((s == "addtocart").sum())),
            transaction_event_count=("event", lambda s: int((s == "transaction").sum())),
            distinct_transaction_count=("transactionid", "nunique"),
        )
        .reset_index()
    )
    daily_seq_counts = (
        seq.groupby("event_date", sort=True)
        .agg(
            carts_with_prior_view=("cart_has_prior_view", "sum"),
            tx_events_with_prior_view=("tx_has_prior_view", "sum"),
            tx_events_with_prior_cart=("tx_has_prior_cart", "sum"),
            tx_events_with_prior_view_and_cart=("tx_has_prior_view_and_cart", "sum"),
        )
        .reset_index()
    )
    daily_seq = daily_ev.merge(daily_seq_counts, on="event_date", how="left")
    for col in (
        "view_count",
        "addtocart_count",
        "transaction_event_count",
        "distinct_transaction_count",
        "carts_with_prior_view",
        "tx_events_with_prior_view",
        "tx_events_with_prior_cart",
        "tx_events_with_prior_view_and_cart",
    ):
        daily_seq[col] = daily_seq[col].astype("int32")

    v_d = daily_seq["view_count"].to_numpy(dtype=np.float64)
    c_d = daily_seq["addtocart_count"].to_numpy(dtype=np.float64)
    t_d = daily_seq["transaction_event_count"].to_numpy(dtype=np.float64)
    daily_seq["agg_ratio_cart_to_view"] = np.round(
        np.divide(c_d, v_d, out=np.full(len(v_d), np.nan), where=v_d > 0), 6
    )
    daily_seq["agg_ratio_tx_event_to_view"] = np.round(
        np.divide(t_d, v_d, out=np.full(len(v_d), np.nan), where=v_d > 0), 6
    )
    daily_seq = daily_seq[
        [
            "event_date",
            "view_count",
            "addtocart_count",
            "transaction_event_count",
            "distinct_transaction_count",
            "agg_ratio_cart_to_view",
            "agg_ratio_tx_event_to_view",
            "carts_with_prior_view",
            "tx_events_with_prior_view",
            "tx_events_with_prior_cart",
            "tx_events_with_prior_view_and_cart",
        ]
    ].sort_values("event_date", kind="mergesort").reset_index(drop=True)

    # 3. fact_item_funnel (grain: itemid)
    ev_flags = events_df[["itemid", "visitorid", "event", "transactionid"]].copy()
    ev_flags["is_view"] = (ev_flags["event"] == "view").astype("int32")
    ev_flags["is_cart"] = (ev_flags["event"] == "addtocart").astype("int32")
    ev_flags["is_tx"] = (ev_flags["event"] == "transaction").astype("int32")

    item_base = (
        ev_flags.groupby("itemid", sort=True)
        .agg(
            view_count=("is_view", "sum"),
            addtocart_count=("is_cart", "sum"),
            transaction_event_count=("is_tx", "sum"),
            distinct_transaction_count=("transactionid", "nunique"),
            unique_visitors_total=("visitorid", "nunique"),
        )
        .reset_index()
    )

    views_only = events_df.loc[events_df["event"] == "view", ["itemid", "visitorid"]]
    vi_counts = views_only.groupby(["itemid", "visitorid"], sort=False).size()
    unique_view_visitors = (
        vi_counts.groupby(level=0).size().rename("unique_view_visitors").reset_index()
    )
    repeat_view_pairs = (
        vi_counts[vi_counts >= 2]
        .groupby(level=0)
        .size()
        .rename("repeat_view_pairs")
        .reset_index()
    )

    item_seq = (
        seq.groupby("itemid", sort=True)
        .agg(
            carts_with_prior_view=("cart_has_prior_view", "sum"),
            tx_events_with_prior_view=("tx_has_prior_view", "sum"),
            tx_events_with_prior_cart=("tx_has_prior_cart", "sum"),
            tx_events_with_prior_view_and_cart=("tx_has_prior_view_and_cart", "sum"),
        )
        .reset_index()
    )

    item_funnel = (
        item_base.merge(unique_view_visitors, on="itemid", how="left")
        .merge(repeat_view_pairs, on="itemid", how="left")
        .merge(item_seq, on="itemid", how="left")
    )
    for col in (
        "view_count",
        "addtocart_count",
        "transaction_event_count",
        "distinct_transaction_count",
        "unique_visitors_total",
        "unique_view_visitors",
        "repeat_view_pairs",
        "carts_with_prior_view",
        "tx_events_with_prior_view",
        "tx_events_with_prior_cart",
        "tx_events_with_prior_view_and_cart",
    ):
        item_funnel[col] = item_funnel[col].fillna(0).astype("int32")

    item_funnel["has_view"] = item_funnel["view_count"] > 0
    item_funnel["has_addtocart"] = item_funnel["addtocart_count"] > 0
    item_funnel["has_transaction"] = item_funnel["transaction_event_count"] > 0

    v_i = item_funnel["view_count"].to_numpy(dtype=np.float64)
    c_i = item_funnel["addtocart_count"].to_numpy(dtype=np.float64)
    t_i = item_funnel["transaction_event_count"].to_numpy(dtype=np.float64)
    item_funnel["agg_ratio_cart_to_view"] = np.round(
        np.divide(c_i, v_i, out=np.full(len(v_i), np.nan), where=v_i > 0), 6
    )
    item_funnel["agg_ratio_tx_event_to_view"] = np.round(
        np.divide(t_i, v_i, out=np.full(len(v_i), np.nan), where=v_i > 0), 6
    )

    item_funnel = item_funnel[
        [
            "itemid",
            "view_count",
            "addtocart_count",
            "transaction_event_count",
            "distinct_transaction_count",
            "unique_visitors_total",
            "unique_view_visitors",
            "repeat_view_pairs",
            "has_view",
            "has_addtocart",
            "has_transaction",
            "agg_ratio_cart_to_view",
            "agg_ratio_tx_event_to_view",
            "carts_with_prior_view",
            "tx_events_with_prior_view",
            "tx_events_with_prior_cart",
            "tx_events_with_prior_view_and_cart",
        ]
    ].sort_values("itemid", kind="mergesort").reset_index(drop=True)

    return daily_funnel, daily_seq, item_funnel


def main() -> None:
    t0 = time.time()
    tmp_dir = config.configure_session_temp_dir()
    print(f"Session temp directory verified writable: {tmp_dir}", flush=True)

    events_df, ev_stats = process_events()
    print(f"Stage 1 (events) done: {ev_stats} ({time.time()-t0:.1f}s)", flush=True)
    if ev_stats["exact_duplicate_rows_removed"] != config.RETAILROCKET_EXPECTED_EXACT_EVENT_DUPS:
        raise ValueError(
            f"Expected {config.RETAILROCKET_EXPECTED_EXACT_EVENT_DUPS} exact duplicate rows removed, "
            f"got {ev_stats['exact_duplicate_rows_removed']}"
        )

    cat_snap_df, avail_snap_df, prop_stats = extract_item_property_snapshots()
    print(f"Stage 2 (item snapshots) done: {prop_stats} ({time.time()-t0:.1f}s)", flush=True)

    dim_cat_df = build_dim_category()
    print(f"Stage 3 (dim_category) done: rows={len(dim_cat_df)} ({time.time()-t0:.1f}s)", flush=True)

    dim_item_df = build_dim_item(events_df, cat_snap_df, avail_snap_df)
    print(f"Stage 4 (dim_item) done: rows={len(dim_item_df)} ({time.time()-t0:.1f}s)", flush=True)

    state_hist_df = build_event_state_history(events_df, cat_snap_df, avail_snap_df)
    cat_status_counts = state_hist_df["category_status"].value_counts().to_dict()
    avail_status_counts = state_hist_df["available_status"].value_counts().to_dict()
    print(
        f"Stage 5 (event state history) done: rows={len(state_hist_df)} "
        f"cat_status={cat_status_counts} avail_status={avail_status_counts} ({time.time()-t0:.1f}s)",
        flush=True,
    )

    daily_funnel_df, daily_seq_df, item_funnel_df = build_analytical_tables(events_df)
    print(
        f"Stage 6 (analytical tables) done: daily_funnel={len(daily_funnel_df)}, "
        f"daily_seq={len(daily_seq_df)}, item_funnel={len(item_funnel_df)} ({time.time()-t0:.1f}s)",
        flush=True,
    )

    outputs = [
        (events_df, FACT_EVENTS_SCHEMA, config.RETAILROCKET_FACT_EVENTS_PARQUET),
        (cat_snap_df, CAT_SNAPSHOTS_SCHEMA, config.RETAILROCKET_CAT_SNAPSHOTS_PARQUET),
        (avail_snap_df, AVAIL_SNAPSHOTS_SCHEMA, config.RETAILROCKET_AVAIL_SNAPSHOTS_PARQUET),
        (dim_cat_df, DIM_CATEGORY_SCHEMA, config.RETAILROCKET_DIM_CATEGORY_PARQUET),
        (dim_item_df, DIM_ITEM_SCHEMA, config.RETAILROCKET_DIM_ITEM_PARQUET),
        (state_hist_df, EVENT_STATE_HISTORY_SCHEMA, config.RETAILROCKET_EVENT_STATE_HISTORY_PARQUET),
        (daily_funnel_df, FACT_DAILY_FUNNEL_SCHEMA, config.RETAILROCKET_FACT_DAILY_FUNNEL_PARQUET),
        (daily_seq_df, FACT_DAILY_SEQUENTIAL_SCHEMA, config.RETAILROCKET_FACT_DAILY_SEQUENTIAL_PARQUET),
        (item_funnel_df, FACT_ITEM_FUNNEL_SCHEMA, config.RETAILROCKET_FACT_ITEM_FUNNEL_PARQUET),
    ]
    written_summary = {}
    for df, schema, path in outputs:
        _write_table(df, schema, path)
        tbl = pq.read_table(path)
        written_summary[path.name] = {
            "rows": tbl.num_rows,
            "cols": tbl.num_columns,
            "bytes": path.stat().st_size,
        }

    summary = {
        "events": ev_stats,
        "properties": prop_stats,
        "category_status_counts": {k: int(v) for k, v in cat_status_counts.items()},
        "available_status_counts": {k: int(v) for k, v in avail_status_counts.items()},
        "tables": written_summary,
        "elapsed_sec": round(time.time() - t0, 1),
    }
    print("SUMMARY_JSON:", json.dumps(summary, indent=2), flush=True)


if __name__ == "__main__":
    main()
