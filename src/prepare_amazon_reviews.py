"""TRENDORA — Amazon Reviews 2023 Processing Pipeline (Phase 2).

Read-only with respect to ``datasets/raw/amazon_reviews/``.
Produces five Snappy-compressed Parquet tables with explicit PyArrow schemas in
``datasets/processed/amazon_reviews/``:
1. ``footwear_metadata.parquet``                    — Strict Shoes product metadata
2. ``footwear_reviews_analytics_2021_2023.parquet`` — Compact analytical review fields (no text/images)
3. ``footwear_reviews_text_2021_2023.parquet``      — Raw review title/text (matching review_id set)
4. ``footwear_monthly_trends.parquet``              — Monthly aggregates (2023-09 partial flagged)
5. ``footwear_product_summary.parquet``             — Product-level feedback summary (reviews != sales)

Key guardrails:
- Uses ONLY the exact ``"Shoes"`` category branch, excluding explicit care and
  accessory nodes. Root ``"Clothing, Shoes & Jewelry"`` and
  ``"Shoe, Jewelry & Watch Accessories"`` never qualify a product.
- Genuine track & field / cross-country running spikes under ``running`` ARE included.
- Ambiguous non-Shoes branches (e.g., ``Boot Shop``, ``flat front``) are excluded.
- Exact full-record canonical JSON SHA-256 deduplication on the filtered subset.
- Price placeholders (e.g., ``"—"``) normalized to NULL; numeric zero preserved & flagged.
- Negative ``helpful_vote`` values preserved & flagged; empty texts kept & flagged.
"""

from __future__ import annotations

import ctypes
import gzip
import hashlib
import json
import re
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import orjson
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

try:
    from src import config
except ImportError:  # pragma: no cover
    import config  # type: ignore

MS_PER_DAY = 86_400_000
START_2021_MS = int(datetime(2021, 1, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
END_2023_EXCL_MS = int(datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)

PARTIAL_MONTH_STR = "2023-09"
PARTIAL_YEAR_INT = 2023

# Explicit care & accessory blacklist checked ONLY on nodes AFTER exact "Shoes".
# NOTE: Intentionally does NOT contain "spik" so track & field running spikes remain INCLUDED.
SHOE_ACCESSORY_TERMS = (
    "shoe care",
    "accessories",
    "insole",
    "shoe insert",
    "orthotic",
    "shoelace",
    "shoe lace",
    "cleaner",
    "polish",
    "shoe tree",
    "shoe horn",
    "shoe rack",
    "shoe storage",
    "shoe organizer",
    "shoe charm",
    "protector",
    "deodoriz",
    "stretcher",
    "shoe bag",
    "shoe box",
    "brush",
    "heel pad",
    "cushion",
    "shoe clip",
    "shoe cover",
    "shoe shield",
    "shoe dryer",
    "shoe warmer",
)

# Keyword heuristic flags (title/store/category — NOT verified brand ownership!)
RE_NIKE = re.compile(r"\bnike\b", re.IGNORECASE)
RE_ADIDAS = re.compile(r"\badidas\b", re.IGNORECASE)
RE_RUNNING = re.compile(r"\brunning\b", re.IGNORECASE)
RE_SNEAKER = re.compile(r"\bsneakers?\b", re.IGNORECASE)
RE_SPORTS_ATHLETIC = re.compile(r"\b(sports?\s+shoes?|athletic)\b", re.IGNORECASE)

# Explicit PyArrow Schemas (Power BI friendly: date32, UTF-8 string, no large_string)
METADATA_SCHEMA = pa.schema(
    [
        ("parent_asin", pa.string()),
        ("title", pa.string()),
        ("store", pa.string()),
        ("main_category", pa.string()),
        ("categories", pa.list_(pa.string())),
        ("footwear_subcategory", pa.string()),
        ("average_rating", pa.float64()),
        ("rating_number", pa.int32()),
        ("price", pa.float64()),
        ("price_is_zero", pa.bool_()),
        ("price_was_placeholder", pa.bool_()),
        ("features", pa.list_(pa.string())),
        ("is_nike", pa.bool_()),
        ("is_adidas", pa.bool_()),
        ("is_running", pa.bool_()),
        ("is_sneaker", pa.bool_()),
        ("is_sports_athletic", pa.bool_()),
    ]
)

REVIEWS_ANALYTICS_SCHEMA = pa.schema(
    [
        ("review_id", pa.string()),
        ("parent_asin", pa.string()),
        ("asin", pa.string()),
        ("user_id", pa.string()),
        ("review_date", pa.date32()),
        ("review_year", pa.int16()),
        ("review_month", pa.string()),
        ("rating", pa.float64()),
        ("helpful_vote", pa.int32()),
        ("verified_purchase", pa.bool_()),
        ("has_review_text", pa.bool_()),
        ("has_images", pa.bool_()),
        ("is_negative_helpful_vote", pa.bool_()),
        ("is_partial_period", pa.bool_()),
    ]
)

REVIEWS_TEXT_SCHEMA = pa.schema(
    [
        ("review_id", pa.string()),
        ("parent_asin", pa.string()),
        ("review_date", pa.date32()),
        ("title", pa.string()),
        ("text", pa.string()),
    ]
)

MONTHLY_TRENDS_SCHEMA = pa.schema(
    [
        ("review_month", pa.string()),
        ("review_year", pa.int16()),
        ("review_count", pa.int32()),
        ("distinct_product_count", pa.int32()),
        ("average_rating", pa.float64()),
        ("verified_purchase_count", pa.int32()),
        ("helpful_vote_total", pa.int64()),
        ("empty_text_count", pa.int32()),
        ("is_partial_month", pa.bool_()),
        ("is_partial_year", pa.bool_()),
    ]
)

PRODUCT_SUMMARY_SCHEMA = pa.schema(
    [
        ("parent_asin", pa.string()),
        ("review_count", pa.int32()),
        ("average_rating", pa.float64()),
        ("rating_1_count", pa.int32()),
        ("rating_2_count", pa.int32()),
        ("rating_3_count", pa.int32()),
        ("rating_4_count", pa.int32()),
        ("rating_5_count", pa.int32()),
        ("verified_purchase_count", pa.int32()),
        ("helpful_vote_total", pa.int64()),
        ("first_review_date", pa.date32()),
        ("last_review_date", pa.date32()),
    ]
)


# ---------------------------------------------------------------------------
# Process memory helper (64-bit safe Windows handle types)
# ---------------------------------------------------------------------------
class _PROCESS_MEMORY_COUNTERS(ctypes.Structure):
    _fields_ = [
        ("cb", ctypes.c_ulong),
        ("PageFaultCount", ctypes.c_ulong),
        ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t),
        ("PeakPagefileUsage", ctypes.c_size_t),
    ]


def get_memory_mib() -> dict[str, float]:
    try:
        kernel32 = ctypes.windll.kernel32
        psapi = ctypes.windll.psapi
        kernel32.GetCurrentProcess.restype = ctypes.c_void_p
        psapi.GetProcessMemoryInfo.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(_PROCESS_MEMORY_COUNTERS),
            ctypes.c_ulong,
        ]
        psapi.GetProcessMemoryInfo.restype = ctypes.c_int
        pmc = _PROCESS_MEMORY_COUNTERS()
        pmc.cb = ctypes.sizeof(_PROCESS_MEMORY_COUNTERS)
        handle = kernel32.GetCurrentProcess()
        if psapi.GetProcessMemoryInfo(handle, ctypes.byref(pmc), pmc.cb):
            return {
                "rss_mib": round(pmc.WorkingSetSize / 1024**2, 1),
                "peak_rss_mib": round(pmc.PeakWorkingSetSize / 1024**2, 1),
            }
    except Exception:
        pass
    return {"rss_mib": -1.0, "peak_rss_mib": -1.0}


# ---------------------------------------------------------------------------
# Pure deterministic classification & normalization helpers (unit-tested)
# ---------------------------------------------------------------------------
def classify_footwear_category(categories: object) -> tuple[bool, str, str]:
    """Return ``(is_included, reason_or_status, footwear_subcategory)``.

    Strictly category-based (never uses product titles).
    """
    if not categories or not isinstance(categories, list):
        return False, "excluded_missing_categories", ""

    lower_cats = [c.strip().lower() for c in categories if isinstance(c, str) and c.strip()]
    if not lower_cats:
        return False, "excluded_missing_categories", ""

    # Explicitly reject root "Shoe, Jewelry & Watch Accessories"
    if lower_cats[0] == "shoe, jewelry & watch accessories":
        return False, "excluded_root_shoe_jewelry_watch_accessories", ""

    # Skip root "Clothing, Shoes & Jewelry" so it never qualifies a product
    sub_cats = lower_cats[1:] if lower_cats[0] == "clothing, shoes & jewelry" else lower_cats

    # Reject "Shoe, Jewelry & Watch Accessories" branch anywhere before "shoes"
    if "shoe, jewelry & watch accessories" in sub_cats:
        return False, "excluded_branch_shoe_jewelry_watch_accessories", ""

    if "shoes" not in sub_cats:
        return False, "excluded_no_exact_shoes_node", ""

    idx = sub_cats.index("shoes")
    after = sub_cats[idx + 1 :]
    after_joined = " > ".join(after)

    # Explicitly preserve track & field / cross-country running spikes
    is_track_field_running = (
        len(after) >= 2
        and after[0] == "athletic"
        and after[1] == "running"
        and any("track & field" in node for node in after)
    )
    if not is_track_field_running and any(term in after_joined for term in SHOE_ACCESSORY_TERMS):
        return False, "excluded_shoe_care_or_accessory", ""

    if not after:
        sub_label = "(Shoes root)"
    elif after[0] == "athletic" and len(after) >= 2:
        if len(after) >= 3 and after[1] == "running" and "track & field" in after[2]:
            sub_label = f"athletic > running > {after[2]}"
        else:
            sub_label = f"athletic > {after[1]}"
    else:
        sub_label = after[0]

    return True, "included_strict_shoes", sub_label


def normalize_price(price: object) -> tuple[float | None, bool, bool]:
    """Return ``(normalized_price, price_is_zero, price_was_placeholder)``."""
    if price is None:
        return None, False, False
    if isinstance(price, (int, float)) and not isinstance(price, bool):
        pf = float(price)
        if not np.isfinite(pf):
            return None, False, True
        return pf, (pf == 0.0), False
    if isinstance(price, str):
        s = price.strip()
        if not s or s in ("—", "-", "N/A", "null", "None"):
            return None, False, True
        cleaned = s.replace("$", "").replace(",", "")
        try:
            pf = float(cleaned)
            if not np.isfinite(pf):
                return None, False, True
            return pf, (pf == 0.0), False
        except ValueError:
            return None, False, True
    return None, False, True


def compute_keyword_flags(
    title: str | None,
    store: str | None,
    categories: list[str],
) -> dict[str, bool]:
    """Heuristic keyword flags from title/store/categories (NOT verified brand ownership)."""
    t = title or ""
    s = store or ""
    ts = f"{t} {s}"
    sub_cats = [
        c for c in categories if isinstance(c, str) and c.strip().lower() != "clothing, shoes & jewelry"
    ]
    cat_text = " ".join(sub_cats)
    tc = f"{t} {cat_text}"
    return {
        "is_nike": bool(RE_NIKE.search(ts)),
        "is_adidas": bool(RE_ADIDAS.search(ts)),
        "is_running": bool(RE_RUNNING.search(tc)),
        "is_sneaker": bool(RE_SNEAKER.search(tc)),
        "is_sports_athletic": bool(RE_SPORTS_ATHLETIC.search(tc)),
    }


def canonical_review_digest(record: dict) -> bytes:
    """Deterministic SHA-256 digest of the complete canonicalized original JSON record."""
    canonical = orjson.dumps(record, option=orjson.OPT_SORT_KEYS)
    return hashlib.sha256(canonical).digest()


def review_id_from_digest(digest: bytes) -> str:
    """Deterministic 32-hex-char (128-bit) review_id derived from full-record SHA-256."""
    return digest[:16].hex()


def utc_date_fields(ts_ms: int) -> tuple[int, int, str]:
    """Return ``(epoch_days_utc, year_utc, 'YYYY-MM')`` for Unix epoch milliseconds."""
    epoch_days = ts_ms // MS_PER_DAY
    dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
    return epoch_days, dt.year, f"{dt.year:04d}-{dt.month:02d}"


# ---------------------------------------------------------------------------
# Pass 1: Stream metadata -> footwear_metadata.parquet + exact footwear set
# ---------------------------------------------------------------------------
def process_metadata(
    meta_path: Path = config.AMAZON_RAW_META_FILE,
    out_path: Path = config.AMAZON_PROCESSED_META_PARQUET,
    batch_size: int = 50_000,
) -> tuple[set[str], dict]:
    t0 = time.time()
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    if out_path.exists():
        out_path.unlink()

    footwear_asins: set[str] = set()
    exclusion_counts = Counter()
    subcat_counts = Counter()
    flag_counts = Counter()
    scanned = 0
    malformed = 0
    included = 0
    price_null = 0
    price_zero = 0
    price_placeholder = 0
    price_valid_pos = 0
    track_field_included = 0
    missing_title = 0
    missing_store = 0

    buf: dict[str, list] = {f.name: [] for f in METADATA_SCHEMA}
    writer: pq.ParquetWriter | None = None

    def flush_meta() -> None:
        nonlocal writer
        if not buf["parent_asin"]:
            return
        table = pa.Table.from_pydict(buf, schema=METADATA_SCHEMA)
        if writer is None:
            writer = pq.ParquetWriter(
                out_path, METADATA_SCHEMA, compression=config.PARQUET_COMPRESSION
            )
        writer.write_table(table)
        for lst in buf.values():
            lst.clear()

    try:
        with open(meta_path, "rb") as raw:
            with gzip.GzipFile(fileobj=raw, mode="rb") as gz:
                for line in gz:
                    try:
                        rec = orjson.loads(line)
                    except Exception:
                        malformed += 1
                        continue
                    scanned += 1
                    if scanned % 1_000_000 == 0:
                        print(
                            f"  meta: {scanned:,} scanned | {included:,} included "
                            f"({time.time()-t0:.1f}s) mem={get_memory_mib()}",
                            flush=True,
                        )

                    cats = rec.get("categories")
                    ok, reason, subcat = classify_footwear_category(cats)
                    if not ok:
                        exclusion_counts[reason] += 1
                        continue

                    pa_id = rec.get("parent_asin")
                    if not pa_id or not isinstance(pa_id, str):
                        exclusion_counts["excluded_missing_parent_asin"] += 1
                        continue

                    included += 1
                    footwear_asins.add(pa_id)
                    subcat_counts[subcat] += 1
                    if "track & field" in subcat:
                        track_field_included += 1

                    title = rec.get("title")
                    title_clean = title if isinstance(title, str) and title.strip() else None
                    if title_clean is None:
                        missing_title += 1

                    store = rec.get("store")
                    store_clean = store if isinstance(store, str) and store.strip() else None
                    if store_clean is None:
                        missing_store += 1

                    main_cat = rec.get("main_category")
                    main_cat_clean = (
                        main_cat if isinstance(main_cat, str) and main_cat.strip() else None
                    )

                    cats_clean = [str(c) for c in cats if isinstance(c, str)]
                    features_raw = rec.get("features")
                    features_clean = (
                        [str(x) for x in features_raw if x is not None]
                        if isinstance(features_raw, list)
                        else []
                    )

                    price_val, is_zero, was_ph = normalize_price(rec.get("price"))
                    if was_ph:
                        price_placeholder += 1
                    if price_val is None:
                        price_null += 1
                    elif is_zero:
                        price_zero += 1
                    elif price_val > 0:
                        price_valid_pos += 1

                    avg_r = rec.get("average_rating")
                    avg_r_val = float(avg_r) if isinstance(avg_r, (int, float)) else None
                    r_num = rec.get("rating_number")
                    r_num_val = int(r_num) if isinstance(r_num, int) and not isinstance(r_num, bool) else None

                    flags = compute_keyword_flags(title_clean, store_clean, cats_clean)
                    for fk, fv in flags.items():
                        if fv:
                            flag_counts[fk] += 1

                    buf["parent_asin"].append(pa_id)
                    buf["title"].append(title_clean)
                    buf["store"].append(store_clean)
                    buf["main_category"].append(main_cat_clean)
                    buf["categories"].append(cats_clean)
                    buf["footwear_subcategory"].append(subcat)
                    buf["average_rating"].append(avg_r_val)
                    buf["rating_number"].append(r_num_val)
                    buf["price"].append(price_val)
                    buf["price_is_zero"].append(is_zero)
                    buf["price_was_placeholder"].append(was_ph)
                    buf["features"].append(features_clean)
                    buf["is_nike"].append(flags["is_nike"])
                    buf["is_adidas"].append(flags["is_adidas"])
                    buf["is_running"].append(flags["is_running"])
                    buf["is_sneaker"].append(flags["is_sneaker"])
                    buf["is_sports_athletic"].append(flags["is_sports_athletic"])

                    if len(buf["parent_asin"]) >= batch_size:
                        flush_meta()

        flush_meta()
    finally:
        if writer is not None:
            writer.close()

    # Sort deterministically by parent_asin directly in PyArrow (low memory, exact schema)
    tbl = pq.read_table(out_path)
    sort_idx = pc.sort_indices(tbl, sort_keys=[("parent_asin", "ascending")])
    sorted_tbl = tbl.take(sort_idx).cast(METADATA_SCHEMA)
    pq.write_table(sorted_tbl, out_path, compression=config.PARQUET_COMPRESSION)
    del tbl, sort_idx, sorted_tbl

    dt = time.time() - t0
    stats = {
        "elapsed_sec": round(dt, 1),
        "memory": get_memory_mib(),
        "scanned_records": scanned,
        "malformed_records": malformed,
        "included_products": included,
        "excluded_products": scanned - included,
        "track_field_spikes_included": track_field_included,
        "exclusion_counts": dict(sorted(exclusion_counts.items())),
        "subcategory_counts": dict(subcat_counts.most_common()),
        "missing_title_included": missing_title,
        "missing_store_included": missing_store,
        "price_null_total": price_null,
        "price_placeholder_normalized": price_placeholder,
        "price_zero_count": price_zero,
        "price_valid_positive_count": price_valid_pos,
        "keyword_flag_counts": dict(sorted(flag_counts.items())),
        "output_bytes": out_path.stat().st_size,
    }
    print(f"Pass 1 (metadata) COMPLETE: {included:,} included in {dt:.1f}s mem={stats['memory']}", flush=True)
    return footwear_asins, stats


# ---------------------------------------------------------------------------
# Pass 2: Stream reviews -> analytics + text Parquet (exact SHA-256 dedup)
# ---------------------------------------------------------------------------
def process_reviews(
    footwear_asins: set[str],
    reviews_path: Path = config.AMAZON_RAW_REVIEWS_FILE,
    analytics_out: Path = config.AMAZON_PROCESSED_REVIEWS_ANALYTICS_PARQUET,
    text_out: Path = config.AMAZON_PROCESSED_REVIEWS_TEXT_PARQUET,
    batch_size: int = 100_000,
) -> dict:
    t0 = time.time()
    analytics_out = Path(analytics_out)
    text_out = Path(text_out)
    analytics_out.parent.mkdir(parents=True, exist_ok=True)
    text_out.parent.mkdir(parents=True, exist_ok=True)
    for p in (analytics_out, text_out):
        if p.exists():
            p.unlink()

    seen_digests: set[bytes] = set()
    seen_review_ids: set[str] = set()
    scanned = 0
    malformed = 0
    matched_asin_any_year = 0
    matched_in_window_raw = 0
    exact_dups_removed = 0
    retained = 0
    review_id_collisions = 0
    empty_text_count = 0
    null_text_count = 0
    empty_title_count = 0
    null_title_count = 0
    neg_helpful_count = 0
    has_images_count = 0
    verified_true_count = 0
    rating_dist = Counter()
    min_ts_ms = None
    max_ts_ms = None
    after_2023_count = 0

    an_buf: dict[str, list] = {f.name: [] for f in REVIEWS_ANALYTICS_SCHEMA}
    tx_buf: dict[str, list] = {f.name: [] for f in REVIEWS_TEXT_SCHEMA}
    an_writer: pq.ParquetWriter | None = None
    tx_writer: pq.ParquetWriter | None = None

    def flush_reviews() -> None:
        nonlocal an_writer, tx_writer
        if not an_buf["review_id"]:
            return
        an_tbl = pa.Table.from_pydict(an_buf, schema=REVIEWS_ANALYTICS_SCHEMA)
        tx_tbl = pa.Table.from_pydict(tx_buf, schema=REVIEWS_TEXT_SCHEMA)
        if an_writer is None:
            an_writer = pq.ParquetWriter(
                analytics_out, REVIEWS_ANALYTICS_SCHEMA, compression=config.PARQUET_COMPRESSION
            )
            tx_writer = pq.ParquetWriter(
                text_out, REVIEWS_TEXT_SCHEMA, compression=config.PARQUET_COMPRESSION
            )
        an_writer.write_table(an_tbl)
        tx_writer.write_table(tx_tbl)
        for lst in an_buf.values():
            lst.clear()
        for lst in tx_buf.values():
            lst.clear()

    try:
        with open(reviews_path, "rb") as raw:
            with gzip.GzipFile(fileobj=raw, mode="rb") as gz:
                for line in gz:
                    try:
                        rec = orjson.loads(line)
                    except Exception:
                        malformed += 1
                        continue
                    scanned += 1
                    if scanned % 5_000_000 == 0:
                        print(
                            f"  reviews: {scanned:,} scanned | {retained:,} retained | "
                            f"{exact_dups_removed:,} exact dups ({time.time()-t0:.1f}s) "
                            f"mem={get_memory_mib()}",
                            flush=True,
                        )

                    pa_id = rec.get("parent_asin")
                    if pa_id not in footwear_asins:
                        continue
                    matched_asin_any_year += 1

                    ts_ms = rec.get("timestamp")
                    if not isinstance(ts_ms, int) or isinstance(ts_ms, bool):
                        continue
                    if ts_ms < START_2021_MS:
                        continue
                    if ts_ms >= END_2023_EXCL_MS:
                        after_2023_count += 1
                        continue

                    matched_in_window_raw += 1

                    # Exact canonical full-record SHA-256 deduplication
                    digest = canonical_review_digest(rec)
                    if digest in seen_digests:
                        exact_dups_removed += 1
                        continue
                    seen_digests.add(digest)

                    rid = review_id_from_digest(digest)
                    if rid in seen_review_ids:
                        review_id_collisions += 1
                        raise RuntimeError(f"Unexpected 128-bit review_id collision: {rid}")
                    seen_review_ids.add(rid)

                    retained += 1
                    if min_ts_ms is None or ts_ms < min_ts_ms:
                        min_ts_ms = ts_ms
                    if max_ts_ms is None or ts_ms > max_ts_ms:
                        max_ts_ms = ts_ms

                    epoch_days, yr, ym = utc_date_fields(ts_ms)

                    rating = float(rec.get("rating"))
                    rating_dist[str(rating)] += 1

                    hv = int(rec.get("helpful_vote", 0))
                    is_neg_hv = hv < 0
                    if is_neg_hv:
                        neg_helpful_count += 1

                    vp = bool(rec.get("verified_purchase", False))
                    if vp:
                        verified_true_count += 1

                    has_img = bool(rec.get("images"))
                    if has_img:
                        has_images_count += 1

                    title_raw = rec.get("title")
                    if title_raw is None:
                        null_title_count += 1
                        title_str = None
                    else:
                        title_str = str(title_raw)
                        if not title_str.strip():
                            empty_title_count += 1

                    text_raw = rec.get("text")
                    if text_raw is None:
                        null_text_count += 1
                        text_str = None
                        has_text = False
                    else:
                        text_str = str(text_raw)
                        has_text = bool(text_str.strip())
                        if not has_text:
                            empty_text_count += 1

                    an_buf["review_id"].append(rid)
                    an_buf["parent_asin"].append(pa_id)
                    an_buf["asin"].append(str(rec.get("asin", "")))
                    an_buf["user_id"].append(str(rec.get("user_id", "")))
                    an_buf["review_date"].append(epoch_days)
                    an_buf["review_year"].append(yr)
                    an_buf["review_month"].append(ym)
                    an_buf["rating"].append(rating)
                    an_buf["helpful_vote"].append(hv)
                    an_buf["verified_purchase"].append(vp)
                    an_buf["has_review_text"].append(has_text)
                    an_buf["has_images"].append(has_img)
                    an_buf["is_negative_helpful_vote"].append(is_neg_hv)
                    an_buf["is_partial_period"].append(ym == PARTIAL_MONTH_STR)

                    tx_buf["review_id"].append(rid)
                    tx_buf["parent_asin"].append(pa_id)
                    tx_buf["review_date"].append(epoch_days)
                    tx_buf["title"].append(title_str)
                    tx_buf["text"].append(text_str)

                    if len(an_buf["review_id"]) >= batch_size:
                        flush_reviews()

        flush_reviews()
    finally:
        if an_writer is not None:
            an_writer.close()
        if tx_writer is not None:
            tx_writer.close()

    del seen_digests, seen_review_ids

    # Deterministic final sort by (review_date, review_id) directly in PyArrow
    an_tbl = pq.read_table(analytics_out)
    an_idx = pc.sort_indices(
        an_tbl, sort_keys=[("review_date", "ascending"), ("review_id", "ascending")]
    )
    pq.write_table(
        an_tbl.take(an_idx).cast(REVIEWS_ANALYTICS_SCHEMA),
        analytics_out,
        compression=config.PARQUET_COMPRESSION,
    )
    del an_tbl, an_idx

    tx_tbl = pq.read_table(text_out)
    tx_idx = pc.sort_indices(
        tx_tbl, sort_keys=[("review_date", "ascending"), ("review_id", "ascending")]
    )
    pq.write_table(
        tx_tbl.take(tx_idx).cast(REVIEWS_TEXT_SCHEMA),
        text_out,
        compression=config.PARQUET_COMPRESSION,
    )
    del tx_tbl, tx_idx

    dt = time.time() - t0
    stats = {
        "elapsed_sec": round(dt, 1),
        "memory": get_memory_mib(),
        "scanned_records": scanned,
        "malformed_records": malformed,
        "matched_footwear_any_year": matched_asin_any_year,
        "matched_in_2021_2023_before_dedup": matched_in_window_raw,
        "after_2023_count": after_2023_count,
        "exact_duplicate_reviews_removed": exact_dups_removed,
        "retained_reviews": retained,
        "review_id_collisions": review_id_collisions,
        "empty_text_count": empty_text_count,
        "null_text_count": null_text_count,
        "empty_title_count": empty_title_count,
        "null_title_count": null_title_count,
        "negative_helpful_vote_count": neg_helpful_count,
        "has_images_count": has_images_count,
        "verified_purchase_true": verified_true_count,
        "verified_purchase_false": retained - verified_true_count,
        "rating_distribution": dict(sorted(rating_dist.items())),
        "min_ts_ms": min_ts_ms,
        "min_ts_utc": (
            datetime.fromtimestamp(min_ts_ms / 1000.0, tz=timezone.utc).strftime(
                "%Y-%m-%d %H:%M:%S.%f"
            )[:-3]
            + " UTC"
            if min_ts_ms is not None
            else None
        ),
        "max_ts_ms": max_ts_ms,
        "max_ts_utc": (
            datetime.fromtimestamp(max_ts_ms / 1000.0, tz=timezone.utc).strftime(
                "%Y-%m-%d %H:%M:%S.%f"
            )[:-3]
            + " UTC"
            if max_ts_ms is not None
            else None
        ),
        "analytics_bytes": analytics_out.stat().st_size,
        "text_bytes": text_out.stat().st_size,
    }
    print(
        f"Pass 2 (reviews) COMPLETE: {retained:,} retained ({exact_dups_removed:,} exact dups removed) "
        f"in {dt:.1f}s mem={stats['memory']}",
        flush=True,
    )
    return stats


# ---------------------------------------------------------------------------
# Aggregate tables: monthly trends & product summary
# ---------------------------------------------------------------------------
def build_monthly_trends(an_df: pd.DataFrame) -> pd.DataFrame:
    df = an_df.copy()
    df["empty_text"] = (~df["has_review_text"]).astype("int32")
    df["vp_int"] = df["verified_purchase"].astype("int32")
    agg = (
        df.groupby(["review_month", "review_year"], sort=True)
        .agg(
            review_count=("review_id", "count"),
            distinct_product_count=("parent_asin", "nunique"),
            average_rating=("rating", "mean"),
            verified_purchase_count=("vp_int", "sum"),
            helpful_vote_total=("helpful_vote", "sum"),
            empty_text_count=("empty_text", "sum"),
        )
        .reset_index()
    )
    agg["average_rating"] = agg["average_rating"].round(4)
    agg["is_partial_month"] = agg["review_month"] == PARTIAL_MONTH_STR
    agg["is_partial_year"] = agg["review_year"] == PARTIAL_YEAR_INT
    return agg[
        [
            "review_month",
            "review_year",
            "review_count",
            "distinct_product_count",
            "average_rating",
            "verified_purchase_count",
            "helpful_vote_total",
            "empty_text_count",
            "is_partial_month",
            "is_partial_year",
        ]
    ].sort_values("review_month", kind="mergesort").reset_index(drop=True)


def build_product_summary(an_df: pd.DataFrame) -> pd.DataFrame:
    df = an_df[
        ["parent_asin", "review_id", "rating", "verified_purchase", "helpful_vote", "review_date"]
    ].copy()
    df["vp_int"] = df["verified_purchase"].astype("int32")
    df["r1"] = (df["rating"] == 1.0).astype("int32")
    df["r2"] = (df["rating"] == 2.0).astype("int32")
    df["r3"] = (df["rating"] == 3.0).astype("int32")
    df["r4"] = (df["rating"] == 4.0).astype("int32")
    df["r5"] = (df["rating"] == 5.0).astype("int32")

    agg = (
        df.groupby("parent_asin", sort=True)
        .agg(
            review_count=("review_id", "count"),
            average_rating=("rating", "mean"),
            rating_1_count=("r1", "sum"),
            rating_2_count=("r2", "sum"),
            rating_3_count=("r3", "sum"),
            rating_4_count=("r4", "sum"),
            rating_5_count=("r5", "sum"),
            verified_purchase_count=("vp_int", "sum"),
            helpful_vote_total=("helpful_vote", "sum"),
            first_review_date=("review_date", "min"),
            last_review_date=("review_date", "max"),
        )
        .reset_index()
    )
    agg["average_rating"] = agg["average_rating"].round(4)
    return agg.sort_values("parent_asin", kind="mergesort").reset_index(drop=True)


def main() -> None:
    t_all = time.time()
    tmp_dir = config.configure_session_temp_dir()
    print(f"Session temp directory verified writable: {tmp_dir}", flush=True)

    footwear_asins, meta_stats = process_metadata()
    rev_stats = process_reviews(footwear_asins)
    del footwear_asins

    an_df = pq.read_table(config.AMAZON_PROCESSED_REVIEWS_ANALYTICS_PARQUET).to_pandas()

    monthly_df = build_monthly_trends(an_df)
    pq.write_table(
        pa.Table.from_pandas(monthly_df, schema=MONTHLY_TRENDS_SCHEMA, preserve_index=False),
        config.AMAZON_PROCESSED_MONTHLY_TRENDS_PARQUET,
        compression=config.PARQUET_COMPRESSION,
    )

    product_df = build_product_summary(an_df)
    pq.write_table(
        pa.Table.from_pandas(product_df, schema=PRODUCT_SUMMARY_SCHEMA, preserve_index=False),
        config.AMAZON_PROCESSED_PRODUCT_SUMMARY_PARQUET,
        compression=config.PARQUET_COMPRESSION,
    )

    summary = {
        "completed_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "total_elapsed_sec": round(time.time() - t_all, 1),
        "final_memory": get_memory_mib(),
        "metadata": meta_stats,
        "reviews": rev_stats,
        "aggregates": {
            "monthly_trends_rows": len(monthly_df),
            "monthly_trends_bytes": config.AMAZON_PROCESSED_MONTHLY_TRENDS_PARQUET.stat().st_size,
            "product_summary_rows": len(product_df),
            "product_summary_bytes": config.AMAZON_PROCESSED_PRODUCT_SUMMARY_PARQUET.stat().st_size,
        },
    }
    stats_path = tmp_dir / "amz_phase2_stats.json"
    with open(stats_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    print(f"ALL DONE in {summary['total_elapsed_sec']}s | stats={stats_path}", flush=True)


if __name__ == "__main__":
    main()
