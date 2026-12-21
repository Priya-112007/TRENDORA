# TRENDORA — Technical Project Summary

> **BEYOND THE HYPE. INTO THE DEMAND.**

**Repository:** https://github.com/Priya-112007/TRENDORA  
**Snapshot Date:** 2026-12-21  
**Current Phase:** Data engineering, automated processing tests, SQL Server 2025 architecture, and DDL table creation complete (**0 rows loaded**; ETL loading, BI views, non-clustered indexes, Power BI dashboards, and trend modelling pending).

---

## 1. Project Overview

**TRENDORA** is a consumer-attention and emerging-market-intelligence data engineering and analytics portfolio project examining how **observable** online signals evolve across three independent public datasets:

1. **Google Trends** — relative web search interest for five footwear queries (`2021-12` – `2026-12`).
2. **RetailRocket** — historical clickstream funnel events (`view`, `addtocart`, `transaction`) and item/category snapshots (`2015-05` – `2015-09`).
3. **Amazon Reviews 2023 (UCSD)** — verified and unverified post-purchase consumer reviews, ratings, helpful votes, and product metadata for strict `Shoes` products (`2021-01` – `2023-09`).

### Conceptual Inspiration & Epistemological Guardrail
The project draws conceptual inspiration from the **frequency illusion (Baader–Meinhof phenomenon)** and collective attention dynamics—where repeated exposure can heighten perceived salience—to motivate studying repeat views, search momentum, and review velocity. **Crucial caveat:** Public behavioral datasets measure *observable online actions* (queries, clicks, reviews), **not** conscious noticing, psychological attention, total sales, or causal influence. No cross-dataset claim of causation or unified consumer journey is made.

---

## 2. Technology Stack

| Layer | Technology / Package | Version / Detail |
| --- | --- | --- |
| Language & Runtime | Python | `3.12.3` (64-bit, Windows 11) |
| Core Data Libraries | `pandas`, `numpy`, `python-dateutil`, `pyarrow` | `requirements.txt` (`pandas 3.0.6`, `numpy 2.5.3`, `pyarrow 25.0.1` verified installed) |
| Fast JSON Streaming | `orjson` *(used locally for Amazon 10.39 GiB `.jsonl.gz` streaming)* | Pre-installed in local environment (not yet pinned in `requirements.txt`) |
| Storage Format | Apache Parquet (`snappy` compression, explicit PyArrow schemas) | `date32[day]`, `timestamp[ms, tz=UTC]`, UTF-8 `string` (zero `large_string`) |
| Relational Warehouse | **Microsoft SQL Server 2025 RTM** (`Standard Developer Edition (64-bit)`) | `17.0.1000.7`, compat level `170`, collation `SQL_Latin1_General_CP1_CI_AS`, `FULL` recovery |
| Connectivity | Windows Authentication; `ODBC Driver 17 & 18 for SQL Server` installed | `pyodbc`/`sqlcmd`/`bcp` not yet installed; DDL executed via PowerShell `.NET System.Data.SqlClient` |
| Testing | Python built-in `unittest` | `39 / 39` processing tests passing |
| Planned Visualization | Microsoft Power BI *(pending)* | Consuming lean `bi.vw_*` views and star-schema aggregates |

---

## 3. Dataset Documentation & Coverage

### 3.1 Temporal Coverage & Non-Overlap

| Dataset | Verified Date Range (UTC) | Granularity | Raw Size | Overlap Notes |
| --- | --- | --- | ---: | --- |
| **Google Trends** (5 CSVs) | `2021-12-01` – `2026-12-01` *(pinned export: `2026-12-20`)* | Monthly (`61` months) | `4,985` B | `2026-12-01` is incomplete. **No overlap** with RetailRocket (>6 yr gap). |
| **RetailRocket** (4 CSVs) | `2015-05-03 03:00:04.384` – `2015-09-18 02:59:47.788` | Event-level (`138.0` days) | `941.75 MiB` | **2015-only**, misses Q4 holiday seasonality. **Cannot** be joined or correlated with Google Trends. |
| **Amazon Reviews 2023** *(full archive)* | `1998-07-11 03:53:44` – `2023-09-13 01:01:34.664` | Review-level | `10.39 GiB` (`.gz`) | **Target processed subset:** `2021-01-01` – `2023-09-12 19:32:16` (`33` months). Partial overlap with Google Trends (`2021-12` – `2023-08` complete months) is **descriptive only**—no entity-level linkage. |

No single period overlaps all three datasets. **Zero cross-dataset entity joins exist.**

### 3.2 Source-by-Source Processed Outputs (`16` Core Parquet Files — `18,483,997` Total Rows)

#### Google Trends (`datasets/processed/google_trends/` — `310` rows)
- **Inputs (read-only):** `Adidas Shoes_interest.csv.csv`, `nike_shoes_interest.csv.csv`, `Running Shoes_interest.csv.csv`, `Sneakers_interest.csv.csv`, `Sports Shoes_interest.csv.csv` (double `.csv.csv` raw extensions preserved unmodified).
- **Outputs:**
  - `google_trends_monthly.parquet` (**`305`** rows × `12` cols, `8,241` B) — grain: `(date, keyword_slug)`. Original `interest_index` preserved unmodified; `mom_pct_change` (`10` nulls) and `yoy_pct_change` (`65` nulls) masked to `NULL` on partial `2026-12-01` and computed with zero-denominator protection (`safe_pct_change`).
  - `google_trends_keywords.parquet` (**`5`** rows × `15` cols, `5,822` B) — grain: `keyword_slug`. Holds retrospective metadata (`series_min`, `series_max`, `peak_date`, `peak_interest_index`, `peak_is_partial_month`, `export_date`, `normalization_warning`) **strictly off the fact table** to prevent lookahead leakage.
  - `samples/google_trends_monthly_sample.csv` (`15` rows, `1,642` B) — isolated under `samples/` so Power BI folder imports never ingest it accidentally.
- **Peak timing summary:** `Adidas Shoes` (min `58`, peak `2023-01-01`), `Nike Shoes` (min `54`, peak `2023-01-01`), `Sneakers` (min `31`, peak `2025-03-01`), **`Running Shoes` (min `30`, peak `2026-12-01` — partial month!)**, **`Sports Shoes` (min `49`, peak `2026-12-01` — partial month!)**.

#### RetailRocket (`datasets/processed/retailrocket/` — `8,507,290` rows, `~115.46 MiB` vs. `941.75 MiB` raw)
- **Inputs (read-only):** `category_tree.csv` (`1,669` categories, `25` roots, `0` cycles, max depth `5`), `events.csv` (`2,756,101` rows), `item_properties_part1.csv` (`10,999,999` rows), `item_properties_part2.csv` (`9,275,903` rows).
- **Outputs (9 Snappy Parquet tables):**
  - `fact_events.parquet` (**`2,755,641`** rows × `8` cols, `62.7 MB`) — exact dedup removed **`460`** full-row duplicates (`94` `view`, `366` `addtocart`, `0` `transaction`). Preserved counts: `view` **`2,664,218`**, `addtocart` **`68,966`**, `transaction` **`22,457`**, `17,672` distinct `transactionid`s (preserved all `123` duplicate `(transactionid, itemid)` pairs / `134` extra rows).
  - `item_category_snapshots.parquet` (**`788,214`** rows × `5` cols, `3.9 MB`) & `item_available_snapshots.parquet` (**`1,503,639`** rows × `5` cols, `4.3 MB`) — `2,291,853` rows retained from `20,275,902` raw property rows (`88.7%` reduction); `18` identical Sunday snapshots (`2015-05-10` – `2015-09-13`, missing week `2015-06-21` **not invented**); `0` duplicate `(itemid, snapshot_timestamp_ms)` keys.
  - `dim_category.parquet` (**`1,670`** rows × `12` cols, `50 KB`) — `1,669` real categories (`level_0`–`level_5`, numeric `path_str`, no invented names) + reserved Unknown (`categoryid = -1`, `depth = -1`).
  - `dim_item.parquet` (**`466,868`** rows × `9` cols, `3.8 MB`) — `417,053` in `item_properties` + `49,815` event-only items; descriptive *latest* snapshot only (`23,352` changed category, `67,001` changed availability).
  - `fact_event_state_history.parquet` (**`2,755,641`** rows × `9` cols, `43.7 MB`) — 1:1 vertical split of `fact_events` using strict **backward as-of join** (`snapshot_ts <= event_ts <= global_last_snapshot_ms`, **0 future leakage**, no silent forward-fill past `2015-09-13 03:00:00 UTC`):
    - `categoryid`: `known_at_event_time` **`2,028,209`** (`73.60%`) · `unknown_before_first_snapshot` **`401,291`** (`14.56%`) · `unavailable_item_metadata` **`255,576`** (`9.27%`) · `after_last_snapshot` **`70,565`** (`2.56%`)
    - `available`: `known_at_event_time` **`2,153,325`** (`78.14%`) · `unknown_before_first_snapshot` **`276,175`** (`10.02%`) · `unavailable_item_metadata` **`255,576`** (`9.27%`) · `after_last_snapshot` **`70,565`** (`2.56%`)
  - `fact_daily_funnel.parquet` (**`417`** rows × `6` cols, `9.3 KB`) — grain: `(event_date, event_type)`.
  - `fact_daily_sequential.parquet` (**`139`** rows × `11` cols, `11.5 KB`) — grain: `event_date`. Sequential columns are **daily counts of events on `event_date`** whose prior matching event was evaluated **globally across the full 138-day history** (not global totals repeated per day). Aggregate ratios (`agg_ratio_*`) kept strictly separate from sequential counts: `carts_with_prior_view` = **`50,084`**, `tx_events_with_prior_view` = **`19,824`**, `tx_events_with_prior_cart` = **`20,005`**, `tx_events_with_prior_view_and_cart` = **`18,030`**.
  - `fact_item_funnel.parquet` (**`235,061`** rows × `17` cols, `2.6 MB`) — grain: `itemid`. Deduplicated `repeat_view_pairs` sum = **`306,548`** (`44` fewer than raw `306,592` because duplicate views were removed).

#### Amazon Reviews 2023 — Strict `Shoes` (`datasets/processed/amazon_reviews/` — `9,976,397` rows, `1,008.76 MiB`)
- **Full-archive audit (`73,251,827` records streamed, `0` malformed):** `7,218,481` metadata products (`0` duplicate `parent_asin`, `0` missing `categories`, `0` non-null `bought_together`, **`79.55%` `price` NULL** + `0.24%` `"—"` string) and `66,033,346` reviews (**`100.0000%` `parent_asin` match rate**, `63.65%` 5-star, `94.16%` verified purchase).
- **Deterministic category filter:** Strict `"Shoes"` node (excluding root `"Clothing, Shoes & Jewelry"` qualification, `"Shoe, Jewelry & Watch Accessories"` [`59,925` excluded products], care/inserts/accessories, and ambiguous non-Shoes branches like `Boot Shop` / `flat front`), while explicitly **preserving `2,496` `athletic > running > track & field & cross country` spike products**.
  - Included products: **`1,689,680`** (`48` subcategory labels; `5,528,801` excluded).
  - Heuristic keyword flags (NOT verified brand ownership): `is_sports_athletic` (`352,967`), `is_sneaker` (`305,589`), `is_running` (`173,359`), `is_nike` (`59,559`), `is_adidas` (`47,671`).
- **2021–2023 filtering & canonical deduplication:** `4,006,380` matched in-window → **`44,255` exact canonical full-record SHA-256 duplicates removed (`1.10%`)** → **`3,962,125` retained unique reviews** (`0` 128-bit `review_id` collisions; **`362,434`** distinct reviewed `parent_asin`s; `1,327,246` catalog products have no 2021–2023 reviews).
  - Yearly counts: `2021` **`1,745,584`** · `2022` **`1,607,138`** · partial `2023` **`609,403`** (`2023-09`: `1,369` reviews, `is_partial_month = True`, `is_partial_year = True`).
  - Ratings: `1.0` (`442,329`, `11.16%`), `2.0` (`247,887`, `6.26%`), `3.0` (`348,596`, `8.80%`), `4.0` (`466,135`, `11.76%`), `5.0` (`2,457,178`, `62.02%`).
  - Verified purchase: `3,703,856` `True` (`93.48%`), `258,269` `False` (`6.52%`).
  - Quality flags preserved: `14,889` empty/whitespace review texts (`0.38%`), `1` empty title, **`1` negative `helpful_vote` (`-1`, `review_id = 15de3e02dc3c8b2b5f96581688108d0d`)**, `994` `"—"` price placeholders normalized to `NULL`, `1` zero-price product flagged (`price_is_zero = True`).
- **Outputs (5 Snappy Parquet tables):**
  - `footwear_metadata.parquet` (**`1,689,680`** rows × `17` cols, `174.81 MiB`)
  - `footwear_reviews_analytics_2021_2023.parquet` (**`3,962,125`** rows × `14` cols, `286.06 MiB`) — no raw text or images
  - `footwear_reviews_text_2021_2023.parquet` (**`3,962,125`** rows × `5` cols, `542.02 MiB`) — exact 1:1 ordered `review_id` match
  - `footwear_monthly_trends.parquet` (**`33`** rows × `10` cols, `7.63 KiB`)
  - `footwear_product_summary.parquet` (**`362,434`** rows × `12` cols, `5.87 MiB`)

---

## 4. Data Engineering Highlights

- **Immutable raw inputs:** All original downloads under `datasets/raw/` remain untouched (including raw Google Trends `.csv.csv` filenames).
- **Session-local temp storage:** All Python pipelines call `config.configure_session_temp_dir()` pointing `TEMP`/`TMP`/`TMPDIR` to `D:\All_Projects\TRENDORA\.tmp` strictly per process (never altering global Windows environment variables). `.tmp/` is cleaned after every run.
- **Memory-efficient streaming:** RetailRocket property extraction streamed `20.28M` rows via `csv.reader`; Amazon metadata (`3.77 GiB`) and reviews (`6.62 GiB`) streamed via `gzip.GzipFile` + `orjson.loads` (`535.5s` total wall time, `3,209.0 MiB` peak RSS), sorted directly in PyArrow via `sort_indices` + `take`.
- **Reconciliation rigor:**
  - RetailRocket final read-only reconciliation proved **0 unexplained rows** across audit vs. processing boundary definitions (`78,581 − 15 dups − 8,001 unavailable = 70,565`; global `< 2015-05-10` `137,193` vs. per-item `401,291`/`276,175`).
  - Amazon final read-only review proved **0 unexplained numerical discrepancies**, lossless `DECIMAL(10,2)` price (`max 6,773.95`, rounding err `0.0`) and `DECIMAL(2,1)` rating (`{1.0..5.0}`), exact `review_id` parity, and `0` accessory/`Boot Shop`/`flat front` leakage.

---

## 5. Important Dataset Caveats & Analytical Guardrails

1. **Google Trends independent normalization:** Every keyword CSV peaks at `100` independently; **never compare raw `interest_index` values across keywords** as absolute volume or sum them in Power BI (`Do Not Summarize` / single-keyword DAX context required).
2. **Google Trends partial December 2026:** Flagged via pinned `GOOGLE_TRENDS_EXPORT_DATE = 2026-12-20`. MoM/YoY are `NULL` for `2026-12-01`. Because Google Trends scales over the entire export window, the partial-month peak for `Running Shoes` and `Sports Shoes` may influence retrospective scaling of earlier observations.
3. **RetailRocket 2015-only & anonymized:** Covers `138` days (May–Sep 2015), lacks product names/brands/categories/prices/revenue/GMV, has a missing snapshot week (`2015-06-21`), and has **`2` orders spanning UTC midnight** (`transactionid` **`14083`** and **`14550`** → daily distinct sum `17,674` vs. global distinct `17,672`; always use `DISTINCTCOUNT` across multi-day windows).
4. **RetailRocket funnel distinctions:** Aggregate ratios (`agg_ratio_*`) are **not** conversion probabilities; `27.38%` of carts lack a prior view and `10.92%` of transactions lack a prior cart.
5. **Amazon reviews ≠ sales or demand:** Reviews are lagging, positivity-skewed (`62.02%` 5-star) post-purchase feedback proxies.
6. **Amazon partial 2023 & `is_partial_period` ambiguity:** Data ends `2023-09-12 19:32:16 UTC`. Source `is_partial_period` in `amz.fact_reviews_analytics` flags **only `2023-09`** (`1,369` rows), **not** all of `2023` (`609,403` rows). Do not compare raw 2023 totals to full years 2021/2022.
7. **Amazon `price` sparsity:** `92.02%` missing for strict `Shoes` products — unsuitable as a primary KPI.
8. **Amazon empty review text:** `14,889` empty/whitespace texts remain in both analytics (`has_review_text = 0`) and text tables for 1:1 parity; **future NLP/sentiment pipelines must filter `TRIM(text) <> ''` or `has_review_text = 1`**.

---

## 6. SQL Data Warehouse Architecture (`TRENDORA_DW`)

- **Database:** `TRENDORA_DW` on **Microsoft SQL Server 2025 Developer Edition** (`D:\SQLServer\Data\TRENDORA_DW.mdf`, `D:\SQLServer\Logs\TRENDORA_DW_log.ldf`, 8-file `tempdb` on `D:\SQLServer\TempDB\`, collation `SQL_Latin1_General_CP1_CI_AS`).
- **Six schemas:** `shared`, `gt`, `rr`, `amz`, `bi`, `meta`.
- **17 approved tables implemented** (`0` cross-dataset entity FKs; `0` analytical fact-to-fact relationships; only two 1:1 PK→PK vertical splits: `rr.fact_event_state_history → rr.fact_events` and `amz.footwear_reviews_text → amz.fact_reviews_analytics`):
  - **`shared` (1):** `shared.dim_date` (`2015-01-01` – `2026-12-31`, `4,383` planned rows; **not yet populated**; role-playing `DimDate_GT`, `DimDate_RR`, `DimDate_AMZ` in Power BI).
  - **`gt` (2):** `gt.keywords`, `gt.fact_monthly`.
  - **`rr` (9):** `rr.dim_category` (`depth SMALLINT` for `-1` Unknown), `rr.dim_item`, `rr.item_category_snapshots`, `rr.item_available_snapshots`, `rr.fact_events`, `rr.fact_event_state_history`, `rr.fact_daily_funnel`, `rr.fact_daily_sequential`, `rr.fact_item_funnel`.
  - **`amz` (5):** `amz.footwear_metadata` (`categories → categories_json NVARCHAR(400)`, `features` deferred), `amz.fact_reviews_analytics`, `amz.footwear_reviews_text` (`NVARCHAR(256)` `title`, `NVARCHAR(MAX)` `[text]`), `amz.fact_monthly_trends`, `amz.fact_product_summary`.
- **Documented FK exceptions:** No hard FK on `rr.dim_item.latest_categoryid` or `rr.item_category_snapshots.categoryid` (30 catalog-only category IDs absent from `category_tree.csv`). Hard FK **is** enforced on `rr.fact_event_state_history.categoryid_at_event` (0 unmapped).
- **Verified Unicode & encoding widths (measured on 100% of rows):** All `CHAR`/`VARCHAR` columns verified 100% ASCII-only; Unicode columns use `NVARCHAR` (`metadata.title NVARCHAR(2000)` [max `1,633`], `metadata.store NVARCHAR(800)` [max `722`], `reviews_text.title NVARCHAR(256)` [max `135` UTF-16 / `200` UTF-8 B], `reviews_text.text NVARCHAR(MAX)` [max `12,766` UTF-16 / `12,803` UTF-8 B]).
- **Deferred objects (not yet created):** Non-clustered indexes (apply post-load), `bi.vw_*` views (`bi.vw_amz_reviewed_products`, `bi.vw_amz_reviews_analytics`, `bi.vw_amz_monthly_trends` exposing physical `review_month_start DATE`, optional `bi.vw_rr_events`), optional 1NF `amz.product_categories` (`7.56M`) & `amz.product_features` (`7.65M`), and `meta.pipeline_load_log`.
- **Storage caveat:** `PAGE` compression is enabled on the 7 largest clustered PKs, but **does not compress off-row / LOB `NVARCHAR(MAX)` values**; benchmark `100k–250k` rows of `amz.footwear_reviews_text` during ETL before finalizing storage.

---

## 7. SQL Server DDL Implementation Status

Four modular, safely rerunnable (`IF OBJECT_ID(...) IS NULL`) scripts were hardened (all 4 `YYYY-MM` `CHECK` constraints tightened to strictly allow months `01`–`12`), executed in sequence (`01 → 02 → 03 → 04`), and verified with **0 errors**:

| Script | Schema | Tables Created | PK | UQ | FK | CHECK |
| --- | :---: | ---: | ---: | ---: | ---: | ---: |
| `sql/01_create_shared_tables.sql` | `shared` | 1 | 1 | 1 | 0 | 8 |
| `sql/02_create_gt_tables.sql` | `gt` | 2 | 2 | 1 | 2 | 7 |
| `sql/03_create_rr_tables.sql` | `rr` | 9 | 9 | 0 | 11 | 15 |
| `sql/04_create_amz_tables.sql` | `amz` | 5 | 5 | 0 | 5 | 10 |
| **Total Verified in `TRENDORA_DW`** | **6 schemas** | **`17`** | **`17`** | **`2`** | **`18`** | **`40`** |

- **Current database state:** `TRENDORA_DW` is `ONLINE` (`FULL` recovery unchanged), **`0` views**, **`0` extra non-PK/UQ indexes**, and **`0` data rows across all 17 tables**.
- **ETL loading, BI views, indexes, and Power BI dashboards have NOT started yet.**

---

## 8. Testing & Validation Summary

Automated Python `unittest` suites verify the **data-processing pipelines** (Parquet outputs, business rules, schemas, reproducibility — **not** SQL database loading, which has not yet occurred):

| Test Suite | Tests | Result | Key Verifications |
| --- | ---: | :---: | --- |
| `tests/test_google_trends.py` | 16 | **16 / 16 PASS** | Pinned export date reproducibility, 305-row full MoM/YoY check, partial Dec 2026 nulling, zero-denominator guard, `date32`/UTF-8 `string` schema, no lookahead columns in fact table, `samples/` separation |
| `tests/test_retailrocket.py` | 12 | **12 / 12 PASS** | Exact 460-row dedup, 18 Sunday snapshots (no `2015-06-21`), hierarchy & Unknown `-1`, backward as-of zero future leakage, no forward-fill after `2015-09-13`, global sequence determinism, `306,548` repeat-view pairs |
| `tests/test_amazon_reviews.py` | 11 | **11 / 11 PASS** | Strict `Shoes` whitelist & `2,496` track & field spikes, zero SJWA/accessory/Boot Shop/flat-front leakage, canonical SHA-256 dedup, 1:1 `review_id` parity, empty text & `-1` helpful vote preservation, partial `2023-09`/year `2023` flags |
| **Total** | **`39`** | **`39 / 39 PASS`** | Processing pipelines verified; SQL ETL tests pending |

---

## 9. Current Project Status

| Phase | Status |
| --- | :---: |
| Phase 0 — Project setup & raw dataset inspection tooling | **Complete** |
| Phase 1 — Preliminary inspection & date compatibility check | **Complete** |
| Phase 2A — Google Trends pipeline, quality review & remediation | **Complete (`16/16` tests)** |
| Phase 2B — RetailRocket audit, processing & final reconciliation | **Complete (`12/12` tests)** |
| Phase 2C — Amazon Reviews full audit, Phase 2 processing & quality review | **Complete (`11/11` tests)** |
| Phase 3 — SQL Server warehouse architecture design & validation | **Complete** |
| Phase 4 — SQL Server 2025 DDL implementation, hardening & execution | **Complete (`17` tables, `0` rows)** |
| **Phase 5 — ETL / bulk data loading into `TRENDORA_DW` + `shared.dim_date`** | **Pending** |
| **Phase 6 — Post-load NCIs, `bi.vw_*` views & Power BI dashboards** | **Pending** |
| **Phase 7 — Exploratory analysis, trend detection & optional NLP sentiment** | **Pending** |

---

## 10. Reproducibility & Repository Structure

```text
TRENDORA/
├── README.md
├── requirements.txt
├── .gitignore
├── datasets/                  # Excluded from Git (raw/ & processed/ preserved locally)
│   ├── raw/                   # Immutable original downloads (.gitkeep tracked)
│   └── processed/             # Generated Parquet outputs (.gitkeep tracked)
├── src/
│   ├── config.py              # Central paths, pinned GT export date, session .tmp helper
│   ├── inspect_datasets.py    # Phase 0 raw dataset inspection utility
│   ├── prepare_google_trends.py
│   ├── prepare_retailrocket.py
│   └── prepare_amazon_reviews.py
├── sql/
│   ├── 01_create_shared_tables.sql
│   ├── 02_create_gt_tables.sql
│   ├── 03_create_rr_tables.sql
│   └── 04_create_amz_tables.sql
├── tests/
│   ├── test_google_trends.py
│   ├── test_retailrocket.py
│   └── test_amazon_reviews.py
├── reports/
│   └── TRENDORA_PROJECT_SUMMARY.md
├── notebooks/                 # Placeholder (.gitkeep)
└── powerbi/                   # Placeholder (.gitkeep)
```

### Verified Setup & Execution Commands

```powershell
# 1. Create virtual environment and install base requirements
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# 2. Run processing pipelines (requires raw files in datasets/raw/;
#    prepare_amazon_reviews.py additionally requires `orjson`)
python -m src.prepare_google_trends
python -m src.prepare_retailrocket
python -m src.prepare_amazon_reviews

# 3. Run all 39 automated processing tests
python -m unittest discover -s tests -v
```

*SQL DDL scripts (`sql/01`–`04`) are executed in numerical order against an existing `TRENDORA_DW` database on SQL Server 2025 via SSMS or `.NET System.Data.SqlClient` (Windows Authentication).*
