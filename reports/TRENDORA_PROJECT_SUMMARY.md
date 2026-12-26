# TRENDORA — Technical Project Summary

> **BEYOND THE HYPE. INTO THE DEMAND.**

**Repository:** https://github.com/Priya-112007/TRENDORA
**Snapshot Date:** 2026-12-26
**Current Phase:** Data engineering, SQL Server 2025 warehouse DDL & full ETL loading (**`18,488,380` rows reconciled across `17` core tables**), **14 BI presentation views** (`695,267` rows, `10.89 s` full refresh), and **Power BI semantic model** (`14` imported views, `3` Date Tables, `10` user relationships, **`30` verified DAX measures** saved locally in `powerbi/TRENDORA.pbix`) are **complete**. **Power BI dashboard pages/visuals (Phase 9F), exploratory analysis, and optional future NLP sentiment modeling are pending.**

---

## 1. Project Overview

**TRENDORA** is a consumer-attention and emerging-market-intelligence data engineering and analytics portfolio project examining how **observable** online signals evolve across three independent public datasets:

1. **Google Trends** — relative web search interest for five footwear queries (`2021-12` – `2026-12`).
2. **RetailRocket** — historical clickstream funnel events (`view`, `addtocart`, `transaction`) and item/category snapshots (`2015-05` – `2015-09`).
3. **Amazon Reviews 2023 (UCSD)** — verified and unverified post-purchase consumer reviews, ratings, helpful votes, and product metadata for strict `Shoes` products (`2021-01` – `2023-09`).

### Conceptual Inspiration & Epistemological Guardrail
The project draws conceptual inspiration from the **frequency illusion (Baader–Meinhof phenomenon)** and collective attention dynamics — where repeated exposure can heighten perceived salience — to motivate studying repeat views, search momentum, and review velocity. **Crucial caveat:** Public behavioral datasets measure *observable online actions* (queries, clicks, reviews), **not** conscious noticing, consumer psychology, total sales, or causal influence. No cross-dataset claim of causation or unified consumer journey is made.

---

## 2. Technology Stack

| Layer | Technology / Package | Version / Detail |
| --- | --- | --- |
| Language & Runtime | Python | `3.12.3` (64-bit, Windows 11) |
| Core Data Libraries | `pandas`, `numpy`, `python-dateutil`, `pyarrow` | `requirements.txt` (`pandas>=2.2,<4.0`, `numpy>=1.26,<3.0`, `pyarrow>=18.0,<26.0`) |
| Streaming & DB Connectivity | `orjson`, `pyodbc` | `orjson>=3.9,<4.0` (10.39 GiB `.jsonl.gz` streaming); `pyodbc>=5.5,<6.0` (ODBC Driver 18, Windows Auth) |
| Analytical Storage | Apache Parquet (`snappy`) | Explicit PyArrow schemas (`date32[day]`, `timestamp[ms, tz=UTC]`, UTF-8 `string`) |
| Relational Warehouse | **Microsoft SQL Server 2025 Developer Edition** | Compat `170`, `SQL_Latin1_General_CP1_CI_AS`, `FULL` recovery, data/log/8-file `tempdb` on `D:\` |
| BI & Semantic Model | **Microsoft Power BI Desktop (`2026.12`)** | Import mode, PBIR format, model compat `1606`, native **TMDL View**, DAX `_Measures` table (`30` measures) |
| Testing | Python built-in `unittest` | **`64` automated tests** across 5 suites (processing + ETL infra + loader hardening) |

---

## 3. Dataset Documentation & Processed Outputs

### 3.1 Temporal Coverage & Non-Overlap

| Dataset | Verified Date Range (UTC) | Granularity | Raw Size | Overlap Notes |
| --- | --- | --- | ---: | --- |
| **Google Trends** (5 CSVs) | `2021-12-01` – `2026-12-01` *(pinned export: `2026-12-20`)* | Monthly (`61` months) | `4,985` B | `2026-12-01` is incomplete. **No overlap** with RetailRocket (>6 yr gap). |
| **RetailRocket** (4 CSVs) | `2015-05-03 03:00:04.384` – `2015-09-18 02:59:47.788` | Event-level (`138.0` days) | `941.75 MiB` | **2015-only**, misses Q4 holiday seasonality. **Cannot** be joined or correlated with Google Trends. |
| **Amazon Reviews 2023** *(full archive)* | `1998-07-11 03:53:44` – `2023-09-13 01:01:34.664` | Review-level | `10.39 GiB` (`.gz`) | **Processed subset:** `2021-01-01` – `2023-09-12 19:32:16` (`33` months). Partial overlap with Google Trends (`2021-12` – `2023-08` complete months) is **descriptive only** — no entity-level linkage. |

No single period overlaps all three datasets. **Zero cross-dataset entity joins exist.**

### 3.2 Source-by-Source Processed Outputs (`16` Parquet Files — `18,483,997` Rows + `4,383` Calendar Rows)

#### Google Trends (`datasets/processed/google_trends/` — `310` rows)
- **Inputs (read-only):** `Adidas Shoes_interest.csv.csv`, `nike_shoes_interest.csv.csv`, `Running Shoes_interest.csv.csv`, `Sneakers_interest.csv.csv`, `Sports Shoes_interest.csv.csv` (raw `.csv.csv` extensions preserved).
- **Outputs:**
  - `google_trends_monthly.parquet` (**`305`** rows × `12` cols) — grain: `(date, keyword_slug)`. Raw `interest_index` (`0–100`) unmodified; `mom_pct_change` (`10` nulls, `-62.00` to `+127.27`) and `yoy_pct_change` (`65` nulls, `-53.00` to `+150.00`) stored as **percentage points** (`round((curr - prev) / prev * 100, 2)`) and masked to `NULL` on partial `2026-12-01`.
  - `google_trends_keywords.parquet` (**`5`** rows × `15` cols) — grain: `keyword_slug`. Holds retrospective metadata (`series_min`, `series_max`, `peak_date`, `peak_interest_index`, `peak_is_partial_month`, `export_date`, `normalization_warning`) **off the fact table** to prevent lookahead leakage.
  - `samples/google_trends_monthly_sample.csv` (`15` rows) — isolated under `samples/`.
- **Peak timing:** `Adidas Shoes` (`2023-01-01`), `Nike Shoes` (`2023-01-01`), `Sneakers` (`2025-03-01`), **`Running Shoes` (`2026-12-01` — partial!)**, **`Sports Shoes` (`2026-12-01` — partial!)**.

#### RetailRocket (`datasets/processed/retailrocket/` — `8,507,290` rows, `~115.46 MiB` vs. `941.75 MiB` raw)
- **Inputs:** `category_tree.csv` (`1,669` categories, `25` roots, `0` cycles, max depth `5`), `events.csv` (`2,756,101` rows), `item_properties_part1.csv` (`10,999,999` rows), `item_properties_part2.csv` (`9,275,903` rows).
- **Outputs (9 Snappy Parquet tables):**
  - `fact_events.parquet` (**`2,755,641`** rows) — exact dedup removed **`460`** full-row duplicates (`94` `view`, `366` `addtocart`, `0` `transaction`). Preserved: `view` **`2,664,218`**, `addtocart` **`68,966`**, `transaction` **`22,457`** (`17,672` distinct `transactionid`s; `123` duplicate `(transactionid, itemid)` pairs preserved).
  - `item_category_snapshots.parquet` (**`788,214`** rows) & `item_available_snapshots.parquet` (**`1,503,639`** rows) — `18` Sunday snapshots (`2015-05-10` – `2015-09-13`; missing week `2015-06-21` **not invented**).
  - `dim_category.parquet` (**`1,670`** rows) — `1,669` real categories (`level_0`–`level_5`, numeric `path_str VARCHAR(64)`) + reserved Unknown (`categoryid = -1`, `depth = -1`).
  - `dim_item.parquet` (**`466,868`** rows) — descriptive *latest* snapshot (`417,053` in properties + `49,815` event-only).
  - `fact_event_state_history.parquet` (**`2,755,641`** rows) — 1:1 vertical split using strict **backward as-of join** (**0 future leakage**, no forward-fill after `2015-09-13 03:00:00 UTC`): `categoryid` → `known_at_event_time` **`2,028,209`** (`73.60%`), `unknown_before_first_snapshot` **`401,291`** (`14.56%`), `unavailable_item_metadata` **`255,576`** (`9.27%`), `after_last_snapshot` **`70,565`** (`2.56%`).
  - `fact_daily_funnel.parquet` (**`417`** rows), `fact_daily_sequential.parquet` (**`139`** rows: daily counts evaluated globally — `carts_with_prior_view = 50,084`, `tx_events_with_prior_view = 19,824`, `tx_events_with_prior_cart = 20,005`, `tx_events_with_prior_view_and_cart = 18,030`), `fact_item_funnel.parquet` (**`235,061`** rows; `repeat_view_pairs = 306,548`).

#### Amazon Reviews 2023 — Strict `Shoes` (`datasets/processed/amazon_reviews/` — `9,976,397` rows, `1,008.76 MiB`)
- **Full-archive streaming audit (`73,251,827` records, `0` malformed):** `7,218,481` metadata products + `66,033,346` reviews (`100.0000%` `parent_asin` match rate).
- **Deterministic category filter:** Strict `"Shoes"` node (excluding `"Shoe, Jewelry & Watch Accessories"` [`59,925`], care/inserts, and ambiguous `Boot Shop`/`flat front` branches), explicitly **preserving `2,496` `athletic > running > track & field & cross country` spike products** → **`1,689,680`** included products (`48` subcategory labels). Heuristic keyword flags (NOT verified brand ownership): `is_sports_athletic` (`352,967`), `is_sneaker` (`305,589`), `is_running` (`173,359`), `is_nike` (`59,559`), `is_adidas` (`47,671`).
- **2021–2023 filtering & canonical dedup:** `4,006,380` in-window → **`44,255` exact canonical SHA-256 duplicates removed** → **`3,962,125` unique reviews** (`362,434` distinct reviewed `parent_asin`s; `2021`: `1,745,584`, `2022`: `1,607,138`, partial `2023`: `609,403` [`2023-09`: `1,369`]).
  - Ratings: `1★` `442,329` · `2★` `247,887` · `3★` `348,596` · `4★` `466,135` · `5★` `2,457,178` (`62.02%`); verified purchase `3,703,856` (`93.48%`); `14,889` empty/whitespace texts (`0.38%`); `1` negative `helpful_vote` (`-1`); `994` `"—"` prices normalized to `NULL` (`92.02%` NULL overall).
- **Outputs (5 Snappy Parquet tables):** `footwear_metadata.parquet` (`1,689,680`), `footwear_reviews_analytics_2021_2023.parquet` (`3,962,125`), `footwear_reviews_text_2021_2023.parquet` (`3,962,125`, exact 1:1 `review_id` match), `footwear_monthly_trends.parquet` (`33`), `footwear_product_summary.parquet` (`362,434`).

---

## 4. Data Engineering, SQL Warehouse & ETL Implementation

### 4.1 Schema & DDL (`sql/01` – `sql/06`)
Six schemas inside **`TRENDORA_DW`** (`ONLINE`, `FULL` recovery, compat `170`, `0` cross-dataset entity FKs, `0` analytical fact-to-fact joins):
- `sql/01_create_shared_tables.sql` — `shared.dim_date` (`4,383` days, `2015-01-01` – `2026-12-31`)
- `sql/02_create_gt_tables.sql` — `gt.keywords`, `gt.fact_monthly`
- `sql/03_create_rr_tables.sql` — `9` `rr.*` tables (PK-enforced `categoryid_at_event`; documented FK exception on `dim_item.latest_categoryid` & `item_category_snapshots.categoryid` for 30 catalog-only IDs)
- `sql/04_create_amz_tables.sql` — `5` `amz.*` tables (`PAGE`-compressed clustered PKs on the 7 largest tables; `NVARCHAR` verified Unicode widths; lossless `DECIMAL(10,2)` price & `DECIMAL(2,1)` rating)
- `sql/05_create_meta_batch_ledger.sql` — `meta.etl_batch_ledger` operational checkpoint table
- `sql/06_create_bi_views.sql` — `14` idempotent `bi.vw_*` presentation views

### 4.2 Production ETL Architecture (`src/etl/`)
- **Crash-safe atomic checkpointing:** Every target-table batch insert and its `meta.etl_batch_ledger` `'COMMITTED'` row commit in the **exact same SQL transaction**, eliminating crash/lost-acknowledgement double-load or skip windows.
- **Reproducible safety guards:** SHA-256 source fingerprinting (rejects modified files on resume), session-local `.tmp` redirection on `D:\`, pre-batch `C:` / `D:` disk-space & transaction-log abort thresholds, safe rollback/failure logging that never masks original exceptions, explicit `--benchmark-text` full-batch guard, and pure PyArrow nullable-integer sorting for `rr.dim_category` self-referencing FK order.
- **Real bugs caught & fixed during execution:**
  - `src/etl/checkpoints.py`: `record_committed_batch` opened a fresh cursor inside the active transaction to prevent inheriting `fast_executemany` / `setinputsizes` state from `load_metadata` (which caused initial `'FAILED'` diagnostic row **`ledger_id = 181`**, preserved intact).
  - `src/etl/reconcile_dw.py`: fixed `DBCC CHECKCONSTRAINTS ... WITH ALL_CONSTRAINTS, NO_INFOMSGS` result handling.
  - `src/etl/load_retailrocket.py` & `src/etl/load_amazon.py`: hardened rollback/audit logging, pure PyArrow `dim_category` conversion, and strict CLI `is None` handling.

### 4.3 Full Warehouse Load & Reconciliation (`reconcile_dw --check-constraints`)

**Verdict: `PASS`** — `17 / 17` tables matched · **`0` mismatched tables** · **`0` constraint violations** · **`751` contiguous `'COMMITTED'` batches** (`0` gaps, `0` duplicates) + `#181` documented `'FAILED'`.

| Phase / Subject Area | Table | Rows Loaded | Committed Batches | Wall Time |
| --- | --- | ---: | ---: | --- |
| **Shared** | `shared.dim_date` | `4,383` | `1` | Phase 7A (`145 ms` SQL total) |
| **Google Trends** | `gt.keywords` | `5` | `1` | Phase 7A |
| **Google Trends** | `gt.fact_monthly` | `305` | `1` | Phase 7A |
| **RetailRocket** (9 tables) | `rr.dim_category` (`1,670`), `dim_item` (`466,868`), `item_category_snapshots` (`788,214`), `item_available_snapshots` (`1,503,639`), `fact_events` (`2,755,641`), `fact_event_state_history` (`2,755,641`), `fact_daily_funnel` (`417`), `fact_daily_sequential` (`139`), `fact_item_funnel` (`235,061`) | **`8,507,290`** | `177` | Phase 7B: **`5m 32s`** (`255.1 MiB` peak RSS) |
| **Amazon Non-Text** (4 tables) | `amz.footwear_metadata` (`1,689,680`), `fact_reviews_analytics` (`3,962,125`), `fact_monthly_trends` (`33`), `fact_product_summary` (`362,434`) | **`6,014,272`** | `174` | Phase 8A (`0` orphans, `amz.footwear_reviews_text` isolated) |
| **Amazon Text** | `amz.footwear_reviews_text` (`250k` benchmark: `17.94 s`, `13,935.5 rows/s` + `3.71M` resumed full load: `4m 39s`) | **`3,962,125`** | `397` (`0..396`) | Phase 8B + 8C (**`0`-byte UTF-16 delta**, exact `review_id` set parity) |
| **Grand Total** | **`17` core analytical tables** | **`18,488,380`** | **`751` `'COMMITTED'`** | Post-load `CHECKPOINT;`: **`log_reuse_wait_desc = NOTHING`** (`8.87 MB` / `0.49%` log; `.mdf` `3,228.88 MB` used) |

### 4.4 SQL Index Review (Phase 9C)
Read-only actual execution plans showed the two heaviest BI views already completed unfiltered aggregations quickly (`bi.vw_rr_daily_category_funnel`: `2.18 s`, scan only `224 ms`; `bi.vw_amz_monthly_subcategory`: `3.35 s`, scan `836 ms`). **Decision: `0` extra nonclustered indexes created** for Power BI Import mode, keeping `TRENDORA_DW` lean (`0.57%` log used after Phase 9D).

---

## 5. Curated BI Presentation Layer (`14` `bi.vw_*` Views — `695,267` Rows)

Implemented in [sql/06_create_bi_views.sql](file:///D:/All_Projects/TRENDORA/sql/06_create_bi_views.sql) — **`96.24%` row reduction** vs. `18,488,380` warehouse rows. Full end-to-end streaming fetch of **all 14 views completed in `10.89 s` total**:

| # | View Name | Purpose / Key Safeguard | Verified Rows | Full-Fetch (ms) |
|---:|---|---|---:|---:|
| 1 | `bi.vw_dim_date_gt` | Continuous daily Date Table (`2021-12-01`–`2026-12-31`, completes Dec 2026 for DAX time intelligence) | `1,857` | `15` |
| 2 | `bi.vw_dim_date_rr` | Daily Date Table (`2015-05-03`–`2015-09-18`) with deterministic ISO weekday mapping | `139` | `6` |
| 3 | `bi.vw_dim_date_amz` | Daily Date Table (`2021-01-01`–`2023-09-12`) with split `is_partial_month` & `is_partial_year` | `985` | `10` |
| 4 | `bi.vw_gt_keywords` | Keyword metadata & retrospective normalization warnings | `5` | `2` |
| 5 | `bi.vw_gt_monthly` | Monthly search-interest fact (`mom`/`yoy` masked NULL on `2026-12`) | `305` | `1` |
| 6 | `bi.vw_rr_dim_category` | Numeric category hierarchy (`depth -1..5`, incl. `-1` `'Unknown'`) | `1,670` | `14` |
| 7 | `bi.vw_rr_daily_funnel` | Daily event counts + global-history sequential counts | `139` | `31` |
| 8 | `bi.vw_rr_daily_category_funnel` | Event-time category interaction pivot (zero future snapshot leakage) | `90,973` | `2,052` |
| 9 | `bi.vw_rr_item_funnel` | Item-level funnel metrics + descriptive `latest_categoryid` | `235,061` | `1,365` |
| 10 | `bi.vw_amz_dim_subcategory` | Shared slicer for strict `Shoes` subcategories (`is_track_field_spike_branch`) | `48` | `234` |
| 11 | `bi.vw_amz_reviewed_products` | Reviewed-only product catalog (excludes `1.33M` unreviewed SKUs & `categories_json`) | `362,434` | `3,703` |
| 12 | `bi.vw_amz_monthly_subcategory` | Additive monthly subcategory fact (`rating_sum` enables exact weighted mean) | `1,546` | `3,426` |
| 13 | `bi.vw_amz_monthly_trends` | Monthly headline trends incl. non-additive `distinct_product_count` & physical `review_month_start DATE` | `33` | `5` |
| 14 | `bi.vw_cross_dataset_monthly` | Standalone descriptive alignment (separate per-keyword GT cols + AMZ; RR excluded; `21` complete overlap months) | `72` | `27` |
| **Total** | **`14` views** | **Import mode (no raw review text or snapshot history loaded)** | **`695,267`** | **`10,891 ms`** |

---

## 6. Power BI Semantic Model & 30 Verified DAX Measures (Phase 9E)

The semantic model is built and saved locally in `powerbi/TRENDORA.pbix` (with the complete declarative measure source committed in [powerbi/trendora_measures.tmdl](file:///D:/All_Projects/TRENDORA/powerbi/trendora_measures.tmdl)). **No report visuals or dashboard pages have been built yet (Phase 9F).**

### 6.1 Model Structure
- **14 imported `M` tables** retaining Power BI's dot-to-space names (`bi vw_*`) — zero SQL refresh needed during TMDL deployment.
- **3 Date Tables marked `DataCategory = Time`** (`full_date` unique key): `bi vw_dim_date_gt`, `bi vw_dim_date_rr`, `bi vw_dim_date_amz`.
- **10 user relationships** (`9` active + `1` inactive `bi vw_rr_item_funnel[latest_categoryid] -> bi vw_rr_dim_category[categoryid]`), all single-direction `Many:One`, **`0` fact-to-fact**, **`0` bidirectional**, **`0` many-to-many**.
- **Dedicated `_Measures` table** (cleaned up via [scripts/phase_9e_cleanup_model.py](file:///D:/All_Projects/TRENDORA/scripts/phase_9e_cleanup_model.py) removing `1` accidental calculated table and `6` misplaced draft measures, then populated via native Power BI **TMDL View**).

### 6.2 Complete 30-Measure Library (All `State = Ready`, `0` Errors, SQL-Reconciled)

| Display Folder | Count | Measures & Verified Key Values / Safeguards |
| --- | ---: | --- |
| **`01 Google Trends`** | **9** | `GT Search Interest`, `GT Latest Complete-Month Index`, `GT Avg Index (Complete Months)`, `GT MoM Change %`, `GT Latest Complete-Month MoM %`, `GT YoY Change %`, `GT Latest Complete-Month YoY %`, `GT Trend Volatility (6M SD)`, `GT Trend Acceleration` — *All enforce single-keyword `HASONEVALUE(keyword_slug)`, use `is_partial_month = FALSE ()` (fixing SQL `BIT` → VertiPaq `Boolean` typing), apply `REMOVEFILTERS` in both lookup steps on the 3 `Latest` KPI cards (anchored to Nov 2026), divide MoM/YoY percentage points by `100` (`+0.00%;-0.00%;0.00%`), and keep acceleration in `+0.00" pp"`.* |
| **`02 RetailRocket`** | **9** | `RR Product Views` (`2,664,218`), `RR Add-to-Cart Events` (`68,966`), `RR Transaction Events` (`22,457`), `RR Distinct Transactions (Daily Sum)` (`17,674` vs. `17,672` global), `RR Aggregate Cart-to-View Ratio` (`2.59%`), `RR Aggregate Tx-to-View Ratio` (`0.84%`), `RR Sequential Cart-after-View Rate` (`72.62%`), `RR Sequential Full-Funnel Tx Rate` (`80.29%`), `RR Repeat-View Pairs` (`306,548`) |
| **`02 RetailRocket\Event-Time Category`** | **3** | `RR Category Views` (`2,664,218`), `RR Category Add-to-Cart Events` (`68,966`), `RR Category Transaction Events` (`22,457`) — *Respond directly to `bi vw_rr_dim_category` (event-time; `known = 1,955,502` views, `Unknown (-1) = 708,716` views / `26.60%`).* |
| **`03 Amazon Reviews`** | **9** | `AMZ Review Volume` (`3,962,125`), `AMZ Reviewed Products (Monthly)` (`BLANK` on multi-month or subcategory filter; `2023-09 = 1,143`), `AMZ Average Rating` (`4.07` weighted via `rating_sum`), `AMZ Positive Share (4–5★)` (`73.8%`), `AMZ Negative Share (1–2★)` (`17.4%`), `AMZ Verified Purchase %` (`93.5%`), `AMZ Helpful Votes per Review` (`0.46`), `AMZ Text Availability %` (`99.6%`), `AMZ Image Availability %` (`8.0%`) |

### 6.3 Planned Dashboard Structure (Phase 9F — **Not Yet Built**)
1. **Executive Overview** — timeline coverage strip (showing 6-year RR gap), isolated per-source KPI bands, data-scope guardrails.
2. **Search Interest & Emerging Trends** — single-keyword selector, shaded partial `2026-12`, MoM/YoY & 6M volatility, normalization metadata card.
3. **Product Interaction & Engagement** — 2015 daily trends, weekday profile, aggregate ratios vs. sequential rates, event-time category matrix (with `category_status` slicer), repeat-view scatter (no revenue/price visuals).
4. **Consumer Feedback & Product Signals** — monthly review volume & weighted rating (flagging partial `2023-09` & year `2023`), 1★–5★ distribution, strict `Shoes` subcategory breakdown, searchable product scatter with heuristic-flag disclaimer.
5. **Cross-Dataset Trend Intelligence** — descriptive alignment over `21` complete GT ↔ AMZ overlap months (`2021-12`–`2023-08`), separate per-keyword GT lines, explicit explanation of why RetailRocket 2015 is excluded.

---

## 7. Automated Testing & Validation (`64` Tests)

| Test Suite | Tests | Verified Scope |
| --- | ---: | --- |
| `tests/test_google_trends.py` | 16 | Export-date reproducibility, MoM/YoY math, partial Dec 2026 nulling, zero-denominator guard, Parquet schemas, no lookahead leakage |
| `tests/test_retailrocket.py` | 12 | Exact 460-row dedup, 18 Sunday snapshots, hierarchy & `-1` Unknown, backward as-of zero future leakage, `306,548` repeat-view pairs |
| `tests/test_amazon_reviews.py` | 11 | Strict `Shoes` whitelist & `2,496` spikes, zero accessory/Boot Shop/flat-front leakage, SHA-256 dedup, 1:1 `review_id` parity, empty text & `-1` vote flags |
| `tests/test_etl_infrastructure.py` | 14 | Atomic batch+ledger commits, rollback, crash/lost-ack resume, SHA-256 mismatch abort, emoji/off-row `NVARCHAR(MAX)` UTF-16 parity, `DECIMAL` validators, safety thresholds *(isolated `TRENDORA_ETL_TEST` DB)* |
| `tests/test_amazon_loader_hardening.py` | 11 | Safe rollback/failure audit helper, `--benchmark-text` partial-batch guard, explicit `is None` CLI handling |
| **Total** | **`64`** | All processing, ETL infrastructure, and loader-hardening tests verified |

---

## 8. Key Methodological Limitations & Data Caveats

1. **Google Trends independent normalization:** Never sum, average, or compare raw `interest_index` magnitudes across keywords. Partial `2026-12` masks MoM/YoY to `NULL` and peaks for `Running Shoes` and `Sports Shoes` may rescale earlier observations.
2. **RetailRocket 2015-only & anonymized:** No product names, brands, prices, revenue, or Q4 seasonality; missing snapshot week `2015-06-21`; **`2` orders span UTC midnight** (`14083`, `14550` → daily sum `17,674` vs. global `17,672`); `27.38%` of carts lack a prior view and `10.92%` of transactions lack a prior cart.
3. **Amazon reviews ≠ sales/demand:** Positivity-skewed (`62.02%` 5★) post-purchase feedback; ends `2023-09-12` (partial `2023-09` & partial year `2023` — resolved in BI via split `is_partial_month` + `is_partial_year`); **`price` is `92.02%` NULL**; `14,889` whitespace-only texts must be excluded from future NLP; `is_nike`/`is_adidas`/etc. are **heuristic flags**, not verified brand ownership.
4. **No causation / unified consumer cohort:** Datasets cover different periods and populations (zero overlap with RetailRocket; only `21` complete GT ↔ AMZ months).
5. **SQL Server `FULL` pseudo-simple recovery:** `0` backups taken yet; taking a baseline backup later will require periodic `BACKUP LOG` (or switching to `SIMPLE` for local analytics).

---

## 9. Project Phase Status

| Phase | Scope | Status |
| --- | --- | :---: |
| Phases 0–2C | Raw inspection + Google Trends, RetailRocket & Amazon Reviews pipelines (`39/39` tests) | **Complete** |
| Phases 3–4 | SQL Server 2025 warehouse architecture & DDL (`17` core tables, `6` schemas) | **Complete** |
| Phases 5–8C | ETL infrastructure, hardening, full load & `18,488,380`-row reconciliation (`751` `'COMMITTED'`) | **Complete** |
| Phases 9A–9D | Post-load health, BI architecture `v1.2`, index review (`0` extra NCIs), `14` `bi.vw_*` views (`10.89 s`) | **Complete** |
| Phase 9E | Power BI connection, `10` relationships, `3` Date Tables, TOM cleanup, **`30` verified DAX measures** | **Complete** |
| **Phase 9F** | **Power BI dashboard pages & visuals (5 planned pages)** | **Pending** |
| Phase 10 | Exploratory analytics, trend detection & optional future NLP sentiment | **Pending** |
