# TRENDORA

> **BEYOND THE HYPE. INTO THE DEMAND.**

TRENDORA is an end-to-end consumer-attention and emerging-market-intelligence data engineering and analytics project exploring observable online signals across three independent public datasets: **Google Trends**, **RetailRocket**, and **Amazon Reviews 2023 (UCSD)**.

For complete methodology, verified row counts, ETL architecture, warehouse reconciliation, the 14 SQL BI views, the 30 verified DAX measures, dataset caveats, and the planned dashboard design, see **[reports/TRENDORA_PROJECT_SUMMARY.md](reports/TRENDORA_PROJECT_SUMMARY.md)**.

> **Project Status:**
> - **Completed:** Data-processing pipelines (**39/39** processing tests), SQL Server 2025 warehouse design & DDL (**17 core tables**, `6` schemas), hardened restartable ETL (**25/25** ETL & hardening tests; **`18,488,380` rows loaded & reconciled**, `0` constraint violations), **14 BI presentation views** (`695,267` rows, `10.89 s` full refresh, `0` extra NCIs needed), and **Power BI semantic model** (`14` imported views, `3` Date Tables, `10` user relationships, **`30` verified DAX measures** in `_Measures`, saved locally in `powerbi/TRENDORA.pbix` and exported as [powerbi/trendora_measures.tmdl](powerbi/trendora_measures.tmdl)).
> - **Remaining:** Power BI dashboard pages and visuals (Phase 9F — **5 planned pages, not yet built**), exploratory analysis, and optional future NLP sentiment modeling.

---

## Methodological Guardrails

1. **Observable proxies, not psychology or causation:** Search interest, repeat views, and review counts are observable behavioral proxies — not proof of conscious noticing, total sales, consumer psychology, or causality.
2. **Independent datasets:** Google Trends (`2021-12` – `2026-12`), RetailRocket (`2015-05` – `2015-09`), and Amazon Reviews Strict `Shoes` (`2021-01` – `2023-09`) remain isolated with zero cross-dataset entity joins.
3. **Immutable raw data:** Original downloads under `datasets/raw/` are never modified. Raw/processed datasets, SQL Server files, logs, caches, temp directories, and local backups are kept out of Git.

---

## Technology Stack

- **Python `3.12.3`** — `pandas`, `numpy`, `python-dateutil`, `pyarrow`, `orjson` (streaming `.jsonl.gz`), `pyodbc` (SQL Server ODBC Driver 18), `unittest`
- **Apache Parquet (`snappy`)** — Explicit PyArrow schemas (`date32[day]`, `timestamp[ms, tz=UTC]`, UTF-8 `string`)
- **Microsoft SQL Server 2025 Developer Edition** — `TRENDORA_DW` (`shared`, `gt`, `rr`, `amz`, `bi`, `meta`; compat `170`, `FULL` recovery, Windows Authentication)
- **Microsoft Power BI Desktop (`2026.12`, compat `1606`)** — Import mode semantic model, native **TMDL View**, DAX `_Measures` library (`30` measures); **report visuals pending**

---

## Repository Structure

```text
TRENDORA/
├── datasets/                          # Excluded from Git (raw/ & processed/ local only)
│   ├── raw/
│   └── processed/
├── src/
│   ├── config.py
│   ├── inspect_datasets.py
│   ├── prepare_google_trends.py
│   ├── prepare_retailrocket.py
│   ├── prepare_amazon_reviews.py
│   └── etl/                           # Restartable, ledger-backed SQL Server ETL
│       ├── config.py
│       ├── db.py
│       ├── checkpoints.py
│       ├── safety.py
│       ├── load_shared_and_gt.py
│       ├── load_retailrocket.py
│       ├── load_amazon.py
│       └── reconcile_dw.py
├── sql/
│   ├── 01_create_shared_tables.sql
│   ├── 02_create_gt_tables.sql
│   ├── 03_create_rr_tables.sql
│   ├── 04_create_amz_tables.sql
│   ├── 05_create_meta_batch_ledger.sql
│   └── 06_create_bi_views.sql         # 14 curated bi.vw_* presentation views
├── scripts/
│   └── phase_9e_cleanup_model.py      # Exact name+lineageTag TOM cleanup utility
├── powerbi/
│   ├── trendora_measures.tmdl         # All 30 verified DAX measures (source-of-truth)
│   └── measures_table_baseline.tmdl   # Baseline _Measures shell export
├── tests/
│   ├── test_google_trends.py          # 16 tests
│   ├── test_retailrocket.py           # 12 tests
│   ├── test_amazon_reviews.py         # 11 tests
│   ├── test_etl_infrastructure.py     # 14 tests
│   └── test_amazon_loader_hardening.py# 11 tests
├── reports/
│   └── TRENDORA_PROJECT_SUMMARY.md
├── notebooks/
├── README.md
├── requirements.txt
└── .gitignore
```

---

## Quick Start

```powershell
# 1. Create and activate virtual environment
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# 2. Install dependencies
pip install -r requirements.txt

# 3. Run data-processing pipelines (requires raw public datasets in datasets/raw/)
python -m src.prepare_google_trends
python -m src.prepare_retailrocket
python -m src.prepare_amazon_reviews

# 4. Run SQL DDL scripts in order against TRENDORA_DW (sql/01 .. sql/06)

# 5. Load warehouse (dry-run by default; add --execute to load)
python -m src.etl.load_shared_and_gt --execute
python -m src.etl.load_retailrocket --all --execute
python -m src.etl.load_amazon --all-nontext --execute
python -m src.etl.load_amazon --benchmark-text 250000 --execute
python -m src.etl.load_amazon --load-text-full --execute

# 6. Reconcile all 17 core tables & constraints (read-only)
python -m src.etl.reconcile_dw --check-constraints

# 7. Run all 64 automated tests
python -m unittest discover -s tests -v
```

### Dataset Sources (Download Manually into `datasets/raw/`)

- **Google Trends:** https://trends.google.com/trends/ → `datasets/raw/google_trends/`
- **RetailRocket E-commerce:** https://www.kaggle.com/datasets/retailrocket/ecommerce-dataset → `datasets/raw/retailrocket/`
- **Amazon Reviews 2023 (UCSD):** https://mcauleylab.ucsd.edu/public_datasets/data/datasets.html → `datasets/raw/amazon_reviews/`
