# TRENDORA

> **BEYOND THE HYPE. INTO THE DEMAND.**

TRENDORA is a consumer-attention and emerging-market-intelligence data engineering and analytics project exploring observable online signals across three independent public datasets: **Google Trends**, **RetailRocket**, and **Amazon Reviews 2023 (UCSD)**.

For full methodology, verified row counts, dataset caveats, SQL Server warehouse architecture, DDL verification, and testing details, see the consolidated technical summary: **[reports/TRENDORA_PROJECT_SUMMARY.md](reports/TRENDORA_PROJECT_SUMMARY.md)**.

> **Project Status:** Data-processing pipelines, automated processing tests (**39/39 passing**), SQL Server 2025 architecture, and DDL table creation (`TRENDORA_DW`: **17 tables, 6 schemas, 0 data rows loaded**) are complete. **ETL data loading, BI views, non-clustered indexes, Power BI dashboards, and trend modelling are pending.**

---

## Methodological Guardrails

1. **Observable proxies, not psychology or causation:** Search interest, repeat views, and review counts are observable behavioral proxies—not proof of conscious noticing, total sales, or causality.
2. **Independent datasets:** Google Trends (`2021-12` – `2026-12`), RetailRocket (`2015-05` – `2015-09`), and Amazon Reviews Strict `Shoes` (`2021-01` – `2023-09`) remain isolated with zero cross-dataset entity joins.
3. **Immutable raw data:** Original downloads under `datasets/raw/` are never modified. Processed Parquet outputs and local datasets are excluded from Git via `.gitignore`.

---

## Technology Stack

- **Python `3.12.3`** — `pandas`, `numpy`, `python-dateutil`, `pyarrow` (`orjson` used for streaming Amazon `.jsonl.gz` archives), `unittest`
- **Apache Parquet (`snappy`)** — Explicit PyArrow schemas (`date32[day]`, `timestamp[ms, tz=UTC]`, UTF-8 `string`)
- **Microsoft SQL Server 2025 Developer Edition** — `TRENDORA_DW` (`shared`, `gt`, `rr`, `amz`, `bi`, `meta`)
- **Microsoft Power BI** *(planned)*

---

## Repository Structure

```text
TRENDORA/
├── datasets/                  # Excluded from Git (raw/ & processed/ kept locally)
│   ├── raw/
│   └── processed/
├── src/
│   ├── config.py
│   ├── inspect_datasets.py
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
├── notebooks/
├── powerbi/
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

# 2. Install base dependencies (prepare_amazon_reviews.py also requires `orjson`)
pip install -r requirements.txt

# 3. Run processing pipelines (requires raw public datasets in datasets/raw/)
python -m src.prepare_google_trends
python -m src.prepare_retailrocket
python -m src.prepare_amazon_reviews

# 4. Run all 39 processing tests
python -m unittest discover -s tests -v
```

### Dataset Sources (Download Manually into `datasets/raw/`)

- **Google Trends:** https://trends.google.com/trends/ → `datasets/raw/google_trends/`
- **RetailRocket E-commerce:** https://www.kaggle.com/datasets/retailrocket/ecommerce-dataset → `datasets/raw/retailrocket/`
- **Amazon Reviews 2023 (UCSD):** https://mcauleylab.ucsd.edu/public_datasets/data/datasets.html → `datasets/raw/amazon_reviews/`
