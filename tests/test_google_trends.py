"""Verification tests for TRENDORA's Google Trends standardization pipeline."""

from __future__ import annotations

import os
import re
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config  # noqa: E402
from src.prepare_google_trends import (  # noqa: E402
    build_google_trends_tables,
    compute_keyword_pct_changes,
    safe_pct_change,
    slugify_keyword,
    validate_monthly_alignment,
)


class TestGoogleTrendsPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp_dir = config.configure_session_temp_dir()
        cls.parquet_path = config.GOOGLE_TRENDS_OUTPUT_PARQUET
        cls.keywords_path = config.GOOGLE_TRENDS_KEYWORDS_PARQUET
        cls.sample_path = config.GOOGLE_TRENDS_SAMPLE_CSV

        cls.fact_table = pq.read_table(cls.parquet_path)
        cls.keywords_table = pq.read_table(cls.keywords_path)
        cls.df = cls.fact_table.to_pandas()
        cls.df["date"] = pd.to_datetime(cls.df["date"])
        cls.kw_df = cls.keywords_table.to_pandas()
        cls.sample_df = pd.read_csv(cls.sample_path, parse_dates=["date"], encoding="utf-8")

    def test_temp_dir_configured_on_d_drive_and_writable(self) -> None:
        expected = str((PROJECT_ROOT / ".tmp").resolve())
        self.assertEqual(str(self.tmp_dir), expected)
        self.assertTrue(expected.upper().startswith("D:\\"))
        self.assertEqual(os.environ.get("TEMP"), expected)
        self.assertEqual(os.environ.get("TMP"), expected)
        self.assertEqual(tempfile.gettempdir(), expected)
        self.assertTrue(self.tmp_dir.is_dir())

    def test_pinned_export_date_reproducibility(self) -> None:
        self.assertEqual(config.GOOGLE_TRENDS_EXPORT_DATE, date(2026, 12, 20))
        self.assertEqual(config.default_reference_date(), date(2026, 12, 20))

        # Re-building without reference_date must produce identical partial flags
        # regardless of the machine clock date.
        with mock.patch("src.config.date") as mock_date:
            mock_date.today.return_value = date(2027, 6, 1)
            fact_rerun, _ = build_google_trends_tables()
        self.assertEqual(int(fact_rerun["is_partial_month"].sum()), 5)
        self.assertEqual(
            sorted(fact_rerun.loc[fact_rerun["is_partial_month"], "date"].unique()),
            [pd.Timestamp("2026-12-01")],
        )

    def test_outputs_exist_organized_and_readable(self) -> None:
        self.assertTrue(self.parquet_path.is_file())
        self.assertGreater(self.parquet_path.stat().st_size, 0)
        self.assertTrue(self.keywords_path.is_file())
        self.assertGreater(self.keywords_path.stat().st_size, 0)
        self.assertTrue(self.sample_path.is_file())
        self.assertGreater(self.sample_path.stat().st_size, 0)

        # Sample CSV must live under samples/, NOT beside the Parquet files
        main_dir_files = sorted(
            p.name for p in config.PROCESSED_GOOGLE_TRENDS_DIR.iterdir() if p.is_file()
        )
        self.assertEqual(
            main_dir_files,
            ["google_trends_keywords.parquet", "google_trends_monthly.parquet"],
        )
        self.assertEqual(self.sample_path.parent, config.PROCESSED_GOOGLE_TRENDS_SAMPLES_DIR)

        self.assertEqual(len(self.df), 305)  # 5 keywords x 61 months
        self.assertEqual(len(self.kw_df), 5)
        self.assertEqual(len(self.sample_df), 15)  # 5 keywords x 3 months
        self.assertEqual(list(self.sample_df.columns), list(self.df.columns))

        expected_head = self.df.head(15).reset_index(drop=True)
        pd.testing.assert_series_equal(
            self.sample_df["date"].dt.date, expected_head["date"].dt.date, check_names=True
        )
        pd.testing.assert_series_equal(
            self.sample_df["keyword"], expected_head["keyword"], check_names=True
        )
        pd.testing.assert_series_equal(
            self.sample_df["interest_index"].astype("int16"),
            expected_head["interest_index"].astype("int16"),
            check_names=True,
        )

    def test_parquet_power_bi_schema(self) -> None:
        fact_schema = {f.name: f.type for f in self.fact_table.schema}
        self.assertEqual(fact_schema["date"], pa.date32())
        self.assertEqual(fact_schema["year_month"], pa.string())
        self.assertEqual(fact_schema["year"], pa.int16())
        self.assertEqual(fact_schema["month"], pa.int8())
        self.assertEqual(fact_schema["keyword"], pa.string())
        self.assertEqual(fact_schema["keyword_slug"], pa.string())
        self.assertEqual(fact_schema["interest_index"], pa.int16())
        self.assertEqual(fact_schema["is_partial_month"], pa.bool_())
        self.assertEqual(fact_schema["is_independently_normalized"], pa.bool_())
        self.assertEqual(fact_schema["mom_pct_change"], pa.float64())
        self.assertEqual(fact_schema["yoy_pct_change"], pa.float64())
        self.assertEqual(fact_schema["source_file"], pa.string())

        # Ensure no large_string or timestamp types leaked into either Parquet file
        for tbl_name, tbl in (
            ("monthly", self.fact_table),
            ("keywords", self.keywords_table),
        ):
            for field in tbl.schema:
                self.assertFalse(
                    pa.types.is_large_string(field.type),
                    f"{tbl_name}.{field.name} must use string, not large_string",
                )
                self.assertFalse(
                    pa.types.is_timestamp(field.type),
                    f"{tbl_name}.{field.name} must use date32, not timestamp",
                )

        kw_schema = {f.name: f.type for f in self.keywords_table.schema}
        for date_col in ("export_date", "first_date", "last_date", "peak_date"):
            self.assertEqual(kw_schema[date_col], pa.date32())
        for str_col in ("keyword", "keyword_slug", "source_file", "normalization_warning"):
            self.assertEqual(kw_schema[str_col], pa.string())

    def test_no_lookahead_series_columns_in_fact_table(self) -> None:
        forbidden = {"series_min", "series_max", "peak_date", "peak_interest_index", "peak_is_partial_month"}
        present_forbidden = forbidden.intersection(self.df.columns)
        self.assertEqual(
            present_forbidden,
            set(),
            f"Retrospective columns found in monthly fact table: {present_forbidden}",
        )

    def test_unique_date_keyword_grain_and_year_month(self) -> None:
        self.assertEqual(len(self.df), 305)
        self.assertEqual(int(self.df.duplicated(subset=["date", "keyword"]).sum()), 0)
        self.assertEqual(int(self.df.duplicated(subset=["date", "keyword_slug"]).sum()), 0)

        expected_ym = self.df["date"].dt.strftime("%Y-%m")
        pd.testing.assert_series_equal(
            self.df["year_month"].astype(str), expected_ym, check_names=False
        )
        self.assertTrue(all(bool(re.fullmatch(r"\d{4}-\d{2}", s)) for s in self.df["year_month"]))
        pd.testing.assert_series_equal(
            self.df["year"].astype("int64"), self.df["date"].dt.year.astype("int64"), check_names=False
        )
        pd.testing.assert_series_equal(
            self.df["month"].astype("int64"), self.df["date"].dt.month.astype("int64"), check_names=False
        )

    def test_date_alignment_across_keywords(self) -> None:
        validate_monthly_alignment(self.df)

        grouped = self.df.groupby("keyword")["date"].apply(lambda s: list(s.sort_values()))
        ref_dates = grouped.iloc[0]
        self.assertEqual(len(ref_dates), 61)
        self.assertEqual(ref_dates[0], pd.Timestamp("2021-12-01"))
        self.assertEqual(ref_dates[-1], pd.Timestamp("2026-12-01"))

        for kw, dates in grouped.items():
            self.assertEqual(dates, ref_dates, f"Date misalignment for {kw}")
            self.assertEqual(len(dates), len(set(dates)), f"Duplicate dates for {kw}")

        partial_dates = sorted(self.df.loc[self.df["is_partial_month"], "date"].unique())
        self.assertEqual(partial_dates, [pd.Timestamp("2026-12-01")])
        self.assertEqual(int(self.df["is_partial_month"].sum()), 5)

    def test_date_alignment_validator_catches_missing_month(self) -> None:
        broken = self.df.iloc[1:].copy()
        with self.assertRaises(ValueError):
            validate_monthly_alignment(broken)

    def test_no_unexpected_missing_or_infinite_values(self) -> None:
        required_non_null = [
            "date",
            "year_month",
            "year",
            "month",
            "keyword",
            "keyword_slug",
            "interest_index",
            "is_partial_month",
            "is_independently_normalized",
            "source_file",
        ]
        for col in required_non_null:
            self.assertEqual(
                int(self.df[col].isna().sum()),
                0,
                f"Unexpected null values found in required column {col!r}",
            )

        # MoM: 5 first-month nulls + 5 partial Dec 2026 nulls = 10
        self.assertEqual(int(self.df["mom_pct_change"].isna().sum()), 10)
        # YoY: 60 first-year nulls + 5 partial Dec 2026 nulls = 65
        self.assertEqual(int(self.df["yoy_pct_change"].isna().sum()), 65)

        for col in ("interest_index", "mom_pct_change", "yoy_pct_change"):
            vals = self.df[col].dropna().to_numpy(dtype="float64")
            self.assertTrue(bool(np.isfinite(vals).all()), f"Non-finite values in {col}")

    def test_partial_months_have_null_pct_changes(self) -> None:
        partial_rows = self.df[self.df["is_partial_month"]]
        self.assertEqual(len(partial_rows), 5)
        self.assertTrue(partial_rows["mom_pct_change"].isna().all())
        self.assertTrue(partial_rows["yoy_pct_change"].isna().all())
        # Original interest_index values must be preserved unmodified
        expected_dec_2026 = {
            "Adidas Shoes": 94,
            "Nike Shoes": 86,
            "Running Shoes": 100,
            "Sneakers": 61,
            "Sports Shoes": 100,
        }
        actual_dec_2026 = dict(
            zip(partial_rows["keyword"].tolist(), partial_rows["interest_index"].astype(int).tolist())
        )
        self.assertEqual(actual_dec_2026, expected_dec_2026)

    def test_keyword_identification(self) -> None:
        expected_kws = sorted(config.EXPECTED_GOOGLE_TRENDS_KEYWORDS)
        actual_kws = sorted(self.df["keyword"].unique().tolist())
        self.assertEqual(actual_kws, expected_kws)

        expected_slugs = sorted(slugify_keyword(k) for k in expected_kws)
        actual_slugs = sorted(self.df["keyword_slug"].unique().tolist())
        self.assertEqual(actual_slugs, expected_slugs)

        self.assertTrue((self.df.groupby("keyword")["source_file"].nunique() == 1).all())

        for kw in actual_kws:
            self.assertNotIn(".csv", kw.lower())
        for slug in actual_slugs:
            self.assertNotIn("csv", slug.lower())

        nike_sources = self.df.loc[self.df["keyword"] == "Nike Shoes", "source_file"].unique()
        self.assertEqual(list(nike_sources), ["nike_shoes_interest.csv.csv"])

    def test_independent_normalization_guardrails(self) -> None:
        self.assertTrue(bool(self.df["is_independently_normalized"].all()))
        self.assertTrue(((self.df["interest_index"] >= 0) & (self.df["interest_index"] <= 100)).all())

        for kw, grp in self.df.groupby("keyword"):
            actual_max = int(grp["interest_index"].max())
            self.assertEqual(actual_max, 100, f"Expected independent peak=100 for {kw}")

    def test_full_table_mom_and_yoy_independent_verification(self) -> None:
        checked = 0
        for kw, grp in self.df.sort_values(["keyword", "date"]).groupby("keyword"):
            vals = grp["interest_index"].astype("float64").to_numpy()
            partial = grp["is_partial_month"].to_numpy(dtype=bool)
            mom_actual = grp["mom_pct_change"].to_numpy(dtype="float64")
            yoy_actual = grp["yoy_pct_change"].to_numpy(dtype="float64")

            for i in range(len(grp)):
                checked += 1
                if i == 0 or partial[i] or partial[i - 1] or vals[i - 1] == 0:
                    self.assertTrue(np.isnan(mom_actual[i]), f"Expected NaN MoM for {kw} idx={i}")
                else:
                    exp_mom = round((vals[i] - vals[i - 1]) / vals[i - 1] * 100.0, 2)
                    self.assertAlmostEqual(mom_actual[i], exp_mom, places=6)

                if i < 12 or partial[i] or partial[i - 12] or vals[i - 12] == 0:
                    self.assertTrue(np.isnan(yoy_actual[i]), f"Expected NaN YoY for {kw} idx={i}")
                else:
                    exp_yoy = round((vals[i] - vals[i - 12]) / vals[i - 12] * 100.0, 2)
                    self.assertAlmostEqual(yoy_actual[i], exp_yoy, places=6)

        self.assertEqual(checked, 305)

    def test_zero_denominator_handling(self) -> None:
        s = pd.Series([0, 10, 20, 0, 0], dtype="int16")
        pct = safe_pct_change(s, periods=1)
        self.assertTrue(np.isnan(pct.iloc[0]))  # no prior
        self.assertTrue(np.isnan(pct.iloc[1]))  # prior == 0 -> NaN, NOT inf
        self.assertAlmostEqual(float(pct.iloc[2]), 100.0, places=2)
        self.assertAlmostEqual(float(pct.iloc[3]), -100.0, places=2)
        self.assertTrue(np.isnan(pct.iloc[4]))  # prior == 0 -> NaN, NOT NaN/inf bug
        self.assertTrue(bool(np.isfinite(pct.dropna().to_numpy()).all()))

        synth = pd.DataFrame(
            {
                "keyword_slug": ["kw_a", "kw_a", "kw_a", "kw_b", "kw_b"],
                "date": pd.to_datetime(
                    ["2025-01-01", "2025-02-01", "2025-03-01", "2025-01-01", "2025-02-01"]
                ),
                "interest_index": [0, 25, 50, 10, 20],
                "is_partial_month": [False, False, True, False, False],
            }
        )
        res = compute_keyword_pct_changes(synth)
        self.assertTrue(np.isnan(res.loc[1, "mom_pct_change"]))  # zero denominator
        self.assertTrue(np.isnan(res.loc[2, "mom_pct_change"]))  # partial month
        self.assertTrue(np.isnan(res.loc[3, "mom_pct_change"]))  # new keyword boundary
        self.assertAlmostEqual(float(res.loc[4, "mom_pct_change"]), 100.0, places=2)

    def test_keywords_dimension_metadata_and_peaks(self) -> None:
        self.assertEqual(len(self.kw_df), 5)
        self.assertTrue(bool(self.kw_df["is_independently_normalized"].all()))
        self.assertTrue((self.kw_df["export_date"] == date(2026, 12, 20)).all())
        self.assertTrue((self.kw_df["total_months"] == 61).all())
        self.assertTrue((self.kw_df["complete_months"] == 60).all())
        self.assertTrue((self.kw_df["series_max"] == 100).all())
        self.assertTrue((self.kw_df["peak_interest_index"] == 100).all())
        self.assertEqual(int(self.kw_df["normalization_warning"].isna().sum()), 0)

        expected_peaks = {
            "Adidas Shoes": (date(2023, 1, 1), False, 58),
            "Nike Shoes": (date(2023, 1, 1), False, 54),
            "Running Shoes": (date(2026, 12, 1), True, 30),
            "Sneakers": (date(2025, 3, 1), False, 31),
            "Sports Shoes": (date(2026, 12, 1), True, 49),
        }
        for row in self.kw_df.itertuples(index=False):
            exp_peak_date, exp_partial, exp_min = expected_peaks[row.keyword]
            self.assertEqual(row.peak_date, exp_peak_date)
            self.assertEqual(bool(row.peak_is_partial_month), exp_partial)
            self.assertEqual(int(row.series_min), exp_min)
            if exp_partial:
                self.assertIn("partial month 2026-12", row.normalization_warning)

    def test_build_function_respects_custom_reference_date(self) -> None:
        fact_future, kw_future = build_google_trends_tables(reference_date=date(2027, 1, 15))
        self.assertEqual(int(fact_future["is_partial_month"].sum()), 0)
        self.assertTrue((kw_future["complete_months"] == 61).all())
        self.assertEqual(int(fact_future["mom_pct_change"].isna().sum()), 5)
        self.assertEqual(int(fact_future["yoy_pct_change"].isna().sum()), 60)


if __name__ == "__main__":
    unittest.main(verbosity=2)
