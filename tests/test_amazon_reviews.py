"""Verification tests for TRENDORA's Amazon Reviews 2023 Phase 2 processing pipeline."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src import config  # noqa: E402
from src.prepare_amazon_reviews import (  # noqa: E402
    build_monthly_trends,
    build_product_summary,
    canonical_review_digest,
    classify_footwear_category,
    compute_keyword_flags,
    normalize_price,
    review_id_from_digest,
    utc_date_fields,
)


class TestAmazonReviewsPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp_dir = config.configure_session_temp_dir()
        cls.paths = {
            "meta": config.AMAZON_PROCESSED_META_PARQUET,
            "analytics": config.AMAZON_PROCESSED_REVIEWS_ANALYTICS_PARQUET,
            "text": config.AMAZON_PROCESSED_REVIEWS_TEXT_PARQUET,
            "monthly": config.AMAZON_PROCESSED_MONTHLY_TRENDS_PARQUET,
            "product": config.AMAZON_PROCESSED_PRODUCT_SUMMARY_PARQUET,
        }
        cls.tables = {k: pq.read_table(p) for k, p in cls.paths.items()}
        cls.meta_df = cls.tables["meta"].to_pandas()
        cls.an_df = cls.tables["analytics"].to_pandas()
        cls.monthly_df = cls.tables["monthly"].to_pandas()
        cls.prod_df = cls.tables["product"].to_pandas()

    def test_temp_dir_on_d_drive_and_writable(self) -> None:
        expected = str((PROJECT_ROOT / ".tmp").resolve())
        self.assertEqual(str(self.tmp_dir), expected)
        self.assertTrue(expected.upper().startswith("D:\\"))
        self.assertEqual(os.environ.get("TEMP"), expected)
        self.assertEqual(tempfile.gettempdir(), expected)

    def test_category_whitelist_and_exclusions_unit(self) -> None:
        # Must include strict Shoes + track & field spikes
        ok, _, sub = classify_footwear_category(
            ["Clothing, Shoes & Jewelry", "Women", "Shoes", "Athletic", "Running", "Track & Field & Cross Country"]
        )
        self.assertTrue(ok)
        self.assertIn("track & field", sub)

        ok, _, sub = classify_footwear_category(
            ["Clothing, Shoes & Jewelry", "Men", "Shoes", "Athletic", "Running"]
        )
        self.assertTrue(ok)
        self.assertEqual(sub, "athletic > running")

        # Must exclude root-only, accessories, jewelry/watch, inserts, Boot Shop, flat front
        exclusions = [
            (["Clothing, Shoes & Jewelry"], "excluded_no_exact_shoes_node"),
            ([], "excluded_missing_categories"),
            (["Shoe, Jewelry & Watch Accessories", "Shoe Care & Accessories", "Insoles"], "excluded_root_shoe_jewelry_watch_accessories"),
            (["Clothing, Shoes & Jewelry", "Shoe, Jewelry & Watch Accessories", "Jewelry Accessories"], "excluded_branch_shoe_jewelry_watch_accessories"),
            (["Clothing, Shoes & Jewelry", "Women", "Shoes", "Shoe Care & Accessories", "Shoelaces"], "excluded_shoe_care_or_accessory"),
            (["Clothing, Shoes & Jewelry", "Men", "Shoes", "Shoe Inserts"], "excluded_shoe_care_or_accessory"),
            (["Clothing, Shoes & Jewelry", "Boot Shop", "Women", "Chelsea"], "excluded_no_exact_shoes_node"),
            (["Clothing, Shoes & Jewelry", "Women", "Clothing", "Pants", "Flat Front"], "excluded_no_exact_shoes_node"),
            (["Clothing, Shoes & Jewelry", "Women", "Clothing", "Dresses"], "excluded_no_exact_shoes_node"),
        ]
        for cats, expected_reason in exclusions:
            ok, reason, _ = classify_footwear_category(cats)
            self.assertFalse(ok, f"Should exclude {cats}")
            self.assertEqual(reason, expected_reason, f"Wrong reason for {cats}")

    def test_price_normalization_unit(self) -> None:
        self.assertEqual(normalize_price("—"), (None, False, True))
        self.assertEqual(normalize_price("-"), (None, False, True))
        self.assertEqual(normalize_price("N/A"), (None, False, True))
        self.assertEqual(normalize_price(None), (None, False, False))
        self.assertEqual(normalize_price(0.0), (0.0, True, False))
        self.assertEqual(normalize_price(49.99), (49.99, False, False))

    def test_keyword_flags_unit(self) -> None:
        flags = compute_keyword_flags(
            "Nike Air Zoom Pegasus Running Shoe",
            "Nike",
            ["Clothing, Shoes & Jewelry", "Men", "Shoes", "Athletic", "Running"],
        )
        self.assertTrue(flags["is_nike"])
        self.assertFalse(flags["is_adidas"])
        self.assertTrue(flags["is_running"])
        self.assertTrue(flags["is_sports_athletic"])

    def test_canonical_dedup_and_review_id_determinism(self) -> None:
        r1 = {"user_id": "U1", "asin": "A1", "parent_asin": "P1", "timestamp": 1609459200000, "rating": 5.0, "title": "Great", "text": "Loved them!", "images": []}
        r2 = {"images": [], "text": "Loved them!", "title": "Great", "rating": 5.0, "timestamp": 1609459200000, "parent_asin": "P1", "asin": "A1", "user_id": "U1"}
        r3 = dict(r1, text="Loved them.")  # 1-char difference must yield different digest & ID

        d1 = canonical_review_digest(r1)
        d2 = canonical_review_digest(r2)
        d3 = canonical_review_digest(r3)
        self.assertEqual(d1, d2)
        self.assertNotEqual(d1, d3)
        self.assertEqual(review_id_from_digest(d1), review_id_from_digest(d2))
        self.assertNotEqual(review_id_from_digest(d1), review_id_from_digest(d3))
        self.assertEqual(len(review_id_from_digest(d1)), 32)

    def test_utc_timestamp_conversion_unit(self) -> None:
        # 2021-01-01 00:00:00.000 UTC
        ed, yr, ym = utc_date_fields(1609459200000)
        self.assertEqual((yr, ym), (2021, "2021-01"))
        self.assertEqual(date.fromordinal(date(1970, 1, 1).toordinal() + ed), date(2021, 1, 1))
        # 2023-09-13 01:01:34.664 UTC
        ed2, yr2, ym2 = utc_date_fields(1694566894664)
        self.assertEqual((yr2, ym2), (2023, "2023-09"))
        self.assertEqual(date.fromordinal(date(1970, 1, 1).toordinal() + ed2), date(2023, 9, 13))

    def test_all_outputs_exist_and_power_bi_schemas(self) -> None:
        for name, path in self.paths.items():
            self.assertTrue(path.is_file(), f"Missing {name}: {path}")
            self.assertGreater(path.stat().st_size, 0, f"Empty {name}: {path}")
            tbl = self.tables[name]
            for field in tbl.schema:
                self.assertFalse(
                    pa.types.is_large_string(field.type),
                    f"{name}.{field.name} must use UTF-8 string, not large_string",
                )
                if pa.types.is_list(field.type):
                    self.assertFalse(
                        pa.types.is_large_string(field.type.value_type),
                        f"{name}.{field.name} list element must use string, not large_string",
                    )

        # Analytics table must NOT contain raw text or image payloads
        an_cols = set(self.an_df.columns)
        for forbidden in ("text", "title", "images", "videos", "details"):
            self.assertNotIn(forbidden, an_cols)

        # Metadata must NOT contain bought_together, images, videos, details
        meta_cols = set(self.meta_df.columns)
        for forbidden in ("bought_together", "images", "videos", "details"):
            self.assertNotIn(forbidden, meta_cols)

        # Date columns must be date32[day]
        self.assertEqual(self.tables["analytics"].schema.field("review_date").type, pa.date32())
        self.assertEqual(self.tables["text"].schema.field("review_date").type, pa.date32())
        self.assertEqual(self.tables["product"].schema.field("first_review_date").type, pa.date32())
        self.assertEqual(self.tables["product"].schema.field("last_review_date").type, pa.date32())

    def test_metadata_strict_shoes_and_price_flags(self) -> None:
        self.assertEqual(int(self.meta_df["parent_asin"].duplicated().sum()), 0)
        # Track & field spikes MUST be included
        tf_count = int(self.meta_df["footwear_subcategory"].str.contains("track & field", case=False, na=False).sum())
        self.assertGreater(tf_count, 2000)
        # No "Shoe, Jewelry & Watch Accessories" anywhere in categories
        has_sjwa = self.meta_df["categories"].apply(
            lambda lst: any("shoe, jewelry & watch accessories" in str(x).lower() for x in lst)
        )
        self.assertEqual(int(has_sjwa.sum()), 0)

        # Placeholders must have price == NULL
        ph = self.meta_df["price_was_placeholder"]
        self.assertTrue(self.meta_df.loc[ph, "price"].isna().all())

        # price_is_zero must match price == 0.0
        pz = self.meta_df["price_is_zero"]
        self.assertTrue((self.meta_df.loc[pz, "price"] == 0.0).all())
        non_pz_valid = (~pz) & self.meta_df["price"].notna()
        self.assertTrue((self.meta_df.loc[non_pz_valid, "price"] > 0.0).all())

    def test_reviews_window_dedup_and_join_integrity(self) -> None:
        # Date window strictly within 2021-01-01 .. 2023-09-13 (no fabricated dates)
        self.assertGreaterEqual(self.an_df["review_date"].min(), date(2021, 1, 1))
        self.assertLessEqual(self.an_df["review_date"].max(), date(2023, 9, 13))
        self.assertEqual(set(self.an_df["review_year"].unique().tolist()), {2021, 2022, 2023})

        # Unique review_id in analytics
        self.assertEqual(int(self.an_df["review_id"].duplicated().sum()), 0)

        # Exact 100% join to footwear_metadata parent_asin
        meta_asins = set(self.meta_df["parent_asin"].tolist())
        rev_asins = set(self.an_df["parent_asin"].tolist())
        self.assertTrue(rev_asins.issubset(meta_asins))

        # Exact matching review_id sets and row counts across analytics & text tables
        an_tbl_ids = self.tables["analytics"].column("review_id")
        tx_tbl_ids = self.tables["text"].column("review_id")
        self.assertEqual(len(an_tbl_ids), len(tx_tbl_ids))
        # Both are sorted by (review_date, review_id), so element-wise equality proves exact set & order match!
        self.assertTrue(an_tbl_ids.equals(tx_tbl_ids))

    def test_empty_text_negative_helpful_and_partial_flags(self) -> None:
        # Negative helpful votes preserved (never converted to 0) and flagged
        neg_mask = self.an_df["is_negative_helpful_vote"]
        self.assertTrue((self.an_df.loc[neg_mask, "helpful_vote"] < 0).all())
        self.assertTrue((self.an_df.loc[~neg_mask, "helpful_vote"] >= 0).all())

        # Partial period flag on analytics matches 2023-09
        self.assertTrue((self.an_df.loc[self.an_df["is_partial_period"], "review_month"] == "2023-09").all())
        self.assertTrue((self.an_df.loc[~self.an_df["is_partial_period"], "review_month"] != "2023-09").all())

        # Verify empty text flag matches actual text table contents
        tx_texts = self.tables["text"].column("text").to_pylist()
        has_text_flags = self.an_df["has_review_text"].to_numpy()
        # Check exact total count of empty/whitespace texts matches ~has_review_text
        actual_empty = sum(1 for t in tx_texts if t is None or not t.strip())
        self.assertEqual(actual_empty, int((~has_text_flags).sum()))
        # Empty texts must remain retained in both tables (not dropped)
        self.assertGreater(actual_empty, 0)

    def test_aggregates_reconcile_and_deterministic(self) -> None:
        # Monthly trends
        self.assertEqual(len(self.monthly_df), 33)  # Jan 2021 .. Sep 2023
        self.assertEqual(int(self.monthly_df["review_count"].sum()), len(self.an_df))
        self.assertEqual(
            int(self.monthly_df["verified_purchase_count"].sum()),
            int(self.an_df["verified_purchase"].sum()),
        )
        self.assertEqual(
            int(self.monthly_df["helpful_vote_total"].sum()),
            int(self.an_df["helpful_vote"].sum()),
        )
        self.assertEqual(
            int(self.monthly_df["empty_text_count"].sum()),
            int((~self.an_df["has_review_text"]).sum()),
        )
        sep23 = self.monthly_df[self.monthly_df["review_month"] == "2023-09"]
        self.assertEqual(len(sep23), 1)
        self.assertTrue(bool(sep23["is_partial_month"].iloc[0]))
        self.assertTrue((self.monthly_df.loc[self.monthly_df["review_month"] != "2023-09", "is_partial_month"] == False).all())
        self.assertTrue((self.monthly_df.loc[self.monthly_df["review_year"] == 2023, "is_partial_year"] == True).all())
        self.assertTrue((self.monthly_df.loc[self.monthly_df["review_year"] < 2023, "is_partial_year"] == False).all())

        # Product summary
        self.assertEqual(len(self.prod_df), int(self.an_df["parent_asin"].nunique()))
        self.assertEqual(int(self.prod_df["review_count"].sum()), len(self.an_df))
        rating_sum_cols = (
            self.prod_df["rating_1_count"]
            + self.prod_df["rating_2_count"]
            + self.prod_df["rating_3_count"]
            + self.prod_df["rating_4_count"]
            + self.prod_df["rating_5_count"]
        )
        np.testing.assert_array_equal(
            rating_sum_cols.to_numpy(), self.prod_df["review_count"].to_numpy()
        )
        self.assertEqual(
            int(self.prod_df["helpful_vote_total"].sum()),
            int(self.an_df["helpful_vote"].sum()),
        )
        self.assertTrue((self.prod_df["first_review_date"] <= self.prod_df["last_review_date"]).all())

        # Determinism check on aggregate builders
        m_rerun = build_monthly_trends(self.an_df.iloc[:10_000].sample(frac=1.0, random_state=7))
        m_orig = build_monthly_trends(self.an_df.iloc[:10_000])
        pd.testing.assert_frame_equal(m_rerun, m_orig)

        p_rerun = build_product_summary(self.an_df.iloc[:10_000].sample(frac=1.0, random_state=7))
        p_orig = build_product_summary(self.an_df.iloc[:10_000])
        pd.testing.assert_frame_equal(p_rerun, p_orig)


if __name__ == "__main__":
    unittest.main(verbosity=2)
