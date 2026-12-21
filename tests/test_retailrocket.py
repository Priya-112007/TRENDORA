"""Verification tests for TRENDORA's RetailRocket Phase 1 processing pipeline."""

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
from src.prepare_retailrocket import (  # noqa: E402
    MS_PER_DAY,
    STATUS_AFTER_LAST,
    STATUS_BEFORE_FIRST,
    STATUS_KNOWN,
    STATUS_UNAVAILABLE,
    build_dim_category,
    build_event_state_history,
    compute_global_sequence_flags,
)


class TestRetailRocketPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp_dir = config.configure_session_temp_dir()
        cls.paths = {
            "fact_events": config.RETAILROCKET_FACT_EVENTS_PARQUET,
            "cat_snaps": config.RETAILROCKET_CAT_SNAPSHOTS_PARQUET,
            "avail_snaps": config.RETAILROCKET_AVAIL_SNAPSHOTS_PARQUET,
            "dim_category": config.RETAILROCKET_DIM_CATEGORY_PARQUET,
            "dim_item": config.RETAILROCKET_DIM_ITEM_PARQUET,
            "state_history": config.RETAILROCKET_EVENT_STATE_HISTORY_PARQUET,
            "daily_funnel": config.RETAILROCKET_FACT_DAILY_FUNNEL_PARQUET,
            "daily_seq": config.RETAILROCKET_FACT_DAILY_SEQUENTIAL_PARQUET,
            "item_funnel": config.RETAILROCKET_FACT_ITEM_FUNNEL_PARQUET,
        }
        cls.tables = {k: pq.read_table(p) for k, p in cls.paths.items()}
        cls.events = cls.tables["fact_events"].to_pandas()
        cls.cat_snaps = cls.tables["cat_snaps"].to_pandas()
        cls.avail_snaps = cls.tables["avail_snaps"].to_pandas()
        cls.dim_cat = cls.tables["dim_category"].to_pandas()
        cls.dim_item = cls.tables["dim_item"].to_pandas()
        cls.state_hist = cls.tables["state_history"].to_pandas()
        cls.daily_funnel = cls.tables["daily_funnel"].to_pandas()
        cls.daily_seq = cls.tables["daily_seq"].to_pandas()
        cls.item_funnel = cls.tables["item_funnel"].to_pandas()

    def test_temp_dir_on_d_drive_and_writable(self) -> None:
        expected = str((PROJECT_ROOT / ".tmp").resolve())
        self.assertEqual(str(self.tmp_dir), expected)
        self.assertTrue(expected.upper().startswith("D:\\"))
        self.assertEqual(os.environ.get("TEMP"), expected)
        self.assertEqual(tempfile.gettempdir(), expected)

    def test_all_outputs_exist_and_power_bi_schemas(self) -> None:
        for name, path in self.paths.items():
            self.assertTrue(path.is_file(), f"Missing output {name}: {path}")
            self.assertGreater(path.stat().st_size, 0, f"Empty output {name}: {path}")
            tbl = self.tables[name]
            for field in tbl.schema:
                self.assertFalse(
                    pa.types.is_large_string(field.type),
                    f"{name}.{field.name} must use UTF-8 string, not large_string",
                )

        ev_schema = {f.name: f.type for f in self.tables["fact_events"].schema}
        self.assertEqual(ev_schema["event_ts_utc"], pa.timestamp("ms", tz="UTC"))
        self.assertEqual(ev_schema["event_date"], pa.date32())
        self.assertEqual(ev_schema["event"], pa.string())
        self.assertEqual(ev_schema["timestamp_ms"], pa.int64())

        for snap_name in ("cat_snaps", "avail_snaps"):
            s = {f.name: f.type for f in self.tables[snap_name].schema}
            self.assertEqual(s["snapshot_ts_utc"], pa.timestamp("ms", tz="UTC"))
            self.assertEqual(s["snapshot_date"], pa.date32())

    def test_event_row_counts_dedup_and_types(self) -> None:
        # 2,756,101 raw - 460 exact duplicates = 2,755,641
        self.assertEqual(len(self.events), 2_755_641)
        self.assertEqual(
            int(
                self.events.duplicated(
                    subset=["timestamp_ms", "visitorid", "event", "itemid", "transactionid"]
                ).sum()
            ),
            0,
        )

        # Event type preservation (94 duplicate views and 366 duplicate carts removed; 0 tx)
        counts = self.events["event"].value_counts().to_dict()
        self.assertEqual(
            counts,
            {"view": 2_664_218, "addtocart": 68_966, "transaction": 22_457},
        )

        # Deterministic sequential event_id 0..N-1
        np.testing.assert_array_equal(
            self.events["event_id"].to_numpy(), np.arange(len(self.events), dtype=np.int32)
        )
        # Sorted monotonically by timestamp_ms
        self.assertTrue(bool(self.events["timestamp_ms"].is_monotonic_increasing))

        # Preserve duplicate (transactionid, itemid) pairs (123 verified in audit)
        tx_rows = self.events[self.events["event"] == "transaction"]
        dup_tx_item = int(tx_rows.duplicated(subset=["transactionid", "itemid"]).sum())
        self.assertGreaterEqual(dup_tx_item, 123)
        self.assertEqual(int(tx_rows["transactionid"].nunique()), 17_672)

    def test_event_timestamps_and_null_invariants(self) -> None:
        for col in ("event_id", "timestamp_ms", "event_ts_utc", "event_date", "visitorid", "itemid", "event"):
            self.assertEqual(int(self.events[col].isna().sum()), 0, f"Null in {col}")

        # transactionid must be present iff event == 'transaction'
        tx_mask = self.events["event"] == "transaction"
        self.assertEqual(int(self.events.loc[tx_mask, "transactionid"].isna().sum()), 0)
        self.assertEqual(int(self.events.loc[~tx_mask, "transactionid"].notna().sum()), 0)

        # Exact min/max timestamps match raw audit
        self.assertEqual(int(self.events["timestamp_ms"].min()), 1430622004384)
        self.assertEqual(int(self.events["timestamp_ms"].max()), 1442545187788)
        self.assertEqual(self.events["event_date"].min(), date(2015, 5, 3))
        self.assertEqual(self.events["event_date"].max(), date(2015, 9, 18))

        # Check exact UTC date derivation on all rows
        expected_days = (self.events["timestamp_ms"].to_numpy(dtype=np.int64) // MS_PER_DAY)
        actual_days = (
            self.tables["fact_events"].column("event_date").cast(pa.int32()).to_numpy()
        )
        np.testing.assert_array_equal(actual_days, expected_days)

    def test_snapshot_uniqueness_and_missing_june_week(self) -> None:
        self.assertEqual(len(self.cat_snaps), 788_214)
        self.assertEqual(len(self.avail_snaps), 1_503_639)

        self.assertEqual(
            int(self.cat_snaps.duplicated(subset=["itemid", "snapshot_timestamp_ms"]).sum()), 0
        )
        self.assertEqual(
            int(self.avail_snaps.duplicated(subset=["itemid", "snapshot_timestamp_ms"]).sum()), 0
        )

        # Exactly 18 weekly Sunday snapshots; missing 2015-06-21 MUST NOT be invented
        cat_dates = sorted(self.cat_snaps["snapshot_date"].unique().tolist())
        avail_dates = sorted(self.avail_snaps["snapshot_date"].unique().tolist())
        self.assertEqual(cat_dates, avail_dates)
        self.assertEqual(len(cat_dates), 18)
        self.assertNotIn(date(2015, 6, 21), cat_dates)
        self.assertEqual(cat_dates[0], date(2015, 5, 10))
        self.assertEqual(cat_dates[-1], date(2015, 9, 13))

        # available values strictly {0, 1}
        self.assertEqual(set(self.avail_snaps["available"].unique().tolist()), {0, 1})

    def test_category_hierarchy_and_unknown_record(self) -> None:
        self.assertEqual(len(self.dim_cat), 1_670)  # 1,669 real + 1 Unknown
        self.assertEqual(int(self.dim_cat["categoryid"].duplicated().sum()), 0)

        unknown = self.dim_cat[self.dim_cat["is_unknown"]]
        self.assertEqual(len(unknown), 1)
        self.assertEqual(int(unknown["categoryid"].iloc[0]), config.RETAILROCKET_UNKNOWN_CATEGORY_ID)
        self.assertEqual(unknown["path_str"].iloc[0], "Unknown")
        self.assertEqual(int(unknown["depth"].iloc[0]), -1)

        real = self.dim_cat[~self.dim_cat["is_unknown"]]
        self.assertEqual(len(real), 1_669)
        self.assertEqual(int((real["depth"] == 0).sum()), 25)
        self.assertEqual(int(real["depth"].max()), 5)
        self.assertEqual(int(real["parentid"].isna().sum()), 25)
        # Ensure no invented text names appear in real category path_str
        self.assertTrue(all(all(tok.isdigit() for tok in p.split(" > ")) for p in real["path_str"]))

    def test_dim_item_coverage_and_change_flags(self) -> None:
        # 417,053 in properties + 49,815 event-only = 466,868
        self.assertEqual(len(self.dim_item), 466_868)
        self.assertEqual(int(self.dim_item["itemid"].duplicated().sum()), 0)
        self.assertEqual(int(self.dim_item["in_item_properties"].sum()), 417_053)
        self.assertEqual(int(self.dim_item["in_events"].sum()), 235_061)
        self.assertEqual(int(self.dim_item["category_changed_flag"].sum()), 23_352)
        self.assertEqual(int(self.dim_item["available_changed_flag"].sum()), 67_001)

        missing_props = self.dim_item[~self.dim_item["in_item_properties"]]
        self.assertEqual(len(missing_props), 49_815)
        self.assertTrue(missing_props["latest_categoryid"].isna().all())
        self.assertTrue(missing_props["latest_available"].isna().all())

    def test_backward_asof_state_history_no_future_leakage(self) -> None:
        self.assertEqual(len(self.state_hist), len(self.events))
        np.testing.assert_array_equal(
            self.state_hist["event_id"].to_numpy(), self.events["event_id"].to_numpy()
        )

        first_snap_ms = int(self.cat_snaps["snapshot_timestamp_ms"].min())
        last_snap_ms = int(self.cat_snaps["snapshot_timestamp_ms"].max())
        ev_ts = self.state_hist["event_timestamp_ms"].to_numpy(dtype=np.int64)

        for prefix, val_col, ts_col, status_col, unknown_val in (
            ("category", "categoryid_at_event", "category_snapshot_ts_ms", "category_status", -1),
            ("available", "available_at_event", "available_snapshot_ts_ms", "available_status", None),
        ):
            status = self.state_hist[status_col]
            known = status == STATUS_KNOWN
            before_first = status == STATUS_BEFORE_FIRST
            after_last = status == STATUS_AFTER_LAST
            unavail = status == STATUS_UNAVAILABLE

            self.assertEqual(int((known | before_first | after_last | unavail).sum()), len(self.state_hist))

            # Known rows MUST satisfy snapshot_ts <= event_ts <= global_last_snapshot_ms
            snap_ts_known = self.state_hist.loc[known, ts_col].to_numpy(dtype=np.int64)
            ev_ts_known = ev_ts[known.to_numpy()]
            self.assertTrue(bool(np.all(snap_ts_known <= ev_ts_known)), f"Future leakage in {prefix}")
            self.assertTrue(bool(np.all(ev_ts_known <= last_snap_ms)), f"Forward-fill past last snap in {prefix}")

            # Events before first snapshot can NEVER be known_at_event_time
            self.assertFalse(bool((known & (ev_ts < first_snap_ms)).any()))
            # Events after last snapshot can NEVER be known_at_event_time (no silent forward-fill)
            self.assertFalse(bool((known & (ev_ts > last_snap_ms)).any()))

            # Non-known rows must carry NULL snapshot_ts and Unknown/NULL value
            non_known = ~known
            self.assertTrue(self.state_hist.loc[non_known, ts_col].isna().all())
            if unknown_val is None:
                self.assertTrue(self.state_hist.loc[non_known, val_col].isna().all())
            else:
                self.assertTrue((self.state_hist.loc[non_known, val_col] == unknown_val).all())

    def test_synthetic_backward_asof_edge_cases(self) -> None:
        cat_df = pd.DataFrame(
            {
                "itemid": [1, 1, 2],
                "snapshot_timestamp_ms": [200, 400, 300],
                "categoryid": [10, 20, 30],
            }
        )
        avail_df = pd.DataFrame(
            {
                "itemid": [1, 1, 2],
                "snapshot_timestamp_ms": [200, 400, 300],
                "available": [0, 1, 1],
            }
        )
        ev_df = pd.DataFrame(
            {
                "event_id": [0, 1, 2, 3, 4, 5],
                "itemid": [1, 1, 1, 1, 2, 999],
                "timestamp_ms": [100, 200, 350, 500, 250, 300],
            }
        )
        res = build_event_state_history(ev_df, cat_df, avail_df)
        by_id = res.set_index("event_id")

        # event 0: before item 1's first snapshot (200)
        self.assertEqual(by_id.loc[0, "category_status"], STATUS_BEFORE_FIRST)
        self.assertEqual(int(by_id.loc[0, "categoryid_at_event"]), -1)
        self.assertTrue(pd.isna(by_id.loc[0, "available_at_event"]))
        # event 1: exact match at 200
        self.assertEqual(by_id.loc[1, "category_status"], STATUS_KNOWN)
        self.assertEqual(int(by_id.loc[1, "categoryid_at_event"]), 10)
        self.assertEqual(int(by_id.loc[1, "available_at_event"]), 0)
        # event 2: between 200 and 400 -> must pick 200 (never future 400!)
        self.assertEqual(by_id.loc[2, "category_status"], STATUS_KNOWN)
        self.assertEqual(int(by_id.loc[2, "categoryid_at_event"]), 10)
        self.assertEqual(int(by_id.loc[2, "category_snapshot_ts_ms"]), 200)
        # event 3: after global last snapshot (400) -> no silent forward-fill
        self.assertEqual(by_id.loc[3, "category_status"], STATUS_AFTER_LAST)
        self.assertEqual(int(by_id.loc[3, "categoryid_at_event"]), -1)
        self.assertTrue(pd.isna(by_id.loc[3, "available_at_event"]))
        # event 4: item 2 has only future snapshot (300)
        self.assertEqual(by_id.loc[4, "category_status"], STATUS_BEFORE_FIRST)
        self.assertEqual(int(by_id.loc[4, "categoryid_at_event"]), -1)
        # event 5: item 999 missing from item_properties
        self.assertEqual(by_id.loc[5, "category_status"], STATUS_UNAVAILABLE)
        self.assertEqual(int(by_id.loc[5, "categoryid_at_event"]), -1)

    def test_synthetic_sequence_flags_and_determinism(self) -> None:
        ev = pd.DataFrame(
            {
                "event_id": [0, 1, 2, 3, 4, 5],
                "visitorid": [10, 10, 10, 10, 20, 20],
                "itemid": [100, 100, 100, 100, 100, 200],
                "timestamp_ms": [1000, 2000, 2000, 3000, 1500, 2500],
                "event_date": [1, 1, 1, 1, 1, 1],
                # visitor 10/item 100: cart(1000) -> view(2000) + cart(2000) -> tx(3000)
                # visitor 20/item 100: tx(1500) with NO prior view/cart for visitor 20
                "event": ["addtocart", "view", "addtocart", "transaction", "transaction", "view"],
            }
        )
        res1 = compute_global_sequence_flags(ev).set_index("event_id")
        res2 = compute_global_sequence_flags(ev.sample(frac=1.0, random_state=42)).set_index("event_id")
        pd.testing.assert_frame_equal(res1.sort_index(), res2.sort_index())

        self.assertFalse(bool(res1.loc[0, "cart_has_prior_view"]))
        self.assertTrue(bool(res1.loc[2, "cart_has_prior_view"]))  # same-ms tie-break view < cart
        self.assertTrue(bool(res1.loc[3, "tx_has_prior_view_and_cart"]))
        self.assertFalse(bool(res1.loc[4, "tx_has_prior_view"]))  # no cross-visitor bleed

    def test_analytical_tables_reconcile(self) -> None:
        # fact_daily_funnel reconciles with fact_events
        self.assertEqual(int(self.daily_funnel["event_count"].sum()), len(self.events))
        self.assertEqual(
            int(self.daily_funnel.duplicated(subset=["event_date", "event_type"]).sum()), 0
        )

        # fact_item_funnel reconciles with fact_events & fact_daily_sequential
        self.assertEqual(len(self.item_funnel), 235_061)
        self.assertEqual(int(self.item_funnel["view_count"].sum()), 2_664_218)
        self.assertEqual(int(self.item_funnel["addtocart_count"].sum()), 68_966)
        self.assertEqual(int(self.item_funnel["transaction_event_count"].sum()), 22_457)
        self.assertTrue(
            (self.item_funnel["distinct_transaction_count"] <= self.item_funnel["transaction_event_count"]).all()
        )
        self.assertEqual(
            int(self.item_funnel["carts_with_prior_view"].sum()),
            int(self.daily_seq["carts_with_prior_view"].sum()),
        )
        self.assertEqual(
            int(self.item_funnel["tx_events_with_prior_view"].sum()),
            int(self.daily_seq["tx_events_with_prior_view"].sum()),
        )
        self.assertEqual(
            int(self.item_funnel["tx_events_with_prior_cart"].sum()),
            int(self.daily_seq["tx_events_with_prior_cart"].sum()),
        )

        # Repeat view pairs verified directly against deduplicated fact_events
        # (44 pairs in raw events were only repeats due to exact duplicate view rows)
        ev_views = self.events[self.events["event"] == "view"]
        expected_repeat_pairs = int((ev_views.groupby(["visitorid", "itemid"]).size() >= 2).sum())
        self.assertEqual(expected_repeat_pairs, 306_548)
        self.assertEqual(int(self.item_funnel["repeat_view_pairs"].sum()), expected_repeat_pairs)

        # No aggregate ratio labeled as conversion probability
        for col in self.item_funnel.columns:
            self.assertNotIn("probability", col.lower())
        for col in self.daily_seq.columns:
            self.assertNotIn("probability", col.lower())

    def test_dim_category_deterministic(self) -> None:
        c1 = build_dim_category()
        c2 = build_dim_category()
        pd.testing.assert_frame_equal(c1, c2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
