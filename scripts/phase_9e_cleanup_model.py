"""TRENDORA Phase 9E — Exact TOM Cleanup Script (DRY RUN BY DEFAULT).

Removes ONLY the 7 verified obsolete objects from the live Power BI Desktop
Analysis Services model at localhost:56012:
  - Calculated table: 'GT YoY Change %' (lineageTag: 890cd679-bf41-4d34-899d-f59adbf8e777)
  - 6 misplaced measures inside 'bi vw_amz_dim_subcategory' (exact name + lineageTag)

Safety guarantees:
  - DRY RUN is the default. Never mutates collections or calls SaveChanges() unless
    --execute is passed explicitly.
  - Verifies exact server, catalog, compatibility level, 14 imported M tables,
    10 user relationships, _Measures shell, and zero relationships on the stray table.
  - Aborts with non-zero exit code without saving if ANY target is missing, duplicated,
    renamed, moved, or has a mismatched lineageTag.
  - Never refreshes data, executes SQL, saves the PBIX, or touches any TMDL file.
"""

from __future__ import annotations

import argparse
import sys
from typing import Any

# Pinned target environment
EXPECTED_HOST = "localhost:56012"
EXPECTED_CATALOG = "3bbb1c5a-92c4-4aac-b680-28d1c178041c"
EXPECTED_COMPAT_LEVEL = 1606

# Pinned local TOM assemblies (already installed with Power BI Desktop on D:\)
CORE_DLL = r"D:\bin\Microsoft.AnalysisServices.Server.Core.dll"
TABULAR_DLL = r"D:\bin\Microsoft.AnalysisServices.Server.Tabular.dll"

# Protected objects (must remain untouched)
MEASURES_TABLE_NAME = "_Measures"
MEASURES_TABLE_TAG = "c7565496-e004-44fe-87f2-76d677cb16a2"
MEASURES_PLACEHOLDER_TAG = "6232fc58-7243-4a08-8d71-cef05f1363a6"
MEASURES_PBI_ID = "ba2c2ce73991490d9d12007ef29b3a20"

PROTECTED_IMPORTED_TABLES = (
    "bi vw_amz_dim_subcategory",
    "bi vw_amz_monthly_subcategory",
    "bi vw_amz_monthly_trends",
    "bi vw_amz_reviewed_products",
    "bi vw_cross_dataset_monthly",
    "bi vw_dim_date_amz",
    "bi vw_dim_date_gt",
    "bi vw_dim_date_rr",
    "bi vw_gt_keywords",
    "bi vw_gt_monthly",
    "bi vw_rr_daily_category_funnel",
    "bi vw_rr_daily_funnel",
    "bi vw_rr_dim_category",
    "bi vw_rr_item_funnel",
)

EXPECTED_USER_RELATIONSHIPS = {
    ("bi vw_amz_monthly_subcategory", "footwear_subcategory", "bi vw_amz_dim_subcategory", "footwear_subcategory", True),
    ("bi vw_amz_monthly_subcategory", "review_month_start", "bi vw_dim_date_amz", "full_date", True),
    ("bi vw_amz_monthly_trends", "review_month_start", "bi vw_dim_date_amz", "full_date", True),
    ("bi vw_amz_reviewed_products", "footwear_subcategory", "bi vw_amz_dim_subcategory", "footwear_subcategory", True),
    ("bi vw_gt_monthly", "date", "bi vw_dim_date_gt", "full_date", True),
    ("bi vw_gt_monthly", "keyword_slug", "bi vw_gt_keywords", "keyword_slug", True),
    ("bi vw_rr_daily_category_funnel", "categoryid_at_event", "bi vw_rr_dim_category", "categoryid", True),
    ("bi vw_rr_daily_category_funnel", "event_date", "bi vw_dim_date_rr", "full_date", True),
    ("bi vw_rr_daily_funnel", "event_date", "bi vw_dim_date_rr", "full_date", True),
    ("bi vw_rr_item_funnel", "latest_categoryid", "bi vw_rr_dim_category", "categoryid", False),
}

# Exact deletion targets (MUST match both Name and LineageTag + owner)
TARGET_TABLE_NAME = "GT YoY Change %"
TARGET_TABLE_TAG = "890cd679-bf41-4d34-899d-f59adbf8e777"

TARGET_MEASURE_OWNER = "bi vw_amz_dim_subcategory"
TARGET_MEASURES = (
    ("Measure", "3e48a781-2da8-4ef9-95aa-8e19576f8990"),
    ("Measure 2", "b0407d86-1916-436d-8854-e549c5571544"),
    ("GT Search Interest", "3bc078fe-b788-42fb-87a8-db692cb2bdb3"),
    ("GT MoM Change %", "1ce06d26-2b8c-4274-8bbf-affa4418b18d"),
    ("GT YoY Change %", "6521743d-ab3b-4944-b22f-53a7d753ea09"),
    ("GT Trend Volatility (6M SD)", "3716792c-ebfb-473c-9e8b-034d7109eb32"),
)


def _norm_tag(value: Any) -> str:
    return str(value or "").strip().lower()


def _user_relationship_tuples(model: Any) -> set[tuple[str, str, str, str, bool]]:
    rels: set[tuple[str, str, str, str, bool]] = set()
    for r in model.Relationships:
        ft = r.FromTable.Name
        tt = r.ToTable.Name
        if ft.startswith("LocalDateTable_") or tt.startswith("LocalDateTable_"):
            continue
        rels.add((ft, r.FromColumn.Name, tt, r.ToColumn.Name, bool(r.IsActive)))
    return rels


def _load_tom() -> Any:
    import clr  # type: ignore

    clr.AddReference(CORE_DLL)
    clr.AddReference(TABULAR_DLL)
    import Microsoft.AnalysisServices.Tabular as TOM  # type: ignore

    return TOM


def run_cleanup(execute: bool = False) -> int:
    TOM = _load_tom()
    mode_label = "EXECUTE (LIVE MUTATION)" if execute else "DRY RUN (READ-ONLY)"
    print(f"=== TRENDORA Phase 9E TOM Cleanup — {mode_label} ===")
    print(f"Target server  : {EXPECTED_HOST}")
    print(f"Expected catalog: {EXPECTED_CATALOG} (compat {EXPECTED_COMPAT_LEVEL})")

    errors: list[str] = []
    srv = TOM.Server()
    try:
        srv.Connect(f"Data Source={EXPECTED_HOST};")
        if srv.Databases.Count != 1:
            raise RuntimeError(f"Expected exactly 1 database in Power BI Desktop instance, found {srv.Databases.Count}")

        db = srv.Databases[0]
        if db.Name != EXPECTED_CATALOG:
            raise RuntimeError(f"Catalog mismatch: expected {EXPECTED_CATALOG!r}, found {db.Name!r}")
        if int(db.CompatibilityLevel) != EXPECTED_COMPAT_LEVEL:
            raise RuntimeError(
                f"Compatibility level mismatch: expected {EXPECTED_COMPAT_LEVEL}, found {db.CompatibilityLevel}"
            )
        model = db.Model
        print(f"[PASS] Connected to catalog {db.Name} (compat {db.CompatibilityLevel}, culture {model.Culture})")

        # ------------------------------------------------------------------
        # 1. Verify all 14 protected imported M tables & their M partitions
        # ------------------------------------------------------------------
        protected_set = set(PROTECTED_IMPORTED_TABLES)
        m_table_snapshots: dict[str, str] = {}
        for tname in PROTECTED_IMPORTED_TABLES:
            t = model.Tables.Find(tname)
            if t is None:
                errors.append(f"Protected imported table missing: {tname!r}")
                continue
            part_types = [str(p.SourceType) for p in t.Partitions]
            if part_types != ["M"]:
                errors.append(f"Protected table {tname!r} expected single M partition, found {part_types}")
            m_table_snapshots[tname] = _norm_tag(t.LineageTag)
        if not any("Protected" in e for e in errors):
            print(f"[PASS] All {len(PROTECTED_IMPORTED_TABLES)} protected imported tables verified with M partitions")

        # ------------------------------------------------------------------
        # 2. Verify _Measures table shell is intact and protected
        # ------------------------------------------------------------------
        mt = model.Tables.Find(MEASURES_TABLE_NAME)
        if mt is None:
            errors.append(f"Protected table missing: {MEASURES_TABLE_NAME!r}")
        else:
            if _norm_tag(mt.LineageTag) != MEASURES_TABLE_TAG:
                errors.append(f"_Measures lineageTag mismatch: expected {MEASURES_TABLE_TAG}, found {mt.LineageTag}")
            ph = mt.Columns.Find("Placeholder")
            if ph is None or _norm_tag(ph.LineageTag) != MEASURES_PLACEHOLDER_TAG:
                errors.append("_Measures[Placeholder] missing or lineageTag mismatch")
            ann = mt.Annotations.Find("PBI_Id")
            if ann is None or str(ann.Value) != MEASURES_PBI_ID:
                errors.append("_Measures PBI_Id annotation missing or mismatch")
            mt_rels = [r for r in model.Relationships if r.FromTable.Name == MEASURES_TABLE_NAME or r.ToTable.Name == MEASURES_TABLE_NAME]
            if mt_rels:
                errors.append(f"_Measures unexpectedly participates in {len(mt_rels)} relationship(s)")
            print(f"[PASS] Protected _Measures verified (lineageTag={mt.LineageTag}, measures={mt.Measures.Count}, rels={len(mt_rels)})")

        # ------------------------------------------------------------------
        # 3. Verify all 10 user relationships
        # ------------------------------------------------------------------
        live_rels = _user_relationship_tuples(model)
        if live_rels != EXPECTED_USER_RELATIONSHIPS:
            missing = sorted(EXPECTED_USER_RELATIONSHIPS - live_rels)
            extra = sorted(live_rels - EXPECTED_USER_RELATIONSHIPS)
            errors.append(f"User relationships mismatch: missing={missing}, extra={extra}")
        else:
            print(f"[PASS] All {len(live_rels)} user relationships verified (9 active + 1 inactive)")

        # ------------------------------------------------------------------
        # 4. Resolve & verify target calculated table (exact name + lineageTag + 0 rels)
        # ------------------------------------------------------------------
        table_matches_by_name = [t for t in model.Tables if t.Name == TARGET_TABLE_NAME]
        table_matches_by_tag = [t for t in model.Tables if _norm_tag(t.LineageTag) == TARGET_TABLE_TAG]
        if len(table_matches_by_name) != 1 or len(table_matches_by_tag) != 1:
            errors.append(
                f"Target table {TARGET_TABLE_NAME!r} ({TARGET_TABLE_TAG}) count check failed: "
                f"by_name={len(table_matches_by_name)}, by_tag={len(table_matches_by_tag)}"
            )
            target_table = None
        else:
            target_table = table_matches_by_name[0]
            if _norm_tag(target_table.LineageTag) != TARGET_TABLE_TAG or target_table.Name != table_matches_by_tag[0].Name:
                errors.append(
                    f"Target table name/lineageTag mismatch: name -> {_norm_tag(target_table.LineageTag)}, "
                    f"tag -> {table_matches_by_tag[0].Name!r}"
                )
            part_types = [str(p.SourceType) for p in target_table.Partitions]
            if part_types != ["Calculated"]:
                errors.append(f"Target table {TARGET_TABLE_NAME!r} expected Calculated partition, found {part_types}")
            stray_rels = [
                r for r in model.Relationships
                if r.FromTable.Name == TARGET_TABLE_NAME or r.ToTable.Name == TARGET_TABLE_NAME
            ]
            if stray_rels:
                errors.append(f"Target table {TARGET_TABLE_NAME!r} has {len(stray_rels)} relationship(s); aborting")
            if target_table.Measures.Count != 0:
                errors.append(f"Target table {TARGET_TABLE_NAME!r} unexpectedly has {target_table.Measures.Count} measure(s)")
            if not any("Target table" in e for e in errors):
                print(
                    f"[PASS] Target table verified: {target_table.Name!r} | "
                    f"lineageTag={target_table.LineageTag} | Partitions={part_types} | Relationships=0 | Measures={target_table.Measures.Count}"
                )

        # ------------------------------------------------------------------
        # 5. Resolve & verify all 6 target measures (globally unique, exact owner, exact lineageTag)
        # ------------------------------------------------------------------
        all_measures: list[tuple[Any, Any]] = [(t, m) for t in model.Tables for m in t.Measures]
        resolved_measures: list[tuple[Any, Any]] = []
        owner_table = model.Tables.Find(TARGET_MEASURE_OWNER)
        if owner_table is None:
            errors.append(f"Target measure owner table missing: {TARGET_MEASURE_OWNER!r}")

        for mname, expected_tag in TARGET_MEASURES:
            matches_name = [(t, m) for (t, m) in all_measures if m.Name == mname]
            matches_tag = [(t, m) for (t, m) in all_measures if _norm_tag(m.LineageTag) == expected_tag]
            if len(matches_name) != 1 or len(matches_tag) != 1:
                errors.append(
                    f"Target measure {mname!r} ({expected_tag}) count check failed: "
                    f"by_name={len(matches_name)}, by_tag={len(matches_tag)}"
                )
                continue
            t_n, m_n = matches_name[0]
            t_g, m_g = matches_tag[0]
            if (t_n.Name, m_n.Name, _norm_tag(m_n.LineageTag)) != (t_g.Name, m_g.Name, expected_tag):
                errors.append(
                    f"Target measure {mname!r} name/lineageTag mismatch: "
                    f"name -> ({t_n.Name}, {_norm_tag(m_n.LineageTag)}), tag -> ({t_g.Name}, {m_g.Name})"
                )
                continue
            if t_n.Name != TARGET_MEASURE_OWNER:
                errors.append(
                    f"Target measure {mname!r} moved: expected owner {TARGET_MEASURE_OWNER!r}, found {t_n.Name!r}"
                )
                continue
            resolved_measures.append((t_n, m_n))

        if owner_table is not None and owner_table.Measures.Count != len(TARGET_MEASURES):
            errors.append(
                f"Owner table {TARGET_MEASURE_OWNER!r} has {owner_table.Measures.Count} measures "
                f"(expected exactly {len(TARGET_MEASURES)})"
            )
        if len(resolved_measures) == len(TARGET_MEASURES):
            print(f"[PASS] All {len(resolved_measures)} target measures verified exactly once in {TARGET_MEASURE_OWNER!r}")

        # ------------------------------------------------------------------
        # 6. Explicit scope-isolation assertion
        # ------------------------------------------------------------------
        if target_table is not None:
            if target_table.Name in protected_set or target_table.Name == MEASURES_TABLE_NAME:
                errors.append(f"SCOPE VIOLATION: target table {target_table.Name!r} is protected!")
        for t_m, m_m in resolved_measures:
            if t_m.Name == MEASURES_TABLE_NAME:
                errors.append(f"SCOPE VIOLATION: target measure {m_m.Name!r} is inside _Measures!")
        if not errors:
            print("[PASS] Deletion scope isolated: 0 imported tables, 0 M partitions, 0 relationships, and _Measures untouched")

        # ------------------------------------------------------------------
        # Report exact 7-object plan
        # ------------------------------------------------------------------
        print("\nEXACT DELETION PLAN (7 OBJECTS):")
        if target_table is not None:
            print(f"  1. [TABLE]   {target_table.Name} | LineageTag={target_table.LineageTag} | Partition=Calculated | Relationships=0")
        for idx, (t_m, m_m) in enumerate(resolved_measures, start=2):
            print(f"  {idx}. [MEASURE] {t_m.Name}[{m_m.Name}] | LineageTag={m_m.LineageTag}")

        if errors:
            print("\n[ABORT] Safety check failure(s) — NO changes made, SaveChanges() NOT called:")
            for e in errors:
                print(f"  - {e}")
            return 1

        if not execute:
            print("\n[DRY RUN COMPLETE] All checks PASSED. No objects deleted. SaveChanges() NOT called.")
            return 0

        # ------------------------------------------------------------------
        # EXECUTE PATH (ONLY when --execute is explicitly supplied)
        # ------------------------------------------------------------------
        print("\n[EXECUTE] Removing 6 target measures and 1 target calculated table...")
        for t_m, m_m in resolved_measures:
            t_m.Measures.Remove(m_m)
        model.Tables.Remove(target_table)

        # Post-removal in-memory invariant checks BEFORE SaveChanges()
        for tname, orig_tag in m_table_snapshots.items():
            t_after = model.Tables.Find(tname)
            if t_after is None or _norm_tag(t_after.LineageTag) != orig_tag:
                raise RuntimeError(f"Post-removal invariant failed for protected table {tname!r}")
            if [str(p.SourceType) for p in t_after.Partitions] != ["M"]:
                raise RuntimeError(f"Post-removal M partition changed for {tname!r}")
        if model.Tables.Find(MEASURES_TABLE_NAME) is None:
            raise RuntimeError("Post-removal invariant failed: _Measures missing")
        if _user_relationship_tuples(model) != EXPECTED_USER_RELATIONSHIPS:
            raise RuntimeError("Post-removal invariant failed: user relationships changed")
        if model.Tables.Find(TARGET_TABLE_NAME) is not None:
            raise RuntimeError("Post-removal invariant failed: target table still present")
        if owner_table.Measures.Count != 0:
            raise RuntimeError(f"Post-removal invariant failed: {owner_table.Measures.Count} measures remain in owner table")

        model.SaveChanges()
        print("[SUCCESS] model.SaveChanges() committed cleanly.")
        print(f"[POST-SAVE] Removed 7 obsolete objects. All 14 M tables, 10 user relationships, and _Measures intact.")
        return 0
    finally:
        if srv.Connected:
            srv.Disconnect()
            print("Disconnected cleanly from Analysis Services.")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="TRENDORA Phase 9E exact TOM cleanup script (DRY RUN by default)."
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Explicitly execute removals and call model.SaveChanges(). Omit for dry-run.",
    )
    args = parser.parse_args()
    return run_cleanup(execute=bool(args.execute))


if __name__ == "__main__":
    sys.exit(main())
