"""Automated tests for HarvestIQ Release 1 pipeline, audit fixes, DuckDB, and dashboard."""

from __future__ import annotations

import json
import re
import unittest

import duckdb
import polars as pl

from harvestiq.analytics import (
    _sql_quote_literal,
    apply_agent_mapping,
    compute_composite_score,
    rank_entities_single_metric,
)
from harvestiq.cleaning import (
    build_cleaned_schema,
    clean_and_reconcile,
    parse_mixed_date,
)
from harvestiq.config import COMBINED_RAW_PARQUET, EXPECTED_RAW_COLUMNS, TRACEABILITY_COLUMNS
from harvestiq.release1_config import (
    AUDIT_FLAGGED_ROWS_PARQUET,
    CLEANED_TRANSACTIONS_PARQUET,
    DASHBOARD_HTML_PATH,
    DUCKDB_PATH,
    FINANCIAL_DISCREPANCIES_PARQUET,
    OPEN_QUESTIONS_MD,
    RELEASE1_PROFILE_JSON,
    RELEASE1_REPORT_MD,
)


class TestRelease1Pipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.raw_df = pl.read_parquet(COMBINED_RAW_PARQUET)
        cls.cleaned_df = pl.read_parquet(CLEANED_TRANSACTIONS_PARQUET)
        cls.fin_disc_df = pl.read_parquet(FINANCIAL_DISCREPANCIES_PARQUET)
        cls.audit_df = pl.read_parquet(AUDIT_FLAGGED_ROWS_PARQUET)
        cls.profile = json.loads(RELEASE1_PROFILE_JSON.read_text(encoding="utf-8"))
        cls.report_md = RELEASE1_REPORT_MD.read_text(encoding="utf-8")
        cls.open_q_md = OPEN_QUESTIONS_MD.read_text(encoding="utf-8")
        cls.dashboard_html = DASHBOARD_HTML_PATH.read_text(encoding="utf-8")

    def test_zero_row_loss_and_raw_columns_preserved(self) -> None:
        self.assertEqual(len(self.cleaned_df), len(self.raw_df))
        self.assertEqual(len(self.cleaned_df), 4267)
        preserved = list(EXPECTED_RAW_COLUMNS) + list(TRACEABILITY_COLUMNS)
        raw_sorted = self.raw_df.sort(["source_file", "source_row_number"]).select(preserved)
        clean_sorted = self.cleaned_df.sort(["source_file", "source_row_number"]).select(preserved)
        self.assertTrue(raw_sorted.equals(clean_sorted))

    def test_pandera_cleaned_schema_passes(self) -> None:
        validated = build_cleaned_schema().validate(self.cleaned_df)
        self.assertEqual(len(validated), 4267)

    def test_reconciliation_breakdown_accounts_for_all_rows(self) -> None:
        counts = {
            r["recon_status"]: r["len"]
            for r in self.cleaned_df.group_by("recon_status").len().to_dicts()
        }
        self.assertEqual(sum(counts.values()), 4267)
        self.assertEqual(counts["reconciled"], 4118)
        self.assertEqual(counts["amount_0.1x_error"], 39)
        self.assertEqual(counts["amount_10x_error"], 26)
        self.assertEqual(counts["amount_plus_10pct_variance"], 35)
        self.assertEqual(counts["amount_minus_10pct_variance"], 31)
        self.assertEqual(counts["qty_anomaly_unit_one"], 18)

    def test_reconciliation_warning_band_preserves_1pct_threshold(self) -> None:
        # Take one valid reconciled row and perturb AMOUNT by +0.5% (inside +/-1%, outside +/-0.15%)
        base = self.raw_df.filter(
            (pl.col("UNIT") == "Qtl") & (pl.col("TYPE") == "Purchase")
        ).head(1)
        qty = float(base["QTY"][0])
        rate = float(base["RATE"][0])
        rate_qtl = rate * 100.0 if rate < 200 else rate
        borderline_amt = str(round(qty * rate_qtl * 1.005))
        perturbed = base.with_columns(pl.lit(borderline_amt).alias("AMOUNT"))
        out = clean_and_reconcile(perturbed)
        self.assertTrue(bool(out["is_reconciled"][0]))
        self.assertEqual(out["recon_warning_band"][0], "borderline_within_1pct")
        self.assertTrue(bool(out["has_borderline_recon_warning"][0]))
        self.assertTrue(bool(out["has_any_audit_flag"][0]))

        # Real dataset has 0 borderline rows (all 4,118 reconciled rows are within +/-0.15%)
        self.assertEqual(int(self.cleaned_df["has_borderline_recon_warning"].sum()), 0)

    def test_reconciled_rows_match_amount_within_tolerance(self) -> None:
        rec = self.cleaned_df.filter(pl.col("is_reconciled"))
        self.assertTrue((rec["amount_ratio"] >= 0.99).all())
        self.assertTrue((rec["amount_ratio"] <= 1.01).all())
        self.assertEqual(
            rec.filter(pl.col("UNIT") == "Qtl")["unit_to_kg_factor"].unique().to_list(),
            [100.0],
        )
        self.assertEqual(
            rec.filter(pl.col("UNIT") == "Kg")["unit_to_kg_factor"].unique().to_list(),
            [1.0],
        )
        self.assertEqual(
            rec.filter(pl.col("UNIT") == "Bag")["unit_to_kg_factor"].unique().to_list(),
            [60.0],
        )

    def test_txn_no_uniqueness_in_clean_analytics(self) -> None:
        clean = self.cleaned_df.filter(pl.col("is_eligible_for_clean_analytics"))
        self.assertEqual(len(clean), 3701)
        self.assertEqual(clean["TXN_NO"].n_unique(), len(clean))
        self.assertEqual(int(clean["has_unresolved_txn_conflict"].sum()), 0)
        self.assertEqual(int(clean["is_exact_duplicate_extra"].sum()), 0)
        self.assertEqual(int(clean["is_txn_no_duplicate_extra"].sum()), 0)

    def test_qty1_conflict_handling_and_row_order_invariance(self) -> None:
        # Real dataset: 18 unresolved conflict groups (16 purchase, 2 sale; 37 rows total)
        conflict_df = self.cleaned_df.filter(pl.col("has_unresolved_txn_conflict"))
        self.assertEqual(conflict_df["TXN_NO"].n_unique(), 18)
        self.assertEqual(len(conflict_df), 37)
        # Entire conflict group must be excluded from clean analytics
        self.assertEqual(int(conflict_df["is_eligible_for_clean_analytics"].sum()), 0)
        # Whenever a conflict group has a reconciled row, it MUST be preferred over QTY=1
        for txn_no in conflict_df["TXN_NO"].unique().to_list():
            grp = conflict_df.filter(pl.col("TXN_NO") == txn_no)
            if grp["is_reconciled"].any():
                pref = grp.filter(pl.col("is_preferred_txn_record"))
                self.assertEqual(len(pref), 1)
                self.assertTrue(bool(pref["is_reconciled"][0]))
                self.assertFalse(bool(pref["is_txn_no_duplicate_extra"][0]))
                q1_rows = grp.filter(pl.col("qty_num") == 1.0)
                self.assertTrue((q1_rows["is_txn_no_duplicate_extra"]).all())

        # Row-order invariance test: reverse CSV row order AND renumber source_row_number
        reversed_raw = (
            self.raw_df.reverse()
            .with_columns(pl.int_range(1, pl.len() + 1, dtype=pl.Int64).alias("source_row_number"))
        )
        # Pick the 18 conflict groups + a few pure exact duplicates to verify invariance thoroughly
        conflict_txns = conflict_df["TXN_NO"].unique().to_list()
        sub_orig = self.raw_df.filter(pl.col("TXN_NO").is_in(conflict_txns))
        sub_rev = (
            sub_orig.reverse()
            .with_columns(pl.int_range(1, pl.len() + 1, dtype=pl.Int64).alias("source_row_number"))
        )
        res_orig = clean_and_reconcile(sub_orig)
        res_rev = clean_and_reconcile(sub_rev)

        key_cols = ["TXN_NO", "PARTY_NAME", "QTY", "AMOUNT"]
        check_cols = [
            "recon_status",
            "is_reconciled",
            "is_preferred_txn_record",
            "is_txn_no_duplicate_extra",
            "has_unresolved_txn_conflict",
            "is_eligible_for_clean_analytics",
        ]
        # Exclude exact-duplicate pair in the single size-3 sale group when joining by raw key cols
        orig_uniq = res_orig.filter(~pl.col("is_exact_duplicate_extra")).sort(key_cols)
        rev_uniq = res_rev.filter(~pl.col("is_exact_duplicate_extra")).sort(key_cols)
        self.assertTrue(orig_uniq.select(key_cols + check_cols).equals(rev_uniq.select(key_cols + check_cols)))

        # Full dataset aggregate flags identical regardless of row reversal
        res_full_rev = clean_and_reconcile(reversed_raw)
        for col in [
            "is_reconciled",
            "is_exact_duplicate_extra",
            "is_txn_no_duplicate_extra",
            "has_unresolved_txn_conflict",
            "is_eligible_for_clean_analytics",
        ]:
            self.assertEqual(
                int(self.cleaned_df[col].sum()),
                int(res_full_rev[col].sum()),
                f"Flag sum changed under row reversal for {col}",
            )

    def test_duplicates_and_negative_pay_lags_flagged_not_deleted(self) -> None:
        self.assertEqual(int(self.cleaned_df["is_exact_duplicate_extra"].sum()), 55)
        self.assertEqual(
            self.cleaned_df.filter(pl.col("txn_no_group_size") > 1)["TXN_NO"].n_unique(),
            70,
        )
        self.assertEqual(
            self.cleaned_df.filter(pl.col("has_conflicting_party_name_for_txn"))[
                "TXN_NO"
            ].n_unique(),
            18,
        )
        self.assertEqual(int(self.cleaned_df["has_negative_pay_lag"].sum()), 51)

    def test_artifact_scope_consistency(self) -> None:
        # financial_discrepancies.parquet matches v_financial_discrepancies (149 rows) 1-to-1
        self.assertEqual(len(self.fin_disc_df), 149)
        self.assertTrue((~self.fin_disc_df["is_reconciled"]).all())
        # audit_flagged_rows.parquet holds ALL has_any_audit_flag rows
        self.assertEqual(len(self.audit_df), int(self.cleaned_df["has_any_audit_flag"].sum()))
        self.assertGreater(len(self.audit_df), len(self.fin_disc_df))

        con = duckdb.connect(str(DUCKDB_PATH), read_only=True)
        try:
            v_fin_cnt = con.execute("SELECT COUNT(*) FROM v_financial_discrepancies").fetchone()[0]
            v_conf_cnt = con.execute("SELECT COUNT(*) FROM v_txn_conflict_audit").fetchone()[0]
        finally:
            con.close()
        self.assertEqual(len(self.fin_disc_df), v_fin_cnt)
        self.assertEqual(v_conf_cnt, 37)

    def test_unknown_market_preserved_as_unmapped(self) -> None:
        sample = self.raw_df.head(2).with_columns(
            pl.Series("MARKET", ["New Unknown Mandi", ""])
        )
        out = clean_and_reconcile(sample)
        self.assertEqual(out["market_std"].to_list(), ["Unmapped", None])

    def test_sql_quote_literal_handles_apostrophes(self) -> None:
        self.assertEqual(
            _sql_quote_literal("C:/O'Brien/data/file.parquet"),
            "'C:/O''Brien/data/file.parquet'",
        )

    def test_quality_parsing_preserves_missing_and_qualitative_flags(self) -> None:
        pur = self.cleaned_df.filter(pl.col("txn_category") == "Purchase")
        wet = pur.filter(pl.col("MOISTURE") == "wet")
        self.assertEqual(len(wet), 495)
        self.assertEqual(wet["moisture_pct"].null_count(), 495)
        self.assertTrue((wet["moisture_status"] == "qualitative_wet").all())

        pct_m = pur.filter(pl.col("MOISTURE").str.ends_with("%"))
        self.assertEqual(len(pct_m), 472)
        self.assertEqual(pct_m["moisture_pct"].null_count(), 0)

        high = pur.filter(pl.col("FOREIGN_MATTER") == "high")
        self.assertEqual(len(high), 572)
        self.assertEqual(high["foreign_matter_pct"].null_count(), 572)
        self.assertTrue((high["foreign_matter_status"] == "qualitative_high").all())

    def test_approved_business_decisions_enforced(self) -> None:
        # DEC-002 (Ritika, 31 Dec 2026; supersedes DEC-001): variable commission included at Rs 15/Qtl
        self.assertTrue(self.cleaned_df["commission_included_flag"].all())
        self.assertNotIn("commission_excluded_flag", self.cleaned_df.columns)
        self.assertTrue((self.cleaned_df["commission_cost_type"] == "variable_per_qtl").all())
        # Missing agents and missing variable ancillary costs remain NULL (never invented/zeroed)
        self.assertEqual(self.cleaned_df["agent_id"].null_count(), len(self.cleaned_df))
        self.assertEqual(
            self.cleaned_df["variable_ancillary_cost_inr"].null_count(),
            len(self.cleaned_df),
        )
        self.assertIn("base_invoice_cost_per_qtl", self.cleaned_df.columns)
        self.assertNotIn("base_landed_cost_per_qtl", self.cleaned_df.columns)
        pur_rec = self.cleaned_df.filter(
            (pl.col("txn_category") == "Purchase") & pl.col("is_reconciled")
        )
        self.assertEqual(pur_rec["base_invoice_cost_per_qtl"].null_count(), 0)
        sale_rows = self.cleaned_df.filter(pl.col("txn_category") == "Sale")
        self.assertEqual(sale_rows["base_invoice_cost_per_qtl"].null_count(), len(sale_rows))

    def test_agent_commission_15_per_qtl_and_total_landed_cost(self) -> None:
        eligible = self.cleaned_df.filter(pl.col("is_eligible_for_clean_analytics"))
        ineligible = self.cleaned_df.filter(~pl.col("is_eligible_for_clean_analytics"))

        # Commission strictly on eligible clean purchase rows only
        self.assertEqual(len(eligible), 3701)
        self.assertEqual(eligible["agent_commission_rate_per_qtl"].null_count(), 0)
        self.assertTrue((eligible["agent_commission_rate_per_qtl"] == 15.0).all())
        self.assertEqual(eligible["agent_commission_inr"].null_count(), 0)
        self.assertEqual(eligible["landed_cost_incl_commission_inr"].null_count(), 0)
        self.assertEqual(eligible["landed_cost_incl_commission_per_qtl"].null_count(), 0)

        # Ineligible rows (sales, discrepancies, duplicates, conflict groups) stay NULL
        self.assertEqual(ineligible["agent_commission_rate_per_qtl"].null_count(), len(ineligible))
        self.assertEqual(ineligible["agent_commission_inr"].null_count(), len(ineligible))
        self.assertEqual(ineligible["landed_cost_incl_commission_inr"].null_count(), len(ineligible))
        self.assertEqual(ineligible["landed_cost_incl_commission_per_qtl"].null_count(), len(ineligible))

        # Exact row-level formula check: commission = qty_qtl * 15; landed = base + commission
        expected_comm = (eligible["qty_qtl"] * 15.0).round(2)
        self.assertTrue((eligible["agent_commission_inr"] == expected_comm).all())
        expected_landed = (eligible["base_purchase_cost_inr"] + eligible["agent_commission_inr"]).round(2)
        self.assertTrue((eligible["landed_cost_incl_commission_inr"] == expected_landed).all())

        # Exact aggregate totals
        total_qty = float(eligible["qty_qtl"].sum())
        total_base = float(eligible["base_purchase_cost_inr"].sum())
        total_comm = float(eligible["agent_commission_inr"].sum())
        total_landed = float(eligible["landed_cost_incl_commission_inr"].sum())
        self.assertAlmostEqual(total_qty, 131337.00, places=2)
        self.assertAlmostEqual(total_comm, 1970055.00, places=2)
        self.assertAlmostEqual(total_landed, total_base + total_comm, places=2)
        self.assertAlmostEqual(total_landed / total_qty, (total_base / total_qty) + 15.0, places=4)

        # Separate from missing ancillary variable costs (never zeroed or confused)
        self.assertEqual(eligible["variable_ancillary_cost_inr"].null_count(), len(eligible))
        # Agent mapping remains unassigned (no invented agents)
        self.assertEqual(eligible["agent_id"].null_count(), len(eligible))

        # Decision log records supersession clearly
        from harvestiq.config import REPORTS_DIR
        dec_log = (REPORTS_DIR / "decision_log.md").read_text(encoding="utf-8")
        self.assertIn("DEC-002", dec_log)
        self.assertIn("DEC-001", dec_log)
        self.assertIn("Ritika", dec_log)
        self.assertIn("31 December 2026", dec_log)
        self.assertIn("₹15", dec_log)

    def test_date_parsing_handles_all_formats_and_zero_failures(self) -> None:
        self.assertEqual(self.cleaned_df["txn_date"].null_count(), 0)
        expected_pay_nulls = int((self.raw_df["PAY_DATE"] == "").sum())
        self.assertEqual(self.cleaned_df["pay_date"].null_count(), expected_pay_nulls)
        self.assertEqual(str(parse_mixed_date("2025-12-07")), "2025-12-07")
        self.assertEqual(str(parse_mixed_date("31-12-2025")), "2025-12-31")
        self.assertEqual(str(parse_mixed_date("15/12/25")), "2025-12-15")
        self.assertEqual(str(parse_mixed_date("14-Jan-26")), "2026-01-14")
        self.assertIsNone(parse_mixed_date(""))

    def test_duckdb_warehouse_reconciles_and_omits_page9(self) -> None:
        self.assertTrue(DUCKDB_PATH.exists())
        con = duckdb.connect(str(DUCKDB_PATH), read_only=True)
        try:
            tables = [r[0] for r in con.execute("SHOW TABLES").fetchall()]
            for req in [
                "raw_transactions",
                "cleaned_transactions",
                "v_purchase_reconciled_unique",
                "v_financial_discrepancies",
                "v_duplicate_audit",
                "v_txn_conflict_audit",
                "v_negative_pay_lag_audit",
                "v_agent_comparison_ready",
            ]:
                self.assertIn(req, tables)
            self.assertFalse(
                any("arrival" in t.lower() or "page9" in t.lower() for t in tables)
            )

            db_clean_cnt, db_distinct_txn, db_qty, db_spend, db_comm, db_landed = con.execute(
                "SELECT COUNT(*), COUNT(DISTINCT TXN_NO), ROUND(SUM(qty_qtl), 2), "
                "ROUND(SUM(base_purchase_cost_inr), 2), ROUND(SUM(agent_commission_inr), 2), "
                "ROUND(SUM(landed_cost_incl_commission_inr), 2) FROM v_purchase_reconciled_unique"
            ).fetchone()
            self.assertEqual(db_clean_cnt, self.profile["row_counts"]["clean_purchase_analytics_rows"])
            self.assertEqual(db_distinct_txn, db_clean_cnt)
            self.assertAlmostEqual(db_qty, self.profile["clean_purchase_kpis"]["total_qty_qtl"], places=2)
            self.assertAlmostEqual(
                db_spend, self.profile["clean_purchase_kpis"]["total_base_purchase_inr"], places=2
            )
            self.assertAlmostEqual(
                db_comm, self.profile["clean_purchase_kpis"]["total_agent_commission_inr"], places=2
            )
            self.assertAlmostEqual(
                db_landed,
                self.profile["clean_purchase_kpis"]["total_landed_cost_incl_commission_inr"],
                places=2,
            )

            agent_rows = con.execute(
                "SELECT agent_id, commission_included_flag, variable_ancillary_cost_per_qtl "
                "FROM v_agent_comparison_ready"
            ).fetchall()
            self.assertEqual(agent_rows, [("UNASSIGNED_NO_AGENT_SOURCE_DATA", True, None)])
        finally:
            con.close()

    def test_composite_score_null_with_zero_span_and_ranking_guards(self) -> None:
        sample = pl.DataFrame(
            {
                "entity": ["X", "Y", "Z"],
                "weighted_base_cost_per_qtl": [4300.0, 4100.0, 4200.0],
                "avg_moisture_pct": [11.0, 12.5, None],
                "avg_fm_pct": [1.5, 2.0, 1.0],
                "tier1_grade_share_pct": [80.0, 50.0, 60.0],
                "total_qty_qtl": [100.0, 200.0, 150.0],
            }
        )
        ranked_cost = rank_entities_single_metric(
            sample, "weighted_base_cost_per_qtl", "entity"
        )
        self.assertEqual(ranked_cost["entity"].to_list(), ["Y", "Z", "X"])
        self.assertEqual(ranked_cost["rank"].to_list(), [1, 2, 3])

        ranked_moist = rank_entities_single_metric(sample, "avg_moisture_pct", "entity")
        self.assertEqual(ranked_moist["entity"].to_list(), ["X", "Y", "Z"])
        self.assertIsNone(ranked_moist["rank"].to_list()[-1])

        # Must reject unapproved composite scoring
        with self.assertRaises(ValueError):
            compute_composite_score(sample, approved_weights=None)
        with self.assertRaises(ValueError):
            compute_composite_score(sample, approved_weights={"weighted_base_cost_per_qtl": 0.5})
        with self.assertRaises(ValueError):
            rank_entities_single_metric(sample, "composite_quality_score", "entity")

        # Exact 50/50 tie -> [1, 1]
        tied = compute_composite_score(
            sample.filter(pl.col("avg_moisture_pct").is_not_null()),
            approved_weights={"weighted_base_cost_per_qtl": 0.5, "avg_moisture_pct": 0.5},
        )
        self.assertEqual(tied["composite_score"].to_list(), [50.0, 50.0])
        self.assertEqual(tied["composite_rank"].to_list(), [1, 1])

        # Distinct weights -> [1, 2]
        scored = compute_composite_score(
            sample.filter(pl.col("avg_moisture_pct").is_not_null()),
            approved_weights={"weighted_base_cost_per_qtl": 0.6, "avg_moisture_pct": 0.4},
        )
        self.assertEqual(scored["entity"].to_list(), ["Y", "X"])
        self.assertEqual(scored["composite_score"].to_list(), [60.0, 40.0])
        self.assertEqual(scored["composite_rank"].to_list(), [1, 2])

        # Zero span + NULL value: NULL row MUST remain NULL (never 100.0!)
        zero_span_df = pl.DataFrame(
            {
                "entity": ["A", "B", "C"],
                "avg_moisture_pct": [11.0, 11.0, None],
            }
        )
        zs_out = compute_composite_score(
            zero_span_df, approved_weights={"avg_moisture_pct": 1.0}
        )
        by_ent = dict(zip(zs_out["entity"].to_list(), zs_out["composite_score"].to_list()))
        self.assertEqual(by_ent["A"], 100.0)
        self.assertEqual(by_ent["B"], 100.0)
        self.assertIsNone(by_ent["C"])

        # Pluggable agent mapping works on synthetic fixture without mutating real data
        first_txn = self.cleaned_df["TXN_NO"][0]
        fixture_map = pl.DataFrame({"TXN_NO": [first_txn], "agent_id": ["AGENT_TEST_01"]})
        mapped = apply_agent_mapping(self.cleaned_df.head(5), fixture_map, join_key="TXN_NO")
        self.assertEqual(mapped.filter(pl.col("agent_id") == "AGENT_TEST_01").height, 1)
        self.assertEqual(
            mapped.filter(pl.col("agent_mapping_status") == "unmapped_missing_in_agent_file").height,
            4,
        )

    def test_dashboard_filters_escaping_labels_and_privacy(self) -> None:
        self.assertTrue(DASHBOARD_HTML_PATH.exists())
        body_html, script_js = self.dashboard_html.split("<script>", 1)

        # Required disclosures & wording
        self.assertIn("Commission: Included", body_html)
        self.assertIn("DEC-002", body_html)
        self.assertNotIn("Commission: Excluded", body_html)
        self.assertIn("Page 9 Market Arrivals: Deferred", body_html)
        self.assertIn("No Agent Identifier in Source Data", body_html)
        self.assertIn("NOT Full All-In Landed Cost", body_html)
        self.assertIn("Warning: All Purchase Rows Scope Active", body_html)

        # Zero literal markdown backticks in HTML body
        self.assertEqual(body_html.count("`"), 0)

        # PROVISIONAL label present inside Compare tab
        compare_html = body_html.split('id="tab-compare"')[1].split("</section>")[0]
        self.assertIn("PROVISIONAL Tier-1 Grade Share", compare_html)

        # Monthly charts/table driven by filtered rows (baseRows, rows)
        self.assertIn("renderMonthly(baseRows, rows)", script_js)
        self.assertIn("function renderMonthly(baseRows, filtered)", script_js)

        # HTML escaping applied and no silent 200-row truncation
        self.assertIn("const escHtml =", script_js)
        self.assertIn("escHtml(g.key)", script_js)
        self.assertNotIn(".slice(0, 200)", script_js)

        # Suppress Rank = 1 on UNASSIGNED_NO_AGENT_SOURCE_DATA
        self.assertIn("isUnassignedAgent", script_js)
        self.assertIn("UNASSIGNED_NO_AGENT_SOURCE_DATA", script_js)

        # Qty-weighted vs row-unweighted labels present
        self.assertIn("Row / Qty-Wtd", script_js)

        # No external CDN URLs
        self.assertNotIn("https://", self.dashboard_html)
        self.assertNotIn("http://", self.dashboard_html)

        # Zero MOBILE numbers in dashboard
        mobiles = {
            v for v in self.raw_df["MOBILE"].unique().to_list() if v and len(v) >= 8
        }
        for mobile in mobiles:
            self.assertNotIn(mobile, self.dashboard_html, "MOBILE leaked into dashboard")

        # Committed reports contain NO MOBILE, TXN_NO, or PARTY_NAME values
        committed_text = (
            self.report_md + "\n" + self.open_q_md + "\n" + json.dumps(self.profile)
        )
        for mobile in mobiles:
            self.assertNotIn(mobile, committed_text, "MOBILE leaked into committed report")
        txn_nos = {v for v in self.raw_df["TXN_NO"].unique().to_list() if v and len(v) >= 4}
        for txn_no in txn_nos:
            self.assertNotRegex(
                committed_text, rf"\b{re.escape(txn_no)}\b", "TXN_NO leaked into committed report"
            )
        party_names = {
            v for v in self.raw_df["PARTY_NAME"].unique().to_list() if v and len(v) >= 4
        }
        for name in party_names:
            self.assertNotIn(name, committed_text, "PARTY_NAME leaked into committed report")

        # Open questions accurately describe the 18 paired QTY=1 conflict groups & % suffix constants
        self.assertIn("paired `QTY=1` anomalies with substituted `PARTY_NAME` values", self.open_q_md)
        self.assertIn("13.0%", self.open_q_md)
        self.assertIn("2.0%", self.open_q_md)


if __name__ == "__main__":
    unittest.main()
