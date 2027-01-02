"""End-to-end HarvestIQ Release 1 pipeline runner (post-Stage 1)."""

from __future__ import annotations

from typing import Any

from harvestiq.analytics import build_duckdb_warehouse, build_release1_profile
from harvestiq.cleaning import run_cleaning_pipeline
from harvestiq.dashboard import build_dashboard
from harvestiq.release1_config import (
    OPEN_QUESTIONS_MD,
    RELEASE1_REPORT_MD,
)


def render_open_questions_md(profile: dict[str, Any]) -> str:
    rc = profile["row_counts"]
    return "\n".join(
        [
            "# HarvestIQ — Open Business Questions, Data Limitations & Blockers",
            "",
            "## Approved Decisions Already Enforced",
            "- **Agent commission is a variable landed-cost component at ₹15/Qtl (`DEC-002`)**: Per Ritika's written clarification dated 31 December 2026 (superseding `DEC-001`), agent commission is included as its own separate line on eligible clean purchases (`commission_included_flag = TRUE`, `commission_cost_type = 'variable_per_qtl'`). See `reports/decision_log.md`.",
            "- **Page 9 — Market Arrivals Analysis**: Deferred; no views, pages, or code built.",
            "- **Authorised client dataset only**: Only `MSP_soybean_purchases_Dec25_Nov26.zip` (12 CSVs, 4,267 rows) is used.",
            "- **No fabricated values, mappings, formulas, or business rules**: Missing agents, missing variable ancillary cost components, qualitative quality flags, and composite ranking weights remain explicitly `NULL` or disabled.",
            "- **Existing `±1%` reconciliation threshold unchanged**: Secondary warning band (`0.15% < |diff| ≤ 1.0%`) added for visibility without altering the `±1%` threshold pending client approval.",
            "",
            "## Critical Blockers & Audit Findings Requiring Client Clarification",
            "",
            "| # | Blocker / Audit Finding | Evidence from Authorised Dataset | Current Release 1 Handling |",
            "|---:|---|---|---|",
            "| 1 | **Missing agent-to-transaction mapping** | Zero agent/broker columns exist in the 18-column CSV schema. Purchase rows contain `PARTY_CODE` (`F*`, 420 distinct codes, 149 empty), `PARTY_NAME` (138 two-word/one-word names, no firm/broker keywords), `VILLAGE` (11), and `MARKET` (3). | True **agent-wise** comparison and ranking cannot be produced without an authorised `TXN_NO → agent_id` or `PARTY_CODE → agent_id` mapping. `v_agent_comparison_ready` reports `UNASSIGNED_NO_AGENT_SOURCE_DATA` with ranking suppressed. |",
            "| 2 | **Missing variable landed-cost components** | No columns exist for freight, hamali, unloading, mandi fee, cess, bag cost, moisture/FM deductions, or taxes. `REMARKS` contains only 4 short labels (`moisture`, `rain`, `kachra`, `dagi`) with no amounts. | Reported cost is **base purchase invoice cost per quintal (`₹/Qtl`)** only (NOT full landed cost). `variable_ancillary_cost_inr` remains `NULL` (never silently zeroed). |",
            "| 3 | **Missing approved composite quality-ranking weights** | Not supplied. | Composite weighted quality ranking is **disabled** (`compute_composite_score()` requires explicit client-approved weights summing to 1.0 and preserves `NULL` rows when span = 0). Single-metric rankings only. |",
            "| 4 | **Confirm PROVISIONAL `1 Bag = 60 Kg` and `RATE < 200` per-kg inference** | Empirically matches **4,118 / 4,267 rows (96.51%)** (`725/750` Bag rows match 60 kg; `0/750` match 50/55/65/100 kg). `RATE < 200` spans `34.59–52.28` vs `3,430.0–5,230.0` (65.6× gap). | Marked **PROVISIONAL** (not client-approved). Needs formal client sign-off and upper/lower outlier guards before Release 2. |",
            f"| 5 | **Resolve {rc['discrepancy_rows_all']} financial/quantity discrepancies ({rc['discrepancy_rows_purchase']} purchase, {rc['discrepancy_rows_sale']} sale)** | `39 × 0.1×`, `26 × 10×`, `35 × +10%`, `31 × -10%`, `18 × QTY=1`. One `QTY=1` row also shows a `0.1×` amount anomaly (double anomaly). | Preserved in `v_financial_discrepancies` and `data/curated/financial_discrepancies.parquet` (149 rows 1-to-1); excluded from clean KPIs. |",
            "| 6 | **Secondary reconciliation warning band (`0.15% < |diff| ≤ 1.0%`)** | Observed reconciled noise maxes at `0.1435%` (sum abs diff `₹578,476.00`, net `+₹23,906.00`, max single-row diff `₹4,985.00`). | Existing `±1%` threshold is **unchanged**. `recon_warning_band` flags any future `0.15%–1.0%` variance as `borderline_within_1pct`. Confirm with client whether rounding/weighing tolerance explains the `₹578k` abs variance. |",
            f"| 7 | **All {rc['conflicting_party_name_txn_groups']} conflicting `PARTY_NAME` `TXN_NO` groups are paired `QTY=1` anomalies with substituted `PARTY_NAME` values** | **18/18** conflicting `TXN_NO` groups (`16` purchase, `2` sale including 1 size-3 group with 2 exact valid copies + 1 corrupt `QTY=1` copy) differ on **both** `PARTY_NAME` and `QTY` (corrupt copy always has `QTY=1` and a completely different `PARTY_NAME` — `0/18` share first or last word; many are short placeholder tokens occurring 5–7 times). They are **not** spelling variants. | Row-order-independent canonical ranking prefers reconciled/non-`QTY=1` rows (`is_preferred_txn_record`), AND **every row in all 18 unresolved conflict groups** (`{rc['unresolved_conflict_rows_total']}` rows) is flagged `has_unresolved_txn_conflict = TRUE`, auditable in `v_txn_conflict_audit`, and **excluded in full** from clean analytics. |",
            f"| 8 | **Resolve {rc['exact_duplicate_extra_rows']} exact duplicate extra rows** | All 18 raw columns match byte-for-byte (`42` reconciled purchase, `2` discrepant purchase, `11` reconciled sale; all within-file). | Preserved in raw/cleaned tables and `v_duplicate_audit`; 1 canonical copy kept for clean analytics. |",
            "| 9 | **Constant `13%` moisture & `2%` FM in `%`-suffix records + qualitative tokens (`wet`, `high`)** | In clean purchase rows, **all `%`-suffix `MOISTURE` entries equal `13.0%`** (472 raw / ~453 clean), pulling row-avg moisture up by ~`+0.28 pp` vs plain numeric readings (`11.28%`, range `9.5–14.0%`). **All `%`-suffix `FOREIGN_MATTER` entries equal `2.0%`** (579 raw / ~551 clean), pulling row-avg FM up by ~`+0.08 pp` vs plain numeric readings (`1.61%`, range `0.5–3.0%`). `wet` (495) and `high` (572) have no numeric cutoff. | `%`-suffix values are parsed faithfully (not dropped/altered), while `wet`/`high` and missing values stay `NULL` numerically with explicit status flags. Client should confirm whether `13%`/`2%` are estimated defaults and define numeric thresholds for `wet`/`high`. |",
            "| 10 | **PROVISIONAL Grade Tier 1 vs Tier 2 classification** | Empirical rate split (`A`/`FAQ`/`Good` median `₹4,420–4,450/Qtl` vs `B`/`Below FAQ`/`Damaged`/`Kachra` median `₹3,960–4,010/Qtl`) has a **₹910/Qtl overlap zone** (`₹3,810–₹4,720`). | Labelled **PROVISIONAL** everywhere in reports and dashboard. **Not client-approved.** |",
            "| 11 | **Generic `SOYA` / `Soyabean` variety values** | Cannot determine whether generic labels represent Yellow or Black soybean. | Kept conservatively as `Soybean (Unspecified)`. |",
            f"| 12 | **Verify {rc['negative_pay_lag_rows']} negative payment lags (`PAY_DATE < TXN_DATE`)** | `46` purchase, `5` sale (`-3` days: 43, `-2`: 4, `-1`: 4). | Preserved in `v_negative_pay_lag_audit`; excluded from `avg_valid_pay_lag_days`. |",
            "| 13 | **Master-data cleanup: `PARTY_CODE` ↔ `PARTY_NAME` & missing `MARKET`** | `120` purchase `PARTY_NAME`s map to >1 `PARTY_CODE`; `21` `PARTY_CODE`s map to >1 `PARTY_NAME`; `149` purchase rows lack `PARTY_CODE`; `957` purchase rows (22.43%) lack `MARKET`. | Unknown future `MARKET` values map to `Unmapped` (never silently `NULL`). Missing `MARKET` displays as `MISSING / UNSPECIFIED`. |",
            "",
        ]
    )


def render_release1_report_md(profile: dict[str, Any]) -> str:
    rc = profile["row_counts"]
    kpi = profile["clean_purchase_kpis"]
    ent = profile["entity_counts_pii_free"]

    lines: list[str] = [
        "# HarvestIQ — Release 1 Implementation Report (Post-Audit Hardened)",
        "",
        "> **Privacy notice**: Aggregate, PII-free metrics only. No client names, mobile numbers, party codes, villages, transaction IDs, remarks, or raw rows are included.",
        "",
        "## 1. Governance & Approved Decisions",
        f"- **Agent commission included in landed cost (`DEC-002`)**: `{profile['governance']['agent_commission_included_in_landed_cost']}` (₹{profile['governance']['agent_commission_rate_per_qtl_inr']:.2f}/Qtl, `{profile['governance']['agent_commission_cost_type']}`, {profile['governance']['agent_commission_decision_ref']}; supersedes `DEC-001`)",
        f"- **Page 9 Market Arrivals Analysis enabled**: `{profile['governance']['page9_market_arrivals_enabled']}` (deferred)",
        f"- **Agent identifier present in authorised source**: `{profile['governance']['agent_identifier_present_in_source']}`",
        f"- **Variable ancillary cost columns present in source**: `{profile['governance']['variable_ancillary_cost_columns_present_in_source']}`",
        f"- **Composite quality scoring weights approved**: `{profile['governance']['composite_quality_weights_approved']}`",
        f"- **Reconciliation threshold (unchanged)**: `±{profile['governance']['recon_tolerance_ratio_unchanged']*100:.0f}%` (secondary warning band: `±{profile['governance']['recon_borderline_warning_band_ratio']*100:.2f}%`)",
        f"- **`Bag = 60 Kg` factor status**: `{profile['governance']['bag_60kg_factor_status']}` (**PROVISIONAL**)",
        f"- **Grade tier status**: `{profile['governance']['grade_tier_status']}` (**PROVISIONAL**)",
        "",
        "## 2. Row Preservation & Reconciliation Summary",
        f"- **Total raw rows (Stage 1)**: **{rc['total_raw_rows']:,}**",
        f"- **Total cleaned rows preserved (Stage 2)**: **{rc['total_cleaned_rows_preserved']:,}** (rows dropped: **{rc['rows_dropped']}**)",
        f"- **Purchase rows (raw)**: {rc['purchase_rows_raw']:,} | **Sale rows (raw)**: {rc['sale_rows_raw']:,}",
        f"- **Clean reconciled & unique purchase rows (unresolved conflict groups excluded)**: **{rc['clean_purchase_analytics_rows']:,}** (distinct `TXN_NO`: **{rc['clean_purchase_distinct_txn_no']:,}**)",
        f"- **Amount/Qty discrepancy rows flagged**: **{rc['discrepancy_rows_all']:,}** ({rc['discrepancy_rows_purchase']:,} purchase, {rc['discrepancy_rows_sale']:,} sale)",
        f"- **Borderline reconciliation warning rows (`0.15% < |diff| ≤ 1.0%`)**: **{rc['borderline_recon_warning_rows']:,}**",
        f"- **Exact duplicate extra rows**: {rc['exact_duplicate_extra_rows']:,}",
        f"- **Duplicate `TXN_NO` groups**: {rc['duplicate_txn_no_groups']:,} ({rc['duplicate_txn_no_extra_rows']:,} extra rows)",
        f"- **Unresolved conflicting `TXN_NO` groups (all paired `QTY=1` anomalies with substituted `PARTY_NAME`)**: **{rc['unresolved_conflict_txn_groups']:,}** groups (**{rc['unresolved_conflict_rows_total']:,}** rows total — excluded in full from clean analytics)",
        f"- **Negative payment-lag rows (`PAY_DATE < TXN_DATE`)**: {rc['negative_pay_lag_rows']:,}",
        f"- **Total rows with any audit flag (`audit_flagged_rows.parquet`)**: {rc['audit_flagged_rows_total']:,}",
        "",
        "### Reconciliation Breakdown (All 4,267 Rows)",
        "",
        "| Status | Rows | Recorded Amount (₹) | Expected Amount (₹) | Abs Variance (₹) |",
        "|---|---:|---:|---:|---:|",
    ]
    for r in profile["reconciliation_breakdown_all"]:
        lines.append(
            f"| `{r['recon_status']}` | {r['rows']:,} | {r['recorded_amount_inr']:,.2f} "
            f"| {r['expected_amount_inr']:,.2f} | {r['abs_diff_inr']:,.2f} |"
        )

    lines.extend(
        [
            "",
            "## 3. Clean Purchase KPIs (Base Invoice + ₹15/Qtl Variable Commission; Excl. Missing Ancillary Costs)",
            f"- **Total eligible volume**: **{kpi['total_qty_qtl']:,.2f} Qtl**",
            f"- **Base purchase invoice spend**: **₹{kpi['total_base_purchase_inr']:,.2f}** (**₹{kpi['weighted_base_cost_per_qtl']:,.2f} / Qtl** qty-weighted; min ₹{kpi['min_base_cost_per_qtl']:,.2f}, max ₹{kpi['max_base_cost_per_qtl']:,.2f})",
            f"- **Agent commission (separate variable line @ ₹{kpi['agent_commission_rate_per_qtl_inr']:.2f}/Qtl)**: **₹{kpi['total_agent_commission_inr']:,.2f}**",
            f"- **Total landed cost incl. commission (excl. missing ancillary costs)**: **₹{kpi['total_landed_cost_incl_commission_inr']:,.2f}** (**₹{kpi['weighted_landed_cost_incl_commission_per_qtl']:,.2f} / Qtl** qty-weighted)",
            f"- **Other variable ancillary costs (freight, hamali, mandi fee, etc.)**: **`NULL`** (missing in authorised source — never assumed zero)",
            f"- **Moisture (numeric only)**: **{kpi['avg_moisture_pct_row_unweighted']:.2f}%** row-unweighted | **{kpi['avg_moisture_pct_qty_weighted']:.2f}%** qty-weighted",
            f"- **Foreign matter (numeric only)**: **{kpi['avg_fm_pct_row_unweighted']:.2f}%** row-unweighted | **{kpi['avg_fm_pct_qty_weighted']:.2f}%** qty-weighted",
            f"- **PROVISIONAL Tier-1 grade share (`A`/`FAQ`/`Good`, not client-approved)**: **{kpi['tier1_grade_share_pct_provisional_row_based']:.2f}%** row-based | **{kpi['tier1_grade_share_pct_provisional_qty_based']:.2f}%** qty-based",
            f"- *Note*: {kpi['note']}",
            "",
            "## 4. Available Verified Entity Cardinality (PII-Free)",
            f"- Distinct purchase `PARTY_NAME`s: **{ent['distinct_purchase_party_names']}**",
            f"- Distinct non-empty purchase `PARTY_CODE`s: **{ent['distinct_purchase_party_codes_non_empty']}**",
            f"- Distinct non-empty purchase `VILLAGE`s: **{ent['distinct_purchase_villages_non_empty']}**",
            f"- Distinct non-empty purchase `MARKET`s: **{ent['distinct_purchase_markets_non_empty']}**",
            f"- Distinct procurement **agents** identified in source: **{ent['distinct_agents_identified']}** (blocker #1)",
            "",
            "## 5. Clean Purchase Comparison by Market",
            "",
            "| Market | Clean Rows | Qty (Qtl) | Base Invoice (₹/Qtl) | Comm. ₹15/Qtl (₹) | Landed incl. Comm. (₹/Qtl) | Moist % (Row-Avg) | FM % (Row-Avg) | PROVISIONAL Tier-1 % (Row) |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
    )
    for m in profile["market_summary_clean"]:
        lines.append(
            f"| {m['market']} | {m['clean_txn_count']:,} | {m['total_qty_qtl']:,.2f} "
            f"| ₹{m['weighted_base_cost_per_qtl']:,.2f} | ₹{m['total_agent_commission_inr']:,.2f} "
            f"| ₹{m['weighted_landed_cost_incl_commission_per_qtl']:,.2f} "
            f"| {m['avg_moisture_pct']:.2f} | {m['avg_fm_pct']:.2f} | {m['tier1_grade_share_pct']:.2f}% |"
        )

    lines.extend(
        [
            "",
            "## 6. Clean Purchase Comparison by PROVISIONAL Grade Tier",
            "",
            "| PROVISIONAL Grade Tier | Clean Rows | Qty (Qtl) | Base Invoice (₹/Qtl) | Comm. ₹15/Qtl (₹) | Landed incl. Comm. (₹/Qtl) | Moist % (Row-Avg) | FM % (Row-Avg) |",
            "|---|---:|---:|---:|---:|---:|---:|---:|",
        ]
    )
    for g in profile["grade_tier_summary_clean"]:
        lines.append(
            f"| {g['grade_tier']} | {g['clean_txn_count']:,} | {g['total_qty_qtl']:,.2f} "
            f"| ₹{g['weighted_base_cost_per_qtl']:,.2f} | ₹{g['total_agent_commission_inr']:,.2f} "
            f"| ₹{g['weighted_landed_cost_incl_commission_per_qtl']:,.2f} "
            f"| {g['avg_moisture_pct']:.2f} | {g['avg_fm_pct']:.2f} |"
        )

    lines.extend(
        [
            "",
            "## 7. Clean Purchase Comparison by Variety Group",
            "",
            "| Variety Group | Clean Rows | Qty (Qtl) | Base Invoice (₹/Qtl) | Comm. ₹15/Qtl (₹) | Landed incl. Comm. (₹/Qtl) | Moist % (Row-Avg) | FM % (Row-Avg) |",
            "|---|---:|---:|---:|---:|---:|---:|---:|",
        ]
    )
    for v in profile["variety_summary_clean"]:
        lines.append(
            f"| {v['variety_group']} | {v['clean_txn_count']:,} | {v['total_qty_qtl']:,.2f} "
            f"| ₹{v['weighted_base_cost_per_qtl']:,.2f} | ₹{v['total_agent_commission_inr']:,.2f} "
            f"| ₹{v['weighted_landed_cost_incl_commission_per_qtl']:,.2f} "
            f"| {v['avg_moisture_pct']:.2f} | {v['avg_fm_pct']:.2f} |"
        )

    lines.extend(
        [
            "",
            "## 8. Quality Measurement Status (All 3,896 Raw Purchase Rows)",
            f"- **Moisture status counts**: `{profile['quality_status_purchase']['moisture_status_counts']}`",
            f"- **Foreign matter status counts**: `{profile['quality_status_purchase']['foreign_matter_status_counts']}`",
            "",
            "## 9. Local Artifacts Generated (Gitignored under `data/`)",
            "- `data/curated/transactions_cleaned.parquet` (4,267 rows — 0 dropped)",
            "- `data/curated/financial_discrepancies.parquet` (149 rows — exact match to `v_financial_discrepancies`)",
            "- `data/curated/audit_flagged_rows.parquet` (all rows with any audit flag)",
            "- `data/warehouse/harvestiq.duckdb` (analytical tables & audit views; no Page 9 objects)",
            "- `data/output/harvestiq_dashboard.html` (offline interactive dashboard; no `MOBILE` numbers)",
            "",
            "See `reports/open_questions_and_blockers.md` for all unresolved client questions.",
            "",
        ]
    )
    return "\n".join(lines)


def run_release1_pipeline() -> dict[str, Any]:
    cleaned_df = run_cleaning_pipeline()
    db_path = build_duckdb_warehouse()
    profile = build_release1_profile(cleaned_df)

    RELEASE1_REPORT_MD.parent.mkdir(parents=True, exist_ok=True)
    RELEASE1_REPORT_MD.write_text(render_release1_report_md(profile), encoding="utf-8")
    OPEN_QUESTIONS_MD.write_text(render_open_questions_md(profile), encoding="utf-8")

    html_path = build_dashboard(db_path=db_path)
    return {
        "profile": profile,
        "db_path": str(db_path),
        "dashboard_html": str(html_path),
    }


if __name__ == "__main__":
    out = run_release1_pipeline()
    rc = out["profile"]["row_counts"]
    kpi = out["profile"]["clean_purchase_kpis"]
    print(
        f"Release 1 pipeline complete: {rc['total_cleaned_rows_preserved']} rows preserved, "
        f"{rc['clean_purchase_analytics_rows']} clean purchase rows (distinct TXN_NO={rc['clean_purchase_distinct_txn_no']}), "
        f"avg base invoice = Rs {kpi['weighted_base_cost_per_qtl']}/Qtl, "
        f"commission (@ Rs 15/Qtl) = Rs {kpi['total_agent_commission_inr']:,.2f}, "
        f"landed incl comm = Rs {kpi['weighted_landed_cost_incl_commission_per_qtl']}/Qtl, "
        f"discrepancies = {rc['discrepancy_rows_all']}, "
        f"unresolved conflicts = {rc['unresolved_conflict_txn_groups']} groups ({rc['unresolved_conflict_rows_total']} rows)"
    )
    print(f"DuckDB: {out['db_path']}")
    print(f"Dashboard: {out['dashboard_html']}")
