"""Offline, self-contained HTML dashboard generator for HarvestIQ Release 1.

Reads strictly from the local DuckDB warehouse and writes a single standalone
HTML file under gitignored ``data/output/``. Zero external CDN calls and zero
extra Python dependencies. Never exposes ``MOBILE`` numbers.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb

from harvestiq.release1_config import (
    AGENT_COMMISSION_RATE_PER_QTL_INR,
    DASHBOARD_HTML_PATH,
    DECISION_REF_AGENT_COMMISSION,
    DUCKDB_PATH,
    INCLUDE_AGENT_COMMISSION_IN_LANDED_COST,
    PAGE9_MARKET_ARRIVALS_ENABLED,
)


def _fetch_dicts(con: duckdb.DuckDBPyConnection, sql: str) -> list[dict[str, Any]]:
    cursor = con.execute(sql)
    cols = [d[0] for d in cursor.description]
    rows = cursor.fetchall()
    out: list[dict[str, Any]] = []
    for row in rows:
        record: dict[str, Any] = {}
        for k, v in zip(cols, row):
            if hasattr(v, "isoformat"):
                record[k] = v.isoformat()
            else:
                record[k] = v
        out.append(record)
    return out


def load_dashboard_payload(db_path: Path = DUCKDB_PATH) -> dict[str, Any]:
    """Query DuckDB views into a compact JSON-serializable payload (no MOBILE)."""
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        kpis = _fetch_dicts(
            con,
            """
            SELECT
                (SELECT COUNT(*) FROM cleaned_transactions) AS total_raw_rows,
                (SELECT COUNT(*) FROM cleaned_transactions WHERE txn_category = 'Purchase') AS purchase_raw_rows,
                (SELECT COUNT(*) FROM cleaned_transactions WHERE txn_category = 'Sale') AS sale_raw_rows,
                (SELECT COUNT(*) FROM v_purchase_reconciled_unique) AS clean_purchase_rows,
                (SELECT COUNT(*) FROM v_financial_discrepancies) AS discrepancy_rows_all,
                (SELECT COUNT(*) FROM v_financial_discrepancies WHERE txn_category = 'Purchase') AS discrepancy_rows_purchase,
                (SELECT COUNT(*) FROM cleaned_transactions WHERE has_borderline_recon_warning = TRUE) AS borderline_warn_rows,
                (SELECT COUNT(*) FROM cleaned_transactions WHERE is_exact_duplicate_extra = TRUE) AS exact_dup_extra_rows,
                (SELECT COUNT(DISTINCT TXN_NO) FROM cleaned_transactions WHERE txn_no_group_size > 1) AS dup_txn_groups,
                (SELECT COUNT(DISTINCT TXN_NO) FROM cleaned_transactions WHERE has_unresolved_txn_conflict = TRUE) AS conflict_txn_groups,
                (SELECT COUNT(*) FROM cleaned_transactions WHERE has_unresolved_txn_conflict = TRUE) AS conflict_rows_total,
                (SELECT COUNT(DISTINCT TXN_NO) FROM cleaned_transactions WHERE has_conflicting_party_name_for_txn = TRUE) AS conflicting_name_groups,
                (SELECT COUNT(*) FROM v_negative_pay_lag_audit) AS negative_pay_lag_rows,
                ROUND((SELECT SUM(qty_qtl) FROM v_purchase_reconciled_unique), 2) AS clean_qty_qtl,
                ROUND((SELECT SUM(base_purchase_cost_inr) FROM v_purchase_reconciled_unique), 2) AS clean_spend_inr,
                ROUND((SELECT SUM(base_purchase_cost_inr) / NULLIF(SUM(qty_qtl), 0) FROM v_purchase_reconciled_unique), 2) AS w_avg_cost_per_qtl,
                ROUND((SELECT SUM(agent_commission_inr) FROM v_purchase_reconciled_unique), 2) AS clean_commission_inr,
                ROUND((SELECT SUM(landed_cost_incl_commission_inr) FROM v_purchase_reconciled_unique), 2) AS clean_landed_incl_comm_inr,
                ROUND((SELECT SUM(landed_cost_incl_commission_inr) / NULLIF(SUM(qty_qtl), 0) FROM v_purchase_reconciled_unique), 2) AS w_avg_landed_incl_comm_per_qtl,
                ROUND((SELECT SUM(ABS(amount_diff_inr)) FROM v_financial_discrepancies WHERE txn_category = 'Purchase'), 2) AS purchase_abs_variance_inr
            """,
        )[0]

        recon = _fetch_dicts(
            con,
            """
            SELECT
                recon_status,
                txn_category,
                COUNT(*) AS rows,
                ROUND(SUM(amount_num), 2) AS recorded_amount_inr,
                ROUND(SUM(expected_amount_inr), 2) AS expected_amount_inr,
                ROUND(SUM(ABS(amount_diff_inr)), 2) AS abs_diff_inr
            FROM cleaned_transactions
            GROUP BY recon_status, txn_category
            ORDER BY rows DESC
            """,
        )

        # Compact transaction rows for interactive client-side filtering (NO MOBILE!)
        txns = _fetch_dicts(
            con,
            """
            SELECT
                reporting_month AS m,
                COALESCE(market_std, 'MISSING / UNSPECIFIED') AS mk,
                COALESCE(village_std, 'MISSING / UNSPECIFIED') AS vl,
                party_name_clean AS pn,
                GRADE AS gr,
                CASE WHEN is_tier1_grade THEN 1 ELSE 0 END AS t1,
                variety_group AS vr,
                COALESCE(agent_id, 'UNASSIGNED_NO_AGENT_SOURCE_DATA') AS ag,
                qty_qtl AS q,
                base_purchase_cost_inr AS amt,
                agent_commission_inr AS comm,
                landed_cost_incl_commission_inr AS ltot,
                moisture_pct AS mo,
                moisture_status AS mos,
                foreign_matter_pct AS fm,
                foreign_matter_status AS fms,
                is_reconciled AS rec,
                is_exact_duplicate_extra AS dup,
                has_unresolved_txn_conflict AS conf,
                is_eligible_for_clean_analytics AS clean,
                has_borderline_recon_warning AS bw,
                recon_status AS rs
            FROM cleaned_transactions
            WHERE txn_category = 'Purchase'
            """,
        )
        quality_dist = _fetch_dicts(
            con,
            """
            SELECT
                moisture_status,
                COUNT(*) AS rows
            FROM cleaned_transactions
            WHERE txn_category = 'Purchase'
            GROUP BY moisture_status
            ORDER BY rows DESC
            """,
        )
        fm_dist = _fetch_dicts(
            con,
            """
            SELECT
                foreign_matter_status,
                COUNT(*) AS rows
            FROM cleaned_transactions
            WHERE txn_category = 'Purchase'
            GROUP BY foreign_matter_status
            ORDER BY rows DESC
            """,
        )
    finally:
        con.close()

    return {
        "governance": {
            "commission_included": INCLUDE_AGENT_COMMISSION_IN_LANDED_COST,
            "commission_rate_per_qtl": AGENT_COMMISSION_RATE_PER_QTL_INR,
            "commission_decision_ref": DECISION_REF_AGENT_COMMISSION,
            "page9_enabled": PAGE9_MARKET_ARRIVALS_ENABLED,
        },
        "kpis": kpis,
        "recon": recon,
        "quality_dist": quality_dist,
        "fm_dist": fm_dist,
        "purchase_txns": txns,
    }


def render_dashboard_html(payload: dict[str, Any]) -> str:
    data_json = json.dumps(payload, separators=(",", ":"))
    # Avoid breaking out of <script> if any future value ever contains </script>
    data_json = data_json.replace("</", "<\\/")
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>HarvestIQ — Release 1 Base Invoice Cost &amp; Quality Analytics</title>
<style>
  :root {{
    --bg: #f6f7f9;
    --surface: #ffffff;
    --border: #dfe3e8;
    --text: #1c2430;
    --muted: #5b6676;
    --accent: #2e6b4e;
    --accent-soft: #e6f2ec;
    --warn-bg: #fff8e6;
    --warn-border: #e6c25b;
    --warn-text: #6e5208;
    --danger-bg: #fdecec;
    --danger-border: #e09999;
    --danger: #9f2d2d;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    background: var(--bg); color: var(--text); line-height: 1.45;
  }}
  header {{
    background: var(--accent); color: #fff; padding: 18px 28px;
    display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px;
  }}
  header h1 {{ margin: 0; font-size: 20px; font-weight: 650; }}
  header .sub {{ font-size: 13px; opacity: 0.92; }}
  .badge {{
    background: rgba(255,255,255,0.18); padding: 4px 10px; border-radius: 999px;
    font-size: 12px; font-weight: 600;
  }}
  main {{ max-width: 1360px; margin: 0 auto; padding: 20px 24px 48px; }}
  .banner {{
    background: var(--warn-bg); border: 1px solid var(--warn-border); color: var(--warn-text);
    border-radius: 8px; padding: 12px 16px; margin-bottom: 16px; font-size: 13px;
  }}
  .banner.danger {{
    background: var(--danger-bg); border-color: var(--danger-border); color: var(--danger);
  }}
  .banner strong {{ display: block; margin-bottom: 4px; }}
  .banner ul {{ margin: 4px 0 0 18px; padding: 0; }}
  .tabs {{ display: flex; gap: 8px; margin-bottom: 16px; flex-wrap: wrap; }}
  .tab {{
    background: var(--surface); border: 1px solid var(--border); color: var(--text);
    padding: 8px 14px; border-radius: 6px; cursor: pointer; font-size: 13px; font-weight: 600;
  }}
  .tab.active {{ background: var(--accent); color: #fff; border-color: var(--accent); }}
  .controls {{
    background: var(--surface); border: 1px solid var(--border); border-radius: 8px;
    padding: 12px 16px; margin-bottom: 16px; display: flex; flex-wrap: wrap; gap: 14px; align-items: end;
  }}
  .ctrl label {{ display: block; font-size: 11px; text-transform: uppercase; color: var(--muted); font-weight: 600; margin-bottom: 4px; }}
  .ctrl select {{
    padding: 6px 10px; border: 1px solid var(--border); border-radius: 5px;
    font-size: 13px; background: #fff; color: var(--text);
  }}
  .kpi-grid {{
    display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
    gap: 12px; margin-bottom: 18px;
  }}
  .kpi {{
    background: var(--surface); border: 1px solid var(--border); border-radius: 8px; padding: 14px 16px;
  }}
  .kpi .label {{ font-size: 11px; text-transform: uppercase; color: var(--muted); font-weight: 600; }}
  .kpi .val {{ font-size: 21px; font-weight: 700; margin-top: 4px; color: var(--text); }}
  .kpi .note {{ font-size: 12px; color: var(--muted); margin-top: 3px; }}
  .kpi.warn .val {{ color: var(--danger); }}
  .panel {{
    background: var(--surface); border: 1px solid var(--border); border-radius: 8px;
    padding: 16px 18px; margin-bottom: 16px;
  }}
  .panel h2 {{ margin: 0 0 10px; font-size: 15px; font-weight: 650; }}
  .grid-2 {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(420px, 1fr)); gap: 16px; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 12.5px; }}
  th, td {{ padding: 7px 9px; border-bottom: 1px solid var(--border); text-align: left; vertical-align: top; }}
  th {{ font-size: 11px; text-transform: uppercase; color: var(--muted); background: #fafbfc; }}
  td.num, th.num {{ text-align: right; font-variant-numeric: tabular-nums; white-space: nowrap; }}
  .bar-wrap {{ background: #eef1f4; border-radius: 4px; height: 10px; min-width: 80px; overflow: hidden; }}
  .bar-fill {{ background: var(--accent); height: 100%; }}
  .hidden {{ display: none; }}
  .pill {{ display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 600; }}
  .pill.ok {{ background: var(--accent-soft); color: var(--accent); }}
  .pill.warn {{ background: var(--warn-bg); color: var(--warn-text); }}
  .pill.bad {{ background: var(--danger-bg); color: var(--danger); }}
  .muted {{ color: var(--muted); font-size: 12px; }}
  svg {{ width: 100%; height: auto; display: block; }}
  footer {{ text-align: center; font-size: 12px; color: var(--muted); margin-top: 24px; }}
</style>
</head>
<body>
<header>
  <div>
    <h1>HarvestIQ — Soybean Procurement Analytics</h1>
    <div class="sub">Release 1: Base Invoice Cost + &#8377;15/Qtl Variable Agent Commission (Excl. Missing Ancillary Costs), Quality &amp; Reconciliation (Dec 2025 – Nov 2026)</div>
  </div>
  <div>
    <span class="badge">Commission: Included (&#8377;15/Qtl Variable, DEC-002)</span>
    <span class="badge">Page 9 Market Arrivals: Deferred</span>
  </div>
</header>

<main>
  <div class="banner">
    <strong>Release 1 Scope &amp; Data Limitations (Read Before Interpreting Numbers)</strong>
    <ul>
      <li><strong>No Agent Identifier in Source Data:</strong> The authorised 18-column dataset contains no <code>AGENT_CODE</code> or <code>AGENT_NAME</code>. Comparisons below use verified available dimensions (Market, Village, Counterparty, Grade, Variety) — <em>not</em> invented agent names.</li>
      <li><strong>Base Invoice + &#8377;15/Qtl Agent Commission Only (NOT Full All-In Landed Cost):</strong> Per <code>DEC-002</code> (Ritika, 31 Dec 2026; supersedes <code>DEC-001</code>), variable agent commission at <strong>&#8377;15/Qtl</strong> is included as its own separate line on eligible clean purchases. Freight, hamali, unloading, mandi fee, cess, and deductions remain absent (<code>NULL</code>) and are never assumed zero.</li>
      <li><strong>Single-Metric Ranking Only:</strong> Composite weighted quality ranking is disabled pending client-approved scoring weights.</li>
      <li><strong>PROVISIONAL Assumptions (Not Client-Approved):</strong> <code>1 Bag = 60 Kg</code>, <code>RATE &lt; 200</code> = per Kg, and Grade <code>Tier-1 (A/FAQ/Good)</code> vs <code>Tier-2</code> (₹910/Qtl overlap zone) are empirical observations requiring client sign-off.</li>
      <li><strong>Conflict Exclusion Rule:</strong> All 18 conflicting <code>TXN_NO</code> groups (paired <code>QTY=1</code> anomalies with substituted <code>PARTY_NAME</code> values) are excluded in full from clean analytics rather than arbitrarily selecting one row.</li>
    </ul>
  </div>

  <div class="tabs">
    <button class="tab active" data-tab="overview">Overview &amp; Monthly Trend</button>
    <button class="tab" data-tab="compare">Comparison &amp; Single-Metric Ranking</button>
    <button class="tab" data-tab="quality">Quality Indicators</button>
    <button class="tab" data-tab="recon">Reconciliation &amp; Audit</button>
    <button class="tab" data-tab="blockers">Open Questions &amp; Blockers</button>
  </div>

  <div id="filterBar" class="controls">
    <div class="ctrl">
      <label for="fMonth">Reporting Month</label>
      <select id="fMonth"><option value="ALL">All 12 Months</option></select>
    </div>
    <div class="ctrl">
      <label for="fMarket">Market</label>
      <select id="fMarket"><option value="ALL">All Markets</option></select>
    </div>
    <div class="ctrl">
      <label for="fScope">Record Scope</label>
      <select id="fScope">
        <option value="CLEAN">Clean Reconciled Unique Purchases (Conflict Groups Excluded)</option>
        <option value="ALL_PUR">All Purchase Rows (incl. Discrepancies, Dups &amp; Conflicts)</option>
      </select>
    </div>
  </div>

  <div id="allPurWarn" class="banner danger hidden">
    <strong>Warning: All Purchase Rows Scope Active (Includes Anomalous &amp; Conflicting Records)</strong>
    The metrics, charts, and rankings below currently mix <code>10×</code>, <code>0.1×</code>, <code>±10%</code>, <code>QTY=1</code> discrepancy rows, exact duplicate copies, and unresolved <code>TXN_NO</code> conflict groups into averages and totals. Switch back to <strong>Clean Reconciled Unique Purchases</strong> for reliable base invoice cost comparisons.
  </div>

  <section id="tab-overview">
    <div class="kpi-grid" id="kpiGrid"></div>
    <div class="grid-2">
      <div class="panel">
        <h2 id="chartVolTitle">Monthly Purchase Volume (Qtl)</h2>
        <div id="chartVol"></div>
      </div>
      <div class="panel">
        <h2 id="chartCostTitle">Monthly Qty-Weighted Landed Cost incl. &#8377;15/Qtl Commission (&#8377;/Qtl, Excl. Missing Ancillary)</h2>
        <div id="chartCost"></div>
      </div>
    </div>
    <div class="panel">
      <h2 id="tblMonthlyTitle">Monthly Purchase Summary</h2>
      <div style="overflow-x:auto"><table id="tblMonthly"></table></div>
    </div>
  </section>

  <section id="tab-compare" class="hidden">
    <div class="controls">
      <div class="ctrl">
        <label for="fDim">Comparison Dimension</label>
        <select id="fDim">
          <option value="mk">Market (Verified)</option>
          <option value="vl">Village (Verified)</option>
          <option value="pn">Counterparty / PARTY_NAME (Not Agent)</option>
          <option value="gr">Grade (Raw)</option>
          <option value="vr">Variety Group</option>
          <option value="ag">Agent ID (Pending Client Mapping)</option>
        </select>
      </div>
      <div class="ctrl">
        <label for="fRank">Single-Metric Ranking Rule</label>
        <select id="fRank">
          <option value="lcost">Lowest Landed Cost incl. &#8377;15/Qtl Commission (&#8377;/Qtl)</option>
          <option value="cost">Lowest Qty-Weighted Base Invoice Cost (&#8377;/Qtl)</option>
          <option value="moist">Lowest Row-Avg Moisture (%)</option>
          <option value="moistW">Lowest Qty-Weighted Moisture (%)</option>
          <option value="fm">Lowest Row-Avg Foreign Matter (%)</option>
          <option value="fmW">Lowest Qty-Weighted Foreign Matter (%)</option>
          <option value="t1">Highest PROVISIONAL Tier-1 Grade Share (% Row-Based)</option>
          <option value="vol">Highest Volume (Qtl)</option>
        </select>
      </div>
      <div class="muted">Composite quality score disabled pending client-approved weights. Tier-1 grouping is <strong>PROVISIONAL</strong> (not client-approved).</div>
    </div>
    <div class="panel">
      <h2 id="compareTitle">Comparison Table</h2>
      <p id="compareNote" class="muted"></p>
      <div style="overflow-x:auto"><table id="tblCompare"></table></div>
    </div>
  </section>

  <section id="tab-quality" class="hidden">
    <div class="grid-2">
      <div class="panel">
        <h2>Moisture Measurement Status (All Purchase Rows)</h2>
        <table id="tblMoistDist"></table>
        <p class="muted">All 472 <code>%</code>-suffix moisture entries equal a constant <strong>13%</strong> (shifting clean row-avg moisture up by ~+0.28 pp vs plain numeric readings). Qualitative <code>wet</code> and missing values remain <code>NULL</code>.</p>
      </div>
      <div class="panel">
        <h2>Foreign Matter Measurement Status (All Purchase Rows)</h2>
        <table id="tblFmDist"></table>
        <p class="muted">All 579 <code>%</code>-suffix FM entries equal a constant <strong>2%</strong> (shifting clean row-avg FM up by ~+0.08 pp vs plain numeric readings). Qualitative <code>high</code> and missing values remain <code>NULL</code>.</p>
      </div>
    </div>
    <div class="panel">
      <h2 id="tblQualityGradeTitle">Quality Breakdown by Raw Grade (Filtered Scope)</h2>
      <p class="muted">Shows both row-unweighted averages and quantity-weighted averages explicitly.</p>
      <div style="overflow-x:auto"><table id="tblQualityGrade"></table></div>
    </div>
  </section>

  <section id="tab-recon" class="hidden">
    <div class="panel">
      <h2>Amount vs Expected (QTY &times; Unit Factor &times; Rate) Reconciliation — All 4,267 Rows</h2>
      <p class="muted">Existing <code>&plusmn;1%</code> reconciliation threshold is unchanged pending client approval. Secondary warning band flags borderline variances in <code>(0.15%, 1.0%]</code>. Expected amount uses Qtl=100 kg, Kg=1 kg, Bag=60 kg (PROVISIONAL), and RATE&lt;200 as per kg.</p>
      <div style="overflow-x:auto"><table id="tblRecon"></table></div>
    </div>
    <div class="panel">
      <h2>Duplicate, Conflict &amp; Payment-Lag Audit Counts</h2>
      <table id="tblAuditCounts"></table>
    </div>
  </section>

  <section id="tab-blockers" class="hidden">
    <div class="panel">
      <h2>Approved Decisions Enforced</h2>
      <table>
        <tr><th>Decision</th><th>Status</th><th>Implementation</th></tr>
        <tr><td>Agent commission is a variable cost at &#8377;15/Qtl (<code>DEC-002</code>, Ritika, 31 Dec 2026; supersedes <code>DEC-001</code>)</td><td><span class="pill ok">Enforced</span></td><td>Included as a separate line on eligible clean purchases (<code>agent_commission_inr = qty_qtl &times; 15</code>; <code>commission_included_flag = TRUE</code>).</td></tr>
        <tr><td>Page 9 Market Arrivals Analysis</td><td><span class="pill warn">Deferred</span></td><td>Not built; zero views/pages created.</td></tr>
        <tr><td>Authorised client dataset only</td><td><span class="pill ok">Enforced</span></td><td>Only <code>MSP_soybean_purchases_Dec25_Nov26.zip</code> (12 CSVs, 4,267 rows) used.</td></tr>
        <tr><td>No fabricated values, mappings, or scoring rules</td><td><span class="pill ok">Enforced</span></td><td>Missing agents, variable costs, and composite weights remain explicitly disabled/<code>NULL</code>.</td></tr>
      </table>
    </div>
    <div class="panel">
      <h2>Client Clarifications / Blockers Required for Release 2</h2>
      <table>
        <tr><th>#</th><th>Blocker</th><th>Impact</th></tr>
        <tr><td>1</td><td><strong>Agent-to-transaction mapping</strong> (<code>TXN_NO</code> or <code>PARTY_CODE</code> &rarr; <code>agent_id</code>)</td><td>Blocks true agent-wise cost comparison and agent ranking.</td></tr>
        <tr><td>2</td><td><strong>Variable landed-cost components</strong> (freight, hamali, unloading, mandi fee, cess, deductions)</td><td>Blocks full landed cost beyond base purchase invoice amount.</td></tr>
        <tr><td>3</td><td><strong>Approved composite quality-ranking formula &amp; weights</strong></td><td>Blocks multi-factor ranking; Release 1 provides single-metric rankings only.</td></tr>
        <tr><td>4</td><td><strong>Confirm PROVISIONAL <code>1 Bag = 60 Kg</code> and <code>RATE &lt; 200</code> per-kg rule</strong></td><td>Currently empirically inferred from 96.51% reconciliation; not client-approved.</td></tr>
        <tr><td>5</td><td><strong>Disposition of 149 financial/qty discrepancies</strong> (39 &times; 0.1&times;, 26 &times; 10&times;, 35 &times; +10%, 31 &times; -10%, 18 &times; QTY=1)</td><td>Flagged in <code>v_financial_discrepancies</code> and <code>financial_discrepancies.parquet</code>.</td></tr>
        <tr><td>6</td><td><strong>18 conflicting <code>PARTY_NAME</code> <code>TXN_NO</code> groups</strong> (all paired <code>QTY=1</code> anomalies with substituted party names)</td><td>Entire conflict groups excluded from clean analytics pending client resolution.</td></tr>
        <tr><td>7</td><td><strong>Constant <code>13%</code> moisture &amp; <code>2%</code> FM in <code>%</code>-suffix records</strong> + <code>wet</code>/<code>high</code> policy</td><td>Likely flat/default entries; confirm whether to separate from measured lab readings.</td></tr>
        <tr><td>8</td><td><strong>PROVISIONAL Grade Tier 1 vs Tier 2</strong> (₹910/Qtl rate overlap zone)</td><td>Requires client-approved grade classification before operational use.</td></tr>
        <tr><td>9</td><td><strong>51 negative payment lags</strong> (<code>PAY_DATE</code> before <code>TXN_DATE</code>, down to -3 days)</td><td>Confirm whether advance payments or date-entry errors.</td></tr>
      </table>
    </div>
  </section>
</main>

<footer>HarvestIQ Release 1 &middot; Offline local build (gitignored under <code>data/output/</code>) &middot; Base invoice cost only (not full landed cost) &middot; No <code>MOBILE</code> numbers included.</footer>

<script>
const DATA = {data_json};
const escHtml = s => String(s ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;");
const fmtInt = n => n == null ? "—" : Math.round(n).toLocaleString("en-IN");
const fmtNum = (n, d=2) => n == null ? "—" : Number(n).toLocaleString("en-IN", {{minimumFractionDigits:d, maximumFractionDigits:d}});
const fmtInr = n => n == null ? "—" : "₹" + Number(n).toLocaleString("en-IN", {{maximumFractionDigits:0}});

const months = [...new Set(DATA.purchase_txns.map(r => r.m))].sort();
const markets = [...new Set(DATA.purchase_txns.map(r => r.mk))].sort();
const fMonth = document.getElementById("fMonth");
const fMarket = document.getElementById("fMarket");
const fScope = document.getElementById("fScope");
const fDim = document.getElementById("fDim");
const fRank = document.getElementById("fRank");
months.forEach(m => fMonth.add(new Option(m, m)));
markets.forEach(m => fMarket.add(new Option(m, m)));

function baseFilteredRows() {{
  const m = fMonth.value, mk = fMarket.value;
  return DATA.purchase_txns.filter(r => {{
    if (m !== "ALL" && r.m !== m) return false;
    if (mk !== "ALL" && r.mk !== mk) return false;
    return true;
  }});
}}

function scopedRows(baseRows) {{
  if (fScope.value === "CLEAN") return baseRows.filter(r => r.clean);
  return baseRows;
}}

function aggGroup(rows, keyFn) {{
  const map = new Map();
  for (const r of rows) {{
    const k = keyFn(r);
    if (!map.has(k)) {{
      map.set(k, {{key:k, n:0, q:0, amt:0, comm:0, ltot:0, moSum:0, moN:0, moWSum:0, moWQty:0, fmSum:0, fmN:0, fmWSum:0, fmWQty:0, t1:0, t1Qty:0, wet:0, high:0}});
    }}
    const g = map.get(k);
    const q = r.q || 0;
    g.n++; g.q += q; g.amt += r.amt || 0;
    if (r.comm != null) g.comm += r.comm;
    if (r.ltot != null) g.ltot += r.ltot;
    if (r.mo != null) {{ g.moSum += r.mo; g.moN++; g.moWSum += r.mo * q; g.moWQty += q; }}
    if (r.fm != null) {{ g.fmSum += r.fm; g.fmN++; g.fmWSum += r.fm * q; g.fmWQty += q; }}
    if (r.t1 === 1) {{ g.t1++; g.t1Qty += q; }}
    if (r.mos === "qualitative_wet") g.wet++;
    if (r.fms === "qualitative_high") g.high++;
  }}
  return [...map.values()].map(g => ({{
    key: g.key,
    n: g.n,
    q: g.q,
    amt: g.amt,
    comm: g.comm > 0 ? g.comm : null,
    ltot: g.ltot > 0 ? g.ltot : null,
    cost: g.q > 0 ? g.amt / g.q : null,
    lcost: g.ltot > 0 && g.q > 0 ? g.ltot / g.q : null,
    moist: g.moN > 0 ? g.moSum / g.moN : null,
    moistW: g.moWQty > 0 ? g.moWSum / g.moWQty : null,
    fm: g.fmN > 0 ? g.fmSum / g.fmN : null,
    fmW: g.fmWQty > 0 ? g.fmWSum / g.fmWQty : null,
    t1Pct: g.n > 0 ? g.t1 * 100 / g.n : null,
    t1QtyPct: g.q > 0 ? g.t1Qty * 100 / g.q : null,
    wetPct: g.n > 0 ? g.wet * 100 / g.n : null,
    highPct: g.n > 0 ? g.high * 100 / g.n : null,
  }}));
}}

function renderSvgBarChart(elId, labels, values, unit, color) {{
  const el = document.getElementById(elId);
  if (!values.length) {{ el.innerHTML = '<p class="muted">No data for current filter.</p>'; return; }}
  const W = 560, H = 220, padL = 58, padR = 12, padT = 18, padB = 38;
  const nonNull = values.filter(v => v != null);
  const maxV = nonNull.length ? Math.max(...nonNull, 1) : 1;
  const minV = (unit === "₹/Qtl" && nonNull.length) ? Math.floor(Math.min(...nonNull) * 0.95) : 0;
  const span = Math.max(maxV - minV, 1);
  const plotW = W - padL - padR, plotH = H - padT - padB;
  const bw = Math.min(plotW / values.length * 0.68, 48);
  let bars = "";
  values.forEach((v, i) => {{
    const slotW = plotW / values.length;
    const x = padL + i * slotW + (slotW - bw) / 2;
    const val = v == null ? minV : v;
    const h = ((val - minV) / span) * plotH;
    const y = padT + plotH - h;
    bars += `<rect x="${{x.toFixed(1)}}" y="${{y.toFixed(1)}}" width="${{bw.toFixed(1)}}" height="${{Math.max(h, 0).toFixed(1)}}" fill="${{color}}" rx="2"><title>${{escHtml(labels[i])}}: ${{fmtNum(v, unit === '₹/Qtl' ? 2 : 0)}} ${{escHtml(unit)}}</title></rect>`;
    bars += `<text x="${{(x + bw/2).toFixed(1)}}" y="${{H - 18}}" text-anchor="middle" font-size="9" fill="#5b6676">${{escHtml(labels[i].slice(2))}}</text>`;
  }});
  const yTop = `<text x="${{padL-6}}" y="${{padT+8}}" text-anchor="end" font-size="9" fill="#5b6676">${{fmtInt(maxV)}}</text>`;
  const yBot = `<text x="${{padL-6}}" y="${{padT+plotH}}" text-anchor="end" font-size="9" fill="#5b6676">${{fmtInt(minV)}}</text>`;
  el.innerHTML = `<svg viewBox="0 0 ${{W}} ${{H}}"><line x1="${{padL}}" y1="${{padT+plotH}}" x2="${{W-padR}}" y2="${{padT+plotH}}" stroke="#dfe3e8"/>${{yTop}}${{yBot}}${{bars}}</svg>`;
}}

function renderKpis(rows) {{
  const k = DATA.kpis;
  const g = aggGroup(rows, () => "all")[0] || {{n:0, q:0, amt:0, comm:null, ltot:null, cost:null, lcost:null, moist:null, moistW:null, fm:null, fmW:null, t1Pct:null, t1QtyPct:null}};
  const scopeLabel = fScope.value === "CLEAN" ? "Clean unique (conflicts excl.)" : "ALL purchase rows (incl. anomalies)";
  const cards = [
    ["Total Source Rows", fmtInt(k.total_raw_rows), `${{fmtInt(k.purchase_raw_rows)}} purchase / ${{fmtInt(k.sale_raw_rows)}} sale`, ""],
    ["Filtered Purchase Rows", fmtInt(g.n), scopeLabel, fScope.value === "ALL_PUR" ? "warn" : ""],
    ["Filtered Volume (Qtl)", fmtNum(g.q, 2), "Bag=60kg (PROVISIONAL)", ""],
    ["Base Invoice Cost (₹/Qtl)", g.cost == null ? "—" : "₹" + fmtNum(g.cost, 2), `Spend: ${{fmtInr(g.amt)}} (excl. comm.)`, fScope.value === "ALL_PUR" ? "warn" : ""],
    ["Agent Commission (Separate)", g.comm == null ? "—" : fmtInr(g.comm), "₹15/Qtl variable (eligible rows only; DEC-002)", ""],
    ["Landed Cost incl. Comm. (₹/Qtl)", g.lcost == null ? "—" : "₹" + fmtNum(g.lcost, 2), `Total: ${{fmtInr(g.ltot)}} (ancillary costs NULL)`, fScope.value === "ALL_PUR" ? "warn" : ""],
    ["Moisture / FM % (Row | Qty)", `${{fmtNum(g.moist,2)}}% | ${{fmtNum(g.fm,2)}}%`, `Qty-wtd: ${{fmtNum(g.moistW,2)}}% | ${{fmtNum(g.fmW,2)}}%`, ""],
    ["Discrepancies / Conflicts", `${{fmtInt(k.discrepancy_rows_all)}} / ${{fmtInt(k.conflict_txn_groups)}}`, `PROV. T1: ${{fmtNum(g.t1Pct,1)}}% row / ${{fmtNum(g.t1QtyPct,1)}}% qty`, "warn"],
  ];
  document.getElementById("kpiGrid").innerHTML = cards.map(c =>
    `<div class="kpi ${{c[3]}}"><div class="label">${{escHtml(c[0])}}</div><div class="val">${{escHtml(c[1])}}</div><div class="note">${{escHtml(c[2])}}</div></div>`
  ).join("");
}}

function renderMonthly(baseRows, filtered) {{
  const scopeTag = fScope.value === "CLEAN" ? "Clean Unique Purchases" : "ALL Purchase Rows (incl. Anomalies)";
  const mktTag = fMarket.value === "ALL" ? "All Markets" : fMarket.value;
  document.getElementById("chartVolTitle").textContent = `Monthly Purchase Volume (Qtl) — ${{scopeTag}} (${{mktTag}})`;
  document.getElementById("chartCostTitle").textContent = `Monthly Qty-Weighted Landed Cost incl. ₹15/Qtl Commission (₹/Qtl, Excl. Missing Ancillary) — ${{scopeTag}}`;
  document.getElementById("tblMonthlyTitle").textContent = `Monthly Purchase Summary — ${{scopeTag}} (${{mktTag}})`;

  const monthSet = [...new Set(baseRows.map(r => r.m))].sort();
  const byMonthBase = new Map();
  for (const r of baseRows) {{
    if (!byMonthBase.has(r.m)) byMonthBase.set(r.m, {{raw:0, disc:0, dup:0, conf:0, bw:0}});
    const b = byMonthBase.get(r.m);
    b.raw++;
    if (!r.rec) b.disc++;
    if (r.dup) b.dup++;
    if (r.conf) b.conf++;
    if (r.bw) b.bw++;
  }}
  const byMonthScope = new Map(aggGroup(filtered, r => r.m).map(g => [g.key, g]));
  const rows = monthSet.map(m => ({{
    m,
    b: byMonthBase.get(m),
    s: byMonthScope.get(m) || {{n:0, q:0, amt:0, comm:null, ltot:null, cost:null, lcost:null, moist:null, moistW:null, fm:null, fmW:null}},
  }}));

  renderSvgBarChart("chartVol", rows.map(r => r.m), rows.map(r => r.s.q), "Qtl", "#2e6b4e");
  renderSvgBarChart("chartCost", rows.map(r => r.m), rows.map(r => r.s.lcost ?? r.s.cost), "₹/Qtl", fScope.value === "ALL_PUR" ? "#9f2d2d" : "#3d6b8e");
  document.getElementById("tblMonthly").innerHTML = `
    <thead><tr>
      <th>Month</th><th class="num">Raw</th><th class="num">Scoped</th>
      <th class="num">Disc.</th><th class="num">Conf.</th>
      <th class="num">Qty (Qtl)</th><th class="num">Base Spend (₹)</th>
      <th class="num">Comm. ₹15/Qtl (₹)</th>
      <th class="num">Landed incl. Comm. (₹)</th>
      <th class="num">Base / Landed (₹/Qtl)</th>
      <th class="num">Moist % (Row/Qty)</th><th class="num">FM % (Row/Qty)</th>
    </tr></thead>
    <tbody>${{rows.map(r => `<tr>
      <td>${{escHtml(r.m)}}</td><td class="num">${{fmtInt(r.b.raw)}}</td>
      <td class="num">${{fmtInt(r.s.n)}}</td><td class="num">${{fmtInt(r.b.disc)}}</td>
      <td class="num">${{fmtInt(r.b.conf)}}</td>
      <td class="num">${{fmtNum(r.s.q,2)}}</td><td class="num">${{fmtInr(r.s.amt)}}</td>
      <td class="num">${{fmtInr(r.s.comm)}}</td>
      <td class="num">${{fmtInr(r.s.ltot)}}</td>
      <td class="num">${{r.s.cost == null ? "—" : "₹" + fmtNum(r.s.cost,2)}} / ${{r.s.lcost == null ? "—" : "₹" + fmtNum(r.s.lcost,2)}}</td>
      <td class="num">${{fmtNum(r.s.moist,2)}} / ${{fmtNum(r.s.moistW,2)}}</td>
      <td class="num">${{fmtNum(r.s.fm,2)}} / ${{fmtNum(r.s.fmW,2)}}</td>
    </tr>`).join("")}}</tbody>`;
}}

function renderCompare(rows) {{
  const dim = fDim.value;
  const rankBy = fRank.value;
  const grouped = aggGroup(rows, r => r[dim]);
  const asc = rankBy === "lcost" || rankBy === "cost" || rankBy === "moist" || rankBy === "moistW" || rankBy === "fm" || rankBy === "fmW";
  const key = rankBy === "lcost" ? "lcost"
            : rankBy === "cost" ? "cost"
            : rankBy === "moist" ? "moist"
            : rankBy === "moistW" ? "moistW"
            : rankBy === "fm" ? "fm"
            : rankBy === "fmW" ? "fmW"
            : rankBy === "t1" ? "t1Pct"
            : "q";
  grouped.sort((a, b) => {{
    if (a[key] == null && b[key] == null) return a.key.localeCompare(b.key);
    if (a[key] == null) return 1;
    if (b[key] == null) return -1;
    return asc ? a[key] - b[key] : b[key] - a[key];
  }});
  const maxQ = Math.max(...grouped.map(g => g.q), 1);
  const dimLabel = fDim.options[fDim.selectedIndex].text;
  document.getElementById("compareTitle").textContent = `${{dimLabel}} — Ranked by ${{fRank.options[fRank.selectedIndex].text}}`;
  document.getElementById("compareNote").textContent = dim === "ag"
    ? "Agent mapping is NOT available in the authorised dataset. Ranking is suppressed (—) for UNASSIGNED_NO_AGENT_SOURCE_DATA."
    : `Showing all ${{grouped.length}} rows (no silent truncation). Variable agent commission (₹15/Qtl, DEC-002) is shown separately; other variable ancillary costs (freight, hamali, mandi fee, etc.) are NULL. PROVISIONAL Tier-1 grouping is NOT client-approved.`;

  let rankCounter = 0;
  const bodyHtml = grouped.map(g => {{
    const isUnassignedAgent = dim === "ag" && g.key === "UNASSIGNED_NO_AGENT_SOURCE_DATA";
    const rankCell = (isUnassignedAgent || g[key] == null) ? "—" : String(++rankCounter);
    return `<tr>
      <td class="num">${{rankCell}}</td>
      <td>${{escHtml(g.key)}}</td><td class="num">${{fmtInt(g.n)}}</td>
      <td class="num">${{fmtNum(g.q, 2)}}</td>
      <td><div class="bar-wrap"><div class="bar-fill" style="width:${{(g.q/maxQ*100).toFixed(1)}}%"></div></div></td>
      <td class="num">${{g.cost == null ? "—" : "₹" + fmtNum(g.cost, 2)}}</td>
      <td class="num">${{fmtInr(g.comm)}}</td>
      <td class="num">${{g.lcost == null ? "—" : "₹" + fmtNum(g.lcost, 2)}}</td>
      <td class="num">${{fmtNum(g.moist, 2)}} / ${{fmtNum(g.moistW, 2)}}</td>
      <td class="num">${{fmtNum(g.wetPct, 1)}}%</td>
      <td class="num">${{fmtNum(g.fm, 2)}} / ${{fmtNum(g.fmW, 2)}}</td>
      <td class="num">${{fmtNum(g.highPct, 1)}}%</td>
      <td class="num">${{fmtNum(g.t1Pct, 1)}}% / ${{fmtNum(g.t1QtyPct, 1)}}%</td>
    </tr>`;
  }}).join("");

  document.getElementById("tblCompare").innerHTML = `
    <thead><tr>
      <th class="num">Rank</th><th>${{escHtml(dimLabel)}}</th><th class="num">Rows</th>
      <th class="num">Qty (Qtl)</th><th>Share</th>
      <th class="num">Base Invoice (₹/Qtl)</th>
      <th class="num">Comm. ₹15/Qtl (₹)</th>
      <th class="num">Landed incl. Comm. (₹/Qtl)</th>
      <th class="num">Moist % (Row / Qty-Wtd)</th><th class="num">Wet % (Row)</th>
      <th class="num">FM % (Row / Qty-Wtd)</th><th class="num">High FM % (Row)</th>
      <th class="num">PROVISIONAL Tier-1 % (Row / Qty)</th>
    </tr></thead>
    <tbody>${{bodyHtml}}</tbody>`;
}}

function renderQuality(rows) {{
  document.getElementById("tblMoistDist").innerHTML =
    `<thead><tr><th>Status</th><th class="num">Purchase Rows</th></tr></thead><tbody>` +
    DATA.quality_dist.map(r => `<tr><td><code>${{escHtml(r.moisture_status)}}</code></td><td class="num">${{fmtInt(r.rows)}}</td></tr>`).join("") + `</tbody>`;
  document.getElementById("tblFmDist").innerHTML =
    `<thead><tr><th>Status</th><th class="num">Purchase Rows</th></tr></thead><tbody>` +
    DATA.fm_dist.map(r => `<tr><td><code>${{escHtml(r.foreign_matter_status)}}</code></td><td class="num">${{fmtInt(r.rows)}}</td></tr>`).join("") + `</tbody>`;
  const byGrade = aggGroup(rows, r => r.gr).sort((a,b) => (b.cost||0)-(a.cost||0));
  document.getElementById("tblQualityGrade").innerHTML = `
    <thead><tr><th>Grade (Raw)</th><th class="num">Rows</th><th class="num">Qty (Qtl)</th><th class="num">Base Invoice (₹/Qtl, Qty-Wtd)</th><th class="num">Moist % (Row / Qty-Wtd)</th><th class="num">Wet % (Row)</th><th class="num">FM % (Row / Qty-Wtd)</th><th class="num">High FM % (Row)</th></tr></thead>
    <tbody>${{byGrade.map(g => `<tr>
      <td>${{escHtml(g.key)}}</td><td class="num">${{fmtInt(g.n)}}</td><td class="num">${{fmtNum(g.q,2)}}</td>
      <td class="num">${{g.cost == null ? "—" : "₹" + fmtNum(g.cost,2)}}</td>
      <td class="num">${{fmtNum(g.moist,2)}} / ${{fmtNum(g.moistW,2)}}</td><td class="num">${{fmtNum(g.wetPct,1)}}%</td>
      <td class="num">${{fmtNum(g.fm,2)}} / ${{fmtNum(g.fmW,2)}}</td><td class="num">${{fmtNum(g.highPct,1)}}%</td>
    </tr>`).join("")}}</tbody>`;
}}

function renderRecon() {{
  document.getElementById("tblRecon").innerHTML = `
    <thead><tr><th>Reconciliation Status</th><th>Category</th><th class="num">Rows</th><th class="num">Recorded Amount (₹)</th><th class="num">Expected Amount (₹)</th><th class="num">Abs Variance (₹)</th></tr></thead>
    <tbody>${{DATA.recon.map(r => `<tr>
      <td><span class="pill ${{r.recon_status === 'reconciled' ? 'ok' : 'bad'}}">${{escHtml(r.recon_status)}}</span></td>
      <td>${{escHtml(r.txn_category)}}</td><td class="num">${{fmtInt(r.rows)}}</td>
      <td class="num">${{fmtInr(r.recorded_amount_inr)}}</td><td class="num">${{fmtInr(r.expected_amount_inr)}}</td>
      <td class="num">${{fmtInr(r.abs_diff_inr)}}</td>
    </tr>`).join("")}}</tbody>`;
  const k = DATA.kpis;
  document.getElementById("tblAuditCounts").innerHTML = `
    <thead><tr><th>Audit Check</th><th class="num">Count</th><th>Handling</th></tr></thead>
    <tbody>
      <tr><td>Borderline reconciliation warnings (<code>0.15% &lt; |diff| &le; 1.0%</code>)</td><td class="num">${{fmtInt(k.borderline_warn_rows)}}</td><td>Secondary warning band; <code>&plusmn;1%</code> threshold unchanged pending client approval.</td></tr>
      <tr><td>Exact duplicate extra rows (all 18 columns match)</td><td class="num">${{fmtInt(k.exact_dup_extra_rows)}}</td><td>Preserved in raw &amp; cleaned tables; excluded from clean KPIs.</td></tr>
      <tr><td>Duplicate <code>TXN_NO</code> groups</td><td class="num">${{fmtInt(k.dup_txn_groups)}}</td><td>Auditable in <code>v_duplicate_audit</code>; row-order-independent canonical ranking.</td></tr>
      <tr><td>Unresolved conflicting <code>TXN_NO</code> groups (all paired <code>QTY=1</code> anomalies)</td><td class="num">${{fmtInt(k.conflict_txn_groups)}} (${{fmtInt(k.conflict_rows_total)}} rows)</td><td>Entire conflict groups excluded from clean analytics; auditable in <code>v_txn_conflict_audit</code>.</td></tr>
      <tr><td>Negative payment lag (<code>PAY_DATE &lt; TXN_DATE</code>)</td><td class="num">${{fmtInt(k.negative_pay_lag_rows)}}</td><td>Auditable in <code>v_negative_pay_lag_audit</code>; excluded from avg lag.</td></tr>
    </tbody>`;
}}

function refresh() {{
  document.getElementById("allPurWarn").classList.toggle("hidden", fScope.value !== "ALL_PUR");
  const baseRows = baseFilteredRows();
  const rows = scopedRows(baseRows);
  renderKpis(rows);
  renderMonthly(baseRows, rows);
  renderCompare(rows);
  renderQuality(rows);
}}

document.querySelectorAll(".tab").forEach(btn => {{
  btn.addEventListener("click", () => {{
    document.querySelectorAll(".tab").forEach(b => b.classList.remove("active"));
    btn.classList.add("active");
    document.querySelectorAll("main > section").forEach(sec => sec.classList.add("hidden"));
    document.getElementById("tab-" + btn.dataset.tab).classList.remove("hidden");
  }});
}});
[fMonth, fMarket, fScope, fDim, fRank].forEach(el => el.addEventListener("change", refresh));

renderRecon();
refresh();
</script>
</body>
</html>
"""


def build_dashboard(
    db_path: Path = DUCKDB_PATH,
    output_html: Path = DASHBOARD_HTML_PATH,
) -> Path:
    """Build the standalone offline Release 1 HTML dashboard."""
    payload = load_dashboard_payload(db_path=db_path)
    html = render_dashboard_html(payload)
    output_html.parent.mkdir(parents=True, exist_ok=True)
    output_html.write_text(html, encoding="utf-8")
    return output_html
