"""Configuration constants for HarvestIQ Release 1 (Stage 2+ analytics)."""

from __future__ import annotations

from pathlib import Path

from harvestiq.config import DATA_DIR, PROJECT_ROOT, REPORTS_DIR

# Directories and outputs (all client-level data stays inside gitignored data/)
CURATED_DIR = DATA_DIR / "curated"
CLEANED_TRANSACTIONS_PARQUET = CURATED_DIR / "transactions_cleaned.parquet"
FINANCIAL_DISCREPANCIES_PARQUET = CURATED_DIR / "financial_discrepancies.parquet"
AUDIT_FLAGGED_ROWS_PARQUET = CURATED_DIR / "audit_flagged_rows.parquet"

WAREHOUSE_DIR = DATA_DIR / "warehouse"
DUCKDB_PATH = WAREHOUSE_DIR / "harvestiq.duckdb"

OUTPUT_DIR = DATA_DIR / "output"
DASHBOARD_HTML_PATH = OUTPUT_DIR / "harvestiq_dashboard.html"

# Aggregate, PII-free reports (safe for Git)
RELEASE1_PROFILE_JSON = REPORTS_DIR / "release1_profile.json"
RELEASE1_REPORT_MD = REPORTS_DIR / "release1_report.md"
OPEN_QUESTIONS_MD = REPORTS_DIR / "open_questions_and_blockers.md"

# Approved business decisions (enforced in code and tests)
# DEC-002 (Ritika written clarification, 31 Dec 2026) supersedes DEC-001:
# Agent commission is a variable cost paid per quintal -> INCLUDED as a separate line.
INCLUDE_AGENT_COMMISSION_IN_LANDED_COST: bool = True
AGENT_COMMISSION_RATE_PER_QTL_INR: float = 15.0
AGENT_COMMISSION_COST_TYPE: str = "variable_per_qtl"
DECISION_REF_AGENT_COMMISSION: str = "DEC-002 (Ritika written clarification, 2026-12-31)"
PAGE9_MARKET_ARRIVALS_ENABLED: bool = False

# Verified/empirical conversion constants (Bag=60kg is empirically inferred from
# 96.51% AMOUNT reconciliation and flagged pending client confirmation)
UNIT_TO_KG_FACTORS: dict[str, float] = {
    "Qtl": 100.0,
    "Kg": 1.0,
    "Bag": 60.0,
}
RATE_PER_KG_THRESHOLD: float = 200.0
RECON_TOLERANCE_RATIO: float = 0.01  # +/- 1% around expected AMOUNT (unchanged pending client approval)
RECON_BORDERLINE_WARN_RATIO: float = 0.0015  # +/- 0.15% secondary warning band (observed max noise ~0.1435%)

# Explicit source-type classification
PURCHASE_TYPES: tuple[str, ...] = ("PUR", "Purchase", "Kharidi")
SALE_TYPES: tuple[str, ...] = ("Sale", "Oil Sale", "Meal Sale")

# Conservative variety grouping (generic SOYA/Soyabean left unspecified)
VARIETY_GROUP_MAP: dict[str, str] = {
    "Black": "Black Soybean",
    "Kali soya": "Black Soybean",
    "Yellow": "Yellow Soybean",
    "Soybean Yellow": "Yellow Soybean",
    "JS-9560": "JS-9560",
    "SOYA": "Soybean (Unspecified)",
    "Soyabean": "Soybean (Unspecified)",
}

# Provisional grade tier grouping based on observed ~Rs 450/Qtl median rate split
GRADE_TIER_MAP: dict[str, str] = {
    "A": "Tier 1 (A / FAQ / Good)",
    "FAQ": "Tier 1 (A / FAQ / Good)",
    "Good": "Tier 1 (A / FAQ / Good)",
    "B": "Tier 2 (B / Below FAQ / Damaged / Kachra)",
    "Below FAQ": "Tier 2 (B / Below FAQ / Damaged / Kachra)",
    "Damaged": "Tier 2 (B / Below FAQ / Damaged / Kachra)",
    "Kachra": "Tier 2 (B / Below FAQ / Damaged / Kachra)",
}

# Market label casing standardisation (syntactic only)
MARKET_STD_MAP: dict[str, str] = {
    "Indore mandi": "Indore Mandi",
    "Dewas mandi": "Dewas Mandi",
    "Plant gate": "Plant Gate",
    "Direct": "Direct",
    "Export": "Export",
    "Indore": "Indore",
    "Own plant": "Own Plant",
}

DATE_FORMATS: tuple[str, ...] = ("%Y-%m-%d", "%d-%m-%Y", "%d/%m/%y", "%d-%b-%y")

# Approved single-metric ranking directions (no composite score without approved weights)
APPROVED_RANKING_METRICS: dict[str, bool] = {
    "weighted_landed_cost_incl_commission_per_qtl": True,  # ascending: lower landed cost ranks #1
    "weighted_base_cost_per_qtl": True,  # ascending: lower base invoice cost ranks #1
    "avg_moisture_pct": True,  # ascending: lower moisture ranks #1
    "avg_fm_pct": True,  # ascending: lower foreign matter ranks #1
    "tier1_grade_share_pct": False,  # descending: higher Tier 1 share ranks #1
    "total_qty_qtl": False,  # descending: higher volume ranks #1
}

# Re-export for convenience
_ = PROJECT_ROOT
