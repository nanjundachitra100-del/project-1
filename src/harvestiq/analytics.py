"""DuckDB warehouse, quality indicators, comparison, and guarded ranking logic.

Strict governance rules enforced:
- DEC-002 (Ritika written clarification, 31 Dec 2026; supersedes DEC-001):
  Agent commission is a VARIABLE landed-cost component at Rs 15/Qtl, included
  as its own separate line on eligible clean purchases.
- Missing variable ancillary costs (freight, hamali, unloading, mandi fee, etc.)
  remain NULL and are never assumed to be zero.
- Page 9 Market Arrivals Analysis is NOT created (deferred decision).
- No fabricated agent IDs or variable ancillary costs.
- Composite quality scoring is blocked unless caller passes explicit approved weights.
- Discrepancies, duplicates, and negative payment lags remain auditable via views.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from harvestiq.config import COMBINED_RAW_PARQUET
from harvestiq.release1_config import (
    AGENT_COMMISSION_COST_TYPE,
    AGENT_COMMISSION_RATE_PER_QTL_INR,
    APPROVED_RANKING_METRICS,
    CLEANED_TRANSACTIONS_PARQUET,
    DECISION_REF_AGENT_COMMISSION,
    DUCKDB_PATH,
    INCLUDE_AGENT_COMMISSION_IN_LANDED_COST,
    PAGE9_MARKET_ARRIVALS_ENABLED,
    RELEASE1_PROFILE_JSON,
)


def _sql_quote_literal(value: str) -> str:
    """Safely quote a string literal for DuckDB SQL (escapes single quotes)."""
    return "'" + value.replace("'", "''") + "'"


def apply_agent_mapping(
    cleaned_df: pl.DataFrame,
    mapping_df: pl.DataFrame,
    join_key: str = "TXN_NO",
) -> pl.DataFrame:
    """Attach verified client-supplied agent mapping without inventing missing agents.

    Expects ``mapping_df`` to contain ``join_key`` (``TXN_NO`` or ``party_code_clean``)
    and ``agent_id`` (non-null). Never called with synthetic data in production.
    """
    if join_key not in ("TXN_NO", "party_code_clean"):
        raise ValueError(f"Unsupported join_key for agent mapping: {join_key!r}")
    if "agent_id" not in mapping_df.columns or join_key not in mapping_df.columns:
        raise ValueError(f"mapping_df must contain columns [{join_key!r}, 'agent_id']")
    if mapping_df[join_key].is_duplicated().any():
        raise ValueError(f"Duplicate keys found in mapping_df on {join_key!r}")

    mapped = (
        cleaned_df.drop(["agent_id", "agent_mapping_status"])
        .join(
            mapping_df.select([join_key, "agent_id"]),
            on=join_key,
            how="left",
        )
        .with_columns(
            pl.when(pl.col("agent_id").is_not_null())
            .then(pl.lit("mapped_from_authorised_file"))
            .otherwise(pl.lit("unmapped_missing_in_agent_file"))
            .alias("agent_mapping_status")
        )
    )
    return mapped


def rank_entities_single_metric(
    summary_df: pl.DataFrame,
    metric: str,
    entity_col: str,
) -> pl.DataFrame:
    """Rank entities strictly on a single verified objective metric.

    Entities with NULL for the requested metric are placed unranked at the bottom.
    """
    if metric not in APPROVED_RANKING_METRICS:
        raise ValueError(
            f"Unsupported or unapproved ranking metric: {metric!r}. "
            f"Allowed metrics: {sorted(APPROVED_RANKING_METRICS)}. "
            "Composite scoring requires explicit client-approved weights."
        )
    if metric not in summary_df.columns or entity_col not in summary_df.columns:
        raise ValueError(f"Columns {entity_col!r} and {metric!r} must exist in summary_df")

    ascending = APPROVED_RANKING_METRICS[metric]
    non_null = summary_df.filter(pl.col(metric).is_not_null()).sort(
        [metric, entity_col],
        descending=[not ascending, False],
    ).with_columns(
        pl.col(metric)
        .rank(method="min", descending=not ascending)
        .cast(pl.Int64)
        .alias("rank")
    )
    nulls = summary_df.filter(pl.col(metric).is_null()).sort(entity_col).with_columns(
        pl.lit(None, dtype=pl.Int64).alias("rank")
    )
    return pl.concat([non_null, nulls], how="vertical")


def compute_composite_score(
    summary_df: pl.DataFrame,
    approved_weights: dict[str, float] | None = None,
) -> pl.DataFrame:
    """Compute a weighted composite score ONLY when explicit approved weights are supplied.

    Raises ``ValueError`` if weights are omitted, empty, negative, or do not sum to 1.0,
    preventing silent fabrication of unapproved scoring rules.
    """
    if not approved_weights:
        raise ValueError(
            "Composite quality ranking is disabled in Release 1 because client-approved "
            "scoring weights have not been provided."
        )
    total_w = sum(approved_weights.values())
    if any(w < 0 for w in approved_weights.values()) or abs(total_w - 1.0) > 1e-6:
        raise ValueError(
            f"approved_weights must be non-negative and sum to 1.0 (got sum={total_w:.6f})"
        )
    unknown = set(approved_weights) - set(APPROVED_RANKING_METRICS)
    if unknown:
        raise ValueError(f"Unknown metrics in approved_weights: {sorted(unknown)}")

    # Min-max normalise each supplied metric to [0, 100] oriented so higher = better
    score_exprs: list[pl.Expr] = []
    for metric, weight in approved_weights.items():
        if metric not in summary_df.columns:
            raise ValueError(f"Metric column missing from summary_df: {metric!r}")
        col = pl.col(metric).cast(pl.Float64)
        cmin = col.min()
        cmax = col.max()
        span = cmax - cmin
        lower_is_better = APPROVED_RANKING_METRICS[metric]
        norm = (
            pl.when(col.is_null())
            .then(pl.lit(None, dtype=pl.Float64))
            .when(span == 0)
            .then(pl.lit(100.0))
            .when(pl.lit(lower_is_better))
            .then((cmax - col) / span * 100.0)
            .otherwise((col - cmin) / span * 100.0)
        )
        score_exprs.append(norm * weight)

    composite_expr = score_exprs[0]
    for expr in score_exprs[1:]:
        composite_expr = composite_expr + expr

    return (
        summary_df.with_columns(composite_expr.round(2).alias("composite_score"))
        .sort("composite_score", descending=True, nulls_last=True)
        .with_columns(
            pl.when(pl.col("composite_score").is_not_null())
            .then(pl.col("composite_score").rank(method="min", descending=True).cast(pl.Int64))
            .otherwise(pl.lit(None, dtype=pl.Int64))
            .alias("composite_rank")
        )
    )


def _dimension_view_sql(view_name: str, dim_expr: str, dim_alias: str) -> str:
    """SQL template for clean purchase comparison views (commission included separately at Rs 15/Qtl)."""
    return f"""
    CREATE OR REPLACE VIEW {view_name} AS
    SELECT
        COALESCE({dim_expr}, 'MISSING / UNSPECIFIED') AS {dim_alias},
        COUNT(*) AS clean_txn_count,
        ROUND(SUM(qty_qtl), 2) AS total_qty_qtl,
        ROUND(SUM(base_purchase_cost_inr), 2) AS total_base_purchase_inr,
        ROUND(SUM(base_purchase_cost_inr) / NULLIF(SUM(qty_qtl), 0), 2) AS weighted_base_cost_per_qtl,
        ROUND(SUM(agent_commission_inr), 2) AS total_agent_commission_inr,
        ROUND(SUM(agent_commission_inr) / NULLIF(SUM(qty_qtl), 0), 2) AS agent_commission_rate_per_qtl,
        ROUND(SUM(landed_cost_incl_commission_inr), 2) AS total_landed_cost_incl_commission_inr,
        ROUND(SUM(landed_cost_incl_commission_inr) / NULLIF(SUM(qty_qtl), 0), 2) AS weighted_landed_cost_incl_commission_per_qtl,
        ROUND(MIN(base_invoice_cost_per_qtl), 2) AS min_base_cost_per_qtl,
        ROUND(MAX(base_invoice_cost_per_qtl), 2) AS max_base_cost_per_qtl,
        COUNT(moisture_pct) AS moisture_numeric_count,
        ROUND(AVG(moisture_pct), 2) AS avg_moisture_pct,
        ROUND(SUM(CASE WHEN moisture_pct IS NOT NULL THEN moisture_pct * qty_qtl ELSE 0 END) / NULLIF(SUM(CASE WHEN moisture_pct IS NOT NULL THEN qty_qtl ELSE 0 END), 0), 2) AS qty_weighted_moisture_pct,
        ROUND(100.0 * SUM(CASE WHEN moisture_status = 'qualitative_wet' THEN 1 ELSE 0 END) / COUNT(*), 2) AS wet_flag_pct,
        ROUND(100.0 * SUM(CASE WHEN moisture_status = 'missing' THEN 1 ELSE 0 END) / COUNT(*), 2) AS moisture_missing_pct,
        COUNT(foreign_matter_pct) AS fm_numeric_count,
        ROUND(AVG(foreign_matter_pct), 2) AS avg_fm_pct,
        ROUND(SUM(CASE WHEN foreign_matter_pct IS NOT NULL THEN foreign_matter_pct * qty_qtl ELSE 0 END) / NULLIF(SUM(CASE WHEN foreign_matter_pct IS NOT NULL THEN qty_qtl ELSE 0 END), 0), 2) AS qty_weighted_fm_pct,
        ROUND(100.0 * SUM(CASE WHEN foreign_matter_status = 'qualitative_high' THEN 1 ELSE 0 END) / COUNT(*), 2) AS high_fm_flag_pct,
        ROUND(100.0 * SUM(CASE WHEN foreign_matter_status = 'missing' THEN 1 ELSE 0 END) / COUNT(*), 2) AS fm_missing_pct,
        ROUND(100.0 * SUM(CASE WHEN is_tier1_grade THEN 1 ELSE 0 END) / COUNT(*), 2) AS tier1_grade_share_pct,
        ROUND(100.0 * SUM(CASE WHEN is_tier1_grade THEN qty_qtl ELSE 0 END) / NULLIF(SUM(qty_qtl), 0), 2) AS tier1_qty_share_pct,
        ROUND(AVG(CASE WHEN pay_lag_days >= 0 THEN pay_lag_days ELSE NULL END), 2) AS avg_valid_pay_lag_days,
        CAST(NULL AS DOUBLE) AS variable_ancillary_cost_per_qtl,
        TRUE AS commission_included_flag,
        '{AGENT_COMMISSION_COST_TYPE}' AS commission_cost_type
    FROM v_purchase_reconciled_unique
    GROUP BY 1
    ORDER BY total_qty_qtl DESC;
    """


def build_duckdb_warehouse(
    raw_parquet: Path = COMBINED_RAW_PARQUET,
    cleaned_parquet: Path = CLEANED_TRANSACTIONS_PARQUET,
    db_path: Path = DUCKDB_PATH,
) -> Path:
    """Create or refresh the DuckDB analytical warehouse from verified Parquet files."""
    if PAGE9_MARKET_ARRIVALS_ENABLED:
        raise RuntimeError("Page 9 Market Arrivals Analysis is deferred and must remain disabled.")

    db_path.parent.mkdir(parents=True, exist_ok=True)
    raw_sql_path = _sql_quote_literal(raw_parquet.resolve().as_posix())
    clean_sql_path = _sql_quote_literal(cleaned_parquet.resolve().as_posix())

    con = duckdb.connect(str(db_path))
    try:
        con.execute(
            f"CREATE OR REPLACE TABLE raw_transactions AS SELECT * FROM read_parquet({raw_sql_path});"
        )
        con.execute(
            f"CREATE OR REPLACE TABLE cleaned_transactions AS SELECT * FROM read_parquet({clean_sql_path});"
        )

        # Clean purchase analytics view (excludes exact duplicates and amount/qty discrepancies)
        con.execute(
            """
            CREATE OR REPLACE VIEW v_purchase_reconciled_unique AS
            SELECT *
            FROM cleaned_transactions
            WHERE is_eligible_for_clean_analytics = TRUE;
            """
        )

        # Audit views ensuring ZERO hidden discrepancies or anomalies
        con.execute(
            """
            CREATE OR REPLACE VIEW v_financial_discrepancies AS
            SELECT
                source_file,
                reporting_month,
                source_row_number,
                TXN_NO,
                txn_date,
                txn_category,
                TYPE,
                party_name_clean,
                market_std,
                village_std,
                UNIT,
                qty_num,
                qty_qtl,
                rate_num,
                rate_basis,
                rate_per_qtl,
                amount_num,
                expected_amount_inr,
                amount_diff_inr,
                amount_ratio,
                recon_status,
                is_exact_duplicate_extra,
                is_txn_no_duplicate_extra
            FROM cleaned_transactions
            WHERE is_reconciled = FALSE
            ORDER BY ABS(amount_diff_inr) DESC;
            """
        )

        con.execute(
            """
            CREATE OR REPLACE VIEW v_duplicate_audit AS
            SELECT
                source_file,
                reporting_month,
                source_row_number,
                TXN_NO,
                txn_date,
                txn_category,
                party_code_clean,
                party_name_clean,
                amount_num,
                exact_dup_group_size,
                is_exact_duplicate_extra,
                txn_no_group_size,
                is_txn_no_duplicate_extra,
                is_preferred_txn_record,
                has_unresolved_txn_conflict,
                has_conflicting_party_name_for_txn
            FROM cleaned_transactions
            WHERE txn_no_group_size > 1
            ORDER BY TXN_NO, is_preferred_txn_record DESC, source_file, source_row_number;
            """
        )

        con.execute(
            """
            CREATE OR REPLACE VIEW v_txn_conflict_audit AS
            SELECT
                source_file,
                reporting_month,
                source_row_number,
                TXN_NO,
                txn_date,
                txn_category,
                party_code_clean,
                party_name_clean,
                UNIT,
                qty_num,
                qty_qtl,
                amount_num,
                recon_status,
                is_preferred_txn_record,
                is_txn_no_duplicate_extra,
                has_conflicting_party_name_for_txn
            FROM cleaned_transactions
            WHERE has_unresolved_txn_conflict = TRUE
            ORDER BY TXN_NO, is_preferred_txn_record DESC, source_file, source_row_number;
            """
        )

        con.execute(
            """
            CREATE OR REPLACE VIEW v_negative_pay_lag_audit AS
            SELECT
                source_file,
                reporting_month,
                source_row_number,
                TXN_NO,
                txn_date,
                pay_date,
                pay_lag_days,
                txn_category,
                party_name_clean,
                amount_num
            FROM cleaned_transactions
            WHERE has_negative_pay_lag = TRUE
            ORDER BY pay_lag_days ASC, txn_date;
            """
        )

        # Monthly purchase summary (reconciled unique + raw/discrepancy counts side-by-side)
        con.execute(
            """
            CREATE OR REPLACE VIEW v_monthly_purchase_summary AS
            WITH raw_m AS (
                SELECT
                    reporting_month,
                    COUNT(*) AS raw_purchase_rows,
                    SUM(CASE WHEN is_reconciled = FALSE THEN 1 ELSE 0 END) AS discrepancy_rows,
                    SUM(CASE WHEN has_borderline_recon_warning = TRUE THEN 1 ELSE 0 END) AS borderline_warn_rows,
                    SUM(CASE WHEN is_exact_duplicate_extra = TRUE THEN 1 ELSE 0 END) AS exact_dup_extra_rows,
                    SUM(CASE WHEN has_unresolved_txn_conflict = TRUE THEN 1 ELSE 0 END) AS conflict_group_rows,
                    ROUND(SUM(amount_num), 2) AS raw_purchase_amount_inr
                FROM cleaned_transactions
                WHERE txn_category = 'Purchase'
                GROUP BY reporting_month
            ),
            clean_m AS (
                SELECT
                    reporting_month,
                    COUNT(*) AS clean_purchase_rows,
                    ROUND(SUM(qty_qtl), 2) AS total_qty_qtl,
                    ROUND(SUM(base_purchase_cost_inr), 2) AS total_base_purchase_inr,
                    ROUND(SUM(base_purchase_cost_inr) / NULLIF(SUM(qty_qtl), 0), 2) AS weighted_base_cost_per_qtl,
                    ROUND(SUM(agent_commission_inr), 2) AS total_agent_commission_inr,
                    ROUND(SUM(landed_cost_incl_commission_inr), 2) AS total_landed_cost_incl_commission_inr,
                    ROUND(SUM(landed_cost_incl_commission_inr) / NULLIF(SUM(qty_qtl), 0), 2) AS weighted_landed_cost_incl_commission_per_qtl,
                    ROUND(AVG(moisture_pct), 2) AS avg_moisture_pct,
                    ROUND(AVG(foreign_matter_pct), 2) AS avg_fm_pct,
                    ROUND(100.0 * SUM(CASE WHEN moisture_status = 'qualitative_wet' THEN 1 ELSE 0 END) / COUNT(*), 2) AS wet_flag_pct,
                    ROUND(100.0 * SUM(CASE WHEN foreign_matter_status = 'qualitative_high' THEN 1 ELSE 0 END) / COUNT(*), 2) AS high_fm_flag_pct,
                    ROUND(100.0 * SUM(CASE WHEN is_tier1_grade THEN 1 ELSE 0 END) / COUNT(*), 2) AS tier1_grade_share_pct
                FROM v_purchase_reconciled_unique
                GROUP BY reporting_month
            )
            SELECT
                r.reporting_month,
                r.raw_purchase_rows,
                c.clean_purchase_rows,
                r.discrepancy_rows,
                r.borderline_warn_rows,
                r.exact_dup_extra_rows,
                r.conflict_group_rows,
                r.raw_purchase_amount_inr,
                c.total_qty_qtl,
                c.total_base_purchase_inr,
                c.weighted_base_cost_per_qtl,
                c.total_agent_commission_inr,
                c.total_landed_cost_incl_commission_inr,
                c.weighted_landed_cost_incl_commission_per_qtl,
                c.avg_moisture_pct,
                c.avg_fm_pct,
                c.wet_flag_pct,
                c.high_fm_flag_pct,
                c.tier1_grade_share_pct
            FROM raw_m r
            LEFT JOIN clean_m c USING (reporting_month)
            ORDER BY r.reporting_month;
            """
        )

        # Comparison views on available verified dimensions (clearly NOT agents)
        con.execute(_dimension_view_sql("v_comparison_by_market", "market_std", "market_std"))
        con.execute(_dimension_view_sql("v_comparison_by_village", "village_std", "village_std"))
        con.execute(_dimension_view_sql("v_comparison_by_party", "party_name_clean", "party_name_clean"))
        con.execute(_dimension_view_sql("v_comparison_by_grade", "GRADE", "grade_raw"))
        con.execute(_dimension_view_sql("v_comparison_by_grade_tier", "grade_tier", "grade_tier"))
        con.execute(_dimension_view_sql("v_comparison_by_variety", "variety_group", "variety_group"))

        # Agent-ready comparison view (shows unassigned honestly until client supplies mapping)
        con.execute(
            """
            CREATE OR REPLACE VIEW v_agent_comparison_ready AS
            SELECT
                COALESCE(agent_id, 'UNASSIGNED_NO_AGENT_SOURCE_DATA') AS agent_id,
                agent_mapping_status,
                COUNT(*) AS clean_txn_count,
                ROUND(SUM(qty_qtl), 2) AS total_qty_qtl,
                ROUND(SUM(base_purchase_cost_inr), 2) AS total_base_purchase_inr,
                ROUND(SUM(base_purchase_cost_inr) / NULLIF(SUM(qty_qtl), 0), 2) AS weighted_base_cost_per_qtl,
                ROUND(SUM(agent_commission_inr), 2) AS total_agent_commission_inr,
                ROUND(SUM(agent_commission_inr) / NULLIF(SUM(qty_qtl), 0), 2) AS agent_commission_rate_per_qtl,
                ROUND(SUM(landed_cost_incl_commission_inr), 2) AS total_landed_cost_incl_commission_inr,
                ROUND(SUM(landed_cost_incl_commission_inr) / NULLIF(SUM(qty_qtl), 0), 2) AS weighted_landed_cost_incl_commission_per_qtl,
                ROUND(AVG(moisture_pct), 2) AS avg_moisture_pct,
                ROUND(AVG(foreign_matter_pct), 2) AS avg_fm_pct,
                ROUND(100.0 * SUM(CASE WHEN is_tier1_grade THEN 1 ELSE 0 END) / COUNT(*), 2) AS tier1_grade_share_pct,
                CAST(NULL AS DOUBLE) AS variable_ancillary_cost_per_qtl,
                TRUE AS commission_included_flag,
                '{AGENT_COMMISSION_COST_TYPE}' AS commission_cost_type,
                CAST(NULL AS DOUBLE) AS composite_quality_score
            FROM v_purchase_reconciled_unique
            GROUP BY agent_id, agent_mapping_status;
            """
        )

        # Ensure Page 9 market arrivals view does NOT exist
        tables = [r[0] for r in con.execute("SHOW TABLES").fetchall()]
        if any("arrival" in t.lower() or "page9" in t.lower() for t in tables):
            raise RuntimeError("Deferred Page 9 object detected in DuckDB warehouse")
    finally:
        con.close()

    return db_path


def build_release1_profile(
    cleaned_df: pl.DataFrame,
    profile_path: Path = RELEASE1_PROFILE_JSON,
) -> dict[str, Any]:
    """Compute aggregate, PII-free Release 1 metrics and write JSON."""
    pur_raw = cleaned_df.filter(pl.col("txn_category") == "Purchase")
    sale_raw = cleaned_df.filter(pl.col("txn_category") == "Sale")
    pur_clean = cleaned_df.filter(pl.col("is_eligible_for_clean_analytics"))
    disc_all = cleaned_df.filter(~pl.col("is_reconciled"))
    disc_pur = pur_raw.filter(~pl.col("is_reconciled"))
    disc_sale = sale_raw.filter(~pl.col("is_reconciled"))

    recon_breakdown = (
        cleaned_df.group_by("recon_status")
        .agg(
            pl.len().alias("rows"),
            pl.col("amount_num").sum().round(2).alias("recorded_amount_inr"),
            pl.col("expected_amount_inr").sum().round(2).alias("expected_amount_inr"),
            pl.col("amount_diff_inr").sum().round(2).alias("net_diff_inr"),
            pl.col("amount_diff_inr").abs().sum().round(2).alias("abs_diff_inr"),
        )
        .sort("rows", descending=True)
        .to_dicts()
    )

    purchase_recon_breakdown = (
        pur_raw.group_by("recon_status")
        .agg(
            pl.len().alias("rows"),
            pl.col("amount_num").sum().round(2).alias("recorded_amount_inr"),
            pl.col("expected_amount_inr").sum().round(2).alias("expected_amount_inr"),
            pl.col("amount_diff_inr").abs().sum().round(2).alias("abs_diff_inr"),
        )
        .sort("rows", descending=True)
        .to_dicts()
    )

    clean_qty = float(pur_clean["qty_qtl"].sum())
    clean_spend = float(pur_clean["base_purchase_cost_inr"].sum())
    clean_commission = float(pur_clean["agent_commission_inr"].sum())
    clean_landed_incl_comm = float(pur_clean["landed_cost_incl_commission_inr"].sum())
    w_avg_cost = round(clean_spend / clean_qty, 2) if clean_qty > 0 else None
    w_avg_landed_incl_comm = round(clean_landed_incl_comm / clean_qty, 2) if clean_qty > 0 else None

    moist_status = {
        r["moisture_status"]: r["len"]
        for r in pur_raw.group_by("moisture_status").len().to_dicts()
    }
    fm_status = {
        r["foreign_matter_status"]: r["len"]
        for r in pur_raw.group_by("foreign_matter_status").len().to_dicts()
    }

    market_summary = (
        pur_clean.with_columns(
            pl.col("market_std").fill_null("MISSING / UNSPECIFIED").alias("market")
        )
        .group_by("market")
        .agg(
            pl.len().alias("clean_txn_count"),
            pl.col("qty_qtl").sum().round(2).alias("total_qty_qtl"),
            pl.col("base_purchase_cost_inr").sum().round(2).alias("total_base_purchase_inr"),
            (pl.col("base_purchase_cost_inr").sum() / pl.col("qty_qtl").sum())
            .round(2)
            .alias("weighted_base_cost_per_qtl"),
            pl.col("agent_commission_inr").sum().round(2).alias("total_agent_commission_inr"),
            pl.col("landed_cost_incl_commission_inr").sum().round(2).alias("total_landed_cost_incl_commission_inr"),
            (pl.col("landed_cost_incl_commission_inr").sum() / pl.col("qty_qtl").sum())
            .round(2)
            .alias("weighted_landed_cost_incl_commission_per_qtl"),
            pl.col("moisture_pct").mean().round(2).alias("avg_moisture_pct"),
            pl.col("foreign_matter_pct").mean().round(2).alias("avg_fm_pct"),
            (pl.col("is_tier1_grade").mean() * 100.0).round(2).alias("tier1_grade_share_pct"),
        )
        .sort("total_qty_qtl", descending=True)
        .to_dicts()
    )

    grade_tier_summary = (
        pur_clean.group_by("grade_tier")
        .agg(
            pl.len().alias("clean_txn_count"),
            pl.col("qty_qtl").sum().round(2).alias("total_qty_qtl"),
            (pl.col("base_purchase_cost_inr").sum() / pl.col("qty_qtl").sum())
            .round(2)
            .alias("weighted_base_cost_per_qtl"),
            pl.col("agent_commission_inr").sum().round(2).alias("total_agent_commission_inr"),
            (pl.col("landed_cost_incl_commission_inr").sum() / pl.col("qty_qtl").sum())
            .round(2)
            .alias("weighted_landed_cost_incl_commission_per_qtl"),
            pl.col("moisture_pct").mean().round(2).alias("avg_moisture_pct"),
            pl.col("foreign_matter_pct").mean().round(2).alias("avg_fm_pct"),
        )
        .sort("weighted_base_cost_per_qtl", descending=True)
        .to_dicts()
    )

    variety_summary = (
        pur_clean.group_by("variety_group")
        .agg(
            pl.len().alias("clean_txn_count"),
            pl.col("qty_qtl").sum().round(2).alias("total_qty_qtl"),
            (pl.col("base_purchase_cost_inr").sum() / pl.col("qty_qtl").sum())
            .round(2)
            .alias("weighted_base_cost_per_qtl"),
            pl.col("agent_commission_inr").sum().round(2).alias("total_agent_commission_inr"),
            (pl.col("landed_cost_incl_commission_inr").sum() / pl.col("qty_qtl").sum())
            .round(2)
            .alias("weighted_landed_cost_incl_commission_per_qtl"),
            pl.col("moisture_pct").mean().round(2).alias("avg_moisture_pct"),
            pl.col("foreign_matter_pct").mean().round(2).alias("avg_fm_pct"),
        )
        .sort("total_qty_qtl", descending=True)
        .to_dicts()
    )

    monthly_summary = (
        pur_clean.group_by("reporting_month")
        .agg(
            pl.len().alias("clean_txn_count"),
            pl.col("qty_qtl").sum().round(2).alias("total_qty_qtl"),
            pl.col("base_purchase_cost_inr").sum().round(2).alias("total_base_purchase_inr"),
            (pl.col("base_purchase_cost_inr").sum() / pl.col("qty_qtl").sum())
            .round(2)
            .alias("weighted_base_cost_per_qtl"),
            pl.col("agent_commission_inr").sum().round(2).alias("total_agent_commission_inr"),
            pl.col("landed_cost_incl_commission_inr").sum().round(2).alias("total_landed_cost_incl_commission_inr"),
            (pl.col("landed_cost_incl_commission_inr").sum() / pl.col("qty_qtl").sum())
            .round(2)
            .alias("weighted_landed_cost_incl_commission_per_qtl"),
            pl.col("moisture_pct").mean().round(2).alias("avg_moisture_pct"),
            pl.col("foreign_matter_pct").mean().round(2).alias("avg_fm_pct"),
        )
        .sort("reporting_month")
        .to_dicts()
    )

    dup_txn_groups = (
        cleaned_df.filter(pl.col("txn_no_group_size") > 1)["TXN_NO"].n_unique()
    )
    conflict_txn_groups = (
        cleaned_df.filter(pl.col("has_unresolved_txn_conflict"))["TXN_NO"].n_unique()
    )
    conflicting_name_groups = (
        cleaned_df.filter(pl.col("has_conflicting_party_name_for_txn"))["TXN_NO"].n_unique()
    )

    m_nonnull = pur_clean.filter(pl.col("moisture_pct").is_not_null())
    fm_nonnull = pur_clean.filter(pl.col("foreign_matter_pct").is_not_null())
    qty_wtd_moist = (
        float((m_nonnull["moisture_pct"] * m_nonnull["qty_qtl"]).sum() / m_nonnull["qty_qtl"].sum())
        if len(m_nonnull) > 0
        else None
    )
    qty_wtd_fm = (
        float((fm_nonnull["foreign_matter_pct"] * fm_nonnull["qty_qtl"]).sum() / fm_nonnull["qty_qtl"].sum())
        if len(fm_nonnull) > 0
        else None
    )
    tier1_qty_share = (
        float(pur_clean.filter(pl.col("is_tier1_grade"))["qty_qtl"].sum() / clean_qty * 100.0)
        if clean_qty > 0
        else None
    )
    warning_band_counts = {
        r["recon_warning_band"]: r["len"]
        for r in cleaned_df.group_by("recon_warning_band").len().to_dicts()
    }

    profile: dict[str, Any] = {
        "release": "HarvestIQ Release 1 (Agent Landed Cost & Quality Ranking Foundation)",
        "governance": {
            "agent_commission_included_in_landed_cost": INCLUDE_AGENT_COMMISSION_IN_LANDED_COST,
            "agent_commission_rate_per_qtl_inr": AGENT_COMMISSION_RATE_PER_QTL_INR,
            "agent_commission_cost_type": AGENT_COMMISSION_COST_TYPE,
            "agent_commission_decision_ref": DECISION_REF_AGENT_COMMISSION,
            "page9_market_arrivals_enabled": PAGE9_MARKET_ARRIVALS_ENABLED,
            "agent_identifier_present_in_source": False,
            "variable_ancillary_cost_columns_present_in_source": False,
            "composite_quality_weights_approved": False,
            "recon_tolerance_ratio_unchanged": 0.01,
            "recon_borderline_warning_band_ratio": 0.0015,
            "bag_60kg_factor_status": "empirically_inferred_pending_client_confirmation",
            "grade_tier_status": "provisional_statistical_split_not_client_approved",
        },
        "row_counts": {
            "total_raw_rows": len(cleaned_df),
            "total_cleaned_rows_preserved": len(cleaned_df),
            "rows_dropped": 0,
            "purchase_rows_raw": len(pur_raw),
            "sale_rows_raw": len(sale_raw),
            "clean_purchase_analytics_rows": len(pur_clean),
            "clean_purchase_distinct_txn_no": int(pur_clean["TXN_NO"].n_unique()),
            "discrepancy_rows_all": len(disc_all),
            "discrepancy_rows_purchase": len(disc_pur),
            "discrepancy_rows_sale": len(disc_sale),
            "borderline_recon_warning_rows": int(cleaned_df["has_borderline_recon_warning"].sum()),
            "exact_duplicate_extra_rows": int(cleaned_df["is_exact_duplicate_extra"].sum()),
            "duplicate_txn_no_groups": int(dup_txn_groups),
            "duplicate_txn_no_extra_rows": int(cleaned_df["is_txn_no_duplicate_extra"].sum()),
            "unresolved_conflict_txn_groups": int(conflict_txn_groups),
            "unresolved_conflict_rows_total": int(cleaned_df["has_unresolved_txn_conflict"].sum()),
            "conflicting_party_name_txn_groups": int(conflicting_name_groups),
            "negative_pay_lag_rows": int(cleaned_df["has_negative_pay_lag"].sum()),
            "audit_flagged_rows_total": int(cleaned_df["has_any_audit_flag"].sum()),
        },
        "clean_purchase_kpis": {
            "total_qty_qtl": round(clean_qty, 2),
            "total_base_purchase_inr": round(clean_spend, 2),
            "weighted_base_cost_per_qtl": w_avg_cost,
            "agent_commission_rate_per_qtl_inr": AGENT_COMMISSION_RATE_PER_QTL_INR,
            "total_agent_commission_inr": round(clean_commission, 2),
            "total_landed_cost_incl_commission_inr": round(clean_landed_incl_comm, 2),
            "weighted_landed_cost_incl_commission_per_qtl": w_avg_landed_incl_comm,
            "min_base_cost_per_qtl": round(float(pur_clean["base_invoice_cost_per_qtl"].min()), 2),
            "max_base_cost_per_qtl": round(float(pur_clean["base_invoice_cost_per_qtl"].max()), 2),
            "avg_moisture_pct_row_unweighted": round(float(pur_clean["moisture_pct"].mean()), 2),
            "avg_moisture_pct_qty_weighted": round(qty_wtd_moist, 2) if qty_wtd_moist is not None else None,
            "avg_fm_pct_row_unweighted": round(float(pur_clean["foreign_matter_pct"].mean()), 2),
            "avg_fm_pct_qty_weighted": round(qty_wtd_fm, 2) if qty_wtd_fm is not None else None,
            "tier1_grade_share_pct_provisional_row_based": round(float(pur_clean["is_tier1_grade"].mean() * 100.0), 2),
            "tier1_grade_share_pct_provisional_qty_based": round(tier1_qty_share, 2) if tier1_qty_share is not None else None,
            "note": (
                "Per DEC-002 (Ritika written clarification, 31 Dec 2026; supersedes DEC-001), "
                "variable agent commission at Rs 15/Qtl is included as its own separate line on "
                "eligible clean purchases alongside base purchase invoice cost. Other variable "
                "ancillary costs (freight, hamali, unloading, mandi fee, etc.) are absent from "
                "the authorised dataset and remain NULL (never assumed zero). Entire unresolved "
                "TXN_NO conflict groups are excluded from clean analytics."
            ),
        },
        "recon_warning_band_counts": warning_band_counts,
        "entity_counts_pii_free": {
            "distinct_purchase_party_names": int(pur_raw["party_name_clean"].n_unique()),
            "distinct_purchase_party_codes_non_empty": int(
                pur_raw.filter(pl.col("party_code_clean").is_not_null())["party_code_clean"].n_unique()
            ),
            "distinct_purchase_villages_non_empty": int(
                pur_raw.filter(pl.col("village_std").is_not_null())["village_std"].n_unique()
            ),
            "distinct_purchase_markets_non_empty": int(
                pur_raw.filter(pl.col("market_std").is_not_null())["market_std"].n_unique()
            ),
            "distinct_agents_identified": 0,
        },
        "reconciliation_breakdown_all": recon_breakdown,
        "reconciliation_breakdown_purchase": purchase_recon_breakdown,
        "quality_status_purchase": {
            "moisture_status_counts": moist_status,
            "foreign_matter_status_counts": fm_status,
        },
        "market_summary_clean": market_summary,
        "grade_tier_summary_clean": grade_tier_summary,
        "variety_summary_clean": variety_summary,
        "monthly_summary_clean": monthly_summary,
    }

    profile_path.parent.mkdir(parents=True, exist_ok=True)
    profile_path.write_text(json.dumps(profile, indent=2), encoding="utf-8")
    return profile
