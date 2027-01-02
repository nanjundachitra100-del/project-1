"""Cleaning, standardisation, unit normalisation, and reconciliation for HarvestIQ.

Reads the lossless Stage 1 Parquet file without altering raw source columns or
dropping any records. Flags duplicates, financial/quantity discrepancies, unit
factor assumptions, missing quality measurements, and missing agent/variable-cost
fields explicitly so nothing is fabricated or silently discarded.
"""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pandera.polars as pa
import polars as pl

from harvestiq.config import (
    COMBINED_RAW_PARQUET,
    EXPECTED_RAW_COLUMNS,
    TRACEABILITY_COLUMNS,
)
from harvestiq.release1_config import (
    AGENT_COMMISSION_COST_TYPE,
    AGENT_COMMISSION_RATE_PER_QTL_INR,
    AUDIT_FLAGGED_ROWS_PARQUET,
    CLEANED_TRANSACTIONS_PARQUET,
    DATE_FORMATS,
    FINANCIAL_DISCREPANCIES_PARQUET,
    GRADE_TIER_MAP,
    INCLUDE_AGENT_COMMISSION_IN_LANDED_COST,
    MARKET_STD_MAP,
    PURCHASE_TYPES,
    RATE_PER_KG_THRESHOLD,
    RECON_BORDERLINE_WARN_RATIO,
    RECON_TOLERANCE_RATIO,
    SALE_TYPES,
    UNIT_TO_KG_FACTORS,
    VARIETY_GROUP_MAP,
)


def parse_mixed_date(raw_val: str | None) -> date | None:
    """Parse one of the 4 verified date formats observed in Stage 1; else None."""
    if raw_val is None or raw_val.strip() == "":
        return None
    text = raw_val.strip()
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def _classify_quality_value(raw_val: str | None, qualitative_token: str) -> tuple[float | None, str]:
    """Parse numeric quality reading without imputing qualitative or missing values."""
    if raw_val is None or raw_val.strip() == "":
        return None, "missing"
    text = raw_val.strip()
    if text.lower() == qualitative_token:
        return None, f"qualitative_{qualitative_token}"
    if text.endswith("%"):
        try:
            return float(text[:-1].strip()), "numeric_pct_suffix"
        except ValueError:
            return None, "unparseable"
    try:
        return float(text), "numeric"
    except ValueError:
        return None, "unparseable"


def clean_and_reconcile(raw_df: pl.DataFrame) -> pl.DataFrame:
    """Produce the cleaned, reconciled dataset preserving 100% of input rows."""
    txn_dates = [parse_mixed_date(v) for v in raw_df["TXN_DATE"].to_list()]
    pay_dates = [parse_mixed_date(v) for v in raw_df["PAY_DATE"].to_list()]

    moist_parsed = [
        _classify_quality_value(v, "wet") for v in raw_df["MOISTURE"].to_list()
    ]
    fm_parsed = [
        _classify_quality_value(v, "high") for v in raw_df["FOREIGN_MATTER"].to_list()
    ]

    df = raw_df.with_columns(
        pl.Series("txn_date", txn_dates, dtype=pl.Date),
        pl.Series("pay_date", pay_dates, dtype=pl.Date),
        pl.Series("moisture_pct", [x[0] for x in moist_parsed], dtype=pl.Float64),
        pl.Series("moisture_status", [x[1] for x in moist_parsed], dtype=pl.String),
        pl.Series("foreign_matter_pct", [x[0] for x in fm_parsed], dtype=pl.Float64),
        pl.Series("foreign_matter_status", [x[1] for x in fm_parsed], dtype=pl.String),
    )

    df = df.with_columns(
        (pl.col("pay_date") - pl.col("txn_date")).dt.total_days().cast(pl.Int64).alias("pay_lag_days"),
        pl.when(pl.col("TYPE").is_in(list(PURCHASE_TYPES)))
        .then(pl.lit("Purchase"))
        .when(pl.col("TYPE").is_in(list(SALE_TYPES)))
        .then(pl.lit("Sale"))
        .otherwise(pl.lit("Other"))
        .alias("txn_category"),
        pl.when(pl.col("TYPE").is_in(list(SALE_TYPES)))
        .then(pl.col("TYPE"))
        .otherwise(pl.lit(None, dtype=pl.String))
        .alias("sale_subtype"),
        pl.col("VARIETY")
        .replace_strict(VARIETY_GROUP_MAP, default="Unmapped")
        .alias("variety_group"),
        pl.col("GRADE")
        .replace_strict(GRADE_TIER_MAP, default="Unmapped")
        .alias("grade_tier"),
        pl.when(pl.col("MARKET").str.strip_chars() == "")
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(
            pl.col("MARKET")
            .str.strip_chars()
            .replace_strict(MARKET_STD_MAP, default="Unmapped")
        )
        .alias("market_std"),
        pl.when(pl.col("VILLAGE").str.strip_chars() == "")
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("VILLAGE").str.strip_chars())
        .alias("village_std"),
        pl.when(pl.col("PARTY_CODE").str.strip_chars() == "")
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("PARTY_CODE").str.strip_chars())
        .alias("party_code_clean"),
        pl.when(pl.col("PARTY_CODE").str.strip_chars() == "")
        .then(pl.lit("MISSING"))
        .otherwise(pl.col("PARTY_CODE").str.slice(0, 1))
        .alias("party_code_prefix"),
        pl.col("PARTY_NAME").str.strip_chars().alias("party_name_clean"),
        pl.when(pl.col("REMARKS").str.strip_chars() == "")
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("REMARKS").str.strip_chars())
        .alias("remarks_clean"),
        pl.col("QTY").cast(pl.Float64, strict=False).alias("qty_num"),
        pl.col("RATE").cast(pl.Float64, strict=False).alias("rate_num"),
        pl.col("AMOUNT").cast(pl.Float64, strict=False).alias("amount_num"),
    )

    df = df.with_columns(
        (pl.col("pay_lag_days").is_not_null() & (pl.col("pay_lag_days") < 0)).alias(
            "has_negative_pay_lag"
        ),
        (
            (pl.col("moisture_status") == "qualitative_wet")
            | (pl.col("foreign_matter_status") == "qualitative_high")
        ).alias("has_quality_issue_flag"),
        (pl.col("grade_tier") == "Tier 1 (A / FAQ / Good)").alias("is_tier1_grade"),
        pl.col("UNIT")
        .replace_strict(UNIT_TO_KG_FACTORS, default=None)
        .cast(pl.Float64)
        .alias("unit_to_kg_factor"),
        pl.when(pl.col("UNIT") == "Bag")
        .then(pl.lit("empirically_inferred_60kg_pending_client_confirmation"))
        .when(pl.col("UNIT").is_in(["Qtl", "Kg"]))
        .then(pl.lit("standard_metric"))
        .otherwise(pl.lit("unknown_unit"))
        .alias("unit_factor_status"),
        pl.when(pl.col("rate_num").is_null())
        .then(pl.lit("unparseable"))
        .when(pl.col("rate_num") < RATE_PER_KG_THRESHOLD)
        .then(pl.lit("per_kg_inferred"))
        .otherwise(pl.lit("per_qtl_inferred"))
        .alias("rate_basis"),
    )

    df = df.with_columns(
        ((pl.col("qty_num") * pl.col("unit_to_kg_factor")) / 100.0).alias("qty_qtl"),
        pl.when(pl.col("rate_basis") == "per_kg_inferred")
        .then(pl.col("rate_num") * 100.0)
        .when(pl.col("rate_basis") == "per_qtl_inferred")
        .then(pl.col("rate_num"))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("rate_per_qtl"),
    )

    df = df.with_columns(
        (pl.col("qty_qtl") * pl.col("rate_per_qtl")).alias("expected_amount_inr"),
    )

    df = df.with_columns(
        (pl.col("amount_num") - pl.col("expected_amount_inr")).alias("amount_diff_inr"),
        pl.when(pl.col("expected_amount_inr") > 0)
        .then(pl.col("amount_num") / pl.col("expected_amount_inr"))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("amount_ratio"),
    )

    low_ok = 1.0 - RECON_TOLERANCE_RATIO
    high_ok = 1.0 + RECON_TOLERANCE_RATIO
    warn_low = 1.0 - RECON_BORDERLINE_WARN_RATIO
    warn_high = 1.0 + RECON_BORDERLINE_WARN_RATIO

    df = df.with_columns(
        pl.when(
            pl.col("qty_num").is_null()
            | pl.col("rate_num").is_null()
            | pl.col("amount_num").is_null()
            | pl.col("unit_to_kg_factor").is_null()
        )
        .then(pl.lit("missing_or_unparseable_numeric"))
        .when(pl.col("amount_ratio").is_between(low_ok, high_ok))
        .then(pl.lit("reconciled"))
        .when(pl.col("qty_num") == 1.0)
        .then(pl.lit("qty_anomaly_unit_one"))
        .when(pl.col("amount_ratio").is_between(0.095, 0.105))
        .then(pl.lit("amount_0.1x_error"))
        .when(pl.col("amount_ratio").is_between(9.5, 10.5))
        .then(pl.lit("amount_10x_error"))
        .when(pl.col("amount_ratio").is_between(0.89, 0.91))
        .then(pl.lit("amount_minus_10pct_variance"))
        .when(pl.col("amount_ratio").is_between(1.09, 1.11))
        .then(pl.lit("amount_plus_10pct_variance"))
        .otherwise(pl.lit("other_discrepancy"))
        .alias("recon_status"),
    )

    df = df.with_columns(
        (pl.col("recon_status") == "reconciled").alias("is_reconciled"),
        pl.when(pl.col("recon_status") != "reconciled")
        .then(pl.lit("outside_1pct_discrepancy"))
        .when(pl.col("amount_ratio").is_between(warn_low, warn_high))
        .then(pl.lit("normal_within_0.15pct"))
        .otherwise(pl.lit("borderline_within_1pct"))
        .alias("recon_warning_band"),
        (
            (pl.col("recon_status") == "reconciled")
            & (~pl.col("amount_ratio").is_between(warn_low, warn_high))
        ).alias("has_borderline_recon_warning"),
        pl.when(pl.col("qty_qtl") > 0)
        .then(pl.col("amount_num") / pl.col("qty_qtl"))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("raw_implied_cost_per_qtl"),
        # Landed cost structure honoring approved business decisions:
        # 1) No fabricated agent assignments (pending client mapping)
        # 2) DEC-002 (31 Dec 2026, supersedes DEC-001): Agent commission is a variable cost
        #    at Rs 15/Qtl -> included as its own separate line on eligible purchases only
        # 3) Missing variable ancillary costs kept NULL (never silently set to 0)
        pl.lit(None, dtype=pl.String).alias("agent_id"),
        pl.lit("unassigned_no_agent_source_data").alias("agent_mapping_status"),
        pl.lit(INCLUDE_AGENT_COMMISSION_IN_LANDED_COST, dtype=pl.Boolean).alias(
            "commission_included_flag"
        ),
        pl.lit(AGENT_COMMISSION_COST_TYPE, dtype=pl.String).alias(
            "commission_cost_type"
        ),
        pl.lit(None, dtype=pl.Float64).alias("variable_ancillary_cost_inr"),
        pl.when(pl.col("txn_category") == "Purchase")
        .then(pl.col("amount_num"))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("base_purchase_cost_inr"),
        pl.when(
            (pl.col("txn_category") == "Purchase")
            & (pl.col("recon_status") == "reconciled")
            & (pl.col("qty_qtl") > 0)
        )
        .then(pl.col("amount_num") / pl.col("qty_qtl"))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("base_invoice_cost_per_qtl"),
    )

    # Row-order-independent duplicate and conflict detection WITHOUT deleting any rows.
    # Content-based canonical ordering ensures valid reconciled rows are always preferred
    # over corrupt QTY=1 duplicate records regardless of CSV row order.
    raw_cols = list(EXPECTED_RAW_COLUMNS)
    df = df.with_columns(
        pl.when(pl.col("is_reconciled")).then(pl.lit(0)).otherwise(pl.lit(1)).alias("_prio_recon"),
        pl.when(pl.col("qty_num") != 1.0).then(pl.lit(0)).otherwise(pl.lit(1)).alias("_prio_qty"),
        pl.col("source_file").alias("_tie_file"),
        pl.col("source_row_number").alias("_tie_row"),
    ).sort(
        [
            "TXN_NO",
            "_prio_recon",
            "_prio_qty",
            "party_name_clean",
            "party_code_clean",
            "qty_num",
            "rate_num",
            "amount_num",
            "txn_date",
            "pay_date",
            "_tie_file",
            "_tie_row",
        ],
        nulls_last=True,
    )

    # Exact-row duplicate count (all 18 raw source columns match byte-for-byte)
    df = df.with_columns(
        pl.int_range(1, pl.len() + 1, dtype=pl.Int64).over(raw_cols).alias("_exact_occ"),
        pl.len().over(raw_cols).cast(pl.Int64).alias("exact_dup_group_size"),
        pl.len().over("TXN_NO").cast(pl.Int64).alias("txn_no_group_size"),
        pl.col("party_name_clean")
        .n_unique()
        .over("TXN_NO")
        .cast(pl.Int64)
        .alias("_txn_name_nunique"),
    )

    # Mark exact duplicate extras first so non-extra exact copies rank ahead when
    # selecting the single canonical TXN_NO row.
    df = df.with_columns(
        (pl.col("_exact_occ") > 1).alias("is_exact_duplicate_extra"),
    ).sort(
        [
            "TXN_NO",
            "_prio_recon",
            "_prio_qty",
            "is_exact_duplicate_extra",
            "party_name_clean",
            "party_code_clean",
            "qty_num",
            "rate_num",
            "amount_num",
            "txn_date",
            "pay_date",
            "_tie_file",
            "_tie_row",
        ],
        nulls_last=True,
    )

    df = df.with_columns(
        pl.int_range(1, pl.len() + 1, dtype=pl.Int64).over("TXN_NO").alias("_txn_occ"),
        # Conflict = rows sharing a TXN_NO whose raw 18-column contents differ
        (pl.col("exact_dup_group_size") < pl.col("txn_no_group_size")).alias(
            "has_unresolved_txn_conflict"
        ),
        (pl.col("_txn_name_nunique") > 1).alias("has_conflicting_party_name_for_txn"),
    ).with_columns(
        (pl.col("_txn_occ") > 1).alias("is_txn_no_duplicate_extra"),
        (pl.col("_txn_occ") == 1).alias("is_preferred_txn_record"),
        (
            pl.col("has_unresolved_txn_conflict")
            | (pl.col("exact_dup_group_size") < pl.col("txn_no_group_size"))
        ).alias("_conflict_check"),
    ).drop(
        [
            "_exact_occ",
            "_txn_occ",
            "_txn_name_nunique",
            "_prio_recon",
            "_prio_qty",
            "_tie_file",
            "_tie_row",
            "_conflict_check",
        ]
    )

    # Restore stable source traceability order for output readability
    df = df.sort(["source_file", "source_row_number"])

    # Clean analytics eligibility strictly enforces:
    # - Purchase category
    # - Reconciled within unchanged +/- 1% threshold
    # - Unique TXN_NO (not exact duplicate extra, not TXN_NO duplicate extra)
    # - Entire unresolved conflict groups excluded rather than arbitrarily picking a row
    df = df.with_columns(
        (
            (pl.col("txn_category") == "Purchase")
            & pl.col("is_reconciled")
            & (~pl.col("is_exact_duplicate_extra"))
            & (~pl.col("is_txn_no_duplicate_extra"))
            & (~pl.col("has_unresolved_txn_conflict"))
        ).alias("is_eligible_for_clean_analytics"),
        (
            (~pl.col("is_reconciled"))
            | pl.col("has_borderline_recon_warning")
            | pl.col("is_exact_duplicate_extra")
            | pl.col("is_txn_no_duplicate_extra")
            | pl.col("has_unresolved_txn_conflict")
            | pl.col("has_negative_pay_lag")
        ).alias("has_any_audit_flag"),
    )

    # Compute variable agent commission (DEC-002: Rs 15/Qtl) strictly on eligible clean
    # purchase rows as its own separate line, distinct from missing variable ancillary costs.
    df = df.with_columns(
        pl.when(pl.col("is_eligible_for_clean_analytics"))
        .then(pl.lit(AGENT_COMMISSION_RATE_PER_QTL_INR, dtype=pl.Float64))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("agent_commission_rate_per_qtl"),
        pl.when(pl.col("is_eligible_for_clean_analytics"))
        .then((pl.col("qty_qtl") * AGENT_COMMISSION_RATE_PER_QTL_INR).round(2))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("agent_commission_inr"),
    ).with_columns(
        pl.when(pl.col("is_eligible_for_clean_analytics"))
        .then((pl.col("base_purchase_cost_inr") + pl.col("agent_commission_inr")).round(2))
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("landed_cost_incl_commission_inr"),
        pl.when(pl.col("is_eligible_for_clean_analytics") & (pl.col("qty_qtl") > 0))
        .then(
            (
                (pl.col("base_purchase_cost_inr") + pl.col("agent_commission_inr"))
                / pl.col("qty_qtl")
            )
        )
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias("landed_cost_incl_commission_per_qtl"),
    )

    return df


def build_cleaned_schema() -> pa.DataFrameSchema:
    """Pandera-for-Polars validation schema enforcing invariants on cleaned rows."""
    columns: dict[str, pa.Column] = {
        col: pa.Column(pl.String, nullable=True) for col in EXPECTED_RAW_COLUMNS
    }
    columns["source_file"] = pa.Column(pl.String, nullable=False)
    columns["reporting_month"] = pa.Column(pl.String, nullable=False)
    columns["source_row_number"] = pa.Column(pl.Int64, pa.Check.ge(1), nullable=False)
    columns["txn_date"] = pa.Column(pl.Date, nullable=False)
    columns["pay_date"] = pa.Column(pl.Date, nullable=True)
    columns["txn_category"] = pa.Column(
        pl.String, pa.Check.isin(["Purchase", "Sale"]), nullable=False
    )
    columns["qty_qtl"] = pa.Column(pl.Float64, pa.Check.gt(0), nullable=False)
    columns["rate_per_qtl"] = pa.Column(pl.Float64, pa.Check.gt(0), nullable=False)
    columns["amount_num"] = pa.Column(pl.Float64, pa.Check.gt(0), nullable=False)
    columns["is_reconciled"] = pa.Column(pl.Boolean, nullable=False)
    columns["recon_status"] = pa.Column(
        pl.String,
        pa.Check.isin(
            [
                "reconciled",
                "qty_anomaly_unit_one",
                "amount_0.1x_error",
                "amount_10x_error",
                "amount_minus_10pct_variance",
                "amount_plus_10pct_variance",
                "other_discrepancy",
                "missing_or_unparseable_numeric",
            ]
        ),
        nullable=False,
    )
    columns["commission_included_flag"] = pa.Column(
        pl.Boolean,
        pa.Check.equal_to(True),
        nullable=False,
    )
    columns["commission_cost_type"] = pa.Column(
        pl.String,
        pa.Check.equal_to(AGENT_COMMISSION_COST_TYPE),
        nullable=False,
    )
    columns["agent_commission_rate_per_qtl"] = pa.Column(
        pl.Float64,
        pa.Check.equal_to(AGENT_COMMISSION_RATE_PER_QTL_INR),
        nullable=True,
    )
    columns["agent_commission_inr"] = pa.Column(
        pl.Float64,
        pa.Check.gt(0),
        nullable=True,
    )
    columns["landed_cost_incl_commission_inr"] = pa.Column(
        pl.Float64,
        pa.Check.gt(0),
        nullable=True,
    )
    columns["landed_cost_incl_commission_per_qtl"] = pa.Column(
        pl.Float64,
        pa.Check.gt(0),
        nullable=True,
    )
    columns["agent_id"] = pa.Column(pl.String, nullable=True)
    columns["variable_ancillary_cost_inr"] = pa.Column(pl.Float64, nullable=True)
    columns["recon_warning_band"] = pa.Column(
        pl.String,
        pa.Check.isin(
            [
                "normal_within_0.15pct",
                "borderline_within_1pct",
                "outside_1pct_discrepancy",
            ]
        ),
        nullable=False,
    )
    columns["has_borderline_recon_warning"] = pa.Column(pl.Boolean, nullable=False)
    columns["has_unresolved_txn_conflict"] = pa.Column(pl.Boolean, nullable=False)
    columns["base_invoice_cost_per_qtl"] = pa.Column(pl.Float64, nullable=True)
    columns["is_exact_duplicate_extra"] = pa.Column(pl.Boolean, nullable=False)
    columns["is_txn_no_duplicate_extra"] = pa.Column(pl.Boolean, nullable=False)
    columns["is_eligible_for_clean_analytics"] = pa.Column(pl.Boolean, nullable=False)
    return pa.DataFrameSchema(columns=columns, strict=False)


def run_cleaning_pipeline(
    raw_parquet: Path = COMBINED_RAW_PARQUET,
    cleaned_parquet: Path = CLEANED_TRANSACTIONS_PARQUET,
    discrepancies_parquet: Path = FINANCIAL_DISCREPANCIES_PARQUET,
    audit_flagged_parquet: Path = AUDIT_FLAGGED_ROWS_PARQUET,
) -> pl.DataFrame:
    """Execute cleaning, reconciliation, Pandera validation, and Parquet export."""
    if not raw_parquet.exists():
        raise FileNotFoundError(
            f"Stage 1 raw dataset not found: {raw_parquet}. Run Stage 1 ingestion first."
        )

    raw_df = pl.read_parquet(raw_parquet)
    cleaned_df = clean_and_reconcile(raw_df)

    # Zero-row-loss invariant
    if len(cleaned_df) != len(raw_df):
        raise AssertionError(
            f"Row count changed during cleaning: raw={len(raw_df)} cleaned={len(cleaned_df)}"
        )

    # Clean analytics TXN_NO uniqueness invariant
    clean_slice = cleaned_df.filter(pl.col("is_eligible_for_clean_analytics"))
    if clean_slice["TXN_NO"].n_unique() != len(clean_slice):
        raise AssertionError("Duplicate TXN_NO detected inside clean analytics subset")

    # Ensure raw traceability columns remain completely intact
    for col in list(EXPECTED_RAW_COLUMNS) + list(TRACEABILITY_COLUMNS):
        if col not in cleaned_df.columns:
            raise AssertionError(f"Missing preserved column: {col}")

    build_cleaned_schema().validate(cleaned_df)

    cleaned_parquet.parent.mkdir(parents=True, exist_ok=True)
    cleaned_df.write_parquet(cleaned_parquet)

    # financial_discrepancies.parquet matches v_financial_discrepancies 1-to-1 (is_reconciled == False)
    fin_disc_df = cleaned_df.filter(~pl.col("is_reconciled"))
    discrepancies_parquet.parent.mkdir(parents=True, exist_ok=True)
    fin_disc_df.write_parquet(discrepancies_parquet)

    # audit_flagged_rows.parquet holds ALL flagged rows (discrepancies + warnings + dups + conflicts + neg lags)
    audit_df = cleaned_df.filter(pl.col("has_any_audit_flag"))
    audit_flagged_parquet.parent.mkdir(parents=True, exist_ok=True)
    audit_df.write_parquet(audit_flagged_parquet)

    return cleaned_df


if __name__ == "__main__":
    result = run_cleaning_pipeline()
    disc = int((~result["is_reconciled"]).sum())
    print(
        f"Cleaning complete: {len(result)} rows preserved, "
        f"{int(result['is_eligible_for_clean_analytics'].sum())} clean purchase rows, "
        f"{disc} amount/qty discrepancy rows flagged."
    )
