"""Configuration constants for the HarvestIQ Stage 1 ingestion pipeline."""

from __future__ import annotations

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SOURCE_ZIP_PATH = PROJECT_ROOT / "MSP_soybean_purchases_Dec25_Nov26.zip"

DATA_DIR = PROJECT_ROOT / "data"
RAW_MONTHLY_DIR = DATA_DIR / "raw" / "monthly"
STAGING_DIR = DATA_DIR / "staging"
COMBINED_RAW_PARQUET = STAGING_DIR / "raw_soybean_combined.parquet"

REPORTS_DIR = PROJECT_ROOT / "reports"
STAGE1_PROFILE_JSON = REPORTS_DIR / "stage1_profile.json"
STAGE1_REPORT_MD = REPORTS_DIR / "stage1_ingestion_report.md"

EXPECTED_MONTHS: tuple[str, ...] = (
    "2025-12",
    "2026-01",
    "2026-02",
    "2026-03",
    "2026-04",
    "2026-05",
    "2026-06",
    "2026-07",
    "2026-08",
    "2026-09",
    "2026-10",
    "2026-11",
)

EXPECTED_SOURCE_FILES: tuple[str, ...] = tuple(
    f"MSP_soybean_{m.replace('-', '_')}.csv" for m in EXPECTED_MONTHS
)

EXPECTED_RAW_COLUMNS: tuple[str, ...] = (
    "TXN_NO",
    "TXN_DATE",
    "TYPE",
    "PARTY_CODE",
    "PARTY_NAME",
    "MOBILE",
    "VILLAGE",
    "VARIETY",
    "GRADE",
    "QTY",
    "UNIT",
    "RATE",
    "AMOUNT",
    "MARKET",
    "PAY_DATE",
    "REMARKS",
    "MOISTURE",
    "FOREIGN_MATTER",
)

TRACEABILITY_COLUMNS: tuple[str, ...] = (
    "source_file",
    "reporting_month",
    "source_row_number",
)

DATE_COLUMNS: tuple[str, ...] = ("TXN_DATE", "PAY_DATE")
NUMERIC_COLUMNS: tuple[str, ...] = (
    "QTY",
    "RATE",
    "AMOUNT",
    "MOISTURE",
    "FOREIGN_MATTER",
)
CATEGORY_COLUMNS: tuple[str, ...] = ("TYPE", "VARIETY", "GRADE", "UNIT", "MARKET")
SENSITIVE_COLUMNS: tuple[str, ...] = (
    "TXN_NO",
    "PARTY_CODE",
    "PARTY_NAME",
    "MOBILE",
    "VILLAGE",
    "REMARKS",
)
