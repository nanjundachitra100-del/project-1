"""Automated verification tests for HarvestIQ Stage 1 ingestion."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
import unittest
import zipfile
from pathlib import Path

import polars as pl

from harvestiq.config import (
    COMBINED_RAW_PARQUET,
    EXPECTED_MONTHS,
    EXPECTED_RAW_COLUMNS,
    EXPECTED_SOURCE_FILES,
    RAW_MONTHLY_DIR,
    SOURCE_ZIP_PATH,
    STAGE1_PROFILE_JSON,
    STAGE1_REPORT_MD,
    TRACEABILITY_COLUMNS,
)
from harvestiq.ingest import build_raw_schema, reporting_month_from_filename


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class TestStage1Ingestion(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.combined_df = pl.read_parquet(COMBINED_RAW_PARQUET)
        cls.profile = json.loads(STAGE1_PROFILE_JSON.read_text(encoding="utf-8"))
        cls.report_text = STAGE1_REPORT_MD.read_text(encoding="utf-8")

    def test_source_zip_exists_and_intact(self) -> None:
        self.assertTrue(SOURCE_ZIP_PATH.exists(), "Source ZIP file is missing")
        with zipfile.ZipFile(SOURCE_ZIP_PATH, "r") as zf:
            self.assertIsNone(zf.testzip(), "Source ZIP failed integrity check")
            names = sorted(m.filename for m in zf.infolist() if not m.is_dir())
            self.assertEqual(names, list(EXPECTED_SOURCE_FILES))

    def test_extracted_files_match_zip_checksums_unmodified(self) -> None:
        with zipfile.ZipFile(SOURCE_ZIP_PATH, "r") as zf:
            for filename in EXPECTED_SOURCE_FILES:
                extracted = RAW_MONTHLY_DIR / filename
                self.assertTrue(extracted.exists(), f"Missing extracted file: {filename}")
                zip_sha = _sha256_bytes(zf.read(filename))
                disk_sha = _sha256_bytes(extracted.read_bytes())
                self.assertEqual(
                    disk_sha,
                    zip_sha,
                    f"Extracted file checksum differs from ZIP for {filename}",
                )

    def test_all_12_files_loaded_with_traceability_columns(self) -> None:
        expected_cols = list(EXPECTED_RAW_COLUMNS) + list(TRACEABILITY_COLUMNS)
        self.assertEqual(self.combined_df.columns, expected_cols)

        loaded_files = sorted(self.combined_df["source_file"].unique().to_list())
        self.assertEqual(loaded_files, list(EXPECTED_SOURCE_FILES))
        self.assertEqual(len(loaded_files), 12)

        loaded_months = sorted(self.combined_df["reporting_month"].unique().to_list())
        self.assertEqual(loaded_months, list(EXPECTED_MONTHS))
        self.assertEqual(len(loaded_months), 12)

        self.assertEqual(self.combined_df["source_file"].null_count(), 0)
        self.assertEqual(self.combined_df["reporting_month"].null_count(), 0)
        self.assertEqual(self.combined_df["source_row_number"].null_count(), 0)

    def test_consistent_headers_across_all_12_source_csvs(self) -> None:
        for filename in EXPECTED_SOURCE_FILES:
            raw_text = (RAW_MONTHLY_DIR / filename).read_text(encoding="utf-8")
            rows = list(csv.reader(io.StringIO(raw_text, newline="")))
            self.assertEqual(
                tuple(rows[0]),
                EXPECTED_RAW_COLUMNS,
                f"Header mismatch in {filename}",
            )

    def test_monthly_and_combined_row_counts_reconcile(self) -> None:
        monthly_sum = 0
        for filename in EXPECTED_SOURCE_FILES:
            raw_text = (RAW_MONTHLY_DIR / filename).read_text(encoding="utf-8")
            csv_rows = list(csv.reader(io.StringIO(raw_text, newline="")))[1:]
            expected_count = len(csv_rows)
            monthly_sum += expected_count

            file_df = self.combined_df.filter(pl.col("source_file") == filename)
            self.assertEqual(
                len(file_df),
                expected_count,
                f"Row count mismatch for {filename}: combined={len(file_df)} source={expected_count}",
            )
            self.assertEqual(
                file_df["reporting_month"].unique().to_list(),
                [reporting_month_from_filename(filename)],
            )

        self.assertEqual(len(self.combined_df), monthly_sum)
        self.assertEqual(self.profile["totals"]["combined_row_count"], monthly_sum)
        self.assertEqual(self.profile["totals"]["sum_csv_reader_rows"], monthly_sum)
        self.assertEqual(self.profile["totals"]["sum_polars_rows"], monthly_sum)
        self.assertTrue(self.profile["totals"]["all_reconciled"])

    def test_no_source_records_discarded_or_altered(self) -> None:
        """Exact cell-by-cell comparison of every row across all 12 source CSVs."""
        raw_cols = list(EXPECTED_RAW_COLUMNS)
        for filename in EXPECTED_SOURCE_FILES:
            raw_text = (RAW_MONTHLY_DIR / filename).read_text(encoding="utf-8")
            source_rows = list(csv.reader(io.StringIO(raw_text, newline="")))[1:]

            combined_slice = (
                self.combined_df.filter(pl.col("source_file") == filename)
                .sort("source_row_number")
            )
            expected_row_nums = list(range(1, len(source_rows) + 1))
            self.assertEqual(
                combined_slice["source_row_number"].to_list(),
                expected_row_nums,
                f"source_row_number sequence broken for {filename}",
            )

            combined_rows = [
                list(row) for row in combined_slice.select(raw_cols).iter_rows()
            ]
            self.assertEqual(
                combined_rows,
                source_rows,
                f"Record content mismatch between combined dataset and {filename}",
            )

    def test_pandera_schema_validates_combined_dataset(self) -> None:
        schema = build_raw_schema()
        validated = schema.validate(self.combined_df)
        self.assertEqual(len(validated), len(self.combined_df))

    def test_reports_contain_no_sensitive_identifiers(self) -> None:
        combined_text = self.report_text + "\n" + json.dumps(self.profile)

        mobiles = {
            v for v in self.combined_df["MOBILE"].unique().to_list() if v and len(v) >= 8
        }
        txn_nos = {
            v for v in self.combined_df["TXN_NO"].unique().to_list() if v and len(v) >= 4
        }
        party_names = {
            v for v in self.combined_df["PARTY_NAME"].unique().to_list() if v and len(v) >= 4
        }

        for mobile in mobiles:
            self.assertNotIn(mobile, combined_text, "MOBILE value leaked into report")
        for txn_no in txn_nos:
            self.assertNotRegex(
                combined_text,
                rf"\b{re.escape(txn_no)}\b",
                "TXN_NO value leaked into report",
            )
        for name in party_names:
            self.assertNotIn(name, combined_text, "PARTY_NAME value leaked into report")


if __name__ == "__main__":
    unittest.main()
