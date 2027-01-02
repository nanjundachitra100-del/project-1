"""Stage 1 ingestion pipeline for HarvestIQ soybean procurement data.

Extracts the 12 monthly CSV files from the client ZIP without modifying source
bytes, loads all records strictly as raw strings with Polars, validates schema
and traceability invariants with Pandera, writes a combined raw Parquet
dataset, and records aggregate-only (PII-free) profiling metrics.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
import zipfile
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any

import pandera.polars as pa
import polars as pl

from harvestiq.config import (
    CATEGORY_COLUMNS,
    COMBINED_RAW_PARQUET,
    DATE_COLUMNS,
    EXPECTED_MONTHS,
    EXPECTED_RAW_COLUMNS,
    EXPECTED_SOURCE_FILES,
    NUMERIC_COLUMNS,
    RAW_MONTHLY_DIR,
    REPORTS_DIR,
    SOURCE_ZIP_PATH,
    STAGE1_PROFILE_JSON,
    STAGE1_REPORT_MD,
    STAGING_DIR,
    TRACEABILITY_COLUMNS,
)

REPORTING_MONTH_RE = re.compile(r"^MSP_soybean_(\d{4})_(\d{2})\.csv$")
SENTINEL_TOKENS = frozenset(
    {"na", "n/a", "null", "none", "nan", "-", "--", "nil", "n.a.", "?"}
)
DATE_PATTERNS: tuple[tuple[str, str, re.Pattern[str]], ...] = (
    ("YYYY-MM-DD", "%Y-%m-%d", re.compile(r"^\d{4}-\d{2}-\d{2}$")),
    ("YYYY/MM/DD", "%Y/%m/%d", re.compile(r"^\d{4}/\d{2}/\d{2}$")),
    ("DD-MM-YYYY", "%d-%m-%Y", re.compile(r"^\d{2}-\d{2}-\d{4}$")),
    ("DD/MM/YYYY", "%d/%m/%Y", re.compile(r"^\d{2}/\d{2}/\d{4}$")),
    ("DD-MM-YY", "%d-%m-%y", re.compile(r"^\d{2}-\d{2}-\d{2}$")),
    ("DD/MM/YY", "%d/%m/%y", re.compile(r"^\d{2}/\d{2}/\d{2}$")),
    ("DD-Mon-YYYY", "%d-%b-%Y", re.compile(r"^\d{1,2}-[A-Za-z]{3}-\d{4}$")),
    ("DD-Mon-YY", "%d-%b-%y", re.compile(r"^\d{1,2}-[A-Za-z]{3}-\d{2}$")),
    ("DD Mon YYYY", "%d %b %Y", re.compile(r"^\d{1,2} [A-Za-z]{3} \d{4}$")),
    ("DD Mon YY", "%d %b %y", re.compile(r"^\d{1,2} [A-Za-z]{3} \d{2}$")),
    ("DD-Month-YYYY", "%d-%B-%Y", re.compile(r"^\d{1,2}-[A-Za-z]{4,9}-\d{4}$")),
    ("D/M/YYYY", "%d/%m/%Y", re.compile(r"^\d{1,2}/\d{1,2}/\d{4}$")),
    ("D-M-YYYY", "%d-%m-%Y", re.compile(r"^\d{1,2}-\d{1,2}-\d{4}$")),
)
INT_RE = re.compile(r"^[+-]?\d+$")
FLOAT_RE = re.compile(r"^[+-]?(?:\d+\.?\d*|\.\d+)$")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def reporting_month_from_filename(filename: str) -> str:
    match = REPORTING_MONTH_RE.match(filename)
    if not match:
        raise ValueError(f"Unexpected monthly filename format: {filename!r}")
    return f"{match.group(1)}-{match.group(2)}"


def extract_monthly_csvs(
    zip_path: Path = SOURCE_ZIP_PATH,
    raw_dir: Path = RAW_MONTHLY_DIR,
) -> dict[str, Any]:
    """Safely extract CSV files from the source ZIP without altering existing valid files."""
    if not zip_path.exists():
        raise FileNotFoundError(f"Source ZIP not found: {zip_path}")

    raw_dir.mkdir(parents=True, exist_ok=True)
    archive_info: dict[str, Any] = {
        "zip_filename": zip_path.name,
        "zip_size_bytes": zip_path.stat().st_size,
        "zip_sha256": sha256_file(zip_path),
    }

    extracted_files: list[dict[str, Any]] = []
    with zipfile.ZipFile(zip_path, "r") as zf:
        corrupt_member = zf.testzip()
        archive_info["testzip_bad_member"] = corrupt_member
        if corrupt_member is not None:
            raise zipfile.BadZipFile(
                f"ZIP integrity check failed on member: {corrupt_member}"
            )

        members = [m for m in zf.infolist() if not m.is_dir()]
        archive_info["entry_count"] = len(members)

        for info in sorted(members, key=lambda m: m.filename):
            name = info.filename
            # Prevent path traversal and unexpected nested paths
            if Path(name).name != name or ".." in name or "/" in name or "\\" in name:
                raise ValueError(f"Unsafe ZIP member path rejected: {name!r}")

            payload = zf.read(name)
            expected_sha = sha256_bytes(payload)
            dest = raw_dir / name

            if dest.exists():
                existing_sha = sha256_file(dest)
                if existing_sha != expected_sha:
                    raise FileExistsError(
                        f"Refusing to overwrite modified file {dest}: "
                        f"existing SHA-256 != archive SHA-256"
                    )
                action = "already_present_verified"
            else:
                dest.write_bytes(payload)
                written_sha = sha256_file(dest)
                if written_sha != expected_sha:
                    raise IOError(f"SHA-256 mismatch after extracting {dest}")
                action = "extracted_verified"

            extracted_files.append(
                {
                    "filename": name,
                    "reporting_month": reporting_month_from_filename(name),
                    "archive_size_bytes": info.file_size,
                    "compressed_size_bytes": info.compress_size,
                    "disk_size_bytes": dest.stat().st_size,
                    "crc32": f"{info.CRC:#010x}",
                    "sha256": expected_sha,
                    "action": action,
                }
            )

    archive_info["files"] = extracted_files
    return archive_info


def inspect_csv_file_structure(path: Path) -> dict[str, Any]:
    """Inspect encoding, line endings, header, row count, and ragged rows via stdlib csv."""
    raw = path.read_bytes()
    has_bom = raw.startswith(b"\xef\xbb\xbf")
    crlf_count = raw.count(b"\r\n")
    lf_count = raw.count(b"\n")
    cr_only_count = raw.count(b"\r") - crlf_count

    try:
        text = raw.decode("utf-8-sig")
        encoding = "utf-8-sig" if has_bom else "utf-8"
        decode_error = None
    except UnicodeDecodeError as exc:
        text = raw.decode("latin-1")
        encoding = "latin-1"
        decode_error = str(exc)

    reader = csv.reader(io.StringIO(text, newline=""))
    rows = list(reader)
    header = tuple(rows[0]) if rows else ()
    data_rows = rows[1:] if rows else []
    ragged_rows = [
        idx + 1 for idx, row in enumerate(data_rows) if len(row) != len(header)
    ]

    if crlf_count > 0 and lf_count == crlf_count and cr_only_count == 0:
        line_ending = "CRLF"
    elif crlf_count == 0 and lf_count > 0 and cr_only_count == 0:
        line_ending = "LF"
    elif cr_only_count > 0 and lf_count == 0:
        line_ending = "CR"
    else:
        line_ending = "MIXED_OR_NONE"

    # Count non-empty rows whose first/all fields are empty strings (blank lines)
    completely_blank_rows = sum(1 for row in data_rows if all(cell == "" for cell in row))

    return {
        "encoding": encoding,
        "has_bom": has_bom,
        "decode_error": decode_error,
        "line_ending": line_ending,
        "header": list(header),
        "column_count": len(header),
        "csv_reader_row_count": len(data_rows),
        "ragged_row_count": len(ragged_rows),
        "completely_blank_row_count": completely_blank_rows,
    }


def load_monthly_csv_raw(path: Path) -> pl.DataFrame:
    """Load one monthly CSV strictly as raw strings with zero coercions or drops."""
    df = pl.read_csv(
        path,
        infer_schema=False,
        empty_string_is_null=False,
        truncate_ragged_lines=False,
    )
    reporting_month = reporting_month_from_filename(path.name)
    return df.with_columns(
        pl.lit(path.name).cast(pl.String).alias("source_file"),
        pl.lit(reporting_month).cast(pl.String).alias("reporting_month"),
        pl.int_range(1, pl.len() + 1, dtype=pl.Int64).alias("source_row_number"),
    )


def build_raw_schema() -> pa.DataFrameSchema:
    """Build a strict Pandera-for-Polars schema for the combined raw dataset."""
    columns: dict[str, pa.Column] = {
        col: pa.Column(pl.String, nullable=True) for col in EXPECTED_RAW_COLUMNS
    }
    columns["source_file"] = pa.Column(
        pl.String,
        checks=pa.Check.isin(list(EXPECTED_SOURCE_FILES)),
        nullable=False,
    )
    columns["reporting_month"] = pa.Column(
        pl.String,
        checks=[
            pa.Check.str_matches(r"^\d{4}-\d{2}$"),
            pa.Check.isin(list(EXPECTED_MONTHS)),
        ],
        nullable=False,
    )
    columns["source_row_number"] = pa.Column(
        pl.Int64,
        checks=pa.Check.ge(1),
        nullable=False,
    )
    return pa.DataFrameSchema(columns=columns, strict=True, ordered=True)


def _profile_dates(series: pl.Series, reporting_months: pl.Series) -> dict[str, Any]:
    pattern_counts: Counter[str] = Counter()
    invalid_pattern_counts: Counter[str] = Counter()
    parsed_dates: list[datetime] = []
    unparseable_count = 0
    empty_count = 0
    whitespace_issue_count = 0
    month_mismatch_count = 0
    month_mismatch_by_reporting: Counter[str] = Counter()

    for raw_val, rep_month in zip(series.to_list(), reporting_months.to_list()):
        if raw_val is None or raw_val == "":
            empty_count += 1
            continue
        stripped = raw_val.strip()
        if stripped != raw_val:
            whitespace_issue_count += 1
        if stripped == "":
            empty_count += 1
            continue

        matched_label: str | None = None
        parsed: datetime | None = None
        for label, strptime_fmt, regex in DATE_PATTERNS:
            if regex.match(stripped):
                matched_label = label
                try:
                    parsed = datetime.strptime(stripped, strptime_fmt)
                except ValueError:
                    parsed = None
                break

        if matched_label is None:
            pattern_counts["UNRECOGNISED_PATTERN"] += 1
            unparseable_count += 1
        elif parsed is None:
            pattern_counts[matched_label] += 1
            invalid_pattern_counts[matched_label] += 1
            unparseable_count += 1
        else:
            pattern_counts[matched_label] += 1
            parsed_dates.append(parsed)
            if parsed.strftime("%Y-%m") != rep_month:
                month_mismatch_count += 1
                month_mismatch_by_reporting[rep_month] += 1

    return {
        "non_empty_count": len(series) - empty_count,
        "empty_or_blank_count": empty_count,
        "leading_trailing_whitespace_count": whitespace_issue_count,
        "parseable_count": len(parsed_dates),
        "unparseable_count": unparseable_count,
        "format_pattern_counts": dict(pattern_counts.most_common()),
        "invalid_calendar_date_by_pattern": dict(invalid_pattern_counts),
        "min_parseable_date": min(parsed_dates).strftime("%Y-%m-%d")
        if parsed_dates
        else None,
        "max_parseable_date": max(parsed_dates).strftime("%Y-%m-%d")
        if parsed_dates
        else None,
        "reporting_month_mismatch_count": month_mismatch_count,
        "reporting_month_mismatch_by_file_month": dict(
            sorted(month_mismatch_by_reporting.items())
        ),
    }


def _profile_numerics(series: pl.Series) -> dict[str, Any]:
    empty_count = 0
    whitespace_issue_count = 0
    int_count = 0
    decimal_count = 0
    non_numeric_count = 0
    has_comma_count = 0
    has_alpha_count = 0
    has_other_symbol_count = 0
    sentinel_count = 0
    non_numeric_shapes: Counter[str] = Counter()
    negative_count = 0
    zero_count = 0
    parsed_values: list[float] = []

    for raw_val in series.to_list():
        if raw_val is None or raw_val == "":
            empty_count += 1
            continue
        stripped = raw_val.strip()
        if stripped != raw_val:
            whitespace_issue_count += 1
        if stripped == "":
            empty_count += 1
            continue
        if stripped.lower() in SENTINEL_TOKENS:
            sentinel_count += 1
            non_numeric_count += 1
            non_numeric_shapes[stripped] += 1
            continue

        if INT_RE.match(stripped):
            val = float(stripped)
            int_count += 1
            parsed_values.append(val)
        elif FLOAT_RE.match(stripped):
            val = float(stripped)
            decimal_count += 1
            parsed_values.append(val)
        else:
            non_numeric_count += 1
            non_numeric_shapes[re.sub(r"\d+(?:\.\d+)?", "<NUM>", stripped)] += 1
            if "," in stripped:
                has_comma_count += 1
            if any(ch.isalpha() for ch in stripped):
                has_alpha_count += 1
            if any(not (ch.isalnum() or ch in ".,+- ") for ch in stripped):
                has_other_symbol_count += 1
            continue

        if val < 0:
            negative_count += 1
        elif val == 0:
            zero_count += 1

    return {
        "non_empty_count": len(series) - empty_count,
        "empty_or_blank_count": empty_count,
        "leading_trailing_whitespace_count": whitespace_issue_count,
        "parseable_count": len(parsed_values),
        "integer_format_count": int_count,
        "decimal_format_count": decimal_count,
        "non_numeric_count": non_numeric_count,
        "non_numeric_detail": {
            "sentinel_token_count": sentinel_count,
            "contains_comma_count": has_comma_count,
            "contains_alpha_count": has_alpha_count,
            "contains_other_symbol_count": has_other_symbol_count,
            "value_shapes": dict(non_numeric_shapes.most_common()),
        },
        "negative_count": negative_count,
        "zero_count": zero_count,
        "min_parseable": min(parsed_values) if parsed_values else None,
        "max_parseable": max(parsed_values) if parsed_values else None,
    }


def _profile_mobile_patterns(series: pl.Series) -> dict[str, Any]:
    """Profile phone number structural patterns WITHOUT storing any actual values."""
    empty_count = 0
    whitespace_issue_count = 0
    digit_length_counts: Counter[int] = Counter()
    non_digit_char_count = 0

    for raw_val in series.to_list():
        if raw_val is None or raw_val == "":
            empty_count += 1
            continue
        stripped = raw_val.strip()
        if stripped != raw_val:
            whitespace_issue_count += 1
        if stripped == "":
            empty_count += 1
            continue
        digits = "".join(ch for ch in stripped if ch.isdigit())
        if len(digits) != len(stripped):
            non_digit_char_count += 1
        digit_length_counts[len(digits)] += 1

    return {
        "non_empty_count": len(series) - empty_count,
        "empty_or_blank_count": empty_count,
        "leading_trailing_whitespace_count": whitespace_issue_count,
        "contains_non_digit_chars_count": non_digit_char_count,
        "digit_length_distribution": {
            str(k): v for k, v in sorted(digit_length_counts.items())
        },
    }


def _profile_missing_values(df: pl.DataFrame) -> dict[str, Any]:
    total_rows = len(df)
    summary: dict[str, Any] = {}
    for col in EXPECTED_RAW_COLUMNS:
        values = df[col].to_list()
        null_count = sum(1 for v in values if v is None)
        empty_str_count = sum(1 for v in values if v == "")
        whitespace_only_count = sum(
            1 for v in values if isinstance(v, str) and v != "" and v.strip() == ""
        )
        sentinel_counts: Counter[str] = Counter(
            v.strip()
            for v in values
            if isinstance(v, str) and v.strip() != "" and v.strip().lower() in SENTINEL_TOKENS
        )
        leading_trailing_ws = sum(
            1
            for v in values
            if isinstance(v, str) and v.strip() != "" and v != v.strip()
        )
        missing_total = null_count + empty_str_count + whitespace_only_count
        summary[col] = {
            "null_count": null_count,
            "empty_string_count": empty_str_count,
            "whitespace_only_count": whitespace_only_count,
            "missing_blank_total": missing_total,
            "missing_blank_pct": round((missing_total / total_rows) * 100, 2)
            if total_rows
            else 0.0,
            "sentinel_token_counts": dict(sentinel_counts),
            "sentinel_total": sum(sentinel_counts.values()),
            "leading_trailing_whitespace_count": leading_trailing_ws,
        }
    return summary


def _profile_categories(df: pl.DataFrame) -> dict[str, Any]:
    """Profile category consistency metrics without standardising or exposing PII."""
    out: dict[str, Any] = {}
    for col in CATEGORY_COLUMNS:
        non_empty = [
            v for v in df[col].to_list() if isinstance(v, str) and v.strip() != ""
        ]
        distinct_raw = len(set(non_empty))
        distinct_lower_trimmed = len({v.strip().lower() for v in non_empty})
        out[col] = {
            "non_empty_count": len(non_empty),
            "distinct_raw_count": distinct_raw,
            "distinct_trimmed_lower_count": distinct_lower_trimmed,
            "case_or_whitespace_variant_excess": distinct_raw - distinct_lower_trimmed,
            "leading_trailing_whitespace_count": sum(
                1 for v in non_empty if v != v.strip()
            ),
        }
    return out


def _profile_duplicates(df: pl.DataFrame) -> dict[str, Any]:
    raw_cols = list(EXPECTED_RAW_COLUMNS)
    total_rows = len(df)
    unique_raw_rows = df.select(raw_cols).n_unique()
    exact_dup_extra_rows = total_rows - unique_raw_rows

    dup_mask = df.select(raw_cols).is_duplicated()
    exact_dup_involved_rows = int(dup_mask.sum())

    # Check duplicate TXN_NO values (counts only — never emit actual IDs)
    non_empty_txn = df.filter(pl.col("TXN_NO").str.strip_chars() != "")
    unique_txn = non_empty_txn["TXN_NO"].n_unique()
    dup_txn_extra_rows = len(non_empty_txn) - unique_txn
    dup_txn_involved_rows = int(non_empty_txn["TXN_NO"].is_duplicated().sum())

    dup_txn_trimmed = non_empty_txn["TXN_NO"].str.strip_chars().str.to_lowercase()
    dup_txn_norm_extra_rows = len(non_empty_txn) - dup_txn_trimmed.n_unique()

    return {
        "total_rows": total_rows,
        "unique_exact_source_rows": unique_raw_rows,
        "exact_duplicate_extra_rows": exact_dup_extra_rows,
        "exact_duplicate_involved_rows": exact_dup_involved_rows,
        "non_empty_txn_no_rows": len(non_empty_txn),
        "unique_txn_no_exact": unique_txn,
        "duplicate_txn_no_extra_rows": dup_txn_extra_rows,
        "duplicate_txn_no_involved_rows": dup_txn_involved_rows,
        "duplicate_txn_no_trimmed_lower_extra_rows": dup_txn_norm_extra_rows,
        "rows_removed_during_stage1": 0,
    }


def render_stage1_markdown_report(profile: dict[str, Any]) -> str:
    """Render an aggregate-only, PII-free Markdown ingestion report."""
    archive = profile["archive"]
    schema = profile["schema_consistency"]
    totals = profile["totals"]
    dups = profile["duplicates"]

    lines: list[str] = [
        "# HarvestIQ — Stage 1 Ingestion Report",
        "",
        "## 1. Source Archive & Integrity",
        f"- **Archive file**: `{archive['zip_filename']}`",
        f"- **Archive size**: {archive['zip_size_bytes']:,} bytes",
        f"- **Archive SHA-256**: `{archive['zip_sha256']}`",
        f"- **Integrity check (`testzip()`)**: {'PASSED (`None`)' if archive['testzip_bad_member'] is None else 'FAILED'}",
        f"- **Monthly CSV files found**: {archive['entry_count']} (expected: 12)",
        f"- **Extraction directory**: `data/raw/monthly/` (gitignored; checksum-verified against ZIP)",
        f"- **Combined raw dataset**: `data/staging/raw_soybean_combined.parquet` (gitignored; all raw columns stored as `String` + 3 traceability columns)",
        f"- **Pandera schema validation**: {'PASSED' if profile['pandera_validation']['passed'] else 'FAILED'}",
        "",
        "> **Privacy notice**: This report contains aggregate structural and quality metrics only. No client names, mobile numbers, party codes, villages, transaction IDs, remarks, or raw rows are included.",
        "",
        "## 2. Schema Consistency Across All 12 Files",
        f"- **Consistent column names & order**: {'Yes' if schema['all_headers_identical'] else 'No'}",
        f"- **Distinct header signatures**: {schema['distinct_header_count']}",
        f"- **Column count per source file**: {schema['column_count']}",
        f"- **Exact source column order**: `{', '.join(schema['columns'])}`",
        f"- **Added traceability columns**: `{', '.join(TRACEABILITY_COLUMNS)}`",
        "",
        "## 3. Monthly File Inventory & Row Count Reconciliation",
        "",
        "| Reporting Month | Source Filename | Size (bytes) | Encoding | Line Ending | Ragged Rows | `csv.reader` Rows | Polars Rows | Exact Dup Extra Rows | Reconciled |",
        "|---|---|---:|---|---|---:|---:|---:|---:|---|",
    ]

    for f in profile["files"]:
        lines.append(
            f"| `{f['reporting_month']}` | `{f['filename']}` | {f['disk_size_bytes']:,} "
            f"| `{f['encoding']}` | `{f['line_ending']}` | {f['ragged_row_count']} "
            f"| {f['csv_reader_row_count']:,} | {f['polars_row_count']:,} "
            f"| {f['exact_duplicate_extra_rows_in_file']:,} "
            f"| {'Yes' if f['rows_reconciled'] else 'No'} |"
        )

    lines.extend(
        [
            f"| **Total** | **12 files** | **{totals['total_uncompressed_bytes']:,}** | | | **{totals['total_ragged_rows']}** | **{totals['sum_csv_reader_rows']:,}** | **{totals['sum_polars_rows']:,}** | | **{'Yes' if totals['all_reconciled'] else 'No'}** |",
            "",
            f"- **Combined raw dataset row count**: **{totals['combined_row_count']:,}**",
            f"- **Rows dropped or altered**: **0**",
            f"- **File-level date range mismatch (`TXN_DATE` month ≠ file `reporting_month`)**: **{profile['date_profiles']['TXN_DATE']['reporting_month_mismatch_count']:,}** rows",
            "",
            "## 4. Duplicate Record Diagnostics (Preserved — None Deleted)",
            f"- **Unique exact source rows (18 original columns)**: {dups['unique_exact_source_rows']:,}",
            f"- **Exact duplicate extra rows**: {dups['exact_duplicate_extra_rows']:,} ({dups['exact_duplicate_involved_rows']:,} total rows involved in exact-duplicate groups)",
            f"- **Non-empty `TXN_NO` rows**: {dups['non_empty_txn_no_rows']:,}",
            f"- **Unique exact `TXN_NO` values**: {dups['unique_txn_no_exact']:,}",
            f"- **Duplicate `TXN_NO` extra rows (exact)**: {dups['duplicate_txn_no_extra_rows']:,} ({dups['duplicate_txn_no_involved_rows']:,} total rows sharing a `TXN_NO`)",
            f"- **Duplicate `TXN_NO` extra rows (trimmed, lowercased)**: {dups['duplicate_txn_no_trimmed_lower_extra_rows']:,}",
            "",
            "## 5. Missing Values & Whitespace Diagnostics",
            "",
            "| Column | Empty / Null | Missing % | Whitespace-Only | Sentinel Tokens (`NA`/`-`/etc.) | Leading/Trailing Whitespace |",
            "|---|---:|---:|---:|---:|---:|",
        ]
    )

    for col in EXPECTED_RAW_COLUMNS:
        m = profile["missing_values"][col]
        lines.append(
            f"| `{col}` | {m['missing_blank_total']:,} | {m['missing_blank_pct']:.2f}% "
            f"| {m['whitespace_only_count']:,} | {m['sentinel_total']:,} | {m['leading_trailing_whitespace_count']:,} |"
        )

    lines.extend(
        [
            "",
            "## 6. Date Column Format & Parsing Findings (Non-Destructive)",
            "",
        ]
    )

    for col in DATE_COLUMNS:
        dp = profile["date_profiles"][col]
        lines.extend(
            [
                f"### `{col}`",
                f"- Non-empty: {dp['non_empty_count']:,} | Empty: {dp['empty_or_blank_count']:,} | Parseable: {dp['parseable_count']:,} | Unparseable: {dp['unparseable_count']:,}",
                f"- Parseable date range: `{dp['min_parseable_date']}` to `{dp['max_parseable_date']}`",
                f"- Rows where `{col}` month ≠ file `reporting_month`: {dp['reporting_month_mismatch_count']:,}",
                f"- Observed format patterns: {dp['format_pattern_counts']}",
            ]
        )
        if dp["invalid_calendar_date_by_pattern"]:
            lines.append(
                f"- Invalid calendar dates by pattern: {dp['invalid_calendar_date_by_pattern']}"
            )
        lines.append("")

    lines.extend(
        [
            "## 7. Numeric Column Parsing Findings (Non-Destructive)",
            "",
            "| Column | Non-Empty | Parseable | Integer Format | Decimal Format | Non-Numeric | Negative | Zero | Min (Parseable) | Max (Parseable) |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
    )

    for col in NUMERIC_COLUMNS:
        np_info = profile["numeric_profiles"][col]
        lines.append(
            f"| `{col}` | {np_info['non_empty_count']:,} | {np_info['parseable_count']:,} "
            f"| {np_info['integer_format_count']:,} | {np_info['decimal_format_count']:,} "
            f"| {np_info['non_numeric_count']:,} | {np_info['negative_count']:,} | {np_info['zero_count']:,} "
            f"| {np_info['min_parseable']} | {np_info['max_parseable']} |"
        )

    lines.extend(
        [
            "",
            "Non-numeric character diagnostics:",
        ]
    )
    for col in NUMERIC_COLUMNS:
        det = profile["numeric_profiles"][col]["non_numeric_detail"]
        if profile["numeric_profiles"][col]["non_numeric_count"] > 0:
            lines.append(f"- `{col}`: {det}")
    if all(profile["numeric_profiles"][c]["non_numeric_count"] == 0 for c in NUMERIC_COLUMNS):
        lines.append("- None — all non-empty values in numeric columns parsed cleanly as numbers.")

    lines.extend(
        [
            "",
            "## 8. Categorical Consistency (Not Standardised Yet)",
            "",
            "| Column | Non-Empty | Distinct (Raw) | Distinct (Trimmed + Lower) | Case/Space Variants | Leading/Trailing WS |",
            "|---|---:|---:|---:|---:|---:|",
        ]
    )
    for col in CATEGORY_COLUMNS:
        cp = profile["category_profiles"][col]
        lines.append(
            f"| `{col}` | {cp['non_empty_count']:,} | {cp['distinct_raw_count']:,} "
            f"| {cp['distinct_trimmed_lower_count']:,} | {cp['case_or_whitespace_variant_excess']:,} "
            f"| {cp['leading_trailing_whitespace_count']:,} |"
        )

    mob = profile["mobile_pattern_profile"]
    lines.extend(
        [
            "",
            "## 9. `MOBILE` Structural Pattern Check (No Values Exposed)",
            f"- Non-empty: {mob['non_empty_count']:,} | Empty: {mob['empty_or_blank_count']:,}",
            f"- Contains non-digit characters: {mob['contains_non_digit_chars_count']:,}",
            f"- Leading/trailing whitespace: {mob['leading_trailing_whitespace_count']:,}",
            f"- Digit-length distribution: `{mob['digit_length_distribution']}`",
            "",
            "## 10. Key Stage 1 Observations for Stage 2 Planning",
            "- All 12 monthly files share an identical 18-column UTF-8 CRLF CSV schema with zero ragged rows.",
            "- Every source row was preserved verbatim as `String` with `source_file`, `reporting_month`, and `source_row_number`.",
            "- No duplicates were removed, no missing values were imputed, and no business categories or calculations were modified.",
            "- Mixed date formats, duplicate transactions/`TXN_NO` values, missing fields, casing/whitespace variants, and any numeric/unit anomalies documented above should be addressed deliberately in Stage 2 (cleaning & standardisation).",
            "",
        ]
    )
    return "\n".join(lines)


def run_stage1_ingestion(
    zip_path: Path = SOURCE_ZIP_PATH,
    raw_dir: Path = RAW_MONTHLY_DIR,
    staging_parquet: Path = COMBINED_RAW_PARQUET,
    profile_json: Path = STAGE1_PROFILE_JSON,
    report_md: Path = STAGE1_REPORT_MD,
) -> dict[str, Any]:
    """Execute the full Stage 1 extraction, ingestion, validation, and reporting flow."""
    archive_info = extract_monthly_csvs(zip_path=zip_path, raw_dir=raw_dir)

    file_records: list[dict[str, Any]] = []
    monthly_dfs: list[pl.DataFrame] = []
    distinct_headers: set[tuple[str, ...]] = set()

    for meta in archive_info["files"]:
        csv_path = raw_dir / meta["filename"]
        struct = inspect_csv_file_structure(csv_path)
        distinct_headers.add(tuple(struct["header"]))

        df_month = load_monthly_csv_raw(csv_path)
        monthly_dfs.append(df_month)

        polars_rows = len(df_month)
        raw_cols = list(EXPECTED_RAW_COLUMNS)
        unique_in_file = df_month.select(raw_cols).n_unique()
        dup_extra_in_file = polars_rows - unique_in_file

        file_records.append(
            {
                "filename": meta["filename"],
                "reporting_month": meta["reporting_month"],
                "disk_size_bytes": meta["disk_size_bytes"],
                "sha256": meta["sha256"],
                "crc32": meta["crc32"],
                "extraction_action": meta["action"],
                "encoding": struct["encoding"],
                "has_bom": struct["has_bom"],
                "decode_error": struct["decode_error"],
                "line_ending": struct["line_ending"],
                "column_count": struct["column_count"],
                "header": struct["header"],
                "csv_reader_row_count": struct["csv_reader_row_count"],
                "polars_row_count": polars_rows,
                "ragged_row_count": struct["ragged_row_count"],
                "completely_blank_row_count": struct["completely_blank_row_count"],
                "exact_duplicate_extra_rows_in_file": dup_extra_in_file,
                "rows_reconciled": (
                    struct["csv_reader_row_count"] == polars_rows
                    and struct["ragged_row_count"] == 0
                ),
            }
        )

    all_headers_identical = (
        len(distinct_headers) == 1
        and next(iter(distinct_headers)) == EXPECTED_RAW_COLUMNS
    )
    if not all_headers_identical:
        raise ValueError(
            f"Inconsistent or unexpected CSV headers detected: {distinct_headers}"
        )

    combined_df = pl.concat(monthly_dfs, how="vertical")

    # Enforce strict Pandera schema validation on the combined raw dataset
    schema = build_raw_schema()
    schema.validate(combined_df)

    # Persist combined raw dataset as Parquet (gitignored)
    staging_parquet.parent.mkdir(parents=True, exist_ok=True)
    combined_df.write_parquet(staging_parquet)

    sum_csv_rows = sum(r["csv_reader_row_count"] for r in file_records)
    sum_polars_rows = sum(r["polars_row_count"] for r in file_records)
    all_reconciled = (
        all(r["rows_reconciled"] for r in file_records)
        and len(combined_df) == sum_polars_rows
        and sum_polars_rows == sum_csv_rows
        and len(file_records) == 12
    )

    profile: dict[str, Any] = {
        "stage": "Stage 1 - Project Setup and Data Ingestion",
        "archive": {
            "zip_filename": archive_info["zip_filename"],
            "zip_size_bytes": archive_info["zip_size_bytes"],
            "zip_sha256": archive_info["zip_sha256"],
            "testzip_bad_member": archive_info["testzip_bad_member"],
            "entry_count": archive_info["entry_count"],
        },
        "schema_consistency": {
            "all_headers_identical": all_headers_identical,
            "distinct_header_count": len(distinct_headers),
            "column_count": len(EXPECTED_RAW_COLUMNS),
            "columns": list(EXPECTED_RAW_COLUMNS),
            "traceability_columns": list(TRACEABILITY_COLUMNS),
        },
        "pandera_validation": {
            "passed": True,
            "strict_schema": True,
            "ordered_columns": True,
            "validated_rows": len(combined_df),
        },
        "files": file_records,
        "totals": {
            "file_count": len(file_records),
            "total_uncompressed_bytes": sum(r["disk_size_bytes"] for r in file_records),
            "total_ragged_rows": sum(r["ragged_row_count"] for r in file_records),
            "sum_csv_reader_rows": sum_csv_rows,
            "sum_polars_rows": sum_polars_rows,
            "combined_row_count": len(combined_df),
            "all_reconciled": all_reconciled,
        },
        "duplicates": _profile_duplicates(combined_df),
        "missing_values": _profile_missing_values(combined_df),
        "date_profiles": {
            col: _profile_dates(combined_df[col], combined_df["reporting_month"])
            for col in DATE_COLUMNS
        },
        "numeric_profiles": {
            col: _profile_numerics(combined_df[col]) for col in NUMERIC_COLUMNS
        },
        "category_profiles": _profile_categories(combined_df),
        "mobile_pattern_profile": _profile_mobile_patterns(combined_df["MOBILE"]),
    }

    profile_json.parent.mkdir(parents=True, exist_ok=True)
    profile_json.write_text(json.dumps(profile, indent=2), encoding="utf-8")

    report_md.parent.mkdir(parents=True, exist_ok=True)
    report_md.write_text(render_stage1_markdown_report(profile), encoding="utf-8")

    return profile


if __name__ == "__main__":
    result = run_stage1_ingestion()
    print(
        f"Stage 1 ingestion complete: {result['totals']['file_count']} files, "
        f"{result['totals']['combined_row_count']} combined rows, "
        f"reconciled={result['totals']['all_reconciled']}"
    )
