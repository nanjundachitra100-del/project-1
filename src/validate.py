import glob
import sys

import pandera.polars as pa
import polars as pl

DATE = r"^(\d{4}-\d{2}-\d{2}|\d{2}-\d{2}-\d{4}|\d{2}/\d{2}/\d{2}|\d{1,2}-[A-Za-z]{3}-\d{2})$"
NUMBER = r"^\d+(\.\d+)?$"


def text(pattern, nullable=False):
    """A text column whose filled values must match the pattern."""
    return pa.Column(pl.String, pa.Check.str_matches(pattern), nullable=nullable)


def one_of(values, nullable=False):
    """A text column that may only hold the listed values."""
    return pa.Column(pl.String, pa.Check.isin(values), nullable=nullable)


# One rule for every column. nullable=True means blank is allowed.
RULES = {
    "TXN_NO": text(r"^MS\d+$"),
    "TXN_DATE": text(DATE),
    "TYPE": one_of(["Purchase", "PUR", "Kharidi", "Sale", "Meal Sale", "Oil Sale"]),
    "PARTY_CODE": text(r"^[A-Z]\d+$", nullable=True),
    "PARTY_NAME": text(r"\S"),
    "MOBILE": text(r"^\d{10}$", nullable=True),
    "VILLAGE": text(r"^[A-Za-z ]+$", nullable=True),
    "VARIETY": one_of(["Yellow", "Soybean Yellow", "Soyabean", "SOYA", "JS-9560", "Black", "Kali soya"]),
    "GRADE": one_of(["FAQ", "Below FAQ", "Good", "Damaged", "Kachra", "A", "B"]),
    "QTY": text(NUMBER),
    "UNIT": one_of(["Qtl", "Bag", "Kg"]),
    "RATE": text(NUMBER),
    "AMOUNT": text(NUMBER),
    "MARKET": one_of(
        ["Plant gate", "Indore mandi", "Dewas mandi", "Indore", "Direct", "Export", "Own plant"],
        nullable=True,
    ),
    "PAY_DATE": text(DATE, nullable=True),
    "REMARKS": one_of(["moisture", "rain", "kachra", "dagi"], nullable=True),
    "MOISTURE": text(r"^(\d+(\.\d+)?%?|wet)$", nullable=True),
    "FOREIGN_MATTER": text(r"^(\d+(\.\d+)?%?|high)$", nullable=True),
}


def load():
    files = sorted(glob.glob("data/raw/*.csv"))
    files = [f for f in files if "MSP_soybean" in f]
    if not files:
        sys.exit("STOP: no monthly files found in data/raw")
    return pl.concat(
        [
            pl.read_csv(f, infer_schema=False)
            .with_row_index("row_number", offset=2)  # line 1 is the header
            .with_columns(source_file=pl.lit(f))
            for f in files
        ]
    )


def validate(data):
    """Print PASS or FAIL for every column and return the failed columns."""
    failed = []
    for name, rule in RULES.items():
        if name not in data.columns:
            print(f"FAIL  {name}: column is missing")
            failed.append(name)
            continue
        try:
            pa.DataFrameSchema({name: rule}).validate(data.select(name), lazy=True)
            print(f"PASS  {name}  (blank: {data[name].null_count()})")
        except pa.errors.SchemaErrors as error:
            # Only the count is printed, so no personal data reaches the screen
            print(f"FAIL  {name}: {error.failure_cases.height} bad values")
            failed.append(name)
    for name in data.columns:
        if name not in RULES and name not in ("row_number", "source_file"):
            print(f"FAIL  {name}: new column with no rule")
            failed.append(name)
    return failed


def list_rejected(data):
    """Save duplicate and test rows with a reason (no names or phone numbers)."""
    original = [c for c in data.columns if c not in ("row_number", "source_file")]
    test_row = pl.col("PARTY_NAME").str.contains(r"(?i)\b(test|demo)").fill_null(False)
    duplicate = ~pl.struct(original).is_first_distinct()
    rejected = (
        data.with_columns(
            reason=pl.when(test_row).then(pl.lit("test row"))
            .when(duplicate).then(pl.lit("exact duplicate of an earlier row"))
        )
        .filter(pl.col("reason").is_not_null())
        .select("source_file", "row_number", "TXN_NO", "reason")
    )
    rejected.write_csv("data/raw/rejected_rows.csv")
    print(rejected.group_by("reason").len().sort("reason"))


if __name__ == "__main__":
    data = load()
    print("rows loaded:", data.height)
    failed = validate(data)
    if failed:
        sys.exit(f"STOP: validation failed for {', '.join(failed)}")
    print(f"All {len(RULES)} columns passed")
    list_rejected(data)