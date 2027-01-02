import glob
import polars as pl

# 1. Load every file as text, so nothing changes silently
files = sorted(glob.glob("data/raw/*.csv"))
raw = pl.concat(
    [pl.read_csv(f, infer_schema=False).with_columns(source_file=pl.lit(f)) for f in files]
)
original = [c for c in raw.columns if c != "source_file"]

# 2. Exact duplicate = all original columns same; keep the first one
duplicate = ~pl.struct(original).is_first_distinct()

# Test rows: party name has the word test or demo
test_row = pl.col("PARTY_NAME").str.contains(r"(?i)\b(test|demo)").fill_null(False)

# 3. Corrections: (condition, note)
rules = [
    (~pl.col("TXN_DATE").str.contains(r"^\d{4}-\d{2}-\d{2}$"), "date to YYYY-MM-DD"),
    (pl.col("TYPE").is_in(["PUR", "Kharidi"]), "type to Purchase"),
    (pl.col("UNIT") == "Bag", "bag (60 kg) to quintal"),
    (pl.col("UNIT") == "Kg", "kg to quintal"),
    (pl.col("RATE").cast(pl.Float64, strict=False) < 100, "per-kg rate to per quintal"),
    (pl.col("MOISTURE").str.contains("%"), "removed % from moisture"),
    (pl.col("MOISTURE") == "wet", "moisture 'wet' kept as unknown"),
    (pl.col("FOREIGN_MATTER").str.contains("%"), "removed % from foreign matter"),
    (pl.col("FOREIGN_MATTER") == "high", "foreign matter 'high' kept as unknown"),
]
notes = pl.concat_str(
    [pl.when(cond).then(pl.lit(text)) for cond, text in rules],
    separator="; ",
    ignore_nulls=True,
)

# 4. One label and one reason per row
labelled = raw.with_columns(duplicate=duplicate, test_row=test_row, notes=notes).with_columns(
    status=pl.when(pl.col("test_row") | pl.col("duplicate")).then(pl.lit("set_aside"))
    .when(pl.col("notes") != "").then(pl.lit("loaded_with_correction"))
    .otherwise(pl.lit("loaded")),
    reason=pl.when(pl.col("test_row")).then(pl.lit("test row"))
    .when(pl.col("duplicate")).then(pl.lit("exact duplicate of an earlier row"))
    .otherwise(pl.col("notes")),
).drop("duplicate", "test_row", "notes")

# 5. Proof that the labels add up (no personal data printed)
counts = labelled.group_by("status").len().sort("status")
print(counts)
print("total rows:", raw.height, "| sum of labels:", counts["len"].sum())
assert counts["len"].sum() == raw.height

# 6. Save (still contains personal data, so it stays inside data/raw/)
labelled.write_parquet("data/raw/labelled.parquet")
labelled.filter(pl.col("status") == "set_aside").write_parquet("data/raw/set_aside.parquet")

# 7. The count query
import duckdb
duckdb.sql("""
    SELECT status, COUNT(*) AS rows
    FROM 'data/raw/labelled.parquet'
    GROUP BY status ORDER BY status
""").show()
duckdb.sql("""
    SELECT reason, COUNT(*) AS rows
    FROM 'data/raw/set_aside.parquet'
    GROUP BY reason
""").show()