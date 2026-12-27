"""
Checks that the Python pipeline and the Rust one store exactly the same sales.

    uv run python benchmarks/compare_outputs.py

Run both pipelines before you try this. We compare month by month, so we only need the RAM of two
months at a time.
"""
import sys
from pathlib import Path

import polars as pl
from polars.testing import assert_frame_equal

DATA = Path(__file__).parents[1] / "data"
PYTHON, RUST = DATA / "iowa_liquor_sales", DATA / "iowa_liquor_sales_rust"


def months(table):
    return sorted(file.relative_to(table) for file in table.glob("*/*/*.parquet"))


files = months(PYTHON)
if not files or files != months(RUST):
    sys.exit("The two tables don't have the same months. Did you run both pipelines?")

rows = 0
for file in files:
    python = pl.read_parquet(PYTHON / file, hive_partitioning=False)
    rust = pl.read_parquet(RUST / file, hive_partitioning=False)
    # The same columns, types and values, with the rows in the same order
    assert_frame_equal(python, rust, check_exact=True)
    rows += python.height

print(f"The {len(files)} files are identical, with {rows:,} rows.")
