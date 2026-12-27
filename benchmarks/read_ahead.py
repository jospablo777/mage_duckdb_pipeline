"""
Shows how much RAM Polars needs to copy our raw files, depending on how far ahead it reads.

    uv run python benchmarks/read_ahead.py

A Parquet file is divided into groups of rows. While Polars writes the first groups, it is already
reading the next ones, and the variable POLARS_ROW_GROUP_PREFETCH_SIZE limits how many of them it
can have in RAM. Run the pipeline once before you try this, because we copy the files of data/raw.
"""
import csv
import os
import sys
from pathlib import Path

from measure import measure

HERE = Path(__file__).parent
PROJECT = HERE.parent

COPY = """
import polars as pl
pl.scan_parquet("data/raw/*.parquet").sink_parquet("benchmarks/work/copy.parquet")
"""

rows = []
(HERE / "work").mkdir(exist_ok=True)
for run in range(1, 4):
    for groups in (512, 256, 128, 64, 32, 16, 8, 4, 2, 1):
        # Every copy runs in its own process, so it starts with the RAM clean
        result = measure(
            [sys.executable, "-c", COPY],
            cwd=PROJECT,
            env={**os.environ, "POLARS_ROW_GROUP_PREFETCH_SIZE": str(groups)},
        )
        if result["exit_code"] != 0:
            sys.exit("\n".join(text for _, text in result["lines"]))
        rows.append([groups, run, result["seconds"], result["peak_memory_mb"]])
        print(f"{groups:4} groups: {result['peak_memory_mb']:6,} MB of RAM, {result['seconds']} s")

(HERE / "work" / "copy.parquet").unlink()
with (HERE / "results" / "read_ahead.csv").open("w", newline="") as output:
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(["groups", "run", "seconds", "peak_memory_mb"])
    writer.writerows(rows)
