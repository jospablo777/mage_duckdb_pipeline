"""
Compares how fast DuckDB answers the same questions when we store the sales in four ways.

    uv run python benchmarks/layouts.py

Run the pipeline once before you try this, because we start from its monthly files. The other three
copies go to benchmarks/work and need around 5 GB.
"""
import csv
import statistics
import time
from pathlib import Path

import duckdb
import polars as pl

HERE = Path(__file__).parent
MONTHS = HERE.parent / "data" / "iowa_liquor_sales"
WORK = HERE / "work" / "layouts"
REPEAT = 15

QUESTIONS = {
    "Count all the rows": "SELECT count(*) FROM sales",
    "Bottles per month and type": """
        SELECT date_trunc('month', ordered_on) AS month, liquor_type, sum(sales_bottles)
        FROM sales GROUP BY ALL
    """,
    "Top 10 products of 2024": """
        SELECT im_desc, sum(sales_dollars) AS dollars
        FROM sales WHERE ordered_on BETWEEN '2024-01-01' AND '2024-12-31'
        GROUP BY im_desc ORDER BY dollars DESC LIMIT 10
    """,
    "All the columns of one month": """
        SELECT * FROM sales WHERE ordered_on BETWEEN '2024-05-01' AND '2024-05-31'
    """,
}


def write_copies():
    """
    Stores the same rows as a file per year, as one single file and as a DuckDB database.
    """
    if WORK.exists():
        return
    (WORK / "years").mkdir(parents=True)
    for year in sorted(MONTHS.glob("year=*")):
        pl.scan_parquet(year / "*" / "*.parquet", hive_partitioning=False).sort("ordered_on").sink_parquet(
            WORK / "years" / f"{year.name}.parquet"
        )
    pl.scan_parquet(WORK / "years" / "*.parquet").sink_parquet(WORK / "single.parquet")
    with duckdb.connect(WORK / "sales.duckdb") as connection:
        connection.execute(f"CREATE TABLE sales AS FROM '{WORK}/single.parquet'")


def main():
    write_copies()
    layouts = {
        "DuckDB database": [WORK / "sales.duckdb"],
        "One file per month": list(MONTHS.glob("*/*/*.parquet")),
        "One file per year": list((WORK / "years").glob("*.parquet")),
        "One single file": [WORK / "single.parquet"],
    }
    rows = []
    for layout, files in layouts.items():
        megabytes = round(sum(file.stat().st_size for file in files) / 1e6)
        if layout == "DuckDB database":
            connection = duckdb.connect(files[0], read_only=True)
        else:
            connection = duckdb.connect()
            paths = ", ".join(f"'{file}'" for file in sorted(files))
            connection.execute(
                f"CREATE VIEW sales AS FROM read_parquet([{paths}], hive_partitioning = false)"
            )
        for question, query in QUESTIONS.items():
            times = []
            for _ in range(REPEAT):
                start = time.perf_counter()
                connection.sql(query).pl()
                times.append(time.perf_counter() - start)
            milliseconds = round(1000 * statistics.median(times), 1)
            rows.append([layout, len(files), megabytes, question, milliseconds])
            print(f"{layout:20} {megabytes:6,} MB  {question:30} {milliseconds:8.1f} ms")
        connection.close()

    with (HERE / "results" / "layouts.csv").open("w", newline="") as output:
        writer = csv.writer(output, lineterminator="\n")
        writer.writerow(["layout", "files", "megabytes", "question", "milliseconds"])
        writer.writerows(rows)


if __name__ == "__main__":
    main()
