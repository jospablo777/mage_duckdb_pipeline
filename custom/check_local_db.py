import duckdb
import polars as pl
from pathlib import Path
if 'custom' not in globals():
    from mage_ai.data_preparation.decorators import custom
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@custom
def check_local_records(*args, **kwargs):
    """
    Counts the records per year in our local data.

    The year comes from the names of the folders and the counts from the metadata of the files,
    so DuckDB answers without reading the sales.

    Returns:
        local_records (pl.DataFrame): one row per year, with its number of records (rows). It is
                                      empty when there is no local data yet.
    """
    table_dir = Path(kwargs["TABLE_DIR"])
    files = "year=*/month=*/*.parquet"

    # We look for the files ourselves. If we caught DuckDB's error instead, a disk problem would
    # look like a first load, and we would download everything again.
    if not any(table_dir.glob(files)):
        print("There is no local data yet, so this is our first load.")
        return pl.DataFrame(schema={"year": pl.Int64, "rows": pl.Int64})

    with duckdb.connect() as conn:
        return conn.sql(
            """
            SELECT year, count(*) AS rows
            FROM read_parquet($files, hive_partitioning = true)
            GROUP BY year
            ORDER BY year
            """,
            params={"files": str(table_dir / files)},
        ).pl()


@test
def test_columns(output, *args) -> None:
    """
    The next block joins this table by year, so names and types must match.
    """
    expected = {"year": pl.Int64, "rows": pl.Int64}
    assert dict(output.schema) == expected, f"Expected {expected}, got {dict(output.schema)}"


@test
def test_one_row_per_year(output, *args) -> None:
    """
    A repeated year would repeat its download.
    """
    assert output["year"].is_unique().all(), "A year appears more than once"
