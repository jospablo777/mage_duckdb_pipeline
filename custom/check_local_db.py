import duckdb
import polars as pl
from pathlib import Path
from utils.progress import report
if 'custom' not in globals():
    from mage_ai.data_preparation.decorators import custom
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@custom
def check_local_records(*args, **kwargs):
    """
    Counts the records per year in our local data.

    DuckDB takes the year from the names of the folders, and the counts from the metadata of the
    files. It doesn't have to read the sales, so the answer takes a few milliseconds.

    Returns:
        local_records (pl.DataFrame): one row per year, with its number of records (rows). It is
                                      empty when there is no local data yet.
    """
    table_dir = Path(kwargs["TABLE_DIR"])
    files = "year=*/month=*/*.parquet"

    # Without files, DuckDB gives an error. We could catch it and move on, but any other problem,
    # like a disk that fails, would look like a first load too, and we would download everything
    # again. That is why we look for the files first.
    if not any(table_dir.glob(files)):
        report("There is no local data yet, so this is our first load.", **kwargs)
        return pl.DataFrame(schema={"year": pl.Int64, "rows": pl.Int64})

    with duckdb.connect() as conn:
        local_records = conn.sql(
            """
            SELECT year, count(*) AS rows
            FROM read_parquet($files, hive_partitioning = true)
            GROUP BY year
            ORDER BY year
            """,
            params={"files": str(table_dir / files)},
        ).pl()

    years, rows = local_records.height, local_records["rows"].sum()
    report(f"You already have {rows:,} rows in {years} years.", **kwargs)
    return local_records


@test
def test_columns(output, *args) -> None:
    """
    The next block joins this table with the records of the API, so the names and the types of the
    columns must be the same.
    """
    expected = {"year": pl.Int64, "rows": pl.Int64}
    assert dict(output.schema) == expected, f"Expected {expected}, got {dict(output.schema)}"


@test
def test_one_row_per_year(output, *args) -> None:
    """
    A repeated year would be downloaded twice.
    """
    assert output["year"].is_unique().all(), "A year appears more than once"
