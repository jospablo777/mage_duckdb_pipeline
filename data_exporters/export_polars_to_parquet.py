import polars as pl
from pathlib import Path
if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@data_exporter
def write_monthly_files(data, *args, **kwargs):
    """
    Stores the sales in Parquet files, one per month: year=2026/month=11/data.parquet

    Folders with the form name=value follow the Hive convention. DuckDB, Polars, Spark and Arrow
    read year and month from them as two more columns, and skip the folders a query doesn't need.

    A month that is already stored is replaced. Running the pipeline twice leaves the same files
    as running it once.

    Args:
        data (pl.LazyFrame): the output from the upstream parent block.

    Returns:
        files (pl.DataFrame): one row per month written, with its number of rows and its file.
    """
    table_dir = Path(kwargs["TABLE_DIR"])

    months = (
        data
        .group_by(pl.col("ordered_on").dt.month_start().alias("start"))
        .agg(pl.len().alias("rows"))
        .with_columns(pl.col("start").dt.offset_by("1mo").alias("end"))
        .sort("start")
        .collect()
    )

    files = []
    for month in months.iter_rows(named=True):
        start, end = month["start"], month["end"]
        path = table_dir / f"year={start.year}" / f"month={start.month:02}" / "data.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)

        # Parquet stores the first and last date of each block of rows. Because we filter by a
        # range of dates, Polars reads only the blocks that contain this month. A filter such as
        # month(ordered_on) == 11 would read the whole file for every month.
        sales = data.filter(pl.col("ordered_on") >= start, pl.col("ordered_on") < end)

        # replace() swaps the files in a single step, so a query that runs at the same time
        # always finds a complete month
        unfinished = path.with_suffix(".tmp")
        sales.sink_parquet(unfinished)
        unfinished.replace(path)
        files.append(str(path))

    print(f"{months['rows'].sum():,} rows stored in {len(files)} monthly files.")
    return months.select(
        pl.col("start").dt.year().alias("year"),
        pl.col("start").dt.month().alias("month"),
        "rows",
        pl.Series("file", files, dtype=pl.String),
    )


@test
def test_no_rows_lost(files, *args) -> None:
    """
    Every file has as many rows as its month had in the data.
    """
    wrong = [
        file
        for file, rows in files.select("file", "rows").iter_rows()
        if pl.scan_parquet(file).select(pl.len()).collect().item() != rows
    ]
    assert not wrong, f"These files have missing or extra rows: {wrong}"
