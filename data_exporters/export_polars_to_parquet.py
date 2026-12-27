import polars as pl
from pathlib import Path
from rich.progress import track # Progress bar
from utils.progress import console, report
if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@data_exporter
def write_monthly_files(data, *args, **kwargs):
    """
    Stores the sales in Parquet files, one per month: year=2026/month=11/data.parquet

    Folders with names like year=2026 follow a convention that comes from Apache Hive. DuckDB,
    Polars, Spark and Arrow understand it: they give you year and month as two more columns, and
    when you filter by them they don't open the folders you don't need.

    If a month is already stored, we replace its file. You can run the pipeline once or ten times,
    and you will always end up with the same files.

    Args:
        data (pl.LazyFrame): the output from the upstream parent block.

    Returns:
        files (pl.DataFrame): one row per month written, with its first and last day, its number
                              of rows and its file.
    """
    table_dir = Path(kwargs["TABLE_DIR"])

    months = (
        data
        .group_by(pl.col("ordered_on").dt.truncate("1mo").alias("month"))
        .agg(
            pl.col("ordered_on").min().alias("first_day"),
            pl.col("ordered_on").max().alias("last_day"),
            pl.len().cast(pl.Int64).alias("rows"),
        )
        .sort("month")
        .collect()
    )

    if months.is_empty():
        report("There is nothing new to store.", **kwargs)
        return months.with_columns(pl.lit(None, pl.String).alias("file"))

    report(f"Storing {months['rows'].sum():,} rows, month by month.", **kwargs)
    files = []
    for first_day, last_day in track(
        months.select("first_day", "last_day").rows(),
        description="Writing the files",
        console=console,
    ):
        # A Parquet file is divided into groups of rows, and it has the first and the last date of
        # each group written in its metadata. We ask for a range of dates, so Polars reads only
        # the groups of this month. If we asked for month(ordered_on) == 11, it would read the
        # whole file for each month.
        sales = data.filter(pl.col("ordered_on").is_between(first_day, last_day))

        # The month goes without a leading zero. DuckDB takes month=01 for a text, and month=1 for
        # a number, and with numbers you can write a filter like month <= 6.
        path = table_dir / f"year={first_day.year}" / f"month={first_day.month}" / "data.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)

        # We write to a temporary file, and replace() puts it in its place in a single step. If
        # you query the data while the pipeline runs, you always find complete months.
        unfinished = path.with_suffix(".tmp")
        sales.sink_parquet(unfinished)
        unfinished.replace(path)
        files.append(str(path))

    megabytes = sum(Path(file).stat().st_size for file in files) / 1e6
    report(f"Done! {len(files)} monthly files ({megabytes:,.0f} MB) in {table_dir}.", **kwargs)
    return months.with_columns(pl.Series("file", files))


@test
def test_no_rows_lost(files, *args) -> None:
    """
    Each file has as many rows as its month had in the data.
    """
    wrong = [
        file
        for file, rows in files.select("file", "rows").iter_rows()
        if pl.scan_parquet(file).select(pl.len()).collect().item() != rows
    ]
    assert not wrong, f"These files have missing or extra rows: {wrong}"
