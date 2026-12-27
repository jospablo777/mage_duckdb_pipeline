import polars as pl
import requests
import shutil
from concurrent.futures import ThreadPoolExecutor, as_completed # Concurrency
from pathlib import Path
from threading import Lock
from utils.progress import report, rows_bars
from zipfile import ZipFile
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

# The raw data lands here, one Parquet file per year. If something interrupts your run (the
# Wi-Fi, a closed laptop, it happens to all of us), the years that already landed stay here, and
# the next run continues from them.
RAW_DIR = Path("data/raw")

# A year is almost 500 MB. We download it in chunks of 1 MB, so that is all the RAM it needs.
CHUNK_SIZE = 1024 * 1024

# Our computer spends the download waiting, so we can wait for three years at once. How much time
# you gain depends on your internet connection. Ours has around 90 Mbps, and one download is
# enough to fill them. If yours is faster, you will notice the difference.
DOWNLOADS_AT_A_TIME = 3

# Converting a year is the opposite: Polars keeps all your cores busy. Three conversions at once
# would take the same time and almost twice the RAM, so our threads take turns.
CONVERSION_TURN = Lock()

MILLION = 1_000_000


def count_rows(path):
    """
    Counts the rows of a Parquet file. The number is written in the metadata of the file, so
    Polars doesn't have to read the data.
    """
    return pl.scan_parquet(path).select(pl.len()).collect().item()


def raw_file(year):
    """
    The file where the raw data of a year lands.
    """
    return RAW_DIR / f"iowa_liquor_sales_{year}.parquet"


def has_landed(year, rows):
    """
    Tells if we already have the raw data of a year, with all the rows the API announces.
    """
    return raw_file(year).exists() and count_rows(raw_file(year)) == rows


def download(url, path, on_rows):
    """
    Downloads a file chunk by chunk, and tells on_rows() how many rows came in each chunk.

    The API doesn't say how many bytes a file has, but it does say how many rows. In a CSV file
    each row is a line, so we count the line breaks to know how much is left.
    """
    # We give up if the API takes more than 10 seconds to connect, or if it sends nothing for 2
    # minutes. Without a timeout, a lost connection would leave us waiting forever.
    with requests.get(url, stream=True, timeout=(10, 120)) as response:
        response.raise_for_status()
        with path.open("wb") as file:
            for chunk in response.iter_content(CHUNK_SIZE):
                file.write(chunk)
                on_rows(chunk.count(b"\n"))


def fetch_year(year, rows, url, schema, bars, all_years):
    """
    Downloads the sales of one year and lands them as a Parquet file.

    Args:
        year (int): the year, for the name of the file.
        rows (int): the number of rows the API announces for the year.
        url (str): where to download the year from.
        schema (dict): the name of each column and its Polars data type.
        bars (rich.progress.Progress): the progress bars in the terminal.
        all_years: the bar that adds up all the years.
    """
    # We work in a separate folder until the year is complete. If a run stops in the middle, the
    # folder stays there with half a year in it, so we start again with a clean one.
    unfinished = RAW_DIR / f"unfinished_{year}"
    shutil.rmtree(unfinished, ignore_errors=True)
    unfinished.mkdir()

    bar = bars.add_task(f"{year} downloading", total=rows / MILLION)

    def show_rows(new_rows):
        bars.advance(bar, new_rows / MILLION)
        bars.advance(all_years, new_rows / MILLION)

    archive = unfinished / "rows.zip"
    download(url, archive, on_rows=show_rows)

    parquet = unfinished / "rows.parquet"
    bars.update(bar, description=f"{year} converting ")
    with CONVERSION_TURN:
        # Inside the archive, the year is split into several CSV files. Polars reads them as one.
        with ZipFile(archive) as zip_file:
            zip_file.extractall(unfinished)
        archive.unlink()
        pl.scan_csv(unfinished / "*.csv", schema=schema).sink_parquet(parquet)

    # A connection that breaks early can look like a download that ended well, so we compare the
    # number of rows before we trust the file.
    fetched = count_rows(parquet)
    if fetched != rows:
        raise ValueError(f"The API announces {rows:,} rows for {year}, but we got {fetched:,}")

    parquet.replace(raw_file(year))
    shutil.rmtree(unfinished)
    bars.remove_task(bar)
    print(f"{year}: {rows:,} rows landed.")


@data_loader
def load_data_from_api(schema,
                       records_per_year,
                       local_records,
                       *args, **kwargs):
    """
    Pulls from the Iowa Data Hub the years we are missing, or that have changed.

    To know which ones, we compare how many rows each year has in the API and in our local data.
    If the numbers are different, we fetch the year again. This simple rule covers a first load,
    a load that was interrupted, the new month Iowa publishes for the current year, and a year in
    which they added or removed invoices.

    Args:
        schema (dict): the name of each column and its Polars data type.
        records_per_year (pl.DataFrame): number of records of each year in the API.
        local_records (pl.DataFrame): number of records of each year in our local data.

    Returns:
        pl.LazyFrame: the sales of the years we fetched. It has no rows when we are up to date.
    """
    pending = (
        records_per_year
        .join(local_records, on="year", how="left", suffix="_in_db")
        .filter(pl.col("rows") != pl.col("rows_in_db").fill_null(0))
        .sort("year")
        # By default we take every year. If you only want to try the pipeline, take one or two:
        # --var YEARS_PER_RUN=1
        .head(kwargs["YEARS_PER_RUN"])
        .select(
            "year",
            "rows",
            pl.format(
                "https://{}/api/v1/datasets/{}/rows.csv", pl.lit(kwargs["DOMAIN"]), "dataset_id"
            ).alias("url"),
        )
    )

    if pending.is_empty():
        report("Your local data is up to date.", **kwargs)
        return pl.LazyFrame(schema=schema)

    # Report to the user which years we will be working with
    report("Years to be fetched: {}.".format(", ".join(map(str, pending["year"]))), **kwargs)

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    to_download = [
        record
        for record in pending.iter_rows(named=True)
        if not has_landed(record["year"], record["rows"])
    ]
    if len(to_download) < pending.height:
        landed = pending.height - len(to_download)
        report(f"{landed} of them landed in an earlier run, so we don't download them again.", **kwargs)

    if to_download:
        with rows_bars() as bars, ThreadPoolExecutor(DOWNLOADS_AT_A_TIME) as executor:
            rows = sum(record["rows"] for record in to_download)
            all_years = bars.add_task("All the years   ", total=rows / MILLION)
            downloads = [
                executor.submit(fetch_year, **record, schema=schema, bars=bars, all_years=all_years)
                for record in to_download
            ]
            # If a year failed in its thread, result() raises the error here. Then MageML waits a
            # bit and runs this block again, as the retry_config of the block says.
            for finished in as_completed(downloads):
                finished.result()

    return pl.scan_parquet([raw_file(year) for year in pending["year"]])


@test
def test_output_is_lazy(output, *args) -> None:
    """
    A LazyFrame is a plan. The sales stay on disk until a block needs them.
    """
    assert isinstance(output, pl.LazyFrame), f"Expected a LazyFrame, got {type(output).__name__}"


@test
def test_invoice_id_not_null(output, *args) -> None:
    """
    Every sale belongs to an invoice.
    """
    nulls = output.select(pl.col("invoice_id").null_count()).collect().item()
    assert nulls == 0, f"{nulls:,} rows have no invoice_id"


@test
def test_ordered_on_not_null(output, *args) -> None:
    """
    The date decides in which monthly file we store a sale, so we can't miss any.
    """
    nulls = output.select(pl.col("ordered_on").null_count()).collect().item()
    assert nulls == 0, f"{nulls:,} rows have no ordered_on"
