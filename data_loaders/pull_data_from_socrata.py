import polars as pl
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed # Concurrency
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock
from tqdm import tqdm # Progress bar
from zipfile import ZipFile
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

# Where the raw data lands: one Parquet file per year, as the API publishes it. A run that fails
# halfway keeps the years it already landed.
RAW_DIR = Path("data/raw")

# Bytes we hold in memory at a time while downloading
CHUNK_SIZE = 1024 * 1024

# Polars uses every core to convert one year. Converting three at once takes the same time and
# almost twice the memory, so the threads take turns.
CONVERSION_TURN = Lock()


def count_rows(path):
    """
    Counts the rows of a Parquet file. Polars finds the number in the metadata of the file.
    """
    return pl.scan_parquet(path).select(pl.len()).collect().item()


def download(url, path):
    """
    Downloads a file in small chunks, so its size doesn't matter to our memory.
    """
    with requests.get(url, stream=True, timeout=(10, 120)) as response:
        response.raise_for_status()
        with path.open("wb") as file:
            for chunk in response.iter_content(CHUNK_SIZE):
                file.write(chunk)


def fetch_year(url, year, rows, schema):
    """
    Downloads the sales of one year and lands them as a Parquet file.

    Args:
        url (str): where to download the year from.
        year (int): the year, for the name of the file.
        rows (int): the number of rows the API announces for the year.
        schema (dict): the name of each column and its Polars data type.

    Returns:
        landed (Path): the path of the Parquet file.
    """
    landed = RAW_DIR / f"iowa_liquor_sales_{year}.parquet"
    if landed.exists() and count_rows(landed) == rows:
        return landed

    # Everything happens in a temporary folder until the year is complete
    with TemporaryDirectory(dir=RAW_DIR) as tmp:
        archive = Path(tmp) / "rows.zip"
        download(url, archive)

        with CONVERSION_TURN:
            # The archive holds the year split into several CSV files
            with ZipFile(archive) as zip_file:
                zip_file.extractall(tmp)
            archive.unlink()

            parquet = Path(tmp) / "rows.parquet"
            pl.scan_csv(f"{tmp}/*.csv", schema=schema).sink_parquet(parquet)

        # A download that was cut short has fewer rows
        fetched = count_rows(parquet)
        if fetched != rows:
            raise ValueError(f"The API announces {rows:,} rows for {year}, but we got {fetched:,}")

        parquet.replace(landed)

    return landed


@data_loader
def load_data_from_api(schema,
                       records_per_year,
                       local_records,
                       *args, **kwargs):
    """
    Pulls from the Iowa Data Hub the years we are missing, or that have changed.

    A year is pending when the API and our local data disagree on its number of rows. That covers
    a first load, the new month of the current year and a year the state corrected by adding or
    removing invoices.

    Args:
        schema (dict): the name of each column and its Polars data type.
        records_per_year (pl.DataFrame): number of records of each year in the API.
        local_records (pl.DataFrame): number of records of each year in our local data.

    Returns:
        pl.LazyFrame: the sales of the pending years. It has no rows when we are up to date.
    """
    pending = (
        records_per_year
        .join(local_records, on="year", how="left", suffix="_in_db")
        .filter(pl.col("rows") != pl.col("rows_in_db").fill_null(0))
        .sort("year")
        .head(kwargs["YEARS_PER_RUN"]) # We limit the years per run so our machine doesn't explode
    )

    if pending.is_empty():
        print("Your local data is up to date.")
        return pl.LazyFrame(schema=schema)

    # Report to the user which years we will be working with
    print("Years to be fetched: {}.".format(", ".join(map(str, pending["year"]))))

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = [
            executor.submit(
                fetch_year,
                url=f"https://{kwargs['DOMAIN']}/api/v1/datasets/{record['dataset_id']}/rows.csv",
                year=record["year"],
                rows=record["rows"],
                schema=schema,
            )
            for record in pending.iter_rows(named=True)
        ]
        # result() raises the error of a failed download, so the run fails where we can see it
        for future in tqdm(as_completed(futures), total=len(futures), desc="Fetching data"):
            future.result()

    return pl.scan_parquet([future.result() for future in futures])


@test
def test_output_is_lazy(output, *args) -> None:
    """
    A LazyFrame keeps the sales on disk until a block needs them.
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
    The date decides the file where we store a sale.
    """
    nulls = output.select(pl.col("ordered_on").null_count()).collect().item()
    assert nulls == 0, f"{nulls:,} rows have no ordered_on"
