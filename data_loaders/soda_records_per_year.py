import polars as pl
import requests
from utils.progress import report
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def load_data_from_api(*args, **kwargs):
    """
    Retrieves the number of records per year from the catalog of the Iowa Data Hub.

    In the catalog, each year of sales is a separate data set with a title like "Iowa Liquor
    Sales, 2017", and the catalog says how many rows it has. With one small request we know the
    size of everything, before we download anything.

    Returns:
        records_per_year (pl.DataFrame): one row per year, with its number of records (rows) and
                                         the id of its data set (dataset_id).
    """
    url = 'https://{DOMAIN}/api/v1/datasets/'.format(**kwargs) # DOMAIN is a pipeline variable
    # On a slow day the API takes half a minute to answer, so we give it a whole one. Without a
    # timeout, requests waits forever.
    response = requests.get(url, timeout=60)
    response.raise_for_status()

    records_per_year = (
        pl.from_dicts(
            response.json()["data"],
            schema={"id": pl.Int64, "title": pl.String, "numRows": pl.Int64},
        )
        .select(
            # The catalog has more liquor data sets, like "Past 30 Days" or "Hy-Vee". Their titles
            # don't end in a year, so here they become null, and drop_nulls() removes them.
            pl.col("title").str.extract(r"^Iowa Liquor Sales, (\d{4})$").cast(pl.Int64).alias("year"),
            pl.col("numRows").alias("rows"),
            pl.col("id").alias("dataset_id"),
        )
        .drop_nulls("year")
        .sort("year")
    )

    years, rows = records_per_year.height, records_per_year["rows"].sum()
    report(f"The API has {rows:,} rows in {years} years.", **kwargs)
    return records_per_year


@test
def test_catalog_has_years(output, *args) -> None:
    """
    An empty table would tell the next block that there is nothing to load.
    """
    assert output.height > 0, "The catalog has no yearly liquor sales data sets"


@test
def test_one_data_set_per_year(output, *args) -> None:
    """
    With two data sets for the same year, we would load its invoices twice.
    """
    repeated = output.filter(pl.col("year").is_duplicated())["year"].unique().to_list()
    assert not repeated, f"These years have more than one data set: {repeated}"


@test
def test_every_year_has_rows(output, *args) -> None:
    """
    We decide what to download by comparing row counts, so we need all of them.
    """
    empty = output.filter(pl.col("rows").fill_null(0) == 0)["year"].to_list()
    assert not empty, f"The catalog gives no row count for these years: {empty}"
