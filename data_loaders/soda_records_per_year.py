import polars as pl
import requests
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def load_data_from_api(*args, **kwargs):
    """
    Retrieves the number of records per year from the catalog of the Iowa Data Hub.

    Each year of sales is a data set of its own in the catalog, titled "Iowa Liquor Sales, 2017",
    and the catalog says how many rows it has. One small request tells us the size of everything.

    Returns:
        records_per_year (pl.DataFrame): one row per year, with its number of records (rows) and
                                         the id of its data set (dataset_id).
    """
    url = 'https://{DOMAIN}/api/v1/datasets/'.format(**kwargs) # DOMAIN is a pipeline variable
    response = requests.get(url, timeout=60)
    response.raise_for_status()

    return (
        pl.from_dicts(
            response.json()["data"],
            schema={"id": pl.Int64, "title": pl.String, "numRows": pl.Int64},
        )
        .select(
            # Titles without a year at the end ("Past 30 Days", "Hy-Vee") become null
            pl.col("title").str.extract(r"^Iowa Liquor Sales, (\d{4})$").cast(pl.Int64).alias("year"),
            pl.col("numRows").alias("rows"),
            pl.col("id").alias("dataset_id"),
        )
        .drop_nulls("year")
        .sort("year")
    )


@test
def test_catalog_has_years(output, *args) -> None:
    """
    An empty table would look like "nothing to load" to the next block.
    """
    assert output.height > 0, "The catalog has no yearly liquor sales data sets"


@test
def test_one_data_set_per_year(output, *args) -> None:
    """
    Two data sets for the same year would load its invoices twice.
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
