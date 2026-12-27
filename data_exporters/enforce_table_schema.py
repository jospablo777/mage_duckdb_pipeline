import datetime as dt
import polars as pl
if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

# The columns of our table, in order, with their types. In a database this would be the
# CREATE TABLE statement. Parquet files have no such thing, so we keep it here.
TABLE_SCHEMA = {
    # As published by the API
    "invoice_id": pl.String,
    "ordered_on": pl.Date,
    "store_no": pl.String,
    "store_name": pl.String,
    "store_address": pl.String,
    "store_city": pl.String,
    "store_zip_code": pl.String,
    "county_fips_code": pl.String,
    "county_name": pl.String,
    "category_code": pl.String,
    "category_name": pl.String,
    "vendor_number": pl.String,
    "vendor_name": pl.String,
    "item_no": pl.String,
    "im_desc": pl.String,
    "pack": pl.Int32,
    "bottle_volume_ml": pl.Float64,
    "state_bottle_cost": pl.Float64,
    "state_bottle_retail": pl.Float64,
    "sales_bottles": pl.Int32,
    "sales_dollars": pl.Float64,
    "sales_liters": pl.Float64,
    "sales_gallons": pl.Float64,
    # Added by our transformers
    "liquor_type": pl.String,
    "bottle_price": pl.Float64,
    "is_premium": pl.Boolean,
    "bottle_size": pl.String,
    "gov_profit_margin": pl.Float64,
    "gov_retail_markup_percentage": pl.Float64,
    "price_per_liter": pl.Float64,
    "price_per_gallon": pl.Float64,
    "total_volume_ordered_L": pl.Float64,
    "volume_to_revenue_ratio": pl.Float64,
    "week_day": pl.Int8,
    "is_weekend": pl.Boolean,
    "quarter": pl.Int8,
}

LIQUOR_TYPES = {
    "Vodka", "Whisky", "Rum", "Schnapps", "Tequila", "Brandy", "Gin", "Mezcal", "Cream", "Other",
}

# The first year with sales in the API
FIRST_DAY = dt.date(2012, 1, 1)


@data_exporter
def enforce_schema(data, *args, **kwargs):
    """
    Gives the data the columns, the order and the types of our table.

    A missing column, or a value that doesn't fit its type, stops the pipeline before we write
    anything. A new column in the API is left out until we add it to TABLE_SCHEMA.

    Args:
        data (pl.LazyFrame): the output from the upstream parent block.

    Returns:
        pl.LazyFrame: the same rows, ready to be stored.
    """
    return data.select(
        pl.col(name).cast(dtype) for name, dtype in TABLE_SCHEMA.items()
    )


@test
def test_schema(output, *args) -> None:
    """
    The data has the columns of our table, in the same order and with the same types.
    """
    assert output.collect_schema() == pl.Schema(TABLE_SCHEMA), "The schema is not the one in TABLE_SCHEMA"


@test
def test_dates_are_possible(output, *args) -> None:
    """
    There are no sales before the first year of the data set, and none from the future.
    """
    today = dt.date.today()
    wrong = (
        output
        .select((~pl.col("ordered_on").is_between(FIRST_DAY, today)).sum())
        .collect()
        .item()
    )
    assert wrong == 0, f"{wrong:,} rows have a date before {FIRST_DAY} or after {today}"


@test
def test_liquor_types_are_known(output, *args) -> None:
    """
    The liquor types are the ones our dashboards expect.
    """
    found = output.select(pl.col("liquor_type").unique()).collect().to_series().to_list()
    unknown = set(found) - LIQUOR_TYPES
    assert not unknown, f"Unknown liquor types: {sorted(map(str, unknown))}"
