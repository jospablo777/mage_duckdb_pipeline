import datetime as dt
import polars as pl
from utils.progress import report
if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

# The columns of our table, in order, with their types. In a database you would write this in a
# CREATE TABLE statement. We store Parquet files, which don't have one, so we write it here.
TABLE_SCHEMA = {
    # These come from the API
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
    # These are the ones our transformers added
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

# Every type that product_transformations can produce
LIQUOR_TYPES = {
    "Vodka", "Whisky", "Rum", "Schnapps", "Tequila", "Brandy", "Gin", "Mezcal", "Cream", "Other",
}

# The API has sales since 2012
FIRST_DAY = dt.date(2012, 1, 1)


@transformer
def enforce_schema(data, *args, **kwargs):
    """
    Gives the data the columns, the order and the types of our table.

    This is our last check before we store the data. If a column is missing, or if a value doesn't
    fit its type, the pipeline stops here and the files you already have stay as they were. If one
    day the API brings a new column, we leave it out until you add it to TABLE_SCHEMA.

    Args:
        data (pl.LazyFrame): the output from the upstream parent block.

    Returns:
        pl.LazyFrame: the same rows, ready to be stored.
    """
    report(f"Checking the {len(TABLE_SCHEMA)} columns of our table.", **kwargs)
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
    We have no sales from before the data set started, and none from the future.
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
    We only have liquor types that we know. A new one would be missing from the filters and colors
    of a dashboard, and nobody would notice.
    """
    found = output.select(pl.col("liquor_type").unique()).collect().to_series().to_list()
    unknown = set(found) - LIQUOR_TYPES
    assert not unknown, f"Unknown liquor types: {sorted(map(str, unknown))}"
