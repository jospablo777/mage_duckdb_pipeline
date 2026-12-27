import polars as pl
from utils.progress import report
if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

ML_PER_LITER = 1000
ML_PER_GALLON = 3785.411784


@transformer
def transform_price_and_sales(data, *args, **kwargs):
    """
    Ingests data from the upstream parent block and creates new 'price and sales' related variables.

    The first two need the price the state pays and the price it charges. The API publishes both
    only for the sales since July 2025, so you will find nulls before that date.

    New variables:
        gov_profit_margin (Float64): captures the per-bottle profitability for the government.
        gov_retail_markup_percentage (Float64): the same profitability as a percentage of the cost.
        price_per_liter (Float64): price in dollars per liter of the product in the given presentation.
        price_per_gallon (Float64): price in dollars per gallon of the product in the given presentation.

    Args:
        data (pl.LazyFrame): the output from the upstream parent block.

    Returns:
        pl.LazyFrame: the same rows, with the new variables added.
    """
    cost = pl.col("state_bottle_cost")
    margin = pl.col("state_bottle_retail") - cost
    price = pl.col("bottle_price")
    volume = pl.col("bottle_volume_ml")

    # A few products have a volume or a cost of zero. If we divide by zero we get infinity, and a
    # single infinite value ruins the average of the whole column. We leave a null in those rows.
    data = data.with_columns(
        # Government profit margin
        margin.alias("gov_profit_margin"),
        # Retail markup (Gov)
        pl.when(cost > 0).then(margin / cost * 100).alias("gov_retail_markup_percentage"),
        # Price per liter
        pl.when(volume > 0).then(price / (volume / ML_PER_LITER)).alias("price_per_liter"),
        # Price per gallon
        pl.when(volume > 0).then(price / (volume / ML_PER_GALLON)).alias("price_per_gallon"),
    )

    report("Computing the sales and price related metrics.", **kwargs)
    return data


@test
def test_gov_profit_margin_col(output, *args) -> None:
    """
    The new gov_profit_margin column is a decimal number.
    """
    dtype = output.collect_schema()["gov_profit_margin"]
    assert dtype == pl.Float64, f"gov_profit_margin should be Float64, got {dtype}"


@test
def test_price_per_gallon_col(output, *args) -> None:
    """
    The new price_per_gallon column is a decimal number.
    """
    dtype = output.collect_schema()["price_per_gallon"]
    assert dtype == pl.Float64, f"price_per_gallon should be Float64, got {dtype}"


@test
def test_markup_is_finite(output, *args) -> None:
    """
    We didn't divide by a cost of zero in any row.
    """
    infinite = output.select(pl.col("gov_retail_markup_percentage").is_infinite().sum()).collect().item()
    assert infinite == 0, f"{infinite:,} rows have an infinite markup"


@test
def test_price_per_liter_is_finite(output, *args) -> None:
    """
    We didn't divide by a volume of zero in any row.
    """
    infinite = output.select(pl.col("price_per_liter").is_infinite().sum()).collect().item()
    assert infinite == 0, f"{infinite:,} rows have an infinite price per liter"
