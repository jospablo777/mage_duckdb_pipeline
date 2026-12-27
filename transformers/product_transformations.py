import polars as pl
from utils.progress import report
if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

# Bottles of this price or more, in US dollars, are premium
PREMIUM_PRICE = 30


@transformer
def transform(data, *args, **kwargs):
    """
    Ingests data from the upstream parent block and creates new product related variables.

    The data arrives as a LazyFrame, which is a plan. Here we add our steps to the plan, and Polars
    runs it when MageML stores the output of the block, with a batch of rows at a time.

    New variables:
        liquor_type (String): classifies the liquor in a category (Whisky, Tequila, ...).
        bottle_price (Float64): dollars per bottle.
        bottle_size (String): category by bottle size (small, medium, and large).
        is_premium (Boolean): if the bottle costs 30 USD or more, we consider it premium.

    Args:
        data (pl.LazyFrame): the output from the upstream parent block.

    Returns:
        pl.LazyFrame: the same rows, with the new variables added.
    """
    category = pl.col("category_name").str

    data = data.with_columns(
        # Categorize liquors. Polars checks the patterns in order and stays with the first one
        # that matches. The \b means "here starts a word". Without it, BUTTERSCOTCH SCHNAPPS would
        # end up as a whisky, because it has SCOTCH inside.
        pl.when(category.contains("VODK")).then(pl.lit("Vodka"))
        .when(category.contains(r"WHISK|\bSCOTCH|BOURBON")).then(pl.lit("Whisky"))
        .when(category.contains("RUM")).then(pl.lit("Rum"))
        .when(category.contains("SCHN")).then(pl.lit("Schnapps"))
        .when(category.contains("TEQ")).then(pl.lit("Tequila"))
        .when(category.contains("BRANDY|BRANDIE")).then(pl.lit("Brandy"))
        .when(category.contains("GIN")).then(pl.lit("Gin"))
        .when(category.contains("MEZC")).then(pl.lit("Mezcal"))
        .when(category.contains("CREAM")).then(pl.lit("Cream"))
        .otherwise(pl.lit("Other"))
        .alias("liquor_type"),
        # Price of a bottle. The API publishes the retail price only for the sales since July
        # 2025. We want to compare all the years, so we compute the price the same way for all.
        # Where there are no bottles there is no price: when() without otherwise() gives a null.
        pl.when(pl.col("sales_bottles") != 0)
        .then(pl.col("sales_dollars") / pl.col("sales_bottles"))
        .round(2)
        .alias("bottle_price"),
        # Bottle size category
        pl.when(pl.col("bottle_volume_ml") < 500).then(pl.lit("small"))
        .when(pl.col("bottle_volume_ml") < 1000).then(pl.lit("medium"))
        .otherwise(pl.lit("large"))
        .alias("bottle_size"),
    ).with_columns(
        (pl.col("bottle_price") >= PREMIUM_PRICE).alias("is_premium"),
    )

    report("Generating the product-related variables.", **kwargs)
    return data


@test
def test_liquor_type_col(output, *args) -> None:
    """
    The new liquor_type column is text.
    """
    dtype = output.collect_schema()["liquor_type"]
    assert dtype == pl.String, f"liquor_type should be String, got {dtype}"


@test
def test_bottle_price_col(output, *args) -> None:
    """
    The new bottle_price column is a decimal number.
    """
    dtype = output.collect_schema()["bottle_price"]
    assert dtype == pl.Float64, f"bottle_price should be Float64, got {dtype}"


@test
def test_bottle_size_col(output, *args) -> None:
    """
    The new bottle_size column is text.
    """
    dtype = output.collect_schema()["bottle_size"]
    assert dtype == pl.String, f"bottle_size should be String, got {dtype}"


@test
def test_is_premium_col(output, *args) -> None:
    """
    The new is_premium column is true or false.
    """
    dtype = output.collect_schema()["is_premium"]
    assert dtype == pl.Boolean, f"is_premium should be Boolean, got {dtype}"


@test
def test_butterscotch_is_not_scotch(output, *args) -> None:
    """
    BUTTERSCOTCH SCHNAPPS has the word SCOTCH in it, and it isn't a whisky.
    """
    wrong = (
        output
        .filter(
            pl.col("category_name").str.contains("BUTTERSCOTCH"),
            pl.col("liquor_type") != "Schnapps",
        )
        .select(pl.len())
        .collect()
        .item()
    )
    assert wrong == 0, f"{wrong:,} rows of butterscotch schnapps are in another liquor type"


@test
def test_bottle_price_not_negative(output, *args) -> None:
    """
    Returns have negative dollars and negative bottles, so their price is still positive.
    """
    lowest = output.select(pl.col("bottle_price").min()).collect().item()
    assert lowest is None or lowest >= 0, f"The lowest bottle price is {lowest}"
