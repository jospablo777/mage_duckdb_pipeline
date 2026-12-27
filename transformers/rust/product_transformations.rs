use mage::prelude::*;

/// Bottles of this price or more, in US dollars, are premium
const PREMIUM_PRICE: i32 = 30;

/// Ingests data from the upstream parent block and creates new product related variables.
///
/// The data arrives as a LazyFrame, which is a plan. Here we add our steps to the plan and pass it
/// to the next block. The seven blocks of our chain write one single plan together, and Polars
/// runs it when a block asks for results.
///
/// New variables:
/// - liquor_type (String): classifies the liquor in a category (Whisky, Tequila, ...).
/// - bottle_price (Float64): dollars per bottle.
/// - bottle_size (String): category by bottle size (small, medium, and large).
/// - is_premium (Boolean): if the bottle costs 30 USD or more, we consider it premium.
fn transform(data: LazyFrame) -> Result<LazyFrame> {
    let category_has = |words: &str| col("category_name").str().contains(lit(words), true);

    let data = data
        .with_columns([
            // Categorize liquors. Polars checks the patterns in order and stays with the first one
            // that matches. The \b means "here starts a word". Without it, BUTTERSCOTCH SCHNAPPS
            // would end up as a whisky, because it has SCOTCH inside.
            when(category_has("VODK"))
                .then(lit("Vodka"))
                .when(category_has(r"WHISK|\bSCOTCH|BOURBON"))
                .then(lit("Whisky"))
                .when(category_has("RUM"))
                .then(lit("Rum"))
                .when(category_has("SCHN"))
                .then(lit("Schnapps"))
                .when(category_has("TEQ"))
                .then(lit("Tequila"))
                .when(category_has("BRANDY|BRANDIE"))
                .then(lit("Brandy"))
                .when(category_has("GIN"))
                .then(lit("Gin"))
                .when(category_has("MEZC"))
                .then(lit("Mezcal"))
                .when(category_has("CREAM"))
                .then(lit("Cream"))
                .otherwise(lit("Other"))
                .alias("liquor_type"),
            // Price of a bottle. The API publishes the retail price only for the sales since July
            // 2025. We want to compare all the years, so we compute the price the same way for
            // all. Where there are no bottles there is no price, and we leave a null.
            when(col("sales_bottles").neq(lit(0)))
                .then(col("sales_dollars") / col("sales_bottles"))
                .otherwise(lit(NULL))
                .round(2, RoundMode::HalfToEven)
                .alias("bottle_price"),
            // Bottle size category
            when(col("bottle_volume_ml").lt(lit(500)))
                .then(lit("small"))
                .when(col("bottle_volume_ml").lt(lit(1000)))
                .then(lit("medium"))
                .otherwise(lit("large"))
                .alias("bottle_size"),
        ])
        .with_columns([col("bottle_price")
            .gt_eq(lit(PREMIUM_PRICE))
            .alias("is_premium")]);

    println!("Generating the product-related variables.");
    Ok(data)
}
