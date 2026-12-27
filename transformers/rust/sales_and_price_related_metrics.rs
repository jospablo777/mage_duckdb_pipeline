use mage::prelude::*;

const ML_PER_LITER: f64 = 1000.0;
const ML_PER_GALLON: f64 = 3785.411784;

/// Ingests data from the upstream parent block and creates new 'price and sales' related variables.
///
/// The first two need the price the state pays and the price it charges. The API publishes both
/// only for the sales since July 2025, so you will find nulls before that date.
///
/// New variables:
/// - gov_profit_margin (Float64): captures the per-bottle profitability for the government.
/// - gov_retail_markup_percentage (Float64): the same profitability as a percentage of the cost.
/// - price_per_liter (Float64): price in dollars per liter of the product in the given presentation.
/// - price_per_gallon (Float64): price in dollars per gallon of the product in the given presentation.
fn transform(data: LazyFrame) -> Result<LazyFrame> {
    // In Rust, when we use a value we give it away, and we can't use it a second time. These small
    // functions give us a new expression each time we need one.
    let cost = || col("state_bottle_cost");
    let margin = || col("state_bottle_retail") - cost();
    let price = || col("bottle_price");
    let volume = || col("bottle_volume_ml");

    // A few products have a volume or a cost of zero. If we divide by zero we get infinity, and a
    // single infinite value ruins the average of the whole column. We leave a null in those rows.
    let data = data.with_columns([
        // Government profit margin
        margin().alias("gov_profit_margin"),
        // Retail markup (Gov)
        when(cost().gt(lit(0)))
            .then(margin() / cost() * lit(100))
            .otherwise(lit(NULL))
            .alias("gov_retail_markup_percentage"),
        // Price per liter
        when(volume().gt(lit(0)))
            .then(price() / (volume() / lit(ML_PER_LITER)))
            .otherwise(lit(NULL))
            .alias("price_per_liter"),
        // Price per gallon
        when(volume().gt(lit(0)))
            .then(price() / (volume() / lit(ML_PER_GALLON)))
            .otherwise(lit(NULL))
            .alias("price_per_gallon"),
    ]);

    println!("Computing the sales and price related metrics.");
    Ok(data)
}
