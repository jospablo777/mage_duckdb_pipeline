use std::time::{SystemTime, UNIX_EPOCH};

use mage::prelude::*;

/// The columns of our table, in order, with their types. In a database you would write this in a
/// CREATE TABLE statement. We store Parquet files, which don't have one, so we write it here.
const TABLE_SCHEMA: [(&str, DataType); 36] = [
    // These come from the API
    ("invoice_id", DataType::String),
    ("ordered_on", DataType::Date),
    ("store_no", DataType::String),
    ("store_name", DataType::String),
    ("store_address", DataType::String),
    ("store_city", DataType::String),
    ("store_zip_code", DataType::String),
    ("county_fips_code", DataType::String),
    ("county_name", DataType::String),
    ("category_code", DataType::String),
    ("category_name", DataType::String),
    ("vendor_number", DataType::String),
    ("vendor_name", DataType::String),
    ("item_no", DataType::String),
    ("im_desc", DataType::String),
    ("pack", DataType::Int32),
    ("bottle_volume_ml", DataType::Float64),
    ("state_bottle_cost", DataType::Float64),
    ("state_bottle_retail", DataType::Float64),
    ("sales_bottles", DataType::Int32),
    ("sales_dollars", DataType::Float64),
    ("sales_liters", DataType::Float64),
    ("sales_gallons", DataType::Float64),
    // These are the ones our transformers added
    ("liquor_type", DataType::String),
    ("bottle_price", DataType::Float64),
    ("is_premium", DataType::Boolean),
    ("bottle_size", DataType::String),
    ("gov_profit_margin", DataType::Float64),
    ("gov_retail_markup_percentage", DataType::Float64),
    ("price_per_liter", DataType::Float64),
    ("price_per_gallon", DataType::Float64),
    ("total_volume_ordered_L", DataType::Float64),
    ("volume_to_revenue_ratio", DataType::Float64),
    ("week_day", DataType::Int8),
    ("is_weekend", DataType::Boolean),
    ("quarter", DataType::Int8),
];

/// Every type that product_transformations can produce
const LIQUOR_TYPES: [&str; 10] = [
    "Vodka", "Whisky", "Rum", "Schnapps", "Tequila", "Brandy", "Gin", "Mezcal", "Cream", "Other",
];

/// The API has sales since 2012
const FIRST_YEAR: i32 = 2012;

/// The rules of our data. Each expression counts the rows that break a rule, so all the counts have
/// to be zero.
fn rules() -> Result<Vec<(&'static str, Expr)>> {
    // Rust gives us the seconds since January 1, 1970, and Polars stores a date as the days since
    // that same day. A day has 86,400 seconds.
    let today = i32::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() / 86_400)?;

    // A row has an unknown type when it is different from all the types in our list. We could write
    // it in one line with is_in(), but we measured it: the streaming engine of Polars runs is_in()
    // as a separate step, keeps the other columns waiting in RAM, and the whole query goes from
    // 0.3 GB to 4 GB.
    let unknown_type = LIQUOR_TYPES.iter().fold(lit(true), |unknown, name| {
        unknown.and(col("liquor_type").neq(lit(*name)))
    });

    Ok(vec![
        // Every sale belongs to an invoice
        ("rows without invoice_id", col("invoice_id").null_count()),
        // The date decides in which monthly file we store a sale, so we can't miss any
        ("rows without ordered_on", col("ordered_on").null_count()),
        // We have no sales from before the data set started, and none from the future
        (
            "rows with a date before the first year",
            col("ordered_on").dt().year().lt(lit(FIRST_YEAR)).sum(),
        ),
        (
            "rows with a date in the future",
            col("ordered_on").gt(lit(today).cast(DataType::Date)).sum(),
        ),
        (
            "rows with a week_day outside 1 to 7",
            outside("week_day", 1, 7),
        ),
        (
            "rows with a quarter outside 1 to 4",
            outside("quarter", 1, 4),
        ),
        // A new type would be missing from the filters and colors of a dashboard, and nobody would
        // notice
        ("rows with an unknown liquor_type", unknown_type.sum()),
        // BUTTERSCOTCH SCHNAPPS has the word SCOTCH in it, and it isn't a whisky
        (
            "rows of butterscotch schnapps in another liquor_type",
            col("category_name")
                .str()
                .contains(lit("BUTTERSCOTCH"), true)
                .and(col("liquor_type").neq(lit("Schnapps")))
                .sum(),
        ),
        // When a store returns bottles, both the dollars and the bottles are negative, so the price
        // of a bottle is still positive
        (
            "rows with a negative bottle_price",
            col("bottle_price").lt(lit(0)).sum(),
        ),
        // We didn't divide by zero in any row
        (
            "rows with an infinite markup",
            col("gov_retail_markup_percentage").is_infinite().sum(),
        ),
        (
            "rows with an infinite price_per_liter",
            col("price_per_liter").is_infinite().sum(),
        ),
        (
            "rows with an infinite volume_to_revenue_ratio",
            col("volume_to_revenue_ratio").is_infinite().sum(),
        ),
        // Our liters are close to the ones the API publishes. We accept a difference of 5 % in the
        // total, enough for the months that lost their decimals. Without rows, 0 / 0 gives NaN.
        (
            "total of liters too far from the API",
            (col("sales_liters").sum() / col("total_volume_ordered_L").sum() - lit(1))
                .abs()
                .fill_nan(lit(0))
                .gt(lit(0.05)),
        ),
    ])
}

/// Counts the rows whose value is not between two limits.
fn outside(name: &str, first: i32, last: i32) -> Expr {
    col(name).lt(lit(first)).or(col(name).gt(lit(last))).sum()
}

/// Gives the data the columns, the order and the types of our table, and checks our rules.
///
/// This is our last check before we store the data. If a column is missing, if a value doesn't fit
/// its type or if a row breaks a rule, the pipeline stops here and the files you already have stay
/// as they were. If one day the API brings a new column, we leave it out until you add it to
/// TABLE_SCHEMA.
///
/// The Python pipeline checks each rule in a separate @test. Rust blocks can have tests too, but
/// MageML gives them the complete output in RAM, and ours has 35 million rows. So we check all the
/// rules with a single query, which reads the data in batches.
fn transform(data: LazyFrame) -> Result<LazyFrame> {
    println!("Checking the {} columns of our table.", TABLE_SCHEMA.len());
    let data = data.select(TABLE_SCHEMA.map(|(name, dtype)| col(name).strict_cast(dtype)));

    let counts: Vec<Expr> = rules()?
        .into_iter()
        .map(|(rule, count)| count.cast(DataType::Int64).alias(rule))
        .collect();
    let counts = data
        .clone()
        .select(counts)
        .collect_with_engine(Engine::Streaming)
        .context("Checking the rules")?
        .unwrap_single();

    // We collect all the broken rules before we stop, so you see every problem at once
    let mut broken = Vec::new();
    for rule in counts.columns() {
        let count = rule.i64()?.get(0).unwrap_or(0);
        if count > 0 {
            broken.push(format!("{count} {}", rule.name()));
        }
    }
    ensure!(
        broken.is_empty(),
        "The data breaks our rules: {}",
        broken.join("; ")
    );

    println!(
        "{} rules checked, and all the rows follow them.",
        counts.width()
    );
    Ok(data)
}
