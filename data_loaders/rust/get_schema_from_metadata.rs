use std::time::Duration;

use mage::prelude::*;
use reqwest::blocking::Client;
use serde::Deserialize;

/// The columns our transformers work with. If Iowa renames one of them, we want to find out here,
/// before we download 7 GB.
const REQUIRED_COLUMNS: [&str; 9] = [
    "invoice_id",
    "ordered_on",
    "category_name",
    "bottle_volume_ml",
    "state_bottle_cost",
    "state_bottle_retail",
    "sales_bottles",
    "sales_dollars",
    "sales_liters",
];

/// A column, as the API describes it. The API sends more fields, and serde, the library that reads
/// the JSON, ignores the ones we don't list here.
#[derive(Deserialize)]
struct ApiColumn {
    name: String,
    #[serde(rename = "type")]
    api_type: String,
}

/// The API has its own names for the data types. Here we translate them to Polars. If one day the
/// API brings a type we don't know, we read that column as text: any value can be read as text.
fn polars_type(api_type: &str) -> DataType {
    match api_type {
        "INTEGER" => DataType::Int64,
        "FLOAT" => DataType::Float64,
        "DATE" => DataType::Date,
        _ => DataType::String,
    }
}

/// Loads the schema of the data set from the Iowa Data Hub API.
///
/// With the schema at hand, Polars doesn't have to guess the types of the columns. A guess can go
/// wrong: the vendor number 065 would lose its zero if we read it as a number.
///
/// Rust blocks give tables to each other. The Python version of this block returns a dictionary,
/// and here we return a table without rows that has the columns and types of the files.
fn load_data(vars: Vars) -> Result<DataFrame> {
    // DOMAIN and DATASET_ID are pipeline variables
    let domain: String = vars.get("DOMAIN")?;
    let dataset_id: i64 = vars.get("DATASET_ID")?;
    let url = format!("https://{domain}/api/v1/datasets/{dataset_id}/columns.json");

    // On a slow day the API takes half a minute to answer, and reqwest gives up after 30 seconds if
    // we don't say anything. We give it a whole minute.
    let columns: Vec<ApiColumn> = Client::builder()
        .timeout(Duration::from_secs(60))
        .build()?
        .get(url)
        .send()?
        .error_for_status()?
        .json()?;

    let schema: Schema = columns
        .into_iter()
        .map(|column| Field::new(column.name.into(), polars_type(&column.api_type)))
        .collect();

    println!("The data set has {} columns.", schema.len());
    Ok(DataFrame::empty_with_schema(&schema))
}

/// The API still publishes the columns our transformers work with.
fn test_required_columns(output: &DataFrame) -> Result<()> {
    let missing: Vec<&str> = REQUIRED_COLUMNS
        .into_iter()
        .filter(|name| !output.schema().contains(name))
        .collect();
    ensure!(
        missing.is_empty(),
        "The API no longer publishes these columns: {missing:?}"
    );
    Ok(())
}
