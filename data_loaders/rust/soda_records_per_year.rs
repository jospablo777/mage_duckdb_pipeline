use std::time::Duration;

use mage::prelude::*;
use reqwest::blocking::Client;
use serde::Deserialize;

/// The list of data sets, as the API sends it.
#[derive(Deserialize)]
struct Catalog {
    data: Vec<Dataset>,
}

#[derive(Deserialize)]
struct Dataset {
    id: i64,
    title: String,
    /// It is an Option because some data sets have no row count
    #[serde(rename = "numRows")]
    rows: Option<i64>,
}

/// Takes the year out of a title like "Iowa Liquor Sales, 2017". The catalog has more liquor data
/// sets, like "Past 30 Days" or "Hy-Vee". Their titles don't end in a year, so they give None.
fn year_of(title: &str) -> Option<i64> {
    title.strip_prefix("Iowa Liquor Sales, ")?.parse().ok()
}

/// Retrieves the number of records per year from the catalog of the Iowa Data Hub.
///
/// In the catalog, each year of sales is a separate data set, and the catalog says how many rows
/// it has. With one small request we know the size of everything, before we download anything.
///
/// Returns one row per year, with its number of records (rows) and the id of its data set
/// (dataset_id).
fn load_data(vars: Vars) -> Result<DataFrame> {
    let domain: String = vars.get("DOMAIN")?;
    let url = format!("https://{domain}/api/v1/datasets/");

    // On a slow day the API takes half a minute to answer, and reqwest gives up after 30 seconds if
    // we don't say anything. We give it a whole minute.
    let catalog: Catalog = Client::builder()
        .timeout(Duration::from_secs(60))
        .build()?
        .get(url)
        .send()?
        .error_for_status()?
        .json()?;

    let mut years = Vec::new();
    let mut rows = Vec::new();
    let mut ids = Vec::new();
    for dataset in catalog.data {
        if let Some(year) = year_of(&dataset.title) {
            years.push(year);
            rows.push(dataset.rows);
            ids.push(dataset.id);
        }
    }

    let total: i64 = rows.iter().flatten().sum();
    println!("The API has {total} rows in {} years.", years.len());
    Ok(df!("year" => years, "rows" => rows, "dataset_id" => ids)?
        .sort(["year"], SortMultipleOptions::default())?)
}

/// An empty table would tell the next block that there is nothing to load.
fn test_catalog_has_years(output: &DataFrame) -> Result<()> {
    ensure!(
        output.height() > 0,
        "The catalog has no yearly liquor sales data sets"
    );
    Ok(())
}

/// With two data sets for the same year, we would load its invoices twice.
fn test_one_data_set_per_year(output: &DataFrame) -> Result<()> {
    let repeated = output.height() - output.column("year")?.n_unique()?;
    ensure!(
        repeated == 0,
        "{repeated} years have more than one data set"
    );
    Ok(())
}

/// We decide what to download by comparing row counts, so we need all of them.
fn test_every_year_has_rows(output: &DataFrame) -> Result<()> {
    let empty = output
        .column("rows")?
        .i64()?
        .iter()
        .filter(|rows| rows.unwrap_or(0) == 0)
        .count();
    ensure!(
        empty == 0,
        "The catalog gives no row count for {empty} years"
    );
    Ok(())
}
