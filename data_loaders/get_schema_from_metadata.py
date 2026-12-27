import polars as pl
import requests
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

# Map API data types to Polars types
HUB_TO_POLARS = {
    "STRING": pl.String,
    "INTEGER": pl.Int64,
    "FLOAT": pl.Float64,
    "DATE": pl.Date,
}

# Columns our transformers need. If Iowa renames one, we want to know before downloading
# gigabytes of data.
REQUIRED_COLUMNS = {
    "invoice_id", "ordered_on", "category_name", "bottle_volume_ml", "state_bottle_cost",
    "state_bottle_retail", "sales_bottles", "sales_dollars", "sales_liters",
}


# Loads the schema (i.e., types) of our data set
@data_loader
def load_data_schema_from_api(*args, **kwargs):
    """
    Loads the schema of the data set from the Iowa Data Hub API.

    Types we don't know are read as text, which never fails.

    Returns:
        schema (dict): the name of each column (str) and its Polars data type, in the order
                       in which the columns appear in the files.
    """
    # DOMAIN and DATASET_ID are pipeline variables
    url = 'https://{DOMAIN}/api/v1/datasets/{DATASET_ID}/columns.json'.format(**kwargs)
    response = requests.get(url, timeout=60)
    response.raise_for_status()

    return {
        column["name"]: HUB_TO_POLARS.get(column["type"], pl.String)
        for column in response.json()
    }


@test
def test_schema_is_a_dictionary(schema, *args) -> None:
    """
    The next block reads the columns by name, so it needs a dictionary.
    """
    assert isinstance(schema, dict), f"Expected a dictionary, got {type(schema).__name__}"


@test
def test_required_columns(schema, *args) -> None:
    """
    The API still publishes the columns our transformers use.
    """
    missing = REQUIRED_COLUMNS - set(schema)
    assert not missing, f"The API no longer publishes these columns: {sorted(missing)}"
