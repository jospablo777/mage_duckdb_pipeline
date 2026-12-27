import polars as pl
import requests
from utils.progress import report
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

# The API has its own names for the data types. Here we translate them to Polars.
HUB_TO_POLARS = {
    "STRING": pl.String,
    "INTEGER": pl.Int64,
    "FLOAT": pl.Float64,
    "DATE": pl.Date,
}

# The columns our transformers work with. If Iowa renames one of them, we want to find out here,
# before we download 7 GB.
REQUIRED_COLUMNS = {
    "invoice_id", "ordered_on", "category_name", "bottle_volume_ml", "state_bottle_cost",
    "state_bottle_retail", "sales_bottles", "sales_dollars", "sales_liters",
}


# Loads the schema (i.e., types) of our data set
@data_loader
def load_data_schema_from_api(*args, **kwargs):
    """
    Loads the schema of the data set from the Iowa Data Hub API.

    With the schema at hand, Polars doesn't have to guess the types of the columns. A guess can go
    wrong: the vendor number 065 would lose its zero if we read it as a number.

    Returns:
        schema (dict): the name of each column (str) and its Polars data type, in the order
                       in which the columns appear in the files.
    """
    # DOMAIN and DATASET_ID are pipeline variables
    url = 'https://{DOMAIN}/api/v1/datasets/{DATASET_ID}/columns.json'.format(**kwargs)
    # On a slow day the API takes half a minute to answer, so we give it a whole one. Without a
    # timeout, requests waits forever.
    response = requests.get(url, timeout=60)
    response.raise_for_status()

    # If one day the API brings a type we don't know, we read that column as text. Any value can be
    # read as text.
    schema = {
        column["name"]: HUB_TO_POLARS.get(column["type"], pl.String)
        for column in response.json()
    }

    report(f"The data set has {len(schema)} columns.", **kwargs)
    return schema


@test
def test_schema_is_a_dictionary(schema, *args) -> None:
    """
    The next block reads the columns by name, so it needs a dictionary.
    """
    assert isinstance(schema, dict), f"Expected a dictionary, got {type(schema).__name__}"


@test
def test_required_columns(schema, *args) -> None:
    """
    The API still publishes the columns our transformers work with.
    """
    missing = REQUIRED_COLUMNS - set(schema)
    assert not missing, f"The API no longer publishes these columns: {sorted(missing)}"
