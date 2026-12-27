import polars as pl
import requests
if 'custom' not in globals():
    from mage_ai.data_preparation.decorators import custom
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

# Map API data types to Polars types
HUB_TO_POLARS = {
    "STRING": pl.String,
    "INTEGER": pl.Int64,
    "FLOAT": pl.Float64,
    "DATE": pl.Date,
}


# Loads the schema (i.e., types) of our data set
@custom
def load_data_schema_from_api(*args, **kwargs):
    """
    Loads the schema of the data set from the Iowa Data Hub API.

    This is the custom block version of data_loaders/get_schema_from_metadata.py, which is the one
    our pipeline uses. Both types of block can do the same work.

    Returns:
        schema (dict): the name of each column (str) and its Polars data type.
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
def test_schema_is_not_empty(schema, *args) -> None:
    """
    A data set has at least one column.
    """
    assert len(schema) > 0, "The API returned no columns"
