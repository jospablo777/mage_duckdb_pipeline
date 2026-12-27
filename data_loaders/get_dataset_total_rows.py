import requests
if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def get_total_of_rows(*args, **kwargs):
    """
    Gets the total of rows of our data set in the Iowa Data Hub.

    No pipeline uses this block. It is handy to check the size of a data set from a notebook.

    Returns:
        total_rows (int): total of rows in the data set.
    """
    url = 'https://{DOMAIN}/api/v1/datasets/'.format(**kwargs) # DOMAIN is a pipeline variable
    response = requests.get(url, timeout=60)
    response.raise_for_status()

    # The API lists every data set in a single answer
    rows = {dataset["id"]: dataset["numRows"] for dataset in response.json()["data"]}
    return rows[kwargs["DATASET_ID"]]


@test
def test_output_is_a_number(output, *args) -> None:
    """
    A count is a whole number.
    """
    assert isinstance(output, int), f"Expected an int, got {type(output).__name__}"


@test
def test_data_set_is_not_empty(output, *args) -> None:
    """
    A data set without rows means that we have the wrong DATASET_ID.
    """
    assert output > 0, "The data set has no rows"
