if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def load_data(*args, **kwargs):

    execution_date = kwargs.get("execution_date")

    year = execution_date.year
    month = execution_date.month

    source_month = f"{year}-{month:02d}"

    return {
        "year": year,
        "month": month,
        "source_month": source_month,
    }


@test
def test_output(output, *args):
    assert output is not None