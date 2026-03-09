if 'custom' not in globals():
    from mage_ai.data_preparation.decorators import custom
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

from mage_ai.orchestration.triggers.api import trigger_pipeline

@custom
def transform_custom(*args, **kwargs):
    """
    Callback: triggers dbt_build_silver after ingest_bronze completes.
    """
    trigger_pipeline(
        'dbt_build_silver',
        variables={},
        check_status=False,
        error_on_failure=False,
    )

    return {'triggered': 'dbt_build_silver'}


@test
def test_output(output, *args) -> None:
    assert output is not None, 'The output is undefined'
