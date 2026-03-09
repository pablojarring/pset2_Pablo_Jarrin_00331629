if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@transformer
def transform(*args, **kwargs):

    import pandas as pd
    from sqlalchemy import create_engine, text

    url = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

    print("Downloading taxi zone lookup...")

    df = pd.read_csv(url)

    print(f"Loaded {len(df)} zones")

    from mage_ai.data_preparation.shared.secrets import get_secret_value
    user = get_secret_value('POSTGRES_USER')
    password = get_secret_value('POSTGRES_PASSWORD')
    host = get_secret_value('POSTGRES_HOST')
    db = get_secret_value('POSTGRES_DB')
    
    engine = create_engine(
        f"postgresql+psycopg2://{user}:{password}@{host}:5432/{db}"
    )

    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS bronze"))
        conn.execute(text("TRUNCATE TABLE bronze.taxi_zone_lookup"))

    df.to_sql(
        "taxi_zone_lookup",
        engine,
        schema="bronze",
        if_exists="append",
        index=False,
    )

    return {
        "rows_loaded": len(df)
    }


@test
def test_output(output, *args):
    assert output["rows_loaded"] > 0