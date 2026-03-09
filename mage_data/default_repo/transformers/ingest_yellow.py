if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


def pg_type_from_series(series):
    import pandas as pd

    dtype = series.dtype

    if pd.api.types.is_datetime64_any_dtype(dtype):
        return 'TIMESTAMP'
    if pd.api.types.is_bool_dtype(dtype):
        return 'BOOLEAN'
    if pd.api.types.is_integer_dtype(dtype):
        return 'BIGINT'
    if pd.api.types.is_float_dtype(dtype):
        return 'DOUBLE PRECISION'
    return 'TEXT'


def normalize_int_like_columns(df):
    import pandas as pd

    int_like_columns = [
        'VendorID',
        'RatecodeID',
        'PULocationID',
        'DOLocationID',
        'payment_type',
        'trip_type',
        'passenger_count',
    ]

    for col in int_like_columns:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce').astype('Int64')

    return df


def ensure_bronze_table_matches_df(engine, df):
    from sqlalchemy import inspect, text

    inspector = inspect(engine)
    table_exists = inspector.has_table('trips_raw', schema='bronze')

    if not table_exists:
        print('Creating bronze.trips_raw from first batch schema...')
        df.head(0).to_sql(
            'trips_raw',
            engine,
            schema='bronze',
            if_exists='append',
            index=False,
        )
        return df

    existing_columns = {
        col['name'] for col in inspector.get_columns('trips_raw', schema='bronze')
    }

    missing_columns = [col for col in df.columns if col not in existing_columns]

    if missing_columns:
        print(f'Adding missing columns to bronze.trips_raw: {missing_columns}')
        with engine.begin() as conn:
            for col in missing_columns:
                col_type = pg_type_from_series(df[col])
                conn.execute(text(f'ALTER TABLE bronze.trips_raw ADD COLUMN "{col}" {col_type}'))

    inspector = inspect(engine)
    final_columns = [col['name'] for col in inspector.get_columns('trips_raw', schema='bronze')]

    for col in final_columns:
        if col not in df.columns:
            df[col] = None

    df = df[final_columns]
    return df


def copy_df_to_postgres(engine, df, csv_path):
    import os

    if os.path.exists(csv_path):
        os.remove(csv_path)

    df.to_csv(csv_path, index=False, na_rep='')

    columns = list(df.columns)
    quoted_columns = ', '.join([f'"{col}"' for col in columns])

    raw_conn = engine.raw_connection()
    try:
        with raw_conn.cursor() as cur:
            with open(csv_path, 'r', encoding='utf-8') as f:
                copy_sql = f"""
                    COPY bronze.trips_raw ({quoted_columns})
                    FROM STDIN WITH CSV HEADER
                """
                cur.copy_expert(copy_sql, f)
        raw_conn.commit()
    except Exception:
        raw_conn.rollback()
        raise
    finally:
        raw_conn.close()


@transformer
def transform(data, *args, **kwargs):
    import os
    import requests
    import pyarrow.parquet as pq
    from datetime import datetime
    from sqlalchemy import create_engine, text, inspect

    year = data['year']
    month = data['month']
    source_month = data['source_month']
    service_type = 'yellow'

    url = f'https://d37ci6vzurychx.cloudfront.net/trip-data/{service_type}_tripdata_{source_month}.parquet'
    parquet_file_path = f'/tmp/{service_type}_{source_month}.parquet'
    csv_dir = '/home/src/tmp_ingest_csv'
    os.makedirs(csv_dir, exist_ok=True)

    print(f'Starting download: {url}')

    response = requests.get(url, stream=True)
    response.raise_for_status()

    total_size = int(response.headers.get('content-length', 0))
    downloaded = 0
    download_chunk_size = 1024 * 1024

    with open(parquet_file_path, 'wb') as f:
        for chunk in response.iter_content(chunk_size=download_chunk_size):
            if chunk:
                f.write(chunk)
                downloaded += len(chunk)
                percent = (downloaded / total_size) * 100 if total_size else 0
                print(f'Download progress: {percent:.2f}%')

    print('Download finished')
    print('Preparing batch reader...')

    parquet_file = pq.ParquetFile(parquet_file_path)
    total_rows = parquet_file.metadata.num_rows
    batch_size = 50000

    print(f'Total rows in parquet: {total_rows}')

    from mage_ai.data_preparation.shared.secrets import get_secret_value
    user = get_secret_value('POSTGRES_USER')
    password = get_secret_value('POSTGRES_PASSWORD')
    host = get_secret_value('POSTGRES_HOST')
    db = get_secret_value('POSTGRES_DB')

    engine = create_engine(
        f'postgresql+psycopg2://{user}:{password}@{host}:5432/{db}'
    )

    with engine.begin() as conn:
        conn.execute(text('CREATE SCHEMA IF NOT EXISTS bronze'))

    inspector = inspect(engine)
    table_exists = inspector.has_table('trips_raw', schema='bronze')

    if table_exists:
        with engine.begin() as conn:
            conn.execute(text("""
                DELETE FROM bronze.trips_raw
                WHERE source_month = :source_month
                  AND service_type = :service_type
            """), {'source_month': source_month, 'service_type': service_type})
        print(f'Existing rows deleted for source_month={source_month}, service_type={service_type}')
    else:
        print('bronze.trips_raw does not exist yet; it will be created from the first batch.')

    written = 0
    ingest_ts_value = datetime.utcnow()

    print('Starting PostgreSQL load with COPY...')

    for batch_idx, record_batch in enumerate(parquet_file.iter_batches(batch_size=batch_size), start=1):
        df = record_batch.to_pandas()
        df = normalize_int_like_columns(df)

        df['ingest_ts'] = ingest_ts_value
        df['source_month'] = source_month
        df['service_type'] = service_type

        df = ensure_bronze_table_matches_df(engine, df)

        csv_batch_path = os.path.join(csv_dir, f'{service_type}_{source_month}_batch_{batch_idx}.csv')
        copy_df_to_postgres(engine, df, csv_batch_path)

        written += len(df)
        percent = (written / total_rows) * 100 if total_rows else 0
        print(f'Postgres COPY progress: batch {batch_idx}, {written}/{total_rows} rows ({percent:.2f}%)')

        del df

    if os.path.exists(parquet_file_path):
        os.remove(parquet_file_path)
        print(f'Temporary parquet removed: {parquet_file_path}')

    print('Write complete')

    return {
        'rows_loaded': written,
        'service_type': service_type,
        'source_month': source_month,
        'target_table': 'bronze.trips_raw',
    }


@test
def test_output(output, *args) -> None:
    assert output is not None, 'The output is undefined'
    assert output['rows_loaded'] > 0, 'No se cargaron filas'
    assert output['service_type'] == 'yellow', 'service_type incorrecto'