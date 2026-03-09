-- Docs: https://docs.mage.ai/guides/sql-blocks

-- Create schema if not exists
CREATE SCHEMA IF NOT EXISTS public_gold;

-- 1. Dim Service Type (LIST Partitioning)
-- Columns from dbt: service_type_key, service_type
DROP TABLE IF EXISTS public_gold.dim_service_type CASCADE;
CREATE TABLE public_gold.dim_service_type (
    service_type_key VARCHAR(20) NOT NULL,
    service_type VARCHAR(20) NOT NULL,
    PRIMARY KEY (service_type_key, service_type)
) PARTITION BY LIST (service_type);

CREATE TABLE public_gold.dim_service_type_yellow PARTITION OF public_gold.dim_service_type FOR VALUES IN ('yellow');
CREATE TABLE public_gold.dim_service_type_green PARTITION OF public_gold.dim_service_type FOR VALUES IN ('green');

-- 2. Dim Payment Type (LIST Partitioning)
-- Columns from dbt: payment_type_key, payment_type
DROP TABLE IF EXISTS public_gold.dim_payment_type CASCADE;
CREATE TABLE public_gold.dim_payment_type (
    payment_type_key INTEGER NOT NULL,
    payment_type VARCHAR(50) NOT NULL,
    PRIMARY KEY (payment_type_key, payment_type)
) PARTITION BY LIST (payment_type);

CREATE TABLE public_gold.dim_payment_type_cash PARTITION OF public_gold.dim_payment_type FOR VALUES IN ('cash');
CREATE TABLE public_gold.dim_payment_type_card PARTITION OF public_gold.dim_payment_type FOR VALUES IN ('card');
CREATE TABLE public_gold.dim_payment_type_other PARTITION OF public_gold.dim_payment_type FOR VALUES IN ('other');

-- 3. Dim Zone (HASH Partitioning)
-- Columns from dbt: zone_key, borough, zone, service_zone
DROP TABLE IF EXISTS public_gold.dim_zone CASCADE;
CREATE TABLE public_gold.dim_zone (
    zone_key BIGINT NOT NULL,
    borough VARCHAR(50),
    zone VARCHAR(100),
    service_zone VARCHAR(50),
    PRIMARY KEY (zone_key)
) PARTITION BY HASH (zone_key);

CREATE TABLE public_gold.dim_zone_p0 PARTITION OF public_gold.dim_zone FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE public_gold.dim_zone_p1 PARTITION OF public_gold.dim_zone FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE public_gold.dim_zone_p2 PARTITION OF public_gold.dim_zone FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE public_gold.dim_zone_p3 PARTITION OF public_gold.dim_zone FOR VALUES WITH (MODULUS 4, REMAINDER 3);

-- 4. Fct Trips (RANGE Partitioning)
-- Columns from dbt: trip_key, pickup_date_key, pu_zone_key, do_zone_key,
--   service_type_key, payment_type_key, vendor_key, pickup_ts, dropoff_ts,
--   pickup_date, dropoff_date, trip_duration_min, passenger_count,
--   trip_distance, fare_amount, tip_amount, total_amount, extra, mta_tax,
--   tolls_amount, improvement_surcharge, congestion_surcharge, airport_fee,
--   source_month, ingest_ts
DROP TABLE IF EXISTS public_gold.fct_trips CASCADE;
CREATE TABLE public_gold.fct_trips (
    trip_key VARCHAR(64) NOT NULL,
    pickup_date_key INTEGER,
    pu_zone_key BIGINT,
    do_zone_key BIGINT,
    service_type_key VARCHAR(20),
    payment_type_key INTEGER,
    vendor_key INTEGER,
    pickup_ts TIMESTAMP,
    dropoff_ts TIMESTAMP,
    pickup_date DATE NOT NULL,
    dropoff_date DATE,
    trip_duration_min NUMERIC,
    passenger_count NUMERIC,
    trip_distance NUMERIC,
    fare_amount NUMERIC,
    tip_amount NUMERIC,
    total_amount NUMERIC,
    extra NUMERIC,
    mta_tax NUMERIC,
    tolls_amount NUMERIC,
    improvement_surcharge NUMERIC,
    congestion_surcharge NUMERIC,
    airport_fee NUMERIC,
    source_month VARCHAR(10),
    ingest_ts TIMESTAMP,
    PRIMARY KEY (trip_key, pickup_date)
) PARTITION BY RANGE (pickup_date);

-- Monthly partitions 2022
CREATE TABLE public_gold.fct_trips_2022_01 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2022-01-01') TO ('2022-02-01');
CREATE TABLE public_gold.fct_trips_2022_02 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2022-02-01') TO ('2022-03-01');
CREATE TABLE public_gold.fct_trips_2022_03 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2022-03-01') TO ('2022-04-01');
CREATE TABLE public_gold.fct_trips_2022_04 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2022-04-01') TO ('2022-05-01');
CREATE TABLE public_gold.fct_trips_2022_05 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2022-05-01') TO ('2022-06-01');
CREATE TABLE public_gold.fct_trips_2022_06 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2022-06-01') TO ('2022-07-01');
CREATE TABLE public_gold.fct_trips_2022_07 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2022-07-01') TO ('2022-08-01');
CREATE TABLE public_gold.fct_trips_2022_08 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2022-08-01') TO ('2022-09-01');
CREATE TABLE public_gold.fct_trips_2022_09 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2022-09-01') TO ('2022-10-01');
CREATE TABLE public_gold.fct_trips_2022_10 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2022-10-01') TO ('2022-11-01');
CREATE TABLE public_gold.fct_trips_2022_11 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2022-11-01') TO ('2022-12-01');
CREATE TABLE public_gold.fct_trips_2022_12 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2022-12-01') TO ('2023-01-01');

-- Monthly partitions 2023
CREATE TABLE public_gold.fct_trips_2023_01 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2023-01-01') TO ('2023-02-01');
CREATE TABLE public_gold.fct_trips_2023_02 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2023-02-01') TO ('2023-03-01');
CREATE TABLE public_gold.fct_trips_2023_03 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2023-03-01') TO ('2023-04-01');
CREATE TABLE public_gold.fct_trips_2023_04 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2023-04-01') TO ('2023-05-01');
CREATE TABLE public_gold.fct_trips_2023_05 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2023-05-01') TO ('2023-06-01');
CREATE TABLE public_gold.fct_trips_2023_06 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2023-06-01') TO ('2023-07-01');
CREATE TABLE public_gold.fct_trips_2023_07 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2023-07-01') TO ('2023-08-01');
CREATE TABLE public_gold.fct_trips_2023_08 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2023-08-01') TO ('2023-09-01');
CREATE TABLE public_gold.fct_trips_2023_09 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2023-09-01') TO ('2023-10-01');
CREATE TABLE public_gold.fct_trips_2023_10 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2023-10-01') TO ('2023-11-01');
CREATE TABLE public_gold.fct_trips_2023_11 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2023-11-01') TO ('2023-12-01');
CREATE TABLE public_gold.fct_trips_2023_12 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2023-12-01') TO ('2024-01-01');

-- Monthly partitions 2024
CREATE TABLE public_gold.fct_trips_2024_01 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');
CREATE TABLE public_gold.fct_trips_2024_02 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2024-02-01') TO ('2024-03-01');
CREATE TABLE public_gold.fct_trips_2024_03 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2024-03-01') TO ('2024-04-01');
CREATE TABLE public_gold.fct_trips_2024_04 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2024-04-01') TO ('2024-05-01');
CREATE TABLE public_gold.fct_trips_2024_05 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2024-05-01') TO ('2024-06-01');
CREATE TABLE public_gold.fct_trips_2024_06 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2024-06-01') TO ('2024-07-01');
CREATE TABLE public_gold.fct_trips_2024_07 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2024-07-01') TO ('2024-08-01');
CREATE TABLE public_gold.fct_trips_2024_08 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2024-08-01') TO ('2024-09-01');
CREATE TABLE public_gold.fct_trips_2024_09 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2024-09-01') TO ('2024-10-01');
CREATE TABLE public_gold.fct_trips_2024_10 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2024-10-01') TO ('2024-11-01');
CREATE TABLE public_gold.fct_trips_2024_11 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2024-11-01') TO ('2024-12-01');
CREATE TABLE public_gold.fct_trips_2024_12 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2024-12-01') TO ('2025-01-01');

-- Monthly partitions 2025
CREATE TABLE public_gold.fct_trips_2025_01 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2025-01-01') TO ('2025-02-01');
CREATE TABLE public_gold.fct_trips_2025_02 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2025-02-01') TO ('2025-03-01');
CREATE TABLE public_gold.fct_trips_2025_03 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2025-03-01') TO ('2025-04-01');
CREATE TABLE public_gold.fct_trips_2025_04 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2025-04-01') TO ('2025-05-01');
CREATE TABLE public_gold.fct_trips_2025_05 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2025-05-01') TO ('2025-06-01');
CREATE TABLE public_gold.fct_trips_2025_06 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2025-06-01') TO ('2025-07-01');
CREATE TABLE public_gold.fct_trips_2025_07 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2025-07-01') TO ('2025-08-01');
CREATE TABLE public_gold.fct_trips_2025_08 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2025-08-01') TO ('2025-09-01');
CREATE TABLE public_gold.fct_trips_2025_09 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2025-09-01') TO ('2025-10-01');
CREATE TABLE public_gold.fct_trips_2025_10 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2025-10-01') TO ('2025-11-01');
CREATE TABLE public_gold.fct_trips_2025_11 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2025-11-01') TO ('2025-12-01');
CREATE TABLE public_gold.fct_trips_2025_12 PARTITION OF public_gold.fct_trips FOR VALUES FROM ('2025-12-01') TO ('2026-01-01');

-- Default partition for any other dates
CREATE TABLE public_gold.fct_trips_default PARTITION OF public_gold.fct_trips DEFAULT;
