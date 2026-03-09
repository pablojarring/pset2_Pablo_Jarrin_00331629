{{ config(
    materialized='incremental',
    schema='gold',
    unique_key='trip_key',
    incremental_strategy='delete+insert'
) }}

select
    trip_key,

    to_char(pickup_date, 'YYYYMMDD')::int as pickup_date_key,

    pu_location_id as pu_zone_key,
    do_location_id as do_zone_key,

    service_type as service_type_key,
    payment_type_id as payment_type_key,
    vendor_id as vendor_key,

    pickup_ts,
    dropoff_ts,
    pickup_date,
    dropoff_date,

    trip_duration_min,
    passenger_count,
    trip_distance,
    fare_amount,
    tip_amount,
    total_amount,
    extra,
    mta_tax,
    tolls_amount,
    improvement_surcharge,
    congestion_surcharge,
    airport_fee,

    source_month,
    ingest_ts

from {{ ref('trips_clean') }}