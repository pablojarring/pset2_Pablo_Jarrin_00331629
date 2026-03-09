{{ config(materialized='view', schema='silver') }}

with base as (

    select
        service_type,

        cast("VendorID" as bigint) as vendor_id,
        cast("PULocationID" as bigint) as pu_location_id,
        cast("DOLocationID" as bigint) as do_location_id,
        cast(payment_type as bigint) as payment_type_id,

        case
            when service_type = 'yellow' then "tpep_pickup_datetime"
            when service_type = 'green' then "lpep_pickup_datetime"
            else null
        end as pickup_ts,

        case
            when service_type = 'yellow' then "tpep_dropoff_datetime"
            when service_type = 'green' then "lpep_dropoff_datetime"
            else null
        end as dropoff_ts,

        cast(passenger_count as double precision) as passenger_count,
        cast(trip_distance as double precision) as trip_distance,
        cast(fare_amount as double precision) as fare_amount,
        cast(tip_amount as double precision) as tip_amount,
        cast(total_amount as double precision) as total_amount,
        cast(extra as double precision) as extra,
        cast(mta_tax as double precision) as mta_tax,
        cast(tolls_amount as double precision) as tolls_amount,
        cast(improvement_surcharge as double precision) as improvement_surcharge,
        cast(congestion_surcharge as double precision) as congestion_surcharge,
        cast(coalesce(airport_fee, "Airport_fee") as double precision) as airport_fee,

        cast("RatecodeID" as bigint) as rate_code_id,
        store_and_fwd_flag,
        trip_type,
        ehail_fee,
        cbd_congestion_fee,

        ingest_ts,
        source_month

    from bronze.trips_raw
),

clean as (

    select
        md5(
            concat_ws(
                '||',
                coalesce(service_type, ''),
                coalesce(cast(vendor_id as text), ''),
                coalesce(cast(pu_location_id as text), ''),
                coalesce(cast(do_location_id as text), ''),
                coalesce(cast(pickup_ts as text), ''),
                coalesce(cast(dropoff_ts as text), ''),
                coalesce(cast(trip_distance as text), ''),
                coalesce(cast(total_amount as text), '')
            )
        ) as trip_key,

        service_type,
        vendor_id,
        pu_location_id,
        do_location_id,
        payment_type_id,
        rate_code_id,

        pickup_ts,
        dropoff_ts,
        pickup_ts::date as pickup_date,
        dropoff_ts::date as dropoff_date,

        extract(epoch from (dropoff_ts - pickup_ts)) / 60.0 as trip_duration_min,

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

        store_and_fwd_flag,
        trip_type,
        ehail_fee,
        cbd_congestion_fee,

        ingest_ts,
        source_month,

        case
            when pickup_ts::date < date '2022-01-01'
              or pickup_ts::date >= date '2026-01-01'
            then true
            else false
        end as is_pickup_date_out_of_expected_range

    from base
    where
        pickup_ts is not null
        and dropoff_ts is not null
        and pickup_ts <= dropoff_ts
        and coalesce(trip_distance, 0) >= 0
        and coalesce(total_amount, 0) >= 0
),

enriched as (

    select
        c.*,

        pu."LocationID" as pu_location_lookup_id,
        pu."Borough" as pu_borough,
        pu."Zone" as pu_zone,
        pu.service_zone as pu_service_zone,

        doo."LocationID" as do_location_lookup_id,
        doo."Borough" as do_borough,
        doo."Zone" as do_zone,
        doo.service_zone as do_service_zone

    from clean c
    left join bronze.taxi_zone_lookup pu
        on c.pu_location_id = pu."LocationID"
    left join bronze.taxi_zone_lookup doo
        on c.do_location_id = doo."LocationID"

)

select *
from enriched
where
    pu_location_lookup_id is not null
    and do_location_lookup_id is not null