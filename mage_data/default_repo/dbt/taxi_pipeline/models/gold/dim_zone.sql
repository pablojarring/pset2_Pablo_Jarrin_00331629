{{ config(
    materialized='incremental',
    schema='gold',
    unique_key='zone_key',
    incremental_strategy='delete+insert'
) }}

select
    cast("LocationID" as bigint) as zone_key,

    "Borough" as borough,
    "Zone" as zone,
    service_zone
from bronze.taxi_zone_lookup