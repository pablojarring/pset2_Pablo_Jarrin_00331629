{{ config(
    materialized='incremental',
    schema='gold',
    unique_key='service_type_key',
    incremental_strategy='delete+insert'
) }}

select distinct

    service_type as service_type_key,
    service_type
from {{ ref('trips_clean') }}