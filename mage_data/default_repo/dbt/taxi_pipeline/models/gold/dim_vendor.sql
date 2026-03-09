{{ config(materialized='table', schema='gold') }}

select distinct
    vendor_id as vendor_key,
    vendor_id
from {{ ref('trips_clean') }}
where vendor_id is not null