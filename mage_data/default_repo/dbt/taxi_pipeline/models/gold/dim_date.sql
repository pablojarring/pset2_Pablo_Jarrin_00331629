{{ config(materialized='table', schema='gold') }}

select distinct
    to_char(pickup_date, 'YYYYMMDD')::int as date_key,
    pickup_date as full_date,
    extract(year from pickup_date)::int as year,
    extract(month from pickup_date)::int as month,
    extract(day from pickup_date)::int as day,
    extract(dow from pickup_date)::int as day_of_week
from {{ ref('trips_clean') }}
where pickup_date is not null