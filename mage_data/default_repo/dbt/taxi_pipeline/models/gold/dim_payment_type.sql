{{ config(
    materialized='incremental',
    schema='gold',
    unique_key='payment_type_key',
    incremental_strategy='delete+insert'
) }}

select distinct

    payment_type_id as payment_type_key,
    case payment_type_id
        when 1 then 'card'
        when 2 then 'cash'
        else 'other'
    end as payment_type
from {{ ref('trips_clean') }}
where payment_type_id is not null