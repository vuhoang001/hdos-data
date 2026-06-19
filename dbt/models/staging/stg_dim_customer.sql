-- Surface silver as a stable interface for downstream marts.
{{ config(materialized='view') }}

select
    cid,
    first_name,
    last_name,
    gender,
    country,
    _dwh_update_ts
from {{ source('silver', 'dim_customer') }}
