{{
    config(
        materialized='incremental',
        unique_key=['order_id', 'order_line_id'],
        partition_by=['order_date'],
        incremental_strategy='merge',
    )
}}

select
    order_id,
    order_line_id,
    cid,
    product_id,
    cast(order_date as date) as order_date,
    cast(quantity as int)    as quantity,
    cast(net_amount as decimal(18,2)) as net_amount
from {{ source('silver', 'sales_orders') }}
{% if is_incremental() %}
where order_date >= (select coalesce(max(order_date), date '1900-01-01') from {{ this }})
{% endif %}
