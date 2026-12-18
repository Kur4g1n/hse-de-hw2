{{ config(materialized='view') }}

select batch, sku, price::numeric as price, effective_at::date as valid_from
from {{ source('raw', 'prices') }}
