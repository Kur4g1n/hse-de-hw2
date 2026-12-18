{{ config(materialized='view') }}

select batch, sku, price::numeric as price, effective_at::date as valid_from,
       split_part(sku, '_', 1) as category
from {{ source('raw', 'prices') }}
