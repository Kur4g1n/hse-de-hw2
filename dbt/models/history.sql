{{ config(materialized='incremental', unique_key='sku', incremental_strategy='delete+insert') }}

{% set source_events = ref('events') %}
with events as (
    select sku, price, valid_from,
           lag(price) over (partition by sku order by valid_from) as previous_price
    from {{ source_events }}
    {% if is_incremental() %}
    where sku in (select sku from {{ source_events }} where batch = '{{ var("batch") }}')
    {% endif %}
), versions as (
    select sku, price, valid_from,
           lead(valid_from) over (partition by sku order by valid_from) as valid_to
    from events
    where price is distinct from previous_price
)
select *, valid_to is null as is_current
from versions
