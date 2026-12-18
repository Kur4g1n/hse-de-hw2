with checked as (
    select *, lead(valid_from) over (partition by sku order by valid_from) as next_start
    from {{ ref('history') }}
)
select * from checked
where valid_to is distinct from next_start
   or valid_to <= valid_from
   or is_current is distinct from (valid_to is null)
