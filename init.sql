create schema raw;
create table raw.prices (
    batch text not null,
    sku text,
    price text,
    effective_at text,
    primary key (sku, effective_at)
);
