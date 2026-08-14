-- Grain: one row per product (product_id is unique).
-- 1:1 cleaning pass over RAW.products: cast types, standardise names.

with source as (

    select * from {{ source('wd_raw', 'products') }}

),

renamed as (

    select
        product_id::varchar           as product_id,
        sku::varchar                  as sku,
        product_name::varchar         as product_name,
        category::varchar             as category,
        unit_cost::number(10, 2)      as unit_cost,
        unit_price::number(10, 2)     as unit_price,
        created_at::date              as created_at

    from source

)

select * from renamed
