-- Grain: one row per order line item (order_item_id is unique).
-- 1:1 cleaning pass over RAW.order_items: cast types, standardise names.

with source as (

    select * from {{ source('wd_raw', 'order_items') }}

),

renamed as (

    select
        order_item_id::varchar        as order_item_id,
        order_id::varchar             as order_id,
        product_id::varchar           as product_id,
        quantity::number(10, 0)       as quantity,
        unit_price::number(10, 2)     as unit_price,
        line_discount::number(10, 2)  as line_discount,
        line_total::number(10, 2)     as line_total

    from source

)

select * from renamed
