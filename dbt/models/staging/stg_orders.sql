-- Grain: one row per order (order_id is unique).
-- 1:1 cleaning pass over RAW.orders: cast types, standardise names.

with source as (

    select * from {{ source('wd_raw', 'orders') }}

),

renamed as (

    select
        order_id::varchar             as order_id,
        customer_id::varchar          as customer_id,
        order_date::date              as order_date,
        order_status::varchar         as order_status,
        shipping_amount::number(10, 2) as shipping_amount,
        discount_amount::number(10, 2) as discount_amount,
        order_total::number(10, 2)     as order_total

    from source

)

select * from renamed
