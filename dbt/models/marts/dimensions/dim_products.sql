-- Grain: one row per product (product_id is unique).

with products as (

    select * from {{ ref('stg_products') }}

),

final as (

    select
        product_id,
        sku,
        product_name,
        category,
        unit_cost,
        unit_price,
        round(unit_price - unit_cost, 2) as unit_margin,
        created_at as product_since

    from products

)

select * from final
