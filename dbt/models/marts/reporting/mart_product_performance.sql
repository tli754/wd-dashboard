-- Grain: one row per product. Considers completed orders only, matching
-- the other reporting marts.

with products as (

    select * from {{ ref('dim_products') }}

),

fct as (

    select * from {{ ref('fct_order_items') }}
    where order_status = 'completed'

),

per_product as (

    select
        product_id,
        count(distinct order_id)        as order_count,
        sum(quantity)                    as units_sold,
        round(sum(line_total), 2)        as total_revenue,
        round(sum(line_gross_profit), 2) as gross_profit

    from fct
    group by product_id

),

final as (

    select
        p.product_id,
        p.sku,
        p.product_name,
        p.category,
        p.unit_price,
        coalesce(pp.order_count, 0)    as order_count,
        coalesce(pp.units_sold, 0)     as units_sold,
        coalesce(pp.total_revenue, 0)  as total_revenue,
        coalesce(pp.gross_profit, 0)   as gross_profit

    from products as p
    left join per_product as pp on p.product_id = pp.product_id

)

select * from final
