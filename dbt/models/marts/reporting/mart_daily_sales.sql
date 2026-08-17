-- Grain: one row per calendar day that had at least one completed order.
-- Only order_status = 'completed' line items count towards sales figures;
-- refunded and cancelled orders are excluded from revenue/profit here.

with fct as (

    select * from {{ ref('fct_order_items') }}
    where order_status = 'completed'

),

daily as (

    select
        order_date,
        count(distinct order_id)      as total_orders,
        sum(quantity)                  as units_sold,
        round(sum(line_total), 2)      as total_revenue,
        round(sum(line_gross_profit), 2) as gross_profit

    from fct
    group by order_date

)

select * from daily
