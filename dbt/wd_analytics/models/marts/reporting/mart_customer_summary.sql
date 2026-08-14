-- Grain: one row per customer. Order counts/revenue consider completed
-- orders only, matching mart_daily_sales; a customer with zero completed
-- orders (e.g. their only order was cancelled) still appears, with zeros.

with customers as (

    select * from {{ ref('dim_customers') }}

),

fct as (

    select * from {{ ref('fct_order_items') }}
    where order_status = 'completed'

),

per_customer as (

    select
        customer_id,
        count(distinct order_id)      as total_orders,
        round(sum(line_total), 2)     as total_revenue,
        min(order_date)               as first_order_date,
        max(order_date)               as last_order_date

    from fct
    group by customer_id

),

final as (

    select
        c.customer_id,
        c.full_name,
        c.email,
        c.city,
        c.region,
        c.customer_since,
        coalesce(p.total_orders, 0)   as total_orders,
        coalesce(p.total_revenue, 0)  as total_revenue,
        p.first_order_date,
        p.last_order_date,
        coalesce(p.total_orders, 0) > 1 as is_returning_customer

    from customers as c
    left join per_customer as p on c.customer_id = p.customer_id

)

select * from final
