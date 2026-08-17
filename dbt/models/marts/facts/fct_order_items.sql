-- Grain: one row per order line item (order_item_id is unique).
-- This is the central fact table: every reporting mart and the Power BI
-- semantic model's fact table are built from this grain. It joins
-- line-item measures to the order header (for date/status/customer) and
-- to the product dimension (for unit_cost, to compute line-level margin).

with order_items as (

    select * from {{ ref('stg_order_items') }}

),

orders as (

    select * from {{ ref('stg_orders') }}

),

products as (

    select * from {{ ref('stg_products') }}

),

joined as (

    select
        oi.order_item_id,
        oi.order_id,
        o.customer_id,
        oi.product_id,
        to_number(to_char(o.order_date, 'YYYYMMDD')) as date_key,
        o.order_date,
        o.order_status,
        oi.quantity,
        oi.unit_price,
        oi.line_discount,
        oi.line_total,
        p.unit_cost,
        round(oi.quantity * p.unit_cost, 2)            as line_cost,
        round(oi.line_total - (oi.quantity * p.unit_cost), 2) as line_gross_profit

    from order_items as oi
    inner join orders   as o on oi.order_id = o.order_id
    inner join products as p on oi.product_id = p.product_id

)

select * from joined
