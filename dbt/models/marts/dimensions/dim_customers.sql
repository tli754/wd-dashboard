-- Grain: one row per customer (customer_id is unique).
-- Descriptive attributes only; order-based measures (order counts,
-- returning-customer status, revenue) are computed downstream in
-- marts/reporting/mart_customer_summary and in Power BI measures, not
-- baked into the dimension.

with customers as (

    select * from {{ ref('stg_customers') }}

),

final as (

    select
        customer_id,
        first_name,
        last_name,
        first_name || ' ' || last_name as full_name,
        email,
        city,
        region,
        created_at as customer_since

    from customers

)

select * from final
