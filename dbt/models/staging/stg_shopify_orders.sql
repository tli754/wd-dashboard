-- Grain: one row per Shopify order (shopify_order_id is unique).
-- Header fields only, parsed out of PAYLOAD -- see
-- ingestion/shopify/graphql_queries.py::ORDERS_QUERY for the exact
-- field selection this mirrors. Line items live at their own grain in
-- stg_shopify_order_line_items, not flattened onto this row.

with source as (

    select * from {{ source('shopify', 'shopify_orders') }}

),

renamed as (

    select
        shopify_order_id                                          as order_id,
        shop_domain,
        source_updated_at,
        ingested_at,
        payload:name::varchar                                     as order_name,
        payload:createdAt::timestamp_tz                           as created_at,
        payload:processedAt::timestamp_tz                         as processed_at,
        payload:cancelledAt::timestamp_tz                         as cancelled_at,
        payload:currencyCode::varchar                             as currency_code,
        payload:displayFinancialStatus::varchar                   as financial_status,
        payload:displayFulfillmentStatus::varchar                 as fulfillment_status,
        payload:customer:id::varchar                              as customer_id,
        payload:subtotalPriceSet:shopMoney:amount::number(12, 2)      as subtotal_amount,
        payload:totalDiscountsSet:shopMoney:amount::number(12, 2)     as total_discounts_amount,
        payload:totalShippingPriceSet:shopMoney:amount::number(12, 2) as total_shipping_amount,
        payload:totalTaxSet:shopMoney:amount::number(12, 2)           as total_tax_amount,
        payload:totalPriceSet:shopMoney:amount::number(12, 2)         as total_amount

    from source

)

select * from renamed
