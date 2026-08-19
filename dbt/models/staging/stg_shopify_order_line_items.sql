-- Grain: one row per Shopify order line item (shopify_line_item_id is
-- unique). PAYLOAD:lineItems:nodes is already fully resolved by
-- ingestion/shopify/orders.py::_flatten_order (paginated line items are
-- fetched and merged before load, never truncated), so a single
-- LATERAL FLATTEN here is enough -- no continuation logic needed on the
-- dbt side.

with source as (

    select * from {{ source('shopify', 'shopify_orders') }}

),

flattened as (

    select
        shopify_order_id as order_id,
        li.value         as line_item

    from source,
    lateral flatten(input => payload:lineItems:nodes) as li

),

renamed as (

    select
        line_item:id::varchar                                        as line_item_id,
        order_id,
        line_item:sku::varchar                                       as sku,
        line_item:product:id::varchar                                as product_id,
        line_item:variant:id::varchar                                as variant_id,
        line_item:quantity::number                                   as quantity,
        line_item:originalUnitPriceSet:shopMoney:amount::number(12, 2) as unit_price,
        line_item:discountedTotalSet:shopMoney:amount::number(12, 2)  as line_total

    from flattened

)

select * from renamed
