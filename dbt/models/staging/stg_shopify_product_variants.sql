-- Grain: one row per Shopify product variant (shopify_variant_id is
-- unique). PAYLOAD:variants:nodes is already fully resolved by
-- ingestion/shopify/products.py::_flatten_product (paginated variants
-- are fetched and merged before load, never truncated), so a single
-- LATERAL FLATTEN here is enough -- no continuation logic needed on the
-- dbt side.

with source as (

    select * from {{ source('shopify', 'shopify_products') }}

),

flattened as (

    select
        shopify_product_id as product_id,
        v.value            as variant

    from source,
    lateral flatten(input => payload:variants:nodes) as v

),

renamed as (

    select
        variant:id::varchar                     as variant_id,
        product_id,
        variant:title::varchar                  as title,
        variant:sku::varchar                    as sku,
        variant:price::number(10, 2)             as price,
        variant:compareAtPrice::number(10, 2)    as compare_at_price,
        variant:inventoryQuantity::number         as inventory_quantity

    from flattened

)

select * from renamed
