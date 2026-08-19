-- Grain: one row per Shopify product (shopify_product_id is unique).
-- Header fields only, parsed out of PAYLOAD -- see
-- ingestion/shopify/graphql_queries.py::PRODUCTS_QUERY for the exact
-- field selection this mirrors. Variants live at their own grain in
-- stg_shopify_product_variants, not flattened onto this row.

with source as (

    select * from {{ source('shopify', 'shopify_products') }}

),

renamed as (

    select
        shopify_product_id                as product_id,
        shop_domain,
        source_updated_at,
        ingested_at,
        payload:title::varchar            as title,
        payload:handle::varchar           as handle,
        payload:status::varchar           as status,
        payload:vendor::varchar           as vendor,
        payload:productType::varchar      as product_type,
        payload:createdAt::timestamp_tz   as created_at,
        payload:tags::array               as tags

    from source

)

select * from renamed
