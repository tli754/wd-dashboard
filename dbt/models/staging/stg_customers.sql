-- Grain: one row per customer (customer_id is unique).
-- 1:1 cleaning pass over RAW.customers: cast types, standardise names.
-- No business logic beyond typing/renaming belongs here.

with source as (

    select * from {{ source('wd_raw', 'customers') }}

),

renamed as (

    select
        customer_id::varchar          as customer_id,
        first_name::varchar           as first_name,
        last_name::varchar            as last_name,
        email::varchar                as email,
        city::varchar                 as city,
        region::varchar               as region,
        created_at::date              as created_at

    from source

)

select * from renamed
