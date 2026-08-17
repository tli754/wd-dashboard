-- WD Dashboard: Snowflake initialisation script.
--
-- This script itself is not run automatically by anything in this repo --
-- it's applied by hand, once, against a real Snowflake account before the
-- Shopify pipeline's first load. The CSV sample-data path (data/sample/)
-- still doesn't need it or a real Snowflake account at all; the Shopify
-- pipeline (ingestion/shopify_pipeline.py) does, and is the one pipeline
-- here that actually connects to Snowflake for real. Statements are all
-- safe/idempotent (`IF NOT EXISTS`), with no destructive commands and no
-- secrets.
--
-- Layout:
--   WD_ANALYTICS
--   +-- RAW         raw tables, 1:1 with data/sample/*.csv, loaded as-is
--   +-- STAGING      dbt staging views (see dbt/wd_analytics/models/staging)
--   +-- ANALYTICS    dbt dimension/fact tables (marts/dimensions, marts/facts)
--   +-- REPORTING    dbt pre-aggregated marts for Power BI (marts/reporting)
--
-- STAGING/ANALYTICS/REPORTING are created and populated by dbt, not by
-- this script -- dbt manages those objects via dbt_project.yml's schema
-- config. This script only prepares the database, schemas, warehouse, and
-- the RAW tables dbt's sources.yml points at.

create database if not exists wd_analytics;

create schema if not exists wd_analytics.raw;
create schema if not exists wd_analytics.staging;
create schema if not exists wd_analytics.analytics;
create schema if not exists wd_analytics.reporting;

-- A small, low-cost warehouse is enough for this sample-data volume.
create warehouse if not exists wd_analytics_wh
    warehouse_size = 'xsmall'
    auto_suspend = 60
    auto_resume = true
    initially_suspended = true;

-- ---------------------------------------------------------------------------
-- RAW tables -- mirror data/sample/*.csv column-for-column. Loaded by the
-- future ingestion -> Snowflake stage (see dags/wd_ecommerce_pipeline.py,
-- task load_snowflake_raw), e.g. via a stage + COPY INTO. No load logic is
-- included here on purpose -- this script only prepares structure.
-- ---------------------------------------------------------------------------

create table if not exists wd_analytics.raw.customers (
    customer_id   varchar,
    first_name    varchar,
    last_name     varchar,
    email         varchar,
    city          varchar,
    region        varchar,
    created_at    date
);

create table if not exists wd_analytics.raw.products (
    product_id    varchar,
    sku           varchar,
    product_name  varchar,
    category      varchar,
    unit_cost     number(10, 2),
    unit_price    number(10, 2),
    created_at    date
);

create table if not exists wd_analytics.raw.orders (
    order_id          varchar,
    customer_id       varchar,
    order_date        date,
    order_status      varchar,
    shipping_amount   number(10, 2),
    discount_amount   number(10, 2),
    order_total       number(10, 2)
);

create table if not exists wd_analytics.raw.order_items (
    order_item_id  varchar,
    order_id       varchar,
    product_id     varchar,
    quantity       number(10, 0),
    unit_price     number(10, 2),
    line_discount  number(10, 2),
    line_total     number(10, 2)
);

-- ---------------------------------------------------------------------------
-- Shopify RAW tables -- do NOT mirror a CSV; loaded by the real Shopify
-- ingestion pipeline (ingestion/shopify_pipeline.py via
-- ingestion/snowflake/loader.py, PUT + COPY INTO only). One row per
-- Shopify order/product per load; PAYLOAD holds the raw GraphQL node,
-- SOURCE_UPDATED_AT is Shopify's own updated_at, INGESTION_RUN_ID scopes
-- each load for idempotency checks. This exact column contract (name,
-- type, and INGESTED_AT's default) is verified at runtime by
-- ingestion/snowflake/loader.py::verify_table_contract before every load
-- -- keep the two in sync if either changes.
--
-- INGESTED_AT is Snowflake's own load time: its default is required
-- because loader.py never supplies it from Python.
-- ---------------------------------------------------------------------------

create table if not exists wd_analytics.raw.shopify_orders (
    shopify_order_id   varchar,
    shop_domain        varchar,
    source_updated_at  timestamp_tz,
    payload            variant,
    ingestion_run_id   varchar,
    ingested_at        timestamp_tz default current_timestamp()
);

create table if not exists wd_analytics.raw.shopify_products (
    shopify_product_id  varchar,
    shop_domain         varchar,
    source_updated_at   timestamp_tz,
    payload             variant,
    ingestion_run_id    varchar,
    ingested_at         timestamp_tz default current_timestamp()
);
