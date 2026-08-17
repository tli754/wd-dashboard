-- WD Dashboard: Snowflake initialisation migration.
--
-- Applied via `schemachange deploy` (see schemachange-config.yml at the
-- repo root) against a real Snowflake account -- not run automatically
-- by anything in this repo. The CSV sample-data path (data/sample/)
-- still doesn't need it or a real Snowflake account at all; the Shopify
-- pipeline (ingestion/shopify_pipeline.py) does, and is the one
-- pipeline here that actually connects to Snowflake for real.
-- Statements are all safe/idempotent (`IF NOT EXISTS`), with no
-- destructive commands and no secrets.
--
-- Layout:
--   WD_ANALYTICS
--   +-- RAW         versioned migration tables (this migrations/ folder)
--   +-- STAGING      dbt staging views (see dbt/wd_analytics/models/staging)
--   +-- ANALYTICS    dbt dimension/fact tables (marts/dimensions, marts/facts)
--   +-- REPORTING    dbt pre-aggregated marts for Power BI (marts/reporting)
--
-- STAGING/ANALYTICS/REPORTING are created and populated by dbt, not by
-- this migration -- dbt manages those objects via dbt_project.yml's
-- schema config. This migration only prepares the database, schemas,
-- warehouse, and RAW tables that already have a real loader.
--
-- Only the Shopify RAW tables are created here -- nothing in this repo
-- loads CSV data into Snowflake yet (dags/wd_ecommerce_pipeline.py's
-- load_snowflake_raw task is still an explicit placeholder), so the
-- four CSV-derived RAW tables (customers/products/orders/order_items)
-- aren't created until that loader actually exists. See
-- docs/architecture.md's "Snowflake schema ownership and evolution"
-- for how to add a migration when that happens.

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
-- Shopify RAW tables -- loaded by the real Shopify ingestion pipeline
-- (ingestion/shopify_pipeline.py via ingestion/snowflake/loader.py, PUT +
-- COPY INTO only). One row per Shopify order/product per load; PAYLOAD
-- holds the raw GraphQL node, SOURCE_UPDATED_AT is Shopify's own
-- updated_at, INGESTION_RUN_ID scopes each load for idempotency checks.
-- This exact column contract (name, type, and INGESTED_AT's default) is
-- verified at runtime by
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
