-- WD Dashboard: Snowflake initialisation script.
--
-- FUTURE INTEGRATION -- NOT EXECUTED IN THE SAMPLE-DATA PHASE.
--
-- This script is prepared, not run, for now: this project currently uses
-- local CSV files only (see data/sample/), and no code here connects to a
-- real Snowflake account. Statements are all safe/idempotent
-- (`IF NOT EXISTS`) so this can be applied once real credentials and an
-- account are available, with no destructive commands and no secrets.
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
