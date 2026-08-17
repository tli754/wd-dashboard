-- WD Dashboard: add the persisted ingestion watermark table.
--
-- Applied via `schemachange deploy` (see schemachange-config.yml at the
-- repo root), same posture as V1.0.0 -- prepared, not executed, until a
-- real Snowflake account exists.
--
-- WD_ANALYTICS.METADATA.INGESTION_WATERMARKS holds one row per
-- (entity, shop_domain): the SOURCE_UPDATED_AT high-water mark of the
-- most recent record ingestion/shopify_pipeline.py has successfully
-- loaded. Read before extraction (when the caller didn't supply an
-- explicit --updated-since) and advanced only after a successful load
-- -- see ingestion/snowflake/watermark.py. Keyed on (entity,
-- shop_domain), not entity alone, matching SHOPIFY_ORDERS/
-- SHOPIFY_PRODUCTS already carrying SHOP_DOMAIN for future multi-store
-- support.
--
-- METADATA mirrors schemachange's own METADATA.SCHEMACHANGE.CHANGE_HISTORY
-- convention -- a schema for pipeline bookkeeping, kept separate from
-- RAW's pure mirrored-source-data role. Never edit this file once
-- applied -- schemachange checksums it; write a new versioned file for
-- any future change instead.

create schema if not exists wd_analytics.metadata;

create table if not exists wd_analytics.metadata.ingestion_watermarks (
    entity              varchar,
    shop_domain         varchar,
    watermark           timestamp_tz,
    updated_at          timestamp_tz default current_timestamp()
);
