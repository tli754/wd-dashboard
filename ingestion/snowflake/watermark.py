"""Persisted per-(entity, shop) watermark for incremental Shopify extraction.

WD_ANALYTICS.METADATA.INGESTION_WATERMARKS holds one row per (entity,
shop_domain): the SOURCE_UPDATED_AT high-water mark of the most recent
record this pipeline has successfully loaded. ingestion/shopify_pipeline.py
reads it before extraction (when the caller didn't supply an explicit
--updated-since) and advances it after a successful load -- see
docs/architecture.md's "Snowflake schema ownership and evolution".

Like ingestion/snowflake/loader.py::load_jsonl_to_snowflake, both
functions here take an open connection and manage their own cursor
lifecycle (open, use, close in a finally block) rather than requiring
the caller to pass an already-open cursor.

No connection is opened by importing this module -- callers pass in an
already-open connection (see ingestion.snowflake.connection).
"""

from __future__ import annotations

from typing import Any

_TABLE = "WD_ANALYTICS.METADATA.INGESTION_WATERMARKS"


def read_watermark(conn: Any, *, entity: str, shop_domain: str) -> str | None:
    """Read the persisted watermark for (entity, shop_domain).

    Returns an ISO-8601 string, or None if no row exists yet (first-ever
    run for this entity/shop). Read-only -- issues no DDL, no writes.
    """
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"SELECT WATERMARK FROM {_TABLE} "
            "WHERE ENTITY = %(entity)s AND SHOP_DOMAIN = %(shop_domain)s",
            {"entity": entity, "shop_domain": shop_domain},
        )
        row = cursor.fetchone()
        if row is None or row[0] is None:
            return None
        return row[0].isoformat()
    finally:
        cursor.close()


def advance_watermark(conn: Any, *, entity: str, shop_domain: str, new_value: str) -> None:
    """Advance the watermark for (entity, shop_domain) to new_value.

    Inserts a new row if none exists yet; otherwise moves the stored
    watermark forward via GREATEST() -- never backward, so an
    out-of-order call (e.g. a delayed retry of an older run) can never
    regress an already-advanced watermark.
    """
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"""
            MERGE INTO {_TABLE} AS target
            USING (
                SELECT %(entity)s AS ENTITY, %(shop_domain)s AS SHOP_DOMAIN,
                       %(new_value)s::timestamp_tz AS WATERMARK
            ) AS source
            ON target.ENTITY = source.ENTITY AND target.SHOP_DOMAIN = source.SHOP_DOMAIN
            WHEN MATCHED THEN UPDATE SET
                WATERMARK = GREATEST(target.WATERMARK, source.WATERMARK),
                UPDATED_AT = CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN INSERT (ENTITY, SHOP_DOMAIN, WATERMARK)
                VALUES (source.ENTITY, source.SHOP_DOMAIN, source.WATERMARK)
            """,
            {"entity": entity, "shop_domain": shop_domain, "new_value": new_value},
        )
    finally:
        cursor.close()
