"""Single source of truth for which entities this pipeline knows about.

``ENTITY_ID_KEYS`` names the envelope field (see
``ingestion.jsonl.writer.build_envelope``) each entity's Shopify id is
stored under. Three other places need this exact string --
``ingestion.shopify_pipeline`` (to build envelopes),
``ingestion.snowflake.loader.ENTITY_TARGETS`` (to select the right
VARIANT path in the COPY INTO), and
``ingestion.validation.records`` (to know which key to check/dedupe on)
-- so it lives here once rather than as three hand-maintained copies
that could silently drift apart.
"""

from __future__ import annotations

ENTITY_ID_KEYS: dict[str, str] = {
    "orders": "shopify_order_id",
    "products": "shopify_product_id",
}
