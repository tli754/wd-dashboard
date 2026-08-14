"""Static configuration for the sample ingestion pipeline.

No credentials live here. Snowflake connection details are read from
environment variables (see .env.example) only by the not-yet-implemented
Snowflake loading stage -- they are irrelevant to this local CSV phase.
"""

from __future__ import annotations

from pathlib import Path

# Repository root, resolved relative to this file so the pipeline works
# regardless of the caller's current working directory.
REPO_ROOT: Path = Path(__file__).resolve().parent.parent

SAMPLE_DATA_DIR: Path = REPO_ROOT / "data" / "sample"
PROCESSED_DATA_DIR: Path = REPO_ROOT / "data" / "processed"

# Required columns per source file. Order does not matter; presence does.
REQUIRED_COLUMNS: dict[str, tuple[str, ...]] = {
    "customers": (
        "customer_id",
        "first_name",
        "last_name",
        "email",
        "city",
        "region",
        "created_at",
    ),
    "products": (
        "product_id",
        "sku",
        "product_name",
        "category",
        "unit_cost",
        "unit_price",
        "created_at",
    ),
    "orders": (
        "order_id",
        "customer_id",
        "order_date",
        "order_status",
        "shipping_amount",
        "discount_amount",
        "order_total",
    ),
    "order_items": (
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
        "line_discount",
        "line_total",
    ),
}

PRIMARY_KEYS: dict[str, str] = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
}

VALID_ORDER_STATUSES: frozenset[str] = frozenset({"completed", "refunded", "cancelled"})

# Tolerance for float rounding when checking order-total consistency (NZD).
TOTAL_TOLERANCE: float = 0.01

SOURCE_FILES: dict[str, str] = {
    "customers": "customers.csv",
    "products": "products.csv",
    "orders": "orders.csv",
    "order_items": "order_items.csv",
}
