#!/usr/bin/env python3
"""Check that the Shopify Admin API credentials in .env actually work.

Usage (from the repository root):

    python scripts/test_shopify_connection.py

Exchanges SHOPIFY_CLIENT_ID/SHOPIFY_CLIENT_SECRET for an access token via
SHOPIFY_TOKEN_URL, then reads SHOPIFY_PRODUCTS_URL and SHOPIFY_ORDERS_URL
with it. Prints a summary and exits 1 if anything failed.
"""

from __future__ import annotations

import sys
from pathlib import Path

# Allow running as `python scripts/test_shopify_connection.py` without
# installing the package first.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingestion.shopify_client import check_connection  # noqa: E402


def main() -> int:
    result = check_connection()
    result.print_summary()
    return 0 if result.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
