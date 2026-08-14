"""Product extraction from the Shopify GraphQL Admin API.

Mirrors ``ingestion/shopify/orders.py``: variants are a nested connection
capped at ``VARIANTS_PAGE_SIZE`` per request, transparently continued via
a per-product query when truncated, or a clear ``TruncatedConnectionError``
if that isn't possible.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from ingestion.shopify.client import ShopifyGraphQLClient
from ingestion.shopify.graphql_queries import PRODUCT_VARIANTS_PAGE_QUERY, PRODUCTS_QUERY
from ingestion.shopify.pagination import Page, TruncatedConnectionError, paginate

PRODUCTS_PAGE_SIZE = 50
VARIANTS_PAGE_SIZE = 50
MAX_ADDITIONAL_VARIANTS = 2000


def extract_products(
    client: ShopifyGraphQLClient,
    *,
    updated_since: str | None = None,
    page_size: int = PRODUCTS_PAGE_SIZE,
) -> Iterator[dict[str, Any]]:
    """Yield one flattened product node per Shopify product.

    ``updated_since`` (an ISO-8601 timestamp string), when given, is
    passed through as ``updated_at:>{updated_since}`` in Shopify's search
    syntax. Every product's ``variants`` is fully resolved before it's
    yielded.
    """
    search_query = f"updated_at:>{updated_since}" if updated_since else None

    def fetch_page(cursor: str | None) -> Page:
        variables = {
            "first": page_size,
            "after": cursor,
            "query": search_query,
            "variantsFirst": VARIANTS_PAGE_SIZE,
        }
        data = client.execute(PRODUCTS_QUERY, variables)
        connection = data["products"]
        nodes = [edge["node"] for edge in connection["edges"]]
        page_info = connection["pageInfo"]
        return Page(
            nodes=nodes,
            has_next_page=page_info["hasNextPage"],
            end_cursor=page_info.get("endCursor"),
        )

    for raw_product in paginate(fetch_page):
        yield _flatten_product(client, raw_product)


def _flatten_product(client: ShopifyGraphQLClient, raw_product: dict[str, Any]) -> dict[str, Any]:
    variants_conn = raw_product.get("variants") or {}
    nodes = [edge["node"] for edge in variants_conn.get("edges", [])]
    page_info = variants_conn.get("pageInfo") or {"hasNextPage": False, "endCursor": None}

    if page_info.get("hasNextPage"):
        nodes = nodes + _fetch_remaining_variants(
            client, raw_product["id"], page_info.get("endCursor")
        )

    product = dict(raw_product)
    product["variants"] = {"nodes": nodes, "pageInfo": {"hasNextPage": False, "endCursor": None}}
    return product


def _fetch_remaining_variants(
    client: ShopifyGraphQLClient, product_id: str, start_cursor: str | None
) -> list[dict[str, Any]]:
    def fetch_page(cursor: str | None) -> Page:
        variables = {"id": product_id, "first": VARIANTS_PAGE_SIZE, "after": cursor}
        data = client.execute(PRODUCT_VARIANTS_PAGE_QUERY, variables)
        product_node = data.get("product")
        if product_node is None:
            raise TruncatedConnectionError(
                f"product {product_id}: could not retrieve remaining variants -- "
                "product was not found on a follow-up query, so the result would "
                "otherwise be incomplete"
            )
        connection = product_node["variants"]
        nodes = [edge["node"] for edge in connection["edges"]]
        page_info = connection["pageInfo"]
        return Page(
            nodes=nodes,
            has_next_page=page_info["hasNextPage"],
            end_cursor=page_info.get("endCursor"),
        )

    nodes = list(paginate(fetch_page, start_cursor=start_cursor))
    if len(nodes) > MAX_ADDITIONAL_VARIANTS:
        raise TruncatedConnectionError(
            f"product {product_id}: variants exceeded the safety cap of "
            f"{MAX_ADDITIONAL_VARIANTS} additional items; refusing to continue "
            "rather than silently return a partial product"
        )
    return nodes
