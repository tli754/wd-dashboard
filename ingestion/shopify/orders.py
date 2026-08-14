"""Order extraction from the Shopify GraphQL Admin API.

Yields analytics-relevant, PII-minimised order nodes: no customer email,
name, phone, or address (see ORDERS_QUERY in graphql_queries.py for the
exact field selection -- only ``customer { id }`` is requested).

Line items are a nested connection capped at ``LINE_ITEMS_PAGE_SIZE`` per
request. If an order has more line items than that, ``_flatten_order``
transparently fetches the remaining pages via a dedicated per-order query
rather than truncating the order -- or raises ``TruncatedConnectionError``
if that isn't possible (order vanished mid-fetch, or the item count
exceeds ``MAX_ADDITIONAL_LINE_ITEMS``, a sanity cap against a runaway
loop).
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from ingestion.shopify.client import ShopifyGraphQLClient
from ingestion.shopify.graphql_queries import ORDER_LINE_ITEMS_PAGE_QUERY, ORDERS_QUERY
from ingestion.shopify.pagination import Page, TruncatedConnectionError, paginate

ORDERS_PAGE_SIZE = 50
LINE_ITEMS_PAGE_SIZE = 50
MAX_ADDITIONAL_LINE_ITEMS = 5000


def extract_orders(
    client: ShopifyGraphQLClient,
    *,
    updated_since: str | None = None,
    page_size: int = ORDERS_PAGE_SIZE,
) -> Iterator[dict[str, Any]]:
    """Yield one flattened order node per Shopify order.

    ``updated_since`` (an ISO-8601 timestamp string), when given, is
    passed through as ``updated_at:>{updated_since}`` in Shopify's search
    syntax. Every order's ``lineItems`` is fully resolved before it's
    yielded -- see the module docstring.
    """
    search_query = f"updated_at:>{updated_since}" if updated_since else None

    def fetch_page(cursor: str | None) -> Page:
        variables = {
            "first": page_size,
            "after": cursor,
            "query": search_query,
            "lineItemsFirst": LINE_ITEMS_PAGE_SIZE,
        }
        data = client.execute(ORDERS_QUERY, variables)
        connection = data["orders"]
        nodes = [edge["node"] for edge in connection["edges"]]
        page_info = connection["pageInfo"]
        return Page(
            nodes=nodes,
            has_next_page=page_info["hasNextPage"],
            end_cursor=page_info.get("endCursor"),
        )

    for raw_order in paginate(fetch_page):
        yield _flatten_order(client, raw_order)


def _flatten_order(client: ShopifyGraphQLClient, raw_order: dict[str, Any]) -> dict[str, Any]:
    line_items_conn = raw_order.get("lineItems") or {}
    nodes = [edge["node"] for edge in line_items_conn.get("edges", [])]
    page_info = line_items_conn.get("pageInfo") or {"hasNextPage": False, "endCursor": None}

    if page_info.get("hasNextPage"):
        nodes = nodes + _fetch_remaining_line_items(
            client, raw_order["id"], page_info.get("endCursor")
        )

    order = dict(raw_order)
    # hasNextPage is always False here: either it started False, or the
    # branch above ran to completion (it raises rather than returning a
    # partial result) -- so this is a genuine "fully resolved" marker that
    # ingestion.validation.records can check independently of trusting
    # this function.
    order["lineItems"] = {"nodes": nodes, "pageInfo": {"hasNextPage": False, "endCursor": None}}
    return order


def _fetch_remaining_line_items(
    client: ShopifyGraphQLClient, order_id: str, start_cursor: str | None
) -> list[dict[str, Any]]:
    def fetch_page(cursor: str | None) -> Page:
        variables = {"id": order_id, "first": LINE_ITEMS_PAGE_SIZE, "after": cursor}
        data = client.execute(ORDER_LINE_ITEMS_PAGE_QUERY, variables)
        order_node = data.get("order")
        if order_node is None:
            raise TruncatedConnectionError(
                f"order {order_id}: could not retrieve remaining line items -- "
                "order was not found on a follow-up query, so the result would "
                "otherwise be incomplete"
            )
        connection = order_node["lineItems"]
        nodes = [edge["node"] for edge in connection["edges"]]
        page_info = connection["pageInfo"]
        return Page(
            nodes=nodes,
            has_next_page=page_info["hasNextPage"],
            end_cursor=page_info.get("endCursor"),
        )

    nodes = list(paginate(fetch_page, start_cursor=start_cursor))
    if len(nodes) > MAX_ADDITIONAL_LINE_ITEMS:
        raise TruncatedConnectionError(
            f"order {order_id}: line items exceeded the safety cap of "
            f"{MAX_ADDITIONAL_LINE_ITEMS} additional items; refusing to continue "
            "rather than silently return a partial order"
        )
    return nodes
