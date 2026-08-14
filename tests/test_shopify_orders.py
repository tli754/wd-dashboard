"""Tests for ingestion.shopify.orders.extract_orders.

Uses fixture GraphQL response bodies (tests/fixtures/shopify_orders_page_*.json)
behind a fake ShopifyGraphQLClient -- no real HTTP or Shopify client.execute
retry/HTTP behaviour involved, that's covered in test_shopify_graphql_client.py.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from ingestion.shopify.orders import extract_orders
from ingestion.shopify.pagination import TruncatedConnectionError

FIXTURES = Path(__file__).parent / "fixtures"


def _load_fixture(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / name).read_text())["data"]


class _FakeGraphQLClient:
    """Dispatches ORDERS_QUERY vs ORDER_LINE_ITEMS_PAGE_QUERY by content."""

    def __init__(
        self,
        order_pages: list[dict[str, Any]],
        line_item_pages: dict[str, list[dict[str, Any]]] | None = None,
    ) -> None:
        self._order_pages = order_pages
        self._order_call_count = 0
        self._line_item_pages = line_item_pages or {}
        self.store_domain = "shop.myshopify.com"
        self.queries_seen: list[str] = []

    def execute(self, query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
        self.queries_seen.append(query)
        if "OrderLineItems" in query:
            order_id = variables["id"]
            pages = self._line_item_pages[order_id]
            cursor = variables.get("after")
            index = 0 if cursor is None else int(cursor)
            return pages[index]

        page = self._order_pages[self._order_call_count]
        self._order_call_count += 1
        return page


def test_extract_orders_single_page() -> None:
    page = _load_fixture("shopify_orders_page_2.json")  # hasNextPage: false
    client = _FakeGraphQLClient(order_pages=[page])

    orders = list(extract_orders(client))

    assert len(orders) == 1
    assert orders[0]["id"] == "gid://shopify/Order/1002"
    assert orders[0]["lineItems"]["nodes"][0]["sku"] == "WD-SOCK-02"
    assert orders[0]["lineItems"]["pageInfo"] == {"hasNextPage": False, "endCursor": None}


def test_extract_orders_multi_page_follows_cursor() -> None:
    page_1 = _load_fixture("shopify_orders_page_1.json")  # hasNextPage: true
    page_2 = _load_fixture("shopify_orders_page_2.json")  # hasNextPage: false
    client = _FakeGraphQLClient(order_pages=[page_1, page_2])

    orders = list(extract_orders(client))

    assert [o["id"] for o in orders] == ["gid://shopify/Order/1001", "gid://shopify/Order/1002"]


def test_extract_orders_passes_updated_since_as_search_query() -> None:
    page = _load_fixture("shopify_orders_page_2.json")
    client = _FakeGraphQLClient(order_pages=[page])
    captured_variables: list[dict[str, Any]] = []

    original_execute = client.execute

    def spying_execute(query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
        captured_variables.append(variables or {})
        return original_execute(query, variables)

    client.execute = spying_execute  # type: ignore[method-assign]

    list(extract_orders(client, updated_since="2026-08-01T00:00:00Z"))

    assert captured_variables[0]["query"] == "updated_at:>2026-08-01T00:00:00Z"


def test_extract_orders_no_customer_pii_fields() -> None:
    """Regression guard: the query/response only ever carries customer.id."""
    page = _load_fixture("shopify_orders_page_2.json")
    client = _FakeGraphQLClient(order_pages=[page])

    orders = list(extract_orders(client))

    customer = orders[0]["customer"]
    assert set(customer.keys()) == {"id"}


def test_extract_orders_resolves_truncated_line_items() -> None:
    # A first order page whose lineItems connection is truncated at 1 item.
    order_node = {
        "id": "gid://shopify/Order/9001",
        "name": "#9001",
        "createdAt": "2026-08-05T00:00:00Z",
        "updatedAt": "2026-08-05T00:00:00Z",
        "processedAt": None,
        "cancelledAt": None,
        "currencyCode": "NZD",
        "displayFinancialStatus": "PAID",
        "displayFulfillmentStatus": "UNFULFILLED",
        "customer": {"id": "gid://shopify/Customer/1"},
        "subtotalPriceSet": {"shopMoney": {"amount": "10.00", "currencyCode": "NZD"}},
        "totalDiscountsSet": {"shopMoney": {"amount": "0.00", "currencyCode": "NZD"}},
        "totalShippingPriceSet": {"shopMoney": {"amount": "0.00", "currencyCode": "NZD"}},
        "totalTaxSet": {"shopMoney": {"amount": "0.00", "currencyCode": "NZD"}},
        "totalPriceSet": {"shopMoney": {"amount": "10.00", "currencyCode": "NZD"}},
        "lineItems": {
            "pageInfo": {"hasNextPage": True, "endCursor": "0"},
            "edges": [{"node": {"id": "li-1", "quantity": 1, "sku": "A"}}],
        },
    }
    order_page = {
        "orders": {
            "pageInfo": {"hasNextPage": False, "endCursor": None},
            "edges": [{"node": order_node}],
        }
    }

    line_item_pages = {
        "gid://shopify/Order/9001": [
            {
                "order": {
                    "id": "gid://shopify/Order/9001",
                    "lineItems": {
                        "pageInfo": {"hasNextPage": False, "endCursor": None},
                        "edges": [{"node": {"id": "li-2", "quantity": 1, "sku": "B"}}],
                    },
                }
            }
        ]
    }
    client = _FakeGraphQLClient(order_pages=[order_page], line_item_pages=line_item_pages)

    orders = list(extract_orders(client))

    assert len(orders) == 1
    item_ids = [n["id"] for n in orders[0]["lineItems"]["nodes"]]
    assert item_ids == ["li-1", "li-2"]
    assert orders[0]["lineItems"]["pageInfo"]["hasNextPage"] is False


def test_extract_orders_raises_when_line_items_cannot_be_completed() -> None:
    order_node = {
        "id": "gid://shopify/Order/9002",
        "name": "#9002",
        "createdAt": "2026-08-05T00:00:00Z",
        "updatedAt": "2026-08-05T00:00:00Z",
        "processedAt": None,
        "cancelledAt": None,
        "currencyCode": "NZD",
        "displayFinancialStatus": "PAID",
        "displayFulfillmentStatus": "UNFULFILLED",
        "customer": {"id": "gid://shopify/Customer/1"},
        "subtotalPriceSet": {"shopMoney": {"amount": "10.00", "currencyCode": "NZD"}},
        "totalDiscountsSet": {"shopMoney": {"amount": "0.00", "currencyCode": "NZD"}},
        "totalShippingPriceSet": {"shopMoney": {"amount": "0.00", "currencyCode": "NZD"}},
        "totalTaxSet": {"shopMoney": {"amount": "0.00", "currencyCode": "NZD"}},
        "totalPriceSet": {"shopMoney": {"amount": "10.00", "currencyCode": "NZD"}},
        "lineItems": {
            "pageInfo": {"hasNextPage": True, "endCursor": "0"},
            "edges": [{"node": {"id": "li-1", "quantity": 1, "sku": "A"}}],
        },
    }
    order_page = {
        "orders": {
            "pageInfo": {"hasNextPage": False, "endCursor": None},
            "edges": [{"node": order_node}],
        }
    }

    # order() returns None on the follow-up query -- simulates the order
    # vanishing (or a schema surprise) mid-fetch.
    line_item_pages = {"gid://shopify/Order/9002": [{"order": None}]}
    client = _FakeGraphQLClient(order_pages=[order_page], line_item_pages=line_item_pages)

    with pytest.raises(TruncatedConnectionError, match="9002"):
        list(extract_orders(client))
