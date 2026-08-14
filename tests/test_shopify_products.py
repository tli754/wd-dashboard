"""Tests for ingestion.shopify.products.extract_products."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from ingestion.shopify.pagination import TruncatedConnectionError
from ingestion.shopify.products import extract_products

FIXTURES = Path(__file__).parent / "fixtures"


def _load_fixture(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / name).read_text())["data"]


class _FakeGraphQLClient:
    def __init__(
        self,
        product_pages: list[dict[str, Any]],
        variant_pages: dict[str, list[dict[str, Any]]] | None = None,
    ) -> None:
        self._product_pages = product_pages
        self._call_count = 0
        self._variant_pages = variant_pages or {}
        self.store_domain = "shop.myshopify.com"

    def execute(self, query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
        if "ProductVariants" in query:
            product_id = variables["id"]
            pages = self._variant_pages[product_id]
            cursor = variables.get("after")
            index = 0 if cursor is None else int(cursor)
            return pages[index]

        page = self._product_pages[self._call_count]
        self._call_count += 1
        return page


def test_extract_products_single_page_multiple_products() -> None:
    page = _load_fixture("shopify_products.json")
    client = _FakeGraphQLClient(product_pages=[page])

    products = list(extract_products(client))

    assert [p["id"] for p in products] == [
        "gid://shopify/Product/3001",
        "gid://shopify/Product/3002",
    ]
    assert products[0]["variants"]["nodes"][0]["sku"] == "WD-BOOT-01"
    assert products[0]["variants"]["pageInfo"] == {"hasNextPage": False, "endCursor": None}


def test_extract_products_multi_page_follows_cursor() -> None:
    page_1 = {
        "products": {
            "pageInfo": {"hasNextPage": True, "endCursor": "cursor-a"},
            "edges": [
                {
                    "node": {
                        "id": "gid://shopify/Product/1",
                        "title": "A",
                        "handle": "a",
                        "status": "ACTIVE",
                        "vendor": "WD",
                        "productType": "T",
                        "createdAt": "2026-01-01T00:00:00Z",
                        "updatedAt": "2026-01-01T00:00:00Z",
                        "tags": [],
                        "variants": {
                            "pageInfo": {"hasNextPage": False, "endCursor": None},
                            "edges": [],
                        },
                    }
                }
            ],
        }
    }
    page_2 = {
        "products": {
            "pageInfo": {"hasNextPage": False, "endCursor": None},
            "edges": [
                {
                    "node": {
                        "id": "gid://shopify/Product/2",
                        "title": "B",
                        "handle": "b",
                        "status": "ACTIVE",
                        "vendor": "WD",
                        "productType": "T",
                        "createdAt": "2026-01-02T00:00:00Z",
                        "updatedAt": "2026-01-02T00:00:00Z",
                        "tags": [],
                        "variants": {
                            "pageInfo": {"hasNextPage": False, "endCursor": None},
                            "edges": [],
                        },
                    }
                }
            ],
        }
    }
    client = _FakeGraphQLClient(product_pages=[page_1, page_2])

    products = list(extract_products(client))

    assert [p["id"] for p in products] == ["gid://shopify/Product/1", "gid://shopify/Product/2"]


def test_extract_products_resolves_truncated_variants() -> None:
    product_node = {
        "id": "gid://shopify/Product/9001",
        "title": "Many Variants",
        "handle": "many-variants",
        "status": "ACTIVE",
        "vendor": "WD",
        "productType": "T",
        "createdAt": "2026-01-01T00:00:00Z",
        "updatedAt": "2026-01-01T00:00:00Z",
        "tags": [],
        "variants": {
            "pageInfo": {"hasNextPage": True, "endCursor": "0"},
            "edges": [{"node": {"id": "v-1", "title": "S", "sku": "A", "price": "1.00"}}],
        },
    }
    product_page = {
        "products": {
            "pageInfo": {"hasNextPage": False, "endCursor": None},
            "edges": [{"node": product_node}],
        }
    }
    variant_pages = {
        "gid://shopify/Product/9001": [
            {
                "product": {
                    "id": "gid://shopify/Product/9001",
                    "variants": {
                        "pageInfo": {"hasNextPage": False, "endCursor": None},
                        "edges": [
                            {"node": {"id": "v-2", "title": "M", "sku": "B", "price": "2.00"}}
                        ],
                    },
                }
            }
        ]
    }
    client = _FakeGraphQLClient(product_pages=[product_page], variant_pages=variant_pages)

    products = list(extract_products(client))

    variant_ids = [v["id"] for v in products[0]["variants"]["nodes"]]
    assert variant_ids == ["v-1", "v-2"]
    assert products[0]["variants"]["pageInfo"]["hasNextPage"] is False


def test_extract_products_raises_when_variants_cannot_be_completed() -> None:
    product_node = {
        "id": "gid://shopify/Product/9002",
        "title": "Broken",
        "handle": "broken",
        "status": "ACTIVE",
        "vendor": "WD",
        "productType": "T",
        "createdAt": "2026-01-01T00:00:00Z",
        "updatedAt": "2026-01-01T00:00:00Z",
        "tags": [],
        "variants": {
            "pageInfo": {"hasNextPage": True, "endCursor": "0"},
            "edges": [{"node": {"id": "v-1", "title": "S", "sku": "A", "price": "1.00"}}],
        },
    }
    product_page = {
        "products": {
            "pageInfo": {"hasNextPage": False, "endCursor": None},
            "edges": [{"node": product_node}],
        }
    }
    variant_pages = {"gid://shopify/Product/9002": [{"product": None}]}
    client = _FakeGraphQLClient(product_pages=[product_page], variant_pages=variant_pages)

    with pytest.raises(TruncatedConnectionError, match="9002"):
        list(extract_products(client))
