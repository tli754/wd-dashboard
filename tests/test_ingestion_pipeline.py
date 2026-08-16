"""End-to-end tests for ingestion.shopify_pipeline.run_shopify_ingestion.

Fully mocked: a fake ShopifyGraphQLClient (no HTTP) and monkeypatched
Snowflake connection/loader (no real connector, no real credentials).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

import ingestion.shopify_pipeline as pipeline_module
from ingestion.shopify.pagination import TruncatedConnectionError
from ingestion.shopify_pipeline import run_shopify_ingestion
from ingestion.snowflake.loader import LoadResult

ORDER_PAGE = {
    "orders": {
        "pageInfo": {"hasNextPage": False, "endCursor": None},
        "edges": [
            {
                "node": {
                    "id": "gid://shopify/Order/1",
                    "name": "#1",
                    "createdAt": "2026-08-01T00:00:00Z",
                    "updatedAt": "2026-08-01T00:00:00Z",
                    "processedAt": "2026-08-01T00:00:00Z",
                    "cancelledAt": None,
                    "currencyCode": "NZD",
                    "displayFinancialStatus": "PAID",
                    "displayFulfillmentStatus": "FULFILLED",
                    "customer": {"id": "gid://shopify/Customer/1"},
                    "subtotalPriceSet": {"shopMoney": {"amount": "10.00", "currencyCode": "NZD"}},
                    "totalDiscountsSet": {"shopMoney": {"amount": "0.00", "currencyCode": "NZD"}},
                    "totalShippingPriceSet": {
                        "shopMoney": {"amount": "0.00", "currencyCode": "NZD"}
                    },
                    "totalTaxSet": {"shopMoney": {"amount": "0.00", "currencyCode": "NZD"}},
                    "totalPriceSet": {"shopMoney": {"amount": "10.00", "currencyCode": "NZD"}},
                    "lineItems": {
                        "pageInfo": {"hasNextPage": False, "endCursor": None},
                        "edges": [
                            {
                                "node": {
                                    "id": "li-1",
                                    "quantity": 1,
                                    "sku": "A",
                                    "product": {"id": "gid://shopify/Product/1"},
                                    "variant": {"id": "gid://shopify/ProductVariant/1"},
                                    "originalUnitPriceSet": {"shopMoney": {"amount": "10.00"}},
                                    "discountedTotalSet": {"shopMoney": {"amount": "10.00"}},
                                }
                            }
                        ],
                    },
                }
            }
        ],
    }
}

PRODUCT_PAGE = {
    "products": {
        "pageInfo": {"hasNextPage": False, "endCursor": None},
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
                        "edges": [
                            {
                                "node": {
                                    "id": "v-1",
                                    "title": "S",
                                    "sku": "A",
                                    "price": "10.00",
                                    "compareAtPrice": None,
                                    "inventoryQuantity": 5,
                                }
                            }
                        ],
                    },
                }
            }
        ],
    }
}


class _StubShopifyClient:
    store_domain = "shop.myshopify.com"

    def execute(self, query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
        if "orders(" in query:
            return ORDER_PAGE
        if "products(" in query:
            return PRODUCT_PAGE
        raise AssertionError(f"unexpected query: {query}")


ORDER_PAGE_WITH_ONE_BAD_RECORD = {
    "orders": {
        "pageInfo": {"hasNextPage": False, "endCursor": None},
        "edges": [
            ORDER_PAGE["orders"]["edges"][0],
            # Duplicate id of the first order -- dropped by _dedupe_by_id
            # as a per-record validation issue, not a structural error.
            ORDER_PAGE["orders"]["edges"][0],
        ],
    }
}


class _FailingShopifyClient:
    store_domain = "shop.myshopify.com"

    def execute(self, query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
        raise TruncatedConnectionError("simulated extraction failure")


def test_dry_run_extracts_validates_writes_jsonl_and_skips_snowflake(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def boom_connection(*a, **k):
        raise AssertionError("dry-run must never open a Snowflake connection")

    def boom_loader(*a, **k):
        raise AssertionError("dry-run must never call the Snowflake loader")

    monkeypatch.setattr(pipeline_module, "snowflake_connection", boom_connection)
    monkeypatch.setattr(pipeline_module, "load_jsonl_to_snowflake", boom_loader)

    result = run_shopify_ingestion(
        entities=["orders", "products"],
        updated_since=None,
        dry_run=True,
        keep_jsonl=False,
        shopify_client=_StubShopifyClient(),
        ingestion_run_id="deadbeef00000000",
        base_tmp_dir=tmp_path,
    )

    assert result.success is True
    for entity_result in result.results:
        assert entity_result.ok is True
        assert entity_result.loaded_count is None
        assert entity_result.jsonl_path.exists()  # dry-run always retains JSONL

    orders_path = tmp_path / "deadbeef00000000" / "shopify_orders.jsonl"
    products_path = tmp_path / "deadbeef00000000" / "shopify_products.jsonl"
    assert orders_path.read_text().strip() != ""
    assert products_path.read_text().strip() != ""


def test_successful_end_to_end_pipeline_loads_and_cleans_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    @contextmanager
    def fake_snowflake_connection(config=None):
        yield object()

    def fake_load_jsonl_to_snowflake(
        conn, *, entity, jsonl_path, shop_domain, ingestion_run_id, expected_record_count
    ):
        return LoadResult(
            entity=entity,
            table_fqn=f"WD_ANALYTICS.RAW.SHOPIFY_{entity.upper()}",
            rows_loaded=expected_record_count,
            stage_path=f"@%SHOPIFY_{entity.upper()}/{ingestion_run_id}",
        )

    monkeypatch.setattr(pipeline_module, "snowflake_connection", fake_snowflake_connection)
    monkeypatch.setattr(pipeline_module, "load_jsonl_to_snowflake", fake_load_jsonl_to_snowflake)

    result = run_shopify_ingestion(
        entities=["orders", "products"],
        updated_since="2026-08-01T00:00:00Z",
        dry_run=False,
        keep_jsonl=False,
        shopify_client=_StubShopifyClient(),
        snowflake_config=object(),
        ingestion_run_id="cafebabe00000000",
        base_tmp_dir=tmp_path,
    )

    assert result.success is True
    for entity_result in result.results:
        assert entity_result.ok is True
        assert entity_result.loaded_count == 1
        assert not entity_result.jsonl_path.exists()  # cleaned up after successful load

    run_dir = tmp_path / "cafebabe00000000"
    assert not run_dir.exists()  # emptied and removed


def test_keep_jsonl_retains_file_after_successful_load(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    @contextmanager
    def fake_snowflake_connection(config=None):
        yield object()

    def fake_load_jsonl_to_snowflake(
        conn, *, entity, jsonl_path, shop_domain, ingestion_run_id, expected_record_count
    ):
        return LoadResult(
            entity=entity, table_fqn="x", rows_loaded=expected_record_count, stage_path="x"
        )

    monkeypatch.setattr(pipeline_module, "snowflake_connection", fake_snowflake_connection)
    monkeypatch.setattr(pipeline_module, "load_jsonl_to_snowflake", fake_load_jsonl_to_snowflake)

    result = run_shopify_ingestion(
        entities=["orders"],
        updated_since=None,
        dry_run=False,
        keep_jsonl=True,
        shopify_client=_StubShopifyClient(),
        snowflake_config=object(),
        ingestion_run_id="ab00ab00ab00ab00",
        base_tmp_dir=tmp_path,
    )

    assert result.results[0].jsonl_path.exists()


def test_failure_retains_local_jsonl_and_reports_non_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def failing_loader(*a, **k):
        raise RuntimeError("Snowflake unreachable")

    monkeypatch.setattr(pipeline_module, "load_jsonl_to_snowflake", failing_loader)

    from contextlib import contextmanager

    @contextmanager
    def fake_snowflake_connection(config=None):
        yield object()

    monkeypatch.setattr(pipeline_module, "snowflake_connection", fake_snowflake_connection)

    result = run_shopify_ingestion(
        entities=["orders"],
        updated_since=None,
        dry_run=False,
        keep_jsonl=False,
        shopify_client=_StubShopifyClient(),
        snowflake_config=object(),
        ingestion_run_id="fa11fa11fa11fa11",
        base_tmp_dir=tmp_path,
    )

    assert result.success is False
    entity_result = result.results[0]
    assert entity_result.ok is False
    assert "Snowflake unreachable" in entity_result.error
    assert entity_result.jsonl_path.exists()  # never deleted on failure


def test_extraction_failure_is_captured_per_entity_not_raised(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result = run_shopify_ingestion(
        entities=["orders"],
        updated_since=None,
        dry_run=True,
        keep_jsonl=False,
        shopify_client=_FailingShopifyClient(),
        ingestion_run_id="0ff1ce000ff1ce00",
        base_tmp_dir=tmp_path,
    )

    assert result.success is False
    assert "simulated extraction failure" in result.results[0].error


def test_partial_validation_failure_still_writes_the_clean_records(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class _PartiallyInvalidClient:
        store_domain = "shop.myshopify.com"

        def execute(self, query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
            if "orders(" in query:
                return ORDER_PAGE_WITH_ONE_BAD_RECORD
            return PRODUCT_PAGE

    result = run_shopify_ingestion(
        entities=["orders"],
        updated_since=None,
        dry_run=True,
        keep_jsonl=False,
        shopify_client=_PartiallyInvalidClient(),
        ingestion_run_id="badd0000badd0000",
        base_tmp_dir=tmp_path,
    )

    entity_result = result.results[0]
    assert entity_result.extracted_count == 2
    # The one clean record must still be written, not discarded along with
    # the bad one.
    assert entity_result.written_count == 1
    assert entity_result.jsonl_path.exists()
    lines = entity_result.jsonl_path.read_text().strip().splitlines()
    assert len(lines) == 1
    # A partial drop is still reported as a non-passing entity, mirroring
    # ingestion/pipeline.py's success = not issues convention.
    assert entity_result.ok is False
    assert "duplicate id" in entity_result.error


def test_one_entity_failure_does_not_block_the_other(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class _MixedClient:
        store_domain = "shop.myshopify.com"

        def execute(self, query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
            if "orders(" in query:
                raise TruncatedConnectionError("orders broken")
            return PRODUCT_PAGE

    result = run_shopify_ingestion(
        entities=["orders", "products"],
        updated_since=None,
        dry_run=True,
        keep_jsonl=False,
        shopify_client=_MixedClient(),
        ingestion_run_id="1234abcd1234abcd",
        base_tmp_dir=tmp_path,
    )

    by_entity = {r.entity: r for r in result.results}
    assert by_entity["orders"].ok is False
    assert by_entity["products"].ok is True
    assert result.success is False
