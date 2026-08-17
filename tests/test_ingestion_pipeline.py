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


class _RecordingShopifyClient(_StubShopifyClient):
    """Like _StubShopifyClient, but records the GraphQL variables it was called with."""

    def __init__(self) -> None:
        self.seen_variables: list[dict[str, Any]] = []

    def execute(self, query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
        self.seen_variables.append(variables or {})
        return super().execute(query, variables)


class _EmptyShopifyClient:
    store_domain = "shop.myshopify.com"

    def execute(self, query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
        if "orders(" in query:
            return {"orders": {"pageInfo": {"hasNextPage": False, "endCursor": None}, "edges": []}}
        return {"products": {"pageInfo": {"hasNextPage": False, "endCursor": None}, "edges": []}}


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
    monkeypatch.setattr(pipeline_module, "advance_watermark", lambda *a, **k: None)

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
    monkeypatch.setattr(pipeline_module, "read_watermark", lambda *a, **k: None)
    monkeypatch.setattr(pipeline_module, "advance_watermark", lambda *a, **k: None)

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
    monkeypatch.setattr(pipeline_module, "read_watermark", lambda *a, **k: None)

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


def test_missing_updated_since_reads_and_uses_the_persisted_watermark(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    @contextmanager
    def fake_snowflake_connection(config=None):
        yield object()

    def fake_read_watermark(conn, *, entity, shop_domain):
        assert entity == "orders"
        assert shop_domain == "shop.myshopify.com"
        return "2026-08-01T00:00:00+00:00"

    def fake_advance_watermark(conn, *, entity, shop_domain, new_value):
        pass

    def fake_load_jsonl_to_snowflake(
        conn, *, entity, jsonl_path, shop_domain, ingestion_run_id, expected_record_count
    ):
        return LoadResult(
            entity=entity, table_fqn="x", rows_loaded=expected_record_count, stage_path="x"
        )

    monkeypatch.setattr(pipeline_module, "snowflake_connection", fake_snowflake_connection)
    monkeypatch.setattr(pipeline_module, "read_watermark", fake_read_watermark)
    monkeypatch.setattr(pipeline_module, "advance_watermark", fake_advance_watermark)
    monkeypatch.setattr(pipeline_module, "load_jsonl_to_snowflake", fake_load_jsonl_to_snowflake)

    client = _RecordingShopifyClient()
    result = run_shopify_ingestion(
        entities=["orders"],
        updated_since=None,
        dry_run=False,
        keep_jsonl=False,
        shopify_client=client,
        snowflake_config=object(),
        ingestion_run_id="wm000000wm000000",
        base_tmp_dir=tmp_path,
    )

    assert result.success is True
    assert client.seen_variables[0]["query"] == "updated_at:>2026-08-01T00:00:00+00:00"


def test_explicit_updated_since_skips_watermark_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    @contextmanager
    def fake_snowflake_connection(config=None):
        yield object()

    def boom_read_watermark(*a, **k):
        raise AssertionError("read_watermark must not be called when --updated-since is given")

    def fake_advance_watermark(conn, *, entity, shop_domain, new_value):
        pass

    def fake_load_jsonl_to_snowflake(
        conn, *, entity, jsonl_path, shop_domain, ingestion_run_id, expected_record_count
    ):
        return LoadResult(
            entity=entity, table_fqn="x", rows_loaded=expected_record_count, stage_path="x"
        )

    monkeypatch.setattr(pipeline_module, "snowflake_connection", fake_snowflake_connection)
    monkeypatch.setattr(pipeline_module, "read_watermark", boom_read_watermark)
    monkeypatch.setattr(pipeline_module, "advance_watermark", fake_advance_watermark)
    monkeypatch.setattr(pipeline_module, "load_jsonl_to_snowflake", fake_load_jsonl_to_snowflake)

    client = _RecordingShopifyClient()
    result = run_shopify_ingestion(
        entities=["orders"],
        updated_since="2026-08-05T00:00:00Z",
        dry_run=False,
        keep_jsonl=False,
        shopify_client=client,
        snowflake_config=object(),
        ingestion_run_id="wm100000wm100000",
        base_tmp_dir=tmp_path,
    )

    assert result.success is True
    assert client.seen_variables[0]["query"] == "updated_at:>2026-08-05T00:00:00Z"


def test_successful_load_advances_watermark_to_max_source_updated_at(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    @contextmanager
    def fake_snowflake_connection(config=None):
        yield object()

    advanced: list[dict[str, Any]] = []

    def fake_read_watermark(conn, *, entity, shop_domain):
        return None

    def fake_advance_watermark(conn, *, entity, shop_domain, new_value):
        advanced.append({"entity": entity, "shop_domain": shop_domain, "new_value": new_value})

    def fake_load_jsonl_to_snowflake(
        conn, *, entity, jsonl_path, shop_domain, ingestion_run_id, expected_record_count
    ):
        return LoadResult(
            entity=entity, table_fqn="x", rows_loaded=expected_record_count, stage_path="x"
        )

    monkeypatch.setattr(pipeline_module, "snowflake_connection", fake_snowflake_connection)
    monkeypatch.setattr(pipeline_module, "read_watermark", fake_read_watermark)
    monkeypatch.setattr(pipeline_module, "advance_watermark", fake_advance_watermark)
    monkeypatch.setattr(pipeline_module, "load_jsonl_to_snowflake", fake_load_jsonl_to_snowflake)

    result = run_shopify_ingestion(
        entities=["orders"],
        updated_since=None,
        dry_run=False,
        keep_jsonl=False,
        shopify_client=_StubShopifyClient(),
        snowflake_config=object(),
        ingestion_run_id="wm200000wm200000",
        base_tmp_dir=tmp_path,
    )

    assert result.success is True
    assert len(advanced) == 1
    assert advanced[0]["entity"] == "orders"
    assert advanced[0]["shop_domain"] == "shop.myshopify.com"
    # ORDER_PAGE's single order has updatedAt="2026-08-01T00:00:00Z"
    assert advanced[0]["new_value"] == "2026-08-01T00:00:00Z"


def test_load_failure_does_not_advance_watermark(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    @contextmanager
    def fake_snowflake_connection(config=None):
        yield object()

    advanced: list[dict[str, Any]] = []

    def fake_read_watermark(conn, *, entity, shop_domain):
        return None

    # Recorded rather than raised: an AssertionError here would be swallowed by
    # _run_entity's per-entity `except Exception` and would itself produce the
    # failed run this test asserts, so a wrongly-called advance_watermark would
    # go undetected.
    def recording_advance_watermark(conn, *, entity, shop_domain, new_value):
        advanced.append({"entity": entity, "shop_domain": shop_domain, "new_value": new_value})

    def failing_loader(*a, **k):
        raise RuntimeError("Snowflake unreachable")

    monkeypatch.setattr(pipeline_module, "snowflake_connection", fake_snowflake_connection)
    monkeypatch.setattr(pipeline_module, "read_watermark", fake_read_watermark)
    monkeypatch.setattr(pipeline_module, "advance_watermark", recording_advance_watermark)
    monkeypatch.setattr(pipeline_module, "load_jsonl_to_snowflake", failing_loader)

    result = run_shopify_ingestion(
        entities=["orders"],
        updated_since=None,
        dry_run=False,
        keep_jsonl=False,
        shopify_client=_StubShopifyClient(),
        snowflake_config=object(),
        ingestion_run_id="wm300000wm300000",
        base_tmp_dir=tmp_path,
    )

    assert result.success is False
    assert advanced == []


def test_partial_validation_failure_with_successful_load_does_not_advance_watermark(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A dropped record must never let the watermark skip past it.

    Even though the clean subset loads successfully, validation dropped a
    record here -- so the watermark must stay exactly where it was, letting
    the next run re-extract (and re-load) this window's clean records too.
    """
    from contextlib import contextmanager

    @contextmanager
    def fake_snowflake_connection(config=None):
        yield object()

    advanced: list[dict[str, Any]] = []

    def fake_read_watermark(conn, *, entity, shop_domain):
        return None

    def recording_advance_watermark(conn, *, entity, shop_domain, new_value):
        advanced.append({"entity": entity, "shop_domain": shop_domain, "new_value": new_value})

    def fake_load_jsonl_to_snowflake(
        conn, *, entity, jsonl_path, shop_domain, ingestion_run_id, expected_record_count
    ):
        return LoadResult(
            entity=entity, table_fqn="x", rows_loaded=expected_record_count, stage_path="x"
        )

    monkeypatch.setattr(pipeline_module, "snowflake_connection", fake_snowflake_connection)
    monkeypatch.setattr(pipeline_module, "read_watermark", fake_read_watermark)
    monkeypatch.setattr(pipeline_module, "advance_watermark", recording_advance_watermark)
    monkeypatch.setattr(pipeline_module, "load_jsonl_to_snowflake", fake_load_jsonl_to_snowflake)

    class _PartiallyInvalidClient:
        store_domain = "shop.myshopify.com"

        def execute(self, query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
            if "orders(" in query:
                return ORDER_PAGE_WITH_ONE_BAD_RECORD
            return PRODUCT_PAGE

    result = run_shopify_ingestion(
        entities=["orders"],
        updated_since=None,
        dry_run=False,
        keep_jsonl=False,
        shopify_client=_PartiallyInvalidClient(),
        snowflake_config=object(),
        ingestion_run_id="wm600000wm600000",
        base_tmp_dir=tmp_path,
    )

    entity_result = result.results[0]
    # The clean record still loaded successfully...
    assert entity_result.loaded_count == 1
    # ...but the entity is not-ok (a record was dropped) and the watermark
    # must not have advanced at all.
    assert entity_result.ok is False
    assert advanced == []


def test_zero_records_is_a_success_that_does_not_advance_watermark(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    @contextmanager
    def fake_snowflake_connection(config=None):
        yield object()

    def fake_read_watermark(conn, *, entity, shop_domain):
        return "2026-08-01T00:00:00Z"

    def boom_advance_watermark(*a, **k):
        raise AssertionError("advance_watermark must not be called when nothing was loaded")

    def fake_load_jsonl_to_snowflake(
        conn, *, entity, jsonl_path, shop_domain, ingestion_run_id, expected_record_count
    ):
        return LoadResult(entity=entity, table_fqn="x", rows_loaded=0, stage_path="x")

    monkeypatch.setattr(pipeline_module, "snowflake_connection", fake_snowflake_connection)
    monkeypatch.setattr(pipeline_module, "read_watermark", fake_read_watermark)
    monkeypatch.setattr(pipeline_module, "advance_watermark", boom_advance_watermark)
    monkeypatch.setattr(pipeline_module, "load_jsonl_to_snowflake", fake_load_jsonl_to_snowflake)

    result = run_shopify_ingestion(
        entities=["orders"],
        updated_since=None,
        dry_run=False,
        keep_jsonl=False,
        shopify_client=_EmptyShopifyClient(),
        snowflake_config=object(),
        ingestion_run_id="wm400000wm400000",
        base_tmp_dir=tmp_path,
    )

    assert result.success is True
    assert result.results[0].loaded_count == 0


def test_advance_watermark_failure_after_successful_load_reports_entity_as_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    @contextmanager
    def fake_snowflake_connection(config=None):
        yield object()

    def fake_read_watermark(conn, *, entity, shop_domain):
        return None

    def failing_advance_watermark(conn, *, entity, shop_domain, new_value):
        raise RuntimeError("transient Snowflake error writing INGESTION_WATERMARKS")

    def fake_load_jsonl_to_snowflake(
        conn, *, entity, jsonl_path, shop_domain, ingestion_run_id, expected_record_count
    ):
        return LoadResult(
            entity=entity, table_fqn="x", rows_loaded=expected_record_count, stage_path="x"
        )

    monkeypatch.setattr(pipeline_module, "snowflake_connection", fake_snowflake_connection)
    monkeypatch.setattr(pipeline_module, "read_watermark", fake_read_watermark)
    monkeypatch.setattr(pipeline_module, "advance_watermark", failing_advance_watermark)
    monkeypatch.setattr(pipeline_module, "load_jsonl_to_snowflake", fake_load_jsonl_to_snowflake)

    result = run_shopify_ingestion(
        entities=["orders"],
        updated_since=None,
        dry_run=False,
        keep_jsonl=False,
        shopify_client=_StubShopifyClient(),
        snowflake_config=object(),
        ingestion_run_id="wm500000wm500000",
        base_tmp_dir=tmp_path,
    )

    assert result.success is False
    entity_result = result.results[0]
    assert entity_result.ok is False
    assert "transient Snowflake error writing INGESTION_WATERMARKS" in entity_result.error
