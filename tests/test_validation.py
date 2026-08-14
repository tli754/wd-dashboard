"""Tests for ingestion.validation.records."""

from __future__ import annotations

from typing import Any

from ingestion.validation.records import validate_order_records, validate_product_records


def _order_record(**overrides: Any) -> dict[str, Any]:
    record = {
        "shop_domain": "shop.myshopify.com",
        "shopify_order_id": "gid://shopify/Order/1",
        "source_updated_at": "2026-08-01T00:00:00+00:00",
        "ingestion_run_id": "run123",
        "payload": {
            "id": "gid://shopify/Order/1",
            "subtotalPriceSet": {"shopMoney": {"amount": "10.00", "currencyCode": "NZD"}},
            "totalDiscountsSet": {"shopMoney": {"amount": "0.00", "currencyCode": "NZD"}},
            "totalShippingPriceSet": {"shopMoney": {"amount": "0.00", "currencyCode": "NZD"}},
            "totalTaxSet": {"shopMoney": {"amount": "0.00", "currencyCode": "NZD"}},
            "totalPriceSet": {"shopMoney": {"amount": "10.00", "currencyCode": "NZD"}},
            "lineItems": {
                "pageInfo": {"hasNextPage": False, "endCursor": None},
                "nodes": [
                    {
                        "id": "li-1",
                        "quantity": 1,
                        "sku": "A",
                        "originalUnitPriceSet": {"shopMoney": {"amount": "10.00"}},
                        "discountedTotalSet": {"shopMoney": {"amount": "10.00"}},
                    }
                ],
            },
        },
    }
    record.update(overrides)
    return record


def _product_record(**overrides: Any) -> dict[str, Any]:
    record = {
        "shop_domain": "shop.myshopify.com",
        "shopify_product_id": "gid://shopify/Product/1",
        "source_updated_at": "2026-08-01T00:00:00+00:00",
        "ingestion_run_id": "run123",
        "payload": {
            "id": "gid://shopify/Product/1",
            "variants": {
                "pageInfo": {"hasNextPage": False, "endCursor": None},
                "nodes": [{"id": "v-1", "price": "10.00"}],
            },
        },
    }
    record.update(overrides)
    return record


# --- orders ---------------------------------------------------------------


def test_valid_order_record_passes() -> None:
    clean, issues = validate_order_records([_order_record()])

    assert issues == []
    assert len(clean) == 1


def test_order_missing_shopify_id_is_rejected() -> None:
    record = _order_record()
    del record["shopify_order_id"]

    clean, issues = validate_order_records([record])

    assert clean == []
    assert any("shopify_order_id" in i.message for i in issues)


def test_order_empty_shopify_id_is_rejected() -> None:
    clean, issues = validate_order_records([_order_record(shopify_order_id="")])

    assert clean == []
    assert any("non-empty" in i.message for i in issues)


def test_order_invalid_timestamp_is_rejected() -> None:
    clean, issues = validate_order_records([_order_record(source_updated_at="not-a-timestamp")])

    assert clean == []
    assert any("source_updated_at" in i.message for i in issues)


def test_order_naive_timestamp_is_rejected() -> None:
    clean, issues = validate_order_records([_order_record(source_updated_at="2026-08-01T00:00:00")])

    assert clean == []
    assert any("timezone-aware" in i.message for i in issues)


def test_order_payload_id_mismatch_is_rejected() -> None:
    record = _order_record()
    record["payload"] = {**record["payload"], "id": "gid://shopify/Order/999"}

    clean, issues = validate_order_records([record])

    assert clean == []
    assert any("does not match" in i.message for i in issues)


def test_order_duplicate_ids_in_batch_rejected() -> None:
    clean, issues = validate_order_records([_order_record(), _order_record()])

    assert len(clean) == 1
    assert any("duplicate" in i.message for i in issues)


def test_order_non_positive_quantity_rejected() -> None:
    record = _order_record()
    record["payload"]["lineItems"]["nodes"][0]["quantity"] = 0

    clean, issues = validate_order_records([record])

    assert clean == []
    assert any("positive integer" in i.message for i in issues)


def test_order_line_item_missing_id_rejected() -> None:
    record = _order_record()
    record["payload"]["lineItems"]["nodes"][0] = {"quantity": 1}

    clean, issues = validate_order_records([record])

    assert clean == []
    assert any("line item missing id" in i.message for i in issues)


def test_order_unparseable_money_rejected() -> None:
    record = _order_record()
    record["payload"]["subtotalPriceSet"] = {"shopMoney": {"amount": "not-a-number"}}

    clean, issues = validate_order_records([record])

    assert clean == []
    assert any("subtotalPriceSet" in i.message for i in issues)


def test_order_truncated_line_items_pagination_rejected() -> None:
    record = _order_record()
    record["payload"]["lineItems"]["pageInfo"]["hasNextPage"] = True

    clean, issues = validate_order_records([record])

    assert clean == []
    assert any("pagination was not fully resolved" in i.message for i in issues)


def test_order_missing_envelope_key_rejected() -> None:
    record = _order_record()
    del record["ingestion_run_id"]

    clean, issues = validate_order_records([record])

    assert clean == []
    assert any("ingestion_run_id" in i.message for i in issues)


def test_order_non_dict_payload_rejected() -> None:
    clean, issues = validate_order_records([_order_record(payload="not-a-dict")])

    assert clean == []
    assert any("JSON object" in i.message for i in issues)


# --- products ---------------------------------------------------------


def test_valid_product_record_passes() -> None:
    clean, issues = validate_product_records([_product_record()])

    assert issues == []
    assert len(clean) == 1


def test_product_missing_shopify_id_is_rejected() -> None:
    record = _product_record()
    del record["shopify_product_id"]

    clean, issues = validate_product_records([record])

    assert clean == []
    assert any("shopify_product_id" in i.message for i in issues)


def test_product_variant_missing_id_rejected() -> None:
    record = _product_record()
    record["payload"]["variants"]["nodes"][0] = {"price": "10.00"}

    clean, issues = validate_product_records([record])

    assert clean == []
    assert any("variant missing id" in i.message for i in issues)


def test_product_unparseable_variant_price_rejected() -> None:
    record = _product_record()
    record["payload"]["variants"]["nodes"][0]["price"] = "not-a-number"

    clean, issues = validate_product_records([record])

    assert clean == []
    assert any("price is not parseable" in i.message for i in issues)


def test_product_truncated_variants_pagination_rejected() -> None:
    record = _product_record()
    record["payload"]["variants"]["pageInfo"]["hasNextPage"] = True

    clean, issues = validate_product_records([record])

    assert clean == []
    assert any("pagination was not fully resolved" in i.message for i in issues)


def test_product_duplicate_ids_in_batch_rejected() -> None:
    clean, issues = validate_product_records([_product_record(), _product_record()])

    assert len(clean) == 1
    assert any("duplicate" in i.message for i in issues)
