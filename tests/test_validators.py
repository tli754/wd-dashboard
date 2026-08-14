from __future__ import annotations

from ingestion.validators import (
    parse_money,
    parse_quantity,
    validate_customers,
    validate_order_items,
    validate_order_totals,
    validate_orders,
    validate_products,
)


def _customer_row(customer_id: str = "C001") -> dict[str, str]:
    return {
        "customer_id": customer_id,
        "first_name": "Ana",
        "last_name": "Reid",
        "email": "ana@example.co.nz",
        "city": "Auckland",
        "region": "Auckland",
        "created_at": "2026-01-01",
    }


def _order_row(order_id: str = "ORD001", customer_id: str = "C001") -> dict[str, str]:
    return {
        "order_id": order_id,
        "customer_id": customer_id,
        "order_date": "2026-02-01",
        "order_status": "completed",
        "shipping_amount": "0.00",
        "discount_amount": "0.00",
        "order_total": "10.00",
    }


def _item_row(
    order_item_id: str = "OI001",
    order_id: str = "ORD001",
    product_id: str = "P001",
    line_total: str = "10.00",
) -> dict[str, str]:
    return {
        "order_item_id": order_item_id,
        "order_id": order_id,
        "product_id": product_id,
        "quantity": "1",
        "unit_price": "10.00",
        "line_discount": "0.00",
        "line_total": line_total,
    }


def test_parse_money_rejects_negative() -> None:
    try:
        parse_money("-5.00")
        assert False, "expected ValueError"
    except ValueError:
        pass


def test_parse_quantity_rejects_negative() -> None:
    try:
        parse_quantity("-1")
        assert False, "expected ValueError"
    except ValueError:
        pass


def test_validate_customers_drops_duplicate_pk() -> None:
    rows = [_customer_row("C001"), _customer_row("C001")]
    clean, issues = validate_customers(rows)

    assert len(clean) == 1
    assert any("duplicate customer_id" in i.message for i in issues)


def test_validate_customers_drops_missing_pk() -> None:
    row = _customer_row("")
    clean, issues = validate_customers([row])

    assert clean == []
    assert any("missing customer_id" in i.message for i in issues)


def test_validate_orders_rejects_unknown_customer() -> None:
    orders, issues = validate_orders([_order_row(customer_id="C999")], known_customer_ids={"C001"})

    assert orders == []
    assert any("unknown customer_id=C999" in i.message for i in issues)


def test_validate_orders_rejects_invalid_status() -> None:
    row = _order_row()
    row["order_status"] = "pending"  # not in {completed, refunded, cancelled}
    orders, issues = validate_orders([row], known_customer_ids={"C001"})

    assert orders == []
    assert any("invalid order_status" in i.message for i in issues)


def test_validate_order_items_rejects_unknown_order_and_product() -> None:
    items, issues = validate_order_items(
        [_item_row(order_id="ORD999", product_id="P999")],
        known_order_ids={"ORD001"},
        known_product_ids={"P001"},
    )

    assert items == []
    messages = [i.message for i in issues]
    assert any("unknown order_id=ORD999" in m for m in messages)


def test_validate_order_items_rejects_negative_quantity() -> None:
    row = _item_row()
    row["quantity"] = "-2"
    items, issues = validate_order_items(
        [row], known_order_ids={"ORD001"}, known_product_ids={"P001"}
    )

    assert items == []
    assert any("invalid row" in i.message for i in issues)


def test_validate_order_totals_flags_mismatch() -> None:
    orders, _ = validate_orders([_order_row()], known_customer_ids={"C001"})
    items, _ = validate_order_items(
        [_item_row(line_total="5.00")],  # order_total says 10.00, item only 5.00
        known_order_ids={"ORD001"},
        known_product_ids={"P001"},
    )

    issues = validate_order_totals(orders, items)

    assert len(issues) == 1
    assert "order_total inconsistent" in issues[0].message


def test_validate_order_totals_passes_when_consistent() -> None:
    orders, _ = validate_orders([_order_row()], known_customer_ids={"C001"})
    items, _ = validate_order_items(
        [_item_row(line_total="10.00")],
        known_order_ids={"ORD001"},
        known_product_ids={"P001"},
    )

    issues = validate_order_totals(orders, items)

    assert issues == []


def test_validate_products_rejects_negative_price() -> None:
    row = {
        "product_id": "P001",
        "sku": "WD-001",
        "product_name": "Test Product",
        "category": "Accessories",
        "unit_cost": "5.00",
        "unit_price": "-10.00",
        "created_at": "2026-01-01",
    }
    clean, issues = validate_products([row])

    assert clean == []
    assert any("invalid row" in i.message for i in issues)
