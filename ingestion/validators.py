"""Type conversion and validation rules for the sample ecommerce extracts.

Everything here operates on plain dicts/lists so it stays easy to follow
without pulling in a dataframe library. Each ``validate_*`` function takes
the raw string rows for one table (plus whatever foreign-key context it
needs) and returns a tuple of ``(clean_rows, issues)``:

* ``clean_rows`` -- rows with correctly typed values, PK-unique, that
  passed every check. These are what get written to ``data/processed/``.
* ``issues`` -- a list of :class:`ValidationIssue` describing anything
  rejected or worth flagging.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Any

from ingestion.config import TOTAL_TOLERANCE, VALID_ORDER_STATUSES


@dataclass(frozen=True)
class ValidationIssue:
    table: str
    row_ref: str
    message: str


def parse_date(value: str) -> date:
    return date.fromisoformat(value.strip())


def parse_money(value: str) -> float:
    """Parse a monetary string, rejecting negative or non-numeric values."""
    amount = float(value.strip())
    if amount < 0:
        raise ValueError(f"negative amount: {amount}")
    return round(amount, 2)


def parse_quantity(value: str) -> int:
    qty = int(value.strip())
    if qty < 0:
        raise ValueError(f"negative quantity: {qty}")
    return qty


def _check_unique_pk(
    table: str, rows: list[dict[str, str]], pk_field: str
) -> tuple[list[dict[str, str]], list[ValidationIssue]]:
    """Drop rows with a missing or duplicate primary key."""
    issues: list[ValidationIssue] = []
    seen: set[str] = set()
    kept: list[dict[str, str]] = []

    for i, row in enumerate(rows):
        ref = f"row {i + 2}"  # +2 accounts for the header line and 0-index
        pk_value = row.get(pk_field, "").strip()
        if not pk_value:
            issues.append(ValidationIssue(table, ref, f"missing {pk_field}"))
            continue
        if pk_value in seen:
            issues.append(ValidationIssue(table, ref, f"duplicate {pk_field}={pk_value}"))
            continue
        seen.add(pk_value)
        kept.append(row)

    return kept, issues


def validate_customers(
    rows: list[dict[str, str]],
) -> tuple[list[dict[str, Any]], list[ValidationIssue]]:
    table = "customers"
    deduped, issues = _check_unique_pk(table, rows, "customer_id")

    clean: list[dict[str, Any]] = []
    for i, row in enumerate(deduped):
        ref = f"customer_id={row.get('customer_id')}"
        try:
            clean.append(
                {
                    "customer_id": row["customer_id"].strip(),
                    "first_name": row["first_name"].strip(),
                    "last_name": row["last_name"].strip(),
                    "email": row["email"].strip(),
                    "city": row["city"].strip(),
                    "region": row["region"].strip(),
                    "created_at": parse_date(row["created_at"]),
                }
            )
        except (KeyError, ValueError) as exc:
            issues.append(ValidationIssue(table, ref, f"invalid row: {exc}"))

    return clean, issues


def validate_products(
    rows: list[dict[str, str]],
) -> tuple[list[dict[str, Any]], list[ValidationIssue]]:
    table = "products"
    deduped, issues = _check_unique_pk(table, rows, "product_id")

    clean: list[dict[str, Any]] = []
    for row in deduped:
        ref = f"product_id={row.get('product_id')}"
        try:
            unit_cost = parse_money(row["unit_cost"])
            unit_price = parse_money(row["unit_price"])
            clean.append(
                {
                    "product_id": row["product_id"].strip(),
                    "sku": row["sku"].strip(),
                    "product_name": row["product_name"].strip(),
                    "category": row["category"].strip(),
                    "unit_cost": unit_cost,
                    "unit_price": unit_price,
                    "created_at": parse_date(row["created_at"]),
                }
            )
        except (KeyError, ValueError) as exc:
            issues.append(ValidationIssue(table, ref, f"invalid row: {exc}"))

    return clean, issues


def validate_orders(
    rows: list[dict[str, str]], known_customer_ids: set[str]
) -> tuple[list[dict[str, Any]], list[ValidationIssue]]:
    table = "orders"
    deduped, issues = _check_unique_pk(table, rows, "order_id")

    clean: list[dict[str, Any]] = []
    for row in deduped:
        ref = f"order_id={row.get('order_id')}"
        customer_id = row.get("customer_id", "").strip()

        if customer_id not in known_customer_ids:
            issues.append(ValidationIssue(table, ref, f"unknown customer_id={customer_id}"))
            continue

        status = row.get("order_status", "").strip()
        if status not in VALID_ORDER_STATUSES:
            issues.append(ValidationIssue(table, ref, f"invalid order_status={status}"))
            continue

        try:
            clean.append(
                {
                    "order_id": row["order_id"].strip(),
                    "customer_id": customer_id,
                    "order_date": parse_date(row["order_date"]),
                    "order_status": status,
                    "shipping_amount": parse_money(row["shipping_amount"]),
                    "discount_amount": parse_money(row["discount_amount"]),
                    "order_total": parse_money(row["order_total"]),
                }
            )
        except (KeyError, ValueError) as exc:
            issues.append(ValidationIssue(table, ref, f"invalid row: {exc}"))

    return clean, issues


def validate_order_items(
    rows: list[dict[str, str]],
    known_order_ids: set[str],
    known_product_ids: set[str],
) -> tuple[list[dict[str, Any]], list[ValidationIssue]]:
    table = "order_items"
    deduped, issues = _check_unique_pk(table, rows, "order_item_id")

    clean: list[dict[str, Any]] = []
    for row in deduped:
        ref = f"order_item_id={row.get('order_item_id')}"
        order_id = row.get("order_id", "").strip()
        product_id = row.get("product_id", "").strip()

        if order_id not in known_order_ids:
            issues.append(ValidationIssue(table, ref, f"unknown order_id={order_id}"))
            continue
        if product_id not in known_product_ids:
            issues.append(ValidationIssue(table, ref, f"unknown product_id={product_id}"))
            continue

        try:
            clean.append(
                {
                    "order_item_id": row["order_item_id"].strip(),
                    "order_id": order_id,
                    "product_id": product_id,
                    "quantity": parse_quantity(row["quantity"]),
                    "unit_price": parse_money(row["unit_price"]),
                    "line_discount": parse_money(row["line_discount"]),
                    "line_total": parse_money(row["line_total"]),
                }
            )
        except (KeyError, ValueError) as exc:
            issues.append(ValidationIssue(table, ref, f"invalid row: {exc}"))

    return clean, issues


def validate_order_totals(
    orders: list[dict[str, Any]], order_items: list[dict[str, Any]]
) -> list[ValidationIssue]:
    """Check order_total == sum(line_total) + shipping - discount per order.

    This runs after both tables are individually clean, so it only ever
    sees well-typed rows.
    """
    issues: list[ValidationIssue] = []

    items_by_order: dict[str, list[dict[str, Any]]] = {}
    for item in order_items:
        items_by_order.setdefault(item["order_id"], []).append(item)

    for order in orders:
        order_id = order["order_id"]
        items = items_by_order.get(order_id, [])
        subtotal = sum(item["line_total"] for item in items)
        expected_total = round(subtotal + order["shipping_amount"] - order["discount_amount"], 2)
        actual_total = order["order_total"]
        if abs(expected_total - actual_total) > TOTAL_TOLERANCE:
            issues.append(
                ValidationIssue(
                    "orders",
                    f"order_id={order_id}",
                    (
                        "order_total inconsistent: expected "
                        f"{expected_total:.2f}, got {actual_total:.2f}"
                    ),
                )
            )

    return issues
