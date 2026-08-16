"""Validation for extracted Shopify records before they're written to JSONL.

Operates on the JSONL envelope shape built by ``ingestion.jsonl.writer``:
a small metadata wrapper around the raw Shopify GraphQL node. Mirrors the
``(clean_records, issues)`` shape used by ``ingestion.validators`` for the
CSV pipeline -- bad records are dropped and reported, never silently kept
-- and reuses its :class:`~ingestion.validators.ValidationIssue` dataclass
rather than defining an equivalent one.

Error messages include the entity id and field name, but never the full
payload -- so a validation failure can be triaged without printing
customer-sensitive order/product data to logs.

No JSON-serialisability check is done here: every record reaching this
module was built by ``build_envelope`` from a Shopify GraphQL response
that already round-tripped through ``json.loads`` in the client, plus
plain ``str`` metadata fields -- there is no code path that can hand
this module a non-JSON-native value. Re-serialising each record just to
prove that would double the JSON-encoding cost of every run for no
real safety benefit; ``write_jsonl_atomic`` still fails loudly (and
atomically) if that assumption is ever broken.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from ingestion.shopify.entities import ENTITY_ID_KEYS
from ingestion.validators import ValidationIssue

REQUIRED_ENVELOPE_KEYS = ("shop_domain", "source_updated_at", "ingestion_run_id", "payload")


def parse_timestamp(value: Any) -> datetime:
    """Parse a timezone-aware ISO-8601 timestamp (a trailing ``Z`` is accepted).

    Public (not ``_``-prefixed): also used by
    ``scripts/run_shopify_ingestion.py`` to validate ``--updated-since``
    against the same rule this module applies to ``source_updated_at``,
    rather than keeping a second, independently-drifting implementation.
    """
    if not isinstance(value, str) or not value.strip():
        raise ValueError("must be a non-empty string")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("must be timezone-aware")
    return parsed


def _validate_envelope(
    entity: str, id_key: str, record: dict[str, Any], ref: str
) -> list[ValidationIssue]:
    issues: list[ValidationIssue] = []

    for key in (*REQUIRED_ENVELOPE_KEYS, id_key):
        if key not in record:
            issues.append(ValidationIssue(entity, ref, f"missing required key: {key}"))
    if issues:
        return issues  # can't safely check field contents without the basics

    entity_id = record[id_key]
    if not isinstance(entity_id, str) or not entity_id.strip():
        issues.append(ValidationIssue(entity, ref, f"{id_key} must be a non-empty string"))

    try:
        parse_timestamp(record["source_updated_at"])
    except ValueError as exc:
        issues.append(ValidationIssue(entity, ref, f"source_updated_at: {exc}"))

    run_id = record["ingestion_run_id"]
    if not isinstance(run_id, str) or not run_id.strip():
        issues.append(ValidationIssue(entity, ref, "ingestion_run_id must be a non-empty string"))

    payload = record["payload"]
    if not isinstance(payload, dict):
        issues.append(ValidationIssue(entity, ref, "payload must be a JSON object"))
    elif payload.get("id") != entity_id:
        issues.append(
            ValidationIssue(
                entity,
                ref,
                f"payload id {payload.get('id')!r} does not match {id_key} {entity_id!r}",
            )
        )

    return issues


def _parseable_money(value: Any) -> bool:
    money_set = value if isinstance(value, dict) else None
    amount = (money_set or {}).get("shopMoney", {}).get("amount") if money_set else None
    if amount is None:
        return True  # absent is a schema question, not a parse-failure here
    try:
        float(amount)
    except (TypeError, ValueError):
        return False
    return True


def _dedupe_by_id(
    entity: str, id_key: str, records: list[dict[str, Any]]
) -> tuple[list[dict[str, Any]], list[ValidationIssue]]:
    issues: list[ValidationIssue] = []
    seen: set[str] = set()
    kept: list[dict[str, Any]] = []
    for record in records:
        entity_id = record[id_key]
        ref = f"{id_key}={entity_id}"
        if entity_id in seen:
            issues.append(ValidationIssue(entity, ref, "duplicate id within extracted batch"))
            continue
        seen.add(entity_id)
        kept.append(record)
    return kept, issues


def validate_order_records(
    records: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[ValidationIssue]]:
    entity = "orders"
    id_key = ENTITY_ID_KEYS["orders"]
    issues: list[ValidationIssue] = []
    structurally_valid: list[dict[str, Any]] = []

    for record in records:
        ref = f"{id_key}={record.get(id_key, '<missing>')}"
        record_issues = _validate_envelope(entity, id_key, record, ref)
        record_issues.extend(_validate_order_payload(record, ref))
        if record_issues:
            issues.extend(record_issues)
            continue
        structurally_valid.append(record)

    clean, dedupe_issues = _dedupe_by_id(entity, id_key, structurally_valid)
    issues.extend(dedupe_issues)
    return clean, issues


def _validate_order_payload(record: dict[str, Any], ref: str) -> list[ValidationIssue]:
    entity = "orders"
    issues: list[ValidationIssue] = []
    payload = record.get("payload")
    if not isinstance(payload, dict):
        return issues  # already flagged by _validate_envelope

    for money_field in (
        "subtotalPriceSet",
        "totalDiscountsSet",
        "totalShippingPriceSet",
        "totalTaxSet",
        "totalPriceSet",
    ):
        if not _parseable_money(payload.get(money_field)):
            issues.append(ValidationIssue(entity, ref, f"{money_field} amount is not parseable"))

    line_items = (payload.get("lineItems") or {}).get("nodes")
    if not isinstance(line_items, list):
        issues.append(ValidationIssue(entity, ref, "lineItems.nodes is missing or not a list"))
        return issues

    if not line_items:
        issues.append(ValidationIssue(entity, ref, "lineItems is empty"))

    if (payload.get("lineItems") or {}).get("pageInfo", {}).get("hasNextPage"):
        issues.append(ValidationIssue(entity, ref, "lineItems pagination was not fully resolved"))

    for i, item in enumerate(line_items):
        item_ref = f"{ref} line_item[{i}]"
        if not isinstance(item, dict) or not item.get("id"):
            issues.append(ValidationIssue(entity, item_ref, "line item missing id"))
            continue
        quantity = item.get("quantity")
        if not isinstance(quantity, int) or isinstance(quantity, bool) or quantity <= 0:
            issues.append(
                ValidationIssue(
                    entity, item_ref, f"quantity must be a positive integer, got {quantity!r}"
                )
            )
        if not _parseable_money(item.get("originalUnitPriceSet")):
            issues.append(
                ValidationIssue(entity, item_ref, "originalUnitPriceSet amount is not parseable")
            )
        if not _parseable_money(item.get("discountedTotalSet")):
            issues.append(
                ValidationIssue(entity, item_ref, "discountedTotalSet amount is not parseable")
            )

    return issues


def validate_product_records(
    records: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[ValidationIssue]]:
    entity = "products"
    id_key = ENTITY_ID_KEYS["products"]
    issues: list[ValidationIssue] = []
    structurally_valid: list[dict[str, Any]] = []

    for record in records:
        ref = f"{id_key}={record.get(id_key, '<missing>')}"
        record_issues = _validate_envelope(entity, id_key, record, ref)
        record_issues.extend(_validate_product_payload(record, ref))
        if record_issues:
            issues.extend(record_issues)
            continue
        structurally_valid.append(record)

    clean, dedupe_issues = _dedupe_by_id(entity, id_key, structurally_valid)
    issues.extend(dedupe_issues)
    return clean, issues


def _validate_product_payload(record: dict[str, Any], ref: str) -> list[ValidationIssue]:
    entity = "products"
    issues: list[ValidationIssue] = []
    payload = record.get("payload")
    if not isinstance(payload, dict):
        return issues  # already flagged by _validate_envelope

    variants = (payload.get("variants") or {}).get("nodes")
    if not isinstance(variants, list):
        issues.append(ValidationIssue(entity, ref, "variants.nodes is missing or not a list"))
        return issues

    if (payload.get("variants") or {}).get("pageInfo", {}).get("hasNextPage"):
        issues.append(ValidationIssue(entity, ref, "variants pagination was not fully resolved"))

    for i, variant in enumerate(variants):
        variant_ref = f"{ref} variant[{i}]"
        if not isinstance(variant, dict) or not variant.get("id"):
            issues.append(ValidationIssue(entity, variant_ref, "variant missing id"))
            continue
        price = variant.get("price")
        if price is not None:
            try:
                float(price)
            except (TypeError, ValueError):
                issues.append(
                    ValidationIssue(entity, variant_ref, f"price is not parseable: {price!r}")
                )

    return issues
