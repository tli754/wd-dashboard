"""Ties csv_reader + validators together into one runnable pipeline.

``run_pipeline`` is the single entry point: it reads the four sample
extracts, validates and cross-references them, writes the clean rows to
``data/processed/``, and returns a :class:`PipelineResult` that the CLI
script and the tests both use to decide success/failure.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from pathlib import Path

from ingestion.config import (
    PROCESSED_DATA_DIR,
    REQUIRED_COLUMNS,
    SAMPLE_DATA_DIR,
    SOURCE_FILES,
)
from ingestion.csv_reader import CsvReadError, read_csv
from ingestion.validators import (
    ValidationIssue,
    validate_customers,
    validate_order_items,
    validate_order_totals,
    validate_orders,
    validate_products,
)

CLEAN_FIELDNAMES: dict[str, tuple[str, ...]] = {
    "customers": (
        "customer_id",
        "first_name",
        "last_name",
        "email",
        "city",
        "region",
        "created_at",
    ),
    "products": (
        "product_id",
        "sku",
        "product_name",
        "category",
        "unit_cost",
        "unit_price",
        "created_at",
    ),
    "orders": (
        "order_id",
        "customer_id",
        "order_date",
        "order_status",
        "shipping_amount",
        "discount_amount",
        "order_total",
    ),
    "order_items": (
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
        "line_discount",
        "line_total",
    ),
}


@dataclass
class PipelineResult:
    input_row_counts: dict[str, int] = field(default_factory=dict)
    output_row_counts: dict[str, int] = field(default_factory=dict)
    issues: list[ValidationIssue] = field(default_factory=list)
    tables: dict[str, list[dict]] = field(default_factory=dict)

    @property
    def success(self) -> bool:
        return not self.issues

    def summary_lines(self) -> list[str]:
        lines = ["WD Dashboard sample pipeline -- validation summary", "=" * 50]
        for name in ("customers", "products", "orders", "order_items"):
            read_n = self.input_row_counts.get(name, 0)
            kept_n = self.output_row_counts.get(name, 0)
            lines.append(
                f"{name:<12} read={read_n:<4} valid={kept_n:<4} rejected={read_n - kept_n}"
            )

        if self.issues:
            lines.append("")
            lines.append(f"{len(self.issues)} issue(s) found:")
            for issue in self.issues:
                lines.append(f"  [{issue.table}] {issue.row_ref}: {issue.message}")
            lines.append("")
            lines.append("RESULT: FAILED")
        else:
            lines.append("")
            lines.append("RESULT: PASSED")

        return lines

    def print_summary(self) -> None:
        print("\n".join(self.summary_lines()))


def _write_clean_csv(name: str, rows: list[dict], output_dir: Path) -> None:
    fieldnames = CLEAN_FIELDNAMES[name]
    output_dir.mkdir(parents=True, exist_ok=True)
    path = output_dir / f"{name}.csv"
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: row[k] for k in fieldnames})


def run_pipeline(
    input_dir: Path = SAMPLE_DATA_DIR,
    output_dir: Path = PROCESSED_DATA_DIR,
    write_output: bool = True,
) -> PipelineResult:
    result = PipelineResult()

    # 1-2. Read all four files and confirm required columns exist.
    raw_tables: dict[str, list[dict[str, str]]] = {}
    for name, filename in SOURCE_FILES.items():
        try:
            table = read_csv(name, input_dir / filename, REQUIRED_COLUMNS[name])
        except CsvReadError as exc:
            result.issues.append(ValidationIssue(name, "file", str(exc)))
            raw_tables[name] = []
            result.input_row_counts[name] = 0
            continue
        raw_tables[name] = table.rows
        result.input_row_counts[name] = table.row_count

    if result.issues:
        # A missing file / missing column is fatal -- nothing downstream
        # can be trusted, so stop before attempting FK validation.
        return result

    # 3-4. Type-convert + validate each table (PK presence/uniqueness,
    # negative quantities, invalid monetary values happen inside these).
    customers, customer_issues = validate_customers(raw_tables["customers"])
    products, product_issues = validate_products(raw_tables["products"])

    known_customer_ids = {c["customer_id"] for c in customers}
    known_product_ids = {p["product_id"] for p in products}

    orders, order_issues = validate_orders(raw_tables["orders"], known_customer_ids)
    known_order_ids = {o["order_id"] for o in orders}

    order_items, item_issues = validate_order_items(
        raw_tables["order_items"], known_order_ids, known_product_ids
    )

    # 7. Order-total consistency, run only on rows that already passed
    # individual validation.
    total_issues = validate_order_totals(orders, order_items)

    result.issues = [
        *customer_issues,
        *product_issues,
        *order_issues,
        *item_issues,
        *total_issues,
    ]
    result.tables = {
        "customers": customers,
        "products": products,
        "orders": orders,
        "order_items": order_items,
    }
    result.output_row_counts = {name: len(rows) for name, rows in result.tables.items()}

    # 8. Write validated files to data/processed/.
    if write_output:
        for name, rows in result.tables.items():
            serialisable = [_serialise_row(name, row) for row in rows]
            _write_clean_csv(name, serialisable, output_dir)

    return result


def _serialise_row(table: str, row: dict) -> dict:
    """Convert typed values (date, float) back to plain strings for CSV output."""
    out = dict(row)
    for key, value in out.items():
        if hasattr(value, "isoformat"):
            out[key] = value.isoformat()
        elif isinstance(value, float):
            out[key] = f"{value:.2f}"
    return out
