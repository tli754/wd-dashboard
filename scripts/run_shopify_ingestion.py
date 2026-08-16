#!/usr/bin/env python3
"""CLI entry point for the Shopify -> Snowflake RAW ingestion pipeline.

Usage (from the repository root):

    python scripts/run_shopify_ingestion.py \\
        --entities orders products \\
        --updated-since 2026-08-01T00:00:00Z \\
        --dry-run --keep-jsonl

Recommended first command -- extracts, validates, and writes JSONL, but
never touches Snowflake:

    python scripts/run_shopify_ingestion.py \\
        --entities orders products \\
        --updated-since 2026-08-01T00:00:00Z \\
        --dry-run --keep-jsonl

See docs/setup.md for the full option reference, required Shopify
custom-app scopes, and environment variables.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

# Allow running as `python scripts/run_shopify_ingestion.py` without
# installing the package first.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingestion.shopify_pipeline import run_shopify_ingestion  # noqa: E402
from ingestion.validation.records import parse_timestamp  # noqa: E402


def _parse_updated_since(value: str) -> str:
    """Validate --updated-since as a timezone-aware ISO-8601 timestamp.

    Delegates to ``ingestion.validation.records.parse_timestamp`` -- the
    same rule the pipeline later applies to every record's
    ``source_updated_at`` -- rather than a second, independent
    implementation of the same check. Returns the original string (not a
    datetime): extract_orders / extract_products pass it straight through
    into Shopify's ``updated_at:>...`` search syntax.
    """
    try:
        parse_timestamp(value)
    except ValueError as exc:
        if "timezone-aware" in str(exc):
            raise argparse.ArgumentTypeError(
                "--updated-since must include a UTC offset (e.g. a trailing Z or "
                f"+00:00), got {value!r}"
            ) from exc
        raise argparse.ArgumentTypeError(
            f"--updated-since must be a timezone-aware ISO-8601 timestamp, got {value!r}: {exc}"
        ) from exc
    return value


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Extract Shopify orders/products via the GraphQL Admin API and load them "
        "into the existing Snowflake RAW tables.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--entities",
        nargs="+",
        choices=["orders", "products"],
        required=True,
        help="Which Shopify entities to extract (one or both).",
    )
    parser.add_argument(
        "--updated-since",
        type=_parse_updated_since,
        default=None,
        metavar="ISO8601_TIMESTAMP",
        help="Only extract records updated after this timezone-aware ISO-8601 "
        "timestamp (e.g. 2026-08-01T00:00:00Z). Omit to extract everything the "
        "app can see.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Extract, validate, and write JSONL; skip Snowflake entirely.",
    )
    parser.add_argument(
        "--keep-jsonl",
        action="store_true",
        help="Keep the local JSONL files even after a successful Snowflake load "
        "(failures and dry runs always keep them).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    args = build_arg_parser().parse_args(argv)

    result = run_shopify_ingestion(
        entities=args.entities,
        updated_since=args.updated_since,
        dry_run=args.dry_run,
        keep_jsonl=args.keep_jsonl,
    )

    print(f"ingestion_run_id={result.ingestion_run_id}")
    for entity_result in result.results:
        status = "OK" if entity_result.ok else "FAILED"
        print(
            f"  {entity_result.entity:<10} {status:<6} "
            f"extracted={entity_result.extracted_count} "
            f"written={entity_result.written_count} "
            f"loaded={entity_result.loaded_count} "
            f"jsonl={entity_result.jsonl_path}"
        )
        if entity_result.error:
            print(f"    error: {entity_result.error}")

    if not result.success:
        print("RESULT: FAILED -- see error(s) above; local JSONL retained for troubleshooting")
        return 1

    print("RESULT: PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
