"""Shopify GraphQL Admin API -> Snowflake RAW ingestion pipeline.

Per entity (orders, products), independently:

    create run ID
        -> resolve --updated-since: use it if given, else read the
           persisted watermark (WD_ANALYTICS.METADATA.INGESTION_WATERMARKS,
           see ingestion/snowflake/watermark.py) -- None if neither exists
        -> extract from Shopify (GraphQL, cursor-paginated, optional
           updated_at incremental filter)
        -> validate records
        -> write temporary JSONL (data/tmp/{run_id}/...)
        -> verify JSONL line count
        -> verify Snowflake target contract
        -> upload + COPY INTO the existing RAW table
        -> verify loaded row count
        -> clean up staged + local temporary files

A failure in one entity does not stop the other from being attempted --
each gets its own try/except -- but the run as a whole is only reported
successful if every requested entity succeeded. On any entity failure:
the local JSONL is kept (for troubleshooting) and the error is captured
on that entity's result rather than raised past the caller, so
scripts/run_shopify_ingestion.py can print a full summary and exit
non-zero.

Per-record validation issues (e.g. a duplicate id from cursor pagination
racing a live update) do not abort the whole entity either: the clean
records are still written to JSONL and, unless ``dry_run``, still loaded
to Snowflake -- mirroring ``ingestion/pipeline.py``'s "bad records are
dropped and reported, never silently kept" convention. The entity is
still reported as not-ok (``ok=False``, local JSONL retained) whenever
any record was dropped, so a partial data loss always gets human
attention even though the clean subset made it through.

Named ``shopify_pipeline.py`` rather than reusing ``ingestion/pipeline.py``
-- that module is already the CSV sample pipeline's entry point
(``run_pipeline``); this is a distinct pipeline for a different source,
so it gets its own module instead of overloading an existing one.
"""

from __future__ import annotations

import logging
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path

from ingestion.config import REPO_ROOT
from ingestion.jsonl.writer import build_envelope, write_jsonl_atomic
from ingestion.shopify.client import ShopifyGraphQLClient, ShopifyGraphQLConfig
from ingestion.shopify.entities import ENTITY_ID_KEYS
from ingestion.shopify.orders import extract_orders
from ingestion.shopify.pagination import TruncatedConnectionError
from ingestion.shopify.products import extract_products
from ingestion.shopify_client import ShopifyConfig, fetch_access_token
from ingestion.snowflake.connection import snowflake_connection
from ingestion.snowflake.loader import load_jsonl_to_snowflake
from ingestion.snowflake.watermark import advance_watermark, read_watermark
from ingestion.snowflake_client import SnowflakeConfig
from ingestion.validation.records import (
    parse_timestamp,
    validate_order_records,
    validate_product_records,
)

logger = logging.getLogger(__name__)

TMP_DATA_DIR: Path = REPO_ROOT / "data" / "tmp"

_EXTRACTORS = {"orders": extract_orders, "products": extract_products}
_VALIDATORS = {"orders": validate_order_records, "products": validate_product_records}


class IngestionError(Exception):
    """Raised internally when a pipeline stage fails; caught per-entity."""


@dataclass
class EntityRunResult:
    entity: str
    ok: bool
    extracted_count: int = 0
    written_count: int = 0
    loaded_count: int | None = None
    jsonl_path: Path | None = None
    error: str | None = None


@dataclass
class PipelineRunResult:
    ingestion_run_id: str
    results: list[EntityRunResult] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return bool(self.results) and all(r.ok for r in self.results)

    def summary_lines(self) -> list[str]:
        """One line per entity result, plus an overall PASSED/FAILED line.

        The single source of truth for "how do we describe a Shopify
        ingestion run" -- shared by scripts/run_shopify_ingestion.py (the
        CLI) and dags/wd_shopify_ingestion.py (the DAG), mirroring
        ingestion.pipeline.PipelineResult.summary_lines() -- so neither
        caller hand-rolls its own formatting that can drift from the other.
        """
        lines = [f"ingestion_run_id={self.ingestion_run_id}"]
        for r in self.results:
            status = "OK" if r.ok else "FAILED"
            lines.append(
                f"  {r.entity:<10} {status:<6} "
                f"extracted={r.extracted_count} "
                f"written={r.written_count} "
                f"loaded={r.loaded_count} "
                f"jsonl={r.jsonl_path}"
            )
            if r.error:
                lines.append(f"    error: {r.error}")

        if self.success:
            lines.append("RESULT: PASSED")
        else:
            lines.append(
                "RESULT: FAILED -- see error(s) above; local JSONL retained for troubleshooting"
            )
        return lines

    def print_summary(self) -> None:
        print("\n".join(self.summary_lines()))


def new_run_id() -> str:
    return uuid.uuid4().hex


def build_shopify_client() -> ShopifyGraphQLClient:
    """Fetch a fresh Admin API access token and build the GraphQL client.

    Reuses ingestion.shopify_client's OAuth client_credentials flow
    (already exercised by scripts/test_shopify_connection.py) rather than
    a separate static-token config -- one less credential to manage.
    """
    auth_config = ShopifyConfig.from_env()
    access_token = fetch_access_token(auth_config)
    graphql_config = ShopifyGraphQLConfig.from_env(access_token=access_token)
    return ShopifyGraphQLClient(graphql_config)


def run_shopify_ingestion(
    *,
    entities: list[str],
    updated_since: str | None,
    dry_run: bool,
    keep_jsonl: bool,
    shopify_client: ShopifyGraphQLClient | None = None,
    snowflake_config: SnowflakeConfig | None = None,
    ingestion_run_id: str | None = None,
    base_tmp_dir: Path | None = None,
) -> PipelineRunResult:
    """Run the extract -> validate -> JSONL -> load pipeline for each entity.

    ``dry_run`` extracts, validates, and writes JSONL, but never opens a
    Snowflake connection. ``shopify_client``/``snowflake_config``/
    ``base_tmp_dir`` support dependency injection for tests; all three
    default to the real env/filesystem (``base_tmp_dir`` defaults to
    ``data/tmp/`` under the repo root).
    """
    run_id = ingestion_run_id or new_run_id()
    run_dir = (base_tmp_dir or TMP_DATA_DIR) / run_id
    client = shopify_client or build_shopify_client()

    results = [
        _run_entity(
            entity=entity,
            client=client,
            updated_since=updated_since,
            run_id=run_id,
            run_dir=run_dir,
            dry_run=dry_run,
            keep_jsonl=keep_jsonl,
            snowflake_config=snowflake_config,
        )
        for entity in entities
    ]
    return PipelineRunResult(ingestion_run_id=run_id, results=results)


def _run_entity(
    *,
    entity: str,
    client: ShopifyGraphQLClient,
    updated_since: str | None,
    run_id: str,
    run_dir: Path,
    dry_run: bool,
    keep_jsonl: bool,
    snowflake_config: SnowflakeConfig | None,
) -> EntityRunResult:
    result = EntityRunResult(entity=entity, ok=False)
    id_key = ENTITY_ID_KEYS[entity]
    jsonl_path = run_dir / f"shopify_{entity}.jsonl"
    result.jsonl_path = jsonl_path

    try:
        with _entity_connection(dry_run, snowflake_config) as conn:
            if conn is not None and updated_since is None:
                updated_since = read_watermark(conn, entity=entity, shop_domain=client.store_domain)

            nodes = list(_EXTRACTORS[entity](client, updated_since=updated_since))
            result.extracted_count = len(nodes)

            envelopes = [
                build_envelope(
                    shop_domain=client.store_domain,
                    entity_id_key=id_key,
                    node=node,
                    ingestion_run_id=run_id,
                )
                for node in nodes
            ]

            clean, issues = _VALIDATORS[entity](envelopes)
            if issues:
                first = issues[0]
                result.error = (
                    f"{entity}: {len(issues)} record(s) dropped by validation "
                    f"(e.g. [{first.row_ref}] {first.message})"
                )
                logger.warning("%s: %s", entity, result.error)

            batch = write_jsonl_atomic(clean, jsonl_path)
            if batch.record_count != len(clean):
                raise IngestionError(
                    f"{entity}: wrote {batch.record_count} JSONL line(s) but expected {len(clean)}"
                )
            result.written_count = batch.record_count
            logger.info(
                "%s: extracted=%s validated=%s written=%s -> %s",
                entity,
                len(nodes),
                len(clean),
                batch.record_count,
                jsonl_path,
            )

            if dry_run:
                result.ok = not issues
                return result

            load_result = load_jsonl_to_snowflake(
                conn,
                entity=entity,
                jsonl_path=jsonl_path,
                shop_domain=client.store_domain,
                ingestion_run_id=run_id,
                expected_record_count=batch.record_count,
            )
            result.loaded_count = load_result.rows_loaded

            if clean and not issues:
                new_watermark = max(clean, key=lambda r: parse_timestamp(r["source_updated_at"]))[
                    "source_updated_at"
                ]
                advance_watermark(
                    conn, entity=entity, shop_domain=client.store_domain, new_value=new_watermark
                )

            result.ok = not issues

    except TruncatedConnectionError as exc:
        result.error = f"pagination truncated: {exc}"
        logger.error("%s: %s", entity, result.error)
    except Exception as exc:  # top-level entity boundary: never crash the other entity's run
        result.error = str(exc)
        logger.error("%s: ingestion failed: %s", entity, result.error)
    finally:
        # Delete local JSONL only after a successful Snowflake load, unless
        # --keep-jsonl was given. Dry runs (no load attempted) and failures
        # always retain the file for troubleshooting.
        if result.ok and not dry_run and not keep_jsonl:
            _cleanup_local(jsonl_path)

    return result


@contextmanager
def _entity_connection(dry_run: bool, snowflake_config: SnowflakeConfig | None):
    """Yield an open Snowflake connection for a non-dry-run entity, or None for a dry run.

    Opened once per entity, covering watermark read, load, and watermark
    advance -- a dry run never reaches any of that (see the "dry_run
    never opens a Snowflake connection" guarantee).
    """
    if dry_run:
        yield None
        return
    config = snowflake_config or SnowflakeConfig.from_env()
    with snowflake_connection(config) as conn:
        yield conn


def _cleanup_local(jsonl_path: Path) -> None:
    try:
        jsonl_path.unlink(missing_ok=True)
        run_dir = jsonl_path.parent
        if run_dir.exists() and not any(run_dir.iterdir()):
            run_dir.rmdir()
    except OSError as exc:
        logger.warning("could not remove temporary file %s: %s", jsonl_path, exc)
