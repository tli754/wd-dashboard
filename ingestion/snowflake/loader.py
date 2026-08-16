"""Load validated Shopify JSONL batches into the existing Snowflake RAW tables.

Staged-file loading only, against the two tables that already exist and
that this module never creates, alters, drops, or truncates:

    WD_ANALYTICS.RAW.SHOPIFY_ORDERS
    WD_ANALYTICS.RAW.SHOPIFY_PRODUCTS

Flow, per entity:

    1. verify_table_contract() -- confirm the live table still has the
       expected columns/types via INFORMATION_SCHEMA.COLUMNS, and that
       INGESTED_AT still has a default (Python never supplies it).
    2. PUT the JSONL file onto the table's own stage, under a path scoped
       by ingestion_run_id (``@%<table>/<run_id>/``) so concurrent or
       retried runs never collide with each other's files.
    3. COPY INTO the target table, mapping metadata columns directly and
       the raw node into PAYLOAD (VARIANT). INGESTED_AT is left to the
       column default.
    4. Verify the row count landed for this (shop_domain, run_id) matches
       what was written to the JSONL file.
    5. REMOVE the staged files, only after that count check passes.

Idempotency: COPY INTO's per-table load history already treats a retry
of the exact same staged file (same path, same content) as a no-op
unless FORCE=TRUE is passed -- which this module never does. Combined
with a fresh ingestion_run_id per pipeline execution (see
ingestion.shopify_pipeline), that is what satisfies "a repeated load with
the same ingestion_run_id must not duplicate rows" without any manual
DELETE/upsert logic -- there is no destructive or corrective SQL here at
all, only PUT / COPY INTO / a read-only COUNT / REMOVE of the staged
copy.

No connection is opened by importing this module -- callers pass in an
already-open connection (see ingestion.snowflake.connection).
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ingestion.shopify.entities import ENTITY_ID_KEYS

logger = logging.getLogger(__name__)


class TableContractError(Exception):
    """Raised when the live target table doesn't match the expected contract."""


class SnowflakeLoadError(Exception):
    """Raised when PUT or COPY INTO doesn't succeed as expected."""


class LoadRowCountMismatchError(SnowflakeLoadError):
    """Raised when the loaded row count doesn't match the written JSONL line count."""


@dataclass(frozen=True)
class EntityTarget:
    database: str
    schema: str
    table: str
    id_column: str
    envelope_id_key: str

    @property
    def fqn(self) -> str:
        return f"{self.database}.{self.schema}.{self.table}"


ENTITY_TARGETS: dict[str, EntityTarget] = {
    "orders": EntityTarget(
        "WD_ANALYTICS", "RAW", "SHOPIFY_ORDERS", "SHOPIFY_ORDER_ID", ENTITY_ID_KEYS["orders"]
    ),
    "products": EntityTarget(
        "WD_ANALYTICS", "RAW", "SHOPIFY_PRODUCTS", "SHOPIFY_PRODUCT_ID", ENTITY_ID_KEYS["products"]
    ),
}

_COMMON_COLUMNS = {
    "SHOP_DOMAIN": "TEXT",
    "SOURCE_UPDATED_AT": "TIMESTAMP_TZ",
    "PAYLOAD": "VARIANT",
    "INGESTION_RUN_ID": "TEXT",
    "INGESTED_AT": "TIMESTAMP_TZ",
}


def _expected_columns(id_column: str) -> dict[str, str]:
    return {id_column: "TEXT", **_COMMON_COLUMNS}


# Generated ourselves via uuid.uuid4().hex (see ingestion.shopify_pipeline.new_run_id)
# -- never taken verbatim from CLI input -- but still checked before it's spliced
# into a stage path, since PUT/COPY INTO paths can't be bound parameters.
_RUN_ID_PATTERN = re.compile(r"^[a-f0-9]{8,64}$")


@dataclass(frozen=True)
class LoadResult:
    entity: str
    table_fqn: str
    rows_loaded: int
    stage_path: str


def _validate_run_id(run_id: str) -> str:
    if not _RUN_ID_PATTERN.match(run_id):
        raise ValueError(
            "ingestion_run_id has an unexpected shape, refusing to use it in a "
            f"stage path: {run_id!r}"
        )
    return run_id


def verify_table_contract(cursor: Any, target: EntityTarget) -> None:
    """Confirm the live table matches the expected column contract.

    Raises TableContractError (naming the target table, any missing
    columns, and any data-type mismatches) rather than proceeding to
    load against a table this pipeline doesn't understand. Never issues
    DDL -- read-only INFORMATION_SCHEMA queries only.
    """
    expected = _expected_columns(target.id_column)
    # target.database is one of our own fixed ENTITY_TARGETS constants, never
    # CLI/user input, so it's safe to interpolate as an identifier here --
    # schema/table are still bound as ordinary value parameters below.
    cursor.execute(
        f"SELECT COLUMN_NAME, DATA_TYPE, COLUMN_DEFAULT "
        f"FROM {target.database}.INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_SCHEMA = %(schema)s AND TABLE_NAME = %(table)s",
        {"schema": target.schema, "table": target.table},
    )
    rows = cursor.fetchall()
    if not rows:
        raise TableContractError(
            f"{target.fqn}: table not found (checked {target.database}.INFORMATION_SCHEMA.COLUMNS)"
        )

    actual_types: dict[str, str] = {}
    ingested_at_default: str | None = None
    for row in rows:
        column_name, data_type, column_default = row[0], row[1], row[2]
        actual_types[column_name] = data_type
        if column_name == "INGESTED_AT":
            ingested_at_default = column_default

    missing = [c for c in expected if c not in actual_types]
    mismatched = [
        (c, expected[c], actual_types[c])
        for c in expected
        if c in actual_types and actual_types[c] != expected[c]
    ]

    problems: list[str] = []
    if missing:
        problems.append(f"missing column(s): {', '.join(missing)}")
    if mismatched:
        details = ", ".join(f"{c} expected {exp} got {got}" for c, exp, got in mismatched)
        problems.append(f"incompatible data type(s): {details}")
    if "INGESTED_AT" in actual_types and not ingested_at_default:
        problems.append(
            "INGESTED_AT has no column default -- this pipeline relies on Snowflake "
            "to supply it and never sets it from Python"
        )

    if problems:
        raise TableContractError(f"{target.fqn}: contract mismatch -- {'; '.join(problems)}")


def load_jsonl_to_snowflake(
    conn: Any,
    *,
    entity: str,
    jsonl_path: Path,
    shop_domain: str,
    ingestion_run_id: str,
    expected_record_count: int,
) -> LoadResult:
    """Verify the target contract, then PUT + COPY INTO the JSONL batch.

    Uses a plain cursor (``conn.cursor()``) closed in a ``finally`` block
    regardless of outcome; never leaves the connection's cursor open.
    """
    if entity not in ENTITY_TARGETS:
        raise ValueError(f"unknown entity: {entity!r}")
    target = ENTITY_TARGETS[entity]
    run_id = _validate_run_id(ingestion_run_id)
    stage_dir = f"@%{target.table}/{run_id}"

    cursor = conn.cursor()
    try:
        verify_table_contract(cursor, target)

        if expected_record_count == 0:
            logger.info("%s: nothing to load (0 records written), skipping PUT/COPY", target.fqn)
            return LoadResult(
                entity=entity, table_fqn=target.fqn, rows_loaded=0, stage_path=stage_dir
            )

        local_uri = _local_file_uri(jsonl_path)
        cursor.execute(f"PUT '{local_uri}' {stage_dir} AUTO_COMPRESS=TRUE OVERWRITE=TRUE")
        _check_put_succeeded(cursor.fetchall(), jsonl_path)

        staged_file = f"{stage_dir}/{jsonl_path.name}.gz"
        cursor.execute(f"""
            COPY INTO {target.fqn}
                (SHOP_DOMAIN, {target.id_column}, SOURCE_UPDATED_AT, PAYLOAD, INGESTION_RUN_ID)
            FROM (
                SELECT
                    $1:shop_domain::string,
                    $1:{target.envelope_id_key}::string,
                    $1:source_updated_at::timestamp_tz,
                    $1:payload::variant,
                    $1:ingestion_run_id::string
                FROM {staged_file}
            )
            FILE_FORMAT = (TYPE = JSON)
            ON_ERROR = 'ABORT_STATEMENT'
            """)
        _log_copy_result(cursor.fetchall())

        cursor.execute(
            f"SELECT COUNT(*) FROM {target.fqn} WHERE SHOP_DOMAIN = %(shop_domain)s "
            "AND INGESTION_RUN_ID = %(run_id)s",
            {"shop_domain": shop_domain, "run_id": run_id},
        )
        (actual_count,) = cursor.fetchone()

        if actual_count != expected_record_count:
            raise LoadRowCountMismatchError(
                f"{target.fqn}: expected {expected_record_count} row(s) for run "
                f"{run_id}, found {actual_count} -- staged files were left in place "
                f"at {stage_dir} for troubleshooting"
            )

        cursor.execute(f"REMOVE {stage_dir}")
        return LoadResult(
            entity=entity, table_fqn=target.fqn, rows_loaded=actual_count, stage_path=stage_dir
        )
    finally:
        cursor.close()


def _local_file_uri(path: Path) -> str:
    # PUT's file:// URI is part of the SQL text (not a bindable parameter);
    # jsonl_path always comes from our own data/tmp/ writer, never from
    # unsanitised user input, but a defensive quote-escape costs nothing.
    return f"file://{str(path.resolve()).replace(chr(39), '')}"


def _check_put_succeeded(rows: list[Any], jsonl_path: Path) -> None:
    if not rows:
        raise SnowflakeLoadError(f"PUT command for {jsonl_path} returned no result rows")
    for row in rows:
        status = row[6] if len(row) > 6 else None  # PUT result: ..., status, message
        if status not in ("UPLOADED", "SKIPPED"):
            message = row[7] if len(row) > 7 else None
            raise SnowflakeLoadError(
                f"PUT command failed for {jsonl_path}: status={status} message={message}"
            )


def _log_copy_result(rows: list[Any]) -> None:
    # COPY INTO result columns: file, status, rows_parsed, rows_loaded, ...
    for row in rows:
        file_name = row[0] if len(row) > 0 else "?"
        status = row[1] if len(row) > 1 else "?"
        rows_loaded = row[3] if len(row) > 3 else "?"
        logger.info("COPY INTO %s: status=%s rows_loaded=%s", file_name, status, rows_loaded)
