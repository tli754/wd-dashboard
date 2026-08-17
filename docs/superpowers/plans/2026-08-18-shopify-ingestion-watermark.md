# Persisted Watermark for Shopify Ingestion Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace `dags/wd_shopify_ingestion.py`'s `data_interval_start` stand-in with a real, persisted, per-`(entity, shop_domain)` watermark shared by the DAG and the standalone CLI, so a failed or skipped run is automatically caught up by the next successful one in either path.

**Architecture:** A new table `WD_ANALYTICS.METADATA.INGESTION_WATERMARKS` (one row per entity/shop) is read before extraction (when the caller didn't supply `--updated-since`) and advanced only after a successful load, via a new `ingestion/snowflake/watermark.py` module mirroring `ingestion/snowflake/loader.py`'s existing pattern. `ingestion/shopify_pipeline.py::_run_entity` opens one Snowflake connection per non-dry-run entity, covering watermark read, load, and watermark advance.

**Tech Stack:** Python, existing Snowflake connector/fake-cursor test pattern, a new schemachange migration.

**Spec:** `docs/superpowers/specs/2026-08-17-shopify-ingestion-watermark-design.md`

## Global Constraints

- The watermark table is keyed on `(entity, shop_domain)`, not `entity` alone — matches the existing `SHOPIFY_ORDERS`/`SHOPIFY_PRODUCTS` tables already carrying `SHOP_DOMAIN` for future multi-store support.
- An explicit `--updated-since` always overrides the stored watermark — the read never happens if the caller supplied one.
- The watermark only advances when a load actually succeeds (no exception from `load_jsonl_to_snowflake`) **and** at least one record was loaded — never on a dry run (which never opens a Snowflake connection at all, unchanged), never on a failed load, and it stays put (not an error) on a run that legitimately found zero new records.
- The new watermark value is `max(source_updated_at)` among the records that were actually loaded (`clean`), computed via `ingestion.validation.records.parse_timestamp` for correct chronological (not lexicographic) comparison — not the run's own wall-clock time.
- `dry_run` must keep never opening a Snowflake connection — this is an existing, explicitly documented guarantee (`docs/plans/shopify_ingestion.md`) and must not regress.
- No CI wiring, no execution against a real Snowflake account (none exists in this environment). The migration file is verified via `schemachange render` only. The Python logic (unlike the SQL) is fully unit-tested with fake connections/cursors, per this repo's existing `tests/test_snowflake_loader.py`/`tests/test_ingestion_pipeline.py` pattern — TDD applies to Tasks 2 and 3.
- `advance_watermark`'s `MERGE` must never move the watermark backward (`GREATEST(existing, new)`), so an out-of-order call can't regress an already-advanced watermark.

---

### Task 1: Migration for the watermark table

**Files:**
- Create: `migrations/V1.1.0__add_ingestion_watermarks.sql`
- Modify: `docs/architecture.md:48-51`

**Interfaces:**
- Consumes: nothing (first task).
- Produces: `WD_ANALYTICS.METADATA.INGESTION_WATERMARKS` as the exact table name/columns (`ENTITY`, `SHOP_DOMAIN`, `WATERMARK`, `UPDATED_AT`) Tasks 2 and 3 read/write.

- [ ] **Step 1: Create the migration file**

```sql
-- WD Dashboard: add the persisted ingestion watermark table.
--
-- Applied via `schemachange deploy` (see schemachange-config.yml at the
-- repo root), same posture as V1.0.0 -- prepared, not executed, until a
-- real Snowflake account exists.
--
-- WD_ANALYTICS.METADATA.INGESTION_WATERMARKS holds one row per
-- (entity, shop_domain): the SOURCE_UPDATED_AT high-water mark of the
-- most recent record ingestion/shopify_pipeline.py has successfully
-- loaded. Read before extraction (when the caller didn't supply an
-- explicit --updated-since) and advanced only after a successful load
-- -- see ingestion/snowflake/watermark.py. Keyed on (entity,
-- shop_domain), not entity alone, matching SHOPIFY_ORDERS/
-- SHOPIFY_PRODUCTS already carrying SHOP_DOMAIN for future multi-store
-- support.
--
-- METADATA mirrors schemachange's own METADATA.SCHEMACHANGE.CHANGE_HISTORY
-- convention -- a schema for pipeline bookkeeping, kept separate from
-- RAW's pure mirrored-source-data role. Never edit this file once
-- applied -- schemachange checksums it; write a new versioned file for
-- any future change instead.

create schema if not exists wd_analytics.metadata;

create table if not exists wd_analytics.metadata.ingestion_watermarks (
    entity              varchar,
    shop_domain         varchar,
    watermark           timestamp_tz,
    updated_at          timestamp_tz default current_timestamp()
);
```

- [ ] **Step 2: Verify the migration file locally, with no Snowflake connection**

Run: `.venv/bin/schemachange render migrations/V1.1.0__add_ingestion_watermarks.sql`
Expected: prints the rendered SQL (identical to the file's content — no Jinja templating in it) with no error.

- [ ] **Step 3: Add a `METADATA` row to `docs/architecture.md`'s schema-ownership table**

Replace (`docs/architecture.md:48-51`):

```markdown
| Schema | Owner | How it's created/changed |
|---|---|---|
| `RAW` | `migrations/` (applied via `schemachange deploy`) | Versioned, idempotent `CREATE TABLE IF NOT EXISTS` files, tracked in Snowflake's own `METADATA.SCHEMACHANGE.CHANGE_HISTORY` table. |
| `STAGING` / `ANALYTICS` / `REPORTING` | dbt (`dbt/models/`) | Model SQL + `dbt_project.yml`'s `+materialized`/`+schema` config. |
```

with:

```markdown
| Schema | Owner | How it's created/changed |
|---|---|---|
| `RAW` | `migrations/` (applied via `schemachange deploy`) | Versioned, idempotent `CREATE TABLE IF NOT EXISTS` files, tracked in Snowflake's own `METADATA.SCHEMACHANGE.CHANGE_HISTORY` table. |
| `METADATA` | `migrations/` (applied via `schemachange deploy`) | Same mechanism as `RAW` -- pipeline bookkeeping (e.g. `INGESTION_WATERMARKS`), kept separate from `RAW`'s pure mirrored-source-data role. |
| `STAGING` / `ANALYTICS` / `REPORTING` | dbt (`dbt/models/`) | Model SQL + `dbt_project.yml`'s `+materialized`/`+schema` config. |
```

- [ ] **Step 4: Verify no stale references and commit**

Run: `grep -c "INGESTION_WATERMARKS" docs/architecture.md` — expect `1`.

```bash
git add migrations/V1.1.0__add_ingestion_watermarks.sql docs/architecture.md
git commit -m "Add migration for the persisted ingestion watermark table"
```

---

### Task 2: `ingestion/snowflake/watermark.py`

**Files:**
- Create: `ingestion/snowflake/watermark.py`
- Test: `tests/test_watermark.py`

**Interfaces:**
- Consumes: nothing new (only `typing.Any` for the connection type, matching `ingestion/snowflake/loader.py`'s style).
- Produces: `read_watermark(conn, *, entity: str, shop_domain: str) -> str | None` and `advance_watermark(conn, *, entity: str, shop_domain: str, new_value: str) -> None` — both take an **open connection** (not a cursor) and manage their own cursor lifecycle internally, mirroring `load_jsonl_to_snowflake`'s pattern. Task 3 imports both by name into `ingestion/shopify_pipeline.py` and calls them directly.

- [ ] **Step 1: Write the failing tests**

Create `tests/test_watermark.py`:

```python
"""Tests for ingestion.snowflake.watermark.

The Snowflake connection/cursor is entirely faked -- no real connector,
no real credentials, matching tests/test_snowflake_loader.py.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from ingestion.snowflake.watermark import advance_watermark, read_watermark


class _FakeCursor:
    def __init__(self, existing_watermark: datetime | None) -> None:
        self._existing_watermark = existing_watermark
        self.executed: list[tuple[str, dict[str, Any] | None]] = []
        self.closed = False

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> None:
        self.executed.append((sql, params))

    def fetchone(self) -> tuple | None:
        if self._existing_watermark is None:
            return None
        return (self._existing_watermark,)

    def close(self) -> None:
        self.closed = True


class _FakeConnection:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor

    def cursor(self) -> _FakeCursor:
        return self._cursor


def test_read_watermark_returns_none_when_no_row_exists() -> None:
    cursor = _FakeCursor(existing_watermark=None)
    conn = _FakeConnection(cursor)

    result = read_watermark(conn, entity="orders", shop_domain="shop.myshopify.com")

    assert result is None
    sql, params = cursor.executed[0]
    assert "SELECT" in sql
    assert params == {"entity": "orders", "shop_domain": "shop.myshopify.com"}
    assert cursor.closed is True


def test_read_watermark_returns_isoformat_string_when_row_exists() -> None:
    existing = datetime(2026, 8, 1, 12, 0, 0, tzinfo=timezone.utc)
    cursor = _FakeCursor(existing_watermark=existing)
    conn = _FakeConnection(cursor)

    result = read_watermark(conn, entity="orders", shop_domain="shop.myshopify.com")

    assert result == existing.isoformat()


def test_advance_watermark_issues_a_merge_with_bound_parameters_and_greatest() -> None:
    cursor = _FakeCursor(existing_watermark=None)
    conn = _FakeConnection(cursor)

    advance_watermark(
        conn,
        entity="orders",
        shop_domain="shop.myshopify.com",
        new_value="2026-08-01T00:00:00+00:00",
    )

    sql, params = cursor.executed[0]
    assert "MERGE INTO" in sql
    assert "GREATEST" in sql
    assert params == {
        "entity": "orders",
        "shop_domain": "shop.myshopify.com",
        "new_value": "2026-08-01T00:00:00+00:00",
    }
    assert cursor.closed is True
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `.venv/bin/pytest tests/test_watermark.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'ingestion.snowflake.watermark'`.

- [ ] **Step 3: Write the implementation**

Create `ingestion/snowflake/watermark.py`:

```python
"""Persisted per-(entity, shop) watermark for incremental Shopify extraction.

WD_ANALYTICS.METADATA.INGESTION_WATERMARKS holds one row per (entity,
shop_domain): the SOURCE_UPDATED_AT high-water mark of the most recent
record this pipeline has successfully loaded. ingestion/shopify_pipeline.py
reads it before extraction (when the caller didn't supply an explicit
--updated-since) and advances it after a successful load -- see
docs/architecture.md's "Snowflake schema ownership and evolution".

Like ingestion/snowflake/loader.py::load_jsonl_to_snowflake, both
functions here take an open connection and manage their own cursor
lifecycle (open, use, close in a finally block) rather than requiring
the caller to pass an already-open cursor.

No connection is opened by importing this module -- callers pass in an
already-open connection (see ingestion.snowflake.connection).
"""

from __future__ import annotations

from typing import Any

_TABLE = "WD_ANALYTICS.METADATA.INGESTION_WATERMARKS"


def read_watermark(conn: Any, *, entity: str, shop_domain: str) -> str | None:
    """Read the persisted watermark for (entity, shop_domain).

    Returns an ISO-8601 string, or None if no row exists yet (first-ever
    run for this entity/shop). Read-only -- issues no DDL, no writes.
    """
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"SELECT WATERMARK FROM {_TABLE} "
            "WHERE ENTITY = %(entity)s AND SHOP_DOMAIN = %(shop_domain)s",
            {"entity": entity, "shop_domain": shop_domain},
        )
        row = cursor.fetchone()
        if row is None or row[0] is None:
            return None
        return row[0].isoformat()
    finally:
        cursor.close()


def advance_watermark(conn: Any, *, entity: str, shop_domain: str, new_value: str) -> None:
    """Advance the watermark for (entity, shop_domain) to new_value.

    Inserts a new row if none exists yet; otherwise moves the stored
    watermark forward via GREATEST() -- never backward, so an
    out-of-order call (e.g. a delayed retry of an older run) can never
    regress an already-advanced watermark.
    """
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"""
            MERGE INTO {_TABLE} AS target
            USING (
                SELECT %(entity)s AS ENTITY, %(shop_domain)s AS SHOP_DOMAIN,
                       %(new_value)s::timestamp_tz AS WATERMARK
            ) AS source
            ON target.ENTITY = source.ENTITY AND target.SHOP_DOMAIN = source.SHOP_DOMAIN
            WHEN MATCHED THEN UPDATE SET
                WATERMARK = GREATEST(target.WATERMARK, source.WATERMARK),
                UPDATED_AT = CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN INSERT (ENTITY, SHOP_DOMAIN, WATERMARK)
                VALUES (source.ENTITY, source.SHOP_DOMAIN, source.WATERMARK)
            """,
            {"entity": entity, "shop_domain": shop_domain, "new_value": new_value},
        )
    finally:
        cursor.close()
```

- [ ] **Step 4: Run the tests to verify they pass**

Run: `.venv/bin/pytest tests/test_watermark.py -v`
Expected: PASS, 3/3.

- [ ] **Step 5: Commit**

```bash
git add ingestion/snowflake/watermark.py tests/test_watermark.py
git commit -m "Add ingestion.snowflake.watermark: read/advance the persisted watermark"
```

---

### Task 3: Integrate the watermark into `ingestion/shopify_pipeline.py`

**Files:**
- Modify: `ingestion/shopify_pipeline.py` (imports, module docstring, `_run_entity`, new `_entity_connection` helper)
- Modify: `tests/test_ingestion_pipeline.py` (extend 3 existing tests, add 5 new ones)

**Interfaces:**
- Consumes: `read_watermark`/`advance_watermark` from Task 2, imported by name (`from ingestion.snowflake.watermark import advance_watermark, read_watermark`) so tests can `monkeypatch.setattr(pipeline_module, "read_watermark", ...)` / `"advance_watermark"`, matching this file's existing pattern for `snowflake_connection`/`load_jsonl_to_snowflake`.
- Produces: `run_shopify_ingestion`'s public signature is unchanged (`updated_since: str | None` — `None` now means "resolve from the watermark," not "extract everything"). Task 4 relies on this: the DAG no longer needs to compute `updated_since` itself.

- [ ] **Step 1: Write the failing tests**

Add to `tests/test_ingestion_pipeline.py`, after the existing imports (keep the existing `ORDER_PAGE`/`PRODUCT_PAGE`/`_StubShopifyClient` etc. as they are):

```python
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
```

Then add these test functions:

```python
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

    def fake_read_watermark(conn, *, entity, shop_domain):
        return None

    def boom_advance_watermark(*a, **k):
        raise AssertionError("advance_watermark must not be called after a failed load")

    def failing_loader(*a, **k):
        raise RuntimeError("Snowflake unreachable")

    monkeypatch.setattr(pipeline_module, "snowflake_connection", fake_snowflake_connection)
    monkeypatch.setattr(pipeline_module, "read_watermark", fake_read_watermark)
    monkeypatch.setattr(pipeline_module, "advance_watermark", boom_advance_watermark)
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
```

Now update the 3 existing tests that open a non-dry-run Snowflake connection, so they mock the new calls too (they'll otherwise try to call `.cursor()` on the fake connection's bare `object()`):

In `test_successful_end_to_end_pipeline_loads_and_cleans_up` (uses an explicit `updated_since`, so only `advance_watermark` needs mocking), find this exact line:

```python
    monkeypatch.setattr(pipeline_module, "load_jsonl_to_snowflake", fake_load_jsonl_to_snowflake)
```

and add a new line directly after it:

```python
    monkeypatch.setattr(pipeline_module, "advance_watermark", lambda *a, **k: None)
```

In `test_keep_jsonl_retains_file_after_successful_load` (uses `updated_since=None`, so both need mocking), find the same anchor line:

```python
    monkeypatch.setattr(pipeline_module, "load_jsonl_to_snowflake", fake_load_jsonl_to_snowflake)
```

and add two new lines directly after it:

```python
    monkeypatch.setattr(pipeline_module, "read_watermark", lambda *a, **k: None)
    monkeypatch.setattr(pipeline_module, "advance_watermark", lambda *a, **k: None)
```

In `test_failure_retains_local_jsonl_and_reports_non_success` (uses `updated_since=None`; the load fails before `advance_watermark` would ever be reached, so only `read_watermark` needs mocking), find this exact line:

```python
    monkeypatch.setattr(pipeline_module, "snowflake_connection", fake_snowflake_connection)
```

and add a new line directly after it:

```python
    monkeypatch.setattr(pipeline_module, "read_watermark", lambda *a, **k: None)
```

- [ ] **Step 2: Run the tests to verify the new ones fail**

Run: `.venv/bin/pytest tests/test_ingestion_pipeline.py -v`
Expected: the 5 new tests FAIL (`AttributeError: module 'ingestion.shopify_pipeline' has no attribute 'read_watermark'` or similar, since `_run_entity` doesn't call it yet); the 3 updated existing tests still PASS unchanged (the new `monkeypatch.setattr` calls are harmless no-ops against current code, since nothing in `_run_entity` reads `pipeline_module.read_watermark`/`advance_watermark` yet).

- [ ] **Step 3: Update the module docstring**

In `ingestion/shopify_pipeline.py`, replace the module docstring's flow diagram line:

```
    create run ID
        -> extract from Shopify (GraphQL, cursor-paginated, optional
           updated_at incremental filter)
```

with:

```
    create run ID
        -> resolve --updated-since: use it if given, else read the
           persisted watermark (WD_ANALYTICS.METADATA.INGESTION_WATERMARKS,
           see ingestion/snowflake/watermark.py) -- None if neither exists
        -> extract from Shopify (GraphQL, cursor-paginated, optional
           updated_at incremental filter)
```

- [ ] **Step 4: Update imports**

In `ingestion/shopify_pipeline.py`, replace:

```python
from __future__ import annotations

import logging
import uuid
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
from ingestion.snowflake_client import SnowflakeConfig
from ingestion.validation.records import validate_order_records, validate_product_records
```

with:

```python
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
```

- [ ] **Step 5: Replace `_run_entity` and add `_entity_connection`**

Replace the entire existing `_run_entity` function (from `def _run_entity(` through its closing `return result`, i.e. everything between `new_run_id`/`build_shopify_client`/`run_shopify_ingestion` above it and `_cleanup_local` below it) with:

```python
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
                updated_since = read_watermark(
                    conn, entity=entity, shop_domain=client.store_domain
                )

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
            result.ok = not issues

            if clean:
                new_watermark = max(
                    clean, key=lambda r: parse_timestamp(r["source_updated_at"])
                )["source_updated_at"]
                advance_watermark(
                    conn, entity=entity, shop_domain=client.store_domain, new_value=new_watermark
                )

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
```

- [ ] **Step 6: Run the full test file to verify everything passes**

Run: `.venv/bin/pytest tests/test_ingestion_pipeline.py -v`
Expected: PASS, all tests (the existing ones plus the 5 new ones).

- [ ] **Step 7: Run the full suite once**

Run: `.venv/bin/pytest -q`
Expected: PASS, all tests, output pristine (no warnings).

- [ ] **Step 8: Commit**

```bash
git add ingestion/shopify_pipeline.py tests/test_ingestion_pipeline.py
git commit -m "Resolve --updated-since from the persisted watermark in ingestion/shopify_pipeline.py"
```

---

### Task 4: Wire the DAG to the watermark, close out the docs

**Files:**
- Modify: `dags/wd_shopify_ingestion.py`
- Modify: `docs/plans/shopify_ingestion.md`
- Modify: `README.md:122-128`

**Interfaces:**
- Consumes: `run_shopify_ingestion`'s unchanged public signature from Task 3 (`updated_since=None` now resolves via the watermark).
- Produces: nothing later tasks depend on — this is the last task.

- [ ] **Step 1: Update `dags/wd_shopify_ingestion.py`**

Replace the whole file's content with:

```python
"""Airflow DAG: wd_shopify_ingestion.

Schedules the real Shopify GraphQL -> Snowflake RAW ingestion pipeline
(``ingestion/shopify_pipeline.py``, already exercised standalone via
``scripts/run_shopify_ingestion.py``) as two independent daily tasks:

    extract_load_orders
    extract_load_products

A separate DAG from ``wd_ecommerce_sample_pipeline`` -- that one is scoped
to the local sample-CSV pipeline and has nothing to do with Shopify;
mirrors ``ingestion/shopify_pipeline.py`` already being its own module
rather than overloading ``ingestion/pipeline.py``.

Orders and products have no dependency edge between them: the underlying
pipeline's own contract is "a failure in one entity never stops the
other" (see ``ingestion/shopify_pipeline.py``), and giving each its own
Airflow task lets retries/alerts/history track the two independently.

Incremental window
-------------------
``updated_since`` is left unset here -- ``run_shopify_ingestion`` resolves
it from the persisted watermark in
``WD_ANALYTICS.METADATA.INGESTION_WATERMARKS`` (see
``ingestion/snowflake/watermark.py``), the last point this entity was
successfully loaded through, whether by this DAG or a manual CLI run. A
failed or skipped run doesn't lose anything: the next successful run
picks up exactly where the last one left off, since the watermark only
advances after a load actually succeeds.

This module must import cleanly with no Shopify/Snowflake credentials
present -- like ``wd_ecommerce_pipeline.py``, it's validated in CI/tests
via `airflow dags list-import-errors` or a plain Python import, neither
of which touches any external system. That's why
``ingestion.shopify_pipeline`` is imported inside each task callable,
not at module import time.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "wd-dashboard",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _run_entity(entity: str) -> None:
    """Run one Shopify entity, letting the persisted watermark resolve
    ``--updated-since`` -- see the module docstring."""
    from ingestion.shopify_pipeline import run_shopify_ingestion

    result = run_shopify_ingestion(
        entities=[entity],
        updated_since=None,
        dry_run=False,
        keep_jsonl=False,
    )
    result.print_summary()
    if not result.success:
        raise ValueError(f"Shopify {entity} ingestion failed -- see task log above for details")


def _extract_load_orders(**_context) -> None:
    _run_entity("orders")


def _extract_load_products(**_context) -> None:
    _run_entity("products")


with DAG(
    dag_id="wd_shopify_ingestion",
    description=(
        "Shopify GraphQL Admin API -> Snowflake RAW ingestion: orders and "
        "products, extracted incrementally each day via a persisted watermark."
    ),
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["wd-dashboard", "shopify"],
) as dag:
    extract_load_orders = PythonOperator(
        task_id="extract_load_orders",
        python_callable=_extract_load_orders,
    )

    extract_load_products = PythonOperator(
        task_id="extract_load_products",
        python_callable=_extract_load_products,
    )
```

- [ ] **Step 2: Verify the DAG still imports cleanly**

Run (requires `apache-airflow` installed — `pip install -e ".[airflow]"` if it isn't already in this checkout's `.venv`):

```bash
AIRFLOW_HOME=/tmp/wd_dashboard_airflow_check .venv/bin/python -c "
import sys
sys.path.insert(0, '.')
from airflow.models import DagBag
bag = DagBag(dag_folder='dags', include_examples=False)
print('errors:', bag.import_errors)
print('dags:', sorted(bag.dags.keys()))
"
rm -rf /tmp/wd_dashboard_airflow_check
```

Expected: `errors: {}` and `dags: ['wd_ecommerce_sample_pipeline', 'wd_shopify_ingestion']`.

- [ ] **Step 3: Resolve `docs/plans/shopify_ingestion.md`'s "Next step" section**

Replace:

```markdown
- **No persisted watermark**: `--updated-since` is derived from
  Airflow's own `data_interval_start` for scheduled runs (see
  **Airflow orchestration** below) or must be supplied by hand for a
  manual CLI run; nothing here remembers the last successful extraction
  time independent of the schedule. See **Next step**.
```

with:

```markdown
- ~~**No persisted watermark**~~ -- resolved, see **Incremental watermark**
  below.
```

Replace the `## Next step` section (its heading and the paragraph below it, at the end of the file) with:

```markdown
## Incremental watermark

`--updated-since`, when not supplied explicitly, is resolved from a
persisted per-`(entity, shop_domain)` watermark in
`WD_ANALYTICS.METADATA.INGESTION_WATERMARKS` (see
`ingestion/snowflake/watermark.py` and `docs/architecture.md`'s
"Snowflake schema ownership and evolution"). The watermark only advances
after a load actually succeeds, to the max `SOURCE_UPDATED_AT` among the
records that were loaded -- so a failed or skipped run never loses data:
the next successful run (whether the daily DAG or a manual CLI run)
picks up exactly where the last one left off. An explicit
`--updated-since` always overrides the stored watermark.
```

- [ ] **Step 4: Update `README.md`'s roadmap item 2**

Replace (`README.md:122-128`):

```markdown
2. **Shopify ingestion**: persist a watermark so `--updated-since` is
   computed from the last successful run instead of Airflow's
   `data_interval_start` (see
   [`docs/shopify_ingestion.md`](docs/plans/shopify_ingestion.md#next-step)).
   `scripts/run_shopify_ingestion.py` is already wired into
   [`dags/wd_shopify_ingestion.py`](dags/wd_shopify_ingestion.py) as a
   daily Airflow DAG.
```

with:

```markdown
2. **Shopify ingestion**: `scripts/run_shopify_ingestion.py` and
   [`dags/wd_shopify_ingestion.py`](dags/wd_shopify_ingestion.py) already
   persist a per-entity watermark
   (`WD_ANALYTICS.METADATA.INGESTION_WATERMARKS`, see
   [`docs/shopify_ingestion.md`](docs/plans/shopify_ingestion.md#incremental-watermark))
   -- `--updated-since` is computed automatically from the last
   successful load, shared by both the CLI and the daily Airflow DAG.
   Needs a real Snowflake account to actually run against.
```

- [ ] **Step 5: Verify no stale references remain**

Run: `grep -rn "data_interval_start\|No persisted watermark" README.md dags/ docs/plans/shopify_ingestion.md`
Expected: no output (zero matches).

- [ ] **Step 6: Commit**

```bash
git add dags/wd_shopify_ingestion.py docs/plans/shopify_ingestion.md README.md
git commit -m "Wire the DAG to the persisted watermark, close out the docs"
```
