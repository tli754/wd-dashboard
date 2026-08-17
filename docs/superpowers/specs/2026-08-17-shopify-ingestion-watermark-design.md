# Persisted watermark for Shopify ingestion

## Context

`docs/plans/shopify_ingestion.md`'s "Next step" (present since the pipeline
was first built) named this explicitly: persist a watermark (last
successful `SOURCE_UPDATED_AT` per entity) so `--updated-since` is
computed automatically instead of supplied by hand. Since then,
`dags/wd_shopify_ingestion.py` was built using Airflow's own
`data_interval_start` as an interim stand-in -- explicitly documented as
temporary, precisely because it has no memory of a missed or failed run:
a skipped day's changes are silently never captured, since
`data_interval_start` only reflects "when this run's scheduled window
started," not "the last point this pipeline actually, successfully got
data through."

This spec replaces that stand-in with a real, persisted, per-entity
watermark shared by both the Airflow DAG and the standalone CLI
(`scripts/run_shopify_ingestion.py`), so a failure in either path is
automatically caught up by the next successful run in either path.

## Goals

- A failed or skipped run never silently loses data: the next successful
  run (DAG or CLI) picks up exactly where the last successful one left
  off, per entity.
- The CLI and the DAG share one watermark -- a manual run and a scheduled
  run are the same mechanism, not two.
- An explicit `--updated-since` always overrides the stored watermark
  (manual backfill/reset stays possible, unchanged from today).
- The watermark can never advance past what was actually, successfully
  loaded into Snowflake -- no data loss is possible from watermark logic
  itself, even under partial failure.

## Non-goals

- **No change to `dry_run` never touching Snowflake.** A dry run still
  cannot read or write a watermark (there's no connection to read one
  from); it requires an explicit `--updated-since`, or performs a full
  extract, exactly as today.
- **No multi-shop support built now.** Only one `SHOPIFY_STORE_DOMAIN` is
  configured today. The watermark table is keyed on `(entity,
  shop_domain)` so a second store doesn't need a second migration later,
  but nothing here adds multi-shop orchestration.
- **No change to the 60-day order-history limitation.** A first-ever run
  with no watermark and no `--updated-since` still hits Shopify's own
  history limit on `orders` without the `read_all_orders` scope -- an
  existing, documented, unrelated constraint.
- **No CI wiring, no execution against a real Snowflake account** (none
  exists in this environment) -- same posture as the rest of this
  repo's Snowflake-touching work. Unlike the schemachange migration
  work, however, the *Python logic* here (not the SQL DDL) is fully
  unit-testable with a fake connection/cursor, matching this repo's
  existing pattern in `tests/test_snowflake_loader.py` and
  `tests/test_ingestion_pipeline.py` -- and must be, via TDD.

## Approach chosen, and the alternative considered

**Chosen: a dedicated watermark table**,
`WD_ANALYTICS.METADATA.INGESTION_WATERMARKS`, read before extraction and
written after a successful load.

**Alternative considered: derive the watermark from
`MAX(SOURCE_UPDATED_AT)` on the RAW table itself**, no separate storage.
Rejected on explicit request (Tao's stated preference) after being
presented as the initially-recommended option, for its simplicity and
self-correcting property (nothing to keep in sync, since there's nothing
separate). The dedicated-table approach trades that off for being more
explicit and self-documenting as "this is the incremental-extraction
mechanism" -- someone browsing the schema sees it directly, without
needing to know that RAW's own `MAX()` doubles as pipeline state.

## Design

### Schema

New migration `migrations/V1.1.0__add_ingestion_watermarks.sql` (the
first real exercise of the versioned-migration workflow adopted in
`migrations/V1.0.0__init_wd_analytics.sql`):

```sql
create schema if not exists wd_analytics.metadata;

create table if not exists wd_analytics.metadata.ingestion_watermarks (
    entity              varchar,
    shop_domain         varchar,
    watermark           timestamp_tz,
    updated_at          timestamp_tz default current_timestamp()
);
```

`METADATA` mirrors schemachange's own `METADATA.SCHEMACHANGE.CHANGE_HISTORY`
convention -- a schema for pipeline bookkeeping, kept separate from
`RAW`'s pure mirrored-source-data role (see `docs/architecture.md`'s
schema-ownership table, which gains a `METADATA` row alongside `RAW`).
Keyed on `(entity, shop_domain)`, not `entity` alone, for the reason in
Non-goals above. `updated_at` is the table's own bookkeeping column
(when this row was last touched), separate from `watermark` (the actual
high-water-mark value used as `--updated-since`).

### New module: `ingestion/snowflake/watermark.py`

Mirrors the existing single-responsibility pattern of
`ingestion/snowflake/loader.py` -- its own file, not folded into
`loader.py`, which stays focused on the JSONL-load responsibility alone.

```python
def read_watermark(cursor: Any, *, entity: str, shop_domain: str) -> str | None:
    """Read-only SELECT. Returns the ISO-8601 string, or None if no row exists yet."""

def advance_watermark(cursor: Any, *, entity: str, shop_domain: str, new_value: str) -> None:
    """MERGE: insert if absent, else set watermark = GREATEST(watermark, new_value).
    Never moves the watermark backward -- safe even if called with an
    out-of-order value (e.g. a delayed retry of an older run)."""
```

Both take a `cursor`, not a connection -- matching `loader.py`'s
existing `verify_table_contract`/`load_jsonl_to_snowflake` signatures,
so both are trivially testable against a fake cursor the same way
`tests/test_snowflake_loader.py` already fakes one.

### Integration into `ingestion/shopify_pipeline.py::_run_entity`

Today, for a non-dry-run, the Snowflake connection opens only around the
load step, *after* extraction and validation. This changes to open once
at the top of the entity's run, for non-dry-run only (dry-run continues
to open no connection at all -- see Non-goals):

```text
if dry_run:
    extract -> validate -> write JSONL -> return (unchanged from today)

else:
    open one Snowflake connection for this entity's whole run
        if updated_since is None:
            updated_since = read_watermark(cursor, entity, shop_domain)
        extract (using updated_since, whether given or read) -> validate -> write JSONL
        if clean records list is non-empty:
            load_jsonl_to_snowflake(...)  -- existing verify/PUT/COPY/verify-count flow, unchanged
            if load succeeded:
                new_watermark = max(record["source_updated_at"] for record in clean)
                advance_watermark(cursor, entity, shop_domain, new_watermark)
        else:
            skip load entirely (existing "nothing to load" behavior in loader.py), watermark unchanged
```

Explicit rules, all already implied by existing per-entity semantics but
stated here precisely:

- **The watermark only advances on a fully successful load.** If
  validation dropped any record (`ok=False`, per existing semantics) but
  the clean subset still loaded successfully, the watermark still
  advances to the max `source_updated_at` among the *clean, loaded*
  records only -- consistent with "the clean subset still made it
  through," not with the dropped ones. If the load itself fails (`ok=False`
  from a `SnowflakeLoadError`/`LoadRowCountMismatchError`), the watermark
  does **not** advance at all -- the next run retries the same window.
- **A run producing zero clean records is a legitimate success that
  doesn't move the watermark.** Nothing changed in Shopify since last
  time; the next run asks the same question again, cheaply, until
  something changes. This already matches `loader.py`'s existing
  "nothing to load (0 records written), skipping PUT/COPY" behavior --
  `advance_watermark` is simply never called in this case.
- **An explicit `--updated-since` always wins** over any stored
  watermark -- read never happens if the caller supplied one.

### CLI/DAG-facing behavior

`dags/wd_shopify_ingestion.py::_run_entity` (the DAG's helper, distinct
from `shopify_pipeline.py`'s function of the same name) stops passing
`data_interval_start` as `--updated-since` entirely -- the module
docstring's "Airflow's own data_interval_start" framing is removed, since
the watermark now supersedes it for both the DAG and a manual CLI run
with `--updated-since` omitted. `scripts/run_shopify_ingestion.py`'s CLI
surface (`--entities`, `--updated-since`, `--dry-run`, `--keep-jsonl`)
does not change -- `--updated-since` remains optional exactly as today,
its meaning (an override) is just now backed by a real fallback instead
of "extract everything."

### Verification plan

Unlike the schemachange migration work, this is real Python logic with
an existing, established fake-connection test pattern to extend:

1. **`tests/test_watermark.py`** (new, mirroring
   `tests/test_snowflake_loader.py`'s fake-cursor style): `read_watermark`
   returns `None` when no row exists, returns the stored value when one
   does; `advance_watermark` inserts a new row when none exists, and only
   moves an existing row's value forward (a call with an older value is a
   no-op on the stored value).
2. **`tests/test_ingestion_pipeline.py`** gains cases extending its
   existing fully-mocked `_run_entity` tests: a successful load with no
   explicit `--updated-since` reads the watermark and uses it; a
   successful load advances the watermark to the max
   `source_updated_at` among loaded records; a load failure leaves the
   watermark untouched; a zero-clean-records run succeeds without
   advancing the watermark; an explicit `--updated-since` skips the
   watermark read entirely.
3. **Migration file**: same posture as `migrations/V1.0.0`-- verified via
   `schemachange render`, never `deploy` (no real account exists here).
4. **`docs/architecture.md`**: schema-ownership table gains a `METADATA`
   row (owner: `migrations/`, same as `RAW`); `docs/plans/shopify_ingestion.md`'s
   "Next step" section is resolved/removed, replaced with a description
   of the watermark mechanism in the main body (mirroring how the
   Airflow-orchestration section already reads).

## Risks / open questions

- **`shop_domain` at read time comes from `client.store_domain`** (the
  configured `SHOPIFY_STORE_DOMAIN`), same source already used when
  writing envelopes and loading -- no new config surface, but worth
  naming: the watermark is scoped to whichever store the running
  process is configured for, by construction.
- **First-ever run behavior is unchanged from today's documented
  behavior**: no watermark row, no `--updated-since` -> full extract,
  still subject to the 60-day order-history limitation. Not a new risk,
  just worth restating since the watermark doesn't remove it.
