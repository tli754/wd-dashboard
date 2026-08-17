# Snowflake Schema Migration Tooling (schemachange) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the hand-run `scripts/initialise_snowflake.sql` with `schemachange` (Snowflake Labs' migration tool) and a versioned `migrations/` folder, so every future RAW schema change goes through a tracked, versioned migration file instead of an idempotent-DDL-only script.

**Architecture:** `schemachange` (installed as a new `pyproject.toml` extra) applies numbered `.sql` files from `migrations/` against Snowflake, tracking which have already run in a `METADATA.SCHEMACHANGE.CHANGE_HISTORY` table it creates itself. `migrations/V1.0.0__init_wd_analytics.sql` carries forward today's already-reviewed DDL (database, 4 schemas, warehouse, the two Shopify RAW tables), minus the 4 CSV-derived RAW tables nothing loads into yet. `scripts/initialise_snowflake.sql` is deleted; `migrations/` becomes the sole RAW-DDL owner. 8 files that name the old script get updated to reference the new mechanism.

**Tech Stack:** Python, `schemachange>=4.0` (Snowflake Labs' CLI), Snowflake SQL DDL, Make, existing `SNOWFLAKE_*` env var convention.

**Spec:** `docs/superpowers/specs/2026-08-17-snowflake-schema-migrations-design.md`

## Global Constraints

- Tool is `schemachange>=4.0`, added as its own `migrations` extra in `pyproject.toml` — kept separate from the existing `snowflake` extra (that one is the Python client library the pipeline imports at runtime; this is a CLI a developer runs by hand).
- Connection credentials come **only** from `SNOWFLAKE_*` environment variables (`SNOWFLAKE_ACCOUNT`/`USER`/`PASSWORD`/`ROLE`/`WAREHOUSE`/`DATABASE`) — never written into `schemachange-config.yml`, which is committed to git.
- `migrations/V1.0.0__init_wd_analytics.sql`'s Shopify table DDL must stay column-for-column identical to what it already was in `scripts/initialise_snowflake.sql` (verified against `ingestion/snowflake/loader.py::ENTITY_TARGETS`/`_expected_columns` in commit `84f0f49`) — this plan relocates and reframes that DDL, it does not change its content.
- No `ALTER TABLE` statements in this change — nothing about the existing tables' shape is changing.
- No CSV-derived RAW tables (`customers`, `products`, `orders`, `order_items`) are created in this migration — nothing in this repo loads CSV data into Snowflake yet (`load_snowflake_raw` in `dags/wd_ecommerce_pipeline.py` is still a placeholder).
- No CI wiring (this repo has no CI/CD at all) and no execution against a real Snowflake account (none exists in this environment) — verify via `schemachange render` (local, no connection) instead of `schemachange deploy`.
- **Spec ambiguity resolved here**: the spec's Non-goals said "no changes to `dbt/wd_analytics/models/sources.yml` or the staging models," but its own Doc Ripple table separately lists a comment-only fix in that same file. Resolution: the `sources:` YAML declarations and every staging model `.sql` file are untouched (matches the Non-goal's intent — no semantic dbt change); only the stale file-path reference inside `sources.yml`'s header *comment* is corrected, because it names a file this plan deletes.
- `scripts/initialise_snowflake.sql` is deleted once `migrations/V1.0.0__init_wd_analytics.sql` exists — `migrations/` is the sole RAW-DDL owner afterward, never both.
- No full `pytest` run for docs-only tasks (nothing in `tests/` covers markdown/YAML/SQL). Where a `.py` file's docstring changes (`dags/wd_ecommerce_pipeline.py`), verify with the existing `DagBag` import check already used elsewhere in this repo, not the full suite — per `CLAUDE.md`'s test-run-scoping rule.

---

### Task 1: Add schemachange dependency and `make migrate` target

**Files:**
- Modify: `pyproject.toml`
- Modify: `Makefile`

**Interfaces:**
- Consumes: nothing (first task).
- Produces: the `schemachange` CLI available in `.venv` after `pip install -e ".[migrations]"`; a `make migrate` target that runs `schemachange deploy`. Task 2 relies on `schemachange` being installed to run `schemachange render`.

- [ ] **Step 1: Add the `migrations` extra to `pyproject.toml`**

Open `pyproject.toml` and add a new group after the existing `snowflake` extra (around line 20-22, right before `dev = [...]`):

```toml
snowflake = [
    "snowflake-connector-python>=3.10",
]
migrations = [
    # Snowflake Labs' own migration tool -- applies versioned .sql files
    # from migrations/ and tracks them in Snowflake's own
    # METADATA.SCHEMACHANGE.CHANGE_HISTORY table. Kept separate from the
    # `snowflake` extra above: that's the Python client library the
    # pipeline imports at runtime, this is a CLI a developer runs by
    # hand -- different concern, useful to install independently.
    "schemachange>=4.0",
]
dev = [
```

- [ ] **Step 2: Install it and verify the CLI works**

Run: `.venv/bin/pip install -e ".[migrations]"`
Expected: installs cleanly (pulls in `snowflake-connector-python`, `cryptography`, and other transitive deps).

Run: `.venv/bin/schemachange --version`
Expected: prints a version string (e.g. `schemachange version: 4.x.x`), confirming the CLI is on `PATH` inside the venv.

- [ ] **Step 3: Add the `migrate` target to `Makefile`**

Open `Makefile` and add, after the existing `format` target and before `docker-build`:

```makefile
migrate:
	schemachange deploy
```

Also update the `.PHONY` line at the top of the file to include it:

```makefile
.PHONY: install pipeline test lint format migrate docker-build docker-run
```

- [ ] **Step 4: Verify the Makefile target is wired correctly without running it for real**

Run: `make -n migrate`
Expected: prints `schemachange deploy` (a dry-run print of the command `make` would execute) — confirms the target name and command are correct without needing a live Snowflake account.

- [ ] **Step 5: Commit**

```bash
git add pyproject.toml Makefile
git commit -m "Add schemachange dependency and make migrate target"
```

---

### Task 2: Create the versioned migration and delete the old init script

**Files:**
- Create: `schemachange-config.yml`
- Create: `migrations/V1.0.0__init_wd_analytics.sql`
- Delete: `scripts/initialise_snowflake.sql`

**Interfaces:**
- Consumes: `schemachange` CLI installed by Task 1.
- Produces: `migrations/V1.0.0__init_wd_analytics.sql` as the exact filename every later task's doc references point to. `schemachange-config.yml`'s `root_folder: migrations` is what makes that file discoverable by `schemachange deploy`/`render`.

- [ ] **Step 1: Create `schemachange-config.yml` at the repo root**

```yaml
config_version: 2
root_folder: 'migrations'
change_history_table: 'METADATA.SCHEMACHANGE.CHANGE_HISTORY'
create_change_history_table: true
```

No credentials or account identifiers here — this file is committed to git. Connection details come entirely from `SNOWFLAKE_*` environment variables (schemachange reads them natively; confirmed by reading `schemachange/config/utils.py::get_snowflake_password` in the installed package, which calls `os.getenv("SNOWFLAKE_PASSWORD")` directly).

- [ ] **Step 2: Create `migrations/V1.0.0__init_wd_analytics.sql`**

```sql
-- WD Dashboard: Snowflake initialisation migration.
--
-- Applied via `schemachange deploy` (see schemachange-config.yml at the
-- repo root) against a real Snowflake account -- not run automatically
-- by anything in this repo. The CSV sample-data path (data/sample/)
-- still doesn't need it or a real Snowflake account at all; the Shopify
-- pipeline (ingestion/shopify_pipeline.py) does, and is the one
-- pipeline here that actually connects to Snowflake for real.
-- Statements are all safe/idempotent (`IF NOT EXISTS`), with no
-- destructive commands and no secrets.
--
-- Layout:
--   WD_ANALYTICS
--   +-- RAW         hand-maintained tables (this migrations/ folder)
--   +-- STAGING      dbt staging views (see dbt/wd_analytics/models/staging)
--   +-- ANALYTICS    dbt dimension/fact tables (marts/dimensions, marts/facts)
--   +-- REPORTING    dbt pre-aggregated marts for Power BI (marts/reporting)
--
-- STAGING/ANALYTICS/REPORTING are created and populated by dbt, not by
-- this migration -- dbt manages those objects via dbt_project.yml's
-- schema config. This migration only prepares the database, schemas,
-- warehouse, and RAW tables that already have a real loader.
--
-- Only the Shopify RAW tables are created here -- nothing in this repo
-- loads CSV data into Snowflake yet (dags/wd_ecommerce_pipeline.py's
-- load_snowflake_raw task is still an explicit placeholder), so the
-- four CSV-derived RAW tables (customers/products/orders/order_items)
-- aren't created until that loader actually exists. See
-- docs/architecture.md's "Snowflake schema ownership and evolution"
-- for how to add a migration when that happens.

create database if not exists wd_analytics;

create schema if not exists wd_analytics.raw;
create schema if not exists wd_analytics.staging;
create schema if not exists wd_analytics.analytics;
create schema if not exists wd_analytics.reporting;

-- A small, low-cost warehouse is enough for this sample-data volume.
create warehouse if not exists wd_analytics_wh
    warehouse_size = 'xsmall'
    auto_suspend = 60
    auto_resume = true
    initially_suspended = true;

-- ---------------------------------------------------------------------------
-- Shopify RAW tables -- loaded by the real Shopify ingestion pipeline
-- (ingestion/shopify_pipeline.py via ingestion/snowflake/loader.py, PUT +
-- COPY INTO only). One row per Shopify order/product per load; PAYLOAD
-- holds the raw GraphQL node, SOURCE_UPDATED_AT is Shopify's own
-- updated_at, INGESTION_RUN_ID scopes each load for idempotency checks.
-- This exact column contract (name, type, and INGESTED_AT's default) is
-- verified at runtime by
-- ingestion/snowflake/loader.py::verify_table_contract before every load
-- -- keep the two in sync if either changes.
--
-- INGESTED_AT is Snowflake's own load time: its default is required
-- because loader.py never supplies it from Python.
-- ---------------------------------------------------------------------------

create table if not exists wd_analytics.raw.shopify_orders (
    shopify_order_id   varchar,
    shop_domain        varchar,
    source_updated_at  timestamp_tz,
    payload            variant,
    ingestion_run_id   varchar,
    ingested_at        timestamp_tz default current_timestamp()
);

create table if not exists wd_analytics.raw.shopify_products (
    shopify_product_id  varchar,
    shop_domain         varchar,
    source_updated_at   timestamp_tz,
    payload             variant,
    ingestion_run_id    varchar,
    ingested_at         timestamp_tz default current_timestamp()
);
```

- [ ] **Step 3: Verify the migration file locally, with no Snowflake connection**

Run: `.venv/bin/schemachange render migrations/V1.0.0__init_wd_analytics.sql`
Expected: prints the rendered SQL (identical to the file's content — there's no Jinja templating in it) with no error. This confirms schemachange recognizes the file and its syntax, without opening a connection.

- [ ] **Step 4: Diff-check the column contract against `loader.py`**

Run: `grep -A2 'ENTITY_TARGETS' ingestion/snowflake/loader.py` and manually compare column names/types against the two `create table` blocks above. Expected: `SHOPIFY_ORDER_ID`/`SHOPIFY_PRODUCT_ID` (TEXT/varchar), `SHOP_DOMAIN` (TEXT/varchar), `SOURCE_UPDATED_AT` (TIMESTAMP_TZ), `PAYLOAD` (VARIANT), `INGESTION_RUN_ID` (TEXT/varchar), `INGESTED_AT` (TIMESTAMP_TZ, with a default) all match — this is a diff check against already-verified content (commit `84f0f49`), not a fresh review.

- [ ] **Step 5: Delete the old init script**

```bash
git rm scripts/initialise_snowflake.sql
```

- [ ] **Step 6: Commit**

```bash
git add schemachange-config.yml migrations/V1.0.0__init_wd_analytics.sql
git commit -m "Replace scripts/initialise_snowflake.sql with schemachange migration"
```

---

### Task 3: Rewrite `docs/architecture.md`'s schema-ownership section

**Files:**
- Modify: `docs/architecture.md`

**Interfaces:**
- Consumes: `migrations/V1.0.0__init_wd_analytics.sql` (Task 2) as the filename this section names; `make migrate` (Task 1) as the command it documents.
- Produces: nothing later tasks depend on programmatically — this is the canonical doc other files' shorter mentions point back to (already true before this plan, per `CLAUDE.md`'s existing link to this section).

- [ ] **Step 1: Update the Technology-responsibilities table row for Snowflake**

In the `## Technology responsibilities` table, replace:

```markdown
| **Snowflake** (`scripts/initialise_snowflake.sql`) | Future data warehouse: `RAW` (loaded as-is), `STAGING`/`ANALYTICS` (built by dbt), `REPORTING` (dbt marts for Power BI). | DDL prepared, not executed. No account configured. |
```

with:

```markdown
| **Snowflake** (`migrations/`, applied via `schemachange deploy`) | Future data warehouse: `RAW` (loaded as-is), `STAGING`/`ANALYTICS` (built by dbt), `REPORTING` (dbt marts for Power BI). | DDL prepared, not executed. No account configured. |
```

- [ ] **Step 2: Replace the entire "Snowflake schema ownership and evolution" section**

Replace everything from the `## Snowflake schema ownership and evolution` heading through the end of the `### STAGING / ANALYTICS / REPORTING: dbt owns the migration` subsection (i.e. everything up to, but not including, `## Why this structure`) with:

```markdown
## Snowflake schema ownership and evolution

Every schema in `WD_ANALYTICS` has exactly one owner. Changing a table's
shape always means changing code in that owner, never anywhere else.

| Schema | Owner | How it's created/changed |
|---|---|---|
| `RAW` | `migrations/` (applied via `schemachange deploy`) | Versioned, idempotent `CREATE TABLE IF NOT EXISTS` files, tracked in Snowflake's own `METADATA.SCHEMACHANGE.CHANGE_HISTORY` table. |
| `STAGING` / `ANALYTICS` / `REPORTING` | dbt (`dbt/wd_analytics/models/`) | Model SQL + `dbt_project.yml`'s `+materialized`/`+schema` config. |

### RAW: versioned migrations via schemachange, Python never issues any DDL

`migrations/` (applied with `schemachange deploy`, config in
`schemachange-config.yml`) is the only place RAW DDL exists. Python
(`ingestion/snowflake/loader.py`, `ingestion/snowflake_client.py`) never
issues `CREATE`, `ALTER`, `DROP`, or `TRUNCATE` -- it only verifies a
live table's contract (`verify_table_contract`, via
`INFORMATION_SCHEMA.COLUMNS`) and then `PUT`/`COPY INTO`s data. This is
a hard constraint enforced in code, not a style choice (see the
Security notes in `docs/plans/shopify_ingestion.md`).

schemachange tracks which migration files have already been applied to
a given account in `METADATA.SCHEMACHANGE.CHANGE_HISTORY` (created
automatically on first `schemachange deploy`, since
`schemachange-config.yml` sets `create_change_history_table: true`) --
a real migration-history table, not the `IF NOT EXISTS`-only
idempotency this project relied on before. `schemachange render
migrations/<file>.sql` validates a migration's syntax/templating
locally, with no Snowflake connection, before it's ever applied for
real.

The two Shopify RAW tables (`SHOPIFY_ORDERS`, `SHOPIFY_PRODUCTS`) don't
mirror a CSV; their column contract is defined once, in
`ingestion/snowflake/loader.py::ENTITY_TARGETS`/`_expected_columns`, and
`migrations/V1.0.0__init_wd_analytics.sql`'s DDL must match it exactly
(column name, Snowflake `DATA_TYPE`, and `INGESTED_AT`'s column
default) -- `verify_table_contract` checks that contract at runtime
before every load, and raises a clear `TableContractError` rather than
loading against a table it doesn't recognise.

**To evolve RAW:**

- **New table**: add a new versioned file, e.g.
  `migrations/V1.1.0__add_<table>.sql`, with a
  `CREATE TABLE IF NOT EXISTS` block. Never edit an already-applied
  migration file -- schemachange checksums each one it's applied and
  will refuse to re-run a changed file.
- **New column on an existing table**: `CREATE TABLE IF NOT EXISTS` does
  not alter an existing table. Add a new versioned file with an
  explicit `ALTER TABLE ... ADD COLUMN IF NOT EXISTS ...` statement,
  and update the matching entity's expected-column contract in
  `ingestion/snowflake/loader.py` if the new column should actually be
  populated (an extra live column the contract doesn't expect is
  silently ignored, not flagged, so adding one is safe but inert until
  both sides agree on it).
- **Renaming, dropping, or narrowing a column's type**: don't put this
  in an automatically-applied migration file. It's destructive against
  real loaded data -- run it by hand, once, reviewed, the same way the
  pipeline itself is barred from any destructive SQL.
- No CI runs `schemachange deploy` yet (this repo has no CI/CD at all)
  -- it's a manually-run command (`make migrate` / `schemachange
  deploy`), same posture as everything else Snowflake-related here.

### STAGING / ANALYTICS / REPORTING: dbt owns the migration

Nothing here is edited by hand. Change a model's SQL under
`dbt/wd_analytics/models/`, then run:

```bash
dbt build
```

`dbt build` runs each changed model and its schema tests
(`staging.yml`/`marts.yml`) in dependency order, failing fast if a
downstream test breaks -- the update and its verification in one
command, rather than a separate `dbt run` + `dbt test`. Staging models
are views (`+materialized: view`): dbt drops and recreates them every
run, so a shape change just takes effect. Marts are tables
(`+materialized: table`, no incremental strategy configured): dbt issues
a full `CREATE OR REPLACE TABLE` from the model's current SQL every run.
No manual `ALTER` is ever needed on this side of the boundary -- that's
the whole point of dbt owning it.
```

- [ ] **Step 3: Verify no stale references remain**

Run: `grep -n "initialise_snowflake" docs/architecture.md`
Expected: no output (zero matches).

- [ ] **Step 4: Commit**

```bash
git add docs/architecture.md
git commit -m "Rewrite docs/architecture.md's RAW section for schemachange"
```

---

### Task 4: Update the remaining doc/code references

**Files:**
- Modify: `README.md`
- Modify: `CLAUDE.md`
- Modify: `docs/setup.md`
- Modify: `docs/data_dictionary.md`
- Modify: `docs/plans/shopify_ingestion.md`
- Modify: `dbt/wd_analytics/models/sources.yml`
- Modify: `dags/wd_ecommerce_pipeline.py`

**Interfaces:**
- Consumes: `migrations/V1.0.0__init_wd_analytics.sql` (Task 2), `make migrate` (Task 1), `docs/architecture.md`'s rewritten section (Task 3) as the link target several of these point to.
- Produces: nothing later tasks depend on — this is the last task.

- [ ] **Step 1: `README.md` — tech-responsibility table row**

Replace:

```markdown
| Snowflake (`scripts/initialise_snowflake.sql`) | Data warehouse: RAW / STAGING / ANALYTICS / REPORTING. |
```

with:

```markdown
| Snowflake (`migrations/`, via `schemachange`) | Data warehouse: RAW / STAGING / ANALYTICS / REPORTING. |
```

- [ ] **Step 2: `README.md` — "Planned next stages" roadmap item 1**

Replace:

```markdown
1. **Snowflake**: execute `scripts/initialise_snowflake.sql` against a
   real account, then load `data/processed/*.csv` into `RAW` (separate
   from, and not required by, the Shopify ingestion above). The script
   creates every RAW table, including `SHOPIFY_ORDERS`/
   `SHOPIFY_PRODUCTS` -- the Shopify pipeline only ever loads into them,
   never creates them.
```

with:

```markdown
1. **Snowflake**: run `schemachange deploy` (`make migrate`) against a
   real account to create `WD_ANALYTICS.RAW.SHOPIFY_ORDERS`/
   `SHOPIFY_PRODUCTS` -- the Shopify pipeline only ever loads into them,
   never creates them. The four CSV-derived RAW tables aren't created
   yet; nothing loads CSV data into Snowflake until `load_snowflake_raw`
   in `dags/wd_ecommerce_pipeline.py` is implemented (see
   `docs/architecture.md`).
```

- [ ] **Step 3: `CLAUDE.md` — the "No DDL" bullet's table reference**

Replace:

```markdown
  against tables `scripts/initialise_snowflake.sql` already created.
```

with:

```markdown
  against tables `migrations/` (applied via `schemachange deploy`) already created.
```

- [ ] **Step 4: `CLAUDE.md` — the "Every Snowflake schema has exactly one owner" bullet**

Replace:

```markdown
- **Every Snowflake schema has exactly one owner**: `RAW` is
  `scripts/initialise_snowflake.sql` (hand-run DDL); `STAGING`/
  `ANALYTICS`/`REPORTING` are dbt's (`dbt build`). See
  "Snowflake schema ownership and evolution" in `docs/architecture.md`
  before adding or changing any table/column.
```

with:

```markdown
- **Every Snowflake schema has exactly one owner**: `RAW` is
  `migrations/` (versioned files, applied via `schemachange deploy` /
  `make migrate`); `STAGING`/`ANALYTICS`/`REPORTING` are dbt's
  (`dbt build`). See "Snowflake schema ownership and evolution" in
  `docs/architecture.md` before adding or changing any table/column.
```

- [ ] **Step 5: `docs/setup.md` — the "Snowflake (future integration)" section**

Replace:

```markdown
## Snowflake (future integration)

`scripts/initialise_snowflake.sql` is prepared but **not executed** by
anything in this repository. Once a real Snowflake account is available:

1. Run `scripts/initialise_snowflake.sql` (via SnowSQL, the Snowflake UI,
   or a migration tool) to create the `WD_ANALYTICS` database, its four
   schemas, a warehouse, and the empty `RAW` tables.
2. Load `data/processed/*.csv` into the `RAW` tables (e.g. `PUT` +
   `COPY INTO`, or a Snowflake stage). This load step is not implemented
   yet -- see `load_snowflake_raw` in the DAG.
3. Set the `SNOWFLAKE_*` variables from `.env.example` (copy it to `.env`,
   fill in real values, never commit it).
```

with:

```markdown
## Snowflake (future integration)

`migrations/V1.0.0__init_wd_analytics.sql` is prepared but **not
executed** by anything in this repository. Once a real Snowflake
account is available:

1. Set the `SNOWFLAKE_*` variables from `.env.example` (copy it to
   `.env`, fill in real values, never commit it) -- then export them as
   real shell env vars (schemachange reads `SNOWFLAKE_ACCOUNT`/`USER`/
   `PASSWORD`/`ROLE`/`WAREHOUSE`/`DATABASE` directly from the
   environment, not from `.env`, same as the `airflow` CLI does not).
2. Run `pip install -e ".[migrations]"`, then `make migrate` (or
   `schemachange deploy`) to create the `WD_ANALYTICS` database, its
   four schemas, a warehouse, and the `SHOPIFY_ORDERS`/
   `SHOPIFY_PRODUCTS` RAW tables. schemachange tracks what's been
   applied in `METADATA.SCHEMACHANGE.CHANGE_HISTORY`.
3. Load `data/processed/*.csv` into Snowflake: not implemented yet --
   see `load_snowflake_raw` in the DAG. (There's no RAW table for it to
   load into either, until a migration adds one.)
```

- [ ] **Step 6: `docs/data_dictionary.md` — the intro paragraph**

Replace:

```markdown
Source: `data/sample/*.csv`. These are the same columns validated by
`ingestion/config.py:REQUIRED_COLUMNS` and loaded into Snowflake `RAW` by
`scripts/initialise_snowflake.sql`.
```

with:

```markdown
Source: `data/sample/*.csv`. These are the same columns validated by
`ingestion/config.py:REQUIRED_COLUMNS`. Not loaded into Snowflake yet --
`load_snowflake_raw` in `dags/wd_ecommerce_pipeline.py` is still a
placeholder, and no RAW table exists for this CSV data until a
migration under `migrations/` adds one (see `docs/architecture.md`).
```

- [ ] **Step 7: `docs/plans/shopify_ingestion.md` — the intro paragraph**

Replace:

```markdown
already-existing `WD_ANALYTICS.RAW.SHOPIFY_ORDERS` /
`WD_ANALYTICS.RAW.SHOPIFY_PRODUCTS` tables (created by
`scripts/initialise_snowflake.sql`; this pipeline never creates, alters,
drops, or truncates them).
```

with:

```markdown
already-existing `WD_ANALYTICS.RAW.SHOPIFY_ORDERS` /
`WD_ANALYTICS.RAW.SHOPIFY_PRODUCTS` tables (created by
`migrations/V1.0.0__init_wd_analytics.sql`, applied via
`schemachange deploy`; this pipeline never creates, alters, drops, or
truncates them).
```

- [ ] **Step 8: `dbt/wd_analytics/models/sources.yml` — the header comment only**

Replace:

```yaml
# RAW-layer Snowflake tables. These do not exist yet in this sample-data
# phase -- they correspond 1:1 to scripts/initialise_snowflake.sql and to
# the four CSVs in data/sample/. Staging models reference them via
# source('wd_raw', <name>) so the lineage is explicit once the Snowflake
# load stage is implemented.
```

with:

```yaml
# RAW-layer Snowflake tables. These do not exist yet in this sample-data
# phase -- no migration under migrations/ creates them yet (only the
# Shopify RAW tables have a real loader so far; see
# docs/architecture.md). This file documents the four CSVs in
# data/sample/ as the intended future source. Staging models reference
# them via source('wd_raw', <name>) so the lineage is explicit once the
# Snowflake load stage and its migration both exist.
```

Do not change anything else in this file — the `sources:` YAML block, table/column entries, and every `models/staging/*.sql` file stay exactly as they are (see Global Constraints).

- [ ] **Step 9: `dags/wd_ecommerce_pipeline.py` — `_load_snowflake_raw`'s docstring**

Replace:

```python
    Intentionally not implemented. Skips rather than pretending data was
    loaded -- see scripts/initialise_snowflake.sql for the target schema
    and docs/setup.md for the planned integration steps.
```

with:

```python
    Intentionally not implemented. Skips rather than pretending data was
    loaded -- see docs/architecture.md for how a migration under
    migrations/ would add the target RAW table(s), and docs/setup.md
    for the planned integration steps.
```

- [ ] **Step 10: Verify the DAG still imports cleanly**

Run:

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

Expected: `errors: {}` and `dags: ['wd_ecommerce_sample_pipeline', 'wd_shopify_ingestion']` — confirms the docstring-only edit didn't break the DAG (this is the same check used throughout this repo's history for DAG changes; it needs `apache-airflow` installed — `pip install -e ".[airflow]"` if it isn't already).

- [ ] **Step 11: Verify no stale references remain anywhere in the repo**

Run: `grep -rn "initialise_snowflake" README.md CLAUDE.md docs/ dbt/ dags/ scripts/ 2>/dev/null`
Expected: no output (zero matches) — confirms every one of the 8 originally-identified files, plus `docs/architecture.md` from Task 3, has been updated, and `scripts/initialise_snowflake.sql` itself is gone (Task 2).

- [ ] **Step 12: Commit**

```bash
git add README.md CLAUDE.md docs/setup.md docs/data_dictionary.md docs/plans/shopify_ingestion.md dbt/wd_analytics/models/sources.yml dags/wd_ecommerce_pipeline.py
git commit -m "Update remaining docs/comments to reference schemachange migrations"
```
