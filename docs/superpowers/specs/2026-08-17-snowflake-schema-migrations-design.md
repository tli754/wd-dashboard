# Snowflake schema migration tooling (schemachange)

## Context

`docs/architecture.md`'s "Snowflake schema ownership and evolution"
section (added 2026-08-17, commit `5d679c7`) documented the current RAW
convention: `scripts/initialise_snowflake.sql` is the one hand-run,
idempotent (`CREATE TABLE IF NOT EXISTS`) SQL file that owns all RAW
DDL; Python never issues any. That section explicitly named this
approach's ceiling: no migration-history tool, nothing tracks *when* a
statement was applied to a real account, and non-additive changes
(rename/drop/type-narrow) can't be expressed safely as idempotent DDL.

This project is a portfolio project with real (if early) production
Shopify -> Snowflake data flowing through it, and the person building it
wants the schema-change process to look like real production practice
now, before schema churn actually forces the issue -- both to
demonstrate that practice and to avoid retrofitting it later under
pressure. This spec adopts `schemachange` (Snowflake Labs' own
migration tool) to replace the hand-run script with versioned,
tracked migrations.

**Not a response to a bug.** Unlike the two preceding fixes on this
branch (missing Shopify RAW DDL; duplicated result-formatting logic),
nothing here is currently broken. This is deliberately getting ahead of
a need.

## Goals

- Every RAW schema change (new table, new column, and -- eventually --
  destructive changes) goes through a versioned migration file from now
  on, with Snowflake itself tracking which files have been applied.
- Keep the existing "Python never issues DDL; one file/mechanism owns
  RAW" convention intact -- schemachange *becomes* that one mechanism,
  not a second one alongside the old script.
- Match this repo's existing all-Python, all-env-var-credentials
  conventions (`SNOWFLAKE_*` vars already in `.env.example`, same names
  `ingestion/snowflake_client.py` already reads).
- Verifiable without a live Snowflake account, same posture as
  everything else Snowflake-related in this repo today.

## Non-goals (explicitly out of scope for this change)

- **No CI wiring.** This repo has no CI/CD at all (`.github/workflows`
  doesn't exist). Running `schemachange deploy` stays a manual command,
  same as `scripts/initialise_snowflake.sql` was.
- **No execution against a real Snowflake account.** None is configured
  in this environment; nothing here changes that. Verified via
  `schemachange render` (local template/syntax check, no connection)
  instead.
- **No ALTER TABLE statements.** Nothing about the *shape* of the
  existing tables is changing in this migration -- it's a lift-and-shift
  of already-reviewed DDL into the new tool, plus the table-scope trim
  agreed below. `docs/architecture.md`'s existing guidance on how to
  write an `ADD COLUMN` migration later still applies unchanged.
- **No CSV-derived RAW tables** (`customers`, `products`, `orders`,
  `order_items`). Nothing in this repo loads CSV data into Snowflake
  yet -- `load_snowflake_raw` in `dags/wd_ecommerce_pipeline.py` is
  still an explicit placeholder (`AirflowSkipException`). Only the
  Shopify tables have a real loader
  (`ingestion/snowflake/loader.py::ENTITY_TARGETS`). Creating tables
  nothing writes to yet would be speculative DDL -- add them in a later
  migration when the CSV loader is actually built.
- **No changes to `dbt/wd_analytics/models/sources.yml` or the staging
  models** (`stg_customers.sql` etc.). They already reference
  `wd_raw.customers/products/orders/order_items` as a documented,
  not-yet-built future (`docs/architecture.md`: dbt models "written and
  self-consistent; not yet run"). Dropping those 4 tables from the
  migration doesn't change that status -- it was already true before
  this change, and dbt still isn't run against a real account either
  way.
- **No migration tool for `STAGING`/`ANALYTICS`/`REPORTING`.** Those
  stay dbt-owned, changed via `dbt build`, per the existing
  `docs/architecture.md` section -- schemachange only ever touches
  `RAW`.

## Approach chosen, and alternatives considered

**Chosen: replace `scripts/initialise_snowflake.sql` with
`schemachange` + a versioned `migrations/` folder.**

Two alternatives were considered and rejected:

1. **Add schemachange alongside the existing script, keep the script as
   a frozen historical record.** Rejected: schemachange has no way of
   knowing the old script's tables were "already applied" unless a
   migration file tells it so -- so on first real `schemachange deploy`
   against a fresh account, it would apply the equivalent of that DDL
   again anyway as its own V1. Keeping the old file afterward would be
   dead weight describing a mechanism no longer in use, and would
   violate the "exactly one owner" rule this project already committed
   to in `docs/architecture.md`.
2. **Flyway or Liquibase instead of schemachange.** Both are
   JVM-based and would be the only Java dependency in an otherwise
   all-Python repo (`pyproject.toml` extras: `airflow`, `dbt`,
   `snowflake`, `dev`, all Python packages). schemachange is
   Snowflake Labs' own tool, is a plain Python CLI, and its
   `SNOWFLAKE_ACCOUNT`/`USER`/`PASSWORD`/`ROLE`/`WAREHOUSE`/`DATABASE`
   env vars already match this repo's existing `.env.example` names
   exactly -- confirmed by reading schemachange 4.3.3's own source
   (`schemachange/config/utils.py::get_snowflake_password` reads
   `os.getenv("SNOWFLAKE_PASSWORD")` directly; the CLI's `--help` output
   confirms the same for account/user/role/warehouse/database).

## Design

### Directory layout

```
schemachange-config.yml          # repo root, alongside pyproject.toml/Makefile
migrations/
    V1.0.0__init_wd_analytics.sql
```

### `schemachange-config.yml`

No credentials or account identifiers in this file -- it's committed to
git. Connection details come entirely from `SNOWFLAKE_*` environment
variables, the same convention `ingestion/snowflake_client.py` already
uses (schemachange reads them natively; this file is not read by
`ingestion/env.py`'s dotenv loader any more than the `airflow` CLI is --
same caveat already documented for Airflow in `CLAUDE.md`).

```yaml
config_version: 2
root_folder: 'migrations'
change_history_table: 'METADATA.SCHEMACHANGE.CHANGE_HISTORY'
create_change_history_table: true
```

`create_change_history_table: true` lets the first real
`schemachange deploy` create its own tracking table rather than
requiring a separate manual bootstrap step -- appropriate for a
single-developer project with no pre-provisioned migration-history
schema.

### `migrations/V1.0.0__init_wd_analytics.sql`

Content is `scripts/initialise_snowflake.sql`'s existing, already-
reviewed DDL (database, 4 schemas, warehouse, the two Shopify RAW
tables), renamed into schemachange's versioned filename format, with
the 4 CSV-derived RAW tables (`customers`, `products`, `orders`,
`order_items`) dropped per the Non-goals section above. Column-for-
column identical to what `ingestion/snowflake/loader.py::ENTITY_TARGETS`
/`_expected_columns` already verifies at runtime for the Shopify
tables -- unchanged from the version fixed in commit `84f0f49`.

The header comment is rewritten to describe itself as "the first
migration" (applied via `schemachange deploy`) rather than "a script
you run by hand" -- same underlying fact (nothing executes this
automatically; a human runs the command), different framing since the
command is now `schemachange deploy`, not `snowsql -f ...` /
copy-paste.

`scripts/initialise_snowflake.sql` is deleted -- `migrations/` is the
sole RAW-DDL owner going forward, per the "exactly one owner" rule.

### `pyproject.toml`

New optional-dependency group, kept separate from the existing
`snowflake` extra (that one is the Python *client library*
`ingestion/snowflake_client.py`/`ingestion/snowflake/loader.py` import
at runtime; this is a CLI tool a developer runs by hand -- different
concern, useful to install independently of each other):

```toml
migrations = [
    "schemachange>=4.0",
]
```

### `Makefile`

New target, matching the existing `test`/`lint`/`format` style:

```makefile
migrate:
	schemachange deploy
```

### Doc ripple

8 files currently name `scripts/initialise_snowflake.sql`
(`grep -rl` confirmed). Each gets updated to reference
`migrations/V1.0.0__init_wd_analytics.sql` and the `schemachange deploy`
command instead:

| File | Change |
|---|---|
| `README.md` | Tech-responsibility table row for Snowflake; "Planned next stages" roadmap item 1. |
| `CLAUDE.md` | The "Every Snowflake schema has exactly one owner" bullet + its link target section in `docs/architecture.md`. |
| `docs/setup.md` | Snowflake quick-reference section. |
| `docs/data_dictionary.md` | Wherever it points to the init script as the column-definition source. |
| `docs/plans/shopify_ingestion.md` | The "created by scripts/initialise_snowflake.sql" line (Security/limitations section). |
| `dbt/wd_analytics/models/sources.yml` | Comment referencing the init script as where RAW tables are defined. |
| `dags/wd_ecommerce_pipeline.py` | `_load_snowflake_raw`'s docstring, which currently points to `scripts/initialise_snowflake.sql`. |
| `docs/architecture.md` | The "RAW: hand-maintained DDL" subsection (added commit `5d679c7`) is rewritten: replace "no migration-history tool here" with a description of schemachange, versioned files, and `CHANGE_HISTORY`. The evolution bullets (new table / new column / destructive change) are updated to describe writing a new versioned file instead of appending to the one script; the underlying rules (idempotent DDL only, `ALTER ... ADD COLUMN IF NOT EXISTS` for additive changes, hand-run-and-reviewed for destructive ones, keep `loader.py`'s contract in sync) don't change, only the mechanism they're expressed through. |

### Verification plan

No real Snowflake account exists in this environment, so:

1. Install `schemachange` and confirm the CLI runs (`schemachange
   --version` / `--help`).
2. Run `schemachange render migrations/V1.0.0__init_wd_analytics.sql`
   -- validates Jinja templating and that the file parses as a script
   schemachange recognizes, without opening a connection.
3. Manually re-verify the migrated DDL still matches
   `ingestion/snowflake/loader.py`'s expected column contract
   column-for-column (same check already done when this DDL was first
   written in commit `84f0f49`) -- nothing here changes the DDL's
   content, only its filename/location, so this is a diff check, not a
   fresh review.
4. `pytest`/`ruff`/`black` are **not** expected to run for this change
   -- no `.py` source file's logic changes (only a docstring in
   `dags/wd_ecommerce_pipeline.py`), consistent with the test-run-
   scoping rule in `CLAUDE.md`.

## Risks / open questions

- **`schemachange`'s dependency footprint** (`snowflake-connector-python`,
  `cryptography`, `boto3`, ~15 transitive packages) is nontrivial for a
  portfolio project. Judged acceptable since it's an opt-in extra
  (`pip install -e ".[migrations]"`), not a base dependency -- same
  pattern already used for `airflow`/`dbt`/`snowflake`.
- **Naming**: `V1.0.0__init_wd_analytics.sql` assumes semantic-ish
  versioning for future migrations (`V1.1.0__...`, `V2.0.0__...`).
  schemachange doesn't require any particular scheme beyond its default
  validation regex; this can be revisited in `docs/architecture.md`
  once a second migration is actually written, rather than over-
  specified now.
