# Architecture

## End-to-end flow (target state)

```text
Sample CSV / future ecommerce APIs
              |
        Python ingestion
              |
        Snowflake RAW
              |
      dbt staging and marts
              |
     Power BI semantic model
              |
       Power BI dashboards
```

## Current phase: sample CSV only

Only the first stage is implemented and runnable end-to-end today:

```text
data/sample/*.csv --> ingestion/ (Python) --> data/processed/*.csv
```

Everything from "Snowflake RAW" onward is **designed but not connected**:
the dbt models are syntactically complete and target Snowflake, the
Snowflake DDL is prepared but not executed, and the Power BI model/measures
are documented but not built in a `.pbix` file. See each stage below for
what exists versus what's a placeholder.

The dbt project itself is further scoped down to **products/orders
only** for now -- there's no `customers` or `order_items` RAW table yet
(only `orders` and `products` are planned as the next CSV-derived RAW
tables), so `dbt/models/` currently has no `stg_customers`,
`stg_order_items`, `dim_customers`, `fct_order_items`, or reporting
marts. Only `stg_orders`/`stg_products` (staging) and
`dim_date`/`dim_products` (marts) exist. Re-add the customer/order-item
staging models, the fact table, and the reporting marts together once
those two RAW tables exist -- see `dbt/models/marts/marts.yml` and
`dbt_project.yml` for the trimmed config.

## Technology responsibilities

| Technology | Responsibility | Status |
|---|---|---|
| **Python** (`ingestion/`) | Read the four sample CSVs, type-convert, validate PKs/FKs/monetary values/order-total consistency, write clean output to `data/processed/`. | Implemented, tested. |
| **Apache Airflow** (`dags/`) | Orchestrate the pipeline on a schedule: validate -> process -> load -> transform -> test. Business logic stays in `ingestion/`, not in the DAG. | DAG defined and import-safe; only the first two tasks do real work, the rest are explicit placeholders. |
| **Snowflake** (`migrations/`, applied via `schemachange deploy`) | Future data warehouse: `RAW` (loaded as-is), `STAGING`/`ANALYTICS` (built by dbt), `REPORTING` (dbt marts for Power BI). | DDL prepared, not executed. No account configured. |
| **dbt** (`dbt/`) | Transform RAW into a dimensional model: staging views, `dim_*`/`fct_*` tables, `mart_*` reporting tables. | Scoped down to products/orders only: `stg_orders`/`stg_products` staging views and `dim_date`/`dim_products` marts. No `stg_customers`/`stg_order_items` (no customers/order_items RAW table yet), so no fact table (`fct_order_items`) and no reporting marts -- see "Current phase" below. |
| **Power BI** (`powerbi/`) | Reporting layer: star-schema semantic model over the dbt marts, DAX measures, dashboards. | Documented only (`data_model.md`, `measures.md`); no `.pbix` file. Currently blocked on the fact table above -- see the status notes in both docs. |

## Snowflake schema ownership and evolution

Every schema in `WD_ANALYTICS` has exactly one owner. Changing a table's
shape always means changing code in that owner, never anywhere else.

| Schema | Owner | How it's created/changed |
|---|---|---|
| `RAW` | `migrations/` (applied via `schemachange deploy`) | Versioned, idempotent `CREATE TABLE IF NOT EXISTS` files, tracked in Snowflake's own `METADATA.SCHEMACHANGE.CHANGE_HISTORY` table. |
| `METADATA` | `migrations/` (applied via `schemachange deploy`) | Same mechanism as `RAW` -- pipeline bookkeeping (e.g. `INGESTION_WATERMARKS`), kept separate from `RAW`'s pure mirrored-source-data role. |
| `STAGING` / `ANALYTICS` / `REPORTING` | dbt (`dbt/models/`) | Model SQL + `dbt_project.yml`'s `+materialized`/`+schema` config. |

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
migrations/<file>.sql` validates a migration's Jinja templating and
that schemachange can read it, with no Snowflake connection -- it does
not parse the SQL itself; only a real `schemachange deploy` does that.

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
  migration file -- schemachange checksums each one it's applied, and
  will skip a changed file and log that its checksum has drifted,
  rather than re-running it.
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
`dbt/models/`, then run:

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

## Why this structure

Each stage is independently swappable and testable:

- `ingestion/` has no knowledge of Airflow, Snowflake, or dbt -- it is a
  plain Python package that can be unit tested and run standalone
  (`scripts/run_sample_pipeline.py`), which is also exactly what the
  Airflow DAG's Python callables invoke.
- The dbt project's `staging` layer isolates raw-table quirks (naming,
  types) from the `marts` layer, so downstream models and Power BI never
  reference `source()` directly.
- The target design has a single fact table at order-item grain,
  `fct_order_items`, with every dimension (`dim_date`, `dim_customers`,
  `dim_products`) joining to it in one direction, and every reporting
  mart derived from it -- so Power BI's DAX measures and the dbt
  reporting marts would compute revenue the same way (see the
  "completed orders only" convention in `powerbi/measures.md`). That
  fact table doesn't exist in the current products/orders-only scope
  (see "Current phase" above) -- today `dim_date` and `dim_products`
  stand alone, with nothing downstream joining to them yet.
