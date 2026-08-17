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

## Technology responsibilities

| Technology | Responsibility | Status |
|---|---|---|
| **Python** (`ingestion/`) | Read the four sample CSVs, type-convert, validate PKs/FKs/monetary values/order-total consistency, write clean output to `data/processed/`. | Implemented, tested. |
| **Apache Airflow** (`dags/`) | Orchestrate the pipeline on a schedule: validate -> process -> load -> transform -> test. Business logic stays in `ingestion/`, not in the DAG. | DAG defined and import-safe; only the first two tasks do real work, the rest are explicit placeholders. |
| **Snowflake** (`scripts/initialise_snowflake.sql`) | Future data warehouse: `RAW` (loaded as-is), `STAGING`/`ANALYTICS` (built by dbt), `REPORTING` (dbt marts for Power BI). | DDL prepared, not executed. No account configured. |
| **dbt** (`dbt/wd_analytics/`) | Transform RAW into a dimensional model: staging views, `dim_*`/`fct_*` tables, `mart_*` reporting tables. | Models written and self-consistent; not yet run (nothing to run against). |
| **Power BI** (`powerbi/`) | Reporting layer: star-schema semantic model over the dbt marts, DAX measures, dashboards. | Documented only (`data_model.md`, `measures.md`); no `.pbix` file. |

## Snowflake schema ownership and evolution

Every schema in `WD_ANALYTICS` has exactly one owner. Changing a table's
shape always means changing code in that owner, never anywhere else.

| Schema | Owner | How it's created/changed |
|---|---|---|
| `RAW` | `scripts/initialise_snowflake.sql` (manual, hand-run) | Idempotent `CREATE TABLE IF NOT EXISTS` blocks in that one file. |
| `STAGING` / `ANALYTICS` / `REPORTING` | dbt (`dbt/wd_analytics/models/`) | Model SQL + `dbt_project.yml`'s `+materialized`/`+schema` config. |

### RAW: hand-maintained DDL, Python never issues any

`scripts/initialise_snowflake.sql` is the only place RAW DDL exists.
Python (`ingestion/snowflake/loader.py`, `ingestion/snowflake_client.py`)
never issues `CREATE`, `ALTER`, `DROP`, or `TRUNCATE` -- it only verifies
a live table's contract (`verify_table_contract`, via
`INFORMATION_SCHEMA.COLUMNS`) and then `PUT`/`COPY INTO`s data. This is a
hard constraint enforced in code, not a style choice (see the Security
notes in `docs/plans/shopify_ingestion.md`).

The two Shopify RAW tables (`SHOPIFY_ORDERS`, `SHOPIFY_PRODUCTS`) don't
mirror a CSV; their column contract is defined once, in
`ingestion/snowflake/loader.py::ENTITY_TARGETS`/`_expected_columns`, and
`scripts/initialise_snowflake.sql`'s DDL must match it exactly (column
name, Snowflake `DATA_TYPE`, and `INGESTED_AT`'s column default) --
`verify_table_contract` checks that contract at runtime before every
load, and raises a clear `TableContractError` rather than loading
against a table it doesn't recognise.

**To evolve RAW:**

- **New table**: add a `CREATE TABLE IF NOT EXISTS` block to
  `scripts/initialise_snowflake.sql`. Safe to re-run the whole file --
  every existing statement is already idempotent.
- **New column on an existing table**: `CREATE TABLE IF NOT EXISTS` does
  not alter an existing table. Add an explicit
  `ALTER TABLE ... ADD COLUMN IF NOT EXISTS ...` statement to the same
  file, and update the matching entity's expected-column contract in
  `ingestion/snowflake/loader.py` if the new column should actually be
  populated (an extra live column the contract doesn't expect is
  silently ignored, not flagged, so adding one is safe but inert until
  both sides agree on it).
- **Renaming, dropping, or narrowing a column's type**: don't script this
  as idempotent DDL. It's destructive against real loaded data -- run it
  by hand, once, reviewed, outside the automated init script, the same
  way the pipeline itself is barred from any destructive SQL.
- There's no migration-history tool here (no Flyway/schemachange/
  dbt-migrate) -- `scripts/initialise_snowflake.sql` is simultaneously
  "init" and "every RAW DDL change ever made," kept safe only by
  `IF NOT EXISTS` idempotency. That's adequate at this table count; it
  doesn't track *when* a statement was actually applied to a given
  account, and it can't express anything non-additive.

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

## Why this structure

Each stage is independently swappable and testable:

- `ingestion/` has no knowledge of Airflow, Snowflake, or dbt -- it is a
  plain Python package that can be unit tested and run standalone
  (`scripts/run_sample_pipeline.py`), which is also exactly what the
  Airflow DAG's Python callables invoke.
- The dbt project's `staging` layer isolates raw-table quirks (naming,
  types) from the `marts` layer, so downstream models and Power BI never
  reference `source()` directly.
- `fct_order_items` is the single fact table at order-item grain; every
  dimension (`dim_date`, `dim_customers`, `dim_products`) joins to it in
  one direction, and every reporting mart is derived from it -- so
  Power BI's DAX measures and the dbt reporting marts compute revenue the
  same way (see the "completed orders only" convention noted in both
  `powerbi/measures.md` and the mart SQL).
