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
