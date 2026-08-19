# WD Dashboard

An end-to-end data engineering + Power BI portfolio project, modelled on a
fictional New Zealand outdoor/lifestyle ecommerce retailer. It follows a
realistic modern stack -- Python ingestion, Airflow orchestration,
Snowflake warehousing, dbt transformation, Power BI reporting -- built up
one working phase at a time.

## Business purpose

Simulate the analytics needs of a small NZ ecommerce business selling
outdoor apparel, footwear, camping gear, accessories, and homeware: track
revenue, order volume, customer retention, and product performance well
enough to answer questions like "which categories drive gross margin?"
and "what share of customers are returning buyers?".

## Architecture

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

| Technology | Responsibility |
|---|---|
| Python (`ingestion/`) | Read, type-convert, and validate the raw extracts. |
| Apache Airflow (`dags/`) | Schedule and orchestrate the pipeline stages. |
| Snowflake (`migrations/`, via `schemachange`) | Data warehouse: RAW / STAGING / ANALYTICS / REPORTING. |
| dbt (`dbt/`) | Transform RAW into staging views, then a dimensional model and reporting marts. |
| Power BI (`powerbi/`) | Star-schema semantic model and dashboards over the dbt marts. |

See [`docs/architecture.md`](docs/architecture.md) for the full breakdown
of what each technology does and how the stages fit together.

## Current phase: sample data only

This repository is currently in its **sample-CSV phase**. Everything
downstream of Python ingestion (Snowflake, dbt, Power BI) is designed and
committed, but not connected to anything real:

- No Shopify, Snowflake, Airflow, or Power BI credentials are required to
  work with this repo.
- `data/sample/*.csv` contains fictional NZ ecommerce data (20 customers,
  15 products, 40 orders, 60 order items) -- see
  [`docs/data_dictionary.md`](docs/data_dictionary.md).
- The Snowflake DDL has been applied (`make migrate`) against a real
  account -- `WD_ANALYTICS`'s four schemas, its warehouse, and the
  Shopify RAW tables all exist. The dbt models are syntactically
  complete and ready to run against that account, but haven't been
  executed yet.
- The Power BI star schema and DAX measures are documented in
  [`powerbi/`](powerbi/), not built in a `.pbix` file.
- The sample-data DAG is importable and its first two tasks run for
  real; the Snowflake/dbt tasks are explicit placeholders (see
  [`dags/wd_ecommerce_pipeline.py`](dags/wd_ecommerce_pipeline.py)).
  A second DAG, [`dags/wd_shopify_ingestion.py`](dags/wd_shopify_ingestion.py),
  schedules the real Shopify ingestion pipeline daily -- it needs real
  Shopify/Snowflake credentials to actually run, but imports cleanly
  without them.

## Install dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## Run the local sample pipeline

```bash
python scripts/run_sample_pipeline.py
```

Reads `data/sample/*.csv`, validates and cross-references all four
tables, writes clean output to `data/processed/`, prints a validation
summary, and exits non-zero if anything failed validation.

## Run tests

```bash
pytest
```

Full setup, linting, Docker, and future-stage instructions (Snowflake,
dbt, Airflow, Power BI) are in [`docs/setup.md`](docs/setup.md).

## Shopify -> Snowflake RAW ingestion

The first real (non-sample) ingestion pipeline: extracts orders and
products from the Shopify GraphQL Admin API and loads them into the
existing `WD_ANALYTICS.RAW.SHOPIFY_ORDERS` / `SHOPIFY_PRODUCTS` tables.
Safe first command (extracts, validates, writes JSONL, never touches
Snowflake):

```bash
python scripts/run_shopify_ingestion.py \
    --entities orders products \
    --updated-since 2026-08-01T00:00:00Z \
    --dry-run --keep-jsonl
```

See [`docs/shopify_ingestion.md`](docs/plans/shopify_ingestion.md) for the
full architecture, required Shopify custom-app scopes, environment
variables, idempotency model, security notes, and current limitations.

## Planned next stages

1. **Snowflake**: done -- `schemachange deploy` (`make migrate`) has been
   run against a real account, creating `WD_ANALYTICS.RAW.SHOPIFY_ORDERS`/
   `SHOPIFY_PRODUCTS` -- the Shopify pipeline only ever loads into them,
   never creates them. The four CSV-derived RAW tables still aren't
   created; nothing loads CSV data into Snowflake until
   `load_snowflake_raw` in `dags/wd_ecommerce_pipeline.py` is implemented
   (see `docs/architecture.md`).
2. **Shopify ingestion**: `scripts/run_shopify_ingestion.py` and
   [`dags/wd_shopify_ingestion.py`](dags/wd_shopify_ingestion.py) already
   persist a per-entity watermark
   (`WD_ANALYTICS.METADATA.INGESTION_WATERMARKS`, see
   [`docs/shopify_ingestion.md`](docs/plans/shopify_ingestion.md#incremental-watermark))
   -- `--updated-since` is computed automatically from the last
   successful load, shared by both the CLI and the daily Airflow DAG.
   A `--dry-run` against the real Shopify store has succeeded; the real
   (non-dry-run) load into `RAW` hasn't been run yet.
3. **dbt**: point the `dbt/` project at that Snowflake account and run
   `dbt run` / `dbt test` to build the staging views, dimensional model,
   and reporting marts over both the CSV-derived RAW tables and the
   Shopify RAW tables.
4. **Power BI**: build the semantic model and DAX measures documented in
   [`powerbi/data_model.md`](powerbi/data_model.md) and
   [`powerbi/measures.md`](powerbi/measures.md) against the dbt output,
   then build dashboards.
