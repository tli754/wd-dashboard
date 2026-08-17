# Setup

## Requirements

- Python 3.10+
- (Optional) Docker, for running the pipeline in a container.
- (Optional, future stages) Snowflake account, dbt, Apache Airflow, Power BI Desktop.

## Install (local Python)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Or via the Makefile:

```bash
make install
```

## Run the sample pipeline

```bash
python scripts/run_sample_pipeline.py
```

This reads `data/sample/*.csv`, validates and cross-references the four
tables, writes the clean results to `data/processed/`, and prints a
validation summary. It exits with status `1` if any row was rejected.

## Run tests

```bash
pytest
```

## Lint / format

```bash
ruff check .
black .
```

## Run via Docker

```bash
docker compose run --rm pipeline
```

Builds the image from `Dockerfile` and runs
`python scripts/run_sample_pipeline.py` inside it, writing
`data/processed/` back to the host via the mounted volume.

## Airflow (future integration)

Both DAGs are importable without any credentials -- Airflow just needs
to be installed:

```bash
pip install -e ".[airflow]"
```

Point `AIRFLOW_HOME` at a local directory and use the standard Airflow
commands (`airflow standalone`, or `airflow dags list-import-errors`) to
run/validate them.

- `dags/wd_ecommerce_pipeline.py` (`wd_ecommerce_sample_pipeline`): only
  `validate_sample_files` and `process_sample_files` do real work;
  `load_snowflake_raw`, `run_dbt_models`, and `run_dbt_tests` are
  placeholders that skip with an explanatory message until Snowflake and
  dbt are wired up.
- `dags/wd_shopify_ingestion.py` (`wd_shopify_ingestion`): schedules the
  real Shopify ingestion pipeline daily (`extract_load_orders`,
  `extract_load_products`) -- these do real work, but need
  `SHOPIFY_*`/`SNOWFLAKE_*` credentials in the environment to actually
  run (see [Shopify ingestion](#shopify-ingestion) below); they still
  import without them.

## Shopify ingestion

The first real ingestion pipeline (as opposed to the sample-CSV path
above): extracts orders/products from the Shopify GraphQL Admin API and
loads them into the already-existing `WD_ANALYTICS.RAW.SHOPIFY_ORDERS` /
`SHOPIFY_PRODUCTS` tables. See
[`docs/shopify_ingestion.md`](plans/shopify_ingestion.md) for the full
architecture, required Shopify custom-app scopes, environment variables,
and security notes. Quick reference:

```bash
pip install -e ".[snowflake]"   # needed once you drop --dry-run

# Safe first command -- extracts, validates, writes JSONL, skips Snowflake:
python scripts/run_shopify_ingestion.py \
    --entities orders products \
    --updated-since 2026-08-01T00:00:00Z \
    --dry-run --keep-jsonl

# Real load, once the dry run looks right:
python scripts/run_shopify_ingestion.py \
    --entities orders products \
    --updated-since 2026-08-01T00:00:00Z
```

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

## dbt (future integration)

Once `RAW` is populated:

```bash
pip install -e ".[dbt]"
cd dbt/wd_analytics
cp profiles.yml.example ~/.dbt/profiles.yml   # then fill in real values
dbt run
dbt test
```

`dbt run` builds `staging` views, then `dim_*`/`fct_*` tables in
`analytics`, then the `mart_*` tables in `reporting`. `dbt test` runs the
schema tests defined in `models/staging/staging.yml` and
`models/marts/marts.yml` (uniqueness, not-null, relationships, accepted
values).

## Power BI (future integration)

No `.pbix` file exists yet. See `powerbi/data_model.md` for the intended
star schema and `powerbi/measures.md` for starter DAX measures, both
written against the dbt `analytics`/`reporting` tables described above.
