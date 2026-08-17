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

### Airflow metadata DB (optional: Postgres)

`airflow standalone` defaults to SQLite, which forces the single-threaded
`SequentialExecutor` -- fine for importing/browsing the DAGs above, too
slow once tasks should run in parallel (e.g. `wd_shopify_ingestion`'s two
entity tasks). To point Airflow at Postgres instead:

Requires a reachable Postgres instance -- these commands assume the
shared dev instance most local projects on this box use
(`/srv/infra`'s `docker-compose.tao.yml`, `postgres`/`postgres` on
`localhost:5432`); adjust host/user/password for a different instance.
Not something this repo provisions itself -- Airflow's metadata DB is
pure dev-local plumbing, out of scope for `docker-compose.yml` here.

```bash
# One-off: create a database dedicated to this project's Airflow, so its
# tables don't collide with anything else on a shared Postgres instance.
PGPASSWORD=postgres createdb -h localhost -U postgres wd_dashboard_airflow

export AIRFLOW_HOME=$(pwd)/.airflow_home
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://postgres:postgres@localhost:5432/wd_dashboard_airflow"
export AIRFLOW__CORE__EXECUTOR=LocalExecutor

airflow db migrate      # one-off: create Airflow's schema in the new database
airflow standalone
```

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

`migrations/V1.0.0__init_wd_analytics.sql` is prepared but **not
executed** by anything in this repository. Once a real Snowflake
account is available:

1. Set the `SNOWFLAKE_*` variables from `.env.example` (copy it to
   `.env`, fill in real values, never commit it) -- then export them as
   real shell env vars (schemachange reads `SNOWFLAKE_ACCOUNT`/`USER`/
   `PASSWORD`/`ROLE`/`WAREHOUSE`/`DATABASE` directly from the
   environment, not from `.env` -- the same caveat that already applies
   to the `airflow` CLI). For the very first run on a fresh account,
   leave `SNOWFLAKE_DATABASE`/`SNOWFLAKE_WAREHOUSE` unset (or point them
   at an existing database/warehouse) -- `WD_ANALYTICS`/`WD_ANALYTICS_WH`
   don't exist yet, and the connector resolves both at connect time, so
   setting them to not-yet-created objects fails the connection before
   any DDL runs. `SNOWFLAKE_ACCOUNT`/`USER`/`PASSWORD`/`ROLE` are the
   only ones actually required to bootstrap.
2. Run `pip install -e ".[migrations]"`, then `make migrate` (or
   `schemachange deploy`) to create the `WD_ANALYTICS` database, its
   four schemas, a warehouse, and the `SHOPIFY_ORDERS`/
   `SHOPIFY_PRODUCTS` RAW tables. schemachange tracks what's been
   applied in `METADATA.SCHEMACHANGE.CHANGE_HISTORY`. Set
   `SNOWFLAKE_DATABASE`/`SNOWFLAKE_WAREHOUSE` afterward, for dbt and the
   ingestion pipeline.
3. Load `data/processed/*.csv` into Snowflake: not implemented yet --
   see `load_snowflake_raw` in the DAG. (There's no RAW table for it to
   load into either, until a migration adds one.)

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
