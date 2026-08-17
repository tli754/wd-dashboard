# CLAUDE.md

Guidance for Claude Code working in this repo. For setup, tech stack, and
current-phase status, see `README.md`, `docs/setup.md`, and
`docs/architecture.md` -- this file only covers what those don't:
conventions that live in *how the code is written*, not what it does.

## Commands

```bash
make install   # venv + editable install with [dev] extras
make test      # pytest
make lint      # ruff check .
make format    # black .
make migrate   # schemachange deploy
```

Optional extras (`pip install -e ".[airflow]"` / `".[snowflake]"` /
`".[dbt]"` / `".[migrations]"`) are only needed for the
future-integration stages -- see `docs/setup.md`.

## Conventions

- **DAG modules import pipeline code inside task callables, not at
  module top.** Both `dags/wd_ecommerce_pipeline.py` and
  `dags/wd_shopify_ingestion.py` must import with zero Shopify/Snowflake
  credentials present (checked via `airflow dags list-import-errors` /
  `DagBag`), so `from ingestion... import ...` goes inside each
  `_task_callable`, never at the top of the file.
- **This repo's `.env` is not read by Airflow.** `ingestion/env.py`'s
  dotenv loader is only consumed by this repo's own Python clients
  (`ingestion/shopify_client.py`, `ingestion/snowflake_client.py`, etc).
  The `airflow` CLI never sees `.env` -- Airflow config is real shell
  env vars (`AIRFLOW_HOME`, `AIRFLOW__...`), documented directly in
  `docs/setup.md`, not added to `.env.example`.
- **No DDL, anywhere in the Snowflake loading path.** No `CREATE`,
  `ALTER`, `DROP`, `TRUNCATE`, or `FORCE=TRUE` in
  `ingestion/snowflake/loader.py` or `ingestion/shopify_pipeline.py` --
  this pipeline only ever `PUT`s, `COPY INTO`s, and reads row counts
  against tables `migrations/` (applied via `schemachange deploy`) already created.
  Treat this as a hard constraint, not a style choice, when touching
  that path.
- **Every Snowflake schema has exactly one owner**: `RAW` is
  `migrations/` (versioned files, applied via `schemachange deploy` /
  `make migrate`); `STAGING`/`ANALYTICS`/`REPORTING` are dbt's
  (`dbt build`). See "Snowflake schema ownership and evolution" in
  `docs/architecture.md` before adding or changing any table/column.
- **Only run tests that cover the change.** Don't run the full suite
  reflexively after every edit. Docs/config-only changes (e.g. a
  `pyproject.toml` dependency line, a `.md` file) aren't verified by
  `pytest` -- verify those by actually executing the command/flow they
  describe instead.
