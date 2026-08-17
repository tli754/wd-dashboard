"""Airflow DAG: wd_ecommerce_sample_pipeline.

Orchestrates the WD Dashboard sample-data pipeline:

    validate_sample_files
            v
    process_sample_files
            v
    load_snowflake_raw        (future integration placeholder)
            v
    run_dbt_models             (future integration placeholder)
            v
    run_dbt_tests               (future integration placeholder)

Phase note
----------
Only the first two tasks do real work today: they run the same
``ingestion`` package used by ``scripts/run_sample_pipeline.py`` against
the local CSV files in ``data/sample/``. The Snowflake and dbt tasks are
placeholders -- they raise ``AirflowSkipException`` so the DAG makes its
intended shape visible in the Airflow UI without ever claiming to load
data that was not actually loaded. Wiring them up to a real Snowflake
account and a real dbt project is future work (see docs/setup.md).

This module must import cleanly with no Snowflake/dbt/Airflow credentials
present -- it is validated in CI/tests via `airflow dags list-import-errors`
or a plain Python import, neither of which touches any external system.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "wd-dashboard",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _validate_sample_files() -> None:
    """Run the ingestion pipeline's read + validation stage.

    Business logic lives in ``ingestion.pipeline.run_pipeline``; this
    callable just invokes it and turns a failed validation into a task
    failure, so the DAG stays a thin orchestration layer.
    """
    from ingestion.pipeline import run_pipeline

    result = run_pipeline(write_output=False)
    result.print_summary()
    if not result.success:
        raise ValueError(f"Sample data validation failed with {len(result.issues)} issue(s)")


def _process_sample_files() -> None:
    """Run validation again and write the clean extracts to data/processed/."""
    from ingestion.pipeline import run_pipeline

    result = run_pipeline(write_output=True)
    result.print_summary()
    if not result.success:
        raise ValueError(f"Sample data processing failed with {len(result.issues)} issue(s)")


def _load_snowflake_raw() -> None:
    """Placeholder: future Snowflake RAW-layer load.

    Intentionally not implemented. Skips rather than pretending data was
    loaded -- see docs/architecture.md for how a migration under
    migrations/ would add the target RAW table(s), and docs/setup.md
    for the planned integration steps.
    """
    raise AirflowSkipException(
        "load_snowflake_raw is a future integration placeholder; "
        "no Snowflake connection is configured in the sample-data phase."
    )


def _run_dbt_models() -> None:
    """Placeholder: future `dbt run` invocation against Snowflake."""
    raise AirflowSkipException(
        "run_dbt_models is a future integration placeholder; "
        "see dbt/wd_analytics for the starter models this will run."
    )


def _run_dbt_tests() -> None:
    """Placeholder: future `dbt test` invocation against Snowflake."""
    raise AirflowSkipException(
        "run_dbt_tests is a future integration placeholder; "
        "see dbt/wd_analytics/models/**/*.yml for the starter schema tests."
    )


with DAG(
    dag_id="wd_ecommerce_sample_pipeline",
    description=(
        "WD Dashboard sample-data pipeline: validate/process local CSV "
        "extracts today; Snowflake load and dbt run/test are placeholders "
        "for a future phase."
    ),
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["wd-dashboard", "sample-data"],
) as dag:
    validate_sample_files = PythonOperator(
        task_id="validate_sample_files",
        python_callable=_validate_sample_files,
    )

    process_sample_files = PythonOperator(
        task_id="process_sample_files",
        python_callable=_process_sample_files,
    )

    load_snowflake_raw = PythonOperator(
        task_id="load_snowflake_raw",
        python_callable=_load_snowflake_raw,
    )

    run_dbt_models = PythonOperator(
        task_id="run_dbt_models",
        python_callable=_run_dbt_models,
    )

    run_dbt_tests = PythonOperator(
        task_id="run_dbt_tests",
        python_callable=_run_dbt_tests,
    )

    (
        validate_sample_files
        >> process_sample_files
        >> load_snowflake_raw
        >> run_dbt_models
        >> run_dbt_tests
    )
