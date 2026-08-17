"""Airflow DAG: wd_shopify_ingestion.

Schedules the real Shopify GraphQL -> Snowflake RAW ingestion pipeline
(``ingestion/shopify_pipeline.py``, already exercised standalone via
``scripts/run_shopify_ingestion.py``) as two independent daily tasks:

    extract_load_orders
    extract_load_products

A separate DAG from ``wd_ecommerce_sample_pipeline`` -- that one is scoped
to the local sample-CSV pipeline and has nothing to do with Shopify;
mirrors ``ingestion/shopify_pipeline.py`` already being its own module
rather than overloading ``ingestion/pipeline.py``.

Orders and products have no dependency edge between them: the underlying
pipeline's own contract is "a failure in one entity never stops the
other" (see ``ingestion/shopify_pipeline.py``), and giving each its own
Airflow task lets retries/alerts/history track the two independently.

Incremental window
-------------------
There is no persisted watermark yet (see docs/plans/shopify_ingestion.md
"Next step"). Instead, each scheduled run passes its own
``data_interval_start`` as ``--updated-since`` -- Airflow's own logical
window start, which comes free from the ``@daily`` schedule and needs no
new state to build or store.

This module must import cleanly with no Shopify/Snowflake credentials
present -- like ``wd_ecommerce_pipeline.py``, it's validated in CI/tests
via `airflow dags list-import-errors` or a plain Python import, neither
of which touches any external system. That's why
``ingestion.shopify_pipeline`` is imported inside each task callable,
not at module import time.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "wd-dashboard",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _run_entity(entity: str, data_interval_start: datetime) -> None:
    """Run one Shopify entity for this scheduled window.

    Shared by both task callables below; ``data_interval_start`` is
    injected by Airflow (a tz-aware ``pendulum.DateTime``) and used
    directly as ``--updated-since`` -- see the module docstring.
    """
    from ingestion.shopify_pipeline import run_shopify_ingestion

    updated_since = data_interval_start.isoformat()
    result = run_shopify_ingestion(
        entities=[entity],
        updated_since=updated_since,
        dry_run=False,
        keep_jsonl=False,
    )
    if not result.success:
        errors = "; ".join(f"{r.entity}: {r.error}" for r in result.results if not r.ok)
        raise ValueError(f"Shopify {entity} ingestion failed: {errors}")


def _extract_load_orders(data_interval_start: datetime, **_context) -> None:
    _run_entity("orders", data_interval_start)


def _extract_load_products(data_interval_start: datetime, **_context) -> None:
    _run_entity("products", data_interval_start)


with DAG(
    dag_id="wd_shopify_ingestion",
    description=(
        "Shopify GraphQL Admin API -> Snowflake RAW ingestion: orders and "
        "products, extracted incrementally each day via data_interval_start."
    ),
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["wd-dashboard", "shopify"],
) as dag:
    extract_load_orders = PythonOperator(
        task_id="extract_load_orders",
        python_callable=_extract_load_orders,
    )

    extract_load_products = PythonOperator(
        task_id="extract_load_products",
        python_callable=_extract_load_products,
    )
