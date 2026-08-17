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
``updated_since`` is left unset here -- ``run_shopify_ingestion`` resolves
it from the persisted watermark in
``WD_ANALYTICS.METADATA.INGESTION_WATERMARKS`` (see
``ingestion/snowflake/watermark.py``), the last point this entity was
successfully loaded through, whether by this DAG or a manual CLI run. A
failed or skipped run doesn't lose anything: the next successful run
picks up exactly where the last one left off, since the watermark only
advances after a load actually succeeds.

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


def _run_entity(entity: str) -> None:
    """Run one Shopify entity, letting the persisted watermark resolve
    ``--updated-since`` -- see the module docstring."""
    from ingestion.shopify_pipeline import run_shopify_ingestion

    result = run_shopify_ingestion(
        entities=[entity],
        updated_since=None,
        dry_run=False,
        keep_jsonl=False,
    )
    result.print_summary()
    if not result.success:
        raise ValueError(f"Shopify {entity} ingestion failed -- see task log above for details")


def _extract_load_orders(**_context) -> None:
    _run_entity("orders")


def _extract_load_products(**_context) -> None:
    _run_entity("products")


with DAG(
    dag_id="wd_shopify_ingestion",
    description=(
        "Shopify GraphQL Admin API -> Snowflake RAW ingestion: orders and "
        "products, extracted incrementally each day via a persisted watermark."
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
