"""Tests for ingestion.snowflake.loader.

The Snowflake connection/cursor is entirely faked -- no real connector,
no real credentials, matching the rest of this project's connectivity
tests (see tests/test_snowflake_client.py).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from ingestion.snowflake.loader import (
    ENTITY_TARGETS,
    LoadRowCountMismatchError,
    SnowflakeLoadError,
    TableContractError,
    load_jsonl_to_snowflake,
    verify_table_contract,
)

VALID_ORDER_COLUMNS = [
    ("SHOP_DOMAIN", "TEXT", None),
    ("SHOPIFY_ORDER_ID", "TEXT", None),
    ("SOURCE_UPDATED_AT", "TIMESTAMP_TZ", None),
    ("PAYLOAD", "VARIANT", None),
    ("INGESTION_RUN_ID", "TEXT", None),
    ("INGESTED_AT", "TIMESTAMP_TZ", "CURRENT_TIMESTAMP()"),
]

VALID_PRODUCT_COLUMNS = [
    ("SHOP_DOMAIN", "TEXT", None),
    ("SHOPIFY_PRODUCT_ID", "TEXT", None),
    ("SOURCE_UPDATED_AT", "TIMESTAMP_TZ", None),
    ("PAYLOAD", "VARIANT", None),
    ("INGESTION_RUN_ID", "TEXT", None),
    ("INGESTED_AT", "TIMESTAMP_TZ", "CURRENT_TIMESTAMP()"),
]

PUT_SUCCESS_ROW = (
    "shopify_orders.jsonl",
    "shopify_orders.jsonl.gz",
    100,
    80,
    "NONE",
    "GZIP",
    "UPLOADED",
    None,
)
COPY_SUCCESS_ROW = ("shopify_orders.jsonl.gz", "LOADED", 2, 2, 0, 0, None, None, None, None)


class _FakeCursor:
    def __init__(self, columns: list[tuple], count_result: int) -> None:
        self._columns = columns
        self._count_result = count_result
        self._last_result: list[tuple] = []
        self._last_one: tuple | None = None
        self.executed: list[str] = []
        self.closed = False

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> None:
        self.executed.append(sql)
        if "INFORMATION_SCHEMA.COLUMNS" in sql:
            self._last_result = self._columns
        elif sql.strip().startswith("PUT"):
            self._last_result = [PUT_SUCCESS_ROW]
        elif "COPY INTO" in sql:
            self._last_result = [COPY_SUCCESS_ROW]
        elif sql.strip().startswith("SELECT COUNT(*)"):
            self._last_one = (self._count_result,)
        elif sql.strip().startswith("REMOVE"):
            self._last_result = []
        else:
            raise AssertionError(f"unexpected SQL in test: {sql}")

    def fetchall(self) -> list[tuple]:
        return self._last_result

    def fetchone(self) -> tuple | None:
        return self._last_one

    def close(self) -> None:
        self.closed = True


class _FakeConnection:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor

    def cursor(self) -> _FakeCursor:
        return self._cursor


# --- verify_table_contract -------------------------------------------


def test_verify_table_contract_passes_for_matching_orders_table() -> None:
    cursor = _FakeCursor(VALID_ORDER_COLUMNS, count_result=0)

    verify_table_contract(cursor, ENTITY_TARGETS["orders"])  # should not raise


def test_verify_table_contract_missing_table_raises() -> None:
    cursor = _FakeCursor([], count_result=0)

    with pytest.raises(TableContractError, match="table not found"):
        verify_table_contract(cursor, ENTITY_TARGETS["orders"])


def test_verify_table_contract_missing_column_raises() -> None:
    columns = [c for c in VALID_ORDER_COLUMNS if c[0] != "INGESTION_RUN_ID"]
    cursor = _FakeCursor(columns, count_result=0)

    with pytest.raises(TableContractError, match="missing column.*INGESTION_RUN_ID"):
        verify_table_contract(cursor, ENTITY_TARGETS["orders"])


def test_verify_table_contract_incompatible_type_raises() -> None:
    columns = [
        (name, "NUMBER" if name == "PAYLOAD" else dtype, default)
        for name, dtype, default in VALID_ORDER_COLUMNS
    ]
    cursor = _FakeCursor(columns, count_result=0)

    with pytest.raises(TableContractError, match="incompatible data type.*PAYLOAD"):
        verify_table_contract(cursor, ENTITY_TARGETS["orders"])


def test_verify_table_contract_missing_ingested_at_default_raises() -> None:
    columns = [
        (name, dtype, None if name == "INGESTED_AT" else default)
        for name, dtype, default in VALID_ORDER_COLUMNS
    ]
    cursor = _FakeCursor(columns, count_result=0)

    with pytest.raises(TableContractError, match="INGESTED_AT has no column default"):
        verify_table_contract(cursor, ENTITY_TARGETS["orders"])


# --- load_jsonl_to_snowflake -------------------------------------------


def test_load_orders_targets_correct_table(tmp_path: Path) -> None:
    jsonl_path = tmp_path / "shopify_orders.jsonl"
    jsonl_path.write_text('{"a": 1}\n{"a": 2}\n')
    cursor = _FakeCursor(VALID_ORDER_COLUMNS, count_result=2)
    conn = _FakeConnection(cursor)

    result = load_jsonl_to_snowflake(
        conn,
        entity="orders",
        jsonl_path=jsonl_path,
        shop_domain="shop.myshopify.com",
        ingestion_run_id="ab12ef34",
        expected_record_count=2,
    )

    assert result.table_fqn == "WD_ANALYTICS.RAW.SHOPIFY_ORDERS"
    assert result.rows_loaded == 2
    assert any("COPY INTO WD_ANALYTICS.RAW.SHOPIFY_ORDERS" in sql for sql in cursor.executed)
    assert any(sql.strip().startswith("REMOVE") for sql in cursor.executed)
    assert cursor.closed is True


def test_load_products_targets_correct_table(tmp_path: Path) -> None:
    jsonl_path = tmp_path / "shopify_products.jsonl"
    jsonl_path.write_text('{"a": 1}\n')
    cursor = _FakeCursor(VALID_PRODUCT_COLUMNS, count_result=1)
    conn = _FakeConnection(cursor)

    result = load_jsonl_to_snowflake(
        conn,
        entity="products",
        jsonl_path=jsonl_path,
        shop_domain="shop.myshopify.com",
        ingestion_run_id="ab12ef34",
        expected_record_count=1,
    )

    assert result.table_fqn == "WD_ANALYTICS.RAW.SHOPIFY_PRODUCTS"
    assert any("COPY INTO WD_ANALYTICS.RAW.SHOPIFY_PRODUCTS" in sql for sql in cursor.executed)


def test_load_uses_run_id_scoped_stage_path(tmp_path: Path) -> None:
    jsonl_path = tmp_path / "shopify_orders.jsonl"
    jsonl_path.write_text('{"a": 1}\n')
    cursor = _FakeCursor(VALID_ORDER_COLUMNS, count_result=1)
    conn = _FakeConnection(cursor)

    result = load_jsonl_to_snowflake(
        conn,
        entity="orders",
        jsonl_path=jsonl_path,
        shop_domain="shop.myshopify.com",
        ingestion_run_id="deadbeef",
        expected_record_count=1,
    )

    assert result.stage_path == "@%SHOPIFY_ORDERS/deadbeef"
    assert any("@%SHOPIFY_ORDERS/deadbeef" in sql for sql in cursor.executed)


def test_load_rejects_malformed_run_id(tmp_path: Path) -> None:
    jsonl_path = tmp_path / "shopify_orders.jsonl"
    jsonl_path.write_text('{"a": 1}\n')
    cursor = _FakeCursor(VALID_ORDER_COLUMNS, count_result=1)
    conn = _FakeConnection(cursor)

    with pytest.raises(ValueError, match="ingestion_run_id"):
        load_jsonl_to_snowflake(
            conn,
            entity="orders",
            jsonl_path=jsonl_path,
            shop_domain="shop.myshopify.com",
            ingestion_run_id="'; DROP TABLE x; --",
            expected_record_count=1,
        )


def test_load_row_count_mismatch_raises_and_does_not_remove_stage(tmp_path: Path) -> None:
    jsonl_path = tmp_path / "shopify_orders.jsonl"
    jsonl_path.write_text('{"a": 1}\n{"a": 2}\n')
    cursor = _FakeCursor(VALID_ORDER_COLUMNS, count_result=1)  # only 1 landed, expected 2
    conn = _FakeConnection(cursor)

    with pytest.raises(LoadRowCountMismatchError, match="expected 2.*found 1"):
        load_jsonl_to_snowflake(
            conn,
            entity="orders",
            jsonl_path=jsonl_path,
            shop_domain="shop.myshopify.com",
            ingestion_run_id="ab12ef34",
            expected_record_count=2,
        )

    assert not any(sql.strip().startswith("REMOVE") for sql in cursor.executed)


def test_load_contract_mismatch_raises_before_any_put(tmp_path: Path) -> None:
    jsonl_path = tmp_path / "shopify_orders.jsonl"
    jsonl_path.write_text('{"a": 1}\n')
    cursor = _FakeCursor([], count_result=0)  # table "not found"
    conn = _FakeConnection(cursor)

    with pytest.raises(TableContractError):
        load_jsonl_to_snowflake(
            conn,
            entity="orders",
            jsonl_path=jsonl_path,
            shop_domain="shop.myshopify.com",
            ingestion_run_id="ab12ef34",
            expected_record_count=1,
        )

    assert not any(sql.strip().startswith("PUT") for sql in cursor.executed)
    assert cursor.closed is True


def test_load_put_failure_raises(tmp_path: Path) -> None:
    jsonl_path = tmp_path / "shopify_orders.jsonl"
    jsonl_path.write_text('{"a": 1}\n')

    class _PutFailsCursor(_FakeCursor):
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> None:
            if sql.strip().startswith("PUT"):
                self.executed.append(sql)
                self._last_result = [("f", "f.gz", 10, 0, "NONE", "NONE", "ERROR", "disk full")]
                return
            super().execute(sql, params)

    cursor = _PutFailsCursor(VALID_ORDER_COLUMNS, count_result=0)
    conn = _FakeConnection(cursor)

    with pytest.raises(SnowflakeLoadError, match="disk full"):
        load_jsonl_to_snowflake(
            conn,
            entity="orders",
            jsonl_path=jsonl_path,
            shop_domain="shop.myshopify.com",
            ingestion_run_id="ab12ef34",
            expected_record_count=1,
        )


def test_load_zero_records_skips_put_and_copy(tmp_path: Path) -> None:
    jsonl_path = tmp_path / "shopify_orders.jsonl"
    jsonl_path.write_text("")
    cursor = _FakeCursor(VALID_ORDER_COLUMNS, count_result=0)
    conn = _FakeConnection(cursor)

    result = load_jsonl_to_snowflake(
        conn,
        entity="orders",
        jsonl_path=jsonl_path,
        shop_domain="shop.myshopify.com",
        ingestion_run_id="ab12ef34",
        expected_record_count=0,
    )

    assert result.rows_loaded == 0
    assert not any(sql.strip().startswith("PUT") for sql in cursor.executed)
