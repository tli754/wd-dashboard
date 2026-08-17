"""Tests for ingestion.snowflake.watermark.

The Snowflake connection/cursor is entirely faked -- no real connector,
no real credentials, matching tests/test_snowflake_loader.py.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from ingestion.snowflake.watermark import advance_watermark, read_watermark


class _FakeCursor:
    def __init__(self, existing_watermark: datetime | None) -> None:
        self._existing_watermark = existing_watermark
        self.executed: list[tuple[str, dict[str, Any] | None]] = []
        self.closed = False

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> None:
        self.executed.append((sql, params))

    def fetchone(self) -> tuple | None:
        if self._existing_watermark is None:
            return None
        return (self._existing_watermark,)

    def close(self) -> None:
        self.closed = True


class _FakeConnection:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor

    def cursor(self) -> _FakeCursor:
        return self._cursor


def test_read_watermark_returns_none_when_no_row_exists() -> None:
    cursor = _FakeCursor(existing_watermark=None)
    conn = _FakeConnection(cursor)

    result = read_watermark(conn, entity="orders", shop_domain="shop.myshopify.com")

    assert result is None
    sql, params = cursor.executed[0]
    assert "SELECT" in sql
    assert params == {"entity": "orders", "shop_domain": "shop.myshopify.com"}
    assert cursor.closed is True


def test_read_watermark_returns_isoformat_string_when_row_exists() -> None:
    existing = datetime(2026, 8, 1, 12, 0, 0, tzinfo=timezone.utc)
    cursor = _FakeCursor(existing_watermark=existing)
    conn = _FakeConnection(cursor)

    result = read_watermark(conn, entity="orders", shop_domain="shop.myshopify.com")

    assert result == existing.isoformat()


def test_advance_watermark_issues_a_merge_with_bound_parameters_and_greatest() -> None:
    cursor = _FakeCursor(existing_watermark=None)
    conn = _FakeConnection(cursor)

    advance_watermark(
        conn,
        entity="orders",
        shop_domain="shop.myshopify.com",
        new_value="2026-08-01T00:00:00+00:00",
    )

    sql, params = cursor.executed[0]
    assert "MERGE INTO" in sql
    assert "GREATEST" in sql
    assert params == {
        "entity": "orders",
        "shop_domain": "shop.myshopify.com",
        "new_value": "2026-08-01T00:00:00+00:00",
    }
    assert cursor.closed is True
