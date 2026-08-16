"""Tests for scripts.run_shopify_ingestion's --updated-since argument parsing."""

from __future__ import annotations

import argparse

import pytest

from scripts.run_shopify_ingestion import _parse_updated_since


def test_accepts_a_timezone_aware_iso8601_timestamp() -> None:
    assert _parse_updated_since("2026-08-01T00:00:00Z") == "2026-08-01T00:00:00Z"


def test_rejects_a_naive_timestamp_without_a_utc_offset() -> None:
    with pytest.raises(argparse.ArgumentTypeError, match="UTC offset"):
        _parse_updated_since("2026-08-01T00:00:00")


def test_rejects_an_unparseable_timestamp() -> None:
    with pytest.raises(argparse.ArgumentTypeError, match="timezone-aware ISO-8601"):
        _parse_updated_since("not-a-timestamp")
