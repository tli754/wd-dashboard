"""Tests for ingestion.jsonl.writer."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from ingestion.jsonl.writer import build_envelope, write_jsonl_atomic


def test_build_envelope_shape() -> None:
    node = {"id": "gid://shopify/Order/1", "updatedAt": "2026-08-01T00:00:00Z", "name": "#1"}

    envelope = build_envelope(
        shop_domain="shop.myshopify.com",
        entity_id_key="shopify_order_id",
        node=node,
        ingestion_run_id="run123",
    )

    assert envelope == {
        "shop_domain": "shop.myshopify.com",
        "shopify_order_id": "gid://shopify/Order/1",
        "source_updated_at": "2026-08-01T00:00:00Z",
        "ingestion_run_id": "run123",
        "payload": node,
    }


def test_write_jsonl_atomic_writes_one_json_object_per_line(tmp_path: Path) -> None:
    records = [{"a": 1}, {"a": 2}, {"a": 3}]
    path = tmp_path / "run" / "shopify_orders.jsonl"

    batch = write_jsonl_atomic(records, path)

    assert batch.record_count == 3
    lines = path.read_text().splitlines()
    assert len(lines) == 3
    assert [json.loads(line) for line in lines] == records


def test_write_jsonl_atomic_creates_parent_dirs(tmp_path: Path) -> None:
    path = tmp_path / "nested" / "dirs" / "shopify_orders.jsonl"

    write_jsonl_atomic([{"a": 1}], path)

    assert path.exists()


def test_write_jsonl_atomic_never_leaves_partial_file_on_error(tmp_path: Path) -> None:
    path = tmp_path / "shopify_orders.jsonl"

    def bad_records():
        yield {"a": 1}
        raise RuntimeError("boom mid-extraction")

    with pytest.raises(RuntimeError, match="boom"):
        write_jsonl_atomic(bad_records(), path)

    assert not path.exists()
    assert list(tmp_path.iterdir()) == []  # tmp file was cleaned up, not left behind


def test_write_jsonl_atomic_is_atomic_rename(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The final file is only ever produced by a single os.replace call."""
    path = tmp_path / "shopify_orders.jsonl"
    replace_calls: list[tuple[str, str]] = []
    real_replace = __import__("os").replace

    def spying_replace(src, dst):
        replace_calls.append((str(src), str(dst)))
        return real_replace(src, dst)

    monkeypatch.setattr("os.replace", spying_replace)

    write_jsonl_atomic([{"a": 1}], path)

    assert len(replace_calls) == 1
    assert replace_calls[0][1] == str(path)


def test_write_jsonl_atomic_empty_records_writes_empty_file(tmp_path: Path) -> None:
    path = tmp_path / "shopify_orders.jsonl"

    batch = write_jsonl_atomic([], path)

    assert batch.record_count == 0
    assert path.read_text() == ""
