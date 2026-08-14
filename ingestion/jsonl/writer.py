"""Envelope building and atomic JSONL writing for extracted Shopify records.

Each record is wrapped in a small metadata envelope before writing (see
``build_envelope``) so the Snowflake loader can map metadata straight to
relational columns and the raw node into the ``PAYLOAD`` VARIANT column
without any Python-side flattening.

Writes are atomic: the file is built at a ``.tmp`` sibling path in the
same directory, then moved into place with ``os.replace`` (a single
filesystem rename), so a crash or exception mid-write can never leave a
partially-written file at the final name -- see ``write_jsonl_atomic``.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class WrittenBatch:
    path: Path
    record_count: int


def build_envelope(
    *,
    shop_domain: str,
    entity_id_key: str,
    node: dict[str, Any],
    ingestion_run_id: str,
    updated_at_key: str = "updatedAt",
) -> dict[str, Any]:
    """Wrap one raw Shopify GraphQL node in the JSONL metadata envelope."""
    return {
        "shop_domain": shop_domain,
        entity_id_key: node.get("id"),
        "source_updated_at": node.get(updated_at_key),
        "ingestion_run_id": ingestion_run_id,
        "payload": node,
    }


def write_jsonl_atomic(records: Iterable[dict[str, Any]], path: Path) -> WrittenBatch:
    """Write one JSON object per line to ``path``, atomically.

    On any error, the partially-written temp file is removed and the
    exception re-raised -- ``path`` itself is only ever touched by the
    final, atomic ``os.replace``.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    count = 0
    try:
        with tmp_path.open("w", encoding="utf-8") as fh:
            for record in records:
                fh.write(json.dumps(record, default=str))
                fh.write("\n")
                count += 1
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return WrittenBatch(path=path, record_count=count)
