"""Snowflake connection helper for the Shopify ingestion pipeline.

Deliberately thin: ``ingestion.snowflake_client`` already owns
``SnowflakeConfig`` (env loading) and ``connect()`` (the raw
``snowflake.connector.connect`` call) -- added first for
``scripts/test_snowflake_connection.py``. Rather than duplicate that
config/connection logic for the loader, this module just adds a context
manager on top of it so pipeline code gets connection cleanup via `with`.

Never connects at import time -- ``snowflake_connection`` only opens a
connection when entered.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from ingestion.snowflake_client import SnowflakeConfig, connect


@contextmanager
def snowflake_connection(config: SnowflakeConfig | None = None) -> Iterator[Any]:
    """Open a Snowflake connection for the duration of the ``with`` block.

    ``config`` defaults to ``SnowflakeConfig.from_env()`` -- resolved
    lazily inside the context manager body, not at call time, so building
    the generator itself has no side effects.
    """
    resolved_config = config or SnowflakeConfig.from_env()
    conn = connect(resolved_config)
    try:
        yield conn
    finally:
        conn.close()
