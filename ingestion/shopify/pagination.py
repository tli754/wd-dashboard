"""Generic cursor-pagination helper shared by orders.py and products.py.

Deliberately tiny and source-agnostic: callers supply a ``fetch_page``
function that turns a cursor into a :class:`Page`, and this module walks
``hasNextPage``/``endCursor`` until the connection is exhausted. The same
helper drives both top-level pagination (orders, products) and nested
continuation pagination (line items, variants) -- see
``ingestion/shopify/orders.py``.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any


class TruncatedConnectionError(Exception):
    """Raised when a connection cannot be safely paginated to completion.

    Covers both a malformed response (hasNextPage true but no endCursor)
    and a nested connection (line items, variants) that exceeds the
    configured safety cap -- in both cases we refuse to silently return
    a partial result.
    """


@dataclass(frozen=True)
class Page:
    nodes: list[dict[str, Any]]
    has_next_page: bool
    end_cursor: str | None


def paginate(
    fetch_page: Callable[[str | None], Page],
    *,
    start_cursor: str | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield every node across all pages of a connection, oldest page first."""
    cursor = start_cursor
    while True:
        page = fetch_page(cursor)
        yield from page.nodes

        if not page.has_next_page:
            return

        if not page.end_cursor:
            raise TruncatedConnectionError(
                "pagination stalled: hasNextPage is true but endCursor is empty"
            )
        cursor = page.end_cursor
