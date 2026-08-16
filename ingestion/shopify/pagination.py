"""Generic cursor-pagination helpers shared by orders.py and products.py.

:func:`paginate` is deliberately tiny and source-agnostic: callers supply
a ``fetch_page`` function that turns a cursor into a :class:`Page`, and
this module walks ``hasNextPage``/``endCursor`` until the connection is
exhausted. It drives both top-level pagination (orders, products) and,
via :func:`fetch_remaining_nested`, nested continuation pagination (line
items, variants) -- see ``ingestion/shopify/orders.py`` and
``ingestion/shopify/products.py``, which previously each hand-rolled
their own copy of the latter.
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


def fetch_remaining_nested(
    client: Any,
    *,
    query: str,
    parent_id: str,
    parent_response_key: str,
    connection_key: str,
    page_size: int,
    start_cursor: str | None,
    max_additional: int,
    entity_label: str,
    connection_label: str,
) -> list[dict[str, Any]]:
    """Continue a nested connection (line items, variants, ...) past its first page.

    Shared by ``ingestion/shopify/orders.py`` and
    ``ingestion/shopify/products.py``: when a top-level node's nested
    connection is truncated at the page size requested in the parent
    query, this issues a dedicated per-parent follow-up ``query``,
    walking it via :func:`paginate` until the connection is exhausted or
    ``max_additional`` is exceeded (a safety cap against a runaway loop).
    Raises :class:`TruncatedConnectionError` -- rather than silently
    returning a partial result -- if the parent has vanished by the time
    of the follow-up query (e.g. deleted mid-fetch) or the cap is
    exceeded.

    ``query`` must accept ``id``/``first``/``after`` variables and return
    ``{parent_response_key: {connection_key: {edges, pageInfo}}}``, or
    ``{parent_response_key: None}`` if the parent no longer exists.
    """

    def fetch_page(cursor: str | None) -> Page:
        variables = {"id": parent_id, "first": page_size, "after": cursor}
        data = client.execute(query, variables)
        parent_node = data.get(parent_response_key)
        if parent_node is None:
            raise TruncatedConnectionError(
                f"{entity_label} {parent_id}: could not retrieve remaining "
                f"{connection_label} -- {entity_label} was not found on a "
                "follow-up query, so the result would otherwise be incomplete"
            )
        connection = parent_node[connection_key]
        nodes = [edge["node"] for edge in connection["edges"]]
        page_info = connection["pageInfo"]
        return Page(
            nodes=nodes,
            has_next_page=page_info["hasNextPage"],
            end_cursor=page_info.get("endCursor"),
        )

    nodes = list(paginate(fetch_page, start_cursor=start_cursor))
    if len(nodes) > max_additional:
        raise TruncatedConnectionError(
            f"{entity_label} {parent_id}: {connection_label} exceeded the safety "
            f"cap of {max_additional} additional items; refusing to continue "
            f"rather than silently return a partial {entity_label}"
        )
    return nodes
