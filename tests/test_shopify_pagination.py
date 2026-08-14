"""Tests for the generic cursor-pagination helper in ingestion.shopify.pagination.

Order/product-specific pagination (multi-page extraction, nested line-item
and variant continuation) is covered in test_shopify_orders.py and
test_shopify_products.py, which exercise this helper indirectly through
the real extractors.
"""

from __future__ import annotations

import pytest

from ingestion.shopify.pagination import Page, TruncatedConnectionError, paginate


def test_paginate_single_page() -> None:
    def fetch_page(cursor: str | None) -> Page:
        assert cursor is None
        return Page(nodes=[{"id": 1}, {"id": 2}], has_next_page=False, end_cursor=None)

    nodes = list(paginate(fetch_page))

    assert nodes == [{"id": 1}, {"id": 2}]


def test_paginate_multiple_pages_follows_cursor() -> None:
    pages = {
        None: Page(nodes=[{"id": 1}], has_next_page=True, end_cursor="c1"),
        "c1": Page(nodes=[{"id": 2}], has_next_page=True, end_cursor="c2"),
        "c2": Page(nodes=[{"id": 3}], has_next_page=False, end_cursor=None),
    }
    seen_cursors: list[str | None] = []

    def fetch_page(cursor: str | None) -> Page:
        seen_cursors.append(cursor)
        return pages[cursor]

    nodes = list(paginate(fetch_page))

    assert nodes == [{"id": 1}, {"id": 2}, {"id": 3}]
    assert seen_cursors == [None, "c1", "c2"]


def test_paginate_starts_from_given_cursor() -> None:
    def fetch_page(cursor: str | None) -> Page:
        assert cursor == "resume-here"
        return Page(nodes=[{"id": 9}], has_next_page=False, end_cursor=None)

    nodes = list(paginate(fetch_page, start_cursor="resume-here"))

    assert nodes == [{"id": 9}]


def test_paginate_raises_on_stalled_cursor() -> None:
    def fetch_page(cursor: str | None) -> Page:
        return Page(nodes=[{"id": 1}], has_next_page=True, end_cursor=None)

    with pytest.raises(TruncatedConnectionError, match="stalled"):
        list(paginate(fetch_page))


def test_paginate_is_lazy_until_iterated() -> None:
    calls = {"n": 0}

    def fetch_page(cursor: str | None) -> Page:
        calls["n"] += 1
        return Page(nodes=[{"id": 1}], has_next_page=False, end_cursor=None)

    gen = paginate(fetch_page)
    assert calls["n"] == 0  # nothing fetched until the generator is consumed

    next(gen)
    assert calls["n"] == 1
