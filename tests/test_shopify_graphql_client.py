"""Tests for ingestion.shopify.client.ShopifyGraphQLClient.

Named test_shopify_graphql_client.py (not test_shopify_client.py) to avoid
colliding with the existing tests for ingestion/shopify_client.py, the
REST/OAuth connectivity module this GraphQL client's token comes from.

All HTTP is mocked via urllib.request.urlopen -- no real network calls.
"""

from __future__ import annotations

import io
import json
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from ingestion.shopify.client import (
    ShopifyGraphQLClient,
    ShopifyGraphQLConfig,
    ShopifyGraphQLConfigError,
    ShopifyGraphQLError,
)

FIXTURES = Path(__file__).parent / "fixtures"


def _config(**overrides) -> ShopifyGraphQLConfig:
    defaults = dict(
        store_domain="shop.myshopify.com",
        api_version="2026-04",
        access_token="shpat_supersecret",
        max_retries=3,
        backoff_base_seconds=0.0,
    )
    defaults.update(overrides)
    return ShopifyGraphQLConfig(**defaults)


class _FakeResponse:
    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        self._body = body

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *exc_info) -> None:
        return None


def _ok(monkeypatch: pytest.MonkeyPatch, status: int, body: dict) -> list[urllib.request.Request]:
    """Patch urlopen to always return `body`/`status`; return the list of captured requests."""
    captured: list[urllib.request.Request] = []

    def fake_urlopen(req, timeout=None):  # noqa: ARG001
        captured.append(req)
        return _FakeResponse(status, json.dumps(body).encode())

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    return captured


# --- request shape --------------------------------------------------------


def test_execute_sends_correct_url_and_headers(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _ok(monkeypatch, 200, {"data": {"ok": True}})
    client = ShopifyGraphQLClient(_config())

    client.execute("query { ok }")

    assert len(captured) == 1
    req = captured[0]
    assert req.full_url == "https://shop.myshopify.com/admin/api/2026-04/graphql.json"
    assert req.get_header("X-shopify-access-token") == "shpat_supersecret"
    assert req.get_header("Content-type") == "application/json"
    assert req.get_method() == "POST"


def test_execute_returns_data_object(monkeypatch: pytest.MonkeyPatch) -> None:
    _ok(monkeypatch, 200, {"data": {"orders": {"edges": []}}})
    client = ShopifyGraphQLClient(_config())

    data = client.execute("query { orders { edges { node { id } } } }")

    assert data == {"orders": {"edges": []}}


# --- access token never exposed -------------------------------------------


def test_access_token_never_in_http_error_message(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_urlopen(req, timeout=None):  # noqa: ARG001
        raise urllib.error.HTTPError(
            req.full_url, 401, "Unauthorized", {}, io.BytesIO(b'{"errors":"bad token"}')
        )

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    client = ShopifyGraphQLClient(_config(access_token="shpat_supersecret", max_retries=1))

    with pytest.raises(ShopifyGraphQLError) as exc_info:
        client.execute("query { ok }")

    assert "shpat_supersecret" not in str(exc_info.value)


def test_access_token_never_in_retry_exhausted_message(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_urlopen(req, timeout=None):  # noqa: ARG001
        raise urllib.error.URLError(OSError("connection refused"))

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    client = ShopifyGraphQLClient(_config(access_token="shpat_supersecret", max_retries=2))

    with pytest.raises(ShopifyGraphQLError) as exc_info:
        client.execute("query { ok }")

    assert "shpat_supersecret" not in str(exc_info.value)


# --- GraphQL-level errors ---------------------------------------------


def test_top_level_graphql_errors_raise(monkeypatch: pytest.MonkeyPatch) -> None:
    _ok(monkeypatch, 200, {"errors": [{"message": "Field 'bogus' doesn't exist"}]})
    client = ShopifyGraphQLClient(_config())

    with pytest.raises(ShopifyGraphQLError, match="bogus"):
        client.execute("query { bogus }")


def test_missing_data_key_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _ok(monkeypatch, 200, {"extensions": {"cost": {}}})
    client = ShopifyGraphQLClient(_config())

    with pytest.raises(ShopifyGraphQLError, match="missing 'data'"):
        client.execute("query { ok }")


def test_invalid_json_response_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_urlopen(req, timeout=None):  # noqa: ARG001
        return _FakeResponse(200, b"not json at all")

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    client = ShopifyGraphQLClient(_config())

    with pytest.raises(ShopifyGraphQLError, match="not valid JSON"):
        client.execute("query { ok }")


def test_cost_extension_is_inspected_without_raising(monkeypatch: pytest.MonkeyPatch) -> None:
    _ok(
        monkeypatch,
        200,
        {
            "data": {"ok": True},
            "extensions": {"cost": {"throttleStatus": {"currentlyAvailable": 50.0}}},
        },
    )
    client = ShopifyGraphQLClient(_config())

    data = client.execute("query { ok }")

    assert data == {"ok": True}


# --- retries -------------------------------------------------------------


def test_http_429_is_retried_then_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = {"n": 0}

    def fake_urlopen(req, timeout=None):  # noqa: ARG001
        calls["n"] += 1
        if calls["n"] == 1:
            raise urllib.error.HTTPError(
                req.full_url, 429, "Too Many Requests", {}, io.BytesIO(b"{}")
            )
        return _FakeResponse(200, json.dumps({"data": {"ok": True}}).encode())

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    sleeps: list[float] = []
    client = ShopifyGraphQLClient(_config(max_retries=3), sleep=sleeps.append)

    data = client.execute("query { ok }")

    assert data == {"ok": True}
    assert calls["n"] == 2
    assert sleeps == [0.0]  # backoff_base_seconds=0.0 in _config()


def test_http_5xx_is_retried_then_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = {"n": 0}

    def fake_urlopen(req, timeout=None):  # noqa: ARG001
        calls["n"] += 1
        if calls["n"] <= 2:
            raise urllib.error.HTTPError(
                req.full_url, 503, "Service Unavailable", {}, io.BytesIO(b"{}")
            )
        return _FakeResponse(200, json.dumps({"data": {"ok": True}}).encode())

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    client = ShopifyGraphQLClient(_config(max_retries=3), sleep=lambda _: None)

    data = client.execute("query { ok }")

    assert data == {"ok": True}
    assert calls["n"] == 3


def test_retries_are_exhausted_and_raise(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_urlopen(req, timeout=None):  # noqa: ARG001
        raise urllib.error.HTTPError(req.full_url, 500, "Internal Error", {}, io.BytesIO(b"{}"))

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    sleeps: list[float] = []
    client = ShopifyGraphQLClient(
        _config(max_retries=3, backoff_base_seconds=1.0), sleep=sleeps.append
    )

    with pytest.raises(ShopifyGraphQLError, match="after 3 attempt"):
        client.execute("query { ok }")

    # exponential backoff: 1, 2 -- no sleep after the final (3rd) attempt
    assert sleeps == [1.0, 2.0]


def test_non_retryable_http_error_raises_immediately(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = {"n": 0}

    def fake_urlopen(req, timeout=None):  # noqa: ARG001
        calls["n"] += 1
        raise urllib.error.HTTPError(req.full_url, 404, "Not Found", {}, io.BytesIO(b"{}"))

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    client = ShopifyGraphQLClient(_config(max_retries=3), sleep=lambda _: None)

    with pytest.raises(ShopifyGraphQLError, match="HTTP 404"):
        client.execute("query { ok }")

    assert calls["n"] == 1  # never retried


def test_network_timeout_is_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = {"n": 0}

    def fake_urlopen(req, timeout=None):  # noqa: ARG001
        calls["n"] += 1
        if calls["n"] == 1:
            raise TimeoutError("timed out")
        return _FakeResponse(200, json.dumps({"data": {"ok": True}}).encode())

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    client = ShopifyGraphQLClient(_config(max_retries=3), sleep=lambda _: None)

    data = client.execute("query { ok }")

    assert data == {"ok": True}
    assert calls["n"] == 2


def test_network_timeout_exhausted_raises_clear_error(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_urlopen(req, timeout=None):  # noqa: ARG001
        raise TimeoutError("timed out")

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    client = ShopifyGraphQLClient(_config(max_retries=2), sleep=lambda _: None)

    with pytest.raises(ShopifyGraphQLError, match="timeout"):
        client.execute("query { ok }")


# --- config -----------------------------------------------------------


def test_config_from_env_requires_access_token(tmp_path: Path) -> None:
    with pytest.raises(ShopifyGraphQLConfigError, match="access_token"):
        ShopifyGraphQLConfig.from_env(access_token="", env_path=tmp_path / "missing.env")


def test_config_from_env_rejects_unstable_api_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env_path = tmp_path / ".env"
    env_path.write_text("SHOPIFY_STORE_DOMAIN=shop.myshopify.com\nSHOPIFY_API_VERSION=unstable\n")
    for var in ("SHOPIFY_STORE_DOMAIN", "SHOPIFY_API_VERSION"):
        monkeypatch.delenv(var, raising=False)

    with pytest.raises(ShopifyGraphQLConfigError, match="unstable"):
        ShopifyGraphQLConfig.from_env(access_token="tok", env_path=env_path)


def test_config_from_env_missing_vars_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for var in ("SHOPIFY_STORE_DOMAIN", "SHOPIFY_API_VERSION"):
        monkeypatch.delenv(var, raising=False)

    with pytest.raises(ShopifyGraphQLConfigError, match="SHOPIFY_STORE_DOMAIN"):
        ShopifyGraphQLConfig.from_env(access_token="tok", env_path=tmp_path / "missing.env")
