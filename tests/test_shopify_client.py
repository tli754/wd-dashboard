from __future__ import annotations

import json
from pathlib import Path

import pytest

from ingestion import shopify_client as sc

ENV_VARS = (
    "SHOPIFY_CLIENT_ID",
    "SHOPIFY_CLIENT_SECRET",
    "SHOPIFY_TOKEN_URL",
    "SHOPIFY_PRODUCTS_URL",
    "SHOPIFY_ORDERS_URL",
)


@pytest.fixture(autouse=True)
def _clear_shopify_env(monkeypatch: pytest.MonkeyPatch) -> None:
    # Isolate tests from any real .env / process env on the machine running them.
    for var in ENV_VARS:
        monkeypatch.delenv(var, raising=False)


def _write_dotenv(path: Path, values: dict[str, str]) -> None:
    path.write_text("\n".join(f"{k}={v}" for k, v in values.items()) + "\n")


def _config() -> sc.ShopifyConfig:
    return sc.ShopifyConfig(
        client_id="id123",
        client_secret="secret456",
        token_url="https://shop.myshopify.com/admin/oauth/access_token",
        products_url="https://shop.myshopify.com/admin/api/2026-04/products.json",
        orders_url="https://shop.myshopify.com/admin/api/2026-04/orders.json",
    )


# --- ShopifyConfig.from_env -------------------------------------------


def test_from_env_reads_dotenv_file(tmp_path: Path) -> None:
    env_path = tmp_path / ".env"
    _write_dotenv(
        env_path,
        {
            "SHOPIFY_CLIENT_ID": "id123",
            "SHOPIFY_CLIENT_SECRET": "secret456",
            "SHOPIFY_TOKEN_URL": "https://shop.myshopify.com/admin/oauth/access_token",
            "SHOPIFY_PRODUCTS_URL": "https://shop.myshopify.com/admin/api/2026-04/products.json",
            "SHOPIFY_ORDERS_URL": "https://shop.myshopify.com/admin/api/2026-04/orders.json",
        },
    )

    config = sc.ShopifyConfig.from_env(env_path)

    assert config.client_id == "id123"
    assert config.orders_url.endswith("orders.json")


def test_from_env_process_env_overrides_dotenv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env_path = tmp_path / ".env"
    _write_dotenv(
        env_path,
        {
            "SHOPIFY_CLIENT_ID": "from-file",
            "SHOPIFY_CLIENT_SECRET": "secret456",
            "SHOPIFY_TOKEN_URL": "https://shop.myshopify.com/admin/oauth/access_token",
            "SHOPIFY_PRODUCTS_URL": "https://shop.myshopify.com/admin/api/2026-04/products.json",
            "SHOPIFY_ORDERS_URL": "https://shop.myshopify.com/admin/api/2026-04/orders.json",
        },
    )
    monkeypatch.setenv("SHOPIFY_CLIENT_ID", "from-process-env")

    config = sc.ShopifyConfig.from_env(env_path)

    assert config.client_id == "from-process-env"


def test_from_env_missing_vars_raises(tmp_path: Path) -> None:
    env_path = tmp_path / ".env"
    _write_dotenv(env_path, {"SHOPIFY_CLIENT_ID": "id123"})

    with pytest.raises(sc.ShopifyConfigError, match="SHOPIFY_CLIENT_SECRET"):
        sc.ShopifyConfig.from_env(env_path)


def test_from_env_no_file_and_no_process_env_raises(tmp_path: Path) -> None:
    with pytest.raises(sc.ShopifyConfigError):
        sc.ShopifyConfig.from_env(tmp_path / "does_not_exist.env")


# --- fetch_access_token / fetch_products / fetch_orders ---------------


def test_fetch_access_token_success(monkeypatch: pytest.MonkeyPatch) -> None:
    body = json.dumps({"access_token": "tok_abc", "scope": "read_products"}).encode()
    monkeypatch.setattr(sc, "_request", lambda *a, **k: (200, body))

    token = sc.fetch_access_token(_config())

    assert token == "tok_abc"


def test_fetch_access_token_non_200_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sc, "_request", lambda *a, **k: (401, b'{"error":"invalid_client"}'))

    with pytest.raises(sc.ShopifyAPIError, match="HTTP 401"):
        sc.fetch_access_token(_config())


def test_fetch_access_token_bad_body_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sc, "_request", lambda *a, **k: (200, b"not json"))

    with pytest.raises(sc.ShopifyAPIError, match="missing access_token"):
        sc.fetch_access_token(_config())


def test_fetch_products_success(monkeypatch: pytest.MonkeyPatch) -> None:
    body = json.dumps({"products": [{"id": 1}, {"id": 2}]}).encode()
    monkeypatch.setattr(sc, "_request", lambda *a, **k: (200, body))

    products = sc.fetch_products(_config(), "tok_abc")

    assert len(products) == 2


def test_fetch_orders_non_200_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sc, "_request", lambda *a, **k: (500, b"server error"))

    with pytest.raises(sc.ShopifyAPIError, match="HTTP 500"):
        sc.fetch_orders(_config(), "tok_abc")


# --- check_connection ---------------------------------------------------


def test_check_connection_all_ok(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sc, "fetch_access_token", lambda config: "tok_abc")
    monkeypatch.setattr(sc, "fetch_products", lambda config, token: [{"id": 1}] * 50)
    monkeypatch.setattr(sc, "fetch_orders", lambda config, token: [{"id": 1}, {"id": 2}])

    result = sc.check_connection(_config())

    assert result.ok is True
    assert result.access_token_ok is True
    assert result.product_count == 50
    assert result.order_count == 2
    assert result.errors == []


def test_check_connection_token_failure_short_circuits(monkeypatch: pytest.MonkeyPatch) -> None:
    def _boom(config):
        raise sc.ShopifyAPIError("token request failed: HTTP 401")

    monkeypatch.setattr(sc, "fetch_access_token", _boom)
    fetch_products_called = False

    def _fetch_products(config, token):
        nonlocal fetch_products_called
        fetch_products_called = True
        return []

    monkeypatch.setattr(sc, "fetch_products", _fetch_products)

    result = sc.check_connection(_config())

    assert result.ok is False
    assert result.access_token_ok is False
    assert fetch_products_called is False
    assert any("401" in err for err in result.errors)


def test_check_connection_partial_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sc, "fetch_access_token", lambda config: "tok_abc")
    monkeypatch.setattr(sc, "fetch_products", lambda config, token: [{"id": 1}])

    def _boom(config, token):
        raise sc.ShopifyAPIError("GET orders failed: HTTP 500")

    monkeypatch.setattr(sc, "fetch_orders", _boom)

    result = sc.check_connection(_config())

    assert result.ok is False
    assert result.product_count == 1
    assert result.order_count is None
    assert any("500" in err for err in result.errors)


def test_check_connection_missing_config_reports_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # No process env vars set (autouse fixture clears them) and no .env file
    # at this path, so ShopifyConfig.from_env should fail before any HTTP call.
    monkeypatch.setattr(sc, "ENV_PATH", tmp_path / "missing.env")

    result = sc.check_connection()

    assert result.ok is False
    assert result.access_token_ok is False
    assert any("SHOPIFY_CLIENT_ID" in err for err in result.errors)
