"""Shopify Admin API client (future ecommerce-source stage).

Exchanges a custom app's client ID/secret for an access token via the
``client_credentials`` grant, then reads the Products and Orders Admin
REST endpoints. Standard library only (``urllib``), consistent with the
rest of ``ingestion/`` -- this is a handful of HTTP calls, not enough to
justify adding ``requests`` as a dependency.

Not wired into ``run_pipeline`` yet: this is the connectivity layer the
future Shopify ingestion stage will build on. Today it's used by
``scripts/test_shopify_connection.py`` to confirm the credentials in
``.env`` actually work.

Credentials are read from environment variables, falling back to a local
``.env`` file (see ``.env.example``):
SHOPIFY_CLIENT_ID, SHOPIFY_CLIENT_SECRET, SHOPIFY_TOKEN_URL,
SHOPIFY_PRODUCTS_URL, SHOPIFY_ORDERS_URL.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

from ingestion.env import ENV_PATH, read_dotenv

REQUIRED_ENV_VARS: tuple[str, ...] = (
    "SHOPIFY_CLIENT_ID",
    "SHOPIFY_CLIENT_SECRET",
    "SHOPIFY_TOKEN_URL",
    "SHOPIFY_PRODUCTS_URL",
    "SHOPIFY_ORDERS_URL",
)


class ShopifyConfigError(Exception):
    """Raised when required Shopify env vars are missing or empty."""


class ShopifyAPIError(Exception):
    """Raised when a request to Shopify fails: network error or non-200."""


@dataclass(frozen=True)
class ShopifyConfig:
    client_id: str
    client_secret: str
    token_url: str
    products_url: str
    orders_url: str

    @classmethod
    def from_env(cls, env_path: Path | None = None) -> ShopifyConfig:
        """Build config from process env, falling back to a local .env file.

        Real deployments (Airflow, Docker) set these as process env vars;
        local development keeps them in a gitignored .env file that isn't
        auto-loaded by anything else in this repo.

        ``env_path`` defaults to the module-level ``ENV_PATH`` -- resolved
        here rather than bound as a parameter default, so tests can
        monkeypatch ``ENV_PATH`` and have it take effect.
        """
        path = env_path if env_path is not None else ENV_PATH
        values = read_dotenv(path)
        values.update({k: v for k, v in os.environ.items() if k in REQUIRED_ENV_VARS})

        missing = [k for k in REQUIRED_ENV_VARS if not values.get(k)]
        if missing:
            raise ShopifyConfigError(
                f"missing/empty Shopify env var(s): {', '.join(missing)} "
                f"(checked process env and {path})"
            )

        return cls(
            client_id=values["SHOPIFY_CLIENT_ID"],
            client_secret=values["SHOPIFY_CLIENT_SECRET"],
            token_url=values["SHOPIFY_TOKEN_URL"],
            products_url=values["SHOPIFY_PRODUCTS_URL"],
            orders_url=values["SHOPIFY_ORDERS_URL"],
        )


def _request(
    url: str,
    *,
    data: bytes | None = None,
    headers: dict[str, str] | None = None,
    method: str = "GET",
    timeout: float = 15.0,
) -> tuple[int, bytes]:
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()
    except urllib.error.URLError as exc:
        raise ShopifyAPIError(f"{method} {url} failed: {exc.reason}") from exc


def fetch_access_token(config: ShopifyConfig) -> str:
    """Exchange the client credentials for an Admin API access token."""
    payload = urllib.parse.urlencode(
        {
            "grant_type": "client_credentials",
            "client_id": config.client_id,
            "client_secret": config.client_secret,
        }
    ).encode()

    status, body = _request(
        config.token_url,
        data=payload,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )
    if status != 200:
        raise ShopifyAPIError(
            f"token request failed: HTTP {status}: {body.decode(errors='replace')[:300]}"
        )

    try:
        return json.loads(body)["access_token"]
    except (json.JSONDecodeError, KeyError) as exc:
        raise ShopifyAPIError(
            f"token response missing access_token: {body.decode(errors='replace')[:300]}"
        ) from exc


def _fetch_resource(url: str, access_token: str, key: str) -> list[dict]:
    status, body = _request(url, headers={"X-Shopify-Access-Token": access_token})
    if status != 200:
        raise ShopifyAPIError(
            f"GET {url} failed: HTTP {status}: {body.decode(errors='replace')[:300]}"
        )
    try:
        return json.loads(body)[key]
    except (json.JSONDecodeError, KeyError) as exc:
        raise ShopifyAPIError(
            f"GET {url} returned unexpected body: {body.decode(errors='replace')[:300]}"
        ) from exc


def fetch_products(config: ShopifyConfig, access_token: str) -> list[dict]:
    return _fetch_resource(config.products_url, access_token, "products")


def fetch_orders(config: ShopifyConfig, access_token: str) -> list[dict]:
    return _fetch_resource(config.orders_url, access_token, "orders")


@dataclass
class ConnectionCheck:
    ok: bool
    access_token_ok: bool = False
    product_count: int | None = None
    order_count: int | None = None
    errors: list[str] = field(default_factory=list)

    def summary_lines(self) -> list[str]:
        lines = ["Shopify connection check", "=" * 25]
        lines.append(f"token request : {'OK' if self.access_token_ok else 'FAILED'}")
        lines.append(
            "products      : "
            + (
                f"OK ({self.product_count} returned)"
                if self.product_count is not None
                else "FAILED"
            )
        )
        lines.append(
            "orders        : "
            + (f"OK ({self.order_count} returned)" if self.order_count is not None else "FAILED")
        )
        if self.errors:
            lines.append("")
            lines.extend(f"  - {err}" for err in self.errors)
        lines.append("")
        lines.append("RESULT: " + ("PASSED" if self.ok else "FAILED"))
        return lines

    def print_summary(self) -> None:
        print("\n".join(self.summary_lines()))


def check_connection(config: ShopifyConfig | None = None) -> ConnectionCheck:
    """Run the token exchange, then a read against each endpoint.

    Never raises -- failures are collected on the returned ConnectionCheck
    so callers (the CLI script, tests) can report a full picture in one
    pass rather than stopping at the first error.
    """
    result = ConnectionCheck(ok=False)
    try:
        config = config or ShopifyConfig.from_env()
    except ShopifyConfigError as exc:
        result.errors.append(str(exc))
        return result

    try:
        access_token = fetch_access_token(config)
        result.access_token_ok = True
    except ShopifyAPIError as exc:
        result.errors.append(str(exc))
        return result

    try:
        result.product_count = len(fetch_products(config, access_token))
    except ShopifyAPIError as exc:
        result.errors.append(str(exc))

    try:
        result.order_count = len(fetch_orders(config, access_token))
    except ShopifyAPIError as exc:
        result.errors.append(str(exc))

    result.ok = (
        result.access_token_ok
        and result.product_count is not None
        and result.order_count is not None
    )
    return result
