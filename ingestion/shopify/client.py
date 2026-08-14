"""Shopify GraphQL Admin API client.

POSTs to ``https://{store_domain}/admin/api/{api_version}/graphql.json``
with the access token in the ``X-Shopify-Access-Token`` header (never in
the URL, body, or logs). Standard library only (``urllib``), consistent
with ``ingestion/shopify_client.py``.

Retry policy: network errors (timeouts, connection failures) and HTTP
429/5xx responses are retried with exponential backoff, up to
``max_retries`` attempts; every other 4xx is a hard failure. Top-level
GraphQL ``errors`` are always a hard failure -- Shopify returns HTTP 200
with an ``errors`` array for query-level problems, so a 200 status alone
does not mean success.

The token used to build a :class:`ShopifyGraphQLConfig` is fetched
separately (see ``ingestion.shopify_client.fetch_access_token``, reused
by ``ingestion.shopify_pipeline``) -- this module only consumes a token,
it never fetches or stores one on disk.
"""

from __future__ import annotations

import json
import logging
import os
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ingestion.env import ENV_PATH, read_dotenv

logger = logging.getLogger(__name__)

DEFAULT_TIMEOUT_SECONDS = 30.0
DEFAULT_MAX_RETRIES = 5
DEFAULT_BACKOFF_BASE_SECONDS = 1.0
RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})

_REQUIRED_ENV_VARS = ("SHOPIFY_STORE_DOMAIN", "SHOPIFY_API_VERSION")
_OPTIONAL_ENV_DEFAULTS = {
    "SHOPIFY_GRAPHQL_TIMEOUT_SECONDS": str(DEFAULT_TIMEOUT_SECONDS),
    "SHOPIFY_GRAPHQL_MAX_RETRIES": str(DEFAULT_MAX_RETRIES),
    "SHOPIFY_GRAPHQL_BACKOFF_BASE_SECONDS": str(DEFAULT_BACKOFF_BASE_SECONDS),
}


class ShopifyGraphQLConfigError(Exception):
    """Raised when required Shopify GraphQL env vars are missing, empty, or invalid."""


class ShopifyGraphQLError(Exception):
    """Raised when a GraphQL request ultimately fails.

    Covers HTTP errors, exhausted retries, and top-level GraphQL
    ``errors``. Message text is built only from the response body/status
    and our own retry bookkeeping -- never from request headers -- so the
    access token can never leak into an exception message or log line.
    """


@dataclass(frozen=True)
class ShopifyGraphQLConfig:
    store_domain: str
    api_version: str
    access_token: str
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS
    max_retries: int = DEFAULT_MAX_RETRIES
    backoff_base_seconds: float = DEFAULT_BACKOFF_BASE_SECONDS

    @property
    def endpoint(self) -> str:
        return f"https://{self.store_domain}/admin/api/{self.api_version}/graphql.json"

    @classmethod
    def from_env(cls, *, access_token: str, env_path: Path | None = None) -> ShopifyGraphQLConfig:
        """Build config from process env / .env, plus a caller-supplied token.

        The token is deliberately a required keyword argument rather than
        read from env here: it's fetched once per run via
        ``ingestion.shopify_client.fetch_access_token`` and passed in, so
        this class stays a pure, side-effect-free config object that's
        trivial to construct directly in tests.
        """
        if not access_token or not access_token.strip():
            raise ShopifyGraphQLConfigError("access_token must not be empty")

        path = env_path if env_path is not None else ENV_PATH
        values = read_dotenv(path)
        relevant_keys = (*_REQUIRED_ENV_VARS, *_OPTIONAL_ENV_DEFAULTS)
        values.update({k: v for k, v in os.environ.items() if k in relevant_keys})

        missing = [k for k in _REQUIRED_ENV_VARS if not values.get(k)]
        if missing:
            raise ShopifyGraphQLConfigError(
                f"missing/empty Shopify GraphQL env var(s): {', '.join(missing)} "
                f"(checked process env and {path})"
            )

        api_version = values["SHOPIFY_API_VERSION"].strip()
        if api_version.lower() == "unstable":
            raise ShopifyGraphQLConfigError(
                "SHOPIFY_API_VERSION must be a stable, dated API version "
                "(e.g. 2026-04), not 'unstable'"
            )

        try:
            timeout_seconds = float(
                values.get("SHOPIFY_GRAPHQL_TIMEOUT_SECONDS")
                or _OPTIONAL_ENV_DEFAULTS["SHOPIFY_GRAPHQL_TIMEOUT_SECONDS"]
            )
            max_retries = int(
                values.get("SHOPIFY_GRAPHQL_MAX_RETRIES")
                or _OPTIONAL_ENV_DEFAULTS["SHOPIFY_GRAPHQL_MAX_RETRIES"]
            )
            backoff_base_seconds = float(
                values.get("SHOPIFY_GRAPHQL_BACKOFF_BASE_SECONDS")
                or _OPTIONAL_ENV_DEFAULTS["SHOPIFY_GRAPHQL_BACKOFF_BASE_SECONDS"]
            )
        except ValueError as exc:
            raise ShopifyGraphQLConfigError(
                f"invalid numeric Shopify GraphQL env var: {exc}"
            ) from exc

        return cls(
            store_domain=values["SHOPIFY_STORE_DOMAIN"].strip(),
            api_version=api_version,
            access_token=access_token,
            timeout_seconds=timeout_seconds,
            max_retries=max_retries,
            backoff_base_seconds=backoff_base_seconds,
        )


class ShopifyGraphQLClient:
    """Executes GraphQL queries against the Shopify Admin API with retries."""

    def __init__(self, config: ShopifyGraphQLConfig, *, sleep: Any = None) -> None:
        self._config = config
        if sleep is None:
            import time as _time

            sleep = _time.sleep
        self._sleep = sleep  # injectable so retry tests never actually wait

    @property
    def store_domain(self) -> str:
        return self._config.store_domain

    def execute(self, query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
        """Run one GraphQL request, retrying transient failures. Returns the ``data`` object."""
        body = json.dumps({"query": query, "variables": variables or {}}).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "X-Shopify-Access-Token": self._config.access_token,
        }

        last_error = "unknown error"
        for attempt in range(1, self._config.max_retries + 1):
            try:
                status, response_body = self._send(body, headers)
            except TimeoutError as exc:
                last_error = f"timeout after {self._config.timeout_seconds}s: {exc}"
                logger.warning(
                    "Shopify GraphQL request timed out (attempt %s/%s)",
                    attempt,
                    self._config.max_retries,
                )
                self._backoff_before_retry(attempt)
                continue
            except OSError as exc:
                last_error = f"network error: {exc}"
                logger.warning(
                    "Shopify GraphQL request failed with a network error (attempt %s/%s): %s",
                    attempt,
                    self._config.max_retries,
                    exc,
                )
                self._backoff_before_retry(attempt)
                continue

            if status in RETRYABLE_STATUS_CODES:
                last_error = f"HTTP {status}"
                logger.warning(
                    "Shopify GraphQL request got HTTP %s (attempt %s/%s), retrying",
                    status,
                    attempt,
                    self._config.max_retries,
                )
                self._backoff_before_retry(attempt)
                continue

            if status >= 400:
                raise ShopifyGraphQLError(
                    f"Shopify GraphQL request failed: HTTP {status}: "
                    f"{_safe_body_excerpt(response_body)}"
                )

            return self._parse_response(response_body)

        raise ShopifyGraphQLError(
            f"Shopify GraphQL request failed after {self._config.max_retries} "
            f"attempt(s): {last_error}"
        )

    def _send(self, body: bytes, headers: dict[str, str]) -> tuple[int, bytes]:
        req = urllib.request.Request(
            self._config.endpoint, data=body, headers=headers, method="POST"
        )
        try:
            with urllib.request.urlopen(
                req, timeout=self._config.timeout_seconds
            ) as resp:  # noqa: S310
                return resp.status, resp.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()
        except urllib.error.URLError as exc:
            if isinstance(exc.reason, TimeoutError):
                raise TimeoutError(str(exc.reason)) from exc
            raise OSError(str(exc.reason)) from exc

    def _backoff_before_retry(self, attempt: int) -> None:
        if attempt >= self._config.max_retries:
            return  # final attempt already failed -- caller raises next
        delay = self._config.backoff_base_seconds * (2 ** (attempt - 1))
        self._sleep(delay)

    @staticmethod
    def _parse_response(response_body: bytes) -> dict[str, Any]:
        try:
            data = json.loads(response_body)
        except json.JSONDecodeError as exc:
            raise ShopifyGraphQLError(
                f"Shopify GraphQL response was not valid JSON: {exc}"
            ) from exc

        errors = data.get("errors")
        if errors:
            raise ShopifyGraphQLError(
                f"Shopify GraphQL returned error(s): {_summarise_errors(errors)}"
            )

        cost = data.get("extensions", {}).get("cost")
        if cost:
            # Cost/throttle inspection only -- never logs the query body or token.
            logger.debug("Shopify GraphQL query cost: %s", cost)

        if "data" not in data:
            raise ShopifyGraphQLError("Shopify GraphQL response missing 'data'")

        return data["data"]


def _summarise_errors(errors: Any) -> str:
    if isinstance(errors, list):
        messages = [str(e.get("message", e)) if isinstance(e, dict) else str(e) for e in errors]
        return "; ".join(messages)[:500]
    return str(errors)[:500]


def _safe_body_excerpt(body: bytes) -> str:
    return body.decode(errors="replace")[:300]
