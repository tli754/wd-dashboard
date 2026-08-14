"""Snowflake connectivity check (future warehouse-load stage).

Wraps ``snowflake-connector-python`` just enough to prove the credentials
in ``.env`` work: connect, then run a query that echoes back the session
context (version/role/warehouse/database/schema). Unlike
``ingestion/shopify_client.py``, hand-rolling the Snowflake wire protocol
over stdlib ``urllib`` isn't practical, so this one dependency (the
optional ``snowflake`` extra -- ``pip install -e ".[snowflake]"``) is
worth it.

Not wired into ``run_pipeline`` yet -- see ``load_snowflake_raw`` in
``dags/wd_ecommerce_pipeline.py``, still a placeholder. Used today by
``scripts/test_snowflake_connection.py`` to confirm the credentials in
``.env`` actually work.

Credentials are read from environment variables, falling back to a local
``.env`` file (see ``.env.example``):
SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD, SNOWFLAKE_ROLE,
SNOWFLAKE_WAREHOUSE, SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from ingestion.env import ENV_PATH, read_dotenv

REQUIRED_ENV_VARS: tuple[str, ...] = (
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_USER",
    "SNOWFLAKE_PASSWORD",
    "SNOWFLAKE_ROLE",
    "SNOWFLAKE_WAREHOUSE",
    "SNOWFLAKE_DATABASE",
    "SNOWFLAKE_SCHEMA",
)

_CONTEXT_QUERY = (
    "SELECT CURRENT_VERSION(), CURRENT_ROLE(), CURRENT_WAREHOUSE(), "
    "CURRENT_DATABASE(), CURRENT_SCHEMA()"
)


class SnowflakeConfigError(Exception):
    """Raised when required Snowflake env vars are missing or empty."""


@dataclass(frozen=True)
class SnowflakeConfig:
    account: str
    user: str
    password: str
    role: str
    warehouse: str
    database: str
    schema: str

    @classmethod
    def from_env(cls, env_path: Path | None = None) -> SnowflakeConfig:
        """Build config from process env, falling back to a local .env file.

        ``env_path`` defaults to the module-level ``ENV_PATH`` -- resolved
        here rather than bound as a parameter default, so tests can
        monkeypatch ``ENV_PATH`` and have it take effect.
        """
        path = env_path if env_path is not None else ENV_PATH
        values = read_dotenv(path)
        values.update({k: v for k, v in os.environ.items() if k in REQUIRED_ENV_VARS})

        missing = [k for k in REQUIRED_ENV_VARS if not values.get(k)]
        if missing:
            raise SnowflakeConfigError(
                f"missing/empty Snowflake env var(s): {', '.join(missing)} "
                f"(checked process env and {path})"
            )

        return cls(
            account=values["SNOWFLAKE_ACCOUNT"],
            user=values["SNOWFLAKE_USER"],
            password=values["SNOWFLAKE_PASSWORD"],
            role=values["SNOWFLAKE_ROLE"],
            warehouse=values["SNOWFLAKE_WAREHOUSE"],
            database=values["SNOWFLAKE_DATABASE"],
            schema=values["SNOWFLAKE_SCHEMA"],
        )


def connect(config: SnowflakeConfig):
    """Thin wrapper around snowflake.connector.connect, isolated for mocking.

    Imported lazily so the rest of ingestion/ keeps working without the
    optional `snowflake` extra installed. Public (not `_connect`) so
    ingestion.snowflake.connection can reuse it for the Shopify loading
    pipeline instead of duplicating connection setup.
    """
    import snowflake.connector

    return snowflake.connector.connect(
        account=config.account,
        user=config.user,
        password=config.password,
        role=config.role,
        warehouse=config.warehouse,
        database=config.database,
        schema=config.schema,
    )


@dataclass
class ConnectionCheck:
    ok: bool
    version: str | None = None
    role: str | None = None
    warehouse: str | None = None
    database: str | None = None
    schema: str | None = None
    errors: list[str] = field(default_factory=list)

    def summary_lines(self) -> list[str]:
        lines = ["Snowflake connection check", "=" * 27]
        if self.ok:
            lines.append(f"version   : {self.version}")
            lines.append(f"role      : {self.role}")
            lines.append(f"warehouse : {self.warehouse}")
            lines.append(f"database  : {self.database}")
            lines.append(f"schema    : {self.schema}")
        if self.errors:
            lines.append("")
            lines.extend(f"  - {err}" for err in self.errors)
        lines.append("")
        lines.append("RESULT: " + ("PASSED" if self.ok else "FAILED"))
        return lines

    def print_summary(self) -> None:
        print("\n".join(self.summary_lines()))


def check_connection(config: SnowflakeConfig | None = None) -> ConnectionCheck:
    """Connect and run a context-confirming query.

    Never raises -- failures are collected on the returned ConnectionCheck,
    matching the shape of ingestion.shopify_client.check_connection.
    """
    result = ConnectionCheck(ok=False)
    try:
        config = config or SnowflakeConfig.from_env()
    except SnowflakeConfigError as exc:
        result.errors.append(str(exc))
        return result

    try:
        conn = connect(config)
    except Exception as exc:  # snowflake.connector raises its own broad hierarchy
        result.errors.append(f"connection failed: {exc}")
        return result

    try:
        cursor = conn.cursor()
        try:
            cursor.execute(_CONTEXT_QUERY)
            row = cursor.fetchone()
        finally:
            cursor.close()
    except Exception as exc:
        result.errors.append(f"query failed: {exc}")
        return result
    finally:
        conn.close()

    if row is None:
        result.errors.append("context query returned no rows")
        return result

    result.version, result.role, result.warehouse, result.database, result.schema = row
    result.ok = True
    return result
