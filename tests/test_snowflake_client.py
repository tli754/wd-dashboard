from __future__ import annotations

from pathlib import Path

import pytest

from ingestion import snowflake_client as sfc

ENV_VARS = (
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_USER",
    "SNOWFLAKE_PASSWORD",
    "SNOWFLAKE_ROLE",
    "SNOWFLAKE_WAREHOUSE",
    "SNOWFLAKE_DATABASE",
    "SNOWFLAKE_SCHEMA",
)


@pytest.fixture(autouse=True)
def _clear_snowflake_env(monkeypatch: pytest.MonkeyPatch) -> None:
    # Isolate tests from any real .env / process env on the machine running them.
    for var in ENV_VARS:
        monkeypatch.delenv(var, raising=False)


def _write_dotenv(path: Path, values: dict[str, str]) -> None:
    path.write_text("\n".join(f"{k}={v}" for k, v in values.items()) + "\n")


def _config() -> sfc.SnowflakeConfig:
    return sfc.SnowflakeConfig(
        account="ab12345",
        user="wd_svc",
        password="hunter2",
        role="WD_LOADER",
        warehouse="WD_WH",
        database="WD_ANALYTICS",
        schema="RAW",
    )


def _all_env_values() -> dict[str, str]:
    return {
        "SNOWFLAKE_ACCOUNT": "ab12345",
        "SNOWFLAKE_USER": "wd_svc",
        "SNOWFLAKE_PASSWORD": "hunter2",
        "SNOWFLAKE_ROLE": "WD_LOADER",
        "SNOWFLAKE_WAREHOUSE": "WD_WH",
        "SNOWFLAKE_DATABASE": "WD_ANALYTICS",
        "SNOWFLAKE_SCHEMA": "RAW",
    }


# --- SnowflakeConfig.from_env -------------------------------------------


def test_from_env_reads_dotenv_file(tmp_path: Path) -> None:
    env_path = tmp_path / ".env"
    _write_dotenv(env_path, _all_env_values())

    config = sfc.SnowflakeConfig.from_env(env_path)

    assert config.account == "ab12345"
    assert config.schema == "RAW"


def test_from_env_process_env_overrides_dotenv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env_path = tmp_path / ".env"
    _write_dotenv(env_path, _all_env_values())
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "from-process-env")

    config = sfc.SnowflakeConfig.from_env(env_path)

    assert config.account == "from-process-env"


def test_from_env_missing_vars_raises(tmp_path: Path) -> None:
    env_path = tmp_path / ".env"
    _write_dotenv(env_path, {"SNOWFLAKE_ACCOUNT": "ab12345"})

    with pytest.raises(sfc.SnowflakeConfigError, match="SNOWFLAKE_PASSWORD"):
        sfc.SnowflakeConfig.from_env(env_path)


def test_from_env_no_file_and_no_process_env_raises(tmp_path: Path) -> None:
    with pytest.raises(sfc.SnowflakeConfigError):
        sfc.SnowflakeConfig.from_env(tmp_path / "does_not_exist.env")


# --- check_connection ---------------------------------------------------


class _FakeCursor:
    def __init__(self, row: tuple | None) -> None:
        self._row = row
        self.closed = False
        self.executed: str | None = None

    def execute(self, query: str) -> None:
        self.executed = query

    def fetchone(self) -> tuple | None:
        return self._row

    def close(self) -> None:
        self.closed = True


class _FakeConnection:
    def __init__(self, row: tuple | None) -> None:
        self._cursor = _FakeCursor(row)
        self.closed = False

    def cursor(self) -> _FakeCursor:
        return self._cursor

    def close(self) -> None:
        self.closed = True


def test_check_connection_all_ok(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_conn = _FakeConnection(("8.20.1", "WD_LOADER", "WD_WH", "WD_ANALYTICS", "RAW"))
    monkeypatch.setattr(sfc, "_connect", lambda config: fake_conn)

    result = sfc.check_connection(_config())

    assert result.ok is True
    assert result.version == "8.20.1"
    assert result.role == "WD_LOADER"
    assert result.warehouse == "WD_WH"
    assert result.database == "WD_ANALYTICS"
    assert result.schema == "RAW"
    assert result.errors == []
    assert fake_conn._cursor.closed is True
    assert fake_conn.closed is True


def test_check_connection_connect_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    def _boom(config):
        raise Exception("Incorrect username or password was specified")

    monkeypatch.setattr(sfc, "_connect", _boom)

    result = sfc.check_connection(_config())

    assert result.ok is False
    assert any("Incorrect username or password" in err for err in result.errors)


def test_check_connection_query_failure_still_closes_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _BoomCursor(_FakeCursor):
        def execute(self, query: str) -> None:
            raise Exception("SQL compilation error")

    class _BoomConn(_FakeConnection):
        def cursor(self) -> _BoomCursor:
            self._cursor = _BoomCursor(None)
            return self._cursor

    fake_conn = _BoomConn(None)
    monkeypatch.setattr(sfc, "_connect", lambda config: fake_conn)

    result = sfc.check_connection(_config())

    assert result.ok is False
    assert any("SQL compilation error" in err for err in result.errors)
    assert fake_conn.closed is True


def test_check_connection_no_rows_reports_error(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_conn = _FakeConnection(None)
    monkeypatch.setattr(sfc, "_connect", lambda config: fake_conn)

    result = sfc.check_connection(_config())

    assert result.ok is False
    assert any("no rows" in err for err in result.errors)


def test_check_connection_missing_config_reports_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # No process env vars set (autouse fixture clears them) and no .env file
    # at this path, so SnowflakeConfig.from_env should fail before connecting.
    monkeypatch.setattr(sfc, "ENV_PATH", tmp_path / "missing.env")

    result = sfc.check_connection()

    assert result.ok is False
    assert any("SNOWFLAKE_ACCOUNT" in err for err in result.errors)
