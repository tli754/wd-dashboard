"""Tiny .env file reader shared by the future API/warehouse source clients.

Standard library only -- python-dotenv isn't a project dependency, and a
handful of KEY=VALUE lines don't need one. Does not mutate ``os.environ``;
callers merge the result with process env themselves (see
``ingestion.shopify_client.ShopifyConfig.from_env`` and
``ingestion.snowflake_client.SnowflakeConfig.from_env``).
"""

from __future__ import annotations

from pathlib import Path

REPO_ROOT: Path = Path(__file__).resolve().parent.parent
ENV_PATH: Path = REPO_ROOT / ".env"


def read_dotenv(path: Path) -> dict[str, str]:
    if not path.exists():
        return {}
    values: dict[str, str] = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values
