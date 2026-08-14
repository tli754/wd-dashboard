#!/usr/bin/env python3
"""Check that the Snowflake credentials in .env actually work.

Usage (from the repository root):

    pip install -e ".[snowflake]"   # once, for the snowflake-connector-python extra
    python scripts/test_snowflake_connection.py

Connects using SNOWFLAKE_ACCOUNT/USER/PASSWORD/ROLE/WAREHOUSE/DATABASE/
SCHEMA and runs a query that echoes back the session context. Prints a
summary and exits 1 if anything failed.
"""

from __future__ import annotations

import sys
from pathlib import Path

# Allow running as `python scripts/test_snowflake_connection.py` without
# installing the package first.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingestion.snowflake_client import check_connection  # noqa: E402


def main() -> int:
    result = check_connection()
    result.print_summary()
    return 0 if result.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
