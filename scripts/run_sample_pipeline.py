#!/usr/bin/env python3
"""Run the local sample-data ingestion pipeline.

Usage (from the repository root):

    python scripts/run_sample_pipeline.py

Reads data/sample/*.csv, validates and cross-references them, writes the
clean results to data/processed/, and prints a validation summary. Exits
with status 1 if any validation issue was found.
"""

from __future__ import annotations

import sys
from pathlib import Path

# Allow running as `python scripts/run_sample_pipeline.py` without installing
# the package first.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingestion.pipeline import run_pipeline  # noqa: E402


def main() -> int:
    result = run_pipeline()
    result.print_summary()
    return 0 if result.success else 1


if __name__ == "__main__":
    raise SystemExit(main())
