"""WD Dashboard ingestion package.

Small, dependency-light pipeline that reads the sample CSV extracts,
validates them, and writes cleaned copies to data/processed/.
"""

from ingestion.pipeline import run_pipeline

__all__ = ["run_pipeline"]
