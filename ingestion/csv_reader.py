"""Minimal CSV reading helpers built on the standard library.

Pandas is deliberately avoided here: the sample extracts are a few dozen
rows each, so plain ``csv.DictReader`` plus explicit type conversion is
easier to read, easier to test, and has no extra dependency to install.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path


class CsvReadError(Exception):
    """Raised when a CSV file cannot be read or is missing required columns."""


@dataclass(frozen=True)
class RawTable:
    """A CSV file loaded as a list of string-valued row dicts."""

    name: str
    path: Path
    rows: list[dict[str, str]]

    @property
    def row_count(self) -> int:
        return len(self.rows)


def read_csv(name: str, path: Path, required_columns: tuple[str, ...]) -> RawTable:
    """Read a CSV file and confirm all required columns are present.

    Values are kept as strings at this stage; type conversion happens in
    the validation layer where errors can be attributed to a specific row.
    """
    if not path.exists():
        raise CsvReadError(f"{name}: file not found at {path}")

    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        fieldnames = tuple(reader.fieldnames or ())
        missing = [col for col in required_columns if col not in fieldnames]
        if missing:
            raise CsvReadError(f"{name}: missing required column(s) {missing} in {path}")
        rows = list(reader)

    return RawTable(name=name, path=path, rows=rows)
