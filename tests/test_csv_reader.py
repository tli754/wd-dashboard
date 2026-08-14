from __future__ import annotations

from pathlib import Path

import pytest

from ingestion.csv_reader import CsvReadError, read_csv


def _write_csv(path: Path, header: str, rows: list[str]) -> None:
    path.write_text(header + "\n" + "\n".join(rows) + "\n")


def test_read_csv_reads_valid_file(tmp_path: Path) -> None:
    path = tmp_path / "customers.csv"
    _write_csv(
        path,
        "customer_id,first_name,last_name,email,city,region,created_at",
        ["C001,Ana,Reid,ana@example.co.nz,Auckland,Auckland,2026-01-01"],
    )

    table = read_csv(
        "customers",
        path,
        required_columns=(
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "city",
            "region",
            "created_at",
        ),
    )

    assert table.row_count == 1
    assert table.rows[0]["customer_id"] == "C001"


def test_read_csv_missing_required_column_raises(tmp_path: Path) -> None:
    path = tmp_path / "customers.csv"
    _write_csv(
        path,
        "customer_id,first_name",  # missing most required columns
        ["C001,Ana"],
    )

    with pytest.raises(CsvReadError, match="missing required column"):
        read_csv(
            "customers",
            path,
            required_columns=("customer_id", "first_name", "last_name", "email"),
        )


def test_read_csv_missing_file_raises(tmp_path: Path) -> None:
    with pytest.raises(CsvReadError, match="file not found"):
        read_csv("customers", tmp_path / "does_not_exist.csv", required_columns=("customer_id",))
