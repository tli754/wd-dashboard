from __future__ import annotations

from pathlib import Path

from ingestion.config import SAMPLE_DATA_DIR
from ingestion.pipeline import run_pipeline


def test_end_to_end_pipeline_on_sample_data_succeeds(tmp_path: Path) -> None:
    result = run_pipeline(input_dir=SAMPLE_DATA_DIR, output_dir=tmp_path)

    assert result.success, result.issues
    assert result.output_row_counts == {
        "customers": 20,
        "products": 15,
        "orders": 40,
        "order_items": 60,
    }

    for name in ("customers", "products", "orders", "order_items"):
        assert (tmp_path / f"{name}.csv").exists()


def test_pipeline_fails_on_missing_source_file(tmp_path: Path) -> None:
    # An empty input directory means every source file is "not found".
    result = run_pipeline(input_dir=tmp_path, output_dir=tmp_path / "out")

    assert not result.success
    assert any("file not found" in i.message for i in result.issues)


def test_pipeline_reports_broken_foreign_key(tmp_path: Path) -> None:
    input_dir = tmp_path / "in"
    input_dir.mkdir()

    (input_dir / "customers.csv").write_text(
        "customer_id,first_name,last_name,email,city,region,created_at\n"
        "C001,Ana,Reid,ana@example.co.nz,Auckland,Auckland,2026-01-01\n"
    )
    (input_dir / "products.csv").write_text(
        "product_id,sku,product_name,category,unit_cost,unit_price,created_at\n"
        "P001,WD-001,Test Product,Accessories,5.00,10.00,2026-01-01\n"
    )
    (input_dir / "orders.csv").write_text(
        "order_id,customer_id,order_date,order_status,shipping_amount,discount_amount,order_total\n"
        "ORD001,C999,2026-02-01,completed,0.00,0.00,10.00\n"  # C999 does not exist
    )
    (input_dir / "order_items.csv").write_text(
        "order_item_id,order_id,product_id,quantity,unit_price,line_discount,line_total\n"
        "OI001,ORD001,P001,1,10.00,0.00,10.00\n"
    )

    result = run_pipeline(input_dir=input_dir, output_dir=tmp_path / "out")

    assert not result.success
    assert any("unknown customer_id=C999" in i.message for i in result.issues)
    # The order_item referencing the rejected order is also rejected.
    assert any("unknown order_id=ORD001" in i.message for i in result.issues)
