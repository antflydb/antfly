import pytest

from antfly import TableColumn, project_table_rows


def test_position_and_label_mapping_preserves_identity_and_sparse_source():
    unit = {
        "unit_id": "sheet:000001",
        "source_path": "Inventory",
        "tables": [
            {
                "id": 0,
                "columns": 3,
                "cells": [{"row": 0, "column": i, "text": name} for i, name in enumerate(("SKU", "", "Qty"))]
                + [{"row": r, "column": c, "text": text} for r in (6, 200) for c, text in ((0, "0012"), (2, "4"))],
            }
        ],
    }
    options = dict(
        source_table="accounts",
        document="invoice",
        artifact="units",
        header_row=0,
        columns={"sku": (0, str), "quantity": ("Qty", int)},
    )
    records = dict(project_table_rows(unit, **options))
    assert len(records) == 2
    assert records == dict(project_table_rows(unit, **options))
    for row, record in zip((6, 200), records.values(), strict=True):
        assert record == {
            "sku": "0012",
            "quantity": 4,
            "source": {
                "source_table": "accounts",
                "document": "invoice",
                "artifact": "units",
                "unit": "sheet:000001",
                "table": 0,
                "row": row,
                "source_path": "Inventory",
            },
        }
    unit["tables"][0]["cells"][1]["text"] = "Qty"
    with pytest.raises(ValueError, match="ambiguous"):
        list(project_table_rows(unit, **options))


def test_project_native_false_percentage_and_missing_formula_cache():
    unit = {
        "unit_id": "sheet:000001",
        "tables": [
            {
                "id": 0,
                "columns": 4,
                "cells": [
                    {"row": 0, "column": 0, "text": "0012", "value": 12},
                    {"row": 0, "column": 1, "text": "FALSE", "value": False},
                    {"row": 0, "column": 2, "text": "10%", "value": 0.1},
                    {"row": 0, "column": 3, "text": "", "formula": "A1*2"},
                ],
            }
        ],
    }

    def project(table, columns):
        return next(project_table_rows(unit, source_table=table, document="same", artifact="units", columns=columns))

    columns = {"sku": TableColumn(0), "active": TableColumn(1, source="value"), "rate": TableColumn(2, source="value")}
    key, record = project("tenant_a", columns)
    assert record["sku"] == "0012" and record["active"] is False and record["rate"] == 0.1
    other_key, other_record = project("tenant_b", columns)
    assert key != other_key
    assert other_record["source"]["source_table"] == "tenant_b"
    with pytest.raises(ValueError, match="missing 'value' at row 0, column 3"):
        project("tenant_a", {"uncached": TableColumn(3, source="value")})


def test_projection_identifies_unit_without_a_grid():
    unit = {"unit_id": "document:000001", "tables": [], "findings": ["csv_cell_limit_exceeded"]}
    with pytest.raises(ValueError, match="unit 'document:000001' has no table with id 0"):
        list(
            project_table_rows(
                unit, source_table="files", document="stock", artifact="units", columns={"sku": TableColumn(0)}
            )
        )
