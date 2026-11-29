import pytest

from antfly import project_table_rows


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
        document="invoice", artifact="units", header_row=0, columns={"sku": (0, str), "quantity": ("Qty", int)}
    )
    records = dict(project_table_rows(unit, **options))
    assert len(records) == 2
    assert records == dict(project_table_rows(unit, **options))
    for row, record in zip((6, 200), records.values(), strict=True):
        assert record == {
            "sku": "0012",
            "quantity": 4,
            "source": {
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
