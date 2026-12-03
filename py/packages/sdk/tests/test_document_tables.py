from unittest.mock import Mock

import pytest

from antfly import AntflyClient, TableColumn, project_table_rows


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

    def project():
        return dict(
            project_table_rows(
                unit,
                source_table="accounts",
                document="invoice",
                artifact="units",
                header_row=0,
                columns={"sku": (0, str), "quantity": ("Qty", int)},
            )
        )

    records = project()
    assert len(records) == 2
    assert records == project()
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
        project()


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


@pytest.mark.parametrize("grid", [{}, {"tables": []}, {"tables": None}])
def test_projection_identifies_unit_without_a_grid(grid):
    unit = {"unit_id": "document:000001", **grid, "findings": ["csv_cell_limit_exceeded"]}
    with pytest.raises(ValueError, match="unit 'document:000001' has no table with id 0"):
        list(
            project_table_rows(
                unit, source_table="files", document="stock", artifact="units", columns={"sku": TableColumn(0)}
            )
        )


def test_document_units_selects_named_artifact_across_ordered_pages(monkeypatch):
    client = AntflyClient("http://localhost")

    def page(*items):
        hits = [
            {"_source": {"unit_id": key}, "_sort": [str(key)], "hierarchy": {"artifact": {"name": artifact}}}
            for key, artifact in items
        ]
        return Mock(to_dict=lambda: {"responses": [{"status": 200, "hits": {"hits": hits}}]})

    query = Mock(side_effect=[page((1, "units"), (2, "other")), page((3, "units"))])
    monkeypatch.setattr(client, "query", query)
    manifest = Mock(
        side_effect=[
            {"generation": 1, "merge_status": "converged"},
            {"generation": 2, "merge_status": "converged"},
        ]
    )
    monkeypatch.setattr(client, "get_document_artifact", manifest)
    monkeypatch.setattr("antfly.client.time.sleep", lambda _: None)
    assert list(
        client.document_units(
            "files", "book", artifact="units", fields=["unit_id"], page_size=2, wait_timeout=5, after_generation=1
        )
    ) == [
        {"unit_id": 1},
        {"unit_id": 3},
    ]
    assert manifest.call_count == 2
    first, second = query.call_args_list
    assert first.kwargs["search_after"] is None and second.kwargs["search_after"] == ["2"]
    assert first.kwargs["fields"] == ["unit_id"]
    assert first.kwargs["order_by"] == [{"field": "_hierarchy.position"}]


def test_document_units_reports_missing_or_failed_publication(monkeypatch):
    from antfly.exceptions import AntflyException, AntflyNotFoundError

    client = AntflyClient("http://localhost")
    manifest = Mock(
        side_effect=[AntflyNotFoundError(404, "pending"), {"generation": 2, "last_error_code": "bad_workbook"}]
    )
    monkeypatch.setattr(client, "get_document_artifact", manifest)
    with pytest.raises(TimeoutError):
        list(client.document_units("files", "book", artifact="units", wait_timeout=0))
    with pytest.raises(AntflyException, match="bad_workbook"):
        list(client.document_units("files", "book", artifact="units", wait_timeout=0))


def test_named_worksheets_keep_independent_keys_and_current_provenance_after_swap():
    def project(name, ordinal):
        unit = {
            "unit_id": f"sheet:{ordinal:06d}",
            "source_path": name,
            "tables": [{"id": 0, "columns": 1, "cells": [{"row": 1, "column": 0, "text": name}]}],
        }
        return dict(
            project_table_rows(
                unit,
                source_table="files",
                document="book",
                artifact="units",
                columns={"item": TableColumn(0)},
                unit_key=name,
            )
        )

    initial = [project("East", 1), project("West", 2)]
    destination = initial[0] | initial[1]
    for old, new in zip(initial, [project("East", 2), project("West", 1)], strict=True):
        destination.update(new)
        for key in old.keys() - new.keys():
            del destination[key]
    assert {row["item"]: row["source"]["unit"] for row in destination.values()} == {
        "East": "sheet:000002",
        "West": "sheet:000001",
    }


def test_expected_source_accepts_reuse_and_fences_first_page(monkeypatch):
    from antfly.exceptions import AntflyResponseError

    client = AntflyClient("http://localhost")
    old = {"generation": 1, "merge_status": "converged", "source_url": "old"}
    current = {**old, "source_url": "current", "generation": 2}
    page = Mock(to_dict=lambda: {"responses": [{"status": 200, "hits": {"hits": []}}]})
    monkeypatch.setattr(client, "query", Mock(return_value=page))
    monkeypatch.setattr("antfly.client.time.sleep", lambda _: None)
    manifest = Mock(side_effect=[old, current, current, current, current, current, old])
    monkeypatch.setattr(client, "get_document_artifact", manifest)
    for timeout in [1, 0]:
        assert (
            list(
                client.document_units(
                    "files", "book", artifact="units", expected_source_url="current", wait_timeout=timeout
                )
            )
            == []
        )
    with pytest.raises(AntflyResponseError, match="Source changed"):
        list(client.document_units("files", "book", artifact="units", expected_source_url="current", wait_timeout=0))
