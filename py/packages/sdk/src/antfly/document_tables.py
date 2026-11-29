"""Map a document unit's extracted cells into records for AntflyClient.batch."""

import hashlib
import json
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from typing import Any, Literal


@dataclass(frozen=True)
class TableColumn:
    """Select a cell's displayed text or native value, with optional conversion."""

    column: int | str
    source: Literal["text", "value"] = "text"
    convert: Callable[[Any], Any] | None = None


def project_table_rows(
    unit: Mapping[str, Any],
    *,
    source_table: str,
    document: str,
    artifact: str,
    columns: Mapping[str, TableColumn | tuple[int | str, Callable[[str], Any]]],
    table_id: int = 0,
    unit_key: str | None = None,
    header_row: int | None = None,
    source_field: str | None = "source",
    first_row: int | None = None,
    last_row: int | None = None,
) -> Iterator[tuple[str, dict[str, Any]]]:
    """Yield stable keys and mapped records from one unit and table.

    Select columns by zero-based position or a unique label in header_row.
    Row bounds are inclusive. Missing cells omit the field, while explicit
    empty text is preserved. A (column, converter) pair selects displayed text.
    TableColumn(source="value") requires a native scalar on each selected
    cell and preserves its type unless a converter is supplied. Only populated
    source rows are visited, even for a sparse worksheet. Use source_field=None for
    closed destination schemas that have no provenance field. Keys use unit_id by
    default. For independently imported worksheets, pass a unique stable unit_key
    such as the sheet name. Provenance always records the current unit_id.
    """
    if not source_table:
        raise ValueError("source_table is required for row identity")
    if unit_key == "":
        raise ValueError("unit_key must be nonempty")
    if not columns or source_field in columns:
        raise ValueError("provide column mappings with distinct destination and source fields")
    if any(v is not None and v < 0 for v in (first_row, last_row, header_row)):
        raise ValueError("row positions must be nonnegative")
    if first_row is not None and last_row is not None and first_row > last_row:
        raise ValueError("invalid row range")
    table = next((t for t in (unit.get("tables") or ()) if t["id"] == table_id), None)
    if table is None:
        raise ValueError(f"unit {unit['unit_id']!r} has no table with id {table_id}")
    rows: dict[int, dict[int, Mapping[str, Any]]] = {}
    for cell in table["cells"]:
        row = rows.setdefault(cell["row"], {})
        if cell["column"] in row:
            raise ValueError("overlapping cell coordinates")
        row[cell["column"]] = cell
    labels = rows.get(header_row, {}) if header_row is not None else {}
    resolved = {}
    for field, mapping in columns.items():
        if isinstance(mapping, tuple):
            mapping = TableColumn(mapping[0], convert=mapping[1])
        if mapping.source not in ("text", "value"):
            raise ValueError(f"unknown cell source {mapping.source!r}")
        column = mapping.column
        if isinstance(column, str):
            matches = [index for index, label in labels.items() if label["text"] == column]
            if len(matches) != 1:
                raise ValueError(f"select ambiguous or missing header {column!r} by column position")
            column = matches[0]
        if not 0 <= column < table["columns"]:
            raise ValueError(f"column {column} is outside the table")
        resolved[field] = (column, mapping)
    start = first_row if first_row is not None else 0 if header_row is None else header_row + 1
    for row_index, row in sorted(rows.items()):
        if row_index < start or row_index == header_row or (last_row is not None and row_index > last_row):
            continue
        record = {}
        for field, (index, mapping) in resolved.items():
            if index in row:
                cell = row[index]
                if mapping.source not in cell:
                    raise ValueError(f"missing {mapping.source!r} at row {row_index}, column {index} for {field!r}")
                value = cell[mapping.source]
                try:
                    record[field] = value if mapping.convert is None else mapping.convert(value)
                except (TypeError, ValueError) as error:
                    raise ValueError(f"cannot convert row {row_index}, column {index} to {field!r}") from error
        if not record:
            continue
        identity = [source_table, document, artifact, unit["unit_id"], table_id, row_index]
        # A tagged name cannot collide with an ordinal unit ID in the legacy key space.
        key_parts = (
            identity
            if unit_key is None
            else [source_table, document, artifact, {"unit_key": unit_key}, table_id, row_index]
        )
        key = hashlib.sha256(json.dumps(key_parts, separators=(",", ":")).encode()).hexdigest()
        if source_field is not None:
            record[source_field] = dict(
                zip(("source_table", "document", "artifact", "unit", "table", "row"), identity, strict=True)
            )
            if unit.get("source_path") is not None:
                record[source_field]["source_path"] = unit["source_path"]
        yield key, record
