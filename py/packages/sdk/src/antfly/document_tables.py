"""Map a document unit's extracted cells into records for AntflyClient.batch."""

import hashlib
import json
from collections.abc import Callable, Iterator, Mapping
from typing import Any


def project_table_rows(
    unit: Mapping[str, Any],
    *,
    document: str,
    artifact: str,
    columns: Mapping[str, tuple[int | str, Callable[[str], Any]]],
    table_id: int = 0,
    header_row: int | None = None,
    source_field: str | None = "source",
    first_row: int | None = None,
    last_row: int | None = None,
) -> Iterator[tuple[str, dict[str, Any]]]:
    """Yield stable keys and mapped records from one unit and table.

    Select columns by zero-based position or a unique label in header_row.
    Row bounds are inclusive. Missing cells omit the field, while explicit
    empty cells pass an empty string to the converter. Only populated source
    rows are visited, even for a sparse worksheet. Use source_field=None for
    closed destination schemas that have no provenance field.
    """
    if not columns or source_field in columns:
        raise ValueError("provide column mappings with distinct destination and source fields")
    if any(v is not None and v < 0 for v in (first_row, last_row, header_row)):
        raise ValueError("row positions must be nonnegative")
    if first_row is not None and last_row is not None and first_row > last_row:
        raise ValueError("invalid row range")
    (table,) = (t for t in unit["tables"] if t["id"] == table_id)
    rows: dict[int, dict[int, str]] = {}
    for cell in table["cells"]:
        row = rows.setdefault(cell["row"], {})
        if cell["column"] in row:
            raise ValueError("overlapping cell coordinates")
        row[cell["column"]] = cell["text"]
    labels = rows.get(header_row, {}) if header_row is not None else {}
    resolved = {}
    for field, (column, convert) in columns.items():
        if isinstance(column, str):
            matches = [index for index, label in labels.items() if label == column]
            if len(matches) != 1:
                raise ValueError(f"select ambiguous or missing header {column!r} by column position")
            column = matches[0]
        if not 0 <= column < table["columns"]:
            raise ValueError(f"column {column} is outside the table")
        resolved[field] = (column, convert)
    start = first_row if first_row is not None else 0 if header_row is None else header_row + 1
    for row_index, row in sorted(rows.items()):
        if row_index < start or row_index == header_row or (last_row is not None and row_index > last_row):
            continue
        record = {}
        for field, (index, convert) in resolved.items():
            if index in row:
                try:
                    record[field] = convert(row[index])
                except (TypeError, ValueError) as error:
                    raise ValueError(f"cannot convert row {row_index}, column {index} to {field!r}") from error
        if not record:
            continue
        identity = [document, artifact, unit["unit_id"], table_id, row_index]
        key = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
        if source_field is not None:
            record[source_field] = dict(zip(("document", "artifact", "unit", "table", "row"), identity, strict=True))
            if unit.get("source_path") is not None:
                record[source_field]["source_path"] = unit["source_path"]
        yield key, record
