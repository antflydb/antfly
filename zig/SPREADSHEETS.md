# Spreadsheets as documents

Store the file in an Antfly source document and configure a `document_extraction`
artifact on its URL field. An ordinary write starts extraction asynchronously.
Each child unit carries searchable `text` and a positional JSON grid in
`tables`. You can retrieve a whole grid even when text search splits the unit
into chunks. A destination table is optional. Create one when you want to
query business records such as inventory lines with your own JSON Schema.

| Input | Unit | What the grid preserves |
| --- | --- | --- |
| CSV | One unit per file | Literal fields, including leading zeros, quoted newlines and trailing empty fields. Set `text/csv; header=present` to mark the first record as headers. |
| XLSX | One unit per worksheet, in workbook order | Worksheet name in `source_path`, sparse coordinates, merged spans, displayed text, native values and formulas with cached results when available. |
| Scan read by LightOnOCR | One unit per extracted page or image | The original transcription in `text`, tables parsed from HTML or Markdown, ordered `blocks`, and parser `findings`. A completed image read at `POST /ai/v1/read` exposes the same fields. |

## Read the grid

Each table has a unit-local `id`, its `rows` and `columns`, and a sparse array
of `cells`. Address a cell by its zero-based `row` and `column`. Omitted spans
default to one. Headers remain cells, so blank, repeated, or merged labels
retain their positions. For example, this XLSX cell displays a four-digit SKU
while preserving the numeric value for calculations.

```json
{"row": 1, "column": 0, "text": "0012", "value": 12}
```

CSV and OCR supply the literal `text`. For XLSX formulas, `formula` holds
the expression and `value` holds its cached result when available. The workbook
application calculates these results. Native grids have `origin: "native"`. OCR distinguishes
a transcribed table from a chart interpretation with `origin: "transcription"`
or `"interpretation"`. A table block's `table_id` points to its grid, and its
`start` and `end` delimit a half-open UTF-8 byte range in the original text.
Inspect `findings` when a table cannot be recovered or exceeds an extraction limit.

## From a CSV upload to a typed row

With a fresh local server at port 8080 and the Python SDK installed, run these
blocks in order. The first configures extraction once on the source table,
uploads a two-column CSV, and waits for its grid.

```python
import base64
import json

from antfly import AntflyClient, TableColumn, project_table_rows

client = AntflyClient("http://localhost:8080")
client.create_table("inventory_files", num_shards=1)
client.put_artifact_enrichment("inventory_files", "units", {
    "kind": "asset",
    "field": "url",
    "content_type": "application/json",
    "producer_json": json.dumps({
        "type": "document_extraction",
        "config": {"source": {"content_type_field": "mime_type"}},
    }),
})

data = base64.b64encode(b"SKU,Qty\r\n0012,4\r\n").decode("ascii")
url = f"data:text/csv;base64,{data}"
client.batch("inventory_files", inserts={
    "stock": {"url": url, "mime_type": "text/csv; header=present"},
}, sync_level="write")

unit, = client.document_units("inventory_files", "stock", artifact="units",
                              expected_source_url=url, wait_timeout=60)
grid, = unit["tables"]
assert (grid["rows"], grid["columns"]) == (2, 2)
```

The mapping chooses which source columns become destination properties. Here
the SKU stays a string and the CSV quantity becomes an integer. Each record's
`source` identifies the source table, document, artifact, unit, table, and row.

```python
client.create_table("inventory_lines", num_shards=1, schema={
    "default_type": "line",
    "document_schemas": {"line": {"schema": {
        "type": "object",
        "required": ["sku", "quantity"],
        "properties": {
            "sku": {"type": "string"},
            "quantity": {"type": "integer"},
            "source": {"type": "object"},
        },
    }}},
})
rows = dict(project_table_rows(
    unit, source_table="inventory_files", document="stock", artifact="units",
    header_row=0,
    columns={"sku": TableColumn("SKU"), "quantity": TableColumn("Qty", convert=int)},
))
outcome = client.batch("inventory_lines", inserts=rows, sync_level="write")
assert outcome.status == "committed"
saved = client.get("inventory_lines", next(iter(rows)))
assert (saved["sku"], saved["quantity"], saved["source"]["row"]) == ("0012", 4, 1)
```

For an XLSX, select the worksheet by `unit["source_path"]` while iterating
`document_units`. Use `TableColumn("Qty", source="value")` for a native
quantity. Select a column by zero-based index when its label repeats. A
missing sparse cell omits the mapped field. Requesting a native value from
an explicit cell with no cached value raises a conversion error.

## Replace an import

Pass the worksheet name as `unit_key` to keep independently imported sheets'
row keys stable when the workbook order changes. Row keys include the row
position, so inserting or deleting rows can change which record a key names.
Provenance records the current sheet ordinal and name.

1. Write the updated source and call `document_units` with `expected_source_url`
   set to its data URL or an immutable, version-specific remote URL. The same
   bytes at the same immutable URL can reuse a completed extraction.
2. Build the complete replacement mapping. Persist the last committed key set
   for each source, artifact, worksheet, and destination.
3. Send new rows as inserts and old keys absent from the replacement as deletes
   in one batch. Advance the saved key set after the batch commits. Serialize
   concurrent replacements for the same import.

The workbook walkthrough exercises worksheet reordering, deletion, and
identical re-upload. [Runnable XLSX guide](../docs/guides/spreadsheet-documents.mdx)

For scanned input, configure an OCR reader on the extraction artifact.
[OCR ingestion guide](../docs/guides/index-documents.mdx#retrieve-ocr-tables-and-blocks) ·
[Table, cell, and block API schemas](../specs/openapi/inference/api.yaml)
