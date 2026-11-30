# Antfly Query Builder

Use this skill when an agent needs to translate user intent into an Antfly table query.

## Choose the surface

- The intent is underspecified (which table, which fields, which index): call the native query builder,
  `POST /db/v1/agents/query-builder` with `{"intent": "...", "table": "..."}`, or the A2A `query-builder` skill.
  It inspects the table and returns a concrete `QueryRequest` you can review before running.
- The caller already knows the query shape: run it directly with the MCP `query` tool (or
  `POST /db/v1/tables/{table}/query`).

The MCP server is deliberately deterministic. It never plans natural-language queries itself.

## Inspect before you query

1. `list_tables`, then `describe_table` for the table you need. It returns schema, indexes and status.
2. `describe_indexes` tells you which index names exist and what they cover (full text, embeddings, graph).
3. `sample_documents` with a small `limit` and explicit `fields` shows real field names and value shapes.
4. `describe_query_request` returns the compact `QueryRequest` reference and examples.

## Run the query

The `query` tool has two exclusive modes; never mix them:

- Shorthand: `fullTextSearch`, `fullTextSearchField`, `fullTextIndex`, `semanticSearch`, `fields`, `limit`,
  `orderBy`, `indexes`, `filterPrefix`.
- Raw: `queryRequest`, the full `/tables/{table}/query` body. Use `tableName` to select the table; a
  `queryRequest.table` field is rejected.

Always set `fields` and a modest `limit` (5–20). Results larger than the server's MCP budget (96 KiB by
default) come back as an actionable error instead of data; narrow `fields` and `limit` and retry.

Keep table and field selection scoped to what the authenticated identity can see. A table missing from
`list_tables` is not available to you; do not guess its name.
