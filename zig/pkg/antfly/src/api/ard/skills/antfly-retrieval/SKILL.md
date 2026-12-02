# Antfly Retrieval

Use this skill when an agent needs tenant-scoped context from Antfly tables, either as raw evidence or as a
synthesized, cited answer.

## Pick the right tool

| Need | Use |
| --- | --- |
| Exact records you can describe as a query | MCP `query` (see the `antfly-query-builder` skill) |
| One document by key | MCP `get_document` |
| Retrieval plus generation in one bounded call | MCP `retrieval` |
| A multi-step, cited report over tables and the web | MCP `research` (see the `antfly-research` skill) |

`retrieval` and `research` run Antfly's native agents. When your client supports the MCP tasks extension they
run as durable tasks: the call returns a task id at once and you poll for the result while you keep working.
`retrieval` falls back to a synchronous call for clients without tasks.

## Retrieval arguments

- `query`: the user's question, verbatim.
- `queries`: one or more retrieval queries. Each needs a `table`; add `semantic_search` or
  `full_text_search`, `indexes`, `fields` and `limit` as you would in a `QueryRequest`. A bare `tableName`
  is shorthand for one full-text query against that table.
- `steps`: optional native retrieval steps (for example `generation` with a `generator` or `chain`). Without a
  generation step the agent returns ranked evidence only.

## Direct matches versus grouped documents

Documents ingested with chunking are hierarchical: a source document has units (pages, sections) and chunks.
Read [references/hierarchy.md](references/hierarchy.md) before you query hierarchical tables. In short:

- Prefer direct matches (`hierarchy: {}` plus bounded `ancestors` projections) when the matched chunks are the
  evidence you need.
- Use `hierarchy.group_by` with `matches` when you need one hit per source document with its best passages.
- Use `hierarchy.children` with `order_by: [{"field": "_hierarchy.position"}]` to read a document in order.
- Never request `_chunks.*`; it expands the stored child array and overflows the response budget.

## Rules

- Do not infer access to tables or rows the caller's identity cannot see. A `forbidden` or `not found` answer
  is final; do not retry it under another name.
- Quote retrieved evidence with its document id so a human can verify it.
