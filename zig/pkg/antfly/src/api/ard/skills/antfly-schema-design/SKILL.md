# Antfly Schema Design

Use this skill when an agent needs to create or evolve Antfly table contracts.

## Workflow

1. `list_tables` and `describe_table` to see what already exists; extend before you duplicate.
2. Create tables with `create_table` (or `POST /db/v1/tables/{table}`). Declare the document schema so
   indexes and SQL typing can rely on it; the `x-antfly-*` annotations drive indexing.
3. Add indexes with `create_index`. Index types and their options change often; read the generated OpenAPI
   (`/ard/v1/openapi/antfly.yaml`, `IndexConfig`) rather than relying on memory.
4. Verify with `describe_indexes` and a small `sample_documents` call once data is loaded.

## Rules

- Validate that requested embedders, enrichments and rerankers are configured in this deployment before you
  recommend them. Ask the user when a model or connection is missing instead of inventing one.
- Never put credentials in table or index configuration. Reference them with `${secret:...}` or server
  connections.
- Dropping a table or index is irreversible. Clients that support MCP elicitation are asked to confirm by
  typing the name; do not try to bypass that confirmation.
