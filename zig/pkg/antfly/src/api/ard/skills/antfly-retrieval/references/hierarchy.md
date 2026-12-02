# Hierarchical retrieval

The presence of `hierarchy` in a `QueryRequest` selects the canonical contract. Every projection must list
`fields`; use an empty array when only hierarchy identity is needed.

## Direct matches with context

`limit` counts top-level hits. `ancestors` only adds projected context and never changes result cardinality.

```json
{
  "tableName": "document_search_import",
  "queryRequest": {
    "semantic_search": "How does Antfly index documents?",
    "indexes": ["document_vectors"],
    "hierarchy": {"ancestors": {"source": {"fields": ["title", "url"]}}},
    "fields": ["text"],
    "limit": 5
  }
}
```

## One hit per source document

`group_by.level` is `source` or `unit`. `matches.limit` defaults to 3 and must not exceed 100. Source-level
groups require an explicit top-level `fields` projection; use `fields: []` for identity only.

```json
{
  "tableName": "document_search_import",
  "queryRequest": {
    "semantic_search": "How does Antfly index documents?",
    "indexes": ["document_vectors"],
    "fields": ["title", "url"],
    "hierarchy": {"group_by": {"level": "source", "matches": {"limit": 3, "fields": ["text"]}}},
    "limit": 5
  }
}
```

Unit groups are relevance-ranked and reject `order_by`, `search_after` and `search_before`.

## Reading a document in order

Sequential browsing includes blank or failed-extraction units with no searchable match.

```json
{
  "tableName": "document_search_import",
  "queryRequest": {
    "fields": ["unit_id", "unit_type", "text", "provenance.page_number"],
    "hierarchy": {"children": {"parent": {"level": "source", "id": "doc:a"}, "level": "unit"}},
    "order_by": [{"field": "_hierarchy.position"}],
    "limit": 20
  }
}
```

Continue with the returned two-value `_sort` array as top-level `search_after`. Do not add `remote_snapshot`.
If the source changes between pages the server answers `409` with `error: "hierarchy_cursor_stale"` and
`action: "restart_hierarchy_traversal"`: restart without `search_after`. Retrying the same cursor cannot
succeed.
