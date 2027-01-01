# Query API

Status: accepted, 2026-12-07; implementation in progress (see "Implementation"). Every
rename keeps the current spelling as an accepted alias through the v0.4 series.

## Decision

`QueryRequest` keeps its pipeline but says so in its shape. Each top-level key is one
stage, each stage has one spelling, and the JSON, SQL and Cypher front ends lower onto
the same stage model.

- `query` decides membership only. It is the `WHERE` clause: row-decidable predicates,
  never scores. `filter_query`, `exclusion_query` and `filter_prefix` become aliases.
- `retrievers` is a map of named ranked sources: `text`, `semantic`, `graph_metric` and
  `traverse`. It absorbs `full_text_search`, `full_text_index`, `semantic_search`,
  `embeddings`, `indexes`, `embedding_template`, `search_effort`, `distance_under`,
  `distance_over`, `index_distance_bounds` and `graph_metric`. A retriever may start from another retriever's
  results, so graph traversals can feed fusion.
- `fusion` replaces `merge_config`; global `source_ranking` becomes the same object.
- `rerank` is an ordered list of stages: graph metric blends, cross-encoder models and
  inference-backed evaluation. It replaces `graph_metric_rerank`, `reranker` and the
  ranking half of `evaluate`.
- `computed` replaces both `select` and `evaluate.compute` with one expression language,
  the SQL scalar IR that `select` already compiles to. Pre-page values may feed
  `post_filter`, `order_by` and expression aggregations.
- `graph` replaces `graph_queries`; result references become `$hits`, `$fused`, `$retrievers.<n>`
  and `$graph.<n>`.
- The hierarchy is an ordered derivation graph: a built-in `_contains` edge whose
  `position` and `revision` are edge properties, projected onto `_hierarchy.*`
  pseudo-columns for the single-parent case. Reading a document's units or an artifact's
  members is a one-hop ordered traversal, or equivalently a filter on `_hierarchy.parent`
  ordered by `_hierarchy.position`;
  `hierarchy.children` becomes an alias. `group_by` becomes collapse on a
  field; `ancestors` stays.
- `analyses` and `document_renderer` leave `QueryRequest`.

## What exists today

### Three overlapping filter grammars

| Grammar | Used by | Fields | Booleans | Ranges |
|---|---|---|---|---|
| Bleve-shaped DSL (`specs/openapi/antfly/query.yaml`) | `full_text_search`, `filter_query`, `exclusion_query` | dotted `field` | `conjuncts`/`disjuncts` (`min`), legacy `BooleanQuery`, Lucene `query_string` | `numeric_range`/`date_range`/`term_range` with `min`/`max`/`inclusive_*` |
| Canonical `query` (`QueryRequest.query`) | new clients | JSON-pointer `path` | ES `bool` | `range` with `gt`/`gte`/`lt`/`lte` |
| Structured filter (`storage/db/query/structured_filter_validation.zig`) | scans, context sources, graph node filters | both | both | both, plus `include_lower`/`include_upper` |

The internal IR is still Bleve-shaped: `storage/db/types.zig` `Query`/`TextQuery` use
dotted `field` and `min`/`max` ranges. `logical-field-queries.md` added the value
predicates (`equals`, `contains`, `matches`, `autocomplete`) on top.

`appendCanonicalPublicQueryAlloc` (`api/query_contract.zig`) already normalizes a
top-level `bool`. Text clauses in `must` and `should` fold into one scoring text query
(`buildScoringTextQueryAlloc`, honoring `minimum_should_match` and `boost`). Structured
clauses in `must` move to the filter bucket. `filter` and `must_not` become
`filter_query_json`/`exclusion_query_json`. The public parser emits exactly one entry in
`SearchRequest.full_text_queries`, although the field is a named list
(`singleNamedFullTextQueryAlloc`).

### How SQL and Cypher reach search

Neither language has search operators. Each has one escape hatch that takes a JSON
`QueryRequest` body and calls `parsePublicQueryRequest`:

- SQL (embedded only): `antfly_search('t', text_or_json, n)` (`sql/compiler.zig`, the `antfly_search` table function).
  Plain text becomes `{"full_text_search":{"query":text}}`. Rows expose `_id`, `score`
  and `_highlights`. Server SQL rejects it with SQLSTATE 0A000.
- Cypher (server only): `CALL antfly.search(t, {query: $q, mode: 'text'|'semantic'|'hybrid'})
  YIELD node, score` (`api/graph_execution.zig:306`). `mode` expands to
  `full_text_search`/`semantic_search`; other keys pass through.

Relational predicates never reach search. SQL `WHERE` around `antfly_search` runs after
the candidate window is taken, so a selective filter returns fewer rows than `LIMIT`.
Cypher pushes `eq`/`lt`/`lte`/`gt`/`gte`/`in`/`is_null` into `backend.PropertyFilter`
scans, but not into `antfly.search`. JSON-path operators (`->`, `->>`, `#>`, `@>`, `?`),
`LIKE`/`ILIKE`/`~`, and Cypher `CONTAINS`/`STARTS WITH`/`=~` have value-predicate
counterparts in the JSON DSL but no shared lowering.

### The ranking pipeline

The stage order is hard-coded and differs by path. TR is
`zig/pkg/antfly/src/api/table_reads.zig`, SE is
`zig/pkg/antfly-embedded/src/storage/db/query/search_exec.zig`, DB is
`zig/pkg/antfly-embedded/src/storage/db/db.zig`. Citations name functions because
these files change daily.

Distributed coordinator (both TR `queryAttempt` implementations):

1. Admission parses JSON into `SearchRequest`. Row and authorization filters are
   conjoined into `filter_query_json`, which stays a JSON string until shard time.
2. Shard requests widen `limit` to the candidate window with `offset` 0 and strip
   `reranker`, `pruner` and `evaluate` (TR `distributedSearchShardRequest`).
   `graph_metric_rerank` stays on the shard.
3. On each shard (SE `searchComposed`): the filter is parsed and resolved once, then
   full-text, dense and sparse retrieval run in that order, each pre-filtered.
4. Fusion (`fuse_named_sets`) registers `$fused_results` and `$query_results` as the
   fused, pre-rerank set.
5. Shard-local `graph_queries` read that pre-rerank set, unless the coordinator graph
   path is taken.
6. In DB `searchLockedWithExecutionContextRaw`: grouped matches
   (`populateCanonicalGroupedMatches`), then `applyGraphMetricRerank` (which pages its
   own window), then `attachSearchHighlights`.
7. The coordinator merges shard results (`mergeSearchResultsWithRuntimeSchema`), applying
   the public page unless a reranker, pruner or evaluate is present, and hydrates the
   window, where storage-eligible `select` runs.
8. Without coordinator graph queries: aggregations (over the merged window, or a
   separate `aggregationOnlyCollectionRequest`), then `applyQueryPostProcessing`
   (`query_post_processing.zig`): either `evaluate`, or `reranker`, `pruner` and the
   final page.
9. With coordinator graph queries: `applyHitPostProcessing` (reranker, pruner, page)
   runs first, then the cross-range graph over that page, then aggregations, then
   graph-scoped evaluate.
10. Encoding applies any remaining `select`. `join` runs outermost, on the encoded page
    (`api/http_server.zig` with `distributed_join.zig`).

Embedded and single-bound-DB paths run steps 3-6 inside the DB, then aggregations,
then encoding (`antfly/src/storage/local_query_provider.zig` `executeSearch`). The
single-retriever DB path differs from step 6: highlights, then graph metric queries,
then `applyGraphMetricRerank`, then `executeGraphQueries` over the reranked hits.

Inconsistencies this design removes:

- `$query_results` is the fused pre-rerank set on shards but the reranked, pruned page
  on the coordinator graph path.
- Aggregations run before reranking without graph queries and after graph queries with
  them.
- Composed search runs `graph_queries` before `graph_metric_rerank`; the
  single-retriever path runs them after, and highlights first.

Embedded storage queries parsed `reranker` and `pruner`, widened the fusion window for
them (`paging_plan.zig` `componentPaging`; `composedFusionRequest` also drops the pruner
for the coordinator), and never applied them, returning the widened, unranked window.
The PR that adds this document makes embedded entry points reject both stages, as they
already rejected `evaluate`.

Graph signals reach scores two ways today. `graph_metric_rerank` adds
`weight * metric` to `base_weight * score`, including query-time personalized PageRank
from `seed_nodes`. `graph_metric` reads a metric's top-k into the separate
`graph_metric_results`. `graph_queries` can start from search results (`$query_results`,
legacy `$full_text_results`, `$embeddings_results`, `$fused_results`) and from each
other (`$graph_results.<name>`), but their results never return to the ranking.

The global endpoint also composes inputs: `source` (`union`, `overlay`, `saved`) is the
`FROM` clause, and `source_ranking: "rrf"` fuses per-source lists with a fixed constant
and equal weights (`docs/plans/composed-query-sources.md`).

### Hierarchy children

Unit navigation can pin `artifact` or follow `index_alias` to the selected
extraction root. Preserve that constraint when lowering to navigation. A filter
after pagination cannot recover skipped rows. The virtual hierarchy graph
exposes the physical producer as `c.artifact` on a containment edge. Use a
physical name for comparisons. See [pipeline migrations](artifact-pipeline-migrations.md).

`hierarchy.children` is already a separate operation that shares the `/query` route:

- The parser applies its own top-level allowlist (`applyPublicHierarchyControls` in
  `api/query_contract.zig`).
- A compile-time audit classifies every `SearchRequest` field and rejects about 60
  (`canonicalHierarchyChildrenRequestIsValid` in `storage/db/types.zig`).
- Storage returns before any search code (`db.zig` `searchLockedWithExecutionContextRaw`
  calls `navigateHierarchyChildren`). Unit traversal reads the navigation summary and
  128-unit blocks from primary KV; member traversal seeks producer prefixes.
- It has its own cursor (position and id strings bound to the extraction revision, 409
  `hierarchy_cursor_stale`) and one legal `order_by`, which callers must restate.
- The only reused search machinery is visibility filtering, projection, hydration,
  retained cuts, group fan-out, and (member traversal with `filter_query`) a
  search-backed parent admission phase (TR `memberParentAdmissionRequest`).

Callers: antfly grep (`zig/pkg/grepaf/src/indexed.zig`), `examples/grepstein`,
`go/pkg/sources` integration tests, colony (`go/pkg/colony/cloud/connected_source_native_test.go`,
`infra/showcases/simple_file_search/audit.py`), the MCP describe example and
`index-documents.mdx`. SDKs only re-export generated types and the stale-cursor error.

searchaf never uses `children`; it reads whole documents through search with the v0.2
hierarchy keys (`return_level`, `rollup`, `include`, `max_children_per_parent`). Those
keys were retired on 2026-12-04 (`5994afe321`) and now return 400 naming the
replacement, so searchaf breaks when it picks up current Antfly:

- MCP `read_document` (`searchaf/internal/app/mcp_tools.go` `mcpOfficeContent`) sends `match_all`, a
  `path` filter, `rollup: "source"` and `max_children_per_parent: 500`. With no cursor,
  documents over 500 chunks are truncated.
- Document artifacts (`searchaf/internal/app/document_artifacts.go`, via `hierarchyQueryBodyForDocument`) send `match_all`
  with `filter_prefix` set to the parent key (the prefix is compared with the parent's key,
  not the chunk's), then select level, parent and artifact on the client.

`group_by` cannot replace `children`: it returns only matching chunks, ranked and capped
(100 per group, 1,000 total), without a cursor, and units with no searchable chunk never
appear.

`group_by` is relevance-ranked grouping of hits (ES collapse with inner hits;
`canonicalGroupedMatchSelectionRequest`, `populateCanonicalGroupedMatches`) and
`ancestors` is per-hit projection. Both compose with search.

### Post-retrieval expressions

| Feature | Stage | Language | Output | Restrictions |
|---|---|---|---|---|
| `select` + `params` | after final ranking and paging; lazy on owners in 64-row windows | JSON lowered to SQL `ast.Scalar`, run on the SQL scalar VM (`api/field_projection.zig` `Compiler.expression`) | `_computed` | pure functions only; cannot see `evaluate` names |
| `evaluate` | after fusion, before offset/limit; replaces rerank, prune and paging (`applyHitPostProcessing`) | hand-written JSON interpreter (`functions/expressions.zig`); calls limited to `ai_decide`, `ai_choice`, `ai_score`, `ai_probability` | `_computed`, `evaluation` | no cursors, reranker, pruner or ordinary aggregations; rejected on embedded storage |
| `aggregations` | shard level over the full match set | field-based `AggregationRequest` | `aggregations` | no expression inputs; excluded with `evaluate` |
| `evaluate.aggregations` | inside evaluate, after `where` | evaluate expressions | `evaluation.aggregations` | `terms`, `avg`, `sum`, `count` only |
| `analyses` | none | none | `analyses` | always rejected (`parseQueryRequestWithDeadlineCore`); no PCA or t-SNE code exists |

SQL already has the decision calls as functions (`sql/scalar.zig` `ai_*`, executed by
`sql/decision_eval.zig`). The `evaluate` restrictions are intentional
(`zig/FUNCTIONS.md:102-134`): evaluation owns the candidate window, re-running inference
per page can change membership, and table-wide aggregations would misstate
candidate-scoped results.

## Design

### Request shape

```json
{
  "table": "docs",
  "query": {"bool": {
    "filter":   [{"term": {"field": "status", "value": "published"}},
                 {"range": {"created_at": {"gte": "2026-01-01"}}}],
    "must_not": [{"exists": {"path": "/deleted_at"}}]
  }},
  "retrievers": {
    "text": {"text": {"query": {"bool": {"should": [
      {"match": {"field": "title", "text": "raft snapshots", "boost": 2}},
      {"match": {"field": "body",  "text": "raft snapshots"}}
    ]}}}},
    "vec":  {"semantic": {"index": "body_embedding", "text": "raft snapshots", "k": 100}},
    "near": {"traverse": {"index": "cites", "start": {"result_ref": "$retrievers.text", "limit": 20},
                          "max_depth": 2, "score": "inverse_depth"}}
  },
  "fusion": {"method": "rrf", "k": 60, "weights": {"text": 1, "vec": 1, "near": 0.5}},
  "rerank": [
    {"graph_metric": {"index": "cites", "metric": "pagerank", "weight": 0.2}},
    {"model": {"provider": "antfly", "model": "cross-encoder/ms-marco-MiniLM-L-6-v2", "field": "body"}}
  ],
  "pruner": {"max_score_gap_percent": 30},
  "computed": {"title_lc": {"call": "lower", "args": [{"field": "title"}]}},
  "graph": {"authors": {"match": {"start": {"result_ref": "$hits"}}}},
  "fields": ["title", "body"],
  "order_by": [{"field": "_score", "desc": true}],
  "limit": 10,
  "execution": {"timeout_ms": 5000, "profile": false}
}
```

### `query`: membership

`query` holds only row-decidable predicates. `bool.must` and `bool.filter` mean the same
thing; `must_not` is exclusion; `should` with `minimum_should_match` is an optional
disjunction. `query` applies to every retriever before scoring, as `filter_query` does
today, so vector retrieval stays filtered retrieval.

This is the line context sources already draw (`indexes.yaml` context source
`tracking`): filters are tracked live; any ranking clause makes a snapshot.

Leaves, with their SQL and Cypher counterparts:

| JSON | SQL | Cypher |
|---|---|---|
| `term` / `terms` (`value`, `values`) | `=` / `IN` | `=` / `IN` |
| `range` keyed by field, as in Elasticsearch: `{"range": {"price": {"gte": 10}}}` | `<`, `BETWEEN` | `<` |
| `exists` | `IS NOT NULL`, `?` | `IS NOT NULL` |
| `equals`, `contains`, `matches` (`case_sensitive`) | `=`, `LIKE`, `~`/`~*` | `=`, `CONTAINS`, `=~` |
| `prefix` on `_id` | `_id LIKE 'p%'` | `STARTS WITH` |
| `ids` | `_id IN (...)` | `id(n) IN` |
| `match`, `match_phrase` (membership only) | `@@` | none |
| `similar` (`max_distance`) | `emb <=> v < t` | none |
| `geo_*` | none | none |
| `reachable` (from `start` within `max_depth` over `edge_types`) | `GRAPH_TABLE` semijoin | `MATCH` |

Field addressing:

- `field` names a declared column, using the names, types and literal path segments of
  SQL document columns (`schema/document_sql_columns.zig`).
- `path` is a JSON pointer for undeclared values, the counterpart of `#>`.
- Dotted strings are aliases for `field` through v0.4. Companion fields
  (`._keyword`, `._2gram`) stay internal, as `logical-field-queries.md` decided.
- `range` takes its comparison type from the field. `numeric_range`, `date_range`,
  `term_range`, `ip_range`, `min`/`max`/`inclusive_*` and `include_lower`/`include_upper`
  are aliases.

Missing and null values use two-valued logic, as in Elasticsearch: a predicate over a
missing or null field is false, and `must_not` of it is true. SQL and Cypher lowering
add `exists` where three-valued logic requires it, so `NOT (x = 1)` lowers to
`must_not: term x=1` plus `filter: exists x`.

`filter_prefix` becomes `{"prefix": {"field": "_id", "value": ...}}`. The spec declared it
`format: byte`, but the server reads literal key text; the Go SDK's `[]byte` field was
base64-encoded on the wire and matched nothing. It is now a plain string everywhere.

### `retrievers`: ranked sources

Each named retriever produces one ranked list. With one retriever, fusion does nothing.

| Kind | Replaces | Fields |
|---|---|---|
| `text` | `full_text_search`, `full_text_index`, scoring clauses of `query` | `query` (a scoring tree: `match`, `match_phrase`, `multi_match`, `fuzzy`, `autocomplete`, `query_string`, `bool.should` with boosts), `index` |
| `semantic` | `semantic_search`, `embeddings`, `indexes`, `embedding_template`, `search_effort`, `distance_under`, `distance_over`, `index_distance_bounds` | `index` (one), `text` or `vector`, `template`, `k`, `effort`, `max_distance`, `min_distance` |
| `graph_metric` | `graph_metric` | `index`, `metric`, `k`, `seed_nodes`, `freshness` |
| `traverse` | new | `index`, `start`, `edge_types`, `direction`, `max_depth`, `score` (`inverse_depth`, `edge_weight`, `path_cost`) |

Within one `text` retriever BM25 scores add, so title and body weighting stays one list.
Separate lists are for scores that do not share a scale.

Any retriever may take its own `filter`, conjoined with `query`. `start` may reference an
earlier retriever (`$retrievers.<name>`); references form a DAG, checked at admission.
The executor already accepts named lists (`SearchRequest.full_text_queries`,
`dense_queries`, `sparse_queries`); only the public parser and fusion of traversal
output are new.

Alias mapping: `full_text_search` and scoring `query` clauses become
`retrievers.full_text`; each `indexes` entry becomes `retrievers.<index name>`.
These are the names `merge_config.weights` and `_index_scores` already use, so existing
weights keep working.

Graph membership tests (`reachable`) belong in `query`; graph lists that rank (`traverse`)
belong in `retrievers`;
graph features that adjust existing scores belong in `rerank`.

### `fusion`

`fusion` replaces `merge_config`: `strategy` becomes `method` (`rrf`, `rsf`),
`rank_constant` becomes `k`, and `weights` is keyed by retriever name. `window_size`
keeps its name; "window" alone is already the distributed candidate window. "Merge"
already names the sync write (`scoped_merge`, `last_merged_id`) and SQL `MERGE`. The
graph resolver's `fusion_combine`, `fusion_trust` and `fusion_prior` are entity-evidence
fusion, a different concept; the reference docs should say so where both appear.

Global `source_ranking: "rrf"` becomes `fusion` over composed sources. Composition still
chooses the input relation (`source` is the `FROM` clause) and retrievers rank within it;
`composed-query-sources.md` keeps those concepts separate, and this design does too.

### Scores and ordering

- `_score` is the output of the last stage that scores: the retriever's score with one
  retriever, the fused score with several, and each `rerank` stage's output after it.
  `_index_scores` keeps each retriever's own score.
- A request with no retrievers has no scores, as a SQL query without `ORDER BY` has
  none. Hits omit `_score`, the default order is `_id` ascending, and
  `order_by: _score` is a 400. Today such requests run as a constant-score `match_all`;
  the alias keeps that and adds a deprecation.
- `order_by` on a field with retrievers sorts the fused candidates (`window_size`, or
  `limit` + `offset`) by that field and keeps `_score` for display, as ES `sort` with
  `track_scores` does. A field order combined with `rerank` stages is a 400, because
  reranking defines the order.
- Retriever `k` bounds one list; `limit` and `offset` page the final hits.

### `rerank`

An ordered list. Each entry is one stage over the fused window:

- `{"graph_metric": {...}}`: today's `graph_metric_rerank` blend.
- `{"model": {...}}`: today's `reranker` (`candidate_count` stays on the stage).
- `{"evaluate": {"scope": "candidates", "candidate_count": 200}}`: the inference half of
  `evaluate`, now one stage among others instead of replacing them. It keeps today's
  `scope`, `candidate_count` and `max_rows`; `candidate_count` means the same thing on
  every stage.

`pruner` stays after `rerank`. The executor runs `graph_metric_rerank`, then `reranker`,
then `evaluate`; the old fields keep that order. A `graph_metric` stage that follows a `model` stage
cannot run on shards and moves to the coordinator; today's blend runs per shard over the
widened window.

### Computed values

`computed` replaces `select` (whose output is already `_computed`) and
`evaluate.compute`. It uses one language: the SQL scalar IR (`sql/ast.zig` `Scalar`)
that `select` compiles to, including the `ai_*` functions SQL already has. The
`functions/expressions.zig` interpreter goes away.

Each value is pre-page or post-page, decided by use, as SQL already does
(`zig/FUNCTIONS.md:187-189`):

- A value referenced by `post_filter`, `order_by`, an aggregation or a `rerank` stage is
  computed over the candidates before paging. Inference calls are allowed only there, and
  require an `evaluate` stage that bounds the candidates.
- Any other value is projection only, computed lazily after paging.

```json
"rerank": [{"evaluate": {"scope": "candidates", "candidate_count": 200}}],
"computed": {
  "relevant": {"call": "ai_score", "args": [{"field": "body"},
               {"literal": "How relevant is this to Raft?"}, {"literal": ["no", "partly", "yes"]},
               {"literal": "default"}]},
  "title_lc": {"call": "lower", "args": [{"field": "title"}]}
},
"post_filter": {"gte": [{"ref": "relevant.score"}, {"literal": 0.7}]},
"order_by": [{"field": "_computed.relevant.score", "desc": true}],
"aggregations": {"by_level": {"type": "terms", "field": "_computed.relevant.level"}}
```

Orders and aggregations name computed values by their response path,
`_computed.<name>`, the way `_score` names the score; `SortField` and
`AggregationRequest` need no new shapes. Inference calls take the positional arguments
of the SQL `ai_*` functions; lowering hands them to the evaluation interpreter in its
named form, which also stays accepted.
Pure expression nodes keep the `select` grammar (`literal`, `field`, `ref`, `param`, `call`,
`case`, `cast`, binary nodes such as `{"gt": [a, b]}`). Expression `field` follows the
same addressing rule as predicates: a declared column, with `path` for a JSON pointer;
today's dotted logical paths in `select` are aliases.

`post_filter` is `evaluate.where`, with Elasticsearch semantics: it runs after ranking
and after aggregations, so facets count the unfiltered candidates. `aggregations` gain an
`expression` input; results carry their scope (`matches` or `candidates`) so
window-scoped counts are never presented as table-wide. `evaluate.aggregations` counted
only rows accepted by `where`; its alias lowers to a `filter` aggregation over the same
predicate, which preserves today's numbers.

Cursor restrictions stay where they are principled: cursors over inference-derived order
need retained evaluated membership. `params` binds anywhere an expression or predicate
takes a value, giving JSON the counterpart of SQL `$1` and Cypher `$q`; context sources'
`$source` bindings use the same mechanism.

`analyses` leaves the spec. A dimensionality-reduction feature, if wanted, is an
aggregation type with defined population and hit alignment.

### `graph`

`graph_queries` becomes `graph` with unchanged operations. References:
`$hits` (was `$query_results`), `$retrievers.<name>` (was `$full_text_results`,
`$embeddings_results`), `$fused` (was `$fused_results`, and `$query_results` on shards),
`$graph.<name>` (was `$graph_results.<name>`). The old spellings stay aliases and keep
their current meaning per path, so existing requests do not change results.

### Hierarchy

The hierarchy is an ordered derivation graph. Today its containment part is a tree:
each derived node has one `parent_doc_key` and at most one `parent_unit_id`
(`QueryHitHierarchy`), and chunks are cut within a unit
(`oversized_unit_policy: "single_unit_range"`). Cross-document structure (entity
mentions and relations from knowledge processing) already lives in the graph index.

Position and revision are properties of the containment edge, not of the child: a
child's position is its position within one parent. The model defines them that way so
that multi-parent containment (a chunk spanning a page break, a summary of several
units) needs no redesign.

There are two views of the same storage. Both lower to the navigation scan.

#### Graph view

A built-in graph `_hierarchy` with edge type `_contains` from each parent to each child:
a source to each extracted unit, a source to each member of its other artifacts
(non-extraction assets, and chunks that belong to no unit), and a unit to each chunk cut
from it. Sources are named by document id and children by public artifact id, the ids
`hierarchy.children` returns. Every edge carries `position` (the child's navigation
position, or the member cursor for members), `revision` (the source hierarchy revision a
unit position belongs to) and `artifact`. Nothing is stored: the edges are read from the
navigation scans, so they follow the same visibility, publication and revision rules,
and a derivation is visible exactly when its source document is.

```json
"graph": {"units": {"index": "_hierarchy", "traverse": {
  "start": {"keys": ["doc-123"]}, "edge_types": ["_contains"], "max_depth": 1}}}
```

Each parent's children come out in position order, and traversal keeps discovery order,
so a one-hop read is ordered and `max_depth: 2` reads units, then their chunks, in
document order; no `order_by` on `traverse` is needed for this graph. `direction: in`
returns the parent. Every graph query type runs on it (traverse, neighbors, shortest
and k-shortest paths, patterns); graph metrics need a stored index and are rejected.
Reads past `max_results` page through the column view or Cypher. A parent with more
than 10,000 children fails the traversal instead of returning part of the list.

In Cypher, a graph definition maps a relationship onto the index:
`{"name": "CONTAINS", "index": "_hierarchy", "source_label": "Doc",
"target_label": "Unit", "stored_type": "_contains"}`; then
`MATCH (d:Doc)-[c:CONTAINS]->(u:Unit) RETURN u ORDER BY c.position`. Artifact nodes
carry the artifact's public payload as properties, so a label can select them with a
`where` on payload fields (`{"unit_type": "page"}`).

A label can read through an overlay table, for a branch or draft that differs from a
large table in a few documents. Give the overlay its own label with
`"overlay_of": "<label>"`, and for each relationship of that label add one with the
same `index` and `stored_type` whose `source_label` is the overlay. A document in the
overlay replaces the document with the same key, with its own relationships; a
document whose `tombstone` property is true hides the key. Statements name only the
overlaid label. Cypher, SQL `GRAPH_TABLE` and embedded Lite all read the merged view;
writes go to the top overlay (a delete of a document held below leaves a tombstone, a
change copies the document up with its relationships), `ORDER BY ... LIMIT` uses an
index order when every layer has it, row policies apply to each layer, and
`antfly.search` (text, one vector index, or the default hybrid fusion) ranks as one table
of the visible documents would. Dropping the graph and the overlay table discards the branch; writing
the overlay's documents and deletions to the base table merges it.

On several shards a derivation lives with its source document: the coordinator routes
each edge read to the group that owns the source, and distributed Cypher asks every
owner of the table for artifact nodes and `_hierarchy` adjacency, which only the
source's owner answers.

#### Column view

For the common single-parent case the edge is projected onto pseudo-columns, available
to predicates, `order_by`, `fields` and SQL:

| Column | Meaning |
|---|---|
| `_hierarchy.level` | `source`, `unit`, `chunk`, `mention`, or `member` |
| `_hierarchy.source` | the source document key |
| `_hierarchy.unit` | the unit id, for units and their chunks |
| `_hierarchy.parent` | the parent keys; array-valued, a predicate matches any element |
| `_hierarchy.artifact` | the producing artifact name |
| `_hierarchy.position` | the `_contains` edge position relative to the parent named by the filter (already a sort field) |

Reading a document is then `SELECT ... WHERE parent = $1 ORDER BY position`:

```json
{"query": {"bool": {"filter": [
   {"term": {"field": "_hierarchy.parent", "value": "doc-123"}},
   {"term": {"field": "_hierarchy.level",  "value": "unit"}}]}},
 "order_by": [{"field": "_hierarchy.position"}],
 "fields": ["text"], "limit": 100}
```

Member traversal is `_hierarchy.artifact = "summary"` with `_hierarchy.parent` in up to
100 keys; position is then relative to each matched parent and ties break on the
parent key, as the current member cursor does. Other predicates on the parent's fields
become parent admission, as `filter_query` does today. In SQL the columns are a view
over the edge relation `_contains(parent, child, position, revision)`.

The planner chooses the executor:

- No retrievers, a `_hierarchy.parent` equality or `IN` predicate (or a `_contains`
  traversal), and ordering by position: the navigation scan
  (`navigateHierarchyChildren`, `navigateArtifactMembers`, and the distributed fan-out in
  `table_reads.zig`). Empty and failed units appear, and the revision-bound cursor and
  409 `hierarchy_cursor_stale` apply.
- With retrievers: ordinary search, scoped by the same predicate. This is search within
  one document, replacing searchaf's `filter_prefix` workaround. Units with no indexed
  content cannot match, which is correct for search.
- Position ordering without a parent predicate, or combined with retrievers or fusion,
  is a 400 naming the missing piece.

`group_by` becomes collapse on a field: `{"group_by": {"field": "_hierarchy.source"}}` or
`"_hierarchy.unit"`, with `matches` unchanged. `level: source|unit` stays an alias.
Collapsing on other keyword fields (ES `collapse`) is a later extension. `ancestors`
stays a per-hit projection for single-parent nodes.

Aliases through v0.4:

- `hierarchy.children` with `level: unit` lowers to the unit predicates above; with
  `level: member`, to the member predicates; `parent.id`/`ids` to `_hierarchy.parent`.
- The v0.2 keys (`return_level`, `rollup`, `include`, `max_children_per_parent`) are
  already retired and stay retired. Their 400 already names `group_by`, `children` and
  `ancestors`; it should name the `_hierarchy` columns once they exist.

Lowering `children` into predicates removes the 30-entry `not.anyOf` in `QueryRequest`,
the separate parser allowlist and the `SearchRequest` audit; their rules become the
planner's selection rule.

### Paging and execution

- `count: true` becomes `limit: 0`, which returns `total` without hits.
- `timeout_ms` and `profile` move into `execution`, which already states that its
  controls never change results.
- `document_renderer` is removed from `QueryRequest`; it is always rejected there and
  belongs to the retrieval agent.
- `join.right_filters.filter_query` becomes `join.right_query`.
- Cursors stay as they are (`search_after`/`search_before` with `remote_snapshot`, and
  `source_cursor` for composed sources); unifying them is a separate change.

### Renames

| Today | Proposed |
|---|---|
| `filter_query`, `exclusion_query` | `query.bool.filter`, `query.bool.must_not` |
| `filter_prefix` | `query` `prefix` on `_id` |
| `full_text_search`, `full_text_index` | `retrievers.<name>.text` |
| `semantic_search`, `embeddings`, `indexes`, `embedding_template`, `search_effort`, `distance_under`, `distance_over`, `index_distance_bounds` | `retrievers.<name>.semantic` |
| `graph_metric` | `retrievers.<name>.graph_metric` |
| `merge_config`, `source_ranking` | `fusion` |
| `graph_metric_rerank`, `reranker` | `rerank` stages |
| `evaluate` | `rerank` `evaluate` stage, `computed`, `post_filter`, `order_by`, `aggregations` |
| `select` | `computed` |
| `graph_queries` | `graph` |
| `$query_results`, `$graph_results.<n>`, `$full_text_results`, `$embeddings_results`, `$fused_results` | `$hits`, `$fused`, `$graph.<n>`, `$retrievers.<n>` |
| `count: true` | `limit: 0` |
| `timeout_ms`, `profile` | `execution.*` |
| `hierarchy.children` | `_hierarchy.parent` and `_hierarchy.level` predicates ordered by `_hierarchy.position` |
| `hierarchy.group_by.level` | `hierarchy.group_by.field` |
| `analyses`, `document_renderer` | removed |

Response: `_index_scores` is keyed by retriever name; `graph_metric_results` folds into
`hits` when the metric is a retriever; `evaluation` stays as the window summary.

### SQL and Cypher

The front ends should express the same stages natively instead of embedding JSON:

- SQL: `WHERE` predicates that lower into `query` push down into `antfly_search`,
  fixing short pages. Add `@@`/`match(col, text)` as a membership predicate,
  `score()` for the current retriever score, `emb <=> embed(text)` as a semantic
  retriever in `ORDER BY`, and fusion as a table function. Rename the `score` column to
  `_score`.
- Cypher: rename the `antfly.search` map key `query` to `text` (it is search text, not
  a predicate), keep `mode` as shorthand, and accept `retrievers`, `fusion` and `rerank`.
  Push `PropertyFilter` predicates and `CONTAINS`/`STARTS WITH`/`=~` into the search's
  `query`.

### Shared IR

Today there is no shared plan IR, only shared seams:

| Front end | IR | Execution | Shared |
|---|---|---|---|
| JSON | flat `SearchRequest` (`types.zig:2325`) with filters, aggregations, `select` and `evaluate` carried as raw JSON strings re-parsed downstream | the hard-coded stage order above; a separate JSON graph executor (`graph/query.zig`) | `SearchRequest` is what SQL and Cypher search lowers to |
| SQL | `sql/ast.zig`, then a bound relational operator tree (`relation_binding.zig` `Node`), immutable planning and a logical-work cost model | `sql/runtime.zig` iterators | `antfly_search` becomes `Scan.Search` over `SearchRequest`, embedded only; `GRAPH_TABLE` lowers to `cypher.ast.Query`; `select` uses `ast.Scalar` |
| Cypher | `lib/cypher/ast.zig` with binder validation; no logical plan type | `runtime.zig` interprets the AST over `backend.Backend`, pushing `PropertyFilter` into index seeks | `antfly.search` lowers to `SearchRequest` |
| Algebraic | `storage/db/algebraic/ir.zig` tensor programs with proofs | docfact, pathfact and join-fact folds | a side planner for aggregations, vector constraints and semiring traversal; no front end lowers to it, and `zig/ALGEBRAIC.md:812-847` scopes ranking and general joins out |

`zig/CYPHER.md:866-887` already states the target: SQL, Cypher and the JSON graph API
lower through catalog binding into a typed logical plan with shared planning and
execution. This design supplies the search half of that plan. It does not merge SQL's
relational tree, the Cypher runtime and the search pipeline into one IR; it gives them
three shared layers:

1. Expressions: SQL `ast.Scalar`. `select` already uses it; `computed`, `post_filter`,
   expression aggregations and `evaluate` move onto it, and Cypher expressions lower to
   it when pushed into search.
2. Predicates: one typed predicate tree for `query`, parsed once at admission and
   shipped to shards in a binary form, replacing `filter_query_json` strings. SQL
   `WHERE` and Cypher `WHERE` push the subset they can express into it; the rest stays
   residual in their own runtimes. Structured filters, graph node filters and context
   sources use the same tree.
3. A search plan: a typed operator list that replaces the flat `SearchRequest` and the
   hard-coded order:

   ```text
   Source(table | union | overlay)
     -> Filter(query)
     -> Retrieve(name, text | semantic | graph_metric | traverse(start = ref))*
     -> Fuse(method, weights)
     -> Rerank(graph_metric | model | evaluate)*
     -> Prune
     -> Aggregate(scope) -> PostFilter(expr) -> Sort -> Page -> Project(computed)
   ```

   Named sets are explicit: `$retrievers.<n>` after retrieval, `$fused` after fusion,
   `$hits` after paging. `Graph(name, op, start = ref)` operators have no fixed slot:
   each runs as soon as the set it starts from exists, so a graph operation on
   `$fused` runs before reranking (on shards when it can) and one on `$hits` runs after
   paging. A `traverse` retriever is the same operator feeding fusion. This replaces
   the per-path placement that makes `$query_results` ambiguous today. The planner
   decides which operators run on shards (filter, retrieve, fuse within the candidate
   window, shard-local graph metrics) and which on the coordinator.

The JSON request is the search plan's literal syntax. SQL `antfly_search` and the native
syntax in "SQL and Cypher" produce the same plan as a relation leaf with pushed
predicates and pushed `LIMIT`; Cypher `antfly.search` produces it as a seed operator.
Plans are equal when the requests are, which makes cross-front-end tests a direct
comparison of plans.

The JSON `graph` operations and the Cypher runtime remain separate engines. Lowering
`graph` `match` into `cypher.ast.Query`, as `GRAPH_TABLE` already does, is the
follow-up `zig/CYPHER.md:533-540` describes, and is out of scope here.

## Implementation

Stage keys lower at admission onto the fields the executor runs
(`zig/pkg/antfly-embedded/src/api/query_shape.zig`). Lowering runs in the public
parser, the storage-only validator, and every HTTP query ingress (table, global and
NDJSON, and the serverless table handler), before any code reads raw keys. The output
uses legacy public fields plus internal wire fields that only lowering emits:
`_embedding_limits` (per-retriever `k`), `_full_text_queries` (several text lists),
`_graph_retrievers` (ranked traversals) and `_list_filters` (per-list filters). Public
bodies may carry those under bounds, because ingress lowering runs before the public
forbidden-field check.

Implemented:

- `retrievers`: `text` (one or several lists, each with an optional index),
  `semantic` (shared text, template and effort, independent `k`, `min_distance` and `max_distance`), `graph_metric`, and
  `traverse`, which runs before fusion from another retriever's list, including another
  traversal (1 / (1 + path distance)), and keeps the request's membership filter.
- `traverse` retrievers on a multi-shard table run at the coordinator
  (`api/distributed_graph_retrievers.zig`; one group keeps the shard-local executor):
  one fanout returns every shard's lists with per-list scores, the coordinator rebuilds
  each list's global ranking, runs each traversal across every shard from the global
  list through `distributed_graph.executeCrossRangeGraphRetriever` (the cross-range
  engine `graph` operations use, seeded with `.identities`), and fuses every named set
  once with the same `graph_exec.fuseNamedSets` the shard-local executor calls.
  Request membership reaches traversal results through one id lookup across the
  groups, so it applies to the returned nodes only, as on one shard. Field sorts,
  cursors, text filters and hierarchy children fail closed with traversals, as they do
  on one shard.
- Per-retriever `filter` on text and semantic lists, resolved as the request filter AND
  the list filter; components with their own filter run unbatched.
- `fusion`, `rerank` (graph metric, then model, then evaluate), `computed`, `post_filter`
  (aggregations count every evaluated row), `_computed.<name>` orders and aggregations,
  pure computed values inside evaluation on the SQL scalar engine
  (`evaluate.projection`), `graph` with `$hits`, `$fused`, `$retrievers.<name>` and
  `$graph.<name>`, `execution.timeout_ms`/`profile`, `_id` prefix predicates.
- `_hierarchy.parent`/`level`/`artifact` predicates ordered by `_hierarchy.position`
  read units and members; `group_by.field` collapses on `_hierarchy.source|unit`.
- Semantic retrievers bind optional strict distances to the selected dense index
  before worker dispatch. A bound restricts individual neighbors before parent
  grouping, nested match collection and fusion. An omitted endpoint is open,
  including when another retriever sets it. Legacy requests can use
  `index_distance_bounds` or the existing global `distance_under` and
  `distance_over` fields. See the [hybrid search guide](../guides/hybrid-search.mdx).
- `reachable` and `similar` membership predicates in `query` (and anywhere else a
  structured filter is accepted: `filter_query`, `exclusion_query`, retriever `filter`,
  `_list_filters`). Both lower to a `doc_id` leaf (or `match_none`) under the request's
  apply-shared lock, before any filter-compilation code runs, so every existing filter
  resolver keeps working under disjuncts, `must_not`, and per-retriever filters without
  a new leaf kind: `reachable` is same-table BFS reachability from `start.keys` within
  `max_depth` hops (cross-table edge endpoints never match); `similar` is an exact
  range scan of a dense index (`search_effort: 1.0`, every active vector), not top-k.
  On chunk indexes the predicate admits a parent, so other chunks under that
  parent remain eligible. Member reads without shared document numbers apply
  the combined request and list predicate against parent identities.
  `similar.text` is embedded into `vector` at public admission with the index's own
  embedder; storage has none of its own and rejects a bare `text` leaf. Exceeding the
  traversal or range-scan work budget fails the request rather than truncating the
  matched set. A single group (and Lite) resolves both under its own lock. On several
  groups a shard holds only the edges whose source it owns, so the coordinator runs
  every `reachable` leaf of the request as one batch of cross-range traversals
  (`distributed_reachable.zig` over `distributed_graph.executeCrossRange`) and rewrites
  the leaves to `doc_id` before fanout; `similar` stays shard-local, since each shard's
  dense index holds exactly its own documents.
- The `_hierarchy` graph (`storage/db/hierarchy_graph.zig`): `_contains` edges from
  sources to units and members and from units to chunks, with `position`, `revision`
  and `artifact` properties, through the ordinary graph engine
  (`GraphQueryEngine.executeWithEdgeReaders`), Cypher, and the distributed coordinator.
- SQL `antfly_search` columns `_hierarchy_level`, `_hierarchy_parent`,
  `_hierarchy_artifact` and `_hierarchy_position`. Equality on parent, level and
  artifact pushes into the navigation scan, and `ORDER BY _hierarchy_position` is
  satisfied by it; a unit chunk's parent is the unit's artifact id, as in the graph.
- SQL pushes `WHERE` conjuncts on document columns into `antfly_search` and exposes
  `_score`; Cypher pushes `WHERE` conjuncts on the yielded node into `antfly.search` and
  takes `text` for its search text.
- `analyses` and `document_renderer` are removed from `QueryRequest`; `filter_prefix` is
  a plain string; embedded storage rejects `reranker` and `pruner`.
- The `evaluate` interpreter is gone. `compute`, `where`, `order_by` and `aggregations`
  compile onto the shared SQL scalar IR (`functions/evaluate_compiler.zig`, the same
  `sql/ast.zig` `Scalar` nodes `select`/`computed` use) and run batched through
  `sql/decision_eval.zig` against the `DecisionProvider`: each named `compute` binding,
  `where`, every `order_by` expression and every aggregation expression is its own
  `sql.Program`, evaluated over every candidate row at once so `ai_*` demands from
  different rows (and, within one wave, different call sites) share one provider batch.
  `evaluate.projection` keeps running first on the existing `select`-grammar SQL program
  (`api/field_projection.zig`); its outputs are visible to the rest of the stage as plain
  named values. `computed`'s SQL call form, `{"call": "ai_score", "args": [input,
  instructions, criteria, decider]}`, is accepted by the evaluation stage natively, side
  by side with the stage's named form (`instructions`/`criteria`/`decider` members), so
  lowering (`api/query_shape.zig` `decisionCall`) passes it straight through instead of
  translating it. Inference nested inside another call's input runs in later waves of
  the same batch, in `evaluate` and in `computed` alike; a nested call must produce text
  or JSON evidence. Each wave sends one provider batch per decider and question set.

- The shared IR (`storage/db/query/predicate.zig`, `api/query_plan.zig`). Admission
  parses each filter once into a typed predicate with the JSON trees storage reads
  (`SearchRequest.parsed_filter`/`parsed_exclusion`); the native doc-id, stored-filter,
  structured-filter, exact-identity, term-statistics, planning-statistics,
  result-shaping and algebraic/temporal constraint readers take it instead of parsing
  the string again. A parsed filter serves only a string equal to the one it was parsed
  from, so code that rewrites a request's filter falls back to parsing. Coordinators send
  it to shards as a compact lossless binary tree (`_filter_predicate`,
  `_exclusion_predicate`), which shards decode without tokenizing JSON; requests with
  doc-filter bindings, and filters rewritten after admission, still travel as JSON. SQL
  `antfly_search` pushdown builds typed predicates; Cypher `antfly.search` pushdown
  emits the same canonical encoding. Every request's typed plan is reported under
  `profile.plan`, and the coordinator rerank stages run in the order the plan gives
  (`SearchRequest.rerank_order`): `model` and `evaluate` in either order after the graph
  metric blend. A `$hits` graph operation that only a shard can run (pattern and match)
  is refused together with coordinator reranking, rather than reading the fused page.

- Every rerank order. `SearchRequest.rerank_order` orders all three stages; the graph
  metric blend runs inside retrieval when it is first, and otherwise at its position at
  the coordinator, which reads the window's published scores with one id-filtered
  fanout and blends them with the same `graph/metric_rerank.zig` selection.
- Global fusion. On several groups every request with traversal retrievers or more than
  one ranked list fuses once at the coordinator (`distributed_graph_retrievers.zig`
  `executeCoordinatorFusion`) in one round trip: shards keep their list windows but
  return their fused union with per-list scores (`fusion_union`), and the coordinator
  rebuilds each list's global ranking, cut to the window one node keeps, before
  traversals and fusion. Bodies and highlights come from the union; only nodes reached
  by traversal alone are read again. Coordinator stages (hit evaluation, a leading
  graph metric blend, a model reranker, pruning) take the candidate window
  (`control_contract.distributedShardLimit`) and run once after fusion; a leading
  graph metric blend moves from retrieval to the coordinator
  (`RerankOrder.graph_metric_at_coordinator`). `graph` operations fuse their base
  retrieval the same way before they run, and grouped hierarchy matches select their
  parent page with it before expanding the selected groups. Requests that never fuse
  several lists per shard keep the ordinary path: shards refuse field sorts and cursors
  with more than one list or any vector list, and `count_only` sums each shard's count
  of its own documents, which does not depend on ranking.
- Filters parsed once everywhere. Per-list filters, doc-filter bindings and graph node
  filters are parsed at admission into a set found by content
  (`SearchRequest.parsed_filters`); per-list filters compose their parsed parts, the
  algebraic resolver and the node-filter compiler read the parsed trees, and the storage
  search entry builds the parsed forms for callers that skip admission (context
  sources, embedded SQL and Cypher search, internal fan-outs). Privacy reads parse
  documents and policies, not query filters.

- Named relations. `$matches`, `$retrievers.<name>`, `$fused`, `$candidates`, `$hits` and
  `$graph.<name>` name the relations a request produces, as CTE names do in SQL;
  `hits`, `aggregations` and `graph` are outputs computed from them. A top-level
  aggregation reads one with `from` (`$matches` by default; `$candidates` for
  `_computed.<name>`). Lowering moves every other `from` into the coordinator-only
  `_relation_aggregations` (`SearchRequest.relation_aggregations_json`); the
  coordinator captures each relation's members where it exists
  (`SearchResult.relation_members`: retriever lists and the fused window in
  `executeCoordinatorFusion`, which a retriever reference routes through even on one
  group; the candidate window in `applyHitPostProcessing`), keeps the candidate window
  through retrieval when one is read, and after post-processing aggregates each
  relation with one id-filtered read through the ordinary aggregation engine
  (`query_post_processing.applyRelationAggregations`), so every aggregation type works
  over every relation.
- One relation namespace. Admission collects every relation a request reads, from
  aggregations and from `graph` start references, into `SearchRequest.captured_relations`;
  coordinator fusion and the storage search record exactly those, so a `graph`
  operation on any shard count starts from `$retrievers.<name>`, `$fused`,
  `$candidates`, `$hits` or `$graph.<name>` (`distributed_graph.resolveResultRefNodes`
  reads `relationMembers`). `_computed.<name>` aggregations read `$candidates` or
  `$hits` (`scope: hits` in the evaluate plan, aggregated over the returned page) and
  take `min` and `max` as well. Lite's `antfly_db_search_json` accepts `from` and
  computes every aggregation, ordinary ones over the full match set and relation ones
  over each relation's members.
- A query that names an index the table lacks, in a retriever, a `graph` operation, a
  traversal or a graph metric, fails with 404 `index_not_found` naming the index
  (`http_server.queryIndexCatalogState`), never a retryable `index_rebuilding`.
- The CLI takes the stage shape: `--text`, `--semantic`, `--query`, `--fusion`,
  `--rerank`, `--computed`, `--post-filter` and `--graph`; the older flags keep working
  and the two shapes don't mix in one command.
- Foreign PostgreSQL sources take `query` as membership (with `filter_query`) and
  translate the shared typed predicate (`foreign/filter.zig`), so the canonical
  `term`, `terms`, `range`, `exists`, `prefix` and `bool` forms push down as SQL; ranking
  stages are refused there.
- Docs, guides, the MCP `describe_query_request` examples and the retrieval skill
  lead with the stage keys.

Remaining:

- searchaf moves off the retired v0.2 hierarchy keys in antflydb/searchaf#197, which
  lands with its bundled runtime's upgrade (member traversal is newer than its current
  bundle).

## Compatibility

- v0.4: every old field and spelling is accepted. The new shape lowers onto the old
  executor fields at admission, so both run the same code. Responses carry no
  deprecation list: the CLI and SDK helpers still emit the old fields, and per-response
  warnings would fire on nearly every request. The spec describes each old field as an
  alias of its replacement, and docs and examples switch to the new shape and stop
  leading with `query_string`.
- v0.5: aliases are removed. SDK wrappers (`go/pkg/sdk`, `ts/packages/sdk`,
  `py/packages/sdk`, `rs/crates/sdk`) expose the new names only.
- Mixing an alias and its replacement in one request (`filter_query` with `query`
  `bool.filter`) conjoins them, as today; `merge_config` with `fusion`, or
  `select` with `computed`, is a 400.

## Order of work

0. Migrate searchaf off the retired v0.2 hierarchy keys before it picks up current
   Antfly: `read_document` and document artifacts become `hierarchy.children` reads
   with cursors, and search keeps `group_by`.
1. Spec cleanups with no behavior change: remove `analyses` and `document_renderer`;
   `computed`, `fusion`, `graph` and `$` reference aliases; `filter_prefix` as a
   predicate; `execution` grouping; structured examples.
2. `_hierarchy.*` pseudo-columns over the `_contains` edge and the navigation-scan
   planner rule; lower `hierarchy.children` onto them.
3. Canonical `query` grammar: field and path addressing, typed `range`, null semantics.
4. `retrievers` over the existing named-list executor; `fusion` weights by name.
5. `rerank` list with today's order as the default; one stage order on every path,
   with explicit `$fused`/`$hits` references and aggregations at a fixed point.
6. `computed` on the SQL scalar IR; `evaluate` as a rerank stage; `post_filter`;
   expression aggregations with scope.
7. `traverse` retrievers and fusion of traversal output; `order_by` over edge properties
   and cursors for `traverse`, which exposes `_contains` in the graph view and Cypher.
8. SQL and Cypher pushdown and native syntax.

## Spec drift

Fixed in the PR that adds this document:

- The spec permitted `read_requirements`, `table_target`, `select` and `params` with
  `hierarchy.children`; the parser rejects them. The spec now excludes them.
- `select` accepts `modulo`, `like`, `ilike`, `json_get` and `json_text`
  (`field_projection.zig` maps binary nodes onto `ast.Scalar.Binary`); the spec now
  lists them.
- `evaluate`'s 64 MiB working-memory bound is now documented.
- `MergeStrategy` no longer says fusion applies only to `semantic_search` with
  `full_text_search`.
- `reranker` and `pruner` document that embedded storage queries reject them.

`QueryRequest` examples in the specs lead with the stage shape and structured queries;
the alias fields appear only where they document themselves.

## Decisions

The four questions this design left open are settled:

- **Retrievers and composed sources fuse at two levels.** Each source table fuses its
  own retriever lists with `fusion`, because a retriever names that table's index and
  its scores mean nothing to another table; `fusion.sources` (`{"method": "rrf",
  "weights": {<table>: n}}`) then interleaves the per-source lists by weight / (60 +
  rank). It replaces `source_ranking: "rrf"`, which stays as its equal-weight alias
  and may not be combined with it (`composed_query.parseSourceFusion`).
- **Rerank stages run in list order and each `candidate_count` is a window.** The first
  stage's window is the retrieval window (`control_contract.distributedShardLimit`),
  and each later stage reranks the top of its predecessor's output, dropping the rest.
  A first stage without a count covers what later stages need (a model before
  `evaluate` orders every evaluated candidate); a later one inherits its predecessor's
  window. A later stage asking for more than its predecessor kept is a 400, so a
  cascade is always explicit (`RerankOrder.windows`/`validateWindows`); a model that
  inherits a window must still fit its provider's ceiling.
- **`traverse` scoring is fixed by default, with an expression escape hatch.**
  `score` is `path_cost` (the default, 1 / (1 + path distance)), `inverse_depth`, or
  `{"expression": ...}`, a pure computed value over `_traverse.depth`,
  `_traverse.path_cost`, `_traverse.edge_weight` and `_traverse.seed_score`
  (`api/traverse_score.zig`). The last two need `include_paths`; an expression that
  yields null scores 0. Both the storage path and the coordinator score through the
  same `NodeScoring`.
- **One-line retrievers are values only, at the top level.** `{"text": "raft
  snapshots"}` is a text retriever named `text` over every text field (`_all`), and
  `{"vector": [...]}` a semantic retriever named `vector` over the table's only
  eligible index (`query_shape.lowerShorthand`); together they are a hybrid request.
  They take no qualifiers: a field, an index, `k` or a filter uses the `retrievers`
  form, so every option has one spelling and the top level stays one key per stage.
  Inside `retrievers` a shorthand would be ambiguous with a retriever named `text`.
  Context sources take the same retriever-shaped query as `/query` (`retrievers`,
  `fusion`, `rerank`, `post_filter`, `graph`, and `query` for membership, which alone
  is the live filter); `text` + `text_field` and `vector` + `vector_index` stay as v0.4
  aliases for one retriever and keep their direct-search fast path. A bare `text`
  searches every text field, as the shorthand does.
- **`_all` means every text field.** A declared schema puts a field in `_all` only
  when `x-antfly-include-in-all` lists it, so the `text` shorthand on a typical
  schema'd table searched an empty field. When a schema feeds `_all` nothing, a text
  query on `_all` expands at query time to a `should` over the declared text fields
  plus `_all` itself (`search_exec.expandUnfedAllAlloc`). Nothing is reindexed, and
  tables that do feed `_all` are unchanged.
- **Aggregations over every match read columns, not documents.** The rerun that feeds
  ordinary aggregations sends `_doc_value_aggregations`; when each aggregated field is
  a declared single-valued typed doc-value column, the storage owner answers with
  hits whose stored body is just those values (`aggregation_doc_values.zig`), and the
  aggregation code runs unchanged over them. Shards ship compact rows instead of
  documents. Anything the columns cannot reproduce exactly (`terms` without
  `exclude_null`, `terms` on dates, cardinality, composite and significant terms,
  ranges, geo) keeps the stored documents, read with an on-demand JSON path lookup.
- **A score-only sort pages before it verifies rows.** Reciprocal rank fusion of
  composed sources orders each source by `_score` so its cursor can continue. The
  explicit sort used to verify the stored row of every candidate before paging; a
  score-only order now orders the scored candidates in memory and verifies only the
  requested window, widening it when rows are missing, like the unordered top-k.
- **An unnamed index is inferred only when exactly one fits.** An explicit `index`
  always wins. Otherwise lowering emits the placeholder `$auto` and the
  coordinator binds it before parsing (`index_selection.zig`, from
  `bindIndexAliases`): for query text, the table's only managed embeddings index (dense
  before sparse); for a vector, the only index of its dimension. None is 400
  `semantic_index_required`; several are 400 `ambiguous_semantic_index` with
  `candidates`; a text retriever without `index` on a table with several full-text
  indexes and none active is 400 `ambiguous_text_index`. Semantic retrieval never falls
  back to BM25, and an index that is rebuilding or whose embedder is down keeps its own
  error rather than handing over to another candidate. Embedded Lite binds the same way
  from its own catalog (`LiteSemanticResolver.bindIndexAliases`, sharing
  `index_selection.bindRequest`). Query text needs an index with an `embedder`, the
  same rule the managed embedder applies, so a raw vector index takes vectors only.
