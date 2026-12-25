from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.global_stateful_query_request_source_ranking import GlobalStatefulQueryRequestSourceRanking
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.autocomplete_query import AutocompleteQuery
    from ..models.bool_field_query import BoolFieldQuery
    from ..models.bool_query import BoolQuery
    from ..models.boolean_query import BooleanQuery
    from ..models.catalog_table_target import CatalogTableTarget
    from ..models.composed_query_source import ComposedQuerySource
    from ..models.conjunction_query import ConjunctionQuery
    from ..models.contains_query import ContainsQuery
    from ..models.date_range_string_query import DateRangeStringQuery
    from ..models.disjunction_query import DisjunctionQuery
    from ..models.doc_id_query import DocIdQuery
    from ..models.equals_query import EqualsQuery
    from ..models.fuzzy_query import FuzzyQuery
    from ..models.geo_bounding_box_query import GeoBoundingBoxQuery
    from ..models.geo_bounding_polygon_query import GeoBoundingPolygonQuery
    from ..models.geo_distance_query import GeoDistanceQuery
    from ..models.geo_shape_query import GeoShapeQuery
    from ..models.graph_metric_query import GraphMetricQuery
    from ..models.graph_metric_rerank import GraphMetricRerank
    from ..models.graph_queries import GraphQueries
    from ..models.ip_range_query import IPRangeQuery
    from ..models.join_clause import JoinClause
    from ..models.match_all_query import MatchAllQuery
    from ..models.match_none_query import MatchNoneQuery
    from ..models.match_phrase_query import MatchPhraseQuery
    from ..models.match_query import MatchQuery
    from ..models.matches_query import MatchesQuery
    from ..models.merge_config import MergeConfig
    from ..models.multi_match_query import MultiMatchQuery
    from ..models.multi_phrase_query import MultiPhraseQuery
    from ..models.numeric_range_query import NumericRangeQuery
    from ..models.phrase_query import PhraseQuery
    from ..models.prefix_query import PrefixQuery
    from ..models.pruner import Pruner
    from ..models.query_evaluation import QueryEvaluation
    from ..models.query_execution import QueryExecution
    from ..models.query_fusion import QueryFusion
    from ..models.query_hierarchy import QueryHierarchy
    from ..models.query_highlight import QueryHighlight
    from ..models.query_request_aggregations import QueryRequestAggregations
    from ..models.query_request_computed import QueryRequestComputed
    from ..models.query_request_embeddings import QueryRequestEmbeddings
    from ..models.query_request_foreign_sources import QueryRequestForeignSources
    from ..models.query_request_index_distance_bounds import QueryRequestIndexDistanceBounds
    from ..models.query_request_params import QueryRequestParams
    from ..models.query_request_post_filter import QueryRequestPostFilter
    from ..models.query_request_query import QueryRequestQuery
    from ..models.query_request_retrievers import QueryRequestRetrievers
    from ..models.query_request_select import QueryRequestSelect
    from ..models.query_rerank_stage import QueryRerankStage
    from ..models.query_string_query import QueryStringQuery
    from ..models.reachable_query import ReachableQuery
    from ..models.read_requirements import ReadRequirements
    from ..models.regexp_query import RegexpQuery
    from ..models.reranker_config import RerankerConfig
    from ..models.search_read_requirement import SearchReadRequirement
    from ..models.similar_query import SimilarQuery
    from ..models.sort_field import SortField
    from ..models.term_query import TermQuery
    from ..models.term_range_query import TermRangeQuery
    from ..models.wildcard_query import WildcardQuery


T = TypeVar("T", bound="GlobalStatefulQueryRequest")


@_attrs_define
class GlobalStatefulQueryRequest:
    """A stateful global query. Specify a table target or a composed source.

    Attributes:
        execution (QueryExecution | Unset): Execution controls; these affect admitted work, never predicate meaning or
            read freshness.
        read_requirements (ReadRequirements | Unset): Freshness requirements for writable Iceberg reads. Search supports
            accepted and published (default accepted); SQL supports accepted and committed (default committed). Unsupported
            visibility modes fail explicitly. A pinned transaction snapshot never advances to satisfy a newer receipt.
        remote_snapshot (str | Unset): Opaque retained snapshot token returned by an ordered native or external-table
            query. Echo with search_after or search_before. Native and lake cuts expire within the configured retention
            period (default five minutes; maximum one hour); missing, expired or incompatible generations return 409. Also
            supported when resuming hierarchy.children; its revision-bound ascending position cursor remains required.
        evaluate (QueryEvaluation | Unset): Evaluate expressions after global retrieval merging, before final
            offset/limit. Candidates require candidate_count; matches require
            max_rows and fail if the full qualifying population exceeds that budget.
            Cursor pagination, pruning, and ordinary aggregations cannot be combined
            with evaluation. A reranker may order the candidates first (candidates
            scope only). NULL inputs skip inference; errors fail.
            Evaluation working memory is bounded at 64 MiB per request; exceeding it
            fails with a decision limit error instead of returning partial results.
            Embedded storage queries reject evaluation.
        table_target (CatalogTableTarget | Unset): An explicit native table target. Components are literal names; dots
            do not qualify a string table name.
        table (str | Unset): Name of the table to query; mutually exclusive with source. Example: wikipedia.
        query (QueryRequestQuery | Unset): Canonical public query AST. Prefer this field for new clients.

            Boolean clauses are normalized before planning:
            - `bool.must` is scoring query input.
            - `bool.filter` is non-scoring query input.
            - `bool.must_not` is non-scoring exclusion query input.

            Filter branches accept the same query variants as `filter_query` and
            `exclusion_query`. Structured clauses use the native document-value
            path; text clauses are resolved through the text index before scoring.
             Example: {'bool': {'must': [{'match': {'field': 'body', 'text': 'computer'}}], 'filter': [{'term': {'path':
            '/tenant', 'value': 'acme'}}], 'must_not': [{'exists': {'path': '/deleted_at'}}]}}.
        text (str | Unset): Shorthand for one text retriever named `text` matching every text field:
            `{"text": "raft snapshots"}` is
            `{"retrievers": {"text": {"text": {"query": {"match": {"field": "_all", "text": "raft snapshots"}}}}}}`.
            May not be combined with `retrievers`; with `vector`, the two lists are fused
            like any two retrievers. To scope a field or name an index, use the
            `retrievers` form.
             Example: raft snapshots.
        vector (list[float] | Unset): Shorthand for one semantic retriever named `vector` over the table's only
            embeddings index of the vector's dimension (400 `semantic_index_required`
            when none fits, `ambiguous_semantic_index` when several do). May not be
            combined with `retrievers`; to name the index, use the `retrievers` form.
        retrievers (QueryRequestRetrievers | Unset): Named ranked sources. Each retriever produces one ranked list; with
            several,
            `fusion` combines them. When retrievers are present, `query` decides
            membership only and never scores. Replaces `full_text_search`,
            `full_text_index`, `semantic_search`, `embeddings`, `indexes`,
            `embedding_template`, `search_effort`, `distance_under`, `distance_over`,
            `index_distance_bounds` and `graph_metric`, which remain accepted as aliases through v0.4 but may
            not be combined with `retrievers`. Graph operations reference a
            retriever's list as `$retrievers.<name>`.
             Example: {'title_and_body': {'text': {'query': {'match': {'field': 'body', 'text': 'raft snapshots'}}}},
            'body_vectors': {'semantic': {'index': 'body_embedding', 'text': 'raft snapshots', 'k': 100}}}.
        fusion (QueryFusion | Unset): Combines retriever lists; replaces `merge_config`.
        rerank (list[QueryRerankStage] | Unset): Ordered stages over the fused candidates, each at most once, run in the
            order given: a `graph_metric` blend, a `model` cross-encoder and an
            `evaluate` stage. Replaces `graph_metric_rerank`, `reranker` and the
            candidate window of `evaluate`.
        computed (QueryRequestComputed | Unset): Named computed values returned in `_computed`, in the `select` grammar
            (ProjectionExpression). Pure expressions run after paging. Inference calls
            (`ai_decide`, `ai_choice`, `ai_score`, `ai_probability`) take the positional
            arguments of the SQL functions, for example
            `{"call": "ai_score", "args": [{"field": "body"}, {"literal": "Severity"},
            {"literal": ["low", "high"]}, {"literal": "default"}]}`. They and the values
            that `post_filter`, `order_by` or an aggregation reference run over the
            candidates of an `evaluate` rerank stage before paging. Order or aggregate on a value with the field path
            `_computed.<name>`. Replaces `select` and `evaluate.compute`.
        post_filter (QueryRequestPostFilter | Unset): Predicate over computed values, applied after ranking and after
            aggregations, as in Elasticsearch: hits are filtered, facet counts are
            not. Requires an `evaluate` rerank stage. Uses the `evaluate.where`
            grammar.
        graph (GraphQueries | Unset): Named canonical graph operations. When graph_queries is present it must contain at
            least one operation. A request may contain at most 64 operations, of which at most eight may be MATCH
            operations. Keys use the versioned GraphIdentifier policy.
        full_text_search (AutocompleteQuery | BooleanQuery | BoolFieldQuery | BoolQuery | ConjunctionQuery |
            ContainsQuery | DateRangeStringQuery | DisjunctionQuery | DocIdQuery | EqualsQuery | FuzzyQuery |
            GeoBoundingBoxQuery | GeoBoundingPolygonQuery | GeoDistanceQuery | GeoShapeQuery | IPRangeQuery | MatchAllQuery
            | MatchesQuery | MatchNoneQuery | MatchPhraseQuery | MatchQuery | MultiMatchQuery | MultiPhraseQuery |
            NumericRangeQuery | PhraseQuery | PrefixQuery | QueryStringQuery | ReachableQuery | RegexpQuery | SimilarQuery |
            TermQuery | TermRangeQuery | Unset | WildcardQuery):
        consistency (SearchReadRequirement | Unset):
        full_text_index (str | Unset): Full-text index used by `full_text_search` and by scoring text clauses in
            `query`.
            Use this to query a named document- or artifact-backed full-text index. The selected
            index must exist and have type `full_text`. Omit this field to use the table's active
            schema full-text index, preserving v0.2 behavior. Structured document filters continue
            to use the active schema index even when retrieval uses a named artifact index. This
            selector is invalid without `full_text_search` or a scoring text clause in `query` and
            receives HTTP 422. This semantic relationship is enforced after the recursive query AST
            is normalized; OpenAPI presence checks cannot accurately distinguish scoring clauses
            from filter-only or exclusion-only trees.
             Example: document_text.
        semantic_search (str | Unset): Natural language query for vector similarity search. Results are ranked by
            semantic similarity
            to the query and can be combined with full_text_search using Reciprocal Rank Fusion (RRF).

            The semantic_search string is automatically embedded using the configured embedding model
            for the specified indexes. UTF-8 input is limited to 1 MiB. Use `embedding_template` for
            multimodal queries.
             Example: artificial intelligence and machine learning applications.
        embedding_template (str | Unset): Optional Handlebars template for multimodal embedding of the semantic_search
            query.
            The template has access to `this` which contains the semantic_search string value.

            UTF-8 template input is limited to 64 KiB.

            Use this when you want to embed template-time multimodal content instead of
            just text. The template is rendered using dotprompt with access to remote content helpers.

            **Available Helpers**:
            - `remoteMedia url=<url>` - Fetches and embeds remote images/media
            - `remotePDF url=<url>` - **Deprecated.** Fetches and extracts text from born-digital PDFs
            - `remoteText url=<url>` - Fetches and includes remote text content

            Use a `document_extraction` asset producer when PDF pages and chunks must be persisted
            and reprocessed. `remoteMedia` and the other helpers only prepare template-time inference input.

            **Examples**:
            - Legacy PDF search: `{{remotePDF url=this}}`
            - Image search: `{{remoteMedia url=this}}`
            - Mixed: `Search for: {{this}} {{#if this}}{{remoteMedia url=this}}{{/if}}`

            When not specified, the semantic_search string is embedded as plain text.
             Example: {{remoteMedia url=this}}.
        indexes (list[str] | Unset): Embedding index names selected for `semantic_search` or explicit `embeddings`.
            Dense and sparse indexes are supported when the corresponding query representation is
            supplied. Provisioned deployments require at least one index for `semantic_search`;
            serverless may infer its single published dense index when this field is omitted. When
            `embeddings` is supplied without this field, the embedding map keys select the indexes.
            Provisioned results from multiple indexes are merged using RRF. Serverless currently
            executes at most one dense and one sparse index per request; it rejects multiple
            same-kind selectors and omitted selectors when more than one corresponding index is
            published rather than choosing an index by catalog order.
             Example: ['title_body_nomic', 'description_embedding'].
        filter_prefix (str | Unset): Filter results by key prefix. Only returns documents whose keys start with this
            string.
            Applied before scoring to improve performance. The prefix is the literal key text,
            not base64. Prefer `{"prefix": {"field": "_id", "value": "tenant:acme:"}}` inside
            `query`, which lowers to this field.

            Common use cases:
            - Multi-tenant filtering: `"tenant:acme:"`
            - User-specific data: `"user:123:"`
            - Document type filtering: `"article:"`
        filter_query (AutocompleteQuery | BooleanQuery | BoolFieldQuery | BoolQuery | ConjunctionQuery | ContainsQuery |
            DateRangeStringQuery | DisjunctionQuery | DocIdQuery | EqualsQuery | FuzzyQuery | GeoBoundingBoxQuery |
            GeoBoundingPolygonQuery | GeoDistanceQuery | GeoShapeQuery | IPRangeQuery | MatchAllQuery | MatchesQuery |
            MatchNoneQuery | MatchPhraseQuery | MatchQuery | MultiMatchQuery | MultiPhraseQuery | NumericRangeQuery |
            PhraseQuery | PrefixQuery | QueryStringQuery | ReachableQuery | RegexpQuery | SimilarQuery | TermQuery |
            TermRangeQuery | Unset | WildcardQuery):
        exclusion_query (AutocompleteQuery | BooleanQuery | BoolFieldQuery | BoolQuery | ConjunctionQuery |
            ContainsQuery | DateRangeStringQuery | DisjunctionQuery | DocIdQuery | EqualsQuery | FuzzyQuery |
            GeoBoundingBoxQuery | GeoBoundingPolygonQuery | GeoDistanceQuery | GeoShapeQuery | IPRangeQuery | MatchAllQuery
            | MatchesQuery | MatchNoneQuery | MatchPhraseQuery | MatchQuery | MultiMatchQuery | MultiPhraseQuery |
            NumericRangeQuery | PhraseQuery | PrefixQuery | QueryStringQuery | ReachableQuery | RegexpQuery | SimilarQuery |
            TermQuery | TermRangeQuery | Unset | WildcardQuery):
        aggregations (QueryRequestAggregations | Unset): Aggregation requests for computing metrics and bucketing
            results.
            Each key is a user-defined name for the aggregation, and the value specifies the aggregation configuration.

            When `hierarchy.group_by` is present, aggregations operate on the complete
            set of top-level grouped source or unit records. Nested `group_by.matches` are
            bounded evidence projections and are not counted as aggregation rows.

            Supports metric aggregations (sum, avg, min, max, count, stats, cardinality),
            bucketing aggregations (terms, range, date_range, histogram, date_histogram),
            geo aggregations (geohash_grid, geo_distance), and analytics (significant_terms).

            Example:
            ```json
            {
              "price_stats": {
                "type": "stats",
                "field": "price"
              },
              "categories": {
                "type": "terms",
                "field": "category",
                "size": 10
              }
            }
            ```
        embeddings (QueryRequestEmbeddings | Unset): Pre-computed embeddings to use for semantic searches instead of
            embedding the semantic_search string.
            The keys are the index names. Values can be either:
            - **Dense (array)**: an array of floats, e.g. `[0.1, 0.2, 0.3]`
            - **Dense (packed)**: a base64 string of little-endian float32 bytes (~4x more compact)
            - **Sparse**: an object with `indices` (array of ints) and `values` (array of floats),
              e.g. `{"indices": [1, 5, 100], "values": [0.3, 0.7, 0.1]}`
            - **Sparse (packed)**: an object with `packed_indices` (base64 uint32 LE) and `packed_values` (base64 float32
            LE)

            Use when you've already generated embeddings on the client side to avoid redundant embedding calls.
        search_effort (float | Unset): Controls the vector search recall/latency tradeoff for semantic searches.

            - `0.0` = fastest, lowest recall
            - `0.5` = balanced default
            - `1.0` = exact dense top-k over the eligible indexed vectors

            Full effort on dense HBC indexes establishes exactness using certified bounds and
            authoritative scoring. It may examine every eligible vector;
            latency scales with corpus size and can be substantially higher
            than approximate search at values below `1.0`.

            When omitted, Antfly uses the balanced default effort (`0.5`) unless
            lower-level vector search overrides are provided internally.
             Default: 0.5. Example: 0.5.
        select (QueryRequestSelect | Unset): Pure named output expressions evaluated after final filtering, ranking and
            pagination; returned in _computed. Compatible with fields, which selects stored _source. Uses the SQL scalar
            engine and lazy CASE branches. Aliases may reference other select aliases with ref; cycles and collisions with
            evaluate.compute are rejected. Does not change hit membership or paging.
        params (QueryRequestParams | Unset): Request-local values bound by select expressions through param. Parameters
            are data, never executable expressions or read grants. The serialized parameter object is limited to 1 MiB and
            1024 named parameters.
        fields (list[str] | Unset): List of fields to include in the results. If not specified, all fields are returned.
            Use to reduce response size and improve performance. This field is required when
            hierarchy.group_by is present so a grouped query cannot accidentally hydrate an
            entire grouped document. Use an empty array for identity-only groups.
            This projection is also required for hierarchy.children traversal.
             Example: ['title', 'url', 'summary', 'created_at'].
        hierarchy (QueryHierarchy | Unset): Returns direct index matches with optional projected ancestor context, or
            groups
            those matches at a hierarchy level through `group_by`. A group's nested `matches`
            projection is independently bounded and defaults to three hits while the top-level
            `limit` continues to control the number of groups.

            `children` is a separate sequential-browsing operation. It enumerates every unit
            in the selected source revision, including units with no searchable chunk, and uses
            the top-level `_sort`/`search_after` cursor contract. For member traversal,
            `filter_query` applies to source parents before any artifact enumeration;
            it never filters member payloads or changes the member pagination order.

            Ancestor and nested-match field projections are always explicit to keep response
            size predictable. The presence of this object selects the canonical contract:
            without `group_by` or `children`, including when the object is empty, direct index
            matches are returned. `ancestors` only controls projected context and never changes result
            cardinality. Omitting `hierarchy` also returns direct index matches.
        highlight (QueryHighlight | Unset): Ask for highlighted fragments of the stored fields matched by
            `full_text_search` and by named full-text queries. Matches are located
            by re-analyzing the stored value with the field's analyzer, so stemmed
            and stop-word-filtered terms highlight the surface form. `prefix`,
            `wildcard`, `regexp`, and `fuzzy` clauses mark whole tokens; `match`,
            `match_phrase`, or `prefix` on a `substring` companion
            (`field._substring`) marks the exact contained bytes, including
            matches that span two adjacent words.
        limit (int | Unset): Maximum number of top-level results to return. For semantic_search, this is the topk
            parameter.
            This does not limit nested matches attached through hierarchy.group_by.matches;
            use hierarchy.group_by.matches.limit for that. Default varies by query type (typically 10).
            Queries using hierarchy.group_by.matches are limited to 100 top-level groups
            and a groups-times-matches execution budget of 1,000.
             Example: 20.
        offset (int | Unset): Number of results to skip for pagination. Supported for text-backed,
            match_all, and filter-only requests. Approximate semantic requests do
            not support offset on their own. Semantic and hybrid requests support
            it when a reranker is configured: Antfly retrieves a bounded candidate
            window and applies offset after coordinator-owned reranking.
        timeout_ms (int | Unset): Optional query execution deadline in milliseconds. The server applies this as a
            cooperative deadline across query planning, search execution, aggregation reruns,
            sorting, and response post-processing. If the deadline expires before the query
            completes, the HTTP API returns 504. When omitted, semantic query embedding planning
            and provider I/O use a 30-second default deadline.
             Example: 5000.
        order_by (list[SortField] | Unset): Sort order for results. Array of sort fields with direction.
            Antfly appends `_id` ascending as a stable tie-breaker when it is omitted.
            Hierarchy child traversal requires `_hierarchy.position` ascending; its opaque,
            sortable value is bound to the complete source hierarchy revision.
            Supported for exact text-backed, match_all, and filter-only requests
            when each non-`_id` field is a mapped exact scalar field with sortable
            native doc-value coverage. Sortable mapping types are keyword,
            numeric/number/integer, boolean/bool, datetime/date/timestamp, and
            link. Declare the field with `x-antfly-field` and `sortable: true`;
            `x-antfly-types` shorthand declarations alone are not sortable.
            Analyzed `text` fields and `search_as_you_type`, geo, embedding,
            blob, html, object, and array fields are not directly sortable; sort
            on an exact scalar mapping such as `title.keyword` instead. Requests
            that cannot be executed through an exact native sort path return 422
            rather than falling back to stored JSON sorting. Semantic searches
            are always sorted by similarity score. Not supported when `count` is true.
             Example: [{'field': 'created_at', 'desc': True}, {'field': 'score', 'desc': True}].
        search_after (list[Any] | Unset): Cursor for forward pagination. Pass the `_sort` values from the last hit
            of the previous page exactly, including the appended `_id` tie-breaker.
            Values preserve their JSON types; for example numbers remain numbers,
            booleans remain booleans, and strings remain strings. Cursor values
            must be replayable JSON scalars; nulls, arrays, objects, and non-finite
            numbers are rejected.
            Mutually exclusive with `offset`.
            When `order_by` is omitted, Antfly uses `_id` ascending as the effective
            order and the cursor tuple must contain exactly one `_id` string.
            Supported for exact text-backed, match_all, and filter-only requests;
            not supported for semantic_search or count-only requests.
            For hierarchy child traversal, a cursor whose source-artifact revision
            changed returns `409 hierarchy_cursor_stale`; restart the same traversal
            without `search_after` rather than retrying the stale tuple.
        search_before (list[Any] | Unset): Cursor for backward pagination. Pass the `_sort` values from the first hit
            of the current page exactly, including the appended `_id` tie-breaker.
            Values preserve their JSON types; for example numbers remain numbers,
            booleans remain booleans, and strings remain strings. Cursor values
            must be replayable JSON scalars; nulls, arrays, objects, and non-finite
            numbers are rejected.
            Mutually exclusive with `offset`.
            When `order_by` is omitted, Antfly uses `_id` ascending as the effective
            order and the cursor tuple must contain exactly one `_id` string.
            Supported for exact text-backed, match_all, and filter-only requests;
            not supported for semantic_search or count-only requests.
        index_distance_bounds (QueryRequestIndexDistanceBounds | Unset): Bounds keyed by selected dense index name for
            semantic_search or embeddings.
            Apply before grouping, ranking and fusion. Unlisted indexes remain unbounded.
            Cannot be combined with distance_under or distance_over.
            With retrievers, set max_distance or min_distance directly on each semantic retriever instead.
             Example: {'video_visual_vectors_v2': {'max_distance': 0.3}}.
        distance_under (float | Unset): Maximum distance threshold for semantic similarity search. Results with distance
            greater than or equal to this value are excluded. Lower distances indicate higher similarity.

            Useful for filtering out low-confidence matches.
             Example: 0.5.
        distance_over (float | Unset): Minimum distance threshold for semantic similarity search. Results with distance
            less than or equal to this value are excluded.

            Useful for excluding near-exact duplicates or finding dissimilar documents.
             Example: 0.1.
        merge_config (MergeConfig | Unset): Configuration for result fusion when combining multiple search indexes.
        count (bool | Unset): If true, returns only the total count of matching documents without retrieving the actual
            documents.
            Useful for pagination and displaying result counts. Count-only requests
            do not return an ordered result page, so `order_by`, `search_after`,
            and `search_before` are not supported when this is true.
        profile (bool | Unset): If true, includes detailed execution profiling in the response.
            Adds a `profile` object with per-phase timing breakdowns, shard statistics,
            join metadata, reranker stats, and merge details.
            Has minor performance overhead — not recommended for production traffic.
        reranker (RerankerConfig | Unset): A unified configuration for a reranking provider. Example: {'provider':
            'cohere', 'model': 'rerank-v4.0-pro', 'field': 'content'}.
        graph_metric (GraphMetricQuery | Unset): Reads a published graph metric. Score-bearing graph metric queries on
            multi-shard tables require a globally coordinated metric snapshot and otherwise return
            graph_metric_global_materialization_required instead of merging mathematically incompatible shard-local scores.
        graph_metric_rerank (GraphMetricRerank | Unset): Blends a published graph metric into hit scores. Multi-shard
            tables require a globally coordinated metric snapshot and otherwise return
            graph_metric_global_materialization_required.
        graph_queries (GraphQueries | Unset): Named canonical graph operations. When graph_queries is present it must
            contain at least one operation. A request may contain at most 64 operations, of which at most eight may be MATCH
            operations. Keys use the versioned GraphIdentifier policy.
        pruner (Pruner | Unset): Configuration for pruning search results based on score quality.
            Helps filter out low-relevance results in RAG pipelines by detecting
            score gaps or deviations from top results. Pruning runs once on the
            globally merged score domain, after reranking when a reranker is
            configured and before offset/limit paging.
        join (JoinClause | Unset): Configuration for joining data from another table.
            Supports inner, left, and right joins with automatic strategy selection.
        foreign_sources (QueryRequestForeignSources | Unset): Map of table name to foreign data source configuration for
            query-time federated access.
            When a table name referenced in this query (or in a join's `right_table`) appears as a key
            here, the query is routed to the external database instead of Antfly shards.

            This enables joining Antfly search results with structured relational data (customer records,
            product catalogs, etc.) without ingesting that data into Antfly.

            **Supported operations on foreign tables:** `query` (membership; also the v0.4 `filter_query` alias),
            filter_prefix, field selection,
            order_by, limit/offset, joins (including nested joins and joins between two foreign tables),
            and the `stats`, `terms`, `count`, `sum`, `avg`, `min`, and `max` aggregations, which run as
            SQL in PostgreSQL. Other aggregation types and sub-aggregations return 422.
            **Not supported when the foreign table drives the query:** `retrievers` and the other ranking
            stages (`fusion`, `rerank`), `graph`, search_after.

            **Example - Join Antfly products with Postgres customers:**
            ```json
            {
              "table": "products",
              "query": {"term": {"field": "category", "value": "electronics"}},
              "join": {
                "right_table": "pg_customers",
                "on": {"left_field": "customer_id", "right_field": "id"}
              },
              "foreign_sources": {
                "pg_customers": {
                  "type": "postgres",
                  "dsn": "${secret:pg_dsn}",
                  "postgres_table": "customers"
                }
              }
            }
            ```
        source (ComposedQuerySource | Unset): Specify exactly one of saved, union or overlay. Union preserves duplicates
            and table provenance. Overlay suppresses replaced base keys and tombstones before ranking using indexed
            unfiltered change lookups. Inputs are streamed in bounded pages; result pages allow at most 4096 hits. Large
            overlay totals are lower bounds unless count is explicitly requested; exact count streams the full visible
            relation within the request deadline.
        source_ranking (GlobalStatefulQueryRequestSourceRanking | Unset): Explicit reciprocal rank scoring across source
            lists after visibility resolution, with constant 60 and equal source weights. Alias of `fusion.sources` with
            method rrf, which also takes per-source weights; the two may not be combined. Shared corpus BM25 is not
            implemented.
        source_cursor (str | Unset): Opaque composed continuation retaining per-leaf native generations or archive
            publications and accepted WAL cuts for the configured retention period from their creation (default five
            minutes; maximum one hour). Publication and restart preserve the cut. Authorization, policy, recipe, source and
            table incarnation changes invalidate it. Leaf search_after/search_before tuples are unsupported.
    """

    execution: QueryExecution | Unset = UNSET
    read_requirements: ReadRequirements | Unset = UNSET
    remote_snapshot: str | Unset = UNSET
    evaluate: QueryEvaluation | Unset = UNSET
    table_target: CatalogTableTarget | Unset = UNSET
    table: str | Unset = UNSET
    query: QueryRequestQuery | Unset = UNSET
    text: str | Unset = UNSET
    vector: list[float] | Unset = UNSET
    retrievers: QueryRequestRetrievers | Unset = UNSET
    fusion: QueryFusion | Unset = UNSET
    rerank: list[QueryRerankStage] | Unset = UNSET
    computed: QueryRequestComputed | Unset = UNSET
    post_filter: QueryRequestPostFilter | Unset = UNSET
    graph: GraphQueries | Unset = UNSET
    full_text_search: (
        AutocompleteQuery
        | BooleanQuery
        | BoolFieldQuery
        | BoolQuery
        | ConjunctionQuery
        | ContainsQuery
        | DateRangeStringQuery
        | DisjunctionQuery
        | DocIdQuery
        | EqualsQuery
        | FuzzyQuery
        | GeoBoundingBoxQuery
        | GeoBoundingPolygonQuery
        | GeoDistanceQuery
        | GeoShapeQuery
        | IPRangeQuery
        | MatchAllQuery
        | MatchesQuery
        | MatchNoneQuery
        | MatchPhraseQuery
        | MatchQuery
        | MultiMatchQuery
        | MultiPhraseQuery
        | NumericRangeQuery
        | PhraseQuery
        | PrefixQuery
        | QueryStringQuery
        | ReachableQuery
        | RegexpQuery
        | SimilarQuery
        | TermQuery
        | TermRangeQuery
        | Unset
        | WildcardQuery
    ) = UNSET
    consistency: SearchReadRequirement | Unset = UNSET
    full_text_index: str | Unset = UNSET
    semantic_search: str | Unset = UNSET
    embedding_template: str | Unset = UNSET
    indexes: list[str] | Unset = UNSET
    filter_prefix: str | Unset = UNSET
    filter_query: (
        AutocompleteQuery
        | BooleanQuery
        | BoolFieldQuery
        | BoolQuery
        | ConjunctionQuery
        | ContainsQuery
        | DateRangeStringQuery
        | DisjunctionQuery
        | DocIdQuery
        | EqualsQuery
        | FuzzyQuery
        | GeoBoundingBoxQuery
        | GeoBoundingPolygonQuery
        | GeoDistanceQuery
        | GeoShapeQuery
        | IPRangeQuery
        | MatchAllQuery
        | MatchesQuery
        | MatchNoneQuery
        | MatchPhraseQuery
        | MatchQuery
        | MultiMatchQuery
        | MultiPhraseQuery
        | NumericRangeQuery
        | PhraseQuery
        | PrefixQuery
        | QueryStringQuery
        | ReachableQuery
        | RegexpQuery
        | SimilarQuery
        | TermQuery
        | TermRangeQuery
        | Unset
        | WildcardQuery
    ) = UNSET
    exclusion_query: (
        AutocompleteQuery
        | BooleanQuery
        | BoolFieldQuery
        | BoolQuery
        | ConjunctionQuery
        | ContainsQuery
        | DateRangeStringQuery
        | DisjunctionQuery
        | DocIdQuery
        | EqualsQuery
        | FuzzyQuery
        | GeoBoundingBoxQuery
        | GeoBoundingPolygonQuery
        | GeoDistanceQuery
        | GeoShapeQuery
        | IPRangeQuery
        | MatchAllQuery
        | MatchesQuery
        | MatchNoneQuery
        | MatchPhraseQuery
        | MatchQuery
        | MultiMatchQuery
        | MultiPhraseQuery
        | NumericRangeQuery
        | PhraseQuery
        | PrefixQuery
        | QueryStringQuery
        | ReachableQuery
        | RegexpQuery
        | SimilarQuery
        | TermQuery
        | TermRangeQuery
        | Unset
        | WildcardQuery
    ) = UNSET
    aggregations: QueryRequestAggregations | Unset = UNSET
    embeddings: QueryRequestEmbeddings | Unset = UNSET
    search_effort: float | Unset = 0.5
    select: QueryRequestSelect | Unset = UNSET
    params: QueryRequestParams | Unset = UNSET
    fields: list[str] | Unset = UNSET
    hierarchy: QueryHierarchy | Unset = UNSET
    highlight: QueryHighlight | Unset = UNSET
    limit: int | Unset = UNSET
    offset: int | Unset = UNSET
    timeout_ms: int | Unset = UNSET
    order_by: list[SortField] | Unset = UNSET
    search_after: list[Any] | Unset = UNSET
    search_before: list[Any] | Unset = UNSET
    index_distance_bounds: QueryRequestIndexDistanceBounds | Unset = UNSET
    distance_under: float | Unset = UNSET
    distance_over: float | Unset = UNSET
    merge_config: MergeConfig | Unset = UNSET
    count: bool | Unset = UNSET
    profile: bool | Unset = UNSET
    reranker: RerankerConfig | Unset = UNSET
    graph_metric: GraphMetricQuery | Unset = UNSET
    graph_metric_rerank: GraphMetricRerank | Unset = UNSET
    graph_queries: GraphQueries | Unset = UNSET
    pruner: Pruner | Unset = UNSET
    join: JoinClause | Unset = UNSET
    foreign_sources: QueryRequestForeignSources | Unset = UNSET
    source: ComposedQuerySource | Unset = UNSET
    source_ranking: GlobalStatefulQueryRequestSourceRanking | Unset = UNSET
    source_cursor: str | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        from ..models.autocomplete_query import AutocompleteQuery
        from ..models.bool_field_query import BoolFieldQuery
        from ..models.bool_query import BoolQuery
        from ..models.boolean_query import BooleanQuery
        from ..models.conjunction_query import ConjunctionQuery
        from ..models.contains_query import ContainsQuery
        from ..models.date_range_string_query import DateRangeStringQuery
        from ..models.disjunction_query import DisjunctionQuery
        from ..models.doc_id_query import DocIdQuery
        from ..models.equals_query import EqualsQuery
        from ..models.fuzzy_query import FuzzyQuery
        from ..models.geo_bounding_box_query import GeoBoundingBoxQuery
        from ..models.geo_bounding_polygon_query import GeoBoundingPolygonQuery
        from ..models.geo_distance_query import GeoDistanceQuery
        from ..models.geo_shape_query import GeoShapeQuery
        from ..models.ip_range_query import IPRangeQuery
        from ..models.match_all_query import MatchAllQuery
        from ..models.match_none_query import MatchNoneQuery
        from ..models.match_phrase_query import MatchPhraseQuery
        from ..models.match_query import MatchQuery
        from ..models.matches_query import MatchesQuery
        from ..models.multi_match_query import MultiMatchQuery
        from ..models.multi_phrase_query import MultiPhraseQuery
        from ..models.numeric_range_query import NumericRangeQuery
        from ..models.phrase_query import PhraseQuery
        from ..models.prefix_query import PrefixQuery
        from ..models.query_string_query import QueryStringQuery
        from ..models.reachable_query import ReachableQuery
        from ..models.regexp_query import RegexpQuery
        from ..models.term_query import TermQuery
        from ..models.term_range_query import TermRangeQuery
        from ..models.wildcard_query import WildcardQuery

        execution: dict[str, Any] | Unset = UNSET
        if not isinstance(self.execution, Unset):
            execution = self.execution.to_dict()

        read_requirements: dict[str, Any] | Unset = UNSET
        if not isinstance(self.read_requirements, Unset):
            read_requirements = self.read_requirements.to_dict()

        remote_snapshot = self.remote_snapshot

        evaluate: dict[str, Any] | Unset = UNSET
        if not isinstance(self.evaluate, Unset):
            evaluate = self.evaluate.to_dict()

        table_target: dict[str, Any] | Unset = UNSET
        if not isinstance(self.table_target, Unset):
            table_target = self.table_target.to_dict()

        table = self.table

        query: dict[str, Any] | Unset = UNSET
        if not isinstance(self.query, Unset):
            query = self.query.to_dict()

        text = self.text

        vector: list[float] | Unset = UNSET
        if not isinstance(self.vector, Unset):
            vector = self.vector

        retrievers: dict[str, Any] | Unset = UNSET
        if not isinstance(self.retrievers, Unset):
            retrievers = self.retrievers.to_dict()

        fusion: dict[str, Any] | Unset = UNSET
        if not isinstance(self.fusion, Unset):
            fusion = self.fusion.to_dict()

        rerank: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.rerank, Unset):
            rerank = []
            for rerank_item_data in self.rerank:
                rerank_item = rerank_item_data.to_dict()
                rerank.append(rerank_item)

        computed: dict[str, Any] | Unset = UNSET
        if not isinstance(self.computed, Unset):
            computed = self.computed.to_dict()

        post_filter: dict[str, Any] | Unset = UNSET
        if not isinstance(self.post_filter, Unset):
            post_filter = self.post_filter.to_dict()

        graph: dict[str, Any] | Unset = UNSET
        if not isinstance(self.graph, Unset):
            graph = self.graph.to_dict()

        full_text_search: dict[str, Any] | Unset
        if isinstance(self.full_text_search, Unset):
            full_text_search = UNSET
        elif isinstance(self.full_text_search, EqualsQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, ContainsQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, MatchesQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, AutocompleteQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, TermQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, MatchQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, MultiMatchQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, MatchPhraseQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, PhraseQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, MultiPhraseQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, FuzzyQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, PrefixQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, RegexpQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, WildcardQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, QueryStringQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, NumericRangeQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, TermRangeQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, DateRangeStringQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, BoolQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, BooleanQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, ConjunctionQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, DisjunctionQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, MatchAllQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, MatchNoneQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, DocIdQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, BoolFieldQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, IPRangeQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, GeoBoundingBoxQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, GeoDistanceQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, GeoBoundingPolygonQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, GeoShapeQuery):
            full_text_search = self.full_text_search.to_dict()
        elif isinstance(self.full_text_search, ReachableQuery):
            full_text_search = self.full_text_search.to_dict()
        else:
            full_text_search = self.full_text_search.to_dict()

        consistency: dict[str, Any] | Unset = UNSET
        if not isinstance(self.consistency, Unset):
            consistency = self.consistency.to_dict()

        full_text_index = self.full_text_index

        semantic_search = self.semantic_search

        embedding_template = self.embedding_template

        indexes: list[str] | Unset = UNSET
        if not isinstance(self.indexes, Unset):
            indexes = self.indexes

        filter_prefix = self.filter_prefix

        filter_query: dict[str, Any] | Unset
        if isinstance(self.filter_query, Unset):
            filter_query = UNSET
        elif isinstance(self.filter_query, EqualsQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, ContainsQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, MatchesQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, AutocompleteQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, TermQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, MatchQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, MultiMatchQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, MatchPhraseQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, PhraseQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, MultiPhraseQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, FuzzyQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, PrefixQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, RegexpQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, WildcardQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, QueryStringQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, NumericRangeQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, TermRangeQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, DateRangeStringQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, BoolQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, BooleanQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, ConjunctionQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, DisjunctionQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, MatchAllQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, MatchNoneQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, DocIdQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, BoolFieldQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, IPRangeQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, GeoBoundingBoxQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, GeoDistanceQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, GeoBoundingPolygonQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, GeoShapeQuery):
            filter_query = self.filter_query.to_dict()
        elif isinstance(self.filter_query, ReachableQuery):
            filter_query = self.filter_query.to_dict()
        else:
            filter_query = self.filter_query.to_dict()

        exclusion_query: dict[str, Any] | Unset
        if isinstance(self.exclusion_query, Unset):
            exclusion_query = UNSET
        elif isinstance(self.exclusion_query, EqualsQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, ContainsQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, MatchesQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, AutocompleteQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, TermQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, MatchQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, MultiMatchQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, MatchPhraseQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, PhraseQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, MultiPhraseQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, FuzzyQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, PrefixQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, RegexpQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, WildcardQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, QueryStringQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, NumericRangeQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, TermRangeQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, DateRangeStringQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, BoolQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, BooleanQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, ConjunctionQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, DisjunctionQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, MatchAllQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, MatchNoneQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, DocIdQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, BoolFieldQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, IPRangeQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, GeoBoundingBoxQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, GeoDistanceQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, GeoBoundingPolygonQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, GeoShapeQuery):
            exclusion_query = self.exclusion_query.to_dict()
        elif isinstance(self.exclusion_query, ReachableQuery):
            exclusion_query = self.exclusion_query.to_dict()
        else:
            exclusion_query = self.exclusion_query.to_dict()

        aggregations: dict[str, Any] | Unset = UNSET
        if not isinstance(self.aggregations, Unset):
            aggregations = self.aggregations.to_dict()

        embeddings: dict[str, Any] | Unset = UNSET
        if not isinstance(self.embeddings, Unset):
            embeddings = self.embeddings.to_dict()

        search_effort = self.search_effort

        select: dict[str, Any] | Unset = UNSET
        if not isinstance(self.select, Unset):
            select = self.select.to_dict()

        params: dict[str, Any] | Unset = UNSET
        if not isinstance(self.params, Unset):
            params = self.params.to_dict()

        fields: list[str] | Unset = UNSET
        if not isinstance(self.fields, Unset):
            fields = self.fields

        hierarchy: dict[str, Any] | Unset = UNSET
        if not isinstance(self.hierarchy, Unset):
            hierarchy = self.hierarchy.to_dict()

        highlight: dict[str, Any] | Unset = UNSET
        if not isinstance(self.highlight, Unset):
            highlight = self.highlight.to_dict()

        limit = self.limit

        offset = self.offset

        timeout_ms = self.timeout_ms

        order_by: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.order_by, Unset):
            order_by = []
            for order_by_item_data in self.order_by:
                order_by_item = order_by_item_data.to_dict()
                order_by.append(order_by_item)

        search_after: list[Any] | Unset = UNSET
        if not isinstance(self.search_after, Unset):
            search_after = self.search_after

        search_before: list[Any] | Unset = UNSET
        if not isinstance(self.search_before, Unset):
            search_before = self.search_before

        index_distance_bounds: dict[str, Any] | Unset = UNSET
        if not isinstance(self.index_distance_bounds, Unset):
            index_distance_bounds = self.index_distance_bounds.to_dict()

        distance_under = self.distance_under

        distance_over = self.distance_over

        merge_config: dict[str, Any] | Unset = UNSET
        if not isinstance(self.merge_config, Unset):
            merge_config = self.merge_config.to_dict()

        count = self.count

        profile = self.profile

        reranker: dict[str, Any] | Unset = UNSET
        if not isinstance(self.reranker, Unset):
            reranker = self.reranker.to_dict()

        graph_metric: dict[str, Any] | Unset = UNSET
        if not isinstance(self.graph_metric, Unset):
            graph_metric = self.graph_metric.to_dict()

        graph_metric_rerank: dict[str, Any] | Unset = UNSET
        if not isinstance(self.graph_metric_rerank, Unset):
            graph_metric_rerank = self.graph_metric_rerank.to_dict()

        graph_queries: dict[str, Any] | Unset = UNSET
        if not isinstance(self.graph_queries, Unset):
            graph_queries = self.graph_queries.to_dict()

        pruner: dict[str, Any] | Unset = UNSET
        if not isinstance(self.pruner, Unset):
            pruner = self.pruner.to_dict()

        join: dict[str, Any] | Unset = UNSET
        if not isinstance(self.join, Unset):
            join = self.join.to_dict()

        foreign_sources: dict[str, Any] | Unset = UNSET
        if not isinstance(self.foreign_sources, Unset):
            foreign_sources = self.foreign_sources.to_dict()

        source: dict[str, Any] | Unset = UNSET
        if not isinstance(self.source, Unset):
            source = self.source.to_dict()

        source_ranking: str | Unset = UNSET
        if not isinstance(self.source_ranking, Unset):
            source_ranking = self.source_ranking.value

        source_cursor = self.source_cursor

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if execution is not UNSET:
            field_dict["execution"] = execution
        if read_requirements is not UNSET:
            field_dict["read_requirements"] = read_requirements
        if remote_snapshot is not UNSET:
            field_dict["remote_snapshot"] = remote_snapshot
        if evaluate is not UNSET:
            field_dict["evaluate"] = evaluate
        if table_target is not UNSET:
            field_dict["table_target"] = table_target
        if table is not UNSET:
            field_dict["table"] = table
        if query is not UNSET:
            field_dict["query"] = query
        if text is not UNSET:
            field_dict["text"] = text
        if vector is not UNSET:
            field_dict["vector"] = vector
        if retrievers is not UNSET:
            field_dict["retrievers"] = retrievers
        if fusion is not UNSET:
            field_dict["fusion"] = fusion
        if rerank is not UNSET:
            field_dict["rerank"] = rerank
        if computed is not UNSET:
            field_dict["computed"] = computed
        if post_filter is not UNSET:
            field_dict["post_filter"] = post_filter
        if graph is not UNSET:
            field_dict["graph"] = graph
        if full_text_search is not UNSET:
            field_dict["full_text_search"] = full_text_search
        if consistency is not UNSET:
            field_dict["consistency"] = consistency
        if full_text_index is not UNSET:
            field_dict["full_text_index"] = full_text_index
        if semantic_search is not UNSET:
            field_dict["semantic_search"] = semantic_search
        if embedding_template is not UNSET:
            field_dict["embedding_template"] = embedding_template
        if indexes is not UNSET:
            field_dict["indexes"] = indexes
        if filter_prefix is not UNSET:
            field_dict["filter_prefix"] = filter_prefix
        if filter_query is not UNSET:
            field_dict["filter_query"] = filter_query
        if exclusion_query is not UNSET:
            field_dict["exclusion_query"] = exclusion_query
        if aggregations is not UNSET:
            field_dict["aggregations"] = aggregations
        if embeddings is not UNSET:
            field_dict["embeddings"] = embeddings
        if search_effort is not UNSET:
            field_dict["search_effort"] = search_effort
        if select is not UNSET:
            field_dict["select"] = select
        if params is not UNSET:
            field_dict["params"] = params
        if fields is not UNSET:
            field_dict["fields"] = fields
        if hierarchy is not UNSET:
            field_dict["hierarchy"] = hierarchy
        if highlight is not UNSET:
            field_dict["highlight"] = highlight
        if limit is not UNSET:
            field_dict["limit"] = limit
        if offset is not UNSET:
            field_dict["offset"] = offset
        if timeout_ms is not UNSET:
            field_dict["timeout_ms"] = timeout_ms
        if order_by is not UNSET:
            field_dict["order_by"] = order_by
        if search_after is not UNSET:
            field_dict["search_after"] = search_after
        if search_before is not UNSET:
            field_dict["search_before"] = search_before
        if index_distance_bounds is not UNSET:
            field_dict["index_distance_bounds"] = index_distance_bounds
        if distance_under is not UNSET:
            field_dict["distance_under"] = distance_under
        if distance_over is not UNSET:
            field_dict["distance_over"] = distance_over
        if merge_config is not UNSET:
            field_dict["merge_config"] = merge_config
        if count is not UNSET:
            field_dict["count"] = count
        if profile is not UNSET:
            field_dict["profile"] = profile
        if reranker is not UNSET:
            field_dict["reranker"] = reranker
        if graph_metric is not UNSET:
            field_dict["graph_metric"] = graph_metric
        if graph_metric_rerank is not UNSET:
            field_dict["graph_metric_rerank"] = graph_metric_rerank
        if graph_queries is not UNSET:
            field_dict["graph_queries"] = graph_queries
        if pruner is not UNSET:
            field_dict["pruner"] = pruner
        if join is not UNSET:
            field_dict["join"] = join
        if foreign_sources is not UNSET:
            field_dict["foreign_sources"] = foreign_sources
        if source is not UNSET:
            field_dict["source"] = source
        if source_ranking is not UNSET:
            field_dict["source_ranking"] = source_ranking
        if source_cursor is not UNSET:
            field_dict["source_cursor"] = source_cursor

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.autocomplete_query import AutocompleteQuery
        from ..models.bool_field_query import BoolFieldQuery
        from ..models.bool_query import BoolQuery
        from ..models.boolean_query import BooleanQuery
        from ..models.catalog_table_target import CatalogTableTarget
        from ..models.composed_query_source import ComposedQuerySource
        from ..models.conjunction_query import ConjunctionQuery
        from ..models.contains_query import ContainsQuery
        from ..models.date_range_string_query import DateRangeStringQuery
        from ..models.disjunction_query import DisjunctionQuery
        from ..models.doc_id_query import DocIdQuery
        from ..models.equals_query import EqualsQuery
        from ..models.fuzzy_query import FuzzyQuery
        from ..models.geo_bounding_box_query import GeoBoundingBoxQuery
        from ..models.geo_bounding_polygon_query import GeoBoundingPolygonQuery
        from ..models.geo_distance_query import GeoDistanceQuery
        from ..models.geo_shape_query import GeoShapeQuery
        from ..models.graph_metric_query import GraphMetricQuery
        from ..models.graph_metric_rerank import GraphMetricRerank
        from ..models.graph_queries import GraphQueries
        from ..models.ip_range_query import IPRangeQuery
        from ..models.join_clause import JoinClause
        from ..models.match_all_query import MatchAllQuery
        from ..models.match_none_query import MatchNoneQuery
        from ..models.match_phrase_query import MatchPhraseQuery
        from ..models.match_query import MatchQuery
        from ..models.matches_query import MatchesQuery
        from ..models.merge_config import MergeConfig
        from ..models.multi_match_query import MultiMatchQuery
        from ..models.multi_phrase_query import MultiPhraseQuery
        from ..models.numeric_range_query import NumericRangeQuery
        from ..models.phrase_query import PhraseQuery
        from ..models.prefix_query import PrefixQuery
        from ..models.pruner import Pruner
        from ..models.query_evaluation import QueryEvaluation
        from ..models.query_execution import QueryExecution
        from ..models.query_fusion import QueryFusion
        from ..models.query_hierarchy import QueryHierarchy
        from ..models.query_highlight import QueryHighlight
        from ..models.query_request_aggregations import QueryRequestAggregations
        from ..models.query_request_computed import QueryRequestComputed
        from ..models.query_request_embeddings import QueryRequestEmbeddings
        from ..models.query_request_foreign_sources import QueryRequestForeignSources
        from ..models.query_request_index_distance_bounds import QueryRequestIndexDistanceBounds
        from ..models.query_request_params import QueryRequestParams
        from ..models.query_request_post_filter import QueryRequestPostFilter
        from ..models.query_request_query import QueryRequestQuery
        from ..models.query_request_retrievers import QueryRequestRetrievers
        from ..models.query_request_select import QueryRequestSelect
        from ..models.query_rerank_stage import QueryRerankStage
        from ..models.query_string_query import QueryStringQuery
        from ..models.reachable_query import ReachableQuery
        from ..models.read_requirements import ReadRequirements
        from ..models.regexp_query import RegexpQuery
        from ..models.reranker_config import RerankerConfig
        from ..models.search_read_requirement import SearchReadRequirement
        from ..models.similar_query import SimilarQuery
        from ..models.sort_field import SortField
        from ..models.term_query import TermQuery
        from ..models.term_range_query import TermRangeQuery
        from ..models.wildcard_query import WildcardQuery

        d = dict(src_dict)
        _execution = d.pop("execution", UNSET)
        execution: QueryExecution | Unset
        if isinstance(_execution, Unset):
            execution = UNSET
        else:
            execution = QueryExecution.from_dict(_execution)

        _read_requirements = d.pop("read_requirements", UNSET)
        read_requirements: ReadRequirements | Unset
        if isinstance(_read_requirements, Unset):
            read_requirements = UNSET
        else:
            read_requirements = ReadRequirements.from_dict(_read_requirements)

        remote_snapshot = d.pop("remote_snapshot", UNSET)

        _evaluate = d.pop("evaluate", UNSET)
        evaluate: QueryEvaluation | Unset
        if isinstance(_evaluate, Unset):
            evaluate = UNSET
        else:
            evaluate = QueryEvaluation.from_dict(_evaluate)

        _table_target = d.pop("table_target", UNSET)
        table_target: CatalogTableTarget | Unset
        if isinstance(_table_target, Unset):
            table_target = UNSET
        else:
            table_target = CatalogTableTarget.from_dict(_table_target)

        table = d.pop("table", UNSET)

        _query = d.pop("query", UNSET)
        query: QueryRequestQuery | Unset
        if isinstance(_query, Unset):
            query = UNSET
        else:
            query = QueryRequestQuery.from_dict(_query)

        text = d.pop("text", UNSET)

        vector = cast(list[float], d.pop("vector", UNSET))

        _retrievers = d.pop("retrievers", UNSET)
        retrievers: QueryRequestRetrievers | Unset
        if isinstance(_retrievers, Unset):
            retrievers = UNSET
        else:
            retrievers = QueryRequestRetrievers.from_dict(_retrievers)

        _fusion = d.pop("fusion", UNSET)
        fusion: QueryFusion | Unset
        if isinstance(_fusion, Unset):
            fusion = UNSET
        else:
            fusion = QueryFusion.from_dict(_fusion)

        _rerank = d.pop("rerank", UNSET)
        rerank: list[QueryRerankStage] | Unset = UNSET
        if _rerank is not UNSET:
            rerank = []
            for rerank_item_data in _rerank:
                rerank_item = QueryRerankStage.from_dict(rerank_item_data)

                rerank.append(rerank_item)

        _computed = d.pop("computed", UNSET)
        computed: QueryRequestComputed | Unset
        if isinstance(_computed, Unset):
            computed = UNSET
        else:
            computed = QueryRequestComputed.from_dict(_computed)

        _post_filter = d.pop("post_filter", UNSET)
        post_filter: QueryRequestPostFilter | Unset
        if isinstance(_post_filter, Unset):
            post_filter = UNSET
        else:
            post_filter = QueryRequestPostFilter.from_dict(_post_filter)

        _graph = d.pop("graph", UNSET)
        graph: GraphQueries | Unset
        if isinstance(_graph, Unset):
            graph = UNSET
        else:
            graph = GraphQueries.from_dict(_graph)

        def _parse_full_text_search(
            data: object,
        ) -> (
            AutocompleteQuery
            | BooleanQuery
            | BoolFieldQuery
            | BoolQuery
            | ConjunctionQuery
            | ContainsQuery
            | DateRangeStringQuery
            | DisjunctionQuery
            | DocIdQuery
            | EqualsQuery
            | FuzzyQuery
            | GeoBoundingBoxQuery
            | GeoBoundingPolygonQuery
            | GeoDistanceQuery
            | GeoShapeQuery
            | IPRangeQuery
            | MatchAllQuery
            | MatchesQuery
            | MatchNoneQuery
            | MatchPhraseQuery
            | MatchQuery
            | MultiMatchQuery
            | MultiPhraseQuery
            | NumericRangeQuery
            | PhraseQuery
            | PrefixQuery
            | QueryStringQuery
            | ReachableQuery
            | RegexpQuery
            | SimilarQuery
            | TermQuery
            | TermRangeQuery
            | Unset
            | WildcardQuery
        ):
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_0 = EqualsQuery.from_dict(data)

                return componentsschemas_query_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_1 = ContainsQuery.from_dict(data)

                return componentsschemas_query_type_1
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_2 = MatchesQuery.from_dict(data)

                return componentsschemas_query_type_2
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_3 = AutocompleteQuery.from_dict(data)

                return componentsschemas_query_type_3
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_4 = TermQuery.from_dict(data)

                return componentsschemas_query_type_4
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_5 = MatchQuery.from_dict(data)

                return componentsschemas_query_type_5
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_6 = MultiMatchQuery.from_dict(data)

                return componentsschemas_query_type_6
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_7 = MatchPhraseQuery.from_dict(data)

                return componentsschemas_query_type_7
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_8 = PhraseQuery.from_dict(data)

                return componentsschemas_query_type_8
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_9 = MultiPhraseQuery.from_dict(data)

                return componentsschemas_query_type_9
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_10 = FuzzyQuery.from_dict(data)

                return componentsschemas_query_type_10
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_11 = PrefixQuery.from_dict(data)

                return componentsschemas_query_type_11
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_12 = RegexpQuery.from_dict(data)

                return componentsschemas_query_type_12
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_13 = WildcardQuery.from_dict(data)

                return componentsschemas_query_type_13
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_14 = QueryStringQuery.from_dict(data)

                return componentsschemas_query_type_14
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_15 = NumericRangeQuery.from_dict(data)

                return componentsschemas_query_type_15
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_16 = TermRangeQuery.from_dict(data)

                return componentsschemas_query_type_16
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_17 = DateRangeStringQuery.from_dict(data)

                return componentsschemas_query_type_17
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_18 = BoolQuery.from_dict(data)

                return componentsschemas_query_type_18
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_19 = BooleanQuery.from_dict(data)

                return componentsschemas_query_type_19
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_20 = ConjunctionQuery.from_dict(data)

                return componentsschemas_query_type_20
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_21 = DisjunctionQuery.from_dict(data)

                return componentsschemas_query_type_21
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_22 = MatchAllQuery.from_dict(data)

                return componentsschemas_query_type_22
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_23 = MatchNoneQuery.from_dict(data)

                return componentsschemas_query_type_23
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_24 = DocIdQuery.from_dict(data)

                return componentsschemas_query_type_24
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_25 = BoolFieldQuery.from_dict(data)

                return componentsschemas_query_type_25
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_26 = IPRangeQuery.from_dict(data)

                return componentsschemas_query_type_26
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_27 = GeoBoundingBoxQuery.from_dict(data)

                return componentsschemas_query_type_27
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_28 = GeoDistanceQuery.from_dict(data)

                return componentsschemas_query_type_28
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_29 = GeoBoundingPolygonQuery.from_dict(data)

                return componentsschemas_query_type_29
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_30 = GeoShapeQuery.from_dict(data)

                return componentsschemas_query_type_30
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_31 = ReachableQuery.from_dict(data)

                return componentsschemas_query_type_31
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            componentsschemas_query_type_32 = SimilarQuery.from_dict(data)

            return componentsschemas_query_type_32

        full_text_search = _parse_full_text_search(d.pop("full_text_search", UNSET))

        _consistency = d.pop("consistency", UNSET)
        consistency: SearchReadRequirement | Unset
        if isinstance(_consistency, Unset):
            consistency = UNSET
        else:
            consistency = SearchReadRequirement.from_dict(_consistency)

        full_text_index = d.pop("full_text_index", UNSET)

        semantic_search = d.pop("semantic_search", UNSET)

        embedding_template = d.pop("embedding_template", UNSET)

        indexes = cast(list[str], d.pop("indexes", UNSET))

        filter_prefix = d.pop("filter_prefix", UNSET)

        def _parse_filter_query(
            data: object,
        ) -> (
            AutocompleteQuery
            | BooleanQuery
            | BoolFieldQuery
            | BoolQuery
            | ConjunctionQuery
            | ContainsQuery
            | DateRangeStringQuery
            | DisjunctionQuery
            | DocIdQuery
            | EqualsQuery
            | FuzzyQuery
            | GeoBoundingBoxQuery
            | GeoBoundingPolygonQuery
            | GeoDistanceQuery
            | GeoShapeQuery
            | IPRangeQuery
            | MatchAllQuery
            | MatchesQuery
            | MatchNoneQuery
            | MatchPhraseQuery
            | MatchQuery
            | MultiMatchQuery
            | MultiPhraseQuery
            | NumericRangeQuery
            | PhraseQuery
            | PrefixQuery
            | QueryStringQuery
            | ReachableQuery
            | RegexpQuery
            | SimilarQuery
            | TermQuery
            | TermRangeQuery
            | Unset
            | WildcardQuery
        ):
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_0 = EqualsQuery.from_dict(data)

                return componentsschemas_query_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_1 = ContainsQuery.from_dict(data)

                return componentsschemas_query_type_1
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_2 = MatchesQuery.from_dict(data)

                return componentsschemas_query_type_2
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_3 = AutocompleteQuery.from_dict(data)

                return componentsschemas_query_type_3
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_4 = TermQuery.from_dict(data)

                return componentsschemas_query_type_4
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_5 = MatchQuery.from_dict(data)

                return componentsschemas_query_type_5
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_6 = MultiMatchQuery.from_dict(data)

                return componentsschemas_query_type_6
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_7 = MatchPhraseQuery.from_dict(data)

                return componentsschemas_query_type_7
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_8 = PhraseQuery.from_dict(data)

                return componentsschemas_query_type_8
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_9 = MultiPhraseQuery.from_dict(data)

                return componentsschemas_query_type_9
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_10 = FuzzyQuery.from_dict(data)

                return componentsschemas_query_type_10
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_11 = PrefixQuery.from_dict(data)

                return componentsschemas_query_type_11
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_12 = RegexpQuery.from_dict(data)

                return componentsschemas_query_type_12
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_13 = WildcardQuery.from_dict(data)

                return componentsschemas_query_type_13
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_14 = QueryStringQuery.from_dict(data)

                return componentsschemas_query_type_14
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_15 = NumericRangeQuery.from_dict(data)

                return componentsschemas_query_type_15
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_16 = TermRangeQuery.from_dict(data)

                return componentsschemas_query_type_16
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_17 = DateRangeStringQuery.from_dict(data)

                return componentsschemas_query_type_17
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_18 = BoolQuery.from_dict(data)

                return componentsschemas_query_type_18
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_19 = BooleanQuery.from_dict(data)

                return componentsschemas_query_type_19
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_20 = ConjunctionQuery.from_dict(data)

                return componentsschemas_query_type_20
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_21 = DisjunctionQuery.from_dict(data)

                return componentsschemas_query_type_21
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_22 = MatchAllQuery.from_dict(data)

                return componentsschemas_query_type_22
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_23 = MatchNoneQuery.from_dict(data)

                return componentsschemas_query_type_23
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_24 = DocIdQuery.from_dict(data)

                return componentsschemas_query_type_24
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_25 = BoolFieldQuery.from_dict(data)

                return componentsschemas_query_type_25
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_26 = IPRangeQuery.from_dict(data)

                return componentsschemas_query_type_26
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_27 = GeoBoundingBoxQuery.from_dict(data)

                return componentsschemas_query_type_27
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_28 = GeoDistanceQuery.from_dict(data)

                return componentsschemas_query_type_28
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_29 = GeoBoundingPolygonQuery.from_dict(data)

                return componentsschemas_query_type_29
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_30 = GeoShapeQuery.from_dict(data)

                return componentsschemas_query_type_30
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_31 = ReachableQuery.from_dict(data)

                return componentsschemas_query_type_31
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            componentsschemas_query_type_32 = SimilarQuery.from_dict(data)

            return componentsschemas_query_type_32

        filter_query = _parse_filter_query(d.pop("filter_query", UNSET))

        def _parse_exclusion_query(
            data: object,
        ) -> (
            AutocompleteQuery
            | BooleanQuery
            | BoolFieldQuery
            | BoolQuery
            | ConjunctionQuery
            | ContainsQuery
            | DateRangeStringQuery
            | DisjunctionQuery
            | DocIdQuery
            | EqualsQuery
            | FuzzyQuery
            | GeoBoundingBoxQuery
            | GeoBoundingPolygonQuery
            | GeoDistanceQuery
            | GeoShapeQuery
            | IPRangeQuery
            | MatchAllQuery
            | MatchesQuery
            | MatchNoneQuery
            | MatchPhraseQuery
            | MatchQuery
            | MultiMatchQuery
            | MultiPhraseQuery
            | NumericRangeQuery
            | PhraseQuery
            | PrefixQuery
            | QueryStringQuery
            | ReachableQuery
            | RegexpQuery
            | SimilarQuery
            | TermQuery
            | TermRangeQuery
            | Unset
            | WildcardQuery
        ):
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_0 = EqualsQuery.from_dict(data)

                return componentsschemas_query_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_1 = ContainsQuery.from_dict(data)

                return componentsschemas_query_type_1
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_2 = MatchesQuery.from_dict(data)

                return componentsschemas_query_type_2
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_3 = AutocompleteQuery.from_dict(data)

                return componentsschemas_query_type_3
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_4 = TermQuery.from_dict(data)

                return componentsschemas_query_type_4
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_5 = MatchQuery.from_dict(data)

                return componentsschemas_query_type_5
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_6 = MultiMatchQuery.from_dict(data)

                return componentsschemas_query_type_6
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_7 = MatchPhraseQuery.from_dict(data)

                return componentsschemas_query_type_7
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_8 = PhraseQuery.from_dict(data)

                return componentsschemas_query_type_8
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_9 = MultiPhraseQuery.from_dict(data)

                return componentsschemas_query_type_9
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_10 = FuzzyQuery.from_dict(data)

                return componentsschemas_query_type_10
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_11 = PrefixQuery.from_dict(data)

                return componentsschemas_query_type_11
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_12 = RegexpQuery.from_dict(data)

                return componentsschemas_query_type_12
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_13 = WildcardQuery.from_dict(data)

                return componentsschemas_query_type_13
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_14 = QueryStringQuery.from_dict(data)

                return componentsschemas_query_type_14
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_15 = NumericRangeQuery.from_dict(data)

                return componentsschemas_query_type_15
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_16 = TermRangeQuery.from_dict(data)

                return componentsschemas_query_type_16
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_17 = DateRangeStringQuery.from_dict(data)

                return componentsschemas_query_type_17
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_18 = BoolQuery.from_dict(data)

                return componentsschemas_query_type_18
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_19 = BooleanQuery.from_dict(data)

                return componentsschemas_query_type_19
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_20 = ConjunctionQuery.from_dict(data)

                return componentsschemas_query_type_20
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_21 = DisjunctionQuery.from_dict(data)

                return componentsschemas_query_type_21
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_22 = MatchAllQuery.from_dict(data)

                return componentsschemas_query_type_22
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_23 = MatchNoneQuery.from_dict(data)

                return componentsschemas_query_type_23
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_24 = DocIdQuery.from_dict(data)

                return componentsschemas_query_type_24
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_25 = BoolFieldQuery.from_dict(data)

                return componentsschemas_query_type_25
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_26 = IPRangeQuery.from_dict(data)

                return componentsschemas_query_type_26
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_27 = GeoBoundingBoxQuery.from_dict(data)

                return componentsschemas_query_type_27
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_28 = GeoDistanceQuery.from_dict(data)

                return componentsschemas_query_type_28
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_29 = GeoBoundingPolygonQuery.from_dict(data)

                return componentsschemas_query_type_29
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_30 = GeoShapeQuery.from_dict(data)

                return componentsschemas_query_type_30
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_type_31 = ReachableQuery.from_dict(data)

                return componentsschemas_query_type_31
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            componentsschemas_query_type_32 = SimilarQuery.from_dict(data)

            return componentsschemas_query_type_32

        exclusion_query = _parse_exclusion_query(d.pop("exclusion_query", UNSET))

        _aggregations = d.pop("aggregations", UNSET)
        aggregations: QueryRequestAggregations | Unset
        if isinstance(_aggregations, Unset):
            aggregations = UNSET
        else:
            aggregations = QueryRequestAggregations.from_dict(_aggregations)

        _embeddings = d.pop("embeddings", UNSET)
        embeddings: QueryRequestEmbeddings | Unset
        if isinstance(_embeddings, Unset):
            embeddings = UNSET
        else:
            embeddings = QueryRequestEmbeddings.from_dict(_embeddings)

        search_effort = d.pop("search_effort", UNSET)

        _select = d.pop("select", UNSET)
        select: QueryRequestSelect | Unset
        if isinstance(_select, Unset):
            select = UNSET
        else:
            select = QueryRequestSelect.from_dict(_select)

        _params = d.pop("params", UNSET)
        params: QueryRequestParams | Unset
        if isinstance(_params, Unset):
            params = UNSET
        else:
            params = QueryRequestParams.from_dict(_params)

        fields = cast(list[str], d.pop("fields", UNSET))

        _hierarchy = d.pop("hierarchy", UNSET)
        hierarchy: QueryHierarchy | Unset
        if isinstance(_hierarchy, Unset):
            hierarchy = UNSET
        else:
            hierarchy = QueryHierarchy.from_dict(_hierarchy)

        _highlight = d.pop("highlight", UNSET)
        highlight: QueryHighlight | Unset
        if isinstance(_highlight, Unset):
            highlight = UNSET
        else:
            highlight = QueryHighlight.from_dict(_highlight)

        limit = d.pop("limit", UNSET)

        offset = d.pop("offset", UNSET)

        timeout_ms = d.pop("timeout_ms", UNSET)

        _order_by = d.pop("order_by", UNSET)
        order_by: list[SortField] | Unset = UNSET
        if _order_by is not UNSET:
            order_by = []
            for order_by_item_data in _order_by:
                order_by_item = SortField.from_dict(order_by_item_data)

                order_by.append(order_by_item)

        search_after = cast(list[Any], d.pop("search_after", UNSET))

        search_before = cast(list[Any], d.pop("search_before", UNSET))

        _index_distance_bounds = d.pop("index_distance_bounds", UNSET)
        index_distance_bounds: QueryRequestIndexDistanceBounds | Unset
        if isinstance(_index_distance_bounds, Unset):
            index_distance_bounds = UNSET
        else:
            index_distance_bounds = QueryRequestIndexDistanceBounds.from_dict(_index_distance_bounds)

        distance_under = d.pop("distance_under", UNSET)

        distance_over = d.pop("distance_over", UNSET)

        _merge_config = d.pop("merge_config", UNSET)
        merge_config: MergeConfig | Unset
        if isinstance(_merge_config, Unset):
            merge_config = UNSET
        else:
            merge_config = MergeConfig.from_dict(_merge_config)

        count = d.pop("count", UNSET)

        profile = d.pop("profile", UNSET)

        _reranker = d.pop("reranker", UNSET)
        reranker: RerankerConfig | Unset
        if isinstance(_reranker, Unset):
            reranker = UNSET
        else:
            reranker = RerankerConfig.from_dict(_reranker)

        _graph_metric = d.pop("graph_metric", UNSET)
        graph_metric: GraphMetricQuery | Unset
        if isinstance(_graph_metric, Unset):
            graph_metric = UNSET
        else:
            graph_metric = GraphMetricQuery.from_dict(_graph_metric)

        _graph_metric_rerank = d.pop("graph_metric_rerank", UNSET)
        graph_metric_rerank: GraphMetricRerank | Unset
        if isinstance(_graph_metric_rerank, Unset):
            graph_metric_rerank = UNSET
        else:
            graph_metric_rerank = GraphMetricRerank.from_dict(_graph_metric_rerank)

        _graph_queries = d.pop("graph_queries", UNSET)
        graph_queries: GraphQueries | Unset
        if isinstance(_graph_queries, Unset):
            graph_queries = UNSET
        else:
            graph_queries = GraphQueries.from_dict(_graph_queries)

        _pruner = d.pop("pruner", UNSET)
        pruner: Pruner | Unset
        if isinstance(_pruner, Unset):
            pruner = UNSET
        else:
            pruner = Pruner.from_dict(_pruner)

        _join = d.pop("join", UNSET)
        join: JoinClause | Unset
        if isinstance(_join, Unset):
            join = UNSET
        else:
            join = JoinClause.from_dict(_join)

        _foreign_sources = d.pop("foreign_sources", UNSET)
        foreign_sources: QueryRequestForeignSources | Unset
        if isinstance(_foreign_sources, Unset):
            foreign_sources = UNSET
        else:
            foreign_sources = QueryRequestForeignSources.from_dict(_foreign_sources)

        _source = d.pop("source", UNSET)
        source: ComposedQuerySource | Unset
        if isinstance(_source, Unset):
            source = UNSET
        else:
            source = ComposedQuerySource.from_dict(_source)

        _source_ranking = d.pop("source_ranking", UNSET)
        source_ranking: GlobalStatefulQueryRequestSourceRanking | Unset
        if isinstance(_source_ranking, Unset):
            source_ranking = UNSET
        else:
            source_ranking = GlobalStatefulQueryRequestSourceRanking(_source_ranking)

        source_cursor = d.pop("source_cursor", UNSET)

        global_stateful_query_request = cls(
            execution=execution,
            read_requirements=read_requirements,
            remote_snapshot=remote_snapshot,
            evaluate=evaluate,
            table_target=table_target,
            table=table,
            query=query,
            text=text,
            vector=vector,
            retrievers=retrievers,
            fusion=fusion,
            rerank=rerank,
            computed=computed,
            post_filter=post_filter,
            graph=graph,
            full_text_search=full_text_search,
            consistency=consistency,
            full_text_index=full_text_index,
            semantic_search=semantic_search,
            embedding_template=embedding_template,
            indexes=indexes,
            filter_prefix=filter_prefix,
            filter_query=filter_query,
            exclusion_query=exclusion_query,
            aggregations=aggregations,
            embeddings=embeddings,
            search_effort=search_effort,
            select=select,
            params=params,
            fields=fields,
            hierarchy=hierarchy,
            highlight=highlight,
            limit=limit,
            offset=offset,
            timeout_ms=timeout_ms,
            order_by=order_by,
            search_after=search_after,
            search_before=search_before,
            index_distance_bounds=index_distance_bounds,
            distance_under=distance_under,
            distance_over=distance_over,
            merge_config=merge_config,
            count=count,
            profile=profile,
            reranker=reranker,
            graph_metric=graph_metric,
            graph_metric_rerank=graph_metric_rerank,
            graph_queries=graph_queries,
            pruner=pruner,
            join=join,
            foreign_sources=foreign_sources,
            source=source,
            source_ranking=source_ranking,
            source_cursor=source_cursor,
        )

        global_stateful_query_request.additional_properties = d
        return global_stateful_query_request

    @property
    def additional_keys(self) -> list[str]:
        return list(self.additional_properties.keys())

    def __getitem__(self, key: str) -> Any:
        return self.additional_properties[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self.additional_properties[key] = value

    def __delitem__(self, key: str) -> None:
        del self.additional_properties[key]

    def __contains__(self, key: str) -> bool:
        return key in self.additional_properties
