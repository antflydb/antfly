/**
 * Type exports and utilities for the Antfly SDK
 * Re-exports commonly used types from the generated OpenAPI types
 */

import type { components, operations } from "./public-api.js";
import type { components as QueryComponents } from "./query.js";
import type { RequestAdmission, RequestAdmissionOptions } from "./request-admission.js";

export type GraphQueryRequest = Omit<
  components["schemas"]["GraphQueryRequest"],
  "parameters" | "typed_parameters"
> & {
  parameters?: Record<string, import("./graph-wire.js").GraphData>;
  typed_parameters?: import("./graph-wire.js").GraphValue;
};
export type GraphQueryResult = Omit<components["schemas"]["GraphQueryResult"], "rows" | "stats"> & {
  rows: import("./graph-wire.js").GraphValue[][];
  stats: {
    scanned_anchors?: number;
    explored_edges?: number;
    intermediate_states?: number;
    mutations?: number;
    search_calls?: number;
    search_candidates?: number;
    search_approximate?: boolean;
    memory_bytes?: number;
  };
};

export type GraphWriteReceipt = components["schemas"]["GraphWriteReceipt"];
export type GraphWriteStatus = components["schemas"]["TransactionSessionStatus"];
export type GraphQueryStats = components["schemas"]["GraphQueryStats"];
export type GraphCatalogEntry = components["schemas"]["GraphCatalogEntry"];
export type GraphDefinition = components["schemas"]["GraphDefinition"];
export type GraphLabelMapping = components["schemas"]["GraphLabelMapping"];
export type GraphRelationshipMapping = components["schemas"]["GraphRelationshipMapping"];

// Antfly Query type for type-safe query construction
export type AntflyQuery = QueryComponents["schemas"]["Query"];

// Export individual Antfly query types for convenience
export type TermQuery = QueryComponents["schemas"]["TermQuery"];
export type MatchQuery = QueryComponents["schemas"]["MatchQuery"];
export type MatchPhraseQuery = QueryComponents["schemas"]["MatchPhraseQuery"];
export type PhraseQuery = QueryComponents["schemas"]["PhraseQuery"];
export type MultiPhraseQuery = QueryComponents["schemas"]["MultiPhraseQuery"];
export type FuzzyQuery = QueryComponents["schemas"]["FuzzyQuery"];
export type PrefixQuery = QueryComponents["schemas"]["PrefixQuery"];
export type RegexpQuery = QueryComponents["schemas"]["RegexpQuery"];
export type WildcardQuery = QueryComponents["schemas"]["WildcardQuery"];
export type QueryStringQuery = QueryComponents["schemas"]["QueryStringQuery"];
export type NumericRangeQuery = QueryComponents["schemas"]["NumericRangeQuery"];
export type TermRangeQuery = QueryComponents["schemas"]["TermRangeQuery"];
export type DateRangeStringQuery = QueryComponents["schemas"]["DateRangeStringQuery"];
export type BooleanQuery = QueryComponents["schemas"]["BooleanQuery"];
export type ConjunctionQuery = QueryComponents["schemas"]["ConjunctionQuery"];
export type DisjunctionQuery = QueryComponents["schemas"]["DisjunctionQuery"];
export type MatchAllQuery = QueryComponents["schemas"]["MatchAllQuery"];
export type MatchNoneQuery = QueryComponents["schemas"]["MatchNoneQuery"];
export type DocIdQuery = QueryComponents["schemas"]["DocIdQuery"];
export type BoolFieldQuery = QueryComponents["schemas"]["BoolFieldQuery"];
export type IPRangeQuery = QueryComponents["schemas"]["IPRangeQuery"];
export type GeoBoundingBoxQuery = QueryComponents["schemas"]["GeoBoundingBoxQuery"];
export type GeoDistanceQuery = QueryComponents["schemas"]["GeoDistanceQuery"];
export type GeoBoundingPolygonQuery = QueryComponents["schemas"]["GeoBoundingPolygonQuery"];
export type GeoShapeQuery = QueryComponents["schemas"]["GeoShapeQuery"];
export type Boost = QueryComponents["schemas"]["Boost"];
export type Fuzziness = QueryComponents["schemas"]["Fuzziness"];

// Request/Response types - Override with proper Antfly query types
export type QueryRequest = Omit<
  components["schemas"]["QueryRequest"],
  "full_text_search" | "filter_query" | "exclusion_query" | "graph_queries"
> & {
  /** Full JSON Antfly search query with proper type checking */
  full_text_search?: AntflyQuery;
  /** Full JSON Antfly filter query with proper type checking */
  filter_query?: AntflyQuery;
  /** Full JSON Antfly exclusion query with proper type checking */
  exclusion_query?: AntflyQuery;
  /** Named graph queries with non-scoring, stored-document node filters. */
  graph_queries?: Record<string, GraphQuery>;
};
/** Query body for the global endpoint, where the target table is part of the body. */
export type GlobalQueryRequest = QueryRequest & {
  table: string;
};
/**
 * Query body for a table-scoped endpoint. The table is selected exclusively by
 * the route argument so one request cannot carry two competing table names.
 */
export type TableQueryRequest = Omit<QueryRequest, "table"> & {
  readonly table?: never;
};
export type QueryResult = components["schemas"]["QueryResult"];
export type QueryHit = components["schemas"]["QueryHit"];
export type QueryHitsTotal = components["schemas"]["QueryHitsTotal"];
export type QueryResponses = components["schemas"]["QueryResponses"];
/** Stateful transport response; legacy graph values appear only for old graph_searches clients. */
export type StatefulQueryResponses = components["schemas"]["StatefulQueryResponses"];

export interface QueryHitsTotalFormatOptions {
  locale?: Intl.LocalesArgument;
  singular?: string;
  plural?: string;
}

/** Returns structured hit-count metadata, including whether the value is exact. */
export function queryResultHitsTotal(
  result: QueryResult | null | undefined
): QueryHitsTotal | undefined {
  return result?.hits?.total ?? undefined;
}

/**
 * Returns only the numeric hit-count value.
 *
 * For user-facing output, inspect `total.relation` or use `formatQueryHitsTotal`
 * so lower-bound totals are not presented as exact counts.
 */
export function queryHitsTotalValue(total: QueryHitsTotal | null | undefined): number | undefined {
  return total?.value;
}

/** Returns true for exact totals, false for lower-bound totals, and undefined when absent. */
export function queryHitsTotalIsExact(
  total: QueryHitsTotal | null | undefined
): boolean | undefined {
  return total == null ? undefined : total.relation === "exact";
}

/** Formats hit-count metadata without losing lower-bound semantics. */
export function formatQueryHitsTotal(
  total: QueryHitsTotal | null | undefined,
  options: QueryHitsTotalFormatOptions = {}
): string | undefined {
  if (total == null) return undefined;
  const singular = options.singular ?? "hit";
  const plural = options.plural ?? `${singular}s`;
  const noun = total.value === 1 ? singular : plural;
  const prefix = total.relation === "gte" ? ">= " : "";
  return `${prefix}${new Intl.NumberFormat(options.locale).format(total.value)} ${noun}`;
}

/**
 * Returns only the numeric hit-count value from a query result.
 *
 * For user-facing output, prefer `queryResultHitsTotal` plus
 * `formatQueryHitsTotal` so lower-bound totals are not rendered as exact.
 */
export function queryResultTotalHits(result: QueryResult | null | undefined): number | undefined {
  return queryHitsTotalValue(queryResultHitsTotal(result));
}

// Fix BatchRequest to allow any object for inserts
export interface BatchRequest {
  inserts?: Record<string, unknown>;
  deletes?: string[];
  transforms?: components["schemas"]["Transform"][];
  commit_requires?: components["schemas"]["CommitRequires"];
  sync_level?: components["schemas"]["SyncLevel"];
}
export type BatchResult = components["schemas"]["BatchResponse"];
export interface MultiBatchRequest {
  commit_requires?: components["schemas"]["CommitRequires"];
  tables: Record<string, BatchRequest>;
  sync_level?: components["schemas"]["SyncLevel"];
}
export type MultiBatchResult = components["schemas"]["MultiBatchResponse"];
export type LinearMergeRequest = components["schemas"]["LinearMergeRequest"];
export type LinearMergeResult = components["schemas"]["LinearMergeResult"];
export interface WriteOptions {
  /**
   * Maximum encoded JSON request body size in bytes.
   * Non-positive or omitted values use the SDK default.
   */
  maxRequestBytes?: number;
  /**
   * Maximum success response body size in bytes.
   * Non-positive or omitted values use the SDK default.
   */
  maxResponseBytes?: number;
  /** AbortSignal to cancel the request. */
  signal?: AbortSignal;
}

// SQL types. Integer result values are exact decimal strings.
export type ReadReceipt = components["schemas"]["ReadReceipt"];
export type ReadRequirements = components["schemas"]["ReadRequirements"];
export type SQLRequest = components["schemas"]["SQLRequest"];
export type SQLConnectionOpenRequest = components["schemas"]["SQLConnectionOpenRequest"];
export type SQLConnectionResponse = components["schemas"]["SQLConnectionResponse"];
export type SQLPrepareRequest = components["schemas"]["SQLPrepareRequest"];
export type SQLPreparedExecutionRequest = components["schemas"]["SQLPreparedExecutionRequest"];
export type SQLPreparedResponse = components["schemas"]["SQLPreparedResponse"];
export type SQLParameterDescriptor = components["schemas"]["SQLParameterDescriptor"];
export type SQLResponse = components["schemas"]["SQLResponse"];
export type SQLNotification = components["schemas"]["SQLNotification"];
export type SQLNotificationPage = components["schemas"]["SQLNotificationPage"];
export type SQLNotificationPollRequest = components["schemas"]["SQLNotificationPollRequest"];
export type SQLDDLReceipt = components["schemas"]["SQLDDLReceipt"];
export type SchemaValidationToken = components["schemas"]["SchemaValidationToken"];
export type SchemaValidationStatus = components["schemas"]["SchemaValidationStatus"];
export type SchemaValidationState = components["schemas"]["SchemaValidationState"];
export type SchemaValidationPhase = components["schemas"]["SchemaValidationPhase"];
export type SchemaValidationFailure = components["schemas"]["SchemaValidationFailure"];
export type SQLCatalogOperationReceipt = components["schemas"]["SQLCatalogOperationReceipt"];
export type SQLCatalogOperationState = components["schemas"]["SQLCatalogOperationState"];
export type SQLCatalogOperationKind = components["schemas"]["SQLCatalogOperationKind"];
export type SQLCatalogObjectKind = components["schemas"]["SQLCatalogObjectKind"];
export type SQLCatalogRecoveryRequest = components["schemas"]["SQLCatalogRecoveryRequest"];
export type SQLArrayDimension = components["schemas"]["SQLArrayDimension"];
export type SQLArrayColumnSchema = components["schemas"]["SQLArrayColumnSchema"];
export type SQLBuiltinType = components["schemas"]["SQLBuiltinType"];
export type SQLArrayElementType = components["schemas"]["SQLArrayElementType"];
export type SQLArrayValue = components["schemas"]["SQLArrayValue"];
export type SQLColumn = components["schemas"]["SQLColumn"];
export type SQLNumericModifier = components["schemas"]["SQLNumericModifier"];
export type SQLColumnType = components["schemas"]["SQLColumnType"];
export type SQLDiagnostic = components["schemas"]["SQLDiagnostic"];
export type SQLMutationOutcome = components["schemas"]["SQLMutationOutcome"];

// Table types
export type Table = components["schemas"]["Table"];
export type CommittedMutationOutcome = components["schemas"]["CommittedMutationOutcome"];
export type CreateTableRequest = components["schemas"]["CreateTableRequest"];
export type TableSchema = components["schemas"]["TableSchema"];
export type RelationalUniqueConstraint = components["schemas"]["RelationalUniqueConstraint"];
export type RelationalUniqueConstraintOrigin =
  components["schemas"]["RelationalUniqueConstraintOrigin"];
export type RelationalForeignKeyConstraint =
  components["schemas"]["RelationalForeignKeyConstraint"];
export type RelationalRow = components["schemas"]["RelationalRow"];
export type RelationalIndexPredicate = components["schemas"]["RelationalIndexPredicate"];
export type RelationalScalarExpression = components["schemas"]["RelationalScalarExpression"];
export type RelationalColumnExpression = components["schemas"]["RelationalColumnExpression"];
export type RelationalExpressionOp = components["schemas"]["RelationalExpressionOp"];
export type RelationalExpressionType = components["schemas"]["RelationalExpressionType"];
export type RelationalRowCondition = components["schemas"]["RelationalRowCondition"];
export type RelationalRowQueryRequest = components["schemas"]["RelationalRowQueryRequest"];
export type RelationalRowMutation = components["schemas"]["RelationalRowMutation"];
export type RelationalRowMutationRequest = components["schemas"]["RelationalRowMutationRequest"];
export type RelationalConstraintStatus = components["schemas"]["RelationalConstraintStatus"];
export type RelationalConstraintRetryRequest =
  components["schemas"]["RelationalConstraintRetryRequest"];
export type RelationalConstraintRetirementRequest =
  components["schemas"]["RelationalConstraintRetirementRequest"];
export type RelationalConstraintRetirementStatus =
  components["schemas"]["RelationalConstraintRetirementStatus"];
export type RelationalConstraintRetryResponse =
  components["schemas"]["RelationalConstraintRetryResponse"];
export type RelationalConstraintRangeStatus =
  components["schemas"]["RelationalConstraintRangeStatus"];
export type RelationalConstraintConflictReason =
  components["schemas"]["RelationalConstraintConflictReason"];
export type TableMigration = components["schemas"]["TableMigration"];
export type TableStatus = components["schemas"]["TableStatus"];

// Document artifact types
export type DocumentArtifactChildRange = components["schemas"]["DocumentArtifactChildRange"];
export type DocumentArtifactManifest = components["schemas"]["DocumentArtifactManifest"];
export type DocumentArtifactManifestList = components["schemas"]["DocumentArtifactManifestList"];
export type DocumentArtifactReprocessResponse =
  components["schemas"]["DocumentArtifactReprocessResponse"];
export type DocumentArtifactTableReprocessRequest =
  components["schemas"]["DocumentArtifactTableReprocessRequest"];
export type DocumentArtifactTableReprocessResponse =
  components["schemas"]["DocumentArtifactTableReprocessResponse"];
export type DocumentArtifactReprocessFailure =
  components["schemas"]["DocumentArtifactReprocessFailure"];
export type DocumentArtifactReprocessRetry =
  components["schemas"]["DocumentArtifactReprocessRetry"];
export type DocumentArtifactReprocessStatus =
  components["schemas"]["DocumentArtifactReprocessStatus"];
export type DocumentArtifactReprocessWorker =
  components["schemas"]["DocumentArtifactReprocessWorker"];
export type DocumentArtifactRetryBacklog = components["schemas"]["DocumentArtifactRetryBacklog"];
export type DocumentArtifactReprocessShardCursor =
  components["schemas"]["DocumentArtifactReprocessShardCursor"];
export type DocumentArtifactReprocessJobStartRequest =
  components["schemas"]["DocumentArtifactReprocessJobStartRequest"];
export type DocumentArtifactReprocessJob = components["schemas"]["DocumentArtifactReprocessJob"];
export type TableArtifactEnrichmentList = components["schemas"]["TableArtifactEnrichmentList"];
export type EnrichmentConfig = components["schemas"]["EnrichmentConfig"];

// Index types
export type IndexConfig = components["schemas"]["IndexConfig"];
export type EmbeddingsIndexConfig = components["schemas"]["EmbeddingsIndexConfig"];
export type ArtifactIndexSource = components["schemas"]["ArtifactIndexSource"];
export type GraphIndexSource = components["schemas"]["GraphArtifactSourceConfig"];
export type CreateIndexRequest = components["schemas"]["CreateIndexRequest"];
export type CreateFullTextIndexRequest = components["schemas"]["CreateFullTextIndexRequest"];
export type CreateEmbeddingsIndexRequest = components["schemas"]["CreateEmbeddingsIndexRequest"];
export type CreateGraphIndexRequest = components["schemas"]["CreateGraphIndexRequest"];
export type CreateAlgebraicIndexRequest = components["schemas"]["CreateAlgebraicIndexRequest"];
export type CreateRelationalIndexRequest = components["schemas"]["CreateRelationalIndexRequest"];
export type CreatedRelationalIndex = components["schemas"]["CreatedRelationalIndex"];
export type RelationalIndexConfig = components["schemas"]["RelationalIndexConfig"];
export type RelationalIndexStats = components["schemas"]["RelationalIndexStats"];
export type RelationalIndexStatus = components["schemas"]["RelationalIndexStatus"];
export type RelationalIndexRangeStatus = components["schemas"]["RelationalIndexRangeStatus"];
export type RelationalIndexBuildState = components["schemas"]["RelationalIndexBuildState"];
export type RelationalIndexBuildFailure = components["schemas"]["RelationalIndexBuildFailure"];
export type IndexMaintenanceRequest = components["schemas"]["IndexMaintenanceRequest"];
export type IndexMaintenanceResponse = components["schemas"]["IndexMaintenanceResponse"];
export type IndexMaintenanceOwnerProof = components["schemas"]["IndexMaintenanceOwnerProof"];
export type RelationalRowIndexBound = components["schemas"]["RelationalRowIndexBound"];
export type CreatedIndex = components["schemas"]["CreatedIndex"];
export type IndexType = components["schemas"]["IndexType"];
export type IndexStatus = components["schemas"]["IndexStatus"];
export type IndexPublicationToken = components["schemas"]["IndexPublicationToken"];
export type IndexPublicationStatus = components["schemas"]["IndexPublicationStatus"];
export type IndexPublicationState = components["schemas"]["IndexPublicationState"];
export type IndexPublicationPhase = components["schemas"]["IndexPublicationPhase"];
export type IndexPublicationFailure = components["schemas"]["IndexPublicationFailure"];
export type IndexRuntimeCapabilities = components["schemas"]["IndexRuntimeCapabilities"];
export type ClusterStatus = components["schemas"]["ClusterStatus"];

// Graph index types
export type GraphIndexConfig = components["schemas"]["GraphIndexConfig"];
export type GraphIndexStats = components["schemas"]["GraphIndexStats"];
export type GraphMetricActionResponse = components["schemas"]["GraphMetricActionResponse"];
export type GraphMetricBuildPageStatus = components["schemas"]["GraphMetricBuildPageStatus"];
export type GraphMetricEdgeFilterStatus = components["schemas"]["GraphMetricEdgeFilterStatus"];
export type GraphMetricEvent = components["schemas"]["GraphMetricEvent"];
export type GraphMetricFilter = components["schemas"]["GraphMetricFilter"];
export type GraphMetricOrder = components["schemas"]["GraphMetricOrder"];
export type GraphMetricProfile = components["schemas"]["GraphMetricProfile"];
export type GraphMetricQuery = components["schemas"]["GraphMetricQuery"];
export type GraphMetricRerank = components["schemas"]["GraphMetricRerank"];
export type GraphMetricRerankScoreDetails = components["schemas"]["GraphMetricRerankScoreDetails"];
export type GraphMetricResult = components["schemas"]["GraphMetricResult"];
export type GraphMetricRuntimeStats = components["schemas"]["GraphMetricRuntimeStats"];
export type GraphMetricScore = components["schemas"]["GraphMetricScore"];
export type GraphMetricStatus = components["schemas"]["GraphMetricStatus"];
export type GraphMetricFreshness = NonNullable<
  components["schemas"]["GraphTraversal"]["metric_freshness"]
>;
export type QueryScoreDetails = components["schemas"]["QueryScoreDetails"];
export type EdgeTypeConfig = components["schemas"]["EdgeTypeConfig"];
export type EdgeTopology = NonNullable<EdgeTypeConfig["topology"]>;

// Graph query and traversal types
export type Edge = components["schemas"]["Edge"];
export type EdgeDirection = components["schemas"]["EdgeDirection"];
export type EdgesResponse = components["schemas"]["EdgesResponse"];
export type TraversalRules = components["schemas"]["TraversalRules"];
export type TraversalResult = components["schemas"]["TraversalResult"];
export type GraphDocumentFilter = components["schemas"]["GraphDocumentFilter"];
export type GraphEdgeWeightRange = components["schemas"]["GraphEdgeWeightRange"];
export type GraphPathObjective = components["schemas"]["GraphPathObjective"];
export type GraphPathEndpoint = components["schemas"]["GraphPathEndpoint"];
export type GraphPathEdge = components["schemas"]["GraphPathEdge"];
export type GraphPath = components["schemas"]["GraphPath"];
export type GraphMatchEdge = components["schemas"]["GraphMatchEdge"];
export type GraphAliasOperand = components["schemas"]["GraphAliasOperand"];
export type GraphNotEqualPredicate = components["schemas"]["GraphNotEqualPredicate"];
export type GraphNotExistsPattern = components["schemas"]["GraphNotExistsPattern"];
export type GraphMatchNode = components["schemas"]["GraphMatchNode"];
export type GraphOptionalMatch = components["schemas"]["GraphOptionalMatch"];
export type GraphMatch = components["schemas"]["GraphMatch"];
export type GraphMatchQuery = components["schemas"]["GraphMatchQuery"];
export type GraphTraversal = components["schemas"]["GraphTraversal"];
export type GraphTraverseQuery = components["schemas"]["GraphTraverseQuery"];
export type GraphShortestPath = components["schemas"]["GraphShortestPath"];
export type GraphShortestPathQuery = components["schemas"]["GraphShortestPathQuery"];
export type GraphKShortestPaths = components["schemas"]["GraphKShortestPaths"];
export type GraphKShortestPathsQuery = components["schemas"]["GraphKShortestPathsQuery"];
export type GraphQuery = components["schemas"]["GraphQuery"];
/** @deprecated Use GraphQuery through QueryRequest.graph_queries. */
export type LegacyGraphQuery = components["schemas"]["LegacyGraphQuery"];
/** @deprecated Compatibility type for LegacyGraphQuery. */
export type GraphQueryType = components["schemas"]["GraphQueryType"];
/** @deprecated Compatibility type for LegacyGraphQuery. */
export type GraphQueryParams = components["schemas"]["GraphQueryParams"];
/** @deprecated Compatibility type for LegacyGraphQuery. */
export type PatternStep = components["schemas"]["PatternStep"];
/** @deprecated Compatibility type for legacy graph result matches. */
export type PatternMatch = components["schemas"]["PatternMatch"];
export type GraphResult = components["schemas"]["GraphResult"];
export type GraphBindingsResult = components["schemas"]["GraphBindingsResult"];
export type GraphAggregatesResult = components["schemas"]["GraphAggregatesResult"];
export type GraphNodesResult = components["schemas"]["GraphNodesResult"];
export type GraphPathResult = components["schemas"]["GraphPathResult"];
export type GraphPathsResult = components["schemas"]["GraphPathsResult"];
export type LegacyGraphSearchResult = components["schemas"]["LegacyGraphSearchResult"];
export type GraphAggregateValue = components["schemas"]["GraphAggregateValue"];
export type GraphResultStats = components["schemas"]["GraphResultStats"];
export type GraphExactResultStats = components["schemas"]["GraphExactResultStats"];
export type GraphResultRow = components["schemas"]["GraphResultRow"];
export type GraphResultBinding = components["schemas"]["GraphResultBinding"];
export type GraphBindingNode = components["schemas"]["GraphBindingNode"];
export type GraphResultNode = components["schemas"]["GraphResultNode"];
export type GraphNodeSelector = components["schemas"]["GraphNodeSelector"];
export type GraphKeyNodeSelector = components["schemas"]["GraphKeyNodeSelector"];
export type GraphIdentityNodeSelector = components["schemas"]["GraphIdentityNodeSelector"];
export type GraphResultRefNodeSelector = components["schemas"]["GraphResultRefNodeSelector"];
export type GraphReturn = components["schemas"]["GraphReturn"];
export type GraphBindingsReturn = components["schemas"]["GraphBindingsReturn"];
export type GraphAggregatesReturn = components["schemas"]["GraphAggregatesReturn"];
export type GraphCountAggregate = components["schemas"]["GraphCountAggregate"];
export type GraphRowCountAggregate = components["schemas"]["GraphRowCountAggregate"];
export type GraphRowCountTarget = components["schemas"]["GraphRowCountTarget"];
export type GraphAliasCountAggregate = components["schemas"]["GraphAliasCountAggregate"];
export type GraphWhereExpression = components["schemas"]["GraphWhereExpression"];
export type PathWeightMode = components["schemas"]["PathWeightMode"];

// User and permission types
export type User = components["schemas"]["User"];
export type CreateUserRequest = components["schemas"]["CreateUserRequest"];
export type UpdatePasswordRequest = components["schemas"]["UpdatePasswordRequest"];
export type Permission = components["schemas"]["Permission"];
export type ResourceType = components["schemas"]["ResourceType"];
export type PermissionType = components["schemas"]["PermissionType"];

// Backup/Restore types
export type BackupRequest = components["schemas"]["BackupRequest"];
export type RestoreRequest = components["schemas"]["RestoreRequest"];
export type ClusterRestoreRequest = components["schemas"]["ClusterRestoreRequest"];
export type RestoreJob = components["schemas"]["RestoreJob"];

// Lookup/Scan types
export type ScanKeysRequest = Omit<components["schemas"]["ScanKeysRequest"], "filter_query"> & {
  /** Full JSON Antfly filter query with proper type checking */
  filter_query?: AntflyQuery;
};

// Schema types
export type DocumentSchema = components["schemas"]["DocumentSchema"];

// Embedding types
export type Embedding = components["schemas"]["Embedding"];
export type DenseEmbedding = number[];
export type SparseEmbedding = { indices: number[]; values: number[] };
/** Base64-encoded string of little-endian float32 bytes (~4x more compact than DenseEmbedding). */
export type PackedDenseEmbedding = string;
/** Packed sparse embedding with base64-encoded little-endian uint32 indices and float32 values. */
export type PackedSparseEmbedding = {
  packed_indices: string;
  packed_values: string;
};

// Search and aggregation types
export type AggregationType = components["schemas"]["AggregationType"];
export type AggregationRequest = components["schemas"]["AggregationRequest"];
export type AggregationResult = components["schemas"]["AggregationResult"];
export type AggregationBucket = components["schemas"]["AggregationBucket"];
export type CalendarInterval = components["schemas"]["CalendarInterval"];
export type DistanceUnit = components["schemas"]["DistanceUnit"];
export type SignificanceAlgorithm = components["schemas"]["SignificanceAlgorithm"];
export type AggregationRange = components["schemas"]["AggregationRange"];
export type AggregationDateRange = components["schemas"]["AggregationDateRange"];
export type DistanceRange = components["schemas"]["DistanceRange"];
export type AntflyType = components["schemas"]["AntflyType"];
export type FieldMappingType = components["schemas"]["FieldMappingType"];
export type DocumentFieldMapping = components["schemas"]["DocumentFieldMapping"];
export type DocumentSubfieldMapping = components["schemas"]["DocumentSubfieldMapping"];
export type TemplateFieldMapping = components["schemas"]["TemplateFieldMapping"];
export type DynamicTemplate = components["schemas"]["DynamicTemplate"];

// Connection types
export type ConnectionsResponse = components["schemas"]["ConnectionsResponse"];
export type Connection = components["schemas"]["Connection"];
export type ConnectionKind = components["schemas"]["ConnectionKind"];
export type ConnectionStatus = components["schemas"]["ConnectionStatus"];
export type InferenceProviderType = components["schemas"]["InferenceProviderType"];
export type ConnectedModel = components["schemas"]["ConnectedModel"];
export type ConnectedModelType = components["schemas"]["ConnectedModelType"];
export type InferenceConnection = components["schemas"]["InferenceConnection"];
export type ExternalIoProtocol = components["schemas"]["ExternalIoProtocol"];
export type ExternalIoConnection = components["schemas"]["ExternalIoConnection"];
export type CdcConnection = components["schemas"]["CdcConnection"];

// Model and reranker types
export type EmbedderConfig = components["schemas"]["EmbedderConfig"];
export type IndexEmbedderConfig = components["schemas"]["IndexEmbedderConfig"];
export type RerankerConfig = components["schemas"]["RerankerConfig"];
/** Personal plan configuration cannot carry API credentials or sampling settings. */
export type GeneratorConfig =
  | Exclude<components["schemas"]["GeneratorConfig"], { provider: "chatgpt" }>
  | (Extract<components["schemas"]["GeneratorConfig"], { provider: "chatgpt" }> & {
      api_key?: never;
      url?: never;
      temperature?: never;
      max_tokens?: never;
      top_p?: never;
      top_k?: never;
      frequency_penalty?: never;
      presence_penalty?: never;
    });
export type EmbedderProvider = components["schemas"]["EmbedderProvider"];
export type IndexEmbedderProvider = NonNullable<IndexEmbedderConfig["provider"]>;
export const embedderProviderCapabilities = {
  cloudflare: { index: true },
  antfly: { index: true },
  bedrock: { index: true },
  cohere: { index: false },
  gemini: { index: false },
  ollama: { index: true },
  openai: { index: true },
  openrouter: { index: true },
  vertex: { index: false },
} as const satisfies Record<EmbedderProvider, { index: boolean }>;
export const embedderProviders = Object.keys(embedderProviderCapabilities) as EmbedderProvider[];
export const indexEmbedderProviders = embedderProviders.filter(
  (provider): provider is IndexEmbedderProvider => embedderProviderCapabilities[provider].index
);
export type GeneratorProvider = components["schemas"]["GeneratorProvider"];
export const generatorProviderCapabilities = {
  cloudflare: {},
  anthropic: {},
  antfly: {},
  bedrock: {},
  apple: {},
  gemini: {},
  ollama: {},
  openai: {},
  chatgpt: {},
  openrouter: {},
  vertex: {},
} as const satisfies Record<GeneratorProvider, object>;
export const generatorProviders = Object.keys(generatorProviderCapabilities) as GeneratorProvider[];

// AI response types
export type ClassificationTransformationResult =
  components["schemas"]["ClassificationTransformationResult"];
export type RouteType = components["schemas"]["RouteType"];
export type QueryStrategy = components["schemas"]["QueryStrategy"];
export type SemanticQueryMode = components["schemas"]["SemanticQueryMode"];

// GenerationConfidence is a convenience type for the confidence assessment fields
// on RetrievalAgentResult (generation_confidence + context_relevance)
export interface GenerationConfidence {
  generation_confidence: number;
  context_relevance: number;
}

// Query Builder Agent types
export type QueryBuilderRequest = components["schemas"]["QueryBuilderRequest"];
export type QueryBuilderResult = components["schemas"]["QueryBuilderResult"];

// Chat/Retrieval types (used by retrieval agent's tool-calling mode)
export type ChatMessage = components["schemas"]["ChatMessage"];
export type ChatMessageRole = components["schemas"]["ChatMessageRole"];
export type ToolCall = components["schemas"]["ToolCall"];
export type ToolCallFunction = components["schemas"]["ToolCallFunction"];
export type ChatToolName = components["schemas"]["ChatToolName"];
export type ChatToolsConfig = components["schemas"]["ChatToolsConfig"];
export type FilterSpec = components["schemas"]["FilterSpec"];
export type AgentDecision = components["schemas"]["AgentDecision"];
export type AgentQuestion = components["schemas"]["AgentQuestion"];
export type AgentQuestionKind = components["schemas"]["AgentQuestionKind"];
export type AgentStatus = components["schemas"]["AgentStatus"];
export type AgentStep = components["schemas"]["AgentStep"];
export type AgentStepKind = components["schemas"]["AgentStepKind"];
export type AgentStepStatus = components["schemas"]["AgentStepStatus"];
export type WebSearchConfig = components["schemas"]["WebSearchConfig"];
export type WebSearchProviderConfig = components["schemas"]["WebSearchProviderConfig"];
export type ExaSearchConfig = components["schemas"]["ExaSearchConfig"];
export type FetchConfig = components["schemas"]["FetchConfig"];

// Eval types
export type EvalConfig = components["schemas"]["EvalConfig"];
export type EvalRequest = components["schemas"]["EvalRequest"];
export type EvalResult = components["schemas"]["EvalResult"];
export type EvalScores = components["schemas"]["EvalScores"];
export type EvaluatorScore = components["schemas"]["EvaluatorScore"];
export type EvalSummary = components["schemas"]["EvalSummary"];
export type EvaluatorName = components["schemas"]["EvaluatorName"];

// Error type
export type AntflyError = components["schemas"]["Error"];

// Join types
export type JoinClause = components["schemas"]["JoinClause"];
export type JoinCondition = components["schemas"]["JoinCondition"];
export type JoinFilters = components["schemas"]["JoinFilters"];
export type JoinOperator = components["schemas"]["JoinOperator"];
export type JoinProfile = components["schemas"]["JoinProfile"];
export type JoinStrategy = components["schemas"]["JoinStrategy"];
export type JoinType = components["schemas"]["JoinType"];

// Query profiling types
export type QueryProfile = components["schemas"]["QueryProfile"];
export type SortProfile = components["schemas"]["SortProfile"];
export type ShardsProfile = components["schemas"]["ShardsProfile"];
export type RerankerProfile = components["schemas"]["RerankerProfile"];
export type MergeProfile = components["schemas"]["MergeProfile"];

// Utility type for extracting response data
export type ResponseData<T extends keyof operations> = operations[T]["responses"] extends {
  200: infer R;
}
  ? R extends { content: { "application/json": infer D } }
    ? D
    : never
  : never;

// Authentication configuration for the client
export type AntflyAuth =
  | { type: "basic"; username: string; password: string }
  | { type: "apiKey"; keyId: string; keySecret: string }
  | { type: "token"; token: string }
  | { username: string; password: string }; // backwards compat (no 'type' field)

// Configuration types for the client
export interface AntflyConfig {
  /** Bounded local admission; pass an owner to share capacity across clients. */
  requestAdmission?: RequestAdmission | RequestAdmissionOptions;
  baseUrl: string;
  headers?: Record<string, string>;
  auth?: AntflyAuth;
}

export type AgentContextManagement = components["schemas"]["AgentContextManagement"];
export type AgentContextEvent = components["schemas"]["AgentContextEvent"];
export type AgentContextDiagnostics = components["schemas"]["AgentContextDiagnostics"];

// Retrieval Agent types
export type RetrievalNavigationConfig = components["schemas"]["RetrievalNavigationConfig"];
export type RetrievalAgentRequest = components["schemas"]["RetrievalAgentRequest"];
export type RetrievalAgentResult = components["schemas"]["RetrievalAgentResult"];
export type RetrievalAgentSteps = components["schemas"]["RetrievalAgentSteps"];
export type SSEStepStarted = components["schemas"]["SSEStepStarted"];
export type SSEToolMode = components["schemas"]["SSEToolMode"];

// Retrieval Agent streaming callbacks for structured SSE events
export interface RetrievalAgentStreamCallbacks {
  onContextManagement?: (event: AgentContextEvent) => void;
  onClassification?: (data: ClassificationTransformationResult) => void;
  /** @deprecated Use structured step events for retrieval activity. */
  onReasoning?: (chunk: string) => void;
  onHit?: (hit: QueryHit) => void;
  onGeneration?: (chunk: string) => void;
  onConfidence?: (data: GenerationConfidence) => void;
  /** @deprecated Legacy canned suggestions. User clarifications are returned in the result. */
  onFollowup?: (question: string) => void;
  onEvalResult?: (data: EvalResult) => void;
  onToolMode?: (data: SSEToolMode) => void;
  onStepStarted?: (step: SSEStepStarted) => void;
  onStepProgress?: (data: Record<string, unknown>) => void;
  onStepCompleted?: (step: AgentStep) => void;
  onDone?: (data: RetrievalAgentResult) => void;
  /** Receives typed failures, including InferenceCapacityError with retryAfterMs. */
  onErrorDetail?: (error: Error) => void;
  /** Legacy message callback; use onErrorDetail for structured retry handling. */
  onError?: (error: string) => void;
}

// Research Agent types
export type ResearchPhase = components["schemas"]["ResearchPhase"];
export type ResearchBudget = components["schemas"]["ResearchBudget"];
export type ResearchStepConfig = components["schemas"]["ResearchStepConfig"];
export type ResearchRetrievalStepConfig = components["schemas"]["ResearchRetrievalStepConfig"];
export type ResearchWriteStepConfig = components["schemas"]["ResearchWriteStepConfig"];
export type ResearchAgentSteps = components["schemas"]["ResearchAgentSteps"];
export type ResearchSubQuestion = components["schemas"]["ResearchSubQuestion"];
export type ResearchPlan = components["schemas"]["ResearchPlan"];
export type ResearchClaim = components["schemas"]["ResearchClaim"];
export type ResearchFinding = components["schemas"]["ResearchFinding"];
export type ResearchEvidence = components["schemas"]["ResearchEvidence"];
export type ResearchReflection = components["schemas"]["ResearchReflection"];
export type ResearchReportSection = components["schemas"]["ResearchReportSection"];
export type ResearchReport = components["schemas"]["ResearchReport"];
export type ResearchCitation = components["schemas"]["ResearchCitation"];
export type ResearchUnsupportedClaim = components["schemas"]["ResearchUnsupportedClaim"];
export type ResearchVerification = components["schemas"]["ResearchVerification"];
export type ResearchUsage = components["schemas"]["ResearchUsage"];
export type ResearchState = components["schemas"]["ResearchState"];
export type ResearchIncompleteDetails = components["schemas"]["ResearchIncompleteDetails"];
export type ResearchAgentRequest = components["schemas"]["ResearchAgentRequest"];
export type ResearchAgentResult = components["schemas"]["ResearchAgentResult"];
export type ResearchJobState = components["schemas"]["ResearchJobState"];
export type ResearchJobStartRequest = components["schemas"]["ResearchJobStartRequest"];
export type ResearchJobAdvanceRequest = components["schemas"]["ResearchJobAdvanceRequest"];
export type ResearchJob = components["schemas"]["ResearchJob"];

/** `step_progress` payload for phase `plan`: the brief and initial sub-questions. */
export type ResearchPlanProgress = ResearchPlan;

/** `step_progress` payload for phase `sub_question_started`. */
export interface ResearchSubQuestionStartedProgress {
  sub_question_id: string;
  question: string;
  round?: number;
}

/** `step_progress` payload for phase `section`: one report section as it is written. */
export interface ResearchSectionProgress {
  index: number;
  heading: string;
}

// Research Agent streaming callbacks for structured SSE events
export interface ResearchAgentStreamCallbacks {
  onContextManagement?: (event: AgentContextEvent) => void;
  onStepStarted?: (step: SSEStepStarted) => void;
  onPlan?: (plan: ResearchPlanProgress) => void;
  onSubQuestionStarted?: (event: ResearchSubQuestionStartedProgress) => void;
  onFinding?: (finding: ResearchFinding) => void;
  onReflection?: (reflection: ResearchReflection) => void;
  onSection?: (section: ResearchSectionProgress) => void;
  onVerification?: (verification: ResearchVerification) => void;
  onGeneration?: (chunk: string) => void;
  onStepCompleted?: (step: AgentStep) => void;
  onDone?: (data: ResearchAgentResult) => void;
  /** Receives typed failures, including InferenceCapacityError with retryAfterMs. */
  onErrorDetail?: (error: Error) => void;
  /** Legacy message callback; use onErrorDetail for structured retry handling. */
  onError?: (error: string) => void;
}

/** Options for AntflyClient.runResearchJob. */
export interface RunResearchJobOptions {
  /** Maximum phases to run per advance call (server default 1, max 10). */
  maxPhasesPerAdvance?: number;
  /** Called with the latest job snapshot after start and after every advance or poll. */
  onJob?: (job: ResearchJob) => void;
  /** Aborts queued/in-flight calls and polling waits. Does not cancel the durable job itself. */
  signal?: AbortSignal;
}

// Chat Agent convenience types for multi-turn conversation
export interface ChatAgentConfig {
  /** Generator configuration (provider, model, temperature) */
  generator: GeneratorConfig;
  /** Table to search */
  table?: string;
  /** Semantic indexes to use */
  semanticIndexes?: string[];
  retrievalMode?: "planned" | "semantic";
  /** Domain-specific knowledge for the agent */
  agentKnowledge?: string;
  /** System prompt override */
  systemPrompt?: string;
  /** Maximum tool iterations per turn */
  maxInternalIterations?: number;
  /** Number of follow-up questions to generate */
  followUpCount?: number;
  /** Results limit per search */
  limit?: number;
  /** Retrieval agent steps configuration */
  steps?: RetrievalAgentSteps;
}

/** Callbacks for chat agent streaming, extending retrieval callbacks with chat-specific events */
export interface ChatStreamCallbacks extends RetrievalAgentStreamCallbacks {
  /** Called when the assistant's full message is assembled after streaming completes */
  onAssistantMessage?: (message: string) => void;
  /** Called with the updated full message history after each turn */
  onMessagesUpdated?: (messages: ChatMessage[]) => void;
}

/** Result from a chat agent turn */
export interface ChatAgentTurnResult {
  /** The retrieval agent result for this turn */
  result: RetrievalAgentResult;
  /** Updated conversation history including this turn */
  messages: ChatMessage[];
}

// Web search result from the web_search tool
export interface WebSearchResultItem {
  title: string;
  url: string;
  snippet: string;
  source?: string;
}

// Helper type for query building with proper Antfly query types
export interface QueryOptions {
  table?: string;
  fullTextSearch?: AntflyQuery;
  semanticSearch?: string;
  limit?: number;
  offset?: number;
  fields?: string[];
  orderBy?: Record<string, boolean>;
  aggregations?: Record<string, AggregationRequest>;
}

export type GraphRelationshipFilter = components["schemas"]["GraphRelationshipFilter"];
export type GraphRelationshipPropertyPredicate =
  components["schemas"]["GraphRelationshipPropertyPredicate"];
// System catalog resources and lifecycle requests.
export type DatabaseCatalogRecord = components["schemas"]["DatabaseCatalogRecord"];
export type NamespaceCatalogRecord = components["schemas"]["NamespaceCatalogRecord"];
export type TablespaceCatalogRecord = components["schemas"]["TablespaceCatalogRecord"];
export type CreateTablespaceRequest = components["schemas"]["CreateTablespaceRequest"];
export type CatalogTablespaceBindingRequest =
  components["schemas"]["CatalogTablespaceBindingRequest"];
export type RenameCatalogResourceRequest = components["schemas"]["RenameCatalogResourceRequest"];

export type ChatGPTAccount = components["schemas"]["ChatGPTAccount"];
export type ChatGPTBegin = components["schemas"]["ChatGPTBegin"];
export type ChatGPTOutcome = components["schemas"]["ChatGPTOutcome"];

/** Require a query or SQL read to include an ingestion write receipt. */
export function readAfterWrite(receipt: ReadReceipt, waitMs = 5000): ReadRequirements {
  return {
    visibility: "accepted",
    after_write: {
      table_id: receipt.table_id,
      object_generation: receipt.object_generation,
      wal_lsn: receipt.wal_lsn,
    },
    wait_ms: waitMs,
  };
}

export type EntityCurationResult = components["schemas"]["EntityCurationResult"];

export type EntityMergeRequest = components["schemas"]["EntityMergeRequest"];

export type GraphResolverSuppressionConfig =
  components["schemas"]["GraphResolverSuppressionConfig"];

export type ResolverCurationState = components["schemas"]["ResolverCurationState"];

export type ResolverList = components["schemas"]["ResolverList"];

export type ResolverMergeRequest = components["schemas"]["ResolverMergeRequest"];

export type ResolverMutationResult = components["schemas"]["ResolverMutationResult"];

export type ResolverNamespaceRequest = components["schemas"]["ResolverNamespaceRequest"];

export type ResolverRedirectList = components["schemas"]["ResolverRedirectList"];

export type ResolverRenderRequest = components["schemas"]["ResolverRenderRequest"];

export type ResolverRenderResponse = components["schemas"]["ResolverRenderResponse"];

export type ResolverResolveRequest = components["schemas"]["ResolverResolveRequest"];

export type ResolverResolveResponse = components["schemas"]["ResolverResolveResponse"];

export type ResolverResolvedEntity = components["schemas"]["ResolverResolvedEntity"];

export type ResolverReviewDecision = components["schemas"]["ResolverReviewDecision"];

export type ResolverReviewPage = components["schemas"]["ResolverReviewPage"];

export type ResolverSummary = components["schemas"]["ResolverSummary"];

export type ResolverSuppressionList = components["schemas"]["ResolverSuppressionList"];

export type ResolverSuppressionRequest = components["schemas"]["ResolverSuppressionRequest"];

export type ResolverUnmergeRequest = components["schemas"]["ResolverUnmergeRequest"];

export type ResolverWait = components["schemas"]["ResolverWait"];

export type EntityConsumerProgressPage = components["schemas"]["EntityConsumerProgressPage"];
export type EntityNamespaceOutcome = components["schemas"]["EntityNamespaceOutcome"];

// Table privacy policies and inspection contracts.
export type PrivacyProducer = components["schemas"]["PrivacyProducer"];
export type PrivacyCategory = components["schemas"]["PrivacyCategory"];
export type PrivacyPolicy = components["schemas"]["PrivacyPolicy"];
export type PrivacyFinding = components["schemas"]["PrivacyFinding"];
export type PrivacyStatus = components["schemas"]["PrivacyStatus"];
export type PrivacyPreviewRequest = components["schemas"]["PrivacyPreviewRequest"];
export type PrivacyPreview = components["schemas"]["PrivacyPreview"];
export type PrivacyScanRequest = components["schemas"]["PrivacyScanRequest"];
export type PrivacyScan = components["schemas"]["PrivacyScan"];
export type PrivacyFindingsPage = components["schemas"]["PrivacyFindingsPage"];
