// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/*
Copyright 2026 The Antfly Contributors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package sdk

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
	"github.com/antflydb/antfly/go/pkg/sdk/query"
)

// BatchRequest represents a batch operation request with flexible insert types.
// Unlike the oapi.BatchRequest, this version allows Inserts to accept any type
// (including structs) which will be automatically marshaled.
type BatchRequest struct {
	// Deletes List of keys to delete.
	Deletes []string `json:"deletes,omitempty"`

	// Inserts Map of key to document. Documents can be any type (map, struct, etc.)
	// and will be automatically marshaled to JSON.
	Inserts map[string]any `json:"inserts,omitempty"`

	// Transforms Array of transform operations for in-place document updates using MongoDB-style operators.
	// Transform operations allow you to modify documents without read-modify-write races:
	// - Operations are applied atomically on the server
	// - Multiple operations per document are applied in sequence
	// - Supports $set, $setOnInsert, $unset, $inc, $push, $pull, $addToSet, $min, and $max
	Transforms []Transform `json:"transforms,omitempty"`

	// CommitRequires selects required precommit enrichment work. Leave empty to
	// preserve the server or embedded compatibility default. Unsupported engines
	// reject explicit requirements before committing.
	CommitRequires CommitRequires `json:"commit_requires,omitempty"`

	// SyncLevel selects the response acknowledgment/publication barrier.
	SyncLevel SyncLevel `json:"sync_level,omitempty"`
}

// BatchResult represents the result of a batch operation with detailed failure information
type BatchResult struct {
	// Status is "committed", "committed_pending", or
	// "committed_repair_required". A pending result has a durable commit
	// decision but has not yet reached the requested visibility or
	// participant-recovery barrier. Repair-required means the primary write
	// committed but terminal enrichment debt needs operator action.
	Status string `json:"status,omitempty"`

	// Deleted Number of documents successfully deleted
	Deleted int `json:"deleted,omitempty"`

	// Inserted Number of documents successfully inserted
	Inserted int `json:"inserted,omitempty"`

	// Transformed Number of documents successfully transformed
	Transformed int `json:"transformed,omitempty"`

	// Failed List of failed operations with error details
	Failed []struct {
		// Error message for this failure
		Error string `json:"error,omitempty"`

		// Id The document ID that failed
		Id string `json:"id,omitempty"`
	} `json:"failed,omitempty"`
}

type HierarchyAncestors = oapi.HierarchyAncestors
type HierarchyChildParent = oapi.HierarchyChildParent
type HierarchyChildParentLevel = oapi.HierarchyChildParentLevel
type HierarchyChildren = oapi.HierarchyChildren
type HierarchyChildrenLevel = oapi.HierarchyChildrenLevel
type HierarchyChildrenOrderBy = oapi.HierarchyChildrenOrderBy
type HierarchyChildrenOrderByDesc = oapi.HierarchyChildrenOrderByDesc
type HierarchyChildrenOrderByField = oapi.HierarchyChildrenOrderByField
type HierarchyChildrenSearchAfter = oapi.HierarchyChildrenSearchAfter
type HierarchyGroupBy = oapi.HierarchyGroupBy
type HierarchyGroupByLevel = oapi.HierarchyGroupByLevel
type HierarchyMatches = oapi.HierarchyMatches
type HierarchyProjection = oapi.HierarchyProjection
type QueryHierarchy = oapi.QueryHierarchy

const (
	HierarchyChildParentLevelSource                          = oapi.HierarchyChildParentLevelSource
	HierarchyChildrenLevelUnit                               = oapi.HierarchyChildrenLevelUnit
	HierarchyChildrenOrderByDescFalse                        = oapi.HierarchyChildrenOrderByDescFalse
	HierarchyChildrenOrderByFieldUnderscoreHierarchyPosition = oapi.HierarchyChildrenOrderByFieldUnderscoreHierarchyPosition
	HierarchyGroupByLevelSource                              = oapi.HierarchyGroupByLevelSource
	HierarchyGroupByLevelUnit                                = oapi.HierarchyGroupByLevelUnit
)

// IndexDistanceBounds selects an exclusive distance interval in a dense index's native metric.
type IndexDistanceBounds = oapi.IndexDistanceBounds

// QueryRequest represents a query request with strongly-typed query fields.
// This is the SDK-friendly version of oapi.QueryRequest with Query types instead of json.RawMessage.
type QueryRequest struct {
	// Table name to query
	Table string `json:"table,omitempty"`

	// Text is shorthand for one text retriever named "text" matching every
	// text field. To scope a field, use Retrievers.
	Text string `json:"text,omitempty"`

	// Vector is shorthand for one semantic retriever named "vector" over the
	// table's only embeddings index of its dimension. With Text, the two
	// lists are fused. To name the index, use Retrievers.
	Vector []float32 `json:"vector,omitempty"`

	// Query is the canonical query AST. With Retrievers it decides membership
	// only and never scores.
	Query json.RawMessage `json:"query,omitempty"`

	// Retrievers are named ranked sources (text, semantic, graph_metric). They
	// replace FullTextSearch, FullTextIndex, SemanticSearch, Embeddings,
	// Indexes, SearchEffort, DistanceUnder, DistanceOver and GraphMetric.
	Retrievers map[string]QueryRetriever `json:"retrievers,omitempty"`

	// Fusion combines retriever lists, with weights keyed by retriever name.
	// It replaces MergeConfig.
	Fusion *QueryFusion `json:"fusion,omitempty"`

	// Rerank lists ordered stages over the fused candidates. It replaces
	// Reranker and GraphMetricRerank.
	Rerank []QueryRerankStage `json:"rerank,omitempty"`

	// Computed names values returned in each hit's _computed member.
	Computed map[string]map[string]any `json:"computed,omitempty"`

	// PostFilter filters hits on computed values after ranking and
	// aggregations. It requires an evaluate rerank stage.
	PostFilter map[string]any `json:"post_filter,omitempty"`

	// Graph contains named graph operations. It replaces GraphQueries.
	Graph map[string]GraphQuery `json:"graph,omitempty"`

	// Execution holds execution controls such as timeout_ms and profile.
	Execution *QueryExecution `json:"execution,omitempty"`

	// Count whether to return only the count of matching documents.
	// Count-only requests do not support OrderBy, SearchAfter, or SearchBefore.
	Count bool `json:"count,omitempty"`

	// DistanceOver minimum distance for semantic similarity search.
	//
	// Deprecated: v0.4 alias; use a semantic retriever's min_distance.
	DistanceOver *float32 `json:"distance_over,omitempty"`

	// DistanceUnder maximum distance for semantic similarity search.
	//
	// Deprecated: v0.4 alias; use a semantic retriever's max_distance.
	DistanceUnder *float32 `json:"distance_under,omitempty"`

	// Profile includes execution details and per-index contributions in the response.
	Profile bool `json:"profile,omitempty"`

	// IndexDistanceBounds limits candidates before grouping and fusion. Keys
	// are selected dense index names. Omit DistanceUnder and DistanceOver.
	IndexDistanceBounds map[string]IndexDistanceBounds `json:"index_distance_bounds,omitempty"`

	// Embeddings supplies dense or sparse vectors directly. Its keys select indexes
	// when Indexes is omitted; Indexes may select or order an explicit subset.
	// Supports both dense ([]float32 via Embedding0) and sparse ({Indices, Values} via Embedding1) embeddings.
	Embeddings map[string]Embedding `json:"embeddings,omitempty"`

	// ExclusionQuery strongly-typed Bleve search query for exclusions.
	//
	// Deprecated: v0.4 alias; use Query with bool.must_not.
	ExclusionQuery *query.Query `json:"-"`

	// Aggregations to compute
	Aggregations map[string]AggregationRequest `json:"aggregations,omitempty"`

	// Fields list of fields to include in the results
	Fields []string `json:"fields,omitempty"`

	// FilterPrefix restricts results to keys starting with this literal text.
	FilterPrefix string `json:"filter_prefix,omitempty"`

	// FilterQuery strongly-typed Bleve search query for filtering.
	//
	// Deprecated: v0.4 alias; use Query.
	FilterQuery *query.Query `json:"-"`

	// FullTextSearch strongly-typed Bleve search query for full-text search.
	//
	// Deprecated: v0.4 alias; use Retrievers (text) or Text.
	FullTextSearch *query.Query `json:"-"`

	// FullTextIndex selects the named full-text index used by FullTextSearch.
	// When omitted, the server uses the table schema's active full-text index.
	FullTextIndex string `json:"full_text_index,omitempty"`

	// Indexes to search (required for semantic search).
	//
	// Deprecated: v0.4 alias; name each index in a semantic retriever.
	Indexes []string `json:"indexes,omitempty"`

	// LimitSet preserves an explicit zero limit. Leave false to use the server default.
	LimitSet bool `json:"-"`

	// Limit maximum number of results to return or topk for semantic_search
	Limit int `json:"limit,omitempty"`

	// MergeConfig for combining results from semantic_search and full_text_search.
	//
	// Deprecated: v0.4 alias; use Fusion.
	MergeConfig MergeConfig `json:"merge_config"`

	// Offset number of results to skip for pagination.
	// Supported for text-backed, match_all, and filter-only requests; not semantic search.
	Offset int `json:"offset,omitempty"`

	// OrderBy specifies exact stored-field sort order.
	// Supported for text-backed, match_all, and filter-only requests; not semantic search or count-only requests.
	OrderBy []oapi.SortField `json:"order_by,omitempty"`

	// SearchAfter cursor for forward pagination. Pass typed _sort values from the last hit.
	// Requires OrderBy and is not supported for semantic search or count-only requests.
	SearchAfter []any `json:"search_after,omitempty"`

	// SearchBefore cursor for backward pagination. Pass typed _sort values from the first hit.
	// Requires OrderBy and is not supported for semantic search or count-only requests.
	SearchBefore []any `json:"search_before,omitempty"`

	// Reranker configuration for reranking results.
	//
	// Deprecated: v0.4 alias; use Rerank with a model stage.
	Reranker *RerankerConfig `json:"reranker,omitempty"`

	// Pruner configuration for pruning search results based on score quality
	Pruner Pruner `json:"pruner,omitzero"`

	// SemanticSearch text to use for semantic similarity search.
	//
	// Deprecated: v0.4 alias; use a semantic retriever.
	SemanticSearch string `json:"semantic_search,omitempty"`

	// GraphQueries contains declarative graph matching, traversal, and path queries.
	//
	// Deprecated: v0.4 alias; use Graph.
	GraphQueries map[string]GraphQuery `json:"graph_queries,omitempty"`

	// GraphMetric reads one globally ranked, published graph metric generation.
	GraphMetric *GraphMetricQuery `json:"graph_metric,omitempty"`

	// GraphMetricRerank blends a published graph metric into search hit scores.
	GraphMetricRerank *GraphMetricRerank `json:"graph_metric_rerank,omitempty"`

	// Hierarchy controls top-level result shape, bounded child hits, and projected ancestors.
	// A non-nil empty object selects direct index matches without ancestor hydration.
	Hierarchy *QueryHierarchy `json:"hierarchy,omitempty"`

	// Join configuration for joining data from another table.
	// Supports inner, left, and right joins with automatic strategy selection.
	Join JoinClause `json:"join"`

	// ForeignSources maps table names to foreign data source configurations for
	// query-time federated access. When a table name referenced in a query or join
	// appears in this map, the query is routed to the external data source instead
	// of Antfly storage.
	ForeignSources map[string]ForeignSource `json:"foreign_sources,omitempty"`
}

// MarshalJSON implements custom JSON marshalling for QueryRequest.
// It converts the strongly-typed *query.Query fields to json.RawMessage
// for compatibility with the OAPI layer.
func (q QueryRequest) MarshalJSON() ([]byte, error) {
	if q.GraphQueries != nil {
		if err := validateNamedGraphQueries(q.GraphQueries); err != nil {
			return nil, err
		}
	}
	if q.Graph != nil {
		if err := validateNamedGraphQueries(q.Graph); err != nil {
			return nil, err
		}
	}
	// Convert SDK QueryRequest to oapi.QueryRequest
	oapiReq := oapi.QueryRequest{
		Table:               q.Table,
		Count:               q.Count,
		DistanceOver:        q.DistanceOver,
		DistanceUnder:       q.DistanceUnder,
		Profile:             q.Profile,
		IndexDistanceBounds: q.IndexDistanceBounds,
		Embeddings:          q.Embeddings,
		Aggregations:        q.Aggregations,
		Fields:              nil,
		FilterPrefix:        q.FilterPrefix,
		FullTextIndex:       q.FullTextIndex,
		Indexes:             q.Indexes,
		Limit:               q.Limit,
		MergeConfig:         q.MergeConfig,
		Offset:              q.Offset,
		OrderBy:             q.OrderBy,
		SearchAfter:         q.SearchAfter,
		SearchBefore:        q.SearchBefore,
		Reranker:            q.Reranker,
		Pruner:              q.Pruner,
		SemanticSearch:      q.SemanticSearch,
		GraphQueries:        q.GraphQueries,
		Hierarchy:           q.Hierarchy,
		ForeignSources:      q.ForeignSources,
		Text:                q.Text,
		Vector:              q.Vector,
		Query:               q.Query,
		Retrievers:          q.Retrievers,
		Rerank:              q.Rerank,
		PostFilter:          q.PostFilter,
		Graph:               q.Graph,
	}
	if q.Fusion != nil {
		oapiReq.Fusion = *q.Fusion
	}
	if q.Computed != nil {
		oapiReq.Computed = &q.Computed
	}
	if q.Execution != nil {
		oapiReq.Execution = *q.Execution
	}
	if q.GraphMetric != nil {
		oapiReq.GraphMetric = *q.GraphMetric
	}
	if q.GraphMetricRerank != nil {
		oapiReq.GraphMetricRerank = *q.GraphMetricRerank
	}
	// Preserve the distinction between an omitted projection and an explicitly
	// empty identity-only projection. The generated OpenAPI type uses a pointer
	// for this optional array so [] remains present on the wire.
	if q.Fields != nil {
		oapiReq.Fields = &q.Fields
	}
	if !reflect.ValueOf(q.Join).IsZero() {
		oapiReq.Join = q.Join
	}

	// Marshal query fields to json.RawMessage
	var err error
	if q.FilterQuery != nil {
		oapiReq.FilterQuery, err = json.Marshal(q.FilterQuery)
		if err != nil {
			return nil, fmt.Errorf("marshalling filter_query: %w", err)
		}
	}
	if q.FullTextSearch != nil {
		oapiReq.FullTextSearch, err = json.Marshal(q.FullTextSearch)
		if err != nil {
			return nil, fmt.Errorf("marshalling full_text_search: %w", err)
		}
	}
	if q.ExclusionQuery != nil {
		oapiReq.ExclusionQuery, err = json.Marshal(q.ExclusionQuery)
		if err != nil {
			return nil, fmt.Errorf("marshalling exclusion_query: %w", err)
		}
	}

	data, err := json.Marshal(oapiReq)
	if err != nil {
		return nil, err
	}
	if reflect.ValueOf(q.Join).IsZero() || q.LimitSet {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(data, &fields); err != nil {
			return nil, err
		}
		if reflect.ValueOf(q.Join).IsZero() {
			delete(fields, "join")
		}
		if q.LimitSet {
			fields["limit"], err = json.Marshal(q.Limit)
			if err != nil {
				return nil, err
			}
		}
		return json.Marshal(fields)
	}
	return data, nil
}

// UnmarshalJSON implements custom JSON unmarshalling for QueryRequest.
// It converts json.RawMessage fields back to strongly-typed *query.Query.
func (q *QueryRequest) UnmarshalJSON(data []byte) error {
	// Unmarshal into oapi.QueryRequest
	var oapiReq oapi.QueryRequest
	if err := json.Unmarshal(data, &oapiReq); err != nil {
		return err
	}

	// Copy simple fields
	q.Table = oapiReq.Table
	q.Query = oapiReq.Query
	q.Retrievers = oapiReq.Retrievers
	q.Fusion = nil
	if !reflect.ValueOf(oapiReq.Fusion).IsZero() {
		q.Fusion = &oapiReq.Fusion
	}
	q.Rerank = oapiReq.Rerank
	q.Computed = nil
	if oapiReq.Computed != nil {
		q.Computed = *oapiReq.Computed
	}
	q.PostFilter = oapiReq.PostFilter
	q.Graph = oapiReq.Graph
	q.Execution = nil
	if !reflect.ValueOf(oapiReq.Execution).IsZero() {
		q.Execution = &oapiReq.Execution
	}
	q.Count = oapiReq.Count
	q.DistanceOver = oapiReq.DistanceOver
	q.DistanceUnder = oapiReq.DistanceUnder
	q.Profile = oapiReq.Profile
	q.IndexDistanceBounds = oapiReq.IndexDistanceBounds
	q.Embeddings = oapiReq.Embeddings
	q.Aggregations = oapiReq.Aggregations
	q.Fields = nil
	if oapiReq.Fields != nil {
		q.Fields = *oapiReq.Fields
	}
	q.FilterPrefix = oapiReq.FilterPrefix
	q.FullTextIndex = oapiReq.FullTextIndex
	q.Indexes = oapiReq.Indexes
	q.Limit = oapiReq.Limit
	var presence struct {
		Limit *int `json:"limit"`
	}
	if err := json.Unmarshal(data, &presence); err != nil {
		return err
	}
	q.LimitSet = presence.Limit != nil
	q.Text = oapiReq.Text
	q.Vector = oapiReq.Vector
	q.MergeConfig = oapiReq.MergeConfig
	q.Offset = oapiReq.Offset
	q.OrderBy = oapiReq.OrderBy
	q.SearchAfter = oapiReq.SearchAfter
	q.SearchBefore = oapiReq.SearchBefore
	q.Reranker = oapiReq.Reranker
	q.Pruner = oapiReq.Pruner
	q.SemanticSearch = oapiReq.SemanticSearch
	q.GraphMetric = nil
	if !reflect.ValueOf(oapiReq.GraphMetric).IsZero() {
		q.GraphMetric = &oapiReq.GraphMetric
	}
	q.GraphMetricRerank = nil
	if !reflect.ValueOf(oapiReq.GraphMetricRerank).IsZero() {
		q.GraphMetricRerank = &oapiReq.GraphMetricRerank
	}
	q.GraphQueries = oapiReq.GraphQueries
	if q.GraphQueries != nil {
		if err := validateNamedGraphQueries(q.GraphQueries); err != nil {
			return err
		}
	}
	q.Hierarchy = oapiReq.Hierarchy
	q.Join = oapiReq.Join
	q.ForeignSources = oapiReq.ForeignSources

	// Unmarshal query fields (only if not null and not empty)
	if len(oapiReq.FilterQuery) > 0 && !bytes.Equal(oapiReq.FilterQuery, []byte("null")) {
		q.FilterQuery = new(query.Query)
		if err := json.Unmarshal(oapiReq.FilterQuery, q.FilterQuery); err != nil {
			return fmt.Errorf("unmarshalling filter_query: %w", err)
		}
	}
	if len(oapiReq.FullTextSearch) > 0 && !bytes.Equal(oapiReq.FullTextSearch, []byte("null")) {
		q.FullTextSearch = new(query.Query)
		if err := json.Unmarshal(oapiReq.FullTextSearch, q.FullTextSearch); err != nil {
			return fmt.Errorf("unmarshalling full_text_search: %w", err)
		}
	}
	if len(oapiReq.ExclusionQuery) > 0 && !bytes.Equal(oapiReq.ExclusionQuery, []byte("null")) {
		q.ExclusionQuery = new(query.Query)
		if err := json.Unmarshal(oapiReq.ExclusionQuery, q.ExclusionQuery); err != nil {
			return fmt.Errorf("unmarshalling exclusion_query: %w", err)
		}
	}

	return nil
}

// MultiBatchRequest represents a cross-table batch operation.
type MultiBatchRequest struct {
	// CommitRequires is the default prerequisite for tables without an override.
	CommitRequires CommitRequires `json:"commit_requires,omitempty"`

	// Tables maps table names to their batch operations.
	Tables map[string]BatchRequest `json:"tables"`

	// SyncLevel Synchronization level for the batch operation.
	SyncLevel SyncLevel `json:"sync_level,omitempty"`
}

// MultiBatchResult represents the result of a cross-table batch operation.
type MultiBatchResult struct {
	// Status is "committed", "committed_visibility_pending",
	// "committed_recovery_pending", "committed_repair_required", or "aborted". "committed_pending" is
	// used as a generic fallback when an older server returns HTTP 202 without
	// a status field.
	Status string `json:"status,omitempty"`

	// Conflict describes why the atomic batch was aborted. It is present only
	// when Status is "aborted".
	Conflict *TransactionConflict `json:"conflict,omitempty"`

	// Tables maps table names to their batch results.
	Tables map[string]BatchResult `json:"tables,omitempty"`
}

// TransactionCommitResult represents the result of an OCC transaction commit.
type TransactionCommitResult struct {
	// Status is "committed", "committed_visibility_pending",
	// "committed_recovery_pending", "committed_repair_required", or "aborted".
	Status string `json:"status"`

	// Conflict details (only present when status is "aborted").
	Conflict *TransactionConflict `json:"conflict,omitempty"`

	// Tables maps table names to their batch results (only present when committed).
	Tables map[string]BatchResult `json:"tables,omitempty"`
}

// TransactionConflictKind is the stable machine-readable transaction conflict classification.
type TransactionConflictKind string

const (
	TransactionConflictVersionConflict        TransactionConflictKind = "version_conflict"
	TransactionConflictIntentConflict         TransactionConflictKind = "intent_conflict"
	TransactionConflictTopologyChanged        TransactionConflictKind = "topology_changed"
	TransactionConflictParticipantUnavailable TransactionConflictKind = "participant_unavailable"
	TransactionConflictDocIdentityUnavailable TransactionConflictKind = "doc_identity_unavailable"
	TransactionConflictSessionLeaseLost       TransactionConflictKind = "session_lease_lost"
	TransactionConflictTransactionConflict    TransactionConflictKind = "transaction_conflict"
	TransactionConflictTornState              TransactionConflictKind = "torn_state"
)

// TransactionConflictPhase identifies the 2PC participant phase that reported a conflict.
type TransactionConflictPhase string

const (
	TransactionConflictPhaseBegin   TransactionConflictPhase = "begin"
	TransactionConflictPhasePrepare TransactionConflictPhase = "prepare"
	TransactionConflictPhaseResolve TransactionConflictPhase = "resolve"
)

// TransactionConflictRetryScope identifies the component that should be refreshed before retrying.
type TransactionConflictRetryScope string

const (
	TransactionConflictRetryScopeTopology    TransactionConflictRetryScope = "topology"
	TransactionConflictRetryScopeParticipant TransactionConflictRetryScope = "participant"
	TransactionConflictRetryScopeDocIdentity TransactionConflictRetryScope = "doc_identity"
	TransactionConflictRetryScopeSession     TransactionConflictRetryScope = "session"
)

// TransactionConflictParticipant identifies where a distributed transaction conflict occurred.
type TransactionConflictParticipant struct {
	GroupID *uint64                  `json:"group_id,omitempty"`
	Phase   TransactionConflictPhase `json:"phase,omitempty"`
}

// TransactionConflict describes the conflict that caused a transaction abort and whether it is safe to retry.
type TransactionConflict struct {
	Table           string                          `json:"table,omitempty"`
	Key             string                          `json:"key,omitempty"`
	Message         string                          `json:"message,omitempty"`
	Kind            TransactionConflictKind         `json:"kind,omitempty"`
	Retryable       bool                            `json:"retryable"`
	RetryAfterMS    *uint32                         `json:"retry_after_ms,omitempty"`
	RetryScope      TransactionConflictRetryScope   `json:"retry_scope,omitempty"`
	ExpectedVersion *uint64                         `json:"expected_version,omitempty"`
	CurrentVersion  *uint64                         `json:"current_version,omitempty"`
	Participant     *TransactionConflictParticipant `json:"participant,omitempty"`
}
