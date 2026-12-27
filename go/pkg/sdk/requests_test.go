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

package sdk

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"
)

func TestRelationalCheckExactIntegerRoundTrip(t *testing.T) {
	body, err := json.Marshal(TableSchema{StorageMode: TableStorageModeRelational, Checks: []RelationalCheckConstraint{
		{Name: "positive", Column: "id", Op: RelationalComparisonOpGt, Value: "9007199254740992"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	var decoded TableSchema
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.Checks) != 1 || decoded.Checks[0].Value != "9007199254740992" || decoded.Checks[0].Op != RelationalComparisonOpGt {
		t.Fatalf("CHECK contract lost: %s", body)
	}
}

func TestRelationalIndexDeclarationsAndExplicitDropRoundTrip(t *testing.T) {
	declarations := []RelationalIndexDefinition{{Name: "tenant_id", Keys: []RelationalIndexKey{
		{Column: "tenant", Collation: "ci"},
		{Column: "id", Direction: RelationalIndexKeyDirectionDesc, Nulls: RelationalIndexKeyNullsLast},
	}}}
	for _, indexes := range [][]RelationalIndexDefinition{declarations, {}} {
		body, err := json.Marshal(TableSchema{StorageMode: TableStorageModeRelational, RelationalIndexes: &indexes})
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(body, []byte(`"relational_indexes":`)) {
			t.Fatalf("explicit declarations omitted: %s", body)
		}
		var decoded TableSchema
		if err := json.Unmarshal(body, &decoded); err != nil {
			t.Fatal(err)
		}
		if decoded.RelationalIndexes == nil || len(*decoded.RelationalIndexes) != len(indexes) {
			t.Fatalf("declarations lost: %s", body)
		}
		if len(indexes) != 0 && (*decoded.RelationalIndexes)[0].Keys[1].Direction != RelationalIndexKeyDirectionDesc {
			t.Fatalf("key ordering lost: %s", body)
		}
	}
}

func TestTableSchemaStorageModeRoundTrip(t *testing.T) {
	for _, mode := range []TableStorageMode{"", TableStorageModeDocument, TableStorageModeRelational} {
		t.Run(string(mode), func(t *testing.T) {
			body, err := json.Marshal(CreateTableRequest{Schema: TableSchema{StorageMode: mode}})
			if err != nil {
				t.Fatal(err)
			}
			var decoded CreateTableRequest
			if err := json.Unmarshal(body, &decoded); err != nil {
				t.Fatal(err)
			}
			if decoded.Schema.StorageMode != mode {
				t.Fatalf("storage mode lost in round trip: %s", body)
			}
			if mode == "" && bytes.Contains(body, []byte(`"storage_mode"`)) {
				t.Fatalf("omitted mode must preserve the document default: %s", body)
			}
			if mode != "" && !mode.Valid() {
				t.Fatalf("generated enum rejects %q", mode)
			}
			var status TableStatus
			if err := json.Unmarshal(body, &status); err != nil {
				t.Fatal(err)
			}
			if status.Schema.StorageMode != mode {
				t.Fatalf("storage mode lost in table status: %s", body)
			}
		})
	}
}

func TestQueryRequestMarshalOmitsZeroJoin(t *testing.T) {
	body, err := json.Marshal(QueryRequest{
		Table: "files",
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if bytes.Contains(body, []byte(`"join"`)) {
		t.Fatalf("Marshal emitted zero join: %s", body)
	}
}

func TestQueryRequestMarshalPreservesNamedFullTextIndex(t *testing.T) {
	body, err := json.Marshal(QueryRequest{
		Table:         "files",
		FullTextIndex: "document_text",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"full_text_index":"document_text"`)) {
		t.Fatalf("named full-text index missing from request: %s", body)
	}
	var roundTrip QueryRequest
	if err := json.Unmarshal(body, &roundTrip); err != nil {
		t.Fatal(err)
	}
	if roundTrip.FullTextIndex != "document_text" {
		t.Fatalf("named full-text index lost during unmarshal: %#v", roundTrip.FullTextIndex)
	}
}

func TestQueryRequestMarshalValidatesCanonicalGraphOperationNames(t *testing.T) {
	for _, name := range []string{" bad", "bad\u200bname", "*", "$reserved"} {
		_, err := json.Marshal(QueryRequest{GraphQueries: map[string]GraphQuery{name: {}}})
		if err == nil {
			t.Fatalf("expected invalid graph operation name %q to fail", name)
		}
	}
}

func TestQueryRequestRejectsExplicitlyEmptyGraphQueries(t *testing.T) {
	if _, err := json.Marshal(QueryRequest{GraphQueries: map[string]GraphQuery{}}); err == nil {
		t.Fatal("expected explicitly empty graph_queries to fail")
	}
	var request QueryRequest
	if err := json.Unmarshal([]byte(`{"graph_queries":{}}`), &request); err == nil {
		t.Fatal("expected explicitly empty graph_queries to fail during unmarshal")
	}
}

func TestQueryRequestMarshalEnforcesCanonicalGraphOperationLimit(t *testing.T) {
	queries := make(map[string]GraphQuery, maxNamedGraphQueries+1)
	for i := 0; i <= maxNamedGraphQueries; i++ {
		queries[fmt.Sprintf("query_%d", i)] = GraphQuery{}
	}
	if _, err := json.Marshal(QueryRequest{GraphQueries: queries}); err == nil {
		t.Fatal("expected too many canonical graph operations to fail")
	}
}

func TestQueryRequestMarshalEnforcesMatchOperationLimit(t *testing.T) {
	graphReturn, err := NewGraphBindingsReturn([]string{"node"}, GraphBindingsOptions{})
	if err != nil {
		t.Fatal(err)
	}
	matchQuery, err := NewGraphMatchQuery(GraphMatchQuery{
		Index: "graph_idx",
		Match: GraphMatch{
			Anchor: "node",
			Nodes:  map[string]GraphMatchNode{"node": {}},
			Edges:  []GraphMatchEdge{},
		},
		Return: graphReturn,
	})
	if err != nil {
		t.Fatal(err)
	}
	queries := make(map[string]GraphQuery, maxGraphMatchQueries+1)
	for i := 0; i <= maxGraphMatchQueries; i++ {
		queries[fmt.Sprintf("match_%d", i)] = matchQuery
	}
	if _, err := json.Marshal(QueryRequest{GraphQueries: queries}); err == nil {
		t.Fatal("expected too many canonical match operations to fail")
	} else if !bytes.Contains([]byte(err.Error()), []byte("at most 8 match operations")) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestQueryRequestMarshalValidatesDirectGraphUnionValues(t *testing.T) {
	start, err := NewGraphKeySelector("doc:a")
	if err != nil {
		t.Fatal(err)
	}
	var direct GraphQuery
	if err := direct.FromGraphTraverseQuery(GraphTraverseQuery{
		Traverse: GraphTraversal{Start: start, MaxDepth: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := json.Marshal(QueryRequest{
		GraphQueries: map[string]GraphQuery{"walk": direct},
	}); err == nil {
		t.Fatal("expected direct graph union value with an empty index to fail locally")
	}
}

func TestQueryRequestMarshalPreservesHierarchy(t *testing.T) {
	body, err := json.Marshal(QueryRequest{
		Hierarchy: &QueryHierarchy{
			Ancestors: &HierarchyAncestors{
				Source: &HierarchyProjection{Fields: []string{"title", "url"}},
			},
		},
		Fields: []string{"text"},
		Limit:  5,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"hierarchy":{"ancestors":{"source":{"fields":["title","url"]}}}`)) {
		t.Fatalf("hierarchy missing from request: %s", body)
	}
}

func TestQueryRequestMarshalPreservesHierarchyGrouping(t *testing.T) {
	body, err := json.Marshal(QueryRequest{
		Hierarchy: &QueryHierarchy{
			GroupBy: &HierarchyGroupBy{
				Level: HierarchyGroupByLevelSource,
				Matches: &HierarchyMatches{
					Fields: []string{"text"},
					Limit:  3,
				},
			},
		},
		Fields: []string{"title", "url"},
		Limit:  5,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"hierarchy":{"group_by":{"level":"source","matches":{"fields":["text"],"limit":3}}}`)) {
		t.Fatalf("hierarchy grouping missing from request: %s", body)
	}
}

func TestQueryRequestMarshalPreservesUnitGrouping(t *testing.T) {
	body, err := json.Marshal(QueryRequest{
		Hierarchy: &QueryHierarchy{
			GroupBy: &HierarchyGroupBy{Level: HierarchyGroupByLevelUnit},
		},
		Fields: []string{"unit_id", "unit_type"},
		Limit:  5,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"hierarchy":{"group_by":{"level":"unit"}}`)) {
		t.Fatalf("unit hierarchy grouping missing from request: %s", body)
	}
}

func TestQueryRequestMarshalPreservesHierarchyChildrenCursor(t *testing.T) {
	body, err := json.Marshal(QueryRequest{
		Hierarchy: &QueryHierarchy{
			Children: &HierarchyChildren{
				Parent: HierarchyChildParent{
					Level: HierarchyChildParentLevelSource,
					Id:    "doc:a",
				},
				Level: HierarchyChildrenLevelUnit,
			},
		},
		Fields:      []string{},
		OrderBy:     []SortField{{Field: "_hierarchy.position"}},
		SearchAfter: []any{"opaque-position", "af1:asset:unit:page-1"},
		Limit:       20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"hierarchy":{"children":{"level":"unit","parent":{"id":"doc:a","level":"source"}}}`)) {
		t.Fatalf("hierarchy children missing from request: %s", body)
	}
	if !bytes.Contains(body, []byte(`"fields":[]`)) ||
		!bytes.Contains(body, []byte(`"order_by":[{"field":"_hierarchy.position"}]`)) ||
		!bytes.Contains(body, []byte(`"search_after":["opaque-position","af1:asset:unit:page-1"]`)) {
		t.Fatalf("hierarchy cursor projection missing from request: %s", body)
	}
}

func TestQueryRequestMarshalPreservesIdentityOnlyHierarchyGrouping(t *testing.T) {
	body, err := json.Marshal(QueryRequest{
		Hierarchy: &QueryHierarchy{
			GroupBy: &HierarchyGroupBy{Level: HierarchyGroupByLevelSource},
		},
		Fields: []string{},
		Limit:  5,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"fields":[]`)) {
		t.Fatalf("identity-only group projection missing from request: %s", body)
	}
}

func TestQueryRequestMarshalPreservesIdentityOnlyHierarchyProjection(t *testing.T) {
	body, err := json.Marshal(QueryRequest{
		Hierarchy: &QueryHierarchy{
			Ancestors: &HierarchyAncestors{
				Source: &HierarchyProjection{Fields: []string{}},
			},
		},
		Fields: []string{"text"},
		Limit:  5,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"hierarchy":{"ancestors":{"source":{"fields":[]}}}`)) {
		t.Fatalf("identity-only hierarchy projection missing from request: %s", body)
	}
}

func TestQueryRequestMarshalPreservesEmptyDirectHierarchy(t *testing.T) {
	body, err := json.Marshal(QueryRequest{
		Hierarchy: &QueryHierarchy{},
		Fields:    []string{"text"},
		Limit:     5,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"hierarchy":{}`)) {
		t.Fatalf("empty direct hierarchy missing from request: %s", body)
	}
}

func TestQueryHitUnmarshalUsesTypedHierarchy(t *testing.T) {
	var hit Hit
	err := json.Unmarshal([]byte(`{
		"_id":"doc:a","_score":0.8,"_distance":0.2,
		"hierarchy":{
			"level":"source","parent_doc_key":"doc:a",
			"matches":[{"_id":"chunk:1","_score":0.7,"_source":{"text":"chunk text"}}],
			"evidence":{"local_id":"e0","decision":"match"}
		}
	}`), &hit)
	if err != nil {
		t.Fatal(err)
	}
	if hit.Hierarchy.Level != QueryHitHierarchyLevelSource {
		t.Fatalf("unexpected hierarchy level: %q", hit.Hierarchy.Level)
	}
	if hit.Distance == nil || *hit.Distance != 0.2 {
		t.Fatalf("unexpected raw vector distance: %v", hit.Distance)
	}
	if len(hit.Hierarchy.Matches) != 1 || hit.Hierarchy.Matches[0].ID != "chunk:1" {
		t.Fatalf("unexpected typed hierarchy matches: %#v", hit.Hierarchy.Matches)
	}
	if hit.Hierarchy.Evidence.LocalId != "e0" {
		t.Fatalf("unexpected typed hierarchy evidence: %#v", hit.Hierarchy.Evidence)
	}
}

func TestQueryHitDistanceDistinguishesPerfectDenseMatchFromAbsent(t *testing.T) {
	var perfectDense Hit
	if err := json.Unmarshal([]byte(`{"_id":"doc:dense","_score":1,"_distance":0}`), &perfectDense); err != nil {
		t.Fatal(err)
	}
	if perfectDense.Distance == nil || *perfectDense.Distance != 0 {
		t.Fatalf("perfect dense-match distance lost: %#v", perfectDense.Distance)
	}

	var nonDense Hit
	if err := json.Unmarshal([]byte(`{"_id":"doc:text","_score":1}`), &nonDense); err != nil {
		t.Fatal(err)
	}
	if nonDense.Distance != nil {
		t.Fatalf("absent distance became present: %#v", nonDense.Distance)
	}

	body, err := json.Marshal(perfectDense)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"_distance":0`)) {
		t.Fatalf("perfect dense-match distance omitted during marshal: %s", body)
	}
}

func TestQueryHitHierarchyPreservesPresentZeroMetadata(t *testing.T) {
	var hit Hit
	if err := json.Unmarshal([]byte(`{
		"_id":"chunk:0","_score":1,
		"hierarchy":{
			"level":"chunk",
			"artifact":{
				"name":"body","kind":"chunk","chunk_id":0,
				"source":{"name":"body","kind":"chunk","chunk_id":0}
			},
			"evidence":{"decision":"reject","confidence":0}
		}
	}`), &hit); err != nil {
		t.Fatal(err)
	}
	if hit.Hierarchy.Artifact.ChunkId == nil || *hit.Hierarchy.Artifact.ChunkId != 0 {
		t.Fatalf("present artifact chunk ID lost: %#v", hit.Hierarchy.Artifact.ChunkId)
	}
	if hit.Hierarchy.Artifact.Source.ChunkId == nil || *hit.Hierarchy.Artifact.Source.ChunkId != 0 {
		t.Fatalf("present source chunk ID lost: %#v", hit.Hierarchy.Artifact.Source.ChunkId)
	}
	if hit.Hierarchy.Evidence.Confidence == nil || *hit.Hierarchy.Evidence.Confidence != 0 {
		t.Fatalf("present zero confidence lost: %#v", hit.Hierarchy.Evidence.Confidence)
	}

	body, err := json.Marshal(hit)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(body, []byte(`"chunk_id":0`)) != 2 {
		t.Fatalf("present zero chunk IDs omitted during marshal: %s", body)
	}
	if !bytes.Contains(body, []byte(`"confidence":0`)) {
		t.Fatalf("present zero confidence omitted during marshal: %s", body)
	}
}

func TestQueryRequestMarshalPreservesJoin(t *testing.T) {
	body, err := json.Marshal(QueryRequest{
		Table: "files",
		Join: JoinClause{
			RightTable: "entities",
			On: JoinCondition{
				LeftField:  "entity_id",
				RightField: "id",
			},
		},
	})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !bytes.Contains(body, []byte(`"join"`)) {
		t.Fatalf("Marshal omitted populated join: %s", body)
	}
	if !bytes.Contains(body, []byte(`"right_table":"entities"`)) {
		t.Fatalf("Marshal encoded unexpected join: %s", body)
	}
}

func TestGraphIndexStatsRuntimeSummaryRoundTrip(t *testing.T) {
	body, err := json.Marshal(GraphIndexStats{
		IndexType:  GraphIndexStatsIndexType("graph"),
		TotalEdges: 4,
		GraphMetricRuntime: GraphMetricRuntimeStats{
			Enabled:             true,
			Role:                GraphMetricRuntimeStatsRole("worker_pool"),
			OwnerIdHash:         17,
			WorkerCount:         3,
			TakeoverCount:       2,
			LostLeases:          1,
			TotalPagesClaimed:   6,
			LastPagesCompleted:  3,
			LastBudgetExhausted: true,
		},
	})
	if err != nil {
		t.Fatalf("Marshal graph stats: %v", err)
	}
	for _, want := range [][]byte{
		[]byte(`"graph_metric_runtime"`),
		[]byte(`"role":"worker_pool"`),
		[]byte(`"owner_id_hash":17`),
		[]byte(`"last_budget_exhausted":true`),
	} {
		if !bytes.Contains(body, want) {
			t.Fatalf("Marshal omitted graph metric runtime field %s: %s", want, body)
		}
	}

	var stats GraphIndexStats
	if err := json.Unmarshal(body, &stats); err != nil {
		t.Fatalf("Unmarshal graph stats: %v", err)
	}
	if stats.GraphMetricRuntime.Role != GraphMetricRuntimeStatsRole("worker_pool") {
		t.Fatalf("unexpected runtime role: %q", stats.GraphMetricRuntime.Role)
	}
	if stats.GraphMetricRuntime.OwnerIdHash != 17 ||
		stats.GraphMetricRuntime.WorkerCount != 3 ||
		stats.GraphMetricRuntime.TotalPagesClaimed != 6 ||
		!stats.GraphMetricRuntime.LastBudgetExhausted {
		t.Fatalf("unexpected runtime summary: %+v", stats.GraphMetricRuntime)
	}
}

func TestQueryRequestMarshalPreservesDirectGraphMetricQuery(t *testing.T) {
	body, err := json.Marshal(QueryRequest{
		Table: "docs",
		GraphMetric: &GraphMetricQuery{
			Name:            "central",
			Index:           "graph_idx",
			Metric:          "pagerank",
			TopK:            25,
			MetricFreshness: GraphMetricQueryMetricFreshness("fresh"),
		},
	})
	if err != nil {
		t.Fatalf("Marshal graph metric query: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("Unmarshal graph metric query: %v", err)
	}
	metric, ok := decoded["graph_metric"].(map[string]any)
	if !ok {
		t.Fatalf("graph_metric missing from request: %s", body)
	}
	if metric["name"] != "central" || metric["index"] != "graph_idx" ||
		metric["metric"] != "pagerank" || metric["top_k"] != float64(25) ||
		metric["metric_freshness"] != "fresh" {
		t.Fatalf("unexpected graph_metric payload: %#v", metric)
	}
}

func TestQueryRequestStageFieldsRoundTrip(t *testing.T) {
	input := []byte(`{"table":"docs",
		"query":{"term":{"field":"status","value":"published"}},
		"retrievers":{"text":{"text":{"query":{"match":{"field":"body","text":"raft"}}}},
			"vec":{"semantic":{"index":"body_embedding","text":"raft","k":50}}},
		"fusion":{"method":"rrf","k":60,"weights":{"text":2}},
		"rerank":[{"model":{"provider":"antfly","field":"body"}}],
		"computed":{"title_lc":{"call":"lower","args":[{"field":"title"}]}},
		"graph":{"near":{"index":"cites","traverse":{"start":{"result_ref":"$retrievers.text"}}}},
		"execution":{"timeout_ms":500}}`)
	var req QueryRequest
	if err := json.Unmarshal(input, &req); err != nil {
		t.Fatal(err)
	}
	if len(req.Retrievers) != 2 || req.Fusion == nil || len(req.Rerank) != 1 || len(req.Computed) != 1 || len(req.Graph) != 1 || req.Execution == nil || len(req.Query) == 0 {
		t.Fatalf("stage fields lost during unmarshal: %+v", req)
	}
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"retrievers":`, `"fusion":`, `"rerank":`, `"computed":`, `"graph":`, `"execution":`, `"query":`, `"k":50`, `"timeout_ms":500`} {
		if !bytes.Contains(body, []byte(want)) {
			t.Fatalf("%s missing from marshalled request: %s", want, body)
		}
	}
	for _, legacy := range []string{`"graph_queries"`, `"merge_config"`, `"full_text_search"`} {
		if bytes.Contains(body, []byte(legacy)) {
			t.Fatalf("unexpected %s in marshalled request: %s", legacy, body)
		}
	}
}

func TestQueryIndexDistanceBoundsRoundTrip(t *testing.T) {
	var zero float32
	q := QueryRequest{
		Indexes:             []string{"frames"},
		SemanticSearch:      "headshot",
		Profile:             true,
		IndexDistanceBounds: map[string]IndexDistanceBounds{"frames": {MaxDistance: &zero}},
	}
	body, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	var decoded QueryRequest
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	if !decoded.Profile {
		t.Fatalf("lost profile flag in %s", body)
	}
	bounds := decoded.IndexDistanceBounds["frames"]
	if bounds.MaxDistance == nil || *bounds.MaxDistance != 0 || bounds.MinDistance != nil {
		t.Fatalf("lost explicit zero distance bound in %s", body)
	}
}

func TestSemanticRetrieverKeepsExplicitZeroOnOneList(t *testing.T) {
	var zero float32
	q := QueryRequest{Retrievers: map[string]QueryRetriever{
		"frames": {Semantic: SemanticRetriever{Index: "frame_vectors", Text: "headshot", MaxDistance: &zero}},
		"body":   {Semantic: SemanticRetriever{Index: "passages", Text: "headshot"}},
	}}
	body, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	var decoded QueryRequest
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	frames := decoded.Retrievers["frames"].Semantic
	if frames.MaxDistance == nil || *frames.MaxDistance != 0 || decoded.Retrievers["body"].Semantic.MaxDistance != nil {
		t.Fatalf("unexpected per-list bounds in %s", body)
	}
}
