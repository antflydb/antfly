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

package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNativeSourceKnowledgePrefixResolution(t *testing.T) {
	endpoint := os.Getenv("ANTFLY_SOURCES_E2E_URL")
	if endpoint == "" {
		t.Skip("set ANTFLY_SOURCES_E2E_URL to a disposable native owner")
	}
	u, err := url.Parse(endpoint)
	require.NoError(t, err)
	require.True(t, u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback())
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	p := &Publisher{Endpoint: endpoint}
	table := fmt.Sprintf("source_prefix_%d", time.Now().UnixNano())
	entities := table + "_entities"
	require.NoError(t, p.EnsureTable(ctx, table))
	require.NoError(t, p.EnsureTable(ctx, entities))
	key := "source/" + testSourceID + "/facts/person/curated_alice"
	_, err = p.call(ctx, "POST", tablePath(entities)+"/batch", map[string]any{
		"inserts":    map[string]any{key: map[string]any{"canonical_name": "Alice", "label": "person", "version": 1, "schema_version": 1}, "source/00000000-0000-4000-8000-000000000000/facts/person/alice": map[string]any{"canonical_name": "Alice", "label": "person"}},
		"sync_level": "full_index",
	})
	require.NoError(t, err)
	plan, knowledge, _, err := BuildKnowledgeProcessing(KnowledgePreset{
		Name: "facts", SourceID: testSourceID, Audience: "research", Field: "facts", EntityTable: entities,
		Resolver: map[string]any{
			"candidate_search": "prefix",
			"candidate_limit":  1,
			"scorer": map[string]any{
				"comparisons": []any{map[string]any{"name": "name", "left": "canonical_text", "right": "canonical_name", "levels": []any{
					map[string]any{"when": "jaro_winkler > 0.9", "weight": 8.0}, map[string]any{"else": true, "weight": -6.0},
				}}},
				"decision": map[string]any{"match": 0.9},
			},
		},
	})
	require.NoError(t, err)
	require.NoError(t, ReconcileSourceSearch(ctx, p, Source{Table: table, Processing: &plan, Knowledge: &knowledge}, "research"))
	resources, err := EntityResources(Binding{Table: table, Knowledge: &knowledge}, "facts")
	require.NoError(t, err)
	raw, err := p.call(ctx, "POST", resources["resolve"], map[string]any{"extraction": map[string]any{
		"entities": []any{map[string]any{"id": "e0", "text": "Alice", "label": "person"}},
	}})
	require.NoError(t, err)
	var result struct {
		Resolution struct {
			Entities []struct {
				Decision string `json:"decision"`
				DocRef   struct {
					Key string `json:"key"`
				} `json:"doc_ref"`
			} `json:"entities"`
		} `json:"resolution"`
	}
	require.NoError(t, json.Unmarshal(raw, &result))
	require.Len(t, result.Resolution.Entities, 1)
	require.Equal(t, "match", result.Resolution.Entities[0].Decision, string(raw))
	require.Equal(t, key, result.Resolution.Entities[0].DocRef.Key)
}

// Runs native asset publication, resolution, graph projection, temporal filters
// and owner retraction. Synthetic facts qualify integration, not extraction quality.
func TestNativeSourceKnowledge(t *testing.T) {
	endpoint := os.Getenv("ANTFLY_SOURCES_E2E_URL")
	if endpoint == "" {
		t.Skip("set ANTFLY_SOURCES_E2E_URL to a disposable native owner")
	}
	u, err := url.Parse(endpoint)
	require.NoError(t, err)
	require.True(t, u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback())
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	p := &Publisher{Endpoint: endpoint}
	table := fmt.Sprintf("source_knowledge_%d", time.Now().UnixNano())
	require.NoError(t, p.EnsureTable(ctx, table))
	entityTable := table + "_entities"
	plan, k := knowledgeFixtureForTable(t, entityTable, "$.relations[*]")
	require.NoError(t, p.EnsureTable(ctx, entityTable))
	// Both claims use logical entity endpoints independent of parent ownership.
	// Native resolution also reads stable mentions from this same structured asset.
	require.NoError(t, ReconcileProcessing(ctx, p, table, &plan))
	resources, err := EntityResources(Binding{Table: table, Knowledge: &k}, "facts")
	require.NoError(t, err)
	for _, id := range []string{"local-a", "local-b"} {
		rendered, err := p.call(ctx, "POST", resources["render"], map[string]any{"text": "Alice", "label": "person", "local_id": id})
		require.NoError(t, err)
		var r map[string]any
		require.NoError(t, json.Unmarshal(rendered, &r))
		require.Equal(t, k.Entities[0].Namespace+"person/alice", r["minted_key"])
	}
	until := time.Now().Add(5 * time.Minute).Unix()
	b := Binding{ID: testSourceID, Table: table, Knowledge: &k, Status: "searchable", ValidUntil: &until}
	fact := func(id, sourceID, revision string) map[string]any {
		return map[string]any{"source_id": sourceID, "doc_type": "source_item", "source": map[string]any{"id": sourceID, "revision": revision, "uri": "local:///" + id}, "permissions": map[string]any{"public": true}, "facts": map[string]any{"entities": []any{map[string]any{"id": "a", "label": "person", "text": "Alice"}}, "relations": []any{map[string]any{"id": id, "source": "alice", "target": "acme", "valid_at": "2020-01-01T00:00:00Z", "invalid_at": "2030-01-01T00:00:00Z", "created_at": "2021-01-01T00:00:00Z", "expired_at": "2031-01-01T00:00:00Z"}}}}
	}
	otherID := "22222222-2222-4222-8222-222222222222"
	_, err = p.call(ctx, "POST", tablePath(table)+"/batch", map[string]any{"inserts": map[string]any{"claim-a": fact("a", testSourceID, "r1"), "claim-b": fact("b", testSourceID, "r1"), "other-source": fact("other", otherID, "r1")}, "sync_level": "write"})
	require.NoError(t, err)
	request := KnowledgeRequest{Graph: "facts", Start: []string{"alice"}, Depth: 1, Limit: 10, ValidAt: "2022-01-01T00:00:00Z", KnownAt: "2022-01-01T00:00:00Z"}
	var raw []byte
	defer func() {
		if t.Failed() {
			t.Logf("final status: %+v; response=%s", ObserveKnowledge(ctx, p, b, "research"), raw)
			unqualified := request
			unqualified.Entity = ""
			diagnostic, diagnosticErr := p.QueryKnowledge(ctx, b, unqualified, "research")
			t.Logf("unqualified diagnostic: error=%v response=%s", diagnosticErr, diagnostic)
		}
	}()
	require.Eventually(t, func() bool {
		var err error
		raw, err = p.QueryKnowledge(ctx, b, request, "research")
		return err == nil && strings.Contains(string(raw), "claim-a") && strings.Contains(string(raw), "claim-b")
	}, 60*time.Second, 100*time.Millisecond)
	require.NotContains(t, string(raw), "other-source")
	request.ValidAt = "2040-01-01T00:00:00Z"
	raw, err = p.QueryKnowledge(ctx, b, request, "research")
	require.NoError(t, err)
	require.NotContains(t, string(raw), "claim-a")
	request.ValidAt = "2022-01-01T00:00:00Z"
	for _, known := range []string{"2020-01-01T00:00:00Z", "2031-01-01T00:00:00Z"} {
		request.KnownAt = known
		raw, err = p.QueryKnowledge(ctx, b, request, "research")
		require.NoError(t, err)
		require.NotContains(t, string(raw), "claim-a")
	}
	request.KnownAt = "2022-01-01T00:00:00Z"
	_, err = p.call(ctx, "POST", tablePath(table)+"/batch", map[string]any{"deletes": []string{"claim-a"}, "sync_level": "write"})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var err error
		raw, err = p.QueryKnowledge(ctx, b, request, "research")
		return err == nil && !strings.Contains(string(raw), "claim-a") && strings.Contains(string(raw), "claim-b")
	}, 30*time.Second, 100*time.Millisecond)
	// Empty extraction retires the remaining owner's relationships without
	// deleting the unrelated source's claim. Rebuilds remain native, source sync
	// is never used as the processing executor.
	empty := fact("b", testSourceID, "r2")
	empty["facts"] = map[string]any{"entities": []any{}, "relations": []any{}}
	_, err = p.call(ctx, "POST", tablePath(table)+"/batch", map[string]any{"inserts": map[string]any{"claim-b": empty}, "sync_level": "write"})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var err error
		raw, err = p.QueryKnowledge(ctx, b, request, "research")
		return err == nil && !strings.Contains(string(raw), "claim-b")
	}, 30*time.Second, 100*time.Millisecond)
	var wire map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &wire))
	require.Contains(t, wire, "source_knowledge")
	b.ID = otherID
	raw, err = p.QueryKnowledge(ctx, b, request, "research")
	require.NoError(t, err)
	require.Contains(t, string(raw), "other-source")
	// Alias/merge/unmerge remain the existing revisioned native authority.
	from := k.Entities[0].Namespace + "person/alice"
	to := k.Entities[0].Namespace + "person/alicia"
	_, err = p.call(ctx, "POST", resources["redirects"], map[string]any{"from": from, "to": to, "actor": "source-knowledge-fixture", "reason": "qualify explicit reversible composition"})
	require.NoError(t, err)
	rendered, err := p.call(ctx, "POST", resources["render"], map[string]any{"text": "Alice", "label": "person"})
	require.NoError(t, err)
	require.Contains(t, string(rendered), to)
	_, err = p.call(ctx, "DELETE", resources["redirects"]+"/"+url.PathEscape(from), map[string]any{"actor": "source-knowledge-fixture", "reason": "restore independent key"})
	require.NoError(t, err)
	rendered, err = p.call(ctx, "POST", resources["render"], map[string]any{"text": "Alice", "label": "person"})
	require.NoError(t, err)
	var restored map[string]any
	require.NoError(t, json.Unmarshal(rendered, &restored))
	require.Equal(t, from, restored["key"])

	// The ordinary resolver-backed shape has no mention-edge projection and no
	// endpoint string templates. Its first full-index write must re-render the
	// graph when resolution lands, without a second parent update or rebuild.
	resolvedPlan, resolvedKnowledge, _, err := BuildKnowledgeProcessing(KnowledgePreset{Name: "resolved", SourceID: testSourceID, Audience: "research", Field: "resolved_facts", EntityTable: entityTable, Source: map[string]any{"path": "$.relations[*]", "edge": map[string]any{"edge_id": "{{ _item.id }}", "metadata": map[string]any{"created_at": "{{ _item.created_at }}", "valid_at": "{{ _item.valid_at }}"}}}})
	require.NoError(t, err)
	require.NoError(t, ReconcileProcessing(ctx, p, table, &resolvedPlan))
	parent := map[string]any{"source_id": testSourceID, "doc_type": "source_item", "source": map[string]any{"id": testSourceID, "revision": "resolved-r1"}, "permissions": map[string]any{"public": true}, "resolved_facts": map[string]any{"entities": []any{map[string]any{"id": "e0", "text": "Alice", "label": "person"}, map[string]any{"id": "e1", "text": "Acme", "label": "organization"}}, "relations": []any{map[string]any{"id": "employment", "type": "WORKS_AT", "source": "e0", "target": "e1", "valid_at": "2020-01-01T00:00:00Z", "created_at": "2021-01-01T00:00:00Z"}}}}
	_, err = p.call(ctx, "POST", tablePath(table)+"/batch", map[string]any{"inserts": map[string]any{"resolved-claim": parent}, "sync_level": "full_index"})
	require.NoError(t, err)
	resolvedBinding := Binding{ID: testSourceID, Table: table, Knowledge: &resolvedKnowledge, Status: "searchable", ValidUntil: &until}
	resolvedRequest := KnowledgeRequest{Graph: "resolved", Entity: "resolved", Start: []string{resolvedKnowledge.Entities[0].Namespace + "person/alice"}, ValidAt: "2022-01-01T00:00:00Z", KnownAt: "2022-01-01T00:00:00Z"}
	b, request = resolvedBinding, resolvedRequest // Failure diagnostics follow the active branch.
	require.Eventually(t, func() bool {
		var err error
		raw, err = p.QueryKnowledge(ctx, resolvedBinding, resolvedRequest, "research")
		return err == nil && strings.Contains(string(raw), "employment") && strings.Contains(string(raw), "resolved-claim") && strings.Contains(string(raw), resolvedKnowledge.Entities[0].Namespace+"organization/acme")
	}, 60*time.Second, 100*time.Millisecond)
	resolvedResources, err := EntityResources(resolvedBinding, "resolved")
	require.NoError(t, err)
	canonical := resolvedRequest.Start[0]
	_, err = p.call(ctx, "POST", resolvedResources["suppressions"], map[string]any{"keys": []string{canonical}, "actor": "source-knowledge-fixture", "reason": "withdraw resolved evidence"})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		raw, err = p.QueryKnowledge(ctx, resolvedBinding, resolvedRequest, "research")
		return err == nil && !strings.Contains(string(raw), "employment")
	}, 30*time.Second, 100*time.Millisecond)
	_, err = p.call(ctx, "DELETE", resolvedResources["suppressions"]+"/"+url.PathEscape(canonical), map[string]any{"actor": "source-knowledge-fixture", "reason": "restore admitted evidence"})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		raw, err = p.QueryKnowledge(ctx, resolvedBinding, resolvedRequest, "research")
		return err == nil && strings.Contains(string(raw), "employment")
	}, 30*time.Second, 100*time.Millisecond)
}

// A recipe migration must coexist with the serving index on a real sharded
// owner. Labeled resolvers exercise native table-wide label-routing admission.
func TestNativeSourceKnowledgeRecipeMigration(t *testing.T) {
	endpoint := os.Getenv("ANTFLY_SOURCES_E2E_URL")
	if endpoint == "" {
		t.Skip("set ANTFLY_SOURCES_E2E_URL to a disposable native owner")
	}
	u, err := url.Parse(endpoint)
	require.NoError(t, err)
	require.True(t, u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback())
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	p := &Publisher{Endpoint: endpoint}
	table := fmt.Sprintf("knowledge_migration_%d", time.Now().UnixNano())
	entities := table + "_entities"
	for _, name := range []string{table, entities} {
		_, err = p.call(ctx, "POST", tablePath(name), map[string]any{"num_shards": nativeSourceShards(2)})
		require.NoError(t, err)
	}
	preset := KnowledgePreset{Name: "facts", SourceID: testSourceID, Audience: "research", Field: "facts", EntityTable: entities, Resolver: map[string]any{"labels": []string{"person", "organization"}}}
	plans := []ProcessingDeclaration{}
	bindings := []Binding{}
	until := time.Now().Add(5 * time.Minute).Unix()
	parent := func(source string) map[string]any {
		facts := func(org string) map[string]any {
			return map[string]any{"entities": []any{map[string]any{"id": "p", "label": "person", "text": "Alice"}, map[string]any{"id": "o", "label": "organization", "text": org}}, "relations": []any{map[string]any{"id": "employment", "source": "p", "target": "o", "type": "WORKS_AT"}}}
		}
		return map[string]any{"source_id": source, "source": map[string]any{"id": source, "revision": "r1"}, "facts": facts("Acme"), "facts_v2": facts("Contoso")}
	}
	query := KnowledgeRequest{Graph: "facts", Entity: "facts", Start: []string{"source/" + testSourceID + "/facts/person/alice"}, Depth: 2, Limit: 10}
	for version := 0; version < 3; version++ {
		if version == 1 {
			preset.Field = "facts_v2"
		}
		if version == 2 {
			preset.Resolver["config_generation"] = 2
		}
		plan, k, _, err := BuildKnowledgeProcessing(preset)
		require.NoError(t, err)
		require.NoError(t, ReconcileSourceSearch(ctx, p, Source{ID: testSourceID, Table: table, Knowledge: &k, Processing: &plan}, "research"))
		plans = append(plans, plan)
		bindings = append(bindings, Binding{ID: testSourceID, Table: table, Knowledge: &k, Status: "searchable", ValidUntil: &until})
		if version == 0 {
			_, err = p.call(ctx, "POST", tablePath(table)+"/batch", map[string]any{"inserts": map[string]any{"a-owner": parent(testSourceID), "z-owner": parent(testSourceID), "other-owner": parent("22222222-2222-4222-8222-222222222222")}, "sync_level": "full_index"})
			require.NoError(t, err)
		}
		for i, binding := range bindings {
			want := "organization/acme"
			if i > 0 {
				want = "organization/contoso"
			}
			require.EventuallyWithT(t, func(attempt *assert.CollectT) {
				raw, err := QueryKnowledge(ctx, p, binding, query, "research")
				require.NoError(attempt, err)
				result := string(raw)
				require.Contains(attempt, result, want)
				require.Contains(attempt, result, "a-owner")
				require.Contains(attempt, result, "z-owner")
				require.NotContains(attempt, result, "other-owner")
			}, 45*time.Second, 100*time.Millisecond, "version %d serving generation %d", version, i)
		}
	}
	// Scorer-only migrations consume the same extraction artifact but an
	// independent local resolver stream; no model/provider work is repeated.
	inputs := func(plan ProcessingDeclaration) []any { return plan.Indexes[0].Config["enrichments"].([]any) }
	require.Equal(t, inputs(plans[1])[0], inputs(plans[2])[0])
	require.NotEqual(t, inputs(plans[1])[1], inputs(plans[2])[1])
	last, err := EntityResources(bindings[2], "facts")
	require.NoError(t, err)
	from := query.Start[0]
	to := strings.TrimSuffix(from, "alice") + "alicia"
	shared, err := EntityCurationResources(bindings[0], "facts", from)
	require.NoError(t, err)
	_, err = p.call(ctx, "POST", shared["merge"], map[string]any{"into": to, "actor": "migration-fixture", "reason": "stable namespace across recipes"})
	require.NoError(t, err)
	rendered, err := p.call(ctx, "POST", last["render"], map[string]any{"text": "Alice", "label": "person"})
	require.NoError(t, err)
	require.Contains(t, string(rendered), to)
	if path := os.Getenv("ANTFLY_SOURCES_KNOWLEDGE_RESTART_STATE"); path != "" {
		query.Start = []string{to}
		for _, b := range bindings {
			require.EventuallyWithT(t, func(attempt *assert.CollectT) {
				raw, err := QueryKnowledge(ctx, p, b, query, "research")
				require.NoError(attempt, err)
				require.Contains(attempt, string(raw), "a-owner")
				require.Contains(attempt, string(raw), "z-owner")
			}, 30*time.Second, 100*time.Millisecond)
		}
		require.NoError(t, writeJSON(path, knowledgeMigrationRestartState{Bindings: bindings, Request: query}, 2<<20))
	}
}

type knowledgeMigrationRestartState struct {
	Bindings []Binding        `json:"bindings"`
	Request  KnowledgeRequest `json:"request"`
}

func TestNativeSourceKnowledgeAfterRestart(t *testing.T) {
	endpoint, path := os.Getenv("ANTFLY_SOURCES_E2E_URL"), os.Getenv("ANTFLY_SOURCES_KNOWLEDGE_RESTART_STATE")
	if endpoint == "" || path == "" {
		t.Skip("requires the disposable-owner restart harness")
	}
	var state knowledgeMigrationRestartState
	require.NoError(t, loadJSON(path, &state, 2<<20))
	require.Len(t, state.Bindings, 3)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	p := &Publisher{Endpoint: endpoint}
	verify := func(absent string) {
		for _, b := range state.Bindings {
			require.EventuallyWithT(t, func(attempt *assert.CollectT) {
				raw, err := QueryKnowledge(ctx, p, b, state.Request, "research")
				require.NoError(attempt, err)
				require.Contains(attempt, string(raw), "z-owner")
				if absent == "" {
					require.Contains(attempt, string(raw), "a-owner")
				} else {
					require.NotContains(attempt, string(raw), absent)
				}
			}, 30*time.Second, 100*time.Millisecond, "restored graph %s", b.Knowledge.Graphs[0].Index)
		}
	}
	verify("")
	_, err := p.call(ctx, "POST", tablePath(state.Bindings[0].Table)+"/batch", map[string]any{"deletes": []string{"a-owner"}, "sync_level": "full_index"})
	require.NoError(t, err)
	verify("a-owner")
}

// Two independently pinned native domains use the same mention and graph
// endpoints on one server. Each must resolve, expand and retract locally.
func TestNativeSourceKnowledgePrivateDomains(t *testing.T) {
	endpoint := os.Getenv("ANTFLY_SOURCES_E2E_URL")
	if endpoint == "" {
		t.Skip("requires a disposable native owner")
	}
	u, err := url.Parse(endpoint)
	require.NoError(t, err)
	require.True(t, u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback())
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	p := &Publisher{Endpoint: endpoint}
	domains := KnowledgeDomains{{TenantID: "one", AudienceID: "red", SourceID: testSourceID}, {TenantID: "one", AudienceID: "blue", SourceID: "22222222-2222-4222-8222-222222222222"}}
	var bindings []Binding
	until := time.Now().Add(3 * time.Minute).Unix()
	for _, d := range domains {
		input, entities, err := d.Tables()
		require.NoError(t, err)
		plan, k, _, err := d.BuildKnowledgeProcessing(KnowledgePreset{Name: "facts", Field: "facts",
			Source: map[string]any{"path": "$.relations[*]", "format": "extraction_relation", "nodes": map[string]any{"source": "{{ _item.source }}", "target": "{{ _item.target }}"}, "edge": map[string]any{"edge_id": "{{ _item.id }}", "type": "RELATES_TO"}}})
		require.NoError(t, err)
		require.NoError(t, p.EnsureTable(ctx, input))
		require.NoError(t, p.EnsureTable(ctx, entities))
		require.NoError(t, ReconcileSourceSearch(ctx, p, Source{ID: d.SourceID, Table: input, Knowledge: &k, Processing: &plan}, k.Audience))
		b := Binding{ID: d.SourceID, Table: input, Knowledge: &k, Status: "searchable", ValidUntil: &until}
		bindings = append(bindings, b)
		resources, err := EntityResources(b, "facts")
		require.NoError(t, err)
		raw, err := p.call(ctx, "POST", resources["render"], map[string]any{"text": "Alice", "label": "person", "local_id": "a"})
		require.NoError(t, err)
		require.Contains(t, string(raw), k.Entities[0].Namespace+"person/alice")
		fact := map[string]any{"source_id": d.SourceID, "doc_type": "source_item", "source": map[string]any{"id": d.SourceID, "revision": "r1", "uri": "local:///claim"}, "permissions": map[string]any{"public": false}, "facts": map[string]any{"entities": []any{map[string]any{"id": "a", "text": "Alice", "label": "person"}}, "relations": []any{map[string]any{"id": "edge", "source": "alice", "target": "acme"}}}}
		_, err = p.call(ctx, "POST", tablePath(input)+"/batch", map[string]any{"inserts": map[string]any{"claim-" + d.AudienceID: fact}, "sync_level": "write"})
		require.NoError(t, err)
	}
	req := KnowledgeRequest{Graph: "facts", Start: []string{"alice"}, Depth: 1, Limit: 10}
	check := func(index int, present bool) {
		b := bindings[index]
		var last error
		var raw []byte
		ok := assert.Eventually(t, func() bool {
			raw, last = p.QueryKnowledge(ctx, b, req, b.Knowledge.Audience)
			return last == nil && strings.Contains(string(raw), "claim-"+domains[index].AudienceID) == present
		}, 30*time.Second, 200*time.Millisecond)
		if !ok {
			t.Fatalf("domain=%d err=%v result=%s", index, last, raw)
		}
		require.NotContains(t, string(raw), "claim-"+domains[1-index].AudienceID)
	}
	require.NotEqual(t, bindings[0].Knowledge.Entities[0].Namespace, bindings[1].Knowledge.Entities[0].Namespace)
	check(0, true)
	check(1, true)
	_, err = p.QueryKnowledge(ctx, bindings[0], req, bindings[1].Knowledge.Audience)
	require.Error(t, err)
	_, err = p.call(ctx, "POST", tablePath(bindings[0].Table)+"/batch", map[string]any{"deletes": []string{"claim-red"}, "sync_level": "write"})
	require.NoError(t, err)
	check(0, false)
	check(1, true)
}

// Index creation acknowledges the catalog change. Before testing access or
// recovery, require the graph and resolver to serve the declared namespace.
func waitForKnowledgeIndex(t *testing.T, ctx context.Context, p *Publisher, src Source) {
	t.Helper()
	b := Binding{ID: src.ID, Table: src.Table, Knowledge: src.Knowledge}
	require.EventuallyWithT(t, func(attempt *assert.CollectT) {
		status := ObserveKnowledge(ctx, p, b, src.Knowledge.Audience)
		require.Len(attempt, status.Graphs, len(src.Knowledge.Graphs))
		require.Len(attempt, status.Entities, len(src.Knowledge.Entities))
		for _, graph := range status.Graphs {
			require.EqualValues(attempt, "ready", graph.State, "%+v", graph)
		}
		for _, entity := range status.Entities {
			require.EqualValues(attempt, "ready", entity.State, "%+v", entity)
		}
	}, 30*time.Second, 200*time.Millisecond)
}

func TestNativeSourceKnowledgeSharedDomains(t *testing.T) {
	testSharedKnowledgeOwner(t, false)
}

func TestNativeSourceKnowledgeSharedAfterRestart(t *testing.T) {
	if os.Getenv("ANTFLY_SOURCES_KNOWLEDGE_RESTART_STATE") == "" {
		t.Skip("requires disposable owner restart")
	}
	testSharedKnowledgeOwner(t, true)
}

func testSharedKnowledgeOwner(t *testing.T, restarted bool) {
	endpoint := os.Getenv("ANTFLY_SOURCES_E2E_URL")
	if endpoint == "" {
		t.Skip("requires disposable native owner")
	}
	u, err := url.Parse(endpoint)
	require.NoError(t, err)
	require.True(t, u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback())
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	p := &Publisher{Endpoint: endpoint}
	profile, domains := sharedKnowledgeFixture(t, endpoint)
	require.NoError(t, domains.validate(profile, ""))
	s := profile.Sources[0]
	entityTable := s.Knowledge.Entities[0].Table
	key := func(i int) string {
		source := profile.Sources[i]
		id, err := IdentityKey(source.ID, source.Identity.Namespace, "report", "doc")
		require.NoError(t, err)
		return id
	}
	if !restarted {
		require.NoError(t, p.EnsureProfileTable(ctx, s.Table, profile.Sources))
		require.NoError(t, p.EnsureTable(ctx, entityTable))
		rows := map[string]any{}
		for i, src := range profile.Sources {
			require.NoError(t, ReconcileSourceSearch(ctx, p, src, src.Knowledge.Audience))
			// The same names and local IDs occur in every domain. An external
			// string in the second relationship must never become an endpoint.
			// Forge source.id on one input to verify that edge ownership comes
			// from the record key, even when the graph template reads this field.
			claimed := src.ID
			if i == 0 {
				claimed = profile.Sources[3].ID
			}
			rows[key(i)] = map[string]any{
				"source_id": src.ID, "doc_type": "source_item", "source": map[string]any{"id": claimed, "revision": "r1", "uri": "local:///report"}, "permissions": map[string]any{"public": false},
				"facts": map[string]any{"entities": []any{
					map[string]any{"id": "a", "text": "Alice", "label": "person"},
					map[string]any{"id": "b", "text": "Acme", "label": "org"}},
					"relations": []any{
						map[string]any{"id": fmt.Sprintf("proof-%d", i), "source": "a", "target": "b", "type": "WORKS_FOR"},
						map[string]any{"id": "same-member", "source": "a", "target": "b", "type": "WORKS_FOR"},
						map[string]any{"id": "external-claim", "source": "a", "target": profile.Sources[(i+1)%3].Knowledge.Entities[0].Namespace + "org/acme", "type": "WORKS_FOR"},
					}},
			}
		}
		for _, src := range profile.Sources {
			waitForKnowledgeIndex(t, ctx, p, src)
		}
		_, err = p.call(ctx, "POST", tablePath(s.Table)+"/batch", map[string]any{"inserts": rows, "sync_level": "write"})
		require.NoError(t, err)
	}
	until := time.Now().Add(3 * time.Minute).Unix()
	alice := make([]string, len(profile.Sources))
	for i := range alice {
		alice[i] = "person/alice"
	}
	check := func(i int, present bool) {
		src := profile.Sources[i]
		b := Binding{ID: src.ID, Table: s.Table, Knowledge: src.Knowledge, Status: "searchable", ValidUntil: &until}
		ns := src.Knowledge.Entities[0].Namespace
		q := KnowledgeRequest{Graph: "facts", Entity: "facts", Start: []string{ns + alice[i]}, Depth: 2, Limit: 10}
		var raw []byte
		var last error
		if !assert.Eventually(t, func() bool {
			raw, last = p.QueryKnowledge(ctx, b, q, src.Knowledge.Audience)
			return last == nil && strings.Contains(string(raw), fmt.Sprintf("proof-%d", i)) == present &&
				strings.Contains(string(raw), "same-member") == present
		}, 30*time.Second, 200*time.Millisecond) {
			t.Fatalf("shared graph %d present=%v error=%v result=%.1300s status=%+v", i, present, last, raw, ObserveKnowledge(ctx, p, b, src.Knowledge.Audience))
		}
		require.NotContains(t, string(raw), "external-claim")
		for j := range profile.Sources {
			if i != j {
				require.NotContains(t, string(raw), fmt.Sprintf("proof-%d", j))
			}
		}
		if present {
			require.Contains(t, string(raw), ns+"org/acme")
			require.EventuallyWithT(t, func(attempt *assert.CollectT) {
				doc, err := p.call(ctx, "GET", tablePath(entityTable)+"/documents/"+url.PathEscape(ns+alice[i]), nil)
				require.NoError(attempt, err)
				require.Contains(attempt, string(doc), "Alice")
			}, 20*time.Second, 200*time.Millisecond)
		}
	}
	for i := range profile.Sources {
		check(i, true)
	}
	if restarted {
		_, err = p.call(ctx, "POST", tablePath(s.Table)+"/batch", map[string]any{"deletes": []string{key(0)}, "sync_level": "full_index"})
		require.NoError(t, err)
		for i := range profile.Sources {
			check(i, i != 0)
		}
		// Exercise the entity authority itself, bypassing the Go query builder.
		// Include a same-domain control so a missing route cannot pass this test.
		blue := profile.Sources[1].Knowledge.Entities[0].Namespace
		red := s.Knowledge.Entities[0].Namespace
		entity := tablePath(entityTable) + "/entities/" + url.PathEscape(blue+"person/alice")
		proposals := tablePath(entityTable) + "/curation/proposals"
		_, err = p.call(ctx, "POST", proposals, map[string]any{"action": "merge", "key": blue + "person/alice", "into": red + "person/alice"})
		var denial *PublishHTTPError
		require.ErrorAs(t, err, &denial)
		require.Equal(t, 400, denial.Status)
		// A proposal can create the authority before the first namespace
		// header. The first valid merge must still install that header.
		_, err = p.call(ctx, "POST", proposals, map[string]any{"action": "suppress", "key": blue + "person/unused"})
		require.NoError(t, err)
		_, err = p.call(ctx, "POST", entity+":merge", map[string]any{"into": red + "person/alice"})
		require.ErrorAs(t, err, &denial)
		require.Equal(t, 400, denial.Status)
		_, err = p.call(ctx, "POST", entity+":merge", map[string]any{"into": blue + "person/curated", "wait": map[string]any{"timeout_ms": 5000}})
		require.NoError(t, err)
		redirect, err := p.call(ctx, "GET", entity+"/redirects", nil)
		require.NoError(t, err)
		require.Contains(t, string(redirect), blue+"person/curated")
		require.NotContains(t, string(redirect), red)
		alice[1] = "person/curated"
		check(1, true)
		check(2, true)
		check(3, true)
	}
}
