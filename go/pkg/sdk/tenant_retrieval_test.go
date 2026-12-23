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
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestTenantEvidenceKeysAndScopedSearch(t *testing.T) {
	a, _ := NewTenantPartition("a")
	b, _ := NewTenantPartition("b")
	item := TenantEvidence{ID: "doc", EntityID: "john", Label: "John Smith", Embedding: []float32{1, 0}}
	key, row, err := a.EvidenceDocument("red", item)
	if err != nil || row["tenant_id"] != "a" || row["neighbors"] != "[]" || row["embedding"] != "[1,0]" {
		t.Fatalf("evidence: %v %v", row, err)
	}
	k2, _, _ := a.EvidenceDocument("blue", item)
	k3, _, _ := b.EvidenceDocument("red", item)
	if key == k2 || key == k3 || k2 == k3 {
		t.Fatal("colliding cross-domain evidence")
	}
	grant, err := TenantGrantKey("a", "basic:john")
	if err != nil || grant != "v1/YQ/YmFzaWM6am9obg" {
		t.Fatalf("grant %q %v", grant, err)
	}
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		requests++
		var in SQLRequest
		if err := json.NewDecoder(req.Body).Decode(&in); err != nil || in.Statement != "SEARCH TENANT $1 ON $2" || len(in.Parameters) != 2 || string(in.Parameters[1]) != "\"docs\"" {
			t.Errorf("invalid request %#v", in)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"columns": []any{map[string]any{"name": "retrieval", "type": "string"}}, "rows": [][]string{{"{\"eligible\":1,\"candidates\":1,\"exact\":true,\"hits\":[{\"entity_id\":\"john\",\"evidence\":[\"doc\"]}]}"}}})
	}))
	defer server.Close()
	client, err := NewAntflyClient(server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	result, err := client.SearchTenant(context.Background(), "docs", TenantSearch{Vector: item.Embedding, Exact: true})
	if err != nil || len(result.Hits) != 1 || result.Hits[0].EntityID != "john" {
		t.Fatalf("scoped search %v %v", result, err)
	}
	for _, q := range []TenantSearch{{Vector: []float32{0}}, {Vector: item.Embedding, Anchor: "x"}, {Vector: item.Embedding, K: 101}} {
		if _, err := client.SearchTenant(context.Background(), "docs", q); err == nil {
			t.Fatal("bad query admitted")
		}
	}
	if requests != 1 {
		t.Fatalf("requests %d", requests)
	}
}

func TestTenantDocumentCommands(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request SQLRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		requests++
		w.Header().Set("Content-Type", "application/json")
		switch request.Statement {
		case `CREATE POLICY "tenant_boundary" ON "docs" AS RESTRICTIVE FOR ALL TO PUBLIC USING ("org_id" = auth_attribute('tenant_id')) WITH CHECK ("org_id" = auth_attribute('tenant_id'))`, `ALTER TABLE "docs" ENABLE ROW LEVEL SECURITY`:
			_ = json.NewEncoder(w).Encode(map[string]any{"columns": []any{}, "rows": []any{}, "command_tag": "DDL"})
		case "SEARCH TENANT DOCUMENTS $1 ON $2":
			_ = json.NewEncoder(w).Encode(map[string]any{"columns": []any{map[string]any{"name": "retrieval", "type": "string"}}, "rows": [][]string{{`{"eligible":1,"candidates":1,"exact":true,"hits":[{"entity_id":"t/YQ/Yg"}]}`}}})
		case "POLL TENANT CHANGES $1 ON $2":
			if len(request.Parameters) != 2 || string(request.Parameters[1]) != `"docs"` {
				t.Error("missing table")
				w.WriteHeader(400)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"columns": []any{map[string]any{"name": "changes", "type": "string"}}, "rows": [][]string{{`{"cursor":9,"events":[{"sequence":9,"keys":["t/YQ/Yg"],"invalidate":true}]}`}}})
		default:
			t.Error(request.Statement)
			w.WriteHeader(400)
		}
	}))
	defer server.Close()
	client, err := NewAntflyClient(server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err = client.EnableTenantIsolation(t.Context(), "docs", "org_id"); err != nil {
		t.Fatal(err)
	}
	if err = client.EnableTenantIsolation(t.Context(), "docs", `org_id" OR true`); err == nil {
		t.Fatal("injected column accepted")
	}
	if _, err = client.SearchTenantDocuments(t.Context(), "docs", TenantSearch{Vector: []float32{1, 0}}); err != nil {
		t.Fatal(err)
	}
	cursor := uint64(8)
	page, err := client.PollTenantChanges(t.Context(), "docs", &cursor, 2)
	if err != nil || page.Cursor != 9 || !page.Events[0].Invalidate {
		t.Fatal(page, err)
	}
	cursor = 6
	if _, err = client.PollTenantChanges(t.Context(), "docs", &cursor, 2); err == nil {
		t.Fatal("missing sequence accepted")
	}
	if requests != 5 {
		t.Fatal(requests)
	}
}

func TestTenantJobRedeliveryAndAck(t *testing.T) {
	stamp := strings.Repeat("a", 64)
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req SQLRequest
		var poll changePoll
		if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Parameters) != 2 || json.Unmarshal(req.Parameters[0], &poll) != nil || poll.Job == nil || *poll.Job != 7 || !poll.Images {
			t.Error("invalid poll")
			w.WriteHeader(400)
			return
		}
		calls++
		payload := `{"scope":"` + stamp + `","cursor":9,"events":[{"sequence":9,"keys":["k"],"documents":{"k":{"x":1}},"invalidate":false}]}`
		if calls == 3 {
			if poll.Ack == nil || *poll.Ack != (changeAck{From: 8, Through: 9, Scope: stamp}) {
				t.Error("ack mismatch")
			}
			payload = `{"scope":"` + stamp + `","cursor":9,"events":[]}`
		} else if poll.Ack != nil {
			t.Error("ack before success")
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"columns": []any{map[string]any{"name": "changes", "type": "string"}}, "rows": [][]string{{payload}}})
	}))
	defer srv.Close()
	c, err := NewAntflyClient(srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	stopped := errors.New("handler stopped")
	err = c.RunTenantJob(t.Context(), "docs", 7, 2, time.Second, func(context.Context, TenantChangePage) error { return stopped })
	if !errors.Is(err, stopped) {
		t.Fatal(err)
	}
	ok, err := c.ProcessTenantJob(t.Context(), "docs", 7, 2, func(_ context.Context, p TenantChangePage) error {
		if string(p.Events[0].Documents["k"]) != `{"x":1}` {
			t.Fatal(p)
		}
		return nil
	})
	if !ok || err != nil || calls != 3 {
		t.Fatal(ok, err, calls)
	}
}

func TestTenantIndexAndImageResponses(t *testing.T) {
	count := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req SQLRequest
		if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Parameters) != 2 {
			t.Error("invalid request")
			w.WriteHeader(400)
			return
		}
		count++
		w.Header().Set("Content-Type", "application/json")
		switch req.Statement {
		case "INDEX TENANT DOCUMENTS $1 ON $2":
			if string(req.Parameters[0]) != `{"keys":["t/YQ/Yg"]}` {
				t.Error(string(req.Parameters[0]))
			}
			if count == 1 {
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(`{"command_tag":"INDEX","rows_affected":1,"mutation_outcome":"committed_pending"}`))
			} else {
				_, _ = w.Write([]byte(`{"command_tag":"INDEX","rows_affected":0,"mutation_outcome":"committed"}`))
			}
		case "POLL TENANT CHANGES $1 ON $2":
			_ = json.NewEncoder(w).Encode(map[string]any{"columns": []any{map[string]any{"name": "changes", "type": "string"}}, "rows": [][]string{{`{"cursor":1,"events":[{"sequence":1,"keys":["k"],"documents":{},"invalidate":false}]}`}}})
		default:
			t.Error(req.Statement)
		}
	}))
	defer srv.Close()
	c, err := NewAntflyClient(srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	keys := []string{"t/YQ/Yg"}
	if _, err := c.IndexTenantDocuments(t.Context(), "docs", append(keys, keys...)); err == nil {
		t.Fatal("duplicate key accepted")
	}
	if outcome, err := c.IndexTenantDocuments(t.Context(), "docs", keys); err != nil || outcome != "committed_pending" {
		t.Fatal(outcome, err)
	}
	if _, err := c.IndexTenantDocuments(t.Context(), "docs", keys); err == nil {
		t.Fatal("short page accepted")
	}
	if _, err := c.PollTenantImages(t.Context(), "docs", 0, 1); err == nil {
		t.Fatal("missing image accepted")
	}
	if count != 3 {
		t.Fatal(count)
	}
}

func TestQueryTenantDocumentsIndexStats(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var q TenantDocumentQuery
		if r.Method != http.MethodPost || r.URL.Path != "/db/v1/tables/docs/query" || json.NewDecoder(r.Body).Decode(&q) != nil || !q.Indexed || !q.IndexStats || !q.AuditRecall || len(q.Vector) != 2 {
			t.Errorf("unexpected query %s %s %+v", r.Method, r.URL.Path, q)
		}
		if calls == 1 {
			_, _ = w.Write([]byte(`{"responses":[{"status":200,"table":"docs","hits":{"total":{"value":1,"relation":"exact"},"hits":[{"_id":"t/YQ/MQ","_score":1}]}}],"index_stats":{"generation":3,"sequence":4,"complete":true,"plan":"hbc","secondary":true,"candidates":2,"visible":1,"recall_at_k":0.75}}`))
		} else {
			_, _ = w.Write([]byte(`{"responses":[{"status":200,"table":"docs"}],"index_stats":{"plan":"angular","complete":false,"recall_at_k":1}}`))
		}
	}))
	defer server.Close()
	c, err := NewAntflyClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	q := TenantDocumentQuery{Vector: []float32{1, 0}, Indexed: true, IndexStats: true, AuditRecall: true}
	result, err := c.QueryTenantDocuments(t.Context(), "docs", q)
	if err != nil || len(result.Hits.Hits) != 1 || result.IndexStats.Plan != "hbc" || !result.IndexStats.Secondary || *result.IndexStats.RecallAtK != 0.75 {
		t.Fatalf("query failed %+v %v", result, err)
	}
	if _, err = c.QueryTenantDocuments(t.Context(), "docs", q); err == nil {
		t.Fatal("accepted unproven ANN")
	}
	q.IndexStats = false
	if _, err = c.QueryTenantDocuments(t.Context(), "docs", q); err == nil || calls != 2 {
		t.Fatal("invalid recall audit reached server")
	}
}

func TestTenantDocumentBoundsProjectionBeforeMarshaling(t *testing.T) {
	var client AntflyClient
	// Even the raw field names overflow. Stop before encoding, including
	// before trying to validate the trailing field.
	field := strings.Repeat("a", 32769)
	q := TenantDocumentQuery{Fields: []string{field, field, "\xff"}}
	if _, err := client.QueryTenantDocuments(t.Context(), "docs", q); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("unbounded projection, got %v", err)
	}
}

func TestTenantDocumentNativeText(t *testing.T) {
	var client AntflyClient
	for _, q := range []TenantDocumentQuery{{FullText: "red", Text: "blue"}, {FullText: "red", Vector: []float32{1}}, {FullText: "red", Indexed: true}} {
		if _, err := client.QueryTenantDocuments(context.Background(), "docs", q); err == nil {
			t.Fatal("accepted ambiguous native query")
		}
	}
}
