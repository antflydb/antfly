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
	"net/http"
	"net/http/httptest"
	"testing"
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
