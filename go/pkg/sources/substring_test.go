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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sources/management"
	"github.com/stretchr/testify/require"
)

func TestSubstringPresetLeavesRecipesAndStreamsStable(t *testing.T) {
	preset := management.ProcessingPreset{Name: "pdf", Kind: "extract"}
	initial, err := PreviewProcessing(preset)
	require.NoError(t, err)
	preset.SubstringIndex = true
	result, err := PreviewProcessing(preset)
	require.NoError(t, err)
	require.Equal(t, []string{"text"}, result.Processing.SubstringFields)
	result.Processing.SubstringFields = nil
	require.Equal(t, initial, result)
}

func TestSubstringSchemaPreviewPreservesDeclarations(t *testing.T) {
	schema := SourceTableConfig()["schema"].(map[string]any)
	props := schema["document_schemas"].(map[string]any)["doc"].(map[string]any)["schema"].(map[string]any)["properties"].(map[string]any)
	props["text"] = map[string]any{"type": "string", "description": "public OCR", "x-antfly-field": map[string]any{"type": "text", "analyzer": "simple"}}
	original, err := json.Marshal(schema)
	require.NoError(t, err)
	plan, err := PlanSubstringSchema(schema, []string{"text", "caption.body"})
	require.NoError(t, err)
	require.Equal(t, []string{"caption.body", "text"}, plan.ChangedFields)
	out, err := json.Marshal(plan.Schema)
	require.NoError(t, err)
	require.Contains(t, string(out), `"x-antfly-analyzer":"simple"`)
	require.Contains(t, string(out), "public OCR")
	unchanged, err := json.Marshal(schema)
	require.NoError(t, err)
	require.Equal(t, original, unchanged)
	reused, err := PlanSubstringSchema(plan.Schema, plan.ChangedFields)
	require.NoError(t, err)
	require.Nil(t, reused.Schema)
	_, err = PlanSubstringSchema(schema, []string{"permissions.public"})
	require.Error(t, err)
	_, err = PlanSubstringSchema(schema, []string{"source_id"})
	require.Error(t, err)
	props["only_substrings"] = map[string]any{"type": "string", "x-antfly-types": []string{"substring"}}
	_, err = PlanSubstringSchema(schema, []string{"only_substrings"})
	require.ErrorContains(t, err, "lexical mapping required")
	props["text"].(map[string]any)["x-antfly-index"] = false
	_, err = PlanSubstringSchema(schema, []string{"text"})
	require.Error(t, err)
}

func TestSubstringReconcilePreviewsExistingTableBeforeWrites(t *testing.T) {
	var created bool
	var config map[string]any
	mux := http.NewServeMux()
	mux.HandleFunc("GET /tables/docs", func(w http.ResponseWriter, r *http.Request) {
		if !created {
			w.WriteHeader(404)
			return
		}
		json.NewEncoder(w).Encode(config)
	})
	mux.HandleFunc("POST /tables/docs", func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, json.NewDecoder(r.Body).Decode(&config))
		created = true
	})
	mux.HandleFunc("GET /tables/docs/indexes", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`[{"config":{"name":"chunks","type":"full_text"}},{"config":{"name":"dense","type":"embeddings"}},{"config":{"name":"pages","type":"full_text"}}]`))
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	p := Publisher{Endpoint: server.URL}
	ctx := context.Background()
	plan := ProcessingDeclaration{SubstringFields: []string{"text"}}
	require.NoError(t, p.EnsureProcessingTable(ctx, "docs", &plan))
	require.NoError(t, ReconcileProcessing(ctx, &p, "docs", &plan))
	config = SourceTableConfig()
	preview, err := p.PreviewSubstringSchema(ctx, "docs", plan.SubstringFields)
	require.NoError(t, err)
	require.Equal(t, []string{"chunks", "pages"}, preview.FullTextRebuildCandidates)
	require.ErrorContains(t, ReconcileProcessing(ctx, &p, "docs", &plan), "needs a substring schema migration")
}
