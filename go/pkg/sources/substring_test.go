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
	delete(schema["document_schemas"].(map[string]any)["doc"].(map[string]any)["schema"].(map[string]any), "type")
	schema["version"] = 7
	props["text"] = map[string]any{"type": "string", "description": "public OCR", "x-antfly-field": map[string]any{"type": "text", "analyzer": "simple", "fields": map[string]any{"raw": map[string]any{"type": "keyword", "sortable": true}}}}
	original, err := json.Marshal(schema)
	require.NoError(t, err)
	plan, err := PlanSubstringSchema(schema, []string{"text", "caption.body"})
	require.NoError(t, err)
	require.Equal(t, []string{"caption.body", "text"}, plan.ChangedFields)
	out, err := json.Marshal(plan.Schema)
	require.NoError(t, err)
	require.NotContains(t, plan.Schema, "version")
	require.Equal(t, `"schema-7"`, plan.IfMatch)
	plannedProps := plan.Schema["document_schemas"].(map[string]any)["doc"].(map[string]any)["schema"].(map[string]any)["properties"].(map[string]any)
	require.Equal(t, props["text"].(map[string]any)["x-antfly-field"], plannedProps["text"].(map[string]any)["x-antfly-field"])
	require.Contains(t, string(out), "public OCR")
	caption := plannedProps["caption"].(map[string]any)
	require.Equal(t, []any{"body"}, caption["x-antfly-include-in-all"])
	body := caption["properties"].(map[string]any)["body"].(map[string]any)
	require.Equal(t, []any{"text", "keyword", "substring"}, body["x-antfly-types"])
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
	require.NoError(t, err)
	props["nullable"] = map[string]any{"type": []string{"null", "string"}, "x-antfly-types": []string{"html"}}
	updated, err := PlanSubstringSchema(schema, []string{"nullable"})
	require.NoError(t, err)
	require.Equal(t, []string{"nullable"}, updated.ChangedFields)
	props["ambiguous"] = map[string]any{"type": "string", "x-antfly-analyzer": "substring", "x-antfly-types": []string{"text", "substring"}}
	_, err = PlanSubstringSchema(schema, []string{"ambiguous"})
	require.ErrorContains(t, err, "substring root analyzer")
	props["closed"] = map[string]any{"type": "object", "unevaluatedProperties": false}
	_, err = PlanSubstringSchema(schema, []string{"closed.new"})
	require.ErrorContains(t, err, "unevaluatedProperties")
	props["text"].(map[string]any)["x-antfly-index"] = false
	_, err = PlanSubstringSchema(schema, []string{"text"})
	require.Error(t, err)
}

func TestSubstringSchemaExpansionBudgetSpansDocumentTypes(t *testing.T) {
	extension := schemaExtension{remaining: len(`"text":{"type":"string"}`)}
	for i := 0; i < 2; i++ {
		root := map[string]any{"type": "object"}
		_, err := extension.addSubstringMapping(root, []string{"text"})
		if i == 0 {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, "readback budget")
		}
	}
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
		json.NewEncoder(w).Encode(map[string]any{"schema": config["schema"], "indexes": map[string]any{"chunks": map[string]any{"type": "full_text"}, "pages": map[string]any{"type": "full_text"}, "dense": map[string]any{"type": "embeddings"}}})
	})
	mux.HandleFunc("POST /tables/docs", func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, json.NewDecoder(r.Body).Decode(&config))
		created = true
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	p := Publisher{Endpoint: server.URL}
	ctx := context.Background()
	plan := ProcessingDeclaration{SubstringFields: []string{"text"}}
	owners := []Source{
		{Table: "docs"}, {Table: "unrelated", Processing: &ProcessingDeclaration{SubstringFields: []string{"source_id"}}},
		{Table: "docs", Processing: &plan}, {Table: "docs", Processing: &ProcessingDeclaration{SubstringFields: []string{"body", "text"}}},
	}
	require.NoError(t, p.EnsureProfileTable(ctx, "docs", owners))
	check, err := p.PreviewSubstringSchema(ctx, "docs", []string{"body", "text"})
	require.NoError(t, err)
	require.Empty(t, check.ChangedFields)
	require.NoError(t, ReconcileProcessing(ctx, &p, "docs", &plan))
	config = SourceTableConfig()
	preview, err := p.PreviewSubstringSchema(ctx, "docs", plan.SubstringFields)
	require.NoError(t, err)
	require.Equal(t, []string{"chunks", "pages"}, preview.FullTextRebuildCandidates)
	require.Equal(t, `"schema-0"`, preview.IfMatch)
	require.NotContains(t, preview.Schema, "version")
	require.ErrorContains(t, ReconcileProcessing(ctx, &p, "docs", &plan), "needs a substring schema migration")
}
