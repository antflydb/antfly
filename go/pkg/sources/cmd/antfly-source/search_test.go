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

package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/antflydb/antfly/go/pkg/sources"
	"github.com/antflydb/antfly/go/pkg/sources/management"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeSearchJSON(t *testing.T, name string, value any) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	raw, err := json.Marshal(value)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0600))
	return path
}

func TestSearchCommandPublishedExternalVectors(t *testing.T) {
	const id = "11111111-1111-4111-8111-111111111111"
	t.Setenv("TEST_SOURCE_TOKEN", "native-token")
	space := sources.VectorSpace{
		Id: "images-v1", Dimension: 3, Metric: "cosine", Model: "image-model", Revision: "r1",
		QueryPreprocessing: "query-v1", DocumentPreprocessing: "doc-v1", QueryModality: "text", DocumentModality: "image",
	}
	index, err := sources.ExternalVectorIndex("images", space)
	require.NoError(t, err)

	for _, tc := range []struct {
		name                            string
		legacy, managed, snapshot       bool
		expired, noProof, changedAccess bool
		override, scan                  bool
		omit                            string
		vectorBytes                     int
		calls                           int32
		wantError                       string
	}{
		{name: "published", calls: 1},
		{name: "compatibility by default", legacy: true, calls: 3},
		{name: "ignored consistency", noProof: true, calls: 1, wantError: "published read evidence"},
		{name: "access changed", changedAccess: true, calls: 1, wantError: "authorization"},
		{name: "managed stream", managed: true, wantError: "external vector stream"},
		{name: "snapshot request", snapshot: true, wantError: "require_snapshot"},
		{name: "expired catalog", expired: true, wantError: "not searchable"},
		{name: "file cannot enable scans or change the query", override: true, calls: 1},
		{name: "file cannot change scan budgets", override: true, scan: true, calls: 1},
		{name: "file cannot enable published reads", override: true, legacy: true, calls: 3},
		{name: "missing vector", omit: "vector", wantError: "requires vector and vector_space"},
		{name: "missing vector space", omit: "vector_space", wantError: "requires vector and vector_space"},
		{name: "vector at size limit", vectorBytes: 1 << 20, calls: 1},
		{name: "vector exceeds size limit", vectorBytes: 1<<20 + 1, wantError: "vector file exceeds 1 MiB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			var sent atomic.Value
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				assert.Equal(t, "Bearer native-token", r.Header.Get("Authorization"))
				assert.Equal(t, id, r.Header.Get("X-Antfly-Source-ID"))
				assert.Equal(t, "grant", r.Header.Get("X-Antfly-Source-Access"))
				w.Header().Set("X-Antfly-Subject", "user:alice")
				w.Header().Set("X-Antfly-Source-Access", "grant")
				w.Header().Set("X-Antfly-Source-Publication", "generation")
				if tc.changedAccess {
					w.Header().Set("X-Antfly-Source-Access", "different")
				}
				if r.Method == http.MethodGet {
					assert.True(t, tc.legacy)
					assert.Equal(t, "/tables/docs/indexes/images", r.URL.Path)
					_ = json.NewEncoder(w).Encode(map[string]any{"config": index.Config, "status": map[string]any{"readiness": map[string]bool{"queryable": true, "complete": true}}})
					return
				}
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, "/tables/docs/query", r.URL.Path)
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				sent.Store(string(body))
				assert.Contains(t, string(body), id)
				assert.Contains(t, string(body), "/metadata/embedding_spaces/images")
				assert.Contains(t, string(body), sources.VectorSpaceIdentity(space))
				result := map[string]any{"status": 200, "hits": map[string]any{"hits": []any{}}}
				if tc.legacy {
					assert.NotContains(t, string(body), `"consistency"`)
				} else {
					assert.Contains(t, string(body), `"consistency":{"mode":"published"}`)
					if !tc.noProof {
						result["consistency"] = map[string]any{"mode": "published", "index": index.Name, "config": index.Config, "read_revision": 7}
						result["freshness"] = map[string]any{"target_revision": 8, "caught_up": false}
					}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"responses": []any{result}})
			}))
			defer server.Close()

			semantic := &management.SemanticRetrieval{Index: index.Name, VectorSpace: space, QueryInputs: []management.SemanticRetrievalQueryInputs{"vector"}, Default: true, External: !tc.managed}
			stream := sources.SearchStream{Name: "photo", ResourceField: "content.resource", Retrieval: &sources.RetrievalBindings{Semantic: semantic}}
			until := time.Now().Add(time.Minute).Unix()
			if tc.expired {
				until = 1
			}
			binding := sources.Binding{ID: id, Table: "docs", AccessID: "grant", Status: "searchable", ValidUntil: &until, Filter: sources.SourceFilter(id), SearchVersion: 2, Streams: []sources.SearchStream{stream}}
			catalog := writeSearchJSON(t, "catalog.json", sources.Catalog{Version: 2, Endpoint: server.URL, Sources: []sources.Binding{binding}})
			input := map[string]any{"vector": []float32{1, 0, 0}, "vector_space": space, "require_snapshot": tc.snapshot}
			if tc.omit != "" {
				delete(input, tc.omit)
			}
			if tc.override {
				input["stream"], input["mode"], input["text"] = "other", "full_text", "file query"
				input["require_published"], input["limit"], input["matches"] = tc.legacy, 100, 100
				input["verification"] = sources.SearchVerification{AllowScan: true, MaxDocuments: 200000, MaxBytes: 128 << 20}
			}
			vector := writeSearchJSON(t, "vector.json", input)
			if tc.vectorBytes > 0 {
				// A valid JSON prefix followed by whitespace catches silent truncation.
				raw, err := os.ReadFile(vector)
				require.NoError(t, err)
				raw = append(raw, bytes.Repeat([]byte(" "), tc.vectorBytes-len(raw))...)
				require.NoError(t, os.WriteFile(vector, raw, 0600))
			}
			args := []string{"--catalog", catalog, "--source", id, "--token-env", "TEST_SOURCE_TOKEN", "--vector", vector}
			if tc.scan {
				args = append(args, "--allow-scan", "--max-verify-documents", "17", "--max-verify-bytes", "2048")
			}
			if !tc.legacy {
				args = append(args, "--require-published")
			}
			if tc.noProof || tc.managed {
				args = append(args, "--stream", stream.Name)
			}
			var explained bytes.Buffer
			if tc.calls > 0 {
				require.NoError(t, searchCommandTo(append(args, "--explain"), &explained))
				require.Zero(t, calls.Load())
				if tc.override {
					var body map[string]json.RawMessage
					require.NoError(t, json.Unmarshal(explained.Bytes(), &body))
					require.Equal(t, "10", string(body["limit"]))
					if tc.scan {
						require.JSONEq(t, `{"value_verification":{"allow_scan":true,"max_documents":17,"max_bytes":2048}}`, string(body["execution"]))
					} else {
						require.NotContains(t, body, "execution")
					}
				}
			}
			var out bytes.Buffer
			err := searchCommandTo(args, &out)
			require.Equal(t, tc.calls, calls.Load())
			if tc.calls > 0 {
				require.Equal(t, string(bytes.TrimSpace(explained.Bytes())), sent.Load())
			}
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Empty(t, out.String())
				return
			}
			require.NoError(t, err)
			if tc.legacy {
				require.Contains(t, out.String(), `"consistency":"unretained"`)
			} else {
				require.Contains(t, out.String(), `"consistency":"published"`)
				require.Contains(t, out.String(), `"caught_up":false`)
			}
		})
	}
}

func TestSearchCommandPublishedFullText(t *testing.T) {
	const id = "11111111-1111-4111-8111-111111111111"
	t.Setenv("TEST_SOURCE_TOKEN", "native-token")
	stream := sources.SearchStream{
		Name: "body", Field: "content.text",
		Retrieval: &sources.RetrievalBindings{FullText: &management.FullTextRetrieval{Index: "body_text", Default: true}},
	}
	until := time.Now().Add(time.Minute).Unix()
	binding := sources.Binding{
		ID: id, Table: "docs", Status: "searchable", ValidUntil: &until,
		Filter: sources.SourceFilter(id), SearchVersion: 2, Streams: []sources.SearchStream{stream},
	}
	for _, tc := range []struct {
		name  string
		proof bool
	}{
		{name: "published", proof: true},
		{name: "server ignored consistency"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			var sent atomic.Value
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, "/tables/docs/query", r.URL.Path)
				assert.Equal(t, "Bearer native-token", r.Header.Get("Authorization"))
				assert.Equal(t, id, r.Header.Get("X-Antfly-Source-ID"))
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				sent.Store(string(body))
				result := map[string]any{"status": 200, "hits": map[string]any{"hits": []any{map[string]any{"_id": "doc-1"}}}}
				if tc.proof {
					result["consistency"] = map[string]any{
						"mode": "published", "index": "body_text", "read_revision": 7,
						"config": map[string]any{"type": "full_text", "field": "content.text"},
					}
					result["freshness"] = map[string]any{"target_revision": 7, "caught_up": true}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"responses": []any{result}})
			}))
			defer server.Close()
			catalog := writeSearchJSON(t, "catalog.json", sources.Catalog{Version: 2, Endpoint: server.URL, Sources: []sources.Binding{binding}})
			args := []string{"--catalog", catalog, "--source", id, "--token-env", "TEST_SOURCE_TOKEN", "--mode", "full_text", "--query", "launch", "--require-published"}
			var explained, out bytes.Buffer
			require.NoError(t, searchCommandTo(append(args, "--explain"), &explained))
			require.Zero(t, calls.Load())
			var body map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(explained.Bytes(), &body))
			require.JSONEq(t, `{"mode":"published"}`, string(body["consistency"]))
			require.JSONEq(t, `{"query":"launch"}`, string(body["full_text_search"]))
			require.Equal(t, `"body_text"`, string(body["full_text_index"]))
			require.Contains(t, string(body["filter_query"]), id)
			err := searchCommandTo(args, &out)
			require.EqualValues(t, 1, calls.Load())
			require.Equal(t, string(bytes.TrimSpace(explained.Bytes())), sent.Load())
			if !tc.proof {
				require.ErrorContains(t, err, "published read evidence")
				require.Empty(t, out.String())
				return
			}
			require.NoError(t, err)
			require.Contains(t, out.String(), `"consistency":"published"`)
			require.Contains(t, out.String(), `"_id":"doc-1"`)
		})
	}
}
