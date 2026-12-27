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
			write := func(name string, value any) string {
				t.Helper()
				path := filepath.Join(t.TempDir(), name)
				raw, err := json.Marshal(value)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(path, raw, 0600))
				return path
			}
			catalog := write("catalog.json", sources.Catalog{Version: 2, Endpoint: server.URL, Sources: []sources.Binding{binding}})
			vector := write("vector.json", sources.SearchRequest{Vector: []float32{1, 0, 0}, VectorSpace: &space, RequireSnapshot: tc.snapshot})
			args := []string{"--catalog", catalog, "--source", id, "--token-env", "TEST_SOURCE_TOKEN", "--vector", vector}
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
