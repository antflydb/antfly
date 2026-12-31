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
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

func TestManagedDocumentLookupProjection(t *testing.T) {
	const projection = "patient.*,-patient.notes"
	filter := `{"term":{"ward":"A+B & C/50% #1"}}`
	var requests []url.Values
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.URL.Query())
		paths = append(paths, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/db/v1/tables/docs/documents/denied" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":"denied"}`))
			return
		}
		w.Header().Set("X-Antfly-Version", "9007199254740993")
		_, _ = w.Write([]byte(`{"title":"A"}`))
	}))
	defer server.Close()
	client, err := NewAntflyClientWithOptions(server.URL, oapi.WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := client.LookupKey(ctx, "docs", "a"); err != nil {
		t.Fatal(err)
	}
	opts := LookupKeyParams{Fields: projection, Decrypt: true}
	doc, version, err := client.LookupKeyWithVersionAndOptions(ctx, "docs", "a", opts)
	if err != nil || version != 9007199254740993 || doc["title"] != "A" {
		t.Fatalf("lookup = %v, %d, %v", doc, version, err)
	}
	if _, err := client.LookupKeyWithOptions(ctx, "docs", "a", LookupKeyParams{Decrypt: true}); err != nil {
		t.Fatal(err)
	}
	opts.FilterQuery = &filter
	if _, err := client.LookupKeyWithOptions(ctx, "docs", "a", opts); err != nil {
		t.Fatal(err)
	}
	if _, err := client.LookupKeyWithOptions(ctx, "docs", "denied", opts); err == nil {
		t.Fatal("expected access denial")
	}
	scoped := LookupNamespaceTableDocumentParams{Fields: projection, Decrypt: true, FilterQuery: &filter}
	doc, version, err = client.LookupNamespaceTableDocumentWithVersion(ctx, "clinic", "care", "docs", "a", scoped)
	if err != nil || version != 9007199254740993 || doc["title"] != "A" {
		t.Fatalf("scoped lookup = %v, %d, %v", doc, version, err)
	}
	if _, err := client.LookupNamespaceTableDocument(ctx, "clinic", "care", "docs", "a", LookupNamespaceTableDocumentParams{}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.LookupNamespaceTableDocument(ctx, "clinic", "", "docs", "a", scoped); err == nil {
		t.Fatal("expected incomplete scope to fail before dispatch")
	}
	if _, err := client.LookupKeyWithOptions(ctx, "docs", "a", LookupKeyParams{FilterQuery: &filter}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.LookupKeyWithOptions(ctx, "docs", "a", LookupKeyParams{FilterQuery: new(string)}); err == nil {
		t.Fatal("expected an explicitly empty filter to fail before dispatch")
	}
	projected := url.Values{"fields": {projection}, "decrypt": {"true"}}
	filtered := url.Values{"fields": {projection}, "decrypt": {"true"}, "filter_query": {filter}}
	publicFilter := url.Values{"decrypt": {"false"}, "filter_query": {filter}}
	want := []url.Values{{}, projected, {"decrypt": {"true"}}, filtered, filtered, filtered, {}, publicFilter}
	if !reflect.DeepEqual(requests, want) {
		t.Fatalf("requests = %v, want %v", requests, want)
	}
	const path = "/db/v1/databases/clinic/namespaces/care/tables/docs/documents/a"
	if paths[5] != path || paths[6] != path {
		t.Fatalf("unexpected scoped request paths: %v", paths)
	}
}

func TestLookupRejectsChangedFilter(t *testing.T) {
	filter := `{"term":{"visits":7}}`
	edit := lookupQueryEditor("", &filter)
	for _, raw := range []string{"", "?filter_query=", "?filter_query=other", "?filter_query=x&filter_query=y"} {
		if err := edit(t.Context(), httptest.NewRequest("GET", "/"+raw, nil)); err == nil {
			t.Fatalf("accepted changed filter %q", raw)
		}
	}
	if err := lookupQueryEditor("", nil)(t.Context(), httptest.NewRequest("GET", "/?filter_query=unexpected", nil)); err == nil {
		t.Fatal("accepted an unexpected filter")
	}
}

func TestLookupOmittedFilterOnGeneratedRequests(t *testing.T) {
	// Direct oapi clients have no SDK request editor. An explicit empty
	// filter is invalid, even when a caller only requests a projection.
	const base = "https://example.invalid"
	const fields = "title"
	plain, err := oapi.NewLookupKeyRequest(base, "docs", "a", oapi.DefaultLookupKeyParams(fields))
	if err != nil {
		t.Fatal(err)
	}
	scoped, err := oapi.NewLookupNamespaceTableDocumentRequest(base, "clinic", "care", "docs", "a", &oapi.LookupNamespaceTableDocumentParams{
		Fields:       fields,
		Consistency:  oapi.LookupNamespaceTableDocumentParamsConsistencyReadIndex,
		ArtifactView: oapi.ArtifactViewDescriptive,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, request := range []*http.Request{plain, scoped} {
		params := request.URL.Query()
		if params.Has("filter_query") || params.Get("fields") != fields || params.Get("consistency") != "read_index" {
			t.Errorf("unexpected lookup query for %s: %v", request.URL.Path, params)
		}
	}
}
