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
	var requests []url.Values
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.URL.Query())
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
	if _, err := client.LookupKeyWithOptions(ctx, "docs", "denied", opts); err == nil {
		t.Fatal("expected access denial")
	}
	projected := url.Values{"fields": {projection}, "decrypt": {"true"}}
	want := []url.Values{{}, projected, {"decrypt": {"true"}}, projected}
	if !reflect.DeepEqual(requests, want) {
		t.Fatalf("requests = %v, want %v", requests, want)
	}
}
