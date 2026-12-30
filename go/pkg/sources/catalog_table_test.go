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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestRunnerRetiresCatalogWithoutPurgingContent(t *testing.T) {
	runner, _, backend := runnerFixture(t)
	if err := runner.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	runner.Profile.Sources = nil
	if err := runner.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if len(backend.catalogRecords) != 0 || len(backend.records) != 1 {
		t.Fatal("profile removal must retire only its catalog binding")
	}
}
func TestCatalogRejectsIdentityFilterMismatchAndUncommittedBatch(t *testing.T) {
	id := testSourceID
	record := NewCatalogRecord(Binding{ID: id, Table: "docs", DocumentField: "grep", Filter: SourceFilter("other"), Status: "syncing"}, ProviderS3, "", Permissions{Public: true})
	if record.Validate() == nil {
		t.Fatal("catalog identity must bind the selection filter")
	}
	for _, body := range []string{`{"status":"committed_pending"}`, `{"failed":[{"id":"source","error":"rejected"}]}`} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, body) }))
		publisher := Publisher{Endpoint: server.URL}
		if err := publisher.Batch(t.Context(), "docs", map[string]any{"source": record}, nil); err == nil {
			t.Fatal("uncommitted publication was accepted")
		}
		server.Close()
	}
}
func TestNativeCatalogPaginationIsCompleteAndSnapshotBound(t *testing.T) {
	binary := os.Getenv("GREPAF_TEST_BINARY")
	if binary == "" {
		t.Skip("set GREPAF_TEST_BINARY")
	}
	runner, _, backend := runnerFixture(t)
	if err := runner.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	backend.mu.Lock()
	original, _ := json.Marshal(backend.catalogRecords[testSourceID])
	for i := 0; i < 70; i++ {
		var record CatalogRecord
		_ = json.Unmarshal(original, &record)
		id := fmt.Sprintf("22222222-2222-4222-8222-%012d", i)
		record.Source.ID = id
		record.Source.Alias = fmt.Sprint("other-", i)
		record.Source.Filter = SourceFilter(id)
		raw, _ := json.Marshal(record)
		var value map[string]any
		_ = json.Unmarshal(raw, &value)
		backend.catalogRecords[id] = value
	}
	backend.mu.Unlock()
	for _, scenario := range []string{"complete", "changed", "failed"} {
		t.Run(scenario, func(t *testing.T) {
			var contentQueries, catalogQueries atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				isCatalog := strings.Contains(r.URL.Path, "/tables/"+DefaultCatalogTable+"/")
				if !isCatalog {
					contentQueries.Add(1)
					backend.ServeHTTP(w, r)
					return
				}
				catalogQueries.Add(1)
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				raw, _ := json.Marshal(body)
				r.Body = io.NopCloser(bytes.NewReader(raw))
				if body["remote_snapshot"] != nil && scenario == "failed" {
					http.Error(w, "failed", 503)
					return
				}
				recorder := httptest.NewRecorder()
				backend.ServeHTTP(recorder, r)
				if body["remote_snapshot"] != nil && scenario == "changed" {
					var envelope map[string]any
					_ = json.Unmarshal(recorder.Body.Bytes(), &envelope)
					envelope["responses"].([]any)[0].(map[string]any)["remote_snapshot"] = "changed"
					_ = json.NewEncoder(w).Encode(envelope)
					return
				}
				w.WriteHeader(recorder.Code)
				_, _ = w.Write(recorder.Body.Bytes())
			}))
			defer server.Close()
			command := exec.CommandContext(t.Context(), binary, "--url", server.URL+"/api/v1", "--source-principal", "user:self", "--source", "manuals", "retry budget")
			for _, entry := range os.Environ() {
				if !strings.HasPrefix(entry, "GREPAF_") && !strings.HasPrefix(entry, "RIPGREP_CONFIG_PATH=") {
					command.Env = append(command.Env, entry)
				}
			}
			command.Env = append(command.Env, "GREPAF_CONFIG_PATH=", "RIPGREP_CONFIG_PATH=", "GREPAF_TABLE_TOKEN=database-test-token", "PATH="+t.TempDir())
			output, err := command.CombinedOutput()
			if scenario == "complete" {
				if err != nil || !strings.Contains(string(output), "retry budget") {
					t.Fatalf("complete traversal: %v: %s", err, output)
				}
				if catalogQueries.Load() != 3 {
					t.Fatalf("expected 2 discovery pages plus a publication check, got %d", catalogQueries.Load())
				}
			} else {
				if err == nil || contentQueries.Load() != 0 {
					t.Fatalf("partial/changed discovery was used: %v %s", err, output)
				}
			}
		})
	}
}

func TestPublisherCreatesCatalogThroughExistingTableRoute(t *testing.T) {
	created := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/db/v1/tables/antfly_sources" {
			t.Errorf("unexpected table API route %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		if r.Method == http.MethodGet {
			if !created {
				http.NotFound(w, r)
				return
			}
			fmt.Fprint(w, `{}`)
			return
		}
		if r.Method != http.MethodPost {
			http.Error(w, "unsupported", 405)
			return
		}
		created = true
		fmt.Fprint(w, `{}`)
	}))
	defer server.Close()
	publisher := Publisher{Endpoint: server.URL + "/db/v1"}
	if err := publisher.EnsureTable(t.Context(), DefaultCatalogTable); err != nil {
		t.Fatal(err)
	}
	if !created {
		t.Fatal("catalog table was not created")
	}
}

type catalogPageFailure struct {
	CatalogTableClient
	page []byte
}

func (c catalogPageFailure) Query(context.Context, string, []byte) ([]byte, error) {
	return c.page, nil
}

func TestCatalogFailureDoesNotConfuseAuthorizationOrMalformedPageWithOutage(t *testing.T) {
	for _, tc := range []struct {
		body      string
		temporary bool
	}{
		{`{"responses":[{"status":503,"error":"unavailable"}]}`, true},
		{`{"responses":[{"status":504}]}`, true},
		{`{"responses":[{"status":403}]}`, false},
		{`{"responses":[{"status":503},{"status":200}]}`, false},
		{`{"responses":[{"status":200}]}`, false},
		{`{"responses":`, false},
	} {
		store := CatalogStore{Client: catalogPageFailure{page: []byte(tc.body)}}
		records, err := store.Read(t.Context(), []string{"docs"})
		if records != nil || err == nil || (err == ErrCatalogUnavailable) != tc.temporary {
			t.Fatalf("catalog error classification for %q returned %v, %v", tc.body, records, err)
		}
	}
}

type catalogBudgetClient struct {
	CatalogTableClient
	budgets []int64
}

func (c *catalogBudgetClient) Query(_ context.Context, _ string, body []byte) ([]byte, error) {
	var request struct {
		TimeoutMS int64 `json:"timeout_ms"`
	}
	if err := json.Unmarshal(body, &request); err != nil {
		return nil, err
	}
	c.budgets = append(c.budgets, request.TimeoutMS)
	time.Sleep(200 * time.Millisecond)
	return []byte(`{"responses":[{"status":200,"remote_snapshot":"cut","hits":{"hits":[]}}]}`), nil
}

func TestCatalogReadsShareServerExecutionBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		client := &catalogBudgetClient{}
		store := CatalogStore{Client: client}
		ids := make([]string, 101)
		for i := range ids {
			ids[i] = fmt.Sprint(i)
		}
		if _, err := store.Read(ctx, ids); err != nil {
			t.Fatal(err)
		}
		if len(client.budgets) != 2 || client.budgets[0] != 1000 || client.budgets[1] != 800 {
			t.Fatalf("unexpected page budgets %v", client.budgets)
		}
		time.Sleep(time.Second)
		if _, err := store.Read(ctx, ids); err != context.DeadlineExceeded || len(client.budgets) != 2 {
			t.Fatalf("expired read dispatched: %v %v", err, client.budgets)
		}
	})
}

func TestCatalogPublisherChargesRetryBackoffToPageDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var budgets []int64
		publisher := &Publisher{Endpoint: "https://instance.example", Client: &http.Client{Transport: collaborationTransport(func(r *http.Request) (*http.Response, error) {
			var body struct {
				TimeoutMS int64 `json:"timeout_ms"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				return nil, err
			}
			budgets = append(budgets, body.TimeoutMS)
			if len(budgets) == 1 {
				time.Sleep(200 * time.Millisecond)
				return nil, io.ErrUnexpectedEOF
			}
			return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"responses":[{"status":200,"live_read":true,"hits":{"hits":[]}}]}`)), Request: r}, nil
		})}}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := (CatalogStore{Client: publisher}).Read(ctx, []string{"one"}); err != nil {
			t.Fatal(err)
		}
		if len(budgets) != 2 || budgets[0] != 1000 || budgets[1] != 700 {
			t.Fatalf("retry budgets %v", budgets)
		}
	})
}

func TestCatalogSyncTimeTracksFreshPublication(t *testing.T) {
	b := Binding{Status: "searchable"}
	fresh := NewCatalogRecord(b, ProviderGoogleWorkspace, "r1", Permissions{})
	if fresh.Source.LastSync == 0 {
		t.Fatal("missing sync timestamp")
	}
	b.PublishedRevision = "r1"
	for _, ts := range []int64{0, 1234} {
		b.LastSync = ts
		if NewCatalogRecord(b, ProviderGoogleWorkspace, "r1", Permissions{}).Source.LastSync != ts {
			t.Fatal("metadata update reset sync timestamp")
		}
	}
}
