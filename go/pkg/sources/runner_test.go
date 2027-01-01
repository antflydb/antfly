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
	"github.com/gofrs/flock"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"time"
)

const testSourceID = "11111111-1111-4111-8111-111111111111"

type fixtureConnector struct {
	inventory    Inventory
	data         map[string][]byte
	enumerations int
	absenceErr   error
}

func (c *fixtureConnector) Enumerate(context.Context, Request) (Inventory, error) {
	c.enumerations++
	return c.inventory, nil
}
func (c *fixtureConnector) Read(_ context.Context, _ Request, o Item) ([]byte, error) {
	return c.data[o.ID], nil
}
func (c *fixtureConnector) CheckAccess(context.Context, Request, Item) error            { return nil }
func (c *fixtureConnector) ValidateInventory(context.Context, Request, Inventory) error { return nil }
func (c *fixtureConnector) ValidateAbsentSources(context.Context, Request, []string) error {
	return c.absenceErr
}

func (c *fixtureConnector) CheckMedia(ctx context.Context, r Request, item Item) error {
	return c.CheckAccess(ctx, r, item)
}
func (c *fixtureConnector) OpenMedia(ctx context.Context, r Request, item Item, span MediaRange) (io.ReadCloser, error) {
	if err := span.validate(item.Size); err != nil {
		return nil, err
	}
	data := c.data[item.ID]
	if int64(len(data)) < span.Offset+span.Length {
		return nil, io.ErrUnexpectedEOF
	}
	return io.NopCloser(bytes.NewReader(data[span.Offset : span.Offset+span.Length])), nil
}

type publicationFixture struct {
	dropContentAck, dropCleanupAck bool
	mu                             sync.Mutex
	catalogRecords                 map[string]map[string]any
	records                        map[string]map[string]any
	failAfterWrite                 bool
	upserted, skipped              int
	deletes                        int
	contentMerges, cleanupMerges   int
	selectedHeaders                []string
}

func (f *publicationFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	records := f.records
	if strings.Contains(r.URL.Path, "/tables/"+DefaultCatalogTable+"/") {
		if f.catalogRecords == nil {
			f.catalogRecords = map[string]map[string]any{}
		}
		records = f.catalogRecords
	}
	w.Header().Set("Content-Type", "application/json")
	if r.Header.Get("Authorization") != "Bearer database-test-token" {
		http.Error(w, "denied", 403)
		return
	}
	if r.Method == "GET" {
		fmt.Fprint(w, `{"name":"sources"}`)
		return
	}
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid", 400)
		return
	}
	if strings.HasSuffix(r.URL.Path, "/batch") {
		if body["sync_level"] != "full_index" {
			http.Error(w, "missing index visibility barrier", 400)
			return
		}
		if inserts, ok := body["inserts"].(map[string]any); ok {
			for id, raw := range inserts {
				records[id] = raw.(map[string]any)
			}
		}
		if deletes, ok := body["deletes"].([]any); ok {
			for _, id := range deletes {
				if _, exists := records[id.(string)]; exists {
					f.deletes++
				}
				delete(records, id.(string))
			}
		}
		if f.failAfterWrite && !strings.Contains(r.URL.Path, "/tables/"+DefaultCatalogTable+"/") {
			f.failAfterWrite = false
			http.Error(w, "write ack lost", 500)
			return
		}
		fmt.Fprint(w, `{"inserted":1}`)
		return
	}
	if strings.HasSuffix(r.URL.Path, "/merge") {
		if r.Header.Get("Content-Type") != ScopedMergeContentType {
			http.Error(w, "unsafe merge transport", 400)
			return
		}
		raw, _ := json.Marshal(body)
		var request ScopedMergeRequest
		if json.Unmarshal(raw, &request) != nil {
			http.Error(w, "bad merge", 400)
			return
		}
		if request.ScopedMerge.DeleteMissing {
			f.cleanupMerges++
		} else if len(request.ScopedMerge.Records) > 0 {
			f.contentMerges++
		}
		result, err := fixtureScopedMerge(records, request.ScopedMerge)
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		f.deletes += result.Deleted
		f.upserted += result.Upserted
		f.skipped += result.Skipped
		if (len(request.ScopedMerge.Records) > 0 && f.dropContentAck) || (request.ScopedMerge.DeleteMissing && f.dropCleanupAck) {
			if request.ScopedMerge.DeleteMissing {
				f.dropCleanupAck = false
			} else {
				f.dropContentAck = false
			}
			connection, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				connection.Close()
			}
			return
		}
		if f.failAfterWrite {
			f.failAfterWrite = false
			http.Error(w, "write ack lost", 500)
			return
		}
		_ = json.NewEncoder(w).Encode(result)
		return
	}
	if !strings.HasSuffix(r.URL.Path, "/query") {
		http.NotFound(w, r)
		return
	}
	f.selectedHeaders = append(f.selectedHeaders, r.Header.Get("X-Antfly-Source-ID"))
	selected := []string{}
	if q, ok := body["query"].(map[string]any); ok {
		if conjuncts, ok := q["conjuncts"].([]any); ok && len(conjuncts) == 2 {
			if term, ok := conjuncts[1].(map[string]any); ok && term["field"] == "source.id" {
				selected = append(selected, term["equals"].(string))
			}
		}
		if q["ids"] != nil {
			http.Error(w, "doc_id query tag required", 400)
			return
		}
		if tag, ok := q["doc_id"].(map[string]any); ok {
			ids, ok := tag["ids"].([]any)
			if !ok {
				http.Error(w, "bounded ids required", 400)
				return
			}
			for _, id := range ids {
				selected = append(selected, id.(string))
			}
		}
	}
	filterBytes, _ := json.Marshal(body["filter_query"])
	if len(selected) == 0 {
		for id, record := range records {
			if _, ok := record["source_id"]; ok && strings.Contains(string(filterBytes), `"field":"source_id"`) && !strings.Contains(string(filterBytes), record["source_id"].(string)) {
				continue
			}
			selected = append(selected, id)
		}
	}
	sort.Strings(selected)
	var after string
	if cursor, ok := body["search_after"].([]any); ok && len(cursor) > 0 {
		after, _ = cursor[0].(string)
	}
	limit := 128
	if n, ok := body["limit"].(float64); ok {
		limit = int(n)
	}
	excluded := map[string]bool{}
	if q, ok := body["query"].(map[string]any); ok {
		if b, ok := q["bool"].(map[string]any); ok {
			if clauses, ok := b["must_not"].([]any); ok {
				for _, clause := range clauses {
					if c, ok := clause.(map[string]any); ok {
						if c["ids"] != nil {
							http.Error(w, "doc_id query tag required", 400)
							return
						}
						tag, _ := c["doc_id"].(map[string]any)
						if ids, ok := tag["ids"].([]any); ok {
							for _, id := range ids {
								excluded[id.(string)] = true
							}
						}
					}
				}
			}
		}
	}
	prefix, _ := body["filter_prefix"].(string)
	hits := []any{}
	countOnly, _ := body["count"].(bool)
	total := 0
	for _, id := range selected {
		if excluded[id] || prefix != "" && !strings.HasPrefix(id, prefix) {
			continue
		}
		if id <= after {
			continue
		}
		record, ok := records[id]
		if !ok {
			continue
		}
		if countOnly {
			total++
			continue
		}
		if len(hits) >= limit {
			break
		}
		hits = append(hits, map[string]any{"_id": id, "_sort": []string{id}, "_source": record})
	}
	if !countOnly {
		total = len(hits)
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"responses": []any{map[string]any{"status": 200, "remote_snapshot": "snapshot-1", "hits": map[string]any{"total": map[string]any{"relation": "exact", "value": total}, "hits": hits}}}})
}
func runnerFixture(t *testing.T) (*Runner, *fixtureConnector, *publicationFixture) {
	t.Helper()
	root := t.TempDir()
	backend := &publicationFixture{records: map[string]map[string]any{}}
	server := httptest.NewServer(backend)
	t.Cleanup(server.Close)
	id := "s3://job/" + testSourceID + "/docs/manual.txt"
	connector := &fixtureConnector{inventory: Inventory{Authoritative: true, Objects: []Item{{ID: id, Path: "manual.txt", Filename: "manual.txt", Revision: "revision-1", URL: "s3://docs/manual.txt", SourceKind: ProviderS3, Size: 13}}}, data: map[string][]byte{id: []byte("retry budget\n")}}
	runner := &Runner{Profile: Profile{Version: 1, Endpoint: server.URL + "/api/v1", Principals: []string{"user:self"}, Connections: map[string]Connection{"docs": {Provider: ProviderS3}}, Sources: []Source{{ID: testSourceID, Alias: "manuals", Connection: "docs", Table: "sources", Config: json.RawMessage(`{"bucket":"docs"}`), Permissions: &Permissions{Readers: []string{"user:self"}}}}}, StateDir: filepath.Join(root, "state"), CatalogPath: filepath.Join(root, "catalog.json"), Factory: func(context.Context, Connection) (Connector, error) { return connector, nil }, Publisher: &Publisher{Endpoint: server.URL + "/api/v1", Token: "database-test-token", Client: server.Client()}}
	return runner, connector, backend
}
func TestRunnerRecoversLostAcknowledgementAndRetiresOnlyOwnedRows(t *testing.T) {
	runner, connector, backend := runnerFixture(t)
	backend.failAfterWrite = true
	if err := runner.Sync(t.Context()); err == nil {
		t.Fatal("expected interrupted publication")
	}
	var catalog Catalog
	if err := loadJSON(runner.CatalogPath, &catalog, 32<<20); err != nil {
		t.Fatal(err)
	}
	if catalog.Sources[0].Status != "stale" {
		t.Fatal("failed sync must not remain searchable")
	}
	backend.mu.Lock()
	backend.records["unowned-application-record"] = map[string]any{"id": "unowned-application-record", "source_id": "unowned"}
	backend.mu.Unlock()
	connector.inventory.Objects = nil
	runner.Restart = true
	if err := runner.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if len(backend.records) != 1 || backend.records["unowned-application-record"] == nil {
		t.Fatalf("unexpected reconciliation: %v", backend.records)
	}
	if backend.deletes != 1 {
		t.Fatal("lost acknowledgement must not lose ownership of the attempted write")
	}
}
func TestRunnerRejectsIncompleteAbsenceAndRetriesPinnedSelection(t *testing.T) {
	runner, connector, backend := runnerFixture(t)
	if err := runner.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	connector.inventory.Objects = nil
	connector.absenceErr = ErrInventoryIncomplete
	if err := runner.Sync(t.Context()); err == nil {
		t.Fatal("expected incomplete inventory failure")
	}
	backend.mu.Lock()
	if len(backend.records) != 1 || backend.deletes != 0 {
		t.Fatal("incomplete inventory retired prior data")
	}
	backend.mu.Unlock()
	connector.absenceErr = nil
	if err := runner.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if connector.enumerations != 2 {
		t.Fatal("retry must use its pinned enumeration")
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if len(backend.records) != 0 {
		t.Fatal("confirmed empty inventory should retire owned data")
	}
}
func TestRunnerCatalogNativeGrepWithoutCloud(t *testing.T) {
	binary := os.Getenv("GREPAF_TEST_BINARY")
	if binary == "" {
		t.Skip("set GREPAF_TEST_BINARY for the native self-hosted contract")
	}
	runner, _, _ := runnerFixture(t)
	if err := runner.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(t.Context(), binary, "--url", runner.Profile.Endpoint, "--source-principal", "user:self", "--source", "manuals", "retry budget")
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "GREPAF_") && !strings.HasPrefix(entry, "RIPGREP_CONFIG_PATH=") {
			command.Env = append(command.Env, entry)
		}
	}
	command.Env = append(command.Env, "GREPAF_CONFIG_PATH=", "RIPGREP_CONFIG_PATH=", "GREPAF_TABLE_TOKEN=database-test-token", "PATH="+t.TempDir())
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("native self-hosted search: %v: %s", err, output)
	}
	if !strings.Contains(string(output), "retry budget") {
		t.Fatalf("missing normalized text: %s", output)
	}
	data, err := os.ReadFile(runner.CatalogPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "database-test-token") {
		t.Fatal("catalog persisted a data-plane credential")
	}
}
func TestRunnerRejectsDuplicateInventoryBeforePublication(t *testing.T) {
	runner, connector, backend := runnerFixture(t)
	connector.inventory.Objects = append(connector.inventory.Objects, connector.inventory.Objects[0])
	if err := runner.Sync(t.Context()); err == nil {
		t.Fatal("duplicate identities accepted")
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if len(backend.records) != 0 {
		t.Fatal("invalid inventory published records")
	}
}
func TestOwnershipJournalRecoversInterruptedAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "owned")
	id := "s3://job/" + testSourceID + "/docs/manual.txt"
	if err := journalOwnership(path, ownershipEvent{ID: id, Revision: "one"}); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = file.WriteString(`{"ID":"torn`)
	_ = file.Close()
	owned := map[string]string{}
	if err := replayOwnership(path, "job/"+testSourceID, owned); err != nil {
		t.Fatal(err)
	}
	if owned[id] != "one" {
		t.Fatal("lost durable ownership")
	}
}
func TestRunnerStateLockHonorsCancellation(t *testing.T) {
	runner, _, _ := runnerFixture(t)
	if err := os.MkdirAll(runner.StateDir, 0700); err != nil {
		t.Fatal(err)
	}
	lock := flock.New(filepath.Join(runner.StateDir, "runner.lock"))
	if err := lock.Lock(); err != nil {
		t.Fatal(err)
	}
	defer lock.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := runner.Sync(ctx); err == nil {
		t.Fatal("concurrent runner bypassed state lock")
	}
}

func TestDeletionReadinessWaitsForFreshSnapshot(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		hits := []any{}
		if calls == 1 {
			hits = append(hits, map[string]any{"_id": "retired"})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"responses": []any{map[string]any{"status": 200, "remote_snapshot": "fresh", "hits": map[string]any{"hits": hits}}}})
	}))
	defer server.Close()
	publisher := Publisher{Endpoint: server.URL}
	if err := publisher.ReadyAbsent(t.Context(), "sources", []string{"retired"}); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("expected a new snapshot after stale deletion, got %d queries", calls)
	}
}

func TestRunnerUnchangedInventoryGetsNewPublicationFence(t *testing.T) {
	runner, _, _ := runnerFixture(t)
	var previous string
	for range 2 {
		if err := runner.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		var catalog Catalog
		if err := loadJSON(runner.CatalogPath, &catalog, 32<<20); err != nil {
			t.Fatal(err)
		}
		revision := catalog.Sources[0].PublishedRevision
		if revision == "" || revision == previous {
			t.Fatal("publication reused its fence")
		}
		previous = revision
	}
}

func TestRunnerReportsEveryOmittedPDFPageWithoutDuplicatingStoredDiagnostics(t *testing.T) {
	runner, connector, _ := runnerFixture(t)
	item := &connector.inventory.Objects[0]
	// Exercise more page warnings than an operator-facing sample would hold.
	for page := 1; page <= 100; page++ {
		item.OmittedPDFPages = append(item.OmittedPDFPages, page)
	}
	var reported []int
	runner.OnAttachmentDiagnostic = func(_ string, d AttachmentDiagnostic) {
		require.Equal(t, item.Filename, d.Name)
		require.Equal(t, "pdf_page_ocr_empty", d.Code)
		reported = append(reported, d.Page)
	}
	require.NoError(t, runner.Sync(t.Context()))
	require.Equal(t, item.OmittedPDFPages, reported)
	data, err := os.ReadFile(filepath.Join(runner.StateDir, testSourceID+".json"))
	require.NoError(t, err)
	var state runState
	require.NoError(t, json.Unmarshal(data, &state))
	require.Equal(t, reported, state.Published.Objects[0].OmittedPDFPages)
	require.Empty(t, state.Published.Diagnostics)
	require.NotContains(t, string(data), "pdf_page_ocr_empty")
}
