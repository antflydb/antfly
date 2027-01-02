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
	"github.com/antflydb/antfly/go/pkg/sources/management"
	"github.com/stretchr/testify/require"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Observe the transport so retries or hidden index inspection cannot turn
// a spurious availability failure into a passing native qualification.
type publishedQueryProbe struct {
	calls      atomic.Int32
	unexpected atomic.Bool
	path       string
}

func (p *publishedQueryProbe) RoundTrip(req *http.Request) (*http.Response, error) {
	p.calls.Add(1)
	if req.Method != http.MethodPost || req.URL.EscapedPath() != p.path {
		p.unexpected.Store(true)
	}
	return http.DefaultTransport.RoundTrip(req)
}

// Direct parent text uses a named field for ranking and the table's document
// index for the source predicate. Both must describe the same statement.
func TestNativeSourceSearchDirectField(t *testing.T) {
	endpoint := localSourceEndpoint(t)
	t.Run("single", func(t *testing.T) { testSourceSearchDirectField(t, endpoint, 1) })
	if !nativeSourceLite() {
		t.Run("distributed", func(t *testing.T) { testSourceSearchDirectField(t, endpoint, 3) })
	}
}

func testSourceSearchDirectField(t *testing.T, endpoint *url.URL, shards int) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	table := fmt.Sprintf("source_direct_contract_%d", time.Now().UnixNano())
	p := &Publisher{Endpoint: endpoint.String()}
	config, err := SourceTableConfigForSources(table, []Source{{Table: table}})
	require.NoError(t, err)
	config["num_shards"] = shards
	_, err = p.call(ctx, http.MethodPost, tablePath(table), config)
	require.NoError(t, err)
	const index = "source_direct_text"
	require.NoError(t, p.CreateSearchIndex(ctx, table, index, map[string]any{"type": "full_text", "field": "content.text"}))
	const other = "22222222-2222-4222-8222-222222222222"
	row := func(id, source, kind, text string) map[string]any {
		return map[string]any{"source_id": source, "doc_type": kind,
			"source":  map[string]any{"path": id, "uri": "local:///" + id, "revision": "r1"},
			"content": map[string]any{"text": text}, "metadata": map[string]any{}, "permissions": map[string]any{"public": true}}
	}
	const want = "scopeprobe in the selected source"
	rows := map[string]any{
		"foreign":  row("foreign", other, "source_item", "scopeprobe scopeprobe scopeprobe"),
		"moved":    row("moved", other, "source_item", "scopeprobe"),
		"metadata": row("metadata", testSourceID, "source_catalog", "scopeprobe scopeprobe"),
		"allowed":  row("allowed", testSourceID, "source_item", want),
	}
	expected := map[string]string{"allowed": want}
	if shards > 1 {
		// Force at least one owner across the 32-winner projection boundary.
		// Every snippet identifies its own row, independent of merge order.
		// The three initial ranges split at 5555 and aaaa. Write to each.
		for i := range 32 * shards {
			id := fmt.Sprintf("%c-member-%03d", "08f"[i%shards], i)
			expected[id] = want + " " + id
			rows[id] = row(id, testSourceID, "source_item", expected[id])
		}
	}
	require.NoError(t, p.Batch(ctx, table, rows, nil))
	// Moving the row to an otherwise empty source while withdrawing the
	// selected field must also remove its old posting from this revision.
	const empty = "33333333-3333-4333-8333-333333333333"
	moved := row("moved", empty, "source_item", "")
	moved["content"] = map[string]any{}
	require.NoError(t, p.Batch(ctx, table, map[string]any{"moved": moved}, nil))
	probe := &publishedQueryProbe{path: strings.TrimRight(endpoint.EscapedPath(), "/") + tablePath(table) + "/query"}
	client := PublishedTextClient{IndexedSearchClient: &Publisher{Endpoint: p.Endpoint, Client: &http.Client{Transport: probe}}}
	streams := DefaultSearchStreams(SearchVersion)
	streams[0].Retrieval.FullText = &management.FullTextRetrieval{Index: index, Default: true}
	until := time.Now().Add(2 * time.Minute).Unix()
	req := SearchRequest{Mode: "full_text", Text: "scopeprobe", Limit: len(expected), Matches: 1}
	for _, id := range []string{testSourceID, empty} {
		scope := Binding{ID: id, Table: table, SearchVersion: SearchVersion, Streams: streams, Filter: SourceFilter(id), Status: "searchable", ValidUntil: &until}
		before := probe.calls.Load()
		raw, err := SearchIndexed(ctx, client, scope, req)
		require.NoError(t, err)
		require.False(t, probe.unexpected.Load())
		require.EqualValues(t, 1, probe.calls.Load()-before)
		page, err := indexedPage(raw, req, nil, streams[0].Field)
		require.NoError(t, err)
		require.Equal(t, "published", page.Consistency)
		if shards > 1 {
			require.Nil(t, page.Freshness)
			require.Len(t, page.ShardFreshness, shards)
			for _, shard := range page.ShardFreshness {
				require.Positive(t, shard.ReadRevision)
				require.True(t, shard.CaughtUp)
			}
		} else {
			require.NotNil(t, page.Freshness)
		}
		if id != testSourceID {
			require.Empty(t, page.Hits)
			continue
		}
		require.Len(t, page.Hits, len(expected))
		actual := make(map[string]string)
		for _, hit := range page.Hits {
			actual[hit.ItemId] = hit.Snippet
		}
		require.Equal(t, expected, actual)
	}

	// The server resolves a public alias before it knows which physical
	// document index supplies the source predicate. Both bindings must
	// reach the same owner. The receipt still names the physical scorer.
	_, err = p.call(ctx, http.MethodPut, tablePath(table)+"/index-aliases/live", map[string]string{"index": index, "idempotency_key": "direct-field"})
	require.NoError(t, err)
	streams[0].Retrieval.FullText.Index = "live"
	req.RequirePublished = true
	// A verification budget permits a fallback. An indexed source filter
	// needs no scan and must still work when the budget is below one row.
	req.Verification = &SearchVerification{AllowScan: true, MaxDocuments: 1, MaxBytes: 1}
	body, err := BuildSearchQuery(Binding{SearchVersion: SearchVersion, Streams: streams, Filter: SourceFilter(testSourceID)}, req)
	require.NoError(t, err)
	// Profiling the same text request must preserve the published receipt.
	var measured map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(body, &measured))
	measured["profile"] = json.RawMessage("true")
	profiled, err := json.Marshal(measured)
	require.NoError(t, err)
	var unprofiled map[string]float64
	for i, query := range [][]byte{body, profiled} {
		raw, err := p.Query(ctx, table, query)
		require.NoError(t, err)
		var result struct {
			Responses []map[string]json.RawMessage
		}
		require.NoError(t, json.Unmarshal(raw, &result))
		require.Len(t, result.Responses, 1)
		meta := map[string]any{}
		require.NoError(t, publishedMetadata(result.Responses[0], streams[0], index, false, meta))
		if shards > 1 {
			require.Len(t, meta["shard_freshness"], shards)
		} else {
			require.Contains(t, meta, "freshness")
		}
		var winners struct {
			Hits []struct {
				ID    string  `json:"_id"`
				Score float64 `json:"_score"`
			}
		}
		require.NoError(t, json.Unmarshal(result.Responses[0]["hits"], &winners))
		require.Len(t, winners.Hits, len(expected))
		scores := make(map[string]float64, len(expected))
		for _, hit := range winners.Hits {
			require.Contains(t, expected, hit.ID)
			require.NotContains(t, scores, hit.ID)
			require.Positive(t, hit.Score)
			scores[hit.ID] = hit.Score
		}
		if i == 0 {
			unprofiled = scores
		} else {
			require.NotEmpty(t, result.Responses[0]["profile"])
			require.Equal(t, unprofiled, scores)
		}
	}
}

// Deterministic native integration; supplied vectors do not qualify model relevance.
func TestNativeSourceSearchStreams(t *testing.T) {
	endpoint := os.Getenv("ANTFLY_SOURCES_E2E_URL")
	if endpoint == "" {
		t.Skip("set ANTFLY_SOURCES_E2E_URL to an isolated native server")
	}
	u, err := url.Parse(endpoint)
	require.NoError(t, err)
	require.True(t, u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback())
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	p := &Publisher{Endpoint: endpoint}
	table := fmt.Sprintf("source_search_contract_%d", time.Now().UnixNano())
	require.NoError(t, p.EnsureTable(ctx, table))
	probe := &publishedQueryProbe{path: strings.TrimRight(u.EscapedPath(), "/") + tablePath(table) + "/query"}
	observed := &Publisher{Endpoint: endpoint, Client: &http.Client{Transport: probe, Timeout: 60 * time.Second}}
	requireOneQuery := func(t *testing.T) func() {
		before := probe.calls.Load()
		return func() {
			t.Helper()
			require.False(t, probe.unexpected.Load())
			require.EqualValues(t, 1, probe.calls.Load()-before)
		}
	}
	plan, text, artifact, err := BuildTextProcessing(TextProcessingPreset{Name: "content", Field: "content.text"})
	require.NoError(t, err)
	space := testVectorSpace()
	ext, err := ExternalVectorIndex("original_vectors", space)
	require.NoError(t, err)
	units := text.Artifact
	chunkConfig := map[string]any{"kind": "chunk", "name": "fixture_chunks", "source_artifact_name": units, "field": "text", "chunk_size": 512, "chunk_overlap": 64}
	chunkArtifact := "fixture_chunks"
	chunkIndex := management.NativeIndexDeclaration{Name: "chunk_text", Config: map[string]any{"type": "full_text", "sources": []any{map[string]any{"artifact": chunkArtifact, "field": "text"}}, "enrichments": []any{chunkConfig}}}
	plan.Indexes = append(plan.Indexes, ext, chunkIndex)
	require.NoError(t, ReconcileProcessing(ctx, p, table, &plan))
	// A matching index-level field cannot turn artifact-only sources into
	// canonical parent text. Verify against actual native normalized readback.
	misboundConfig := map[string]any{"type": "full_text", "field": "content.text", "sources": []any{map[string]any{"artifact": units, "field": "text"}}}
	require.NoError(t, p.CreateSearchIndex(ctx, table, "misbound_text", misboundConfig))
	misboundRaw, err := p.InspectSearchIndex(ctx, table, "misbound_text")
	require.NoError(t, err)
	misboundIndex, err := decodeSearchIndex(misboundRaw)
	require.NoError(t, err)
	require.Error(t, checkNativeStream(SearchStream{Name: "parent", Field: "content.text"}, misboundIndex, false))
	original := SearchStream{Name: "original", ResourceField: "content.resource", Retrieval: &RetrievalBindings{Semantic: &management.SemanticRetrieval{Index: ext.Name, External: true, VectorSpace: space, QueryInputs: []management.SemanticRetrievalQueryInputs{"vector"}}}}
	parents := map[string]any{}
	for _, item := range []struct {
		id      string
		content map[string]any
		vector  []float32
	}{
		{"text", map[string]any{"text": "launch at 04:12"}, []float32{1, 0, 0}},
		{"image", map[string]any{"resource": map[string]any{"type": "source", "uri": "http://127.0.0.1:1/revision-pinned-image", "version": "r1", "mime_type": "image/png"}}, []float32{0, 1, 0}},
	} {
		doc, err := WithExternalVector(map[string]any{"source_id": testSourceID, "doc_type": "source_item", "source": map[string]any{"uri": "local:///" + item.id, "path": item.id, "revision": "r1"}, "content": item.content, "permissions": map[string]any{"public": true}, "metadata": map[string]any{}}, ext.Name, space, item.vector)
		require.NoError(t, err)
		parents[item.id] = doc
	}
	invalid, err := WithExternalVector(parents["image"].(map[string]any), ext.Name, space, []float32{0, 1, 0})
	require.NoError(t, err)
	invalid["metadata"].(map[string]any)["embedding_spaces"].(map[string]any)[ext.Name] = "different-recipe"
	require.Error(t, p.Batch(ctx, table, map[string]any{"invalid-vector": invalid}, nil), "public index translation must preserve external writer admission identity")
	_, err = p.call(ctx, "POST", tablePath(table)+"/batch", map[string]any{"inserts": parents, "sync_level": "write"})
	require.NoError(t, err)
	valid := time.Now().Add(5 * time.Minute).Unix()
	binding := Binding{ID: testSourceID, Table: table, SearchVersion: 2, Streams: []SearchStream{text, original}, Artifacts: []ArtifactBinding{artifact}, Filter: SourceFilter(testSourceID), Status: "searchable", ValidUntil: &valid}
	defer func() {
		if t.Failed() {
			status := ObserveSearch(ctx, p, binding)
			t.Logf("final readiness: %+v", status)
		}
	}()
	require.Eventually(t, func() bool {
		for _, s := range ObserveSearch(ctx, p, binding).Streams {
			if s.State != "ready" {
				return false
			}
		}
		return true
	}, 60*time.Second, 100*time.Millisecond)
	raw, err := p.Search(ctx, binding, SearchRequest{Stream: text.Name, Mode: "full_text", Text: "launch"})
	require.NoError(t, err)
	var wire struct {
		Responses []struct {
			Hits struct {
				Hits []struct {
					ID        string `json:"_id"`
					Hierarchy struct {
						Matches []struct {
							Source map[string]any `json:"_source"`
						} `json:"matches"`
					} `json:"hierarchy"`
				} `json:"hits"`
			} `json:"hits"`
		} `json:"responses"`
	}
	require.NoError(t, json.Unmarshal(raw, &wire))
	require.Len(t, wire.Responses, 1)
	require.Len(t, wire.Responses[0].Hits.Hits, 1)
	require.Equal(t, "text", wire.Responses[0].Hits.Hits[0].ID)
	require.NotEmpty(t, wire.Responses[0].Hits.Hits[0].Hierarchy.Matches)
	require.Equal(t, "launch at 04:12", wire.Responses[0].Hits.Hits[0].Hierarchy.Matches[0].Source["$"])
	t.Run("published text preserves scope and reports freshness", func(t *testing.T) {
		profile := Profile{RequirePublishedText: true}
		req := SearchRequest{Stream: text.Name, Mode: "full_text", Text: "launch", Limit: 5, Matches: 1}
		for _, allowed := range []bool{true, false} {
			scoped := binding
			if !allowed {
				scoped.Filter = SourceFilter("00000000-0000-4000-8000-000000000099")
			}
			target := profile.indexedTarget(NewCatalogRecord(scoped, "google_workspace", "r1", Permissions{}), observed, "policy")
			verify := requireOneQuery(t)
			result, err := SearchIndexed(ctx, target.Provider.(indexedProvider).client, scoped, req)
			require.NoError(t, err)
			verify()
			page, err := indexedPage(result, req, nil, "")
			require.NoError(t, err)
			require.Equal(t, "published", page.Consistency)
			require.True(t, page.Freshness != nil || len(page.ShardFreshness) > 0)
			wire.Responses = nil
			require.NoError(t, json.Unmarshal(result, &wire))
			require.Len(t, wire.Responses, 1)
			hits := wire.Responses[0].Hits.Hits
			if allowed {
				require.Len(t, hits, 1)
				require.Equal(t, "text", hits[0].ID)
			} else {
				require.Empty(t, hits)
			}
		}
	})
	chunkStream := text
	chunkStream.Name, chunkStream.Artifact, chunkStream.Field = "chunks", chunkArtifact, "text"
	chunkStream.Retrieval = &RetrievalBindings{FullText: &management.FullTextRetrieval{Index: chunkIndex.Name}}
	binding.Streams = append(binding.Streams, chunkStream)
	require.Eventually(t, func() bool {
		status := ObserveSearch(ctx, p, binding)
		return status.Streams[len(status.Streams)-1].State == "ready"
	}, 60*time.Second, 100*time.Millisecond)
	raw, err = p.Search(ctx, binding, SearchRequest{Stream: chunkStream.Name, Mode: "full_text", Text: "launch"})
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &wire))
	require.Len(t, wire.Responses[0].Hits.Hits, 1)
	require.Equal(t, "launch at 04:12", wire.Responses[0].Hits.Hits[0].Hierarchy.Matches[0].Source["text"])
	request := SearchRequest{Stream: original.Name, Mode: "semantic", Limit: 10, Vector: []float32{0, 1, 0}, VectorSpace: &space}
	checkVector := func(t *testing.T, scope Binding, expectID string) {
		t.Helper()
		published := request
		published.RequirePublished = true
		verify := requireOneQuery(t)
		result, err := observed.Search(ctx, scope, published)
		require.NoError(t, err)
		verify()
		page, err := indexedPage(result, published, nil, "")
		require.NoError(t, err)
		require.Equal(t, "published", page.Consistency)
		require.True(t, page.Freshness != nil || len(page.ShardFreshness) > 0)
		wire.Responses = nil
		require.NoError(t, json.Unmarshal(result, &wire))
		require.Len(t, wire.Responses, 1)
		hits := wire.Responses[0].Hits.Hits
		if expectID == "" {
			require.Empty(t, hits)
		} else {
			require.Len(t, hits, 1)
			require.Equal(t, expectID, hits[0].ID)
		}
	}
	t.Run("published vector uses the same source scope", func(t *testing.T) {
		checkVector(t, binding, "image")
		excluded := binding
		excluded.Filter = SourceFilter("00000000-0000-4000-8000-000000000099")
		checkVector(t, excluded, "")
	})
	raw, err = p.Search(ctx, binding, request)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &wire))
	require.Len(t, wire.Responses[0].Hits.Hits, 1)
	require.Equal(t, "image", wire.Responses[0].Hits.Hits[0].ID)
	require.Contains(t, string(raw), "revision-pinned-image")
	require.Contains(t, string(raw), `"source_search"`)
	require.Contains(t, string(raw), `"consistency":"unretained"`)
	request.RequireSnapshot = true
	_, err = p.Search(ctx, binding, request)
	require.ErrorContains(t, err, "requires a retained snapshot")
	binding.Filter = SourceFilter("00000000-0000-4000-8000-000000000099")
	request.RequireSnapshot = false
	raw, err = p.Search(ctx, binding, request)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &wire))
	require.Empty(t, wire.Responses[0].Hits.Hits)
	binding.Filter = SourceFilter(testSourceID)
	// Acquisition replaces metadata and does not assert an external producer
	// receipt. Native omission may retain vector bytes; discovery must hide them.
	media := parents["image"].(map[string]any)
	delete(media, "_embeddings")
	media["metadata"] = map[string]any{}
	media["source"].(map[string]any)["revision"] = "r2"
	_, err = p.call(ctx, "POST", tablePath(table)+"/batch", map[string]any{"inserts": map[string]any{"image": media}, "sync_level": "write"})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		for _, s := range ObserveSearch(ctx, p, binding).Streams {
			if s.State != "ready" {
				return false
			}
		}
		return true
	}, 60*time.Second, 100*time.Millisecond)
	raw, err = p.Search(ctx, binding, request)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &wire))
	require.Empty(t, wire.Responses[0].Hits.Hits, "new acquisition cannot expose an older external vector")
	t.Run("published vector rejects a removed recipe receipt", func(t *testing.T) {
		checkVector(t, binding, "")
	})
	media["metadata"] = map[string]any{"embedding_spaces": map[string]any{ext.Name: VectorSpaceIdentity(space)}}
	err = p.Batch(ctx, table, map[string]any{"image": media}, nil)
	require.Error(t, err, "a valid receipt without an accompanying vector cannot reauthorize retained bytes")
	media["metadata"] = map[string]any{"embedding_spaces": map[string]any{ext.Name: "different-recipe"}}
	_, err = p.call(ctx, "POST", tablePath(table)+"/batch", map[string]any{"inserts": map[string]any{"image": media}, "sync_level": "full_index"})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		for _, status := range ObserveSearch(ctx, p, binding).Streams {
			if status.State != "ready" {
				return false
			}
		}
		return true
	}, 60*time.Second, 100*time.Millisecond)
	raw, err = p.Search(ctx, binding, request)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &wire))
	require.Empty(t, wire.Responses[0].Hits.Hits, "a mismatched receipt cannot authorize an omitted retained vector")
	t.Run("published vector selects top k after resolving the full scope", func(t *testing.T) {
		checkVector(t, binding, "")
		rows := map[string]any{}
		// The best global match belongs to another source. Ranking before
		// applying the scope would leave the first page empty at limit one.
		for id, vector := range map[string][]float32{"aa-first": {1, 0, 0}, "bb-other": {0, 1, 0}, "zz-best": {0.2, 1, 0}} {
			row := map[string]any{}
			for key, value := range media {
				row[key] = value
			}
			if id == "bb-other" {
				row["source_id"] = "00000000-0000-4000-8000-000000000099"
			}
			row["metadata"] = map[string]any{}
			doc, err := WithExternalVector(row, ext.Name, space, vector)
			require.NoError(t, err)
			rows[id] = doc
		}
		_, err := p.call(ctx, "POST", tablePath(table)+"/batch", map[string]any{"inserts": rows, "sync_level": "full_index"})
		require.NoError(t, err)
		request.Limit = 1
		checkVector(t, binding, "zz-best")
	})
	// Declared plaintext retains its exact type even when its bytes parse as JSON.
	plain := parents["text"].(map[string]any)
	delete(plain, "_embeddings")
	plain["metadata"] = map[string]any{}
	plain["content"].(map[string]any)["text"] = `{"text":"launch"}`
	plain["source"].(map[string]any)["revision"] = "r2"
	_, err = p.call(ctx, "POST", tablePath(table)+"/batch", map[string]any{"inserts": map[string]any{"text": plain}, "sync_level": "full_index"})
	require.NoError(t, err)
	// Acknowledged parent writes can still advance dependent artifact coverage.
	// Wait on the actual query admission boundary rather than assuming every
	// derived source remains complete immediately after the write receipt.
	require.Eventually(t, func() bool {
		raw, err = p.Search(ctx, binding, SearchRequest{Stream: text.Name, Mode: "full_text", Text: "launch"})
		return err == nil
	}, 30*time.Second, 100*time.Millisecond)
	require.NoError(t, json.Unmarshal(raw, &wire))
	require.Len(t, wire.Responses[0].Hits.Hits, 1)
	require.Equal(t, `{"text":"launch"}`, wire.Responses[0].Hits.Hits[0].Hierarchy.Matches[0].Source["$"])
	catalogBinding := binding
	catalogBinding.DocumentVersion = SourceRecordVersion
	catalogBinding.Fields = CanonicalDocumentFields()
	record := NewCatalogRecord(catalogBinding, ProviderS3, "acquired-r2", Permissions{Public: true})
	record.AcquisitionID = "acquisition-recipe-pin"
	catalog := CatalogStore{Client: p, Table: table + "_catalog"}
	require.NoError(t, catalog.Publish(ctx, record))
	records, err := catalog.Read(ctx, []string{binding.ID})
	require.NoError(t, err)
	require.Equal(t, record.AcquisitionID, records[binding.ID].AcquisitionID, "HTTP catalog projection must retain acquisition identity")
	// Management repair controls delegate to the ordinary durable native job API.
	source := management.Source{Table: table, Artifacts: []ArtifactBinding{artifact}}
	job, err := p.ProcessingJob(ctx, source, management.ProcessingJobRequest{Artifact: artifact.Artifact, Action: "start", Limit: 2})
	require.NoError(t, err)
	id, ok := job["job_id"].(string)
	require.True(t, ok)
	require.NotEmpty(t, id)
	_, err = p.ProcessingJob(ctx, source, management.ProcessingJobRequest{Artifact: artifact.Artifact, Action: "status", JobId: id})
	require.NoError(t, err)
	_, err = p.ProcessingJob(ctx, source, management.ProcessingJobRequest{Artifact: artifact.Artifact, Action: "advance", JobId: id})
	require.NoError(t, err)
	_, err = p.ProcessingJob(ctx, source, management.ProcessingJobRequest{Artifact: artifact.Artifact, Action: "cancel", JobId: id})
	require.NoError(t, err)

}

// Invalid input shapes must fail before model resolution or catalog publication.
func TestNativePDFInputAdmission(t *testing.T) {
	endpoint := os.Getenv("ANTFLY_SOURCES_E2E_URL")
	if endpoint == "" {
		t.Skip("set ANTFLY_SOURCES_E2E_URL to an isolated native server")
	}
	u, err := url.Parse(endpoint)
	require.NoError(t, err)
	require.True(t, u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback())
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	p := &Publisher{Endpoint: endpoint}
	table := fmt.Sprintf("pdf_input_admission_%d", time.Now().UnixNano())
	require.NoError(t, p.EnsureTable(ctx, table))
	require.NoError(t, p.Batch(ctx, table, map[string]any{"doc": map[string]any{"body": "https://example.invalid/source.pdf"}}, nil))
	client := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for _, sparse := range []bool{false, true} {
		name := "pdf_chunks"
		enrichment := map[string]any{"name": "pages", "kind": "embedding", "field": "text", "embedding_input": "pdf_page_images", "source_artifact_name": "links", "expected_dims": 3}
		config := map[string]any{"type": "embeddings", "dimension": 3, "embedder": map[string]any{"provider": "ollama", "model": "unavailable-fixture"}, "sources": []any{map[string]any{"artifact": "pages"}}, "enrichments": []any{map[string]any{"name": "links", "kind": "chunk", "field": "body", "chunk_size": 512}, enrichment}}
		if sparse {
			name = "pdf_sparse"
			config["sparse"] = true
			delete(config, "dimension")
			delete(enrichment, "source_artifact_name")
			delete(enrichment, "expected_dims")
			enrichment["field"] = "body"
		}
		body, err := json.Marshal(config)
		require.NoError(t, err)
		target := endpoint + "/tables/" + table + "/indexes/" + name
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
		require.NoError(t, err)
		request.Header.Set("Content-Type", "application/json")
		response, err := client.Do(request)
		require.NoError(t, err)
		raw, err := io.ReadAll(io.LimitReader(response.Body, 4096))
		response.Body.Close()
		require.NoError(t, err)
		require.Equal(t, http.StatusBadRequest, response.StatusCode, "invalid %s: %s", name, raw)
		request, err = http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		require.NoError(t, err)
		response, err = client.Do(request)
		require.NoError(t, err)
		raw, err = io.ReadAll(io.LimitReader(response.Body, 4096))
		response.Body.Close()
		require.NoError(t, err)
		require.Equal(t, http.StatusNotFound, response.StatusCode, "invalid index was published: %s", raw)
	}
}
