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
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPublicationProofRestoreAdaptsToResponseBudget(t *testing.T) {
	runner, _, _ := runnerFixture(t)
	var items []Item
	for i := 0; i < 64; i++ {
		items = append(items, Item{ID: fmt.Sprintf("s3://job/%s/docs/page-%d.txt", testSourceID, i), Path: fmt.Sprintf("page-%d.txt", i), Filename: "page.txt", URL: "s3://docs/page.txt", Revision: "1", Size: 200 << 10, SourceKind: ProviderS3})
	}
	writer, err := NewSyncWriterWithIdentity(runner.Publisher, "sources", testSourceID, "", items, true)
	require.NoError(t, err)
	writer.TrackPublicationProofs()
	text := []byte(strings.Repeat("x", 200<<10))
	for start := 0; start < len(items); start += 8 {
		docs := map[string]Document{}
		for _, item := range items[start : start+8] {
			doc, err := Normalize(testSourceID, item, text, Permissions{Public: true}, time.Now())
			require.NoError(t, err)
			key, err := RecordKey(testSourceID, item.ID)
			require.NoError(t, err)
			docs[key] = doc
		}
		_, err = writer.Upsert(t.Context(), docs)
		require.NoError(t, err)
	}
	resumed, err := NewSyncWriterWithIdentity(runner.Publisher, "sources", testSourceID, "", items, true)
	require.NoError(t, err)
	matches, err := resumed.RestorePublicationProofs(t.Context(), writer.PublicationProofs())
	require.NoError(t, err, "valid content loaded in bounded pages must also be restorable within the response ceiling")
	require.True(t, matches)
}

type proofQueryFailureClient struct {
	SyncClient
	err   error
	calls int
}

func (c *proofQueryFailureClient) Query(context.Context, string, []byte) ([]byte, error) {
	c.calls++
	return nil, c.err
}
func TestPublicationProofRestoreDoesNotSplitUnrelatedFailures(t *testing.T) {
	for _, tc := range []struct {
		name             string
		count, wantCalls int
		err              error
	}{
		{"provider denial", 2, 1, &PublishHTTPError{Status: http.StatusForbidden}},
		{"single oversized projection", 1, 1, &ResponseBudgetError{LimitBytes: 1024}},
		{"bounded split terminates", 2, 2, &ResponseBudgetError{LimitBytes: 1024}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &proofQueryFailureClient{err: tc.err}
			var items []Item
			proofs := map[string]string{}
			for i := 0; i < tc.count; i++ {
				id := fmt.Sprintf("s3://job/%s/docs/%d.txt", testSourceID, i)
				items = append(items, Item{ID: id})
				key, err := RecordKey(testSourceID, id)
				require.NoError(t, err)
				proofs[key] = strings.Repeat("a", 64)
			}
			writer, err := NewSyncWriterWithIdentity(client, "sources", testSourceID, "", items, true)
			require.NoError(t, err)
			matches, err := writer.RestorePublicationProofs(t.Context(), proofs)
			require.ErrorIs(t, err, tc.err)
			require.False(t, matches)
			require.Equal(t, tc.wantCalls, client.calls)
			require.Empty(t, writer.verified)
		})
	}
}

func TestQueryDiagnosticPreservesOnlyKnownCodes(t *testing.T) {
	for _, code := range []string{"query_candidate_budget_exceeded", "unsupported_query_request", "private-value"} {
		t.Run(code, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusUnprocessableEntity)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": code, "message": "private-value", "detail": "private-value"})
			}))
			defer server.Close()
			client := &Publisher{Endpoint: server.URL}
			_, err := client.Query(t.Context(), "docs", []byte("{}"))
			var status *PublishHTTPError
			require.ErrorAs(t, err, &status)
			require.Equal(t, http.StatusUnprocessableEntity, status.Status)
			require.NotContains(t, err.Error(), "private-value")
			if code != "private-value" {
				require.ErrorContains(t, err, code)
			}
		})
	}
}

func TestSyncIDPagesSplitOnlyRecognizedCandidateLimits(t *testing.T) {
	for _, tc := range []struct {
		name, payload string
		split         bool
	}{
		{"candidate", `{"error":"query_candidate_budget_exceeded"}`, true},
		{"unsupported", `{"error":"unsupported_query_request","message":"query_candidate_budget_exceeded"}`, false},
		{"malformed", `{"error":"query_candidate_budget_exceeded"}{}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct{ Limit int }
				if json.NewDecoder(r.Body).Decode(&req) != nil || req.Limit == 0 {
					http.Error(w, "invalid query", 400)
					return
				}
				if req.Limit > 2 {
					w.WriteHeader(422)
					fmt.Fprint(w, tc.payload)
					return
				}
				fmt.Fprint(w, `{"responses":[{"status":200,"live_read":true,"hits":{"hits":[]}}]}`)
			}))
			defer server.Close()
			client := &Publisher{Endpoint: server.URL}
			page := idReadPages{ids: []string{"a", "b", "c", "d", "e"}, limit: 5}
			var batches [][]string
			for len(page.ids) > 0 {
				keys, _, err := page.next(t.Context(), client.Query, "docs", []string{"_id"})
				if !tc.split {
					var status *PublishHTTPError
					require.ErrorAs(t, err, &status)
					require.Equal(t, 422, status.Status)
					require.Len(t, page.ids, 5)
					require.Equal(t, 5, page.limit)
					return
				}
				require.NoError(t, err)
				batches = append(batches, keys)
			}
			require.Equal(t, [][]string{{"a", "b"}, {"c", "d"}, {"e"}}, batches)
		})
	}
}

func TestSyncIDPagesRejectCrossPageResponseAndCancel(t *testing.T) {
	page := idReadPages{ids: []string{"a", "b"}, limit: 2}
	calls := 0
	query := func(context.Context, string, []byte) ([]byte, error) {
		calls++
		if calls == 1 {
			return nil, &ResponseBudgetError{LimitBytes: 100}
		}
		return []byte(`{"responses":[{"status":200,"live_read":true,"hits":{"hits":[{"_id":"b"}]}}]}`), nil
	}
	_, _, err := page.next(t.Context(), query, "docs", []string{"_id"})
	require.ErrorContains(t, err, "outside requested page")
	require.Len(t, page.ids, 2)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err = page.next(ctx, query, "docs", nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 2, calls)
}

type limitedSyncClient struct {
	SyncClient
	writes    int
	oversized int
}

func (c *limitedSyncClient) Query(ctx context.Context, table string, body []byte) ([]byte, error) {
	var request struct{ Limit int }
	if err := json.Unmarshal(body, &request); err != nil {
		return nil, err
	}
	if request.Limit > 1 {
		c.oversized++
		return nil, fmt.Errorf("query: %w", &candidateBudgetError{&PublishHTTPError{Status: 422}})
	}
	return c.SyncClient.Query(ctx, table, body)
}
func (c *limitedSyncClient) Merge(ctx context.Context, table string, body []byte) ([]byte, error) {
	c.writes++
	return c.SyncClient.Merge(ctx, table, body)
}

func TestSourceMergeAdaptsIdentityReadsWithoutReplayingWrite(t *testing.T) {
	runner, connector, _ := runnerFixture(t)
	client := &limitedSyncClient{SyncClient: runner.Publisher}
	var items []Item
	reads := &proofReadClient{SyncClient: client}
	docs := map[string]Document{}
	for i := 0; i < 3; i++ {
		item := connector.inventory.Objects[0]
		item.ID = fmt.Sprintf("s3://job/%s/docs/item%d.txt", testSourceID, i)
		item.Path = fmt.Sprintf("item%d.txt", i)
		items = append(items, item)
		doc, err := Normalize(testSourceID, item, []byte("retry budget\n"), Permissions{Public: true}, time.Now())
		require.NoError(t, err)
		key, err := RecordKey(testSourceID, item.ID)
		require.NoError(t, err)
		docs[key] = doc
	}
	writer, err := NewSyncWriterWithIdentity(reads, "sources", testSourceID, "", items, true)
	require.NoError(t, err)
	writer.TrackPublicationProofs()
	_, err = writer.Upsert(t.Context(), docs)
	require.NoError(t, err)
	require.Equal(t, 2, client.oversized)
	// Preflight and post-merge readiness open separate views. Each reuses
	// the first successful page’s view for its remaining IDs.
	require.Equal(t, []string{"", "", "snapshot-1", "snapshot-1", "", "", "snapshot-1", "snapshot-1"}, reads.snapshots)
	reads.snapshots = nil
	result, err := writer.Finish(t.Context())
	require.NoError(t, err)
	require.Equal(t, len(items), result.Skipped)
	// The initial range query proves absence. Even after shrinking the
	// first retained-ID page, the existence guard must reuse that proof.
	require.Equal(t, []string{"", "snapshot-1", "snapshot-1", "snapshot-1", "snapshot-1"}, reads.snapshots)
	resumed, err := NewSyncWriterWithIdentity(client, "sources", testSourceID, "", items, true)
	require.NoError(t, err)
	restored, err := resumed.RestorePublicationProofs(t.Context(), writer.PublicationProofs())
	require.NoError(t, err)
	require.True(t, restored)
	require.Equal(t, 4, client.oversized)
	require.Equal(t, 1, client.writes)
}

// A retained view belongs to a single verification pass. Changing the positive
// doc_id set does not require capturing the table again.
type proofReadClient struct {
	SyncClient
	snapshots []string
	firstView queryFreshness
	failNew   bool
	reply     string
}

func (c *proofReadClient) Query(ctx context.Context, table string, body []byte) ([]byte, error) {
	var req struct {
		Snapshot string `json:"remote_snapshot"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, err
	}
	c.snapshots = append(c.snapshots, req.Snapshot)
	if req.Snapshot == "" && c.failNew && len(c.snapshots) > 1 {
		return nil, &candidateBudgetError{&PublishHTTPError{Status: 422}}
	}
	raw, err := c.SyncClient.Query(ctx, table, body)
	if err == nil && len(c.snapshots) == 1 {
		_, c.firstView, err = decodeSyncPage(raw)
	}
	if err != nil || len(c.snapshots) == 1 || c.reply == "" {
		return raw, err
	}
	return []byte(strings.Replace(string(raw), `"remote_snapshot":"snapshot-1"`, c.reply, 1)), nil
}

func TestPublicationProofRetainedReadScope(t *testing.T) {
	runner, connector, _ := runnerFixture(t)
	var items []Item
	docs := map[string]Document{}
	for i := range 130 {
		item := connector.inventory.Objects[0]
		item.ID = fmt.Sprintf("s3://job/%s/docs/p-%d.txt", testSourceID, i)
		item.Path = fmt.Sprintf("p-%d.txt", i)
		items = append(items, item)
		key, err := RecordKey(testSourceID, item.ID)
		require.NoError(t, err)
		docs[key], err = Normalize(testSourceID, item, []byte("verified text"), Permissions{}, time.Now())
		require.NoError(t, err)
	}
	first, err := NewSyncWriterWithIdentity(runner.Publisher, "sources", testSourceID, "", items, true)
	require.NoError(t, err)
	first.TrackPublicationProofs()
	_, err = first.Upsert(t.Context(), docs)
	require.NoError(t, err)

	for _, tc := range []struct{ name, second string }{
		{"one available capture", ""},
		{"changed", `"remote_snapshot":"another"`},
		{"missing", `"live_read":false`},
		{"downgrade", `"live_read":true`},
		{"ambiguous", `"remote_snapshot":"snapshot-1","live_read":true`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &proofReadClient{SyncClient: runner.Publisher, failNew: tc.second == "", reply: tc.second}
			writer, err := NewSyncWriterWithIdentity(client, "sources", testSourceID, "", items, true)
			require.NoError(t, err)
			ok, err := writer.RestorePublicationProofs(t.Context(), first.PublicationProofs())
			if tc.second != "" {
				require.Error(t, err)
				require.NotContains(t, err.Error(), "snapshot-1")
				require.False(t, ok)
				require.Empty(t, writer.verified)
				require.Len(t, client.snapshots, 2)
				return
			}
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, []string{"", "snapshot-1", "snapshot-1"}, client.snapshots)
			// Even the same writer must open a fresh view on a new pass.
			client.snapshots = nil
			ok, err = writer.RestorePublicationProofs(t.Context(), first.PublicationProofs())
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, []string{"", "snapshot-1", "snapshot-1"}, client.snapshots)
		})
	}
}
