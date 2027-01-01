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
	var req ScopedMergeRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, err
	}
	if len(req.ScopedMerge.Records) > 0 || req.ScopedMerge.DeleteMissing {
		c.writes++
	}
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
	// A count and a primary probe do not create a retained read.
	// Existence checks can reuse a server-issued token within that pass.
	require.Equal(t, []string{"", "", "", "snapshot-1", "snapshot-1"}, reads.snapshots)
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
	ordered   int
	failNew   bool
	reply     string
}

func (c *proofReadClient) Query(ctx context.Context, table string, body []byte) ([]byte, error) {
	var req struct {
		Order    json.RawMessage `json:"order_by"`
		Snapshot string          `json:"remote_snapshot"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, err
	}
	if len(req.Order) > 0 {
		c.ordered++
	}
	c.snapshots = append(c.snapshots, req.Snapshot)
	if req.Snapshot == "" && c.failNew && len(c.snapshots) > 1 {
		return nil, &candidateBudgetError{&PublishHTTPError{Status: 422}}
	}
	raw, err := c.SyncClient.Query(ctx, table, body)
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

// The data plane only marks ordered pages as live or retained. A bounded
// doc_id query verifies positive matches by key, independent of hit order.
func TestUnorderedSyncIDPage(t *testing.T) {
	const complete = `"hits":{"total":{"value":2,"relation":"exact"},"hits":[{"_id":"b"},{"_id":"a"}]}`
	for _, tc := range []struct {
		name, fields string
		ok           bool
	}{
		{"reordered", complete, true},
		{"explicit live", `"live_read":true,` + complete, true},
		{"missing id", `"hits":{"total":{"value":1,"relation":"exact"},"hits":[{"_id":"b"}]}`, true},
		{"denied", `"live_read":false,` + complete, false},
		{"empty token", `"remote_snapshot":"",` + complete, false},
		{"ambiguous", `"remote_snapshot":"cut","live_read":true,` + complete, false},
		{"null live", `"remote_snapshot":"cut","live_read":null,` + complete, false},
		{"null snapshot", `"remote_snapshot":null,"live_read":true,` + complete, false},
		{"missing revision", `"freshness":{"caught_up":true,"target_revision":9},` + complete, false},
		{"impossible revision", `"consistency":{"read_revision":4},"freshness":{"target_revision":5,"caught_up":true},` + complete, false},
		{"empty shards", `"shard_reads":[],` + complete, false},
		{"failure", `"error":"private value",` + complete, false},
		{"partial", `"partial":true,` + complete, false},
		{"timeout", `"timed_out":true,` + complete, false},
		{"unknown total", `"hits":{"hits":[{"_id":"b"}]}`, false},
		{"truncated", `"hits":{"total":{"value":2,"relation":"exact"},"hits":[{"_id":"a"}]}`, false},
		{"lower bound", strings.Replace(complete, "exact", "gte", 1), false},
		{"live missing hits", `"live_read":true`, false},
		{"retained false empty", `"remote_snapshot":"cut","hits":{"total":{"value":2,"relation":"exact"},"hits":[]}`, false},
		{"absent hits", `"hits":{"total":{"value":0,"relation":"exact"}}`, false},
		{"absent count", `"hits":{"total":{"relation":"exact"},"hits":[]}`, false},
		{"duplicate", strings.Replace(complete, `"b"`, `"a"`, 1), false},
		{"foreign", strings.Replace(complete, `"b"`, `"c"`, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := idReadPages{ids: []string{"a", "b"}, limit: 64}
			keys, hits, err := p.next(t.Context(), func(_ context.Context, _ string, body []byte) ([]byte, error) {
				require.JSONEq(t, `{"query":{"doc_id":{"ids":["a","b"]}},"limit":2,"fields":["_id"]}`, string(body))
				return []byte(`{"responses":[{"status":200,` + tc.fields + `}]}`), nil
			}, "docs", []string{"_id"})
			if !tc.ok {
				require.Error(t, err)
				require.NotContains(t, err.Error(), "private value")
				require.Len(t, p.ids, 2)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []string{"a", "b"}, keys)
			require.Equal(t, "b", hits[0].ID)
			require.Empty(t, p.ids)
		})
	}
}

func TestUnorderedSyncIDPageCannotAuthorizeAbsenceOrReplaceAView(t *testing.T) {
	const ordinary = `{"responses":[{"status":200,"hits":{"total":{"value":0,"relation":"exact"},"hits":[]}}]}`
	const retained = `{"responses":[{"status":200,"remote_snapshot":"cut","hits":{"total":{"value":0,"relation":"exact"},"hits":[]}}]}`
	_, _, err := decodeSyncPage([]byte(ordinary))
	require.Error(t, err)
	for _, pair := range [][2]string{{ordinary, retained}, {retained, ordinary}} {
		p := idReadPages{ids: []string{"a", "b"}, limit: 1}
		for i, reply := range pair {
			_, _, err := p.next(t.Context(), func(_ context.Context, _ string, _ []byte) ([]byte, error) { return []byte(reply), nil }, "docs", []string{"_id"})
			if i == 0 {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		}
		require.Len(t, p.ids, 1)
	}
}

func TestCleanupRejectsIncompleteCountBeforePrimaryAccess(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		err  error
	}{
		{"denied", "", &PublishHTTPError{Status: http.StatusForbidden}},
		{"candidate budget", "", &candidateBudgetError{&PublishHTTPError{Status: http.StatusUnprocessableEntity}}},
		{"cancelled after count", emptySourceCount, nil},
		{"malformed", "{", nil},
		{"failed", strings.Replace(emptySourceCount, "200", "500", 1), nil},
		{"error envelope", strings.Replace(emptySourceCount, `"status"`, `"error":"read failed","status"`, 1), nil},
		{"partial", strings.Replace(emptySourceCount, `"status"`, `"partial":true,"status"`, 1), nil},
		{"timeout", strings.Replace(emptySourceCount, `"responses"`, `"timed_out":true,"responses"`, 1), nil},
		{"lower bound", strings.Replace(emptySourceCount, "exact", "gte", 1), nil},
		{"negative", strings.Replace(emptySourceCount, `"value":0`, `"value":-1`, 1), nil},
		{"missing total", `{"responses":[{"status":200,"hits":{"hits":[]}}]}`, nil},
		{"missing value", `{"responses":[{"status":200,"hits":{"total":{"relation":"exact"},"hits":[]}}]}`, nil},
		{"returned rows", strings.Replace(emptySourceCount, `"hits":[]`, `"hits":[{"_id":"foreign"}]`, 1), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			client := &scopedCleanupClient{t: t, primary: 1, countErr: tc.err, counts: []string{tc.body}}
			if tc.name == "cancelled after count" {
				client.cancel = cancel
			}
			writer, err := NewSyncWriter(client, "docs", testSourceID, nil, true)
			require.NoError(t, err)
			_, err = writer.Finish(ctx)
			require.Error(t, err)
			require.Equal(t, []string{"count"}, client.calls)
			require.Equal(t, 1, client.primary)
		})
	}
}

func TestCleanupRejectsInvalidPrimaryReceipts(t *testing.T) {
	for _, tc := range []struct {
		name  string
		field string
		value any
	}{
		{"pending", "status", "committed_pending"},
		{"repair required", "status", "committed_repair_required"},
		{"foreign range", "key_range", KeyRange{From: "other/", To: "other0"}},
		{"advanced cursor", "next_cursor", recordRange(testSourceID).To},
		{"failed row", "failed", []any{map[string]string{"id": "a"}}},
		{"missing failures", "failed", nil},
		{"missing upserts", "upserted", nil},
		{"missing skips", "skipped", nil},
		{"missing deletions", "deleted", nil},
		{"missing scanned", "keys_scanned", nil},
		{"negative scan", "keys_scanned", -1},
		{"unexpected write", "upserted", 1},
		{"unexpected deletion", "deleted", 1},
		{"unexpected retention", "skipped", 1},
		{"dry run", "deleted_ids", []string{"a"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &scopedCleanupClient{t: t, primary: 1, counts: []string{emptySourceCount}}
			client.alterReceipt = func(receipt map[string]any) {
				if tc.value == nil {
					delete(receipt, tc.field)
				} else {
					receipt[tc.field] = tc.value
				}
			}
			writer, err := NewSyncWriter(client, "docs", testSourceID, nil, true)
			require.NoError(t, err)
			_, err = writer.Finish(t.Context())
			require.Error(t, err)
			require.Equal(t, []string{"count", "check"}, client.calls)
			require.Equal(t, 1, client.primary)
		})
	}
}

func TestCleanupDoesNotReplayAfterDeleteOrVisibilityFailure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		err   error
		alter func(map[string]any)
	}{
		{"lost acknowledgement", context.DeadlineExceeded, nil},
		{"unaccounted keys", nil, func(r map[string]any) { r["keys_scanned"] = 2 }},
		{"inconsistent deletion", nil, func(r map[string]any) { r["deleted"] = 0 }},
		{"failed visibility", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &scopedCleanupClient{
				t: t, primary: 1, counts: []string{oneSourceCount, `{"responses":[{"status":503}]}`},
				mergeErr: tc.err, alterReceipt: tc.alter,
			}
			writer, err := NewSyncWriter(client, "docs", testSourceID, nil, true)
			require.NoError(t, err)
			_, err = writer.Finish(t.Context())
			require.Error(t, err)
			require.Zero(t, client.primary)
			_, err = writer.Finish(t.Context())
			require.Error(t, err)
			want := []string{"count", "delete"}
			if tc.err == nil && tc.alter == nil {
				want = append(want, "count")
			}
			require.Equal(t, want, client.calls)
		})
	}
}

// The first response predates an interrupted merge. Reject the old matching
// row, even if new writes keep the index one revision behind indefinitely.
func TestSourceVerificationRequiresOriginalObservedTarget(t *testing.T) {
	observation := func(read, target int) string {
		return fmt.Sprintf(`"consistency":{"mode":"published","read_revision":%d},"freshness":{"target_revision":%d,"caught_up":%t}`, read, target, read == target)
	}
	both := func(first, second string) string {
		return `"shard_reads":[{"group_id":1,` + first + `},{"group_id":9,` + second + `}]`
	}
	lag := observation(10, 11)
	advanced := observation(11, 12)
	other := observation(110, 110)
	for _, tc := range []struct {
		name    string
		replies []string
		fail    bool
	}{
		{"ordinary progression", []string{lag, advanced}, false},
		{"independent groups", []string{both(lag, other), both(advanced, other)}, false},
		{"missing group", []string{both(lag, other), `"shard_reads":[{"group_id":9,` + other + `}]`}, true},
		{"duplicate group", []string{strings.Replace(both(lag, other), `"group_id":9`, `"group_id":1`, 1)}, true},
		{"downgrade", []string{lag, ""}, true},
		{"retained stale", []string{`"remote_snapshot":"cut",` + lag}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := idReadPages{ids: []string{"a"}, limit: 1}
			calls := 0
			_, hits, err := p.next(t.Context(), func(_ context.Context, _ string, _ []byte) ([]byte, error) {
				require.Less(t, calls, len(tc.replies))
				proof := tc.replies[calls]
				if proof != "" {
					proof += ","
				}
				rows, count := "", 0
				if calls == 0 {
					rows, count = `{"_id":"a"}`, 1
				}
				calls++
				return []byte(fmt.Sprintf(`{"responses":[{"status":200,%s"hits":{"total":{"value":%d,"relation":"exact"},"hits":[%s]}}]}`, proof, count, rows)), nil
			}, "docs", []string{"_id"})
			require.Equal(t, len(tc.replies), calls)
			require.Empty(t, hits)
			if tc.fail {
				require.Error(t, err)
				require.Len(t, p.ids, 1)
			} else {
				require.NoError(t, err)
				require.Empty(t, p.ids)
			}
		})
	}
}

func TestSourceVerificationCancellationDoesNotRetryWrites(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p := idReadPages{ids: []string{"a"}, limit: 1}
	_, _, err := p.next(ctx, func(_ context.Context, _ string, _ []byte) ([]byte, error) {
		cancel()
		return []byte(`{"responses":[{"status":200,"hits":{"total":{"value":1,"relation":"eq"},"hits":[{"_id":"a"}]}}]}`), nil
	}, "docs", []string{"_id"})
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, p.ids, 1)
}

func TestSourceExpectedRowsRecoverOnlyMissingLiveKeys(t *testing.T) {
	for _, tc := range []struct {
		name, marker string
		recovered    bool
	}{
		{"ordinary", "", true}, {"live", `"live_read":true,`, true}, {"retained", `"remote_snapshot":"cut",`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := idReadPages{ids: []string{"a", "b", "c"}, limit: 3}
			calls := 0
			keys, hits, err := p.nextExpected(t.Context(), func(_ context.Context, table string, body []byte) ([]byte, error) {
				require.Equal(t, "docs", table)
				calls++
				if calls == 1 {
					return []byte(`{"responses":[{"status":200,` + tc.marker + `"hits":{"total":{"value":2,"relation":"eq"},"hits":[{"_id":"c"},{"_id":"a"}]}}]}`), nil
				}
				require.JSONEq(t, `{"query":{"doc_id":{"ids":["b"]}},"fields":["_id"],"limit":1}`, string(body))
				return []byte(`{"responses":[{"status":200,` + tc.marker + `"hits":{"total":{"value":1,"relation":"exact"},"hits":[{"_id":"b"}]}}]}`), nil
			}, "docs", []string{"_id"})
			require.NoError(t, err)
			require.Equal(t, []string{"a", "b", "c"}, keys)
			if tc.recovered {
				require.Equal(t, 2, calls)
				require.Len(t, hits, 3)
				require.Equal(t, "b", hits[2].ID)
			} else {
				require.Equal(t, 1, calls)
				require.Len(t, hits, 2)
			}
		})
	}
}
