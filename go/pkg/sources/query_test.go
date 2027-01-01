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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSyncGateAcceptsOnlyAnExplicitReadSource(t *testing.T) {
	hits := `"hits":{"hits":[{"_id":"a"}]}`
	for name, tc := range map[string]struct {
		body string
		ok   bool
	}{
		"retained snapshot": {`{"responses":[{"status":200,"remote_snapshot":"token",` + hits + `}]}`, true},
		"live read":         {`{"responses":[{"status":200,"live_read":true,` + hits + `}]}`, true},
		"ambiguous":         {`{"responses":[{"status":200,"remote_snapshot":"token","live_read":true,` + hits + `}]}`, false},
		"neither":           {`{"responses":[{"status":200,` + hits + `}]}`, false},
		"live read denied":  {`{"responses":[{"status":200,"live_read":false,` + hits + `}]}`, false},
		"failed live read":  {`{"responses":[{"status":500,"live_read":true,` + hits + `}]}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := decodeSyncHits([]byte(tc.body))
			if !tc.ok {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Len(t, got, 1)
		})
	}
}

// The primary can contain records missing from the index, or the index can
// still expose a deletion. Keep these observations independent.
const (
	emptySourceCount = `{"responses":[{"status":200,"hits":{"total":{"value":0,"relation":"exact"},"hits":[]}}]}`
	oneSourceCount   = `{"responses":[{"status":200,"hits":{"total":{"value":1,"relation":"exact"},"hits":[]}}]}`
)

type scopedCleanupClient struct {
	t            *testing.T
	primary      int
	counts       []string
	calls        []string
	countErr     error
	mergeErr     error
	cancel       context.CancelFunc
	alterReceipt func(map[string]any)
}

func (c *scopedCleanupClient) Query(_ context.Context, table string, body []byte) ([]byte, error) {
	c.t.Helper()
	require.Equal(c.t, "docs", table)
	require.JSONEq(c.t, `{"filter_prefix":"`+RecordPrefix(testSourceID)+`","query":{"match_all":{}},"limit":1,"count":true,"fields":["_id"]}`, string(body))
	c.calls = append(c.calls, "count")
	if c.countErr != nil {
		return nil, c.countErr
	}
	require.NotEmpty(c.t, c.counts, "unexpected additional count")
	reply := c.counts[0]
	c.counts = c.counts[1:]
	if c.cancel != nil {
		c.cancel()
	}
	return []byte(reply), nil
}

func (c *scopedCleanupClient) Merge(_ context.Context, table string, body []byte) ([]byte, error) {
	c.t.Helper()
	require.Equal(c.t, "docs", table)
	var request ScopedMergeRequest
	require.NoError(c.t, json.Unmarshal(body, &request))
	page := request.ScopedMerge
	bounds := KeyRange{From: "source://job/" + testSourceID + "/records/", To: "source://job/" + testSourceID + "/records0"}
	require.Equal(c.t, bounds, page.KeyRange)
	require.Equal(c.t, bounds.From, page.LastMergedID)
	require.Equal(c.t, "write", page.SyncLevel)
	require.Equal(c.t, map[string]any{}, page.Records)
	require.Empty(c.t, page.RetainIDs)

	scanned, deleted := c.primary, 0
	if page.DeleteMissing {
		c.calls = append(c.calls, "delete")
		deleted, c.primary = c.primary, 0
	} else {
		c.calls = append(c.calls, "check")
	}
	if c.mergeErr != nil {
		return nil, c.mergeErr
	}
	raw, err := json.Marshal(MergeResult{
		Status: "success", Deleted: deleted, KeysScanned: scanned,
		Failed: []json.RawMessage{}, NextCursor: bounds.From, KeyRange: bounds,
	})
	if err != nil || c.alterReceipt == nil {
		return raw, err
	}
	var receipt map[string]any
	require.NoError(c.t, json.Unmarshal(raw, &receipt))
	c.alterReceipt(receipt)
	return json.Marshal(receipt)
}

func (c *scopedCleanupClient) Batch(context.Context, string, map[string]any, []string) error {
	c.t.Fatal("cleanup must use bounded scoped merge")
	return nil
}

func TestLiteEmptyInventoryReconcilesRowsPendingIndexing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		primary int
		counts  []string
		want    []string
	}{
		{"clean", 0, []string{emptySourceCount}, []string{"count", "check"}},
		{"insert pending", 1, []string{emptySourceCount, emptySourceCount}, []string{"count", "check", "delete", "count"}},
		{"indexed row", 1, []string{oneSourceCount, emptySourceCount}, []string{"count", "delete", "count"}},
		{"deletion pending", 0, []string{oneSourceCount, oneSourceCount, emptySourceCount}, []string{"count", "delete", "count", "count"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &scopedCleanupClient{t: t, primary: tc.primary, counts: tc.counts}
			writer, err := NewSyncWriter(client, "docs", testSourceID, nil, true)
			require.NoError(t, err)
			result, err := writer.Finish(t.Context())
			require.NoError(t, err)
			require.Equal(t, "success", result.Status)
			require.Equal(t, tc.primary, result.Deleted)
			require.Zero(t, client.primary)
			_, err = writer.Finish(t.Context())
			require.Error(t, err)
			require.Equal(t, tc.want, client.calls)
		})
	}
}
