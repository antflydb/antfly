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
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPublisherRetriesOnlyExplicitPrecommitBatchRejections(t *testing.T) {
	const rejected = `{"code":"transaction_precommit_read_unavailable","retryable":true,"retry_after_ms":1}`
	const batch = "/tables/catalog/batch"
	for _, tc := range []struct {
		name, path, body  string
		status, wantCalls int
		success           bool
	}{
		{"new leader", batch, rejected, 503, 2, true},
		{"still unavailable", batch, rejected, 503, 3, false},
		{"generic unavailable", batch, "", 503, 1, false},
		{"unknown decision", batch, `{"code":"transaction_outcome_unknown","retryable":true}`, 503, 1, false},
		{"retry disabled", batch, `{"code":"transaction_precommit_read_unavailable","retryable":false}`, 503, 1, false},
		{"admitted", batch, `{"code":"transaction_precommit_read_unavailable","retryable":true,"transaction_id":"opaque"}`, 503, 1, false},
		{"pending", batch, `{"code":"transaction_precommit_read_unavailable","retryable":true,"status":"committed_pending"}`, 503, 1, false},
		{"duplicate", batch, `{"code":"transaction_outcome_unknown","code":"transaction_precommit_read_unavailable","retryable":true}`, 503, 1, false},
		{"trailer", batch, rejected + "{}", 503, 1, false},
		{"wrong status", batch, rejected, 500, 1, false},
		{"wrong operation", "/tables/catalog/merge", rejected, 503, 1, false},
		{"truncated", batch, rejected[:len(rejected)-1], 503, 1, false},
		{"oversized", batch, rejected + strings.Repeat(" ", 4096), 503, 1, false},
		{"lost reply", batch, "", 0, 1, false},
		{"deadline", batch, rejected, 503, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			p := &Publisher{Endpoint: "http://127.0.0.1:8080", Client: &http.Client{Transport: collaborationTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				defer r.Body.Close()
				data, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				require.Equal(t, `{"inserts":{"one":1}}`, string(data))
				if tc.status == 0 {
					return nil, io.ErrUnexpectedEOF
				}
				status, body := tc.status, tc.body
				if tc.success && calls == 2 {
					status, body = 200, "{}"
				}
				return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}}
			ctx := t.Context()
			if tc.name == "deadline" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 50*time.Millisecond)
				defer cancel()
			}
			_, err := p.call(ctx, "POST", tc.path, map[string]any{"inserts": map[string]int{"one": 1}})
			if tc.success {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			require.Equal(t, tc.wantCalls, calls)
		})
	}
}

func TestPublisherPendingIsNeitherVisibilityNorRecordFailure(t *testing.T) {
	for _, tc := range []struct {
		body    string
		pending bool
	}{
		{`{"status":"committed_pending","inserted":1}`, true},
		{`{"status":"committed_pending","failed":[{"id":"one"}]}`, false},
		{`{"status":"committed_pending","errors":{"one":"invalid"}}`, false},
	} {
		calls := 0
		p := &Publisher{Endpoint: "http://127.0.0.1:8080", Client: &http.Client{Transport: collaborationTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			r.Body.Close()
			return &http.Response{StatusCode: 202, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
		})}}
		err := p.Batch(t.Context(), "docs", map[string]any{"one": 1}, nil)
		require.Error(t, err)
		if tc.pending {
			require.ErrorIs(t, err, ErrBatchCommittedPending)
		} else {
			require.NotErrorIs(t, err, ErrBatchCommittedPending)
		}
		require.Equal(t, 1, calls)
	}
}
