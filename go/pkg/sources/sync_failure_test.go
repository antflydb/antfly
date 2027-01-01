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
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSyncFailurePreservesPublisherRetryDecision(t *testing.T) {
	for _, tc := range []struct {
		status    int
		retryable bool
		code      string
	}{
		{500, false, "operation_failed"},
		{429, false, "provider_rate_limited"},
		{503, true, "operation_failed"},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Retry-After", "60")
				w.WriteHeader(tc.status)
				fmt.Fprintf(w, `{"message":"private error","retryable":%t}`, tc.retryable)
			}))
			defer server.Close()
			store := CatalogStore{Client: &Publisher{Endpoint: server.URL}}
			_, err := store.Read(t.Context(), []string{testSourceID})
			require.Error(t, err)
			require.NotContains(t, err.Error(), "private")
			require.Equal(t, int32(1), calls.Load())
			want := &SyncFailure{Phase: "catalog", Code: tc.code, Retryable: tc.retryable}
			require.Equal(t, want, describeSyncFailure(err))

			wrapped := &sourceSyncError{sourceID: testSourceID, phase: "verify", cause: fmt.Errorf("lookup: %w", err)}
			want.SourceID, want.Phase = testSourceID, "verify"
			require.Equal(t, want, describeSyncFailure(fmt.Errorf("sync: %w", wrapped)))
		})
	}
}

func TestSyncFailureUsesPrimarySourceDecision(t *testing.T) {
	primary := &sourceSyncError{sourceID: testSourceID, phase: "verify", cause: &PublishHTTPError{Status: 503}}
	secondary := &permanentQueryError{&PublishHTTPError{Status: 500}}
	require.True(t, describeSyncFailure(errors.Join(primary, secondary)).Retryable)
}
