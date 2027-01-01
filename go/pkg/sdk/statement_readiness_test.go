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
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

func tableReadinessClient(t *testing.T, handle http.HandlerFunc) *AntflyClient {
	t.Helper()
	// A single admission slot makes a POST held across the GET observable.
	owner, err := NewBoundedHTTPClient(admissionDoerFunc(func(r *http.Request) (*http.Response, error) {
		if r.Body != nil {
			defer r.Body.Close()
		}
		if r.URL.Path != "/db/v1/tables/events" {
			t.Fatal(r.URL.Path)
		}
		w := httptest.NewRecorder()
		handle(w, r)
		return w.Result(), nil
	}), &RequestAdmissionConfig{MaxConcurrentRequests: 1})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewAntflyClientWithOptions("http://antfly.test", oapi.WithHTTPClient(owner))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

const (
	readinessPending = `{"name":"events","table_id":"8","statement_ready":false,"shards":{"1":{}}}`
	readinessReady   = `{"name":"events","table_id":"8","statement_ready":true,"shards":{"1":{}}}`
	readinessLite    = `{"name":"events","table_id":"8","shards":{"1":{}}}`
)

func TestCreateTableObservation(t *testing.T) {
	const pending = `{"status":"committed_visibility_pending"}`
	const fk = `{"code":"fk_initial_create_publication","state":"pending","table_id":"8"}`
	const replaced = `{"name":"events","table_id":"9","statement_ready":true,"shards":{"1":{}}}`
	for _, tc := range []struct {
		name, receipt string
		reads         []string
		wantError     string
	}{
		{"pending", pending, []string{readinessPending, readinessReady}, ""},
		{"legacy repair", `{"status":"committed_repair_required"}`, []string{readinessLite}, ""},
		{"publication", fk, []string{readinessReady}, ""},
		{"publication replaced", fk, []string{replaced}, "changed identity"},
		{"replaced", pending, []string{readinessPending, replaced}, "changed identity"},
		{"missing marker", pending, []string{readinessPending, readinessLite}, "lost"},
		{"superseded", `{"status":"committed_superseded"}`, nil, "committed_superseded"},
		{"repair unavailable", `{"status":"committed_repair_unavailable"}`, nil, "committed_repair_unavailable"},
		{"unknown", `{"status":"other"}`, nil, "unconfirmed"},
		{"malformed", pending + "{}", nil, "invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				client := tableReadinessClient(t, func(w http.ResponseWriter, r *http.Request) {
					calls++
					if calls == 1 && r.Method == http.MethodPost {
						w.WriteHeader(http.StatusAccepted)
						_, _ = io.WriteString(w, tc.receipt)
					} else if calls >= 2 && calls-2 < len(tc.reads) && r.Method == http.MethodGet {
						_, _ = io.WriteString(w, tc.reads[calls-2])
					} else {
						t.Fatalf("unexpected request %d: %s", calls, r.Method)
					}
				})
				err := client.CreateTable(t.Context(), "events", CreateTableRequest{})
				if (err == nil) != (tc.wantError == "") || (err != nil && !strings.Contains(err.Error(), tc.wantError)) {
					t.Fatalf("expected %q, got %v", tc.wantError, err)
				}
				if calls != len(tc.reads)+1 {
					t.Fatalf("got %d requests, want %d", calls, len(tc.reads)+1)
				}
			})
		})
	}
}

func TestWaitForTableStatementReadiness(t *testing.T) {
	for _, tc := range []struct {
		name           string
		pending, ready string
		wantReads      int
	}{
		{"legacy election", readinessLite, readinessLite, 6},
		{"activation beyond election", readinessPending, readinessReady, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reads := 0
				client := tableReadinessClient(t, func(w http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodGet {
						t.Fatal(r.Method)
					}
					reads++
					if reads < tc.wantReads {
						_, _ = io.WriteString(w, tc.pending)
					} else {
						_, _ = io.WriteString(w, tc.ready)
					}
				})
				err := client.WaitForTable(t.Context(), "events", 5*time.Second)
				if err != nil || reads != tc.wantReads {
					t.Fatal(reads, err)
				}
			})
		})
	}
}

func TestCreateTableObservationRespectsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		posts, gets := 0, 0
		client := tableReadinessClient(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				posts++
				w.WriteHeader(http.StatusAccepted)
				_, _ = io.WriteString(w, `{"status":"committed_visibility_pending"}`)
				return
			}
			gets++
			<-r.Context().Done()
			_, _ = io.WriteString(w, readinessReady)
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := client.CreateTable(ctx, "events", CreateTableRequest{})
		if !errors.Is(err, context.DeadlineExceeded) || posts != 1 || gets != 1 {
			t.Fatal(posts, gets, err)
		}
	})
}
