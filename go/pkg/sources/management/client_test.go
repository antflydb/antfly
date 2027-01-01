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

package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientKeepsExplicitMountAndDoesNotRetryOrFollowRedirects(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Header.Get("Authorization") != "Bearer management-token" || r.Header.Get("Idempotency-Key") != "submission-1" {
			t.Error("missing management authorization or idempotency key")
		}
		if r.URL.Path != "/tenant/instance/sources/v1/sources/source/runs" {
			t.Errorf("lost explicit mount: %s", r.URL.Path)
		}
		w.Header().Set("Location", "https://other.example/private")
		w.WriteHeader(302)
	}))
	defer server.Close()
	client, err := NewClient(server.URL+"/tenant/instance/sources/v1", "management-token")
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.StartRun(context.Background(), "source", "submission-1", RunInput{})
	var failure *HTTPError
	if !errors.As(err, &failure) || failure.Status != 302 {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls != 1 {
		t.Fatalf("mutation retried %d times", calls)
	}
}

func TestRankedClientToleratesBadAdvisories(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"partial":true,"truncated":false,"hits":[{"source_id":"healthy","title":"Item","item_id":"item"}],"outcomes":[
			{"source_id":"healthy","observed_at":42,"status":"ok","retry_after":19},
			{"source_id":"busy","observed_at":42,"status":"throttled","retry_after":86400},
			{"source_id":"invalid","observed_at":42,"status":"unavailable","retry_after":"12"},
			{"source_id":"float","observed_at":42,"status":"throttled","retry_after":3.1},
			{"source_id":"over","observed_at":42,"status":"unavailable","retry_after":86401},
			{"source_id":"revoked","observed_at":42,"status":"access_changed","retry_after":19},
			{"source_id":"missing","observed_at":42,"status":"unavailable"},
			{"source_id":"cooling","observed_at":42,"status":"unavailable","retry_after":8},
			{"source_id":"ambiguous","observed_at":42,"status":"throttled","retry_after":86401,"retry_after":7}
		]}`)
	}))
	defer server.Close()
	c, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	result, err := c.RankedSearch(t.Context(), RankedRequest{Sources: []string{"healthy", "busy", "invalid", "float", "over", "revoked", "missing", "cooling", "ambiguous"}})
	if err != nil || !result.Partial || len(result.Hits) != 1 || result.Hits[0].ItemId != "item" || len(result.Outcomes) != 9 {
		t.Fatalf("lost useful ranked result: %#v, %v", result, err)
	}
	for i, want := range []int{0, 86400, 0, 0, 0, 0, 0, 8, 0} {
		if got := result.Outcomes[i].RetryAfter; got != want {
			t.Errorf("item %d: got %d, want %d", i, got, want)
		}
	}
}

type throttledService struct {
	Backend
	RankedService
	calls atomic.Int32
}

func (b *throttledService) Federation() RankedService { return b }
func (b *throttledService) RankedSearch(context.Context, RankedRequest) (RankedResponse, error) {
	b.calls.Add(1)
	return RankedResponse{Outcomes: []RankedOutcome{{SourceId: "files", Status: "throttled", RetryAfter: 7}}}, Failure(http.StatusTooManyRequests, "throttled")
}

func TestRankedClientFailureRoundTrip(t *testing.T) {
	b := &throttledService{}
	server := httptest.NewServer(Handler(b))
	defer server.Close()
	c, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	for i, sources := range [][]string{{"files"}, {"files", "other"}} {
		result, err := c.RankedSearch(t.Context(), RankedRequest{Sources: sources})
		var detail *RankedHTTPError
		var status *HTTPError
		if !errors.As(err, &detail) || !errors.As(err, &status) || status.Status != 429 || status.Code != "throttled" || detail.RequestID == "" || len(result.Hits) != 0 {
			t.Fatalf("did not preserve failure %v: %#v", err, detail)
		}
		if got, want := detail.RetryAfter, []int{7, 0}[i]; got != want {
			t.Errorf("retry %d, want %d", got, want)
		}
	}
	if b.calls.Load() != 2 {
		t.Fatalf("unexpected replay: %d requests", b.calls.Load())
	}
}

func TestRankedClientErrorAdvisories(t *testing.T) {
	const id = "ed429a9c-63aa-4b03-acc2-b99e1f3c0ef7"
	for _, test := range []struct {
		name       string
		status     int
		hints, ids []string
		want       int
		wantID     string
	}{
		{"stall", 503, []string{"7"}, []string{id}, 7, id},
		{"large", 429, []string{"86400"}, []string{id}, 86400, id},
		{"duplicate", 429, []string{"1", "1"}, []string{id, id}, 0, ""},
		{"outside bound", 503, []string{"86401"}, []string{"bad id"}, 0, ""},
		{"permanent", 403, []string{"9"}, []string{id}, 0, id},
		{"unversioned", 429, []string{"7"}, []string{id}, 7, id},
		{"wrong version", 503, []string{"7"}, []string{id}, 7, id},
		{"wrapped id", 429, []string{"7"}, []string{"x" + id + "y"}, 7, ""},
		{"not a code", 503, []string{"7"}, []string{id}, 7, id},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				for _, v := range test.hints {
					w.Header().Add("Retry-After", v)
				}
				for _, v := range test.ids {
					w.Header().Add("X-Request-ID", v)
				}
				w.WriteHeader(test.status)
				switch test.name {
				case "unversioned":
					_, _ = io.WriteString(w, `{"code":"private"}`)
				case "wrong version":
					_, _ = io.WriteString(w, `{"version":2,"code":"private"}`)
				case "not a code":
					_, _ = io.WriteString(w, `{"version":1,"code":"upstream details\nprivate"}`)
				case "stall":
					w.(http.Flusher).Flush()
					<-r.Context().Done()
				case "large":
					_, _ = io.WriteString(w, `{"code":"private"}`+strings.Repeat(" ", MaxResponseBytes))
				default:
					_, _ = io.WriteString(w, `{"code":"private"}garbage`)
				}
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			c, err := NewClient(server.URL, "token")
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.RankedCatalog(ctx, 10, "")
			var f *RankedHTTPError
			if !errors.As(err, &f) || f.Status != test.status || f.RetryAfter != test.want || f.RequestID != test.wantID || f.Error() != "request_failed" || calls.Load() != 1 || ctx.Err() != nil {
				t.Fatalf("unexpected failure: %#v, err %v, requests %d, context %v", f, err, calls.Load(), ctx.Err())
			}
		})
	}
}

func TestRankedClientDiscardsMalformedResults(t *testing.T) {
	const hits = `"hits":[{"source_id":"files","item_id":"item","title":"hit"}]`
	const ok = `"outcomes":[{"source_id":"files","status":"ok","observed_at":1}]`
	const flags = `"partial":false,"truncated":false`
	for _, raw := range []string{
		`null`, `{}`,
		`{` + hits + `,` + flags + `,"outcomes":[{"source_id":"files","status":"throttled","status":"ok","observed_at":1}]}`,
		`{` + hits + `,` + flags + `,"outcomes":[{"source_id":"files","status":"ok","observed_at":1,"consistency":"published","freshness":{"read_revision":3},"freshness":{"target_revision":4,"caught_up":false}}]}`,
		`{` + hits + `,` + flags + `,"outcomes":[{"source_id":"files","retry_after":1,"retry_after":2,"observed_at":1,"status":"throttled","statu\u0073":"ok"}]}`,
		`{` + hits + `,` + flags + `,"outcomes":[{"source_id":"files","status":"ok","observed_at":1,"retry_after":1,"retry_after":2}],"partial":false}`,
		`{` + hits + `,` + flags + `,` + ok + `,"hits":[]}`,
		`{` + hits + `}`,
		`{` + hits + `,` + ok + `,` + flags + `}{}`,
		`{` + hits + `,` + ok + `,"partial":false}`,
		`{` + hits + `,` + ok + `,"truncated":false}`,
		`{` + hits + `,` + ok + `,"partial":true,"truncated":false}`,
		`{` + hits + `,` + flags + `,"outcomes":[{"source_id":"files","status":false}]}`,
		`{` + hits + `,` + flags + `,"outcomes":[{"source_id":"different","status":"ok","observed_at":1}]}`,
		`{` + hits + `,"partial":true,"truncated":false,"outcomes":[{"source_id":"files","status":"access_changed","observed_at":1}]}`,
		`{"hits":null,` + ok + `,` + flags + `}`,
		`{"hits":[],"partial":true,"truncated":false,"outcomes":[{"source_id":"files","status":"throttled","observed_at":1}]}`,
		`{"hits":[{"source_id":"files","item_id":"item"}],` + ok + `,` + flags + `}`,
		`{"hits":[{"source_id":"files","item_id":"item","title":null}],` + ok + `,` + flags + `}`,
		`{"hits":[{"source_id":"other","item_id":"item","title":"hit"}],` + ok + `,` + flags + `}`,
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, raw) }))
		c, err := NewClient(server.URL, "token")
		if err != nil {
			t.Fatal(err)
		}
		out, err := c.RankedSearch(t.Context(), RankedRequest{Sources: []string{"files"}})
		server.Close()
		if err == nil || out.Hits != nil {
			t.Errorf("returned results from malformed envelope %q", raw)
		}
	}
}

func TestRankedClientEnforcesSnapshotForSuccessfulSources(t *testing.T) {
	for _, consistency := range []string{"", "live_read", "unretained", "published", "retained_snapshot"} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprintf(w, `{"hits":[{"source_id":"a","item_id":"i","title":"hit"}],"partial":true,"truncated":false,
			"outcomes":[{"source_id":"a","status":"ok","observed_at":1,"consistency":%q,"freshness":{"read_revision":1,"target_revision":1,"caught_up":true}},
			{"source_id":"b","status":"unavailable","observed_at":1,"retry_after":7}]}`, consistency)
		}))
		c, err := NewClient(server.URL, "token")
		if err != nil {
			t.Fatal(err)
		}
		result, err := c.RankedSearch(t.Context(), RankedRequest{Sources: []string{"a", "b"}, RequireSnapshot: true})
		server.Close()
		if consistency == "retained_snapshot" {
			if err != nil || !result.Partial || len(result.Hits) != 1 || result.Outcomes[1].RetryAfter != 7 {
				t.Errorf("lost valid partial snapshot: %+v, %v", result, err)
			}
		} else if err == nil || result.Hits != nil {
			t.Errorf("accepted weaker read %q", consistency)
		}
	}
}

func TestRankedClientRequiresConsistentPublishedObservations(t *testing.T) {
	const current = `"read_revision":0,"target_revision":0,"caught_up":true`
	const behind = `"read_revision":3,"target_revision":4,"caught_up":false`
	const group = `{"group_id":1,` + behind + `}`
	for _, tc := range []struct {
		observed string
		valid    bool
	}{
		{``, false},
		{`,"freshness":{` + current + `}`, true},
		{`,"freshness":{` + behind + `}`, true},
		{`,"shard_freshness":[` + group + `,{"group_id":2,` + current + `}]`, true},
		{`,"freshness":{"read_revision":3,"target_revision":4}`, false},
		{`,"freshness":{"read_revision":3,"target_revision":4,"caught_up":true}`, false},
		{`,"freshness":{"read_revision":4,"target_revision":3,"caught_up":false}`, false},
		{`,"freshness":` + group, false},
		{`,"shard_freshness":[{"group_id":0,` + current + `}]`, false},
		{`,"shard_freshness":[` + group + `,` + group + `]`, false},
		{`,"freshness":{` + current + `},"shard_freshness":[` + group + `]`, false},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprintf(w, `{"hits":[{"source_id":"s","item_id":"a","title":"hit"}],"outcomes":[{"source_id":"s","status":"ok","observed_at":1,"consistency":"published"%s}],"partial":false,"truncated":false}`, tc.observed)
		}))
		c, err := NewClient(server.URL, "token")
		if err != nil {
			t.Fatal(err)
		}
		out, err := c.RankedSearch(t.Context(), RankedRequest{Sources: []string{"s"}})
		server.Close()
		if (err == nil) != tc.valid || !tc.valid && out.Hits != nil {
			t.Errorf("observation %q valid=%t got err=%v", tc.observed, tc.valid, err)
		}
		if tc.valid {
			o := out.Outcomes[0]
			if o.Freshness == nil && (len(o.ShardFreshness) != 2 || o.ShardFreshness[0].GroupId != 1 || o.ShardFreshness[0].CaughtUp || !o.ShardFreshness[1].CaughtUp) {
				t.Errorf("lost observations %+v", o)
			}
		}
	}
}

func TestRankedClientValidatesDecisionAndAnswerBoundaries(t *testing.T) {
	const hit = `[{"source_id":"a","item_id":"1","title":"hit","probability":0.8}]`
	const unscored = `[{"source_id":"a","item_id":"1","title":"hit"}]`
	const healthy = `[{"source_id":"a","status":"ok","observed_at":1}]`
	const mixed = `[{"source_id":"a","status":"ok","observed_at":1},{"source_id":"b","status":"throttled","observed_at":1}]`
	for _, tc := range []struct {
		task, status, answer, hits, outcomes string
		valid                                bool
	}{
		{"answer", "generated", "answer [1]", hit, healthy, true},
		{"answer", "generation_unavailable", "", hit, mixed, true},
		{"answer", "decision_unavailable", "", unscored, healthy, true},
		{"answer", "insufficient_evidence", "", "[]", healthy, true},
		{"ask", "", "", hit, healthy, true},
		{"", "", "", unscored, healthy, true},
		{"answer", "generated", "", hit, mixed, false},
		{"answer", "generated", "answer [1]", hit, mixed, false},
		{"answer", "generated", "answer", "[]", healthy, false},
		{"answer", "generated", "answer", unscored, healthy, false},
		{"answer", "insufficient_evidence", "", hit, healthy, false},
		{"answer", "decision_unavailable", "answer", hit, healthy, false},
		{"answer", "unknown", "", hit, healthy, false},
		{"ask", "generated", "answer", hit, healthy, false},
		{"ask", "", "", unscored, healthy, false},
		{"", "", "answer", unscored, healthy, false},
	} {
		r := RankedRequest{Task: tc.task, Sources: []string{"a"}}
		if tc.outcomes == mixed {
			r.Sources = append(r.Sources, "b")
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprintf(w, `{"answer_status":%q,"answer":%q,"hits":%s,"outcomes":%s,"partial":%t,"truncated":false}`, tc.status, tc.answer, tc.hits, tc.outcomes, tc.outcomes == mixed)
		}))
		c, err := NewClient(server.URL, "token")
		if err != nil {
			t.Fatal(err)
		}
		out, err := c.RankedSearch(t.Context(), r)
		server.Close()
		if (err == nil) != tc.valid || !tc.valid && (out.Hits != nil || out.Answer != "") {
			t.Errorf("task=%q status=%q partial=%t valid=%t got err=%v", tc.task, tc.status, tc.outcomes == mixed, tc.valid, err)
		}
	}
}

func TestRankedClientEnforcesRequestedWindow(t *testing.T) {
	const hit = `{"source_id":"a","item_id":"1","title":"hit"}`
	for _, test := range []struct{ limit, count int }{{0, 11}, {1, 2}} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprintf(w, `{"hits":[%s],"outcomes":[{"source_id":"a","status":"ok","observed_at":1}],"partial":false,"truncated":false}`,
				strings.Repeat(hit+",", test.count-1)+hit)
		}))
		c, err := NewClient(server.URL, "token")
		if err != nil {
			t.Fatal(err)
		}
		out, err := c.RankedSearch(t.Context(), RankedRequest{Sources: []string{"a"}, Limit: test.limit})
		server.Close()
		if err == nil || out.Hits != nil {
			t.Errorf("accepted %d hits for limit %d", test.count, test.limit)
		}
	}
}

func TestRankedClientMatchesOutcomesByIdentity(t *testing.T) {
	const busy = `{"source_id":"b","status":"throttled","observed_at":1,"retry_after":7}`
	const healthy = `{"source_id":"a","status":"ok","observed_at":1}`
	for _, hits := range []string{`[]`, `[{"source_id":"a","item_id":"1","title":""}]`} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprintf(w, `{"hits":%s,"outcomes":[%s,%s],"partial":true,"truncated":false}`, hits, busy, healthy)
		}))
		c, err := NewClient(server.URL, "token")
		if err != nil {
			t.Fatal(err)
		}
		out, err := c.RankedSearch(t.Context(), RankedRequest{Sources: []string{"a", "b"}})
		if err != nil || !out.Partial || len(out.Outcomes) != 2 || out.Outcomes[0].SourceId != "a" || out.Outcomes[1].RetryAfter != 7 || out.Hits == nil {
			t.Errorf("lost source identity: %#v, %v", out, err)
		}
		for _, sources := range [][]string{{"a", "a"}, {"b", "b"}, {"a", "c"}} {
			if _, err := c.RankedSearch(t.Context(), RankedRequest{Sources: sources}); err == nil {
				t.Errorf("accepted mismatched selection %v", sources)
			}
		}
		server.Close()
	}
}

func TestRankedCatalogEmptyLabelsArePresent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"revision":"r","data":[{"id":"a","name":"Files","mode":"indexed","status":"","provider":"fs"},
			{"id":"b","name":"Chat","mode":"live","status":"connected","provider":""}]}`)
	}))
	defer server.Close()
	c, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.RankedCatalog(t.Context(), 10, "")
	if err != nil || len(out.Data) != 2 || out.Data[0].Provider != "fs" || out.Data[1].Status != "connected" {
		t.Errorf("lost catalog with explicit empty labels: %+v, %v", out, err)
	}
}

func TestRankedCatalogMissingPage(t *testing.T) {
	for _, raw := range []string{
		`{"revision":"r","data":[{"id":"a","name":"A","mode":"indexed","status":""}]}`,
		`{"revision":"r","data":[{"id":"a","name":"A","mode":"indexed","provider":""}]}`,
		`{"revision":"r","data":[{"id":"a","name":"A","mode":"indexed","provider":null,"status":"ok"}]}`,
		`{"revision":"r","data":[{"id":"a","id":"b","name":"A","mode":"indexed","provider":"fs","status":"ok"}]}`,
		`null`, `{}`, `{"revision":"r"}`, `{"data":[]}`,
		`{"revision":"r","data":null}`,
		`{"revision":"r","data":[null]}`,
		`{"revision":"r","data":[{"id":"a"}]}`,
		`{"revision":"r","data":[]}{}`,
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, raw) }))
		c, err := NewClient(server.URL, "token")
		if err != nil {
			t.Fatal(err)
		}
		out, err := c.RankedCatalog(t.Context(), 10, "")
		server.Close()
		if err == nil || out.Revision != "" {
			t.Errorf("returned malformed catalog %q", raw)
		}
	}
}

func TestClientRejectsIncompleteRankedResponses(t *testing.T) {
	for _, status := range []int{http.StatusAccepted, http.StatusPartialContent} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
				_, _ = io.WriteString(w, `{"revision":"partial","hits":[{"item_id":"partial"}]}`)
			}))
			defer server.Close()
			client, err := NewClient(server.URL+"/sources/v1", "token")
			if err != nil {
				t.Fatal(err)
			}
			if catalog, err := client.RankedCatalog(t.Context(), 10, ""); err == nil || catalog.Revision != "" {
				t.Errorf("accepted incomplete catalog: %#v, %v", catalog, err)
			}
			if result, err := client.RankedSearch(t.Context(), RankedRequest{}); err == nil || len(result.Hits) != 0 {
				t.Errorf("accepted incomplete results: %#v, %v", result, err)
			}
		})
	}
}

func TestClientRejectsUnsafeEndpoints(t *testing.T) {
	for _, endpoint := range []string{"http://remote.example/sources/v1", "https://user:secret@example.com/sources/v1", "https://example.com?token=secret"} {
		if _, err := NewClient(endpoint, "token"); err == nil {
			t.Fatalf("accepted unsafe endpoint %q", endpoint)
		}
	}
}

type bodyFailureTransport struct{ failure error }

func (b bodyFailureTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Header: make(http.Header), Body: bodyFailureReader{b.failure}, Request: r}, nil
}

type bodyFailureReader struct{ failure error }

func (b bodyFailureReader) Read([]byte) (int, error) { return 0, b.failure }
func (b bodyFailureReader) Close() error             { return nil }

type bodyTimeout struct{}

func (bodyTimeout) Error() string   { return "secret URL and token must not escape" }
func (bodyTimeout) Timeout() bool   { return true }
func (bodyTimeout) Temporary() bool { return true }

func TestClientClassifiesBodyReadFailures(t *testing.T) {
	for _, failure := range []error{io.ErrUnexpectedEOF, bodyTimeout{}} {
		client, err := NewClientWithOptions("https://example.com/sources/v1", Options{Token: func(context.Context) (string, error) { return "token", nil }, HTTPClient: &http.Client{Transport: bodyFailureTransport{failure}}})
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.Capabilities(context.Background())
		var transport *TransportError
		if !errors.As(err, &transport) {
			t.Fatalf("untyped body failure: %T %v", err, err)
		}
		if strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "example.com") {
			t.Fatalf("leaked transport detail: %v", err)
		}
		_, timedOut := failure.(bodyTimeout)
		if transport.Timeout != timedOut {
			t.Fatalf("timeout=%v, want %v", transport.Timeout, timedOut)
		}
	}
}

func TestSourceBytesBudgetsFinalRevision(t *testing.T) {
	source := Source{Id: "source", Config: map[string]any{"padding": strings.Repeat("x", 20000)}}
	size, err := SourceBytes(source)
	if err != nil {
		t.Fatal(err)
	}
	source.Revision = SourceRevision(source)
	raw, err := json.Marshal(source)
	if err != nil {
		t.Fatal(err)
	}
	if size != len(raw)+1 {
		t.Fatalf("budgeted %d, wire needs %d", size, len(raw)+1)
	}
	source.ReconciliationStatus = &ReconciliationStatus{State: "failed"}
	if SourceRevision(source) != source.Revision {
		t.Fatal("observation changed declaration revision")
	}
}

type budgetPageBackend struct {
	Backend
	source Source
}

func (b budgetPageBackend) ListSources(_ context.Context, limit int, cursor string) (SourcePage, error) {
	start := 0
	if cursor != "" {
		start, _ = strconv.Atoi(cursor)
	}
	page := SourcePage{Data: []Source{}}
	used := 0
	for i := start; i < 100 && len(page.Data) < limit; i++ {
		source := b.source
		source.Id = fmt.Sprintf("source-%03d", i)
		size, err := SourceBytes(source)
		if err != nil {
			return page, err
		}
		if used+size > SourcePageBudget {
			page.NextCursor = strconv.Itoa(i)
			break
		}
		used += size
		page.Data = append(page.Data, source)
	}
	return page, nil
}
func TestClientCanReadNearLimitSourcePages(t *testing.T) {
	source := Source{Id: "source-000", Config: map[string]any{"padding": ""}}
	raw, err := json.Marshal(source)
	if err != nil {
		t.Fatal(err)
	}
	// Before revision stamping, exactly 100 declarations fit the backend budget.
	source.Config["padding"] = strings.Repeat("x", SourcePageBudget/100-len(raw)-1)
	server := httptest.NewServer(Handler(budgetPageBackend{source: source}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	first, err := client.ListSources(t.Context(), 100, "")
	if err != nil {
		t.Fatalf("first page exceeded transport limit: %v", err)
	}
	if first.NextCursor == "" || len(first.Data) == 100 {
		t.Fatal("final wire size must force pagination")
	}
	second, err := client.ListSources(t.Context(), 100, first.NextCursor)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Data)+len(second.Data) != 100 || second.NextCursor != "" {
		t.Fatal("pagination lost sources")
	}
}
