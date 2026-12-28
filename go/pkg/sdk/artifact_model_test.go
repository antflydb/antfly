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
	stdjson "encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

func TestReplaceArtifactModelNeverFollowsRedirects(t *testing.T) {
	for _, status := range []int{301, 302, 303, 307, 308} {
		var calls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if calls.Add(1) == 1 {
				w.Header().Set("Location", "/redirected")
				w.WriteHeader(status)
				return
			}
			_, _ = w.Write([]byte("{}"))
		}))
		borrowed := server.Client()
		redirects := 0
		borrowed.CheckRedirect = func(*http.Request, []*http.Request) error { redirects++; return nil }
		var transport oapi.HttpRequestDoer = borrowed
		if status == http.StatusTemporaryRedirect || status == http.StatusSeeOther {
			owner, err := NewBoundedHTTPClient(borrowed, &RequestAdmissionConfig{MaxConcurrentRequests: 1})
			if err != nil {
				server.Close()
				t.Fatal(err)
			}
			transport = owner
		}
		client, err := NewAntflyClientWithOptions(server.URL, oapi.WithHTTPClient(transport))
		if err != nil {
			server.Close()
			t.Fatal(err)
		}
		body := ArtifactModelReplacement{Provider: "openai", Role: "reviewer", Model: "next"}
		_, err = client.ReplaceArtifactModel(context.Background(), "records", "advice", body)
		server.Close()
		if client.admission != nil {
			assertAdmissionDrained(t, client.admission)
		}
		_ = client.Close()
		if err == nil || calls.Load() != 1 || redirects != 0 {
			t.Errorf("HTTP %d: error %v, attempts %d, redirects %d", status, err, calls.Load(), redirects)
		}
		redirects = 0
		_ = borrowed.CheckRedirect(nil, nil)
		if redirects != 1 {
			t.Fatal("client changed caller's redirect policy")
		}
	}
}

type artifactModelBody struct {
	*strings.Reader
	closed bool
}

func (b *artifactModelBody) Close() error { b.closed = true; return nil }

type artifactModelTransport struct {
	ordinary, guarded int
}

func (d *artifactModelTransport) Do(*http.Request) (*http.Response, error) {
	d.ordinary++
	return nil, io.ErrUnexpectedEOF
}

func (d *artifactModelTransport) DoArtifactModelNoReplay(r *http.Request) (*http.Response, error) {
	d.guarded++
	defer r.Body.Close()
	if r.Method != http.MethodPatch || r.GetBody != nil {
		return nil, io.ErrUnexpectedEOF
	}
	return &http.Response{StatusCode: http.StatusAccepted, Body: io.NopCloser(strings.NewReader("{\"job_id\":42}"))}, nil
}

func TestReplaceArtifactModelEditorFailureClosesBody(t *testing.T) {
	transport := new(artifactModelTransport)
	client, err := oapi.NewClient("http://localhost", oapi.WithHTTPClient(transport))
	if err != nil {
		t.Fatal(err)
	}
	reject := func(context.Context, *http.Request) error { return io.ErrUnexpectedEOF }
	body := &artifactModelBody{Reader: strings.NewReader("{}")}
	_, err = client.ReplaceArtifactModelWithBody(t.Context(), "docs", "pages", "application/json", body, reject)
	if err != io.ErrUnexpectedEOF || !body.closed {
		t.Errorf("raw body: %v, closed %t", err, body.closed)
	}
	// The caller never receives a stream installed by a successful editor.
	stream := &artifactModelBody{Reader: strings.NewReader("{}")}
	install := func(_ context.Context, r *http.Request) error {
		_ = r.Body.Close()
		r.Body = stream
		return nil
	}
	_, err = client.ReplaceArtifactModel(t.Context(), "docs", "pages", oapi.ArtifactModelReplacement{}, install, reject)
	if err != io.ErrUnexpectedEOF || !stream.closed || transport.ordinary+transport.guarded != 0 {
		t.Errorf("edited body: %v, closed %t, transport %#v", err, stream.closed, transport)
	}
}

func TestReplaceArtifactModelCustomTransport(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method == http.MethodPatch {
			w.Header().Set("Location", "/status")
			w.WriteHeader(http.StatusSeeOther)
			return
		}
		_, _ = w.Write([]byte("{}"))
	}))
	defer server.Close()
	// An ordinary wrapper can follow a 303 even with GetBody disabled.
	// Never turn an unrelated GET into a successful acknowledgement.
	var unguarded oapi.HttpRequestDoer = struct{ *http.Client }{server.Client()}
	guarded := new(artifactModelTransport)
	for _, wrap := range []bool{false, true} {
		for _, next := range []oapi.HttpRequestDoer{unguarded, guarded} {
			*guarded = artifactModelTransport{}
			transport := next
			if wrap {
				owner, err := NewBoundedHTTPClient(next, &RequestAdmissionConfig{MaxConcurrentRequests: 1})
				if err != nil {
					t.Fatal(err)
				}
				transport = owner
			}
			client, err := oapi.NewClientWithResponses(server.URL, oapi.WithHTTPClient(transport))
			if err != nil {
				t.Fatal(err)
			}
			body := &artifactModelBody{Reader: strings.NewReader("{\"model\":\"next\",\"provider\":\"openai\"}")}
			reply, err := client.ReplaceArtifactModelWithBodyWithResponse(t.Context(), "docs", "pages", "application/json", body)
			if owner, ok := transport.(*BoundedHTTPClient); ok {
				assertAdmissionDrained(t, owner)
				_ = owner.Close()
			}
			if next == unguarded {
				if err == nil || calls.Load() != 0 || !body.closed {
					t.Fatalf("unguarded transport: %v, %d requests, closed %t", err, calls.Load(), body.closed)
				}
			} else if err != nil || reply.JSON202 == nil || reply.JSON202.JobId != 42 || guarded.ordinary != 0 || guarded.guarded != 1 || !body.closed {
				t.Fatalf("guarded transport: %v, %#v, %v, closed %t", err, reply, guarded, body.closed)
			}
		}
	}
}

type replacementResponseBody struct {
	*strings.Reader
	closes             int
	ctx                context.Context
	canceledWhenClosed bool
}

func (b *replacementResponseBody) Close() error {
	b.closes++
	if b.closes == 1 {
		b.canceledWhenClosed = b.ctx.Err() != nil
	}
	return nil
}

type replacementOversizeDoer struct {
	body   *replacementResponseBody
	length int64
}

func (d replacementOversizeDoer) Do(*http.Request) (*http.Response, error) {
	return nil, io.ErrUnexpectedEOF
}

func (d replacementOversizeDoer) DoArtifactModelNoReplay(request *http.Request) (*http.Response, error) {
	defer request.Body.Close()
	d.body.ctx = request.Context()
	return &http.Response{StatusCode: http.StatusOK, ContentLength: d.length, Body: d.body}, nil
}

func TestReplaceArtifactModelClosesOversizedStreamOnce(t *testing.T) {
	body := &replacementResponseBody{Reader: strings.NewReader("{}" + strings.Repeat(" ", 1<<20))}
	client, err := oapi.NewClientWithResponses("http://localhost", oapi.WithHTTPClient(replacementOversizeDoer{body: body, length: -1}))
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.ReplaceArtifactModelWithResponse(t.Context(), "docs", "units", oapi.ArtifactModelReplacement{Model: "next", Provider: "openai"})
	if err == nil || body.closes != 1 {
		t.Fatalf("oversized stream: %v, closed %d times", err, body.closes)
	}
}

func TestReplaceArtifactModelCancelsBeforeClosingOversizedBody(t *testing.T) {
	for _, length := range []int64{-1, (1 << 20) + 2} {
		body := &replacementResponseBody{Reader: strings.NewReader("{}" + strings.Repeat(" ", 1<<20))}
		owner, err := NewBoundedHTTPClient(replacementOversizeDoer{body: body, length: length}, &RequestAdmissionConfig{MaxConcurrentRequests: 1})
		if err != nil {
			t.Fatal(err)
		}
		client, err := oapi.NewClientWithResponses("http://localhost", oapi.WithHTTPClient(owner))
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.ReplaceArtifactModelWithResponse(t.Context(), "docs", "units", oapi.ArtifactModelReplacement{Model: "next", Provider: "openai"})
		assertAdmissionDrained(t, owner)
		_ = owner.Close()
		if err == nil || body.closes != 1 || !body.canceledWhenClosed {
			t.Errorf("length %d: %v, closed %d times with canceled=%t", length, err, body.closes, body.canceledWhenClosed)
		}
	}
}

func TestReplaceArtifactModelRejectsInvalidSuccess(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"wrong status for job", 200, "{\"job_id\":23}"},
		{"array", 200, "[]"},
		{"null", 200, "null"},
		{"html", 200, "<html/>"},
		{"trailing", 200, "{} {}"},
		{"large", 200, "{}" + strings.Repeat(" ", 1<<20)},
		{"empty", 204, ""},
		{"missing job", 202, "{}"},
		{"zero ID", 202, "{\"job_id\":0}"},
		{"trailing job", 202, "{\"job_id\":23} {}"},
		{"large job", 202, "{\"job_id\":23}" + strings.Repeat(" ", 1<<20)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			client, err := NewAntflyClientWithOptions(server.URL, oapi.WithHTTPClient(server.Client()))
			if err != nil {
				t.Fatal(err)
			}
			body := ArtifactModelReplacement{Provider: "openai", Role: "reviewer", Model: "next"}
			job, err := client.ReplaceArtifactModel(context.Background(), "records", "advice", body)
			if job != nil || err == nil || calls.Load() != 1 {
				t.Fatalf("job %v, error %v, attempts %d", job, err, calls.Load())
			}
		})
	}
}

func TestReplaceArtifactModelGeneratedParser(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		valid  bool
	}{
		{200, "{}", true},
		{202, "{\"job_id\":23}", true},
		{200, "null", false},
		{200, "{\"job_id\":23}", false},
		{202, "{}", false},
		{202, "{\"job_id\":0}", false},
		{204, "", false},
		{200, "{}" + strings.Repeat(" ", 1<<20), false},
		{503, "busy", true},
	} {
		reply := &http.Response{StatusCode: tc.status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(tc.body))}
		got, err := oapi.ParseReplaceArtifactModelResponse(reply)
		if (err == nil) != tc.valid {
			t.Errorf("HTTP %d, %d bytes: error %v, valid %t", tc.status, len(tc.body), err, tc.valid)
		} else if tc.valid && (got.StatusCode() != tc.status || string(got.Body) != tc.body) {
			t.Errorf("lost response for status %d", tc.status)
		}
	}
}

func TestReplaceArtifactModel(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPatch || r.URL.Path != "/db/v1/tables/records/artifacts/advice/enrichment" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		var body map[string]any
		if err := stdjson.NewDecoder(r.Body).Decode(&body); err != nil || body["role"] != "reviewer" || body["model"] != "next" {
			t.Errorf("bad replacement payload %v, %v", body, err)
		}
		w.Header().Set("Content-Type", "application/json")
		if reprocess, ok := body["reprocess"].(map[string]any); ok {
			w.WriteHeader(202)
			if reprocess["selection"] == "all" {
				_, _ = w.Write([]byte("{}"))
				return
			}
			_, _ = w.Write([]byte(`{"job_id":23,"selection":"previous_model","phase":"queued"}`))
			return
		}
		_, _ = w.Write([]byte("{}"))
	}))
	defer server.Close()
	client, err := NewAntflyClientWithOptions(server.URL, oapi.WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatal(err)
	}
	body := ArtifactModelReplacement{Provider: "openai", Role: "reviewer", Model: "next"}
	job, err := client.ReplaceArtifactModel(context.Background(), "records", "advice", body)
	if err != nil || job != nil {
		t.Fatalf("unexpected job %v, %v", job, err)
	}
	body.Reprocess.Selection = "previous_model"
	ctx := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			if !info.Reused {
				t.Error("replacement left the no-job response unread")
			}
		},
	})
	job, err = client.ReplaceArtifactModel(ctx, "records", "advice", body)
	if err != nil || job == nil || job.JobId != 23 || job.Selection != "previous_model" {
		t.Fatalf("expected a queued replacement job, got %v, %v", job, err)
	}
	body.Reprocess.Selection = "all"
	if job, err := client.ReplaceArtifactModel(ctx, "records", "advice", body); err == nil || job != nil {
		t.Fatalf("accepted a queued replacement without a job ID: %v, %v", job, err)
	}
}
