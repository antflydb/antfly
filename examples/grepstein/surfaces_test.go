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

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"google.golang.org/api/idtoken"
)

func platformFixture(t *testing.T, fn http.HandlerFunc) http.Handler {
	t.Helper()
	t.Setenv("ANTFLY_API_KEY", "readonly")
	t.Setenv("GREPSTEIN_REVIEW_API_KEY", "")
	t.Setenv("GREPSTEIN_REVIEWERS", "")
	t.Setenv("GREPSTEIN_GREP_PIPELINE", "v1")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer readonly" || r.Header.Get("X-Grepstein-Reviewer") != "" {
			t.Error("incorrect upstream headers")
		}
		fn(w, r)
	}))
	t.Cleanup(srv.Close)
	cs := []explorerCollection{{ID: "pdf", Profile: "pdf", Table: "corpus", tableURL: srv.URL + "/tables/corpus"}}
	h, e := platformHandler(cs, srv.Client(), explorerCollectionsHandler(cs, srv.Client(), "", nil))
	if e != nil {
		t.Fatal(e)
	}
	return h
}
func callSurface(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer untrusted")
	r.Header.Set("X-Grepstein-Reviewer", "untrusted")
	h.ServeHTTP(w, r)
	return w
}
func TestPublicBoundaries(t *testing.T) {
	h := platformFixture(t, func(w http.ResponseWriter, r *http.Request) { t.Error("escaped allowlist", r.URL) })
	for _, path := range []string{"/api/status", "/api/reviews", "/v1/reviews", "/api/operations", "/v1/tables/private/indexes/document_units_text", "/v1/search?q=test&mode=graph", "/v1/search?q=x&page=51", "/v1/document?collection=journal&id=x", "/v1/original?collection=pdf&id=.."} {
		if w := callSurface(h, "GET", path, ""); w.Code < 400 {
			t.Error(path, w.Code)
		}
	}
	for _, raw := range []string{`{"sql":"select 1"}`, `{"limit":101,"query":{"match_all":{}},"order_by":[{"field":"_id"}]}`, `{"limit":1,"query":{"match_all":{}},"select":{"x":"secret"}}`, `{"limit":1,"hierarchy":{"children":{"level":"member","artifact":"private"}}}`} {
		if w := callSurface(h, "POST", "/v1/tables/pdf/query", raw); w.Code != 400 {
			t.Error(w.Code)
		}
	}
	if w := callSurface(webHandler(), "GET", "/api/reviews", ""); w.Code != 404 {
		t.Error(w.Code)
	}
	if w := callSurface(webHandler(), "GET", "/", ""); w.Code != 200 || !strings.Contains(w.Header().Get("Content-Security-Policy"), platformURL) {
		t.Error(w.Code)
	}
	for _, path := range []string{"/v1/collections", "/openapi.json", "/v1/grep.json", "/docs"} {
		if w := callSurface(h, "GET", path, ""); w.Code != 200 || strings.Contains(w.Body.String(), "readonly") {
			t.Error(path, w.Code)
		}
	}
}
func TestPublishedProjection(t *testing.T) {
	v := strings.Repeat("b", 64) + ":11"
	h := platformFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/query") {
			var q map[string]any
			if json.NewDecoder(r.Body).Decode(&q) != nil || q["limit"] != float64(20) || q["offset"] != float64(20) {
				t.Error(q)
			}
			fmt.Fprint(w, `{"errors":[],"responses":[{"status":200,"hits":{"hits":[{"_id":"doc","_source":{"title":"paper","original_url":"private","metadata":{"source_locator":"private"}},"hierarchy":{"matches":[{"_source":{"text":"passage"},"hierarchy":{"ancestors":{"unit":{"artifact_name":"document_units_v1","provenance":{"page_number":1,"secret":"private"}}}}}]}}]}}]}`)
			return
		}
		fmt.Fprintf(w, `{"version":%q,"mime_type":"application/pdf","metadata":{"original_pages":1},"ocr_reviews":{"v%s":{"p1":{"text":"corrected","location":{"reviewer":"private","original_page":1,"source_version":%q}}}}}`, v, reviewHash([]byte(v)), v)
	})
	for path, want := range map[string]string{"/v1/search?q=paper&page=2": "passage", "/v1/document?id=doc&collection=pdf&page=1&version=" + v: "corrected"} {
		w := callSurface(h, "GET", path, "")
		if w.Code != 200 || !strings.Contains(w.Body.String(), want) || strings.Contains(w.Body.String(), "private") {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}
func TestSignedAdmin(t *testing.T) {
	const aud = "/projects/123/global/backendServices/456"
	now := time.Now().Unix()
	h := behindIAP(aud, func(ctx context.Context, token, a string) (*idtoken.Payload, error) {
		if token == "bad" {
			return nil, fmt.Errorf("invalid signature")
		}
		if token == "other" {
			a += "1"
		}
		email := reviewerEmail
		if token == "stranger" {
			email = "other@example.com"
		}
		return &idtoken.Payload{Issuer: "https://cloud.google.com/iap", Audience: a, Subject: "google:1", IssuedAt: now, Expires: now + 600, Claims: map[string]any{"email": email}}, nil
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Context().Value(iapIdentity{}) != reviewerEmail {
			t.Fatal("wrong actor")
		}
		w.WriteHeader(204)
	}))
	for _, test := range []struct {
		jwt, origin string
		want        int
	}{{"", adminURL, 403}, {"bad", adminURL, 403}, {"other", adminURL, 403}, {"stranger", adminURL, 403}, {"valid", webURL, 403}, {"valid", adminURL, 204}} {
		r := httptest.NewRequest("POST", adminURL+"/api/reviews", nil)
		r.Header.Set("X-Goog-IAP-JWT-Assertion", test.jwt)
		r.Header.Set("X-Goog-Authenticated-User-Email", reviewerEmail)
		r.Header.Set("Origin", test.origin)
		r.Header.Set("X-Grepstein-Action", "review")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != test.want {
			t.Fatal(test, w.Code)
		}
	}
}
func TestGrepAFPublicClient(t *testing.T) {
	binary := os.Getenv("GREPSTEIN_TEST_GREPAF")
	if binary == "" {
		t.Skip("set GREPSTEIN_TEST_GREPAF to test the native client")
	}
	h := platformFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/indexes/") {
			fmt.Fprint(w, `{"config":{"type":"full_text","sources":[{"artifact":"document_units_v1","field":"text"}]},"status":{"readiness":{"queryable":true,"sources":[{"artifact":"document_units_v1","complete":true}],"incarnation":"abc","target_revision":1,"published_revision":1}}}`)
			return
		}
		if r.Header.Get("Prefer") != "retained-snapshot" {
			t.Error("missing retained snapshot request")
		}
		var query map[string]any
		json.NewDecoder(r.Body).Decode(&query)
		hits := "[]"
		if query["query"] != nil {
			hits = `[{"_id":"doc","_sort":["doc"],"_source":{"filename":"report.pdf","version":"v","indexed_at":123}}]`
		}
		if object(query["hierarchy"])["children"] != nil {
			hits = `[{"_id":"member","_sort":["pos","member"],"_source":{"text":"rare phrase","provenance":{"page_number":1}},"hierarchy":{"artifact":{"name":"document_units_v1","revision":"a"},"parent_doc_key":"doc"}}]`
		}
		fmt.Fprintf(w, `{"responses":[{"status":200,"remote_snapshot":"pinned","hits":{"hits":%s}}]}`, hits)
	})
	s := httptest.NewServer(h)
	defer s.Close()
	w := callSurface(h, "GET", "/v1/grep.json", "")
	cfg := strings.ReplaceAll(w.Body.String(), platformURL, s.URL)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	file := t.TempDir() + "/grep.json"
	if e := os.WriteFile(file, []byte(cfg), 0600); e != nil {
		t.Fatal(e)
	}
	cmd := exec.CommandContext(ctx, binary, "--table-config", file, "rare")
	output, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(output), "rare phrase") {
		t.Fatalf("%v: %s", err, output)
	}
}
func TestOperatorIsolation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer restricted" || r.URL.Path != "/tables/docs/artifacts/document_units_v2/reprocess-jobs" {
			t.Error("unexpected operator request")
		}
		b, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(b), `"advance":false`) {
			t.Error(string(b))
		}
		fmt.Fprint(w, `{"job_id":18446744073709551615}`)
	}))
	defer srv.Close()
	o := adminOps{client: srv.Client(), collection: explorerCollection{tableURL: srv.URL + "/tables/docs"}, operator: "restricted"}
	for _, bad := range []operation{{Action: "promote"}, {Action: "start", Pipeline: "v2"}, {Action: "advance", Pipeline: "v2", Job: "../"}, {Action: "retry", Selection: "all", ID: "x", Pipeline: "v1"}} {
		if _, e := o.execute(t.Context(), bad, true); e == nil {
			t.Error(bad)
		}
	}
	r := httptest.NewRequest("POST", "/api/operations", strings.NewReader(`{"action":"start","confirm":"start","pipeline":"v2","to":"b"}`))
	r.Header.Set("X-Grepstein-Action", "operate")
	w := httptest.NewRecorder()
	o.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), iapIdentity{}, reviewerEmail)))
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"job_id":"18446744073709551615"`) {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestPlatformFollowsServingAlias(t *testing.T) {
	for _, suffix := range []string{"v1", "v2", "unapproved"} {
		p, _ := selectPipeline(suffix)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/tables/corpus/index-aliases/document_search" {
				t.Error(r.URL.Path)
			}
			sendJSON(w, map[string]string{"index": p.text})
		}))
		t.Cleanup(srv.Close)
		cs := []explorerCollection{{ID: "pdf", Profile: "pdf", TextIndex: "document_search", tableURL: srv.URL + "/tables/corpus"}}
		m := http.NewServeMux()
		if err := registerGrep(m, srv.Client(), cs, "v1"); err != nil {
			t.Fatal(err)
		}
		w := callSurface(m, "GET", "/v1/grep.json", "")
		if suffix == "unapproved" {
			if w.Code != 503 {
				t.Fatal(w.Code)
			}
			continue
		}
		if w.Code != 200 || !strings.Contains(w.Body.String(), p.units) {
			t.Fatal(w.Body.String())
		}
	}
}

func TestWebAssets(t *testing.T) {
	h := webHandler()
	for _, path := range []string{"/admin.js", "/api/reviews", "/api/operations", "/review.js"} {
		if callSurface(h, "GET", path, "").Code != 404 {
			t.Fatal(path)
		}
	}
	for _, path := range []string{"/", "/explorer.js"} {
		w := callSurface(h, "GET", path, "")
		for _, private := range []string{"X-Grepstein-Reviewer", "/api/reviews", "/api/operations", "Reviewer token", "Graph evidence</option>"} {
			if strings.Contains(w.Body.String(), private) {
				t.Fatal(path, private)
			}
		}
	}
}

func TestPrivateTransport(t *testing.T) {
	for _, address := range []string{"10.0.0.1:443", "172.31.0.1:443", "192.168.0.2:443"} {
		if e := privateDestination("tcp", address, nil); e != nil {
			t.Fatal(address)
		}
	}
	for _, address := range []string{"127.0.0.1:443", "169.254.169.254:443", "10.0.0.1:80", "platform.antfly.io:443", "8.8.8.8:443", "[::1]:443"} {
		if e := privateDestination("tcp", address, nil); e == nil {
			t.Fatal(address)
		}
	}
	if privateTransport().Proxy != nil {
		t.Fatal("unexpected proxy")
	}
}
