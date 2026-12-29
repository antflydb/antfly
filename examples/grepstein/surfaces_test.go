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
	"bytes"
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
			if json.NewDecoder(r.Body).Decode(&q) != nil || q["limit"] != float64(21) || q["offset"] != float64(20) {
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
		email := "Engineer@antfly.io"
		if token == "missing" {
			email = ""
		}
		if token == "stranger" {
			email = "other@example.com"
		}
		return &idtoken.Payload{Issuer: "https://cloud.google.com/iap", Audience: a, Subject: "google:1", IssuedAt: now, Expires: now + 600, Claims: map[string]any{"email": email}}, nil
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Context().Value(iapIdentity{}) != "engineer@antfly.io" {
			t.Fatal("wrong actor")
		}
		w.WriteHeader(204)
	}))
	for _, test := range []struct {
		jwt, origin string
		want        int
	}{{"", adminURL, 403}, {"bad", adminURL, 403}, {"other", adminURL, 403}, {"missing", adminURL, 403}, {"stranger", adminURL, 403}, {"valid", webURL, 403}, {"valid", adminURL, 204}} {
		r := httptest.NewRequest("POST", adminURL+"/api/reviews", nil)
		r.Header.Set("X-Goog-IAP-JWT-Assertion", test.jwt)
		r.Header.Set("X-Goog-Authenticated-User-Email", "spoof@antfly.io")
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
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/indexes/document_units_text_captions_v1") {
			fmt.Fprint(w, `{"config":{"type":"full_text","sources":[{"artifact":"document_units_captions_v1","field":"text"}]},"status":{"readiness":{"queryable":true,"sources":[{"artifact":"document_units_captions_v1","complete":true}],"incarnation":"abc","target_revision":1,"published_revision":1}}}`)
			return
		}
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
			hits = `[{"_id":"member","_sort":["pos","member"],"_source":{"text":"rare phrase","provenance":{"page_number":1,"transcript_spans":[{"start_ms":3456,"end_ms":4111,"private":"hidden_span"}]}},"hierarchy":{"artifact":{"name":"document_units_v1","revision":"a"},"parent_doc_key":"doc"}}]`
		}
		if object(object(query["hierarchy"])["children"])["artifact"] == "document_units_captions_v1" {
			hits = `[{"_id":"member","_sort":["pos","member"],"_source":{"text":"rare vehicle","provenance":{"page_number":2,"method":"visual_description","text_regions":[{"bbox":[0,1,5,6],"span":[0,12]}]}},"hierarchy":{"artifact":{"name":"document_units_captions_v1","revision":"a"},"parent_doc_key":"doc"}}]`
		}
		fmt.Fprintf(w, `{"responses":[{"status":200,"remote_snapshot":"pinned","hits":{"hits":%s}}]}`, hits)
	}))
	defer up.Close()
	cs := append(collectionFixture(t, up.URL), explorerCollection{ID: "images", Profile: "images", Table: "photos", tableURL: up.URL + "/tables/photos"})
	cs = append(cs, explorerCollection{ID: "visual", Profile: "captions", Table: "pdf_table", tableURL: up.URL + "/tables/pdf_table", TextIndex: "document_text_captions_v1"})
	t.Setenv("ANTFLY_API_KEY", "readonly")
	h := http.NewServeMux()
	if err := registerGrep(h, up.Client(), cs, ""); err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("ambient credential reached public service")
		}
		if r.URL.Path == "/v1/grep.json" {
			rec := callSurface(h, "GET", r.URL.String(), "")
			fmt.Fprint(w, strings.ReplaceAll(rec.Body.String(), platformURL, "http://"+r.Host))
			return
		}
		h.ServeHTTP(w, r)
	}))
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
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "GREPAF_TABLE_TOKEN=") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	output, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(output), "rare phrase") {
		t.Fatalf("%v: %s", err, output)
	}
	visual := callSurface(h, "GET", "/v1/grep.json?collection=visual", "")
	if err := os.WriteFile(file, []byte(strings.ReplaceAll(visual.Body.String(), platformURL, s.URL)), 0600); err != nil {
		t.Fatal(err)
	}
	caption := exec.CommandContext(ctx, binary, "--table-config", file, "--json", "-F", "vehicle")
	caption.Env = cmd.Env
	out, err := caption.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "rare vehicle") || !strings.Contains(string(out), "text_regions") || !strings.Contains(string(out), `"generated":true`) {
		t.Fatalf("caption query: %v %s", err, out)
	}
	dir := t.TempDir()
	for _, args := range [][]string{{"source", "add", "fixture", s.URL + "/v1/grep.json?collection=all"}, {"--source", "fixture", "--json", "-F", "rare"}} {
		cmd := exec.CommandContext(ctx, binary, args...)
		cmd.Env = append(os.Environ(), "XDG_CONFIG_HOME="+dir, "GREPAF_TABLE_TOKEN=private")
		output, err := cmd.CombinedOutput()
		if err != nil || args[0] == "--source" && (!strings.Contains(string(output), "rare phrase") || !strings.Contains(string(output), `"files_with_matches":3`) || !strings.Contains(string(output), `"scan_complete":true`) || !strings.Contains(string(output), `"start_time_ms":3456`) || strings.Contains(string(output), "hidden_span")) {
			t.Fatalf("%v: %v %s", args, err, output)
		}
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
	o.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), iapIdentity{}, "engineer@antfly.io")))
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"job_id":"18446744073709551615"`) {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestPlatformFollowsServingAlias(t *testing.T) {
	for _, suffix := range []string{"v1", "v2", "v3", "v3_preserved", "unapproved"} {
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
		for _, private := range []string{"X-Grepstein-Reviewer", "/api/reviews", "/api/operations", "Reviewer token", "grepsteinReviewGenerations", "Graph evidence</option>", "Extracted relationships"} {
			if strings.Contains(w.Body.String(), private) {
				t.Fatal(path, private)
			}
		}
	}
	if icon := callSurface(h, "GET", "/favicon.svg", ""); icon.Code != 200 || icon.Header().Get("Content-Type") != "image/svg+xml" || !strings.HasPrefix(icon.Body.String(), "<svg") {
		t.Fatal(icon.Code, icon.Header())
	}
	// The public page builds on exact fragments of the explorer markup.
	if page := callSurface(h, "GET", "/", "").Body.String(); !strings.Contains(page, `</div>
  <footer><a href="https://platform.grepstein.io/docs">Developer API</a>`) || strings.Count(page, "<script") != 1 {
		t.Fatal(page)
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

func TestSelectiveRetryScope(t *testing.T) {
	t.Setenv("ANTFLY_API_KEY", "read")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		want := "Bearer restricted"
		if r.Method == "GET" {
			want = "Bearer read"
		}
		if r.Header.Get("Authorization") != want {
			t.Error("wrong scope")
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /tables/docs/artifacts/document_units_v2/reprocess", "POST /tables/docs/artifacts/document_units_v3/reprocess":
			var body map[string]any
			if json.NewDecoder(r.Body).Decode(&body) != nil || len(body) != 3 || body["selection"] != "needs_review" || body["exact_key"] != "doc:b" || body["limit"] != float64(1) {
				t.Error(body)
			}
			artifact := "document_units_v2"
			if strings.Contains(r.URL.Path, "document_units_v3") {
				artifact = "document_units_v3"
			}
			fmt.Fprintf(w, `{"artifact_name":%q,"reprocess_status":"complete","scanned":1,"skipped":1}`, artifact)
		case "GET /tables/docs/artifacts/document_units_v2/reprocess-jobs/2":
			fmt.Fprint(w, `{"job_id":2,"selection":"all","table_name":"docs","artifact_name":"document_units_v2","limit":1,"to_key":"b"}`)
		default:
			t.Error("unexpected call", r.Method, r.URL)
		}
	}))
	defer srv.Close()
	o := adminOps{collection: explorerCollection{Table: "docs", tableURL: srv.URL + "/tables/docs"}, operator: "restricted", client: srv.Client()}
	retry := operation{Action: "retry", Pipeline: "v2", ID: "doc:b", Selection: "needs_review"}
	if _, err := o.execute(t.Context(), retry, true); err != errOperation {
		t.Fatalf("retry without server support: %v", err)
	}
	o.exactKey = true
	if _, err := o.execute(t.Context(), retry, true); err != nil {
		t.Fatal(err)
	}
	retry.Pipeline = "v3"
	if _, err := o.execute(t.Context(), retry, true); err != nil {
		t.Fatal(err)
	}
	for _, cmd := range []operation{{Action: "promote", Pipeline: "v3"}, {Action: "retry", Pipeline: "v4", Selection: "needs_review", ID: "doc:b"}, {Action: "advance", Job: "2", Pipeline: "v2"}, {Action: "start", Pipeline: "v2", Selection: "needs_review", To: "z"}} {
		if _, err := o.execute(t.Context(), cmd, true); err != errOperation {
			t.Fatal(err)
		}
	}
	raw := `{"job_id":18446744073709551615,"selection":"incomplete","table_name":"docs","artifact_name":"document_units_v2","limit":40,"to_key":"b","shard_cursors":[{"limit":20},{"limit":20}]}`
	allowed := func(body string) bool {
		return boundedJob([]byte(body), "18446744073709551615", "docs", "document_units_v2")
	}
	if !allowed(raw) || allowed(strings.Replace(raw, "20", "21", 1)) {
		t.Fatal("wrong per-shard limits")
	}
}
func TestProjectionGuards(t *testing.T) {
	h := platformFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/indexes/") {
			fmt.Fprint(w, `{"config":{"type":"full_text","sources":[{"artifact":"document_units_v1","field":"text"}]},"status":{"readiness":{"target_revision":9007199254740993,"published_revision":9007199254740992}}}`)
			return
		}
		fmt.Fprint(w, `{"responses":[{"status":503,"hits":{"hits":[]}}]}`)
	})
	if w := callSurface(h, "HEAD", "/v1/search?q=x", ""); w.Code != 405 {
		t.Fatal(w.Code)
	}
	if w := callSurface(h, "GET", "/v1/search?q=x", ""); w.Code < 400 {
		t.Fatal(w.Code)
	}
	if w := callSurface(h, "GET", "/v1/tables/pdf/indexes/"+corpusUnitsIndex, ""); !strings.Contains(w.Body.String(), "9007199254740993") {
		t.Fatal(w.Body.String())
	}
	out, err := publicHits([]byte(`{"hits":[{"_id":"doc","_source":{"title":{"private":"x"},"metadata":{"page_start":["private"]}}}]}`), 1)
	if err != nil || strings.Contains(string(out), "private") {
		t.Fatal(err, string(out))
	}
	if _, e := verifyIAP(t.Context(), "eyJhbGciOiJFUzI1NiJ9.e30.YQ", "aud"); e == nil {
		t.Fatal("short signature accepted")
	}
}
func TestImportProgress(t *testing.T) {
	instance := "aaaa1111-2222-3333-4444-555566667777"
	t.Setenv("GREPSTEIN_METRICS_ROOT", "https://platform.antfly.io/api/v1/organizations/"+instance+"/cloud")
	t.Setenv("GREPSTEIN_INSTANCE_ID", instance)
	t.Setenv("GREPSTEIN_CLOUD_TOKEN", "cloud")
	o := adminOps{collection: explorerCollection{Table: "docs"}, client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Authorization") != "Bearer cloud" {
			t.Error("wrong credential")
		}
		body := fmt.Sprintf(`{"data":[{"table_name":"docs","name":"private"},{"table_name":"docs","cloud_instance_id":%q,"last_run":{"diagnostics":{"phase":"load","summary":{"loaded_records":12,"errors":["private"]}}}}]}`, instance)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}}
	rows, e := o.metrics(t.Context(), "imports")
	data, _ := json.Marshal(rows)
	if e != nil || !strings.Contains(string(data), `"loaded_records":12`) || strings.Contains(string(data), "private") {
		t.Fatal(e, string(data))
	}
}

func TestHostedRestoreChecksBothStreams(t *testing.T) {
	t.Setenv("GREPSTEIN_COLLECTIONS", "")
	for _, ready := range []bool{false, true} {
		var writes int
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/tables/docs/indexes/document_units_text", "/tables/docs/indexes/document_text":
				artifact := originalPipeline.chunks
				complete := true
				if strings.HasSuffix(r.URL.Path, originalPipeline.pages) {
					artifact = originalPipeline.units
					complete = ready
				}
				fmt.Fprintf(w, `{"config":{"type":"full_text","field":"text","sources":[{"artifact":%q}]},"status":{"milestones":{"complete":{"reached":true},"queryable":{"reached":true}}},"shard_status":{"s":{"milestones":{"complete":{"reached":%t},"queryable":{"reached":true}}}}}`, artifact, complete)
			case "/tables/docs/index-aliases/document_search":
				if r.Method == "PUT" {
					var body map[string]any
					if json.NewDecoder(r.Body).Decode(&body) != nil || body["require"] != "complete" {
						t.Error(body)
					}
					writes++
				}
				fmt.Fprint(w, `{"index":"document_text","idempotency_key":"restore"}`)
			default:
				t.Error(r.URL)
			}
		}))
		err := migratePipeline([]string{"--url", server.URL, "--table", "docs", "--pipeline", "v1", "--action", "restore", "--expected-index", "document_text_v2", "--idempotency-key", "restore"}, io.Discard, true)
		server.Close()
		if (err == nil) != ready || (writes == 1) != ready {
			t.Fatal(ready, err, writes)
		}
	}
}

func TestNativeMemberProjection(t *testing.T) {
	body := `{"limit":2,"order_by":[{"field":"_hierarchy.position"}],"hierarchy":{"children":{"artifact":"document_units_v1","parent":{"level":"source","ids":["doc"]},"level":"member"}},"remote_snapshot":"cut","search_after":["a","b"]}`
	for _, code := range []int{413, 502, 200} {
		h := platformFixture(t, func(w http.ResponseWriter, r *http.Request) {
			var q grepRequest
			if json.NewDecoder(r.Body).Decode(&q) != nil || q.Snapshot != "cut" || len(q.Cursor) != 2 {
				t.Error("lost snapshot or cursor")
			}
			if code == 413 {
				chunk := strings.Repeat("x", 1<<20)
				for range 17 {
					io.WriteString(w, chunk)
				}
				return
			}
			source := "{}"
			if code == 200 {
				source = `{"text":"content"}`
			}
			fmt.Fprintf(w, `{"responses":[{"status":200,"remote_snapshot":"cut","hits":{"hits":[{"_id":"member","_sort":["c","d"],"hierarchy":{"parent_doc_key":"doc","artifact":{"name":"document_units_v1"}},"_source":%s}]}}]}`, source)
		})
		w := callSurface(h, "POST", "/v1/tables/pdf/query", body)
		if w.Code != code {
			t.Fatal(code, w.Code, w.Body.String())
		}
	}
}

func TestSearchLookahead(t *testing.T) {
	for _, tc := range []struct {
		page, count int
		more        bool
	}{{1, 0, false}, {1, 20, false}, {1, 21, true}, {50, 21, false}} {
		h := platformFixture(t, func(w http.ResponseWriter, r *http.Request) {
			var q struct{ Limit, Offset int }
			if json.NewDecoder(r.Body).Decode(&q) != nil || q.Limit != 21 || q.Offset != (tc.page-1)*20 {
				t.Error(q)
			}
			hits := make([]map[string]string, tc.count)
			for i := range hits {
				hits[i] = map[string]string{"_id": fmt.Sprint(q.Offset + i)}
			}
			json.NewEncoder(w).Encode(map[string]any{"hits": map[string]any{"hits": hits}})
		})
		w := callSurface(h, "GET", fmt.Sprintf("/v1/search?q=ledger&page=%d", tc.page), "")
		var body struct {
			More      *bool `json:"has_more"`
			Responses []struct {
				Hits struct{ Hits []json.RawMessage }
			}
		}
		if json.Unmarshal(w.Body.Bytes(), &body) != nil || body.More == nil || *body.More != tc.more || len(body.Responses) != 1 || len(body.Responses[0].Hits.Hits) != min(20, tc.count) {
			t.Fatalf("%+v: %s", tc, w.Body.String())
		}
	}
}

func TestAdminExplorerMarkup(t *testing.T) {
	req := httptest.NewRequest("GET", "/", nil)
	w := httptest.NewRecorder()
	serveAdminPage(w, req.WithContext(context.WithValue(req.Context(), iapIdentity{}, "reviewer@antfly.io")))
	page := w.Body.String()
	for _, fragment := range []string{"PRIVATE · reviewer@antfly.io", `id="operations"`, `id="viewer"`, `src="/admin.js"`, `src="/explorer.js"`} {
		if strings.Count(page, fragment) != 1 {
			t.Errorf("missing or duplicate %q", fragment)
		}
	}
}

func TestAnyPublicCollectionCanContinue(t *testing.T) {
	t.Setenv("ANTFLY_API_KEY", "read-only-fixture")
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q struct{ Limit, Offset int }
		if json.NewDecoder(r.Body).Decode(&q) != nil || !(q.Limit == 20 && q.Offset == 0 || q.Limit == 21 && q.Offset == 20) {
			t.Error(q)
		}
		hits := []map[string]string{}
		if strings.Contains(r.URL.Path, "audio_table") {
			for i := range q.Limit {
				hits = append(hits, map[string]string{"_id": fmt.Sprintf("audio:%d", q.Offset+i)})
			}
		}
		json.NewEncoder(w).Encode(map[string]any{"hits": map[string]any{"hits": hits}})
	}))
	defer upstream.Close()
	h := explorerCollectionsHandler(collectionFixture(t, upstream.URL), upstream.Client(), "", nil)
	req := httptest.NewRequest("GET", "/api/search?q=ledger", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req.WithContext(context.WithValue(req.Context(), publicPage{}, 1)))
	body := w.Body.String()
	if w.Code != 200 || !strings.Contains(body, `"has_more":true`) || !strings.Contains(body, "audio:39") || strings.Contains(body, "audio:40") {
		t.Fatal(w.Code, body)
	}
}

func TestCompareRetainedManifestAndFailedPublication(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && strings.Contains(r.URL.Path, "/artifacts/document_units_") {
			if r.Header.Get("Authorization") != "Bearer restricted" {
				t.Error("manifest missing operator context")
			}
			fmt.Fprint(w, `{"merge_status":"converged","source_url":"source","generation":3,"unit_count":1}`)
			return
		}
		if r.Method != "POST" || r.URL.Path != "/tables/docs/query" || r.Header.Get("Authorization") == "Bearer restricted" {
			t.Error("unexpected operator request")
		}
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), "match_all") {
			fmt.Fprint(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"doc:1"},{"_id":"doc:2"}]}}]}`)
			return
		}
		if strings.Contains(string(b), "document_units_v1") && strings.Contains(string(b), "doc:1") {
			w.WriteHeader(409)
			fmt.Fprint(w, `{"code":"document_artifact_publication_failed"}`)
			return
		}
		servePDFUnits(w, "source", []int{1})
	}))
	defer srv.Close()
	o := adminOps{client: srv.Client(), collection: explorerCollection{tableURL: srv.URL + "/tables/docs"}, operator: "restricted"}
	result, err := o.execute(t.Context(), operation{Action: "compare", ID: "doc:1"}, false)
	b, _ := json.Marshal(result)
	if err != nil || !strings.Contains(string(b), `"publication":"failed"`) || !strings.Contains(string(b), `"publication":"readable"`) || !strings.Contains(string(b), `"v3"`) {
		t.Fatal(err, string(b))
	}
	p, _ := selectPipeline("v1")
	result, err = o.discover(t.Context(), p, "")
	b, _ = json.Marshal(result)
	if err != nil || !strings.Contains(string(b), `"publication_failed":1`) || !strings.Contains(string(b), "doc:2") {
		t.Fatal(err, string(b))
	}
}

func TestDiscoveryIncludesPreviouslyAcceptedInvisibleText(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "match_all") {
			fmt.Fprint(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"doc:1"}]}}]}`)
			return
		}
		if !strings.Contains(string(body), "provenance.native_text_diagnostics") {
			t.Error("missing diagnostic projection")
		}
		fmt.Fprint(w, `{"responses":[{"status":200,"hits":{"hits":[{"_source":{"provenance":{
            "page_number":1,"method":"pdf_text","ocr_attempted":false,"ocr_used":false,
            "tasks":{"native_text":"completed","ocr":"not_applicable"},"quality":{"status":"accepted","version":1},
            "native_text_diagnostics":{"policy":"page","semantic_coverage":"partial","has_nontext_visual":true,
                "invisible_runs":232,"source_run_count":233,"glyph_mappings":{"fallback":601}}
        }}}]}}]}`)
	}))
	defer srv.Close()
	o := adminOps{client: srv.Client(), collection: explorerCollection{tableURL: srv.URL + "/tables/docs"}}
	p, _ := selectPipeline("v3_preserved")
	result, err := o.discover(t.Context(), p, "")
	b, _ := json.Marshal(result)
	if err != nil || !strings.Contains(string(b), `"needs_review":1`) || !strings.Contains(string(b), "unverified_text_layer") || strings.Contains(string(b), "glyph_mappings") {
		t.Fatal(err, string(b))
	}
}

func TestInventoryRetainedNativeLayer(t *testing.T) {
	for _, test := range []struct {
		method               string
		runs, hidden, direct int
		warning, want        string
	}{
		{"pdf_text", 2, 1, 0, "", "needs_review"},
		{"pdf_text", 363, 362, 5, "", "needs_review"},
		{"pdf_text", 3, 1, 0, "", "accepted"},
		{"pdf_text", 3, 2, 50, "", "accepted"},
		{"ocr_text", 2, 1, 0, "", "accepted"},
		{"ocr_text", 2, 1, 0, "ocr_selected_low_quality; ocr_numeric_table_hybrid; region_calls=1", "needs_review"},
		{"ocr_text", 2, 1, 0, "ocr_numeric_rows_unverified", "needs_review"},
		{"ocr_text", 2, 1, 0, "prior_ocr_numeric_table_hybrid", "accepted"},
		{"ocr_text", 3, 1, 0, "ocr_numeric_table_hybrid", "accepted"},
	} {
		quality := map[string]any{"version": float64(1), "status": "accepted"}
		prov := map[string]any{
			"extraction_warning": test.warning,
			"quality":            quality, "method": test.method, "ocr_attempted": true, "ocr_used": test.method == "ocr_text",
			"tasks": map[string]any{"ocr": "completed"}, "extraction_status": "completed_embedded_preferred",
			"native_text_diagnostics": map[string]any{
				"policy": "page", "semantic_coverage": "partial", "has_nontext_visual": true,
				"invisible_runs": test.hidden, "source_run_count": test.runs,
				"glyph_mappings": map[string]any{"direct": test.direct, "fallback": 23},
			},
		}
		src := map[string]any{"provenance": prov, "text": "private scan"}
		if err := projectInventoryUnit(src, true); err != nil || quality["status"] != test.want ||
			prov["native_text_diagnostics"] != nil || src["text"] != nil {
			t.Fatalf("%+v: projection %v, %v", test, src, err)
		}
	}
}

func TestDiscoveryReportsInterruptedRecovery(t *testing.T) {
	prov := map[string]any{"method": "pdf_text", "ocr_attempted": true, "quality": map[string]any{"status": "needs_review"}, "extraction_warning": "; region_recovery=ReadRequestTimeout; region_calls=0"}
	if discoveredInterruption(prov) != "ReadRequestTimeout" {
		t.Fatal("missed preflight")
	}
	prov["extraction_warning"] = "; region_recovery=InferenceCapacityUnavailable; region_calls=1"
	if discoveredInterruption(prov) != "" {
		t.Fatal("inferred a missing receipt")
	}
	prov["ocr_recovery"] = map[string]any{"route": "quality_retry", "outcome": "failed", "calls": float64(1), "configured_model_sha256": strings.Repeat("a", 64)}
	if discoveredInterruption(prov) != "InferenceCapacityUnavailable" {
		t.Fatal("missed interrupted call")
	}
	prov["method"] = "ocr_retained"
	if discoveredInterruption(prov) != "" {
		t.Fatal("offered a retry for retained text")
	}
}

func TestPrivateReviewCrop(t *testing.T) {
	receipt := map[string]any{"route": "photo", "outcome": "review"}
	prov := map[string]any{"ocr_recovery": receipt, "ocr_output_quality": `{"pdf_evidence":{"reader_output":"DIPLOMA","review_crop":true}}`}
	if reviewCrop(prov) != "DIPLOMA" {
		t.Fatal("missing review evidence")
	}
	receipt["outcome"] = "rejected"
	if reviewCrop(prov) != "" {
		t.Fatal("exposed rejected crop")
	}
	receipt["outcome"] = "review"
	prov["ocr_output_quality"] = `{"pdf_evidence":{"reader_output":"story","generated_figure":true}}`
	if reviewCrop(prov) != "" {
		t.Fatal("exposed generated prose")
	}
}

func TestDiscoveryMarksTruncatedInventoryAndRejectsPartialResponses(t *testing.T) {
	for _, count := range []int{100, 101, -1, -2} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			if strings.Contains(string(b), "match_all") {
				fmt.Fprint(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"doc:1"}]}}]}`)
				return
			}
			if count == -1 {
				fmt.Fprint(w, `{"responses":[{"status":200,"errors":["partial"],"hits":{"hits":[]}}]}`)
				return
			}
			var req struct {
				Limit    int
				After    []string `json:"search_after"`
				Snapshot string   `json:"remote_snapshot"`
			}
			if json.Unmarshal(b, &req) != nil || req.Limit < 1 || req.Limit > 100 {
				http.Error(w, "invalid hierarchy limit", 400)
				return
			}
			if req.Limit == 1 {
				if count == -2 {
					t.Error("continued without a retained snapshot")
					http.Error(w, "no snapshot", 400)
					return
				}
				if req.Snapshot != "pin" || len(req.After) != 2 || req.After[0] != "pos100" || req.After[1] != "page:100" {
					t.Error("invalid continuation", req.After)
				}
				hits := []any{map[string]string{"_id": "page:101"}}[:count-100]
				json.NewEncoder(w).Encode(map[string]any{"responses": []any{map[string]any{"status": 200, "remote_snapshot": "pin", "hits": map[string]any{"hits": hits}}}})
				return
			}
			hits := make([]any, 100)
			for i := range hits {
				hits[i] = map[string]any{"_sort": []string{fmt.Sprint("pos", i+1), fmt.Sprint("page:", i+1)}}
			}
			hits[0].(map[string]any)["_source"] = map[string]any{"provenance": map[string]any{"page_number": 1, "quality": map[string]any{"version": 1, "status": "accepted"}, "tasks": map[string]string{"ocr": "partial"}}}
			snapshot := "pin"
			if count == -2 {
				snapshot = ""
			}
			fmt.Fprintf(w, `{"responses":[{"status":200,"remote_snapshot":%q,"hits":{"hits":`, snapshot)
			json.NewEncoder(w).Encode(hits)
			fmt.Fprint(w, `}}]}`)
		}))
		o := adminOps{client: srv.Client(), collection: explorerCollection{tableURL: srv.URL}}
		p, _ := selectPipeline("v1")
		result, err := o.discover(t.Context(), p, "")
		srv.Close()
		if count < 0 {
			if err == nil {
				t.Fatal("accepted partial response")
			}
			continue
		}
		b, _ := json.Marshal(result)
		if err != nil || strings.Contains(string(b), `"partial_inventory":1`) != (count > 100) || !strings.Contains(string(b), `"unknown":99`) || !strings.Contains(string(b), `"partial":true`) {
			t.Fatal(err, string(b))
		}
	}
}

func TestPublicPassageEvidence(t *testing.T) {
	for _, tc := range []struct {
		offset int
		text   string
		want   bool
	}{{4, "red", true}, {2, "red", false}, {4, "bad", false}} {
		raw := json.RawMessage(fmt.Sprintf(`{"hits":[{"_id":"ok","hierarchy":{"matches":[{"_source":{"text":"🦊red"},"_highlights":{"text":[{"text":"%s","offset":%d,"spans":[{"start":0,"end":3}]}],"private":[]}}]}}]}`, tc.text, tc.offset))
		got, err := publicHits(raw, 1)
		if err != nil || strings.Contains(string(got), "private") || strings.Contains(string(got), "_highlights") != tc.want {
			t.Fatal(err, string(got))
		}
	}
}

func TestPublicSourceRegistry(t *testing.T) {
	cs := collectionFixture(t, "https://db.invalid")
	cs = append(cs, explorerCollection{ID: "images", Profile: "images", Table: "photos"})
	m := http.NewServeMux()
	if err := registerGrep(m, nil, cs, ""); err != nil {
		t.Fatal(err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("unexpected credential")
		}
		rec := httptest.NewRecorder()
		m.ServeHTTP(rec, r)
		w.WriteHeader(rec.Code)
		fmt.Fprint(w, strings.ReplaceAll(rec.Body.String(), platformURL, "http://"+r.Host))
	}))
	defer server.Close()
	origin := server.URL
	for query, count := range map[string]int{"": 1, "?collection=all": 3, "?collection=audio": 1, "?collection=images": 1} {
		rec := callSurface(m, "GET", "/v1/grep.json"+query, "")
		if rec.Code != 200 || strings.Count(rec.Body.String(), `"table":`) != count || strings.Contains(rec.Body.String(), "audio_table") {
			t.Fatal(rec.Body.String())
		}
	}
	if rec := callSurface(m, "GET", "/v1/grep.json?collection=hidden", ""); rec.Code != 404 {
		t.Fatal(rec.Code)
	}
	binary := os.Getenv("GREPSTEIN_TEST_GREPAF")
	if binary == "" {
		t.Skip("set GREPSTEIN_TEST_GREPAF")
	}
	root := t.TempDir()
	run := func(success bool, args ...string) string {
		cmd := exec.CommandContext(t.Context(), binary, args...)
		cmd.Env = append(os.Environ(), "XDG_CONFIG_HOME="+root, "GREPAF_TABLE_TOKEN=fixture")
		out, err := cmd.CombinedOutput()
		if success != (err == nil) {
			t.Fatalf("%v %v %s", args, err, out)
		}
		return string(out)
	}
	run(true, "source", "add", "archive", origin+"/v1/grep.json?collection=all")
	run(false, "source", "add", "archive", origin+"/v1/grep.json")
	bounce := httptest.NewServer(http.RedirectHandler(origin+"/v1/grep.json", http.StatusFound))
	defer bounce.Close()
	run(false, "source", "add", "redirected", bounce.URL+"/v1/grep.json")
	redirect := httptest.NewServer(m)
	defer redirect.Close()
	run(false, "source", "add", "foreign", redirect.URL+"/v1/grep.json")
	run(false, "source", "add", "../bad", origin+"/v1/grep.json")
	if run(true, "source", "list") != "archive\n" {
		t.Fatal("missing source")
	}
	run(true, "source", "remove", "archive")
	if run(true, "source", "list") != "" {
		t.Fatal("stale source")
	}
}

func TestReleaseAccess(t *testing.T) {
	id := "2026-12-18.1"
	path := "/releases/" + id + "/objects/sha256/" + strings.Repeat("b", 64) + ".pdf"
	enabled := false
	transport := nativeBrowserTransport(func(r *http.Request) (*http.Response, error) {
		result := "ok"
		status := 200
		switch {
		case strings.HasSuffix(r.URL.Path, "/releases.json"):
			result = `{"releases":["2026-12-18.1"],"latest":"2026-12-18.1"}`
		case r.Method == "HEAD" && strings.HasSuffix(r.URL.Path, path):
			if r.URL.Path != "/example"+path {
				t.Errorf("wrong membership endpoint %s", r.URL)
			}
			if !enabled {
				status = 404
			}
		case strings.Contains(r.URL.Path, "/objects/sha256/") && !strings.Contains(r.URL.Path, "/releases/"):
			if r.Header.Get("Range") != "bytes=0-1" {
				t.Fatal("missing range")
			}
			status = 206
		default:
			t.Fatal(r.URL)
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(result)), Header: make(http.Header)}, nil
	})
	h := distribution(&http.Client{Transport: transport}, "example")
	for _, p := range []string{path, strings.TrimPrefix(path, "/releases/"+id), "/releases/2026-12-18.2/manifest.json", "/private/approval.json"} {
		if w := callSurface(h, "GET", p, ""); w.Code != 404 {
			t.Fatal(p, w.Code)
		}
	}
	enabled = true
	r := httptest.NewRequest("GET", path, nil)
	r.Header.Set("Range", "bytes=0-1")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 206 || w.Body.String() != "ok" {
		t.Fatal(w.Code)
	}
}

func TestPublicAudioAndPartialScans(t *testing.T) {
	got, err := publicHits([]byte(`{"hits":[{"_id":"d","hierarchy":{"matches":[{"hierarchy":{"ancestors":{"unit":{"provenance":{"transcript_spans":[{"start_ms":0,"end_ms":5200,"private":"secret"},{"start_ms":2100,"end_ms":3800}]}}}}}]}}]}`), 1)
	if err != nil || strings.Contains(string(got), "secret") || !strings.Contains(string(got), `"end_time_ms":5200`) || !strings.Contains(string(got), `"start_time_ms":0`) {
		t.Fatal(err, string(got))
	}
	h := platformFixture(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"responses":[{"status":200,"remote_snapshot":"live","errors":["failed shard"],"hits":{"hits":[]}}]}`)
	})
	if w := callSurface(h, "POST", "/v1/tables/pdf/query", `{"limit":1,"query":{"match_all":{}},"order_by":[{"field":"_id"}]}`); w.Code != 502 {
		t.Fatal(w.Code, w.Body)
	}
}
func TestPublicPDFSelector(t *testing.T) {
	m := http.NewServeMux()
	if err := registerGrep(m, nil, []explorerCollection{{ID: "records", Profile: "pdf"}}, ""); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"pdf", "records"} {
		if w := callSurface(m, "GET", "/v1/grep.json?collection="+id, ""); w.Code != 200 || !strings.Contains(w.Body.String(), `"table":"pdf"`) {
			t.Fatal(w.Body)
		}
	}
}
func TestReleaseHTTP2(t *testing.T) {
	transport := nativeBrowserTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method != "HEAD" || r.URL.Path != "/example/coverage.json" {
			t.Error(r.URL, r.Method)
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Length": {"45000000"}}, Body: http.NoBody}, nil
	})
	srv := httptest.NewUnstartedServer(nil)
	srv.Config = dataServer("", distribution(&http.Client{Transport: transport}, "example"))
	srv.Start()
	defer srv.Close()
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	client := http.Client{Transport: &http.Transport{Protocols: protocols}, Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	resp, err := client.Head(srv.URL + "/coverage.json")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.ProtoMajor != 2 || resp.StatusCode != 200 || resp.ContentLength != 45000000 {
		t.Fatal(resp)
	}
}

func TestGeneratedCaptionIsolation(t *testing.T) {
	t.Setenv("GREPSTEIN_GREP_PIPELINE", "")
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q map[string]any
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
			t.Error(err)
		}
		if q["full_text_index"] != "document_text" {
			t.Errorf("default search included %v", q)
		}
		fmt.Fprint(w, `{"responses":[{"status":200,"hits":{"hits":[]}}]}`)
	}))
	defer ts.Close()
	cs, err := parseExplorerCollections(ts.URL, "", `[{"id":"pdf","profile":"pdf","table":"docs"},{"id":"visual","table":"docs","profile":"captions","text_index":"document_text_captions_v1"}]`)
	if err != nil {
		t.Fatal(err)
	}
	h, err := platformHandler(cs, ts.Client(), explorerCollectionsHandler(cs, ts.Client(), "", nil))
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/v1/grep.json", "/v1/grep.json?collection=all", "/v1/grep.json?collection=visual", "/v1/grep.json?collection=combined:visual", "/v1/search?collection=all&q=test"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 200 {
			t.Fatalf("%s %d %s", path, w.Code, w.Body)
		}
		for _, want := range []string{`"generated":true`, `document_units_captions_v1`, `"purpose":"caption"`} {
			if strings.Contains(w.Body.String(), want) != strings.HasSuffix(path, "visual") {
				t.Fatalf("%s: %s", path, w.Body)
			}
		}
	}
	if _, err = cs[1].query("test", "semantic"); err == nil {
		t.Fatal("semantic fallback to literal index")
	}
}

func TestCaptionTraversalLocation(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := `{"responses":[{"status":200,"remote_snapshot":"s","hits":{"hits":[{"_id":"m","_source":{"text":"Car","provenance":{"method":"visual_description","tasks":{"captioning":"completed","ocr":"private","private":1},"text_regions":[{"bbox":[0,1,5,6],"span":[0,3],"private":"hide"}]}},"hierarchy":{"artifact":{"name":"document_units_captions_v1"},"parent_doc_key":"doc"}}]}}]}`
		var req grepRequest
		json.NewDecoder(r.Body).Decode(&req)
		if req.Limit == 2 {
			body = strings.Replace(body, `"Car"`, `""`, 1)
		}
		fmt.Fprint(w, body)
	}))
	defer ts.Close()
	cs, err := parseExplorerCollections(ts.URL, "", `[{"id":"pdf","profile":"pdf","table":"docs"},{"id":"visual","table":"docs","profile":"captions","text_index":"document_text_captions_v1"}]`)
	if err != nil {
		t.Fatal(err)
	}
	h := http.NewServeMux()
	if err := registerGrep(h, ts.Client(), cs, ""); err != nil {
		t.Fatal(err)
	}
	request := `{"limit":1,"order_by":[{"field":"_hierarchy.position"}],"remote_snapshot":"s","hierarchy":{"children":{"parent":{"level":"source","ids":["doc"]},"level":"member","artifact":"document_units_captions_v1"}}}`
	w := callSurface(h, "POST", "/v1/tables/visual/query", request)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"captioning":"completed"`) || !strings.Contains(w.Body.String(), `"span":[0,3]`) || strings.Contains(w.Body.String(), "private") {
		t.Fatal(w.Code, w.Body.String())
	}
	w = callSurface(h, "POST", "/v1/tables/visual/query", strings.Replace(request, `"limit":1`, `"limit":2`, 1))
	if w.Code != 200 || strings.Contains(w.Body.String(), "text_regions") {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestSealedPublicationJobsBindBothDirections(t *testing.T) {
	for _, action := range publicationActions {
		job := "grepstein-v3-preserved-" + action
		dest, expected, err := publicationTarget(action, "v3_preserved", job)
		if err != nil || action == "restore" && (dest != "v1" || expected != "document_text_v3_preserved") || action != "restore" && (dest != "v3_preserved" || expected != "document_text") {
			t.Fatal(action, dest, expected, err)
		}
		args := strings.Join(publicationArguments(action, dest, expected, "execution"), " ")
		if strings.Contains(args, "--coverage available") != (action != "restore") || strings.Contains(strings.Join(publicationArguments(action, "v2", corpusTextIndex, "legacy"), " "), "--coverage") {
			t.Fatalf("wrong sealed coverage for %s", action)
		}
		if _, _, err := publicationTarget(action, "v3_preserved", "grepstein-"+action); err == nil {
			t.Fatal("legacy job dispatched")
		}
		if _, _, err := publicationTarget(action, "", job); err == nil {
			t.Fatal("unconfigured v3 job dispatched")
		}
		if _, _, err := publicationTarget(action, "", "grepstein-"+action); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"v1", "v3", "captions_v1", "unapproved"} {
		if _, err := publicationPipelineName(name); err == nil {
			t.Fatal(name)
		}
	}
}

func TestOpenQualifiedReviewPage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/tables/docs/documents/example" {
			t.Error(r.Method, r.URL)
		}
		sendJSON(w, map[string]any{"version": strings.Repeat("a", 64) + ":1", "mime_type": "application/pdf", "metadata": map[string]any{"page_start": 4, "page_end": 6, "original_pages": 10}})
	}))
	defer srv.Close()
	o := adminOps{collection: explorerCollection{ID: "pdf", tableURL: srv.URL + "/tables/docs"}, client: srv.Client()}
	cmd := operation{Action: "review-page", Pipeline: "v3_preserved", ID: "example", Page: "5"}
	out, err := o.execute(t.Context(), cmd, false)
	if err != nil || out.(map[string]any)["page"] != 5 {
		t.Fatal(out, err)
	}
	for _, n := range []string{"0", "-1", "3", "7", "05", ""} {
		cmd.Page = n
		if _, err := o.execute(t.Context(), cmd, false); err == nil {
			t.Fatal("accepted original page", n)
		}
	}
}

func TestReviewerScriptsShareVerificationScope(t *testing.T) {
	var scripts bytes.Buffer
	writeReviewerScripts(&scripts)
	if !strings.HasPrefix(scripts.String(), `globalThis.grepsteinReviewGenerations=["v2","v3","v3_preserved"];`) {
		t.Fatal("wrong transcript review scope")
	}
}

func TestReviewPageReportsMissingInputPrivately(t *testing.T) {
	for _, tc := range []struct{ query, want string }{
		{"pipeline=v3_preserved&id=private.doc&page=", "original PDF page number"},
		{"pipeline=v3_preserved&id=&page=1", "full Document ID"},
		{"pipeline=v1&id=private.doc&page=1", "v2, v3, v3_preserved"},
		{"pipeline=unknown&id=private.doc&page=1", "v2, v3, v3_preserved"},
	} {
		req := httptest.NewRequest("GET", "/api/operations?action=review-page&"+tc.query, nil)
		for _, signed := range []bool{false, true} {
			rec := httptest.NewRecorder()
			if signed {
				req = req.WithContext(context.WithValue(req.Context(), iapIdentity{}, "reviewer@antfly.io"))
			}
			adminOps{}.ServeHTTP(rec, req)
			if !signed && rec.Code != 403 || signed && (rec.Code != 400 || !strings.Contains(rec.Body.String(), tc.want) || strings.Contains(rec.Body.String(), "private.doc")) {
				t.Fatal(rec.Code, rec.Body)
			}
		}
	}
}

func TestDiscoveryRechecksRetainedAlternatePrivately(t *testing.T) {
	for _, tc := range []struct {
		suggestion string
		disputed   bool
	}{{"Weekends only\nAB12345678", true}, {"Weekdays only\nAB12345678", false}} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			if strings.Contains(string(body), "match_all") {
				fmt.Fprint(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"doc:1"}]}}]}`)
				return
			}
			frame, literal := "", ""
			if strings.Contains(string(body), "provenance.grounded_page_json") {
				frame = fmt.Sprintf(`{"version":1,"width":500,"height":900,"recovery_reader":"alternate","candidates":[{"text":%q,"box":[0,0,500,900]}]}`, tc.suggestion)
				literal = "Weekdays only\nAB12345678"
			}
			fmt.Fprintf(w, `{"responses":[{"status":200,"hits":{"hits":[{"_source":{"text":%q,"provenance":{
                "page_number":1,"method":"ocr_retained","ocr_attempted":true,"ocr_used":true,
                "tasks":{"ocr":"completed"},"quality":{"status":"accepted","version":1},
                "ocr_rendered_width":500,"ocr_rendered_height":900,"grounded_page_json":%q,
                "ocr_recovery":{"route":"quality_retry","outcome":"review","calls":1,"configured_model_sha256":%q}
            }}}]}}]}`, literal, frame, reviewHash([]byte("alternate")))
		}))
		o := adminOps{client: srv.Client(), collection: explorerCollection{tableURL: srv.URL + "/tables/docs"}}
		p, _ := selectPipeline("v3_preserved")
		result, err := o.discover(t.Context(), p, "")
		srv.Close()
		b, _ := json.Marshal(result)
		if err != nil || strings.Contains(string(b), "AB12345678") || strings.Contains(string(b), "grounded_page_json") ||
			strings.Contains(string(b), "literal_disagreement") != tc.disputed || strings.Contains(string(b), `"needs_review":1`) != tc.disputed {
			t.Fatal(err, string(b))
		}
	}
}

func TestDiscoverySplitsLargeAlternateEvidence(t *testing.T) {
	for _, changed := range []bool{false, true} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				Limit    int
				Fields   []string
				After    []string `json:"search_after"`
				Snapshot string   `json:"remote_snapshot"`
			}
			if json.NewDecoder(r.Body).Decode(&req) != nil {
				t.Error("bad request")
				return
			}
			if req.Limit == 4 {
				fmt.Fprint(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"doc:1"}]}}]}`)
				return
			}
			grounding := strings.Contains(strings.Join(req.Fields, ","), "grounded_page_json")
			if r.Header.Get("Prefer") != "retained-snapshot" || (grounding || req.After != nil) && req.Snapshot != "cut" {
				t.Error("unpinned discovery", req)
			}
			snapshot := "cut"
			n := req.Limit
			switch {
			case req.After != nil:
				if grounding || req.Limit != 50 || len(req.After) != 2 || req.After[0] != "pos50" || req.After[1] != "page:50" {
					t.Error("bad continuation", req)
				}
				if changed {
					snapshot = "changed"
				}
				n = 1
			case grounding && req.Limit == 100:
				fmt.Fprint(w, `{"responses":[{"status":413}]}`)
				return
			case grounding && req.Limit != 50 || !grounding && req.Limit != 100:
				t.Error("unexpected evidence window", req)
				return
			}
			hits := make([]any, n)
			for i := range hits {
				hits[i] = map[string]any{"_sort": []string{fmt.Sprint("pos", i+1), fmt.Sprint("page:", i+1)}, "_source": map[string]any{"provenance": map[string]any{"quality": map[string]any{"version": 1, "status": "accepted"}}}}
			}
			if req.After == nil {
				src := map[string]any{"provenance": map[string]any{
					"method": "ocr_retained", "page_number": 1, "tasks": map[string]string{"ocr": "completed"},
					"quality": map[string]any{"version": 1, "status": "accepted"}, "ocr_recovery": map[string]any{"outcome": "review"},
				}}
				if grounding {
					src["text"] = "private transcript"
					object(src["provenance"])["grounded_page_json"] = "private invalid receipt"
				}
				hits[0].(map[string]any)["_source"] = src
			}
			fmt.Fprintf(w, `{"responses":[{"status":200,"remote_snapshot":%q,"hits":{"hits":`, snapshot)
			json.NewEncoder(w).Encode(hits)
			fmt.Fprint(w, `}}]}`)
		}))
		o := adminOps{client: srv.Client(), collection: explorerCollection{tableURL: srv.URL}}
		p, _ := selectPipeline("v3_preserved")
		result, err := o.discover(t.Context(), p, "")
		srv.Close()
		if changed {
			if err == nil || !strings.Contains(err.Error(), "snapshot changed") || result != nil {
				t.Fatal("mixed inventory", err, result)
			}
			continue
		}
		b, _ := json.Marshal(result)
		if err != nil || strings.Contains(string(b), "private") || !strings.Contains(string(b), `"accepted":50`) || !strings.Contains(string(b), `"needs_review":1`) || !strings.Contains(string(b), `"ocr":"partial"`) {
			t.Fatal(err, string(b))
		}
	}
}

func TestDiscoveryDropsPrivatePayloadBetweenWindows(t *testing.T) {
	for _, corrected := range []bool{false, true} {
		big := strings.Repeat("private", 65536)
		call := 0
		units, err := inventoryUnits(map[string]any{"fields": []string{"provenance.ocr_output_quality"}}, corrected, func(body map[string]any) ([]map[string]any, error) {
			if body["limit"].(int) > 1 {
				return nil, errCorpusResponseTooLarge
			}
			call++
			if call > 2 {
				return nil, nil
			}
			prov := map[string]any{"ocr_output_quality": big, "native_text_diagnostics": big, "grounded_page_json": big, "review_crop": "untrusted"}
			if call == 2 {
				prov["ocr_output_quality"] = `{"pdf_evidence":{"reader_output":"LABEL","review_crop":true}}`
				prov["ocr_recovery"] = map[string]any{"route": "photo", "outcome": "review"}
			}
			return []map[string]any{{"_sort": []any{"pos", fmt.Sprint(call)}, "_source": map[string]any{"text": big, "provenance": prov}}}, nil
		})
		raw, _ := json.Marshal(units)
		if err != nil || len(units) != 2 || len(raw) > 1024 || bytes.Contains(raw, []byte("private")) || bytes.Contains(raw, []byte("untrusted")) || !bytes.Contains(raw, []byte("LABEL")) {
			t.Fatal(err, len(units), len(raw))
		}
	}
}

func TestDiscoveryRejectsRepeatedContinuation(t *testing.T) {
	_, err := inventoryUnits(map[string]any{"fields": []string{"text"}}, true, func(body map[string]any) ([]map[string]any, error) {
		if body["limit"].(int) > 1 {
			return nil, errCorpusResponseTooLarge
		}
		return []map[string]any{{"_sort": []any{"position", "page:1"}}}, nil
	})
	if err == nil {
		t.Fatal("counted the same page repeatedly")
	}
}

func TestDiscoveryChecksScanProofAndRetiresPrivateFields(t *testing.T) {
	for _, change := range []string{"", "text", "diagnostics"} {
		calls := 0
		rows, err := inventoryUnits(map[string]any{"fields": []string{"provenance.method"}}, true, func(body map[string]any) ([]map[string]any, error) {
			calls++
			row := scanPageWithReader("connections/models/models/org/reader@" + strings.Repeat("b", 40))
			switch change {
			case "text":
				row["text"] = "different text"
			case "diagnostics":
				object(object(row["provenance"])["native_text_diagnostics"])["unpositioned_spans"] = 1
			}
			if calls == 1 {
				delete(row, "text")
				delete(object(row["provenance"]), "grounded_page_json")
			}
			return []map[string]any{{"_source": row}}, nil
		})
		if err != nil || len(rows) != 1 || calls != 2 {
			t.Fatalf("inventory: %d %v", calls, err)
		}
		src := object(rows[0]["_source"])
		p := object(src["provenance"])
		if (object(p["quality"])["status"] == "accepted") != (change == "") || p["ocr_output_quality"] != nil || p["grounded_page_json"] != nil || src["text"] != nil {
			t.Fatal("incorrect or unfiltered scan evidence")
		}
	}
}

func TestReviewPriorityPreservesMixedWarnings(t *testing.T) {
	for _, tc := range []struct {
		reasons any
		want    int
	}{
		{[]string{"unverified_text_layer"}, 2}, {[]any{"footer_only"}, 3},
		{[]any{"footer_only", "literal_disagreement"}, 1}, {[]string{"uncovered_text_regions"}, 1},
	} {
		item := map[string]any{"status": "needs_review", "recovery_interruption": "", "reasons": tc.reasons}
		if reviewPriority(item) != tc.want {
			t.Fatal(tc)
		}
		item["failed_ocr"] = true
		if reviewPriority(item) != 0 {
			t.Fatal("demoted failure")
		}
	}
}
