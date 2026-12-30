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
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const testExplorerCollections = `[{"id":"pdf","label":"PDF records","table":"pdf_table","profile":"pdf"},{"id":"audio","label":"Audio recordings","table":"audio_table","profile":"transcription"}]`

func TestExplorerLiveness(t *testing.T) {
	for _, handler := range []http.Handler{
		explorerHandler("https://example.invalid", nil),
		explorerCollectionsHandler(collectionFixture(t, "https://example.invalid"), nil, "", nil),
	} {
		for _, route := range []string{"/healthz", "/api/health"} {
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, route, nil))
			if w.Code != http.StatusOK || w.Body.String() != "ok" {
				t.Fatalf("%s returned %d %q", route, w.Code, w.Body.String())
			}
		}
	}
}

func collectionFixture(t *testing.T, endpoint string) []explorerCollection {
	t.Helper()
	c, err := parseExplorerCollections(endpoint, "ignored", testExplorerCollections)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func TestExplorerCollectionsRejectUnscopedConfiguration(t *testing.T) {
	for _, raw := range []string{`[]`, `null`, testExplorerCollections + ` {}`, `[{"id":"all","table":"records","profile":"pdf"}]`, `[{"id":"audio","table":"../private","profile":"transcription"}]`, `[{"id":"pdf","table":"records","profile":"unknown"}]`, `[{"id":"pdf","table":"records"}]`, `[{"id":"pdf","table":"records","profile":"pdf","api_key":"token"}]`, `[{"id":"pdf","table":"records","profile":"pdf"},{"id":"pdf","table":"audio","profile":"transcription"}]`, `[{"id":"pdf","table":"records","profile":"pdf"},{"id":"audio","table":"records","profile":"transcription"}]`} {
		if _, err := parseExplorerCollections("https://native.test/db/v1", "records", raw); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
	for _, endpoint := range []string{"https://user:password@native.test/db/v1", "file:///etc/passwd", "https://native.test/db/v1?secret=value"} {
		if _, err := parseExplorerCollections(endpoint, "records", testExplorerCollections); err == nil {
			t.Error("accepted unsafe endpoint")
		}
	}
}
func TestExplorerCollectionSearchBoundsScopeAndTiming(t *testing.T) {
	t.Setenv("ANTFLY_API_KEY", "read-only-fixture")
	t.Setenv("GREPSTEIN_REVIEW_API_KEY", "writer")
	var requests atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer read-only-fixture" {
			t.Error("wrong credential or method")
		}
		if r.URL.Path != "/tables/pdf_table/query" && r.URL.Path != "/tables/audio_table/query" {
			t.Error("escaped configured tables")
		}
		var payload map[string]any
		json.NewDecoder(r.Body).Decode(&payload)
		if data, _ := json.Marshal(payload); strings.Contains(string(data), "text_regions") {
			t.Error("eager geometry")
		}
		if payload["limit"] != float64(21) {
			t.Error("combined source result bound changed")
		}
		if strings.Contains(r.URL.Path, "audio_table") {
			raw, _ := json.Marshal(payload["hierarchy"])
			if !strings.Contains(string(raw), "provenance.start_time_ms") || !strings.Contains(string(raw), "provenance.end_time_ms") {
				t.Error("audio citations lost temporal evidence")
			}
		}
		fmt.Fprint(w, `{"responses":[{"hits":{"hits":[]}}]}`)
	}))
	defer upstream.Close()
	h := explorerCollectionsHandler(collectionFixture(t, upstream.URL), upstream.Client(), "", nil)
	out := httptest.NewRecorder()
	h.ServeHTTP(out, httptest.NewRequest("GET", "/api/search?q=hello&collection=all&table=private&limit=999999", nil))
	if out.Code != 200 || requests.Load() != 2 || strings.Contains(out.Body.String(), "read-only-fixture") {
		t.Fatal("combined scoped search failed", out.Code)
	}
	var result struct {
		Responses []struct {
			Collection struct {
				ID      string `json:"id"`
				Profile string `json:"profile"`
			} `json:"collection"`
		} `json:"responses"`
	}
	if err := json.Unmarshal(out.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Responses) != 2 || result.Responses[0].Collection.ID != "pdf" || result.Responses[1].Collection.Profile != "transcription" {
		t.Fatal("collection identity lost")
	}
	for _, p := range []string{"/api/search?q=hello&collection=private", "/original?id=x&collection=all", "/pdf?id=x&collection=audio"} {
		out = httptest.NewRecorder()
		h.ServeHTTP(out, httptest.NewRequest("GET", p, nil))
		if out.Code < 400 {
			t.Error("accepted invalid collection/path", p)
		}
	}
	if requests.Load() != 2 {
		t.Fatal("invalid request reached upstream")
	}
	for _, method := range []string{"POST", "DELETE", "PUT"} {
		out = httptest.NewRecorder()
		h.ServeHTTP(out, httptest.NewRequest(method, "/api/search?q=x", nil))
		if out.Code != 405 {
			t.Error("accepted mutation")
		}
	}
}
func TestExplorerCombinedFailureCancelsSiblingWithoutFalseSuccess(t *testing.T) {
	started := make(chan struct{})
	cancelled := make(chan struct{})
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		r.Body.Close()
		if strings.Contains(r.URL.Path, "audio_table") {
			close(started)
			select {
			case <-r.Context().Done():
				close(cancelled)
			case <-release:
			}

			return
		}
		<-started
		http.Error(w, "fixture failure", 500)
	}))
	defer upstream.Close()
	defer close(release)
	h := explorerCollectionsHandler(collectionFixture(t, upstream.URL), upstream.Client(), "", nil)
	out := httptest.NewRecorder()
	h.ServeHTTP(out, httptest.NewRequest("GET", "/api/search?q=x", nil))
	if out.Code != 502 {
		t.Fatal("partial response reported success")
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("failed aggregate left sibling running")
	}
}
func TestExplorerMalformedOrFailedNativeQueryNeverLooksEmpty(t *testing.T) {
	for _, body := range []string{`null`, `{}`, `{"responses":[]}`, `{"responses":[null]}`, `{"responses":[{"error":"unavailable"}]}`, `{"errors":["unavailable"]}`} {
		client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) { return response(200, body), nil })}
		h := explorerCollectionsHandler(collectionFixture(t, "https://native.test"), client, "", nil)
		out := httptest.NewRecorder()
		h.ServeHTTP(out, httptest.NewRequest("GET", "/api/search?q=x", nil))
		if out.Code != 502 {
			t.Errorf("accepted invalid query response %s", body)
		}
	}
}
func TestAudioOriginalRangeHeadAndProfileBoundaries(t *testing.T) {
	t.Setenv("ANTFLY_API_KEY", "read-only-fixture")
	source := "gs://private-originals/objects/sha256/" + strings.Repeat("a", 64) + ".m4a?generation=123"
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/tables/audio_table/documents/record" || r.Header.Get("Authorization") != "Bearer read-only-fixture" {
			t.Error("unscoped native lookup")
		}
		raw, _ := json.Marshal(map[string]any{"original_url": source})
		return response(200, string(raw)), nil
	})}
	var reads atomic.Int32
	storage := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		reads.Add(1)
		if r.Header.Get("Authorization") != "" || r.URL.Host != "storage.googleapis.com" || r.URL.Query().Get("generation") != "123" || r.Header.Get("Accept-Encoding") != "identity" {
			t.Error("storage credential/generation boundary failed")
		}
		if r.Method == "HEAD" {
			res := response(200, "")
			res.Header.Set("Content-Length", "100")
			return res, nil
		}
		if r.Header.Get("Range") == "bytes=200-" {
			res := response(416, "private")
			res.Header.Set("Content-Length", "7")
			res.Header.Set("Content-Range", "bytes */100")
			return res, nil
		}
		if r.Header.Get("Range") != "bytes=2-5" {
			t.Error("audio seek range lost")
		}
		res := response(206, "data")
		res.Header.Set("Content-Range", "bytes 2-5/100")
		return res, nil
	})}
	h := explorerCollectionsHandler(collectionFixture(t, "https://native.test"), client, "private-originals", func(context.Context) (*http.Client, error) { return storage, nil })
	req := httptest.NewRequest("GET", "/original?id=record&collection=audio", nil)
	req.Header.Set("Range", "bytes=2-5")
	out := httptest.NewRecorder()
	h.ServeHTTP(out, req)
	if out.Code != 206 || out.Body.String() != "data" || out.Header().Get("Content-Type") != "audio/mp4" || out.Header().Get("Content-Range") == "" {
		t.Fatal("audio seeking failed", out.Code)
	}
	out = httptest.NewRecorder()
	h.ServeHTTP(out, httptest.NewRequest("HEAD", "/original?id=record&collection=audio", nil))
	if out.Code != 200 || out.Body.Len() != 0 || out.Header().Get("Content-Length") != "100" {
		t.Fatal("HEAD fetched/wrote media body")
	}
	if storage.Timeout != 0 {
		t.Fatal("mutated shared storage client")
	}
	req.Header.Set("Range", "bytes=0-2,4-6")
	out = httptest.NewRecorder()
	h.ServeHTTP(out, req)
	if out.Code != 416 || reads.Load() != 2 {
		t.Fatal("multipart range accepted")
	}
	req.Header.Set("Range", "bytes=200-")
	out = httptest.NewRecorder()
	h.ServeHTTP(out, req)
	if out.Code != 416 || out.Body.Len() != 0 || out.Header().Get("Content-Length") != "" || out.Header().Get("Content-Range") != "bytes */100" {
		t.Fatal("invalid unsatisfied range response", out)
	}
	for _, bad := range []string{strings.Replace(source, ".m4a", ".pdf", 1), strings.Replace(source, "private-originals", "another-bucket", 1), strings.Replace(source, "generation=123", "generation=123&generation=456", 1)} {
		source = bad
		req.Header.Del("Range")
		out = httptest.NewRecorder()
		h.ServeHTTP(out, req)
		if out.Code != 404 || reads.Load() != 3 {
			t.Fatal("source escaped audio profile")
		}
	}
}
func TestProfileMediaTypesAndGraphLimits(t *testing.T) {
	for _, ext := range []string{"wav", "mp3", "m4a", "ogg", "opus", "aac", "aif", "aiff", "caf", "flac"} {
		u, _ := url.Parse("gs://originals/objects/sha256/" + strings.Repeat("b", 64) + "." + ext + "?generation=3")
		if profileOriginalContentType(u, "originals", "transcription") == "" || profileOriginalContentType(u, "originals", "pdf") != "" {
			t.Error("incorrect media profile", ext)
		}
	}
	payload, err := explorerCollection{Profile: "transcription"}.query("hello", "graph")
	if err != nil || payload["limit"] != 8 {
		t.Fatal("graph root bound changed")
	}
	// Graph edges belong to materialized per-unit source rows. Native URL
	// source IDs and grouped artifact hits are a different traversal domain.
	if payload["full_text_index"] != DefaultFullTextIndex || payload["full_text_search"].(map[string]any)["field"] != "content" {
		t.Fatal("graph anchors must search materialized graph-unit content")
	}
	if _, grouped := payload["hierarchy"]; grouped {
		t.Fatal("graph anchors must retain materialized row identities")
	}
}

func TestExplorerClientInteractionLogic(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("Node is required for explorer client interaction tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, node, "--test", "explorer_ui_test.mjs").CombinedOutput()
	if err != nil {
		t.Fatalf("explorer client interactions: %v\n%s", err, output)
	}
}

func TestExplorerGraphChecksConfigurationBeforeEmptyAnchors(t *testing.T) {
	for _, aggregate := range []bool{false, true} {
		for _, configured := range []bool{false, true} {
			t.Run(fmt.Sprintf("aggregate=%t/configured=%t", aggregate, configured), func(t *testing.T) {
				var lookups, queries atomic.Int32
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.Method == "GET" && r.URL.Path == "/tables/pdf_table/indexes/"+DefaultAutographIndex:
						lookups.Add(1)
						if !configured {
							http.NotFound(w, r)
							return
						}
						io.WriteString(w, `{"name":"autograph_relations","type":"graph"}`)
					case r.Method == "POST" && r.URL.Path == "/tables/pdf_table/query":
						queries.Add(1)
						io.WriteString(w, `{"responses":[{"status":200,"hits":{"hits":[]}}]}`)
					default:
						t.Errorf("unscoped graph request: %s %s", r.Method, r.URL.Path)
						http.Error(w, "unexpected request", 400)
					}
				}))
				defer upstream.Close()
				var handler http.Handler = explorerCollection{tableURL: upstream.URL + "/tables/pdf_table", Profile: "pdf"}.handler(upstream.Client(), "", nil)
				if aggregate {
					handler = explorerCollectionsHandler(collectionFixture(t, upstream.URL), upstream.Client(), "", nil)
				}
				out := httptest.NewRecorder()
				handler.ServeHTTP(out, httptest.NewRequest("GET", "/api/search?q=fixture&mode=graph&collection=pdf", nil))
				status, expectedQueries := 502, int32(0)
				if configured {
					status, expectedQueries = 200, 1
				} else if !strings.Contains(out.Body.String(), "not configured") {
					t.Fatal("missing graph configuration must be actionable")
				}
				if out.Code != status || queries.Load() != expectedQueries || lookups.Load() != 1 {
					t.Fatalf("status=%d lookups=%d queries=%d", out.Code, lookups.Load(), queries.Load())
				}
			})
		}
	}
}

func TestExplorerCollectionIndexIsolation(t *testing.T) {
	t.Setenv("GREPSTEIN_TEXT_INDEX", "global_should_never_apply")
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			if r.URL.Path != "/tables/pdf_table/index-aliases/document_search" {
				t.Errorf("unexpected %v", r.URL)
			}
			http.NotFound(w, r)
			return
		}
		calls.Add(1)
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		want := map[string]string{"/tables/pdf_table/query": "document_search", "/tables/audio_table/query": corpusTextIndex}[r.URL.Path]
		if want == "" || body["full_text_index"] != want {
			t.Errorf("%s got %v want %s", r.URL.Path, body["full_text_index"], want)
		}
		fmt.Fprint(w, `{"responses":[{"hits":{"hits":[]}}]}`)
	}))
	defer upstream.Close()
	raw := strings.Replace(testExplorerCollections, `"profile":"pdf"`, `"profile":"pdf","text_index":"document_search"`, 1)
	cs, err := parseExplorerCollections(upstream.URL, "ignored", raw)
	if err != nil {
		t.Fatal(err)
	}
	h := explorerCollectionsHandler(cs, upstream.Client(), "", nil)
	for _, path := range []string{"/api/collections", "/api/search?q=x&collection=pdf&text_index=override", "/api/search?q=x&collection=all&mode=text&full_text_index=override"} {
		out := httptest.NewRecorder()
		h.ServeHTTP(out, httptest.NewRequest("GET", path, nil))
		if out.Code != 200 || strings.Contains(out.Body.String(), "document_search") {
			t.Fatal(path, out.Code, out.Body.String())
		}
	}
	if calls.Load() != 3 {
		t.Fatal(calls.Load())
	}
	for _, mode := range []string{"graph", "semantic"} {
		body, err := cs[0].query("x", mode)
		if err != nil || body["full_text_index"] == "document_search" {
			t.Fatal(mode, err)
		}
	}
	for _, bad := range []string{"../other", "_private", "enrichments", "resolvers", strings.Repeat("a", 129)} {
		if _, err := parseExplorerCollections(upstream.URL, "ignored", strings.Replace(raw, "document_search", bad, 1)); err == nil {
			t.Error("accepted", bad)
		}
	}
}

func TestReviewCandidatesRequireMatchingReceiptAndRaster(t *testing.T) {
	var g pageGeometry
	g.Width, g.Height = 500, 900
	g.Grounding = `{"version":1,"width":500,"height":900,"recovery_reader":"alternate","candidates":[{"text":"OPEN","box":[1,2,30,50]}]}`
	g.Recovery.Route, g.Recovery.Outcome, g.Recovery.Calls = "detected", "review", 1
	g.Recovery.ModelHash = fmt.Sprintf("%x", sha256.Sum256([]byte("alternate")))
	// Interrupted detection retains the failed cursor and never grants
	// the first crop authority over a full page.
	interrupted := g
	interrupted.Recovery.Outcome = "failed"
	interrupted.Grounding = strings.Replace(g.Grounding, "1,2,30,50", "0,0,500,900", 1)
	for _, tc := range []struct {
		calls   int
		warning string
		want    bool
	}{
		{1, "; region_recovery=ReadRequestTimeout; region_calls=1", false},
		{1, "; region_recovery=RecoveryWindowElapsed; region_calls=1", true},
		{1, "; region_recovery=Timeout; region_preflight=true; region_calls=1", true},
		{1, "; region_recovery=Timeout; region_preflight=true; region_calls=1; region_recovery=Timeout; region_calls=1", false},
		{2, "; region_recovery=Timeout; region_calls=2", true},
		{2, "; region_recovery=Timeout; region_calls=1", false},
		{2, "; region_recovery=arbitrary; region_calls=2", false},
	} {
		interrupted.Recovery.Calls, interrupted.Warning = tc.calls, tc.warning
		if (interrupted.observedCrops() > 0) != tc.want {
			t.Fatalf("wrong preview projection for %q", tc.warning)
		}
		got := interrupted.reviewCandidates()
		if (got != nil) != tc.want || got != nil && (!got.Incomplete || got.WholePage || got.Draftable || !interrupted.alternateDisagrees("OPEN")) {
			t.Fatalf("invalid interrupted review for %q", tc.warning)
		}
	}
	full := g
	full.Recovery.Route = "quality_retry"
	if full.reviewCandidates() != nil {
		t.Fatal("full-page suggestion accepted crop geometry")
	}
	crop := full
	crop.Grounding = strings.Replace(full.Grounding, `"text":"OPEN"`, `"text":"OPEN","detail":{"width":90,"height":60,"dpi":240,"rotation_ccw":90,"code128":"OPEN","corroborated":true}`, 1)
	if got := crop.reviewCandidates(); got == nil || got.Items[0].Detail.Rotation != 90 {
		t.Fatal("missing rotated evidence")
	}
	for _, bad := range []string{strings.Replace(crop.Grounding, `"rotation_ccw":90`, `"rotation_ccw":45`, 1), strings.Replace(crop.Grounding, `"code128":"OPEN"`, `"code128":"OTHER"`, 1)} {
		v := crop
		v.Grounding = bad
		if v.reviewCandidates() != nil {
			t.Fatal("invalid recovery evidence")
		}
	}
	full.Grounding = strings.ReplaceAll(full.Grounding, "1,2,30,50", "0,0,500,900")
	if got := full.reviewCandidates(); got == nil || !got.WholePage {
		t.Fatal("missing valid full-page review")
	}
	for _, tc := range []struct {
		text string
		want bool
	}{
		{"OPEN EFTA00000027", true}, {"![An open door] EFTA00000027", false},
		{"OPEN EFTA00000028", false}, {"<td>![image](image_1.png)</td> EFTA00000027", false},
	} {
		v := full
		v.Grounding = strings.Replace(full.Grounding, `"version":1`, `"version":1,"draftable":true,"incomplete":true`, 1)
		v.Grounding = strings.Replace(v.Grounding, `"text":"OPEN"`, fmt.Sprintf(`"text":%q`, tc.text), 1)
		got := v.reviewCandidates()
		if got == nil || got.Draftable || got.Incomplete {
			t.Fatal("missing suggestion or trusted embedded properties")
		}
		got.compareOriginal("doj-01:EFTA00000027.pdf:p0000001", 1, &literalBaseline{pages: []string{tc.text}}, "OPEN EFTA00000027")
		if got == nil || !got.WholePage || got.Draftable != tc.want {
			t.Fatalf("incorrect full-page draft for %q: %+v", tc.text, got)
		}
	}
	detected := full
	detected.Recovery.Route = "detected"
	detected.Grounding = strings.Replace(full.Grounding, `"version":1`, `"version":1,"whole_page":true`, 1)
	if got := detected.reviewCandidates(); got == nil || got.WholePage {
		t.Fatal("detector claimed whole page authority")
	}
	for _, box := range []string{"[null,0,500,900]", "[0,0,500]", "[0,0,500,900,null]", "[0,0,500,900,1]"} {
		invalid := full
		invalid.Grounding = strings.Replace(full.Grounding, "[0,0,500,900]", box, 1)
		if invalid.reviewCandidates() != nil || !invalid.alternateDisagrees("OPEN") {
			t.Errorf("accepted malformed box %s as a whole page", box)
		}
	}
	fractional := g
	fractional.Grounding = strings.Replace(g.Grounding, "[1,2,30,50]", "[1.25,2,30,50]", 1)
	if got := fractional.reviewCandidates(); got == nil || got.Items[0].Box[0] != 1.25 {
		t.Error("lost fractional pixel geometry")
	}
	// A barcode must be a whole identifier, even for older receipts.
	// Preserve unconfirmed evidence for review without accepting it.
	for _, tc := range []struct {
		text, code                   string
		confirmed, visible, disputed bool
	}{
		{"OPEN", "OPEN", true, true, false},
		{"SN1234", "SN123", true, false, true},
		{"ASN123", "SN123", true, false, true},
		{"SN1234 SN123.", "SN123", true, true, false},
		{"SN1234", "SN123", false, true, true},
	} {
		v := full
		v.Grounding = strings.Replace(full.Grounding, `"text":"OPEN"`, fmt.Sprintf(`"text":%q,"detail":{"width":500,"height":900,"dpi":240,"rotation_ccw":0,"code128":%q,"corroborated":%t}`, tc.text, tc.code, tc.confirmed), 1)
		if (v.reviewCandidates() != nil) != tc.visible || v.alternateDisagrees(tc.text) != tc.disputed {
			t.Errorf("barcode receipt: %+v", tc)
		}
	}
	full.Recovery.Calls = 2
	crop.Recovery.Calls = 2
	if full.reviewCandidates() == nil || crop.reviewCandidates() != nil {
		t.Fatal("second call must restore the original full-page frame")
	}
	full.Recovery.Calls = 3
	if full.reviewCandidates() != nil {
		t.Fatal("accepted multiple full-page invocations")
	}
	if got := g.reviewCandidates(); got == nil || got.Items[0].Text != "OPEN" {
		t.Fatal(got)
	}
	for _, change := range []func(*pageGeometry){
		func(p *pageGeometry) { p.Width++ },
		func(p *pageGeometry) { p.Recovery.ModelHash = "bad" },
		func(p *pageGeometry) { p.Recovery.Outcome = "failed" },
		func(p *pageGeometry) { p.Recovery.Route = "photo" },
		func(p *pageGeometry) { p.Recovery.Calls = 0 },
		func(p *pageGeometry) { p.Grounding = strings.ReplaceAll(p.Grounding, "30,50", "30,950") },
		func(p *pageGeometry) {
			p.Grounding = strings.ReplaceAll(p.Grounding, "OPEN", strings.Repeat("a", 8193))
		},
	} {
		bad := g
		change(&bad)
		if bad.reviewCandidates() != nil {
			t.Fatal("invalid suggestion was returned")
		}
	}
}

func TestStagedPageIsOnlySelectableByAdmin(t *testing.T) {
	version := strings.Repeat("a", 64) + ":1"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			w.Header().Set("X-Antfly-Version", "1")
			fmt.Fprintf(w, `{"version":%q,"mime_type":"application/pdf","metadata":{"original_pages":1}}`, version)
			return
		}
		var request struct {
			Hierarchy struct {
				Children struct {
					Artifact string
					Alias    string `json:"index_alias"`
				}
			}
		}
		if json.NewDecoder(r.Body).Decode(&request) != nil {
			t.Error("invalid unit query")
			return
		}
		child := request.Hierarchy.Children
		artifact, transcript := "document_units_v1", "serving"
		if child.Artifact != "" {
			if child.Alias != "" || child.Artifact != "document_units_v3" {
				t.Error(child)
			}
			artifact, transcript = child.Artifact, "staged"
		} else if child.Alias != "document_search" {
			t.Error("missing serving alias")
		}
		fmt.Fprintf(w, `{"responses":[{"status":200,"hits":{"hits":[{"hierarchy":{"artifact":{"name":%q}},"_source":{"text":%q,"provenance":{"page_number":1,"page_bbox":[0,0,5,5]}}}]}}]}`, artifact, transcript)
	}))
	defer server.Close()
	c := explorerCollection{Profile: "pdf", tableURL: server.URL, TextIndex: "document_search"}
	for _, tc := range []struct {
		admin      bool
		generation string
		want       int
	}{{false, "v3", 200}, {true, "v3", 200}, {true, "unsupported", 409}} {
		req := httptest.NewRequest("GET", "/api/page-regions?id=x&page=1&pipeline="+tc.generation+"&version="+version, nil)
		if tc.admin {
			req = req.WithContext(context.WithValue(req.Context(), iapIdentity{}, "engineer@antfly.io"))
		}
		w := httptest.NewRecorder()
		c.pageRegions(server.Client()).ServeHTTP(w, req)
		if w.Code != tc.want || strings.Contains(w.Body.String(), "staged") != (tc.admin && tc.want == 200) {
			t.Fatalf("%v: %d %s", tc, w.Code, w.Body.String())
		}
	}
}

func TestPageRegionsRequiresConsistentTraversal(t *testing.T) {
	version := strings.Repeat("a", 64) + ":1"
	for _, tc := range []struct {
		name, index, first, second, cursor string
		want                               int
	}{
		{"alias revision cursor", "document_search", "", "", `["pos","key"]`, 200},
		{"live first page", "document_search", `"live_read":true,`, "", `["pos","key"]`, 409},
		{"live despite pin", "", `"remote_snapshot":"p",`, `"remote_snapshot":"p","live_read":true,`, `["pos","key"]`, 409},
		{"producer lacks pin", "", "", "", `["pos","key"]`, 409},
		{"empty position", "document_search", "", "", `["","key"]`, 409},
		{"late snapshot", "document_search", "", `"remote_snapshot":"p",`, `["pos","key"]`, 409},
		{"partial response", "document_search", "", `"errors":["failed shard"],`, `["pos","key"]`, 502},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					w.Header().Set("X-Antfly-Version", "1")
					fmt.Fprintf(w, `{"version":%q,"metadata":{"page_start":1,"page_end":2,"original_pages":2},"mime_type":"application/pdf"}`, version)
					return
				}
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
					return
				}
				if body["search_after"] == nil {
					fmt.Fprintf(w, `{"responses":[{"status":200,%s"hits":{"hits":[{"_sort":%s}]}}]}`, tc.first, tc.cursor)
					return
				}
				fmt.Fprintf(w, `{"responses":[{"status":200,%s"hits":{"hits":[{"_source":{"provenance":{"page_number":2,"page_bbox":[0,0,5,5]}}}]}}]}`, tc.second)
			}))
			defer srv.Close()
			c := explorerCollection{Profile: "pdf", tableURL: srv.URL, TextIndex: tc.index}
			w := httptest.NewRecorder()
			c.pageRegions(srv.Client())(w, httptest.NewRequest("GET", "/?id=x&page=2&version="+version, nil))
			if w.Code != tc.want || tc.want != 200 && strings.Contains(w.Body.String(), "box") {
				t.Fatalf("got %d, want %d", w.Code, tc.want)
			}
		})
	}
}

func TestPageRegions(t *testing.T) {
	version := strings.Repeat("a", 64) + ":1"
	revision := "1"
	queries := 0
	var stale atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			w.Header().Set("X-Antfly-Version", revision)
			fmt.Fprintf(w, `{"version":%q,"metadata":{"page_start":10,"page_end":11,"original_pages":11},"mime_type":"application/pdf"}`, version)
			return
		}
		queries++
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		raw, _ := json.Marshal(body)
		if !strings.Contains(string(raw), `"index_alias":"document_search"`) {
			t.Error("alias missing")
		}
		if queries%2 == 1 {
			if strings.Contains(string(raw), "text_regions") || strings.Contains(string(raw), "grounded_page_json") {
				t.Error("large cursor projection")
			}
			fmt.Fprint(w, `{"responses":[{"status":200,"remote_snapshot":"pin","hits":{"hits":[{"_sort":["a","b"]}]}}]}`)
			return
		}
		if body["remote_snapshot"] != "pin" || body["search_after"] == nil {
			t.Error("lost cursor")
		}
		if stale.Load() {
			revision = "2"
		}
		if strings.Contains(string(raw), "grounded_page_json") != (queries == 2) {
			t.Error("unexpected grounding projection")
		}
		grounding := `{"version":1,"width":500,"height":900,"recovery_reader":"alternate","generated":[{"text":"generated story"}],"candidates":[{"text":"private crop","box":[1,2,30,50]}]}`
		fmt.Fprintf(w, `{"responses":[{"status":200,"remote_snapshot":"pin","hits":{"hits":[{"hierarchy":{"artifact":{"name":"units"}},"_source":{"text":"private transcript","provenance":{"page_number":2,"page_bbox":[0,0,5,5],"text_regions":[{"bbox":[1,1,2,2],"text":"private"}],"ocr_rendered_width":500,"ocr_rendered_height":900,"ocr_recovery":{"route":"detected","outcome":"review","calls":1,"configured_model_sha256":"%x"},"grounded_page_json":%q}}}]}}]}`, sha256.Sum256([]byte("alternate")), grounding)
	}))
	defer server.Close()
	c := explorerCollection{Profile: "pdf", tableURL: server.URL, TextIndex: "document_search"}
	adminRequest := httptest.NewRequest("GET", "/api/page-regions?id=x&page=11&artifact=units&version="+version, nil)
	adminResult := httptest.NewRecorder()
	c.handler(server.Client(), "", nil).ServeHTTP(adminResult, adminRequest.WithContext(context.WithValue(adminRequest.Context(), iapIdentity{}, "engineer@antfly.io")))
	if adminResult.Code != 200 || !strings.Contains(adminResult.Body.String(), "private transcript") || !strings.Contains(adminResult.Body.String(), "private crop") || strings.Contains(adminResult.Body.String(), "generated story") {
		t.Fatal(adminResult.Body.String())
	}
	for i, want := range []int{200, 409, 409} {
		artifact := []string{"units", "old", "units"}[i]
		w := httptest.NewRecorder()
		c.handler(server.Client(), "", nil).ServeHTTP(w, httptest.NewRequest("GET", "/api/page-regions?id=x&page=11&artifact="+artifact+"&version="+version, nil))
		if w.Code != want || strings.Contains(w.Body.String(), "private") || want == 200 && !strings.Contains(w.Body.String(), "bbox") {
			t.Fatal(w.Code, w.Body.String())
		}
		stale.Store(i == 1)
	}
}

func TestDensePageGeometry(t *testing.T) {
	var g pageGeometry
	if err := json.Unmarshal([]byte(`{"text_regions":[`+strings.Repeat(`{"bbox":[1,2,3,4]},`, 5000)+`{}]}`), &g); err != nil || len(g.Regions) != 128 {
		t.Fatal(err, len(g.Regions))
	}
}

func TestPageRegionsUnavailable(t *testing.T) {
	for _, code := range []int{404, 503, 200} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(code); fmt.Fprint(w, `{}`) }))
		c := explorerCollection{Profile: "pdf", tableURL: server.URL}
		w := httptest.NewRecorder()
		c.pageRegions(server.Client())(w, httptest.NewRequest("GET", "/?id=x&page=1&version="+strings.Repeat("f", 64)+":1", nil))
		server.Close()
		want := 502
		if code == 404 {
			want = 409
		}
		if w.Code != want {
			t.Fatal(code, w.Code)
		}
	}
}

func TestCollectionPagingRedistributesWithoutRepeats(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q struct {
			Limit, Offset int
			Highlight     json.RawMessage
			Fields        []string
		}
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
			t.Error(err)
			return
		}
		if q.Limit != 21 && (q.Highlight != nil || len(q.Fields) != 0) {
			t.Error("probe loaded extra fields")
		}
		count := 38
		if strings.Contains(r.URL.Path, "audio") {
			count = 2
		}
		hits := []map[string]any{}
		for i := q.Offset; i < min(count, q.Offset+q.Limit); i++ {
			hits = append(hits, map[string]any{"_id": fmt.Sprintf("%d-%d", count, i)})
		}
		json.NewEncoder(w).Encode(map[string]any{"responses": []any{map[string]any{"hits": map[string]any{"hits": hits}}}})
	}))
	defer upstream.Close()
	h := explorerCollectionsHandler(collectionFixture(t, upstream.URL), upstream.Client(), "", nil)
	seen := map[string]bool{}
	for page := 1; page <= 2; page++ {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", fmt.Sprintf("/api/search?q=hello&collection=all&page=%d", page), nil))
		var data struct {
			More      bool `json:"has_more"`
			Responses []struct {
				Hits struct {
					Hits []struct {
						ID string `json:"_id"`
					}
				}
			}
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &data) != nil || data.More != (page == 1) {
			t.Fatal(w.Code, w.Body.String())
		}
		for _, r := range data.Responses {
			for _, hit := range r.Hits.Hits {
				if seen[hit.ID] {
					t.Fatal("duplicate", hit.ID)
				}
				seen[hit.ID] = true
			}
		}
		if len(seen) != page*20 {
			t.Fatal(len(seen))
		}
	}
	if got := fmt.Sprint(allocateRanks([]int{0, 100, 100, 100}, 40)); got != "[0 14 14 12]" {
		t.Fatal(got)
	}
}

func TestPageAndProbeRejectPartialResults(t *testing.T) {
	for _, raw := range []string{
		`{"status":503,"responses":[{"hits":{"hits":[]}}]}`,
		`{"responses":[{"status":503,"hits":{"hits":[]}}]}`,
		`{"responses":[],"hits":{"hits":[]}}`,
		`{"responses":[{"hits":{"hits":[]}},{"hits":{"hits":[]}}]}`,
		`{"hits":{"hits":[]},"errors":["partial"]}`,
	} {
		client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) { return response(200, raw), nil })}
		h := explorerCollectionsHandler(collectionFixture(t, "https://native.test"), client, "", nil)
		for _, page := range []string{"1", "2"} {
			out := httptest.NewRecorder()
			h.ServeHTTP(out, httptest.NewRequest("GET", "/api/search?q=hello&collection=all&page="+page, nil))
			if out.Code != 502 {
				t.Fatalf("page %s accepted %s: %d", page, raw, out.Code)
			}
		}
	}
}

func TestGeneratedGeometryBinding(t *testing.T) {
	version := strings.Repeat("b", 64) + ":1"
	for _, artifact := range []string{"document_units_captions_v1", "document_units_v1"} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == "GET" {
				w.Header().Set("X-Antfly-Version", "1")
				fmt.Fprintf(w, `{"version":%q,"metadata":{"page_start":1,"page_end":1,"original_pages":1},"mime_type":"application/pdf"}`, version)
				return
			}
			fmt.Fprintf(w, `{"responses":[{"status":200,"hits":{"hits":[{"hierarchy":{"artifact":{"name":%q}},"_source":{"provenance":{"method":"visual_page_description","page_number":1,"page_bbox":[0,0,5,5],"text_regions":[{"bbox":[0,0,5,5]}]}}}]}}]}`, artifact)
		}))
		c := explorerCollection{Profile: "captions", tableURL: server.URL, TextIndex: "document_text_captions_v1"}
		w := httptest.NewRecorder()
		c.pageRegions(server.Client())(w, httptest.NewRequest("GET", "/?id=x&page=1&version="+version, nil))
		server.Close()
		if artifact == corpusUnits {
			if w.Code != 409 {
				t.Fatal(w.Code, w.Body.String())
			}
		} else if w.Code != 200 || !strings.Contains(w.Body.String(), "visual_page_description") || !strings.Contains(w.Body.String(), `"generated":true`) {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}

func TestRetainedLiteralReadingIsScoped(t *testing.T) {
	g := pageGeometry{Method: "ocr_retained", Quality: `{"retained_literal":{"artifact":"document_units_v1","generation":9007199254740993,"literal_disagreement":true,"candidate_text":"NEW","candidate_quality":"private"}}`}
	r := g.retainedReading()
	if r == nil || r.Candidate != "NEW" || !r.Disputed {
		t.Fatal(r)
	}
	raw, err := json.Marshal(r)
	if err != nil || strings.Contains(string(raw), "private") || !strings.Contains(string(raw), `"9007199254740993"`) {
		t.Fatal(string(raw))
	}
	g.Method = "ocr_text"
	if g.retainedReading() != nil {
		t.Fatal("unrelated provenance accepted")
	}
	g.Method = "ocr_retained"
	g.Quality = strings.Replace(g.Quality, "units_v1", "units_captions_v1", 1)
	if g.retainedReading() != nil {
		t.Fatal("generated producer accepted")
	}
}
