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
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type roundTrip func(*http.Request) (*http.Response, error)

func TestExplorerRejectsConcurrentExpensiveWork(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	handler := boundExplorerRequests(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" || r.URL.Path == "/api/health" {
			w.WriteHeader(200)
			return
		}
		close(entered)
		<-release
		w.WriteHeader(200)
	}), 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/api/search?q=broad", nil))
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("request did not start")
	}
	defer func() { close(release); <-done }()
	for _, path := range []string{"/api/search?q=broad", "/api/status", "/pdf?id=source"} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest("GET", path, nil))
		if response.Code != 429 || response.Header().Get("Retry-After") == "" {
			t.Fatalf("%s: %d", path, response.Code)
		}
	}
	for _, route := range []string{"/healthz", "/api/health"} {
		health := httptest.NewRecorder()
		handler.ServeHTTP(health, httptest.NewRequest("GET", route, nil))
		if health.Code != 200 {
			t.Fatalf("saturation blocked liveness at %s", route)
		}
	}
}

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func response(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}
}

func TestDOJInventoryTraversesAllPagesAndRejectsAccessGate(t *testing.T) {
	gated := false
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if gated {
			fmt.Fprint(w, "Confirm your age")
			return
		}
		fmt.Fprint(w, `<a href="?page=1">Next</a>`)
		if r.URL.Query().Get("page") == "1" {
			fmt.Fprint(w, `<a href="/epstein/files/DataSet%201/EFTA00000002.pdf">PDF</a>`)
		} else {
			fmt.Fprint(w, `<a href="/epstein/files/DataSet%201/EFTA00000001.pdf">PDF</a>`)
		}
	}))
	defer server.Close()
	files, err := discoverDOJ(server.Client(), server.URL+"/release")
	if err != nil || len(files) != 2 || requests != 2 {
		t.Fatalf("incomplete inventory: %v %v %d", files, err, requests)
	}
	gated = true
	if _, err = discoverDOJ(server.Client(), server.URL+"/release"); err == nil {
		t.Fatal("age page became a complete inventory")
	}
}

func TestDownloadRejectsHTMLAndRepairsTamperedCache(t *testing.T) {
	html := true
	requests := 0
	pdf := createMinimalPDF()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if html {
			fmt.Fprint(w, "<html>age gate</html>")
		} else {
			w.Write(pdf)
		}
	}))
	defer server.Close()
	dest := filepath.Join(t.TempDir(), "source.pdf")
	if err := downloadPDF(server.Client(), server.URL, dest); err == nil {
		t.Fatal("accepted non-PDF")
	}
	if _, err := os.Stat(dest); !os.IsNotExist(err) {
		t.Fatal("published rejected download")
	}
	html = false
	if err := downloadPDF(server.Client(), server.URL, dest); err != nil {
		t.Fatal(err)
	}
	if err := downloadPDF(server.Client(), server.URL, dest); err != nil || requests != 2 {
		t.Fatalf("cache was not verified: %v", err)
	}
	os.WriteFile(dest, []byte("tampered"), 0600)
	if err := downloadPDF(server.Client(), server.URL, dest); err != nil || requests != 3 {
		t.Fatalf("tampered cache accepted: %v", err)
	}
}

func TestGCSCreateOnlyRetriesVerifyExistingObject(t *testing.T) {
	data := []byte("canonical page\n")
	md := md5.Sum(data)
	sum := base64.StdEncoding.EncodeToString(md[:])
	requests := 0
	bad := false
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		requests++
		if r.URL.Host != "storage.googleapis.com" {
			t.Fatal("credential destination changed")
		}
		if requests == 1 {
			return response(404, ""), nil
		}
		if r.Method == "POST" {
			if r.URL.Query().Get("ifGenerationMatch") != "0" {
				t.Fatal("upload may overwrite originals")
			}
			return response(412, ""), nil
		}
		checksum := sum
		if bad {
			checksum = "different"
		}
		return response(200, fmt.Sprintf(`{"generation":"42","size":%q,"md5Hash":%q}`, fmt.Sprint(len(data)), checksum)), nil
	})}
	object, err := putGCS(client, "private-bucket", "objects/key.txt", "text/plain", bytes.NewReader(data), int64(len(data)), sum)
	if err != nil || object.Generation != "42" || requests != 3 {
		t.Fatalf("retry: %v %v", object, err)
	}
	bad = true
	if _, err = putGCS(client, "private-bucket", "objects/key.txt", "text/plain", bytes.NewReader(data), int64(len(data)), sum); err == nil {
		t.Fatal("accepted different remote bytes")
	}
}

func TestCloudJobsRecoverLostCreateResponseAndKeepPolicy(t *testing.T) {
	job := cloudSourceJob{Name: "grepstein-doj-01-a", ProviderAuthID: "connection", TargetTable: "pages", Mode: "source", RunPolicy: "scheduled", ScheduleInterval: 3600, SourceConfig: map[string]any{"bucket": "private", "permissions": map[string]any{"public": true}}}
	var created []cloudSourceJob
	posts := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer management-token" {
			t.Error("missing auth")
		}
		if r.Method == "GET" {
			json.NewEncoder(w).Encode(map[string]any{"data": created})
			return
		}
		posts++
		var received cloudSourceJob
		json.NewDecoder(r.Body).Decode(&received)
		received.ID = "job-id"
		received.TableName = received.TargetTable
		received.TargetTable = ""
		created = append(created, received)
		http.Error(w, "response lost after commit", 503)
	}))
	defer server.Close()
	if err := reconcileCloudJobs(server.Client(), server.URL, "management-token", []cloudSourceJob{job}); err == nil {
		t.Fatal("lost response reported success")
	}
	if err := reconcileCloudJobs(server.Client(), server.URL, "management-token", []cloudSourceJob{job}); err != nil {
		t.Fatal(err)
	}
	if posts != 1 {
		t.Fatal("retry duplicated Cloud jobs")
	}
	job.SourceConfig = map[string]any{"bucket": "changed"}
	if err := reconcileCloudJobs(server.Client(), server.URL, "management-token", []cloudSourceJob{job}); err == nil {
		t.Fatal("changed acquisition scope was silently reused")
	}
}

func TestEnrichmentDoesNotChangeImportIdentity(t *testing.T) {
	baseline, err := corpusIndexes(DefaultEmbeddingModel, DefaultAutographModel, DefaultInferenceURL, "", false, false)
	if err != nil {
		t.Fatal(err)
	}
	enriched, err := corpusIndexes(DefaultEmbeddingModel, DefaultAutographModel, DefaultInferenceURL, "", true, true)
	if err != nil {
		t.Fatal(err)
	}
	if corpusDescription(baseline, 25) != corpusDescription(enriched, 25) {
		t.Fatal("enrichment requires reloading source rows")
	}
	data, _ := json.Marshal(baseline)
	if strings.Contains(string(data), "apple") || strings.Contains(string(data), "docsaf") {
		t.Fatal("Cloud indexes depend on local extraction")
	}
}

func TestExplorerHasFixedReadOnlyQueryBoundary(t *testing.T) {
	t.Setenv("ANTFLY_API_KEY", "table-read-token")
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/tables/corpus/query" || r.Header.Get("Authorization") != "Bearer table-read-token" {
			t.Error("unscoped request")
		}
		var request map[string]any
		json.NewDecoder(r.Body).Decode(&request)
		if request["limit"] != float64(20) {
			t.Error("browser controlled query limit")
		}
		fmt.Fprint(w, `{"responses":[{"hits":{"hits":[]}}]}`)
	}))
	defer upstream.Close()
	handler := explorerHandler(upstream.URL+"/tables/corpus", upstream.Client())
	result := httptest.NewRecorder()
	handler.ServeHTTP(result, httptest.NewRequest("GET", "/api/search?q=hello&limit=9999", nil))
	if result.Code != 200 || strings.Contains(result.Body.String(), "table-read-token") {
		t.Fatal("read-only proxy failed")
	}
	result = httptest.NewRecorder()
	handler.ServeHTTP(result, httptest.NewRequest("POST", "/api/search", nil))
	if result.Code != 405 {
		t.Fatal("browser mutation accepted")
	}
	if _, err := explorerQuery("hello", "arbitrary"); err == nil {
		t.Fatal("arbitrary query mode accepted")
	}
}

func TestCompleteReadinessRequiresEveryShardAndServingMilestone(t *testing.T) {
	for _, payload := range []string{
		`{}`,
		`{"status":{"milestones":{"complete":{"reached":true},"queryable":{"reached":true}}}}`,
		`{"status":{"milestones":{"complete":{"reached":true},"queryable":{"reached":true}}},"shard_status":{"one":{"milestones":{"complete":{"reached":true},"queryable":{"reached":false}}}}}`,
	} {
		if ready, err := indexComplete([]byte(payload)); err != nil || ready {
			t.Fatalf("incomplete readiness accepted: %s %v", payload, err)
		}
	}
	complete := []byte(`{"status":{"milestones":{"complete":{"reached":true},"queryable":{"reached":true}}},"shard_status":{"one":{"milestones":{"complete":{"reached":true},"queryable":{"reached":true}}}}}`)
	if ready, err := indexComplete(complete); err != nil || !ready {
		t.Fatal("complete readiness rejected")
	}
	if _, err := indexComplete([]byte(`{"status":{"readiness_state":"failed","pending_reasons":["provider_failed"]}}`)); err == nil {
		t.Fatal("terminal provider failure was hidden")
	}
}
func TestOriginalPDFProxyConservesRangeAndCredentialBoundaries(t *testing.T) {
	t.Setenv("ANTFLY_API_KEY", "read-key")
	source := "gs://private-originals/objects/sha256/" + strings.Repeat("a", 64) + ".pdf?generation=123#page=3"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer read-key" {
			t.Error("missing Antfly authentication")
		}
		json.NewEncoder(w).Encode(map[string]any{"original_url": source})
	}))
	defer upstream.Close()
	reads := 0
	storage := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		reads++
		if r.URL.Host != "storage.googleapis.com" || r.Header.Get("Authorization") != "" || r.Header.Get("Range") != "bytes=0-4" || r.URL.Query().Get("generation") != "123" {
			t.Fatal("PDF credential or range boundary changed")
		}
		result := response(206, "%PDF-")
		result.Header.Set("Content-Range", "bytes 0-4/100")
		return result, nil
	})}
	handler := explorerHandlerWithStorage(upstream.URL, upstream.Client(), "private-originals", func(context.Context) (*http.Client, error) { return storage, nil })
	request := httptest.NewRequest("GET", "/pdf?id=document", nil)
	request.Header.Set("Range", "bytes=0-4")
	result := httptest.NewRecorder()
	handler.ServeHTTP(result, request)
	if result.Code != 206 || result.Body.String() != "%PDF-" || result.Header().Get("Content-Range") == "" {
		t.Fatalf("PDF range failed: %d", result.Code)
	}
	source = "s3://other-bucket/objects/sha256/" + strings.Repeat("a", 64) + ".pdf"
	result = httptest.NewRecorder()
	handler.ServeHTTP(result, request)
	if result.Code != 404 || reads != 1 {
		t.Fatal("PDF request escaped configured bucket")
	}
}

func TestSealedPublicationRejectsMissingAndDuplicateRecords(t *testing.T) {
	state := t.TempDir()
	manifest := []byte("{\"id\":\"one\",\"document\":{}}\n{\"id\":\"two\",\"document\":{}}\n")
	os.WriteFile(filepath.Join(state, "published.ndjson"), manifest, 0600)
	atomicCorpusJSON(filepath.Join(state, "publication.json"), map[string]any{"sha256": fmt.Sprintf("%x", sha256.Sum256(manifest)), "records": 2})
	if err := validatePublication(state); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(state, "published.ndjson"), bytes.SplitAfter(manifest, []byte("\n"))[0], 0600)
	if err := validatePublication(state); err == nil {
		t.Fatal("lost manifest row was published as complete")
	}
	duplicate := bytes.ReplaceAll(manifest, []byte("two"), []byte("one"))
	os.WriteFile(filepath.Join(state, "published.ndjson"), duplicate, 0600)
	atomicCorpusJSON(filepath.Join(state, "publication.json"), map[string]any{"sha256": fmt.Sprintf("%x", sha256.Sum256(duplicate)), "records": 2})
	if err := validatePublication(state); err == nil {
		t.Fatal("duplicate publication IDs accepted")
	}
}
func TestCompletedDownloadSnapshotRejectsMissingPDF(t *testing.T) {
	root := t.TempDir()
	source := "https://www.justice.gov/epstein/files/DataSet%201/EFTA00000001.pdf"
	file := filepath.Join(root, "EFTA00000001.pdf")
	data := createMinimalPDF()
	digest := sha256.Sum256(data)
	os.WriteFile(file, data, 0600)
	atomicCorpusJSON(file+".json", downloadReceipt{URL: source, SHA256: fmt.Sprintf("%x", digest), Bytes: int64(len(data))})
	atomicCorpusJSON(filepath.Join(root, "inventory.json"), []string{source})
	snapshot := downloadSnapshot{Directory: root, Files: 1}
	if err := validateDownloadSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	os.Remove(file)
	if err := validateDownloadSnapshot(snapshot); err == nil {
		t.Fatal("missing downloaded PDF became a complete inventory")
	}
}

func TestVertexOCRProfilePinsModelAndCompatibleLocation(t *testing.T) {
	indexes, err := corpusIndexes(DefaultEmbeddingModel, DefaultAutographModel, "", "vertex-reader.example.json", false, false)
	if err != nil {
		t.Fatal(err)
	}
	index := indexes[corpusTextIndex].(map[string]any)
	units := index["enrichments"].([]any)[0].(map[string]any)
	var producer struct {
		Config struct {
			OCR struct {
				Reader struct {
					Model     string `json:"model"`
					Location  string `json:"location"`
					MaxTokens int    `json:"max_tokens"`
				} `json:"reader"`
			} `json:"ocr"`
		} `json:"config"`
	}
	encoded, err := json.Marshal(units["producer"])
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(encoded, &producer); err != nil {
		t.Fatal(err)
	}
	reader := producer.Config.OCR.Reader
	if reader.Model != "gemini-3.8-flash" || reader.Location != "global" || reader.MaxTokens != 0 || units["execution"].(map[string]any)["max_output_tokens_per_item"] != uint32(32768) {
		t.Fatalf("OCR profile must persist its model, location and output budget: %+v", reader)
	}
}

func TestNativeOriginalLocatorsRequireAnExactGenerationAndBucket(t *testing.T) {
	base := "gs://private-originals/objects/sha256/" + strings.Repeat("a", 64) + ".pdf"
	for _, suffix := range []string{"", "?generation=", "?generation=0", "?generation=01", "?generation=18446744073709551616", "?generation=1&generation=2", "?generation=1&token=secret", "?generation=%31", "?generation=+1"} {
		u, err := url.Parse(base + suffix)
		if err == nil && validOriginalLocator(u, "private-originals") {
			t.Fatalf("unsafe locator accepted: %s", suffix)
		}
	}
	u, _ := url.Parse(base + "?generation=1793305553268935#page=42")
	if !validOriginalLocator(u, "private-originals") || validOriginalLocator(u, "other-bucket") {
		t.Fatal("generation or bucket boundary lost")
	}
}

func TestSourceConnectionIsNativeProducerConfiguration(t *testing.T) {
	for _, readerConfig := range []string{"", "lightonocr-reader.example.json"} {
		t.Run("reader="+readerConfig, func(t *testing.T) {
			indexes, err := corpusIndexes(DefaultEmbeddingModel, DefaultAutographModel, "", readerConfig, false, false, corpusIndexOptions{SourceConnection: "cloud-gcs-originals"})
			if err != nil {
				t.Fatal(err)
			}
			enrichments := indexes[corpusTextIndex].(map[string]any)["enrichments"].([]any)
			producer := enrichments[0].(map[string]any)["producer"].(map[string]any)
			config := producer["config"].(map[string]any)
			if config["credentials"] != "cloud-gcs-originals" {
				t.Fatal("source connection not passed to native extraction")
			}
			ocr, present := config["ocr"]
			if readerConfig == "" {
				if present {
					t.Fatal("unconfigured OCR must be omitted from native extraction")
				}
			} else {
				options, ok := ocr.(map[string]any)
				if !ok || options["mode"] != "auto" || options["reader"] == nil {
					t.Fatal("configured OCR reader was lost when selecting the source connection")
				}
			}
		})
	}
}

func TestGCSPublicationResumeVerifiesWithoutRetransmission(t *testing.T) {
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Method != "GET" {
			t.Fatal("existing verified object was retransmitted")
		}
		return response(200, `{"generation":"42","size":"4","md5Hash":"expected"}`), nil
	})}
	if _, err := putGCS(client, "bucket", "objects/hash.pdf", "application/pdf", nil, 4, "expected"); err != nil {
		t.Fatal(err)
	}
	if _, err := putGCS(client, "bucket", "objects/hash.pdf", "application/pdf", nil, 5, "expected"); err == nil {
		t.Fatal("reused object with different size")
	}
}

func TestNativeGrepUsesExtractionUnitsWithoutReingestion(t *testing.T) {
	raw, err := json.Marshal(nativeGrepConfig("http://127.0.0.1:8080/db/v1", "corpus"))
	if err != nil {
		t.Fatal(err)
	}
	var config struct {
		Tables []struct {
			Table   string
			Streams []struct {
				LocationProjection     []string `json:"location_projection"`
				Artifact, Index, Field string
				Default                bool
			}
		}
	}
	if err := json.Unmarshal(raw, &config); err != nil {
		t.Fatal(err)
	}
	if len(config.Tables) != 1 || config.Tables[0].Table != "corpus" {
		t.Fatal("binding must target original corpus")
	}
	streams := config.Tables[0].Streams
	if len(streams) != 2 || streams[0].Artifact != corpusUnits || !streams[0].Default || streams[1].Default {
		t.Fatal("default lexical evidence must be nonoverlapping native units")
	}
	if strings.Join(streams[0].LocationProjection, ",") != "page_number,page_label,page_bbox,page_rotation,char_start,char_end" || len(streams[1].LocationProjection) != 0 {
		t.Fatal("expected compact PDF page locations")
	}
}

func TestPublicationSpill(t *testing.T) {
	for _, duplicate := range []bool{false, true} {
		var ids publicationIDs
		for i := 0; i < 2*publicationRunSize; i++ {
			if err := ids.add(fmt.Sprint(i)); err != nil {
				ids.close()
				t.Fatal(err)
			}
		}
		last := "extra"
		if duplicate {
			last = "1"
		}
		if err := ids.add(last); err != nil {
			ids.close()
			t.Fatal(err)
		}
		err := ids.check()
		ids.close()
		if (err != nil) != duplicate || (err != nil && !strings.Contains(err.Error(), "duplicate")) {
			t.Fatal(duplicate, err)
		}
		if _, e := os.Stat(ids.file.Name()); !os.IsNotExist(e) {
			t.Fatal("leaked publication file", e)
		}
	}
}
