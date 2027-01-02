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
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCloudAppendPlanAndBounds(t *testing.T) {
	o := cloudAppendOptions{Feed: "expansion", Connection: "abc", Table: "docs", TableID: "123", Bucket: "originals", Artifact: corpusUnits, MaxPages: 5}
	defs := []byte(`{"artifacts":[{"name":"document_units_v1","field":"url","kind":"asset","ocr_policy":{"resolution":"model_input"},"execution":{"max_output_tokens_per_item":8192}}]}`)
	job, err := o.plan(defs)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(job)
	var loaded cloudSourceJob
	if json.Unmarshal(raw, &loaded) != nil || !validCloudAppend(loaded) || recordPlanHash(loaded, "abc") != recordPlanHash(job, "abc") {
		t.Fatal("unstable cloud plan")
	}
	loaded.SourceConfig["prefix"] = "manifests/sha256/"
	if validCloudAppend(loaded) {
		t.Fatal("accepted archive prefix")
	}
	digest := strings.Repeat("a", 64)
	row := []byte(fmt.Sprintf(`{"id":"test:1","document":{"version":"%[1]s:17","mime_type":"application/pdf","url":"gs://originals/objects/sha256/%[1]s.pdf?generation=17","original_url":"gs://originals/objects/sha256/%[1]s.pdf?generation=17","metadata":{"original_version":"%[1]s:17","page_start":1,"page_end":5}}}`, digest))
	if err = o.checkFeed(row); err != nil {
		t.Fatal(err)
	}
	var rec corpusRecord
	if err = json.Unmarshal(row, &rec); err != nil {
		t.Fatal(err)
	}
	prior := t.TempDir()
	writeAppendState(t, prior, []corpusRecord{rec}, corpusConfig{})
	if err = o.checkFeed(row, prior); err != nil {
		t.Fatal(err)
	}
	if err = o.checkFeed([]byte(strings.Replace(string(row), "test:1", "test:2", 1)), prior); err == nil {
		t.Fatal("renamed source identity was accepted")
	}
	if err = o.checkFeed([]byte(strings.Replace(string(row), `"metadata"`, `"title":"changed","metadata"`, 1)), prior); err == nil {
		t.Fatal("changed source row was accepted")
	}
	for _, bad := range []string{strings.Replace(string(row), `"page_end":5`, `"page_end":5.0`, 1), strings.Replace(string(row), "originals/", "different/", 1), strings.Replace(string(row), "generation=17", "generation=18", 1), strings.Replace(string(row), "end\":5", "end\":6", 1), string(row) + "\n" + string(row)} {
		if o.checkFeed([]byte(bad)) == nil {
			t.Fatal("unsafe handoff accepted")
		}
	}
}

func TestCloudAppendSealedFixture(t *testing.T) {
	dir := os.Getenv("GREPSTEIN_LOCAL_FEED_FIXTURE")
	if dir == "" {
		t.Skip("optional local sealed PDF publication")
	}
	if err := validatePublication(dir); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "published.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	if err = (cloudAppendOptions{Bucket: os.Getenv("GREPSTEIN_LOCAL_FEED_BUCKET"), MaxPages: 500}).checkFeed(data); err != nil {
		t.Fatal(err)
	}
}

func TestAppendCloudJobsRequireProtocol(t *testing.T) {
	o := cloudAppendOptions{Feed: "daily", Connection: "abc", Table: "docs", TableID: "1", Bucket: "docs", Artifact: "pages", MaxPages: 500}
	job, err := o.plan([]byte(`{"artifacts":[{"field":"url","name":"pages","kind":"asset","ocr_policy":{"resolution":"model_input"}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []int{0, 1, 2, 3} {
		count := 0
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == "/capabilities" && v == 3:
				fmt.Fprint(w, `{"data":{"providers":[{"provider":"gcs","modes":["unstructured"],"append_manifest_version":1}]}}`)
			case r.Method == "GET" && v == 3:
				paused := job
				paused.ID = "one"
				paused.Status = "paused"
				_ = json.NewEncoder(w).Encode(map[string]any{"data": []cloudSourceJob{paused}})
			case r.URL.Path == "/capabilities":
				fmt.Fprintf(w, `{"data":{"providers":[{"provider":"gcs","modes":["unstructured"],"append_manifest_version":%d}]}}`, v)
			case r.Method == "GET":
				fmt.Fprint(w, `{"data":[]}`)
			case r.Method == "POST":
				count++
				fmt.Fprint(w, `{"id":"one","status":"active"}`)
			}
		}))
		err = reconcileCloudJobs(server.Client(), server.URL, "test", []cloudSourceJob{job})
		server.Close()
		if v == 1 && (err != nil || count != 1) || v != 1 && (err == nil || count != 0) {
			t.Fatalf("version %d posts %d error %v", v, count, err)
		}
	}
}
