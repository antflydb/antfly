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
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func mustNativeProfile(t *testing.T, name string) corpusProfile {
	t.Helper()
	p, err := processingProfile(name)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// The provider fixture truncates requests below 8K. Exercise the public policy
// update and the durable incomplete-only repair job without fabricating stored manifests.
func testNativeExecutionPolicyRetry(t *testing.T, ctx context.Context, client *http.Client, tableURL string, source map[string]any, calls *atomic.Int64) {
	t.Helper()
	type manifest struct {
		Generation uint64 `json:"generation"`
		Raw        string `json:"manifest_json"`
	}
	get := func(id string) manifest {
		t.Helper()
		raw, err := corpusRequestWithContext(ctx, client, "GET", tableURL+"/documents/"+id+"/artifacts/"+corpusUnits+"?detail=raw", nil)
		var m manifest
		if err != nil || json.Unmarshal(raw, &m) != nil || m.Generation == 0 || m.Raw == "" {
			t.Fatalf("read manifest %s: %v", id, err)
		}
		return m
	}
	wait := func(failed bool) manifest {
		t.Helper()
		var last []byte
		for start := time.Now(); time.Since(start) < 90*time.Second; {
			raw, err := corpusRequestWithContext(ctx, client, "GET", tableURL+"/documents/retry/artifacts/"+corpusUnits+"?detail=raw", nil)
			last = raw
			var m manifest
			if err == nil && json.Unmarshal(raw, &m) == nil {
				var h struct {
					Failed    uint64 `json:"ocr_failed_count"`
					Execution struct {
						Tokens int `json:"max_output_tokens_per_item"`
					} `json:"execution"`
					Merge struct {
						Status string `json:"status"`
					} `json:"merge_plan"`
				}
				if json.Unmarshal([]byte(m.Raw), &h) == nil && ((failed && (h.Merge.Status == "converged" || h.Merge.Status == "failed") && h.Failed > 0 && h.Execution.Tokens == 4096) || (!failed && h.Merge.Status == "converged" && h.Failed == 0 && h.Execution.Tokens == 8192)) {
					return m
				}
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
		t.Fatalf("retry manifest did not reach expected failed=%t state: %s", failed, last)
		return manifest{}
	}
	update := func(tokens int) {
		t.Helper()
		for attempt := 0; attempt < 20; attempt++ {
			_, err := corpusRequestWithContext(ctx, client, "PUT", tableURL+"/artifacts/"+corpusUnits+"/enrichment", map[string]any{"name": corpusUnits, "kind": "asset", "field": "url", "content_type": "application/json", "execution": map[string]any{"max_output_tokens_per_item": tokens}})
			if err == nil {
				return
			}
			if !strings.Contains(err.Error(), "HTTP 409:") || attempt == 19 {
				t.Fatal("execution update", err)
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	accepted := get("evidence")
	before := calls.Load()
	update(4096)
	if get("evidence").Generation != accepted.Generation || calls.Load() != before {
		t.Fatal("policy update regenerated accepted output")
	}
	if _, err := corpusRequestWithContext(ctx, client, "POST", tableURL+"/batch", map[string]any{"inserts": map[string]any{"retry": source}, "sync_level": "write"}); err != nil {
		t.Fatal(err)
	}
	partial := wait(true)
	testNativePartialCoverageGrep(t, ctx, client, tableURL)
	update(8192)
	jobURL := tableURL + "/artifacts/" + corpusUnits + "/reprocess-jobs"
	raw, err := corpusRequestWithContext(ctx, client, "POST", jobURL, map[string]any{"selection": "incomplete", "limit": 1, "advance": false})
	type repairJob struct {
		ID                                    uint64 `json:"job_id"`
		Phase, Selection                      string
		Scanned, Reprocessed, Skipped, Failed int
	}
	var job repairJob
	if err != nil || json.Unmarshal(raw, &job) != nil || job.ID == 0 || job.Phase != "queued" || job.Selection != "incomplete" {
		t.Fatalf("create incomplete job: %s (%v)", raw, err)
	}
	for range 8 {
		raw, err = corpusRequestWithContext(ctx, client, "POST", jobURL+"/"+strconv.FormatUint(job.ID, 10)+"/advance", nil)
		if err != nil || json.Unmarshal(raw, &job) != nil {
			t.Fatalf("advance incomplete job: %s (%v)", raw, err)
		}
		if job.Phase == "succeeded" || job.Phase == "failed" || job.Phase == "cancelled" {
			break
		}
	}
	if job.Phase != "succeeded" || job.Scanned != 3 || job.Reprocessed != 1 || job.Skipped != 2 || job.Failed != 0 {
		t.Fatalf("unexpected incomplete selection: %s", raw)
	}
	t.Logf("incomplete job: %s", raw)
	complete := wait(false)
	if complete.Generation <= partial.Generation {
		t.Fatal("retry did not advance generation")
	}
	if get("evidence").Generation != accepted.Generation {
		t.Fatal("incomplete retry regenerated accepted output")
	}
	if calls.Load() != before+2 {
		t.Fatalf("expected one truncated call and one successful retry; calls=%d -> %d", before, calls.Load())
	}
	t.Log("4K truncation repaired at 8K; completed extraction retained its generation")
}

// Exercise the shipped grep path against a real native full-text index with
// both retained successful extraction and a terminally truncated sibling.
func testNativePartialCoverageGrep(t *testing.T, ctx context.Context, client *http.Client, tableURL string) {
	t.Helper()
	binary := os.Getenv("ANTFLY_GREPSTEIN_E2E_GREP_BINARY")
	if binary == "" {
		return
	}
	binary, err := filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	var status struct {
		Status struct {
			Milestones struct{ Queryable, Complete struct{ Reached bool } }
		}
	}
	for start := time.Now(); ; {
		raw, err := corpusRequestWithContext(ctx, client, "GET", tableURL+"/indexes/"+corpusUnitsIndex, nil)
		if err == nil && json.Unmarshal(raw, &status) == nil && status.Status.Milestones.Queryable.Reached && !status.Status.Milestones.Complete.Reached {
			break
		}
		if time.Since(start) > 30*time.Second {
			t.Fatalf("partial full-text index not queryable: %s (%v)", raw, err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	root := t.TempDir()
	config := nativeGrepConfigForProfile(strings.TrimSuffix(tableURL, "/tables/gcs_e2e"), "gcs_e2e", mustNativeProfile(t, "pdf"))
	config["page_size"] = 1
	path := filepath.Join(root, "grep.json")
	if err := atomicCorpusJSON(path, config); err != nil {
		t.Fatal(err)
	}
	for _, stream := range []string{"extracted", "chunks"} {
		for _, strict := range []bool{false, true} {
			args := []string{"--table-config", path, "--json", "--artifact", stream}
			if strict {
				args = append(args, "--require-complete")
			}
			args = append(args, "Native GCS extraction")
			cmd := exec.CommandContext(ctx, binary, args...)
			cmd.Dir = root
			cmd.Env = append(os.Environ(), "XDG_CACHE_HOME="+filepath.Join(root, "grep-cache"))
			output, err := cmd.Output()
			exit, ok := err.(*exec.ExitError)
			if !ok || exit.ExitCode() != 2 {
				t.Fatalf("partial grep strict=%t: %v\n%s", strict, err, output)
			}
			var matches int
			var summary struct {
				Type  string
				Stats struct {
					Complete         bool
					ScanComplete     bool `json:"scan_complete"`
					CoverageComplete bool `json:"coverage_complete"`
				}
			}
			for _, line := range bytes.Split(output, []byte("\n")) {
				var event struct{ Type string }
				if json.Unmarshal(line, &event) != nil {
					continue
				}
				if event.Type == "match" {
					matches++
				}
				if event.Type == "summary" {
					if err := json.Unmarshal(line, &summary); err != nil {
						t.Fatal(err)
					}
				}
			}
			if summary.Type != "summary" || summary.Stats.Complete || summary.Stats.CoverageComplete {
				t.Fatalf("incorrect coverage summary: %s", output)
			}
			if strict {
				if matches != 0 || summary.Stats.ScanComplete {
					t.Fatalf("strict grep searched incomplete stream: %s", output)
				}
			} else if matches == 0 || !summary.Stats.ScanComplete {
				t.Fatalf("available grep did not finish with retained matches: %s\n%s", output, exit.Stderr)
			}
		}
	}
	t.Log("native partial full-text remains queryable; grep returns retained matches with explicit coverage gaps; strict grep rejects the gap")
}

type nativeBrowserTransport func(*http.Request) (*http.Response, error)

func (f nativeBrowserTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func testNativeExplorerBrowser(t *testing.T, ctx context.Context, client *http.Client, tableURL, profile, storageURL string, records int) {
	t.Helper()
	if os.Getenv("ANTFLY_GREPSTEIN_E2E_BROWSER") != "1" {
		return
	}
	target, err := url.Parse(storageURL)
	if err != nil {
		t.Fatal(err)
	}
	storage := &http.Client{Transport: nativeBrowserTransport(func(r *http.Request) (*http.Response, error) {
		clone := r.Clone(r.Context())
		u := *r.URL
		clone.URL = &u
		clone.URL.Scheme, clone.URL.Host = target.Scheme, target.Host
		clone.Header.Set("Authorization", "Bearer local-gcs-e2e-token")
		return http.DefaultTransport.RoundTrip(clone)
	})}
	cs := []explorerCollection{{ID: "fixture", Label: "Native " + profile, Profile: profile, Table: "gcs_e2e", tableURL: tableURL}}
	explorer := httptest.NewServer(explorerCollectionsHandler(cs, client, "e2e-originals", func(context.Context) (*http.Client, error) { return storage, nil }))
	defer explorer.Close()
	script, err := filepath.Abs("native_browser_smoke.mjs")
	if err != nil {
		t.Fatal(err)
	}
	artifactDir := t.TempDir()
	if configured := os.Getenv("ANTFLY_GREPSTEIN_E2E_ARTIFACTS"); configured != "" {
		artifactDir = filepath.Join(configured, strings.ReplaceAll(t.Name(), "/", "-"))
		if err := os.MkdirAll(artifactDir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	command := exec.CommandContext(ctx, "node", script, explorer.URL, profile, artifactDir, strconv.Itoa(records))
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("real browser smoke: %v\n%s", err, output)
	}
	t.Logf("real browser: %s", output)
}
