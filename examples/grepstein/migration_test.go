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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

func TestMigrationStagingAndAdmission(t *testing.T) {
	t.Setenv("GREPSTEIN_COLLECTIONS", "")
	state := t.TempDir()
	reader := filepath.Join(state, "reader.json")
	rev := "@" + strings.Repeat("a", 40)
	if err := atomicCorpusJSON(reader, map[string]string{"model": "test/fast" + rev, "provider": "antfly"}); err != nil {
		t.Fatal(err)
	}
	var step atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/tables/grepstein_corpus/artifacts")
		var b map[string]any
		if r.Method != "GET" {
			if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
				t.Error(err)
			}
		}
		if r.Method == "PUT" && r.Header.Get("If-None-Match") != "*" {
			t.Error("unconditional artifact overwrite")
		}
		switch step.Add(1) {
		case 1:
			if r.Method != "GET" || path != "" {
				t.Error(path)
			}
			fmt.Fprint(w, `{"artifacts":[{"name":"document_units_v1","kind":"asset"}]}`)
		case 2:
			if path != "/document_units_v2/enrichment" || r.Method != "PUT" {
				t.Error(path)
			}
			raw, _ := json.Marshal(b)
			if !strings.Contains(string(raw), "model_input") || !strings.Contains(string(raw), "accurate"+rev) || !strings.Contains(string(raw), "detector"+rev) || !strings.Contains(string(raw), "grounding") || !strings.Contains(string(raw), "content_aware") || !strings.Contains(fmt.Sprint(b["producer_json"]), `"preserve_from":"document_units_v1"`) {
				t.Error(string(raw))
			}
			ex, _ := b["execution"].(map[string]any)
			if ex["max_output_tokens_per_item"] != float64(8192) || ex["batch_items"] != float64(1) || ex["max_ocr_recovery_regions"] != float64(4) {
				t.Error(ex)
			}
		case 3:
			if path != "/document_chunks_v2/enrichment" || b["source_artifact_name"] != "document_units_v2" {
				t.Error(path, b)
			}
		case 4:
			fmt.Fprint(w, `{"artifacts":[{"name":"document_units_v2"}]}`)
		case 5, 7:
			fmt.Fprint(w, `{"artifacts":[{"name":"document_units_v2","kind":"asset"},{"name":"document_chunks_v2","kind":"chunk","source_artifact_name":"document_units_v2"}]}`)
		case 6:
			if path != "/document_units_v2/reprocess-jobs" || b["advance"] != false || b["selection"] != "incomplete" || b["limit"] != float64(2) || b["to_key"] != "x" {
				t.Error(path, b)
			}
			fmt.Fprint(w, `{"job_id":7}`)
		case 8:
			if path != "/document_units_v2/reprocess-jobs/7/advance" || r.Method != "POST" {
				t.Error(path)
			}
		default:
			t.Error("unexpected request", path)
		}
	}))
	defer server.Close()
	run := func(a ...string) error {
		return migrateCmd(append([]string{"--url", server.URL, "--table", "grepstein_corpus", "--pipeline", "v2"}, a...))
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	if run("--action", "advance", "--job", "7", "--to-key", "z") == nil || run("--action", "start", "--batch-size", "0") == nil || run("--action", "advance") == nil || run("--action", "stage", "--reader-config", reader, "--recovery-model", "alias"+rev) == nil {
		t.Fatal("unsafe migration admitted")
	}
	if run("--action", "stage", "--reader-config", reader, "--recovery-model", "test/accurate"+rev, "--preserve-from", "v1") == nil ||
		run("--action", "stage", "--reader-config", reader, "--recovery-model", "test/accurate"+rev, "--preserve-from", "v2", "--grounding") == nil ||
		run("--action", "start", "--preserve-from", "v1") == nil {
		t.Fatal("unbound preservation admitted")
	}
	stage := []string{"--action", "stage", "--preserve-from", "v1", "--reader-config", reader, "--recovery-model", "test/accurate" + rev, "--grounding", "--detector-model", "test/detector" + rev}
	if run("--action", "stage", "--detector-model", "mutable") == nil || run("--action", "start", "--grounding") == nil || run("--action", "build", "--coverage", "available") == nil {
		t.Fatal("unsafe stage or build flags")
	}
	if err := run(stage...); err != nil {
		t.Fatal(err)
	}
	if run(stage...) == nil {
		t.Fatal("overwrote existing producer")
	}
	if err := run("--action", "start", "--batch-size", "2", "--to-key", "x"); err != nil {
		t.Fatal(err)
	}
	if err := run("--action", "advance", "--job", "7"); err != nil {
		t.Fatal(err)
	}
	if step.Load() != 8 {
		t.Fatal(step.Load())
	}
}

func TestMigrationCutover(t *testing.T) {
	t.Setenv("GREPSTEIN_COLLECTIONS", "")
	state := t.TempDir()
	hash := strings.Repeat("a", 64)
	doc := map[string]any{"url": "gs://originals/objects/sha256/" + hash + ".pdf?generation=123", "version": hash + ":123", "metadata": map[string]any{"page_start": 1.0, "page_end": 1.0}}
	row := corpusRecord{ID: "doc", Document: doc}
	writeAppendState(t, state, []corpusRecord{row}, corpusConfig{Profile: "pdf"})
	before := corpusGraphRevision(row, corpusGraphManifest{})
	row.unitsArtifact = "document_units_v2"
	if before == corpusGraphRevision(row, corpusGraphManifest{}) {
		t.Fatal("graph marker crossed pipelines")
	}
	var writes, creates atomic.Int32
	for _, problem := range []string{"retrying", "digest", "producer", "miswired", "partial", "source-pending", "pending", "wrong", "replayed", "lost", "task-partial", "task-absent", "legacy-footer", "baseline-partial", "legacy", "legacy-locator", "bad-baseline", "missing-candidate", "moved", "new-failure", "available", "attach", "validate", "ok", "restore"} {
		t.Run(problem, func(t *testing.T) {
			var baselineReads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				path := strings.TrimPrefix(r.URL.Path, "/tables/grepstein_corpus")
				switch {
				case path == "":
					fmt.Fprint(w, `{"indexes":{"full_text_index_v1":{"type":"full_text"},"document_text":{"type":"full_text","sources":[{"artifact":"document_chunks_v1"}]}}}`)
				case path == "/artifacts":
					source := "document_units_v2"
					if problem == "miswired" {
						source = "document_units_v1"
					}
					fmt.Fprintf(w, `{"artifacts":[{"name":"document_units_v1","kind":"asset"},{"name":"document_chunks_v1","kind":"chunk","source_artifact_name":"document_units_v1"},{"name":"document_units_v2","kind":"asset"},{"name":"document_chunks_v2","kind":"chunk","source_artifact_name":"%s"}]}`, source)
				case path == "/documents/doc":
					if problem == "wrong" || problem == "pending" {
						t.Error("scanned before checking candidate indexes")
					}
					json.NewEncoder(w).Encode(doc)
				case path == "/query":
					var query struct {
						Fields    []string
						Hierarchy struct{ Children struct{ Artifact string } }
					}
					if err := json.NewDecoder(r.Body).Decode(&query); err != nil {
						t.Error(err)
					}
					baseline := query.Hierarchy.Children.Artifact == "document_units_v1"
					if (problem == "legacy" || problem == "legacy-locator" || problem == "bad-baseline") && baseline || problem == "missing-candidate" && !baseline {
						digest := ""
						if problem == "bad-baseline" {
							digest = strings.Repeat("b", 64)
						}
						fmt.Fprintf(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"1","_source":{"text":"","provenance":{"method":"pdf_text","source_url":%q,"source_sha256":%q,"page_number":1,"ocr_attempted":true,"ocr_used":false,"extraction_status":"completed_no_text"}}}]}}]}`, doc["url"], digest)
						return
					}
					switch problem {
					case "task-partial", "task-absent", "legacy-footer", "baseline-partial":
						if !baseline && (!slices.Contains(query.Fields, "provenance.tasks") || !slices.Contains(query.Fields, "provenance.quality")) {
							t.Error("candidate must project OCR task and quality")
						}
						task, quality := "completed", `{"status":"accepted"}`
						if baseline && problem == "baseline-partial" || !baseline && problem == "task-partial" {
							task = "partial"
						}
						if !baseline && problem == "task-absent" {
							task = ""
						}
						if !baseline && problem == "legacy-footer" {
							quality = `{"status":"needs_review","reasons":["footer_only"]}`
						}
						fmt.Fprintf(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"1","_source":{"text":"EFTA00000528","provenance":{"method":"ocr_text","source_url":%q,"source_sha256":%q,"page_number":1,"ocr_attempted":true,"ocr_used":true,"tasks":{"ocr":%q,"captioning":"completed"},"quality":%s,"extraction_status":"completed"}}}]}}]}`, doc["url"], hash, task, quality)
						return
					}
					if problem == "lost" && baseline {
						fmt.Fprintf(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"1","_source":{"text":"literal evidence","provenance":{"method":"ocr_text","source_url":%q,"source_sha256":%q,"page_number":1,"ocr_attempted":true,"ocr_used":true,"extraction_status":"completed"}}}]}}]}`, doc["url"], hash)
						return
					}
					if problem == "available" {
						fmt.Fprintf(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"1","_source":{"text":"retained","provenance":{"method":"pdf_text","source_url":%q,"source_sha256":%q,"page_number":1,"ocr_attempted":true,"ocr_used":false,"extraction_status":"failed_ocr"}}}]}}]}`, doc["url"], hash)
						return
					}
					servePDFUnits(w, doc["url"].(string), []int{1})
				case path == "/documents/doc/artifacts/document_units_v2", path == "/documents/doc/artifacts/document_units_v1":
					producer := strings.TrimPrefix(path, "/documents/doc/artifacts/")
					if r.URL.Query().Get("detail") != "raw" {
						t.Error("missing raw manifest")
					}
					m := map[string]any{"source_url": doc["url"], "source_fingerprint": "f", "generation": 1, "unit_count": 1, "ocr_attempted_count": 1, "ocr_failed_count": 0, "route_type": "pdf", "_parent_doc_key": "doc", "_artifact_name": "document_units_v2", "pdf_sha256": hash, "incomplete_unit_count": 0, "retryable_incomplete_unit_count": 0}
					if problem == "available" || problem == "new-failure" && producer == "document_units_v2" {
						m["ocr_failed_page_numbers"] = []int{1}
						m["ocr_failed_count"] = 1
						m["incomplete_unit_count"] = 1
					}
					if problem == "digest" {
						m["pdf_sha256"] = strings.Repeat("b", 64)
					}
					if problem == "legacy-locator" && producer == corpusUnits {
						delete(m, "pdf_sha256")
					}
					m["_artifact_name"] = producer
					if problem == "moved" && producer == "document_units_v1" && baselineReads.Add(1) > 1 {
						m["generation"] = 2
					}
					if problem == "producer" {
						m["_artifact_name"] = "document_units_v1"
					}
					manifest, _ := json.Marshal(m)
					if problem == "retrying" {
						m["reprocess"] = map[string]any{"status": "pending"}
					}
					m["manifest_json"] = string(manifest)
					m["artifact_name"] = producer
					m["document_id"] = "doc"
					m["merge_status"] = "converged"
					json.NewEncoder(w).Encode(m)
				case strings.HasPrefix(path, "/indexes/"):
					if problem == "attach" && path != "/indexes/full_text_index_v1" {
						if r.Method == "GET" {
							http.NotFound(w, r)
							return
						}
						var idx struct{ Sources []struct{ Artifact string } }
						if err := json.NewDecoder(r.Body).Decode(&idx); err != nil {
							t.Error(err)
						}
						want := map[string]string{"/indexes/document_units_text_v2": "document_units_v2", "/indexes/document_text_v2": "document_chunks_v2"}[path]
						if r.Method != "POST" || want == "" || len(idx.Sources) != 1 || idx.Sources[0].Artifact != want {
							t.Error(path, idx)
						}
						creates.Add(1)
						return
					}
					count := 1
					if problem == "partial" {
						count = 2
					}
					artifact := "document_chunks_v2"
					if path == "/indexes/document_text" {
						artifact = "document_chunks_v1"
					}
					if path == "/indexes/document_units_text_v2" {
						artifact = "document_units_v2"
					}
					if problem == "wrong" || problem == "restore" {
						artifact = "document_chunks_v1"
					}
					if (problem == "available" || problem == "new-failure" || problem == "legacy-footer") && path != "/indexes/full_text_index_v1" {
						status := json.RawMessage(`{"readiness":{"queryable":true,"incarnation":"a","target_revision":2,"published_revision":2}}`)
						json.NewEncoder(w).Encode(map[string]any{"config": map[string]any{"type": "full_text", "field": "text", "sources": []any{map[string]string{"artifact": artifact}}}, "status": status, "shard_status": map[string]any{"one": status}})
						return
					}
					ready := problem != "pending" || path != "/indexes/document_text_v2"
					if problem == "source-pending" && path == "/indexes/full_text_index_v1" {
						ready = false
					}
					fmt.Fprintf(w, `{"config":{"type":"full_text","field":"text","sources":[{"artifact":"%s"}]},"status":{"doc_count":%d,"readiness":{"complete":true,"queryable":true}},"shard_status":{"one":{"readiness":{"complete":%t,"queryable":true}}}}`, artifact, count, ready)
				case path == "/index-aliases/document_search" && r.Method == "GET":
					target := "document_text_v2"
					if problem == "restore" || problem == "replayed" {
						target = "document_text"
					}
					fmt.Fprintf(w, `{"index":"%s","idempotency_key":"request"}`, target)
				case path == "/index-aliases/document_search" && r.Method == "PUT":
					writes.Add(1)
					var b map[string]any
					_ = json.NewDecoder(r.Body).Decode(&b)
					target, old, require := "document_text_v2", "document_text", "complete"
					if problem == "available" {
						require = "queryable"
					}
					if problem == "restore" {
						target, old, require = old, target, "queryable"
					}
					if b["index"] != target || b["require"] != require || b["expected_index"] != old || b["idempotency_key"] != "request" {
						t.Error(b)
					}
				default:
					t.Error(path)
				}
			}))
			defer server.Close()
			if problem == "retrying" || problem == "digest" || problem == "producer" || problem == "ok" {
				_, e := readCorpusGraphManifest(server.Client(), server.URL+"/tables/grepstein_corpus", row)
				if (e == nil) != (problem == "ok") {
					t.Fatal("graph evidence", e)
				}
			}
			action, pipeline, expected := "promote", "v2", "document_text"
			if problem == "restore" {
				action, pipeline, expected = "restore", "v1", "document_text_v2"
			}
			if problem == "legacy-locator" {
				action = "validate"
			}
			if problem == "attach" || problem == "validate" {
				action = problem
			}
			args := []string{"--url", server.URL, "--table", "grepstein_corpus", "--state", state, "--pipeline", pipeline, "--action", action, "--expected-index", expected, "--idempotency-key", "request"}
			if problem == "new-failure" || problem == "legacy-footer" {
				args = append(args, "--coverage", "available")
			}
			if problem == "available" {
				if migrateCmd(args) == nil {
					t.Fatal("default promoted partial coverage")
				}
				args = append(args, "--coverage", "available")
				if err := migrateCmd(args); err != nil {
					t.Fatal(err)
				}
				return
			}
			err := migrateCmd(args)
			if errors.Is(err, errMigrationSourcePending) != (problem == "source-pending") {
				t.Fatalf("unexpected source readiness for %s: %v", problem, err)
			}
			reason := map[string]string{
				"task-partial": "incomplete literal OCR", "task-absent": "incomplete literal OCR", "legacy-footer": "footer_only",
				"lost": "regressed against", "new-failure": "new OCR failure", "moved": "baseline changed", "bad-baseline": "PDF digest", "missing-candidate": "PDF digest"}[problem]
			if reason != "" && (err == nil || !strings.Contains(err.Error(), reason)) {
				t.Fatalf("expected %s for %s, got %v", reason, problem, err)
			}
			if (err == nil) != (problem == "ok" || problem == "baseline-partial" || problem == "legacy" || problem == "legacy-locator" || problem == "validate" || problem == "attach" || problem == "restore") {
				t.Fatal(problem, err)
			}
		})
	}
	if creates.Load() != 2 {
		t.Fatal(creates.Load())
	}
	if writes.Load() != 6 {
		t.Fatal(writes.Load())
	}
}

func TestMigrationRequiresExplicitPDFBinding(t *testing.T) {
	t.Setenv("GREPSTEIN_COLLECTIONS", strings.Replace(testExplorerCollections, `"profile":"pdf"`, `"profile":"pdf","text_index":"document_search"`, 1))
	for _, args := range [][]string{nil, {"--table", "grepstein_corpus"}, {"--table", "audio_table"}, {"--table", "pdf_table", "--alias", "another"}} {
		if migrateCmd(append([]string{"--pipeline", "v2"}, args...)) == nil {
			t.Errorf("accepted %v", args)
		}
	}
	if err := migrateCmd([]string{"--pipeline", "v2", "--table", "pdf_table"}); err != nil {
		t.Fatal(err)
	}
}

func TestVersionedTableSelection(t *testing.T) {
	t.Setenv("GREPSTEIN_COLLECTIONS", testExplorerCollections)
	var table string
	if _, err := pipelineForTable(DefaultAntflyURL, &table, "v2"); err == nil {
		t.Fatal("implicit migration table")
	}
	if _, err := pipelineForTable(DefaultAntflyURL, &table, ""); err != nil || table != "grepstein_corpus" {
		t.Fatal("legacy default", table, err)
	}
	if _, err := pipelineForTable(DefaultAntflyURL, &table, "v2"); err == nil {
		t.Fatal("unconfigured table")
	}
	table = "pdf_table"
	if _, err := pipelineForTable(DefaultAntflyURL, &table, "v2"); err != nil {
		t.Fatal(err)
	}
	if err := migrateCmd([]string{"--action", "promote", "--pipeline", "v2", "--table", table, "--idempotency-key", "switch"}); err == nil || !strings.Contains(err.Error(), "configure PDF text_index") {
		t.Fatal("promoted unused alias", err)
	}
}

func TestMigrationSourceIndex(t *testing.T) {
	for _, version := range []string{"full_text_index_v0", "full_text_index_v1"} {
		got, err := migrationSourceIndex([]byte(fmt.Sprintf(`{"indexes":{"%s":{"type":"full_text","sources":[]}}}`, version)))
		if err != nil || got != version {
			t.Fatal(got, err)
		}
	}
	for _, raw := range []string{`{}`, `{"indexes":{"full_text_index_v0":{"type":"full_text","sources":[{"artifact":"chunks"}]}}}`, `{"indexes":{"full_text_index_v1":{"type":"full_text","artifact_name":"chunks"}}}`, `{"indexes":{"full_text_index_v0":{"type":"full_text"},"full_text_index_v1":{"type":"full_text"}}}`} {
		if _, err := migrationSourceIndex([]byte(raw)); err == nil {
			t.Fatal("accepted", raw)
		}
	}
}

func TestMigrationTextField(t *testing.T) {
	for _, config := range []string{`{"field":"text","sources":[{"artifact":"units"}],"type":"full_text"}`, `{"sources":[{"artifact":"units","field":"text"}],"type":"full_text"}`} {
		if !pipelineTextIndex([]byte(`{"config":`+config+"}"), "units") || pipelineTextIndex([]byte(`{"config":`+strings.Replace(config, `"text"`, `"title"`, 1)+"}"), "units") {
			t.Fatal(config)
		}
	}
}

func TestVersionedCommandsRequirePDFPublication(t *testing.T) {
	t.Setenv("GREPSTEIN_COLLECTIONS", testExplorerCollections)
	state := t.TempDir()
	writeAppendState(t, state, []corpusRecord{{ID: "audio", Document: map[string]any{}}}, corpusConfig{Profile: "transcription"})
	for _, suffix := range []string{"v1", "v2"} {
		for _, cmd := range []func([]string) error{grepCmd, qualifyCmd, corpusGraphCmd} {
			if err := cmd([]string{"--state", state, "--pipeline", suffix, "--table", "pdf_table"}); err == nil || !strings.Contains(err.Error(), "PDF publication") {
				t.Fatal(suffix, err)
			}
		}
	}
	for _, name := range []string{"grep.json", "grep-v2.json"} {
		if _, err := os.Stat(filepath.Join(state, name)); !os.IsNotExist(err) {
			t.Fatal("unexpected binding", name, err)
		}
	}
	if err := grepCmd([]string{"--state", state, "--table", "audio_table"}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(state, "grep.json"))
	if err != nil || !strings.Contains(string(data), "transcript") {
		t.Fatal("missing legacy audio binding", err)
	}
}

func TestCaptionStage(t *testing.T) {
	t.Setenv("GREPSTEIN_COLLECTIONS", "")
	pin := "@" + strings.Repeat("a", 40)
	reader := filepath.Join(t.TempDir(), "reader.json")
	if err := atomicCorpusJSON(reader, map[string]string{"model": "lightonai/LightOnOCR-3-0.8B:safetensors" + pin, "provider": "antfly"}); err != nil {
		t.Fatal(err)
	}
	for _, choice := range []string{"primary", "recovery", "example/fresh-vlm" + pin} {
		var seen atomic.Bool
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == "GET" {
				fmt.Fprint(w, `{"artifacts":[]}`)
				return
			}
			if strings.HasSuffix(r.URL.Path, "/document_units_captions_v1/enrichment") {
				seen.Store(true)
				var body map[string]any
				json.NewDecoder(r.Body).Decode(&body)
				raw, _ := json.Marshal(body["producer"])
				for _, field := range []string{"captioning", "model_input", pin, map[string]string{"primary": "0.8B", "recovery": "4B"}[choice]} {
					if !strings.Contains(string(raw), field) {
						t.Error(string(raw))
					}
				}
				if strings.Contains(string(raw), "recovery_model") || strings.Contains(string(raw), `"generator"`) != strings.HasPrefix(choice, "example/") {
					t.Error(string(raw))
				}
			}
			fmt.Fprint(w, `{}`)
		}))
		args := []string{"--url", server.URL, "--table", "docs", "--pipeline", "captions_v1", "--reader-config", reader, "--recovery-model", "lightonai/LightOnOCR-3-4B:safetensors" + pin, "--caption-model", choice}
		if err := runMigration(append(args, "--action", "stage"), io.Discard); err != nil || !seen.Load() {
			t.Fatal(err)
		}
		server.Close()
		if err := runMigration([]string{"--url", server.URL, "--table", "docs", "--pipeline", "captions_v1", "--action", "promote"}, io.Discard); err == nil || !strings.Contains(err.Error(), "cannot replace") {
			t.Fatal(err)
		}
	}
}

func TestExternalCaptionDeployment(t *testing.T) {
	units := map[string]any{"producer": map[string]any{"config": map[string]any{}}, "producer_json": `{"config":{}}`}
	for _, executor := range []string{"reader", "generator"} {
		for _, revision := range []string{"", "latest", strings.Repeat("a", 64)} {
			err := configureCaptions(units, "vision-model", "", "", "", executor, "page", "openai", revision, 512)
			if revision == "latest" {
				if err == nil {
					t.Fatal("accepted malformed external deployment revision")
				}
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			body := fmt.Sprint(units)
			for _, token := range []string{revision, executor, "page", "vision-model"} {
				if !strings.Contains(body, token) {
					t.Fatal(body)
				}
			}
			if configureCaptions(units, "vision-model", "", "", "private", executor, "page", "openai", revision, 512) == nil {
				t.Fatal("accepted Antfly credentials on external route")
			}
		}
	}
}

func TestCombinedPDFPageProof(t *testing.T) {
	cs := []explorerCollection{{ID: "audio", Profile: "transcription", Table: "other"}, {ID: "pdf", Profile: "pdf", Table: "docs"}, {ID: "images", Profile: "captions", Table: "docs"}}
	selected, err := combinedCollections(cs, "combined:images")
	if err != nil || len(selected) != 2 || selected[0].ID != "pdf" {
		t.Fatal(selected, err)
	}
	if _, err := combinedCollections(cs, "combined:audio"); err == nil {
		t.Fatal("combined audio")
	}
	hit := func(method, digest, version string) map[string]json.RawMessage {
		p := map[string]any{"page_number": 2, "method": method, "source_sha256": digest}
		match := map[string]any{"hierarchy": map[string]any{"ancestors": map[string]any{"unit": map[string]any{"provenance": p}}}}
		doc := map[string]any{"_id": "doc", "_source": map[string]any{"version": version, "metadata": map[string]int{"page_start": 11}}, "hierarchy": map[string]any{"matches": []any{match}}}
		raw, _ := json.Marshal(map[string]any{"hits": []any{doc}})
		return map[string]json.RawMessage{"hits": raw}
	}
	digest := strings.Repeat("a", 64)
	version := digest + ":1"
	literal := hit("ocr", digest, version)
	stale := strings.Repeat("b", 64)
	pages, err := combinePages(selected, []map[string]json.RawMessage{hit("ocr", stale, version), hit("visual_description", stale, version)})
	if err != nil || len(pages) != 2 {
		t.Fatal("joined stale streams to a new source version", pages, err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		var body struct {
			Index string `json:"full_text_index"`
		}
		if err != nil || json.Unmarshal(raw, &body) != nil || (strings.Contains(string(raw), "filter_query") && !strings.Contains(string(raw), "provenance.source_sha256")) {
			http.Error(w, "missing proof", 400)
			return
		}
		switch body.Index {
		case "document_text_captions_v1":
			json.NewEncoder(w).Encode(hit("visual_description", digest, version))
		case corpusTextIndex:
			json.NewEncoder(w).Encode(literal)
		default:
			http.Error(w, "wrong index", 400)
		}
	}))
	defer server.Close()
	for i := range selected {
		selected[i].tableURL = server.URL
	}
	selected[1].TextIndex = "document_text_captions_v1"
	handler := explorerCollectionsHandler(selected, server.Client(), "", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", "/api/search?collection=combined:images&q=drive", nil))
	var result struct{ Pages []combinedPage }
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil || len(result.Pages) != 1 || len(result.Pages[0].Evidence) != 2 {
		t.Fatal(w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", "/api/search?collection=combined:images&q=drive&mode=graph", nil))
	if w.Code != 400 {
		t.Fatal(w.Code)
	}

	for _, tc := range []struct {
		hash, rev string
		want      int
	}{{digest, version, 1}, {"", version, 2}, {strings.Repeat("b", 64), version, 2}, {digest, digest + ":2", 2}} {
		pages, err := combinePages(selected, []map[string]json.RawMessage{literal, hit("visual_description", tc.hash, tc.rev)})
		if err != nil || len(pages) != tc.want || pages[0].Page != 12 || pages[0].Evidence[0].Generated {
			t.Fatal(pages, err)
		}
		if tc.want == 1 && (len(pages[0].Evidence) != 2 || !pages[0].Evidence[1].Generated) {
			t.Fatal(pages)
		}
	}
}

func TestDistinctCombinedRanks(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Index string `json:"full_text_index"`
			Limit int
		}
		if json.NewDecoder(r.Body).Decode(&body) != nil {
			http.Error(w, "bad request", 400)
			return
		}
		hits := []map[string]string{}
		for i := 0; i < min(35, body.Limit); i++ {
			n := i
			if body.Index == "visual" {
				n = 34 - i
			}
			hits = append(hits, map[string]string{"_id": fmt.Sprint(n)})
		}
		json.NewEncoder(w).Encode(map[string]any{"hits": map[string]any{"hits": hits}})
	}))
	defer server.Close()
	cs := []explorerCollection{{tableURL: server.URL}, {tableURL: server.URL}}
	seen := map[string]bool{}
	for page := 0; page < 2; page++ {
		ids, more, err := combinedRanks(t.Context(), server.Client(), cs, []map[string]any{{"full_text_index": "pdf"}, {"full_text_index": "visual"}}, page*20)
		if err != nil || more != (page == 0) || len(ids) != 20-page*5 {
			t.Fatal(ids, more, err)
		}
		for _, id := range ids {
			if seen[id] {
				t.Fatal("repeated", id)
			}
			seen[id] = true
		}
	}
	if len(seen) != 35 {
		t.Fatal(seen)
	}
}

func TestBuildCandidateRequiresSeparateBindingsAndNeverPromotes(t *testing.T) {
	t.Setenv("GREPSTEIN_COLLECTIONS", "")
	for _, mode := range []string{"missing", "active", "misbound", "existing", "incomplete"} {
		t.Run(mode, func(t *testing.T) {
			state := t.TempDir()
			writeAppendState(t, state, []corpusRecord{{ID: "doc", Document: map[string]any{"url": "gs://test/example.pdf"}}}, corpusConfig{Profile: "pdf"})
			var creates atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				path := strings.TrimPrefix(r.URL.Path, "/tables/grepstein_corpus")
				if r.Method != "GET" && (mode != "missing" || r.Method != "POST" || !strings.HasPrefix(path, "/indexes/")) {
					t.Errorf("unexpected write %s %s", r.Method, path)
					return
				}
				switch path {
				case "/artifacts":
					fmt.Fprint(w, `{"artifacts":[{"name":"document_units_v2","kind":"asset"},{"name":"document_chunks_v2","kind":"chunk","source_artifact_name":"document_units_v2"}]}`)
				case "":
					fmt.Fprint(w, `{"indexes":{"full_text_index_v1":{"type":"full_text"}}}`)
				case "/indexes/full_text_index_v1":
					fmt.Fprintf(w, `{"status":{"doc_count":1,"readiness":{"complete":%t,"queryable":true}},"shard_status":{"one":{"readiness":{"complete":%t,"queryable":true}}}}`, mode != "incomplete", mode != "incomplete")
				case "/index-aliases/document_search":
					idx := "document_text"
					if mode == "active" {
						idx = "document_text_v2"
					}
					json.NewEncoder(w).Encode(map[string]string{"index": idx})
				case "/indexes/document_units_text_v2", "/indexes/document_text_v2":
					if r.Method == "POST" {
						creates.Add(1)
						fmt.Fprint(w, "{}")
						return
					}
					if mode == "missing" || (mode == "misbound" && path == "/indexes/document_units_text_v2") {
						http.NotFound(w, r)
						return
					}
					artifact := "document_chunks_v2"
					if path == "/indexes/document_units_text_v2" || mode == "misbound" {
						artifact = "document_units_v2"
					}
					fmt.Fprintf(w, `{"config":{"type":"full_text","field":"text","sources":[{"artifact":"%s"}]}}`, artifact)
				default:
					t.Errorf("unexpected scan or alias change %s", path)
				}
			}))
			defer server.Close()
			var out strings.Builder
			err := runMigration([]string{"--action", "build", "--url", server.URL, "--table", "grepstein_corpus", "--pipeline", "v2", "--state", state}, &out)
			if (err == nil) != (mode == "missing" || mode == "existing") {
				t.Fatalf("build %s: %v", mode, err)
			}
			expected := int32(0)
			if mode == "missing" {
				expected = 2
			}
			if creates.Load() != expected || (err == nil && !strings.Contains(out.String(), `"qualified": false`)) {
				t.Fatal(creates.Load(), out.String())
			}
		})
	}
}

func TestPreservedStageRequiresBothWitnesses(t *testing.T) {
	t.Setenv("GREPSTEIN_COLLECTIONS", "")
	rev := "@" + strings.Repeat("b", 40)
	reader := filepath.Join(t.TempDir(), "reader.json")
	if err := atomicCorpusJSON(reader, map[string]string{"provider": "antfly", "model": "test/fast" + rev}); err != nil {
		t.Fatal(err)
	}
	var writes atomic.Int32
	var ready atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			names := []map[string]string{{"name": corpusUnits, "kind": "asset"}}
			if ready.Load() {
				names = append(names, map[string]string{"name": secondaryUnits, "kind": "asset"})
			}
			json.NewEncoder(w).Encode(map[string]any{"artifacts": names})
			return
		}
		if r.Method != "PUT" || r.Header.Get("If-None-Match") != "*" {
			t.Error("unconditional producer write")
		}
		n := writes.Add(1)
		if n == 1 || n == 3 {
			var b struct {
				Raw      string `json:"producer_json"`
				Producer struct {
					Config struct {
						OCR struct {
							Preserve string   `json:"preserve_from"`
							Compare  []string `json:"compare_with"`
							Detail   struct {
								DPI    int
								Pixels int `json:"max_pixels"`
							} `json:"recovery_render"`
						} `json:"ocr"`
					}
				}
			}
			if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
				t.Error(err)
			}
			if err := json.Unmarshal([]byte(b.Raw), &b.Producer); err != nil {
				t.Error(err)
			}
			o := b.Producer.Config.OCR
			if n == 1 && (o.Preserve != corpusUnits || strings.Join(o.Compare, ",") != secondaryUnits) {
				t.Errorf("unexpected retention %+v", o)
			}
			if n == 3 && (o.Preserve != "" || strings.Join(o.Compare, ",") != corpusUnits+","+secondaryUnits) {
				t.Errorf("expected comparison only, got %+v", o)
			}
			if o.Detail.DPI != 240 || o.Detail.Pixels != 6000000 {
				t.Error("missing review recipe")
			}
		}
		fmt.Fprint(w, "{}")
	}))
	defer server.Close()
	args := []string{"--url", server.URL, "--table", "grepstein_corpus", "--pipeline", "v3_preserved", "--action", "stage", "--grounding", "--reader-config", reader, "--recovery-model", "test/accurate" + rev, "--preserve-from", "v1"}
	if migrateCmd(args) == nil || writes.Load() != 0 {
		t.Fatal("staged without v2")
	}
	ready.Store(true)
	if err := migrateCmd(args); err != nil || writes.Load() != 2 {
		t.Fatal(err, writes.Load())
	}
	args[len(args)-1] = "v2"
	if migrateCmd(args) == nil || writes.Load() != 2 {
		t.Fatal("unqualified v2 used for retention")
	}
	if err := migrateCmd(args[:len(args)-2]); err != nil || writes.Load() != 4 {
		t.Fatal(err, writes.Load())
	}
}

func TestSingleReaderRoutingRetainsOnlyRequestedStages(t *testing.T) {
	reader := filepath.Join(t.TempDir(), "reader.json")
	const model = "lightonai/LightOnOCR-3-4B:safetensors"
	if err := atomicCorpusJSON(reader, map[string]string{"provider": "antfly", "model": model}); err != nil {
		t.Fatal(err)
	}
	for _, options := range []corpusIndexOptions{
		{Grounding: true, RecoveryDetail: true},
		{ContentAware: true},
		{DetectorModel: "org/det"},
		{DetectorModel: "org/det", Grounding: true, RecoveryDetail: true, PreserveFrom: corpusUnits},
	} {
		indexes, err := corpusIndexes("", "", "", reader, false, false, options)
		if err != nil {
			t.Fatal(err)
		}
		units := indexes[corpusTextIndex].(map[string]any)["enrichments"].([]any)[0].(map[string]any)
		var recipe map[string]any
		if err := json.Unmarshal([]byte(units["producer_json"].(string)), &recipe); err != nil {
			t.Fatal(err)
		}
		ocr := recipe["config"].(map[string]any)["ocr"].(map[string]any)
		ex := units["execution"].(map[string]any)
		if ocr["reader"].(map[string]any)["model"] != model || ocr["content_aware"] != true ||
			(ocr["prompt"] == "grounding") != options.Grounding || (ocr["detector"] != nil) != (options.DetectorModel != "") ||
			(ocr["preserve_from"] == corpusUnits) != (options.PreserveFrom != "") ||
			ocr["recovery_model"] != nil || ocr["recovery_render"] != nil || ex["max_ocr_recovery_regions"] != nil ||
			ex["batch_items"] != 1 || ex["max_output_tokens_per_item"] != 8192 {
			t.Fatalf("single-reader stages changed for %+v: %v %v", options, ocr, ex)
		}
	}
}

func TestRollingAntflyOCRSelectorsStayRolling(t *testing.T) {
	reader := filepath.Join(t.TempDir(), "reader.json")
	if err := atomicCorpusJSON(reader, map[string]string{"provider": "antfly", "model": "org/base:safetensors"}); err != nil {
		t.Fatal(err)
	}
	indexes, err := corpusIndexes("", "", "", reader, false, false, corpusIndexOptions{Grounding: true, RecoveryModel: "backup", DetectorModel: "org/det"})
	if err != nil {
		t.Fatal(err)
	}
	units := indexes[corpusTextIndex].(map[string]any)["enrichments"].([]any)[0].(map[string]any)
	var recipe map[string]any
	if err := json.Unmarshal([]byte(units["producer_json"].(string)), &recipe); err != nil {
		t.Fatal(err)
	}
	config := recipe["config"].(map[string]any)
	ocr := config["ocr"].(map[string]any)
	if ocr["reader"].(map[string]any)["model"] != "org/base:safetensors" || ocr["recovery_model"] != "backup" || ocr["detector"].(map[string]any)["model"] != "org/det" {
		t.Fatal(ocr)
	}
	if err := configureCaptions(units, "primary", "backup", "", "", "reader", "grounding", "antfly", "", 1024); err != nil {
		t.Fatal(err)
	}
	caption := units["producer"].(map[string]any)["config"].(map[string]any)["captioning"].(map[string]any)
	if caption["revision"] != nil || caption["reader"].(map[string]any)["model"] != "org/base:safetensors" {
		t.Fatal(caption)
	}
	for _, bad := range []string{"", "x@main", "alias@" + strings.Repeat("1", 40), "../x", "hf:", "x/./a", "connections/x/models/a", "/tmp/path"} {
		if validAntflyModel(bad) {
			t.Errorf("accepted %q", bad)
		}
	}
}
