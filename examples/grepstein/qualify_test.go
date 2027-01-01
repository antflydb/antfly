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
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestExtractionQualificationDoesNotEquateServingWithOCRCoverage(t *testing.T) {
	for _, problem := range []string{"", "changed_manifest", "failed_child", "publication_failed", "duplicate_page", "missing_published", "publication_changed", "embedded_only", "ocr_failed", "unknown_ocr", "stale_artifact", "stale_source", "missing_page", "unqualified_source", "pending", "unverified", "superseded", "published", "premature", "failed_reprocess", "in_progress", "last_error", "unknown_raw_ocr", "missing_manifest", "incomplete", "retryable_incomplete", "unknown_completion", "invalid_completion", "units_index_pending"} {
		t.Run(problem, func(t *testing.T) {
			state := t.TempDir()
			hash := strings.Repeat("a", 64)
			source := "gs://originals/objects/sha256/" + hash + ".pdf?generation=123"
			version := hash + ":123"
			if problem == "unqualified_source" {
				source = "s3://originals/objects/sha256/" + hash + ".pdf"
			}
			record := corpusRecord{ID: "source:1", Document: map[string]any{"url": source, "version": version, "metadata": map[string]any{"page_start": 1.0, "page_end": 2.0}}}
			raw, _ := json.Marshal(record)
			raw = append(raw, '\n')
			os.WriteFile(filepath.Join(state, "published.ndjson"), raw, 0600)
			digest := fmt.Sprintf("%x", sha256.Sum256(raw))
			atomicCorpusJSON(filepath.Join(state, "publication.json"), map[string]any{"sha256": digest, "records": 1})
			atomicCorpusJSON(filepath.Join(state, "sources.json"), corpusConfig{Profile: "pdf"})
			var changed atomic.Bool
			var manifests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.Contains(r.URL.Path, "/indexes/"):
					if problem == "units_index_pending" && strings.HasSuffix(r.URL.Path, "/"+corpusUnitsIndex) {
						fmt.Fprint(w, `{"status":{"milestones":{"complete":{"reached":false},"queryable":{"reached":false}}}}`)
						return
					}
					fmt.Fprint(w, `{"status":{"milestones":{"complete":{"reached":true},"queryable":{"reached":true}}},"shard_status":{"one":{"milestones":{"complete":{"reached":true},"queryable":{"reached":true}}}}}`)
				case strings.HasSuffix(r.URL.Path, "/query"):
					if problem == "publication_failed" {
						http.Error(w, `{"code":"document_artifact_publication_failed","message":"private"}`, 409)
						return
					}
					if problem == "failed_child" {
						fmt.Fprintf(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"1","_source":{"text":"","provenance":{"source_url":"%s","page_number":1}}},{"_id":"2","_source":{"text":"","provenance":{"source_url":"%s","page_number":2,"extraction_status":"failed_ocr"}}}]}}]}`, source, source)
						return
					}
					pages := []int{1, 2}
					if problem == "duplicate_page" {
						pages[1] = 1
					}
					if problem == "missing_published" {
						pages = pages[:1]
					}
					servePDFUnits(w, source, pages)
				case strings.Contains(r.URL.Path, "/artifacts/"):
					artifact := map[string]any{"source_url": source, "generation": 1, "unit_count": 2, "ocr_attempted_count": 2, "ocr_failed_count": 0, "route_type": "pdf", "merge_status": "converged"}
					if manifests.Add(1) > 1 && problem == "publication_changed" {
						artifact["generation"] = 2
					}
					switch problem {
					case "pending", "unverified", "superseded", "published":
						artifact["reprocess"] = map[string]any{"status": problem, "requested_generation": 1}
					case "premature":
						artifact["reprocess"] = map[string]any{"status": "published", "requested_generation": 2}
					case "embedded_only":
						artifact["ocr_attempted_count"] = 0
					case "ocr_failed":
						artifact["reprocess"] = map[string]any{"status": "published", "requested_generation": 1}
						artifact["ocr_failed_count"] = 1
					case "unknown_ocr":
						delete(artifact, "ocr_failed_count")
					case "stale_artifact":
						artifact["source_url"] = source + "4"
					case "missing_page":
						artifact["unit_count"] = 1
					case "failed_reprocess":
						// Failed refreshes preserve prior pages and serving indexes.
						artifact["route_type"] = "error"
						artifact["merge_status"] = "failed"
						artifact["last_error_code"] = "RemoteDocumentFetchFailed"
						artifact["ocr_attempted_count"] = 0
					case "in_progress":
						artifact["merge_status"] = "in_progress"
					case "last_error":
						artifact["last_error_code"] = "InvalidPdf"
					}
					manifest := map[string]any{"ocr_attempted_count": artifact["ocr_attempted_count"], "ocr_failed_count": artifact["ocr_failed_count"], "incomplete_unit_count": 0, "retryable_incomplete_unit_count": 0}
					switch problem {
					case "ocr_failed":
						manifest["incomplete_unit_count"] = 1
						manifest["ocr_failure_details"] = []any{map[string]any{"page_number": 2, "error_message": "ocr_text failed: ReadOutputTruncated; private"}}
					case "incomplete":
						manifest["incomplete_unit_count"] = 1
					case "retryable_incomplete":
						manifest["incomplete_unit_count"] = 1
						manifest["retryable_incomplete_unit_count"] = 1
					case "unknown_completion":
						delete(manifest, "incomplete_unit_count")
					case "invalid_completion":
						manifest["retryable_incomplete_unit_count"] = 1
					}
					if problem == "unknown_raw_ocr" {
						// The public summary normalizes absent raw counters to zero.
						artifact["ocr_attempted_count"] = 0
						artifact["ocr_failed_count"] = 0
						manifest = map[string]any{}
					}
					encoded, _ := json.Marshal(manifest)
					if problem != "missing_manifest" {
						artifact["manifest_json"] = string(encoded)
						if problem == "changed_manifest" && manifests.Load() > 1 {
							artifact["manifest_json"] = "{}"
						}
					}
					if r.URL.Query().Get("detail") != "raw" {
						t.Error("qualification must request raw OCR evidence")
					}
					json.NewEncoder(w).Encode(artifact)
				default:
					doc := map[string]any{"url": source, "version": version, "metadata": record.Document["metadata"]}
					if changed.Load() && strings.Contains(r.URL.Query().Get("fields"), "ocr_reviews.") && changed.CompareAndSwap(true, false) {
						doc["ocr_reviews"] = map[string]any{"v" + reviewHash([]byte(version)): map[string]any{"p1": map[string]any{"text": "reviewed", "location": map[string]any{"source_version": version, "original_page": 1}}}}
					}
					if problem == "stale_source" {
						doc["version"] = "new-version"
					}
					json.NewEncoder(w).Encode(doc)
				}
			}))
			defer server.Close()
			if problem == "" || problem == "failed_child" {
				record.Document["original_url"] = source
				base := filepath.Join(state, "record")
				profile, _ := processingProfile("pdf")
				err := exportRecord(t.Context(), server.Client(), server.URL+"/tables/corpus", profile, originalPipeline, record, base, nil)
				_, stat := os.Stat(base + ".json")
				if (err == nil) != (problem == "") || (stat == nil) != (problem == "") {
					t.Fatal(err, stat)
				}
				if problem == "" {
					visual, _ := selectPipeline("captions_v1")
					if err := exportRecord(t.Context(), server.Client(), server.URL+"/tables/corpus", captionProfile(), visual, record, base, nil); err == nil {
						t.Fatal("reused cached rows without validating the caption producer")
					}
					if err := os.WriteFile(base+".jsonl", []byte("truncated"), 0600); err != nil {
						t.Fatal(err)
					}
					if err := exportRecord(t.Context(), server.Client(), server.URL+"/tables/corpus", profile, originalPipeline, record, base, nil); err != nil {
						t.Fatal(err)
					}
					changed.Store(true)
					if err := exportRecord(t.Context(), server.Client(), server.URL+"/tables/corpus", profile, originalPipeline, record, base+"-changing", nil); err == nil || !strings.Contains(err.Error(), "published reviews changed") {
						t.Fatal(err)
					}
					raw, err := os.ReadFile(base + ".jsonl")
					if err != nil || strings.Contains(string(raw), "gs://") || !strings.Contains(string(raw), `"page":2`) {
						t.Fatal(err, string(raw))
					}
				}
				q, err := inspectPipeline(t.Context(), server.Client(), server.URL+"/tables/corpus", state, 2, originalPipeline, false, true)
				if problem == "failed_child" && (err != nil || q.Unverified != 1 || q.Complete) {
					t.Fatal(q, err)
				}
			}
			q, err := qualifyCorpus(server.Client(), server.URL+"/tables/corpus", state)
			if problem == "publication_failed" && (err == nil || !strings.Contains(err.Error(), "document_artifact_publication_failed") || strings.Contains(err.Error(), "private")) {
				t.Fatal(err)
			}
			if problem == "ocr_failed" && (err == nil || !strings.Contains(err.Error(), "ReadOutputTruncated on page 2") || strings.Contains(err.Error(), "private")) {
				t.Fatalf("missing or unsafe page diagnostic: %v", err)
			}
			if problem == "ocr_failed" && (q.OCRFailed != 1 || q.OCRAttempted != 2) {
				t.Fatalf("failed OCR counts were hidden: %+v", q)
			}
			expectedAttempts := 2
			if problem == "embedded_only" {
				expectedAttempts = 0
			}
			if problem != "" && problem != "embedded_only" && problem != "published" {
				if err == nil || q.Complete {
					t.Fatalf("incomplete extraction accepted: %+v", q)
				}
			} else if err != nil || !q.Complete || q.Pages != 2 || q.Records != 1 || q.OCRAttempted != expectedAttempts || q.PublicationSHA256 != digest {
				t.Fatalf("qualification failed: %+v %v", q, err)
			}
		})
	}
}

func TestOCRFailureGuidance(t *testing.T) {
	for outcome, want := range map[string]string{"ReadModelLoadTimeout": "readiness", "InferenceCapacityUnavailable": "capacity", "ReadRequestTimeout": "timed out", "ReadExecutionTimeout": "timed out", "missing_reference": "retained text", "footer_echo": "repeated the footer", "generated_description": "described a figure", "reference_mismatch": "retained text", "partial": "retained text", "output_limit": "smaller crops", "ReadOutputTruncated": "smaller crops", "unsupported_geometry": "rotation", "unpinned_reader": "Antfly OCR reader", "private": "reader limit"} {
		f := ocrFailure{Code: "ReadOutputTruncated", Message: "private; region_recovery=" + outcome + "; region_calls=2"}
		if got := f.guidance(); !strings.Contains(got, want) || strings.Contains(got, "private") {
			t.Fatalf("bad recovery guidance %q", got)
		}
	}
	if got := (ocrFailure{Message: "pdf_ocr failed: PdfRenderTimeout; private"}).guidance(); !strings.Contains(got, "PdfRenderTimeout") || strings.Contains(got, "private") {
		t.Fatalf("missing legacy PDF guidance %q", got)
	}
	for _, code := range []string{"OcrEvidenceRegression", "InferenceCapacityUnavailable", "ReadModelLoadTimeout", "ReadRequestTimeout", "ReadExecutionTimeout", "InvalidReadResultCount", "InvalidReadExecutionReport", "DocumentUnresolved", "ReadOutputTruncated", "PdfRenderTimeout", "RenderWorkerMemoryLimitExceeded", "RenderedPageOutputTooLarge"} {
		f := ocrFailure{Code: code, Message: "ocr_text failed: Other; private"}
		if got := f.guidance(); !strings.Contains(got, code) || strings.Contains(got, "private") {
			t.Fatalf("unexpected guidance %q", got)
		}
	}
	for _, message := range []string{"ocr_text failed: ReadOutputTruncatedExtra", "unexpected: PdfRenderTimeout"} {
		if got := (ocrFailure{Message: message}).guidance(); got != "" {
			t.Fatalf("misclassified %q", message)
		}
	}
}

func servePDFUnits(w http.ResponseWriter, source string, pages []int) {
	name, _, _ := strings.Cut(source, "?")
	digest := strings.TrimSuffix(filepath.Base(name), ".pdf")
	hits := []any{}
	for _, n := range pages {
		hits = append(hits, map[string]any{"_id": fmt.Sprint("page:", n), "_source": map[string]any{"text": "", "provenance": map[string]any{"method": "pdf_text", "tasks": map[string]string{"ocr": "completed"}, "ocr_attempted": true, "ocr_used": false, "extraction_status": "completed_no_text", "source_url": source, "source_sha256": digest, "page_number": n}}})
	}
	json.NewEncoder(w).Encode(map[string]any{"responses": []any{map[string]any{"status": 200, "hits": map[string]any{"hits": hits}}}})
}
func TestPublicationConflict(t *testing.T) {
	inner := `{"code":"document_artifact_publication_failed"}`
	wrapper, _ := json.Marshal(map[string]string{"error": inner})
	hosted, _ := json.Marshal(map[string]string{"detail": string(wrapper)})
	for _, tc := range []struct {
		status int
		body   string
		want   bool
	}{{409, string(hosted), true}, {409, inner, true}, {500, inner, false}, {409, `{"message":"document_artifact_publication_failed"}`, false}} {
		if publicationFailed(&corpusHTTPError{StatusCode: tc.status, Body: []byte(tc.body)}) != tc.want {
			t.Error(tc)
		}
	}
}

func TestPDFUnitContinuation(t *testing.T) {
	for _, tc := range []string{"exact", "extra", "changed", "missing", "partial", "unretained", "live"} {
		t.Run(tc, func(t *testing.T) {
			expected := 100
			if tc == "extra" {
				expected++
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
					return
				}
				hits := []any{}
				snapshot := "a"
				if tc == "unretained" {
					snapshot = ""
				}
				group := map[string]any{"status": 200, "live_read": tc == "live"}
				first, last := 1, 100
				if body["search_after"] != nil {
					if fmt.Sprint(body["search_after"]) != "[100 last]" || body["remote_snapshot"] != "a" {
						t.Error("lost continuation")
					}
					first, last = 101, expected
					switch tc {
					case "changed":
						snapshot = "b"
					case "missing":
						hits = nil
					case "partial":
						group["errors"] = []string{"partial"}
					}
				}
				for n := first; n <= last; n++ {
					hits = append(hits, map[string]any{"_id": fmt.Sprint(n), "_sort": []string{fmt.Sprint(n), "last"}, "_source": map[string]any{"provenance": map[string]any{"source_url": "source", "page_number": n}}})
				}
				group["hits"] = map[string]any{"hits": hits}
				group["remote_snapshot"] = snapshot
				json.NewEncoder(w).Encode(map[string]any{"responses": []any{group}})
			}))
			defer server.Close()
			_, err := qualifyMediaUnits(context.Background(), server.Client(), server.URL, "doc", "source", expected, corpusProfile{Evidence: pdfPageEvidence})
			if (err == nil) != (tc == "exact" || tc == "extra") {
				t.Fatalf("unexpected continuation result %v", err)
			}
		})
	}
}

func TestExportUnitProjection(t *testing.T) {
	for _, tc := range []string{"missing", "blank"} {
		t.Run(tc, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body struct{ Limit int }
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
					return
				}
				switch body.Limit {
				case 100:
					w.WriteHeader(413)
				case 50:
					fmt.Fprint(w, `{"responses":[{"status":413}]}`)
				case 25:
					if tc == "blank" {
						servePDFUnits(w, "source", []int{1})
						return
					}
					fmt.Fprint(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"1","_source":{"provenance":{"source_url":"source","page_number":1}}}]}}]}`)
				default:
					t.Errorf("unexpected limit %d", body.Limit)
				}
			}))
			defer server.Close()
			out := recordExport{enc: json.NewEncoder(io.Discard), generation: 1, first: 1}
			_, err := walkQualifiedUnits(t.Context(), server.Client(), server.URL, "doc", "source", 1, corpusProfile{Evidence: pdfPageEvidence}, corpusUnits, &out, -1, true)
			if tc == "blank" && err != nil || tc == "missing" && (err == nil || !strings.Contains(err.Error(), "missing unit text")) {
				t.Fatal(err)
			}
		})
	}
}

func TestPartialPublicationRequiresExactNativeEvidence(t *testing.T) {
	digest := strings.Repeat("a", 64)
	source := "gs://originals/objects/sha256/" + digest + ".pdf?generation=123"
	id := "doj-01:EFTA00000528.pdf:p0000001"
	record := corpusRecord{ID: id, unitsArtifact: "document_units_v2", Document: map[string]any{"url": source, "version": digest + ":123", "metadata": map[string]any{"page_start": 1.0, "page_end": 1.0}}}
	one, zero := 1, 0
	m := ocrInventory{Name: record.unitsArtifact, URL: source, ID: id, Generation: 9, Fingerprint: "f", Count: 1, PDFDigest: digest, Route: "pdf", Failed: &one, Attempted: &one, Incomplete: &one, Retryable: &zero, Pages: []int{1}}
	raw := func() []byte {
		manifest, _ := json.Marshal(m)
		b, _ := json.Marshal(ocrSnapshot{ID: id, Name: record.unitsArtifact, URL: source, Fingerprint: "f", Generation: 9, Count: 1, Merge: "converged", Raw: string(manifest)})
		return b
	}
	if validateCandidatePDF(raw(), record) == nil {
		t.Fatal("strict publication accepted incomplete OCR")
	}
	var pages []int
	if err := validatePDFCoverage(raw(), record, true, &pages); err != nil || len(pages) != 1 {
		t.Fatal(pages, err)
	}
	for _, problem := range []string{"", "mismatch", "empty", "wrong_count", "missing_stamp", "missing_use", "generated", "pending", "unexpected", "stale", "completed_visual", "completed_count"} {
		t.Run(problem, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				used := "false"
				if problem == "missing_use" {
					used = "null"
				}
				status, method, text, sha := "failed_ocr", "pdf_text", "EFTA00000528", digest
				switch problem {
				case "completed_visual":
					status, method = "completed", "visual_description"
				case "completed_count", "mismatch":
					status = "completed"
				case "empty":
					text = ""
				case "missing_stamp":
					text = "other"
				case "generated":
					method = "visual_description"
				case "pending":
					status = "pending_ocr"
				case "stale":
					sha = strings.Repeat("b", 64)
				}
				fmt.Fprintf(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"1","_source":{"text":%q,"provenance":{"method":%q,"source_url":%q,"source_sha256":%q,"page_number":1,"ocr_attempted":true,"ocr_used":%s,"extraction_status":%q}}}]}}]}`, text, method, source, sha, used, status)
			}))
			defer server.Close()
			failed := pages
			if problem == "unexpected" || strings.HasPrefix(problem, "completed_") {
				failed = nil
			}
			expected := 1
			if problem == "wrong_count" || problem == "completed_count" {
				expected = 0
			}
			_, err := checkPublishedUnits(t.Context(), server.Client(), server.URL, id, source, 1, corpusProfile{Evidence: pdfPageEvidence}, record.unitsArtifact, nil, expected, true, failed)
			if (err == nil) != (problem == "") {
				t.Fatalf("unexpected qualification result %v", err)
			}
		})
	}
	m.Retryable = &one
	if validatePDFCoverage(raw(), record, true, &pages) == nil {
		t.Fatal("accepted a retryable failure")
	}
	m.Retryable = &zero
	m.PDFDigest = strings.Repeat("b", 64)
	if validatePDFCoverage(raw(), record, true, &pages) == nil {
		t.Fatal("accepted changed digest")
	}
}

func TestServingCoverageRequiresBothPublishedIndexes(t *testing.T) {
	good := `{"milestones":{"queryable":{"reached":true}},"incarnation":"a","target_revision":2,"published_revision":2}`
	for _, tc := range []struct{ key, change, want string }{
		{"", "", "partial"},
		{`"queryable":{"reached":true}},"incarnation":"a","target_revision":2`, `"queryable":{"reached":true},"complete":{"reached":true}},"incarnation":"a","target_revision":3`, "unknown"},
		{`"published_revision":2`, `"published_revision":1`, "unknown"},
		{`"incarnation":"a"`, `"incarnation":""`, "unknown"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				p, _ := selectPipeline("v2")
				source, shard := p.chunks, good
				switch r.URL.Path {
				case "/index-aliases/document_search":
					fmt.Fprintf(w, "{\"index\":%q}", p.text)
					return
				case "/indexes/" + p.pages:
					source = p.units
					shard = strings.Replace(good, tc.key, tc.change, 1)
				case "/indexes/" + p.text:
				default:
					t.Errorf("unexpected %s", r.URL)
					return
				}
				fmt.Fprintf(w, `{"config":{"type":"full_text","field":"text","sources":[{"artifact":%q}]},"status":%s,"shard_status":{"one":%s}}`, source, good, shard)
			}))
			defer s.Close()
			if got := observePDFIndex(t.Context(), s.Client(), s.URL); got != tc.want {
				t.Fatalf("got %s", got)
			}
		})
	}
}

func TestInterruptedRecoveryRequiresConsistentEvidence(t *testing.T) {
	failed := recoveryReceipt{Calls: 2, Outcome: "failed", Route: "detected", ModelHash: strings.Repeat("a", 64)}
	terminal := failed
	terminal.Outcome = "rejected"
	for _, tc := range []struct {
		warning string
		receipt recoveryReceipt
		want    string
	}{
		{"evidence; region_recovery=Timeout; region_calls=2", failed, "Timeout"},
		{"; region_recovery=ReadModelLoadTimeout; region_preflight=true; region_calls=2", failed, "ReadModelLoadTimeout"},
		{"; region_recovery=InferenceCapacityUnavailable; region_calls=0", recoveryReceipt{}, "InferenceCapacityUnavailable"},
		{"; region_recovery=Timeout; region_calls=0", failed, ""},
		{"; region_recovery=Timeout; region_calls=2", recoveryReceipt{}, ""},
		{"; region_recovery=Timeout; region_calls=1", failed, ""},
		{"; region_recovery=Timeout; region_calls=2", terminal, ""},
		{"; region_recovery=Timeout; region_calls=2; region_recovery=output_limit; region_calls=2", failed, ""},
		{"; region_recovery=arbitrary; region_calls=2", failed, ""},
	} {
		if got := recoveryInterruption(tc.warning, tc.receipt); got != tc.want {
			t.Errorf("%q got %q, want %q", tc.warning, got, tc.want)
		}
	}
}

func TestReviewQueueCountsPagesOncePerWindow(t *testing.T) {
	var c reviewQueueCounts
	c.addWindow([]literalIssue{{Page: 5, Reason: "literal_disagreement"}, {Page: 6, Reason: "literal_regression"}, {Page: 5, Reason: "failed_ocr"}, {Page: 5, Reason: "secondary_literal_regression"}, {Page: 6, Reason: "footer_only"}})
	c.addWindow([]literalIssue{{Page: 6, Reason: "literal_disagreement"}})
	c.addWindow([]literalIssue{{Reason: "unverified_record"}})
	if c != (reviewQueueCounts{Pages: 3, Failed: 1, Blocked: 1}) {
		t.Fatalf("wrong review counts %+v", c)
	}
}

func TestV3QualificationCollectsEveryIndependentRecordBeforeRefusingCutover(t *testing.T) {
	t.Setenv("GREPSTEIN_REVIEW_TABLE", "decisions")
	t.Setenv("GREPSTEIN_COLLECTIONS", testExplorerCollections)
	t.Setenv("ANTFLY_API_KEY", "reader")
	state := t.TempDir()
	writeAppendState(t, state, []corpusRecord{
		{ID: "first", Document: map[string]any{"url": "unbound"}},
		{ID: "second", Document: map[string]any{"url": "unbound"}},
		{ID: "third", Document: map[string]any{"url": "unbound"}},
	}, corpusConfig{Profile: "pdf"})
	var scans atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/tables/decisions/documents" || r.Method != http.MethodPost {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
			return
		}
		scans.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	pipeline, err := selectPipeline("v3_preserved")
	if err != nil {
		t.Fatal(err)
	}
	for _, coverage := range []string{"complete", "available"} {
		// One worker guarantees that the next record was not already running.
		q, err := inspectPublication(t.Context(), server.Client(), server.URL+"/tables/pdf_table", state, 1, pipeline, false, false, coverage == "available", corpusUnits)
		if err == nil || q.Complete || q.Unverified != 3 || q.ReviewIssues != 3 || q.Records != 0 ||
			!strings.Contains(err.Error(), "--coverage "+coverage) {
			t.Fatalf("%s scan ended early or permitted publication: %+v %v", coverage, q, err)
		}
	}
	if scans.Load() != 8 {
		t.Fatalf("expected both journal ranges before and after the scan, got %d", scans.Load())
	}
	queue := filepath.Join(state, "available.jsonl")
	err = qualifyCmd([]string{"--url", server.URL, "--state", state, "--table", "pdf_table", "--pipeline", "v3_preserved", "--compare-to", "v1", "--coverage", "available", "--concurrency", "1", "--review-queue", queue})
	if err == nil || !strings.Contains(err.Error(), "3 unresolved issues") {
		t.Fatalf("queue: %v", err)
	}
	raw, err := os.ReadFile(queue)
	if err != nil || strings.Count(string(raw), "unverified_record\"") != 3 || !strings.Contains(string(raw), "\"end\":true") || scans.Load() != 12 {
		t.Fatalf("missing queue entries or journal recheck: %s %v", raw, err)
	}
}

func TestQualificationStopsOnSharedCredentialExpiry(t *testing.T) {
	t.Setenv("GREPSTEIN_REVIEW_TABLE", "decisions")
	t.Setenv("GREPSTEIN_COLLECTIONS", testExplorerCollections)
	t.Setenv("ANTFLY_API_KEY", "reader")
	state := t.TempDir()
	hash := strings.Repeat("a", 64)
	var records []corpusRecord
	for i := range 24 {
		records = append(records, corpusRecord{ID: fmt.Sprintf("source-%d", i), Document: map[string]any{
			"url":     "gs://originals/objects/sha256/" + hash + ".pdf?generation=123",
			"version": hash + ":123", "metadata": map[string]any{"page_start": 1, "page_end": 1},
		}})
	}
	writeAppendState(t, state, records, corpusConfig{Profile: "pdf"})
	for _, tc := range []struct {
		name                string
		concurrency, status int
	}{
		{"expired", 1, http.StatusUnauthorized},
		{"parallel", 4, http.StatusUnauthorized},
		{"record denied", 1, http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/tables/decisions/documents" {
					return
				}
				reads.Add(1)
				http.Error(w, "private diagnostic", tc.status)
			}))
			defer server.Close()
			queue := filepath.Join(t.TempDir(), "queue.jsonl")
			err := qualifyCmd([]string{"--url", server.URL, "--state", state, "--table", "pdf_table", "--pipeline", "v3_preserved", "--compare-to", "v1", "--coverage", "available", "--concurrency", fmt.Sprint(tc.concurrency), "--review-queue", queue})
			raw, readErr := os.ReadFile(queue)
			if err == nil || readErr != nil || strings.Contains(err.Error(), "private diagnostic") || strings.Contains(string(raw), "private diagnostic") {
				t.Fatalf("unexpected diagnostic: %v %v %s", err, readErr, raw)
			}
			n := int(reads.Load())
			if tc.status == http.StatusUnauthorized {
				if n < 1 || n > tc.concurrency || len(raw) != 0 || !strings.Contains(err.Error(), "401") {
					t.Fatalf("expired credential: %d reads, queue %q, error %v", n, raw, err)
				}
			} else if n != len(records) || strings.Count(string(raw), "unverified_record\"") != n || !strings.Contains(string(raw), "\"end\":true") {
				t.Fatalf("record-specific denial: %d reads, queue %q, error %v", n, raw, err)
			}
		})
	}
}

func TestLiteralReviewQueueIsPrivateAndCannotQualify(t *testing.T) {
	t.Setenv("GREPSTEIN_REVIEW_TABLE", "decisions")
	t.Setenv("ANTFLY_API_KEY", "reader")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/tables/decisions/documents" || r.Method != http.MethodPost {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	t.Setenv("GREPSTEIN_COLLECTIONS", testExplorerCollections)
	state := t.TempDir()
	// Invalid windows must remain visible even when both workers fail.
	writeAppendState(t, state, []corpusRecord{
		{ID: "left", Document: map[string]any{"url": "private"}},
		{ID: "right", Document: map[string]any{"url": "private"}},
	}, corpusConfig{Profile: "pdf"})
	queue := filepath.Join(state, "review.jsonl")
	args := []string{"--url", server.URL, "--state", state, "--table", "pdf_table", "--pipeline", "v3_preserved", "--compare-to", "v1", "--review-queue", queue}
	if err := qualifyCmd(append(args, "--output", filepath.Join(state, "receipt.json"))); err == nil || !strings.Contains(err.Error(), "--output") {
		t.Fatalf("receipt permitted %v", err)
	}
	if err := qualifyCmd(args); err == nil || !strings.Contains(err.Error(), "2 unresolved issues") {
		t.Fatalf("missing unresolved result %v", err)
	}
	info, err := os.Stat(queue)
	if err != nil || info.Mode().Perm()&0077 != 0 {
		t.Fatal("queue is not private", err)
	}
	data, err := os.ReadFile(queue)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 3 || strings.Contains(string(data), "private") {
		t.Fatal("unexpected diagnostic output", lines)
	}
	seen := map[string]bool{}
	for _, line := range lines[:2] {
		var issue literalIssue
		if json.Unmarshal([]byte(line), &issue) != nil || issue.Reason != "unverified_record" || issue.Page != 0 {
			t.Fatal(line)
		}
		seen[issue.ID] = true
	}
	var end struct {
		End                 bool
		Issues              int
		Unverified          int `json:"unverified_records"`
		Review              *reviewQueueCounts
		Baseline, Candidate string
	}
	if !seen["left"] || !seen["right"] || json.Unmarshal([]byte(lines[2]), &end) != nil || !end.End || end.Issues != 2 || end.Unverified != 2 || end.Review == nil || end.Review.Pages != 0 || end.Baseline != corpusUnits || end.Candidate != "document_units_v3_preserved" {
		t.Fatal(lines)
	}
	if err := qualifyCmd(args); !os.IsExist(err) {
		t.Fatalf("overwrote existing work list %v", err)
	}
}

func TestLegacyOCRPlaceholderIsNotLiteralEvidence(t *testing.T) {
	original := "Label 3312\n ![image](image_1.png)\r\nABCD00000012"
	projected := legacyLiteral(original)
	if projected != "Label 3312\n\nABCD00000012" || candidateEvidence("id", 1, original) == nil {
		t.Fatal("placeholder must be removed only for the baseline")
	}
	reference := literalBaseline{pages: []string{projected}}
	if reference.compare(1, "Label 3312\nABCD00000012") != nil || reference.compare(1, "ABCD00000012") == nil {
		t.Fatal("surrounding labels remain mandatory")
	}
	const row = "![image](image_1.png)\t ![image](image_22.png)"
	if got := legacyLiteral("header\n " + row + "\r\nIMG_3312.JPG"); got != "header\n\nIMG_3312.JPG" {
		t.Fatalf("grouped placeholders changed surrounding labels: %q", got)
	}
	for _, s := range []string{row + " 9", "ref " + row, "<td>" + row + "</td>", row + " ![image](image_.png)", row + "![image](image_3.png)", "label ![image](image_2.png)", "![image](image_x.png)", "![words](path)", "<img src=\"caption\">"} {
		if legacyLiteral(s) != s || candidateEvidence("id", 1, s) == nil {
			t.Fatal("ambiguous image markup", s)
		}
	}
}

func TestPublicationReadabilityDoesNotAttestToAlternate(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "grounded_page_json") {
			t.Error("readability probe fetched private evidence")
		}
		fmt.Fprint(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"one","_source":{
			"text":"Open weekdays AB12345678","provenance":{"source_url":"source","page_number":1,
			"method":"ocr_retained","ocr_attempted":true,"ocr_used":true,"extraction_status":"completed",
			"tasks":{"ocr":"partial"},"quality":{"version":1,"status":"needs_review","reasons":["literal_disagreement"]},
			"ocr_recovery":{"route":"quality_retry","calls":1,"outcome":"review"}}}}]}}]}`)
	}))
	defer srv.Close()
	if _, err := qualifyProducerUnits(t.Context(), srv.Client(), srv.URL, "pdf", "source", 1, corpusProfile{Evidence: pdfPageEvidence}, correctedUnits); err != nil {
		t.Fatal(err)
	}
}

func TestUnsupportedComparisonStillRequiresReview(t *testing.T) {
	for _, tc := range []struct{ left, right, candidate, reason string }{
		{"<invoice", "<invoice", "<invoice", "literal_comparison_unsupported"},
		{"A", "A", "<invoice", "literal_comparison_unsupported"},
		{"<invoice", "A B", "A", "secondary_literal_regression"},
		{"A B", "<invoice", "A", "literal_regression"},
		{"A B", "A C", "A", "both_literal_regression"},
		{"", "A", "A", "literal_disagreement"},
	} {
		s := comparisonSet{primary: &literalBaseline{pages: []string{tc.left}}, secondary: &literalBaseline{pages: []string{tc.right}}}
		got, proof, _, err := s.assess(1, tc.candidate, false)
		if err != nil || got != tc.reason || !reviewDigest.MatchString(proof) {
			t.Fatalf("comparison %+v: %q, %v", tc, got, err)
		}
	}
}

func TestLegacyPartialOCRProjectsOnlySyntheticMarkers(t *testing.T) {
	digest := strings.Repeat("a", 64)
	source := "gs://originals/objects/sha256/" + digest + ".pdf?generation=1"
	for _, method := range []string{"ocr_text", "pdf_text"} {
		const original = "Line one\n![image](image_1.png)\nLine two"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"one","_source":{"text":%q,"provenance":{"source_url":%q,"source_sha256":%q,"method":%q,"page_number":1,"ocr_attempted":true,"ocr_used":%t,"extraction_status":"completed","tasks":{"ocr":"partial"}}}}]}}]}`, original, source, digest, method, method == "ocr_text")
		}))
		var got string
		_, err := walkLiteralPages(t.Context(), srv.Client(), srv.URL+"/tables/source", "doc", source, 1, corpusProfile{Evidence: pdfPageEvidence}, corpusUnits, nil, 1, true, nil, &ocrInventory{PDFDigest: digest}, nil, func(n int, text string, _ literalOrigin) error { got = text; return nil })
		srv.Close()
		want := original
		if method == "ocr_text" {
			want = "Line one\n\nLine two"
		}
		if err != nil || got != want {
			t.Fatalf("%s: got %q, err %v", method, got, err)
		}
	}
}

func scanPageForTest() map[string]any {
	return scanPageWithReader("org/reader@" + strings.Repeat("b", 40))
}

func scanPageWithReader(reader string) map[string]any {
	const text = "The original owner's copy is unchanged and includes every word."
	pdf := strings.Repeat("a", 64)
	frame := fmt.Sprintf(`{"version":1,"reader":%q,"width":800,"height":1000,"candidates":[],"missing":[],"ambiguous_table":[]}`, reader)
	receipt := fmt.Sprintf(`{"embedded_text_proof":{"version":1,"pdf_sha256":%q,"page":1,"reader":%q,"text_sha256":%q,"reading_sha256":%q,"grounding_sha256":%q}}`, pdf, reader, reviewHash([]byte(text)), reviewHash([]byte(strings.ReplaceAll(text, "'", "’"))), reviewHash([]byte(frame)))
	return map[string]any{"text": text, "provenance": map[string]any{
		"source_url": "gs://originals/objects/sha256/" + pdf + ".pdf?generation=1", "page_number": float64(1), "method": "pdf_text", "source_sha256": pdf,
		"ocr_attempted": true, "ocr_used": false, "extraction_status": "completed_embedded_preferred", "ocr_output_quality": receipt, "ocr_trigger_reasons": "unverified_text_layer",
		"ocr_rendered_width": 800, "ocr_rendered_height": 1000, "grounded_page_json": frame,
		"tasks": map[string]any{"native_text": "completed", "ocr": "completed"}, "quality": map[string]any{"version": float64(1), "status": "accepted"},
		"native_text_diagnostics": map[string]any{"policy": "page", "semantic_coverage": "partial", "has_nontext_visual": true, "invisible_runs": 1, "source_run_count": 2, "extraction_complete": true, "emitted_run_count": 2, "glyph_mappings": map[string]int{"fallback": 99}},
	}}
}

func TestScanConfirmationIsBoundToThePublishedPage(t *testing.T) {
	for _, tc := range []string{"match", "managed", "managed alias", "managed mutable", "empty connection", "invalid route", "different connection", "hybrid", "clean OCR", "old", "stale", "other source", "other page", "mutable", "crop", "conflict", "missing", "wrong reader", "warning", "incomplete", "changed task", "no diagnostics", "altered frame", "malformed", "missing runs", "missing completion", "unresolved glyphs", "unrendered annotations", "incomplete text"} {
		t.Run(tc, func(t *testing.T) {
			row := scanPageForTest()
			model := "hf:org/reader:variant@" + strings.Repeat("b", 40)
			switch tc {
			case "managed", "different connection":
				row = scanPageWithReader("connections/vision/models/" + model)
			case "managed alias":
				row = scanPageWithReader("connections/vision/models/reader@" + strings.Repeat("b", 40))
			case "managed mutable":
				row = scanPageWithReader("connections/vision/models/org/reader@latest")
			case "empty connection":
				row = scanPageWithReader("connections//models/" + model)
			case "invalid route":
				row = scanPageWithReader("connections/one/two/models/" + model)
			}
			p := row["provenance"].(map[string]any)
			receipt := p["ocr_output_quality"].(string)
			frame := p["grounded_page_json"].(string)
			switch tc {
			case "different connection":
				p["ocr_output_quality"] = strings.Replace(receipt, "/vision/", "/other/", 1)
			case "hybrid", "clean OCR":
				p["method"], p["ocr_used"], p["extraction_status"] = "ocr_text", true, "completed"
				p["ocr_trigger_reasons"] = "garbled"
				delete(p, "ocr_output_quality")
				if tc == "hybrid" {
					p["extraction_warning"] = "ocr_selected_low_quality;ocr_numeric_table_hybrid; region_calls=1"
				}
			case "old":
				delete(p, "ocr_output_quality")
			case "stale":
				row["text"] = "stale"
			case "other source":
				p["ocr_output_quality"] = strings.Replace(receipt, strings.Repeat("a", 64), strings.Repeat("c", 64), 1)
			case "other page":
				p["ocr_output_quality"] = strings.Replace(receipt, `"page":1`, `"page":2`, 1)
			case "mutable":
				p["ocr_output_quality"] = strings.Replace(receipt, "@"+strings.Repeat("b", 40), "", 1)
			case "crop":
				p["ocr_trigger_reasons"] = "too_short,ink_region:0:0:100:100"
			case "conflict":
				p["ocr_output_quality"] = `{"comparison_disagreement":true,` + receipt[1:]
			case "missing":
				p["grounded_page_json"] = strings.Replace(frame, `"missing":[]`, `"missing":[[1,2,3,4]]`, 1)
			case "wrong reader":
				p["grounded_page_json"] = strings.Replace(frame, "org/reader", "org/other", 1)
			case "warning":
				p["extraction_warning"] = "pdf_render_quality:degraded"
			case "incomplete":
				p["tasks"].(map[string]any)["ocr"] = "partial"
			case "no diagnostics":
				delete(p, "native_text_diagnostics")
			case "missing runs":
				object(p["native_text_diagnostics"])["emitted_run_count"] = 1
			case "missing completion":
				delete(object(p["native_text_diagnostics"]), "extraction_complete")
			case "unresolved glyphs":
				object(p["native_text_diagnostics"])["glyph_mappings"].(map[string]int)["unresolved"] = 1
			case "unrendered annotations":
				object(p["native_text_diagnostics"])["has_unrendered_annotations"] = true
			case "incomplete text":
				object(p["native_text_diagnostics"])["actual_text_incomplete"] = true
			case "altered frame":
				p["grounded_page_json"] = frame + " "
			case "changed task":
				p["ocr_used"] = true
			case "malformed":
				p["ocr_output_quality"] = "{"
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				if !strings.Contains(string(body), "provenance.ocr_trigger_reasons") {
					t.Error("no corroboration trigger requested")
				}
				filtered := map[string]any{}
				for k, v := range p {
					if strings.Contains(string(body), "provenance."+k) {
						filtered[k] = v
					}
				}
				raw, _ := json.Marshal(map[string]any{"text": row["text"], "provenance": filtered})
				fmt.Fprintf(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"one","_source":%s}]}}]}`, raw)
			}))
			defer srv.Close()
			_, err := walkLiteralPages(t.Context(), srv.Client(), srv.URL+"/tables/source", "doc", p["source_url"].(string), 1, corpusProfile{Evidence: pdfPageEvidence}, correctedUnits, nil, 1, true, nil, nil, nil, nil)
			if (err == nil) != (tc == "match" || tc == "managed" || tc == "clean OCR") {
				t.Fatalf("unexpected qualification: %v", err)
			}
		})
	}
}

func TestReviewQueueSeparatesTerminalFailuresFromSiblingDisagreements(t *testing.T) {
	t.Setenv("ANTFLY_API_KEY", "reader")
	t.Setenv("GREPSTEIN_REVIEW_TABLE", "")
	digest := strings.Repeat("a", 64)
	source := "gs://originals/objects/sha256/" + digest + ".pdf?generation=123"
	record := corpusRecord{ID: "pdf", Document: map[string]any{"mime_type": "application/pdf", "url": source, "version": digest + ":123", "metadata": map[string]any{"page_start": 26.0, "page_end": 27.0, "original_pages": 48.0}}}
	profile, _ := processingProfile("pdf")
	for _, problem := range []string{"", "expired_review", "solid_panel", "hybrid", "rejected", "rejected_complete", "inherited_rejected", "moving_rejection", "two_bad_pages", "retryable", "changed", "bad_page", "unexpected_failure", "inherited", "inherited_changed", "inherited_partial", "inherited_late_loss"} {
		t.Run(problem, func(t *testing.T) {
			loads := 0
			inherited := strings.HasPrefix(problem, "inherited")
			failed, selected := 1, 2
			if problem == "inherited_late_loss" {
				failed, selected = 2, 1
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if problem == "expired_review" {
					r.URL.Path = strings.TrimPrefix(r.URL.Path, "/tables/pdf_table")
				}
				if problem == "expired_review" && r.URL.Query().Get("fields") == "version,metadata,mime_type,url" {
					http.Error(w, "expired", http.StatusUnauthorized)
					return
				}
				switch {
				case r.URL.Path == "/documents/pdf":
					json.NewEncoder(w).Encode(record.Document)
				case strings.Contains(r.URL.Path, "/artifacts/"):
					_, name, _ := strings.Cut(r.URL.Path, "/artifacts/")
					m := map[string]any{"source_url": source, "source_fingerprint": "f", "generation": 3, "unit_count": 2, "route_type": "pdf", "_parent_doc_key": "pdf", "_artifact_name": name, "pdf_sha256": digest, "ocr_attempted_count": 2, "ocr_failed_count": 0, "incomplete_unit_count": 0, "retryable_incomplete_unit_count": 0}
					if (name == correctedUnits && problem != "rejected_complete") || inherited && name == corpusUnits {
						loads++
						m["ocr_failed_count"], m["incomplete_unit_count"], m["ocr_failed_page_numbers"] = 1, 1, []int{failed}
						if problem == "retryable" {
							m["retryable_incomplete_unit_count"] = 1
						}
						if problem == "changed" && loads > 1 {
							m["generation"] = 4
						}
						if problem == "bad_page" {
							m["ocr_failed_page_numbers"] = []int{3}
						}
					}
					raw, _ := json.Marshal(m)
					m["document_id"], m["artifact_name"], m["manifest_json"], m["merge_status"] = "pdf", name, string(raw), "converged"
					if name == correctedUnits && (problem == "rejected" || problem == "moving_rejection" || problem == "rejected_complete" || problem == "inherited_rejected") {
						seq := 9
						if problem == "moving_rejection" {
							seq += loads
						}
						m["reprocess"] = map[string]any{"accepted_sequence": seq, "requested_generation": 4, "status": "failed", "error_code": "OcrEvidenceRegression"}
					}
					json.NewEncoder(w).Encode(m)
				case r.URL.Path == "/query":
					payload, _ := io.ReadAll(r.Body)
					candidate := strings.Contains(string(payload), correctedUnits)
					var hits []any
					for page := 1; page <= 2; page++ {
						text := "One two three four"
						method, state, task, used := "ocr_text", "completed", "completed", true
						if (candidate && problem != "rejected_complete" || inherited && strings.Contains(string(payload), corpusUnits)) && page == failed {
							if candidate && problem == "inherited_changed" {
								text += " extra"
							}
							if candidate && problem == "inherited_late_loss" {
								text = "One two"
							}
							method, state, task, used = "pdf_text", "failed_ocr", "failed", false
						}
						if candidate && page == selected {
							text = "One two"
							if problem == "unexpected_failure" {
								state = "failed_ocr"
							}
						}
						p := map[string]any{"method": method, "source_url": source, "source_sha256": digest, "page_number": page, "ocr_attempted": true, "ocr_used": used, "extraction_status": state, "tasks": map[string]any{"ocr": task}, "quality": map[string]any{"status": "accepted"}}
						if candidate && problem == "inherited_partial" && page == failed {
							p["quality"] = map[string]any{"status": "needs_review", "reasons": []string{"partial_review"}}
						}
						if problem == "solid_panel" && page == 1 {
							text = "EFTA00001234"
							if candidate {
								p["ocr_trigger_reasons"] = "too_short,panel_footer:0:672:512:800"
							}
						}
						if problem == "hybrid" && page == 2 {
							text = "IMG_01.CR2 IMG_02.JPG IMG_03.CR2 IMG_04.psd"
							if !candidate {
								if !strings.Contains(string(payload), "provenance.extraction_warning") {
									t.Error("missing baseline warnings")
								}
								text = "<table>" + strings.Repeat("<td>![image](image_1.png)</td>", 4) + "<td>" + text + "</td></table>" + embeddedRows + text
								if strings.Contains(string(payload), corpusUnits) {
									p["extraction_warning"] = "ocr_selected_low_quality;ocr_numeric_table_hybrid"
								}
							}
						}
						if problem == "two_bad_pages" && candidate {
							text = "![image](image_1.png)"
						}
						hits = append(hits, map[string]any{"_id": fmt.Sprint(page), "_source": map[string]any{"text": text, "provenance": p}})
					}
					json.NewEncoder(w).Encode(map[string]any{"responses": []any{map[string]any{"status": 200, "hits": map[string]any{"hits": hits}}}})
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			var issues []literalIssue
			tableURL := srv.URL
			if problem == "expired_review" {
				t.Setenv("GREPSTEIN_REVIEW_TABLE", "journal")
				tableURL += "/tables/pdf_table"
			}
			q, err := scanRecord(t.Context(), srv.Client(), tableURL, record, profile, correctedUnits, nil, false, corpusUnits, &issues)
			if problem == "expired_review" {
				if !qualificationUnauthorized(err) || loads != 1 {
					t.Fatalf("continued past expired journal access: %d artifact reads, %v", loads, err)
				}
				return
			}
			if problem == "rejected" || problem == "moving_rejection" || problem == "rejected_complete" || problem == "inherited_rejected" {
				doc := reviewSource{URL: source, Version: digest + ":123", Mime: "application/pdf"}
				doc.Metadata.First, doc.Metadata.Last, doc.Metadata.Total = 26, 27, 48
				for _, readOnly := range []bool{true, false} {
					var view reviewComparison
					binding, text, e := inspectTranscript(t.Context(), srv.Client(), srv.URL, record.ID, correctedUnits, doc, 27, reviewEvent{}, &view, transcriptInspection{readOnly: readOnly})
					if binding != nil || text != "" || len(view.InheritedFailures) > 0 {
						t.Fatalf("issued binding for rejected sibling %+v", view)
					}
					if !readOnly || problem == "moving_rejection" {
						if e == nil || view.Repair != nil || readOnly && !strings.Contains(e.Error(), "refresh changed") {
							t.Fatalf("unsafe preview or edit %+v %v", view, e)
						}
					} else if e != nil || view.Repair == nil || view.Repair.Binding != nil || !view.Repair.RejectedRefresh ||
						view.Repair.Generation != "3" || view.Repair.Text != "One two" || view.Primary != "One two three four" || view.Secondary != "One two three four" ||
						(len(view.Repair.FailedPages) == 0) != (problem == "rejected_complete") {
						t.Fatalf("missing read-only comparison %+v %v", view, e)
					}
				}
				if problem == "rejected_complete" || problem == "inherited_rejected" {
					if err != nil || q.Complete || len(issues) == 0 || issues[0].Reason != "refresh_failed" {
						t.Fatalf("missing refresh failure %+v %v", issues, err)
					}
					return
				}
			}
			if problem == "moving_rejection" {
				if err == nil || !strings.Contains(err.Error(), "refresh changed") {
					t.Fatalf("accepted changed refresh %v", err)
				}
				return
			}
			if problem == "two_bad_pages" {
				var pages []int
				for _, i := range issues {
					if i.Reason == "invalid_literal_evidence" {
						pages = append(pages, i.Page)
					}
				}
				if err != nil || fmt.Sprint(pages) != "[26 27]" || q.Complete {
					t.Fatalf("missed a sibling %+v %v", issues, err)
				}
				return
			}
			if problem == "rejected" {
				if err != nil || q.Complete || len(issues) != 3 || issues[0].Reason != "refresh_failed" || issues[0].Accepted != 9 || issues[1].Page != 26 || issues[2].Page != 27 {
					t.Fatalf("lost diagnostics: %+v %v", issues, err)
				}
				if _, err := inspectRecord(t.Context(), srv.Client(), srv.URL, record, profile, correctedUnits, nil, true, corpusUnits); err == nil || !strings.Contains(err.Error(), "OcrEvidenceRegression") {
					t.Fatalf("accepted rejected attempt: %v", err)
				}
				doc := reviewSource{URL: source, Version: digest + ":123", Mime: "application/pdf"}
				doc.Metadata.First, doc.Metadata.Last, doc.Metadata.Total = 26, 27, 48
				var view reviewComparison
				binding, _, err := inspectTranscript(t.Context(), srv.Client(), srv.URL, record.ID, correctedUnits, doc, 26, reviewEvent{}, &view, transcriptInspection{readOnly: true})
				if err != nil || binding == nil || view.Repair == nil {
					t.Fatalf("failed predecessor unavailable for correction: %+v %v", view, err)
				}
				return
			}
			if inherited {
				if problem == "inherited_changed" {
					var available []literalIssue
					_, scanErr := scanRecord(t.Context(), srv.Client(), srv.URL, record, profile, correctedUnits, nil, true, corpusUnits, &available)
					if scanErr != nil || len(available) == 0 {
						t.Fatalf("missing available queue: %v", scanErr)
					}
					for _, issue := range available {
						if issue.VerificationOnly {
							t.Fatal("offered sibling verification across changed evidence")
						}
					}
				}
				if err != nil || q.Complete || q.OCRFailed != 1 {
					t.Fatalf("unexpected queue %+v %v", q, err)
				}
				var counts reviewQueueCounts
				counts.addWindow(issues)
				wantBlocked := 1
				if problem == "inherited" {
					wantBlocked = 0
				}
				if counts.Blocked != wantBlocked || counts.Failed != 1 || counts.Pages != 2 || counts.NewFailures != 0 {
					t.Fatalf("wrong availability counts %+v for %+v", counts, issues)
				}
				for _, issue := range issues {
					if issue.VerificationOnly != (problem == "inherited" && issue.Page == 27) {
						t.Fatalf("wrong action for %+v", issue)
					}
				}
				doc := reviewSource{URL: source, Version: digest + ":123", Mime: "application/pdf"}
				doc.Metadata.First, doc.Metadata.Last, doc.Metadata.Total = 26, 27, 48
				for _, readOnly := range []bool{true, false} {
					var view reviewComparison
					binding, literal, err := inspectTranscript(t.Context(), srv.Client(), srv.URL, record.ID, correctedUnits, doc, 25+selected, reviewEvent{}, &view, transcriptInspection{readOnly: readOnly})
					if problem == "inherited" {
						if err != nil || binding == nil || binding.Change != "both_literal_regression" || literal != "One two" || view.Repair != nil || len(view.InheritedFailures) != 1 || view.InheritedFailures[0] != 26 {
							t.Fatalf("unavailable verification %+v %+v %v", binding, view, err)
						}
					} else if binding != nil || len(view.InheritedFailures) != 0 || (err == nil) != readOnly || readOnly && view.Repair == nil {
						t.Fatalf("unsafe sibling %+v %+v %v", binding, view, err)
					}
				}
				return
			}
			if problem == "" {
				doc := reviewSource{URL: source, Version: digest + ":123", Mime: "application/pdf"}
				doc.Metadata.First, doc.Metadata.Last, doc.Metadata.Total = 26, 27, 48
				var view reviewComparison
				binding, _, err := inspectTranscript(t.Context(), srv.Client(), srv.URL, record.ID, correctedUnits, doc, 27, reviewEvent{}, &view, transcriptInspection{readOnly: true})
				if err != nil || binding != nil || view.Repair == nil || view.Repair.Text != "One two" ||
					len(view.Repair.FailedPages) != 1 || view.Repair.FailedPages[0] != 26 ||
					view.Primary != "One two three four" || view.Secondary != view.Primary {
					t.Fatalf("sibling repair preview: %+v %+v %v", view, view.Repair, err)
				}
			}
			if problem == "solid_panel" {
				if err != nil || q.Complete || q.SolidPanelFailures != 1 || q.PendingVerification != 1 || q.OCRFailed != 1 || len(issues) != 2 || issues[0].Reason != "failed_ocr" || !issues[0].SolidPanel || issues[1].SolidPanel {
					t.Fatalf("queue=%+v counts=%+v error=%v", issues, q, err)
				}
				return
			}
			if problem == "hybrid" {
				if err != nil || q.Complete || len(issues) != 2 || issues[1].V1Labels != "repeated_layer_labels" ||
					issues[1].V2Labels != "" || issues[1].Reason != "literal_comparison_unsupported" {
					t.Fatalf("unbound label hint or lost gate: %+v, %v", issues, err)
				}
				return
			}
			if problem != "" {
				if err == nil {
					t.Fatalf("invalid window passed %+v", issues)
				}
				return
			}
			if err != nil || q.Compared != 2 || q.SecondaryCompared != 2 || q.Complete || q.IncompleteUnits != 1 || len(issues) != 2 || issues[0] != (literalIssue{ID: "pdf", Page: 26, Generation: 3, Reason: "failed_ocr", V1Text: "unchanged", V1Issue: "new_ocr_failure"}) || issues[1] != (literalIssue{ID: "pdf", Page: 27, Generation: 3, Reason: "both_literal_regression", V1Issue: "literal_regression"}) {
				t.Fatalf("queue=%+v counts=%+v error=%v", issues, q, err)
			}
			for _, available := range []bool{false, true} {
				if _, err := inspectRecord(t.Context(), srv.Client(), srv.URL, record, profile, correctedUnits, nil, available, corpusUnits); err == nil {
					t.Fatalf("new failure eligible for publication, available=%t", available)
				}
			}
		})
	}
}

func TestReviewPreviewOnlyLoadsRelevantGrounding(t *testing.T) {
	for _, tc := range []string{"footer_only", "redaction_marker", "sibling", "publication"} {
		t.Run(tc, func(t *testing.T) {
			const pin = "org/detector@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			const frame = `{"version":1,"width":800,"height":1000,"detector":"` + pin + `","detections":[{"text":"","confidence":0.7,"coordinate_space":"image_pixels_top_left","bbox":[1,2,30,40]}]}`
			const text = "EFTA00000001"
			var source string
			hits := make([]any, 0, 2)
			for j := 1; j <= 2; j++ {
				p := scanPageForTest()["provenance"].(map[string]any)
				source = p["source_url"].(string)
				p["page_number"] = j
				p["ocr_trigger_reasons"] = "too_short"
				delete(p, "ocr_output_quality")
				reason := "footer_only"
				if tc == "redaction_marker" && j == 1 || tc == "sibling" && j == 2 {
					reason = "redaction_marker"
				}
				p["quality"] = map[string]any{"status": "needs_review", "reasons": []string{reason}}
				p["grounded_page_json"] = frame
				hits = append(hits, map[string]any{"_id": fmt.Sprint(j), "_source": map[string]any{"text": text, "provenance": p}})
			}
			want := tc == "footer_only"
			calls := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				body, _ := io.ReadAll(r.Body)
				if (want && calls == 2) != strings.Contains(string(body), "provenance.grounded_page_json") {
					t.Error("unexpected evidence request")
				}
				if calls > 1 && !strings.Contains(string(body), `"remote_snapshot":"held"`) {
					t.Error("lost retained snapshot")
				}
				json.NewEncoder(w).Encode(map[string]any{"responses": []any{map[string]any{"status": 200, "remote_snapshot": "held", "hits": map[string]any{"hits": hits}}}})
			}))
			defer srv.Close()
			ref := &literalBaseline{pages: []string{text, text}}
			refs := comparisonSet{primary: ref, secondary: ref, previewPage: 1}
			if tc == "sibling" {
				refs.previewPage = 2
			}
			if tc == "publication" {
				refs.previewPage = 0
			}
			seen := 0
			visit := func(n int, value, reason string, proof reviewProof) error {
				seen++
				if (proof.Detection != nil) != (want && n == 1) || proof.Detection != nil && proof.Detection.Above != 1 {
					t.Error("wrong hint scope")
				}
				return nil
			}
			_, err := walkLiteralPages(t.Context(), srv.Client(), srv.URL, "doc", source, 2, corpusProfile{Evidence: pdfPageEvidence}, correctedUnits, nil, 2, true, nil, nil, visit, nil, refs)
			if err != nil || seen != 2 || calls != 1 && !want || calls != 2 && want {
				t.Fatalf("calls=%d seen=%d err=%v", calls, seen, err)
			}
		})
	}
}

func TestNativeLayerPreservationKeepsStrictReview(t *testing.T) {
	const literal = "charge <estimate\nCASE00000011"
	for _, tc := range []struct {
		left, right          string
		oldNative, newNative bool
		issue                string
	}{
		{"<No. 14A> A B", "<No. 14A> A\nB", false, false, ""},
		{"<No. 14A> A B", "<No. 14B> A B", false, false, "literal_comparison_unsupported"},
		{"<No. 1> +12", "<No. 1> -12", false, false, "literal_comparison_unsupported"},
		{"<No. 1> A A", "<No. 1> A", false, false, "literal_comparison_unsupported"},
		{"<No. 1> <table>", "<No. 1> <table>", false, false, "literal_comparison_unsupported"},
		{"<No. 1> | A", "<No. 1> | A", false, false, "literal_comparison_unsupported"},
		{"<No. 1> <input>", "<No. 1> <input>", false, false, "literal_comparison_unsupported"},
		{"<No. 1> <invoice", "<No. 1> <invoice", false, false, "literal_comparison_unsupported"},
		{literal, literal, true, true, ""},
		{literal, literal, false, true, "literal_comparison_unsupported"},
		{literal, literal, true, false, "literal_comparison_unsupported"},
		{literal, "charge CASE00000011", true, true, "literal_comparison_unsupported"},
		{"<table><td>42", "<table><td>42", true, true, "literal_comparison_unsupported"},
		{"<STYLE>x", "<STYLE>x", true, true, "literal_comparison_unsupported"},
		{"<input checked>", "<input checked>", true, true, "literal_comparison_unsupported"},
		{"<table>", "<table>", false, false, "literal_comparison_unsupported"},
	} {
		ref := &literalBaseline{native: []bool{tc.oldNative}, pages: []string{tc.left}}
		refs := comparisonSet{primary: ref, secondary: ref, availableV1: true}
		reason, proof, issue, err := refs.assess(1, tc.right, tc.newNative)
		if err != nil || reason != "literal_comparison_unsupported" || issue != tc.issue || !reviewDigest.MatchString(proof) {
			t.Fatalf("wrong comparison for %+v: %s %s %v", tc, reason, issue, err)
		}
		refs.availableV1 = false
		strict, binding, _, err := refs.assess(1, tc.right, false)
		if err != nil || strict != reason || binding != proof {
			t.Fatal("review binding changed")
		}
	}
	for _, invalid := range []string{"", string([]byte{255}), strings.Repeat("X", 2<<20+1)} {
		ref := literalBaseline{native: []bool{true}, pages: []string{invalid}}
		if ref.plainPreserved(1, invalid, true) {
			t.Fatal("invalid page was comparable")
		}
	}
}

func TestReviewCountsIndependentlyTrackV1Evidence(t *testing.T) {
	var c reviewQueueCounts
	c.addWindow([]literalIssue{
		{Page: 1, Reason: "failed_ocr", V1Issue: "new_ocr_failure"},
		{Page: 1, Reason: "both_literal_regression", V1Issue: "literal_regression"},
		{Page: 2, Reason: "literal_comparison_unsupported", V1Issue: "literal_comparison_unsupported"},
		{Page: 3, Reason: "failed_ocr"},
		{Page: 4, Reason: "secondary_literal_regression"},
		{Page: 4, Reason: "unverified_text_layer"},
	})
	if c.Pages != 4 || c.Failed != 2 || c.NewFailures != 1 || c.Evidence != 2 || c.Affected != 2 || c.Blocked != 2 {
		t.Fatalf("unexpected counts %+v", c)
	}
}

func TestReviewQueueRequiresIntactWindow(t *testing.T) {
	siblings := []literalIssue{{Reason: "refresh_failed"}, {Page: 1, Reason: "failed_ocr"}, {Page: 2, Reason: "literal_regression"}}
	if needsRegeneration(siblings) {
		t.Fatal("ordinary failed page must remain repairable")
	}
	for _, reason := range []string{"invalid_literal_evidence", "invalid_photo_stamp", "invalid_literal_quality"} {
		if !needsRegeneration(append(siblings, literalIssue{Page: 3, Reason: reason})) {
			t.Fatalf("linked an invalid window with %s", reason)
		}
	}
}

func TestReviewQueueLinkRequiresBoundPage(t *testing.T) {
	version := strings.Repeat("f", 64) + ":1"
	r := corpusRecord{ID: "sample:A & B.pdf", Document: map[string]any{"version": version, "url": "private"}}
	issue := literalIssue{ID: r.ID, Page: 27, Generation: 1<<63 + 1}
	want := "/#review?generation=9223372036854775809&id=sample%3AA+%26+B.pdf&page=27&pipeline=v3_preserved&version=" + strings.Repeat("f", 64) + "%3A1"
	if got := issue.reviewPath(correctedUnits, r); got != want {
		t.Fatalf("got %q", got)
	}
	if issue.reviewPath(corpusUnits, r) != "" || issue.reviewPath("v3_preserved", r) != "" {
		t.Fatal("linked unsupported pipeline")
	}
	for _, bad := range []literalIssue{{ID: r.ID, Page: 1}, {ID: r.ID, Generation: 1}, {ID: "other", Page: 1, Generation: 1}} {
		if bad.reviewPath(correctedUnits, r) != "" {
			t.Fatal("linked unbound issue")
		}
	}
	r.ID, issue.ID = "bad\nid", "bad\nid"
	if issue.reviewPath(correctedUnits, r) != "" {
		t.Fatal("linked invalid document ID")
	}
	r.ID, issue.ID = "sample", "sample"
	r.Document["version"] = "stale"
	if issue.reviewPath(correctedUnits, r) != "" {
		t.Fatal("linked invalid version")
	}
}
