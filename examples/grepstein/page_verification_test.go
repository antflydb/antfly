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
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestVerifyPublishedTranscript(t *testing.T) {
	const token = "01234567890123456789012345678901"
	artifact := "document_units_v3"
	const table = "http://db/tables/source"
	route := "/api/reviews?id=pdf&page=3&pipeline=v3"
	const generation = uint64(9007199254740993)
	t.Setenv("GREPSTEIN_REVIEW_TABLE", "decisions")
	t.Setenv("GREPSTEIN_IAP_AUDIENCE", "")
	t.Setenv("GREPSTEIN_REVIEWERS", `{"alice":"`+reviewHash([]byte(token))+`"}`)
	t.Setenv("GREPSTEIN_REVIEW_API_KEY", "writer")
	t.Setenv("GREPSTEIN_OPERATOR_KEY", "operator")
	t.Setenv("ANTFLY_API_KEY", "reader")
	hash := strings.Repeat("a", 64)
	version := hash + ":9"
	source := "gs://originals/objects/sha256/" + hash + ".pdf?generation=9"
	doc := map[string]any{"url": source, "version": version, "mime_type": "application/pdf", "original_url": source, "metadata": map[string]any{"page_start": 3.0, "page_end": 3.0, "original_pages": 4.0}}
	row := corpusRecord{ID: "pdf", Document: doc}
	profile, _ := processingProfile("pdf")
	current := generation
	text, baseline := "A B", "A B"
	task, reason := "partial", "partial_review"
	var hidden, retained, covered, interrupted, allowPreview, staleAlternate, liveAlternate, orphanAlternate bool
	var legacy string
	ledger := map[string]reviewEvent{}
	var headKey, eventKey, changedEvent string
	var commits int
	var pending *transcriptEdit
	secondary := "A B C"
	var conflict, concurrent, wrongArtifact bool
	var failed, staleFailure, invalidSuggestion bool
	var baselineFailed bool
	var journalReads, decisionReads int
	var insertDuringScan bool
	var failedReads int
	var comparisons int
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		path := r.URL.Path
		status := 200
		rowVersion := "42"
		auth := r.Header.Get("Authorization")
		var out any
		switch {
		case path == "/ai/v1/chat/completions":
			if r.URL.Host != "advise.test" || auth != "Bearer compare-only" {
				t.Fatal("wrong advisor destination")
			}
			comparisons++
			out = map[string]any{"choices": []any{map[string]any{"message": map[string]string{"content": "Check the label."}, "finish_reason": "stop"}}}
		case path == "/tables/source/documents/pdf":
			out = doc
		case path == "/tables/decisions/documents":
			journalReads++
			if insertDuringScan && journalReads == 3 {
				prefix := "ocr:" + reviewHash([]byte("source")) + ":head:"
				out = map[string]string{"_id": prefix + hash, "event": hash}
				break
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(""))}, nil
		case strings.HasPrefix(path, "/tables/decisions/documents/"):
			decisionReads++
			key := strings.TrimPrefix(path, "/tables/decisions/documents/")
			event, ok := ledger[key]
			if !ok {
				status = 404
			}
			if (concurrent && key == headKey || key == changedEvent) && r.URL.Query().Has("fields") {
				rowVersion = "43"
			}
			out = event
		case strings.Contains(path, "/artifacts/"):
			if auth != "Bearer operator" && auth != "Bearer reader" {
				t.Fatal("manifest read with journal credential")
			}
			name := strings.Split(path, "/artifacts/")[1]
			m := map[string]any{"source_url": source, "source_fingerprint": "source-revision", "generation": current, "unit_count": 1, "route_type": "pdf", "_parent_doc_key": "pdf", "_artifact_name": name, "pdf_sha256": hash, "ocr_attempted_count": 1, "ocr_failed_count": 0, "incomplete_unit_count": 0, "retryable_incomplete_unit_count": 0}
			if failed && name == correctedUnits || baselineFailed && name == corpusUnits {
				failedReads++
				m["ocr_failed_count"], m["incomplete_unit_count"], m["ocr_failed_page_numbers"] = 1, 1, []int{1}
				if staleFailure && failedReads > 1 {
					m["generation"] = current + 1
				}
			}
			if (hidden || covered) && name == correctedUnits {
				m["ocr_attempted_count"] = 0
			}
			raw, _ := json.Marshal(m)
			m["document_id"], m["artifact_name"], m["manifest_json"], m["merge_status"] = "pdf", name, string(raw), "converged"
			out = m
		case path == "/tables/source/query":
			if auth != "Bearer reader" {
				t.Fatal("transcript must use ordinary read access")
			}
			var q struct {
				Snapshot  string `json:"remote_snapshot"`
				Fields    []string
				Hierarchy struct{ Children struct{ Artifact string } }
			}
			if json.NewDecoder(r.Body).Decode(&q) != nil {
				t.Fatal("invalid traversal")
			}
			literal := text
			if q.Hierarchy.Children.Artifact == "document_units_v1" {
				literal = baseline
			}
			producer := q.Hierarchy.Children.Artifact
			if producer == secondaryUnits {
				literal = secondary
			}
			if wrongArtifact {
				producer = "document_units_v1"
			}
			out = json.RawMessage(fmt.Sprintf(`{"responses":[{"status":200,"hits":{"hits":[{"_id":"one","hierarchy":{"artifact":{"name":%q}},"_source":{"text":%q,"provenance":{"source_url":%q,"source_sha256":%q,"method":"pdf_text","page_number":1,"ocr_attempted":true,"ocr_used":false,"extraction_status":"completed_embedded_preferred","tasks":{"ocr":%q},"quality":{"status":"needs_review","reasons":[%q]}}}}]}}]}`, producer, literal, source, hash, task, reason))
			if failed && producer == correctedUnits && slices.Contains(q.Fields, "provenance.grounded_page_json") {
				const frame = `{"version":1,"width":500,"height":900,"recovery_reader":"alternate","candidates":[{"text":"OPEN","box":[0,0,500,900]}]}`
				evidence := fmt.Sprintf(`"provenance":{"ocr_rendered_width":500,"ocr_rendered_height":900,"grounded_page_json":%q,"ocr_recovery":{"route":"quality_retry","outcome":"review","calls":2,"configured_model_sha256":%q},`, frame, reviewHash([]byte("alternate")))
				out = json.RawMessage(bytes.Replace(out.(json.RawMessage), []byte(`"provenance":{`), []byte(evidence), 1))
			}
			if failed && producer == correctedUnits || baselineFailed && producer == corpusUnits {
				data := bytes.Replace(out.(json.RawMessage), []byte("completed_embedded_preferred"), []byte("failed_ocr"), 1)
				if invalidSuggestion {
					data = bytes.Replace(data, []byte(reviewHash([]byte("alternate"))), []byte(hash), 1)
				}
				out = json.RawMessage(data)
			}
			if producer == correctedUnits && pending != nil && current > generation {
				raw, _ := json.Marshal(map[string]any{"correction": correctionReceipt{pending.Event, generation, pending.Prior}})
				out = json.RawMessage(fmt.Sprintf(`{"responses":[{"status":200,"hits":{"hits":[{"_id":"one","hierarchy":{"artifact":{"name":%q}},"_source":{"text":%q,"provenance":{"source_url":%q,"source_sha256":%q,"method":"reviewed_transcript","page_number":1,"ocr_attempted":true,"ocr_used":false,"extraction_status":"completed","tasks":{"ocr":"partial"},"quality":{"status":"needs_review","reasons":["reviewed_transcript"]},"ocr_output_quality":%q}}}]}}]}`, producer, text, source, hash, string(raw)))
			}
			if legacy != "" && producer == correctedUnits {
				frame, snapshot := "", "pinned"
				if staleAlternate && q.Snapshot != "" {
					snapshot = "changed"
				}
				if slices.Contains(q.Fields, "provenance.grounded_page_json") {
					frame = fmt.Sprintf(`{"version":1,"width":500,"height":900,"recovery_reader":"alternate","candidates":[{"text":%q,"box":[0,0,500,900]}]}`, legacy)
					if q.Snapshot == "" && !allowPreview {
						t.Fatal("missing snapshot on evidence fetch")
					}
				}
				if !slices.Contains(q.Fields, "provenance.ocr_recovery") {
					t.Fatal("missing alternate receipt projection")
				}
				out = json.RawMessage(fmt.Sprintf(`{"responses":[{"status":200,"live_read":%t,"remote_snapshot":%q,"hits":{"hits":[{"_id":"one","hierarchy":{"artifact":{"name":%q}},"_source":{"text":%q,"provenance":{"source_url":%q,"source_sha256":%q,"method":"ocr_retained","page_number":1,"ocr_attempted":true,"ocr_used":true,"extraction_status":"completed","tasks":{"ocr":"completed"},"quality":{"status":"accepted","reasons":[]},"ocr_rendered_width":500,"ocr_rendered_height":900,"grounded_page_json":%q,"ocr_recovery":{"route":"quality_retry","outcome":"review","calls":2,"configured_model_sha256":%q}}}}]}}]}`, liveAlternate && q.Snapshot != "", snapshot, producer, literal, source, hash, frame, reviewHash([]byte("alternate"))))
				if slices.Contains(q.Fields, "provenance.reader_model") && slices.Contains(q.Fields, "provenance.reader_revision") {
					const reader = `"provenance":{"reader_model":"reader","reader_revision":"revision",`
					out = json.RawMessage(bytes.Replace(out.(json.RawMessage), []byte(`"provenance":{`), []byte(reader), 1))
				}
				if orphanAlternate {
					out = json.RawMessage(bytes.Replace(out.(json.RawMessage), []byte(`"ocr_recovery":`), []byte(`"unused":`), 1))
				}
			}
			if interrupted && producer == artifact {
				const warning = `"provenance":{"extraction_warning":"private; region_recovery=InferenceCapacityUnavailable; region_calls=0",`
				out = json.RawMessage(bytes.Replace(out.(json.RawMessage), []byte(`"provenance":{`), []byte(warning), 1))
			}
			if retained && producer == correctedUnits && pending == nil {
				const diag = `"native_text_diagnostics":{"policy":"page","semantic_coverage":"partial","has_nontext_visual":true,"invisible_runs":1,"source_run_count":2,"glyph_mappings":{"fallback":23}},"ocr_attempted":true`
				data := bytes.Replace(out.(json.RawMessage), []byte(`"ocr_attempted":true`), []byte(diag), 1)
				data = bytes.Replace(data, []byte(`"tasks":{"ocr":"partial"}`), []byte(`"tasks":{"native_text":"completed","ocr":"completed"}`), 1)
				out = json.RawMessage(bytes.Replace(data, []byte(`"status":"needs_review","reasons":["partial_review"]`), []byte(`"status":"accepted","reasons":[]`), 1))
			}
			if (hidden || covered) && producer == correctedUnits {
				const native = `"ocr_attempted":false,"native_text_diagnostics":{"policy":"page","semantic_coverage":"partial","has_nontext_visual":true,"invisible_runs":105,"source_run_count":106,"glyph_mappings":{"fallback":655,"direct":4}}`
				data := bytes.Replace(out.(json.RawMessage), []byte(`"ocr_attempted":true`), []byte(native), 1)
				data = bytes.Replace(data, []byte(`"tasks":{"ocr":"partial"}`), []byte(`"tasks":{"native_text":"completed","ocr":"not_applicable"}`), 1)
				status, quality := `"extraction_status":null`, `"status":"accepted","reasons":[]`
				if covered {
					status, quality = `"extraction_status":"skipped_covered"`, `"status":"needs_review","reasons":["literal_disagreement"]`
					data = bytes.Replace(data, []byte(native), []byte(`"ocr_attempted":false,"native_text_diagnostics":{"policy":"page","semantic_coverage":"text_only"}`), 1)
				}
				data = bytes.Replace(data, []byte(`"extraction_status":"completed_embedded_preferred"`), []byte(status), 1)
				out = json.RawMessage(bytes.Replace(data, []byte(`"status":"needs_review","reasons":["partial_review"]`), []byte(quality), 1))
			}
		case path == "/transactions/commit":
			if auth != "Bearer writer" {
				t.Fatal("commit without writer")
			}
			var tx struct {
				Read   []struct{ Table, Key, Version string } `json:"read_set"`
				Tables map[string]struct {
					Inserts    map[string]reviewEvent
					Transforms []struct {
						Key        string
						Operations []struct {
							Op, Path string
							Value    transcriptSeed
						}
					}
				}
			}
			if json.NewDecoder(r.Body).Decode(&tx) != nil || len(tx.Tables) != 1 && len(tx.Tables) != 2 || len(tx.Tables["decisions"].Inserts) != 2 || len(tx.Read) < 4 || tx.Read[0].Version != "42" || tx.Read[2].Version != "0" || tx.Read[3].Version != "0" || !strings.Contains(tx.Read[3].Key, ":head:") {
				t.Fatal("missing CAS guards or rewrote the document")
			}
			if head, ok := ledger[headKey]; ok {
				// Evidence guards come from a map. A side-journal decision
				// can add more guards in either order.
				found := false
				for _, guard := range tx.Read[4:] {
					if guard.Table == "decisions" && guard.Version == "42" && strings.HasSuffix(guard.Key, ":event:"+head.Event) {
						found = true
						break
					}
				}
				if !found {
					t.Fatal("missing private decision read guard")
				}
			}
			if len(tx.Tables) == 2 {
				transforms := tx.Tables["source"].Transforms
				if artifact != correctedUnits || len(transforms) != 1 || transforms[0].Key != "pdf" || len(transforms[0].Operations) != 1 {
					t.Fatal("unexpected source writes")
				}
				op := transforms[0].Operations[0]
				if op.Op != "$set" || op.Path != "_artifacts."+correctedUnits || op.Value.Value.Repair.Generation != generation || op.Value.Value.Repair.Fingerprint != "source-revision" || len(op.Value.Value.Units) != 1 || op.Value.Value.Units[0].Page != 1 {
					t.Fatal("wrong correction target")
				}
				if !conflict {
					pending = &op.Value.Value.Units[0].Transcript
				}
			}
			if conflict {
				out = map[string]string{"status": "aborted"}
				break
			}
			for k, e := range tx.Tables["decisions"].Inserts {
				if strings.Contains(k, ":ai:") {
					if len(tx.Tables) != 1 || len(tx.Read) < 5 || tx.Read[1].Key != k {
						t.Fatal("AI write outside guarded side journal")
					}
				} else if strings.Contains(k, ":verified:") {
					headKey = k
				} else {
					eventKey = k
				}
				ledger[k] = e
			}
			commits++
			out = map[string]string{"status": "committed"}
		default:
			t.Fatalf("unexpected %s", path)
		}
		raw, err := json.Marshal(out)
		if err != nil {
			t.Fatal(err)
		}
		return &http.Response{StatusCode: status, Header: http.Header{"X-Antfly-Version": {rowVersion}}, Body: io.NopCloser(bytes.NewReader(raw))}, nil
	})}
	h := reviewHandler(table, client)
	type preview struct {
		AIMatched  bool        `json:"ai_verified"`
		AI         reviewEvent `json:"ai_decision"`
		Advice     string
		Advisor    string         `json:"advisor_model"`
		Repair     *repairPreview `json:"repair_required"`
		Row        string         `json:"row_version"`
		Comparison reviewComparison

		Differences map[string]struct {
			Changes []struct{ Before, After *string }
		}
		Pending   bool              `json:"publication_pending"`
		Displaced bool              `json:"correction_displaced"`
		Binding   *pageVerification `json:"verification"`
		Verified  bool
		Text      string
		Decision  reviewEvent
	}
	activeCredential := token
	request := func(path string, cmd *reviewCommand, code int) preview {
		method := "GET"
		if cmd != nil {
			method = "POST"
		}
		raw, _ := json.Marshal(cmd)
		req := httptest.NewRequest(method, path, bytes.NewReader(raw))
		req.Header.Set("X-Grepstein-Reviewer", activeCredential)
		w := httptest.NewRecorder()
		h(w, req)
		if w.Code != code {
			t.Fatalf("%s expected %d got %d %s", method, code, w.Code, w.Body)
		}
		var p preview
		if code == 200 && (cmd == nil || cmd.Action == "advise") && json.Unmarshal(w.Body.Bytes(), &p) != nil {
			t.Fatal("bad preview")
		}
		return p
	}
	check := func(want string) {
		t.Helper()
		q, err := inspectRecord(context.Background(), client, table, row, profile, artifact, nil, false, corpusUnits)
		if want == "" {
			if err != nil || q.VerifiedPages != 1 || q.Compared != 1 {
				t.Fatalf("qualification %v %+v", err, q)
			}
		} else if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("wanted %s got %v", want, err)
		}
	}
	t.Run("available keeps machine warnings separate from verified decisions", func(t *testing.T) {
		artifact, route = correctedUnits, route+"_preserved"
		defer func() {
			failed, hidden, covered, concurrent, baselineFailed = false, false, false, false, false
			task, reason = "partial", "partial_review"
			text, baseline, secondary = "A B", "A B", "A B C"
			artifact, route = "document_units_v3", strings.TrimSuffix(route, "_preserved")
			current, commits = generation, 0
			ledger = map[string]reviewEvent{}
		}()
		available := func(want string, warnings, verified int) {
			t.Helper()
			q, err := inspectRecord(t.Context(), client, table, row, profile, artifact, nil, true, corpusUnits)
			if want != "" {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("wanted %q, got %v", want, err)
				}
				return
			}
			if err != nil || q.AdvisoryPages != warnings || q.VerifiedPages != verified || q.Compared != 1 || q.SecondaryCompared != 1 {
				t.Fatalf("wrong result %+v, %v", q, err)
			}
		}
		t.Run("sealed publication uses sparse head scans", func(t *testing.T) {
			state := t.TempDir()
			writeAppendState(t, state, []corpusRecord{row}, corpusConfig{Profile: "pdf"})
			candidate, _ := selectPipeline("v3_preserved")
			inspect := func(baseline string) (extractionQualification, error) {
				return inspectPublication(t.Context(), client, table, state, 2, candidate, false, false, true, baseline)
			}
			reason = "footer_only"
			journalReads, decisionReads = 0, 0
			q, err := inspect(corpusUnits)
			if err != nil || q.AdvisoryPages != 1 || q.VerifiedPages != 0 || q.Records != 1 || q.Compared != 1 || q.SecondaryCompared != 1 || journalReads != 4 || decisionReads != 0 {
				t.Fatalf("unexpected available result %+v reads %d/%d err %v", q, journalReads, decisionReads, err)
			}
			var queue bytes.Buffer
			result, err := scanPublication(t.Context(), client, table, state, 2, candidate, false, false, true, corpusUnits, json.NewEncoder(&queue))
			if err != nil || result.Complete || result.AdvisoryPages != 1 || result.ReviewIssues != 0 || queue.Len() != 0 {
				t.Fatalf("available diagnostics changed policy: %+v %s %v", result, queue.String(), err)
			}
			// The availability gate cannot return after the first bad record.
			// A diagnostic scan and the actual promotion gate must agree.
			blocked := t.TempDir()
			writeAppendState(t, blocked, []corpusRecord{
				{ID: "left", Document: map[string]any{"url": "private"}},
				{ID: "right", Document: map[string]any{"url": "private"}},
			}, corpusConfig{Profile: "pdf"})
			all, err := inspectPublication(t.Context(), client, table, blocked, 2, candidate, false, false, true, corpusUnits)
			if err == nil || all.Complete || all.ReviewIssues != 2 || all.Unverified != 2 || !strings.Contains(err.Error(), "2 unresolved issues") {
				t.Fatalf("stopped before the last record %+v %v", all, err)
			}
			metadata := doc["metadata"].(map[string]any)
			metadata["original_pages"] = 2.0
			_, sourceErr := inspect(corpusUnits)
			metadata["original_pages"] = 4.0
			if sourceErr == nil || !strings.Contains(sourceErr.Error(), "source differs") {
				t.Fatalf("unbound source passed through sparse scan %v", sourceErr)
			}
			if _, err = inspect(secondaryUnits); err == nil {
				t.Fatal("silently ignored serving v2")
			}
			journalReads, insertDuringScan = 0, true
			defer func() { insertDuringScan = false }()
			if _, err = inspect(corpusUnits); err == nil || !strings.Contains(err.Error(), "changed during qualification") {
				t.Fatalf("concurrent decision missed %v", err)
			}
		})
		reason = "footer_only"
		check("incomplete literal")
		available("", 1, 0)
		sourceKey, _ := json.Marshal([]any{"source", "pdf", version, 3})
		fragmentKey := "ocr:" + reviewHash([]byte("source")) + ":head:" + reviewHash(sourceKey)
		fragment := reviewEvent{ID: "pdf", Page: 3, Reviewer: "alice", At: "now", reviewCommand: reviewCommand{Version: version, Row: "42", Action: "publish", Fragments: []reviewFragment{{Text: "A B", Box: []float64{0, 0, 1, 1}}}}}
		fragment.Event = fragment.identity("source")
		ledger[fragmentKey] = fragment
		available("missing or stale published review", 0, 0)
		projection, _ := fragment.projection(3)
		doc["ocr_reviews"] = map[string]any{"v" + reviewHash([]byte(version)): map[string]any{"p3": projection}}
		defer delete(doc, "ocr_reviews")
		available("", 1, 0)
		text = "A new B"
		available("published correction missing", 0, 0)
		text = baseline
		delete(ledger, fragmentKey)
		available("unbound published review", 0, 0)
		delete(doc, "ocr_reviews")
		secondary = baseline
		available("", 1, 0)
		text += " extra"
		available("", 1, 0)
		text = "A"
		available("literal_regression", 0, 0)
		text, baseline, secondary = "A", "<invoice", "A B"
		available("literal_comparison_unsupported", 0, 0)
		text, baseline, secondary = "A B", "A B", "A B"
		reason = "unverified_text_layer"
		available("", 1, 0)
		reason = "partial_review"
		available("missing", 0, 0)
		hidden = true
		available("", 1, 0)
		hidden = false
		reason = "unknown_flag"
		available("unsupported literal review", 0, 0)
		task, reason = "", "footer_only"
		available("missing or incomplete", 0, 0)
		task, failed = "partial", true
		available("new OCR failure", 0, 0)
		baselineFailed = true
		available("", 0, 0)
		failed, baselineFailed = false, false
		p := request(route, nil, 200)
		if p.Binding == nil || p.Verified || p.Binding.Reason != reason {
			t.Fatal("advisory missing from review")
		}
		t.Run("AI decisions require separate credentials and explicit trust", func(t *testing.T) {
			defer func() {
				activeCredential = token
				ledger = map[string]reviewEvent{}
				commits = 0
				headKey = ""
				eventKey = ""
			}()
			const machine = "independent-identity-0123456789012345"
			t.Setenv("GREPSTEIN_AI_REVIEWERS", `{"agent":"`+reviewHash([]byte(machine))+`"}`)
			reason = "partial_review"
			defer func() { reason = "footer_only" }()
			page := request(route, nil, 200)
			cmd := reviewCommand{Action: "verify_ai", Version: version, Row: "42", Verification: page.Binding}
			request(route, &cmd, 403)
			activeCredential = machine
			for _, action := range []string{"verify", "revoke", "publish", "correct", "withdraw", "advise", "queue"} {
				bad := cmd
				bad.Action = action
				request(route, &bad, 403)
			}
			request(route, &cmd, 200)
			request(route, &cmd, 200)
			result := request(route, nil, 200)
			if commits != 1 || result.Verified || !result.AIMatched || result.Decision.Event != "" || result.AI.Reviewer != "agent" || result.AI.Action != "verify_ai" {
				t.Fatal("AI and human decisions conflated")
			}
			historical := request(route+"&event="+result.AI.Event, nil, 200)
			if historical.Decision.Event != result.AI.Event {
				t.Fatal("missing AI history")
			}
			t.Setenv("GREPSTEIN_TRUSTED_AI_REVIEWERS", "")
			available("missing", 0, 0)
			t.Setenv("GREPSTEIN_TRUSTED_AI_REVIEWERS", `["another"]`)
			available("missing", 0, 0)
			t.Setenv("GREPSTEIN_TRUSTED_AI_REVIEWERS", `["agent"]`)
			q, err := inspectRecord(t.Context(), client, table, row, profile, artifact, nil, true, corpusUnits)
			if err != nil || q.AIVerifiedPages != 1 || q.VerifiedPages != 0 || q.AdvisoryPages != 0 {
				t.Fatalf("wrong AI qualification %+v: %v", q, err)
			}
			saved := ledger[eventKey]
			delete(ledger, eventKey)
			available("unverified journal event", 0, 0)
			ledger[eventKey] = saved
			current++
			available("stale", 0, 0)
			current--
			activeCredential = token
			cmd.Action = "revoke_ai"
			request(route, &cmd, 409)
			cmd.PreviousAI = result.AI.Event
			request(route, &cmd, 200)
			available("revoked", 0, 0)
			activeCredential = machine
			cmd.Action = "verify_ai"
			cmd.PreviousAI = request(route, nil, 200).AI.Event
			request(route, &cmd, 409)
			activeCredential = token
			cmd.Action, cmd.PreviousAI = "verify", ""
			request(route, &cmd, 200)
			available("", 0, 1)
			cmd.Action, cmd.Previous = "revoke", ledger[headKey].Event
			request(route, &cmd, 200)
			activeCredential = machine
			cmd.Action, cmd.Previous = "verify_ai", ledger[headKey].Event
			request(route, &cmd, 409)
			available("revoked", 0, 0)
		})
		cmd := reviewCommand{Action: "verify", Version: version, Row: "42", Verification: p.Binding}
		request(route, &cmd, 200)
		available("", 0, 1)
		concurrent = true
		available("changed during qualification", 0, 0)
		concurrent = false
		current++
		available("stale", 0, 0)
		current--
		cmd.Action, cmd.Previous = "revoke", ledger[headKey].Event
		request(route, &cmd, 200)
		available("revoked", 0, 0)

		// The next generation is identical and has no machine warning.
		// Require a fresh binding without making unrelated clean pages editable.
		current++
		legacy, allowPreview = text, true
		defer func() { legacy, allowPreview = "", false }()
		available("stale", 0, 0)
		check("stale")
		revoked := ledger[headKey]
		delete(ledger, headKey)
		request(route, nil, 409)
		exportPath := filepath.Join(t.TempDir(), "clean")
		checkExport := func(verified bool) {
			t.Helper()
			candidate, _ := selectPipeline("v3_preserved")
			if err := exportRecord(t.Context(), client, table, profile, candidate, row, exportPath, nil); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(exportPath + ".jsonl")
			var unit datasetUnit
			if err != nil || json.Unmarshal(raw, &unit) != nil || unit.Verified != verified ||
				unit.Quality != "accepted" || unit.Text != text || unit.Model != "reader" || unit.Revision != "revision" || bytes.Contains(raw, []byte("alice")) {
				t.Fatalf("wrong verification on a clean page %s %v", raw, err)
			}
		}
		checkExport(false)
		t.Run("strict checks clean pages without per-page journal reads", func(t *testing.T) {
			state := t.TempDir()
			writeAppendState(t, state, []corpusRecord{row}, corpusConfig{Profile: "pdf"})
			candidate, _ := selectPipeline("v3_preserved")
			journalReads, decisionReads = 0, 0
			q, err := inspectPublication(t.Context(), client, table, state, 1, candidate, false, false, false, corpusUnits)
			if err != nil || !q.Complete || q.VerifiedPages != 0 || journalReads != 4 || decisionReads != 0 {
				t.Fatalf("unexpected strict result %+v reads %d/%d err %v", q, journalReads, decisionReads, err)
			}
			journalReads, insertDuringScan = 0, true
			defer func() { insertDuringScan = false }()
			if _, err := inspectPublication(t.Context(), client, table, state, 1, candidate, false, false, false, corpusUnits); err == nil || !strings.Contains(err.Error(), "changed during qualification") {
				t.Fatalf("strict scan missed concurrent review %v", err)
			}
		})
		ledger[headKey] = revoked
		p = request(route, nil, 200)
		if p.Binding == nil || p.Verified || p.Binding.Reason != "review_state" {
			t.Fatal("missing generation-bound review of an earlier decision")
		}
		cmd = reviewCommand{Action: "verify", Version: version, Row: "42", Previous: revoked.Event, Verification: p.Binding}
		request(route, &cmd, 200)
		available("", 0, 1)
		check("")
		checkExport(true)
	})
	t.Run("inspect a failed window without issuing a verification receipt", func(t *testing.T) {
		failed = true
		defer func() { failed, staleFailure, invalidSuggestion = false, false, false }()
		path := route + "_preserved"
		p := request(path, nil, 200)
		if p.Repair == nil || !slices.Equal(p.Repair.FailedPages, []int{3}) || p.Repair.Generation != "9007199254740993" ||
			p.Repair.Text != text || p.Repair.Suggestions == nil || p.Repair.Suggestions.Items[0].Text != "OPEN" ||
			p.Comparison.Primary != baseline || p.Comparison.Secondary != secondary ||
			p.Binding != nil || p.Verified || p.Row != "42" || p.Decision.Event != "" || p.Repair.Binding == nil || p.Repair.Binding.Reason != "failed_ocr" {
			t.Fatalf("incorrect failed page preview: %+v", p)
		}
		for _, action := range []string{"correct", "verify", "publish"} {
			request(path, &reviewCommand{Action: action, Version: version, Row: "42", Verification: &pageVerification{}}, 409)
		}
		if commits != 0 {
			t.Fatal("wrote to an incomplete window")
		}
		invalidSuggestion = true
		if r := request(path, nil, 200).Repair; r == nil || r.Suggestions != nil {
			t.Fatal("unbound suggestion")
		}
		failedReads, staleFailure = 0, true
		request(path, nil, 409)
	})
	for _, disposition := range []string{"obscured", "redacted", "corrected", "complete"} {
		t.Run("repair failed page "+disposition, func(t *testing.T) {
			artifact, route, failed = correctedUnits, route+"_preserved", true
			defer func() {
				failed = false
				pending = nil
				ledger = map[string]reviewEvent{}
				commits, current, text = 0, generation, baseline
				artifact, route = "document_units_v3", strings.TrimSuffix(route, "_preserved")
			}()
			p := request(route, nil, 200)
			cmd := reviewCommand{Action: "verify", Version: version, Row: "42", Verification: p.Repair.Binding}
			request(route, &cmd, 409)
			cmd.Action, cmd.Disposition = "correct", disposition
			cmd.Transcript = text
			if disposition != "corrected" {
				cmd.Transcript += " new"
			}
			request(route, &cmd, 400)
			cmd.Transcript = text
			if disposition == "corrected" {
				cmd.Transcript += " recovered"
			}
			secondary = "A B C C"
			request(route, &cmd, 409)
			secondary = "A B C"
			request(route, &cmd, 200)
			if pending == nil || pending.Disposition != disposition || ledger[headKey].Disposition != disposition || pending.Event != ledger[headKey].Event {
				t.Fatal("missing bound disposition")
			}
			if state := request(route, nil, 200); !state.Pending || state.Verified {
				t.Fatal("correction must await publication")
			}
			failed = false
			current++
			text = pending.Text
			p = request(route, nil, 200)
			if p.Binding == nil || p.Binding.Correction != pending.Event || p.Verified {
				t.Fatalf("wrong correction receipt %+v", p)
			}
			var issues []literalIssue
			unverified, err := scanRecord(context.Background(), client, table, row, profile, artifact, nil, false, corpusUnits, &issues)
			if err != nil || unverified.PendingVerification != 1 || unverified.VerifiedPages+unverified.RedactedPages+unverified.ConfirmedPages+unverified.ObscuredPages+unverified.RepairedFailures != 0 {
				t.Fatalf("premature disposition count %v %+v", err, unverified)
			}
			request(route, &reviewCommand{Action: "verify", Version: version, Row: "42", Verification: p.Binding, Previous: pending.Event, Acknowledge: p.Binding.Change != ""}, 200)
			q, err := inspectRecord(context.Background(), client, table, row, profile, artifact, nil, false, corpusUnits)
			if err != nil || q.VerifiedPages != 1 || q.RedactedPages+q.ConfirmedPages+q.ObscuredPages+q.RepairedFailures != 1 || map[string]int{"complete": q.ConfirmedPages, "redacted": q.RedactedPages, "obscured": q.ObscuredPages, "corrected": q.RepairedFailures}[disposition] != 1 {
				t.Fatalf("qualification %v %+v", err, q)
			}
		})
	}
	t.Run("legacy acceptance checks alternate before both baselines", func(t *testing.T) {
		original, primary, other := text, baseline, secondary
		defer func() {
			text, baseline, secondary = original, primary, other
			artifact, route, legacy = "document_units_v3", strings.TrimSuffix(route, "_preserved"), ""
		}()
		artifact, route = correctedUnits, route+"_preserved"
		text = "Open weekdays from nine until five\nAB12345678"
		baseline, secondary = text, text
		legacy, staleAlternate = text, true
		check("snapshot changed")
		staleAlternate, liveAlternate = false, true
		check("snapshot changed")
		liveAlternate = false
		t.Run("machine advice belongs to the displayed model and never writes a decision", func(t *testing.T) {
			legacy, allowPreview = "AB12345678", true
			defer func() { legacy, allowPreview = text, false }()
			t.Setenv("GREPSTEIN_ADVISOR_URL", "https://advise.test/ai/v1/chat/completions")
			t.Setenv("GREPSTEIN_ADVISOR_KEY", "compare-only")
			t.Setenv("GREPSTEIN_ADVISOR_MODEL", "first")
			p := request(route, nil, 200)
			if p.Advisor != "first" || p.Binding == nil {
				t.Fatal("advisor missing")
			}
			cmd := reviewCommand{Action: "advise", Advisor: p.Advisor, Version: version, Row: "42", Verification: p.Binding}
			t.Setenv("GREPSTEIN_ADVISOR_MODEL", "second")
			request(route, &cmd, 400)
			cmd.Advisor = "second"
			cmd.Row = "41"
			request(route, &cmd, 409)
			cmd.Row = "42"
			advice := request(route, &cmd, 200)
			if comparisons != 1 || advice.Advice != "Check the label." || commits != 0 || len(ledger) != 0 || advice.Verified {
				t.Fatal("invalid advice or decision state")
			}
		})
		t.Run("grounded alternate without receipt", func(t *testing.T) {
			legacy, orphanAlternate = "Different reading", true
			defer func() { legacy, orphanAlternate = text, false }()
			if _, err := inspectRecord(context.Background(), client, table, row, profile, artifact, nil, false, corpusUnits); err == nil || !strings.Contains(err.Error(), "incomplete literal") {
				t.Fatalf("unbound suggestion passed qualification: %v", err)
			}
		})
		t.Run("extra machine text is not corroboration", func(t *testing.T) {
			defer func() { text = baseline; allowPreview = false }()
			text = baseline + " SN1904"
			legacy = text
			check("incomplete literal")
			allowPreview = true
			p := request(route, nil, 200)
			if p.Binding == nil || p.Binding.Change != "literal_disagreement" {
				t.Fatal("unreviewed additions allowed")
			}
			for _, name := range []string{"v1", "v2"} {
				changes := p.Differences[name].Changes
				if len(changes) != 1 || changes[0].Before != nil || changes[0].After == nil || *changes[0].After != "SN1904" {
					t.Errorf("missing private diff for %s", name)
				}
			}
			cmd := reviewCommand{Action: "verify", Version: version, Row: "42", Verification: p.Binding}
			request(route, &cmd, 400)
		})
		for _, tc := range []struct {
			alternate string
			conflict  bool
		}{
			{"Open weekends from noon until six\nAB12345678", true},
			{"AB12345678", true},
			{"Open  weekdays from nine until five  \r\n← →\nAB12345678", false},
		} {
			legacy = tc.alternate
			var issues []literalIssue
			if _, err := scanRecord(context.Background(), client, table, row, profile, artifact, nil, false, corpusUnits, &issues); err != nil {
				t.Fatal(err)
			}
			if tc.conflict {
				if len(issues) != 1 || issues[0].Reason != "literal_disagreement" || issues[0].Interruption != "" {
					t.Fatalf("missed disagreement: %+v", issues)
				}
				check("incomplete literal")
				allowPreview = true
				p := request(route, nil, 200)
				allowPreview = false
				if p.Binding == nil || p.Binding.Reason != "literal_disagreement" || p.Binding.Change != "" {
					t.Fatalf("review not bound to disagreement: %+v", p.Binding)
				}
			} else {
				result, err := inspectRecord(context.Background(), client, table, row, profile, artifact, nil, false, corpusUnits)
				if err != nil || len(issues) != 0 || result.VerifiedPages != 0 || result.Compared != 1 {
					t.Fatalf("matching alternate: %v %+v %+v", err, result, issues)
				}
			}
		}
	})
	for _, label := range []string{"dual baseline correction publication", "invisible text without OCR", "invisible text retained after OCR", "covered native disagreement"} {
		t.Run(label, func(t *testing.T) {
			hidden = label == "invisible text without OCR"
			covered = label == "covered native disagreement"
			retained = label == "invisible text retained after OCR"
			defer func() { hidden, covered, retained = false, false, false }()
			artifact, route = correctedUnits, route+"_preserved"
			defer func() {
				pending = nil
				ledger = map[string]reviewEvent{}
				commits, current, text = 0, generation, baseline
				artifact, route = "document_units_v3", strings.TrimSuffix(route, "_preserved")
			}()
			p := request(route, nil, 200)
			if covered && (p.Binding == nil || p.Binding.Reason != "literal_disagreement") {
				t.Fatalf("missing covered dispute: %+v", p.Binding)
			}
			if (hidden || retained) && (p.Binding == nil || p.Binding.Reason != "unverified_text_layer") {
				t.Fatalf("accepted hidden OCR: %+v", p.Binding)
			}
			if p.Binding == nil || p.Binding.Change != "secondary_literal_regression" || p.Binding.PDF != hash || !reviewDigest.MatchString(p.Binding.Comparison) {
				t.Fatalf("bad dual binding: %+v", p.Binding)
			}
			cmd := reviewCommand{Action: "verify", Version: version, Row: "42", Verification: p.Binding}
			request(route, &cmd, 400)
			cmd.Action = "correct"
			cmd.Transcript = "A B recovered"
			secondary = "A B C C"
			request(route, &cmd, 409)
			secondary = "A B C"
			request(route, &cmd, 200)
			if pending == nil || pending.Event != ledger[headKey].Event || pending.Prior != reviewHash([]byte(text)) || pending.PDF != hash || pending.Text != cmd.Transcript {
				t.Fatal("lost publication or transaction binding")
			}
			check("awaiting publication")
			if _, err := inspectRecord(t.Context(), client, table, row, profile, artifact, nil, true, corpusUnits); err == nil || !strings.Contains(err.Error(), "awaiting publication") {
				t.Fatalf("pending edit under available: %v", err)
			}
			if state := request(route, nil, 200); !state.Pending || state.Displaced {
				t.Fatal("lost pending correction")
			}
			request(route, &cmd, 409)
			current++
			// A later generation without this receipt must be reviewable, but
			// old clients cannot silently attest to a displaced transcript.
			originalEdit, originalHead, originalKey := pending, ledger[headKey], eventKey
			pending = nil
			newer := request(route, nil, 200)
			if newer.Pending || !newer.Displaced || newer.Verified || newer.Decision.Transcript != originalEdit.Text {
				t.Fatal("new generation trapped in pending state")
			}
			choose := reviewCommand{Action: "verify", Version: version, Row: "42", Verification: newer.Binding, Previous: originalEdit.Event, Acknowledge: true}
			request(route, &choose, 409)
			choose.AcknowledgeDisplaced = true
			request(route, &choose, 200)
			request(route, &choose, 200)
			check("")
			delete(ledger, eventKey)
			ledger[headKey], eventKey, pending = originalHead, originalKey, originalEdit
			text = pending.Text
			check("stale")
			p = request(route, nil, 200)
			if p.Verified || p.Binding.Correction != pending.Event {
				t.Fatal("auto accepted or missing correction")
			}
			request(route, &reviewCommand{Action: "verify", Version: version, Row: "42", Verification: p.Binding, Previous: pending.Event, Acknowledge: true}, 200)
			check("")
			path := filepath.Join(t.TempDir(), "preserved")
			pipeline, err := selectPipeline("v3_preserved")
			if err != nil {
				t.Fatal(err)
			}
			export := func() error { return exportRecord(t.Context(), client, table, profile, pipeline, row, path, nil) }
			if err := export(); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(path + ".jsonl")
			var unit datasetUnit
			if err != nil || json.Unmarshal(raw, &unit) != nil || !unit.Verified || unit.Text != text || unit.Quality != "needs_review" ||
				bytes.Contains(raw, []byte("alice")) || bytes.Contains(raw, []byte(pending.Event)) {
				t.Fatalf("wrong exported correction %s %v", raw, err)
			}
			changedEvent = originalKey
			check("review state changed")
			changedEvent = eventKey
			check("review state changed")
			changedEvent = ""
			secondary = "A B C D"
			check("stale")
			if err := export(); err == nil || !strings.Contains(err.Error(), "stale") {
				t.Fatalf("resumed with changed baseline: %v", err)
			}
			secondary = "A B C"
			for k := range ledger {
				if strings.HasSuffix(k, ":event:"+pending.Event) {
					delete(ledger, k)
				}
			}
			check("authenticated decision")
			request(route, nil, 409)
		})
	}
	check("incomplete literal")
	// Qualification must still fail fast. The diagnostic traversal instead
	// reports both blockers with the original PDF page, not the window ordinal.
	text, reason = "A", "literal_disagreement"
	check("regressed")
	var issues []literalIssue
	if _, err := scanRecord(context.Background(), client, table, row, profile, artifact, nil, false, corpusUnits, &issues); err != nil ||
		len(issues) != 2 || issues[0] != (literalIssue{ID: "pdf", Page: 3, Generation: generation, Reason: "literal_regression"}) || issues[1].Reason != reason || commits != 0 {
		t.Fatalf("unsafe diagnostic traversal: %v %+v", err, issues)
	}
	interrupted, reason, issues = true, "footer_only", nil
	if _, err := scanRecord(context.Background(), client, table, row, profile, artifact, nil, false, corpusUnits, &issues); err != nil ||
		len(issues) != 2 || issues[0].Reason != "literal_regression" || issues[1].Reason != reason || issues[1].Interruption != "InferenceCapacityUnavailable" || commits != 0 {
		t.Fatalf("missing interruption or lost regression: %v %+v", err, issues)
	}
	interrupted = false
	text, reason = baseline, "partial_review"

	request(route+"1", nil, 400)
	p := request(route, nil, 200)
	if p.Verified || p.Text != text || p.Binding == nil || p.Binding.Generation != "9007199254740993" || p.Binding.First != 3 {
		t.Fatal("bad verification preview")
	}
	cmd := reviewCommand{Action: "verify", Version: version, Row: "42", Verification: p.Binding}
	cmd.Verification.Page++
	request(route, &cmd, 409)
	cmd.Verification.Page--
	current++
	request(route, &cmd, 409)
	current--
	text = "A B C"
	request(route, &cmd, 409)
	text = baseline
	request(strings.Replace(route, "v3", "v2", 1), &cmd, 409)
	request(strings.Split(route, "&pipeline")[0], &cmd, 400)
	conflict = true
	request(route, &cmd, 409)
	conflict = false
	request(route, &cmd, 200)
	request(route, &cmd, 200)
	head := ledger[headKey]
	if head.Reviewer != "alice" || head.Page != 3 || commits != 1 || !request(route, nil, 200).Verified {
		t.Fatal("verification attribution or replay")
	}
	check("")
	wrongArtifact = true
	check("another producer")
	request(route, nil, 409)
	wrongArtifact = false
	concurrent = true
	check("review state changed")
	concurrent = false
	baseline = "A B C"
	check("regressed")
	baseline = text
	text += " C"
	check("stale")
	text = baseline
	current++
	check("stale")
	current--
	reason = "footer_only"
	check("stale")
	reason = "partial_review"
	task = ""
	check("missing or incomplete")
	task = "partial"
	delete(ledger, eventKey)
	check("unverified journal event")
	request(route, nil, 409)
	ledger[eventKey] = head
	cmd.Action, cmd.Previous = "revoke", head.Event
	request(route, &cmd, 200)
	check("revoked")
	if request(route, nil, 200).Verified || commits != 2 {
		t.Fatal("verification remains active")
	}
	task, reason = "completed", "invalid_visual_geometry"
	request(route, nil, 409)
	past := request(route+"&event="+head.Event, nil, 200)
	if past.Decision.Event != head.Event || past.Text != "" || past.Verified {
		t.Fatal("revocation lost prior event")
	}
}

func TestVerificationIsNeverAFragmentOrFailedPage(t *testing.T) {
	for _, state := range []string{"failed_ocr", "pending_ocr", "completed_no_text", ""} {
		if canVerifyLiteral(true, state, "partial", "needs_review", "text") {
			t.Fatal(state)
		}
	}
	for _, task := range []string{"pending", "failed", "unknown", ""} {
		if canVerifyLiteral(true, "completed", task, "needs_review", "text") {
			t.Fatal(task)
		}
	}
	if canVerifyLiteral(true, "completed", "completed", "failed", "text") || canVerifyLiteral(true, "completed", "partial", "needs_review", "  ") {
		t.Fatal("invalid literal")
	}
	event := reviewEvent{reviewCommand: reviewCommand{Action: "publish", Fragments: []reviewFragment{{Text: "correct", Box: []float64{0, 0, 1, 1}}}}, Event: "fragment"}
	if _, err := bindTranscript(ocrSnapshot{}, 1, 1, event, "other", "partial_review"); err == nil {
		t.Fatal("annotation qualified missing text")
	}
	binding, err := bindTranscript(ocrSnapshot{}, 1, 1, event, "correct", "partial_review")
	if err != nil || binding.Fragment != "fragment" || event.matches(binding) {
		t.Fatal("partial correction counted as verification")
	}
}

func TestAlternateLiteralComparison(t *testing.T) {
	for _, pair := range [][2]string{
		{"not available", "available"},
		{"100", "-100"},
		{"100", "100 100"},
		{"exit right", "exit → right"},
		{"exit\n← →\nright", "exit\nright"},
		{"| A | B |\n| C | D |", "| A | B | | C | D |"},
		{"A\t\tB", "A\tB"},
		{"", ""},
	} {
		if sameLiteral(pair[0], pair[1]) {
			t.Fatalf("different readings matched %q", pair)
		}
	}
	if !(alternateEvidence{Warning: "; region_recovery=unsupported_geometry; region_calls=0"}).alternateDisagrees("text") || (alternateEvidence{Grounding: `{"version":1,"candidates":[],"recovery_reader":""}`}).alternateDisagrees("text") {
		t.Fatal("failed preflight confused with absent alternate")
	}
	for _, outcome := range []string{"review", "failed", "partial", "rejected", "unknown", "recovered"} {
		g := alternateEvidence{Recovery: recoveryReceipt{Outcome: outcome, Route: "quality_retry", Calls: 1}}
		if !g.alternateDisagrees("text") {
			t.Fatalf("accepted unverified %s", outcome)
		}
	}
}

func TestFrozenLiteralSpacing(t *testing.T) {
	if !sameFrozenLiteral("Open weekdays  \r\nAB1234", "Open  weekdays\nAB1234") {
		t.Fatal("ordinary spacing")
	}
	for _, pair := range [][2]string{{"Open\nAB1234", "Open\n← →\nAB1234"}, {"A|B", "A| B"}, {"A\nB", "A B"}, {"SN002", "sn002"}} {
		if sameFrozenLiteral(pair[0], pair[1]) {
			t.Errorf("missed %q", pair)
		}
	}
}

func TestSolidPanelHintNeedsBothGeometryAndStamp(t *testing.T) {
	const box = "too_short,panel_footer:0:672:512:800"
	const stamp = "EFTA00001234"
	if !solidPanelHint(box, stamp) || solidPanelHint(box, "Label "+stamp) || solidPanelHint("too_short,panel_footer:0:120:512:800", stamp) || solidPanelHint("too_short", stamp) {
		t.Fatal("expected only a bounded panel with an isolated footer stamp")
	}
}

func TestUnknownLiteralHoldsCannotQualifyAsVisualOnly(t *testing.T) {
	for _, tc := range []struct {
		task    string
		reasons []string
		want    string
	}{
		{"completed", nil, "unspecified literal review"},
		{"completed", []string{"future_reason"}, "unsupported literal review"},
		{"completed", []string{"invalid_visual_geometry", "future_reason"}, "unsupported literal review"},
		{"completed", []string{"invalid_visual_geometry"}, ""},
		{"completed", []string{"invalid_visual_geometry", "footer_only"}, "footer_only"},
		{"completed", []string{"uncovered_text_regions", "missing_contact_labels"}, "uncovered_text_regions"},
		{"partial", []string{"invalid_visual_geometry"}, "partial OCR task"},
		{"partial", []string{"reviewed_transcript", "unknown"}, "unsupported literal review"},
	} {
		if got := incompleteLiteral(true, tc.task, "needs_review", tc.reasons); got != tc.want {
			t.Errorf("task %s, reasons %v gave %q, want %q", tc.task, tc.reasons, got, tc.want)
		}
	}
}

func TestAIReviewPolicy(t *testing.T) {
	for _, bad := range []string{`null`, `"agent"`, `[""]`, `[" agent"]`, `["agent","agent"]`} {
		t.Setenv("GREPSTEIN_TRUSTED_AI_REVIEWERS", bad)
		if _, err := trustedAIReviewers(); err == nil {
			t.Fatal("accepted malformed trust list")
		}
	}
	token := strings.Repeat("x", 32)
	hash := reviewHash([]byte(token))
	t.Setenv("GREPSTEIN_REVIEWERS", `{"alice":"`+hash+`"}`)
	for _, bad := range []string{`{"agent":"` + hash + `"}`, `{"alice":"` + reviewHash([]byte("other")) + `"}`, `null`} {
		t.Setenv("GREPSTEIN_AI_REVIEWERS", bad)
		if name, _ := reviewPrincipal("Bearer " + token); name != "" {
			t.Fatal("ambiguous credential")
		}
	}
}

func TestAIMatchesPublishedCorrection(t *testing.T) {
	head := reviewEvent{reviewCommand: reviewCommand{Action: "correct"}, Event: strings.Repeat("e", 64)}
	b := pageVerification{Artifact: correctedUnits, Correction: head.Event, PDF: strings.Repeat("a", 64), Comparison: strings.Repeat("b", 64), Change: "literal_regression"}
	event := reviewEvent{reviewCommand: reviewCommand{Action: "verify_ai", Row: "1", Previous: head.Event, Verification: &b, Acknowledge: true}, At: "now", Reviewer: "agent"}
	if !event.aiMatches(&b, head) || event.matches(&b) || event.aiMatches(&b, reviewEvent{}) {
		t.Fatal("AI decision not bound to correction")
	}
	for _, change := range []func(*pageVerification){
		func(v *pageVerification) { v.Manifest = "new" }, func(v *pageVerification) { v.Generation = "new" }, func(v *pageVerification) { v.Fragment = "new" }, func(v *pageVerification) { v.Text = "new" }, func(v *pageVerification) { v.Comparison = "new" }, func(v *pageVerification) { v.PDF = "new" }, func(v *pageVerification) { v.Reason = "failed_ocr" },
	} {
		updated := b
		change(&updated)
		if event.aiMatches(&updated, head) {
			t.Fatal("accepted stale AI decision")
		}
	}
	event.Acknowledge = false
	if event.aiMatches(&b, head) {
		t.Fatal("unacknowledged difference")
	}
}
