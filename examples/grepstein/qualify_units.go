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
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

type recoveryReceipt struct {
	Calls     int
	Route     string
	Outcome   string
	ModelHash string `json:"configured_model_sha256"`
}

// Report a known interruption only from the final machine-written suffix.
// This hint cannot authorize a retry. Antfly checks the current selection,
// model pin, page binding and cursor before making another call.
var interruptedRecovery = regexp.MustCompile(`; region_recovery=(Timeout|ReadRequestTimeout|ReadExecutionTimeout|ReadModelLoadTimeout|InferenceCapacityUnavailable|InferenceUpstreamRateLimited|RecoveryWindowElapsed)(; region_preflight=true)?; region_calls=([0-8])$`)

func recoveryInterruption(warning string, receipt recoveryReceipt) string {
	code, _ := recoveryProgress(warning, receipt)
	return code
}

// A failure during preflight leaves all counted slots complete. Otherwise
// the last call was attempted but cannot have supplied a valid observation.
func recoveryProgress(warning string, receipt recoveryReceipt) (code string, completed int) {
	if warning == "" {
		return "", 0
	}
	m := interruptedRecovery.FindStringSubmatch(warning)
	if m == nil {
		return "", 0
	}
	calls := int(m[3][0] - '0')
	if calls == 0 {
		if receipt != (recoveryReceipt{}) {
			return "", 0
		}
	} else if calls != receipt.Calls || receipt.Outcome != "failed" ||
		(receipt.Route != "detected" && receipt.Route != "quality_retry") || !reviewDigest.MatchString(receipt.ModelHash) {
		return "", 0
	}
	if calls > 0 && m[2] == "" && m[1] != "RecoveryWindowElapsed" {
		calls--
	}
	return m[1], calls
}

// Emit only known machine codes, never the page text or an arbitrary
// upstream diagnostic. Size describes the fallback, not its accuracy.
var terminalRecovery = regexp.MustCompile(`; region_recovery=(footer_echo|generated_description|missing_reference|insufficient_band_reference|reference_mismatch|partial|no_supported_layout|unsupported_geometry|output_limit|ReadOutputTruncated|DocumentUnresolved|review_only|unpinned_reader)(?:; region_preflight=true)?; region_calls=[0-8]$`)

func failedReading(old, text, warning string) literalIssue {
	issue := literalIssue{Reason: "failed_ocr"}
	switch {
	case old == text:
		issue.V1Text = "unchanged"
	case len(text) < len(old):
		issue.V1Text = "shorter"
	case len(text) > len(old):
		issue.V1Text = "longer"
	default:
		issue.V1Text = "changed"
	}
	f := ocrFailure{Message: warning}
	if f.guidance() != "" {
		issue.ErrorCode = f.code()
	}
	if result := terminalRecovery.FindStringSubmatch(warning); result != nil {
		issue.Recovery = result[1]
	}
	return issue
}

var errPublicationFailed = errors.New("document_artifact_publication_failed")

// Standalone returns a coded conflict. Hosted deployments may wrap it in
// a problem detail and a serialized upstream error. Never echo provider text.
func publicationFailed(err error) bool {
	var e *corpusHTTPError
	if !errors.As(err, &e) || e.StatusCode != http.StatusConflict {
		return false
	}
	raw := e.Body
	for range 3 {
		var msg struct{ Code, Error, Detail string }
		if json.Unmarshal(raw, &msg) != nil {
			return false
		}
		if msg.Code == "document_artifact_publication_failed" || msg.Error == "document_artifact_publication_failed" {
			return true
		}
		raw = []byte(msg.Detail)
		if len(raw) == 0 {
			raw = []byte(msg.Error)
		}
	}
	return false
}

// Verify every native unit, including units without searchable chunks. Work is
// bounded by the manifest count and 100-row pages, never a corpus-sized list.
func qualifyMediaUnits(ctx context.Context, client *http.Client, tableURL, id, source string, expected int, profile corpusProfile) (int, error) {
	return qualifyProducerUnits(ctx, client, tableURL, id, source, expected, profile, corpusUnits)
}
func qualifyProducerUnits(ctx context.Context, client *http.Client, tableURL, id, source string, expected int, profile corpusProfile, unitsArtifact string) (int, error) {
	return walkQualifiedUnits(ctx, client, tableURL, id, source, expected, profile, unitsArtifact, nil, -1, false)
}

func walkQualifiedUnits(ctx context.Context, client *http.Client, tableURL, id, source string, expected int, profile corpusProfile, unitsArtifact string, export *recordExport, expectedAttempts int, requirePDFIdentity bool) (int, error) {
	return checkPublishedUnits(ctx, client, tableURL, id, source, expected, profile, unitsArtifact, export, expectedAttempts, requirePDFIdentity, nil)
}
func checkPublishedUnits(ctx context.Context, client *http.Client, tableURL, id, source string, expected int, profile corpusProfile, unitsArtifact string, export *recordExport, expectedAttempts int, requirePDFIdentity bool, failedPages []int) (int, error) {
	return walkLiteralPages(ctx, client, tableURL, id, source, expected, profile, unitsArtifact, export, expectedAttempts, requirePDFIdentity, failedPages, nil, nil, nil)
}

func oversizedUnitResponse(err error) bool {
	var upstream *corpusHTTPError
	return errors.Is(err, errCorpusResponseTooLarge) || errors.As(err, &upstream) && upstream.StatusCode == http.StatusRequestEntityTooLarge
}

// One short response can stand alone. After requesting a retained
// snapshot, reject live results even if they echo the requested token.
func unitSnapshotChanged(pinned, returned string, live, continuing bool) bool {
	if pinned != "" {
		return live || returned != pinned
	}
	return continuing && (live || returned == "")
}

func walkLiteralPages(ctx context.Context, client *http.Client, tableURL, id, source string, expected int, profile corpusProfile, unitsArtifact string, export *recordExport, expectedAttempts int, requirePDFIdentity bool, failedPages []int, baseline *ocrInventory, review literalReview, visit literalVisitor, comparisons ...comparisonSet) (int, error) {
	var expectedPDF string
	if requirePDFIdentity && profile.Evidence == pdfPageEvidence && (unitsArtifact != corpusUnits || visit != nil) {
		uri, err := url.Parse(source)
		if err != nil {
			return 0, err
		}
		expectedPDF = strings.TrimSuffix(path.Base(uri.Path), path.Ext(uri.Path))
		if !pdfDigestPattern.MatchString(expectedPDF) {
			return 0, fmt.Errorf("%s: missing candidate PDF digest", id)
		}
	}
	attempts := 0
	visual := strings.HasPrefix(unitsArtifact, "document_units_captions_")
	pageSize := 100
	units, evidence := 0, 0
	var cursor []string
	snapshot := ""
	// A publication probe checks traversal and readability. Only candidate
	// qualification needs private evidence to attest to a retained reading.
	checkAlternate := expectedPDF != "" && unitsArtifact == correctedUnits && baseline == nil
	fetchAlternate := false
	for {
		withGrounding := fetchAlternate
		body := map[string]any{"fields": []string{"text", "provenance"}, "hierarchy": map[string]any{"children": map[string]any{"level": "unit", "artifact": unitsArtifact, "parent": map[string]any{"level": "source", "id": id}}}, "order_by": []any{map[string]any{"field": "_hierarchy.position", "desc": false}}, "limit": pageSize}
		if profile.Evidence == pdfPageEvidence && export == nil && unitsArtifact == corpusUnits && visit == nil {
			// Blank and redacted pages can legitimately have no text. Only request
			// the source and position needed to prove complete child traversal.
			body["fields"] = []string{"provenance.source_url", "provenance.page_number", "provenance.extraction_status"}
		}
		if profile.Evidence == pdfPageEvidence && !visual && (unitsArtifact != corpusUnits || visit != nil) && (export == nil || unitsArtifact == correctedUnits) {
			body["fields"] = []string{"text", "provenance.ocr_attempted", "provenance.ocr_used", "provenance.source_sha256", "provenance.method", "provenance.source_url", "provenance.page_number", "provenance.extraction_status", "provenance.tasks", "provenance.quality"}
			if baseline != nil && (unitsArtifact == corpusUnits || unitsArtifact == secondaryUnits) {
				body["fields"] = append(body["fields"].([]string), "provenance.extraction_warning")
			} else if review != nil || unitsArtifact == correctedUnits {
				body["fields"] = append(body["fields"].([]string), "provenance.extraction_warning", "provenance.ocr_recovery")
			}
			if unitsArtifact == correctedUnits {
				// A literal export needs the public reader attribution. Use
				// the same lazy private evidence projection as qualification.
				if export != nil {
					body["fields"] = append(body["fields"].([]string), "provenance.reader_model", "provenance.reader_revision")
				}
				body["fields"] = append(body["fields"].([]string), "provenance.ocr_output_quality", "provenance.native_text_diagnostics", "provenance.ocr_trigger_reasons")
				if len(comparisons) != 0 && comparisons[0].needsSheetRegions(units, pageSize) {
					body["fields"] = append(body["fields"].([]string), "provenance.text_regions", "provenance.page_bbox", "provenance.page_rotation")
				}
				// A failed window has a mandatory preview. For ordinary
				// comparisons, inspect the lightweight fields first. Avoid
				// downloading every sibling's frame on an unrelated review.
				if len(comparisons) != 0 && comparisons[0].previewPage > units && comparisons[0].previewPage <= units+pageSize {
					withGrounding = withGrounding || comparisons[0].report != nil || expected == 1
				}
				if withGrounding {
					body["fields"] = append(body["fields"].([]string), "provenance.ocr_rendered_width", "provenance.ocr_rendered_height", "provenance.grounded_page_json")
				}
			}
		}
		if cursor != nil {
			body["search_after"] = cursor
		}
		if snapshot != "" {
			body["remote_snapshot"] = snapshot
		}
		raw, err := qualificationQuery(ctx, client, tableURL, body, http.Header{"Prefer": {"retained-snapshot"}})
		if err != nil {
			if pageSize > 1 && oversizedUnitResponse(err) {
				pageSize /= 2
				continue
			}
			if publicationFailed(err) {
				return 0, fmt.Errorf("%s: %w for %s. Inspect repair issues and retry the affected producer", id, errPublicationFailed, unitsArtifact)
			}
			return 0, err
		}
		var response struct {
			Errors    json.RawMessage
			Responses []struct {
				Errors   json.RawMessage
				Status   int             `json:"status"`
				Error    json.RawMessage `json:"error"`
				Snapshot string          `json:"remote_snapshot"`
				Live     bool            `json:"live_read"`
				Hits     *struct {
					Hits []struct {
						ID        string `json:"_id"`
						Hierarchy struct{ Artifact struct{ Name string } }
						Sort      []string `json:"_sort"`
						Source    struct {
							Text       *string `json:"text"`
							Provenance struct {
								alternateEvidence
								Trigger string       `json:"ocr_trigger_reasons"`
								Native  *nativeLayer `json:"native_text_diagnostics"`
								Receipt string       `json:"ocr_output_quality"`
								Digest  string       `json:"source_sha256"`
								Tasks   struct {
									Native string `json:"native_text"`
									OCR    string `json:"ocr"`
								} `json:"tasks"`
								Quality struct {
									Reasons  []string `json:"reasons"`
									Status   string   `json:"status"`
									Verified bool     `json:"human_verified"`
									Partial  bool     `json:"partial_review"`
								} `json:"quality"`
								Method          string          `json:"method"`
								PageBox         json.RawMessage `json:"page_bbox"`
								Rotation        *int            `json:"page_rotation"`
								Regions         json.RawMessage `json:"text_regions"`
								Model           string          `json:"reader_model"`
								Revision        *string         `json:"reader_revision"`
								Status          string          `json:"extraction_status"`
								Page            int             `json:"page_number"`
								Source          string          `json:"source_url"`
								Used            bool            `json:"transcript_used"`
								Attempted       *bool           `json:"ocr_attempted"`
								OCRUsed         *bool           `json:"ocr_used"`
								TranscriptSpans []struct {
									Start     *uint64 `json:"start_ms"`
									End       *uint64 `json:"end_ms"`
									CharStart *uint64 `json:"char_start"`
									CharEnd   *uint64 `json:"char_end"`
								} `json:"transcript_spans"`
							} `json:"provenance"`
						} `json:"_source"`
					} `json:"hits"`
				} `json:"hits"`
			} `json:"responses"`
		}
		if err := json.Unmarshal(raw, &response); err != nil {
			return 0, err
		}
		if len(response.Responses) != 1 || hasQueryErrors(response.Errors) {
			return 0, fmt.Errorf("%s: invalid native unit traversal response", id)
		}
		page := response.Responses[0]
		// A batch can deliver transport success and an oversized query result.
		if page.Status == http.StatusRequestEntityTooLarge && pageSize > 1 {
			pageSize /= 2
			continue
		}
		if page.Status != 200 || hasQueryErrors(page.Errors) || page.Hits == nil || page.Hits.Hits == nil || len(page.Hits.Hits) > pageSize || (len(page.Error) > 0 && string(page.Error) != "null") {
			return 0, fmt.Errorf("%s: native unit traversal is incomplete", id)
		}
		if unitSnapshotChanged(snapshot, page.Snapshot, page.Live, cursor != nil || len(page.Hits.Hits) == pageSize) {
			return 0, fmt.Errorf("%s: native unit snapshot changed", id)
		}
		snapshot = page.Snapshot
		hits := page.Hits.Hits
		// Most units need no private grounding. If an older acceptance
		// depends on a suggestion, reread just this batch under the same
		// snapshot, before visiting any rows or advancing the cursor.
		if checkAlternate && !withGrounding {
			for offset, hit := range hits {
				p := hit.Source.Provenance
				preview := len(comparisons) != 0 && comparisons[0].previewPage == units+offset+1
				if preview && (slices.Contains(p.Quality.Reasons, "footer_only") || p.observedCrops() > 0 || p.Method == "ocr_retained") ||
					needsAlternate(p.Method, p.Quality.Status, p.Recovery.Outcome) || needsScanProof(p.Method, p.Quality.Status, p.Trigger) {
					fetchAlternate = true
					break
				}
			}
			if fetchAlternate {
				continue
			}
		}
		fetchAlternate = false
		for _, hit := range hits {
			unit := hit.Source
			if name := hit.Hierarchy.Artifact.Name; name != "" && name != unitsArtifact {
				return 0, fmt.Errorf("%s: unit belongs to another producer", id)
			}
			// A pre-digest historical page is usable solely as a reference. Its raw
			// manifest or independently verified locator must bind the same PDF.
			legacy := (unitsArtifact == corpusUnits || unitsArtifact == secondaryUnits) && baseline != nil && baseline.PDFDigest == expectedPDF && unit.Provenance.Digest == ""
			if expectedPDF != "" && unit.Provenance.Digest != expectedPDF && !legacy {
				return 0, fmt.Errorf("%s: page %d differs from candidate PDF digest", id, units+1)
			}
			text := ""
			if unit.Text != nil {
				text = *unit.Text
			} else if export != nil || visit != nil {
				return 0, fmt.Errorf("%s: missing unit text projection", id)
			}
			if units >= expected || hit.ID == "" || unit.Provenance.Source != source || (profile.Evidence != pdfPageEvidence && strings.TrimSpace(text) == "") {
				return 0, fmt.Errorf("%s: missing native unit text/source evidence", id)
			}
			var revision string
			if unit.Provenance.Revision != nil {
				revision = *unit.Provenance.Revision
			}
			var regions []captionRegion
			if visual {
				p := unit.Provenance
				if p.Attempted != nil && *p.Attempted {
					attempts++
				}
				valid := unit.Text != nil && !p.Quality.Verified && p.Attempted != nil && *p.Attempted == (p.Method != "visual_skipped")
				if text == "" {
					valid = valid && (p.OCRUsed == nil || !*p.OCRUsed) && (len(p.Regions) == 0 || string(p.Regions) == "null" || string(p.Regions) == "[]") && ((p.Method == "visual_skipped" && p.Status == "") || (p.Method == "visual_abstained" && p.Status == "completed_no_text"))
				} else {
					var ok bool
					regions, ok = captionRegions(p.Regions, text)
					// Missing or null is a rolling selector. An explicit empty
					// string is malformed evidence, as in the native page view.
					valid = valid && (p.Revision == nil || revision != "") && validCaptionIdentity(p.Model, revision)
					valid = valid && p.Status == "completed" && captionMethod(p.Method) && p.OCRUsed != nil && *p.OCRUsed && ok && (p.Method != "visual_page_description" || len(regions) == 1)
					evidence++
				}
				if !valid {
					return 0, fmt.Errorf("%s: missing visual provenance on page %d", id, units+1)
				}
			}
			var row datasetUnit
			if export != nil {
				p := unit.Provenance
				row = datasetUnit{ID: id, Ordinal: units + 1, Generation: export.generation, Text: text, Model: p.Model, Revision: revision, Quality: p.Quality.Status, Verified: p.Quality.Verified}
				if visual {
					row.Generated = true
					row.CaptionMethod = p.Method
					row.Verified = false
					row.Regions = regions
				}
				if profile.Evidence == pdfPageEvidence {
					row.Page = p.Page + export.first - 1
					row.Correction = export.corrections[row.Page]
				}
				if profile.Evidence == transcriptEvidence && len(p.TranscriptSpans) > 0 {
					row.Start = p.TranscriptSpans[0].Start
					for _, span := range p.TranscriptSpans {
						if span.End != nil && (row.End == nil || *span.End > *row.End) {
							row.End = span.End
						}
					}
					raw, err := json.Marshal(p.TranscriptSpans)
					if err != nil {
						return 0, err
					}
					row.Timing = string(raw)
				}
				if profile.Evidence != pdfPageEvidence {
					if err := export.enc.Encode(row); err != nil {
						return 0, err
					}
				}
			}
			if profile.Evidence == pdfPageEvidence {
				p := unit.Provenance
				// A page can fail quality or identifier checks without
				// invalidating the source, cursor or numbering of its siblings.
				// Keep walking only for a diagnostic sink. Emit fixed codes,
				// never upstream error strings or page text.
				if unit.Provenance.Page != units+1 {
					return 0, fmt.Errorf("%s: expected published PDF page %d, got %d", id, units+1, p.Page)
				}
				reportPage := func(code string) bool {
					if len(comparisons) == 0 || comparisons[0].report == nil || comparisons[0].report.add == nil {
						return false
					}
					comparisons[0].report.add(units+1, literalIssue{Reason: code})
					return true
				}
				var reason string
				if _, failed := slices.BinarySearch(failedPages, units+1); failed {
					// Only retain the original literal evidence. A generated replacement
					// cannot satisfy an incomplete transcription.
					if p.Status != "failed_ocr" || p.Method != "pdf_text" || p.OCRUsed == nil || *p.OCRUsed || p.Attempted == nil || !*p.Attempted || strings.TrimSpace(text) == "" {
						return 0, fmt.Errorf("%s: unverifiable partial PDF page %d", id, units+1)
					}
				} else if state := p.Status; strings.HasPrefix(state, "pending_") || strings.HasPrefix(state, "failed_") {
					return 0, fmt.Errorf("%s: incomplete extraction on PDF page %d", id, units+1)
				} else if expectedPDF != "" && !visual && baseline == nil && unitsArtifact != corpusUnits && p.Attempted != nil {
					var valid bool
					reason, valid = literalQuality(*p.Attempted, p.Tasks.OCR, p.Quality.Status, p.Quality.Reasons)
					if !valid {
						if !reportPage("invalid_literal_quality") {
							return 0, fmt.Errorf("%s: incomplete literal OCR on PDF page %d (%s)", id, units+1, reason)
						}
						reason = ""
					}
				}
				if !visual && (expectedPDF != "" || len(failedPages) > 0) {
					if p.Attempted == nil || unit.Text == nil || p.Method == "" || strings.HasPrefix(p.Method, "visual_") {
						return 0, fmt.Errorf("%s: missing literal PDF evidence on page %d", id, units+1)
					}
					if *p.Attempted {
						attempts++
					}
				}
				if !visual && unitsArtifact != corpusUnits && !(baseline != nil && unitsArtifact == secondaryUnits) {
					if unit.Provenance.Method == "ocr_photo_candidate" && !literalStamp.MatchString(strings.TrimSpace(text)) && !reportPage("invalid_photo_stamp") {
						return 0, fmt.Errorf("%s: unverified photo candidate on page %d", id, units+1)
					}
					if err := candidateEvidence(id, units+1, text); err != nil && !reportPage("invalid_literal_evidence") {
						return 0, err
					}
				}
				plain := p.Method == "pdf_text" && p.OCRUsed != nil && !*p.OCRUsed && p.Tasks.Native == "completed"
				if visit != nil {
					origin := literalOrigin{nativeText: plain}
					if baseline != nil && (unitsArtifact == corpusUnits || unitsArtifact == secondaryUnits) && p.Method == "ocr_text" && p.Status == "completed" &&
						p.Attempted != nil && *p.Attempted && p.OCRUsed != nil && *p.OCRUsed {
						machine := !p.Quality.Verified && !p.Quality.Partial && !slices.Contains(p.Quality.Reasons, "partial_review") && !slices.Contains(p.Quality.Reasons, "reviewed_transcript")
						recorded := p.Tasks.OCR == "completed" || p.Tasks.OCR == "partial"
						if recorded {
							text = legacyLiteral(text)
							origin.legacyMachine = machine
							origin.legacyHybrid = hybridWarning(p.Warning)
						}
						// Pre-task manifests can prove the same numeric rows
						// only. Require the immutable window locator checked
						// above and never treat a missing task as completed.
						early := legacy && expectedPDF != "" && p.Tasks.OCR == "" && p.Tasks.Native == "" && p.Quality.Status == "" && len(p.Quality.Reasons) == 0
						origin.legacyLedger = machine && (early || recorded) && hybridWarning(p.Warning) && strings.HasPrefix(text, frameStart)
					}
					if err := visit(units+1, text, origin); err != nil {
						return 0, err
					}
				}
				var proof reviewProof
				var primaryIssue string
				nativeReview := false
				if unitsArtifact == correctedUnits && baseline == nil {
					// Older generations may have accepted an invisible text layer.
					// Use the existing provenance without forcing reprocessing.
					native := p.Attempted != nil && !*p.Attempted && p.OCRUsed != nil && !*p.OCRUsed &&
						p.Tasks.OCR == "not_applicable" && p.Tasks.Native == "completed" &&
						strings.TrimSpace(text) != ""
					// A covered route finished native extraction without invoking
					// the reader. Its literal may still conflict with a frozen page.
					if native && p.Method == "pdf_text" && (p.Status == "" || p.Status == "skipped_covered") &&
						(p.Quality.Status == "needs_review" || p.Quality.Status == "accepted") {
						nativeReview = true
					}
					// An attempted read can still publish the original PDF text.
					// Recheck earlier receipts even when the OCR task completed.
					if reason == "" && expectedPDF != "" && p.Method == "ocr_text" && p.Native.unverified() && hasNumericLayerWarning(p.Warning) {
						reason = "unverified_text_layer"
					}
					if reason == "" && expectedPDF != "" && p.Method == "pdf_text" && (p.Native.unverified() || p.Trigger == "unverified_text_layer") &&
						!(p.Native.corroboratable() && p.Attempted != nil && *p.Attempted && p.OCRUsed != nil && !*p.OCRUsed &&
							p.Tasks.OCR == "completed" && p.Tasks.Native == "completed" && p.Status == "completed_embedded_preferred" &&
							needsScanProof(p.Method, p.Quality.Status, p.Trigger) &&
							p.scanConfirmed(p.Receipt, p.Page, p.Digest, text)) {
						reason = "unverified_text_layer"
					}
					if checkAlternate && reason == "" && p.Method == "ocr_retained" && p.alternateDisagrees(text) {
						reason = "literal_disagreement"
					}
					if p.Method == "reviewed_transcript" {
						var receipt struct {
							Correction correctionReceipt `json:"correction"`
						}
						attempted := p.Attempted != nil && *p.Attempted && p.Tasks.OCR == "partial"
						if (!native && !attempted) || p.Status != "completed" || p.OCRUsed == nil || *p.OCRUsed ||
							incompleteLiteral(attempted, p.Tasks.OCR, p.Quality.Status, p.Quality.Reasons) != "reviewed_transcript" ||
							json.Unmarshal([]byte(p.Receipt), &receipt) != nil || !receipt.Correction.valid() {
							return 0, fmt.Errorf("%s: invalid published correction", id)
						}
						proof.Correction = &receipt.Correction
						nativeReview = native
					} else if reason == "reviewed_transcript" {
						return 0, fmt.Errorf("%s: missing published correction", id)
					}
					if len(comparisons) > 0 && comparisons[0].secondary != nil {
						if comparisons[0].previewPage == units+1 {
							proof.Suggestions = p.reviewCandidates()
						}
						if comparisons[0].previewPage == units+1 && !comparisons[0].report.includes(units+1) {
							if reason == "footer_only" {
								proof.Detection = p.reviewDetection()
							}
							geometry := pageGeometry{alternateEvidence: p.alternateEvidence, Method: p.Method, Quality: p.Receipt}
							proof.Retained = geometry.retainedReading()
							if proof.Retained != nil && geometry.alternateDisagrees(text) {
								proof.Retained.Disputed = true
							}
						}
						change, binding, issue, err := comparisons[0].assess(units+1, text, plain)
						if err != nil {
							return 0, err
						}
						report := comparisons[0].report
						proof.Suggestions.compareOriginal(id, units+1, comparisons[0].primary, text)
						human := p.Quality.Verified || p.Quality.Partial || slices.Contains(p.Quality.Reasons, "partial_review") || slices.Contains(p.Quality.Reasons, "reviewed_transcript")
						// Preserve the strict two-reference change and binding in
						// the journal. Only serving-v1 availability can use a
						// representation proof, never a failed or reviewed read.
						if comparisons[0].availableV1 && issue != "" && !human && proof.Correction == nil &&
							p.Status == "completed" && p.Attempted != nil && *p.Attempted && p.OCRUsed != nil && *p.OCRUsed {
							ref, n := comparisons[0].primary, units+1
							if issue == "literal_regression" && p.Method == "ocr_text" && expectedPDF != "" && p.Digest == expectedPDF &&
								((ref.ledgers[n] && ledgerTaskEligible(p.Tasks.OCR, p.Tasks.Native, p.Warning, p.Quality.Status, p.Quality.Reasons, p.Native) &&
									ledgerPreserved(ref.pages[units], text)) ||
									(ref.sheets[n] && p.Rotation != nil && *p.Rotation == 0 && (p.Tasks.OCR == "completed" || p.Tasks.OCR == "partial" && ref.hybrids[n]) &&
										positionedSheet(ref.pages[units], text, p.Regions, p.PageBox, ref.hybrids[n]))) {
								issue = ""
							} else if issue == "literal_comparison_unsupported" && p.Method == "ocr_retained" &&
								n <= len(ref.machine) && ref.machine[n-1] && retainedSyntax(ref.pages[units], text) {
								issue = ""
							}
						}
						if report != nil && report.preview != nil && comparisons[0].previewPage == units+1 {
							// A failure may authorize a repair only. It never passes
							// through the verification callback or public export.
							report.preview.comparison, report.preview.change = binding, change
							report.preview.SolidPanel = solidPanelHint(p.Trigger, text)
							report.preview.Text = text
							report.preview.Suggestions = proof.Suggestions
							if report.includes(units+1) || !report.canVerifySibling {
								units++
								continue
							}
						}
						// Inherited failures keep the journal and fragment checks
						// of the serving-v1 policy, even during diagnostics.
						failed := report.includes(units + 1)
						// The review endpoint requires identical failed siblings even
						// when availability allows an additive text change.
						if failed && report.canVerifySibling && (human || issue != "" || text != comparisons[0].primary.pages[units]) {
							report.canVerifySibling = false
						}
						if failed && comparisons[0].availableV1 {
							_, fresh := slices.BinarySearch(comparisons[0].primary.newFailures, units+1)
							failed = fresh || issue != "" || human
						}
						if failed {
							// The terminal failure and a possible loss of literal
							// evidence are independent. Neither is reviewable until
							// the failed extraction has been repaired.
							if report.add != nil {
								failure := ""
								if _, newFailure := slices.BinarySearch(comparisons[0].primary.newFailures, units+1); newFailure {
									failure = "new_ocr_failure"
								}
								detail := failedReading(comparisons[0].primary.pages[units], text, p.Warning)
								detail.V1Issue = failure
								detail.SolidPanel = solidPanelHint(p.Trigger, text)
								detail.Check = proofHint(comparisons[0].primary.pages[units], text, p.Trigger)
								report.add(units+1, detail)
								if change != "" {
									report.add(units+1, literalIssue{Reason: change, V1Issue: issue, V1Labels: comparisons[0].primary.contactHint(units+1, text), V2Labels: comparisons[0].secondary.contactHint(units+1, text)})
								}
							}
							units++
							continue
						}
						proof.Comparison = binding
						proof.primaryIssue = issue
						// Keep the warnings and the full two-reference proof for
						// review. Only a checked v1 reading can proceed without
						// a new decision. Never infer human approval from it.
						if comparisons[0].availableV1 {
							primaryIssue = issue
						}
						if comparisons[0].checkDecisions && reason == "" && human {
							return 0, fmt.Errorf("%s: inconsistent review metadata on page %d", id, units+1)
						}
						proof.allowMissing = comparisons[0].availableV1 && issue == "" &&
							proof.Correction == nil && !human
						if change != "" {
							proof.Change = change
							if reason == "" {
								reason = change
							}
						}
						// A clean page needs no new decision in either policy, but
						// a stale/revoked decision or a displaced fragment still blocks.
						// Admin only inspects the page requested by the reviewer.
						if comparisons[0].checkDecisions && reason == "" && !human && proof.Correction == nil {
							proof.allowMissing = true
						}
					}
				}
				// A review resolves only the exact disputed evidence the
				// reviewer saw. Source, stamp and structural checks stay hard.
				revisit := len(comparisons) != 0 && comparisons[0].revisitPage == units+1
				if reason != "" || proof.allowMissing || revisit {
					blocked := fmt.Errorf("%s: incomplete literal OCR on PDF page %d (%s)", id, units+1, reason)
					if primaryIssue != "" {
						blocked = fmt.Errorf("%s: page %d failed v1 comparison (%s)", id, units+1, primaryIssue)
					} else if reason == "" {
						blocked = fmt.Errorf("%s: review state on PDF page %d", id, units+1)
					}
					attemptedReview := p.Attempted != nil && canVerifyLiteral(*p.Attempted, p.Status, p.Tasks.OCR, p.Quality.Status, text)
					// A listed terminal failure has already passed the manifest,
					// v1 failure inventory and literal evidence checks above.
					retained := proof.allowMissing && p.Status == "failed_ocr"
					if review == nil || ((reason != "" || revisit) && !nativeReview && !attemptedReview && !retained) {
						if reportPage(reason) {
							units++
							continue
						}
						return 0, blocked
					}
					if attemptedReview && p.Quality.Status == "needs_review" && p.Method != "ocr_retained" {
						proof.Interruption = recoveryInterruption(p.Warning, p.Recovery)
					}
					if err := review(units+1, text, reason, proof); err != nil {
						return 0, fmt.Errorf("%w: %w", blocked, err)
					}
				}
				if export != nil {
					// Only the private decision can clear a preserved-v3 flag.
					// Keep machine quality separate and omit all journal data.
					if unitsArtifact == correctedUnits {
						row.Verified = row.Ordinal == export.verifiedOrdinal
					}
					if err := export.enc.Encode(row); err != nil {
						return 0, err
					}
				}
				units++
				continue
			}
			if profile.Evidence == groundedImageEvidence {
				blocks, err := validateGroundedImage(text)
				if err != nil || unit.Provenance.OCRUsed == nil || !*unit.Provenance.OCRUsed {
					return 0, fmt.Errorf("%s: missing grounded image evidence: %v", id, err)
				}
				evidence += blocks
				units++
				continue
			}
			if profile.Evidence != transcriptEvidence {
				return 0, fmt.Errorf("%s: no media evidence handler for profile %s", id, profile.Name)
			}
			if !unit.Provenance.Used || len(unit.Provenance.TranscriptSpans) == 0 {
				return 0, fmt.Errorf("%s: missing transcript timing", id)
			}
			var previous, covered uint64
			for _, span := range unit.Provenance.TranscriptSpans {
				if span.Start == nil || span.End == nil || span.CharStart == nil || span.CharEnd == nil || *span.End <= *span.Start || *span.Start < previous || *span.CharEnd <= *span.CharStart || *span.CharEnd > uint64(len(text)) {
					return 0, fmt.Errorf("%s: invalid transcript timestamp/span evidence", id)
				}
				if *span.CharStart < covered || strings.TrimSpace(text[covered:*span.CharStart]) != "" || !utf8.ValidString(text[*span.CharStart:*span.CharEnd]) {
					return 0, fmt.Errorf("%s: overlapping, split or untimed transcript text", id)
				}
				covered = *span.CharEnd
				previous = *span.Start
				evidence++
			}
			if strings.TrimSpace(text[covered:]) != "" {
				return 0, fmt.Errorf("%s: untimed transcript tail", id)
			}
			units++
		}
		if len(hits) < pageSize {
			break
		}
		next := hits[len(hits)-1].Sort
		if len(next) != 2 || next[0] == "" || next[1] == "" || (len(cursor) == 2 && cursor[0] == next[0] && cursor[1] == next[1]) {
			return 0, fmt.Errorf("%s: native unit traversal has no stable continuation", id)
		}
		cursor = next
	}
	if !visual && (expectedPDF != "" || len(failedPages) > 0) && attempts != expectedAttempts {
		return 0, fmt.Errorf("%s: literal OCR attempts differ from manifest", id)
	}
	if visual && expectedAttempts >= 0 && attempts != expectedAttempts {
		return 0, fmt.Errorf("%s: visual attempts differ from manifest", id)
	}
	if units != expected {
		return 0, fmt.Errorf("%s: native unit inventory differs from manifest", id)
	}
	return evidence, nil
}

// Verify the already-published transcript. The sealed window ID supplies a
// consistency check only and is never used to manufacture searchable text.
var stampedWindow = regexp.MustCompile(`^doj-[0-9]+:EFTA([0-9]{8})\.pdf:p([0-9]{7})$`)
var pageStamp = regexp.MustCompile(`\bEFTA[0-9]{8}\b`)
var literalStamp = regexp.MustCompile(`^[A-Z]{2,10}[0-9]{6,30}$`)

// Mirror pdf_evidence.attachmentLine. Legacy plain OCR can emit several
// adjacent pictures on one line. Preserve inline links, prose and cells.
const legacyAttachment = `!\[image\]\(image_[0-9]+\.png\)`

var legacyAttachmentLine = regexp.MustCompile(`(?m)^[ \t\r]*` + legacyAttachment + `([ \t\r]+` + legacyAttachment + `)*[ \t\r]*$`)

func legacyLiteral(text string) string {
	if !strings.Contains(text, "![image](image_") {
		return text
	}
	return legacyAttachmentLine.ReplaceAllString(text, "")
}

var figureMarkup = regexp.MustCompile(`(?i)</?(figure|img)\b|!\[image(:| (description:|of |[0-9]))|!\[[^\]]*\]\(`)

// Match Antfly's unverified_text_layer for pre-upgrade publications.
type nativeLayer struct {
	Complete     bool                                          `json:"extraction_complete"`
	Emitted      uint64                                        `json:"emitted_run_count"`
	Incomplete   bool                                          `json:"actual_text_incomplete"`
	Unrendered   bool                                          `json:"has_unrendered_annotations"`
	Outline      bool                                          `json:"outline_fallback"`
	Outside      uint64                                        `json:"outside_page_runs"`
	OutsideSpans uint64                                        `json:"outside_page_spans"`
	Unaligned    uint64                                        `json:"unaligned_runs"`
	Unordered    uint64                                        `json:"unsupported_ordering_runs"`
	Unpositioned uint64                                        `json:"unpositioned_spans"`
	Policy       string                                        `json:"policy"`
	Coverage     string                                        `json:"semantic_coverage"`
	HasVisual    bool                                          `json:"has_nontext_visual"`
	Invisible    uint64                                        `json:"invisible_runs"`
	Runs         uint64                                        `json:"source_run_count"`
	Glyphs       struct{ Direct, Fallback, Unresolved uint64 } `json:"glyph_mappings"`
}

// A legacy suspect layer stays flagged even if it could never have
// qualified for a fresh proof. Match pdf_corroboration.eligible for
// the narrower set allowed to clear that flag.
func (l *nativeLayer) corroboratable() bool {
	return l.unverified() && l.Complete && !l.Incomplete && !l.Unrendered && !l.Outline &&
		l.Outside == 0 && l.OutsideSpans == 0 && l.Unaligned == 0 && l.Unordered == 0 && l.Unpositioned == 0 &&
		l.Emitted == l.Runs && l.Invisible <= l.Runs && l.Glyphs.Unresolved == 0
}

func (l *nativeLayer) unverified() bool {
	return l != nil && l.Policy == "page" && l.HasVisual && l.Coverage == "partial" &&
		l.Invisible != 0 && l.Invisible >= l.Runs/2+l.Runs%2 && l.Glyphs.Fallback > l.Glyphs.Direct
}

// Both a legacy numeric merge and an explicitly suppressed merge leave
// the scan's native rows unverified. Discovery and qualification must agree.
func hasNumericLayerWarning(warning string) bool {
	for token := range strings.SplitSeq(warning, ";") {
		switch strings.TrimSpace(token) {
		case "ocr_numeric_table_hybrid", "ocr_numeric_rows_unverified":
			return true
		}
	}
	return false
}

func needsScanProof(method, quality, trigger string) bool {
	return method == "pdf_text" && quality == "accepted" && trigger == "unverified_text_layer"
}

// Match the provider pin used by PDF corroboration. The grounding and
// receipt must still agree on the entire connection-qualified name.
func pinnedScanReader(name string) bool {
	if len(name) > 512 {
		return false
	}
	if route, ok := strings.CutPrefix(name, "connections/"); ok {
		connection, model, found := strings.Cut(route, "/models/")
		if !found || connection == "" || strings.Contains(connection, "/") {
			return false
		}
		name = model
	}
	return pinnedReader(name)
}

// A successful read is not sufficient by itself. The producer compares the
// independent whole-page literal before any stamp repair or numeric merge.
// Verify its fingerprinted receipt against this page, without fetching the
// original PDF or retaining a second transcript.
func (g alternateEvidence) scanConfirmed(raw string, page int, pdf, text string) bool {
	if page <= 0 || !reviewDigest.MatchString(pdf) || strings.TrimSpace(text) == "" ||
		len(raw) > 8192 || len(g.Grounding) > 2<<20 || g.Width <= 0 || g.Height <= 0 || g.Warning != "" || g.Recovery != (recoveryReceipt{}) {
		return false
	}
	var envelope struct {
		Proof struct {
			Version, Page int
			PDF           string `json:"pdf_sha256"`
			Text          string `json:"text_sha256"`
			Reading       string `json:"reading_sha256"`
			Grounding     string `json:"grounding_sha256"`
			Reader        string
		} `json:"embedded_text_proof"`
		Disagreement bool `json:"comparison_disagreement"`
	}
	if json.Unmarshal([]byte(raw), &envelope) != nil || envelope.Disagreement {
		return false
	}
	p := envelope.Proof
	if p.Version != 1 || p.Page != page || p.PDF != pdf || p.Text != reviewHash([]byte(text)) ||
		!reviewDigest.MatchString(p.Reading) || p.Grounding != reviewHash([]byte(g.Grounding)) || !pinnedScanReader(p.Reader) {
		return false
	}
	var frame struct {
		Version, Width, Height int
		Reader                 string
		Rejected               bool `json:"rejected_visual"`
		Missing, Candidates    []struct{}
		Ambiguous              []int  `json:"ambiguous_table"`
		Recovery               string `json:"recovery_reader"`
	}
	return json.Unmarshal([]byte(g.Grounding), &frame) == nil && frame.Version == 1 &&
		frame.Width == g.Width && frame.Height == g.Height && frame.Reader == p.Reader && !frame.Rejected &&
		len(frame.Missing) == 0 && len(frame.Ambiguous) == 0 && len(frame.Candidates) == 0 && frame.Recovery == ""
}

// A completed extraction can publish a caption alongside partial OCR.
// Earlier readers also marked risky transcripts completed. Use the independent
// quality reasons for those generations. Visual-only defects do not invalidate text.
func incompleteLiteral(attempted bool, task, quality string, reasons []string) string {
	reason, _ := literalQuality(attempted, task, quality, reasons)
	return reason
}

// Only recognized warnings can be advisory or resolved by attestation.
// Invalid task state and malformed quality metadata invalidate the page.
func literalQuality(attempted bool, task, quality string, reasons []string) (string, bool) {
	if attempted && task != "completed" && task != "partial" {
		return "missing or incomplete OCR task", false
	}
	if !attempted && task != "" && task != "not_applicable" && task != "unknown" {
		return "inconsistent OCR task", false
	}
	if quality == "failed" || quality == "unresolved" {
		return "unresolved page quality", false
	}
	if quality == "needs_review" {
		// Only an explicitly visual-only flag can pass without a literal
		// decision. Keep unknown reason strings out of the public export
		// and the reviewer journal, including when a known flag comes first.
		if len(reasons) == 0 {
			return "unspecified literal review", false
		}
		first := ""
		for _, reason := range reasons {
			switch reason {
			case "invalid_visual_geometry":
				continue
			case "unverified_text_layer", "reviewed_transcript", "redaction_marker", "low_confidence", "literal_disagreement", "footer_only", "garbled_text", "table_fragment", "uncovered_text_regions", "identifier_disagreement", "identifier_unverified", "missing_contact_labels", "partial_review", "generated_figure":
				if first == "" {
					first = reason
				}
			default:
				return "unsupported literal review", false
			}
		}
		if first != "" {
			return first, true
		}
	}
	if task == "partial" {
		return "partial OCR task", true
	}
	return "", true
}

// Only the native router can record this hint, after checking the solid
// interior and isolating a footer. It says nothing about the reason for
// obscuration. Never use it to clear a failure or infer redaction.
func solidPanelHint(trigger, text string) bool {
	raw, ok := strings.CutPrefix(trigger, "too_short,panel_footer:")
	if !ok || len(raw) > 48 || !literalStamp.MatchString(strings.TrimSpace(text)) {
		return false
	}
	coords := strings.Split(raw, ":")
	if len(coords) != 4 {
		return false
	}
	var box [4]uint64
	for i, part := range coords {
		n, err := strconv.ParseUint(part, 10, 32)
		if err != nil {
			return false
		}
		box[i] = n
	}
	return box[0] == 0 && box[1] > 0 && box[2] >= 512 && box[3] >= 512 && box[1]+(box[2]+3)/4 == box[3] && box[2]*box[3] <= 4*1024*1024
}

func standaloneDescription(text string) bool {
	if !strings.Contains(text, "![") {
		return false
	}
	for len(text) > 0 {
		line := text
		text = ""
		if i := strings.IndexAny(line, "\r\n"); i >= 0 {
			line, text = line[:i], line[i+1:]
		}
		if strings.HasPrefix(strings.TrimSpace(line), "![") {
			return true
		}
	}
	return false
}

func candidateEvidence(id string, page int, text string) error {
	// Grounded readers also emit bare ![description] lines without a
	// Markdown target or an "Image" prefix. These cannot supply literal
	// evidence. Keep inline punctuation and legacy source readings intact.
	if figureMarkup.MatchString(text) || standaloneDescription(text) {
		return fmt.Errorf("%s: generated figure in literal PDF text on page %d", id, page)
	}
	parts := stampedWindow.FindStringSubmatch(id)
	if parts == nil {
		return nil
	}
	base, _ := strconv.Atoi(parts[1])
	first, _ := strconv.Atoi(parts[2])
	expected := fmt.Sprintf("EFTA%08d", base+first+page-2)
	for {
		loc := pageStamp.FindStringIndex(text)
		if loc == nil {
			break
		}
		if text[loc[0]:loc[1]] == expected {
			return nil
		}
		text = text[loc[1]:]
	}
	return fmt.Errorf("%s: expected stamp %s missing on PDF page %d", id, expected, page)
}

// Spans are UTF-8 byte offsets in the filtered description, one box per body.
type captionRegion struct {
	BBox []float64 `json:"bbox"`
	Span []int     `json:"span"`
}

func captionRegions(raw json.RawMessage, text string) ([]captionRegion, bool) {
	var wire []struct {
		BBox []*float64 `json:"bbox"`
		Span []*int     `json:"span"`
	}
	if len(raw) > 8192 || json.Unmarshal(raw, &wire) != nil || len(wire) == 0 || len(wire) > 8 {
		return nil, false
	}
	offset := 0
	regions := make([]captionRegion, len(wire))
	for i, entry := range wire {
		b, s := entry.BBox, entry.Span
		if len(b) != 4 || len(s) != 2 || b[0] == nil || b[1] == nil || b[2] == nil || b[3] == nil || s[0] == nil || s[1] == nil {
			return nil, false
		}
		r := captionRegion{BBox: []float64{*b[0], *b[1], *b[2], *b[3]}, Span: []int{*s[0], *s[1]}}
		regions[i] = r
		if i > 0 {
			if offset >= len(text) || text[offset] != '\n' {
				return nil, false
			}
			offset++
		}
		if r.Span[0] != offset || r.Span[1] <= offset || r.Span[1] > len(text) || r.BBox[0] >= r.BBox[2] || r.BBox[1] >= r.BBox[3] {
			return nil, false
		}
		offset = r.Span[1]
	}
	return regions, offset == len(text)
}
