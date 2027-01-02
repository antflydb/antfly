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
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

// A converged predecessor remains readable while a refresh is pending.
// A publication receipt proves the refresh ran. Its coverage is checked separately.
type extractionRefresh struct {
	Accepted  uint64 `json:"accepted_sequence"`
	Code      string `json:"error_code"`
	Status    string `json:"status"`
	Requested uint64 `json:"requested_generation"`
}

func (r *extractionRefresh) sameAttempt(other *extractionRefresh) bool {
	if r == nil || other == nil {
		return r == other
	}
	return *r == *other
}

func (r *extractionRefresh) rejected(generation uint64) bool {
	return r != nil && r.Status == "failed" && r.Accepted != 0 && generation != 0 &&
		r.Requested > generation && r.Requested-generation == 1 && terminalCode.MatchString(r.Code)
}

// Only diagnostics and guarded repair may examine a rejected predecessor.
// Keep the original refresh identity for the second read.
func retainedEnvelope(raw []byte) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	delete(fields, "reprocess")
	return json.Marshal(fields)
}

func (r *extractionRefresh) check(id string, generation uint64) error {
	if r == nil {
		return nil
	}
	if r.rejected(generation) {
		return fmt.Errorf("%s: extraction request %d failed (%s) before publishing generation %d. Inspect generation %d before retry or correction", id, r.Accepted, r.Code, r.Requested, generation)
	}
	if r.Status == "unverified" {
		return fmt.Errorf("%s: cannot verify extraction refresh (status=%q, requested generation=%d, current generation=%d). Save the raw baseline and verify a fresh publication before cutover", id, r.Status, r.Requested, generation)
	}
	if r.Status != "published" || r.Requested == 0 || generation < r.Requested {
		return fmt.Errorf("%s: cannot verify extraction refresh (status=%q, requested generation=%d, current generation=%d)", id, r.Status, r.Requested, generation)
	}
	return nil
}

type ocrFailure struct {
	Page    int    `json:"page_number"`
	Code    string `json:"error_code"`
	Message string `json:"error_message"`
}

// Older manifests only recorded the warning. Match the exact code and never
// copy arbitrary provider text into diagnostics.
func (f ocrFailure) code() string {
	code := f.Code
	if code == "" {
		for _, prefix := range []string{"ocr_text failed: ", "pdf_ocr failed: "} {
			if text, ok := strings.CutPrefix(f.Message, prefix); ok {
				code, _, _ = strings.Cut(text, ";")
				break
			}
		}
	}
	return code
}

func (f ocrFailure) guidance() string {
	code := f.code()
	var advice string
	// Decode only known outcomes. Provider messages can contain private data.
	_, suffix, _ := strings.Cut(f.Message, "; region_recovery=")
	outcome, _, _ := strings.Cut(suffix, ";")
	switch code {
	case "InferenceCapacityUnavailable":
		advice = "Wait for capacity and respect the retry interval before resuming"
	case "ReadModelLoadTimeout":
		advice = "Check model readiness and wait for activation before retrying"
	case "ReadRequestTimeout":
		advice = "The request deadline expired. Verify progress before retrying because execution may still be running"
	case "ReadExecutionTimeout":
		advice = "Check reader execution time and page size before retrying"
	case "OcrEvidenceRegression":
		advice = "The previous publication was retained. Compare an isolated producer against the original before switching"
	case "InvalidReadExecutionReport":
		advice = "Check reader token usage and execution counts before retrying the affected page"
	case "InvalidReadResultCount":
		advice = "Invalid reader envelope. Verify one correctly identified result per image and retry the affected record"
	case "InvalidVisualDescription":
		advice = "Inspect the original and the alternate reading before replacing rejected visual output"
	case "DocumentUnresolved":
		advice = "Inspect the source page and reader result before retrying. A larger token budget alone may leave this page unresolved"
	case "ReadOutputTruncated":
		advice = "Check execution.max_output_tokens_per_item against the reader limit. At the ceiling, inspect the page for repetition or try reviewed crops"
		switch outcome {
		case "footer_echo":
			advice = "The crop repeated the footer. Inspect the original for other text"
		case "generated_description":
			advice = "The reader described a figure. Check the caption and select a tighter text crop"
		case "missing_reference", "insufficient_band_reference", "reference_mismatch", "partial":
			advice = "Recovery could not verify the whole page against the retained text. Review the original and crop transcripts before replacing text"
		case "InferenceCapacityUnavailable", "ReadModelLoadTimeout":
			advice = "Check alternate reader readiness and retry after capacity becomes available"
		case "ReadRequestTimeout", "ReadExecutionTimeout", "Timeout":
			advice = "The alternate reader timed out. Inspect the retained text and retry the incomplete page before considering full regeneration"
		case "no_supported_layout", "unsupported_geometry":
			advice = "Inspect the page rotation and layout and select crops manually"
		case "output_limit", "ReadOutputTruncated":
			advice = "A recovery crop reached the output limit. Inspect for repetition and review smaller crops"
		case "unpinned_reader":
			advice = "Use an Antfly OCR reader for region recovery. Older servers may require an explicit revision"
		}
	case "RenderWorkerMemoryLimitExceeded", "RenderBatchAdmissionExceeded":
		advice = "Check render memory and batch size. Test a smaller pixel bound on a sample"
	case "RenderedPageOutputTooLarge":
		advice = "Check the encoded attachment limit and test model_input rendering"
	case "PdfRenderTimeout":
		advice = "Check the PDF render deadline and isolate the slow page"
	default:
		return ""
	}
	where := ""
	if f.Page > 0 {
		where = fmt.Sprintf(" on page %d", f.Page)
	}
	return fmt.Sprintf(" (%s%s). %s", code, where, advice)
}

type pageQualitySummary struct {
	Version     int `json:"version"`
	Accepted    int `json:"accepted"`
	Recovered   int `json:"recovered"`
	NeedsReview int `json:"needs_review"`
	Unresolved  int `json:"unresolved"`
	Failed      int `json:"failed"`
	Unknown     int `json:"unknown"`
}

func (q *pageQualitySummary) counts(pages int) (pageQualitySummary, error) {
	if q == nil || q.Version != 1 {
		return pageQualitySummary{Unknown: pages}, nil
	}
	left := pages
	for _, n := range []int{q.Accepted, q.Recovered, q.NeedsReview, q.Unresolved, q.Failed, q.Unknown} {
		if n < 0 || n > left {
			return pageQualitySummary{}, fmt.Errorf("invalid page quality inventory")
		}
		left -= n
	}
	result := *q
	result.Unknown += left
	return result, nil
}

// A private work list is advisory. It is never a qualification receipt.
type literalIssue struct {
	Check            string `json:"check,omitempty"`
	V1Text           string `json:"v1_text_change,omitempty"`
	Recovery         string `json:"recovery_result,omitempty"`
	Accepted         uint64 `json:"accepted_sequence,omitempty"`
	ErrorCode        string `json:"error_code,omitempty"`
	VerificationOnly bool   `json:"verification_only,omitempty"`
	V1Issue          string `json:"v1_issue,omitempty"`
	SolidPanel       bool   `json:"solid_panel,omitempty"`
	V1Labels         string `json:"v1_contact_labels,omitempty"`
	V2Labels         string `json:"v2_contact_labels,omitempty"`
	Interruption     string `json:"recovery_interruption,omitempty"`
	ID               string `json:"id"`
	Page             int    `json:"original_page,omitempty"`
	Generation       uint64 `json:"generation,omitempty"`
	Reason           string `json:"reason"`
}

// Admin verifies the entire window before offering a decision. A page with
// invalid structural evidence prevents that walk even for a valid sibling.
// Keep all findings, but don't offer unusable review links for this window.
func needsRegeneration(issues []literalIssue) bool {
	for _, i := range issues {
		switch i.Reason {
		case "invalid_literal_evidence", "invalid_photo_stamp", "invalid_literal_quality":
			return true
		}
	}
	return false
}

// A fragment keeps the locator out of initial HTTP requests and server
// logs. It selects a page for inspection, never an operation or decision.
// Leave generations as decimal strings, including values above 2^53.
func (issue literalIssue) reviewPath(units string, record corpusRecord) string {
	pipeline, ok := strings.CutPrefix(units, "document_units_")
	version, _ := record.Document["version"].(string)
	if !ok || !reviewPipeline(pipeline) || !reviewVersion.MatchString(version) || len(version) > 85 ||
		issue.Page < 1 || issue.Generation == 0 || issue.ID != record.ID || strings.TrimSpace(issue.ID) == "" || len(issue.ID) > 1024 ||
		issue.ID == "." || issue.ID == ".." || strings.ContainsAny(issue.ID, "/\\") || strings.IndexFunc(issue.ID, func(r rune) bool { return r < 32 }) >= 0 || strings.ContainsRune(issue.ID, '\uFFFD') {
		return ""
	}
	return "/#review?" + url.Values{"pipeline": {pipeline}, "id": {issue.ID}, "page": {fmt.Sprint(issue.Page)}, "version": {version}, "generation": {fmt.Sprint(issue.Generation)}}.Encode()
}

// Count original pages within a sealed source window, never reason
// strings. A failed page can also disagree with both frozen transcripts.
// No corpus-wide map or transcript retention is needed.
type reviewQueueCounts struct {
	NewFailures int `json:"new_ocr_failures"`
	Evidence    int `json:"v1_evidence_issues"`
	Affected    int `json:"v1_affected_pages"`
	Pages       int `json:"pages"`
	Failed      int `json:"failed_ocr_pages"`
	Blocked     int `json:"waiting_for_sibling_repair_pages"`
}

func (c *reviewQueueCounts) addWindow(window []literalIssue) {
	if len(window) == 0 {
		return
	}
	type flags struct{ failed, fresh, evidence, verificationOnly bool }
	pages := make(map[int]flags, len(window))
	for _, issue := range window {
		if issue.Page > 0 {
			p := pages[issue.Page]
			p.failed = p.failed || issue.Reason == "failed_ocr"
			p.verificationOnly = p.verificationOnly || issue.VerificationOnly
			switch issue.V1Issue {
			case "new_ocr_failure":
				p.fresh = true
			case "literal_regression", "literal_comparison_unsupported":
				p.evidence = true
			}
			pages[issue.Page] = p
		}
	}
	failures, waiting := 0, 0
	for _, p := range pages {
		if p.fresh {
			c.NewFailures++
		}
		if p.evidence {
			c.Evidence++
		}
		if p.evidence || p.fresh {
			c.Affected++
		}
		if p.failed {
			failures++
		} else if !p.verificationOnly {
			waiting++
		}
	}
	c.Pages += len(pages)
	c.Failed += failures
	if failures != 0 {
		c.Blocked += waiting
	}
}

type extractionQualification struct {
	queueCounts         reviewQueueCounts
	RedactedPages       int                `json:"reviewer_redacted_pages,omitempty"`
	ConfirmedPages      int                `json:"reviewer_confirmed_pages,omitempty"`
	ObscuredPages       int                `json:"reviewer_obscured_pages,omitempty"`
	RepairedFailures    int                `json:"reviewer_transcribed_failures,omitempty"`
	SolidPanelFailures  int                `json:"failed_solid_panel_candidates,omitempty"`
	PendingVerification int                `json:"pending_literal_verification_pages,omitempty"`
	ReviewIssues        int                `json:"review_issues,omitempty"`
	Baseline            string             `json:"baseline_units,omitempty"`
	SecondaryCompared   int                `json:"v2_compared_pages,omitempty"`
	Compared            int                `json:"compared_pages,omitempty"`
	AdvisoryPages       int                `json:"advisory_literal_pages,omitempty"`
	AIVerifiedPages     int                `json:"ai_verified_literal_pages,omitempty"`
	VerifiedPages       int                `json:"verified_literal_pages,omitempty"`
	BaselineFailures    int                `json:"baseline_failed_pages,omitempty"`
	RetainedFailures    int                `json:"still_failed_pages,omitempty"`
	CaptionedPages      int                `json:"captioned_pages,omitempty"`
	AbstainedPages      int                `json:"abstained_pages,omitempty"`
	SkippedPages        int                `json:"skipped_pages,omitempty"`
	Unverified          int                `json:"unverified_records,omitempty"`
	Checked             int                `json:"checked_records,omitempty"`
	Quality             pageQualitySummary `json:"page_quality"`
	ReviewRecords       int                `json:"needs_review_records"`
	UnknownRecords      int                `json:"unknown_quality_records"`
	PendingRecords      int                `json:"pending_records"`
	UnitsArtifact       string             `json:"units_artifact"`
	PublicationSHA256   string             `json:"publication_sha256"`
	Profile             string             `json:"profile"`
	At                  string             `json:"at"`
	Complete            bool               `json:"complete"`
	Records             int                `json:"records"`
	Pages               int                `json:"pages"`
	Units               int                `json:"units"`
	AudioRecords        int                `json:"audio_records"`
	ImageRecords        int                `json:"image_records"`
	GroundedBlocks      int                `json:"grounded_blocks"`
	TranscriptSegments  int                `json:"transcript_segments"`
	OCRAttempted        int                `json:"ocr_attempted"`
	OCRFailed           int                `json:"ocr_failed"`
	IncompleteUnits     int                `json:"incomplete_units"`
	Concurrency         int                `json:"concurrency"`
	Seconds             float64            `json:"seconds"`
}

// Index readiness and successful document extraction are separate milestones.
// Validate the sealed source inventory, not just a sample or serving status.
func qualifyCmd(args []string) error {
	f := flag.NewFlagSet("qualify", flag.ContinueOnError)
	state := f.String("state", "./grepstein-corpus", "Published corpus state")
	endpoint := f.String("url", DefaultAntflyURL, "Antfly API")
	table := f.String("table", "", "Required with --pipeline. Corpus table")
	suffix := f.String("pipeline", "", "Candidate suffix, e.g. v2 (empty selects the original pipeline)")
	compare := f.String("compare-to", "", "Compare candidate PDF text and cells against a frozen pipeline suffix, e.g. v1")
	coverage := f.String("coverage", "complete", "Review queue policy (complete or available). Available checks v3_preserved against serving v1")
	queue := f.String("review-queue", "", "Write private diagnostic JSONL and continue over blocked pages. Requires --compare-to")
	output := f.String("output", "", "Save the extraction qualification receipt, including failures")
	concurrency := f.Int("concurrency", 4, "Maximum concurrent document verification requests (1-32)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if *concurrency < 1 || *concurrency > 32 {
		return fmt.Errorf("concurrency must be between 1 and 32")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	unlock, err := corpusLock(*state)
	if err != nil {
		return err
	}
	defer unlock()
	pipeline, err := publicationPipeline(*endpoint, table, *suffix, *state)
	if err != nil {
		return err
	}
	var baseline corpusPipeline
	if *compare != "" {
		baseline, err = selectPipeline(*compare)
		if err != nil || pipeline == originalPipeline || baseline == pipeline || pipeline.visual() || baseline.visual() {
			return fmt.Errorf("--compare-to requires two distinct literal PDF pipelines")
		}
	}
	available := *coverage == "available"
	if *coverage != "complete" && (!available || *queue == "" || pipeline.units != correctedUnits || baseline.units != corpusUnits) {
		return fmt.Errorf("available requires --review-queue with --pipeline v3_preserved --compare-to v1")
	}
	var issues *json.Encoder
	var queueFile *os.File
	if *queue != "" {
		if *compare == "" || *output != "" {
			return fmt.Errorf("--review-queue requires --compare-to and cannot issue an --output receipt")
		}
		file, e := os.OpenFile(*queue, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if e != nil {
			return e
		}
		queueFile = file
		issues = json.NewEncoder(file)
	}
	q, err := scanPublication(ctx, &http.Client{Timeout: time.Minute}, strings.TrimRight(*endpoint, "/")+"/tables/"+url.PathEscape(*table), *state, *concurrency, pipeline, issues == nil, false, available, baseline.units, issues)
	if issues != nil {
		if err == nil {
			end := map[string]any{"end": true, "coverage": *coverage, "advisory_pages": q.AdvisoryPages, "publication_sha256": q.PublicationSHA256, "issues": q.ReviewIssues, "candidate": pipeline.units, "baseline": q.Baseline, "review": q.queueCounts, "unverified_records": q.Unverified}
			if pipeline.units == correctedUnits {
				end["secondary_baseline"] = secondaryUnits
				end["verified_literal_pages"] = q.VerifiedPages
				end["ai_verified_literal_pages"] = q.AIVerifiedPages
			}
			err = issues.Encode(end)
		}
		if closeErr := queueFile.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return err
		}
		if q.ReviewIssues != 0 {
			return fmt.Errorf("%d unresolved issues across %d pages and %d unverified records, see %s", q.ReviewIssues, q.queueCounts.Pages, q.Unverified, *queue)
		}
		return nil
	}
	if *output != "" {
		if writeErr := atomicCorpusJSON(*output, q); writeErr != nil {
			return writeErr
		}
	}
	if err != nil {
		return err
	}
	return printCorpusJSON(q)
}

func qualifyCorpus(client *http.Client, tableURL, state string) (extractionQualification, error) {
	return qualifyCorpusWithConcurrency(context.Background(), client, tableURL, state, 4)
}

func qualifyCorpusWithConcurrency(ctx context.Context, client *http.Client, tableURL, state string, concurrency int) (q extractionQualification, resultErr error) {
	return qualifyPipeline(ctx, client, tableURL, state, concurrency, originalPipeline, true)
}
func qualifyPipeline(ctx context.Context, client *http.Client, tableURL, state string, concurrency int, pipeline corpusPipeline, checkIndexes bool) (q extractionQualification, resultErr error) {
	return inspectPipeline(ctx, client, tableURL, state, concurrency, pipeline, checkIndexes, false)
}
func inspectPipeline(ctx context.Context, client *http.Client, tableURL, state string, concurrency int, pipeline corpusPipeline, checkIndexes, audit bool) (q extractionQualification, resultErr error) {
	return inspectPublication(ctx, client, tableURL, state, concurrency, pipeline, checkIndexes, audit, false, "")
}
func inspectPublication(ctx context.Context, client *http.Client, tableURL, state string, concurrency int, pipeline corpusPipeline, checkIndexes, audit bool, available bool, baseline string) (q extractionQualification, resultErr error) {
	return scanPublication(ctx, client, tableURL, state, concurrency, pipeline, checkIndexes, audit, available, baseline, nil)
}

// All workers and both journal scans share one credential. Continuing after
// a 401 cannot verify more records and can lock out the operator. A 403 may
// be record-specific, so leave it on the normal diagnostic path.
func qualificationUnauthorized(err error) bool {
	if err == nil {
		return false
	}
	var response *corpusHTTPError
	return errors.As(err, &response) && response.StatusCode == http.StatusUnauthorized
}

func scanPublication(ctx context.Context, client *http.Client, tableURL, state string, concurrency int, pipeline corpusPipeline, checkIndexes, audit bool, available bool, baseline string, queue *json.Encoder) (q extractionQualification, resultErr error) {
	started := time.Now()
	if pipeline.units == correctedUnits {
		if baseline != "" && baseline != corpusUnits && baseline != secondaryUnits {
			return q, fmt.Errorf("v3_preserved compares v1 and v2")
		}
		if available && baseline == secondaryUnits {
			return q, errors.New("available v3_preserved coverage requires v1 as the serving baseline")
		}
		baseline = corpusUnits
	}
	q = extractionQualification{Baseline: baseline, UnitsArtifact: pipeline.units, At: started.UTC().Format(time.RFC3339), Concurrency: concurrency}
	defer func() {
		q.Seconds = time.Since(started).Seconds()
		if qualificationUnauthorized(resultErr) {
			resultErr = errors.New("qualification stopped on HTTP 401. Refresh the Antfly credential and rerun the scan. Discard any incomplete review queue")
		}
	}()
	if concurrency < 1 || concurrency > 32 {
		return q, fmt.Errorf("concurrency must be between 1 and 32")
	}

	if err := validatePublication(state); err != nil {
		return q, err
	}
	var cfg corpusConfig
	if err := readCorpusJSON(filepath.Join(state, "sources.json"), &cfg); err != nil {
		return q, fmt.Errorf("read saved processing profile: %w", err)
	}
	profile, err := processingProfile(cfg.Profile)
	if err != nil {
		return q, err
	}
	if pipeline != originalPipeline && profile.Evidence != pdfPageEvidence {
		return q, fmt.Errorf("versioned pipeline requires a PDF publication")
	}
	q.Profile = profile.Name
	if pipeline.visual() {
		q.Profile = "captions"
	}
	var publication struct {
		SHA256 string `json:"sha256"`
	}
	if err := readCorpusJSON(filepath.Join(state, "publication.json"), &publication); err != nil {
		return q, err
	}
	q.PublicationSHA256 = publication.SHA256
	// Both public grep streams must be ready. Chunk completion alone does not
	// establish that the extraction-unit index has published its new revision.
	if checkIndexes {
		for index, artifact := range map[string]string{pipeline.text: pipeline.chunks, pipeline.pages: pipeline.units} {
			raw, err := qualificationGet(ctx, client, tableURL+"/indexes/"+index)
			if err != nil {
				return q, err
			}
			if pipeline != originalPipeline && !pipelineTextIndex(raw, artifact) {
				return q, fmt.Errorf("unexpected source for %s", index)
			}
			ready, err := indexReady(raw, available)
			if err != nil {
				return q, err
			}
			if !ready {
				return q, fmt.Errorf("index %s is not complete and queryable", index)
			}
		}
	}
	var heads *reviewHeads
	if pipeline.units == correctedUnits {
		var err error
		heads, err = scanReviewHeads(ctx, client, tableURL, true)
		if err != nil {
			return q, err
		}
	}
	file, err := os.Open(filepath.Join(state, "published.ndjson"))
	if err != nil {
		return q, err
	}
	defer file.Close()
	// Bound both retained document metadata and in-flight HTTP work. The
	// seal is streamed. Collect independent v3 blockers across the entire
	// corpus. Cancellation or loss of the source inventory invalidates the scan.
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	group, workerCtx := errgroup.WithContext(workCtx)
	group.SetLimit(concurrency)
	var counts sync.Mutex
	collect := pipeline.units == correctedUnits && !audit
	var firstBlocked error
	var scanErr error
	seal := sha256.New()
	reader := bufio.NewReader(io.TeeReader(file, seal))
	for workerCtx.Err() == nil {
		var record corpusRecord
		_, err := readCorpusLine(reader, &record)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			scanErr = err
			cancel()
			break
		}
		group.Go(func() error {
			if err := workerCtx.Err(); err != nil {
				return err
			}
			var window []literalIssue
			var issues *[]literalIssue
			if queue != nil || collect {
				issues = &window
			}
			result, err := scanRecordWithHeads(workerCtx, client, tableURL, record, profile, pipeline.units, nil, available, baseline, issues, heads)
			if qualificationUnauthorized(err) {
				return err // errgroup cancels the other in-flight reads.
			}
			counts.Lock()
			if queue != nil || collect {
				if err != nil {
					if workerCtx.Err() != nil {
						counts.Unlock()
						return workerCtx.Err()
					}
					if firstBlocked == nil {
						firstBlocked = err
					}
					// A changed window invalidates every observation made in it.
					// Never include provider errors or unbound transcript text.
					window = []literalIssue{{ID: record.ID, Reason: "unverified_record"}}
					result = extractionQualification{}
					q.Unverified++
					err = nil
				}
				q.queueCounts.addWindow(window)
				canOpen := queue != nil && !needsRegeneration(window)
				for _, issue := range window {
					if queue != nil {
						entry := struct {
							literalIssue
							Path string `json:"review_path,omitempty"`
						}{literalIssue: issue}
						if canOpen {
							entry.Path = issue.reviewPath(pipeline.units, record)
						}
						if e := queue.Encode(entry); e != nil {
							counts.Unlock()
							return e
						}
					} else if firstBlocked == nil {
						if issue.Page == 0 {
							firstBlocked = fmt.Errorf("%s: %s (%s)", issue.ID, issue.Reason, issue.ErrorCode)
						} else {
							firstBlocked = fmt.Errorf("%s: page %d (%s)", issue.ID, issue.Page, issue.Reason)
						}
					}
					q.ReviewIssues++
				}
			}
			q.Checked++
			if audit && err != nil {
				q.Unverified++
				err = nil
			}
			q.Compared += result.Compared
			q.SecondaryCompared += result.SecondaryCompared
			q.VerifiedPages += result.VerifiedPages
			q.AIVerifiedPages += result.AIVerifiedPages
			q.AdvisoryPages += result.AdvisoryPages
			q.RedactedPages += result.RedactedPages
			q.ObscuredPages += result.ObscuredPages
			q.ConfirmedPages += result.ConfirmedPages
			q.RepairedFailures += result.RepairedFailures
			q.SolidPanelFailures += result.SolidPanelFailures
			q.PendingVerification += result.PendingVerification
			q.BaselineFailures += result.BaselineFailures
			q.RetainedFailures += result.RetainedFailures
			q.Records += result.Records
			q.Pages += result.Pages
			q.CaptionedPages += result.CaptionedPages
			q.AbstainedPages += result.AbstainedPages
			q.SkippedPages += result.SkippedPages
			q.Units += result.Units
			q.AudioRecords += result.AudioRecords
			q.ImageRecords += result.ImageRecords
			q.GroundedBlocks += result.GroundedBlocks
			q.TranscriptSegments += result.TranscriptSegments
			q.OCRAttempted += result.OCRAttempted
			q.OCRFailed += result.OCRFailed
			q.IncompleteUnits += result.IncompleteUnits
			q.Quality.Version = 1
			q.Quality.Accepted += result.Quality.Accepted
			q.Quality.Recovered += result.Quality.Recovered
			q.Quality.NeedsReview += result.Quality.NeedsReview
			q.Quality.Unresolved += result.Quality.Unresolved
			q.Quality.Failed += result.Quality.Failed
			q.Quality.Unknown += result.Quality.Unknown
			q.ReviewRecords += result.ReviewRecords
			q.UnknownRecords += result.UnknownRecords
			q.PendingRecords += result.PendingRecords
			counts.Unlock()
			return err
		})
	}
	err = group.Wait()
	if scanErr != nil {
		return q, scanErr
	}
	if err != nil {
		return q, err
	}
	if err := ctx.Err(); err != nil {
		return q, err
	}
	if fmt.Sprintf("%x", seal.Sum(nil)) != publication.SHA256 {
		return q, fmt.Errorf("publication changed during qualification")
	}
	if q.Checked == 0 {
		return q, fmt.Errorf("empty extraction inventory")
	}
	if err := heads.recheck(ctx, client, tableURL); err != nil {
		return q, err
	}
	if queue == nil && firstBlocked != nil {
		coverage := "complete"
		if available {
			coverage = "available"
		}
		return q, fmt.Errorf("%d unresolved issues across %d pages and %d unverified records. Run qualify --coverage %s --pipeline v3_preserved --compare-to v1 --review-queue <new-file> for details. First blocker: %w", q.ReviewIssues, q.queueCounts.Pages, q.Unverified, coverage, firstBlocked)
	}
	q.Complete = queue == nil && q.Unverified == 0 && q.IncompleteUnits == 0
	return q, nil
}

// Each worker proves both the current source and its native extraction evidence.
func qualifyCorpusRecord(ctx context.Context, client *http.Client, tableURL string, record corpusRecord, profile corpusProfile, unitsArtifact string) (q extractionQualification, resultErr error) {
	return qualifyRecordExport(ctx, client, tableURL, record, profile, unitsArtifact, nil)
}
func qualifyRecordExport(ctx context.Context, client *http.Client, tableURL string, record corpusRecord, profile corpusProfile, unitsArtifact string, export *recordExport) (q extractionQualification, resultErr error) {
	return inspectRecord(ctx, client, tableURL, record, profile, unitsArtifact, export, false, "")
}
func inspectRecord(ctx context.Context, client *http.Client, tableURL string, record corpusRecord, profile corpusProfile, unitsArtifact string, export *recordExport, available bool, baseline string) (q extractionQualification, resultErr error) {
	return scanRecord(ctx, client, tableURL, record, profile, unitsArtifact, export, available, baseline, nil)
}

func scanRecord(ctx context.Context, client *http.Client, tableURL string, record corpusRecord, profile corpusProfile, unitsArtifact string, export *recordExport, available bool, baseline string, issues *[]literalIssue) (q extractionQualification, resultErr error) {
	return scanRecordWithHeads(ctx, client, tableURL, record, profile, unitsArtifact, export, available, baseline, issues, nil)
}

func scanRecordWithHeads(ctx context.Context, client *http.Client, tableURL string, record corpusRecord, profile corpusProfile, unitsArtifact string, export *recordExport, available bool, baseline string, issues *[]literalIssue, heads *reviewHeads) (q extractionQualification, resultErr error) {
	source, _ := record.Document["url"].(string)
	version, _ := record.Document["version"].(string)
	uri, parseErr := url.Parse(source)
	if parseErr != nil || !validProcessingLocator(uri) {
		return q, fmt.Errorf("%s: qualification requires a generation-pinned native GCS source", record.ID)
	}
	mime, _ := record.Document["mime_type"].(string)
	if mime == "" && profile.Evidence == pdfPageEvidence {
		mime = "application/pdf"
	}
	if !profile.accepts(mime) {
		return q, fmt.Errorf("%s: MIME %q is unsupported by saved profile %s", record.ID, mime, profile.Name)
	}
	hash := strings.TrimSuffix(path.Base(uri.Path), path.Ext(uri.Path))
	if version != hash+":"+uri.Query().Get("generation") {
		return q, fmt.Errorf("%s: source version does not match the immutable locator", record.ID)
	}
	meta, ok := record.Document["metadata"].(map[string]any)
	if !ok {
		return q, fmt.Errorf("%s: missing source metadata", record.ID)
	}
	first, okFirst := corpusMetadataNumber(meta["page_start"])
	last, okLast := corpusMetadataNumber(meta["page_end"])
	if profile.Evidence == pdfPageEvidence && (!okFirst || !okLast || first < 1 || last < first || first != float64(int(first)) || last != float64(int(last))) {
		return q, fmt.Errorf("%s: invalid PDF page inventory", record.ID)
	}
	sourceURL := tableURL + "/documents/" + url.PathEscape(record.ID) + "?fields=url,version"
	visual := strings.HasPrefix(unitsArtifact, "document_units_captions_")
	if visual && export != nil {
		export.first = int(first)
		sourceURL += ",metadata.page_start,metadata.page_end"
	}
	checkDecisions := unitsArtifact == correctedUnits
	availableV1 := available && checkDecisions && (baseline == "" || baseline == corpusUnits)
	validWindow := func(doc map[string]any) bool {
		if unitsArtifact != correctedUnits && (!visual || export == nil) {
			return true
		}
		m := object(doc["metadata"])
		a, _ := corpusMetadataNumber(m["page_start"])
		b, _ := corpusMetadataNumber(m["page_end"])
		if checkDecisions {
			// The sparse journal path can skip the point read that checks
			// reviewSource.window. Keep the same source guards on both reads.
			total, ok := corpusMetadataNumber(m["original_pages"])
			if !ok || total != float64(int(total)) || last > total || last-first >= 100 || doc["mime_type"] != "application/pdf" || !reviewVersion.MatchString(version) {
				return false
			}
			if expected, ok := corpusMetadataNumber(meta["original_pages"]); ok && expected != total {
				return false
			}
		}
		return a == first && b == last
	}
	checkReviews := export != nil && profile.Evidence == pdfPageEvidence && !visual
	if checkReviews || checkDecisions {
		sourceURL += ",metadata.page_start,metadata.page_end,ocr_reviews.v" + reviewHash([]byte(version))
	}
	if checkDecisions {
		sourceURL += ",mime_type,metadata.original_pages"
	}
	current, err := qualificationGet(ctx, client, sourceURL)
	if err != nil {
		return q, fmt.Errorf("%s: %w", record.ID, err)
	}
	var doc map[string]any
	if err = json.Unmarshal(current, &doc); err != nil {
		return q, err
	}
	if nested, ok := doc["_source"].(map[string]any); ok {
		doc = nested
	}
	if !validWindow(doc) || doc["url"] != source || doc["version"] != version {
		return q, fmt.Errorf("%s: current source differs from the sealed publication", record.ID)
	}
	if checkReviews {
		export.first = int(first)
		export.corrections, err = publishedCorrections(doc, version, int(first), int(last))
		if err != nil {
			return q, err
		}
	}
	raw, err := qualificationGet(ctx, client, tableURL+"/documents/"+url.PathEscape(record.ID)+"/artifacts/"+unitsArtifact+"?detail=raw")
	if err != nil {
		return q, fmt.Errorf("%s: %w", record.ID, err)
	}
	var artifact struct {
		Refresh    *extractionRefresh `json:"reprocess"`
		Source     string             `json:"source_url"`
		Generation uint64             `json:"generation"`
		Units      *int               `json:"unit_count"`
		Route      string             `json:"route_type"`
		Merge      string             `json:"merge_status"`
		LastError  string             `json:"last_error_code"`
		Manifest   string             `json:"manifest_json"`
	}
	if err = json.Unmarshal(raw, &artifact); err != nil {
		return q, err
	}
	if artifact.Refresh != nil && artifact.Refresh.Status == "pending" {
		q.PendingRecords = 1
	}
	rejected := issues != nil && unitsArtifact == correctedUnits && artifact.Refresh.rejected(artifact.Generation)
	if rejected {
		raw, err = retainedEnvelope(raw)
		if err != nil {
			return q, err
		}
		*issues = append(*issues, literalIssue{ID: record.ID, Generation: artifact.Generation, Reason: "refresh_failed", ErrorCode: artifact.Refresh.Code, Accepted: artifact.Refresh.Accepted})
	} else if err := artifact.Refresh.check(record.ID, artifact.Generation); err != nil {
		return q, err
	}
	if artifact.Merge == "failed" {
		hint := (ocrFailure{Code: artifact.LastError}).guidance()
		if hint == "" && artifact.LastError != "" {
			hint = fmt.Sprintf(" (error=%q)", artifact.LastError)
		}
		return q, fmt.Errorf("%s: extraction generation %d failed%s", record.ID, artifact.Generation, hint)
	}
	if artifact.Source != source || artifact.Generation == 0 || artifact.Units == nil || *artifact.Units < 1 || (profile.Evidence == pdfPageEvidence && *artifact.Units != int(last-first+1)) {
		return q, fmt.Errorf("%s: artifact source/generation/unit inventory is incomplete or changed", record.ID)
	}
	// The summary API defaults absent OCR counters to zero. Only the raw
	// manifest can distinguish known zero coverage from missing evidence.
	var coverage struct {
		Quality             *pageQualitySummary `json:"quality_counts"`
		Failures            []ocrFailure        `json:"ocr_failure_details"`
		Attempted           *int                `json:"ocr_attempted_count"`
		Failed              *int                `json:"ocr_failed_count"`
		Incomplete          *int                `json:"incomplete_unit_count"`
		RetryableIncomplete *int                `json:"retryable_incomplete_unit_count"`
	}
	if err = json.Unmarshal([]byte(artifact.Manifest), &coverage); err != nil {
		return q, fmt.Errorf("%s: missing or invalid extraction manifest: %w", record.ID, err)
	}
	if coverage.Attempted == nil || coverage.Failed == nil || *coverage.Attempted < 0 || *coverage.Failed < 0 || *coverage.Failed > *coverage.Attempted {
		return q, fmt.Errorf("%s: OCR coverage is unknown or invalid", record.ID)
	}
	if profile.Evidence == pdfPageEvidence {
		q.Quality, err = coverage.Quality.counts(*artifact.Units)
		if err != nil {
			return q, err
		}
		if q.Quality.NeedsReview > 0 {
			q.ReviewRecords = 1
		}
		if q.Quality.Unknown > 0 {
			q.UnknownRecords = 1
		}
	}
	q.OCRAttempted += *coverage.Attempted
	q.OCRFailed += *coverage.Failed
	if coverage.Incomplete == nil || coverage.RetryableIncomplete == nil || *coverage.Incomplete < 0 || *coverage.Incomplete > *artifact.Units || *coverage.RetryableIncomplete < 0 || *coverage.RetryableIncomplete > *coverage.Incomplete {
		return q, fmt.Errorf("%s: extraction completion coverage is unknown or invalid", record.ID)
	}
	q.IncompleteUnits += *coverage.Incomplete
	// A private v3 work list can show failed pages and their siblings
	// together. Validate the same terminal, exhaustive failure inventory
	// as partial coverage, but never issue a receipt or allow verification
	// of a failed reading.
	diagnostic := issues != nil && unitsArtifact == correctedUnits && profile.Evidence == pdfPageEvidence && export == nil
	if *coverage.Failed != 0 && !available && !diagnostic {
		var hint string
		for _, failure := range coverage.Failures {
			if hint = failure.guidance(); hint != "" {
				break
			}
		}
		return q, fmt.Errorf("%s: generation %d has %d OCR failures%s", record.ID, artifact.Generation, *coverage.Failed, hint)
	}
	if *coverage.Incomplete != 0 && !available && !diagnostic {
		return q, fmt.Errorf("%s: %d extraction units remain incomplete", record.ID, *coverage.Incomplete)
	}
	if artifact.Route != profile.Route || artifact.Merge != "converged" || artifact.LastError != "" {
		return q, fmt.Errorf("%s: extraction is failed, incomplete or unsupported (route=%q, merge=%q, error=%q)", record.ID, artifact.Route, artifact.Merge, artifact.LastError)
	}
	var failedPages []int
	if available && (unitsArtifact == corpusUnits || visual || profile.Evidence != pdfPageEvidence || export != nil) {
		return q, fmt.Errorf("available coverage requires a literal PDF candidate")
	}
	if unitsArtifact != corpusUnits {
		record.unitsArtifact = unitsArtifact
		if err = validatePDFCoverage(raw, record, available || diagnostic, &failedPages); err != nil {
			return q, err
		}
	}

	if profile.Evidence == groundedImageEvidence && (*artifact.Units != 1 || *coverage.Attempted != 1) {
		return q, fmt.Errorf("%s: image requires exactly one completed native reader unit", record.ID)
	}
	if export != nil {
		export.generation = artifact.Generation
		// A resumed export must still refer to the current accepted generation.
		if visual && export.cached == artifact.Generation {
			export.reused = true
			return q, nil
		}
	}
	var visit literalVisitor
	var comparisons comparisonSet
	var panelFailures, pendingVerification, firstIssue int
	if diagnostic {
		firstIssue = len(*issues)
	}
	if baseline != "" || unitsArtifact == correctedUnits {
		var report *failureReport
		if diagnostic {
			report = &failureReport{pages: failedPages, add: func(n int, issue literalIssue) {
				if issue.SolidPanel {
					panelFailures++
				}
				issue.ID, issue.Page, issue.Generation = record.ID, int(first)+n-1, artifact.Generation
				*issues = append(*issues, issue)
			}}
		}
		comparisons, err = loadComparisons(ctx, ctx, client, tableURL, record, profile, baseline, raw, report, availableV1)
		if err != nil {
			return q, err
		}
		comparisons.checkDecisions = checkDecisions
		reference := comparisons.primary
		if comparisons.secondary == nil {
			visit = func(n int, text string, _ literalOrigin) error { return reference.compare(n, text) }
			if issues != nil {
				visit = func(n int, text string, _ literalOrigin) error {
					if err := reference.compare(n, text); err != nil {
						*issues = append(*issues, literalIssue{ID: record.ID, Page: int(first) + n - 1, Generation: artifact.Generation, Reason: comparisonReason(err)})
					}
					return nil
				}
			}
		}
		q.BaselineFailures = reference.failures
		q.RetainedFailures = len(failedPages)
	}
	receipts := verificationChecks{heads: heads, checkDecisions: checkDecisions, export: export}
	if checkDecisions {
		receipts.fragments, err = reviewProjections(doc, version, int(first), int(last))
		if err != nil {
			return q, err
		}
	}
	var review literalReview
	if (export == nil || unitsArtifact == correctedUnits) && profile.Evidence == pdfPageEvidence && reviewPipeline(strings.TrimPrefix(unitsArtifact, "document_units_")) && strings.HasPrefix(unitsArtifact, "document_units_") {
		review = func(n int, text, reason string, proof reviewProof) error {
			return receipts.check(ctx, client, tableURL, record.ID, version, raw, int(first), int(last), n, text, reason, proof)
		}
	}
	if issues != nil {
		check := review
		review = func(n int, text, reason string, proof reviewProof) error {
			var checkErr error
			if check != nil {
				checkErr = check(n, text, reason, proof)
				if qualificationUnauthorized(checkErr) {
					return checkErr
				}
			}
			if check == nil || checkErr != nil {
				pendingVerification++
				if reason == "" {
					reason = "review_state"
				}
				issue := literalIssue{ID: record.ID, Page: int(first) + n - 1, Generation: artifact.Generation, Reason: reason}
				if proof.Change != "" {
					issue.V1Issue = proof.primaryIssue
					issue.Check = proofHint(comparisons.primary.pages[n-1], text, "")
					issue.V1Labels = comparisons.primary.contactHint(n, text)
					issue.V2Labels = comparisons.secondary.contactHint(n, text)
					if reason != proof.Change {
						issue.Reason = proof.Change
						*issues = append(*issues, issue)
						issue = literalIssue{ID: record.ID, Page: issue.Page, Generation: artifact.Generation, Reason: reason}
					}
				}
				issue.Interruption = proof.Interruption
				*issues = append(*issues, issue)
			}
			return nil
		}
	}
	segments, err := walkLiteralPages(ctx, client, tableURL, record.ID, source, *artifact.Units, profile, unitsArtifact, export, q.OCRAttempted, true, failedPages, nil, review, visit, comparisons)
	if err != nil {
		return q, err
	}
	if comparisons.primary != nil {
		if err := comparisons.verify(ctx, client); err != nil {
			return q, err
		}
		// Mark only after every failed page and both references were checked.
		if diagnostic && !rejected && comparisons.report.canVerifySibling && !needsRegeneration((*issues)[firstIssue:]) {
			for i := firstIssue; i < len(*issues); i++ {
				issue := &(*issues)[i]
				issue.VerificationOnly = !comparisons.report.includes(issue.Page - int(first) + 1)
			}
		}
		q.Compared = *artifact.Units
		if comparisons.secondary != nil {
			q.SecondaryCompared = q.Compared
		}
	}
	// The unit cursor is retained, but it must also describe the current
	// artifact generation rather than an accepted predecessor.
	latest, err := qualificationGet(ctx, client, tableURL+"/documents/"+url.PathEscape(record.ID)+"/artifacts/"+unitsArtifact+"?detail=raw")
	if err != nil {
		return q, err
	}
	var after struct {
		Manifest   string             `json:"manifest_json"`
		Units      *int               `json:"unit_count"`
		Refresh    *extractionRefresh `json:"reprocess"`
		Generation uint64             `json:"generation"`
		Source     string             `json:"source_url"`
		Merge      string             `json:"merge_status"`
		LastError  string             `json:"last_error_code"`
	}
	if err := json.Unmarshal(latest, &after); err != nil {
		return q, err
	}
	if !artifact.Refresh.sameAttempt(after.Refresh) {
		return q, fmt.Errorf("%s: refresh changed during qualification", record.ID)
	}
	if err := after.Refresh.check(record.ID, after.Generation); !rejected && err != nil {
		return q, err
	}
	if after.Units == nil || *after.Units != *artifact.Units || after.Manifest != artifact.Manifest || after.Generation != artifact.Generation || after.Source != source || after.Merge != "converged" || after.LastError != "" {
		return q, fmt.Errorf("%s: native extraction changed during qualification", record.ID)
	}
	current, err = qualificationGet(ctx, client, sourceURL)
	if err != nil {
		return q, err
	}
	var finalDoc map[string]any
	if err := json.Unmarshal(current, &finalDoc); err != nil {
		return q, err
	}
	if nested, ok := finalDoc["_source"].(map[string]any); ok {
		finalDoc = nested
	}
	if !validWindow(finalDoc) || finalDoc["url"] != source || finalDoc["version"] != version {
		return q, fmt.Errorf("%s: source changed during native unit qualification", record.ID)
	}
	if checkDecisions {
		final, err := reviewProjections(finalDoc, version, int(first), int(last))
		if err != nil || !reflect.DeepEqual(receipts.fragments, final) {
			return q, fmt.Errorf("%s: published review changed during qualification", record.ID)
		}
	}
	if err := receipts.recheck(ctx, client); err != nil {
		return q, err
	}
	q.VerifiedPages = receipts.pages
	q.AIVerifiedPages = receipts.aiPages
	q.AdvisoryPages = receipts.advisory
	q.PendingVerification, q.SolidPanelFailures = pendingVerification, panelFailures
	q.ConfirmedPages = receipts.confirmed
	q.RedactedPages, q.ObscuredPages, q.RepairedFailures = receipts.redacted, receipts.obscured, receipts.corrected
	if checkReviews {
		latest, err := publishedCorrections(finalDoc, version, int(first), int(last))
		if err != nil {
			return q, err
		}
		if !maps.Equal(export.corrections, latest) {
			return q, fmt.Errorf("%s: published reviews changed during export", record.ID)
		}
	}
	if profile.Evidence == pdfPageEvidence {
		q.Pages = *artifact.Units
		if visual {
			q.CaptionedPages = segments
			q.AbstainedPages = q.OCRAttempted - segments
			q.SkippedPages = q.Pages - q.OCRAttempted
			if q.SkippedPages < 0 || q.AbstainedPages < 0 {
				return q, fmt.Errorf("%s: inconsistent visual coverage", record.ID)
			}
		}
	} else if profile.Evidence == groundedImageEvidence {
		q.ImageRecords = 1
		q.GroundedBlocks = segments
	} else {
		q.AudioRecords = 1
		q.TranscriptSegments = segments
	}
	q.Records++
	q.Units = *artifact.Units
	return q, nil
}

// Require the bytes, producer and raw manifest behind a candidate to match
// the sealed publication. A converged summary alone can describe older work.
func validateCandidatePDF(raw []byte, record corpusRecord) error {
	return validatePDFCoverage(raw, record, false, nil)
}
func validatePDFCoverage(raw []byte, record corpusRecord, available bool, failedPages *[]int) error {
	var snapshot ocrSnapshot
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		return err
	}
	m, err := snapshot.inventory()
	if err != nil {
		return fmt.Errorf("%s: %w", record.ID, err)
	}
	source, _ := record.Document["url"].(string)
	uri, err := url.Parse(source)
	if err != nil || !validProcessingLocator(uri) || corpusMIME(uri.Path) != "application/pdf" ||
		!pdfDigestPattern.MatchString(m.PDFDigest) || m.PDFDigest != strings.TrimSuffix(path.Base(uri.Path), path.Ext(uri.Path)) ||
		record.Document["version"] != m.PDFDigest+":"+uri.Query().Get("generation") ||
		snapshot.ID != record.ID || m.Name != record.unitProducer() || m.URL != source {
		return fmt.Errorf("%s: candidate producer or PDF identity differs from publication", record.ID)
	}
	meta, _ := record.Document["metadata"].(map[string]any)
	first, okFirst := corpusMetadataNumber(meta["page_start"])
	last, okLast := corpusMetadataNumber(meta["page_end"])
	if !okFirst || !okLast || first < 1 || first != float64(int(first)) || last-first+1 != float64(m.Count) {
		return fmt.Errorf("%s: candidate PDF page count differs from publication", record.ID)
	}
	if parts := stampedWindow.FindStringSubmatch(record.ID); parts != nil && parts[2] != fmt.Sprintf("%07d", int(first)) {
		return fmt.Errorf("%s: PDF window start differs from publication", record.ID)
	}
	// Every gap must be a terminal, explicitly enumerated OCR failure.
	if available && m.Retryable != nil && *m.Retryable == 0 && *m.Incomplete == len(m.Pages) {
		*failedPages = m.Pages
		return nil
	}
	if *m.Incomplete != 0 || m.Retryable == nil || *m.Retryable != 0 {
		return fmt.Errorf("%s: incomplete candidate PDF", record.ID)
	}
	return nil
}
