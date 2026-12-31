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
	"os"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Verification attests to the published literal unit. It never inserts text,
// mutates machine quality or upgrades the coverage of a fragment projection.
type correctionReceipt struct {
	Event      string `json:"event"`
	Generation uint64 `json:"generation"`
	Text       string `json:"text_sha256"`
}

func (r correctionReceipt) valid() bool {
	return reviewDigest.MatchString(r.Event) && r.Generation > 0 && reviewDigest.MatchString(r.Text)
}

type reviewProof struct {
	Suggestions  *reviewCandidates `json:"-"`
	Retained     *retainedReading  `json:"-"`
	allowMissing bool
	primaryIssue string
	Detection    *reviewDetection   `json:"-"`
	Interruption string             `json:"-"`
	Comparison   string             `json:"comparison_sha256,omitempty"`
	Change       string             `json:"change,omitempty"`
	Correction   *correctionReceipt `json:"-"`
}
type pageVerification struct {
	Fingerprint string `json:"source_fingerprint,omitempty"`
	Comparison  string `json:"comparison_sha256,omitempty"`
	Change      string `json:"change,omitempty"`
	Correction  string `json:"correction_event,omitempty"`
	PDF         string `json:"pdf_sha256,omitempty"`

	Artifact   string `json:"artifact"`
	Generation string `json:"generation"`
	Manifest   string `json:"manifest_sha256"`
	Text       string `json:"text_sha256"`
	First      int    `json:"page_start"`
	Page       int    `json:"original_page"`
	Reason     string `json:"reason"`
	Fragment   string `json:"fragment_event"`
}

type literalReview func(page int, text, reason string, proof reviewProof) error

func (b *pageVerification) withProof(s ocrSnapshot, proof reviewProof) {
	if s.Name != correctedUnits {
		return
	}
	b.Fingerprint = s.Fingerprint
	b.Comparison, b.Change, b.PDF = proof.Comparison, proof.Change, s.pinnedPDFDigest()
	if proof.Correction != nil {
		b.Correction = proof.Correction.Event
	}
}

func canVerifyLiteral(attempted bool, status, task, quality, text string) bool {
	switch status {
	case "completed", "completed_ocr", "completed_embedded_preferred":
	default:
		return false
	}
	return attempted && (task == "completed" || task == "partial") &&
		(quality == "needs_review" || quality == "accepted" || quality == "recovered") && strings.TrimSpace(text) != ""
}

// Keep verification and qualification scoped to explicitly approved
// generations, including the parallel restage of an existing v3 pilot.
var reviewGenerations = []string{"v2", "v3", "v3_preserved"}

func reviewPipeline(name string) bool {
	return slices.Contains(reviewGenerations, name)
}

func verificationKey(scope, source, artifact string) string {
	return scope + "verified:" + artifact + ":" + source
}

func (e reviewEvent) verificationFor(artifact string) bool {
	return e.Verification != nil && e.Verification.Artifact == artifact &&
		(e.Action == "verify" || e.Action == "revoke" || e.Action == "correct" && artifact == correctedUnits && e.Transcript != "") && len(e.Fragments) == 0 &&
		strings.TrimSpace(e.Reviewer) != "" && e.At != "" && e.Row != "" && e.Row != "0"
}

// A page and its correction may be republished in later generations. Only
// the original, authenticated decision can explain a native correction receipt.
func (e reviewEvent) explains(r *correctionReceipt, b *pageVerification, text string) bool {
	if r == nil || b == nil || e.Action != "correct" || !e.verificationFor(correctedUnits) {
		return false
	}
	generation, err := strconv.ParseUint(b.Generation, 10, 64)
	prior := e.Verification
	unchanged := reviewHash([]byte(text)) == r.Text
	if !validTranscriptDisposition(prior.Reason, e.Disposition, unchanged) {
		return false
	}
	return err == nil && r.valid() && r.Generation < generation &&
		r.Event == b.Correction && e.Event == r.Event && e.Transcript == text &&
		prior.Text == r.Text && prior.Generation == strconv.FormatUint(r.Generation, 10) &&
		prior.Fingerprint == b.Fingerprint && prior.PDF == b.PDF && prior.Page == b.Page && prior.First == b.First
}

// Reprocessing may have advanced the publication without this edit. Never
// silently transfer an old decision to the newer text or strand the editor.
func (e reviewEvent) correctionState(b *pageVerification) (pending, displaced bool) {
	if b == nil || b.Artifact != correctedUnits || e.Action != "correct" || e.Verification == nil || e.Event == b.Correction {
		return false, false
	}
	prior, err := strconv.ParseUint(e.Verification.Generation, 10, 64)
	current, currentErr := strconv.ParseUint(b.Generation, 10, 64)
	if err != nil || currentErr != nil || prior == 0 || current <= prior {
		return true, false
	}
	return false, true
}

func (e reviewEvent) aiDecision() bool {
	return (e.Action == "verify_ai" || e.Action == "revoke_ai") && e.Verification != nil && e.Verification.Artifact == correctedUnits &&
		e.Row != "" && e.Row != "0" && e.At != "" && validReviewerName(e.Reviewer) && len(e.Fragments) == 0 && e.Transcript == "" && e.Disposition == "" && e.Advisor == "" && e.AdvisorPage == "" && !e.AcknowledgeDisplaced
}

// AI can attest only to an untouched head or an actually published edit.
// Revoked or stale human decisions always need human reconciliation.
func aiEligible(head reviewEvent, b *pageVerification) bool {
	if b == nil || b.Artifact != correctedUnits || b.Reason == "failed_ocr" || !reviewDigest.MatchString(b.PDF) || !reviewDigest.MatchString(b.Comparison) {
		return false
	}
	return head.Event == "" && b.Correction == "" || head.Action == "correct" && head.Event != "" && head.Event == b.Correction
}

func (e reviewEvent) aiMatches(b *pageVerification, head reviewEvent) bool {
	return e.Action == "verify_ai" && e.aiDecision() && aiEligible(head, b) && e.Previous == head.Event && *e.Verification == *b && e.Acknowledge == (b.Change != "")
}

func (e reviewEvent) matches(candidate *pageVerification) bool {
	return e.Action == "verify" && e.Verification != nil && candidate != nil && *e.Verification == *candidate && e.Acknowledge == (candidate.Change != "")
}

func bindTranscript(snapshot ocrSnapshot, first, page int, fragment reviewEvent, text, reason string) (*pageVerification, error) {
	switch fragment.Action {
	case "publish":
		// A private annotation cannot supply words missing from the searchable
		// candidate. Require the reviewed lines in reading order.
		rest := text
		if _, ok := fragment.projection(first); !ok || len(fragment.Fragments) == 0 {
			return nil, errors.New("invalid fragment decision")
		}
		for _, f := range fragment.Fragments {
			_, tail, found := strings.Cut(rest, f.Text)
			if !found {
				return nil, errors.New("published correction missing from literal transcript")
			}
			rest = tail
		}
	case "withdraw", "queue":
	case "":
		if fragment.Event != "" {
			return nil, errors.New("invalid fragment decision")
		}
	default:
		return nil, errors.New("unexpected fragment decision")
	}
	// Bind the same reason in qualification and in Admin when the only
	// outstanding question is the earlier decision itself.
	if reason == "" && snapshot.Name == correctedUnits {
		reason = "review_state"
	}
	return &pageVerification{
		Artifact: snapshot.Name, Generation: strconv.FormatUint(snapshot.Generation, 10),
		Manifest: reviewHash([]byte(snapshot.Raw)), Text: reviewHash([]byte(text)),
		First: first, Page: page, Reason: reason, Fragment: fragment.Event,
	}, nil
}

type transcriptInspection struct {
	readOnly      bool
	priorDecision bool
}

// Reuse the publication traversal so the reviewer sees exactly what will be
// checked at cutover, including the mapping from original page to PDF window.
func inspectTranscript(ctx context.Context, client *http.Client, tableURL, id, artifact string, doc reviewSource, page int, fragment reviewEvent, view *reviewComparison, inspection transcriptInspection) (*pageVerification, string, error) {
	readOnly := inspection.readOnly
	first, valid := doc.window(page)
	if !valid || doc.Metadata.First != first || doc.Metadata.Last-first >= 100 {
		return nil, "", errors.New("invalid candidate window")
	}
	manifestCtx := ctx
	if key := os.Getenv("GREPSTEIN_OPERATOR_KEY"); key != "" {
		manifestCtx = context.WithValue(ctx, reviewCredential{}, key)
	}
	endpoint := tableURL + "/documents/" + url.PathEscape(id) + "/artifacts/" + artifact + "?detail=raw"
	raw, err := qualificationGet(manifestCtx, client, endpoint)
	if err != nil {
		return nil, "", err
	}
	record := corpusRecord{ID: id, unitsArtifact: artifact, Document: map[string]any{"url": doc.URL, "version": doc.Version, "metadata": map[string]any{"page_start": float64(first), "page_end": float64(doc.Metadata.Last)}}}
	var snapshot ocrSnapshot
	if err = json.Unmarshal(raw, &snapshot); err != nil {
		return nil, "", err
	}
	refresh := snapshot.Refresh
	rejected := artifact == correctedUnits && refresh.rejected(snapshot.Generation)
	if rejected {
		raw, err = retainedEnvelope(raw)
		if err != nil {
			return nil, "", err
		}
		snapshot.Refresh = nil
	}
	var failures []int
	if err := validatePDFCoverage(raw, record, true, &failures); err != nil {
		return nil, "", err
	}
	if rejected && !readOnly && !slices.Contains(failures, page-first+1) {
		return nil, "", errors.New("only a failed page can be corrected after a rejected refresh")
	}
	m, err := snapshot.inventory()
	if err != nil || snapshot.Name != artifact || (artifact == correctedUnits && (snapshot.pinnedPDFDigest() == "" || snapshot.pinnedPDFDigest() != m.PDFDigest)) {
		return nil, "", errors.New("unexpected candidate")
	}
	var refs comparisonSet
	var report *failureReport
	if artifact == correctedUnits {
		if len(failures) != 0 || rejected {
			preview := &repairPreview{
				Generation:      strconv.FormatUint(snapshot.Generation, 10),
				RejectedRefresh: rejected,
				FailedPages:     make([]int, 0, len(failures)),
			}
			for _, n := range failures {
				preview.FailedPages = append(preview.FailedPages, first+(n-1))
			}
			report = &failureReport{pages: failures, preview: preview}
		}
		refs, err = loadComparisons(ctx, manifestCtx, client, tableURL, record, corpusProfile{Evidence: pdfPageEvidence}, corpusUnits, raw, report, false)
		if err != nil {
			return nil, "", err
		}
		// A newer generation can clear the machine warning while the
		// authenticated decision still needs to be reconciled.
		if inspection.priorDecision || fragment.Action == "publish" {
			refs.revisitPage = page - first + 1
		}
		// A rejected refresh leaves its predecessor searchable. Show it
		// read-only even when the selected page itself succeeded. Never
		// verify a sibling while this refresh is unresolved, even when
		// every failure was inherited from the serving generation.
		if rejected {
			report.canVerifySibling = false
		}
	}
	if report != nil || readOnly && refs.secondary != nil {
		refs.previewPage = page - first + 1
	}
	var binding *pageVerification
	var literal string
	_, err = walkLiteralPages(ctx, client, tableURL, id, doc.URL, snapshot.Count, corpusProfile{Evidence: pdfPageEvidence}, artifact, nil, *m.Attempted, true, failures, nil, func(n int, text, reason string, proof reviewProof) error {
		if n != page-first+1 {
			return nil
		}
		literal = text
		var e error
		binding, e = bindTranscript(snapshot, first, page, fragment, text, reason)
		if e != nil && artifact == correctedUnits && fragment.Action == "publish" {
			// Let the editor fix missing lines, but never attest to them.
			binding, e = bindTranscript(snapshot, first, page, reviewEvent{}, text, reason)
			if e == nil {
				binding.Fragment = fragment.Event
				view.MissingFragment = true
			}
		}
		if e == nil {
			binding.withProof(snapshot, proof)
			view.correction = proof.Correction
			view.Detection = proof.Detection
			if refs.secondary != nil {
				view.Suggestions, view.Retained = proof.Suggestions, proof.Retained
				view.Primary, view.Secondary = refs.primary.pages[n-1], refs.secondary.pages[n-1]
			}
		}
		return e
	}, nil, refs)
	if err != nil {
		return nil, "", err
	}
	if binding == nil && report == nil {
		return nil, "", errors.New("no verifiable literal flag on this page")
	}
	if err := refs.verify(manifestCtx, client); err != nil {
		return nil, "", err
	}
	latest, err := qualificationGet(manifestCtx, client, endpoint)
	if err != nil {
		return nil, "", err
	}
	var after ocrSnapshot
	if json.Unmarshal(latest, &after) != nil || after.Fingerprint != snapshot.Fingerprint || after.Generation != snapshot.Generation || after.Raw != snapshot.Raw || after.ID != id || after.URL != doc.URL || after.Name != artifact {
		return nil, "", errors.New("candidate changed during review")
	}
	if !refresh.sameAttempt(after.Refresh) {
		return nil, "", errors.New("refresh changed during review")
	}
	if rejected {
		after.Refresh = nil
	}
	if _, err := after.inventory(); err != nil {
		return nil, "", err
	}
	if report != nil {
		view.Repair = report.preview
		view.Primary, view.Secondary = refs.primary.pages[page-first], refs.secondary.pages[page-first]
		n := page - first + 1
		if !report.includes(n) {
			if report.canVerifySibling && binding != nil && !view.MissingFragment {
				view.InheritedFailures = report.preview.FailedPages
				view.Repair = nil
				return binding, literal, nil
			}
			if !readOnly {
				return nil, "", errors.New("candidate needs OCR repair")
			}
			return nil, "", nil
		}
		// An edit is always bound to the displayed failed unit and both
		// comparison snapshots. A fragment can require a longer transcript.
		preview := report.preview
		if !reviewDigest.MatchString(preview.comparison) || preview.Text == "" {
			return nil, "", errors.New("missing failure evidence")
		}
		b, err := bindTranscript(snapshot, first, page, fragment, preview.Text, "failed_ocr")
		if err != nil && fragment.Action == "publish" {
			b, err = bindTranscript(snapshot, first, page, reviewEvent{}, preview.Text, "failed_ocr")
			if err == nil {
				b.Fragment = fragment.Event
				view.MissingFragment = true
			}
		}
		if err != nil {
			return nil, "", err
		}
		b.withProof(snapshot, reviewProof{Comparison: preview.comparison, Change: preview.change})
		preview.Binding = b
		return b, preview.Text, nil
	}
	return binding, literal, nil
}

// Both coverage policies check decisions on now-unflagged pages. Hold versions for
// one window, never transcripts or the corpus-wide decision history.
type verificationChecks struct {
	export                                   *recordExport
	checkDecisions                           bool
	fragments                                map[string]any
	heads                                    *reviewHeads
	readError                                error
	snapshot                                 ocrSnapshot
	versions                                 map[string]string
	pages, aiPages, advisory                 int
	redacted, obscured, corrected, confirmed int
}

func (c *verificationChecks) check(ctx context.Context, client *http.Client, tableURL, id, version string, raw []byte, first, last, n int, text, reason string, proof reviewProof) error {
	// Diagnostic scans collect several pages even after a missing decision.
	// Losing the journal read or the source binding invalidates the window,
	// not just the page. Never reuse a partly initialized snapshot.
	if c.readError != nil {
		return c.readError
	}

	table, ledger, scope, err := reviewLocation(tableURL)
	if err != nil {
		return err
	}
	page := first + n - 1
	source, _ := json.Marshal([]any{table, id, version, page})
	key := reviewHash(source)
	fragmentKey, decisionKey := scope+"head:"+key, verificationKey(scope, key, correctedUnits)
	if proof.allowMissing && proof.Correction == nil && c.heads.absent(fragmentKey) && c.heads.absent(decisionKey) {
		if err := c.checkFragment(page, first, reviewEvent{}); err != nil {
			return err
		}
		if reason != "" {
			c.advisory++
		}
		return nil
	}
	lookup := func(base, key string, value any) (string, error) {
		v, err := lookupReview(ctx, client, tableURL, base, key, value)
		if err != nil {
			c.readError = err
			return "", err
		}
		c.versions[base+"/documents/"+url.PathEscape(key)] = v
		return v, nil
	}
	if c.versions == nil {
		c.versions = make(map[string]string)
		var doc reviewSource
		if _, err := lookup(tableURL, id, &doc); err != nil {
			return err
		}
		start, valid := doc.window(page)
		if json.Unmarshal(raw, &c.snapshot) != nil || !valid || doc.Version != version || doc.URL != c.snapshot.URL || start != first || doc.Metadata.First != first || doc.Metadata.Last != last || last-first >= 100 || c.snapshot.ID != id {
			c.readError = errors.New("unverified source window")
			return c.readError
		}
	}
	valid := func(e reviewEvent) bool {
		return e.ID == id && e.Version == version && e.Page == page && e.Event == e.identity(table)
	}
	var fragment, head, event reviewEvent
	fv, err := lookup(ledger, fragmentKey, &fragment)
	if err != nil {
		return err
	}
	if fv != "0" && (!valid(fragment) || fragment.Verification != nil) {
		return errors.New("unverified fragment decision")
	}
	if c.heads != nil && c.heads.keys != nil && c.heads.keys[fragmentKey] != fragment.Event {
		return errors.New("fragment changed during qualification")
	}
	if err := c.checkFragment(page, first, fragment); err != nil {
		return err
	}
	binding, err := bindTranscript(c.snapshot, first, page, fragment, text, reason)
	if err != nil {
		return err
	}
	binding.withProof(c.snapshot, proof)
	if c.snapshot.Name == correctedUnits && (!reviewDigest.MatchString(binding.PDF) || !reviewDigest.MatchString(binding.Comparison)) {
		return errors.New("missing frozen comparison")
	}
	var disposition string
	if r := proof.Correction; r != nil {
		var corrected reviewEvent
		v, err := lookup(ledger, scope+"event:"+r.Event, &corrected)
		if err != nil {
			return err
		}
		if v == "0" || !valid(corrected) || !corrected.explains(r, binding, text) {
			return errors.New("correction does not match authenticated decision")
		}
		disposition = corrected.Disposition
	}
	v, err := lookup(ledger, verificationKey(scope, key, c.snapshot.Name), &head)
	if err != nil {
		return err
	}
	if c.heads != nil && c.heads.keys != nil && c.heads.keys[decisionKey] != head.Event {
		return errors.New("review decision changed during qualification")
	}
	// A missing head is distinct from a revoked, superseded or pending
	// decision. Retain both negative reads for the final version check.
	if v == "0" && proof.allowMissing && proof.Correction == nil && c.snapshot.Name == correctedUnits {
		if reason != "" {
			c.advisory++
		}
		return nil
	}
	if v != "0" && valid(head) && head.Action == "correct" && head.Verification != nil && head.Verification.Generation == binding.Generation {
		return errors.New("transcript correction awaiting publication")
	}
	machine := false
	if v == "0" || !valid(head) || !head.verificationFor(c.snapshot.Name) || !head.matches(binding) {
		missing := errors.New("missing, stale or revoked whole-page verification")
		if !aiEligible(head, binding) || v != "0" && (!valid(head) || !head.verificationFor(correctedUnits)) {
			return missing
		}
		var trusted map[string]bool
		if c.heads != nil {
			trusted = c.heads.trustedAI
		} else {
			trusted, err = trustedAIReviewers()
			if err != nil {
				return err
			}
		}
		aiKey := aiVerificationKey(scope, key)
		if len(trusted) == 0 || c.heads.absent(aiKey) {
			return missing
		}
		var ai reviewEvent
		av, err := lookup(ledger, aiKey, &ai)
		if err != nil {
			return err
		}
		if c.heads != nil && c.heads.keys != nil && c.heads.keys[aiKey] != ai.Event {
			return errors.New("AI decision changed during qualification")
		}
		if av == "0" || !valid(ai) || !trusted[ai.Reviewer] || !ai.aiMatches(binding, head) {
			return missing
		}
		head, machine = ai, true
	}
	v, err = lookup(ledger, scope+"event:"+head.Event, &event)
	if err != nil {
		return err
	}
	if v == "0" || !valid(event) || event.Event != head.Event || event.At != head.At {
		return errors.New("unverified journal event")
	}
	if machine {
		c.aiPages++
		return nil
	}
	switch disposition {
	case "redacted":
		c.redacted++
	case "obscured":
		c.obscured++
	case "complete":
		c.confirmed++
	case "corrected":
		c.corrected++
	}
	if c.export != nil {
		c.export.verifiedOrdinal = n
	}
	c.pages++
	return nil
}

func (c *verificationChecks) recheck(ctx context.Context, client *http.Client) error {
	if c.readError != nil {
		return c.readError
	}
	for endpoint, version := range c.versions {
		var h http.Header
		_, err := qualificationGetHeaders(ctx, client, endpoint+"?fields=version", &h)
		var upstream *corpusHTTPError
		if errors.As(err, &upstream) && upstream.StatusCode == 404 && version == "0" {
			continue
		}
		if qualificationUnauthorized(err) {
			return err
		}
		if err != nil || version == "0" || h.Get("X-Antfly-Version") != version {
			return fmt.Errorf("%s: review state changed during qualification", c.snapshot.ID)
		}
	}
	return nil
}

// Only the selected failed page can receive a repair binding. An intact
// sibling may receive a separate, journal-only verification binding.
type repairPreview struct {
	RejectedRefresh bool              `json:"rejected_refresh,omitempty"`
	Binding         *pageVerification `json:"binding,omitempty"`
	SolidPanel      bool              `json:"solid_panel,omitempty"`
	comparison      string
	change          string
	Generation      string            `json:"generation"`
	FailedPages     []int             `json:"failed_pages"`
	Text            string            `json:"text"`
	Suggestions     *reviewCandidates `json:"review_evidence,omitempty"`
}

// Keep witnesses out of the public row and of the journal key. The event
// binds both texts by digest. Only the authenticated preview returns them.
type reviewComparison struct {
	Suggestions       *reviewCandidates `json:"review_evidence,omitempty"`
	Retained          *retainedReading  `json:"retained_literal,omitempty"`
	InheritedFailures []int             `json:"inherited_failed_pages,omitempty"`
	Detection         *reviewDetection  `json:"detection,omitempty"`
	Repair            *repairPreview    `json:"-"`
	correction        *correctionReceipt
	Primary           string `json:"v1"`
	Secondary         string `json:"v2"`
	MissingFragment   bool   `json:"missing_fragment"`
}

// Submit the same artifact repair envelope as native page reviews. Keep
// the observed generation as an exact u64, including values above 2^53.
type transcriptPage struct {
	Page       int            `json:"page_number"`
	Transcript transcriptEdit `json:"transcript"`
}

type transcriptSeed struct {
	Value struct {
		Repair struct {
			Generation  uint64 `json:"generation"`
			Fingerprint string `json:"source_fingerprint"`
		} `json:"repair"`
		Units []transcriptPage `json:"units"`
	} `json:"value"`
}

type transcriptEdit struct {
	Disposition string `json:"disposition,omitempty"`
	PDF         string `json:"pdf_sha256"`
	Prior       string `json:"text_sha256"`
	Event       string `json:"event"`
	Text        string `json:"text"`
}

// Keep historical event identities byte-for-byte stable. A disposition
// belongs only to a failed-page decision. A reviewer must supply a changed
// reading or explicitly preserve every byte of the prior literal evidence.
func (c reviewCommand) validEdit(original string) bool {
	if c.Verification == nil {
		return false
	}
	return validTranscriptDisposition(c.Verification.Reason, c.Disposition, c.Transcript == original)
}

// Use the same rules for a proposed edit and its authenticated journal replay.
func validTranscriptDisposition(reason, disposition string, unchanged bool) bool {
	if reason != "failed_ocr" {
		return disposition == "" && !unchanged
	}
	switch disposition {
	case "corrected":
		return !unchanged
	case "obscured", "redacted", "complete":
		return unchanged
	}
	return false
}

// Apply the native PDF transcript seed constraints to proposed edits and
// one-click drafts only. Historical OCR can contain marks that the native
// editor cannot publish. Keep those readings available for comparison.
func editableLiteral(text string) bool {
	if len(text) == 0 || len(text) > 65536 || !utf8.ValidString(text) || strings.Contains(text, "![") {
		return false
	}
	// Match pdf_transcript.Edit.decode and hasMeaningfulOcrContent. A
	// punctuation-only value cannot be an entire replacement transcript.
	meaningful := false
	for i, r := range text {
		if r == utf8.RuneError || r < 32 && r != '\n' && r != '\r' && r != '\t' || r == 127 {
			return false
		}
		if r == '<' {
			tag := strings.TrimPrefix(text[i+1:], "/")
			if len(tag) >= 3 && strings.EqualFold(tag[:3], "img") {
				return false
			}
		}
		if !meaningful {
			meaningful = '0' <= r && r <= '9' || 'A' <= r && r <= 'Z' || 'a' <= r && r <= 'z' ||
				0x00c0 <= r && r <= 0x02af || 0x0370 <= r && r <= 0x052f || 0x0590 <= r && r <= 0x0e7f ||
				0x3040 <= r && r <= 0x30ff || 0x3400 <= r && r <= 0x4dbf || 0x4e00 <= r && r <= 0x9fff ||
				0xac00 <= r && r <= 0xd7af || 0xf900 <= r && r <= 0xfaff
		}
	}
	return meaningful
}

// Mirror pdf_evidence.nativeStamp. Only one stand-alone, bounded ASCII
// identifier binds the repair. Other mentions in prose remain ordinary text.
func repairStamp(text string) string {
	found := ""
	for len(text) > 0 {
		line := text
		text = ""
		if i := strings.IndexAny(line, "\r\n"); i >= 0 {
			line, text = line[:i], line[i+1:]
		}
		line = strings.Trim(line, " \t\v\f")
		if len(line) <= 32 && literalStamp.MatchString(line) {
			if found != "" {
				return ""
			}
			found = line
		}
	}
	return found
}

func preservesRepairStamp(original, edited string) bool {
	stamp := repairStamp(original)
	return stamp == "" || repairStamp(edited) == stamp
}

func (e reviewEvent) replacement(original string, fragments reviewEvent) (*transcriptSeed, error) {
	b := e.Verification
	if b == nil || b.Artifact != correctedUnits || !reviewDigest.MatchString(b.Comparison) ||
		!reviewDigest.MatchString(b.PDF) || !reviewDigest.MatchString(e.Event) ||
		b.Text != reviewHash([]byte(original)) || b.Page != e.Page || b.First < 1 || b.Page < b.First ||
		b.Fragment != fragments.Event || !e.validEdit(original) || !editableLiteral(e.Transcript) {
		return nil, errors.New("invalid replacement")
	}
	n := b.Page - b.First + 1
	if err := candidateEvidence(e.ID, n, e.Transcript); err != nil {
		return nil, err
	}
	if _, err := bindTranscript(ocrSnapshot{}, b.First, b.Page, fragments, e.Transcript, b.Reason); err != nil {
		return nil, err
	}
	if !preservesRepairStamp(original, e.Transcript) {
		return nil, errors.New("stamp mismatch")
	}
	gen, err := strconv.ParseUint(b.Generation, 10, 64)
	if err != nil || gen == 0 || b.Fingerprint == "" {
		return nil, errors.New("missing artifact repair binding")
	}
	var seed transcriptSeed
	seed.Value.Repair.Generation, seed.Value.Repair.Fingerprint = gen, b.Fingerprint
	seed.Value.Units = []transcriptPage{{n, transcriptEdit{Disposition: e.Disposition, PDF: b.PDF, Prior: b.Text, Event: e.Event, Text: e.Transcript}}}
	return &seed, nil
}
