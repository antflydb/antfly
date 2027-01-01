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
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/antflydb/antfly/go/pkg/sdk/evidence"
)

const (
	correctedUnits = "document_units_v3_preserved"

	secondaryUnits = "document_units_v2"
)

// A worker retains at most one source window per frozen producer. Neither a generated
// description nor a stamp establishes that the literal page survived.
type literalOrigin struct {
	legacyMachine bool
	legacyHybrid  bool
	legacyLedger  bool
	nativeText    bool
}
type literalVisitor func(page int, text string, origin literalOrigin) error

type literalBaseline struct {
	machine      []bool
	sheets       map[int]bool
	hybrids      map[int]bool
	ledgers      map[int]bool
	native       []bool
	newFailures  []int
	snapshot     ocrSnapshot
	manifestHash string
	endpoint     string
	pages        []string
	failures     int
}

// Only diagnostics and private repair comparisons supply this sink.
// Failures remain fatal for qualification and whole-page verification.
type failureReport struct {
	pages   []int
	add     func(page int, issue literalIssue)
	preview *repairPreview
	// Enabled only for a completed page in a window with inherited failures.
	// Any unsafe failed unit, including one after the selected page, vetoes it.
	canVerifySibling bool
}

func (r *failureReport) includes(page int) bool {
	if r == nil || (r.add == nil && r.preview == nil) {
		return false
	}
	_, found := slices.BinarySearch(r.pages, page)
	return found
}

func loadLiteralBaseline(ctx, manifestCtx context.Context, client *http.Client, tableURL string, record corpusRecord, profile corpusProfile, name string, candidate []byte, report *failureReport, advisory bool) (*literalBaseline, error) {
	ref := &literalBaseline{endpoint: tableURL + "/documents/" + url.PathEscape(record.ID) + "/artifacts/" + name + "?detail=raw"}
	raw, err := qualificationGet(manifestCtx, client, ref.endpoint)
	if err != nil {
		return nil, err
	}
	var next ocrSnapshot
	if err = json.Unmarshal(raw, &ref.snapshot); err != nil {
		return nil, err
	}
	if err = json.Unmarshal(candidate, &next); err != nil {
		return nil, err
	}
	if ref.snapshot.Name != name || next.Name == name || ref.snapshot.ID != record.ID {
		return nil, fmt.Errorf("%s: unexpected comparison producer", record.ID)
	}
	diff, err := compareOCR(ref.snapshot, next)
	if err != nil {
		return nil, fmt.Errorf("%s: compare %s: %w", record.ID, name, err)
	}
	for _, page := range diff.NewlyFailed {
		if !advisory && !report.includes(page) {
			return nil, fmt.Errorf("%s: new OCR failure on page %d", record.ID, page)
		}
	}
	old, err := ref.snapshot.baseline()
	if err != nil {
		return nil, err
	}
	// compareOCR already proved identical, generation-pinned source URLs
	// and checked the fresh digest against the content-addressed object.
	// This is a local reference check only. Never upgrade the old receipt.
	if diff.BaselineDigestFromLocator && (name == corpusUnits || name == secondaryUnits) {
		old.PDFDigest = ref.snapshot.pinnedPDFDigest()
	}
	ref.manifestHash = reviewHash([]byte(ref.snapshot.Raw))
	ref.failures = len(old.Pages)
	ref.newFailures = diff.NewlyFailed
	remaining := 8 << 20
	_, err = walkLiteralPages(ctx, client, tableURL, record.ID, ref.snapshot.URL, ref.snapshot.Count, profile, name, nil, *old.Attempted, true, old.Pages, &old, nil, func(n int, text string, origin literalOrigin) error {
		// Bound both backing bytes and per-page entries, including blank pages.
		if len(text)+18 > remaining {
			return fmt.Errorf("%s: baseline window too large", record.ID)
		}
		remaining -= len(text) + 18
		ref.native = append(ref.native, origin.nativeText)
		ref.machine = append(ref.machine, origin.legacyMachine)
		if origin.legacyMachine && len(text) <= maxSheetBytes && strings.Contains(text, "<table>") && strings.Contains(text, "![image](image_") {
			if ref.sheets == nil {
				ref.sheets = make(map[int]bool)
			}
			ref.sheets[n] = true
		}
		if origin.legacyLedger {
			if ref.ledgers == nil {
				ref.ledgers = make(map[int]bool)
			}
			ref.ledgers[n] = true
		}
		if origin.legacyHybrid && origin.legacyMachine {
			if ref.hybrids == nil {
				ref.hybrids = make(map[int]bool)
			}
			ref.hybrids[n] = true
		}
		ref.pages = append(ref.pages, text)
		return nil
	}, comparisonSet{report: report})
	if err != nil {
		return nil, fmt.Errorf("baseline %s: %w", name, err)
	}
	return ref, nil
}

func comparisonReason(err error) string {
	if errors.Is(err, evidence.ErrUnsupportedLiteral) {
		return "literal_comparison_unsupported"
	}
	return "literal_regression"
}

func (ref *literalBaseline) compare(n int, text string) error {
	if n < 1 || n > len(ref.pages) {
		return fmt.Errorf("%s: unbound PDF page %d", ref.snapshot.ID, n)
	}
	if err := evidence.PreserveLiteral(ref.pages[n-1], text); err != nil {
		if errors.Is(err, evidence.ErrUnsupportedLiteral) {
			return fmt.Errorf("%s: page %d cannot be compared with %s generation %d: %w", ref.snapshot.ID, n, ref.snapshot.Name, ref.snapshot.Generation, err)
		}
		return fmt.Errorf("%s: page %d regressed against %s generation %d: %w", ref.snapshot.ID, n, ref.snapshot.Name, ref.snapshot.Generation, err)
	}
	return nil
}

func (ref *literalBaseline) verify(ctx context.Context, client *http.Client) error {
	raw, err := qualificationGet(ctx, client, ref.endpoint)
	if err != nil {
		return err
	}
	var current ocrSnapshot
	if err = json.Unmarshal(raw, &current); err != nil {
		return err
	}
	if _, err = current.baseline(); err != nil {
		return err
	}
	if !current.Refresh.sameAttempt(ref.snapshot.Refresh) || current.Name != ref.snapshot.Name || current.ID != ref.snapshot.ID || current.Generation != ref.snapshot.Generation || current.URL != ref.snapshot.URL || current.Raw != ref.snapshot.Raw {
		return fmt.Errorf("%s: baseline changed during qualification", ref.snapshot.ID)
	}
	return nil
}

// The staged migration compares against both generations, even when the
// alias points at only one. A proof includes BOTH manifest and page hashes.
// No text or model output from a sibling is ever copied into the candidate.
type comparisonSet struct {
	// Available coverage against v1 still binds both frozen references for
	// review. Only v1 is the serving baseline in this comparison.
	availableV1        bool
	checkDecisions     bool
	report             *failureReport
	previewPage        int
	revisitPage        int
	primary, secondary *literalBaseline
}

func loadComparisons(ctx, manifestCtx context.Context, client *http.Client, tableURL string, record corpusRecord, profile corpusProfile, name string, candidate []byte, report *failureReport, availableV1 bool) (comparisonSet, error) {
	set := comparisonSet{report: report}
	var err error
	if record.unitsArtifact == correctedUnits {
		if name != "" && name != corpusUnits && name != secondaryUnits {
			return set, fmt.Errorf("expected v1 or v2 before v3_preserved")
		}
		set.availableV1 = availableV1
		name = corpusUnits
		set.secondary, err = loadLiteralBaseline(ctx, manifestCtx, client, tableURL, record, profile, secondaryUnits, candidate, report, set.availableV1)
		if err != nil {
			return set, err
		}
	}
	if name != "" {
		set.primary, err = loadLiteralBaseline(ctx, manifestCtx, client, tableURL, record, profile, name, candidate, report, false)
	}
	if err == nil && report != nil && len(report.pages) != 0 && set.secondary != nil {
		report.canVerifySibling = len(set.primary.newFailures) == 0
	}
	return set, err
}

func (s comparisonSet) verify(ctx context.Context, client *http.Client) error {
	for _, r := range []*literalBaseline{s.primary, s.secondary} {
		if r != nil {
			if err := r.verify(ctx, client); err != nil {
				return err
			}
		}
	}
	return nil
}

// When the structured comparison cannot parse either page, an independently
// identifiable plain-text pair can still prove preservation. Never change the
// strict review reason, decision hash, text or markup seen by a reviewer.
var structuralMarkup = regexp.MustCompile(`(?i)<(?:/?(?:table|thead|tbody|tfoot|tr|td|th|caption|colgroup|col|script|style|input|form|iframe|svg|html|figure|img)\b|!--)`)

// Some printed identifiers use angle brackets, e.g. <No. 14A>. Keep
// brackets, case, signs and every identifier. Reject all other markup.
var bracketNumber = regexp.MustCompile(`^<No\. +[0-9]+[A-Za-z]? *>`)

func numberedProse(text string) bool {
	if strings.ContainsAny(text, "|\t") {
		return false
	}
	seen := false
	for {
		i := strings.IndexAny(text, "<>")
		if i < 0 {
			return seen
		}
		loc := bracketNumber.FindStringIndex(text[i:])
		if loc == nil {
			return false
		}
		text = text[i+loc[1]:]
		seen = true
	}
}

func (ref *literalBaseline) plainPreserved(n int, text string, native bool) bool {
	if n < 1 || n > len(ref.pages) {
		return false
	}
	old := ref.pages[n-1]
	if len(text) == 0 || len(text) > 2<<20 || len(old) > 2<<20 || !utf8.ValidString(text) || !utf8.ValidString(old) {
		return false
	}
	if native && n <= len(ref.native) && ref.native[n-1] && text == old && !structuralMarkup.MatchString(text) {
		return true
	}
	if !numberedProse(old) || !numberedProse(text) {
		return false
	}
	// Preserve exact tokens in both directions, including punctuation. Model
	// line wrapping may differ. Never interpret strings as HTML or entities.
	for token := range strings.FieldsSeq(old) {
		text = strings.TrimLeftFunc(text, unicode.IsSpace)
		word := text
		if i := strings.IndexFunc(text, unicode.IsSpace); i >= 0 {
			word = text[:i]
		}
		if word != token {
			return false
		}
		text = text[len(word):]
	}
	return strings.TrimSpace(text) == ""
}

func (s comparisonSet) assess(n int, text string, nativeText bool) (reason, proof string, primaryIssue string, err error) {
	if s.primary == nil {
		return "", "", "", nil
	}
	if s.secondary == nil {
		return "", "", "", s.primary.compare(n, text)
	}
	var hashes [4]string
	var changed, unsupported bool
	for i, ref := range []*literalBaseline{s.primary, s.secondary} {
		if n < 1 || n > len(ref.pages) {
			return "", "", "", fmt.Errorf("unbound baseline page %d", n)
		}
		hashes[2*i], hashes[2*i+1] = ref.manifestHash, reviewHash([]byte(ref.pages[n-1]))
		// Ordered coverage catches losses but can also pass an invented
		// identifier, a new negation or text added to a redaction.
		changed = changed || !sameFrozenLiteral(ref.pages[n-1], text)
		comparisonErr := ref.compare(n, text)
		if i == 0 && comparisonErr != nil {
			// Keep this independent of the combined reason. For example, an
			// unsupported v1 page can also have a proven loss against v2.
			if !errors.Is(comparisonErr, evidence.ErrUnsupportedLiteral) || !ref.plainPreserved(n, text, nativeText) {
				primaryIssue = comparisonReason(comparisonErr)
			}
		}
		if comparisonErr != nil {
			if errors.Is(comparisonErr, evidence.ErrUnsupportedLiteral) {
				unsupported = true
				continue
			}
			if i == 0 {
				reason = "literal_regression"
			} else if reason != "" {
				reason = "both_literal_regression"
			} else {
				reason = "secondary_literal_regression"
			}
		}
	}
	// Keep a proven loss on either side. If neither comparison proves
	// loss, still require explicit inspection for unsupported structures.
	if reason == "" {
		if unsupported {
			reason = "literal_comparison_unsupported"
		} else if changed {
			reason = "literal_disagreement"
		}
	}
	raw, _ := json.Marshal(hashes)
	return reason, reviewHash(raw), primaryIssue, nil
}
