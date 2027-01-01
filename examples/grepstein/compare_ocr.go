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
	"net/url"
	"path"
	"regexp"
	"slices"
	"strings"
)

type ocrSnapshot struct {
	ID          string             `json:"document_id"`
	Name        string             `json:"artifact_name"`
	URL         string             `json:"source_url"`
	Fingerprint string             `json:"source_fingerprint"`
	Generation  uint64             `json:"generation"`
	Count       int                `json:"unit_count"`
	Merge       string             `json:"merge_status"`
	LastError   string             `json:"last_error_code"`
	Refresh     *extractionRefresh `json:"reprocess"`
	Raw         string             `json:"manifest_json"`
}

type ocrInventory struct {
	Quality     *pageQualitySummary `json:"quality_counts,omitempty"`
	Name        string              `json:"_artifact_name"`
	URL         string              `json:"source_url"`
	ID          string              `json:"_parent_doc_key"`
	Generation  uint64              `json:"generation"`
	Fingerprint string              `json:"source_fingerprint"`
	Count       int                 `json:"unit_count"`
	PDFDigest   string              `json:"pdf_sha256"`
	Route       string              `json:"route_type"`
	Failed      *int                `json:"ocr_failed_count"`
	Attempted   *int                `json:"ocr_attempted_count"`
	Incomplete  *int                `json:"incomplete_unit_count"`
	Retryable   *int                `json:"retryable_incomplete_unit_count"`
	Truncated   bool                `json:"ocr_failed_pages_truncated"`
	Pages       []int               `json:"ocr_failed_page_numbers"`
}

var terminalCode = regexp.MustCompile(`^[a-zA-Z0-9_]{1,96}$`)
var pdfDigestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
var pipelineUnitsName = regexp.MustCompile(`^document_units_[a-z][a-z0-9_]{0,47}$`)

func (s ocrSnapshot) inventory() (ocrInventory, error) {
	return s.readInventory(false)
}

func (s ocrSnapshot) readInventory(historical bool) (ocrInventory, error) {
	var m ocrInventory
	if err := s.Refresh.check(s.ID, s.Generation); err != nil {
		return m, err
	}
	if s.Generation == 0 || s.Merge != "converged" || s.LastError != "" || s.Count <= 0 || !pipelineUnitsName.MatchString(s.Name) || s.ID == "" || s.URL == "" || s.Fingerprint == "" {
		return m, fmt.Errorf("expected a converged PDF artifact with source identity")
	}
	if err := json.Unmarshal([]byte(s.Raw), &m); err != nil {
		return m, fmt.Errorf("expected detail=raw manifest: %w", err)
	}
	if (m.Name != "" && m.Name != s.Name) || (m.URL != "" && m.URL != s.URL) || m.ID != s.ID || m.Generation != s.Generation || m.Fingerprint != s.Fingerprint || m.Count != s.Count || m.Route != "pdf" {
		return m, fmt.Errorf("manifest does not match the PDF artifact")
	}
	if m.Truncated || m.Failed == nil || *m.Failed != len(m.Pages) || m.Attempted == nil || *m.Attempted < *m.Failed || *m.Attempted > s.Count || (m.Incomplete == nil && !historical) || (m.Incomplete != nil && (*m.Incomplete < *m.Failed || *m.Incomplete > s.Count)) {
		return m, fmt.Errorf("incomplete or invalid OCR page inventory")
	}
	slices.Sort(m.Pages)
	for i, p := range m.Pages {
		if p < 1 || p > s.Count || i > 0 && p == m.Pages[i-1] {
			return m, fmt.Errorf("invalid or duplicate failed page %d", p)
		}
	}
	return m, nil
}

// Historical evidence describes visible failures only. Never use this
// relaxation for qualification or to verify the result of a retry.
func (s ocrSnapshot) baseline() (ocrInventory, error) {
	if s.Refresh.rejected(s.Generation) || (s.Refresh != nil && s.Refresh.Status == "unverified" && s.Refresh.Requested > 0 && s.Generation >= s.Refresh.Requested) {
		s.Refresh = nil
	}
	return s.readInventory(true)
}

func (s ocrSnapshot) pinnedPDFDigest() string {
	u, err := url.Parse(s.URL)
	if err != nil || !validProcessingLocator(u) || u.RawPath != "" || path.Ext(u.Path) != ".pdf" {
		return ""
	}
	return strings.TrimSuffix(path.Base(u.Path), ".pdf")
}

type ocrComparison struct {
	QualityBefore             pageQualitySummary `json:"quality_before"`
	QualityAfter              pageQualitySummary `json:"quality_after"`
	BaselineUnverified        bool               `json:"baseline_refresh_unverified,omitempty"`
	BaselineCoverageUnknown   bool               `json:"baseline_incomplete_count_unknown,omitempty"`
	BaselineDigestFromLocator bool               `json:"baseline_digest_from_locator,omitempty"`
	AttemptedBefore           int                `json:"attempted_before"`
	AttemptedAfter            int                `json:"attempted_after"`
	FingerprintChanged        bool               `json:"fingerprint_changed"`
	NoLongerFailed            []int              `json:"no_longer_failed"`
	StillFailed               []int              `json:"still_failed"`
	NewlyFailed               []int              `json:"newly_failed"`
	Incomplete                int                `json:"incomplete_units"`
}

func compareOCR(before, after ocrSnapshot) (ocrComparison, error) {
	var result ocrComparison
	old, err := before.baseline()
	if err != nil {
		return result, fmt.Errorf("before: %w", err)
	}
	next, err := after.inventory()
	if err != nil {
		return result, fmt.Errorf("after: %w", err)
	}
	if before.ID != after.ID || before.URL != after.URL || before.Count != after.Count {
		return result, fmt.Errorf("document, source URL or page count changed")
	}
	if old.PDFDigest != "" && old.PDFDigest != next.PDFDigest {
		return result, fmt.Errorf("PDF content changed or digest missing after retry")
	}
	// Legacy manifests predate PDF digests. For the same immutable object
	// generation, require the new reader to corroborate the object name.
	fromLocator := false
	if digest := before.pinnedPDFDigest(); digest != "" && old.PDFDigest == "" && next.PDFDigest != "" {
		old.PDFDigest = digest
		if old.PDFDigest != next.PDFDigest {
			return result, fmt.Errorf("PDF digest disagrees with pinned object")
		}
		fromLocator = true
	}
	if before.Name != after.Name {
		if old.Name != before.Name || next.Name != after.Name || old.URL != before.URL || next.URL != after.URL || !pdfDigestPattern.MatchString(old.PDFDigest) {
			return result, fmt.Errorf("cross-producer comparison requires matching PDF digests")
		}
	} else if after.Refresh == nil || after.Refresh.Requested <= before.Generation {
		return result, fmt.Errorf("no new published retry after generation %d", before.Generation)
	}

	previousQuality, err := old.Quality.counts(before.Count)
	if err != nil {
		return result, err
	}
	nextQuality, err := next.Quality.counts(after.Count)
	if err != nil {
		return result, err
	}
	result = ocrComparison{
		QualityBefore: previousQuality, QualityAfter: nextQuality,
		BaselineUnverified:        before.Refresh != nil && before.Refresh.Status == "unverified",
		BaselineCoverageUnknown:   old.Incomplete == nil,
		BaselineDigestFromLocator: fromLocator,
		AttemptedBefore:           *old.Attempted,
		AttemptedAfter:            *next.Attempted,
		FingerprintChanged:        before.Fingerprint != after.Fingerprint,
		NoLongerFailed:            []int{}, StillFailed: []int{}, NewlyFailed: []int{},
		Incomplete: *next.Incomplete,
	}
	for _, p := range old.Pages {
		if _, found := slices.BinarySearch(next.Pages, p); found {
			result.StillFailed = append(result.StillFailed, p)
		} else {
			result.NoLongerFailed = append(result.NoLongerFailed, p)
		}
	}
	for _, p := range next.Pages {
		if _, found := slices.BinarySearch(old.Pages, p); !found {
			result.NewlyFailed = append(result.NewlyFailed, p)
		}
	}
	return result, nil
}

func compareOCRCmd(args []string) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: grepstein compare-ocr BEFORE.json AFTER.json")
	}
	var before, after ocrSnapshot
	if err := readCorpusJSON(args[0], &before); err != nil {
		return err
	}
	if err := readCorpusJSON(args[1], &after); err != nil {
		return err
	}
	result, err := compareOCR(before, after)
	if err != nil {
		return err
	}
	if err := printCorpusJSON(result); err != nil {
		return err
	}
	if result.QualityAfter.NeedsReview > 0 || result.QualityAfter.Unknown > 0 || result.QualityAfter.Unresolved > 0 || result.QualityAfter.Failed > 0 || result.BaselineCoverageUnknown || result.BaselineUnverified || result.Incomplete > 0 || result.FingerprintChanged || result.AttemptedBefore != result.AttemptedAfter {
		return fmt.Errorf("review extraction changes before continuing")
	}
	return nil
}
