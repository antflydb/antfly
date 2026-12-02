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

package sources

import (
	"encoding/csv"
	"fmt"
	"io"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// ReadCoverageArtifact reads private local operator state. Hosts exposing this
// report over HTTP must separately authorize source-management access.
func ReadCoverageArtifact(stateDir, sourceID string) (CoverageArtifact, error) {
	var artifact CoverageArtifact
	if stateDir == "" || !canonicalID(sourceID) {
		return artifact, ErrInvalidInput
	}
	if err := loadJSON(filepath.Join(stateDir, sourceID+".coverage.json"), &artifact, 32<<20); err != nil {
		return artifact, err
	}
	if artifact.SourceID != sourceID || len(artifact.Report.Entries) > maxImportSourceObjects {
		return artifact, ErrInvalidInput
	}
	for _, entry := range artifact.Report.Entries {
		if !microsoftCoverageReasonValid(entry.Reason) {
			return artifact, ErrInvalidInput
		}
	}
	return artifact, nil
}

type CoverageFileView struct {
	ID                   string `json:"id"`
	Title                string `json:"title"`
	Path                 string `json:"path"`
	URL                  string `json:"url"`
	Reason               string `json:"reason"`
	Attempts             int    `json:"attempts"`
	RetryAt              string `json:"retry_at"`
	RetainedPreviousCopy bool   `json:"retained_previous_copy"`
}
type CoverageView struct {
	SourceID    string             `json:"source_id"`
	Published   bool               `json:"published"`
	Complete    bool               `json:"complete"`
	CheckedAt   string             `json:"checked_at"`
	Eligible    int                `json:"eligible_files"`
	Included    int                `json:"included_files"`
	NotIncluded int                `json:"not_included_files"`
	NewFailures int                `json:"new_failures"`
	FailureRate float64            `json:"failure_rate"`
	Files       []CoverageFileView `json:"files"`
}

// CoverageViewFor intentionally omits internal checkpoints, acquisition keys,
// normalized content references and provider metadata from the operator export.
func CoverageViewFor(artifact CoverageArtifact, reason string) (CoverageView, error) {
	if reason != "" && !microsoftCoverageReasonValid(reason) {
		return CoverageView{}, ErrInvalidInput
	}
	report := artifact.Report
	view := CoverageView{SourceID: artifact.SourceID, Published: artifact.Published, Complete: report.Complete, CheckedAt: time.Unix(report.CheckedAt, 0).UTC().Format(time.RFC3339), Eligible: report.Eligible, Included: report.Included, NotIncluded: report.NotIncluded, NewFailures: report.NewFailures, FailureRate: report.FailureRate, Files: []CoverageFileView{}}
	for _, entry := range report.Entries {
		if reason != "" && entry.Reason != reason {
			continue
		}
		view.Files = append(view.Files, CoverageFileView{ID: entry.Item.ID, Title: entry.Item.Filename, Path: entry.Item.Path, URL: entry.Item.URL, Reason: entry.Reason, Attempts: entry.Attempts, RetryAt: time.Unix(entry.RetryAt, 0).UTC().Format(time.RFC3339), RetainedPreviousCopy: entry.Retained})
	}
	return view, nil
}

func csvCoverageCell(value string) string {
	trimmed := strings.TrimLeft(value, " \t\r\n")
	if trimmed != "" && strings.ContainsRune("=+-@", rune(trimmed[0])) {
		return "'" + value
	}
	return value
}

func WriteCoverageCSV(out io.Writer, view CoverageView) error {
	writer := csv.NewWriter(out)
	if err := writer.Write([]string{"id", "title", "path", "url", "reason", "attempts", "retry_at", "retained_previous_copy"}); err != nil {
		return err
	}
	for _, file := range view.Files {
		row := []string{file.ID, file.Title, file.Path, file.URL, file.Reason, strconv.Itoa(file.Attempts), file.RetryAt, strconv.FormatBool(file.RetainedPreviousCopy)}
		for i := range row {
			row[i] = csvCoverageCell(row[i])
		}
		if err := writer.Write(row); err != nil {
			return err
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		return fmt.Errorf("write coverage CSV: %w", err)
	}
	return nil
}
