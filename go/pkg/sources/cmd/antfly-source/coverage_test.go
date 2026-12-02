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
	"encoding/csv"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sources"
	"github.com/stretchr/testify/require"
)

const coverageSourceID = "11111111-1111-4111-8111-111111111111"

func coverageCommandFixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	artifact := sources.CoverageArtifact{SourceID: coverageSourceID, Published: true, Report: sources.CoverageReport{Complete: true, Eligible: 20, Included: 19, NotIncluded: 2, NewFailures: 1, FailureRate: 0.05, Selection: "internal-selection-key", RunKey: "internal-run-key", CheckedAt: 100, Entries: []sources.CoverageEntry{
		{Item: sources.Item{ID: "m365://job/source/drive/drive/protected", Filename: "=HYPERLINK(\"evil\")", Path: "Reports/report.docx", URL: "https://contoso.sharepoint.com/report", ContentRef: "internal-content-ref", Metadata: map[string]any{"internal": "not-exported"}}, Reason: "protected", Attempts: 1, RetryAt: 1000},
		{Item: sources.Item{ID: "m365://job/source/drive/drive/unsupported", Filename: "Workbook.xlsx"}, Reason: "format_not_supported", Attempts: 2, RetryAt: 2000},
	}}}
	raw, err := json.Marshal(artifact)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, coverageSourceID+".coverage.json"), raw, 0600))
	return dir
}

func TestCoverageCommandJSONShowsSafeReasonsWithoutInternalState(t *testing.T) {
	dir := coverageCommandFixture(t)
	var output bytes.Buffer
	require.NoError(t, coverageCommand([]string{"--state-dir", dir, "--source", coverageSourceID}, &output))
	var view sources.CoverageView
	require.NoError(t, json.Unmarshal(output.Bytes(), &view))
	require.Equal(t, coverageSourceID, view.SourceID)
	require.True(t, view.Published)
	require.Len(t, view.Files, 2)
	require.Equal(t, "protected", view.Files[0].Reason)
	for _, internal := range []string{"internal-selection-key", "internal-run-key", "internal-content-ref", "not-exported"} {
		require.NotContains(t, output.String(), internal)
	}
}

func TestCoverageCommandCSVFiltersAndEscapesProviderControlledNames(t *testing.T) {
	dir := coverageCommandFixture(t)
	var output bytes.Buffer
	require.NoError(t, coverageCommand([]string{"--state-dir", dir, "--source", coverageSourceID, "--format", "csv", "--reason", "protected"}, &output))
	rows, err := csv.NewReader(bytes.NewReader(output.Bytes())).ReadAll()
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, "title", rows[0][1])
	require.Equal(t, "'=HYPERLINK(\"evil\")", rows[1][1], "spreadsheet exports must treat provider-controlled names as text")
	require.Equal(t, "protected", rows[1][4])
	require.NotContains(t, output.String(), "Workbook.xlsx")
}

func TestCoverageCommandRejectsInvalidRequests(t *testing.T) {
	dir := coverageCommandFixture(t)
	for _, args := range [][]string{
		{}, {"--state-dir", dir}, {"--state-dir", dir, "--source", "../../outside"},
		{"--state-dir", dir, "--source", coverageSourceID, "--format", "yaml"},
		{"--state-dir", dir, "--source", coverageSourceID, "--reason", "secret"},
	} {
		var output bytes.Buffer
		require.Error(t, coverageCommand(args, &output))
		require.Empty(t, output.String())
	}
}
