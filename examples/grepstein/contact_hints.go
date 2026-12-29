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
	"regexp"
	"slices"
	"strings"
)

// The queue can explain a legacy contact sheet without changing a single
// byte of either transcript, the comparison hash or the decision to review.
// Only inspect a bounded machine reading with a grid of attachments.
const embeddedRows = "\n\n--- Embedded PDF rows preserved for numeric accuracy ---\n"

var numberedPhoto = regexp.MustCompile(`(?i)\b[a-z0-9_-]*[0-9]\.(?:jpe?g|png|tiff?|gif|bmp|heic|webp|cr[23]|dcr|nef|arw|dng|psd)\b`)
var sheetAttachment = regexp.MustCompile(legacyAttachment)
var sheetMarkup = regexp.MustCompile(`!\[[^]\n]*\]\([^()\n]*\)|<[^<>]*>`)

func (ref *literalBaseline) contactHint(n int, candidate string) string {
	if ref == nil || n < 1 || n > len(ref.pages) || (!ref.hybrids[n] && !ref.sheets[n]) {
		return ""
	}
	text := ref.pages[n-1]
	if len(text) > 256<<10 || len(candidate) > 256<<10 {
		return ""
	}
	grid, extra, ok := strings.Cut(text, embeddedRows)
	if ok != ref.hybrids[n] || strings.Contains(extra, embeddedRows) || !strings.Contains(grid, "<table>") ||
		!strings.Contains(grid, "</table>") || len(sheetAttachment.FindAllStringIndex(grid, 4)) < 4 {
		return ""
	}
	labels := func(s string) []string {
		clean := sheetMarkup.ReplaceAllString(s, " ")
		var names []string
		for _, loc := range numberedPhoto.FindAllStringIndex(clean, 1025) {
			if loc[0] > 0 && clean[loc[0]-1] == '.' || loc[1] < len(clean) && clean[loc[1]] == '.' {
				// A compound filename cannot corroborate a shorter label.
				return nil
			}
			names = append(names, clean[loc[0]:loc[1]])
		}
		return names
	}
	names := labels(grid)
	if len(names) < 4 || len(names) > 1024 {
		return ""
	}
	// Order is meaningful in the grid. The old appended text layer can
	// run down columns. Confirm multiplicity before calling it a repeat.
	if !slices.Equal(names, labels(candidate)) {
		return "check_grid_labels"
	}
	if !ok {
		return "check_grid_positions"
	}
	appended := labels(extra)
	slices.Sort(names)
	slices.Sort(appended)
	if slices.Equal(names, appended) {
		return "repeated_layer_labels"
	}
	return "check_layer_labels"
}

var attachmentCell = regexp.MustCompile(`<td>` + legacyAttachment + `</td>`)
var syntheticName = regexp.MustCompile(`(?i)\bimage[_-]?[0-9]+\.(?:png|jpe?g)\b`)

// Expose bounded advice, never raw transcript text, in the worklist.
// No hint is consulted when accepting a transcript or journal decision.
func proofHint(old, text, trigger string) string {
	if trigger == "unverified_text_layer" {
		return "compare_rendered_text"
	}
	if len(old) > maxSheetBytes || len(text) > maxSheetBytes {
		return ""
	}
	grid, _, hybrid := strings.Cut(old, embeddedRows)
	switch {
	case strings.HasPrefix(old, frameStart):
		return "compare_table_cells"
	case strings.Contains(grid, "![Image Description:"):
		return "check_figure_provenance"
	case syntheticName.MatchString(text):
		return "inspect_image_reference"
	case strings.Count(grid, "□") > 0 && (strings.Count(grid, "□") != strings.Count(text, "□") || strings.Count(grid, "+") != strings.Count(text, "+")):
		return "compare_rating_marks"
	case strings.Contains(grid, "■") || strings.Contains(strings.ToLower(grid), "[redacted]"):
		return "check_visible_boundaries"
	case strings.Contains(grid, "<table>") && strings.Contains(grid, "![image]"):
		if hybrid {
			return "check_extra_layer"
		}
		return "compare_label_positions"
	case strings.Contains(grid, "<td>"):
		return "compare_table_cells"
	case literalStamp.MatchString(strings.TrimSpace(text)) || literalStamp.MatchString(strings.TrimSpace(old)):
		return "check_sparse_marks"
	}
	return ""
}
