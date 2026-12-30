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
	"encoding/json"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/antflydb/antfly/go/pkg/sdk/evidence"
)

// An old reader emitted a row of synthetic image links above each row of
// photo labels. A grounded reader emits one positioned line per label.
// Accept only that lossless change of representation. Ordinary tables,
// unaccounted PDF rows and reviewed readings keep their original checks.
const maxSheetBytes = 256 << 10

// Preserve every printed character in a labelled cell, including rating
// marks and captions. A line break may become exactly one space.
func sheetLabel(value string) (string, bool) {
	if len(value) > 1024 {
		return "", false
	}
	value = strings.ReplaceAll(value, "<br>", " ")
	if strings.ContainsAny(value, "<>\r\n|[]") || pageStamp.MatchString(value) {
		return "", false
	}
	hits := numberedPhoto.FindAllStringIndex(value, 2)
	if len(hits) != 1 || hits[0][1] < len(value) && value[hits[0][1]] != ' ' {
		return "", false
	}
	return value, true
}

func (s comparisonSet) needsSheetRegions(start, count int) bool {
	if !s.availableV1 || s.primary == nil || s.secondary == nil || len(s.primary.sheets) == 0 {
		return false
	}
	for n := start + 1; n <= start+count; n++ {
		if s.primary.sheets[n] {
			return true
		}
	}
	return false
}

type sheetRegion struct {
	Span []*int    `json:"span"`
	BBox reviewBox `json:"bbox"`
}

// An appended layer may repeat columns in a different reading order.
// Account for every line exactly once. Never forgive broken names,
// checkbox lookalikes, extra sleeve text or different symbol counts.
func positionedSheet(old, text string, regions, pageBox json.RawMessage, hybrid bool) bool {
	if !hybrid {
		return sheetPreserved(old, text, regions, pageBox)
	}
	if len(old) > maxSheetBytes {
		return false
	}
	grid, extra, ok := strings.Cut(old, embeddedRows)
	if !ok || !sheetPreserved(grid, text, regions, pageBox) {
		return false
	}
	return sheetLayerCovered(grid, extra, true)
}

// For a private draft a subset of the grid can repeat in the PDF layer.
// Qualification requires an exact multiset. Neither can drop a unique line.
func sheetLayerCovered(grid, extra string, exact bool) bool {
	cells := make(map[string]int)
	for {
		_, tail, seen := strings.Cut(grid, "<td>")
		if !seen {
			break
		}
		var cell string
		var ok bool
		cell, grid, ok = strings.Cut(tail, "</td>")
		if !ok {
			return false
		}
		if strings.HasPrefix(cell, "![image]") {
			continue
		}
		for line := range strings.SplitSeq(cell, "<br>") {
			cells[line]++
		}
	}
	if len(cells) == 0 {
		return false
	}
	for line := range strings.SplitSeq(extra, "\n") {
		if line == "" || cells[line] == 0 {
			return false
		}
		cells[line]--
	}
	if !exact {
		return true
	}
	for _, n := range cells {
		if n != 0 {
			return false
		}
	}
	return true
}

// Byte spans must partition the candidate into precisely the expected
// lines. Decoder checks length and nulls explicitly (fixed Go arrays can
// silently truncate a malformed coordinate list).
func sheetPreserved(old, text string, regions, pageBox json.RawMessage) bool {
	var bounds reviewBox
	if json.Unmarshal(pageBox, &bounds) != nil || bounds[0] >= bounds[2] || bounds[1] >= bounds[3] {
		return false
	}
	if len(old) > maxSheetBytes || len(text) > maxSheetBytes || len(regions) > maxSheetBytes ||
		!utf8.ValidString(old) || !utf8.ValidString(text) || strings.Contains(old, embeddedRows) {
		return false
	}
	head, tail, ok := strings.Cut(old, "<table>")
	if !ok {
		return false
	}
	// A reader may wrap each pair of rows in its own table.
	// Consume wrappers explicitly, never strip arbitrary HTML.
	endGrid := strings.LastIndex(tail, "</table>")
	if endGrid < 0 {
		return false
	}
	grid, footer := tail[:endGrid], tail[endGrid+len("</table>"):]
	head, footer = strings.TrimSpace(head), strings.TrimSpace(footer)
	// A separate credit or page number may precede the identifier.
	// Require it verbatim as a distinct line below the grid.
	var credit string
	if end := strings.LastIndexAny(footer, " \n\t\r"); end >= 0 {
		credit, footer = strings.TrimSpace(footer[:end]), footer[end+1:]
	}
	if !literalStamp.MatchString(footer) || strings.ContainsAny(head, "<>\r\n|[]") || pageStamp.MatchString(head) || strings.ContainsAny(credit, "<>\r\n|[]") || pageStamp.MatchString(credit) || numberedPhoto.MatchString(credit) {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(regions))
	if token, err := decoder.Token(); err != nil || token != json.Delim('[') {
		return false
	}
	pos := 0
	line := func(expected string) ([4]float64, bool) {
		var box [4]float64
		var r sheetRegion
		end := pos + len(expected)
		if end > len(text) || text[pos:end] != expected || !decoder.More() || decoder.Decode(&r) != nil ||
			len(r.Span) != 2 || r.Span[0] == nil || r.Span[1] == nil || *r.Span[0] != pos || *r.Span[1] != end {
			return box, false
		}
		box = r.BBox
		if box[0] < bounds[0] || box[1] < bounds[1] || box[2] > bounds[2] || box[3] > bounds[3] {
			return box, false
		}
		if end < len(text) && text[end] != '\n' {
			return box, false
		}
		pos = end + 1
		return box, box[0] < box[2] && box[1] < box[3]
	}
	var prevBottom float64
	if head != "" {
		b, ok := line(head)
		prevBottom = b[1]
		if !ok {
			return false
		}
	}

	width, total := 0, 0
	images := true
	wrapped := false
	for rest := strings.TrimSpace(grid); rest != ""; {
		if images && strings.HasPrefix(rest, "<thead>") {
			wrapped = true
			rest = strings.TrimSpace(rest[len("<thead>"):])
		}
		if !strings.HasPrefix(rest, "<tr>") {
			return false
		}
		rest = strings.TrimSpace(rest[len("<tr>"):])
		var bottom, top, right, lowest float64
		cells := 0
		open, close := "<td>", "</td>"
		if wrapped && images {
			open, close = "<th>", "</th>"
		}
		for strings.HasPrefix(rest, open) {
			value, more, found := strings.Cut(rest[len(open):], close)
			if !found || total+cells >= 1024 {
				return false
			}
			rest = strings.TrimSpace(more)
			value = strings.TrimSpace(value)
			if images {
				if value != "![image](image_"+strconv.Itoa(total+cells+1)+".png)" {
					return false
				}
			} else {
				value, valid := sheetLabel(value)
				if !valid {
					return false
				}
				b, ok := line(value)
				// PDF page coordinates increase upwards. Within a row
				// all label boxes must overlap on y and advance on x.
				if !ok || (total != 0 || head != "") && b[3] > prevBottom {
					return false
				}
				if cells == 0 {
					bottom, top, lowest = b[1], b[3], b[1]
				} else {
					if b[0] < right {
						return false
					}
					bottom, top = max(bottom, b[1]), min(top, b[3])
					lowest = min(lowest, b[1])
					if bottom >= top {
						return false
					}
				}
				right = b[2]
			}
			cells++
		}
		if cells == 0 || !strings.HasPrefix(rest, "</tr>") {
			return false
		}
		rest = strings.TrimSpace(rest[len("</tr>"):])
		if wrapped {
			tags := []string{"</thead>", "<tbody>"}
			if !images {
				tags = []string{"</tbody>"}
			}
			for _, t := range tags {
				if !strings.HasPrefix(rest, t) {
					return false
				}
				rest = strings.TrimSpace(rest[len(t):])
			}
			if !images {
				wrapped = false
				if rest != "" {
					for _, t := range []string{"</table>", "<table>"} {
						if !strings.HasPrefix(rest, t) {
							return false
						}
						rest = strings.TrimSpace(rest[len(t):])
					}
					if !strings.HasPrefix(rest, "<thead>") {
						return false
					}
				}
			}
		}
		if images {
			width = cells
		} else {
			if width != cells {
				return false
			}
			prevBottom = lowest
			total += cells
		}
		images = !images
	}
	if !images || total < 4 {
		return false
	}
	if credit != "" {
		b, ok := line(credit)
		if !ok || b[3] > prevBottom {
			return false
		}
		prevBottom = b[1]
	}
	stamp, ok := line(footer)
	if !ok || stamp[3] > prevBottom || pos != len(text)+1 {
		return false
	}
	token, err := decoder.Token()
	return err == nil && token == json.Delim(']') && len(bytes.TrimSpace(regions[decoder.InputOffset():])) == 0
}

// Require exact retention first, then use the SDK to validate all remaining
// structure. A bare angle in noisy text and the reader's stock unchecked
// box are the only extra forms handled here. Never render this as HTML.
func retainedSyntax(old, text string) bool {
	if old != text || len(text) == 0 || len(text) > maxSheetBytes || !utf8.ValidString(text) {
		return false
	}
	const checkbox = `<input type="checkbox" />`
	var check string
	switch {
	case strings.Contains(text, "<") && !strings.Contains(text, ">") && !structuralMarkup.MatchString(text):
		check = strings.ReplaceAll(text, "<", "&lt;")
	case strings.Contains(text, checkbox) && strings.Contains(text, "<table>"):
		// Interpret only a checkbox inside a data cell. The SDK still
		// validates the table itself, including nested or missing tags.
		inCell := false
		for rest := text; ; {
			_, tag, ok := strings.Cut(rest, "<")
			if !ok {
				break
			}
			switch {
			case strings.HasPrefix(tag, "td>"):
				inCell = true
			case strings.HasPrefix(tag, "/td>"):
				inCell = false
			case strings.HasPrefix(tag, checkbox[1:]) && !inCell:
				return false
			}
			rest = tag
		}
		check = strings.ReplaceAll(text, checkbox, "☐")
	default:
		return false
	}
	return evidence.PreserveLiteral(check, check) == nil
}
