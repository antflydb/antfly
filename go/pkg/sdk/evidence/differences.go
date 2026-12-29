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

package evidence

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// LiteralDifferences contains untrusted document content. Only return it to
// authorized reviewers. It never participates in qualification or retention.
type LiteralDifferences struct {
	// Diagnostic only. A row containing populated data must never be
	// reported as an empty layout or silently exempted from review.
	HeadingLayout bool            `json:"heading_layout,omitempty"`
	Changes       []LiteralChange `json:"changes,omitempty"`
	Truncated     bool            `json:"truncated,omitempty"`
	Unsupported   bool            `json:"unsupported,omitempty"`
}

type LiteralChange struct {
	Location string  `json:"location"`
	Before   *string `json:"before"`
	After    *string `json:"after"`
}

const maxChanges = 128

func (d *LiteralDifferences) add(where string, before, after *string) bool {
	if len(d.Changes) == maxChanges {
		d.Truncated = true
		return false
	}
	clip := func(s *string) *string {
		if s == nil || len(*s) <= 256 {
			return s
		}
		d.Truncated = true
		n := 256
		for !utf8.RuneStart((*s)[n]) {
			n--
		}
		part := (*s)[:n] + "…"
		return &part
	}
	d.Changes = append(d.Changes, LiteralChange{where, clip(before), clip(after)})
	return true
}

// CompareLiteral describes differences between a frozen and a current reading.
// The bounded lookahead resynchronizes after insertions without a quadratic
// alignment matrix. A nil value means absent, distinct from an empty cell.
func CompareLiteral(before, after string) (d LiteralDifferences) {
	if before == after {
		return
	}
	var aText, bText strings.Builder
	left, err := projectWithReadingOrder(before, &aText)
	right, other := projectWithReadingOrder(after, &bText)
	if err != nil || other != nil {
		d.Unsupported = true
		return
	}
	if (len(left.cells) == 0) != (len(right.cells) == 0) {
		grid := left.cells
		if len(grid) == 0 {
			grid = right.cells
		}
		headingsOnly := true
		for _, c := range grid {
			if c.role != "th" && strings.TrimSpace(c.text) != "" {
				headingsOnly = false
				break
			}
		}
		if headingsOnly && !strings.ContainsAny(left.body, "|\t") && !strings.ContainsAny(right.body, "|\t") {
			x, y := aText.String(), bText.String()
			d.HeadingLayout = strings.TrimSpace(x) != "" && sameVisibleWords(x, y)
		}
	}
	for i, j := 0, 0; i < len(left.cells) || j < len(right.cells); {
		var ref cell
		var a, b *string
		if j == len(right.cells) || i < len(left.cells) && earlier(left.cells[i], right.cells[j]) {
			ref = left.cells[i]
			a = cellLabel(ref)
			i++
		} else if i == len(left.cells) || earlier(right.cells[j], left.cells[i]) {
			ref = right.cells[j]
			b = cellLabel(ref)
			j++
		} else {
			ref = left.cells[i]
			other := right.cells[j]
			i++
			j++
			if ref == other {
				continue
			}
			a, b = cellLabel(ref), cellLabel(other)
		}
		if !d.add(fmt.Sprintf("Table %d row %d column %d", ref.table, ref.row, ref.col), a, b) {
			return
		}
	}
	if strings.Count(left.body, "|") >= 2 || strings.Count(right.body, "|") >= 2 {
		// Preserve pipe-grid row boundaries, even when the same tokens move.
		for row := 1; left.body != "" || right.body != ""; row++ {
			var a, b string
			a, left.body, _ = strings.Cut(left.body, "\n")
			b, right.body, _ = strings.Cut(right.body, "\n")
			if a == b {
				continue
			}
			ai, bi := true, true
			for col := 1; ai || bi; col++ {
				var av, bv *string
				if ai {
					var v string
					v, a, ai = strings.Cut(a, "|")
					av = &v
				}
				if bi {
					var v string
					v, b, bi = strings.Cut(b, "|")
					bv = &v
				}
				if av != nil && bv != nil && *av == *bv {
					continue
				}
				if !d.add(fmt.Sprintf("Line %d field %d", row, col), av, bv) {
					return
				}
			}
		}
	} else {
		words := func(body string) []string {
			var out []string
			for v := range strings.FieldsSeq(body) {
				if len(out) == maxCells {
					d.Truncated = true
					break
				}
				out = append(out, v)
			}
			return out
		}
		a, b := words(left.body), words(right.body)
		for i, j := 0, 0; i < len(a) || j < len(b); {
			if i < len(a) && j < len(b) && a[i] == b[j] {
				i++
				j++
				continue
			}
			var av, bv *string
			if i < len(a) {
				av = &a[i]
			}
			if j < len(b) {
				bv = &b[j]
			}
			if av != nil && bv != nil {
				for k := 1; k <= 8; k++ {
					del, ins := i+k < len(a) && a[i+k] == *bv, j+k < len(b) && b[j+k] == *av
					if del || ins {
						if del && !ins {
							bv = nil
						}
						if ins && !del {
							av = nil
						}
						break
					}
				}
			}
			kind := "Term"
			if (av != nil && strings.IndexFunc(*av, unicode.IsDigit) >= 0) || (bv != nil && strings.IndexFunc(*bv, unicode.IsDigit) >= 0) {
				kind = "Number or identifier"
			}
			if !d.add(fmt.Sprintf("%s at word %d / %d", kind, i+1, j+1), av, bv) {
				return
			}
			if av != nil {
				i++
			}
			if bv != nil {
				j++
			}
		}
	}
	if len(d.Changes) == 0 {
		d.add("Spacing or markup", &before, &after)
	}
	return
}

func cellLabel(c cell) *string {
	value := c.role + " " + c.span + " " + c.text
	return &value
}

// Compare exact token bytes in order. Case, signs and multiplicity matter.
func sameVisibleWords(a, b string) bool {
	for word := range strings.FieldsSeq(a) {
		b = strings.TrimLeftFunc(b, unicode.IsSpace)
		if !strings.HasPrefix(b, word) {
			return false
		}
		b = b[len(word):]
		if b != "" {
			r, _ := utf8.DecodeRuneInString(b)
			if !unicode.IsSpace(r) {
				return false
			}
		}
	}
	return strings.TrimSpace(b) == ""
}
