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

// Package evidence checks a literal PDF transcript before an index migration.
// Callers bind the two pages to the same immutable PDF and page ordinal.
package evidence

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/net/html"
)

// These ceilings bound the tokenizer and the per-page comparison. An
// unsupported page must be reviewed, never silently truncated.
const maxBytes = 2 << 20
const maxCells = 65536

type cell struct {
	table, row, col  int
	span, text, role string
}
type projection struct {
	body  string
	cells []cell
}

// ErrUnsupportedLiteral means a page could not be compared safely. Callers
// must still hold it for inspection, even if both inputs are byte-identical.
var ErrUnsupportedLiteral = errors.New("unsupported literal comparison")

// PreserveLiteral checks ordered evidence, including repeated words, signs,
// punctuation in numbers, table boundaries and individual cell positions.
// New material is allowed. A retained stamp alone cannot qualify a page.
// Errors contain positions only and may be reported without exposing content.
func PreserveLiteral(before, after string) error {
	old, err := project(before)
	if err != nil {
		return fmt.Errorf("%w: baseline: %w", ErrUnsupportedLiteral, err)
	}
	next, err := project(after)
	if err != nil {
		return fmt.Errorf("%w: candidate: %w", ErrUnsupportedLiteral, err)
	}
	// Pipe-delimited rows lack structured cell coordinates. Do not let
	// inserted fields shift an otherwise matching token sequence.
	if strings.Count(old.body, "|") >= 2 && !sameRows(old.body, next.body) {
		return errors.New("pipe-delimited table changed")
	}
	if !contains(next.body, old.body) {
		return errors.New("literal text lost or reordered")
	}
	i := 0
	for _, prior := range old.cells {
		for i < len(next.cells) && earlier(next.cells[i], prior) {
			i++
		}
		if i == len(next.cells) || earlier(prior, next.cells[i]) || prior.span != next.cells[i].span || prior.role != next.cells[i].role || !sameTokens(next.cells[i].text, prior.text) {
			return fmt.Errorf("table %d row %d column %d lost or changed", prior.table, prior.row, prior.col)
		}
		i++
	}
	return nil
}

func earlier(a, b cell) bool {
	if a.table != b.table {
		return a.table < b.table
	}
	if a.row != b.row {
		return a.row < b.row
	}
	return a.col < b.col
}

// Extra tokens can change a value (for example, a separate minus sign).
// Ordered containment in both directions requires identical cell tokens.
func sameTokens(before, after string) bool {
	return contains(before, after) && contains(after, before)
}

func sameRows(before, after string) bool {
	// Keep row boundaries and ignore differences in spacing within a row.
	for row := range strings.Lines(before) {
		if after == "" {
			return false
		}
		var other string
		other, after, _ = strings.Cut(after, "\n")
		if !sameTokens(row, other) {
			return false
		}
	}
	return strings.TrimSpace(after) == ""
}

func contains(next, old string) bool {
	// Whole tokens prevent 12 from matching 120 or changing a signed value.
	// Keep a single cursor even for grids containing thousands of cells.
	for want := range strings.FieldsSeq(old) {
		for {
			next = strings.TrimLeftFunc(next, unicode.IsSpace)
			if next == "" {
				return false
			}
			n := strings.IndexFunc(next, unicode.IsSpace)
			if n < 0 {
				n = len(next)
			}
			word := next[:n]
			next = next[n:]
			if strings.EqualFold(want, word) {
				break
			}
		}
	}
	return true
}

func project(text string) (projection, error) {
	return projectWithReadingOrder(text, nil)
}

// Only the private comparison view needs the combined reading order. Do
// not allocate a second text buffer for the streaming qualification path.
func projectWithReadingOrder(text string, visible *strings.Builder) (projection, error) {
	var p projection
	if len(text) > maxBytes || !utf8.ValidString(text) {
		return p, errors.New("invalid or oversized literal page")
	}
	var body, content strings.Builder
	var table, row, col int
	var inTable, inRow bool
	var tag, span string
	bad := errors.New("unsupported or malformed table")
	z := html.NewTokenizer(strings.NewReader(text))
	for {
		kind := z.Next()
		if kind == html.ErrorToken {
			if len(z.Raw()) != 0 {
				return p, bad
			}
			if z.Err() != io.EOF {
				return p, z.Err()
			}
			if inTable {
				return p, bad
			}
			break
		}
		if kind == html.TextToken {
			v := string(z.Text())
			if visible != nil {
				visible.WriteString(v)
			}
			if tag != "" {
				content.WriteString(v)
			} else if inTable {
				if strings.TrimSpace(v) != "" {
					return p, bad
				}
			} else {
				body.WriteString(v)
			}
			continue
		}
		if kind == html.CommentToken || kind == html.DoctypeToken {
			return p, errors.New("unsupported literal markup")
		}
		t := z.Token()
		end := kind == html.EndTagToken
		if visible != nil {
			switch t.Data {
			case "table", "th", "td", "tr", "br", "p", "div":
				visible.WriteByte(' ')
			}
		}
		switch t.Data {
		case "table":
			if end {
				if !inTable || inRow || row == 0 {
					return p, bad
				}
				inTable = false
			} else {
				if inTable {
					return p, bad
				}
				table++
				row = 0
				inTable = true
			}
			body.WriteByte(' ')
		case "tr":
			if !inTable || inRow == !end || tag != "" {
				return p, bad
			}
			if !end {
				row++
				col = 0
			} else if col == 0 {
				return p, bad
			}
			inRow = !end
		case "th", "td":
			if !inRow || len(p.cells) >= maxCells {
				return p, bad
			}
			if !end {
				if tag != "" {
					return p, bad
				}
				tag = t.Data
				col++
				r, c := "1", "1"
				for _, a := range t.Attr {
					switch a.Key {
					case "rowspan":
						r = a.Val
					case "colspan":
						c = a.Val
					}
				}
				span = r + "/" + c
			} else {
				if t.Data != tag {
					return p, bad
				}
				p.cells = append(p.cells, cell{table, row, col, span, content.String(), tag})
				content.Reset()
				tag = ""
			}
		case "thead", "tbody", "tfoot", "b", "strong", "em", "i", "span", "u", "sup", "sub":
		case "br", "p", "div":
			if tag != "" {
				content.WriteByte(' ')
			} else {
				body.WriteByte(' ')
			}
		default:
			return p, errors.New("unsupported literal markup")
		}
	}
	p.body = body.String()
	return p, nil
}
