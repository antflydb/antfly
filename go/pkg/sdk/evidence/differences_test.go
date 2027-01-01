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
	"strings"
	"testing"
	"unicode/utf8"
)

func TestCompareLiteral(t *testing.T) {
	for _, tc := range []struct {
		a, b, where string
		n           int
	}{
		{"1|alpha|beta", "1|beta|alpha", "Line 1 field 2", 2},
		{"To [REDACTED]", "To [REDACTED] Jane", "Term", 1},
		{"December 23", "December 28", "Number or identifier", 1},
		{"Drive 146GB", "Drive 14668", "Number or identifier", 1},
		{"Badge SN104", "Badge SN10A", "Number or identifier", 1},
		{"Envelope Note Note", "Envelope Note", "Term", 1},
		{"[ ] Checkbox", "[x] Checkbox", "Term", 2},
		{"<table><tr><td>12</td><td></td></tr></table>", "<table><tr><th>12</th></tr></table>", "Table 1 row 1 column 1", 2},
		{"AA BB", "AA BB", "", 0},
	} {
		d := CompareLiteral(tc.a, tc.b)
		if d.Truncated || d.Unsupported || len(d.Changes) != tc.n || tc.n > 0 && !strings.Contains(d.Changes[0].Location, tc.where) {
			t.Errorf("%s -> %s: %+v", tc.a, tc.b, d)
		}
	}
	if !CompareLiteral("<table>", "A").Unsupported {
		t.Fatal("malformed table silently omitted")
	}
	d := CompareLiteral(strings.Repeat("界", 100)+" "+strings.Repeat("lost ", 200), "")
	if !d.Truncated || len(d.Changes) != maxChanges || !utf8.ValidString(*d.Changes[0].Before) || d.Changes[0].After != nil {
		t.Fatal("unbounded or invalid preview")
	}
}

func TestHeadingLayoutIsOnlyAReviewHint(t *testing.T) {
	const heading = "Title <table><tr><th>Debit</th><th>Credit</th></tr><tr><td></td><td></td></tr></table> AB12"
	const plain = "Title Debit Credit AB12"
	for _, pair := range [][2]string{{heading, plain}, {plain, heading}} {
		d := CompareLiteral(pair[0], pair[1])
		if !d.HeadingLayout || len(d.Changes) == 0 {
			t.Fatal(d)
		}
	}
	if PreserveLiteral(heading, plain) == nil {
		t.Fatal("structural loss passed qualification")
	}
	for _, pair := range [][2]string{
		{heading, "Title debit Credit AB12"}, {heading, "Title Credit Debit AB12"},
		{heading, "Title Debit Credit AB123"}, {heading, "Title Debit Credit AB12 AB12"},
		{strings.Replace(heading, "th>Debit</th", "td>Debit</td", 1), plain},
		{heading + "<table>", plain},
	} {
		if CompareLiteral(pair[0], pair[1]).HeadingLayout {
			t.Fatal(pair)
		}
	}
}
