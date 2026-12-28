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
	"errors"
	"strings"
	"testing"
)

func TestPreserveLiteral(t *testing.T) {
	const stamp = "ABCD00112233"
	const table = "<table><tr><th>item</th><th>qty</th></tr><tr><td>A</td><td>10</td></tr></table>"
	for _, tc := range []struct {
		old, next string
		ok        bool
	}{
		{"front label " + stamp, "Front\nlabel more " + stamp, true},
		{"label label " + stamp, "label " + stamp, false},
		{"Label " + stamp, stamp, false},
		{"12 45", "45 12", false},
		{"| 1 | 2 |", "| 1 | 3 | 2 |", false},
		{"| 1 |\n| 2 |", "| 1 | | 2 |", false},
		{"| 1 | 2 |", "|  1 | 2  |", true},
		{"<invoice", "", false},
		{"-45.61", "45.61", false},
		{"東京 123", "東京 1234", false},
		{table + stamp, stamp, false},
		{table, strings.Replace(table, "10", "", 1), false},
		{table, strings.Replace(table, "10", "- 10", 1), false},
		{table, strings.Replace(table, "10", "10 000", 1), false},
		{table, strings.ReplaceAll(table, "th>", "td>"), false},
		{table, strings.Replace(table, "10", "  10 ", 1), true},
		{table, strings.Replace(table, "A</td><td>10", "10</td><td>A", 1), false},
		{table, strings.Replace(table, "<td>", "<td colspan='2'>", 1), false},
		{table, table + " " + stamp, true},
		{"label", "<img alt='label'>", false},
		{"a", "<table><td>a</td></table>", false},
		{"a", strings.Repeat("a", maxBytes+1), false},
	} {
		if err := PreserveLiteral(tc.old, tc.next); (err == nil) != tc.ok {
			t.Errorf("before %q: %v", tc.old, err)
		}
	}
}

func TestUnsupportedLiteralIsNotEvidenceOfLoss(t *testing.T) {
	for _, inputs := range [][2]string{{"<invoice", "<invoice"}, {"123", "<table>"}, {strings.Repeat("x", maxBytes+1), "123"}} {
		if !errors.Is(PreserveLiteral(inputs[0], inputs[1]), ErrUnsupportedLiteral) {
			t.Fatal("missing unsupported comparison error")
		}
	}
	if err := PreserveLiteral("123 456", "123"); err == nil || errors.Is(err, ErrUnsupportedLiteral) {
		t.Fatalf("expected literal loss, got %v", err)
	}
}
