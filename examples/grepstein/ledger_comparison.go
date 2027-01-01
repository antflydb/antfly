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
	"strconv"
	"strings"
)

const frameStart = `<table border="1" class="dataframe">`

// Republishing a sibling can reclassify the same completed extraction as
// partial because of the invisible PDF layer alone. Only admit that case
// to the exact row comparison. The layer warning still belongs in review.
func ledgerTaskEligible(ocr, native, warning, status string, reasons []string, layer *nativeLayer) bool {
	if ocr == "completed" {
		return hybridWarning(warning)
	}
	return ocr == "partial" && native == "completed" && warning == "ocr_numeric_table_hybrid" &&
		status == "needs_review" && len(reasons) == 1 && reasons[0] == "unverified_text_layer" &&
		layer.corroboratable()
}

// Only recognize the two exact numeric dataframe encodings produced by
// older readers. Consume every cell in lockstep with the PDF row stream.
// Headers, empty cells, row labels and leading zeroes remain significant
// in every other layout. Never use this projection as a new transcript.
func ledgerPreserved(old, next string) bool {
	if len(old) > maxSheetBytes || len(next) > maxSheetBytes {
		return false
	}
	before, rows, ok := strings.Cut(old, embeddedRows)
	after, other, found := strings.Cut(next, embeddedRows)
	if !ok || !found || rows == "" || rows != other {
		return false
	}
	left, right := frameCursor(before), frameCursor(after)
	for _, f := range []*frameCursor{&left, &right} {
		if !f.take(frameStart) || !f.take("<thead>") || !f.take("<tr style=\"text-align: right;\">") {
			return false
		}
	}
	if !left.take("<th></th>") {
		return false
	}
	n := 0
	for row := range strings.SplitSeq(rows, "\n") {
		if n >= 4096 {
			return false
		}
		if n != 0 && (!left.take("<tr>") || !left.cell("th", strconv.Itoa(n-1))) {
			return false
		}
		if n == 0 {
			for range 4 {
				if !right.take("<th></th>") {
					return false
				}
			}
			if !right.body() {
				return false
			}
		}
		if !right.take("<tr>") {
			return false
		}
		tag := "td"
		if n == 0 {
			tag = "th"
		}
		columns := 0
		for number := range strings.SplitSeq(row, " ") {
			if columns == 4 || len(number) == 0 || len(number) > 32 {
				return false
			}
			for i := range len(number) {
				if number[i] < '0' || number[i] > '9' {
					return false
				}
			}
			if !left.cell(tag, number) || !right.cell("td", number) {
				return false
			}
			columns++
		}
		if columns != 4 || !right.take("</tr>") {
			return false
		}
		if n == 0 {
			if !left.body() {
				return false
			}
		} else if !left.take("</tr>") {
			return false
		}
		n++
	}
	if n < 3 || !left.finish() || !right.finish() {
		return false
	}
	stamp := strings.TrimSpace(string(left))
	return literalStamp.MatchString(stamp) && stamp == strings.TrimSpace(string(right))
}

type frameCursor string

func (f *frameCursor) take(tag string) bool {
	rest, ok := strings.CutPrefix(strings.TrimLeft(string(*f), " \n\t\r"), tag)
	if ok {
		*f = frameCursor(rest)
	}
	return ok
}

func (f *frameCursor) cell(tag, value string) bool {
	return f.take("<" + tag + ">" + value + "</" + tag + ">")
}
func (f *frameCursor) body() bool   { return f.take("</tr>") && f.take("</thead>") && f.take("<tbody>") }
func (f *frameCursor) finish() bool { return f.take("</tbody>") && f.take("</table>") }

func hybridWarning(w string) bool {
	for item := range strings.SplitSeq(w, ";") {
		if strings.TrimSpace(item) == "ocr_numeric_table_hybrid" {
			return true
		}
	}
	return false
}
