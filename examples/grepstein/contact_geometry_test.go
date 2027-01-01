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
	"strings"
	"testing"
)

func TestPositionedContactLabels(t *testing.T) {
	old := "Gallery\n<table><tr><td>![image](image_1.png)</td><td>![image](image_2.png)</td></tr>" +
		"<tr><td>A1.JPG</td><td>A2.JPG</td></tr>" +
		"<tr><td>![image](image_3.png)</td><td>![image](image_4.png)</td></tr>" +
		"<tr><td>A2.JPG</td><td>A4.JPG</td></tr></table> EFTA00000001"
	text := "Gallery\nA1.JPG\nA2.JPG\nA2.JPG\nA4.JPG\nEFTA00000001"
	boxes := `[{"span":[0,7],"bbox":[0,90,30,100]},
        {"span":[8,14],"bbox":[0,60,20,65]},
        {"span":[15,21],"bbox":[40,61,60,66]},
        {"span":[22,28],"bbox":[0,30,20,35]},
        {"span":[29,35],"bbox":[40,30,60,35]},
        {"span":[36,48],"bbox":[40,0,60,5]}]`
	bounds := []byte("[0,0,80,100]")
	if !sheetPreserved(old, text, []byte(boxes), bounds) {
		t.Fatal("matching row-major transcription")
	}
	for _, bad := range []string{old + embeddedRows + "A1.JPG", strings.Replace(old, "A4.JPG", "A4.JPG<br>1", 1),
		strings.Replace(old, "<td>", "<td colspan=\"1\">", 1), strings.Replace(old, "_1.png", "_4.png", 1),
		strings.Replace(old, "Gallery", "gallery", 1), strings.Replace(old, "A1.JPG", "file", 1)} {
		if sheetPreserved(bad, text, []byte(boxes), bounds) {
			t.Fatal("lost evidence", bad)
		}
	}
	for _, bad := range []string{text + "\n", strings.Replace(text, "A2.JPG\n", "", 1), strings.Replace(text, "A2.JPG", "A3.JPG", 1),
		strings.Replace(text, "A1.JPG\nA2.JPG", "A2.JPG\nA1.JPG", 1), strings.Replace(text, "0001", "0002", 1)} {
		if sheetPreserved(old, bad, []byte(boxes), bounds) {
			t.Fatal("accepted altered transcription")
		}
	}
	for _, bad := range []string{"null", "[]", boxes + "[]", boxes[:len(boxes)-1], strings.Replace(boxes, "15,21", "15,22", 1),
		strings.Replace(boxes, "0,7", "null,7", 1), strings.Replace(boxes, "0,7", "0,7,8", 1), strings.Replace(boxes, "40,61", "19,61", 1),
		strings.Replace(boxes, "0,30,20,35", "0,30,20,61", 1), strings.Replace(boxes, "40,30,60,35", "40,36,60,42", 1),
		strings.Replace(boxes, "40,0,60,5", "40,0,60,55", 1)} {
		if sheetPreserved(old, text, []byte(bad), bounds) {
			t.Fatal("accepted invalid positions", bad)
		}
	}
	for _, bad := range []string{"null", "[]", "[0,0,59,100]", "[0,0,null,100]", "[0,0,80,99]", "[0,0,80,100,200]"} {
		if sheetPreserved(old, text, []byte(boxes), []byte(bad)) {
			t.Fatal("unbound grid", bad)
		}
	}
	withCredit := strings.Replace(old, "</table> ", "</table> 12 ", 1)
	credited := strings.Replace(text, "EFTA", "12\nEFTA", 1)
	newBoxes := strings.Replace(boxes, "[36,48]", `[36,38],"bbox":[0,15,30,20]},{"span":[39,51]`, 1)
	if !sheetPreserved(withCredit, credited, []byte(newBoxes), bounds) || sheetPreserved(withCredit, text, []byte(boxes), bounds) {
		t.Fatal("separate footer line dropped")
	}
	ref := &literalBaseline{pages: []string{old}, sheets: map[int]bool{1: true}}
	set := comparisonSet{primary: ref, secondary: ref}
	if set.needsSheetRegions(0, 10) {
		t.Fatal("strict comparison requested geometry")
	}
	set.availableV1 = true
	if !set.needsSheetRegions(0, 1) || set.needsSheetRegions(1, 10) {
		t.Fatal("wrong projection window")
	}
	if change, _, issue, err := set.assess(1, text, false); err != nil || change == "" || issue != "literal_regression" {
		t.Fatal("text alone cannot resolve a grid", err, issue)
	}
}

func TestRetainedSyntaxRequiresExactTextAndKnownStructure(t *testing.T) {
	check := `<table><tr><td><input type="checkbox" /><br />A</td></tr></table>`
	for _, s := range []string{check, "A<k 3"} {
		if !retainedSyntax(s, s) || retainedSyntax(s, s+"1") {
			t.Fatal("exact retained reading", s)
		}
	}
	for _, s := range []string{"<style>hidden</style>", "<script", check + "<script>x</script>",
		check + `<input type="checkbox" />`, strings.Replace(check, "<td>", `<input type="checkbox" /><td>`, 1), strings.TrimSuffix(check, "</table>"), strings.Replace(check, " />", " checked />", 1)} {
		if retainedSyntax(s, s) {
			t.Fatal("unsafe syntax", s)
		}
	}
}

func TestFailureWorklistNeverLeaksReaderDetails(t *testing.T) {
	for text, kind := range map[string]string{"ABC": "unchanged", "BC": "shorter", "ABD": "changed", "ABCD": "longer"} {
		got := failedReading("ABC", text, "ocr_text failed: ReadOutputTruncated; details; region_recovery=footer_echo; region_calls=1")
		if got.ErrorCode != "ReadOutputTruncated" || got.Recovery != "footer_echo" || got.V1Text != kind {
			t.Fatal(got)
		}
	}
	for _, warning := range []string{"ocr_text failed: private; region_recovery=secret; region_calls=1", "ocr_text failed: DocumentUnresolvedPlus; region_recovery=footer_echo; region_calls=1; extra"} {
		if got := failedReading("A", "B", warning); got.ErrorCode != "" || got.Recovery != "" {
			t.Fatal(got)
		}
	}
}
