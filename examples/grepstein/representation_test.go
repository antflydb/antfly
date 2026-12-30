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
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"
)

func TestLedgerProjectionPreservesEveryRow(t *testing.T) {
	const head = "<thead><tr style=\"text-align: right;\">"
	const end = "</tr></thead><tbody>"
	const tail = "</tbody></table>\nEFTA00000001" + embeddedRows + "1 01 9 15\n1 02 10 25\n1 03 7 32"
	const a = "<td>1</td><td>02</td><td>10</td><td>25</td></tr>"
	const b = "<td>1</td><td>03</td><td>7</td><td>32</td></tr>"
	const old = frameStart + head + "<th></th><th>1</th><th>01</th><th>9</th><th>15</th>" + end + "<tr><th>0</th>" + a + "<tr><th>1</th>" + b + tail
	const next = frameStart + head + "<th></th><th></th><th></th><th></th>" + end + "<tr><td>1</td><td>01</td><td>9</td><td>15</td></tr><tr>" + a + "<tr>" + b + tail
	if !ledgerPreserved(old, next) {
		t.Fatal("exact four-column rows")
	}
	for _, bad := range []string{
		strings.Replace(old, "<th>0", "<th>1", 1), strings.Replace(old, "<th>01", "<th>1", 1),
		strings.Replace(old, "<td>02", "<td>20", 1), strings.Replace(old, "25", "-25", 1), strings.Replace(old, "EFTA", "EFTB", 1),
		strings.Replace(old, embeddedRows, "", 1), old + " 1", strings.Replace(old, a, b, 1)} {
		if ledgerPreserved(bad, next) {
			t.Fatal("lost source evidence")
		}
	}
	for _, bad := range []string{strings.Replace(next, "<th></th>", "<th>1</th>", 1), strings.Replace(next, a, b, 1), strings.Replace(next, "01", "1", 1), strings.Replace(next, "1 03", "1 04", 1), strings.Replace(next, "</table>", "</table> stamp", 1)} {
		if ledgerPreserved(old, bad) {
			t.Fatal("changed cells")
		}
	}
}

func TestPositionedContactExactLayerAndLayout(t *testing.T) {
	const head = "<table><thead><tr><th>![image](image_1.png)</th><th>![image](image_2.png)</th></tr></thead><tbody>"
	const body = "<tr><td>A1.JPG<br>Red</td><td>A2.JPG</td></tr></tbody></table>"
	const grid = head + body + "<table><thead><tr><th>![image](image_3.png)</th><th>![image](image_4.png)</th></tr></thead><tbody><tr><td>A3.JPG</td><td>A4.JPG</td></tr></tbody></table> EFTA00000001"
	const text = "A1.JPG Red\nA2.JPG\nA3.JPG\nA4.JPG\nEFTA00000001"
	boxes := []byte(`[{"span":[0,10],"bbox":[0,60,20,65]},{"span":[11,17],"bbox":[40,61,60,66]},
 {"span":[18,24],"bbox":[0,30,20,35]},{"span":[25,31],"bbox":[40,30,60,35]},{"span":[32,44],"bbox":[40,0,60,5]}]`)
	bounds := []byte("[0,0,80,100]")
	const layer = "A3.JPG\nA1.JPG\nRed\nA4.JPG\nA2.JPG"
	if !positionedSheet(grid, text, boxes, bounds, false) || !positionedSheet(grid+embeddedRows+layer, text, boxes, bounds, true) {
		t.Fatal("matching grid")
	}
	for _, bad := range []string{"", layer + "\nNote", strings.Replace(layer, "Red", "", 1), strings.Replace(layer, "A4", "A1", 1), layer + "\n+"} {
		if positionedSheet(grid+embeddedRows+bad, text, boxes, bounds, true) {
			t.Fatal("unaccounted layer data")
		}
	}
	if sheetPreserved(strings.Replace(grid, "Red", "red", 1), text, boxes, bounds) {
		t.Fatal("changed caption")
	}
}

func TestReviewDraftGridAndCrops(t *testing.T) {
	const id = "doj-01:EFTA00000027.pdf:p0000001"
	const grid = "<table><tr><td>![image](image_1.png)</td><td>![image](image_2.png)</td><td>![image](image_3.png)</td><td>![image](image_4.png)</td></tr><tr><td>□ +<br>A1.JPG</td><td>A2.JPG</td><td>A3.JPG</td><td>A4.JPG</td></tr></table>"
	const text = "Title\n" + grid + "\nEFTA00000027"
	ref := &literalBaseline{sheets: map[int]bool{1: true}, hybrids: map[int]bool{1: true}, pages: []string{text + embeddedRows + "A2.JPG"}}
	c := &reviewCandidates{WholePage: true, Items: []reviewCandidate{{Text: text}}}
	c.compareOriginal(id, 1, ref)
	if !c.Draftable || c.Match != "grid_and_heading" || strings.Contains(c.Draft, "![") || !strings.Contains(c.Draft, "□ +<br>A1.JPG") || c.Items[0].Text != text {
		t.Fatal("incomplete projection")
	}
	for _, bad := range []string{strings.Replace(text, "Title", "", 1), strings.Replace(text, "□", "", 1), strings.Replace(text, "A2", "A4", 1), strings.Replace(text, "027", "028", 1)} {
		x := &reviewCandidates{WholePage: true, Items: []reviewCandidate{{Text: bad}}}
		x.compareOriginal(id, 1, ref)
		if x.Draftable || x.Draft != "" {
			t.Fatal("partial grid became a draft")
		}
	}
	for _, bad := range []string{"EFTA00000027 EFTA00000028", "see image1.jpg EFTA00000027", "![image](a) EFTA00000027", "EFTA00000028"} {
		if draftEvidence(id, 1, bad) {
			t.Fatal("drafted", bad)
		}
	}
	var g alternateEvidence
	g.Width, g.Height = 500, 900
	g.Recovery.Route, g.Recovery.Calls, g.Recovery.Outcome = "regions", 2, "review"
	g.Recovery.ModelHash = fmt.Sprintf("%x", sha256.Sum256([]byte("alt")))
	g.Grounding = `{"version":1,"width":500,"height":900,"recovery_reader":"alt","draft":"unsafe","v1_match":"exact","draftable":true,"whole_page":true,"candidates":[{"box":[0,0,500,500],"text":"EFTA00000027","detail":{"width":800,"height":800,"dpi":200,"rotation_ccw":90}}]}`
	if got := g.reviewCandidates(); got == nil || got.Draftable || got.WholePage || got.Match != "" || got.Draft != "" {
		t.Fatal("trusted embedded draft or lost crop")
	}
	g.Recovery.Calls = 3
	if got := g.reviewCandidates(); got == nil || got.WholePage || got.Draftable {
		t.Fatal("lost label detail or promoted it")
	}
	g.Recovery.Calls = 1
	g.Warning = "; region_recovery=RecoveryWindowElapsed; region_calls=1"
	if got := g.reviewCandidates(); got == nil || got.WholePage || got.Draftable || len(got.Items) != 1 {
		t.Fatal("lost the only admitted observation")
	}
	for _, calls := range []int{0, 4} {
		g.Recovery.Calls = calls
		if g.reviewCandidates() != nil {
			t.Fatal("unexpected region count")
		}
	}
	g.Recovery.Calls = 1
	g.Grounding = strings.Replace(g.Grounding, "detail", "no_detail", 1)
	if g.reviewCandidates() != nil {
		t.Fatal("band lacks rendering details")
	}
}

func TestProofHint(t *testing.T) {
	if proofHint("caption", "label", "unverified_text_layer") != "compare_rendered_text" || proofHint("□ + +", "□ +", "") != "compare_rating_marks" ||
		proofHint("![Image Description: room]", "EFTA00000027", "") != "check_figure_provenance" || proofHint("EFTA00000027", "B", "") != "check_sparse_marks" {
		t.Fatal("incorrect hint")
	}
}

func TestReviewDraftRequiresIndependentReading(t *testing.T) {
	const id = "doj-01:EFTA00000027.pdf:p0000001"
	const original = "Invoice 754 EFTA00000027"
	c := &reviewCandidates{WholePage: true, Items: []reviewCandidate{{Text: original}}}
	ref := &literalBaseline{pages: []string{original}}
	c.compareOriginal(id, 1, ref)
	if !c.Draftable || c.Match != "exact" {
		t.Fatal("missing matching transcript")
	}
	for _, test := range []struct {
		text string
		ref  *literalBaseline
	}{{original + " (estimate)", ref}, {"Invoice 755 EFTA00000027", ref}, {original, nil}} {
		c.Items[0].Text = test.text
		c.compareOriginal(id, 1, test.ref)
		if c.Draftable || c.Match != "" || c.Draft != "" || c.Items[0].Text != test.text {
			t.Fatal("uncorroborated transcript became a draft or disappeared")
		}
	}
}
