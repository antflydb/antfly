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
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func ledgerFrames() (old, next, a, b string) {
	const head = "<thead><tr style=\"text-align: right;\">"
	const end = "</tr></thead><tbody>"
	const tail = "</tbody></table>\nEFTA00000001" + embeddedRows + "1 01 9 15\n1 02 10 25\n1 03 7 32"
	a = "<td>1</td><td>02</td><td>10</td><td>25</td></tr>"
	b = "<td>1</td><td>03</td><td>7</td><td>32</td></tr>"
	old = frameStart + head + "<th></th><th>1</th><th>01</th><th>9</th><th>15</th>" + end + "<tr><th>0</th>" + a + "<tr><th>1</th>" + b + tail
	next = frameStart + head + "<th></th><th></th><th></th><th></th>" + end + "<tr><td>1</td><td>01</td><td>9</td><td>15</td></tr><tr>" + a + "<tr>" + b + tail
	return old, next, a, b
}

func TestLedgerProjectionPreservesEveryRow(t *testing.T) {
	old, next, a, b := ledgerFrames()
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

func TestPartialLedgerAvailabilityKeepsReviewEvidence(t *testing.T) {
	old, next, _, _ := ledgerFrames()
	for _, tc := range []string{"reclassified", "complete policy", "different cell", "missing stamp", "unrelated reason", "extra warning", "missing diagnostics", "incomplete native", "missing native task", "reviewed", "not a ledger"} {
		t.Run(tc, func(t *testing.T) {
			row := scanPageForTest()
			p := row["provenance"].(map[string]any)
			p["method"], p["ocr_used"], p["extraction_status"], p["extraction_warning"] = "ocr_text", true, "completed", "ocr_numeric_table_hybrid"
			p["tasks"].(map[string]any)["ocr"] = "partial"
			quality := p["quality"].(map[string]any)
			quality["status"], quality["reasons"] = "needs_review", []string{"unverified_text_layer"}
			row["text"] = next
			delete(p, "ocr_output_quality")
			refs := comparisonSet{
				primary:     &literalBaseline{pages: []string{old}, ledgers: map[int]bool{1: true}},
				secondary:   &literalBaseline{pages: []string{next}},
				availableV1: tc != "complete policy", checkDecisions: true,
			}
			switch tc {
			case "different cell":
				row["text"] = strings.Replace(next, "<td>02", "<td>20", 1)
			case "missing stamp":
				row["text"] = strings.Replace(next, "EFTA00000001", "", 1)
			case "unrelated reason":
				quality["reasons"] = []string{"unverified_text_layer", "redaction_marker"}
			case "extra warning":
				p["extraction_warning"] = "ocr_numeric_table_hybrid;ocr_output_limit"
			case "missing diagnostics":
				delete(p, "native_text_diagnostics")
			case "incomplete native":
				p["native_text_diagnostics"].(map[string]any)["extraction_complete"] = false
			case "missing native task":
				delete(p["tasks"].(map[string]any), "native_text")
			case "reviewed":
				quality["partial_review"] = true
			case "not a ledger":
				refs.primary.ledgers = nil
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := json.Marshal(row)
				fmt.Fprintf(w, `{"responses":[{"status":200,"hits":{"hits":[{"_id":"one","_source":%s}]}}]}`, raw)
			}))
			defer srv.Close()
			reviewed := false
			check := func(n int, text, reason string, proof reviewProof) error {
				reviewed = true
				if proof.allowMissing != (tc == "reclassified") {
					t.Fatalf("unexpected availability for %q, primary issue %q", reason, proof.primaryIssue)
				}
				if tc == "reclassified" {
					change, binding, issue, err := refs.assess(1, next, false)
					if err != nil || n != 1 || text != next || reason != "unverified_text_layer" || issue != "literal_regression" || proof.primaryIssue != "" || proof.Change != change || change == "" || proof.Comparison != binding || binding == "" {
						t.Fatalf("lost review evidence: %q change %q issue %q, %v", reason, proof.Change, issue, err)
					}
				}
				return nil
			}
			_, err := walkLiteralPages(t.Context(), srv.Client(), srv.URL+"/tables/source", "doc", p["source_url"].(string), 1, corpusProfile{Evidence: pdfPageEvidence}, correctedUnits, nil, 1, true, nil, nil, check, nil, refs)
			if err != nil || !reviewed {
				t.Fatalf("expected review callback: %v", err)
			}
		})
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
	c.compareOriginal(id, 1, ref, "prior EFTA00000027")
	if !c.Draftable || c.Match != "grid_and_heading" || strings.Contains(c.Draft, "![") || !strings.Contains(c.Draft, "□ +<br>A1.JPG") || c.Items[0].Text != text {
		t.Fatal("incomplete projection")
	}
	// A second reader can return empty photo cells directly. The
	// projection still requires a validated sequential legacy grid.
	clean := c.Draft
	for _, layer := range []string{"A2.JPG\nA2.JPG", "A1.JPG\nNew note", "□ ++", ""} {
		old := *ref
		old.pages = []string{text + embeddedRows + layer}
		c.compareOriginal(id, 1, &old, "prior EFTA00000027")
		if c.Draftable || c.Draft != "" || c.Match != "grid_and_heading" {
			t.Fatal("a draft could drop evidence from the embedded layer")
		}
	}
	for _, full := range []bool{true, false} {
		ready := &reviewCandidates{WholePage: full, Items: []reviewCandidate{{Text: clean}}}
		ready.compareOriginal(id, 1, ref, "prior EFTA00000027")
		if ready.Match != "grid_and_heading" || ready.Draftable != full || (full && ready.Draft != clean) || (!full && ready.Draft != "") {
			t.Fatalf("wrong preprojected grid evidence: %+v", ready)
		}
	}
	for _, tc := range []struct{ prior, next string }{
		{text, strings.Replace(clean, "<td></td>", "<td>![image](image_1.png)</td>", 1)},
		{text, strings.Replace(clean, "<td></td>", "", 1)},
		{text, strings.Replace(clean, "□", "O", 1)},
		{text, strings.Replace(clean, "A2.JPG", "A3.JPG", 1)},
		{text, strings.Replace(clean, "EFTA00000027", "EFTA00000028", 1)},
		{text, clean + " invented note"},
		{strings.Replace(text, "image_3.png", "image_2.png", 1), clean},
		{strings.Replace(text, "image_3.png", "image_7.png", 1), clean},
		{strings.Replace(text, "image_3.png", "other.png", 1), clean},
	} {
		base := &literalBaseline{sheets: map[int]bool{1: true}, pages: []string{tc.prior}}
		ready := &reviewCandidates{WholePage: true, Items: []reviewCandidate{{Text: tc.next}}}
		ready.compareOriginal(id, 1, base, "prior EFTA00000027")
		if ready.Match != "" || ready.Draftable || ready.Draft != "" {
			t.Fatalf("accepted mismatched projection: %+v", tc)
		}
	}
	for _, bad := range []string{strings.Replace(text, "Title", "", 1), strings.Replace(text, "□", "", 1), strings.Replace(text, "A2", "A4", 1), strings.Replace(text, "027", "028", 1)} {
		x := &reviewCandidates{WholePage: true, Items: []reviewCandidate{{Text: bad}}}
		x.compareOriginal(id, 1, ref, "prior EFTA00000027")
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
	c.compareOriginal(id, 1, ref, "prior EFTA00000027")
	if !c.Draftable || c.Match != "exact" {
		t.Fatal("missing matching transcript")
	}
	for _, test := range []struct {
		text string
		ref  *literalBaseline
	}{{original + " (estimate)", ref}, {"Invoice 755 EFTA00000027", ref}, {original, nil}} {
		c.Items[0].Text = test.text
		c.compareOriginal(id, 1, test.ref, "prior EFTA00000027")
		if c.Draftable || c.Match != "" || c.Draft != "" || c.Items[0].Text != test.text {
			t.Fatal("uncorroborated transcript became a draft or disappeared")
		}
	}
}

func TestReviewDraftMatchesNativeEditRules(t *testing.T) {
	const id = "doj-01:EFTA00000027.pdf:p0000001"
	const original = "prior\nEFTA00000027"
	binding := &pageVerification{Artifact: correctedUnits, Page: 1, First: 1, Generation: "2", Comparison: strings.Repeat("a", 64), PDF: strings.Repeat("b", 64), Text: reviewHash([]byte(original)), Fingerprint: "fp"}
	event := reviewEvent{ID: id, Page: 1, Event: strings.Repeat("c", 64), reviewCommand: reviewCommand{Action: "correct", Verification: binding}}
	for _, tc := range []struct {
		value string
		ok    bool
	}{
		{"Check\r\nEFTA00000027", true},
		{"見出し\nEFTA00000027", true},
		{"Visible ![caption] here\nEFTA00000027", false},
		{"<Img12>\nEFTA00000027", false},
		{"</iMG1>\nEFTA00000027", false},
		{"Damaged\ufffd\nEFTA00000027", false},
		{"Damaged\x00\nEFTA00000027", false},
		{"Anything EFTA00000027", false},
		{"Anything\n\u00a0EFTA00000027", false},
		{"Anything\nEFTA00000027\nEFTA00000027", false},
	} {
		alt := &reviewCandidates{WholePage: true, Items: []reviewCandidate{{Text: tc.value}}}
		alt.compareOriginal(id, 1, &literalBaseline{pages: []string{tc.value}}, original)
		event.Transcript = tc.value
		_, err := event.replacement(original, reviewEvent{})
		if alt.Draftable != tc.ok || (err == nil) != tc.ok || alt.Items[0].Text != tc.value {
			t.Errorf("draft %v, edit %v for %q", alt.Draftable, err, tc.value)
		}
	}
	if editableLiteral(" -- \n") || editableLiteral(strings.Repeat("a", 65537)) || repairStamp("ABC"+strings.Repeat("0", 30)) != "" {
		t.Fatal("unpublishable edit or oversized stamp")
	}
}
