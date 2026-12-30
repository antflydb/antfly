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
	"encoding/json"
	"strings"
	"testing"
)

func TestDetectionHintsRequireBoundedPixelEvidence(t *testing.T) {
	const det = "org/reader@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const body = `{"version":1,"width":80,"height":100,"detector":"` + det + `","detections":[`
	const lower = `{"bbox":[0,90,8,98],"confidence":0.8,"coordinate_space":"image_pixels_top_left","label":"private","text":""}`
	const above = `{"bbox":[1,89,30,97],"confidence":0.7,"coordinate_space":"image_pixels_top_left","text":""}`
	g := alternateEvidence{Width: 80, Height: 100, Grounding: body + lower + `]}`}
	if hint := g.reviewDetection(); hint == nil || hint.Above != 0 || len(hint.Boxes) != 0 {
		t.Fatalf("lower margin %+v", hint)
	}
	g.Grounding = body + strings.Repeat(above+",", 10) + lower + `]}`
	hint := g.reviewDetection()
	if hint == nil || hint.Above != 10 || len(hint.Boxes) != 8 || hint.Detector != det {
		t.Fatalf("unbounded or missing hints %+v", hint)
	}
	raw, err := json.Marshal(hint)
	if err != nil || strings.Contains(string(raw), "private") || strings.Contains(string(raw), "confidence") {
		t.Fatal("raw evidence escaped")
	}
	for _, bad := range []string{body + `]}`, body + above + `,{}` + `]}`, strings.Replace(g.Grounding, `"text":""`, `"text":null`, 1), strings.Replace(g.Grounding, "1,89", "1,null", 1), strings.Replace(g.Grounding, "1,89", "1,89,90", 1), strings.Replace(g.Grounding, "30,97", "90,97", 1), strings.Replace(g.Grounding, "0.7", "null", 1), strings.Replace(g.Grounding, "image_pixels_top_left", "pdf_points", 1), strings.Replace(g.Grounding, det, "latest", 1), strings.Replace(g.Grounding, "80", "81", 1)} {
		changed := g
		changed.Grounding = bad
		if changed.reviewDetection() != nil {
			t.Fatal("accepted invalid evidence")
		}
	}
}
