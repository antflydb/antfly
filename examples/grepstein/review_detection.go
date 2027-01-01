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

import "encoding/json"

// Only the authenticated comparison for a selected footer can show these
// hints. Neither a missing box nor a clean margin attests to the transcript.
// Keep raw reader output, detector labels and confidence scores private.
type reviewDetection struct {
	Detector string      `json:"detector"`
	Width    int         `json:"width"`
	Height   int         `json:"height"`
	Above    int         `json:"above_footer"`
	Boxes    []reviewBox `json:"boxes,omitempty"`
}

func (g alternateEvidence) reviewDetection() *reviewDetection {
	if g.Width <= 0 || g.Height <= 0 || len(g.Grounding) == 0 || len(g.Grounding) > 2<<20 || g.Warning != "" {
		return nil
	}
	var p struct {
		Version, Width, Height int
		Detector               string
		Detections             []struct {
			Box        reviewBox `json:"bbox"`
			Space      string    `json:"coordinate_space"`
			Confidence *float64
			Text       *string
		}
	}
	if json.Unmarshal([]byte(g.Grounding), &p) != nil || p.Version != 1 || p.Width != g.Width || p.Height != g.Height ||
		len(p.Detector) > 512 || !pinnedScanReader(p.Detector) || len(p.Detections) == 0 || len(p.Detections) > 1024 {
		return nil
	}
	hint := &reviewDetection{Detector: p.Detector, Width: p.Width, Height: p.Height}
	for _, r := range p.Detections {
		b := r.Box
		if r.Space != "image_pixels_top_left" || r.Text == nil || *r.Text != "" || r.Confidence == nil || *r.Confidence < 0 || *r.Confidence > 1 ||
			b[0] < 0 || b[1] < 0 || b[2] <= b[0] || b[3] <= b[1] || b[2] > float64(p.Width) || b[3] > float64(p.Height) {
			return nil
		}
		// This division is a navigation aid only. Include boxes crossing the
		// margin and count every one, even when we cap the displayed locations.
		if b[1] < 0.9*float64(p.Height) {
			hint.Above++
			if len(hint.Boxes) < 8 {
				hint.Boxes = append(hint.Boxes, b)
			}
		}
	}
	return hint
}
