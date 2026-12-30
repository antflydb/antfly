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
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

type pageRegion struct {
	BBox [4]float64 `json:"bbox"`
}

type pageRegionsList []pageRegion

// The outer JSON decoder validates the complete value. Decode only the
// visible prefix so dense pages cannot expand into unbounded Go slices.
func (regions *pageRegionsList) UnmarshalJSON(raw []byte) error {
	if bytes.Equal(raw, []byte("null")) {
		*regions = nil
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('[') {
		return errors.New("invalid text regions")
	}
	*regions = nil
	for len(*regions) < 128 && dec.More() {
		var region pageRegion
		if err := dec.Decode(&region); err != nil {
			return err
		}
		*regions = append(*regions, region)
	}
	return nil
}

// Only the selected page crosses the admin boundary. The stored evidence
// includes descriptions and raw detector metadata. Neither is a proposed edit.
type reviewDetail struct {
	Width        int    `json:"width"`
	Height       int    `json:"height"`
	DPI          int    `json:"dpi"`
	Rotation     int    `json:"rotation_ccw"`
	Code         string `json:"code128,omitempty"`
	Corroborated bool   `json:"corroborated"`
}

// Native candidate boxes are four pixel coordinates. json.Unmarshal into
// numbers treats null as zero and fixed arrays silently drop extra values.
// Neither may turn a partial box into evidence for a whole page.
type reviewBox [4]float64

func (b *reviewBox) UnmarshalJSON(raw []byte) error {
	var values [5]json.RawMessage
	if err := json.Unmarshal(raw, &values); err != nil {
		return err
	}
	if values[4] != nil {
		return errors.New("extra review coordinate")
	}
	for i := range b {
		if len(values[i]) == 0 || bytes.Equal(values[i], []byte("null")) {
			return errors.New("missing review coordinate")
		}
		if err := json.Unmarshal(values[i], &b[i]); err != nil {
			return err
		}
	}
	return nil
}

type reviewCandidate struct {
	Detail *reviewDetail `json:"detail,omitempty"`
	Box    reviewBox     `json:"box"`
	Text   string        `json:"text"`
}
type reviewCandidates struct {
	Incomplete bool              `json:"incomplete,omitempty"`
	Match      string            `json:"v1_match,omitempty"`
	Draft      string            `json:"draft,omitempty"`
	Draftable  bool              `json:"draftable,omitempty"`
	WholePage  bool              `json:"whole_page,omitempty"`
	Width      int               `json:"width"`
	Height     int               `json:"height"`
	Reader     string            `json:"recovery_reader"`
	Items      []reviewCandidate `json:"candidates"`
}

// Match ocr_region_recovery.containsCode. A partial serial number
// cannot confirm a barcode, even on a previously published page.
func containsBarcode(text, code string) bool {
	if code == "" {
		return false
	}
	alnum := func(c byte) bool {
		return '0' <= c && c <= '9' || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
	}
	for start := 0; start < len(text); {
		offset := strings.Index(text[start:], code)
		if offset < 0 {
			return false
		}
		i := start + offset
		end := i + len(code)
		if (i == 0 || !alnum(text[i-1])) && (end == len(text) || !alnum(text[end])) {
			return true
		}
		start = i + 1
	}
	return false
}

// Do not let an embedded model assertion authorize a draft. The normal
// document check intentionally allows references to other pages in prose.
// A one-click draft has a stricter identity and markup requirement.
func draftEvidence(id string, page int, text string) bool {
	if !stampedWindow.MatchString(id) || !editableLiteral(text) || candidateEvidence(id, page, text) != nil {
		return false
	}
	stamps := pageStamp.FindAllString(text, -1)
	for _, stamp := range stamps {
		if stamp != stamps[0] {
			return false
		}
	}
	return len(stamps) > 0 && !syntheticName.MatchString(text)
}

// Only the private comparison has the original grid. Detail reads may
// match its cells but can never supply a complete transcript draft.
func (c *reviewCandidates) compareOriginal(id string, page int, ref *literalBaseline, current string) {
	if c == nil {
		return
	}
	// Draft eligibility belongs to this comparison. A correct stamp alone
	// does not corroborate a number or exclude generated commentary.
	c.Match, c.Draft, c.Draftable = "", "", false
	if ref == nil || page < 1 || page > len(ref.pages) || len(c.Items) != 1 {
		return
	}
	text := c.Items[0].Text
	old := ref.pages[page-1]
	if c.WholePage && text == old && draftEvidence(id, page, text) {
		c.Match, c.Draftable = "exact", preservesRepairStamp(current, text)
		return
	}
	if !ref.sheets[page] || len(old) > maxSheetBytes {
		return
	}
	prior, extra, layer := strings.Cut(old, embeddedRows)
	if layer != ref.hybrids[page] {
		return
	}
	body, tail, ok := strings.Cut(prior, "<table>")
	grid, footer, end := strings.Cut(tail, "</table>")
	heading, rest, found := strings.Cut(text, "<table>")
	cells, stamp, closed := strings.Cut(rest, "</table>")
	if !ok || !end || !found || !closed || !literalStamp.MatchString(strings.TrimSpace(footer)) || strings.TrimSpace(footer) != strings.TrimSpace(stamp) {
		return
	}
	// The whole-page reader may already have left the synthetic image
	// slots empty. Derive that exact representation from the frozen grid
	// alone. Never strip arbitrary links or mixed placeholders from the
	// proposed text. Every other byte, including rating marks, must match.
	ix := 0
	projected := attachmentCell.ReplaceAllStringFunc(grid, func(token string) string {
		ix++
		if token != "<td>![image](image_"+strconv.Itoa(ix)+".png)</td>" {
			return token
		}
		return "<td></td>"
	})
	if ix < 4 || (cells != grid && cells != projected) || strings.Contains(projected, "![") || len(numberedPhoto.FindAllStringIndex(projected, ix+1)) != ix {
		return
	}
	value := heading + "<table>" + projected + "</table>" + stamp
	if !draftEvidence(id, page, value) {
		return
	}
	c.Match = "grid_only"
	if body != heading {
		return
	}
	c.Match = "grid_and_heading"
	if c.WholePage && preservesRepairStamp(current, value) && (!layer || sheetLayerCovered(grid, extra, false)) {
		c.Draftable = true
		c.Draft = value
	}
}

// The lightweight traversal must request the same completed slots that
// the private preview accepts, including a partially completed retry.
func (g alternateEvidence) observedCrops() int {
	if g.Recovery.Outcome == "review" {
		return g.Recovery.Calls
	}
	if g.Recovery.Route != "detected" {
		return 0
	}
	_, completed := recoveryProgress(g.Warning, g.Recovery)
	return completed
}

func (g alternateEvidence) reviewCandidates() *reviewCandidates {
	receipt := g.Recovery
	plain := receipt.Route == "quality_retry" && receipt.Calls <= 2
	// The first band can be the only admitted read if preparation of
	// the second band failed. Require a bound detail and a review receipt
	// even in that case. Never turn a band into a full-page suggestion.
	bands := receipt.Route == "regions" && receipt.Calls <= 3
	if (!plain && receipt.Route != "detected" && !bands) || receipt.Calls < 1 || receipt.Calls > 8 || len(g.Grounding) == 0 || len(g.Grounding) > 2<<20 {
		return nil
	}
	// Detected crops can resume at the interrupted slot. The failed
	// receipt belongs to the retry cursor. Preserve it, and expose only
	// observations from earlier completed slots to the private preview.
	observed := g.observedCrops()
	if observed == 0 {
		return nil
	}
	incomplete := receipt.Outcome != "review"
	var page struct {
		Version int `json:"version"`
		reviewCandidates
	}
	if json.Unmarshal([]byte(g.Grounding), &page) != nil || page.Version != 1 || page.Width <= 0 || page.Height <= 0 || page.Width != g.Width || page.Height != g.Height || len(page.Items) == 0 || len(page.Items) > observed || len(page.Reader) == 0 || len(page.Reader) > 1024 {
		return nil
	}
	if fmt.Sprintf("%x", sha256.Sum256([]byte(page.Reader))) != receipt.ModelHash {
		return nil
	}
	// A contextual retry follows one rejected detail. Only the original
	// full-page frame can supply a suggestion on that second call.
	if plain && (len(page.Items) != 1 || receipt.Calls == 2 && page.Items[0].Detail != nil) {
		return nil
	}
	for _, item := range page.Items {
		b := item.Box
		if len(item.Text) > 8192 || strings.TrimSpace(item.Text) == "" {
			return nil
		}
		if bands && item.Detail == nil {
			return nil
		}
		if d := item.Detail; d != nil && (d.Width <= 0 || d.Height <= 0 || d.Width > 8192 || d.Height > 8192 || d.DPI <= 0 || d.DPI > 600 || d.Rotation < 0 || d.Rotation > 270 || d.Rotation%90 != 0 || len(d.Code) > 96 || d.Corroborated && !containsBarcode(item.Text, d.Code)) {
			return nil
		}
		if plain && item.Detail == nil && (b[0] != 0 || b[1] != 0 || b[2] != float64(page.Width) || b[3] != float64(page.Height)) {
			return nil
		}
		if b[0] < 0 || b[1] < 0 || b[2] <= b[0] || b[3] <= b[1] || b[2] > float64(page.Width) || b[3] > float64(page.Height) {
			return nil
		}
	}
	// A detector crop can span the raster. Derive this from the validated
	// receipt and geometry, never a flag embedded in the reader output.
	page.Incomplete = incomplete
	page.WholePage = plain && page.Items[0].Detail == nil
	// The embedded frame is model output. It cannot authorize a draft.
	page.Draftable = false
	page.Match, page.Draft = "", ""
	return &page.reviewCandidates
}

// Older publications could accept a retained transcript by comparing it
// only to the primary (often just a footer). Validate the private alternate
// even when both previous generations agree with the searchable text.
func needsAlternate(method, status, outcome string) bool {
	return method == "ocr_retained" && (status == "accepted" || status == "recovered") && (outcome == "review" || outcome == "")
}

func (g alternateEvidence) alternateDisagrees(text string) bool {
	switch g.Recovery.Outcome {
	case "":
		// A preflight failure may have left only a warning. A retained
		// literal always has a grounding frame. Without a receipt the
		// frame must establish that there is no unaccounted suggestion.
		if g.Recovery != (recoveryReceipt{}) || strings.Contains(g.Warning, "; region_recovery=") || len(g.Grounding) > 2<<20 {
			return true
		}
		var frame struct {
			Version int
			Reader  string     `json:"recovery_reader"`
			Items   []struct{} `json:"candidates"`
		}
		return json.Unmarshal([]byte(g.Grounding), &frame) != nil || frame.Version != 1 || frame.Reader != "" || len(frame.Items) != 0
	case "recovered":
		// A successful recovery is already part of the reading. Reject
		// incomplete receipts instead of trusting the outcome alone.
		switch g.Recovery.Route {
		case "regions", "photo", "contact_sheet", "quality_retry", "detected":
			return g.Recovery.Calls < 1 || g.Recovery.Calls > 8 || !reviewDigest.MatchString(g.Recovery.ModelHash)
		default:
			return true
		}
	case "review":
		candidates := g.reviewCandidates()
		if candidates == nil || g.Recovery.Route != "quality_retry" {
			return true
		}
		item := candidates.Items[0]
		if d := item.Detail; d != nil && d.Code != "" && !d.Corroborated {
			return true
		}
		b := item.Box
		return b[0] != 0 || b[1] != 0 || b[2] != float64(g.Width) || b[3] != float64(g.Height) || !sameLiteral(text, item.Text)
	default:
		return true
	}
}

// Mirror grounded_page.sameLiteral. Preserve signs, numbers, rows, cells,
// and every token in the frozen reading. Only the alternate may add one
// isolated navigation ornament between matching, unstructured lines.
func sameLiteral(text, suggestion string) bool {
	return matchLiteral(text, suggestion, true)
}

// Frozen transcripts are peers. Even a new arrow can be evidence. Ignore
// ordinary spacing in prose, but require exact bytes for structured text.
func sameFrozenLiteral(text, other string) bool {
	return text == other || !strings.ContainsAny(text, "|\t<") && !strings.ContainsAny(other, "|\t<") && matchLiteral(text, other, false)
}

func matchLiteral(text, suggestion string, allowOrnament bool) bool {
	structured := strings.ContainsAny(text, "|\t<") || strings.ContainsAny(suggestion, "|\t<")
	next := func(s *string) string {
		for *s != "" {
			var line string
			line, *s, _ = strings.Cut(*s, "\n")
			if line = strings.Trim(line, " \r"); line != "" {
				return line
			}
		}
		return ""
	}
	compared, ornament := false, false
	for {
		a, b := next(&text), next(&suggestion)
		if a == "" || b == "" {
			return compared && a == b
		}
		if allowOrnament && !structured && compared && !ornament && b == "← →" && a != b {
			ornament = true
			b = next(&suggestion)
		}
		if a != b {
			if structured {
				return false
			}
			for a != "" || b != "" {
				x, ax, _ := strings.Cut(a, " ")
				y, by, _ := strings.Cut(b, " ")
				if x != y {
					return false
				}
				a, b = strings.TrimLeft(ax, " "), strings.TrimLeft(by, " ")
			}
		}
		compared = true
	}
}

// Only show the competing literal reading. The raw quality receipt can
// contain model output, diagnostic metadata and arbitrary extra fields.
type retainedReading struct {
	Artifact   string `json:"artifact"`
	Generation uint64 `json:"generation,string"`
	Candidate  string `json:"candidate_text"`
	Disputed   bool   `json:"literal_disagreement"`
}

func (g pageGeometry) retainedReading() *retainedReading {
	if g.Method != "ocr_retained" || len(g.Quality) > 2<<20 {
		return nil
	}
	var q struct {
		Value struct {
			Artifact   string `json:"artifact"`
			Generation uint64 `json:"generation"`
			Candidate  string `json:"candidate_text"`
			Disputed   bool   `json:"literal_disagreement"`
		} `json:"retained_literal"`
	}
	if json.Unmarshal([]byte(g.Quality), &q) != nil {
		return nil
	}
	v := q.Value
	if v.Generation == 0 || !strings.HasPrefix(v.Artifact, "document_units_") || len(v.Candidate) > 65536 || !utf8.ValidString(v.Candidate) {
		return nil
	}
	p, err := selectPipeline(strings.TrimPrefix(v.Artifact, "document_units_"))
	if err != nil || p.visual() || p.units != v.Artifact {
		return nil
	}
	return &retainedReading{v.Artifact, v.Generation, v.Candidate, v.Disputed}
}

type alternateEvidence struct {
	Width     int             `json:"ocr_rendered_width"`
	Height    int             `json:"ocr_rendered_height"`
	Grounding string          `json:"grounded_page_json"`
	Recovery  recoveryReceipt `json:"ocr_recovery"`
	Warning   string          `json:"extraction_warning"`
}

type pageGeometry struct {
	Quality string `json:"ocr_output_quality"`
	alternateEvidence
	Method  string          `json:"method"`
	Page    int             `json:"page_number"`
	Box     [4]float64      `json:"page_bbox"`
	Regions pageRegionsList `json:"text_regions"`
}

// Fetch coordinates only for the opened page. The first query skips preceding
// units using a lightweight projection and the native opaque position cursor.
func (c explorerCollection) pageRegions(client *http.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		q := r.URL.Query()
		id, version := q.Get("id"), q.Get("version")
		page, err := strconv.Atoi(q.Get("page"))
		if err != nil || page < 1 || len(id) > 1024 || id == "" || id == "." || id == ".." || !utf8.ValidString(id) || !reviewVersion.MatchString(version) {
			http.Error(w, "Invalid page", 400)
			return
		}
		conflict := func() { http.Error(w, "Page changed or unavailable", 409) }
		failed := func() { http.Error(w, "Page lookup failed", 502) }
		source := func() (int, string, bool) {
			var h http.Header
			raw, err := corpusRequestHeaders(r.Context(), client, "GET", c.tableURL+"/documents/"+url.PathEscape(id)+"?fields=version,metadata,mime_type", nil, nil, &h)
			var doc reviewSource
			rev := h.Get("X-Antfly-Version")
			var upstream *corpusHTTPError
			if errors.As(err, &upstream) && upstream.StatusCode == 404 {
				conflict()
				return 0, "", false
			}
			revision, parseErr := strconv.ParseUint(rev, 10, 64)
			if err != nil || json.Unmarshal(raw, &doc) != nil || parseErr != nil || revision == 0 {
				failed()
				return 0, "", false
			}
			if doc.Version != version {
				conflict()
				return 0, "", false
			}
			first, ok := doc.window(page)
			if !ok || page-first >= 100 {
				conflict()
				return 0, "", false
			}
			return page - first + 1, rev, true
		}
		local, rev, ok := source()
		if !ok {
			return
		}
		children := map[string]any{"level": "unit", "parent": map[string]string{"level": "source", "id": id}}
		admin := iapActor(r.Context()) != ""
		if c.Profile == "captions" {
			p, err := visualPipeline(c.TextIndex)
			if err != nil {
				failed()
				return
			}
			children["artifact"] = p.units
		} else if suffix := q.Get("pipeline"); admin && suffix != "" {
			if !slices.Contains(pdfGenerations, suffix) {
				conflict()
				return
			}
			p, _ := selectPipeline(suffix)
			children["artifact"] = p.units
		} else if p, ok := pdfGeneration(c.TextIndex); ok {
			children["artifact"] = p.units
		} else if c.TextIndex == "" {
			children["artifact"] = corpusUnits
		} else {
			children["index_alias"] = c.TextIndex
		}
		body := map[string]any{"hierarchy": map[string]any{"children": children}, "order_by": []map[string]string{{"field": "_hierarchy.position"}}}
		for _, n := range []int{local - 1, 1} {
			if n == 0 {
				continue
			}
			_, skipDone := body["search_after"]
			skip := local > 1 && !skipDone
			body["limit"] = n
			body["fields"] = []string{"provenance.page_number", "provenance.page_bbox", "provenance.text_regions", "provenance.method"}
			if admin {
				body["fields"] = append(body["fields"].([]string), "text", "provenance.ocr_rendered_width", "provenance.ocr_rendered_height", "provenance.ocr_recovery", "provenance.extraction_warning", "provenance.grounded_page_json", "provenance.ocr_output_quality")
			}
			if skip {
				body["fields"] = []string{"unit_id"}
			}
			raw, err := corpusRequestHeaders(r.Context(), client, "POST", c.tableURL+"/query", body, http.Header{"Prefer": {"retained-snapshot"}}, nil)
			var res struct {
				Errors    json.RawMessage
				Responses []struct {
					Status   int
					Error    json.RawMessage
					Snapshot string `json:"remote_snapshot"`
					Live     bool   `json:"live_read"`
					Errors   json.RawMessage
					Hits     struct {
						Hits []struct {
							Hierarchy struct{ Artifact struct{ Name string } }
							Sort      []string `json:"_sort"`
							Source    struct {
								Text     string
								Geometry pageGeometry `json:"provenance"`
							} `json:"_source"`
						}
					}
				}
			}
			if err != nil || json.Unmarshal(raw, &res) != nil || hasQueryErrors(res.Errors) || len(res.Responses) != 1 {
				failed()
				return
			}
			group := res.Responses[0]
			if group.Status != 200 || hasQueryErrors(group.Errors) || hasQueryErrors(group.Error) {
				failed()
				return
			}
			// Alias traversal can use its source-revision cursor. Explicit
			// producers require a retained cut for any continuation.
			pin, _ := body["remote_snapshot"].(string)
			revisionOnly := children["artifact"] == nil && pin == ""
			if len(group.Hits.Hits) != n || unitSnapshotChanged(pin, group.Snapshot, group.Live, skip && !revisionOnly) ||
				revisionOnly && local > 1 && (group.Live || skipDone && group.Snapshot != "") {
				conflict()
				return
			}
			hit := group.Hits.Hits[n-1]
			if skip {
				if len(hit.Sort) != 2 || hit.Sort[0] == "" || hit.Sort[1] == "" {
					conflict()
					return
				}
				body["search_after"] = hit.Sort
				if group.Snapshot != "" {
					body["remote_snapshot"] = group.Snapshot
				}
				continue
			}
			geometry := hit.Source.Geometry
			current, v, ok := source()
			if !ok {
				return
			}
			if current != local || v != rev || geometry.Page != local {
				conflict()
				return
			}
			if admin && q.Get("pipeline") != "" && children["artifact"] != hit.Hierarchy.Artifact.Name {
				conflict()
				return
			}
			if expected := q.Get("artifact"); expected != "" && expected != hit.Hierarchy.Artifact.Name {
				conflict()
				return
			}
			w.Header().Set("Content-Type", "application/json")
			out := map[string]any{"box": geometry.Box, "regions": geometry.Regions}
			if c.Profile == "captions" {
				if children["artifact"] != hit.Hierarchy.Artifact.Name || !captionMethod(geometry.Method) {
					conflict()
					return
				}
				out["generated"] = true
				out["method"] = geometry.Method
			}
			if admin {
				out["text"] = hit.Source.Text
				if reading := geometry.retainedReading(); reading != nil {
					reading.Disputed = reading.Disputed || geometry.alternateDisagrees(hit.Source.Text)
					out["retained_literal"] = reading
				}
				if suggestions := geometry.reviewCandidates(); suggestions != nil {
					out["review_evidence"] = suggestions
				}
			}
			json.NewEncoder(w).Encode(out)
			return
		}
	}
}
