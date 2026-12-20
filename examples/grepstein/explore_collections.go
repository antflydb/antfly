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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

type explorerCollection struct {
	ID        string `json:"id"`
	Label     string `json:"label"`
	Table     string `json:"table"`
	Profile   string `json:"profile"`
	TextIndex string `json:"text_index,omitempty"`
	tableURL  string
}

func (c explorerCollection) public() map[string]string {
	m := map[string]string{"id": c.ID, "label": c.Label, "profile": c.Profile}
	if c.Profile == "pdf" && reviewHandler(c.tableURL, nil) != nil {
		m["reviews"] = "enabled"
	}
	return m
}

var explorerCollectionID = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
var explorerTableName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`)

func validExplorerIndex(name string) bool {
	return explorerTableName.MatchString(name) && name != "enrichments" && name != "resolvers"
}

func parseExplorerCollections(endpoint, table, raw string) ([]explorerCollection, error) {
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("explorer requires an HTTP(S) API URL without credentials or query")
	}
	cs := []explorerCollection{{ID: "pdf", Label: "PDF records", Table: table, Profile: "pdf"}}
	if raw != "" {
		cs = nil
		d := json.NewDecoder(strings.NewReader(raw))
		d.DisallowUnknownFields()
		if err := d.Decode(&cs); err != nil {
			return nil, fmt.Errorf("invalid explorer collections: %w", err)
		}
		var extra any
		if err := d.Decode(&extra); err != io.EOF {
			return nil, fmt.Errorf("explorer collections must contain one JSON array")
		}
	}
	if len(cs) < 1 || len(cs) > 4 {
		return nil, fmt.Errorf("configure between one and four explorer collections")
	}
	ids, tables := map[string]bool{}, map[string]bool{}
	for i := range cs {
		c := &cs[i]
		if c.Table == os.Getenv("GREPSTEIN_REVIEW_TABLE") {
			return nil, fmt.Errorf("review journal cannot be an explorer collection")
		}
		if !explorerCollectionID.MatchString(c.ID) || c.ID == "all" || ids[c.ID] || !explorerTableName.MatchString(c.Table) || (tables[c.Table] && c.Profile != "captions") {
			return nil, fmt.Errorf("invalid or duplicate collection ID/table")
		}
		if c.TextIndex != "" && !validExplorerIndex(c.TextIndex) {
			return nil, fmt.Errorf("invalid text_index for collection %s", c.ID)
		}
		if c.Profile == "" {
			return nil, fmt.Errorf("collection %s requires an explicit processing profile", c.ID)
		}
		if c.Profile == "captions" {
			if _, err := visualPipeline(c.TextIndex); err != nil {
				return nil, err
			}
			if !slices.ContainsFunc(cs[:i], func(x explorerCollection) bool { return x.Table == c.Table && x.Profile == "pdf" }) {
				return nil, fmt.Errorf("captions must follow their PDF collection")
			}
		} else if _, err := visualPipeline(c.TextIndex); err == nil {
			return nil, fmt.Errorf("generated descriptions require the captions profile")
		} else if _, err := processingProfile(c.Profile); err != nil {
			return nil, err
		}
		if len(c.Label) > 80 {
			return nil, fmt.Errorf("collection label exceeds 80 bytes")
		}
		if strings.TrimSpace(c.Label) == "" {
			c.Label = c.ID
		}
		ids[c.ID], tables[c.Table] = true, true
		c.tableURL = strings.TrimRight(endpoint, "/") + "/tables/" + url.PathEscape(c.Table)
	}
	return cs, nil
}
func hasQueryErrors(raw json.RawMessage) bool {
	b := bytes.TrimSpace(raw)
	return len(b) > 0 && string(b) != "null" && string(b) != "[]" && string(b) != "false"
}
func explorerProvenanceFields(profile string) []string {
	if profile == "transcription" {
		return []string{"provenance.start_time_ms", "provenance.end_time_ms", "provenance.transcript_spans", "provenance.speaker"}
	}
	if profile == "pdf" || profile == "captions" {
		return []string{"provenance.page_number", "provenance.tasks", "provenance.extraction_status", "provenance.quality", "provenance.reader_model", "provenance.reader_revision", "provenance.method", "provenance.extraction_warning", "provenance.page_bbox"}
	}
	return []string{"provenance.page_number"}
}

// The configured collection allowlist bounds table access and search fan-out.
// Browsers cannot choose arbitrary native paths, artifacts or query bodies.
func explorerCollectionsHandler(cs []explorerCollection, client *http.Client, bucket string, storageClient func(context.Context) (*http.Client, error)) http.Handler {
	handlers := map[string]http.Handler{}
	observations := map[string]*pdfObservation{}
	for _, c := range cs {
		if c.Profile == "pdf" && c.TextIndex == "document_search" {
			observations[c.ID] = &pdfObservation{}
		}
		handlers[c.ID] = c.handler(client, bucket, storageClient)
	}
	selectCollections := func(id string) ([]explorerCollection, error) {
		if id == "" || id == "all" {
			return slices.DeleteFunc(slices.Clone(cs), func(c explorerCollection) bool { return c.Profile == "captions" }), nil
		}
		for _, c := range cs {
			if c.ID == id {
				return []explorerCollection{c}, nil
			}
		}
		return nil, fmt.Errorf("unknown collection")
	}
	router := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/collections" && r.Method == http.MethodGet {
			out := make([]map[string]string, len(cs))
			for i, c := range cs {
				out[i] = c.public()
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(out)
			return
		}
		if r.URL.Path == "/api/search" && r.Method == http.MethodGet {
			q := strings.TrimSpace(r.URL.Query().Get("q"))
			mode := r.URL.Query().Get("mode")
			if q == "" || len(q) > 2048 {
				http.Error(w, "Enter a query of at most 2048 bytes", 400)
				return
			}
			id := r.URL.Query().Get("collection")
			selected, err := selectCollections(id)
			combined := strings.HasPrefix(id, "combined:")
			if combined {
				if mode != "" && mode != "text" {
					http.Error(w, "Combined evidence supports text search only", 400)
					return
				}
				selected, err = combinedCollections(cs, id)
			}
			if err != nil {
				http.Error(w, "Unknown collection", 400)
				return
			}
			page, public := r.Context().Value(publicPage{}).(int)
			if !public && r.URL.Query().Has("page") {
				n, e := strconv.Atoi(r.URL.Query().Get("page"))
				if e != nil || n < 1 || n > maxPublicPages {
					http.Error(w, "Invalid page", 400)
					return
				}
				page = n - 1
			}
			payloads := make([]map[string]any, len(selected))
			for i, c := range selected {
				payloads[i], err = c.queryWithEvidence(q, mode, combined)
				if err != nil {
					http.Error(w, err.Error(), 400)
					return
				}
				if public {
					payloads[i]["fields"] = []string{"title", "version", "metadata.page_start", "metadata.page_end", "metadata.original_pages"}
					payloads[i]["timeout_ms"] = 15000
				}
				if mode != "graph" {
					payloads[i]["limit"] = 21
				} else {
					payloads[i]["limit"] = min(8, 20/len(selected))
				}
			}
			var combinedIDs []string
			more := false
			if combined {
				combinedIDs, more, err = combinedRanks(r.Context(), client, selected, payloads, page*20)
				if err != nil {
					writeExplorerSearchError(w, mode, err)
					return
				}
				for i, p := range payloads {
					if len(combinedIDs) == 0 {
						payloads[i] = nil
						continue
					}
					p["filter_query"] = map[string]any{"ids": combinedIDs}
					p["limit"] = len(combinedIDs)
				}
			} else if mode != "graph" {
				offsets, err := collectionOffsets(r.Context(), client, selected, payloads, page*20)
				if err != nil {
					writeExplorerSearchError(w, mode, err)
					return
				}
				for i := range payloads {
					payloads[i]["offset"] = offsets[i].offset
					if offsets[i].exhausted {
						payloads[i] = nil
					}
				}
			}
			// Rankings remain independent; total source results are bounded to twenty.
			results := make([]map[string]json.RawMessage, len(selected))
			work, ctx := errgroup.WithContext(r.Context())
			coverage := make([]string, len(selected))
			for i, c := range selected {
				if entry := observations[c.ID]; entry != nil && (mode == "" || mode == "text") {
					work.Go(func() error {
						coverage[i] = entry.observe(ctx, client, c)
						return nil
					})
				}
				if payloads[i] == nil {
					identity, _ := json.Marshal(c.public())
					results[i] = map[string]json.RawMessage{"collection": identity, "hits": json.RawMessage(`{"hits":[]}`)}
					continue
				}
				work.Go(func() error {
					if err := requireExplorerGraphIndex(ctx, client, c.tableURL, mode); err != nil {
						return err
					}
					raw, err := corpusRequestWithContext(ctx, client, http.MethodPost, c.tableURL+"/query", payloads[i])
					if err != nil {
						return err
					}
					g, err := collectionResult(raw)
					if err != nil {
						return err
					}
					if public {
						clean, err := collectionHits(g["hits"], payloads[i]["limit"].(int), c)
						if err != nil {
							return err
						}
						clear(g)
						g["hits"] = clean
					}
					g["collection"], _ = json.Marshal(c.public())
					results[i] = g
					return nil
				})
			}
			if err := work.Wait(); err != nil {
				writeExplorerSearchError(w, mode, err)
				return
			}
			for i, state := range coverage {
				if state != "" {
					results[i]["observed_coverage"], _ = json.Marshal(state)
				}
			}
			w.Header().Set("Content-Type", "application/json")
			if !combined && mode != "graph" {
				more, err = trimCollectionPage(results)
				if err != nil {
					http.Error(w, "Invalid query response", 502)
					return
				}
			}
			result := map[string]any{"responses": results, "has_more": more && page+1 < maxPublicPages}
			if combined {
				pages, err := combinePages(selected, results)
				if err != nil {
					http.Error(w, "Invalid page evidence", 502)
					return
				}
				rank := make(map[string]int, len(combinedIDs))
				for n, id := range combinedIDs {
					rank[id] = n
				}
				found := map[string]bool{}
				for _, page := range pages {
					if _, ok := rank[page.ID]; !ok {
						http.Error(w, "Unexpected source", 502)
						return
					}
					found[page.ID] = true
				}
				if len(found) != len(rank) {
					http.Error(w, "Search changed. Retry this page.", 409)
					return
				}
				slices.SortStableFunc(pages, func(a, b combinedPage) int { return rank[a.ID] - rank[b.ID] })
				result["pages"] = pages
			}
			json.NewEncoder(w).Encode(result)
			return
		}
		if r.URL.Path == "/api/page-regions" || r.URL.Path == "/pdf" || r.URL.Path == "/original" || r.URL.Path == "/api/status" || r.URL.Path == "/api/reviews" {
			id := r.URL.Query().Get("collection")
			if id == "" {
				id = cs[0].ID
			}
			selected, err := selectCollections(id)
			if err != nil || len(selected) != 1 {
				http.Error(w, "Select one configured collection", 400)
				return
			}
			if r.URL.Path == "/pdf" && selected[0].Profile != "pdf" && selected[0].Profile != "captions" {
				http.NotFound(w, r)
				return
			}
			handlers[selected[0].ID].ServeHTTP(w, r)
			return
		}
		// Child muxes reject unknown paths and all mutation methods.
		handlers[cs[0].ID].ServeHTTP(w, r)
	})
	return boundExplorerRequests(router, 4)
}

// Both rank probes and pages issue one native query. A partial batch or
// failed group must never count as the end of a collection.
func collectionResult(raw json.RawMessage) (map[string]json.RawMessage, error) {
	failed := func(row map[string]json.RawMessage) bool {
		failure := bytes.TrimSpace(row["error"])
		return row == nil || row["status"] != nil && string(row["status"]) != "200" ||
			hasQueryErrors(row["errors"]) || len(failure) > 0 && !bytes.Equal(failure, []byte("null")) && !bytes.Equal(failure, []byte(`""`))
	}
	var row map[string]json.RawMessage
	if json.Unmarshal(raw, &row) != nil || failed(row) {
		return nil, fmt.Errorf("invalid native response")
	}
	if batch, ok := row["responses"]; ok {
		var responses []map[string]json.RawMessage
		if json.Unmarshal(batch, &responses) != nil || len(responses) != 1 || failed(responses[0]) {
			return nil, fmt.Errorf("incomplete native response")
		}
		row = responses[0]
	}
	if row["hits"] == nil {
		return nil, fmt.Errorf("missing query hits")
	}
	delete(row, "responses")
	return row, nil
}

// Allocate one rank at a time, recycling exhausted collections' slots.
// Repeat the same policy for a linked page's prefix without comparing scores.
func allocateRanks(counts []int, slots int) []int {
	used := make([]int, len(counts))
	for slots > 0 {
		before := slots
		for i, n := range counts {
			if used[i] < n && slots > 0 {
				used[i]++
				slots--
				// The first collection gets the first slot on each new page.
				if slots%20 == 0 {
					break
				}
			}
		}
		if slots == before {
			break
		}
	}
	return used
}

type rankOffset struct {
	offset    int
	exhausted bool
}

// Native totals may be lower bounds. For cross-table deep links only, probe
// at most 980 source IDs per table without expanding or highlighting children.
func collectionOffsets(ctx context.Context, client *http.Client, cs []explorerCollection, payloads []map[string]any, skip int) ([]rankOffset, error) {
	offsets := make([]rankOffset, len(cs))
	if len(cs) == 1 {
		offsets[0].offset = skip
		return offsets, nil
	}
	counts := make([]int, len(cs))
	if skip == 0 {
		return offsets, nil
	}
	ranks, err := probeRanks(ctx, client, cs, payloads, skip)
	if err != nil {
		return nil, err
	}
	for i, ids := range ranks {
		counts[i] = len(ids)
	}
	for i, offset := range allocateRanks(counts, skip) {
		offsets[i] = rankOffset{offset, counts[i] < skip && counts[i] == offset}
	}
	return offsets, nil
}

func trimCollectionPage(groups []map[string]json.RawMessage) (bool, error) {
	counts := make([]int, len(groups))
	rows := make([][]json.RawMessage, len(groups))
	envelopes := make([]map[string]json.RawMessage, len(groups))
	for i, g := range groups {
		if json.Unmarshal(g["hits"], &envelopes[i]) != nil || json.Unmarshal(envelopes[i]["hits"], &rows[i]) != nil || rows[i] == nil || len(rows[i]) > 21 {
			return false, fmt.Errorf("invalid hits")
		}
		counts[i] = len(rows[i])
	}
	more := false
	for i, n := range allocateRanks(counts, 20) {
		if n < counts[i] {
			more = true
			envelopes[i]["hits"], _ = json.Marshal(rows[i][:n])
			groups[i]["hits"], _ = json.Marshal(envelopes[i])
		}
	}
	return more, nil
}

// A virtual collection pairs one approved caption index with its own PDF.
// The separator is deliberately outside the configured collection alphabet.
func combinedCollections(cs []explorerCollection, id string) ([]explorerCollection, error) {
	visual, ok := strings.CutPrefix(id, "combined:")
	if ok {
		for _, c := range cs {
			if c.ID == visual && c.Profile == "captions" {
				for _, p := range cs {
					if p.Profile == "pdf" && p.Table == c.Table {
						return []explorerCollection{p, c}, nil
					}
				}
			}
		}
	}
	return nil, fmt.Errorf("unknown combined collection")
}

type pageEvidenceRef struct {
	Collection string `json:"collection"`
	Hit        int    `json:"hit"`
	Match      int    `json:"match"`
	Generated  bool   `json:"generated"`
}
type combinedPage struct {
	ID       string            `json:"id"`
	Version  string            `json:"version"`
	Page     int               `json:"page"`
	Evidence []pageEvidenceRef `json:"evidence"`
}

// References point into the already bounded response. Keep the original
// highlight offsets, citation identity and rankings in each stream.
func combinePages(cs []explorerCollection, groups []map[string]json.RawMessage) ([]combinedPage, error) {
	type identity struct {
		id, version, digest string
		page                int
	}
	seen := map[identity]int{}
	pages := []combinedPage{}
	for i, g := range groups {
		var hits struct {
			Hits []struct {
				ID     string `json:"_id"`
				Source struct {
					Version  string
					Metadata struct {
						First int `json:"page_start"`
					}
				} `json:"_source"`
				Hierarchy struct {
					Matches []struct {
						Hierarchy struct {
							Ancestors struct {
								Unit struct {
									Provenance json.RawMessage
									Document   struct{ Provenance json.RawMessage }
								}
							}
						}
					}
				}
			}
		}
		if json.Unmarshal(g["hits"], &hits) != nil || hits.Hits == nil {
			return nil, fmt.Errorf("invalid groups")
		}
		for j, h := range hits.Hits {
			for k, m := range h.Hierarchy.Matches {
				u := m.Hierarchy.Ancestors.Unit
				var p struct {
					Page   int    `json:"page_number"`
					Digest string `json:"source_sha256"`
					Method string
				}
				for _, raw := range []json.RawMessage{u.Document.Provenance, u.Provenance} {
					if len(raw) > 0 && json.Unmarshal(raw, &p) != nil {
						return nil, fmt.Errorf("invalid provenance")
					}
				}
				generated := cs[i].Profile == "captions"
				if p.Page < 1 || p.Page > 100 || h.Source.Metadata.First < 0 || h.Source.Metadata.First > 100000000 || h.ID == "" || captionMethod(p.Method) != generated {
					return nil, fmt.Errorf("invalid page evidence")
				}
				page := max(1, h.Source.Metadata.First) - 1 + p.Page
				key := identity{h.ID, h.Source.Version, p.Digest, page}
				n, ok := seen[key]
				if !ok {
					n = len(pages)
					// No digest is common on older publications. Retain the hit
					// as separate evidence rather than guessing its source.
					if (reviewVersion.MatchString(key.version) || pdfDigest.MatchString(key.version)) && pdfDigest.MatchString(key.digest) && strings.HasPrefix(key.version, key.digest) {
						seen[key] = n
					}
					pages = append(pages, combinedPage{ID: h.ID, Version: key.version, Page: page})
				}
				pages[n].Evidence = append(pages[n].Evidence, pageEvidenceRef{cs[i].ID, j, k, generated})
			}
		}
	}
	return pages, nil
}

var pdfDigest = regexp.MustCompile("^[0-9a-f]{64}$")

func probeRanks(ctx context.Context, client *http.Client, cs []explorerCollection, payloads []map[string]any, skip int) ([][]string, error) {
	ranks := make([][]string, len(cs))
	work, ctx := errgroup.WithContext(ctx)
	for i, c := range cs {
		work.Go(func() error {
			probe := map[string]any{"limit": skip, "fields": []string{}, "hierarchy": map[string]any{"group_by": map[string]string{"level": "source"}}}
			for _, key := range []string{"full_text_search", "full_text_index", "semantic_search", "indexes", "timeout_ms"} {
				if v, ok := payloads[i][key]; ok {
					probe[key] = v
				}
			}
			raw, err := corpusRequestWithContext(ctx, client, http.MethodPost, c.tableURL+"/query", probe)
			if err != nil {
				return err
			}
			row, err := collectionResult(raw)
			if err != nil {
				return err
			}
			var hits struct {
				Hits []struct {
					ID string `json:"_id"`
				}
			}
			if json.Unmarshal(row["hits"], &hits) != nil || hits.Hits == nil || len(hits.Hits) > skip {
				return fmt.Errorf("incomplete rank probe")
			}
			seen := map[string]bool{}
			for _, hit := range hits.Hits {
				if hit.ID == "" || seen[hit.ID] {
					return fmt.Errorf("invalid rank probe identity")
				}
				seen[hit.ID] = true
				ranks[i] = append(ranks[i], hit.ID)
			}

			return nil
		})
	}
	if err := work.Wait(); err != nil {
		return nil, err
	}

	return ranks, nil
}

// Each ranked stream has unique sources, so its first skip+21 IDs suffice
// even if both streams are identical. Expand only the selected source window
// in both indexes, including matches ranked far apart in the two streams.
func combinedRanks(ctx context.Context, client *http.Client, cs []explorerCollection, payloads []map[string]any, skip int) ([]string, bool, error) {
	ranks, err := probeRanks(ctx, client, cs, payloads, skip+21)
	if err != nil {
		return nil, false, err
	}
	ids := make([]string, 0, 20)
	seen := make(map[string]bool, skip+21)
	for n := 0; n < skip+21; n++ {
		for _, stream := range ranks {
			if n >= len(stream) || seen[stream[n]] {
				continue
			}
			id := stream[n]
			seen[id] = true
			if len(seen) <= skip {
				continue
			}
			if len(ids) == 20 {
				return ids, true, nil
			}
			ids = append(ids, id)
		}
	}
	return ids, false, nil
}

// One entry per configured PDF alias. A readiness observation is advisory,
// never a certificate for the snapshot used by a concurrent search.
type pdfObservation struct {
	mu      sync.Mutex
	until   time.Time
	value   string
	loading bool
}

func (o *pdfObservation) observe(ctx context.Context, client *http.Client, c explorerCollection) string {
	o.mu.Lock()
	if time.Now().Before(o.until) {
		v := o.value
		o.mu.Unlock()
		return v
	}
	if o.loading {
		o.mu.Unlock()
		return "unknown"
	}
	o.loading = true
	o.mu.Unlock()
	probe, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	state := observePDFIndex(probe, client, c.tableURL)
	o.mu.Lock()
	defer o.mu.Unlock()
	o.loading = false
	if ctx.Err() == nil {
		ttl := 15 * time.Second
		if state == "unknown" {
			ttl = 2 * time.Second
		}
		o.until = time.Now().Add(ttl)
		o.value = state
	}
	return state
}
func observePDFIndex(ctx context.Context, client *http.Client, table string) string {
	raw, err := corpusRequestWithContext(ctx, client, http.MethodGet, table+"/index-aliases/document_search", nil)
	var a struct{ Index string }
	if err != nil || json.Unmarshal(raw, &a) != nil {
		return "unknown"
	}
	p := originalPipeline
	if a.Index != p.text {
		p, err = selectPipeline(strings.TrimPrefix(a.Index, corpusTextIndex+"_"))
		if err != nil || p.text != a.Index || p.visual() {
			return "unknown"
		}
	}
	partial := false
	for _, target := range []struct{ index, artifact string }{{p.text, p.chunks}, {p.pages, p.units}} {
		raw, err = corpusRequestWithContext(ctx, client, http.MethodGet, table+"/indexes/"+target.index, nil)
		if err != nil || !pipelineTextIndex(raw, target.artifact) {
			return "unknown"
		}
		ok, err := indexComplete(raw)
		if err != nil {
			return "unknown"
		}
		if !ok {
			ready, err := indexReady(raw, true)
			if err != nil || !ready {
				return "unknown"
			}
			partial = true
		}
	}
	if partial {
		return "partial"
	}
	return "complete"
}
