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
	"net/http"
	"net/url"
	"strconv"
	"unicode/utf8"
)

type pageGeometry struct {
	Page    int       `json:"page_number"`
	Box     []float64 `json:"page_bbox"`
	Regions []struct {
		BBox []float64 `json:"bbox"`
	} `json:"text_regions"`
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
		source := func() (int, string, bool) {
			var h http.Header
			raw, err := corpusRequestHeaders(r.Context(), client, "GET", c.tableURL+"/documents/"+url.PathEscape(id)+"?fields=version,metadata,mime_type", nil, nil, &h)
			var doc reviewSource
			rev := h.Get("X-Antfly-Version")
			if err != nil || json.Unmarshal(raw, &doc) != nil || doc.Version != version || rev == "" {
				return 0, "", false
			}
			first, ok := doc.window(page)
			return page - first + 1, rev, ok
		}
		conflict := func() { http.Error(w, "Page changed or unavailable", 409) }
		local, rev, ok := source()
		if !ok || local > 100 {
			conflict()
			return
		}
		children := map[string]any{"level": "unit", "parent": map[string]string{"level": "source", "id": id}}
		if c.TextIndex == "" || c.TextIndex == corpusTextIndex {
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
			body["fields"] = []string{"provenance.page_number", "provenance.page_bbox", "provenance.text_regions"}
			if skip {
				body["fields"] = []string{"unit_id"}
			}
			raw, err := corpusRequestWithContext(r.Context(), client, "POST", c.tableURL+"/query", body)
			var res struct {
				Responses []struct {
					Status   int
					Error    json.RawMessage
					Snapshot string `json:"remote_snapshot"`
					Hits     struct {
						Hits []struct {
							Sort   []string `json:"_sort"`
							Source struct {
								Geometry pageGeometry `json:"provenance"`
							} `json:"_source"`
						}
					}
				}
			}
			if err != nil || json.Unmarshal(raw, &res) != nil || len(res.Responses) != 1 {
				http.Error(w, "Page lookup failed", 502)
				return
			}
			group := res.Responses[0]
			if group.Status != 200 || len(group.Hits.Hits) != n || (len(group.Error) > 0 && string(group.Error) != "null") || (body["remote_snapshot"] != nil && body["remote_snapshot"] != group.Snapshot) {
				conflict()
				return
			}
			hit := group.Hits.Hits[n-1]
			if skip {
				if len(hit.Sort) != 2 {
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
			if current, v, ok := source(); !ok || current != local || v != rev || geometry.Page != local {
				conflict()
				return
			}
			if len(geometry.Regions) > 128 {
				geometry.Regions = geometry.Regions[:128]
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{"box": geometry.Box, "regions": geometry.Regions})
			return
		}
	}
}
