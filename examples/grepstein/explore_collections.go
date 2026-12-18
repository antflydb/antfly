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
	"strings"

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
		if !explorerCollectionID.MatchString(c.ID) || c.ID == "all" || ids[c.ID] || !explorerTableName.MatchString(c.Table) || tables[c.Table] {
			return nil, fmt.Errorf("invalid or duplicate collection ID/table")
		}
		if c.TextIndex != "" && !validExplorerIndex(c.TextIndex) {
			return nil, fmt.Errorf("invalid text_index for collection %s", c.ID)
		}
		if c.Profile == "" {
			return nil, fmt.Errorf("collection %s requires an explicit processing profile", c.ID)
		}
		if _, err := processingProfile(c.Profile); err != nil {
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
	if profile == "pdf" {
		return []string{"provenance.page_number", "provenance.quality", "provenance.reader_model", "provenance.reader_revision", "provenance.method", "provenance.extraction_warning", "provenance.page_bbox"}
	}
	return []string{"provenance.page_number"}
}

// The configured collection allowlist bounds table access and search fan-out.
// Browsers cannot choose arbitrary native paths, artifacts or query bodies.
func explorerCollectionsHandler(cs []explorerCollection, client *http.Client, bucket string, storageClient func(context.Context) (*http.Client, error)) http.Handler {
	handlers := map[string]http.Handler{}
	for _, c := range cs {
		handlers[c.ID] = c.handler(client, bucket, storageClient)
	}
	selectCollections := func(id string) ([]explorerCollection, error) {
		if id == "" || id == "all" {
			return cs, nil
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
			selected, err := selectCollections(r.URL.Query().Get("collection"))
			if err != nil {
				http.Error(w, "Unknown collection", 400)
				return
			}
			page, public := r.Context().Value(publicPage{}).(int)
			pageSize := 20 / len(selected)
			more := make([]bool, len(selected))
			payloads := make([]map[string]any, len(selected))
			for i, c := range selected {
				payloads[i], err = c.query(q, mode)
				if err != nil {
					http.Error(w, err.Error(), 400)
					return
				}
				if public {
					// Probe one extra grouped source per collection without
					// changing the offset stride or exposing the probe.
					payloads[i]["limit"] = pageSize + 1
					payloads[i]["offset"] = page * pageSize
					payloads[i]["fields"] = []string{"title", "version", "metadata.page_start", "metadata.page_end", "metadata.original_pages"}
					payloads[i]["timeout_ms"] = 15000
				} else if payloads[i]["limit"].(int) > pageSize {
					payloads[i]["limit"] = pageSize
				}
			}
			// Rankings remain independent; total source results are bounded to twenty.
			results := make([][]map[string]json.RawMessage, len(selected))
			work, ctx := errgroup.WithContext(r.Context())
			for i, c := range selected {
				work.Go(func() error {
					if err := requireExplorerGraphIndex(ctx, client, c.tableURL, mode); err != nil {
						return err
					}
					raw, err := corpusRequestWithContext(ctx, client, http.MethodPost, c.tableURL+"/query", payloads[i])
					if err != nil {
						return err
					}
					var response map[string]json.RawMessage
					if err = json.Unmarshal(raw, &response); err != nil {
						return err
					}
					if response == nil {
						return fmt.Errorf("invalid query response")
					}
					if hasQueryErrors(response["errors"]) {
						return fmt.Errorf("native query failed")
					}
					groups := []map[string]json.RawMessage{response}
					if batch, ok := response["responses"]; ok {
						if err = json.Unmarshal(batch, &groups); err != nil {
							return err
						}
					}
					if len(groups) == 0 {
						return fmt.Errorf("missing query response")
					}
					for _, g := range groups {
						if g == nil {
							return fmt.Errorf("invalid query response")
						}
						if failure := bytes.TrimSpace(g["error"]); len(failure) > 0 && !bytes.Equal(failure, []byte("null")) && !bytes.Equal(failure, []byte(`""`)) {
							return fmt.Errorf("native query failed")
						}
						if _, ok := g["hits"]; !ok {
							return fmt.Errorf("missing query hits")
						}
						if public {
							if len(groups) != 1 || g["status"] != nil && string(g["status"]) != "200" || hasQueryErrors(g["errors"]) {
								return fmt.Errorf("incomplete public response")
							}
							clean, hasMore, err := publicHits(g["hits"], pageSize)
							if err != nil {
								return err
							}
							more[i] = hasMore
							clear(g)
							g["hits"] = clean
						}
						delete(g, "responses") // Native responses repeat the same hits per shard.
						g["collection"], _ = json.Marshal(c.public())
					}
					results[i] = groups
					return nil
				})
			}
			if err := work.Wait(); err != nil {
				writeExplorerSearchError(w, mode, err)
				return
			}
			groups := []map[string]json.RawMessage{}
			for _, result := range results {
				groups = append(groups, result...)
			}
			w.Header().Set("Content-Type", "application/json")
			response := map[string]any{"responses": groups}
			if public {
				response["has_more"] = page+1 < maxPublicPages && slices.Contains(more, true)
			}
			json.NewEncoder(w).Encode(response)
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
			if r.URL.Path == "/pdf" && selected[0].Profile != "pdf" {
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
