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
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

// Decode only GrepAF's finite traversal protocol. Never forward caller JSON.
type grepRequest struct {
	Limit   int
	Fields  []string
	Timeout int `json:"timeout_ms"`
	Sort    []struct {
		Field string
		Desc  bool
	} `json:"order_by"`
	Cursor    []string `json:"search_after"`
	Snapshot  string   `json:"remote_snapshot"`
	Execution *struct {
		Verification struct {
			Scan      bool `json:"allow_scan"`
			Documents int  `json:"max_documents"`
			Bytes     int  `json:"max_bytes"`
			Work      int  `json:"max_regex_work"`
		} `json:"value_verification"`
	}
	Query *struct {
		All *struct{} `json:"match_all"`
	}
	Filter    *struct{ IDs []string }        `json:"filter_query"`
	Index     string                         `json:"full_text_index"`
	Match     *struct{ Field, Match string } `json:"full_text_search"`
	Hierarchy *struct {
		Children *struct {
			Level, Artifact string
			Parent          struct {
				Level string
				IDs   []string
			}
			Literal *struct{ Index, Field, Contains string } `json:"literal_hint"`
		}
	}
}

func (q grepRequest) plan(p corpusPipeline) (map[string]any, string) {
	if q.Limit < 1 || q.Limit > 100 || len(q.Snapshot) > 8192 || len(q.Cursor) > 2 || len(q.Cursor) > 0 && q.Snapshot == "" {
		return nil, ""
	}
	out := map[string]any{"limit": q.Limit, "timeout_ms": 20000}
	if q.Snapshot != "" {
		out["remote_snapshot"] = q.Snapshot
	}
	if len(q.Cursor) > 0 {
		out["search_after"] = q.Cursor
	}
	indexes := map[string]string{p.units: p.pages, p.chunks: p.text}
	if q.Match != nil {
		if q.Limit != 1 || q.Match.Field != "text" || q.Match.Match == "" || len(q.Match.Match) > 256 || q.Index != p.pages && q.Index != p.text {
			return nil, ""
		}
		return map[string]any{"full_text_search": map[string]string{"match": q.Match.Match, "field": "text"}, "full_text_index": q.Index, "hierarchy": map[string]any{}, "limit": 1, "fields": []string{}, "timeout_ms": 5000}, "hint"
	}
	if len(q.Sort) != 1 || q.Sort[0].Desc {
		return nil, ""
	}
	order := q.Sort[0].Field
	out["order_by"] = []map[string]string{{"field": order}}
	if q.Hierarchy == nil {
		if q.Query == nil || q.Query.All == nil || order != "_id" || len(q.Cursor) > 1 || q.Index != "" {
			return nil, ""
		}
		if q.Filter != nil {
			if len(q.Filter.IDs) != 1 || !validDocumentID(q.Filter.IDs[0]) {
				return nil, ""
			}
			out["filter_query"] = map[string]any{"ids": q.Filter.IDs}
		}
		out["query"] = map[string]any{"match_all": map[string]any{}}
		out["fields"] = []string{"filename", "version", "indexed_at", "metadata.page_start", "metadata.page_end"}
		return out, "parent"
	}
	c := q.Hierarchy.Children
	if c == nil || q.Query != nil || q.Filter != nil || c.Level != "member" || order != "_hierarchy.position" || len(q.Cursor) == 1 || q.Snapshot == "" || indexes[c.Artifact] == "" || c.Parent.Level != "source" || len(c.Parent.IDs) == 0 || len(c.Parent.IDs) > 100 {
		return nil, ""
	}
	for _, id := range c.Parent.IDs {
		if !validDocumentID(id) {
			return nil, ""
		}
	}
	children := map[string]any{"level": "member", "artifact": c.Artifact, "parent": map[string]any{"level": "source", "ids": c.Parent.IDs}}
	if l := c.Literal; l != nil {
		if l.Field != "text" || l.Index != indexes[c.Artifact] || len(l.Contains) > 2048 {
			return nil, ""
		}
		children["literal_hint"] = map[string]string{"field": "text", "index": l.Index, "contains": l.Contains}
	}
	out["hierarchy"] = map[string]any{"children": children}
	out["fields"] = []string{"text", "provenance.page_number", "provenance.page_label", "provenance.page_bbox", "provenance.page_rotation", "provenance.char_start", "provenance.char_end"}
	return out, c.Artifact
}
func decodeTraversal(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.Decode(new(any)) != io.EOF {
		return errors.New("invalid traversal response")
	}
	return nil
}

// Explicitly restrict operations and serving aliases to known literal
// pipelines. A staged artifact cannot be selected by a public request.
var pdfGenerations = []string{"v1", "v2", "v3", "v3_preserved"}

func pdfGeneration(index string) (corpusPipeline, bool) {
	for _, name := range pdfGenerations {
		p, _ := selectPipeline(name)
		if index == p.text {
			return p, true
		}
	}
	return corpusPipeline{}, false
}

func registerGrep(m *http.ServeMux, client *http.Client, cs []explorerCollection, suffix string) error {
	if suffix != "" && !slices.Contains(pdfGenerations, suffix) {
		return errors.New("unsupported GrepAF generation")
	}
	fallback, _ := selectPipeline(suffix)
	type entry struct {
		collection explorerCollection
		fallback   corpusPipeline
	}
	var pdfID string
	entries := map[string]entry{}
	var order []string
	for _, c := range cs {
		name := c.ID
		p := originalPipeline
		if c.Profile == "captions" {
			var err error
			p, err = visualPipeline(c.TextIndex)
			if err != nil {
				return err
			}
		}
		if c.Profile == "pdf" {
			pdfID = c.ID
			name = "pdf"
			p = fallback
		}
		if name == "all" || name == "grepstein" || !explorerCollectionID.MatchString(name) || (name == "pdf" && c.Profile != "pdf") {
			return errors.New("invalid public binding")
		}
		if _, ok := entries[name]; ok {
			return errors.New("duplicate public binding")
		}
		if c.TextIndex != "" && c.TextIndex != "document_search" && c.TextIndex != p.text {
			v2, _ := selectPipeline("v2")
			if c.Profile == "pdf" || c.TextIndex != v2.text {
				return errors.New("GrepAF generation must match text index")
			}
			p = v2
		}
		if c.TextIndex == "" && p.text != corpusTextIndex {
			return errors.New("missing GrepAF text index")
		}
		entries[name] = entry{c, p}
		if c.Profile != "captions" {
			order = append(order, name)
		}
	}
	if _, ok := entries["pdf"]; !ok {
		return errors.New("missing PDF binding")
	}
	m.HandleFunc("GET /v1/grep.json", func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("collection")
		if id == "" || id == pdfID {
			id = "pdf"
		}
		names := order
		if strings.HasPrefix(id, "combined:") {
			pair, err := combinedCollections(cs, id)
			if err != nil || pair[0].ID != pdfID {
				http.NotFound(w, r)
				return
			}
			names = []string{"pdf", pair[1].ID}
		} else if id != "all" {
			names = []string{id}
		}
		var config map[string]any
		var tables []any
		for _, name := range names {
			e, ok := entries[name]
			if !ok {
				http.NotFound(w, r)
				return
			}
			p, ok := publicPipeline(w, r, client, e.collection, e.fallback)
			if !ok {
				return
			}
			var profile corpusProfile
			var err error
			if p.visual() {
				profile = captionProfile()
			} else {
				profile, err = processingProfile(e.collection.Profile)
			}
			if err != nil {
				http.Error(w, "Profile unavailable", 503)
				return
			}
			config = nativePipelineGrepConfig(platformURL+"/v1", name, profile, p)
			table := config["tables"].([]any)[0].(map[string]any)
			tables = append(tables, table)
		}
		config["tables"] = tables
		config["page_size"] = 20
		sendJSON(w, config)
	})
	for name, e := range entries {
		registerTraversal(m, client, name, e.collection, e.fallback)
	}
	return nil
}
func publicPipeline(w http.ResponseWriter, r *http.Request, client *http.Client, c explorerCollection, fallback corpusPipeline) (corpusPipeline, bool) {
	// Resolve per request so promotions and restores also change the native
	// physical bindings. Never mutate a shared binding between traversals.

	if c.TextIndex != "document_search" {
		return fallback, true
	}
	raw, err := corpusRequestWithContext(r.Context(), client, "GET", c.tableURL+"/index-aliases/document_search", nil)
	var alias struct{ Index string }
	if err == nil && json.Unmarshal(raw, &alias) == nil {
		if candidate, ok := pdfGeneration(alias.Index); ok {
			return candidate, true
		}
	}
	http.Error(w, "Serving generation unavailable", 503)
	return corpusPipeline{}, false
}

// Nested transcript spans may overlap. Publish the timing envelope only,
// preserving canonical unit timestamps and never forwarding raw span objects.
func addPublicTiming(out, provenance map[string]any) {
	delete(out, "transcript_spans")
	spans, _ := provenance["transcript_spans"].([]any)
	var first, last int64
	first = -1
	parse := func(v any) int64 {
		switch n := v.(type) {
		case json.Number:
			if i, err := n.Int64(); err == nil {
				return i
			}
		case float64:
			if n == float64(int64(n)) {
				return int64(n)
			}
		}
		return -1
	}
	for _, v := range spans {
		span := object(v)
		a, b := parse(span["start_ms"]), parse(span["end_ms"])
		if a < 0 || b <= a {
			continue
		}
		if first < 0 || a < first {
			first = a
		}
		last = max(last, b)
	}
	if first < 0 {
		return
	}
	if out["start_time_ms"] == nil {
		out["start_time_ms"] = first
	}
	if out["end_time_ms"] == nil {
		out["end_time_ms"] = last
	}
}

func registerTraversal(m *http.ServeMux, client *http.Client, name string, c explorerCollection, fallback corpusPipeline) {
	binding := func(w http.ResponseWriter, r *http.Request) (corpusPipeline, bool) {
		return publicPipeline(w, r, client, c, fallback)
	}
	fields := []string{"page_number", "page_label", "page_bbox", "page_rotation", "char_start", "char_end"}
	if c.Profile == "captions" {
		fields = append(fields, "text_regions", "reader_model", "reader_revision", "method")
	}
	if c.Profile == "transcription" {
		fields = []string{"transcript_spans", "start_time_ms", "end_time_ms", "speaker", "char_start", "char_end"}
	}
	if c.Profile == "images" {
		fields = []string{"page_number", "char_start", "char_end"}
	}
	m.HandleFunc("GET /v1/tables/"+name+"/indexes/{index}", func(w http.ResponseWriter, r *http.Request) {
		p, ok := binding(w, r)
		if !ok {
			return
		}
		name := r.PathValue("index")
		artifact := map[string]string{p.pages: p.units, p.text: p.chunks}[name]
		if artifact == "" {
			http.NotFound(w, r)
			return
		}
		raw, e := corpusRequestWithContext(r.Context(), client, "GET", c.tableURL+"/indexes/"+name, nil)
		var idx struct{ Status map[string]any }
		if e != nil || !pipelineTextIndex(raw, artifact) || decodeTraversal(raw, &idx) != nil {
			http.Error(w, "Binding unavailable", 503)
			return
		}
		ready := idx.Status
		if ready["readiness_state"] == nil {
			ready = object(ready["readiness"])
		}
		status := publicFields(ready, "incarnation", "target_revision", "published_revision", "queryable")
		if ms := object(idx.Status["milestones"]); ms != nil {
			status["queryable"] = object(ms["queryable"])["reached"]
		}
		rows, _ := ready["sources"].([]any)
		var sources []any
		for _, row := range rows {
			if object(row)["artifact"] == artifact {
				sources = append(sources, publicFields(object(row), "artifact", "complete"))
			}
		}
		status["sources"] = sources
		sendJSON(w, map[string]any{"config": map[string]any{"type": "full_text", "field": "text", "sources": []any{map[string]string{"artifact": artifact}}}, "status": map[string]any{"readiness": status}})
	})
	m.HandleFunc("POST /v1/tables/"+name+"/query", func(w http.ResponseWriter, r *http.Request) {
		var q grepRequest
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128<<10))
		dec.DisallowUnknownFields()
		if dec.Decode(&q) != nil || dec.Decode(new(any)) != io.EOF {
			http.Error(w, "Unsupported GrepAF request", 400)
			return
		}
		p, ok := binding(w, r)
		if !ok {
			return
		}
		body, kind := q.plan(p)
		if kind == p.units || kind == p.chunks {
			projection := []string{"text"}
			for _, f := range fields {
				if f == "text_regions" && kind != p.units {
					continue
				}
				projection = append(projection, "provenance."+f)
			}
			if kind == p.units && (c.Profile == "pdf" || c.Profile == "captions") {
				projection = append(projection, "provenance.tasks", "provenance.extraction_status")
			}
			body["fields"] = projection
		}
		if body == nil {
			http.Error(w, "Unsupported traversal", 400)
			return
		}
		raw, e := corpusRequestHeaders(r.Context(), client, "POST", c.tableURL+"/query", body, http.Header{"Prefer": {"retained-snapshot"}}, nil)
		// GrepAF halves ordered pages on 413, while 502 retries the same page.
		if errors.Is(e, errCorpusResponseTooLarge) {
			http.Error(w, "Reduce traversal page size", 413)
			return
		}
		var native *corpusHTTPError
		if errors.As(e, &native) && slices.Contains([]int{400, 409, 413, 422, 429}, native.StatusCode) {
			http.Error(w, "Traversal rejected", native.StatusCode)
			return
		}
		var batch struct {
			Errors    json.RawMessage
			Responses []struct {
				Status   int
				Errors   json.RawMessage
				Error    json.RawMessage
				Live     bool   `json:"live_read"`
				Snapshot string `json:"remote_snapshot"`
				Hits     struct{ Hits []map[string]any }
			}
		}
		if e != nil || decodeTraversal(raw, &batch) != nil || len(batch.Responses) != 1 {
			http.Error(w, "Traversal unavailable", 502)
			return
		}
		group := batch.Responses[0]
		if slices.Contains([]int{400, 409, 413, 422, 429}, group.Status) {
			http.Error(w, "Traversal rejected", group.Status)
			return
		}
		if group.Status != 200 || hasQueryErrors(batch.Errors) || hasQueryErrors(group.Errors) || hasQueryErrors(group.Error) || group.Hits.Hits == nil || len(group.Hits.Hits) > q.Limit {
			http.Error(w, "Incomplete traversal", 502)
			return
		}
		if kind != "hint" && (group.Live || group.Snapshot == "" || q.Snapshot != "" && q.Snapshot != group.Snapshot) {
			http.Error(w, "Snapshot unavailable", 409)
			return
		}
		for i, h := range group.Hits.Hits {
			item := publicFields(h, "_id", "_sort")
			s := object(h["_source"])
			hier := object(h["hierarchy"])
			if kind == "parent" {
				id, _ := h["_id"].(string)
				if !validDocumentID(id) {
					http.Error(w, "Invalid document", 502)
					return
				}
				src := publicFields(s, "filename", "version", "indexed_at")
				src["metadata"] = publicFields(object(s["metadata"]), "page_start", "page_end")
				src["permissions"] = map[string]any{"public": true, "readers": []string{}}
				src["original_url"] = platformURL + "/v1/original?collection=" + c.ID + "&id=" + url.QueryEscape(id)
				if version, _ := s["version"].(string); version != "" {
					src["original_url"] = src["original_url"].(string) + "&version=" + url.QueryEscape(version)
				}
				item["_source"] = src
			} else {
				parent, _ := hier["parent_doc_key"].(string)
				info := map[string]any{"parent_doc_key": parent}
				if kind != "hint" {
					a := object(hier["artifact"])
					if !slices.Contains(q.Hierarchy.Children.Parent.IDs, parent) || a["name"] != kind {
						http.Error(w, "Binding changed", 409)
						return
					}
					info["artifact"] = publicFields(a, "name", "revision", "kind", "unit_id", "chunk_id")
					text, present := s["text"].(string)
					if !present {
						http.Error(w, "Incomplete member projection", 502)
						return
					}
					provenance := object(s["provenance"])
					location := publicFields(provenance, fields...)
					delete(location, "text_regions")
					if kind == p.units && (c.Profile == "pdf" || c.Profile == "captions") {
						addPublicPageTasks(location, provenance)
					}
					if p.visual() && kind == p.units && text != "" {
						rawRegions, err := json.Marshal(provenance["text_regions"])
						regions, ok := captionRegions(rawRegions, text)
						if err != nil || !ok || !captionMethod(provenance["method"]) || (provenance["method"] == "visual_page_description" && len(regions) != 1) {
							http.Error(w, "Invalid generated location", 502)
							return
						}
						location["text_regions"] = regions
					}
					if c.Profile == "transcription" {
						addPublicTiming(location, provenance)
					}
					item["_source"] = map[string]any{"text": text, "provenance": location}
				}
				item["hierarchy"] = info
			}
			group.Hits.Hits[i] = item
		}
		sendJSON(w, map[string]any{"responses": []any{map[string]any{"status": 200, "remote_snapshot": group.Snapshot, "hits": map[string]any{"hits": group.Hits.Hits}}}})
	})
}

func registerDocs(m *http.ServeMux) {
	paths := map[string]any{}
	for _, path := range []string{"coverage", "coverage/{collection}", "releases", "releases/{release}", "collections", "search", "original", "document", "page-regions", "grep.json", "tables/{collection}/indexes/{index}", "tables/{collection}/query"} {
		method := "get"
		op := map[string]any{"responses": map[string]any{"200": map[string]string{"description": "Successful response"}, "429": map[string]string{"description": "Retry after the specified delay"}}}
		params := []any{}
		add := func(name, in string, required bool) {
			params = append(params, map[string]any{"name": name, "in": in, "required": required, "schema": map[string]string{"type": "string"}})
		}
		switch path {
		case "coverage/{collection}":
			add("collection", "path", true)
		case "releases/{release}":
			add("release", "path", true)
		case "search":
			op["description"] = "PDF captions are generated and searched by visual collection ID or combined:<visual-id> for both PDF text and captions. Combined pages reference the original response matches by zero-based hit and match index. Full text searches one passage for all words. Use double quotes for phrases, uppercase AND, OR and NOT, parentheses and trailing * for prefixes of at least two characters. The response includes has_more when another page can be requested (pages 1–50). A false value indicates the end of results or the page limit. Slots are shared across independently ranked collections. Optional hierarchy.matches[]._highlights.text fragments use UTF-8 byte offsets within the passage and half-open spans within the fragment."
			op["responses"].(map[string]any)["400"] = map[string]string{"description": "Invalid search syntax or parameters. The response body contains a correction hint."}
			add("q", "query", true)
			for _, k := range []string{"collection", "mode", "page"} {
				add(k, "query", false)
			}
		case "document", "original", "page-regions":
			for _, k := range []string{"collection", "id", "version", "page"} {
				if k != "page" || path != "original" {
					add(k, "query", k == "id" || k == "collection" || path == "page-regions")
				}
			}
		case "grep.json":
			add("collection", "query", false)
		case "tables/{collection}/indexes/{index}":
			add("collection", "path", true)
			add("index", "path", true)
		case "tables/{collection}/query":
			add("collection", "path", true)
			method = "post"
			op["requestBody"] = map[string]any{"required": true, "content": map[string]any{"application/json": map[string]any{"schema": map[string]string{"type": "object"}}}}
		}
		op["parameters"] = params
		paths["/v1/"+path] = map[string]any{method: op}
	}
	m.HandleFunc("GET /openapi.json", func(w http.ResponseWriter, r *http.Request) {
		sendJSON(w, map[string]any{"openapi": "3.1.0", "info": map[string]string{"title": "Grepstein", "version": "1.0.0"}, "paths": paths})
	})
	m.HandleFunc("GET /docs", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; frame-ancestors 'none'")
		io.WriteString(w, `<!doctype html><title>Grepstein API</title><style>body{max-width:54rem;margin:5rem auto;font:18px/1.6 system-ui;color:#204e40;background:#f8f7f3}pre{white-space:pre-wrap;overflow-wrap:anywhere}</style><h1>Grepstein API</h1><a href="/openapi.json">OpenAPI</a> · <a href="/v1/collections">Collections</a> · <a href="/v1/grep.json">Download grep.json</a><p>Run grepaf --table-config grep.json PATTERN to search PDF text. <a href="/v1/grep.json?collection=all">All collections</a> excludes generated PDF descriptions. Select a captions collection for generated descriptions or use <code>collection=combined:VISUAL_ID</code> for both PDF text and descriptions on search and grep.json. Verify these against original pages before citing. Custom filters are disabled.</p><h2>Try GET /v1/search</h2><p>Full text requires all words in a passage. Try <code>"Eric Trump"</code>, <code>Eric OR Trump</code> or <code>("Palm Beach" OR Manhattan) AND flight*</code>. Use uppercase operators and at least two characters before *.</p><p>Up to 20 matches shared across collections per page. Pages 1–50. Rankings may change during updates. Use an id and collection with /v1/document or /v1/original. Include the source version and original page number for corrections or /v1/page-regions.</p><form><input name="q" required maxlength="2048" placeholder="Search text"><input name="collection" value="all"><select name="mode"><option>text</option><option>semantic</option></select><input name="page" value="1" type="number" min="1" max="50"><button>Run</button></form><pre></pre><script src="/docs.js"></script>`)
	})
	m.HandleFunc("GET /docs.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/javascript")
		io.WriteString(w, `document.querySelector("form").onsubmit=async e=>{e.preventDefault();const out=document.querySelector("pre");const path="/v1/search?"+new URLSearchParams(new FormData(e.target));out.textContent=path;try{const r=await fetch(path);out.textContent+="\n"+(r.ok?JSON.stringify(await r.json(),null,2):await r.text())}catch{out.textContent+="\nRequest failed"}}`)
	})
}
