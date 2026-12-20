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
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"golang.org/x/time/rate"
)

const platformURL = "https://platform.grepstein.io"
const webURL = "https://grepstein.io"
const adminURL = "https://admin.grepstein.io"

const maxPublicPages = 50

type publicPage struct{}
type cacheOriginal struct{}

//go:embed public.html
var publicHTML string

//go:embed public.js
var publicJS string

func webHandler() http.Handler {
	m := http.NewServeMux()
	for _, path := range []string{"/agents", "/downloads", "/coverage"} {
		m.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; connect-src https://data.grepstein.io; frame-ancestors 'none'; base-uri 'none'")
			html := publicHTML
			if path != "/agents" {
				before, _, _ := strings.Cut(html, `<main id="research">`)
				_, after, _ := strings.Cut(html, "</main>")
				html = before + `<main id="research">Loading…</main>` + after
			}
			fmt.Fprint(w, html)
		})
	}
	m.HandleFunc("GET /public.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/javascript")
		fmt.Fprint(w, publicJS)
	})
	m.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; connect-src "+platformURL+"; img-src 'self' "+platformURL+"; media-src "+platformURL+"; frame-src "+platformURL+"; frame-ancestors 'none'; base-uri 'none'")
		html := strings.Replace(explorerHTML, `<option value="graph">Graph evidence</option>`, "", 1)
		html = strings.Replace(html, `<span id="graph-note"> Extracted relationships are model outputs, not verified claims.</span>`, "", 1)
		html = strings.Replace(html, "</header>", `<nav class="research"><strong class="lede">Investigate with your coding agent</strong> <a href="/agents">Use with AI</a> · <a href="/downloads">Datasets</a> · <a href="/coverage">Coverage</a> · <a href="https://platform.grepstein.io/docs">API</a></nav></header>`, 1)
		fmt.Fprint(w, strings.Replace(html, "<script", `<footer><a href="https://platform.grepstein.io/docs">Developer API</a> · <a href="https://platform.grepstein.io/v1/grep.json">GrepAF configuration</a></footer><script`, 1))
	})
	m.HandleFunc("GET /favicon.svg", serveFavicon)
	m.HandleFunc("GET /explorer.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/javascript")
		fmt.Fprintf(w, "globalThis.grepsteinPlatform=%q;\n%s", platformURL, explorerJS)
	})
	return m
}

func sendJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}
func pick(m map[string]any, keys ...string) map[string]any {
	out := map[string]any{}
	for _, k := range keys {
		if v, ok := m[k]; ok {
			out[k] = v
		}
	}
	return out
}
func object(v any) map[string]any { m, _ := v.(map[string]any); return m }

func addPublicPageTasks(dst, src map[string]any) {
	tasks := map[string]string{}
	for _, k := range []string{"native_text", "ocr", "captioning"} {
		value, _ := object(src["tasks"])[k].(string)
		switch value {
		case "completed", "not_applicable", "partial", "failed", "pending", "unknown":
			tasks[k] = value
		}
	}
	if len(tasks) > 0 {
		dst["tasks"] = tasks
	}
	status, _ := src["extraction_status"].(string)
	switch status {
	case "failed_ocr", "pending_ocr", "completed", "completed_no_text":
		dst["extraction_status"] = status
	}
}

// Public fields are scalars except for specifically typed arrays. Do not
// publish arbitrary nested values stored under an allowed field name.
func publicFields(m map[string]any, keys ...string) map[string]any {
	out := map[string]any{}
	for _, k := range keys {
		switch v := m[k].(type) {
		case string, bool, json.Number, float64:
			out[k] = v
		case []any:
			if k != "page_bbox" && k != "reasons" && k != "_sort" {
				continue
			}
			valid := true
			for _, x := range v {
				switch x.(type) {
				case json.Number, float64:
					valid = valid && k != "reasons"
				case string:
					valid = valid && k != "page_bbox"
				default:
					valid = false
				}
			}
			if valid {
				out[k] = v
			}
		}
	}
	return out
}

type passageFragment struct {
	Text   string `json:"text"`
	Offset int    `json:"offset"`
	Spans  []struct {
		Start int `json:"start"`
		End   int `json:"end"`
	} `json:"spans"`
}

// Never forward unprojected text or invalid byte offsets from a shard.
func (f passageFragment) valid(text string) bool {
	if len(f.Text) > 326 || f.Offset < 0 || f.Offset > len(text) || !strings.HasPrefix(text[f.Offset:], f.Text) || len(f.Spans) == 0 {
		return false
	}
	end := 0
	for _, span := range f.Spans {
		if span.Start < end || span.Start >= span.End || span.End > len(f.Text) || !utf8.RuneStart(f.Text[span.Start]) || span.End < len(f.Text) && !utf8.RuneStart(f.Text[span.End]) {
			return false
		}
		end = span.End
	}
	return true
}

func publicHits(raw json.RawMessage, limit int) (json.RawMessage, error) {
	return collectionHits(raw, limit, explorerCollection{})
}
func collectionHits(raw json.RawMessage, limit int, c explorerCollection) (json.RawMessage, error) {
	var hits struct {
		Hits []struct {
			ID        string         `json:"_id"`
			Source    map[string]any `json:"_source"`
			Hierarchy struct {
				Matches []struct {
					Highlights map[string][]passageFragment `json:"_highlights"`
					Source     struct{ Text string }        `json:"_source"`
					Hierarchy  struct {
						Ancestors struct {
							Unit struct {
								Artifact   string `json:"artifact_name"`
								Document   struct{ Provenance map[string]any }
								Provenance map[string]any
							}
						}
					}
				}
			}
		}
	}
	if err := json.Unmarshal(raw, &hits); err != nil || hits.Hits == nil || len(hits.Hits) > limit {
		return nil, errors.New("invalid hits")
	}
	out := []any{}
	for _, h := range hits.Hits {
		if !validDocumentID(h.ID) || len(h.Hierarchy.Matches) > 3 {
			return nil, errors.New("invalid public result")
		}
		src := publicFields(h.Source, "title", "version")
		src["metadata"] = publicFields(object(h.Source["metadata"]), "page_start", "page_end", "original_pages")
		matches := []any{}
		for _, m := range h.Hierarchy.Matches {
			u := m.Hierarchy.Ancestors.Unit
			p := u.Document.Provenance
			if p == nil {
				p = map[string]any{}
			}
			for k, v := range u.Provenance {
				p[k] = v
			}
			evidence := publicFields(p, "source_sha256", "page_number", "page_bbox", "reader_model", "reader_revision", "method", "start_time_ms", "end_time_ms", "speaker")
			addPublicPageTasks(evidence, p)
			evidence["quality"] = publicFields(object(p["quality"]), "version", "status", "human_verified", "reasons")
			if spans, ok := p["transcript_spans"].([]any); ok && len(spans) > 0 {
				addPublicTiming(evidence, p)
				evidence["transcript_spans"] = []any{publicFields(object(spans[0]), "start_ms", "end_ms")}
			}
			match := map[string]any{"_source": map[string]string{"text": m.Source.Text}, "hierarchy": map[string]any{"ancestors": map[string]any{"unit": map[string]any{"artifact_name": u.Artifact, "provenance": evidence}}}}
			if c.Profile == "captions" {
				pipeline, err := visualPipeline(c.TextIndex)
				if err != nil || u.Artifact != pipeline.units || !captionMethod(p["method"]) {
					return nil, errors.New("unexpected caption source")
				}
				match["generated"] = true
				delete(evidence, "quality")
			} else if captionMethod(p["method"]) || strings.HasPrefix(u.Artifact, "document_units_captions_") {
				return nil, errors.New("unexpected generated source")
			}
			if f := m.Highlights["text"]; len(f) == 1 && f[0].valid(m.Source.Text) {
				match["_highlights"] = map[string]any{"text": f}
			}
			matches = append(matches, match)
		}
		out = append(out, map[string]any{"_id": h.ID, "_source": src, "hierarchy": map[string]any{"matches": matches}})
	}
	return json.Marshal(map[string]any{"hits": out})
}
func validDocumentID(id string) bool {
	return utf8.ValidString(id) && !strings.ContainsRune(id, utf8.RuneError) && id != "" && len(id) <= 1024 && id != "." && id != ".." && !strings.ContainsAny(id, "/\\\x00")
}
func publicDocument(c explorerCollection, client *http.Client, w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	id := q.Get("id")
	page, e := strconv.Atoi(q.Get("page"))
	if !validDocumentID(id) || q.Has("page") && (e != nil || page < 1 || !reviewVersion.MatchString(q.Get("version"))) {
		http.Error(w, "Invalid document or page", 400)
		return
	}
	fields := "title,version,mime_type,metadata.page_start,metadata.page_end,metadata.original_pages"
	key := "v" + reviewHash([]byte(q.Get("version")))
	member := "p" + strconv.Itoa(page)
	if page > 0 && c.Profile != "captions" {
		fields += ",ocr_reviews." + key + "." + member
	}
	raw, err := corpusRequestWithContext(r.Context(), client, "GET", c.tableURL+"/documents/"+url.PathEscape(id)+"?fields="+fields, nil)
	var doc struct {
		reviewSource
		Title string
	}
	var upstream *corpusHTTPError
	if errors.As(err, &upstream) && upstream.StatusCode == 404 {
		http.NotFound(w, r)
		return
	}
	if err != nil || json.Unmarshal(raw, &doc) != nil {
		http.Error(w, "Document unavailable", 502)
		return
	}
	if q.Has("version") && q.Get("version") != doc.Version {
		http.Error(w, "Source changed", 409)
		return
	}
	out := map[string]any{"id": id, "title": doc.Title, "version": doc.Version, "mime_type": doc.Mime, "metadata": doc.Metadata}
	if page > 0 {
		if _, ok := doc.window(page); !ok {
			http.Error(w, "Invalid page", 400)
			return
		}
		var correction struct {
			Text     string
			Location struct {
				Version string `json:"source_version"`
				Page    int    `json:"original_page"`
			}
		}
		if c.Profile != "captions" && json.Unmarshal(doc.Reviews[key][member], &correction) == nil && correction.Location.Version == doc.Version && correction.Location.Page == page {
			out["correction"] = correction.Text
		}
	}
	sendJSON(w, out)
}

func platformHandler(cs []explorerCollection, client *http.Client, read http.Handler) (http.Handler, error) {
	mux := http.NewServeMux()
	for path, target := range map[string]string{"collections": "/api/collections", "search": "/api/search", "page-regions": "/api/page-regions", "original": "/original", "document": ""} {
		mux.HandleFunc("GET /v1/"+path, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead && path != "original" {
				w.Header().Set("Allow", "GET, OPTIONS")
				w.WriteHeader(405)
				return
			}
			q := r.URL.Query()
			if path == "search" {
				page := 0
				if q.Has("page") {
					var e error
					page, e = strconv.Atoi(q.Get("page"))
					if e != nil || page < 1 || page > maxPublicPages {
						http.Error(w, "Page must be 1–50", 400)
						return
					}
					page--
				}
				if mode := q.Get("mode"); mode != "" && mode != "text" && mode != "semantic" {
					http.Error(w, "Unsupported mode", 400)
					return
				}
				r = r.WithContext(context.WithValue(r.Context(), publicPage{}, page))
			} else if path != "collections" {
				if !validDocumentID(q.Get("id")) {
					http.Error(w, "Invalid id", 400)
					return
				}
				var selected *explorerCollection
				for i := range cs {
					if cs[i].ID == q.Get("collection") {
						selected = &cs[i]
					}
				}
				if selected == nil {
					http.Error(w, "Unknown collection", 400)
					return
				}
				if path == "document" {
					publicDocument(*selected, client, w, r)
					return
				}
				if path == "original" {
					if os.Getenv("GREPSTEIN_CACHE_ORIGINALS") == "true" {
						r = r.WithContext(context.WithValue(r.Context(), cacheOriginal{}, true))
					}
					w.Header().Set("Content-Security-Policy", "frame-ancestors "+webURL)
				}
			}
			r.URL.Path = target
			r.URL.RawPath = ""
			read.ServeHTTP(w, r)
		})
	}
	if err := registerGrep(mux, client, cs, os.Getenv("GREPSTEIN_GREP_PIPELINE")); err != nil {
		return nil, err
	}
	registerDocs(mux)
	registerReleaseMetadata(mux)
	// Cloud Armor meters per client. This independent cap bounds each replica.
	limiter := rate.NewLimiter(30, 60)
	slots := make(chan struct{}, 4)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Access-Control-Allow-Origin", webURL)
		w.Header().Set("Access-Control-Expose-Headers", "Content-Range,Accept-Ranges,Retry-After")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if r.Method == "OPTIONS" {
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type,Range,Prefer")
			w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, POST")
			w.WriteHeader(204)
			return
		}
		if len(r.URL.RawQuery) > 8192 {
			http.Error(w, "Query too long", 414)
			return
		}
		if !limiter.Allow() {
			busy(w)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			busy(w)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 65*time.Second)
		defer cancel()
		mux.ServeHTTP(w, r.WithContext(ctx))
	}), nil
}
func busy(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "1")
	http.Error(w, "Retry shortly", 429)
}

// Enforce private routing on the resolved socket address. TLS still validates
// the original CloudAF hostname. Do not inherit an HTTP proxy or dial a
// public fallback if split-horizon DNS is missing.
func privateTransport() *http.Transport {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	d := net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second, Control: privateDestination}
	tr.DialContext = d.DialContext
	return tr
}
func privateDestination(_, address string, _ syscall.RawConn) error {
	a, err := netip.ParseAddrPort(address)
	if err != nil || !a.Addr().Unmap().Is4() || !a.Addr().Unmap().IsPrivate() || a.Port() != 443 {
		return errors.New("expected private CloudAF endpoint on port 443")
	}
	return nil
}
