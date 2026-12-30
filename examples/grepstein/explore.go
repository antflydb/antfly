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
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"golang.org/x/oauth2/google"
)

//go:embed explorer.html
var explorerHTML string

//go:embed explorer.js
var explorerJS string

//go:embed review.js
var reviewJS string

// Both private entry points use the same transcript allowlist as the API.
// The public web handler serves only explorerJS.
func writeReviewerScripts(w io.Writer) {
	names, _ := json.Marshal(reviewGenerations)
	fmt.Fprintf(w, "globalThis.grepsteinReviewGenerations=%s;\n", names)
	fmt.Fprint(w, explorerJS, "\n", reviewJS)
}

//go:embed favicon.svg
var faviconSVG string

func serveFavicon(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "image/svg+xml")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	fmt.Fprint(w, faviconSVG)
}

func exploreCmd(args []string) error {
	f := flag.NewFlagSet("explore", flag.ContinueOnError)
	endpoint := f.String("url", DefaultAntflyURL, "Antfly API")
	table := f.String("table", "grepstein_corpus", "PDF corpus table")
	collections := f.String("collections", os.Getenv("GREPSTEIN_COLLECTIONS"), "JSON array of named table/profile collections")
	surface := f.String("surface", "local", "local, web, platform, data or admin")
	listen := f.String("listen", ":"+envDefault("PORT", "3000"), "Listen address")
	if err := f.Parse(args); err != nil {
		return err
	}
	if *surface == "admin" && os.Getenv("GREPSTEIN_IAP_AUDIENCE") == "disabled" {
		return serveSurface(*listen, http.NotFoundHandler())
	}
	if *surface == "data" {
		return serveData(*listen)
	}
	if *surface == "web" {
		return serveSurface(*listen, webHandler())
	}
	if *surface != "local" && *surface != "admin" && *surface != "platform" {
		return fmt.Errorf("unknown surface")
	}
	if *surface != "local" && (os.Getenv("ANTFLY_API_KEY") == "" || os.Getenv("GREPSTEIN_BUCKET") == "" || *collections == "") {
		return fmt.Errorf("configure collections, original bucket and scoped read key")
	}
	if *surface == "platform" && (os.Getenv("GREPSTEIN_REVIEW_API_KEY") != "" || os.Getenv("GREPSTEIN_REVIEWERS") != "" || os.Getenv("GREPSTEIN_AI_REVIEWERS") != "" || os.Getenv("GREPSTEIN_REVIEW_TABLE") != "" || os.Getenv("GREPSTEIN_CLOUD_TOKEN") != "" || os.Getenv("GREPSTEIN_OPERATOR_KEY") != "") {
		return fmt.Errorf("public platform cannot mount private review or operator settings")
	}
	// Ordinary exploration needs only table read access. Authenticated
	// reviews opt into a fixed set of guarded journal and projection writes.
	configured, err := parseExplorerCollections(*endpoint, *table, *collections)
	if err != nil {
		return err
	}
	bucket := os.Getenv("GREPSTEIN_BUCKET")
	storageClient := gcsReadClient
	if bucket != "" {
		storage, err := gcsReadClient(context.Background())
		if err != nil {
			return fmt.Errorf("initialize original storage: %w", err)
		}
		storageClient = func(context.Context) (*http.Client, error) { return storage, nil }
	}
	client := &http.Client{Timeout: 45 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if os.Getenv("GREPSTEIN_PRIVATE_NETWORK") == "true" {
		if !strings.HasPrefix(*endpoint, "https://") {
			return fmt.Errorf("private CloudAF requires HTTPS")
		}
		client.Transport = privateTransport()
	}

	handler := explorerCollectionsHandler(configured, client, bucket, storageClient)
	switch *surface {
	case "platform":
		handler, err = platformHandler(configured, client, handler)
	case "admin":
		handler, err = adminHandler(configured, client, handler)
	}
	if err != nil {
		return err
	}
	fmt.Printf("Grepstein explorer listening on %s\n", *listen)
	return serveSurface(*listen, handler)
}
func serveSurface(addr string, handler http.Handler) error {
	return (&http.Server{Addr: addr, Handler: handler, ReadTimeout: 30 * time.Second, WriteTimeout: 125 * time.Second, MaxHeaderBytes: 64 << 10, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: time.Minute}).ListenAndServe()
}

func envDefault(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func explorerHandler(tableURL string, client *http.Client) http.Handler {
	return explorerHandlerWithStorage(tableURL, client, os.Getenv("GREPSTEIN_BUCKET"), gcsReadClient)
}
func explorerHandlerWithStorage(tableURL string, client *http.Client, bucket string, storageClient func(context.Context) (*http.Client, error)) http.Handler {
	return boundExplorerRequests(explorerCollection{tableURL: tableURL, Profile: "pdf"}.handler(client, bucket, storageClient), 4)
}
func (c explorerCollection) handler(client *http.Client, bucket string, storageClient func(context.Context) (*http.Client, error)) http.Handler {
	tableURL, profile := c.tableURL, c.Profile
	mux := http.NewServeMux()
	if profile == "pdf" || profile == "captions" {
		mux.HandleFunc("GET /api/page-regions", c.pageRegions(client))
	}
	if handler := reviewHandler(tableURL, client); profile == "pdf" && handler != nil {
		mux.HandleFunc("GET /api/reviews", handler)
		mux.HandleFunc("POST /api/reviews", handler)
	}
	mux.HandleFunc("GET /favicon.svg", serveFavicon)
	mux.HandleFunc("GET /explorer.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		writeReviewerScripts(w)
	})
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; frame-src 'self'")
		fmt.Fprint(w, explorerHTML)
	})
	health := func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "ok") }
	mux.HandleFunc("GET /healthz", health)
	mux.HandleFunc("GET /api/health", health)
	mux.HandleFunc("GET /api/search", func(w http.ResponseWriter, r *http.Request) {
		q := strings.TrimSpace(r.URL.Query().Get("q"))
		mode := r.URL.Query().Get("mode")
		if q == "" || len(q) > 2048 {
			http.Error(w, "Enter a query of at most 2048 bytes", 400)
			return
		}
		payload, err := c.query(q, mode)
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		if err := requireExplorerGraphIndex(r.Context(), client, tableURL, mode); err != nil {
			writeExplorerSearchError(w, mode, err)
			return
		}
		raw, err := explorerSearch(r.Context(), client, tableURL, payload)
		if err != nil {
			writeExplorerSearchError(w, mode, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(raw)
	})
	mux.HandleFunc("GET /api/status", func(w http.ResponseWriter, r *http.Request) {
		raw, err := corpusRequestWithContext(r.Context(), client, "GET", tableURL, nil)
		if err != nil {
			http.Error(w, "Status unavailable", 502)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(raw)
	})
	original := func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("id")
		if id == "" || len(id) > 1024 {
			http.Error(w, "Invalid document", 400)
			return
		}
		raw, err := corpusRequestWithContext(r.Context(), client, "GET", tableURL+"/documents/"+url.PathEscape(id)+"?fields=version,original_url", nil)
		if err != nil {
			var upstream *corpusHTTPError
			if errors.As(err, &upstream) && upstream.StatusCode == 404 {
				http.NotFound(w, r)
			} else {
				http.Error(w, "Source lookup unavailable", 502)
			}
			return
		}
		var doc map[string]any
		if json.Unmarshal(raw, &doc) != nil {
			http.Error(w, "Invalid source", 502)
			return
		}
		if nested, ok := doc["_source"].(map[string]any); ok {
			doc = nested
		}
		if expected := r.URL.Query().Get("version"); expected != "" && doc["version"] != expected {
			http.Error(w, "Source version changed", 409)
			return
		}
		original, _ := doc["original_url"].(string)
		u, err := url.Parse(original)
		contentType := profileOriginalContentType(u, bucket, profile)
		if err != nil || contentType == "" {
			http.Error(w, "Source unavailable", 404)
			return
		}
		storage, err := storageClient(r.Context())
		if err != nil {
			http.Error(w, "Storage unavailable", 502)
			return
		}
		// The injected transport/token source is shared; only this request's
		// client timeout is copied, without racing another range request.
		boundedStorage := *storage
		boundedStorage.Timeout = time.Minute
		query := url.Values{"alt": {"media"}}
		if u.Scheme == "gs" {
			query.Set("generation", u.Query().Get("generation"))
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, "https://storage.googleapis.com/storage/v1/b/"+url.PathEscape(bucket)+"/o/"+url.PathEscape(strings.TrimPrefix(u.Path, "/"))+"?"+query.Encode(), nil)
		if err != nil {
			http.Error(w, "Source unavailable", 502)
			return
		}
		req.Header.Set("Accept-Encoding", "identity")
		if value := r.Header.Get("Range"); value != "" {
			if !singleMediaRange.MatchString(value) {
				http.Error(w, "Invalid byte range", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			req.Header.Set("Range", value)
		}
		response, err := boundedStorage.Do(req)
		if err != nil {
			http.Error(w, "Source unavailable", 502)
			return
		}
		defer response.Body.Close()
		if response.StatusCode == 416 {
			if value := response.Header.Get("Content-Range"); value != "" {
				w.Header().Set("Content-Range", value)
			}
			w.WriteHeader(416)
			return
		}
		if response.StatusCode != 200 && response.StatusCode != 206 {
			http.Error(w, "Source unavailable", 502)
			return
		}
		for _, key := range []string{"Content-Length", "Content-Range", "Accept-Ranges", "ETag"} {
			if value := response.Header.Get(key); value != "" {
				w.Header().Set(key, value)
			}
		}
		w.Header().Set("Content-Type", contentType)
		if r.URL.Query().Get("download") == "1" {
			w.Header().Set("Content-Disposition", "attachment")
		}
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "private, no-store")
		if r.Context().Value(cacheOriginal{}) == true && u.Scheme == "gs" && reviewVersion.MatchString(r.URL.Query().Get("version")) {
			w.Header().Set("Cache-Control", "public, max-age=300, s-maxage=3600, immutable")
		}
		w.WriteHeader(response.StatusCode)
		if r.Method != http.MethodHead {
			io.Copy(w, response.Body)
		}
	}
	mux.HandleFunc("GET /original", original)
	mux.HandleFunc("GET /pdf", original)
	return mux
}

// Bound work at the exposed HTTP boundary, including direct API and PDF calls.
// A full queue is explicit backpressure, never an empty successful result.
func boundExplorerRequests(next http.Handler, limit int) http.Handler {
	active := make(chan struct{}, limit)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/health" || (!strings.HasPrefix(r.URL.Path, "/api/") && r.URL.Path != "/pdf" && r.URL.Path != "/original") {
			next.ServeHTTP(w, r)
			return
		}
		select {
		case active <- struct{}{}:
			defer func() { <-active }()
		default:
			w.Header().Set("Retry-After", "1")
			http.Error(w, "Explorer is busy; retry shortly", http.StatusTooManyRequests)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), time.Minute)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

var errExplorerGraphNotConfigured = errors.New("Graph search is not configured for this collection")

// An empty anchor relation can legitimately short-circuit native traversal.
// Check the configured feature independently so that absence of a graph index
// cannot masquerade as a successful empty graph search in the explorer.
func requireExplorerGraphIndex(ctx context.Context, client *http.Client, tableURL, mode string) error {
	if mode != "graph" {
		return nil
	}
	_, err := corpusRequestWithContext(ctx, client, http.MethodGet, tableURL+"/indexes/"+DefaultAutographIndex, nil)
	var response *corpusHTTPError
	if errors.As(err, &response) && response.StatusCode == http.StatusNotFound {
		return errExplorerGraphNotConfigured
	}
	return err
}

func writeExplorerSearchError(w http.ResponseWriter, mode string, err error) {
	var upstream *corpusHTTPError
	if (mode == "" || mode == "text") && errors.As(err, &upstream) &&
		upstream.Method == http.MethodPost && strings.HasSuffix(upstream.Path, "/query") &&
		upstream.StatusCode == http.StatusBadRequest && strings.TrimSpace(string(upstream.Body)) == "invalid query request" {
		http.Error(w, "Invalid full-text search. Check quotes, parentheses and Boolean operators.", http.StatusBadRequest)
		return
	}
	message := "Search unavailable; check index coverage and server logs"
	if errors.Is(err, errExplorerGraphNotConfigured) {
		message = errExplorerGraphNotConfigured.Error()
	}
	http.Error(w, message, http.StatusBadGateway)
}

func explorerQuery(q, mode string) (map[string]any, error) {
	return explorerCollection{Profile: "pdf"}.query(q, mode)
}
func (c explorerCollection) query(q, mode string) (map[string]any, error) {
	return c.queryWithEvidence(q, mode, false)
}

func (c explorerCollection) queryWithEvidence(q, mode string, combined bool) (map[string]any, error) {
	profile := c.Profile
	if profile == "captions" && mode != "" && mode != "text" {
		return nil, fmt.Errorf("captions support text search only")
	}
	payload := map[string]any{"limit": 20, "fields": []string{"title", "original_url", "metadata", "version"}}
	switch mode {
	case "", "text":
		index := c.TextIndex
		if index == "" {
			index = corpusTextIndex
		}
		payload["full_text_index"] = index
		expr, err := passageQuery(q)
		if err != nil {
			return nil, err
		}
		payload["full_text_search"] = map[string]any{"query": expr}
		payload["highlight"] = map[string]any{"fields": []string{"text"}, "fragment_size": 320, "max_fragments": 1}
	case "semantic":
		payload["semantic_search"] = q
		payload["indexes"] = []string{DefaultEmbeddingIndex}
	case "graph":
		// The graph stage owns edges on materialized per-unit source rows.
		// Anchor in their content index so result_ref carries graph vertex IDs.
		payload["full_text_index"] = DefaultFullTextIndex
		payload["full_text_search"] = map[string]any{"match": q, "field": "content"}
		payload["limit"] = 8
		payload["graph_queries"] = map[string]any{"relations": map[string]any{"index": DefaultAutographIndex, "traverse": map[string]any{"start": map[string]any{"result_ref": "$query_results", "limit": 8}, "direction": "both", "max_depth": 1, "limit": 80, "include_paths": true, "include_documents": true, "fields": []string{"title", "original_url", "metadata"}}}}
		return payload, nil
	default:
		return nil, fmt.Errorf("Unknown search mode")
	}
	fields := explorerProvenanceFields(profile)
	if combined {
		fields = append(fields, "provenance.source_sha256")
	}
	payload["hierarchy"] = map[string]any{"group_by": map[string]any{"level": "source", "matches": map[string]any{"limit": 3, "fields": []string{"text"}}}, "ancestors": map[string]any{"unit": map[string]any{"fields": fields}}}
	return payload, nil
}

// Keep Google's read client separate from the Antfly client: an API key must
// never be forwarded to storage, even when a result contains an external URL.
func gcsReadClient(ctx context.Context) (*http.Client, error) {
	return google.DefaultClient(ctx, "https://www.googleapis.com/auth/devstorage.read_only")
}

// Original locators are content-addressed objects in the configured bucket.
// A collection's profile determines its allowed media; URLs never choose it.
var originalObjectPath = regexp.MustCompile(`^/objects/sha256/[a-f0-9]{64}\.([a-z0-9]+)$`)
var singleMediaRange = regexp.MustCompile(`^bytes=(?:[0-9]+-[0-9]*|-[0-9]+)$`)

var explorerMediaTypes = map[string]map[string]string{
	"captions":      {"pdf": "application/pdf"},
	"pdf":           {"pdf": "application/pdf"},
	"transcription": {"wav": "audio/wav", "mp3": "audio/mpeg", "m4a": "audio/mp4", "ogg": "audio/ogg", "opus": "audio/ogg", "aac": "audio/aac", "aif": "audio/aiff", "aiff": "audio/aiff", "caf": "audio/x-caf", "flac": "audio/flac"},
	"images":        {"png": "image/png", "jpg": "image/jpeg", "jpeg": "image/jpeg", "webp": "image/webp"},
}

func validOriginalLocator(u *url.URL, bucket string) bool {
	return profileOriginalContentType(u, bucket, "pdf") != ""
}
func profileOriginalContentType(u *url.URL, bucket, profile string) string {
	if u == nil || bucket == "" || u.Host != bucket || u.User != nil {
		return ""
	}
	match := originalObjectPath.FindStringSubmatch(u.Path)
	if len(match) != 2 {
		return ""
	}

	mime := explorerMediaTypes[profile][match[1]]
	if mime == "" {
		return ""
	}
	if u.Scheme == "s3" {
		if u.RawQuery == "" && !u.ForceQuery {
			return mime
		}
		return ""
	}
	if u.Scheme != "gs" {
		return ""
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil || len(q) != 1 || len(q["generation"]) != 1 || !validGCSGeneration(q.Get("generation")) || u.RawQuery != "generation="+q.Get("generation") {
		return ""
	}
	return mime
}
func validGCSGeneration(value string) bool {
	if value == "" || value[0] == '0' {
		return false
	}
	for _, c := range value {
		if c < '0' || c > '9' {
			return false
		}
	}
	_, err := strconv.ParseUint(value, 10, 64)
	return err == nil
}
