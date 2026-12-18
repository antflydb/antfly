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
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
)

var releasePath = regexp.MustCompile(`^/releases/([0-9]{4}-[0-9]{2}-[0-9]{2}\.[0-9]{1,8})/(manifest\.json|coverage\.json|schema\.json|checksums\.sha256|[a-z][a-z0-9_-]{0,31}-(documents|units|corrections)-[0-9]{6}\.(parquet|jsonl\.gz))$`)
var releaseObject = regexp.MustCompile(`^/releases/([0-9]{4}-[0-9]{2}-[0-9]{2}\.[0-9]{1,8})/objects/sha256/[a-f0-9]{64}\.[a-z0-9]{1,8}$`)

func serveData(addr string) error {
	bucket := os.Getenv("GREPSTEIN_RELEASE_BUCKET")
	if !regexp.MustCompile(`^[a-z0-9][a-z0-9-]{2,62}$`).MatchString(bucket) || bucket == os.Getenv("GREPSTEIN_BUCKET") || os.Getenv("ANTFLY_API_KEY") != "" {
		return fmt.Errorf("require dedicated data bucket and identity")
	}
	client, err := gcsReadClient(context.Background())
	if err != nil {
		return err
	}
	client.Timeout = 110 * time.Second
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return serveSurface(addr, distribution(client, bucket))
}

func distribution(client *http.Client, bucket string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Expose-Headers", "Content-Range,Accept-Ranges,ETag")
		if r.Method != "GET" && r.Method != "HEAD" {
			w.WriteHeader(405)
			return
		}
		name := r.URL.Path
		if r.URL.RawQuery != "" || r.URL.RawPath != "" {
			http.NotFound(w, r)
			return
		}
		get := func(method, key, span string) (*http.Response, error) {
			req, err := http.NewRequestWithContext(r.Context(), method, "https://storage.googleapis.com/storage/v1/b/"+bucket+"/o/"+url.PathEscape(strings.TrimPrefix(key, "/"))+"?alt=media", nil)
			if err != nil {
				return nil, err
			}
			req.Header.Set("Accept-Encoding", "identity")
			if span != "" {
				req.Header.Set("Range", span)
			}
			return client.Do(req)
		}
		stable := false
		parts := releasePath.FindStringSubmatch(name)
		original := releaseObject.FindStringSubmatch(name)
		if original != nil {
			parts = original
		}
		if name == "/latest.json" || parts != nil {
			// A completed upload is invisible until the catalog commit. Check
			// membership on every origin miss so withdrawal blocks new fills.
			resp, err := get("GET", "/releases.json", "")
			if err != nil {
				http.Error(w, "Catalog unavailable", 503)
				return
			}
			defer resp.Body.Close()
			var index struct {
				Releases []string
				Latest   string
			}
			if resp.StatusCode != 200 || json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&index) != nil {
				http.Error(w, "Catalog unavailable", 503)
				return
			}
			if name == "/latest.json" {
				if !slices.Contains(index.Releases, index.Latest) {
					http.NotFound(w, r)
					return
				}
				sendJSON(w, map[string]string{"release": index.Latest, "manifest": "/releases/" + index.Latest + "/manifest.json"})
				return
			}
			if !slices.Contains(index.Releases, parts[1]) {
				http.NotFound(w, r)
				return
			}
			if original != nil {
				marker, e := get("HEAD", name, "")
				if e != nil {
					http.Error(w, "Membership unavailable", 503)
					return
				}
				marker.Body.Close()
				if marker.StatusCode != 200 {
					http.NotFound(w, r)
					return
				}
				name = strings.TrimPrefix(name, "/releases/"+parts[1])
			}
			stable = true
		} else if name != "/releases.json" && name != "/latest.json" && name != "/coverage.json" {
			http.NotFound(w, r)
			return
		}
		span := r.Header.Get("Range")
		if span != "" && !singleMediaRange.MatchString(span) {
			w.WriteHeader(416)
			return
		}
		resp, err := get(r.Method, name, span)
		if err != nil {
			http.Error(w, "Data unavailable", 502)
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode == 404 || resp.StatusCode == 416 {
			w.WriteHeader(resp.StatusCode)
			return
		}
		if resp.StatusCode != 200 && resp.StatusCode != 206 {
			http.Error(w, "Data unavailable", 502)
			return
		}
		for _, key := range []string{"Content-Length", "Content-Range", "Accept-Ranges", "ETag", "Last-Modified"} {
			if v := resp.Header.Get(key); v != "" {
				w.Header().Set(key, v)
			}
		}
		if strings.HasSuffix(name, ".json") {
			w.Header().Set("Content-Type", "application/json")
		} else {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Disposition", "attachment")
		}
		if stable {
			w.Header().Set("Cache-Control", "public, max-age=60, s-maxage=600")
		}
		w.WriteHeader(resp.StatusCode)
		if r.Method == "GET" {
			io.Copy(w, resp.Body)
		}
	})
}

// Metadata only. The platform never proxies dataset or original downloads.
func registerReleaseMetadata(m *http.ServeMux) {
	client := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for _, route := range []string{"coverage", "coverage/{collection}", "releases", "releases/{release}"} {
		m.HandleFunc("GET /v1/"+route, func(w http.ResponseWriter, r *http.Request) {
			path := "/coverage.json"
			if route == "releases" {
				path = "/releases.json"
			}
			if id := r.PathValue("release"); id != "" {
				path = "/releases/" + id + "/manifest.json"
				if !releasePath.MatchString(path) {
					http.NotFound(w, r)
					return
				}
			}
			req, err := http.NewRequestWithContext(r.Context(), "GET", "https://data.grepstein.io"+path, nil)
			if err != nil {
				http.NotFound(w, r)
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				http.Error(w, "Metadata unavailable", 503)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode == 404 {
				http.NotFound(w, r)
				return
			}
			raw, err := io.ReadAll(io.LimitReader(resp.Body, (8<<20)+1))
			if err != nil || resp.StatusCode != 200 || len(raw) > 8<<20 || !json.Valid(raw) {
				http.Error(w, "Metadata unavailable", 503)
				return
			}
			if collection := r.PathValue("collection"); collection != "" {
				var audit struct {
					At          string
					Collections []map[string]any
				}
				if json.Unmarshal(raw, &audit) == nil {
					for _, row := range audit.Collections {
						if row["collection"] == collection {
							sendJSON(w, map[string]any{"at": audit.At, "collection": row})
							return
						}
					}
				}
				http.NotFound(w, r)
				return
			}
			sendJSON(w, json.RawMessage(raw))
		})
	}
}
