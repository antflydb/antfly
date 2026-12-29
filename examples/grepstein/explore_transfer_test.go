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
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestExplorerSearchReplayEligibility(t *testing.T) {
	for _, mode := range []string{"text", "semantic", "graph"} {
		p, err := explorerQuery("letter", mode)
		if err != nil || replayableSearch(p) != (mode == "text") {
			t.Fatalf("wrong retry policy for %s, err %v", mode, err)
		}
	}
	p, err := explorerQuery("letter", "text")
	if err != nil {
		t.Fatal(err)
	}
	p["filter_query"] = map[string]any{"ids": []string{"pdf"}}
	p["timeout_ms"] = 15000
	p["offset"] = 20
	if !replayableSearch(p) {
		t.Fatal("filtered text search should be replayable")
	}
	p["new_operation"] = nil
	if replayableSearch(p) {
		t.Fatal("unrecognized operations must not be retried")
	}
}

func TestExplorerSearchIdleBody(t *testing.T) {
	for _, tc := range []struct {
		mode string
		want int32
	}{
		{"recover", 2}, {"both", 2}, {"slow_headers", 1}, {"progress", 1}, {"denied", 1}, {"cancel", 1}, {"semantic", 1}, {"graph", 1}, {"snapshot", 1}, {"short", 1},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			var count atomic.Int32
			const idle = 100 * time.Millisecond
			payload := map[string]any{"full_text_search": map[string]string{"query": "test"}}
			if field := map[string]string{"semantic": "semantic_search", "graph": "graph_queries", "snapshot": "remote_snapshot"}[tc.mode]; field != "" {
				payload[field] = "yes"
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := count.Add(1)
				if r.Method != "POST" || r.URL.Path != "/table/query" {
					t.Error("unexpected request")
				}
				if _, err := io.ReadAll(r.Body); err != nil {
					t.Error(err)
				}
				if tc.mode == "denied" {
					http.Error(w, "denied", http.StatusForbidden)
					return
				}
				if tc.mode == "slow_headers" {
					time.Sleep(2 * idle)
				}
				if tc.mode == "short" {
					w.Header().Set("Content-Length", "90")
					io.WriteString(w, "{")
					return
				}
				if tc.mode == "progress" {
					for i := 0; i < 6; i++ {
						io.WriteString(w, " ")
						w.(http.Flusher).Flush()
						time.Sleep(idle / 3)
					}
				}
				if n == 1 && (tc.mode == "recover" || tc.mode == "cancel") || tc.mode == "both" {
					io.WriteString(w, `{"partial":`)
					w.(http.Flusher).Flush()
					if tc.mode == "cancel" {
						cancel()
					}
					select {
					case <-r.Context().Done():
					case <-time.After(2 * time.Second):
						t.Error("stalled request left open")
					}
					return
				}
				if tc.mode == "semantic" || tc.mode == "graph" || tc.mode == "snapshot" {
					w.(http.Flusher).Flush()
					time.Sleep(2 * idle)
				}
				io.WriteString(w, `{"ok":true}`)
			}))
			defer srv.Close()
			data, err := explorerSearchWithIdle(ctx, srv.Client(), srv.URL+"/table", payload, idle)
			if count.Load() != tc.want {
				t.Fatalf("attempts %d, error %v", count.Load(), err)
			}
			switch tc.mode {
			case "both":
				if !errors.Is(err, errQueryBodyStalled) || data != nil {
					t.Fatal("stalled bytes accepted", err)
				}
			case "cancel":
				if !errors.Is(err, context.Canceled) {
					t.Fatal("cancellation lost", err)
				}
			case "denied":
				var status *corpusHTTPError
				if !errors.As(err, &status) || status.StatusCode != 403 {
					t.Fatal("lost status", err)
				}
			case "short":
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatal(err)
				}
			default:
				if err != nil || strings.TrimSpace(string(data)) != `{"ok":true}` {
					t.Fatal(string(data), err)
				}
			}
		})
	}
}
