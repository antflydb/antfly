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
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReviewJournal(t *testing.T) {
	token := strings.Repeat("t", 32)
	t.Setenv("GREPSTEIN_REVIEWERS", `{"alice":"`+reviewHash([]byte(token))+`"}`)
	t.Setenv("GREPSTEIN_REVIEW_TABLE", "decisions")
	version := strings.Repeat("f", 64) + ":1"
	t.Setenv("GREPSTEIN_REVIEW_API_KEY", "writer")
	var head reviewEvent
	commits := 0
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Authorization") != "Bearer writer" || r.Header.Get("X-Grepstein-Reviewer") != "" {
			t.Fatal("wrong review credentials")
		}
		var out any
		status := 200
		switch {
		case strings.HasSuffix(r.URL.Path, "/documents/pdf"):
			out = map[string]any{"version": version, "mime_type": "application/pdf", "metadata": map[string]int{"page_start": 3, "page_end": 3, "original_pages": 5}}
		case strings.Contains(r.URL.Path, "head:"):
			if head.Event == "" {
				status = 404
			}
			out = head
		case r.URL.Path == "/transactions/commit":
			var tx struct {
				Tables map[string]struct {
					Inserts    map[string]reviewEvent
					Transforms []json.RawMessage
				}
				Guards []any `json:"read_set"`
			}
			if err := json.NewDecoder(r.Body).Decode(&tx); err != nil {
				t.Fatal(err)
			}
			if len(tx.Guards) != 3 || len(tx.Tables["source"].Transforms) != 1 || len(tx.Tables["decisions"].Inserts) != 2 {
				t.Fatal(tx)
			}
			for k, v := range tx.Tables["decisions"].Inserts {
				if strings.Contains(k, "head:") {
					head = v
				}
			}
			if head.Reviewer != "alice" {
				t.Fatal(head)
			}
			out = map[string]string{"status": "committed"}
			commits++
		default:
			t.Fatal(r.URL)
		}
		data, _ := json.Marshal(out)
		return &http.Response{StatusCode: status, Header: http.Header{"X-Antfly-Version": {"42"}}, Body: io.NopCloser(bytes.NewReader(data))}, nil
	})}
	h := reviewHandler("http://example/tables/source", client)
	run := func(body any, auth string, want int) {
		t.Helper()
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest("POST", "/api/reviews?id=pdf&page=3", bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer cloud-run")
		req.Header.Set("X-Grepstein-Reviewer", auth)
		w := httptest.NewRecorder()
		h(w, req)
		if w.Code != want {
			t.Fatalf("%d %s", w.Code, w.Body.String())
		}
	}
	cmd := reviewCommand{Action: "publish", Version: version, Row: "42", Fragments: []reviewFragment{{Text: "été", Box: []float64{0, 0, 1, 1}}}}
	run(cmd, "", 401)
	run(map[string]any{"action": "publish", "row_version": "42", "version": version, "fragments": []any{map[string]any{"text": "bad", "bbox": []any{nil, 0, 1, 1}}}}, token, 400)
	cmd.Version = strings.Repeat("a", 64) + ":1"
	run(cmd, token, 409)
	cmd.Version = version
	run(map[string]string{"version": version, "reviewer": "bob"}, token, 400)
	cmd.Row = "41"
	run(cmd, token, 409)
	cmd.Row = "42"
	cmd.Fragments[0].Box[2] = 0
	run(cmd, token, 400)
	cmd.Fragments[0].Box[2] = 1
	run(cmd, token, 200)
	run(cmd, token, 200)
	if commits != 1 {
		t.Fatal("duplicate commit")
	}
	cmd.Action = "withdraw"
	cmd.Fragments = nil
	run(cmd, token, 409)
	cmd.Previous = head.Event
	run(cmd, token, 200)
	if commits != 2 || head.Previous == "" {
		t.Fatal(head)
	}
}

func TestReviewRedirect(t *testing.T) {
	token := strings.Repeat("t", 32)
	t.Setenv("GREPSTEIN_REVIEWERS", `{"alice":"`+reviewHash([]byte(token))+`"}`)
	t.Setenv("GREPSTEIN_REVIEW_TABLE", "decisions")
	t.Setenv("GREPSTEIN_REVIEW_API_KEY", "writer")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirected" {
			t.Error("forwarded reviewer request")
			return
		}
		http.Redirect(w, r, "/redirected", 307)
	}))
	defer server.Close()
	c := explorerCollection{Profile: "pdf", tableURL: server.URL + "/tables/docs"}
	if c.public()["reviews"] != "enabled" {
		t.Fatal("missing review controls")
	}
	req := httptest.NewRequest("GET", "/?queue=1", nil)
	req.Header.Set("X-Grepstein-Reviewer", token)
	w := httptest.NewRecorder()
	reviewHandler(c.tableURL, server.Client())(w, req)
	if w.Code != 502 {
		t.Fatal(w.Code)
	}
}
