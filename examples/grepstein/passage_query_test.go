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
	"strings"
	"testing"
)

func TestScopedPassageSearch(t *testing.T) {
	for _, q := range []string{"Eric Trump", `"Eric Trump"`, "Eric OR Trump", `("Palm Beach" OR Manhattan) AND flight*`, "flight NOT cancelled", `"a:b"`} {
		payload, err := (explorerCollection{Profile: "pdf", TextIndex: "document_search"}).query(q, "text")
		if err != nil {
			t.Fatal(err)
		}
		search := payload["full_text_search"].(map[string]any)
		if len(search) != 1 || search["query"] != "text:("+q+")" || payload["full_text_index"] != "document_search" || payload["hierarchy"] == nil {
			t.Fatal(payload)
		}
	}
	payload, err := explorerQuery("flight OR", "semantic")
	if err != nil || payload["semantic_search"] != "flight OR" {
		t.Fatal(err, payload)
	}
}

func TestPassageSyntaxBeforeDispatch(t *testing.T) {
	h := platformFixture(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream call") })
	for _, q := range []string{"flight OR", "flight AND", "OR flight", `"open`, `""`, "()", "(flight", "flight) OR (title:abc", "title:abc", "flight OR *", "**", "x*", "fl*ght", "a?b", "(x OR)", "a^2", "\\", strings.Repeat("a ", 65), strings.Repeat("ab* ", 5), strings.Repeat("(", 9) + "x" + strings.Repeat(")", 9)} {
		w := callSurface(h, "GET", "/v1/search?q="+url.QueryEscape(q), "")
		if w.Code != 400 || q == "flight OR" && !strings.Contains(w.Body.String(), "after OR") {
			t.Errorf("%q: %d %s", q, w.Code, w.Body.String())
		}
	}
}

func TestPassageErrorsAreSanitized(t *testing.T) {
	for _, tc := range []struct {
		status, want int
		body         string
	}{
		{400, 400, "invalid query request"},
		{400, 502, "sensitive detail"},
		{403, 502, "sensitive detail"},
		{500, 502, "sensitive detail"},
	} {
		h := platformFixture(t, func(w http.ResponseWriter, r *http.Request) {
			var payload struct {
				Search struct{ Query string } `json:"full_text_search"`
			}
			if json.NewDecoder(r.Body).Decode(&payload) != nil || payload.Search.Query != "text:(flight)" {
				t.Error("unexpected query")
			}
			http.Error(w, tc.body, tc.status)
		})
		w := callSurface(h, "GET", "/v1/search?q=flight", "")
		if strings.Contains(w.Body.String(), "sensitive") || w.Code != tc.want {
			t.Fatal(tc, w.Code, w.Body.String())
		}
	}
}
