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
	"net/http"
	"net/http/httptest"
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
	for _, q := range []string{"flight OR", "flight AND", "OR flight", `"open`, `""`, "()", "(flight", "flight) OR (title:abc", "title:abc", "flight OR *", "**", "x*", "fl*ght", "a?b", "(x OR)", "a^2", "\\", strings.Repeat("a ", 65), strings.Repeat("ab* ", 5), strings.Repeat("(", 9) + "x" + strings.Repeat(")", 9)} {
		_, err := passageQuery(q)
		if err == nil {
			t.Errorf("accepted %q", q)
		}
	}
}

func TestPassageErrorHint(t *testing.T) {
	w := httptest.NewRecorder()
	writeExplorerSearchError(w, "text", &corpusHTTPError{Method: "POST", Path: "/tables/pdf/query", StatusCode: 400, Body: []byte("invalid query request")})
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "Boolean") {
		t.Fatal(w.Code, w.Body.String())
	}
}
