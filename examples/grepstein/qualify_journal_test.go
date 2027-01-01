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
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestAvailableJournalChecksBothHeadRanges(t *testing.T) {
	t.Setenv("GREPSTEIN_REVIEW_TABLE", "decisions")
	const table = "https://db/tables/source"
	scope := "ocr:" + reviewHash([]byte("source")) + ":"
	fragment := scope + "head:"
	verified := verificationKey(scope, "", correctedUnits)
	key := reviewHash([]byte("first"))
	other := reviewHash([]byte("second"))
	event := reviewHash([]byte("event"))
	changed, bad := false, false
	calls := 0
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/tables/decisions/documents" || r.Method != "POST" {
			t.Fatalf("unexpected request %s", r.URL)
		}
		var req struct {
			From, To  string
			Limit     int
			Fields    []string
			Exclusive bool `json:"exclusive_to"`
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || !req.Exclusive || req.Limit <= 0 || req.Limit > 256 || len(req.Fields) != 1 || req.Fields[0] != "event" {
			t.Fatal("invalid head projection")
		}
		calls++
		data := ""
		for _, p := range []string{fragment, verified} {
			if req.To != strings.TrimSuffix(p, ":")+";" {
				continue
			}
			if req.From == p || bad {
				id := event
				if changed && p == verified {
					id = other
				}
				data = fmt.Sprintf(`{"_id":%q,"event":%q}`, p+key, id)
			}
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(data))}, nil
	})}
	heads, err := scanReviewHeads(t.Context(), client, table, true)
	if err != nil || calls != 4 || heads.absent(fragment+key) || heads.absent(verified+key) || !heads.absent(fragment+other) || !heads.absent(verified+other) {
		t.Fatal("missing journal decision", calls, err)
	}
	if err := heads.recheck(t.Context(), client, table); err != nil {
		t.Fatal(err)
	}
	changed = true
	if err := heads.recheck(t.Context(), client, table); err == nil {
		t.Fatal("concurrent replacement accepted")
	}
	bad = true
	if _, err := scanReviewHeads(t.Context(), client, table, true); err == nil {
		t.Fatal("non-advancing cursor accepted")
	}
	if new(reviewHeads).absent(verified + key) {
		t.Fatal("an unretained key is not proof of absence")
	}
}

func TestAvailableJournalDoesNotHideErrors(t *testing.T) {
	t.Setenv("GREPSTEIN_REVIEW_TABLE", "decisions")
	for _, code := range []int{http.StatusForbidden, http.StatusNotFound, http.StatusOK} {
		client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(`{"_id":"unbound"}`))}, nil
		})}
		if _, err := scanReviewHeads(t.Context(), client, "https://db/tables/pdf", true); err == nil {
			t.Fatalf("accepted unusable journal %d", code)
		}
	}
}

func TestTrustedAIHeadScan(t *testing.T) {
	t.Setenv("GREPSTEIN_REVIEW_TABLE", "decisions")
	t.Setenv("GREPSTEIN_TRUSTED_AI_REVIEWERS", `["agent"]`)
	const table = "https://db/tables/source"
	_, _, scope, err := reviewLocation(table)
	if err != nil {
		t.Fatal(err)
	}
	key := aiVerificationKey(scope, reviewHash([]byte("page")))
	event := reviewHash([]byte("decision"))
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		var req struct{ From, To string }
		if json.NewDecoder(r.Body).Decode(&req) != nil {
			t.Fatal("invalid scan")
		}
		data := ""
		if req.From < key && key < req.To {
			data = fmt.Sprintf(`{"_id":%q,"event":%q}`, key, event)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(data))}, nil
	})}
	heads, err := scanReviewHeads(t.Context(), client, table, true)
	if err != nil || heads.absent(key) || !heads.trustedAI["agent"] {
		t.Fatal("missing AI decision", err)
	}
	if err := heads.recheck(t.Context(), client, table); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GREPSTEIN_TRUSTED_AI_REVIEWERS", `["other"]`)
	if err := heads.recheck(t.Context(), client, table); err == nil {
		t.Fatal("policy changed during scan")
	}
	t.Setenv("GREPSTEIN_TRUSTED_AI_REVIEWERS", `["agent"]`)
	event = reviewHash([]byte("revoked"))
	if err := heads.recheck(t.Context(), client, table); err == nil {
		t.Fatal("AI revocation missed")
	}
	t.Setenv("GREPSTEIN_TRUSTED_AI_REVIEWERS", "")
	heads, err = scanReviewHeads(t.Context(), client, table, true)
	if err != nil || !heads.absent(key) {
		t.Fatal("default read AI head", err)
	}
}
