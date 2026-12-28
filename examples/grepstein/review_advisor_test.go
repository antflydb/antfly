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
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestReviewAdvisorBoundedAndPrivate(t *testing.T) {
	t.Setenv("GREPSTEIN_ADVISOR_URL", "https://inference.example/ai/v1/chat/completions")
	t.Setenv("GREPSTEIN_ADVISOR_MODEL", "generators/advisor")
	t.Setenv("GREPSTEIN_ADVISOR_KEY", "dedicated")
	t.Setenv("GREPSTEIN_REVIEW_API_KEY", "dedicated")
	if _, ok := configuredAdvisor(); ok {
		t.Fatal("reused reviewer credential")
	}
	t.Setenv("GREPSTEIN_REVIEW_API_KEY", "writer")
	a, ok := configuredAdvisor()
	if !ok {
		t.Fatal("configuration")
	}
	calls := 0
	status := 200
	output := `{"choices":[{"message":{"content":"Check row two"},"finish_reason":"stop"}]}`
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		raw, _ := io.ReadAll(r.Body)
		if r.URL.String() != a.endpoint || r.Header.Get("Authorization") != "Bearer dedicated" ||
			!strings.Contains(string(raw), "reading one") || strings.Contains(string(raw), "writer") {
			t.Fatal("unexpected advisor request")
		}
		return &http.Response{StatusCode: status, Header: http.Header{"Location": {"https://unrelated.example/"}}, Body: io.NopCloser(strings.NewReader(output))}, nil
	})}
	view := reviewComparison{Primary: "reading one", Secondary: "reading two"}
	if got, err := a.compare(context.Background(), client, "candidate", view); err != nil || got != "Check row two" {
		t.Fatal(got, err)
	}
	status = 307
	if _, err := a.compare(context.Background(), client, "candidate", view); err == nil || calls != 2 {
		t.Fatal("followed redirect")
	}
	status = 200
	for _, invalid := range []string{strings.Replace(output, "stop", "length", 1), strings.Repeat("a", 65537), `{"choices":[]}`} {
		output = invalid
		if _, err := a.compare(context.Background(), client, "candidate", view); err == nil {
			t.Fatal("accepted bad output")
		}
	}
	if _, err := a.compare(context.Background(), client, strings.Repeat("x", 49153), view); err == nil || calls != 5 {
		t.Fatal("input bound")
	}
}
