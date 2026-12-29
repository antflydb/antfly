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
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestCorpusRequestsIdentifyApplication(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.UserAgent() != "antfly-grepstein/1" {
			t.Errorf("unexpected application identity %q", r.UserAgent())
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()
	if _, err := corpusRequest(server.Client(), http.MethodGet, server.URL, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := cloudJobRequest(server.Client(), http.MethodPost, server.URL, "fixture", map[string]any{}); err != nil {
		t.Fatal(err)
	}
}

func TestSlowQueryTransferSeparatesHeadersFromBody(t *testing.T) {
	var out strings.Builder
	logger := slog.New(slog.NewTextHandler(&out, nil))
	resp := &http.Response{StatusCode: 200, Header: make(http.Header), ProtoMajor: 2, Uncompressed: true}
	resp.Header.Set("CF-Ray", "0abcde0123456789-SFO")
	const requestID = "12345678-aaaa-bbbb-cccc-123456789012"
	resp.Header.Set("X-Request-ID", requestID)
	body := []byte("private")
	logQueryTransfer(logger, resp, body, time.Second, 200*time.Millisecond, false, false)
	if out.Len() != 0 {
		t.Fatal("ordinary query logged")
	}
	logQueryTransfer(logger, resp, body, 250*time.Millisecond, 30*time.Second, false, true)
	for _, field := range []string{"request_id=" + requestID, "headers_ms=250", "body_ms=30000", "bytes=7", "status=200", "cf_ray=0abcde0123456789-SFO", "http_major=2", "connection_reused=true", "decompressed=true"} {
		if !strings.Contains(out.String(), field) {
			t.Fatalf("missing %s: %s", field, out.String())
		}
	}
	resp.Header.Set("X-Request-ID", "private")
	resp.Header.Set("CF-Ray", "0abcde0123456789-SFO-private")
	logQueryTransfer(logger, resp, body, time.Second, time.Second, true, false)
	logQueryTransfer(logger, nil, nil, 3*time.Second, 0, true, false)
	if strings.Contains(out.String(), "private") || strings.Count(out.String(), "transport_error=true") != 2 {
		t.Fatal(out.String())
	}
}
