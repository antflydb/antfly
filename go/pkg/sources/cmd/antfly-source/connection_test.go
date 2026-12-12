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
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProfileHelperRefresh(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("ANTFLY_PROFILE", "")
	dir := filepath.Join(home, ".config", "antfly")
	if err := os.MkdirAll(filepath.Join(dir, "profiles"), 0700); err != nil {
		t.Fatal(err)
	}
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		b, _ := io.ReadAll(r.Body)
		if string(b) != "payload" {
			t.Error("body lost")
		}
		if r.Header.Get("Authorization") == "Bearer old" {
			w.WriteHeader(401)
			return
		}
		if r.Header.Get("Authorization") != "Bearer new" {
			t.Error("wrong credential")
		}
	}))
	defer server.Close()
	helper := filepath.Join(home, "helper with spaces")
	script := "#!/bin/sh\nif [ -f \"$HOME/ran\" ]; then echo '{\"token\":\"new\"}'; else touch \"$HOME/ran\"; echo '{\"token\":\"old\"}'; fi\n"
	data, _ := json.Marshal(connection{URL: server.URL, Command: []string{helper}})
	for path, content := range map[string]string{helper: script, filepath.Join(dir, "current"): "demo\n", filepath.Join(dir, "profiles", "demo.json"): string(data)} {
		if err := os.WriteFile(path, []byte(content), 0700); err != nil {
			t.Fatal(err)
		}
	}
	c, err := activeConnection("")
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.publisher(c.URL).Client.Post(c.URL+"/test", "text/plain", strings.NewReader("payload"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 || calls != 2 {
		t.Fatal("expected one refresh")
	}
}

func TestHelperOutputBound(t *testing.T) {
	var output boundedOutput
	// Hide WriterTo, as with a subprocess pipe falling back to io.Copy.
	input := struct{ io.Reader }{strings.NewReader(strings.Repeat("x", (1<<20)+1))}
	if _, err := io.Copy(&output, input); err == nil || output.buf.Len() > 1<<20 {
		t.Fatal("accepted oversized helper output")
	}
}
