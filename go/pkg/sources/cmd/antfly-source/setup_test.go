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
	"os"
	"path/filepath"
	"testing"
)

func TestPrivateDriveSetup(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("ANTFLY_URL", "http://localhost:8080")
	t.Setenv("ANTFLY_TOKEN", "sample-secret")
	if err := configureSource("init", nil); err != nil {
		t.Fatal(err)
	}
	args := []string{"google-drive", "--name", "engineering"}
	if err := configureSource("add", args); err != nil {
		t.Fatal(err)
	}
	if err := configureSource("add", args); err == nil {
		t.Fatal("accepted duplicate")
	}
	if err := configureSource("init", nil); err == nil {
		t.Fatal("replaced existing configuration")
	}
	home, err := sourceHome()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(home, "sources.json")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0077 != 0 {
		t.Fatal("exposed source configuration")
	}
	p, err := loadProfile(path)
	if err != nil {
		t.Fatal(err)
	}
	if p.Endpoint != "http://localhost:8080/db/v1" || len(p.Sources) != 1 {
		t.Fatal("unexpected destination or sources")
	}
	src := p.Sources[0]
	if src.Permissions.Public || len(src.Permissions.Readers) != 1 || src.Permissions.Readers[0] != p.Principals[0] {
		t.Fatal("missing private reader")
	}
	if p.Connections[src.Connection].CredentialsEnv != "ANTFLY_GOOGLE_CREDENTIALS" {
		t.Fatal("missing credential reference")
	}
}
