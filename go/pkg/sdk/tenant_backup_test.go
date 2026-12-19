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

package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestTenantBackupIntegrity(t *testing.T) {
	s := tenantSnapshot{Version: 1, Source: "docs", TenantID: "t0", TenantColumn: "account", Cursor: TenantLogCursor{Scope: "scope"}, Rows: map[string]json.RawMessage{"t/dDA/YQ": json.RawMessage(`{"account":"t0","value":9007199254740993}`)}}
	data, err := s.encode()
	if err != nil {
		t.Fatal(err)
	}
	a, err := decodeTenantBackup(data)
	if err != nil || !bytes.Equal(a.Snapshot.Rows["t/dDA/YQ"], s.Rows["t/dDA/YQ"]) {
		t.Fatal("lost precision", err)
	}
	for _, broken := range [][]byte{data[:len(data)-1], bytes.Replace(data, []byte("9007199254740993"), []byte("42"), 1), bytes.Replace(data, []byte(`"version":1`), []byte(`"version":2,"version":1`), 1)} {
		if _, err := decodeTenantBackup(broken); err == nil {
			t.Fatal("accepted invalid archive")
		}
	}
	for _, item := range []struct{ key, value string }{
		{"t/dDE/YQ", `{"account":"t0"}`}, {"t/dDA/YQ", `{"account":"t1"}`}, {"t/dDA/YQ", `{"account":"t0","_id":"other"}`},
	} {
		s.Rows = map[string]json.RawMessage{item.key: json.RawMessage(item.value)}
		if _, err := s.encode(); err == nil {
			t.Fatal("accepted foreign or reserved data")
		}
	}
}

func TestTenantExecutable(t *testing.T) {
	if _, err := TenantExecutable("relative", time.Second); err == nil {
		t.Fatal("relative program")
	}
	if runtime.GOOS == "windows" {
		t.Skip("POSIX worker fixture")
	}
	t.Setenv("ANTFLY_TEST_SECRET", "private")
	path := filepath.Join(t.TempDir(), "worker")
	if err := os.WriteFile(path, []byte("#!/bin/sh\ntest -z \"$ANTFLY_TEST_SECRET\" || exit 1\ninput=$(cat)\ntest \"$input\" = '{\"documents\":[{\"x\":1}]}' || exit 2\necho '{\"patches\":[{\"x\":2}]}'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	run, err := TenantExecutable(path, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	patches, err := run(t.Context(), []json.RawMessage{json.RawMessage(`{"x":1}`)})
	if err != nil || len(patches) != 1 || string(patches[0]) != `{"x":2}` {
		t.Fatal(err, patches)
	}
	var out transformOutput
	if _, err := io.Copy(&out, strings.NewReader(strings.Repeat("a", 1<<20+1))); err == nil {
		t.Fatal("unbounded output")
	}
}

func TestTenantNativeBackup(t *testing.T) {
	args := flag.Args()
	if len(args) != 2 || args[0] != "tenant-backup" {
		t.Skip("requires local recovery fixture")
	}
	secret, err := io.ReadAll(io.LimitReader(os.Stdin, 128))
	if err != nil {
		t.Fatal(err)
	}
	c := tenantFixtureClient(t, args[1], "tenant-worker", string(secret))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	const source = "tenant_docs"
	const target = "tenant_restore"
	snap, err := c.BackupTenantDocuments(ctx, source, 32)
	if err != nil {
		t.Fatal(err)
	}
	original, err := decodeTenantBackup(snap)
	if err != nil || len(original.Snapshot.Rows) != 130 {
		t.Fatal("initial backup", err)
	}
	const key = "t/dDA/YQ"
	transform := func(_ context.Context, docs []json.RawMessage) ([]json.RawMessage, error) {
		var d struct{ Label string }
		if len(docs) != 1 || json.Unmarshal(docs[0], &d) != nil || d.Label != "source" {
			t.Fatal("unexpected input")
		}
		return []json.RawMessage{json.RawMessage(`{"label":"updated"}`)}, nil
	}
	outcome, err := c.TransformTenantDocuments(ctx, source, []string{key}, transform)
	if err != nil || outcome.RowsAffected != 1 || outcome.Pending {
		t.Fatal("transform", outcome, err)
	}
	// Cross a multi-fragment commit and a tombstone, then replace the
	// removed key with a different one before taking the incremental backup.
	for _, mutation := range []struct {
		statement string
		rows      int64
	}{
		{"UPDATE tenant_docs SET label='edited' WHERE label='bulk'", 129},
		{"DELETE FROM tenant_docs WHERE _id='t/dDA/YnVsazA'", 1},
		{"INSERT INTO tenant_docs (_id,account,label,embedding) VALUES ('t/dDA/bmV3','t0','added','[1,0]')", 1},
	} {
		result, err := c.ExecuteSQL(ctx, SQLRequest{Statement: mutation.statement})
		if err != nil || result.RowsAffected != mutation.rows {
			t.Fatal("source mutation", mutation.statement, err)
		}
	}
	advanced, err := c.AdvanceTenantBackup(ctx, snap)
	if err != nil {
		t.Fatal(err)
	}
	a, err := decodeTenantBackup(advanced)
	if err != nil || !bytes.Contains(a.Snapshot.Rows[key], []byte("updated")) || a.Snapshot.Cursor.After != original.Snapshot.Cursor.After+5 ||
		len(a.Snapshot.Rows) != 130 || a.Snapshot.Rows["t/dDA/YnVsazA"] != nil ||
		!bytes.Contains(a.Snapshot.Rows["t/dDA/bmV3"], []byte("added")) || bytes.Count(advanced, []byte(`"edited"`)) != 128 {
		t.Fatal("log", err)
	}
	// Acknowledge one page to the server, then discard the client position.
	req := tenantRestoreRequest{TenantID: "t0", TenantColumn: "account", Archive: a.Checksum, Total: 130}
	var p tenantRestoreProgress
	for i := 0; i < 2; i++ {
		if err := c.tenantWork(ctx, target, "RESTORE TENANT DOCUMENTS", "restore", req, &p); err != nil {
			t.Fatal("checkpoint", err)
		}
		if i == 0 {
			var keys []string
			for k := range a.Snapshot.Rows {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			req.Scope = p.Scope
			req.After = new(int)
			req.Inserts = map[string]json.RawMessage{keys[0]: a.Snapshot.Rows[keys[0]]}
		}
	}
	if p.Rows != 1 {
		t.Fatal("lost first page")
	}
	if _, err := c.RestoreTenantDocuments(ctx, target, snap); err == nil {
		t.Fatal("mixed restore archives")
	}
	for range 2 {
		n, err := c.RestoreTenantDocuments(ctx, target, advanced)
		if err != nil || n != 130 {
			t.Fatal("resume", err, n)
		}
	}
	restored, err := c.BackupTenantDocuments(ctx, target, 32)
	if err != nil {
		t.Fatal("readback", err)
	}
	replica, err := decodeTenantBackup(restored)
	if err != nil || len(replica.Snapshot.Rows) != len(a.Snapshot.Rows) {
		t.Fatal("readback count", err)
	}
	for k, v := range a.Snapshot.Rows {
		if !bytes.Equal(v, replica.Snapshot.Rows[k]) {
			t.Fatal("changed restored image", k)
		}
	}
}
