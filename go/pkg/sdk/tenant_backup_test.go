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
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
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
	// Allow process startup while the native test cluster is compiling.
	run, err := TenantExecutable(path, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	patches, err := run(t.Context(), []json.RawMessage{json.RawMessage(`{"x":1}`)})
	if err != nil || len(patches) != 1 || string(patches[0]) != `{"x":2}` {
		t.Fatal(err, patches)
	}
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := run(stopped, nil); err != context.Canceled {
		t.Fatal("expected cancellation", err)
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
	backupKey := bytes.Repeat([]byte{43}, 32)
	var stream bytes.Buffer
	start, err := c.WriteTenantSnapshot(ctx, &stream, source, 17, backupKey)
	if err != nil || start != original.Snapshot.Cursor {
		t.Fatal("stream start", err)
	}
	scratch := t.TempDir()
	if err := os.WriteFile(filepath.Join(scratch, "base"), stream.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	const key = "t/dDA/YQ"
	transform := func(_ context.Context, docs []json.RawMessage) ([]json.RawMessage, error) {
		var d struct{ Label string }
		if len(docs) != 1 || json.Unmarshal(docs[0], &d) != nil || d.Label != "source" {
			t.Fatal("unexpected input")
		}
		return []json.RawMessage{json.RawMessage(`{"label":"updated"}`)}, nil
	}
	functions := map[string]TenantTransform{"edit": transform, "unlisted": transform}
	registry, err := c.NewTenantTransformRegistry("t0", source, functions)
	if err != nil {
		t.Fatal(err)
	}
	clear(functions)
	for _, name := range []string{"unlisted", "/usr/bin/tool"} {
		if _, err := registry.Run(ctx, name, []string{"a"}); err == nil {
			t.Fatal("unapproved worker function")
		}
	}
	outcome, err := registry.Run(ctx, "edit", []string{"a"})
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
	var segment bytes.Buffer
	sealed, err := SealTenantBackup(snap, backupKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.WriteTenantLogSegment(ctx, &segment, snap, backupKey); err != nil {
		t.Fatal(err)
	}
	base, err := OpenTenantBackup(sealed, backupKey, "t0", source)
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := ApplyTenantLogSegment(ctx, &segment, base, backupKey)
	if err != nil || !bytes.Equal(recovered, advanced) {
		t.Fatal("offline incremental recovery", err)
	}
	advanced = recovered
	a, err := decodeTenantBackup(advanced)
	if err != nil || !bytes.Contains(a.Snapshot.Rows[key], []byte("updated")) || a.Snapshot.Cursor.After != original.Snapshot.Cursor.After+5 ||
		len(a.Snapshot.Rows) != 130 || a.Snapshot.Rows["t/dDA/YnVsazA"] != nil ||
		!bytes.Contains(a.Snapshot.Rows["t/dDA/bmV3"], []byte("added")) || bytes.Count(advanced, []byte(`"edited"`)) != 128 {
		t.Fatal("log", err)
	}
	// Replay the identical multi-fragment commit, deletion and new key
	// using the bounded-memory encrypted format. Compare every document.
	var increment, next bytes.Buffer
	end, err := c.WriteTenantSnapshotSegment(ctx, &increment, &stream, "t0", source, backupKey)
	if err != nil || end != a.Snapshot.Cursor {
		t.Fatal("stream segment", end, err)
	}
	// The original file is a seekable input in a real backup.
	baseFile, err := os.Open(filepath.Join(scratch, "base"))
	if err != nil {
		t.Fatal(err)
	}
	defer baseFile.Close()
	resumed, err := ApplyTenantSnapshotSegment(ctx, &next, baseFile, &increment, "t0", source, backupKey, scratch)
	if err != nil || resumed != end {
		t.Fatal("stream replay", err)
	}
	cipher, err := tenantBackupCipher(backupKey)
	if err != nil {
		t.Fatal(err)
	}
	info, err := readTenantSnapshot(ctx, &next, cipher, "t0", source, nil, func(_ int, p *TenantExportPage) error {
		for k, v := range p.Rows {
			if !bytes.Equal(a.Snapshot.Rows[k], v) {
				t.Fatal("streamed image changed", k)
			}
		}
		return nil
	})
	if err != nil || info.rows != len(a.Snapshot.Rows) || info.cursor != end {
		t.Fatal("streamed recovery", err)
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

func TestTenantNativeTransaction(t *testing.T) {
	args := flag.Args()
	if len(args) != 2 || args[0] != "tenant-transaction" {
		t.Skip("requires local transaction fixture")
	}
	secret, err := io.ReadAll(io.LimitReader(os.Stdin, 128))
	if err != nil {
		t.Fatal(err)
	}
	c := tenantFixtureClient(t, args[1], "tenant-worker", string(secret))
	statements := []TenantStatement{
		{Statement: "UPDATE tenant_docs SET label=$1 WHERE _id=$2", Parameters: []json.RawMessage{json.RawMessage(`"second"`), json.RawMessage(`"t/dDA/YQ"`)}},
		{Statement: "DELETE FROM tenant_restore WHERE _id='t/dDA/YQ'"},
	}
	for _, want := range []string{"committed", "recorded"} {
		result, err := c.CommitTenantTransaction(t.Context(), "tenant_docs", "sdk-tx", statements)
		if err != nil || result.Status != want {
			t.Fatal(result, err)
		}
	}
}

func TestTenantOfflineRecovery(t *testing.T) {
	ctx := t.Context()
	key := bytes.Repeat([]byte{42}, 32)
	s := tenantSnapshot{Version: 1, TenantID: "t0", TenantColumn: "owner", Source: "docs", Cursor: TenantLogCursor{Scope: "scope"}, Rows: map[string]json.RawMessage{}}
	base, err := s.encode()
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := SealTenantBackup(base, key)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []struct {
		key            []byte
		tenant, source string
	}{{key[:16], "t0", "docs"}, {make([]byte, 32), "t0", "docs"}, {key, "other", "docs"}, {key, "t0", "other"}} {
		if _, err := OpenTenantBackup(sealed, bad.key, bad.tenant, bad.source); err == nil {
			t.Fatal("wrong backup identity")
		}
	}
	aead, err := tenantBackupCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	checksum, _ := s.checksum()
	segment := func(head uint64, entries ...TenantLogEntry) []byte {
		var buf bytes.Buffer
		w := tenantSegmentWriter{w: &buf, checksum: checksum, aead: aead}
		if err := w.begin(head); err != nil {
			t.Fatal(err)
		}
		for i := range entries {
			if err := w.entry(&entries[i]); err != nil {
				t.Fatal(err)
			}
		}
		return buf.Bytes()
	}
	one := TenantLogEntry{Sequence: 1, First: 1, Last: 2, Inserts: map[string]json.RawMessage{"t/dDA/YQ": json.RawMessage(`{"owner":"t0","value":9007199254740993}`)}}
	two := TenantLogEntry{Sequence: 2, First: 1, Last: 2, Inserts: map[string]json.RawMessage{}, Deletes: []string{"t/dDA/YQ"}}
	good := segment(2, one, two)
	got, err := ApplyTenantLogSegment(ctx, bytes.NewReader(good), base, key)
	if err != nil {
		t.Fatal(err)
	}
	a, err := decodeTenantBackup(got)
	if err != nil || a.Snapshot.Cursor.After != 2 || len(a.Snapshot.Rows) != 0 {
		t.Fatal("partial transaction", err)
	}
	if _, err := ApplyTenantLogSegment(ctx, bytes.NewReader(good), got, key); err == nil {
		t.Fatal("stale base")
	}
	noChange, err := ApplyTenantLogSegment(ctx, bytes.NewReader(segment(0)), base, key)
	if err != nil || !bytes.Equal(noChange, base) {
		t.Fatal("idle segment", err)
	}
	foreign := two
	foreign.Deletes = []string{"t/dDE/YQ"}
	changed := two
	changed.Epoch = 2
	damaged := bytes.Clone(good)
	damaged[len(damaged)-1] ^= 1
	for _, bad := range [][]byte{nil, good[:len(good)-1], append(bytes.Clone(good), 0), damaged, segment(2, one), segment(1, one), segment(2, two, one), segment(2, one, changed), segment(2, one, foreign)} {
		if partial, err := ApplyTenantLogSegment(ctx, bytes.NewReader(bad), base, key); partial != nil || err == nil {
			t.Fatal("accepted invalid or incomplete segment")
		}
	}
}

func TestTenantSnapshotFrames(t *testing.T) {
	key := bytes.Repeat([]byte{17}, 32)
	cipher, err := tenantBackupCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	header := cipher.Seal(nil, nil, nil, []byte(streamDomain+"docs"))
	w := tenantSegmentWriter{w: &buf, header: header, aead: cipher}
	if err := w.write(header); err != nil {
		t.Fatal(err)
	}
	p := TenantExportPage{TenantID: "t0", TenantColumn: "owner", WholeTenant: true, Scope: "grant", Head: 2, Next: "t/dDA/YQ", Rows: map[string]json.RawMessage{"t/dDA/YQ": json.RawMessage(`{"owner":"t0","label":"example"}`)}}
	if err := w.frame(p, 0); err != nil {
		t.Fatal(err)
	}
	p.Next = ""
	p.Rows = map[string]json.RawMessage{}
	if err := w.frame(p, 1); err != nil {
		t.Fatal(err)
	}
	valid := buf.Bytes()
	info, err := readTenantSnapshot(t.Context(), bytes.NewReader(valid), cipher, "t0", "docs", nil, nil)
	if err != nil || info.rows != 1 || info.cursor.After != 2 {
		t.Fatal(info, err)
	}
	t.Run("rekey", func(t *testing.T) {
		replacement := bytes.Repeat([]byte{19}, 32)
		reader, err := tenantBackupCipher(replacement)
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		for _, tc := range []struct {
			old, next []byte
			digest    string
		}{
			{key, key, info.archive},
			{key, nil, info.archive},
			{replacement, key, info.archive},
			{key, replacement, ""},
			{key, replacement, strings.Repeat("0", 64)},
		} {
			cursor, err := RekeyTenantSnapshot(t.Context(), &out, bytes.NewReader(valid), "t0", "docs", tc.old, tc.next, tc.digest)
			if err == nil || cursor != (TenantLogCursor{}) || out.Len() != 0 {
				t.Fatal("unexpected output on invalid rekey")
			}
		}
		interrupted := &interruptedTenantSnapshot{SectionReader: io.NewSectionReader(bytes.NewReader(valid), 0, int64(len(valid))), end: int64(len(valid) - 1)}
		if cursor, err := RekeyTenantSnapshot(t.Context(), &out, interrupted, "t0", "docs", key, replacement, info.archive); err == nil || cursor != (TenantLogCursor{}) || out.Len() <= len(header) {
			t.Fatal("expected partial output without terminal frame")
		}
		if _, err := readTenantSnapshot(t.Context(), bytes.NewReader(out.Bytes()), reader, "t0", "docs", nil, nil); err == nil {
			t.Fatal("accepted interrupted rekey")
		}
		out.Reset()
		cursor, err := RekeyTenantSnapshot(t.Context(), &out, bytes.NewReader(valid), "t0", "docs", key, replacement, info.archive)
		if err != nil || cursor != info.cursor || out.Len() != len(valid) {
			t.Fatal("rekey", cursor, err)
		}
		if _, err := readTenantSnapshot(t.Context(), bytes.NewReader(out.Bytes()), cipher, "t0", "docs", nil, nil); err == nil {
			t.Fatal("old key opened new snapshot")
		}
		rotated, err := readTenantSnapshot(t.Context(), bytes.NewReader(out.Bytes()), reader, "t0", "docs", nil, nil)
		if err != nil || rotated.archive == info.archive || rotated.rows != info.rows || rotated.terminal != info.terminal || rotated.cursor != info.cursor {
			t.Fatal("rotated checkpoint mismatch", err)
		}
	})
	damaged := bytes.Clone(valid)
	damaged[len(header)+4] ^= 1
	for _, bad := range [][]byte{damaged, valid[:len(valid)-1], append(bytes.Clone(valid), 0)} {
		if _, err := readTenantSnapshot(t.Context(), bytes.NewReader(bad), cipher, "t0", "docs", nil, nil); err == nil {
			t.Fatal("invalid snapshot")
		}
	}
	for _, bad := range []struct {
		tenant, source string
		header         []byte
	}{{"t1", "docs", nil}, {"t0", "other", nil}, {"t0", "docs", []byte("replaced")}} {
		if _, err := readTenantSnapshot(t.Context(), bytes.NewReader(valid), cipher, bad.tenant, bad.source, bad.header, nil); err == nil {
			t.Fatal("snapshot identity changed")
		}
	}
}

// Return EOF after the first page of the second pass. This simulates
// losing the local reader after the first insert and checkpoint commit.
type interruptedTenantSnapshot struct {
	*io.SectionReader
	passes int
	end    int64
}

func (r *interruptedTenantSnapshot) Seek(n int64, whence int) (int64, error) {
	r.passes++
	if r.passes == 2 {
		// The verification pass saw the complete file. Lose the second
		// page only after the first restore transaction can commit.
		r.SectionReader = io.NewSectionReader(r.SectionReader, 0, r.end)
	}
	return r.SectionReader.Seek(n, whence)
}

func createTenantStreamFile(t *testing.T, dir, name string) *os.File {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
	return f
}

func TestTenantRotatingStream(t *testing.T) {
	args := flag.Args()
	if len(args) != 3 || !strings.HasPrefix(args[0], "tenant-stream-") {
		t.Skip("requires local tenant streaming fixture")
	}
	var auth struct {
		Password                        string
		Key, SegmentKey, DestinationKey []byte
		Pins                            TenantSegmentPins
		SourceSHA256                    string
	}
	if err := json.NewDecoder(io.LimitReader(os.Stdin, 1024)).Decode(&auth); err != nil {
		t.Fatal(err)
	}
	dir := args[2]
	switch args[0] {
	case "tenant-stream-export", "tenant-stream-migrate":
		exportTenantStream(t, tenantFixtureClient(t, args[1], "tenant-worker", auth.Password), dir, auth.Key, auth.SegmentKey, args[0] == "tenant-stream-migrate")
	case "tenant-stream-merge":
		mergeTenantStream(t, dir, auth.Key, auth.SegmentKey, auth.DestinationKey, auth.Pins)
	case "tenant-stream-rekey":
		f, err := os.Open(filepath.Join(dir, "merged"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		recordTenantBackupPin(t, dir, "merged", "3", f, auth.Key, auth.SourceSHA256)
		dst := createTenantStreamFile(t, dir, "rotated")
		digest := sha256.New()
		cursor, err := RekeyTenantSnapshot(t.Context(), io.MultiWriter(dst, digest), f, "t0", "tenant_docs", auth.Key, auth.DestinationKey, auth.SourceSHA256)
		if err != nil || cursor.After != 2 {
			t.Fatal("rotation failed", err)
		}
		if err := dst.Sync(); err != nil {
			t.Fatal(err)
		}
		if _, err := dst.Seek(0, io.SeekStart); err != nil {
			t.Fatal(err)
		}
		recordTenantBackupPin(t, dir, "rotated", "4", dst, auth.DestinationKey, fmt.Sprintf("%x", digest.Sum(nil)))
	case "tenant-stream-chain":
		base, err := os.Open(filepath.Join(dir, "base"))
		if err != nil {
			t.Fatal(err)
		}
		defer base.Close()
		segment, err := os.Open(filepath.Join(dir, "segment"))
		if err != nil {
			t.Fatal(err)
		}
		defer segment.Close()
		merged, err := os.Open(filepath.Join(dir, "merged"))
		if err != nil {
			t.Fatal(err)
		}
		handle, err := ReopenTenantSnapshotRestore(t.Context(), merged, base, segment, "t0", "tenant_docs", auth.Key, auth.SegmentKey, auth.DestinationKey, dir, auth.Pins, auth.SourceSHA256)
		closeErr := merged.Close()
		if err != nil || closeErr != nil {
			t.Fatal(err, closeErr)
		}
		clear(auth.Key)
		clear(auth.SegmentKey)
		restoreTenantStream(t, tenantFixtureClient(t, args[1], "tenant-worker", auth.Password), merged.Name(), auth.DestinationKey, "", handle)
	case "tenant-stream-restore", "tenant-stream-restore-merged":
		if len(auth.SegmentKey) != 0 || len(auth.DestinationKey) != 0 || auth.Pins != (TenantSegmentPins{}) {
			t.Fatal("unexpected historical material")
		}
		name := "rotated"
		if args[0] == "tenant-stream-restore-merged" {
			name = "merged"
		}
		restoreTenantStream(t, tenantFixtureClient(t, args[1], "tenant-worker", auth.Password), filepath.Join(dir, name), auth.Key, auth.SourceSHA256, nil)
	default:
		t.Fatal("unknown stream phase")
	}
}

func exportTenantStream(t *testing.T, c *AntflyClient, dir string, key, segmentKey []byte, migrate bool) {
	ctx := t.Context()
	base := createTenantStreamFile(t, dir, "base")
	baseHash := sha256.New()
	dst := io.MultiWriter(base, baseHash)
	if migrate {
		// Capture the trusted source pin directly at export. Never stage
		// the in-memory plaintext archive in the recovery directory.
		raw, err := c.BackupTenantDocuments(ctx, "tenant_docs", 3)
		if err != nil {
			t.Fatal(err)
		}
		pin := fmt.Sprintf("%x", sha256.Sum256(raw))
		_, err = MigrateTenantBackup(ctx, dst, raw, "t0", "tenant_docs", key, pin)
		clear(raw)
		if err != nil {
			t.Fatal(err)
		}
	} else if _, err := c.WriteTenantSnapshot(ctx, dst, "tenant_docs", 3, key); err != nil {
		t.Fatal(err)
	}
	// One SDK transaction spans the old admission limit and two log
	// fragments. Replay it without retaining a decoded base snapshot.
	part, err := NewTenantPartition("t0")
	if err != nil {
		t.Fatal(err)
	}
	statements := make([]TenantStatement, 129)
	for i := range statements {
		label := fmt.Sprintf("added-%03d", i)
		id, err := part.Key(label)
		if err != nil {
			t.Fatal(err)
		}
		k, _ := json.Marshal(id)
		v, _ := json.Marshal(label)
		statements[i] = TenantStatement{Statement: "INSERT INTO tenant_docs (_id,account,label,embedding) VALUES ($1,'t0',$2,'[1,0]')", Parameters: []json.RawMessage{k, v}}
	}
	tx, err := c.CommitTenantTransaction(ctx, "tenant_docs", "increment", statements)
	if err != nil || tx.RowsAffected != 129 {
		t.Fatal(tx, err)
	}
	if _, err := base.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	segment := createTenantStreamFile(t, dir, "segment")
	end, err := c.WriteTenantSnapshotSegmentPinned(ctx, segment, base, "t0", "tenant_docs", key, segmentKey, fmt.Sprintf("%x", baseHash.Sum(nil)))
	if err != nil || end.After != 2 {
		t.Fatal(end, err)
	}
}

type lostTenantRestoreAck struct {
	http.RoundTripper
	calls int
	lost  int
}

func (l *lostTenantRestoreAck) RoundTrip(r *http.Request) (*http.Response, error) {
	l.calls++
	resp, err := l.RoundTripper.RoundTrip(r)
	if (l.calls != 2 && l.calls != 3) || err != nil || resp.StatusCode != http.StatusOK {
		return resp, err
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return nil, err
	}
	l.lost++
	return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader(`{"error":"tenant operation unavailable"}`))}, nil
}

func mergeTenantStream(t *testing.T, dir string, key, segmentKey, destinationKey []byte, pins TenantSegmentPins) {
	ctx := t.Context()
	base, err := os.Open(filepath.Join(dir, "base"))
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	segment, err := os.Open(filepath.Join(dir, "segment"))
	if err != nil {
		t.Fatal(err)
	}
	defer segment.Close()
	resolve := func(_ context.Context, ref, version string) ([32]byte, error) {
		if ref == "fixture" && version == "1" && len(key) == 32 {
			return [32]byte(key), nil
		}
		if ref == "fixture" && version == "2" && len(segmentKey) == 32 {
			return [32]byte(segmentKey), nil
		}
		return [32]byte{}, errTenantBackup
	}
	bp := TenantBackupPin{SHA256: pins.BaseSHA256, KeyReference: "fixture", KeyVersion: "1"}
	sp := TenantBackupPin{SHA256: pins.SegmentSHA256, KeyReference: "fixture", KeyVersion: "2"}
	report, err := VerifyTenantBackupInventory(ctx, "t0", "tenant_docs", base, bp, segment, &sp, resolve)
	if err != nil || report.BaseRows != 9 || report.End.After != 2 {
		t.Fatal("inventory failed", err)
	}
	if err := json.NewEncoder(createTenantStreamFile(t, dir, "inventory.json")).Encode(report); err != nil {
		t.Fatal(err)
	}
	if _, err := segment.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	next := createTenantStreamFile(t, dir, "merged")
	applied, err := PrepareTenantSnapshotRestore(ctx, next, base, segment, "t0", "tenant_docs", key, segmentKey, destinationKey, dir, pins)
	if err != nil || applied.end.After != 2 {
		t.Fatal("merge failed", err)
	}
	if err := next.Sync(); err != nil {
		t.Fatal(err)
	}
}

func recordTenantBackupPin(t *testing.T, dir, name, version string, f *os.File, key []byte, digest string) {
	t.Helper()
	pin := TenantBackupPin{SHA256: digest, KeyReference: "fixture", KeyVersion: version}
	resolve := func(_ context.Context, ref, v string) ([32]byte, error) {
		if ref != "fixture" || v != version || len(key) != 32 {
			return [32]byte{}, errTenantBackup
		}
		return [32]byte(key), nil
	}
	report, err := VerifyTenantBackupInventory(t.Context(), "t0", "tenant_docs", f, pin, nil, nil, resolve)
	if err != nil || report.BaseRows != 138 || report.End.After != 2 {
		t.Fatal("standalone inventory failed", err)
	}
	if err := json.NewEncoder(createTenantStreamFile(t, dir, name+".json")).Encode(report); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
}

func restoreTenantStream(t *testing.T, c *AntflyClient, path string, key []byte, pin string, merge *TenantSnapshotMerge) {
	ctx := t.Context()
	next, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	var admission *TenantRestoreAdmission
	restore := func(r io.ReadSeeker) (int, error) {
		var result *TenantRestoreAdmission
		var n int
		var err error
		if merge != nil {
			n, result, err = merge.Restore(ctx, c, r, "tenant_restore", key)
		} else {
			n, result, err = c.RestoreTenantSnapshotWithAdmission(ctx, r, "t0", "tenant_docs", "tenant_restore", key, pin)
		}
		if (result != nil) != (err == nil) || (admission != nil && (result == nil || *result != *admission)) {
			t.Fatal("inconsistent restore admission")
		}
		admission = result
		return n, err
	}
	info, err := next.Stat()
	if err != nil {
		t.Fatal(err)
	}
	size := info.Size()
	if n, err := restore(io.NewSectionReader(next, 0, size-1)); err == nil || n != 0 {
		t.Fatal("truncated file", n, err)
	}
	aead, err := tenantBackupCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	first := int64(aead.Overhead())
	var length [4]byte
	if _, err := next.ReadAt(length[:], first); err != nil {
		t.Fatal(err)
	}
	reader := &interruptedTenantSnapshot{SectionReader: io.NewSectionReader(next, 0, size), end: first + 4 + int64(binary.BigEndian.Uint32(length[:]))}
	// Lose the first page acknowledgement and the first checkpoint
	// response after the live cluster accepted them. The SDK must observe that checkpoint in the same pass
	// before reaching the injected EOF at the second page.
	transport, ok := c.client.Client.(*http.Client)
	if !ok {
		t.Fatalf("expected fixture HTTP client, got %T", c.client.Client)
	}
	httpClient := *transport
	lost := &lostTenantRestoreAck{RoundTripper: transport.Transport}
	if lost.RoundTripper == nil {
		lost.RoundTripper = http.DefaultTransport
	}
	httpClient.Transport = lost
	c.client.Client = &httpClient
	n, err := restore(reader)
	c.client.Client = transport
	if !errors.Is(err, io.EOF) || n != 128 || lost.lost != 2 || lost.calls != 4 {
		t.Fatal("interrupted page", n, err, lost.lost, lost.calls)
	}
	for range 2 {
		if n, err := restore(next); err != nil || n != 138 {
			t.Fatal("resume", n, err)
		}
	}
	raw, err := json.Marshal(admission)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("tenant_admission=%s", raw)
}

func TestTenantBackupRowValidation(t *testing.T) {
	part, err := NewTenantPartition("t0")
	if err != nil {
		t.Fatal(err)
	}
	meta := tenantSnapshot{TenantID: "t0", TenantColumn: "owner"}
	for _, doc := range []string{
		`{"owner":"t1","owner":"t0"}`,
		`{"owner":"t0","own\u0065r":"t0"}`,
		`{"owner":null}`,
		`{"nested":{"owner":"t0"}}`,
		`{"owner":"t0","\u005fid":"other"}`,
		`{"owner":"t0","":0}`,
		`{"owner":"t0","nested":[}`,
		`{"owner":"t0"} {}`,
		`{"owner":"t0"`,
	} {
		if validArchiveRows(part, meta, map[string]json.RawMessage{"t/dDA/YQ": json.RawMessage(doc)}) {
			t.Fatalf("accepted %s", doc)
		}
	}
	rows := map[string]json.RawMessage{
		"t/dDA/YQ": json.RawMessage(`{"own\u0065r":"t\u0030","nested":{"_id":1,"items":[true,null,42]}}`),
		"t/dDA/Yg": json.RawMessage(`{"text":"first","owner":"t0"} `),
	}
	if !validArchiveRows(part, meta, rows) {
		t.Fatal("valid rows rejected")
	}
}

func TestTenantRestoreProgressBounds(t *testing.T) {
	req := tenantRestoreRequest{Total: 300, Archive: "snapshot"}
	for _, test := range []struct {
		rows  int
		head  uint64
		valid bool
	}{
		{0, 0, true}, {0, 1, false}, {128, 1, true}, {129, 1, false}, {129, 2, true}, {129, 129, true}, {129, 130, false}, {301, 3, false}, {1, ^uint64(0), false},
	} {
		p := tenantRestoreProgress{Total: req.Total, Rows: test.rows, Head: test.head, Archive: req.Archive, Scope: "grant"}
		if p.Rows > 0 {
			p.Last = "t/dDA/a"
		}
		if p.validFor(req, tenantRestoreProgress{}) != test.valid {
			t.Fatal(test)
		}
	}
}

func TestTenantRestoreRejectsUnconfirmedCheckpoint(t *testing.T) {
	key := bytes.Repeat([]byte{12}, 32)
	aead, err := tenantBackupCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	rows := map[string]json.RawMessage{"t/dDA/a": json.RawMessage(`{"owner":"t0"}`)}
	snap := tenantSnapshot{Version: 1, Source: "docs", TenantID: "t0", TenantColumn: "owner", Cursor: TenantLogCursor{Scope: "grant"}, Rows: rows}
	raw, err := snap.encode()
	if err != nil {
		t.Fatal(err)
	}
	var stream bytes.Buffer
	w, err := newTenantStreamWriter(&stream, aead, "docs")
	if err != nil {
		t.Fatal(err)
	}
	page := TenantExportPage{TenantID: "t0", TenantColumn: "owner", Scope: "grant", WholeTenant: true, Rows: rows, Next: "t/dDA/a"}
	if err := w.frame(page, 0); err != nil {
		t.Fatal(err)
	}
	page.Rows = map[string]json.RawMessage{}
	page.Next = ""
	if err := w.frame(page, 1); err != nil {
		t.Fatal(err)
	}

	for _, resume := range []bool{false, true} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var sql SQLRequest
			var req tenantRestoreRequest
			if json.NewDecoder(r.Body).Decode(&sql) != nil || len(sql.Parameters) != 2 || json.Unmarshal(sql.Parameters[0], &req) != nil {
				t.Error("bad restore request")
				w.WriteHeader(400)
				return
			}
			reply := tenantRestoreProgress{Scope: "grant", Total: req.Total, Archive: req.Archive}
			if resume || req.After != nil {
				reply.Rows, reply.Head, reply.Last = 1, 1, "t/dDA/b"
			}
			data, _ := json.Marshal(reply)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"columns": []any{map[string]any{"name": "restore", "type": "string"}}, "rows": [][]string{{string(data)}}})
		}))
		defer server.Close()
		c, err := NewAntflyClient(server.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if n, err := c.RestoreTenantDocuments(t.Context(), "dest", raw); n != 0 || err != errTenantDelivery {
			t.Fatal("document checkpoint", resume, n, err)
		}
		if n, err := c.RestoreTenantSnapshot(t.Context(), bytes.NewReader(stream.Bytes()), "t0", "docs", "dest", key); n != 0 || err != errTenantDelivery {
			t.Fatal("stream checkpoint", resume, n, err)
		}
	}
}

func TestTenantRestoreUnavailableSignal(t *testing.T) {
	const unavailable = `{"error":"tenant operation unavailable"}`
	for _, tc := range []struct {
		code  int
		body  string
		match bool
	}{
		{503, unavailable, true},
		{403, unavailable, false},
		{409, unavailable, false},
		{503, `{"error":"tenant operation unavailable","code":"42501"}`, false},
		{503, `{"error":"tenant operation unavailable"`, false},
	} {
		_, err := readSQLBody(&http.Response{StatusCode: tc.code, Body: io.NopCloser(strings.NewReader(tc.body))}, true)
		if err == nil || errors.Is(err, ErrTenantOperationUnavailable) != tc.match {
			t.Fatal(tc, err)
		}
	}
}

func TestTenantMutationOutcomeUnknownSignal(t *testing.T) {
	const unknown = `{"error":"tenant mutation outcome unknown"}`
	for _, tc := range []struct {
		status int
		body   string
		match  bool
	}{
		{503, unknown, true},
		{403, unknown, false},
		{409, unknown, false},
		{503, `{"error":"tenant mutation outcome unknown","code":"42501"}`, false},
		{503, `{"error":"tenant mutation outcome unknown"`, false},
		{503, `{"error":"tenant operation unavailable"}`, false},
	} {
		_, err := readSQLBody(&http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.body))}, true)
		if err == nil || errors.Is(err, ErrTenantMutationOutcomeUnknown) != tc.match {
			t.Fatal(tc, err)
		}
	}
}

// A lost acknowledgement and unavailable checkpoint leave the caller
// uncertain. A new invocation must read the cursor before sending the suffix.
func TestTenantRestoreLostPageResponse(t *testing.T) {
	key := bytes.Repeat([]byte{27}, 32)
	aead, err := tenantBackupCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	var snapshot bytes.Buffer
	writer, err := newTenantStreamWriter(&snapshot, aead, "docs")
	if err != nil {
		t.Fatal(err)
	}
	for i, k := range []string{"t/dDA/a", "t/dDA/b", ""} {
		page := TenantExportPage{TenantID: "t0", TenantColumn: "owner", Scope: "source", WholeTenant: true, Rows: make(map[string]json.RawMessage), Next: k}
		if k != "" {
			page.Rows[k] = json.RawMessage(`{"owner":"t0"}`)
		}
		if err := writer.frame(page, uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	// Two one-row frames also fit into one page by row count. Only the
	// authenticated frame boundaries distinguish the two checkpoints.
	t.Run("resume head must match frame count", func(t *testing.T) {
		pin := fmt.Sprintf("%x", sha256.Sum256(snapshot.Bytes()))
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reply := tenantRestoreProgress{Scope: "destination", Total: 2, Archive: pin, Rows: 2, Head: 1, Last: "t/dDA/b"}
			data, _ := json.Marshal(reply)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"columns": []any{map[string]any{"name": "restore", "type": "string"}}, "rows": [][]string{{string(data)}}})
		}))
		defer server.Close()
		c, err := NewAntflyClient(server.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		n, err := c.RestoreTenantSnapshotPinned(t.Context(), bytes.NewReader(snapshot.Bytes()), "t0", "docs", "dest", key, pin)
		if n != 0 || err != errTenantDelivery {
			t.Fatal("inconsistent log head", n, err)
		}
	})
	for _, lostReads := range []int{1, 4} {
		t.Run(fmt.Sprintf("lost checkpoint replies %d", lostReads), func(t *testing.T) {
			checkTenantLostReply(t, &snapshot, key, lostReads)
		})
	}
}

func checkTenantLostReply(t *testing.T, snapshot *bytes.Buffer, key []byte, lostReads int) {
	var progress tenantRestoreProgress
	var requests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		var sql SQLRequest
		var req tenantRestoreRequest
		if json.NewDecoder(r.Body).Decode(&sql) != nil || len(sql.Parameters) != 2 || json.Unmarshal(sql.Parameters[0], &req) != nil || req.Total != 2 || req.Archive == "" {
			t.Error("invalid restore request")
			w.WriteHeader(400)
			return
		}
		if requests == 1 {
			progress = tenantRestoreProgress{Total: 2, Scope: "destination", Archive: req.Archive}
		}
		if req.Archive != progress.Archive || (req.After == nil) != (requests == 1 || (requests >= 3 && requests <= 3+lostReads)) || requests > 4+lostReads {
			t.Error("expected probe before resume", requests)
			w.WriteHeader(409)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if requests >= 3 && requests < 3+lostReads {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"error":"tenant operation unavailable"}`)
			return
		}
		if req.After != nil {
			want := []string{"t/dDA/a", "t/dDA/b"}[progress.Rows]
			if req.Scope != progress.Scope || *req.After != progress.Rows || len(req.Inserts) != 1 || req.Inserts[want] == nil {
				t.Error("replayed or skipped committed row")
				w.WriteHeader(409)
				return
			}
			progress.Rows++
			progress.Head++
			progress.Last = want
			if requests == 2 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"error":"tenant operation unavailable"}`)
				return
			}
		}
		data, _ := json.Marshal(progress)
		_ = json.NewEncoder(w).Encode(map[string]any{"columns": []any{map[string]any{"name": "restore", "type": "string"}}, "rows": [][]string{{string(data)}}})
	}))
	defer server.Close()
	c, err := NewAntflyClient(server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	pin := fmt.Sprintf("%x", sha256.Sum256(snapshot.Bytes()))
	attempt := func(digest string) (int, error) {
		n, admission, err := c.RestoreTenantSnapshotWithAdmission(t.Context(), bytes.NewReader(snapshot.Bytes()), "t0", "docs", "dest", key, digest)
		if err != nil {
			if admission != nil {
				t.Fatal("partial restore supplied admission")
			}
		} else if admission == nil || admission.Members.Base != pin || admission.EndAfter != 0 {
			t.Fatal("incorrect source admission", admission)
		}
		return n, err
	}
	reject := func() {
		t.Helper()
		before := requests
		for _, wrong := range []string{"", pin[:63], strings.Repeat("0", 64)} {
			if n, err := attempt(wrong); n != 0 || err != errTenantBackup || requests != before {
				t.Fatalf("unexpected pinned restore result %d %v requests=%d", n, err, requests)
			}
		}
	}
	reject()
	restore := func() (int, error) { return attempt(pin) }
	if lostReads == 4 {
		if n, err := restore(); n != 0 || !errors.Is(err, ErrTenantOperationUnavailable) || requests != 6 {
			t.Fatal("unconfirmed page", n, err, requests)
		}
		reject()
	}
	if n, err := restore(); n != 2 || err != nil || requests != 4+lostReads {
		t.Fatal("resume after transient checkpoint failure", n, err, requests)
	}
	reject()
}

func TestTenantRestoreReconcilePage(t *testing.T) {
	previous := tenantRestoreProgress{Archive: "snapshot", Total: 5, Scope: "grant", Rows: 2, Head: 1, Last: "t/dDA/b"}
	req := tenantRestoreRequest{
		Archive: previous.Archive, Total: previous.Total, Scope: previous.Scope,
		TenantID: "t0", TenantColumn: "owner", After: &previous.Rows,
		Inserts: map[string]json.RawMessage{
			"t/dDA/c": json.RawMessage(`{"owner":"t0"}`),
			"t/dDA/d": json.RawMessage(`{"owner":"t0"}`),
		},
	}
	accepted := previous
	accepted.Rows, accepted.Head, accepted.Last = 4, 2, "t/dDA/d"
	for _, tc := range []struct {
		name        string
		status      int
		probeStatus int
		change      func(*tenantRestoreProgress)
		want        error
	}{
		{"committed", 503, 200, nil, nil},
		{"uncertain committed", 503, 200, nil, nil},
		{"uncertain unchanged", 503, 200, func(p *tenantRestoreProgress) { *p = previous }, ErrTenantMutationOutcomeUnknown},
		{"uncertain denied", 503, 403, nil, nil},
		{"uncertain wrong scope", 503, 200, func(p *tenantRestoreProgress) { p.Scope = "other" }, errTenantDelivery},
		{"unchanged", 503, 200, func(p *tenantRestoreProgress) { *p = previous }, ErrTenantOperationUnavailable},
		{"wrong key", 503, 200, func(p *tenantRestoreProgress) { p.Last = "t/dDA/e" }, errTenantDelivery},
		{"different archive", 503, 200, func(p *tenantRestoreProgress) { p.Archive = "other" }, errTenantDelivery},
		{"different scope", 503, 200, func(p *tenantRestoreProgress) { p.Scope = "changed" }, errTenantDelivery},
		{"different event", 503, 200, func(p *tenantRestoreProgress) { p.Head++ }, errTenantDelivery},
		{"partial", 503, 200, func(p *tenantRestoreProgress) { p.Rows-- }, errTenantDelivery},
		{"conflicting probe", 503, 409, nil, nil},
		{"denied probe", 503, 403, nil, nil},
		{"conflicting write", 409, 0, nil, nil},
		{"denied write", 403, 0, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				var sql SQLRequest
				var q tenantRestoreRequest
				if json.NewDecoder(r.Body).Decode(&sql) != nil || len(sql.Parameters) != 2 || json.Unmarshal(sql.Parameters[0], &q) != nil || q.Archive != req.Archive || q.Total != req.Total || q.TenantID != req.TenantID || q.TenantColumn != req.TenantColumn {
					t.Error("invalid restore identity")
					w.WriteHeader(400)
					return
				}
				status := tc.status
				if calls == 1 {
					if q.After == nil || *q.After != previous.Rows || len(q.Inserts) != 2 || q.Scope != previous.Scope {
						t.Error("missing page")
					}
				} else {
					if calls > 5 || tc.probeStatus == 0 || q.After != nil || q.Inserts != nil || q.Scope != "" {
						t.Error("unexpected request or replay")
						w.WriteHeader(400)
						return
					}
					status = tc.probeStatus
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				if calls == 1 && strings.HasPrefix(tc.name, "uncertain ") {
					_, _ = io.WriteString(w, `{"error":"tenant mutation outcome unknown"}`)
					return
				}
				if status != 200 {
					_, _ = io.WriteString(w, `{"error":"tenant operation unavailable"}`)
					return
				}
				reply := accepted
				if tc.change != nil {
					tc.change(&reply)
				}
				data, _ := json.Marshal(reply)
				_ = json.NewEncoder(w).Encode(map[string]any{"columns": []any{map[string]any{"name": "restore", "type": "string"}}, "rows": [][]string{{string(data)}}})
			}))
			defer server.Close()
			c, err := NewAntflyClient(server.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			p, err := c.tenantRestoreStep(t.Context(), "dest", req, previous)
			wantCalls := 2
			if tc.probeStatus == 0 {
				wantCalls = 1
			}
			if tc.want == ErrTenantOperationUnavailable || tc.want == ErrTenantMutationOutcomeUnknown {
				wantCalls = 5
			}
			if calls != wantCalls {
				t.Fatal("request count", calls)
			}
			if tc.probeStatus != 200 {
				if err == nil || errors.Is(err, ErrTenantOperationUnavailable) || p != previous {
					t.Fatal(p, err)
				}
				return
			}
			want := previous
			if tc.want == nil {
				want = accepted
			}
			if !errors.Is(err, tc.want) || p != want {
				t.Fatal(p, err)
			}
		})
	}
}

func TestTenantRestoreProbeBackoff(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		calls   int
		elapsed time.Duration
		want    error
	}{
		{"bounded", time.Minute, 4, 1300 * time.Millisecond, ErrTenantOperationUnavailable},
		{"deadline", 200 * time.Millisecond, 2, 200 * time.Millisecond, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, err := NewAntflyClient("http://test", nil)
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				calls := 0
				c.client.Client = &http.Client{Transport: admissionRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					calls++
					defer r.Body.Close()
					var sql SQLRequest
					var q tenantRestoreRequest
					if json.NewDecoder(r.Body).Decode(&sql) != nil || len(sql.Parameters) != 2 || json.Unmarshal(sql.Parameters[0], &q) != nil || q.After != nil || q.Inserts != nil || q.Scope != "" || q.Archive != "snapshot" {
						t.Fatal("expected read-only checkpoint")
					}
					return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader(`{"error":"tenant operation unavailable"}`))}, nil
				})}
				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), tc.timeout)
				defer cancel()
				p, err := c.tenantRestoreStep(ctx, "dest", tenantRestoreRequest{Archive: "snapshot", TenantID: "t0", TenantColumn: "owner", Total: 1}, tenantRestoreProgress{})
				if !errors.Is(err, tc.want) || p != (tenantRestoreProgress{}) || calls != tc.calls || time.Since(start) != tc.elapsed {
					t.Fatal(p, err, calls, time.Since(start))
				}
			})
		})
	}
}

func TestMigrateTenantBackup(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	aead, err := tenantBackupCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	part, err := NewTenantPartition("t0")
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{0, 1, 128, 129} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			s := tenantSnapshot{Version: 1, TenantID: "t0", TenantColumn: "account", Source: "docs",
				Cursor: TenantLogCursor{Scope: "private-scope", After: 37}, Rows: map[string]json.RawMessage{}}
			for i := n; i > 0; i-- {
				k, err := part.Key(fmt.Sprintf("row-%04d", i))
				if err != nil {
					t.Fatal(err)
				}
				s.Rows[k] = json.RawMessage(fmt.Sprintf(`{"account":"t0","private-value":9007199254740993,"i":%d}`, i))
			}
			raw, err := s.encode()
			if err != nil {
				t.Fatal(err)
			}
			pin := fmt.Sprintf("%x", sha256.Sum256(raw))
			var dst bytes.Buffer
			cursor, err := MigrateTenantBackup(t.Context(), &dst, raw, "t0", "docs", key, pin)
			if err != nil || cursor != s.Cursor || fmt.Sprintf("%x", sha256.Sum256(raw)) != pin {
				t.Fatal(cursor, err)
			}
			if bytes.Contains(dst.Bytes(), []byte("private-")) {
				t.Fatal("plaintext marker")
			}
			ciphertext := dst.Bytes()
			info, err := readTenantSnapshot(t.Context(), bytes.NewReader(ciphertext), aead, "t0", "docs", nil, func(_ int, page *TenantExportPage) error {
				for k, doc := range page.Rows {
					if !bytes.Equal(doc, s.Rows[k]) {
						t.Fatal("changed document")
					}
				}
				return nil
			})
			if err != nil || info.rows != n || info.cursor != s.Cursor || info.terminal != uint64((n+127)/128) {
				t.Fatal(info, err)
			}
			p := TenantBackupPin{SHA256: fmt.Sprintf("%x", sha256.Sum256(ciphertext)), KeyReference: "tenant", KeyVersion: "4"}
			inv, err := VerifyTenantBackupInventory(t.Context(), "t0", "docs", bytes.NewReader(ciphertext), p, nil, nil, func(context.Context, string, string) ([32]byte, error) { return [32]byte(key), nil })
			if err != nil || inv.BaseRows != n || inv.End != s.Cursor {
				t.Fatal(inv, err)
			}
		})
	}
}

func TestMigrateTenantBackupRejectsUnapprovedInput(t *testing.T) {
	s := tenantSnapshot{Version: 1, TenantID: "t0", TenantColumn: "owner", Source: "docs", Cursor: TenantLogCursor{Scope: "scope", After: 8}, Rows: map[string]json.RawMessage{}}
	raw, err := s.encode()
	if err != nil {
		t.Fatal(err)
	}
	pin := fmt.Sprintf("%x", sha256.Sum256(raw))
	broken := bytes.Replace(raw, []byte(`"after":8`), []byte(`"after":9`), 1)
	key := bytes.Repeat([]byte{3}, 32)
	ctx := t.Context()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	for _, test := range []struct {
		ctx                 context.Context
		raw, key            []byte
		tenant, source, pin string
	}{
		{ctx, raw, key, "t0", "docs", ""},
		{ctx, raw, key, "t0", "docs", strings.Repeat("e", 64)},
		{ctx, raw, key, "t1", "docs", pin},
		{ctx, raw, key, "t0", "wrong", pin},
		{ctx, raw, key[:31], "t0", "docs", pin},
		{cancelled, raw, key, "t0", "docs", pin},
		{ctx, broken, key, "t0", "docs", fmt.Sprintf("%x", sha256.Sum256(broken))},
	} {
		var dst bytes.Buffer
		cursor, err := MigrateTenantBackup(test.ctx, &dst, test.raw, test.tenant, test.source, test.key, test.pin)
		if err == nil || cursor != (TenantLogCursor{}) || dst.Len() != 0 {
			t.Fatal("published invalid input", cursor, err)
		}
	}
}

type interruptedTenantMigration struct {
	buf    bytes.Buffer
	writes int
}

func (w *interruptedTenantMigration) Write(data []byte) (int, error) {
	w.writes++
	if w.writes == 3 { // Only part of the terminal frame reaches the destination.
		data = data[:len(data)/2]
	}
	return w.buf.Write(data)
}

func TestMigrateTenantBackupPublication(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	s := tenantSnapshot{Version: 1, TenantID: "t0", TenantColumn: "owner", Source: "docs", Cursor: TenantLogCursor{Scope: "scope", After: 8}, Rows: map[string]json.RawMessage{}}
	for _, size := range []int{8, maxSnapshotPageBytes} {
		s.Rows["t/dDA/YQ"] = json.RawMessage(`{"owner":"t0","value":"` + strings.Repeat("x", size) + `"}`)
		raw, err := s.encode()
		if err != nil {
			t.Fatal(err)
		}
		pin := fmt.Sprintf("%x", sha256.Sum256(raw))
		var dst interruptedTenantMigration
		cursor, err := MigrateTenantBackup(t.Context(), &dst, raw, "t0", "docs", key, pin)
		if err == nil || cursor != (TenantLogCursor{}) {
			t.Fatal("published partial snapshot")
		}
		if size == maxSnapshotPageBytes {
			if dst.writes != 0 {
				t.Fatal("oversized row reached writer")
			}
			continue
		}
		if !errors.Is(err, io.ErrShortWrite) || dst.writes != 3 {
			t.Fatal(err)
		}
		aead, err := tenantBackupCipher(key)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := readTenantSnapshot(t.Context(), &dst.buf, aead, "t0", "docs", nil, nil); err == nil {
			t.Fatal("missing terminal frame accepted")
		}
	}
}

func TestTenantBackupCommitIdentity(t *testing.T) {
	first := TenantLogEntry{Sequence: 7, First: 7, Last: 8, Generation: 9, Epoch: 10, Schema: 11, Inserts: map[string]json.RawMessage{"doc": json.RawMessage(`{"data":true}`)}}
	next := first
	next.Sequence = 8
	next.Inserts = map[string]json.RawMessage{}
	var open tenantCommitIdentity
	if open.accept(&next, 8) == nil || open.accept(&first, 7) == nil {
		t.Fatal("accepted partial commit")
	}
	if err := open.accept(&first, 8); err != nil {
		t.Fatal(err)
	}
	first = TenantLogEntry{}
	for _, change := range []func(*TenantLogEntry){
		func(e *TenantLogEntry) { e.First++ },
		func(e *TenantLogEntry) { e.Last++ },
		func(e *TenantLogEntry) { e.Generation++ },
		func(e *TenantLogEntry) { e.Epoch++ },
		func(e *TenantLogEntry) { e.Schema++ },
	} {
		changed := next
		change(&changed)
		if open.accept(&changed, 9) == nil {
			t.Fatal("accepted changed commit")
		}
	}
	if err := open.accept(&next, 8); err != nil || open != (tenantCommitIdentity{}) {
		t.Fatal("unfinished commit", err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		begin := next
		begin.Sequence = 7
		if open.accept(&begin, 8) != nil || open.accept(&next, 8) != nil {
			panic("invalid commit")
		}
	}); allocs != 0 {
		t.Fatalf("commit tracking allocated %v times", allocs)
	}
}
