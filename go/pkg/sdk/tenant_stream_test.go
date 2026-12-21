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
	"encoding/json"
	"fmt"
	"testing"
)

// Measure the two authenticated passes of a fully checkpointed restore.
// Exclude network and destination costs, which depend on the cluster.
func BenchmarkTenantSnapshotReplay(b *testing.B) {
	aead, err := tenantBackupCipher(bytes.Repeat([]byte{41}, 32))
	if err != nil {
		b.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := newTenantStreamWriter(&buf, aead, "docs")
	if err != nil {
		b.Fatal(err)
	}
	page := TenantExportPage{TenantID: "t0", TenantColumn: "owner", WholeTenant: true, Scope: "grant", Rows: make(map[string]json.RawMessage)}
	for i, size := range []int{128, 4096, 7800, 1024, 0} {
		clear(page.Rows)
		page.Next = ""
		if size > 0 {
			doc := json.RawMessage(`{"owner":"t0","body":"` + string(bytes.Repeat([]byte("x"), size)) + `"}`)
			for j := range maxSnapshotPageRows {
				page.Next = fmt.Sprintf("t/dDA/k%d%03d", i, j)
				page.Rows[page.Next] = doc
			}
		}
		if err := w.frame(page, uint64(i)); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.SetBytes(int64(buf.Len()) * 2)
	for b.Loop() {
		var frames tenantFrameBuffer
		first, err := frames.readSnapshot(b.Context(), bytes.NewReader(buf.Bytes()), aead, "t0", "docs", nil, nil)
		if err != nil {
			b.Fatal(err)
		}
		replay, err := frames.readSnapshot(b.Context(), bytes.NewReader(buf.Bytes()), aead, "t0", "docs", first.header, nil)
		if err != nil || replay.archive != first.archive || replay.rows != 4*maxSnapshotPageRows {
			b.Fatal(err)
		}
	}
}

func TestTenantSnapshotReplayReauthenticatesReusedFrames(t *testing.T) {
	aead, err := tenantBackupCipher(bytes.Repeat([]byte{91}, 32))
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := newTenantStreamWriter(&buf, aead, "docs")
	if err != nil {
		t.Fatal(err)
	}
	page := TenantExportPage{TenantID: "t0", TenantColumn: "owner", WholeTenant: true, Scope: "grant", Rows: map[string]json.RawMessage{"t/dDA/k": json.RawMessage(`{"owner":"t0","body":"private"}`)}, Next: "t/dDA/k"}
	if err := w.frame(page, 0); err != nil {
		t.Fatal(err)
	}
	end := buf.Len()
	clear(page.Rows)
	page.Next = ""
	if err := w.frame(page, 1); err != nil {
		t.Fatal(err)
	}
	var frames tenantFrameBuffer
	first, err := frames.readSnapshot(t.Context(), bytes.NewReader(buf.Bytes()), aead, "t0", "docs", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	original := &frames[0]
	zero := make([]byte, len(frames))
	if !bytes.Equal(zero, frames) {
		t.Fatal("verification left plaintext in scratch")
	}
	damaged := bytes.Clone(buf.Bytes())
	damaged[end-1] ^= 1
	if _, err := frames.readSnapshot(t.Context(), bytes.NewReader(damaged), aead, "t0", "docs", first.header, func(int, *TenantExportPage) error {
		t.Fatal("emitted a changed frame")
		return nil
	}); err != errTenantBackup {
		t.Fatal("expected authentication failure", err)
	}
	if !bytes.Equal(zero, frames) {
		t.Fatal("failed replay left data in scratch")
	}
	replay, err := frames.readSnapshot(t.Context(), bytes.NewReader(buf.Bytes()), aead, "t0", "docs", first.header, nil)
	if err != nil || replay.archive != first.archive || replay.rows != 1 || &frames[0] != original || !bytes.Equal(zero, frames) {
		t.Fatal("replay failed to reuse cleared scratch", err)
	}
}
