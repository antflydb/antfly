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
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"
)

// The Python fixture runs each phase in a fresh process. No source client,
// cursor, or partially decoded page can survive the cluster transition.
func TestTenantLargeRestore(t *testing.T) {
	args := flag.Args()
	if len(args) != 3 || (args[0] != "large-export" && args[0] != "large-interrupt" && args[0] != "large-checkpoint" && args[0] != "large-resume" && args[0] != "large-verify") {
		t.Skip("requires local tenant recovery fixture")
	}
	// Each invocation owns one phase. Report process RSS separately from
	// cumulative Go allocations, including any retries and file rechecks.
	var startMemory runtime.MemStats
	runtime.ReadMemStats(&startMemory)
	defer func() {
		var end runtime.MemStats
		runtime.ReadMemStats(&end)
		t.Logf("phase=%s allocated_bytes=%d gc_cycles=%d", args[0], end.TotalAlloc-startMemory.TotalAlloc, end.NumGC-startMemory.NumGC)
		logTenantProbeRSS(t, args[0])
	}()
	var auth struct {
		Password string
		Key      []byte
	}
	if err := json.NewDecoder(io.LimitReader(os.Stdin, 512)).Decode(&auth); err != nil {
		t.Fatal(err)
	}
	c := tenantFixtureClient(t, args[1], "tenant-worker", auth.Password)
	ctx := t.Context()
	const total = 8193
	// Bound the payload of each coordinated write to about 260 KiB.
	const pageRows = 64
	if args[0] == "large-export" {
		f := createTenantStreamFile(t, args[2], "snapshot")
		start := time.Now()
		if _, err := c.WriteTenantSnapshot(ctx, f, "tenant_docs", pageRows, auth.Key); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		size, err := f.Seek(0, io.SeekCurrent)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("export including sync bytes=%d elapsed=%s", size, time.Since(start))
		return
	}
	f, err := os.Open(filepath.Join(args[2], "snapshot"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil || stat.Size() <= 32<<20 {
		t.Fatal("snapshot must exceed 32 MiB", err)
	}
	aead, err := tenantBackupCipher(auth.Key)
	if err != nil {
		t.Fatal(err)
	}
	restore := func(r io.ReadSeeker) (int, error) {
		return c.RestoreTenantSnapshot(ctx, r, "t0", "tenant_docs", "tenant_restore", auth.Key)
	}
	// Compare the persisted cursor with the authenticated file before
	// resuming. Hash all rows in physical key order without retaining them.
	expected := sha256.New()
	hashRow := func(enc *json.Encoder, key string, raw json.RawMessage) error {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(raw, &fields); err != nil {
			return err
		}
		if err := enc.Encode(key); err != nil {
			return err
		}
		return enc.Encode(fields)
	}
	enc := json.NewEncoder(expected)
	info, err := readTenantSnapshot(ctx, f, aead, "t0", "tenant_docs", nil, func(_ int, page *TenantExportPage) error {
		if args[0] != "large-verify" {
			return nil
		}
		for _, key := range slices.Sorted(maps.Keys(page.Rows)) {
			if err := hashRow(enc, key, page.Rows[key]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil || info.rows != total {
		t.Fatal("archive rows", err)
	}
	req := tenantRestoreRequest{TenantID: "t0", TenantColumn: info.column, Total: total, Archive: info.archive}
	checkpoint := func() (tenantRestoreProgress, error) {
		var p tenantRestoreProgress
		err := c.tenantWork(ctx, "tenant_restore", "RESTORE TENANT DOCUMENTS", "restore", req, &p)
		if err == nil && !p.validFor(req, tenantRestoreProgress{}) {
			err = errTenantDelivery
		}
		return p, err
	}
	if args[0] == "large-interrupt" {
		end := int64(aead.Overhead())
		for range 4096 / pageRows {
			var length [4]byte
			if _, err := f.ReadAt(length[:], end); err != nil {
				t.Fatal(err)
			}
			end += 4 + int64(binary.BigEndian.Uint32(length[:]))
		}
		start := time.Now()
		resumeTenantFixture(t, func() (int, error) {
			lost := &interruptedTenantSnapshot{SectionReader: io.NewSectionReader(f, 0, stat.Size()), end: end}
			n, err := restore(lost)
			if n == 4096 && errors.Is(err, io.EOF) {
				return n, nil
			}
			if err == nil {
				t.Fatal("expected interrupted read")
			}
			return n, err
		}, checkpoint, 0, 4096)
		t.Logf("verify and restore first 4096 rows elapsed=%s", time.Since(start))
		return
	}
	// Registration can precede read readiness after a rolling restart.
	// Only poll the read-only checkpoint. A successful but stale read fails.
	progress, err := checkpoint()
	for i := 0; i < 10 && errors.Is(err, ErrTenantOperationUnavailable); i++ {
		time.Sleep(2 * time.Second)
		progress, err = checkpoint()
	}
	if args[0] == "large-resume" || args[0] == "large-checkpoint" {
		if err != nil || progress.Rows != 4096 {
			t.Fatal("lost restore progress", progress.Rows, err)
		}
		if args[0] == "large-checkpoint" {
			return
		}
		start := time.Now()
		resumeTenantFixture(t, func() (int, error) { return restore(f) }, checkpoint, progress.Rows, total)
		t.Logf("reverify and restore remaining %d rows elapsed=%s", total-progress.Rows, time.Since(start))
		return
	}
	if err != nil || progress.Rows != total {
		t.Fatal("incomplete final checkpoint", progress.Rows, err)
	}
	start := time.Now()
	for attempt := 1; ; attempt++ {
		actual := sha256.New()
		dest := json.NewEncoder(actual)
		rows := 0
		_, err = c.ExportTenantDocuments(ctx, "tenant_restore", 128, func(key string, raw json.RawMessage) error {
			rows++
			return hashRow(dest, key, raw)
		})
		if attempt < 3 && errors.Is(err, ErrTenantOperationUnavailable) {
			t.Logf("destination unavailable after %d rows, restarting readback", rows)
			time.Sleep(2 * time.Second)
			continue
		}
		if err != nil || rows != total || !bytes.Equal(expected.Sum(nil), actual.Sum(nil)) {
			t.Fatal("restored row mismatch", rows, err)
		}
		t.Logf("verified %d destination rows elapsed=%s", rows, time.Since(start))
		return
	}
}

// Always re-enter through RestoreTenantSnapshot. Its initial probe reads
// the durable checkpoint even when the previous HTTP response was lost.
func resumeTenantFixture(t *testing.T, restore func() (int, error), checkpoint func() (tenantRestoreProgress, error), confirmed, expected int) {
	t.Helper()
	stalls := 0
	for {
		n, err := restore()
		if err == nil && n == expected {
			return
		}
		if !errors.Is(err, ErrTenantOperationUnavailable) {
			t.Fatal("restore stopped", n, err)
		}
		t.Logf("tenant unavailable after %d confirmed rows, rechecking progress", n)
		stalls++
		// A pending coordinator record becomes eligible for presumed
		// abort after five minutes. Allow two 30-second maintenance
		// intervals beyond that cutoff while observing the checkpoint.
		// Time alone proves nothing. Re-enter through RestoreTenantSnapshot
		// and fail on any conflict, including a still-held intent.
		const recoveryWindow = 5*time.Minute + 2*30*time.Second
		until := time.Now().Add(recoveryWindow)
		for delay := 2 * time.Second; ; delay = min(30*time.Second, delay*2) {
			time.Sleep(min(delay, time.Until(until)))
			p, err := checkpoint()
			if errors.Is(err, ErrTenantOperationUnavailable) {
				if !time.Now().Before(until) {
					t.Fatal("checkpoint unavailable throughout recovery window", confirmed)
				}
				continue
			}
			if err != nil || p.Rows < max(n, confirmed) || p.Rows > expected {
				t.Fatal("invalid checkpoint after unavailable response", p.Rows, err)
			}
			if p.Rows > n || !time.Now().Before(until) {
				if p.Rows > confirmed {
					confirmed = p.Rows
					stalls = 0
				}
				t.Logf("checkpoint after unavailable response rows=%d", p.Rows)
				break
			}
		}
		if stalls >= 3 {
			t.Fatal("no checkpoint progress", confirmed)
		}
	}
}
