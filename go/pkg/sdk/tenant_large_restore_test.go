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
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"testing/synctest"
	"time"
)

// Keep diagnostics independent of server messages, SQL text and row data.
func tenantProbeOutcome(err error) string {
	var sql *SQLExecutionError
	var httpErr *sqlHTTPError
	var network net.Error
	var syntax *json.SyntaxError
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, ErrTenantMutationOutcomeUnknown):
		return "uncertain"
	case errors.Is(err, ErrTenantOperationUnavailable):
		return "unavailable"
	case errors.Is(err, errTenantDelivery):
		return "inconsistent"
	case errors.Is(err, errTenantBackup):
		return "invalid_backup"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "truncated"
	case errors.As(err, &httpErr) && httpErr.status >= 100 && httpErr.status <= 599:
		return "http_" + strconv.Itoa(httpErr.status)
	case errors.As(err, &network):
		return "network"
	case errors.Is(err, errInvalidTenantResult), errors.As(err, &syntax):
		return "invalid_response"
	case errors.As(err, &sql):
		return "sql"
	default:
		return "other"
	}
}

func TestTenantProbeOutcome(t *testing.T) {
	for err, want := range map[error]string{
		nil:                             "ok",
		ErrTenantMutationOutcomeUnknown: "uncertain",
		errors.Join(errors.New("private"), ErrTenantOperationUnavailable): "unavailable",
		errTenantBackup:          "invalid_backup",
		errTenantDelivery:        "inconsistent",
		context.DeadlineExceeded: "timeout",
		context.Canceled:         "canceled",
		io.ErrUnexpectedEOF:      "truncated",
		&SQLExecutionError{Diagnostic: SQLDiagnostic{Message: "private"}}: "sql",
		errors.New("private"):                    "other",
		&sqlHTTPError{409, "private"}:            "http_409",
		&net.OpError{Err: errors.New("private")}: "network",
		errInvalidTenantResult:                   "invalid_response",
	} {
		if got := tenantProbeOutcome(err); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
}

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
		Password     string
		SourceSHA256 string
		Key          []byte
	}
	if err := json.NewDecoder(io.LimitReader(os.Stdin, 512)).Decode(&auth); err != nil {
		t.Fatal(tenantProbeOutcome(err))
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
			t.Logf("restore_phase=%s stage=export outcome=%s", args[0], tenantProbeOutcome(err))
			t.Fatal(tenantProbeOutcome(err))
		}
		if err := f.Sync(); err != nil {
			t.Fatal(tenantProbeOutcome(err))
		}
		size, err := f.Seek(0, io.SeekCurrent)
		if err != nil {
			t.Fatal(tenantProbeOutcome(err))
		}
		t.Logf("export including sync bytes=%d elapsed=%s", size, time.Since(start))
		return
	}
	f, err := os.Open(filepath.Join(args[2], "snapshot"))
	if err != nil {
		t.Fatal(tenantProbeOutcome(err))
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil || stat.Size() <= 32<<20 {
		t.Fatal("snapshot must exceed 32 MiB", tenantProbeOutcome(err))
	}
	aead, err := tenantBackupCipher(auth.Key)
	if err != nil {
		t.Fatal(tenantProbeOutcome(err))
	}
	restore := func(r io.ReadSeeker) (int, error) {
		return c.RestoreTenantSnapshotPinned(ctx, r, "t0", "tenant_docs", "tenant_restore", auth.Key, auth.SourceSHA256)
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
	// Keep one boundary key per nonterminal frame for read-only probes
	// after restarts. A matching row count alone cannot confirm the cursor.
	type boundary struct {
		head uint64
		last string
	}
	boundaries := map[int]boundary{0: {}}
	info, err := readTenantSnapshot(ctx, f, aead, "t0", "tenant_docs", nil, func(end int, page *TenantExportPage) error {
		boundaries[end] = boundary{uint64(len(boundaries)), page.Next}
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
	if err != nil {
		t.Fatal("archive verification", tenantProbeOutcome(err))
	}
	if info.archive != auth.SourceSHA256 {
		t.Fatal("unexpected tenant archive generation")
	}
	if info.rows != total {
		t.Logf("restore_phase=%s stage=archive rows=%d outcome=%s", args[0], info.rows, tenantProbeOutcome(err))
		t.Fatal("archive rows", tenantProbeOutcome(err))
	}
	t.Logf("phase=%s verified_source_pin=1", args[0])
	req := tenantRestoreRequest{TenantID: "t0", TenantColumn: info.column, Total: total, Archive: info.archive}
	checkpoint := func() (tenantRestoreProgress, error) {
		var p tenantRestoreProgress
		err := c.tenantWork(ctx, "tenant_restore", "RESTORE TENANT DOCUMENTS", "restore", req, &p)
		want, ok := boundaries[p.Rows]
		if err == nil && (!p.validFor(req, tenantRestoreProgress{}) || !ok || p.Head != want.head || p.Last != want.last) {
			err = errTenantDelivery
		}
		return p, err
	}
	if args[0] == "large-interrupt" {
		end := int64(aead.Overhead())
		for range 4096 / pageRows {
			var length [4]byte
			if _, err := f.ReadAt(length[:], end); err != nil {
				t.Fatal(tenantProbeOutcome(err))
			}
			end += 4 + int64(binary.BigEndian.Uint32(length[:]))
		}
		start := time.Now()
		resumeTenantFixture(t, args[0], func() (int, error) {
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
	var progress tenantRestoreProgress
	for poll := 1; ; poll++ {
		progress, err = checkpoint()
		t.Logf("restore_phase=%s stage=initial poll=%d rows=%d outcome=%s", args[0], poll, progress.Rows, tenantProbeOutcome(err))
		if poll >= 11 || !errors.Is(err, ErrTenantOperationUnavailable) {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if args[0] == "large-resume" || args[0] == "large-checkpoint" {
		if err != nil || progress.Rows != 4096 {
			t.Fatal("lost restore progress", progress.Rows, tenantProbeOutcome(err))
		}
		if args[0] == "large-checkpoint" {
			t.Logf("phase=%s committed_rows=%d log_head=%d", args[0], progress.Rows, progress.Head)
			return
		}
		start := time.Now()
		resumeTenantFixture(t, args[0], func() (int, error) { return restore(f) }, checkpoint, progress.Rows, total)
		t.Logf("reverify and restore remaining %d rows elapsed=%s", total-progress.Rows, time.Since(start))
		return
	}
	if err != nil || progress.Rows != total {
		t.Fatal("incomplete final checkpoint", progress.Rows, tenantProbeOutcome(err))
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
		t.Logf("restore_phase=%s stage=readback attempt=%d rows=%d outcome=%s", args[0], attempt, rows, tenantProbeOutcome(err))
		if attempt < 3 && errors.Is(err, ErrTenantOperationUnavailable) {
			t.Logf("destination unavailable after %d rows, restarting readback", rows)
			time.Sleep(2 * time.Second)
			continue
		}
		if err != nil || rows != total || !bytes.Equal(expected.Sum(nil), actual.Sum(nil)) {
			t.Fatal("restored row mismatch", rows, tenantProbeOutcome(err))
		}
		t.Logf("phase=%s committed_rows=%d log_head=%d", args[0], progress.Rows, progress.Head)
		t.Logf("phase=%s readback_rows=%d", args[0], rows)
		t.Logf("verified %d destination rows elapsed=%s", rows, time.Since(start))
		return
	}
}

// Always re-enter through RestoreTenantSnapshot. Its initial probe reads
// the durable checkpoint even when the previous HTTP response was lost.
func resumeTenantFixture(t *testing.T, phase string, restore func() (int, error), checkpoint func() (tenantRestoreProgress, error), confirmed, expected int) {
	t.Helper()
	stalls := 0
	for attempt := 1; ; attempt++ {
		t.Logf("restore_phase=%s stage=start attempt=%d stalls=%d confirmed=%d", phase, attempt, stalls, confirmed)
		n, err := restore()
		t.Logf("restore_phase=%s stage=write attempt=%d rows=%d outcome=%s", phase, attempt, n, tenantProbeOutcome(err))
		if err == nil && n == expected {
			return
		}
		uncertain := errors.Is(err, ErrTenantMutationOutcomeUnknown)
		if !uncertain && !errors.Is(err, ErrTenantOperationUnavailable) {
			t.Fatal("restore stopped", n, tenantProbeOutcome(err))
		}
		stalls++
		// A pending coordinator record becomes eligible for presumed
		// abort after five minutes. Allow two 30-second maintenance
		// intervals beyond that cutoff while observing the checkpoint.
		// Time alone proves nothing. Re-enter through RestoreTenantSnapshot
		// and fail on any conflict, including a still-held intent.
		const recoveryWindow = 5*time.Minute + 2*30*time.Second
		until := time.Now().Add(recoveryWindow)
		polls := 0
		for delay := 2 * time.Second; ; delay = min(30*time.Second, delay*2) {
			time.Sleep(min(delay, time.Until(until)))
			p, err := checkpoint()
			polls++
			t.Logf("restore_phase=%s stage=recovery attempt=%d poll=%d rows=%d outcome=%s", phase, attempt, polls, p.Rows, tenantProbeOutcome(err))
			if errors.Is(err, ErrTenantOperationUnavailable) {
				if !time.Now().Before(until) {
					t.Fatal("checkpoint unavailable throughout recovery window", confirmed)
				}
				continue
			}
			if err != nil || p.Rows < max(n, confirmed) || p.Rows > expected {
				t.Fatal("invalid checkpoint after unavailable response", p.Rows, tenantProbeOutcome(err))
			}
			// An explicitly uncertain commit needs positive evidence.
			// Never reissue its page just because the window expired.
			if uncertain && p.Rows == n && !time.Now().Before(until) {
				t.Fatal("unresolved tenant mutation", n)
			}
			if p.Rows > n || !time.Now().Before(until) {
				if p.Rows > confirmed {
					confirmed = p.Rows
					stalls = 0
				}
				t.Logf("restore_phase=%s stage=observed attempt=%d stalls=%d confirmed=%d", phase, attempt, stalls, confirmed)
				break
			}
		}
		if stalls >= 3 {
			t.Fatal("no checkpoint progress", confirmed)
		}
	}
}

func TestTenantProbeStalledCheckpoints(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		attempts := 0
		resumeTenantFixture(t, "large-resume", func() (int, error) {
			attempts++
			if attempts <= 3 {
				return 4096, ErrTenantOperationUnavailable
			}
			return 8193, nil
		}, func() (tenantRestoreProgress, error) {
			if attempts == 3 {
				return tenantRestoreProgress{Rows: 4160}, nil
			}
			return tenantRestoreProgress{Rows: 4096}, nil
		}, 4096, 8193)
		// Two unchanged checkpoints consumed full recovery windows. The
		// third advanced on the first poll, clearing the stall count.
		if attempts != 4 || time.Since(start) != 12*time.Minute+2*time.Second {
			t.Fatal(attempts, time.Since(start))
		}
	})
}

func TestTenantProbeUncertainCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		attempts, polls := 0, 0
		resumeTenantFixture(t, "large-resume", func() (int, error) {
			attempts++
			if attempts == 1 {
				return 4096, ErrTenantMutationOutcomeUnknown
			}
			if polls != 2 {
				t.Fatal("resumed before checkpoint advanced")
			}
			return 8193, nil
		}, func() (tenantRestoreProgress, error) {
			polls++
			if polls == 1 {
				return tenantRestoreProgress{Rows: 4096}, nil
			}
			return tenantRestoreProgress{Rows: 4160}, nil
		}, 4096, 8193)
		if attempts != 2 {
			t.Fatal(attempts)
		}
	})
}
