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
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
)

func TestTenantFrameSize(t *testing.T) {
	const overhead = 28
	const largest = int(^uint(0) >> 1)
	size, err := tenantFrameSize(maxLogFrame-overhead, overhead)
	if err != nil || size != maxLogFrame {
		t.Fatalf("maximum frame: %d %v", size, err)
	}
	for _, lengths := range [][2]int{{maxLogFrame - overhead + 1, overhead}, {largest, overhead}, {1, largest}, {-1, 0}, {0, -1}} {
		if _, err := tenantFrameSize(lengths[0], lengths[1]); err != errTenantBackup {
			t.Fatalf("accepted invalid frame lengths %v", lengths)
		}
	}
}

type tenantFrameWrites [][]byte

func (w *tenantFrameWrites) Write(p []byte) (int, error) {
	*w = append(*w, bytes.Clone(p))
	return len(p), nil
}

func TestTenantFrameLengthPrefix(t *testing.T) {
	aead, err := tenantBackupCipher(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	var writes tenantFrameWrites
	w := tenantSegmentWriter{w: &writes, aead: aead}
	raw := json.RawMessage(`"` + strings.Repeat("x", 256) + `"`)
	if err := w.frame(raw, 1); err != nil {
		t.Fatal(err)
	}
	if len(writes) != 1 {
		t.Fatalf("got %d writes for one frame", len(writes))
	}
	frame := writes[0]
	want := len(raw) + aead.Overhead()
	if len(frame) != 4+want || binary.BigEndian.Uint32(frame) != uint32(want) {
		t.Fatalf("expected a four-byte length prefix followed by %d encrypted bytes, got %x", want, frame)
	}
}

func TestTenantFrameEncodingMatchesArchive(t *testing.T) {
	aead, err := tenantBackupCipher(bytes.Repeat([]byte{12}, 32))
	if err != nil {
		t.Fatal(err)
	}
	var writes tenantFrameWrites
	w := tenantSegmentWriter{w: &writes, aead: aead, header: []byte("snapshot")}
	for i, width := range []int{512, 16, 8192, 8191, maxStreamFrame + 1, 128} {
		page := TenantExportPage{Rows: map[string]json.RawMessage{
			"z": json.RawMessage(`{ "body": "<&> " }`),
			"a": json.RawMessage(`"` + strings.Repeat("p", width) + `"`),
		}}
		want, err := json.Marshal(page)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.frame(page, uint64(i)); err != nil {
			t.Fatal(err)
		}
		wire := writes[i]
		if int(binary.BigEndian.Uint32(wire)) != len(wire)-4 || cap(w.frames) > maxStreamFrame {
			t.Fatalf("incorrect frame bounds at %d", i)
		}
		got, err := aead.Open(nil, nil, wire[4:], binary.BigEndian.AppendUint64(w.header, uint64(i)))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("wire encoding changed at %d: %v", i, err)
		}
	}
	if err := w.frame(json.RawMessage(`{"bad":`), 6); err == nil || len(writes) != 6 {
		t.Fatal("published invalid JSON")
	}
}

type changedTenantSnapshot struct {
	*bytes.Reader
	replacement []byte
	seeks       int
}

func (r *changedTenantSnapshot) Seek(offset int64, whence int) (int64, error) {
	r.seeks++
	if r.seeks == 2 {
		r.Reader.Reset(r.replacement)
	}
	return r.Reader.Seek(offset, whence)
}

func TestTenantSnapshotSegments(t *testing.T) {
	ctx := t.Context()
	key := bytes.Repeat([]byte{7}, 32)
	aead, err := tenantBackupCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	id := func(i int) string { return fmt.Sprintf("t/dDA/k%06d", i) }
	original := json.RawMessage(`{"owner":"t0","id":9007199254740993}`)
	changed := json.RawMessage(`{"owner":"t0","label":"updated"}`)
	base := func(count int, doc json.RawMessage) []byte {
		var buf bytes.Buffer
		w := tenantSegmentWriter{w: &buf, aead: aead, header: aead.Seal(nil, nil, nil, []byte(streamDomain+"docs"))}
		if err := w.write(w.header); err != nil {
			t.Fatal(err)
		}
		p := TenantExportPage{TenantID: "t0", TenantColumn: "owner", Scope: "grant", WholeTenant: true, Rows: make(map[string]json.RawMessage)}
		var pos uint64
		for at := 0; at < count; at += 73 {
			for i := at; i < min(count, at+73); i++ {
				p.Next = id(i * 2)
				p.Rows[p.Next] = doc
			}
			if err := w.frame(p, pos); err != nil {
				t.Fatal(err)
			}
			clear(p.Rows)
			pos++
		}
		p.Next = ""
		if err := w.frame(p, pos); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	segmentWithKey := func(segmentKey, raw []byte, entries ...TenantLogEntry) []byte {
		_, s, sum, err := snapshotSegmentBase(ctx, bytes.NewReader(raw), aead, "t0", "docs")
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		segmentCipher, err := tenantBackupCipher(segmentKey)
		if err != nil {
			t.Fatal(err)
		}
		w := tenantSegmentWriter{w: &buf, aead: segmentCipher, checksum: sum}
		if err := w.begin(s.Cursor.After + uint64(len(entries))); err != nil {
			t.Fatal(err)
		}
		for i := range entries {
			if err := w.entry(&entries[i]); err != nil {
				t.Fatal(err)
			}
		}
		return buf.Bytes()
	}
	segment := func(raw []byte, entries ...TenantLogEntry) []byte {
		return segmentWithKey(key, raw, entries...)
	}
	digest := func(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }
	t.Run("merge admission requires the exact output", func(t *testing.T) {
		raw := base(2, original)
		seg := segment(raw)
		pins := TenantSegmentPins{BaseSHA256: digest(raw), SegmentSHA256: digest(seg)}
		var first, second bytes.Buffer
		prepare := func(w io.Writer, p TenantSegmentPins) (*TenantSnapshotMerge, error) {
			return PrepareTenantSnapshotRestore(ctx, w, bytes.NewReader(raw), bytes.NewReader(seg), "t0", "docs", key, key, key, dir, p)
		}
		wrong := pins
		wrong.SegmentSHA256 = digest(raw)
		if handle, err := prepare(&first, wrong); err == nil || handle != nil || first.Len() != 0 {
			t.Fatal("created merge handle with stale segment")
		}
		handle, err := prepare(&first, pins)
		if err != nil || handle.output != digest(first.Bytes()) || handle.pins != pins {
			t.Fatal("incorrect merge provenance", err)
		}
		if _, err := prepare(&second, pins); err != nil {
			t.Fatal(err)
		}
		reopen := func(data []byte, pin string, inputs TenantSegmentPins) (*TenantSnapshotMerge, error) {
			return ReopenTenantSnapshotRestore(ctx, bytes.NewReader(data), bytes.NewReader(raw), bytes.NewReader(seg), "t0", "docs", key, key, key, dir, inputs, pin)
		}
		output := handle.OutputSHA256()
		if recovered, err := reopen(first.Bytes(), output, pins); err != nil || *recovered != *handle {
			t.Fatal("failed to recover exact merge", err)
		}
		unrelated := base(2, changed)
		for _, test := range []struct {
			data   []byte
			pin    string
			inputs TenantSegmentPins
		}{
			{unrelated, digest(unrelated), pins},
			{second.Bytes(), output, pins},
			{first.Bytes(), output, wrong},
			{first.Bytes(), "", pins},
			{first.Bytes()[:first.Len()-1], output, pins},
		} {
			if m, err := reopen(test.data, test.pin, test.inputs); err == nil || m != nil {
				t.Fatal("reopened an unrelated or incomplete merge")
			}
		}
		for _, input := range []*TenantSnapshotMerge{nil, {}, handle} {
			n, admission, err := input.Restore(ctx, new(AntflyClient), bytes.NewReader(second.Bytes()), "dest", key)
			if n != 0 || admission != nil || err != errTenantBackup {
				t.Fatal("admitted another encryption of the same output", n, admission, err)
			}
		}
	})
	t.Run("verified dependency inventory", func(t *testing.T) {
		raw := base(2, original)
		next := bytes.Repeat([]byte{27}, 32)
		e := TenantLogEntry{Sequence: 1, First: 1, Last: 1, Inserts: map[string]json.RawMessage{id(1): changed}}
		bp := TenantBackupPin{SHA256: digest(raw), KeyReference: "archive", KeyVersion: "1"}
		calls := 0
		resolve := func(_ context.Context, ref, version string) ([32]byte, error) {
			calls++
			if ref != "archive" {
				t.Fatal("invalid key reference")
			}
			switch version {
			case "1":
				return [32]byte(key), nil
			case "2":
				return [32]byte(next), nil
			default:
				return [32]byte{}, io.ErrClosedPipe
			}
		}
		verify := func(b TenantBackupPin, r io.Reader, pin *TenantBackupPin) (*TenantBackupInventory, error) {
			calls = 0
			return VerifyTenantBackupInventory(ctx, "t0", "docs", bytes.NewReader(raw), b, r, pin, resolve)
		}
		report, err := verify(bp, nil, nil)
		if err != nil || calls != 1 || report.Base != bp || report.BaseRows != 2 || report.Segment != nil || report.End != report.BaseCursor || report.Cipher != "aes256-gcm" {
			t.Fatal(report, err)
		}
		for i, k := range [][]byte{key, next} {
			seg := segmentWithKey(k, raw, e)
			sp := TenantBackupPin{SHA256: digest(seg), KeyReference: "archive", KeyVersion: fmt.Sprint(i + 1)}
			report, err = verify(bp, bytes.NewReader(seg), &sp)
			if err != nil || calls != i+1 || report.End.After != 1 || report.BaseCursor.After != 0 || report.Segment == nil || *report.Segment != sp || report.Segment == &sp {
				t.Fatal(report, err, calls)
			}
			reject := func(b TenantBackupPin, r io.Reader, p *TenantBackupPin) {
				t.Helper()
				if got, err := verify(b, r, p); err == nil || got != nil {
					t.Fatal("invalid evidence accepted", got)
				}
			}
			reject(bp, nil, &sp)
			reject(bp, bytes.NewReader(seg), nil)
			reject(bp, bytes.NewReader(seg[:len(seg)-1]), &sp)
			bad := bp
			bad.SHA256 = sp.SHA256
			reject(bad, bytes.NewReader(seg), &sp)
			bad = sp
			bad.SHA256 = bp.SHA256
			reject(bp, bytes.NewReader(seg), &bad)
			for _, version := range []string{" ", "1 ", "1\x00", "\xff", "missing", fmt.Sprint(2 - i)} {
				bad = sp
				bad.KeyVersion = version
				reject(bp, bytes.NewReader(seg), &bad)
			}
		}
	})
	t.Run("empty snapshot and second pass identity", func(t *testing.T) {
		empty := base(0, nil)
		replacement := bytes.Repeat([]byte{23}, 32)
		a, err := tenantBackupCipher(replacement)
		if err != nil {
			t.Fatal(err)
		}
		var dst bytes.Buffer
		cursor, err := RekeyTenantSnapshot(ctx, &dst, bytes.NewReader(empty), "t0", "docs", key, replacement, digest(empty))
		if err != nil || cursor != (TenantLogCursor{Scope: "grant"}) {
			t.Fatal(cursor, err)
		}
		snapshot, err := readTenantSnapshot(ctx, &dst, a, "t0", "docs", nil, nil)
		if err != nil || snapshot.rows != 0 || snapshot.cursor != cursor {
			t.Fatal(snapshot, err)
		}
		for _, other := range [][]byte{base(0, nil), append(bytes.Clone(empty), 0)} {
			dst.Reset()
			input := &changedTenantSnapshot{Reader: bytes.NewReader(empty), replacement: other}
			got, err := RekeyTenantSnapshot(ctx, &dst, input, "t0", "docs", key, replacement, digest(empty))
			if err != errTenantBackup || got != (TenantLogCursor{}) || dst.Len() > a.Overhead() {
				t.Fatal("published terminal frame after changed input", err)
			}
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		dst.Reset()
		if _, err := RekeyTenantSnapshot(cancelled, &dst, bytes.NewReader(empty), "t0", "docs", key, replacement, digest(empty)); err != context.Canceled || dst.Len() != 0 {
			t.Fatal("cancelled rekey", err)
		}
	})
	apply := func(base, seg []byte, after uint64) []byte {
		var out bytes.Buffer
		cursor, err := ApplyTenantSnapshotSegmentPinned(ctx, &out, bytes.NewReader(base), bytes.NewReader(seg), "t0", "docs", key, key, key, dir, TenantSegmentPins{BaseSHA256: digest(base), SegmentSHA256: digest(seg)})
		if err != nil || cursor != (TenantLogCursor{Scope: "grant", After: after}) {
			t.Fatal(cursor, err)
		}
		return out.Bytes()
	}
	checkEmpty := func() {
		t.Helper()
		if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
			t.Fatal("leaked scratch", files, err)
		}
	}
	// Original rows use even keys. Descending inserts, deletes and later
	// overwrites span multiple encrypted runs and both sides of page boundaries.
	const n = 10000
	raw := base(n, original)
	var entries []TenantLogEntry
	for hi := 2 * n; hi > 0; hi -= 128 {
		seq := uint64(len(entries) + 1)
		e := TenantLogEntry{Sequence: seq, First: seq, Last: seq, Inserts: map[string]json.RawMessage{}}
		for i := hi - 1; i >= max(hi-128, 0); i-- {
			if i%4 == 0 {
				e.Deletes = append(e.Deletes, id(i))
			} else if i%4 != 2 {
				e.Inserts[id(i)] = changed
			}
		}
		entries = append(entries, e)
	}
	end := uint64(len(entries) + 1)
	entries = append(entries, TenantLogEntry{Sequence: end, First: end, Last: end, Inserts: map[string]json.RawMessage{id(0): original, id(1): original, id(2 * n): changed}, Deletes: []string{id(3)}})
	seg := segment(raw, entries...)
	// No client transport is needed to refuse an unapproved base.
	for _, stale := range []string{"", digest(base(n, original))} {
		var dst bytes.Buffer
		cursor, err := new(AntflyClient).WriteTenantSnapshotSegmentPinned(ctx, &dst, bytes.NewReader(raw), "t0", "docs", key, key, stale)
		if err != errTenantBackup || cursor != (TenantLogCursor{}) || dst.Len() != 0 {
			t.Fatal("unexpected segment from stale base", cursor, err, dst.Len())
		}
	}
	// Independent encryptions of the same logical history remain valid
	// cryptographically but are different retained generations.
	for _, pins := range []TenantSegmentPins{
		{BaseSHA256: digest(raw)},
		{SegmentSHA256: digest(seg)},
		{BaseSHA256: digest(base(n, original)), SegmentSHA256: digest(seg)},
		{BaseSHA256: digest(raw), SegmentSHA256: digest(segment(raw, entries...))},
	} {
		var out bytes.Buffer
		input := bytes.NewReader(seg)
		cursor, err := ApplyTenantSnapshotSegmentPinned(ctx, &out, bytes.NewReader(raw), input, "t0", "docs", key, key, key, dir, pins)
		if err != errTenantBackup || cursor != (TenantLogCursor{}) || out.Len() != 0 {
			t.Fatal("unexpected pinned merge", cursor, err, out.Len())
		}
		if pins.BaseSHA256 != digest(raw) && input.Len() != len(seg) {
			t.Fatal("read increment before verifying base")
		}
		checkEmpty()
	}
	t.Run("independent destination key", func(t *testing.T) {
		replacement := bytes.Repeat([]byte{31}, 32)
		reader, err := tenantBackupCipher(replacement)
		if err != nil {
			t.Fatal(err)
		}
		pins := TenantSegmentPins{BaseSHA256: digest(raw), SegmentSHA256: digest(seg)}
		var out bytes.Buffer
		merge := func(baseKey, segmentKey, destKey []byte) (TenantLogCursor, error) {
			return ApplyTenantSnapshotSegmentPinned(ctx, &out, bytes.NewReader(raw), bytes.NewReader(seg), "t0", "docs", baseKey, segmentKey, destKey, dir, pins)
		}
		for _, keys := range [][3][]byte{{replacement, key, key}, {key, replacement, key}, {key, key, nil}} {
			if cursor, err := merge(keys[0], keys[1], keys[2]); err == nil || cursor != (TenantLogCursor{}) || out.Len() != 0 {
				t.Fatal("invalid key produced output")
			}
			checkEmpty()
		}
		cursor, err := merge(key, key, replacement)
		if err != nil || cursor.After != end {
			t.Fatal("merge", err)
		}
		checkEmpty()
		if _, err := readTenantSnapshot(ctx, bytes.NewReader(out.Bytes()), aead, "t0", "docs", nil, nil); err == nil {
			t.Fatal("source key opened merged output")
		}
		merged, _, checksum, err := snapshotSegmentBase(ctx, bytes.NewReader(out.Bytes()), reader, "t0", "docs")
		if err != nil || merged.rows != 15001 || merged.cursor != cursor {
			t.Fatal("merged output", err)
		}
		recovered, err := ReopenTenantSnapshotRestore(ctx, bytes.NewReader(out.Bytes()), bytes.NewReader(raw), bytes.NewReader(seg), "t0", "docs", key, key, replacement, dir, pins, merged.archive)
		if err != nil || recovered.end != cursor || recovered.OutputSHA256() != merged.archive {
			t.Fatal("recover encrypted delta runs", err)
		}
		checkEmpty()
		var rotated bytes.Buffer
		rekeyed, err := RekeyTenantSnapshot(ctx, &rotated, bytes.NewReader(out.Bytes()), "t0", "docs", replacement, key, merged.archive)
		if err != nil || rekeyed != cursor {
			t.Fatal("rekey", err)
		}
		checked, _, after, err := snapshotSegmentBase(ctx, bytes.NewReader(rotated.Bytes()), aead, "t0", "docs")
		if err != nil || checked.terminal != merged.terminal || after != checksum {
			t.Fatal("rekey changed logical data", err)
		}
	})
	next := apply(raw, seg, end)
	checkEmpty()
	info, err := readTenantSnapshot(ctx, bytes.NewReader(next), aead, "t0", "docs", nil, func(_ int, p *TenantExportPage) error {
		for k, v := range p.Rows {
			var num int
			if _, err := fmt.Sscanf(k, "t/dDA/k%d", &num); err != nil {
				t.Fatal(err)
			}
			want := changed
			switch {
			case num <= 1 || num%4 == 2:
				want = original
			case num == 3 || num%4 == 0 && num != 2*n:
				t.Fatal("resurrected", k)
			}
			if !bytes.Equal(v, want) {
				t.Fatal("wrong image", k, string(v))
			}
		}
		return nil
	})
	if err != nil || info.cursor.After != end || info.rows != 15001 {
		t.Fatal(info, err)
	}
	// Regenerating an intermediate snapshot with fresh nonces must work
	// with the next increment, even if the original intermediate was lost.
	reconstructed := apply(raw, seg, end)
	if bytes.Equal(reconstructed, next) {
		t.Fatal("expected fresh encryption")
	}
	follow := segment(next, TenantLogEntry{Sequence: end + 1, First: end + 1, Last: end + 1, Inserts: map[string]json.RawMessage{}, Deletes: []string{id(1)}})
	last := apply(reconstructed, follow, end+1)
	for _, tc := range []struct {
		input []byte
		after uint64
	}{{base(0, nil), 0}, {last, end + 1}} {
		input := tc.input
		idle := apply(input, segment(input), tc.after)
		_, _, before, err := snapshotSegmentBase(ctx, bytes.NewReader(input), aead, "t0", "docs")
		if err != nil {
			t.Fatal(err)
		}
		_, _, after, err := snapshotSegmentBase(ctx, bytes.NewReader(idle), aead, "t0", "docs")
		if err != nil || before != after {
			t.Fatal("idle replay changed snapshot", err)
		}
	}
	badOwner := TenantLogEntry{Sequence: 1, First: 1, Last: 1, Inserts: map[string]json.RawMessage{id(0): json.RawMessage(`{"owner":"t1"}`)}}
	foreign := TenantLogEntry{Sequence: 1, First: 1, Last: 1, Inserts: map[string]json.RawMessage{}, Deletes: []string{"t/dDE/k000001"}}
	damaged := bytes.Clone(seg)
	damaged[len(damaged)-1] ^= 1
	for _, bad := range []struct{ base, increment []byte }{
		{raw, segment(raw, badOwner)}, {raw, segment(raw, foreign)}, {base(n, changed), seg}, {raw, follow},
		{next, seg}, {raw, seg[:len(seg)-1]}, {raw, damaged}, {raw, append(bytes.Clone(seg), 0)}, {raw[:len(raw)-1], seg},
	} {
		var out bytes.Buffer
		cursor, err := ApplyTenantSnapshotSegment(ctx, &out, bytes.NewReader(bad.base), bytes.NewReader(bad.increment), "t0", "docs", key, dir)
		if err == nil || out.Len() != 0 || cursor != (TenantLogCursor{}) {
			t.Fatal("accepted invalid snapshot or segment", cursor, err)
		}
		checkEmpty()
	}
	// Simulate losing the base reader on pass two after staging the
	// log. Even if the sink contains data it must lack the terminal frame.
	var partial bytes.Buffer
	lost := &interruptedTenantSnapshot{SectionReader: io.NewSectionReader(bytes.NewReader(raw), 0, int64(len(raw))), end: int64(len(raw) / 2)}
	if cursor, err := ApplyTenantSnapshotSegment(ctx, &partial, lost, bytes.NewReader(seg), "t0", "docs", key, dir); err == nil || cursor != (TenantLogCursor{}) || partial.Len() <= aead.Overhead() {
		t.Fatal("lost base second pass", err)
	}
	if _, err := readTenantSnapshot(ctx, &partial, aead, "t0", "docs", nil, nil); err == nil {
		t.Fatal("partial recovery is restorable")
	}
	checkEmpty()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := ApplyTenantSnapshotSegment(cancelled, io.Discard, bytes.NewReader(raw), bytes.NewReader(seg), "t0", "docs", key, dir); err != context.Canceled {
		t.Fatal(err)
	}
}

func TestTenantSnapshotIncrementPageBytes(t *testing.T) {
	key := bytes.Repeat([]byte{3}, 32)
	aead, err := tenantBackupCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	frames, err := newTenantStreamWriter(&buf, aead, "docs")
	if err != nil {
		t.Fatal(err)
	}
	out := tenantSnapshotPageWriter{writer: frames, page: TenantExportPage{TenantID: "t0", TenantColumn: "owner", Scope: "grant", WholeTenant: true, Rows: make(map[string]json.RawMessage)}}
	// JSON encoding expands each '<' into six bytes. Two images cannot
	// share a page, even though their unescaped sizes would fit together.
	makeDoc := func(n int) json.RawMessage {
		v := append([]byte(`{"owner":"t0","text":"`), bytes.Repeat([]byte("<"), n)...)
		return append(v, '"', '}')
	}
	for _, k := range []string{"t/dDA/a", "t/dDA/b"} {
		if err := out.put(t.Context(), k, makeDoc(100000)); err != nil {
			t.Fatal(err)
		}
	}
	if err := out.put(t.Context(), "t/dDA/c", makeDoc(200000)); err == nil {
		t.Fatal("oversize row accepted")
	}
	// Last page and terminal frame.
	for range 2 {
		if err := out.flush(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	info, err := readTenantSnapshot(t.Context(), &buf, aead, "t0", "docs", nil, nil)
	if err != nil || info.rows != 2 || out.ordinal != 3 {
		t.Fatal(info, err)
	}
}

func TestTenantEncryptedDeltaFlushFailure(t *testing.T) {
	d := tenantDeltas{dir: t.TempDir()}
	defer d.close()
	run, err := d.create()
	if err != nil {
		t.Fatal(err)
	}
	if err := run.put(tenantDelta{Key: "private"}); err != nil {
		t.Fatal(err)
	}
	if err := run.file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := run.seal(); err == nil {
		t.Fatal("lost buffered write")
	}
	if err := run.next(); err != errTenantBackup {
		t.Fatal("unsealed run was readable", err)
	}
}

func TestTenantEncryptedDeltaLifetime(t *testing.T) {
	d := tenantDeltas{dir: t.TempDir()}
	defer d.close()
	run, err := d.create()
	if err != nil {
		t.Fatal(err)
	}
	path := run.file.Name()
	if unlinkTenantScratch() {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatal("scratch still linked before first write", err)
		}
		// A different file at the old name must survive cleanup.
		if err := os.WriteFile(path, []byte("unrelated"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := run.put(tenantDelta{Key: "private"}); err != nil {
		t.Fatal(err)
	}
	if err := run.seal(); err != nil {
		t.Fatal(err)
	}
	if err := run.next(); err != nil || run.row.Key != "private" {
		t.Fatal("cannot replay scratch", err)
	}
	if err := d.close(); err != nil {
		t.Fatal(err)
	}
	if run.file != nil || run.reader != nil || run.writer.aead != nil || run.frames != nil || run.row.Key != "" {
		t.Fatal("closed run retained state")
	}
	if unlinkTenantScratch() {
		if data, err := os.ReadFile(path); err != nil || string(data) != "unrelated" {
			t.Fatal("cleanup touched unrelated file", err)
		}
	} else if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("scratch survived close", err)
	}
}

func TestTenantEncryptedDeltaRecords(t *testing.T) {
	d := tenantDeltas{dir: t.TempDir()}
	defer d.close()
	run, err := d.create()
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []tenantDelta{
		{}, {Key: strings.Repeat("x", maxTenantDocumentKeyBytes+1)},
		{Key: "empty", Doc: json.RawMessage{}},
	} {
		if err := run.put(invalid); err != errTenantBackup {
			t.Fatal("invalid record accepted", err)
		}
	}
	for _, invalid := range [][]byte{nil, {1}, {0, 0}, {0, 2, 'x'}} {
		if err := run.decodeRow(invalid); err != errTenantBackup {
			t.Fatal("malformed key accepted", err)
		}
	}
	rows := []tenantDelta{
		{Key: "a", Doc: json.RawMessage(`{ "label": "<&>" }`)},
		{Key: "b", Doc: json.RawMessage(`{"label":"second"}`)},
		{Key: "c"},
		{Key: strings.Repeat("d", maxTenantDocumentKeyBytes), Doc: json.RawMessage(`{"wide":"` + strings.Repeat("z", maxStreamFrame) + `"}`)},
	}
	for _, row := range rows {
		if err := run.put(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := run.seal(); err != nil {
		t.Fatal(err)
	}
	var retained []tenantDelta
	for range rows {
		if err := run.next(); err != nil {
			t.Fatal(err)
		}
		retained = append(retained, run.row)
		if !bytes.Equal(run.frames, make([]byte, len(run.frames))) {
			t.Fatal("plaintext retained after decode")
		}
	}
	if err := run.next(); err != nil || run.row.Key != "" || cap(run.frames) > maxStreamFrame {
		t.Fatal("invalid end of run", err)
	}
	for i, row := range retained {
		if row.Key != rows[i].Key || (row.Doc == nil) != (rows[i].Doc == nil) || !bytes.Equal(row.Doc, rows[i].Doc) {
			t.Fatalf("row %d changed after buffer reuse", i)
		}
	}
}

func TestTenantEncryptedDeltaRuns(t *testing.T) {
	d := tenantDeltas{dir: t.TempDir()}
	defer d.close()
	for i := range 7 {
		d.pending = map[string]json.RawMessage{"t/dDA/private": json.RawMessage(fmt.Sprintf(`{"value":%d}`, i))}
		if err := d.flush(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	r, err := d.finish(t.Context())
	if err != nil || !bytes.Equal(r.row.Doc, []byte(`{"value":6}`)) {
		t.Fatal("merge order", err)
	}
	if err := r.next(); err != nil || r.row.Key != "" || r.older == nil || r.newer == nil {
		t.Fatal("expected one winning row across the final runs", err)
	}
	spill := r.newer
	raw, err := io.ReadAll(io.NewSectionReader(spill.file, 0, 1<<20))
	if err != nil || bytes.Contains(raw, []byte("private")) || bytes.Contains(raw, []byte("value")) {
		t.Fatal("scratch encryption", err)
	}
	if _, err := spill.file.WriteAt([]byte{raw[5] ^ 1}, 5); err != nil {
		t.Fatal(err)
	}
	spill.offset = 0
	if err := r.next(); err == nil {
		t.Fatal("accepted corrupted scratch")
	}
}

// Run a single iteration with a low GOMEMLIMIT to exercise an encrypted
// base larger than the Go heap. Neither input nor output uses a byte slice
// proportional to the snapshot. Measure resident memory separately.
func BenchmarkApplyTenantSnapshotSegment(b *testing.B) {
	benchmarkTenantSnapshotMerge(b, false)
}

// Both the encrypted input and the merged output exceed the heap budget.
// Keep fixture generation and publication outside the measured replay loop.
func BenchmarkReopenTenantSnapshotRestore(b *testing.B) {
	benchmarkTenantSnapshotMerge(b, true)
}

func benchmarkTenantSnapshotMerge(b *testing.B, reopen bool) {
	dir := b.TempDir()
	f, err := os.CreateTemp(dir, "base-*")
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	key := bytes.Repeat([]byte{11}, 32)
	aead, err := tenantBackupCipher(key)
	if err != nil {
		b.Fatal(err)
	}
	w, err := newTenantStreamWriter(f, aead, "docs")
	if err != nil {
		b.Fatal(err)
	}
	p := TenantExportPage{TenantID: "t0", TenantColumn: "owner", Scope: "grant", WholeTenant: true, Rows: make(map[string]json.RawMessage)}
	doc, err := json.Marshal(map[string]string{"owner": "t0", "body": string(bytes.Repeat([]byte("a"), 1024))})
	if err != nil {
		b.Fatal(err)
	}
	const pages = 1024
	for page := range pages {
		for i := range maxSnapshotPageRows {
			p.Next = fmt.Sprintf("t/dDA/k%08d", page*maxSnapshotPageRows+i)
			p.Rows[p.Next] = doc
		}
		if err := w.frame(p, uint64(page)); err != nil {
			b.Fatal(err)
		}
		clear(p.Rows)
	}
	p.Next = ""
	if err := w.frame(p, pages); err != nil {
		b.Fatal(err)
	}
	size, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(size)
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		b.Fatal(err)
	}
	info, _, sum, err := snapshotSegmentBase(b.Context(), f, aead, "t0", "docs")
	if err != nil {
		b.Fatal(err)
	}
	var buf bytes.Buffer
	seg := tenantSegmentWriter{w: &buf, aead: aead, checksum: sum}
	if err := seg.begin(1); err != nil {
		b.Fatal(err)
	}
	if err := seg.entry(&TenantLogEntry{Sequence: 1, First: 1, Last: 1, Inserts: map[string]json.RawMessage{"t/dDA/extra": doc}, Deletes: []string{"t/dDA/k00000000"}}); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	if reopen {
		merged, err := os.CreateTemp(dir, "merged-*")
		if err != nil {
			b.Fatal(err)
		}
		defer merged.Close()
		pins := TenantSegmentPins{BaseSHA256: info.archive, SegmentSHA256: fmt.Sprintf("%x", sha256.Sum256(buf.Bytes()))}
		replacement := bytes.Repeat([]byte{48}, 32)
		handle, err := PrepareTenantSnapshotRestore(b.Context(), merged, f, bytes.NewReader(buf.Bytes()), "t0", "docs", key, key, replacement, dir, pins)
		if err != nil {
			b.Fatal(err)
		}
		if err := merged.Sync(); err != nil {
			b.Fatal(err)
		}
		for b.Loop() {
			if _, err := merged.Seek(0, io.SeekStart); err != nil {
				b.Fatal(err)
			}
			resumed, err := ReopenTenantSnapshotRestore(b.Context(), merged, f, bytes.NewReader(buf.Bytes()), "t0", "docs", key, key, replacement, dir, pins, handle.OutputSHA256())
			if err != nil || *resumed != *handle {
				b.Fatal("reopen differs from publication", err)
			}
		}
		b.ReportMetric(float64(size)/(1<<20), "MiB-base")
		return
	}
	for b.Loop() {
		end, err := ApplyTenantSnapshotSegment(b.Context(), io.Discard, f, bytes.NewReader(buf.Bytes()), "t0", "docs", key, dir)
		if err != nil || end.After != 1 {
			b.Fatal(end, err)
		}
	}
	b.ReportMetric(float64(size)/(1<<20), "MiB-base")
}

// Four sorted runs force two merge levels before the final read.
func BenchmarkTenantEncryptedDeltaMerge(b *testing.B) {
	dir := b.TempDir()
	const rows = 4 * 4096
	doc := json.RawMessage(`{"owner":"t0","label":"tenant delta payload"}`)
	entries := make([]TenantLogEntry, 4)
	for i := range entries {
		entries[i].Inserts = make(map[string]json.RawMessage, rows/4)
		for j := range rows / 4 {
			entries[i].Inserts[fmt.Sprintf("t/dDA/k%08d", 4*j+i)] = doc
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		d := tenantDeltas{dir: dir}
		for i := range entries {
			if err := d.add(b.Context(), &entries[i]); err != nil {
				b.Fatal(err)
			}
		}
		r, err := d.finish(b.Context())
		if err != nil {
			b.Fatal(err)
		}
		count := 0
		for r.row.Key != "" {
			count++
			if err := r.next(); err != nil {
				b.Fatal(err)
			}
		}
		if err := d.close(); err != nil || count != rows {
			b.Fatal(count, err)
		}
	}
}

func TestTenantSnapshotExactPageLimit(t *testing.T) {
	page := TenantExportPage{TenantID: "t0", TenantColumn: "owner", Scope: "grant", WholeTenant: true, Rows: make(map[string]json.RawMessage)}
	out := tenantSnapshotPageWriter{page: page}
	if err := out.put(t.Context(), "t/dDA/a", json.RawMessage(`{"owner":"t0","value":"<>&"}`)); err != nil {
		t.Fatal(err)
	}
	const last = "t/dDA/b"
	makeDoc := func(n int) json.RawMessage {
		b := append([]byte(`{"owner":"t0","body":"`), bytes.Repeat([]byte("x"), n)...)
		return append(b, '"', '}')
	}
	page.Rows[last] = makeDoc(0)
	raw, err := json.Marshal(page.Rows)
	if err != nil {
		t.Fatal(err)
	}
	delete(page.Rows, last)
	length := maxSnapshotPageBytes - len(raw)
	if err := out.put(t.Context(), last, makeDoc(length)); err != nil {
		t.Fatal(err)
	}
	info := tenantStreamInfo{tenant: "t0"}
	if err := info.check(&out.page, ""); err != nil || info.rows != 2 || out.contentBytes+2 != maxSnapshotPageBytes {
		t.Fatal(info, err, out.contentBytes)
	}
	out.page.Rows[last] = makeDoc(length + 1)
	if err := info.check(&out.page, ""); err == nil {
		t.Fatal("accepted oversized page")
	}
}

func TestTenantFrameBufferReuse(t *testing.T) {
	aead, err := tenantBackupCipher(bytes.Repeat([]byte{8}, 32))
	if err != nil {
		t.Fatal(err)
	}
	var wire bytes.Buffer
	writer := tenantSegmentWriter{w: &wire, aead: aead, header: []byte("test")}
	images := []string{`{"owner":"t0"}`, `{"owner":"t1"}`}
	for n, image := range images {
		if err := writer.frame(json.RawMessage(image), uint64(n)); err != nil {
			t.Fatal(err)
		}
	}
	var scratch tenantFrameBuffer
	var rows [2]json.RawMessage
	for n := range rows {
		if err := scratch.read(&wire, aead, writer.header, uint64(n), maxLogFrame, &rows[n]); err != nil {
			t.Fatal(err)
		}
		if len(scratch) == 0 || !bytes.Equal(scratch, make([]byte, len(scratch))) {
			t.Fatal("frame was not cleared")
		}
	}
	for i, doc := range rows {
		if string(doc) != images[i] {
			t.Fatal("retained row changed during buffer reuse")
		}
	}
	scratch.reserve(maxStreamFrame + 1)
	if cap(scratch) > maxStreamFrame {
		t.Fatal("retained oversized record")
	}
}

func TestTenantSnapshotExportSplitsByEncodedBytes(t *testing.T) {
	aead, err := tenantBackupCipher(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	frames, err := newTenantStreamWriter(&buf, aead, "docs")
	if err != nil {
		t.Fatal(err)
	}
	out := tenantSnapshotPageWriter{writer: frames}
	s := tenantStreamInfo{tenant: "t0"}
	page := TenantExportPage{TenantID: "t0", TenantColumn: "owner", Scope: "grant", Head: 11, WholeTenant: true, Rows: make(map[string]json.RawMessage)}
	doc := json.RawMessage(`{"owner":"t0","value":"` + strings.Repeat("<", 100000) + `"}`)
	page.Rows["t/dDA/b"] = doc
	page.Rows["t/dDA/a"] = doc
	page.Next = "t/dDA/b"
	if err := out.writeExport(t.Context(), &s, &page, ""); err != nil {
		t.Fatal(err)
	}
	if len(page.Rows) != 2 || s.rows != 2 || out.ordinal != 2 {
		t.Fatal("wrong export boundaries")
	}
	page.Rows = map[string]json.RawMessage{"t/dDA/c": json.RawMessage(`{"owner":"t0"}`)}
	page.Next = "t/dDA/c"
	if err := out.writeExport(t.Context(), &s, &page, "t/dDA/b"); err != nil {
		t.Fatal(err)
	}
	clear(page.Rows)
	page.Next = ""
	if err := out.writeExport(t.Context(), &s, &page, "t/dDA/c"); err != nil {
		t.Fatal(err)
	}
	var keys []string
	info, err := readTenantSnapshot(t.Context(), &buf, aead, "t0", "docs", nil, func(_ int, p *TenantExportPage) error {
		keys = append(keys, p.Next)
		return nil
	})
	if err != nil || info.rows != 3 || info.cursor != s.cursor || strings.Join(keys, ",") != "t/dDA/a,t/dDA/b,t/dDA/c" {
		t.Fatal(keys, info, err)
	}
}

func TestTenantSnapshotRejectsInvalidWidePageBeforeWriting(t *testing.T) {
	aead, err := tenantBackupCipher(bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []json.RawMessage{
		json.RawMessage(`{"owner":"other"}`),
		json.RawMessage(`{"owner":"t0","value":"` + strings.Repeat("x", maxSnapshotPageBytes) + `"}`),
	} {
		var buf bytes.Buffer
		frames, err := newTenantStreamWriter(&buf, aead, "docs")
		if err != nil {
			t.Fatal(err)
		}
		headerSize := buf.Len()
		out := tenantSnapshotPageWriter{writer: frames}
		s := tenantStreamInfo{tenant: "t0"}
		page := TenantExportPage{TenantID: "t0", TenantColumn: "owner", Scope: "grant", WholeTenant: true, Next: "t/dDA/b", Rows: map[string]json.RawMessage{
			"t/dDA/a": json.RawMessage(`{"owner":"t0","value":"` + strings.Repeat("<", 170000) + `"}`),
			"t/dDA/b": bad,
		}}
		if err := out.writeExport(t.Context(), &s, &page, ""); err == nil || buf.Len() != headerSize || s.rows != 0 {
			t.Fatal("invalid export wrote a page", err, buf.Len())
		}
	}
}

// A restore authenticates and validates each page twice. Measure one
// complete pass using the row size of the encrypted-volume fixture.
func BenchmarkTenantSnapshotVerification(b *testing.B) {
	aead, err := tenantBackupCipher(bytes.Repeat([]byte{52}, 32))
	if err != nil {
		b.Fatal(err)
	}
	var buf bytes.Buffer
	writer, err := newTenantStreamWriter(&buf, aead, "docs")
	if err != nil {
		b.Fatal(err)
	}
	page := TenantExportPage{TenantID: "t0", TenantColumn: "owner", Scope: "source", WholeTenant: true, Rows: make(map[string]json.RawMessage)}
	doc := append([]byte(`{"owner":"t0","body":"`), bytes.Repeat([]byte("a"), 4096)...)
	doc = append(doc, '"', '}')
	for i := range 128 {
		page.Next = fmt.Sprintf("t/dDA/k%03d", i)
		page.Rows[page.Next] = doc
	}
	if err := writer.frame(page, 0); err != nil {
		b.Fatal(err)
	}
	page.Rows = make(map[string]json.RawMessage)
	page.Next = ""
	if err := writer.frame(page, 1); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(buf.Len()))
	for b.Loop() {
		s, err := readTenantSnapshot(b.Context(), bytes.NewReader(buf.Bytes()), aead, "t0", "docs", nil, nil)
		if err != nil || s.rows != 128 {
			b.Fatal(err)
		}
	}
}

func TestTenantRowUpperBound(t *testing.T) {
	for _, n := range []int{0, 1000, 1024, 4096} {
		for _, value := range []string{"plain", "<", ">", "&", "\u2028", "\u2029", "日本語", `\u003c`} {
			doc := append([]byte(`{"owner":"t0", "body":"`), bytes.Repeat([]byte("a"), n)...)
			doc = append(doc, bytes.Repeat([]byte(value), 64)...)
			doc = append(doc, '"', '}')
			const key = "t/dDA/test"
			size, err := tenantRowEncodedSize(key, doc)
			if err != nil {
				t.Fatal(err)
			}
			if bound := tenantRowUpperBound(key, doc); bound < size+1 {
				t.Fatalf("value %q length %d: bound %d below encoded bytes including separator %d", value, n, bound, size+1)
			}
		}
	}
}

// Isolate scratch costs from network transport and snapshot serialization.
// Use the same page size as a tenant log fragment.
func BenchmarkTenantDeltaReplay(b *testing.B) {
	for _, tc := range []struct {
		name                     string
		pages, uniquePages, size int
	}{
		{"small", 2, 2, 256},
		{"overwrites", 64, 2, 1024},
		{"wide", 128, 128, 2048},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dir := b.TempDir()
			entries := make([]TenantLogEntry, tc.pages)
			doc := json.RawMessage(`{"owner":"t0","value":"` + strings.Repeat("x", tc.size) + `"}`)
			for page := range entries {
				rows := make(map[string]json.RawMessage, maxSnapshotPageRows)
				for i := range maxSnapshotPageRows {
					rows[fmt.Sprintf("t/dDA/k%08d", i*tc.uniquePages+page%tc.uniquePages)] = doc
				}
				entries[page].Inserts = rows
			}
			b.SetBytes(int64(tc.pages * maxSnapshotPageRows * len(doc)))
			b.ReportAllocs()
			for b.Loop() {
				d := tenantDeltas{dir: dir}
				for i := range entries {
					if err := d.add(b.Context(), &entries[i]); err != nil {
						b.Fatal(err)
					}
				}
				r, err := d.finish(b.Context())
				if err != nil {
					b.Fatal(err)
				}
				count := 0
				for r.row.Key != "" {
					count++
					if len(r.row.Doc) != len(doc) {
						b.Fatal("wrong document length")
					}
					if err := r.next(); err != nil {
						b.Fatal(err)
					}
				}
				if err := d.close(); err != nil || count != tc.uniquePages*maxSnapshotPageRows {
					b.Fatal(count, err)
				}
			}
		})
	}
}

func TestTenantDeltaPendingBudget(t *testing.T) {
	ctx := t.Context()
	// A missing scratch directory makes accidental spills observable.
	d := tenantDeltas{dir: t.TempDir() + "/not-created"}
	defer d.close()
	doc := json.RawMessage(`{"v":"` + strings.Repeat("x", 1<<16) + `"}`)
	for range 100 {
		if err := d.add(ctx, &TenantLogEntry{Inserts: map[string]json.RawMessage{"b": doc, "a": doc}}); err != nil {
			t.Fatal(err)
		}
		if d.bytes != 2*(1+len(doc)) {
			t.Fatal("overcharged overwrite", d.bytes)
		}
	}
	if err := d.add(ctx, &TenantLogEntry{Deletes: []string{"a", "a"}}); err != nil || d.bytes != 2+len(doc) {
		t.Fatal("tombstone accounting", d.bytes, err)
	}
	if err := d.add(ctx, &TenantLogEntry{Inserts: map[string]json.RawMessage{"b": json.RawMessage("42")}}); err != nil || d.bytes != 4 {
		t.Fatal("shorter replacement", d.bytes, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := d.finish(cancelled); err != context.Canceled {
		t.Fatal("ignored cancellation", err)
	}
	run, err := d.finish(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(d.open) != 0 || d.pending != nil || d.bytes != 0 || run.newer.count != 2 || run.newer.file != nil {
		t.Fatal("bounded changes spilled or remained pending")
	}
	if run.row.Key != "a" || run.row.Doc != nil {
		t.Fatal("lost deletion")
	}
	if err := run.next(); err != nil || run.row.Key != "b" || string(run.row.Doc) != "42" {
		t.Fatal("replacement lost", err)
	}
	if err := run.next(); err != nil || run.row.Key != "" {
		t.Fatal("unexpected extra row", err)
	}
}

func TestTenantDeltaSpillWithinFragment(t *testing.T) {
	d := tenantDeltas{dir: t.TempDir()}
	defer d.close()
	doc := json.RawMessage(`"` + strings.Repeat("x", tenantDeltaMaxBytes/5) + `"`)
	rows := make(map[string]json.RawMessage)
	for i := range 11 {
		rows[fmt.Sprintf("%02d", i)] = doc
	}
	if err := d.add(t.Context(), &TenantLogEntry{Inserts: rows}); err != nil {
		t.Fatal(err)
	}
	if len(d.pending) != 1 || d.bytes != 2+len(doc) || d.runs[1] == nil {
		t.Fatal("expected two spills and one pending row", len(d.pending), d.bytes)
	}
	if err := d.add(t.Context(), &TenantLogEntry{Deletes: []string{"01"}, Inserts: map[string]json.RawMessage{"03": json.RawMessage("123")}}); err != nil {
		t.Fatal(err)
	}
	run, err := d.finish(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var retained []tenantDelta
	for run.row.Key != "" {
		retained = append(retained, run.row)
		if err := run.next(); err != nil {
			t.Fatal(err)
		}
	}
	if len(retained) != 11 {
		t.Fatal(len(retained))
	}
	for i, row := range retained {
		want := doc
		switch i {
		case 1:
			want = nil
		case 3:
			want = json.RawMessage("123")
		}
		if row.Key != fmt.Sprintf("%02d", i) || !bytes.Equal(row.Doc, want) {
			t.Fatal("wrong retained row", i)
		}
	}
}

func TestTenantIntermediateMergeClearsBorrowedDocument(t *testing.T) {
	d := tenantDeltas{dir: t.TempDir()}
	defer d.close()
	run, err := d.create()
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range []tenantDelta{{"a", json.RawMessage(`"sensitive"`)}, {"b", nil}, {"c", json.RawMessage("7")}} {
		if err := run.put(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := run.seal(); err != nil {
		t.Fatal(err)
	}
	run.mergeDoc = new(tenantFrameBuffer)
	if err := run.next(); err != nil {
		t.Fatal(err)
	}
	borrowed := run.row.Doc
	if err := run.next(); err != nil || run.row.Doc != nil || !bytes.Equal(borrowed, make([]byte, len(borrowed))) {
		t.Fatal("previous value retained across delete", err)
	}
	if err := run.next(); err != nil || string(run.row.Doc) != "7" || &borrowed[0] != &run.row.Doc[0] {
		t.Fatal("scratch document buffer not reused", err)
	}
	if err := d.close(); err != nil || !bytes.Equal(borrowed, make([]byte, len(borrowed))) {
		t.Fatal("interrupted merge retained plaintext", err)
	}
}
