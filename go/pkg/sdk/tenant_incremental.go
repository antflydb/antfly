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
	"context"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"io"
	"maps"
	"slices"
)

// Hash the validated logical snapshot in key order. A new encryption nonce
// or different page boundaries during disaster recovery must not prevent
// applying the next segment in the chain.
func snapshotSegmentBase(ctx context.Context, r io.Reader, aead cipher.AEAD, tenant, source string) (*tenantStreamInfo, tenantSnapshot, string, error) {
	if !tenantIdentifier.MatchString(source) {
		return nil, tenantSnapshot{}, "", errTenantBackup
	}
	hash := sha256.New()
	encoder := json.NewEncoder(hash)
	info, err := readTenantSnapshot(ctx, r, aead, tenant, source, nil, func(_ int, p *TenantExportPage) error {
		for _, k := range slices.Sorted(maps.Keys(p.Rows)) {
			if err := encoder.Encode(tenantDelta{k, p.Rows[k]}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, tenantSnapshot{}, "", err
	}
	meta := tenantSnapshot{Version: 1, TenantID: tenant, TenantColumn: info.column, Source: source, Cursor: info.cursor}
	checksum, err := tenantLogicalDigest(hash, encoder, meta)
	if err != nil {
		return nil, tenantSnapshot{}, "", err
	}
	return info, meta, checksum, nil
}

func tenantLogicalDigest(h hash.Hash, encoder *json.Encoder, meta tenantSnapshot) (string, error) {
	if err := encoder.Encode(meta); err != nil {
		return "", err
	}
	return "stream/1/" + hex.EncodeToString(h.Sum(nil)), nil
}

// WriteTenantSnapshotSegment verifies an encrypted WriteTenantSnapshot
// stream and writes its encrypted increment through the first observed log
// head. Publish the new cursor only after durably storing the entire segment.
// Discard the output on error. The client requires raw history permission.
func (c *AntflyClient) WriteTenantSnapshotSegment(ctx context.Context, dst io.Writer, base io.Reader, tenant, source string, key []byte) (TenantLogCursor, error) {
	return c.writeTenantSnapshotSegment(ctx, dst, base, tenant, source, key, key, "")
}

// WriteTenantSnapshotSegmentPinned also checks the base against its trusted
// lowercase SHA-256 hex digest before requesting any log entries or writing
// the segment. The new segment can use an independent 32-byte key.
// Follow the durability rules of WriteTenantSnapshotSegment.
func (c *AntflyClient) WriteTenantSnapshotSegmentPinned(ctx context.Context, dst io.Writer, base io.Reader, tenant, source string, baseKey, segmentKey []byte, baseSHA256 string) (TenantLogCursor, error) {
	if !validPublicationDigest(baseSHA256) {
		return TenantLogCursor{}, errTenantBackup
	}
	return c.writeTenantSnapshotSegment(ctx, dst, base, tenant, source, baseKey, segmentKey, baseSHA256)
}

func (c *AntflyClient) writeTenantSnapshotSegment(ctx context.Context, dst io.Writer, base io.Reader, tenant, source string, baseKey, segmentKey []byte, baseSHA256 string) (TenantLogCursor, error) {
	if dst == nil || base == nil {
		return TenantLogCursor{}, errTenantBackup
	}
	segmentCipher, err := tenantBackupCipher(segmentKey)
	if err != nil {
		return TenantLogCursor{}, err
	}
	aead, err := tenantBackupCipher(baseKey)
	if err != nil {
		return TenantLogCursor{}, err
	}
	info, meta, checksum, err := snapshotSegmentBase(ctx, base, aead, tenant, source)
	if err != nil {
		return TenantLogCursor{}, err
	}
	if baseSHA256 != "" && info.archive != baseSHA256 {
		return TenantLogCursor{}, errTenantBackup
	}
	w := tenantSegmentWriter{w: dst, aead: segmentCipher, checksum: checksum}
	end := meta.Cursor
	err = c.streamTenantLog(ctx, meta, func(head uint64) error {
		end.After = head
		return w.begin(head)
	}, func(e *TenantLogEntry) error {
		if err := meta.validateEntry(e); err != nil {
			return err
		}
		return w.entry(e)
	})
	if err != nil {
		return TenantLogCursor{}, err
	}
	return end, nil
}

// ApplyTenantSnapshotSegment performs offline incremental recovery. Supply
// an immutable, seekable encrypted base, one encrypted segment and a separate
// destination. Changes are sorted in encrypted temporary files in scratchDir
// (empty selects the OS temporary directory). No network or database access
// is needed. Keep the previous base and discard dst on error. Flush, close
// and publish dst before accepting the returned cursor as durable.
func ApplyTenantSnapshotSegment(ctx context.Context, dst io.Writer, base io.ReadSeeker, segment io.Reader, tenant, source string, key []byte, scratchDir string) (TenantLogCursor, error) {
	return applyTenantSnapshotSegment(ctx, dst, base, segment, tenant, source, key, key, key, scratchDir, nil)
}

// TenantSegmentPins identifies the exact encrypted inputs approved for one
// merge. Both values must be lowercase SHA-256 hex from trusted inventory.
type TenantSegmentPins struct {
	BaseSHA256    string
	SegmentSHA256 string
}

// ApplyTenantSnapshotSegmentPinned checks both ciphertext digests before
// writing any output. The logical snapshot binding still applies.
// Supply the base, segment and output keys separately. The merged file
// needs only destinationKey. Retained inputs still require their own keys. When
// regenerating a base, use the digest recorded for that new ciphertext.
// Follow the publication and cleanup rules of ApplyTenantSnapshotSegment.
func ApplyTenantSnapshotSegmentPinned(ctx context.Context, dst io.Writer, base io.ReadSeeker, segment io.Reader, tenant, source string, baseKey, segmentKey, destinationKey []byte, scratchDir string, pins TenantSegmentPins) (TenantLogCursor, error) {
	if !validPublicationDigest(pins.BaseSHA256) || !validPublicationDigest(pins.SegmentSHA256) {
		return TenantLogCursor{}, errTenantBackup
	}
	return applyTenantSnapshotSegment(ctx, dst, base, segment, tenant, source, baseKey, segmentKey, destinationKey, scratchDir, &pins)
}

// TenantSnapshotMerge binds two verified inputs to one exact encrypted
// output. It contains no key material. Keep it with the immutable output
// while retrying an incremental restore in this process.
type TenantSnapshotMerge struct {
	tenant, source, output string
	pins                   TenantSegmentPins
	end                    TenantLogCursor
}

// PrepareTenantSnapshotRestore applies a pinned base and increment with
// the same bounded scratch and publication rules as ApplyTenantSnapshotSegmentPinned.
// Hashing the output during the merge avoids an extra read. Flush and
// close dst successfully before passing the resulting file to Restore.
func PrepareTenantSnapshotRestore(ctx context.Context, dst io.Writer, base io.ReadSeeker, segment io.Reader, tenant, source string, baseKey, segmentKey, destinationKey []byte, scratchDir string, pins TenantSegmentPins) (*TenantSnapshotMerge, error) {
	if dst == nil {
		return nil, errTenantBackup
	}
	digest := sha256.New()
	end, err := ApplyTenantSnapshotSegmentPinned(ctx, io.MultiWriter(dst, digest), base, segment, tenant, source, baseKey, segmentKey, destinationKey, scratchDir, pins)
	if err != nil {
		return nil, err
	}
	return &TenantSnapshotMerge{
		tenant: tenant, source: source, output: hex.EncodeToString(digest.Sum(nil)),
		pins: pins, end: end,
	}, nil
}

// OutputSHA256 is the pin to store in the trusted recovery plan after
// durable publication of the encrypted merge, before the first restore.
func (m *TenantSnapshotMerge) OutputSHA256() string { return m.output }

// ReopenTenantSnapshotRestore reconstructs a lost merge handle without
// rewriting the ciphertext bound to a destination checkpoint. It verifies
// all three approved files, replaying the original inputs into the same
// ordered logical digest used by tenant increments. It uses bounded memory
// and encrypted scratch, and makes no destination requests. Supply segment
// and merged positioned at the beginning. Keep all inputs immutable.
func ReopenTenantSnapshotRestore(ctx context.Context, merged io.Reader, base io.ReadSeeker, segment io.Reader, tenant, source string, baseKey, segmentKey, destinationKey []byte, scratchDir string, pins TenantSegmentPins, outputSHA256 string) (*TenantSnapshotMerge, error) {
	if merged == nil || base == nil || segment == nil || !validPublicationDigest(outputSHA256) || !validPublicationDigest(pins.BaseSHA256) || !validPublicationDigest(pins.SegmentSHA256) {
		return nil, errTenantBackup
	}
	aead, err := tenantBackupCipher(destinationKey)
	if err != nil {
		return nil, err
	}
	info, meta, want, err := snapshotSegmentBase(ctx, merged, aead, tenant, source)
	if err != nil {
		return nil, err
	}
	if info.archive != outputSHA256 {
		return nil, errTenantBackup
	}
	h := sha256.New()
	encoder := json.NewEncoder(h)
	err = replayTenantMerge(ctx, base, segment, tenant, source, baseKey, segmentKey, scratchDir, &pins,
		func(column string, end TenantLogCursor) error {
			if column != meta.TenantColumn || end != meta.Cursor {
				return errTenantBackup
			}
			return nil
		},
		func(_ context.Context, k string, v json.RawMessage) error {
			return encoder.Encode(tenantDelta{k, v})
		})
	if err != nil {
		return nil, err
	}
	got, err := tenantLogicalDigest(h, encoder, meta)
	if err != nil {
		return nil, err
	}
	if got != want {
		return nil, errTenantBackup
	}
	return &TenantSnapshotMerge{tenant: tenant, source: source, output: info.archive, pins: pins, end: meta.Cursor}, nil
}

// Restore checks the exact merged ciphertext before contacting the
// destination. Only the output key is required. Retry with the same file
// and merge handle after interruption. A complete restore admits the
// original two inputs for the recovery controller's independent cold drill.
func (m *TenantSnapshotMerge) Restore(ctx context.Context, c *AntflyClient, merged io.ReadSeeker, table string, key []byte) (int, *TenantRestoreAdmission, error) {
	if m == nil || c == nil || m.output == "" {
		return 0, nil, errTenantBackup
	}
	n, admission, err := c.RestoreTenantSnapshotWithAdmission(ctx, merged, m.tenant, m.source, table, key, m.output)
	if err != nil {
		return n, nil, err
	}
	if admission.EndAfter != m.end.After {
		return n, nil, errTenantDelivery
	}
	admission.Members.Base = m.pins.BaseSHA256
	admission.Members.Segment = m.pins.SegmentSHA256
	return n, admission, nil
}

// Consumers must keep emitted entries private until both pins and EOF pass.
func verifyTenantIncrement(ctx context.Context, base, segment io.Reader, aead, segmentCipher cipher.AEAD, tenant, source string, pins *TenantSegmentPins, emit func(*TenantLogEntry) error) (*tenantStreamInfo, TenantLogCursor, error) {
	var zero TenantLogCursor
	info, meta, checksum, err := snapshotSegmentBase(ctx, base, aead, tenant, source)
	if err != nil {
		return nil, zero, err
	}
	var segmentHash hash.Hash
	if pins != nil {
		if info.archive != pins.BaseSHA256 {
			return nil, zero, errTenantBackup
		}
		segmentHash = sha256.New()
		segment = io.TeeReader(segment, segmentHash)
	}
	end := meta.Cursor
	err = replayTenantSegment(ctx, segment, segmentCipher, checksum, meta.Cursor, func(e *TenantLogEntry) error {
		if err := meta.validateEntry(e); err != nil {
			return err
		}
		end.After = e.Sequence
		return emit(e)
	})
	if err != nil {
		return nil, zero, err
	}
	if pins != nil && hex.EncodeToString(segmentHash.Sum(nil)) != pins.SegmentSHA256 {
		return nil, zero, errTenantBackup
	}
	return info, end, nil
}

func applyTenantSnapshotSegment(ctx context.Context, dst io.Writer, base io.ReadSeeker, segment io.Reader, tenant, source string, baseKey, segmentKey, destinationKey []byte, scratchDir string, pins *TenantSegmentPins) (TenantLogCursor, error) {
	var zero TenantLogCursor
	if base == nil || dst == nil || segment == nil {
		return zero, errTenantBackup
	}
	outputCipher, err := tenantBackupCipher(destinationKey)
	if err != nil {
		return zero, err
	}
	var out *tenantSnapshotPageWriter
	defer func() {
		if out != nil {
			clear(out.staging)
		}
	}()
	err = replayTenantMerge(ctx, base, segment, tenant, source, baseKey, segmentKey, scratchDir, pins,
		func(column string, end TenantLogCursor) error {
			var err error
			out, err = newTenantSnapshotPageWriter(dst, outputCipher, source, tenant, column, end)
			return err
		},
		func(ctx context.Context, k string, v json.RawMessage) error {
			return out.putBorrowed(ctx, k, v)
		})
	if err != nil {
		return zero, err
	}
	return out.finish(ctx)
}

type tenantRowSink func(context.Context, string, json.RawMessage) error

// Both publication and restart verification consume the same ordered merge.
// Keep emitted data private until the second base digest and scratch cleanup pass.
func replayTenantMerge(ctx context.Context, base io.ReadSeeker, segment io.Reader, tenant, source string, baseKey, segmentKey []byte, scratchDir string, pins *TenantSegmentPins, begin func(string, TenantLogCursor) error, put tenantRowSink) error {
	segmentCipher, err := tenantBackupCipher(segmentKey)
	if err != nil {
		return err
	}
	aead, err := tenantBackupCipher(baseKey)
	if err != nil {
		return err
	}
	if _, err := base.Seek(0, io.SeekStart); err != nil {
		return err
	}
	changes := tenantDeltas{dir: scratchDir}
	defer changes.close()
	info, end, err := verifyTenantIncrement(ctx, base, segment, aead, segmentCipher, tenant, source, pins, func(e *TenantLogEntry) error {
		return changes.add(ctx, e)
	})
	if err != nil {
		return err
	}
	run, err := changes.finish(ctx)
	if err != nil {
		return err
	}
	if _, err := base.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if err := begin(info.column, end); err != nil {
		return err
	}
	checked, err := readTenantSnapshot(ctx, base, aead, tenant, source, info.header, func(_ int, p *TenantExportPage) error {
		for _, k := range slices.Sorted(maps.Keys(p.Rows)) {
			if err := run.mergeBase(ctx, put, k, p.Rows[k]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if checked.archive != info.archive {
		return errTenantBackup
	}
	if err := run.mergeBase(ctx, put, "", nil); err != nil {
		return err
	}
	if err := changes.close(); err != nil {
		return err
	}
	return nil
}

func newTenantSnapshotPageWriter(dst io.Writer, aead cipher.AEAD, source, tenant, column string, end TenantLogCursor) (*tenantSnapshotPageWriter, error) {
	w, err := newTenantStreamWriter(dst, aead, source)
	if err != nil {
		return nil, err
	}
	return &tenantSnapshotPageWriter{writer: w, page: TenantExportPage{
		TenantID: tenant, TenantColumn: column, Scope: end.Scope, Head: end.After,
		WholeTenant: true, Rows: make(map[string]json.RawMessage),
	}}, nil
}

func (w *tenantSnapshotPageWriter) finish(ctx context.Context) (TenantLogCursor, error) {
	if len(w.page.Rows) > 0 {
		if err := w.flush(ctx); err != nil {
			return TenantLogCursor{}, err
		}
	}
	// Without this authenticated terminal frame a partial file can never
	// pass the restore preflight.
	if err := w.flush(ctx); err != nil {
		return TenantLogCursor{}, err
	}
	return TenantLogCursor{Scope: w.page.Scope, After: w.page.Head}, nil
}

type tenantSnapshotPageWriter struct {
	writer  *tenantSegmentWriter
	page    TenantExportPage
	ordinal uint64
	staging []byte
	tenantPageBudget
}

func (w *tenantSnapshotPageWriter) flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := w.writer.frame(w.page, w.ordinal); err != nil {
		return err
	}
	w.ordinal++
	clear(w.staging)
	w.staging = w.staging[:0]
	clear(w.page.Rows)
	w.page.Next = ""
	w.tenantPageBudget = tenantPageBudget{}
	return nil
}

// Snapshot frames and restore requests share the same encoded row limit.
// Rows have passed validation. Measure the existing map only at the first
// possible overflow, then count each subsequent entry exactly.
type tenantPageBudget struct {
	contentBytes int
	exact        bool
}

func tenantRowEncodedSize(k string, v json.RawMessage) (int, error) {
	single, err := json.Marshal(map[string]json.RawMessage{k: v})
	if err != nil {
		return 0, err
	}
	clear(single)
	if len(single) > maxSnapshotPageBytes {
		return 0, errors.New("tenant snapshot row exceeds 1 MiB")
	}
	return len(single) - 2, nil // exclude the enclosing braces
}

func (b *tenantPageBudget) add(rows map[string]json.RawMessage, k string, v json.RawMessage) (bool, error) {
	if len(rows) >= maxSnapshotPageRows {
		return false, nil
	}
	size := tenantRowUpperBound(k, v)
	if !b.exact && 2+b.contentBytes+size > maxSnapshotPageBytes {
		raw, err := json.Marshal(rows)
		if err != nil {
			return false, err
		}
		clear(raw)
		b.contentBytes = len(raw) - 2
		b.exact = true
	}
	if b.exact {
		var err error
		size, err = tenantRowEncodedSize(k, v)
		if err != nil {
			return false, err
		}
		if len(rows) > 0 {
			size++
		}
		if 2+b.contentBytes+size > maxSnapshotPageBytes {
			return false, nil
		}
	}
	b.contentBytes += size
	return true, nil
}

// An output page can span several borrowed input frames. Copy accepted
// documents into one reusable page after put has flushed any full page.
// Raw JSON with insignificant whitespace can exceed its encoded size.
func (w *tenantSnapshotPageWriter) putBorrowed(ctx context.Context, k string, v json.RawMessage) error {
	if len(w.staging) != 0 && len(v) > maxSnapshotPageBytes-len(w.staging) {
		if err := w.flush(ctx); err != nil {
			return err
		}
	}
	if err := w.put(ctx, k, v); err != nil {
		return err
	}
	if len(v) > maxSnapshotPageBytes {
		// Complete the write while the source frame is still live.
		return w.flush(ctx)
	}
	if w.staging == nil {
		w.staging = make([]byte, 0, maxSnapshotPageBytes)
	}
	start := len(w.staging)
	w.staging = append(w.staging, v...)
	w.page.Rows[k] = w.staging[start:len(w.staging):len(w.staging)]
	return nil
}

func (w *tenantSnapshotPageWriter) put(ctx context.Context, k string, v json.RawMessage) error {
	ok, err := w.add(w.page.Rows, k, v)
	if err != nil {
		return err
	}
	if !ok {
		if err := w.flush(ctx); err != nil {
			return err
		}
		if ok, err := w.add(w.page.Rows, k, v); err != nil {
			return err
		} else if !ok {
			return errTenantPageSize
		}
	}
	w.page.Rows[k], w.page.Next = v, k
	return nil
}

// Emit changes up to each base key. An equal key consumes that original
// row even if the latest change was a deletion. The empty key drains
// remaining changes after the last authenticated page.
func (r *tenantDeltaCursor) mergeBase(ctx context.Context, put tenantRowSink, k string, doc json.RawMessage) error {
	for r.row.Key != "" && (k == "" || r.row.Key <= k) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if r.row.Doc != nil {
			if err := put(ctx, r.row.Key, r.row.Doc); err != nil {
				return err
			}
		}
		equal := r.row.Key == k
		if err := r.next(); err != nil {
			return err
		}
		if equal {
			return nil
		}
	}
	if k != "" {
		return put(ctx, k, doc)
	}
	return nil
}
