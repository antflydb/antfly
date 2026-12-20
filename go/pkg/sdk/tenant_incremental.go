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
	if err := encoder.Encode(meta); err != nil {
		return nil, tenantSnapshot{}, "", err
	}
	return info, meta, "stream/1/" + hex.EncodeToString(hash.Sum(nil)), nil
}

// WriteTenantSnapshotSegment verifies an encrypted WriteTenantSnapshot
// stream and writes its encrypted increment through the first observed log
// head. Publish the new cursor only after durably storing the entire segment.
// Discard the output on error. The client requires raw history permission.
func (c *AntflyClient) WriteTenantSnapshotSegment(ctx context.Context, dst io.Writer, base io.Reader, tenant, source string, key []byte) (TenantLogCursor, error) {
	if dst == nil || base == nil {
		return TenantLogCursor{}, errTenantBackup
	}
	aead, err := tenantBackupCipher(key)
	if err != nil {
		return TenantLogCursor{}, err
	}
	_, meta, checksum, err := snapshotSegmentBase(ctx, base, aead, tenant, source)
	if err != nil {
		return TenantLogCursor{}, err
	}
	w := tenantSegmentWriter{w: dst, aead: aead, checksum: checksum}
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
	var zero TenantLogCursor
	if base == nil || dst == nil || segment == nil {
		return zero, errTenantBackup
	}
	aead, err := tenantBackupCipher(key)
	if err != nil {
		return zero, err
	}
	if _, err := base.Seek(0, io.SeekStart); err != nil {
		return zero, err
	}
	info, meta, checksum, err := snapshotSegmentBase(ctx, base, aead, tenant, source)
	if err != nil {
		return zero, err
	}
	changes := tenantDeltas{dir: scratchDir}
	defer changes.close()
	end := meta.Cursor
	err = replayTenantSegment(ctx, segment, aead, checksum, meta.Cursor, func(e *TenantLogEntry) error {
		if err := meta.validateEntry(e); err != nil {
			return err
		}
		end.After = e.Sequence
		return changes.add(ctx, e)
	})
	if err != nil {
		return zero, err
	}
	run, err := changes.finish(ctx)
	if err != nil {
		return zero, err
	}
	if _, err := base.Seek(0, io.SeekStart); err != nil {
		return zero, err
	}
	w, err := newTenantStreamWriter(dst, aead, source)
	if err != nil {
		return zero, err
	}
	out := tenantSnapshotPageWriter{writer: w, page: TenantExportPage{
		TenantID: tenant, TenantColumn: meta.TenantColumn, Scope: end.Scope, Head: end.After,
		WholeTenant: true, Rows: make(map[string]json.RawMessage),
	}}
	checked, err := readTenantSnapshot(ctx, base, aead, tenant, source, info.header, func(_ int, p *TenantExportPage) error {
		for _, k := range slices.Sorted(maps.Keys(p.Rows)) {
			if err := run.mergeBase(ctx, &out, k, p.Rows[k]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return zero, err
	}
	if checked.archive != info.archive {
		return zero, errTenantBackup
	}
	if err := run.mergeBase(ctx, &out, "", nil); err != nil {
		return zero, err
	}
	if err := changes.close(); err != nil {
		return zero, err
	}
	if len(out.page.Rows) > 0 {
		if err := out.flush(ctx); err != nil {
			return zero, err
		}
	}
	// Without this authenticated terminal frame a partial file can never
	// pass the restore preflight.
	if err := out.flush(ctx); err != nil {
		return zero, err
	}
	return end, nil
}

// Output pages can straddle input boundaries. Reserve both braces once
// per page and count one comma between adjacent entries.
type tenantSnapshotPageWriter struct {
	writer       *tenantSegmentWriter
	page         TenantExportPage
	ordinal      uint64
	contentBytes int
	exact        bool
}

func (w *tenantSnapshotPageWriter) flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := w.writer.frame(w.page, w.ordinal); err != nil {
		return err
	}
	w.ordinal++
	clear(w.page.Rows)
	w.page.Next = ""
	w.contentBytes = 0
	w.exact = false
	return nil
}

func (w *tenantSnapshotPageWriter) put(ctx context.Context, k string, v json.RawMessage) error {
	if len(w.page.Rows) == maxSnapshotPageRows {
		if err := w.flush(ctx); err != nil {
			return err
		}
	}
	// Rows have already passed validation. Keep conservative accounting
	// until the first possible overflow, then measure the existing page
	// once and each subsequent row exactly to preserve page boundaries.
	size := tenantRowUpperBound(k, v)
	if !w.exact && 2+w.contentBytes+size > maxSnapshotPageBytes {
		raw, err := json.Marshal(w.page.Rows)
		if err != nil {
			return err
		}
		w.contentBytes = len(raw) - 2
		w.exact = true
	}
	if w.exact {
		single, err := json.Marshal(map[string]json.RawMessage{k: v})
		if err != nil {
			return err
		}
		if len(single) > maxSnapshotPageBytes {
			return errors.New("tenant snapshot row exceeds 1 MiB")
		}
		size = len(single) - 2
		if w.contentBytes > 0 {
			if 2+w.contentBytes+1+size > maxSnapshotPageBytes {
				if err := w.flush(ctx); err != nil {
					return err
				}
				w.exact = true
			} else {
				w.contentBytes++
			}
		}
	}
	w.contentBytes += size
	w.page.Rows[k], w.page.Next = v, k
	return nil
}

// Emit changes up to each base key. An equal key consumes that original
// row even if the latest change was a deletion. The empty key drains
// remaining changes after the last authenticated page.
func (r *tenantRun) mergeBase(ctx context.Context, out *tenantSnapshotPageWriter, k string, doc json.RawMessage) error {
	for r.row.Key != "" && (k == "" || r.row.Key <= k) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if r.row.Doc != nil {
			if err := out.put(ctx, r.row.Key, r.row.Doc); err != nil {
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
		return out.put(ctx, k, doc)
	}
	return nil
}
