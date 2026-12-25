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
	"crypto/cipher"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"slices"

	jsonv2 "github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"
)

const streamDomain = "antfly/tenant/stream/1/"
const maxStreamFrame = 2 << 20
const maxSnapshotPageBytes = 1 << 20
const maxSnapshotPageRows = 128

var errTenantPageSize = errors.New("tenant snapshot page exceeds 1 MiB")

// Allow six JSON bytes per key byte plus quotes, colon and comma.
// Valid RawMessage values are already JSON. Compacting them can only
// increase their size for HTML escaping or U+2028/U+2029. Each HTML
// escape expands one byte to six. Charge three extra bytes for every
// possible UTF-8 line or paragraph separator (both start with 0xe2).
// Small rows usually fit even at the conservative bound, without a scan.
func tenantRowUpperBound(key string, doc json.RawMessage) int {
	if len(key) > maxSnapshotPageBytes || len(doc) > maxSnapshotPageBytes {
		return maxSnapshotPageBytes + 1
	}
	size := 4 + 6*len(key)
	if len(doc) < 1024 {
		return size + 6*len(doc)
	}
	html := bytes.Count(doc, []byte("<")) + bytes.Count(doc, []byte(">")) + bytes.Count(doc, []byte("&"))
	return size + len(doc) + 5*html + 3*bytes.Count(doc, []byte{0xe2})
}

type tenantStreamInfo struct {
	tenant, column string
	cursor         TenantLogCursor
	rows           int
	terminal       uint64
	archive        string
	header         []byte
}

func (s *tenantStreamInfo) check(page *TenantExportPage, after string) error {
	if !page.WholeTenant || page.Scope == "" || page.Rows == nil || len(page.Rows) > maxSnapshotPageRows || !tenantIdentifier.MatchString(page.TenantColumn) {
		return errTenantBackup
	}
	cursor := TenantLogCursor{Scope: page.Scope, After: page.Head}
	if after == "" {
		s.column = page.TenantColumn
		s.cursor = cursor
	}
	if page.TenantID != s.tenant || page.TenantColumn != s.column || s.cursor != cursor {
		return errTenantBackup
	}
	part, err := NewTenantPartition(s.tenant)
	if err != nil || !validArchiveRows(part, tenantSnapshot{TenantID: s.tenant, TenantColumn: s.column}, page.Rows) {
		return errTenantBackup
	}
	last := ""
	upper := 2
	for k, doc := range page.Rows {
		upper += tenantRowUpperBound(k, doc)
		if k <= after {
			return errTenantBackup
		}
		last = max(last, k)
	}
	if page.Next != last {
		return errTenantBackup
	}
	if upper > maxSnapshotPageBytes {
		data, err := json.Marshal(page.Rows)
		if err != nil {
			return errTenantBackup
		}
		clear(data)
		if len(data) > maxSnapshotPageBytes {
			return errTenantPageSize
		}
	}
	s.rows += len(page.Rows)
	return nil
}

func newTenantStreamWriter(w io.Writer, aead cipher.AEAD, table string) (*tenantSegmentWriter, error) {
	writer := &tenantSegmentWriter{w: w, aead: aead, header: aead.Seal(nil, nil, nil, []byte(streamDomain+table))}
	return writer, writer.write(writer.header)
}

// Export RPCs limit the number of rows, while the archive also limits
// encoded bytes. Split only after validating the entire response. The RPC
// cursor advances once, even when the response fills multiple frames.
func (w *tenantSnapshotPageWriter) writeExport(ctx context.Context, s *tenantStreamInfo, page *TenantExportPage, last string) error {
	switch err := s.check(page, last); err {
	case nil:
		if err := w.writer.frame(page, w.ordinal); err != nil {
			return err
		}
		w.ordinal++
		return nil
	case errTenantPageSize:
		w.page = *page
		w.page.Rows = make(map[string]json.RawMessage)
		for _, key := range slices.Sorted(maps.Keys(page.Rows)) {
			if err := w.put(ctx, key, page.Rows[key]); err != nil {
				return err
			}
		}
		if err := w.flush(ctx); err != nil {
			return err
		}
		s.rows += len(page.Rows)
		return nil
	default:
		return err
	}
}

// WriteTenantSnapshot writes a bounded-memory encrypted snapshot, including
// the authenticated empty terminal page. Discard partial output on any error.
// Keep the returned cursor only after durable publication of the entire file.
func (c *AntflyClient) WriteTenantSnapshot(ctx context.Context, w io.Writer, table string, limit int, key []byte) (TenantLogCursor, error) {
	aead, err := tenantBackupCipher(key)
	if err != nil {
		return TenantLogCursor{}, err
	}
	if w == nil || !tenantIdentifier.MatchString(table) {
		return TenantLogCursor{}, errTenantBackup
	}
	writer, err := newTenantStreamWriter(w, aead, table)
	if err != nil {
		return TenantLogCursor{}, err
	}
	var pos *TenantExportCursor
	var s tenantStreamInfo
	var last string
	out := tenantSnapshotPageWriter{writer: writer}
	for {
		if err := ctx.Err(); err != nil {
			return TenantLogCursor{}, err
		}
		page, err := c.ExportTenantPage(ctx, table, pos, limit)
		if err != nil {
			return TenantLogCursor{}, err
		}
		if pos == nil {
			s.tenant = page.TenantID
		}
		if err := out.writeExport(ctx, &s, page, last); err != nil {
			return TenantLogCursor{}, err
		}
		if page.Next == "" {
			return s.cursor, nil
		}
		last = page.Next
		pos = &TenantExportCursor{Scope: page.Scope, Head: page.Head, After: last}
	}
}

// A snapshot page is consumed synchronously while its authenticated frame
// is live. Keep document slices in that frame instead of copying the full
// plaintext once per pass. The decoder still validates JSON, including
// duplicate names, and rejects unknown fields in the outer page.
type tenantPageDecoder struct {
	frame   []byte
	rows    map[string]json.RawMessage
	options jsonv2.Options
}

func (d *tenantPageDecoder) readRows(dec *jsontext.Decoder, dst *map[string]json.RawMessage) error {
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '{' {
		return errTenantBackup
	}
	for dec.PeekKind() != '}' {
		if len(d.rows) >= maxSnapshotPageRows {
			return errTenantBackup
		}
		name, err := dec.ReadToken()
		if err != nil || name.Kind() != '"' {
			return errTenantBackup
		}
		key := name.String()
		if len(key) > maxTenantDocumentKeyBytes {
			return errTenantBackup
		}
		value, err := dec.ReadValue()
		if err != nil {
			return errTenantBackup
		}
		// ReadValue's own slice expires on the next decoder operation.
		// InputOffset points just past the raw value in our original input.
		end := dec.InputOffset()
		start := end - int64(len(value))
		if start < 0 || end > int64(len(d.frame)) {
			return errTenantBackup
		}
		d.rows[key] = d.frame[start:end:end]
	}
	if _, err := dec.ReadToken(); err != nil {
		return errTenantBackup
	}
	*dst = d.rows
	return nil
}

func (d *tenantPageDecoder) decode(raw []byte, page *TenantExportPage) error {
	if d.options == nil {
		d.rows = make(map[string]json.RawMessage)
		d.options = jsonv2.WithUnmarshalers(jsonv2.UnmarshalFromFunc(d.readRows))
	}
	d.frame = raw
	err := jsonv2.Unmarshal(raw, page, d.options, jsonv2.RejectUnknownMembers(true))
	d.frame = nil
	if err != nil {
		return errTenantBackup
	}
	return nil
}

// emit borrows page.Rows and its contents only for the duration of the call.
func readTenantSnapshot(ctx context.Context, r io.Reader, aead cipher.AEAD, tenant, source string, expected []byte, emit func(int, *TenantExportPage) error) (*tenantStreamInfo, error) {
	var frames tenantFrameBuffer
	return frames.readSnapshot(ctx, r, aead, tenant, source, expected, emit)
}

// The second pass must have the same random header. Each page is then
// authenticated under that header and ordinal before it can be published.
func (frames *tenantFrameBuffer) readSnapshot(ctx context.Context, r io.Reader, aead cipher.AEAD, tenant, source string, expected []byte, emit func(int, *TenantExportPage) error) (*tenantStreamInfo, error) {
	s := &tenantStreamInfo{tenant: tenant, header: make([]byte, aead.Overhead())}
	digest := sha256.New()
	in := io.TeeReader(r, digest)
	if _, err := io.ReadFull(in, s.header); err != nil {
		return nil, err
	}
	if expected != nil && !bytes.Equal(expected, s.header) {
		return nil, errTenantBackup
	}
	if _, err := aead.Open(nil, nil, s.header, []byte(streamDomain+source)); err != nil {
		return nil, errTenantBackup
	}
	last := ""
	var decoder tenantPageDecoder
	for ordinal := uint64(0); ; ordinal++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		err := frames.withPlaintext(in, aead, s.header, ordinal, maxStreamFrame, func(raw []byte) error {
			var page TenantExportPage
			defer func() { clear(decoder.rows) }()
			if err := decoder.decode(raw, &page); err != nil {
				return err
			}
			if err := s.check(&page, last); err != nil {
				return err
			}
			last = page.Next
			if last != "" && emit != nil {
				return emit(s.rows, &page)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if last == "" {
			s.terminal = ordinal
			break
		}
	}
	var extra [1]byte
	if _, err := io.ReadFull(in, extra[:]); err != io.EOF {
		return nil, errTenantBackup
	}
	s.archive = hex.EncodeToString(digest.Sum(nil))
	return s, nil
}

func (frames *tenantFrameBuffer) preflight(ctx context.Context, r io.ReadSeeker, aead cipher.AEAD, tenant, source, sourceSHA256 string) (*tenantStreamInfo, error) {
	if _, err := r.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	// Each frame is cleared by read, including on error. Reuse its storage
	// across both passes, keeping all decoded data and hash state independent.
	s, err := frames.readSnapshot(ctx, r, aead, tenant, source, nil, nil)
	if err != nil {
		return nil, err
	}
	if sourceSHA256 != "" && sourceSHA256 != s.archive {
		return nil, errTenantBackup
	}
	if _, err := r.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	return s, nil
}

// MigrateTenantBackup converts a complete in-memory BackupTenantDocuments
// archive into the same encrypted stream as WriteTenantSnapshot. Supply the
// trusted SHA-256 of the exact plaintext input, independently of its internal
// checksum. The caller owns raw and key and should clear them after use.
// This requires memory for the decoded archive. Discard partial output on
// error and verify a durable replacement before retiring the plaintext.
func MigrateTenantBackup(ctx context.Context, dst io.Writer, raw []byte, tenant, source string, key []byte, sourceSHA256 string) (TenantLogCursor, error) {
	var zero TenantLogCursor
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if dst == nil || !validPublicationDigest(sourceSHA256) {
		return zero, errTenantBackup
	}
	digest := sha256.Sum256(raw)
	if hex.EncodeToString(digest[:]) != sourceSHA256 {
		return zero, errTenantBackup
	}
	aead, err := tenantBackupCipher(key)
	if err != nil {
		return zero, err
	}
	archive, err := decodeTenantBackup(raw)
	if err != nil {
		return zero, err
	}
	s := archive.Snapshot
	defer s.clearRows()
	if s.TenantID != tenant || s.Source != source {
		return zero, errTenantBackup
	}
	keys, err := s.restoreKeys(ctx)
	if err != nil {
		return zero, err
	}
	out, err := newTenantSnapshotPageWriter(dst, aead, source, tenant, s.TenantColumn, s.Cursor)
	if err != nil {
		return zero, err
	}
	for _, k := range keys {
		if err := out.put(ctx, k, s.Rows[k]); err != nil {
			return zero, err
		}
	}
	return out.finish(ctx)
}

// RekeyTenantSnapshot authenticates an immutable snapshot against a trusted
// lowercase ciphertext SHA-256 before writing to a separate destination.
// It preserves the exact page data, frame boundaries and cursor. Discard
// partial output on error. Publish the new digest only after durable sync.
// Retain the old key for any old copies and outstanding restore attempts.
func RekeyTenantSnapshot(ctx context.Context, dst io.Writer, r io.ReadSeeker, tenant, source string, oldKey, newKey []byte, sourceSHA256 string) (TenantLogCursor, error) {
	var zero TenantLogCursor
	if dst == nil || r == nil || !tenantIdentifier.MatchString(source) || !validPublicationDigest(sourceSHA256) {
		return zero, errTenantBackup
	}
	oldCipher, err := tenantBackupCipher(oldKey)
	if err != nil {
		return zero, err
	}
	newCipher, err := tenantBackupCipher(newKey)
	if err != nil {
		return zero, err
	}
	if subtle.ConstantTimeCompare(oldKey, newKey) == 1 {
		return zero, errTenantBackup
	}
	var frames tenantFrameBuffer
	info, err := frames.preflight(ctx, r, oldCipher, tenant, source, sourceSHA256)
	if err != nil {
		return zero, err
	}
	digest := sha256.New()
	in := io.TeeReader(r, digest)
	header := make([]byte, len(info.header))
	if _, err := io.ReadFull(in, header); err != nil {
		return zero, err
	}
	if !bytes.Equal(header, info.header) {
		return zero, errTenantBackup
	}
	out, err := newTenantStreamWriter(dst, newCipher, source)
	if err != nil {
		return zero, err
	}
	// The preflight validated all logical records. Authenticate each frame
	// again without decoding its JSON. Withhold the terminal frame until
	// the second pass matches the complete retained ciphertext.
	for ordinal := uint64(0); ordinal <= info.terminal; ordinal++ {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		err := frames.withPlaintext(in, oldCipher, header, ordinal, maxStreamFrame, func(raw []byte) error {
			if ordinal == info.terminal {
				var extra [1]byte
				if _, err := io.ReadFull(in, extra[:]); err != io.EOF || hex.EncodeToString(digest.Sum(nil)) != sourceSHA256 {
					return errTenantBackup
				}
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			return out.frameBytes(raw, ordinal)
		})
		if err != nil {
			return zero, err
		}
	}
	return info.cursor, nil
}

// RestoreTenantSnapshot verifies a complete immutable encrypted file before
// the first destination request. Resume with the identical file. Keep the
// destination private until the caller verifies the returned row count.
func (c *AntflyClient) RestoreTenantSnapshot(ctx context.Context, r io.ReadSeeker, tenant, source, table string, key []byte) (int, error) {
	return c.restoreTenantSnapshot(ctx, r, tenant, source, table, key, "", nil)
}

// RestoreTenantSnapshotPinned also requires the lowercase SHA-256 hex digest
// of the entire encrypted snapshot from a trusted inventory. Every attempt,
// including resume, checks it before contacting the destination. Keep the
// input immutable and the destination private as for RestoreTenantSnapshot.
func (c *AntflyClient) RestoreTenantSnapshotPinned(ctx context.Context, r io.ReadSeeker, tenant, source, table string, key []byte, sourceSHA256 string) (int, error) {
	if !validPublicationDigest(sourceSHA256) {
		return 0, errTenantBackup
	}
	return c.restoreTenantSnapshot(ctx, r, tenant, source, table, key, sourceSHA256, nil)
}

// TenantRestoreAdmission identifies the authenticated input consumed by a
// completed restore. Marshal it as the restore callback result for the tenant
// recovery controller. The controller independently verifies cold reads.
type TenantRestoreAdmission struct {
	Members struct {
		Base    string `json:"base"`
		Segment string `json:"segment,omitempty"`
	} `json:"members"`
	EndAfter uint64 `json:"end_after"`
}

// RestoreTenantSnapshotWithAdmission requires the same immutable input and
// trusted SHA-256 pin as RestoreTenantSnapshotPinned. It returns the confirmed
// row count even on interruption. Only a complete second pass and matching
// destination checkpoint produce an admission. EndAfter is the source cursor,
// independent of the number of destination pages.
func (c *AntflyClient) RestoreTenantSnapshotWithAdmission(ctx context.Context, r io.ReadSeeker, tenant, source, table string, key []byte, sourceSHA256 string) (int, *TenantRestoreAdmission, error) {
	if !validPublicationDigest(sourceSHA256) {
		return 0, nil, errTenantBackup
	}
	var admission TenantRestoreAdmission
	rows, err := c.restoreTenantSnapshot(ctx, r, tenant, source, table, key, sourceSHA256, &admission)
	if err != nil {
		return rows, nil, err
	}
	return rows, &admission, nil
}

func (c *AntflyClient) restoreTenantSnapshot(ctx context.Context, r io.ReadSeeker, tenant, source, table string, key []byte, sourceSHA256 string, admission *TenantRestoreAdmission) (int, error) {
	if r == nil || !tenantIdentifier.MatchString(source) || !tenantIdentifier.MatchString(table) {
		return 0, errTenantBackup
	}
	aead, err := tenantBackupCipher(key)
	if err != nil {
		return 0, err
	}
	var frames tenantFrameBuffer
	s, err := frames.preflight(ctx, r, aead, tenant, source, sourceSHA256)
	if err != nil {
		return 0, err
	}
	base := tenantRestoreRequest{TenantID: tenant, TenantColumn: s.column, Total: s.rows, Archive: s.archive}
	progress, err := c.tenantRestoreStep(ctx, table, base, tenantRestoreProgress{})
	if err != nil {
		return 0, err
	}
	var last string
	var pages uint64
	confirmed := 0
	restored, err := frames.readSnapshot(ctx, r, aead, tenant, source, s.header, func(end int, page *TenantExportPage) error {
		// Each authenticated nonterminal frame commits as exactly one log
		// event, even when the export RPC was split into smaller frames.
		pages++
		defer func() { last = page.Next }()
		if end <= progress.Rows {
			if end == progress.Rows {
				if page.Next != progress.Last || pages != progress.Head {
					return errTenantDelivery
				}
				confirmed = end
			}
			return nil
		}
		if end-len(page.Rows) != progress.Rows || last != progress.Last {
			return errTenantDelivery
		}
		// Keep inserts scoped to this call so decoding the next frame
		// does not retain the previous page through the request.
		req := base
		req.Scope = progress.Scope
		req.After = &progress.Rows
		req.Inserts = page.Rows
		next, err := c.tenantRestoreStep(ctx, table, req, progress)
		if err != nil {
			return err
		}
		progress = next
		confirmed = progress.Rows
		return nil
	})
	if err != nil {
		return confirmed, err
	}
	if restored.archive != s.archive || progress.Rows != s.rows {
		return progress.Rows, errTenantDelivery
	}
	if admission != nil {
		admission.Members.Base = restored.archive
		admission.EndAfter = restored.cursor.After
	}
	return progress.Rows, nil
}
