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
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"

	jsonv2 "github.com/go-json-experiment/json"
)

const snapshotDomain = "antfly/tenant/snapshot/1"
const segmentDomain = "antfly/tenant/segment/1/"
const maxLogFrame = 32 << 20

func tenantBackupCipher(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, errors.New("expected a dedicated 32-byte tenant backup key")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

// SealTenantBackup encrypts and authenticates a complete snapshot with a
// dedicated, random 32-byte key. Store keys separately from archives and
// rotate before 2^32 messages (including every segment frame) per key.
func SealTenantBackup(raw, key []byte) ([]byte, error) {
	aead, err := tenantBackupCipher(key)
	if err != nil {
		return nil, err
	}
	a, err := decodeTenantBackup(raw)
	if err != nil {
		return nil, err
	}
	a.Snapshot.clearRows()
	return aead.Seal(nil, nil, raw, []byte(snapshotDomain)), nil
}

// OpenTenantBackup authenticates a snapshot and checks its intended owner and
// source. Track the expected checkpoint independently to prevent rollback.
func OpenTenantBackup(sealed, key []byte, tenant, source string) ([]byte, error) {
	aead, err := tenantBackupCipher(key)
	if err != nil {
		return nil, err
	}
	raw, err := aead.Open(nil, nil, sealed, []byte(snapshotDomain))
	if err != nil {
		return nil, errTenantBackup
	}
	a, err := decodeTenantBackup(raw)
	if err != nil {
		clear(raw)
		return nil, errTenantBackup
	}
	a.Snapshot.clearRows()
	if a.Snapshot.TenantID != tenant || a.Snapshot.Source != source {
		clear(raw)
		return nil, errTenantBackup
	}
	return raw, nil
}

// A fixed-size encrypted head binds the segment to the exact base snapshot.
// Each length-prefixed encrypted JSON fragment authenticates that header
// (including its random nonce) and its ordinal. Reject trailing bytes.
type tenantSegmentWriter struct {
	frames   tenantFrameBuffer
	w        io.Writer
	aead     cipher.AEAD
	checksum string
	header   []byte
}

func (s *tenantSegmentWriter) write(data []byte) error {
	n, err := s.w.Write(data)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}

func (s *tenantSegmentWriter) begin(head uint64) error {
	s.header = s.aead.Seal(nil, nil, binary.BigEndian.AppendUint64(nil, head), []byte(segmentDomain+s.checksum))
	return s.write(s.header)
}

func (s *tenantSegmentWriter) entry(e *TenantLogEntry) error {
	return s.frame(e, e.Sequence)
}

// The frame length covers the encrypted payload, excluding its length prefix.
func tenantFrameSize(payload, overhead int) (int, error) {
	if overhead < 0 || overhead > maxLogFrame || payload < 0 || payload > maxLogFrame-overhead {
		return 0, errTenantBackup
	}
	return payload + overhead, nil
}

func (s *tenantSegmentWriter) frame(value any, ordinal uint64) error {
	// Encode into the previous frame's storage. Leave the length prefix
	// ahead of the JSON so Seal can replace the payload in place.
	out := bytes.NewBuffer(s.frames[:0])
	out.WriteString("\x00\x00\x00\x00")
	err := json.NewEncoder(out).Encode(value)
	if out.Cap() != cap(s.frames) {
		// A growing encoder can leave a partial value in the old buffer.
		clear(s.frames)
	}
	if err != nil {
		clear(out.Bytes())
		return err
	}
	// Encode appends a newline. Keep the exact Marshal wire representation.
	raw := out.Bytes()[4 : out.Len()-1]
	defer clear(raw)
	return s.frameBytes(raw, ordinal)
}

// raw is either the encoder's in-place payload or disjoint borrowed
// plaintext from a frame authenticated under the previous key.
func (s *tenantSegmentWriter) frameBytes(raw []byte, ordinal uint64) error {
	size, err := tenantFrameSize(len(raw), s.aead.Overhead())
	if err != nil {
		return err
	}
	// If encoding outgrew the previous frame, reserve provides disjoint
	// storage. Otherwise the input and output start at exactly offset four.
	prefix := s.frames.reserve(4 + size)[:4]
	binary.BigEndian.PutUint32(prefix, uint32(size))
	return s.write(s.aead.Seal(prefix, nil, raw, binary.BigEndian.AppendUint64(s.header, ordinal)))
}

// WriteTenantLogSegment streams an encrypted logical increment from a decoded
// backup through one committed head. Discard the output on error. Publish it
// only after the writer has been durably flushed and closed.
func (c *AntflyClient) WriteTenantLogSegment(ctx context.Context, w io.Writer, raw, key []byte) error {
	if w == nil {
		return errTenantBackup
	}
	aead, err := tenantBackupCipher(key)
	if err != nil {
		return err
	}
	a, err := decodeTenantBackup(raw)
	if err != nil {
		return err
	}
	defer a.Snapshot.clearRows()
	s := tenantSegmentWriter{w: w, aead: aead, checksum: a.Checksum}
	return c.streamTenantLog(ctx, a.Snapshot, s.begin, s.entry)
}

// ApplyTenantLogSegment builds a new decoded backup offline. No partial
// result is released. This needs memory for the snapshot and one log frame.
func ApplyTenantLogSegment(ctx context.Context, r io.Reader, raw, key []byte) ([]byte, error) {
	if r == nil {
		return nil, errTenantBackup
	}
	aead, err := tenantBackupCipher(key)
	if err != nil {
		return nil, err
	}
	a, err := decodeTenantBackup(raw)
	if err != nil {
		return nil, err
	}
	defer a.Snapshot.clearRows()
	if err := replayTenantSegment(ctx, r, aead, a.Checksum, a.Snapshot.Cursor, a.Snapshot.applyEntry); err != nil {
		return nil, err
	}
	return a.Snapshot.encode()
}

// A caller must stage all effects privately until the entire segment has
// been verified, including the last commit boundary and end of input.
func replayTenantSegment(ctx context.Context, r io.Reader, aead cipher.AEAD, checksum string, cursor TenantLogCursor, emit func(*TenantLogEntry) error) error {
	header := make([]byte, 8+aead.Overhead())
	if _, err := io.ReadFull(r, header); err != nil {
		return err
	}
	token, err := aead.Open(nil, nil, header, []byte(segmentDomain+checksum))
	if err != nil {
		return errTenantBackup
	}
	head := binary.BigEndian.Uint64(token)
	if head < cursor.After {
		return errTenantBackup
	}
	var first *TenantLogEntry
	var frames tenantFrameBuffer
	for cursor.After < head {
		if err := ctx.Err(); err != nil {
			return err
		}
		position := cursor.After + 1
		var e TenantLogEntry
		if err := frames.read(r, aead, header, position, maxLogFrame, &e); err != nil {
			return err
		}
		page := TenantLogPage{Scope: cursor.Scope, AvailableFrom: 1, Head: head, Cursor: position, Entry: &e}
		if _, err := validateTenantLog(&page, &cursor); err != nil {
			return err
		}
		first, err = checkTenantFragment(first, &e, head)
		if err != nil {
			return err
		}
		if err := emit(&e); err != nil {
			return err
		}
		cursor.After = position
	}
	var extra [1]byte
	if _, err := io.ReadFull(r, extra[:]); err != io.EOF || first != nil {
		return errTenantBackup
	}
	return ctx.Err()
}

// Each sequential reader or writer owns its ciphertext buffer. Reuse up to one
// snapshot frame, without retaining large log records for the entire replay.
type tenantFrameBuffer []byte

func (buf *tenantFrameBuffer) reserve(size int) []byte {
	if size > maxStreamFrame {
		return make([]byte, size)
	}
	if cap(*buf) < size {
		*buf = make([]byte, min(maxStreamFrame, max(size, cap(*buf)*2)))
	}
	return (*buf)[:size]
}

func (buf *tenantFrameBuffer) read(r io.Reader, aead cipher.AEAD, header []byte, position uint64, limit uint32, value any) error {
	return buf.withPlaintext(r, aead, header, position, limit, func(b []byte) error {
		if err := jsonv2.Unmarshal(b, value, jsonv2.RejectUnknownMembers(true)); err != nil {
			return errTenantBackup
		}
		return nil
	})
}

// consume must copy any retained bytes. The decrypted frame is cleared even
// on a failed decode, including when the record exceeds the reuse limit.
func (buf *tenantFrameBuffer) withPlaintext(r io.Reader, aead cipher.AEAD, header []byte, position uint64, limit uint32, consume func([]byte) error) error {
	var size uint32
	if err := binary.Read(r, binary.BigEndian, &size); err != nil {
		return err
	}
	if size > limit || int(size) <= aead.Overhead() {
		return errTenantBackup
	}
	frame := buf.reserve(int(size))
	defer clear(frame)
	if _, err := io.ReadFull(r, frame); err != nil {
		return err
	}

	b, err := aead.Open(frame[:0], nil, frame, binary.BigEndian.AppendUint64(header, position))
	if err != nil {
		return errTenantBackup
	}

	return consume(b)
}
