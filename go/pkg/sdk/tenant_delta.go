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

// A snapshot is sorted by key but log entries arrive in commit order.
// Keep a bounded map of the most recent changes, then spill sorted runs.
// Merge adjacent runs like a binary counter. Later entries always win,
// including tombstones. No tenant data or keys are written in plaintext.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"io"
	"maps"
	"os"
	"runtime"
	"slices"
)

type tenantDelta struct {
	Key string          `json:"key"`
	Doc json.RawMessage `json:"doc,omitempty"` // missing for a tombstone
}

// Only the current output and the two inputs of a merge need buffers.
// Idle runs retain the file and authenticated frame state alone.
const (
	tenantRunBuffer     = 32 << 10
	tenantDeltaMaxKeys  = 4096
	tenantDeltaMaxBytes = 4 << 20
)

type tenantRun struct {
	frames        tenantFrameBuffer
	reader        *bufio.Reader
	file          *os.File
	writer        tenantSegmentWriter
	count, offset uint64
	row           tenantDelta
	memory        []tenantDelta
	// Only intermediate merge inputs can reuse a document. The final
	// consumer may retain several rows while assembling an output page.
	mergeDoc *tenantFrameBuffer
}

func (r *tenantRun) seal() error {
	output, ok := r.writer.w.(*bufio.Writer)
	if !ok {
		return errTenantBackup
	}
	if err := output.Flush(); err != nil {
		return err
	}
	r.writer.w = nil
	r.writer.frames = nil
	return nil
}

func (r *tenantRun) put(row tenantDelta) error {
	// A scratch run has its own random-nonce AEAD key.
	if r.writer.w == nil || r.count >= (1<<32)-1 {
		return errTenantBackup
	}
	// Private scratch only. The segment reader already validated the JSON.
	// Store the key length, key and original document in a single encrypted
	// frame. An absent document denotes a tombstone. No JSON round trip is
	// needed at any merge level.
	if len(row.Key) == 0 || len(row.Key) > maxTenantDocumentKeyBytes || len(row.Doc) > maxLogFrame || (row.Doc != nil && len(row.Doc) == 0) {
		return errTenantBackup
	}
	size, err := tenantFrameSize(2+len(row.Key)+len(row.Doc), r.writer.aead.Overhead())
	if err != nil {
		return err
	}
	frame := r.writer.frames.reserve(4 + size)
	binary.BigEndian.PutUint32(frame, uint32(size))
	payload := binary.BigEndian.AppendUint16(frame[4:4], uint16(len(row.Key)))
	payload = append(payload, row.Key...)
	payload = append(payload, row.Doc...)
	// Seal in place. Only ciphertext reaches the buffered file writer.
	aad := binary.BigEndian.AppendUint64(r.writer.header, r.count)
	if err := r.writer.write(r.writer.aead.Seal(frame[:4], nil, payload, aad)); err != nil {
		return err
	}
	r.count++
	return nil
}

// The count and a unique ephemeral key per run live only in memory.
// No scratch metadata or nonce is reused between runs.
func (r *tenantRun) next() error {
	if r.mergeDoc != nil {
		clear(r.row.Doc)
	}
	r.row = tenantDelta{}
	if len(r.memory) != 0 {
		r.row = r.memory[0]
		r.memory[0] = tenantDelta{}
		r.memory = r.memory[1:]
		r.offset++
		return nil
	}
	if r.offset == r.count {
		return nil
	}
	if r.offset == 0 {
		if r.writer.w != nil {
			return errTenantBackup
		}
		if _, err := r.file.Seek(0, io.SeekStart); err != nil {
			return err
		}
		r.reader = bufio.NewReaderSize(r.file, tenantRunBuffer)
	}
	if err := r.frames.withPlaintext(r.reader, r.writer.aead, r.writer.header, r.offset, maxLogFrame, r.decodeRow); err != nil {
		return err
	}
	r.offset++
	return nil
}

func (r *tenantRun) decodeRow(payload []byte) error {
	if len(payload) < 2 {
		return errTenantBackup
	}
	n := int(binary.BigEndian.Uint16(payload))
	if n == 0 || n > maxTenantDocumentKeyBytes || n > len(payload)-2 {
		return errTenantBackup
	}
	r.row.Key = string(payload[2 : 2+n])
	if len(payload) > 2+n {
		doc := payload[2+n:]
		if r.mergeDoc != nil {
			r.row.Doc = r.mergeDoc.reserve(len(doc))
			copy(r.row.Doc, doc)
		} else {
			r.row.Doc = bytes.Clone(doc)
		}
	}
	return nil
}

type tenantDeltas struct {
	dir     string
	pending map[string]json.RawMessage
	bytes   int
	runs    [64]*tenantRun
	open    map[*tenantRun]struct{}
}

// On Unix the open descriptor keeps the file alive through the merge.
// Drop the name before writing so an interrupted restore cannot strand data.
// Other platforms remove the encrypted file after close.
func unlinkTenantScratch() bool {
	switch runtime.GOOS {
	case "aix", "android", "darwin", "dragonfly", "freebsd", "illumos", "ios", "linux", "netbsd", "openbsd", "solaris":
		return true
	}
	return false
}

func (d *tenantDeltas) create() (*tenantRun, error) {
	var key [32]byte
	rand.Read(key[:])
	defer clear(key[:])
	cipher, err := tenantBackupCipher(key[:])
	if err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(d.dir, "tenant-delta-*")
	if err != nil {
		return nil, err
	}
	if unlinkTenantScratch() {
		if err := os.Remove(f.Name()); err != nil {
			f.Close()
			return nil, err
		}
	}
	const domain = "antfly/tenant/scratch/1"
	// Reserve the ordinal suffix once. Each run has a single reader or writer.
	header := append(make([]byte, 0, len(domain)+8), domain...)
	run := &tenantRun{file: f, writer: tenantSegmentWriter{w: bufio.NewWriterSize(f, tenantRunBuffer), aead: cipher, header: header}}
	if d.open == nil {
		d.open = make(map[*tenantRun]struct{})
	}
	d.open[run] = struct{}{}
	return run, nil
}

func (d *tenantDeltas) remove(r *tenantRun) error {
	delete(d.open, r)
	f := r.file
	// Release the cipher, decrypted row and buffers even when a merge
	// fails and another level still references the run.
	if r.mergeDoc != nil {
		clear(r.row.Doc)
	}
	*r = tenantRun{}
	err := f.Close()
	if !unlinkTenantScratch() {
		if e := os.Remove(f.Name()); e != nil {
			return e
		}
	}
	return err
}

func (d *tenantDeltas) close() error {
	var first error
	for run := range d.open {
		if err := d.remove(run); first == nil {
			first = err
		}
	}
	return first
}

// A cursor merges at most two sorted inputs. Advance both when they
// contain the same key, returning only the newer value or tombstone.
// No input advances until the consumer has finished with the current row.
type tenantDeltaCursor struct {
	older, newer *tenantRun
	row          tenantDelta
}

func (c *tenantDeltaCursor) next() error {
	for _, run := range [2]*tenantRun{c.older, c.newer} {
		if run != nil && run.row.Key == c.row.Key {
			if err := run.next(); err != nil {
				return err
			}
		}
	}
	c.row = tenantDelta{}
	if c.newer != nil {
		c.row = c.newer.row
	}
	if c.older != nil && c.older.row.Key != "" && (c.row.Key == "" || c.older.row.Key < c.row.Key) {
		c.row = c.older.row
	}
	return nil
}

func (d *tenantDeltas) merge(ctx context.Context, older, newer *tenantRun) (*tenantRun, error) {
	if newer == nil {
		return older, nil
	}
	out, err := d.create()
	if err != nil {
		return nil, err
	}
	older.mergeDoc = new(tenantFrameBuffer)
	if newer.file != nil {
		newer.mergeDoc = new(tenantFrameBuffer)
	}
	cursor := tenantDeltaCursor{older: older, newer: newer}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := cursor.next(); err != nil {
			return nil, err
		}
		if cursor.row.Key == "" {
			break
		}
		if err := out.put(cursor.row); err != nil {
			return nil, err
		}
	}
	if err := out.seal(); err != nil {
		return nil, err
	}
	if err := d.remove(older); err != nil {
		return nil, err
	}
	if newer.file != nil {
		if err := d.remove(newer); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (d *tenantDeltas) add(ctx context.Context, e *TenantLogEntry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d.pending == nil {
		d.pending = make(map[string]json.RawMessage)
	}
	for _, k := range e.Deletes {
		if err := d.replace(ctx, k, nil); err != nil {
			return err
		}
	}
	for k, v := range e.Inserts {
		if err := d.replace(ctx, k, v); err != nil {
			return err
		}
	}
	return nil
}

// Charge only the newest value of each key. Flush at a row boundary so a
// wide log fragment cannot add an entire extra page to the pending budget.
func (d *tenantDeltas) replace(ctx context.Context, key string, doc json.RawMessage) error {
	prior, exists := d.pending[key]
	if !exists {
		d.bytes += len(key)
	}
	d.bytes += len(doc) - len(prior)
	d.pending[key] = doc
	if len(d.pending) >= tenantDeltaMaxKeys || d.bytes >= tenantDeltaMaxBytes {
		return d.flush(ctx)
	}
	return nil
}

func (d *tenantDeltas) flush(ctx context.Context) error {
	if len(d.pending) == 0 {
		return nil
	}
	run, err := d.create()
	if err != nil {
		return err
	}
	for _, k := range slices.Sorted(maps.Keys(d.pending)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := run.put(tenantDelta{k, d.pending[k]}); err != nil {
			return err
		}
	}
	if err := run.seal(); err != nil {
		return err
	}
	clear(d.pending)
	d.bytes = 0
	for i, old := range d.runs {
		if old == nil {
			d.runs[i] = run
			return nil
		}
		run, err = d.merge(ctx, old, run)
		if err != nil {
			return err
		}
		d.runs[i] = nil
	}
	return errTenantBackup
}

func (d *tenantDeltas) finish(ctx context.Context) (*tenantDeltaCursor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The bounded in-memory tail is newer than every spill. Transfer
	// ownership without writing or re-encrypting these documents.
	result := &tenantDeltaCursor{}
	if len(d.pending) != 0 {
		rows := make([]tenantDelta, 0, len(d.pending))
		for _, key := range slices.Sorted(maps.Keys(d.pending)) {
			rows = append(rows, tenantDelta{key, d.pending[key]})
		}
		result.newer = &tenantRun{count: uint64(len(rows)), memory: rows}
		d.pending = nil
		d.bytes = 0
	}
	// Fold from newest to oldest. Stream the largest (oldest) run
	// directly into the base replay instead of materializing a final file.
	remaining := len(d.open)
	for level, run := range d.runs {
		if run == nil {
			continue
		}
		d.runs[level] = nil
		remaining--
		if remaining == 0 {
			result.older = run
			break
		}
		var err error
		result.newer, err = d.merge(ctx, run, result.newer)
		if err != nil {
			return nil, err
		}
	}
	if err := result.next(); err != nil {
		return nil, err
	}
	return result, nil
}
