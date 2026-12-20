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
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"maps"
	"os"
	"slices"
)

type tenantDelta struct {
	Key string          `json:"key"`
	Doc json.RawMessage `json:"doc,omitempty"` // missing for a tombstone
}

// Only the current output and the two inputs of a merge need buffers.
// Idle runs retain the file and authenticated frame state alone.
const tenantRunBuffer = 32 << 10

type tenantRun struct {
	frames        tenantFrameBuffer
	reader        *bufio.Reader
	file          *os.File
	writer        tenantSegmentWriter
	count, offset uint64
	row           tenantDelta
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
	if err := r.writer.frame(row, r.count); err != nil {
		return err
	}
	r.count++
	return nil
}

// The count and a unique ephemeral key per run live only in memory.
// No scratch metadata or nonce is reused between runs.
func (r *tenantRun) next() error {
	r.row = tenantDelta{}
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
	if err := r.frames.read(r.reader, r.writer.aead, r.writer.header, r.offset, maxLogFrame, &r.row); err != nil {
		return err
	}
	r.offset++
	return nil
}

type tenantDeltas struct {
	dir     string
	pending map[string]json.RawMessage
	bytes   int
	runs    [64]*tenantRun
	open    map[*tenantRun]struct{}
}

func (d *tenantDeltas) create() (*tenantRun, error) {
	var key [32]byte
	rand.Read(key[:])
	cipher, err := tenantBackupCipher(key[:])
	if err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(d.dir, "tenant-delta-*")
	if err != nil {
		return nil, err
	}
	run := &tenantRun{file: f, writer: tenantSegmentWriter{w: bufio.NewWriterSize(f, tenantRunBuffer), aead: cipher, header: []byte("antfly/tenant/scratch/1")}}
	if d.open == nil {
		d.open = make(map[*tenantRun]struct{})
	}
	d.open[run] = struct{}{}
	return run, nil
}

func (d *tenantDeltas) remove(r *tenantRun) error {
	delete(d.open, r)
	err := r.file.Close()
	if e := os.Remove(r.file.Name()); e != nil {
		return e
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

func (d *tenantDeltas) merge(ctx context.Context, older, newer *tenantRun) (*tenantRun, error) {
	if newer == nil {
		return older, nil
	}
	out, err := d.create()
	if err != nil {
		return nil, err
	}
	if err := older.next(); err != nil {
		return nil, err
	}
	if err := newer.next(); err != nil {
		return nil, err
	}
	for older.row.Key != "" || newer.row.Key != "" {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		take := newer
		if newer.row.Key == "" || older.row.Key != "" && older.row.Key < newer.row.Key {
			take = older
		} else if older.row.Key == newer.row.Key {
			if err := older.next(); err != nil {
				return nil, err
			}
		}
		if err := out.put(take.row); err != nil {
			return nil, err
		}
		if err := take.next(); err != nil {
			return nil, err
		}
	}
	if err := out.seal(); err != nil {
		return nil, err
	}
	if err := d.remove(older); err != nil {
		return nil, err
	}
	if err := d.remove(newer); err != nil {
		return nil, err
	}
	return out, nil
}

func (d *tenantDeltas) add(ctx context.Context, e *TenantLogEntry) error {
	if d.pending == nil {
		d.pending = make(map[string]json.RawMessage)
	}
	for _, k := range e.Deletes {
		d.pending[k] = nil
		d.bytes += len(k)
	}
	for k, v := range e.Inserts {
		d.pending[k] = v
		d.bytes += len(k) + len(v)
	}
	if len(d.pending) >= 4096 || d.bytes >= 4<<20 {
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

func (d *tenantDeltas) finish(ctx context.Context) (*tenantRun, error) {
	if err := d.flush(ctx); err != nil {
		return nil, err
	}
	var result *tenantRun
	// The lowest occupied level holds the most recent changes.
	for _, run := range d.runs {
		if run == nil {
			continue
		}
		var err error
		result, err = d.merge(ctx, run, result)
		if err != nil {
			return nil, err
		}
	}
	if result == nil {
		return &tenantRun{}, nil
	}
	if err := result.next(); err != nil {
		return nil, err
	}
	return result, nil
}
