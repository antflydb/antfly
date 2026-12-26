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
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"strings"
	"time"

	jsonv2 "github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"
)

// The archive contains document data and a logical replication position,
// never credentials or physical storage. Its checksum detects accidental
// corruption. Keep the bytes and their provenance in trusted storage.
type tenantSnapshot struct {
	Version      int                        `json:"version"`
	TenantID     string                     `json:"tenant_id"`
	TenantColumn string                     `json:"tenant_column"`
	Source       string                     `json:"source"`
	Cursor       TenantLogCursor            `json:"cursor"`
	Rows         map[string]json.RawMessage `json:"rows"`
}

type tenantArchive struct {
	Snapshot tenantSnapshot `json:"snapshot"`
	Checksum string         `json:"sha256"`
}

var errTenantBackup = errors.New("invalid tenant backup")

func validArchiveKey(part TenantPartition, key string) bool {
	if len(key) > maxTenantDocumentKeyBytes || len(key) <= len(part.prefix) || !strings.HasPrefix(key, part.prefix) {
		return false
	}
	for _, ch := range key[len(part.prefix):] {
		if !(ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || ch == '-' || ch == '_') {
			return false
		}
	}

	return true
}

func validArchiveRows(part TenantPartition, s tenantSnapshot, rows map[string]json.RawMessage) bool {
	if len(rows) == 0 {
		return true
	}
	// Inspect every field name and the owner without copying the remaining
	// document values into a second map. Keep strict duplicate-name checks.
	var input bytes.Reader
	decoder := jsontext.NewDecoder(&input)
	for key, doc := range rows {
		if !validArchiveKey(part, key) {
			return false
		}
		input.Reset(doc)
		decoder.Reset(&input)
		if token, err := decoder.ReadToken(); err != nil || token.Kind() != '{' {
			return false
		}
		found := false
		for decoder.PeekKind() != '}' {
			field, err := decoder.ReadToken()
			if err != nil || field.Kind() != '"' {
				return false
			}
			name := field.String()
			if name == "" || strings.HasPrefix(name, "_") {
				return false
			}
			if name == s.TenantColumn {
				owner, err := decoder.ReadToken()
				if err != nil || owner.Kind() != '"' || owner.String() != s.TenantID {
					return false
				}
				found = true
			} else if decoder.SkipValue() != nil {
				return false
			}
		}
		if _, err := decoder.ReadToken(); err != nil || !found {
			return false
		}
		if _, err := decoder.ReadToken(); err != io.EOF {
			return false
		}
	}
	return true
}

func (s tenantSnapshot) checksum() (string, error) {
	if s.Version != 1 || !tenantIdentifier.MatchString(s.Source) || !tenantIdentifier.MatchString(s.TenantColumn) || s.Rows == nil || s.Cursor.Scope == "" {
		return "", errTenantBackup
	}
	part, err := NewTenantPartition(s.TenantID)
	if err != nil {
		return "", err
	}
	if !validArchiveRows(part, s, s.Rows) {
		return "", errTenantBackup
	}
	data, err := json.Marshal(s)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	clear(data)
	return hex.EncodeToString(sum[:]), nil
}

func (s tenantSnapshot) encode() ([]byte, error) {
	sum, err := s.checksum()
	if err != nil {
		return nil, err
	}
	return json.Marshal(tenantArchive{Snapshot: s, Checksum: sum})
}

// Clear owned decoded JSON buffers, never the caller's archive bytes.
func (s tenantSnapshot) clearRows() {
	for _, doc := range s.Rows {
		clear(doc)
	}
}

func decodeTenantBackup(raw []byte) (*tenantArchive, error) {
	var a tenantArchive
	if jsonv2.Unmarshal(raw, &a, jsonv2.RejectUnknownMembers(true)) != nil {
		a.Snapshot.clearRows()
		return nil, errTenantBackup
	}
	sum, err := a.Snapshot.checksum()
	if err != nil || sum != a.Checksum {
		a.Snapshot.clearRows()
		return nil, errTenantBackup
	}
	return &a, nil
}

// BackupTenantDocuments creates an in-memory archive of a complete
// tenant, rejecting filtered projections and changes during pagination.
// Publish the bytes only on success. For large streaming exports use
// ExportTenantDocuments instead.
func (c *AntflyClient) BackupTenantDocuments(ctx context.Context, table string, limit int) ([]byte, error) {
	var pos *TenantExportCursor
	s := tenantSnapshot{Version: 1, Source: table, Rows: make(map[string]json.RawMessage)}
	defer s.clearRows()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		page, err := c.ExportTenantPage(ctx, table, pos, limit)
		if err != nil {
			return nil, err
		}
		if !page.WholeTenant {
			return nil, errors.New("tenant backup requires full tenant visibility")
		}
		if pos == nil {
			s.TenantID, s.TenantColumn = page.TenantID, page.TenantColumn
			s.Cursor = TenantLogCursor{Scope: page.Scope, After: page.Head}
		} else if page.TenantID != s.TenantID || page.TenantColumn != s.TenantColumn {
			return nil, errTenantDelivery
		}
		if page.Next == "" {
			return s.encode()
		}
		for k, v := range page.Rows {
			s.Rows[k] = v
		}
		pos = &TenantExportCursor{Scope: page.Scope, Head: page.Head, After: page.Next}
	}
}

// AdvanceTenantBackup returns a replacement archive through the head observed
// by the first log read. On any error retain the original archive. Each log
// fragment requires a current raw history grant and native replicate access.
func (c *AntflyClient) AdvanceTenantBackup(ctx context.Context, raw []byte) ([]byte, error) {
	a, err := decodeTenantBackup(raw)
	if err != nil {
		return nil, err
	}
	defer a.Snapshot.clearRows()
	if err := c.streamTenantLog(ctx, a.Snapshot, nil, a.Snapshot.applyEntry); err != nil {
		return nil, err
	}
	return a.Snapshot.encode()
}

// A segment ends at the first observed head even when the source keeps writing.
func (c *AntflyClient) streamTenantLog(ctx context.Context, s tenantSnapshot, begin func(uint64) error, emit func(*TenantLogEntry) error) error {
	var head uint64
	var open tenantCommitIdentity
	for initial := true; initial || s.Cursor.After < head; initial = false {
		if err := ctx.Err(); err != nil {
			return err
		}
		page, err := c.ReadTenantLog(ctx, s.Source, &s.Cursor)
		if err != nil {
			return err
		}
		if initial {
			head = page.Head
			if begin != nil {
				if err := begin(head); err != nil {
					return err
				}
			}
		}
		if page.Entry == nil {
			if s.Cursor.After != head {
				return errTenantDelivery
			}
			break
		}
		if err := open.accept(page.Entry, head); err != nil {
			return err
		}
		if err := emit(page.Entry); err != nil {
			return err
		}
		s.Cursor.After = page.Cursor
	}
	if open.last != 0 {
		return errTenantDelivery
	}
	return nil
}

// validateTenantLog has already checked consecutive nonzero sequence
// numbers. A zero last position therefore means no open commit.
func (open *tenantCommitIdentity) accept(entry *TenantLogEntry, head uint64) error {
	if open.last == 0 {
		if entry.Sequence != entry.First || entry.Last > head {
			return errTenantDelivery
		}
		*open = entry.commitIdentity()
	} else if *open != entry.commitIdentity() {
		return errTenantDelivery
	}
	if entry.Sequence == entry.Last {
		*open = tenantCommitIdentity{}
	}
	return nil
}

func (s *tenantSnapshot) validateEntry(e *TenantLogEntry) error {
	part, err := NewTenantPartition(s.TenantID)
	if err != nil || !validArchiveRows(part, *s, e.Inserts) {
		return errTenantBackup
	}
	for _, k := range e.Deletes {
		if !validArchiveKey(part, k) {
			return errTenantBackup
		}
	}
	return nil
}

func (s *tenantSnapshot) applyEntry(e *TenantLogEntry) error {
	if err := s.validateEntry(e); err != nil {
		return err
	}
	for _, k := range e.Deletes {
		clear(s.Rows[k])
		delete(s.Rows, k)
	}
	for k, v := range e.Inserts {
		clear(s.Rows[k])
		s.Rows[k] = v
	}
	s.Cursor.After = e.Sequence
	return nil
}

type tenantRestoreRequest struct {
	TenantID     string                     `json:"tenant_id"`
	TenantColumn string                     `json:"tenant_column"`
	Archive      string                     `json:"archive"`
	Total        int                        `json:"total"`
	Scope        string                     `json:"scope,omitempty"`
	After        *int                       `json:"after,omitempty"`
	Inserts      map[string]json.RawMessage `json:"inserts,omitempty"`
}

type tenantRestoreProgress struct {
	Archive string `json:"archive"`
	Scope   string `json:"scope"`
	Rows    int    `json:"rows"`
	Total   int    `json:"total"`
	Last    string `json:"last"`
	Head    uint64 `json:"head"`
}

// A committed page advances the tenant stream by one event containing
// one to 128 rows. Validate the response before exposing the new count.
func (p tenantRestoreProgress) validFor(req tenantRestoreRequest, previous tenantRestoreProgress) bool {
	if p.Scope == "" || p.Archive != req.Archive || p.Total != req.Total || p.Rows < 0 || p.Rows > p.Total ||
		(p.Rows == 0) != (p.Last == "") {
		return false
	}
	minHead := (uint64(p.Rows) + maxSnapshotPageRows - 1) / maxSnapshotPageRows
	if p.Head < minHead || p.Head > uint64(p.Rows) {
		return false
	}
	if req.After == nil {
		return true
	}
	if p.Scope != previous.Scope || p.Rows != previous.Rows+len(req.Inserts) || p.Head != previous.Head+1 {
		return false
	}
	last := previous.Last
	for k := range req.Inserts {
		last = max(last, k)
	}
	return p.Last == last
}

// A tenant 503 may follow a durable commit. Send a page only once. A
// read-only checkpoint can lag the decision or itself be unavailable.
func (c *AntflyClient) tenantRestoreStep(ctx context.Context, table string, req tenantRestoreRequest, previous tenantRestoreProgress) (tenantRestoreProgress, error) {
	const command = "RESTORE TENANT DOCUMENTS"
	unresolved := ErrTenantOperationUnavailable
	if req.After != nil {
		var next tenantRestoreProgress
		err := c.tenantWork(ctx, table, command, "restore", req, &next)
		if err == nil {
			if !next.validFor(req, previous) {
				return previous, errTenantDelivery
			}
			return next, nil
		}
		if errors.Is(err, ErrTenantMutationOutcomeUnknown) {
			unresolved = ErrTenantMutationOutcomeUnknown
		} else if !errors.Is(err, ErrTenantOperationUnavailable) {
			return previous, err
		}
	}

	// Construct this separately so no probe can contain inserts, an
	// offset, or a write scope. Check each reply against the original
	// request, never against the latest observed response.
	probe := tenantRestoreRequest{TenantID: req.TenantID, TenantColumn: req.TenantColumn, Archive: req.Archive, Total: req.Total}
	for _, delay := range [...]time.Duration{0, 100 * time.Millisecond, 300 * time.Millisecond, 900 * time.Millisecond} {
		if delay != 0 {
			select {
			case <-ctx.Done():
				return previous, ctx.Err()
			case <-time.After(delay):
			}
		}
		if err := ctx.Err(); err != nil {
			return previous, err
		}
		var next tenantRestoreProgress
		err := c.tenantWork(ctx, table, command, "restore", probe, &next)
		if errors.Is(err, ErrTenantOperationUnavailable) {
			continue
		}
		if err != nil {
			return previous, err
		}
		if req.After != nil && next == previous {
			continue
		}
		if !next.validFor(req, previous) {
			return previous, errTenantDelivery
		}
		return next, nil
	}
	return previous, unresolved
}

// Both restore and migration must reject an oversized row before
// publishing a checkpoint or writing a stream header.
func (s tenantSnapshot) restoreKeys(ctx context.Context) ([]string, error) {
	keys := make([]string, 0, len(s.Rows))
	for key, v := range s.Rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if tenantRowUpperBound(key, v)+2 > maxSnapshotPageBytes {
			if _, err := tenantRowEncodedSize(key, v); err != nil {
				return nil, err
			}
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys, ctx.Err()
}

// RestoreTenantDocuments loads an archive into a pristine managed tenant
// destination. Keep that destination private through completion. Each page
// commits with its checkpoint. Retry with the same bytes after interruption.
func (c *AntflyClient) RestoreTenantDocuments(ctx context.Context, table string, raw []byte) (int, error) {
	a, err := decodeTenantBackup(raw)
	if err != nil {
		return 0, err
	}
	s := a.Snapshot
	defer s.clearRows()
	keys, err := s.restoreKeys(ctx)
	if err != nil {
		return 0, err
	}
	req := tenantRestoreRequest{TenantID: s.TenantID, TenantColumn: s.TenantColumn, Archive: a.Checksum, Total: len(keys)}
	var progress tenantRestoreProgress
	for {
		if err := ctx.Err(); err != nil {
			return progress.Rows, err
		}
		p, err := c.tenantRestoreStep(ctx, table, req, progress)
		if err != nil {
			return progress.Rows, err
		}
		if p.Rows > 0 && p.Last != keys[p.Rows-1] {
			return progress.Rows, errTenantDelivery
		}
		progress = p
		if p.Rows == p.Total {
			return p.Rows, nil
		}
		req.Scope = p.Scope
		req.After = &progress.Rows
		req.Inserts = make(map[string]json.RawMessage)
		var budget tenantPageBudget
		for _, key := range keys[p.Rows:] {
			v := s.Rows[key]
			ok, err := budget.add(req.Inserts, key, v)
			if err != nil {
				return progress.Rows, err
			}
			if !ok {
				break
			}
			req.Inserts[key] = v
		}
	}
}
