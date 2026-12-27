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
	"encoding/json"
	"errors"
	"sort"
	"time"
)

// TenantLogCursor is a position in the active tenant grant and policy
// generation. Keep the cursor with its table and the receiving data.
type TenantLogCursor struct {
	Scope string `json:"scope"`
	After uint64 `json:"after"`
}

// TenantExportCursor resumes the same snapshot after a physical key.
type TenantExportCursor struct {
	Scope string `json:"scope"`
	Head  uint64 `json:"head"`
	After string `json:"after"`
}

// TenantExportPage maps tenant-prefixed keys to document images.
// Only an empty page with Next == "" ends a scan.
type TenantExportPage struct {
	TenantID     string                     `json:"tenant_id"`
	TenantColumn string                     `json:"tenant_column"`
	WholeTenant  bool                       `json:"whole_tenant"`
	Scope        string                     `json:"scope"`
	Head         uint64                     `json:"head"`
	Rows         map[string]json.RawMessage `json:"rows"`
	Next         string                     `json:"next"`
}

var errTenantDelivery = errors.New("inconsistent tenant delivery result")

// ExportTenantPage starts a snapshot with nil, or continues a previous one.
// A concurrent write can invalidate the entire export. Discard partial
// output on any error and start again from a new snapshot.
func (c *AntflyClient) ExportTenantPage(ctx context.Context, table string, after *TenantExportCursor, limit int) (*TenantExportPage, error) {
	if limit < 1 || limit > 128 {
		return nil, errors.New("invalid tenant export page size")
	}
	params := map[string]any{"limit": limit}
	if after != nil {
		if after.Scope == "" || after.After == "" {
			return nil, errors.New("invalid tenant export cursor")
		}
		params["scope"] = after.Scope
		params["head"] = after.Head
		params["after"] = after.After
	}
	var page TenantExportPage
	if err := c.tenantWork(ctx, table, "EXPORT TENANT DOCUMENTS", "export", params, &page); err != nil {
		return nil, err
	}
	if page.Scope == "" || page.Rows == nil || len(page.Rows) > limit || after != nil && (page.Scope != after.Scope || page.Head != after.Head) {
		return nil, errTenantDelivery
	}
	last := ""
	for key, doc := range page.Rows {
		if key == "" || after != nil && key <= after.After || len(doc) == 0 || doc[0] != '{' {
			return nil, errTenantDelivery
		}
		last = max(last, key)
	}
	if page.Next != last {
		return nil, errTenantDelivery
	}
	return &page, nil
}

// ExportTenantDocuments calls emit in physical key order. Stage the output
// privately until this returns successfully. The returned position can seed
// ReadTenantLog for a fully visible replication principal.
func (c *AntflyClient) ExportTenantDocuments(ctx context.Context, table string, limit int, emit func(string, json.RawMessage) error) (TenantLogCursor, error) {
	if emit == nil {
		return TenantLogCursor{}, errors.New("missing tenant export callback")
	}
	var cursor *TenantExportCursor
	for {
		if err := ctx.Err(); err != nil {
			return TenantLogCursor{}, err
		}
		page, err := c.ExportTenantPage(ctx, table, cursor, limit)
		if err != nil {
			return TenantLogCursor{}, err
		}
		if page.Next == "" {
			return TenantLogCursor{Scope: page.Scope, After: page.Head}, nil
		}
		keys := make([]string, 0, len(page.Rows))
		for k := range page.Rows {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if err := ctx.Err(); err != nil {
				return TenantLogCursor{}, err
			}
			if err := emit(k, page.Rows[k]); err != nil {
				return TenantLogCursor{}, err
			}
		}
		cursor = &TenantExportCursor{Scope: page.Scope, Head: page.Head, After: page.Next}
	}
}

// TenantLogEntry is one part of a committed document mutation. Stage
// First through Last together, including empty index maintenance entries.
type TenantLogEntry struct {
	Sequence   uint64                     `json:"sequence"`
	First      uint64                     `json:"first"`
	Last       uint64                     `json:"last"`
	Inserts    map[string]json.RawMessage `json:"inserts"`
	Deletes    []string                   `json:"deletes"`
	Generation uint64                     `json:"generation"`
	Epoch      uint64                     `json:"epoch"`
	Schema     uint32                     `json:"schema"`
}

type TenantLogPage struct {
	Scope         string          `json:"scope"`
	Cursor        uint64          `json:"cursor"`
	Head          uint64          `json:"head"`
	AvailableFrom uint64          `json:"available_from"`
	Entry         *TenantLogEntry `json:"entry"`
}

// ReadTenantLog returns a committed after-image or tombstone page, or the
// current head without history when after is nil. This requires raw_changes
// and replicate permission. The returned data may include deleted records.
func (c *AntflyClient) ReadTenantLog(ctx context.Context, table string, after *TenantLogCursor) (*TenantLogPage, error) {
	var query any = struct{}{}
	if after != nil {
		if after.Scope == "" {
			return nil, errors.New("invalid tenant log cursor")
		}
		query = after
	}
	var page TenantLogPage
	if err := c.tenantWork(ctx, table, "READ TENANT LOG", "tenant_log", query, &page); err != nil {
		return nil, err
	}
	return validateTenantLog(&page, after)
}

func validateTenantLog(page *TenantLogPage, after *TenantLogCursor) (*TenantLogPage, error) {
	if page.Scope == "" || page.AvailableFrom == 0 || page.Cursor > page.Head || page.AvailableFrom-1 > page.Cursor || after != nil && page.Scope != after.Scope {
		return nil, errTenantDelivery
	}
	if e := page.Entry; e != nil {
		if after == nil || e.Sequence == 0 || e.Sequence-1 != after.After || page.Cursor != e.Sequence || e.First < page.AvailableFrom || e.First > e.Sequence || e.Last < e.Sequence || e.Last > page.Head || e.Last-e.First >= 32 || e.Inserts == nil || len(e.Inserts)+len(e.Deletes) > 128 {
			return nil, errTenantDelivery
		}
		seen := make(map[string]bool, len(e.Deletes))
		for _, k := range e.Deletes {
			if k == "" || seen[k] || e.Inserts[k] != nil {
				return nil, errTenantDelivery
			}
			seen[k] = true
		}
		for k, v := range e.Inserts {
			if k == "" || len(v) == 0 || v[0] != '{' {
				return nil, errTenantDelivery
			}
		}
	} else if page.Cursor != page.Head || after != nil && after.After != page.Head {
		return nil, errTenantDelivery
	}
	return page, nil
}

// Only the commit identity spans pages during backup and offline replay.
// Keeping a pointer to the first entry would also keep its documents alive
// while decoding every subsequent fragment.
type tenantCommitIdentity struct {
	first, last, generation, epoch uint64
	schema                         uint32
}

func (entry *TenantLogEntry) commitIdentity() tenantCommitIdentity {
	return tenantCommitIdentity{entry.First, entry.Last, entry.Generation, entry.Epoch, entry.Schema}
}

// FollowTenantLog groups fragments into one callback per commit. Persist
// the supplied checkpoint atomically with the received changes before returning
// nil. Resume with the last persisted checkpoint after a delivery error.
func (c *AntflyClient) FollowTenantLog(ctx context.Context, table string, cursor TenantLogCursor, idle time.Duration, apply func(TenantLogCursor, []TenantLogEntry) error) error {
	if idle <= 0 || apply == nil {
		return errors.New("invalid tenant log consumer")
	}
	var pending []TenantLogEntry
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		p, err := c.ReadTenantLog(ctx, table, &cursor)
		if err != nil {
			return err
		}
		entry := p.Entry
		if entry == nil {
			if len(pending) != 0 {
				return errTenantDelivery
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(idle):
			}
			continue
		}
		if len(pending) == 0 && entry.First != entry.Sequence || len(pending) != 0 && pending[0].commitIdentity() != entry.commitIdentity() {
			return errTenantDelivery
		}
		pending = append(pending, *entry)
		cursor.After = p.Cursor
		if entry.Last == entry.Sequence {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := apply(cursor, pending); err != nil {
				return err
			}
			pending = nil
		}
	}
}
