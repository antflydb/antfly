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
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
)

// TenantIndexScope is supplied by the trusted owner of a complete source
// snapshot. TableID identifies the protected collection membership table.
type TenantIndexScope struct {
	TenantID   string `json:"tenant_id"`
	AudienceID string `json:"audience_id"`
	Collection string `json:"collection"`
	Generation uint64 `json:"generation"`
	TableID    uint64 `json:"table_id"`
	Dimensions int    `json:"dimensions"`
}

// TenantContribution is an independent evidence revision, including
// provenance. The input snapshot carries tombstones through replay.
type TenantContribution struct {
	TenantID   string         `json:"tenant_id"`
	AudienceID string         `json:"audience_id"`
	Collection string         `json:"collection"`
	Revision   uint64         `json:"revision"`
	Deleted    bool           `json:"deleted,omitempty"`
	Evidence   TenantEvidence `json:"evidence"`
}

// TenantIndexJob contains the complete history needed to reproduce a
// generation. Redirects and suppression belong to this scope alone.
type TenantIndexJob struct {
	authority *tenantAuthority
	// TenantPages stages immutable index data in the tenant's movable range.
	TenantPages bool `json:"tenant_pages,omitempty"`
	// ContributionACL creates a version 3 publication. Readers require
	// an explicit issuer-approved set of evidence revisions.
	ContributionACL bool                 `json:"contribution_acl,omitempty"`
	Scope           TenantIndexScope     `json:"scope"`
	Events          []TenantContribution `json:"events"`
	Redirects       map[string]string    `json:"redirects,omitempty"`
	Suppressed      []string             `json:"suppressed,omitempty"`
}

// TenantPublication goes in the credential grant after durable staging.
type TenantPublication struct {
	TenantPages bool   `json:"tenant_pages,omitempty"`
	TableID     uint64 `json:"table_id"`
	Collection  string `json:"collection"`
	Generation  uint64 `json:"generation"`
	Digest      string `json:"digest"`
}

// Keep staging and relocation on the same bounds as the serving reader.
// Version 1 carries the raw vector in each row. In later versions a
// directory can hold more rows because vectors live in separate blocks.
const (
	maxTenantInlineRows       = 256
	maxTenantDirectoryRows    = 2048
	maxTenantPublicationBytes = 24 << 20
)

type tenantManifest struct {
	Authority         *tenantLivePolicy `json:"authority,omitempty"`
	MembershipTableID uint64            `json:"membership_table_id,omitempty"`
	PageRows          []int             `json:"page_rows,omitempty"`
	LastIDs           []string          `json:"last_ids,omitempty"`
	Version           int               `json:"version"`
	TenantID          string            `json:"tenant_id"`
	AudienceID        string            `json:"audience_id"`
	Collection        string            `json:"collection"`
	Generation        uint64            `json:"generation"`
	Dimensions        int               `json:"dimensions"`
	Rows              int               `json:"rows"`
	Pages             []string          `json:"pages"`
}

func (m *tenantManifest) pageRowLimit() int {
	if m.Version == 1 {
		return maxTenantInlineRows
	}
	return maxTenantDirectoryRows
}

type bucketPosting struct {
	Bucket int   `json:"bucket"`
	Docs   []int `json:"docs"`
}
type termPosting struct {
	Term string `json:"term"`
	Docs []int  `json:"docs"`
}
type tenantVectorBlock struct {
	Digest string `json:"digest"`
	Rows   int    `json:"rows"`
}
type tenantIndexPage struct {
	Owners     []tenantLiveOwner   `json:"owners,omitempty"`
	Revisions  []uint64            `json:"revisions,omitempty"`
	Vectors    []tenantVectorBlock `json:"vectors,omitempty"`
	TenantID   string              `json:"tenant_id"`
	AudienceID string              `json:"audience_id"`
	Collection string              `json:"collection"`
	Generation uint64              `json:"generation"`
	Rows       [][5]string         `json:"rows"`
	Angular    []bucketPosting     `json:"angular"`
	Terms      []termPosting       `json:"terms"`
}

func (job *TenantIndexJob) resolve(ctx context.Context) ([]TenantEvidence, error) {
	s := job.Scope
	if !tenantKeyValid(s.TenantID) || !tenantKeyValid(s.AudienceID) || !tenantKeyValid(s.Collection) || s.Generation == 0 || s.TableID == 0 || s.Dimensions < 1 || s.Dimensions > 1024 {
		return nil, errors.New("invalid tenant index scope")
	}
	// Validate all inputs before grouping. An older or deleted event from
	// another audience is still a misrouted source snapshot.
	type revision struct {
		id  string
		rev uint64
	}
	seen := map[revision]int{}
	latest := map[string]TenantContribution{}
	for i, ev := range job.Events {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		id := ev.Evidence.ID
		if ev.TenantID != s.TenantID || ev.AudienceID != s.AudienceID || ev.Collection != s.Collection || !tenantKeyValid(id) || ev.Revision == 0 {
			return nil, fmt.Errorf("invalid evidence ownership at event %d", i)
		}
		k := revision{id, ev.Revision}
		if prev, ok := seen[k]; ok && !reflect.DeepEqual(job.Events[prev], ev) {
			return nil, errors.New("conflicting evidence replay")
		}
		seen[k] = i
		if latest[id].Revision < ev.Revision {
			latest[id] = ev
		}
	}
	blocked := map[string]bool{}
	for _, id := range job.Suppressed {
		if !tenantKeyValid(id) {
			return nil, errors.New("invalid suppression")
		}
		blocked[id] = true
	}
	canonical := func(id string) (string, error) {
		for depth := 0; depth <= 64; depth++ {
			if !tenantKeyValid(id) {
				return "", errors.New("invalid entity")
			}
			if blocked[id] {
				return "", nil
			}
			next, ok := job.Redirects[id]
			if !ok {
				return id, nil
			}
			id = next
		}
		return "", errors.New("cyclic or excessive entity redirects")
	}
	for id := range job.Redirects {
		if _, err := canonical(id); err != nil {
			return nil, err
		}
	}
	var active []TenantEvidence
	members := map[string]bool{}
	for _, ev := range latest {
		if ev.Deleted {
			continue
		}
		e := ev.Evidence
		if _, _, err := e.encodedFields(); err != nil || len(e.Embedding) != s.Dimensions {
			return nil, errors.New("invalid evidence record")
		}
		id, err := canonical(e.EntityID)
		if err != nil {
			return nil, err
		}
		if id == "" {
			continue
		}
		e.EntityID = id
		active = append(active, e)
		members[id] = true
	}
	if len(active) > 65536 {
		return nil, errors.New("tenant index row limit exceeded")
	}
	sort.Slice(active, func(i, j int) bool { return active[i].ID < active[j].ID })
	edges := 0
	for i, item := range active {
		targets := map[string]bool{}
		active[i].Neighbors = []string{}
		for _, target := range item.Neighbors {
			id, err := canonical(target)
			if err != nil {
				return nil, err
			}
			if !members[id] || targets[id] {
				continue
			}
			targets[id] = true
			active[i].Neighbors = append(active[i].Neighbors, id)
			edges++
		}
		sort.Strings(active[i].Neighbors)
		// A redirect can replace short IDs with longer canonical endpoints.
		// Enforce the same encoded adjacency limit after resolution.
		if links, err := json.Marshal(active[i].Neighbors); err != nil || len(links) > 32768 {
			return nil, errors.New("resolved neighbors exceed the reader limit")
		}
	}
	if edges > 262144 {
		return nil, errors.New("tenant index edge limit exceeded")
	}
	return active, nil
}

// Version 1 angular planes. Use the same 32-bit operations as tenant_index.zig.
func tenantBits(vector []float32) uint32 {
	var sums [32]float64
	for j, x := range vector {
		v := uint32(j+1) * 0x9e3779b9
		v = (v ^ (v >> 16)) * 0x85ebca6b
		v = (v ^ (v >> 13)) * 0xc2b2ae35
		v ^= v >> 16
		for i := range sums {
			if (v>>i)&1 != 0 {
				sums[i] += float64(x)
			} else {
				sums[i] -= float64(x)
			}
		}
	}
	var mask uint32
	for i, x := range sums {
		if x >= 0 {
			mask |= 1 << i
		}
	}
	return mask
}

func tenantPage(s TenantIndexScope, items []TenantEvidence) tenantIndexPage {
	page := tenantIndexPage{TenantID: s.TenantID, AudienceID: s.AudienceID, Collection: s.Collection, Generation: s.Generation, Terms: []termPosting{}}
	var buckets [1024][]int
	terms := map[string][]int{}
	for ordinal, e := range items {
		vector, _ := json.Marshal(e.Embedding)
		links, _ := json.Marshal(e.Neighbors)
		page.Rows = append(page.Rows, [5]string{e.ID, e.EntityID, e.Label, string(vector), string(links)})
		bits := tenantBits(e.Embedding)
		for i := 0; i < 4; i++ {
			slot := 256*i + int((bits>>(8*i))&255)
			buckets[slot] = append(buckets[slot], ordinal)
		}
		for _, word := range strings.FieldsFunc(e.Label, func(r rune) bool { return strings.ContainsRune(" \t\n\r.,!?;:/()[]{}\"", r) }) {
			term := strings.Map(func(r rune) rune {
				if r >= 'A' && r <= 'Z' {
					return r + 32
				}
				return r
			}, word)
			list := terms[term]
			if len(list) == 0 || list[len(list)-1] != ordinal {
				terms[term] = append(list, ordinal)
			}
		}
	}
	for i, list := range buckets {
		if len(list) > 0 {
			page.Angular = append(page.Angular, bucketPosting{i, list})
		}
	}
	for word, list := range terms {
		page.Terms = append(page.Terms, termPosting{word, list})
	}
	sort.Slice(page.Terms, func(i, j int) bool { return page.Terms[i].Term < page.Terms[j].Term })
	return page
}

// Use a signed 8-bit approximation only for pruning. Normalize the same
// decimal values as the server. Each coordinate differs by at most 1/254.
func tenantDirection(raw string) (string, error) {
	var v []float64
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		return "", err
	}
	var norm float64
	for _, x := range v {
		norm += x * x
	}
	norm = math.Sqrt(norm)
	if norm == 0 {
		return "", errors.New("zero direction")
	}
	codes := make([]byte, len(v))
	for i, x := range v {
		codes[i] = byte(128 + math.Round(127*x/norm))
	}
	return base64.StdEncoding.EncodeToString(codes), nil
}

// Directory pages retain the complete provenance and graph. Vector payloads
// are separate so a low-scoring block need not be read or decoded at all.
func (page *tenantIndexPage) splitVectors(scope TenantIndexScope, base int) ([][]byte, error) {
	var blocks [][]byte
	for start := 0; start < len(page.Rows); {
		end := start
		size := 8 << 10 // reserve space for scope, offset and envelope
		var raw []string
		for end < len(page.Rows) && end-start < 128 {
			row := &page.Rows[end]
			if size+len(row[3])+3 > maxTenantPageBytes {
				break
			}
			code, err := tenantDirection(row[3])
			if err != nil {
				return nil, err
			}
			size += len(row[3]) + 3
			raw = append(raw, row[3])
			row[3] = code
			end++
		}
		if end == start {
			return nil, errors.New("oversized vector")
		}
		body, err := json.Marshal(struct {
			Scope  TenantIndexScope `json:"scope"`
			Start  int              `json:"start"`
			Values []string         `json:"values"`
		}{scope, base + start, raw})
		if err != nil {
			return nil, err
		}
		digest := sha256.Sum256(body)
		page.Vectors = append(page.Vectors, tenantVectorBlock{hex.EncodeToString(digest[:]), len(raw)})
		blocks = append(blocks, body)
		start = end
	}
	return blocks, nil
}

type tenantPageWriter func(context.Context, string, string) error

func (job *TenantIndexJob) stage(ctx context.Context, write tenantPageWriter) (*TenantPublication, error) {
	return job.stageWithOrdinals(ctx, write, nil, nil)
}

func (job *TenantIndexJob) stageWithOrdinals(ctx context.Context, write tenantPageWriter, ordinals tenantOrdinals, flush func() error) (*TenantPublication, error) {
	rows, err := job.resolve(ctx)
	if err != nil {
		return nil, err
	}
	s := job.Scope
	manifest := tenantManifest{Version: 1, TenantID: s.TenantID, AudienceID: s.AudienceID, Collection: s.Collection, Generation: s.Generation, Dimensions: s.Dimensions, Rows: len(rows), Pages: []string{}}
	var revisions map[string]uint64
	if job.ContributionACL {
		manifest.Version = 3
		if live := job.authority; live != nil {
			if err := live.validate(rows); err != nil {
				return nil, err
			}
			manifest.Version = live.Policy.version()
			manifest.Authority = &live.Policy
		}
		manifest.MembershipTableID = s.TableID
		revisions = make(map[string]uint64, len(rows))
		for _, ev := range job.Events {
			id := ev.Evidence.ID
			revisions[id] = max(revisions[id], ev.Revision)
		}
	} else if len(rows) > maxTenantInlineRows {
		manifest.Version = 2
	}
	total := 0
	vectorBlocks := 0
	prefix, err := tenantPagePrefix(s.TenantID, job.TenantPages)
	if err != nil {
		return nil, err
	}
	put := func(b []byte) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if len(b) > maxTenantPageBytes {
			return "", errors.New("oversized tenant index page")
		}
		total += len(b)
		if total > maxTenantPublicationBytes {
			return "", errors.New("index exceeds publication budget")
		}
		hash := sha256.Sum256(b)
		key := hex.EncodeToString(hash[:])
		return key, write(ctx, prefix+key, string(b))
	}
	for len(rows) > 0 {
		if len(manifest.Pages) >= 512 {
			return nil, errors.New("too many index pages")
		}
		n := min(len(rows), manifest.pageRowLimit())
		for {
			dir := tenantPage(s, rows[:n])
			if job.ContributionACL {
				dir.Revisions = make([]uint64, n)
				for i, item := range rows[:n] {
					dir.Revisions[i] = revisions[item.ID]
					if job.authority != nil {
						dir.Owners = append(dir.Owners, job.authority.Owners[item.ID])
					}
					if ordinals != nil && job.authority != nil {
						ordinals[item.ID] = tenantOrdinal{position: manifest.Rows - len(rows) + i, revision: dir.Revisions[i], expires: job.authority.Owners[item.ID].Expires}
					}
				}
			}
			var vectors [][]byte
			if manifest.Version >= 2 {
				vectors, err = dir.splitVectors(s, manifest.Rows-len(rows))
				if err != nil {
					return nil, err
				}
			}
			page, err := json.Marshal(dir)
			if err != nil {
				return nil, err
			}
			if len(page) > maxTenantPageBytes {
				if n == 1 {
					return nil, errors.New("oversized evidence")
				}
				n /= 2
				continue
			}
			vectorBlocks += len(vectors)
			if vectorBlocks > 1024 {
				return nil, errors.New("too many vector blocks")
			}
			for _, block := range vectors {
				if _, err = put(block); err != nil {
					return nil, err
				}
			}
			digest, err := put(page)
			if err != nil {
				return nil, err
			}
			if job.ContributionACL {
				manifest.PageRows = append(manifest.PageRows, n)
				manifest.LastIDs = append(manifest.LastIDs, rows[n-1].ID)
			}
			manifest.Pages = append(manifest.Pages, digest)
			rows = rows[n:]
			break
		}
	}
	// A root must never become visible before all of its children
	// have been durably acknowledged and independently verified.
	if flush != nil {
		if err := flush(); err != nil {
			return nil, err
		}
	}
	root, err := json.Marshal(manifest)
	if err != nil {
		return nil, err
	}
	digest, err := put(root)
	if err != nil {
		return nil, err
	}
	return &TenantPublication{TableID: s.TableID, Collection: s.Collection, Generation: s.Generation, Digest: digest, TenantPages: job.TenantPages}, nil
}

// StageTenantIndex writes immutable pages first, then the manifest. Staging
// never edits a grant, including on replay, cancellation or partial failure.
func (c *AntflyClient) StageTenantIndex(ctx context.Context, job TenantIndexJob) (*TenantPublication, error) {
	return c.stageTenantIndex(ctx, &job, nil)
}

// Amortize the write barrier across immutable pages. Each object still
// receives a separate exact readback, including the final manifest.
func (c *AntflyClient) tenantPageBatch(ctx context.Context) (tenantPageWriter, func() error) {
	pending := map[string]string{}
	size := 0
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		if err := c.writeTenantPages(ctx, pending); err != nil {
			return err
		}
		clear(pending)
		size = 0
		return nil
	}
	enqueue := func(_ context.Context, key, data string) error {
		if size+len(data) > 1<<20 || len(pending) >= 64 {
			if err := flush(); err != nil {
				return err
			}
		}
		pending[key] = data
		size += len(data)
		return nil
	}
	return enqueue, flush
}

func (c *AntflyClient) stageTenantIndex(ctx context.Context, job *TenantIndexJob, ordinals tenantOrdinals) (*TenantPublication, error) {
	enqueue, flush := c.tenantPageBatch(ctx)
	ref, err := job.stageWithOrdinals(ctx, enqueue, ordinals, flush)
	if err != nil {
		return nil, err
	}
	if err = flush(); err != nil {
		return nil, err
	}
	return ref, nil
}

func (c *AntflyClient) writeTenantPage(ctx context.Context, key, payload string) error {
	return c.writeTenantPages(ctx, map[string]string{key: payload})
}
func (c *AntflyClient) writeTenantPages(ctx context.Context, pages map[string]string) error {
	inserts := make(map[string]any, len(pages))
	for key, payload := range pages {
		inserts[key] = map[string]string{"index_page": payload}
	}
	result, err := c.Batch(ctx, "tenant_grants", BatchRequest{Inserts: inserts, SyncLevel: SyncLevelWrite})
	if err != nil {
		return err
	}
	if result == nil || len(result.Failed) != 0 || result.Inserted != len(pages) || result.Status != "" && result.Status != "committed" {
		return errors.New("index write not confirmed")
	}
	// Batch permits empty success bodies. Verify exact stored bytes before
	// the worker acknowledges even an idempotent replay.
	for key, payload := range pages {
		stored, err := c.storedTenantPage(ctx, key)
		if err != nil {
			return err
		}
		if stored != payload {
			return errors.New("index write verification failed")
		}
	}
	return nil
}
