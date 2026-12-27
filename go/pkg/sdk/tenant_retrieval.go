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
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

// TenantGrant is an operator-owned record in default.public.tenant_grants.
// Bump Revision whenever the audience changes. Withdrawn removes individual
// evidence IDs from this principal's index before resolution or traversal.
type TenantGrant struct {
	// GrantEpoch must match the recovery epoch pinned in tenant_isolation.
	GrantEpoch uint64 `json:"grant_epoch,omitempty"`
	// Replicate authorizes an unfiltered local writer to sync and cut over
	// configured replicas. Only grant this to a dedicated migration worker.
	Replicate bool `json:"replicate,omitempty"`
	// Rekey authorizes online SQL identity conversion on enrolled relations.
	Rekey bool `json:"rekey,omitempty"`
	// ExportRows permits snapshot pages. RawChanges grants historical images
	// and tombstones, including deleted keys. WasmJobs permits pure transforms.
	ExportRows bool `json:"export_rows,omitempty"`
	RawChanges bool `json:"raw_changes,omitempty"`
	WasmJobs   bool `json:"wasm_jobs,omitempty"`
	// RestoreRows permits insert-only restoration on a new destination.
	RestoreRows bool `json:"restore_rows,omitempty"`
	// NativeJobs permits a caller-hosted transform with guarded publication.
	NativeJobs bool `json:"native_jobs,omitempty"`
	// Transforms restricts native jobs to named worker functions. With no
	// list the server accepts only the original unnamed callback protocol.
	Transforms       []string `json:"transforms,omitempty"`
	TenantTools      bool     `json:"tenant_tools,omitempty"`
	TenantToolWrites bool     `json:"tenant_tool_writes,omitempty"`
	GatewaySQLWrites bool     `json:"gateway_sql_writes,omitempty"`
	SQLTransactions  bool     `json:"sql_transactions,omitempty"`
	// Both fields are required for a contribution-scoped publication.
	AccessDigest  string             `json:"access_digest,omitempty"`
	AccessExpires int64              `json:"access_expires,omitempty"`
	Publication   *TenantPublication `json:"publication,omitempty"`
	Enabled       bool               `json:"enabled"`
	Revision      uint64             `json:"revision"`
	AudienceID    string             `json:"audience_id"`
	Withdrawn     []string           `json:"withdrawn,omitempty"`
}

// TenantGrantKey uses the authenticated credential principal, e.g.
// trusted:<issuer>:<subject>, basic:<username> or api-key:<key-id>.
func TenantGrantKey(tenantID, principal string) (string, error) {
	if !tenantKeyValid(tenantID) || principal == "" || !utf8.ValidString(principal) || strings.ContainsRune(principal, 0) {
		return "", errors.New("invalid tenant grant identity")
	}
	enc := base64.RawURLEncoding
	return "v1/" + enc.EncodeToString([]byte(tenantID)) + "/" + enc.EncodeToString([]byte(principal)), nil
}

func tenantKeyValid(key string) bool {
	return len(key) > 0 && len(key) <= 256 && utf8.ValidString(key) && !strings.ContainsRune(key, 0)
}

func tenantVectorValid(v []float32) bool {
	if len(v) == 0 || len(v) > 1024 {
		return false
	}
	nonzero := false
	for _, x := range v {
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return false
		}
		nonzero = nonzero || x != 0
	}
	return nonzero
}

// TenantEvidence is one independently retractable contribution. EntityID
// groups contributions inside an audience, never across audiences.
type TenantEvidence struct {
	ID        string    `json:"id"`
	EntityID  string    `json:"entity_id"`
	Label     string    `json:"label"`
	Embedding []float32 `json:"embedding"`
	Neighbors []string  `json:"neighbors"`
}

// EvidenceDocument returns a stable tenant-leading key and a document for
// trusted ingestion. Both identities must come from the source owner.
func (p TenantPartition) EvidenceDocument(audience string, e TenantEvidence) (string, map[string]any, error) {
	if p.prefix == "" || !tenantKeyValid(audience) {
		return "", nil, errors.New("invalid tenant evidence")
	}
	neighbors, embedding, err := e.encodedFields()
	if err != nil {
		return "", nil, err
	}
	key, err := p.Key(audience + "\x00" + e.ID)
	if err != nil {
		return "", nil, err
	}
	return key, map[string]any{"tenant_id": p.tenantID, "audience_id": audience, "evidence_id": e.ID, "entity_id": e.EntityID, "label": e.Label, "embedding": string(embedding), "neighbors": string(neighbors)}, nil
}

// Both document ingestion and index staging validate the wire fields.
// Only document ingestion needs a tenant-leading physical key.
func (e TenantEvidence) encodedFields() ([]byte, []byte, error) {
	var invalid = errors.New("invalid tenant evidence")
	if !tenantKeyValid(e.ID) || !tenantKeyValid(e.EntityID) || !utf8.ValidString(e.Label) || len(e.Label) > 4096 || !tenantVectorValid(e.Embedding) || len(e.Neighbors) > 128 {
		return nil, nil, invalid
	}
	for _, target := range e.Neighbors {
		if !tenantKeyValid(target) {
			return nil, nil, invalid
		}
	}
	if e.Neighbors == nil {
		e.Neighbors = []string{}
	}
	neighbors, err := json.Marshal(e.Neighbors)
	if err != nil || len(neighbors) > 32768 {
		return nil, nil, invalid
	}
	embedding, err := json.Marshal(e.Embedding)
	if err != nil || len(embedding) > 32768 {
		return nil, nil, invalid
	}
	return neighbors, embedding, nil
}

// TenantSearch has no caller-settable tenant or audience. With an anchor,
// results contain reachable entities only, excluding the anchor itself.
type TenantSearch struct {
	Vector   []float32 `json:"vector"`
	Text     string    `json:"text,omitempty"`
	K        int       `json:"k,omitempty"`
	Exact    bool      `json:"exact,omitempty"`
	Anchor   string    `json:"anchor,omitempty"`
	MaxDepth int       `json:"max_depth,omitempty"`
}
type TenantHit struct {
	Aliases  []string `json:"aliases,omitempty"`
	EntityID string   `json:"entity_id"`
	Label    string   `json:"label"`
	Score    float64  `json:"score"`
	Depth    int      `json:"depth"`
	Evidence []string `json:"evidence"`
}
type TenantResults struct {
	Hits       []TenantHit `json:"hits"`
	Eligible   int         `json:"eligible"`
	Candidates int         `json:"candidates"`
	Exact      bool        `json:"exact"`
}

func (c *AntflyClient) SearchTenant(ctx context.Context, table string, search TenantSearch) (*TenantResults, error) {
	return c.searchTenant(ctx, "SEARCH TENANT $1 ON $2", table, search)
}

// SearchTenantIndex reads the immutable collection selected by the live grant.
// table is the protected tenant and audience membership relation.
func (c *AntflyClient) SearchTenantIndex(ctx context.Context, table string, search TenantSearch) (*TenantResults, error) {
	return c.searchTenant(ctx, "SEARCH TENANT INDEX $1 ON $2", table, search)
}

func (c *AntflyClient) searchTenant(ctx context.Context, statement, table string, search TenantSearch) (*TenantResults, error) {
	if !tenantIdentifier.MatchString(table) || !tenantVectorValid(search.Vector) || !utf8.ValidString(search.Text) || len(search.Text) > 4096 || search.K < 0 || search.K > 100 || search.MaxDepth < 0 || search.MaxDepth > 8 || (search.Anchor == "") != (search.MaxDepth == 0) || (search.Anchor != "" && !tenantKeyValid(search.Anchor)) {
		return nil, errors.New("invalid scoped retrieval request")
	}
	opts, err := json.Marshal(search)
	if err != nil {
		return nil, err
	}
	name, err := json.Marshal(table)
	if err != nil {
		return nil, err
	}
	resp, err := c.ExecuteSQL(ctx, SQLRequest{Statement: statement, Parameters: []json.RawMessage{opts, name}})
	if err != nil {
		return nil, err
	}
	if len(resp.Rows) != 1 || len(resp.Rows[0]) != 1 || len(resp.Columns) != 1 || resp.Columns[0].Name != "retrieval" {
		return nil, errors.New("unexpected scoped retrieval response")
	}
	var payload string
	if err := json.Unmarshal(resp.Rows[0][0], &payload); err != nil {
		return nil, err
	}
	var result TenantResults
	if err := json.Unmarshal([]byte(payload), &result); err != nil {
		return nil, err
	}
	if result.Hits == nil || len(result.Hits) > result.Candidates || result.Candidates > result.Eligible {
		return nil, errors.New("inconsistent scoped retrieval response")
	}
	return &result, nil
}

// SearchTenantDocuments ranks the caller's authorized primary documents.
// The graph uses document keys and optional neighbors on each document.
func (c *AntflyClient) SearchTenantDocuments(ctx context.Context, table string, search TenantSearch) (*TenantResults, error) {
	return c.searchTenant(ctx, "SEARCH TENANT DOCUMENTS $1 ON $2", table, search)
}

func validateTenantIndexPage(table string, keys []string) error {
	if !tenantIdentifier.MatchString(table) || len(keys) < 1 || len(keys) > 128 {
		return errors.New("invalid tenant index page")
	}
	seen := make(map[string]bool, len(keys))
	for _, key := range keys {
		if len(key) == 0 || len(key) > maxTenantDocumentKeyBytes || seen[key] || !utf8.ValidString(key) {
			return errors.New("invalid tenant index key")
		}
		seen[key] = true
	}
	return nil
}

// IndexTenantDocuments backfills the tenant postings for one page of
// existing physical keys. Check the mutation outcome before continuing.
// A pending commit or a lost reply must be reconciled, never blindly replayed.
func (c *AntflyClient) IndexTenantDocuments(ctx context.Context, table string, keys []string) (SQLMutationOutcome, error) {
	if err := validateTenantIndexPage(table, keys); err != nil {
		return "", err
	}
	page, err := json.Marshal(struct {
		Keys []string `json:"keys"`
	}{keys})
	if err != nil {
		return "", err
	}
	name, _ := json.Marshal(table)
	req := SQLRequest{Statement: "INDEX TENANT DOCUMENTS $1 ON $2", Parameters: []json.RawMessage{page, name}}
	resp, err := c.client.ExecuteSQL(ctx, req)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
		_, err := parseSQLResponse(resp)
		return "", err
	}
	defer resp.Body.Close()
	body, overflow, err := readLimitedBody(resp.Body, 65536)
	var result SQLResponse
	invalid := errors.New("unconfirmed tenant index outcome, reconcile before continuing")
	if err != nil || overflow || json.Unmarshal(body, &result) != nil || result.CommandTag != "INDEX" || result.RowsAffected != int64(len(keys)) {
		return "", invalid
	}
	switch result.MutationOutcome {
	case "committed":
		if resp.StatusCode != http.StatusOK {
			return "", invalid
		}
	case "committed_pending", "committed_repair_required":
		if resp.StatusCode != http.StatusAccepted {
			return "", invalid
		}
	default:
		return "", invalid
	}
	return result.MutationOutcome, nil
}

// TenantChangePage holds invalidations from document batches. An
// Invalidate flag means the local view needs a full refresh. Keys are
// currently readable. Images requested by workers are from delivery time.
// Scope binds a job acknowledgment to one credential and grant incarnation.
type TenantChangePage struct {
	Scope  string `json:"scope,omitempty"`
	Cursor uint64 `json:"cursor"`
	Events []struct {
		Sequence   uint64                     `json:"sequence"`
		Keys       []string                   `json:"keys"`
		Invalidate bool                       `json:"invalidate"`
		Documents  map[string]json.RawMessage `json:"documents,omitempty"`
	} `json:"events"`
}

// PollTenantChanges with a nil cursor returns the head before an initial
// scan. A stale ring cursor returns a conflict and requires a new scan.
func (c *AntflyClient) PollTenantChanges(ctx context.Context, table string, after *uint64, limit int) (*TenantChangePage, error) {
	return c.tenantChanges(ctx, table, changePoll{After: after, Limit: limit})
}

// PollTenantImages adds the current visible primary images to a change
// page. Two changes to one key may have the same delivery-time image.
func (c *AntflyClient) PollTenantImages(ctx context.Context, table string, after uint64, limit int) (*TenantChangePage, error) {
	return c.tenantChanges(ctx, table, changePoll{After: &after, Limit: limit, Images: true})
}

type changeAck struct {
	From    uint64 `json:"from"`
	Through uint64 `json:"through"`
	Scope   string `json:"scope"`
}

type changePoll struct {
	After  *uint64    `json:"after,omitempty"`
	Limit  int        `json:"limit"`
	Images bool       `json:"images,omitempty"`
	Job    *uint8     `json:"job,omitempty"`
	Ack    *changeAck `json:"ack,omitempty"`
}

func (c *AntflyClient) tenantChanges(ctx context.Context, table string, poll changePoll) (*TenantChangePage, error) {
	after, limit := poll.After, poll.Limit
	if !tenantIdentifier.MatchString(table) || limit < 1 || limit > 32 || (poll.Job != nil && *poll.Job > 15) {
		return nil, errors.New("invalid tenant change request")
	}
	opts, err := json.Marshal(poll)
	if err != nil {
		return nil, err
	}
	name, _ := json.Marshal(table)
	resp, err := c.ExecuteSQL(ctx, SQLRequest{Statement: "POLL TENANT CHANGES $1 ON $2", Parameters: []json.RawMessage{opts, name}})
	if err != nil {
		return nil, err
	}
	invalid := errors.New("inconsistent tenant change page")
	if len(resp.Rows) != 1 || len(resp.Rows[0]) != 1 || len(resp.Columns) != 1 || resp.Columns[0].Name != "changes" {
		return nil, invalid
	}
	var payload string
	var page TenantChangePage
	if json.Unmarshal(resp.Rows[0][0], &payload) != nil || json.Unmarshal([]byte(payload), &page) != nil || page.Events == nil || len(page.Events) > limit {
		return nil, invalid
	}
	if poll.Job != nil {
		if len(page.Scope) != 64 || uint64(len(page.Events)) > page.Cursor {
			return nil, invalid
		}
		if poll.Ack != nil && (page.Scope != poll.Ack.Scope || page.Cursor != poll.Ack.Through || len(page.Events) != 0) {
			return nil, invalid
		}
		start := page.Cursor - uint64(len(page.Events))
		after = &start
	}
	if after == nil {
		if len(page.Events) > 0 {
			return nil, invalid
		}
	} else {
		seq := *after
		for _, ev := range page.Events {
			if ev.Sequence == 0 || ev.Sequence != seq+1 || ev.Keys == nil {
				return nil, invalid
			}
			if poll.Images {
				if ev.Documents == nil || len(ev.Documents) != len(ev.Keys) {
					return nil, invalid
				}
				for _, key := range ev.Keys {
					if _, ok := ev.Documents[key]; !ok {
						return nil, invalid
					}
				}
			}
			seq = ev.Sequence
		}
		if seq != page.Cursor {
			return nil, invalid
		}
	}
	return &page, nil
}

// ProcessTenantJob delivers at most one page, then conditionally acknowledges
// it. Use a dedicated credential and a stable slot (0-15) per consumer.
// Make handlers idempotent. A competing worker, cancellation, revocation or
// an ambiguous commit can cause a page to be processed more than once.
func (c *AntflyClient) ProcessTenantJob(ctx context.Context, table string, slot uint8, limit int, handle func(context.Context, TenantChangePage) error) (bool, error) {
	if handle == nil {
		return false, errors.New("missing tenant job handler")
	}
	poll := changePoll{Job: &slot, Limit: limit, Images: true}
	page, err := c.tenantChanges(ctx, table, poll)
	if err != nil || len(page.Events) == 0 {
		return false, err
	}
	poll.Ack = &changeAck{From: page.Cursor - uint64(len(page.Events)), Through: page.Cursor, Scope: page.Scope}
	if err := handle(ctx, *page); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	_, err = c.tenantChanges(ctx, table, poll)
	return err == nil, err
}

// RunTenantJob drains a durable consumer until cancellation or the first
// error. Supervise the worker outside Antfly. Each poll and acknowledgment
// independently authenticates against the current policy.
func (c *AntflyClient) RunTenantJob(ctx context.Context, table string, slot uint8, limit int, idle time.Duration, handle func(context.Context, TenantChangePage) error) error {
	if idle <= 0 {
		return errors.New("invalid tenant job interval")
	}
	for {
		advanced, err := c.ProcessTenantJob(ctx, table, slot, limit, handle)
		if err != nil {
			return err
		}
		if advanced {
			continue
		}
		timer := time.NewTimer(idle)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
