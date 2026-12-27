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
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"

	jsonv2 "github.com/go-json-experiment/json"
)

// Source-backed projections provide a second, independently checked
// authority. The job stream cannot choose privileged lookup targets.
type tenantLivePolicy struct {
	Curated         bool   `json:"curated,omitempty"`
	SimilarityMilli uint16 `json:"similarity_milli,omitempty"`
	NameWeightMilli uint16 `json:"name_weight_milli,omitempty"`
	ScoreProgram    string `json:"score_program,omitempty"`
	AuthorityID     uint32 `json:"authority_id,omitempty"`
	MaxEdits        uint8  `json:"max_edits,omitempty"`
	SourceTable     string `json:"source_table"`
	SourceTableID   uint64 `json:"source_table_id"`
	CatalogTable    string `json:"catalog_table"`
	CatalogTableID  uint64 `json:"catalog_table_id"`
	Namespace       string `json:"namespace"`
	Promote         bool   `json:"promote"`
	Fuzzy           bool   `json:"fuzzy"`
}
type tenantLiveOwner struct {
	Redirect      string   `json:"redirect,omitempty"`
	SourceID      string   `json:"source_id"`
	RecordKey     string   `json:"record_key"`
	Revision      string   `json:"revision"`
	LocalID       string   `json:"local_id"`
	Explicit      bool     `json:"explicit"`
	AcquisitionID string   `json:"acquisition_id"`
	Publication   string   `json:"publication"`
	Expires       int64    `json:"expires"`
	Targets       []string `json:"targets,omitempty"`
}
type tenantAuthority struct {
	Policy tenantLivePolicy           `json:"policy"`
	Owners map[string]tenantLiveOwner `json:"owners"`
}

var (
	liveNamespacePattern = regexp.MustCompile(`^knowledge/v1/[A-Za-z0-9_-]{1,128}/[0-9a-f]{64}/$`)
	liveSourcePattern    = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
)

// validScoreProgram checks the v7 postfix wire format before publication.
// Keep its limits in sync with tenant_resolution.ScoreProgram in the reader.
func validScoreProgram(program string, threshold, weight uint16) bool {
	if program == "" {
		return true
	}
	if len(program) > 256 || threshold == 0 || weight != 0 {
		return false
	}
	words := strings.Split(program, " ")
	if len(words) > 64 {
		return false
	}
	depth := 0
	for _, word := range words {
		arity := 0
		switch word {
		case "cosine", "prefix", "length", "support":
		case "add", "sub", "mul", "min", "max", "ge":
			arity = 2
		case "choose":
			arity = 3
		default:
			if word == "" || len(word) > 4 || len(word) > 1 && word[0] == '0' || len(word) == 4 && word != "1000" || strings.Trim(word, "0123456789") != "" {
				return false
			}
		}
		if depth < arity {
			return false
		}
		depth += 1 - arity
		if depth > 16 {
			return false
		}
	}
	return depth == 1
}

func (p tenantLivePolicy) version() int {
	if p.ScoreProgram != "" {
		return 7
	}
	if p.Curated || p.SimilarityMilli != 0 {
		return 6
	}
	if p.MaxEdits != 0 || p.AuthorityID != 0 {
		return 5
	}
	return 4
}

func (p tenantLivePolicy) validMatching() bool {
	return validScoreProgram(p.ScoreProgram, p.SimilarityMilli, p.NameWeightMilli) && p.MaxEdits <= 4 && (p.MaxEdits == 0 || p.Fuzzy) && p.SimilarityMilli <= 1000 && p.NameWeightMilli <= 1000 &&
		(p.NameWeightMilli == 0 || p.SimilarityMilli != 0)
}

func (a *tenantAuthority) validate(rows []TenantEvidence) error {
	p := a.Policy
	if !p.validMatching() || len(a.Owners) != len(rows) || p.CatalogTableID == 0 || p.SourceTableID == 0 || p.CatalogTableID == p.SourceTableID ||
		!strings.HasPrefix(p.SourceTable, "knowledge_src_") || !tenantIdentifier.MatchString(p.CatalogTable) || !tenantIdentifier.MatchString(p.SourceTable) ||
		!liveNamespacePattern.MatchString(p.Namespace) {
		return errors.New("invalid source authority")
	}
	domain := p.Namespace[len(p.Namespace)-65:]
	byID := make(map[string]string, len(rows))
	for _, row := range rows {
		byID[row.ID] = row.EntityID
	}
	type mention struct{ key, local string }
	seen := make(map[mention]bool, len(rows))
	redirects := make(map[string]string)
	destinations := make(map[string]bool)
	for _, row := range rows {
		o, ok := a.Owners[row.ID]
		prefix := "source://job/" + o.SourceID + "/records/k1/" + domain
		identity := mention{o.RecordKey, o.LocalID}
		if !ok || seen[identity] || !liveSourcePattern.MatchString(o.SourceID) || o.LocalID == "" || o.Expires <= 0 || o.Publication == "" || o.Revision == "" || !validPublicationDigest(o.AcquisitionID) || len(o.Targets) > 128 ||
			!strings.HasPrefix(o.RecordKey, prefix) || !validPublicationDigest(strings.TrimPrefix(o.RecordKey, prefix)) || !strings.HasPrefix(row.EntityID, p.Namespace) {
			return errors.New("unbound contribution")
		}
		seen[identity] = true
		if o.Redirect != "" {
			src, dst := row.EntityID, byID[o.Redirect]
			if !p.Curated || dst == "" || src == dst || src[:strings.LastIndex(src, "/")+1] != dst[:strings.LastIndex(dst, "/")+1] ||
				destinations[src] || redirects[dst] != "" || (redirects[src] != "" && redirects[src] != dst) {
				return errors.New("unbound, ambiguous or chained knowledge redirect")
			}
			redirects[src], destinations[dst] = dst, true
		}
		// Both the evidence edge and the entity edge must come from the
		// same record. A visible peer cannot stand in for a denied target.
		neighbors := make(map[string]bool, len(o.Targets))
		for _, target := range o.Targets {
			if a.Owners[target].RecordKey != o.RecordKey || byID[target] == "" {
				return errors.New("foreign relationship target")
			}
			neighbors[byID[target]] = true
		}
		if len(neighbors) != len(row.Neighbors) {
			return errors.New("unbound relationship")
		}
		for _, neighbor := range row.Neighbors {
			if !neighbors[neighbor] {
				return errors.New("mismatched relationship")
			}
		}
	}
	return nil
}

// TenantKnowledgeProjection is implemented by sources.KnowledgeProjection.
// Only an operator-selected provider may supply events and authority.
type TenantKnowledgeProjection interface {
	TenantAuthority(ctx context.Context, tenant, audience, collection string) ([]byte, error)
	TenantEvents(tenant, audience, collection string) ([]byte, error)
	TenantAllow(ctx context.Context, tenant, audience, collection, principal string) (map[string]uint64, int64, error)
}

type tenantOrdinal struct {
	position int
	revision uint64
	expires  int64
}
type tenantOrdinals map[string]tenantOrdinal

// Reuse the exact ordering produced by staging across all principals.
// An issuer that only has the publication ID uses the sparse page reader.
func (index tenantOrdinals) apply(ctx context.Context, m *tenantManifest, read tenantPageReader, bits []byte, allow map[string]uint64) error {
	if index == nil {
		return m.change(ctx, read, bits, allow, true)
	}
	if len(index) != m.Rows || len(bits) != (m.Rows+7)/8 {
		return errors.New("knowledge publication changed")
	}
	for id, revision := range allow {
		entry, ok := index[id]
		if !ok || entry.revision != revision {
			return errors.New("missing or stale knowledge contribution")
		}
		bits[entry.position/8] |= 1 << (entry.position % 8)
	}
	return ctx.Err()
}

// TenantKnowledgePublication binds the compiled issuer policy to the
// exact snapshot it staged. It can be reused for many reader grants.
type TenantKnowledgePublication struct {
	client      *AntflyClient
	projection  TenantKnowledgeProjection
	scope       TenantIndexScope
	publication TenantPublication
	ordinals    tenantOrdinals
}

func (c *AntflyClient) StageTenantKnowledge(ctx context.Context, scope TenantIndexScope, source TenantKnowledgeProjection) (*TenantKnowledgePublication, error) {
	return c.stageTenantKnowledge(ctx, scope, source, false)
}

// StagePartitionedTenantKnowledge uses the movable tenant page layout.
func (c *AntflyClient) StagePartitionedTenantKnowledge(ctx context.Context, scope TenantIndexScope, source TenantKnowledgeProjection) (*TenantKnowledgePublication, error) {
	return c.stageTenantKnowledge(ctx, scope, source, true)
}

func (c *AntflyClient) stageTenantKnowledge(ctx context.Context, scope TenantIndexScope, source TenantKnowledgeProjection, partitioned bool) (*TenantKnowledgePublication, error) {
	job := TenantIndexJob{Scope: scope, ContributionACL: true, TenantPages: partitioned}
	raw, err := source.TenantEvents(scope.TenantID, scope.AudienceID, scope.Collection)
	if err != nil {
		return nil, err
	}
	if len(raw) > 64<<20 || jsonv2.Unmarshal(raw, &job.Events, jsonv2.RejectUnknownMembers(true)) != nil {
		return nil, errors.New("invalid knowledge snapshot")
	}
	data, err := source.TenantAuthority(ctx, scope.TenantID, scope.AudienceID, scope.Collection)
	if err != nil {
		return nil, err
	}
	var authority tenantAuthority
	if len(data) > 64<<20 || jsonv2.Unmarshal(data, &authority, jsonv2.RejectUnknownMembers(true)) != nil {
		return nil, errors.New("invalid live knowledge authority")
	}
	policy := authority.Policy
	for _, table := range []struct {
		name string
		id   uint64
	}{{policy.SourceTable, policy.SourceTableID}, {policy.CatalogTable, policy.CatalogTableID}} {
		if !tenantIdentifier.MatchString(table.name) || table.id == 0 || table.id == scope.TableID {
			return nil, errors.New("invalid live source table")
		}
		status, err := c.GetTable(ctx, table.name)
		if err != nil {
			return nil, err
		}
		if status.TableId != strconv.FormatUint(table.id, 10) {
			return nil, errors.New("source authority changed or belongs to a different deployment")
		}
	}
	job.authority = &authority
	ordinals := make(tenantOrdinals)
	pub, err := c.stageTenantIndex(ctx, &job, ordinals)
	if err != nil {
		return nil, err
	}
	return &TenantKnowledgePublication{c, source, scope, *pub, ordinals}, nil
}

func (p *TenantKnowledgePublication) Publication() TenantPublication { return p.publication }

// Each owner is fenced separately in the reader. A short-lived source
// must not expire an unrelated owner's grant. Never extend the last
// approved lease, even if the catalog has since renewed it.
func (index tenantOrdinals) lastExpiry(allowed map[string]uint64) int64 {
	var last int64
	for id := range allowed {
		last = max(last, index[id].expires)
	}
	return last
}

// Grant is an explicit authorization decision for the staged generation.
func (p *TenantKnowledgePublication) Grant(ctx context.Context, principal string, revision, expectedVersion uint64, expires time.Time) (uint64, error) {
	s := p.scope
	allow, until, err := p.projection.TenantAllow(ctx, s.TenantID, s.AudienceID, s.Collection, principal)
	if err != nil {
		return 0, err
	}
	end := expires.Unix()
	if len(allow) > 0 {
		if until <= time.Now().Unix() {
			return 0, errors.New("knowledge source expired")
		}
		end = min(end, p.ordinals.lastExpiry(allow))
	}
	return p.client.setContributionAccess(ctx, TenantContributionAccess{TenantID: s.TenantID, AudienceID: s.AudienceID, Principal: principal, Revision: revision, ExpectedVersion: expectedVersion, Publication: p.publication, Expires: end, Allow: allow}, p.ordinals)
}

// Reconcile withdraws missing source or mention rights without restoring
// a prior manual revocation. An unavailable authority clears visibility
// and reports the error. A publication conflict requires a new live read.
func (p *TenantKnowledgePublication) Reconcile(ctx context.Context, principal string) (uint64, error) {
	s := p.scope
	var policyErr error
	version, err := p.client.restrictTenantContributions(ctx, s.TenantID, principal, p.publication, func(m *tenantManifest, bits []byte, grant *TenantGrant) error {
		allow, until, e := p.projection.TenantAllow(ctx, s.TenantID, s.AudienceID, s.Collection, principal)
		clear(bits)
		if e != nil {
			policyErr = e
			return nil
		}
		if len(allow) == 0 {
			return nil
		}
		if until <= time.Now().Unix() {
			policyErr = errors.New("knowledge source expired")
			return nil
		}
		last := p.ordinals.lastExpiry(allow)
		if last <= time.Now().Unix() {
			policyErr = errors.New("knowledge snapshot expired")
			return nil
		}
		grant.AccessExpires = min(grant.AccessExpires, last)
		if e = p.ordinals.apply(ctx, m, p.client.pageReader(s.TenantID, *grant.Publication), bits, allow); e != nil {
			clear(bits)
			policyErr = e
		}
		return nil
	})
	return version, errors.Join(policyErr, err)
}

// Watch reconciles immediately and at each interval until cancellation
// or the first error. Source leases remain enforced if the worker stops.
func (p *TenantKnowledgePublication) Watch(ctx context.Context, principal string, interval time.Duration) error {
	if interval <= 0 {
		return errors.New("invalid knowledge refresh interval")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if _, err := p.Reconcile(ctx, principal); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
