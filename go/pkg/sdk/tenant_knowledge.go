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
	"time"

	jsonv2 "github.com/go-json-experiment/json"
)

// TenantKnowledgeProjection is implemented by sources.KnowledgeProjection.
// Only an operator-selected provider may supply events and authority.
type TenantKnowledgeProjection interface {
	TenantEvents(tenant, audience, collection string) ([]byte, error)
	TenantAllow(ctx context.Context, tenant, audience, collection, principal string) (map[string]uint64, int64, error)
}

type tenantOrdinal struct {
	position int
	revision uint64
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
	job := TenantIndexJob{Scope: scope, ContributionACL: true}
	raw, err := source.TenantEvents(scope.TenantID, scope.AudienceID, scope.Collection)
	if err != nil {
		return nil, err
	}
	if len(raw) > 64<<20 || jsonv2.Unmarshal(raw, &job.Events, jsonv2.RejectUnknownMembers(true)) != nil {
		return nil, errors.New("invalid knowledge snapshot")
	}
	ordinals := make(tenantOrdinals)
	pub, err := c.stageTenantIndex(ctx, &job, ordinals)
	if err != nil {
		return nil, err
	}
	return &TenantKnowledgePublication{c, source, scope, *pub, ordinals}, nil
}

func (p *TenantKnowledgePublication) Publication() TenantPublication { return p.publication }

// Grant is an explicit authorization decision. Eligibility ends at the
// earliest participating source expiry or the requested issuer deadline.
func (p *TenantKnowledgePublication) Grant(ctx context.Context, principal string, revision, expectedVersion uint64, expires time.Time) (uint64, error) {
	s := p.scope
	allow, until, err := p.projection.TenantAllow(ctx, s.TenantID, s.AudienceID, s.Collection, principal)
	if err != nil {
		return 0, err
	}
	end := expires.Unix()
	if len(allow) > 0 {
		end = min(end, until)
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
		grant.AccessExpires = min(grant.AccessExpires, until)
		if e = p.ordinals.apply(ctx, m, p.client.readTenantPage, bits, allow); e != nil {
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
