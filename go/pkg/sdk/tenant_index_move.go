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

func tenantPagePrefix(tenant string, partitioned bool) (string, error) {
	if !partitioned {
		return "p1/", nil
	}
	scope, err := NewTenantPartition(tenant)
	if err != nil {
		return "", err
	}
	return scope.prefix + "p1/", nil
}

func (p TenantPublication) sameSnapshot(q TenantPublication) bool {
	p.TenantPages = q.TenantPages
	return p == q
}

// MoveTenantIndex changes the physical page layout for a single grant. The
// source remains readable by other grants and by readers already in flight.
// A conflict requires rereading the grant, including its current ACL. An
// ambiguous result can be resolved by inspecting the publication on the grant.
func (c *AntflyClient) MoveTenantIndex(ctx context.Context, tenant, principal string, expectedVersion uint64, partitioned bool) (uint64, error) {
	key, err := TenantGrantKey(tenant, principal)
	if err != nil {
		return 0, err
	}
	grant, version, err := c.publicationGrant(ctx, key)
	if err != nil {
		return 0, err
	}
	if version != expectedVersion || version == 0 {
		return 0, ErrTenantGrantConflict
	}
	pub := grant.Publication
	if !grant.Enabled || grant.Revision == 0 || pub == nil || pub.Generation == 0 || pub.TableID == 0 || !tenantKeyValid(pub.Collection) || !tenantKeyValid(grant.AudienceID) ||
		(grant.AccessDigest != "") != (grant.AccessExpires != 0) || grant.AccessExpires != 0 && grant.AccessExpires <= time.Now().Unix() {
		return 0, errors.New("inactive tenant publication")
	}
	if partitioned == pub.TenantPages {
		return version, nil
	}
	from, err := tenantPagePrefix(tenant, pub.TenantPages)
	if err != nil {
		return 0, err
	}
	to, err := tenantPagePrefix(tenant, partitioned)
	if err != nil {
		return 0, err
	}
	if err = c.copyTenantPages(ctx, tenant, key, grant, from, to); err != nil {
		return 0, err
	}
	// Never derive a new approval, change the publication digest or extend a
	// lease. The existing visibility bitmap stays with the grant.
	if grant.AccessExpires != 0 && grant.AccessExpires <= time.Now().Unix() {
		return 0, errors.New("contribution authorization expired")
	}
	pub.TenantPages = partitioned
	return c.replaceTenantGrant(ctx, key, version, grant)
}

func (c *AntflyClient) copyTenantPages(ctx context.Context, tenant, grantKey string, grant TenantGrant, from, to string) error {
	pub, audience := *grant.Publication, grant.AudienceID
	invalid := errors.New("incomplete or mismatched tenant publication")
	remaining := maxTenantPublicationBytes
	get := func(digest string, dst any) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		raw, err := c.verifiedIndexPage(ctx, from, digest)
		if err != nil {
			return "", err
		}
		remaining -= len(raw)
		if remaining < 0 || jsonv2.Unmarshal([]byte(raw), dst, jsonv2.RejectUnknownMembers(true)) != nil {
			return "", invalid
		}
		return raw, nil
	}
	var m tenantManifest
	root, err := get(pub.Digest, &m)
	if err != nil {
		return err
	}
	if m.TenantID != tenant || m.AudienceID != audience || m.Collection != pub.Collection || m.Generation != pub.Generation ||
		m.Rows < 0 || m.Rows > 65536 || len(m.Pages) > 512 || m.Version < 1 || m.Dimensions < 1 || m.Dimensions > 1024 ||
		(m.Version >= 3) != (grant.AccessDigest != "") {
		return invalid
	}
	if m.Version >= 3 {
		if m.MembershipTableID != pub.TableID || !m.contributionVersionValid() || len(m.PageRows) != len(m.Pages) || len(m.LastIDs) != len(m.Pages) {
			return invalid
		}
		// The visibility record never moves. Verify the original approval
		// before staging children and fence it again at the grant commit.
		var acl tenantVisibility
		if err := c.readTenantVisibility(ctx, grant.AccessDigest, &acl); err != nil {
			return err
		}
		if acl.GrantKey != grantKey || acl.Publication != pub.Digest || acl.Revision != grant.Revision || acl.Expires != grant.AccessExpires || acl.Expires <= time.Now().Unix() {
			return invalid
		}
		if _, err := acl.decode(m.Rows); err != nil {
			return err
		}
	} else if m.Authority != nil || m.MembershipTableID != 0 || len(m.PageRows) != 0 || len(m.LastIDs) != 0 {
		return invalid
	}
	enqueue, flush := c.tenantPageBatch(ctx)
	scope := TenantIndexScope{TenantID: tenant, AudienceID: audience, Collection: pub.Collection, Generation: pub.Generation, TableID: pub.TableID, Dimensions: m.Dimensions}
	count, blocks := 0, 0
	for i, key := range m.Pages {
		var p tenantIndexPage
		raw, err := get(key, &p)
		if err != nil {
			return err
		}
		if p.TenantID != tenant || p.AudienceID != audience || p.Collection != pub.Collection || p.Generation != pub.Generation || len(p.Rows) == 0 ||
			len(p.Rows) > m.pageRowLimit() || count+len(p.Rows) > m.Rows || (m.Version == 1 && len(p.Vectors) != 0) {
			return invalid
		}
		if m.Version >= 3 {
			if err := m.validateContributionPage(i, &p); err != nil {
				return err
			}
		} else if len(p.Owners) != 0 || len(p.Revisions) != 0 {
			return invalid
		}
		covered := 0
		for _, ref := range p.Vectors {
			blocks++
			if blocks > 1024 || ref.Rows < 1 || ref.Rows > 128 || covered+ref.Rows > len(p.Rows) {
				return invalid
			}
			var block struct {
				Scope  TenantIndexScope `json:"scope"`
				Start  int              `json:"start"`
				Values []string         `json:"values"`
			}
			payload, err := get(ref.Digest, &block)
			if err != nil {
				return err
			}
			if block.Scope != scope || block.Start != count+covered || len(block.Values) != ref.Rows {
				return invalid
			}
			if err = enqueue(ctx, to+ref.Digest, payload); err != nil {
				return err
			}
			covered += ref.Rows
		}
		if m.Version >= 2 && covered != len(p.Rows) {
			return invalid
		}
		if err = enqueue(ctx, to+key, raw); err != nil {
			return err
		}
		count += len(p.Rows)
	}
	if count != m.Rows {
		return invalid
	}
	if err := flush(); err != nil {
		return err
	}
	return c.writeTenantPage(ctx, to+pub.Digest, root)
}
