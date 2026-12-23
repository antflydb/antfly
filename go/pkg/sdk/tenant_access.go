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
	"net/http"
	"slices"
	"sort"
	"time"

	jsonv2 "github.com/go-json-experiment/json"
)

// TenantContributionAccess is an issuer decision. The admission version is
// the current grant document version, distinct from the credential revision.
// Allow contains the exact evidence revisions approved for this principal.
// Unlisted evidence is hidden, including future revisions of existing IDs.
type TenantContributionAccess struct {
	TenantID        string            `json:"tenant_id"`
	AudienceID      string            `json:"audience_id"`
	Principal       string            `json:"principal"`
	Revision        uint64            `json:"revision"`
	ExpectedVersion uint64            `json:"expected_version"`
	Publication     TenantPublication `json:"publication"`
	Expires         int64             `json:"expires"`
	Allow           map[string]uint64 `json:"allow"`
}

type tenantCompressionKey struct{}

// WithTenantBitmapCompression opts a publisher into smaller run-length
// encoded grants when beneficial. Upgrade every reader before enabling it.
func WithTenantBitmapCompression(ctx context.Context) context.Context {
	return context.WithValue(ctx, tenantCompressionKey{}, true)
}

func encodeTenantVisibility(ctx context.Context, bits []byte) (int, string) {
	if enabled, _ := ctx.Value(tenantCompressionKey{}).(bool); enabled && len(bits) > 3 {
		var packed []byte
		for start := 0; start < len(bits); {
			end := start + 1
			for end < len(bits) && bits[end] == bits[start] {
				end++
			}
			size := end - start
			packed = append(packed, byte(size), byte(size>>8), bits[start])
			start = end
			if len(packed) >= len(bits) {
				break
			}
		}
		if len(packed) < len(bits) {
			return 2, base64.StdEncoding.EncodeToString(packed)
		}
	}
	return 1, base64.StdEncoding.EncodeToString(bits)
}

func (v tenantVisibility) decode(rows int) ([]byte, error) {
	invalid := errors.New("invalid current visibility bitmap")
	if rows < 0 || rows > 65536 || len(v.Allow) > 10924 {
		return nil, invalid
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(v.Allow)
	if err != nil || base64.StdEncoding.EncodeToString(raw) != v.Allow {
		return nil, invalid
	}
	size := (rows + 7) / 8
	bits := raw
	switch v.Version {
	case 1:
	case 2:
		if len(raw)%3 != 0 || len(raw) >= size {
			return nil, invalid
		}
		bits = make([]byte, 0, size)
		for len(raw) > 0 {
			count := int(raw[0]) | int(raw[1])<<8
			if count == 0 || count > size-len(bits) || len(bits) > 0 && bits[len(bits)-1] == raw[2] {
				return nil, invalid
			}
			for range count {
				bits = append(bits, raw[2])
			}
			raw = raw[3:]
		}
	default:
		return nil, invalid
	}
	if len(bits) != size || rows%8 != 0 && bits[len(bits)-1]>>(rows%8) != 0 {
		return nil, invalid
	}
	return bits, nil
}

type tenantVisibility struct {
	Version     int    `json:"version"`
	GrantKey    string `json:"grant_key"`
	Revision    uint64 `json:"revision"`
	Expires     int64  `json:"expires"`
	Publication string `json:"publication"`
	Allow       string `json:"allow"`
}

type tenantPageReader func(context.Context, string, any) error

const maxTenantVisibilityBytes = 32 << 10

// Visibility stays with the grant even when its publication moves. Verify
// the serving reader's separate record limit before approving a move.
func (c *AntflyClient) readTenantVisibility(ctx context.Context, digest string, dst *tenantVisibility) error {
	raw, err := c.verifiedIndexPage(ctx, "p1/", digest)
	if err != nil {
		return err
	}
	if len(raw) > maxTenantVisibilityBytes {
		return errors.New("tenant visibility record exceeds limit")
	}
	return jsonv2.Unmarshal([]byte(raw), dst, jsonv2.RejectUnknownMembers(true))
}

func (c *AntflyClient) pageReader(tenant string, pub TenantPublication) tenantPageReader {
	prefix, err := tenantPagePrefix(tenant, pub.TenantPages)
	return func(ctx context.Context, digest string, dst any) error {
		if err != nil {
			return err
		}
		raw, err := c.verifiedIndexPage(ctx, prefix, digest)
		if err != nil {
			return err
		}
		return jsonv2.Unmarshal([]byte(raw), dst, jsonv2.RejectUnknownMembers(true))
	}
}

const maxTenantPageBytes = 512 << 10

// Limit the outer document before decoding it. Each stored byte can
// occupy up to six bytes in a JSON escape. Allow room for row metadata.
func (c *AntflyClient) storedTenantPage(ctx context.Context, key string) (string, error) {
	resp, err := c.client.LookupKey(ctx, "tenant_grants", key, nil)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", readErrorResponse(resp)
	}
	body, overflow, err := readLimitedBody(resp.Body, 6*maxTenantPageBytes+4096)
	if err != nil {
		return "", err
	}
	var doc struct {
		Page string `json:"index_page"`
	}
	if overflow || jsonv2.Unmarshal(body, &doc) != nil || len(doc.Page) == 0 || len(doc.Page) > maxTenantPageBytes {
		return "", errors.New("invalid tenant page")
	}
	return doc.Page, nil
}

func (c *AntflyClient) verifiedIndexPage(ctx context.Context, prefix, digest string) (string, error) {
	if !validPublicationDigest(digest) {
		return "", errors.New("invalid tenant page digest")
	}
	raw, err := c.storedTenantPage(ctx, prefix+digest)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256([]byte(raw))
	if hex.EncodeToString(hash[:]) != digest {
		return "", errors.New("tenant page digest mismatch")
	}
	return raw, nil
}

func (m *tenantManifest) contributionVersionValid() bool {
	if m.Authority == nil {
		return m.Version == 3
	}
	return m.Version == m.Authority.version() && m.Authority.validMatching()
}

// Use the authenticated sorted page boundaries to visit only directories
// that contain a requested ID. A withdrawal never needs a vector payload.
func (m *tenantManifest) change(ctx context.Context, read tenantPageReader, bits []byte, ids map[string]uint64, grant bool) error {
	if !m.contributionVersionValid() || m.Rows < 0 || m.Rows > 65536 || len(bits) != (m.Rows+7)/8 || len(ids) > m.Rows ||
		len(m.Pages) > 512 || len(m.PageRows) != len(m.Pages) || len(m.LastIDs) != len(m.Pages) {
		return errors.New("invalid contribution directory")
	}
	starts := make([]int, len(m.Pages))
	total := 0
	for i, n := range m.PageRows {
		if n < 1 || n > m.pageRowLimit() || !tenantKeyValid(m.LastIDs[i]) || i > 0 && m.LastIDs[i-1] >= m.LastIDs[i] {
			return errors.New("invalid contribution boundary")
		}
		starts[i] = total
		total += n
	}
	if total != m.Rows {
		return errors.New("incorrect contribution count")
	}
	groups := make(map[int][]string)
	for id, revision := range ids {
		if !tenantKeyValid(id) || grant && revision == 0 {
			return errors.New("invalid contribution identity")
		}
		i := sort.SearchStrings(m.LastIDs, id)
		if i == len(m.Pages) {
			return errors.New("unknown contribution")
		}
		groups[i] = append(groups[i], id)
	}
	for i, selected := range groups {
		if err := ctx.Err(); err != nil {
			return err
		}
		var p tenantIndexPage
		if err := read(ctx, m.Pages[i], &p); err != nil {
			return err
		}
		if err := m.validateContributionPage(i, &p); err != nil {
			return err
		}
		for _, id := range selected {
			j := sort.Search(len(p.Rows), func(j int) bool { return p.Rows[j][0] >= id })
			if j == len(p.Rows) || p.Rows[j][0] != id || p.Revisions[j] == 0 || grant && p.Revisions[j] != ids[id] {
				return errors.New("missing or stale contribution")
			}
			pos := starts[i] + j
			flag := byte(1 << (pos % 8))
			if grant {
				bits[pos/8] |= flag
			} else {
				bits[pos/8] &^= flag
			}
		}
	}
	return nil
}

func (c *AntflyClient) writeVisibility(ctx context.Context, key string, version uint64, grant TenantGrant, bits []byte) (uint64, error) {
	encoding, allow := encodeTenantVisibility(ctx, bits)
	raw, err := json.Marshal(tenantVisibility{Version: encoding, GrantKey: key, Revision: grant.Revision, Expires: grant.AccessExpires, Publication: grant.Publication.Digest, Allow: allow})
	if err != nil || len(raw) > maxTenantVisibilityBytes {
		return 0, errors.New("tenant visibility record exceeds limit")
	}
	h := sha256.Sum256(raw)
	grant.AccessDigest = hex.EncodeToString(h[:])
	if err := c.writeTenantPage(ctx, "p1/"+grant.AccessDigest, string(raw)); err != nil {
		return 0, err
	}
	if grant.AccessExpires <= time.Now().Unix() {
		return 0, errors.New("contribution authorization expired")
	}
	return c.replaceTenantGrant(ctx, key, version, grant)
}

func (m *tenantManifest) validateContributionPage(i int, p *tenantIndexPage) error {
	if p.TenantID != m.TenantID || p.AudienceID != m.AudienceID || p.Collection != m.Collection || p.Generation != m.Generation ||
		(m.Version >= 4 && len(p.Owners) != len(p.Rows)) || (m.Version == 3 && len(p.Owners) != 0) || len(p.Rows) == 0 ||
		len(p.Rows) != m.PageRows[i] || len(p.Revisions) != len(p.Rows) || p.Rows[len(p.Rows)-1][0] != m.LastIDs[i] {
		return errors.New("invalid contribution page")
	}
	last := ""
	if i > 0 {
		last = m.LastIDs[i-1]
	}
	for j, r := range p.Rows {
		if !tenantKeyValid(r[0]) || r[0] <= last || p.Revisions[j] == 0 {
			return errors.New("invalid contribution directory entry")
		}
		last = r[0]
	}
	return nil
}

func (c *AntflyClient) contributionDirectory(ctx context.Context, tenant, audience string, pub TenantPublication) (*tenantManifest, error) {
	var m tenantManifest
	if err := c.pageReader(tenant, pub)(ctx, pub.Digest, &m); err != nil {
		return nil, err
	}
	if !m.contributionVersionValid() || m.Rows < 0 || m.Rows > 65536 || m.TenantID != tenant || m.AudienceID != audience || pub.Collection != m.Collection ||
		pub.Generation != m.Generation || pub.Generation == 0 || pub.TableID != m.MembershipTableID || pub.TableID == 0 || !tenantKeyValid(pub.Collection) {
		return nil, errors.New("publication outside contribution scope")
	}
	return &m, nil
}

// SetTenantContributionAccess atomically replaces the positive allowlist
// and selects its publication. A stale decision cannot undo a revocation.
func (c *AntflyClient) SetTenantContributionAccess(ctx context.Context, access TenantContributionAccess) (uint64, error) {
	return c.setContributionAccess(ctx, access, nil)
}

func (c *AntflyClient) setContributionAccess(ctx context.Context, access TenantContributionAccess, ordinals tenantOrdinals) (uint64, error) {
	if access.ExpectedVersion == 0 || access.Revision == 0 || access.Expires <= time.Now().Unix() || !tenantKeyValid(access.AudienceID) {
		return 0, errors.New("invalid contribution grant")
	}
	key, err := TenantGrantKey(access.TenantID, access.Principal)
	if err != nil {
		return 0, err
	}
	grant, v, err := c.publicationGrant(ctx, key)
	if err != nil {
		return 0, err
	}
	if !grant.Enabled || v != access.ExpectedVersion || grant.Revision != access.Revision || grant.AudienceID != access.AudienceID {
		return 0, errors.New("credential grant changed")
	}
	pub := access.Publication
	if prior := grant.Publication; prior != nil && (prior.TableID != pub.TableID || prior.Collection != pub.Collection ||
		prior.Generation > pub.Generation || prior.Generation == pub.Generation && *prior != pub) {
		return 0, errors.New("invalid contribution publication predecessor")
	}
	m, err := c.contributionDirectory(ctx, access.TenantID, access.AudienceID, pub)
	if err != nil {
		return 0, err
	}
	bits := make([]byte, (m.Rows+7)/8)
	if err = ordinals.apply(ctx, m, c.pageReader(access.TenantID, pub), bits, access.Allow); err != nil {
		return 0, err
	}
	grant.Publication = &pub
	grant.AccessExpires = access.Expires
	return c.writeVisibility(ctx, key, v, grant, bits)
}

// RevokeTenantContributions only clears bits. It preserves other evidence,
// independent withdrawals and the original expiry. A conflict must be
// retried against the current publication before acknowledging revocation.
func (c *AntflyClient) RevokeTenantContributions(ctx context.Context, tenant, principal string, pub TenantPublication, ids ...string) (uint64, error) {
	if len(ids) == 0 || len(ids) > 65536 {
		return 0, errors.New("invalid withdrawal count")
	}
	return c.restrictTenantContributions(ctx, tenant, principal, pub, func(m *tenantManifest, bits []byte, grant *TenantGrant) error {
		remove := make(map[string]uint64, len(ids))
		for _, id := range ids {
			remove[id] = 0
		}
		return m.change(ctx, c.pageReader(tenant, *grant.Publication), bits, remove, false)
	})
}

func (c *AntflyClient) restrictTenantContributions(ctx context.Context, tenant, principal string, pub TenantPublication, restrict func(*tenantManifest, []byte, *TenantGrant) error) (uint64, error) {
	key, err := TenantGrantKey(tenant, principal)
	if err != nil {
		return 0, err
	}
	grant, v, err := c.publicationGrant(ctx, key)
	if err != nil {
		return 0, err
	}
	if !grant.Enabled || grant.Revision == 0 || grant.Publication == nil || !grant.Publication.sameSnapshot(pub) || grant.AccessExpires <= time.Now().Unix() {
		return 0, errors.New("inactive or superseded contribution grant")
	}
	// A watcher may predate a move. Withdraw against the current location
	// of exactly the same immutable snapshot and preserve that location.
	pub = *grant.Publication
	var current tenantVisibility
	if err = c.readTenantVisibility(ctx, grant.AccessDigest, &current); err != nil {
		return 0, err
	}
	if current.GrantKey != key || current.Publication != pub.Digest || current.Expires != grant.AccessExpires || current.Revision != grant.Revision {
		return 0, errors.New("invalid current access binding")
	}
	m, err := c.contributionDirectory(ctx, tenant, grant.AudienceID, pub)
	if err != nil {
		return 0, err
	}
	bits, err := current.decode(m.Rows)
	if err != nil {
		return 0, err
	}
	prior := slices.Clone(bits)
	expiry := grant.AccessExpires
	if err = restrict(m, bits, &grant); err != nil {
		return 0, err
	}
	if grant.AccessExpires > expiry {
		return 0, errors.New("revocation cannot extend lease")
	}
	for i := range bits {
		bits[i] &= prior[i]
	}
	if grant.AccessExpires == expiry && slices.Equal(bits, prior) {
		// A no-op still needs a current witness after the policy lookup.
		_, currentVersion, err := c.publicationGrant(ctx, key)
		if err != nil || currentVersion != v {
			return 0, errors.New("grant changed during withdrawal")
		}
		return v, nil
	}
	return c.writeVisibility(ctx, key, v, grant, bits)
}
