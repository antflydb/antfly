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
	"net/http"
	"slices"
	"strconv"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
	jsonv2 "github.com/go-json-experiment/json"
)

// TenantIndexPromotion is configured by the issuer independently of jobs.
// Revision pins the credential grant. InitialVersion is the exact server
// version of a provisioned grant that does not yet have a publication.
// Leave it zero to permit rotations of existing publications only.
type TenantIndexPromotion struct {
	TenantID        string `json:"tenant_id"`
	AudienceID      string `json:"audience_id"`
	Collection      string `json:"collection"`
	TableID         uint64 `json:"table_id"`
	Principal       string `json:"principal"`
	Revision        uint64 `json:"revision"`
	FirstGeneration uint64 `json:"first_generation"`
	InitialVersion  uint64 `json:"initial_version,omitempty"`
}

func (c *AntflyClient) publicationGrant(ctx context.Context, key string) (TenantGrant, uint64, error) {
	var grant TenantGrant
	resp, err := c.client.LookupKey(ctx, "tenant_grants", key, nil)
	if err != nil {
		return grant, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return grant, 0, errors.New("credential grant unavailable")
	}
	version, err := strconv.ParseUint(resp.Header.Get("X-Antfly-Version"), 10, 64)
	if err != nil || version == 0 {
		return grant, 0, errors.New("missing credential grant version")
	}
	b, overflow, err := readLimitedBody(resp.Body, 2048)
	if err != nil || overflow || jsonv2.Unmarshal(b, &grant, jsonv2.RejectUnknownMembers(true)) != nil || len(grant.Withdrawn) > 128 {
		return grant, 0, errors.New("invalid credential grant")
	}
	for _, id := range grant.Withdrawn {
		if !tenantKeyValid(id) {
			return grant, 0, errors.New("invalid withdrawal")
		}
	}
	return grant, version, nil
}

// PublishTenantIndex stages a complete snapshot and conditionally advances
// one pre-authorized grant. Read the grant before staging so that revocations,
// withdrawals and competing publishers invalidate the whole operation.
// Retries can acknowledge identical generations but cannot roll them back.
func (c *AntflyClient) PublishTenantIndex(ctx context.Context, job TenantIndexJob, target TenantIndexPromotion) (*TenantPublication, error) {
	if job.ContributionACL {
		return nil, errors.New("stage the projection and issue an explicit contribution grant")
	}
	scope := job.Scope
	if scope.TenantID != target.TenantID || scope.AudienceID != target.AudienceID || scope.Collection != target.Collection || scope.TableID != target.TableID || target.Revision == 0 || target.FirstGeneration == 0 || scope.Generation < target.FirstGeneration {
		return nil, errors.New("snapshot outside issuer policy")
	}
	key, err := TenantGrantKey(target.TenantID, target.Principal)
	if err != nil {
		return nil, err
	}
	grant, version, err := c.publicationGrant(ctx, key)
	if err != nil {
		return nil, err
	}
	if grant.AccessDigest != "" || grant.AccessExpires != 0 {
		return nil, errors.New("unrestricted promotion cannot replace a contribution grant")
	}
	if !grant.Enabled || grant.Revision != target.Revision || grant.AudienceID != target.AudienceID {
		return nil, errors.New("credential grant no longer authorized")
	}
	prev := grant.Publication
	if prev == nil {
		if version != target.InitialVersion || scope.Generation != target.FirstGeneration {
			return nil, errors.New("initial publication was not authorized")
		}
	} else if prev.TableID != target.TableID || prev.Collection != target.Collection || prev.Generation == 0 || scope.Generation < prev.Generation || scope.Generation-prev.Generation > 1 || !validPublicationDigest(prev.Digest) {
		return nil, errors.New("invalid publication predecessor")
	}
	pub, err := c.StageTenantIndex(ctx, job)
	if err != nil {
		return nil, err
	}
	confirmed := func(current TenantGrant) bool {
		return current.GrantEpoch == grant.GrantEpoch && current.AccessDigest == "" && current.AccessExpires == 0 && current.Enabled && current.AudienceID == target.AudienceID && current.Revision == target.Revision &&
			slices.Equal(current.Withdrawn, grant.Withdrawn) && current.Publication != nil && *current.Publication == *pub
	}
	if prev != nil && prev.Generation == pub.Generation {
		if *prev != *pub {
			return nil, errors.New("generation already published with different contents")
		}
		current, v, err := c.publicationGrant(ctx, key)
		if err != nil || v != version || !confirmed(current) {
			return nil, errors.New("grant changed during replay")
		}
		return pub, nil
	}
	grant.Publication = pub
	if _, err := c.replaceTenantGrant(ctx, key, version, grant); err != nil {
		return nil, err
	}
	return pub, nil
}

func (c *AntflyClient) replaceTenantGrant(ctx context.Context, key string, version uint64, grant TenantGrant) (uint64, error) {
	data, err := json.Marshal(grant)
	if err != nil || len(data) > 2048 {
		return 0, errors.New("updated grant exceeds server limit")
	}
	// Keep uint64 table IDs and revisions out of float64 interface conversions.
	doc := map[string]any{"publication": grant.Publication, "enabled": grant.Enabled, "revision": grant.Revision, "audience_id": grant.AudienceID}
	if grant.GrantEpoch != 0 {
		doc["grant_epoch"] = grant.GrantEpoch
	}
	if grant.AccessDigest != "" {
		doc["access_digest"] = grant.AccessDigest
		doc["access_expires"] = grant.AccessExpires
	}
	if len(grant.Withdrawn) > 0 {
		doc["withdrawn"] = grant.Withdrawn
	}
	tx := c.NewTransaction()
	tx.readSet = []oapi.TransactionReadItem{{Table: "tenant_grants", Key: key, Version: strconv.FormatUint(version, 10)}}
	result, err := tx.Commit(ctx, map[string]BatchRequest{"tenant_grants": {Inserts: map[string]any{key: doc}, SyncLevel: SyncLevelWrite}})
	if err != nil {
		return 0, err
	}
	if result == nil || result.Status != "committed" || result.Conflict != nil {
		return 0, errors.New("grant rotation not confirmed")
	}
	current, v, err := c.publicationGrant(ctx, key)
	if err != nil || v == version || current.GrantEpoch != grant.GrantEpoch || current.Enabled != grant.Enabled || current.AudienceID != grant.AudienceID ||
		current.Revision != grant.Revision || current.Publication == nil || *current.Publication != *grant.Publication ||
		!slices.Equal(current.Withdrawn, grant.Withdrawn) || current.AccessDigest != grant.AccessDigest || current.AccessExpires != grant.AccessExpires {
		return 0, errors.New("publication readback failed")
	}
	return v, nil
}

func validPublicationDigest(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, r := range s {
		if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f') {
			return false
		}
	}
	return true
}
