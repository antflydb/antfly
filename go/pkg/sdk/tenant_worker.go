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
	"crypto/rand"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

// TenantWorkerSpec declares one new local service identity. Tables contains
// the complete set of approved immutable bindings, including both replicas.
type TenantWorkerSpec struct {
	TenantID      string
	Worker        string
	GrantsTableID uint64
	GrantEpoch    uint64
	Tables        map[string]uint64
	Rekey         bool
}

var tenantWorkerName = regexp.MustCompile(`^basic:[a-zA-Z0-9_][-a-zA-Z0-9_]{0,62}$`)

func (s TenantWorkerSpec) grant() (string, TenantGrant, error) {
	if !tenantWorkerName.MatchString(s.Worker) || s.Worker == "basic:admin" || s.GrantsTableID == 0 {
		return "", TenantGrant{}, errors.New("expected a local maintenance principal and grants table")
	}
	key, err := TenantGrantKey(s.TenantID, s.Worker)
	return key, TenantGrant{Enabled: true, Revision: 1, AudienceID: "maintenance", GrantEpoch: s.GrantEpoch, Replicate: !s.Rekey, Rekey: s.Rekey}, err
}

// CreateTenantWorker creates a fresh account on this ingress and grants it
// only the selected duty. Its random password is discarded. A lost response
// requires reconciliation, never adoption of an existing account or grant.
func (c *AntflyClient) CreateTenantWorker(ctx context.Context, s TenantWorkerSpec) (uint64, error) {
	key, grant, err := s.grant()
	if err != nil {
		return 0, err
	}
	if len(s.Tables) == 0 || len(s.Tables) > 16 || (!s.Rekey && len(s.Tables)%2 != 0) {
		return 0, errors.New("invalid maintenance table count")
	}
	ids := map[uint64]bool{s.GrantsTableID: true}
	var policies []oapi.Permission
	for name, id := range s.Tables {
		if !tenantIdentifier.MatchString(name) || name == migrationControl || id == 0 || ids[id] {
			return 0, ErrPlacementConflict
		}
		ids[id] = true
		for _, act := range []oapi.PermissionType{"read", "write", "replicate"} {
			policies = append(policies, oapi.Permission{Resource: name, ResourceType: "table", Type: act})
		}
	}
	if err = c.verifyWorkerBindings(ctx, s); err != nil {
		return 0, err
	}
	if _, _, err = c.publicationGrant(ctx, key); !errors.Is(err, ErrTenantGrantNotFound) {
		if err == nil {
			err = ErrTenantGrantConflict
		}
		return 0, err
	}
	resp, err := c.client.CreateUser(ctx, strings.TrimPrefix(s.Worker, "basic:"), oapi.CreateUserRequest{
		Password: rand.Text(), Metadata: map[string]any{"tenant_id": s.TenantID, "auth_revision": grant.Revision}, InitialPolicies: policies,
	})
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		return 0, errors.New("fresh tenant worker creation unconfirmed")
	}
	if err = c.verifyWorkerBindings(ctx, s); err != nil {
		return 0, err
	}
	return c.replaceTenantGrant(ctx, key, 0, grant)
}

func (c *AntflyClient) verifyWorkerBindings(ctx context.Context, s TenantWorkerSpec) error {
	check := func(name string, id uint64) error {
		t, e := c.GetTable(ctx, name)
		if e != nil {
			return e
		}
		if t == nil || t.TableId != strconv.FormatUint(id, 10) {
			return ErrPlacementConflict
		}
		return nil
	}
	if err := check(migrationControl, s.GrantsTableID); err != nil {
		return err
	}
	for name, id := range s.Tables {
		if err := check(name, id); err != nil {
			return err
		}
	}
	return nil
}

// RevokeTenantWorker disables exactly the grant issued by CreateTenantWorker.
// Keep the tombstone. A replacement uses a new name and plan generation.
func (c *AntflyClient) RevokeTenantWorker(ctx context.Context, s TenantWorkerSpec, expected uint64) (uint64, error) {
	key, g, err := s.grant()
	if err != nil {
		return 0, err
	}
	if expected == 0 {
		return 0, ErrTenantGrantConflict
	}
	s.Tables = nil
	if err = c.verifyWorkerBindings(ctx, s); err != nil {
		return 0, err
	}
	prior, v, err := c.publicationGrant(ctx, key)
	if err != nil {
		return 0, err
	}
	if v != expected || !g.same(prior) {
		return 0, ErrTenantGrantConflict
	}
	g.Enabled = false
	g.Revision++
	return c.replaceTenantGrant(ctx, key, v, g)
}
