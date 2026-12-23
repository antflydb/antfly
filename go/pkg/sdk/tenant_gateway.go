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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/antflydb/antfly/go/pkg/sdk/tenantstatus"
	jsonv2 "github.com/go-json-experiment/json"
)

const TenantGatewayHeader = "X-Antfly-Tenant-Gateway"
const TenantRankedSQLHeader = tenantstatus.RankedSQLHeader
const TenantWriterHeader = "X-Antfly-Tenant-Writer"
const TenantPlacementHeader = "X-Antfly-Tenant-Placement"
const TenantPrincipalHeader = "X-Antfly-Trusted-Principal"

// TenantRankedSQLState is a status observation. Each snapshot checks the voters again.
type TenantRankedSQLState = tenantstatus.RankedSQLState

const (
	TenantRankedSQLUnknown = tenantstatus.RankedSQLUnknown
	TenantRankedSQLPending = tenantstatus.RankedSQLPending
	TenantRankedSQLReady   = tenantstatus.RankedSQLReady
)

// TenantGatewayCapabilities describes the active profile on a single ingress.
// A controller must check every serving ingress after a rollout.
type TenantGatewayCapabilities struct {
	RankedSQL TenantRankedSQLState `json:"-"`
	// WriterVersion zero describes a legacy ingress without migration support.
	WriterVersion uint8 `json:"-"`
	// PlacementRevision acknowledges loaded intent. Moving replicas may still be in progress.
	PlacementRevision  string `json:"-"`
	Version            int    `json:"version"`
	GrantsTableID      uint64 `json:"grants_table_id"`
	GrantEpoch         uint64 `json:"grant_epoch"`
	GatewaySQLWrites   bool   `json:"gateway_sql_writes"`
	PgwireReads        bool   `json:"pgwire_reads"`
	PgwireWrites       bool   `json:"pgwire_writes"`
	PgwireSessions     bool   `json:"pgwire_sessions"`
	PgwireTransactions bool   `json:"pgwire_transactions"`
	TenantTools        bool   `json:"tenant_tools"`
}

// ParseTenantGatewayCapabilities consumes the header on a successful operator
// status response. Missing or unfamiliar contracts never select legacy auth.
func ParseTenantGatewayCapabilities(h http.Header) (TenantGatewayCapabilities, error) {
	values := h.Values(TenantGatewayHeader)
	var result TenantGatewayCapabilities
	if len(values) != 1 || len(values[0]) > 1024 || jsonv2.Unmarshal([]byte(values[0]), &result) != nil || result.Version != 1 {
		return TenantGatewayCapabilities{}, errors.New("unsupported tenant gateway contract")
	}
	ranked, err := tenantstatus.ParseRankedSQL(h)
	if err != nil {
		return TenantGatewayCapabilities{}, err
	}
	result.RankedSQL = ranked
	if writers := h.Values(TenantWriterHeader); len(writers) != 0 {
		if len(writers) != 1 || writers[0] != "1" {
			return TenantGatewayCapabilities{}, errors.New("unsupported tenant writer protocol")
		}
		result.WriterVersion = 1
	}
	var fields map[string]json.RawMessage
	if revisions := h.Values(TenantPlacementHeader); len(revisions) != 0 {
		if len(revisions) != 1 || len(revisions[0]) != 64 || strings.ToLower(revisions[0]) != revisions[0] {
			return TenantGatewayCapabilities{}, errors.New("invalid tenant placement revision")
		}
		if _, err := hex.DecodeString(revisions[0]); err != nil {
			return TenantGatewayCapabilities{}, errors.New("invalid tenant placement revision")
		}
		result.PlacementRevision = revisions[0]
	}
	if err := json.Unmarshal([]byte(values[0]), &fields); err != nil {
		return TenantGatewayCapabilities{}, err
	}
	for _, key := range []string{"grants_table_id", "grant_epoch", "gateway_sql_writes", "pgwire_reads", "pgwire_writes", "pgwire_sessions", "pgwire_transactions", "tenant_tools"} {
		if len(fields[key]) == 0 || string(fields[key]) == "null" {
			return TenantGatewayCapabilities{}, errors.New("incomplete tenant gateway contract")
		}
	}
	return result, nil
}

func (c *AntflyClient) TenantGatewayCapabilities(ctx context.Context) (TenantGatewayCapabilities, error) {
	resp, err := c.client.GetStatus(ctx)
	if err != nil {
		return TenantGatewayCapabilities{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return TenantGatewayCapabilities{}, errors.New("tenant operator status unavailable")
	}
	if _, err = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10)); err != nil {
		return TenantGatewayCapabilities{}, err
	}
	return ParseTenantGatewayCapabilities(resp.Header)
}

// TenantGatewayIdentity binds a credential to one selected application tenant.
// Use a distinct issuer or signing key for each trust domain.
type TenantGatewayIdentity struct {
	Issuer   string
	Subject  string
	TenantID string
}

func (id TenantGatewayIdentity) Principal() (string, error) {
	if !tenantKeyValid(id.Issuer) || strings.Contains(id.Issuer, ":") || !tenantKeyValid(id.Subject) || !tenantKeyValid(id.TenantID) {
		return "", errors.New("invalid tenant gateway identity")
	}
	return "trusted:" + id.Issuer + ":" + id.Subject, nil
}

// TenantGatewayAssertion only supports exact table names. For SQL DML supply
// both the readable target's name and the physical ID from the trusted catalog.
type TenantGatewayAssertion struct {
	TenantGatewayIdentity
	Revision     uint64
	ReadTables   []string
	WriteTable   string
	WriteTableID uint64
}

// Sign produces a v1 trusted-principal header value. Only use in a trusted
// issuer, after resolving current membership and intersecting table rights.
func (a TenantGatewayAssertion) Sign(secret []byte, ttl time.Duration) (string, error) {
	if len(secret) < 32 {
		return "", errors.New("tenant signing secret must contain at least 32 bytes")
	}
	input, err := a.signingInput(ttl)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(input))
	return input + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

// Validate checks the exact scope, lifetime and encoded transport size without
// a signing key. A control plane can reject unusable grants before publication.
func (a TenantGatewayAssertion) Validate(ttl time.Duration) error {
	_, err := a.signingInput(ttl)
	return err
}

func (a TenantGatewayAssertion) signingInput(ttl time.Duration) (string, error) {
	if _, err := a.Principal(); err != nil {
		return "", err
	}
	if ttl < time.Second || ttl > 5*time.Minute || a.Revision == 0 || a.Revision > math.MaxInt64 || len(a.ReadTables) == 0 || len(a.ReadTables) > 128 {
		return "", errors.New("invalid tenant assertion scope or lifetime")
	}
	ops := make(map[string][]string, len(a.ReadTables))
	for _, name := range a.ReadTables {
		if !tenantKeyValid(name) || strings.Contains(name, "*") || strings.TrimSpace(name) != name || ops[name] != nil {
			return "", errors.New("expected unique, literal tenant tables")
		}
		ops[name] = []string{"read"}
	}
	now := time.Now().Unix()
	claims := map[string]any{
		"iss": a.Issuer, "sub": a.Subject, "aud": "antfly:tenant", "principal_kind": "user",
		"auth_revision": a.Revision, "iat": now, "exp": now + int64(ttl/time.Second),
		"metadata": map[string]string{"tenant_id": a.TenantID}, "table_operations": ops,
	}
	if a.WriteTableID != 0 || a.WriteTable != "" {
		if a.WriteTableID == 0 || ops[a.WriteTable] == nil {
			return "", errors.New("missing readable SQL write target or physical ID")
		}
		ops[a.WriteTable] = []string{"read", "write"}
		claims["tenant_sql_write_table_id"] = strconv.FormatUint(a.WriteTableID, 10)
	}
	body, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	encode := base64.RawURLEncoding.EncodeToString
	input := encode([]byte(`{"alg":"HS256","typ":"JWT"}`)) + "." + encode(body)
	if len(input)+1+base64.RawURLEncoding.EncodedLen(sha256.Size) > 4096 {
		return "", errors.New("tenant assertion exceeds gateway transport limit")
	}
	return input, nil
}

var ErrTenantGrantNotFound = errors.New("tenant grant not found")

// ErrTenantGrantConflict indicates a stale revision or a failed version check.
var ErrTenantGrantConflict = errors.New("tenant grant revision or version conflict")

// TenantGatewayGrant controls the base credential only. Stage knowledge and
// issue its evidence ACL separately after activating a new revision.
type TenantGatewayGrant struct {
	Revision         uint64
	GrantEpoch       uint64
	AudienceID       string
	GatewaySQLWrites bool
	// Withdrawn is the complete set of evidence exclusions for this revision.
	Withdrawn []string
}

func (id TenantGatewayIdentity) grantKey() (string, error) {
	p, err := id.Principal()
	if err != nil {
		return "", err
	}
	return TenantGrantKey(id.TenantID, p)
}

// GetTenantGatewayGrant returns the private document and its CAS version.
// A disabled grant remains readable to the operator as a revision watermark.
func (c *AntflyClient) GetTenantGatewayGrant(ctx context.Context, id TenantGatewayIdentity) (TenantGrant, uint64, error) {
	key, err := id.grantKey()
	if err != nil {
		return TenantGrant{}, 0, err
	}
	return c.publicationGrant(ctx, key)
}

// SetTenantGatewayGrant uses expectedVersion zero for create only. A new
// revision starts with no publication or ancillary capabilities.
func (c *AntflyClient) SetTenantGatewayGrant(ctx context.Context, id TenantGatewayIdentity, expectedVersion uint64, g TenantGatewayGrant) (uint64, error) {
	if !tenantKeyValid(g.AudienceID) {
		return 0, errors.New("invalid tenant audience")
	}
	if len(g.Withdrawn) > 128 {
		return 0, errors.New("too many tenant evidence withdrawals")
	}
	for _, evidence := range g.Withdrawn {
		if !tenantKeyValid(evidence) {
			return 0, errors.New("invalid tenant evidence withdrawal")
		}
	}
	return c.changeGatewayGrant(ctx, id, expectedVersion, TenantGrant{
		Enabled: true, Revision: g.Revision, AudienceID: g.AudienceID, GrantEpoch: g.GrantEpoch,
		GatewaySQLWrites: g.GatewaySQLWrites, Withdrawn: g.Withdrawn,
	})
}

// RevokeTenantGatewayGrant writes a disabled tombstone. It can also fence an
// absent credential against a delayed create by using expectedVersion zero.
func (c *AntflyClient) RevokeTenantGatewayGrant(ctx context.Context, id TenantGatewayIdentity, expectedVersion, revision, epoch uint64) (uint64, error) {
	return c.changeGatewayGrant(ctx, id, expectedVersion, TenantGrant{Revision: revision, GrantEpoch: epoch})
}

func (c *AntflyClient) changeGatewayGrant(ctx context.Context, id TenantGatewayIdentity, expected uint64, next TenantGrant) (uint64, error) {
	key, err := id.grantKey()
	if err != nil {
		return 0, err
	}
	if next.Revision == 0 || next.Revision > math.MaxInt64 {
		return 0, ErrTenantGrantConflict
	}
	if expected != 0 {
		current, v, err := c.publicationGrant(ctx, key)
		if err != nil {
			return 0, err
		}
		if v != expected || current.Revision >= next.Revision || current.GrantEpoch > next.GrantEpoch {
			return 0, ErrTenantGrantConflict
		}
	}
	return c.replaceTenantGrant(ctx, key, expected, next)
}
