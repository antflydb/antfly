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
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"unicode/utf8"
)

const maxTenantDocumentKeyBytes = 1024

// TenantPartition provides a tenant-leading key layout for document tables.
// It is independent of authorization. The caller still needs a table policy.
// Use the same partition for reads, deletes, updates and inserts.
type TenantPartition struct{ prefix, tenantID string }

func NewTenantPartition(tenantID string) (TenantPartition, error) {
	if len(tenantID) == 0 || len(tenantID) > 256 || !utf8.ValidString(tenantID) || strings.ContainsRune(tenantID, 0) {
		return TenantPartition{}, errors.New("invalid tenant ID")
	}
	// Raw URL encoding never emits the '/' delimiter. In particular "a"
	// and "a/b" cannot have overlapping key ranges.
	return TenantPartition{tenantID: tenantID, prefix: "t/" + base64.RawURLEncoding.EncodeToString([]byte(tenantID)) + "/"}, nil
}

// Key returns a stable physical key, including for arbitrary binary local IDs.
func (p TenantPartition) Key(localID string) (string, error) {
	if p.prefix == "" || localID == "" {
		return "", errors.New("tenant partition and document ID are required")
	}
	// Check the remaining encoded space before allocating the suffix.
	if len(localID) > base64.RawURLEncoding.DecodedLen(maxTenantDocumentKeyBytes-len(p.prefix)) {
		return "", errors.New("encoded tenant document key exceeds 1024 bytes")
	}
	return p.prefix + base64.RawURLEncoding.EncodeToString([]byte(localID)), nil
}

// Scan narrows a ScanKeys request to this partition. Existing bounds, including
// continuation keys, must belong to it. Never replace a narrower caller range.
func (p TenantPartition) Scan(req ScanKeysRequest) (ScanKeysRequest, error) {
	if p.prefix == "" {
		return ScanKeysRequest{}, errors.New("tenant partition is required")
	}
	end := strings.TrimSuffix(p.prefix, "/") + "0" // '/' + 1
	if req.From == "" {
		req.From = p.prefix
		req.InclusiveFrom = true
	}
	if req.To == "" {
		req.To = end
		req.ExclusiveTo = true
	}
	if !strings.HasPrefix(req.From, p.prefix) || !(strings.HasPrefix(req.To, p.prefix) || req.To == end && req.ExclusiveTo) || req.From > req.To {
		return ScanKeysRequest{}, errors.New("scan bounds outside tenant partition")
	}
	return req, nil
}

var tenantIdentifier = regexp.MustCompile("^[a-z_][a-z0-9_]{0,62}$")

// TenantPolicyRequest translates a restrictive JSON policy to one SQL
// definition request. Execute it with ExecuteSQL. Creating a definition does
// not publish it, enable RLS or grant any access. Never interpolate claim
// values into the statement.
func TenantPolicyRequest(table string, policy []byte) (SQLRequest, error) {
	var invalid = errors.New("expected a restrictive tenant policy for all four operations")
	if !tenantIdentifier.MatchString(table) || len(policy) > 16384 || !utf8.Valid(policy) {
		return SQLRequest{}, invalid
	}
	// JSON objects are case sensitive. Decode tokens to reject duplicates,
	// including escaped duplicates, before converting the object to a map.
	decoder := json.NewDecoder(bytes.NewReader(policy))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return SQLRequest{}, invalid
	}
	seen := map[string]bool{}
	var name, column string
	for decoder.More() {
		token, err := decoder.Token()
		field, ok := token.(string)
		if err != nil || !ok || seen[field] {
			return SQLRequest{}, invalid
		}
		seen[field] = true
		switch field {
		case "name":
			if decoder.Decode(&name) != nil || !tenantIdentifier.MatchString(name) {
				return SQLRequest{}, invalid
			}
		case "mode":
			if token, err := decoder.Token(); err != nil || token != "restrictive" {
				return SQLRequest{}, invalid
			}
		case "operations":
			var ops []string
			if decoder.Decode(&ops) != nil || len(ops) != 4 {
				return SQLRequest{}, invalid
			}
			required := map[string]bool{"select": true, "insert": true, "update": true, "delete": true}
			for _, op := range ops {
				if !required[op] {
					return SQLRequest{}, invalid
				}
				delete(required, op)
			}
		case "using", "with_check":
			for i, expected := range []any{json.Delim('{'), "term", json.Delim('{'), nil, json.Delim('{'), "$auth", "metadata.tenant_id", json.Delim('}'), json.Delim('}'), json.Delim('}')} {
				token, err := decoder.Token()
				if i == 3 {
					field, ok := token.(string)
					if !ok || !tenantIdentifier.MatchString(field) || column != "" && field != column {
						return SQLRequest{}, invalid
					}
					column = field
					expected = field
				}
				if err != nil || token != expected {
					return SQLRequest{}, invalid
				}
			}
		default:
			return SQLRequest{}, invalid
		}
	}
	if token, err := decoder.Token(); err != nil || token != json.Delim('}') || len(seen) != 5 {
		return SQLRequest{}, invalid
	}
	if _, err := decoder.Token(); err != io.EOF {
		return SQLRequest{}, invalid
	}
	return tenantDefinition(table, column, name)
}

// EnableTenantIsolation creates a mandatory boundary and enables RLS.
// Keep the table private until both DDL operations have published. This
// does not add a permissive policy or widen an existing role's privileges.
func (c *AntflyClient) EnableTenantIsolation(ctx context.Context, table, column string) error {
	request, err := tenantDefinition(table, column, "tenant_boundary")
	if err != nil {
		return err
	}
	if _, err = c.ExecuteSQL(ctx, request); err != nil {
		return fmt.Errorf("create tenant boundary: %w", err)
	}
	if _, err = c.ExecuteSQL(ctx, SQLRequest{Statement: fmt.Sprintf(`ALTER TABLE "%s" ENABLE ROW LEVEL SECURITY`, table)}); err != nil {
		return fmt.Errorf("enable row security after creating tenant_boundary: %w", err)
	}
	return nil
}

func tenantDefinition(table, column, name string) (SQLRequest, error) {
	if !tenantIdentifier.MatchString(table) || !tenantIdentifier.MatchString(column) || !tenantIdentifier.MatchString(name) {
		return SQLRequest{}, errors.New("invalid tenant policy identifier")
	}
	check := "tenant_id = auth_attribute('tenant_id')"
	if column != "tenant_id" {
		check = fmt.Sprintf(`"%s" = auth_attribute('tenant_id')`, column)
	}
	return SQLRequest{Statement: fmt.Sprintf("CREATE POLICY \"%s\" ON \"%s\" AS RESTRICTIVE FOR ALL TO PUBLIC USING (%s) WITH CHECK (%s)", name, table, check, check)}, nil
}
