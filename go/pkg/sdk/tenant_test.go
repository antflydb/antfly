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
	"strings"
	"testing"
)

func TestTenantPartition(t *testing.T) {
	for _, bad := range []string{"", "\x00", strings.Repeat("z", 257)} {
		if _, err := NewTenantPartition(bad); err == nil {
			t.Fatal("invalid partition")
		}
	}
	a, _ := NewTenantPartition("a")
	b, _ := NewTenantPartition("a/b")
	id, err := a.Key("same")
	if err != nil {
		t.Fatal(err)
	}
	other, _ := b.Key("same")
	req, err := a.Scan(ScanKeysRequest{Limit: 12, Fields: []string{"title"}})
	if err != nil || id < req.From || id >= req.To || other >= req.From && other < req.To || !req.ExclusiveTo || req.Limit != 12 || req.Fields[0] != "title" {
		t.Fatalf("range %+v: %v", req, err)
	}
	req.From = id
	req.InclusiveFrom = false
	page, err := a.Scan(req)
	if err != nil || page.InclusiveFrom || page.From != id {
		t.Fatal("pagination lost its lower bound")
	}
	req.From = other
	if _, err := a.Scan(req); err == nil {
		t.Fatal("foreign continuation")
	}
	if _, err := (TenantPartition{}).Scan(ScanKeysRequest{}); err == nil {
		t.Fatal("unbounded scan")
	}
}

func TestTenantPartitionKeyLimit(t *testing.T) {
	// A 256-byte tenant leaves 679 bytes for the unpadded base64url suffix.
	p, err := NewTenantPartition(strings.Repeat("t", 256))
	if err != nil {
		t.Fatal(err)
	}
	local := strings.Repeat("x", 509)
	key, err := p.Key(local)
	if err != nil || len(key) != 1024 || !validArchiveKey(p, key) {
		t.Fatalf("maximum key has length %d, error %v", len(key), err)
	}
	if _, err := p.Key(local + "x"); err == nil {
		t.Fatal("accepted an oversized physical key")
	}
}

func TestTenantPolicyRequest(t *testing.T) {
	const policy = `{"name":"tenant_boundary","mode":"restrictive","operations":["select","insert","delete","update"],
        "using":{"term":{"tenant_id":{"$auth":"metadata.tenant_id"}}},
        "with_check":{"term":{"tenant_id":{"$auth":"metadata.tenant_id"}}}}`
	req, err := TenantPolicyRequest("documents", []byte(policy))
	if err != nil || req.Statement != `CREATE POLICY "tenant_boundary" ON "documents" AS RESTRICTIVE FOR ALL TO PUBLIC USING (tenant_id = auth_attribute('tenant_id')) WITH CHECK (tenant_id = auth_attribute('tenant_id'))` {
		t.Fatalf("%s %v", req.Statement, err)
	}
	if _, err := TenantPolicyRequest("x; DROP TABLE y", []byte(policy)); err == nil {
		t.Fatal("unsafe table")
	}
	for _, bad := range []string{
		policy + "{}",
		strings.Replace(policy, "restrictive", "permissive", 1),
		strings.Replace(policy, "select", "update", 1),
		strings.Replace(policy, "metadata.tenant_id", "headers.tenant_id", 1),
		strings.Replace(policy, `"name":`, `"name":"other","name":`, 1),
		strings.Replace(policy, `"term":`, `"term":{},"term":`, 1),
		strings.Replace(policy, "with_check", "where", 1),
	} {
		if _, err := TenantPolicyRequest("documents", []byte(bad)); err == nil {
			t.Fatal(bad)
		}
	}
}
