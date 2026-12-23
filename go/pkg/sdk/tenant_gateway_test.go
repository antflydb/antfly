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
	"flag"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

func TestTenantGatewayScope(t *testing.T) {
	key := []byte(strings.Repeat("a", 32))
	id := TenantGatewayIdentity{"example", "member", "alpha"}
	a := TenantGatewayAssertion{id, 7, []string{"orders", "items"}, "orders", math.MaxUint64}
	token, err := a.Sign(key, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.Split(token, ".")[1])
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Target string              `json:"tenant_sql_write_table_id"`
		Tables map[string][]string `json:"table_operations"`
	}
	if err = json.Unmarshal(raw, &got); err != nil || got.Target != "18446744073709551615" || strings.Join(got.Tables["orders"], ",") != "read,write" || strings.Join(got.Tables["items"], ",") != "read" {
		t.Fatal("unexpected signed scope", err)
	}
	for _, bad := range []TenantGatewayAssertion{
		{}, {id, 1, nil, "", 0}, {id, 1, []string{"*"}, "", 0}, {id, 1, []string{"abc", "abc"}, "", 0},
		{id, 0, []string{"a"}, "", 0}, {id, 1, []string{"a"}, "a", 0}, {id, 1, []string{"a"}, "b", 3},
		{id, math.MaxUint64, []string{"a"}, "", 0}, {TenantGatewayIdentity{"a:b", "c", "d"}, 1, []string{"a"}, "", 0},
	} {
		if _, err := bad.Sign(key, time.Minute); err == nil || bad.Validate(time.Minute) == nil {
			t.Fatal("accepted invalid assertion", bad)
		}
	}
	if err := a.Validate(time.Minute); err != nil {
		t.Fatal(err)
	}
	wide := a
	wide.ReadTables = []string{"orders"}
	for i := 0; i < 12; i++ {
		wide.ReadTables = append(wide.ReadTables, strings.Repeat("a", 240)+string(rune('a'+i)))
	}
	if _, err := wide.Sign(key, time.Minute); err == nil || wide.Validate(time.Minute) == nil {
		t.Fatal("accepted an assertion too large for the wire")
	}
	if _, err := a.Sign(key, 301*time.Second); err == nil {
		t.Fatal("accepted overlong assertion")
	}
	if _, err := a.Sign(key[:31], time.Minute); err == nil {
		t.Fatal("accepted short key")
	}
}

func TestTenantGatewayDiscovery(t *testing.T) {
	h := http.Header{}
	for _, value := range []string{"", `{"version":1}`, `{"version":2}`, `{"version":1,"version":1}`, `{"version":1,"grants_table_id":-1}`} {
		h.Set(TenantGatewayHeader, value)
		if _, err := ParseTenantGatewayCapabilities(h); err == nil {
			t.Fatal("accepted invalid version", value)
		}
	}
	raw, _ := json.Marshal(TenantGatewayCapabilities{Version: 1, GrantsTableID: math.MaxUint64, GrantEpoch: 42})
	h.Set(TenantGatewayHeader, string(raw))
	h.Set(TenantPlacementHeader, strings.Repeat("a", 64))
	got, err := ParseTenantGatewayCapabilities(h)
	if err != nil || got.GrantsTableID != math.MaxUint64 || got.GrantEpoch != 42 || got.PlacementRevision != strings.Repeat("a", 64) {
		t.Fatal(got, err)
	}
	if got.WriterVersion != 0 || got.RankedSQL != TenantRankedSQLUnknown {
		t.Fatal(got)
	}
	for _, want := range []TenantRankedSQLState{TenantRankedSQLPending, TenantRankedSQLReady} {
		h.Set(TenantRankedSQLHeader, string(want))
		if got, err := ParseTenantGatewayCapabilities(h); err != nil || got.RankedSQL != want {
			t.Fatal(got, err)
		}
	}
	for _, values := range [][]string{{""}, {"0"}, {"2"}, {"1, pending"}, {"1", "1"}, {"pending", "1"}} {
		h.Del(TenantRankedSQLHeader)
		for _, v := range values {
			h.Add(TenantRankedSQLHeader, v)
		}
		if _, err := ParseTenantGatewayCapabilities(h); err == nil {
			t.Fatal("accepted invalid ranked SQL state", values)
		}
	}
	h.Del(TenantRankedSQLHeader)
	h.Set(TenantWriterHeader, "1")
	if modern, err := ParseTenantGatewayCapabilities(h); err != nil || modern.WriterVersion != 1 {
		t.Fatal(modern, err)
	}
	h.Add(TenantWriterHeader, "1")
	if _, err := ParseTenantGatewayCapabilities(h); err == nil {
		t.Fatal("accepted duplicate writer version")
	}
	h.Set(TenantWriterHeader, "2")
	if _, err := ParseTenantGatewayCapabilities(h); err == nil {
		t.Fatal("accepted unknown writer version")
	}
	h.Del(TenantWriterHeader)
	h.Add(TenantPlacementHeader, strings.Repeat("b", 64))
	if _, err := ParseTenantGatewayCapabilities(h); err == nil {
		t.Fatal("accepted ambiguous placement revision")
	}
	h.Del(TenantPlacementHeader)
	h.Add(TenantGatewayHeader, string(raw))
	if _, err := ParseTenantGatewayCapabilities(h); err == nil {
		t.Fatal("accepted ambiguous profile")
	}
}

// TestTenantGatewayNative runs against a disposable loopback fixture created
// by the native e2e suite. No signing material is passed on the command line.
func TestTenantGatewayNative(t *testing.T) {
	args := flag.Args()
	if len(args) != 2 || args[0] != "tenant-gateway" {
		t.Skip("requires native gateway fixture")
	}
	ctx := t.Context()
	admin := tenantFixtureClient(t, args[1], "admin", os.Getenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"))
	cap, err := admin.TenantGatewayCapabilities(ctx)
	if err != nil || cap.GrantsTableID == 0 {
		t.Fatal(cap, err)
	}
	id := TenantGatewayIdentity{os.Getenv("ANTFLY_TRUSTED_PRINCIPAL_ISSUER"), "sdk-reader", "t0"}
	if _, _, err := admin.GetTenantGatewayGrant(ctx, id); !errors.Is(err, ErrTenantGrantNotFound) {
		t.Fatalf("expected absent grant: %v", err)
	}
	grant := TenantGatewayGrant{Revision: 2, AudienceID: "blue", GrantEpoch: cap.GrantEpoch, Withdrawn: []string{"memo"}}
	v, err := admin.SetTenantGatewayGrant(ctx, id, 0, grant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.SetTenantGatewayGrant(ctx, id, 0, grant); !errors.Is(err, ErrTenantGrantConflict) {
		t.Fatal("expected duplicate create conflict", err)
	}
	if _, err := admin.SetTenantGatewayGrant(ctx, id, v, grant); !errors.Is(err, ErrTenantGrantConflict) {
		t.Fatal("revision reused", err)
	}
	issue := func(tenant string, rev uint64) *AntflyClient {
		subject := id
		subject.TenantID = tenant
		a := TenantGatewayAssertion{TenantGatewayIdentity: subject, Revision: rev, ReadTables: []string{"tenant_docs"}}
		token, err := a.Sign([]byte(os.Getenv("ANTFLY_TRUSTED_PRINCIPAL_SECRET")), time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		c, err := NewAntflyClientWithOptions(args[1], oapi.WithHTTPClient(&http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}), oapi.WithRequestEditorFn(func(_ context.Context, r *http.Request) error { r.Header.Set(TenantPrincipalHeader, token); return nil }))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	check := func(c *AntflyClient, allowed bool) {
		t.Helper()
		resp, err := c.ExecuteSQL(ctx, SQLRequest{Statement: "SELECT account, label FROM tenant_docs"})
		if !allowed {
			var sqlErr *SQLExecutionError
			if !errors.As(err, &sqlErr) || sqlErr.StatusCode != http.StatusForbidden {
				t.Fatalf("expected denial, got %v", err)
			}
			return
		}
		if err != nil || len(resp.Rows) != 1 || string(resp.Rows[0][0]) != `"t0"` {
			t.Fatalf("unexpected scoped rows %v %v", resp, err)
		}
	}
	reader := issue("t0", 2)
	check(reader, true)
	check(issue("t1", 2), false)
	tombstone, err := admin.RevokeTenantGatewayGrant(ctx, id, v, 3, cap.GrantEpoch)
	if err != nil {
		t.Fatal(err)
	}
	check(reader, false)
	grant.Revision = 4
	if _, err := admin.SetTenantGatewayGrant(ctx, id, v, grant); !errors.Is(err, ErrTenantGrantConflict) {
		t.Fatal("stale update", err)
	}
	if _, err := admin.SetTenantGatewayGrant(ctx, id, tombstone, grant); err != nil {
		t.Fatal(err)
	}
	check(reader, false)
	check(issue("t0", 4), true)
}

func TestTenantGatewayVersionConflict(t *testing.T) {
	id := TenantGatewayIdentity{Issuer: "example", Subject: "user", TenantID: "a"}
	for _, tc := range []struct {
		response string
		conflict bool
	}{
		{`{"status":"aborted","conflict":{"kind":"version_conflict"}}`, true},
		{`{"status":"aborted","conflict":{"kind":"topology_changed"}}`, false},
		{`{"status":"aborted"}`, false},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(tc.response))
		}))
		c := tenantFixtureClient(t, server.URL, "operator", "fixture")
		_, err := c.RevokeTenantGatewayGrant(t.Context(), id, 0, 2, 1)
		server.Close()
		if err == nil || errors.Is(err, ErrTenantGrantConflict) != tc.conflict {
			t.Fatalf("response %s: %v", tc.response, err)
		}
	}
}
