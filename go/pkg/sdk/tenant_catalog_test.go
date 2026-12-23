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
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"slices"
	"strings"
	"testing"
	"time"
)

// Exercise the same bounded topology observation a controller uses.
func TestTenantPoolNative(t *testing.T) {
	args := flag.Args()
	if len(args) != 3 || args[0] != "tenant-pool" {
		t.Skip("requires the native reserved pool fixture")
	}
	admin := tenantFixtureClient(t, args[1], "admin", os.Getenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"))
	var plan struct {
		Whole   map[uint64]uint32
		Spans   map[uint64]uint32
		Pool    []uint64
		QuePaxa bool
	}
	if err := json.Unmarshal([]byte(args[2]), &plan); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(45 * time.Second)
	for {
		view, err := admin.TenantPlacementTopology(t.Context())
		if err == nil {
			err = CheckTenantFamily(view, "t0", plan.Spans, plan.Whole, plan.Pool, plan.QuePaxa)
		}
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// The native cutover fixture consumes these requests after the SDK returns.
func TestTenantPlacementNative(t *testing.T) {
	args := flag.Args()
	if len(args) != 3 || args[0] != "tenant-placement" {
		t.Skip("requires the native placement fixture")
	}
	admin := tenantFixtureClient(t, args[1], "admin", os.Getenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"))
	var plan TenantPlacementPlan
	if err := json.Unmarshal([]byte(args[2]), &plan); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if err := admin.ApplyTenantPlacement(t.Context(), plan); err != nil {
			t.Fatalf("publish attempt %d: %v", i+1, err)
		}
	}
	if err := admin.SetTenantPlacement(t.Context(), plan.TenantID, plan.Mode, &plan.Generation); err != nil {
		t.Fatal(err)
	}
	status, err := admin.ShowTenantPlacement(t.Context(), plan.TenantID)
	if err != nil || len(status) != len(plan.Targets) || status[0].Generation != plan.Generation || status[0].Mode != plan.Mode || status[0].Owner != "shared" {
		t.Fatalf("placement readback: %v, %v", status, err)
	}
	for _, target := range plan.Targets {
		group, err := admin.ShowTenantPlacementForRoot(t.Context(), plan.TenantID, target.Root)
		if err != nil || !slices.Equal(group, status) {
			t.Fatalf("incomplete group for source %d: %v, %v", target.Root, group, err)
		}
	}
	plan.Mode = "shared"
	if err := admin.ApplyTenantPlacement(t.Context(), plan); !errors.Is(err, ErrPlacementConflict) {
		t.Fatalf("expected a same-generation conflict, got %v", err)
	}
}

func TestTenantPlacementStatements(t *testing.T) {
	request, err := TenantKeyRequest("documents", "account")
	if err != nil || request.Statement != `ALTER TABLE "documents" SET TENANT KEY ("account")` {
		t.Fatal(request, err)
	}
	barrier, err := TenantMigrationKeyRequest("documents", "account")
	if err != nil || barrier.Statement != request.Statement+" FOR MIGRATION" {
		t.Fatal(barrier, err)
	}
	for _, key := range []string{"_id", "a, b", "account); SELECT 1", ""} {
		if _, err := TenantKeyRequest("docs", key); err == nil {
			t.Fatal(key)
		}
	}
	c := new(AntflyClient)
	if c.SetTenantPlacement(t.Context(), "a", "shared'; SELECT 1", nil) == nil {
		t.Fatal("unexpected SQL mode")
	}
	for _, worker := range []string{"", "basic:u' OR true", "basic:", "root", "api-key:k\n"} {
		if c.SetTenantMigration(t.Context(), "t0", "docs", "running", worker, 0) == nil {
			t.Fatal(worker)
		}
	}
	if _, err := rekeyRequest("t0", "docs; DROP TABLE docs"); err == nil {
		t.Fatal("unsafe relation")
	}
	if _, err := c.ShowTenantPlacement(t.Context(), ""); err == nil {
		t.Fatal("missing tenant")
	}
}

func TestTenantMigrationTablePin(t *testing.T) {
	if err := new(AntflyClient).SetTenantMigrationAt(t.Context(), "t0", "docs", "running", "basic:move", 0, 0); !errors.Is(err, ErrPlacementConflict) {
		t.Fatalf("empty pin: %v", err)
	}
	for _, pinned := range []bool{false, true} {
		want := `ALTER TENANT $1 SET MIGRATION ON "docs" = 'running' USING 'basic:move'`
		if pinned {
			want += " AT 18446744073709551615"
		}
		want += " IF GENERATION 0"
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req SQLRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Statement != want || len(req.Parameters) != 1 || string(req.Parameters[0]) != `"t0"` {
				t.Errorf("unexpected statement %v, %v", req, err)
			}
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"command_tag":"ALTER TENANT","columns":[],"rows":[],"mutation_outcome":"committed","rows_affected":0}`)
		}))
		t.Cleanup(server.Close)
		c, err := NewAntflyClient(server.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		if pinned {
			err = c.SetTenantMigrationAt(t.Context(), "t0", "docs", "running", "basic:move", ^uint64(0), 0)
		} else {
			err = c.SetTenantMigration(t.Context(), "t0", "docs", "running", "basic:move", 0)
		}
		c.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestTenantMaintenanceSQL(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var call SQLRequest
		if json.NewDecoder(r.Body).Decode(&call) != nil || call.Statement != "SHOW TENANT MAINTENANCE" || len(call.Parameters) != 0 {
			t.Error("unexpected maintenance statement")
		}
		w.Header().Set("Content-Type", "application/json")
		data, _ := json.Marshal(`{"raft_bytes":18446744073709551615,"lsm_wal_bytes":23,"throttled":4}`)
		fmt.Fprintf(w, `{"command_tag":"SHOW","columns":[{"name":"maintenance","type":"string"}],"rows":[[%s]],"rows_affected":0}`, data)
	}))
	defer server.Close()
	c, err := NewAntflyClient(server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	v, err := c.ShowTenantMaintenance(t.Context())
	if err != nil || v.RaftBytes != ^uint64(0) || v.LSMWALBytes != 23 || v.Throttled != 4 {
		t.Fatal(v, err)
	}
}

func TestTenantPlacementSQL(t *testing.T) {
	const tenant = "O'Neill / east"
	const rows = `[{"root":"1","target":"18446744073709551615","generation":"8","mode":"automatic","owner":"shared","epoch":"0"}]`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var call SQLRequest
		if err := json.NewDecoder(r.Body).Decode(&call); err != nil {
			t.Error(err)
			return
		}
		var got string
		if len(call.Parameters) != 1 || json.Unmarshal(call.Parameters[0], &got) != nil || got != tenant || strings.Contains(call.Statement, tenant) {
			t.Error("expected a bound tenant")
		}
		w.Header().Set("Content-Type", "application/json")
		if call.Statement == "SHOW TENANT $1 PLACEMENT" || call.Statement == "SHOW TENANT $1 PLACEMENT AT 1" || call.Statement == "SHOW TENANT $1 PLACEMENT AT 18446744073709551615" {
			data, _ := json.Marshal(rows)
			fmt.Fprintf(w, `{"command_tag":"SHOW","columns":[{"name":"placement","type":"string"}],"rows":[[%s]],"rows_affected":0}`, data)
			return
		}
		if call.Statement != "ALTER TENANT $1 SET PLACEMENT = 'dedicated' IF GENERATION 8" {
			t.Errorf("unexpected statement %s", call.Statement)
		}
		fmt.Fprint(w, `{"command_tag":"ALTER TENANT","columns":[],"rows":[],"mutation_outcome":"committed","rows_affected":0}`)
	}))
	defer server.Close()
	c, err := NewAntflyClient(server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	state, err := c.ShowTenantPlacement(t.Context(), tenant)
	if err != nil || len(state) != 1 || state[0].Target != ^uint64(0) {
		t.Fatal(state, err)
	}
	if group, err := c.ShowTenantPlacementForRoot(t.Context(), tenant, 1); err != nil || !slices.Equal(group, state) {
		t.Fatal(group, err)
	}
	if _, err := c.ShowTenantPlacementForRoot(t.Context(), tenant, 0); err == nil {
		t.Fatal("accepted an unspecified source")
	}
	if _, err := c.ShowTenantPlacementForRoot(t.Context(), tenant, ^uint64(0)); !errors.Is(err, ErrPlacementConflict) {
		t.Fatal("accepted an unrelated group", err)
	}
	if err := c.SetTenantPlacement(t.Context(), tenant, "dedicated", &state[0].Generation); err != nil {
		t.Fatal(err)
	}
}

func TestTenantMappingLifecycle(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request SQLRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch request.Statement {
		case `SHOW TENANT $1 MIGRATION ON "docs" MAPPINGS $2 AT 17 IF GENERATION 4`:
			var cursor string
			if len(request.Parameters) != 2 || json.Unmarshal(request.Parameters[1], &cursor) != nil {
				t.Error("cursor must be bound")
				return
			}
			page := TenantMappingPage{TableID: 17, Generation: 4, Mappings: []TenantIDTranslation{{Old: strings.Repeat("x", 4096), New: "t/YQ/new"}}, Next: "next", PageBytes: 4200}
			switch cursor {
			case "next":
				page.Mappings = []TenantIDTranslation{}
				page.Next = ""
				page.PageBytes = 0
			case "bad-id":
				page.TableID++
			case "bad-generation":
				page.Generation++
			case "bad-prefix":
				page.Mappings[0].New = "t/Yg/new"
			case "bad-progress":
				page.Next = cursor
			case "bad-duplicate":
				page.Mappings = append(page.Mappings, page.Mappings[0])
			}
			wire, _ := json.Marshal(page)
			raw, _ := json.Marshal(string(wire))
			fmt.Fprintf(w, `{"command_tag":"SHOW","columns":[{"name":"migration","type":"string"}],"rows":[[%s]],"rows_affected":0}`, raw)
		case `ALTER TENANT $1 SET MIGRATION ON "docs" = 'acknowledged' RETAIN 3600 AT 17 IF GENERATION 4`, `ALTER TENANT $1 SET MIGRATION ON "docs" = 'collect' AT 17 IF GENERATION 5`:
			fmt.Fprint(w, `{"command_tag":"ALTER TENANT","mutation_outcome":"committed","columns":[],"rows":[],"rows_affected":0}`)
		default:
			t.Errorf("unexpected statement %q", request.Statement)
		}
	}))
	defer server.Close()
	client, err := NewAntflyClient(server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx := t.Context()
	for _, cursor := range []string{"", "next", "bad-id", "bad-generation", "bad-prefix", "bad-progress", "bad-duplicate"} {
		page, err := client.ExportTenantMappings(ctx, "a", "docs", 17, 4, cursor)
		if strings.HasPrefix(cursor, "bad") != (err != nil) || (cursor == "" && len(page.Mappings) != 1) {
			t.Fatalf("%q: %v", cursor, err)
		}
	}
	if err := client.AcknowledgeTenantMappings(ctx, "a", "docs", 17, 4, 3600); err != nil {
		t.Fatal(err)
	}
	if err := client.CollectTenantMappings(ctx, "a", "docs", 17, 5); err != nil {
		t.Fatal(err)
	}
	if client.AcknowledgeTenantMappings(ctx, "a", "docs", 17, 4, 0) == nil || client.CollectTenantMappings(ctx, "a", "docs", 17, 0) == nil {
		t.Fatal("invalid decision submitted")
	}
}

func TestTenantRekeyMapping(t *testing.T) {
	const old = "id' with spaces"
	cases := []struct {
		response string
		valid    bool
		found    bool
	}{
		{`{"table_id":"17","new_id":"t/YQ/Yg"}`, true, true},
		{`{"table_id":"17","new_id":null}`, true, false},
		{`{"table_id":"17","new_id":"t/Yg/Yg"}`, false, false},
		{`{"table_id":"17","new_id":"t/YQ/x/y"}`, false, false},
		{`{"table_id":"17"}`, false, false},
		{`{"table_id":"17","new_id":null,"new_id":"t/YQ/Yg"}`, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.response, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var call SQLRequest
				var id string
				if json.NewDecoder(r.Body).Decode(&call) != nil || call.Statement != `SHOW TENANT $1 MIGRATION ON "docs" KEY $2` || len(call.Parameters) != 2 || json.Unmarshal(call.Parameters[1], &id) != nil || id != old {
					t.Error("expected a bound legacy id")
				}
				raw, _ := json.Marshal(tc.response)
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"command_tag":"SHOW","columns":[{"name":"migration","type":"string"}],"rows":[[%s]],"rows_affected":0}`, raw)
			}))
			defer server.Close()
			client, err := NewAntflyClient(server.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			m, err := client.LookupTenantMigrationKey(t.Context(), "a", "docs", old)
			if (err == nil) != tc.valid || (m.NewID != nil) != tc.found || tc.valid && m.TableID != 17 {
				t.Fatal(m, err)
			}
		})
	}
}

func TestTenantWorkerNative(t *testing.T) {
	args := flag.Args()
	if len(args) != 3 || args[0] != "tenant-worker" {
		t.Skip("requires the native migration fixture")
	}
	admin := tenantFixtureClient(t, args[1], "admin", os.Getenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"))
	var spec TenantWorkerSpec
	if err := json.Unmarshal([]byte(args[2]), &spec); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	wrong := spec
	wrong.GrantsTableID++
	if _, err := admin.CreateTenantWorker(ctx, wrong); !errors.Is(err, ErrPlacementConflict) {
		t.Fatal(err)
	}
	v, err := admin.CreateTenantWorker(ctx, spec)
	if err != nil || v == 0 {
		t.Fatal(err)
	}
	if _, err := admin.CreateTenantWorker(ctx, spec); !errors.Is(err, ErrTenantGrantConflict) {
		t.Fatal(err)
	}
	tableID := spec.Tables["documents"]
	if err := admin.SetTenantMigrationAt(ctx, spec.TenantID, "documents", "running", spec.Worker, tableID^1, 0); err == nil {
		t.Fatal("accepted a different physical table at the same generation")
	}
	if err := admin.SetTenantMigrationAt(ctx, spec.TenantID, "documents", "running", spec.Worker, tableID, 0); err != nil {
		t.Fatal(err)
	}
	for i := 0; ; i++ {
		s, err := admin.ShowTenantMigration(ctx, spec.TenantID, "documents")
		if err != nil || s.TableID != spec.Tables["documents"] || s.Generation != 1 || i >= 100 {
			t.Fatal(s, err)
		}
		if s.Phase == "ready" {
			if s.RowsMoved != 1 {
				t.Fatal(s)
			}
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	if _, err := admin.RevokeTenantWorker(ctx, spec, v+1); !errors.Is(err, ErrTenantGrantConflict) {
		t.Fatal(err)
	}
	if _, err := admin.RevokeTenantWorker(ctx, spec, v); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.CreateTenantWorker(ctx, spec); !errors.Is(err, ErrTenantGrantConflict) {
		t.Fatal(err)
	}
}

func TestTenantWorkerValidation(t *testing.T) {
	for _, name := range []string{"admin", "api-key:db", "basic:admin", "basic:../other", "basic:", "basic:*"} {
		if _, _, err := (TenantWorkerSpec{TenantID: "store", Worker: name, GrantsTableID: 1}).grant(); err == nil {
			t.Fatal(name)
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			if strings.Contains(r.URL.Path, "/tenant_grants/") {
				http.NotFound(w, r)
				return
			}
			fmt.Fprintf(w, `{"table_id":"%d"}`, map[string]int{"docs": 1, "tenant_grants": 2}[path.Base(r.URL.Path)])
			return
		}
		if r.URL.Path != "/auth/v1/users/copy" {
			t.Error("unexpected grant creation", r.URL.Path)
		}
		w.WriteHeader(http.StatusConflict)
	}))
	defer srv.Close()
	c, err := NewAntflyClient(srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.CreateTenantWorker(t.Context(), TenantWorkerSpec{TenantID: "store", Worker: "basic:copy", Tables: map[string]uint64{"docs": 1}, GrantsTableID: 2, Rekey: true}); err == nil {
		t.Fatal("adopted existing account")
	}
}

func TestTenantPlacementRequiresConsistentOwners(t *testing.T) {
	for _, tc := range []struct {
		name, mode, a, b string
		group            bool
	}{
		{"mixed group", "dedicated", `{"partition":4,"epoch":1,"target":4,"moved_ms":1}`, "", true},
		{"foreign partition", "shared", `{"partition":9,"epoch":2,"target":1,"moved_ms":1}`, "", true},
		{"sealed retire", "retire", `{"partition":4,"epoch":1,"target":4,"moved_ms":1}`, "", false},
		{"active secondary", "indexes", `{"partition":4,"epoch":1,"target":4,"moved_ms":1}`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := TenantPlacementPlan{TenantID: "a", GrantsTableID: 7, Generation: 2, Mode: tc.mode, Text: tc.mode == "indexes", Worker: "basic:copy", Targets: []TenantPlacementTarget{{"a", "aa", 1, 4}}}
			if tc.group {
				plan.Targets = append(plan.Targets, TenantPlacementTarget{"b", "bb", 2, 5})
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method != "GET" {
					t.Error("published impossible placement")
					fmt.Fprint(w, `{"status":"committed"}`)
					return
				}
				if strings.Contains(r.URL.Path, "/tenant_grants/") {
					var owner string
					if strings.HasSuffix(r.URL.Path, "/handoff") {
						owner = tc.b
						if strings.Contains(r.URL.Path, "/c1/1/") {
							owner = tc.a
						}
					}
					if owner == "" {
						http.NotFound(w, r)
						return
					}
					w.Header().Set("X-Antfly-Version", "8")
					fmt.Fprint(w, owner)
					return
				}
				tables := map[string]uint64{"tenant_grants": 7, "a": 1, "aa": 4, "b": 2, "bb": 5}
				fmt.Fprintf(w, `{"table_id":"%d"}`, tables[path.Base(r.URL.Path)])
			}))
			defer srv.Close()
			c, err := NewAntflyClient(srv.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if err := c.ApplyTenantPlacement(t.Context(), plan); !errors.Is(err, ErrPlacementConflict) {
				t.Fatalf("wanted placement conflict, got %v", err)
			}
		})
	}
}

func TestTenantPlacementAlignOwners(t *testing.T) {
	// A requested group can race a move on one of its independent roots.
	// Retrying its full target set must preserve any groups already published.
	plan := TenantPlacementPlan{TenantID: "a", GrantsTableID: 7, Generation: 3, Mode: "shared", Worker: "basic:copy",
		Targets: []TenantPlacementTarget{{"c", "cc", 3, 6}, {"a", "aa", 1, 4}, {"b", "bb", 2, 5}}}
	group := []placementMember{{1, 4, "a"}, {2, 5, "b"}}
	for _, tc := range []struct {
		name                                string
		preserve, incomplete, mixed, commit bool
	}{
		{"plain grouped retry", false, false, false, false},
		{"align a group and one independent root", true, false, false, true},
		{"missing member record", true, true, false, false},
		{"mixed published owners", true, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var committed bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method != http.MethodGet {
					body, _ := io.ReadAll(r.Body)
					if !tc.commit || committed || bytes.Count(body, []byte(`"members":`)) != 2 || bytes.Count(body, []byte("/handoff")) != 3 || bytes.Count(body, []byte(`"generation":3`)) != 3 || bytes.Contains(body, []byte("preserve_groups")) {
						t.Errorf("unexpected group transaction: %s", body)
					}
					committed = true
					fmt.Fprint(w, `{"status":"committed"}`)
					return
				}
				if !strings.Contains(r.URL.Path, "/tenant_grants/") {
					tables := map[string]int{"a": 1, "b": 2, "c": 3, "aa": 4, "bb": 5, "cc": 6, "tenant_grants": 7}
					fmt.Fprintf(w, `{"table_id":"%d"}`, tables[path.Base(r.URL.Path)])
					return
				}
				for _, pair := range plan.Targets {
					if !strings.Contains(r.URL.Path, fmt.Sprintf("/c1/%d/", pair.Root)) || pair.Root == 3 {
						continue
					}
					w.Header().Set("X-Antfly-Version", "7")
					switch path.Base(r.URL.Path) {
					case "placement":
						if tc.incomplete && pair.Root == 2 {
							continue
						}
						_ = json.NewEncoder(w).Encode(placementRequest{Root: pair.Root, Target: pair.Target, Generation: 2, Worker: plan.Worker, Mode: "dedicated", Members: group})
						return
					case "handoff":
						if tc.mixed && pair.Root == 2 {
							continue
						}
						fmt.Fprintf(w, `{"partition":%d,"epoch":1,"target":%d}`, pair.Target, pair.Target)
						return
					}
				}
				http.NotFound(w, r)
			}))
			defer srv.Close()
			c, err := NewAntflyClient(srv.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			p := plan
			p.PreserveGroups = tc.preserve
			err = c.ApplyTenantPlacement(t.Context(), p)
			if committed != tc.commit || tc.commit && err != nil || !tc.commit && !errors.Is(err, ErrPlacementConflict) {
				t.Fatalf("commit=%v err=%v", committed, err)
			}
		})
	}
}

func TestTenantPlacementPublication(t *testing.T) {
	plan := TenantPlacementPlan{TenantID: "a/b", GrantsTableID: 7, Generation: 1, Mode: "dedicated", Worker: "basic:copy",
		Targets: []TenantPlacementTarget{{"b", "bb", ^uint64(0), 5}, {"a", "aa", 1, 4}}}
	reqs, err := plan.requests()
	if err != nil {
		t.Fatal(err)
	}
	r := reqs["c1/1/t/YS9i/placement"]
	for _, mode := range []string{"automatic", "observe"} {
		group := plan
		group.Mode = mode
		if err := group.Validate(); err != nil {
			t.Fatalf("group %s: %v", mode, err)
		}
	}
	if len(r.Members) != 2 || r.Members[0].Source != "a" || r.Members[1].Root != ^uint64(0) {
		t.Fatal(r)
	}
	raw, _ := json.Marshal(r)
	if changed, err := r.prepare(raw, false); changed || err != nil {
		t.Fatal(changed, err)
	}
	r.Worker = "basic:other"
	if _, err := r.prepare(raw, false); err != ErrPlacementConflict {
		t.Fatal("generation reused", err)
	}
	r.Generation++
	if changed, err := r.prepare(raw, false); !changed || err != nil {
		t.Fatal(changed, err)
	}
	partial := r
	partial.Members = nil
	if _, err := partial.prepare(raw, false); err != ErrPlacementConflict {
		t.Fatal("published just one member of a committed group", err)
	}
	for _, change := range []func(*TenantPlacementPlan){
		func(p *TenantPlacementPlan) { p.Mode = "indexes"; p.Text = true },
		func(p *TenantPlacementPlan) { p.PreserveGroups = true; p.Mode = "automatic" },
		func(p *TenantPlacementPlan) { p.PreserveGroups = true; p.Targets = p.Targets[:1] },
		func(p *TenantPlacementPlan) { p.Demote.Reads = 1 },
		func(p *TenantPlacementPlan) { p.Worker = "basic:" },
		func(p *TenantPlacementPlan) { p.GrantsTableID = 5 },
		func(p *TenantPlacementPlan) { p.Targets = []TenantPlacementTarget{p.Targets[0], p.Targets[0]} },
	} {
		bad := plan
		change(&bad)
		if bad.Validate() == nil {
			t.Fatalf("accepted %#v", bad)
		}
	}
	committed := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "GET" {
			if strings.Contains(r.URL.Path, "/tenant_grants/") {
				http.NotFound(w, r)
				return
			}
			tables := map[string]uint64{"tenant_grants": 7, "a": 1, "aa": 4, "b": ^uint64(0), "bb": 5}
			fmt.Fprintf(w, `{"table_id":"%d"}`, tables[path.Base(r.URL.Path)])
			return
		}
		body, _ := io.ReadAll(r.Body)
		if !bytes.Contains(body, []byte(`"root":18446744073709551615`)) || bytes.Count(body, []byte(`"version":"0"`)) != map[bool]int{false: 4, true: 6}[plan.ManagedWorkers] || bytes.Count(body, []byte("/placement")) != 4 || bytes.Count(body, []byte("/handoff")) != 2 {
			t.Errorf("bad transaction %s", body)
		}
		if plan.ManagedWorkers && (!bytes.Contains(body, []byte("jq/w1/1/t/YS9i/")) || !bytes.Contains(body, []byte("jq/w1/18446744073709551615/t/YS9i/"))) {
			t.Error("missing durable queue entries")
		}
		committed = true
		fmt.Fprint(w, `{"status":"committed"}`)
	}))
	defer srv.Close()
	c, err := NewAntflyClient(srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, enabled := range []bool{false, true} {
		committed = false
		plan.ManagedWorkers = enabled
		if err := c.ApplyTenantPlacement(t.Context(), plan); err != nil || !committed {
			t.Fatal(err)
		}
	}
}
