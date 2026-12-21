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
	plan.Mode = "shared"
	if err := admin.ApplyTenantPlacement(t.Context(), plan); !errors.Is(err, ErrPlacementConflict) {
		t.Fatalf("expected a same-generation conflict, got %v", err)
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
	if len(r.Members) != 2 || r.Members[0].Source != "a" || r.Members[1].Root != ^uint64(0) {
		t.Fatal(r)
	}
	raw, _ := json.Marshal(r)
	if changed, err := r.changed(raw); changed || err != nil {
		t.Fatal(changed, err)
	}
	r.Worker = "basic:other"
	if _, err := r.changed(raw); err != ErrPlacementConflict {
		t.Fatal("generation reused", err)
	}
	r.Generation++
	if changed, err := r.changed(raw); !changed || err != nil {
		t.Fatal(changed, err)
	}
	for _, change := range []func(*TenantPlacementPlan){
		func(p *TenantPlacementPlan) { p.Mode = "indexes"; p.Text = true },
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
		if !bytes.Contains(body, []byte(`"root":18446744073709551615`)) || bytes.Count(body, []byte(`"version":"0"`)) != 2 || bytes.Count(body, []byte("/placement")) != 4 {
			t.Errorf("bad transaction %s", body)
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
	if err := c.ApplyTenantPlacement(t.Context(), plan); err != nil || !committed {
		t.Fatal(err)
	}
}
