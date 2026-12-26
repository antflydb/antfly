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
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestTenantFenceTransitions(t *testing.T) {
	for _, step := range [][2]string{
		{"unprotected", "staged"}, {"staged", "fenced"},
		{"protected", "changes_blocked"}, {"changes_blocked", "filtered_fenced"},
	} {
		from, to := step[0], step[1]
		if !fenceAdvanced(from, to) || fenceAdvanced(to, from) || fenceAdvanced(from, from) || fenceAdvanced(from, "installing") {
			t.Fatal("invalid publication sequence", step)
		}
	}
	if fenceAdvanced("protected", "fenced") || fenceAdvanced("unprotected", "filtered_fenced") {
		t.Fatal("skipped a publication step")
	}
}

func TestTenantMigrationBindings(t *testing.T) {
	if !sameMigrationImage([]byte(`{"z":9007199254740993,"a":null}`), map[string]any{"z": json.Number("9007199254740993"), "a": nil}) ||
		sameMigrationImage([]byte(`{"z":9007199254740992}`), map[string]any{"z": json.Number("9007199254740993")}) {
		t.Fatal("migration readback lost precision")
	}
	var client AntflyClient
	spec := TenantMigrationPlan{Source: "src", Target: "dst", SourceID: 1, TargetID: 2, GrantsTableID: 3, Column: "account", Owners: map[string]TenantMigrationOwner{"x": {"alpha", "k"}, "y": {"beta", "k"}}}
	m, err := client.TenantMigration(spec)
	if err != nil {
		t.Fatal(err)
	}
	spec.Owners["y"] = spec.Owners["x"]
	if _, err := client.TenantMigration(spec); err == nil {
		t.Fatal("colliding destination keys")
	}
	if m.rows[1].tenant != "beta" {
		t.Fatal("mutable ownership")
	}
	for _, raw := range []string{`{"account":"beta"}`, `{"tenant_id":"beta"}`, `{"a":1,"a":2}`, `{"_id":"spoof"}`, `{"audience_id":"red"}`, `null`} {
		if _, _, err := m.images(m.rows[0], []byte(raw)); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
	old, next, err := m.images(m.rows[0], []byte(`{"v":9007199254740993}`))
	wire, e := json.Marshal(next)
	if err != nil || e != nil || old["account"] != nil || string(wire) != `{"account":"alpha","v":9007199254740993}` {
		t.Fatal(string(wire), err, e)
	}
	if _, err := m.Write(context.Background(), "unassigned", []byte("{}")); err == nil {
		t.Fatal("unassigned key")
	}
}

func testNativeTenantMigration(t *testing.T, ctx context.Context, c *AntflyClient) {
	id := func(name string) uint64 {
		v, err := c.GetTable(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		n, err := strconv.ParseUint(v.TableId, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	// Dedicated keys in the fixture's two private document tables.
	spec := TenantMigrationPlan{
		Source: liveTable, Target: liveCatalog, SourceID: id(liveTable), TargetID: id(liveCatalog), GrantsTableID: id(migrationControl),
		Column: "account", Owners: map[string]TenantMigrationOwner{
			"mig-a": {"alpha", "x"}, "mig-b": {"beta", "x"}, "mig-c": {"alpha", "y"},
		},
	}
	newPlan := func() *TenantMigration {
		m, err := c.TenantMigration(spec)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	m := newPlan()
	if _, err := c.Batch(ctx, spec.Source, BatchRequest{Inserts: map[string]any{
		"mig-a": map[string]any{"label": "first"},
		"mig-c": map[string]any{"label": "gone"},
	}, SyncLevel: SyncLevelWrite}); err != nil {
		t.Fatal(err)
	}
	check := func(s TenantMigrationProgress, err error) TenantMigrationProgress {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	check(m.Begin(ctx))
	if _, err := m.Begin(ctx); err == nil {
		t.Fatal("replaced active migration")
	}
	if _, err := m.Seal(ctx); err == nil {
		t.Fatal("early migration seal")
	}
	if s := check(m.Copy(ctx, 1)); s.Next != 1 {
		t.Fatal(s)
	}
	if _, err := m.Write(ctx, "mig-a", []byte(`{"account":"beta"}`)); err == nil {
		t.Fatal("conflicting owner")
	}
	check(m.Write(ctx, "mig-a", []byte(`{"label":"updated"}`)))
	check(m.Write(ctx, "mig-b", []byte(`{"label":"inserted"}`)))
	check(m.Delete(ctx, "mig-c"))
	m = newPlan()
	if s := check(m.Progress(ctx)); s.Next != 1 || s.Sealed {
		t.Fatal(s)
	}
	if s := check(m.Copy(ctx, 2)); s.Next != 3 {
		t.Fatal(s)
	}
	for i, label := range []string{"updated", "inserted"} {
		row := m.rows[i]
		doc, err := c.LookupKey(ctx, spec.Target, row.dest)
		if err != nil || doc["account"] != row.tenant || doc["label"] != label {
			t.Fatalf("migration %v %+v", err, doc)
		}
	}
	check(m.Delete(ctx, "mig-b"))
	for _, row := range m.rows[1:] {
		raw, err := m.read(ctx, c.NewTransaction(), spec.Target, row.dest)
		if err != nil || raw != nil {
			t.Fatalf("copied tombstone %s: %v", raw, err)
		}
	}
	// A direct writer modifies an already copied key, creates one of the
	// reserved keys, then deletes it after the first catch-up pass.
	if _, err := c.Batch(ctx, spec.Source, BatchRequest{Inserts: map[string]any{
		"mig-a": map[string]any{"label": "legacy"},
		"mig-b": map[string]any{"label": "temporary"},
	}, SyncLevel: SyncLevelWrite}); err != nil {
		t.Fatal(err)
	}
	check(newPlan().Reconcile(ctx, 0, 3))
	if doc, err := c.LookupKey(ctx, spec.Target, m.rows[1].dest); err != nil || doc["label"] != "temporary" || doc["account"] != "beta" {
		t.Fatal(doc, err)
	}
	if _, err := c.Batch(ctx, spec.Source, BatchRequest{Deletes: []string{"mig-b"}, SyncLevel: SyncLevelWrite}); err != nil {
		t.Fatal(err)
	}
	stale := c.NewTransaction()
	prior := check(m.state(ctx, stale))
	if s := check(newPlan().ReconcileAndSeal(ctx)); !s.Sealed {
		t.Fatal(s)
	}
	if _, err := m.commit(ctx, stale, prior, map[string]BatchRequest{spec.Source: {Deletes: []string{"mig-a"}}}); err == nil || !strings.Contains(err.Error(), "aborted") {
		t.Fatalf("stale migration transaction: %v", err)
	}
	if _, err := m.Delete(ctx, "mig-a"); err == nil {
		t.Fatal("accepted a sealed write")
	}
	if doc, err := c.LookupKey(ctx, spec.Source, "mig-a"); err != nil || doc["label"] != "legacy" {
		t.Fatalf("stale legacy writer changed the source %v %v", err, doc)
	}
	if doc, err := c.LookupKey(ctx, spec.Target, m.rows[0].dest); err != nil || doc["label"] != "legacy" || doc["account"] != "alpha" {
		t.Fatal(doc, err)
	}
	if raw, err := m.read(ctx, c.NewTransaction(), spec.Target, m.rows[1].dest); err != nil || raw != nil {
		t.Fatal(raw, err)
	}
	// The migration source is private and outside the dispatcher. Once all
	// owners publish the SELECT-only policy even a direct batch must fail.
	spec.Source = "migration_docs"
	spec.SourceID = id(spec.Source)
	spec.Owners = map[string]TenantMigrationOwner{"legacy": {"alpha", "legacy"}}
	if _, err := c.Batch(ctx, spec.Source, BatchRequest{Inserts: map[string]any{"legacy": map[string]any{"enabled": true, "revision": 1}}, SyncLevel: SyncLevelWrite}); err != nil {
		t.Fatal(err)
	}
	fenced := newPlan()
	check(fenced.Begin(ctx))
	check(fenced.Copy(ctx, 1))
	if _, err := c.Batch(ctx, spec.Source, BatchRequest{Inserts: map[string]any{"legacy": map[string]any{"enabled": false, "revision": 2}}, SyncLevel: SyncLevelWrite}); err != nil {
		t.Fatal(err)
	}
	if s := check(fenced.FenceAndSeal(ctx)); !s.Sealed {
		t.Fatal(s)
	}
	if s := check(newPlan().FenceAndSeal(ctx)); !s.Sealed {
		t.Fatal(s)
	}
	if _, err := c.Batch(ctx, spec.Source, BatchRequest{Deletes: []string{"legacy"}, SyncLevel: SyncLevelWrite}); err == nil {
		t.Fatal("direct write after source fence")
	}
	if row, err := c.LookupKey(ctx, spec.Target, fenced.rows[0].dest); err != nil || row["enabled"] != false || row["account"] != "alpha" {
		t.Fatal(row, err)
	}
	// Existing RLS may hide a source key. The writer fence must leave that
	// read filter intact, and its absence cannot authorize a deletion.
	spec.Source = "protected_docs"
	spec.SourceID = id(spec.Source)
	spec.Owners = map[string]TenantMigrationOwner{"legacy": {"alpha", "protected"}}
	protected := newPlan()
	check(protected.Begin(ctx))
	if state, err := protected.SourceFence(ctx); err != nil || state != "protected" {
		t.Fatal(state, err)
	}
	if progress := check(protected.FenceAndSeal(ctx)); !progress.Sealed || progress.Next != 1 {
		t.Fatal(progress)
	}
	if row, err := c.LookupKey(ctx, spec.Target, protected.rows[0].dest); err != nil || row["enabled"] != true || row["account"] != "alpha" {
		t.Fatal(row, err)
	}
	if state, err := protected.SourceFence(ctx); err != nil || state != "filtered_fenced" {
		t.Fatal(state, err)
	}
	spec.Owners = map[string]TenantMigrationOwner{"legacy": {"alpha", "hidden"}}
	if _, err := newPlan().Begin(ctx); err == nil {
		t.Fatal("replaced an existing source checkpoint")
	}
	spec.Source = "filtered_docs"
	spec.SourceID = id(spec.Source)
	filtered := newPlan()
	check(filtered.Begin(ctx))
	if _, err := filtered.FenceAndSeal(ctx); err == nil || err.Error() != "filtered source cannot prove a missing migration image" {
		t.Fatal("expected a filtered image rejection after publication", err)
	}
	if progress := check(filtered.Progress(ctx)); progress.Sealed || progress.Next != 0 {
		t.Fatal(progress)
	}
	if status, err := filtered.SourceFence(ctx); err != nil || status != "filtered_fenced" {
		t.Fatal(status, err)
	}
	spec.Source = "occupied_docs"
	spec.SourceID = id(spec.Source)
	spec.Owners = map[string]TenantMigrationOwner{"legacy": {"alpha", "legacy"}}
	collision := newPlan()
	check(collision.Begin(ctx))
	if _, err := collision.FenceAndSeal(ctx); err == nil || err.Error() != "uncopied migration key already exists at destination" {
		t.Fatal("expected occupied destination", err)
	}
	if row, err := c.LookupKey(ctx, spec.Target, fenced.rows[0].dest); err != nil || row["enabled"] != false {
		t.Fatal(row, err)
	}
	t.Log("tenant_migration protected source, filtered absence and occupied destination verified")
	t.Log("tenant_migration write fence and sealed replay verified")
	t.Log("tenant_migration checkpoint, replay, mirror, tombstones and stale-writer rejection verified")
}

func TestTenantFenceObservationRetries(t *testing.T) {
	const unavailable = `{"error":"migration fence unavailable"}`
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		wantCalls int32
		recover   bool
	}{
		{"transient", 503, unavailable, 2, true},
		{"persistent", 503, unavailable, 5, false},
		{"denied", 403, unavailable, 1, false},
		{"other", 503, `{"error":"unknown"}`, 1, false},
		{"malformed", 200, `{}`, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req SQLRequest
				if json.NewDecoder(r.Body).Decode(&req) != nil || req.Statement != "SHOW TENANT MIGRATION FENCE $1 ON $2" || len(req.Parameters) != 2 || string(req.Parameters[0]) != `"17"` || string(req.Parameters[1]) != `"docs"` {
					t.Error("expected read of original physical table")
				}
				if calls.Add(1) > 1 && tc.recover {
					w.Write([]byte(`{"columns":[{"name":"migration_fence"}],"rows":[["filtered_fenced"]]}`))
					return
				}
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
			}))
			defer server.Close()
			client, err := NewAntflyClient(server.URL, server.Client())
			if err != nil {
				t.Fatal(err)
			}
			m := TenantMigration{client: client, spec: TenantMigrationPlan{SourceID: 17, Source: "docs"}}
			status, err := m.SourceFence(t.Context())
			if calls.Load() != tc.wantCalls || (err == nil) != tc.recover || (tc.recover && status != "filtered_fenced") || errors.Is(err, errMigrationFenceUnavailable) != (tc.name == "persistent") {
				t.Fatal(calls.Load(), status, err)
			}
		})
	}
}

func TestTenantMigrationPendingReadback(t *testing.T) {
	var commits, images, checkpoints atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "POST" {
			commits.Add(1)
			w.WriteHeader(http.StatusAccepted)
			w.Write([]byte(`{"status":"committed_recovery_pending","tables":{}}`))
			return
		}
		w.Header().Set("X-Antfly-Version", "42")
		switch strings.TrimPrefix(r.URL.Path, "/db/v1/tables/") {
		case "src":
			w.Write([]byte(`{"table_id":"1"}`))
		case "dst":
			w.Write([]byte(`{"table_id":"2"}`))
		case migrationControl:
			w.Write([]byte(`{"table_id":"3"}`))
		case migrationControl + "/documents/checkpoint":
			checkpoints.Add(1)
			w.Write([]byte(`{"plan":"plan","sequence":1,"next":0,"sealed":false}`))
		case "src/documents/key":
			if images.Add(1) == 1 {
				w.Write([]byte(`{"label":"old"}`))
				return
			}
			w.Write([]byte(`{"label":"new"}`))
		default:
			t.Error(r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	client, err := NewAntflyClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	m := TenantMigration{client: client, spec: TenantMigrationPlan{Source: "src", SourceID: 1, Target: "dst", TargetID: 2, GrantsTableID: 3}, key: "checkpoint", digest: "plan"}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	s, err := m.commit(ctx, client.NewTransaction(), TenantMigrationProgress{Plan: "plan"}, map[string]BatchRequest{"src": {Inserts: map[string]any{"key": map[string]any{"label": "new"}}}})
	if err != nil || s.Sequence != 1 || commits.Load() != 1 || images.Load() != 2 || checkpoints.Load() != 3 {
		t.Fatal(s, err, commits.Load(), images.Load(), checkpoints.Load())
	}
}
