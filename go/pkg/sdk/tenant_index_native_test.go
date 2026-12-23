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
	"flag"
	"fmt"
	"math/bits"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

func tenantFixtureClient(t *testing.T, host, user, password string) *AntflyClient {
	t.Helper()
	u, err := url.Parse(host)
	if err != nil || u.Scheme != "http" || !net.ParseIP(u.Hostname()).IsLoopback() || u.Port() == "" || u.User != nil {
		t.Fatal("expected a loopback test fixture")
	}
	h := &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	c, err := NewAntflyClientWithOptions(host, oapi.WithHTTPClient(h), oapi.WithRequestEditorFn(WithBasicAuth(user, password)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestTenantNativeIndex runs inside the native SQL owner's disposable
// loopback fixture. The two logins exist only for the life of that test.
func TestTenantNativeIndex(t *testing.T) {
	args := flag.Args()
	if len(args) != 4 || args[0] != "tenant-fixture" {
		t.Skip("requires the mounted SQL owner fixture")
	}
	admin := tenantFixtureClient(t, args[1], "pk-rewriter", "pk-rewrite-durable-password")
	reader := tenantFixtureClient(t, args[2], "tenant-reader", "test-only-password")
	table, err := strconv.ParseUint(args[3], 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	job := TenantIndexJob{Scope: TenantIndexScope{"alpha", "red", "handbook", 9, table, 16}}
	rng := rand.New(rand.NewPCG(37, 19))
	for i := range 10000 {
		v := make([]float32, 16)
		for j := range v {
			v[j] = float32(rng.IntN(201) - 100)
		}
		id := fmt.Sprintf("e%05d", i)
		job.Events = append(job.Events, TenantContribution{"alpha", "red", "handbook", 1, false, TenantEvidence{id, id, "source " + id, v, nil}})
	}
	key, err := TenantGrantKey("alpha", "basic:tenant-reader")
	if err != nil {
		t.Fatal(err)
	}
	// These workflows share persisted grants and run in order. Give each
	// its own deadline so optional migration and external checks cannot
	// consume the time reserved for the final live revocation read.
	run := func(name string, fn func(*testing.T, context.Context)) {
		t.Helper()
		if !t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(WithTenantBitmapCompression(t.Context()), 4*time.Minute)
			defer cancel()
			fn(t, ctx)
		}) {
			t.FailNow()
		}
	}
	run("migration", func(t *testing.T, ctx context.Context) {
		testNativeTenantMigration(t, ctx, admin)
	})
	if os.Getenv("ANTFLY_TENANT_ACL_TEST_PORT") != "" {
		run("external", func(t *testing.T, ctx context.Context) {
			testNativeExternalACL(t, ctx, admin, reader, job.Scope, key)
		})
	}
	var policy TenantIndexPromotion
	run("publication", func(t *testing.T, ctx context.Context) {
		policy = testNativePublication(t, ctx, admin, reader, job, key)
	})
	run("contribution", func(t *testing.T, ctx context.Context) {
		testNativeContributionAccess(t, ctx, admin, reader, job, policy, key)
	})
	run("live", func(t *testing.T, ctx context.Context) {
		testNativeLiveKnowledge(t, ctx, admin, reader, job.Scope, policy.Principal, key)
	})
}

func testNativePublication(t *testing.T, ctx context.Context, admin, reader *AntflyClient, job TenantIndexJob, key string) TenantIndexPromotion {
	grant := TenantGrant{Enabled: true, Revision: 1, AudienceID: "red", Withdrawn: []string{"e00000", "e09999"}}
	if _, err := admin.Batch(ctx, "tenant_grants", BatchRequest{Inserts: map[string]any{key: grant}, SyncLevel: SyncLevelWrite}); err != nil {
		t.Fatal("provisioning", err)
	}
	_, version, err := admin.LookupKeyWithVersion(ctx, "tenant_grants", key)
	if err != nil || version == 0 {
		t.Fatal("provisioned grant", version, err)
	}
	policy := TenantIndexPromotion{TenantID: "alpha", AudienceID: "red", Collection: "handbook", TableID: job.Scope.TableID, Principal: "basic:tenant-reader", Revision: 1, FirstGeneration: job.Scope.Generation, InitialVersion: version}
	start := time.Now()
	if _, err := admin.PublishTenantIndex(ctx, job, policy); err != nil {
		t.Fatal("automatic promotion", err)
	}
	staged := time.Since(start)
	var found, candidates int
	var approxTime, exactTime time.Duration
	for i := range 10 {
		q := TenantSearch{Vector: job.Events[i*977].Evidence.Embedding, K: 10}
		lookup := func(exact bool, elapsed *time.Duration) *TenantResults {
			q.Exact = exact
			then := time.Now()
			got, err := reader.SearchTenantIndex(ctx, "tenant_docs", q)
			*elapsed += time.Since(then)
			if err != nil {
				t.Fatal("query", i, err)
			}
			if got.Eligible != 9998 || len(got.Hits) != 10 || got.Exact != exact {
				t.Fatalf("query %d eligible %d hits %d exact %t", i, got.Eligible, len(got.Hits), got.Exact)
			}
			for _, h := range got.Hits {
				if h.EntityID == "e00000" || h.EntityID == "e09999" || len(h.Evidence) != 1 || h.Evidence[0] != h.EntityID || h.Label != "source "+h.EntityID {
					t.Fatal("unexpected evidence", h)
				}
			}
			return got
		}
		approximate := lookup(false, &approxTime)
		exact := lookup(true, &exactTime)
		candidates += approximate.Candidates
		for _, h := range approximate.Hits {
			for _, expected := range exact.Hits {
				if h.EntityID == expected.EntityID {
					found++
					break
				}
			}
		}
	}
	// Pick a positive-cosine contribution outside every angular probe.
	// Only its lexical posting can carry it into the result set.
	q := TenantSearch{Vector: job.Events[0].Evidence.Embedding, K: 1}
outer:
	for _, event := range job.Events[1:9999] {
		diff := tenantBits(q.Vector) ^ tenantBits(event.Evidence.Embedding)
		for range 4 {
			if bits.OnesCount8(uint8(diff)) <= 2 {
				continue outer
			}
			diff >>= 8
		}
		var dot float32
		for i, x := range q.Vector {
			dot += x * event.Evidence.Embedding[i]
		}
		if dot > 0 {
			q.Text = event.Evidence.ID
			break
		}
	}
	if q.Text == "" {
		t.Fatal("no lexical control")
	}
	hybrid, err := reader.SearchTenantIndex(ctx, "tenant_docs", q)
	if err != nil || hybrid.Exact || len(hybrid.Hits) != 1 || hybrid.Hits[0].EntityID != q.Text || hybrid.Hits[0].Score <= 1 {
		t.Fatal("lexical posting did not restore angular miss", q.Text, hybrid, err)
	}
	t.Logf("tenant_index rows=10000 eligible=9998 recall=%d/100 candidates=%d/99980 stage=%s approximate_10=%s exact_10=%s", found, candidates, staged, approxTime, exactTime)
	if found < 80 || candidates >= 99980 {
		t.Fatal("unexpected angular recall or pruning")
	}
	return policy
}

// Exercise the complete version 4 publisher and native reader without a
// polling worker, even when the underlying ACL changes during the lease.
func testNativeLiveKnowledge(t *testing.T, ctx context.Context, admin, reader *AntflyClient, scope TenantIndexScope, principal, key string) {
	tableID := func(name string) uint64 {
		table, err := admin.GetTable(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		id, err := strconv.ParseUint(table.TableId, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	expiry := time.Now().Add(time.Hour).Unix()
	provider := &projectionFixture{inputID: tableID(liveTable), catalogID: tableID(liveCatalog), deadline: expiry, allow: map[string]uint64{"a": 1, "b": 1, "r": 1}}
	insert := func(table, key string, doc any) {
		if _, err := admin.Batch(ctx, table, BatchRequest{Inserts: map[string]any{key: doc}, SyncLevel: SyncLevelWrite}); err != nil {
			t.Fatal(err)
		}
	}
	permission := map[string]any{"public": true}
	source := map[string]any{"id": liveSource, "table": liveTable, "acquisition_id": liveDomain, "status": "searchable", "published_revision": "approved", "valid_until": expiry}
	catalog := map[string]any{"source": source, "permissions": permission, "published_revision": "approved"}
	insert(liveCatalog, liveSource, catalog)
	access := map[string]any{"a": permission, "b": permission, "r": permission}
	doc := map[string]any{"source_id": liveSource, "source": map[string]string{"id": liveSource, "revision": "v1"}, "permissions": permission, "knowledge_permissions": access}
	insert(liveTable, liveKey, doc)
	scope.Generation = 11
	scope.Dimensions = 2
	for _, e := range []TenantEvidence{
		{"a", liveNamespace + "person/alice", "Alice", []float32{0, 1}, nil},
		{"b", liveNamespace + "person/alyce", "Alyce", []float32{1, 0}, nil},
		{"r", liveNamespace + "org/root", "Root", []float32{-1, 0}, []string{liveNamespace + "person/alyce"}},
	} {
		provider.events = append(provider.events, TenantContribution{scope.TenantID, scope.AudienceID, scope.Collection, 1, false, e})
	}
	handle, err := admin.StageTenantKnowledge(ctx, scope, provider)
	if err != nil {
		t.Fatal("live staging", err)
	}
	_, version, err := admin.publicationGrant(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	issued, err := handle.Grant(ctx, principal, 1, version, time.Unix(expiry, 0))
	if err != nil {
		t.Fatal(err)
	}
	check := func(want int, alias bool) {
		t.Helper()
		for _, exact := range []bool{true, false} {
			q := TenantSearch{Vector: []float32{1, 0}, K: 3, Exact: exact, Text: "alyce"}
			got, err := reader.SearchTenantIndex(ctx, "tenant_docs", q)
			if err != nil || got.Eligible != want || len(got.Hits) != want {
				t.Fatalf("live query got %+v %v", got, err)
			}
			if want > 0 {
				h := got.Hits[0]
				if h.Label != "Alice" || h.EntityID != liveNamespace+"person/alice" || alias && (len(h.Aliases) != 1 || h.Aliases[0] != "Alyce" || h.Score != 2 || len(h.Evidence) != 2) || !alias && (len(h.Aliases) != 0 || h.Score != 0 || len(h.Evidence) != 1) {
					t.Fatal("unexpected visible name or score", h)
				}
			}
			q.Anchor = liveNamespace + "org/root"
			q.MaxDepth = 2
			linked, err := reader.SearchTenantIndex(ctx, "tenant_docs", q)
			if err != nil || alias && len(linked.Hits) != 1 || !alias && len(linked.Hits) != 0 {
				t.Fatal("live edge", linked, err)
			}
		}
	}
	check(2, true)
	// Relocating this exact snapshot preserves its ACL, entity redirects
	// and traversal. A stale worker cannot undo a newer relocation.
	oldVersion := issued
	issued, err = admin.MoveTenantIndex(ctx, scope.TenantID, principal, issued, true)
	if err != nil || issued == oldVersion {
		t.Fatal("move knowledge pages", err)
	}
	if _, err = admin.MoveTenantIndex(ctx, scope.TenantID, principal, oldVersion, false); err != ErrTenantGrantConflict {
		t.Fatal("stale move", err)
	}
	check(2, true)
	delete(access, "b")
	insert(liveTable, liveKey, doc)
	check(2, false)
	issued, err = admin.MoveTenantIndex(ctx, scope.TenantID, principal, issued, false)
	if err != nil {
		t.Fatal("return knowledge pages", err)
	}
	check(2, false)
	// Losing the ACL map, changing a revision or replacing the
	// acquisition must not fall back to the original approval.
	delete(doc, "knowledge_permissions")
	insert(liveTable, liveKey, doc)
	check(0, false)
	doc["knowledge_permissions"] = nil
	insert(liveTable, liveKey, doc)
	check(0, false)
	doc["knowledge_permissions"] = access
	doc["source"] = map[string]string{"id": liveSource, "revision": "v2"}
	insert(liveTable, liveKey, doc)
	check(0, false)
	doc["source"] = map[string]string{"id": liveSource, "revision": "v1"}
	insert(liveTable, liveKey, doc)
	check(2, false)
	source["acquisition_id"] = "different"
	insert(liveCatalog, liveSource, catalog)
	check(0, false)
	source["acquisition_id"] = liveDomain
	source["valid_until"] = 1
	insert(liveCatalog, liveSource, catalog)
	check(0, false)
	source["valid_until"] = expiry
	source["status"] = "stale"
	insert(liveCatalog, liveSource, catalog)
	check(0, false)
	_, current, err := admin.publicationGrant(ctx, key)
	if err != nil || current != issued {
		t.Fatal("unexpected grant change", current, issued, err)
	}
	t.Log("tenant_live_acl primary and catalog edits applied without grant updates")

	// Exercise a broad live grant in addition to the sparse bitmap test.
	source["status"] = "searchable"
	insert(liveCatalog, liveSource, catalog)
	// Stage a new version 6 generation. The orthogonal vectors and disabled
	// fuzzy rule leave the evidence redirect as the only possible merger.
	access["b"] = permission
	insert(liveTable, liveKey, doc)
	scope.Generation++
	provider.curated = true
	handle, err = admin.StagePartitionedTenantKnowledge(ctx, scope, provider)
	if err != nil {
		t.Fatal(err)
	}
	issued, err = handle.Grant(ctx, principal, 1, issued, time.Unix(expiry, 0))
	if err != nil {
		t.Fatal(err)
	}
	check(2, true)
	delete(access, "b")
	insert(liveTable, liveKey, doc)
	check(2, false)
	scope.Generation++
	testNativeLiveScale(t, ctx, admin, reader, scope, principal, issued, provider.inputID, provider.catalogID, expiry)
}

// Two independent spellings per entity across 100 primary records. Repeat
// each number twice to give distinct people a minimum edit distance of two.
func testNativeLiveScale(t *testing.T, ctx context.Context, admin, reader *AntflyClient, scope TenantIndexScope, principal string, version, inputID, catalogID uint64, expiry int64) {
	const count = 10000
	// Identical vectors alone must not fuse different visible names.
	provider := &projectionFixture{scoreProgram: "cosine prefix min", inputID: inputID, catalogID: catalogID, deadline: expiry, allow: map[string]uint64{}, keys: map[string]string{}}
	rows := map[string]any{}
	key := func(i int) string {
		return fmt.Sprintf("source://job/%s/records/k1/%s/%064x", liveSource, liveDomain, i)
	}
	permission := map[string]any{"public": true}
	for record := range count / 100 {
		k := key(record)
		access := map[string]any{}
		rows[k] = map[string]any{"source_id": liveSource, "source": map[string]string{"id": liveSource, "revision": "v1"}, "permissions": permission, "knowledge_permissions": access}
		for i := record * 100; i < (record+1)*100; i++ {
			id := fmt.Sprintf("m%05d", i)
			name := fmt.Sprintf("member_%04d%04d", i/2, i/2)
			if i%2 == 1 {
				name = "membfr" + name[6:]
			}
			ev := TenantEvidence{id, liveNamespace + "person/" + name, name, []float32{1, 0}, nil}
			provider.events = append(provider.events, TenantContribution{scope.TenantID, scope.AudienceID, scope.Collection, 1, false, ev})
			provider.keys[id] = k
			provider.allow[id] = 1
			access[id] = permission
		}
	}
	write := func(data map[string]any) {
		if _, err := admin.Batch(ctx, liveTable, BatchRequest{Inserts: data, SyncLevel: SyncLevelWrite}); err != nil {
			t.Fatal(err)
		}
	}
	write(rows)
	start := time.Now()
	pub, err := admin.StageTenantKnowledge(ctx, scope, provider)
	if err != nil {
		t.Fatal("stage broad live grant", err)
	}
	if _, err = pub.Grant(ctx, principal, 1, version, time.Unix(expiry, 0)); err != nil {
		t.Fatal("issue broad live grant", err)
	}
	staged := time.Since(start)
	query := func(exact bool, expected int, support int) time.Duration {
		t.Helper()
		begin := time.Now()
		result, err := reader.SearchTenantIndex(ctx, "tenant_docs", TenantSearch{Vector: []float32{1, 0}, K: 10, Exact: exact})
		if err != nil {
			t.Fatal("broad live grant", err)
		}
		if result.Eligible != expected || len(result.Hits) != 10 || result.Hits[0].Label != "member_00000000" || len(result.Hits[0].Evidence) != support || len(result.Hits[0].Aliases) != support-1 {
			t.Fatalf("invalid live resolution, expected %d entities and %d supporting claims, got %+v", expected, support, result)
		}
		return time.Since(begin)
	}
	before := query(true, count/2, 2)
	first := rows[key(0)].(map[string]any)
	delete(first["knowledge_permissions"].(map[string]any), "m00001")
	last := rows[key(99)].(map[string]any)
	last["source"].(map[string]string)["revision"] = "v2"
	write(map[string]any{key(0): first, key(99): last})
	after := query(false, (count-100)/2, 1)
	t.Logf("tenant_live_scale rows=%d records=100 stage_and_grant=%s exact=%s after_acl_and_revision=%s", count, staged, before, after)
}
