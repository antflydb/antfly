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
	"strconv"
	"testing"
	"time"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

// TestTenantNativeIndex runs inside the native SQL owner's disposable
// loopback fixture. The two logins exist only for the life of that test.
func TestTenantNativeIndex(t *testing.T) {
	args := flag.Args()
	if len(args) != 4 || args[0] != "tenant-fixture" {
		t.Skip("requires the mounted SQL owner fixture")
	}
	connect := func(host, user, password string) *AntflyClient {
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
	admin := connect(args[1], "pk-rewriter", "pk-rewrite-durable-password")
	reader := connect(args[2], "tenant-reader", "test-only-password")
	table, err := strconv.ParseUint(args[3], 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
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
	grant := TenantGrant{Enabled: true, Revision: 1, AudienceID: "red", Withdrawn: []string{"e00000", "e09999"}}
	if _, err := admin.Batch(ctx, "tenant_grants", BatchRequest{Inserts: map[string]any{key: grant}, SyncLevel: SyncLevelWrite}); err != nil {
		t.Fatal("provisioning", err)
	}
	_, version, err := admin.LookupKeyWithVersion(ctx, "tenant_grants", key)
	if err != nil || version == 0 {
		t.Fatal("provisioned grant", version, err)
	}
	policy := TenantIndexPromotion{TenantID: "alpha", AudienceID: "red", Collection: "handbook", TableID: table, Principal: "basic:tenant-reader", Revision: 1, FirstGeneration: job.Scope.Generation, InitialVersion: version}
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
	testNativeContributionAccess(t, ctx, admin, reader, job, policy, key)
}
