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
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestTenantContributionDirectory(t *testing.T) {
	job := fixtureJob()
	job.ContributionACL = true
	job.Events[1].Revision = 3
	pages := map[string]string{}
	ctx := t.Context()
	pub, err := job.stage(ctx, func(_ context.Context, key, raw string) error { pages[key] = raw; return nil })
	if err != nil {
		t.Fatal(err)
	}
	var m tenantManifest
	if err = json.Unmarshal([]byte(pages["p1/"+pub.Digest]), &m); err != nil || m.Version != 3 || m.MembershipTableID != job.Scope.TableID || m.Rows != 3 {
		t.Fatal(m, err)
	}
	read := func(_ context.Context, key string, dst any) error {
		return json.Unmarshal([]byte(pages["p1/"+key]), dst)
	}
	bits := []byte{0}
	for _, id := range []string{"old", "hidden", "a", "unknown"} {
		if m.change(ctx, read, bits, map[string]uint64{id: 1}, true) == nil || bits[0] != 0 {
			t.Fatal("granted stale or missing revision", id)
		}
	}
	if err = m.change(ctx, read, bits, map[string]uint64{"a": 3, "b": 1, "r": 1}, true); err != nil || bits[0] != 7 {
		t.Fatal(bits, err)
	}
	if err = m.change(ctx, read, bits, map[string]uint64{"a": 0}, false); err != nil || bits[0] != 6 {
		t.Fatal(bits, err)
	}
	m.PageRows[0]++
	if err = m.change(ctx, read, bits, nil, true); err == nil {
		t.Fatal("invalid directory")
	}
}

func TestTenantSparseWithdrawalAtCapacity(t *testing.T) {
	if testing.Short() {
		t.Skip("large publication")
	}
	job := TenantIndexJob{Scope: TenantIndexScope{"alpha", "red", "handbook", 1, 19, 2}, ContributionACL: true}
	for i := range 65536 {
		id := fmt.Sprintf("%05d", i)
		job.Events = append(job.Events, TenantContribution{"alpha", "red", "handbook", 1, false, TenantEvidence{id, id, "label", []float32{1, 0}, nil}})
	}
	ctx := t.Context()
	pages := map[string]string{}
	start := time.Now()
	pub, err := job.stage(ctx, func(_ context.Context, key, raw string) error { pages[key] = raw; return nil })
	if err != nil {
		t.Fatal(err)
	}
	var m tenantManifest
	if err = json.Unmarshal([]byte(pages["p1/"+pub.Digest]), &m); err != nil || m.Rows != 65536 {
		t.Fatal(err)
	}
	stage := time.Since(start)
	reads := 0
	read := func(_ context.Context, key string, dst any) error {
		reads++
		return json.Unmarshal([]byte(pages["p1/"+key]), dst)
	}
	bits := make([]byte, 8192)
	for i := range bits {
		bits[i] = 255
	}
	start = time.Now()
	if err = m.change(ctx, read, bits, map[string]uint64{"00000": 0, "00001": 0, "65535": 0}, false); err != nil || bits[0] != 252 || bits[len(bits)-1] != 127 || reads != 2 {
		t.Fatal(err, reads)
	}
	t.Logf("rows=%d acl_bytes=%d directory_reads=%d/%d stage=%s clear=%s", m.Rows, len(bits), reads, len(m.Pages), stage, time.Since(start))
}

func testNativeContributionAccess(t *testing.T, ctx context.Context, admin, reader *AntflyClient, job TenantIndexJob, policy TenantIndexPromotion, key string) {
	t.Helper()
	job.ContributionACL = true
	job.Scope.Generation++
	set := func(i int, name, label string, first float32, neighbors ...string) {
		v := make([]float32, 16)
		v[0] = first
		job.Events[i].Evidence = TenantEvidence{job.Events[i].Evidence.ID, name, label, v, neighbors}
	}
	set(1, "root", "Root", -1, "shared")
	set(2, "shared", "Confidential", 1, "leaf")
	set(3, "leaf", "Leaf", -1)
	set(9998, "shared", "Public", -1)
	start := time.Now()
	pub, err := admin.StageTenantIndex(ctx, job)
	if err != nil {
		t.Fatal("stage contributions", err)
	}
	stage := time.Since(start)
	grant, version, err := admin.publicationGrant(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	allow := map[string]uint64{"e00000": 1, "e00001": 1, "e00002": 1, "e00003": 1, "e09998": 1}
	revoke := []string{"e00002"}
	for i := 4; i < 260; i++ {
		id := job.Events[i].Evidence.ID
		allow[id] = 1
		revoke = append(revoke, id)
	}
	access := TenantContributionAccess{"alpha", "red", policy.Principal, grant.Revision, version, *pub, time.Now().Add(time.Hour).Unix(), allow}
	if _, err = admin.SetTenantContributionAccess(ctx, access); err != nil {
		t.Fatal("grant", err)
	}
	q := TenantSearch{Vector: job.Events[2].Evidence.Embedding, Text: "confidential", K: 3, Anchor: "root", MaxDepth: 2}
	check := func(want int, label string, score float64, ids ...string) {
		t.Helper()
		for _, exact := range []bool{true, false} {
			q.Exact = exact
			got, err := reader.SearchTenantIndex(ctx, "tenant_docs", q)
			if err != nil || got.Eligible != want || len(got.Hits) != want {
				t.Fatalf("want %d exact=%t got %+v %v", want, exact, got, err)
			}
			if want > 0 {
				hit := got.Hits[0]
				if hit.EntityID != "shared" || hit.Label != label || hit.Score != score || !slices.Equal(hit.Evidence, ids) {
					t.Fatalf("unexpected surviving support %+v", hit)
				}
			}
			if want == 2 && (got.Hits[1].EntityID != "leaf" || got.Hits[1].Depth != 2) {
				t.Fatal(got.Hits)
			}
		}
	}
	check(2, "Confidential", 2, "e00002", "e09998")
	start = time.Now()
	v, err := admin.RevokeTenantContributions(ctx, "alpha", policy.Principal, *pub, revoke...)
	if err != nil {
		t.Fatal("withdraw", err)
	}
	elapsed := time.Since(start)
	if _, err = admin.SetTenantContributionAccess(ctx, access); err == nil {
		t.Fatal("stale issuer restored evidence")
	}
	access.ExpectedVersion = v
	access.Allow = map[string]uint64{"e09998": 2}
	if _, err = admin.SetTenantContributionAccess(ctx, access); err == nil {
		t.Fatal("stale evidence revision accepted")
	}
	unprotected := job
	unprotected.ContributionACL = false
	unprotected.Scope.Generation++
	if _, err = admin.PublishTenantIndex(ctx, unprotected, policy); err == nil {
		t.Fatal("downgrade accepted")
	}
	check(1, "Public", -1, "e09998")
	if _, err = reader.SearchTenant(ctx, "tenant_docs", q); err == nil {
		t.Fatal("unprotected fallback")
	}
	if _, err = admin.RevokeTenantContributions(ctx, "alpha", policy.Principal, *pub, "e09998"); err != nil {
		t.Fatal(err)
	}
	check(0, "", 0)
	q.Anchor = ""
	q.MaxDepth = 0
	checkAll, err := reader.SearchTenantIndex(ctx, "tenant_docs", q)
	if err != nil || checkAll.Eligible != 2 {
		t.Fatal("independent denial or withdrawal lost", checkAll, err)
	}
	t.Logf("tenant_acl rows=10000 stage=%s revoke=%d elapsed=%s", stage, len(revoke), elapsed)
}

func TestTenantBatchedStageVerifiesEveryChildBeforeRoot(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		t.Run(fmt.Sprintf("corrupt=%t", corrupt), func(t *testing.T) {
			pages := map[string]string{}
			verified := map[string]bool{}
			batches := 0
			manifest := ""
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == "GET" {
					for k, v := range pages {
						if strings.HasSuffix(r.URL.Path, k) {
							if corrupt && len(verified) == 2 {
								v = "corrupted"
							}
							verified[k] = true
							_ = json.NewEncoder(w).Encode(map[string]string{"index_page": v})
							return
						}
					}
					w.WriteHeader(404)
					return
				}
				var req struct {
					Inserts map[string]map[string]string `json:"inserts"`
				}
				if json.NewDecoder(r.Body).Decode(&req) != nil {
					t.Error("invalid batch")
				}
				batches++
				for k, doc := range req.Inserts {
					raw := doc["index_page"]
					if strings.Contains(raw, `"membership_table_id"`) {
						if len(req.Inserts) != 1 || len(verified) != len(pages) {
							t.Error("root arrived before dependencies")
						}
						manifest = k
					}
					pages[k] = raw
				}
				w.WriteHeader(201)
			}))
			defer server.Close()
			c, err := NewAntflyClient(server.URL, server.Client())
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			job := fixtureJob()
			job.ContributionACL = true
			for i := range 500 {
				item := job.Events[0]
				item.Evidence.ID = fmt.Sprintf("owner%04d", i)
				job.Events = append(job.Events, item)
			}
			ref, err := c.StageTenantIndex(t.Context(), job)
			if corrupt {
				if err == nil || ref != nil || manifest != "" {
					t.Fatal("corrupted child acknowledged")
				}
			} else if err != nil || ref == nil || manifest != "p1/"+ref.Digest || batches != 2 || len(verified) != 6 {
				t.Fatal("unexpected staging", ref, err, batches, len(verified))
			}
		})
	}
}

func TestCompressedTenantVisibility(t *testing.T) {
	enabled := WithTenantBitmapCompression(t.Context())
	for _, size := range []int{0, 1, 9, 510, 10000, 65536} {
		for _, fill := range []byte{0, 255, 77} {
			bits := make([]byte, (size+7)/8)
			for i := range bits {
				bits[i] = fill
			}
			if size%8 != 0 {
				bits[len(bits)-1] &= (1 << (size % 8)) - 1
			}
			version, encoded := encodeTenantVisibility(enabled, bits)
			if size == 65536 && fill == 255 && (version != 2 || encoded != "ACD/") {
				t.Fatal(version, encoded)
			}
			if compat, _ := encodeTenantVisibility(t.Context(), bits); compat != 1 {
				t.Fatal("legacy reader format changed")
			}
			decoded, err := (tenantVisibility{Version: version, Allow: encoded}).decode(size)
			if err != nil || !slices.Equal(bits, decoded) {
				t.Fatal(size, fill, err)
			}
		}
	}
	for _, data := range [][]byte{{0, 0, 255}, {1, 0, 1}, {0, 32, 255}, {255, 255, 1}, {0, 16, 0, 0, 16, 0}, {255}} {
		if _, err := (tenantVisibility{Version: 2, Allow: base64.StdEncoding.EncodeToString(data)}).decode(65535); err == nil {
			t.Fatal("unsafe visibility accepted", data)
		}
	}
}
