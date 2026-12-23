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
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestTenantPageEnvelope(t *testing.T) {
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("{}")))
	for name, body := range map[string]string{
		"duplicate": `{"index_page":"other","index_page":"{}"}`,
		"trailing":  `{"index_page":"{}"}{}`,
		"oversized": `{"index_page":"{}","padding":"` + strings.Repeat("x", 4<<20) + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(body))
			}))
			defer s.Close()
			c, err := NewAntflyClient(s.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if _, err = c.verifiedIndexPage(t.Context(), "t/YQ/p1/", digest); err == nil {
				t.Fatal("accepted ambiguous or oversized stored page")
			}
		})
	}
}

const liveTable = "knowledge_src_11111111111111111111111111111111"
const liveCatalog = "tenant_source_catalog"
const liveSource = "11111111-1111-4111-8111-111111111111"
const liveDomain = "1111111111111111111111111111111111111111111111111111111111111111"
const liveNamespace = "knowledge/v1/facts/" + liveDomain + "/"
const liveKey = "source://job/" + liveSource + "/records/k1/" + liveDomain + "/" + liveDomain

type projectionFixture struct {
	scoreProgram       string
	curated            bool
	authorityID        uint32
	maxEdits           uint8
	keys               map[string]string
	inputID, catalogID uint64
	events             []TenantContribution
	allow              map[string]uint64
	deadline           int64
	err                error
}

func (p *projectionFixture) TenantAuthority(context.Context, string, string, string) ([]byte, error) {
	a := tenantAuthority{Policy: tenantLivePolicy{AuthorityID: p.authorityID, MaxEdits: p.maxEdits, SourceTable: liveTable, CatalogTable: liveCatalog, SourceTableID: p.inputID, CatalogTableID: p.catalogID, Namespace: liveNamespace, Promote: true, Fuzzy: true}, Owners: map[string]tenantLiveOwner{}}
	if p.scoreProgram != "" {
		a.Policy.ScoreProgram = p.scoreProgram
		a.Policy.SimilarityMilli = 1000
	}
	if p.curated {
		a.Policy.Curated = true
		a.Policy.Fuzzy = false
		a.Policy.SimilarityMilli = 960
		a.Policy.NameWeightMilli = 100
	}
	for _, ev := range p.events {
		id := ev.Evidence.ID
		owner := tenantLiveOwner{RecordKey: liveKey, SourceID: liveSource, Revision: "v1", LocalID: id, Explicit: true, AcquisitionID: liveDomain, Publication: "approved", Expires: p.deadline}
		if p.keys != nil {
			owner.RecordKey = p.keys[id]
		}
		if p.curated && id == "b" {
			owner.Redirect = "a"
		}
		if id == "r" {
			owner.Targets = []string{"b"}
		}
		a.Owners[id] = owner
	}
	return json.Marshal(a)
}
func (p *projectionFixture) TenantEvents(_, _, _ string) ([]byte, error) {
	return json.Marshal(p.events)
}
func (p *projectionFixture) TenantAllow(context.Context, string, string, string, string) (map[string]uint64, int64, error) {
	return p.allow, p.deadline, p.err
}

func TestTenantAuthorityRejectsCrossedBindings(t *testing.T) {
	rows := []TenantEvidence{
		{ID: "r", EntityID: liveNamespace + "person/root", Neighbors: []string{liveNamespace + "person/target"}},
		{ID: "b", EntityID: liveNamespace + "person/target"},
	}
	fixture := projectionFixture{inputID: 1, catalogID: 2, deadline: 100, events: []TenantContribution{{Evidence: rows[0]}, {Evidence: rows[1]}}}
	raw, err := fixture.TenantAuthority(t.Context(), "one", "red", "test")
	if err != nil {
		t.Fatal(err)
	}
	var authority tenantAuthority
	if err = json.Unmarshal(raw, &authority); err != nil {
		t.Fatal(err)
	}
	if err = authority.validate(rows); err != nil {
		t.Fatal(err)
	}
	root := authority.Owners["r"]
	root.Redirect = "b"
	authority.Owners["r"] = root
	if authority.validate(rows) == nil {
		t.Fatal("unconfigured redirect")
	}
	authority.Policy.Curated = true
	authority.Policy.SimilarityMilli = 900
	authority.Policy.NameWeightMilli = 100
	if err := authority.validate(rows); err != nil || authority.Policy.version() != 6 {
		t.Fatalf("live v6: %v", err)
	}
	original := authority.Owners["b"]
	for _, id := range []string{"r", "missing", "b"} {
		inverse := original
		inverse.Redirect = id
		authority.Owners["b"] = inverse
		if authority.validate(rows) == nil {
			t.Fatal("accepted invalid target", id)
		}
	}
	authority.Owners["b"] = original
	root.Redirect = ""
	authority.Owners["r"] = root
	authority.Policy.NameWeightMilli = 1001
	if authority.validate(rows) == nil {
		t.Fatal("accepted invalid weight")
	}
	authority.Policy.NameWeightMilli = 0
	authority.Policy.ScoreProgram = "cosine 500 ge prefix length max support choose"
	if err := authority.validate(rows); err != nil || authority.Policy.version() != 7 {
		t.Fatal("invalid v7 publication", err)
	}
	for _, bad := range []string{"cosine  add", "prefix support", "cosine add", "00", "-1", "1001", "other", strings.Repeat("0 ", 17) + strings.Repeat("min ", 15) + "min", "0" + strings.Repeat(" 0 add", 32)} {
		authority.Policy.ScoreProgram = bad
		if authority.validate(rows) == nil {
			t.Fatal("accepted invalid program", bad)
		}
	}
	authority.Policy.ScoreProgram = ""
	for _, mutation := range []string{"missing", "record", "domain", "mention", "expiry", "edge", "namespace"} {
		target := original
		switch mutation {
		case "missing":
			target.SourceID = ""
		case "record":
			target.RecordKey = strings.TrimSuffix(liveKey, liveDomain) + strings.Repeat("2", 64)
		case "domain":
			target.RecordKey = strings.Replace(liveKey, liveDomain, strings.Repeat("2", 64), 1)
		case "mention":
			target.LocalID = "r"
		case "expiry":
			target.Expires = 0
		case "edge":
			target.Targets = []string{"r"}
		case "namespace":
			authority.Policy.Namespace = "knowledge/v1/facts/" + strings.Repeat("g", 64) + "/"
		}
		authority.Owners["b"] = target
		if authority.validate(rows) == nil {
			t.Fatal("accepted", mutation)
		}
	}
}

func TestTenantOwnerDeadlines(t *testing.T) {
	index := tenantOrdinals{
		"short":  {expires: 10},
		"long":   {expires: 20},
		"denied": {expires: 30},
	}
	allow := map[string]uint64{"short": 1, "long": 2}
	if index.lastExpiry(allow) != 20 {
		t.Fatal("peer expired early or denied record extended grant")
	}
	delete(allow, "long")
	if index.lastExpiry(allow) != 10 {
		t.Fatal("withdrawn record extended grant")
	}
}

func TestTenantPromotion(t *testing.T) {
	for _, scenario := range []string{"rotate", "conflict", "knowledge", "legacy move", "acl conflict", "disabled", "wrong revision", "wrong audience", "stale initial", "wrong table", "rollback", "skip", "same generation", "pending", "changed readback", "changed transforms"} {
		t.Run(scenario, func(t *testing.T) {
			job := fixtureJob()
			job.Scope.TableID = 1<<63 + 3
			target := TenantIndexPromotion{TenantID: "alpha", AudienceID: "red", Collection: "handbook", TableID: job.Scope.TableID, Principal: "basic:j", Revision: 1<<62 + 7, FirstGeneration: 6, InitialVersion: 72}
			grant := TenantGrant{
				GrantEpoch: 1<<61 + 1, Enabled: true, Revision: target.Revision, AudienceID: "red", Withdrawn: []string{"a"},
				Replicate: true, Rekey: true, ExportRows: true, RawChanges: true, WasmJobs: true, RestoreRows: true,
				NativeJobs: true, Transforms: []string{"normalize"}, TenantTools: true, TenantToolWrites: true,
				GatewaySQLWrites: true, SQLTransactions: true,
			}
			key, _ := TenantGrantKey(target.TenantID, target.Principal)
			prev := TenantPublication{TableID: target.TableID, Collection: "handbook", Generation: 6, Digest: strings.Repeat("a", 64)}
			grant.Publication = &prev
			switch scenario {
			case "disabled":
				grant.Enabled = false
			case "wrong revision":
				grant.Revision++
			case "wrong audience":
				grant.AudienceID = "blue"
			case "stale initial":
				grant.Publication = nil
				target.FirstGeneration = 7
			case "wrong table":
				prev.TableID++
			case "skip":
				prev.Generation = 5
			case "rollback":
				prev.Generation = 8
			case "same generation":
				prev.Generation = 7
			}
			pages := map[string]string{}
			prefix, _ := tenantPagePrefix(target.TenantID, true)
			relocationBatches := 0
			version := uint64(73)
			commits := 0
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == "GET" {
					for name, id := range map[string]string{liveTable: "31", liveCatalog: "32"} {
						if strings.HasSuffix(r.URL.Path, "/"+name) {
							_ = json.NewEncoder(w).Encode(map[string]string{"table_id": id})
							return
						}
					}
					if strings.HasSuffix(r.URL.Path, key) {
						w.Header().Set("X-Antfly-Version", strconv.FormatUint(version, 10))
						_ = json.NewEncoder(w).Encode(grant)
						return
					}
					for k, body := range pages {
						if strings.HasSuffix(r.URL.Path, "/documents/"+k) {
							_ = json.NewEncoder(w).Encode(map[string]string{"index_page": body})
							return
						}
					}
					w.WriteHeader(404)
					return
				}
				if strings.Contains(r.URL.Path, "/tenant_grants/") {
					var batch struct {
						Inserts map[string]struct {
							Body string `json:"index_page"`
						} `json:"inserts"`
					}
					if json.NewDecoder(r.Body).Decode(&batch) != nil || len(batch.Inserts) == 0 || len(batch.Inserts) > 64 {
						t.Error("bad staging")
					}
					isACL := false
					relocation := false
					for k, v := range batch.Inserts {
						relocation = relocation || strings.HasPrefix(k, prefix)
						isACL = strings.Contains(v.Body, `"grant_key"`)
						if !strings.HasPrefix(k, "p1/") && !((scenario == "knowledge" || scenario == "legacy move") && strings.HasPrefix(k, prefix)) {
							t.Error("unchecked grant update")
						}
						pages[k] = v.Body
					}
					if relocation {
						relocationBatches++
					}
					if scenario == "conflict" || scenario == "acl conflict" && isACL {
						grant.Enabled = false
						version++
					}
					w.WriteHeader(201)
					return
				}
				commits++
				var body struct {
					Reads  []struct{ Key, Table, Version string } `json:"read_set"`
					Tables map[string]struct {
						Inserts map[string]TenantGrant `json:"inserts"`
					} `json:"tables"`
				}
				if json.NewDecoder(r.Body).Decode(&body) != nil || len(body.Reads) != 1 || body.Reads[0].Key != key || body.Reads[0].Table != "tenant_grants" || body.Reads[0].Version != strconv.Itoa(72+commits) {
					t.Error("missing original grant precondition")
					w.WriteHeader(400)
					return
				}
				if version != uint64(72+commits) {
					w.WriteHeader(409)
					_, _ = w.Write([]byte(`{"status":"aborted"}`))
					return
				}
				if scenario == "pending" {
					w.WriteHeader(202)
					_, _ = w.Write([]byte(`{"status":"committed_visibility_pending"}`))
					return
				}
				grant = body.Tables["tenant_grants"].Inserts[key]
				if grant.GrantEpoch != 1<<61+1 || grant.Publication == nil || grant.Publication.TableID != target.TableID || grant.Revision != target.Revision || len(grant.Withdrawn) != 1 || grant.Withdrawn[0] != "a" {
					t.Error("lost grant precision or withdrawal")
				}
				if !grant.Replicate || !grant.Rekey || !grant.ExportRows || !grant.RawChanges || !grant.WasmJobs || !grant.RestoreRows ||
					!grant.NativeJobs || len(grant.Transforms) != 1 || grant.Transforms[0] != "normalize" ||
					!grant.TenantTools || !grant.TenantToolWrites || !grant.GatewaySQLWrites || !grant.SQLTransactions {
					t.Error("grant rotation dropped unrelated permissions")
				}
				version++
				if scenario == "changed transforms" {
					grant.Transforms = nil
				}
				if scenario == "changed readback" {
					grant.Withdrawn = nil
				}
				_, _ = w.Write([]byte(`{"status":"committed"}`))
			}))
			defer s.Close()
			c, err := NewAntflyClient(s.URL, s.Client())
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if scenario == "legacy move" {
				// A digest authenticates bytes, including malformed directories.
				// The version 1 reader accepts at most 256 inline vectors per
				// page and has no contribution metadata or visibility lease.
				put := func(v any) string {
					data, err := json.Marshal(v)
					if err != nil {
						t.Fatal(err)
					}
					digest := fmt.Sprintf("%x", sha256.Sum256(data))
					pages["p1/"+digest] = string(data)
					return digest
				}
				job.Scope.Generation = prev.Generation
				items := make([]TenantEvidence, 257)
				for i := range items {
					items[i] = job.Events[2].Evidence
					items[i].ID = fmt.Sprintf("id-%03d", i)
				}
				for _, variant := range []string{"oversize", "revisions", "owners", "expiry", "valid"} {
					n := 256
					if variant == "oversize" {
						n++
					}
					page := tenantPage(job.Scope, items[:n])
					grant.AccessExpires = 0
					switch variant {
					case "revisions":
						page.Revisions = make([]uint64, n)
					case "owners":
						page.Owners = []tenantLiveOwner{{}}
					case "expiry":
						grant.AccessExpires = time.Now().Add(time.Hour).Unix()
					}
					prev.Digest = put(tenantManifest{
						Version: 1, TenantID: target.TenantID, AudienceID: target.AudienceID,
						Collection: prev.Collection, Generation: prev.Generation, Dimensions: job.Scope.Dimensions,
						Rows: n, Pages: []string{put(page)},
					})
					v, err := c.MoveTenantIndex(t.Context(), target.TenantID, target.Principal, version, true)
					if variant == "valid" {
						if err != nil || v != 74 || commits != 1 || relocationBatches != 2 || !grant.Publication.TenantPages {
							t.Fatal("failed to relocate a full legacy page", v, err)
						}
					} else if err == nil || commits != 0 || relocationBatches != 0 {
						t.Fatalf("staged an unreadable legacy publication (%s): %v", variant, err)
					}
				}
				return
			}
			if scenario == "knowledge" || scenario == "acl conflict" {
				ctx := t.Context()
				expiry := time.Now().Add(time.Hour)
				for i := range job.Events {
					job.Events[i].Evidence.EntityID = liveNamespace + "person/" + job.Events[i].Evidence.EntityID
				}
				job.Events[0].Evidence.Neighbors = []string{job.Events[2].Evidence.EntityID}
				job.Events[1].Evidence.Neighbors = nil
				provider := &projectionFixture{inputID: 31, catalogID: 32, events: job.Events[:3], allow: map[string]uint64{"a": 1, "b": 1, "r": 1}, deadline: expiry.Unix()}
				handle, err := c.StageTenantKnowledge(ctx, job.Scope, provider)
				if err != nil {
					t.Fatal(err)
				}
				v, err := handle.Grant(ctx, target.Principal, target.Revision, 73, expiry.Add(time.Hour))
				if scenario == "acl conflict" {
					if err == nil || grant.Enabled || commits != 1 {
						t.Fatal("concurrent revocation lost", err)
					}
					return
				}
				if err != nil || v != 74 || grant.AccessExpires != expiry.Unix() {
					t.Fatal("initial contribution access", v, err)
				}
				check := func(want byte) {
					t.Helper()
					var record tenantVisibility
					if err := json.Unmarshal([]byte(pages["p1/"+grant.AccessDigest]), &record); err != nil {
						t.Fatal(err)
					}
					bits, err := base64.StdEncoding.DecodeString(record.Allow)
					if err != nil || len(bits) != 1 || bits[0] != want {
						t.Fatal("unexpected allowed set", bits, want, err)
					}
				}
				check(7)
				if _, err = c.RevokeTenantContributions(ctx, target.TenantID, target.Principal, handle.Publication(), "b"); err != nil {
					t.Fatal(err)
				}
				check(5)
				delete(provider.allow, "a")
				if _, err = handle.Reconcile(ctx, target.Principal); err != nil {
					t.Fatal(err)
				}
				check(4)
				provider.allow["a"] = 1
				if _, err = handle.Reconcile(ctx, target.Principal); err != nil || commits != 3 {
					t.Fatal("no-op refresh wrote grant", commits, err)
				}
				check(4)
				original := *grant.Publication
				bitmap, deadline := grant.AccessDigest, grant.AccessExpires
				record := pages["p1/"+bitmap]
				// A valid binding and digest alone do not make the record
				// readable. The serving reader limits each ACL to 32 KiB.
				oversized := record + strings.Repeat(" ", (32<<10)+1-len(record))
				grant.AccessDigest = fmt.Sprintf("%x", sha256.Sum256([]byte(oversized)))
				pages["p1/"+grant.AccessDigest] = oversized
				if _, err = c.MoveTenantIndex(ctx, target.TenantID, target.Principal, version, true); err == nil || commits != 3 || relocationBatches != 0 {
					t.Fatal("relocated with an unreadable visibility record", err)
				}
				delete(pages, "p1/"+grant.AccessDigest)
				grant.AccessDigest = bitmap
				delete(pages, "p1/"+bitmap)
				if _, err = c.MoveTenantIndex(ctx, target.TenantID, target.Principal, version, true); err == nil || commits != 3 || relocationBatches != 0 {
					t.Fatal("copied without a visibility record", err)
				}
				pages["p1/"+bitmap] = record
				var block string
				for k, page := range pages {
					if strings.Contains(page, `"values"`) {
						block = k
						break
					}
				}
				if block == "" {
					t.Fatal("no vector block staged")
				}
				saved := pages[block]
				pages[block] = "broken"
				if _, err = c.MoveTenantIndex(ctx, target.TenantID, target.Principal, version, true); err == nil || commits != 3 || pages[prefix+original.Digest] != "" {
					t.Fatal("published incomplete index", err)
				}
				pages[block] = saved
				for _, partitioned := range []bool{true, true, false, true} {
					before := version
					if grant.Publication.TenantPages != partitioned {
						before++
					}
					v, err := c.MoveTenantIndex(ctx, target.TenantID, target.Principal, version, partitioned)
					if err != nil || v != before || grant.Publication.TenantPages != partitioned ||
						!grant.Publication.sameSnapshot(original) || grant.AccessExpires != deadline || grant.AccessDigest != bitmap {
						t.Fatal("failed layout change or lost ACL", v, err)
					}
					check(4)
				}
				if relocationBatches != 4 {
					t.Fatal("expected one child batch and one root per forward move", relocationBatches)
				}
				// A watcher opened before relocation must still be able to revoke.
				provider.err = errors.New("catalog unavailable")
				if err = handle.Watch(ctx, target.Principal, time.Hour); !errors.Is(err, provider.err) {
					t.Fatal("unreported failure", err)
				}
				check(0)
				return
			}
			ref, err := c.PublishTenantIndex(t.Context(), job, target)
			if scenario == "rotate" {
				if err != nil || ref == nil || ref.Generation != 7 {
					t.Fatal("rotation", err)
				}
				replay, err := c.PublishTenantIndex(t.Context(), job, target)
				if err != nil || *replay != *ref || commits != 1 {
					t.Fatal("non-idempotent replay", err)
				}
			} else if err == nil || ref != nil {
				t.Fatal("unexpected publication")
			}
			if scenario == "conflict" && (commits != 1 || grant.Enabled) {
				t.Fatal("revocation bypassed")
			}
			if scenario != "rotate" && scenario != "conflict" && scenario != "pending" && scenario != "changed readback" && scenario != "changed transforms" && commits != 0 {
				t.Fatal("unauthorized change")
			}
		})
	}
}
