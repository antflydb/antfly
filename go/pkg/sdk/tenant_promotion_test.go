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
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

type projectionFixture struct {
	events   []TenantContribution
	allow    map[string]uint64
	deadline int64
	err      error
}

func (p *projectionFixture) TenantEvents(_, _, _ string) ([]byte, error) {
	return json.Marshal(p.events)
}
func (p *projectionFixture) TenantAllow(context.Context, string, string, string, string) (map[string]uint64, int64, error) {
	return p.allow, p.deadline, p.err
}

func TestTenantPromotion(t *testing.T) {
	for _, scenario := range []string{"rotate", "conflict", "knowledge", "acl conflict", "disabled", "wrong revision", "wrong audience", "stale initial", "wrong table", "rollback", "skip", "same generation", "pending", "changed readback"} {
		t.Run(scenario, func(t *testing.T) {
			job := fixtureJob()
			job.Scope.TableID = 1<<63 + 3
			target := TenantIndexPromotion{TenantID: "alpha", AudienceID: "red", Collection: "handbook", TableID: job.Scope.TableID, Principal: "basic:j", Revision: 1<<62 + 7, FirstGeneration: 6, InitialVersion: 72}
			grant := TenantGrant{Enabled: true, Revision: target.Revision, AudienceID: "red", Withdrawn: []string{"a"}}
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
			version := uint64(73)
			commits := 0
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == "GET" {
					if strings.HasSuffix(r.URL.Path, key) {
						w.Header().Set("X-Antfly-Version", strconv.FormatUint(version, 10))
						_ = json.NewEncoder(w).Encode(grant)
						return
					}
					for k, body := range pages {
						if strings.HasSuffix(r.URL.Path, k) {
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
					for k, v := range batch.Inserts {
						isACL = strings.Contains(v.Body, `"grant_key"`)
						if !strings.HasPrefix(k, "p1/") {
							t.Error("unchecked grant update")
						}
						pages[k] = v.Body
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
				if grant.Publication == nil || grant.Publication.TableID != target.TableID || grant.Revision != target.Revision || len(grant.Withdrawn) != 1 || grant.Withdrawn[0] != "a" {
					t.Error("lost grant precision or withdrawal")
				}
				version++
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
			if scenario == "knowledge" || scenario == "acl conflict" {
				ctx := t.Context()
				expiry := time.Now().Add(time.Hour)
				provider := &projectionFixture{events: job.Events[:3], allow: map[string]uint64{"a": 1, "b": 1, "r": 1}, deadline: expiry.Unix()}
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
			if scenario != "rotate" && scenario != "conflict" && scenario != "pending" && scenario != "changed readback" && commits != 0 {
				t.Fatal("unauthorized change")
			}
		})
	}
}
