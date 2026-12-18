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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

func TestTenantPromotion(t *testing.T) {
	for _, scenario := range []string{"rotate", "conflict", "disabled", "wrong revision", "wrong audience", "stale initial", "wrong table", "rollback", "skip", "same generation", "pending", "changed readback"} {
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
					if json.NewDecoder(r.Body).Decode(&batch) != nil || len(batch.Inserts) != 1 {
						t.Error("bad staging")
					}
					for k, v := range batch.Inserts {
						if !strings.HasPrefix(k, "p1/") {
							t.Error("unchecked grant update")
						}
						pages[k] = v.Body
					}
					if scenario == "conflict" {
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
				if json.NewDecoder(r.Body).Decode(&body) != nil || len(body.Reads) != 1 || body.Reads[0].Key != key || body.Reads[0].Table != "tenant_grants" || body.Reads[0].Version != "73" {
					t.Error("missing original grant precondition")
					w.WriteHeader(400)
					return
				}
				if version != 73 {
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
