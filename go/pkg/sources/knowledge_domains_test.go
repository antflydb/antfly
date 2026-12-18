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

package sources

import (
	"strings"
	"testing"
)

func TestPrivateKnowledgeDomains(t *testing.T) {
	domains := KnowledgeDomains{
		{TenantID: "alpha", AudienceID: "red", SourceID: testSourceID},
		{TenantID: "alpha", AudienceID: "blue", SourceID: "22222222-2222-4222-8222-222222222222"},
		{TenantID: "beta", AudienceID: "red", SourceID: "33333333-3333-4333-8333-333333333333"},
	}
	profile := Profile{Version: 1, Endpoint: "http://127.0.0.1:8080", Connections: map[string]Connection{"local": {Provider: ProviderLocal, LocalRoot: t.TempDir()}}}
	names := map[string]bool{}
	for _, d := range domains {
		plan, k, artifact, err := d.BuildKnowledgeProcessing(KnowledgePreset{Name: "facts", Field: "facts", Resolver: map[string]any{"promote": true}})
		if err != nil {
			t.Fatal(err)
		}
		table, entities, err := d.Tables()
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{table, entities, k.Audience, k.Entities[0].Namespace, artifact.Artifact, k.Graphs[0].Index, k.Entities[0].Resolver} {
			if names[id] || id == "" {
				t.Fatalf("identity collision %q", id)
			}
			names[id] = true
		}
		profile.Sources = append(profile.Sources, Source{ID: d.SourceID, Connection: "local", Table: table, Processing: &plan, Knowledge: &k, SearchVersion: 2, Artifacts: []ArtifactBinding{artifact}, Permissions: &Permissions{Readers: []string{"owner"}}})
	}
	for i, d := range domains {
		var err error
		domains[i], err = d.Pin(profile)
		if err != nil {
			t.Fatal(err)
		}
	}
	runner := Runner{KnowledgeDomains: domains, Profile: cloneProfile(profile), StateDir: "state", CatalogPath: "catalog"}
	if err := runner.validate(); err != nil {
		t.Fatal(err)
	}
	s := profile.Sources[0]
	k := s.Knowledge
	b := Binding{Table: s.Table, ID: s.ID, Knowledge: k}
	q := KnowledgeRequest{Graph: "facts", Entity: "facts", Start: []string{k.Entities[0].Namespace + "john-smith"}}
	wire, err := BuildKnowledgeQuery(b, q, k.Audience)
	if err != nil || !strings.Contains(string(wire), "/metadata/security_domain") || !strings.Contains(string(wire), s.ID) {
		t.Fatal("missing graph provenance", err)
	}
	if _, err = BuildKnowledgeQuery(b, q, profile.Sources[1].Knowledge.Audience); err == nil {
		t.Fatal("wrong audience")
	}
	b.AcquisitionID, err = sourceAcquisitionIdentity(s, profile.Connections[s.Connection])
	if err != nil {
		t.Fatal(err)
	}
	if actual, err := domains.CatalogAudience(profile, profile.Endpoint, b); err != nil || actual != k.Audience {
		t.Fatal("missing pin", err)
	}
	if _, err := domains.CatalogAudience(profile, profile.Endpoint+"/other", b); err == nil {
		t.Fatal("untrusted destination")
	}
	t.Run("revocation survives service restart", func(t *testing.T) {
		t.Setenv(LocalRootsEnv, profile.Connections["local"].LocalRoot)
		options := ServiceOptions{KnowledgeDomains: domains, Profile: profile, StateDir: t.TempDir(), PublicURL: "https://source.example", AdminToken: serviceTestToken, MediaKey: serviceTestKey}
		service, err := NewService(options)
		if err != nil {
			t.Fatal(err)
		}
		if code := serviceCall(service, "DELETE", "/v1/connections/local", nil).Code; code != 200 {
			service.Close()
			t.Fatal(code)
		}
		if err = service.Close(); err != nil {
			t.Fatal(err)
		}
		service, err = NewService(options)
		if err != nil {
			t.Fatal(err)
		}
		defer service.Close()
		if _, err = domains.CatalogAudience(service.profile, profile.Endpoint, b); err == nil {
			t.Fatal("revoked catalog")
		}
		if _, err = domains.ProcessingAudience(service.profile, b.ID, ""); err == nil {
			t.Fatal("revoked processing")
		}
		changed := cloneProfile(service.profile)
		changed.Sources[0].Permissions.Public = true
		if err := service.validateProfile(changed); err == nil {
			t.Fatal("revoked source lost its ownership constraints")
		}
		if code := serviceCall(service, "PUT", "/v1/connections/local", Connection{Provider: ProviderLocal, LocalRoot: t.TempDir()}).Code; code != 400 {
			t.Fatal("replaced acquisition", code)
		}
		if response := serviceCall(service, "PUT", "/v1/connections/local", profile.Connections["local"]); response.Code != 200 {
			t.Fatal("approved acquisition", response.Code, response.Body)
		}
	})
	b.AcquisitionID = "stale"
	if _, err := domains.CatalogAudience(profile, profile.Endpoint, b); err == nil {
		t.Fatal("stale catalog")
	}
	b.Table = profile.Sources[1].Table
	if _, err := EntityResources(b, "facts"); err == nil {
		t.Fatal("wrong administrative target")
	}
	if _, err = BuildKnowledgeQuery(b, q, k.Audience); err == nil {
		t.Fatal("wrong table")
	}
	for _, mutate := range []func(*Runner){
		func(r *Runner) { r.KnowledgeDomains = nil; r.KnowledgeAudience = k.Audience },
		func(r *Runner) { r.KnowledgeDomains[0].TenantID = "beta" },
		func(r *Runner) { r.KnowledgeDomains[0].AudienceID = "blue" },
		func(r *Runner) { r.Profile.Sources[0].Permissions.Public = true },
		func(r *Runner) { r.Profile.Sources[0].Table = r.Profile.Sources[1].Table },
		func(r *Runner) {
			r.Profile.Sources[0].Knowledge.Entities[0].Table = r.Profile.Sources[1].Knowledge.Entities[0].Table
		},
		func(r *Runner) { r.Profile.Sources[0].Processing.Indexes[0].Config["extra"] = "untrusted" },
		func(r *Runner) { r.Profile.Sources[0].Processing = nil },
		func(r *Runner) { r.Profile.Sources[0].Knowledge = nil },
		func(r *Runner) { r.Profile.Sources[0].Config = []byte(`{"path":"other"}`) },
		func(r *Runner) {
			r.Profile.Sources = append(r.Profile.Sources, Source{ID: "44444444-4444-4444-8444-444444444444", Table: k.Entities[0].Table, Connection: "local", Permissions: &Permissions{}})
		},
	} {
		bad := runner
		bad.KnowledgeDomains = append(KnowledgeDomains(nil), domains...)
		bad.Profile = cloneProfile(profile)
		mutate(&bad)
		if err := bad.validate(); err == nil {
			t.Fatal("accepted invalid deployment")
		}
	}
}
