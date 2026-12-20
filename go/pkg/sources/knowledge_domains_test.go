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

	"github.com/stretchr/testify/require"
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

func sharedKnowledgeFixture(t *testing.T, endpoint string) (Profile, KnowledgeDomains) {
	return sharedFixture(t, endpoint, false)
}
func sharedFixture(t *testing.T, endpoint string, acl bool) (Profile, KnowledgeDomains) {
	return sharedFixtureResolution(t, endpoint, acl, false)
}
func sharedFixtureResolution(t *testing.T, endpoint string, acl, resolve bool) (Profile, KnowledgeDomains) {
	t.Helper()
	domains := KnowledgeDomains{
		{SharedGroup: "contacts", TenantID: "one", AudienceID: "red", SourceID: testSourceID},
		{SharedGroup: "contacts", TenantID: "one", AudienceID: "blue", SourceID: "22222222-2222-4222-8222-222222222222"},
		{SharedGroup: "contacts", TenantID: "two", AudienceID: "red", SourceID: "33333333-3333-4333-8333-333333333333"},
		{SharedGroup: "contacts", TenantID: "one", AudienceID: "red", SourceID: "44444444-4444-4444-8444-444444444444"},
	}
	profile := Profile{Version: 1, Endpoint: endpoint, Connections: map[string]Connection{"local": {Provider: ProviderLocal}}}
	for i := range domains {
		domains[i].ContributionACL = acl
		domains[i].Fuzzy = resolve
		if resolve {
			domains[i].MaxEdits = 2
			domains[i].AuthorityID = 17
		}
		d := domains[i]
		input, _, err := d.Tables()
		require.NoError(t, err)
		ns, err := d.RecordNamespace()
		require.NoError(t, err)
		resolver := map[string]any{"promote": true}
		if acl && !resolve {
			resolver = nil
		}
		plan, k, artifact, err := d.BuildKnowledgeProcessing(KnowledgePreset{Name: "facts", Field: "facts", Resolver: resolver})
		require.NoError(t, err)
		profile.Sources = append(profile.Sources, Source{ID: d.SourceID, Identity: Identity{Namespace: ns}, Table: input, Connection: "local", Permissions: &Permissions{Readers: []string{d.TenantID + "-" + d.AudienceID}}, SearchVersion: 2, Artifacts: []ArtifactBinding{artifact}, Knowledge: &k, Processing: &plan})
	}
	for i, d := range domains {
		var err error
		domains[i], err = d.Pin(profile)
		require.NoError(t, err)
	}
	return profile, domains
}

func TestSharedKnowledgeDomains(t *testing.T) {
	profile, domains := sharedKnowledgeFixture(t, "http://127.0.0.1:8080")
	r := Runner{Profile: cloneProfile(profile), KnowledgeDomains: domains, StateDir: "state", CatalogPath: "catalog"}
	require.NoError(t, r.validate())
	ns := func(i int) string { return profile.Sources[i].Knowledge.Entities[0].Namespace }
	for i, s := range profile.Sources {
		require.Equal(t, profile.Sources[0].Table, s.Table)
		require.Equal(t, profile.Sources[0].Processing, s.Processing)
		require.Equal(t, profile.Sources[0].Knowledge.Entities[0].Table, s.Knowledge.Entities[0].Table)
		key, err := IdentityKey(s.ID, s.Identity.Namespace, "report", "doc")
		require.NoError(t, err)
		require.True(t, strings.HasPrefix(key, RecordPrefix(s.ID)+"k1/"+strings.TrimPrefix(s.Identity.Namespace, "knowledge/v1/")+"/"))
		b := Binding{Table: s.Table, ID: s.ID, Knowledge: s.Knowledge, AcquisitionID: domains[i].AcquisitionID}
		approved, err := domains.CatalogAudience(profile, profile.Endpoint, b)
		require.NoError(t, err)
		require.Equal(t, s.Knowledge.Audience, approved)
		resources, err := EntityResources(b, "facts")
		require.NoError(t, err)
		require.NotContains(t, resources, "render")
		require.NotContains(t, resources, "resolve")
		_, err = EntityCurationResources(b, "facts", ns((i+1)%3)+"person/alice")
		require.Error(t, err)
		other := b
		other.Knowledge = profile.Sources[(i+1)%3].Knowledge
		_, err = domains.CatalogAudience(profile, profile.Endpoint, other)
		require.Error(t, err)
		req := KnowledgeRequest{Graph: "facts", Entity: "facts", Start: []string{ns(i) + "person/alice"}}
		wire, err := BuildKnowledgeQuery(b, req, s.Knowledge.Audience)
		require.NoError(t, err)
		require.Contains(t, string(wire), "/metadata/security_domain")
		req.Start = []string{ns((i+1)%3) + "person/alice"}
		_, err = BuildKnowledgeQuery(b, req, s.Knowledge.Audience)
		require.Error(t, err)
		req.Entity = ""
		_, err = BuildKnowledgeQuery(b, req, s.Knowledge.Audience)
		require.Error(t, err)
	}
	require.Equal(t, ns(0), ns(3))
	require.NotEqual(t, ns(0), ns(1))
	require.NotEqual(t, ns(0), ns(2))
	r.Profile.Sources[0].Identity.Namespace = r.Profile.Sources[1].Identity.Namespace
	require.Error(t, r.validate())
	r.Profile = cloneProfile(profile)
	r.Profile.Sources[0].Knowledge.Entities[0].Namespace = ns(1)
	require.Error(t, r.validate())
	r.Profile = cloneProfile(profile)
	r.KnowledgeDomains = nil
	r.KnowledgeAudience = profile.Sources[0].Knowledge.Audience
	require.Error(t, r.validate())
}

func TestSharedKnowledgeRejectsIncompatiblePins(t *testing.T) {
	for _, change := range []string{"permissions", "expiry", "recipe"} {
		t.Run(change, func(t *testing.T) {
			profile, domains := sharedKnowledgeFixture(t, "http://127.0.0.1:8080")
			source := &profile.Sources[3]
			switch change {
			case "permissions":
				source.Permissions.Readers = []string{"other"}
			case "expiry":
				source.PermissionTTLSeconds = 300
			case "recipe":
				plan, k, artifact, err := domains[3].BuildKnowledgeProcessing(KnowledgePreset{Name: "people", Field: "facts"})
				require.NoError(t, err)
				source.Processing, source.Knowledge, source.Artifacts = &plan, &k, []ArtifactBinding{artifact}
			}
			var err error
			domains[3], err = domains[3].Pin(profile)
			require.NoError(t, err)
			require.Error(t, domains.validate(profile, ""))
		})
	}
}
