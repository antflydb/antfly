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
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNativeSourceKnowledgeContributionACL(t *testing.T) {
	endpoint := os.Getenv("ANTFLY_SOURCES_E2E_URL")
	if endpoint == "" {
		t.Skip("requires disposable native owner")
	}
	require.NoError(t, ValidateEndpoint(endpoint))
	require.Contains(t, endpoint, "http://127.0.0.1:")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	p := &Publisher{Endpoint: endpoint}
	profile, domains := sharedFixtureResolution(t, endpoint, true, true)
	const reader = "basic:reader"
	profile.CatalogTable = "contribution_catalog"
	profile.Sources[0].Permissions = &Permissions{Readers: []string{reader, "basic:other"}}
	profile.Sources[3].Permissions = &Permissions{Readers: []string{reader}}
	domains, err := domains.PinAll(profile)
	require.NoError(t, err)
	s := profile.Sources[0]
	require.NoError(t, p.EnsureProfileTable(ctx, s.Table, profile.Sources))
	require.NoError(t, p.EnsureTable(ctx, s.Knowledge.Entities[0].Table))
	require.NoError(t, ReconcileSourceSearch(ctx, p, s, s.Knowledge.Audience))
	waitForKnowledgeIndex(t, ctx, p, s)
	store := CatalogStore{Client: p, Table: profile.CatalogTable}
	until := time.Now().Add(time.Hour).Unix()
	publish := func(i int, status string) {
		src := profile.Sources[i]
		b := Binding{ID: src.ID, AcquisitionID: domains[i].AcquisitionID, Table: s.Table, Knowledge: src.Knowledge, Status: status, ValidUntil: &until, Filter: SourceFilter(src.ID), Fields: CanonicalDocumentFields(), DocumentVersion: SourceRecordVersion}
		require.NoError(t, store.Publish(ctx, NewCatalogRecord(b, ProviderLocal, "pub1", *src.Permissions)))
	}
	rows := map[string]any{}
	for _, i := range []int{0, 3} {
		src := profile.Sources[i]
		key, err := IdentityKey(src.ID, src.Identity.Namespace, "report", "")
		require.NoError(t, err)
		rows[key] = map[string]any{"knowledge_permissions": map[string]Permissions{"a": {Public: true}, "b": {Public: true}}, "source_id": src.ID, "doc_type": "source_item", "source": map[string]any{"id": src.ID, "revision": "r1", "uri": "local:///report"}, "permissions": src.Permissions,
			"facts": map[string]any{"entities": []any{map[string]any{"id": "a", "text": "Alice", "label": "person"}, map[string]any{"id": "b", "text": "Acme", "label": "org"}}, "relations": []any{map[string]any{"id": "proof", "source": "a", "target": "b", "type": "WORKS_FOR"}}}}
		publish(i, "searchable")
	}
	_, err = p.call(ctx, "POST", tablePath(s.Table)+"/batch", map[string]any{"inserts": rows, "sync_level": "write"})
	require.NoError(t, err)
	index, err := domains.CompileKnowledgeProjector(p, profile)
	require.NoError(t, err)
	q, err := index.Open(ctx, "contacts", "one", "red", "people")
	require.NoError(t, err)
	mentions := []KnowledgeMention{{"a", []string{reader, "basic:other"}, []float32{1, 0}, []string{"b"}}, {"b", []string{reader}, []float32{0, 1}, nil}}
	_, err = q.AddRecord(ctx, profile.Sources[1].ID, "report", "r1", 1, mentions)
	require.Error(t, err)
	_, err = q.AddRecord(ctx, s.ID, "report", "wrong", 1, mentions)
	require.Error(t, err)
	var ids []string
	for _, i := range []int{0, 3} {
		var pair []string
		for deadline := time.Now().Add(15 * time.Second); ; {
			pair, err = q.AddRecord(ctx, profile.Sources[i].ID, "report", "r1", 1, mentions)
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal(err)
			}
			time.Sleep(150 * time.Millisecond)
		}
		ids = append(ids, pair...)
	}
	require.Len(t, ids, 4)
	authority, err := q.TenantAuthority(ctx, "one", "red", "people")
	require.NoError(t, err)
	require.Contains(t, string(authority), ids[1])
	require.Contains(t, string(authority), s.Table)
	require.Contains(t, string(authority), fmt.Sprintf(`"expires":%d`, until))
	require.Contains(t, string(authority), `"promote":true`)
	require.Contains(t, string(authority), `"fuzzy":true`)
	require.Contains(t, string(authority), `"max_edits":2`)
	require.Contains(t, string(authority), `"authority_id":17`)
	_, err = q.TenantAuthority(ctx, "one", "blue", "people")
	require.Error(t, err)
	raw, err := q.TenantEvents("one", "red", "people")
	require.NoError(t, err)
	var events []knowledgeEvent
	require.NoError(t, json.Unmarshal(raw, &events))
	require.Len(t, events, 4)
	require.Equal(t, events[0].Evidence.EntityID, events[2].Evidence.EntityID)
	require.NotEqual(t, ids[0], ids[2])
	require.Equal(t, []string{events[1].Evidence.EntityID}, events[0].Evidence.Neighbors)
	checkGateway := func(view *KnowledgeProjection, principal string, want ...string) {
		t.Helper()
		// A write acknowledgement can precede graph enrichment. While a
		// snapshot is unavailable, authorization must fail closed. Check
		// the first successful read, including immediately after revocation.
		wait, stop := context.WithTimeout(ctx, 30*time.Second)
		defer stop()
		allow, expiry, err := view.TenantAllow(wait, "one", "red", "people", principal)
		for err != nil {
			require.Empty(t, allow)
			require.Zero(t, expiry)
			status, ok := err.(*PublishHTTPError)
			if !ok || status.Status != http.StatusServiceUnavailable {
				t.Fatal(err)
			}
			select {
			case <-wait.Done():
				t.Fatal(err)
			case <-time.After(max(100*time.Millisecond, time.Until(status.RetryAt))):
			}
			allow, expiry, err = view.TenantAllow(wait, "one", "red", "people", principal)
		}
		require.Len(t, allow, len(want))
		for _, id := range want {
			require.Equal(t, uint64(1), allow[id])
			require.Equal(t, until, expiry)
		}
	}
	// Exercise the same immutable projection and grants through every
	// public ingress, including voters that cannot publish derived state.
	gateways := []*KnowledgeProjection{q}
	for _, address := range strings.Fields(os.Getenv("ANTFLY_SOURCES_E2E_GATEWAYS")) {
		if address == endpoint {
			continue
		}
		require.NoError(t, ValidateEndpoint(address))
		require.True(t, strings.HasPrefix(address, "http://127.0.0.1:"))
		view := *q
		view.client.Endpoint = address
		gateways = append(gateways, &view)
	}
	check := func(principal string, want ...string) {
		t.Helper()
		for _, view := range gateways {
			checkGateway(view, principal, want...)
		}
	}
	check(reader, ids...)
	check("basic:other", ids[0])
	check("basic:nobody")
	// Change one mention without changing the publication, source ACL,
	// revision, or peer mention. The other owner of Alice survives.
	key, err := IdentityKey(s.ID, s.Identity.Namespace, "report", "")
	require.NoError(t, err)
	row := rows[key].(map[string]any)
	row["knowledge_permissions"] = map[string]Permissions{"a": {Readers: []string{"basic:other"}}, "b": {Public: true}}
	// A pending index barrier still commits the ACL update. Do not replay
	// the batch. The first readable snapshot must enforce the narrower ACL.
	if err := p.Batch(ctx, s.Table, map[string]any{key: row}, nil); err != nil {
		require.ErrorIs(t, err, ErrBatchCommittedPending)
	}
	check(reader, ids[1:]...)
	check("basic:other", ids[0])
	publish(0, "stale")
	check(reader, ids[2:]...)
	check("basic:other")
	publish(3, "stale")
	check(reader)
	if path := os.Getenv("ANTFLY_SOURCES_KNOWLEDGE_PROBE_STATE"); path != "" {
		// Leave two live owners and the narrowed primary for the SDK probe.
		publish(0, "searchable")
		publish(3, "searchable")
		data, err := json.Marshal(map[string]any{"profile": profile, "pins": domains})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, data, 0600))
	}
}

func TestContributionRecordRequiresLiveOwner(t *testing.T) {
	owner := contributionOwner{key: "record", sourceID: "s", revision: "r", localID: "a"}
	for _, tc := range []struct {
		acl  string
		want bool
	}{
		{"", true},
		{`,"knowledge_permissions":null`, false},
		{`,"knowledge_permissions":{}`, false},
		{`,"knowledge_permissions":{"a":{"readers":["basic:other"]}}`, false},
		{`,"knowledge_permissions":{"a":{"readers":["basic:r"]}}`, true},
	} {
		var record contributionRecord
		require.NoError(t, json.Unmarshal([]byte(`{"source_id":"s","source":{"id":"s","revision":"r"},"permissions":{"public":true}`+tc.acl+"}"), &record))
		require.Equal(t, tc.want, record.permits(owner, "basic:r"))
		withMap := owner
		withMap.explicit = true
		require.Equal(t, tc.want && tc.acl != "", record.permits(withMap, "basic:r"))
		record.Source.Revision = "new"
		require.False(t, record.permits(owner, "basic:r"))
	}
}

func TestProjectionCuratedRedirect(t *testing.T) {
	q := &KnowledgeProjection{seen: map[string]int{"a": 0, "b": 1, "c": 2}}
	for _, id := range []string{"ns/person/a", "ns/person/b", "ns/org/c"} {
		q.events = append(q.events, knowledgeEvent{Evidence: contribution{EntityID: id}})
	}
	require.Error(t, q.Redirect("a", "b"))
	q.curated = true
	require.Error(t, q.Redirect("a", "missing"))
	require.Error(t, q.Redirect("missing", "b"))
	require.Error(t, q.Redirect("a", "c"))
	require.NoError(t, q.Redirect("a", "b"))
	require.Error(t, q.Redirect("a", "b"))
	require.Equal(t, "b", q.events[0].redirect)
}

func TestTenantAuthorityPin(t *testing.T) {
	p, pins := sharedFixtureResolution(t, "http://127.0.0.1:8080", true, true)
	d := pins[0]
	initial, err := d.RecordNamespace()
	require.NoError(t, err)
	scored := d
	scored.SimilarityMilli = 900
	scored.ScoreProgram = "cosine 800 mul prefix 200 mul add"
	first, err := scored.RecordNamespace()
	require.NoError(t, err)
	require.NotEqual(t, initial, first)
	scored.ScoreProgram = "cosine"
	second, err := scored.RecordNamespace()
	require.NoError(t, err)
	require.NotEqual(t, first, second)
	scored.ScoreProgram = "cosine add"
	_, err = scored.RecordNamespace()
	require.Error(t, err)
	for _, kind := range []string{"authority", "distance", "curated", "semantic", "weight", "threshold", "missing", "excess", "mixed"} {
		changed := d
		switch kind {
		case "authority":
			changed.AuthorityID++
		case "curated":
			changed.Curated = true
		case "semantic":
			changed.SimilarityMilli = 900
			changed.NameWeightMilli = 50
		case "weight":
			changed.NameWeightMilli = 10
		case "threshold":
			changed.SimilarityMilli = 1001
		case "distance":
			changed.MaxEdits = 4
		case "missing":
			changed.Fuzzy = false
		case "excess":
			changed.MaxEdits = 5
		case "mixed":
			changed.ContributionACL = false
		}
		value, err := changed.RecordNamespace()
		if kind == "authority" || kind == "distance" || kind == "curated" || kind == "semantic" {
			require.NoError(t, err)
			require.NotEqual(t, initial, value)
		} else {
			require.Error(t, err)
		}
		_, err = changed.Pin(p)
		require.Error(t, err)
	}
}

func TestKnowledgeContributionPolicy(t *testing.T) {
	require.Equal(t, "alice_smith", mentionSlug("  Alice’s  Smith!"))
	require.Equal(t, "a_lovelace", mentionSlug("A. Lovelace's"))
	require.Empty(t, mentionSlug("..."))
	profile, domains := sharedFixture(t, "http://127.0.0.1:8080", true)
	d := domains[0]
	_, _, _, err := d.BuildKnowledgeProcessing(KnowledgePreset{Name: "facts", Field: "facts", Resolver: map[string]any{"promote": true}})
	require.NoError(t, err)
	_, _, _, err = d.BuildKnowledgeProcessing(KnowledgePreset{Name: "facts", Field: "facts", Resolver: map[string]any{"candidate_search": "prefix"}})
	require.Error(t, err)
	d.ContributionACL = false
	uniform, _, _ := d.Tables()
	require.NotEqual(t, profile.Sources[0].Table, uniform)
	require.NoError(t, domains.validate(profile, ""))
	profile.Sources[0].Processing.Indexes[0].Config["resolvers"].([]any)[0].(map[string]any)["candidate_search"] = "ann"
	_, err = domains.PinAll(profile)
	require.Error(t, err)
}

func cardinalityProfile(t *testing.T, endpoint string, count int) (Profile, KnowledgeDomains) {
	profile, domains := sharedFixture(t, endpoint, true)
	s, d := profile.Sources[0], domains[0]
	profile.Sources = nil
	domains = nil
	for i := range count {
		d.SourceID = fmt.Sprintf("11111111-1111-4111-8111-%012d", i)
		d.TenantID = fmt.Sprintf("tenant-%05d", i)
		s.ID = d.SourceID
		s.Identity.Namespace, _ = d.RecordNamespace()
		k := *s.Knowledge
		k.Entities = append([]EntityBinding(nil), k.Entities...)
		k.Audience, _ = d.identity()
		k.Entities[0].Namespace = "knowledge/v1/facts/" + s.Identity.Namespace[len("knowledge/v1/"):] + "/"
		s.Knowledge = &k
		profile.Sources = append(profile.Sources, s)
		domains = append(domains, d)
	}
	return profile, domains
}

func TestSharedKnowledgePurgeLargeProfile(t *testing.T) {
	profile, _ := cardinalityProfile(t, "http://127.0.0.1:8080", 800)
	svc := &Service{directory: t.TempDir(), profile: profile}
	queue := sourcePurges{Version: 1, Sources: slices.Clone(profile.Sources[:400])}
	require.NoError(t, writeJSON(svc.purgePath(), queue, MaxProfileBytes))
	removed := map[string]bool{profile.Sources[0].ID: true}
	require.NoError(t, svc.commitPurgeCompletion(queue, 1, removed))
	var persisted Profile
	require.NoError(t, loadJSON(svc.profilePath(), &persisted, MaxProfileBytes))
	require.Len(t, persisted.Sources, 799)
	require.Equal(t, profile.Sources[1].ID, persisted.Sources[0].ID)
	require.NoError(t, svc.queuePurge(profile.Sources[400]))
	pending, err := svc.readPurges()
	require.NoError(t, err)
	require.Len(t, pending.Sources, 400)
	require.Equal(t, profile.Sources[1].ID, pending.Sources[0].ID)
}

func TestSharedKnowledgeCheckpointInterrupted(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "interrupted", http.StatusForbidden)
	}))
	defer server.Close()
	profile, domains := cardinalityProfile(t, server.URL, 17)
	pins, err := domains.PinAll(profile)
	require.NoError(t, err)
	runner := &Runner{Profile: profile, KnowledgeDomains: pins, StateDir: t.TempDir()}
	require.Error(t, runner.Sync(t.Context()))
	var catalog Catalog
	require.NoError(t, loadJSON(runner.CatalogPath, &catalog, MaxCatalogBytes))
	require.Len(t, catalog.Sources, 17)
	// The active pair is invalidated before any I/O. Later batches haven't
	// started and no source in the interrupted batch has a publication.
	for i, b := range catalog.Sources {
		if i < 2 {
			require.Equal(t, "syncing", b.Status)
		} else {
			require.Equal(t, "pending", b.Status)
		}
		require.Empty(t, b.AcquisitionID)
		require.Empty(t, b.PublishedRevision)
		require.Nil(t, b.ValidUntil)
	}
}

func TestSharedKnowledgeCardinality(t *testing.T) {
	if testing.Short() {
		t.Skip("large profile")
	}
	profile, domains := cardinalityProfile(t, "http://127.0.0.1:8080", MaxProfileSources)
	start := time.Now()
	pinned, err := domains.PinAll(profile)
	require.NoError(t, err)
	duration := time.Since(start)
	start = time.Now()
	lookup := pinned.audienceLookup("")
	for _, s := range profile.Sources {
		if lookup(s.ID) != s.Knowledge.Audience {
			t.Fatal(s.ID)
		}
	}
	elapsed := time.Since(start)
	index, err := pinned.CompileKnowledgeProjector(&Publisher{Endpoint: profile.Endpoint}, profile)
	require.NoError(t, err)
	require.Len(t, index.scopes, len(domains))
	for _, d := range domains {
		owners := index.scopes[projectionScope{d.SharedGroup, d.TenantID, d.AudienceID}]
		if len(owners) != 1 || owners[0].source.ID != d.SourceID {
			t.Fatal(d.SourceID)
		}
	}
	config, err := json.Marshal(profile)
	require.NoError(t, err)
	policy, err := json.Marshal(pinned)
	require.NoError(t, err)
	require.LessOrEqual(t, len(config), MaxProfileBytes)
	require.LessOrEqual(t, len(policy), MaxKnowledgeDomainsBytes)
	require.Equal(t, 625, knowledgeCheckpointSize(profile, ""))
	require.Equal(t, 1, knowledgeCheckpointSize(profile, profile.Sources[0].ID))
	t.Logf("owners=%d profile_bytes=%d policy_bytes=%d pin_validate=%s index_and_lookup=%s", len(pinned), len(config), len(policy), duration, elapsed)
}

// Optional native load on the disposable source owner, one physical
// table pair and the same Alice -> Acme extraction in every domain.
func TestNativeSourceKnowledgeCardinality(t *testing.T) {
	endpoint := os.Getenv("ANTFLY_SOURCES_E2E_URL")
	size := os.Getenv("ANTFLY_SOURCES_KNOWLEDGE_SCALE")
	if endpoint == "" || size == "" {
		t.Skip("set ANTFLY_SOURCES_KNOWLEDGE_SCALE on the disposable owner")
	}
	require.NoError(t, ValidateEndpoint(endpoint))
	require.Contains(t, endpoint, "http://127.0.0.1:")
	n, err := strconv.Atoi(size)
	require.NoError(t, err)
	require.True(t, n >= 3 && n <= MaxProfileSources)
	ctx, cancel := context.WithTimeout(t.Context(), 24*time.Minute)
	defer cancel()
	p := &Publisher{Endpoint: endpoint}
	profile, domains := cardinalityProfile(t, endpoint, n)
	_, err = domains.PinAll(profile)
	require.NoError(t, err)
	first := profile.Sources[0]
	require.NoError(t, p.EnsureTable(ctx, first.Knowledge.Entities[0].Table))
	require.NoError(t, p.EnsureProfileTable(ctx, first.Table, profile.Sources))
	require.NoError(t, ReconcileSourceSearch(ctx, p, first, first.Knowledge.Audience))
	start := time.Now()
	for offset := 0; offset < n; offset += 100 {
		rows := map[string]any{}
		for i := offset; i < min(n, offset+100); i++ {
			s := profile.Sources[i]
			key, err := IdentityKey(s.ID, s.Identity.Namespace, "shared", "")
			require.NoError(t, err)
			rows[key] = map[string]any{"source_id": s.ID, "doc_type": "source_item", "source": map[string]any{"id": s.ID, "revision": "r1", "uri": "local:///report"}, "permissions": s.Permissions,
				"facts": map[string]any{"entities": []any{map[string]any{"id": "a", "text": "Alice", "label": "person"}, map[string]any{"id": "b", "text": "Acme", "label": "org"}}, "relations": []any{map[string]any{"id": fmt.Sprintf("support-%05d", i), "source": "a", "target": "b", "type": "WORKS_FOR"}}}}
		}
		_, err = p.call(ctx, "POST", tablePath(first.Table)+"/batch", map[string]any{"inserts": rows, "sync_level": "write"})
		require.NoError(t, err)
	}
	written := time.Since(start)
	until := time.Now().Add(time.Hour).Unix()
	query := func(i int) error {
		s := profile.Sources[i]
		ns := s.Knowledge.Entities[0].Namespace
		b := Binding{ID: s.ID, Table: s.Table, Knowledge: s.Knowledge, Status: "searchable", ValidUntil: &until}
		raw, err := p.QueryKnowledge(ctx, b, KnowledgeRequest{Graph: "facts", Entity: "facts", Start: []string{ns + "person/alice"}, Depth: 2, Limit: 10}, s.Knowledge.Audience)
		if err != nil {
			return err
		}
		want := fmt.Sprintf("support-%05d", i)
		if !strings.Contains(string(raw), want) || strings.Contains(strings.ReplaceAll(string(raw), want, ""), "support-") || !strings.Contains(string(raw), ns+"org/acme") {
			return fmt.Errorf("incorrect graph for domain %d", i)
		}
		return nil
	}
	for _, i := range []int{0, n / 2, n - 1} {
		for report := time.Now().Add(30 * time.Second); ; {
			last := query(i)
			if last == nil {
				break
			}
			if ctx.Err() != nil {
				t.Fatalf("domain %d did not become queryable: %v", i, last)
			}
			if time.Now().After(report) {
				var status struct {
					Status struct {
						Edges      int  `json:"total_edges"`
						Rebuilding bool `json:"rebuilding"`
					} `json:"status"`
				}
				raw, _ := p.InspectSearchIndex(ctx, first.Table, first.Knowledge.Graphs[0].Index)
				_ = json.Unmarshal(raw, &status)
				t.Logf("after %s, domain %d, edges=%d rebuilding=%t, %v", time.Since(start), i, status.Status.Edges, status.Status.Rebuilding, last)
				report = time.Now().Add(30 * time.Second)
			}
			time.Sleep(300 * time.Millisecond)
		}
	}
	ready := time.Since(start)
	t.Logf("shared owners=%d write=%s three_probes_ready=%s", n, written, ready)
	// Check every domain under concurrent load. Repeat in reverse order
	// while repeatedly hitting one shared hot tenant between ordinary reads.
	for _, hot := range []bool{false, true} {
		start = time.Now()
		clients := min(8, n)
		times := make([]time.Duration, n)
		extra := make([]time.Duration, n)
		var group sync.WaitGroup
		for worker := range clients {
			group.Go(func() {
				for j := worker; j < n; j += clients {
					if ctx.Err() != nil {
						return
					}
					i := j
					if hot {
						i = n - j - 1
					}
					begin := time.Now()
					if err := query(i); err != nil {
						t.Errorf("domain %d: %v", i, err)
						cancel()
						return
					}
					times[j] = time.Since(begin)
					if hot {
						begin = time.Now()
						if err := query(0); err != nil {
							t.Errorf("hot domain: %v", err)
							cancel()
							return
						}
						extra[j] = time.Since(begin)
					}
				}
			})
		}
		group.Wait()
		require.NoError(t, ctx.Err())
		elapsed := time.Since(start)
		if hot {
			times = append(times, extra...)
		}
		slices.Sort(times)
		require.Positive(t, times[0])
		t.Logf("clients=%d hot=%t checked=%d reads=%d elapsed=%s qps=%.1f p50=%s p95=%s p99=%s", clients, hot, n, len(times), elapsed, float64(len(times))/elapsed.Seconds(), times[len(times)/2], times[len(times)*95/100], times[len(times)*99/100])
	}
}
