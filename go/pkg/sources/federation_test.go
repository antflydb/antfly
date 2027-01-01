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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/antflydb/antfly/go/pkg/sources/internal/httpresponse"
	"github.com/antflydb/antfly/go/pkg/sources/management"
	"github.com/stretchr/testify/require"
)

type liveFixture func(context.Context, RankedQuery) (RankedPage, error)

func (f liveFixture) Search(ctx context.Context, q RankedQuery) (RankedPage, error) { return f(ctx, q) }

func fixtureTarget(id string, p RankedProvider) SearchTarget {
	return SearchTarget{Source: management.RankedSource{Id: id, Name: id, Provider: "fixture", Mode: "live", Status: "connected", Methods: []string{"keyword"}}, Provider: p, Fence: "first"}
}
func TestFederationViewerDeadlinePreservesFinalGrantCheck(t *testing.T) {
	for _, revoke := range []bool{false, true} {
		t.Run(fmt.Sprintf("revoke=%t", revoke), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				healthy := fixtureTarget("live", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
					return RankedPage{Hits: []management.RankedHit{{ItemId: "permitted"}}}, nil
				}))
				var completed bool
				drive := fixtureTarget("drive", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
					return RankedPage{
						Hits: []management.RankedHit{{ItemId: "unverified"}},
						proofs: []viewerProof{{items: []ViewerItem{{}}, check: func(ctx context.Context, _ []ViewerItem) ([]bool, error) {
							<-ctx.Done()
							completed = true
							if revoke {
								healthy.Fence = "changed"
							}
							return nil, ctx.Err()
						}}},
					}, nil
				}))
				drive.Source.Mode, drive.Source.Status = "indexed", "searchable"
				var checkedAfterTimeout bool
				f := Federation{Scope: "alice", Resolve: func(ctx context.Context) ([]SearchTarget, error) {
					if completed && ctx.Err() == nil {
						checkedAfterTimeout = true
					}
					return []SearchTarget{drive, healthy}, nil
				}}
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				catalog, err := f.RankedCatalog(ctx, 10, "")
				require.NoError(t, err)
				out, err := f.RankedSearch(ctx, management.RankedRequest{
					Text: "test", Revision: catalog.Revision, Sources: []string{"drive", "live"}, AllowLive: true,
				})
				require.True(t, checkedAfterTimeout, "final authorization still needs time to run")
				require.NoError(t, ctx.Err())
				require.True(t, out.Partial)
				require.Len(t, out.Outcomes, 2)
				require.Equal(t, "timeout", out.Outcomes[0].Status)
				if revoke {
					require.Error(t, err)
					require.Empty(t, out.Hits)
					require.Equal(t, "access_changed", out.Outcomes[1].Status)
					return
				}
				require.NoError(t, err)
				require.Len(t, out.Hits, 1)
				require.Equal(t, "permitted", out.Hits[0].ItemId)
				require.Equal(t, "ok", out.Outcomes[1].Status)
			})
		})
	}
}

func TestFederationProfileCatalogLimit(t *testing.T) {
	targets := make([]SearchTarget, MaxProfileSources)
	for i := range targets {
		targets[i] = fixtureTarget(fmt.Sprintf("source-%05d", i), nil)
	}
	f := Federation{Scope: "standalone-admin", Resolve: func(context.Context) ([]SearchTarget, error) {
		return targets, nil
	}}
	page, err := f.RankedCatalog(t.Context(), 100, "")
	require.NoError(t, err)
	require.Len(t, page.Data, 100)
	require.NotEmpty(t, page.NextCursor)
	targets = append(targets, fixtureTarget("extra", nil))
	_, err = f.RankedCatalog(t.Context(), 100, "")
	require.Error(t, err)
}

func TestFederationStandaloneHTTP(t *testing.T) {
	var calls atomic.Int32
	target := fixtureTarget("docs", liveFixture(func(_ context.Context, q RankedQuery) (RankedPage, error) {
		calls.Add(1)
		if q.Text != "protocol" || q.Limit != 10 {
			return RankedPage{}, errors.New("wrong query")
		}
		return RankedPage{Method: "keyword", Hits: []management.RankedHit{{Title: "decision", ItemId: "1", SourceId: "other"}}}, nil
	}))
	svc := &Service{token: strings.Repeat("s", 32), liveTargets: func(context.Context) ([]SearchTarget, error) { return []SearchTarget{target}, nil }}
	server := httptest.NewServer(svc)
	defer server.Close()
	client, err := management.NewClient(server.URL+"/sources/v1", svc.token)
	require.NoError(t, err)
	ctx := t.Context()
	caps, err := client.Capabilities(ctx)
	require.NoError(t, err)
	require.True(t, caps.FederatedSearch)
	page, err := client.RankedCatalog(ctx, 10, "")
	require.NoError(t, err)
	require.Len(t, page.Data, 1)
	q := management.RankedRequest{Sources: []string{"docs"}, Text: "protocol", Revision: page.Revision}
	_, err = client.RankedSearch(ctx, q)
	require.Error(t, err)
	q.AllowLive = true
	for _, mutate := range []func(*management.RankedRequest){
		func(q *management.RankedRequest) { q.RequireSnapshot = true },
		func(q *management.RankedRequest) { q.Revision = "stale" },
		func(q *management.RankedRequest) { q.Sources = []string{"docs", "missing"} },
		func(q *management.RankedRequest) { q.Sources = []string{"docs", "docs"} },
		func(q *management.RankedRequest) { q.Filters = map[string]string{"channel": "wrong"} },
		func(q *management.RankedRequest) { q.Method = "semantic" },
		func(q *management.RankedRequest) { q.Limit = 21 },
	} {
		bad := q
		mutate(&bad)
		_, err = client.RankedSearch(ctx, bad)
		require.Error(t, err)
	}
	require.Zero(t, calls.Load())
	out, err := client.RankedSearch(ctx, q)
	require.NoError(t, err)
	require.Equal(t, int32(1), calls.Load())
	require.Len(t, out.Hits, 1)
	require.Equal(t, "docs", out.Hits[0].SourceId)
	if bin := os.Getenv("GREPAF_TEST_BINARY"); bin != "" {
		cmd := exec.CommandContext(ctx, bin, "--source", "docs", "--search", "protocol", "--allow-live", "--json")
		cmd.Env = []string{"HOME=" + t.TempDir(), "ANTFLY_SOURCES_URL=" + server.URL + "/sources/v1", "ANTFLY_SOURCES_TOKEN=" + svc.token}
		raw, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", raw)
		var got management.RankedResponse
		require.NoError(t, json.Unmarshal(raw, &got))
		require.Equal(t, out.Hits, got.Hits)
		require.Equal(t, int32(2), calls.Load())
	}
	req, _ := http.NewRequest("GET", server.URL+"/sources/v1/search/catalog", nil)
	w := httptest.NewRecorder()
	svc.ServeHTTP(w, req)
	require.Equal(t, 401, w.Code)
}

func TestFederationRecheckAndPartial(t *testing.T) {
	var changed atomic.Bool
	f := Federation{Scope: "alice", Resolve: func(ctx context.Context) ([]SearchTarget, error) {
		live := fixtureTarget("slack", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
			changed.Store(true)
			return RankedPage{Hits: []management.RankedHit{{ItemId: "private", Title: "secret"}}}, nil
		}))
		if changed.Load() {
			live.Fence = "replaced"
		}
		drive := fixtureTarget("drive", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
			return RankedPage{Truncated: true, Hits: []management.RankedHit{{ItemId: "1", Title: "visible"}}}, nil
		}))
		drive.Source.Mode = "indexed"
		drive.Source.Status = "searchable"
		busy := fixtureTarget("busy", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
			return RankedPage{}, &SearchFailure{Code: "throttled", RetryAfter: 8}
		}))
		return []SearchTarget{live, drive, busy}, nil
	}}
	ctx := t.Context()
	p, err := f.RankedCatalog(ctx, 1, "")
	require.NoError(t, err)
	require.Equal(t, "busy", p.Data[0].Id)
	other := f
	other.Scope = "bob"
	_, err = other.RankedCatalog(ctx, 1, p.NextCursor)
	require.Error(t, err)
	page, err := f.RankedCatalog(ctx, 2, p.NextCursor)
	require.NoError(t, err)
	require.Len(t, page.Data, 2)
	q := management.RankedRequest{Text: "test", Sources: []string{"slack", "drive", "busy"}, Revision: p.Revision, AllowLive: true}
	out, err := f.RankedSearch(ctx, q)
	require.NoError(t, err)
	require.True(t, out.Partial)
	require.True(t, out.Truncated)
	require.Len(t, out.Hits, 1)
	require.Equal(t, "drive", out.Hits[0].SourceId)
	require.Equal(t, "access_changed", out.Outcomes[0].Status)
	require.Equal(t, 8, out.Outcomes[2].RetryAfter)
	_, err = f.RankedCatalog(ctx, 1, p.NextCursor)
	require.Error(t, err)
	encoded, _ := json.Marshal(out)
	require.NotContains(t, string(encoded), "secret")
}

func TestFederationCombinedWindow(t *testing.T) {
	provider := liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
		return RankedPage{Hits: []management.RankedHit{{ItemId: "same"}}}, nil
	})
	f := Federation{Scope: "user", Resolve: func(context.Context) ([]SearchTarget, error) {
		return []SearchTarget{fixtureTarget("a", provider), fixtureTarget("b", provider)}, nil
	}}
	pg, err := f.RankedCatalog(t.Context(), 100, "")
	require.NoError(t, err)
	for _, limit := range []int{1, 2} {
		out, err := f.RankedSearch(t.Context(), management.RankedRequest{Sources: []string{"b", "a"}, Revision: pg.Revision, Text: "test", AllowLive: true, Limit: limit})
		require.NoError(t, err)
		require.Len(t, out.Hits, limit)
		require.Equal(t, "a", out.Hits[0].SourceId)
		require.Equal(t, limit == 1, out.Truncated)
		for _, o := range out.Outcomes {
			require.False(t, o.Truncated)
		}
	}
}

func TestFederationBoundedAndCanceled(t *testing.T) {
	var active, peak atomic.Int32
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	f := Federation{Scope: "reader"}
	var ts []SearchTarget
	var ids []string
	for i := range maxTargets {
		id := fmt.Sprint(i)
		ids = append(ids, id)
		ts = append(ts, fixtureTarget(id, liveFixture(func(ctx context.Context, _ RankedQuery) (RankedPage, error) {
			n := active.Add(1)
			defer active.Add(-1)
			if n == 4 {
				peak.Store(n)
				stop()
			}
			<-ctx.Done()
			return RankedPage{}, ctx.Err()
		})))
	}
	f.Resolve = func(context.Context) ([]SearchTarget, error) { return ts, nil }
	pg, err := f.RankedCatalog(ctx, 100, "")
	require.NoError(t, err)
	_, err = f.RankedSearch(ctx, management.RankedRequest{Sources: ids, Revision: pg.Revision, Text: "test", AllowLive: true})
	require.Error(t, err)
	require.Zero(t, active.Load())
	require.Equal(t, int32(4), peak.Load())
}

func TestFederationNativeProjectionAndFusion(t *testing.T) {
	raw := []byte(`{"responses":[{"hits":{"total":{"value":2,"relation":"eq"},"hits":[{"_id":"k","hierarchy":{"matches":[{"_source":{"$":"original text"}}]},"_source":{"source":{"uri":"gdrive://doc","path":"ADR"},"metadata":{"ignored":"secret","resource":"gmail","internal_date":"1704067200000"}}}]}}],"source_search":{"consistency":"retained_snapshot"}}`)
	page, err := indexedPage(raw, SearchRequest{Limit: 1, Mode: "full_text"}, nil, "content.text")
	require.NoError(t, err)
	require.True(t, page.Truncated)
	require.Equal(t, "ADR", page.Hits[0].Title)
	require.Equal(t, "2024-01-01T00:00:00Z", page.Hits[0].ActivityAt)
	require.Equal(t, "original text", page.Hits[0].Snippet)
	require.Equal(t, "gdrive://doc", page.Hits[0].Uri)
	a := management.RankedHit{ItemId: "1", SourceId: "a"}
	b := management.RankedHit{ItemId: "1", SourceId: "b"}
	c := management.RankedHit{ItemId: "2", SourceId: "a"}
	for _, pages := range [][]RankedPage{{{Hits: []management.RankedHit{b, b}}, {Hits: []management.RankedHit{a, c}}}, {{Hits: []management.RankedHit{a, c}}, {Hits: []management.RankedHit{b, b}}}} {
		require.Equal(t, []management.RankedHit{a, b, c}, mergeRanks(pages))
	}
}

func TestFederationMixedNativeAndLive(t *testing.T) {
	plan, stream, _, err := BuildTextProcessing(TextProcessingPreset{Name: "content", Field: "content.text"})
	require.NoError(t, err)
	native := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			json.NewEncoder(w).Encode(map[string]any{"config": plan.Indexes[0].Config, "status": map[string]any{"readiness": map[string]bool{"queryable": true, "complete": true}}})
			return
		}
		var query map[string]json.RawMessage
		if json.NewDecoder(r.Body).Decode(&query) != nil || !strings.Contains(string(query["filter_query"]), testSourceID) {
			http.Error(w, "unscoped", 400)
			return
		}
		fmt.Fprint(w, `{"responses":[{"status":200,"live_read":true,"hits":{"total":{"value":1,"relation":"eq"},"hits":[{"_id":"k","_source":{"source":{"uri":"gdrive://adr","path":"Decision record"}},"hierarchy":{"matches":[{"_source":{"$":"first match"}}]}}]}}]}`)
	}))
	defer native.Close()
	until := time.Now().Add(time.Minute).Unix()
	rec := NewCatalogRecord(Binding{ID: testSourceID, Alias: "drive", Table: "docs", Filter: SourceFilter(testSourceID), SearchVersion: 2, Streams: []SearchStream{stream}, Status: "searchable", ValidUntil: &until}, ProviderGoogleDrive, "revision", Permissions{})
	f := Federation{Scope: "caller", Resolve: func(context.Context) ([]SearchTarget, error) {
		return []SearchTarget{IndexedTarget(rec, &Publisher{Endpoint: native.URL}, "policy"), fixtureTarget("chat", liveFixture(func(_ context.Context, q RankedQuery) (RankedPage, error) {
			return RankedPage{Method: "keyword", Hits: []management.RankedHit{{ItemId: "message", Title: q.Text}}}, nil
		}))}, nil
	}}
	pg, err := f.RankedCatalog(t.Context(), 100, "")
	require.NoError(t, err)
	out, err := f.RankedSearch(t.Context(), management.RankedRequest{Text: "replication", Revision: pg.Revision, Sources: []string{testSourceID, "chat"}, AllowLive: true})
	require.NoError(t, err)
	require.False(t, out.Partial, "%+v", out.Outcomes)
	require.Len(t, out.Hits, 2)
	require.Equal(t, "live_read", out.Outcomes[0].Consistency)
	require.Equal(t, "full_text", out.Outcomes[0].Method)
}

func TestHybridSearch(t *testing.T) {
	var revoked atomic.Bool
	var calls atomic.Int32
	view := func(id string) SearchTarget {
		return fixtureTarget("repo", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
			calls.Add(1)
			p := RankedPage{Hits: []management.RankedHit{{ItemId: id}, {ItemId: "both"}}}
			if id == "indexed" {
				p.proofs = []viewerProof{{items: []ViewerItem{{FileID: id}}, check: func(context.Context, []ViewerItem) ([]bool, error) {
					return []bool{!revoked.Load()}, nil
				}}}
			}
			return p, nil
		}))
	}
	a, b := view("indexed"), view("live")
	a.Source.Mode = "indexed"
	a.Source.Status = "searchable"
	target, err := HybridTarget(a, b, func(_ string, h management.RankedHit) string { return h.ItemId })
	require.NoError(t, err)
	f := Federation{Scope: "u", Resolve: func(context.Context) ([]SearchTarget, error) { return []SearchTarget{target}, nil }}
	c, err := f.RankedCatalog(t.Context(), 10, "")
	require.NoError(t, err)
	q := management.RankedRequest{Text: "find", Sources: []string{"repo"}, Revision: c.Revision, Limit: 2}
	_, err = f.RankedSearch(t.Context(), q)
	require.Error(t, err)
	q.AllowLive = true
	q.RequireSnapshot = true
	_, err = f.RankedSearch(t.Context(), q)
	require.Error(t, err)
	require.Zero(t, calls.Load())
	q.RequireSnapshot = false
	r, err := f.RankedSearch(t.Context(), q)
	require.NoError(t, err)
	require.Len(t, r.Hits, 2)
	require.True(t, r.Truncated)
	require.Equal(t, "both", r.Hits[0].ItemId)
	require.Equal(t, int32(2), calls.Load())
	revoked.Store(true)
	r, err = f.RankedSearch(t.Context(), q)
	require.Error(t, err)
	require.Empty(t, r.Hits)
	require.Equal(t, "access_changed", r.Outcomes[0].Status)
}

func TestProjectedRankedEvidence(t *testing.T) {
	raw := []byte(`{"hits":{"hits":[{"_id":"1","_source":{"custom":{"title":"Design"},"custom.url":"https://example.org/doc"},"hierarchy":{"matches":[{"_source":{"passage":{"body":"Grounded evidence"},"text":"wrong"}}]}}]}}`)
	page, err := indexedPage(raw, SearchRequest{Limit: 1, Mode: "semantic"}, &DocumentFields{Path: "custom.title", URI: "custom.url"}, "passage.body")
	require.NoError(t, err)
	require.Len(t, page.Hits, 1)
	require.Equal(t, "Design", page.Hits[0].Title)
	require.Equal(t, "https://example.org/doc", page.Hits[0].Uri)
	require.Equal(t, "Grounded evidence", page.Hits[0].Snippet)
}

func TestFederationIsolatesProviderFilters(t *testing.T) {
	filters := map[string]string{"channel": "shared"}
	f := Federation{Scope: "reader", Resolve: func(context.Context) ([]SearchTarget, error) {
		var targets []SearchTarget
		for _, id := range []string{"a", "b"} {
			t := fixtureTarget(id, liveFixture(func(_ context.Context, q RankedQuery) (RankedPage, error) {
				if q.Filters["channel"] != "shared" {
					return RankedPage{}, errors.New("filter changed")
				}
				delete(q.Filters, "channel")
				return RankedPage{}, nil
			}))
			t.Source.Filters = []string{"channel"}
			targets = append(targets, t)
		}
		return targets, nil
	}}
	pg, err := f.RankedCatalog(t.Context(), 10, "")
	require.NoError(t, err)
	out, err := f.RankedSearch(t.Context(), management.RankedRequest{Sources: []string{"a", "b"}, Text: "test", Revision: pg.Revision, AllowLive: true, Filters: filters})
	require.NoError(t, err)
	require.False(t, out.Partial)
	require.Equal(t, "shared", filters["channel"])
}

func TestQueuedSearchTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, o := runRanked(ctx, fixtureTarget("queued", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
		t.Fatal("started expired query")
		return RankedPage{}, nil
	})), RankedQuery{})
	require.Equal(t, "timeout", o.Status)
}

func TestFederationAdvertisesExecutableMethods(t *testing.T) {
	_, stream, _, err := BuildTextProcessing(TextProcessingPreset{Name: "content", Field: "content.text"})
	require.NoError(t, err)
	b := Binding{SearchVersion: SearchVersion, Streams: []SearchStream{stream}, Filter: SourceFilter(testSourceID)}
	require.Equal(t, []string{"full_text"}, rankedTextMethods(b))
	check := func() {
		var want []string
		for _, mode := range []string{"full_text", "semantic"} {
			if _, err := BuildSearchQuery(b, SearchRequest{Mode: mode, Text: "question"}); err == nil {
				want = append(want, mode)
			}
		}
		require.Equal(t, want, rankedTextMethods(b))
	}
	check()
	b.Filter = nil
	check()
	b.Filter = SourceFilter(testSourceID)
	stream.Name = "duplicate-default"
	b.Streams = append(b.Streams, stream)
	check()
}

func TestFederationDisabledInferenceUsesRetrievalRecheck(t *testing.T) {
	calls := 0
	f := Federation{Scope: "user", Inference: &SourceInference{}, Resolve: func(context.Context) ([]SearchTarget, error) {
		calls++
		if calls > 3 {
			return nil, errors.New("unexpected extra resolution")
		}
		return []SearchTarget{fixtureTarget("chat", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
			return RankedPage{Hits: []management.RankedHit{{ItemId: "1"}}}, nil
		}))}, nil
	}}
	catalog, err := f.RankedCatalog(t.Context(), 10, "")
	require.NoError(t, err)
	out, err := f.RankedSearch(t.Context(), management.RankedRequest{Task: "answer", AllowLive: true, Text: "question", Sources: []string{"chat"}, Revision: catalog.Revision})
	require.NoError(t, err)
	require.Equal(t, 3, calls)
	require.Equal(t, "decision_unavailable", out.AnswerStatus)
	require.Len(t, out.Hits, 1)
}

func TestFederationRequiredGrantBeforeInference(t *testing.T) {
	var calls, reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer server.Close()
	f := Federation{Scope: "assistant", RequiredSource: "grant", Inference: &SourceInference{AllowLive: true, DecisionModel: "judge", DecisionsURL: server.URL},
		Resolve: func(context.Context) ([]SearchTarget, error) {
			return []SearchTarget{
				fixtureTarget("grant", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
					return RankedPage{}, &SearchFailure{Code: "needs_consent"}
				})),
				fixtureTarget("docs", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
					reads.Add(1)
					return RankedPage{Hits: []management.RankedHit{{ItemId: "1", Title: "private"}}}, nil
				})),
			}, nil
		}}
	cat, err := f.RankedCatalog(t.Context(), 10, "")
	require.NoError(t, err)
	q := management.RankedRequest{Revision: cat.Revision, Task: "answer", Sources: []string{"docs"}, AllowLive: true, Text: "why?"}
	_, err = f.RankedSearch(t.Context(), q)
	require.Error(t, err)
	require.Zero(t, reads.Load())
	q.Sources = append(q.Sources, "grant")
	out, err := f.RankedSearch(t.Context(), q)
	require.Error(t, err)
	require.Empty(t, out.Hits)
	require.Zero(t, calls.Load())
}

func TestActivityTime(t *testing.T) {
	for raw, want := range map[string]string{
		`{"m":{"resource":"calendar","start":{"date":"2026-01-03"}}}`:              "2026-01-03",
		`{"m.resource":"calendar","m.start.dateTime":"2026-01-03T06:00:00-08:00"}`: "2026-01-03T14:00:00Z",
		`{"m":{"resource":"drive","modified_at":"2026-01-03T06:00:00Z"}}`:          "2026-01-03T06:00:00Z",
		`{"m":{"resource":"drive","modified_at":"private text"}}`:                  "",
		`{"m":{"resource":"gmail","internal_date":"99999999999999999"}}`:           "",
	} {
		require.Equal(t, want, activityTime([]byte(raw), "m"))
	}
}

func TestRankedGenerationRetry(t *testing.T) {
	plan, stream, _, err := BuildTextProcessing(TextProcessingPreset{Name: "content", Field: "content.text"})
	require.NoError(t, err)
	var revision atomic.Uint64
	var changes atomic.Int32
	var retained, replaceIndex atomic.Bool
	native := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			incarnation := "g-1"
			if replaceIndex.Load() {
				incarnation = fmt.Sprint("g-", revision.Load())
			}
			json.NewEncoder(w).Encode(map[string]any{"config": plan.Indexes[0].Config, "status": map[string]any{"incarnation": incarnation, "readiness": map[string]any{"queryable": true, "complete": true, "published_revision": revision.Load()}}})
			return
		}
		if changes.Add(-1) >= 0 {
			revision.Add(1)
		}
		var query map[string]json.RawMessage
		if json.NewDecoder(r.Body).Decode(&query) != nil || !strings.Contains(string(query["filter_query"]), testSourceID) {
			http.Error(w, "unscoped", 400)
			return
		}
		mode := `"live_read":true`
		if retained.Load() {
			mode = `"remote_snapshot":"retained"`
		}
		fmt.Fprint(w, `{"responses":[{"status":200,`+mode+`,"hits":{"total":{"value":1,"relation":"eq"},"hits":[{"_id":"k","_source":{"source":{"uri":"gdrive://adr","path":"Decision record"}},"hierarchy":{"matches":[{"_source":{"$":"first match"}}]}}]}}]}`)
	}))
	defer native.Close()
	until := time.Now().Add(time.Minute).Unix()
	rec := NewCatalogRecord(Binding{ID: testSourceID, Alias: "drive", Table: "docs", Filter: SourceFilter(testSourceID), SearchVersion: 2, Streams: []SearchStream{stream}, Status: "searchable", ValidUntil: &until}, ProviderGoogleDrive, "revision", Permissions{})
	f := Federation{Scope: "caller", Resolve: func(context.Context) ([]SearchTarget, error) {
		return []SearchTarget{IndexedTarget(rec, &Publisher{Endpoint: native.URL}, "policy")}, nil
	}}
	pg, err := f.RankedCatalog(t.Context(), 100, "")
	require.NoError(t, err)
	req := management.RankedRequest{Text: "replication", Revision: pg.Revision, Sources: []string{testSourceID}}
	for _, n := range []int32{0, 1, 2} {
		changes.Store(n)
		out, err := f.RankedSearch(t.Context(), req)
		if n == 2 {
			require.Equal(t, management.Failure(503, "all_sources_failed"), err)
			require.Empty(t, out.Hits)
			require.Zero(t, changes.Load())
		} else {
			require.NoError(t, err)
			require.Len(t, out.Hits, 1)
			require.Equal(t, int32(-1), changes.Load())
		}
	}
	retained.Store(true)
	changes.Store(100)
	for range 20 {
		out, err := f.RankedSearch(t.Context(), req)
		require.NoError(t, err)
		require.Len(t, out.Hits, 1)
	}
	require.Equal(t, int32(80), changes.Load())
	replaceIndex.Store(true)
	_, err = f.RankedSearch(t.Context(), req)
	require.Equal(t, management.Failure(503, "all_sources_failed"), err)

}

func TestPublishedExternalVectorRead(t *testing.T) {
	space := testVectorSpace()
	index, err := ExternalVectorIndex("original_vectors", space)
	require.NoError(t, err)
	stream := SearchStream{Name: "original", ResourceField: "content.resource", Retrieval: &RetrievalBindings{Semantic: &management.SemanticRetrieval{
		Index: index.Name, External: true, VectorSpace: space, QueryInputs: []management.SemanticRetrievalQueryInputs{"vector"},
	}}}
	until := time.Now().Add(time.Minute).Unix()
	binding := Binding{ID: testSourceID, Table: "docs", SearchVersion: 2, Streams: []SearchStream{stream}, Filter: SourceFilter(testSourceID), Status: "searchable", ValidUntil: &until}
	req := SearchRequest{Stream: stream.Name, Mode: "semantic", Vector: []float32{0, 1, 0}, VectorSpace: &space, Limit: 1}
	for _, fault := range []string{"", "wrong recipe", "missing metric", "fractional dimension", "rounded dimension", "invalid sparse", "wrong producer", "missing proof"} {
		t.Run("distributed "+fault, func(t *testing.T) {
			var calls atomic.Int32
			native := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				var q map[string]json.RawMessage
				if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&q) != nil || string(q["consistency"]) != `{"mode":"published"}` ||
					!strings.Contains(string(q["filter_query"]), testSourceID) || !strings.Contains(string(q["filter_query"]), VectorSpaceIdentity(space)) {
					http.Error(w, "unexpected request", 400)
					return
				}
				var shards []any
				for _, id := range []int{7, 19} {
					cfg, _ := ExternalVectorIndex(index.Name, space)
					if id == 19 {
						switch fault {
						case "wrong recipe":
							cfg.Config["external_vector_space"] = "other"
						case "missing metric":
							delete(cfg.Config, "distance_metric")
						case "fractional dimension":
							cfg.Config["dimension"] = 3.5
						case "rounded dimension":
							cfg.Config["dimension"] = json.Number("3.0000000000000001")
						case "invalid sparse":
							cfg.Config["sparse"] = "false"
						case "wrong producer":
							cfg.Config["external"] = false
						case "missing proof":
							cfg.Config = nil
						}
					}
					shards = append(shards, map[string]any{"group_id": id,
						"consistency": map[string]any{"mode": "published", "index": index.Name, "config": cfg.Config, "read_revision": id},
						"freshness":   map[string]any{"target_revision": id + 1, "caught_up": false}})
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"status": 200, "hits": map[string]any{"hits": []any{}}, "shard_reads": shards})
			}))
			defer native.Close()
			p := &Publisher{Endpoint: native.URL}
			require.False(t, publishedStream(PublishedTextClient{p}, req))
			published := req
			published.RequirePublished = true
			out, err := SearchIndexed(t.Context(), p, binding, published)
			require.EqualValues(t, 1, calls.Load())
			if fault != "" {
				require.Error(t, err)
				require.Empty(t, out)
				return
			}
			require.NoError(t, err)
			page, err := indexedPage(out, req, nil, "")
			require.NoError(t, err)
			require.Equal(t, "published", page.Consistency)
			require.Len(t, page.ShardFreshness, 2)
			require.Nil(t, page.Freshness)
		})
	}
}

func TestPublishedReadRequiresCompleteResult(t *testing.T) {
	plan, stream, _, err := BuildTextProcessing(TextProcessingPreset{Name: "content", Field: "content.text"})
	require.NoError(t, err)
	until := time.Now().Add(time.Minute).Unix()
	b := Binding{ID: testSourceID, Alias: "drive", Table: "docs", Filter: SourceFilter(testSourceID), SearchVersion: 2, Streams: []SearchStream{stream}, Status: "searchable", ValidUntil: &until}
	for _, fault := range []string{"transport", "envelope", "result", "missing status"} {
		t.Run(fault, func(t *testing.T) {
			var calls atomic.Int32
			native := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				result := map[string]any{
					"status":      200,
					"consistency": map[string]any{"index": stream.Retrieval.FullText.Index, "config": plan.Indexes[0].Config, "mode": "published", "read_revision": 103},
					"freshness":   map[string]any{"target_revision": 105, "caught_up": false},
					"hits":        map[string]any{"hits": []any{map[string]any{"_id": "partial"}}},
				}
				env := map[string]any{"responses": []any{result}}
				switch fault {
				case "transport":
					w.WriteHeader(http.StatusPartialContent)
				case "envelope":
					env["status"] = http.StatusPartialContent
				case "result":
					result["status"] = http.StatusPartialContent
				case "missing status":
					delete(result, "status")
				}
				_ = json.NewEncoder(w).Encode(env)
			}))
			defer native.Close()
			out, err := SearchIndexed(t.Context(), PublishedTextClient{&Publisher{Endpoint: native.URL}}, b, SearchRequest{Mode: "full_text", Text: "replication", Limit: 1})
			require.Error(t, err)
			require.Empty(t, out)
			require.Equal(t, int32(1), calls.Load())
		})
	}
}

func TestRankedPublishedRead(t *testing.T) {
	plan, stream, _, err := BuildTextProcessing(TextProcessingPreset{Name: "content", Field: "content.text"})
	require.NoError(t, err)
	until := time.Now().Add(time.Minute).Unix()
	b := Binding{ID: testSourceID, Alias: "drive", Table: "docs", Filter: SourceFilter(testSourceID), SearchVersion: 2, Streams: []SearchStream{stream}, Status: "searchable", ValidUntil: &until}
	var calls atomic.Int32
	native := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		var q map[string]json.RawMessage
		if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&q) != nil || !strings.Contains(string(q["filter_query"]), testSourceID) || string(q["consistency"]) != `{"mode":"published"}` {
			http.Error(w, "unexpected request", 400)
			return
		}
		proof := map[string]any{"index": stream.Retrieval.FullText.Index, "config": plan.Indexes[0].Config, "mode": "published", "read_revision": 103}
		freshness := map[string]any{"target_revision": 105, "caught_up": false}
		if n >= 6 {
			second := map[string]any{"index": stream.Retrieval.FullText.Index, "config": plan.Indexes[0].Config, "mode": "published", "read_revision": 8}
			other := map[string]any{"group_id": 23, "consistency": second, "freshness": map[string]any{"target_revision": 8, "caught_up": true}}
			result := map[string]any{"status": 200, "hits": map[string]any{"hits": []any{}}, "shard_reads": []any{
				map[string]any{"group_id": 19, "consistency": proof, "freshness": freshness}, other,
			}}
			switch n {
			case 7:
				other["group_id"] = 19
			case 8:
				other["group_id"] = 0
			case 9:
				delete(second, "config")
			case 10:
				second["index"] = "wrong"
			case 11:
				second["read_revision"] = 7
			case 12:
				result["freshness"] = freshness
			case 13:
				result["shard_reads"] = []any{}
			case 14:
				result["status"] = 206
			case 15:
				second["config"] = map[string]any{"type": "full_text", "field": "secret"}
			}
			json.NewEncoder(w).Encode(map[string]any{"responses": []any{result}})
			return
		}
		switch n {
		case 2:
			delete(proof, "read_revision")
		case 3:
			freshness["caught_up"] = true
		case 4:
			proof["index"] = "wrong"
		case 5:
			proof["config"] = map[string]any{"type": "full_text", "field": "secret"}
		}
		json.NewEncoder(w).Encode(map[string]any{"responses": []any{map[string]any{"status": 200, "consistency": proof, "freshness": freshness, "hits": map[string]any{"hits": []any{}}}}})
	}))
	defer native.Close()
	p := PublishedTextClient{&Publisher{Endpoint: native.URL}}
	for i := 1; i <= 15; i++ {
		out, err := SearchIndexed(t.Context(), p, b, SearchRequest{Mode: "full_text", Text: "replication", Limit: 5, Matches: 1})
		require.Equal(t, int32(i), calls.Load())
		if i == 1 {
			require.NoError(t, err)
			require.Contains(t, string(out), `"consistency":"published"`)
			require.Contains(t, string(out), `"read_revision":103`)
			page, err := indexedPage(out, SearchRequest{Mode: "full_text", Limit: 5}, nil, "")
			require.NoError(t, err)
			require.NotNil(t, page.Freshness)
			require.Equal(t, uint64(103), page.Freshness.ReadRevision)
			require.Equal(t, uint64(105), page.Freshness.TargetRevision)
			require.False(t, page.Freshness.CaughtUp)
		} else if i == 6 {
			require.NoError(t, err)
			page, err := indexedPage(out, SearchRequest{Mode: "full_text", Limit: 5}, nil, "")
			require.NoError(t, err)
			require.Nil(t, page.Freshness)
			require.Equal(t, "published", page.Consistency)
			require.Equal(t, []management.ShardFreshness{
				{GroupId: 19, ReadRevision: 103, TargetRevision: 105},
				{GroupId: 23, ReadRevision: 8, TargetRevision: 8, CaughtUp: true},
			}, page.ShardFreshness)
		} else {
			require.Error(t, err)
			require.Empty(t, out)
		}
	}
}

type rankedHTTPFixture struct {
	localManagement
	ranked Federation
}

func (b rankedHTTPFixture) Federation() management.RankedService { return b.ranked }

// A published search must return a single storage outcome, including a
// bounded server cooldown, without exposing the native failure or reissuing
// a statement against a different revision.
type refusedOperation struct {
	testSearchIndexClient
	queries int
}

func (c *refusedOperation) Query(context.Context, string, []byte) ([]byte, error) {
	c.queries++
	return []byte(`{"responses":[{"status":429}]}`), nil
}

func TestRankedFailureDoesNotWaitForSecondObservation(t *testing.T) {
	stream := testMediaStream()
	client := &refusedOperation{testSearchIndexClient: testSearchIndexClient{raw: map[string][]byte{"image_vectors": testNativeIndex(stream, true)}}}
	until := time.Now().Add(time.Hour).Unix()
	_, _, err := queryObservedIndex(t.Context(), client, Binding{ValidUntil: &until}, &stream, "image_vectors", true, nil)
	require.Error(t, err)
	require.Equal(t, 429, indexedStatus(err))
	require.Equal(t, 1, client.queries)
	require.Equal(t, 1, client.calls["image_vectors"])
}

func TestRankedNativeOperationStatus(t *testing.T) {
	for _, tc := range []struct {
		payload string
		want    string
	}{
		{`{"status":429,"error":"private"}`, "throttled"},
		{`{"responses":[{"status":429,"error":"private"}]}`, "throttled"},
		{`{"responses":[{"status":503,"error":"private"}]}`, "unavailable"},
		{`{"responses":[{"status":200,"error":"429 private"}]}`, "unavailable"},
		{`{"responses":[{"status":429},{"status":200}]}`, "unavailable"},
	} {
		_, err := SearchConsistency([]byte(tc.payload))
		require.Error(t, err)
		require.NotContains(t, err.Error(), "private")
		failure := indexedFailure(t.Context(), "published_read", err)
		require.Equal(t, tc.want, failure.Code, tc.payload)
		require.Zero(t, failure.RetryAfter)
	}
}

func TestRankedPublishedCooldown(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	defer slog.SetDefault(previous)
	const serverID = "80728b24-4126-4499-b375-da6991c87bc3"
	plan, stream, _, err := BuildTextProcessing(TextProcessingPreset{Name: "content", Field: "content.text"})
	require.NoError(t, err)
	until := time.Now().Add(time.Minute).Unix()
	b := Binding{ID: testSourceID, Alias: "private-source", Table: "privatetable", Filter: SourceFilter(testSourceID), SearchVersion: 2, Streams: []SearchStream{stream}, Status: "searchable", ValidUntil: &until}
	var calls atomic.Int32
	var accepted atomic.Bool
	var invalidCitation atomic.Bool
	var status atomic.Int32
	status.Store(503)
	native := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != "POST" || r.Header.Get("X-Antfly-Source-ID") != testSourceID {
			w.WriteHeader(400)
			return
		}
		if status.Load() == http.StatusOK {
			hits := map[string]any{"private": "malformed"}
			if invalidCitation.Load() {
				hits = map[string]any{"hits": []any{map[string]any{"_source": map[string]any{"path": "private"}}}}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":      200,
				"consistency": map[string]any{"mode": "published", "index": stream.Retrieval.FullText.Index, "config": plan.Indexes[0].Config, "read_revision": 3},
				"freshness":   map[string]any{"target_revision": 4, "caught_up": false},
				"hits":        hits,
			})
			return
		}
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(int(status.Load()))
		fmt.Fprintf(w, `{"code":"index_rebuilding","retryable":%t,"message":"private-error"}`, accepted.Load())
	}))
	defer native.Close()
	target := (Profile{RequirePublishedText: true}).indexedTarget(NewCatalogRecord(b, "google_workspace", "r1", Permissions{}), &Publisher{Endpoint: native.URL}, "policy")
	backend := rankedHTTPFixture{ranked: Federation{Scope: "reader", Resolve: func(context.Context) ([]SearchTarget, error) { return []SearchTarget{target}, nil }}}
	catalog, err := backend.ranked.RankedCatalog(t.Context(), 10, "")
	require.NoError(t, err)
	body, err := json.Marshal(management.RankedRequest{Revision: catalog.Revision, Sources: []string{testSourceID}, Text: "private-question"})
	require.NoError(t, err)
	for _, retry := range []bool{true, false} {
		accepted.Store(retry)
		calls.Store(0)
		logs.Reset()
		w := httptest.NewRecorder()
		w.Header().Set("X-Request-ID", serverID)
		req := httptest.NewRequest(http.MethodPost, "/search", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "private-header")
		management.Handler(backend).ServeHTTP(w, req)
		require.Equal(t, 503, w.Code)
		var event map[string]any
		require.NoError(t, json.Unmarshal(logs.Bytes(), &event))
		require.Equal(t, serverID, event["request_id"])
		require.Equal(t, "published_read", event["phase"])
		require.Equal(t, map[bool]string{true: "cooldown", false: "unavailable"}[retry], event["reason"])
		for _, forbidden := range []string{"private", testSourceID, "index_rebuilding"} {
			require.NotContains(t, logs.String(), forbidden)
		}
		require.JSONEq(t, `{"code":"all_sources_failed","version":1}`, w.Body.String())
		require.Equal(t, int32(1), calls.Load())
		want := ""
		if retry {
			want = "1"
		}
		require.Equal(t, want, w.Header().Get("Retry-After"))
	}
	// Invalid pages and missing citation IDs both fail after proof validation.
	status.Store(http.StatusOK)
	for i, ids := range [][]string{{serverID}, {"private"}, {"00000000-0000-0000-0000-000000000000"}, {serverID, "private"}} {
		invalidCitation.Store(i%2 == 1)
		logs.Reset()
		w := httptest.NewRecorder()
		for _, id := range ids {
			w.Header().Add("X-Request-ID", id)
		}
		req := httptest.NewRequest(http.MethodPost, "/search", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		management.Handler(backend).ServeHTTP(w, req)
		require.Equal(t, 503, w.Code)
		require.Len(t, w.Header().Values("X-Request-ID"), 1)
		id := w.Header().Get("X-Request-ID")
		require.Regexp(t, "^[0-9a-f-]{36}$", id)
		require.NotEqual(t, "00000000-0000-0000-0000-000000000000", id)
		var event map[string]any
		require.NoError(t, json.Unmarshal(logs.Bytes(), &event))
		require.Equal(t, id, event["request_id"])
		require.Equal(t, "ranked_response", event["phase"])
		require.NotContains(t, logs.String(), "private")
	}
	// The same indexed error is an HTTP 429 for a single source and a
	// per-source outcome when a live provider succeeds.
	status.Store(429)
	accepted.Store(true)
	calls.Store(0)
	serve := func(payload []byte) *httptest.ResponseRecorder {
		response := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/search", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		management.Handler(backend).ServeHTTP(response, req)
		return response
	}
	single := serve(body)
	require.Equal(t, 429, single.Code, single.Body.String())
	require.Regexp(t, "^[0-9a-f-]{36}$", single.Header().Get("X-Request-ID"))
	require.Contains(t, logs.String(), single.Header().Get("X-Request-ID"))
	require.Equal(t, "1", single.Header().Get("Retry-After"))
	require.Equal(t, int32(1), calls.Load())
	healthy := fixtureTarget("live", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
		return RankedPage{Method: "keyword", Hits: []management.RankedHit{{ItemId: "1", Title: "healthy"}}}, nil
	}))
	backend.ranked.Resolve = func(context.Context) ([]SearchTarget, error) { return []SearchTarget{target, healthy}, nil }
	catalog, err = backend.ranked.RankedCatalog(t.Context(), 10, "")
	require.NoError(t, err)
	combo, err := json.Marshal(management.RankedRequest{Revision: catalog.Revision, Sources: []string{testSourceID, "live"}, AllowLive: true, Text: "private-question"})
	require.NoError(t, err)
	mixed := serve(combo)
	require.Equal(t, 200, mixed.Code, mixed.Body.String())
	require.Empty(t, mixed.Header().Get("Retry-After"))
	var result management.RankedResponse
	require.NoError(t, json.Unmarshal(mixed.Body.Bytes(), &result))
	require.True(t, result.Partial)
	require.Len(t, result.Hits, 1)
	require.Equal(t, "healthy", result.Hits[0].Title)
	require.Len(t, result.Outcomes, 2)
	require.Equal(t, "throttled", result.Outcomes[0].Status)
	require.Equal(t, 1, result.Outcomes[0].RetryAfter)
	require.Equal(t, int32(2), calls.Load())
	require.NotContains(t, mixed.Body.String(), "private-error")
}

func TestRankedRetryAfterRequiresEligibleOutcome(t *testing.T) {
	for _, tc := range []struct {
		code        string
		delay, want int
	}{
		{"throttled", 86400, 86400},
		{"unavailable", 86401, 0},
		{"throttled", -1, 0},
		{"needs_consent", 30, 0},
		{"unsupported", 30, 0},
		{"timeout", 30, 0},
	} {
		err := fmt.Errorf("provider: %w", &SearchFailure{Code: tc.code, RetryAfter: tc.delay})
		target := fixtureTarget("live", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
			return RankedPage{}, err
		}))
		_, outcome := runRanked(t.Context(), target, RankedQuery{})
		require.Equal(t, tc.code, outcome.Status)
		require.Equal(t, tc.want, outcome.RetryAfter)
		proof := viewerProof{check: func(context.Context, []ViewerItem) ([]bool, error) { return nil, err }}
		failure := (RankedPage{proofs: []viewerProof{proof}}).verifyViewers(t.Context())
		require.NotNil(t, failure)
		require.Equal(t, tc.want, failure.RetryAfter)
	}
}

func TestRankedPublishedRetryAfterSyntax(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, values := range [][]string{
		nil, {"1", "9"}, {"-1"}, {"+7"}, {"1_2"}, {"1e3"}, {"0.5"}, {"0"}, {"86401"}, {now.Add(25 * time.Hour).Format(http.TimeFormat)},
		{"Thu, 01 Jan 2026 12:00:07.5 GMT"}, {"Thursday, 01-Jan-26 12:00:07 PST"}, {"Thu Jan  1 12:00:07,5 2026"},
	} {
		require.True(t, httpresponse.RetryAt(values, now).IsZero(), "%q", values)
	}
	for _, hint := range []string{" 7 ", now.Add(7 * time.Second).Format(http.TimeFormat), "Thursday, 01-Jan-26 12:00:07 GMT", "Thu Jan  1 12:00:07 2026", "Thu Jan 01 12:00:07 2026"} {
		require.True(t, now.Add(7*time.Second).Equal(httpresponse.RetryAt([]string{hint}, now)), "%q", hint)
	}
	// A long embargo matters to admission even if it is not a public hint.
	latest := now.AddDate(50, 0, 0)
	const layout = "Monday, 02-Jan-06 15:04:05 GMT"
	require.Equal(t, latest, httpresponse.RetryDeadline([]string{latest.Format(layout)}, now))
	require.True(t, httpresponse.RetryDeadline([]string{latest.Add(time.Second).Format(layout)}, now).IsZero())
}

type hostedStatus struct {
	hostedCooldown
	status int
}

func (e hostedStatus) HTTPStatus() int { return e.status }

type hostedCooldown struct {
	at               time.Time
	retryable, known bool
}

func (c hostedCooldown) Error() string                    { return "private body" }
func (c hostedCooldown) AntflyRetryAfter() time.Time      { return c.at }
func (c hostedCooldown) AntflyRetryability() (bool, bool) { return c.retryable, c.known }

func TestRankedHostedCooldown(t *testing.T) {
	now := time.Now()
	cooldown := func(err error) int { return indexedCooldown(err, indexedStatus(err), now) }
	for _, tt := range []struct {
		delay        time.Duration
		retry, known bool
		want         int
	}{
		{time.Second + 1, true, true, 2},
		{time.Millisecond, false, false, 0},
		{30 * time.Second, false, true, 0},
		{-time.Second, true, true, 0},
		{0, true, true, 0},
		{48 * time.Hour, true, true, 0},
	} {
		err := fmt.Errorf("upstream: %w", hostedCooldown{now.Add(tt.delay), tt.retry, tt.known})
		require.Equal(t, tt.want, cooldown(err))
	}
	require.Zero(t, cooldown(&PublishHTTPError{Status: 403, RetryAt: now.Add(time.Hour)}))
	require.Zero(t, cooldown(errors.New("Retry-After: 120")))
	until := now.Add(time.Second)
	for _, code := range []int{401, 403, 404} {
		for _, err := range []error{&GoogleHTTPError{Status: code, RetryAt: until}, &ProviderHTTPError{Status: code, RetryAt: until}, hostedStatus{hostedCooldown{until, true, true}, code}} {
			require.Zero(t, cooldown(fmt.Errorf("upstream: %w", err)))
		}
	}
	require.Equal(t, 1, cooldown(hostedStatus{hostedCooldown{until, false, false}, 503}))
	require.Equal(t, 1, cooldown(&GoogleHTTPError{Status: 403, Reason: "rateLimitExceeded", RetryAt: until}))
	require.Equal(t, 429, indexedStatus(&PublishHTTPError{Status: 429}))
	require.Zero(t, cooldown(&PublishHTTPError{Status: 429}))
}

func TestGrepafDistributedPublishedRead(t *testing.T) {
	bin := os.Getenv("GREPAF_TEST_BINARY")
	if bin == "" {
		t.Skip("set GREPAF_TEST_BINARY for the native ranked search contract")
	}
	plan, stream, _, err := BuildTextProcessing(TextProcessingPreset{Name: "content", Field: "content.text"})
	require.NoError(t, err)
	until := time.Now().Add(time.Minute).Unix()
	b := Binding{ID: testSourceID, Alias: "drive", Table: "docs", Filter: SourceFilter(testSourceID), SearchVersion: 2, Streams: []SearchStream{stream}, Status: "searchable", ValidUntil: &until}
	proof := func(group, read, target uint64) any {
		return map[string]any{"group_id": group, "consistency": map[string]any{
			"index": stream.Retrieval.FullText.Index, "config": plan.Indexes[0].Config, "mode": "published", "read_revision": read,
		}, "freshness": map[string]any{"target_revision": target, "caught_up": read == target}}
	}
	var calls atomic.Int32
	var revokeDuringQuery, revoked atomic.Bool
	native := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var q map[string]json.RawMessage
		if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&q) != nil || string(q["consistency"]) != `{"mode":"published"}` || !strings.Contains(string(q["filter_query"]), testSourceID) {
			http.Error(w, "expected one scoped query", 400)
			return
		}
		// Change access after the provider accepted the scoped request but
		// before it returns valid hits and fresh per-shard evidence.
		if revokeDuringQuery.Load() {
			revoked.Store(true)
		}
		json.NewEncoder(w).Encode(map[string]any{"responses": []any{map[string]any{
			"status": 200, "shard_reads": []any{proof(19, 103, 105), proof(23, 8, 8)},
			"hits": map[string]any{"hits": []any{map[string]any{"_id": "decision", "_source": map[string]any{}}}},
		}}})
	}))
	defer native.Close()
	target := (Profile{RequirePublishedText: true}).indexedTarget(NewCatalogRecord(b, "google_workspace", "r1", Permissions{}), &Publisher{Endpoint: native.URL}, "policy")
	svc := &Service{token: strings.Repeat("s", 32)}
	backend := rankedHTTPFixture{localManagement{svc}, Federation{Scope: "standalone-admin", Resolve: func(context.Context) ([]SearchTarget, error) {
		if revoked.Load() {
			return nil, nil
		}
		return []SearchTarget{target}, nil
	}}}
	run := driveSearchCommand(t, bin, svc, backend)
	for _, machine := range []bool{false, true} {
		raw, err := run(machine)
		require.NoError(t, err, "%s", raw)
		if !machine {
			require.Contains(t, string(raw), "drive is catching up on 1 of 2 shards.")
			require.Contains(t, string(raw), "decision")
			continue
		}
		var result management.RankedResponse
		require.NoError(t, json.Unmarshal(raw, &result))
		require.Len(t, result.Outcomes, 1)
		out := result.Outcomes[0]
		require.Nil(t, out.Freshness)
		require.Equal(t, "published", out.Consistency)
		require.Equal(t, []management.ShardFreshness{
			{GroupId: 19, ReadRevision: 103, TargetRevision: 105},
			{GroupId: 23, ReadRevision: 8, TargetRevision: 8, CaughtUp: true},
		}, out.ShardFreshness)
	}
	require.Equal(t, int32(2), calls.Load())
	revokeDuringQuery.Store(true)
	for _, machine := range []bool{false, true} {
		revoked.Store(false)
		raw, err := run(machine)
		require.Error(t, err)
		require.True(t, revoked.Load())
		require.NotContains(t, string(raw), "decision")
		require.NotContains(t, string(raw), "shard_freshness")
		require.NotContains(t, string(raw), "catching up")
	}
	require.Equal(t, int32(4), calls.Load())
}

func driveSearchCommand(t *testing.T, bin string, svc *Service, backend rankedHTTPFixture) func(bool) ([]byte, error) {
	handler := http.StripPrefix("/sources/v1", management.Handler(backend))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+svc.token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	return func(machine bool) ([]byte, error) {
		args := []string{"--source", "drive", "--search", "protocol"}
		if machine {
			args = append(args, "--json")
		}
		cmd := exec.CommandContext(t.Context(), bin, args...)
		cmd.Env = []string{"HOME=" + t.TempDir(), "ANTFLY_SOURCES_URL=" + server.URL + "/sources/v1", "ANTFLY_SOURCES_TOKEN=" + svc.token}
		return cmd.CombinedOutput()
	}
}

func TestViewerRevocationAtFederatedDelivery(t *testing.T) {
	for _, provider := range []string{ProviderGoogleWorkspace, ProviderMicrosoft365} {
		t.Run(provider, func(t *testing.T) {
			var queried, revoked atomic.Bool
			raw := []byte(`{"hits":{"hits":[{"_id":"private","_source":{"source":{"path":"private/secret","revision":"1"},"metadata":{"provider":"` + provider + `","resource":"drive","file_id":"f"}}}]}}`)
			f := Federation{Scope: "reader", Resolve: func(context.Context) ([]SearchTarget, error) {
				if queried.Load() {
					revoked.Store(true)
				}
				drive := fixtureTarget("drive", liveFixture(func(ctx context.Context, q RankedQuery) (RankedPage, error) {
					p, err := viewerPage(ctx, raw, SearchRequest{Limit: q.Limit}, nil, "text", func(_ context.Context, items []ViewerItem) ([]bool, error) {
						if len(items) != 1 || items[0].FileID != "f" || items[0].Provider != provider {
							t.Error("wrong viewer identity")
						}
						return []bool{!revoked.Load()}, nil
					})
					queried.Store(true)
					return p, err
				}))
				drive.Source.Mode = "indexed"
				drive.Source.Status = "searchable"
				return []SearchTarget{drive}, nil
			}}
			catalog, err := f.RankedCatalog(t.Context(), 10, "")
			require.NoError(t, err)
			out, err := f.RankedSearch(t.Context(), management.RankedRequest{Revision: catalog.Revision, Text: "secret", Sources: []string{"drive"}})
			require.True(t, revoked.Load())
			require.Error(t, err)
			require.Empty(t, out.Hits)
			require.Empty(t, out.Answer)
			if bin := os.Getenv("GREPAF_TEST_BINARY"); bin != "" {
				svc := &Service{token: strings.Repeat("s", 32)}
				run := driveSearchCommand(t, bin, svc, rankedHTTPFixture{localManagement{svc}, f})
				for _, machine := range []bool{false, true} {
					queried.Store(false)
					revoked.Store(false)
					response, err := run(machine)
					require.Error(t, err)
					require.True(t, revoked.Load(), "%s", response)
					require.NotContains(t, string(response), "secret")
					require.NotContains(t, string(response), "private")
				}
			}
		})
	}
}

func TestRankedGrantRevokedDuringViewerRecheck(t *testing.T) {
	plan, stream, _, err := BuildTextProcessing(TextProcessingPreset{Name: "content", Field: "content.text"})
	require.NoError(t, err)
	until := time.Now().Add(time.Minute).Unix()
	b := Binding{ID: testSourceID, Table: "docs", Filter: SourceFilter(testSourceID), SearchVersion: 2, Streams: []SearchStream{stream}, Status: "searchable", ValidUntil: &until}
	rec := NewCatalogRecord(b, ProviderGoogleWorkspace, "r1", Permissions{Mode: "provider"})
	for _, tc := range []struct {
		name, task                       string
		revokeAt, decisions, generations int32
		viewerFailure                    *SearchFailure
	}{
		{"delivery", "", 2, 0, 0, nil},
		{"before_decision", "answer", 2, 0, 0, nil},
		{"before_generation", "answer", 3, 1, 0, nil},
		{"after_generation", "answer", 4, 1, 1, nil},
		{"unchanged", "answer", 0, 1, 1, nil},
		{"throttled_after_decision", "answer", 3, 1, 0, &SearchFailure{Code: "throttled", RetryAfter: 30}},
		{"unavailable_after_generation", "answer", 4, 1, 1, &SearchFailure{Code: "unavailable", RetryAfter: 60}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var revoked atomic.Bool
			var queries, checks, decisions, generations atomic.Int32
			native := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/tables/docs/query":
					queries.Add(1)
					var q map[string]json.RawMessage
					if r.Method != http.MethodPost || json.NewDecoder(r.Body).Decode(&q) != nil || string(q["consistency"]) != `{"mode":"published"}` || !strings.Contains(string(q["filter_query"]), testSourceID) {
						t.Error("expected one scoped published query")
					}
					json.NewEncoder(w).Encode(map[string]any{
						"status":      200,
						"consistency": map[string]any{"mode": "published", "index": stream.Retrieval.FullText.Index, "config": plan.Indexes[0].Config, "read_revision": 3},
						"freshness":   map[string]any{"target_revision": 4, "caught_up": false},
						"hits":        json.RawMessage(`{"hits":[{"_id":"secret","_source":{"source":{"revision":"1","path":"private"},"metadata":{"provider":"google_workspace","resource":"drive","file_id":"file"}}}]}`),
					})
				case "/decisions":
					decisions.Add(1)
					fmt.Fprint(w, `{"data":[{"input_index":0,"id":"1","answers":[{"name":"relevant","type":"predicate","decision_method":"typed","probability":0.9}]}]}`)
				case "/generate":
					generations.Add(1)
					fmt.Fprint(w, `{"generation":"Private [1]"}`)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer native.Close()
			viewer := func(_ context.Context, items []ViewerItem) ([]bool, error) {
				if len(items) != 1 || items[0].FileID != "file" {
					return nil, errors.New("unexpected viewer input")
				}
				// The file remains readable while the containing source loses
				// its grant during a provider call. The first call admits the hit.
				if checks.Add(1) == tc.revokeAt {
					if tc.viewerFailure != nil {
						return nil, tc.viewerFailure
					}
					revoked.Store(true)
				}
				return []bool{true}, nil
			}
			client := PublishedTextClient{&Publisher{Endpoint: native.URL}}
			f := Federation{Scope: "reader", RequiredSource: testSourceID,
				Inference: &SourceInference{DecisionModel: "fixture", DecisionsURL: native.URL + "/decisions", AgentURL: native.URL + "/generate", Generator: json.RawMessage(`{"model":"fixture"}`)},
				Resolve: func(context.Context) ([]SearchTarget, error) {
					if revoked.Load() {
						return nil, nil
					}
					return []SearchTarget{ViewerIndexedTarget(rec, client, "grant", viewer)}, nil
				},
			}
			if tc.viewerFailure != nil {
				f.RequiredSource = ""
			}
			catalog, err := f.RankedCatalog(t.Context(), 10, "")
			require.NoError(t, err)
			out, err := f.RankedSearch(t.Context(), management.RankedRequest{Revision: catalog.Revision, Sources: []string{testSourceID}, Text: "private", Task: tc.task})
			require.Equal(t, int32(1), queries.Load())
			require.Equal(t, tc.decisions, decisions.Load())
			require.Equal(t, tc.generations, generations.Load())
			if tc.revokeAt == 0 {
				require.NoError(t, err)
				require.Equal(t, "Private [1]", out.Answer)
				require.Len(t, out.Hits, 1)
				return
			}
			require.Equal(t, tc.revokeAt, checks.Load())
			require.Empty(t, out.Hits)
			require.Empty(t, out.Answer)
			if tc.viewerFailure != nil {
				if tc.viewerFailure.Code == "throttled" {
					require.Equal(t, management.Failure(429, "throttled"), err)
				} else {
					require.Equal(t, management.Failure(503, "all_sources_failed"), err)
				}
				require.Len(t, out.Outcomes, 1)
				require.Equal(t, tc.viewerFailure.Code, out.Outcomes[0].Status)
				require.Equal(t, tc.viewerFailure.RetryAfter, out.Outcomes[0].RetryAfter)
				require.Empty(t, out.Outcomes[0].Freshness)
				return
			}
			require.True(t, revoked.Load())
			if tc.revokeAt == 2 {
				require.Equal(t, management.Failure(403, "required_source_failed"), err)
			} else {
				require.Equal(t, management.Failure(409, "access_changed"), err)
			}
			require.Empty(t, out.Outcomes)
		})
	}
}

func TestStandalonePublishedTextPolicy(t *testing.T) {
	_, stream, _, err := BuildTextProcessing(TextProcessingPreset{Name: "content", Field: "content.text"})
	require.NoError(t, err)
	until := time.Now().Add(time.Minute).Unix()
	b := Binding{ID: testSourceID, Alias: "drive", Table: "docs", Filter: SourceFilter(testSourceID), SearchVersion: 2, Streams: []SearchStream{stream}, Status: "searchable", ValidUntil: &until}
	rec := NewCatalogRecord(b, "google_workspace", "r1", Permissions{})
	var calls atomic.Int32
	native := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var q map[string]json.RawMessage
		if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&q) != nil || string(q["consistency"]) != `{"mode":"published"}` {
			http.Error(w, "expected published read", 400)
			return
		}
		// Older servers may ignore the requested mode and return valid hits.
		_, _ = w.Write([]byte(`{"status":200,"hits":{"hits":[]}}`))
	}))
	defer native.Close()
	client := &Publisher{Endpoint: native.URL}
	var profile Profile
	require.NoError(t, decodeJSONExact([]byte(`{"require_published_text":true}`), &profile))
	strict := cloneProfile(profile).indexedTarget(rec, client, "policy")
	compatible := (Profile{}).indexedTarget(rec, client, "policy")
	require.NotEqual(t, compatible.Fence, strict.Fence)
	require.Same(t, client, compatible.Provider.(indexedProvider).client)
	raw, err := SearchIndexed(t.Context(), strict.Provider.(indexedProvider).client, b, SearchRequest{Mode: "full_text", Text: "replication"})
	require.ErrorContains(t, err, "published read evidence")
	require.Empty(t, raw)
	require.Equal(t, int32(1), calls.Load())
}
