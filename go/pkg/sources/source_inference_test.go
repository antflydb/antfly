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
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sources/management"
	"github.com/stretchr/testify/require"
)

func TestSourceInference(t *testing.T) {
	for _, mode := range []string{"ask", "answer", "bad_index", "bad_citation", "revoked", "live_disabled", "too_low", "changed_before_generation", "viewer_decision", "viewer_generation", "bad_threshold"} {
		t.Run(mode, func(t *testing.T) {
			var changed atomic.Bool
			var decisions, generations atomic.Int32
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				if r.Header.Get("Cache-Control") != "no-store" || strings.Contains(string(body), "private-link") {
					t.Error("unexpected data or cache policy")
				}
				switch r.URL.Path {
				case "/ai/v1/decisions":
					decisions.Add(1)
					if r.Header.Get("Authorization") != "Bearer judge" || !strings.Contains(string(body), "rejected") || !strings.Contains(string(body), "accepted") {
						t.Error("decision request")
					}
					if mode == "changed_before_generation" || mode == "viewer_decision" {
						changed.Store(true)
					}
					i := 1
					if mode == "bad_index" {
						i = 0
					}
					fmt.Fprintf(w, `{"data":[{"input_index":%d,"id":"2","answers":[{"name":"relevant","type":"predicate","decision_method":"typed","probability":0.82}]},{"input_index":0,"id":"1","answers":[{"name":"relevant","type":"predicate","decision_method":"typed","probability":0.15}]}]}`, i)
				case "/db/v1/agents/retrieval":
					generations.Add(1)
					if r.Header.Get("Authorization") != "Bearer agent" || strings.Contains(string(body), "rejected") || !strings.Contains(string(body), "accepted") || !strings.Contains(string(body), `"queries":[]`) || !strings.Contains(string(body), `"name":"source_search"`) {
						t.Error("unfiltered or invalid agent request")
					}
					if mode == "revoked" || mode == "viewer_generation" {
						changed.Store(true)
					}
					if mode == "bad_citation" {
						fmt.Fprint(w, `{"generation":"No source [2]"}`)
						return
					}
					fmt.Fprint(w, `{"generation":"The decision [1]"}`)
				default:
					t.Error("unexpected endpoint")
				}
			}))
			defer backend.Close()
			config := &SourceInference{AllowLive: mode != "live_disabled", DecisionModel: "fixture", DecisionsToken: "judge", DecisionsURL: backend.URL + "/ai/v1/decisions", AgentToken: "agent", AgentURL: backend.URL + "/db/v1/agents/retrieval", Generator: json.RawMessage(`{"model":"local-generator","provider":"antfly"}`)}
			resolve := func(context.Context) ([]SearchTarget, error) {
				target := fixtureTarget("chat", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
					p := RankedPage{Hits: []management.RankedHit{{ItemId: "a", Title: "rejected"}, {ItemId: "b", Title: "accepted", Uri: "private-link"}}}
					if strings.HasPrefix(mode, "viewer_") {
						p.proofs = []viewerProof{{items: []ViewerItem{{FileID: "a"}, {FileID: "b"}}, check: func(context.Context, []ViewerItem) ([]bool, error) { return []bool{true, !changed.Load()}, nil }}}
					}
					return p, nil
				}))
				if changed.Load() && !strings.HasPrefix(mode, "viewer_") {
					target.Fence = "revoked"
				}
				return []SearchTarget{target}, nil
			}
			f := Federation{Scope: "user", Resolve: resolve, Inference: config}
			ctx := t.Context()
			page, err := f.RankedCatalog(ctx, 10, "")
			require.NoError(t, err)
			q := management.RankedRequest{Task: "answer", Revision: page.Revision, Text: "why", Sources: []string{"chat"}, AllowLive: true}
			if mode == "ask" {
				q.Task = "ask"
			}
			if mode == "too_low" {
				v := 0.9
				q.Threshold = &v
			}
			if mode == "bad_threshold" {
				v := 1.1
				q.Threshold = &v
			}
			out, err := f.RankedSearch(ctx, q)
			switch mode {
			case "revoked", "changed_before_generation", "viewer_decision", "viewer_generation", "bad_threshold":
				require.Error(t, err)
				require.Empty(t, out.Hits)
				require.Empty(t, out.Answer)
				if mode == "viewer_generation" {
					require.Equal(t, int32(1), generations.Load())
				}
				if mode == "viewer_decision" {
					require.Equal(t, int32(1), decisions.Load())
				}
				if mode != "revoked" && mode != "viewer_generation" {
					require.Zero(t, generations.Load())
				}
				return
			case "bad_index", "live_disabled":
				require.NoError(t, err)
				require.Equal(t, "decision_unavailable", out.AnswerStatus)
				require.Zero(t, generations.Load())
				if mode == "live_disabled" {
					require.Zero(t, decisions.Load())
				}
				q.Task = "ask"
				out, err = f.RankedSearch(ctx, q)
				require.Error(t, err)
				require.Empty(t, out.Hits)
				return
			case "too_low":
				require.NoError(t, err)
				require.Empty(t, out.Hits)
				require.Equal(t, "insufficient_evidence", out.AnswerStatus)
				require.Zero(t, generations.Load())
				return
			}
			require.NoError(t, err)
			require.Len(t, out.Hits, 1)
			require.Equal(t, "accepted", out.Hits[0].Title)
			require.Equal(t, 0.82, *out.Hits[0].Probability)
			switch mode {
			case "ask":
				require.Zero(t, generations.Load())
				require.Empty(t, out.Answer)
			case "bad_citation":
				require.Empty(t, out.Answer)
				require.Equal(t, "generation_unavailable", out.AnswerStatus)
			case "answer":
				require.Equal(t, "The decision [1]", out.Answer)
				if bin := os.Getenv("GREPAF_TEST_BINARY"); bin != "" {
					t.Setenv("ANTFLY_SOURCE_DECISIONS_URL", config.DecisionsURL)
					t.Setenv("ANTFLY_SOURCE_DECISIONS_TOKEN", config.DecisionsToken)
					t.Setenv("ANTFLY_SOURCE_DECISION_MODEL", config.DecisionModel)
					t.Setenv("ANTFLY_SOURCE_AGENT_URL", config.AgentURL)
					t.Setenv("ANTFLY_SOURCE_AGENT_TOKEN", config.AgentToken)
					t.Setenv("ANTFLY_SOURCE_GENERATOR", string(config.Generator))
					t.Setenv("ANTFLY_SOURCE_LIVE_INFERENCE", "true")
					svc := &Service{token: strings.Repeat("s", 32), liveTargets: resolve}
					server := httptest.NewServer(svc)
					defer server.Close()
					cmd := exec.CommandContext(ctx, bin, "--source", "chat", "--ask", "why", "--answer", "--allow-live", "--json")
					cmd.Env = []string{"HOME=" + t.TempDir(), "ANTFLY_SOURCES_URL=" + server.URL + "/sources/v1", "ANTFLY_SOURCES_TOKEN=" + svc.token}
					raw, err := cmd.CombinedOutput()
					require.NoError(t, err, "%s", raw)
					require.Contains(t, string(raw), "The decision [1]")
					require.NotContains(t, string(raw), "rejected")
				}
			}
		})
	}
}
