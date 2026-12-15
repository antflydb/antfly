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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sources/management"
	"github.com/stretchr/testify/require"
)

func TestInferenceRegistry(t *testing.T) {
	t.Setenv("ANTFLY_SOURCE_LIVE_INFERENCE", "true")
	t.Setenv("SOURCE_MODEL_DB", "database-only")
	var calls atomic.Int32
	db := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if r.Header.Get("Authorization") != "Bearer database-only" {
			t.Error("wrong database credential")
		}
		switch r.URL.Path {
		case "/db/v1/secrets/openai.api_key":
			if r.Method != "PUT" || string(raw) != `{"value":"test-only-key"}` {
				t.Error("secret write")
			}
			fmt.Fprint(w, "{}")
		case "/ai/v1/decisions":
			calls.Add(1)
			if !strings.Contains(string(raw), "deciders/triage") {
				t.Error("wrong decision model")
			}
			fmt.Fprint(w, `{"data":[{"input_index":0,"answers":[{"type":"predicate","name":"relevant","probability":0.7,"decision_method":"typed"}]}]}`)
		case "/db/v1/agents/retrieval":
			calls.Add(1)
			if !strings.Contains(string(raw), "${secret:openai.api_key}") || strings.Contains(string(raw), "test-only-key") {
				t.Error("generator reference")
			}
			fmt.Fprint(w, `{"generation":"Supported [1]"}`)
		default:
			t.Error(r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer db.Close()
	target := fixtureTarget("chat", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
		return RankedPage{Hits: []management.RankedHit{{Title: "source", ItemId: "1"}}}, nil
	}))
	svc := &Service{directory: t.TempDir(), profile: Profile{Endpoint: db.URL + "/db/v1", DataPlaneTokenEnv: "SOURCE_MODEL_DB"}, token: serviceTestToken, liveTargets: func(context.Context) ([]SearchTarget, error) { return []SearchTarget{target}, nil }}
	host := httptest.NewServer(svc)
	defer host.Close()
	client, err := management.NewClient(host.URL+"/sources/v1", svc.token)
	require.NoError(t, err)
	ctx := t.Context()
	threshold := 0.7
	yes := true
	for _, c := range []management.InferenceChange{
		{Action: "set_secret", Name: "openai.api_key", Value: "test-only-key"},
		{Action: "set_generator", Name: "fast", Provider: "openai", Model: "test", ApiKeyRef: "openai.api_key"},
		{Action: "set_decider", Name: "relevance", Provider: "antfly", Model: "deciders/triage"},
		{Action: "configure", Generator: "fast", Decider: "relevance", Threshold: &threshold, AllowLiveInference: &yes},
	} {
		settings, err := client.ManageInference(ctx, &c)
		require.NoError(t, err)
		require.NotContains(t, fmt.Sprint(settings), "test-only-key")
	}
	data, err := os.ReadFile(filepath.Join(svc.directory, "inference.json"))
	require.NoError(t, err)
	require.NotContains(t, string(data), "test-only-key")
	for _, c := range []management.InferenceChange{{Action: "create_generator", Name: "fast", Provider: "antfly", Model: "other"},
		{Action: "create_decider", Name: "external", Provider: "openai", Model: "test", ApiKeyRef: "openai.api_key"},
		{Action: "delete_generator", Name: "fast"}, {Action: "set_generator", Name: "x", Provider: "openai", Model: "test", ApiKeyRef: "anthropic.api_key"}, {Action: "set_secret", Name: "something.else", Value: "test"}, {Action: "configure", Generator: "missing"}} {
		_, err = client.ManageInference(ctx, &c)
		require.Error(t, err)
	}
	settings, err := client.ManageInference(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, "fast", settings.Generator)
	require.Equal(t, "test", settings.Generators["fast"].Model)
	catalog, err := client.RankedCatalog(ctx, 10, "")
	require.NoError(t, err)
	q := management.RankedRequest{Task: "answer", Revision: catalog.Revision, Text: "why?", Sources: []string{"chat"}, AllowLive: true}
	out, err := client.RankedSearch(ctx, q)
	require.NoError(t, err)
	require.Equal(t, "Supported [1]", out.Answer)
	threshold = 0.8
	q.Threshold = &threshold
	out, err = client.RankedSearch(ctx, q)
	require.NoError(t, err)
	require.Equal(t, "insufficient_evidence", out.AnswerStatus)
	q.Decider = "unregistered"
	_, err = client.RankedSearch(ctx, q)
	require.Error(t, err)
	require.Equal(t, int32(3), calls.Load())
	if bin := os.Getenv("ANTFLY_TEST_BINARY"); bin != "" {
		for _, args := range [][]string{{"generators", "list"}, {"deciders", "create", "second", "--provider", "antfly", "--model", "deciders/triage"}, {"sources", "configure", "--decider", "second"}, {"secrets", "set", "openai.api_key"}} {
			cmd := exec.CommandContext(ctx, bin, args...)
			cmd.Env = []string{"HOME=" + t.TempDir(), "ANTFLY_SOURCES_URL=" + host.URL + "/sources/v1", "ANTFLY_SOURCES_TOKEN=" + svc.token}
			cmd.Stdin = strings.NewReader("test-only-key\n")
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s", output)
			require.NotContains(t, string(output), "test-only-key")
		}
		home := t.TempDir()
		dir := filepath.Join(home, ".config", "antfly", "profiles")
		require.NoError(t, os.MkdirAll(dir, 0700))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "demo.json"), []byte(fmt.Sprintf(`{"url":"https://db.example/db/v1","sources_url":%q,"sources_credential_command":["/usr/bin/printf","{\"token\":\"%s\"}"]}`, host.URL+"/sources/v1", svc.token)), 0600))
		cmd := exec.CommandContext(ctx, bin, "sources", "settings", "--profile", "demo")
		cmd.Env = []string{"HOME=" + home}
		raw, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", raw)
		require.Contains(t, string(raw), "second")
		duplicate := exec.CommandContext(ctx, bin, "deciders", "create", "second", "--provider", "antfly", "--model", "replacement", "--profile", "demo")
		duplicate.Env = cmd.Env
		msg, err := duplicate.CombinedOutput()
		require.Error(t, err)
		require.Contains(t, string(msg), "409")
		settings, err = client.ManageInference(ctx, nil)
		require.NoError(t, err)
		require.Equal(t, "second", settings.Decider)
	}
}

func TestSourceInferenceChangeDuringRetrieval(t *testing.T) {
	t.Setenv("ANTFLY_SOURCE_LIVE_INFERENCE", "true")
	v := EmptyInference()
	yes := true
	v.AllowLiveInference = &yes
	v.Deciders["judge"] = management.SourceModel{Provider: "antfly", Model: "deciders/relevance"}
	v.Decider = "judge"
	var changed atomic.Bool
	target := fixtureTarget("chat", liveFixture(func(context.Context, RankedQuery) (RankedPage, error) {
		changed.Store(true)
		return RankedPage{Hits: []management.RankedHit{{ItemId: "1"}}}, nil
	}))
	f := Federation{Scope: "caller", Resolve: func(context.Context) ([]SearchTarget, error) { return []SearchTarget{target}, nil }, Models: func(_ context.Context, r management.RankedRequest) (*SourceInference, error) {
		snapshot := v
		if changed.Load() {
			snapshot.AllowLiveInference = nil
		}
		return NativeInference(snapshot, r, nil)
	}}
	page, err := f.RankedCatalog(t.Context(), 10, "")
	require.NoError(t, err)
	_, err = f.RankedSearch(t.Context(), management.RankedRequest{Task: "answer", Text: "why", AllowLive: true, Revision: page.Revision, Sources: []string{"chat"}})
	var failure *management.HTTPError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, 409, failure.Status)
}
