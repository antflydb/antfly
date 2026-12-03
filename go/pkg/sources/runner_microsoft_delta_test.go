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
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func microsoftDeltaRunnerFixture(t *testing.T) (*Runner, *microsoftConnectorFixture, *publicationFixture, *string, *int, *int) {
	t.Helper()
	runner, fixture, backend := microsoftRunnerFixture(t)
	runner.MicrosoftGraphKey = func(context.Context, Source) ([]byte, error) { return bytes.Repeat([]byte{42}, 32), nil }
	mode := "full"
	baselines, cursors := 0, 0
	original := fixture.connector.HTTPClient.Transport
	fixture.connector.HTTPClient.Transport = microsoftTestTransport(func(request *http.Request) (*http.Response, error) {
		if strings.HasSuffix(request.URL.Path, "/root/delta") {
			if request.URL.Query().Get("token") == "" {
				baselines++
			} else {
				cursors++
				switch mode {
				case "empty":
					return microsoftTestResponse(200, fmt.Sprintf(`{"value":[],"@odata.deltaLink":%q}`, "https://graph.microsoft.com/v1.0/drives/drive/root/delta?token=next")), nil
				case "gone":
					response := microsoftTestResponse(410, "PRIVATE_PROVIDER_PROSE")
					response.Header.Set("Location", "https://foreign.invalid/PRIVATE_LOCATION")
					return response, nil
				}
			}
		}
		return original.RoundTrip(request)
	})
	return runner, fixture, backend, &mode, &baselines, &cursors
}
func microsoftRunnerGraphReceipt(t *testing.T, r *Runner) completedPublication {
	t.Helper()
	var receipt completedPublication
	require.NoError(t, loadJSON(filepath.Join(r.StateDir, testSourceID+".publication.json"), &receipt, 1<<20))
	return receipt
}
func microsoftRunnerGraphRuntime(t *testing.T, r *Runner, c *CollaborationConnector) *microsoftDeltaRuntime {
	t.Helper()
	source := r.Profile.Sources[0]
	runtime, err := r.microsoftDeltaRuntime(t.Context(), source, r.Profile.Connections[source.Connection], c)
	require.NoError(t, err)
	return runtime
}
func TestMicrosoftRunnerDeltaUsesCommittedGraphAndRecovers410(t *testing.T) {
	runner, fixture, _, mode, baselines, cursors := microsoftDeltaRunnerFixture(t)
	var resyncs []MicrosoftResyncReason
	fixture.connector.OnMicrosoftResync = func(reason MicrosoftResyncReason) { resyncs = append(resyncs, reason) }
	require.NoError(t, runner.Sync(t.Context()))
	first := microsoftRunnerGraphReceipt(t, runner)
	require.NotNil(t, first.MicrosoftGraph)
	require.Equal(t, 1, *baselines)
	require.Zero(t, *cursors)
	require.Empty(t, resyncs, "initial baselines are not incremental resyncs")
	downloads := fixture.downloadCalls
	*mode = "empty"
	require.NoError(t, runner.Sync(t.Context()))
	second := microsoftRunnerGraphReceipt(t, runner)
	require.NotNil(t, second.MicrosoftGraph)
	require.Equal(t, 1, *baselines)
	require.Equal(t, 1, *cursors)
	require.NotEqual(t, first.MicrosoftGraph.Generation, second.MicrosoftGraph.Generation)
	require.Equal(t, first.MicrosoftGraph.Generation, second.MicrosoftGraph.Prior)
	require.Equal(t, downloads, fixture.downloadCalls, "unchanged content can be reused after fresh metadata and access checks")
	require.Empty(t, resyncs, "ordinary incremental success is not a resync")
	runtime := microsoftRunnerGraphRuntime(t, runner, fixture.connector)
	graph, ref, found, err := runtime.store.load(t.Context(), runtime.scope, runtime.key, second.Revision)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, second.MicrosoftGraph.Generation, ref)
	require.Contains(t, graph.deltaLink, "token=next")
	*mode = "gone"
	require.NoError(t, runner.Sync(t.Context()))
	require.Equal(t, 2, *baselines)
	require.Equal(t, 2, *cursors, "410 restarts at the trusted root, never Location")
	require.Equal(t, []MicrosoftResyncReason{MicrosoftResyncCursorExpired}, resyncs)
	final := microsoftRunnerGraphReceipt(t, runner)
	require.NotNil(t, final.MicrosoftGraph)
	raw, err := os.ReadFile(filepath.Join(runner.StateDir, testSourceID+".json"))
	require.NoError(t, err)
	require.NotContains(t, string(raw), "token=done")
	require.NotContains(t, string(raw), "token=next")
}

func TestMicrosoftRunnerReportsResyncAttemptWhenBaselineFails(t *testing.T) {
	runner, fixture, _, mode, _, _ := microsoftDeltaRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	first := microsoftRunnerGraphReceipt(t, runner)
	var resyncs []MicrosoftResyncReason
	fixture.connector.OnMicrosoftResync = func(reason MicrosoftResyncReason) { resyncs = append(resyncs, reason) }
	original := fixture.connector.HTTPClient.Transport
	fixture.connector.HTTPClient.Transport = microsoftTestTransport(func(request *http.Request) (*http.Response, error) {
		if strings.HasSuffix(request.URL.Path, "/root/delta") && request.URL.RawQuery == "" {
			return microsoftTestResponse(http.StatusServiceUnavailable, "PRIVATE_PROVIDER_PROSE"), nil
		}
		return original.RoundTrip(request)
	})
	*mode = "gone"
	require.Error(t, runner.Sync(t.Context()))
	require.Equal(t, []MicrosoftResyncReason{MicrosoftResyncCursorExpired}, resyncs, "count attempts even when the replacement fails")
	current := microsoftRunnerGraphReceipt(t, runner)
	require.Equal(t, first.Revision, current.Revision)
	require.Equal(t, first.MicrosoftGraph, current.MicrosoftGraph, "telemetry must not advance the committed graph")
}
func TestMicrosoftRunnerDeltaDoesNotAdvanceOnCatalogFailure(t *testing.T) {
	runner, fixture, _, mode, _, _ := microsoftDeltaRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	first := microsoftRunnerGraphReceipt(t, runner)
	*mode = "empty"
	fail := true
	runner.Publisher.Client = &http.Client{Transport: microsoftTestTransport(func(request *http.Request) (*http.Response, error) {
		if fail && strings.Contains(request.URL.Path, "/tables/"+DefaultCatalogTable+"/") && strings.HasSuffix(request.URL.Path, "/batch") {
			return microsoftTestResponse(503, "unavailable"), nil
		}
		return http.DefaultTransport.RoundTrip(request)
	})}
	require.Error(t, runner.Sync(t.Context()))
	runtime := microsoftRunnerGraphRuntime(t, runner, fixture.connector)
	_, ref, found, err := runtime.store.load(t.Context(), runtime.scope, runtime.key, first.Revision)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, first.MicrosoftGraph.Generation, ref)
	failedReceipt := microsoftRunnerGraphReceipt(t, runner)
	require.Equal(t, first, failedReceipt)
	fail = false
	require.NoError(t, runner.Sync(t.Context()))
	recovered := microsoftRunnerGraphReceipt(t, runner)
	require.NotNil(t, recovered.MicrosoftGraph)
	require.NotEqual(t, first.MicrosoftGraph.Generation, recovered.MicrosoftGraph.Generation)
}
func TestMicrosoftRunnerDeltaPartialPublicationKeepsAcceptedCursor(t *testing.T) {
	runner, fixture, _, _, _, _ := microsoftDeltaRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	first := microsoftRunnerGraphReceipt(t, runner)
	fixture.partial = true
	require.NoError(t, runner.Sync(t.Context()))
	partial := microsoftRunnerGraphReceipt(t, runner)
	require.Nil(t, partial.MicrosoftGraph)
	runtime := microsoftRunnerGraphRuntime(t, runner, fixture.connector)
	_, ref, found, err := runtime.store.load(t.Context(), runtime.scope, runtime.key, first.Revision)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, first.MicrosoftGraph.Generation, ref)
}
func TestMicrosoftGraphHydrationRejectsMoveWithoutFetchingOutsideContent(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	config, err := decodeSourceConfig[CollaborationConfig](fixture.request.Config)
	require.NoError(t, err)
	snapshot, err := fixture.connector.microsoftOperationSnapshot(t.Context(), config)
	require.NoError(t, err)
	scan, err := microsoftRootDelta(t.Context(), fixture.connector.microsoftGraphClient(), fixture.connector.microsoftGraphBase(), config.DriveID, snapshot.Bearer, microsoftMaxScanItems)
	require.NoError(t, err)
	scope := microsoftGraphScope{SourceID: "source", Acquisition: "acquisition", Connection: "connection", TenantID: "tenant", ObjectID: "user", GraphBase: scan.graphBase, DriveID: "drive", RootID: "root"}
	key := bytes.Repeat([]byte{1}, 32)
	sealed, err := sealMicrosoftGraph(scope, scan, key)
	require.NoError(t, err)
	loaded, err := openMicrosoftGraph(scope, sealed, key)
	require.NoError(t, err)
	changed := fixture.items["file"]
	changed.Parent.ID = "outside"
	fixture.items["file"] = changed
	require.ErrorIs(t, fixture.connector.hydrateMicrosoftGraph(t.Context(), snapshot, config, &loaded), ErrInventoryIncomplete)
	require.Empty(t, loaded.Items["file"].Name, "failed hydration does not mutate the minimal graph")
	require.Zero(t, fixture.downloadCalls)
}

func TestMicrosoftRunnerDeltaRecoversPublicationBeforeGraphPromotion(t *testing.T) {
	runner, fixture, _, mode, _, _ := microsoftDeltaRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	first := microsoftRunnerGraphReceipt(t, runner)
	*mode = "empty"
	calls := 0
	runner.MicrosoftGraphKey = func(context.Context, Source) ([]byte, error) {
		calls++
		if calls == 2 {
			return nil, errMicrosoftGraphState
		}
		return bytes.Repeat([]byte{42}, 32), nil
	}
	require.Error(t, runner.Sync(t.Context()), "model key-store outage after the publication receipt commits")
	second := microsoftRunnerGraphReceipt(t, runner)
	require.NotEqual(t, first.Revision, second.Revision)
	require.NotNil(t, second.MicrosoftGraph)
	runner.MicrosoftGraphKey = func(context.Context, Source) ([]byte, error) { return bytes.Repeat([]byte{42}, 32), nil }
	runtime := microsoftRunnerGraphRuntime(t, runner, fixture.connector)
	_, ref, found, err := runtime.store.load(t.Context(), runtime.scope, runtime.key, first.Revision)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, first.MicrosoftGraph.Generation, ref)
	source := runner.Profile.Sources[0]
	recovered, err := runner.prepareMicrosoftDelta(t.Context(), source, runner.Profile.Connections[source.Connection], fixture.connector)
	require.NoError(t, err)
	require.NotNil(t, recovered.baseline)
	require.Equal(t, second.MicrosoftGraph.Generation, recovered.prior)
	require.Contains(t, recovered.baseline.deltaLink, "token=next")
	require.NoError(t, runner.Sync(t.Context()))
}

func TestMicrosoftRunnerDeltaExpiredRecoveryUsesFreshBaseline(t *testing.T) {
	runner, fixture, backend, mode, baselines, cursors := microsoftDeltaRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	first := microsoftRunnerGraphReceipt(t, runner)
	*mode = "empty"
	calls := 0
	runner.MicrosoftGraphKey = func(context.Context, Source) ([]byte, error) {
		calls++
		if calls == 2 {
			return nil, errMicrosoftGraphState
		}
		return bytes.Repeat([]byte{42}, 32), nil
	}
	require.Error(t, runner.Sync(t.Context()))
	pending := microsoftRunnerGraphReceipt(t, runner)
	require.NotEqual(t, first.Revision, pending.Revision)
	runner.MicrosoftGraphKey = func(context.Context, Source) ([]byte, error) { return bytes.Repeat([]byte{42}, 32), nil }
	expired := time.Now().Add(-time.Hour).Unix()
	backend.mu.Lock()
	backend.catalogRecords[testSourceID]["source"].(map[string]any)["valid_until"] = expired
	backend.mu.Unlock()
	var catalog Catalog
	require.NoError(t, loadJSON(runner.CatalogPath, &catalog, 32<<20))
	catalog.Sources[0].ValidUntil = &expired
	require.NoError(t, writeJSON(runner.CatalogPath, catalog, 32<<20))
	source := runner.Profile.Sources[0]
	prepared, err := runner.prepareMicrosoftDelta(t.Context(), source, runner.Profile.Connections[source.Connection], fixture.connector)
	require.NoError(t, err)
	require.Nil(t, prepared.baseline, "an expired receipt cannot recover an uncommitted cursor")
	require.Equal(t, first.MicrosoftGraph.Generation, prepared.prior)
	require.NoError(t, runner.Sync(t.Context()), "unattended recovery must remain possible through a fresh baseline")
	require.Equal(t, 2, *baselines)
	require.Equal(t, 1, *cursors)
	recovered := microsoftRunnerGraphReceipt(t, runner)
	require.NotNil(t, recovered.MicrosoftGraph)
	require.NotEqual(t, pending.Revision, recovered.Revision)
}

func TestMicrosoftAbsenceAuditPreservesPublicationCandidate(t *testing.T) {
	runner, fixture, _, _, _, _ := microsoftDeltaRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	previous := microsoftRunnerGraphReceipt(t, runner)
	transport := fixture.connector.HTTPClient.Transport
	pages := 0
	fixture.connector.HTTPClient.Transport = microsoftTestTransport(func(request *http.Request) (*http.Response, error) {
		if strings.HasSuffix(request.URL.Path, "/root/delta") {
			pages++
			return microsoftTestResponse(200, fmt.Sprintf(`{"value":[{"id":"file","deleted":{}}],"@odata.deltaLink":%q}`, fixture.connector.microsoftGraphBase()+fmt.Sprintf("/cursor?next=%d", pages))), nil
		}
		return transport.RoundTrip(request)
	})
	require.NoError(t, runner.Sync(t.Context()))
	require.Equal(t, 2, pages)
	next := microsoftRunnerGraphReceipt(t, runner)
	runtime := microsoftRunnerGraphRuntime(t, runner, fixture.connector)
	graph, ref, found, err := runtime.store.load(t.Context(), runtime.scope, runtime.key, next.Revision)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, previous.MicrosoftGraph.Generation, next.MicrosoftGraph.Prior)
	require.Equal(t, next.MicrosoftGraph.Generation, ref)
	require.Contains(t, graph.deltaLink, "next=1")
}

func TestMicrosoftCursorThrottleDoesNotRenewFromCachedGraph(t *testing.T) {
	runner, fixture, _, _, _, _ := microsoftDeltaRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	prior := microsoftRunnerBinding(t, runner)
	fixture.deltaStatus = 429
	require.Error(t, runner.Sync(t.Context()))
	current := microsoftRunnerBinding(t, runner)
	require.Equal(t, prior.PublishedRevision, current.PublishedRevision)
	require.Equal(t, prior.ValidUntil, current.ValidUntil)
	require.Equal(t, "microsoft_throttled", current.SyncErrorCode)
}
