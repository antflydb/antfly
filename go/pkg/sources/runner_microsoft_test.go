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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func microsoftRunnerFixture(t *testing.T) (*Runner, *microsoftConnectorFixture, *publicationFixture) {
	t.Helper()
	fixture := newMicrosoftConnectorFixture(t)
	runner, _, backend := runnerFixture(t)
	runner.Profile.Connections["docs"] = Connection{Provider: ProviderMicrosoft365}
	runner.Profile.Sources[0].Config = fixture.request.Config
	runner.Profile.Sources[0].Publication = "text"
	runner.Factory = func(context.Context, Connection) (Connector, error) { return fixture.connector, nil }
	return runner, fixture, backend
}

func microsoftRunnerBinding(t *testing.T, runner *Runner) Binding {
	t.Helper()
	var catalog Catalog
	require.NoError(t, loadJSON(runner.CatalogPath, &catalog, 32<<20))
	require.Len(t, catalog.Sources, 1)
	return catalog.Sources[0]
}

func microsoftRemoteCatalog(t *testing.T, backend *publicationFixture) CatalogRecord {
	t.Helper()
	backend.mu.Lock()
	defer backend.mu.Unlock()
	require.Len(t, backend.catalogRecords, 1)
	var result CatalogRecord
	for _, value := range backend.catalogRecords {
		raw, err := json.Marshal(value)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(raw, &result))
	}
	require.NoError(t, result.Validate())
	return result
}

func TestM365RunnerPartialDeltaPublishesAdditionsWithoutDeletingOmissions(t *testing.T) {
	runner, fixture, backend := microsoftRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	original := microsoftRunnerBinding(t, runner)
	require.Equal(t, "searchable", original.Status)
	require.InDelta(t, time.Now().Add(time.Hour).Unix(), *original.ValidUntil, 5, "Microsoft lease defaults to 60 minutes")
	second := fixture.items["file"]
	second.ID = "second"
	second.Name = "second.txt"
	fixture.items[second.ID] = second
	fixture.partial = true
	fixture.deltaOmit = map[string]bool{"file": true}
	fixture.onGraph = func() {
		binding := microsoftRunnerBinding(t, runner)
		require.Equal(t, "searchable", binding.Status, "prior copy must remain searchable during synchronization")
		require.Equal(t, original.PublishedRevision, binding.PublishedRevision)
		remote := microsoftRemoteCatalog(t, backend)
		require.Equal(t, "searchable", remote.Source.Status)
		require.Equal(t, original.PublishedRevision, remote.PublishedRevision)
	}
	require.NoError(t, runner.Sync(t.Context()))
	fixture.onGraph = nil
	backend.mu.Lock()
	require.Len(t, backend.records, 2)
	require.Zero(t, backend.deletes)
	backend.mu.Unlock()
	var state runState
	require.NoError(t, loadJSON(filepath.Join(runner.StateDir, testSourceID+".json"), &state, 256<<20))
	require.Nil(t, state.Pending)
	require.True(t, state.Published.AdditiveOnly)
	require.False(t, state.Published.Authoritative)
	require.Len(t, state.Published.Objects, 2, "omitted entries remain in the published manifest")
	require.Len(t, state.Owned, 2, "omitted rows remain owned for later reconciliation")
	require.Equal(t, "searchable", microsoftRunnerBinding(t, runner).Status)
	// A later complete delta, rather than the partial omission, authorizes removal.
	fixture.partial = false
	fixture.deltaOmit = nil
	tombstone := fixture.items["file"]
	tombstone.Deleted = &struct{}{}
	fixture.items[tombstone.ID] = tombstone
	require.NoError(t, runner.Sync(t.Context()))
	backend.mu.Lock()
	defer backend.mu.Unlock()
	require.Len(t, backend.records, 1)
	require.Equal(t, 1, backend.deletes)
}

func TestM365RunnerFirstPartialDeltaIsSearchable(t *testing.T) {
	runner, fixture, backend := microsoftRunnerFixture(t)
	fixture.partial = true
	require.NoError(t, runner.Sync(t.Context()))
	require.Equal(t, "searchable", microsoftRunnerBinding(t, runner).Status)
	backend.mu.Lock()
	defer backend.mu.Unlock()
	require.Len(t, backend.records, 1)
	require.Zero(t, backend.deletes)
}

func TestM365RunnerThrottlePreservesExistingLeaseWithoutExtension(t *testing.T) {
	runner, fixture, backend := microsoftRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	prior := microsoftRunnerBinding(t, runner)
	fixture.deltaStatus = 429
	for attempt := 0; attempt < 2; attempt++ {
		require.Error(t, runner.Sync(t.Context()))
		after := microsoftRunnerBinding(t, runner)
		require.Equal(t, "searchable", after.Status)
		require.Equal(t, prior.PublishedRevision, after.PublishedRevision)
		require.Equal(t, *prior.ValidUntil, *after.ValidUntil)
		require.Equal(t, "microsoft_throttled", after.SyncErrorCode)
		remote := microsoftRemoteCatalog(t, backend)
		require.Equal(t, "searchable", remote.Source.Status)
		require.Equal(t, prior.PublishedRevision, remote.PublishedRevision)
		require.Equal(t, *prior.ValidUntil, *remote.Source.ValidUntil)
		require.Equal(t, "microsoft_throttled", remote.Source.SyncErrorCode)
	}
	backend.mu.Lock()
	require.Len(t, backend.records, 1)
	require.Zero(t, backend.deletes)
	backend.mu.Unlock()
	fixture.deltaStatus = 0
	require.NoError(t, runner.Sync(t.Context()))
	require.Empty(t, microsoftRunnerBinding(t, runner).SyncErrorCode)
}

func TestM365RunnerExpiredLeaseCannotBeRevivedByThrottle(t *testing.T) {
	runner, fixture, _ := microsoftRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	var catalog Catalog
	require.NoError(t, loadJSON(runner.CatalogPath, &catalog, 32<<20))
	expired := time.Now().Add(-time.Minute).Unix()
	catalog.Sources[0].ValidUntil = &expired
	require.NoError(t, writeJSON(runner.CatalogPath, catalog, 32<<20))
	fixture.deltaStatus = 429
	require.Error(t, runner.Sync(t.Context()))
	after := microsoftRunnerBinding(t, runner)
	require.Equal(t, "stale", after.Status)
	require.Nil(t, after.ValidUntil)
	require.Empty(t, after.PublishedRevision)
}

func TestM365RunnerConfirmedDenialWithdrawsPriorLease(t *testing.T) {
	runner, fixture, _ := microsoftRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	fixture.rootDenied = true
	require.Error(t, runner.Sync(t.Context()))
	binding := microsoftRunnerBinding(t, runner)
	require.Equal(t, "stale", binding.Status)
	require.Nil(t, binding.ValidUntil)
	require.Empty(t, binding.PublishedRevision)
}

func TestM365RunnerChangedAudienceCannotBorrowPriorLease(t *testing.T) {
	runner, fixture, _ := microsoftRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	runner.Profile.Sources[0].Permissions = &Permissions{Readers: []string{"user:another"}}
	fixture.deltaStatus = 429
	require.Error(t, runner.Sync(t.Context()))
	binding := microsoftRunnerBinding(t, runner)
	require.Equal(t, "stale", binding.Status)
	require.Nil(t, binding.ValidUntil)
}

func TestM365RunnerMissingReceiptCannotRetainLease(t *testing.T) {
	runner, fixture, _ := microsoftRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	require.NoError(t, os.Remove(filepath.Join(runner.StateDir, testSourceID+".publication.json")))
	fixture.deltaStatus = 429
	require.Error(t, runner.Sync(t.Context()))
	require.Equal(t, "stale", microsoftRunnerBinding(t, runner).Status)
}

func TestM365RunnerSamplesDoNotAcquireAdditivePublicationAuthority(t *testing.T) {
	runner, _, backend := microsoftRunnerFixture(t)
	runner.Profile.Sources[0].Config = json.RawMessage(`{"drive_id":"drive","folder_item_id":"root","max_objects":1}`)
	require.Error(t, runner.Sync(t.Context()))
	backend.mu.Lock()
	defer backend.mu.Unlock()
	require.Empty(t, backend.records)
}

func TestM365RunnerShorterTTLClampsRetainedLease(t *testing.T) {
	runner, fixture, _ := microsoftRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	original := microsoftRunnerBinding(t, runner)
	runner.Profile.Sources[0].PermissionTTLSeconds = 60
	fixture.deltaStatus = 429
	require.Error(t, runner.Sync(t.Context()))
	after := microsoftRunnerBinding(t, runner)
	require.Equal(t, "searchable", after.Status)
	require.LessOrEqual(t, *after.ValidUntil, time.Now().Add(time.Minute).Unix())
	require.LessOrEqual(t, *after.ValidUntil, *original.ValidUntil)
}

func TestM365RunnerRestartCannotRenewOverUnauditedLostAckRows(t *testing.T) {
	runner, fixture, backend := microsoftRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	original := microsoftRunnerBinding(t, runner)
	second := fixture.items["file"]
	second.ID = "second"
	second.Name = "second.txt"
	fixture.items[second.ID] = second
	fixture.partial = true
	fixture.deltaOmit = map[string]bool{"file": true}
	backend.failAfterWrite = true
	require.Error(t, runner.Sync(t.Context()))
	require.Equal(t, *original.ValidUntil, *microsoftRunnerBinding(t, runner).ValidUntil)
	// The second row was written, but its acknowledgement and manifest commit
	// were lost. A different partial scan must not leave it outside the audit.
	third := fixture.items["file"]
	third.ID = "third"
	third.Name = "third.txt"
	fixture.items[third.ID] = third
	fixture.deltaOmit = map[string]bool{"file": true, "second": true}
	runner.Restart = true
	require.ErrorIs(t, runner.Sync(t.Context()), ErrInventoryIncomplete)
	after := microsoftRunnerBinding(t, runner)
	require.Equal(t, *original.ValidUntil, *after.ValidUntil)
	require.Equal(t, original.PublishedRevision, after.PublishedRevision)
	backend.mu.Lock()
	require.Len(t, backend.records, 2, "the unsafe third write must not happen")
	require.Zero(t, backend.deletes)
	backend.mu.Unlock()
	fixture.partial = false
	fixture.deltaOmit = nil
	require.NoError(t, runner.Sync(t.Context()))
	backend.mu.Lock()
	defer backend.mu.Unlock()
	require.Len(t, backend.records, 3, "a complete scan may re-adopt all current rows")
}

func TestM365RunnerExplicitScopeLossWithdrawsPriorLease(t *testing.T) {
	runner, fixture, _ := microsoftRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	fixture.connector.AccessTokenSnapshot = func(context.Context) (TokenSnapshot, error) {
		return TokenSnapshot{Bearer: "fresh-token", Expiry: time.Now().Add(time.Hour), GrantedScopes: []string{"openid", "profile"}, TenantID: "tenant", ObjectID: "user"}, nil
	}
	require.Error(t, runner.Sync(t.Context()))
	binding := microsoftRunnerBinding(t, runner)
	require.Equal(t, "stale", binding.Status)
	require.Nil(t, binding.ValidUntil)
}

func TestM365ShorterTTLUsesTimeOfPermissionAudit(t *testing.T) {
	runner, fixture, backend := microsoftRunnerFixture(t)
	require.NoError(t, runner.Sync(t.Context()))
	receipt := microsoftRunnerGraphReceipt(t, runner)
	receipt.MicrosoftAuditedAt = time.Now().Add(-2 * time.Minute).Unix()
	require.NoError(t, writeJSON(filepath.Join(runner.StateDir, testSourceID+".publication.json"), receipt, 1<<20))
	runner.Profile.Sources[0].PermissionTTLSeconds = 60
	fixture.deltaStatus = 429
	require.Error(t, runner.Sync(t.Context()))
	require.Equal(t, "stale", microsoftRemoteCatalog(t, backend).Source.Status)
}

func TestM365PartialCannotRekeyOrOmitInterruptedUpdate(t *testing.T) {
	for _, scenario := range []string{"rekey", "lost_update"} {
		t.Run(scenario, func(t *testing.T) {
			runner, fixture, backend := microsoftRunnerFixture(t)
			microsoftDocumentSet(t, fixture, 2)
			require.NoError(t, runner.Sync(t.Context()))
			fixture.partial = true
			if scenario == "rekey" {
				runner.Profile.Sources[0].Identity.Namespace = "new"
			} else {
				microsoftSetDocument(fixture, "d000", "d000.txt", "text/plain", "changed")
				backend.failAfterWrite = true
				require.Error(t, runner.Sync(t.Context()))
				runner.Restart = true
			}
			fixture.deltaOmit = map[string]bool{"d000": true}
			require.ErrorIs(t, runner.Sync(t.Context()), ErrInventoryIncomplete)
			fixture.partial = false
			fixture.deltaOmit = nil
			runner.Restart = true
			require.NoError(t, runner.Sync(t.Context()))
			backend.mu.Lock()
			defer backend.mu.Unlock()
			require.Len(t, backend.records, 2)
		})
	}
}
