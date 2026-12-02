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
	"errors"
	"fmt"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const microsoftWordMIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"

func microsoftDocumentSet(t *testing.T, fixture *microsoftConnectorFixture, count int) {
	t.Helper()
	template := fixture.items["file"]
	raw, err := json.Marshal(template)
	require.NoError(t, err)
	fixture.items = map[string]microsoftDriveItem{"root": fixture.items["root"]}
	fixture.contents = map[string]string{}
	for i := 0; i < count; i++ {
		var file microsoftDriveItem
		require.NoError(t, json.Unmarshal(raw, &file))
		id := fmt.Sprintf("d%03d", i)
		file.ID = id
		file.Name = id + ".txt"
		fixture.items[id] = file
		microsoftSetDocument(fixture, id, file.Name, "text/plain", "abc")
	}
}
func microsoftSetDocument(fixture *microsoftConnectorFixture, id, name, mime, body string) {
	file := fixture.items[id]
	file.Name = name
	file.File.MIME = mime
	file.Size = int64(len(body))
	file.File.Hashes.QuickXorHash = microsoftQuickXor([]byte(body))
	file.ETag = "etag-" + file.File.Hashes.QuickXorHash
	file.WebURL = "https://contoso.sharepoint.com/sites/team/" + url.PathEscape(name)
	fixture.items[id] = file
	fixture.contents[id] = body
}
func microsoftCorruptDocument(fixture *microsoftConnectorFixture, id string) {
	microsoftSetDocument(fixture, id, id+".docx", microsoftWordMIME, "not an Office package")
}
func microsoftProtectedDocument(fixture *microsoftConnectorFixture, id string) {
	microsoftSetDocument(fixture, id, id+".docx", microsoftWordMIME, string([]byte{0xd0, 0xcf, 0x11, 0xe0, 0xa1, 0xb1, 0x1a, 0xe1, 0x01}))
}

func TestM365CoverageAccountsForEveryItem(t *testing.T) {
	fixture, _, _ := microsoftHydrationFixture(t)
	microsoftDocumentSet(t, fixture, 25)
	microsoftCorruptDocument(fixture, "d000")
	for i := 1; i < 5; i++ {
		id := fmt.Sprintf("d%03d", i)
		microsoftSetDocument(fixture, id, id+".xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "workbook")
	}
	inventory, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	report := inventory.Coverage
	require.NotNil(t, report)
	require.True(t, report.Complete)
	require.Equal(t, 21, report.Eligible, "unsupported formats are outside the eligible denominator")
	require.Equal(t, 20, report.Included)
	require.Equal(t, 5, report.NotIncluded)
	require.Equal(t, 1, report.NewFailures)
	require.Len(t, report.Entries, 5)
	require.Len(t, inventory.Objects, 20)
	accounted := map[string]bool{}
	for _, item := range inventory.Objects {
		require.False(t, accounted[item.ID])
		accounted[item.ID] = true
	}
	for _, entry := range report.Entries {
		require.False(t, accounted[entry.Item.ID])
		accounted[entry.Item.ID] = true
		require.Empty(t, entry.Item.ContentRef)
		require.Greater(t, entry.RetryAt, entry.LastAttemptAt)
	}
	require.Len(t, accounted, 25)
}

func TestM365NewFailureBudgetBlocksBeforePublication(t *testing.T) {
	runner, fixture, backend := microsoftRunnerFixture(t)
	microsoftDocumentSet(t, fixture, 20)
	microsoftCorruptDocument(fixture, "d000")
	microsoftCorruptDocument(fixture, "d001")
	err := runner.Sync(t.Context())
	var blocked *microsoftCoverageError
	require.ErrorAs(t, err, &blocked)
	require.Equal(t, "new_item_failures_above_five_percent", blocked.Code)
	backend.mu.Lock()
	require.Empty(t, backend.records)
	backend.mu.Unlock()
	artifact, err := ReadCoverageArtifact(runner.StateDir, testSourceID)
	require.NoError(t, err)
	require.False(t, artifact.Published)
	require.Equal(t, 18, artifact.Report.Included)
	require.Equal(t, 2, artifact.Report.NewFailures)
	require.Len(t, artifact.Report.Entries, 2)
}

func TestM365ExactlyFivePercentFailurePublishesHealthyFiles(t *testing.T) {
	runner, fixture, backend := microsoftRunnerFixture(t)
	microsoftDocumentSet(t, fixture, 20)
	microsoftCorruptDocument(fixture, "d000")
	require.NoError(t, runner.Sync(t.Context()))
	backend.mu.Lock()
	require.Len(t, backend.records, 19)
	backend.mu.Unlock()
	artifact, err := ReadCoverageArtifact(runner.StateDir, testSourceID)
	require.NoError(t, err)
	require.True(t, artifact.Published)
	require.Equal(t, 1, artifact.Report.NewFailures)
	require.InDelta(t, 0.05, artifact.Report.FailureRate, 0.000001)
	require.Equal(t, string(microsoftUnreadable), artifact.Report.Entries[0].Reason)
}

func TestM365QuarantineBackoffAndExplicitRetry(t *testing.T) {
	fixture, _, _ := microsoftHydrationFixture(t)
	microsoftDocumentSet(t, fixture, 20)
	microsoftCorruptDocument(fixture, "d000")
	first, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.Equal(t, 1, first.Coverage.Entries[0].Attempts)
	require.InDelta(t, 15*60, first.Coverage.Entries[0].RetryAt-time.Now().Unix(), 5)
	downloads := fixture.downloadCalls
	fixture.connector.Baseline = &first
	second, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.Equal(t, downloads, fixture.downloadCalls, "backoff does not download or extract the failed file again")
	require.Equal(t, 1, second.Coverage.Entries[0].Attempts)
	fixture.connector.Baseline = &second
	r := fixture.request
	r.RetryQuarantined = true
	third, err := fixture.connector.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, downloads+1, fixture.downloadCalls)
	require.Equal(t, 2, third.Coverage.Entries[0].Attempts)
	require.InDelta(t, 30*60, third.Coverage.Entries[0].RetryAt-time.Now().Unix(), 5)
	fixture.connector.Baseline = &third
	microsoftSetDocument(fixture, "d000", "d000.txt", "text/plain", "abc")
	recovered, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.Empty(t, recovered.Coverage.Entries, "a changed revision bypasses old failure backoff")
	require.Len(t, recovered.Objects, 20)
}

func TestM365TooLargeAndProtectedUseSafeCoverageReasons(t *testing.T) {
	for _, reason := range []microsoftCoverageReason{microsoftTooLarge, microsoftProtected} {
		t.Run(string(reason), func(t *testing.T) {
			fixture, _, _ := microsoftHydrationFixture(t)
			microsoftDocumentSet(t, fixture, 20)
			if reason == microsoftProtected {
				microsoftProtectedDocument(fixture, "d000")
			} else {
				file := fixture.items["d000"]
				file.Size = maxImportSourceObjectBytes + 1
				fixture.items[file.ID] = file
			}
			inventory, err := fixture.connector.Enumerate(t.Context(), fixture.request)
			require.NoError(t, err)
			require.Len(t, inventory.Coverage.Entries, 1)
			require.Equal(t, string(reason), inventory.Coverage.Entries[0].Reason)
			if reason == microsoftTooLarge {
				require.Equal(t, 19, fixture.downloadCalls, "oversized content is rejected before download")
			}
		})
	}
}

func TestM365FullDeltaRetiresNewlyQuarantinedIndexedRow(t *testing.T) {
	runner, fixture, backend := microsoftRunnerFixture(t)
	microsoftDocumentSet(t, fixture, 20)
	require.NoError(t, runner.Sync(t.Context()))
	microsoftCorruptDocument(fixture, "d000")
	require.NoError(t, runner.Sync(t.Context()))
	backend.mu.Lock()
	require.Len(t, backend.records, 19)
	require.Equal(t, 1, backend.deletes)
	backend.mu.Unlock()
	artifact, err := ReadCoverageArtifact(runner.StateDir, testSourceID)
	require.NoError(t, err)
	require.True(t, artifact.Published)
	require.False(t, artifact.Report.Entries[0].Retained)
	microsoftSetDocument(fixture, "d000", "d000.txt", "text/plain", "abc")
	require.NoError(t, runner.Sync(t.Context()))
	backend.mu.Lock()
	require.Len(t, backend.records, 20)
	backend.mu.Unlock()
}

func TestM365PartialQuarantineRetainsPreviousCopyWithoutRemoval(t *testing.T) {
	runner, fixture, backend := microsoftRunnerFixture(t)
	microsoftDocumentSet(t, fixture, 20)
	require.NoError(t, runner.Sync(t.Context()))
	microsoftCorruptDocument(fixture, "d000")
	fixture.partial = true
	require.NoError(t, runner.Sync(t.Context()))
	backend.mu.Lock()
	require.Len(t, backend.records, 20)
	require.Zero(t, backend.deletes)
	backend.mu.Unlock()
	artifact, err := ReadCoverageArtifact(runner.StateDir, testSourceID)
	require.NoError(t, err)
	require.True(t, artifact.Published)
	require.False(t, artifact.Report.Complete)
	require.Equal(t, 20, artifact.Report.Included)
	require.True(t, artifact.Report.Entries[0].Retained)
	require.Zero(t, artifact.Report.NotIncluded)
}

func TestM365ProtectedOldCopyWithdrawsDuringHydration(t *testing.T) {
	runner, fixture, _ := microsoftRunnerFixture(t)
	microsoftDocumentSet(t, fixture, 20)
	require.NoError(t, runner.Sync(t.Context()))
	microsoftProtectedDocument(fixture, "d000")
	seen := false
	fixture.connector.OnQuarantine = func(context.Context, CoverageEntry) error {
		seen = true
		binding := microsoftRunnerBinding(t, runner)
		require.Equal(t, "stale", binding.Status, "withdraw before hydrating the rest of the library")
		require.Nil(t, binding.ValidUntil)
		return nil
	}
	require.NoError(t, runner.Sync(t.Context()))
	require.True(t, seen)
	require.Equal(t, "searchable", microsoftRunnerBinding(t, runner).Status, "safe completed publication may restore search")
}

func TestM365PartialProtectedCopyCannotBorrowOldLease(t *testing.T) {
	runner, fixture, backend := microsoftRunnerFixture(t)
	microsoftDocumentSet(t, fixture, 20)
	require.NoError(t, runner.Sync(t.Context()))
	microsoftProtectedDocument(fixture, "d000")
	fixture.partial = true
	require.Error(t, runner.Sync(t.Context()))
	require.Equal(t, "stale", microsoftRunnerBinding(t, runner).Status)
	require.Nil(t, microsoftRunnerBinding(t, runner).ValidUntil)
	backend.mu.Lock()
	require.Zero(t, backend.deletes, "partial scans cannot remove rows even after detecting protection")
	backend.mu.Unlock()
}

func TestM365ProtectedWithdrawalSurvivesLaterWriteFailure(t *testing.T) {
	runner, fixture, backend := microsoftRunnerFixture(t)
	microsoftDocumentSet(t, fixture, 20)
	require.NoError(t, runner.Sync(t.Context()))
	microsoftProtectedDocument(fixture, "d000")
	microsoftSetDocument(fixture, "d001", "changed.txt", "text/plain", "changed text")
	backend.failAfterWrite = true
	require.Error(t, runner.Sync(t.Context()))
	binding := microsoftRunnerBinding(t, runner)
	require.Equal(t, "stale", binding.Status)
	require.Nil(t, binding.ValidUntil)
}

func TestM365RisingFailureRateBlocksThirdRunAndRetriesCannotResetIt(t *testing.T) {
	runner, fixture, _ := microsoftRunnerFixture(t)
	microsoftDocumentSet(t, fixture, 100)
	microsoftCorruptDocument(fixture, "d000")
	require.NoError(t, runner.Sync(t.Context()))
	microsoftCorruptDocument(fixture, "d001")
	require.NoError(t, runner.Sync(t.Context()))
	prior := microsoftRunnerBinding(t, runner)
	microsoftCorruptDocument(fixture, "d002")
	err := runner.Sync(t.Context())
	var blocked *microsoftCoverageError
	require.ErrorAs(t, err, &blocked)
	require.Equal(t, "failure_rate_rising_across_three_runs", blocked.Code)
	require.Equal(t, *prior.ValidUntil, *microsoftRunnerBinding(t, runner).ValidUntil)
	// A renamed failed file changes the root-delta revision, but this is still
	// the same failed acquisition, not a new successful run in the trend window.
	file := fixture.items["d002"]
	file.Name = "renamed.docx"
	fixture.items[file.ID] = file
	err = runner.Sync(t.Context())
	require.ErrorAs(t, err, &blocked)
	require.Equal(t, "failure_rate_rising_across_three_runs", blocked.Code)
	artifact, err := ReadCoverageArtifact(runner.StateDir, testSourceID)
	require.NoError(t, err)
	require.False(t, artifact.Published)
	require.Len(t, artifact.Report.RecentFailureRates, 3)
	microsoftSetDocument(fixture, "d000", "d000.txt", "text/plain", "abc")
	require.NoError(t, runner.Sync(t.Context()), "a genuinely improved failure rate clears the trend gate")
}

func TestM365ProviderFailuresAreNotFileQuarantine(t *testing.T) {
	fixture, _, _ := microsoftHydrationFixture(t)
	microsoftDocumentSet(t, fixture, 20)
	fixture.itemDenied = map[string]bool{"d000": true}
	_, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	var provider *ProviderHTTPError
	require.ErrorAs(t, err, &provider)
	require.Equal(t, 403, provider.Status)
	var item *microsoftItemFailure
	require.False(t, errors.As(err, &item))
}

func TestM365ExtractorRetriesTemporaryItemErrorsButNotRateLimits(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	item := fixture.items["file"]
	attempts := 0
	fixture.connector.Extractor = func(context.Context, string, string, []byte) ([]byte, error) {
		attempts++
		if attempts < 3 {
			return nil, &ProviderHTTPError{Provider: "extractor", Status: 503}
		}
		return []byte("abc"), nil
	}
	text, err := fixture.connector.microsoftExtract(t.Context(), item, []byte("abc"))
	require.NoError(t, err)
	require.Equal(t, "abc", string(text))
	require.Equal(t, 3, attempts)
	fixture.connector.Extractor = func(context.Context, string, string, []byte) ([]byte, error) {
		return nil, &ProviderHTTPError{Provider: "extractor", Status: 429, RetryAt: time.Now().Add(time.Minute)}
	}
	_, err = fixture.connector.microsoftExtract(t.Context(), item, []byte("abc"))
	require.True(t, IsRateLimited(err))
	var failure *microsoftItemFailure
	require.False(t, errors.As(err, &failure))
}

func TestM365CancellationIsNotDocumentQuarantine(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	fixture.connector.Extractor = func(context.Context, string, string, []byte) ([]byte, error) { return nil, context.Canceled }
	_, err := fixture.connector.microsoftExtract(t.Context(), fixture.items["file"], []byte("abc"))
	require.ErrorIs(t, err, context.Canceled)
	var failure *microsoftItemFailure
	require.False(t, errors.As(err, &failure))
}

func TestM365QuarantineProofMustMatchFreshRevisionBeforeRetirement(t *testing.T) {
	fixture, _, _ := microsoftHydrationFixture(t)
	microsoftDocumentSet(t, fixture, 20)
	microsoftCorruptDocument(fixture, "d000")
	inventory, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.NoError(t, fixture.connector.ValidateInventory(t.Context(), fixture.request, inventory))
	id := inventory.Coverage.Entries[0].Item.ID
	require.NoError(t, fixture.connector.ValidateAbsentSources(t.Context(), fixture.request, []string{id}))
	microsoftSetDocument(fixture, "d000", "d000.txt", "text/plain", "abc")
	require.ErrorIs(t, fixture.connector.ValidateAbsentSources(t.Context(), fixture.request, []string{id}), ErrInventoryIncomplete, "a stale quarantine cannot authorize retirement of a newly recovered file")
	fixture.partial = true
	require.ErrorIs(t, fixture.connector.ValidateAbsentSources(t.Context(), fixture.request, []string{id}), ErrInventoryIncomplete)
}

func TestM365ProtectedWithdrawalSurvivesThrottleAndPartialRetry(t *testing.T) {
	runner, fixture, backend := microsoftRunnerFixture(t)
	microsoftDocumentSet(t, fixture, 20)
	require.NoError(t, runner.Sync(t.Context()))
	microsoftProtectedDocument(fixture, "d000")
	fixture.connector.OnQuarantine = func(context.Context, CoverageEntry) error {
		return &ProviderHTTPError{Provider: ProviderMicrosoft365, Status: 429}
	}
	require.Error(t, runner.Sync(t.Context()))
	require.Equal(t, "microsoft_protected_item", microsoftRunnerBinding(t, runner).SyncErrorCode)
	require.Equal(t, "stale", microsoftRemoteCatalog(t, backend).Source.Status)
	fixture.connector.OnQuarantine = nil
	fixture.partial = true
	fixture.deltaOmit = map[string]bool{"d000": true}
	require.Error(t, runner.Sync(t.Context()))
	require.Equal(t, "stale", microsoftRunnerBinding(t, runner).Status)
	require.Equal(t, "stale", microsoftRemoteCatalog(t, backend).Source.Status)
	fixture.partial = false
	fixture.deltaOmit = nil
	require.NoError(t, runner.Sync(t.Context()))
	require.Equal(t, "searchable", microsoftRunnerBinding(t, runner).Status)
}

func TestM365SuccessfulRetryClearsCachedFailure(t *testing.T) {
	fixture, _, _ := microsoftHydrationFixture(t)
	fixture.connector.Cache = &FileAcquisitionCache{Directory: t.TempDir()}
	microsoftDocumentSet(t, fixture, 20)
	extract := fixture.connector.Extractor
	failing := true
	fixture.connector.Extractor = func(ctx context.Context, name, mime string, data []byte) ([]byte, error) {
		if failing && name == "d000.txt" {
			return nil, fmt.Errorf("extraction failed")
		}
		if extract != nil {
			return extract(ctx, name, mime, data)
		}
		return data, nil
	}
	first, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.Len(t, first.Coverage.Entries, 1)
	fixture.connector.Baseline = &first
	failing = false
	retry := fixture.request
	retry.RetryQuarantined = true
	recovered, err := fixture.connector.Enumerate(t.Context(), retry)
	require.NoError(t, err)
	require.Empty(t, recovered.Coverage.Entries)
	resumed, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.Empty(t, resumed.Coverage.Entries)
}
