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
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type microsoftTestContentStore struct {
	data         map[string][]byte
	loads, saves int
}

func (s *microsoftTestContentStore) Load(_ context.Context, ref string) ([]byte, bool, error) {
	s.loads++
	raw, ok := s.data[ref]
	return append([]byte(nil), raw...), ok, nil
}
func (s *microsoftTestContentStore) Save(_ context.Context, ref string, raw []byte) error {
	s.saves++
	s.data[ref] = append([]byte(nil), raw...)
	return nil
}

func microsoftHydrationFixture(t *testing.T) (*microsoftConnectorFixture, *microsoftTestContentStore, *int) {
	t.Helper()
	fixture := newMicrosoftConnectorFixture(t)
	store := &microsoftTestContentStore{data: map[string][]byte{}}
	extractions := new(int)
	fixture.connector.ContentStore = store
	fixture.connector.ExtractorVersion = "fixture-v1"
	fixture.connector.Extractor = func(ctx context.Context, name, mime string, raw []byte) ([]byte, error) {
		*extractions++
		return ExtractAttachmentText(ctx, name, mime, raw)
	}
	return fixture, store, extractions
}

func TestM365NormalizedTextSurvivesUnchangedRunAndMetadataRename(t *testing.T) {
	fixture, store, extractions := microsoftHydrationFixture(t)
	c, r := fixture.connector, fixture.request
	first, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.Len(t, first.Objects, 1)
	original := first.Objects[0]
	require.True(t, ValidContentRef(original.ContentRef))
	require.EqualValues(t, 3, original.Size)
	require.Equal(t, 1, fixture.downloadCalls)
	require.Equal(t, 1, *extractions)
	text, err := c.Read(t.Context(), r, original)
	require.NoError(t, err)
	require.Equal(t, "abc", string(text))
	require.Equal(t, 1, fixture.downloadCalls, "publication reads the retained snapshot")
	c.Baseline = &first
	next, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, original.ContentRef, next.Objects[0].ContentRef)
	require.Equal(t, 1, fixture.downloadCalls)
	require.Equal(t, 1, *extractions)
	require.Equal(t, 1, store.saves, "unchanged normalized blobs are not uploaded again")
	file := fixture.items["file"]
	file.Name = "renamed.txt"
	file.ETag = "metadata-only"
	file.WebURL = "https://contoso.sharepoint.com/sites/team/renamed.txt"
	fixture.items[file.ID] = file
	c.Baseline = &next
	renamed, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	item := renamed.Objects[0]
	require.Equal(t, original.ID, item.ID)
	require.NotEqual(t, original.Revision, item.Revision)
	require.NotEqual(t, original.ContentRef, item.ContentRef)
	require.Equal(t, "renamed.txt", item.Filename)
	require.Contains(t, item.URL, "renamed.txt")
	require.Equal(t, 1, fixture.downloadCalls)
	require.Equal(t, 1, *extractions)
	text, err = c.Read(t.Context(), r, item)
	require.NoError(t, err)
	require.Equal(t, "abc", string(text))
}

func TestM365ChangedContentIsDownloadedAndExtractedAgain(t *testing.T) {
	fixture, _, extractions := microsoftHydrationFixture(t)
	first, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	fixture.connector.Baseline = &first
	fixture.contents = map[string]string{"file": "xyz"}
	file := fixture.items["file"]
	file.File.Hashes.QuickXorHash = microsoftQuickXor([]byte("xyz"))
	file.ETag = "changed"
	fixture.items[file.ID] = file
	next, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.Equal(t, 2, fixture.downloadCalls)
	require.Equal(t, 2, *extractions)
	text, err := fixture.connector.Read(t.Context(), fixture.request, next.Objects[0])
	require.NoError(t, err)
	require.Equal(t, "xyz", string(text))
}

func TestM365CheckpointResumesWithoutPublishedBaseline(t *testing.T) {
	fixture, store, extractions := microsoftHydrationFixture(t)
	cache := &FileAcquisitionCache{Directory: filepath.Join(t.TempDir(), "checkpoint")}
	fixture.connector.Cache = cache
	initial, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	resumed := fixture.connector.newAcquisition()
	resumed.ContentStore = store
	resumed.Cache = cache
	next, err := resumed.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.Equal(t, initial.Objects[0].ContentRef, next.Objects[0].ContentRef)
	require.Equal(t, 1, fixture.downloadCalls)
	require.Equal(t, 1, *extractions)
}

func TestM365RetainedTextNeverProvesCurrentAccess(t *testing.T) {
	fixture, store, _ := microsoftHydrationFixture(t)
	inventory, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	before := store.loads
	fixture.itemDenied = map[string]bool{"file": true}
	_, err = fixture.connector.Read(t.Context(), fixture.request, inventory.Objects[0])
	require.Error(t, err)
	require.Equal(t, before, store.loads, "denial must occur before normalized bytes are loaded")
	fixture.connector.Baseline = &inventory
	_, err = fixture.connector.Enumerate(t.Context(), fixture.request)
	require.Error(t, err)
	require.Equal(t, before, store.loads)
}

func TestM365CorruptBlobFailsClosedAndMissingBlobReacquires(t *testing.T) {
	fixture, store, extractions := microsoftHydrationFixture(t)
	initial, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	ref := initial.Objects[0].ContentRef
	store.data[ref] = []byte("corrupt")
	_, err = fixture.connector.Read(t.Context(), fixture.request, initial.Objects[0])
	require.Error(t, err)
	require.Equal(t, 1, fixture.downloadCalls, "corruption must not be silently accepted")
	delete(store.data, ref)
	fixture.connector.Baseline = &initial
	next, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.Equal(t, 2, fixture.downloadCalls)
	require.Equal(t, 2, *extractions)
	require.Equal(t, ref, next.Objects[0].ContentRef)
	require.Contains(t, store.data, ref, "a missing blob must be restored even if its digest is unchanged")
}

func TestM365PreviewsAreFreshAndNeverWriteDurableText(t *testing.T) {
	fixture, store, extractions := microsoftHydrationFixture(t)
	first, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	fixture.connector.Baseline = &first
	fixture.connector.Cache = &FileAcquisitionCache{Directory: filepath.Join(t.TempDir(), "preview")}
	beforeLoads, beforeSaves := store.loads, store.saves
	r := fixture.request
	r.Preview = true
	preview, err := fixture.connector.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.False(t, preview.Authoritative)
	require.False(t, preview.AdditiveOnly)
	require.Empty(t, preview.Objects[0].ContentRef)
	require.Equal(t, 2, fixture.downloadCalls)
	require.Equal(t, 2, *extractions)
	text, err := fixture.connector.Read(t.Context(), r, preview.Objects[0])
	require.NoError(t, err)
	require.Equal(t, "abc", string(text))
	text[0] = 'z'
	second, err := fixture.connector.Read(t.Context(), r, preview.Objects[0])
	require.NoError(t, err)
	require.Equal(t, "abc", string(second))
	require.Equal(t, beforeLoads, store.loads)
	require.Equal(t, beforeSaves, store.saves)
}

func TestM365AbsenceValidationDoesNotHydrateDocuments(t *testing.T) {
	fixture, store, extractions := microsoftHydrationFixture(t)
	require.NoError(t, fixture.connector.ValidateAbsentSources(t.Context(), fixture.request, []string{"m365://job/test/drive/drive/missing"}))
	require.Zero(t, fixture.downloadCalls)
	require.Zero(t, *extractions)
	require.Zero(t, store.loads)
	require.Zero(t, store.saves)
}

func TestM365ExtractorVersionChangeInvalidatesNormalizedText(t *testing.T) {
	fixture, _, extractions := microsoftHydrationFixture(t)
	first, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	fixture.connector.Baseline = &first
	fixture.connector.ExtractorVersion = "fixture-v2"
	next, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.Equal(t, 2, *extractions)
	require.Equal(t, 2, fixture.downloadCalls)
	require.NotEqual(t, first.Objects[0].Revision, next.Objects[0].Revision)
}

func TestM365RunnerReusesNormalizedContentAcrossSyncs(t *testing.T) {
	runner, fixture, _ := microsoftRunnerFixture(t)
	extractions := 0
	fixture.connector.ExtractorVersion = "fixture-v1"
	fixture.connector.Extractor = func(ctx context.Context, name, mime string, raw []byte) ([]byte, error) {
		extractions++
		return ExtractAttachmentText(ctx, name, mime, raw)
	}
	require.NoError(t, runner.Sync(t.Context()))
	require.NoError(t, runner.Sync(t.Context()))
	require.Equal(t, 1, fixture.downloadCalls)
	require.Equal(t, 1, extractions)
	file := fixture.items["file"]
	file.Name = "renamed.txt"
	fixture.items[file.ID] = file
	require.NoError(t, runner.Sync(t.Context()))
	require.Equal(t, 1, fixture.downloadCalls)
	require.Equal(t, 1, extractions)
	var state runState
	require.NoError(t, loadJSON(filepath.Join(runner.StateDir, testSourceID+".json"), &state, 256<<20))
	require.Equal(t, "renamed.txt", state.Published.Objects[0].Filename)
	require.True(t, ValidContentRef(state.Published.Objects[0].ContentRef))
}

func TestM365CachedCustomExtractorNeedsVersion(t *testing.T) {
	fixture, _, _ := microsoftHydrationFixture(t)
	fixture.connector.ExtractorVersion = ""
	require.ErrorIs(t, fixture.connector.Validate(t.Context(), fixture.request), ErrInvalidInput)
	fixture.request.Preview = true
	require.NoError(t, fixture.connector.Validate(t.Context(), fixture.request))
}

func TestM365MalformedHydrationCheckpointFailsClosed(t *testing.T) {
	fixture, _, _ := microsoftHydrationFixture(t)
	cache := &FileAcquisitionCache{Directory: t.TempDir()}
	fixture.connector.Cache = cache
	inventory, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	key := fixture.connector.microsoftContentKey(fixture.request, inventory.Objects[0])
	raw, _ := json.Marshal(hydrationCheckpoint{Version: 1, Selection: "wrong-selection", Items: inventory.Objects})
	require.NoError(t, cache.Save(t.Context(), key, raw))
	_, err = fixture.connector.Enumerate(t.Context(), fixture.request)
	require.ErrorIs(t, err, ErrInvalidInput)
	require.Equal(t, 1, fixture.downloadCalls)
}

func TestM365CachedReadRejectsMismatchedPinnedProvenance(t *testing.T) {
	fixture, _, _ := microsoftHydrationFixture(t)
	inventory, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	for _, mutate := range []func(*Item){
		func(item *Item) { item.Filename = "forged.txt" },
		func(item *Item) { item.Path = "forged/path.txt" },
		func(item *Item) { item.URL = "https://contoso.sharepoint.com/forged" },
		func(item *Item) { item.Size++ },
	} {
		item := inventory.Objects[0]
		mutate(&item)
		_, err = fixture.connector.Read(t.Context(), fixture.request, item)
		require.Error(t, err)
	}
	require.Equal(t, 1, fixture.downloadCalls)
}

func TestM365MetadataOnlyParentRenameReusesRetainedText(t *testing.T) {
	fixture, _, extractions := microsoftHydrationFixture(t)
	folder := microsoftFixture(t, `{"id":"folder","name":"Campaigns","folder":{},"parentReference":{"id":"root","driveId":"drive"}}`)
	fixture.items[folder.ID] = folder
	file := fixture.items["file"]
	file.Parent.ID = folder.ID
	fixture.items[file.ID] = file
	initial, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	fixture.connector.Baseline = &initial
	folder.Name = "Archive"
	fixture.items[folder.ID] = folder
	next, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.Equal(t, "Archive/report.txt", next.Objects[0].Path)
	require.Equal(t, initial.Objects[0].ID, next.Objects[0].ID)
	require.NotEqual(t, initial.Objects[0].Revision, next.Objects[0].Revision)
	require.Equal(t, 1, fixture.downloadCalls)
	require.Equal(t, 1, *extractions)
}

func TestM365CachedTextRetainsPinnedRevisionAcrossRemoteEdit(t *testing.T) {
	fixture, _, _ := microsoftHydrationFixture(t)
	initial, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	// The acquisition already captured a complete normalized snapshot. A remote
	// edit changes the next acquisition, not the bytes in this pinned one.
	fixture.contents = map[string]string{"file": "xyz"}
	file := fixture.items["file"]
	file.File.Hashes.QuickXorHash = microsoftQuickXor([]byte("xyz"))
	file.ETag = "changed"
	fixture.items[file.ID] = file
	text, err := fixture.connector.Read(t.Context(), fixture.request, initial.Objects[0])
	require.NoError(t, err)
	require.Equal(t, "abc", string(text))
	require.Equal(t, 1, fixture.downloadCalls)
}

func TestM365DirectNormalizationResume(t *testing.T) {
	fixture, _, extractions := microsoftHydrationFixture(t)
	c, r := fixture.connector, fixture.request
	c.ContentStore = nil
	c.MicrosoftDirectHydration = true
	c.Cache = &FileAcquisitionCache{Directory: t.TempDir()}
	first, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.Len(t, first.Objects, 1)
	require.NotNil(t, first.Coverage)
	resumed := c.newAcquisition()
	resumed.Cache = c.Cache
	next, err := resumed.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.Len(t, next.Objects, 1)
	item := next.Objects[0]
	require.Empty(t, item.ContentRef)
	require.EqualValues(t, 3, item.Size)
	require.Equal(t, 1, *extractions)
	data, err := resumed.Read(t.Context(), r, item)
	require.NoError(t, err)
	require.Equal(t, "abc", string(data))
	require.Equal(t, 2, *extractions)
	fixture.itemDenied = map[string]bool{"file": true}
	_, err = resumed.Read(t.Context(), r, item)
	require.Error(t, err)
}

func TestMicrosoftAcquisitionHandlesDownloadRevisionChange(t *testing.T) {
	for _, tc := range []struct {
		name          string
		direct        bool
		keepsChanging bool
		streams       bool
		partialRescan bool
	}{
		{name: "direct", direct: true},
		{name: "staged"},
		{name: "continual changes", direct: true, keepsChanging: true},
		{name: "streamed revision", streams: true},
		{name: "partial recovery", direct: true, partialRescan: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := microsoftChunkFixture(t, 3)
			c := f.connector
			c.MicrosoftDirectHydration = tc.direct
			if tc.streams {
				c.OnAcquired = func(context.Context, Inventory) error { return nil }
			}
			seen := map[string]int{}
			f.contents = map[string]string{}
			base := c.DownloadTransport
			c.DownloadTransport = microsoftTestTransport(func(req *http.Request) (*http.Response, error) {
				id := strings.TrimPrefix(req.URL.Path, "/download/")
				seen[id]++
				if seen[id] == 1 || tc.keepsChanging {
					payload := fmt.Sprintf("provider representation %d", seen[id])
					item := f.items[id]
					file := *item.File
					file.Hashes.QuickXorHash = microsoftQuickXor([]byte(payload))
					item.File = &file
					item.Size = int64(len(payload))
					item.ETag = payload
					f.items[id] = item
					f.contents[id] = payload
				}
				if tc.partialRescan {
					f.partial = true
				}
				return base.RoundTrip(req)
			})
			inv, err := c.Enumerate(t.Context(), f.request)
			if tc.keepsChanging || tc.streams {
				var changed *RevisionChangedError
				require.ErrorAs(t, err, &changed)
				require.Empty(t, inv.Objects)
				return
			}
			if tc.partialRescan {
				require.Error(t, err)
				require.False(t, inv.Authoritative)
				return
			}
			require.NoError(t, err)
			require.True(t, inv.Authoritative)
			require.Len(t, inv.Objects, 3)
			for _, item := range inv.Objects {
				id := configString(item.Metadata, "file_id")
				require.Equal(t, 2, seen[id])
				expected, err := microsoftContentRevision(f.items[id])
				require.NoError(t, err)
				require.Equal(t, expected, item.Metadata["content_revision"])
				data, err := c.Read(t.Context(), f.request, item)
				require.NoError(t, err)
				require.Equal(t, f.contents[id], string(data))
			}
		})
	}
}

func TestMicrosoftPDFOmissionAfterCachedAcquisition(t *testing.T) {
	requireDriveTextTools(t)
	for _, direct := range []bool{false, true} {
		t.Run(fmt.Sprintf("direct-%t", direct), func(t *testing.T) {
			fixture, _, extractions := microsoftHydrationFixture(t)
			pdf := pdfWithLastDrawing(t, "50 50 100 100 re f")
			item := fixture.items["file"]
			item.Name = "transfer.pdf"
			item.File.MIME = "application/pdf"
			item.Size = int64(len(pdf))
			item.File.Hashes.QuickXorHash = microsoftQuickXor(pdf)
			fixture.items["file"] = item
			fixture.contents = map[string]string{"file": string(pdf)}
			c := fixture.connector
			c.MicrosoftDirectHydration = direct
			if direct {
				c.ContentStore = nil
			}
			c.Cache = &FileAcquisitionCache{Directory: t.TempDir()}
			for i := 0; i < 2; i++ {
				inv, err := c.Enumerate(t.Context(), fixture.request)
				require.NoError(t, err)
				require.Len(t, inv.Objects, 1)
				require.Equal(t, []int{15}, inv.Objects[0].OmittedPDFPages)
				require.Empty(t, inv.Diagnostics)
				require.Empty(t, inv.Coverage.Entries)
			}
			require.Equal(t, 1, *extractions, "the second enumeration must use cached acquisition")
		})
	}
}
