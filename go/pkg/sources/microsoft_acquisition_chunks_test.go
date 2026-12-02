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
	"testing"

	"github.com/stretchr/testify/require"
)

func microsoftChunkFixture(t *testing.T, count int) (*microsoftConnectorFixture, *microsoftTestContentStore) {
	t.Helper()
	f, store, _ := microsoftHydrationFixture(t)
	template := f.items["file"]
	delete(f.items, "file")
	for i := range count {
		item := template
		item.ID = fmt.Sprintf("file-%03d", i)
		item.Name = item.ID + ".txt"
		item.WebURL = "https://contoso.sharepoint.com/sites/team/Documents/" + item.Name
		f.items[item.ID] = item
	}
	return f, store
}
func TestMicrosoftAcquisitionChunksArriveBeforeCompleteHydration(t *testing.T) {
	f, store := microsoftChunkFixture(t, 65)
	var sizes []int
	var revision string
	f.connector.OnAcquired = func(ctx context.Context, batch Inventory) error {
		require.False(t, batch.Authoritative)
		require.True(t, batch.AdditiveOnly)
		require.Nil(t, batch.Coverage)
		if revision == "" {
			revision = batch.SourceRevision
		}
		require.NotEmpty(t, revision)
		require.Equal(t, revision, batch.SourceRevision)
		sizes = append(sizes, len(batch.Objects))
		if len(sizes) == 1 {
			require.Less(t, f.downloadCalls, 65, "first durable chunk must precede remaining downloads")
		}
		for _, item := range batch.Objects {
			require.True(t, ValidContentRef(item.ContentRef))
			_, found := store.data[item.ContentRef]
			require.True(t, found, "content must be durable before the sink runs")
		}
		batch.Objects[0].Metadata["file_id"] = "sink-mutated"
		batch.Objects[0].ID = "sink-mutated"
		return nil
	}
	complete, err := f.connector.Enumerate(t.Context(), f.request)
	require.NoError(t, err)
	require.Equal(t, []int{32, 32, 1}, sizes)
	require.True(t, complete.Authoritative)
	require.Len(t, complete.Objects, 65)
	require.NotEqual(t, "sink-mutated", complete.Objects[0].ID)
	require.NotEqual(t, "sink-mutated", configString(complete.Objects[0].Metadata, "file_id"))
}
func TestMicrosoftAcquisitionSinkFailureStopsFurtherDownloads(t *testing.T) {
	f, _ := microsoftChunkFixture(t, 65)
	failed := errors.New("checkpoint unavailable")
	f.connector.OnAcquired = func(context.Context, Inventory) error { return failed }
	_, err := f.connector.Enumerate(t.Context(), f.request)
	require.ErrorIs(t, err, failed)
	require.Equal(t, 32, f.downloadCalls)
}
func TestMicrosoftAcquisitionChunksExcludePreviewsCapsAndSubsetRetries(t *testing.T) {
	for _, mode := range []string{"preview", "cap", "retry"} {
		t.Run(mode, func(t *testing.T) {
			f, _ := microsoftChunkFixture(t, 2)
			calls := 0
			f.connector.OnAcquired = func(context.Context, Inventory) error { calls++; return nil }
			r := f.request
			switch mode {
			case "preview":
				r.Preview = true
			case "cap":
				var config map[string]any
				require.NoError(t, json.Unmarshal(r.Config, &config))
				config["max_objects"] = 1
				r.Config, _ = json.Marshal(config)
			case "retry":
				r.RetrySourceKeys = []string{microsoftRecordID(r, CollaborationConfig{DriveID: "drive"}, "file-000")}
			}
			inventory, err := f.connector.Enumerate(t.Context(), r)
			require.NoError(t, err)
			require.NotEmpty(t, inventory.Objects)
			require.Zero(t, calls)
		})
	}
}

func TestMicrosoftAcquisitionChunksBoundExpandedNormalizedText(t *testing.T) {
	f, _ := microsoftChunkFixture(t, 3)
	text := make([]byte, 4<<20)
	for i := range text {
		text[i] = 'x'
	}
	f.connector.Extractor = func(context.Context, string, string, []byte) ([]byte, error) { return text, nil }
	var counts []int
	f.connector.OnAcquired = func(_ context.Context, batch Inventory) error {
		var size int64
		for _, item := range batch.Objects {
			size += item.Size
		}
		require.LessOrEqual(t, size, int64(8<<20))
		counts = append(counts, len(batch.Objects))
		return nil
	}
	_, err := f.connector.Enumerate(t.Context(), f.request)
	require.NoError(t, err)
	require.Equal(t, []int{2, 1}, counts)
}
