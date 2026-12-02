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
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMicrosoftNewestFirstInventoryAndHydration(t *testing.T) {
	f, _, _ := microsoftHydrationFixture(t)
	template := f.items["file"]
	delete(f.items, "file")
	dates := map[string]string{"z-new": "2026-11-30T10:00:00Z", "a-equal": "2025-01-01T01:00:00+01:00", "b-equal": "2025-01-01T00:00:00Z", "a-old": "2024-01-01T00:00:00Z", "c-missing": "", "d-invalid": "not-a-date"}
	for id, date := range dates {
		file := template
		file.ID = id
		file.Name = id + ".txt"
		file.WebURL = "https://contoso.sharepoint.com/sites/team/Documents/" + file.Name
		file.LastModifiedDateTime = date
		f.items[id] = file
	}
	var downloads []string
	transport := f.connector.DownloadTransport
	f.connector.DownloadTransport = microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
		downloads = append(downloads, strings.TrimPrefix(r.URL.Path, "/download/"))
		return transport.RoundTrip(r)
	})
	inventory, err := f.connector.Enumerate(t.Context(), f.request)
	require.NoError(t, err)
	want := []string{"z-new", "a-equal", "b-equal", "a-old", "c-missing", "d-invalid"}
	require.Equal(t, want, downloads)
	for i, item := range inventory.Objects {
		require.Equal(t, want[i], configString(item.Metadata, "file_id"))
		require.Equal(t, i+1, item.ObjectIndex)
	}
	require.True(t, inventory.Authoritative)
	require.Equal(t, "2025-01-01T00:00:00Z", configString(inventory.Objects[1].Metadata, "modified_at"))
	require.Empty(t, configString(inventory.Objects[5].Metadata, "modified_at"))
	limited, err := f.connector.microsoftInventory(t.Context(), f.request, CollaborationConfig{DriveID: "drive", FolderItemID: "root", SiteID: "contoso.sharepoint.com,site,web", MaxObjects: 2})
	require.NoError(t, err)
	require.Len(t, limited.Objects, 2)
	require.Equal(t, "z-new", configString(limited.Objects[0].Metadata, "file_id"))
	require.Equal(t, "a-equal", configString(limited.Objects[1].Metadata, "file_id"))
	require.False(t, limited.Authoritative)
}

func TestMicrosoftModifiedTimeIsProvenanceNotContentIdentity(t *testing.T) {
	f := newMicrosoftConnectorFixture(t)
	config := CollaborationConfig{DriveID: "drive", FolderItemID: "root"}
	file := f.items["file"]
	file.LastModifiedDateTime = "2026-11-30T10:00:00Z"
	before, err := f.connector.microsoftSourceItem(f.request, config, file, "report.txt")
	require.NoError(t, err)
	file.LastModifiedDateTime = "2026-11-30T11:00:00+01:00"
	equivalent, err := f.connector.microsoftSourceItem(f.request, config, file, "report.txt")
	require.NoError(t, err)
	require.Equal(t, before.Revision, equivalent.Revision)
	file.LastModifiedDateTime = "2026-11-30T12:00:00Z"
	after, err := f.connector.microsoftSourceItem(f.request, config, file, "report.txt")
	require.NoError(t, err)
	require.Equal(t, before.ID, after.ID)
	require.NotEqual(t, before.Revision, after.Revision)
	require.True(t, microsoftSameContent(before, after), "time-only changes can reuse freshly reauthorized normalized text")
}

func TestMicrosoftPreviewRequestsModificationTimeForRevisionPin(t *testing.T) {
	f := newMicrosoftConnectorFixture(t)
	file := f.items["file"]
	file.LastModifiedDateTime = "2026-11-30T10:00:00Z"
	f.items["file"] = file
	transport := f.connector.HTTPClient.Transport
	checked := false
	f.connector.HTTPClient.Transport = microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Get("$top") == "100" && strings.HasSuffix(r.URL.Path, "/children") {
			require.Contains(t, r.URL.Query().Get("$select"), "lastModifiedDateTime")
			checked = true
		}
		return transport.RoundTrip(r)
	})
	r := f.request
	r.Preview = true
	inventory, err := f.connector.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.True(t, checked)
	require.Len(t, inventory.Objects, 1)
	require.Equal(t, "2026-11-30T10:00:00Z", configString(inventory.Objects[0].Metadata, "modified_at"))
}
