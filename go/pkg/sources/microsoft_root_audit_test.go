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
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestM365RootAuditHasConstantCostAndDoesNotAuthorizeFiles(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	connector := fixture.connector
	originalSnapshot := connector.AccessTokenSnapshot
	connector.AccessTokenSnapshot = func(ctx context.Context) (TokenSnapshot, error) {
		refresh, _ := ctx.Value(microsoftAuditRefreshKey{}).(bool)
		require.True(t, refresh, "root audit requires fresh scope evidence")
		return originalSnapshot(ctx)
	}
	var paths []string
	original := connector.HTTPClient.Transport
	connector.HTTPClient.Transport = microsoftTestTransport(func(request *http.Request) (*http.Response, error) {
		paths = append(paths, request.URL.Path)
		return original.RoundTrip(request)
	})
	fixture.itemDenied = map[string]bool{"file": true}
	require.NoError(t, connector.AuthorizeMicrosoftRoot(t.Context(), fixture.request))
	require.Equal(t, []string{"/v1.0/drives/drive/items/root", "/v1.0/drives/drive/items/root/children"}, paths)
	item := Item{ID: "m365://job/test/drive/drive/file", SourceKind: ProviderMicrosoft365, Metadata: map[string]any{"file_id": "file", "drive_id": "drive"}}
	require.Error(t, connector.AuthorizeInventory(t.Context(), fixture.request, Inventory{Objects: []Item{item}}), "root proof must not replace full per-item authority")
	require.Contains(t, paths, "/v1.0/drives/drive/items/file")
}

func TestM365RootAuditFailsClosedForMissingAuthorityOrRoot(t *testing.T) {
	for _, scenario := range []string{"denied", "missing-scope", "credential-unavailable", "other-provider", "invalid-selection"} {
		t.Run(scenario, func(t *testing.T) {
			fixture := newMicrosoftConnectorFixture(t)
			switch scenario {
			case "denied":
				fixture.rootDenied = true
			case "missing-scope":
				fixture.connector.AccessTokenSnapshot = func(context.Context) (TokenSnapshot, error) { return TokenSnapshot{}, nil }
			case "credential-unavailable":
				fixture.connector.AccessTokenSnapshot = func(ctx context.Context) (TokenSnapshot, error) { return TokenSnapshot{}, context.DeadlineExceeded }
			case "other-provider":
				fixture.connector.ProviderName = ProviderSlack
			case "invalid-selection":
				fixture.request.Config = []byte(`{"drive_id":"drive"}`)
			}
			require.Error(t, fixture.connector.AuthorizeMicrosoftRoot(t.Context(), fixture.request))
		})
	}
}

func TestM365OneDriveRootAuditProvesOwnDriveWithoutSiteDiscovery(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	previous := fixture.connector.AccessTokenSnapshot
	fixture.connector.AccessTokenSnapshot = func(ctx context.Context) (TokenSnapshot, error) {
		snapshot, err := previous(ctx)
		snapshot.GrantedScopes = []string{"Files.Read"}
		return snapshot, err
	}
	fixture.request.Config = []byte(`{"drive_id":"drive","folder_item_id":"root"}`)
	paths := []string{}
	original := fixture.connector.HTTPClient.Transport
	fixture.connector.HTTPClient.Transport = microsoftTestTransport(func(request *http.Request) (*http.Response, error) {
		require.False(t, strings.Contains(request.URL.Path, "/sites/"))
		paths = append(paths, request.URL.Path)
		return original.RoundTrip(request)
	})
	require.NoError(t, fixture.connector.AuthorizeMicrosoftRoot(t.Context(), fixture.request))
	require.Len(t, paths, 3)
	require.Equal(t, "/v1.0/me/drive", paths[0])
	fixture.ownDrive = "different"
	require.Error(t, fixture.connector.AuthorizeMicrosoftRoot(t.Context(), fixture.request))
}
