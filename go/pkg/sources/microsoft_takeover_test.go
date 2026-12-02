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

func TestMicrosoftTakeoverInspectionRequiresCompleteFreshAuthority(t *testing.T) {
	for _, scenario := range []string{"success", "refresh-denied", "tenant", "root-denied", "file-denied", "partial", "limited", "preview", "retry"} {
		t.Run(scenario, func(t *testing.T) {
			f := newMicrosoftConnectorFixture(t)
			tenant := "tenant"
			originalSnapshot := f.connector.AccessTokenSnapshot
			f.connector.AccessTokenSnapshot = func(ctx context.Context) (TokenSnapshot, error) {
				refresh, _ := ctx.Value(microsoftAuditRefreshKey{}).(bool)
				require.True(t, refresh, "takeover proof requires fresh scope evidence")
				if scenario == "refresh-denied" {
					return TokenSnapshot{}, &ProviderHTTPError{Provider: ProviderMicrosoft365, Status: 401, Code: "reconnect_required"}
				}
				return originalSnapshot(ctx)
			}
			if scenario == "refresh-denied" {
				f.connector.HTTPClient.Transport = microsoftTestTransport(func(*http.Request) (*http.Response, error) {
					t.Fatal("denied refresh must stop before Graph inspection")
					return nil, context.Canceled
				})
			}
			switch scenario {
			case "tenant":
				tenant = "other"
			case "root-denied":
				f.rootDenied = true
			case "file-denied":
				f.itemDenied = map[string]bool{"file": true}
			case "partial":
				f.partial = true
			case "limited":
				f.request.Config = []byte(`{"resource":"drive","drive_id":"drive","folder_item_id":"root","max_objects":1}`)
			case "preview":
				f.request.Preview = true
			case "retry":
				f.request.RetrySourceKeys = []string{"file"}
			}
			proof, err := f.connector.InspectMicrosoftTakeover(t.Context(), f.request, tenant)
			if scenario != "success" {
				require.Error(t, err)
				require.Empty(t, proof.Inventory.Objects)
				return
			}
			require.NoError(t, err)
			require.True(t, proof.Inventory.Authoritative)
			require.Len(t, proof.Inventory.Objects, 1)
			require.Nil(t, proof.Inventory.MicrosoftGraph)
			require.Equal(t, "tenant", proof.TenantID)
			require.Equal(t, "user", proof.ObjectID)
			require.Equal(t, 1, f.tokenCalls, "one pinned credential generation for the whole preflight")
			require.Zero(t, f.downloadCalls)
		})
	}
}

func TestMicrosoftTakeoverExtractionTransferRequiresFreshRevisionAndAccess(t *testing.T) {
	for _, scenario := range []string{"success", "file-denied", "root-denied", "download-denied", "changed-content", "corrupt", "missing"} {
		t.Run(scenario, func(t *testing.T) {
			f, oldStore, extractions := microsoftHydrationFixture(t)
			c, r := f.connector, f.request
			first, err := c.Enumerate(t.Context(), r)
			require.NoError(t, err)
			previous := first.Objects[0]
			baselineDownloads := f.downloadCalls
			current := previous
			destination := &microsoftTestContentStore{data: map[string][]byte{}}
			c.ContentStore = destination
			// Replace the interactively pinned account while retaining tenant/source IDs.
			originalToken := c.AccessTokenSnapshot
			c.MicrosoftObjectID = "replacement-user"
			c.AccessTokenSnapshot = func(ctx context.Context) (TokenSnapshot, error) {
				token, err := originalToken(ctx)
				token.ObjectID = "replacement-user"
				return token, err
			}
			switch scenario {
			case "download-denied":
				original := c.HTTPClient.Transport
				c.HTTPClient.Transport = microsoftTestTransport(func(req *http.Request) (*http.Response, error) {
					if strings.HasSuffix(req.URL.Path, "/content") {
						return &http.Response{StatusCode: 403, Header: make(http.Header), Body: http.NoBody}, nil
					}
					return original.RoundTrip(req)
				})
			case "file-denied":
				f.itemDenied = map[string]bool{"file": true}
			case "root-denied":
				f.rootDenied = true
			case "changed-content":
				current.Metadata = cloneSourceMetadata(current.Metadata)
				current.Metadata["content_revision"] = "different"
			case "corrupt":
				oldStore.data[previous.ContentRef] = []byte("damaged")
			case "missing":
				delete(oldStore.data, previous.ContentRef)
			}
			beforeLoads := oldStore.loads
			item, found, err := c.ReuseMicrosoftExtraction(t.Context(), r, current, previous, oldStore)
			if scenario == "success" {
				require.NoError(t, err)
				require.True(t, found)
				require.NotEmpty(t, destination.data[item.ContentRef])
				require.Equal(t, 1, destination.saves)
				text, err := c.Read(t.Context(), r, item)
				require.NoError(t, err)
				require.Equal(t, "abc", string(text))
			} else {
				require.False(t, found)
				require.Empty(t, destination.data)
				if scenario == "missing" || scenario == "changed-content" {
					require.NoError(t, err)
				} else {
					require.Error(t, err)
				}
			}
			if scenario == "file-denied" || scenario == "root-denied" || scenario == "download-denied" || scenario == "changed-content" {
				require.Equal(t, beforeLoads, oldStore.loads, "check current authority before reading old private bytes")
			}
			require.Equal(t, baselineDownloads, f.downloadCalls)
			require.Equal(t, 1, *extractions)
		})
	}
}

func TestMicrosoftHydrationUsesTrustedTransferOnlyForMatchingItems(t *testing.T) {
	f, oldStore, _ := microsoftHydrationFixture(t)
	c, r := f.connector, f.request
	first, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	previous := first.Objects[0]
	c.Baseline = &first
	c.ContentStore = &microsoftTestContentStore{data: map[string][]byte{}}
	calls := 0
	c.MicrosoftExtractionReuse = func(ctx context.Context, request Request, item Item) (Item, bool, error) {
		calls++
		return c.ReuseMicrosoftExtraction(ctx, request, item, previous, oldStore)
	}
	next, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	require.Equal(t, 1, f.downloadCalls)
	require.Len(t, next.Objects, 1)
	c.MicrosoftExtractionReuse = func(context.Context, Request, Item) (Item, bool, error) {
		wrong := previous
		wrong.ID = "different"
		return wrong, true, nil
	}
	current := previous
	current.ContentRef = ""
	c.ContentStore = &microsoftTestContentStore{data: map[string][]byte{}}
	config, err := decodeSourceConfig[CollaborationConfig](r.Config)
	require.NoError(t, err)
	_, err = c.microsoftHydrateItem(t.Context(), r, config, current, nil)
	require.ErrorIs(t, err, ErrInvalidInput)
}

func TestMicrosoftTransferHookSkipsPartialAndPreviewAcquisitions(t *testing.T) {
	for _, mode := range []string{"preview", "retry", "limited"} {
		t.Run(mode, func(t *testing.T) {
			f, _, _ := microsoftHydrationFixture(t)
			c, r := f.connector, f.request
			inventory, err := c.microsoftInventory(t.Context(), r, mustMicrosoftTakeoverConfig(t, r))
			require.NoError(t, err)
			config := mustMicrosoftTakeoverConfig(t, r)
			switch mode {
			case "preview":
				r.Preview = true
			case "retry":
				r.RetrySourceKeys = []string{"file"}
			case "limited":
				config.MaxObjects = 1
			}
			calls := 0
			c.MicrosoftExtractionReuse = func(context.Context, Request, Item) (Item, bool, error) {
				calls++
				return Item{}, false, ErrInvalidInput
			}
			_, err = c.microsoftHydrateItem(t.Context(), r, config, inventory.Objects[0], nil)
			require.NoError(t, err)
			require.Zero(t, calls)
		})
	}
}
func mustMicrosoftTakeoverConfig(t *testing.T, r Request) CollaborationConfig {
	t.Helper()
	config, err := decodeSourceConfig[CollaborationConfig](r.Config)
	require.NoError(t, err)
	return config
}
