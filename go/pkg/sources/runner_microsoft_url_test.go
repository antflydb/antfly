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
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMicrosoftRunnerURLPinsBeforePublicationAndRejectsRetarget(t *testing.T) {
	runner, fixture, backend := microsoftRunnerFixture(t)
	runner.Profile.Sources[0].URL = "https://contoso.sharepoint.com/sites/team/Documents?e=private"
	runner.Profile.Sources[0].Config = json.RawMessage(`{"suffixes":[".txt"]}`)
	original := cloneProfile(runner.Profile)
	pinPath := filepath.Join(runner.StateDir, testSourceID+".microsoft-url.json")
	transport := fixture.connector.HTTPClient.Transport
	resolvedID := "root"
	resolutions := 0
	fixture.connector.HTTPClient = &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/v1.0/sites/contoso.sharepoint.com:/sites/team/Documents":
			return microsoftTestResponse(404, `{}`), nil
		case "/v1.0/sites/contoso.sharepoint.com:/sites/team":
			return microsoftTestResponse(200, `{"id":"contoso.sharepoint.com,site,web","webUrl":"https://contoso.sharepoint.com/sites/team","displayName":"Team"}`), nil
		case "/v1.0/sites/contoso.sharepoint.com,site,web/drives":
			return microsoftTestResponse(200, `{"value":[{"id":"drive","name":"Documents","webUrl":"https://contoso.sharepoint.com/sites/team/Documents","driveType":"documentLibrary"}]}`), nil
		case "/v1.0/drives/drive/root":
			resolutions++
			return microsoftTestResponse(200, `{"id":"`+resolvedID+`","name":"Documents","webUrl":"https://contoso.sharepoint.com/sites/team/Documents","folder":{}}`), nil
		case "/v1.0/drives/drive/items/replacement":
			return microsoftTestResponse(200, `{"id":"replacement","name":"Documents","folder":{}}`), nil
		case "/v1.0/drives/drive/items/replacement/children":
			return microsoftTestResponse(200, `{"value":[]}`), nil
		}
		// Acquisition must not begin before the durable pin exists. Selection
		// itself performs root checks before the pin, so distinguish delta.
		if strings.Contains(r.URL.Path, "/delta") {
			_, err := os.Stat(pinPath)
			require.NoError(t, err)
		}
		return transport.RoundTrip(r)
	})}
	require.NoError(t, runner.Sync(t.Context()))
	first := microsoftRunnerBinding(t, runner)
	require.Equal(t, "searchable", first.Status)
	raw, err := os.ReadFile(pinPath)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "private")
	require.NotContains(t, string(raw), "snapshot-")
	info, err := os.Stat(pinPath)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), info.Mode().Perm())
	var resolved CollaborationConfig
	require.NoError(t, json.Unmarshal(runner.Profile.Sources[0].Config, &resolved))
	require.Equal(t, []string{".txt"}, resolved.Suffixes)
	require.Equal(t, "root", resolved.FolderItemID)
	// A new runner rereads the user's original URL-only profile and durable pin.
	runner.Profile = cloneProfile(original)
	require.NoError(t, runner.Sync(t.Context()))
	require.Equal(t, 2, resolutions)
	accepted := microsoftRunnerBinding(t, runner)
	fixture.items["replacement"] = microsoftFixture(t, `{"id":"replacement","name":"Documents","folder":{}}`)
	resolvedID = "replacement"
	runner.Profile = cloneProfile(original)
	err = runner.Sync(t.Context())
	require.ErrorContains(t, err, "different content")
	require.Equal(t, accepted, microsoftRunnerBinding(t, runner), "retarget must not mutate or extend the accepted catalog")
	runner.Restart = true
	require.ErrorContains(t, runner.Sync(t.Context()), "different content", "restart must not discard URL identity")
	runner.Restart = false
	unchanged, err := os.ReadFile(pinPath)
	require.NoError(t, err)
	require.Equal(t, raw, unchanged)
	backend.mu.Lock()
	require.Len(t, backend.records, 1)
	require.Zero(t, backend.deletes)
	backend.mu.Unlock()
	// Losing access to the original pinned root during path resolution must
	// withdraw the old lease from both copies of the catalog.
	resolvedID = "root"
	fixture.rootDenied = true
	runner.Profile = cloneProfile(original)
	require.Error(t, runner.Sync(t.Context()))
	require.Equal(t, "stale", microsoftRunnerBinding(t, runner).Status)
	require.Equal(t, "stale", microsoftRemoteCatalog(t, backend).Source.Status)
	fixture.rootDenied = false
	// The account and URL are checked before any more provider resolution.
	count := resolutions
	fixture.connector.MicrosoftObjectID = "another-user"
	runner.Profile = cloneProfile(original)
	require.ErrorContains(t, runner.Sync(t.Context()), "account changed")
	require.Equal(t, count, resolutions)
	fixture.connector.MicrosoftObjectID = "user"
	runner.Profile = cloneProfile(original)
	runner.Profile.Sources[0].URL = "https://contoso.sharepoint.com/sites/other/Documents"
	require.ErrorContains(t, runner.Sync(t.Context()), "different selection")
	require.Equal(t, count, resolutions)
	runner.Profile = cloneProfile(original)
	runner.Profile.Sources[0].URL = ""
	require.ErrorContains(t, runner.Sync(t.Context()), "pinned Microsoft URL")
}

func TestMicrosoftRunnerURLRejectsInvalidInputsWithoutPublication(t *testing.T) {
	for _, scenario := range []string{"unsafe-url", "non-microsoft", "corrupt-pin", "removed-url", "pin-destination"} {
		t.Run(scenario, func(t *testing.T) {
			runner, _, backend := microsoftRunnerFixture(t)
			runner.Profile.Sources[0].URL = "https://contoso.sharepoint.com/sites/team/Documents"
			runner.Profile.Sources[0].Config = json.RawMessage(`{}`)
			switch scenario {
			case "unsafe-url":
				runner.Profile.Sources[0].URL = "https://evil.example/secret"
			case "non-microsoft":
				runner.Profile.Connections["docs"] = Connection{Provider: ProviderLocal}
			case "corrupt-pin":
				require.NoError(t, os.MkdirAll(runner.StateDir, 0700))
				require.NoError(t, os.WriteFile(filepath.Join(runner.StateDir, testSourceID+".microsoft-url.json"), []byte(`{"Version":`), 0600))
			case "removed-url":
				runner.Profile.Sources[0].URL = ""
				require.NoError(t, writeJSON(filepath.Join(runner.StateDir, testSourceID+".microsoft-url.json"), microsoftURLPin{Version: 1}, 64<<10))
			case "pin-destination":
				require.NoError(t, writeJSON(filepath.Join(runner.StateDir, testSourceID+".microsoft-url.json"), microsoftURLPin{Version: 1, SourceID: testSourceID, Endpoint: "https://another.example"}, 64<<10))
			}
			runner.Factory = func(context.Context, Connection) (Connector, error) {
				t.Fatal("invalid pin reached provider")
				return nil, nil
			}
			require.Error(t, runner.Sync(t.Context()))
			backend.mu.Lock()
			defer backend.mu.Unlock()
			require.Empty(t, backend.records)
			require.Empty(t, backend.catalogRecords)
		})
	}
}
