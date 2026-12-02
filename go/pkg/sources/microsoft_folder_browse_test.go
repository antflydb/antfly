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
	"github.com/stretchr/testify/require"
	"net/http"
	"testing"
)

func TestMicrosoftFolderBrowseValidatesParentAndContinuation(t *testing.T) {
	for _, scenario := range []string{"success", "next", "foreign-parent", "foreign-drive", "foreign-host", "outside-path", "foreign-next", "duplicate", "denied"} {
		t.Run(scenario, func(t *testing.T) {
			c := newMicrosoftConnectorFixture(t).connector
			calls := 0
			c.HTTPClient = &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				require.Equal(t, "graph.microsoft.com", r.URL.Hostname())
				if r.URL.Path == "/v1.0/drives/drive/items/root" {
					return microsoftTestResponse(200, `{"id":"root","name":"Documents","folder":{},"webUrl":"https://contoso.sharepoint.com/sites/team/Documents"}`), nil
				}
				require.Equal(t, "/v1.0/drives/drive/items/root/children", r.URL.Path)
				require.Equal(t, "100", r.URL.Query().Get("$top"))
				parent, drive, web := "root", "drive", "https://contoso.sharepoint.com/sites/team/Documents/Reports"
				switch scenario {
				case "foreign-parent":
					parent = "other"
				case "foreign-drive":
					drive = "other"
				case "foreign-host":
					web = "https://evil.example/Reports"
				case "outside-path":
					web = "https://contoso.sharepoint.com/sites/other/Reports"
				case "denied":
					return microsoftTestResponse(403, `{}`), nil
				}
				child := `{"id":"child","name":"Reports","folder":{},"parentReference":{"id":"` + parent + `","driveId":"` + drive + `"},"webUrl":"` + web + `"}`
				switch scenario {
				case "next":
					return microsoftTestResponse(200, `{"value":[`+child+`],"@odata.nextLink":"https://graph.microsoft.com/v1.0/drives/drive/items/root/children?$skiptoken=next"}`), nil
				case "foreign-next":
					return microsoftTestResponse(200, `{"value":[`+child+`],"@odata.nextLink":"https://evil.example/private"}`), nil
				case "duplicate":
					return microsoftTestResponse(200, `{"value":[`+child+`,`+child+`]}`), nil
				}
				return microsoftTestResponse(200, `{"value":[`+child+`,{"id":"file","file":{}}]}`), nil
			})}
			result, err := c.BrowseMicrosoftFolders(t.Context(), CollaborationConfig{DriveID: "drive", FolderItemID: "root", SiteID: "site"}, "")
			require.Equal(t, 2, calls)
			if scenario != "success" && scenario != "next" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Len(t, result.Folders, 1)
			require.Equal(t, "child", result.Folders[0].Config.FolderItemID)
			require.Equal(t, "Reports", result.Folders[0].Name)
			require.Equal(t, "root", result.Folder.Config.FolderItemID)
			require.Equal(t, "drive", result.Folder.Config.Resource)
			if scenario == "next" {
				require.Equal(t, "next", result.NextCursor)
			}
		})
	}
}

func TestMicrosoftFolderBrowseFilesReadPinsOwnDriveAndEscapesPaging(t *testing.T) {
	for _, own := range []bool{true, false} {
		t.Run(map[bool]string{true: "own", false: "other"}[own], func(t *testing.T) {
			c := newMicrosoftConnectorFixture(t).connector
			original := c.AccessTokenSnapshot
			c.AccessTokenSnapshot = func(ctx context.Context) (TokenSnapshot, error) {
				snapshot, err := original(ctx)
				snapshot.GrantedScopes = []string{"Files.Read"}
				return snapshot, err
			}
			calls := 0
			c.HTTPClient = &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				require.Equal(t, http.MethodGet, r.Method)
				require.Equal(t, "graph.microsoft.com", r.URL.Hostname())
				switch r.URL.Path {
				case "/v1.0/me/drive":
					if !own {
						return microsoftTestResponse(200, `{"id":"other","driveType":"business"}`), nil
					}
					return microsoftTestResponse(200, `{"id":"b!drive","driveType":"business"}`), nil
				case "/v1.0/drives/b!drive/items/root":
					require.True(t, own)
					return microsoftTestResponse(200, `{"id":"root","name":"Documents","folder":{},"webUrl":"https://contoso-my.sharepoint.com/personal/alice/Documents"}`), nil
				case "/v1.0/drives/b!drive/items/root/children":
					require.Equal(t, "opaque&token=", r.URL.Query().Get("$skipToken"))
					require.Empty(t, r.URL.Query().Get("token"))
					return microsoftTestResponse(200, `{"value":[],"@odata.nextLink":"https://graph.microsoft.com/v1.0/drives/b!drive/items/root/children?$skiptoken=next"}`), nil
				default:
					t.Fatalf("unexpected request %s", r.URL.Path)
					return nil, nil
				}
			})}
			result, err := c.BrowseMicrosoftFolders(t.Context(), CollaborationConfig{DriveID: "b!drive", FolderItemID: "root"}, "opaque&token=")
			if !own {
				require.Error(t, err)
				require.Equal(t, 1, calls)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 3, calls)
			require.Empty(t, result.Folders)
			require.Equal(t, "next", result.NextCursor)
			require.Equal(t, "root", result.Folder.Config.FolderItemID)
			require.Equal(t, "drive", result.Folder.Config.Resource)
		})
	}
}
