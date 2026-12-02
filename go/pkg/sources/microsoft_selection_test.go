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
	"strings"
	"testing"
)

func TestMicrosoftSourceURLFormsAndUnsafeInputs(t *testing.T) {
	for _, raw := range []string{"https://contoso.sharepoint.com/sites/team/Shared%20Documents/Folder", "https://contoso.sharepoint.com/:f:/r/sites/team/Shared%20Documents/Folder?web=1&e=secret", "https://contoso.sharepoint.com/sites/team/Forms/AllItems.aspx?id=%2Fsites%2Fteam%2FShared%20Documents%2FFolder"} {
		target, err := ParseMicrosoftSourceURL(raw)
		require.NoError(t, err)
		require.Equal(t, MicrosoftBrowserTarget{Host: "contoso.sharepoint.com", Path: "/sites/team/Shared Documents/Folder"}, target)
	}
	for _, raw := range []string{"http://contoso.sharepoint.com/sites/team", "https://contoso.sharepoint.com.evil.example/sites/team", "https://user@contoso.sharepoint.com/sites/team", "https://contoso.sharepoint.com:444/sites/team", "https://contoso.sharepoint.com/sites/team/../other", "https://contoso.sharepoint.com/sites/team/%2e%2e/other", "https://contoso.sharepoint.com/sites/team/%252e%252e/other", "https://contoso.sharepoint.com/sites/team/%00", "https://contoso.sharepoint.com/sites/team//other", "https://contoso.sharepoint.com/:f:/s/team/opaque", "https://contoso.sharepoint.com/Forms/AllItems.aspx?id=//evil.example/path", "https://contoso.sharepoint.com/Forms/AllItems.aspx?id=/one&id=/two", "https://contoso.sharepoint.com/Forms/AllItems.aspx", "https://contoso.sharepoint.com/Forms/AllItems.aspx?id=%ZZ"} {
		_, err := ParseMicrosoftSourceURL(raw)
		require.Error(t, err, raw)
	}
}
func TestMicrosoftURLResolutionPinsCurrentFolder(t *testing.T) {
	for _, scenario := range []string{"folder", "site", "foreign-continuation", "changed-folder", "file", "duplicate-library", "denied"} {
		t.Run(scenario, func(t *testing.T) {
			connector := newMicrosoftConnectorFixture(t).connector
			raw := "https://contoso.sharepoint.com/sites/team/Shared%20Documents/Folder?e=private"
			if scenario == "site" {
				raw = "https://contoso.sharepoint.com/sites/team"
			}
			connector.HTTPClient = &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
				require.Equal(t, "graph.microsoft.com", r.URL.Hostname())
				require.NotContains(t, r.URL.String(), "private")
				require.NotEmpty(t, r.Header.Get("Authorization"))
				switch r.URL.Path {
				case "/v1.0/sites/contoso.sharepoint.com:/sites/team/Shared Documents/Folder", "/v1.0/sites/contoso.sharepoint.com:/sites/team/Shared Documents":
					return microsoftTestResponse(404, `{}`), nil
				case "/v1.0/sites/contoso.sharepoint.com:/sites/team":
					return microsoftTestResponse(200, `{"id":"site","webUrl":"https://contoso.sharepoint.com/sites/team","displayName":"Team"}`), nil
				case "/v1.0/sites/site/drives":
					library := `{"id":"drive","name":"Documents","webUrl":"https://contoso.sharepoint.com/sites/team/Shared%20Documents","driveType":"documentLibrary"}`
					body := `{"value":[` + library + `]}`
					if scenario == "duplicate-library" {
						body = `{"value":[` + library + `,` + library + `]}`
					}
					if scenario == "foreign-continuation" {
						body = `{"value":[` + library + `],"@odata.nextLink":"https://evil.example/v1.0/drives"}`
					}
					return microsoftTestResponse(200, body), nil
				case "/v1.0/drives/drive/root:/Folder":
					body := `{"id":"folder","name":"Folder","webUrl":"https://contoso.sharepoint.com/sites/team/Shared%20Documents/Folder","folder":{}}`
					if scenario == "changed-folder" {
						body = strings.ReplaceAll(body, "Documents/Folder", "Documents/Different")
					}
					if scenario == "file" {
						body = strings.ReplaceAll(body, `"folder":{}`, `"file":{"mimeType":"text/plain"}`)
					}
					return microsoftTestResponse(200, body), nil
				case "/v1.0/drives/drive/items/folder":
					return microsoftTestResponse(200, `{"id":"folder","name":"Folder","folder":{}}`), nil
				case "/v1.0/drives/drive/items/folder/children":
					if scenario == "denied" {
						return microsoftTestResponse(403, `{}`), nil
					}
					return microsoftTestResponse(200, `{"value":[]}`), nil
				default:
					t.Fatalf("unexpected resolution request %s", r.URL.Path)
					return nil, nil
				}
			})}
			selection, err := connector.ResolveMicrosoftURL(t.Context(), raw)
			if scenario != "folder" && scenario != "site" {
				require.Error(t, err)
				require.Empty(t, selection.Config.DriveID)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "site", selection.Config.SiteID)
			if scenario == "site" {
				require.True(t, selection.NeedsLibrary)
				require.Len(t, selection.Libraries, 1)
				require.Empty(t, selection.Config.DriveID)
				return
			}
			require.Equal(t, "drive", selection.Config.DriveID)
			require.Equal(t, "folder", selection.Config.FolderItemID)
			require.Equal(t, "https://contoso.sharepoint.com/sites/team/Shared%20Documents/Folder", selection.Config.SourceURL)
			require.NoError(t, validateMicrosoftConfig(selection.Config))
		})
	}
}

func TestMicrosoftSharePointURLCannotUseOneDriveOnlyGrant(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	previous := fixture.connector.AccessTokenSnapshot
	fixture.connector.AccessTokenSnapshot = func(ctx context.Context) (TokenSnapshot, error) {
		snapshot, err := previous(ctx)
		snapshot.GrantedScopes = []string{"Files.Read"}
		return snapshot, err
	}
	fixture.connector.HTTPClient = &http.Client{Transport: microsoftTestTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("OneDrive grant must not perform SharePoint discovery")
		return nil, nil
	})}
	_, err := fixture.connector.ResolveMicrosoftURL(t.Context(), "https://contoso.sharepoint.com/sites/team")
	require.Error(t, err)
}

func TestMicrosoftOneDriveQuickStartUsesOwnBusinessDrive(t *testing.T) {
	for _, scenario := range []string{"business", "personal", "other-drive", "changed-path", "no-root", "denied", "missing-scope"} {
		t.Run(scenario, func(t *testing.T) {
			connector := newMicrosoftConnectorFixture(t).connector
			previous := connector.AccessTokenSnapshot
			connector.AccessTokenSnapshot = func(ctx context.Context) (TokenSnapshot, error) {
				snapshot, err := previous(ctx)
				snapshot.GrantedScopes = []string{"Files.Read"}
				if scenario == "missing-scope" {
					snapshot.GrantedScopes = []string{"openid"}
				}
				return snapshot, err
			}
			calls := 0
			connector.HTTPClient = &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				require.Equal(t, "graph.microsoft.com", r.URL.Hostname())
				require.NotContains(t, r.URL.Path, "/sites/")
				switch r.URL.Path {
				case "/v1.0/me/drive":
					body := `{"id":"own","name":"My OneDrive","driveType":"business","webUrl":"https://contoso-my.sharepoint.com/personal/alice/Documents"}`
					if scenario == "personal" {
						body = strings.ReplaceAll(body, "business", "personal")
					}
					return microsoftTestResponse(200, body), nil
				case "/v1.0/drives/own/root":
					body := `{"id":"root","name":"Documents","webUrl":"https://contoso-my.sharepoint.com/personal/alice/Documents","folder":{},"root":{},"parentReference":{"driveId":"own"}}`
					if scenario == "other-drive" {
						body = strings.ReplaceAll(body, `"driveId":"own"`, `"driveId":"other"`)
					}
					if scenario == "changed-path" {
						body = strings.ReplaceAll(body, "alice/Documents", "bob/Documents")
					}
					if scenario == "no-root" {
						body = strings.ReplaceAll(body, `,"root":{}`, ``)
					}
					return microsoftTestResponse(200, body), nil
				case "/v1.0/drives/own/items/root":
					return microsoftTestResponse(200, `{"id":"root","folder":{},"root":{}}`), nil
				case "/v1.0/drives/own/items/root/children":
					if scenario == "denied" {
						return microsoftTestResponse(403, `{}`), nil
					}
					return microsoftTestResponse(200, `{"value":[]}`), nil
				default:
					t.Fatalf("unexpected own-drive request: %s", r.URL.Path)
					return nil, nil
				}
			})}
			result, err := connector.ResolveMicrosoftOneDrive(t.Context())
			if scenario != "business" {
				require.Error(t, err)
				require.Empty(t, result.Config.DriveID)
				if scenario == "missing-scope" {
					require.Zero(t, calls)
				}
				return
			}
			require.NoError(t, err)
			require.Equal(t, "own", result.Config.DriveID)
			require.Equal(t, "root", result.Config.FolderItemID)
			require.Empty(t, result.Config.SiteID)
			require.Equal(t, "My OneDrive", result.Name)
			require.NoError(t, validateMicrosoftConfig(result.Config))
		})
	}
}

func TestMicrosoftSharingLinkRequiresBrowserAddress(t *testing.T) {
	for _, raw := range []string{"https://contoso.sharepoint.com/:f:/s/team/opaque-token", "https://contoso.sharepoint.com/:f:/g/personal/alice/opaque-token", "https://1drv.ms/f/s!opaque-token"} {
		_, err := ParseMicrosoftSourceURL(raw)
		require.ErrorIs(t, err, ErrMicrosoftSharingLink)
		require.ErrorIs(t, err, ErrInvalidInput)
		require.NotContains(t, err.Error(), "opaque-token")
	}
	for _, raw := range []string{"https://1drv.ms.evil.test/token", "https://user@1drv.ms/token", "http://1drv.ms/token"} {
		_, err := ParseMicrosoftSourceURL(raw)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrMicrosoftSharingLink)
	}
}
