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

func TestMicrosoftSiteSearchBoundsAndSafeMetadata(t *testing.T) {
	for _, scenario := range []string{"success", "more", "foreign-next", "foreign-web", "duplicate", "missing-value", "denied"} {
		t.Run(scenario, func(t *testing.T) {
			c := newMicrosoftConnectorFixture(t).connector
			calls := 0
			c.HTTPClient = &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				require.Equal(t, "graph.microsoft.com", r.URL.Hostname())
				require.Equal(t, "/v1.0/sites", r.URL.Path)
				require.Equal(t, "R&D & sales", r.URL.Query().Get("search"))
				require.Equal(t, "100", r.URL.Query().Get("$top"))
				require.Equal(t, "id,displayName,webUrl", r.URL.Query().Get("$select"))
				require.NotEmpty(t, r.Header.Get("Authorization"))
				site := `{"id":"site","displayName":"Research","webUrl":"https://contoso.sharepoint.com/sites/research?private=token"}`
				switch scenario {
				case "more":
					return microsoftTestResponse(200, `{"value":[`+site+`],"@odata.nextLink":"https://graph.microsoft.com/v1.0/sites?$skiptoken=private"}`), nil
				case "foreign-next":
					return microsoftTestResponse(200, `{"value":[`+site+`],"@odata.nextLink":"https://evil.example/token"}`), nil
				case "foreign-web":
					return microsoftTestResponse(200, `{"value":[{"id":"site","displayName":"Bad","webUrl":"https://evil.example/sites/team"}]}`), nil
				case "duplicate":
					return microsoftTestResponse(200, `{"value":[`+site+`,`+site+`]}`), nil
				case "missing-value":
					return microsoftTestResponse(200, `{}`), nil
				case "denied":
					return microsoftTestResponse(403, `{}`), nil
				}
				return microsoftTestResponse(200, `{"value":[`+site+`]}`), nil
			})}
			result, err := c.SearchMicrosoftSites(t.Context(), "R&D & sales")
			require.Equal(t, 1, calls)
			if scenario != "success" && scenario != "more" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, scenario == "more", result.More)
			require.Equal(t, []MicrosoftSite{{ID: "site", Name: "Research", WebURL: "https://contoso.sharepoint.com/sites/research"}}, result.Sites)
		})
	}
}
func TestMicrosoftSiteSearchRejectsInvalidQueryWithoutHTTP(t *testing.T) {
	c := newMicrosoftConnectorFixture(t).connector
	c.HTTPClient = &http.Client{Transport: microsoftTestTransport(func(*http.Request) (*http.Response, error) { t.Fatal("unexpected HTTP"); return nil, nil })}
	for _, query := range []string{"", " trailing ", "bad\nquery"} {
		_, err := c.SearchMicrosoftSites(t.Context(), query)
		require.ErrorIs(t, err, ErrInvalidInput)
	}
}

func TestMicrosoftSiteSearchRequiresSharePointScopeBeforeHTTP(t *testing.T) {
	c := newMicrosoftConnectorFixture(t).connector
	original := c.AccessTokenSnapshot
	c.AccessTokenSnapshot = func(ctx context.Context) (TokenSnapshot, error) {
		snapshot, err := original(ctx)
		snapshot.GrantedScopes = []string{"Files.Read"}
		return snapshot, err
	}
	c.HTTPClient = &http.Client{Transport: microsoftTestTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("OneDrive-only scope must not search SharePoint")
		return nil, nil
	})}
	_, err := c.SearchMicrosoftSites(t.Context(), "Research")
	require.Error(t, err)
}

func TestMicrosoftFollowedSitesUsesReadOnlyBoundedMemberEndpoint(t *testing.T) {
	c := newMicrosoftConnectorFixture(t).connector
	calls := 0
	c.HTTPClient = &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		require.Equal(t, http.MethodGet, r.Method)
		require.Equal(t, "/v1.0/me/followedSites", r.URL.Path)
		require.Empty(t, r.URL.Query().Get("search"))
		require.Equal(t, "100", r.URL.Query().Get("$top"))
		return microsoftTestResponse(200, `{"value":[],"@odata.nextLink":"https://graph.microsoft.com/v1.0/me/followedSites?$skiptoken=private"}`), nil
	})}
	result, err := c.FollowedMicrosoftSites(t.Context())
	require.NoError(t, err)
	require.Empty(t, result.Sites)
	require.True(t, result.More)
	require.Equal(t, 1, calls)
}
