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
	"net/url"
	"strings"
	"unicode"
)

type MicrosoftSite struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	WebURL string `json:"webUrl"`
}
type MicrosoftSiteSearch struct {
	Sites []MicrosoftSite `json:"sites"`
	More  bool            `json:"more"`
}

// SearchMicrosoftSites retrieves one bounded metadata page. Results are discovery
// hints only: choosing a result must still resolve and authorize its pinned root.
// It never follows a result webUrl or exposes a provider continuation token.
func (c *CollaborationConnector) SearchMicrosoftSites(ctx context.Context, query string) (MicrosoftSiteSearch, error) {
	result := MicrosoftSiteSearch{Sites: []MicrosoftSite{}}
	if c.ProviderName != ProviderMicrosoft365 || strings.TrimSpace(query) != query || query == "" || len(query) > 256 {
		return result, ErrInvalidInput
	}
	for _, r := range query {
		if unicode.IsControl(r) {
			return result, ErrInvalidInput
		}
	}
	params := url.Values{"search": {query}, "$select": {"id,displayName,webUrl"}, "$top": {"100"}}
	return c.microsoftSitePage(ctx, "/sites", params)
}

// FollowedMicrosoftSites returns a bounded page of the signed-in member's followed
// sites. It does not grant a source selection or follow/unfollow a site.
func (c *CollaborationConnector) FollowedMicrosoftSites(ctx context.Context) (MicrosoftSiteSearch, error) {
	if c.ProviderName != ProviderMicrosoft365 {
		return MicrosoftSiteSearch{}, ErrInvalidInput
	}
	return c.microsoftSitePage(ctx, "/me/followedSites", url.Values{"$select": {"id,displayName,webUrl"}, "$top": {"100"}})
}

func (c *CollaborationConnector) microsoftSitePage(ctx context.Context, path string, params url.Values) (MicrosoftSiteSearch, error) {
	result := MicrosoftSiteSearch{Sites: []MicrosoftSite{}}
	snapshot, err := c.microsoftSnapshot(ctx, true)
	if err != nil {
		return result, err
	}
	var page struct {
		Value []struct {
			ID     string `json:"id"`
			Name   string `json:"displayName"`
			WebURL string `json:"webUrl"`
		} `json:"value"`
		Next string `json:"@odata.nextLink"`
	}
	if err = c.microsoftSelectionJSON(ctx, snapshot, path+"?"+params.Encode(), &page); err != nil {
		return result, err
	}
	if page.Value == nil || len(page.Value) > 100 {
		return result, ErrInventoryIncomplete
	}
	seen := map[string]bool{}
	for _, site := range page.Value {
		web, parseErr := microsoftWebURL(site.WebURL)
		if parseErr != nil || !microsoftID(site.ID) || site.Name == "" || len(site.Name) > 1024 || seen[site.ID] {
			return MicrosoftSiteSearch{}, ErrInventoryIncomplete
		}
		for _, r := range site.Name {
			if unicode.IsControl(r) {
				return MicrosoftSiteSearch{}, ErrInventoryIncomplete
			}
		}
		seen[site.ID] = true
		// Strip query/fragment information even if the provider unexpectedly supplies it.
		web.RawQuery = ""
		web.Fragment = ""
		result.Sites = append(result.Sites, MicrosoftSite{ID: site.ID, Name: site.Name, WebURL: web.String()})
	}
	if page.Next != "" {
		next, parseErr := microsoftGraphURL(c.microsoftGraphBase(), page.Next)
		nextURL, urlErr := url.Parse(next)
		baseURL, _ := url.Parse(c.microsoftGraphBase())
		if parseErr != nil || urlErr != nil || nextURL.Path != strings.TrimRight(baseURL.Path, "/")+path {
			return MicrosoftSiteSearch{}, ErrInventoryIncomplete
		}
		result.More = true
	}
	return result, nil
}
