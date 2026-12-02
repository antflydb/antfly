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
	"unicode"
)

type MicrosoftFolderPage struct {
	Folder     MicrosoftSelection   `json:"folder"`
	Folders    []MicrosoftSelection `json:"folders"`
	NextCursor string               `json:"next_cursor,omitempty"`
}

// BrowseMicrosoftFolders reads a bounded child page under a single current token
// snapshot. It does not enumerate file contents or extend a publication lease.
// Files.Read is fenced to the signed-in member's own business drive.
func (c *CollaborationConnector) BrowseMicrosoftFolders(ctx context.Context, config CollaborationConfig, cursor string) (MicrosoftFolderPage, error) {
	result := MicrosoftFolderPage{Folders: []MicrosoftSelection{}}
	if c.ProviderName != ProviderMicrosoft365 || validateMicrosoftConfig(config) != nil || len(cursor) > 4096 {
		return result, ErrInvalidInput
	}
	for _, r := range cursor {
		if unicode.IsControl(r) {
			return result, ErrInvalidInput
		}
	}
	config.Resource = "drive"
	snapshot, err := c.microsoftOperationSnapshot(ctx, config)
	if err != nil {
		return result, err
	}
	root, err := c.microsoftItem(ctx, snapshot, config.DriveID, config.FolderItemID)
	if err != nil {
		return result, err
	}
	rootURL, err := microsoftWebURL(root.WebURL)
	if err != nil || root.Folder == nil || root.File != nil || !microsoftPathName(root.Name) || len(root.Name) > 1024 {
		return result, ErrInventoryIncomplete
	}
	for _, r := range root.Name {
		if unicode.IsControl(r) {
			return result, ErrInventoryIncomplete
		}
	}
	config.SourceURL = rootURL.String()
	result.Folder = MicrosoftSelection{Name: root.Name, Config: config}
	path := "/drives/" + url.PathEscape(config.DriveID) + "/items/" + url.PathEscape(config.FolderItemID) + "/children"
	params := url.Values{"$select": {"id,name,webUrl,folder,file,parentReference,deleted"}, "$top": {"100"}, "$orderby": {"name"}}
	if cursor != "" {
		params.Set("$skipToken", cursor)
	}
	var page struct {
		Value []microsoftDriveItem `json:"value"`
		Next  string               `json:"@odata.nextLink"`
	}
	if err = c.microsoftSelectionJSON(ctx, snapshot, path+"?"+params.Encode(), &page); err != nil {
		return result, err
	}
	if page.Value == nil || len(page.Value) > 100 {
		return MicrosoftFolderPage{}, ErrInventoryIncomplete
	}
	seen := map[string]bool{}
	for _, item := range page.Value {
		if item.Folder == nil || item.Deleted != nil {
			continue
		}
		web, parseErr := microsoftWebURL(item.WebURL)
		if parseErr != nil || !microsoftID(item.ID) || seen[item.ID] || item.ID == config.FolderItemID || item.File != nil || !microsoftPathName(item.Name) || len(item.Name) > 1024 || item.Parent.ID != config.FolderItemID || item.Parent.DriveID != config.DriveID || web.Host != rootURL.Host || !microsoftPathWithin(rootURL.Path, web.Path) || web.Path == rootURL.Path {
			return MicrosoftFolderPage{}, ErrInventoryIncomplete
		}
		for _, r := range item.Name {
			if unicode.IsControl(r) {
				return MicrosoftFolderPage{}, ErrInventoryIncomplete
			}
		}
		seen[item.ID] = true
		child := config
		child.FolderItemID = item.ID
		child.SourceURL = web.String()
		result.Folders = append(result.Folders, MicrosoftSelection{Name: item.Name, Config: child})
	}
	result.NextCursor, err = microsoftChildrenCursor(c.microsoftGraphBase(), path, page.Next, cursor)
	if err != nil {
		return MicrosoftFolderPage{}, err
	}
	return result, nil
}

func microsoftChildrenCursor(base, path, next, current string) (string, error) {
	if next == "" {
		return "", nil
	}
	checked, err := microsoftGraphURL(base, next)
	if err != nil {
		return "", err
	}
	parsed, err := url.Parse(checked)
	expected, expectedErr := url.Parse(base + path)
	if err != nil || expectedErr != nil || parsed.Path != expected.Path {
		return "", ErrInventoryIncomplete
	}
	query, err := url.ParseQuery(parsed.RawQuery)
	tokens := append(query["$skipToken"], query["$skiptoken"]...)
	if err != nil || len(tokens) != 1 || tokens[0] == "" || len(tokens[0]) > 4096 || tokens[0] == current {
		return "", ErrInventoryIncomplete
	}
	for _, r := range tokens[0] {
		if unicode.IsControl(r) {
			return "", ErrInventoryIncomplete
		}
	}
	return tokens[0], nil
}
