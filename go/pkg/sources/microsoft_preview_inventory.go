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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"unicode"
)

const microsoftPreviewFileBytes = 2 << 20

type microsoftPreviewDownloadLimit struct{}

// Preview traversal is independent of root-delta/deletion authority. At most ten
// metadata pages and nine small extraction candidates are read per selected root.
func (c *CollaborationConnector) microsoftPreviewInventory(ctx context.Context, r Request, config CollaborationConfig) (Inventory, error) {
	inventory := Inventory{Objects: []Item{}, BatchObjects: 1, BatchBytes: maxImportSourceObjectBytes}
	snapshot, err := c.microsoftOperationSnapshot(ctx, config)
	if err != nil {
		return inventory, err
	}
	root, err := c.microsoftItem(ctx, snapshot, config.DriveID, config.FolderItemID)
	if err != nil {
		return inventory, err
	}
	rootURL, err := microsoftWebURL(root.WebURL)
	if err != nil || root.Folder == nil || root.File != nil {
		return inventory, ErrInventoryIncomplete
	}
	type node struct {
		id, path, cursor, webPath string
		depth                     int
	}
	queue := []node{{id: root.ID, webPath: rootURL.Path}}
	seen := map[string]bool{root.ID: true}
	observed, omitted := 0, 0
	unsupported := map[string]int{}
	complete := true
	for pages := 0; len(queue) > 0 && pages < 10; pages++ {
		current := queue[0]
		queue = queue[1:]
		path := "/drives/" + url.PathEscape(config.DriveID) + "/items/" + url.PathEscape(current.id) + "/children"
		params := url.Values{"$top": {"100"}, "$select": {"id,name,size,eTag,webUrl,lastModifiedDateTime,folder,file,parentReference,deleted"}}
		if current.cursor != "" {
			params.Set("$skipToken", current.cursor)
		}
		var page struct {
			Value []microsoftDriveItem `json:"value"`
			Next  string               `json:"@odata.nextLink"`
		}
		if err = c.microsoftSelectionJSON(ctx, snapshot, path+"?"+params.Encode(), &page); err != nil {
			return Inventory{}, err
		}
		if page.Value == nil || len(page.Value) > 100 {
			return Inventory{}, ErrInventoryIncomplete
		}
		for _, item := range page.Value {
			if item.Deleted != nil {
				continue
			}
			web, parseErr := microsoftWebURL(item.WebURL)
			if parseErr != nil || !microsoftID(item.ID) || seen[item.ID] || !microsoftPathName(item.Name) || len(item.Name) > 1024 || item.Parent.ID != current.id || item.Parent.DriveID != config.DriveID || web.Host != rootURL.Host || ((item.File == nil || web.RawQuery == "") && (!microsoftPathWithin(current.webPath, web.Path) || web.Path == current.webPath)) {
				return Inventory{}, ErrInventoryIncomplete
			}
			for _, r := range item.Name {
				if unicode.IsControl(r) {
					return Inventory{}, ErrInventoryIncomplete
				}
			}
			seen[item.ID] = true
			relative := item.Name
			if current.path != "" {
				relative = current.path + "/" + item.Name
			}
			if item.Folder != nil {
				if item.File != nil {
					return Inventory{}, ErrInventoryIncomplete
				}
				if current.depth >= 16 {
					complete = false
					continue
				}
				queue = append(queue, node{id: item.ID, path: relative, webPath: web.Path, depth: current.depth + 1})
				continue
			}
			if item.File == nil {
				continue
			}
			if item.Size < 0 {
				return Inventory{}, ErrInventoryIncomplete
			}
			observed++
			if !sourceObjectAllowed(relative, config.Suffixes, config.Patterns, config.ExcludePatterns) {
				continue
			}
			if c.Extractor == nil && !microsoftPreviewSupported(item) {
				ext := strings.ToLower(filepath.Ext(item.Name))
				if ext == "" || len(ext) > 16 {
					ext = "other"
				}
				unsupported[ext]++
				continue
			}
			if item.Size > microsoftPreviewFileBytes {
				omitted++
				continue
			}
			if len(inventory.Objects) >= PreviewItemLimit {
				continue
			}
			candidate, makeErr := c.microsoftSourceItem(r, config, item, relative)
			if makeErr != nil {
				return Inventory{}, makeErr
			}
			candidate.ObjectIndex = len(inventory.Objects) + 1
			inventory.Objects = append(inventory.Objects, candidate)
		}
		if page.Next != "" {
			next, parseErr := microsoftGraphURL(c.microsoftGraphBase(), page.Next)
			parsed, urlErr := url.Parse(next)
			base, _ := url.Parse(c.microsoftGraphBase())
			if parseErr != nil || urlErr != nil || parsed.Path != strings.TrimRight(base.Path, "/")+path {
				return Inventory{}, ErrInventoryIncomplete
			}
			query, queryErr := url.ParseQuery(parsed.RawQuery)
			tokens := append(query["$skipToken"], query["$skiptoken"]...)
			if queryErr != nil || len(tokens) != 1 || tokens[0] == "" || len(tokens[0]) > 4096 || tokens[0] == current.cursor {
				return Inventory{}, ErrInventoryIncomplete
			}
			for _, r := range tokens[0] {
				if unicode.IsControl(r) {
					return Inventory{}, ErrInventoryIncomplete
				}
			}
			current.cursor = tokens[0]
			queue = append([]node{current}, queue...)
		}
	}
	if len(queue) > 0 {
		complete = false
	}
	formats, _ := json.Marshal(unsupported)
	inventory.ProviderState = map[string]string{"microsoft_preview_observed_files": strconv.Itoa(observed), "microsoft_preview_complete": strconv.FormatBool(complete), "microsoft_preview_unsupported": string(formats), "microsoft_preview_omitted_large": strconv.Itoa(omitted)}
	if !complete {
		inventory.Diagnostics = append(inventory.Diagnostics, Diagnostic{Level: "warning", Code: "microsoft_preview_truncated", Detail: "Sample inventory is bounded; the observed file count is a lower bound."})
	}
	raw, _ := json.Marshal(inventory.Objects)
	digest := sha256.Sum256(raw)
	inventory.SourceRevision = hex.EncodeToString(digest[:])
	return inventory, nil
}
func microsoftPreviewSupported(item microsoftDriveItem) bool {
	mime := strings.ToLower(strings.Split(item.File.MIME, ";")[0])
	ext := strings.ToLower(filepath.Ext(item.Name))
	return strings.HasPrefix(mime, "text/") || strings.HasPrefix(mime, "image/") || mime == "application/pdf" || mime == "application/json" || mime == "application/xml" || mime == "application/vnd.openxmlformats-officedocument.wordprocessingml.document" || mime == "application/vnd.openxmlformats-officedocument.presentationml.presentation" || ext == ".docx" || ext == ".pptx" || ext == ".pdf" || ext == ".txt" || ext == ".md" || ext == ".csv" || ext == ".html" || ext == ".htm"
}
