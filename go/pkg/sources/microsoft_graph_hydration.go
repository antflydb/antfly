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
	"sort"
)

// hydrateMicrosoftGraph refreshes only selected files and their path ancestors.
// Current topology must agree with the completed delta; a concurrent move forces
// another scan rather than silently mixing membership from different snapshots.
func (c *CollaborationConnector) hydrateMicrosoftGraph(ctx context.Context, snapshot TokenSnapshot, config CollaborationConfig, scan *microsoftInventoryScan) error {
	files, err := scan.microsoftSelectedItems(config.FolderItemID, microsoftMaxScanItems)
	if err != nil {
		return err
	}
	required := map[string]bool{config.FolderItemID: true}
	for _, file := range files {
		id := file.ID
		for id != config.FolderItemID {
			if required[id] {
				break
			}
			required[id] = true
			item, found := scan.Items[id]
			if !found || item.Parent.ID == "" {
				return ErrInventoryIncomplete
			}
			id = item.Parent.ID
		}
	}
	ids := make([]string, 0, len(required))
	for id := range required {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	hydrated := make(map[string]microsoftDriveItem, len(ids))
	for _, id := range ids {
		current, err := c.microsoftItem(ctx, snapshot, config.DriveID, id)
		if err != nil {
			return err
		}
		expected := scan.Items[id]
		if current.Parent.ID != expected.Parent.ID || (current.Folder != nil) != (expected.Folder != nil) || (current.File != nil) != (expected.File != nil) || (current.Root != nil) != (expected.Root != nil) {
			return ErrInventoryIncomplete
		}
		hydrated[id] = current
	}
	for id, item := range hydrated {
		scan.Items[id] = item
	}
	return nil
}
