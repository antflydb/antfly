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
	"sort"
	"time"
)

func microsoftModifiedTime(raw string) (time.Time, bool) {
	if len(raw) == 0 || len(raw) > 64 {
		return time.Time{}, false
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	return parsed, err == nil
}

// Sort metadata before selection limits and hydration. Unknown timestamps come
// last; canonical provider IDs break ties, independent of delta/map page order.
func microsoftNewestFilesFirst(files []microsoftDriveItem) {
	type date struct {
		value time.Time
		known bool
	}
	dates := make(map[string]date, len(files))
	for _, file := range files {
		value, known := microsoftModifiedTime(file.LastModifiedDateTime)
		dates[file.ID] = date{value, known}
	}
	sort.Slice(files, func(i, j int) bool {
		a, b := dates[files[i].ID], dates[files[j].ID]
		if a.known != b.known {
			return a.known
		}
		if a.known && !a.value.Equal(b.value) {
			return a.value.After(b.value)
		}
		return files[i].ID < files[j].ID
	})
}
