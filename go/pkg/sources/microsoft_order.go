// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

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
