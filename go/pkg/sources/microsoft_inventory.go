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
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

// The drive-wide scan and selected-document limits are intentionally independent.
// The former is provisional until the M0 100k-item tenant measurement.
const microsoftMaxScanItems = 250000

type microsoftDriveItem struct {
	LastModifiedDateTime string `json:"lastModifiedDateTime"`
	ID                   string `json:"id"`
	Name                 string `json:"name"`
	Size                 int64  `json:"size"`
	ETag                 string `json:"eTag"`
	WebURL               string `json:"webUrl"`
	Parent               struct {
		ID      string `json:"id"`
		DriveID string `json:"driveId"`
	} `json:"parentReference"`
	Folder  *struct{} `json:"folder"`
	Root    *struct{} `json:"root"`
	Deleted *struct{} `json:"deleted"`
	File    *struct {
		MIME   string `json:"mimeType"`
		Hashes struct {
			QuickXorHash string `json:"quickXorHash"`
		} `json:"hashes"`
	} `json:"file"`
}

type microsoftDeltaPage struct {
	Value []microsoftDriveItem `json:"value"`
	Next  string               `json:"@odata.nextLink"`
	Delta string               `json:"@odata.deltaLink"`
}

type microsoftInventoryScan struct {
	// Opaque cursors and graph scope never enter exported inventory JSON.
	observedPage bool
	deltaLink    string
	graphBase    string
	driveID      string
	Items        map[string]microsoftDriveItem
	Complete     bool
}

// microsoftGraphURL validates opaque pagination links before credentials are
// attached. The configured base is application-owned, never source configuration.
func microsoftGraphURL(base, raw string) (string, error) {
	b, err := url.Parse(base)
	if err != nil || b.Host == "" || b.User != nil || b.RawQuery != "" || b.Fragment != "" {
		return "", fmt.Errorf("invalid Microsoft Graph base")
	}
	u, err := url.Parse(raw)
	if err != nil || !u.IsAbs() || u.User != nil || u.Fragment != "" || u.Scheme != b.Scheme || u.Host != b.Host || !strings.HasPrefix(u.Path, strings.TrimRight(b.Path, "/")+"/") {
		return "", fmt.Errorf("%w: invalid Microsoft Graph continuation", ErrInventoryIncomplete)
	}
	return u.String(), nil
}

// microsoftRootDelta never treats a partial response as deletion authority. It
// retains validated pages so the caller can publish safe additions when possible.
// Tokens, continuation URLs and provider error prose never enter persisted state.
func microsoftRootDelta(ctx context.Context, client *http.Client, base, driveID, bearer string, scanLimit int) (microsoftInventoryScan, error) {
	return microsoftDeltaFrom(ctx, client, base, driveID, bearer, scanLimit, nil)
}

// microsoftDeltaFrom builds a new graph without changing the accepted baseline.
// Only a complete, scope-matching baseline may supply an opaque delta cursor.
// Callers must not promote the candidate graph/token before publication commits.
func microsoftDeltaFrom(ctx context.Context, client *http.Client, base, driveID, bearer string, scanLimit int, baseline *microsoftInventoryScan) (microsoftInventoryScan, error) {
	scan := microsoftInventoryScan{Items: map[string]microsoftDriveItem{}, graphBase: base, driveID: driveID}
	if driveID == "" || bearer == "" || scanLimit <= 0 || scanLimit > microsoftMaxScanItems {
		return scan, fmt.Errorf("%w: invalid Microsoft delta request", ErrInvalidInput)
	}
	if client == nil {
		client = http.DefaultClient
	}
	// Copy rather than mutate a shared application client. Graph credentials must
	// never follow a redirect, even when the injected client's default allows it.
	pinned := *client
	if pinned.Timeout <= 0 || pinned.Timeout > 60*time.Second {
		pinned.Timeout = 60 * time.Second
	}
	pinned.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	next := strings.TrimRight(base, "/") + "/drives/" + url.PathEscape(driveID) + "/root/delta"
	if baseline != nil {
		if !baseline.Complete || baseline.graphBase != base || baseline.driveID != driveID || baseline.deltaLink == "" || len(baseline.Items) > scanLimit {
			return scan, fmt.Errorf("%w: invalid Microsoft delta baseline", ErrInventoryIncomplete)
		}
		if _, err := microsoftGraphURL(base, baseline.deltaLink); err != nil {
			return scan, err
		}
		for id, item := range baseline.Items {
			if id == "" || id != item.ID || (item.Parent.DriveID != "" && item.Parent.DriveID != driveID) {
				return scan, ErrInventoryIncomplete
			}
			scan.Items[id] = item
		}
		next = baseline.deltaLink
	}
	seen := map[string]bool{}
	for next != "" {
		target, err := microsoftGraphURL(base, next)
		if err != nil {
			return scan, err
		}
		if seen[target] || len(seen) >= scanLimit {
			return scan, ErrInventoryIncomplete
		}
		seen[target] = true
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			return scan, ErrInventoryIncomplete
		}
		req.Header.Set("Authorization", "Bearer "+bearer)
		req.Header.Set("User-Agent", "ISV|Antfly|Antfly/sources")
		resp, err := pinned.Do(req)
		if err != nil {
			return scan, fmt.Errorf("%w: Microsoft delta request failed", ErrInventoryIncomplete)
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return scan, &ProviderHTTPError{Provider: ProviderMicrosoft365, Status: resp.StatusCode, RetryAt: providerRetryAt(resp.Header.Get("Retry-After"), time.Now())}
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, maxImportSourceObjectBytes+1))
		resp.Body.Close()
		if readErr != nil || len(data) > maxImportSourceObjectBytes {
			return scan, ErrInventoryIncomplete
		}
		var page microsoftDeltaPage
		if json.Unmarshal(data, &page) != nil || page.Value == nil || (page.Next == "") == (page.Delta == "") {
			return scan, ErrInventoryIncomplete
		}
		// Validate the terminal link too. A malformed terminal marker is not proof
		// that the provider completed a root enumeration.
		continuation := page.Next
		if continuation == "" {
			continuation = page.Delta
		}
		if _, err := microsoftGraphURL(base, continuation); err != nil {
			return scan, err
		}
		for _, item := range page.Value {
			if item.ID == "" || (item.Parent.DriveID != "" && item.Parent.DriveID != driveID) {
				return scan, ErrInventoryIncomplete
			}
			if item.Deleted == nil {
				if item.File != nil && item.Folder != nil {
					return scan, ErrInventoryIncomplete
				}
				// An omitted type is not evidence that a known file/folder vanished.
				// Keep the previous node and withhold removal authority instead.
				if previous, found := scan.Items[item.ID]; found && (previous.File != nil || previous.Folder != nil) && item.File == nil && item.Folder == nil {
					return scan, ErrInventoryIncomplete
				}
			}
			if _, exists := scan.Items[item.ID]; !exists && len(scan.Items) >= scanLimit {
				return scan, errMicrosoftScanLimit
			}
			// Graph may emit an item repeatedly. Its last occurrence is authoritative.
			scan.Items[item.ID] = item
		}
		scan.observedPage = true
		if page.Delta != "" {
			scan.deltaLink = page.Delta
			scan.Complete = true
			return scan, nil
		}
		next = page.Next
	}
	return scan, ErrInventoryIncomplete
}

// microsoftSelectedItems resolves membership through IDs, never path prefixes.
// Missing ancestry and cycles are inconclusive, including outside the selection:
// neither may silently authorize removal of a previously published descendant.
func (s microsoftInventoryScan) microsoftSelectedItems(rootID string, maxObjects int) ([]microsoftDriveItem, error) {
	root, ok := s.Items[rootID]
	if !ok || root.Deleted != nil || root.Folder == nil || maxObjects <= 0 || maxObjects > microsoftMaxScanItems {
		return nil, ErrInventoryIncomplete
	}
	type membership struct{ selected, deleted bool }
	resolved := map[string]membership{}
	visiting := map[string]bool{}
	invalid := map[string]bool{}
	var resolve func(string) (membership, error)
	resolve = func(id string) (membership, error) {
		if v, ok := resolved[id]; ok {
			return v, nil
		}
		if visiting[id] || invalid[id] {
			return membership{}, ErrInventoryIncomplete
		}
		item, ok := s.Items[id]
		if !ok {
			invalid[id] = true
			return membership{}, ErrInventoryIncomplete
		}
		if item.Deleted != nil {
			v := membership{deleted: true}
			resolved[id] = v
			return v, nil
		}
		if id == rootID {
			v := membership{selected: true}
			resolved[id] = v
			return v, nil
		}
		if item.Root != nil {
			resolved[id] = membership{}
			return membership{}, nil
		}
		if item.Parent.ID == "" {
			return membership{}, ErrInventoryIncomplete
		}
		visiting[id] = true
		parent, err := resolve(item.Parent.ID)
		delete(visiting, id)
		if err != nil {
			invalid[id] = true
			return membership{}, err
		}
		if ancestor := s.Items[item.Parent.ID]; ancestor.Deleted == nil && ancestor.Folder == nil {
			return membership{}, ErrInventoryIncomplete
		}
		resolved[id] = parent
		return parent, nil
	}
	var selected []microsoftDriveItem
	var incomplete error
	for id, item := range s.Items {
		member, err := resolve(id)
		if err != nil {
			incomplete = err
			continue
		}
		if member.selected && !member.deleted && item.File != nil && item.Deleted == nil {
			if len(selected) >= maxObjects {
				return nil, errMicrosoftSelectionLimit
			}
			selected = append(selected, item)
		}
	}
	sort.Slice(selected, func(i, j int) bool { return selected[i].ID < selected[j].ID })
	return selected, incomplete
}
