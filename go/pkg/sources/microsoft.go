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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

var errMicrosoftScanLimit = fmt.Errorf("%w: Microsoft drive exceeds scan limit", ErrInventoryIncomplete)
var errMicrosoftSelectionLimit = fmt.Errorf("%w: Microsoft selection exceeds document limit", ErrInventoryIncomplete)
var errMicrosoftMedia = fmt.Errorf("%w: Microsoft sources support text publication only", ErrInvalidInput)

func microsoftID(value string) bool {
	if value == "" || value == "." || value == ".." || len(value) > 512 {
		return false
	}
	for _, r := range value {
		if r < 0x21 || r > 0x7e || strings.ContainsRune("/\\?#", r) {
			return false
		}
	}
	return true
}

func validateMicrosoftConfig(config CollaborationConfig) error {
	if !microsoftID(config.DriveID) || !microsoftID(config.FolderItemID) || (config.SiteID != "" && !microsoftID(config.SiteID)) {
		return fmt.Errorf("%w: Microsoft drive_id and folder_item_id required; site_id must be valid when supplied", ErrInvalidInput)
	}
	if config.Resource != "" && config.Resource != "drive" {
		return fmt.Errorf("%w: Microsoft resource must be drive", ErrInvalidInput)
	}
	if config.MaxObjects < 0 || config.MaxObjects > maxImportSourceObjects {
		return fmt.Errorf("%w: invalid max_objects", ErrInvalidInput)
	}
	if config.FolderID != "" || config.SharedDriveID != "" || config.TeamID != "" || config.GuildID != "" || len(config.ChannelIDs)+len(config.LabelIDs)+len(config.CalendarIDs) > 0 || config.Attachments {
		return fmt.Errorf("%w: Microsoft sources select one drive folder", ErrInvalidInput)
	}
	if config.SourceURL != "" {
		parsed, err := microsoftWebURL(config.SourceURL)
		if err != nil || parsed.RawQuery != "" || parsed.String() != config.SourceURL {
			return fmt.Errorf("%w: source_url must be a canonical SharePoint browser URL without query or fragment", ErrInvalidInput)
		}
	}
	return nil
}

func (c *CollaborationConnector) microsoftOperationSnapshot(ctx context.Context, config CollaborationConfig) (TokenSnapshot, error) {
	snapshot, err := c.microsoftSnapshot(ctx, config.SiteID != "")
	if err != nil {
		return snapshot, err
	}
	for _, scope := range snapshot.GrantedScopes {
		if strings.TrimPrefix(scope, "https://graph.microsoft.com/") == "Sites.Read.All" {
			return snapshot, nil
		}
	}
	// Files.Read is a OneDrive quick-start grant, never a SharePoint discovery
	// grant. Pin the selected drive to this user's own business drive explicitly.
	response, err := c.microsoftGraphResponse(ctx, snapshot, "/me/drive?$select=id,driveType")
	if err != nil {
		return TokenSnapshot{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return TokenSnapshot{}, microsoftResponseError(response)
	}
	var drive struct {
		ID   string `json:"id"`
		Type string `json:"driveType"`
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, 1<<20+1))
	if err != nil || len(raw) > 1<<20 || json.Unmarshal(raw, &drive) != nil || drive.ID == "" || drive.Type == "" {
		return TokenSnapshot{}, ErrInventoryIncomplete
	}
	if drive.ID != config.DriveID || drive.Type != "business" {
		return TokenSnapshot{}, &ProviderHTTPError{Provider: ProviderMicrosoft365, Status: 403, Code: "outside_selected_drive"}
	}
	return snapshot, nil
}

func (c *CollaborationConnector) microsoftRootAccess(ctx context.Context, snapshot TokenSnapshot, config CollaborationConfig) error {
	root, err := c.microsoftItem(ctx, snapshot, config.DriveID, config.FolderItemID)
	if err != nil {
		return microsoftSelectedRootFailure(err)
	}
	if root.Folder == nil || root.File != nil {
		return ErrInventoryIncomplete
	}
	response, err := c.microsoftGraphResponse(ctx, snapshot, "/drives/"+url.PathEscape(config.DriveID)+"/items/"+url.PathEscape(config.FolderItemID)+"/children?$top=1")
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return microsoftSelectedRootFailure(microsoftResponseError(response))
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, 1<<20+1))
	var page struct {
		Value []json.RawMessage `json:"value"`
	}
	if err != nil || len(raw) > 1<<20 || json.Unmarshal(raw, &page) != nil || page.Value == nil {
		return ErrInventoryIncomplete
	}
	return nil
}

func microsoftRecordID(r Request, config CollaborationConfig, fileID string) string {
	return "m365://" + r.SourceNamespace + "/drive/" + url.PathEscape(config.DriveID) + "/" + url.PathEscape(fileID)
}

func microsoftPathName(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsAny(name, "/\\\x00\r\n")
}

func (scan microsoftInventoryScan) microsoftPath(rootID string, item microsoftDriveItem) (string, error) {
	var parts []string
	seen := map[string]bool{}
	for item.ID != rootID {
		if seen[item.ID] || !microsoftPathName(item.Name) || item.Deleted != nil {
			return "", ErrInventoryIncomplete
		}
		seen[item.ID] = true
		parts = append(parts, item.Name)
		parent, ok := scan.Items[item.Parent.ID]
		if !ok || parent.Folder == nil {
			return "", ErrInventoryIncomplete
		}
		item = parent
	}
	for i, j := 0, len(parts)-1; i < j; i, j = i+1, j-1 {
		parts[i], parts[j] = parts[j], parts[i]
	}
	return strings.Join(parts, "/"), nil
}

func (c *CollaborationConnector) microsoftSourceItem(r Request, config CollaborationConfig, file microsoftDriveItem, path string) (Item, error) {
	content, err := microsoftContentRevision(file)
	if err != nil || !microsoftID(file.ID) || !microsoftPathName(file.Name) {
		return Item{}, ErrInventoryIncomplete
	}
	canonical, err := microsoftWebURL(file.WebURL)
	if err != nil {
		return Item{}, err
	}
	identity := microsoftRecordID(r, config, file.ID)
	// Content and provenance have separate revision signals: metadata updates must
	// republish path/title/link without changing provider identity.
	version := c.ExtractorVersion
	if version == "" {
		version = "microsoft-text-v1"
	}
	modified, _ := microsoftModifiedTime(file.LastModifiedDateTime)
	modifiedText := ""
	if !modified.IsZero() {
		modifiedText = modified.UTC().Format(time.RFC3339Nano)
	}
	raw, _ := json.Marshal([]string{identity, content, path, file.Name, canonical.String(), file.File.MIME, version, modifiedText})
	digest := sha256.Sum256(raw)
	return Item{ID: identity, Path: path, Filename: file.Name, URL: canonical.String(), Revision: hex.EncodeToString(digest[:]), SourceKind: ProviderMicrosoft365, ReadMode: sourceReadBytes, Size: maxImportSourceObjectBytes, Metadata: map[string]any{
		"resource": "drive", "file_id": file.ID, "drive_id": config.DriveID, "site_id": config.SiteID, "content_revision": content, "mime_type": file.File.MIME, "native_size": file.Size, "size_is_upper_bound": true, "extraction_version": version, "modified_at": modifiedText,
	}}, nil
}

func (c *CollaborationConnector) microsoftInventory(ctx context.Context, r Request, config CollaborationConfig) (Inventory, error) {
	if r.Preview {
		return c.microsoftPreviewInventory(ctx, r, config)
	}
	return c.scanMicrosoftInventory(ctx, r, config, true)
}

func (c *CollaborationConnector) scanMicrosoftInventory(ctx context.Context, r Request, config CollaborationConfig, stage bool) (Inventory, error) {
	snapshot, err := c.microsoftOperationSnapshot(ctx, config)
	if err != nil {
		return Inventory{}, err
	}
	if err = c.microsoftRootAccess(ctx, snapshot, config); err != nil {
		return Inventory{}, err
	}
	var baseline *microsoftInventoryScan
	if c.microsoftDelta != nil {
		baseline = c.microsoftDelta.baseline
	}
	scan, scanErr := microsoftDeltaFrom(ctx, c.microsoftGraphClient(), c.microsoftGraphBase(), config.DriveID, snapshot.Bearer, microsoftMaxScanItems, baseline)
	var resync *ProviderHTTPError
	if baseline != nil && (errors.Is(scanErr, errMicrosoftScanLimit) || errors.As(scanErr, &resync) && resync.Status == 410) {
		// Expired cursors or accumulated tombstones can require a fresh graph.
		// Ignore Location: restart only from the trusted complete root endpoint.
		scan, scanErr = microsoftRootDelta(ctx, c.microsoftGraphClient(), c.microsoftGraphBase(), config.DriveID, snapshot.Bearer, microsoftMaxScanItems)
		baseline = nil
	}
	if errors.Is(scanErr, errMicrosoftScanLimit) {
		return Inventory{}, scanErr
	}
	var denied *ProviderHTTPError
	if errors.As(scanErr, &denied) && (denied.Status == 401 || denied.Status == 403) {
		return Inventory{}, scanErr
	}
	if baseline != nil {
		// The accepted graph alone provides no new observations. In particular,
		// do not fan out metadata requests after the first delta page throttles.
		if scanErr != nil && !scan.observedPage {
			return Inventory{}, scanErr
		}
		if err := c.hydrateMicrosoftGraph(ctx, snapshot, config, &scan); err != nil {
			return Inventory{}, err
		}
	}
	limit := config.MaxObjects
	if limit == 0 {
		limit = maxImportSourceObjects
	}
	files, membershipErr := scan.microsoftSelectedItems(config.FolderItemID, microsoftMaxScanItems)
	if errors.Is(membershipErr, errMicrosoftSelectionLimit) {
		return Inventory{}, membershipErr
	}
	if membershipErr != nil && len(files) == 0 {
		return Inventory{}, errors.Join(scanErr, membershipErr)
	}
	inventory := Inventory{Authoritative: scan.Complete && scanErr == nil && membershipErr == nil && !r.Preview && len(r.RetrySourceKeys) == 0 && config.MaxObjects == 0, BatchObjects: 1, BatchBytes: maxImportSourceObjectBytes}
	inventory.AdditiveOnly = !inventory.Authoritative && !r.Preview && len(r.RetrySourceKeys) == 0 && config.MaxObjects == 0
	if r.Preview {
		limit = PreviewItemLimit
	}
	keys := exactSourceKeySet(r.RetrySourceKeys)
	if scanErr != nil || membershipErr != nil {
		inventory.Diagnostics = append(inventory.Diagnostics, Diagnostic{Level: "warning", Code: "microsoft_inventory_incomplete", Detail: "Partial inventory permits additions and updates only; removals require a complete root delta."})
	}
	microsoftNewestFilesFirst(files)
	for _, file := range files {
		path, err := scan.microsoftPath(config.FolderItemID, file)
		if err != nil {
			return Inventory{}, err
		}
		if !sourceObjectAllowed(path, config.Suffixes, config.Patterns, config.ExcludePatterns) {
			continue
		}
		item, err := c.microsoftSourceItem(r, config, file, path)
		if err != nil {
			return Inventory{}, err
		}
		if len(keys) > 0 {
			if _, ok := keys[item.ID]; !ok {
				continue
			}
		}
		if len(inventory.Objects) >= limit {
			if r.Preview || (config.MaxObjects > 0 && len(keys) == 0) {
				break
			}
			return Inventory{}, errMicrosoftSelectionLimit
		}
		item.ObjectIndex = len(inventory.Objects) + 1
		inventory.Objects = append(inventory.Objects, item)
	}
	if r.Preview && len(inventory.Objects) > PreviewItemLimit {
		inventory.Objects = inventory.Objects[:PreviewItemLimit]
	}
	if !snapshot.Expiry.After(time.Now()) {
		return Inventory{}, fmt.Errorf("Microsoft authority snapshot expired during enumeration")
	}
	raw, _ := json.Marshal(inventory.Objects)
	sum := sha256.Sum256(raw)
	inventory.SourceRevision = hex.EncodeToString(sum[:])
	if stage && c.microsoftDelta != nil && inventory.Authoritative {
		ref, err := c.microsoftDelta.store.stage(ctx, c.microsoftDelta.scope, c.microsoftDelta.key, scan, c.microsoftDelta.prior)
		if err != nil {
			return Inventory{}, err
		}
		inventory.MicrosoftGraph = &MicrosoftGraphReference{Generation: ref, Prior: c.microsoftDelta.prior}
	}
	return inventory, nil
}

func (c *CollaborationConnector) microsoftSelectedItem(ctx context.Context, snapshot TokenSnapshot, r Request, config CollaborationConfig, item Item) (microsoftDriveItem, error) {
	id := configString(item.Metadata, "file_id")
	if !microsoftID(id) || item.SourceKind != ProviderMicrosoft365 || configString(item.Metadata, "drive_id") != config.DriveID || item.ID != microsoftRecordID(r, config, id) {
		return microsoftDriveItem{}, ErrInvalidInput
	}
	remote, err := c.microsoftItem(ctx, snapshot, config.DriveID, id)
	if err != nil {
		return remote, err
	}
	if remote.File == nil {
		return remote, ErrInventoryIncomplete
	}
	if err = c.microsoftItemInSelection(ctx, snapshot, config, remote); err != nil {
		return remote, err
	}
	return remote, nil
}

func (c *CollaborationConnector) readMicrosoftCurrent(ctx context.Context, r Request, config CollaborationConfig, item Item) ([]byte, error) {
	if r.Preview {
		ctx = context.WithValue(ctx, microsoftPreviewDownloadLimit{}, true)
	}
	snapshot, err := c.microsoftOperationSnapshot(ctx, config)
	if err != nil {
		return nil, err
	}
	if err = c.microsoftRootAccess(ctx, snapshot, config); err != nil {
		return nil, err
	}
	if _, err = c.microsoftSelectedItem(ctx, snapshot, r, config, item); err != nil {
		return nil, err
	}
	data, remote, err := c.microsoftPinnedContent(ctx, snapshot, config, configString(item.Metadata, "file_id"), configString(item.Metadata, "content_revision"))
	if err != nil {
		return nil, err
	}

	current, err := c.microsoftCurrentSourceItem(ctx, snapshot, r, config, remote)
	if err != nil {
		return nil, err
	}
	if current.Revision != item.Revision {
		return nil, &RevisionChangedError{Expected: item.Revision, Actual: current.Revision}
	}
	return c.microsoftExtract(ctx, remote, data)
}

func (c *CollaborationConnector) microsoftCurrentSourceItem(ctx context.Context, snapshot TokenSnapshot, r Request, config CollaborationConfig, remote microsoftDriveItem) (Item, error) {
	var err error
	// Reconstruct current ancestry to detect a renamed/moved parent as well as
	// leaf changes, while keeping IDs stable across those metadata changes.
	graph := microsoftInventoryScan{Items: map[string]microsoftDriveItem{remote.ID: remote}}
	parent := remote
	for parent.ID != config.FolderItemID {
		if _, seen := graph.Items[parent.Parent.ID]; seen || len(graph.Items) >= microsoftMaxScanItems {
			return Item{}, ErrInventoryIncomplete
		}
		parent, err = c.microsoftItem(ctx, snapshot, config.DriveID, parent.Parent.ID)
		if err != nil || parent.Folder == nil {
			if err != nil {
				return Item{}, err
			}
			return Item{}, ErrInventoryIncomplete
		}
		graph.Items[parent.ID] = parent
	}
	path, err := graph.microsoftPath(config.FolderItemID, remote)
	if err != nil {
		return Item{}, err
	}
	return c.microsoftSourceItem(r, config, remote, path)
}

func (c *CollaborationConnector) authorizeMicrosoft(ctx context.Context, r Request, config CollaborationConfig, items []Item) error {
	snapshot, err := c.microsoftOperationSnapshot(ctx, config)
	if err != nil {
		return err
	}
	if err = c.microsoftRootAccess(ctx, snapshot, config); err != nil {
		return err
	}
	for _, item := range items {
		if _, err = c.microsoftSelectedItem(ctx, snapshot, r, config, item); err != nil {
			return err
		}
	}
	if !snapshot.Expiry.After(time.Now()) {
		return fmt.Errorf("Microsoft authority snapshot expired during validation")
	}
	return nil
}

func (c *CollaborationConnector) microsoftAbsent(ctx context.Context, r Request, config CollaborationConfig, ids []string) error {
	fresh := r
	fresh.Preview = false
	fresh.RetrySourceKeys = nil
	// A later absence proof may observe a newer cursor than the publication.
	inventory, err := c.scanMicrosoftInventory(ctx, fresh, config, false)
	if err != nil {
		return err
	}
	if !inventory.Authoritative {
		return ErrInventoryIncomplete
	}
	present := map[string]Item{}
	for _, item := range inventory.Objects {
		present[item.ID] = item
	}
	quarantined := map[string]Item{}
	if c.microsoftCoverage != nil && c.microsoftCoverage.Selection == c.hydrationSelection(r) {
		for _, entry := range c.microsoftCoverage.Entries {
			if microsoftCoverageReasonValid(entry.Reason) {
				quarantined[entry.Item.ID] = entry.Item
			}
		}
	}
	prefix := microsoftRecordID(r, config, "")
	for _, id := range ids {
		if !strings.HasPrefix(id, prefix) {
			return ErrInvalidInput
		}
		suffix := strings.TrimPrefix(id, prefix)
		decoded, err := url.PathUnescape(suffix)
		if err != nil || !microsoftID(decoded) || url.PathEscape(decoded) != suffix {
			return ErrInvalidInput
		}
		if current, exists := present[id]; exists && !microsoftSameContent(current, quarantined[id]) {
			return ErrInventoryIncomplete
		}
	}
	return nil
}

// AuthorizeMicrosoftRoot proves current snapshot authority and selected-root
// access without per-item reads. Trusted operators may use it for the frequent
// tier of an audit only when they separately enforce bounded per-item freshness.
// AuthorizeInventory keeps its full per-item semantics.
func (c *CollaborationConnector) AuthorizeMicrosoftRoot(ctx context.Context, r Request) error {
	if c.ProviderName != ProviderMicrosoft365 {
		return ErrInvalidInput
	}
	if err := c.Validate(ctx, r); err != nil {
		return err
	}
	config, err := decodeSourceConfig[CollaborationConfig](r.Config)
	if err != nil {
		return err
	}
	return c.authorizeMicrosoft(microsoftAuditContext(ctx), r, config, nil)
}
