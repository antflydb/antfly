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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"
)

// MicrosoftBrowserTarget is a sanitized browser path, not a fetch destination.
// Only the fixed Graph origin is contacted when resolving it.
type MicrosoftBrowserTarget struct{ Host, Path string }

// ErrMicrosoftSharingLink identifies a link that must first be opened in the
// browser. The resolver never follows opaque sharing tokens or short links.
var ErrMicrosoftSharingLink = fmt.Errorf("%w: open the link, then copy the address bar", ErrInvalidInput)

func ParseMicrosoftSourceURL(raw string) (MicrosoftBrowserTarget, error) {
	invalid := func() (MicrosoftBrowserTarget, error) {
		return MicrosoftBrowserTarget{}, fmt.Errorf("%w: paste a SharePoint site, library or folder path link", ErrInvalidInput)
	}
	if raw == "" || len(raw) > 8192 || strings.TrimSpace(raw) != raw {
		return invalid()
	}
	for _, r := range raw {
		if unicode.IsControl(r) {
			return invalid()
		}
	}
	original, err := url.Parse(raw)
	if err != nil {
		return invalid()
	}
	if original.Scheme == "https" && original.Host == "1drv.ms" && original.User == nil {
		return MicrosoftBrowserTarget{}, ErrMicrosoftSharingLink
	}
	u, err := microsoftWebURL(raw)
	if err != nil {
		return invalid()
	}
	query, err := url.ParseQuery(original.RawQuery)
	if err != nil {
		return invalid()
	}
	path := u.Path
	if strings.HasPrefix(path, "/:f:/r/") {
		path = strings.TrimPrefix(path, "/:f:/r")
	} else if strings.HasPrefix(path, "/:") {
		return MicrosoftBrowserTarget{}, ErrMicrosoftSharingLink
	}
	if strings.EqualFold(path[strings.LastIndex(path, "/")+1:], "AllItems.aspx") {
		values := query["id"]
		if len(values) != 1 || !strings.HasPrefix(values[0], "/") || strings.HasPrefix(values[0], "//") {
			return invalid()
		}
		path = values[0]
	}
	path = strings.TrimSuffix(path, "/")
	if path == "" {
		path = "/"
	}
	if !strings.HasPrefix(path, "/") || strings.ContainsAny(path, "\\?#\x00") || strings.Contains(path, "//") || strings.Contains(path, "%") {
		return invalid()
	}
	parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if len(parts) > 64 {
		return invalid()
	}
	for _, part := range parts {
		if part == "." || part == ".." {
			return invalid()
		}
		for _, r := range part {
			if unicode.IsControl(r) {
				return invalid()
			}
		}
	}
	return MicrosoftBrowserTarget{Host: u.Host, Path: path}, nil
}

func microsoftEscapePath(path string) string {
	parts := strings.Split(path, "/")
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	return strings.Join(parts, "/")
}
func microsoftPathWithin(parent, child string) bool {
	return child == parent || strings.HasPrefix(child, strings.TrimSuffix(parent, "/")+"/")
}

type MicrosoftLibrary struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	WebURL    string `json:"webUrl"`
	DriveType string `json:"driveType"`
}
type MicrosoftSelection struct {
	Config       CollaborationConfig `json:"config"`
	Name         string              `json:"name"`
	Libraries    []MicrosoftLibrary  `json:"libraries,omitempty"`
	NeedsLibrary bool                `json:"needs_library,omitempty"`
}

func (c *CollaborationConnector) microsoftSelectionJSON(ctx context.Context, snapshot TokenSnapshot, path string, out any) error {
	response, err := c.microsoftGraphResponse(ctx, snapshot, path)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return microsoftResponseError(response)
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, 2<<20+1))
	if err != nil || len(raw) > 2<<20 || json.Unmarshal(raw, out) != nil {
		return ErrInventoryIncomplete
	}
	return nil
}

// ResolveMicrosoftURL pins IDs under current delegated authority. Site links
// return an explicit library choice; no arbitrary default library is selected.
func (c *CollaborationConnector) ResolveMicrosoftURL(ctx context.Context, raw string) (MicrosoftSelection, error) {
	if c.ProviderName != ProviderMicrosoft365 {
		return MicrosoftSelection{}, ErrInvalidInput
	}
	target, err := ParseMicrosoftSourceURL(raw)
	if err != nil {
		return MicrosoftSelection{}, err
	}
	snapshot, err := c.microsoftSnapshot(ctx, true)
	if err != nil {
		return MicrosoftSelection{}, err
	}
	var site struct {
		ID     string `json:"id"`
		WebURL string `json:"webUrl"`
		Name   string `json:"displayName"`
	}
	parts := strings.Split(strings.Trim(target.Path, "/"), "/")
	if len(parts) > 16 {
		return MicrosoftSelection{}, fmt.Errorf("%w: site path resolution depth exceeded", ErrInvalidInput)
	}
	found := false
	for depth := len(parts); depth >= 0; depth-- {
		candidate := "/" + strings.Join(parts[:depth], "/")
		endpoint := "/sites/" + target.Host + ":" + microsoftEscapePath(candidate) + "?$select=id,webUrl,displayName"
		if err = c.microsoftSelectionJSON(ctx, snapshot, endpoint, &site); err != nil {
			var provider *ProviderHTTPError
			if errors.As(err, &provider) && provider.Status == 404 {
				continue
			}
			return MicrosoftSelection{}, err
		}
		canonical, parseErr := microsoftWebURL(site.WebURL)
		if parseErr != nil || !microsoftID(site.ID) || canonical.Host != target.Host || strings.TrimSuffix(canonical.Path, "/") != strings.TrimSuffix(candidate, "/") {
			return MicrosoftSelection{}, ErrInventoryIncomplete
		}
		found = true
		break
	}
	if !found {
		return MicrosoftSelection{}, &ProviderHTTPError{Provider: ProviderMicrosoft365, Status: 404, Code: "site_not_found"}
	}
	siteWeb, _ := microsoftWebURL(site.WebURL)
	result := MicrosoftSelection{Name: site.Name, Config: CollaborationConfig{Resource: "drive", SiteID: site.ID}}
	next := "/sites/" + url.PathEscape(site.ID) + "/drives?$select=id,name,webUrl,driveType"
	seen := map[string]bool{}
	for next != "" {
		if seen[next] || len(seen) >= 32 {
			return MicrosoftSelection{}, ErrInventoryIncomplete
		}
		seen[next] = true
		var page struct {
			Value []MicrosoftLibrary `json:"value"`
			Next  string             `json:"@odata.nextLink"`
		}
		if err = c.microsoftSelectionJSON(ctx, snapshot, next, &page); err != nil {
			return MicrosoftSelection{}, err
		}
		if page.Value == nil {
			return MicrosoftSelection{}, ErrInventoryIncomplete
		}
		for _, library := range page.Value {
			web, parseErr := microsoftWebURL(library.WebURL)
			if parseErr != nil || !microsoftID(library.ID) || web.Host != target.Host || !microsoftPathWithin(siteWeb.Path, web.Path) || library.DriveType != "documentLibrary" {
				return MicrosoftSelection{}, ErrInventoryIncomplete
			}
			library.WebURL = web.String()
			result.Libraries = append(result.Libraries, library)
			if len(result.Libraries) > 1000 {
				return MicrosoftSelection{}, ErrInventoryIncomplete
			}
		}
		next = ""
		if page.Next != "" {
			checked, checkErr := microsoftGraphURL(c.microsoftGraphBase(), page.Next)
			if checkErr != nil {
				return MicrosoftSelection{}, checkErr
			}
			next = strings.TrimPrefix(checked, c.microsoftGraphBase())
		}
	}
	siteURL, _ := microsoftWebURL(site.WebURL)
	if strings.TrimSuffix(siteURL.Path, "/") == strings.TrimSuffix(target.Path, "/") {
		result.NeedsLibrary = true
		return result, nil
	}
	selected := -1
	longest := -1
	for i, library := range result.Libraries {
		web, _ := microsoftWebURL(library.WebURL)
		if microsoftPathWithin(web.Path, target.Path) {
			if len(web.Path) == longest {
				return MicrosoftSelection{}, ErrInventoryIncomplete
			}
			if len(web.Path) > longest {
				selected = i
				longest = len(web.Path)
			}
		}
	}
	if selected < 0 {
		return MicrosoftSelection{}, fmt.Errorf("%w: link does not identify a document library", ErrInvalidInput)
	}
	library := result.Libraries[selected]
	web, _ := microsoftWebURL(library.WebURL)
	relative := strings.TrimPrefix(target.Path, strings.TrimSuffix(web.Path, "/"))
	endpoint := "/drives/" + url.PathEscape(library.ID) + "/root"
	if relative != "" && relative != "/" {
		endpoint += ":" + microsoftEscapePath(relative)
	}
	endpoint += "?$select=id,name,webUrl,folder,file,parentReference"
	var folder microsoftDriveItem
	if err = c.microsoftSelectionJSON(ctx, snapshot, endpoint, &folder); err != nil {
		return MicrosoftSelection{}, err
	}
	canonical, err := microsoftWebURL(folder.WebURL)
	if err != nil || !microsoftID(folder.ID) || folder.Folder == nil || folder.File != nil || canonical.Host != target.Host || strings.TrimSuffix(canonical.Path, "/") != strings.TrimSuffix(target.Path, "/") {
		return MicrosoftSelection{}, ErrInventoryIncomplete
	}
	result.Name = folder.Name
	result.Config.DriveID = library.ID
	result.Config.FolderItemID = folder.ID
	result.Config.SourceURL = canonical.String()
	result.Libraries = nil
	if err = c.microsoftRootAccess(ctx, snapshot, result.Config); err != nil {
		return MicrosoftSelection{}, err
	}
	return result, nil
}

// ResolveMicrosoftOneDrive selects only the current user's own business drive.
// It never uses site discovery or broadens the delegated permission request.
func (c *CollaborationConnector) ResolveMicrosoftOneDrive(ctx context.Context) (MicrosoftSelection, error) {
	if c.ProviderName != ProviderMicrosoft365 {
		return MicrosoftSelection{}, ErrInvalidInput
	}
	snapshot, err := c.microsoftSnapshot(ctx, false)
	if err != nil {
		return MicrosoftSelection{}, err
	}
	var drive MicrosoftLibrary
	if err = c.microsoftSelectionJSON(ctx, snapshot, "/me/drive?$select=id,name,webUrl,driveType", &drive); err != nil {
		return MicrosoftSelection{}, err
	}
	driveURL, err := microsoftWebURL(drive.WebURL)
	if err != nil || !microsoftID(drive.ID) || drive.DriveType != "business" || !strings.HasSuffix(driveURL.Host, "-my.sharepoint.com") {
		return MicrosoftSelection{}, ErrInventoryIncomplete
	}
	var root microsoftDriveItem
	if err = c.microsoftSelectionJSON(ctx, snapshot, "/drives/"+url.PathEscape(drive.ID)+"/root?$select=id,name,webUrl,folder,file,root,parentReference", &root); err != nil {
		return MicrosoftSelection{}, err
	}
	rootURL, err := microsoftWebURL(root.WebURL)
	if err != nil || !microsoftID(root.ID) || root.Folder == nil || root.File != nil || root.Root == nil || (root.Parent.DriveID != "" && root.Parent.DriveID != drive.ID) || rootURL.Host != driveURL.Host || strings.TrimSuffix(rootURL.Path, "/") != strings.TrimSuffix(driveURL.Path, "/") {
		return MicrosoftSelection{}, ErrInventoryIncomplete
	}
	config := CollaborationConfig{Resource: "drive", DriveID: drive.ID, FolderItemID: root.ID, SourceURL: rootURL.String()}
	if err = c.microsoftRootAccess(ctx, snapshot, config); err != nil {
		return MicrosoftSelection{}, err
	}
	if !snapshot.Expiry.After(time.Now()) {
		return MicrosoftSelection{}, fmt.Errorf("Microsoft authority snapshot expired during resolution")
	}
	return MicrosoftSelection{Name: drive.Name, Config: config}, nil
}
