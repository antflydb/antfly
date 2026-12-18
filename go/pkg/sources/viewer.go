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
	"errors"
	"net/http"
	"net/url"
	"slices"
	"sync"
)

// ViewerItem carries only immutable identity and revision evidence from a
// trusted publication. No query, snippets or viewer tokens cross this boundary.
type ViewerItem struct {
	Provider, FileID, DriveID, Revision, ContentRevision, ETag string
}

// ViewerAuthorizer binds one viewer for one search. The result is positional.
// Any error or incomplete response discards the entire source page.
type ViewerAuthorizer func(context.Context, []ViewerItem) ([]bool, error)

// DriveViewer binds delegated credentials to the configured drive. The host
// selects the authenticated user's connector, never the ingestion credential.
func (c *CollaborationConnector) DriveViewer(cfg CollaborationConfig) ViewerAuthorizer {
	return func(ctx context.Context, items []ViewerItem) ([]bool, error) {
		if len(items) > maxWindow || c == nil || cfg.Resource != "drive" {
			return nil, ErrInvalidInput
		}
		var snapshot TokenSnapshot
		switch c.ProviderName {
		case ProviderGoogleWorkspace:
			if !slices.Contains(c.Services, "drive") || c.HTTPClient == nil {
				return nil, ErrInvalidInput
			}
		case ProviderMicrosoft365:
			if !microsoftID(cfg.DriveID) {
				return nil, ErrInvalidInput
			}
			var err error
			snapshot, err = c.microsoftOperationSnapshot(ctx, cfg)
			if err != nil {
				return nil, err
			}
		default:
			return nil, ErrInvalidInput
		}
		allowed := make([]bool, len(items))
		errs := make([]error, len(items))
		var wg sync.WaitGroup
		workers := min(4, len(items))
		for start := 0; start < workers; start++ {
			wg.Go(func() {
				for i := start; i < len(items); i += workers {
					if ctx.Err() != nil {
						return
					}
					v := items[i]
					if v.Provider != c.ProviderName || v.Revision == "" {
						continue
					}
					var err error
					switch c.ProviderName {
					case ProviderGoogleWorkspace:
						if !googleFileID(v.FileID) || v.DriveID != cfg.SharedDriveID {
							continue
						}
						err = c.checkDriveContentAccess(ctx, v.FileID, v.Revision)
					case ProviderMicrosoft365:
						if !microsoftID(v.FileID) || v.DriveID != cfg.DriveID || v.ETag == "" || v.ContentRevision == "" {
							continue
						}
						err = c.checkMicrosoftViewer(ctx, snapshot, v)
					}
					var g *GoogleHTTPError
					var m *ProviderHTTPError
					var changed *RevisionChangedError
					switch {
					case err == nil:
						allowed[i] = true
					case errors.Is(err, ErrInvalidInput), errors.As(err, &changed):
					case errors.As(err, &g) && g.RateLimited(), errors.As(err, &m) && m.Status == 429:
						errs[i] = &SearchFailure{Code: "throttled"}
						return
					case errors.As(err, &g) && (g.Status == 403 || g.Status == 404):
					case errors.As(err, &m) && (m.Status == 403 || m.Status == 404):
					default:
						errs[i] = err
					}
				}
			})
		}
		wg.Wait()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		for _, err := range errs {
			if err != nil {
				return nil, err
			}
		}
		return allowed, nil
	}
}

func (c *CollaborationConnector) checkMicrosoftViewer(ctx context.Context, snapshot TokenSnapshot, v ViewerItem) error {
	// A visible metadata record alone does not prove content access. Check the
	// download grant without following or retaining the preauthenticated URL.
	resp, err := c.microsoftGraphResponse(ctx, snapshot, "/drives/"+url.PathEscape(v.DriveID)+"/items/"+url.PathEscape(v.FileID)+"/content")
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		return microsoftResponseError(resp)
	}
	item, err := c.microsoftItem(ctx, snapshot, v.DriveID, v.FileID)
	if err != nil {
		return err
	}
	version, err := microsoftContentRevision(item)
	if err != nil || item.ETag != v.ETag || version != v.ContentRevision {
		return ErrInvalidInput
	}
	web, err := microsoftWebURL(item.WebURL)
	if err != nil {
		return err
	}
	_, err = microsoftDownloadURL(resp.Header.Get("Location"), map[string]bool{web.Hostname(): true})
	return err
}
