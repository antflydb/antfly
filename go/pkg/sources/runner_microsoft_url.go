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
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
)

type microsoftURLPin struct {
	Version                                                int
	SourceID, Endpoint, Table, Connection, ConnectionHash  string
	URL, TenantID, ObjectID, SiteID, DriveID, FolderItemID string
}

// Called under the runner state lock, before catalog or destination writes.
// No bearer, query parameters or extracted content is persisted in these pins.
func (r *Runner) resolveMicrosoftURLs(ctx context.Context) error {
	next := append([]Source(nil), r.Profile.Sources...)
	for i, source := range next {
		if r.SourceID != "" && source.ID != r.SourceID {
			continue
		}
		pinPath := filepath.Join(r.StateDir, source.ID+".microsoft-url.json")
		var prior microsoftURLPin
		err := loadJSON(pinPath, &prior, 64<<10)
		exists := err == nil
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("load Microsoft URL pin for %s: %w", source.ID, err)
		}
		if source.URL == "" {
			if exists {
				return fmt.Errorf("source %s has a pinned Microsoft URL; use a new source identity to change its selection", source.ID)
			}
			continue
		}
		connection := r.Profile.Connections[source.Connection]
		if connection.Provider != ProviderMicrosoft365 {
			return fmt.Errorf("source %s: url selection requires Microsoft 365", source.ID)
		}
		target, err := ParseMicrosoftSourceURL(source.URL)
		if err != nil {
			return fmt.Errorf("source %s: %w", source.ID, err)
		}
		canonical := (&url.URL{Scheme: "https", Host: target.Host, Path: target.Path}).String()
		identityConnection := connection
		identityConnection.Services = nil // Consent expansion does not retarget an account.
		connectionJSON, err := json.Marshal(identityConnection)
		if err != nil {
			return err
		}
		connectionHash := fmt.Sprintf("%x", sha256.Sum256(connectionJSON))
		if exists && (prior.Version != 1 || prior.SourceID != source.ID || prior.Endpoint != r.Profile.Endpoint || prior.Table != source.Table || prior.Connection != source.Connection || prior.ConnectionHash != connectionHash || prior.URL != canonical) {
			return fmt.Errorf("source %s: Microsoft URL pin belongs to a different selection or destination; create a new source", source.ID)
		}
		connector, err := r.Factory(ctx, connection)
		if err != nil {
			return err
		}
		microsoft, ok := connector.(*CollaborationConnector)
		if !ok || microsoft.ProviderName != ProviderMicrosoft365 {
			return fmt.Errorf("source %s: Microsoft authority-capable connector required", source.ID)
		}
		// Reject account replacement before asking the provider to resolve a path.
		if exists && (prior.TenantID != microsoft.MicrosoftTenantID || prior.ObjectID != microsoft.MicrosoftObjectID) {
			return fmt.Errorf("source %s: Microsoft account changed; create a new connection and source", source.ID)
		}
		selection, err := microsoft.ResolveMicrosoftURL(ctx, canonical)
		if err != nil {
			// A renamed URL can stop resolving while the pinned selection is
			// still readable. Withdraw only on denial of the pinned authority.
			if exists && microsoftConfirmedDenial(err) {
				config := CollaborationConfig{SiteID: prior.SiteID, DriveID: prior.DriveID, FolderItemID: prior.FolderItemID}
				if validateMicrosoftConfig(config) == nil {
					denial := microsoft.authorizeMicrosoft(microsoftAuditContext(ctx), Request{}, config, nil)
					if microsoftConfirmedDenial(denial) {
						return errors.Join(denial, r.withdrawMicrosoftBinding(ctx, source, "microsoft_access_denied"))
					}
				}
			}
			return fmt.Errorf("source %s URL resolution: %w", source.ID, err)
		}
		if selection.NeedsLibrary {
			return fmt.Errorf("source %s: URL identifies a site; choose a document library or folder link", source.ID)
		}
		if err := validateMicrosoftConfig(selection.Config); err != nil {
			return err
		}
		current := microsoftURLPin{Version: 1, SourceID: source.ID, Endpoint: r.Profile.Endpoint, Table: source.Table, Connection: source.Connection, ConnectionHash: connectionHash, URL: canonical, TenantID: microsoft.MicrosoftTenantID, ObjectID: microsoft.MicrosoftObjectID, SiteID: selection.Config.SiteID, DriveID: selection.Config.DriveID, FolderItemID: selection.Config.FolderItemID}
		if exists && current != prior {
			return fmt.Errorf("source %s: Microsoft URL now resolves to different content; the pinned selection was not changed", source.ID)
		}
		config := map[string]any{}
		if len(source.Config) > 0 {
			if err := decodeJSONExact(source.Config, &config); err != nil || config == nil {
				return fmt.Errorf("source %s: invalid Microsoft config", source.ID)
			}
		}
		fields := map[string]string{"resource": "drive", "site_id": current.SiteID, "drive_id": current.DriveID, "folder_item_id": current.FolderItemID, "source_url": selection.Config.SourceURL}
		for field, value := range fields {
			if configured, ok := config[field]; ok && configured != "" && configured != value {
				return fmt.Errorf("source %s: configured %s differs from URL selection", source.ID, field)
			}
			if value != "" {
				config[field] = value
			}
		}
		resolved, err := json.Marshal(config)
		if err != nil {
			return err
		}
		decoded, err := decodeSourceConfig[CollaborationConfig](resolved)
		if err != nil {
			return err
		}
		if err := validateMicrosoftConfig(decoded); err != nil {
			return err
		}
		if !exists {
			if err := writeJSON(pinPath, current, 64<<10); err != nil {
				return fmt.Errorf("persist Microsoft URL selection: %w", err)
			}
		}
		next[i].URL = canonical
		next[i].Config = resolved
	}
	r.Profile.Sources = next
	return nil
}
