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
	"net/http"
	"net/url"
	"time"
)

// MicrosoftTakeoverProof is fresh selection/access evidence for a trusted host.
// It is not a publication grant. The host must fence the exact connection,
// credential generation, source declaration and expiry when applying a takeover,
// and acquire/revalidate content before publication.
type MicrosoftTakeoverProof struct {
	Inventory            Inventory
	TenantID, ObjectID   string
	CredentialGeneration int64
	ExpiresAt            time.Time
}

// InspectMicrosoftTakeover checks the pinned drive/root under the replacement
// account with a full baseline and per-file metadata/ancestry checks. It neither
// downloads content nor stages graph state, publishes, or mutates configuration.
func (c *CollaborationConnector) InspectMicrosoftTakeover(ctx context.Context, r Request, expectedTenant string) (MicrosoftTakeoverProof, error) {
	if c.ProviderName != ProviderMicrosoft365 || expectedTenant == "" || r.Mode != ImportModeSource || r.Preview || len(r.RetrySourceKeys) > 0 {
		return MicrosoftTakeoverProof{}, ErrInvalidInput
	}
	if err := c.Validate(ctx, r); err != nil {
		return MicrosoftTakeoverProof{}, err
	}
	config, err := decodeSourceConfig[CollaborationConfig](r.Config)
	if err != nil {
		return MicrosoftTakeoverProof{}, err
	}
	if config.MaxObjects != 0 {
		return MicrosoftTakeoverProof{}, ErrInvalidInput
	}
	token, err := c.microsoftOperationSnapshot(microsoftAuditContext(ctx), config)
	if err != nil {
		return MicrosoftTakeoverProof{}, err
	}
	if token.TenantID != expectedTenant {
		return MicrosoftTakeoverProof{}, ErrInvalidInput
	}
	isolated := *c
	isolated.microsoftDelta = nil
	isolated.microsoftCoverage = nil
	isolated.AccessTokenSnapshot = func(context.Context) (TokenSnapshot, error) { return token, nil }
	inventory, err := isolated.microsoftInventory(ctx, r, config)
	if err != nil {
		return MicrosoftTakeoverProof{}, err
	}
	if !inventory.Authoritative || inventory.AdditiveOnly {
		return MicrosoftTakeoverProof{}, ErrInventoryIncomplete
	}
	if err := isolated.authorizeMicrosoft(ctx, r, config, inventory.Objects); err != nil {
		return MicrosoftTakeoverProof{}, err
	}
	return MicrosoftTakeoverProof{Inventory: inventory, TenantID: token.TenantID, ObjectID: token.ObjectID, CredentialGeneration: token.CredentialGeneration, ExpiresAt: token.Expiry}, nil
}

// ReuseMicrosoftExtraction transfers one matching extraction between private
// stores after fresh replacement-account access/revision checks. The trusted
// host must supply only the same source's accepted prior item/store and enforce
// same-tenant takeover admission. This never borrows old publication authority.
// A false result is a cache miss: normal acquisition must obtain current bytes.
func (c *CollaborationConnector) ReuseMicrosoftExtraction(ctx context.Context, r Request, current, previous Item, from AcquisitionContentStore) (Item, bool, error) {
	if c.ProviderName != ProviderMicrosoft365 || c.ContentStore == nil || from == nil || r.Mode != ImportModeSource || r.Preview || len(r.RetrySourceKeys) > 0 {
		return Item{}, false, ErrInvalidInput
	}
	if err := c.Validate(ctx, r); err != nil {
		return Item{}, false, err
	}
	config, err := decodeSourceConfig[CollaborationConfig](r.Config)
	if err != nil {
		return Item{}, false, err
	}
	if config.MaxObjects != 0 {
		return Item{}, false, ErrInvalidInput
	}
	if !microsoftSameContent(current, previous) || !ValidContentRef(previous.ContentRef) {
		return Item{}, false, nil
	}
	if err := c.microsoftVerifyHydrationItem(ctx, r, config, current); err != nil {
		return Item{}, false, err
	}
	// A metadata-readable file may still deny delegated content access for the
	// replacement account. Obtain a fresh capability but never follow or retain it.
	snapshot, err := c.microsoftOperationSnapshot(ctx, config)
	if err != nil {
		return Item{}, false, err
	}
	response, err := c.microsoftGraphResponse(ctx, snapshot, "/drives/"+url.PathEscape(config.DriveID)+"/items/"+url.PathEscape(configString(current.Metadata, "file_id"))+"/content")
	if err != nil {
		return Item{}, false, err
	}
	response.Body.Close()
	if response.StatusCode != http.StatusFound {
		return Item{}, false, microsoftResponseError(response)
	}
	origin, err := microsoftWebURL(current.URL)
	if err != nil {
		return Item{}, false, err
	}
	if _, err := microsoftDownloadURL(response.Header.Get("Location"), map[string]bool{origin.Hostname(): true}); err != nil {
		return Item{}, false, err
	}
	if !snapshot.Expiry.After(time.Now()) {
		return Item{}, false, ErrInvalidInput
	}
	retained := *c
	retained.ContentStore = from
	text, found, err := retained.microsoftRetainedText(ctx, r, &current, previous.ContentRef, false)
	if err != nil || !found {
		return Item{}, false, err
	}
	if err := c.microsoftVerifyHydrationItem(ctx, r, config, current); err != nil {
		return Item{}, false, err
	}
	// Always save in the destination scope, even when the content-addressed
	// envelope has the same digest as the original store's object.
	item, err := c.microsoftRetainText(ctx, r, current, text, "")
	return item, err == nil, err
}
