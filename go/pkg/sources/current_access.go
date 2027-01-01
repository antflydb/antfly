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
	"net/url"
	"time"
)

// Metadata visibility and content permission are separate Drive capabilities.
// An empty revision authorizes a retained snapshot without requiring a content
// refresh merely because the remote document was edited since publication.
func (c *CollaborationConnector) checkDriveContentAccess(ctx context.Context, id, revision string) error {
	return c.drive().checkDriveContentAccess(ctx, c.HTTPClient, id, revision)
}

// AuthorizeInventory renews only authority for an already published snapshot.
// It never reads normalized blobs or downloads/extracts content, and it permits
// remote edits while preserving the published content revision until the next sync.
func (c *CollaborationConnector) AuthorizeInventory(ctx context.Context, r Request, inventory Inventory) error {

	var policy struct {
		TTL int `json:"permission_ttl_seconds"`
	}
	if err := json.Unmarshal(r.Config, &policy); err != nil {
		return ErrInvalidInput
	}
	if policy.TTL == 0 {
		policy.TTL = 900
		if c.ProviderName == ProviderMicrosoft365 {
			policy.TTL = 3600
		}
	}
	if policy.TTL < 60 || policy.TTL > 86400 {
		return ErrInvalidInput
	}
	c.scopeChecks = map[string]time.Time{}
	c.calendarRoles = nil
	c.calendarSelections = nil
	c.observedScopes = nil
	defer c.beginDiscordReadPass()()
	c.accessAuditWindow = time.Duration(policy.TTL) * time.Second
	defer func() { c.accessAuditWindow = 0 }()
	started := time.Now()
	for {
		err := c.authorizeInventoryOnce(ctx, r, inventory)
		if !IsRateLimited(err) {
			return err
		}
		delay := time.Minute
		var cooldown interface{ AntflyRetryAfter() time.Time }
		if errors.As(err, &cooldown) && !cooldown.AntflyRetryAfter().IsZero() {
			delay = time.Until(cooldown.AntflyRetryAfter())
			if delay < 0 {
				delay = 0
			}
		}
		// Preserve the provider cooldown for the scheduler when this
		// worker cannot finish the wait within its remaining budget.
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if deadline, ok := ctx.Deadline(); ok && delay >= time.Until(deadline) {
			return err
		}
		if delay >= c.accessAuditWindow-time.Since(started) {
			return err
		}
		if c.accessWait != nil {
			if err := c.accessWait(ctx, delay); err != nil {
				return err
			}
		} else {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
}
func (c *CollaborationConnector) authorizeInventoryOnce(ctx context.Context, r Request, inventory Inventory) error {
	if err := c.Validate(ctx, r); err != nil {
		return err
	}
	config, err := decodeSourceConfig[CollaborationConfig](r.Config)
	if err != nil {
		return err
	}
	if c.ProviderName == ProviderMicrosoft365 {
		return c.authorizeMicrosoft(microsoftAuditContext(ctx), r, config, inventory.Objects)
	}
	if c.ProviderName == ProviderGoogleWorkspace && config.Resource == "drive" {
		client, _, err := driveContentClient(c.HTTPClient)
		if err != nil {
			return err
		}
		if err := c.checkedAuthority("drive-folder/"+config.FolderID, func() error {
			var folder struct {
				ID           string `json:"id"`
				Capabilities struct {
					CanListChildren bool `json:"canListChildren"`
				} `json:"capabilities"`
			}
			if err := c.drive().get(ctx, client, "/files/"+url.PathEscape(config.FolderID)+"?fields=id,capabilities(canListChildren)&supportsAllDrives=true", &folder); err != nil {
				return err
			}
			if folder.ID == "" || !folder.Capabilities.CanListChildren {
				return fmt.Errorf("%w: Drive folder listing access revoked", ErrInvalidInput)
			}
			return nil
		}); err != nil {
			return err
		}
		for _, item := range inventory.Objects {
			id := configString(item.Metadata, "file_id")
			if time.Since(c.scopeChecks["drive/"+id]) > c.accessCheckWindow() {
				if err := c.checkDriveContentAccess(ctx, id, ""); err != nil {
					return err
				}
				c.scopeChecks["drive/"+id] = time.Now()
			}
		}
		return nil
	}
	if c.ProviderName == ProviderGoogleWorkspace && config.Resource == "gmail" && len(inventory.Objects) != 0 {
		// A mailbox grant alone cannot renew deleted or de-selected mail.
		// Check parent IDs (also for attachments) against a live listing
		// with exactly the ingestion label filters. New mail is harmless.
		var account string
		// Check every retained identity before reporting a changed selection,
		// including when the mailbox or selected label is now empty.
		parents := make(map[string]struct{}, len(inventory.Objects))
		for _, item := range inventory.Objects {
			var ref collaborationRef
			if json.Unmarshal([]byte(configString(item.Metadata, "acquisition")), &ref) != nil ||
				ref.Resource != "gmail" || ref.Container == "" || (account != "" && ref.Container != account) || !googleFileID(ref.ID) {
				return ErrInvalidInput
			}
			if r.SourceNamespace != "" {
				id, _ := c.collaborationIdentity(r.SourceNamespace, ref)
				if item.ID != id {
					return ErrInvalidInput
				}
			}
			account = ref.Container
			parents[gmailSelectionKey(account, ref.ID)] = struct{}{}
		}
		return c.checkGmailParents(ctx, config, acquisitionKey(account), parents)
	}
	for _, item := range inventory.Objects {
		var ref collaborationRef
		if json.Unmarshal([]byte(configString(item.Metadata, "acquisition")), &ref) != nil {
			return ErrInvalidInput
		}
		if err := c.authorizeCurrent(ctx, config, ref, item, false); err != nil {
			return err
		}
	}
	// Empty inventories retain selected-container grant checks too.
	switch c.ProviderName {
	case ProviderSlack:
		for _, id := range config.ChannelIDs {
			key := refKey(ProviderSlack, id, "")
			if time.Since(c.scopeChecks[key]) > c.accessCheckWindow() {
				if err := c.slackScope(ctx, config, id); err != nil {
					return err
				}
				c.scopeChecks[key] = time.Now()
			}
		}
	case ProviderDiscord:
		for _, id := range config.ChannelIDs {
			key := refKey(ProviderDiscord, id, "")
			if time.Since(c.scopeChecks[key]) > c.accessCheckWindow() {
				if err := c.discordScope(ctx, config, id); err != nil {
					return err
				}
				c.scopeChecks[key] = time.Now()
			}
		}
	case ProviderGoogleWorkspace:
		if config.Resource == "gmail" {
			if err := c.checkGmailContentAccess(ctx); err != nil {
				return err
			}
			if err := c.checkedAuthority("gmail-account", func() error { _, err := c.gmailAccount(ctx); return err }); err != nil {
				return err
			}
			for _, label := range config.LabelIDs {
				if err := c.checkedAuthority("gmail-label/"+label, func() error { var value any; return c.get(ctx, "gmail", "/labels/"+url.PathEscape(label), &value) }); err != nil {
					return err
				}
			}
		} else {
			for _, id := range config.CalendarIDs {
				if _, err := c.calendarID(ctx, id); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (c *CollaborationConnector) checkedAuthority(key string, check func() error) error {
	if c.scopeChecks == nil {
		c.scopeChecks = map[string]time.Time{}
	}
	if time.Since(c.scopeChecks[key]) <= c.accessCheckWindow() {
		return nil
	}
	if err := check(); err != nil {
		return err
	}
	c.scopeChecks[key] = time.Now()
	return nil
}

// Discovery can lose a parent before the application has an inventory to
// checkpoint. Keep only its opaque identity in this acquisition. A retry
// must resolve it first, before a cursor fallback can select a new parent.
type gmailParentCheck struct {
	Account string `json:"account_key"`
	Parent  string `json:"parent_key"`
}

func (c *CollaborationConnector) pendingGmailParent(ctx context.Context, config CollaborationConfig, key string, change *ParentChangeError) error {
	var pending gmailParentCheck
	if change != nil {
		pending = gmailParentCheck{Account: acquisitionKey(change.account), Parent: change.SelectionKey()}
		if c.Cache != nil {
			raw, err := json.Marshal(pending)
			if err != nil {
				return err
			}
			if err := saveAcquisitionState(ctx, c.Cache, key, raw); err != nil {
				return err
			}
		}
	} else {
		raw, found, err := c.Cache.Load(ctx, key)
		if err != nil || !found {
			return err
		}
		if json.Unmarshal(raw, &pending) != nil || !validContentSHA(pending.Account) || !validContentSHA(pending.Parent) {
			return ErrInventoryIncomplete
		}
	}
	if err := c.checkGmailParents(ctx, config, pending.Account, map[string]struct{}{pending.Parent: {}}); err != nil {
		return err
	}
	if change != nil {
		return change
	}
	// The failed parent is still selected. An unrelated removal must not
	// turn this unconfirmed failure into an automatic inventory refresh.
	return ErrInventoryIncomplete
}

// checkGmailParents consumes a private set of required message keys. Both
// discovery and publication audits need a live, complete view of the same
// account, labels and content grant. No acquisition cache or preview limit
// applies. A partial listing can never establish that a message disappeared.
func (c *CollaborationConnector) checkGmailParents(ctx context.Context, config CollaborationConfig, accountKey string, parents map[string]struct{}) error {
	live := *c
	live.Cache = nil
	live.scopeChecks = nil
	config.preview = false
	if err := live.checkGmailContentAccess(ctx); err != nil {
		return err
	}
	current, err := live.gmailAccount(ctx)
	if err != nil {
		return err
	}
	if acquisitionKey(current) != accountKey {
		return ErrInvalidInput
	}
	if err := live.visitGmailSelection(ctx, config, func(id string) {
		delete(parents, gmailSelectionKey(current, id))
	}); err != nil {
		return err
	}
	if len(parents) == 0 {
		return nil
	}
	return &SelectionChangeError{missing: parents}
}

// Gmail search is unavailable to gmail.metadata credentials. A one-result,
// ID-only query proves content scope even for an empty mailbox, without reading
// message bodies or trusting persisted consent/token metadata. Never cache the
// HTTP response; share only successful proof within this bounded operation.
func (c *CollaborationConnector) checkGmailContentAccess(ctx context.Context) error {
	return c.checkedAuthority("gmail-content", func() error {
		live := *c
		live.Cache = nil
		var result struct {
			Messages []struct {
				ID string `json:"id"`
			} `json:"messages"`
		}
		return live.get(ctx, "gmail", "/messages?"+url.Values{"q": {"in:anywhere"}, "maxResults": {"1"}, "fields": {"messages/id"}, "includeSpamTrash": {"true"}}.Encode(), &result)
	})
}
