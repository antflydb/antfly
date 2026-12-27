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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"
)

func microsoftSameContent(a, b Item) bool {
	return a.ID == b.ID && a.SourceKind == ProviderMicrosoft365 && b.SourceKind == ProviderMicrosoft365 &&
		configString(a.Metadata, "drive_id") == configString(b.Metadata, "drive_id") &&
		configString(a.Metadata, "file_id") == configString(b.Metadata, "file_id") &&
		configString(a.Metadata, "content_revision") == configString(b.Metadata, "content_revision") &&
		configString(a.Metadata, "mime_type") == configString(b.Metadata, "mime_type") &&
		configString(a.Metadata, "extraction_version") == configString(b.Metadata, "extraction_version") &&
		strings.EqualFold(filepath.Ext(a.Filename), filepath.Ext(b.Filename))
}

func (c *CollaborationConnector) microsoftContentKey(r Request, item Item) string {
	raw, _ := json.Marshal([]string{item.ID, configString(item.Metadata, "content_revision"), configString(item.Metadata, "mime_type"), strings.ToLower(filepath.Ext(item.Filename))})
	sum := sha256.Sum256(raw)
	return "microsoft-normalized/v1/" + c.hydrationSelection(r) + "/" + hex.EncodeToString(sum[:])
}

// All bytes are private and content addressed. A different extraction version
// or selection is a cache miss; corrupt bytes and mismatched identities fail.
func (c *CollaborationConnector) microsoftRetainedText(ctx context.Context, r Request, item *Item, ref string, exact bool) ([]byte, bool, error) {
	if c.ContentStore == nil || !ValidContentRef(ref) {
		return nil, false, ErrInvalidInput
	}
	raw, found, err := c.ContentStore.Load(ctx, ref)
	if err != nil {
		return nil, false, fmt.Errorf("Microsoft normalized content unavailable")
	}
	if !found {
		return nil, false, nil
	}
	digest := sha256.Sum256(raw)
	if len(raw) > MaxAcquisitionContentBytes || hex.EncodeToString(digest[:]) != ref {
		return nil, false, fmt.Errorf("Microsoft normalized content digest mismatch")
	}
	var envelope hydrationEnvelope
	if json.Unmarshal(raw, &envelope) != nil || envelope.Version != 1 || len(envelope.Inputs) != 1 {
		return nil, false, ErrInvalidInput
	}
	if envelope.Namespace != r.SourceNamespace || envelope.Provider != ProviderMicrosoft365 || envelope.Selection != c.hydrationSelection(r) {
		return nil, false, nil
	}
	input := envelope.Inputs[0]
	if !microsoftSameContent(*item, input.Item) || (exact && (input.Revision != item.Revision || input.Path != item.Path || input.Filename != item.Filename || input.URL != item.URL || input.Size != item.Size)) || input.ReadError != nil || input.Size != int64(len(input.Bytes)) || len(input.Bytes) > maxImportSourceObjectBytes || !utf8.Valid(input.Bytes) || bytes.IndexByte(input.Bytes, 0) >= 0 {
		return nil, false, ErrInvalidInput
	}
	item.OmittedPDFPages = input.OmittedPDFPages
	return input.Bytes, true, nil
}

func (c *CollaborationConnector) microsoftRetainText(ctx context.Context, r Request, item Item, text []byte, existingRef string) (Item, error) {
	item.Metadata = cloneSourceMetadata(item.Metadata)
	delete(item.Metadata, "size_is_upper_bound")
	item.Size = int64(len(text))
	item.ContentRef = ""
	if r.Preview {
		if c.previewInputs == nil {
			c.previewInputs = map[string]Input{}
		}
		if len(c.previewInputs) >= PreviewItemLimit {
			return Item{}, ErrInventoryIncomplete
		}
		c.previewInputs[item.ID] = Input{Item: item, Bytes: text}
		return item, nil
	}
	payload, err := json.Marshal(hydrationEnvelope{Version: 1, Namespace: r.SourceNamespace, Selection: c.hydrationSelection(r), Provider: ProviderMicrosoft365, Inputs: []Input{{Item: item, Bytes: text}}})
	if err != nil || len(payload) > MaxAcquisitionContentBytes {
		return Item{}, ErrInvalidInput
	}
	digest := sha256.Sum256(payload)
	item.ContentRef = hex.EncodeToString(digest[:])
	if item.ContentRef != existingRef {
		if err = c.ContentStore.Save(ctx, item.ContentRef, payload); err != nil {
			return Item{}, fmt.Errorf("Microsoft normalized content save failed")
		}
	}
	if c.Cache != nil {
		raw, _ := json.Marshal(hydrationCheckpoint{Version: 1, Selection: c.hydrationSelection(r), Items: []Item{item}})
		if err = c.Cache.Save(ctx, c.microsoftContentKey(r, item), raw); err != nil {
			return Item{}, fmt.Errorf("Microsoft normalized checkpoint save failed")
		}
	}
	return item, nil
}

// A direct restart needs only the normalized size. Key it to the exact
// inventory revision and recheck the current Graph grant before reuse.
func (c *CollaborationConnector) microsoftHydrateDirect(ctx context.Context, r Request, config CollaborationConfig, item Item) (Item, error) {
	key := "direct/v2/" + c.microsoftContentKey(r, item) + "/" + acquisitionKey(item.Revision)
	var saved struct {
		Size            *int64
		OmittedPDFPages []int `json:",omitempty"`
	}
	var size int64
	var hit bool
	if c.Cache != nil {
		raw, found, err := c.Cache.Load(ctx, key)
		if err != nil {
			return Item{}, err
		}
		if found {
			if json.Unmarshal(raw, &saved) != nil || saved.Size == nil || *saved.Size < 0 || *saved.Size > maxImportSourceObjectBytes {
				return Item{}, ErrInvalidInput
			}
			if err := c.microsoftVerifyHydrationItem(ctx, r, config, item); err != nil {
				return Item{}, err
			}
			size, hit = *saved.Size, true
			item.OmittedPDFPages = saved.OmittedPDFPages
		}
	}
	if !hit {
		text, err := c.readMicrosoftCurrent(item.captureOmittedPDFPages(ctx), r, config, item)
		if err != nil {
			return Item{}, err
		}
		size = int64(len(text))
		if c.Cache != nil {
			saved.Size, saved.OmittedPDFPages = &size, item.OmittedPDFPages
			raw, _ := json.Marshal(saved)
			if err := c.Cache.Save(ctx, key, raw); err != nil {
				return Item{}, err
			}
		}
	}
	item.Metadata = cloneSourceMetadata(item.Metadata)
	delete(item.Metadata, "size_is_upper_bound")
	item.Size = size
	item.ContentRef = ""
	return item, nil
}

// Metadata-only changes reuse normalized text, but only after a fresh pinned
// authority/metadata check. Checkpoints contain references, never text or URLs
// granting download access. Previews bypass every durable checkpoint and blob.
func (c *CollaborationConnector) microsoftHydrateItem(ctx context.Context, r Request, config CollaborationConfig, item Item, previous *Item) (Item, error) {
	if c.MicrosoftDirectHydration && !r.Preview {
		return c.microsoftHydrateDirect(ctx, r, config, item)
	}
	candidate := ""
	if !r.Preview && c.Cache != nil {
		raw, found, err := c.Cache.Load(ctx, c.microsoftContentKey(r, item))
		if err != nil {
			return Item{}, fmt.Errorf("Microsoft normalized checkpoint unavailable")
		}
		if found {
			var checkpoint hydrationCheckpoint
			if json.Unmarshal(raw, &checkpoint) != nil || checkpoint.Version != 1 || checkpoint.Selection != c.hydrationSelection(r) || len(checkpoint.Items) != 1 || !microsoftSameContent(item, checkpoint.Items[0]) || !ValidContentRef(checkpoint.Items[0].ContentRef) {
				return Item{}, ErrInvalidInput
			}
			candidate = checkpoint.Items[0].ContentRef
		}
	}
	if candidate == "" && !r.Preview && previous != nil && microsoftSameContent(item, *previous) {
		candidate = previous.ContentRef
	}
	var text []byte
	found := false
	if candidate != "" {
		var err error
		if err = c.microsoftVerifyHydrationItem(ctx, r, config, item); err != nil {
			return Item{}, err
		}
		text, found, err = c.microsoftRetainedText(ctx, r, &item, candidate, false)
		if err != nil {
			return Item{}, err
		}
	}
	if !found && !r.Preview && len(r.RetrySourceKeys) == 0 && config.MaxObjects == 0 && c.MicrosoftExtractionReuse != nil {
		reused, ok, err := c.MicrosoftExtractionReuse(ctx, r, item)
		if err != nil {
			return Item{}, err
		}
		if ok {
			if !microsoftSameContent(item, reused) || item.Revision != reused.Revision || item.Path != reused.Path || item.Filename != reused.Filename || item.URL != reused.URL || !ValidContentRef(reused.ContentRef) || reused.Size < 0 || reused.Size > maxImportSourceObjectBytes {
				return Item{}, ErrInvalidInput
			}
			return reused, nil
		}
	}
	if !found {
		var err error
		text, err = c.readMicrosoftCurrent(item.captureOmittedPDFPages(ctx), r, config, item)
		if err != nil {
			return Item{}, err
		}
	}
	knownRef := ""
	if found {
		knownRef = candidate
	}
	return c.microsoftRetainText(ctx, r, item, text, knownRef)
}

func (c *CollaborationConnector) enumerateMicrosoft(ctx context.Context, r Request, config CollaborationConfig) (Inventory, error) {
	inventory, err := c.microsoftInventory(ctx, r, config)
	if err != nil || (c.ContentStore == nil && !r.Preview && !c.MicrosoftDirectHydration) {
		return inventory, err
	}
	// A streaming consumer may already have received chunks under this revision.
	return c.hydrateMicrosoftInventory(ctx, r, config, inventory, c.OnAcquired == nil && inventory.Authoritative)
}

func (c *CollaborationConnector) hydrateMicrosoftInventory(ctx context.Context, r Request, config CollaborationConfig, inventory Inventory, allowRescan bool) (Inventory, error) {
	prior := map[string]Item{}
	if c.Baseline != nil {
		for _, item := range c.Baseline.Objects {
			prior[item.ID] = item
		}
	}

	priorFailures := map[string]CoverageEntry{}
	if c.Baseline != nil && c.Baseline.Coverage != nil {
		for _, entry := range c.Baseline.Coverage.Entries {
			priorFailures[entry.Item.ID] = entry
		}
	}
	inventory.Coverage = &CoverageReport{Complete: inventory.Authoritative, Selection: c.hydrationSelection(r), RunKey: inventory.SourceRevision, CheckedAt: time.Now().Unix()}
	var total int64
	var included []Item
	rescan := false
	chunks := newMicrosoftAcquisitionChunks(c, r, config, inventory)
	for _, item := range inventory.Objects {
		previous, exists := prior[item.ID]
		var baseline *Item
		if exists {
			baseline = &previous
		}
		oldFailure, knownFailure := priorFailures[item.ID]
		var previousFailure *CoverageEntry
		if knownFailure {
			previousFailure = &oldFailure
		}
		failed, found, err := c.microsoftQuarantineCandidate(ctx, r, item, previousFailure)
		if err != nil {
			return Inventory{}, err
		}
		if found && failed.RetryAt > time.Now().Unix() && !r.RetryQuarantined {
			if err = c.microsoftVerifyHydrationItem(ctx, r, config, item); err != nil {
				return Inventory{}, err
			}
			failed.Item = item
			failed.Retained = false
			inventory.Coverage.Entries = append(inventory.Coverage.Entries, failed)
			if c.OnQuarantine != nil {
				if err = c.OnQuarantine(ctx, failed); err != nil {
					inventory.Coverage.Complete = false
					return inventory, err
				}
			}
			continue
		}
		normalized, err := c.microsoftHydrateItem(ctx, r, config, item, baseline)
		if err != nil {
			// A first download can change an Office file's stored representation.
			// Finish visiting this inventory so several such files need only one
			// fresh scan. Never publish this pass or relax the pinned read checks.
			var changed *RevisionChangedError
			if allowRescan && errors.As(err, &changed) {
				rescan = true
				continue
			}
			var failure *microsoftItemFailure
			if !errors.As(err, &failure) {
				return Inventory{}, err
			}
			entry, saveErr := c.microsoftRecordQuarantine(ctx, r, item, failure.Reason, failed)
			inventory.Coverage.Entries = append(inventory.Coverage.Entries, entry)
			var hookErr error
			if c.OnQuarantine != nil {
				hookErr = c.OnQuarantine(ctx, entry)
			}
			if saveErr != nil || hookErr != nil {
				inventory.Coverage.Complete = false
				return inventory, errors.Join(hookErr, saveErr)
			}
			continue
		}
		if found && !r.Preview && c.Cache != nil {
			if err := saveAcquisitionState(ctx, c.Cache, c.microsoftQuarantineKey(r, item), []byte("null")); err != nil {
				return Inventory{}, fmt.Errorf("Microsoft quarantine recovery checkpoint save failed")
			}
		}
		total += normalized.Size
		if total > 10<<30 {
			return Inventory{}, fmt.Errorf("Microsoft normalized acquisition exceeds 10 GiB")
		}
		included = append(included, normalized)
		if err := chunks.add(ctx, normalized); err != nil {
			return Inventory{}, err
		}
		if r.Preview && len(included) >= 3 {
			break
		}
	}
	if rescan {
		fresh, err := c.scanMicrosoftInventory(ctx, r, config, true, true)
		if err != nil {
			return Inventory{}, err
		}
		if !fresh.Authoritative {
			return Inventory{}, ErrInventoryIncomplete
		}
		return c.hydrateMicrosoftInventory(ctx, r, config, fresh, false)
	}
	inventory.Objects = included
	if len(inventory.Coverage.Entries) > 0 {
		inventory.Diagnostics = append(inventory.Diagnostics, Diagnostic{Level: "warning", Code: "microsoft_quarantined_items", Detail: "Some files were not included; inspect the private coverage report for reasons and retry times."})
	}
	c.microsoftCoverage = inventory.Coverage
	if err := c.microsoftCoverageGate(ctx, r, &inventory, priorFailures); err != nil {
		return inventory, err
	}
	if err := chunks.flush(ctx); err != nil {
		return Inventory{}, err
	}

	return inventory, nil
}

func (c *CollaborationConnector) readMicrosoft(ctx context.Context, r Request, config CollaborationConfig, item Item) ([]byte, error) {
	// A retained snapshot may outlive a remote content edit, but it must never
	// outlive its current source/item grant. Cache contents cannot prove access.
	if item.ContentRef != "" || (r.Preview && c.previewSelection == c.hydrationSelection(r)) {
		snapshot, err := c.microsoftOperationSnapshot(ctx, config)
		if err != nil {
			return nil, err
		}
		if err = c.microsoftRootAccess(ctx, snapshot, config); err != nil {
			return nil, err
		}
		if _, _, err = c.microsoftSelectedItem(ctx, snapshot, r, config, item); err != nil {
			return nil, err
		}
		if r.Preview {
			input, found := c.previewInputs[item.ID]
			if found && input.Revision == item.Revision && input.Path == item.Path && input.Filename == item.Filename && input.URL == item.URL && input.Size == item.Size {
				return append([]byte(nil), input.Bytes...), nil
			}
		} else if c.ContentStore != nil {
			text, found, err := c.microsoftRetainedText(ctx, r, &item, item.ContentRef, true)
			if err != nil {
				return nil, err
			}
			if found {
				return text, nil
			}
		}
	}
	return c.readMicrosoftCurrent(ctx, r, config, item)
}
