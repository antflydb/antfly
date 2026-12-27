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
	"os"
	"path/filepath"
	"sort"
	"time"
)

func sourcePermissionTTL(source Source, provider string) int {
	if source.PermissionTTLSeconds != 0 {
		return source.PermissionTTLSeconds
	}
	if provider == ProviderMicrosoft365 {
		return 3600
	}
	return 900
}

// A partial scan is an explicit acquisition contract, not an inference from a
// provider name, empty inventory, warning, sample or failed-item retry.
func publishableInventory(provider string, config SourceConfig, inventory Inventory) bool {
	if inventory.Authoritative {
		return !inventory.AdditiveOnly
	}
	if provider != ProviderMicrosoft365 || !inventory.AdditiveOnly {
		return false
	}
	selection, err := decodeSourceConfig[CollaborationConfig](config)
	return err == nil && validateMicrosoftConfig(selection) == nil && selection.MaxObjects == 0
}

// MergeAdditiveInventory preserves omitted Microsoft identities and content
// references. It never creates deletion authority or renews access evidence.
// Hosts must independently verify that both inventories share current authority.
func MergeAdditiveInventory(previous *Inventory, current Inventory, limit int) (Inventory, error) {
	if limit < 1 || limit > maxImportSourceObjects {
		return Inventory{}, ErrInvalidInput
	}
	for _, inventory := range []*Inventory{previous, &current} {
		if inventory == nil {
			continue
		}
		if len(inventory.Objects) > limit || (inventory.Coverage != nil && len(inventory.Coverage.Entries) > limit) {
			return Inventory{}, errMicrosoftSelectionLimit
		}
		seen := map[string]bool{}
		for _, item := range inventory.Objects {
			if item.SourceKind != ProviderMicrosoft365 || item.ID == "" || seen[item.ID] {
				return Inventory{}, ErrInvalidInput
			}
			seen[item.ID] = true
		}
	}
	return mergeAdditiveInventory(previous, current, limit)
}

// Union an additive publication with the previous manifest so omitted rows keep
// their ownership and normalized content references. This is never removal proof.
func mergeAdditiveInventory(previous *Inventory, current Inventory, limit int) (Inventory, error) {
	if !current.AdditiveOnly || current.Authoritative {
		return current, ErrInvalidInput
	}
	items := map[string]Item{}
	if previous != nil {
		for _, item := range previous.Objects {
			items[item.ID] = item
		}
	}
	for _, item := range current.Objects {
		items[item.ID] = item
	}
	if len(items) > limit {
		return Inventory{}, errMicrosoftSelectionLimit
	}
	merged := current
	merged.Objects = nil
	for _, item := range items {
		merged.Objects = append(merged.Objects, item)
	}
	sort.Slice(merged.Objects, func(i, j int) bool { return merged.Objects[i].ID < merged.Objects[j].ID })
	raw, _ := json.Marshal(merged.Objects)
	sum := sha256.Sum256(raw)
	merged.SourceRevision = hex.EncodeToString(sum[:])

	if current.Coverage != nil || (previous != nil && previous.Coverage != nil) {
		coverage := CoverageReport{}
		if current.Coverage != nil {
			coverage = *current.Coverage
		} else {
			coverage = *previous.Coverage
			coverage.Entries = nil
		}
		coverage.Complete = false
		exclusions := map[string]CoverageEntry{}
		if previous != nil && previous.Coverage != nil {
			for _, entry := range previous.Coverage.Entries {
				exclusions[entry.Item.ID] = entry
			}
		}
		for _, item := range current.Objects {
			delete(exclusions, item.ID)
		}
		if current.Coverage != nil {
			for _, entry := range current.Coverage.Entries {
				exclusions[entry.Item.ID] = entry
			}
		}
		coverage.Entries = nil
		coverage.Included = len(merged.Objects)
		coverage.NotIncluded = 0
		coverage.Eligible = len(merged.Objects)
		failures := 0
		if previous != nil && previous.Coverage != nil {
			coverage.RecentFailureRates = append([]float64(nil), previous.Coverage.RecentFailureRates...)
		}
		for id, entry := range exclusions {
			_, entry.Retained = items[id]
			coverage.Entries = append(coverage.Entries, entry)
			if !entry.Retained {
				coverage.NotIncluded++
				if coverage.NotIncluded+coverage.Included > limit {
					return Inventory{}, errMicrosoftSelectionLimit
				}
			}
			if microsoftFailureReason(entry.Reason) {
				failures++
				if !entry.Retained {
					coverage.Eligible++
				}
			}
		}
		sort.Slice(coverage.Entries, func(i, j int) bool { return coverage.Entries[i].Item.ID < coverage.Entries[j].Item.ID })
		coverage.FailureRate = 0
		if coverage.Eligible > 0 {
			coverage.FailureRate = float64(failures) / float64(coverage.Eligible)
		}
		merged.Coverage = &coverage
	}
	return merged, nil
}

// Preserve a prior lease only when its exact catalog fence has a completed local
// receipt for this acquisition/audience/row identity. Keeping this receipt check
// independent of inventory loading also fences failures before connect/enumerate.
func (r *Runner) retainedMicrosoftBinding(source Source, connection Connection, binding Binding) (Binding, bool) {
	if connection.Provider != ProviderMicrosoft365 || binding.Status != "searchable" || binding.PublishedRevision == "" || binding.ValidUntil == nil || *binding.ValidUntil <= time.Now().Unix() {
		return Binding{}, false
	}
	identity, err := sourceAcquisitionIdentity(source, connection)
	if err != nil {
		return Binding{}, false
	}
	var receipt completedPublication
	if loadJSON(filepath.Join(r.StateDir, source.ID+".publication.json"), &receipt, 1<<20) != nil || receipt.Identity != identity || receipt.Revision != binding.PublishedRevision || receipt.Endpoint != r.Profile.Endpoint || receipt.Table != source.Table || receipt.SourceID != source.ID {
		return Binding{}, false
	}
	now := time.Now().Unix()
	if receipt.MicrosoftAuditedAt <= 0 || receipt.MicrosoftAuditedAt > now {
		return Binding{}, false
	}
	until := min(*binding.ValidUntil, receipt.MicrosoftAuditedAt+int64(sourcePermissionTTL(source, connection.Provider)))
	if until <= now {
		return Binding{}, false
	}
	binding.ValidUntil = &until
	return binding, true
}

var errMicrosoftProtectedRetained = &ProviderHTTPError{Provider: ProviderMicrosoft365, Status: 403, Code: "protected_retained_item"}

func microsoftConfirmedDenial(err error) bool {
	var provider *ProviderHTTPError
	return errors.As(err, &provider) && (provider.Status == 401 || provider.Status == 403 || provider.Status == 404)
}

func microsoftSyncErrorCode(err error) string {
	var provider *ProviderHTTPError
	if errors.As(err, &provider) && provider.Provider == "extractor" && provider.Status == 429 {
		return "extractor_throttled"
	}
	if errors.As(err, &provider) && provider.Code == "protected_retained_item" {
		return "microsoft_protected_item"
	}

	if microsoftCoverageFailure(err) {
		return "microsoft_coverage_blocked"
	}
	if IsRateLimited(err) {
		return "microsoft_throttled"
	}
	if errors.Is(err, ErrInventoryIncomplete) {
		return "microsoft_inventory_incomplete"
	}
	return "microsoft_sync_failed"
}

func (r *Runner) recordMicrosoftCoverage(source Source, report *CoverageReport, published bool) error {
	if report == nil {
		return nil
	}
	return writeJSON(filepath.Join(r.StateDir, source.ID+".coverage.json"), CoverageArtifact{SourceID: source.ID, Published: published, Report: *report}, 32<<20)
}
func (r *Runner) markMicrosoftCoveragePublished(source Source) error {
	path := filepath.Join(r.StateDir, source.ID+".coverage.json")
	var artifact CoverageArtifact
	if err := loadJSON(path, &artifact, 32<<20); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if artifact.SourceID != source.ID {
		return ErrInvalidInput
	}
	artifact.Published = true
	return writeJSON(path, artifact, 32<<20)
}

func (r *Runner) withdrawMicrosoftProtected(ctx context.Context, source Source, entry CoverageEntry) error {
	report := &CoverageReport{Complete: false, CheckedAt: time.Now().Unix(), Entries: []CoverageEntry{entry}, NotIncluded: 1}
	return errors.Join(r.withdrawMicrosoftBinding(ctx, source, "microsoft_protected_item"), r.recordMicrosoftCoverage(source, report, false))
}

func (r *Runner) withdrawMicrosoftBinding(ctx context.Context, source Source, code string) error {
	var catalog Catalog
	if err := loadJSON(r.CatalogPath, &catalog, MaxCatalogBytes); err != nil {
		return err
	}
	for i := range catalog.Sources {
		binding := &catalog.Sources[i]
		if binding.ID != source.ID || binding.Table != source.Table || catalog.Endpoint != r.Profile.Endpoint {
			continue
		}
		binding.Status = "stale"
		binding.PublishedRevision = ""
		binding.ValidUntil = nil
		binding.AcquisitionID = ""
		binding.SyncErrorCode = code
		store := CatalogStore{Client: r.Publisher, Table: r.Profile.CatalogTable}
		return errors.Join(writeJSON(r.CatalogPath, catalog, MaxCatalogBytes), store.Publish(ctx, NewCatalogRecord(*binding, ProviderMicrosoft365, "", *source.Permissions)))
	}
	return ErrInvalidInput
}
