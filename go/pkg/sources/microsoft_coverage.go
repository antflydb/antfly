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
	"time"
)

// CoverageEntry contains manager-facing provenance and safe reason codes only.
// It never contains provider/extractor prose, document bytes or download URLs.
type CoverageEntry struct {
	Item                   Item
	Reason                 string
	Attempts               int
	LastAttemptAt, RetryAt int64
	// Retained means an additive run still serves the previous indexed revision.
	Retained bool `json:",omitempty"`
}
type CoverageReport struct {
	Complete                                     bool
	Selection, RunKey                            string
	CheckedAt                                    int64
	Eligible, Included, NotIncluded, NewFailures int
	FailureRate                                  float64
	RecentFailureRates                           []float64
	Entries                                      []CoverageEntry
}
type CoverageArtifact struct {
	SourceID  string
	Published bool
	Report    CoverageReport
}
type microsoftCoverageError struct{ Code string }

func (e *microsoftCoverageError) Error() string { return "Microsoft publication blocked: " + e.Code }

func microsoftCoverageReasonValid(reason string) bool {
	switch microsoftCoverageReason(reason) {
	case microsoftProtected, microsoftUnsupported, microsoftTooLarge, microsoftUnreadable:
		return true
	}
	return false
}
func microsoftFailureReason(reason string) bool { return reason != string(microsoftUnsupported) }

func (c *CollaborationConnector) microsoftQuarantineKey(r Request, item Item) string {
	return "microsoft-quarantine/v1/" + c.microsoftContentKey(r, item)
}

func (c *CollaborationConnector) microsoftQuarantineCandidate(ctx context.Context, r Request, item Item, previous *CoverageEntry) (CoverageEntry, bool, error) {
	var candidate CoverageEntry
	found := false
	if !r.Preview && c.Cache != nil {
		raw, ok, err := c.Cache.Load(ctx, c.microsoftQuarantineKey(r, item))
		if err != nil {
			return candidate, false, fmt.Errorf("Microsoft quarantine checkpoint unavailable")
		}
		if ok {
			// A successful retry supersedes both the run checkpoint and baseline failure.
			if string(raw) == "null" {
				return candidate, false, nil
			}
			if json.Unmarshal(raw, &candidate) != nil {
				return candidate, false, ErrInvalidInput
			}
			found = true
		}
	}
	if !found && !r.Preview && previous != nil && microsoftSameContent(item, previous.Item) {
		candidate = *previous
		found = true
	}
	if found && (!microsoftSameContent(item, candidate.Item) || !microsoftCoverageReasonValid(candidate.Reason) || candidate.Attempts < 1 || candidate.Attempts > 30 || candidate.RetryAt < candidate.LastAttemptAt || candidate.RetryAt-candidate.LastAttemptAt > 86400) {
		return candidate, false, ErrInvalidInput
	}
	return candidate, found, nil
}

func (c *CollaborationConnector) microsoftRecordQuarantine(ctx context.Context, r Request, item Item, reason microsoftCoverageReason, previous CoverageEntry) (CoverageEntry, error) {
	attempts := min(previous.Attempts+1, 30)
	delay := 15 * time.Minute
	for i := 1; i < attempts && delay < 24*time.Hour; i++ {
		delay = min(2*delay, 24*time.Hour)
	}
	now := time.Now().Unix()
	item.ContentRef = ""
	entry := CoverageEntry{Item: item, Reason: string(reason), Attempts: attempts, LastAttemptAt: now, RetryAt: now + int64(delay/time.Second)}
	if !r.Preview && c.Cache != nil {
		raw, _ := json.Marshal(entry)
		if err := saveAcquisitionState(ctx, c.Cache, c.microsoftQuarantineKey(r, item), raw); err != nil {
			return entry, fmt.Errorf("Microsoft quarantine checkpoint save failed")
		}
	}
	return entry, nil
}

func (c *CollaborationConnector) microsoftVerifyHydrationItem(ctx context.Context, r Request, config CollaborationConfig, item Item) error {
	snapshot, err := c.microsoftOperationSnapshot(ctx, config)
	if err != nil {
		return err
	}
	if err = c.microsoftRootAccess(ctx, snapshot, config); err != nil {
		return err
	}
	remote, path, err := c.microsoftSelectedItem(ctx, snapshot, r, config, item)
	if err != nil {
		return err
	}
	current, err := c.microsoftSourceItem(r, config, remote, path)
	if err != nil {
		return err
	}
	if current.Revision != item.Revision {
		return &RevisionChangedError{Expected: item.Revision, Actual: current.Revision}
	}
	return nil
}

func (c *CollaborationConnector) microsoftCoverageHistory(ctx context.Context, r Request, report *CoverageReport) error {
	if !report.Complete || r.Preview {
		return nil
	}
	history := []float64{}
	if c.Baseline != nil && c.Baseline.Coverage != nil && c.Baseline.Coverage.Selection == report.Selection {
		history = append(history, c.Baseline.Coverage.RecentFailureRates...)
	}
	key := "microsoft-coverage/v1/" + report.Selection
	if c.Cache != nil {
		raw, found, err := c.Cache.Load(ctx, key)
		if err != nil {
			return fmt.Errorf("Microsoft coverage checkpoint unavailable")
		}
		if found {
			var previous CoverageReport
			if json.Unmarshal(raw, &previous) != nil || previous.Selection != report.Selection || len(previous.RecentFailureRates) > 3 {
				return ErrInvalidInput
			}
			history = append([]float64(nil), previous.RecentFailureRates...)
			if len(history) > 0 {
				// This cache belongs to one acquisition. Retries replace its current
				// observation even if provider metadata changed; they are not new runs.
				history = history[:len(history)-1]
			}
		}
	}
	for _, rate := range history {
		if rate < 0 || rate > 1 {
			return ErrInvalidInput
		}
	}
	history = append(history, report.FailureRate)
	if len(history) > 3 {
		history = history[len(history)-3:]
	}
	report.RecentFailureRates = history
	if c.Cache != nil {
		raw, _ := json.Marshal(report)
		if err := saveAcquisitionState(ctx, c.Cache, key, raw); err != nil {
			return fmt.Errorf("Microsoft coverage checkpoint save failed")
		}
	}
	return nil
}

func (c *CollaborationConnector) microsoftCoverageGate(ctx context.Context, r Request, inventory *Inventory, prior map[string]CoverageEntry) error {
	report := inventory.Coverage
	report.Included = len(inventory.Objects)
	report.Eligible = report.Included
	failures := 0
	for _, entry := range report.Entries {
		report.NotIncluded++
		if !microsoftFailureReason(entry.Reason) {
			continue
		}
		report.Eligible++
		failures++
		previous, exists := prior[entry.Item.ID]
		if !exists || !microsoftSameContent(entry.Item, previous.Item) || !microsoftFailureReason(previous.Reason) {
			report.NewFailures++
		}
	}
	if report.Eligible > 0 {
		report.FailureRate = float64(failures) / float64(report.Eligible)
	}
	if err := c.microsoftCoverageHistory(ctx, r, report); err != nil {
		return err
	}
	if !report.Complete {
		return nil
	}
	if report.NewFailures*20 > report.Eligible {
		return &microsoftCoverageError{Code: "new_item_failures_above_five_percent"}
	}
	rates := report.RecentFailureRates
	if len(rates) == 3 && rates[0] < rates[1] && rates[1] < rates[2] {
		return &microsoftCoverageError{Code: "failure_rate_rising_across_three_runs"}
	}
	return nil
}

// A known protected revision may never remain served from an older plaintext
// row when a partial scan or a publication gate prevents safe reconciliation.
func microsoftProtectedOwned(inventory Inventory, owned map[string]string) bool {
	if inventory.Coverage == nil {
		return false
	}
	for _, entry := range inventory.Coverage.Entries {
		if entry.Reason == string(microsoftProtected) {
			if _, exists := owned[entry.Item.ID]; exists {
				return true
			}
		}
	}
	return false
}

// Externally visible failures remain safe machine codes, including wrapped gates.
func microsoftCoverageFailure(err error) bool {
	var failure *microsoftCoverageError
	return errors.As(err, &failure)
}
