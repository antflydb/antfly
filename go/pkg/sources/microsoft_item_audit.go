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
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// MicrosoftItemAudit contains only scoped identity and safe status evidence.
// A caller must process denials even when a later subrequest throttles. Partial
// results never prove an entire publication; durable freshness policy belongs
// to the trusted operator. Membership is separately re-proven by root delta.
type MicrosoftItemAudit struct {
	CredentialGeneration int64
	ItemID               string
	Status               int
	CheckedAt            time.Time
	RetryAt              time.Time
}

type microsoftBatchAuditRequest struct {
	ID     string `json:"id"`
	Method string `json:"method"`
	URL    string `json:"url"`
}
type microsoftBatchAuditResponse struct {
	ID      string            `json:"id"`
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers"`
	Body    json.RawMessage   `json:"body"`
}

// AuditMicrosoftItems checks file metadata in batches of at most 20, correlated
// by request ID rather than response order. It does not download content or
// silently renew authority for missing/malformed responses. Only retryable IDs
// need to be rescheduled; successful observations remain explicit in results.
func (c *CollaborationConnector) AuditMicrosoftItems(ctx context.Context, r Request, items []Item) ([]MicrosoftItemAudit, error) {
	if c.ProviderName != ProviderMicrosoft365 || r.Preview || len(items) == 0 || len(items) > maxImportSourceObjects {
		return nil, ErrInvalidInput
	}
	if err := c.Validate(ctx, r); err != nil {
		return nil, err
	}
	config, err := decodeSourceConfig[CollaborationConfig](r.Config)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, item := range items {
		id := configString(item.Metadata, "file_id")
		if !microsoftID(id) || item.SourceKind != ProviderMicrosoft365 || configString(item.Metadata, "drive_id") != config.DriveID || item.ID != microsoftRecordID(r, config, id) || seen[item.ID] {
			return nil, ErrInvalidInput
		}
		seen[item.ID] = true
	}
	snapshot, err := c.microsoftOperationSnapshot(microsoftAuditContext(ctx), config)
	if err != nil {
		return nil, err
	}
	if err = c.microsoftRootAccess(ctx, snapshot, config); err != nil {
		return nil, err
	}
	var results []MicrosoftItemAudit
	for start := 0; start < len(items); start += 20 {
		batch := items[start:min(start+20, len(items))]
		observations, batchErr := c.microsoftAuditBatch(ctx, snapshot, config, batch)
		results = append(results, observations...)
		if batchErr != nil {
			return results, batchErr
		}
	}
	if !snapshot.Expiry.After(time.Now()) {
		return nil, fmt.Errorf("Microsoft authority snapshot expired during item audit")
	}
	return results, nil
}

func (c *CollaborationConnector) microsoftAuditBatch(ctx context.Context, snapshot TokenSnapshot, config CollaborationConfig, items []Item) ([]MicrosoftItemAudit, error) {
	requests := make([]microsoftBatchAuditRequest, 0, len(items))
	for i, item := range items {
		requests = append(requests, microsoftBatchAuditRequest{ID: strconv.Itoa(i + 1), Method: http.MethodGet, URL: "/drives/" + url.PathEscape(config.DriveID) + "/items/" + url.PathEscape(configString(item.Metadata, "file_id")) + "?$select=id,file,parentReference,deleted"})
	}
	body, err := json.Marshal(struct {
		Requests []microsoftBatchAuditRequest `json:"requests"`
	}{requests})
	if err != nil {
		return nil, err
	}
	target, err := microsoftGraphURL(c.microsoftGraphBase(), c.microsoftGraphBase()+"/$batch")
	if err != nil {
		return nil, err
	}
	if !snapshot.Expiry.After(time.Now()) {
		return nil, fmt.Errorf("Microsoft authority snapshot expired")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return nil, ErrInvalidInput
	}
	request.Header.Set("Authorization", "Bearer "+snapshot.Bearer)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("User-Agent", "ISV|Antfly|Antfly/sources")
	checkedAt := time.Now()
	response, err := c.microsoftGraphClient().Do(request)
	if err != nil {
		return nil, fmt.Errorf("Microsoft item audit request failed")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, microsoftResponseError(response)
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, 2<<20+1))
	if err != nil || len(raw) > 2<<20 {
		return nil, ErrInventoryIncomplete
	}
	var envelope struct {
		Responses []microsoftBatchAuditResponse `json:"responses"`
	}
	if json.Unmarshal(raw, &envelope) != nil || len(envelope.Responses) != len(items) {
		return nil, ErrInventoryIncomplete
	}
	ordered := make([]MicrosoftItemAudit, len(items))
	seen := map[string]bool{}
	var retry *ProviderHTTPError
	for _, result := range envelope.Responses {
		index, parseErr := strconv.Atoi(result.ID)
		if parseErr != nil || index < 1 || index > len(items) || strconv.Itoa(index) != result.ID || seen[result.ID] || result.Status < 200 || result.Status > 599 {
			return nil, ErrInventoryIncomplete
		}
		seen[result.ID] = true
		item := items[index-1]
		observation := MicrosoftItemAudit{ItemID: item.ID, Status: result.Status, CheckedAt: checkedAt, CredentialGeneration: snapshot.CredentialGeneration}
		switch result.Status {
		case 200:
			var current microsoftDriveItem
			if json.Unmarshal(result.Body, &current) != nil || current.ID != configString(item.Metadata, "file_id") || current.File == nil || current.Folder != nil || current.Deleted != nil || current.Parent.DriveID != config.DriveID {
				return nil, ErrInventoryIncomplete
			}
		case 401, 403, 404:
			// Confirmed inaccessible metadata. Never retain provider error prose.
		case 429, 500, 502, 503, 504:
			headers := http.Header{}
			for key, value := range result.Headers {
				if len(value) <= 256 {
					headers.Set(key, value)
				}
			}
			observation.RetryAt = providerRetryAt(headers.Get("Retry-After"), time.Now())
			if observation.RetryAt.IsZero() {
				observation.RetryAt = time.Now().Add(time.Minute)
			}
			// Throttling outranks a transient item failure; carry the longest gate.
			if retry == nil {
				retry = &ProviderHTTPError{Provider: ProviderMicrosoft365, Status: result.Status, Code: "item_audit_retry"}
			}
			if result.Status == 429 {
				retry.Status = 429
			}
			if observation.RetryAt.After(retry.RetryAt) {
				retry.RetryAt = observation.RetryAt
			}
		default:
			return nil, ErrInventoryIncomplete
		}
		ordered[index-1] = observation
	}
	if !snapshot.Expiry.After(time.Now()) {
		return nil, fmt.Errorf("Microsoft authority snapshot expired during item audit")
	}
	if retry != nil {
		return ordered, retry
	}
	return ordered, nil
}
