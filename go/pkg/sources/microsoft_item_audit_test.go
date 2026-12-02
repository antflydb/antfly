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
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestM365ItemAuditBatchesAndCorrelatesMetadataWithoutContent(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	snapshot := fixture.connector.AccessTokenSnapshot
	fixture.connector.AccessTokenSnapshot = func(ctx context.Context) (TokenSnapshot, error) {
		require.Equal(t, true, ctx.Value(microsoftAuditRefreshKey{}))
		return snapshot(ctx)
	}
	items := make([]Item, 45)
	for i := range items {
		id := fmt.Sprintf("file%d", i)
		items[i] = Item{ID: "m365://job/test/drive/drive/" + id, SourceKind: ProviderMicrosoft365, Metadata: map[string]any{"file_id": id, "drive_id": "drive"}}
	}
	original := fixture.connector.HTTPClient.Transport
	batches := 0
	fixture.connector.HTTPClient.Transport = microsoftTestTransport(func(request *http.Request) (*http.Response, error) {
		if request.URL.Path != "/v1.0/$batch" {
			return original.RoundTrip(request)
		}
		require.Equal(t, http.MethodPost, request.Method)
		require.Equal(t, "Bearer snapshot-1", request.Header.Get("Authorization"))
		var body struct {
			Requests []microsoftBatchAuditRequest `json:"requests"`
		}
		require.NoError(t, json.NewDecoder(request.Body).Decode(&body))
		require.LessOrEqual(t, len(body.Requests), 20)
		var responses []map[string]any
		for i := len(body.Requests) - 1; i >= 0; i-- {
			sub := body.Requests[i]
			require.Equal(t, "GET", sub.Method)
			file := fmt.Sprintf("file%d", batches*20+i)
			require.Contains(t, sub.URL, "/drives/drive/items/"+file+"?")
			responses = append(responses, map[string]any{"id": sub.ID, "status": 200, "body": map[string]any{"id": file, "file": map[string]any{}, "parentReference": map[string]any{"driveId": "drive"}}})
		}
		batches++
		encoded, _ := json.Marshal(map[string]any{"responses": responses})
		return microsoftTestResponse(200, string(encoded)), nil
	})
	results, err := fixture.connector.AuditMicrosoftItems(t.Context(), fixture.request, items)
	require.NoError(t, err)
	require.Len(t, results, 45)
	require.Equal(t, 3, batches)
	require.Equal(t, 1, fixture.tokenCalls)
	require.Zero(t, fixture.downloadCalls)
	for i, result := range results {
		require.Equal(t, items[i].ID, result.ItemID)
		require.Equal(t, 200, result.Status)
		require.Equal(t, int64(1), result.CredentialGeneration)
		require.False(t, result.CheckedAt.IsZero())
	}
}

func TestM365ItemAuditRejectsMalformedEvidenceAndPreservesPerItemFailures(t *testing.T) {
	for _, scenario := range []string{"mixed", "mixed-retry", "duplicate", "missing", "unknown", "wrong-item", "wrong-drive", "non-file", "redirect", "invalid-status"} {
		t.Run(scenario, func(t *testing.T) {
			fixture := newMicrosoftConnectorFixture(t)
			items := make([]Item, 3)
			for i := range items {
				id := fmt.Sprintf("file%d", i)
				items[i] = Item{ID: "m365://job/test/drive/drive/" + id, SourceKind: ProviderMicrosoft365, Metadata: map[string]any{"file_id": id, "drive_id": "drive"}}
			}
			original := fixture.connector.HTTPClient.Transport
			fixture.connector.HTTPClient.Transport = microsoftTestTransport(func(request *http.Request) (*http.Response, error) {
				if request.URL.Path != "/v1.0/$batch" {
					return original.RoundTrip(request)
				}
				responses := make([]map[string]any, 3)
				for i := range responses {
					responses[i] = map[string]any{"id": strconv.Itoa(i + 1), "status": 200, "body": map[string]any{"id": fmt.Sprintf("file%d", i), "file": map[string]any{}, "parentReference": map[string]any{"driveId": "drive"}}}
				}
				switch scenario {
				case "mixed", "mixed-retry":
					responses[1] = map[string]any{"id": "2", "status": 403, "body": map[string]any{"secret": "provider prose"}}
					responses[2] = map[string]any{"id": "3", "status": 429, "headers": map[string]string{"retry-after": "120"}}
					if scenario == "mixed-retry" {
						responses[0] = map[string]any{"id": "1", "status": 503, "headers": map[string]string{"Retry-After": "300"}}
					}
				case "duplicate":
					responses[2]["id"] = "1"
				case "missing":
					responses = responses[:2]
				case "unknown":
					responses[2]["id"] = "4"
				case "wrong-item":
					responses[0]["body"].(map[string]any)["id"] = "other"
				case "wrong-drive":
					responses[0]["body"].(map[string]any)["parentReference"] = map[string]any{"driveId": "other"}
				case "non-file":
					delete(responses[0]["body"].(map[string]any), "file")
				case "redirect":
					responses[0]["status"] = 302
				case "invalid-status":
					responses[0]["status"] = 0
				}
				encoded, _ := json.Marshal(map[string]any{"responses": responses})
				return microsoftTestResponse(200, string(encoded)), nil
			})
			results, err := fixture.connector.AuditMicrosoftItems(t.Context(), fixture.request, items)
			require.Error(t, err)
			if scenario == "mixed" || scenario == "mixed-retry" {
				require.Len(t, results, 3)
				if scenario == "mixed" {
					require.Equal(t, 200, results[0].Status)
				} else {
					require.Equal(t, 503, results[0].Status)
				}
				require.Equal(t, 403, results[1].Status)
				require.Equal(t, 429, results[2].Status)
				require.False(t, results[2].RetryAt.IsZero())
				var retry *ProviderHTTPError
				require.ErrorAs(t, err, &retry)
				require.Equal(t, 429, retry.Status)
				if scenario == "mixed-retry" {
					require.True(t, retry.RetryAt.After(time.Now().Add(290*time.Second)))
				}
				encoded, _ := json.Marshal(results)
				require.NotContains(t, string(encoded), "provider prose")
			} else {
				require.Empty(t, results)
			}
		})
	}
}

func TestM365ItemAuditRejectsOutOfScopeInputBeforeProviderRequests(t *testing.T) {
	for _, scenario := range []string{"empty", "duplicate", "wrong-drive", "wrong-identity", "preview"} {
		t.Run(scenario, func(t *testing.T) {
			fixture := newMicrosoftConnectorFixture(t)
			item := Item{ID: "m365://job/test/drive/drive/file", SourceKind: ProviderMicrosoft365, Metadata: map[string]any{"file_id": "file", "drive_id": "drive"}}
			items := []Item{item}
			switch scenario {
			case "empty":
				items = nil
			case "duplicate":
				items = append(items, item)
			case "wrong-drive":
				item.Metadata["drive_id"] = "other"
			case "wrong-identity":
				items[0].ID = "m365://job/other/drive/drive/file"
			case "preview":
				fixture.request.Preview = true
			}
			results, err := fixture.connector.AuditMicrosoftItems(t.Context(), fixture.request, items)
			require.Error(t, err)
			require.Empty(t, results)
			require.Zero(t, fixture.graphCalls)
			require.Zero(t, fixture.tokenCalls)
		})
	}
}

func TestM365ItemAuditStopsBeforeLaterBatchesAfterThrottle(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	items := make([]Item, 21)
	for i := range items {
		id := fmt.Sprintf("file%d", i)
		items[i] = Item{ID: "m365://job/test/drive/drive/" + id, SourceKind: ProviderMicrosoft365, Metadata: map[string]any{"file_id": id, "drive_id": "drive"}}
	}
	original := fixture.connector.HTTPClient.Transport
	calls := 0
	fixture.connector.HTTPClient.Transport = microsoftTestTransport(func(request *http.Request) (*http.Response, error) {
		if request.URL.Path != "/v1.0/$batch" {
			return original.RoundTrip(request)
		}
		calls++
		responses := []map[string]any{}
		for i := range 20 {
			status := 200
			if i == 19 {
				status = 429
			}
			responses = append(responses, map[string]any{"id": strconv.Itoa(i + 1), "status": status, "headers": map[string]string{"Retry-After": "5"}, "body": map[string]any{"id": fmt.Sprintf("file%d", i), "file": map[string]any{}, "parentReference": map[string]any{"driveId": "drive"}}})
		}
		encoded, _ := json.Marshal(map[string]any{"responses": responses})
		return microsoftTestResponse(200, string(encoded)), nil
	})
	results, err := fixture.connector.AuditMicrosoftItems(t.Context(), fixture.request, items)
	require.Error(t, err)
	require.Len(t, results, 20)
	require.Equal(t, 1, calls)
	require.Equal(t, 429, results[19].Status)
	for _, result := range results {
		require.NotEqual(t, items[20].ID, result.ItemID)
	}
}
