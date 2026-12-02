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
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func microsoftFixture(t *testing.T, raw string) microsoftDriveItem {
	t.Helper()
	var item microsoftDriveItem
	require.NoError(t, json.Unmarshal([]byte(raw), &item))
	return item
}

func TestM365FolderDeleteCascadesViaGraph(t *testing.T) {
	scan := microsoftInventoryScan{Complete: true, Items: map[string]microsoftDriveItem{}}
	for _, raw := range []string{
		`{"id":"drive-root","root":{},"folder":{}}`,
		`{"id":"selected","folder":{},"parentReference":{"id":"drive-root"}}`,
		`{"id":"folder","deleted":{}}`,
		`{"id":"orphan","file":{},"parentReference":{"id":"folder"}}`,
		`{"id":"kept","file":{},"parentReference":{"id":"selected"}}`,
	} {
		item := microsoftFixture(t, raw)
		scan.Items[item.ID] = item
	}
	items, err := scan.microsoftSelectedItems("selected", 100)
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, "kept", items[0].ID)
}

func TestM365MembershipUsesCurrentParentIDs(t *testing.T) {
	scan := microsoftInventoryScan{Items: map[string]microsoftDriveItem{}}
	for _, raw := range []string{
		`{"id":"root","root":{},"folder":{}}`,
		`{"id":"selected","name":"renamed","folder":{},"parentReference":{"id":"root"}}`,
		`{"id":"outside","folder":{},"parentReference":{"id":"root"}}`,
		`{"id":"nested","folder":{},"parentReference":{"id":"selected"}}`,
		`{"id":"inside","file":{},"parentReference":{"id":"nested"}}`,
		`{"id":"moved-out","file":{},"parentReference":{"id":"outside"}}`,
	} {
		item := microsoftFixture(t, raw)
		scan.Items[item.ID] = item
	}
	items, err := scan.microsoftSelectedItems("selected", 100)
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, "inside", items[0].ID)
	nested := scan.Items["nested"]
	nested.Parent.ID = "outside"
	scan.Items["nested"] = nested
	items, err = scan.microsoftSelectedItems("selected", 100)
	require.NoError(t, err)
	require.Empty(t, items)
}

func TestM365InconclusiveAncestryFailsClosed(t *testing.T) {
	for _, parent := range []string{"missing", "file", "cycle"} {
		t.Run(parent, func(t *testing.T) {
			scan := microsoftInventoryScan{Items: map[string]microsoftDriveItem{}}
			for _, raw := range []string{
				`{"id":"root","root":{},"folder":{}}`,
				`{"id":"file","file":{},"parentReference":{"id":"root"}}`,
				`{"id":"cycle","folder":{},"parentReference":{"id":"child"}}`,
				fmt.Sprintf(`{"id":"child","file":{},"parentReference":{"id":%q}}`, parent),
			} {
				item := microsoftFixture(t, raw)
				scan.Items[item.ID] = item
			}
			_, err := scan.microsoftSelectedItems("root", 100)
			require.ErrorIs(t, err, ErrInventoryIncomplete)
		})
	}
}

func TestM365CompleteRootDeltaLastOccurrenceWins(t *testing.T) {
	var base string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "Bearer fixture-token", r.Header.Get("Authorization"))
		require.Equal(t, "ISV|Antfly|Antfly/sources", r.Header.Get("User-Agent"))
		if r.URL.Query().Get("page") == "2" {
			fmt.Fprintf(w, `{"value":[{"id":"file","name":"renamed","file":{},"parentReference":{"id":"root","driveId":"drive"}}],"@odata.deltaLink":%q}`, base+"/drives/drive/root/delta?token=done")
			return
		}
		fmt.Fprintf(w, `{"value":[{"id":"root","root":{},"folder":{}},{"id":"file","name":"old","file":{},"parentReference":{"id":"root"}}],"@odata.nextLink":%q}`, base+"/drives/drive/root/delta?page=2")
	}))
	defer server.Close()
	base = server.URL
	scan, err := microsoftRootDelta(t.Context(), server.Client(), base, "drive", "fixture-token", 100)
	require.NoError(t, err)
	require.True(t, scan.Complete)
	require.Equal(t, "renamed", scan.Items["file"].Name)
}

func TestM365PartialDeltaNeverDeletes(t *testing.T) {
	for _, scenario := range []string{"missing-terminal", "both-links", "null-items", "bad-json", "foreign-link", "repeated-page", "foreign-drive", "scan-limit", "gone", "throttle", "redirect"} {
		t.Run(scenario, func(t *testing.T) {
			var base string
			requests := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests++
				switch scenario {
				case "missing-terminal":
					fmt.Fprint(w, `{"value":[]}`)
				case "both-links":
					fmt.Fprintf(w, `{"value":[],"@odata.nextLink":%q,"@odata.deltaLink":%q}`, base+"/next", base+"/done")
				case "null-items":
					fmt.Fprintf(w, `{"value":null,"@odata.deltaLink":%q}`, base+"/done")
				case "bad-json":
					fmt.Fprint(w, `{"value":[`)
				case "foreign-link":
					fmt.Fprint(w, `{"value":[],"@odata.nextLink":"https://evil.example/steal"}`)
				case "repeated-page":
					fmt.Fprintf(w, `{"value":[],"@odata.nextLink":%q}`, base+"/drives/drive/root/delta")
				case "foreign-drive":
					fmt.Fprintf(w, `{"value":[{"id":"file","parentReference":{"driveId":"other"}}],"@odata.deltaLink":%q}`, base+"/done")
				case "scan-limit":
					fmt.Fprintf(w, `{"value":[{"id":"one"},{"id":"two"}],"@odata.deltaLink":%q}`, base+"/done")
				case "gone":
					w.WriteHeader(http.StatusGone)
				case "throttle":
					w.Header().Set("Retry-After", "60")
					w.WriteHeader(http.StatusTooManyRequests)
				case "redirect":
					http.Redirect(w, r, base+"/unwanted", http.StatusFound)
				}
			}))
			defer server.Close()
			base = server.URL
			limit := 100
			if scenario == "scan-limit" {
				limit = 1
			}
			scan, err := microsoftRootDelta(t.Context(), server.Client(), base, "drive", "fixture-token", limit)
			require.Error(t, err)
			require.False(t, scan.Complete)
			require.Equal(t, 1, requests)
		})
	}
}

func TestM365SelectionLimitNeverTruncates(t *testing.T) {
	scan := microsoftInventoryScan{Items: map[string]microsoftDriveItem{}}
	for _, raw := range []string{
		`{"id":"root","root":{},"folder":{}}`,
		`{"id":"one","file":{},"parentReference":{"id":"root"}}`,
		`{"id":"two","file":{},"parentReference":{"id":"root"}}`,
	} {
		item := microsoftFixture(t, raw)
		scan.Items[item.ID] = item
	}
	_, err := scan.microsoftSelectedItems("root", 1)
	require.ErrorIs(t, err, ErrInventoryIncomplete)
}

func TestM365GraphContinuationOriginValidation(t *testing.T) {
	for _, target := range []string{
		"https://graph.microsoft.com.evil.example/v1.0/next",
		"https://user@graph.microsoft.com/v1.0/next",
		"http://graph.microsoft.com/v1.0/next",
		"https://graph.microsoft.com:444/v1.0/next",
		"https://graph.microsoft.com/v1.0evil/next",
		"https://graph.microsoft.com/v1.0/next#fragment",
		"/v1.0/next",
	} {
		_, err := microsoftGraphURL("https://graph.microsoft.com/v1.0", target)
		require.Error(t, err, target)
	}
}

func TestM365CanceledDeltaIsNotAuthoritative(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	scan, err := microsoftRootDelta(ctx, nil, "https://graph.microsoft.com/v1.0", "drive", "fixture-token", 100)
	require.ErrorIs(t, err, ErrInventoryIncomplete)
	require.False(t, scan.Complete)
}

func TestM365ThrottleMidRunKeepsPublication(t *testing.T) {
	var base string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/second" {
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		fmt.Fprintf(w, `{"value":[{"id":"root","folder":{},"root":{}},{"id":"file","file":{},"parentReference":{"id":"root"}}],"@odata.nextLink":%q}`, base+"/second")
	}))
	defer server.Close()
	base = server.URL
	scan, err := microsoftRootDelta(t.Context(), server.Client(), base, "drive", "fixture-token", 100)
	var providerErr *ProviderHTTPError
	require.ErrorAs(t, err, &providerErr)
	require.True(t, providerErr.RateLimited())
	require.False(t, providerErr.RetryAt.IsZero())
	require.False(t, scan.Complete)
	require.Contains(t, scan.Items, "file", "validated additions survive; they confer no removal authority")
}

func TestM365Isolated404NotDeletion(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	scan, err := microsoftRootDelta(t.Context(), server.Client(), server.URL, "drive", "fixture-token", 100)
	require.Error(t, err)
	require.False(t, scan.Complete)
}

func TestFileSourceRetryIdentitySurvivesRename(t *testing.T) {
	for _, provider := range []string{ProviderGoogleDrive, ProviderGoogleWorkspace, ProviderMicrosoft365} {
		item := Item{SourceKind: provider, ID: "provider://job/source/stable-id", Path: "before.txt"}
		key := sourceObjectRetryKey(item)
		item.Path = "after.txt"
		require.Equal(t, item.ID, key)
		require.Equal(t, key, sourceObjectRetryKey(item))
	}
	require.Equal(t, "bucket/key", sourceObjectRetryKey(Item{SourceKind: ProviderS3, ID: "s3://bucket/key", Path: "bucket/key"}))
}
