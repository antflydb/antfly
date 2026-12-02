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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMicrosoftIncrementalScanPreservesBaselineAndResolvesAncestorChanges(t *testing.T) {
	var base string
	var requests []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "Bearer fixture", r.Header.Get("Authorization"))
		requests = append(requests, r.URL.RequestURI())
		switch r.URL.RequestURI() {
		case "/drives/drive/root/delta":
			fmt.Fprintf(w, `{"value":[{"id":"root","root":{},"folder":{}},{"id":"selected","name":"Selected","folder":{},"parentReference":{"id":"root"}},{"id":"outside","name":"Outside","folder":{},"parentReference":{"id":"root"}},{"id":"old","name":"old.txt","file":{},"parentReference":{"id":"selected"}},{"id":"moving","name":"Moving","folder":{},"parentReference":{"id":"outside"}},{"id":"child","name":"child.txt","file":{},"parentReference":{"id":"moving"}}],"@odata.deltaLink":%q}`, base+"/cursor?token=PRIVATE_BASELINE")
		case "/cursor?token=PRIVATE_BASELINE":
			fmt.Fprintf(w, `{"value":[{"id":"old","deleted":{}},{"id":"moving","name":"Moving","folder":{},"parentReference":{"id":"outside"}}],"@odata.nextLink":%q}`, base+"/next")
		case "/next":
			fmt.Fprintf(w, `{"value":[{"id":"moving","name":"Moved","folder":{},"parentReference":{"id":"selected"}}],"@odata.deltaLink":%q}`, base+"/cursor?token=PRIVATE_NEXT")
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(500)
		}
	}))
	defer server.Close()
	base = server.URL
	baseline, err := microsoftRootDelta(t.Context(), server.Client(), base, "drive", "fixture", 20)
	require.NoError(t, err)
	require.True(t, baseline.Complete)
	candidate, err := microsoftDeltaFrom(t.Context(), server.Client(), base, "drive", "fixture", 20, &baseline)
	require.NoError(t, err)
	require.True(t, candidate.Complete)
	files, err := candidate.microsoftSelectedItems("selected", 20)
	require.NoError(t, err)
	require.Len(t, files, 1)
	require.Equal(t, "child", files[0].ID)
	path, err := candidate.microsoftPath("selected", files[0])
	require.NoError(t, err)
	require.Equal(t, "Moved/child.txt", path)
	require.Equal(t, "outside", baseline.Items["moving"].Parent.ID)
	require.Nil(t, baseline.Items["old"].Deleted)
	require.True(t, strings.HasSuffix(baseline.deltaLink, "PRIVATE_BASELINE"))
	require.True(t, strings.HasSuffix(candidate.deltaLink, "PRIVATE_NEXT"))
	raw, err := json.Marshal(candidate)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "PRIVATE_")
	require.Equal(t, []string{"/drives/drive/root/delta", "/cursor?token=PRIVATE_BASELINE", "/next"}, requests)
}

func TestMicrosoftIncrementalScanNeverPromotesIncompleteCursor(t *testing.T) {
	for _, scenario := range []string{"empty", "gone", "partial", "overflow", "wrong-drive", "incomplete-baseline", "missing-kind", "ambiguous-kind"} {
		t.Run(scenario, func(t *testing.T) {
			calls := 0
			var base string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				switch scenario {
				case "missing-kind":
					fmt.Fprintf(w, `{"value":[{"id":"root"}],"@odata.deltaLink":%q}`, base+"/cursor?PRIVATE_NEXT")
				case "ambiguous-kind":
					fmt.Fprintf(w, `{"value":[{"id":"root","file":{},"folder":{}}],"@odata.deltaLink":%q}`, base+"/cursor?PRIVATE_NEXT")
				case "gone":
					w.Header().Set("Location", "https://foreign.invalid/PRIVATE_REDIRECT")
					w.WriteHeader(410)
				case "partial":
					fmt.Fprintf(w, `{"value":[{"id":"new","name":"new","file":{},"parentReference":{"id":"root"}}],"@odata.nextLink":%q}`, "https://foreign.invalid/PRIVATE_NEXT")
				case "overflow":
					fmt.Fprintf(w, `{"value":[{"id":"new","name":"new","file":{},"parentReference":{"id":"root"}}],"@odata.deltaLink":%q}`, base+"/cursor?PRIVATE_NEXT")
				default:
					fmt.Fprintf(w, `{"value":[],"@odata.deltaLink":%q}`, base+"/cursor?PRIVATE_NEXT")
				}
			}))
			defer server.Close()
			base = server.URL
			baseline := microsoftInventoryScan{Items: map[string]microsoftDriveItem{"root": {ID: "root", Root: &struct{}{}, Folder: &struct{}{}}}, Complete: true, graphBase: base, driveID: "drive", deltaLink: base + "/cursor?PRIVATE_BASELINE"}
			if scenario == "wrong-drive" {
				baseline.driveID = "other"
			}
			if scenario == "incomplete-baseline" {
				baseline.Complete = false
			}
			candidate, err := microsoftDeltaFrom(context.Background(), server.Client(), base, "drive", "fixture", 1, &baseline)
			if scenario == "empty" {
				require.NoError(t, err)
				require.True(t, candidate.Complete)
				require.Len(t, candidate.Items, 1)
			} else {
				require.Error(t, err)
				require.False(t, candidate.Complete)
				require.Empty(t, candidate.deltaLink)
				require.NotContains(t, err.Error(), "PRIVATE_")
				if scenario == "gone" {
					var provider *ProviderHTTPError
					require.True(t, errors.As(err, &provider))
					require.Equal(t, 410, provider.Status)
				}
			}
			require.Len(t, baseline.Items, 1)
			require.True(t, strings.HasSuffix(baseline.deltaLink, "PRIVATE_BASELINE"))
			if scenario == "wrong-drive" || scenario == "incomplete-baseline" {
				require.Zero(t, calls)
			} else {
				require.Equal(t, 1, calls)
			}
		})
	}
}
