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
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// A deterministic transport isolates decoder/membership cost from network and
// tenant behavior. It is not a measurement of actual Graph page sizes or RU cost.
type microsoftScaleFixture struct {
	pages                   [][]byte
	requests, responseBytes int
	failPage                int
}

func newMicrosoftScaleFixture(tb testing.TB, itemCount, pageSize int) *microsoftScaleFixture {
	tb.Helper()
	fixture := &microsoftScaleFixture{failPage: -1}
	var template microsoftDriveItem
	require.NoError(tb, json.Unmarshal([]byte(`{"file":{"mimeType":"application/vnd.openxmlformats-officedocument.wordprocessingml.document","hashes":{"quickXorHash":"fixture-hash"}}}`), &template))
	all := make([]microsoftDriveItem, 0, itemCount)
	for _, id := range []string{"root", "selected", "outside"} {
		item := microsoftDriveItem{ID: id, Name: id, Folder: &struct{}{}}
		item.Parent.DriveID = "drive"
		if id == "root" {
			item.Root = &struct{}{}
		} else {
			item.Parent.ID = "root"
		}
		all = append(all, item)
	}
	for i := 0; i < itemCount-3; i++ {
		item := template
		item.ID = fmt.Sprintf("file-%06d", i)
		item.Name = item.ID + ".docx"
		item.ETag = "revision-1"
		item.Size = 1024
		item.WebURL = "https://contoso.sharepoint.com/sites/team/Documents/" + item.Name
		item.Parent.ID = "outside"
		item.Parent.DriveID = "drive"
		if i < 64 {
			item.Parent.ID = "selected"
		}
		all = append(all, item)
	}
	for start := 0; start < len(all); start += pageSize {
		end := min(start+pageSize, len(all))
		page := microsoftDeltaPage{Value: all[start:end]}
		if end < len(all) {
			page.Next = fmt.Sprintf("https://graph.microsoft.com/v1.0/drives/drive/root/delta?page=%d", len(fixture.pages)+1)
		} else {
			page.Delta = "https://graph.microsoft.com/v1.0/drives/drive/root/delta?token=done"
			// Last occurrence moves a previously selected file out of the folder.
			moved := all[3]
			moved.Parent.ID = "outside"
			moved.ETag = "revision-2"
			page.Value = append(append([]microsoftDriveItem(nil), page.Value...), moved)
		}
		raw, err := json.Marshal(page)
		require.NoError(tb, err)
		fixture.pages = append(fixture.pages, raw)
	}
	return fixture
}

func (f *microsoftScaleFixture) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host != "graph.microsoft.com" || r.URL.Path != "/v1.0/drives/drive/root/delta" || r.Header.Get("Authorization") != "Bearer fixture-token" {
		return nil, fmt.Errorf("unexpected scale-fixture request")
	}
	page := 0
	if raw := r.URL.Query().Get("page"); raw != "" {
		var err error
		page, err = strconv.Atoi(raw)
		if err != nil {
			return nil, err
		}
	}
	if page < 0 || page >= len(f.pages) {
		return nil, fmt.Errorf("scale-fixture page outside bounds")
	}
	f.requests++
	if page == f.failPage {
		return &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": []string{"60"}}, Body: io.NopCloser(bytes.NewReader([]byte(`{}`))), Request: r}, nil
	}
	f.responseBytes += len(f.pages[page])
	return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(f.pages[page])), Request: r}, nil
}

func TestM365HundredThousandItemRootDelta(t *testing.T) {
	for _, pageSize := range []int{200, 1000} {
		t.Run(fmt.Sprintf("page-%d", pageSize), func(t *testing.T) {
			fixture := newMicrosoftScaleFixture(t, 100000, pageSize)
			scan, err := microsoftRootDelta(t.Context(), &http.Client{Transport: fixture}, "https://graph.microsoft.com/v1.0", "drive", "fixture-token", microsoftMaxScanItems)
			require.NoError(t, err)
			require.True(t, scan.Complete)
			require.Equal(t, 100000, len(scan.Items))
			require.Equal(t, 100000/pageSize, fixture.requests)
			selected, err := scan.microsoftSelectedItems("selected", maxImportSourceObjects)
			require.NoError(t, err)
			require.Equal(t, 63, len(selected))
			require.Equal(t, "revision-2", scan.Items["file-000000"].ETag)
			for _, item := range selected {
				require.NotEqual(t, "file-000000", item.ID)
			}
			tooMany, err := scan.microsoftSelectedItems("root", maxImportSourceObjects)
			require.ErrorIs(t, err, errMicrosoftSelectionLimit)
			require.Empty(t, tooMany, "a 100k drive scan does not authorize truncating an oversized selection")
			t.Logf("synthetic items=100000 page_size=%d pages=%d response_bytes=%d selected_files=%d", pageSize, fixture.requests, fixture.responseBytes, len(selected))
			fixture.requests = 0
			fixture.responseBytes = 0
			fixture.failPage = len(fixture.pages) / 2
			partial, err := microsoftRootDelta(t.Context(), &http.Client{Transport: fixture}, "https://graph.microsoft.com/v1.0", "drive", "fixture-token", microsoftMaxScanItems)
			var throttle *ProviderHTTPError
			require.ErrorAs(t, err, &throttle)
			require.Equal(t, 429, throttle.Status)
			require.False(t, partial.Complete)
			require.Equal(t, 50000, len(partial.Items))
			require.Equal(t, fixture.failPage+1, fixture.requests)
		})
	}
}

func BenchmarkM365HundredThousandItemRootDelta(b *testing.B) {
	for _, pageSize := range []int{200, 1000} {
		b.Run(fmt.Sprintf("page-%d", pageSize), func(b *testing.B) {
			fixture := newMicrosoftScaleFixture(b, 100000, pageSize)
			client := &http.Client{Transport: fixture}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				scan, err := microsoftRootDelta(b.Context(), client, "https://graph.microsoft.com/v1.0", "drive", "fixture-token", microsoftMaxScanItems)
				if err != nil || !scan.Complete || len(scan.Items) != 100000 {
					b.Fatalf("root delta incomplete: %v", err)
				}
				selected, err := scan.microsoftSelectedItems("selected", maxImportSourceObjects)
				if err != nil || len(selected) != 63 {
					b.Fatalf("folder membership mismatch: %v", err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(fixture.requests)/float64(b.N), "pages/op")
			b.ReportMetric(float64(fixture.responseBytes)/float64(b.N), "response-B/op")
		})
	}
}
