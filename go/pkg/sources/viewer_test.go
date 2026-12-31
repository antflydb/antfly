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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestViewerRankedCandidates(t *testing.T) {
	raw := []byte(`{"hits":{"total":{"value":9},"hits":[{"_id":"a","_source":{"source":{"path":"private/visible","revision":"1"},"metadata":{"provider":"google_workspace","resource":"drive","file_id":"file"}}},{"_id":"secret","_source":{"source":{"path":"secret","uri":"https://secret.test"},"metadata":{"resource":"drive","file_id":"hidden"}},"hierarchy":{"matches":[{"_source":{"text":"confidential"}}]}}]}}`)
	check := func(_ context.Context, items []ViewerItem) ([]bool, error) {
		require.Equal(t, "file", items[0].FileID)
		require.Equal(t, "1", items[0].Revision)
		if len(items) == 1 {
			return []bool{true}, nil
		}
		require.Equal(t, "hidden", items[1].FileID)
		return []bool{true, false}, nil
	}
	p, err := viewerPage(t.Context(), raw, SearchRequest{Limit: 2}, nil, "text", check)
	require.NoError(t, err)
	require.Len(t, p.Hits, 1)
	require.Equal(t, "visible", p.Hits[0].Title)
	require.Len(t, p.proofs, 1)
	require.Len(t, p.proofs[0].items, 1)
	require.Nil(t, p.verifyViewers(t.Context()))
	require.False(t, p.Truncated)
	result, _ := json.Marshal(p)
	require.NotContains(t, string(result), "secret")
	require.NotContains(t, string(result), "confidential")
	for _, e := range []error{nil, errors.New("partial")} {
		p, err = viewerPage(t.Context(), raw, SearchRequest{Limit: 2}, nil, "text", func(context.Context, []ViewerItem) ([]bool, error) { return []bool{true}, e })
		require.Error(t, err)
		require.Empty(t, p.Hits)
	}
	require.Nil(t, IndexedTarget(CatalogRecord{Permissions: Permissions{Mode: "provider"}}, nil, "f").Provider)
}

func TestViewerGoogleDriveCooldownAtEveryCheck(t *testing.T) {
	raw := []byte(`{"hits":{"hits":[{"_id":"a","_source":{"source":{"path":"private/file","revision":"v1"},"metadata":{"provider":"google_workspace","resource":"drive","shared_drive_id":"team","file_id":"file"}}}]}}`)
	for _, tc := range []struct {
		status  int
		headers []string
		code    string
		delay   int
	}{
		{429, []string{"60"}, "throttled", 60},
		{503, []string{"60"}, "unavailable", 60},
		{429, []string{"60", "90"}, "throttled", 0},
		{429, []string{"1e2"}, "throttled", 0},
		{503, []string{"86401"}, "unavailable", 0},
	} {
		for _, denyAt := range []int32{1, 2} {
			t.Run(fmt.Sprint(tc.status, tc.headers, denyAt), func(t *testing.T) {
				var calls atomic.Int32
				client := fixtureClient(t, func(r *http.Request) (int, any) {
					if calls.Add(1) == denyAt {
						return tc.status, map[string]any{"error": "sensitive"}
					}
					return 200, map[string]any{"id": "file", "version": "v1", "capabilities": map[string]any{"canDownload": true}}
				})
				fixture := client.Transport
				client.Transport = collaborationTransport(func(r *http.Request) (*http.Response, error) {
					resp, err := fixture.RoundTrip(r)
					if err == nil && resp.StatusCode == tc.status {
						resp.Header["Retry-After"] = tc.headers
					}
					return resp, err
				})
				c := &CollaborationConnector{ProviderName: ProviderGoogleWorkspace, DriveBase: "https://fixture.test", HTTPClient: withDriveScopes(client, "https://www.googleapis.com/auth/drive.readonly"), Services: []string{"drive"}}
				check := c.DriveViewer(CollaborationConfig{Resource: "drive", SharedDriveID: "team"})
				page, err := viewerPage(t.Context(), raw, SearchRequest{Limit: 1}, nil, "text", check)
				var failure *SearchFailure
				if denyAt == 1 {
					require.ErrorAs(t, err, &failure)
					require.Empty(t, page.Hits)
				} else {
					require.NoError(t, err)
					require.Len(t, page.Hits, 1)
					failure = page.verifyViewers(t.Context())
					require.NotNil(t, failure)
				}
				require.Equal(t, tc.code, failure.Code)
				require.Equal(t, tc.delay, failure.RetryAfter)
				require.Equal(t, denyAt, calls.Load())
			})
		}
	}
}

func TestViewerMicrosoftSnapshotThrottled(t *testing.T) {
	c := newMicrosoftConnectorFixture(t).connector
	c.AccessTokenSnapshot = func(context.Context) (TokenSnapshot, error) {
		return TokenSnapshot{}, &ProviderHTTPError{Status: 429, RetryAt: time.Now().Add(time.Minute)}
	}
	check := c.DriveViewer(CollaborationConfig{Resource: "drive", DriveID: "drive"})
	page := RankedPage{proofs: []viewerProof{{check: check, items: []ViewerItem{{FileID: "file"}}}}}
	require.Equal(t, &SearchFailure{Code: "throttled", RetryAfter: 60}, page.verifyViewers(t.Context()))
}

func TestViewerStopsOutstandingChecksOnThrottle(t *testing.T) {
	// Synchronize one full wave. The first failure should cancel all
	// outstanding requests and prevent the remaining waves.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	ready := make(chan struct{})
	var calls atomic.Int32
	client := fixtureClient(t, func(r *http.Request) (int, any) {
		if calls.Add(1) == 4 {
			close(ready)
		}
		select {
		case <-ready:
		case <-r.Context().Done():
		}
		if r.URL.Path == "/files/first" {
			return 429, nil
		}
		<-r.Context().Done()
		return 503, nil
	})
	c := &CollaborationConnector{ProviderName: ProviderGoogleWorkspace, DriveBase: "https://fixture.test", HTTPClient: withDriveScopes(client, "https://www.googleapis.com/auth/drive.readonly"), Services: []string{"drive"}}
	items := make([]ViewerItem, maxWindow)
	for i := range items {
		items[i] = ViewerItem{Provider: c.ProviderName, FileID: "file", Revision: "v1"}
	}
	items[0].FileID = "first"
	ok, err := c.DriveViewer(CollaborationConfig{Resource: "drive"})(ctx, items)
	require.Nil(t, ok)
	require.NoError(t, ctx.Err())
	require.Equal(t, &SearchFailure{Code: "throttled"}, err)
	require.Equal(t, int32(4), calls.Load())
}

func TestViewerGoogleDrive(t *testing.T) {
	client := withDriveScopes(fixtureClient(t, func(r *http.Request) (int, any) {
		if r.URL.Query().Get("alt") != "" || r.Header.Get("Authorization") != "Bearer fixture-drive-token" {
			return 500, nil
		}
		if r.URL.Path != "/files/file" {
			return 404, nil
		}
		return 200, map[string]any{"id": "file", "version": "v1", "capabilities": map[string]any{"canDownload": true}}
	}), "https://www.googleapis.com/auth/drive.readonly")
	c := &CollaborationConnector{ProviderName: ProviderGoogleWorkspace, DriveBase: "https://fixture.test", HTTPClient: client, Services: []string{"drive"}}
	item := ViewerItem{Provider: c.ProviderName, FileID: "file", Revision: "v1", DriveID: "team"}
	stale, denied, other := item, item, item
	stale.Revision = "v0"
	denied.FileID = "hidden"
	other.DriveID = "unrelated"
	ok, err := c.DriveViewer(CollaborationConfig{Resource: "drive", SharedDriveID: "team"})(t.Context(), []ViewerItem{item, stale, denied, other})
	require.NoError(t, err)
	require.Equal(t, []bool{true, false, false, false}, ok)
}

func TestViewerMicrosoftDrive(t *testing.T) {
	f := newMicrosoftConnectorFixture(t)
	cfg := CollaborationConfig{Resource: "drive", DriveID: "drive", SiteID: "contoso.sharepoint.com,site,web"}
	content, err := microsoftContentRevision(f.items["file"])
	require.NoError(t, err)
	v := ViewerItem{Provider: ProviderMicrosoft365, FileID: "file", DriveID: "drive", ContentRevision: content, ETag: "etag1", Revision: "v1"}
	check := f.connector.DriveViewer(cfg)
	ok, err := check(t.Context(), []ViewerItem{v})
	require.NoError(t, err)
	require.Equal(t, []bool{true}, ok)
	v.ETag = "different"
	ok, err = check(t.Context(), []ViewerItem{v})
	require.NoError(t, err)
	require.Equal(t, []bool{false}, ok)
	require.Zero(t, f.downloadCalls)
	f.connector.MicrosoftTenantID = "foreign"
	_, err = check(t.Context(), []ViewerItem{v})
	require.Error(t, err)
}

func TestViewerMicrosoftPublication(t *testing.T) {
	f := newMicrosoftConnectorFixture(t)
	var cfg CollaborationConfig
	require.NoError(t, json.Unmarshal(f.request.Config, &cfg))
	cfg.Permissions = &Permissions{Mode: "provider", Readers: []string{}}
	raw, err := json.Marshal(cfg)
	require.NoError(t, err)
	f.request.Config = raw
	inv, err := f.connector.Enumerate(t.Context(), f.request)
	require.NoError(t, err)
	require.Len(t, inv.Objects, 1)
	item := inv.Objects[0]
	require.Equal(t, "etag1", item.Metadata["viewer_etag"])
	body, err := f.connector.Read(t.Context(), f.request, item)
	require.NoError(t, err)
	doc, err := Normalize(f.request.SourceNamespace, item, body, *cfg.Permissions, time.Now())
	require.NoError(t, err)
	result, err := json.Marshal(map[string]any{"hits": map[string]any{"hits": []any{map[string]any{"_id": "example", "_source": doc}}}})
	require.NoError(t, err)
	viewer := newMicrosoftConnectorFixture(t)
	search := func() RankedPage {
		p, err := viewerPage(t.Context(), result, SearchRequest{Limit: 1}, CanonicalDocumentFields(), "content.text", viewer.connector.DriveViewer(cfg))
		require.NoError(t, err)
		return p
	}
	require.Len(t, search().Hits, 1)
	delete(viewer.items, "file")
	require.Empty(t, search().Hits)
	require.Zero(t, viewer.downloadCalls)
}
