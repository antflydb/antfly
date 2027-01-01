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
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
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

func TestViewerDriveTransientResponses(t *testing.T) {
	for _, target := range []struct {
		name, provider string
		requests       int
	}{
		{"google", ProviderGoogleWorkspace, 1},
		{"graph-content", ProviderMicrosoft365, 1},
		{"graph-metadata", ProviderMicrosoft365, 2},
	} {
		for _, tc := range []struct {
			status int
			code   string
		}{
			{429, "throttled"},
			{503, "unavailable"},
		} {
			for _, stalled := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%d/stalled=%t", target.name, tc.status, stalled), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						ctx, cancel := context.WithTimeout(t.Context(), time.Second)
						defer cancel()
						calls := 0
						client := &http.Client{Transport: collaborationTransport(func(r *http.Request) (*http.Response, error) {
							calls++
							if calls < target.requests {
								resp := microsoftTestResponse(http.StatusFound, "")
								resp.Header.Set("Location", "https://contoso.sharepoint.com/report.txt")
								return resp, nil
							}
							resp := microsoftTestResponse(tc.status, "private provider diagnostics")
							resp.Header.Set("Retry-After", "60")
							if stalled {
								resp.Body = stalledPublisherBody{r.Context()}
							}
							return resp, nil
						})}
						var c *CollaborationConnector
						cfg := CollaborationConfig{Resource: "drive"}
						item := ViewerItem{Provider: target.provider, FileID: "file", Revision: "v1"}
						if target.provider == ProviderGoogleWorkspace {
							c = &CollaborationConnector{ProviderName: target.provider, DriveBase: "https://fixture.test", HTTPClient: withDriveScopes(client, "https://www.googleapis.com/auth/drive.readonly"), Services: []string{"drive"}}
						} else {
							c = newMicrosoftConnectorFixture(t).connector
							c.HTTPClient = client
							cfg.DriveID, item.DriveID = "drive", "drive"
							item.ETag, item.ContentRevision = "etag1", "revision"
						}
						allowed, failure := checkViewers(ctx, "viewer_recheck", c.DriveViewer(cfg), []ViewerItem{item})
						require.NoError(t, ctx.Err())
						require.Nil(t, allowed)
						require.Equal(t, &SearchFailure{Code: tc.code, RetryAfter: 60}, failure)
						require.Equal(t, target.requests, calls)
					})
				})
			}
		}
	}
}

func TestViewerGoogleDriveGrantPerPass(t *testing.T) {
	var tokens, reads atomic.Int32
	source := googleTestTokenSource(func() (*oauth2.Token, error) {
		pass := tokens.Add(1)
		scope := "drive.metadata.readonly"
		switch pass {
		case 1:
			scope = "drive.readonly"
		case 2:
			scope = "drive.file"
		}
		token := &oauth2.Token{AccessToken: fmt.Sprint(pass)}
		return token.WithExtra(map[string]any{"scope": "https://www.googleapis.com/auth/" + scope}), nil
	})
	client := fixtureClient(t, func(r *http.Request) (int, any) {
		reads.Add(1)
		if r.Header.Get("Authorization") != fmt.Sprint("Bearer ", tokens.Load()) {
			return 401, nil
		}
		id := strings.TrimPrefix(r.URL.Path, "/files/")
		return 200, map[string]any{"id": id, "version": "v1", "isAppAuthorized": id != "file0", "capabilities": map[string]any{"canDownload": true}}
	})
	client.Transport = &oauth2.Transport{Base: client.Transport, Source: source}
	c := &CollaborationConnector{ProviderName: ProviderGoogleWorkspace, DriveBase: "https://fixture.test", HTTPClient: client, Services: []string{"drive"}}
	check := c.DriveViewer(CollaborationConfig{Resource: "drive", SharedDriveID: "team"})
	items := make([]ViewerItem, 8)
	for i := range items {
		items[i] = ViewerItem{Provider: c.ProviderName, FileID: fmt.Sprint("file", i), DriveID: "team", Revision: "v1"}
	}
	for _, skipped := range [][]ViewerItem{nil, {
		{Provider: c.ProviderName, FileID: "file", DriveID: "other", Revision: "v1"},
		{Provider: c.ProviderName, FileID: "invalid/id", DriveID: "team", Revision: "v1"},
		{Provider: c.ProviderName, FileID: "file", DriveID: "team"},
	}} {
		allowed, err := check(t.Context(), skipped)
		require.NoError(t, err)
		require.Equal(t, make([]bool, len(skipped)), allowed)
	}
	require.Zero(t, tokens.Load())
	require.Zero(t, reads.Load())

	allowed, err := check(t.Context(), items)
	require.NoError(t, err)
	require.Equal(t, []bool{true, true, true, true, true, true, true, true}, allowed)
	require.Equal(t, int32(1), tokens.Load())
	require.Equal(t, int32(len(items)), reads.Load())

	// A fresh drive.file grant denies file0 despite its download capability.
	page := RankedPage{proofs: []viewerProof{{check: check, items: items}}}
	require.Equal(t, &SearchFailure{Code: "access_changed"}, page.verifyViewers(t.Context()))
	require.Equal(t, int32(2), tokens.Load())
	require.Equal(t, int32(2*len(items)), reads.Load())

	// Metadata-only scope cannot authorize even an app-approved file.
	allowed, err = check(t.Context(), items)
	require.NoError(t, err)
	require.Equal(t, make([]bool, len(items)), allowed)
	require.Equal(t, int32(3), tokens.Load())
	require.Equal(t, int32(2*len(items)), reads.Load())
}

func TestViewerDeadlineWhileGoogleCredentialsRefresh(t *testing.T) {
	for _, pooled := range []bool{false, true} {
		t.Run(fmt.Sprintf("pooled=%t", pooled), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				source := googleTestTokenSource(func() (*oauth2.Token, error) {
					if calls.Add(1) == 1 {
						time.Sleep(10 * time.Second) // OAuth keeps a longer-lived credential context.
					}
					return nil, &GoogleHTTPError{Status: 503}
				})
				client := &http.Client{Transport: &oauth2.Transport{Source: source}}
				if pooled {
					client = GoogleHTTPClient(t.Context(), &google.Credentials{TokenSource: source})
				}
				c := &CollaborationConnector{ProviderName: ProviderGoogleWorkspace, HTTPClient: client, Services: []string{"drive"}}
				cfg := CollaborationConfig{Resource: "drive"}
				check := c.DriveViewer(cfg)
				items := []ViewerItem{{Provider: c.ProviderName, FileID: "file", Revision: "v1"}}
				start := time.Now()
				for i := 0; i < 3; i++ {
					if pooled {
						check = c.DriveViewer(cfg)
					}
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					got, err := check(ctx, items)
					cancel()
					require.Nil(t, got)
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.Equal(t, time.Duration(i+1)*time.Second, time.Since(start))
					require.Equal(t, int32(1), calls.Load(), "cancelled waiters must not pile up refreshes")
				}
				time.Sleep(8 * time.Second)
				_, err := check(t.Context(), items)
				require.Error(t, err)
				require.Equal(t, int32(2), calls.Load(), "the next pass must try a fresh grant")
			})
		})
	}
}

func TestViewerGoogleDriveRefreshFailure(t *testing.T) {
	for _, code := range []int{200, 429, 503} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var tokens, reads atomic.Int32
			source := googleTestTokenSource(func() (*oauth2.Token, error) {
				tokens.Add(1)
				if code == 200 {
					cancel()
					return (&oauth2.Token{AccessToken: "fixture"}).WithExtra(map[string]any{"scope": "https://www.googleapis.com/auth/drive.readonly"}), nil
				}
				return nil, &oauth2.RetrieveError{Response: &http.Response{StatusCode: code, Header: http.Header{"Retry-After": {"60"}}}}
			})
			client := fixtureClient(t, func(*http.Request) (int, any) {
				reads.Add(1)
				return 500, nil
			})
			client.Transport = &oauth2.Transport{Base: client.Transport, Source: source}
			c := &CollaborationConnector{ProviderName: ProviderGoogleWorkspace, DriveBase: "https://fixture.test", HTTPClient: client, Services: []string{"drive"}}
			check := c.DriveViewer(CollaborationConfig{Resource: "drive"})
			items := make([]ViewerItem, maxWindow)
			for i := range items {
				items[i] = ViewerItem{Provider: c.ProviderName, FileID: fmt.Sprint("file", i), Revision: "v1"}
			}
			allowed, failure := checkViewers(ctx, "viewer_check", check, items)
			require.Nil(t, allowed)
			switch code {
			case 200:
				require.Equal(t, &SearchFailure{Code: "timeout"}, failure)
				_, err := check(ctx, items)
				require.ErrorIs(t, err, context.Canceled)
			case 429:
				require.Equal(t, &SearchFailure{Code: "throttled", RetryAfter: 60}, failure)
			case 503:
				require.Equal(t, &SearchFailure{Code: "unavailable", RetryAfter: 60}, failure)
			}
			require.Equal(t, int32(1), tokens.Load())
			require.Zero(t, reads.Load())
		})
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
