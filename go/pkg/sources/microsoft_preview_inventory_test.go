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
	"fmt"
	"github.com/stretchr/testify/require"
	"io"
	"net/http"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestMicrosoftPreviewTraversesSelectedFolderWithBoundedMetadata(t *testing.T) {
	for _, scenario := range []string{"complete", "paged", "foreign-parent", "foreign-next"} {
		t.Run(scenario, func(t *testing.T) {
			f := newMicrosoftConnectorFixture(t)
			calls := 0
			f.connector.HTTPClient = &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				require.Equal(t, "graph.microsoft.com", r.URL.Hostname())
				if r.URL.Path == "/v1.0/drives/drive/items/root" {
					return microsoftTestResponse(200, `{"id":"root","folder":{},"webUrl":"https://contoso.sharepoint.com/sites/team/Documents"}`), nil
				}
				require.Equal(t, "/v1.0/drives/drive/items/root/children", r.URL.Path)
				parent := "root"
				if scenario == "foreign-parent" {
					parent = "other"
				}
				file := `{"id":"file","name":"report.txt","size":3,"eTag":"etag1","webUrl":"https://contoso.sharepoint.com/sites/team/Documents/report.txt","parentReference":{"id":"` + parent + `","driveId":"drive"},"file":{"mimeType":"text/plain"}}`
				switch scenario {
				case "paged":
					token := r.URL.Query().Get("$skipToken")
					next := "one"
					if token != "" {
						next = token + "x"
					}
					return microsoftTestResponse(200, fmt.Sprintf(`{"value":[],"@odata.nextLink":"https://graph.microsoft.com/v1.0/drives/drive/items/root/children?$skiptoken=%s"}`, next)), nil
				case "foreign-next":
					return microsoftTestResponse(200, `{"value":[`+file+`],"@odata.nextLink":"https://evil.example/token"}`), nil
				}
				unsupported := `{"id":"legacy","name":"legacy.xls","size":3,"eTag":"legacy","webUrl":"https://contoso.sharepoint.com/sites/team/Documents/legacy.xls","parentReference":{"id":"root","driveId":"drive"},"file":{"mimeType":"application/vnd.ms-excel"}}`
				return microsoftTestResponse(200, `{"value":[`+file+`,`+unsupported+`]}`), nil
			})}
			r := f.request
			r.Preview = true
			inventory, err := f.connector.microsoftInventory(t.Context(), r, CollaborationConfig{DriveID: "drive", FolderItemID: "root", SiteID: "site"})
			if scenario == "foreign-parent" || scenario == "foreign-next" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.False(t, inventory.Authoritative)
			require.False(t, inventory.AdditiveOnly)
			if scenario == "paged" {
				require.Equal(t, 11, calls)
				require.Equal(t, "false", inventory.ProviderState["microsoft_preview_complete"])
				return
			}
			require.Equal(t, 2, calls)
			require.Len(t, inventory.Objects, 1)
			require.Equal(t, "2", inventory.ProviderState["microsoft_preview_observed_files"])
			require.Equal(t, "true", inventory.ProviderState["microsoft_preview_complete"])
			require.JSONEq(t, `{".xls":1}`, inventory.ProviderState["microsoft_preview_unsupported"])
		})
	}
}

func TestMicrosoftPreviewDownloadEnforcesSmallByteLimit(t *testing.T) {
	c := newMicrosoftConnectorFixture(t).connector
	read := 0
	c.DownloadTransport = microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(&previewCountingReader{reader: strings.NewReader(strings.Repeat("x", microsoftPreviewFileBytes+100)), read: &read}), Request: r}, nil
	})
	ctx := context.WithValue(t.Context(), microsoftPreviewDownloadLimit{}, true)
	_, err := c.microsoftDownload(ctx, "https://contoso.sharepoint.com/file", map[string]bool{"contoso.sharepoint.com": true})
	require.Error(t, err)
	require.Equal(t, microsoftPreviewFileBytes+1, read)
}

type previewCountingReader struct {
	reader io.Reader
	read   *int
}

func (r *previewCountingReader) Read(b []byte) (int, error) {
	n, err := r.reader.Read(b)
	*r.read += n
	return n, err
}

func TestMicrosoftPreviewDoesNotPublishQuarantineObservations(t *testing.T) {
	fixture, _, _ := microsoftHydrationFixture(t)
	called := false
	fixture.connector.OnQuarantine = func(context.Context, CoverageEntry) error { called = true; return nil }
	fixture.connector.Extractor = func(context.Context, string, string, []byte) ([]byte, error) { return nil, ErrInvalidInput }
	request := fixture.request
	request.Preview = true
	inventory, err := fixture.connector.Enumerate(t.Context(), request)
	require.NoError(t, err)
	require.Empty(t, inventory.Objects)
	require.False(t, called)
	require.NotNil(t, fixture.connector.OnQuarantine, "ordinary acquisition callback must be restored")
}
func TestMicrosoftPreviewTextIsSmallValidUTF8WithoutChangingNormalExtraction(t *testing.T) {
	c := newMicrosoftConnectorFixture(t).connector
	c.Extractor = func(context.Context, string, string, []byte) ([]byte, error) {
		return []byte(strings.Repeat("😀", 4096)), nil
	}
	item := microsoftFixture(t, `{"name":"sample.txt","file":{"mimeType":"text/plain"}}`)
	ctx := context.WithValue(t.Context(), microsoftPreviewDownloadLimit{}, true)
	text, err := c.microsoftExtract(ctx, item, []byte("abc"))
	require.NoError(t, err)
	require.LessOrEqual(t, len(text), 8192)
	require.True(t, utf8.Valid(text))
	normal, err := c.microsoftExtract(t.Context(), item, []byte("abc"))
	require.NoError(t, err)
	require.Len(t, normal, 16384)
}

func TestMicrosoftPreviewStopsDownloadingAfterThreeReadableSamples(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	original := fixture.items["file"]
	for index := 0; index < 4; index++ {
		item := original
		item.ID = fmt.Sprintf("sample-%d", index)
		item.Name = fmt.Sprintf("sample-%d.txt", index)
		item.WebURL = "https://contoso.sharepoint.com/sites/team/Documents/" + item.Name
		fixture.items[item.ID] = item
	}
	request := fixture.request
	request.Preview = true
	inventory, err := fixture.connector.Enumerate(t.Context(), request)
	require.NoError(t, err)
	require.Len(t, inventory.Objects, 3)
	require.Equal(t, 3, fixture.downloadCalls)
	require.Equal(t, "5", inventory.ProviderState["microsoft_preview_observed_files"])
}
