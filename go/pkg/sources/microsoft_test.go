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
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type microsoftConnectorFixture struct {
	contents      map[string]string
	itemDenied    map[string]bool
	deltaOmit     map[string]bool
	onGraph       func()
	connector     *CollaborationConnector
	request       Request
	items         map[string]microsoftDriveItem
	rootDenied    bool
	partial       bool
	deltaStatus   int
	ownDrive      string
	tokenCalls    int
	graphCalls    int
	downloadCalls int
}

func newMicrosoftConnectorFixture(t *testing.T) *microsoftConnectorFixture {
	t.Helper()
	fixture := &microsoftConnectorFixture{ownDrive: "drive", items: map[string]microsoftDriveItem{}}
	for _, raw := range []string{
		`{"id":"root","name":"Documents","folder":{},"root":{},"webUrl":"https://contoso.sharepoint.com/sites/team/Documents"}`,
		`{"id":"file","name":"report.txt","size":3,"eTag":"etag1","webUrl":"https://contoso.sharepoint.com/sites/team/Documents/report.txt","parentReference":{"id":"root","driveId":"drive"},"file":{"mimeType":"text/plain","hashes":{"quickXorHash":"YRDDGAAAAAAAAAAAAwAAAAAAAAA="}}}`,
	} {
		item := microsoftFixture(t, raw)
		fixture.items[item.ID] = item
	}
	fixture.request = Request{Mode: ImportModeSource, SourceNamespace: "job/test", Config: json.RawMessage(`{"site_id":"contoso.sharepoint.com,site,web","drive_id":"drive","folder_item_id":"root","resource":"drive"}`)}
	fixture.connector = &CollaborationConnector{ProviderName: ProviderMicrosoft365, MicrosoftTenantID: "tenant", MicrosoftObjectID: "user", MicrosoftResolver: microsoftPublicResolver()}
	fixture.connector.AccessTokenSnapshot = func(context.Context) (TokenSnapshot, error) {
		fixture.tokenCalls++
		return TokenSnapshot{Bearer: fmt.Sprintf("snapshot-%d", fixture.tokenCalls), Expiry: time.Now().Add(time.Hour), TenantID: "tenant", ObjectID: "user", GrantedScopes: []string{"Sites.Read.All"}, CredentialGeneration: int64(fixture.tokenCalls)}, nil
	}
	fixture.connector.HTTPClient = &http.Client{Transport: microsoftTestTransport(func(request *http.Request) (*http.Response, error) {
		fixture.graphCalls++
		if fixture.onGraph != nil {
			fixture.onGraph()
		}
		require.Equal(t, fmt.Sprintf("Bearer snapshot-%d", fixture.tokenCalls), request.Header.Get("Authorization"))
		require.Equal(t, "graph.microsoft.com", request.URL.Hostname())
		path := strings.TrimPrefix(request.URL.Path, "/v1.0")
		switch path {
		case "/me/drive":
			raw, _ := json.Marshal(map[string]string{"id": fixture.ownDrive, "driveType": "business"})
			return microsoftTestResponse(200, string(raw)), nil
		case "/drives/drive/items/root/children":
			if fixture.rootDenied {
				return microsoftTestResponse(403, "denied"), nil
			}
			if request.URL.Query().Get("$top") == "100" {
				var children []microsoftDriveItem
				for _, item := range fixture.items {
					if item.Parent.ID == "root" {
						children = append(children, item)
					}
				}
				if children == nil {
					children = []microsoftDriveItem{}
				}
				raw, _ := json.Marshal(map[string]any{"value": children})
				return microsoftTestResponse(200, string(raw)), nil
			}
			return microsoftTestResponse(200, `{"value":[]}`), nil
		case "/drives/drive/root/delta":
			if fixture.deltaStatus != 0 {
				return microsoftTestResponse(fixture.deltaStatus, "transient provider prose"), nil
			}
			if fixture.partial && request.URL.Query().Get("page") == "2" {
				response := microsoftTestResponse(429, "")
				response.Header.Set("Retry-After", "60")
				return response, nil
			}
			var items []microsoftDriveItem
			ids := make([]string, 0, len(fixture.items))
			for id := range fixture.items {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			for _, id := range ids {
				if fixture.deltaOmit[id] {
					continue
				}
				items = append(items, fixture.items[id])
			}
			page := microsoftDeltaPage{Value: items, Delta: "https://graph.microsoft.com/v1.0/drives/drive/root/delta?token=done"}
			if fixture.partial {
				page.Delta = ""
				page.Next = "https://graph.microsoft.com/v1.0/drives/drive/root/delta?page=2"
			}
			raw, _ := json.Marshal(page)
			return microsoftTestResponse(200, string(raw)), nil
		}
		if strings.HasPrefix(path, "/drives/drive/items/") {
			suffix := strings.TrimPrefix(path, "/drives/drive/items/")
			if strings.HasSuffix(suffix, "/children") {
				folder, ok := fixture.items[strings.TrimSuffix(suffix, "/children")]
				if !ok || folder.Folder == nil {
					return microsoftTestResponse(404, ""), nil
				}
				if fixture.rootDenied {
					return microsoftTestResponse(403, ""), nil
				}
				return microsoftTestResponse(200, `{"value":[]}`), nil
			}
			if strings.HasSuffix(suffix, "/content") {
				response := microsoftTestResponse(302, "")
				response.Header.Set("Location", "https://contoso.sharepoint.com/download/"+strings.TrimSuffix(suffix, "/content")+"?secret=ephemeral")
				return response, nil
			}
			if fixture.itemDenied[suffix] {
				return microsoftTestResponse(403, "denied"), nil
			}
			item, ok := fixture.items[suffix]
			if !ok {
				return microsoftTestResponse(404, "not found"), nil
			}
			if fixture.rootDenied && suffix == "root" {
				return microsoftTestResponse(403, "denied"), nil
			}
			raw, _ := json.Marshal(item)
			return microsoftTestResponse(200, string(raw)), nil
		}
		t.Fatalf("unexpected Graph request %s", request.URL.String())
		return nil, nil
	})}
	fixture.connector.DownloadTransport = microsoftTestTransport(func(request *http.Request) (*http.Response, error) {
		fixture.downloadCalls++
		require.Equal(t, "contoso.sharepoint.com", request.URL.Hostname())
		require.Empty(t, request.Header.Get("Authorization"))
		body := "abc"
		if content, ok := fixture.contents[strings.TrimPrefix(request.URL.Path, "/download/")]; ok {
			body = content
		}
		return microsoftTestResponse(200, body), nil
	})
	return fixture
}

func TestM365PublicConnectorRoundTripAndStableIdentity(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	c, r := fixture.connector, fixture.request
	require.NoError(t, c.Validate(t.Context(), r))
	inventory, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.True(t, inventory.Authoritative)
	require.Len(t, inventory.Objects, 1)
	item := inventory.Objects[0]
	require.Equal(t, "m365://job/test/drive/drive/file", item.ID)
	require.Equal(t, "report.txt", item.Path)
	require.Equal(t, ProviderMicrosoft365, item.SourceKind)
	require.True(t, ownedID(item.ID, r.SourceNamespace))
	before := fixture.tokenCalls
	graphCalls := fixture.graphCalls
	text, err := c.Read(t.Context(), r, item)
	require.NoError(t, err)
	require.Equal(t, "abc", string(text))
	require.Equal(t, 7, fixture.graphCalls-graphCalls, "root probe, metadata and ancestry before and after one content request")
	require.Equal(t, before+1, fixture.tokenCalls, "one snapshot covers the entire read")
	require.NoError(t, c.CheckAccess(t.Context(), r, item))
	require.NoError(t, c.ValidateInventory(t.Context(), r, inventory))
	require.NoError(t, c.AuthorizeInventory(t.Context(), r, inventory))
	file := fixture.items["file"]
	file.Name = "renamed.txt"
	fixture.items["file"] = file
	next, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, item.ID, next.Objects[0].ID)
	require.NotEqual(t, item.Revision, next.Objects[0].Revision)
	_, err = c.Read(t.Context(), r, item)
	var changed *RevisionChangedError
	require.ErrorAs(t, err, &changed, "stale provenance must not be silently republished")
	require.NoError(t, c.AuthorizeInventory(t.Context(), r, inventory), "authority renewal allows remote edits to a retained publication")
}

// A drive delta and a direct item GET may report different metadata even
// when the file stays unchanged throughout discovery and acquisition.
func TestM365AcquisitionRecoversFromStaleDeltaRevision(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	c, r := fixture.connector, fixture.request
	c.MicrosoftDirectHydration = true
	transport := c.HTTPClient.Transport
	c.HTTPClient.Transport = microsoftTestTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != "/v1.0/drives/drive/root/delta" {
			return transport.RoundTrip(req)
		}
		stale := fixture.items["file"]
		file := *stale.File
		file.Hashes.QuickXorHash = microsoftQuickXor([]byte("old content"))
		stale.File = &file
		stale.Size = int64(len("old content"))
		page := microsoftDeltaPage{
			Value: []microsoftDriveItem{fixture.items["root"], stale},
			Delta: "https://graph.microsoft.com/v1.0/drives/drive/root/delta?token=done",
		}
		raw, err := json.Marshal(page)
		require.NoError(t, err)
		return microsoftTestResponse(200, string(raw)), nil
	})
	inventory, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.Len(t, inventory.Objects, 1)
	text, err := c.Read(t.Context(), r, inventory.Objects[0])
	require.NoError(t, err)
	require.Equal(t, "abc", string(text))
	require.NoError(t, c.ValidateInventory(t.Context(), r, inventory))
}

func TestM365PartialInventoryAllowsAdditionsButNeverRemovals(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	fixture.partial = true
	inventory, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.False(t, inventory.Authoritative)
	require.Len(t, inventory.Objects, 1)
	require.NotEmpty(t, inventory.Diagnostics)
	require.NoError(t, fixture.connector.ValidateInventory(t.Context(), fixture.request, inventory))
	err = fixture.connector.ValidateAbsentSources(t.Context(), fixture.request, []string{"m365://job/test/drive/drive/previous-file"})
	require.ErrorIs(t, err, ErrInventoryIncomplete)
}

func TestM365AbsentSourcesRequiresFreshCompleteDelta(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	inventory, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	id := inventory.Objects[0].ID
	require.ErrorIs(t, fixture.connector.ValidateAbsentSources(t.Context(), fixture.request, []string{id}), ErrInventoryIncomplete)
	tombstone := fixture.items["file"]
	tombstone.Deleted = &struct{}{}
	fixture.items["file"] = tombstone
	require.NoError(t, fixture.connector.ValidateAbsentSources(t.Context(), fixture.request, []string{id}))
	for _, status := range []int{404, 410, 429, 503} {
		fixture.deltaStatus = status
		require.Error(t, fixture.connector.ValidateAbsentSources(t.Context(), fixture.request, []string{id}))
	}
	fixture.deltaStatus = 0
	for _, foreign := range []string{"m365://job/another/drive/drive/file", "m365://job/test/drive/other/file", "m365://job/test/drive/drive/../file"} {
		require.ErrorIs(t, fixture.connector.ValidateAbsentSources(t.Context(), fixture.request, []string{foreign}), ErrInvalidInput)
	}
}

func TestM365RevokedRootDeniesAllPublicAuthorityPaths(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	inventory, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	fixture.rootDenied = true
	_, err = fixture.connector.Enumerate(t.Context(), fixture.request)
	require.Error(t, err)
	_, err = fixture.connector.Read(t.Context(), fixture.request, inventory.Objects[0])
	require.Error(t, err)
	require.Error(t, fixture.connector.CheckAccess(t.Context(), fixture.request, inventory.Objects[0]))
	require.Error(t, fixture.connector.ValidateInventory(t.Context(), fixture.request, inventory))
	require.Error(t, fixture.connector.AuthorizeInventory(t.Context(), fixture.request, Inventory{}))
	require.Zero(t, fixture.downloadCalls)
}

func TestM365OneDriveGrantIsBoundToOwnBusinessDrive(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	fixture.request.Config = json.RawMessage(`{"drive_id":"drive","folder_item_id":"root"}`)
	fixture.connector.AccessTokenSnapshot = func(context.Context) (TokenSnapshot, error) {
		fixture.tokenCalls++
		return TokenSnapshot{Bearer: fmt.Sprintf("snapshot-%d", fixture.tokenCalls), Expiry: time.Now().Add(time.Hour), TenantID: "tenant", ObjectID: "user", GrantedScopes: []string{"Files.Read"}}, nil
	}
	_, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	fixture.ownDrive = "other-drive"
	_, err = fixture.connector.Enumerate(t.Context(), fixture.request)
	require.Error(t, err)
}

func TestM365PublicConfigValidation(t *testing.T) {
	c := &CollaborationConnector{ProviderName: ProviderMicrosoft365}
	for _, config := range []string{
		`{}`, `{"drive_id":"..","folder_item_id":"root"}`, `{"drive_id":"drive","folder_item_id":"bad/root"}`,
		`{"drive_id":"drive","folder_item_id":"root","site_id":"bad?site"}`,
		`{"drive_id":"drive","folder_item_id":"root","max_objects":10001}`,
		`{"drive_id":"drive","folder_item_id":"root","folder_id":"other"}`,
		`{"drive_id":"drive","folder_item_id":"root","resource":"mail"}`,
		`{"drive_id":"drive","folder_item_id":"root","source_url":"https://evil.example/file"}`,
		`{"drive_id":"drive","folder_item_id":"root","source_url":"https://contoso.sharepoint.com/file?token=secret"}`,
	} {
		require.ErrorIs(t, c.Validate(t.Context(), Request{Mode: ImportModeSource, Config: json.RawMessage(config)}), ErrInvalidInput, config)
	}
}

func TestM365TextOnlyPublicationIsExplicit(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	c := fixture.connector
	for _, publication := range []string{"native", "media"} {
		_, err := PublicationConnector(c, Source{Publication: publication})
		require.ErrorIs(t, err, ErrInvalidInput)
	}
	connector, err := PublicationConnector(c, Source{Publication: "text"})
	require.NoError(t, err)
	require.Same(t, c, connector)
	item := Item{SourceKind: ProviderMicrosoft365, Metadata: map[string]any{"attachment_id": "file", "mime_type": "application/pdf"}}
	require.False(t, UsesNativeResource(Source{Publication: "native"}, item))
	require.ErrorIs(t, c.CheckMedia(t.Context(), fixture.request, item), ErrInvalidInput)
	_, err = c.OpenMedia(t.Context(), fixture.request, item, MediaRange{})
	require.ErrorIs(t, err, ErrInvalidInput)
	_, _, err = c.AcquireMedia(t.Context(), fixture.request, item)
	require.ErrorIs(t, err, ErrInvalidInput)
}

func TestM365FiltersAndRetryUseStableProviderIdentity(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	r := fixture.request
	r.RetrySourceKeys = []string{"report.txt"}
	inventory, err := fixture.connector.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.Empty(t, inventory.Objects)
	require.False(t, inventory.Authoritative)
	r.RetrySourceKeys = []string{"m365://job/test/drive/drive/file"}
	inventory, err = fixture.connector.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.Len(t, inventory.Objects, 1)
	r.RetrySourceKeys = nil
	r.Preview = true
	inventory, err = fixture.connector.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.False(t, inventory.Authoritative)
	r.Preview = false
	r.Config = json.RawMessage(`{"drive_id":"drive","folder_item_id":"root","suffixes":[".pdf"]}`)
	inventory, err = fixture.connector.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.Empty(t, inventory.Objects)
}

func TestM365ExplicitMaxObjectsIsNonAuthoritativeSample(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	other := fixture.items["file"]
	other.ID = "second"
	other.Name = "second.txt"
	fixture.items[other.ID] = other
	r := fixture.request
	r.Config = json.RawMessage(`{"drive_id":"drive","folder_item_id":"root","max_objects":1}`)
	inventory, err := fixture.connector.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.Len(t, inventory.Objects, 1)
	require.False(t, inventory.Authoritative)
	require.ErrorIs(t, fixture.connector.ValidateAbsentSources(t.Context(), r, []string{microsoftRecordID(r, CollaborationConfig{DriveID: "drive"}, "second")}), ErrInventoryIncomplete)
}

func TestM365SelectionCapAppliesAfterFilters(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	template := fixture.items["file"]
	for i := 0; i < maxImportSourceObjects; i++ {
		extra := template
		extra.ID = fmt.Sprintf("extra-%05d", i)
		extra.Name = extra.ID + ".bin"
		fixture.items[extra.ID] = extra
	}
	inventory, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.ErrorIs(t, err, errMicrosoftSelectionLimit)
	require.Empty(t, inventory.Objects, "hard cap failure must not publish a truncated selection")
	r := fixture.request
	r.Config = json.RawMessage(`{"drive_id":"drive","folder_item_id":"root","suffixes":[".txt"]}`)
	inventory, err = fixture.connector.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.True(t, inventory.Authoritative)
	require.Len(t, inventory.Objects, 1)
}

func TestM365PartialAncestryRetainsOnlyProvenAdditions(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	orphan := fixture.items["file"]
	orphan.ID = "orphan"
	orphan.Parent.ID = "missing"
	fixture.items[orphan.ID] = orphan
	inventory, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.False(t, inventory.Authoritative)
	require.Len(t, inventory.Objects, 1)
	require.Equal(t, "m365://job/test/drive/drive/file", inventory.Objects[0].ID)
}

func TestM365ParentRenameRepublishesProvenanceWithStableID(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	folder := microsoftFixture(t, `{"id":"folder","name":"Campaigns","folder":{},"parentReference":{"id":"root","driveId":"drive"}}`)
	fixture.items[folder.ID] = folder
	file := fixture.items["file"]
	file.Parent.ID = "folder"
	fixture.items[file.ID] = file
	initial, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.Equal(t, "Campaigns/report.txt", initial.Objects[0].Path)
	folder.Name = "Archive"
	fixture.items[folder.ID] = folder
	next, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.Equal(t, "Archive/report.txt", next.Objects[0].Path)
	require.Equal(t, initial.Objects[0].ID, next.Objects[0].ID)
	require.NotEqual(t, initial.Objects[0].Revision, next.Objects[0].Revision)
	_, err = fixture.connector.Read(t.Context(), fixture.request, initial.Objects[0])
	var changed *RevisionChangedError
	require.ErrorAs(t, err, &changed)
	text, err := fixture.connector.Read(t.Context(), fixture.request, next.Objects[0])
	require.NoError(t, err)
	require.Equal(t, "abc", string(text))
}

func TestM365MoveOutRemovesMembershipAndDeniesAccess(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	folder := microsoftFixture(t, `{"id":"selected","name":"Campaigns","folder":{},"parentReference":{"id":"root","driveId":"drive"}}`)
	fixture.items[folder.ID] = folder
	fixture.request.Config = json.RawMessage(`{"drive_id":"drive","folder_item_id":"selected"}`)
	file := fixture.items["file"]
	file.Parent.ID = "selected"
	fixture.items[file.ID] = file
	initial, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.Len(t, initial.Objects, 1)
	file.Parent.ID = "root"
	fixture.items[file.ID] = file
	next, err := fixture.connector.Enumerate(t.Context(), fixture.request)
	require.NoError(t, err)
	require.True(t, next.Authoritative)
	require.Empty(t, next.Objects)
	require.Error(t, fixture.connector.CheckAccess(t.Context(), fixture.request, initial.Objects[0]))
	require.NoError(t, fixture.connector.ValidateAbsentSources(t.Context(), fixture.request, []string{initial.Objects[0].ID}))
}

func TestM365AuthorityRetainsPermissionTTLValidation(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	for _, ttl := range []int{-1, 59, 86401} {
		r := fixture.request
		r.Config = json.RawMessage(fmt.Sprintf(`{"drive_id":"drive","folder_item_id":"root","permission_ttl_seconds":%d}`, ttl))
		before := fixture.graphCalls
		require.ErrorIs(t, fixture.connector.AuthorizeInventory(t.Context(), r, Inventory{}), ErrInvalidInput)
		require.Equal(t, before, fixture.graphCalls)
	}
}

func TestM365RunnerPublishesAndReconcilesCompleteInventory(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	runner, _, backend := runnerFixture(t)
	runner.Profile.Connections["docs"] = Connection{Provider: ProviderMicrosoft365}
	runner.Profile.Sources[0].Config = fixture.request.Config
	runner.Profile.Sources[0].Publication = "text"
	runner.Factory = func(context.Context, Connection) (Connector, error) { return fixture.connector, nil }
	require.NoError(t, runner.Sync(t.Context()))
	backend.mu.Lock()
	require.Len(t, backend.records, 1)
	backend.mu.Unlock()
	// Deletion is proven by a new complete root delta and a separate fresh
	// absence scan before the existing ownership-aware publication cleanup.
	item := fixture.items["file"]
	item.Deleted = &struct{}{}
	fixture.items[item.ID] = item
	require.NoError(t, runner.Sync(t.Context()))
	backend.mu.Lock()
	defer backend.mu.Unlock()
	require.Empty(t, backend.records)
	require.Equal(t, 1, backend.deletes)
}

func TestM365NoCapabilitiesPersisted(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	runner, _, _ := runnerFixture(t)
	runner.Profile.Connections["docs"] = Connection{Provider: ProviderMicrosoft365}
	runner.Profile.Sources[0].Config = fixture.request.Config
	runner.Profile.Sources[0].Publication = "text"
	runner.Factory = func(context.Context, Connection) (Connector, error) { return fixture.connector, nil }
	require.NoError(t, runner.Sync(t.Context()))
	checked := 0
	require.NoError(t, filepath.WalkDir(runner.StateDir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, secret := range []string{"snapshot-", "secret=ephemeral", "/download?"} {
			require.NotContains(t, string(data), secret, path)
		}
		checked++
		return nil
	}))
	require.Positive(t, checked)
	data, err := os.ReadFile(runner.CatalogPath)
	require.NoError(t, err)
	require.NotContains(t, string(data), "secret=ephemeral")
	require.NotContains(t, string(data), "snapshot-")
}

func TestM365RetainedReadsRecheckCurrentPathFilters(t *testing.T) {
	fixture, _, _ := microsoftHydrationFixture(t)
	r := fixture.request
	r.Config = []byte(`{"site_id":"site","drive_id":"drive","folder_item_id":"root","exclude_patterns":["private/*"]}`)
	inventory, err := fixture.connector.Enumerate(t.Context(), r)
	require.NoError(t, err)
	item := inventory.Objects[0]
	require.NotEmpty(t, item.ContentRef)
	fixture.items["private"] = microsoftFixture(t, `{"id":"private","name":"private","folder":{},"parentReference":{"id":"root"}}`)
	file := fixture.items["file"]
	file.Parent.ID = "private"
	fixture.items["file"] = file
	require.Error(t, fixture.connector.AuthorizeInventory(t.Context(), r, inventory))
	_, err = fixture.connector.Read(t.Context(), r, item)
	require.True(t, microsoftConfirmedDenial(err))
}

func TestM365OfficeViewerProvenanceSurvivesPreviewAndPublication(t *testing.T) {
	f := newMicrosoftConnectorFixture(t)
	file := f.items["file"]
	base := "https://contoso.sharepoint.com/sites/team/_layouts/15/Doc.aspx"
	document := "%7B12121212-1111-4111-8111-111111111111%7D"
	file.WebURL = base + "?sourcedoc=" + document + "&file=report.txt&tempauth=private"
	f.items["file"] = file
	for _, preview := range []bool{true, false} {
		r := f.request
		r.Preview = preview
		inv, err := f.connector.Enumerate(t.Context(), r)
		require.NoError(t, err)
		require.Len(t, inv.Objects, 1)
		require.Equal(t, base+"?sourcedoc="+document, inv.Objects[0].URL)
	}
}
