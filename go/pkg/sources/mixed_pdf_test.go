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
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMixedPDFText(t *testing.T) {
	for _, tool := range []string{"pdftotext", "pdftoppm", "tesseract"} {
		if _, e := exec.LookPath(tool); e != nil {
			t.Skipf("%s unavailable", tool)
		}
	}
	pdf, e := os.ReadFile("testdata/mixed-scan.pdf")
	require.NoError(t, e)
	text, e := ExtractAttachmentText(t.Context(), "mixed.pdf", "application/pdf", pdf)
	require.NoError(t, e)
	requireMixedPages(t, string(text))
}

func requireMixedPages(t *testing.T, text string) {
	t.Helper()
	const cover = "ANTFLY attachment check"
	const scan = "NWT-5316"
	require.Equal(t, 1, strings.Count(text, cover))
	require.Equal(t, 1, strings.Count(text, scan))
	require.Less(t, strings.Index(text, cover), strings.Index(text, scan))
}

// The provider and reader transports are local. The reader recognizes the pixels
// sent by the database; it never receives the PDF or canned marker text.
func TestMixedPDFDriveNativeSearch(t *testing.T) {
	endpoint := os.Getenv("ANTFLY_SOURCE_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires isolated native database")
	}
	_, e := exec.LookPath("tesseract")
	require.NoError(t, e, "native PDF smoke reader requires Tesseract")
	u, e := url.Parse(endpoint)
	require.NoError(t, e)
	require.Equal(t, "127.0.0.1", u.Hostname())
	drive := mixedPDFDriveFixture(t)
	reader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct{ Content json.RawMessage }
		}
		if e := json.NewDecoder(r.Body).Decode(&req); e != nil {
			http.Error(w, "invalid request", 400)
			return
		}
		for _, m := range req.Messages {
			var parts []struct {
				ImageURL struct{ URL string } `json:"image_url"`
			}
			if json.Unmarshal(m.Content, &parts) != nil {
				continue
			}
			for _, p := range parts {
				prefix, s, ok := strings.Cut(p.ImageURL.URL, ",")
				if !ok || !strings.HasPrefix(prefix, "data:image/") {
					continue
				}
				img, e := base64.StdEncoding.DecodeString(s)
				if e != nil {
					http.Error(w, "invalid image", 400)
					return
				}
				text, e := attachmentCommand(r.Context(), img, "tesseract", "stdin", "stdout")
				if e != nil {
					http.Error(w, "OCR failed", 500)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(map[string]any{"id": "local-ocr", "object": "chat.completion", "choices": []any{map[string]any{"index": 0, "message": map[string]any{"role": "assistant", "content": string(text)}, "finish_reason": "stop"}}})
				return
			}
		}
		http.Error(w, "no rendered page", 400)
	}))
	defer reader.Close()
	runner, _, _ := runnerFixture(t)
	runner.Factory = func(context.Context, Connection) (Connector, error) { return drive, nil }
	p := &Publisher{Endpoint: endpoint, Client: &http.Client{Transport: smokeDiagnosticTransport{t}}}
	table := fmt.Sprintf("mixed_drive_%d", time.Now().UnixNano())
	runner.Profile.Endpoint = endpoint
	runner.Profile.CatalogTable = table + "_catalog"
	runner.Profile.Connections["docs"] = Connection{Provider: ProviderGoogleDrive, CredentialsEnv: "TEST_DRIVE_CREDENTIALS"}
	src := &runner.Profile.Sources[0]
	src.Table = table
	src.Publication = "native"
	src.Config = json.RawMessage(`{"folder_id":"folder"}`)
	var svc *Service
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { svc.ServeHTTP(w, r) }))
	defer origin.Close()
	svc, e = NewService(ServiceOptions{Profile: runner.Profile, StateDir: t.TempDir(), PublicURL: origin.URL, AdminToken: serviceTestToken, MediaKey: serviceTestKey, Factory: runner.Factory})
	require.NoError(t, e)
	defer svc.Close()
	cfg := map[string]any{"ocr": map[string]any{"generator": map[string]any{"provider": "openai", "model": "local-tesseract", "url": reader.URL + "/v1", "api_key": "fixture"}}}
	units := map[string]any{"name": "pages", "kind": "asset", "template": "{{content.resource.uri}}", "content_type": "application/json", "producer": map[string]any{"type": "document_extraction", "config": cfg}}
	_, e = p.call(t.Context(), "POST", tablePath(table), map[string]any{"num_shards": 1, "indexes": map[string]any{"page_text": map[string]any{"type": "full_text", "sources": []any{map[string]any{"artifact": "pages", "field": "text"}}, "enrichments": []any{units}}}})
	require.NoError(t, e)
	t.Cleanup(func() {
		for _, name := range []string{table, table + "_catalog"} {
			p.call(context.Background(), "DELETE", tablePath(name), nil)
		}
	})
	res := serviceCall(svc, "POST", "/v1/sync", map[string]any{})
	require.Equal(t, 202, res.Code, res.Body.String())
	var job SyncJob
	require.NoError(t, json.Unmarshal(res.Body.Bytes(), &job))
	finished := waitServiceJob(t, svc, job.ID)
	require.Equal(t, "completed", finished.State, finished)
	var pages []string
	for i, term := range []string{"attachment", "5316"} {
		query := []byte(fmt.Sprintf(`{"full_text_index":"page_text","full_text_search":{"field":"text","match":%q},"limit":10}`, term))
		hit := mixedPDFSearchHit(t, func() ([]byte, error) { return p.Query(t.Context(), table, query) })
		var unit struct {
			ID   string `json:"unit_id"`
			Text string
		}
		require.NoError(t, json.Unmarshal(hit, &unit))
		require.Equal(t, fmt.Sprintf("page:%06d", i+1), unit.ID)
		pages = append(pages, unit.Text)
	}
	requireMixedPages(t, strings.Join(pages, "\n"))
}

func mixedPDFSearchHit(t *testing.T, search func() ([]byte, error)) json.RawMessage {
	t.Helper()
	var hit json.RawMessage
	require.Eventually(t, func() bool {
		raw, err := search()
		var result struct {
			Responses []struct {
				Hits struct {
					Hits []struct {
						Source json.RawMessage `json:"_source"`
					}
				}
			}
		}
		if err != nil || json.Unmarshal(raw, &result) != nil || len(result.Responses) != 1 || len(result.Responses[0].Hits.Hits) != 1 {
			return false
		}
		hit = result.Responses[0].Hits.Hits[0].Source
		return len(hit) > 0
	}, time.Minute, 250*time.Millisecond, "expected exactly one indexed result")
	return hit
}

func TestMixedPDFSharePointSearch(t *testing.T) {
	endpoint := os.Getenv("ANTFLY_SOURCE_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires isolated native database")
	}
	for _, tool := range []string{"pdftotext", "pdftoppm", "tesseract"} {
		_, err := exec.LookPath(tool)
		require.NoError(t, err, "SharePoint PDF smoke requires %s", tool)
	}
	u, err := url.Parse(endpoint)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1", u.Hostname())
	ctx := t.Context()
	runner, graph, _ := microsoftRunnerFixture(t)
	runner.Profile.Endpoint = endpoint
	runner.Publisher = &Publisher{Endpoint: endpoint}
	source := &runner.Profile.Sources[0]
	source.Table = fmt.Sprintf("mixed_sharepoint_%d", time.Now().UnixNano())
	runner.Profile.CatalogTable = source.Table + "_catalog"
	t.Cleanup(func() {
		for _, table := range []string{source.Table, runner.Profile.CatalogTable} {
			runner.Publisher.call(context.Background(), "DELETE", tablePath(table), nil)
		}
	})
	plan, stream, artifact, err := BuildTextProcessing(TextProcessingPreset{Name: "body", Field: "content.text"})
	require.NoError(t, err)
	source.SearchVersion = 2
	source.Processing = &plan
	source.Streams = []SearchStream{stream}
	source.Artifacts = []ArtifactBinding{artifact}
	pdf, err := os.ReadFile("testdata/mixed-scan.pdf")
	require.NoError(t, err)
	item := graph.items["file"]
	item.Name = "mixed.pdf"
	item.WebURL = "https://contoso.sharepoint.com/sites/team/Documents/mixed.pdf"
	item.Size = int64(len(pdf))
	item.File.MIME = "application/pdf"
	item.File.Hashes.QuickXorHash = microsoftQuickXor(pdf)
	graph.items["file"] = item
	graph.contents = map[string]string{"file": string(pdf)}
	root := graph.items["root"]
	root.Root = nil
	root.Parent.ID, root.Parent.DriveID = "drive-root", "drive"
	graph.items["root"] = root
	graph.items["drive-root"] = microsoftFixture(t, `{"id":"drive-root","name":"Library","folder":{},"root":{}}`)
	require.NoError(t, runner.Sync(ctx))
	binding := microsoftRunnerBinding(t, runner)
	for _, term := range []string{"attachment", "5316"} {
		mixedPDFSearchHit(t, func() ([]byte, error) {
			return runner.Publisher.Search(ctx, binding, SearchRequest{Stream: stream.Name, Mode: "full_text", Text: term})
		})
	}
	document := mixedPDFSearchHit(t, func() ([]byte, error) {
		return runner.Publisher.Query(ctx, source.Table, []byte(`{"fields":["content"],"limit":10}`))
	})
	var record struct{ Content struct{ Text string } }
	require.NoError(t, json.Unmarshal(document, &record))
	requireMixedPages(t, record.Content.Text)
}

func mixedPDFDriveFixture(t *testing.T) *GoogleConnector {
	t.Helper()
	pdf, e := os.ReadFile("testdata/mixed-scan.pdf")
	require.NoError(t, e)
	return driveFixtureWithPDF(t, pdf)
}

func driveFixtureWithPDF(t *testing.T, pdf []byte) *GoogleConnector {
	t.Helper()
	drive := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files/folder":
			fmt.Fprint(w, `{"id":"folder","mimeType":"application/vnd.google-apps.folder"}`)
		case "/files":
			fmt.Fprintf(w, `{"files":[{"id":"file","name":"mixed.pdf","mimeType":"application/pdf","size":"%d","version":"1"}]}`, len(pdf))
		case "/files/file":
			if r.URL.Query().Get("alt") == "media" {
				http.ServeContent(w, r, "mixed.pdf", time.Time{}, bytes.NewReader(pdf))
				return
			}
			fmt.Fprint(w, `{"id":"file","version":"1","capabilities":{"canDownload":true}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(drive.Close)
	return &GoogleConnector{ProviderName: ProviderGoogleDrive, APIBase: drive.URL, HTTPClient: withDriveScopes(drive.Client(), "https://www.googleapis.com/auth/drive.readonly")}
}
