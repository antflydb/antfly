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
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Real extraction, publication and native search with a controlled Graph edge.
// This does not qualify live Microsoft consent, policy behavior or pilot use.
func TestMicrosoftNativeM1Journey(t *testing.T) {
	endpoint := os.Getenv("ANTFLY_SOURCES_E2E_URL")
	if endpoint == "" {
		t.Skip("set ANTFLY_SOURCES_E2E_URL to an isolated native server")
	}
	u, err := url.Parse(endpoint)
	require.NoError(t, err)
	require.True(t, u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback())
	_, err = exec.LookPath("pdftotext")
	require.NoError(t, err, "M1 PDF journey requires the real PDF extractor")
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	runner, graph, _ := microsoftRunnerFixture(t)
	runner.Profile.Endpoint = endpoint
	runner.Publisher = &Publisher{Endpoint: endpoint}
	runner.Profile.Sources[0].Table = fmt.Sprintf("microsoft_m1_%d", time.Now().UnixNano())
	plan, stream, artifact, err := BuildTextProcessing(TextProcessingPreset{Name: "body", Field: "content.text"})
	require.NoError(t, err)
	runner.Profile.Sources[0].SearchVersion = 2
	runner.Profile.Sources[0].Processing = &plan
	runner.Profile.Sources[0].Streams = []SearchStream{stream}
	runner.Profile.Sources[0].Artifacts = []ArtifactBinding{artifact}
	const phrase = "orbitalquartz fifteenthpage"
	pdf := microsoftM1PDF(phrase)
	item := graph.items["file"]
	item.Name = "page-fifteen.pdf"
	item.Size = int64(len(pdf))
	item.WebURL = "https://contoso.sharepoint.com/sites/team/Documents/page-fifteen.pdf"
	item.File.MIME = "application/pdf"
	item.File.Hashes.QuickXorHash = microsoftQuickXor(pdf)
	graph.items["file"] = item
	graph.contents = map[string]string{"file": string(pdf)}
	root := graph.items["root"]
	root.Root = nil
	root.Parent.ID, root.Parent.DriveID = "drive-root", "drive"
	graph.items["root"] = root
	graph.items["drive-root"] = microsoftFixture(t, `{"id":"drive-root","name":"Library","folder":{},"root":{}}`)
	require.NoError(t, runner.Sync(ctx), "Graph selection -> real PDF extraction -> native publication")
	binding := microsoftRunnerBinding(t, runner)
	require.Equal(t, "searchable", binding.Status)
	search := func() ([]byte, int, error) {
		raw, err := runner.Publisher.Search(ctx, microsoftRunnerBinding(t, runner), SearchRequest{Stream: stream.Name, Mode: "full_text", Text: phrase})
		if err != nil {
			return raw, 0, err
		}
		var result struct {
			Responses []struct {
				Hits struct {
					Hits []json.RawMessage `json:"hits"`
				} `json:"hits"`
			} `json:"responses"`
		}
		if err := json.Unmarshal(raw, &result); err != nil {
			return raw, 0, err
		}
		n := 0
		for _, response := range result.Responses {
			n += len(response.Hits.Hits)
		}
		return raw, n, nil
	}
	require.Eventually(t, func() bool { _, n, err := search(); return err == nil && n == 1 }, time.Minute, 200*time.Millisecond, "page-15 phrase must become searchable")
	raw, n, err := search()
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Contains(t, string(raw), "contoso.sharepoint.com", "search evidence retains the browser provenance")
	require.NotContains(t, string(raw), "secret=ephemeral")
	if evidence := os.Getenv("ANTFLY_M1_EVIDENCE_DIR"); evidence != "" {
		require.NoError(t, os.MkdirAll(evidence, 0700))
		require.NoError(t, os.WriteFile(filepath.Join(evidence, "page-fifteen.pdf"), pdf, 0600))
		require.NoError(t, os.WriteFile(filepath.Join(evidence, "search-response.json"), raw, 0600))
	}
	t.Log("page-15 PDF phrase searchable through real native runtime; SharePoint provenance retained")
	graph.partial = true
	require.NoError(t, runner.Sync(ctx), "partial delta with throttle retains the accepted copy")
	_, n, err = search()
	require.NoError(t, err)
	require.Equal(t, 1, n)
	t.Log("controlled mid-delta throttle retained searchable prior content")
	graph.partial = false
	item.Parent.ID = "outside"
	graph.items["file"] = item
	graph.items["outside"] = microsoftFixture(t, `{"id":"outside","name":"Outside","folder":{},"parentReference":{"id":"drive-root","driveId":"drive"}}`)
	// The selected root remains present; the moved file's new parent is not a
	// descendant of that selection. A complete baseline proves the move out.
	require.NoError(t, runner.Sync(ctx))
	require.Eventually(t, func() bool { _, n, err := search(); return err == nil && n == 0 }, time.Minute, 200*time.Millisecond, "move out must leave native search")
	t.Log("complete out-of-selection move removed the file from native search")
	item.Parent.ID = "root"
	graph.items["file"] = item
	require.NoError(t, runner.Sync(ctx))
	require.Eventually(t, func() bool { _, n, err := search(); return err == nil && n == 1 }, time.Minute, 200*time.Millisecond)
	graph.rootDenied = true
	require.Error(t, runner.Sync(ctx), "confirmed delegated denial must withdraw publication authority")
	withdrawn := microsoftRunnerBinding(t, runner)
	require.Equal(t, "stale", withdrawn.Status)
	require.Nil(t, withdrawn.ValidUntil)
	_, _, err = search()
	require.Error(t, err, "source-aware search must reject withdrawn publication")
	t.Log("controlled delegated denial withdrew source-aware search immediately; raw local table access is not a hosted authorization demo")
}

// A deterministic valid 15-page PDF with the search phrase only on page 15.
func microsoftM1PDF(phrase string) []byte {
	var out bytes.Buffer
	out.WriteString("%PDF-1.4\n")
	objects := []string{"<< /Type /Catalog /Pages 2 0 R >>", ""}
	var kids []string
	for i := 0; i < 15; i++ {
		kids = append(kids, fmt.Sprintf("%d 0 R", i+3))
	}
	objects[1] = "<< /Type /Pages /Count 15 /Kids [" + strings.Join(kids, " ") + "] >>"
	for i := 0; i < 15; i++ {
		objects = append(objects, fmt.Sprintf("<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 33 0 R >> >> /Contents %d 0 R >>", i+18))
	}
	for i := 0; i < 15; i++ {
		text := fmt.Sprintf("Ordinary page %d", i+1)
		if i == 14 {
			text = phrase
		}
		stream := "BT /F1 12 Tf 72 720 Td (" + text + ") Tj ET\n"
		objects = append(objects, fmt.Sprintf("<< /Length %d >>\nstream\n%sendstream", len(stream), stream))
	}
	objects = append(objects, "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>")
	offsets := []int{0}
	for i, object := range objects {
		offsets = append(offsets, out.Len())
		fmt.Fprintf(&out, "%d 0 obj\n%s\nendobj\n", i+1, object)
	}
	xref := out.Len()
	fmt.Fprintf(&out, "xref\n0 %d\n0000000000 65535 f \n", len(offsets))
	for _, offset := range offsets[1:] {
		fmt.Fprintf(&out, "%010d 00000 n \n", offset)
	}
	fmt.Fprintf(&out, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets), xref)
	return out.Bytes()
}
