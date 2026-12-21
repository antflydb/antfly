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
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPDFEmptyOCRPage(t *testing.T) {
	for _, tool := range []string{"pdftotext", "pdftoppm", "tesseract"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s unavailable", tool)
		}
	}
	t.Run("no searchable pages", func(t *testing.T) {
		var warnings []AttachmentDiagnostic
		ctx := WithAttachmentDiagnostic(t.Context(), func(d AttachmentDiagnostic) { warnings = append(warnings, d) })
		text, err := ExtractAttachmentText(ctx, "drawing.pdf", "application/pdf", integrationPDFStream("50 50 100 100 re f"))
		require.ErrorContains(t, err, "no extractable text")
		require.Empty(t, text)
		require.Equal(t, []AttachmentDiagnostic{{Name: "drawing.pdf", Page: 1, Code: "pdf_page_ocr_empty"}}, warnings)
	})

	for _, test := range []struct {
		name, drawing string
		unreadable    bool
	}{
		{"blank page", "", false},
		{"visible page with no recognizable text", "50 50 100 100 re f", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			pdf := pdfWithLastDrawing(t, test.drawing)
			var warnings []AttachmentDiagnostic
			ctx := WithAttachmentDiagnostic(t.Context(), func(d AttachmentDiagnostic) { warnings = append(warnings, d) })
			text, err := ExtractAttachmentText(ctx, "fixture.pdf", "application/pdf", pdf)
			require.NoError(t, err)
			require.Contains(t, string(text), "Ordinary page 1")
			require.NotContains(t, string(text), "pdf_page_ocr_empty")
			if test.unreadable {
				require.Equal(t, []AttachmentDiagnostic{{Name: "fixture.pdf", Page: 15, Code: "pdf_page_ocr_empty"}}, warnings)
			} else {
				require.Empty(t, warnings)
			}
		})
	}
}

func pdfWithLastDrawing(t *testing.T, drawing string) []byte {
	t.Helper()
	const lastPage = "BT /F1 12 Tf 72 720 Td (last-page) Tj ET"
	pdf := microsoftM1PDF("last-page")
	require.Contains(t, string(pdf), lastPage)
	// Preserve stream lengths and xref offsets when replacing the page drawing.
	stream := bytes.Repeat([]byte(" "), len(lastPage))
	copy(stream, drawing)
	return bytes.Replace(pdf, []byte(lastPage), stream, 1)
}

func TestPDFBlankPageNeedsNoTesseract(t *testing.T) {
	dir := t.TempDir()
	for _, tool := range []string{"pdftotext", "pdftoppm"} {
		path, err := exec.LookPath(tool)
		if err != nil {
			t.Skipf("%s unavailable", tool)
		}
		require.NoError(t, os.Symlink(path, filepath.Join(dir, tool)))
	}
	t.Setenv("PATH", dir)
	pdf := pdfWithLastDrawing(t, "")
	for _, file := range []struct{ name, mime string }{
		{"renamed.txt", "application/pdf"},
		{"report.pdf", "text/plain"},
		{"report.pdf", "application/pdf"},
	} {
		text, err := ExtractAttachmentText(t.Context(), file.name, file.mime, pdf)
		require.NoError(t, err)
		require.Contains(t, string(text), "Ordinary page 1")
	}
	_, err := ExtractAttachmentText(t.Context(), "marked.pdf", "application/pdf", pdfWithLastDrawing(t, "50 50 100 100 re f"))
	require.ErrorContains(t, err, "tesseract")
}
