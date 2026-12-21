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
	"archive/zip"
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"image"
	"image/png"
	"io"
	"log/slog"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/net/html"
)

// AttachmentExtractor must return complete, bounded UTF-8 text or an error.
// Applications may inject their document/OCR service without changing acquisition.
type AttachmentExtractor func(context.Context, string, string, []byte) ([]byte, error)

// AttachmentDiagnostic identifies content omitted from normalized attachment text.
// Page is one-based; Name is provider-supplied and may be private.
type AttachmentDiagnostic struct {
	Name string
	Page int
	Code string
}

type attachmentDiagnosticKey struct{}

// WithAttachmentDiagnostic installs a synchronous observer for attachment warnings.
// Observers on a parent context continue to receive the same warnings.
func WithAttachmentDiagnostic(ctx context.Context, fn func(AttachmentDiagnostic)) context.Context {
	if fn == nil {
		return ctx
	}
	if parent, _ := ctx.Value(attachmentDiagnosticKey{}).(func(AttachmentDiagnostic)); parent != nil {
		next := fn
		fn = func(d AttachmentDiagnostic) { parent(d); next(d) }
	}
	return context.WithValue(ctx, attachmentDiagnosticKey{}, fn)
}

func reportAttachmentDiagnostic(ctx context.Context, d AttachmentDiagnostic) {
	if fn, _ := ctx.Value(attachmentDiagnosticKey{}).(func(AttachmentDiagnostic)); fn != nil {
		fn(d)
		return
	}
	// An unconfigured caller can still observe the omission. Keep private
	// filenames out of the process-wide log.
	slog.WarnContext(ctx, "PDF page omitted from extracted text", "code", d.Code, "page", d.Page)
}

func htmlText(data []byte) []byte {
	z := html.NewTokenizer(bytes.NewReader(data))
	var out strings.Builder
	ignored := 0
	for {
		switch z.Next() {
		case html.ErrorToken:
			return []byte(strings.TrimSpace(out.String()))
		case html.StartTagToken:
			name, _ := z.TagName()
			switch string(name) {
			case "script", "style":
				ignored++
			case "br", "p", "div", "li", "tr":
				out.WriteByte('\n')
			}
		case html.EndTagToken:
			name, _ := z.TagName()
			if (string(name) == "script" || string(name) == "style") && ignored > 0 {
				ignored--
			}
		case html.TextToken:
			if ignored == 0 {
				out.Write(z.Text())
			}
		}
	}
}

// A document exhausting its own budget is an extraction failure. Only
// cancellation by the caller should stop the entire acquisition.
var errAttachmentTimeout = errors.New("attachment extraction exceeded its time limit")

// ExtractAttachmentText supports text/HTML, DOCX/PPTX, PDF (Poppler, with Tesseract for textless pages), and
// images (tesseract). Missing tools and unsupported formats fail explicitly.
// Input is sent over stdin; all pages share one extraction deadline.
func ExtractAttachmentText(ctx context.Context, name, mime string, data []byte) ([]byte, error) {
	if len(data) > maxImportSourceObjectBytes {
		return nil, fmt.Errorf("attachment exceeds byte limit")
	}
	ctx, cancel := context.WithTimeoutCause(ctx, 60*time.Second, errAttachmentTimeout)
	defer cancel()
	mime = strings.ToLower(strings.TrimSpace(strings.Split(mime, ";")[0]))
	ext := strings.ToLower(filepath.Ext(name))
	var text []byte
	var err error
	switch {
	// Drive filenames can be changed independently of the underlying MIME type.
	case mime == "application/pdf" || (ext == ".pdf" && bytes.HasPrefix(data, []byte("%PDF-"))):
		text, err = extractPDFText(ctx, name, data)
	case mime == "text/html" || ext == ".html" || ext == ".htm":
		text = htmlText(data)
	case strings.HasPrefix(mime, "text/") || mime == "application/json" || mime == "application/xml" || ext == ".md" || ext == ".txt" || ext == ".csv":
		text = data
	case ext == ".docx" || ext == ".pptx" || mime == "application/vnd.openxmlformats-officedocument.wordprocessingml.document" || mime == "application/vnd.openxmlformats-officedocument.presentationml.presentation":
		text, err = officeAttachmentText(data)
	case ext == ".pdf":
		text, err = extractPDFText(ctx, name, data)
	case strings.HasPrefix(mime, "image/"):
		text, err = attachmentCommand(ctx, data, "tesseract", "stdin", "stdout")
	default:
		return nil, fmt.Errorf("%w: attachment %q (%s) requires a configured extractor", ErrExtractorRequired, name, mime)
	}
	if err != nil {
		return nil, err
	}
	if len(text) > maxImportSourceObjectBytes || !utf8.Valid(text) || bytes.IndexByte(text, 0) >= 0 {
		return nil, fmt.Errorf("attachment extraction did not produce bounded UTF-8 text")
	}
	if len(bytes.TrimSpace(text)) == 0 && len(data) > 0 {
		return nil, fmt.Errorf("attachment has no extractable text; OCR or another extractor is required")
	}
	return text, nil
}

func officeAttachmentText(data []byte) ([]byte, error) {
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	var total int64
	found := false
	for _, file := range z.File {
		if file.Name != "word/document.xml" && !(strings.HasPrefix(file.Name, "ppt/slides/slide") && strings.HasSuffix(file.Name, ".xml")) {
			continue
		}
		found = true
		if file.UncompressedSize64 > maxImportSourceObjectBytes || total+int64(file.UncompressedSize64) > maxImportSourceObjectBytes {
			return nil, fmt.Errorf("office attachment exceeds expanded byte limit")
		}
		r, err := file.Open()
		if err != nil {
			return nil, err
		}
		b, err := readBounded(r)
		r.Close()
		if err != nil {
			return nil, err
		}
		total += int64(len(b))
		d := xml.NewDecoder(bytes.NewReader(b))
		for {
			t, err := d.Token()
			if err == io.EOF {
				break
			}
			if err != nil {
				return nil, err
			}
			switch t := t.(type) {
			case xml.StartElement:
				if t.Name.Local == "t" {
					var s string
					if err := d.DecodeElement(&s, &t); err != nil {
						return nil, err
					}
					out.WriteString(s)
				}
				if t.Name.Local == "tab" {
					out.WriteByte('\t')
				}
			case xml.EndElement:
				if t.Name.Local == "p" {
					out.WriteByte('\n')
				}
			}
		}
	}
	if !found {
		return nil, fmt.Errorf("office attachment lacks document text")
	}
	return out.Bytes(), nil
}

// Poppler terminates each page with a form feed, including textless pages.
func extractPDFText(ctx context.Context, name string, data []byte) ([]byte, error) {
	native, err := attachmentCommand(ctx, data, "pdftotext", "-layout", "-enc", "UTF-8", "-", "-")
	if err != nil {
		return nil, err
	}
	var merged cappedOutput
	pages := bytes.TrimSuffix(native, []byte{'\f'})
	pageNumber, ocrPages := 0, 0
	offset, copiedThrough := 0, 0
	for page := range bytes.SplitSeq(pages, []byte{'\f'}) {
		pageNumber++
		pageStart := offset
		offset += len(page) + 1
		if len(bytes.TrimSpace(page)) != 0 {
			continue
		}
		ocrPages++
		if ocrPages > 100 {
			return nil, fmt.Errorf("PDF exceeds the 100-page OCR budget")
		}
		text, err := ocrPDFPage(ctx, name, data, pageNumber)
		if err != nil {
			return nil, err
		}
		// Copy the original text and page separators up to this replacement.
		if _, err := merged.Write(native[copiedThrough:pageStart]); err != nil {
			return nil, err
		}
		if _, err := merged.Write(text); err != nil {
			return nil, err
		}
		copiedThrough = pageStart + len(page)
	}
	if ocrPages == 0 {
		return native, nil
	}
	if _, err := merged.Write(native[copiedThrough:]); err != nil {
		return nil, err
	}
	return merged.buf.Bytes(), nil
}

func ocrPDFPage(ctx context.Context, name string, data []byte, pageNumber int) ([]byte, error) {
	n := strconv.Itoa(pageNumber)
	rendered, err := attachmentCommand(ctx, data, "pdftoppm", "-f", n, "-l", n, "-singlefile", "-scale-to", "2100", "-png", "-")
	if err != nil {
		return nil, err
	}
	blank, err := blankPDFPage(rendered)
	if err != nil || blank {
		return nil, err
	}
	text, err := attachmentCommand(ctx, rendered, "tesseract", "stdin", "stdout")
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(text)) != 0 {
		return text, nil
	}
	reportAttachmentDiagnostic(ctx, AttachmentDiagnostic{Name: name, Page: pageNumber, Code: "pdf_page_ocr_empty"})
	return nil, nil
}

// Poppler composites the page onto white. Only a completely white render can
// bypass OCR without risking a silent omission.
func blankPDFPage(rendered []byte) (bool, error) {
	page, err := png.Decode(bytes.NewReader(rendered))
	if err != nil {
		return false, fmt.Errorf("decode rendered PDF page: %w", err)
	}
	// Poppler emits opaque RGB PNGs. Scan the tightly packed decoded
	// bytes directly to avoid boxing millions of colors through image.At.
	if rgba, ok := page.(*image.RGBA); ok {
		for _, component := range rgba.Pix {
			if component != 0xff {
				return false, nil
			}
		}
		return true, nil
	}
	bounds := page.Bounds()
	for y := bounds.Min.Y; y < bounds.Max.Y; y++ {
		for x := bounds.Min.X; x < bounds.Max.X; x++ {
			r, g, b, _ := page.At(x, y).RGBA()
			if r != 0xffff || g != 0xffff || b != 0xffff {
				return false, nil
			}
		}
	}
	return true, nil
}

// Named buffer prevents io.Copy from bypassing Write via bytes.Buffer.ReadFrom.
type cappedOutput struct{ buf bytes.Buffer }

func (b *cappedOutput) Write(p []byte) (int, error) {
	if len(p) > maxImportSourceObjectBytes-b.buf.Len() {
		return 0, fmt.Errorf("extracted output exceeds byte limit")
	}
	return b.buf.Write(p)
}
func attachmentCommand(ctx context.Context, data []byte, executable string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, executable, args...)
	cmd.Stdin = bytes.NewReader(data)
	var out cappedOutput
	cmd.Stdout = &out
	if err := cmd.Run(); err != nil {
		if context.Cause(ctx) == errAttachmentTimeout {
			return nil, errAttachmentTimeout
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, exec.ErrNotFound) {
			return nil, fmt.Errorf("%w: attachment extraction requires %s or an injected extractor", ErrExtractorRequired, executable)
		}
		return nil, fmt.Errorf("%s attachment extraction failed: %w", executable, err)
	}
	return out.buf.Bytes(), nil
}
