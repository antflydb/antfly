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
	"fmt"
	"io"
)

const googleSheetMIME = "application/vnd.google-apps.spreadsheet"
const workbookExportMIME = "application/vnd.oasis.opendocument.spreadsheet"

// ODS includes every sheet. Decode only displayed cell text, never scripts,
// formulas, external links or data repeated according to untrusted attributes.
func extractWorkbook(ctx context.Context, data []byte, limit int) ([]byte, error) {
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	var part *zip.File
	for _, f := range z.File {
		if f.Name != "content.xml" {
			continue
		}
		if part != nil || f.UncompressedSize64 > maxImportSourceObjectBytes {
			return nil, fmt.Errorf("invalid or oversized workbook content")
		}
		part = f
	}
	if part == nil {
		return nil, fmt.Errorf("missing workbook content")
	}
	f, err := part.Open()
	if err != nil {
		return nil, err
	}
	defer f.Close()
	d := xml.NewDecoder(io.LimitReader(f, maxImportSourceObjectBytes+1))
	var text bytes.Buffer
	const table = "urn:oasis:names:tc:opendocument:xmlns:table:1.0"
	const paragraph = "urn:oasis:names:tc:opendocument:xmlns:text:1.0"
	var sheets, cell, para int
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		tok, err := d.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name {
			case xml.Name{Space: table, Local: "table"}:
				sheets++
				for _, a := range t.Attr {
					if a.Name.Space == table && a.Name.Local == "name" {
						text.WriteString(a.Value)
						text.WriteByte('\n')
					}
				}
			case xml.Name{Space: table, Local: "table-cell"}:
				cell++
			case xml.Name{Space: paragraph, Local: "p"}:
				para++
			}
		case xml.CharData:
			if cell > 0 && para > 0 {
				text.Write(t)
			}
		case xml.EndElement:
			switch t.Name {
			case xml.Name{Space: table, Local: "table-cell"}:
				cell--
			case xml.Name{Space: paragraph, Local: "p"}:
				para--
				if cell > 0 {
					text.WriteByte('\n')
				}
			}
		}
		if text.Len() > limit {
			return nil, fmt.Errorf("%w: workbook text exceeds byte limit", ErrInvalidInput)
		}
	}
	if sheets == 0 || d.InputOffset() > maxImportSourceObjectBytes {
		return nil, fmt.Errorf("invalid workbook content")
	}
	return text.Bytes(), nil
}
