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

// Package sources acquires and normalizes provider content independently of a
// scheduler, credential store, Cloud account, or database deployment.
package sources

import (
	"context"
	"slices"
)

func (item *Item) captureOmittedPDFPages(ctx context.Context) context.Context {
	return WithAttachmentDiagnostic(ctx, func(d AttachmentDiagnostic) {
		if d.Code == "pdf_page_ocr_empty" && d.Page > 0 && !slices.Contains(item.OmittedPDFPages, d.Page) {
			item.OmittedPDFPages = append(item.OmittedPDFPages, d.Page)
		}
	})
}
