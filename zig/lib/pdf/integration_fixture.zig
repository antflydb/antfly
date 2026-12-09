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

pub const two_page_pdf = @embedFile("testdata/two_page_text_fixture.pdf");
pub const reader_two_lines_scanned_pdf = @embedFile("testdata/reader_two_lines_scanned_fixture.pdf");
pub const empty_ruled_grid_pdf = @embedFile("testdata/empty_ruled_grid_fixture.pdf");
pub const incremental_xref_pdf = @embedFile("testdata/xref-incremental.pdf");
