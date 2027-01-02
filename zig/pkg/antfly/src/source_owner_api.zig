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

// Only API owners import the handler. Zig tracks even unused literal imports.
const common = @import("source_owner_common.zig");
pub const http_server = @import("api/http_server.zig");
pub const physical_db = common.physical_db;
pub const selected_db = common.selected_db;
pub const table_reads = common.table_reads;
pub const table_writes = common.table_writes;
pub const local_query = common.local_query;
pub const local_write = common.local_write;
pub const local_test_sources = common.local_test_sources;
