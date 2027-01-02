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

// Test roots also exercise the concrete HTTP handler.
const distributed = @import("source_owner_distributed.zig");
pub const physical_db = distributed.physical_db;
pub const selected_db = distributed.selected_db;
pub const table_reads = distributed.table_reads;
pub const table_writes = distributed.table_writes;
pub const lake_execution_backend = distributed.lake_execution_backend;
pub const local_query = distributed.local_query;
pub const local_write = distributed.local_write;
pub const local_test_sources = distributed.local_test_sources;
pub const http_server = @import("api/http_server.zig");
