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

const cluster_api_http = @import("api/cluster_api_http.zig");
const backups = @import("api/backups.zig");
const http_server = @import("api/http_server.zig");
const public_table_http = @import("api/public_table_http.zig");

test {
    _ = cluster_api_http;
    _ = backups;
    _ = @import("api/http_client.zig").consumer_tests;
    _ = @import("api/table_writes.zig").consumer_tests;
    _ = http_server;
    _ = public_table_http;
}

/// Implementation source choices for this compilation root.
pub const antfly_sources = @import("source_owner_physical.zig");

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};
