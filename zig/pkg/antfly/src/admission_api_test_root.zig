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

//! Public admission/validation responses without a linked inference kernel.
pub const antfly_sources = @import("source_owner_physical.zig");
pub const local_test_sources = @import("local_test_sources.zig");
test {
    _ = @import("api/public_table_http.zig");
    _ = @import("api/query_request_diagnostics.zig");
    _ = @import("api/http_server.zig");
    _ = @import("api/transactions.zig");
    _ = @import("api/linear_merge.zig");
    _ = @import("api/table_contract.zig");
    _ = @import("serverless/api/http_handler.zig");
}
