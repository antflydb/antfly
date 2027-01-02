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

//! Compiled owner of the api_kernel runtime entry points.

const options = @import("build_options");
pub const statement_terminal_trace = @hasDecl(options, "statement_terminal_trace") and options.statement_terminal_trace;

pub const antfly_tables = @import("antfly_runtime_tables").native;
pub const antfly_shared_sql_metadata = @import("runtime_functions.zig").share_metadata;
// StdHttpExecutor routes every HTTPS request through HTTPX. Its std.http
// client is only used for plain HTTP with redirects disabled.
pub const std_options: @import("std").Options = .{ .http_disable_tls = true };
pub const antfly_shared_audio = @import("runtime_functions.zig").share_audio;
pub const antfly_shared_functions = @import("runtime_functions.zig").enabled;
pub const antfly_sources = @import("source_owner_api.zig");

/// Inline compatibility owner; native builds select the separate control root.
pub const lake_execution_backend = @import("api/lake_execution_build_impl.zig");

const std = @import("std");
pub const std_options = @import("runtime_library_options.zig").options;

const bridge = @import("runtime_bridge.zig");

const process = @import("runtime_process.zig");

const runtimeEntry = process.runtimeEntry;

const exportInternal = process.exportInternal;

pub const storage_backend_erased = @import("antfly_local_sources").storage_backend_erased;

pub const lsm_backend = @import("antfly_local_sources").storage_lsm_backend_mod;

const api_kernel_exports = @import("api/kernel_exports.zig");

comptime {
    exportInternal(&api_kernel_exports.getFunctionTable, "antfly_api_kernel_get_function_table");
}

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};
