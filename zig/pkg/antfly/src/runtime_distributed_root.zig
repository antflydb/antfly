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

//! Compiled owner of the distributed runtime entry points.

const options = @import("build_options");
pub const statement_decoder = @hasDecl(options, "statement_decoder") and options.statement_decoder;
pub const statement_migrate = @hasDecl(options, "statement_migrate") and options.statement_migrate;
pub const statement_fresh = @hasDecl(options, "statement_fresh") and options.statement_fresh;
pub const statement_mounted_migration = @hasDecl(options, "statement_mounted_migration") and options.statement_mounted_migration;
pub const statement_ordered_apply = @hasDecl(options, "statement_ordered_apply") and options.statement_ordered_apply;
pub const statement_terminal_trace = @hasDecl(options, "statement_terminal_trace") and options.statement_terminal_trace;
pub const statement_qualification_table = if (@hasDecl(options, "statement_qualification_table")) options.statement_qualification_table else "";
pub const antfly_sources = @import("source_owner_control.zig");

/// Inline compatibility owner; native builds select the separate control root.
pub const lake_execution_backend = @import("api/lake_execution_build_impl.zig");

const std = @import("std");

const bridge = @import("runtime_bridge.zig");

const process = @import("runtime_process.zig");

const runtimeEntry = process.runtimeEntry;

const exportInternal = process.exportInternal;

pub const storage_backend_erased = @import("antfly_local_sources").storage_backend_erased;

pub const lsm_backend = @import("antfly_local_sources").storage_lsm_backend_mod;

const standby_runtime = @import("cmd/standby.zig");

const data_runtime = @import("data/runtime.zig");

const metadata_runtime = @import("metadata/runtime.zig");

const standalone_runtime = @import("standalone/runtime.zig");

fn runData(init: std.process.Init, _: []const u8, args: *std.process.Args.Iterator) !void {
    return data_runtime.runFromIterator(init, "antfly", args);
}

fn runStandby(init: std.process.Init, _: []const u8, args: *std.process.Args.Iterator) !void {
    return standby_runtime.runFromIterator(init, "antfly", args);
}

fn runMetadata(init: std.process.Init, _: []const u8, args: *std.process.Args.Iterator) !void {
    return metadata_runtime.runFromIterator(init, "antfly", args);
}

fn runStandalone(init: std.process.Init, _: []const u8, args: *std.process.Args.Iterator) !void {
    return standalone_runtime.runFromIterator(init, "antfly", args);
}

fn dataEntry(context: *const bridge.Context) callconv(.c) c_int {
    return runtimeEntry(context, "data", runData);
}

fn standbyEntry(context: *const bridge.Context) callconv(.c) c_int {
    return runtimeEntry(context, "standby", runStandby);
}

fn metadataEntry(context: *const bridge.Context) callconv(.c) c_int {
    return runtimeEntry(context, "metadata", runMetadata);
}

fn standaloneEntry(context: *const bridge.Context) callconv(.c) c_int {
    return runtimeEntry(context, "standalone", runStandalone);
}

comptime {
    exportInternal(&dataEntry, "antfly_runtime_data");
    exportInternal(&standbyEntry, "antfly_runtime_standby");
    exportInternal(&metadataEntry, "antfly_runtime_metadata");
    exportInternal(&standaloneEntry, "antfly_runtime_standalone");
}

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};
