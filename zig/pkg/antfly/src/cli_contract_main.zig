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

const std = @import("std");
pub const antfly_sources = @import("source_owner_common.zig");
pub fn main(init: std.process.Init) void {
    run(init) catch |err| {
        if (err != error.CliDiagnosticReported) std.debug.print("error: {s}\n", .{@errorName(err)});
        std.process.exit(1);
    };
}
fn run(init: std.process.Init) !void {
    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, init.gpa);
    defer args.deinit();
    _ = args.next();
    var invocation = try @import("cli_invocation.zig").parse(init.gpa, &args);
    defer invocation.deinit(init.gpa);
    args = std.process.Args.Iterator.init(.{ .vector = invocation.arguments.items });
    try @import("client_runtime.zig").runFromIterator(init, invocation.command orelse "", &args);
}

// Remote-client fixture: local backup operations require the storage runtime
// and fail explicitly here; their own suites exercise the real storage owner.
export fn antfly_restore_staging_create(_: *const anyopaque) callconv(.c) c_int {
    return 3;
}
export fn antfly_restore_staging_create_archive(_: *const anyopaque, _: [*]const u8, _: usize) callconv(.c) c_int {
    return 3;
}
export fn antfly_restore_staging_create_controlled(_: *const anyopaque, _: ?[*]const u8, _: usize, _: *const anyopaque) callconv(.c) c_int {
    return 3;
}
export fn antfly_restore_staging_destroy(_: *anyopaque) callconv(.c) void {}
export fn antfly_backup_preflight(_: *const anyopaque) callconv(.c) c_int {
    return 3;
}
export fn antfly_backup_preflight_archive(_: *const anyopaque, _: [*]const u8, _: usize) callconv(.c) c_int {
    return 3;
}
export fn antfly_backup_preflight_native(_: *const anyopaque, _: ?[*]const u8, _: usize, _: *const anyopaque) callconv(.c) c_int {
    return 3;
}
export fn antfly_backup_preflight_free(_: [*]u8, _: usize) callconv(.c) void {}
export fn antfly_data_sync(context: *const @import("standalone/restore_staging_bridge.zig").DataSyncContext) callconv(.c) c_int {
    const bridge = @import("standalone/restore_staging_bridge.zig");
    const input = context.input_ptr[0..context.input_len];
    // Exercise the real linked CLI's error handling without starting storage.
    if (std.mem.eql(u8, input, "fixture-durability-unknown.aflite")) return bridge.Status.durability_outcome_unknown;
    if (std.mem.eql(u8, input, "fixture-path-exists.aflite")) return bridge.Status.path_already_exists;
    if (std.mem.eql(u8, input, "fixture-writer-locked.aflite")) return bridge.Status.writer_locked;
    if (std.mem.eql(u8, input, "fixture-expansion-limit.aflite")) return bridge.Status.backup_expansion_limit_exceeded;
    if (std.mem.eql(u8, input, "fixture-receipt-missing.aflite")) {
        context.result_ptr.* = null;
        context.result_len.* = 0;
        return bridge.Status.ok;
    }
    return bridge.Status.failed;
}
