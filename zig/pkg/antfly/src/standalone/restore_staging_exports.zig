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
const bridge = @import("restore_staging_bridge.zig");
const restore_staging = @import("antfly_local_sources").storage_lite_restore_staging;

const State = struct {
    allocator: std.mem.Allocator,
    staged: restore_staging.StagedRestore,
};

pub fn create(context: *const bridge.CreateContext) callconv(.c) c_int {
    return createWithKey(context, null, .none);
}

pub fn createArchive(context: *const bridge.CreateContext, key: [*]const u8, len: usize) callconv(.c) c_int {
    return createWithKey(context, key[0..len], .none);
}

pub fn createControlled(context: *const bridge.CreateContext, key: ?[*]const u8, len: usize, checkpoint: *const bridge.StageCheckpoint) callconv(.c) c_int {
    if (key == null and len != 0) return bridge.Status.invalid_arguments;
    return createWithKey(context, if (key) |ptr| ptr[0..len] else null, checkpoint.token());
}

fn createWithKey(context: *const bridge.CreateContext, archive_keyring: ?[]const u8, cancellation: @import("antfly_cancellation").CancellationToken) c_int {
    context.result.* = .{};
    const allocator = std.heap.c_allocator;
    const state = allocator.create(State) catch return bridge.Status.out_of_memory;
    var success = false;
    defer if (!success) allocator.destroy(state);

    const input_path = context.input_path_ptr[0..context.input_path_len];
    const table_name = context.table_name_ptr[0..context.table_name_len];
    const backup_id = context.backup_id_ptr[0..context.backup_id_len];
    const location = context.location_ptr[0..context.location_len];
    state.* = .{
        .allocator = allocator,
        .staged = restore_staging.stageInputRestoreBackupWithOptions(allocator, input_path, table_name, backup_id, location, .{
            .archive_keyring = archive_keyring,
            .source_sha256 = if (context.source_sha256) |pin| pin.* else null,
            .replay_manifest = context.replay_manifest,
            .cancellation = cancellation,
            .staging_dir = if (context.staging_dir_ptr) |ptr| ptr[0..context.staging_dir_len] else null,
        }) catch |err| switch (err) {
            error.OutOfMemory => return bridge.Status.out_of_memory,
            error.InvalidArguments => return bridge.Status.invalid_arguments,
            error.UnsupportedEmbeddedLiteIndex => return bridge.Status.unsupported_index,
            error.UnsupportedEmbeddedLiteSchema => return bridge.Status.unsupported_schema,
            error.UnsupportedBackupMigrationState => return bridge.Status.unsupported_migration,
            else => return bridge.syncErrorStatus(err),
        },
    };

    context.result.* = .{
        .handle = state,
        .backup_id_ptr = state.staged.backup_id.ptr,
        .backup_id_len = state.staged.backup_id.len,
        .location_ptr = state.staged.location.ptr,
        .location_len = state.staged.location.len,
        .table_manifest_sha256 = state.staged.table_manifest_sha256,
        .snapshot_path_ptr = state.staged.snapshot_path.ptr,
        .snapshot_path_len = state.staged.snapshot_path.len,
        .table_name_ptr = state.staged.table_name.ptr,
        .table_name_len = state.staged.table_name.len,
    };
    success = true;
    return bridge.Status.ok;
}

pub fn destroy(handle: *anyopaque) callconv(.c) void {
    const state: *State = @ptrCast(@alignCast(handle));
    const allocator = state.allocator;
    state.staged.deinit(allocator);
    allocator.destroy(state);
}

pub fn inspect(context: *const bridge.InspectContext) callconv(.c) c_int {
    return inspectWithKeys(context, null, null);
}

pub fn inspectArchive(context: *const bridge.InspectContext, path: [*]const u8, len: usize) callconv(.c) c_int {
    return inspectWithKeys(context, path[0..len], null);
}

pub fn inspectNative(context: *const bridge.InspectContext, archive_keyring: ?[*]const u8, len: usize, keys: *const bridge.InspectNativeKeys) callconv(.c) c_int {
    return inspectWithKeys(context, if (archive_keyring) |path| path[0..len] else null, keys);
}

fn inspectWithKeys(context: *const bridge.InspectContext, archive_keyring: ?[]const u8, native: ?*const bridge.InspectNativeKeys) c_int {
    context.result_ptr.* = null;
    context.result_len.* = 0;
    const destination = if (context.destination_ptr) |ptr| ptr[0..context.destination_len] else null;
    const json = @import("backup_inspection.zig").inspectInputJsonAlloc(std.heap.c_allocator, context.input_ptr[0..context.input_len], destination, .{
        .archive_keyring = archive_keyring,
        .native_primary_keys = if (native) |keys| .{
            .keyring = keys.keyring_ptr[0..keys.keyring_len],
            .owners_json = keys.owners_ptr[0..keys.owners_len],
        } else null,
        .max_input_bytes = context.max_input_bytes,
        .max_expanded_bytes = context.max_expanded_bytes,
        .file_keyring = if (context.file_keyring_ptr) |ptr| ptr[0..context.file_keyring_len] else null,
        .staging_dir = if (context.staging_dir_ptr) |ptr| ptr[0..context.staging_dir_len] else null,
    }) catch |err| return if (err == error.OutOfMemory) bridge.Status.out_of_memory else bridge.Status.invalid_arguments;
    context.result_ptr.* = json.ptr;
    context.result_len.* = json.len;
    return bridge.Status.ok;
}
pub fn freeInspection(ptr: [*]u8, len: usize) callconv(.c) void {
    std.heap.c_allocator.free(ptr[0..len]);
}

pub fn syncData(context: *const bridge.DataSyncContext) callconv(.c) c_int {
    context.result_ptr.* = null;
    context.result_len.* = 0;
    const json = @import("data_sync.zig").syncJsonAlloc(std.heap.c_allocator, context.input_ptr[0..context.input_len], context.output_ptr[0..context.output_len], context.table_ptr[0..context.table_len], context.definition_ptr[0..context.definition_len], .{ .max_input_bytes = context.max_input_bytes, .max_expanded_bytes = context.max_expanded_bytes, .selection_is_literal = context.selection_is_literal }) catch |err| {
        std.log.err("data sync failed: {s}", .{@errorName(err)});
        return bridge.syncErrorStatus(err);
    };
    context.result_ptr.* = json.ptr;
    context.result_len.* = json.len;
    return bridge.Status.ok;
}
