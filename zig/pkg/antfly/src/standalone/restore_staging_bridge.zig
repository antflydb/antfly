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

//! Opaque internal ABI for staging `.aflite` and `.afb` inputs. The heavy Lite
//! storage implementation lives in the storage codegen unit; the remote CLI
//! sees only this handle and borrowed string results.

const builtin = @import("builtin");
const std = @import("std");
const runtime_options = @import("standalone_runtime_options");
const CancellationToken = @import("antfly_cancellation").CancellationToken;

const use_direct_implementation = builtin.is_test or !runtime_options.linked_runtime_boundaries;
const direct_impl = if (use_direct_implementation)
    @import("antfly_local_sources").storage_lite_restore_staging
else
    struct {};

pub const max_afb_file_bytes = @import("antfly_local_sources").api_backup_contract.max_afb_file_bytes;

pub const Status = struct {
    pub const ok: c_int = 0;
    pub const out_of_memory: c_int = 1;
    pub const invalid_arguments: c_int = 2;
    pub const failed: c_int = 3;
    pub const unsupported_index: c_int = 4;
    pub const unsupported_schema: c_int = 5;
    pub const unsupported_migration: c_int = 6;
    pub const durability_outcome_unknown: c_int = 7;
    pub const path_already_exists: c_int = 8;
    pub const table_not_found: c_int = 9;
    pub const writer_locked: c_int = 10;
    pub const backup_input_limit_exceeded: c_int = 11;
    pub const backup_expansion_limit_exceeded: c_int = 12;
    pub const sync_mutation_limit_exceeded: c_int = 13;
    pub const identity_namespace_mismatch: c_int = 14;
    pub const unsupported_backup_migration_state: c_int = 15;
    pub const unsupported_lite_inspection_layout: c_int = 16;
    pub const source_file_changed: c_int = 17;
    pub const file_not_found: c_int = 18;
    pub const operation_unsupported: c_int = 19;
    pub const invalid_encrypted_backup: c_int = 20;
    pub const backup_key_required: c_int = 21;
    pub const unsupported_backup_encryption: c_int = 22;
    pub const key_unavailable: c_int = 23;
    pub const corrupt_input: c_int = 24;
    pub const backup_integrity_mismatch: c_int = 25;
    pub const canceled: c_int = 26;
    pub const deadline_exceeded: c_int = 27;
};

pub const Result = extern struct {
    table_manifest_sha256: [32]u8 = undefined,
    handle: ?*anyopaque = null,
    backup_id_ptr: [*]const u8 = undefined,
    backup_id_len: usize = 0,
    location_ptr: [*]const u8 = undefined,
    location_len: usize = 0,
    snapshot_path_ptr: [*]const u8 = undefined,
    snapshot_path_len: usize = 0,
    table_name_ptr: [*]const u8 = undefined,
    table_name_len: usize = 0,
};

pub const CreateContext = extern struct {
    input_path_ptr: [*]const u8,
    input_path_len: usize,
    table_name_ptr: [*]const u8,
    table_name_len: usize,
    backup_id_ptr: [*]const u8,
    backup_id_len: usize,
    location_ptr: [*]const u8,
    location_len: usize,
    staging_dir_ptr: ?[*]const u8,
    staging_dir_len: usize,
    source_sha256: ?*const [32]u8 = null,
    replay_manifest: bool = false,
    result: *Result,
};

extern fn antfly_restore_staging_create(context: *const CreateContext) callconv(.c) c_int;
extern fn antfly_restore_staging_create_archive(context: *const CreateContext, key: [*]const u8, len: usize) callconv(.c) c_int;
extern fn antfly_restore_staging_create_controlled(context: *const CreateContext, key: ?[*]const u8, len: usize, checkpoint: *const StageCheckpoint) callconv(.c) c_int;
extern fn antfly_restore_staging_destroy(handle: *anyopaque) callconv(.c) void;

/// Borrowed for the synchronous create call only. Each compilation unit
/// dispatches its own Zig token and exchanges stable status codes over C.
pub const StageCheckpoint = extern struct {
    context: *const anyopaque,
    check_fn: *const fn (*const anyopaque) callconv(.c) c_int,

    pub fn fromToken(cancellation: *const CancellationToken) StageCheckpoint {
        return .{ .context = cancellation, .check_fn = poll };
    }

    fn poll(raw: *const anyopaque) callconv(.c) c_int {
        const cancellation: *const CancellationToken = @ptrCast(@alignCast(raw));
        cancellation.check() catch |err| return syncErrorStatus(err);
        return Status.ok;
    }

    pub fn token(self: *const StageCheckpoint) CancellationToken {
        return .{ .ptr = self, .check_fn = check };
    }

    fn check(raw: *const anyopaque) !void {
        const self: *const StageCheckpoint = @ptrCast(@alignCast(raw));
        try checkSyncStatus(self.check_fn(self.context));
    }
};

pub const StagedRestore = struct {
    table_manifest_sha256: [32]u8,
    handle: *anyopaque,
    backup_id: []const u8,
    location: []const u8,
    snapshot_path: []const u8,
    table_name: []const u8,

    pub fn deinit(self: *StagedRestore, allocator: std.mem.Allocator) void {
        if (comptime use_direct_implementation) {
            const state: *DirectState = @ptrCast(@alignCast(self.handle));
            state.staged.deinit(allocator);
            allocator.destroy(state);
        } else {
            antfly_restore_staging_destroy(self.handle);
        }
        self.* = undefined;
    }
};

const DirectState = if (use_direct_implementation)
    struct { staged: direct_impl.StagedRestore }
else
    opaque {};

pub fn defaultBackupIdAlloc(allocator: std.mem.Allocator, path: []const u8) ![]u8 {
    const base = std.fs.path.basename(path);
    const stem = if (std.mem.endsWith(u8, base, ".aflite"))
        base[0 .. base.len - ".aflite".len]
    else if (std.mem.endsWith(u8, base, ".afb2"))
        base[0 .. base.len - ".afb2".len]
    else if (std.mem.endsWith(u8, base, ".afb"))
        base[0 .. base.len - ".afb".len]
    else
        base;
    var out = try std.ArrayListUnmanaged(u8).initCapacity(allocator, "lite-".len + stem.len);
    errdefer out.deinit(allocator);
    try out.appendSlice(allocator, "lite-");
    for (stem) |byte| {
        try out.append(allocator, if (std.ascii.isAlphanumeric(byte) or byte == '-' or byte == '_') byte else '-');
    }
    return try out.toOwnedSlice(allocator);
}

pub fn stageInputRestoreBackup(
    allocator: std.mem.Allocator,
    input_path: []const u8,
    table_name: []const u8,
    backup_id: []const u8,
    location: []const u8,
    staging_dir: ?[]const u8,
) !StagedRestore {
    return stageInputRestoreBackupWithOptions(allocator, input_path, table_name, backup_id, location, .{ .staging_dir = staging_dir });
}

pub const StageOptions = struct {
    staging_dir: ?[]const u8 = null,
    archive_keyring: ?[]const u8 = null,
    source_sha256: ?[32]u8 = null,
    replay_manifest: bool = false,
    cancellation: CancellationToken = .none,
};

pub fn stageInputRestoreBackupWithOptions(allocator: std.mem.Allocator, input_path: []const u8, table_name: []const u8, backup_id: []const u8, location: []const u8, options: StageOptions) !StagedRestore {
    try options.cancellation.check();
    const staging_dir = options.staging_dir;
    const archive_keyring = options.archive_keyring;
    const source_sha256 = options.source_sha256;
    if (comptime use_direct_implementation) {
        const state = try allocator.create(DirectState);
        errdefer allocator.destroy(state);
        state.* = .{ .staged = try direct_impl.stageInputRestoreBackupWithOptions(allocator, input_path, table_name, backup_id, location, .{
            .staging_dir = staging_dir,
            .archive_keyring = archive_keyring,
            .source_sha256 = source_sha256,
            .replay_manifest = options.replay_manifest,
            .cancellation = options.cancellation,
        }) };
        return .{
            .handle = state,
            .table_manifest_sha256 = state.staged.table_manifest_sha256,
            .backup_id = state.staged.backup_id,
            .location = state.staged.location,
            .snapshot_path = state.staged.snapshot_path,
            .table_name = state.staged.table_name,
        };
    }

    var result = Result{};
    const context: CreateContext = .{
        .input_path_ptr = input_path.ptr,
        .input_path_len = input_path.len,
        .table_name_ptr = table_name.ptr,
        .table_name_len = table_name.len,
        .backup_id_ptr = backup_id.ptr,
        .backup_id_len = backup_id.len,
        .location_ptr = location.ptr,
        .location_len = location.len,
        .staging_dir_ptr = if (staging_dir) |path| path.ptr else null,
        .staging_dir_len = if (staging_dir) |path| path.len else 0,
        .source_sha256 = if (source_sha256) |*pin| pin else null,
        .replay_manifest = options.replay_manifest,
        .result = &result,
    };
    const status = if (options.cancellation.ptr != null)
        antfly_restore_staging_create_controlled(
            &context,
            if (archive_keyring) |key| key.ptr else null,
            if (archive_keyring) |key| key.len else 0,
            &StageCheckpoint.fromToken(&options.cancellation),
        )
    else if (archive_keyring) |key|
        antfly_restore_staging_create_archive(&context, key.ptr, key.len)
    else
        antfly_restore_staging_create(&context);
    switch (status) {
        Status.ok => {},
        Status.out_of_memory => return error.OutOfMemory,
        Status.invalid_arguments => return error.InvalidArguments,
        Status.unsupported_index => return error.UnsupportedEmbeddedLiteIndex,
        Status.unsupported_schema => return error.UnsupportedEmbeddedLiteSchema,
        Status.unsupported_migration => return error.UnsupportedBackupMigrationState,
        Status.failed => return error.RestoreStagingFailed,
        else => try checkSyncStatus(status),
    }
    return .{
        .handle = result.handle orelse return error.RestoreStagingFailed,
        .table_manifest_sha256 = result.table_manifest_sha256,
        .backup_id = result.backup_id_ptr[0..result.backup_id_len],
        .location = result.location_ptr[0..result.location_len],
        .snapshot_path = result.snapshot_path_ptr[0..result.snapshot_path_len],
        .table_name = result.table_name_ptr[0..result.table_name_len],
    };
}

/// The CLI sees only JSON across the existing storage codegen boundary.
pub const InspectContext = extern struct {
    input_ptr: [*]const u8,
    input_len: usize,
    destination_ptr: ?[*]const u8,
    destination_len: usize,
    file_keyring_ptr: ?[*]const u8,
    file_keyring_len: usize,
    staging_dir_ptr: ?[*]const u8,
    staging_dir_len: usize,
    max_input_bytes: u64,
    max_expanded_bytes: u64,
    result_ptr: *?[*]u8,
    result_len: *usize,
};
extern fn antfly_backup_preflight(context: *const InspectContext) callconv(.c) c_int;
extern fn antfly_backup_preflight_archive(context: *const InspectContext, archive_keyring: [*]const u8, len: usize) callconv(.c) c_int;
pub const InspectNativeKeys = extern struct {
    keyring_ptr: [*]const u8,
    keyring_len: usize,
    owners_ptr: [*]const u8,
    owners_len: usize,
};
extern fn antfly_backup_preflight_native(context: *const InspectContext, archive_keyring: ?[*]const u8, archive_len: usize, keys: *const InspectNativeKeys) callconv(.c) c_int;
extern fn antfly_backup_preflight_free(ptr: [*]u8, len: usize) callconv(.c) void;

pub fn inspectInputJsonAlloc(allocator: std.mem.Allocator, input: []const u8, destination: ?[]const u8, max_input_bytes: u64, max_expanded_bytes: u64) ![]u8 {
    return inspectInputWithKeysJsonAlloc(allocator, input, destination, max_input_bytes, max_expanded_bytes, null, null);
}

pub fn inspectInputWithKeysJsonAlloc(allocator: std.mem.Allocator, input: []const u8, destination: ?[]const u8, max_input_bytes: u64, max_expanded_bytes: u64, file_keyring: ?[]const u8, staging_dir: ?[]const u8) ![]u8 {
    return inspectInputWithOptionsJsonAlloc(allocator, input, destination, .{ .max_input_bytes = max_input_bytes, .max_expanded_bytes = max_expanded_bytes, .file_keyring = file_keyring, .staging_dir = staging_dir });
}

pub const InspectionOptions = struct {
    max_input_bytes: u64,
    max_expanded_bytes: u64,
    file_keyring: ?[]const u8 = null,
    staging_dir: ?[]const u8 = null,
    archive_keyring: ?[]const u8 = null,
    native_primary_keys: ?struct { keyring: []const u8, owners_json: []const u8 } = null,
};

pub fn inspectInputWithOptionsJsonAlloc(allocator: std.mem.Allocator, input: []const u8, destination: ?[]const u8, options: InspectionOptions) ![]u8 {
    if (comptime use_direct_implementation) return @import("backup_inspection.zig").inspectInputJsonAlloc(allocator, input, destination, .{
        .max_input_bytes = options.max_input_bytes,
        .max_expanded_bytes = options.max_expanded_bytes,
        .file_keyring = options.file_keyring,
        .staging_dir = options.staging_dir,
        .archive_keyring = options.archive_keyring,
        .native_primary_keys = if (options.native_primary_keys) |keys| .{ .keyring = keys.keyring, .owners_json = keys.owners_json } else null,
    });
    const file_keyring = options.file_keyring;
    const staging_dir = options.staging_dir;
    const archive_keyring = options.archive_keyring;
    var ptr: ?[*]u8 = null;
    var len: usize = 0;
    const context: InspectContext = .{
        .input_ptr = input.ptr,
        .input_len = input.len,
        .destination_ptr = if (destination) |d| d.ptr else null,
        .destination_len = if (destination) |d| d.len else 0,
        .file_keyring_ptr = if (file_keyring) |path| path.ptr else null,
        .file_keyring_len = if (file_keyring) |path| path.len else 0,
        .staging_dir_ptr = if (staging_dir) |path| path.ptr else null,
        .staging_dir_len = if (staging_dir) |path| path.len else 0,
        .max_input_bytes = options.max_input_bytes,
        .max_expanded_bytes = options.max_expanded_bytes,
        .result_ptr = &ptr,
        .result_len = &len,
    };
    const status = if (options.native_primary_keys) |keys|
        antfly_backup_preflight_native(&context, if (archive_keyring) |key| key.ptr else null, if (archive_keyring) |key| key.len else 0, &.{
            .keyring_ptr = keys.keyring.ptr,
            .keyring_len = keys.keyring.len,
            .owners_ptr = keys.owners_json.ptr,
            .owners_len = keys.owners_json.len,
        })
    else if (archive_keyring) |key|
        antfly_backup_preflight_archive(&context, key.ptr, key.len)
    else
        antfly_backup_preflight(&context);
    if (status != Status.ok) return if (status == Status.out_of_memory) error.OutOfMemory else error.InvalidPreflightRequest;
    const bytes = (ptr orelse return error.InvalidPreflightResponse)[0..len];
    defer antfly_backup_preflight_free(bytes.ptr, bytes.len);
    return allocator.dupe(u8, bytes);
}

pub const DataSyncContext = extern struct {
    input_ptr: [*]const u8,
    input_len: usize,
    output_ptr: [*]const u8,
    output_len: usize,
    table_ptr: [*]const u8,
    table_len: usize,
    selection_is_literal: bool,
    definition_ptr: [*]const u8,
    definition_len: usize,
    max_input_bytes: u64,
    max_expanded_bytes: u64,
    result_ptr: *?[*]u8,
    result_len: *usize,
};
extern fn antfly_data_sync(context: *const DataSyncContext) callconv(.c) c_int;

pub fn syncDataJsonAlloc(allocator: std.mem.Allocator, input: []const u8, output: []const u8, table: []const u8, selection_is_literal: bool, definition: []const u8, max_input_bytes: u64, max_expanded_bytes: u64) ![]u8 {
    if (comptime use_direct_implementation) return @import("data_sync.zig").syncJsonAlloc(allocator, input, output, table, definition, .{ .max_input_bytes = max_input_bytes, .max_expanded_bytes = max_expanded_bytes, .selection_is_literal = selection_is_literal });
    var ptr: ?[*]u8 = null;
    var len: usize = 0;
    const status = antfly_data_sync(&.{
        .input_ptr = input.ptr,
        .input_len = input.len,
        .output_ptr = output.ptr,
        .output_len = output.len,
        .table_ptr = table.ptr,
        .table_len = table.len,
        .selection_is_literal = selection_is_literal,
        .definition_ptr = definition.ptr,
        .definition_len = definition.len,
        .max_input_bytes = max_input_bytes,
        .max_expanded_bytes = max_expanded_bytes,
        .result_ptr = &ptr,
        .result_len = &len,
    });
    try checkSyncStatus(status);
    const bytes = (ptr orelse return error.SyncReceiptDeliveryFailed)[0..len];
    defer antfly_backup_preflight_free(bytes.ptr, bytes.len);
    return allocator.dupe(u8, bytes) catch return error.SyncReceiptDeliveryFailed;
}

/// Keep publication outcomes distinct across the storage/CLI codegen boundary.
pub fn syncErrorStatus(err: anyerror) c_int {
    return switch (err) {
        error.Canceled, error.Cancelled => Status.canceled,
        error.DeadlineExceeded => Status.deadline_exceeded,
        error.OutOfMemory => Status.out_of_memory,
        error.DurabilityOutcomeUnknown => Status.durability_outcome_unknown,
        error.PathAlreadyExists => Status.path_already_exists,
        error.TableNotFound => Status.table_not_found,
        error.WriterLocked => Status.writer_locked,
        error.BackupInputLimitExceeded => Status.backup_input_limit_exceeded,
        error.BackupExpansionLimitExceeded => Status.backup_expansion_limit_exceeded,
        error.SyncMutationLimitExceeded => Status.sync_mutation_limit_exceeded,
        error.IdentityNamespaceMismatch => Status.identity_namespace_mismatch,
        error.UnsupportedBackupMigrationState => Status.unsupported_backup_migration_state,
        error.UnsupportedLiteInspectionLayout => Status.unsupported_lite_inspection_layout,
        error.SourceFileChanged => Status.source_file_changed,
        error.FileNotFound => Status.file_not_found,
        error.OperationUnsupported => Status.operation_unsupported,
        error.InvalidEncryptedBackup => Status.invalid_encrypted_backup,
        error.BackupKeyRequired => Status.backup_key_required,
        error.UnsupportedBackupEncryption => Status.unsupported_backup_encryption,
        error.Unavailable => Status.key_unavailable,
        error.CorruptInput => Status.corrupt_input,
        error.BackupArtifactIntegrityMismatch => Status.backup_integrity_mismatch,
        else => Status.failed,
    };
}

pub fn checkSyncStatus(status: c_int) !void {
    return switch (status) {
        Status.ok => {},
        Status.canceled => error.Canceled,
        Status.deadline_exceeded => error.DeadlineExceeded,
        Status.out_of_memory => error.OutOfMemory,
        Status.durability_outcome_unknown => error.DurabilityOutcomeUnknown,
        Status.path_already_exists => error.PathAlreadyExists,
        Status.table_not_found => error.TableNotFound,
        Status.writer_locked => error.WriterLocked,
        Status.backup_input_limit_exceeded => error.BackupInputLimitExceeded,
        Status.backup_expansion_limit_exceeded => error.BackupExpansionLimitExceeded,
        Status.sync_mutation_limit_exceeded => error.SyncMutationLimitExceeded,
        Status.identity_namespace_mismatch => error.IdentityNamespaceMismatch,
        Status.unsupported_backup_migration_state => error.UnsupportedBackupMigrationState,
        Status.unsupported_lite_inspection_layout => error.UnsupportedLiteInspectionLayout,
        Status.source_file_changed => error.SourceFileChanged,
        Status.file_not_found => error.FileNotFound,
        Status.operation_unsupported => error.OperationUnsupported,
        Status.invalid_encrypted_backup => error.InvalidEncryptedBackup,
        Status.backup_key_required => error.BackupKeyRequired,
        Status.unsupported_backup_encryption => error.UnsupportedBackupEncryption,
        Status.key_unavailable => error.Unavailable,
        Status.corrupt_input => error.CorruptInput,
        Status.backup_integrity_mismatch => error.BackupArtifactIntegrityMismatch,
        else => error.InvalidBackupRequest,
    };
}
