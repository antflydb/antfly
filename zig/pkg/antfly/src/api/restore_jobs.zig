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
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const record_json = @import("antfly-json").internal;
const WorkToken = @import("antfly_local_sources").api_operation.GroupWorkToken;

/// Captured before planning. A request cannot use a subsequently prepared
/// queue, even when the same node and generation become active again.
pub const Control = struct {
    owner: ?WorkToken = null,
    submitted: ?*bool = null,
    /// Borrowed for synchronous admission only. A queued job must never
    /// retain credentials or cancellation callbacks from the HTTP request.
    request: @import("antfly_local_sources").api_operation.RequestContext = .{},

    pub fn fromRequest(request: @import("antfly_local_sources").api_operation.RequestContext) Control {
        return .{ .owner = request.restore_work, .submitted = request.sql_completion_submission, .request = request };
    }

    fn checkLocked(self: Control) !void {
        // The full checkpoint can renew a lease or call the job store.
        // Only a nonblocking probe is safe while holding its mutex.
        try self.request.ensureDeadlineActive();
        if (self.request.cancellation.isCancelled()) return error.Canceled;
    }
};

const docstore_mod = @import("antfly_local_sources").storage_docstore;
const backend_erased = @import("antfly_local_sources").storage_backend_erased;
const mem_backend = @import("antfly_local_sources").storage_mem_backend;
const platform_sync = @import("antfly_platform").sync;
const platform_time = @import("antfly_platform").time;
const runtime_error_abi = @import("antfly_runtime_abi").error_abi;
const runtime_memory_abi = @import("runtime_memory_abi");

const routine_mapping = @import("restore_routine_mapping.zig");
pub const RoutineMapping = routine_mapping.Mapping;

const immutable_inputs = @import("restore_job_inputs.zig");
const key_prefix = "\x00\x00__api_restore_jobs__:";
const restore_job_retention_ms: u64 = 7 * 24 * 60 * 60 * 1000;
const restore_job_scan_page_size: usize = 512;
const max_retained_restore_jobs: usize = 10_000;
const max_restore_job_record_bytes: usize = immutable_inputs.max_bytes;
const max_legacy_restore_job_record_bytes: usize = 64 * 1024;
pub const restore_child_digest_bytes: usize = 32;
const max_encoded_child_pins = std.base64.standard.Encoder.calcSize(4096 * restore_child_digest_bytes);
const max_retained_restore_job_bytes: usize = 64 * 1024 * 1024;
const restore_job_prune_interval_ms: u64 = 60 * 1000;
const restore_job_prune_batch_size: usize = 1024;
pub const max_explicit_tables_per_job: usize = 256;
pub const max_cluster_tables_per_job: usize = 4096;
const max_restore_string_bytes: usize = 4096;
const max_initial_restore_job_bytes: usize = 56 * 1024;
const max_cluster_result_bytes: usize = 4 * 1024;
const max_cluster_failure_details: usize = 8;
const max_cluster_failure_table_name_bytes: usize = 256;
const max_cluster_failure_error_bytes: usize = 256;
const restore_job_format_version: u32 = 4;
pub const native_backup_restore_job_format_version = immutable_inputs.native_backup_job_version;

// Temporary bounded Debug evidence: each exact guard reports once, without
// request contents or identifiers. Storage/admission limits remain unchanged.
fn diagnoseRestoreJobBound(comptime site: []const u8, bytes: usize, limit: usize) void {
    if (comptime @import("builtin").mode == .debug) {
        const Once = struct {
            var seen: std.atomic.Value(bool) = .init(false);
        };
        if (Once.seen.swap(true, .monotonic)) return;
        std.debug.print("restore job bound site={s} bytes={d} limit={d}\n", .{ site, bytes, limit });
    }
}

fn diagnoseRestoreJobRequestShape(req: StartRequest) void {
    if (comptime @import("builtin").mode == .debug) {
        const Once = struct {
            var seen: std.atomic.Value(bool) = .init(false);
        };
        if (Once.seen.swap(true, .monotonic)) return;
        std.debug.print("restore job shape backup_bytes={d} location_bytes={d} connection_bytes={d} idempotency_namespace_bytes={d} authorization_fingerprint_bytes={d} authorization_principal_bytes={d} table_bytes={d}\n", .{ req.backup_id.len, req.location.len, req.connection.len, req.idempotency_namespace.len, req.destination_authorization_fingerprint.len, req.destination_authorization_principal.len, if (req.table_name) |name| name.len else 0 });
    }
}

// Workers that only understand v4 must reject these rows instead of
// checkpointing a job while dropping its source binding.
pub const pinned_restore_job_format_version: u32 = 6;

pub fn requiresPinnedRestoreWorker(alloc: std.mem.Allocator, encoded: []const u8) !bool {
    const parsed = try record_reader.parseFromSlice(struct { format_version: u32 }, alloc, encoded, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    return parsed.value.format_version >= 5;
}
pub const restore_retry_min_ms: u64 = 100;
pub const restore_retry_max_ms: u64 = 5_000;

fn restoreRetryDelayMs(job_id: u64, attempt_id: u64) u64 {
    const exponent: u6 = @intCast(@min(attempt_id -| 1, 6));
    const exponential_ms: u64 = @min(
        restore_retry_min_ms << exponent,
        restore_retry_max_ms * 4 / 5,
    );
    var mixed = job_id ^ (attempt_id *% 0x9e3779b97f4a7c15);
    mixed ^= mixed >> 30;
    mixed *%= 0xbf58476d1ce4e5b9;
    mixed ^= mixed >> 27;
    const jitter_span: u64 = exponential_ms / 2 + 1;
    return std.math.clamp(
        exponential_ms * 3 / 4 + mixed % jitter_span,
        restore_retry_min_ms,
        restore_retry_max_ms,
    );
}

pub const Scope = enum { table, cluster };
pub const SourceKind = enum {
    table_snapshot,
    cluster_cohort,
    schema_rewrite,
    empty_generation,
    query_population,
    native_encrypted_table,

    pub fn compoundStaging(self: SourceKind) bool {
        return self == .schema_rewrite or self == .empty_generation or self == .query_population;
    }
};
pub const Phase = enum { queued, running, succeeded, failed, cancelled };
pub const AttemptState = enum { active, cancelled, fenced };
pub const StagingResolution = enum { active, published, canceled };
pub const TableIndexRange = [2]u16;
pub const RewriteProgress = struct {
    phase: enum { snapshot, catchup, fencing, tail, complete } = .snapshot,
    round: u64 = 0,
    owner: u32 = 0,
    pending: bool = false,
};

pub const ClusterResultSummary = struct {
    encoded: []u8,
    succeeded: bool,
    durability_pending: bool,

    pub fn deinit(self: *ClusterResultSummary, alloc: std.mem.Allocator) void {
        alloc.free(self.encoded);
        self.* = undefined;
    }
};

pub const JobState = struct {
    format_version: u32,
    job_id: u64,
    enqueue_sequence: u64,
    /// Durable ordering for runnable work. Retries receive a new sequence so a
    /// contended repository cannot monopolize the head of the original FIFO.
    dispatch_sequence: u64,
    /// Realtime eligibility survives restart and leadership handoff.
    not_before_ms: u64 = 0,
    attempt_id: u64 = 0,
    /// Immutable target incarnation, allocated by the first staging worker.
    /// Execution attempts advance after retry; target identities must not.
    staging_attempt_id: u64 = 0,
    staging_resolution: StagingResolution = .active,
    staging_validation_phase: u8 = 0,
    staging_validation_owner: u32 = 0,
    /// Durable prefix within a metadata phase; 255 means no checkpoint yet.
    staging_owner_phase: u8 = 255,
    staging_owner_cursor: u32 = 0,
    staging_failure: []const u8 = "",
    rewrite_progress: RewriteProgress = .{},
    scope: Scope,
    source_kind: SourceKind = .table_snapshot,
    table_name: ?[]const u8 = null,
    backup_id: []const u8,
    location: []const u8,
    connection: []const u8,
    restore_mode: []const u8 = "fail_if_exists",
    table_names: ?[]const []const u8 = null,
    routine_mappings: ?[]const RoutineMapping = null,
    routine_actor: ?routine_mapping.Actor = null,
    cluster_binding: ?ClusterRestoreBinding = null,
    cluster_binding_sha256: ?[]const u8 = null,
    table_manifest_sha256: ?[]const u8 = null,
    native_backup: ?NativeBackupBinding = null,
    active_table_index: ?u16 = null,
    durability_pending_table_ranges: ?[]const TableIndexRange = null,
    published_table_ranges: ?[]const TableIndexRange = null,
    completed_table_ranges: ?[]const TableIndexRange = null,
    phase: Phase = .queued,
    cancel_requested: bool = false,
    idempotency_namespace: []const u8,
    idempotency_key: []const u8,
    /// Legacy records indexed caller keys only. New admissions index generated
    /// keys too, so clients can recover them through the same retry contract.
    idempotency_explicit: bool = false,
    request_fingerprint: []const u8,
    destination_authorization_fingerprint: []const u8 = "",
    destination_authorization_principal: []const u8 = "",
    result_json: ?[]const u8 = null,
    /// Most recent retry/failure reason, retained through running checkpoints
    /// and recovery. Successful completion clears it.
    last_error: ?[]const u8 = null,
    created_at_ms: u64,
    updated_at_ms: u64,
    expires_at_ms: u64,

    /// A direct restore with durable ordinal progress must finish that
    /// protocol. A staging attempt, in contrast, keeps its own identity
    /// across dispatch retries and may resume before its plan is published.
    pub fn canStagePinnedTable(self: JobState) bool {
        return self.table_manifest_sha256 != null and !tableAttempted(self, 0);
    }

    pub fn expectedTableManifest(self: JobState) !?[32]u8 {
        const pin = self.table_manifest_sha256 orelse {
            if (self.format_version == immutable_inputs.table_manifest_job_version) return error.CorruptRestoreJobStore;
            return null;
        };
        if (self.format_version != immutable_inputs.table_manifest_job_version or !validTableSnapshotPin(self))
            return error.CorruptRestoreJobStore;
        var sha: [32]u8 = undefined;
        _ = std.fmt.hexToBytes(&sha, pin) catch return error.CorruptRestoreJobStore;
        return sha;
    }

    pub fn terminalNativeBackupLease(self: JobState) ?NativeBackupBinding {
        if (!isTerminal(self.phase)) return null;
        const pin = self.native_backup orelse return null;
        return if (pin.retention_owner != null) pin else null;
    }
};

/// The original selection remains in table_names for idempotency. The worker
/// uses these ordinals only after checking the exact persisted manifest.
pub const ClusterRestoreBinding = struct {
    manifest_sha256: []const u8,
    selected_ordinals: ?[]const u16 = null,
    children_sha256: ?[]const u8 = null,
    child_pins: ?[]const u8 = null,
    recovery_manifests_json: ?[]const u8 = null,
    manifest_json: ?[]const u8 = null,
    publication_nonce: ?[]const u8 = null,
    distributed_admission_receipts: bool = false,
};

pub const NativeBackupBinding = immutable_inputs.NativeBackupBinding;

pub const StartRequest = struct {
    scope: Scope,
    source_kind: SourceKind = .table_snapshot,
    table_name: ?[]const u8 = null,
    backup_id: []const u8,
    location: []const u8,
    connection: []const u8,
    restore_mode: []const u8 = "fail_if_exists",
    table_names: ?[]const []const u8 = null,
    routine_mappings: ?[]const RoutineMapping = null,
    routine_actor: ?routine_mapping.Actor = null,
    cluster_binding: ?ClusterRestoreBinding = null,
    table_manifest_sha256: ?[]const u8 = null,
    native_backup: ?NativeBackupBinding = null,
    idempotency_namespace: []const u8,
    idempotency_key: ?[]const u8 = null,
    destination_authorization_fingerprint: []const u8 = "",
    destination_authorization_principal: []const u8 = "",
    /// Private compound admission; stored in metadata's staging journal, not
    /// duplicated into the compact public job record.
    rewrite_plan_json: ?[]const u8 = null,
    generation_plan_json: ?[]const u8 = null,
    expected_incarnation: ?[32]u8 = null,
};

pub const ListBatch = struct {
    records: [][]u8,
    next_scan_cursor: ?u64,

    pub fn deinit(self: *ListBatch, alloc: std.mem.Allocator) void {
        for (self.records) |record| alloc.free(record);
        alloc.free(self.records);
        self.* = undefined;
    }
};

const workflow = @import("workflow_storage.zig");
pub const OpenedStore = workflow.OpenedStore;

pub const ExecutionGuard = struct {
    ptr: *anyopaque,
    is_current: *const fn (*anyopaque, u64) bool,
    /// Backends with destination-side ownership fencing capture the token for
    /// the scheduled generation before admitting side effects.
    capture: ?@FieldType(Methods, "capture") = null,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const Token = @import("antfly_local_sources").api_operation.GroupWorkToken;
    const Request = @import("antfly_local_sources").api_operation.RequestContext;
    const Methods = struct { capture: *const fn (*anyopaque, u64, Request) anyerror!Token };
    const Boundary = @import("antfly_local_sources").runtime_callback_abi.Boundary(Methods);

    pub fn acquire(self: ExecutionGuard, generation: u64) !?Token {
        return self.acquireControlled(generation, .{});
    }

    pub fn acquireControlled(self: ExecutionGuard, generation: u64, request: Request) !?Token {
        try request.ensureActive();
        const capture_fn = self.capture orelse return null;
        const token = try Boundary.call("capture", self.boundary_dispatch, capture_fn, .{ self.ptr, generation, request });
        try request.ensureActive();
        return token;
    }
};

pub const ReplicatedPersistence = extern struct {
    version: u32 = abi_version,
    _reserved: u32 = 0,
    ptr: *anyopaque,
    vtable: *const VTable,

    job_state: @import("../metadata/job_state.zig").Persistence = .disabled(),

    pub const abi_version: u32 = 6;
    pub const work_authority_version: u32 = 7;
    const Authority = @import("../metadata/job_state.zig").GroupWorkAuthority;

    pub fn supportedVersion(version: u32) bool {
        return version == abi_version or version == work_authority_version;
    }

    pub fn workAuthority(self: ReplicatedPersistence) !?Authority {
        if (self.version == abi_version) return null;
        if (self.version != work_authority_version or !self.job_state.valid()) return error.UnsupportedVersion;
        return .{ .ptr = self.ptr, .methods = self.vtable.work_authority orelse return error.UnsupportedVersion };
    }

    pub const OwnedRow = struct { key: []u8, value: []u8 };
    pub const AbiRow = extern struct {
        key: runtime_memory_abi.OwnedBytes = .{},
        value: runtime_memory_abi.OwnedBytes = .{},
    };
    pub const AbiRows = extern struct {
        ptr: ?[*]AbiRow = null,
        len: usize = 0,
    };
    pub const LocalOperation = enum {
        load,
        get,
        put,
        delete,
        delete_many,
        create,
        create_with_staging,
        delete_matching,
    };
    pub const LocalFailure = struct {
        operation: LocalOperation,
        err: anyerror,
    };
    pub const VTable = extern struct {
        create_with_staging: *const fn (ptr: *anyopaque, alloc: *const runtime_memory_abi.Allocator, key: runtime_memory_abi.Bytes, value: runtime_memory_abi.Bytes, plan_json: runtime_memory_abi.Bytes, leadership_term: u64, out: *runtime_memory_abi.OwnedBytes) callconv(.c) runtime_error_abi.Status,
        delete_matching: *const fn (ptr: *anyopaque, key: runtime_memory_abi.Bytes, value_hash: runtime_memory_abi.Bytes, leadership_term: u64, out: *u8) callconv(.c) runtime_error_abi.Status,
        create: *const fn (ptr: *anyopaque, alloc: *const runtime_memory_abi.Allocator, key: runtime_memory_abi.Bytes, value: runtime_memory_abi.Bytes, leadership_term: u64, out: *runtime_memory_abi.OwnedBytes) callconv(.c) runtime_error_abi.Status,
        load: *const fn (
            ptr: *anyopaque,
            alloc: *const runtime_memory_abi.Allocator,
            out: *AbiRows,
        ) callconv(.c) runtime_error_abi.Status,
        get: *const fn (
            ptr: *anyopaque,
            alloc: *const runtime_memory_abi.Allocator,
            key: runtime_memory_abi.Bytes,
            out: *runtime_memory_abi.OptionalOwnedBytes,
        ) callconv(.c) runtime_error_abi.Status,
        put: *const fn (
            ptr: *anyopaque,
            key: runtime_memory_abi.Bytes,
            value: runtime_memory_abi.Bytes,
            leadership_term: u64,
        ) callconv(.c) runtime_error_abi.Status,
        delete: *const fn (
            ptr: *anyopaque,
            key: runtime_memory_abi.Bytes,
            leadership_term: u64,
        ) callconv(.c) runtime_error_abi.Status,
        delete_many: *const fn (
            ptr: *anyopaque,
            alloc: *const runtime_memory_abi.Allocator,
            keys: ?[*]const runtime_memory_abi.Bytes,
            key_count: usize,
            leadership_term: u64,
        ) callconv(.c) runtime_error_abi.Status,
        // Tail present only for version 7 providers.
        work_authority: ?*const Authority.Methods = null,
    };
    pub const LocalVTable = struct {
        work_authority: ?Authority.Local = null,
        job_state: ?@import("../metadata/job_state.zig").Persistence.Local = null,
        create_with_staging: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, key: []const u8, value: []const u8, plan_json: []const u8, leadership_term: u64) anyerror![]u8 = null,
        delete_matching: ?*const fn (ptr: *anyopaque, key: []const u8, value_hash: []const u8, leadership_term: u64) anyerror!bool = null,
        create: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, key: []const u8, value: []const u8, leadership_term: u64) anyerror![]u8 = null,
        load: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator) anyerror![]OwnedRow,
        get: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator, key: []const u8) anyerror!?[]u8,
        put: *const fn (ptr: *anyopaque, key: []const u8, value: []const u8, leadership_term: u64) anyerror!void,
        delete: *const fn (ptr: *anyopaque, key: []const u8, leadership_term: u64) anyerror!void,
        delete_many: *const fn (ptr: *anyopaque, keys: []const []const u8, leadership_term: u64) anyerror!void,
        /// Optional structured sink for the private error hidden by the stable
        /// runtime ABI. Tests and embedding runtimes can inspect exact failures
        /// without scraping global logs; production adapters without a sink
        /// retain the existing server diagnostic.
        report_failure: ?*const fn (ptr: *anyopaque, failure: LocalFailure) void = null,
    };

    pub fn fromLocal(ptr: *anyopaque, comptime local: LocalVTable) ReplicatedPersistence {
        return .{ .version = if (local.work_authority != null) work_authority_version else abi_version, .ptr = ptr, .vtable = &LocalAdapter(local).vtable, .job_state = if (local.job_state) |state| @import("../metadata/job_state.zig").Persistence.fromLocal(ptr, state) else .disabled() };
    }

    fn LocalAdapter(comptime local: LocalVTable) type {
        return struct {
            const Self = @This();

            const vtable: VTable = .{
                .work_authority = if (local.work_authority) |methods| Authority.adapt(methods) else null,
                .create_with_staging = Self.createWithStaging,
                .delete_matching = Self.deleteMatching,
                .create = Self.create,
                .load = Self.load,
                .get = Self.get,
                .put = Self.put,
                .delete = Self.delete,
                .delete_many = Self.deleteMany,
            };

            fn createWithStaging(ptr: *anyopaque, allocator: *const runtime_memory_abi.Allocator, key: runtime_memory_abi.Bytes, value: runtime_memory_abi.Bytes, plan_json: runtime_memory_abi.Bytes, leadership_term: u64, out: *runtime_memory_abi.OwnedBytes) callconv(.c) runtime_error_abi.Status {
                if (!allocator.valid()) return fail(ptr, .create_with_staging, error.UnsupportedVersion);
                const callback = local.create_with_staging orelse return fail(ptr, .create_with_staging, error.RestoreJobPersistenceUnavailable);
                const bytes = callback(ptr, allocator.asStd(), key.slice(), value.slice(), plan_json.slice(), leadership_term) catch |err| return fail(ptr, .create_with_staging, err);
                out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
                return .ok;
            }

            fn create(ptr: *anyopaque, allocator: *const runtime_memory_abi.Allocator, key: runtime_memory_abi.Bytes, value: runtime_memory_abi.Bytes, leadership_term: u64, out: *runtime_memory_abi.OwnedBytes) callconv(.c) runtime_error_abi.Status {
                if (!allocator.valid()) return fail(ptr, .create, error.UnsupportedVersion);
                const callback = local.create orelse return fail(ptr, .create, error.RestoreJobPersistenceUnavailable);
                const bytes = callback(ptr, allocator.asStd(), key.slice(), value.slice(), leadership_term) catch |err| return fail(ptr, .create, err);
                out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
                return .ok;
            }

            fn deleteMatching(ptr: *anyopaque, key: runtime_memory_abi.Bytes, value_hash: runtime_memory_abi.Bytes, leadership_term: u64, out: *u8) callconv(.c) runtime_error_abi.Status {
                const callback = local.delete_matching orelse return fail(ptr, .delete_matching, error.RestoreJobPersistenceUnavailable);
                out.* = @intFromBool(callback(ptr, key.slice(), value_hash.slice(), leadership_term) catch |err| return fail(ptr, .delete_matching, err));
                return .ok;
            }

            fn fail(ptr: *anyopaque, comptime operation: LocalOperation, err: anyerror) runtime_error_abi.Status {
                if (comptime @import("builtin").mode == .debug) {
                    const Once = struct {
                        var seen: std.atomic.Value(bool) = .init(false);
                    };
                    if (!Once.seen.swap(true, .monotonic))
                        std.debug.print("restore persistence callback operation={s} err={s} stable={any}\n", .{ @tagName(operation), @errorName(err), runtime_error_abi.errorHasStableDetail(err) });
                }
                if (!runtime_error_abi.errorHasStableDetail(err)) {
                    if (local.report_failure) |report| {
                        report(ptr, .{ .operation = operation, .err = err });
                    } else {
                        std.log.err("replicated restore persistence callback failed operation={s} err={s}", .{ @tagName(operation), @errorName(err) });
                    }
                }
                return runtime_error_abi.statusFromErrorWithFallback(
                    err,
                    error.RestoreJobPersistenceUnavailable,
                );
            }

            fn load(
                ptr: *anyopaque,
                allocator: *const runtime_memory_abi.Allocator,
                out: *AbiRows,
            ) callconv(.c) runtime_error_abi.Status {
                if (!allocator.valid())
                    return fail(ptr, .load, error.UnsupportedVersion);
                const alloc = allocator.asStd();
                const rows = local.load(ptr, alloc) catch |err| return fail(ptr, .load, err);
                const abi_rows = alloc.alloc(AbiRow, rows.len) catch |err| {
                    freeRows(alloc, rows);
                    return fail(ptr, .load, err);
                };
                for (rows, 0..) |row, index| {
                    abi_rows[index] = .{
                        .key = .{ .ptr = row.key.ptr, .len = row.key.len },
                        .value = .{ .ptr = row.value.ptr, .len = row.value.len },
                    };
                }
                alloc.free(rows);
                out.* = .{
                    .ptr = if (abi_rows.len == 0) null else abi_rows.ptr,
                    .len = abi_rows.len,
                };
                return .ok;
            }

            fn get(
                ptr: *anyopaque,
                allocator: *const runtime_memory_abi.Allocator,
                key: runtime_memory_abi.Bytes,
                out: *runtime_memory_abi.OptionalOwnedBytes,
            ) callconv(.c) runtime_error_abi.Status {
                if (!allocator.valid())
                    return fail(ptr, .get, error.UnsupportedVersion);
                const value = local.get(ptr, allocator.asStd(), key.slice()) catch |err| return fail(ptr, .get, err);
                out.* = if (value) |bytes| .{
                    .bytes = .{ .ptr = bytes.ptr, .len = bytes.len },
                    .present = 1,
                } else .{};
                return .ok;
            }

            fn put(
                ptr: *anyopaque,
                key: runtime_memory_abi.Bytes,
                value: runtime_memory_abi.Bytes,
                leadership_term: u64,
            ) callconv(.c) runtime_error_abi.Status {
                local.put(ptr, key.slice(), value.slice(), leadership_term) catch |err| return fail(ptr, .put, err);
                return .ok;
            }

            fn delete(
                ptr: *anyopaque,
                key: runtime_memory_abi.Bytes,
                leadership_term: u64,
            ) callconv(.c) runtime_error_abi.Status {
                local.delete(ptr, key.slice(), leadership_term) catch |err| return fail(ptr, .delete, err);
                return .ok;
            }

            fn deleteMany(
                ptr: *anyopaque,
                allocator: *const runtime_memory_abi.Allocator,
                keys_ptr: ?[*]const runtime_memory_abi.Bytes,
                key_count: usize,
                leadership_term: u64,
            ) callconv(.c) runtime_error_abi.Status {
                if (!allocator.valid())
                    return fail(ptr, .delete_many, error.UnsupportedVersion);
                const alloc = allocator.asStd();
                const keys = alloc.alloc([]const u8, key_count) catch |err| return fail(ptr, .delete_many, err);
                defer alloc.free(keys);
                const abi_keys = if (key_count == 0) &.{} else keys_ptr.?[0..key_count];
                for (abi_keys, 0..) |key, index| keys[index] = key.slice();
                local.delete_many(ptr, keys, leadership_term) catch |err| return fail(ptr, .delete_many, err);
                return .ok;
            }
        };
    }

    pub fn load(self: ReplicatedPersistence, alloc: std.mem.Allocator) ![]OwnedRow {
        try self.validateVersion();
        var allocator = alloc;
        var abi_allocator = runtime_memory_abi.Allocator.fromStd(&allocator);
        var rows: AbiRows = .{};
        try statusToError(self.vtable.load(self.ptr, &abi_allocator, &rows));
        const abi_rows = if (rows.len == 0) &.{} else rows.ptr.?[0..rows.len];
        defer if (rows.len != 0) alloc.free(abi_rows);
        const out = alloc.alloc(OwnedRow, rows.len) catch |err| {
            for (abi_rows) |row| {
                alloc.free(row.key.slice());
                alloc.free(row.value.slice());
            }
            return err;
        };
        for (abi_rows, 0..) |row, index| {
            out[index] = .{ .key = row.key.slice(), .value = row.value.slice() };
        }
        return out;
    }

    pub fn get(self: ReplicatedPersistence, alloc: std.mem.Allocator, key: []const u8) !?[]u8 {
        try self.validateVersion();
        var allocator = alloc;
        var abi_allocator = runtime_memory_abi.Allocator.fromStd(&allocator);
        var out: runtime_memory_abi.OptionalOwnedBytes = .{};
        try statusToError(self.vtable.get(self.ptr, &abi_allocator, .fromSlice(key), &out));
        return if (out.present != 0) out.bytes.slice() else null;
    }

    pub fn put(self: ReplicatedPersistence, key: []const u8, value: []const u8, leadership_term: u64) !void {
        try self.validateVersion();
        try statusToError(self.vtable.put(self.ptr, .fromSlice(key), .fromSlice(value), leadership_term));
    }

    pub fn create(self: ReplicatedPersistence, alloc: std.mem.Allocator, key: []const u8, value: []const u8, leadership_term: u64) ![]u8 {
        try self.validateVersion();
        var allocator = alloc;
        var abi_allocator = runtime_memory_abi.Allocator.fromStd(&allocator);
        var out: runtime_memory_abi.OwnedBytes = .{};
        try statusToError(self.vtable.create(self.ptr, &abi_allocator, .fromSlice(key), .fromSlice(value), leadership_term, &out));
        return out.slice();
    }

    pub fn createWithStaging(self: ReplicatedPersistence, alloc: std.mem.Allocator, key: []const u8, value: []const u8, plan_json: []const u8, leadership_term: u64) ![]u8 {
        try self.validateVersion();
        var allocator = alloc;
        var abi_allocator = runtime_memory_abi.Allocator.fromStd(&allocator);
        var out: runtime_memory_abi.OwnedBytes = .{};
        try statusToError(self.vtable.create_with_staging(self.ptr, &abi_allocator, .fromSlice(key), .fromSlice(value), .fromSlice(plan_json), leadership_term, &out));
        return out.slice();
    }

    pub fn deleteMatching(self: ReplicatedPersistence, key: []const u8, value_hash: []const u8, leadership_term: u64) !bool {
        try self.validateVersion();
        var result: u8 = 0;
        try statusToError(self.vtable.delete_matching(self.ptr, .fromSlice(key), .fromSlice(value_hash), leadership_term, &result));
        return result != 0;
    }

    pub fn delete(self: ReplicatedPersistence, key: []const u8, leadership_term: u64) !void {
        try self.validateVersion();
        try statusToError(self.vtable.delete(self.ptr, .fromSlice(key), leadership_term));
    }

    pub fn deleteMany(self: ReplicatedPersistence, alloc: std.mem.Allocator, keys: []const []const u8, leadership_term: u64) !void {
        try self.validateVersion();
        const abi_keys = try alloc.alloc(runtime_memory_abi.Bytes, keys.len);
        defer alloc.free(abi_keys);
        for (keys, 0..) |key, index| abi_keys[index] = .fromSlice(key);
        var allocator = alloc;
        var abi_allocator = runtime_memory_abi.Allocator.fromStd(&allocator);
        try statusToError(self.vtable.delete_many(
            self.ptr,
            &abi_allocator,
            if (abi_keys.len == 0) null else abi_keys.ptr,
            abi_keys.len,
            leadership_term,
        ));
    }

    fn statusToError(status: runtime_error_abi.Status) !void {
        if (!status.isOk()) return runtime_error_abi.errorFromStatus(status);
    }

    fn validateVersion(self: ReplicatedPersistence) !void {
        if (!supportedVersion(self.version)) return error.UnsupportedVersion;
    }

    pub fn freeRows(alloc: std.mem.Allocator, rows: []OwnedRow) void {
        for (rows) |row| {
            alloc.free(row.key);
            alloc.free(row.value);
        }
        alloc.free(rows);
    }
};

pub const Store = struct {
    const PendingJob = struct {
        job_id: u64,
        dispatch_sequence: u64,
        not_before_ms: u64,
    };

    const Continuation = struct {
        attempt_id: u64,
        pending: PendingJob,
    };

    // A cancellation probe reads only scalars. Install them together with
    // the owned compact record and the revision fencing delayed point reads.
    const CachedJob = struct {
        encoded: []u8,
        revision: u128,
        attempt_id: u64,
        phase: Phase,
        cancel_requested: bool,
    };

    const HistoryJob = struct {
        job_id: u64,
        enqueue_sequence: u64,
    };

    alloc: std.mem.Allocator,
    io: ?std.Io = null,
    mutex: std.atomic.Mutex = .unlocked,
    // Volatile preparation permits survive leadership-cache resets until the
    // requesting thread releases them. They never authorize durable work.
    preparation_bytes: usize = 0,
    preparation_count: usize = 0,
    preparation_hook: if (@import("builtin").is_test) ?*const fn (*Store) anyerror!void else void = if (@import("builtin").is_test) null else {},
    input_bytes: usize = 0,
    inputs: std.AutoHashMapUnmanaged(u64, []u8) = .empty,
    jobs: std.AutoHashMapUnmanaged(u64, CachedJob) = .empty,
    next_mutation_revision: u128 = 1,
    idempotency: std.StringHashMapUnmanaged(u64) = .empty,
    pending: std.ArrayListUnmanaged(PendingJob) = .empty,
    // Cooperative slices are scheduling, not failed execution attempts. Their
    // checkpoints remain durable in the running record; only this exact-owner
    // resume permit and FIFO position are volatile. Leadership recovery already
    // fences and requeues every durable running record after a lost process.
    continuations: std.AutoHashMapUnmanaged(u64, Continuation) = .empty,
    pending_head: usize = 0,
    history: std.ArrayListUnmanaged(HistoryJob) = .empty,
    next_enqueue_sequence: u64 = 1,
    next_dispatch_sequence: u64 = 1,
    opened: ?*OpenedStore = null,
    runtime: ?*backend_erased.Store = null,
    replicated: ?ReplicatedPersistence = null,
    /// Captured metadata leadership term used for every replicated mutation.
    /// The persistence adapter atomically compares this term at Raft admission.
    replicated_leadership_term: u64 = 0,
    replicated_owner: ?WorkToken = null,
    retained_bytes: usize = 0,
    // Maximum record sizes that an uncertain persistence operation may still
    // install. Only the excess over cached bytes is charged a second time.
    unconfirmed_sizes: std.AutoHashMapUnmanaged(u64, usize) = .empty,
    unconfirmed_bytes: usize = 0,
    unconfirmed_new_jobs: usize = 0,
    next_prune_at_ms: u64 = 0,

    pub fn init(alloc: std.mem.Allocator) Store {
        return .{ .alloc = alloc };
    }

    pub fn initWithIo(alloc: std.mem.Allocator, io: std.Io) Store {
        return .{ .alloc = alloc, .io = io };
    }

    pub fn deinit(self: *Store) void {
        var jobs = self.jobs.iterator();
        while (jobs.next()) |entry| self.alloc.free(entry.value_ptr.encoded);
        var inputs = self.inputs.valueIterator();
        while (inputs.next()) |value| self.alloc.free(value.*);
        self.inputs.deinit(self.alloc);
        self.jobs.deinit(self.alloc);
        self.unconfirmed_sizes.deinit(self.alloc);
        var keys = self.idempotency.iterator();
        while (keys.next()) |entry| self.alloc.free(entry.key_ptr.*);
        self.idempotency.deinit(self.alloc);
        self.pending.deinit(self.alloc);
        self.continuations.deinit(self.alloc);
        self.history.deinit(self.alloc);
        if (self.opened) |opened| {
            opened.deinit();
            self.alloc.destroy(opened);
        }
        self.* = undefined;
    }

    pub fn hasPersistence(self: *Store) bool {
        self.lock();
        defer self.mutex.unlock();
        return self.opened != null or self.runtime != null or self.replicated != null;
    }

    pub fn attach(self: *Store, opened: *OpenedStore) !void {
        self.lock();
        defer self.mutex.unlock();
        if (self.opened != null or self.runtime != null or self.replicated != null or self.jobs.count() != 0) return error.RestoreJobStoreAlreadyAttached;
        self.opened = opened;
        errdefer self.opened = null;
        errdefer self.clearInMemoryLocked();
        var after_key: ?[]u8 = null;
        defer if (after_key) |key| self.alloc.free(key);
        while (true) {
            const rows = try opened.docstore.scanPrefixPage(self.alloc, key_prefix, after_key, restore_job_scan_page_size);
            defer docstore_mod.DocStore.freeResults(self.alloc, rows);
            if (rows.len == 0) break;
            for (rows) |row| {
                if (try self.captureInputRowLocked(row.key, row.value)) continue;
                if (row.value.len > max_restore_job_record_bytes) {
                    diagnoseRestoreJobBound("attach_file", row.value.len, max_restore_job_record_bytes);
                    return error.RestoreJobRecordTooLarge;
                }
                var parsed = record_json.parseFromSlice(JobState, self.alloc, row.value, .{ .ignore_unknown_fields = true }) catch return error.CorruptRestoreJobStore;
                defer parsed.deinit();
                try validateProgressState(parsed.value);
                try self.validateRowKeyLocked(row.key, parsed.value.job_id);
                if (isTerminal(parsed.value.phase) and parsed.value.expires_at_ms <= nowMillis()) {
                    try self.persistDeleteLocked(row.key);
                    continue;
                }
                if (self.jobs.count() >= max_retained_restore_jobs) return error.RestoreJobCapacityExceeded;
                var installed = parsed.value;
                const encoded = if (parsed.value.phase == .running) blk: {
                    installed = .{
                        .format_version = parsed.value.format_version,
                        .job_id = parsed.value.job_id,
                        .enqueue_sequence = parsed.value.enqueue_sequence,
                        .dispatch_sequence = parsed.value.dispatch_sequence,
                        .not_before_ms = 0,
                        .attempt_id = parsed.value.attempt_id,
                        .staging_attempt_id = parsed.value.staging_attempt_id,
                        .staging_resolution = parsed.value.staging_resolution,
                        .staging_validation_phase = parsed.value.staging_validation_phase,
                        .staging_validation_owner = parsed.value.staging_validation_owner,
                        .staging_owner_phase = parsed.value.staging_owner_phase,
                        .staging_owner_cursor = parsed.value.staging_owner_cursor,
                        .staging_failure = parsed.value.staging_failure,
                        .rewrite_progress = parsed.value.rewrite_progress,
                        .scope = parsed.value.scope,
                        .source_kind = parsed.value.source_kind,
                        .table_name = parsed.value.table_name,
                        .backup_id = parsed.value.backup_id,
                        .location = parsed.value.location,
                        .connection = parsed.value.connection,
                        .restore_mode = parsed.value.restore_mode,
                        .table_names = parsed.value.table_names,
                        .routine_mappings = parsed.value.routine_mappings,
                        .routine_actor = parsed.value.routine_actor,
                        .cluster_binding = parsed.value.cluster_binding,
                        .cluster_binding_sha256 = parsed.value.cluster_binding_sha256,
                        .table_manifest_sha256 = parsed.value.table_manifest_sha256,
                        .native_backup = parsed.value.native_backup,
                        .active_table_index = parsed.value.active_table_index,
                        .durability_pending_table_ranges = parsed.value.durability_pending_table_ranges,
                        .published_table_ranges = parsed.value.published_table_ranges,
                        .completed_table_ranges = parsed.value.completed_table_ranges,
                        .phase = .queued,
                        .cancel_requested = parsed.value.cancel_requested,
                        .idempotency_namespace = parsed.value.idempotency_namespace,
                        .idempotency_key = parsed.value.idempotency_key,
                        .idempotency_explicit = parsed.value.idempotency_explicit,
                        .request_fingerprint = parsed.value.request_fingerprint,
                        .destination_authorization_fingerprint = parsed.value.destination_authorization_fingerprint,
                        .destination_authorization_principal = parsed.value.destination_authorization_principal,
                        .last_error = parsed.value.last_error orelse "resuming_after_restart",
                        .created_at_ms = parsed.value.created_at_ms,
                        .updated_at_ms = nowMillis(),
                        .expires_at_ms = parsed.value.expires_at_ms,
                    };
                    const recovered = try encode(self.alloc, installed);
                    errdefer self.alloc.free(recovered);
                    try opened.docstore.put(row.key, recovered);
                    break :blk recovered;
                } else try self.compactRecordLocked(parsed.value.job_id, row.value);
                try self.attachCachedJobLocked(&installed, encoded);
                try self.history.append(self.alloc, .{
                    .job_id = parsed.value.job_id,
                    .enqueue_sequence = parsed.value.enqueue_sequence,
                });
                self.observeEnqueueSequenceLocked(parsed.value.enqueue_sequence);
                self.observeDispatchSequenceLocked(parsed.value.dispatch_sequence);
                if (!isTerminal(parsed.value.phase)) try self.pending.append(self.alloc, .{
                    .job_id = parsed.value.job_id,
                    .dispatch_sequence = parsed.value.dispatch_sequence,
                    .not_before_ms = if (parsed.value.phase == .running)
                        0
                    else
                        parsed.value.not_before_ms,
                });
                if (parsed.value.idempotency_explicit) {
                    const map_key = try idempotencyMapKeyAlloc(self.alloc, parsed.value.idempotency_namespace, parsed.value.idempotency_key);
                    errdefer self.alloc.free(map_key);
                    if (self.idempotency.contains(map_key)) return error.CorruptRestoreJobStore;
                    try self.idempotency.put(self.alloc, map_key, parsed.value.job_id);
                }
            }
            if (rows.len < restore_job_scan_page_size) break;
            const next_after = try self.alloc.dupe(u8, rows[rows.len - 1].key);
            if (after_key) |key| self.alloc.free(key);
            after_key = next_after;
        }
        self.sortPendingLocked();
        self.sortHistoryLocked();
        try self.validateInputsLocked();
        try self.validateHistoryLocked();
    }

    /// Attaches durability to a storage-engine-owned namespace. The engine owns
    /// `runtime`, which must outlive this store. This is the canonical path for
    /// production storage engines, including local LSM and single-file Lite.
    pub fn attachRuntime(self: *Store, runtime: *backend_erased.Store) !void {
        self.lock();
        defer self.mutex.unlock();
        if (self.opened != null or self.runtime != null or self.replicated != null or self.jobs.count() != 0) return error.RestoreJobStoreAlreadyAttached;
        self.runtime = runtime;
        errdefer self.runtime = null;
        errdefer self.clearInMemoryLocked();

        var rows = std.ArrayListUnmanaged(struct { key: []u8, value: []u8 }).empty;
        defer {
            for (rows.items) |row| {
                self.alloc.free(row.key);
                self.alloc.free(row.value);
            }
            rows.deinit(self.alloc);
        }
        var retained_bytes: usize = 0;
        {
            var txn = try runtime.beginCurrentScan();
            defer txn.abort();
            var cursor = try txn.openCursor();
            defer cursor.close();
            var entry = try cursor.seekAtOrAfter(key_prefix);
            while (entry) |row| : (entry = try cursor.next()) {
                if (!std.mem.startsWith(u8, row.key, key_prefix)) break;
                if (try self.captureInputRowLocked(row.key, row.value)) continue;
                if (row.value.len > max_restore_job_record_bytes) {
                    diagnoseRestoreJobBound("attach_runtime", row.value.len, max_restore_job_record_bytes);
                    return error.RestoreJobRecordTooLarge;
                }
                if (rows.items.len >= max_retained_restore_jobs) return error.RestoreJobCapacityExceeded;
                retained_bytes = std.math.add(usize, retained_bytes, row.value.len) catch return error.RestoreJobCapacityExceeded;
                if (retained_bytes > max_retained_restore_job_bytes) return error.RestoreJobCapacityExceeded;
                try rows.append(self.alloc, .{
                    .key = try self.alloc.dupe(u8, row.key),
                    .value = try self.alloc.dupe(u8, row.value),
                });
            }
        }

        for (rows.items) |row| try self.attachRowLocked(row.key, row.value);
        self.sortPendingLocked();
        self.sortHistoryLocked();
        try self.validateInputsLocked();
        try self.validateHistoryLocked();
    }

    pub fn attachReplicated(self: *Store, persistence: ReplicatedPersistence) !void {
        self.lock();
        defer self.mutex.unlock();
        if (self.opened != null or self.runtime != null or self.replicated != null or self.jobs.count() != 0) return error.RestoreJobStoreAlreadyAttached;
        self.replicated = persistence;
        errdefer self.replicated = null;
        errdefer self.clearInMemoryLocked();
        const rows = try persistence.load(self.alloc);
        defer ReplicatedPersistence.freeRows(self.alloc, rows);
        for (rows) |row| try self.attachReplicatedRowLocked(row.key, row.value);
        self.sortPendingLocked();
        self.sortHistoryLocked();
        try self.validateInputsLocked();
        try self.validateHistoryLocked();
    }

    fn attachReplicatedRowLocked(self: *Store, key: []const u8, value: []const u8) !void {
        if (try self.captureInputRowLocked(key, value)) return;
        if (value.len > max_restore_job_record_bytes) {
            diagnoseRestoreJobBound("attach_replicated", value.len, max_restore_job_record_bytes);
            return error.RestoreJobRecordTooLarge;
        }
        var parsed = record_json.parseFromSlice(JobState, self.alloc, value, .{ .ignore_unknown_fields = true }) catch return error.CorruptRestoreJobStore;
        defer parsed.deinit();
        try validateProgressState(parsed.value);
        try self.validateRowKeyLocked(key, parsed.value.job_id);
        if (isTerminal(parsed.value.phase) and parsed.value.expires_at_ms <= nowMillis()) return;
        if (self.jobs.count() >= max_retained_restore_jobs) return error.RestoreJobCapacityExceeded;
        const encoded = try self.compactRecordLocked(parsed.value.job_id, value);
        try self.attachCachedJobLocked(&parsed.value, encoded);
        try self.history.append(self.alloc, .{
            .job_id = parsed.value.job_id,
            .enqueue_sequence = parsed.value.enqueue_sequence,
        });
        self.observeEnqueueSequenceLocked(parsed.value.enqueue_sequence);
        self.observeDispatchSequenceLocked(parsed.value.dispatch_sequence);
        if (parsed.value.phase == .queued) try self.pending.append(self.alloc, .{
            .job_id = parsed.value.job_id,
            .dispatch_sequence = parsed.value.dispatch_sequence,
            .not_before_ms = parsed.value.not_before_ms,
        });
        if (parsed.value.idempotency_explicit) {
            const map_key = try idempotencyMapKeyAlloc(self.alloc, parsed.value.idempotency_namespace, parsed.value.idempotency_key);
            errdefer self.alloc.free(map_key);
            if (self.idempotency.contains(map_key)) return error.CorruptRestoreJobStore;
            try self.idempotency.put(self.alloc, map_key, parsed.value.job_id);
        }
    }

    /// Called once for each newly acquired metadata leadership term. Running
    /// attempts from the old leader are fenced by incrementing their attempt on
    /// the next begin and returned to the durable FIFO.
    pub fn prepareReplicatedLeadership(self: *Store, alloc: std.mem.Allocator, leadership_term: u64) !void {
        return self.prepareReplicatedAssignment(alloc, leadership_term, null);
    }

    fn requireOwnerLocked(self: *Store, expected: ?WorkToken) !void {
        const owner = expected orelse return;
        if (self.replicated_leadership_term != owner.generation or
            !std.meta.eql(owner, self.replicated_owner orelse return error.NotLeader))
            return error.NotLeader;
    }

    pub fn prepareReplicatedAssignment(self: *Store, alloc: std.mem.Allocator, leadership_term: u64, owner: ?WorkToken) !void {
        self.lock();
        defer self.mutex.unlock();
        const persistence = self.replicated orelse return;
        self.replicated_owner = null;
        if (leadership_term == 0) return error.NotLeader;
        if (owner) |assignment| if (assignment.generation != leadership_term) return error.NotLeader;
        self.replicated_owner = owner;
        errdefer self.replicated_owner = null;
        self.replicated_leadership_term = leadership_term;
        self.clearInMemoryLocked();
        const rows = try persistence.load(self.alloc);
        defer ReplicatedPersistence.freeRows(self.alloc, rows);
        var expired_keys = std.ArrayListUnmanaged([]const u8).empty;
        defer expired_keys.deinit(self.alloc);
        for (rows) |row| {
            if (try self.captureInputRowLocked(row.key, row.value)) continue;
            if (try replicatedRowExpired(self.alloc, row.value)) {
                try expired_keys.append(self.alloc, row.key);
                continue;
            }
            try self.attachReplicatedRowLocked(row.key, row.value);
        }
        // Expiry cleanup is a bounded number of Raft entries rather than one
        // consensus round per retained job. This keeps leadership acquisition
        // responsive after a large cohort reaches its retention boundary.
        var expired_offset: usize = 0;
        while (expired_offset < expired_keys.items.len) {
            const end = @min(expired_offset + restore_job_prune_batch_size, expired_keys.items.len);
            try persistence.deleteMany(
                self.alloc,
                expired_keys.items[expired_offset..end],
                self.replicated_leadership_term,
            );
            expired_offset = end;
        }
        self.sortPendingLocked();
        self.sortHistoryLocked();

        var running = std.ArrayListUnmanaged(u64).empty;
        defer running.deinit(alloc);
        var it = self.jobs.iterator();
        while (it.next()) |entry| {
            if (entry.value_ptr.phase == .running) try running.append(alloc, entry.key_ptr.*);
        }
        self.compactPendingFullyLocked();
        // Reserve every runnable-index slot before changing any durable row.
        // Once a recovered attempt is persisted as queued, allocation failure
        // must not leave it absent from the in-memory dispatcher.
        try self.pending.ensureUnusedCapacity(self.alloc, running.items.len);
        for (running.items) |job_id| {
            const current = self.cachedBytesLocked(job_id) orelse continue;
            var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            if (parsed.value.cancel_requested and !stagingNeedsExecution(parsed.value)) {
                const encoded = try self.updateLocked(alloc, parsed.value, .{
                    .phase = .cancelled,
                    .last_error = "cancel_requested",
                });
                alloc.free(encoded);
                continue;
            }
            const dispatch_sequence = try self.allocateDispatchSequenceLocked();
            const not_before_ms = nowMillis() +| restoreRetryDelayMs(job_id, parsed.value.attempt_id);
            const encoded = try self.updateLocked(alloc, parsed.value, .{
                .phase = .queued,
                .dispatch_sequence = dispatch_sequence,
                .not_before_ms = not_before_ms,
                .last_error = parsed.value.last_error orelse "resuming_after_leader_change",
            });
            alloc.free(encoded);
            try self.insertPendingSortedLocked(.{
                .job_id = job_id,
                .dispatch_sequence = dispatch_sequence,
                .not_before_ms = not_before_ms,
            });
        }
        // Recovered attempts receive a new FIFO position so repeated
        // leadership churn cannot monopolize the head of the runnable queue.
    }

    fn clearInMemoryLocked(self: *Store) void {
        self.unconfirmed_sizes.clearRetainingCapacity();
        self.unconfirmed_bytes = 0;
        self.unconfirmed_new_jobs = 0;
        var jobs = self.jobs.iterator();
        while (jobs.next()) |entry| self.alloc.free(entry.value_ptr.encoded);
        var inputs = self.inputs.valueIterator();
        while (inputs.next()) |value| self.alloc.free(value.*);
        self.inputs.clearRetainingCapacity();
        self.input_bytes = 0;
        self.jobs.clearRetainingCapacity();
        self.markStoreMutationLocked();
        var keys = self.idempotency.iterator();
        while (keys.next()) |entry| self.alloc.free(entry.key_ptr.*);
        self.idempotency.clearRetainingCapacity();
        self.pending.clearRetainingCapacity();
        self.continuations.clearRetainingCapacity();
        self.pending_head = 0;
        self.history.clearRetainingCapacity();
        self.retained_bytes = 0;
        self.next_enqueue_sequence = 1;
        self.next_dispatch_sequence = 1;
    }

    fn replicatedRowExpired(alloc: std.mem.Allocator, value: []const u8) !bool {
        if (value.len > max_restore_job_record_bytes) {
            diagnoseRestoreJobBound("replicated_expiry", value.len, max_restore_job_record_bytes);
            return error.RestoreJobRecordTooLarge;
        }
        var parsed = record_json.parseFromSlice(JobState, alloc, value, .{ .ignore_unknown_fields = true }) catch
            return error.CorruptRestoreJobStore;
        defer parsed.deinit();
        try validateProgressState(parsed.value);
        return isTerminal(parsed.value.phase) and parsed.value.expires_at_ms <= nowMillis();
    }

    fn attachRowLocked(self: *Store, key: []const u8, value: []const u8) !void {
        if (value.len > max_restore_job_record_bytes) {
            diagnoseRestoreJobBound("attach_row", value.len, max_restore_job_record_bytes);
            return error.RestoreJobRecordTooLarge;
        }
        var parsed = record_json.parseFromSlice(JobState, self.alloc, value, .{ .ignore_unknown_fields = true }) catch return error.CorruptRestoreJobStore;
        defer parsed.deinit();
        try validateProgressState(parsed.value);
        try self.validateRowKeyLocked(key, parsed.value.job_id);
        if (isTerminal(parsed.value.phase) and parsed.value.expires_at_ms <= nowMillis()) {
            try self.persistDeleteLocked(key);
            return;
        }
        if (self.jobs.count() >= max_retained_restore_jobs) return error.RestoreJobCapacityExceeded;
        var installed = parsed.value;
        const encoded = if (parsed.value.phase == .running) blk: {
            installed = .{
                .format_version = parsed.value.format_version,
                .job_id = parsed.value.job_id,
                .enqueue_sequence = parsed.value.enqueue_sequence,
                .dispatch_sequence = parsed.value.dispatch_sequence,
                .not_before_ms = 0,
                .attempt_id = parsed.value.attempt_id,
                .staging_attempt_id = parsed.value.staging_attempt_id,
                .staging_resolution = parsed.value.staging_resolution,
                .staging_validation_phase = parsed.value.staging_validation_phase,
                .staging_validation_owner = parsed.value.staging_validation_owner,
                .staging_owner_phase = parsed.value.staging_owner_phase,
                .staging_owner_cursor = parsed.value.staging_owner_cursor,
                .staging_failure = parsed.value.staging_failure,
                .scope = parsed.value.scope,
                .source_kind = parsed.value.source_kind,
                .table_name = parsed.value.table_name,
                .backup_id = parsed.value.backup_id,
                .location = parsed.value.location,
                .connection = parsed.value.connection,
                .restore_mode = parsed.value.restore_mode,
                .table_names = parsed.value.table_names,
                .routine_mappings = parsed.value.routine_mappings,
                .routine_actor = parsed.value.routine_actor,
                .cluster_binding = parsed.value.cluster_binding,
                .cluster_binding_sha256 = parsed.value.cluster_binding_sha256,
                .table_manifest_sha256 = parsed.value.table_manifest_sha256,
                .native_backup = parsed.value.native_backup,
                .active_table_index = parsed.value.active_table_index,
                .durability_pending_table_ranges = parsed.value.durability_pending_table_ranges,
                .published_table_ranges = parsed.value.published_table_ranges,
                .completed_table_ranges = parsed.value.completed_table_ranges,
                .phase = .queued,
                .cancel_requested = parsed.value.cancel_requested,
                .idempotency_namespace = parsed.value.idempotency_namespace,
                .idempotency_key = parsed.value.idempotency_key,
                .idempotency_explicit = parsed.value.idempotency_explicit,
                .request_fingerprint = parsed.value.request_fingerprint,
                .destination_authorization_fingerprint = parsed.value.destination_authorization_fingerprint,
                .destination_authorization_principal = parsed.value.destination_authorization_principal,
                .last_error = parsed.value.last_error orelse "resuming_after_restart",
                .created_at_ms = parsed.value.created_at_ms,
                .updated_at_ms = nowMillis(),
                .expires_at_ms = parsed.value.expires_at_ms,
            };
            const recovered = try encode(self.alloc, installed);
            errdefer self.alloc.free(recovered);
            try self.persistPutLocked(key, recovered);
            break :blk recovered;
        } else try self.compactRecordLocked(parsed.value.job_id, value);
        try self.attachCachedJobLocked(&installed, encoded);
        try self.history.append(self.alloc, .{
            .job_id = parsed.value.job_id,
            .enqueue_sequence = parsed.value.enqueue_sequence,
        });
        self.observeEnqueueSequenceLocked(parsed.value.enqueue_sequence);
        self.observeDispatchSequenceLocked(parsed.value.dispatch_sequence);
        if (!isTerminal(parsed.value.phase)) try self.pending.append(self.alloc, .{
            .job_id = parsed.value.job_id,
            .dispatch_sequence = parsed.value.dispatch_sequence,
            .not_before_ms = if (parsed.value.phase == .running)
                0
            else
                parsed.value.not_before_ms,
        });
        if (parsed.value.idempotency_explicit) {
            const map_key = try idempotencyMapKeyAlloc(self.alloc, parsed.value.idempotency_namespace, parsed.value.idempotency_key);
            errdefer self.alloc.free(map_key);
            if (self.idempotency.contains(map_key)) return error.CorruptRestoreJobStore;
            try self.idempotency.put(self.alloc, map_key, parsed.value.job_id);
        }
    }

    pub const Admission = union(enum) { accepted: []u8, unknown: []u8 };

    pub fn start(self: *Store, alloc: std.mem.Allocator, req: StartRequest) ![]u8 {
        return switch (try self.startRecoverable(alloc, req)) {
            .accepted => |value| value,
            .unknown => |value| {
                alloc.free(value);
                return error.MetadataMutationOutcomeUnknown;
            },
        };
    }

    /// Unknown admission retains the proposed identity. It must never enter
    /// the dispatch queue until a durable conditional create is confirmed.
    pub fn startRecoverable(self: *Store, alloc: std.mem.Allocator, request: StartRequest) !Admission {
        return self.startRecoverableGuarded(alloc, request, true);
    }

    /// A feature gate may reject only a NEW job. Exact idempotent retries and
    /// destination reauthorization retain their existing durable outcome;
    /// checking here under the store mutex avoids a probe/insert race.
    pub fn startRecoverableGuarded(self: *Store, alloc: std.mem.Allocator, request: StartRequest, allow_new: bool) !Admission {
        return self.startRecoverableObserved(alloc, request, allow_new, null);
    }
    pub fn startRecoverableObserved(self: *Store, alloc: std.mem.Allocator, request: StartRequest, allow_new: bool, submitted: ?*bool) !Admission {
        return self.startControlled(alloc, request, allow_new, .{ .submitted = submitted });
    }

    pub fn startControlled(self: *Store, alloc: std.mem.Allocator, request: StartRequest, allow_new: bool, control: Control) !Admission {
        try control.request.ensureActive();
        var req = request;
        var generated_key_buf: [37]u8 = undefined;
        if (req.idempotency_key == null) {
            var nonce: [16]u8 = undefined;
            try (self.io orelse return error.AsyncRestoreUnavailable).randomSecure(&nonce);
            const hex = std.fmt.bytesToHex(nonce, .lower);
            req.idempotency_key = try std.fmt.bufPrint(&generated_key_buf, "auto:{s}", .{hex});
        }
        try validateStartRequest(alloc, req);
        var publication_nonce: [32]u8 = undefined;
        if (req.cluster_binding) |*binding| {
            if (binding.publication_nonce == null) {
                var entropy: [16]u8 = undefined;
                try (self.io orelse return error.AsyncRestoreUnavailable).randomSecure(&entropy);
                publication_nonce = std.fmt.bytesToHex(entropy, .lower);
                binding.publication_nonce = &publication_nonce;
            }
        }
        if (req.cluster_binding) |binding| {
            // Idempotent replay and reauthorization do not prepare source data.
            const existing: ?Admission = self.startObservedPrepared(alloc, req, false, control, null, null) catch |err| switch (err) {
                error.RestoreNewAdmissionGuarded => null,
                else => return err,
            };
            if (existing) |admission| return self.expandAdmission(alloc, admission, null);
            if (!allow_new) return error.RestoreNewAdmissionGuarded;
            const size = try immutable_inputs.encodedSize(binding);
            var permit = try self.reservePreparation(size);
            defer permit.deinit();
            if (comptime @import("builtin").is_test) if (self.preparation_hook) |hook| try hook(self);
            const prepared = try immutable_inputs.prepare(alloc, binding, if (self.replicated != null) @import("../metadata/topology_protocol.zig").max_transition_command_bytes else null);
            defer prepared.deinit(alloc);
            const admission = try self.startObservedPrepared(alloc, req, true, control, &prepared, &permit);
            return self.expandAdmission(alloc, admission, &prepared);
        }
        return self.startObservedPrepared(alloc, req, allow_new, control, null, null);
    }

    const PreparationPermit = struct {
        store: *Store,
        bytes: usize,
        held: bool = true,
        fn consumeLocked(self: *@This()) void {
            if (!self.held) return;
            self.store.preparation_bytes -= self.bytes;
            self.store.preparation_count -= 1;
            self.held = false;
        }
        fn deinit(self: *@This()) void {
            self.store.lock();
            defer self.store.mutex.unlock();
            self.consumeLocked();
        }
    };

    fn reservePreparation(self: *Store, size: usize) !PreparationPermit {
        self.lock();
        defer self.mutex.unlock();
        const total = self.retained_bytes + self.input_bytes + self.unconfirmed_bytes + self.preparation_bytes;
        if (size > max_retained_restore_job_bytes -| total or self.jobs.count() + self.unconfirmed_new_jobs + self.preparation_count >= max_retained_restore_jobs)
            return error.RestoreJobCapacityExceeded;
        self.preparation_bytes += size;
        self.preparation_count += 1;
        return .{ .store = self, .bytes = size };
    }

    fn expandAdmission(self: *Store, alloc: std.mem.Allocator, admission: Admission, prepared: ?*const immutable_inputs.Prepared) !Admission {
        const encoded = switch (admission) {
            .accepted => |value| value,
            .unknown => |value| value,
        };
        const header = record_reader.parseFromSlice(struct { job_id: u64, cluster_binding_sha256: ?[]const u8 = null }, alloc, encoded, .{ .ignore_unknown_fields = true }) catch return admission;
        defer header.deinit();
        const expanded = if (prepared != null and header.value.cluster_binding_sha256 != null and std.mem.eql(u8, header.value.cluster_binding_sha256.?, &prepared.?.hash))
            immutable_inputs.hydrate(alloc, encoded, prepared.?.bytes) catch return admission
        else
            (self.loadCached(alloc, header.value.job_id) catch return admission) orelse return admission;
        alloc.free(encoded);
        return switch (admission) {
            .accepted => .{ .accepted = expanded },
            .unknown => .{ .unknown = expanded },
        };
    }

    fn startObservedPrepared(self: *Store, alloc: std.mem.Allocator, req: StartRequest, allow_new: bool, control: Control, prepared: ?*const immutable_inputs.Prepared, permit: ?*PreparationPermit) !Admission {
        try validateStartRequest(alloc, req);
        _ = self.io orelse return error.AsyncRestoreUnavailable;
        const fingerprint = try requestFingerprintAlloc(alloc, req);
        defer alloc.free(fingerprint);
        const explicit_idempotency_key = if (req.idempotency_key) |provided| blk: {
            if (provided.len == 0 or provided.len > 256) return error.InvalidIdempotencyKey;
            break :blk provided;
        } else null;
        const explicit_map_key = if (explicit_idempotency_key) |key|
            try idempotencyMapKeyAlloc(alloc, req.idempotency_namespace, key)
        else
            null;
        defer if (explicit_map_key) |key| alloc.free(key);

        self.lock();
        defer self.mutex.unlock();
        try self.requireOwnerLocked(control.owner);
        try control.checkLocked();
        const submitted = control.submitted;
        if (permit) |value| value.consumeLocked();
        const now_for_prune = nowMillis();
        if (req.source_kind.compoundStaging() and self.replicated == null) return error.AsyncRestoreUnavailable;
        if (now_for_prune >= self.next_prune_at_ms) {
            const more_expired = try self.pruneExpiredLocked(now_for_prune, restore_job_prune_batch_size);
            self.next_prune_at_ms = if (more_expired) now_for_prune else now_for_prune +| restore_job_prune_interval_ms;
        }
        if (explicit_map_key) |map_key| {
            existing: {
                const job_id = self.idempotency.get(map_key) orelse break :existing;
                const encoded = self.cachedBytesLocked(job_id) orelse return error.CorruptRestoreJobStore;
                var parsed = try record_json.parseFromSlice(JobState, alloc, encoded, .{ .ignore_unknown_fields = true });
                defer parsed.deinit();
                // A bounded periodic prune may not have reached this key yet.
                if (isTerminal(parsed.value.phase) and parsed.value.expires_at_ms <= nowMillis()) {
                    try self.retireExpiredJobLocked(parsed.value, encoded);
                    break :existing;
                }
                const same_request = try matchesFingerprint(alloc, parsed.value, req, fingerprint);
                const reauthorize = destinationReauthorizationMatches(parsed.value, req);
                if (!same_request and !reauthorize) return error.IdempotencyConflict;
                try control.checkLocked();
                if (submitted) |observed| observed.* = true;
                if (reauthorize) {
                    if (parsed.value.staging_attempt_id != 0 and !std.mem.eql(u8, parsed.value.destination_authorization_principal, req.destination_authorization_principal)) return error.RestoreStagingPrincipalImmutable;
                    // A destination authorization failure is guaranteed to
                    // occur before the next publication boundary. Re-admission
                    // with the same explicit key is an authorization refresh,
                    // not a different operation: preserve both job identity
                    // and durable cluster progress while atomically returning
                    // the attempt to the FIFO.
                    self.compactPendingFullyLocked();
                    try self.pending.ensureUnusedCapacity(self.alloc, 1);
                    const dispatch_sequence = try self.allocateDispatchSequenceLocked();
                    const now = nowMillis();
                    const reauthorized_state: JobState = .{
                        .format_version = parsed.value.format_version,
                        .job_id = parsed.value.job_id,
                        .enqueue_sequence = parsed.value.enqueue_sequence,
                        .dispatch_sequence = dispatch_sequence,
                        .not_before_ms = now,
                        .attempt_id = parsed.value.attempt_id,
                        .staging_attempt_id = parsed.value.staging_attempt_id,
                        .staging_resolution = parsed.value.staging_resolution,
                        .staging_validation_phase = parsed.value.staging_validation_phase,
                        .staging_validation_owner = parsed.value.staging_validation_owner,
                        .staging_owner_phase = parsed.value.staging_owner_phase,
                        .staging_owner_cursor = parsed.value.staging_owner_cursor,
                        .staging_failure = parsed.value.staging_failure,
                        .rewrite_progress = parsed.value.rewrite_progress,
                        .scope = parsed.value.scope,
                        .source_kind = parsed.value.source_kind,
                        .table_name = parsed.value.table_name,
                        .backup_id = parsed.value.backup_id,
                        .location = parsed.value.location,
                        .connection = parsed.value.connection,
                        .restore_mode = parsed.value.restore_mode,
                        .table_names = parsed.value.table_names,
                        .routine_mappings = parsed.value.routine_mappings,
                        .routine_actor = parsed.value.routine_actor,
                        .cluster_binding = parsed.value.cluster_binding,
                        .cluster_binding_sha256 = parsed.value.cluster_binding_sha256,
                        .table_manifest_sha256 = parsed.value.table_manifest_sha256,
                        .native_backup = parsed.value.native_backup,
                        .active_table_index = parsed.value.active_table_index,
                        .durability_pending_table_ranges = parsed.value.durability_pending_table_ranges,
                        .published_table_ranges = parsed.value.published_table_ranges,
                        .completed_table_ranges = parsed.value.completed_table_ranges,
                        .phase = .queued,
                        .idempotency_namespace = parsed.value.idempotency_namespace,
                        .idempotency_key = parsed.value.idempotency_key,
                        .idempotency_explicit = true,
                        .request_fingerprint = fingerprint,
                        .destination_authorization_fingerprint = req.destination_authorization_fingerprint,
                        .destination_authorization_principal = req.destination_authorization_principal,
                        .created_at_ms = parsed.value.created_at_ms,
                        .updated_at_ms = now,
                        .expires_at_ms = std.math.maxInt(i64),
                    };
                    const reauthorized = try encode(alloc, reauthorized_state);
                    errdefer alloc.free(reauthorized);
                    if (reauthorized.len > max_initial_restore_job_bytes) {
                        diagnoseRestoreJobBound("reauthorize", reauthorized.len, max_initial_restore_job_bytes);
                        return error.RestoreJobRecordTooLarge;
                    }
                    try self.storeLocked(&reauthorized_state, reauthorized);
                    try self.insertPendingSortedLocked(.{
                        .job_id = job_id,
                        .dispatch_sequence = dispatch_sequence,
                        .not_before_ms = now,
                    });
                    return .{ .accepted = reauthorized };
                }
                return .{ .accepted = try alloc.dupe(u8, encoded) };
            }
        }

        if (!allow_new) return error.RestoreNewAdmissionGuarded;

        const now = nowMillis();
        const job_id = admissionJobId(explicit_map_key.?);
        // A truncated-hash collision must fail closed, never overwrite a job.
        if (self.jobs.contains(job_id)) return error.IdempotencyConflict;
        if (!self.unconfirmed_sizes.contains(job_id) and
            self.jobs.count() + self.unconfirmed_new_jobs + self.preparation_count >= max_retained_restore_jobs)
            return error.RestoreJobCapacityExceeded;
        const idempotency_key = explicit_idempotency_key.?;
        const enqueue_sequence = self.next_enqueue_sequence;
        if (enqueue_sequence == 0 or enqueue_sequence == std.math.maxInt(u64)) return error.RestoreJobCapacityExceeded;
        self.next_enqueue_sequence = enqueue_sequence + 1;
        const dispatch_sequence = try self.allocateDispatchSequenceLocked();
        var encoded = try encode(alloc, .{
            .format_version = if (req.native_backup != null)
                native_backup_restore_job_format_version
            else if (req.table_manifest_sha256 != null)
                immutable_inputs.table_manifest_job_version
            else if (req.cluster_binding != null)
                pinned_restore_job_format_version
            else
                restore_job_format_version,
            .job_id = job_id,
            .enqueue_sequence = enqueue_sequence,
            .dispatch_sequence = dispatch_sequence,
            .not_before_ms = now,
            .attempt_id = if (req.source_kind.compoundStaging()) 1 else 0,
            .staging_attempt_id = if (req.source_kind.compoundStaging()) 1 else 0,
            .scope = req.scope,
            .source_kind = req.source_kind,
            .table_name = req.table_name,
            .backup_id = req.backup_id,
            .location = req.location,
            .connection = req.connection,
            .restore_mode = req.restore_mode,
            .table_names = req.table_names,
            .routine_mappings = req.routine_mappings,
            .routine_actor = req.routine_actor,
            .cluster_binding_sha256 = if (prepared) |value| &value.hash else null,
            .table_manifest_sha256 = req.table_manifest_sha256,
            .native_backup = req.native_backup,
            .idempotency_namespace = req.idempotency_namespace,
            .idempotency_key = idempotency_key,
            .idempotency_explicit = explicit_idempotency_key != null,
            .request_fingerprint = fingerprint,
            .destination_authorization_fingerprint = req.destination_authorization_fingerprint,
            .destination_authorization_principal = req.destination_authorization_principal,
            .created_at_ms = now,
            .updated_at_ms = now,
            .expires_at_ms = std.math.maxInt(i64),
        });
        errdefer alloc.free(encoded);
        // Leave room for bounded progress checkpoints and the compact terminal
        // result. Admission must fail before work starts rather than discover
        // after an irreversible restore that the terminal record cannot fit.
        const footprint = encoded.len + (if (prepared) |value| value.bytes.len else 0);
        if (footprint > immutable_inputs.max_bytes or encoded.len > max_initial_restore_job_bytes)
            return error.RestoreJobRecordTooLarge;
        try self.jobs.ensureUnusedCapacity(self.alloc, 1);
        try self.pending.ensureUnusedCapacity(self.alloc, 1);
        try self.history.ensureUnusedCapacity(self.alloc, 1);
        if (explicit_idempotency_key != null) try self.idempotency.ensureUnusedCapacity(self.alloc, 1);
        const owned_key = if (explicit_map_key) |map_key| try self.alloc.dupe(u8, map_key) else null;
        var key_transferred = false;
        defer if (!key_transferred) {
            if (owned_key) |key| self.alloc.free(key);
        };
        if (self.replicated) |replicated| {
            const proposal = if (prepared) |value| try immutable_inputs.packPrepared(alloc, encoded, value) else try alloc.dupe(u8, encoded);
            defer alloc.free(proposal);
            const key = try jobKey(alloc, job_id);
            defer alloc.free(key);
            const prior_uncertain = self.unconfirmed_sizes.contains(job_id);
            // Packing the immutable inputs can use the remaining request
            // budget. Check before reserving state or submitting anything.
            try control.checkLocked();
            try self.reservePersistenceLocked(job_id, footprint);
            var retired_expired = false;
            while (true) {
                self.fencePersistenceLocked(job_id);
                if (submitted) |observed| observed.* = true;
                const committed = (if (req.generation_plan_json orelse req.rewrite_plan_json) |plan|
                    replicated.createWithStaging(alloc, key, proposal, plan, self.replicated_leadership_term)
                else
                    replicated.create(alloc, key, proposal, self.replicated_leadership_term)) catch |err| switch (err) {
                    error.CatalogGenerationChanged,
                    error.TableTopologyProtocolUpgradeRequired,
                    error.MetadataTopologyCommandTooLarge,
                    error.RestoreJobRecordTooLarge,
                    error.NativeRestoreManifestRequired,
                    error.NotLeader,
                    error.MetadataMutationNotApplied,
                    => {
                        // Only pre-admission failures or a proven losing
                        // slot can release the new candidate. A previous
                        // unknown submission still owns its reservation.
                        if (!prior_uncertain) self.releaseReservationLocked(job_id);
                        if (submitted) |observed| observed.* = false;
                        return switch (err) {
                            error.MetadataTopologyCommandTooLarge => error.RestoreJobRecordTooLarge,
                            error.MetadataMutationNotApplied => error.RestoreJobPersistenceUnavailable,
                            else => err,
                        };
                    },
                    else => return .{ .unknown = encoded },
                };
                var state = record_json.parseFromSlice(JobState, alloc, committed, .{ .ignore_unknown_fields = true }) catch {
                    alloc.free(committed);
                    return .{ .unknown = encoded };
                };
                defer state.deinit();
                if (state.value.job_id != job_id or
                    !std.mem.eql(u8, state.value.idempotency_namespace, req.idempotency_namespace) or
                    !std.mem.eql(u8, state.value.idempotency_key, req.idempotency_key.?))
                {
                    alloc.free(committed);
                    return error.IdempotencyConflict;
                }
                validateProgressState(state.value) catch {
                    alloc.free(committed);
                    return .{ .unknown = encoded };
                };
                // Older caches could forget an expired row without deleting it.
                // Retire that exact key under the same leadership fence, then
                // retry conditional creation once. Never accept expired history
                // or compare a new request against its expired fingerprint.
                if (isTerminal(state.value.phase) and state.value.expires_at_ms <= nowMillis()) {
                    if (retired_expired) {
                        alloc.free(committed);
                        return .{ .unknown = encoded };
                    }
                    self.retireExpiredJobLocked(state.value, committed) catch {
                        alloc.free(committed);
                        return .{ .unknown = encoded };
                    };
                    alloc.free(committed);
                    retired_expired = true;
                    // Retirement resolved the old reservation. Reuse its
                    // preallocated slot before proposing the replacement.
                    try self.reservePersistenceLocked(job_id, footprint);
                    continue;
                }
                if (!try matchesFingerprint(alloc, state.value, req, fingerprint)) {
                    alloc.free(committed);
                    return error.IdempotencyConflict;
                }
                alloc.free(encoded);
                encoded = committed;
                break;
            }
        }
        var admitted = record_json.parseFromSlice(JobState, alloc, encoded, .{ .ignore_unknown_fields = true }) catch |err| {
            if (self.replicated != null) return .{ .unknown = encoded };
            return err;
        };
        defer admitted.deinit();
        if (self.replicated == null) {
            try control.checkLocked();
            if (submitted) |observed| observed.* = true;
        }
        const had_inputs = self.inputs.contains(job_id);
        errdefer if (!had_inputs and !self.jobs.contains(job_id)) self.discardInputLocked(job_id);
        self.cacheAdmissionInputsLocked(alloc, job_id, admitted.value.cluster_binding_sha256, prepared) catch |err| {
            if (!had_inputs and !self.jobs.contains(job_id)) self.discardInputLocked(job_id);
            if (self.replicated != null) return .{ .unknown = encoded };
            return err;
        };
        self.storeOrCacheLocked(&admitted.value, encoded, self.replicated == null) catch |err| {
            if (!had_inputs and !self.jobs.contains(job_id)) self.discardInputLocked(job_id);
            if (self.replicated != null) return .{ .unknown = encoded };
            return err;
        };
        self.observeEnqueueSequenceLocked(admitted.value.enqueue_sequence);
        self.observeDispatchSequenceLocked(admitted.value.dispatch_sequence);
        if (admitted.value.phase == .queued) try self.insertPendingSortedLocked(.{
            .job_id = job_id,
            .dispatch_sequence = admitted.value.dispatch_sequence,
            .not_before_ms = admitted.value.not_before_ms,
        });
        self.history.appendAssumeCapacity(.{ .job_id = job_id, .enqueue_sequence = admitted.value.enqueue_sequence });
        if (self.history.items.len > 1 and self.history.items[self.history.items.len - 2].enqueue_sequence > admitted.value.enqueue_sequence)
            self.sortHistoryLocked();
        if (owned_key) |key| self.idempotency.putAssumeCapacity(key, job_id);
        key_transferred = true;
        return .{ .accepted = encoded };
    }

    pub fn recordTableStarted(self: *Store, alloc: std.mem.Allocator, job_id: u64, attempt_id: u64, table_index: u16) ![]u8 {
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(job_id) orelse return error.NotFound;
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.phase != .running or parsed.value.attempt_id != attempt_id) return error.RestoreJobFenced;
        if (tableAttempted(parsed.value, table_index)) return try alloc.dupe(u8, current);
        if (parsed.value.active_table_index != null) return error.RestoreJobCheckpointOrder;
        return try self.updateLocked(alloc, parsed.value, .{ .phase = .running, .active_table_index = table_index });
    }

    /// Persist the stable target incarnation before reserving names or sending
    /// any owner work. Retried workers reuse it instead of creating fresh hidden
    /// targets; their execution ownership remains the current attempt token.
    pub fn ensureStagingAttempt(self: *Store, alloc: std.mem.Allocator, job_id: u64, attempt_id: u64) ![]u8 {
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(job_id) orelse return error.NotFound;
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (attempt_id == 0 or parsed.value.phase != .running or parsed.value.attempt_id != attempt_id) return error.RestoreJobFenced;
        if (parsed.value.staging_attempt_id != 0) return alloc.dupe(u8, current);
        if (parsed.value.cancel_requested) return error.Cancelled;
        return self.updateLocked(alloc, parsed.value, .{ .phase = .running, .staging_attempt_id = attempt_id });
    }

    /// Only call after reading the authoritative metadata publication or full
    /// cancellation receipt. Worker-local success is not a durable resolution.
    pub fn recordStagingResolution(self: *Store, alloc: std.mem.Allocator, job_id: u64, attempt_id: u64, staging_attempt_id: u64, resolution: StagingResolution) ![]u8 {
        if (resolution == .active) return error.InvalidRestoreProgress;
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(job_id) orelse return error.NotFound;
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (attempt_id == 0 or parsed.value.phase != .running or parsed.value.attempt_id != attempt_id or
            staging_attempt_id == 0 or parsed.value.staging_attempt_id != staging_attempt_id) return error.RestoreJobFenced;
        if (parsed.value.staging_resolution != .active) {
            if (parsed.value.staging_resolution != resolution) return error.RestoreJobFenced;
            return alloc.dupe(u8, current);
        }
        return self.updateLocked(alloc, parsed.value, .{ .phase = .running, .staging_resolution = resolution });
    }

    pub fn recordStagingValidation(self: *Store, alloc: std.mem.Allocator, job_id: u64, attempt_id: u64, phase: u8, owner: u32) ![]u8 {
        if (phase > 2 or owner > 4096) return error.InvalidRestoreProgress;
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(job_id) orelse return error.NotFound;
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.phase != .running or parsed.value.attempt_id != attempt_id or parsed.value.staging_attempt_id == 0 or parsed.value.staging_resolution != .active) return error.RestoreJobFenced;
        if (phase < parsed.value.staging_validation_phase or (phase == parsed.value.staging_validation_phase and owner < parsed.value.staging_validation_owner)) return error.RestoreJobCheckpointOrder;
        return self.updateLocked(alloc, parsed.value, .{ .phase = .running, .staging_validation_phase = phase, .staging_validation_owner = owner });
    }

    /// Shared job scheduling checkpoint only. Native snapshot/tail receipts
    /// remain the authority; a lost checkpoint merely repeats a bounded page.
    pub fn recordRewriteProgress(self: *Store, alloc: std.mem.Allocator, job_id: u64, attempt_id: u64, progress: RewriteProgress) ![]u8 {
        if (progress.owner > 4096) return error.InvalidRestoreProgress;
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(job_id) orelse return error.NotFound;
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.phase != .running or parsed.value.attempt_id != attempt_id or parsed.value.staging_attempt_id == 0 or parsed.value.staging_resolution != .active) return error.RestoreJobFenced;
        const previous = parsed.value.rewrite_progress;
        if (@backingInt(progress.phase) < @backingInt(previous.phase) or (progress.phase == previous.phase and
            (progress.round < previous.round or (progress.round == previous.round and progress.owner < previous.owner)))) return error.RestoreJobCheckpointOrder;
        return self.updateLocked(alloc, parsed.value, .{ .phase = .running, .rewrite_progress = progress });
    }

    /// Call only after authoritative owner receipt (or native publication)
    /// succeeds. A stale checkpoint may replay work, but can never skip work.
    pub fn recordStagingOwner(self: *Store, alloc: std.mem.Allocator, job_id: u64, attempt_id: u64, phase: u8, owner: u32) ![]u8 {
        if (phase > 6 or owner > 8192) return error.InvalidRestoreProgress;
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(job_id) orelse return error.NotFound;
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.phase != .running or parsed.value.attempt_id != attempt_id or parsed.value.staging_attempt_id == 0 or parsed.value.staging_resolution != .active) return error.RestoreJobFenced;
        if (parsed.value.staging_owner_phase == phase and owner < parsed.value.staging_owner_cursor) return error.RestoreJobCheckpointOrder;
        return self.updateLocked(alloc, parsed.value, .{ .phase = .running, .staging_owner_phase = phase, .staging_owner_cursor = owner });
    }

    /// Preserve the first definitive failure while cleanup remains runnable.
    /// User cancellation remains a separate signal; successful cleanup of an
    /// invalid artifact should report failed, not pretend the user canceled.
    pub fn recordStagingFailure(self: *Store, alloc: std.mem.Allocator, job_id: u64, attempt_id: u64, failure: []const u8) ![]u8 {
        if (failure.len == 0 or failure.len > 128) return error.InvalidRestoreProgress;
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(job_id) orelse return error.NotFound;
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.phase != .running or parsed.value.attempt_id != attempt_id or parsed.value.staging_attempt_id == 0 or parsed.value.staging_resolution != .active) return error.RestoreJobFenced;
        if (parsed.value.staging_failure.len != 0) return alloc.dupe(u8, current);
        return self.updateLocked(alloc, parsed.value, .{ .phase = .running, .staging_failure = failure, .last_error = failure });
    }

    pub fn recordTableDurabilityPending(self: *Store, alloc: std.mem.Allocator, job_id: u64, attempt_id: u64, table_index: u16) ![]u8 {
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(job_id) orelse return error.NotFound;
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.phase != .running or parsed.value.attempt_id != attempt_id) return error.RestoreJobFenced;
        if (parsed.value.active_table_index != table_index) return error.RestoreJobCheckpointOrder;
        if (containsTableIndex(parsed.value.published_table_ranges orelse &.{}, table_index)) return try alloc.dupe(u8, current);
        const current_ranges = parsed.value.durability_pending_table_ranges orelse &.{};
        if (containsTableIndex(current_ranges, table_index)) return try alloc.dupe(u8, current);
        const pending = try appendTableIndexRangeAlloc(alloc, current_ranges, table_index);
        defer alloc.free(pending);
        return try self.updateLocked(alloc, parsed.value, .{
            .phase = .running,
            .clear_active_table_index = true,
            .durability_pending_table_ranges = pending,
        });
    }

    /// Clears an active ordinal only after the restore implementation has
    /// classified the error as pre-publication. Uncertain leadership and
    /// durability outcomes must retain or advance the ordinal instead.
    pub fn recordTableAborted(self: *Store, alloc: std.mem.Allocator, job_id: u64, attempt_id: u64, table_index: u16) ![]u8 {
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(job_id) orelse return error.NotFound;
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.phase != .running or parsed.value.attempt_id != attempt_id) return error.RestoreJobFenced;
        if (parsed.value.active_table_index != table_index) return error.RestoreJobCheckpointOrder;
        return try self.updateLocked(alloc, parsed.value, .{
            .phase = .running,
            .clear_active_table_index = true,
        });
    }

    pub fn recordTablePublished(self: *Store, alloc: std.mem.Allocator, job_id: u64, attempt_id: u64, table_index: u16) ![]u8 {
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(job_id) orelse return error.NotFound;
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.phase != .running or parsed.value.attempt_id != attempt_id) return error.RestoreJobFenced;
        const current_ranges = parsed.value.published_table_ranges orelse &.{};
        if (containsTableIndex(current_ranges, table_index)) return try alloc.dupe(u8, current);
        if (parsed.value.active_table_index != table_index and
            !containsTableIndex(parsed.value.durability_pending_table_ranges orelse &.{}, table_index)) return error.RestoreJobCheckpointOrder;
        const published = try appendTableIndexRangeAlloc(alloc, current_ranges, table_index);
        defer alloc.free(published);
        const pending = try removeTableIndexRangeAlloc(alloc, parsed.value.durability_pending_table_ranges orelse &.{}, table_index);
        defer alloc.free(pending);
        return try self.updateLocked(alloc, parsed.value, .{
            .phase = .running,
            .clear_active_table_index = parsed.value.active_table_index == table_index,
            .durability_pending_table_ranges = pending,
            .published_table_ranges = published,
        });
    }

    pub fn recordTableCompleted(self: *Store, alloc: std.mem.Allocator, job_id: u64, attempt_id: u64, table_index: u16) ![]u8 {
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(job_id) orelse return error.NotFound;
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.phase != .running or parsed.value.attempt_id != attempt_id) return error.RestoreJobFenced;
        if (!containsTableIndex(parsed.value.published_table_ranges orelse &.{}, table_index)) return error.RestoreJobCheckpointOrder;
        const current_ranges = parsed.value.completed_table_ranges orelse &.{};
        if (containsTableIndex(current_ranges, table_index)) return try alloc.dupe(u8, current);
        const completed = try appendTableIndexRangeAlloc(alloc, current_ranges, table_index);
        defer alloc.free(completed);
        return try self.updateLocked(alloc, parsed.value, .{ .phase = .running, .completed_table_ranges = completed });
    }

    pub fn load(self: *Store, alloc: std.mem.Allocator, job_id: u64) !?[]u8 {
        return self.loadAssigned(alloc, job_id, null);
    }

    pub fn loadAssigned(self: *Store, alloc: std.mem.Allocator, job_id: u64, owner: ?WorkToken) !?[]u8 {
        try self.refreshReplicatedJob(alloc, job_id, true);
        return self.loadCachedAssigned(alloc, job_id, owner);
    }

    /// Recover a lost admission response before consulting source eligibility:
    /// an already admitted pin correctly makes a fresh source admission busy.
    pub fn existingRewriteAdmission(self: *Store, alloc: std.mem.Allocator, req: StartRequest) !?[]u8 {
        return self.existingGenerationAdmission(alloc, req);
    }

    pub fn existingGenerationAdmission(self: *Store, alloc: std.mem.Allocator, req: StartRequest) !?[]u8 {
        return self.existingGenerationAdmissionAssigned(alloc, req, null);
    }

    pub fn existingGenerationAdmissionAssigned(self: *Store, alloc: std.mem.Allocator, req: StartRequest, owner: ?WorkToken) !?[]u8 {
        if (!req.source_kind.compoundStaging()) return error.InvalidRestoreJobScope;
        const key = req.idempotency_key orelse return null;
        const id = try jobIdForIdempotency(alloc, req.idempotency_namespace, key);
        const encoded = (try self.loadAssigned(alloc, id, owner)) orelse return null;
        errdefer alloc.free(encoded);
        const parsed = try record_json.parseFromSlice(JobState, alloc, encoded, .{});
        defer parsed.deinit();
        const expected = try requestFingerprintAlloc(alloc, req);
        defer alloc.free(expected);
        if (!std.mem.eql(u8, parsed.value.idempotency_namespace, req.idempotency_namespace) or
            !std.mem.eql(u8, parsed.value.idempotency_key, key) or
            !try matchesFingerprint(alloc, parsed.value, req, expected)) return error.IdempotencyConflict;
        return encoded;
    }

    /// A retry with the same public request keeps the original generation.
    /// Resolve its stored binding before consulting the repository's ref.
    pub fn existingNativeBackupAdmission(self: *Store, alloc: std.mem.Allocator, req: StartRequest, policy_id: [16]u8, owner: ?WorkToken) !?[]u8 {
        if (req.source_kind != .native_encrypted_table or req.native_backup != null) return error.InvalidRestoreJobScope;
        const key = req.idempotency_key orelse return null;
        const id = try jobIdForIdempotency(alloc, req.idempotency_namespace, key);
        const encoded = ((try self.observeRecordAssigned(alloc, id, owner)) orelse return null).record;
        errdefer alloc.free(encoded);
        const parsed = try record_json.parseFromSlice(JobState, alloc, encoded, .{});
        defer parsed.deinit();
        const state = parsed.value;
        const pin = state.native_backup orelse return error.IdempotencyConflict;
        if (!std.mem.eql(u8, &policy_id, &pin.destination_policy_id) or
            !std.mem.eql(u8, state.idempotency_namespace, req.idempotency_namespace) or
            !std.mem.eql(u8, state.idempotency_key, key)) return error.IdempotencyConflict;
        var bound = req;
        bound.native_backup = pin;
        const fingerprint = try requestFingerprintAlloc(alloc, bound);
        defer alloc.free(fingerprint);
        if (!try matchesFingerprint(alloc, state, bound, fingerprint)) return error.IdempotencyConflict;
        return encoded;
    }

    /// A compact snapshot can be authorized outside the job lock. The
    /// subsequent write must match both the observed job and the owner.
    pub const Observation = struct {
        job_id: u64,
        record: []u8,
        revision: RefreshObservation,
        generation: u64,
    };

    pub fn observeRecord(self: *Store, alloc: std.mem.Allocator, job_id: u64) !?Observation {
        return self.observeRecordAssigned(alloc, job_id, null);
    }

    fn observeRecordAssigned(self: *Store, alloc: std.mem.Allocator, job_id: u64, owner: ?WorkToken) !?Observation {
        try self.refreshReplicatedJob(alloc, job_id, false);
        self.lock();
        defer self.mutex.unlock();
        try self.requireOwnerLocked(owner);
        const encoded = self.cachedBytesLocked(job_id) orelse return null;
        return .{
            .job_id = job_id,
            .record = try alloc.dupe(u8, encoded),
            .revision = self.observeRefreshLocked(job_id),
            .generation = self.replicated_leadership_term,
        };
    }

    pub fn loadRecord(self: *Store, alloc: std.mem.Allocator, job_id: u64) !?[]u8 {
        const observed = (try self.observeRecord(alloc, job_id)) orelse return null;
        return observed.record;
    }

    pub fn loadCached(self: *Store, alloc: std.mem.Allocator, job_id: u64) !?[]u8 {
        return self.loadCachedAssigned(alloc, job_id, null);
    }

    fn loadCachedAssigned(self: *Store, alloc: std.mem.Allocator, job_id: u64, owner: ?WorkToken) !?[]u8 {
        const Snapshot = struct { record: []u8, inputs: ?[]u8 };
        const snapshot: Snapshot = capture: {
            self.lock();
            defer self.mutex.unlock();
            try self.requireOwnerLocked(owner);
            const encoded = self.cachedBytesLocked(job_id) orelse return null;
            const record = try alloc.dupe(u8, encoded);
            errdefer alloc.free(record);
            break :capture .{ .record = record, .inputs = if (self.inputs.get(job_id)) |bytes| try alloc.dupe(u8, bytes) else null };
        };
        defer alloc.free(snapshot.record);
        defer if (snapshot.inputs) |bytes| alloc.free(bytes);
        return try immutable_inputs.hydrate(alloc, snapshot.record, snapshot.inputs);
    }

    /// Returns a bounded newest-first scan batch. Authorization and public
    /// filters are applied by the API layer outside the store mutex.
    pub fn listBatch(self: *Store, alloc: std.mem.Allocator, cursor: ?u64, limit: usize) !ListBatch {
        if (limit == 0 or limit > restore_job_scan_page_size) return error.InvalidRestoreJobListLimit;
        self.lock();
        defer self.mutex.unlock();

        var end = self.history.items.len;
        if (cursor) |exclusive_sequence| {
            var low: usize = 0;
            var high = end;
            while (low < high) {
                const middle = low + (high - low) / 2;
                if (self.history.items[middle].enqueue_sequence < exclusive_sequence)
                    low = middle + 1
                else
                    high = middle;
            }
            end = low;
        }

        const count = @min(limit, end);
        const records = try alloc.alloc([]u8, count);
        var initialized: usize = 0;
        errdefer {
            for (records[0..initialized]) |record| alloc.free(record);
            alloc.free(records);
        }
        while (initialized < count) : (initialized += 1) {
            const entry = self.history.items[end - initialized - 1];
            const encoded = self.cachedBytesLocked(entry.job_id) orelse return error.CorruptRestoreJobStore;
            records[initialized] = try alloc.dupe(u8, encoded);
        }
        return .{
            .records = records,
            .next_scan_cursor = if (end > count) self.history.items[end - count].enqueue_sequence else null,
        };
    }

    fn refreshReplicatedJob(self: *Store, alloc: std.mem.Allocator, job_id: u64, include_inputs: bool) !void {
        const replicated = self.replicated orelse return;
        self.lock();
        const observation = self.observeRefreshLocked(job_id);
        self.mutex.unlock();

        const key = try jobKey(alloc, job_id);
        defer alloc.free(key);
        const fresh = try replicated.get(alloc, key);
        defer if (fresh) |value| alloc.free(value);
        var fresh_inputs: ?[]u8 = null;
        defer if (fresh_inputs) |bytes| alloc.free(bytes);
        var input_key: ?[]u8 = null;
        defer if (input_key) |bytes| alloc.free(bytes);
        if (fresh) |value| {
            const Header = struct { cluster_binding_sha256: ?[]const u8 = null };
            var header = record_reader.parseFromSlice(Header, alloc, value, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.CorruptRestoreJobStore,
            };
            defer header.deinit();
            if (include_inputs and header.value.cluster_binding_sha256 != null) {
                self.lock();
                const known_inputs = self.inputs.contains(job_id);
                self.mutex.unlock();
                if (!known_inputs) {
                    input_key = try std.fmt.allocPrint(alloc, "{s}{s}", .{ key, immutable_inputs.suffix });
                    fresh_inputs = (try replicated.get(alloc, input_key.?)) orelse return error.CorruptRestoreJobStore;
                    const full = try immutable_inputs.hydrate(alloc, value, fresh_inputs);
                    alloc.free(full);
                }
            }
        }
        self.lock();
        defer self.mutex.unlock();
        if (!self.refreshObservationMatchesLocked(job_id, observation)) return;
        if (fresh_inputs) |bytes| _ = try self.captureInputRowLocked(input_key.?, bytes);
        if (fresh) |value| {
            var parsed = record_json.parseFromSlice(JobState, alloc, value, .{ .ignore_unknown_fields = true }) catch return error.CorruptRestoreJobStore;
            defer parsed.deinit();
            if (parsed.value.job_id != job_id) return error.CorruptRestoreJobStore;
            try validateProgressState(parsed.value);
            if (isTerminal(parsed.value.phase) and parsed.value.expires_at_ms <= nowMillis()) {
                try self.retireExpiredJobLocked(parsed.value, value);
                return;
            }
            // Keep expiry handling above this fast path. Unchanged polls
            // already have a validated record and its runnable index.
            if (self.cachedBytesLocked(job_id)) |current| {
                if (std.mem.eql(u8, current, value)) return;
            }
            const owned = try self.compactRecordLocked(job_id, value);
            errdefer self.alloc.free(owned);
            const map_key = if (parsed.value.idempotency_explicit)
                try idempotencyMapKeyAlloc(alloc, parsed.value.idempotency_namespace, parsed.value.idempotency_key)
            else
                null;
            defer if (map_key) |value_key| alloc.free(value_key);
            var owned_map_key: ?[]u8 = null;
            errdefer if (owned_map_key) |value_key| self.alloc.free(value_key);
            if (map_key) |value_key| {
                if (self.idempotency.get(value_key)) |mapped_job_id| {
                    if (mapped_job_id != job_id) return error.CorruptRestoreJobStore;
                } else {
                    owned_map_key = try self.alloc.dupe(u8, value_key);
                    try self.idempotency.ensureUnusedCapacity(self.alloc, 1);
                }
            }
            const previous_len = if (self.cachedBytesLocked(job_id)) |previous| previous.len else 0;
            if (previous_len == 0) {
                if (self.jobs.count() >= max_retained_restore_jobs or self.historySequenceExistsLocked(parsed.value.enqueue_sequence))
                    return error.CorruptRestoreJobStore;
                try self.history.ensureUnusedCapacity(self.alloc, 1);
                try self.jobs.ensureUnusedCapacity(self.alloc, 1);
            }
            const next_bytes = std.math.add(usize, self.retained_bytes - previous_len, owned.len) catch return error.RestoreJobCapacityExceeded;
            try self.checkCachedSizeLocked(job_id, previous_len, owned.len);
            if (parsed.value.phase == .queued) try self.pending.ensureUnusedCapacity(self.alloc, 1);
            self.installJobAssumeCapacityLocked(&parsed.value, owned);
            if (self.continuations.get(job_id)) |continuation| {
                if (parsed.value.phase != .running or parsed.value.attempt_id != continuation.attempt_id)
                    _ = self.continuations.remove(job_id);
            }
            self.observeCachedSizeLocked(job_id, previous_len, owned.len);
            if (previous_len == 0) {
                self.history.appendAssumeCapacity(.{ .job_id = job_id, .enqueue_sequence = parsed.value.enqueue_sequence });
                self.sortHistoryLocked();
                self.observeEnqueueSequenceLocked(parsed.value.enqueue_sequence);
            }
            self.retained_bytes = next_bytes;
            self.observeDispatchSequenceLocked(parsed.value.dispatch_sequence);
            if (parsed.value.phase == .queued) try self.insertPendingSortedLocked(.{
                .job_id = job_id,
                .dispatch_sequence = parsed.value.dispatch_sequence,
                .not_before_ms = parsed.value.not_before_ms,
            });
            if (owned_map_key) |value_key| {
                self.idempotency.putAssumeCapacity(value_key, job_id);
                owned_map_key = null;
            }
        } else if (self.cachedBytesLocked(job_id)) |current| {
            var parsed = record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true }) catch return error.CorruptRestoreJobStore;
            defer parsed.deinit();
            try validateProgressState(parsed.value);
            const map_key = if (parsed.value.idempotency_explicit)
                try idempotencyMapKeyAlloc(alloc, parsed.value.idempotency_namespace, parsed.value.idempotency_key)
            else
                null;
            defer if (map_key) |value_key| alloc.free(value_key);
            const removed = self.jobs.fetchRemove(job_id) orelse return error.CorruptRestoreJobStore;
            if (map_key) |value_key| {
                if (self.idempotency.fetchRemove(value_key)) |entry| self.alloc.free(entry.key);
            }
            self.retained_bytes -= removed.value.encoded.len;
            self.observeCachedSizeLocked(job_id, removed.value.encoded.len, 0);
            self.alloc.free(removed.value.encoded);
            self.markStoreMutationLocked();
            self.removeHistoryLocked(job_id);
        }
    }

    const RefreshObservation = struct {
        job_revision: ?u128,
        store_revision: u128,
    };

    fn observeRefreshLocked(self: *Store, job_id: u64) RefreshObservation {
        return .{
            .job_revision = if (self.jobs.getPtr(job_id)) |job| job.revision else null,
            .store_revision = self.next_mutation_revision,
        };
    }

    fn refreshObservationMatchesLocked(self: *Store, job_id: u64, observation: RefreshObservation) bool {
        if (observation.job_revision) |revision| {
            const job = self.jobs.getPtr(job_id) orelse return false;
            return job.revision == revision;
        }
        // A missing job has no per-record revision. Conservatively reject the
        // refresh if anything changed while the replicated read was in flight;
        // this prevents a delayed not-found or old row from resurrecting an ID.
        return self.next_mutation_revision == observation.store_revision and
            !self.jobs.contains(job_id);
    }

    /// Removes up to `limit` runnable IDs from the FIFO queue. Job records stay
    /// durable until their terminal retention expires; only the small runnable
    /// index is consumed here, avoiding a full JSON scan after every job.
    pub fn takePendingIds(self: *Store, alloc: std.mem.Allocator, limit: usize) ![]u64 {
        return self.takePendingIdsExcluding(alloc, limit, &.{});
    }

    /// A worker may durably enqueue its successor before releasing its local
    /// execution slot. Leave those IDs in the FIFO until completion dispatches
    /// again; consuming and subsequently rejecting them loses the only wakeup.
    pub fn takePendingIdsExcluding(self: *Store, alloc: std.mem.Allocator, limit: usize, active: []const u64) ![]u64 {
        self.lock();
        defer self.mutex.unlock();
        const now_ms = nowMillis();
        var ids = std.ArrayListUnmanaged(u64).empty;
        errdefer ids.deinit(alloc);
        const capacity = @min(limit, self.pending.items.len - self.pending_head);
        try ids.ensureTotalCapacity(alloc, capacity);
        const selected = try alloc.alloc(usize, capacity);
        defer alloc.free(selected);
        var index = self.pending_head;
        var first_live: ?usize = null;
        while (ids.items.len < limit and index < self.pending.items.len) {
            const pending = self.pending.items[index];
            const encoded = self.cachedBytesLocked(pending.job_id) orelse {
                index += 1;
                continue;
            };
            var parsed = record_json.parseFromSlice(JobState, alloc, encoded, .{ .ignore_unknown_fields = true }) catch return error.CorruptRestoreJobStore;
            defer parsed.deinit();
            if (!self.pendingMatchesLocked(parsed.value, pending)) {
                index += 1;
                continue;
            }
            if (first_live == null) first_live = index;
            if (pending.not_before_ms > now_ms) break;
            if (std.mem.indexOfScalar(u64, active, pending.job_id) != null) {
                index += 1;
                continue;
            }
            selected[ids.items.len] = index;
            ids.appendAssumeCapacity(pending.job_id);
            index += 1;
        }
        // Do not consume work until all fallible allocation/parsing succeeds.
        // Remove only the bounded selected slots; keep blocked entries ordered.
        const result = try ids.toOwnedSlice(alloc);
        self.pending_head = first_live orelse index;
        var prefix: usize = 0;
        while (prefix < result.len and selected[prefix] == self.pending_head) : (prefix += 1) self.pending_head += 1;
        var remaining = result.len;
        while (remaining != prefix) {
            remaining -= 1;
            _ = self.pending.orderedRemove(selected[remaining]);
        }
        self.compactPendingLocked();
        return result;
    }

    /// Returns the bounded delay until the next durable runnable job. This lets
    /// the API schedule one shared wakeup instead of tying up restore workers
    /// or polling every retained record.
    pub fn nextPendingDelayMs(self: *Store) ?u64 {
        self.lock();
        defer self.mutex.unlock();
        const now_ms = nowMillis();
        var index = self.pending_head;
        while (index < self.pending.items.len) : (index += 1) {
            const pending = self.pending.items[index];
            const encoded = self.cachedBytesLocked(pending.job_id) orelse continue;
            var parsed = record_reader.parseFromSlice(
                JobState,
                self.alloc,
                encoded,
                .{ .ignore_unknown_fields = true },
            ) catch continue;
            defer parsed.deinit();
            if (!self.pendingMatchesLocked(parsed.value, pending)) {
                continue;
            }
            return pending.not_before_ms -| now_ms;
        }
        return null;
    }

    /// Owner/topology progress releases cooperative waits only. Durable failure
    /// backoff and retained history are untouched; this is a queue operation,
    /// not a new scheduling state or a persistence write.
    pub fn wakeCooperativeContinuations(self: *Store) void {
        self.lock();
        defer self.mutex.unlock();
        var changed = false;
        for (self.pending.items[self.pending_head..]) |*pending| {
            const continuation = self.continuations.getPtr(pending.job_id) orelse continue;
            if (pending.dispatch_sequence != continuation.pending.dispatch_sequence) continue;
            if (pending.not_before_ms == 0) continue;
            pending.not_before_ms = 0;
            continuation.pending.not_before_ms = 0;
            changed = true;
        }
        if (changed) stable_sort.sort(PendingJob, self.pending.items[self.pending_head..], {}, pendingJobLessThan);
    }

    pub fn requeuePending(self: *Store, job_id: u64) !void {
        self.lock();
        defer self.mutex.unlock();
        const encoded = self.cachedBytesLocked(job_id) orelse return;
        var parsed = try record_json.parseFromSlice(JobState, self.alloc, encoded, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (self.continuations.get(job_id)) |continuation| {
            if (self.pendingMatchesLocked(parsed.value, continuation.pending)) {
                try self.insertPendingSortedLocked(continuation.pending);
                return;
            }
            _ = self.continuations.remove(job_id);
        }
        if (parsed.value.phase == .queued) try self.insertPendingSortedLocked(.{
            .job_id = job_id,
            .dispatch_sequence = parsed.value.dispatch_sequence,
            .not_before_ms = parsed.value.not_before_ms,
        });
    }

    pub const BeginResult = struct {
        encoded: []u8,
        /// Zero means no running attempt was established (for example, a
        /// cancellation was made terminal while the job was dequeued).
        attempt_id: u64,
    };

    /// Begins queued work or consumes a local cooperative continuation, returning
    /// its ownership token in the same critical
    /// section as the durable transition. `attempt_id_out` is set before the
    /// persistence call so an ambiguous error can reconcile either the original
    /// queued record or that exact proposed attempt. Callers must not derive
    /// ownership by reparsing the encoded record: parsing can itself fail after
    /// persistence.
    pub fn beginAttempt(
        self: *Store,
        alloc: std.mem.Allocator,
        job_id: u64,
        attempt_id_out: *u64,
    ) !?BeginResult {
        attempt_id_out.* = 0;
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(job_id) orelse return null;
        // A resumed running record, unlike a queued predecessor, needs its
        // exact token even if parsing/allocation fails before begin completes.
        // Otherwise dispatcher recovery sees attempt zero and strands it.
        if (self.continuations.get(job_id)) |continuation|
            attempt_id_out.* = continuation.attempt_id;
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (isTerminal(parsed.value.phase)) {
            attempt_id_out.* = 0;
            return .{ .encoded = try alloc.dupe(u8, current), .attempt_id = 0 };
        }
        if (parsed.value.phase == .running) {
            const continuation = self.continuations.get(job_id) orelse return null;
            if (continuation.attempt_id != parsed.value.attempt_id) {
                _ = self.continuations.remove(job_id);
                attempt_id_out.* = 0;
                return null;
            }
            if (parsed.value.cancel_requested and !stagingNeedsExecution(parsed.value)) {
                const encoded = try self.updateLocked(alloc, parsed.value, .{ .phase = .cancelled, .last_error = "cancel_requested" });
                attempt_id_out.* = 0;
                return .{ .encoded = encoded, .attempt_id = 0 };
            }
            // Allocate before consuming the sole permit. A failed dispatch can
            // reinsert it without losing work or inventing another owner.
            const encoded = try alloc.dupe(u8, current);
            _ = self.continuations.remove(job_id);
            attempt_id_out.* = parsed.value.attempt_id;
            return .{ .encoded = encoded, .attempt_id = parsed.value.attempt_id };
        }
        const next_phase: Phase = if (parsed.value.cancel_requested and !stagingNeedsExecution(parsed.value)) .cancelled else .running;
        const attempt_id = parsed.value.attempt_id +| 1;
        if (next_phase == .running) attempt_id_out.* = attempt_id;
        return .{
            .encoded = try self.updateLocked(alloc, parsed.value, .{
                .phase = next_phase,
                .attempt_id = attempt_id,
                .not_before_ms = 0,
                .last_error = if (next_phase == .cancelled) "cancel_requested" else null,
            }),
            .attempt_id = if (next_phase == .running) attempt_id else 0,
        };
    }

    /// Compatibility wrapper for store-level callers that only need the
    /// encoded state. Runtime workers should use `beginAttempt`.
    pub fn begin(self: *Store, alloc: std.mem.Allocator, job_id: u64) !?[]u8 {
        var attempt_id: u64 = 0;
        const result = (try self.beginAttempt(alloc, job_id, &attempt_id)) orelse return null;
        return result.encoded;
    }

    pub const DispatchRecovery = enum {
        /// A queued predecessor or an unconsumed continuation is still
        /// runnable. The current worker retains scheduling ownership and retries
        /// after backoff instead of allocating another durable job.
        retry_queued,
        /// The exact running attempt was durably returned to the shared FIFO.
        requeued,
        /// Cancellation won and the exact attempt was made terminal.
        cancelled,
        /// The durable record no longer belongs to this worker.
        stale,
    };

    /// Restores dispatcher ownership after a retryable worker failure. A queued
    /// predecessor remains owned by the current worker; running records are
    /// fenced exactly, so a stale owner cannot requeue a replacement attempt.
    pub fn recoverDispatchedAttempt(
        self: *Store,
        alloc: std.mem.Allocator,
        job_id: u64,
        attempt_id: u64,
        err_name: []const u8,
    ) !DispatchRecovery {
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(job_id) orelse return .stale;
        var parsed = try record_reader.parseFromSlice(
            JobState,
            alloc,
            current,
            .{ .ignore_unknown_fields = true },
        );
        defer parsed.deinit();
        if (parsed.value.phase == .queued) {
            if (attempt_id != 0 and parsed.value.attempt_id +| 1 != attempt_id)
                return .stale;
            return .retry_queued;
        }
        // Authority capture can fail after dequeue but before beginAttempt
        // exposes the token. A cooperative yield leaves the durable record
        // running. Retry only while the matching local permit still exists.
        // A zero token can never rewrite or take over a running attempt.
        if (attempt_id == 0 and parsed.value.phase == .running) {
            const continuation = self.continuations.get(job_id) orelse return .stale;
            return if (continuation.attempt_id == parsed.value.attempt_id) .retry_queued else .stale;
        }
        if (attempt_id == 0 or
            parsed.value.phase != .running or
            parsed.value.attempt_id != attempt_id)
        {
            return .stale;
        }
        if (parsed.value.cancel_requested and !stagingNeedsExecution(parsed.value)) {
            const cancelled = try self.updateLocked(alloc, parsed.value, .{
                .phase = .cancelled,
                .last_error = "cancel_requested",
            });
            alloc.free(cancelled);
            return .cancelled;
        }

        self.compactPendingFullyLocked();
        try self.pending.ensureUnusedCapacity(self.alloc, 1);
        const dispatch_sequence = try self.allocateDispatchSequenceLocked();
        const not_before_ms = nowMillis() +| restoreRetryDelayMs(job_id, attempt_id);
        const encoded = try self.updateLocked(alloc, parsed.value, .{
            .phase = .queued,
            .dispatch_sequence = dispatch_sequence,
            .not_before_ms = not_before_ms,
            .last_error = err_name,
        });
        defer alloc.free(encoded);
        try self.insertPendingSortedLocked(.{
            .job_id = job_id,
            .dispatch_sequence = dispatch_sequence,
            .not_before_ms = not_before_ms,
        });
        return .requeued;
    }

    pub fn finish(self: *Store, alloc: std.mem.Allocator, expected: JobState, result_json: []const u8) ![]u8 {
        return try self.finishAs(alloc, expected, .succeeded, result_json, null);
    }

    pub fn fail(self: *Store, alloc: std.mem.Allocator, expected: JobState, err_name: []const u8) ![]u8 {
        return try self.finishAs(alloc, expected, .failed, null, err_name);
    }

    pub fn failWithResult(self: *Store, alloc: std.mem.Allocator, expected: JobState, result_json: []const u8, err_name: []const u8) ![]u8 {
        return try self.finishAs(alloc, expected, .failed, result_json, err_name);
    }

    /// Terminalizes only the exact running attempt owned by the caller. A
    /// delayed worker from an older attempt is a no-op after leadership recovery
    /// or another dispatcher has begun a replacement attempt.
    pub fn failRunningAttempt(self: *Store, alloc: std.mem.Allocator, job_id: u64, attempt_id: u64, err_name: []const u8) !bool {
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(job_id) orelse return false;
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (attempt_id == 0 or parsed.value.phase != .running or parsed.value.attempt_id != attempt_id) return false;
        // Once yielded, the dispatcher owns this attempt again. A scheduling
        // failure in the retiring worker must not fail the parked continuation.
        if (self.continuations.get(job_id)) |continuation|
            if (continuation.attempt_id == attempt_id) return false;
        const encoded = try self.updateLocked(alloc, parsed.value, .{ .phase = .failed, .last_error = err_name });
        alloc.free(encoded);
        return true;
    }

    /// Return one exact running attempt to the shared FIFO. Cooperative yield
    /// parks a volatile resume permit without changing the durable running
    /// record; a retryable failure durably queues a new attempt. Checkpoints remain intact,
    /// so the next attempt resumes rather than replaying completed tables.
    /// Capacity is reserved before persistence: once the durable phase becomes
    /// queued, its in-memory runnable index cannot be lost to allocation
    /// failure. A concurrent cancellation is made terminal instead.
    pub fn retryRunning(
        self: *Store,
        alloc: std.mem.Allocator,
        expected: JobState,
        err_name: []const u8,
        retry_delay_ns: u64,
    ) ![]u8 {
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(expected.job_id) orelse
            return error.NotFound;
        var parsed = try record_reader.parseFromSlice(
            JobState,
            alloc,
            current,
            .{ .ignore_unknown_fields = true },
        );
        defer parsed.deinit();
        if (parsed.value.attempt_id != expected.attempt_id or
            parsed.value.phase != .running)
        {
            return try alloc.dupe(u8, current);
        }
        if (parsed.value.cancel_requested and !stagingNeedsExecution(parsed.value)) {
            return try self.updateLocked(alloc, parsed.value, .{
                .phase = .cancelled,
                .last_error = "cancel_requested",
            });
        }

        const key_wait = std.mem.eql(u8, err_name, "NativeBackupRestoreKeyringUnavailable");
        if (std.mem.eql(u8, err_name, "RestoreStagingYield") or std.mem.eql(u8, err_name, "RestoreStagingWait") or key_wait) {
            // Cooperative pages and readiness waits reuse the current attempt.
            // Persist the key wait once so an operator can see what to supply.
            self.compactPendingFullyLocked();
            try self.pending.ensureUnusedCapacity(self.alloc, 1);
            try self.continuations.ensureUnusedCapacity(self.alloc, 1);
            const pending: PendingJob = .{
                .job_id = parsed.value.job_id,
                .dispatch_sequence = try self.allocateDispatchSequenceLocked(),
                .not_before_ms = nowMillis() +| (std.math.divCeil(u64, retry_delay_ns, std.time.ns_per_ms) catch std.math.maxInt(u64)),
            };
            const encoded = if (key_wait and !std.mem.eql(u8, parsed.value.last_error orelse "", err_name))
                try self.updateLocked(alloc, parsed.value, .{ .phase = .running, .last_error = err_name })
            else
                try alloc.dupe(u8, current);
            errdefer alloc.free(encoded);
            self.continuations.putAssumeCapacity(parsed.value.job_id, .{ .attempt_id = parsed.value.attempt_id, .pending = pending });
            try self.insertPendingSortedLocked(pending);
            return encoded;
        }

        self.compactPendingFullyLocked();
        try self.pending.ensureUnusedCapacity(self.alloc, 1);
        const dispatch_sequence = try self.allocateDispatchSequenceLocked();
        const delay_ms = std.math.divCeil(
            u64,
            retry_delay_ns,
            std.time.ns_per_ms,
        ) catch std.math.maxInt(u64);
        const not_before_ms = nowMillis() +| delay_ms;
        const encoded = try self.updateLocked(alloc, parsed.value, .{
            .phase = .queued,
            .dispatch_sequence = dispatch_sequence,
            .not_before_ms = not_before_ms,
            .last_error = err_name,
        });
        errdefer alloc.free(encoded);
        try self.insertPendingSortedLocked(.{
            .job_id = parsed.value.job_id,
            .dispatch_sequence = dispatch_sequence,
            .not_before_ms = not_before_ms,
        });
        return encoded;
    }

    fn finishAs(self: *Store, alloc: std.mem.Allocator, expected: JobState, phase: Phase, result_json: ?[]const u8, last_error: ?[]const u8) ![]u8 {
        self.lock();
        defer self.mutex.unlock();
        const current = self.cachedBytesLocked(expected.job_id) orelse return error.NotFound;
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.attempt_id != expected.attempt_id or parsed.value.phase != .running) return try alloc.dupe(u8, current);
        // Cancellation is cooperative and may race the final irreversible
        // restore boundary. Once the worker reports successful completion, the
        // restored data is authoritative: retain cancel_requested for audit,
        // but never claim that successfully published data was cancelled.
        const cancellation_wins = parsed.value.cancel_requested and phase != .succeeded;
        return try self.updateLocked(alloc, parsed.value, .{
            .phase = if (cancellation_wins) .cancelled else phase,
            .result_json = result_json,
            .last_error = if (cancellation_wins) "cancel_requested" else last_error,
        });
    }

    pub fn cancel(self: *Store, alloc: std.mem.Allocator, job_id: u64) !?[]u8 {
        return self.cancelControlled(alloc, job_id, .{});
    }

    pub fn cancelControlled(self: *Store, alloc: std.mem.Allocator, job_id: u64, control: Control) !?[]u8 {
        try control.request.ensureActive();
        try self.refreshReplicatedJob(alloc, job_id, false);
        self.lock();
        defer self.mutex.unlock();
        try self.requireOwnerLocked(control.owner);
        try control.checkLocked();
        const current = self.cachedBytesLocked(job_id) orelse return null;
        if (control.submitted) |submitted| submitted.* = true;
        return try self.cancelLocked(alloc, current);
    }

    pub fn cancelObserved(self: *Store, alloc: std.mem.Allocator, observed: Observation) ![]u8 {
        self.lock();
        defer self.mutex.unlock();
        if (self.replicated_leadership_term != observed.generation or
            !self.refreshObservationMatchesLocked(observed.job_id, observed.revision))
            return error.RestoreJobObservationChanged;
        const current = self.cachedBytesLocked(observed.job_id) orelse return error.RestoreJobObservationChanged;
        if (!std.mem.eql(u8, current, observed.record)) return error.RestoreJobObservationChanged;
        return self.cancelLocked(alloc, current);
    }

    fn cancelLocked(self: *Store, alloc: std.mem.Allocator, current: []const u8) ![]u8 {
        var parsed = try record_json.parseFromSlice(JobState, alloc, current, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (isTerminal(parsed.value.phase) or parsed.value.cancel_requested) return try alloc.dupe(u8, current);
        return try self.updateLocked(alloc, parsed.value, .{
            .phase = if (parsed.value.phase == .running or stagingNeedsExecution(parsed.value)) parsed.value.phase else .cancelled,
            .cancel_requested = true,
            .last_error = "cancel_requested",
        });
    }

    pub fn attemptState(self: *Store, _: std.mem.Allocator, job_id: u64, attempt_id: u64) !AttemptState {
        self.lock();
        defer self.mutex.unlock();
        const current = self.jobs.getPtr(job_id) orelse return .fenced;
        if (current.attempt_id != attempt_id or current.phase != .running) return .fenced;
        return if (current.cancel_requested) .cancelled else .active;
    }

    const Update = struct {
        phase: Phase,
        attempt_id: ?u64 = null,
        staging_attempt_id: ?u64 = null,
        staging_resolution: ?StagingResolution = null,
        staging_validation_phase: ?u8 = null,
        staging_validation_owner: ?u32 = null,
        staging_owner_phase: ?u8 = null,
        staging_owner_cursor: ?u32 = null,
        rewrite_progress: ?RewriteProgress = null,
        staging_failure: ?[]const u8 = null,
        dispatch_sequence: ?u64 = null,
        not_before_ms: ?u64 = null,
        cancel_requested: ?bool = null,
        result_json: ?[]const u8 = null,
        last_error: ?[]const u8 = null,
        active_table_index: ?u16 = null,
        clear_active_table_index: bool = false,
        durability_pending_table_ranges: ?[]const TableIndexRange = null,
        published_table_ranges: ?[]const TableIndexRange = null,
        completed_table_ranges: ?[]const TableIndexRange = null,
    };

    fn updateLocked(self: *Store, alloc: std.mem.Allocator, current: JobState, update: Update) ![]u8 {
        if (isTerminal(update.phase) and stagingNeedsResolution(current) and
            (update.staging_resolution orelse current.staging_resolution) == .active)
            return error.RestoreStagingResolutionPending;
        if ((update.phase == .failed or update.phase == .cancelled) and current.staging_attempt_id != 0 and
            (update.staging_resolution orelse current.staging_resolution) == .published)
            return error.RestoreStagingResolutionPending;
        const next: JobState = .{
            .format_version = current.format_version,
            .job_id = current.job_id,
            .enqueue_sequence = current.enqueue_sequence,
            .dispatch_sequence = update.dispatch_sequence orelse current.dispatch_sequence,
            .not_before_ms = update.not_before_ms orelse
                if (update.phase == .queued) current.not_before_ms else 0,
            .attempt_id = update.attempt_id orelse current.attempt_id,
            .staging_attempt_id = update.staging_attempt_id orelse current.staging_attempt_id,
            .staging_resolution = update.staging_resolution orelse current.staging_resolution,
            .staging_validation_phase = update.staging_validation_phase orelse current.staging_validation_phase,
            .staging_validation_owner = update.staging_validation_owner orelse current.staging_validation_owner,
            .staging_owner_phase = update.staging_owner_phase orelse current.staging_owner_phase,
            .staging_owner_cursor = update.staging_owner_cursor orelse current.staging_owner_cursor,
            .rewrite_progress = update.rewrite_progress orelse current.rewrite_progress,
            .staging_failure = update.staging_failure orelse current.staging_failure,
            .scope = current.scope,
            .source_kind = current.source_kind,
            .table_name = current.table_name,
            .backup_id = current.backup_id,
            .location = current.location,
            .connection = current.connection,
            .restore_mode = current.restore_mode,
            .table_names = current.table_names,
            .routine_mappings = current.routine_mappings,
            .routine_actor = current.routine_actor,
            .cluster_binding = current.cluster_binding,
            .cluster_binding_sha256 = current.cluster_binding_sha256,
            .table_manifest_sha256 = current.table_manifest_sha256,
            .native_backup = current.native_backup,
            .active_table_index = if (update.clear_active_table_index) null else update.active_table_index orelse current.active_table_index,
            .durability_pending_table_ranges = update.durability_pending_table_ranges orelse current.durability_pending_table_ranges,
            .published_table_ranges = update.published_table_ranges orelse current.published_table_ranges,
            .completed_table_ranges = update.completed_table_ranges orelse current.completed_table_ranges,
            .phase = update.phase,
            .cancel_requested = update.cancel_requested orelse current.cancel_requested,
            .idempotency_namespace = current.idempotency_namespace,
            .idempotency_key = current.idempotency_key,
            .idempotency_explicit = current.idempotency_explicit,
            .request_fingerprint = current.request_fingerprint,
            .destination_authorization_fingerprint = current.destination_authorization_fingerprint,
            .destination_authorization_principal = current.destination_authorization_principal,
            .result_json = update.result_json orelse current.result_json,
            // Cleanup/retry wrappers must not replace an already durable
            // staging cause by a generic transport/integrity failure. Read
            // current state here, not the worker's potentially older snapshot.
            .last_error = if (update.phase == .succeeded) null else if (update.phase == .failed and (update.staging_failure orelse current.staging_failure).len != 0) (update.staging_failure orelse current.staging_failure) else update.last_error orelse current.last_error,
            .created_at_ms = current.created_at_ms,
            .updated_at_ms = nowMillis(),
            .expires_at_ms = if (isTerminal(update.phase) and !isTerminal(current.phase))
                nowMillis() +| restore_job_retention_ms
            else
                current.expires_at_ms,
        };
        try validateProgressState(next);
        const encoded = try encode(alloc, next);
        errdefer alloc.free(encoded);
        const record_limit = if (next.format_version == restore_job_format_version) max_legacy_restore_job_record_bytes else 256 * 1024;
        if (encoded.len > record_limit) return error.RestoreJobRecordTooLarge;
        try self.storeLocked(&next, encoded);
        if (next.phase != .running or next.attempt_id != current.attempt_id)
            _ = self.continuations.remove(current.job_id);
        return encoded;
    }

    fn pendingMatchesLocked(self: *Store, state: JobState, pending: PendingJob) bool {
        if (state.phase == .queued) return state.dispatch_sequence == pending.dispatch_sequence and state.not_before_ms == pending.not_before_ms;
        if (state.phase != .running) return false;
        const continuation = self.continuations.get(state.job_id) orelse return false;
        return continuation.attempt_id == state.attempt_id and std.meta.eql(continuation.pending, pending);
    }

    fn storeLocked(self: *Store, state: *const JobState, encoded: []const u8) !void {
        return self.storeOrCacheLocked(state, encoded, true);
    }

    fn storeOrCacheLocked(self: *Store, state: *const JobState, encoded: []const u8, persist: bool) !void {
        const job_id = state.job_id;
        const previous_len = if (self.cachedBytesLocked(job_id)) |previous| previous.len else 0;
        const had_inputs = self.inputs.contains(job_id);
        const owned = try self.compactRecordLocked(job_id, encoded);
        errdefer if (!had_inputs) {
            if (self.inputs.fetchRemove(job_id)) |inserted| {
                self.observeInputSizeLocked(job_id, inserted.value.len, 0);
                self.input_bytes -= inserted.value.len;
                self.alloc.free(inserted.value);
            }
        };
        const next_bytes = std.math.add(usize, self.retained_bytes - previous_len, owned.len) catch {
            self.alloc.free(owned);
            return error.RestoreJobCapacityExceeded;
        };
        errdefer self.alloc.free(owned);
        try self.checkCachedSizeLocked(job_id, previous_len, owned.len);
        if (previous_len == 0) try self.jobs.ensureUnusedCapacity(self.alloc, 1);
        const key = try jobKey(self.alloc, job_id);
        defer self.alloc.free(key);
        if (persist) {
            try self.reservePersistenceLocked(job_id, owned.len + self.inputSizeLocked(job_id));
            self.fencePersistenceLocked(job_id);
            try self.persistPreparedPutLocked(key, encoded, if (previous_len == 0) self.inputs.get(job_id) else null);
        }
        // A successful write/conditional-create receipt orders every earlier
        // proposal for this key. A point read alone cannot release this debt.
        self.releaseReservationLocked(job_id);
        self.installJobAssumeCapacityLocked(state, owned);
        self.retained_bytes = next_bytes;
    }

    /// Keep the cache and key reservation intact unless durable deletion is
    /// confirmed. The store mutex orders same-leader re-admission; replicated
    /// deletion fences other leaders with replicated_leadership_term.
    fn retireExpiredJobLocked(self: *Store, state: JobState, encoded: []const u8) !void {
        std.debug.assert(isTerminal(state.phase));
        const job_id = state.job_id;
        const key = try jobKey(self.alloc, job_id);
        defer self.alloc.free(key);
        const map_key = if (state.idempotency_explicit)
            try idempotencyMapKeyAlloc(self.alloc, state.idempotency_namespace, state.idempotency_key)
        else
            null;
        defer if (map_key) |value| self.alloc.free(value);
        self.fencePersistenceLocked(job_id);
        if (self.replicated) |replicated| {
            var digest: [32]u8 = undefined;
            const compact = try immutable_inputs.split(self.alloc, encoded);
            defer compact.deinit(self.alloc);
            std.crypto.hash.sha2.Sha256.hash(compact.record, &digest, .{});
            if (!try replicated.deleteMatching(key, &digest, self.replicated_leadership_term))
                return error.RestoreJobFenced;
        } else try self.persistDeleteLocked(key);
        self.releaseReservationLocked(job_id);
        // No fallible work after the durable boundary.
        if (self.jobs.fetchRemove(job_id)) |removed| {
            self.retained_bytes -= removed.value.encoded.len;
            self.alloc.free(removed.value.encoded);
            self.markStoreMutationLocked();
        }
        self.removeHistoryLocked(job_id);
        if (map_key) |value| {
            if (self.idempotency.fetchRemove(value)) |removed| self.alloc.free(removed.key);
        }
    }

    fn pruneExpiredLocked(self: *Store, now_ms: u64, limit: usize) !bool {
        var expired = std.ArrayListUnmanaged(u64).empty;
        defer expired.deinit(self.alloc);
        var more_expired = false;
        var it = self.jobs.iterator();
        while (it.next()) |entry| {
            var parsed = record_json.parseFromSlice(JobState, self.alloc, entry.value_ptr.encoded, .{ .ignore_unknown_fields = true }) catch return error.CorruptRestoreJobStore;
            defer parsed.deinit();
            if (isTerminal(parsed.value.phase) and parsed.value.expires_at_ms <= now_ms) {
                if (expired.items.len < limit) {
                    try expired.append(self.alloc, entry.key_ptr.*);
                } else {
                    more_expired = true;
                }
            }
        }
        const keys = try self.alloc.alloc([]u8, expired.items.len);
        var keys_initialized: usize = 0;
        defer {
            for (keys[0..keys_initialized]) |key| self.alloc.free(key);
            self.alloc.free(keys);
        }
        for (expired.items, 0..) |job_id, i| {
            keys[i] = try jobKey(self.alloc, job_id);
            keys_initialized += 1;
        }
        if (keys.len > 0) {
            for (expired.items) |job_id| self.fencePersistenceLocked(job_id);
            try self.persistDeleteManyLocked(keys);
        }
        for (expired.items) |job_id| {
            self.releaseReservationLocked(job_id);
            const current = self.cachedBytesLocked(job_id) orelse continue;
            var parsed = record_json.parseFromSlice(JobState, self.alloc, current, .{ .ignore_unknown_fields = true }) catch return error.CorruptRestoreJobStore;
            defer parsed.deinit();
            const map_key = if (parsed.value.idempotency_explicit)
                try idempotencyMapKeyAlloc(self.alloc, parsed.value.idempotency_namespace, parsed.value.idempotency_key)
            else
                null;
            defer if (map_key) |value_key| self.alloc.free(value_key);
            const removed = self.jobs.fetchRemove(job_id) orelse return error.CorruptRestoreJobStore;
            if (map_key) |value_key| {
                if (self.idempotency.fetchRemove(value_key)) |key_entry| self.alloc.free(key_entry.key);
            }
            self.retained_bytes -= removed.value.encoded.len;
            self.alloc.free(removed.value.encoded);
            self.markStoreMutationLocked();
            self.removeHistoryLocked(job_id);
        }
        return more_expired;
    }

    fn validateRowKeyLocked(self: *Store, key: []const u8, job_id: u64) !void {
        if (job_id == 0 or self.jobs.contains(job_id)) return error.CorruptRestoreJobStore;
        const expected = try jobKey(self.alloc, job_id);
        defer self.alloc.free(expected);
        if (!std.mem.eql(u8, key, expected)) return error.CorruptRestoreJobStore;
    }

    fn sortPendingLocked(self: *Store) void {
        stable_sort.sort(PendingJob, self.pending.items, {}, pendingJobLessThan);
    }

    fn sortHistoryLocked(self: *Store) void {
        stable_sort.sort(HistoryJob, self.history.items, {}, historyJobLessThan);
    }

    fn validateHistoryLocked(self: *Store) !void {
        for (self.history.items, 0..) |entry, index| {
            if (entry.enqueue_sequence == 0 or (index > 0 and self.history.items[index - 1].enqueue_sequence == entry.enqueue_sequence))
                return error.CorruptRestoreJobStore;
        }
    }

    fn historySequenceExistsLocked(self: *Store, sequence: u64) bool {
        var low: usize = 0;
        var high = self.history.items.len;
        while (low < high) {
            const middle = low + (high - low) / 2;
            const candidate = self.history.items[middle].enqueue_sequence;
            if (candidate < sequence) {
                low = middle + 1;
            } else if (candidate > sequence) {
                high = middle;
            } else {
                return true;
            }
        }
        return false;
    }

    fn insertPendingSortedLocked(self: *Store, pending: PendingJob) !void {
        self.compactPendingFullyLocked();
        for (self.pending.items, 0..) |existing, existing_index| {
            if (existing.job_id != pending.job_id) continue;
            _ = self.pending.orderedRemove(existing_index);
            break;
        }
        var index: usize = 0;
        while (index < self.pending.items.len and pendingJobLessThan({}, self.pending.items[index], pending)) : (index += 1) {}
        try self.pending.insert(self.alloc, index, pending);
    }

    fn removeHistoryLocked(self: *Store, job_id: u64) void {
        if (self.inputs.fetchRemove(job_id)) |previous| {
            // A missing point read cannot discharge an uncertain proposal.
            // Transfer removed cached input bytes back to that reservation.
            self.observeInputSizeLocked(job_id, previous.value.len, 0);
            self.input_bytes -= previous.value.len;
            self.alloc.free(previous.value);
        }
        _ = self.continuations.remove(job_id);
        for (self.history.items, 0..) |entry, index| {
            if (entry.job_id != job_id) continue;
            _ = self.history.orderedRemove(index);
            return;
        }
    }

    fn pendingJobLessThan(_: void, a: PendingJob, b: PendingJob) bool {
        if (a.not_before_ms != b.not_before_ms) return a.not_before_ms < b.not_before_ms;
        if (a.dispatch_sequence != b.dispatch_sequence)
            return a.dispatch_sequence < b.dispatch_sequence;
        return a.job_id < b.job_id;
    }

    fn historyJobLessThan(_: void, a: HistoryJob, b: HistoryJob) bool {
        if (a.enqueue_sequence != b.enqueue_sequence)
            return a.enqueue_sequence < b.enqueue_sequence;
        return a.job_id < b.job_id;
    }

    fn observeEnqueueSequenceLocked(self: *Store, sequence: u64) void {
        if (sequence >= self.next_enqueue_sequence) self.next_enqueue_sequence = sequence +| 1;
    }

    fn observeDispatchSequenceLocked(self: *Store, sequence: u64) void {
        if (sequence >= self.next_dispatch_sequence)
            self.next_dispatch_sequence = sequence +| 1;
    }

    fn allocateDispatchSequenceLocked(self: *Store) !u64 {
        const sequence = self.next_dispatch_sequence;
        if (sequence == 0 or sequence == std.math.maxInt(u64))
            return error.RestoreJobCapacityExceeded;
        self.next_dispatch_sequence = sequence + 1;
        return sequence;
    }

    fn fencePersistenceLocked(self: *Store, job_id: u64) void {
        // Fence an in-flight refresh even if this write fails. Only an
        // acknowledged replacement may change the current attempt.
        if (self.jobs.getPtr(job_id)) |job| job.revision = self.next_mutation_revision;
        self.markStoreMutationLocked();
    }

    fn reservePersistenceLocked(self: *Store, job_id: u64, size: usize) !void {
        const cached_record_size = if (self.cachedBytesLocked(job_id)) |value| value.len else 0;
        const cached_size = cached_record_size + self.inputSizeLocked(job_id);
        const previous = self.unconfirmed_sizes.get(job_id);
        const reserved = @max(previous orelse 0, size);
        const old_excess = (previous orelse 0) -| cached_size;
        const new_excess = reserved -| cached_size;
        if (cached_record_size == 0 and previous == null and
            self.jobs.count() + self.unconfirmed_new_jobs + self.preparation_count >= max_retained_restore_jobs)
            return error.RestoreJobCapacityExceeded;
        const total = std.math.add(usize, self.retained_bytes + self.input_bytes + self.preparation_bytes, self.unconfirmed_bytes) catch return error.RestoreJobCapacityExceeded;
        if (total > max_retained_restore_job_bytes or new_excess - old_excess > max_retained_restore_job_bytes - total)
            return error.RestoreJobCapacityExceeded;
        try self.unconfirmed_sizes.put(self.alloc, job_id, reserved);
        self.unconfirmed_bytes += new_excess - old_excess;
        if (cached_record_size == 0 and previous == null) self.unconfirmed_new_jobs += 1;
    }

    fn releaseReservationLocked(self: *Store, job_id: u64) void {
        const reservation = self.unconfirmed_sizes.fetchRemove(job_id) orelse return;
        const cached_record_size = if (self.cachedBytesLocked(job_id)) |value| value.len else 0;
        const cached_size = cached_record_size + self.inputSizeLocked(job_id);
        self.unconfirmed_bytes -= reservation.value -| cached_size;
        if (cached_record_size == 0) self.unconfirmed_new_jobs -= 1;
    }

    fn checkCachedSizeLocked(self: *Store, job_id: u64, previous: usize, next: usize) !void {
        if (previous == 0 and !self.unconfirmed_sizes.contains(job_id) and
            self.jobs.count() + self.unconfirmed_new_jobs + self.preparation_count >= max_retained_restore_jobs)
            return error.RestoreJobCapacityExceeded;
        const reserved = self.unconfirmed_sizes.get(job_id) orelse 0;
        const accounted = self.retained_bytes + self.unconfirmed_bytes + self.input_bytes + self.preparation_bytes;
        const inputs = self.inputSizeLocked(job_id);
        const old_charge = @max(previous + inputs, reserved);
        const next_charge = @max(next + inputs, reserved);
        if (next_charge > old_charge and next_charge - old_charge > max_retained_restore_job_bytes -| accounted)
            return error.RestoreJobCapacityExceeded;
    }

    fn observeCachedSizeLocked(self: *Store, job_id: u64, previous: usize, next: usize) void {
        const reserved = self.unconfirmed_sizes.get(job_id) orelse return;
        const inputs = self.inputSizeLocked(job_id);
        self.unconfirmed_bytes -= reserved -| (previous + inputs);
        self.unconfirmed_bytes += reserved -| (next + inputs);
        if (previous == 0 and next != 0) self.unconfirmed_new_jobs -= 1;
        if (previous != 0 and next == 0) self.unconfirmed_new_jobs += 1;
    }

    fn cachedBytesLocked(self: *Store, job_id: u64) ?[]const u8 {
        const job = self.jobs.getPtr(job_id) orelse return null;
        return job.encoded;
    }

    // The projection comes from the JobState that produced or validated
    // these bytes. No allocation or parsing after a successful durable write.
    fn installJobAssumeCapacityLocked(self: *Store, state: *const JobState, owned: []u8) void {
        if (self.jobs.fetchPutAssumeCapacity(state.job_id, .{
            .encoded = owned,
            .revision = self.next_mutation_revision,
            .attempt_id = state.attempt_id,
            .phase = state.phase,
            .cancel_requested = state.cancel_requested,
        })) |previous| self.alloc.free(previous.value.encoded);
        self.markStoreMutationLocked();
    }

    fn attachCachedJobLocked(self: *Store, state: *const JobState, owned: []u8) !void {
        errdefer self.alloc.free(owned);
        const next_bytes = std.math.add(usize, self.retained_bytes, owned.len) catch return error.RestoreJobCapacityExceeded;
        if (next_bytes > max_retained_restore_job_bytes) return error.RestoreJobCapacityExceeded;
        try self.jobs.ensureUnusedCapacity(self.alloc, 1);
        self.installJobAssumeCapacityLocked(state, owned);
        self.retained_bytes = next_bytes;
    }

    fn markStoreMutationLocked(self: *Store) void {
        self.next_mutation_revision +%= 1;
    }

    fn compactPendingLocked(self: *Store) void {
        if (self.pending_head == 0) return;
        if (self.pending_head < 1024 and self.pending_head * 2 < self.pending.items.len) return;
        const remaining = self.pending.items.len - self.pending_head;
        std.mem.copyForwards(PendingJob, self.pending.items[0..remaining], self.pending.items[self.pending_head..]);
        self.pending.items.len = remaining;
        self.pending_head = 0;
    }

    fn compactPendingFullyLocked(self: *Store) void {
        if (self.pending_head == 0) return;
        const remaining = self.pending.items.len - self.pending_head;
        std.mem.copyForwards(PendingJob, self.pending.items[0..remaining], self.pending.items[self.pending_head..]);
        self.pending.items.len = remaining;
        self.pending_head = 0;
    }

    fn validateInputsLocked(self: *Store) !void {
        var orphaned: std.ArrayListUnmanaged(u64) = .empty;
        defer orphaned.deinit(self.alloc);
        var input_ids = self.inputs.keyIterator();
        while (input_ids.next()) |id| {
            if (!self.jobs.contains(id.*)) try orphaned.append(self.alloc, id.*);
        }
        for (orphaned.items) |id| {
            const removed = self.inputs.fetchRemove(id).?;
            self.input_bytes -= removed.value.len;
            self.alloc.free(removed.value);
        }
        var jobs = self.jobs.iterator();
        while (jobs.next()) |entry| {
            const full = try immutable_inputs.hydrate(self.alloc, entry.value_ptr.encoded, self.inputs.get(entry.key_ptr.*));
            self.alloc.free(full);
        }
    }

    fn cacheAdmissionInputsLocked(self: *Store, alloc: std.mem.Allocator, job_id: u64, expected: ?[]const u8, prepared: ?*const immutable_inputs.Prepared) !void {
        if (expected) |hash| {
            if (!self.inputs.contains(job_id)) {
                const key = try std.fmt.allocPrint(alloc, "{s}{x:0>16}{s}", .{ key_prefix, job_id, immutable_inputs.suffix });
                defer alloc.free(key);
                if (prepared != null and std.mem.eql(u8, hash, &prepared.?.hash)) {
                    _ = try self.captureInputRowLocked(key, prepared.?.bytes);
                } else {
                    const saved = (try (self.replicated orelse return error.CorruptRestoreJobStore).get(alloc, key)) orelse return error.CorruptRestoreJobStore;
                    defer alloc.free(saved);
                    _ = try self.captureInputRowLocked(key, saved);
                }
            }
        }
    }

    fn discardInputLocked(self: *Store, job_id: u64) void {
        if (self.inputs.fetchRemove(job_id)) |removed| {
            self.observeInputSizeLocked(job_id, removed.value.len, 0);
            self.input_bytes -= removed.value.len;
            self.alloc.free(removed.value);
        }
    }

    fn inputSizeLocked(self: *Store, job_id: u64) usize {
        return if (self.inputs.get(job_id)) |bytes| bytes.len else 0;
    }

    fn checkInputSizeLocked(self: *Store, job_id: u64, previous: usize, next: usize) !void {
        const record = if (self.cachedBytesLocked(job_id)) |bytes| bytes.len else 0;
        const reserved = self.unconfirmed_sizes.get(job_id) orelse 0;
        const old_charge = @max(record + previous, reserved);
        const new_charge = @max(record + next, reserved);
        const total = self.retained_bytes + self.input_bytes + self.unconfirmed_bytes + self.preparation_bytes;
        if (new_charge > old_charge and new_charge - old_charge > max_retained_restore_job_bytes -| total)
            return error.RestoreJobCapacityExceeded;
    }

    fn observeInputSizeLocked(self: *Store, job_id: u64, previous: usize, next: usize) void {
        const reserved = self.unconfirmed_sizes.get(job_id) orelse return;
        const record = if (self.cachedBytesLocked(job_id)) |bytes| bytes.len else 0;
        self.unconfirmed_bytes -= reserved -| (record + previous);
        self.unconfirmed_bytes += reserved -| (record + next);
    }

    fn compactRecordLocked(self: *Store, job_id: u64, encoded: []const u8) ![]u8 {
        const parts = try immutable_inputs.split(self.alloc, encoded);
        errdefer parts.deinit(self.alloc);
        if (parts.inputs) |bytes| {
            if (self.inputs.get(job_id)) |previous| {
                if (!std.mem.eql(u8, previous, bytes)) return error.CorruptRestoreJobStore;
                self.alloc.free(bytes);
            } else {
                try self.checkInputSizeLocked(job_id, 0, bytes.len);
                try self.inputs.put(self.alloc, job_id, bytes);
                self.observeInputSizeLocked(job_id, 0, bytes.len);
                self.input_bytes += bytes.len;
            }
        }
        return parts.record;
    }

    fn captureInputRowLocked(self: *Store, key: []const u8, bytes: []const u8) !bool {
        if (!std.mem.endsWith(u8, key, immutable_inputs.suffix)) return false;
        if (key.len != key_prefix.len + 16 + immutable_inputs.suffix.len or bytes.len > immutable_inputs.max_bytes)
            return error.CorruptRestoreJobStore;
        const job_id = try std.fmt.parseInt(u64, key[key_prefix.len..][0..16], 16);
        const previous_bytes = if (self.inputs.get(job_id)) |previous| previous.len else 0;
        try self.checkInputSizeLocked(job_id, previous_bytes, bytes.len);
        const owned = try self.alloc.dupe(u8, bytes);
        errdefer self.alloc.free(owned);
        if (try self.inputs.fetchPut(self.alloc, job_id, owned)) |previous| self.alloc.free(previous.value);
        self.observeInputSizeLocked(job_id, previous_bytes, bytes.len);
        self.input_bytes = self.input_bytes - previous_bytes + bytes.len;
        return true;
    }

    fn persistPutLocked(self: *Store, key: []const u8, value: []const u8) !void {
        return self.persistPreparedPutLocked(key, value, null);
    }

    fn persistPreparedPutLocked(self: *Store, key: []const u8, value: []const u8, initial_inputs: ?[]const u8) !void {
        const parts = try immutable_inputs.split(self.alloc, value);
        defer parts.deinit(self.alloc);
        const input_key = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{ key, immutable_inputs.suffix });
        defer self.alloc.free(input_key);
        if (self.opened) |opened| {
            var txn = try opened.docstore.beginWriteBatch();
            errdefer txn.abort();
            if (parts.inputs orelse initial_inputs) |bytes| try txn.put(input_key, bytes);
            try txn.put(key, parts.record);
            return txn.commit();
        }
        if (self.runtime) |runtime| {
            var txn = try runtime.beginWrite();
            errdefer txn.abort();
            if (parts.inputs orelse initial_inputs) |bytes| try txn.put(input_key, bytes);
            try txn.put(key, parts.record);
            return txn.commit();
        }
        if (self.replicated) |replicated|
            return replicated.put(key, parts.record, self.replicated_leadership_term);
        return error.RestoreJobPersistenceUnavailable;
    }

    fn persistDeleteLocked(self: *Store, key: []const u8) !void {
        const keys = [_][]const u8{key};
        return self.persistDeleteManyLocked(&keys);
    }

    fn persistDeleteManyLocked(self: *Store, keys: []const []const u8) !void {
        if (keys.len == 0) return;
        if (self.opened) |opened| {
            var batch = try opened.docstore.beginWriteBatch();
            errdefer batch.abort();
            for (keys) |key| {
                const input_key = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{ key, immutable_inputs.suffix });
                defer self.alloc.free(input_key);
                batch.delete(input_key) catch |err| switch (err) {
                    error.NotFound => {},
                    else => return err,
                };
                batch.delete(key) catch |err| switch (err) {
                    error.NotFound => {},
                    else => return err,
                };
            }
            return batch.commit();
        }
        if (self.runtime) |runtime| {
            var txn = try runtime.beginWrite();
            errdefer txn.abort();
            for (keys) |key| {
                const input_key = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{ key, immutable_inputs.suffix });
                defer self.alloc.free(input_key);
                txn.delete(input_key) catch |err| switch (err) {
                    error.NotFound => {},
                    else => return err,
                };
                txn.delete(key) catch |err| switch (err) {
                    error.NotFound => {},
                    else => return err,
                };
            }
            return txn.commit();
        }
        if (self.replicated) |replicated|
            return replicated.deleteMany(self.alloc, keys, self.replicated_leadership_term);
        return error.RestoreJobPersistenceUnavailable;
    }

    fn lock(self: *Store) void {
        platform_sync.lockYielding(&self.mutex);
    }
};

fn validTableSnapshotPin(value: anytype) bool {
    const digest = value.table_manifest_sha256 orelse return true;
    return validRestoreDigest(digest) and value.scope == .table and
        value.source_kind == .table_snapshot and value.native_backup == null and
        value.cluster_binding == null and std.mem.eql(u8, value.restore_mode, "fail_if_exists");
}

fn validateStartRequest(alloc: std.mem.Allocator, req: StartRequest) !void {
    if (!validTableSnapshotPin(req)) return error.InvalidRestoreJobScope;
    if ((req.source_kind == .native_encrypted_table) != (req.native_backup != null)) return error.InvalidRestoreJobScope;
    if (req.native_backup) |native| {
        if (!native.valid() or req.scope != .table or req.cluster_binding != null or req.routine_actor != null or
            (req.routine_mappings != null and req.routine_mappings.?.len != 0) or
            !std.mem.eql(u8, req.restore_mode, "fail_if_exists")) return error.InvalidRestoreJobScope;
    }
    if (req.rewrite_plan_json != null and req.generation_plan_json != null) return error.InvalidRestoreJobScope;
    if (req.source_kind.compoundStaging() != (req.rewrite_plan_json != null or req.generation_plan_json != null)) return error.InvalidRestoreJobScope;
    if ((req.source_kind == .empty_generation or req.source_kind == .query_population) and req.generation_plan_json == null) return error.InvalidRestoreJobScope;
    if (req.source_kind.compoundStaging()) {
        if (req.scope != .cluster) return error.InvalidRestoreJobScope;
        if (req.source_kind == .query_population and std.mem.eql(u8, req.restore_mode, "overwrite")) {
            const parsed = try record_reader.parseFromSlice(@import("../metadata/restore_staging.zig").Plan, alloc, req.generation_plan_json.?, .{});
            defer parsed.deinit();
            try parsed.value.validate(alloc);
            for (parsed.value.targets) |target| if (target.population == null or target.materialized_view == null or target.materialized_view.?.refresh_identity == null or target.replace == null) return error.InvalidRestoreJobScope;
        } else if (!std.mem.eql(u8, req.restore_mode, if (req.source_kind == .query_population) "fail_if_exists" else "overwrite")) return error.InvalidRestoreJobScope;
    }
    if (req.backup_id.len == 0 or req.backup_id.len > max_restore_string_bytes or
        req.location.len == 0 or req.location.len > max_restore_string_bytes or
        req.connection.len == 0 or req.connection.len > max_restore_string_bytes or
        req.idempotency_namespace.len == 0 or req.idempotency_namespace.len > 256 or
        req.destination_authorization_fingerprint.len > 64 or
        req.destination_authorization_principal.len > 256 or
        (req.table_name != null and req.table_name.?.len > max_restore_string_bytes))
    {
        diagnoseRestoreJobRequestShape(req);
        return error.RestoreJobRecordTooLarge;
    }
    try routine_mapping.validate(req.routine_mappings orelse &.{});
    if (req.routine_actor) |actor| try actor.validate();
    switch (req.scope) {
        .table => {
            if (req.table_name == null or req.table_name.?.len == 0 or req.table_names != null) return error.InvalidRestoreJobScope;
        },
        .cluster => if (req.table_name != null) return error.InvalidRestoreJobScope,
    }
    if (!validClusterRestoreBinding(req.scope, req.source_kind, req.table_names, req.cluster_binding)) return error.InvalidRestoreJobScope;
    if (req.table_names) |names| {
        if (names.len > max_explicit_tables_per_job) return error.TooManyRestoreTables;
        for (names, 0..) |name, i| {
            if (name.len == 0 or name.len > max_restore_string_bytes) {
                diagnoseRestoreJobBound("table_name", name.len, max_restore_string_bytes);
                return error.RestoreJobRecordTooLarge;
            }
            for (names[0..i]) |previous| {
                if (std.mem.eql(u8, previous, name)) return error.DuplicateRestoreTableName;
            }
        }
    }
}

fn validClusterRestoreBinding(scope: Scope, source_kind: SourceKind, names: ?[]const []const u8, binding: ?ClusterRestoreBinding) bool {
    const value = binding orelse return true;
    if (!validRestoreDigest(value.manifest_sha256)) return false;
    if (value.publication_nonce) |nonce| {
        if (nonce.len != 32) return false;
        for (nonce) |byte| if (!std.ascii.isDigit(byte) and !(byte >= 'a' and byte <= 'f')) return false;
    }

    if (value.child_pins) |encoded| {
        if (scope != .cluster or value.children_sha256 != null or encoded.len > max_encoded_child_pins) return false;
        const bytes = std.base64.standard.Decoder.calcSizeForSlice(encoded) catch return false;
        if (bytes % restore_child_digest_bytes != 0 or bytes / restore_child_digest_bytes > max_cluster_tables_per_job) return false;
        if (names) |selected| if (bytes / restore_child_digest_bytes != selected.len) return false;
    }
    if (value.children_sha256) |digest| {
        if (scope != .cluster or !validRestoreDigest(digest)) return false;
    }
    const ordinals = value.selected_ordinals orelse return scope == .cluster and names == null;
    switch (scope) {
        .table => if (source_kind != .cluster_cohort or ordinals.len != 1) return false,
        .cluster => if (ordinals.len != (names orelse return false).len) return false,
    }
    var seen: std.StaticBitSet(max_cluster_tables_per_job) = .empty;
    for (ordinals) |ordinal| {
        if (ordinal >= max_cluster_tables_per_job or seen.isSet(ordinal)) return false;
        seen.set(ordinal);
    }
    return true;
}

fn validRestoreDigest(value: []const u8) bool {
    if (value.len != 64) return false;
    for (value) |c| if (!std.ascii.isDigit(c) and (c < 'a' or c > 'f')) return false;
    return true;
}

pub fn containsTableIndex(ranges: []const TableIndexRange, needle: u16) bool {
    var lower: usize = 0;
    var upper = ranges.len;
    while (lower < upper) {
        const middle = lower + (upper - lower) / 2;
        const range = ranges[middle];
        if (needle < range[0]) {
            upper = middle;
        } else if (needle > range[1]) {
            lower = middle + 1;
        } else {
            return true;
        }
    }
    return false;
}

pub fn tableAttempted(state: JobState, table_index: u16) bool {
    return state.active_table_index == table_index or
        containsTableIndex(state.durability_pending_table_ranges orelse &.{}, table_index) or
        containsTableIndex(state.published_table_ranges orelse &.{}, table_index);
}

pub fn tableIndexRangeCount(ranges: []const TableIndexRange) usize {
    var count: usize = 0;
    for (ranges) |range| count += @as(usize, range[1]) - @as(usize, range[0]) + 1;
    return count;
}

fn appendTableIndexRangeAlloc(alloc: std.mem.Allocator, ranges: []const TableIndexRange, table_index: u16) ![]TableIndexRange {
    if (ranges.len == 0) {
        const out = try alloc.alloc(TableIndexRange, 1);
        out[0] = .{ table_index, table_index };
        return out;
    }
    const last = ranges[ranges.len - 1];
    if (table_index <= last[1]) return error.RestoreJobCheckpointOrder;
    if (@as(u32, table_index) == @as(u32, last[1]) + 1) {
        const out = try alloc.dupe(TableIndexRange, ranges);
        out[out.len - 1][1] = table_index;
        return out;
    }
    const out = try alloc.alloc(TableIndexRange, ranges.len + 1);
    @memcpy(out[0..ranges.len], ranges);
    out[ranges.len] = .{ table_index, table_index };
    return out;
}

fn removeTableIndexRangeAlloc(alloc: std.mem.Allocator, ranges: []const TableIndexRange, table_index: u16) ![]TableIndexRange {
    var output_len = ranges.len;
    var found = false;
    for (ranges) |range| {
        if (table_index < range[0]) break;
        if (table_index > range[1]) continue;
        found = true;
        if (table_index > range[0] and table_index < range[1]) output_len += 1;
        if (range[0] == range[1]) output_len -= 1;
        break;
    }
    if (!found) return try alloc.dupe(TableIndexRange, ranges);

    const out = try alloc.alloc(TableIndexRange, output_len);
    var cursor: usize = 0;
    for (ranges) |range| {
        if (table_index < range[0] or table_index > range[1]) {
            out[cursor] = range;
            cursor += 1;
        } else if (range[0] == range[1]) {
            continue;
        } else if (table_index == range[0]) {
            out[cursor] = .{ range[0] + 1, range[1] };
            cursor += 1;
        } else if (table_index == range[1]) {
            out[cursor] = .{ range[0], range[1] - 1 };
            cursor += 1;
        } else {
            out[cursor] = .{ range[0], table_index - 1 };
            out[cursor + 1] = .{ table_index + 1, range[1] };
            cursor += 2;
        }
    }
    std.debug.assert(cursor == out.len);
    return out;
}

fn validateTableIndexRanges(ranges: []const TableIndexRange, table_count: usize) !void {
    var previous_end: ?u16 = null;
    for (ranges) |range| {
        if (range[0] > range[1] or @as(usize, range[1]) >= table_count) return error.CorruptRestoreJobStore;
        if (previous_end) |end| {
            if (@as(u32, range[0]) <= @as(u32, end) + 1) return error.CorruptRestoreJobStore;
        }
        previous_end = range[1];
    }
}

fn rangesContainRange(ranges: []const TableIndexRange, candidate: TableIndexRange) bool {
    for (ranges) |range| {
        if (candidate[0] < range[0]) return false;
        if (candidate[0] <= range[1]) return candidate[1] <= range[1];
    }
    return false;
}

pub fn stagingNeedsResolution(state: JobState) bool {
    return state.staging_attempt_id != 0 and state.staging_resolution == .active;
}

test "persisted restore jobs preserve standard JSON bytes" {
    const a = std.testing.allocator;
    const state: JobState = .{
        .format_version = 1,
        .job_id = 2,
        .enqueue_sequence = 1,
        .dispatch_sequence = 1,
        .scope = .table,
        .backup_id = "backup",
        .location = "file:///archive",
        .connection = "local",
        .idempotency_namespace = "restore:table",
        .idempotency_key = "request",
        .request_fingerprint = "abc",
        .created_at_ms = 1,
        .updated_at_ms = 2,
        .expires_at_ms = 3,
    };
    const original = try std.json.Stringify.valueAlloc(a, state, .{ .emit_null_optional_fields = false });
    defer a.free(original);
    const restored = try record_json.parseFromSlice(JobState, a, original, .{ .allocate = .alloc_always });
    defer restored.deinit();
    const encoded = try encode(a, restored.value);
    defer a.free(encoded);
    try std.testing.expectEqualStrings(original, encoded);
}

test "restore staging terminal failures preserve durable causes through cleanup and recovery" {
    const alloc = std.testing.allocator;
    for ([_]bool{ false, true }) |emergency| {
        var persistence = TestReplicatedPersistence.init(alloc);
        defer persistence.deinit();
        var store = Store.initWithIo(alloc, std.testing.io);
        defer store.deinit();
        try store.attachReplicated(persistence.persistence());
        const initial = try store.start(alloc, .{ .scope = .cluster, .backup_id = "daily", .location = "s3://archive/daily", .connection = "archive-reader", .idempotency_namespace = "principal:admin:cluster" });
        defer alloc.free(initial);
        var admitted = try std.json.parseFromSlice(JobState, alloc, initial, .{});
        defer admitted.deinit();
        const job_id = admitted.value.job_id;
        const running = (try store.begin(alloc, job_id)).?;
        defer alloc.free(running);
        var worker = try std.json.parseFromSlice(JobState, alloc, running, .{});
        defer worker.deinit();
        const staging = try store.ensureStagingAttempt(alloc, job_id, worker.value.attempt_id);
        defer alloc.free(staging);
        const failure = try store.recordStagingFailure(alloc, job_id, worker.value.attempt_id, "ConstraintActivationFailed");
        defer alloc.free(failure);
        const cleanup = try store.recordStagingResolution(alloc, job_id, worker.value.attempt_id, worker.value.attempt_id, .canceled);
        defer alloc.free(cleanup);
        // The worker predates the failure checkpoint; both finalizers must
        // consult the current durable cause rather than its wrapper error.
        if (emergency) {
            try std.testing.expect(try store.failRunningAttempt(alloc, job_id, worker.value.attempt_id, "BackupIntegrityFailure"));
        } else {
            const terminal = try store.fail(alloc, worker.value, "BackupIntegrityFailure");
            alloc.free(terminal);
        }
        var reopened = Store.initWithIo(alloc, std.testing.io);
        defer reopened.deinit();
        try reopened.attachReplicated(persistence.persistence());
        const bytes = (try reopened.load(alloc, job_id)).?;
        defer alloc.free(bytes);
        var result = try std.json.parseFromSlice(JobState, alloc, bytes, .{});
        defer result.deinit();
        try std.testing.expectEqual(Phase.failed, result.value.phase);
        try std.testing.expectEqualStrings("ConstraintActivationFailed", result.value.staging_failure);
        try std.testing.expectEqualStrings("ConstraintActivationFailed", result.value.last_error.?);
    }
}

test "restore admission recovers generated identity and immutable inputs from a compact late commit" {
    const alloc = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(alloc);
    defer persistence.deinit();
    var store = Store.initWithIo(alloc, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    const started = try store.start(alloc, .{
        .scope = .cluster,
        .backup_id = "daily",
        .location = "s3://archive/daily",
        .connection = "archive",
        .idempotency_namespace = "immutable-recovery",
        .cluster_binding = .{ .manifest_sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" },
    });
    defer alloc.free(started);
    var parsed = try std.json.parseFromSlice(JobState, alloc, started, .{});
    defer parsed.deinit();
    const id = parsed.value.job_id;
    const key = try jobKey(alloc, id);
    defer alloc.free(key);
    const input_key = try std.fmt.allocPrint(alloc, "{s}{s}", .{ key, immutable_inputs.suffix });
    const parts = try immutable_inputs.split(alloc, started);
    defer parts.deinit(alloc);
    const old = persistence.rows.getPtr(key).?;
    alloc.free(old.*);
    old.* = try alloc.dupe(u8, parts.record);
    defer alloc.free(input_key);
    try persistence.storeRow(input_key, parts.inputs.?);
    store.clearInMemoryLocked();
    var status_buffer: [16 * 1024]u8 = undefined;
    var status_allocator = std.heap.FixedBufferAllocator.init(&status_buffer);
    const status = (try store.loadRecord(status_allocator.allocator(), id)).?;
    try std.testing.expect(std.mem.indexOf(u8, status, "cluster_binding_sha256") != null);
    try std.testing.expectEqual(@as(usize, 0), store.input_bytes);
    const recovered = (try store.load(alloc, id)).?;
    defer alloc.free(recovered);
    var full = try std.json.parseFromSlice(JobState, alloc, recovered, .{});
    defer full.deinit();
    try std.testing.expectEqualStrings(parsed.value.cluster_binding.?.manifest_sha256, full.value.cluster_binding.?.manifest_sha256);
    const running = (try store.begin(alloc, id)).?;
    defer alloc.free(running);
    try std.testing.expect(std.mem.indexOf(u8, running, "cluster_binding_sha256") != null);
    try store.prepareReplicatedLeadership(alloc, 2);
    const reloaded = (try store.loadCached(alloc, id)).?;
    defer alloc.free(reloaded);
    var reloaded_state = try std.json.parseFromSlice(JobState, alloc, reloaded, .{});
    defer reloaded_state.deinit();
    try std.testing.expectEqual(Phase.queued, reloaded_state.value.phase);
    try std.testing.expectEqualStrings(parsed.value.cluster_binding.?.manifest_sha256, reloaded_state.value.cluster_binding.?.manifest_sha256);
}

test "restore admission recovers generated identity while immutable preparation leaves the store unlocked" {
    const a = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(a);
    defer persistence.deinit();
    var store = Store.initWithIo(a, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    const Hook = struct {
        fn run(active: *Store) !void {
            try std.testing.expect(active.mutex.tryLock());
            active.mutex.unlock();
            try std.testing.expect(active.preparation_bytes >= 128 * 1024);
            const unrelated = try active.start(std.testing.allocator, .{ .scope = .table, .table_name = "unrelated", .backup_id = "daily", .location = "s3://archive/daily", .connection = "archive", .idempotency_namespace = "concurrent", .idempotency_key = "other" });
            defer std.testing.allocator.free(unrelated);
        }
    };
    store.preparation_hook = Hook.run;
    const padding = try a.alloc(u8, 128 * 1024);
    defer a.free(padding);
    @memset(padding, 'a');
    const request: StartRequest = .{ .scope = .cluster, .backup_id = "daily", .location = "s3://archive/daily", .connection = "archive", .idempotency_namespace = "preparing", .idempotency_key = "large", .cluster_binding = .{ .manifest_sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", .manifest_json = padding } };
    store.input_bytes = max_retained_restore_job_bytes - 1;
    try std.testing.expectError(error.RestoreJobCapacityExceeded, store.start(a, request));
    try std.testing.expectEqual(@as(u32, 0), store.jobs.count());
    store.input_bytes = 0;
    const admitted = try store.start(a, request);
    defer a.free(admitted);
    try std.testing.expectEqual(@as(u32, 2), store.jobs.count());
    try std.testing.expectEqual(@as(usize, 0), store.preparation_bytes);
    try std.testing.expectEqual(@as(usize, 0), store.preparation_count);
    store.preparation_hook = null;
    var other = request;
    other.idempotency_key = "allocation-failure";
    var buffer: [16 * 1024]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&buffer);
    try std.testing.expectError(error.OutOfMemory, store.start(bounded.allocator(), other));
    try std.testing.expectEqual(@as(usize, 0), store.preparation_bytes);
    try std.testing.expectEqual(@as(usize, 0), store.preparation_count);
}

test "restore admission recovers generated identity and reserves retained immutable inputs before commit" {
    const alloc = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(alloc);
    defer persistence.deinit();
    var store = Store.initWithIo(alloc, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    const req: StartRequest = .{
        .scope = .cluster,
        .backup_id = "daily",
        .location = "s3://archive/daily",
        .connection = "archive",
        .idempotency_namespace = "capacity",
        .idempotency_key = "second",
        .cluster_binding = .{ .manifest_sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" },
    };
    // Simulate other jobs' retained inputs at the budget, without a 64 MiB fixture.
    store.input_bytes = max_retained_restore_job_bytes - 1;
    var submitted = false;
    try std.testing.expectError(error.RestoreJobCapacityExceeded, store.startRecoverableObserved(alloc, req, true, &submitted));
    try std.testing.expect(!submitted);
    try std.testing.expectEqual(@as(u32, 0), persistence.rows.count());
    try std.testing.expectEqual(@as(usize, 0), store.unconfirmed_bytes);
    store.input_bytes = 0;
    const accepted = try store.start(alloc, req);
    defer alloc.free(accepted);
    try std.testing.expect(store.input_bytes != 0);
    try std.testing.expectEqual(@as(usize, 0), store.unconfirmed_bytes);
    var admitted = try std.json.parseFromSlice(JobState, alloc, accepted, .{ .ignore_unknown_fields = true });
    defer admitted.deinit();
    const id = admitted.value.job_id;
    // Model the atomic header/sidecar layout used by production persistence.
    // The generic fault fixture otherwise stores opaque legacy rows verbatim.
    const persisted_key = try jobKey(alloc, id);
    defer alloc.free(persisted_key);
    const parts = try immutable_inputs.split(alloc, accepted);
    defer parts.deinit(alloc);
    const initial_row = persistence.rows.getPtr(persisted_key).?;
    alloc.free(initial_row.*);
    initial_row.* = try alloc.dupe(u8, parts.record);
    const sidecar = try std.fmt.allocPrint(alloc, "{s}{s}", .{ persisted_key, immutable_inputs.suffix });
    defer alloc.free(sidecar);
    try persistence.storeRow(sidecar, parts.inputs.?);
    const footprint = store.retained_bytes + store.input_bytes;
    try store.reservePersistenceLocked(id, footprint + 1024);
    try std.testing.expectEqual(@as(usize, 1024), store.unconfirmed_bytes);
    const key = try jobKey(alloc, id);
    defer alloc.free(key);
    const durable = try alloc.dupe(u8, persistence.rows.get(key).?);
    defer alloc.free(durable);
    try TestReplicatedPersistence.delete(&persistence, key, 0);
    try std.testing.expect((try store.loadRecord(alloc, id)) == null);
    try std.testing.expectEqual(footprint + 1024, store.unconfirmed_bytes);
    try std.testing.expectEqual(@as(usize, 0), store.input_bytes);
    try persistence.rows.put(alloc, try alloc.dupe(u8, key), try alloc.dupe(u8, durable));
    const observed = (try store.load(alloc, id)).?;
    defer alloc.free(observed);
    try std.testing.expectEqual(@as(usize, 1024), store.unconfirmed_bytes);
    const running = (try store.begin(alloc, id)).?;
    defer alloc.free(running);
    try std.testing.expectEqual(@as(usize, 0), store.unconfirmed_bytes);
    try store.prepareReplicatedLeadership(alloc, 2);
    try std.testing.expectEqual(@as(u32, 1), store.jobs.count());
    try std.testing.expect(store.input_bytes != 0);
}

test "restore staging incarnation survives retries and cancellation waits for owner cleanup" {
    const alloc = std.testing.allocator;
    for ([_]StagingResolution{ .canceled, .published }) |resolution| {
        var persistence = TestReplicatedPersistence.init(alloc);
        defer persistence.deinit();
        var store = Store.initWithIo(alloc, std.testing.io);
        defer store.deinit();
        try store.attachReplicated(persistence.persistence());
        var request: StartRequest = .{
            .scope = .cluster,
            .backup_id = "daily",
            .location = "s3://archive/daily",
            .connection = "archive-reader",
            .idempotency_namespace = "principal:admin:cluster",
            .idempotency_key = "before-upgrade",
        };
        const initial = try store.start(alloc, request);
        defer alloc.free(initial);
        var admitted = try std.json.parseFromSlice(JobState, alloc, initial, .{});
        defer admitted.deinit();
        const job_id = admitted.value.job_id;
        const running = (try store.begin(alloc, job_id)).?;
        defer alloc.free(running);
        var worker = try std.json.parseFromSlice(JobState, alloc, running, .{});
        defer worker.deinit();
        const staging = try store.ensureStagingAttempt(alloc, job_id, worker.value.attempt_id);
        defer alloc.free(staging);
        var staged = try std.json.parseFromSlice(JobState, alloc, staging, .{});
        defer staged.deinit();
        try std.testing.expectEqual(worker.value.attempt_id, staged.value.staging_attempt_id);
        const owner_checkpoint = try store.recordStagingOwner(alloc, job_id, worker.value.attempt_id, 0, 128);
        defer alloc.free(owner_checkpoint);
        const validation_checkpoint = try store.recordStagingValidation(alloc, job_id, worker.value.attempt_id, 1, 3);
        defer alloc.free(validation_checkpoint);
        const rewrite_checkpoint = try store.recordRewriteProgress(alloc, job_id, worker.value.attempt_id, .{ .phase = .catchup, .round = 2, .owner = 1, .pending = true });
        defer alloc.free(rewrite_checkpoint);
        try std.testing.expectError(error.RestoreJobCheckpointOrder, store.recordRewriteProgress(alloc, job_id, worker.value.attempt_id, .{ .phase = .snapshot }));
        // A transient catalog proof failure can escape the driver after
        // staging starts. Terminalization cannot make progress on its own.
        try std.testing.expectError(error.RestoreStagingResolutionPending, store.failRunningAttempt(alloc, job_id, worker.value.attempt_id, "CatalogPublicationProofPending"));
        try std.testing.expectEqual(Store.DispatchRecovery.requeued, try store.recoverDispatchedAttempt(alloc, job_id, worker.value.attempt_id, "CatalogPublicationProofPending"));
        const recovered = (try store.begin(alloc, job_id)).?;
        defer alloc.free(recovered);
        var resumed_worker = try std.json.parseFromSlice(JobState, alloc, recovered, .{});
        defer resumed_worker.deinit();
        try std.testing.expectEqual(staged.value.staging_attempt_id, resumed_worker.value.staging_attempt_id);
        try std.testing.expect(!try store.failRunningAttempt(alloc, job_id, worker.value.attempt_id, "obsolete"));
        const retried = try store.retryRunning(alloc, resumed_worker.value, "RestoreValidationPending", 0);
        defer alloc.free(retried);
        const canceling = (try store.cancel(alloc, job_id)).?;
        defer alloc.free(canceling);
        var canceled = try std.json.parseFromSlice(JobState, alloc, canceling, .{});
        defer canceled.deinit();
        try std.testing.expectEqual(Phase.queued, canceled.value.phase);
        const resumed = (try store.begin(alloc, job_id)).?;
        defer alloc.free(resumed);
        var replacement = try std.json.parseFromSlice(JobState, alloc, resumed, .{});
        defer replacement.deinit();
        try std.testing.expectEqual(Phase.running, replacement.value.phase);
        try std.testing.expect(replacement.value.attempt_id > staged.value.attempt_id);
        try std.testing.expectEqual(staged.value.staging_attempt_id, replacement.value.staging_attempt_id);
        try std.testing.expectEqual(@as(u32, 128), replacement.value.staging_owner_cursor);
        try std.testing.expectEqual(@as(u8, 0), replacement.value.staging_owner_phase);
        try std.testing.expectEqual(@as(u8, 1), replacement.value.staging_validation_phase);
        try std.testing.expectEqual(@as(u32, 3), replacement.value.staging_validation_owner);
        try std.testing.expectEqualDeep(RewriteProgress{ .phase = .catchup, .round = 2, .owner = 1, .pending = true }, replacement.value.rewrite_progress);
        try std.testing.expectError(error.RestoreStagingResolutionPending, store.fail(alloc, replacement.value, "CancelRequested"));
        try std.testing.expectError(error.RestoreJobFenced, store.recordStagingResolution(alloc, job_id, staged.value.attempt_id, staged.value.staging_attempt_id, resolution));
        const resolved = try store.recordStagingResolution(alloc, job_id, replacement.value.attempt_id, replacement.value.staging_attempt_id, resolution);
        defer alloc.free(resolved);
        const terminal = if (resolution == .published)
            try store.finish(alloc, replacement.value, "{}")
        else
            try store.fail(alloc, replacement.value, "CancelRequested");
        defer alloc.free(terminal);
        var finished = try std.json.parseFromSlice(JobState, alloc, terminal, .{});
        defer finished.deinit();
        try std.testing.expectEqual(if (resolution == .published) Phase.succeeded else Phase.cancelled, finished.value.phase);

        const repeated = try store.start(alloc, request);
        defer alloc.free(repeated);
        var same = try std.json.parseFromSlice(JobState, alloc, repeated, .{});
        defer same.deinit();
        try std.testing.expectEqual(job_id, same.value.job_id);
        try std.testing.expectEqual(finished.value.phase, same.value.phase);
        if (resolution == .canceled) {
            request.idempotency_key = "after-upgrade";
            const restarted = try store.start(alloc, request);
            defer alloc.free(restarted);
            var fresh = try std.json.parseFromSlice(JobState, alloc, restarted, .{});
            defer fresh.deinit();
            try std.testing.expect(fresh.value.job_id != job_id);
            try std.testing.expectEqual(Phase.queued, fresh.value.phase);
            try std.testing.expectEqual(0, fresh.value.staging_attempt_id);
            try std.testing.expectEqual(0, fresh.value.staging_owner_cursor);
            try std.testing.expectEqual(0, fresh.value.staging_validation_owner);
        }
    }
}

fn stagingNeedsExecution(state: JobState) bool {
    return state.staging_attempt_id != 0 and state.staging_resolution != .canceled;
}

fn validateProgressState(state: JobState) !void {
    if ((state.format_version == immutable_inputs.table_manifest_job_version) != (state.table_manifest_sha256 != null) or
        !validTableSnapshotPin(state)) return error.CorruptRestoreJobStore;
    switch (state.format_version) {
        immutable_inputs.table_manifest_job_version => if (state.cluster_binding_sha256 != null) return error.CorruptRestoreJobStore,
        restore_job_format_version => if (state.cluster_binding != null) return error.UnsupportedRestoreJobFormat,
        5 => if (state.cluster_binding == null) return error.CorruptRestoreJobStore,
        pinned_restore_job_format_version => if (state.cluster_binding == null and state.cluster_binding_sha256 == null) return error.CorruptRestoreJobStore,
        native_backup_restore_job_format_version => if (state.native_backup == null or state.cluster_binding != null or state.cluster_binding_sha256 != null)
            return error.CorruptRestoreJobStore,
        else => return error.UnsupportedRestoreJobFormat,
    }
    if ((state.source_kind == .native_encrypted_table) != (state.native_backup != null)) return error.CorruptRestoreJobStore;
    if (state.native_backup) |native| {
        if (!native.valid() or state.format_version != native_backup_restore_job_format_version or state.scope != .table or state.staging_attempt_id != 0 or state.routine_actor != null or
            (state.routine_mappings != null and state.routine_mappings.?.len != 0) or
            !std.mem.eql(u8, state.restore_mode, "fail_if_exists")) return error.CorruptRestoreJobStore;
    }
    if (state.cluster_binding_sha256) |hash| {
        if (state.format_version != immutable_inputs.version or !validRestoreDigest(hash)) return error.CorruptRestoreJobStore;
    }
    if (state.rewrite_progress.owner > 4096) return error.CorruptRestoreJobStore;
    if ((state.staging_owner_phase != 255 and state.staging_owner_phase > 6) or state.staging_owner_cursor > 8192 or state.staging_failure.len > 128 or state.staging_validation_phase > 2 or state.staging_validation_owner > 4096 or state.staging_attempt_id > state.attempt_id or
        (state.staging_attempt_id == 0 and state.staging_resolution != .active) or
        (isTerminal(state.phase) and stagingNeedsResolution(state))) return error.CorruptRestoreJobStore;
    if (state.enqueue_sequence == 0 or
        state.dispatch_sequence == 0 or
        state.idempotency_namespace.len == 0 or
        state.idempotency_namespace.len > 256 or
        (state.phase != .queued and state.not_before_ms != 0))
        return error.CorruptRestoreJobStore;
    switch (state.scope) {
        .table => {
            if (state.table_name == null or state.table_name.?.len == 0 or state.table_name.?.len > max_restore_string_bytes or state.table_names != null)
                return error.CorruptRestoreJobStore;
        },
        .cluster => if (state.table_name != null) return error.CorruptRestoreJobStore,
    }
    if (!validClusterRestoreBinding(state.scope, state.source_kind, state.table_names, state.cluster_binding)) return error.CorruptRestoreJobStore;
    const durability_pending = state.durability_pending_table_ranges orelse &.{};
    const published = state.published_table_ranges orelse &.{};
    const completed = state.completed_table_ranges orelse &.{};
    const table_count: usize = switch (state.scope) {
        .table => 1,
        .cluster => if (state.table_names) |names| names.len else max_cluster_tables_per_job,
    };
    if (table_count > max_cluster_tables_per_job) return error.CorruptRestoreJobStore;
    try validateTableIndexRanges(durability_pending, table_count);
    try validateTableIndexRanges(published, table_count);
    try validateTableIndexRanges(completed, table_count);
    if (state.active_table_index) |active| {
        if (@as(usize, active) >= table_count or
            containsTableIndex(durability_pending, active) or
            containsTableIndex(published, active)) return error.CorruptRestoreJobStore;
    }
    for (durability_pending) |range| {
        for (published) |published_range| {
            if (range[0] <= published_range[1] and published_range[0] <= range[1]) return error.CorruptRestoreJobStore;
        }
    }
    if (tableIndexRangeCount(completed) > tableIndexRangeCount(published)) return error.CorruptRestoreJobStore;
    for (completed) |range| if (!rangesContainRange(published, range)) return error.CorruptRestoreJobStore;
}

const ClusterRestoreTableResult = struct {
    name: []const u8,
    status: []const u8,
    @"error": ?[]const u8 = null,
};

const ClusterRestoreResult = struct {
    tables: []const ClusterRestoreTableResult,
};

const ClusterFailureDetail = struct {
    table_name: []const u8,
    @"error": []const u8,
    table_name_truncated: bool = false,
};

/// Converts the detailed execution response into the bounded durable result
/// stored with a restore job. The public job phase is derived from the same
/// table statuses, so a partial restore can never be reported as succeeded.
pub fn summarizeClusterResultAlloc(alloc: std.mem.Allocator, raw: []const u8) !ClusterResultSummary {
    var parsed = record_reader.parseFromSlice(ClusterRestoreResult, alloc, raw, .{ .ignore_unknown_fields = true }) catch
        return error.InvalidClusterRestoreResult;
    defer parsed.deinit();
    if (parsed.value.tables.len > max_cluster_tables_per_job) return error.InvalidClusterRestoreResult;

    var triggered: usize = 0;
    var committed: usize = 0;
    var durability_pending: usize = 0;
    var skipped: usize = 0;
    var failed: usize = 0;
    for (parsed.value.tables) |table| {
        if (std.mem.eql(u8, table.status, "triggered")) {
            triggered += 1;
        } else if (std.mem.eql(u8, table.status, "committed")) {
            committed += 1;
        } else if (std.mem.eql(u8, table.status, "durability_pending")) {
            durability_pending += 1;
        } else if (std.mem.eql(u8, table.status, "skipped")) {
            skipped += 1;
        } else if (std.mem.eql(u8, table.status, "failed")) {
            failed += 1;
        } else {
            return error.InvalidClusterRestoreResult;
        }
    }

    const failure_capacity = @min(failed, max_cluster_failure_details);
    const failures = try alloc.alloc(ClusterFailureDetail, failure_capacity);
    defer alloc.free(failures);
    var failure_count: usize = 0;
    var details_truncated = failed > failure_capacity;
    for (parsed.value.tables) |table| {
        if (!std.mem.eql(u8, table.status, "failed") or failure_count == failures.len) continue;
        const bounded_name = boundedUtf8Prefix(table.name, max_cluster_failure_table_name_bytes);
        const name_truncated = bounded_name.len != table.name.len;
        const raw_error = table.@"error" orelse "restore failed";
        const bounded_error = boundedUtf8Prefix(raw_error, max_cluster_failure_error_bytes);
        details_truncated = details_truncated or name_truncated or bounded_error.len != raw_error.len;
        failures[failure_count] = .{
            .table_name = bounded_name,
            .@"error" = bounded_error,
            .table_name_truncated = name_truncated,
        };
        failure_count += 1;
    }

    const successful = triggered + committed;
    const status: []const u8 = if (failed > 0 and successful == 0)
        "failed"
    else if (failed > 0)
        "partial"
    else if (durability_pending > 0)
        "durability_pending"
    else
        "completed";
    const encoded = try std.json.Stringify.valueAlloc(alloc, .{
        .status = status,
        .triggered_table_count = triggered,
        .committed_table_count = committed,
        .durability_pending_table_count = durability_pending,
        .skipped_table_count = skipped,
        .failed_table_count = failed,
        .failure_details = failures[0..failure_count],
        .failure_details_truncated = details_truncated,
    }, .{ .emit_null_optional_fields = false });
    errdefer alloc.free(encoded);
    if (encoded.len > max_cluster_result_bytes) return error.ClusterRestoreResultTooLarge;
    return .{
        .encoded = encoded,
        .succeeded = failed == 0 and durability_pending == 0,
        .durability_pending = durability_pending > 0,
    };
}

fn boundedUtf8Prefix(value: []const u8, max_bytes: usize) []const u8 {
    if (value.len <= max_bytes) return value;
    var end = max_bytes;
    while (end > 0 and value[end] & 0xc0 == 0x80) end -= 1;
    return value[0..end];
}

pub fn isTerminal(phase: Phase) bool {
    return phase == .succeeded or phase == .failed or phase == .cancelled;
}

fn encode(alloc: std.mem.Allocator, state: JobState) ![]u8 {
    return try record_json.valueAlloc(alloc, state, .{ .emit_null_optional_fields = false });
}

/// Encode the terminal job row at the metadata publication position.
/// This function runs during Raft apply and never reads the local clock.
pub fn completeNativeBackupAlloc(a: std.mem.Allocator, encoded: []const u8, completed_at_ms: u64) ![]u8 {
    const parsed = try record_json.parseFromSlice(JobState, a, encoded, .{});
    defer parsed.deinit();
    var next = parsed.value;
    try validateProgressState(next);
    if (next.native_backup == null or next.phase != .running or next.cancel_requested or next.attempt_id == 0)
        return error.RestoreJobFenced;
    next.phase = .succeeded;
    next.not_before_ms = 0;
    next.active_table_index = null;
    next.durability_pending_table_ranges = null;
    next.published_table_ranges = &.{.{ 0, 0 }};
    next.completed_table_ranges = &.{.{ 0, 0 }};
    next.result_json = "{\"restore\":\"committed\",\"durability\":\"durable\"}";
    next.last_error = null;
    next.updated_at_ms = @max(next.updated_at_ms, completed_at_ms);
    next.expires_at_ms = next.updated_at_ms +| restore_job_retention_ms;
    try validateProgressState(next);
    return encode(a, next);
}

pub fn requestFingerprintAlloc(alloc: std.mem.Allocator, req: StartRequest) ![]u8 {
    const canonical = try std.json.Stringify.valueAlloc(alloc, .{
        .scope = req.scope,
        .table_name = req.table_name,
        .backup_id = req.backup_id,
        .location = req.location,
        .connection = req.connection,
        .restore_mode = req.restore_mode,
        .table_names = req.table_names,
        .destination_authorization_fingerprint = req.destination_authorization_fingerprint,
        .destination_authorization_principal = req.destination_authorization_principal,
    }, .{});
    defer alloc.free(canonical);
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    // Preserve existing independent-snapshot idempotency keys while separating
    // the new shared-cohort admission from an otherwise identical request.
    if (req.table_manifest_sha256) |manifest| {
        hash.update("antfly:restore:table-manifest:v1\x00");
        hash.update(manifest);
    }
    if (req.source_kind == .cluster_cohort) hash.update("antfly:restore:cluster-cohort:v1\x00");
    if (req.source_kind == .schema_rewrite) hash.update("antfly:restore:schema-rewrite:v1\x00");
    if (req.source_kind == .empty_generation) hash.update("antfly:restore:empty-generation:v1\x00");
    if (req.source_kind == .query_population) hash.update("antfly:restore:query-population:v1\x00");
    if (req.native_backup) |native| {
        hash.update("antfly:restore:native-encrypted-table:v1\x00");
        hash.update(&native.source.manifest_sha256);
        var table_id: [8]u8 = undefined;
        std.mem.writeInt(u64, &table_id, native.source.table_id, .big);
        hash.update(&table_id);
        hash.update(&native.destination_policy_id);
        const policy = native.manifest_policy;
        hash.update("antfly:restore:manifest-policy:v1\x00");
        hash.update(&policy.repository_id);
        var generation: [8]u8 = undefined;
        std.mem.writeInt(u64, &generation, policy.generation, .big);
        hash.update(&generation);
        hash.update(&policy.mldsa_key_sha256);
        hash.update(&policy.slhdsa_key_sha256);
    }
    if (req.expected_incarnation) |expected| hash.update(&expected);
    hash.update(canonical);
    if (req.routine_mappings) |mappings| if (mappings.len != 0) {
        const encoded = try routine_mapping.canonicalAlloc(alloc, mappings);
        defer alloc.free(encoded);
        hash.update("antfly:restore:routine-mapping:v1\x00");
        hash.update(encoded);
    };
    if (req.routine_actor) |actor| {
        try actor.validate();
        const encoded_actor = try std.json.Stringify.valueAlloc(alloc, actor, .{});
        defer alloc.free(encoded_actor);
        hash.update("antfly:restore:routine-actor:v1\x00");
        hash.update(encoded_actor);
    }
    hash.final(&digest);
    const hex = std.fmt.bytesToHex(digest, .lower);
    return try alloc.dupe(u8, &hex);
}

fn matchesFingerprint(alloc: std.mem.Allocator, state: JobState, req: StartRequest, current: []const u8) !bool {
    if (!optionalBytesEqual(state.table_manifest_sha256, req.table_manifest_sha256)) return false;
    if (std.mem.eql(u8, state.request_fingerprint, current)) return true;
    if (state.routine_actor != null or req.routine_actor == null) return false;
    var legacy = req;
    legacy.routine_actor = null;
    const encoded = try requestFingerprintAlloc(alloc, legacy);
    defer alloc.free(encoded);
    return std.mem.eql(u8, state.request_fingerprint, encoded);
}
fn optionalBytesEqual(lhs: ?[]const u8, rhs: ?[]const u8) bool {
    if (lhs == null or rhs == null) return lhs == null and rhs == null;
    return std.mem.eql(u8, lhs.?, rhs.?);
}

fn optionalStringListEqual(lhs: ?[]const []const u8, rhs: ?[]const []const u8) bool {
    if (lhs == null or rhs == null) return lhs == null and rhs == null;
    if (lhs.?.len != rhs.?.len) return false;
    for (lhs.?, rhs.?) |left, right| {
        if (!std.mem.eql(u8, left, right)) return false;
    }
    return true;
}

fn destinationReauthorizationMatches(current: JobState, req: StartRequest) bool {
    if (current.native_backup != null or req.native_backup != null) return false;
    if (!optionalBytesEqual(current.table_manifest_sha256, req.table_manifest_sha256)) return false;
    const authorization_failure = current.last_error != null and
        (std.mem.eql(u8, current.last_error.?, "RestoreDestinationReauthorizationRequired") or
            std.mem.eql(u8, current.last_error.?, "StoredDestinationAuthorizationRevoked"));
    const legacy_authorization = current.destination_authorization_fingerprint.len == 0 and
        current.destination_authorization_principal.len == 0;
    const same_authorization = std.mem.eql(
        u8,
        current.destination_authorization_fingerprint,
        req.destination_authorization_fingerprint,
    ) and std.mem.eql(
        u8,
        current.destination_authorization_principal,
        req.destination_authorization_principal,
    );
    if (!routine_mapping.equalOptional(current.routine_mappings, req.routine_mappings)) return false;
    if (current.routine_actor) |actor| if (req.routine_actor == null or !actor.eql(req.routine_actor.?)) return false;
    return current.phase == .failed and
        authorization_failure and
        req.destination_authorization_principal.len > 0 and
        (req.scope == .cluster or req.destination_authorization_fingerprint.len > 0) and
        (legacy_authorization or same_authorization) and
        current.scope == req.scope and
        optionalBytesEqual(current.table_name, req.table_name) and
        std.mem.eql(u8, current.backup_id, req.backup_id) and
        std.mem.eql(u8, current.location, req.location) and
        std.mem.eql(u8, current.connection, req.connection) and
        std.mem.eql(u8, current.restore_mode, req.restore_mode) and
        optionalStringListEqual(current.table_names, req.table_names);
}

fn idempotencyMapKeyAlloc(alloc: std.mem.Allocator, namespace: []const u8, key: []const u8) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{d}:{s}:{s}", .{ namespace.len, namespace, key });
}

pub const storageKeyAlloc = jobKey;

const CatalogOwnerProof = struct {
    job_id: u64,
    staging_attempt_id: u64,
    staging_resolution: StagingResolution,
    source_kind: SourceKind,
    phase: Phase,
    idempotency_namespace: []const u8,
    idempotency_key: []const u8,
};

pub fn catalogJobAttempt(a: std.mem.Allocator, bytes: []const u8) !?struct { staging: [16]u8, operation: [16]u8 } {
    if (std.mem.indexOf(u8, bytes, "sql-catalog:") == null) return null;
    if (bytes.len > max_restore_job_record_bytes) return error.CorruptRestoreJobStore;
    var parsed = try record_reader.parseFromSlice(CatalogOwnerProof, a, bytes, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const job = parsed.value;
    if (job.source_kind != .query_population or !std.mem.startsWith(u8, job.idempotency_namespace, "sql-catalog:") or job.staging_attempt_id == 0) return null;
    if (job.idempotency_key.len != 65 or job.idempotency_key[32] != ':' or
        job.job_id != try jobIdForIdempotency(a, job.idempotency_namespace, job.idempotency_key)) return error.CorruptRestoreJobStore;
    var operation: [16]u8 = undefined;
    _ = std.fmt.hexToBytes(&operation, job.idempotency_key[33..]) catch return error.CorruptRestoreJobStore;
    return .{ .staging = try @import("../metadata/restore_staging.zig").idForAttempt(job.job_id, job.staging_attempt_id), .operation = operation };
}

pub fn catalogOwnerAcks(a: std.mem.Allocator, bytes: []const u8, staging_id: [16]u8, transaction: [16]u8, operation: [16]u8, outcome: @import("../system_catalog/prepared_transactions.zig").CatalogOutcome) !bool {
    if (bytes.len == 0 or bytes.len > max_restore_job_record_bytes) return error.CorruptRestoreJobStore;
    var parsed = try record_reader.parseFromSlice(CatalogOwnerProof, a, bytes, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const proof = parsed.value;
    if (proof.source_kind != .query_population or !std.mem.startsWith(u8, proof.idempotency_namespace, "sql-catalog:")) return false;
    var buffer: [65]u8 = undefined;
    const expected = try std.fmt.bufPrint(&buffer, "{s}:{s}", .{ std.fmt.bytesToHex(transaction, .lower), std.fmt.bytesToHex(operation, .lower) });
    if (!std.mem.eql(u8, proof.idempotency_key, expected) or
        proof.job_id != try jobIdForIdempotency(a, proof.idempotency_namespace, proof.idempotency_key)) return false;
    if (proof.staging_attempt_id == 0) return false;
    const id = try @import("../metadata/restore_staging.zig").idForAttempt(proof.job_id, proof.staging_attempt_id);
    if (!std.mem.eql(u8, &id, &staging_id)) return false;
    return switch (outcome) {
        .pending => false,
        .published => proof.phase == .succeeded and proof.staging_resolution == .published,
        .canceled => (proof.phase == .cancelled or proof.phase == .failed) and proof.staging_resolution == .canceled,
    };
}

fn jobKey(alloc: std.mem.Allocator, job_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{s}{x:0>16}", .{ key_prefix, job_id });
}

test "restore admission gate rejects new jobs but retains exact idempotent outcomes" {
    const alloc = std.testing.allocator;
    var store = Store.initWithIo(alloc, std.testing.io);
    defer store.deinit();
    const request: StartRequest = .{
        .scope = .cluster,
        .backup_id = "cohort",
        .location = "file:///backup",
        .connection = "test-backups",
        .idempotency_namespace = "restore:cluster",
        .idempotency_key = "same-request",
    };
    try std.testing.expectError(error.RestoreNewAdmissionGuarded, store.startRecoverableGuarded(alloc, request, false));
    try std.testing.expectEqual(@as(usize, 0), store.jobs.count());
    const first = try store.startRecoverableGuarded(alloc, request, true);
    try std.testing.expect(first == .accepted);
    defer alloc.free(first.accepted);
    const repeated = try store.startRecoverableGuarded(alloc, request, false);
    try std.testing.expect(repeated == .accepted);
    defer alloc.free(repeated.accepted);
    try std.testing.expectEqualStrings(first.accepted, repeated.accepted);
    try std.testing.expectEqual(@as(usize, 1), store.jobs.count());
    var changed = request;
    changed.backup_id = "different";
    try std.testing.expectError(error.IdempotencyConflict, store.startRecoverableGuarded(alloc, changed, false));
    try std.testing.expectEqual(@as(usize, 1), store.jobs.count());
}

pub fn jobIdForIdempotency(alloc: std.mem.Allocator, namespace: []const u8, key: []const u8) !u64 {
    const map_key = try idempotencyMapKeyAlloc(alloc, namespace, key);
    defer alloc.free(map_key);
    return admissionJobId(map_key);
}

fn admissionJobId(map_key: []const u8) u64 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(map_key, &digest, .{});
    return @max(1, std.mem.readInt(u64, digest[0..8], .little) & std.math.maxInt(i64));
}

fn nowMillis() u64 {
    return platform_time.realtimeNs() / std.time.ns_per_ms;
}

const TestReplicatedPersistence = struct {
    alloc: std.mem.Allocator,
    rows: std.StringHashMapUnmanaged([]u8) = .empty,
    // 0 = open, 1 = pause the next point read after snapshotting, 2 = paused,
    // 3 = released. Tests use this to deterministically model a delayed read.
    get_gate: std.atomic.Value(u8) = std.atomic.Value(u8).init(0),
    fail_load_private: bool = false,
    fail_put_private: bool = false,
    put_error: ?anyerror = null,
    timeout_after_create: bool = false,
    reject_create: ?anyerror = null,
    timeout_after_new_create: bool = false,
    fail_delete: bool = false,
    timeout_after_delete: bool = false,
    fail_delete_many: bool = false,
    private_failure_count: usize = 0,
    last_private_failure: ?ReplicatedPersistence.LocalFailure = null,
    required_leadership_term: ?u64 = null,
    last_mutation_term: u64 = 0,
    compound_create_calls: usize = 0,
    put_calls: usize = 0,

    fn init(alloc: std.mem.Allocator) TestReplicatedPersistence {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *TestReplicatedPersistence) void {
        var it = self.rows.iterator();
        while (it.next()) |entry| {
            self.alloc.free(entry.key_ptr.*);
            self.alloc.free(entry.value_ptr.*);
        }
        self.rows.deinit(self.alloc);
    }

    fn persistence(self: *TestReplicatedPersistence) ReplicatedPersistence {
        return ReplicatedPersistence.fromLocal(self, .{
            .delete_matching = deleteMatching,
            .create = create,
            .load = load,
            .get = get,
            .put = put,
            .delete = delete,
            .delete_many = deleteMany,
            .report_failure = reportFailure,
        });
    }

    fn reportFailure(ptr: *anyopaque, failure: ReplicatedPersistence.LocalFailure) void {
        const self: *TestReplicatedPersistence = @ptrCast(@alignCast(ptr));
        self.private_failure_count += 1;
        self.last_private_failure = failure;
    }

    fn load(ptr: *anyopaque, alloc: std.mem.Allocator) ![]ReplicatedPersistence.OwnedRow {
        const self: *TestReplicatedPersistence = @ptrCast(@alignCast(ptr));
        if (self.fail_load_private) return error.TestRestoreJobLoadPrivateFailure;
        const out = try alloc.alloc(ReplicatedPersistence.OwnedRow, self.rows.count());
        var initialized: usize = 0;
        errdefer {
            for (out[0..initialized]) |row| {
                alloc.free(row.key);
                alloc.free(row.value);
            }
            alloc.free(out);
        }
        var it = self.rows.iterator();
        while (it.next()) |entry| {
            out[initialized] = .{
                .key = try alloc.dupe(u8, entry.key_ptr.*),
                .value = try alloc.dupe(u8, entry.value_ptr.*),
            };
            initialized += 1;
        }
        return out;
    }

    fn get(ptr: *anyopaque, alloc: std.mem.Allocator, key: []const u8) !?[]u8 {
        const self: *TestReplicatedPersistence = @ptrCast(@alignCast(ptr));
        const result = if (self.rows.get(key)) |value| try alloc.dupe(u8, value) else null;
        if (self.get_gate.load(.acquire) == 1) {
            self.get_gate.store(2, .release);
            while (self.get_gate.load(.acquire) != 3) std.atomic.spinLoopHint();
        }
        return result;
    }

    fn put(ptr: *anyopaque, key: []const u8, value: []const u8, leadership_term: u64) !void {
        const self: *TestReplicatedPersistence = @ptrCast(@alignCast(ptr));
        self.put_calls += 1;
        self.last_mutation_term = leadership_term;
        if (self.required_leadership_term) |required| {
            if (leadership_term != required) return error.NotLeader;
        }
        if (self.put_error) |err| return err;
        if (self.fail_put_private) return error.TestRestoreJobPutPrivateFailure;
        const parts = try immutable_inputs.split(self.alloc, value);
        defer parts.deinit(self.alloc);
        if (parts.inputs) |bytes| {
            const input_key = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{ key, immutable_inputs.suffix });
            defer self.alloc.free(input_key);
            try self.storeRow(input_key, bytes);
        }
        try self.storeRow(key, parts.record);
    }

    fn storeRow(self: *TestReplicatedPersistence, key: []const u8, value: []const u8) !void {
        const owned_value = try self.alloc.dupe(u8, value);
        errdefer self.alloc.free(owned_value);
        if (self.rows.getPtr(key)) |existing| {
            self.alloc.free(existing.*);
            existing.* = owned_value;
            return;
        }
        const owned_key = try self.alloc.dupe(u8, key);
        errdefer self.alloc.free(owned_key);
        try self.rows.put(self.alloc, owned_key, owned_value);
    }

    fn create(ptr: *anyopaque, alloc: std.mem.Allocator, key: []const u8, value: []const u8, leadership_term: u64) ![]u8 {
        const self: *TestReplicatedPersistence = @ptrCast(@alignCast(ptr));
        if (self.reject_create) |err| return err;
        if (!self.rows.contains(key)) {
            try put(ptr, key, value, leadership_term);
            if (self.timeout_after_new_create) return error.MetadataMutationOutcomeUnknown;
        }
        if (self.timeout_after_create) return error.MetadataMutationOutcomeUnknown;
        return alloc.dupe(u8, self.rows.get(key).?);
    }

    fn deleteMatching(ptr: *anyopaque, key: []const u8, value_hash: []const u8, leadership_term: u64) !bool {
        const self: *TestReplicatedPersistence = @ptrCast(@alignCast(ptr));
        if (self.rows.get(key)) |value| {
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(value, &digest, .{});
            if (!std.mem.eql(u8, &digest, value_hash)) return false;
        }
        try delete(ptr, key, leadership_term);
        return true;
    }

    fn delete(ptr: *anyopaque, key: []const u8, leadership_term: u64) !void {
        const self: *TestReplicatedPersistence = @ptrCast(@alignCast(ptr));
        if (self.fail_delete) return error.RestoreJobPersistenceUnavailable;
        self.last_mutation_term = leadership_term;
        if (self.required_leadership_term) |required| {
            if (leadership_term != required) return error.NotLeader;
        }
        if (self.rows.fetchRemove(key)) |removed| {
            self.alloc.free(removed.key);
            self.alloc.free(removed.value);
        }
        if (self.timeout_after_delete) return error.MetadataMutationOutcomeUnknown;
    }

    fn deleteMany(ptr: *anyopaque, keys: []const []const u8, leadership_term: u64) !void {
        const self: *TestReplicatedPersistence = @ptrCast(@alignCast(ptr));
        if (self.fail_delete_many) return error.RestoreJobPersistenceUnavailable;
        for (keys) |key| try delete(ptr, key, leadership_term);
    }
};

test "restore jobs compound staging persistence transports plan separately and fails closed without callback" {
    const alloc = std.testing.allocator;
    var ordinary = TestReplicatedPersistence.init(alloc);
    defer ordinary.deinit();
    try std.testing.expectError(error.RestoreJobPersistenceUnavailable, ordinary.persistence().createWithStaging(alloc, "job-key", "job-value", "separate-plan", 7));
    const Fixture = struct {
        calls: usize = 0,
        fn create(ptr: *anyopaque, a: std.mem.Allocator, key: []const u8, value: []const u8, plan: []const u8, term: u64) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("job-key", key);
            try std.testing.expectEqualStrings("job-value", value);
            try std.testing.expectEqual(@as(usize, 96 * 1024), plan.len);
            try std.testing.expect(std.mem.allEqual(u8, plan, 'p'));
            try std.testing.expectEqual(@as(u64, 7), term);
            self.calls += 1;
            return a.dupe(u8, value);
        }
    };
    var fixture: Fixture = .{};
    const persistence = ReplicatedPersistence.fromLocal(&fixture, .{
        .create_with_staging = Fixture.create,
        .load = TestReplicatedPersistence.load,
        .get = TestReplicatedPersistence.get,
        .put = TestReplicatedPersistence.put,
        .delete = TestReplicatedPersistence.delete,
        .delete_many = TestReplicatedPersistence.deleteMany,
    });
    const plan = try alloc.alloc(u8, 96 * 1024);
    defer alloc.free(plan);
    @memset(plan, 'p');
    const row = try persistence.createWithStaging(alloc, "job-key", "job-value", plan, 7);
    defer alloc.free(row);
    try std.testing.expectEqualStrings("job-value", row);
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    try std.testing.expectEqual(ReplicatedPersistence.abi_version, persistence.version);
    var legacy = persistence;
    // A v6 provider has no authority method at the end of its vtable.
    legacy.vtable = undefined;
    try std.testing.expectEqual(null, try legacy.workAuthority());
    var old = persistence;
    old.version = 4;
    try std.testing.expectError(error.UnsupportedVersion, old.workAuthority());
    try std.testing.expectError(error.UnsupportedVersion, old.createWithStaging(alloc, "job-key", "job-value", plan, 7));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
}

test "restore jobs compound staging persistence schema rewrite admission survives lost reply and rejects changed requests" {
    for ([_]SourceKind{ .schema_rewrite, .empty_generation, .query_population }) |kind| {
        const alloc = std.testing.allocator;
        const Fixture = struct {
            fn create(ptr: *anyopaque, a: std.mem.Allocator, key: []const u8, value: []const u8, plan: []const u8, term: u64) ![]u8 {
                const self: *TestReplicatedPersistence = @ptrCast(@alignCast(ptr));
                try std.testing.expectEqualStrings("separately-validated-staging-plan", plan);
                self.compound_create_calls += 1;
                return TestReplicatedPersistence.create(ptr, a, key, value, term);
            }
        };
        var persistence = TestReplicatedPersistence.init(alloc);
        defer persistence.deinit();
        const adapter = ReplicatedPersistence.fromLocal(&persistence, .{
            .create_with_staging = Fixture.create,
            .load = TestReplicatedPersistence.load,
            .get = TestReplicatedPersistence.get,
            .put = TestReplicatedPersistence.put,
            .delete = TestReplicatedPersistence.delete,
            .delete_many = TestReplicatedPersistence.deleteMany,
        });
        const req: StartRequest = .{
            .scope = .cluster,
            .source_kind = kind,
            .backup_id = "schema-digest",
            .location = "metadata://schema-rewrite",
            .connection = "internal",
            .restore_mode = if (kind == .query_population) "fail_if_exists" else "overwrite",
            .table_names = &.{"child"},
            .idempotency_namespace = "basic:operator:schema:child",
            .idempotency_key = "rewrite-1",
            .rewrite_plan_json = if (kind == .schema_rewrite) "separately-validated-staging-plan" else null,
            .generation_plan_json = if (kind != .schema_rewrite) "separately-validated-staging-plan" else null,
        };
        var store = Store.initWithIo(alloc, std.testing.io);
        defer store.deinit();
        try store.attachReplicated(adapter);
        persistence.timeout_after_new_create = true;
        const first = try store.startRecoverable(alloc, req);
        try std.testing.expect(first == .unknown);
        defer alloc.free(first.unknown);
        try std.testing.expectEqual(@as(usize, 1), persistence.compound_create_calls);

        // A fresh coordinator can recover the durable first row before probing
        // sources whose already-admitted pins now reject fresh admission.
        var reopened = Store.initWithIo(alloc, std.testing.io);
        defer reopened.deinit();
        try reopened.attachReplicated(adapter);
        const recovered = (try reopened.existingRewriteAdmission(alloc, req)).?;
        defer alloc.free(recovered);
        const parsed = try std.json.parseFromSlice(JobState, alloc, recovered, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(Phase.queued, parsed.value.phase);
        try std.testing.expectEqual(kind, parsed.value.source_kind);
        try std.testing.expectEqual(@as(u64, 1), parsed.value.attempt_id);
        try std.testing.expectEqual(@as(u64, 1), parsed.value.staging_attempt_id);
        const repeated = try reopened.startRecoverable(alloc, req);
        try std.testing.expect(repeated == .accepted);
        defer alloc.free(repeated.accepted);
        try std.testing.expectEqualStrings(recovered, repeated.accepted);
        try std.testing.expectEqual(@as(usize, 1), persistence.compound_create_calls);
        var changed = req;
        changed.backup_id = "changed-schema-digest";
        try std.testing.expectError(error.IdempotencyConflict, reopened.existingRewriteAdmission(alloc, changed));
        try std.testing.expectError(error.IdempotencyConflict, reopened.startRecoverable(alloc, changed));

        var ordinary = TestReplicatedPersistence.init(alloc);
        defer ordinary.deinit();
        var unsupported = Store.initWithIo(alloc, std.testing.io);
        defer unsupported.deinit();
        try unsupported.attachReplicated(ordinary.persistence());
        const absent = try unsupported.startRecoverable(alloc, req);
        try std.testing.expect(absent == .unknown);
        defer alloc.free(absent.unknown);
        try std.testing.expectEqual(@as(u32, 0), ordinary.rows.count());
    }
}

test "failed destination authorization refresh reuses the idempotent restore job" {
    const alloc = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(alloc);
    defer persistence.deinit();
    var store = Store.initWithIo(alloc, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());

    const legacy_request: StartRequest = .{
        .scope = .table,
        .table_name = "source",
        .backup_id = "daily",
        .location = "s3://archive/daily",
        .connection = "archive-reader",
        .idempotency_namespace = "basic:operator:table:source",
        .idempotency_key = "restore-7",
    };
    const queued = try store.start(alloc, legacy_request);
    defer alloc.free(queued);
    var queued_state = try std.json.parseFromSlice(JobState, alloc, queued, .{});
    defer queued_state.deinit();
    const running = (try store.begin(alloc, queued_state.value.job_id)).?;
    defer alloc.free(running);
    var running_state = try std.json.parseFromSlice(JobState, alloc, running, .{});
    defer running_state.deinit();
    const failed = try store.fail(
        alloc,
        running_state.value,
        "RestoreDestinationReauthorizationRequired",
    );
    defer alloc.free(failed);

    const fingerprint = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const adopted_request: StartRequest = .{
        .scope = .table,
        .table_name = "source",
        .backup_id = "daily",
        .location = "s3://archive/daily",
        .connection = "archive-reader",
        .idempotency_namespace = "basic:operator:table:source",
        .idempotency_key = "restore-7",
        .destination_authorization_fingerprint = fingerprint,
        .destination_authorization_principal = "basic:operator",
    };
    const reauthorized = try store.start(alloc, adopted_request);
    defer alloc.free(reauthorized);
    var reauthorized_state = try std.json.parseFromSlice(JobState, alloc, reauthorized, .{});
    defer reauthorized_state.deinit();
    try std.testing.expectEqual(queued_state.value.job_id, reauthorized_state.value.job_id);
    try std.testing.expectEqual(Phase.queued, reauthorized_state.value.phase);
    try std.testing.expectEqualStrings(fingerprint, reauthorized_state.value.destination_authorization_fingerprint);
    try std.testing.expectEqualStrings("basic:operator", reauthorized_state.value.destination_authorization_principal);
    try std.testing.expect(reauthorized_state.value.last_error == null);

    const rerunning = (try store.begin(alloc, queued_state.value.job_id)).?;
    defer alloc.free(rerunning);
    var rerunning_state = try std.json.parseFromSlice(JobState, alloc, rerunning, .{});
    defer rerunning_state.deinit();
    const revoked = try store.fail(alloc, rerunning_state.value, "StoredDestinationAuthorizationRevoked");
    defer alloc.free(revoked);
    const refreshed = try store.start(alloc, adopted_request);
    defer alloc.free(refreshed);
    var refreshed_state = try std.json.parseFromSlice(JobState, alloc, refreshed, .{});
    defer refreshed_state.deinit();
    try std.testing.expectEqual(Phase.queued, refreshed_state.value.phase);
    try std.testing.expectEqual(reauthorized_state.value.job_id, refreshed_state.value.job_id);

    var changed = adopted_request;
    changed.backup_id = "different";
    try std.testing.expectError(error.IdempotencyConflict, store.start(alloc, changed));
}

test "replicated restore persistence maps private callback errors to stable unavailability" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    const replicated = persistence.persistence();

    persistence.fail_load_private = true;
    try std.testing.expectError(
        error.RestoreJobPersistenceUnavailable,
        replicated.load(std.testing.allocator),
    );
    persistence.fail_load_private = false;
    persistence.fail_put_private = true;
    try std.testing.expectError(
        error.RestoreJobPersistenceUnavailable,
        replicated.put("restore/jobs/1", "{}", 7),
    );
    try std.testing.expectEqual(@as(usize, 2), persistence.private_failure_count);
    try std.testing.expectEqual(ReplicatedPersistence.LocalOperation.put, persistence.last_private_failure.?.operation);
    try std.testing.expectEqualStrings("TestRestoreJobPutPrivateFailure", @errorName(persistence.last_private_failure.?.err));
}

test "restore admission recovers generated identity after polled expiry" {
    const alloc = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(alloc);
    defer persistence.deinit();
    var store = Store.initWithIo(alloc, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    const req: StartRequest = .{
        .scope = .table,
        .table_name = "docs",
        .backup_id = "daily",
        .location = "file:///daily",
        .connection = "local-reader",
        .idempotency_namespace = "principal:admin:table:docs",
        .idempotency_key = "reusable-after-retention",
    };
    const initial = try store.start(alloc, req);
    defer alloc.free(initial);
    var parsed = try std.json.parseFromSlice(JobState, alloc, initial, .{});
    defer parsed.deinit();
    parsed.value.phase = .succeeded;
    parsed.value.not_before_ms = 0;
    parsed.value.expires_at_ms = 0;
    const expired = try encode(alloc, parsed.value);
    defer alloc.free(expired);
    const key = try jobKey(alloc, parsed.value.job_id);
    defer alloc.free(key);
    try TestReplicatedPersistence.put(&persistence, key, expired, 0);
    try std.testing.expectEqual(@as(?[]u8, null), try store.load(alloc, parsed.value.job_id));
    const retried = try store.start(alloc, req);
    defer alloc.free(retried);
    var retry_state = try std.json.parseFromSlice(JobState, alloc, retried, .{});
    defer retry_state.deinit();
    try std.testing.expectEqual(Phase.queued, retry_state.value.phase);
}

test "restore expiry preserves durable ownership against an old poll after unknown key reuse" {
    const alloc = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(alloc);
    defer persistence.deinit();
    var store = Store.initWithIo(alloc, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    try store.prepareReplicatedLeadership(alloc, 7);
    var req: StartRequest = .{
        .scope = .table,
        .table_name = "docs",
        .backup_id = "daily",
        .location = "file:///daily",
        .connection = "local-reader",
        .idempotency_namespace = "principal:admin:table:docs",
        .idempotency_key = "reuse",
    };
    const initial = try store.start(alloc, req);
    defer alloc.free(initial);
    var parsed = try std.json.parseFromSlice(JobState, alloc, initial, .{});
    defer parsed.deinit();
    parsed.value.phase = .succeeded;
    parsed.value.not_before_ms = 0;
    parsed.value.expires_at_ms = 0;
    const expired = try encode(alloc, parsed.value);
    defer alloc.free(expired);
    try store.storeLocked(&parsed.value, expired);
    // A legacy cache forgot the expired row but left its durable key behind.
    store.clearInMemoryLocked();
    const key = try jobKey(alloc, parsed.value.job_id);
    defer alloc.free(key);
    const Poll = struct {
        store: *Store,
        job_id: u64,
        err: ?anyerror = null,
        result: ?[]u8 = null,
        fn run(self: *@This()) void {
            self.result = self.store.load(std.testing.allocator, self.job_id) catch |err| {
                self.err = err;
                return;
            };
        }
    };
    persistence.get_gate.store(1, .release);
    var poll = Poll{ .store = &store, .job_id = parsed.value.job_id };
    var thread = try std.testing.io.concurrent(Poll.run, .{&poll});
    var joined = false;
    defer {
        persistence.get_gate.store(3, .release);
        if (!joined) thread.await(std.testing.io);
        if (poll.result) |value| alloc.free(value);
    }
    while (persistence.get_gate.load(.acquire) != 2) std.atomic.spinLoopHint();
    // Retire the old key, then commit its replacement but lose the receipt.
    req.backup_id = "next-day";
    persistence.timeout_after_new_create = true;
    const admission = try store.startRecoverable(alloc, req);
    try std.testing.expect(admission == .unknown);
    defer alloc.free(admission.unknown);
    try std.testing.expect(persistence.rows.contains(key));
    try std.testing.expectEqual(@as(u32, 0), store.jobs.count());
    persistence.get_gate.store(3, .release);
    thread.await(std.testing.io);
    joined = true;
    try std.testing.expect(poll.err == null);
    // The stale expiry observation must not erase the new durable job.
    try std.testing.expect(persistence.rows.contains(key));
    try std.testing.expectEqualStrings(admission.unknown, persistence.rows.get(key).?);
}

test "restore expiry preserves durable ownership when admission exceeds its byte budget" {
    const alloc = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(alloc);
    defer persistence.deinit();
    var store = Store.initWithIo(alloc, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    // Model an exhausted aggregate budget independently of record count.
    store.retained_bytes = max_retained_restore_job_bytes;
    const admission = store.startRecoverable(alloc, .{
        .scope = .table,
        .table_name = "docs",
        .backup_id = "daily",
        .location = "file:///daily",
        .connection = "local-reader",
        .idempotency_namespace = "principal:admin:table:docs",
        .idempotency_key = "over-capacity",
    }) catch |err| {
        try std.testing.expectEqual(error.RestoreJobCapacityExceeded, err);
        try std.testing.expectEqual(@as(u32, 0), persistence.rows.count());
        return;
    };
    defer switch (admission) {
        .accepted, .unknown => |value| alloc.free(value),
    };
    try std.testing.expectEqual(@as(u32, 0), persistence.rows.count());
    return error.TestUnexpectedResult;
}

test "restore expiry preserves durable ownership and accounts uncertain admission capacity" {
    const alloc = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(alloc);
    defer persistence.deinit();
    var store = Store.initWithIo(alloc, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    const req: StartRequest = .{
        .scope = .table,
        .table_name = "docs",
        .backup_id = "daily",
        .location = "file:///daily",
        .connection = "local-reader",
        .idempotency_namespace = "operator:docs",
        .idempotency_key = "unknown",
    };
    persistence.fail_put_private = true;
    const unknown = try store.startRecoverable(alloc, req);
    try std.testing.expect(unknown == .unknown);
    defer alloc.free(unknown.unknown);
    var state = try std.json.parseFromSlice(JobState, alloc, unknown.unknown, .{});
    defer state.deinit();
    try std.testing.expectEqual(unknown.unknown.len, store.unconfirmed_bytes);
    try std.testing.expectEqual(@as(usize, 1), store.unconfirmed_new_jobs);
    try std.testing.expect((try store.load(alloc, state.value.job_id)) == null);
    try std.testing.expectEqual(unknown.unknown.len, store.unconfirmed_bytes);
    // Account other retained history without allocating 64 MiB of fixtures.
    store.retained_bytes = max_retained_restore_job_bytes - store.unconfirmed_bytes;
    var other = req;
    other.idempotency_key = "another-job";
    try std.testing.expectError(error.RestoreJobCapacityExceeded, store.startRecoverable(alloc, other));
    try std.testing.expectEqual(@as(u32, 0), persistence.rows.count());
    store.retained_bytes = 0;
    persistence.fail_put_private = false;
    persistence.timeout_after_create = true;
    const committed_unknown = try store.startRecoverable(alloc, req);
    try std.testing.expect(committed_unknown == .unknown);
    defer alloc.free(committed_unknown.unknown);
    try std.testing.expectEqual(@as(usize, 1), store.unconfirmed_new_jobs);
    const polled = (try store.load(alloc, state.value.job_id)).?;
    defer alloc.free(polled);
    try std.testing.expectEqual(@as(usize, 0), store.unconfirmed_new_jobs);
    try std.testing.expectEqual(@as(usize, 0), store.unconfirmed_bytes);
    persistence.timeout_after_create = false;
    const running = (try store.begin(alloc, state.value.job_id)).?;
    defer alloc.free(running);
    try std.testing.expectEqual(@as(u32, 0), store.unconfirmed_sizes.count());
    // An uncertain update may increase durable size beyond the cached row.
    var running_state = try std.json.parseFromSlice(JobState, alloc, running, .{});
    defer running_state.deinit();
    const error_detail = try alloc.alloc(u8, 4096);
    defer alloc.free(error_detail);
    @memset(error_detail, 'x');
    const original = running_state.value;
    running_state.value.last_error = error_detail;
    const larger = try encode(alloc, running_state.value);
    defer alloc.free(larger);
    persistence.fail_put_private = true;
    try std.testing.expectError(error.RestoreJobPersistenceUnavailable, store.storeLocked(&running_state.value, larger));
    try std.testing.expectEqual(larger.len - running.len, store.unconfirmed_bytes);
    const old_poll = (try store.load(alloc, state.value.job_id)).?;
    defer alloc.free(old_poll);
    try std.testing.expectEqual(larger.len - running.len, store.unconfirmed_bytes);
    persistence.fail_put_private = false;
    try store.storeLocked(&original, running);
    try std.testing.expectEqual(@as(usize, 0), store.unconfirmed_bytes);
    try std.testing.expectEqual(@as(u32, 0), store.unconfirmed_sizes.count());
}

test "restore expiry preserves durable ownership through deletion faults and stale caches" {
    const Path = enum { poll, cached_retry, uncached_retry };
    const Fault = enum { none, before_delete, after_delete, leadership_loss };
    for (std.enums.values(Path)) |path| {
        for (std.enums.values(Fault)) |fault| {
            const alloc = std.testing.allocator;
            var persistence = TestReplicatedPersistence.init(alloc);
            defer persistence.deinit();
            var store = Store.initWithIo(alloc, std.testing.io);
            defer store.deinit();
            try store.attachReplicated(persistence.persistence());
            try store.prepareReplicatedLeadership(alloc, 7);
            var req: StartRequest = .{
                .scope = .table,
                .table_name = "docs",
                .backup_id = "daily",
                .location = "file:///daily",
                .connection = "local-reader",
                .idempotency_namespace = "principal:admin:table:docs",
                .idempotency_key = "reuse",
            };
            const initial = try store.start(alloc, req);
            defer alloc.free(initial);
            var parsed = try std.json.parseFromSlice(JobState, alloc, initial, .{});
            defer parsed.deinit();
            parsed.value.phase = .succeeded;
            parsed.value.not_before_ms = 0;
            parsed.value.expires_at_ms = 0;
            const job_id = parsed.value.job_id;
            const expired = try encode(alloc, parsed.value);
            defer alloc.free(expired);
            try store.storeLocked(&parsed.value, expired);
            if (path == .uncached_retry) store.clearInMemoryLocked();
            // Exercise targeted expiry independently of periodic batch order.
            store.next_prune_at_ms = std.math.maxInt(u64);
            persistence.fail_delete = fault == .before_delete;
            persistence.timeout_after_delete = fault == .after_delete;
            persistence.required_leadership_term = if (fault == .leadership_loss) 8 else 7;
            req.backup_id = "next-day";
            if (fault != .none) {
                const expected_error = switch (fault) {
                    .before_delete => error.RestoreJobPersistenceUnavailable,
                    .after_delete => error.MetadataMutationOutcomeUnknown,
                    .leadership_loss => error.NotLeader,
                    .none => unreachable,
                };
                switch (path) {
                    .poll => try std.testing.expectError(expected_error, store.load(alloc, job_id)),
                    .cached_retry => try std.testing.expectError(expected_error, store.startRecoverable(alloc, req)),
                    .uncached_retry => {
                        const admission = try store.startRecoverable(alloc, req);
                        switch (admission) {
                            .unknown => |value| alloc.free(value),
                            .accepted => |value| {
                                alloc.free(value);
                                return error.TestUnexpectedResult;
                            },
                        }
                    },
                }
                if (path != .uncached_retry) {
                    try std.testing.expectEqualStrings(expired, store.jobs.get(job_id).?.encoded);
                    try std.testing.expectEqual(@as(u32, 1), store.idempotency.count());
                }
            }
            persistence.fail_delete = false;
            persistence.timeout_after_delete = false;
            persistence.required_leadership_term = 7;
            if (path == .poll) try std.testing.expectEqual(@as(?[]u8, null), try store.load(alloc, job_id));
            const retried = try store.start(alloc, req);
            defer alloc.free(retried);
            var result = try std.json.parseFromSlice(JobState, alloc, retried, .{});
            defer result.deinit();
            try std.testing.expectEqual(Phase.queued, result.value.phase);
            try std.testing.expectEqualStrings("next-day", result.value.backup_id);
            try std.testing.expectEqual(@as(u32, 1), persistence.rows.count());
            try std.testing.expectEqual(@as(u32, 1), store.jobs.count());
            try std.testing.expectEqual(@as(usize, 1), store.history.items.len);
            const runnable = try store.takePendingIds(alloc, 2);
            defer alloc.free(runnable);
            try std.testing.expectEqualSlices(u64, &.{job_id}, runnable);
        }
    }
}

test "restore admission recovers generated identity after an unknown commit without duplicating jobs" {
    const alloc = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(alloc);
    defer persistence.deinit();
    var store = Store.initWithIo(alloc, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    var successor = Store.initWithIo(alloc, std.testing.io);
    defer successor.deinit();
    try successor.attachReplicated(persistence.persistence());
    var req: StartRequest = .{
        .scope = .table,
        .table_name = "docs",
        .backup_id = "daily",
        .location = "file:///backups",
        .connection = "backups",
        .idempotency_namespace = "operator:docs",
    };
    persistence.timeout_after_create = true;
    const outcome = try store.startRecoverable(alloc, req);
    try std.testing.expect(outcome == .unknown);
    defer alloc.free(outcome.unknown);
    try std.testing.expectEqual(@as(usize, 0), store.jobs.count());
    try std.testing.expectEqual(@as(usize, 0), store.pending.items.len);
    var proposed = try std.json.parseFromSlice(JobState, alloc, outcome.unknown, .{});
    defer proposed.deinit();
    req.idempotency_key = proposed.value.idempotency_key;
    persistence.timeout_after_create = false;
    const recovered = try store.start(alloc, req);
    defer alloc.free(recovered);
    try std.testing.expectEqualStrings(outcome.unknown, recovered);
    try std.testing.expectEqual(@as(usize, 1), persistence.rows.count());
    // A leader that loaded before the late commit must also converge, even
    // with an empty local idempotency map. It cannot overwrite a checkpoint.
    const running = (try store.begin(alloc, proposed.value.job_id)).?;
    defer alloc.free(running);
    const replay = try successor.start(alloc, req);
    defer alloc.free(replay);
    var replayed = try std.json.parseFromSlice(JobState, alloc, replay, .{});
    defer replayed.deinit();
    try std.testing.expectEqual(proposed.value.job_id, replayed.value.job_id);
    try std.testing.expectEqual(Phase.running, replayed.value.phase);
    try std.testing.expectEqualStrings(running, replay);
    try std.testing.expectEqual(@as(usize, 1), persistence.rows.count());
    var conflict = req;
    conflict.backup_id = "different";
    try std.testing.expectError(error.IdempotencyConflict, successor.start(alloc, conflict));
}

test "restore admission missing row stays recoverable and polling queues a late commit" {
    const alloc = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(alloc);
    defer persistence.deinit();
    var store = Store.initWithIo(alloc, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    persistence.fail_put_private = true;
    const outcome = try store.startRecoverable(alloc, .{
        .scope = .table,
        .table_name = "docs",
        .backup_id = "daily",
        .location = "file:///backups",
        .connection = "backups",
        .idempotency_namespace = "operator:docs",
    });
    try std.testing.expect(outcome == .unknown);
    defer alloc.free(outcome.unknown);
    var state = try std.json.parseFromSlice(JobState, alloc, outcome.unknown, .{});
    defer state.deinit();
    try std.testing.expect((try store.load(alloc, state.value.job_id)) == null);
    try std.testing.expectEqual(@as(usize, 0), store.pending.items.len);
    persistence.fail_put_private = false;
    const key = try jobKey(alloc, state.value.job_id);
    defer alloc.free(key);
    try persistence.persistence().put(key, outcome.unknown, 0);
    const polled = (try store.load(alloc, state.value.job_id)).?;
    defer alloc.free(polled);
    try std.testing.expectEqualStrings(outcome.unknown, polled);
    try std.testing.expectEqual(@as(usize, 1), store.pending.items.len);
    try std.testing.expectEqual(state.value.job_id, store.pending.items[0].job_id);
    const again = (try store.load(alloc, state.value.job_id)).?;
    defer alloc.free(again);
    try std.testing.expectEqual(@as(usize, 1), store.pending.items.len);
}

test "delayed replicated restore refresh cannot regress a running job" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    var store = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    var incompatible = persistence.persistence();
    try std.testing.expect(try incompatible.workAuthority() == null);
    incompatible.version = ReplicatedPersistence.work_authority_version;
    try std.testing.expectError(error.UnsupportedVersion, incompatible.workAuthority());
    incompatible.version = ReplicatedPersistence.work_authority_version + 1;
    try std.testing.expectError(
        error.UnsupportedVersion,
        incompatible.load(std.testing.allocator),
    );
    try store.attachReplicated(persistence.persistence());

    const queued = try store.start(std.testing.allocator, .{
        .scope = .cluster,
        .backup_id = "daily",
        .location = "s3://archive/daily",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:cluster",
    });
    defer std.testing.allocator.free(queued);
    var queued_parsed = try std.json.parseFromSlice(JobState, std.testing.allocator, queued, .{});
    defer queued_parsed.deinit();

    const LoadWorker = struct {
        store: *Store,
        job_id: u64,
        result: ?[]u8 = null,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.result = self.store.load(std.testing.allocator, self.job_id) catch |err| {
                self.err = err;
                return;
            };
        }
    };

    persistence.get_gate.store(1, .release);
    var worker: LoadWorker = .{ .store = &store, .job_id = queued_parsed.value.job_id };
    var thread = try std.testing.io.concurrent(LoadWorker.run, .{&worker});
    var joined = false;
    defer {
        persistence.get_gate.store(3, .release);
        if (!joined) thread.await(std.testing.io);
    }
    while (persistence.get_gate.load(.acquire) != 2) std.atomic.spinLoopHint();

    const running = (try store.begin(std.testing.allocator, queued_parsed.value.job_id)).?;
    defer std.testing.allocator.free(running);
    persistence.get_gate.store(3, .release);
    thread.await(std.testing.io);
    joined = true;

    try std.testing.expect(worker.err == null);
    const loaded = worker.result.?;
    defer std.testing.allocator.free(loaded);
    var loaded_parsed = try std.json.parseFromSlice(JobState, std.testing.allocator, loaded, .{});
    defer loaded_parsed.deinit();
    try std.testing.expectEqual(Phase.running, loaded_parsed.value.phase);

    const finished = try store.finish(std.testing.allocator, loaded_parsed.value, "{}");
    defer std.testing.allocator.free(finished);
    var finished_parsed = try std.json.parseFromSlice(JobState, std.testing.allocator, finished, .{});
    defer finished_parsed.deinit();
    try std.testing.expectEqual(Phase.succeeded, finished_parsed.value.phase);
}

test "restore request fingerprints distinguish coordinated table sources" {
    const alloc = std.testing.allocator;
    var request: StartRequest = .{ .scope = .table, .table_name = "docs", .backup_id = "daily", .location = "file:///archive", .connection = "archive-reader" };
    const original = try requestFingerprintAlloc(alloc, request);
    defer alloc.free(original);
    request.source_kind = .cluster_cohort;
    const coordinated = try requestFingerprintAlloc(alloc, request);
    defer alloc.free(coordinated);
    try std.testing.expect(!std.mem.eql(u8, original, coordinated));
    request.source_kind = .table_snapshot;
    const repeated = try requestFingerprintAlloc(alloc, request);
    defer alloc.free(repeated);
    try std.testing.expectEqualStrings(original, repeated);
}

test "restore job store is idempotent and fenced" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    var store = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    const req: StartRequest = .{
        .scope = .cluster,
        .backup_id = "daily",
        .location = "s3://archive/daily",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:cluster",
        .idempotency_key = "restore-daily",
        .destination_authorization_fingerprint = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    };
    const first = try store.start(std.testing.allocator, req);
    defer std.testing.allocator.free(first);
    const second = try store.start(std.testing.allocator, req);
    defer std.testing.allocator.free(second);
    try std.testing.expectEqualStrings(first, second);
    var parsed = try std.json.parseFromSlice(JobState, std.testing.allocator, first, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings(req.destination_authorization_fingerprint, parsed.value.destination_authorization_fingerprint);
    const running = (try store.begin(std.testing.allocator, parsed.value.job_id)).?;
    defer std.testing.allocator.free(running);
    var parsed_running = try std.json.parseFromSlice(JobState, std.testing.allocator, running, .{});
    defer parsed_running.deinit();
    try std.testing.expectEqualStrings(req.destination_authorization_fingerprint, parsed_running.value.destination_authorization_fingerprint);
    const done = try store.finish(std.testing.allocator, parsed_running.value, "{\"status\":\"completed\"}");
    defer std.testing.allocator.free(done);
    var parsed_done = try std.json.parseFromSlice(JobState, std.testing.allocator, done, .{});
    defer parsed_done.deinit();
    try std.testing.expectEqualStrings(req.destination_authorization_fingerprint, parsed_done.value.destination_authorization_fingerprint);
    try std.testing.expectEqual(Phase.succeeded, parsed_done.value.phase);
}

test "restore idempotency keys are scoped by principal and resource" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    var store = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());

    const base: StartRequest = .{
        .scope = .table,
        .table_name = "docs",
        .backup_id = "daily",
        .location = "s3://archive/daily",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:alice:table:docs",
        .idempotency_key = "restore-daily",
    };
    const alice = try store.start(std.testing.allocator, base);
    defer std.testing.allocator.free(alice);
    var bob_request = base;
    bob_request.idempotency_namespace = "principal:bob:table:docs";
    const bob = try store.start(std.testing.allocator, bob_request);
    defer std.testing.allocator.free(bob);
    var parsed_alice = try std.json.parseFromSlice(JobState, std.testing.allocator, alice, .{});
    defer parsed_alice.deinit();
    var parsed_bob = try std.json.parseFromSlice(JobState, std.testing.allocator, bob, .{});
    defer parsed_bob.deinit();
    try std.testing.expect(parsed_alice.value.job_id != parsed_bob.value.job_id);

    var conflicting = base;
    conflicting.backup_id = "weekly";
    try std.testing.expectError(error.IdempotencyConflict, store.start(std.testing.allocator, conflicting));
}

test "successful restore completion wins a racing cancellation" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    var counted = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    var store = Store.initWithIo(counted.allocator(), std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());

    const started = try store.start(std.testing.allocator, .{
        .scope = .table,
        .table_name = "docs",
        .backup_id = "daily",
        .location = "s3://archive/daily",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:table:docs",
    });
    defer std.testing.allocator.free(started);
    var parsed_started = try std.json.parseFromSlice(JobState, std.testing.allocator, started, .{});
    defer parsed_started.deinit();

    const running = (try store.begin(std.testing.allocator, parsed_started.value.job_id)).?;
    defer std.testing.allocator.free(running);
    var parsed_running = try std.json.parseFromSlice(JobState, std.testing.allocator, running, .{});
    defer parsed_running.deinit();

    const job_id = parsed_started.value.job_id;
    const attempt = parsed_running.value.attempt_id;
    var denied = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    const probe = denied.allocator();
    const before = counted.alloc_index;
    for (0..64) |_| try std.testing.expectEqual(AttemptState.active, try store.attemptState(probe, job_id, attempt));
    try std.testing.expectEqual(AttemptState.fenced, try store.attemptState(probe, job_id, attempt + 1));
    try std.testing.expectEqual(AttemptState.fenced, try store.attemptState(probe, 0, attempt));
    try std.testing.expectEqual(before, counted.alloc_index);

    var observer = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer observer.deinit();
    try observer.attachReplicated(persistence.persistence());
    try std.testing.expectEqual(AttemptState.active, try observer.attemptState(probe, job_id, attempt));

    // A failed proposal invalidates stale observations without publishing
    // its cancellation to the still-running attempt.
    const observed = (try store.observeRecord(std.testing.allocator, job_id)).?;
    defer std.testing.allocator.free(observed.record);
    persistence.fail_put_private = true;
    try std.testing.expectError(error.RestoreJobPersistenceUnavailable, store.cancelObserved(std.testing.allocator, observed));
    persistence.fail_put_private = false;
    try std.testing.expectError(error.RestoreJobObservationChanged, store.cancelObserved(std.testing.allocator, observed));
    try std.testing.expectEqual(AttemptState.active, try store.attemptState(probe, job_id, attempt));

    const cancelling = (try store.cancel(std.testing.allocator, job_id)).?;
    defer std.testing.allocator.free(cancelling);
    try std.testing.expectEqual(AttemptState.cancelled, try store.attemptState(probe, job_id, attempt));
    const refreshed = (try observer.loadRecord(std.testing.allocator, job_id)).?;
    defer std.testing.allocator.free(refreshed);
    try std.testing.expectEqualStrings(cancelling, refreshed);
    try std.testing.expectEqual(AttemptState.cancelled, try observer.attemptState(probe, job_id, attempt));
    const completed = try store.finish(std.testing.allocator, parsed_running.value, "{\"restored\":true}");
    defer std.testing.allocator.free(completed);
    var parsed_completed = try std.json.parseFromSlice(JobState, std.testing.allocator, completed, .{});
    defer parsed_completed.deinit();

    try std.testing.expectEqual(AttemptState.fenced, try store.attemptState(probe, job_id, attempt));
    try std.testing.expectEqual(Phase.succeeded, parsed_completed.value.phase);
    try std.testing.expect(parsed_completed.value.cancel_requested);
    try std.testing.expectEqualStrings("{\"restored\":true}", parsed_completed.value.result_json.?);
    try std.testing.expect(parsed_completed.value.last_error == null);
}

test "restore cooperative continuations preserve checkpoints without replicated scheduling writes" {
    const alloc = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(alloc);
    defer persistence.deinit();
    var store = Store.initWithIo(alloc, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    const started = try store.start(alloc, .{ .scope = .cluster, .backup_id = "daily", .location = "s3://archive/daily", .connection = "archive-reader", .idempotency_namespace = "admin", .table_names = &.{"docs"} });
    defer alloc.free(started);
    const initial = try std.json.parseFromSlice(JobState, alloc, started, .{});
    defer initial.deinit();
    const job_id = initial.value.job_id;
    const running = (try store.begin(alloc, job_id)).?;
    defer alloc.free(running);
    const worker = try std.json.parseFromSlice(JobState, alloc, running, .{});
    defer worker.deinit();
    const pinned = try store.ensureStagingAttempt(alloc, job_id, worker.value.attempt_id);
    alloc.free(pinned);
    const checkpoint = try store.recordRewriteProgress(alloc, job_id, worker.value.attempt_id, .{ .phase = .catchup, .round = 3, .owner = 2 });
    defer alloc.free(checkpoint);
    const writes = persistence.put_calls;
    // The caller may hold an older view than the latest checkpoint. Yield must
    // keep that checkpoint, and neither yield nor resume requires persistence.
    for (0..100) |iteration| {
        const yielded = try store.retryRunning(alloc, worker.value, if (iteration % 2 == 0) "RestoreStagingYield" else "RestoreStagingWait", 0);
        defer alloc.free(yielded);
        try std.testing.expectEqualStrings(checkpoint, yielded);
        // A retiring worker that could not schedule the timer no longer owns
        // execution and cannot terminalize this healthy parked continuation.
        try std.testing.expect(!try store.failRunningAttempt(alloc, job_id, worker.value.attempt_id, "OutOfMemory"));
        const blocked = try store.takePendingIdsExcluding(alloc, 1, &.{job_id});
        defer alloc.free(blocked);
        try std.testing.expectEqual(@as(usize, 0), blocked.len);
        const pending = try store.takePendingIds(alloc, 1);
        defer alloc.free(pending);
        try std.testing.expectEqualSlices(u64, &.{job_id}, pending);
        // Failed executor submission returns the very same continuation.
        try store.requeuePending(job_id);
        const requeued = try store.takePendingIds(alloc, 1);
        defer alloc.free(requeued);
        try std.testing.expectEqualSlices(u64, &.{job_id}, requeued);
        // The metadata quorum probe failed after dequeue. The dispatcher
        // must retain the same permit and checkpoint through its backoff.
        try std.testing.expectEqual(Store.DispatchRecovery.retry_queued, try store.recoverDispatchedAttempt(alloc, job_id, 0, "PrefixChanged"));
        try std.testing.expectEqual(Store.DispatchRecovery.stale, try store.recoverDispatchedAttempt(alloc, job_id, worker.value.attempt_id + 1, "PrefixChanged"));
        var attempt: u64 = 0;
        const resumed = (try store.beginAttempt(alloc, job_id, &attempt)).?;
        defer alloc.free(resumed.encoded);
        try std.testing.expectEqual(worker.value.attempt_id, attempt);
        try std.testing.expectEqualStrings(checkpoint, resumed.encoded);
        try std.testing.expectEqual(Store.DispatchRecovery.stale, try store.recoverDispatchedAttempt(alloc, job_id, 0, "PrefixChanged"));
        // An executing attempt cannot be acquired again without yielding.
        try std.testing.expect((try store.beginAttempt(alloc, job_id, &attempt)) == null);
    }
    try std.testing.expectEqual(writes, persistence.put_calls);
    const key_wait = "NativeBackupRestoreKeyringUnavailable";
    const waiting = try store.retryRunning(alloc, worker.value, key_wait, 0);
    defer alloc.free(waiting);
    const waiting_job = try std.json.parseFromSlice(JobState, alloc, waiting, .{});
    defer waiting_job.deinit();
    try std.testing.expectEqual(Phase.running, waiting_job.value.phase);
    try std.testing.expectEqualStrings(key_wait, waiting_job.value.last_error.?);
    try std.testing.expectEqual(@as(u64, 3), waiting_job.value.rewrite_progress.round);
    try std.testing.expectEqual(writes + 1, persistence.put_calls);
    const waiting_pending = try store.takePendingIds(alloc, 1);
    defer alloc.free(waiting_pending);
    try std.testing.expectEqualSlices(u64, &.{job_id}, waiting_pending);
    var attempt: u64 = 0;
    const resumed = (try store.beginAttempt(alloc, job_id, &attempt)).?;
    defer alloc.free(resumed.encoded);
    try std.testing.expectEqual(worker.value.attempt_id, attempt);
    const still_waiting = try store.retryRunning(alloc, worker.value, key_wait, 60 * std.time.ns_per_s);
    defer alloc.free(still_waiting);
    try std.testing.expectEqualStrings(waiting, still_waiting);
    try std.testing.expectEqual(writes + 1, persistence.put_calls);
    try std.testing.expect(store.nextPendingDelayMs().? > 0);
    const pending = try store.takePendingIds(alloc, 1);
    defer alloc.free(pending);
    try std.testing.expectEqual(@as(usize, 0), pending.len);

    const progress_writes = persistence.put_calls;
    store.wakeCooperativeContinuations();
    try std.testing.expectEqual(@as(?u64, 0), store.nextPendingDelayMs());
    const notified = try store.takePendingIds(alloc, 1);
    defer alloc.free(notified);
    try std.testing.expectEqualSlices(u64, &.{job_id}, notified);
    try std.testing.expectEqual(progress_writes, persistence.put_calls);
    try store.requeuePending(job_id);

    // A lost process drops only the volatile timer. Leadership reconstruction
    // requeues the durable running job, retaining progress and fencing its token.
    try store.prepareReplicatedLeadership(alloc, 2);
    try std.testing.expectEqual(@as(u32, 0), store.continuations.count());
    const replacement = (try store.begin(alloc, job_id)).?;
    defer alloc.free(replacement);
    const replaced = try std.json.parseFromSlice(JobState, alloc, replacement, .{});
    defer replaced.deinit();
    try std.testing.expectEqual(worker.value.attempt_id + 1, replaced.value.attempt_id);
    try std.testing.expectEqual(@as(u64, 3), replaced.value.rewrite_progress.round);
    const stale = try store.retryRunning(alloc, worker.value, "RestoreStagingYield", 0);
    defer alloc.free(stale);
    try std.testing.expectEqualStrings(replacement, stale);
    try std.testing.expectEqual(@as(u32, 0), store.continuations.count());
}

test "restore cooperative continuation allocation failure retains dispatcher ownership" {
    const alloc = std.testing.allocator;
    for ([_]bool{ false, true }) |fail_duplicate| {
        var persistence = TestReplicatedPersistence.init(alloc);
        defer persistence.deinit();
        var store = Store.initWithIo(alloc, std.testing.io);
        defer store.deinit();
        try store.attachReplicated(persistence.persistence());
        const created = try store.start(alloc, .{ .scope = .cluster, .backup_id = "daily", .location = "s3://archive/daily", .connection = "archive-reader", .idempotency_namespace = "admin" });
        defer alloc.free(created);
        const initial = try std.json.parseFromSlice(JobState, alloc, created, .{});
        defer initial.deinit();
        const running = (try store.begin(alloc, initial.value.job_id)).?;
        defer alloc.free(running);
        const worker = try std.json.parseFromSlice(JobState, alloc, running, .{});
        defer worker.deinit();
        const yielded = try store.retryRunning(alloc, worker.value, "RestoreStagingYield", 0);
        defer alloc.free(yielded);
        const selected = try store.takePendingIds(alloc, 1);
        defer alloc.free(selected);
        try std.testing.expectEqualSlices(u64, &.{worker.value.job_id}, selected);

        // Exercise both the first parse allocation and the final owned record
        // copy. Neither failure may lose the exact running predecessor token.
        var counter = std.testing.FailingAllocator.init(alloc, .{});
        const counted = try std.json.parseFromSlice(JobState, counter.allocator(), yielded, .{ .ignore_unknown_fields = true });
        defer counted.deinit();
        var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = if (fail_duplicate) counter.alloc_index else 0 });
        var attempt: u64 = 0;
        try std.testing.expectError(error.OutOfMemory, store.beginAttempt(failing.allocator(), worker.value.job_id, &attempt));
        try std.testing.expectEqual(worker.value.attempt_id, attempt);
        try std.testing.expectEqual(Store.DispatchRecovery.requeued, try store.recoverDispatchedAttempt(alloc, worker.value.job_id, attempt, "OutOfMemory"));
        try std.testing.expectEqual(@as(u32, 0), store.continuations.count());
        const resumed = (try store.beginAttempt(alloc, worker.value.job_id, &attempt)).?;
        defer alloc.free(resumed.encoded);
        try std.testing.expectEqual(worker.value.attempt_id + 1, attempt);
    }
}

test "restore cooperative continuation shares fair FIFO and honors cancellation" {
    const alloc = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(alloc);
    defer persistence.deinit();
    var store = Store.initWithIo(alloc, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    const started = try store.start(alloc, .{ .scope = .cluster, .backup_id = "one", .location = "s3://archive/daily", .connection = "archive-reader", .idempotency_namespace = "admin" });
    defer alloc.free(started);
    const initial = try std.json.parseFromSlice(JobState, alloc, started, .{});
    defer initial.deinit();
    const running = (try store.begin(alloc, initial.value.job_id)).?;
    defer alloc.free(running);
    const worker = try std.json.parseFromSlice(JobState, alloc, running, .{});
    defer worker.deinit();
    const second = try store.start(alloc, .{ .scope = .cluster, .backup_id = "two", .location = "s3://archive/daily", .connection = "archive-reader", .idempotency_namespace = "admin" });
    defer alloc.free(second);
    const other = try std.json.parseFromSlice(JobState, alloc, second, .{});
    defer other.deinit();
    const yielded = try store.retryRunning(alloc, worker.value, "RestoreStagingYield", 0);
    alloc.free(yielded);
    const pending = try store.takePendingIds(alloc, 2);
    defer alloc.free(pending);
    try std.testing.expectEqualSlices(u64, &.{ other.value.job_id, worker.value.job_id }, pending);
    const canceled = (try store.cancel(alloc, worker.value.job_id)).?;
    alloc.free(canceled);
    var attempt: u64 = 99;
    const resumed = (try store.beginAttempt(alloc, worker.value.job_id, &attempt)).?;
    defer alloc.free(resumed.encoded);
    try std.testing.expectEqual(@as(u64, 0), attempt);
    try std.testing.expectEqual(@as(u64, 0), resumed.attempt_id);
    const terminal = try std.json.parseFromSlice(JobState, alloc, resumed.encoded, .{});
    defer terminal.deinit();
    try std.testing.expectEqual(Phase.cancelled, terminal.value.phase);
    try std.testing.expectEqual(@as(u32, 0), store.continuations.count());
}

test "retryable restore contention durably requeues progress and honors cancellation" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    var store = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());

    const started = try store.start(std.testing.allocator, .{
        .scope = .cluster,
        .backup_id = "daily",
        .location = "s3://archive/daily",
        .connection = "archive-reader",
        .table_names = &.{ "docs", "events" },
        .cluster_binding = .{
            .manifest_sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            .selected_ordinals = &.{ 4, 1 },
        },
        .idempotency_namespace = "principal:admin:cluster",
    });
    defer std.testing.allocator.free(started);
    var parsed_started = try std.json.parseFromSlice(
        JobState,
        std.testing.allocator,
        started,
        .{},
    );
    defer parsed_started.deinit();

    const running = (try store.begin(
        std.testing.allocator,
        parsed_started.value.job_id,
    )).?;
    defer std.testing.allocator.free(running);
    var parsed_running = try std.json.parseFromSlice(
        JobState,
        std.testing.allocator,
        running,
        .{},
    );
    defer parsed_running.deinit();
    const checkpoint = try store.recordTableStarted(
        std.testing.allocator,
        parsed_running.value.job_id,
        parsed_running.value.attempt_id,
        0,
    );
    std.testing.allocator.free(checkpoint);

    const retried = try store.retryRunning(
        std.testing.allocator,
        parsed_running.value,
        "BackupRepositoryBusy",
        0,
    );
    defer std.testing.allocator.free(retried);
    var parsed_retried = try std.json.parseFromSlice(
        JobState,
        std.testing.allocator,
        retried,
        .{},
    );
    defer parsed_retried.deinit();
    const recovered_inputs = (try store.load(std.testing.allocator, parsed_retried.value.job_id)).?;
    defer std.testing.allocator.free(recovered_inputs);
    var hydrated = try std.json.parseFromSlice(JobState, std.testing.allocator, recovered_inputs, .{});
    defer hydrated.deinit();
    const binding = hydrated.value.cluster_binding.?;
    try std.testing.expectEqualStrings("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", binding.manifest_sha256);
    try std.testing.expectEqualSlices(u16, &.{ 4, 1 }, binding.selected_ordinals.?);
    try std.testing.expectEqual(Phase.queued, parsed_retried.value.phase);
    const job_id = parsed_running.value.job_id;
    try std.testing.expectEqual(AttemptState.fenced, try store.attemptState(std.testing.allocator, job_id, parsed_running.value.attempt_id));
    try std.testing.expectEqual(@as(?u16, 0), parsed_retried.value.active_table_index);
    try std.testing.expectEqualStrings(
        "BackupRepositoryBusy",
        parsed_retried.value.last_error.?,
    );
    try std.testing.expect(
        parsed_retried.value.dispatch_sequence >
            parsed_running.value.dispatch_sequence,
    );

    const pending = try store.takePendingIds(std.testing.allocator, 1);
    defer std.testing.allocator.free(pending);
    try std.testing.expectEqualSlices(
        u64,
        &.{parsed_running.value.job_id},
        pending,
    );
    const resumed = (try store.begin(
        std.testing.allocator,
        parsed_running.value.job_id,
    )).?;
    defer std.testing.allocator.free(resumed);
    var parsed_resumed = try std.json.parseFromSlice(
        JobState,
        std.testing.allocator,
        resumed,
        .{},
    );
    defer parsed_resumed.deinit();
    try std.testing.expectEqual(
        parsed_running.value.attempt_id + 1,
        parsed_resumed.value.attempt_id,
    );
    try std.testing.expectEqual(AttemptState.fenced, try store.attemptState(std.testing.allocator, job_id, parsed_running.value.attempt_id));
    try std.testing.expectEqual(AttemptState.active, try store.attemptState(std.testing.allocator, job_id, parsed_resumed.value.attempt_id));
    try std.testing.expectEqual(@as(?u16, 0), parsed_resumed.value.active_table_index);
    try std.testing.expectEqualStrings("BackupRepositoryBusy", parsed_resumed.value.last_error.?);

    // Ordinary progress must not erase the diagnostic that explains why this
    // running job has already needed multiple attempts.
    const progressed = try store.recordTablePublished(std.testing.allocator, parsed_resumed.value.job_id, parsed_resumed.value.attempt_id, 0);
    defer std.testing.allocator.free(progressed);
    var parsed_progressed = try std.json.parseFromSlice(JobState, std.testing.allocator, progressed, .{});
    defer parsed_progressed.deinit();
    try std.testing.expectEqualStrings("BackupRepositoryBusy", parsed_progressed.value.last_error.?);

    // A stale worker cannot overwrite the current attempt's diagnostic.
    const stale = try store.retryRunning(std.testing.allocator, parsed_running.value, "NotLeader", 0);
    defer std.testing.allocator.free(stale);
    try std.testing.expectEqualStrings(progressed, stale);

    const cancelling = (try store.cancel(
        std.testing.allocator,
        parsed_resumed.value.job_id,
    )).?;
    std.testing.allocator.free(cancelling);
    const cancelled = try store.retryRunning(
        std.testing.allocator,
        parsed_resumed.value,
        "BackupRepositoryBusy",
        0,
    );
    defer std.testing.allocator.free(cancelled);
    var parsed_cancelled = try std.json.parseFromSlice(
        JobState,
        std.testing.allocator,
        cancelled,
        .{},
    );
    defer parsed_cancelled.deinit();
    try std.testing.expectEqual(Phase.cancelled, parsed_cancelled.value.phase);
    try std.testing.expectEqualStrings(
        "cancel_requested",
        parsed_cancelled.value.last_error.?,
    );
}

test "restore retry diagnostics survive recovery and clear on success" {
    const alloc = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(alloc);
    defer persistence.deinit();
    var store = Store.initWithIo(alloc, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    const created = try store.start(alloc, .{
        .scope = .table,
        .table_name = "docs",
        .backup_id = "daily",
        .location = "s3://archive/daily",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:table:docs",
    });
    defer alloc.free(created);
    var admitted = try std.json.parseFromSlice(JobState, alloc, created, .{});
    defer admitted.deinit();
    const running = (try store.begin(alloc, admitted.value.job_id)).?;
    defer alloc.free(running);
    var first = try std.json.parseFromSlice(JobState, alloc, running, .{});
    defer first.deinit();
    const queued = try store.retryRunning(alloc, first.value, "BackupRepositoryBusy", 0);
    defer alloc.free(queued);
    const resumed = (try store.begin(alloc, first.value.job_id)).?;
    defer alloc.free(resumed);
    var second = try std.json.parseFromSlice(JobState, alloc, resumed, .{});
    defer second.deinit();
    const retried = try store.retryRunning(alloc, second.value, "NotLeader", 0);
    defer alloc.free(retried);
    const interrupted = (try store.begin(alloc, first.value.job_id)).?;
    defer alloc.free(interrupted);

    // Recovery must retain the actual cause instead of replacing it with a
    // generic restart marker. No extra diagnostic persistence is necessary.
    var recovered = Store.initWithIo(alloc, std.testing.io);
    defer recovered.deinit();
    try recovered.attachReplicated(persistence.persistence());
    try recovered.prepareReplicatedLeadership(alloc, 1);
    const recovered_running = (try recovered.begin(alloc, first.value.job_id)).?;
    defer alloc.free(recovered_running);
    var current = try std.json.parseFromSlice(JobState, alloc, recovered_running, .{});
    defer current.deinit();
    try std.testing.expectEqualStrings("NotLeader", current.value.last_error.?);
    const finished = try recovered.finish(alloc, current.value, "{}");
    defer alloc.free(finished);
    var terminal = try std.json.parseFromSlice(JobState, alloc, finished, .{});
    defer terminal.deinit();
    try std.testing.expectEqual(Phase.succeeded, terminal.value.phase);
    try std.testing.expectEqual(@as(?[]const u8, null), terminal.value.last_error);
}

test "restore ownership loss requeues only the exact running attempt" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    var store = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());

    const created = try store.start(std.testing.allocator, .{
        .scope = .cluster,
        .backup_id = "ownership-loss",
        .location = "s3://archive/ownership-loss",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:cluster",
    });
    defer std.testing.allocator.free(created);
    var parsed_created = try std.json.parseFromSlice(JobState, std.testing.allocator, created, .{});
    defer parsed_created.deinit();
    const running_one = (try store.begin(std.testing.allocator, parsed_created.value.job_id)).?;
    defer std.testing.allocator.free(running_one);
    var parsed_one = try std.json.parseFromSlice(JobState, std.testing.allocator, running_one, .{});
    defer parsed_one.deinit();

    try std.testing.expectEqual(Store.DispatchRecovery.requeued, try store.recoverDispatchedAttempt(
        std.testing.allocator,
        parsed_one.value.job_id,
        parsed_one.value.attempt_id,
        "NotLeader",
    ));
    const queued = (try store.load(std.testing.allocator, parsed_one.value.job_id)).?;
    defer std.testing.allocator.free(queued);
    var parsed_queued = try std.json.parseFromSlice(JobState, std.testing.allocator, queued, .{});
    defer parsed_queued.deinit();
    try std.testing.expectEqual(Phase.queued, parsed_queued.value.phase);
    try std.testing.expect(parsed_queued.value.not_before_ms > 0);

    const running_two = (try store.begin(std.testing.allocator, parsed_one.value.job_id)).?;
    defer std.testing.allocator.free(running_two);
    var parsed_two = try std.json.parseFromSlice(JobState, std.testing.allocator, running_two, .{});
    defer parsed_two.deinit();
    try std.testing.expectEqual(parsed_one.value.attempt_id + 1, parsed_two.value.attempt_id);
    try std.testing.expectEqual(Store.DispatchRecovery.stale, try store.recoverDispatchedAttempt(
        std.testing.allocator,
        parsed_one.value.job_id,
        parsed_one.value.attempt_id,
        "stale-owner",
    ));
    const still_running = (try store.load(std.testing.allocator, parsed_one.value.job_id)).?;
    defer std.testing.allocator.free(still_running);
    var parsed_still_running = try std.json.parseFromSlice(JobState, std.testing.allocator, still_running, .{});
    defer parsed_still_running.deinit();
    try std.testing.expectEqual(Phase.running, parsed_still_running.value.phase);
    try std.testing.expectEqual(parsed_two.value.attempt_id, parsed_still_running.value.attempt_id);

    try std.testing.expect(!try store.failRunningAttempt(
        std.testing.allocator,
        parsed_one.value.job_id,
        parsed_one.value.attempt_id,
        "stale-owner",
    ));
    try std.testing.expect(try store.failRunningAttempt(
        std.testing.allocator,
        parsed_two.value.job_id,
        parsed_two.value.attempt_id,
        "terminal",
    ));
}

test "replicated restore mutations are rejected after leadership term changes" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    persistence.required_leadership_term = 7;
    var store = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    try store.prepareReplicatedLeadership(std.testing.allocator, 7);

    const created = try store.start(std.testing.allocator, .{
        .scope = .cluster,
        .backup_id = "term-fence",
        .location = "s3://archive/term-fence",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:cluster",
    });
    defer std.testing.allocator.free(created);
    var parsed_created = try std.json.parseFromSlice(JobState, std.testing.allocator, created, .{});
    defer parsed_created.deinit();
    const dispatched = try store.takePendingIds(std.testing.allocator, 1);
    defer std.testing.allocator.free(dispatched);
    const running = (try store.begin(std.testing.allocator, parsed_created.value.job_id)).?;
    defer std.testing.allocator.free(running);
    var parsed_running = try std.json.parseFromSlice(JobState, std.testing.allocator, running, .{});
    defer parsed_running.deinit();
    try std.testing.expectEqual(@as(u64, 7), persistence.last_mutation_term);

    // Model the node reacquiring leadership in a newer term before the old
    // worker reaches the persistence callback. The old store token must be
    // rejected at the mutation boundary, leaving the running record intact.
    persistence.required_leadership_term = 9;
    try std.testing.expectError(
        error.NotLeader,
        store.failRunningAttempt(
            std.testing.allocator,
            parsed_running.value.job_id,
            parsed_running.value.attempt_id,
            "stale-worker",
        ),
    );
    const still_running = (try store.load(std.testing.allocator, parsed_running.value.job_id)).?;
    defer std.testing.allocator.free(still_running);
    var parsed_still_running = try std.json.parseFromSlice(JobState, std.testing.allocator, still_running, .{});
    defer parsed_still_running.deinit();
    try std.testing.expectEqual(Phase.running, parsed_still_running.value.phase);

    try store.prepareReplicatedLeadership(std.testing.allocator, 9);
    try std.testing.expectEqual(@as(u64, 9), persistence.last_mutation_term);
}

test "restore dispatch recovery retains worker ownership when begin fails" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    var store = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());

    const created = try store.start(std.testing.allocator, .{
        .scope = .cluster,
        .backup_id = "begin-persistence-failure",
        .location = "s3://archive/begin-persistence-failure",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:cluster",
    });
    defer std.testing.allocator.free(created);
    var parsed_created = try std.json.parseFromSlice(JobState, std.testing.allocator, created, .{});
    defer parsed_created.deinit();

    const dispatched = try store.takePendingIds(std.testing.allocator, 1);
    defer std.testing.allocator.free(dispatched);
    try std.testing.expectEqualSlices(u64, &.{parsed_created.value.job_id}, dispatched);

    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    var unestablished_attempt_id: u64 = 99;
    try std.testing.expectError(
        error.OutOfMemory,
        store.beginAttempt(
            failing.allocator(),
            parsed_created.value.job_id,
            &unestablished_attempt_id,
        ),
    );
    try std.testing.expectEqual(@as(u64, 0), unestablished_attempt_id);
    try std.testing.expectEqual(Store.DispatchRecovery.retry_queued, try store.recoverDispatchedAttempt(
        std.testing.allocator,
        parsed_created.value.job_id,
        unestablished_attempt_id,
        "OutOfMemory",
    ));

    persistence.fail_put_private = true;
    var proposed_attempt_id: u64 = 0;
    try std.testing.expectError(
        error.RestoreJobPersistenceUnavailable,
        store.beginAttempt(
            std.testing.allocator,
            parsed_created.value.job_id,
            &proposed_attempt_id,
        ),
    );
    try std.testing.expectEqual(@as(u64, 1), proposed_attempt_id);
    try std.testing.expectEqual(@as(usize, 1), persistence.private_failure_count);
    try std.testing.expectEqual(ReplicatedPersistence.LocalOperation.put, persistence.last_private_failure.?.operation);
    persistence.fail_put_private = false;

    try std.testing.expectEqual(Store.DispatchRecovery.retry_queued, try store.recoverDispatchedAttempt(
        std.testing.allocator,
        parsed_created.value.job_id,
        proposed_attempt_id,
        "RestoreJobPersistenceUnavailable",
    ));
    const recovered = try store.takePendingIds(std.testing.allocator, 1);
    defer std.testing.allocator.free(recovered);
    try std.testing.expectEqual(@as(usize, 0), recovered.len);

    const running = (try store.begin(std.testing.allocator, parsed_created.value.job_id)).?;
    defer std.testing.allocator.free(running);
    var parsed_running = try std.json.parseFromSlice(JobState, std.testing.allocator, running, .{});
    defer parsed_running.deinit();
    try std.testing.expectEqual(proposed_attempt_id, parsed_running.value.attempt_id);
}

test "restore retry jitter is stable and honors production bounds" {
    for (1..128) |attempt| {
        const attempt_id: u64 = @intCast(attempt);
        const delay_ms = restoreRetryDelayMs(42, attempt_id);
        try std.testing.expect(delay_ms >= restore_retry_min_ms);
        try std.testing.expect(delay_ms <= restore_retry_max_ms);
        try std.testing.expectEqual(delay_ms, restoreRetryDelayMs(42, attempt_id));
    }
}

test "delayed restore contention yields FIFO capacity to unrelated jobs" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    var store = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());

    const contended = try store.start(std.testing.allocator, .{
        .scope = .cluster,
        .backup_id = "contended",
        .location = "s3://archive/contended",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:cluster",
    });
    defer std.testing.allocator.free(contended);
    var parsed_contended = try std.json.parseFromSlice(
        JobState,
        std.testing.allocator,
        contended,
        .{},
    );
    defer parsed_contended.deinit();

    const first = try store.takePendingIds(std.testing.allocator, 1);
    defer std.testing.allocator.free(first);
    try std.testing.expectEqualSlices(
        u64,
        &.{parsed_contended.value.job_id},
        first,
    );
    const running = (try store.begin(
        std.testing.allocator,
        parsed_contended.value.job_id,
    )).?;
    defer std.testing.allocator.free(running);
    var parsed_running = try std.json.parseFromSlice(
        JobState,
        std.testing.allocator,
        running,
        .{},
    );
    defer parsed_running.deinit();
    const retried = try store.retryRunning(
        std.testing.allocator,
        parsed_running.value,
        "BackupRepositoryBusy",
        60 * std.time.ns_per_s,
    );
    defer std.testing.allocator.free(retried);

    // A job admitted after the retry was delayed must still be inserted ahead
    // of the ineligible entry; appending here would strand it until the
    // contended repository's backoff expired.
    const independent = try store.start(std.testing.allocator, .{
        .scope = .cluster,
        .backup_id = "independent",
        .location = "s3://archive/independent",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:cluster",
    });
    defer std.testing.allocator.free(independent);
    var parsed_independent = try std.json.parseFromSlice(
        JobState,
        std.testing.allocator,
        independent,
        .{},
    );
    defer parsed_independent.deinit();

    const runnable = try store.takePendingIds(std.testing.allocator, 2);
    defer std.testing.allocator.free(runnable);
    try std.testing.expectEqualSlices(
        u64,
        &.{parsed_independent.value.job_id},
        runnable,
    );
    try std.testing.expect((store.nextPendingDelayMs() orelse 0) > 0);
}

test "restore job runnable queue drains incrementally and preserves insertion order" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    var store = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    var created: [3]u64 = undefined;
    for (&created, 0..) |*job_id, i| {
        const encoded = try store.start(std.testing.allocator, .{
            .scope = .table,
            .table_name = "docs",
            .backup_id = if (i == 0) "one" else if (i == 1) "two" else "three",
            .location = "s3://archive/restore",
            .connection = "archive-reader",
            .idempotency_namespace = "principal:admin:table:docs",
        });
        defer std.testing.allocator.free(encoded);
        var parsed = try std.json.parseFromSlice(JobState, std.testing.allocator, encoded, .{});
        defer parsed.deinit();
        job_id.* = parsed.value.job_id;
    }

    var newest = try store.listBatch(std.testing.allocator, null, 2);
    defer newest.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 2), newest.records.len);
    var newest_first = try std.json.parseFromSlice(JobState, std.testing.allocator, newest.records[0], .{});
    defer newest_first.deinit();
    var newest_second = try std.json.parseFromSlice(JobState, std.testing.allocator, newest.records[1], .{});
    defer newest_second.deinit();
    try std.testing.expectEqual(created[2], newest_first.value.job_id);
    try std.testing.expectEqual(created[1], newest_second.value.job_id);
    var oldest = try store.listBatch(std.testing.allocator, newest.next_scan_cursor, 2);
    defer oldest.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), oldest.records.len);

    const first = try store.takePendingIds(std.testing.allocator, 1);
    defer std.testing.allocator.free(first);
    try std.testing.expectEqualSlices(u64, created[0..1], first);
    try store.requeuePending(created[0]);
    const second = try store.takePendingIds(std.testing.allocator, 3);
    defer std.testing.allocator.free(second);
    try std.testing.expectEqualSlices(u64, &created, second);
    const empty = try store.takePendingIds(std.testing.allocator, 2);
    defer std.testing.allocator.free(empty);
    try std.testing.expectEqual(@as(usize, 0), empty.len);

    // A yielded worker still owns its execution slot. An expired retry must
    // remain queued while unrelated work bypasses it, without a busy loop.
    for (created) |id| try store.requeuePending(id);
    const bypass = try store.takePendingIdsExcluding(std.testing.allocator, 3, created[0..1]);
    defer std.testing.allocator.free(bypass);
    try std.testing.expectEqualSlices(u64, created[1..], bypass);
    const blocked = try store.takePendingIdsExcluding(std.testing.allocator, 3, created[0..1]);
    defer std.testing.allocator.free(blocked);
    try std.testing.expectEqual(@as(usize, 0), blocked.len);
    const released = try store.takePendingIds(std.testing.allocator, 3);
    defer std.testing.allocator.free(released);
    try std.testing.expectEqualSlices(u64, created[0..1], released);
}

test "replicated restore leadership rebuild preserves FIFO and recovers running attempts" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    var store = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());

    var created: [3]u64 = undefined;
    for (&created, 0..) |*job_id, i| {
        const idempotency_key = try std.fmt.allocPrint(std.testing.allocator, "replicated-fifo-{d}", .{i});
        defer std.testing.allocator.free(idempotency_key);
        const encoded = try store.start(std.testing.allocator, .{
            .scope = .cluster,
            .backup_id = "daily",
            .location = "s3://archive/daily",
            .connection = "archive-reader",
            .idempotency_namespace = "principal:admin:cluster",
            .idempotency_key = idempotency_key,
        });
        defer std.testing.allocator.free(encoded);
        var parsed = try std.json.parseFromSlice(JobState, std.testing.allocator, encoded, .{});
        defer parsed.deinit();
        job_id.* = parsed.value.job_id;
    }

    const first = try store.takePendingIds(std.testing.allocator, 1);
    defer std.testing.allocator.free(first);
    try std.testing.expectEqualSlices(u64, created[0..1], first);
    const running = (try store.begin(std.testing.allocator, created[0])).?;
    defer std.testing.allocator.free(running);
    var parsed_running = try std.json.parseFromSlice(JobState, std.testing.allocator, running, .{});
    defer parsed_running.deinit();

    const expired_key = try jobKey(std.testing.allocator, 999);
    defer std.testing.allocator.free(expired_key);
    const expired = try encode(std.testing.allocator, .{
        .format_version = restore_job_format_version,
        .job_id = 999,
        .enqueue_sequence = 999,
        .dispatch_sequence = 999,
        .scope = .cluster,
        .backup_id = "expired",
        .location = "s3://archive/expired",
        .connection = "archive-reader",
        .phase = .succeeded,
        .idempotency_namespace = "principal:admin:cluster",
        .idempotency_key = "expired",
        .request_fingerprint = "expired",
        .created_at_ms = 0,
        .updated_at_ms = 0,
        .expires_at_ms = 0,
    });
    defer std.testing.allocator.free(expired);
    try TestReplicatedPersistence.put(&persistence, expired_key, expired, 0);

    // A leadership change can supersede the requeue write, and an apply
    // timeout can leave its result unknown. Preserve those identities through
    // the persistence ABI and rebuild from durable rows on the next attempt.
    for ([_]anyerror{ error.MetadataProposalSuperseded, error.MetadataProposalApplyTimeout, error.MetadataMutationOutcomeUnknown }) |err| {
        persistence.put_error = err;
        try std.testing.expectError(err, store.prepareReplicatedLeadership(std.testing.allocator, 7));
        try std.testing.expectEqual(@as(usize, 0), persistence.private_failure_count);
    }
    persistence.put_error = null;
    try store.prepareReplicatedLeadership(std.testing.allocator, 7);
    try std.testing.expect(!persistence.rows.contains(expired_key));
    const recovered = try store.takePendingIds(std.testing.allocator, 3);
    defer std.testing.allocator.free(recovered);
    try std.testing.expectEqualSlices(u64, created[1..], recovered);
    try std.testing.expect((store.nextPendingDelayMs() orelse 0) > 0);

    const recovered_running = (try store.load(std.testing.allocator, created[0])).?;
    defer std.testing.allocator.free(recovered_running);
    var parsed_recovered = try std.json.parseFromSlice(JobState, std.testing.allocator, recovered_running, .{});
    defer parsed_recovered.deinit();
    try std.testing.expectEqual(Phase.queued, parsed_recovered.value.phase);
    try std.testing.expect(parsed_recovered.value.not_before_ms > 0);
    try std.testing.expect(parsed_recovered.value.dispatch_sequence > parsed_running.value.dispatch_sequence);
}

test "replicated restore leadership terminalizes cancellation of a running attempt" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    var store = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());

    const created = try store.start(std.testing.allocator, .{
        .scope = .cluster,
        .backup_id = "cancelled-leader-change",
        .location = "s3://archive/cancelled-leader-change",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:cluster",
    });
    defer std.testing.allocator.free(created);
    var parsed_created = try std.json.parseFromSlice(JobState, std.testing.allocator, created, .{});
    defer parsed_created.deinit();
    const job_id = parsed_created.value.job_id;

    const dispatched = try store.takePendingIds(std.testing.allocator, 1);
    defer std.testing.allocator.free(dispatched);
    const running = (try store.begin(std.testing.allocator, job_id)).?;
    defer std.testing.allocator.free(running);
    const cancellation = (try store.cancel(std.testing.allocator, job_id)).?;
    std.testing.allocator.free(cancellation);

    try store.prepareReplicatedLeadership(std.testing.allocator, 7);
    const loaded = (try store.load(std.testing.allocator, job_id)).?;
    defer std.testing.allocator.free(loaded);
    var parsed = try std.json.parseFromSlice(JobState, std.testing.allocator, loaded, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(Phase.cancelled, parsed.value.phase);
    try std.testing.expectEqualStrings("cancel_requested", parsed.value.last_error.?);
    const pending = try store.takePendingIds(std.testing.allocator, 1);
    defer std.testing.allocator.free(pending);
    try std.testing.expectEqual(@as(usize, 0), pending.len);
}

test "replicated restore expiry deletion preserves foreign boundary failure" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    persistence.fail_delete_many = true;
    var store = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());

    const expired_key = try jobKey(std.testing.allocator, 999);
    defer std.testing.allocator.free(expired_key);
    const expired = try encode(std.testing.allocator, .{
        .format_version = restore_job_format_version,
        .job_id = 999,
        .enqueue_sequence = 999,
        .dispatch_sequence = 999,
        .scope = .cluster,
        .backup_id = "expired",
        .location = "s3://archive/expired",
        .connection = "archive-reader",
        .phase = .succeeded,
        .idempotency_namespace = "principal:admin:cluster",
        .idempotency_key = "expired",
        .request_fingerprint = "expired",
        .created_at_ms = 0,
        .updated_at_ms = 0,
        .expires_at_ms = 0,
    });
    defer std.testing.allocator.free(expired);
    try TestReplicatedPersistence.put(&persistence, expired_key, expired, 0);

    try std.testing.expectError(
        error.RestoreJobPersistenceUnavailable,
        store.prepareReplicatedLeadership(std.testing.allocator, 7),
    );
    try std.testing.expect(persistence.rows.contains(expired_key));
}

test "restore requests without idempotency keys create independent opaque jobs" {
    var persistence = TestReplicatedPersistence.init(std.testing.allocator);
    defer persistence.deinit();
    var store = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    const req: StartRequest = .{
        .scope = .table,
        .table_name = "docs",
        .backup_id = "daily",
        .location = "file:///daily",
        .connection = "local-reader",
        .idempotency_namespace = "principal:admin:table:docs",
    };
    const first = try store.start(std.testing.allocator, req);
    defer std.testing.allocator.free(first);
    const second = try store.start(std.testing.allocator, req);
    defer std.testing.allocator.free(second);
    var parsed_first = try std.json.parseFromSlice(JobState, std.testing.allocator, first, .{});
    defer parsed_first.deinit();
    var parsed_second = try std.json.parseFromSlice(JobState, std.testing.allocator, second, .{});
    defer parsed_second.deinit();
    try std.testing.expect(parsed_first.value.job_id != parsed_second.value.job_id);
    try std.testing.expect(parsed_first.value.job_id <= std.math.maxInt(i64));
    try std.testing.expect(parsed_first.value.expires_at_ms > parsed_first.value.created_at_ms);
}

test "restore runtime store persists checkpoints and requeues interrupted work" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime = try backend.runtimeStore(alloc, .{ .name = "system/api-restore-jobs" });
    defer runtime.deinit();

    const padding = try alloc.alloc(u8, 128 * 1024);
    defer alloc.free(padding);
    @memset(padding, 'x');
    const immutable_manifest_json = try std.json.Stringify.valueAlloc(alloc, .{ .description = padding }, .{});
    defer alloc.free(immutable_manifest_json);

    var job_id: u64 = 0;
    {
        var first_store = Store.initWithIo(alloc, std.testing.io);
        defer first_store.deinit();
        try first_store.attachRuntime(&runtime);
        const started = try first_store.start(alloc, .{
            .scope = .cluster,
            .backup_id = "daily",
            .location = "s3://archive/daily",
            .connection = "archive-reader",
            .table_names = &.{ "docs", "users" },
            .cluster_binding = .{
                .manifest_sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                .selected_ordinals = &.{ 2, 1 },
                .manifest_json = immutable_manifest_json,
            },
            .idempotency_namespace = "principal:admin:cluster",
            .idempotency_key = "restore-daily",
        });
        defer alloc.free(started);
        var parsed_started = try std.json.parseFromSlice(JobState, alloc, started, .{});
        defer parsed_started.deinit();
        job_id = parsed_started.value.job_id;
        var status_buffer: [8192]u8 = undefined;
        var status_allocator = std.heap.FixedBufferAllocator.init(&status_buffer);
        const status = (try first_store.loadRecord(status_allocator.allocator(), job_id)).?;
        try std.testing.expect(status.len < status_buffer.len);
        try std.testing.expect(std.mem.indexOf(u8, status, immutable_manifest_json) == null);
        const running = (try first_store.begin(alloc, job_id)).?;
        defer alloc.free(running);
        var parsed_running = try std.json.parseFromSlice(JobState, alloc, running, .{});
        defer parsed_running.deinit();
        try std.testing.expectError(
            error.RestoreJobCheckpointOrder,
            first_store.recordTableCompleted(alloc, job_id, parsed_running.value.attempt_id, 0),
        );
        const table_started = try first_store.recordTableStarted(alloc, job_id, parsed_running.value.attempt_id, 0);
        defer alloc.free(table_started);
        const table_aborted = try first_store.recordTableAborted(alloc, job_id, parsed_running.value.attempt_id, 0);
        defer alloc.free(table_aborted);
        const table_restarted = try first_store.recordTableStarted(alloc, job_id, parsed_running.value.attempt_id, 0);
        defer alloc.free(table_restarted);
        const durability_pending = try first_store.recordTableDurabilityPending(alloc, job_id, parsed_running.value.attempt_id, 0);
        defer alloc.free(durability_pending);
        const next_started = try first_store.recordTableStarted(alloc, job_id, parsed_running.value.attempt_id, 1);
        defer alloc.free(next_started);
        const published = try first_store.recordTablePublished(alloc, job_id, parsed_running.value.attempt_id, 0);
        defer alloc.free(published);
        var published_state = try std.json.parseFromSlice(JobState, alloc, published, .{});
        defer published_state.deinit();
        try std.testing.expectEqual(@as(?u16, 1), published_state.value.active_table_index);
        const next_aborted = try first_store.recordTableAborted(alloc, job_id, parsed_running.value.attempt_id, 1);
        defer alloc.free(next_aborted);
        const completed = try first_store.recordTableCompleted(alloc, job_id, parsed_running.value.attempt_id, 0);
        defer alloc.free(completed);
        try std.testing.expect(completed.len < 8192);
        try std.testing.expect(std.mem.indexOf(u8, completed, "cluster_binding_sha256") != null);
        const key = try jobKey(alloc, job_id);
        defer alloc.free(key);
        var read = try runtime.beginCurrentScan();
        defer read.abort();
        var cursor = try read.openCursor();
        defer cursor.close();
        const stored = (try cursor.seekAtOrAfter(key)).?;
        try std.testing.expectEqualStrings(key, stored.key);
        try std.testing.expect(stored.value.len < 8192);
        const input_row = (try cursor.next()).?;
        try std.testing.expect(std.mem.endsWith(u8, input_row.key, immutable_inputs.suffix));
        try std.testing.expect(input_row.value.len > padding.len);
    }

    var recovered_store = Store.init(alloc);
    defer recovered_store.deinit();
    try recovered_store.attachRuntime(&runtime);
    const recovered = (try recovered_store.load(alloc, job_id)).?;
    defer alloc.free(recovered);
    var parsed = try std.json.parseFromSlice(JobState, alloc, recovered, .{});
    defer parsed.deinit();
    try std.testing.expect(try requiresPinnedRestoreWorker(alloc, recovered));
    try std.testing.expect(!try requiresPinnedRestoreWorker(alloc, "{\"format_version\":4}"));
    try std.testing.expectEqual(pinned_restore_job_format_version, parsed.value.format_version);
    var wrong_version = parsed.value;
    wrong_version.format_version = restore_job_format_version;
    try std.testing.expectError(error.UnsupportedRestoreJobFormat, validateProgressState(wrong_version));
    var missing_binding = parsed.value;
    missing_binding.cluster_binding = null;
    missing_binding.cluster_binding_sha256 = null;
    try std.testing.expectError(error.CorruptRestoreJobStore, validateProgressState(missing_binding));
    const recovered_binding = parsed.value.cluster_binding.?;
    try std.testing.expectEqualStrings(immutable_manifest_json, recovered_binding.manifest_json.?);
    try std.testing.expectEqualStrings("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", recovered_binding.manifest_sha256);
    try std.testing.expectEqualSlices(u16, &.{ 2, 1 }, recovered_binding.selected_ordinals.?);
    try std.testing.expectEqual(Phase.queued, parsed.value.phase);
    try std.testing.expectEqual(AttemptState.fenced, try recovered_store.attemptState(alloc, job_id, parsed.value.attempt_id));
    try std.testing.expectEqual(@as(usize, 0), tableIndexRangeCount(parsed.value.durability_pending_table_ranges orelse &.{}));
    try std.testing.expectEqualSlices(TableIndexRange, &.{.{ 0, 0 }}, parsed.value.published_table_ranges.?);
    try std.testing.expectEqualSlices(TableIndexRange, &.{.{ 0, 0 }}, parsed.value.completed_table_ranges.?);
}

test "restore progress ordinals remain bounded at maximum table count" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime = try backend.runtimeStore(alloc, .{ .name = "system/api-restore-jobs-ordinals" });
    defer runtime.deinit();
    var store = Store.initWithIo(alloc, std.testing.io);
    defer store.deinit();
    try store.attachRuntime(&runtime);
    const started = try store.start(alloc, .{
        .scope = .cluster,
        .backup_id = "large-cluster",
        .location = "s3://archive/large-cluster",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:cluster",
    });
    defer alloc.free(started);
    var parsed_started = try std.json.parseFromSlice(JobState, alloc, started, .{});
    defer parsed_started.deinit();
    const running = (try store.begin(alloc, parsed_started.value.job_id)).?;
    defer alloc.free(running);
    var parsed_running = try std.json.parseFromSlice(JobState, alloc, running, .{});
    defer parsed_running.deinit();

    for (0..max_cluster_tables_per_job) |i| {
        const table_started = try store.recordTableStarted(alloc, parsed_started.value.job_id, parsed_running.value.attempt_id, @intCast(i));
        alloc.free(table_started);
        const published = try store.recordTablePublished(alloc, parsed_started.value.job_id, parsed_running.value.attempt_id, @intCast(i));
        alloc.free(published);
        const completed = try store.recordTableCompleted(alloc, parsed_started.value.job_id, parsed_running.value.attempt_id, @intCast(i));
        alloc.free(completed);
    }

    const encoded = (try store.load(alloc, parsed_started.value.job_id)).?;
    defer alloc.free(encoded);
    try std.testing.expect(encoded.len <= max_restore_job_record_bytes);
    var parsed = try std.json.parseFromSlice(JobState, alloc, encoded, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(usize, max_cluster_tables_per_job), tableIndexRangeCount(parsed.value.published_table_ranges.?));
    try std.testing.expectEqual(@as(usize, 1), parsed.value.published_table_ranges.?.len);
    try std.testing.expectEqual(@as(usize, max_cluster_tables_per_job), tableIndexRangeCount(parsed.value.completed_table_ranges.?));
    try std.testing.expectEqual(@as(usize, 1), parsed.value.completed_table_ranges.?.len);

    var long_failure_name: [1024]u8 = undefined;
    @memset(&long_failure_name, 'f');
    var failure_tables: [10]ClusterRestoreTableResult = undefined;
    for (&failure_tables) |*table| table.* = .{ .name = &long_failure_name, .status = "failed", .@"error" = "restore failed" };
    const detailed = try std.json.Stringify.valueAlloc(alloc, .{ .tables = &failure_tables }, .{});
    defer alloc.free(detailed);
    var summary = try summarizeClusterResultAlloc(alloc, detailed);
    defer summary.deinit(alloc);
    const terminal = try store.failWithResult(alloc, parsed_running.value, summary.encoded, "ClusterRestorePartialFailure");
    defer alloc.free(terminal);
    try std.testing.expect(terminal.len <= max_restore_job_record_bytes);
    var parsed_terminal = try std.json.parseFromSlice(JobState, alloc, terminal, .{});
    defer parsed_terminal.deinit();
    try std.testing.expectEqual(Phase.failed, parsed_terminal.value.phase);
}

test "restore progress ranges bound maximally fragmented cluster state" {
    const alloc = std.testing.allocator;
    const range_count = max_cluster_tables_per_job / 2;
    const ranges = try alloc.alloc(TableIndexRange, range_count);
    defer alloc.free(ranges);
    for (ranges, 0..) |*range, i| {
        const index: u16 = @intCast(i * 2);
        range.* = .{ index, index };
    }
    const encoded = try encode(alloc, .{
        .format_version = restore_job_format_version,
        .job_id = 1,
        .enqueue_sequence = 1,
        .dispatch_sequence = 1,
        .scope = .cluster,
        .backup_id = "large-cluster",
        .location = "s3://archive/large-cluster",
        .connection = "archive-reader",
        .published_table_ranges = ranges,
        .completed_table_ranges = ranges,
        .idempotency_namespace = "principal:admin:cluster",
        .idempotency_key = "auto:1",
        .request_fingerprint = "fingerprint",
        .created_at_ms = 1,
        .updated_at_ms = 1,
        .expires_at_ms = std.math.maxInt(i64),
    });
    defer alloc.free(encoded);
    try std.testing.expect(encoded.len <= max_restore_job_record_bytes);
    var parsed = try std.json.parseFromSlice(JobState, alloc, encoded, .{});
    defer parsed.deinit();
    try validateProgressState(parsed.value);
    try std.testing.expectEqual(range_count, tableIndexRangeCount(parsed.value.published_table_ranges.?));
}

test "cluster restore summaries are truthful and bounded" {
    const alloc = std.testing.allocator;
    var long_name: [1024]u8 = undefined;
    @memset(&long_name, 'x');
    var tables: [10]ClusterRestoreTableResult = undefined;
    for (&tables) |*table| table.* = .{
        .name = &long_name,
        .status = "failed",
        .@"error" = "restore failed",
    };
    const detailed = try std.json.Stringify.valueAlloc(alloc, .{ .tables = &tables, .status = "failed" }, .{});
    defer alloc.free(detailed);
    var summary = try summarizeClusterResultAlloc(alloc, detailed);
    defer summary.deinit(alloc);
    try std.testing.expect(!summary.succeeded);
    try std.testing.expect(summary.encoded.len <= max_cluster_result_bytes);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, summary.encoded, .{});
    defer parsed.deinit();
    const object = parsed.value.object;
    try std.testing.expectEqualStrings("failed", object.get("status").?.string);
    try std.testing.expectEqual(@as(i64, 10), object.get("failed_table_count").?.integer);
    try std.testing.expectEqual(@as(usize, max_cluster_failure_details), object.get("failure_details").?.array.items.len);
    try std.testing.expect(object.get("failure_details_truncated").?.bool);
    try std.testing.expect(object.get("failure_details").?.array.items[0].object.get("table_name").?.string.len <= max_cluster_failure_table_name_bytes);

    var successful = try summarizeClusterResultAlloc(alloc, "{\"status\":\"triggered\",\"tables\":[{\"name\":\"docs\",\"status\":\"triggered\"},{\"name\":\"existing\",\"status\":\"skipped\"}]}");
    defer successful.deinit(alloc);
    try std.testing.expect(successful.succeeded);

    var pending = try summarizeClusterResultAlloc(alloc, "{\"tables\":[{\"name\":\"docs\",\"status\":\"durability_pending\"}]}");
    defer pending.deinit(alloc);
    try std.testing.expect(!pending.succeeded);
    try std.testing.expect(pending.durability_pending);
    var parsed_pending = try std.json.parseFromSlice(std.json.Value, alloc, pending.encoded, .{});
    defer parsed_pending.deinit();
    try std.testing.expectEqualStrings("durability_pending", parsed_pending.value.object.get("status").?.string);
}

test "restore job store rejects oversized request state" {
    var store = Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    const oversized = try std.testing.allocator.alloc(u8, max_restore_string_bytes + 1);
    defer std.testing.allocator.free(oversized);
    @memset(oversized, 'x');
    try std.testing.expectError(error.RestoreJobRecordTooLarge, store.start(std.testing.allocator, .{
        .scope = .cluster,
        .backup_id = "daily",
        .location = oversized,
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:cluster",
    }));
    var large_names_storage: [15][4000]u8 = undefined;
    var large_names: [large_names_storage.len][]const u8 = undefined;
    for (&large_names_storage, 0..) |*name, i| {
        @memset(name, 'x');
        name[0] = @intCast('a' + i);
        large_names[i] = name;
    }
    try std.testing.expectError(error.RestoreJobRecordTooLarge, store.start(std.testing.allocator, .{
        .scope = .cluster,
        .backup_id = "daily",
        .location = "s3://archive/backups",
        .connection = "archive-reader",
        .table_names = &large_names,
        .idempotency_namespace = "principal:admin:cluster",
    }));
    try std.testing.expectError(error.DuplicateRestoreTableName, store.start(std.testing.allocator, .{
        .scope = .cluster,
        .backup_id = "daily",
        .location = "s3://archive/backups",
        .connection = "archive-reader",
        .table_names = &.{ "docs", "docs" },
        .idempotency_namespace = "principal:admin:cluster",
    }));
    try std.testing.expectError(error.InvalidRestoreJobScope, store.start(std.testing.allocator, .{
        .scope = .table,
        .backup_id = "daily",
        .location = "s3://archive/backups",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:table:docs",
    }));
    try std.testing.expectError(error.InvalidRestoreJobScope, store.start(std.testing.allocator, .{
        .scope = .cluster,
        .table_name = "docs",
        .backup_id = "daily",
        .location = "s3://archive/backups",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:cluster",
    }));
    try std.testing.expectError(error.RestoreJobPersistenceUnavailable, store.start(std.testing.allocator, .{
        .scope = .cluster,
        .backup_id = "daily",
        .location = "s3://archive/backups",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:cluster",
    }));

    var no_io_store = Store.init(std.testing.allocator);
    defer no_io_store.deinit();
    try std.testing.expectError(error.AsyncRestoreUnavailable, no_io_store.start(std.testing.allocator, .{
        .scope = .cluster,
        .backup_id = "daily",
        .location = "s3://archive/backups",
        .connection = "archive-reader",
        .idempotency_namespace = "principal:admin:cluster",
    }));
}

test "restore admission recovers generated identity with explicit submission evidence" {
    const a = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(a);
    defer persistence.deinit();
    var store = Store.initWithIo(a, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    var req: StartRequest = .{ .scope = .table, .table_name = "docs", .backup_id = "daily", .location = "file:///backups", .connection = "backups", .idempotency_namespace = "phase-test", .idempotency_key = "once" };
    var submitted = false;
    req.location = "";
    try std.testing.expectError(error.RestoreJobRecordTooLarge, store.startRecoverableObserved(a, req, true, &submitted));
    try std.testing.expect(!submitted);
    try std.testing.expectEqual(@as(usize, 0), persistence.rows.count());
    req.location = "file:///backups";
    for ([_]anyerror{ error.NotLeader, error.MetadataMutationNotApplied }) |err| {
        persistence.reject_create = err;
        try std.testing.expectError(if (err == error.NotLeader) error.NotLeader else error.RestoreJobPersistenceUnavailable, store.startRecoverableObserved(a, req, true, &submitted));
        try std.testing.expect(!submitted);
        try std.testing.expectEqual(@as(usize, 0), store.unconfirmed_new_jobs);
        try std.testing.expectEqual(@as(usize, 0), persistence.rows.count());
    }
    persistence.reject_create = null;
    persistence.timeout_after_create = true;
    const uncertain = try store.startRecoverableObserved(a, req, true, &submitted);
    defer a.free(uncertain.unknown);
    try std.testing.expect(submitted and uncertain == .unknown);
    persistence.timeout_after_create = false;
    submitted = false;
    const retried = try store.startRecoverableObserved(a, req, true, &submitted);
    defer a.free(retried.accepted);
    try std.testing.expect(submitted and retried == .accepted);
    try std.testing.expectEqual(@as(usize, 1), persistence.rows.count());
}

test "restore routine mappings survive retries takeover and bind idempotency" {
    const a = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(a);
    defer persistence.deinit();
    var store = Store.initWithIo(a, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    const first: RoutineMapping = .{ .source_metadata_incarnation = "11111111111111111111111111111111", .source_routine_id = "18446744073709551615", .destination_routine_id = "9007199254740993" };
    const second: RoutineMapping = .{ .source_metadata_incarnation = "22222222222222222222222222222222", .source_routine_id = "9", .destination_routine_id = "10" };
    var request: StartRequest = .{ .scope = .cluster, .backup_id = "daily", .location = "file:///archive", .connection = "archive-reader", .idempotency_namespace = "admin", .idempotency_key = "same-request", .routine_mappings = &.{ first, second } };
    const original = try requestFingerprintAlloc(a, request);
    defer a.free(original);
    request.routine_mappings = &.{ second, first };
    const reordered = try requestFingerprintAlloc(a, request);
    defer a.free(reordered);
    try std.testing.expectEqualStrings(original, reordered);
    const created = try store.start(a, request);
    defer a.free(created);
    var parsed = try std.json.parseFromSlice(JobState, a, created, .{});
    defer parsed.deinit();
    const running = (try store.begin(a, parsed.value.job_id)).?;
    defer a.free(running);
    var started = try std.json.parseFromSlice(JobState, a, running, .{});
    defer started.deinit();
    const queued = try store.retryRunning(a, started.value, "NotLeader", 0);
    defer a.free(queued);
    var retry = try std.json.parseFromSlice(JobState, a, queued, .{});
    defer retry.deinit();
    try std.testing.expectEqual(@as(usize, 2), retry.value.routine_mappings.?.len);
    try std.testing.expectEqualStrings(second.source_routine_id, retry.value.routine_mappings.?[0].source_routine_id);
    var reopened = Store.initWithIo(a, std.testing.io);
    defer reopened.deinit();
    try reopened.attachReplicated(persistence.persistence());
    const recovered = (try reopened.load(a, parsed.value.job_id)).?;
    defer a.free(recovered);
    var state = try std.json.parseFromSlice(JobState, a, recovered, .{});
    defer state.deinit();
    try std.testing.expectEqualStrings(first.destination_routine_id, state.value.routine_mappings.?[1].destination_routine_id);
    var changed = first;
    changed.destination_routine_id = "7";
    request.routine_mappings = &.{ second, changed };
    const altered = try requestFingerprintAlloc(a, request);
    defer a.free(altered);
    try std.testing.expect(!std.mem.eql(u8, original, altered));
}

test "pinned table restore jobs retain exact input across retries" {
    const a = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(a);
    defer persistence.deinit();
    var store = Store.initWithIo(a, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    var request: StartRequest = .{
        .scope = .table,
        .table_name = "docs",
        .backup_id = "daily",
        .location = "file:///archive",
        .connection = "archive-reader",
        .idempotency_namespace = "admin",
        .idempotency_key = "retry-daily",
        .table_manifest_sha256 = &@as([64]u8, @splat('a')),
    };
    const accepted = try store.start(a, request);
    defer a.free(accepted);
    try immutable_inputs.validateReference(a, accepted, null);
    var queued = try std.json.parseFromSlice(JobState, a, accepted, .{});
    defer queued.deinit();
    const running = (try store.begin(a, queued.value.job_id)).?;
    defer a.free(running);
    try immutable_inputs.validateReference(a, running, accepted);
    var started = try std.json.parseFromSlice(JobState, a, running, .{});
    defer started.deinit();
    try std.testing.expect(started.value.canStagePinnedTable());
    var prior = started.value;
    prior.staging_attempt_id = started.value.attempt_id;
    try std.testing.expect(prior.canStagePinnedTable());
    prior = started.value;
    prior.active_table_index = 0;
    try std.testing.expect(!prior.canStagePinnedTable());
    prior = started.value;
    prior.table_manifest_sha256 = null;
    try std.testing.expect(!prior.canStagePinnedTable());
    const retry = try store.retryRunning(a, started.value, "NotLeader", 0);
    defer a.free(retry);
    try immutable_inputs.validateReference(a, retry, running);
    var reopened = Store.initWithIo(a, std.testing.io);
    defer reopened.deinit();
    try reopened.attachReplicated(persistence.persistence());
    const recovered = try reopened.start(a, request);
    defer a.free(recovered);
    var state = try std.json.parseFromSlice(JobState, a, recovered, .{});
    defer state.deinit();
    try std.testing.expectEqual(started.value.job_id, state.value.job_id);
    try std.testing.expectEqual(@as([32]u8, @splat(0xaa)), (try state.value.expectedTableManifest()).?);
    for ([_]?[]const u8{ null, &@as([64]u8, @splat('b')) }) |replacement| {
        var altered = state.value;
        altered.table_manifest_sha256 = replacement;
        if (replacement == null) altered.format_version = restore_job_format_version;
        const raw = try std.json.Stringify.valueAlloc(a, altered, .{});
        defer a.free(raw);
        try std.testing.expectError(error.CorruptRestoreJobStore, immutable_inputs.validateReference(a, raw, recovered));
        request.table_manifest_sha256 = replacement;
        try std.testing.expectError(error.IdempotencyConflict, reopened.start(a, request));
    }
    request.table_manifest_sha256 = &@as([64]u8, @splat('A'));
    try std.testing.expectError(error.InvalidRestoreJobScope, reopened.start(a, request));
}

test "native encrypted restore jobs retain immutable archive and target policy across takeover" {
    const a = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(a);
    defer persistence.deinit();
    var store = Store.initWithIo(a, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    const pin: NativeBackupBinding = .{
        .source = .{ .table_id = 9, .manifest_sha256 = @splat(12) },
        .destination_policy_id = @splat(7),
        .retention_owner = .{ .id = @splat(13), .fence = 17 },
        .manifest_policy = .{ .repository_id = @splat(4), .generation = 1, .mldsa_key_sha256 = @splat(5), .slhdsa_key_sha256 = @splat(6) },
    };
    var request: StartRequest = .{
        .scope = .table,
        .source_kind = .native_encrypted_table,
        .table_name = "restored",
        .backup_id = "daily",
        .location = "file:///archive",
        .connection = "archive-reader",
        .idempotency_namespace = "admin",
        .idempotency_key = "retry-daily",
    };
    try std.testing.expectError(error.InvalidRestoreJobScope, store.start(a, request));
    request.native_backup = pin;
    const accepted = try store.start(a, request);
    defer a.free(accepted);
    const queued = try std.json.parseFromSlice(JobState, a, accepted, .{});
    defer queued.deinit();
    try std.testing.expectEqual(native_backup_restore_job_format_version, queued.value.format_version);
    const running = (try store.begin(a, queued.value.job_id)).?;
    defer a.free(running);
    const attempt = try std.json.parseFromSlice(JobState, a, running, .{});
    defer attempt.deinit();
    try std.testing.expectEqual(pin, attempt.value.native_backup.?);
    const completed_at = attempt.value.updated_at_ms + 45;
    const published_record = try completeNativeBackupAlloc(a, running, completed_at);
    defer a.free(published_record);
    try std.testing.expect(try immutable_inputs.isCompletedNativeBackup(a, published_record));
    const durable_result = try std.json.parseFromSlice(JobState, a, published_record, .{});
    defer durable_result.deinit();
    try std.testing.expectEqual(Phase.succeeded, durable_result.value.phase);
    try std.testing.expectEqual(completed_at, durable_result.value.updated_at_ms);
    try std.testing.expectEqual(completed_at + restore_job_retention_ms, durable_result.value.expires_at_ms);
    try std.testing.expectEqual(pin, durable_result.value.native_backup.?);
    try std.testing.expectEqual(pin, durable_result.value.terminalNativeBackupLease().?);
    try std.testing.expect(containsTableIndex(durable_result.value.published_table_ranges.?, 0));
    try std.testing.expect(containsTableIndex(durable_result.value.completed_table_ranges.?, 0));
    try std.testing.expectError(error.RestoreJobFenced, completeNativeBackupAlloc(a, accepted, completed_at));
    try store.prepareReplicatedLeadership(a, 2);
    const recover = (try store.load(a, queued.value.job_id)).?;
    defer a.free(recover);
    const recovered_job = try std.json.parseFromSlice(JobState, a, recover, .{});
    defer recovered_job.deinit();
    try std.testing.expectEqual(Phase.queued, recovered_job.value.phase);
    try std.testing.expectEqual(pin, recovered_job.value.native_backup.?);
    const late_failure = try store.fail(a, attempt.value, "superseded encrypted restore attempt");
    defer a.free(late_failure);
    const still_active = try std.json.parseFromSlice(JobState, a, late_failure, .{});
    defer still_active.deinit();
    try std.testing.expectEqual(Phase.queued, still_active.value.phase);
    try std.testing.expectEqual(pin, still_active.value.native_backup.?);
    try std.testing.expect(still_active.value.terminalNativeBackupLease() == null);
    try immutable_inputs.validateReference(a, running, accepted);
    try std.testing.expectError(error.CorruptRestoreJobStore, immutable_inputs.validateReference(a, "{}", accepted));
    var different_pin = recovered_job.value;
    different_pin.native_backup.?.source.manifest_sha256[0] ^= 1;
    const replaced_pin = try encode(a, different_pin);
    defer a.free(replaced_pin);
    try std.testing.expectError(error.CorruptRestoreJobStore, immutable_inputs.validateReference(a, replaced_pin, accepted));
    different_pin.native_backup = pin;
    different_pin.native_backup.?.retention_owner.?.fence += 1;
    const replaced_owner = try encode(a, different_pin);
    defer a.free(replaced_owner);
    try std.testing.expectError(error.CorruptRestoreJobStore, immutable_inputs.validateReference(a, replaced_owner, accepted));
    var canceled_record = recovered_job.value;
    canceled_record.cancel_requested = true;
    const immutable_cancel = try encode(a, canceled_record);
    defer a.free(immutable_cancel);
    try immutable_inputs.validateReference(a, immutable_cancel, accepted);
    try std.testing.expectError(error.CorruptRestoreJobStore, immutable_inputs.validateReference(a, accepted, immutable_cancel));
    try std.testing.expectError(error.RestoreJobFenced, completeNativeBackupAlloc(a, immutable_cancel, completed_at));
    const repeated = try store.start(a, request);
    defer a.free(repeated);
    const decoded = try std.json.parseFromSlice(JobState, a, repeated, .{});
    defer decoded.deinit();
    try std.testing.expectEqual(queued.value.job_id, decoded.value.job_id);
    var concurrent = request;
    concurrent.native_backup.?.retention_owner = .{ .id = @splat(14), .fence = 19 };
    const existing_after_race = try store.start(a, concurrent);
    defer a.free(existing_after_race);
    const winner = try std.json.parseFromSlice(JobState, a, existing_after_race, .{});
    defer winner.deinit();
    try std.testing.expectEqual(queued.value.job_id, winner.value.job_id);
    try std.testing.expectEqual(pin, winner.value.native_backup.?);
    var unbound = request;
    unbound.native_backup = null;
    const replayed_without_ref = (try store.existingNativeBackupAdmission(a, unbound, pin.destination_policy_id, null)).?;
    defer a.free(replayed_without_ref);
    const replayed_job = try std.json.parseFromSlice(JobState, a, replayed_without_ref, .{});
    defer replayed_job.deinit();
    try std.testing.expectEqual(pin, replayed_job.value.native_backup.?);
    try std.testing.expectError(error.IdempotencyConflict, store.existingNativeBackupAdmission(a, unbound, @splat(21), null));
    unbound.location = "file:///different";
    try std.testing.expectError(error.IdempotencyConflict, store.existingNativeBackupAdmission(a, unbound, pin.destination_policy_id, null));
    request.native_backup.?.source.manifest_sha256[0] ^= 1;
    try std.testing.expectError(error.IdempotencyConflict, store.start(a, request));
    request.native_backup = pin;
    request.native_backup.?.destination_policy_id[0] ^= 1;
    try std.testing.expectError(error.IdempotencyConflict, store.start(a, request));
}

test "restore trigger actor incarnation survives recovery and cannot change through idempotency or destination refresh" {
    const a = std.testing.allocator;
    var persistence = TestReplicatedPersistence.init(a);
    defer persistence.deinit();
    var store = Store.initWithIo(a, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence.persistence());
    const actor: routine_mapping.Actor = .{ .username = "restore-owner", .instance = @splat(1) };
    var request: StartRequest = .{ .scope = .cluster, .backup_id = "daily", .location = "file:///archive", .connection = "archive-reader", .idempotency_namespace = "admin", .idempotency_key = "actor-request", .routine_actor = actor, .destination_authorization_principal = "basic:restore-owner" };
    const created = try store.start(a, request);
    defer a.free(created);
    var state = try std.json.parseFromSlice(JobState, a, created, .{});
    defer state.deinit();
    try std.testing.expect(actor.eql(state.value.routine_actor.?));
    var reopened = Store.initWithIo(a, std.testing.io);
    defer reopened.deinit();
    try reopened.attachReplicated(persistence.persistence());
    const recovered = (try reopened.load(a, state.value.job_id)).?;
    defer a.free(recovered);
    var durable = try std.json.parseFromSlice(JobState, a, recovered, .{});
    defer durable.deinit();
    try std.testing.expect(actor.eql(durable.value.routine_actor.?));
    const original = try requestFingerprintAlloc(a, request);
    defer a.free(original);
    request.routine_actor = .{ .username = "restore-owner", .instance = @splat(2) };
    const replacement = try requestFingerprintAlloc(a, request);
    defer a.free(replacement);
    try std.testing.expect(!std.mem.eql(u8, original, replacement));
    try std.testing.expect(!try matchesFingerprint(a, durable.value, request, replacement));
    var failed = durable.value;
    failed.phase = .failed;
    failed.last_error = "StoredDestinationAuthorizationRevoked";
    try std.testing.expect(!destinationReauthorizationMatches(failed, request));
    request.routine_actor = actor;
    try std.testing.expect(destinationReauthorizationMatches(failed, request));
    request.routine_actor = null;
    const ordinary = try requestFingerprintAlloc(a, request);
    defer a.free(ordinary);
    var legacy = durable.value;
    legacy.routine_actor = null;
    legacy.request_fingerprint = ordinary;
    request.routine_actor = actor;
    const current = try requestFingerprintAlloc(a, request);
    defer a.free(current);
    try std.testing.expect(try matchesFingerprint(a, legacy, request, current));
    // An exact legacy retry observes its original state but does not acquire
    // an executable actor through a read-only idempotency match.
    try std.testing.expect(legacy.routine_actor == null);
}

/// The immutable generation Plan owns the notices. Durable compact job records
/// retain only its exact reference; public observations may project the data.
pub fn projectTruncatePreparationResultAlloc(a: std.mem.Allocator, base_result: ?[]const u8, prepared: @import("../metadata/restore_staging.zig").TruncatePreparation, digest: [32]u8, include_notices: bool, release_after: bool) ![]u8 {
    if (prepared.format_version != 1 or prepared.vm_contract_version != @import("antfly_local_sources").sql_catalog.trigger_runtime.predecision_contract_version) return error.InvalidRestoreStaging;
    return if (include_notices) prepared.projectResultAlloc(a, base_result, digest, release_after) else prepared.projectReferenceAlloc(a, base_result, digest);
}

test "SQL prepared transaction catalog owner acknowledgements bind the exact restore attempt" {
    const a = std.testing.allocator;
    const transaction: [16]u8 = @splat(1);
    const operation: [16]u8 = @splat(2);
    const namespace = "sql-catalog:alice";
    const key = try std.fmt.allocPrint(a, "{s}:{s}", .{ std.fmt.bytesToHex(transaction, .lower), std.fmt.bytesToHex(operation, .lower) });
    defer a.free(key);
    const id = try jobIdForIdempotency(a, namespace, key);
    const stages = @import("../metadata/restore_staging.zig");
    const staging_id = try stages.idForAttempt(id, 1);
    var proof: CatalogOwnerProof = .{
        .job_id = id,
        .staging_attempt_id = @as(u64, 1),
        .staging_resolution = StagingResolution.published,
        .source_kind = SourceKind.query_population,
        .phase = Phase.running,
        .idempotency_namespace = namespace,
        .idempotency_key = key,
    };
    const running = try std.json.Stringify.valueAlloc(a, proof, .{});
    defer a.free(running);
    try std.testing.expect(!try catalogOwnerAcks(a, running, staging_id, transaction, operation, .published));
    proof.phase = .succeeded;
    const terminal = try std.json.Stringify.valueAlloc(a, proof, .{});
    defer a.free(terminal);
    try std.testing.expect(try catalogOwnerAcks(a, terminal, staging_id, transaction, operation, .published));
    try std.testing.expect(!try catalogOwnerAcks(a, terminal, try stages.idForAttempt(id, 2), transaction, operation, .published));
    try std.testing.expect(!try catalogOwnerAcks(a, terminal, staging_id, transaction, @splat(3), .published));
    try std.testing.expect(!try catalogOwnerAcks(a, terminal, staging_id, transaction, operation, .canceled));
    proof.phase = .cancelled;
    proof.staging_resolution = .canceled;
    const canceled = try std.json.Stringify.valueAlloc(a, proof, .{});
    defer a.free(canceled);
    try std.testing.expect(try catalogOwnerAcks(a, canceled, staging_id, transaction, operation, .canceled));
}

test "restore admission fences queued controls after ownership returns to the same node" {
    const a = std.testing.allocator;
    inline for (.{ .raft, .quepaxa }) |engine| {
        var persistence = TestReplicatedPersistence.init(a);
        defer persistence.deinit();
        var store = Store.initWithIo(a, std.testing.io);
        defer store.deinit();
        try store.attachReplicated(persistence.persistence());
        var owner: WorkToken = .{ .engine = engine, .group = 17, .node = 1, .generation = 7, .incarnation = @splat(1) };
        try store.prepareReplicatedAssignment(a, 7, owner);
        const req: StartRequest = .{ .scope = .table, .table_name = "docs", .backup_id = "daily", .location = "file:///backups", .connection = "backups", .idempotency_namespace = "handoff", .idempotency_key = "once" };
        const id = try jobIdForIdempotency(a, req.idempotency_namespace, req.idempotency_key.?);
        var submitted = false;
        const paused: Control = .{ .owner = owner, .submitted = &submitted };
        var expired = paused;
        expired.request.deadline_ns = 0;
        try std.testing.expectError(error.DeadlineExceeded, store.startControlled(a, req, true, expired));
        try std.testing.expectError(error.DeadlineExceeded, expired.checkLocked());
        try std.testing.expect(!submitted);
        try std.testing.expectEqual(0, persistence.rows.count());
        owner.node = 2;
        owner.generation = 8;
        try store.prepareReplicatedAssignment(a, 8, owner);
        owner.node = 1;
        owner.generation = 9;
        try store.prepareReplicatedAssignment(a, 9, owner);
        try std.testing.expectError(error.NotLeader, store.startControlled(a, req, true, paused));
        // A restored replica can reuse the generation under a new incarnation.
        owner.generation = 7;
        owner.incarnation = @splat(2);
        try store.prepareReplicatedAssignment(a, 7, owner);
        try std.testing.expectError(error.NotLeader, store.startControlled(a, req, true, paused));
        try std.testing.expect(!submitted);
        try std.testing.expectEqual(0, persistence.rows.count());
        const bytes = try store.start(a, req);
        defer a.free(bytes);
        try std.testing.expectError(error.NotLeader, store.loadAssigned(a, id, paused.owner));
        var rewrite = req;
        rewrite.source_kind = .schema_rewrite;
        try std.testing.expectError(error.NotLeader, store.existingGenerationAdmissionAssigned(a, rewrite, paused.owner));
        var native = req;
        native.source_kind = .native_encrypted_table;
        try std.testing.expectError(error.NotLeader, store.existingNativeBackupAdmission(a, native, @splat(1), paused.owner));
        try std.testing.expectError(error.NotLeader, store.cancelControlled(a, id, paused));
        expired.owner = owner;
        try std.testing.expectError(error.DeadlineExceeded, store.cancelControlled(a, id, expired));
        try std.testing.expect(!submitted);
        const record = (try store.loadAssigned(a, id, owner)).?;
        defer a.free(record);
        try std.testing.expectEqualStrings(bytes, record);
        const cancelled = (try store.cancelControlled(a, id, .{ .owner = owner, .submitted = &submitted })).?;
        defer a.free(cancelled);
        try std.testing.expect(submitted);
        try std.testing.expect(!std.mem.eql(u8, cancelled, bytes));
    }
}
