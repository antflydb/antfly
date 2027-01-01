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
const record_reader = @import("antfly-json").records;
const record_json = @import("antfly-json").internal;
const builtin = @import("builtin");
const docstore_mod = @import("antfly_local_sources").storage_docstore;
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const platform_time = @import("antfly_platform").time;
const platform_sync = @import("antfly_platform").sync;

fn testProcessId() u64 {
    std.debug.assert(builtin.is_test);
    return switch (builtin.os.tag) {
        .windows => std.os.windows.kernel32.GetCurrentProcessId(),
        else => @intCast(std.posix.system.getpid()),
    };
}

fn attachOpenedTestStore(store: *Store, alloc: std.mem.Allocator, path: []const u8) !void {
    std.debug.assert(builtin.is_test);
    const opened = try alloc.create(OpenedStore);
    errdefer alloc.destroy(opened);
    opened.* = try OpenedStore.open(alloc, path);
    errdefer opened.deinit();
    try store.attachOpenedStore(opened);
}

pub const StoreConfig = struct {
    issuer_seed: ?u52 = null,
    repair_job_store_path: ?[]const u8 = null,
    repair_job_retention_ms: ?u64 = null,
};

const workflow = @import("workflow_storage.zig");
pub const OpenedStore = workflow.OpenedStore;

pub const JobPhase = enum {
    queued,
    running,
    succeeded,
    /// The job ran every pass, but some documents still fail. Their errors
    /// are in the repair issues; running repair again retries them.
    completed_with_failures,
    /// The job itself broke: an invalid request, a stale control fence, or
    /// an unsupported control outcome.
    failed,
    cancelled,
};

pub const StartRequest = struct {
    target: []const u8 = "artifact",
    /// Durable control intent; absent for ordinary repair/rebuild jobs.
    control: ?db_mod.types.IndexRepairControl = null,
    repair_id: ?[]const u8 = null,
    kind: ?db_mod.types.ArtifactRepairKind = null,
    index: ?[]const u8 = null,
    cursor: ?[]const u8 = null,
    limit: u32 = 100,
    force: bool = false,
    advance: bool = true,
};

pub const JobState = struct {
    job_id: u64,
    attempt_id: u64 = 0,
    table_name: []const u8,
    /// Captured by the coordinator, never accepted from the public request.
    /// Older records have no proof of the original table incarnation.
    owner_table_id: ?u64 = null,
    phase: []const u8,
    repair_status: []const u8,
    target: []const u8,
    /// Durable control intent; absent for ordinary repair/rebuild jobs.
    control: ?db_mod.types.IndexRepairControl = null,
    repair_id: ?[]const u8 = null,
    kind: ?db_mod.types.ArtifactRepairKind = null,
    index: ?[]const u8 = null,
    cursor: ?[]const u8 = null,
    limit: u32,
    force: bool = false,
    auto_advance: ?bool = null,
    /// Earliest bounded page with outstanding work. A null cursor means the
    /// beginning of the table; a null observation means every prior page settled.
    pending_observation: ?struct { cursor: ?[]const u8 = null } = null,
    pending_index_groups: ?[]const u64 = null,
    observe_index_groups: ?[]const u64 = null,
    /// Parked document cursors, excluding the cursor currently being resumed.
    pending_document_pages: ?[]const []const u8 = null,
    /// Aligned with pending_document_pages. Legacy cursors are ready now.
    document_page_retry_at_millis: ?[]const u64 = null,
    resume_document_page: bool = false,
    document_page_epoch: u64 = 0,
    repair_groups: ?u64 = null,
    result: db_mod.types.ArtifactRepairResult = .{},
    last_error: ?[]const u8 = null,
    cancel_requested: bool = false,
    /// Realtime deadline because this state survives process restart.
    next_retry_at_millis: u64 = 0,
    created_at_millis: u64,
    last_updated_at_millis: u64,
    expires_at_millis: u64,
    /// Rendered only, never persisted: documents that still fail, grouped by
    /// error code from the current repair issues. Present on finished
    /// non-control jobs.
    remaining_failures: ?[]const RemainingFailure = null,
    /// True when more issues exist than the summary scanned.
    remaining_failures_truncated: ?bool = null,
};

/// One group of documents that still fail, with the operator's next step.
pub const RemainingFailure = struct {
    error_code: []const u8,
    count: u64,
    /// Highest repair attempt count among the group's documents.
    attempts: u64,
    transient: bool,
    hint: []const u8,
};

pub const RemainingFailures = struct {
    groups: []const RemainingFailure = &.{},
    truncated: bool = false,
};

/// Groups listed repair issues for a response. Allocates in `arena`, which
/// must outlive the rendered response; strings borrow from `issues`.
pub fn remainingFailuresAlloc(arena: std.mem.Allocator, issues: []const db_mod.types.ArtifactRepairIssue, truncated: bool) !RemainingFailures {
    const groups = try db_mod.types.repair_failure.groupIssuesAlloc(arena, issues);
    const out = try arena.alloc(RemainingFailure, groups.len);
    for (groups, out) |group, *slot| slot.* = .{
        .error_code = group.error_code,
        .count = group.count,
        .attempts = group.max_attempts,
        .transient = group.transient,
        .hint = if (group.transient)
            try std.fmt.allocPrint(arena, "retried within {d} repair attempt(s); run repair again", .{@max(group.max_attempts, 1)})
        else
            group.hint,
    };
    return .{ .groups = out, .truncated = truncated };
}

pub const BeginAdvanceResult = struct {
    encoded: []u8,
    started: bool,
};

const mem_backend = @import("antfly_local_sources").storage_mem_backend;

const ParkedPageKey = struct {
    const prefix = "__api_table_repair_pages__:";
    const JobEpoch = [prefix.len + 16]u8;
    const Key = [prefix.len + 40]u8;

    fn jobEpoch(job_id: u64, epoch: u64) JobEpoch {
        var out: JobEpoch = undefined;
        @memcpy(out[0..prefix.len], prefix);
        std.mem.writeInt(u64, out[prefix.len..][0..8], job_id, .big);
        std.mem.writeInt(u64, out[prefix.len + 8 ..][0..8], epoch, .big);
        return out;
    }

    fn encode(job_epoch: JobEpoch, retry_at: u64, attempt_id: u64, position: usize) Key {
        var out: Key = undefined;
        @memcpy(out[0..job_epoch.len], &job_epoch);
        std.mem.writeInt(u64, out[job_epoch.len..][0..8], retry_at, .big);
        std.mem.writeInt(u64, out[job_epoch.len + 8 ..][0..8], attempt_id, .big);
        std.mem.writeInt(u64, out[job_epoch.len + 16 ..][0..8], @intCast(position), .big);
        return out;
    }

    fn retryAt(key: []const u8) u64 {
        return std.mem.readInt(u64, key[prefix.len + 16 ..][0..8], .big);
    }
};

const MemoryParkedPages = struct {
    backend: mem_backend.Backend,
    store: docstore_mod.DocStore,
};

const ParkedPagesUpdate = struct {
    writes: std.ArrayList(docstore_mod.KVPair) = .empty,
    selected: ?docstore_mod.OwnedKVPair = null,
    pop_existing: bool = false,

    fn deinit(self: *ParkedPagesUpdate, alloc: std.mem.Allocator) void {
        for (self.writes.items) |entry| alloc.free(entry.key);
        self.writes.deinit(alloc);
        if (self.selected) |head| {
            alloc.free(head.key);
            alloc.free(head.value);
        }
    }
};

pub const Store = struct {
    const PendingMaintenanceEntry = struct {
        previous_job_id: ?u64 = null,
        next_job_id: ?u64 = null,
    };

    alloc: std.mem.Allocator,
    cfg: StoreConfig,
    // Standalone stores own their handle. A distributed issuer lends the
    // same journal to both job families, each with its own key prefixes.
    issuer: ?*workflow.IssuerJournal = null,
    opened_store: ?*OpenedStore = null,
    memory_parked_pages: ?*MemoryParkedPages = null,
    parked_page_cleanup_cursor: ?ParkedPageKey.Key = null,
    last_parked_page_cleanup_ms: u64 = 0,
    mutex: std.atomic.Mutex = .unlocked,
    jobs: std.AutoHashMapUnmanaged(u64, []u8) = .{},
    next_job_id: u64 = 1,
    last_durable_cleanup_ms: u64 = 0,
    durable_cleanup_cursor: ?[]u8 = null,
    pending_maintenance_jobs: std.AutoHashMapUnmanaged(u64, PendingMaintenanceEntry) = .empty,
    pending_maintenance_head: ?u64 = null,
    pending_maintenance_tail: ?u64 = null,
    /// Process-local round-robin cursor. Durable job state remains the source
    /// of truth; rebuilding the FIFO after restart may reset this cursor
    /// without losing work. Advancing it after every inspection prevents a
    /// backed-off head window from starving later runnable maintenance.
    pending_maintenance_scan_cursor: ?u64 = null,
    /// Corrupt maintenance records are isolated from the active scheduler
    /// namespace instead of preventing the primary API server from starting.
    /// The durable quarantine is intentionally operator-visible but is not a
    /// user-facing configuration surface.
    quarantined_record_count: u64 = 0,

    pub fn init(alloc: std.mem.Allocator, cfg: StoreConfig) Store {
        return .{
            .alloc = alloc,
            .cfg = cfg,
        };
    }

    pub fn deinit(self: *Store) void {
        var it = self.jobs.iterator();
        while (it.next()) |entry| self.alloc.free(entry.value_ptr.*);
        self.jobs.deinit(self.alloc);
        self.pending_maintenance_jobs.deinit(self.alloc);
        if (self.memory_parked_pages) |memory| {
            memory.store.close();
            memory.backend.close();
            self.alloc.destroy(memory);
        }
        if (self.durable_cleanup_cursor) |cursor| self.alloc.free(cursor);
        if (self.issuer == null) {
            if (self.opened_store) |store| {
                store.deinit();
                self.alloc.destroy(store);
            }
        }
        self.* = undefined;
    }

    fn enqueuePendingMaintenanceLocked(self: *Store, job_id: u64) !bool {
        if (self.pending_maintenance_jobs.contains(job_id)) return false;
        try self.pending_maintenance_jobs.put(self.alloc, job_id, .{ .previous_job_id = self.pending_maintenance_tail });
        if (self.pending_maintenance_tail) |tail| {
            self.pending_maintenance_jobs.getPtr(tail).?.next_job_id = job_id;
        } else {
            self.pending_maintenance_head = job_id;
        }
        self.pending_maintenance_tail = job_id;
        return true;
    }

    fn removePendingMaintenanceLocked(self: *Store, job_id: u64) void {
        const removed = self.pending_maintenance_jobs.get(job_id) orelse return;
        const removed_scan_cursor = self.pending_maintenance_scan_cursor == job_id;
        if (removed.previous_job_id) |previous| {
            self.pending_maintenance_jobs.getPtr(previous).?.next_job_id = removed.next_job_id;
        } else {
            self.pending_maintenance_head = removed.next_job_id;
        }
        if (removed.next_job_id) |next| {
            self.pending_maintenance_jobs.getPtr(next).?.previous_job_id = removed.previous_job_id;
        } else {
            self.pending_maintenance_tail = removed.previous_job_id;
        }
        _ = self.pending_maintenance_jobs.remove(job_id);
        if (removed_scan_cursor) {
            self.pending_maintenance_scan_cursor = removed.next_job_id orelse self.pending_maintenance_head;
        }
        if (self.pending_maintenance_jobs.count() == 0) self.pending_maintenance_scan_cursor = null;
    }

    /// Returns queued work or an expired running lease without consuming it.
    /// beginAdvance fences concurrent claims under the same store lock.
    pub fn nextPendingMaintenanceAlloc(self: *Store, alloc: std.mem.Allocator) !?[]u8 {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const now_ms = nowMillis();
        if (self.pending_maintenance_jobs.count() == 0) {
            self.pending_maintenance_scan_cursor = null;
            return null;
        }
        var job_id_opt = if (self.pending_maintenance_scan_cursor) |cursor|
            if (self.pending_maintenance_jobs.contains(cursor)) cursor else self.pending_maintenance_head
        else
            self.pending_maintenance_head;
        var inspected: usize = 0;
        const inspect_limit = @min(self.pending_maintenance_jobs.count(), pending_maintenance_scan_limit);
        while (job_id_opt) |job_id| {
            if (inspected >= inspect_limit) break;
            inspected += 1;
            const next_job_id = if (self.pending_maintenance_jobs.get(job_id)) |entry|
                entry.next_job_id orelse self.pending_maintenance_head
            else
                self.pending_maintenance_head;
            const encoded = (try self.loadJobLocked(job_id)) orelse {
                self.removePendingMaintenanceLocked(job_id);
                job_id_opt = if (next_job_id) |next|
                    if (self.pending_maintenance_jobs.contains(next)) next else self.pending_maintenance_head
                else
                    self.pending_maintenance_head;
                continue;
            };
            var parsed = record_json.parseFromSlice(JobState, self.alloc, encoded, .{ .ignore_unknown_fields = true }) catch |err| {
                if (err == error.OutOfMemory) return err;
                self.removePendingMaintenanceLocked(job_id);
                job_id_opt = if (next_job_id) |next|
                    if (self.pending_maintenance_jobs.contains(next)) next else self.pending_maintenance_head
                else
                    self.pending_maintenance_head;
                continue;
            };
            defer parsed.deinit();
            const running = std.mem.eql(u8, parsed.value.phase, phaseString(.running));
            if (!requiresAutomaticAdvance(parsed.value)) {
                self.removePendingMaintenanceLocked(job_id);
                job_id_opt = if (next_job_id) |next|
                    if (self.pending_maintenance_jobs.contains(next)) next else self.pending_maintenance_head
                else
                    self.pending_maintenance_head;
                continue;
            }
            self.pending_maintenance_scan_cursor = next_job_id;
            if (parsed.value.next_retry_at_millis > now_ms or
                (running and !leaseExpired(now_ms, parsed.value.last_updated_at_millis, running_lease_timeout_ms)))
            {
                job_id_opt = next_job_id;
                continue;
            }
            return try alloc.dupe(u8, encoded);
        }
        return null;
    }

    pub fn retentionMillis(self: *const Store) u64 {
        return self.cfg.repair_job_retention_ms orelse 86_400_000;
    }

    pub fn quarantinedRecordCount(self: *const Store) u64 {
        return self.quarantined_record_count;
    }

    pub fn attachRuntime(self: *Store, runtime: *@import("antfly_local_sources").storage_backend_erased.Store) !void {
        const opened = try self.alloc.create(OpenedStore);
        errdefer self.alloc.destroy(opened);
        opened.* = try OpenedStore.openRuntime(self.alloc, runtime);
        errdefer opened.deinit();
        try self.attachOpenedStore(opened);
    }

    pub fn attachOpenedStore(self: *Store, opened: *OpenedStore) !void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        if (self.issuer != null) return error.AlreadyInitialized;
        try self.attachLocked(opened);
    }

    // Called during startup, before either store accepts requests. Recover
    // previously issued work now. A fresh voter needs no new files yet.
    pub fn borrowIssuer(self: *Store, issuer: *workflow.IssuerJournal) !void {
        if (self.issuer != null or self.opened_store != null or self.jobs.count() != 0) return error.AlreadyInitialized;
        self.issuer = issuer;
        errdefer self.issuer = null;
        if (issuer.opened) |*opened| try self.attachLocked(opened);
    }

    fn attachLocked(self: *Store, opened: *OpenedStore) !void {
        if (self.opened_store != null or self.jobs.count() != 0) return error.AlreadyInitialized;
        self.opened_store = opened;
        errdefer self.opened_store = null;
        try self.recoverPersistedJobsLocked(opened);
    }

    pub fn startJob(
        self: *Store,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        req: StartRequest,
    ) ![]u8 {
        return self.startJobForTable(alloc, table_name, null, req);
    }

    pub fn startJobForTable(
        self: *Store,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        owner_table_id: ?u64,
        req: StartRequest,
    ) ![]u8 {
        try validateStartRequest(req);
        const now_ms = nowMillis();
        const reserved = try self.reserveJobId();
        const limit = if (req.limit == 0) @as(u32, 100) else req.limit;
        const encoded = try encodeState(alloc, .{
            .job_id = reserved.job_id,
            .attempt_id = 0,
            .table_name = table_name,
            .owner_table_id = owner_table_id,
            .phase = phaseString(.queued),
            .repair_status = repairStatusForPhase(.queued, false, false),
            .target = req.target,
            .auto_advance = if (req.advance) true else null,
            .control = req.control,
            .repair_id = req.repair_id,
            .kind = req.kind,
            .index = req.index,
            .cursor = req.cursor,
            .limit = limit,
            .force = req.force,
            .result = .{ .limit = limit },
            .cancel_requested = false,
            .created_at_millis = now_ms,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = now_ms + self.retentionMillis(),
        });
        errdefer alloc.free(encoded);
        try self.storeEncoded(reserved.job_id, encoded, reserved.next_job_id);
        return encoded;
    }

    pub fn loadJobAlloc(self: *Store, alloc: std.mem.Allocator, job_id: u64) !?[]u8 {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const body = (try self.loadJobLocked(job_id)) orelse return null;
        return try alloc.dupe(u8, body);
    }

    pub fn markPhase(
        self: *Store,
        alloc: std.mem.Allocator,
        previous: JobState,
        phase: JobPhase,
        last_error: ?[]const u8,
    ) ![]u8 {
        const now_ms = nowMillis();
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const current_encoded = (try self.loadJobLocked(previous.job_id)) orelse return error.NotFound;
        var parsed_current = try record_json.parseFromSlice(JobState, self.alloc, current_encoded, .{ .ignore_unknown_fields = true });
        defer parsed_current.deinit();
        const current = parsed_current.value;
        if (!jobStateTransitionTokenMatches(current, previous)) {
            return try alloc.dupe(u8, current_encoded);
        }
        if (phase == .cancelled and requiresDurableCancel(current)) {
            const encoded = try encodeState(alloc, .{
                .job_id = current.job_id,
                .attempt_id = current.attempt_id,
                .table_name = current.table_name,
                .owner_table_id = current.owner_table_id,
                .phase = phaseString(.queued),
                .repair_status = repairStatusForPhase(.queued, true, true),
                .target = current.target,
                .auto_advance = current.auto_advance,
                .pending_observation = current.pending_observation,
                .pending_index_groups = current.pending_index_groups,
                .observe_index_groups = current.observe_index_groups,
                .pending_document_pages = null,
                .document_page_retry_at_millis = null,
                .resume_document_page = false,
                .document_page_epoch = current.document_page_epoch,
                .repair_groups = current.repair_groups,
                .control = current.control,
                .repair_id = current.repair_id,
                .kind = current.kind,
                .index = current.index,
                .cursor = null,
                .limit = current.limit,
                .force = false,
                .result = current.result,
                .last_error = "cancel_pending",
                .cancel_requested = true,
                .created_at_millis = current.created_at_millis,
                .last_updated_at_millis = now_ms,
                .expires_at_millis = now_ms + self.retentionMillis(),
            });
            errdefer alloc.free(encoded);
            try self.storeEncodedLocked(current.job_id, encoded, null);
            return encoded;
        }
        const cancel_requested = phase == .cancelled or previous.cancel_requested or current.cancel_requested;

        const encoded = try encodeState(alloc, .{
            .job_id = previous.job_id,
            .attempt_id = previous.attempt_id,
            .table_name = previous.table_name,
            .owner_table_id = previous.owner_table_id,
            .phase = phaseString(phase),
            .repair_status = repairStatusForPhase(phase, previous.result.has_more, previous.result.debt_remaining),
            .target = previous.target,
            .auto_advance = previous.auto_advance,
            .pending_observation = previous.pending_observation,
            .pending_index_groups = previous.pending_index_groups,
            .observe_index_groups = previous.observe_index_groups,
            .pending_document_pages = previous.pending_document_pages,
            .document_page_retry_at_millis = previous.document_page_retry_at_millis,
            .resume_document_page = previous.resume_document_page,
            .document_page_epoch = previous.document_page_epoch,
            .repair_groups = previous.repair_groups,
            .control = previous.control,
            .repair_id = previous.repair_id,
            .kind = previous.kind,
            .index = previous.index,
            .cursor = previous.cursor,
            .limit = previous.limit,
            .force = previous.force,
            .result = previous.result,
            .last_error = last_error,
            .cancel_requested = cancel_requested,
            .created_at_millis = previous.created_at_millis,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = now_ms + self.retentionMillis(),
        });
        errdefer alloc.free(encoded);
        try self.storeEncodedLocked(previous.job_id, encoded, null);
        return encoded;
    }

    /// Returns an operationally interrupted attempt to the durable queue.
    /// Invalid requests use `markPhase(.failed)`; ownership, routing, storage,
    /// and BackendRuntime availability failures use this bounded backoff path.
    pub fn recordRetryableFailure(
        self: *Store,
        alloc: std.mem.Allocator,
        previous: JobState,
        last_error: []const u8,
    ) ![]u8 {
        const now_ms = nowMillis();
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const current_encoded = (try self.loadJobLocked(previous.job_id)) orelse return error.NotFound;
        var parsed_current = try record_json.parseFromSlice(JobState, self.alloc, current_encoded, .{ .ignore_unknown_fields = true });
        defer parsed_current.deinit();
        const current = parsed_current.value;
        if (!jobStateTransitionTokenMatches(current, previous) or isTerminalPhase(current.phase)) {
            return try alloc.dupe(u8, current_encoded);
        }

        const durable_cancel = requiresDurableCancel(current);
        const phase: JobPhase = if (current.cancel_requested and !durable_cancel) .cancelled else .queued;
        const encoded = try encodeState(alloc, .{
            .job_id = current.job_id,
            .attempt_id = current.attempt_id,
            .table_name = current.table_name,
            .owner_table_id = current.owner_table_id,
            .phase = phaseString(phase),
            .repair_status = repairStatusForPhase(phase, true, true),
            .target = current.target,
            .auto_advance = current.auto_advance,
            .pending_observation = current.pending_observation,
            .pending_index_groups = current.pending_index_groups,
            .observe_index_groups = current.observe_index_groups,
            .pending_document_pages = current.pending_document_pages,
            .document_page_retry_at_millis = current.document_page_retry_at_millis,
            .resume_document_page = current.resume_document_page,
            .document_page_epoch = current.document_page_epoch,
            .repair_groups = current.repair_groups,
            .control = current.control,
            .repair_id = current.repair_id,
            .kind = current.kind,
            .index = current.index,
            .cursor = current.cursor,
            .limit = current.limit,
            .force = if (durable_cancel) false else current.force,
            .result = current.result,
            .last_error = last_error,
            .cancel_requested = current.cancel_requested,
            .next_retry_at_millis = now_ms +| retryDelayMs(current.job_id, current.attempt_id),
            .created_at_millis = current.created_at_millis,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = now_ms + self.retentionMillis(),
        });
        errdefer alloc.free(encoded);
        try self.storeEncodedLocked(current.job_id, encoded, null);
        return encoded;
    }

    pub fn recordPass(
        self: *Store,
        alloc: std.mem.Allocator,
        previous_state: JobState,
        pass_result: db_mod.types.ArtifactRepairResult,
    ) ![]u8 {
        var previous = previous_state;
        var pass = pass_result;
        if (pass.observation_changed) {
            // Durable repair intents survive a routing change. Rediscover the
            // current groups without force so a completed rebuild stays put.
            previous.pending_observation = null;
            previous.pending_index_groups = null;
            previous.observe_index_groups = null;
            previous.pending_document_pages = null;
            previous.document_page_retry_at_millis = null;
            previous.resume_document_page = false;
            previous.document_page_epoch = std.math.add(u64, previous.document_page_epoch, 1) catch return error.InvalidRepairJobState;
            previous.cursor = null;
            // Failures from the retired topology cannot describe the current
            // traversal. Recount debt from the groups the restarted job sees.
            previous.result.failed = 0;
            previous.result.unsupported = 0;
            previous.result.missing_source_docs = 0;
            previous.result.terminal_error = null;
            pass.terminal_error = null;
            pass.failed = 0;
            pass.unsupported = 0;
            pass.missing_source_docs = 0;
            pass.pending_index_groups = null;
            pass.pending_document_pages = null;
            pass.has_more = true;
            pass.next_cursor = null;
            pass.in_progress = 1;
            pass.debt_remaining = true;
        }
        var pending_groups: std.ArrayList(u64) = .empty;
        defer pending_groups.deinit(alloc);
        if (previous.pending_index_groups) |groups| try pending_groups.appendSlice(alloc, groups);
        if (pass.pending_index_groups) |groups| {
            for (groups) |group| {
                if (std.mem.indexOfScalar(u64, pending_groups.items, group) == null) try pending_groups.append(alloc, group);
            }
        }
        const now_ms = nowMillis();
        const tracks_groups = pass.pending_index_groups != null or previous.observe_index_groups != null or previous.pending_index_groups != null;
        var pending_observation = previous.pending_observation;
        const stationary_page = pass.has_more and std.mem.eql(u8, previous.cursor orelse "", pass.next_cursor orelse "");
        if (!tracks_groups and previous.control == null and pass.in_progress != 0 and !stationary_page and pending_observation == null) {
            pending_observation = .{ .cursor = previous.cursor };
        }
        const revisit = !pass.has_more and pending_observation != null;
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const current_encoded = (try self.loadJobLocked(previous.job_id)) orelse return error.NotFound;
        var parsed_current = try record_json.parseFromSlice(JobState, self.alloc, current_encoded, .{ .ignore_unknown_fields = true });
        defer parsed_current.deinit();
        const current = parsed_current.value;
        if (!jobStateTransitionTokenMatches(current, previous_state)) return try alloc.dupe(u8, current_encoded);

        var parked: ParkedPagesUpdate = .{};
        defer parked.deinit(alloc);
        if (!current.cancel_requested and !pass.observation_changed) {
            try self.prepareParkedPagesLocked(alloc, previous, pass, now_ms, !pass.has_more and !revisit, &parked);
        }
        const resume_document_page = parked.selected != null;
        const document_retry_at = if (parked.selected) |head| ParkedPageKey.retryAt(head.key) else 0;
        const document_cursor: ?[]const u8 = if (parked.selected) |head| head.value else null;
        const observe_groups = !pass.has_more and !revisit and !resume_document_page and pending_groups.items.len != 0;
        const rewind_cursor = if (revisit) blk: {
            const cursor = pending_observation.?.cursor orelse break :blk null;
            break :blk try alloc.dupe(u8, cursor);
        } else null;
        defer if (rewind_cursor) |cursor| alloc.free(cursor);
        const next_cursor = if (revisit or observe_groups) rewind_cursor else if (resume_document_page) document_cursor else pass.next_cursor;

        var total = previous.result;
        total.scanned +|= pass.scanned;
        total.groups_scanned +|= pass.groups_scanned;
        total.reprocessed +|= pass.reprocessed;
        total.repaired +|= pass.repaired;
        // A parked local page contributes outcomes only when it advances.
        // This also covers older shard readers that still return provisional
        // failures alongside a stationary cursor.
        const settled_page = !stationary_page or pass.in_progress == 0 or previous.control != null;
        if (settled_page) {
            total.missing_source_docs +|= pass.missing_source_docs;
            total.failed +|= pass.failed;
            total.unsupported +|= pass.unsupported;
        }
        // Pending work is a snapshot of this bounded pass for every target.
        // Artifact jobs also poll durable provider submissions; accumulating
        // these gauges counts the same queued source on every observation and
        // leaves stale pending work even after successful publication.
        // Earlier-page failures remain represented by cumulative work counts,
        // debt_remaining and the authoritative remaining_failures summary.
        total.unresolved = pass.unresolved;
        total.in_progress = pass.in_progress;
        total.document_replay_in_progress = pass.document_replay_in_progress;
        total.indexes_rebuilt +|= pass.indexes_rebuilt;
        // These are job-level state gauges for the one named index, not work
        // counters. A bounded retry may observe the same index repeatedly;
        // preserve whether it was degraded at any pass boundary and expose the
        // latest post-pass state instead of accumulating repeated observations.
        total.indexes_degraded_before = @max(total.indexes_degraded_before, pass.indexes_degraded_before);
        total.indexes_degraded_after = pass.indexes_degraded_after;
        total.controls_applied +|= pass.controls_applied;
        total.limit = pass.limit;
        total.has_more = pass.has_more or revisit or observe_groups or resume_document_page;
        // A later page may succeed while documents on an earlier page still
        // failed. Keep that outcome when the traversal reaches its last page.
        total.debt_remaining = pass.debt_remaining or pending_observation != null or pending_groups.items.len != 0 or resume_document_page or parked.writes.items.len != 0 or (previous.control == null and
            (total.failed != 0 or total.unsupported != 0 or total.missing_source_docs != 0));
        total.next_cursor = if (next_cursor) |value| @constCast(value) else null;
        total.pending_index_groups = null;
        total.pending_document_pages = null;
        if (settled_page) if (pass.terminal_error) |reason| {
            total.terminal_error = reason;
        };

        // A failed source or shard must not finish the job while another
        // rebuild or provider submission still has work in progress.
        const retryable_in_progress = previous.control == null and pass.in_progress != 0;
        // A successful pause/cancel intentionally leaves repair debt. Job
        // completion describes the control traversal, not index readiness.
        const failed_debt = if (previous.control != null)
            pass.failed != 0 or pass.unsupported != 0 or pass.missing_source_docs != 0
        else
            total.debt_remaining;
        const phase: JobPhase = if (previous.cancel_requested)
            .cancelled
        else if (total.has_more)
            .queued
        else if (failed_debt)
            // Remaining document failures are a repair outcome, not a broken
            // job. A control job that leaves failed debt did break.
            if (previous.control == null) .completed_with_failures else .failed
        else
            .succeeded;
        const last_error: ?[]const u8 = if (phase == .cancelled)
            "cancel_requested"
        else if (total.failed != 0 and previous.control == null)
            total.terminal_error orelse previous.last_error
        else if (phase == .failed)
            "repair_debt_remaining"
        else
            null;

        if (requiresDurableCancel(current)) {
            const encoded = try encodeState(alloc, .{
                .job_id = current.job_id,
                .attempt_id = current.attempt_id,
                .table_name = current.table_name,
                .owner_table_id = current.owner_table_id,
                .phase = phaseString(.queued),
                .repair_status = repairStatusForPhase(.queued, true, true),
                .target = current.target,
                .auto_advance = current.auto_advance,
                .pending_observation = current.pending_observation,
                .pending_index_groups = current.pending_index_groups,
                .observe_index_groups = current.observe_index_groups,
                .pending_document_pages = null,
                .document_page_retry_at_millis = null,
                .resume_document_page = false,
                .document_page_epoch = current.document_page_epoch,
                .repair_groups = current.repair_groups,
                .control = current.control,
                .repair_id = current.repair_id,
                .kind = current.kind,
                .index = current.index,
                .cursor = null,
                .limit = current.limit,
                .force = false,
                .result = total,
                .last_error = "cancel_pending",
                .cancel_requested = true,
                .created_at_millis = current.created_at_millis,
                .last_updated_at_millis = now_ms,
                .expires_at_millis = now_ms + self.retentionMillis(),
            });
            errdefer alloc.free(encoded);
            try self.storeEncodedLocked(current.job_id, encoded, null);
            return encoded;
        }
        const cancel_requested = previous.cancel_requested or current.cancel_requested;
        const final_phase: JobPhase = if (cancel_requested) .cancelled else phase;
        const final_last_error: ?[]const u8 = if (final_phase == .cancelled) "cancel_requested" else last_error;

        const encoded = try encodeState(alloc, .{
            .job_id = previous.job_id,
            .attempt_id = previous.attempt_id,
            .table_name = previous.table_name,
            .owner_table_id = previous.owner_table_id,
            .phase = phaseString(final_phase),
            .repair_status = repairStatusForPhase(final_phase, total.has_more, total.debt_remaining),
            .target = previous.target,
            .auto_advance = previous.auto_advance,
            .pending_observation = if (final_phase == .queued and !revisit) pending_observation else null,
            .pending_index_groups = if (final_phase == .queued and !observe_groups and pending_groups.items.len != 0) pending_groups.items else null,
            .observe_index_groups = if (final_phase != .queued) null else if (observe_groups) pending_groups.items else previous.observe_index_groups,
            .resume_document_page = final_phase == .queued and resume_document_page,
            .document_page_epoch = previous.document_page_epoch,
            .repair_groups = pass.repair_groups orelse previous.repair_groups,
            .control = previous.control,
            .repair_id = previous.repair_id,
            .kind = previous.kind,
            .index = previous.index,
            .cursor = next_cursor,
            .limit = previous.limit,
            // Force is an edge-triggered dispatch policy. Keep it only while a
            // bounded table cursor has more groups that have not yet received
            // the generation request. Observation passes must never create a
            // second generation after the first one completes.
            .force = previous.force and pass.has_more,
            .result = total,
            .last_error = final_last_error,
            .cancel_requested = cancel_requested,
            .next_retry_at_millis = if (previous.auto_advance != true or final_phase != .queued)
                0
            else if (resume_document_page)
                document_retry_at
            else if (revisit or observe_groups or (retryable_in_progress and stationary_page))
                now_ms +| repairObservationDelayMs(previous.job_id)
            else
                0,
            .created_at_millis = previous.created_at_millis,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = now_ms + self.retentionMillis(),
        });
        errdefer alloc.free(encoded);
        try self.storeEncodedWithParkedPagesLocked(previous.job_id, encoded, null, &parked);
        return encoded;
    }

    pub fn beginAdvance(self: *Store, alloc: std.mem.Allocator, expected: JobState) !BeginAdvanceResult {
        const now_ms = nowMillis();
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const current_encoded = (try self.loadJobLocked(expected.job_id)) orelse return error.NotFound;
        var parsed_current = try record_json.parseFromSlice(JobState, self.alloc, current_encoded, .{ .ignore_unknown_fields = true });
        defer parsed_current.deinit();
        const current = parsed_current.value;
        if (isTerminalPhase(current.phase)) {
            return .{ .encoded = try alloc.dupe(u8, current_encoded), .started = false };
        }
        const is_running = std.mem.eql(u8, current.phase, phaseString(.running));
        const running_expired = is_running and leaseExpired(now_ms, current.last_updated_at_millis, running_lease_timeout_ms);
        if (current.cancel_requested and !requiresDurableCancel(current) and (!is_running or running_expired)) {
            return .{ .encoded = try self.encodeCancelledCurrentLocked(alloc, current, now_ms), .started = false };
        }
        if (is_running and !running_expired) {
            return .{ .encoded = try alloc.dupe(u8, current_encoded), .started = false };
        }
        if (!is_running and current.next_retry_at_millis > now_ms) {
            return .{ .encoded = try alloc.dupe(u8, current_encoded), .started = false };
        }
        if (!jobStateTransitionTokenMatches(current, expected)) {
            return .{ .encoded = try alloc.dupe(u8, current_encoded), .started = false };
        }

        const encoded = try encodeState(alloc, .{
            .job_id = current.job_id,
            .attempt_id = current.attempt_id +| 1,
            .table_name = current.table_name,
            .owner_table_id = current.owner_table_id,
            .phase = phaseString(.running),
            .repair_status = repairStatusForPhase(.running, current.result.has_more, current.result.debt_remaining),
            .target = current.target,
            .auto_advance = current.auto_advance,
            .pending_observation = current.pending_observation,
            .pending_index_groups = current.pending_index_groups,
            .observe_index_groups = current.observe_index_groups,
            .pending_document_pages = current.pending_document_pages,
            .document_page_retry_at_millis = current.document_page_retry_at_millis,
            .resume_document_page = current.resume_document_page,
            .document_page_epoch = current.document_page_epoch,
            .repair_groups = current.repair_groups,
            .control = current.control,
            .repair_id = current.repair_id,
            .kind = current.kind,
            .index = current.index,
            .cursor = current.cursor,
            .limit = current.limit,
            .force = current.force,
            .result = current.result,
            .last_error = current.last_error,
            .cancel_requested = current.cancel_requested,
            .next_retry_at_millis = 0,
            .created_at_millis = current.created_at_millis,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = now_ms + self.retentionMillis(),
        });
        errdefer alloc.free(encoded);
        try self.storeEncodedLocked(current.job_id, encoded, null);
        return .{ .encoded = encoded, .started = true };
    }

    pub fn heartbeatRunning(
        self: *Store,
        alloc: std.mem.Allocator,
        job_id: u64,
        attempt_id: u64,
    ) !void {
        const now_ms = nowMillis();
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const current_encoded = (try self.loadJobLocked(job_id)) orelse return error.NotFound;
        var parsed_current = try record_json.parseFromSlice(JobState, self.alloc, current_encoded, .{ .ignore_unknown_fields = true });
        defer parsed_current.deinit();
        const current = parsed_current.value;
        if (!std.mem.eql(u8, current.phase, phaseString(.running))) return;
        if (current.attempt_id != attempt_id) return;

        const encoded = try encodeState(alloc, .{
            .job_id = current.job_id,
            .attempt_id = current.attempt_id,
            .table_name = current.table_name,
            .owner_table_id = current.owner_table_id,
            .phase = current.phase,
            .repair_status = current.repair_status,
            .target = current.target,
            .auto_advance = current.auto_advance,
            .pending_observation = current.pending_observation,
            .pending_index_groups = current.pending_index_groups,
            .observe_index_groups = current.observe_index_groups,
            .pending_document_pages = current.pending_document_pages,
            .document_page_retry_at_millis = current.document_page_retry_at_millis,
            .resume_document_page = current.resume_document_page,
            .document_page_epoch = current.document_page_epoch,
            .repair_groups = current.repair_groups,
            .control = current.control,
            .repair_id = current.repair_id,
            .kind = current.kind,
            .index = current.index,
            .cursor = current.cursor,
            .limit = current.limit,
            .force = current.force,
            .result = current.result,
            .last_error = current.last_error,
            .cancel_requested = current.cancel_requested,
            .created_at_millis = current.created_at_millis,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = now_ms + self.retentionMillis(),
        });
        defer alloc.free(encoded);
        try self.storeEncodedLocked(current.job_id, encoded, null);
    }

    pub fn requestCancel(self: *Store, alloc: std.mem.Allocator, expected: JobState) ![]u8 {
        const now_ms = nowMillis();
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const current_encoded = (try self.loadJobLocked(expected.job_id)) orelse return error.NotFound;
        var parsed_current = try record_json.parseFromSlice(JobState, self.alloc, current_encoded, .{ .ignore_unknown_fields = true });
        defer parsed_current.deinit();
        const current = parsed_current.value;
        if (isTerminalPhase(current.phase)) return try alloc.dupe(u8, current_encoded);
        if (!std.mem.eql(u8, current.table_name, expected.table_name)) return error.NotFound;
        if (current.cancel_requested) return try alloc.dupe(u8, current_encoded);

        const durable_cancel = current.control == null and std.mem.eql(u8, current.target, "index") and current.index != null;
        const phase: JobPhase = if (std.mem.eql(u8, current.phase, phaseString(.running)))
            .running
        else if (durable_cancel)
            .queued
        else
            .cancelled;
        const encoded = try encodeState(alloc, .{
            .job_id = current.job_id,
            .attempt_id = current.attempt_id,
            .table_name = current.table_name,
            .owner_table_id = current.owner_table_id,
            .phase = phaseString(phase),
            .repair_status = repairStatusForPhase(phase, current.result.has_more, current.result.debt_remaining),
            .target = current.target,
            .auto_advance = current.auto_advance,
            .pending_observation = current.pending_observation,
            .pending_index_groups = current.pending_index_groups,
            .observe_index_groups = current.observe_index_groups,
            .pending_document_pages = if (durable_cancel) null else current.pending_document_pages,
            .document_page_retry_at_millis = if (durable_cancel) null else current.document_page_retry_at_millis,
            .resume_document_page = !durable_cancel and current.resume_document_page,
            .document_page_epoch = current.document_page_epoch,
            .repair_groups = current.repair_groups,
            .control = current.control,
            .repair_id = current.repair_id,
            .kind = current.kind,
            .index = current.index,
            // Cancellation must revisit the whole table. Groups before the
            // current repair cursor may already own an active generation.
            .cursor = if (durable_cancel) null else current.cursor,
            .limit = current.limit,
            .force = if (durable_cancel) false else current.force,
            .result = current.result,
            .last_error = "cancel_requested",
            .cancel_requested = true,
            .created_at_millis = current.created_at_millis,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = now_ms + self.retentionMillis(),
        });
        errdefer alloc.free(encoded);
        try self.storeEncodedLocked(current.job_id, encoded, null);
        return encoded;
    }

    /// Records one bounded traversal that durably pauses every affected index
    /// intent and cancels any active attempt. Cancellation becomes terminal
    /// only after the table cursor has covered all groups.
    pub fn recordDurableCancelPass(
        self: *Store,
        alloc: std.mem.Allocator,
        previous: JobState,
        pass: db_mod.types.ArtifactRepairResult,
    ) ![]u8 {
        const now_ms = nowMillis();
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const current_encoded = (try self.loadJobLocked(previous.job_id)) orelse return error.NotFound;
        var parsed_current = try record_json.parseFromSlice(JobState, self.alloc, current_encoded, .{ .ignore_unknown_fields = true });
        defer parsed_current.deinit();
        const current = parsed_current.value;
        if (!jobStateTransitionTokenMatches(current, previous)) return try alloc.dupe(u8, current_encoded);

        var total = current.result;
        total.scanned +|= pass.scanned;
        total.groups_scanned +|= pass.groups_scanned;
        total.controls_applied +|= pass.controls_applied;
        total.unresolved = pass.unresolved;
        total.in_progress = pass.in_progress;
        total.limit = pass.limit;
        total.has_more = pass.has_more or pass.observation_changed;
        total.debt_remaining = total.has_more;
        total.next_cursor = if (pass.observation_changed) null else pass.next_cursor;
        const phase: JobPhase = if (total.has_more) .queued else .cancelled;
        const encoded = try encodeState(alloc, .{
            .job_id = current.job_id,
            .attempt_id = current.attempt_id,
            .table_name = current.table_name,
            .owner_table_id = current.owner_table_id,
            .phase = phaseString(phase),
            .repair_status = repairStatusForPhase(phase, total.has_more, total.has_more),
            .target = current.target,
            .auto_advance = current.auto_advance,
            .pending_observation = current.pending_observation,
            .pending_index_groups = current.pending_index_groups,
            .observe_index_groups = current.observe_index_groups,
            .pending_document_pages = current.pending_document_pages,
            .document_page_retry_at_millis = current.document_page_retry_at_millis,
            .resume_document_page = current.resume_document_page,
            .document_page_epoch = current.document_page_epoch,
            .repair_groups = pass.repair_groups orelse current.repair_groups,
            .control = current.control,
            .repair_id = current.repair_id,
            .kind = current.kind,
            .index = current.index,
            .cursor = total.next_cursor,
            .limit = current.limit,
            .force = false,
            .result = total,
            .last_error = if (total.has_more) "cancel_pending" else "cancel_requested",
            .cancel_requested = true,
            .created_at_millis = current.created_at_millis,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = now_ms + self.retentionMillis(),
        });
        errdefer alloc.free(encoded);
        try self.storeEncodedLocked(current.job_id, encoded, null);
        return encoded;
    }

    pub fn cleanupExpiredJobs(self: *Store) void {
        const now_ms = nowMillis();
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        var expired = std.ArrayListUnmanaged(u64).empty;
        defer expired.deinit(self.alloc);
        var it = self.jobs.iterator();
        while (it.next()) |entry| {
            var parsed = record_json.parseFromSlice(JobState, self.alloc, entry.value_ptr.*, .{ .ignore_unknown_fields = true }) catch continue;
            defer parsed.deinit();
            if (requiresAutomaticAdvance(parsed.value)) continue;
            if (parsed.value.expires_at_millis == 0 or parsed.value.expires_at_millis > now_ms) continue;
            expired.append(self.alloc, entry.key_ptr.*) catch continue;
        }
        var durable_delete_keys = std.ArrayListUnmanaged([]const u8).empty;
        defer {
            for (durable_delete_keys.items) |key| self.alloc.free(key);
            durable_delete_keys.deinit(self.alloc);
        }
        if (self.opened_store) |opened| durable_cleanup: {
            if (!self.shouldRunDurableCleanupLocked(now_ms)) break :durable_cleanup;
            self.last_durable_cleanup_ms = now_ms;

            const durable_results = opened.docstore.scanPrefixPage(
                self.alloc,
                job_key_prefix,
                self.durable_cleanup_cursor,
                durable_cleanup_scan_limit,
            ) catch break :durable_cleanup;
            defer docstore_mod.DocStore.freeResults(self.alloc, durable_results);
            defer self.advanceDurableCleanupCursorLocked(durable_results);

            for (durable_results) |kv| {
                var parsed = record_json.parseFromSlice(JobState, self.alloc, kv.value, .{ .ignore_unknown_fields = true }) catch continue;
                defer parsed.deinit();
                if (requiresAutomaticAdvance(parsed.value)) continue;
                if (parsed.value.expires_at_millis == 0 or parsed.value.expires_at_millis > now_ms) continue;
                expired.append(self.alloc, parsed.value.job_id) catch continue;
                const delete_key = self.alloc.dupe(u8, kv.key) catch continue;
                durable_delete_keys.append(self.alloc, delete_key) catch {
                    self.alloc.free(delete_key);
                    continue;
                };
                const active_key = activeJobKey(self.alloc, parsed.value.job_id) catch continue;
                durable_delete_keys.append(self.alloc, active_key) catch {
                    self.alloc.free(active_key);
                    continue;
                };
            }
        }
        if (durable_delete_keys.items.len > 0) {
            if (self.opened_store) |opened| opened.docstore.putBatch(&.{}, durable_delete_keys.items) catch {};
        }
        for (expired.items) |job_id| {
            self.removePendingMaintenanceLocked(job_id);
            if (self.jobs.fetchRemove(job_id)) |removed| self.alloc.free(removed.value);
        }
        if (self.last_parked_page_cleanup_ms == 0 or now_ms >= self.last_parked_page_cleanup_ms +| durable_cleanup_interval_ms) {
            self.cleanupParkedPagesLocked() catch |err| {
                std.log.warn("repair parked page cleanup deferred: {s}", .{@errorName(err)});
                return;
            };
            self.last_parked_page_cleanup_ms = now_ms;
        }
    }

    // A topology reset changes the epoch in the same commit as the job
    // cursor. Retired epochs and cancelled jobs are reclaimed incrementally.
    fn cleanupParkedPagesLocked(self: *Store) !void {
        const queue = self.parkedStoreLocked() orelse return;
        const keys = try queue.scanPrefixKeysPage(self.alloc, ParkedPageKey.prefix, if (self.parked_page_cleanup_cursor) |*key| key else null, durable_cleanup_scan_limit);
        defer {
            for (keys) |key| self.alloc.free(key);
            self.alloc.free(keys);
        }
        var deletes: [durable_cleanup_scan_limit][]const u8 = undefined;
        var count: usize = 0;
        var previous_job_id: ?u64 = null;
        var live_epoch: ?u64 = null;
        for (keys) |key| {
            const prefix_len = ParkedPageKey.prefix.len;
            const stale = blk: {
                if (key.len != @sizeOf(ParkedPageKey.Key)) break :blk true;
                const job_id = std.mem.readInt(u64, key[prefix_len..][0..8], .big);
                const epoch = std.mem.readInt(u64, key[prefix_len + 8 ..][0..8], .big);
                if (previous_job_id == null or previous_job_id.? != job_id) {
                    previous_job_id = job_id;
                    live_epoch = null;
                    if (try self.loadJobLocked(job_id)) |encoded| {
                        var parsed = try record_json.parseFromSlice(JobState, self.alloc, encoded, .{ .ignore_unknown_fields = true });
                        defer parsed.deinit();
                        if (!parsed.value.cancel_requested and !isTerminalPhase(parsed.value.phase))
                            live_epoch = parsed.value.document_page_epoch;
                    }
                }
                break :blk live_epoch == null or live_epoch.? != epoch;
            };
            if (stale) {
                deletes[count] = key;
                count += 1;
            }
        }
        if (count != 0) try queue.putBatch(&.{}, deletes[0..count]);
        self.parked_page_cleanup_cursor = null;
        if (keys.len == durable_cleanup_scan_limit) {
            const last = keys[keys.len - 1];
            if (last.len == @sizeOf(ParkedPageKey.Key)) self.parked_page_cleanup_cursor = last[0..@sizeOf(ParkedPageKey.Key)].*;
        }
    }

    fn shouldRunDurableCleanupLocked(self: *Store, now_ms: u64) bool {
        return self.last_durable_cleanup_ms == 0 or
            now_ms >= self.last_durable_cleanup_ms +| durable_cleanup_interval_ms;
    }

    fn advanceDurableCleanupCursorLocked(self: *Store, durable_results: []const docstore_mod.OwnedKVPair) void {
        if (durable_results.len == durable_cleanup_scan_limit) {
            const next = self.alloc.dupe(u8, durable_results[durable_results.len - 1].key) catch return;
            if (self.durable_cleanup_cursor) |old| self.alloc.free(old);
            self.durable_cleanup_cursor = next;
            return;
        }
        if (self.durable_cleanup_cursor) |old| {
            self.alloc.free(old);
            self.durable_cleanup_cursor = null;
        }
    }

    pub fn storeEncodedForTest(self: *Store, job_id: u64, encoded: []const u8) !void {
        std.debug.assert(@import("builtin").is_test);
        try self.storeEncoded(job_id, encoded, null);
    }

    fn reserveJobId(self: *Store) !workflow.ReservedJobId {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        if (self.issuer) |issuer| {
            if (self.opened_store == null) try self.attachLocked(try issuer.ensureOpen());
        }
        return workflow.reserveJobId(&self.next_job_id, self.cfg.issuer_seed);
    }

    fn storeEncoded(self: *Store, job_id: u64, encoded: []const u8, next_job_id: ?u64) !void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        try self.storeEncodedLocked(job_id, encoded, next_job_id);
    }

    fn parkedStoreLocked(self: *Store) ?*docstore_mod.DocStore {
        if (self.opened_store) |opened| return opened.docstore;
        return if (self.memory_parked_pages) |memory| &memory.store else null;
    }

    fn ensureParkedStoreLocked(self: *Store) !*docstore_mod.DocStore {
        if (self.parkedStoreLocked()) |store| return store;
        const memory = try self.alloc.create(MemoryParkedPages);
        errdefer self.alloc.destroy(memory);
        memory.backend = mem_backend.Backend.init(self.alloc, .{});
        errdefer memory.backend.close();
        memory.store = try docstore_mod.DocStore.openRuntime(self.alloc, try memory.backend.runtimeStore(self.alloc, .{}));
        self.memory_parked_pages = memory;
        return &memory.store;
    }

    fn prepareParkedPagesLocked(self: *Store, alloc: std.mem.Allocator, previous: JobState, pass: db_mod.types.ArtifactRepairResult, now_ms: u64, select_next: bool, update: *ParkedPagesUpdate) !void {
        if (previous.control != null or !std.mem.eql(u8, previous.target, "index")) return;
        const prefix = ParkedPageKey.jobEpoch(previous.job_id, previous.document_page_epoch);
        // The old inline representation is imported once with the next pass.
        const legacy = previous.pending_document_pages orelse @as([]const []const u8, &.{});
        for (legacy, 0..) |cursor, pos| {
            const retry_at = if (previous.document_page_retry_at_millis) |times| times[pos] else 0;
            try appendParkedPage(alloc, update, ParkedPageKey.encode(prefix, retry_at, previous.attempt_id, pos), cursor);
        }
        if (pass.pending_document_pages) |pages| {
            for (pages, 0..) |cursor, pos| {
                const still_pending = previous.resume_document_page and pass.in_progress != 0 and
                    std.mem.eql(u8, previous.cursor orelse "", cursor);
                const retry_at = if (previous.auto_advance == true and still_pending)
                    now_ms +| repairObservationDelayMs(previous.job_id)
                else
                    0;
                try appendParkedPage(alloc, update, ParkedPageKey.encode(prefix, retry_at, previous.attempt_id, legacy.len + pos), cursor);
            }
        }
        if (!select_next) return;

        var earliest: ?usize = null;
        for (update.writes.items, 0..) |entry, index| {
            if (earliest == null or std.mem.order(u8, entry.key, update.writes.items[earliest.?].key) == .lt) earliest = index;
        }
        if (self.parkedStoreLocked()) |store| {
            const head = try store.scanPrefixPage(alloc, &prefix, null, 1);
            defer docstore_mod.DocStore.freeResults(alloc, head);
            if (head.len != 0) {
                if (head[0].key.len != @sizeOf(ParkedPageKey.Key) or head[0].value.len == 0 or head[0].value.len > max_job_string_bytes)
                    return error.InvalidRepairJobState;
                if (earliest == null or std.mem.order(u8, head[0].key, update.writes.items[earliest.?].key) != .gt) {
                    try selectParkedPage(alloc, update, head[0].key, head[0].value);
                    update.pop_existing = true;
                    return;
                }
            }
        }
        if (earliest) |index| {
            const entry = update.writes.swapRemove(index);
            defer alloc.free(entry.key);
            try selectParkedPage(alloc, update, entry.key, entry.value);
        }
    }

    fn appendParkedPage(alloc: std.mem.Allocator, update: *ParkedPagesUpdate, key: ParkedPageKey.Key, cursor: []const u8) !void {
        if (cursor.len == 0 or cursor.len > max_job_string_bytes) return error.InvalidRepairJobState;
        const owned_key = try alloc.dupe(u8, &key);
        errdefer alloc.free(owned_key);
        try update.writes.append(alloc, .{ .key = owned_key, .value = cursor });
    }

    fn selectParkedPage(alloc: std.mem.Allocator, update: *ParkedPagesUpdate, key: []const u8, cursor: []const u8) !void {
        const owned_key = try alloc.dupe(u8, key);
        errdefer alloc.free(owned_key);
        update.selected = .{ .key = owned_key, .value = try alloc.dupe(u8, cursor) };
    }

    fn storeEncodedLocked(self: *Store, job_id: u64, encoded: []const u8, next_job_id: ?u64) !void {
        const empty: ParkedPagesUpdate = .{};
        return self.storeEncodedWithParkedPagesLocked(job_id, encoded, next_job_id, &empty);
    }

    fn storeEncodedWithParkedPagesLocked(self: *Store, job_id: u64, encoded: []const u8, next_job_id: ?u64, pages: *const ParkedPagesUpdate) !void {
        if (encoded.len > max_job_record_bytes) return error.InvalidRepairJobState;
        const owned = try self.alloc.dupe(u8, encoded);
        errdefer self.alloc.free(owned);
        var parsed = try record_json.parseFromSlice(JobState, self.alloc, encoded, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.job_id != job_id) return error.InvalidRepairJobState;
        try validateJobState(parsed.value);
        // Reserve the process-local cache slot before committing the durable
        // state. Once the store write succeeds, publishing the matching cache
        // value cannot fail and leave scheduler metadata out of sync.
        if (!self.jobs.contains(job_id)) try self.jobs.ensureUnusedCapacity(self.alloc, 1);
        const queue_job = requiresAutomaticAdvance(parsed.value);
        const enqueued = if (queue_job) try self.enqueuePendingMaintenanceLocked(job_id) else false;
        errdefer if (enqueued) self.removePendingMaintenanceLocked(job_id);
        if (self.opened_store) |opened| {
            const key = try jobKey(self.alloc, job_id);
            defer self.alloc.free(key);
            const active_key = try activeJobKey(self.alloc, job_id);
            defer self.alloc.free(active_key);
            var inline_writes: [3]docstore_mod.KVPair = undefined;
            const writes: []docstore_mod.KVPair = if (pages.writes.items.len == 0) &inline_writes else try self.alloc.alloc(docstore_mod.KVPair, inline_writes.len + pages.writes.items.len);
            defer if (pages.writes.items.len != 0) self.alloc.free(writes);
            var write_count: usize = 0;
            var next_raw: [@sizeOf(u64)]u8 = undefined;
            writes[write_count] = .{ .key = key, .value = encoded };
            write_count += 1;
            if (next_job_id) |next| {
                const durable_next = @max(next, self.next_job_id);
                std.mem.writeInt(u64, &next_raw, durable_next, .big);
                writes[write_count] = .{ .key = next_job_id_key, .value = &next_raw };
                write_count += 1;
            }
            if (!isTerminalPhase(parsed.value.phase)) {
                // The active index is only a compact lookup index. The primary
                // job record remains authoritative and both records commit in
                // the same DocStore batch.
                writes[write_count] = .{ .key = active_key, .value = active_job_marker_value };
                write_count += 1;
            }
            @memcpy(writes[write_count..][0..pages.writes.items.len], pages.writes.items);
            write_count += pages.writes.items.len;
            var deletes: [2][]const u8 = undefined;
            var delete_count: usize = 0;
            if (isTerminalPhase(parsed.value.phase)) {
                deletes[delete_count] = active_key;
                delete_count += 1;
            }
            if (pages.pop_existing) {
                deletes[delete_count] = pages.selected.?.key;
                delete_count += 1;
            }
            try opened.docstore.putBatch(writes[0..write_count], deletes[0..delete_count]);
        } else if (pages.writes.items.len != 0 or pages.pop_existing) {
            const queue = try self.ensureParkedStoreLocked();
            const deletes: []const []const u8 = if (pages.pop_existing) &.{pages.selected.?.key} else &.{};
            try queue.putBatch(pages.writes.items, deletes);
        }
        if (!queue_job) self.removePendingMaintenanceLocked(job_id);
        if (self.jobs.fetchPutAssumeCapacity(job_id, owned)) |old| self.alloc.free(old.value);
    }

    fn loadJobLocked(self: *Store, job_id: u64) !?[]const u8 {
        if (self.jobs.get(job_id)) |encoded| return encoded;
        const opened = self.opened_store orelse return null;
        const key = try jobKey(self.alloc, job_id);
        defer self.alloc.free(key);
        const body = opened.docstore.get(self.alloc, key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        errdefer self.alloc.free(body);
        // Only active records were decoded at startup. Authenticate a cold
        // record's logical ID as well before exposing or caching its cursor.
        if (self.issuer != null) {
            const parsed = try parseRecoveryJob(self.alloc, body, job_id);
            parsed.deinit();
        }
        try self.jobs.put(self.alloc, job_id, body);
        return body;
    }

    fn recoverPersistedJobsLocked(self: *Store, opened: *OpenedStore) !void {
        const persisted_next = loadPersistedNextJobId(self.alloc, opened.docstore) catch |err| switch (err) {
            error.NotFound => 1,
            error.InvalidRepairJobMetadata => if (self.issuer != null) return error.CorruptInput else 1,
            else => return err,
        };
        if (self.issuer != null) try self.verifyIssuerCounter(opened.docstore, persisted_next);
        var recovered_max_job_id: u64 = 0;
        const quarantine_count = opened.docstore.get(self.alloc, quarantine_job_count_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        defer if (quarantine_count) |value| self.alloc.free(value);
        if (quarantine_count) |value| {
            if (value.len == 8) {
                self.quarantined_record_count = std.mem.readInt(u64, value[0..8], .little);
            } else {
                std.log.warn("ignoring malformed durable repair-job quarantine count", .{});
            }
        }
        const results = try opened.docstore.scanPrefix(self.alloc, active_job_key_prefix);
        defer docstore_mod.DocStore.freeResults(self.alloc, results);
        for (results) |kv| {
            const marker_job_id = activeJobIdFromKey(kv.key) catch {
                try self.quarantineRepairJobRecordLocked(opened, kv.key, kv.value, &.{kv.key});
                continue;
            };
            // Standalone stores can predate the durable counter. An issuer
            // already validated every primary against its committed counter.
            // An orphan secondary must never advance it or exhaust its IDs.
            if (self.issuer == null) recovered_max_job_id = @max(recovered_max_job_id, marker_job_id);
            const primary_key = try jobKey(self.alloc, marker_job_id);
            defer self.alloc.free(primary_key);
            const primary = opened.docstore.get(self.alloc, primary_key) catch |err| switch (err) {
                error.NotFound => {
                    // A stale secondary marker cannot resurrect a job. Remove
                    // it and continue from authoritative primary state.
                    try opened.docstore.putBatch(&.{}, &.{kv.key});
                    continue;
                },
                else => return err,
            };
            defer self.alloc.free(primary);
            const parsed = parseRecoveryJob(self.alloc, primary, marker_job_id) catch |err| switch (err) {
                error.InvalidRepairJobState => {
                    try self.quarantineRepairJobRecordLocked(opened, primary_key, primary, &.{ primary_key, kv.key });
                    continue;
                },
                else => return err,
            };
            defer parsed.deinit();
            const now_ms = nowMillis();
            const was_running = std.mem.eql(u8, parsed.value.phase, phaseString(.running));
            const durable_cancel = requiresDurableCancel(parsed.value);
            const cached = if (was_running or durable_cancel) blk: {
                const recovered_phase: JobPhase = if (durable_cancel)
                    .queued
                else if (parsed.value.cancel_requested)
                    .cancelled
                else
                    .queued;
                break :blk try encodeState(self.alloc, .{
                    .job_id = parsed.value.job_id,
                    .attempt_id = parsed.value.attempt_id,
                    .table_name = parsed.value.table_name,
                    .owner_table_id = parsed.value.owner_table_id,
                    .phase = phaseString(recovered_phase),
                    .repair_status = repairStatusForPhase(recovered_phase, parsed.value.result.has_more, parsed.value.result.debt_remaining),
                    .target = parsed.value.target,
                    .auto_advance = parsed.value.auto_advance,
                    .pending_observation = parsed.value.pending_observation,
                    .pending_index_groups = parsed.value.pending_index_groups,
                    .observe_index_groups = parsed.value.observe_index_groups,
                    .pending_document_pages = if (durable_cancel) null else parsed.value.pending_document_pages,
                    .document_page_retry_at_millis = if (durable_cancel) null else parsed.value.document_page_retry_at_millis,
                    .resume_document_page = !durable_cancel and parsed.value.resume_document_page,
                    .document_page_epoch = parsed.value.document_page_epoch,
                    .repair_groups = parsed.value.repair_groups,
                    .control = parsed.value.control,
                    .repair_id = parsed.value.repair_id,
                    .kind = parsed.value.kind,
                    .index = parsed.value.index,
                    // A cancellation traversal always restarts from the first
                    // group: repair pages already visited before interruption
                    // may contain the active attempt being stopped.
                    .cursor = if (durable_cancel) null else parsed.value.cursor,
                    .limit = parsed.value.limit,
                    .force = if (durable_cancel) false else parsed.value.force,
                    .result = parsed.value.result,
                    .last_error = if (durable_cancel and !was_running)
                        parsed.value.last_error
                    else if (parsed.value.cancel_requested)
                        "cancel_requested"
                    else
                        "recovered_interrupted_attempt",
                    .cancel_requested = parsed.value.cancel_requested,
                    .next_retry_at_millis = if (durable_cancel and !was_running)
                        parsed.value.next_retry_at_millis
                    else
                        0,
                    .created_at_millis = parsed.value.created_at_millis,
                    .last_updated_at_millis = now_ms,
                    .expires_at_millis = now_ms + self.retentionMillis(),
                });
            } else try self.alloc.dupe(u8, primary);
            errdefer self.alloc.free(cached);
            if (was_running or durable_cancel) {
                const key = try jobKey(self.alloc, parsed.value.job_id);
                defer self.alloc.free(key);
                const active_key = try activeJobKey(self.alloc, parsed.value.job_id);
                defer self.alloc.free(active_key);
                try opened.docstore.putBatch(&.{
                    .{ .key = key, .value = cached },
                    .{ .key = active_key, .value = active_job_marker_value },
                }, &.{});
            } else if (isTerminalPhase(parsed.value.phase)) {
                // Self-heal an impossible/stale marker without making startup
                // fail; job state remains authoritative.
                const active_key = try activeJobKey(self.alloc, parsed.value.job_id);
                defer self.alloc.free(active_key);
                try opened.docstore.putBatch(&.{}, &.{active_key});
            }
            if (requiresAutomaticAdvance(parsed.value) and (was_running or std.mem.eql(u8, parsed.value.phase, phaseString(.queued)))) {
                const enqueued = try self.enqueuePendingMaintenanceLocked(parsed.value.job_id);
                errdefer if (enqueued) self.removePendingMaintenanceLocked(parsed.value.job_id);
            }
            if (try self.jobs.fetchPut(self.alloc, parsed.value.job_id, cached)) |old| self.alloc.free(old.value);
        }
        if (self.issuer != null) {
            self.next_job_id = persisted_next;
            return;
        }
        self.next_job_id = @max(self.next_job_id, recovered_max_job_id +| 1, persisted_next);
        try persistNextJobId(opened.docstore, self.alloc, self.next_job_id);
    }

    // Terminal jobs have no active marker. Check their primary IDs too, so
    // a missing or stale counter cannot turn an old URL into a different job.
    // Scan only keys and bound the memory independently of history length.
    fn verifyIssuerCounter(self: *Store, store: *docstore_mod.DocStore, next: u64) !void {
        if (next == 0 or next > @as(u64, std.math.maxInt(u53)) + 1) return error.CorruptInput;
        var after: ?[]u8 = null;
        defer if (after) |cursor| self.alloc.free(cursor);
        while (true) {
            const keys = try store.scanPrefixKeysPage(self.alloc, job_key_prefix, after, durable_cleanup_scan_limit);
            defer {
                for (keys) |key| self.alloc.free(key);
                self.alloc.free(keys);
            }
            var previous: ?[]const u8 = after;
            for (keys) |key| {
                if (previous) |prior| if (std.mem.order(u8, key, prior) != .gt) return error.CorruptInput;
                if (try issuerJobIdFromKey(key) >= next) return error.CorruptInput;
                previous = key;
            }
            if (keys.len < durable_cleanup_scan_limit) return;
            const last = try self.alloc.dupe(u8, keys[keys.len - 1]);
            if (after) |cursor| self.alloc.free(cursor);
            after = last;
        }
    }

    fn quarantineRepairJobRecordLocked(
        self: *Store,
        opened: *OpenedStore,
        source_key: []const u8,
        source_value: []const u8,
        delete_keys: []const []const u8,
    ) !void {
        const quarantine_key = try quarantineJobKey(self.alloc, source_key, source_value);
        defer self.alloc.free(quarantine_key);
        const payload = try encodeQuarantineRecord(self.alloc, source_key, source_value);
        defer self.alloc.free(payload);
        const next_count = self.quarantined_record_count +| 1;
        var count_raw: [8]u8 = undefined;
        std.mem.writeInt(u64, &count_raw, next_count, .little);
        try opened.docstore.putBatch(&.{
            .{ .key = quarantine_key, .value = payload },
            .{ .key = quarantine_job_count_key, .value = &count_raw },
        }, delete_keys);
        self.quarantined_record_count = next_count;
        std.log.warn(
            "quarantined invalid durable repair job record key_hash={x} value_bytes={d}",
            .{ std.hash.Wyhash.hash(0x5250524a4f424b59, source_key), source_value.len },
        );
    }

    fn encodeCancelledCurrentLocked(self: *Store, alloc: std.mem.Allocator, current: JobState, now_ms: u64) ![]u8 {
        const encoded = try encodeState(alloc, .{
            .job_id = current.job_id,
            .attempt_id = current.attempt_id,
            .table_name = current.table_name,
            .owner_table_id = current.owner_table_id,
            .phase = phaseString(.cancelled),
            .repair_status = repairStatusForPhase(.cancelled, current.result.has_more, current.result.debt_remaining),
            .target = current.target,
            .auto_advance = current.auto_advance,
            .pending_observation = current.pending_observation,
            .pending_index_groups = current.pending_index_groups,
            .observe_index_groups = current.observe_index_groups,
            .pending_document_pages = current.pending_document_pages,
            .document_page_retry_at_millis = current.document_page_retry_at_millis,
            .resume_document_page = current.resume_document_page,
            .document_page_epoch = current.document_page_epoch,
            .repair_groups = current.repair_groups,
            .control = current.control,
            .repair_id = current.repair_id,
            .kind = current.kind,
            .index = current.index,
            .cursor = current.cursor,
            .limit = current.limit,
            .force = current.force,
            .result = current.result,
            .last_error = "cancel_requested",
            .cancel_requested = true,
            .created_at_millis = current.created_at_millis,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = now_ms + self.retentionMillis(),
        });
        errdefer alloc.free(encoded);
        try self.storeEncodedLocked(current.job_id, encoded, null);
        return encoded;
    }
};

const running_lease_timeout_ms: u64 = 300_000;
const pending_maintenance_scan_limit: usize = 64;

fn repairObservationDelayMs(job_id: u64) u64 {
    const interval_ms = 1000;
    return interval_ms + (job_id % (interval_ms / 4));
}

fn retryDelayMs(job_id: u64, attempt_id: u64) u64 {
    return @import("job_retry.zig").retryDelayMs(job_id, attempt_id);
}

fn jobStateTransitionTokenMatches(current: JobState, expected: JobState) bool {
    return current.job_id == expected.job_id and
        current.owner_table_id == expected.owner_table_id and
        std.mem.eql(u8, current.table_name, expected.table_name) and
        std.mem.eql(u8, current.phase, expected.phase) and
        current.attempt_id == expected.attempt_id;
}

pub fn encodeState(alloc: std.mem.Allocator, state: JobState) ![]u8 {
    return try record_json.valueAlloc(alloc, state, .{ .emit_null_optional_fields = false });
}

pub fn phaseString(phase: JobPhase) []const u8 {
    return switch (phase) {
        .queued => "queued",
        .running => "running",
        .succeeded => "succeeded",
        .completed_with_failures => "completed_with_failures",
        .failed => "failed",
        .cancelled => "cancelled",
    };
}

fn jobPhaseFromString(phase: []const u8) ?JobPhase {
    inline for (std.meta.tags(JobPhase)) |candidate| {
        if (std.mem.eql(u8, phase, phaseString(candidate))) return candidate;
    }
    return null;
}

// Quarantine only malformed records. A temporary allocation failure must
// leave both the primary and its scheduler marker available for a retry.
fn parseRecoveryJob(alloc: std.mem.Allocator, primary: []const u8, marker_job_id: u64) !std.json.Parsed(JobState) {
    if (primary.len > max_job_record_bytes) return error.InvalidRepairJobState;
    const parsed = record_json.parseFromSlice(JobState, alloc, primary, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidRepairJobState,
    };
    errdefer parsed.deinit();
    if (parsed.value.job_id != marker_job_id) return error.InvalidRepairJobState;
    try validateJobState(parsed.value);
    return parsed;
}

fn validateJobState(state: JobState) !void {
    if (state.job_id == 0 or state.table_name.len == 0 or
        state.table_name.len > max_job_string_bytes or state.target.len > max_job_string_bytes or
        state.repair_status.len > max_job_string_bytes or state.phase.len > max_job_string_bytes or
        state.limit == 0)
    {
        return error.InvalidRepairJobState;
    }
    validateStartRequest(.{ .target = state.target, .index = state.index, .kind = state.kind, .limit = state.limit, .force = state.force, .control = state.control, .repair_id = state.repair_id }) catch return error.InvalidRepairJobState;
    const phase = jobPhaseFromString(state.phase) orelse return error.InvalidRepairJobState;
    if (std.meta.stringToEnum(db_mod.types.RepairTarget, state.target) == null) {
        return error.InvalidRepairJobState;
    }
    if (!std.mem.eql(
        u8,
        state.repair_status,
        repairStatusForPhase(phase, state.result.has_more, state.result.debt_remaining),
    )) return error.InvalidRepairJobState;
    if (state.index) |value| {
        if (value.len == 0 or value.len > max_job_string_bytes) return error.InvalidRepairJobState;
    }
    if (state.cursor) |value| {
        if (value.len > max_job_string_bytes) return error.InvalidRepairJobState;
    }
    if (state.resume_document_page and state.cursor == null) return error.InvalidRepairJobState;
    if (state.document_page_retry_at_millis) |times| {
        const pages = state.pending_document_pages orelse return error.InvalidRepairJobState;
        if (times.len != pages.len) return error.InvalidRepairJobState;
    }
    if (state.pending_document_pages) |pages| {
        for (pages) |page| {
            if (page.len == 0 or page.len > max_job_string_bytes) return error.InvalidRepairJobState;
        }
    }
    if (state.last_error) |value| {
        if (value.len > max_job_string_bytes) return error.InvalidRepairJobState;
    }
}

pub fn isTerminalPhase(phase: []const u8) bool {
    return std.mem.eql(u8, phase, phaseString(.succeeded)) or
        std.mem.eql(u8, phase, phaseString(.completed_with_failures)) or
        std.mem.eql(u8, phase, phaseString(.failed)) or
        std.mem.eql(u8, phase, phaseString(.cancelled));
}

pub fn requiresDurableCancel(state: JobState) bool {
    return state.control == null and state.cancel_requested and
        std.mem.eql(u8, state.target, "index") and
        state.index != null and
        !isTerminalPhase(state.phase);
}

/// Durable controls and started repair jobs continue through bounded passes.
/// Jobs created with advance=false remain available for explicit advancement.
pub fn requiresAutomaticAdvance(state: JobState) bool {
    return !isTerminalPhase(state.phase) and
        (state.auto_advance == true or requiresDurableCancel(state) or (state.control != null and !state.cancel_requested));
}

pub fn validateStartRequest(req: StartRequest) !void {
    if (std.meta.stringToEnum(db_mod.types.RepairTarget, req.target) == null or req.limit == 0)
        return error.InvalidArgument;
    if (req.control != null) {
        if (!std.mem.eql(u8, req.target, "index") or req.index == null or req.index.?.len == 0 or req.kind != null or req.force)
            return error.InvalidArgument;
    } else if (req.repair_id != null) return error.InvalidArgument;
    if (req.repair_id) |raw| {
        _ = std.fmt.parseInt(u128, raw, 10) catch return error.InvalidArgument;
    }
}

pub fn repairStatusForPhase(phase: JobPhase, has_more: bool, debt_remaining: bool) []const u8 {
    return switch (phase) {
        .succeeded => "complete",
        .completed_with_failures => "debt_remaining",
        .failed => if (debt_remaining) "debt_remaining" else "stopped",
        .cancelled => "stopped",
        .queued, .running => if (has_more or debt_remaining) "in_progress" else "in_progress",
    };
}

pub fn nowMillis() u64 {
    return @divTrunc(platform_time.realtimeNs(), std.time.ns_per_ms);
}

fn leaseExpired(now_ms: u64, last_updated_ms: u64, timeout_ms: u64) bool {
    if (now_ms < last_updated_ms) return false;
    return now_ms >= last_updated_ms +| timeout_ms;
}

fn lockAtomic(mutex: *std.atomic.Mutex) void {
    platform_sync.lockYielding(mutex);
}

fn jobKey(alloc: std.mem.Allocator, job_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{s}{d}", .{ job_key_prefix, job_id });
}

fn issuerJobIdFromKey(key: []const u8) !u64 {
    if (!std.mem.startsWith(u8, key, job_key_prefix)) return error.CorruptInput;
    const suffix = key[job_key_prefix.len..];
    // jobKey emits a canonical positive decimal. In particular, numeric
    // parsers can accept separators that would alias a different primary.
    if (suffix.len == 0 or suffix[0] == '0') return error.CorruptInput;
    for (suffix) |byte| if (!std.ascii.isDigit(byte)) return error.CorruptInput;
    return std.fmt.parseUnsigned(u53, suffix, 10) catch return error.CorruptInput;
}

fn activeJobKey(alloc: std.mem.Allocator, job_id: u64) ![]u8 {
    const key = try alloc.alloc(u8, active_job_key_prefix.len + @sizeOf(u64));
    @memcpy(key[0..active_job_key_prefix.len], active_job_key_prefix);
    std.mem.writeInt(u64, key[active_job_key_prefix.len..][0..8], job_id, .big);
    return key;
}

fn activeJobIdFromKey(key: []const u8) !u64 {
    if (!std.mem.startsWith(u8, key, active_job_key_prefix) or
        key.len != active_job_key_prefix.len + @sizeOf(u64))
    {
        return error.InvalidRepairJobState;
    }
    return std.mem.readInt(u64, key[active_job_key_prefix.len..][0..8], .big);
}

fn encodeNextJobId(alloc: std.mem.Allocator, next_job_id: u64) ![]u8 {
    const out = try alloc.alloc(u8, @sizeOf(u64));
    std.mem.writeInt(u64, out[0..8], next_job_id, .big);
    return out;
}

fn decodeNextJobId(raw: []const u8) !u64 {
    if (raw.len != @sizeOf(u64)) return error.InvalidRepairJobMetadata;
    return std.mem.readInt(u64, raw[0..8], .big);
}

fn loadPersistedNextJobId(alloc: std.mem.Allocator, store: *docstore_mod.DocStore) !u64 {
    const raw = store.get(alloc, next_job_id_key) catch |err| switch (err) {
        error.NotFound => return error.NotFound,
        else => return err,
    };
    defer alloc.free(raw);
    return try decodeNextJobId(raw);
}

fn persistNextJobId(store: *docstore_mod.DocStore, alloc: std.mem.Allocator, next_job_id: u64) !void {
    const raw = try encodeNextJobId(alloc, next_job_id);
    defer alloc.free(raw);
    try store.put(next_job_id_key, raw);
}

const job_key_prefix = "__api_table_repair_jobs__:";
const next_job_id_key = "__api_table_repair_jobs_meta__:next_job_id";
const active_job_key_prefix = "__api_table_repair_jobs_active__:";
const quarantine_job_key_prefix = "__api_table_repair_jobs_quarantine__:";
const quarantine_job_count_key = "__api_table_repair_jobs_quarantine_meta__:count";
const active_job_marker_value = "1";
const max_job_record_bytes: usize = 1024 * 1024;
const max_job_string_bytes: usize = 64 * 1024;
const quarantine_record_magic = "AFRPJQ01";
const quarantine_record_header_bytes: usize = quarantine_record_magic.len + 8 + 8 + 4 + 4;
const max_quarantine_record_bytes: usize = max_job_record_bytes + max_job_string_bytes + quarantine_record_header_bytes;
const durable_cleanup_interval_ms: u64 = 60_000;
const durable_cleanup_scan_limit: usize = 128;

fn quarantineJobKey(alloc: std.mem.Allocator, source_key: []const u8, source_value: []const u8) ![]u8 {
    const key_hash = std.hash.Wyhash.hash(0x5250524a4f424b59, source_key);
    const value_hash = std.hash.Wyhash.hash(key_hash, source_value);
    return try std.fmt.allocPrint(alloc, "{s}{x}-{x}", .{ quarantine_job_key_prefix, key_hash, value_hash });
}

/// Bounded binary forensic record. The header retains original lengths while
/// the samples keep startup recovery memory and durable writes bounded even if
/// corrupted storage advertises an unreasonable value size.
fn encodeQuarantineRecord(
    alloc: std.mem.Allocator,
    source_key: []const u8,
    source_value: []const u8,
) ![]u8 {
    const key_sample_len = @min(source_key.len, max_job_string_bytes);
    const value_budget = max_quarantine_record_bytes - quarantine_record_header_bytes - key_sample_len;
    const value_sample_len = @min(source_value.len, value_budget);
    const payload = try alloc.alloc(u8, quarantine_record_header_bytes + key_sample_len + value_sample_len);
    @memcpy(payload[0..quarantine_record_magic.len], quarantine_record_magic);
    var offset: usize = quarantine_record_magic.len;
    std.mem.writeInt(u64, payload[offset..][0..8], @intCast(source_key.len), .little);
    offset += 8;
    std.mem.writeInt(u64, payload[offset..][0..8], @intCast(source_value.len), .little);
    offset += 8;
    std.mem.writeInt(u32, payload[offset..][0..4], @intCast(key_sample_len), .little);
    offset += 4;
    std.mem.writeInt(u32, payload[offset..][0..4], @intCast(value_sample_len), .little);
    offset += 4;
    @memcpy(payload[offset..][0..key_sample_len], source_key[0..key_sample_len]);
    offset += key_sample_len;
    @memcpy(payload[offset..][0..value_sample_len], source_value[0..value_sample_len]);
    return payload;
}

test "persisted repair jobs preserve standard JSON bytes" {
    const a = std.testing.allocator;
    const state: JobState = .{
        .job_id = 2,
        .table_name = "docs",
        .phase = "ready",
        .repair_status = "active",
        .target = "all",
        .limit = 20,
        .created_at_millis = 1,
        .last_updated_at_millis = 2,
        .expires_at_millis = 3,
    };
    const original = try std.json.Stringify.valueAlloc(a, state, .{ .emit_null_optional_fields = false });
    defer a.free(original);
    const restored = try record_json.parseFromSlice(JobState, a, original, .{ .allocate = .alloc_always });
    defer restored.deinit();
    const encoded = try encodeState(a, restored.value);
    defer a.free(encoded);
    try std.testing.expectEqualStrings(original, encoded);
}

test "table repair job records bounded pass and continuation" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();

    const started = try store.startJobForTable(alloc, "docs", 17, .{ .target = "artifact", .limit = 2 });
    defer alloc.free(started);
    var parsed_start = try std.json.parseFromSlice(JobState, alloc, started, .{ .ignore_unknown_fields = true });
    defer parsed_start.deinit();
    var repair_detached = parsed_start.value;
    repair_detached.owner_table_id = 18;
    const rejected = try store.beginAdvance(alloc, repair_detached);
    defer alloc.free(rejected.encoded);
    try std.testing.expect(!rejected.started);

    const begin = try store.beginAdvance(alloc, parsed_start.value);
    defer alloc.free(begin.encoded);
    try std.testing.expect(begin.started);
    var parsed_running = try std.json.parseFromSlice(JobState, alloc, begin.encoded, .{ .ignore_unknown_fields = true });
    defer parsed_running.deinit();
    try std.testing.expectEqual(@as(u64, 1), parsed_running.value.attempt_id);

    try store.heartbeatRunning(alloc, parsed_running.value.job_id, parsed_running.value.attempt_id);
    const after_heartbeat = (try store.loadJobAlloc(alloc, parsed_running.value.job_id)).?;
    defer alloc.free(after_heartbeat);
    var parsed_after_heartbeat = try std.json.parseFromSlice(JobState, alloc, after_heartbeat, .{ .ignore_unknown_fields = true });
    defer parsed_after_heartbeat.deinit();
    try std.testing.expectEqual(parsed_running.value.attempt_id, parsed_after_heartbeat.value.attempt_id);
    try std.testing.expectEqual(@as(?u64, 17), parsed_after_heartbeat.value.owner_table_id);

    var pass: db_mod.types.ArtifactRepairResult = .{
        .scanned = 2,
        .repaired = 2,
        .limit = 2,
        .has_more = true,
        .debt_remaining = true,
        .next_cursor = try alloc.dupe(u8, "cursor-1"),
    };
    defer pass.deinit(alloc);

    const updated = try store.recordPass(alloc, parsed_running.value, pass);
    defer alloc.free(updated);
    var parsed_update = try std.json.parseFromSlice(JobState, alloc, updated, .{ .ignore_unknown_fields = true });
    defer parsed_update.deinit();
    try std.testing.expectEqualStrings("queued", parsed_update.value.phase);
    try std.testing.expectEqualStrings("cursor-1", parsed_update.value.cursor.?);
    try std.testing.expectEqual(@as(?u64, 17), parsed_update.value.owner_table_id);
    try std.testing.expectEqual(@as(u64, 2), parsed_update.value.result.repaired);
}

fn runOnePassForTest(alloc: std.mem.Allocator, store: *Store, req: StartRequest, pass: db_mod.types.ArtifactRepairResult) !std.json.Parsed(JobState) {
    var manual = req;
    manual.advance = false;
    const started = try store.startJob(alloc, "docs", manual);
    defer alloc.free(started);
    var parsed_start = try record_reader.parseFromSlice(JobState, alloc, started, .{ .ignore_unknown_fields = true });
    defer parsed_start.deinit();
    const begin = try store.beginAdvance(alloc, parsed_start.value);
    defer alloc.free(begin.encoded);
    var parsed_running = try record_reader.parseFromSlice(JobState, alloc, begin.encoded, .{ .ignore_unknown_fields = true });
    defer parsed_running.deinit();
    const updated = try store.recordPass(alloc, parsed_running.value, pass);
    defer alloc.free(updated);
    return try record_reader.parseFromSlice(JobState, alloc, updated, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
}

test "repair job with documents still failing completes with failures, not failed" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();

    var finished = try runOnePassForTest(alloc, &store, .{ .target = "index", .index = "knowledge" }, .{
        .scanned = 2,
        .failed = 2,
        .unresolved = 2,
        .debt_remaining = true,
    });
    defer finished.deinit();
    try std.testing.expectEqualStrings("completed_with_failures", finished.value.phase);
    try std.testing.expectEqualStrings("debt_remaining", finished.value.repair_status);
    try std.testing.expect(finished.value.last_error == null);
    try std.testing.expect(isTerminalPhase(finished.value.phase));
    try validateJobState(finished.value);

    // A job that cannot run stays failed.
    const started = try store.startJob(alloc, "docs", .{ .target = "index", .index = "knowledge" });
    defer alloc.free(started);
    var parsed_start = try std.json.parseFromSlice(JobState, alloc, started, .{ .ignore_unknown_fields = true });
    defer parsed_start.deinit();
    const broken = try store.markPhase(alloc, parsed_start.value, .failed, "InvalidArgument");
    defer alloc.free(broken);
    var parsed_broken = try std.json.parseFromSlice(JobState, alloc, broken, .{ .ignore_unknown_fields = true });
    defer parsed_broken.deinit();
    try std.testing.expectEqualStrings("failed", parsed_broken.value.phase);
    try std.testing.expectEqualStrings("InvalidArgument", parsed_broken.value.last_error.?);

    // A control traversal that leaves failed debt did break.
    var control = try runOnePassForTest(alloc, &store, .{ .target = "index", .index = "knowledge", .control = .pause_automatic }, .{
        .scanned = 1,
        .failed = 1,
        .debt_remaining = true,
    });
    defer control.deinit();
    try std.testing.expectEqualStrings("failed", control.value.phase);
}

test "repair job retains failures from earlier enrichment pages" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();
    var cursor = "artifact-cursor".*;
    var first = try runOnePassForTest(alloc, &store, .{ .target = "index", .index = "knowledge", .limit = 1 }, .{
        .scanned = 1,
        .failed = 1,
        .unresolved = 1,
        .has_more = true,
        .debt_remaining = true,
        .next_cursor = &cursor,
    });
    defer first.deinit();
    try std.testing.expectEqualStrings("queued", first.value.phase);
    try std.testing.expectEqualStrings("artifact-cursor", first.value.cursor.?);
    const begin = try store.beginAdvance(alloc, first.value);
    defer alloc.free(begin.encoded);
    var running = try std.json.parseFromSlice(JobState, alloc, begin.encoded, .{});
    defer running.deinit();
    const updated = try store.recordPass(alloc, running.value, .{ .scanned = 1, .repaired = 1 });
    defer alloc.free(updated);
    var finished = try std.json.parseFromSlice(JobState, alloc, updated, .{});
    defer finished.deinit();
    try std.testing.expectEqualStrings("completed_with_failures", finished.value.phase);
    try std.testing.expect(finished.value.result.debt_remaining);
    try std.testing.expectEqual(@as(u64, 1), finished.value.result.failed);
    try std.testing.expectEqual(@as(u64, 1), finished.value.result.repaired);
    try validateJobState(finished.value);
}

test "plain repair after a finished job starts a fresh job" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();
    for ([_]bool{ true, false }) |with_failures| {
        var first = try runOnePassForTest(alloc, &store, .{ .target = "index", .index = "knowledge" }, .{
            .scanned = 1,
            .failed = @intFromBool(with_failures),
            .debt_remaining = with_failures,
        });
        defer first.deinit();
        try std.testing.expect(isTerminalPhase(first.value.phase));
        const again = try store.startJob(alloc, "docs", .{ .target = "index", .index = "knowledge" });
        defer alloc.free(again);
        var parsed_again = try std.json.parseFromSlice(JobState, alloc, again, .{ .ignore_unknown_fields = true });
        defer parsed_again.deinit();
        try std.testing.expect(parsed_again.value.job_id > first.value.job_id);
        try std.testing.expectEqualStrings("queued", parsed_again.value.phase);
        try std.testing.expect(parsed_again.value.cursor == null);
    }
}

test "rendered remaining failures are never persisted in job state" {
    const alloc = std.testing.allocator;
    var state = JobState{
        .job_id = 1,
        .table_name = "docs",
        .phase = "completed_with_failures",
        .repair_status = "debt_remaining",
        .target = "index",
        .limit = 100,
        .created_at_millis = 1,
        .last_updated_at_millis = 1,
        .expires_at_millis = 2,
    };
    const issues = [_]db_mod.types.ArtifactRepairIssue{
        .{ .reason = .enrichment_failed, .generation_error = "ModelNotFound", .generation_attempts = 1 },
        .{ .reason = .enrichment_failed, .generation_error = "ModelNotFound", .attempts = 2 },
        .{ .reason = .enrichment_failed, .generation_error = "EmbedRateLimited", .attempts = 3 },
    };
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const remaining = try remainingFailuresAlloc(arena.allocator(), &issues, false);
    try std.testing.expectEqual(@as(usize, 2), remaining.groups.len);
    try std.testing.expectEqual(@as(u64, 2), remaining.groups[0].count);
    try std.testing.expect(std.mem.indexOf(u8, remaining.groups[0].hint, "antfly inference pull") != null);
    try std.testing.expect(remaining.groups[1].transient);
    try std.testing.expect(std.mem.indexOf(u8, remaining.groups[1].hint, "3 repair attempt(s); run repair again") != null);

    state.remaining_failures = remaining.groups;
    const rendered = try std.json.Stringify.valueAlloc(alloc, state, .{ .emit_null_optional_fields = false });
    defer alloc.free(rendered);
    try std.testing.expect(std.mem.indexOf(u8, rendered, "\"remaining_failures\"") != null);
    state.remaining_failures = null;
    const persisted = try encodeState(alloc, state);
    defer alloc.free(persisted);
    try std.testing.expect(std.mem.indexOf(u8, persisted, "remaining_failures") == null);
}

test "forced index repair job dispatches force only once" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();

    const started = try store.startJob(alloc, "docs", .{
        .target = "index",
        .index = "semantic",
        .cursor = "group:65",
        .force = true,
    });
    defer alloc.free(started);
    var parsed_started = try std.json.parseFromSlice(JobState, alloc, started, .{ .ignore_unknown_fields = true });
    defer parsed_started.deinit();
    const begin = try store.beginAdvance(alloc, parsed_started.value);
    defer alloc.free(begin.encoded);
    var parsed_running = try std.json.parseFromSlice(JobState, alloc, begin.encoded, .{ .ignore_unknown_fields = true });
    defer parsed_running.deinit();

    const updated = try store.recordPass(alloc, parsed_running.value, .{
        .scanned = 1,
        .in_progress = 1,
        .unresolved = 1,
        .debt_remaining = true,
    });
    defer alloc.free(updated);
    var parsed_updated = try std.json.parseFromSlice(JobState, alloc, updated, .{ .ignore_unknown_fields = true });
    defer parsed_updated.deinit();
    try std.testing.expectEqualStrings("queued", parsed_updated.value.phase);
    try std.testing.expect(!parsed_updated.value.force);
}

test "index repair job keeps degradation gauges as snapshots across retries" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();

    const started = try store.startJob(alloc, "docs", .{
        .target = "index",
        .index = "semantic",
        .force = true,
    });
    defer alloc.free(started);
    var queued = try std.json.parseFromSlice(JobState, alloc, started, .{ .ignore_unknown_fields = true });
    defer queued.deinit();

    const first_begin = try store.beginAdvance(alloc, queued.value);
    defer alloc.free(first_begin.encoded);
    var first_running = try std.json.parseFromSlice(JobState, alloc, first_begin.encoded, .{ .ignore_unknown_fields = true });
    defer first_running.deinit();
    const first = try store.recordPass(alloc, first_running.value, .{
        .scanned = 1,
        .in_progress = 1,
        .unresolved = 1,
        .indexes_degraded_before = 1,
        .indexes_degraded_after = 1,
        .debt_remaining = true,
    });
    defer alloc.free(first);
    var retry = try std.json.parseFromSlice(JobState, alloc, first, .{ .ignore_unknown_fields = true });
    defer retry.deinit();
    try std.testing.expectEqual(@as(u64, 1), retry.value.result.indexes_degraded_before);
    try std.testing.expectEqual(@as(u64, 1), retry.value.result.indexes_degraded_after);

    const second_begin = try store.beginAdvance(alloc, retry.value);
    defer alloc.free(second_begin.encoded);
    var second_running = try std.json.parseFromSlice(JobState, alloc, second_begin.encoded, .{ .ignore_unknown_fields = true });
    defer second_running.deinit();
    const completed = try store.recordPass(alloc, second_running.value, .{
        .scanned = 1,
        .repaired = 1,
        .indexes_degraded_before = 1,
        .indexes_degraded_after = 0,
    });
    defer alloc.free(completed);
    var terminal = try std.json.parseFromSlice(JobState, alloc, completed, .{ .ignore_unknown_fields = true });
    defer terminal.deinit();
    try std.testing.expectEqualStrings("succeeded", terminal.value.phase);
    try std.testing.expectEqual(@as(u64, 1), terminal.value.result.indexes_degraded_before);
    try std.testing.expectEqual(@as(u64, 0), terminal.value.result.indexes_degraded_after);
    try std.testing.expectEqual(@as(u64, 0), terminal.value.result.in_progress);
    try std.testing.expectEqual(@as(u64, 0), terminal.value.result.unresolved);
}

test "durable cancellation retries transient failures with backoff" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();

    const started = try store.startJob(alloc, "docs", .{ .target = "index", .index = "semantic" });
    defer alloc.free(started);
    var parsed_started = try std.json.parseFromSlice(JobState, alloc, started, .{ .ignore_unknown_fields = true });
    defer parsed_started.deinit();
    const cancelling = try store.requestCancel(alloc, parsed_started.value);
    defer alloc.free(cancelling);
    var parsed_cancelling = try std.json.parseFromSlice(JobState, alloc, cancelling, .{ .ignore_unknown_fields = true });
    defer parsed_cancelling.deinit();
    const begin = try store.beginAdvance(alloc, parsed_cancelling.value);
    defer alloc.free(begin.encoded);
    var running = try std.json.parseFromSlice(JobState, alloc, begin.encoded, .{ .ignore_unknown_fields = true });
    defer running.deinit();

    const queued = try store.recordRetryableFailure(alloc, running.value, "RepairOwnershipLost");
    defer alloc.free(queued);
    var parsed_queued = try std.json.parseFromSlice(JobState, alloc, queued, .{ .ignore_unknown_fields = true });
    defer parsed_queued.deinit();
    try std.testing.expectEqualStrings("queued", parsed_queued.value.phase);
    try std.testing.expect(parsed_queued.value.next_retry_at_millis > parsed_queued.value.last_updated_at_millis);
    try std.testing.expect((try store.nextPendingMaintenanceAlloc(alloc)) == null);
    const early = try store.beginAdvance(alloc, parsed_queued.value);
    defer alloc.free(early.encoded);
    try std.testing.expect(!early.started);
}

test "durable cancellation scan rotates past a backed off head window" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();

    var runnable_job_id: u64 = 0;
    for (0..pending_maintenance_scan_limit + 1) |idx| {
        const started = try store.startJob(alloc, "docs", .{
            .target = "index",
            .index = "semantic",
        });
        defer alloc.free(started);
        var parsed_started = try std.json.parseFromSlice(JobState, alloc, started, .{ .ignore_unknown_fields = true });
        defer parsed_started.deinit();

        const cancelling = try store.requestCancel(alloc, parsed_started.value);
        defer alloc.free(cancelling);
        var parsed_cancelling = try std.json.parseFromSlice(JobState, alloc, cancelling, .{ .ignore_unknown_fields = true });
        defer parsed_cancelling.deinit();
        if (idx == pending_maintenance_scan_limit) {
            runnable_job_id = parsed_cancelling.value.job_id;
            continue;
        }

        const current = parsed_cancelling.value;
        const delayed = try encodeState(alloc, .{
            .job_id = current.job_id,
            .attempt_id = current.attempt_id,
            .table_name = current.table_name,
            .phase = current.phase,
            .repair_status = current.repair_status,
            .target = current.target,
            .auto_advance = current.auto_advance,
            .pending_observation = current.pending_observation,
            .pending_index_groups = current.pending_index_groups,
            .observe_index_groups = current.observe_index_groups,
            .pending_document_pages = current.pending_document_pages,
            .document_page_retry_at_millis = current.document_page_retry_at_millis,
            .resume_document_page = current.resume_document_page,
            .document_page_epoch = current.document_page_epoch,
            .repair_groups = current.repair_groups,
            .control = current.control,
            .repair_id = current.repair_id,
            .kind = current.kind,
            .index = current.index,
            .cursor = current.cursor,
            .limit = current.limit,
            .force = current.force,
            .result = current.result,
            .last_error = current.last_error,
            .cancel_requested = current.cancel_requested,
            .next_retry_at_millis = std.math.maxInt(u64),
            .created_at_millis = current.created_at_millis,
            .last_updated_at_millis = current.last_updated_at_millis,
            .expires_at_millis = current.expires_at_millis,
        });
        defer alloc.free(delayed);
        try store.storeEncodedForTest(current.job_id, delayed);
    }

    // The first bounded inspection sees only delayed work and leaves its
    // cursor immediately after that window. The next inspection must select
    // the runnable tail instead of rescanning the same head entries.
    try std.testing.expect((try store.nextPendingMaintenanceAlloc(alloc)) == null);
    const pending = (try store.nextPendingMaintenanceAlloc(alloc)).?;
    defer alloc.free(pending);
    var parsed_pending = try std.json.parseFromSlice(JobState, alloc, pending, .{ .ignore_unknown_fields = true });
    defer parsed_pending.deinit();
    try std.testing.expectEqual(runnable_job_id, parsed_pending.value.job_id);
}

test "named index repair cancellation remains nonterminal until durable controls finish" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();

    const started = try store.startJob(alloc, "docs", .{
        .target = "index",
        .index = "semantic",
    });
    defer alloc.free(started);
    var parsed_started = try std.json.parseFromSlice(JobState, alloc, started, .{ .ignore_unknown_fields = true });
    defer parsed_started.deinit();
    const cancelling = try store.requestCancel(alloc, parsed_started.value);
    defer alloc.free(cancelling);
    var parsed_cancelling = try std.json.parseFromSlice(JobState, alloc, cancelling, .{ .ignore_unknown_fields = true });
    defer parsed_cancelling.deinit();
    try std.testing.expectEqualStrings("queued", parsed_cancelling.value.phase);
    try std.testing.expectEqual(@as(?[]const u8, null), parsed_cancelling.value.cursor);
    try std.testing.expect(requiresDurableCancel(parsed_cancelling.value));
    const first_pending = (try store.nextPendingMaintenanceAlloc(alloc)).?;
    defer alloc.free(first_pending);

    const first_begin = try store.beginAdvance(alloc, parsed_cancelling.value);
    defer alloc.free(first_begin.encoded);
    var parsed_first = try std.json.parseFromSlice(JobState, alloc, first_begin.encoded, .{ .ignore_unknown_fields = true });
    defer parsed_first.deinit();
    try std.testing.expect((try store.nextPendingMaintenanceAlloc(alloc)) == null);
    var first_pass = db_mod.types.ArtifactRepairResult{
        .scanned = 64,
        .groups_scanned = 64,
        .controls_applied = 64,
        .in_progress = 1,
        .unresolved = 1,
        .has_more = true,
        .next_cursor = try alloc.dupe(u8, "group:65"),
    };
    defer first_pass.deinit(alloc);
    const continuing = try store.recordDurableCancelPass(alloc, parsed_first.value, first_pass);
    defer alloc.free(continuing);
    var parsed_continuing = try std.json.parseFromSlice(JobState, alloc, continuing, .{ .ignore_unknown_fields = true });
    defer parsed_continuing.deinit();
    try std.testing.expectEqualStrings("queued", parsed_continuing.value.phase);
    try std.testing.expectEqualStrings("group:65", parsed_continuing.value.cursor.?);
    try std.testing.expectEqual(@as(u64, 1), parsed_continuing.value.result.in_progress);
    try std.testing.expectEqual(@as(u64, 1), parsed_continuing.value.result.unresolved);
    const continuing_pending = (try store.nextPendingMaintenanceAlloc(alloc)).?;
    defer alloc.free(continuing_pending);

    const second_begin = try store.beginAdvance(alloc, parsed_continuing.value);
    defer alloc.free(second_begin.encoded);
    var parsed_second = try std.json.parseFromSlice(JobState, alloc, second_begin.encoded, .{ .ignore_unknown_fields = true });
    defer parsed_second.deinit();
    const cancelled = try store.recordDurableCancelPass(alloc, parsed_second.value, .{
        .scanned = 1,
        .groups_scanned = 1,
        .controls_applied = 1,
    });
    defer alloc.free(cancelled);
    var parsed_cancelled = try std.json.parseFromSlice(JobState, alloc, cancelled, .{ .ignore_unknown_fields = true });
    defer parsed_cancelled.deinit();
    try std.testing.expectEqualStrings("cancelled", parsed_cancelled.value.phase);
    try std.testing.expect(!requiresDurableCancel(parsed_cancelled.value));
    try std.testing.expectEqual(@as(u64, 0), parsed_cancelled.value.result.in_progress);
    try std.testing.expectEqual(@as(u64, 0), parsed_cancelled.value.result.unresolved);
}

test "named index repair cancellation restarts its durable traversal after job store recovery" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/repair-job-cancel-recovery-{d}-{x}", .{ tmp.sub_path, testProcessId(), std.testing.random_seed });
    defer alloc.free(path);

    var job_id: u64 = 0;
    var terminal_job_id: u64 = 0;
    {
        var store = Store.init(alloc, .{});
        defer store.deinit();
        try attachOpenedTestStore(&store, alloc, path);

        const started = try store.startJob(alloc, "docs", .{
            .target = "index",
            .index = "semantic",
            .cursor = "group:65",
            .force = true,
        });
        defer alloc.free(started);
        var parsed_started = try std.json.parseFromSlice(JobState, alloc, started, .{ .ignore_unknown_fields = true });
        defer parsed_started.deinit();
        const begin = try store.beginAdvance(alloc, parsed_started.value);
        defer alloc.free(begin.encoded);
        var parsed_running = try std.json.parseFromSlice(JobState, alloc, begin.encoded, .{ .ignore_unknown_fields = true });
        defer parsed_running.deinit();
        job_id = parsed_running.value.job_id;
        const cancelling = try store.requestCancel(alloc, parsed_running.value);
        defer alloc.free(cancelling);

        // The active marker is a secondary lookup index, not job state. A
        // damaged marker value and an orphan marker must be harmless on the
        // next attach: primary records are authoritative and the orphan is
        // removed in-place.
        const damaged_marker = try activeJobKey(alloc, job_id);
        defer alloc.free(damaged_marker);
        try store.opened_store.?.docstore.put(damaged_marker, "not-json");
        const orphan_marker = try activeJobKey(alloc, 9_999_999);
        defer alloc.free(orphan_marker);
        try store.opened_store.?.docstore.put(orphan_marker, active_job_marker_value);

        const terminal_started = try store.startJob(alloc, "docs", .{ .target = "artifact" });
        defer alloc.free(terminal_started);
        var parsed_terminal_started = try std.json.parseFromSlice(JobState, alloc, terminal_started, .{ .ignore_unknown_fields = true });
        defer parsed_terminal_started.deinit();
        terminal_job_id = parsed_terminal_started.value.job_id;
        const terminal = try store.markPhase(alloc, parsed_terminal_started.value, .succeeded, null);
        defer alloc.free(terminal);
    }

    {
        var store = Store.init(alloc, .{});
        defer store.deinit();
        try attachOpenedTestStore(&store, alloc, path);

        // Restart scans only the fixed-width active index and validates each
        // marker against its primary record. Retained terminal history remains
        // lazy and does not consume startup I/O or cache space.
        try std.testing.expectEqual(@as(usize, 1), store.jobs.count());
        const active = try store.opened_store.?.docstore.scanPrefix(alloc, active_job_key_prefix);
        defer docstore_mod.DocStore.freeResults(alloc, active);
        try std.testing.expectEqual(@as(usize, 1), active.len);

        const recovered = (try store.loadJobAlloc(alloc, job_id)) orelse return error.TestUnexpectedResult;
        defer alloc.free(recovered);
        var parsed = try std.json.parseFromSlice(JobState, alloc, recovered, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        try std.testing.expectEqualStrings("queued", parsed.value.phase);
        try std.testing.expect(parsed.value.cancel_requested);
        try std.testing.expect(parsed.value.cursor == null);
        try std.testing.expect(!parsed.value.force);
        try std.testing.expect(requiresDurableCancel(parsed.value));
        const pending = (try store.nextPendingMaintenanceAlloc(alloc)).?;
        defer alloc.free(pending);

        const terminal = (try store.loadJobAlloc(alloc, terminal_job_id)) orelse return error.TestUnexpectedResult;
        defer alloc.free(terminal);
        try std.testing.expectEqual(@as(usize, 2), store.jobs.count());
    }
}

test "table repair job recovery quarantines corrupt primary without blocking service" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/repair-job-corrupt-primary-{d}-{x}", .{ tmp.sub_path, testProcessId(), std.testing.random_seed });
    defer alloc.free(path);

    {
        var store = Store.init(alloc, .{});
        defer store.deinit();
        try attachOpenedTestStore(&store, alloc, path);
        const started = try store.startJob(alloc, "docs", .{ .target = "artifact" });
        defer alloc.free(started);
        var parsed = try std.json.parseFromSlice(JobState, alloc, started, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        const primary_key = try jobKey(alloc, parsed.value.job_id);
        defer alloc.free(primary_key);
        try store.opened_store.?.docstore.put(primary_key, "{\"job_id\":1,\"phase\":\"unknown\"}");
    }

    var store = Store.init(alloc, .{});
    defer store.deinit();
    try attachOpenedTestStore(&store, alloc, path);
    try std.testing.expectEqual(@as(usize, 0), store.jobs.count());
    try std.testing.expectEqual(@as(u64, 1), store.quarantinedRecordCount());
    const replacement = try store.startJob(alloc, "docs", .{ .target = "artifact" });
    defer alloc.free(replacement);
    var parsed_replacement = try std.json.parseFromSlice(JobState, alloc, replacement, .{ .ignore_unknown_fields = true });
    defer parsed_replacement.deinit();
    try std.testing.expect(parsed_replacement.value.job_id >= 2);
}

test "active repair job recovery quarantines malformed secondary entries" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidRepairJobState, activeJobIdFromKey(active_job_key_prefix));
    try std.testing.expectError(error.InvalidRepairJobState, activeJobIdFromKey(active_job_key_prefix ++ "short"));

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/repair-job-corrupt-marker-{d}-{x}", .{ tmp.sub_path, testProcessId(), std.testing.random_seed });
    defer alloc.free(path);
    {
        const opened = try alloc.create(OpenedStore);
        defer alloc.destroy(opened);
        opened.* = try OpenedStore.open(alloc, path);
        defer opened.deinit();
        try opened.docstore.put(active_job_key_prefix ++ "short", active_job_marker_value);
    }
    var store = Store.init(alloc, .{});
    defer store.deinit();
    try attachOpenedTestStore(&store, alloc, path);
    try std.testing.expectEqual(@as(u64, 1), store.quarantinedRecordCount());
    const active = try store.opened_store.?.docstore.scanPrefix(alloc, active_job_key_prefix);
    defer docstore_mod.DocStore.freeResults(alloc, active);
    try std.testing.expectEqual(@as(usize, 0), active.len);
}

test "table repair job recovery propagates parser allocation failures before quarantine" {
    const a = std.testing.allocator;
    const primary = try encodeState(a, .{
        .job_id = 17,
        .owner_table_id = 42,
        .table_name = "docs",
        .phase = "running",
        .repair_status = "in_progress",
        .target = "artifact",
        .cursor = "private\ncursor",
        .limit = 1,
        .created_at_millis = 1,
        .last_updated_at_millis = 2,
        .expires_at_millis = 3,
    });
    defer a.free(primary);
    const Check = struct {
        fn read(alloc: std.mem.Allocator, body: []const u8) !void {
            const parsed = try parseRecoveryJob(alloc, body, 17);
            defer parsed.deinit();
            try std.testing.expectEqual(@as(?u64, 42), parsed.value.owner_table_id);
            try std.testing.expectEqualStrings("private\ncursor", parsed.value.cursor.?);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Check.read, .{primary});
    try Check.read(a, primary);
    try std.testing.expectError(error.InvalidRepairJobState, parseRecoveryJob(a, primary, 18));
}

test "table repair job issuer ignores orphan scheduler IDs across cold reopens" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    const dir = workflow.NodeDirectory{ .root = root, .issuer = .data };
    const next: u64 = (1 << 51) + 17;
    {
        const issuer = try workflow.IssuerJournal.create(a, dir, .{ .session = null });
        defer issuer.destroy();
        const docs = (try issuer.ensureOpen()).docstore;
        try persistNextJobId(docs, a, next);
        for ([_]u64{ next + 10, std.math.maxInt(u64) }) |orphan| {
            const key = try activeJobKey(a, orphan);
            defer a.free(key);
            try docs.put(key, active_job_marker_value);
        }
    }
    for ([_]u64{ next, next + 1 }) |expected| {
        const issuer = try workflow.IssuerJournal.create(a, dir, .{ .session = null });
        defer issuer.destroy();
        var store = Store.init(a, .{ .issuer_seed = 77 });
        defer store.deinit();
        try store.borrowIssuer(issuer);
        const docs = issuer.opened.?.docstore;
        try std.testing.expectEqual(expected, try loadPersistedNextJobId(a, docs));
        if (expected == next) {
            const active = try docs.scanPrefix(a, active_job_key_prefix);
            defer docstore_mod.DocStore.freeResults(a, active);
            try std.testing.expectEqual(@as(usize, 0), active.len);
        }
        const bytes = try store.startJobForTable(a, "docs", 42, .{ .advance = false });
        defer a.free(bytes);
        const job = try parseRecoveryJob(a, bytes, expected);
        defer job.deinit();
        try std.testing.expectEqual(expected, job.value.job_id);
    }
}

test "table repair job issuer requires canonical primary IDs on every key page" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "", job_key_prefix, job_key_prefix ++ "0", job_key_prefix ++ "01", job_key_prefix ++ "+1", job_key_prefix ++ "9007199254740992" }) |key|
        try std.testing.expectError(error.CorruptInput, issuerJobIdFromKey(key));
    var backend = mem_backend.Backend.init(a, .{});
    defer backend.close();
    var runtime = try backend.runtimeStore(a, .{});
    defer runtime.deinit();
    var docs = try docstore_mod.DocStore.openRuntime(a, &runtime);
    defer docs.close();
    var store = Store.init(a, .{});
    defer store.deinit();
    for (0..durable_cleanup_scan_limit) |index| {
        const key = try jobKey(a, @intCast(index + 1));
        defer a.free(key);
        try docs.put(key, "opaque");
    }
    const next = durable_cleanup_scan_limit + 1;
    try store.verifyIssuerCounter(&docs, next);
    // This alias for 99 sorts after every canonical decimal on the first page.
    try docs.put(job_key_prefix ++ "9_9", "opaque");
    try std.testing.expectError(error.CorruptInput, store.verifyIssuerCounter(&docs, next));
}

test "table repair job issuer refuses a stale counter after terminal cleanup of the active index" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    const issuer = try workflow.IssuerJournal.create(a, .{ .root = root, .issuer = .data }, .{ .session = null });
    defer issuer.destroy();
    const id: u64 = (1 << 51) + 1;
    {
        var store = Store.init(a, .{ .issuer_seed = 1 });
        defer store.deinit();
        try store.borrowIssuer(issuer);
        const bytes = try store.startJobForTable(a, "docs", 9, .{ .target = "artifact", .advance = false });
        defer a.free(bytes);
        const job = try std.json.parseFromSlice(JobState, a, bytes, .{});
        defer job.deinit();
        try std.testing.expectEqual(id, job.value.job_id);
        a.free(try store.requestCancel(a, job.value));
    }
    const docs = issuer.opened.?.docstore;
    const active = try docs.scanPrefix(a, active_job_key_prefix);
    defer docstore_mod.DocStore.freeResults(a, active);
    try std.testing.expectEqual(@as(usize, 0), active.len);
    var reopened = Store.init(a, .{ .issuer_seed = 77 });
    defer reopened.deinit();
    try persistNextJobId(docs, a, id);
    try std.testing.expectError(error.CorruptInput, reopened.borrowIssuer(issuer));
    try docs.put(next_job_id_key, "broken");
    try std.testing.expectError(error.CorruptInput, reopened.borrowIssuer(issuer));
    try docs.putBatch(&.{}, &.{next_job_id_key});
    try std.testing.expectError(error.CorruptInput, reopened.borrowIssuer(issuer));
    try persistNextJobId(docs, a, id + 1);
    const key = try jobKey(a, id);
    defer a.free(key);
    const alias = try jobKey(a, id - 1);
    defer a.free(alias);
    const terminal = try docs.get(a, key);
    defer a.free(terminal);
    // Both primary keys pass the counter check. A terminal record under a
    // different job ID still must not populate the cache on its first read.
    try docs.put(alias, terminal);
    try reopened.borrowIssuer(issuer);
    try std.testing.expectError(error.InvalidRepairJobState, reopened.loadJobAlloc(a, id - 1));
    try std.testing.expect(!reopened.jobs.contains(id - 1));
    const recovered = (try reopened.loadJobAlloc(a, id)).?;
    defer a.free(recovered);
    try std.testing.expectEqualStrings(terminal, recovered);
    try std.testing.expectEqual(id + 1, (try reopened.reserveJobId()).job_id);
    reopened.next_job_id = std.math.maxInt(u53);
    try std.testing.expectEqual(std.math.maxInt(u53), (try reopened.reserveJobId()).job_id);
    try std.testing.expectError(error.JobIdExhausted, reopened.reserveJobId());
}

test "table repair job store persists monotonic next id across stale durable writes" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/repair-jobs-monotonic-next-id-{d}-{x}", .{ tmp.sub_path, testProcessId(), std.testing.random_seed });
    defer alloc.free(path);

    {
        var store = Store.init(alloc, .{});
        defer store.deinit();
        try attachOpenedTestStore(&store, alloc, path);

        const first = try store.reserveJobId();
        const second = try store.reserveJobId();
        try std.testing.expectEqual(@as(u64, 1), first.job_id);
        try std.testing.expectEqual(@as(u64, 2), second.job_id);

        const now_ms = nowMillis();
        const encoded_second = try encodeState(alloc, .{
            .job_id = second.job_id,
            .table_name = "docs",
            .phase = phaseString(.queued),
            .repair_status = repairStatusForPhase(.queued, false, false),
            .target = "artifact",
            .limit = 1,
            .result = .{ .limit = 1 },
            .created_at_millis = now_ms,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = now_ms + store.retentionMillis(),
        });
        defer alloc.free(encoded_second);
        try store.storeEncoded(second.job_id, encoded_second, second.next_job_id);

        const encoded_first = try encodeState(alloc, .{
            .job_id = first.job_id,
            .table_name = "docs",
            .phase = phaseString(.queued),
            .repair_status = repairStatusForPhase(.queued, false, false),
            .target = "artifact",
            .limit = 1,
            .result = .{ .limit = 1 },
            .created_at_millis = now_ms,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = now_ms + store.retentionMillis(),
        });
        defer alloc.free(encoded_first);
        try store.storeEncoded(first.job_id, encoded_first, first.next_job_id);
    }

    {
        var store = Store.init(alloc, .{});
        defer store.deinit();
        try attachOpenedTestStore(&store, alloc, path);

        const third = try store.startJob(alloc, "docs", .{ .target = "artifact", .limit = 1 });
        defer alloc.free(third);
        var parsed_third = try std.json.parseFromSlice(JobState, alloc, third, .{ .ignore_unknown_fields = true });
        defer parsed_third.deinit();
        try std.testing.expectEqual(@as(u64, 3), parsed_third.value.job_id);

        const first = (try store.loadJobAlloc(alloc, 1)) orelse return error.TestUnexpectedResult;
        defer alloc.free(first);
        var parsed_first = try std.json.parseFromSlice(JobState, alloc, first, .{ .ignore_unknown_fields = true });
        defer parsed_first.deinit();
        try std.testing.expectEqual(@as(u64, 1), parsed_first.value.job_id);

        const second = (try store.loadJobAlloc(alloc, 2)) orelse return error.TestUnexpectedResult;
        defer alloc.free(second);
        var parsed_second = try std.json.parseFromSlice(JobState, alloc, second, .{ .ignore_unknown_fields = true });
        defer parsed_second.deinit();
        try std.testing.expectEqual(@as(u64, 2), parsed_second.value.job_id);
    }
}

test "table repair job cleanup pages durable expired jobs" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/repair-jobs-cleanup-page-{d}-{x}", .{ tmp.sub_path, testProcessId(), std.testing.random_seed });
    defer alloc.free(path);

    var store = Store.init(alloc, .{});
    defer store.deinit();
    try attachOpenedTestStore(&store, alloc, path);

    const now_ms = nowMillis();
    var id: u64 = 1;
    while (id <= @as(u64, @intCast(durable_cleanup_scan_limit + 2))) : (id += 1) {
        const encoded = try encodeState(alloc, .{
            .job_id = id,
            .table_name = "docs",
            .phase = phaseString(.succeeded),
            .repair_status = repairStatusForPhase(.succeeded, false, false),
            .target = "artifact",
            .limit = 1,
            .result = .{ .limit = 1 },
            .created_at_millis = now_ms - 2,
            .last_updated_at_millis = now_ms - 2,
            .expires_at_millis = now_ms - 1,
        });
        defer alloc.free(encoded);
        try store.storeEncoded(id, encoded, null);
    }

    store.cleanupExpiredJobs();
    const first_remaining = try store.opened_store.?.docstore.scanPrefix(alloc, job_key_prefix);
    defer docstore_mod.DocStore.freeResults(alloc, first_remaining);
    try std.testing.expectEqual(@as(usize, 2), first_remaining.len);

    store.cleanupExpiredJobs();
    const throttled_remaining = try store.opened_store.?.docstore.scanPrefix(alloc, job_key_prefix);
    defer docstore_mod.DocStore.freeResults(alloc, throttled_remaining);
    try std.testing.expectEqual(@as(usize, 2), throttled_remaining.len);

    store.last_durable_cleanup_ms = 0;
    store.cleanupExpiredJobs();
    const final_remaining = try store.opened_store.?.docstore.scanPrefix(alloc, job_key_prefix);
    defer docstore_mod.DocStore.freeResults(alloc, final_remaining);
    try std.testing.expectEqual(@as(usize, 0), final_remaining.len);
}

test "durable index controls preserve cursor fence and intent across interrupted recovery" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]db_mod.types.IndexRepairControl{ .pause_automatic, .resume_automatic, .cancel_current_attempt }) |control| {
        const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/{s}", .{ tmp.sub_path, @tagName(control) });
        defer alloc.free(path);
        var interrupted: ?[]u8 = null;
        defer if (interrupted) |bytes| alloc.free(bytes);
        {
            var store = Store.init(alloc, .{});
            defer store.deinit();
            try attachOpenedTestStore(&store, alloc, path);
            const started = try store.startJob(alloc, "docs", .{ .target = "index", .index = "dense", .control = control, .repair_id = "17" });
            defer alloc.free(started);
            const queued_json = (try store.nextPendingMaintenanceAlloc(alloc)).?;
            defer alloc.free(queued_json);
            var queued = try std.json.parseFromSlice(JobState, alloc, queued_json, .{});
            defer queued.deinit();
            const begin = try store.beginAdvance(alloc, queued.value);
            defer alloc.free(begin.encoded);
            var running = try std.json.parseFromSlice(JobState, alloc, begin.encoded, .{});
            defer running.deinit();
            var cursor = "64:".*;
            const completed = try store.recordPass(alloc, running.value, .{ .scanned = 64, .groups_scanned = 64, .controls_applied = 64, .has_more = true, .debt_remaining = true, .next_cursor = &cursor });
            defer alloc.free(completed);
            var next = try std.json.parseFromSlice(JobState, alloc, completed, .{});
            defer next.deinit();
            const second = try store.beginAdvance(alloc, next.value);
            interrupted = second.encoded;
            // Stop with the second page in flight; recovery must reissue its
            // exact intent, rather than restart at group zero or perform repair.
        }
        {
            var store = Store.init(alloc, .{});
            defer store.deinit();
            try attachOpenedTestStore(&store, alloc, path);
            var total_groups: u64 = 64;
            while (try store.nextPendingMaintenanceAlloc(alloc)) |queued_json| {
                defer alloc.free(queued_json);
                var queued = try std.json.parseFromSlice(JobState, alloc, queued_json, .{});
                defer queued.deinit();
                try std.testing.expectEqual(control, queued.value.control.?);
                try std.testing.expectEqualStrings("17", queued.value.repair_id.?);
                const expected_cursor = try std.fmt.allocPrint(alloc, "{d}:", .{total_groups});
                defer alloc.free(expected_cursor);
                try std.testing.expectEqualStrings(expected_cursor, queued.value.cursor.?);
                const begin = try store.beginAdvance(alloc, queued.value);
                defer alloc.free(begin.encoded);
                var running = try std.json.parseFromSlice(JobState, alloc, begin.encoded, .{});
                defer running.deinit();
                if (total_groups == 64) {
                    var old = try std.json.parseFromSlice(JobState, alloc, interrupted.?, .{});
                    defer old.deinit();
                    const stale = try store.recordPass(alloc, old.value, .{ .scanned = 999 });
                    defer alloc.free(stale);
                    try std.testing.expectEqualStrings(begin.encoded, stale);
                }
                const count = @min(@as(u64, 64), 130 - total_groups);
                total_groups += count;
                const cursor = if (total_groups < 130) try std.fmt.allocPrint(alloc, "{d}:", .{total_groups}) else null;
                defer if (cursor) |bytes| alloc.free(bytes);
                const result = try store.recordPass(alloc, running.value, .{ .scanned = count, .groups_scanned = count, .controls_applied = count, .has_more = cursor != null, .debt_remaining = true, .next_cursor = cursor });
                defer alloc.free(result);
                var state = try std.json.parseFromSlice(JobState, alloc, result, .{});
                defer state.deinit();
                if (total_groups == 130) {
                    try std.testing.expectEqualStrings("succeeded", state.value.phase);
                    try std.testing.expectEqual(@as(u64, 130), state.value.result.controls_applied);
                }
            }
            try std.testing.expectEqual(@as(u64, 130), total_groups);
        }
    }
}

test "cancelling a control traversal stops without issuing inverse controls" {
    const alloc = std.testing.allocator;
    for ([_]bool{ false, true }) |retry_failure| {
        var store = Store.init(alloc, .{});
        defer store.deinit();
        const encoded = try store.startJob(alloc, "docs", .{ .target = "index", .index = "dense", .control = .resume_automatic, .repair_id = "17", .cursor = "64:" });
        defer alloc.free(encoded);
        var queued = try std.json.parseFromSlice(JobState, alloc, encoded, .{});
        defer queued.deinit();
        const begun = try store.beginAdvance(alloc, queued.value);
        defer alloc.free(begun.encoded);
        var running = try std.json.parseFromSlice(JobState, alloc, begun.encoded, .{});
        defer running.deinit();
        const cancelled = try store.requestCancel(alloc, running.value);
        defer alloc.free(cancelled);
        var next_cursor = "128:".*;
        const stopped = if (retry_failure)
            try store.recordRetryableFailure(alloc, running.value, "RepairOwnershipLost")
        else
            try store.recordPass(alloc, running.value, .{ .controls_applied = 64, .has_more = true, .next_cursor = &next_cursor, .debt_remaining = true, .in_progress = 1 });
        defer alloc.free(stopped);
        var final = try std.json.parseFromSlice(JobState, alloc, stopped, .{});
        defer final.deinit();
        try std.testing.expectEqualStrings("cancelled", final.value.phase);
        try std.testing.expectEqual(db_mod.types.IndexRepairControl.resume_automatic, final.value.control.?);
        try std.testing.expect(!requiresDurableCancel(final.value));
        try std.testing.expect((try store.nextPendingMaintenanceAlloc(alloc)) == null);
        const stale = try store.beginAdvance(alloc, running.value);
        defer alloc.free(stale.encoded);
        try std.testing.expect(!stale.started);
    }
}

test "repair job waits for pending work despite failed documents" {
    const a = std.testing.allocator;
    var store = Store.init(a, .{});
    defer store.deinit();
    var result = try runOnePassForTest(a, &store, .{ .target = "index", .index = "dv_a" }, .{ .failed = 1, .in_progress = 1, .indexes_degraded_after = 1, .unresolved = 2, .debt_remaining = true });
    defer result.deinit();
    try std.testing.expectEqualStrings("queued", result.value.phase);
    try std.testing.expect(!isTerminalPhase(result.value.phase));
    const begin = try store.beginAdvance(a, result.value);
    defer a.free(begin.encoded);
    var running = try std.json.parseFromSlice(JobState, a, begin.encoded, .{});
    defer running.deinit();
    const updated = try store.recordPass(a, running.value, .{});
    defer a.free(updated);
    var finished = try std.json.parseFromSlice(JobState, a, updated, .{});
    defer finished.deinit();
    try std.testing.expectEqualStrings("completed_with_failures", finished.value.phase);
    try std.testing.expectEqual(@as(u64, 0), finished.value.result.in_progress);
    try std.testing.expectEqual(@as(u64, 1), finished.value.result.failed);
}

test "async repair job pending gauges remain bounded across polls and settle on publication" {
    const a = std.testing.allocator;
    for ([_]StartRequest{
        .{ .target = "artifact", .kind = .asset },
        .{ .target = "artifact", .kind = .asset, .index = "document_text" },
        .{ .target = "index", .index = "document_text" },
    }) |req| {
        var store = Store.init(a, .{});
        defer store.deinit();
        var current = try runOnePassForTest(a, &store, req, .{
            .scanned = 1,
            .reprocessed = 1,
            .in_progress = 1,
            .unresolved = 1,
            .has_more = true,
            .debt_remaining = true,
        });
        defer current.deinit();
        // Polls use serialized state just like separate HTTP requests or a
        // recovered owner. They must not count another provider submission.
        for (0..4) |i| {
            const begin = try store.beginAdvance(a, current.value);
            defer a.free(begin.encoded);
            var running = try std.json.parseFromSlice(JobState, a, begin.encoded, .{});
            defer running.deinit();
            const complete = i == 3;
            const encoded = try store.recordPass(a, running.value, if (complete)
                .{ .scanned = 1, .repaired = 1 }
            else
                .{ .scanned = 1, .in_progress = 1, .unresolved = 1, .debt_remaining = true });
            defer a.free(encoded);
            const next = try std.json.parseFromSlice(JobState, a, encoded, .{ .allocate = .alloc_always });
            current.deinit();
            current = next;
            try std.testing.expectEqual(@as(u64, 1), current.value.result.reprocessed);
            try std.testing.expectEqual(@as(u64, if (complete) 0 else 1), current.value.result.in_progress);
            try std.testing.expectEqual(@as(u64, if (complete) 0 else 1), current.value.result.unresolved);
            try std.testing.expectEqualStrings(if (complete) "succeeded" else "queued", current.value.phase);
        }
        try std.testing.expectEqual(@as(u64, 1), current.value.result.repaired);
    }
}

test "artifact repair final pass keeps earlier failures while clearing pending gauges" {
    const a = std.testing.allocator;
    var store = Store.init(a, .{});
    defer store.deinit();
    var first = try runOnePassForTest(a, &store, .{ .target = "artifact", .kind = .asset }, .{
        .scanned = 1,
        .failed = 1,
        .unresolved = 1,
        .has_more = true,
        .debt_remaining = true,
    });
    defer first.deinit();
    const begin = try store.beginAdvance(a, first.value);
    defer a.free(begin.encoded);
    var running = try std.json.parseFromSlice(JobState, a, begin.encoded, .{});
    defer running.deinit();
    const encoded = try store.recordPass(a, running.value, .{ .scanned = 1, .repaired = 1 });
    defer a.free(encoded);
    var final = try std.json.parseFromSlice(JobState, a, encoded, .{});
    defer final.deinit();
    try std.testing.expectEqualStrings("completed_with_failures", final.value.phase);
    try std.testing.expectEqual(@as(u64, 1), final.value.result.failed);
    try std.testing.expectEqual(@as(u64, 1), final.value.result.repaired);
    try std.testing.expectEqual(@as(u64, 0), final.value.result.in_progress);
    try std.testing.expectEqual(@as(u64, 0), final.value.result.unresolved);
    try std.testing.expect(final.value.result.debt_remaining);
}

test "table repair job continues bounded passes across restart" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/repair-resume", .{tmp.sub_path});
    defer a.free(path);

    {
        var store = Store.init(a, .{});
        defer store.deinit();
        try attachOpenedTestStore(&store, a, path);
        const started = try store.startJobForTable(a, "docs", 17, .{ .target = "index", .index = "semantic", .limit = 100 });
        defer a.free(started);
        const state = try std.json.parseFromSlice(JobState, a, started, .{});
        defer state.deinit();
        const begin = try store.beginAdvance(a, state.value);
        defer a.free(begin.encoded);
        const running = try std.json.parseFromSlice(JobState, a, begin.encoded, .{});
        defer running.deinit();
        var cursor = "1:doc100".*;
        const next = try store.recordPass(a, running.value, .{
            .repaired = 100,
            .has_more = true,
            .next_cursor = &cursor,
        });
        defer a.free(next);
    }

    var store = Store.init(a, .{});
    defer store.deinit();
    try attachOpenedTestStore(&store, a, path);
    const pending = (try store.nextPendingMaintenanceAlloc(a)) orelse return error.TestUnexpectedResult;
    defer a.free(pending);
    const state = try std.json.parseFromSlice(JobState, a, pending, .{});
    defer state.deinit();
    try std.testing.expectEqualStrings("1:doc100", state.value.cursor.?);
    try std.testing.expectEqual(@as(?u64, 17), state.value.owner_table_id);
    const begin = try store.beginAdvance(a, state.value);
    defer a.free(begin.encoded);
    const running = try std.json.parseFromSlice(JobState, a, begin.encoded, .{});
    defer running.deinit();
    const finished = try store.recordPass(a, running.value, .{ .repaired = 21 });
    defer a.free(finished);
    const complete = try std.json.parseFromSlice(JobState, a, finished, .{});
    defer complete.deinit();
    try std.testing.expectEqualStrings("succeeded", complete.value.phase);
    try std.testing.expectEqual(@as(u64, 121), complete.value.result.repaired);
    try std.testing.expectEqual(@as(?u64, 17), complete.value.owner_table_id);
    try std.testing.expect((try store.nextPendingMaintenanceAlloc(a)) == null);
}

test "automatic repair reclaims an expired lease and defers a stalled cursor" {
    const a = std.testing.allocator;
    var store = Store.init(a, .{});
    defer store.deinit();
    const initial = try store.startJob(a, "docs", .{ .cursor = "page" });
    defer a.free(initial);
    const started = try std.json.parseFromSlice(JobState, a, initial, .{});
    defer started.deinit();
    const claim = try store.beginAdvance(a, started.value);
    defer a.free(claim.encoded);
    const running = try std.json.parseFromSlice(JobState, a, claim.encoded, .{});
    defer running.deinit();
    try std.testing.expect((try store.nextPendingMaintenanceAlloc(a)) == null);

    var expired = running.value;
    expired.last_updated_at_millis = nowMillis() -| running_lease_timeout_ms;
    const expired_json = try encodeState(a, expired);
    defer a.free(expired_json);
    try store.storeEncodedLocked(expired.job_id, expired_json, null);
    const pending = (try store.nextPendingMaintenanceAlloc(a)) orelse return error.TestUnexpectedResult;
    defer a.free(pending);
    const reclaim = try store.beginAdvance(a, expired);
    defer a.free(reclaim.encoded);
    try std.testing.expect(reclaim.started);
    const reclaimed = try std.json.parseFromSlice(JobState, a, reclaim.encoded, .{});
    defer reclaimed.deinit();
    try std.testing.expectEqual(expired.attempt_id + 1, reclaimed.value.attempt_id);

    const observed = try store.recordPass(a, reclaimed.value, .{
        .in_progress = 1,
        .has_more = true,
        .next_cursor = @constCast("page"),
    });
    defer a.free(observed);
    const waiting = try std.json.parseFromSlice(JobState, a, observed, .{});
    defer waiting.deinit();
    try std.testing.expect(waiting.value.next_retry_at_millis > waiting.value.last_updated_at_millis);
    try std.testing.expect((try store.nextPendingMaintenanceAlloc(a)) == null);
}

test "table repair job verifies earlier pending shards before success" {
    const a = std.testing.allocator;
    var store = Store.init(a, .{});
    defer store.deinit();
    var state = try store.startJob(a, "docs", .{ .target = "index", .index = "semantic", .limit = 1, .force = true, .advance = false });
    defer a.free(state);
    var next_shard = "2:".*;
    const passes: []const db_mod.types.ArtifactRepairResult = &.{
        .{ .scanned = 1, .in_progress = 1, .has_more = true, .debt_remaining = true, .next_cursor = &next_shard },
        .{ .scanned = 1 },
        .{ .scanned = 1 },
    };
    for (passes, 0..) |pass, i| {
        const current = try std.json.parseFromSlice(JobState, a, state, .{});
        defer current.deinit();
        const claim = try store.beginAdvance(a, current.value);
        defer a.free(claim.encoded);
        try std.testing.expect(claim.started);
        const running = try std.json.parseFromSlice(JobState, a, claim.encoded, .{});
        defer running.deinit();
        const updated = try store.recordPass(a, running.value, pass);
        a.free(state);
        state = updated;
        const next = try std.json.parseFromSlice(JobState, a, state, .{});
        defer next.deinit();
        try std.testing.expectEqualStrings(if (i == passes.len - 1) "succeeded" else "queued", next.value.phase);
        if (i == 0) {
            try std.testing.expect(next.value.pending_observation != null);
            try std.testing.expect(next.value.force);
        }
        if (i == 1) {
            try std.testing.expect(next.value.cursor == null);
            try std.testing.expect(next.value.pending_observation == null);
            try std.testing.expect(!next.value.force);
        }
    }
}

test "table index repair polls only pending groups and records terminal failure" {
    const a = std.testing.allocator;
    var store = Store.init(a, .{});
    defer store.deinit();
    var state = try store.startJob(a, "docs", .{ .target = "index", .index = "semantic", .limit = 1, .force = true, .advance = false });
    defer a.free(state);
    var group = [_]u64{1};
    var next = "2:".*;
    var terminal = "IndexRepairConfigurationChanged".*;
    const passes: []const db_mod.types.ArtifactRepairResult = &.{
        .{ .scanned = 1, .in_progress = 1, .has_more = true, .debt_remaining = true, .next_cursor = &next, .pending_index_groups = &group },
        .{ .scanned = 1, .pending_index_groups = &.{} },
        .{ .scanned = 1, .failed = 1, .debt_remaining = true, .terminal_error = &terminal, .pending_index_groups = &.{} },
    };
    for (passes, 0..) |pass, i| {
        const current = try std.json.parseFromSlice(JobState, a, state, .{});
        defer current.deinit();
        if (i == 2) {
            try std.testing.expectEqualSlices(u64, &group, current.value.observe_index_groups.?);
            try std.testing.expect(!current.value.force);
            try std.testing.expect(current.value.cursor == null);
        }
        const claim = try store.beginAdvance(a, current.value);
        defer a.free(claim.encoded);
        try std.testing.expect(claim.started);
        const running = try std.json.parseFromSlice(JobState, a, claim.encoded, .{});
        defer running.deinit();
        const updated = try store.recordPass(a, running.value, pass);
        a.free(state);
        state = updated;
    }
    const completed = try std.json.parseFromSlice(JobState, a, state, .{});
    defer completed.deinit();
    try std.testing.expectEqualStrings("completed_with_failures", completed.value.phase);
    try std.testing.expectEqualStrings(&terminal, completed.value.last_error.?);
}

test "table index repair rediscovers groups when observation becomes stale" {
    const a = std.testing.allocator;
    var store = Store.init(a, .{});
    defer store.deinit();
    var state = try store.startJob(a, "docs", .{ .target = "index", .index = "semantic", .limit = 1, .force = true, .advance = false });
    defer a.free(state);
    var group = [_]u64{1};
    const passes: []const db_mod.types.ArtifactRepairResult = &.{
        .{ .scanned = 1, .failed = 1, .in_progress = 1, .debt_remaining = true, .pending_index_groups = &group },
        .{ .observed_only = true, .failed = 1, .observation_changed = true, .pending_index_groups = &.{} },
    };
    for (passes, 0..) |pass, i| {
        const current = try std.json.parseFromSlice(JobState, a, state, .{});
        defer current.deinit();
        if (i == 1) try std.testing.expectEqualSlices(u64, &group, current.value.observe_index_groups.?);
        const claim = try store.beginAdvance(a, current.value);
        defer a.free(claim.encoded);
        try std.testing.expect(claim.started);
        const running = try std.json.parseFromSlice(JobState, a, claim.encoded, .{});
        defer running.deinit();
        const updated = try store.recordPass(a, running.value, pass);
        a.free(state);
        state = updated;
    }
    const queued = try std.json.parseFromSlice(JobState, a, state, .{});
    defer queued.deinit();
    try std.testing.expectEqualStrings("queued", queued.value.phase);
    try std.testing.expect(queued.value.observe_index_groups == null);
    try std.testing.expect(queued.value.pending_index_groups == null);
    try std.testing.expect(queued.value.cursor == null);
    try std.testing.expect(!queued.value.force);
    try std.testing.expectEqual(@as(u64, 0), queued.value.result.failed);
    const resumed = try store.beginAdvance(a, queued.value);
    defer a.free(resumed.encoded);
    try std.testing.expect(resumed.started);
    const resumed_state = try std.json.parseFromSlice(JobState, a, resumed.encoded, .{});
    defer resumed_state.deinit();
    const final = try store.recordPass(a, resumed_state.value, .{ .scanned = 1 });
    defer a.free(final);
    const parsed_final = try std.json.parseFromSlice(JobState, a, final, .{});
    defer parsed_final.deinit();
    try std.testing.expectEqualStrings("succeeded", parsed_final.value.phase);
    try std.testing.expect(!parsed_final.value.result.debt_remaining);
}

test "table repair job dispatches later shards before resuming parked document pages" {
    try testParkedDocumentPageScheduling(false);
}

test "table repair job backs off only the parked shard that is still pending" {
    try testParkedDocumentPageScheduling(true);
}

fn testParkedDocumentPageScheduling(automatic: bool) !void {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();
    var state = try store.startJob(alloc, "docs", .{ .target = "index", .index = "semantic", .limit = 1, .force = true, .advance = automatic });
    defer alloc.free(state);

    var shard_one = "1:".*;
    var shard_two = "2:".*;
    var shard_three = "3:".*;
    var first = [_][]u8{&shard_one};
    var second = [_][]u8{&shard_two};
    const passes: []const db_mod.types.ArtifactRepairResult = &.{
        .{ .scanned = 1, .in_progress = 1, .document_replay_in_progress = 1, .has_more = true, .next_cursor = &shard_two, .pending_document_pages = &first, .pending_index_groups = &.{}, .debt_remaining = true },
        .{ .scanned = 1, .in_progress = 1, .document_replay_in_progress = 1, .has_more = true, .next_cursor = &shard_three, .pending_document_pages = &second, .pending_index_groups = &.{}, .debt_remaining = true },
        .{ .scanned = 1, .pending_index_groups = &.{} },
        .{ .scanned = 1, .in_progress = 1, .document_replay_in_progress = 1, .pending_document_pages = &first, .pending_index_groups = &.{}, .debt_remaining = true },
        .{ .scanned = 1, .repaired = 1, .pending_index_groups = &.{} },
        .{ .scanned = 1, .repaired = 1, .pending_index_groups = &.{} },
    };
    const cursors: []const ?[]const u8 = &.{ null, "2:", "3:", "1:", "2:", "1:" };
    for (passes, cursors, 0..) |pass, cursor, i| {
        const current = try record_reader.parseFromSlice(JobState, alloc, state, .{});
        defer current.deinit();
        try std.testing.expectEqualDeep(cursor, current.value.cursor);
        try std.testing.expectEqual(i >= 3, current.value.resume_document_page);
        try std.testing.expectEqual(i < 3, current.value.force);

        if (automatic) {
            if (i == 5) {
                try std.testing.expect(current.value.next_retry_at_millis > current.value.last_updated_at_millis);
                return;
            }
            try std.testing.expectEqual(@as(u64, 0), current.value.next_retry_at_millis);
        }

        const claim = try store.beginAdvance(alloc, current.value);
        defer alloc.free(claim.encoded);
        try std.testing.expect(claim.started);
        const running = try record_reader.parseFromSlice(JobState, alloc, claim.encoded, .{});
        defer running.deinit();
        const updated = try store.recordPass(alloc, running.value, pass);
        alloc.free(state);
        state = updated;
    }
    const completed = try record_reader.parseFromSlice(JobState, alloc, state, .{});
    defer completed.deinit();
    try std.testing.expectEqualStrings("succeeded", completed.value.phase);
    try std.testing.expectEqual(@as(u64, 2), completed.value.result.repaired);
}

test "table repair job commits stationary page failures only when the page settles" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();
    var state = try store.startJob(alloc, "docs", .{ .target = "artifact", .limit = 2, .advance = false });
    defer alloc.free(state);
    for (0..3) |i| {
        const current = try std.json.parseFromSlice(JobState, alloc, state, .{});
        defer current.deinit();
        try std.testing.expectEqual(@as(u64, 0), current.value.result.failed);
        try std.testing.expectEqual(@as(u64, 0), current.value.result.missing_source_docs);

        const claim = try store.beginAdvance(alloc, current.value);
        defer alloc.free(claim.encoded);
        try std.testing.expect(claim.started);
        const running = try std.json.parseFromSlice(JobState, alloc, claim.encoded, .{});
        defer running.deinit();
        const pass: db_mod.types.ArtifactRepairResult = if (i < 2)
            .{ .scanned = 2, .has_more = true, .in_progress = 1, .failed = 1, .missing_source_docs = 1, .debt_remaining = true }
        else
            .{ .scanned = 2, .repaired = 2 };
        const updated = try store.recordPass(alloc, running.value, pass);
        alloc.free(state);
        state = updated;
    }
    const completed = try std.json.parseFromSlice(JobState, alloc, state, .{});
    defer completed.deinit();
    try std.testing.expectEqualStrings("succeeded", completed.value.phase);
    try std.testing.expect(!completed.value.result.debt_remaining);
}

test "table repair job persists a large parked backlog separately across restart" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/independent-repair-pages", .{tmp.sub_path});
    defer alloc.free(path);
    const long_cursor = try alloc.alloc(u8, 48 * 1024);
    defer alloc.free(long_cursor);
    @memset(long_cursor, 'b');
    var parked: [24][]u8 = undefined;
    @memset(&parked, long_cursor);
    try std.testing.expect(parked.len * long_cursor.len > max_job_record_bytes);

    var job_id: u64 = undefined;
    {
        var store = Store.init(alloc, .{});
        defer store.deinit();
        try attachOpenedTestStore(&store, alloc, path);
        const started = try store.startJob(alloc, "docs", .{ .target = "index", .index = "semantic", .limit = 1, .advance = false });
        defer alloc.free(started);
        const queued = try std.json.parseFromSlice(JobState, alloc, started, .{});
        defer queued.deinit();
        job_id = queued.value.job_id;
        const claim = try store.beginAdvance(alloc, queued.value);
        defer alloc.free(claim.encoded);
        const running = try std.json.parseFromSlice(JobState, alloc, claim.encoded, .{});
        defer running.deinit();

        var next_shard = "100:".*;
        const dispatch = try store.recordPass(alloc, running.value, .{
            .has_more = true,
            .debt_remaining = true,
            .next_cursor = &next_shard,
            .pending_document_pages = &parked,
        });
        defer alloc.free(dispatch);
        try std.testing.expect(dispatch.len < 4096);
    }

    var store = Store.init(alloc, .{});
    defer store.deinit();
    try attachOpenedTestStore(&store, alloc, path);
    const loaded = (try store.loadJobAlloc(alloc, job_id)).?;
    defer alloc.free(loaded);
    const queued = try std.json.parseFromSlice(JobState, alloc, loaded, .{});
    defer queued.deinit();
    const claim = try store.beginAdvance(alloc, queued.value);
    defer alloc.free(claim.encoded);
    const running = try std.json.parseFromSlice(JobState, alloc, claim.encoded, .{});
    defer running.deinit();
    const resumed = try store.recordPass(alloc, running.value, .{});
    defer alloc.free(resumed);
    const selected = try std.json.parseFromSlice(JobState, alloc, resumed, .{});
    defer selected.deinit();
    try std.testing.expect(selected.value.resume_document_page);
    try std.testing.expect(selected.value.pending_document_pages == null);
    try std.testing.expectEqualStrings(long_cursor, selected.value.cursor.?);
    try std.testing.expect(resumed.len < max_job_record_bytes);
    const prefix = ParkedPageKey.jobEpoch(job_id, selected.value.document_page_epoch);
    const remaining = try store.opened_store.?.docstore.scanPrefixPage(alloc, &prefix, null, parked.len);
    defer docstore_mod.DocStore.freeResults(alloc, remaining);
    try std.testing.expectEqual(parked.len - 1, remaining.len);

    const resumed_claim = try store.beginAdvance(alloc, selected.value);
    defer alloc.free(resumed_claim.encoded);
    const resumed_running = try std.json.parseFromSlice(JobState, alloc, resumed_claim.encoded, .{});
    defer resumed_running.deinit();
    const reset = try store.recordPass(alloc, resumed_running.value, .{ .observation_changed = true });
    defer alloc.free(reset);
    const reset_state = try std.json.parseFromSlice(JobState, alloc, reset, .{});
    defer reset_state.deinit();
    try std.testing.expectEqual(selected.value.document_page_epoch + 1, reset_state.value.document_page_epoch);
    try std.testing.expect(!reset_state.value.resume_document_page and reset_state.value.cursor == null);
    const active_prefix = ParkedPageKey.jobEpoch(job_id, reset_state.value.document_page_epoch);
    const active_key = ParkedPageKey.encode(active_prefix, 0, reset_state.value.attempt_id, 0);
    const queue = store.opened_store.?.docstore;
    try queue.putBatch(&.{.{ .key = &active_key, .value = long_cursor }}, &.{});
    store.cleanupExpiredJobs();
    const retired = try store.opened_store.?.docstore.scanPrefixPage(alloc, &prefix, null, 1);
    defer docstore_mod.DocStore.freeResults(alloc, retired);
    try std.testing.expectEqual(@as(usize, 0), retired.len);
    const active = try queue.scanPrefixKeysPage(alloc, &active_prefix, null, 1);
    defer {
        for (active) |key| alloc.free(key);
        alloc.free(active);
    }
    try std.testing.expectEqual(@as(usize, 1), active.len);
    try std.testing.expectEqualSlices(u8, &active_key, active[0]);
}
