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
const docstore_mod = @import("antfly_local_sources").storage_docstore;
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const platform_time = @import("antfly_platform").time;

pub const NodeDirectory = workflow.NodeDirectory;

pub const StoreConfig = struct {
    issuer_seed: ?u52 = null,
    artifact_reprocess_job_store_path: ?[]const u8 = null,
    artifact_reprocess_job_retention_ms: ?u64 = null,
};

const workflow = @import("workflow_storage.zig");
pub const OpenedStore = workflow.OpenedStore;

pub const JobPhase = enum {
    queued,
    running,
    succeeded,
    failed,
    cancelled,
};

pub const StartRequest = struct {
    model_binding: ?db_mod.types.ModelRotation.Binding = null,
    selection: db_mod.types.ArtifactReprocessSelection = .all,
    reasons: []const db_mod.types.ReviewReason = &.{},
    from_key: []const u8 = "",
    to_key: []const u8 = "",
    limit: u32 = 100,
    advance: bool = true,
};

pub const JobState = struct {
    model_binding: ?db_mod.types.ModelRotation.Binding = null,
    selection: db_mod.types.ArtifactReprocessSelection = .all,
    reasons: []const db_mod.types.ReviewReason = &.{},
    job_id: u64,
    attempt_id: u64 = 0,
    /// Private catalog identity captured by the issuer. The request cannot
    /// choose it and a later table with this name cannot inherit the job.
    owner_table_id: ?u64 = null,
    table_name: []const u8,
    artifact_name: []const u8,
    phase: []const u8,
    reprocess_status: []const u8,
    from_key: []const u8,
    to_key: []const u8,
    limit: u32,
    next_key: ?[]const u8 = null,
    scanned: usize = 0,
    reprocessed: usize = 0,
    skipped: usize = 0,
    failed: usize = 0,
    pending_shards: usize = 0,
    failures: []const db_mod.types.DocumentArtifactReprocessFailure = &.{},
    shard_cursors: []const db_mod.types.DocumentArtifactReprocessShardCursor = &.{},
    last_error: ?[]const u8 = null,
    cancel_requested: bool = false,
    created_at_millis: u64,
    last_updated_at_millis: u64,
    expires_at_millis: u64,
};

pub const BeginAdvanceResult = struct {
    encoded: []u8,
    owner: ?struct { store: *Store, job_id: u64 } = null,

    pub fn started(self: @This()) bool {
        return self.owner != null;
    }

    pub fn deinit(self: @This(), alloc: std.mem.Allocator) void {
        alloc.free(self.encoded);
        if (self.owner) |owner| {
            const store = owner.store;
            lockAtomic(&store.mutex);
            defer store.mutex.unlock();
            const removed = store.advances.fetchRemove(owner.job_id).?;
            if (removed.value) store.next_expiry_ms = 0;
        }
    }
};

pub const Store = struct {
    alloc: std.mem.Allocator,
    cfg: StoreConfig,
    // A standalone server can borrow its repair database. Only a dedicated
    // store owns the handle and closes it after the last request has drained.
    docstore: ?*docstore_mod.DocStore = null,
    opened_store: ?*OpenedStore = null,
    node: ?*workflow.IssuerJournal = null,
    mutex: std.atomic.Mutex = .unlocked,
    // Without a durable store this map owns every live record. With one,
    // it is a bounded cache. Large records go directly to the caller.
    jobs: std.AutoArrayHashMapUnmanaged(u64, Entry) = .empty,
    // A slow pass can outlive the persisted timeout or its cache entry.
    // Keep one ID per live handler. The flag asks cleanup to revisit an
    // overdue job once its handler exits, including on an error path.
    advances: std.AutoHashMapUnmanaged(u64, bool) = .empty,
    next_job_id: u64 = 1,
    cached_bytes: usize = 0,
    victim: usize = 0,
    cleanup_offset: ?usize = null,
    history_cursor: ?[]u8 = null,
    next_expiry_ms: u64 = std.math.maxInt(u64),

    const page_rows: usize = 64;
    const page_bytes = 512 * 1024;
    const Entry = struct { bytes: []u8, expires_at_millis: u64 };
    const History = struct { job_id: u64, phase: []const u8, expires_at_millis: u64 };

    pub fn init(alloc: std.mem.Allocator, cfg: StoreConfig) Store {
        return .{
            .alloc = alloc,
            .cfg = cfg,
        };
    }

    pub fn deinit(self: *Store) void {
        if (self.node) |node| node.destroy();
        if (self.history_cursor) |key| self.alloc.free(key);
        for (self.jobs.values()) |value| self.alloc.free(value.bytes);
        self.jobs.deinit(self.alloc);
        self.advances.deinit(self.alloc);
        if (self.opened_store) |store| {
            store.deinit();
            self.alloc.destroy(store);
        }
        self.* = undefined;
    }

    pub fn retentionMillis(self: *const Store) u64 {
        return self.cfg.artifact_reprocess_job_retention_ms orelse 86_400_000;
    }

    pub fn attachOpenedStore(self: *Store, opened: *OpenedStore) !void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        try self.attachLocked(opened.docstore);
        self.opened_store = opened;
    }

    pub fn attachBorrowedStore(self: *Store, store: *docstore_mod.DocStore) !void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        try self.attachLocked(store);
    }

    fn attachLocked(self: *Store, store: *docstore_mod.DocStore) !void {
        if (self.docstore != null or self.jobs.count() != 0) return error.AlreadyInitialized;
        try self.recoverPersistedJobsLocked(store);
        self.docstore = store;
    }

    // Keep creation lazy on a fresh voter. An already allocated issuer must
    // authenticate its journal and recover its cursor before serving requests.
    pub fn configureNodeDirectory(self: *Store, dir: NodeDirectory, storage: workflow.Context) !void {
        if (self.node != null or self.docstore != null or self.jobs.count() != 0) return error.AlreadyInitialized;
        const node = try workflow.IssuerJournal.create(self.alloc, dir, storage);
        errdefer node.destroy();
        self.node = node;
        errdefer self.node = null;
        if (node.opened) |opened| try self.attachLocked(opened.docstore);
    }

    fn ensureStoreLocked(self: *Store) !void {
        if (self.docstore != null) return;
        const node = self.node orelse return;
        try self.attachLocked((try node.ensureOpen()).docstore);
    }

    pub fn startJob(
        self: *Store,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        artifact_name: []const u8,
        req: StartRequest,
    ) ![]u8 {
        return self.startJobForTable(alloc, table_name, null, artifact_name, req);
    }

    pub fn startJobForTable(
        self: *Store,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        owner_table_id: ?u64,
        artifact_name: []const u8,
        req: StartRequest,
    ) ![]u8 {
        const now_ms = nowMillis();
        const reserved = try self.reserveJobId();
        const expires = now_ms +| self.retentionMillis();
        // Retain the first occurrence of each reason. Bound persisted state
        // and every subsequent cursor advance independently of request size.
        const Reason = db_mod.types.ReviewReason;
        var reasons: [@typeInfo(Reason).@"enum".field_names.len]Reason = undefined;
        var n: usize = 0;
        var seen = std.EnumSet(Reason).empty;
        for (req.reasons) |reason| {
            if (seen.contains(reason)) continue;
            seen.insert(reason);
            reasons[n] = reason;
            n += 1;
        }
        const encoded = try encodeState(alloc, .{
            .job_id = reserved.job_id,
            .attempt_id = 0,
            .owner_table_id = owner_table_id,
            .table_name = table_name,
            .artifact_name = artifact_name,
            .phase = phaseString(.queued),
            .reprocess_status = "in_progress",
            .from_key = req.from_key,
            .to_key = req.to_key,
            .model_binding = req.model_binding,
            .selection = req.selection,
            .reasons = reasons[0..n],
            .limit = if (req.limit == 0) 100 else req.limit,
            .cancel_requested = false,
            .created_at_millis = now_ms,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = expires,
        });
        errdefer alloc.free(encoded);
        try self.storeEncoded(reserved.job_id, encoded, reserved.next_job_id, expires);
        return encoded;
    }

    pub fn loadJobAlloc(self: *Store, alloc: std.mem.Allocator, job_id: u64) !?[]u8 {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const read = try self.readLocked(alloc, job_id) orelse return null;
        return if (read.owned) read.bytes else try alloc.dupe(u8, read.bytes);
    }

    // Transitions always start from the stored state. This preserves the
    // selection and its private binding through every lease and retry.
    fn transitionLocked(self: *Store, alloc: std.mem.Allocator, state: JobState, phase: JobPhase, now_ms: u64) ![]u8 {
        var job = state;
        job.phase = phaseString(phase);
        job.reprocess_status = reprocessStatusForPhase(phase, job.pending_shards);
        job.last_updated_at_millis = now_ms;
        // Expiration must not remove a job while its advance owns a live lease.
        const retention = if (phase == .running) @max(self.retentionMillis(), running_lease_timeout_ms) else self.retentionMillis();
        job.expires_at_millis = now_ms +| retention;
        const encoded = try encodeState(alloc, job);
        errdefer alloc.free(encoded);
        try self.storeEncodedLocked(job.job_id, encoded, null, job.expires_at_millis);
        return encoded;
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
        const record = try self.currentLocked(previous.job_id);
        defer record.deinit(self.alloc);
        var job = record.state.value;
        if (!sameJobOwner(job, previous)) return error.NotFound;
        if (!jobStateTransitionTokenMatches(job, previous)) return alloc.dupe(u8, record.read.bytes);
        job.cancel_requested = job.cancel_requested or previous.cancel_requested or phase == .cancelled;
        job.last_error = if (job.cancel_requested) "cancel_requested" else last_error;
        return self.transitionLocked(alloc, job, if (job.cancel_requested and phase == .queued) .cancelled else phase, now_ms);
    }

    pub fn recordPass(
        self: *Store,
        alloc: std.mem.Allocator,
        previous: JobState,
        pass: db_mod.types.DocumentArtifactTableReprocessResult,
    ) ![]u8 {
        const pending_shards = if (pass.shard_cursors.len > 0)
            pass.shard_cursors.len
        else if (pass.next_key != null)
            @as(usize, 1)
        else
            @as(usize, 0);
        const phase: JobPhase = if (pending_shards == 0) .succeeded else .queued;
        const now_ms = nowMillis();

        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const record = try self.currentLocked(previous.job_id);
        defer record.deinit(self.alloc);
        var job = record.state.value;
        if (!sameJobOwner(job, previous)) return error.NotFound;
        if (!jobStateTransitionTokenMatches(job, previous)) return alloc.dupe(u8, record.read.bytes);
        // pass.limit aggregates participating shards, while the configured
        // job limit stays per shard across advances.
        job.next_key = pass.next_key;
        job.scanned += pass.scanned;
        job.reprocessed += pass.reprocessed;
        job.skipped += pass.skipped;
        job.failed += pass.failed;
        job.pending_shards = pending_shards;
        job.failures = pass.failures;
        job.shard_cursors = pass.shard_cursors;
        job.cancel_requested = job.cancel_requested or previous.cancel_requested;
        job.last_error = if (job.cancel_requested) "cancel_requested" else null;
        return self.transitionLocked(alloc, job, if (job.cancel_requested) .cancelled else phase, now_ms);
    }

    pub fn beginAdvance(self: *Store, alloc: std.mem.Allocator, expected: JobState) !BeginAdvanceResult {
        const now_ms = nowMillis();
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const record = try self.currentLocked(expected.job_id);
        defer record.deinit(self.alloc);
        var job = record.state.value;
        if (!sameJobOwner(job, expected)) return error.NotFound;
        const running = std.mem.eql(u8, job.phase, phaseString(.running));
        const leased = running and !leaseExpired(now_ms, job.last_updated_at_millis, running_lease_timeout_ms);
        if (isTerminalPhase(job.phase) or leased or self.advances.contains(job.job_id))
            return .{ .encoded = try alloc.dupe(u8, record.read.bytes) };
        if (job.cancel_requested) {
            job.last_error = "cancel_requested";
            return .{ .encoded = try self.transitionLocked(alloc, job, .cancelled, now_ms) };
        }
        if (!running and !jobStateTransitionTokenMatches(job, expected))
            return .{ .encoded = try alloc.dupe(u8, record.read.bytes) };

        try self.advances.ensureUnusedCapacity(self.alloc, 1);
        job.attempt_id +|= 1;
        const encoded = try self.transitionLocked(alloc, job, .running, now_ms);
        self.advances.putAssumeCapacityNoClobber(job.job_id, false);
        return .{ .encoded = encoded, .owner = .{ .store = self, .job_id = job.job_id } };
    }

    pub fn requestCancel(self: *Store, alloc: std.mem.Allocator, expected: JobState) ![]u8 {
        const now_ms = nowMillis();
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const record = try self.currentLocked(expected.job_id);
        defer record.deinit(self.alloc);
        var job = record.state.value;
        if (!sameJobOwner(job, expected)) return error.NotFound;
        if (isTerminalPhase(job.phase) or job.cancel_requested) return alloc.dupe(u8, record.read.bytes);
        const phase: JobPhase = if (std.mem.eql(u8, job.phase, phaseString(.running))) .running else .cancelled;
        job.last_error = "cancel_requested";
        job.cancel_requested = true;
        return self.transitionLocked(alloc, job, phase, now_ms);
    }

    fn noteExpiry(self: *Store, expires: u64) void {
        if (expires != 0) self.next_expiry_ms = @min(self.next_expiry_ms, expires);
    }

    fn expiredLocked(self: *Store, id: u64, expires: u64, now_ms: u64) bool {
        if (expires == 0 or expires > now_ms) {
            self.noteExpiry(expires);
            return false;
        }
        if (self.advances.getPtr(id)) |revisit| {
            revisit.* = true;
            return false;
        }
        return true;
    }

    // A supervisor tick processes at most one page. Recompute the earliest
    // deadline during a pass and fold in concurrent writes between pages.
    pub fn cleanupExpiredJobs(self: *Store) void {
        const now_ms = nowMillis();
        if (!self.mutex.tryLock()) return;
        defer self.mutex.unlock();
        if (self.history_cursor == null and self.cleanup_offset == null) {
            if (self.next_expiry_ms > now_ms) return;
            self.next_expiry_ms = std.math.maxInt(u64);
        }
        if (self.docstore) |store| {
            self.historyPageLocked(store, now_ms, .expire) catch {
                self.next_expiry_ms = 0;
            };
            return;
        }
        var index = self.cleanup_offset orelse 0;
        var remaining = page_rows;
        while (index < self.jobs.count() and remaining != 0) : (remaining -= 1) {
            const expires = self.jobs.values()[index].expires_at_millis;
            if (self.expiredLocked(self.jobs.keys()[index], expires, now_ms)) {
                self.removeAtLocked(index);
            } else index += 1;
        }
        self.cleanup_offset = if (index == self.jobs.count()) null else index;
    }

    fn removeAtLocked(self: *Store, index: usize) void {
        const old = self.jobs.values()[index].bytes;
        self.cached_bytes -= old.len;
        self.alloc.free(old);
        self.jobs.swapRemoveAt(index);
    }

    fn reserveLocked(self: *Store, id: u64) !void {
        if (!self.jobs.contains(id)) try self.jobs.ensureUnusedCapacity(self.alloc, 1);
    }

    fn cacheLocked(self: *Store, id: u64, owned: []u8, expires: u64) void {
        if (self.docstore != null) {
            if (self.jobs.getIndex(id)) |index| self.removeAtLocked(index);
            while (self.jobs.count() != 0 and (self.jobs.count() >= page_rows or self.cached_bytes +| owned.len > page_bytes)) {
                self.removeAtLocked(self.victim % self.jobs.count());
                self.victim +%= 1;
            }
        }
        if (self.jobs.fetchPutAssumeCapacity(id, .{ .bytes = owned, .expires_at_millis = expires })) |old| {
            self.cached_bytes -= old.value.bytes.len;
            self.alloc.free(old.value.bytes);
        }
        self.cached_bytes += owned.len;
    }

    fn reserveJobId(self: *Store) !workflow.ReservedJobId {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        try self.ensureStoreLocked();
        return workflow.reserveJobId(&self.next_job_id, self.cfg.issuer_seed);
    }

    fn storeEncoded(self: *Store, job_id: u64, encoded: []const u8, next_job_id: ?u64, expires: u64) !void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        try self.storeEncodedLocked(job_id, encoded, next_job_id, expires);
    }

    fn storeEncodedLocked(self: *Store, job_id: u64, encoded: []const u8, next_job_id: ?u64, expires: u64) !void {
        // Finish every fallible cache operation before the durable commit.
        const cache = self.docstore == null or encoded.len <= page_bytes;
        const owned = if (cache) try self.alloc.dupe(u8, encoded) else null;
        errdefer if (owned) |body| self.alloc.free(body);
        if (cache) try self.reserveLocked(job_id);
        if (self.docstore) |store| try self.persistLocked(store, job_id, encoded, next_job_id);
        if (owned) |body| {
            self.cacheLocked(job_id, body, expires);
        } else if (self.jobs.getIndex(job_id)) |index| {
            self.removeAtLocked(index);
        }
        self.noteExpiry(expires);
    }

    fn persistLocked(self: *Store, store: anytype, job_id: u64, encoded: []const u8, next_job_id: ?u64) !void {
        const key = try jobKey(self.alloc, job_id);
        defer self.alloc.free(key);
        // A commit error can arrive after the new attempt is visible. The
        // next reader must resolve the durable state before issuing a lease.
        errdefer {
            if (self.jobs.getIndex(job_id)) |index| self.removeAtLocked(index);
            self.next_expiry_ms = 0;
        }
        if (next_job_id) |next| {
            const durable_next = @max(next, self.next_job_id);
            const next_raw = try encodeNextJobId(self.alloc, durable_next);
            defer self.alloc.free(next_raw);
            const writes = [_]docstore_mod.KVPair{
                .{ .key = key, .value = encoded },
                .{ .key = next_job_id_key, .value = next_raw },
            };
            try store.putBatch(&writes, &.{});
        } else {
            try store.put(key, encoded);
        }
    }

    const Read = struct { bytes: []u8, owned: bool };
    const Current = struct {
        read: Read,
        state: std.json.Parsed(JobState),

        fn deinit(self: Current, alloc: std.mem.Allocator) void {
            self.state.deinit();
            if (self.read.owned) alloc.free(self.read.bytes);
        }
    };

    fn currentLocked(self: *Store, id: u64) !Current {
        const read = try self.readLocked(null, id) orelse return error.NotFound;
        errdefer if (read.owned) self.alloc.free(read.bytes);
        return .{ .read = read, .state = try record_reader.parseFromSlice(JobState, self.alloc, read.bytes, .{ .ignore_unknown_fields = true }) };
    }

    fn readLocked(self: *Store, output: ?std.mem.Allocator, job_id: u64) !?Read {
        try self.ensureStoreLocked();
        const alloc = output orelse self.alloc;
        if (self.jobs.get(job_id)) |cached| return .{ .bytes = cached.bytes, .owned = false };
        const store = self.docstore orelse return null;
        const key = try jobKey(alloc, job_id);
        defer alloc.free(key);
        const body = store.get(alloc, key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        // Never hold a request arena or an oversized cursor in the cache.
        const caller = Read{ .bytes = body, .owned = true };
        if (body.len > page_bytes) return caller;
        self.reserveLocked(job_id) catch return caller;
        if (output != null) {
            self.cacheLocked(job_id, self.alloc.dupe(u8, body) catch return caller, 0);
            return caller;
        }
        self.cacheLocked(job_id, body, 0);
        return .{ .bytes = body, .owned = false };
    }

    // Only advance the exclusive resume key after a successful commit.
    fn historyPageLocked(self: *Store, store: *docstore_mod.DocStore, now_ms: u64, comptime mode: enum { recover, recover_issuer, expire }) !void {
        const page = try store.scanPrefixPageBytes(self.alloc, job_key_prefix, self.history_cursor, page_rows, page_bytes);
        defer docstore_mod.DocStore.freeResults(self.alloc, page.entries);
        var keys: [page_rows][]const u8 = undefined;
        var ids: [page_rows]u64 = undefined;
        var count: usize = 0;
        for (page.entries) |kv| {
            const Record = if (mode == .recover_issuer) JobState else History;
            const parsed = record_reader.parseFromSlice(Record, self.alloc, kv.value, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => if (mode == .recover_issuer) return error.CorruptInput else continue,
            };
            defer parsed.deinit();
            const record = parsed.value;
            if (mode != .expire) {
                if (mode == .recover_issuer) {
                    // Every protected issuer commits the record and the next
                    // ID together. Do not silently reseed over a stale cut.
                    var buf: [job_key_prefix.len + 20]u8 = undefined;
                    const key = try std.fmt.bufPrint(&buf, "{s}{d}", .{ job_key_prefix, record.job_id });
                    if (record.job_id == 0 or record.job_id >= self.next_job_id or
                        !std.mem.eql(u8, key, kv.key) or std.meta.stringToEnum(JobPhase, record.phase) == null)
                        return error.CorruptInput;
                } else {
                    self.next_job_id = @max(self.next_job_id, record.job_id +| 1);
                }
                if (std.mem.eql(u8, record.phase, phaseString(.running))) {
                    if (mode == .recover_issuer) {
                        try self.recoverAttemptLocked(store, kv.key, record, now_ms);
                    } else {
                        const full = record_reader.parseFromSlice(JobState, self.alloc, kv.value, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
                            error.OutOfMemory => return err,
                            else => continue,
                        };
                        defer full.deinit();
                        try self.recoverAttemptLocked(store, kv.key, full.value, now_ms);
                    }
                    continue;
                }
                self.noteExpiry(record.expires_at_millis);
            } else if (self.expiredLocked(record.job_id, record.expires_at_millis, now_ms)) {
                keys[count] = kv.key;
                ids[count] = record.job_id;
                count += 1;
            }
        }
        if (count != 0) {
            // Invalidate even if deletion committed without an acknowledgement.
            defer for (ids[0..count]) |id| if (self.jobs.getIndex(id)) |index| self.removeAtLocked(index);
            try store.putBatch(&.{}, keys[0..count]);
        }
        const next = if (page.byte_limited or page.entries.len == page_rows)
            try self.alloc.dupe(u8, page.entries[page.entries.len - 1].key)
        else
            null;
        if (self.history_cursor) |prior| self.alloc.free(prior);
        self.history_cursor = next;
    }

    fn recoverPersistedJobsLocked(self: *Store, store: *docstore_mod.DocStore) !void {
        errdefer if (self.history_cursor) |key| {
            self.alloc.free(key);
            self.history_cursor = null;
        };
        const before = self.next_job_id;
        const expiry = self.next_expiry_ms;
        errdefer {
            self.next_job_id = before;
            self.next_expiry_ms = expiry;
        }
        const persisted = loadPersistedNextJobId(self.alloc, store) catch |err| switch (err) {
            error.NotFound => 1,
            else => return err,
        };
        const protected_issuer = self.node != null and self.node.?.storage.session != null;
        if (protected_issuer) {
            if (persisted == 0) return error.CorruptInput;
            self.next_job_id = persisted;
        }
        const now_ms = nowMillis();
        while (true) {
            if (protected_issuer) {
                try self.historyPageLocked(store, now_ms, .recover_issuer);
            } else {
                try self.historyPageLocked(store, now_ms, .recover);
            }
            if (self.history_cursor == null) break;
        }
        self.next_job_id = @max(self.next_job_id, persisted);
        if (persisted < self.next_job_id) try persistNextJobId(store, self.alloc, self.next_job_id);
    }

    fn recoverAttemptLocked(self: *Store, store: *docstore_mod.DocStore, key: []const u8, previous: JobState, now_ms: u64) !void {
        var job = previous;
        const phase: JobPhase = if (job.cancel_requested) .cancelled else .queued;
        job.phase = phaseString(phase);
        job.reprocess_status = reprocessStatusForPhase(phase, job.pending_shards);
        job.last_error = if (job.cancel_requested) "cancel_requested" else "recovered_interrupted_attempt";
        job.last_updated_at_millis = now_ms;
        job.expires_at_millis = now_ms +| self.retentionMillis();
        const encoded = try encodeState(self.alloc, job);
        defer self.alloc.free(encoded);
        try store.put(key, encoded);
        self.noteExpiry(job.expires_at_millis);
    }
};

const running_lease_timeout_ms: u64 = 300_000;

fn sameJobOwner(current: JobState, expected: JobState) bool {
    return current.job_id == expected.job_id and
        current.owner_table_id == expected.owner_table_id and
        std.mem.eql(u8, current.table_name, expected.table_name) and
        std.mem.eql(u8, current.artifact_name, expected.artifact_name);
}

fn jobStateTransitionTokenMatches(current: JobState, expected: JobState) bool {
    return current.job_id == expected.job_id and
        std.mem.eql(u8, current.phase, expected.phase) and
        current.attempt_id == expected.attempt_id;
}

pub fn encodeState(alloc: std.mem.Allocator, state: JobState) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, state, .{ .emit_null_optional_fields = false });
}

pub fn phaseString(phase: JobPhase) []const u8 {
    return switch (phase) {
        .queued => "queued",
        .running => "running",
        .succeeded => "succeeded",
        .failed => "failed",
        .cancelled => "cancelled",
    };
}

pub fn isTerminalPhase(phase: []const u8) bool {
    return std.mem.eql(u8, phase, phaseString(.succeeded)) or
        std.mem.eql(u8, phase, phaseString(.failed)) or
        std.mem.eql(u8, phase, phaseString(.cancelled));
}

pub fn reprocessStatusForPhase(phase: JobPhase, pending_shards: usize) []const u8 {
    return switch (phase) {
        .succeeded => "complete",
        .failed, .cancelled => "stopped",
        .queued, .running => if (pending_shards == 0) "in_progress" else "in_progress",
    };
}

pub fn nowMillis() u64 {
    return @divTrunc(platform_time.realtimeNs(), std.time.ns_per_ms);
}

fn leaseExpired(now_ms: u64, last_updated_ms: u64, timeout_ms: u64) bool {
    if (now_ms < last_updated_ms) return false;
    return now_ms >= last_updated_ms +| timeout_ms;
}

fn jobKey(alloc: std.mem.Allocator, job_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{s}{d}", .{ job_key_prefix, job_id });
}

const job_key_prefix = "__api_artifact_reprocess_jobs__:";
const next_job_id_key = "__api_artifact_reprocess_jobs_meta__:next_job_id";

fn encodeNextJobId(alloc: std.mem.Allocator, next_job_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{d}", .{next_job_id});
}

fn loadPersistedNextJobId(alloc: std.mem.Allocator, docstore: *docstore_mod.DocStore) !u64 {
    const raw = docstore.get(alloc, next_job_id_key) catch |err| switch (err) {
        error.NotFound => return error.NotFound,
        else => return err,
    };
    defer alloc.free(raw);
    return try std.fmt.parseUnsigned(u64, std.mem.trim(u8, raw, " \t\r\n"), 10);
}

fn persistNextJobId(docstore: *docstore_mod.DocStore, alloc: std.mem.Allocator, next_job_id: u64) !void {
    const raw = try encodeNextJobId(alloc, next_job_id);
    defer alloc.free(raw);
    try docstore.put(next_job_id_key, raw);
}

fn lockAtomic(mutex: *std.atomic.Mutex) void {
    @import("antfly_platform").sync.lockYielding(mutex);
}

test "artifact reprocess job store starts and updates a job" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();

    const started = try store.startJob(alloc, "docs", "document_units_v1", .{ .limit = 2, .selection = .incomplete });
    defer alloc.free(started);
    var parsed_start = try std.json.parseFromSlice(JobState, alloc, started, .{ .ignore_unknown_fields = true });
    defer parsed_start.deinit();
    try std.testing.expectEqualStrings("queued", parsed_start.value.phase);
    try std.testing.expectEqual(.incomplete, parsed_start.value.selection);

    const pass = db_mod.types.DocumentArtifactTableReprocessResult{
        .scanned = 2,
        .reprocessed = 2,
        .limit = 4, // Two shards, each with the configured limit of two.
    };
    const updated = try store.recordPass(alloc, parsed_start.value, pass);
    defer alloc.free(updated);
    var parsed_update = try std.json.parseFromSlice(JobState, alloc, updated, .{ .ignore_unknown_fields = true });
    defer parsed_update.deinit();
    try std.testing.expectEqualStrings("succeeded", parsed_update.value.phase);
    try std.testing.expectEqual(.incomplete, parsed_update.value.selection);
    try std.testing.expectEqual(@as(u32, 2), parsed_update.value.limit);
    try std.testing.expectEqual(@as(usize, 2), parsed_update.value.scanned);
}

test "artifact reprocess job store guards duplicate advances and stale pass records" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();

    const started = try store.startJob(alloc, "docs", "document_units_v1", .{ .limit = 2 });
    defer alloc.free(started);
    var parsed_start = try std.json.parseFromSlice(JobState, alloc, started, .{ .ignore_unknown_fields = true });
    defer parsed_start.deinit();

    const first_begin = try store.beginAdvance(alloc, parsed_start.value);
    defer first_begin.deinit(alloc);
    try std.testing.expect(first_begin.started());
    var parsed_running = try std.json.parseFromSlice(JobState, alloc, first_begin.encoded, .{ .ignore_unknown_fields = true });
    defer parsed_running.deinit();
    try std.testing.expectEqualStrings("running", parsed_running.value.phase);

    const duplicate_begin = try store.beginAdvance(alloc, parsed_start.value);
    defer duplicate_begin.deinit(alloc);
    try std.testing.expect(!duplicate_begin.started());
    var parsed_duplicate = try std.json.parseFromSlice(JobState, alloc, duplicate_begin.encoded, .{ .ignore_unknown_fields = true });
    defer parsed_duplicate.deinit();
    try std.testing.expectEqualStrings("running", parsed_duplicate.value.phase);
    try std.testing.expectEqual(parsed_running.value.last_updated_at_millis, parsed_duplicate.value.last_updated_at_millis);

    const pass = db_mod.types.DocumentArtifactTableReprocessResult{
        .scanned = 2,
        .reprocessed = 2,
        .limit = 2,
    };
    const updated = try store.recordPass(alloc, parsed_running.value, pass);
    defer alloc.free(updated);
    var parsed_update = try std.json.parseFromSlice(JobState, alloc, updated, .{ .ignore_unknown_fields = true });
    defer parsed_update.deinit();
    try std.testing.expectEqualStrings("succeeded", parsed_update.value.phase);
    try std.testing.expectEqual(@as(usize, 2), parsed_update.value.scanned);

    const stale_update = try store.recordPass(alloc, parsed_running.value, pass);
    defer alloc.free(stale_update);
    var parsed_stale = try std.json.parseFromSlice(JobState, alloc, stale_update, .{ .ignore_unknown_fields = true });
    defer parsed_stale.deinit();
    try std.testing.expectEqualStrings("succeeded", parsed_stale.value.phase);
    try std.testing.expectEqual(@as(usize, 2), parsed_stale.value.scanned);
}

test "artifact reprocess job before routing leaves the original bound and respects a concurrent cancellation" {
    const a = std.testing.allocator;
    var store = Store.init(a, .{});
    defer store.deinit();
    const initial = try store.startJobForTable(a, "docs", 7, "advice", .{ .from_key = "abc", .limit = 7 });
    defer a.free(initial);
    var queued = try std.json.parseFromSlice(JobState, a, initial, .{});
    defer queued.deinit();
    try std.testing.expectEqual(@as(?u64, 7), queued.value.owner_table_id);
    for ([_]?u64{ null, 8 }) |other| {
        var stale = queued.value;
        stale.owner_table_id = other;
        try std.testing.expectError(error.NotFound, store.beginAdvance(a, stale));
        try std.testing.expectError(error.NotFound, store.requestCancel(a, stale));
        try std.testing.expectError(error.NotFound, store.markPhase(a, stale, .failed, "stale"));
    }
    const deferred = blk: {
        const first = try store.beginAdvance(a, queued.value);
        defer first.deinit(a);
        var started = try std.json.parseFromSlice(JobState, a, first.encoded, .{});
        defer started.deinit();
        break :blk try store.markPhase(a, started.value, .queued, null);
    };
    defer a.free(deferred);
    var waiting = try std.json.parseFromSlice(JobState, a, deferred, .{});
    defer waiting.deinit();
    try std.testing.expectEqual(@as(?u64, 7), waiting.value.owner_table_id);
    try std.testing.expectEqualStrings("queued", waiting.value.phase);
    try std.testing.expectEqualStrings("abc", waiting.value.from_key);
    try std.testing.expect(waiting.value.next_key == null and waiting.value.scanned == 0);
    const retry = try store.beginAdvance(a, waiting.value);
    defer retry.deinit(a);
    try std.testing.expect(retry.started());
    var second = try std.json.parseFromSlice(JobState, a, retry.encoded, .{});
    defer second.deinit();
    a.free(try store.requestCancel(a, second.value));
    const result = try store.markPhase(a, second.value, .queued, null);
    defer a.free(result);
    var cancelled = try std.json.parseFromSlice(JobState, a, result, .{});
    defer cancelled.deinit();
    try std.testing.expectEqualStrings("cancelled", cancelled.value.phase);
}

test "artifact reprocess job store borrows an independent keyspace without closing its owner" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/shared", .{tmp.sub_path});
    defer alloc.free(path);
    var opened = try OpenedStore.open(alloc, path);
    defer opened.deinit();
    const repair_key = "__api_table_repair_jobs__:1";
    try opened.docstore.put(repair_key, "repair");
    {
        var store = Store.init(alloc, .{});
        defer store.deinit();
        try store.attachBorrowedStore(opened.docstore);
        alloc.free(try store.startJob(alloc, "docs", "advice", .{}));
    }
    var store = Store.init(alloc, .{});
    defer store.deinit();
    try store.attachBorrowedStore(opened.docstore);
    alloc.free((try store.loadJobAlloc(alloc, 1)) orelse return error.TestUnexpectedResult);
    const repair = try opened.docstore.get(alloc, repair_key);
    defer alloc.free(repair);
    try std.testing.expectEqualStrings("repair", repair);
}

test "artifact reprocess job store opens per issuer on first use and restores before reads and reservations" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(path);
    const dir = NodeDirectory{ .root = path, .issuer = .data };
    {
        var store = Store.init(alloc, .{});
        defer store.deinit();
        try store.configureNodeDirectory(dir, .{ .session = null });
        store.cleanupExpiredJobs();
        try std.testing.expect(store.docstore == null);
        alloc.free(try store.startJob(alloc, "docs", "advice", .{}));
    }
    {
        var store = Store.init(alloc, .{});
        defer store.deinit();
        try store.configureNodeDirectory(dir, .{ .session = null });
        alloc.free((try store.loadJobAlloc(alloc, 1)) orelse return error.TestUnexpectedResult);
    }
    var store = Store.init(alloc, .{});
    defer store.deinit();
    try store.configureNodeDirectory(dir, .{ .session = null });
    alloc.free(try store.startJob(alloc, "docs", "second", .{}));
    alloc.free((try store.loadJobAlloc(alloc, 2)) orelse return error.TestUnexpectedResult);
    var other = Store.init(alloc, .{});
    defer other.deinit();
    try other.configureNodeDirectory(.{ .root = path, .issuer = .metadata }, .{ .session = null });
    try std.testing.expect(try other.loadJobAlloc(alloc, 1) == null);
}

test "artifact reprocess job store lazy issuers inherit the workflow mount through cold recovery" {
    const repair = @import("repair_jobs.zig");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try std.fs.path.join(a, &.{ root, "ring" });
    defer a.free(path);
    var ring = @import("antfly_local_sources").common_secret_keyring.Keyring{ .alloc = a, .io = io, .path = path };
    for ([_]NodeDirectory{ .{ .root = root, .issuer = .data }, .{ .root = root, .issuer = .metadata } }) |dir| {
        const session = @tagName(dir.issuer);
        const storage: workflow.Context = .{ .session = .{ .io = io, .owner = session, .provider = ring.provider() } };
        const cursor = "private-document-key";
        const repair_cursor = "private-repair-cursor";
        const repair_id: u64 = (1 << 51) + 43;
        {
            var store = Store.init(a, .{});
            defer store.deinit();
            try store.configureNodeDirectory(dir, storage);
            var repairs = repair.Store.init(a, .{ .issuer_seed = 43 });
            defer repairs.deinit();
            try repairs.borrowIssuer(store.node.?);
            try std.testing.expect(repairs.opened_store == null);
            try std.testing.expect(store.docstore == null);
            try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, store.node.?.path, .{}));
            // Exercise each namespace opening the protected journal first.
            if (dir.issuer == .data) a.free(try store.startJob(a, "docs", "advice", .{ .from_key = cursor }));
            a.free(try repairs.startJobForTable(a, "docs", 42, .{ .target = "artifact", .cursor = repair_cursor, .advance = false }));
            if (dir.issuer == .metadata) a.free(try store.startJob(a, "docs", "advice", .{ .from_key = cursor }));
            try std.testing.expect(store.docstore.? == repairs.opened_store.?.docstore);
            try std.testing.expectEqualStrings(&workflow.Role.artifact_reprocess.owner(session), store.node.?.opened.?.owner.?);
        }
        {
            var plain = Store.init(a, .{});
            defer plain.deinit();
            try std.testing.expectError(error.LsmDirectoryKeyRequired, plain.configureNodeDirectory(dir, .{ .session = null }));
            var stale = storage;
            stale.session.?.owner = "different-incarnation";
            try std.testing.expectError(error.CorruptInput, plain.configureNodeDirectory(dir, stale));
            try std.testing.expect(plain.docstore == null and plain.node == null);
        }
        var reopened = Store.init(a, .{});
        defer reopened.deinit();
        try reopened.configureNodeDirectory(dir, storage);
        try std.testing.expect(reopened.docstore != null);
        var repairs = repair.Store.init(a, .{ .issuer_seed = 101 });
        defer repairs.deinit();
        try repairs.borrowIssuer(reopened.node.?);
        const record = (try repairs.loadJobAlloc(a, repair_id)) orelse return error.TestUnexpectedResult;
        defer a.free(record);
        const saved = try std.json.parseFromSlice(repair.JobState, a, record, .{});
        defer saved.deinit();
        try std.testing.expectEqual(@as(u64, 42), saved.value.owner_table_id.?);
        try std.testing.expectEqualStrings(repair_cursor, saved.value.cursor.?);
        try std.testing.expectEqual(repair_id + 1, repairs.next_job_id);
        try std.testing.expectEqual(@as(u64, 2), reopened.next_job_id);
        const encoded = (try reopened.loadJobAlloc(a, 1)) orelse return error.TestUnexpectedResult;
        defer a.free(encoded);
        const job = try std.json.parseFromSlice(JobState, a, encoded, .{});
        defer job.deinit();
        try std.testing.expectEqualStrings(cursor, job.value.from_key);
    }
}

test "artifact reprocess job store rejects incomplete or stale protected issuers before serving" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try std.fs.path.join(a, &.{ root, "ring" });
    defer a.free(path);
    var ring = @import("antfly_local_sources").common_secret_keyring.Keyring{ .alloc = a, .io = io, .path = path };
    const storage: workflow.Context = .{ .session = .{ .io = io, .owner = "issuer", .provider = ring.provider() } };
    const dir = NodeDirectory{ .root = root, .issuer = .data };
    const issuer = try std.fs.path.join(a, &.{ root, "api-artifact-reprocess-jobs" });
    defer a.free(issuer);
    {
        var original = Store.init(a, .{});
        defer original.deinit();
        try original.configureNodeDirectory(dir, storage);
        a.free(try original.startJob(a, "docs", "advice", .{}));
        try original.docstore.?.put(next_job_id_key, "1");
    }
    var recovered = Store.init(a, .{});
    defer recovered.deinit();
    try std.testing.expectError(error.CorruptInput, recovered.configureNodeDirectory(dir, storage));
    try std.testing.expect(recovered.docstore == null and recovered.node == null);
    {
        var opened = try storage.open(a, .artifact_reprocess, issuer);
        defer opened.deinit();
        try opened.docstore.put(next_job_id_key, "2");
        try opened.docstore.put(job_key_prefix ++ "1", "{");
    }
    try std.testing.expectError(error.CorruptInput, recovered.configureNodeDirectory(dir, storage));
    try std.testing.expect(recovered.docstore == null and recovered.node == null);
    const envelope = "api-artifact-reprocess-jobs/directory.key";
    try tmp.dir.deleteFile(io, envelope);
    try std.testing.expectError(error.LsmDirectoryKeyMissing, recovered.configureNodeDirectory(dir, storage));
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, envelope, .{}));
}

test "artifact reprocess job issuer preserves legacy jobs and its exact integer sequence after restart" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/issuer", .{tmp.sub_path});
    defer a.free(path);
    var opened = try OpenedStore.open(a, path);
    defer opened.deinit();
    {
        var store = Store.init(a, .{});
        defer store.deinit();
        try store.attachBorrowedStore(opened.docstore);
        a.free(try store.startJob(a, "docs", "advice", .{}));
    }
    const first: u64 = (1 << 51) + 17;
    for ([_]u52{ 17, std.math.maxInt(u52) }, 0..) |seed, i| {
        var store = Store.init(a, .{ .issuer_seed = seed });
        defer store.deinit();
        try store.attachBorrowedStore(opened.docstore);
        a.free((try store.loadJobAlloc(a, 1)) orelse return error.TestUnexpectedResult);
        const body = try store.startJob(a, "docs", "advice", .{});
        defer a.free(body);
        const parsed = try std.json.parseFromSlice(JobState, a, body, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(first + i, parsed.value.job_id);
        a.free((try store.loadJobAlloc(a, first)) orelse return error.TestUnexpectedResult);
    }
    var other = Store.init(a, .{ .issuer_seed = std.math.maxInt(u52) });
    defer other.deinit();
    const id = (try other.reserveJobId()).job_id;
    try std.testing.expect(id != first and id < std.math.maxInt(u53));
    other.next_job_id = std.math.maxInt(u53);
    try std.testing.expectEqual(std.math.maxInt(u53), (try other.reserveJobId()).job_id);
    try std.testing.expectError(error.JobIdExhausted, other.reserveJobId());
}

test "artifact reprocess job store recovers durable jobs and reseeds ids" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/artifact-reprocess-jobs", .{tmp.sub_path});
    defer alloc.free(path);

    {
        const opened = try alloc.create(OpenedStore);
        errdefer alloc.destroy(opened);
        opened.* = try OpenedStore.open(alloc, path);
        var store = Store.init(alloc, .{});
        defer store.deinit();
        try store.attachOpenedStore(opened);

        const started = try store.startJob(alloc, "docs", "document_units_v1", .{ .limit = 1, .selection = .needs_review, .reasons = &.{ .footer_only, .low_confidence, .footer_only }, .model_binding = @splat(2) });
        defer alloc.free(started);
        var parsed = try std.json.parseFromSlice(JobState, alloc, started, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        try std.testing.expectEqual(@as(u64, 1), parsed.value.job_id);
        const advance = try store.beginAdvance(alloc, parsed.value);
        defer advance.deinit(alloc);
        try std.testing.expect(advance.started());
    }

    {
        const opened = try alloc.create(OpenedStore);
        errdefer alloc.destroy(opened);
        opened.* = try OpenedStore.open(alloc, path);
        var store = Store.init(alloc, .{});
        defer store.deinit();
        try store.attachOpenedStore(opened);

        const second = try store.startJob(alloc, "docs", "document_units_v1", .{ .limit = 1, .selection = .incomplete });
        defer alloc.free(second);
        var parsed_second = try std.json.parseFromSlice(JobState, alloc, second, .{ .ignore_unknown_fields = true });
        defer parsed_second.deinit();
        try std.testing.expectEqual(@as(u64, 2), parsed_second.value.job_id);

        const first = (try store.loadJobAlloc(alloc, 1)) orelse return error.TestUnexpectedResult;
        defer alloc.free(first);
        var parsed_first = try std.json.parseFromSlice(JobState, alloc, first, .{ .ignore_unknown_fields = true });
        defer parsed_first.deinit();
        try std.testing.expectEqual(@as(u64, 1), parsed_first.value.job_id);
        try std.testing.expectEqualStrings("queued", parsed_first.value.phase);
        try std.testing.expectEqual(.needs_review, parsed_first.value.selection);
        try std.testing.expectEqual(@as(db_mod.types.ModelRotation.Binding, @splat(2)), parsed_first.value.model_binding.?);
        try std.testing.expectEqualSlices(db_mod.types.ReviewReason, &.{ .footer_only, .low_confidence }, parsed_first.value.reasons);
    }
}

test "artifact reprocess job store persists monotonic next id across stale durable writes" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/artifact-reprocess-jobs-monotonic-next-id", .{tmp.sub_path});
    defer alloc.free(path);

    {
        const opened = try alloc.create(OpenedStore);
        errdefer alloc.destroy(opened);
        opened.* = try OpenedStore.open(alloc, path);
        var store = Store.init(alloc, .{});
        defer store.deinit();
        try store.attachOpenedStore(opened);

        const first = try store.reserveJobId();
        const second = try store.reserveJobId();
        try std.testing.expectEqual(@as(u64, 1), first.job_id);
        try std.testing.expectEqual(@as(u64, 2), second.job_id);

        const now_ms = nowMillis();
        const encoded_second = try encodeState(alloc, .{
            .job_id = second.job_id,
            .table_name = "docs",
            .artifact_name = "document_units_v1",
            .phase = phaseString(.queued),
            .reprocess_status = "in_progress",
            .from_key = "",
            .to_key = "",
            .limit = 1,
            .created_at_millis = now_ms,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = now_ms + store.retentionMillis(),
        });
        defer alloc.free(encoded_second);
        try store.storeEncoded(second.job_id, encoded_second, second.next_job_id, now_ms + store.retentionMillis());

        const encoded_first = try encodeState(alloc, .{
            .job_id = first.job_id,
            .table_name = "docs",
            .artifact_name = "document_units_v1",
            .phase = phaseString(.queued),
            .reprocess_status = "in_progress",
            .from_key = "",
            .to_key = "",
            .limit = 1,
            .created_at_millis = now_ms,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = now_ms + store.retentionMillis(),
        });
        defer alloc.free(encoded_first);
        try store.storeEncoded(first.job_id, encoded_first, first.next_job_id, now_ms + store.retentionMillis());
    }

    {
        const opened = try alloc.create(OpenedStore);
        errdefer alloc.destroy(opened);
        opened.* = try OpenedStore.open(alloc, path);
        var store = Store.init(alloc, .{});
        defer store.deinit();
        try store.attachOpenedStore(opened);

        const third = try store.startJob(alloc, "docs", "document_units_v1", .{ .limit = 1 });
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

test "artifact reprocess job admission cannot fail cache allocation after publishing a durable job" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/job-admission", .{tmp.sub_path});
    defer alloc.free(path);
    var failing = std.testing.FailingAllocator.init(alloc, .{});
    var store = Store.init(failing.allocator(), .{});
    defer store.deinit();
    const opened = try store.alloc.create(OpenedStore);
    {
        errdefer store.alloc.destroy(opened);
        opened.* = try OpenedStore.open(alloc, path);
        errdefer opened.deinit();
        try store.attachOpenedStore(opened);
    }

    // Fail each allocation around the durable batch, including the initial
    // cache growth. No record may be visible for a rejected job.
    for (0..16) |n| {
        failing.fail_index = failing.alloc_index + n;
        const id = store.next_job_id;
        const encoded = store.startJob(alloc, "docs", "units", .{ .model_binding = @splat(3) }) catch |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            const key = try jobKey(alloc, id);
            defer alloc.free(key);
            if (opened.docstore.get(alloc, key)) |stored| {
                defer alloc.free(stored);
                return error.UnacknowledgedDurableJob;
            } else |read_err| try std.testing.expectEqual(error.NotFound, read_err);
            try std.testing.expect(!store.jobs.contains(id));
            continue;
        };
        defer alloc.free(encoded);
        const key = try jobKey(alloc, id);
        defer alloc.free(key);
        const stored = try opened.docstore.get(alloc, key);
        defer alloc.free(stored);
        try std.testing.expectEqualStrings(encoded, stored);
        try std.testing.expect(store.jobs.contains(id));
        return;
    }
    return error.TestUnexpectedResult;
}

test "artifact reprocess job cache reloads a committed transition after an ambiguous failure" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/ambiguous", .{tmp.sub_path});
    defer a.free(path);
    var opened = try OpenedStore.open(a, path);
    defer opened.deinit();
    var jobs = Store.init(a, .{});
    defer jobs.deinit();
    try jobs.attachBorrowedStore(opened.docstore);
    const first = try jobs.startJob(a, "docs", "brief", .{});
    defer a.free(first);
    const job = try std.json.parseFromSlice(JobState, a, first, .{});
    defer job.deinit();
    var advanced = job.value;
    advanced.attempt_id = 1;
    advanced.next_key = "resume";
    const encoded = try encodeState(a, advanced);
    defer a.free(encoded);
    const LostAck = struct {
        db: *docstore_mod.DocStore,
        fn put(self: @This(), key: []const u8, value: []const u8) !void {
            try self.db.put(key, value);
            return error.TestLostAcknowledgement;
        }
        fn putBatch(_: @This(), _: []const docstore_mod.KVPair, _: []const []const u8) !void {
            return error.UnexpectedBatch;
        }
    };
    try std.testing.expect(jobs.jobs.contains(advanced.job_id));
    try std.testing.expectError(error.TestLostAcknowledgement, jobs.persistLocked(LostAck{ .db = opened.docstore }, advanced.job_id, encoded, null));
    const current = (try jobs.loadJobAlloc(a, advanced.job_id)) orelse return error.TestUnexpectedResult;
    defer a.free(current);
    try std.testing.expectEqualStrings(encoded, current);
}

test "artifact reprocess job admission does not wrap an exhausted durable sequence" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();
    store.next_job_id = std.math.maxInt(u64);
    try std.testing.expectError(error.JobIdExhausted, store.startJob(alloc, "docs", "units", .{}));
    try std.testing.expectEqual(0, store.jobs.count());
}

test "artifact reprocess job allocation failure never leaves an unowned running attempt" {
    const Fixture = struct {
        fn run(a: std.mem.Allocator) !void {
            var store = Store.init(a, .{});
            defer store.deinit();
            const initial = try store.startJob(a, "docs", "advice", .{});
            defer a.free(initial);
            const queued = try std.json.parseFromSlice(JobState, a, initial, .{});
            defer queued.deinit();
            {
                const claim = store.beginAdvance(a, queued.value) catch |err| {
                    try std.testing.expectEqual(0, store.advances.count());
                    try std.testing.expectEqualStrings(initial, store.jobs.get(queued.value.job_id).?.bytes);
                    return err;
                };
                defer claim.deinit(a);
                try std.testing.expect(claim.started());
            }
            try std.testing.expectEqual(0, store.advances.count());
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "artifact reprocess job keeps one owner when a page outlives the running timeout" {
    try testOverdueAdvance(null, false);
}

test "artifact reprocess job cleanup leaves a live overdue page alone" {
    try testOverdueAdvance(null, true);
}

test "artifact reprocess job ownership survives durable cache eviction" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/overdue", .{tmp.sub_path});
    defer a.free(path);
    var opened = try OpenedStore.open(a, path);
    defer opened.deinit();
    try testOverdueAdvance(opened.docstore, true);
    try testOverdueAdvance(opened.docstore, false);
}

fn testOverdueAdvance(durable: ?*docstore_mod.DocStore, sweep: bool) !void {
    const a = std.testing.allocator;
    var store = Store.init(a, .{});
    defer store.deinit();
    if (durable) |db| try store.attachBorrowedStore(db);
    const initial = try store.startJob(a, "docs", "advice", .{ .model_binding = @splat(9) });
    defer a.free(initial);
    const queued = try record_reader.parseFromSlice(JobState, a, initial, .{});
    defer queued.deinit();
    const id = queued.value.job_id;
    {
        const claim = try store.beginAdvance(a, queued.value);
        defer claim.deinit(a);
        try std.testing.expect(claim.started());
        const lease = try record_reader.parseFromSlice(JobState, a, claim.encoded, .{});
        defer lease.deinit();

        // Age the durable lease while the handler still owns the pass.
        var overdue = lease.value;
        overdue.last_updated_at_millis = 1;
        overdue.expires_at_millis = 1 + running_lease_timeout_ms;
        const aged = try encodeState(a, overdue);
        defer a.free(aged);
        try store.storeEncoded(id, aged, null, overdue.expires_at_millis);
        if (durable != null) store.removeAtLocked(store.jobs.getIndex(id).?);
        if (sweep) {
            store.cleanupExpiredJobs();
            const saved = (try store.loadJobAlloc(a, id)) orelse return error.LiveAdvanceExpired;
            defer a.free(saved);
            try std.testing.expectEqualStrings(aged, saved);
        } else {
            const duplicate = try store.beginAdvance(a, overdue);
            defer duplicate.deinit(a);
            try std.testing.expect(!duplicate.started());
            try std.testing.expectEqualStrings(aged, duplicate.encoded);
        }
    }

    // An abandoned request must not pin its job indefinitely.
    if (sweep) {
        store.cleanupExpiredJobs();
        try std.testing.expect((try store.loadJobAlloc(a, id)) == null);
    } else {
        const reclaimed = try store.beginAdvance(a, queued.value);
        defer reclaimed.deinit(a);
        try std.testing.expect(reclaimed.started());
    }
}

test "artifact reprocess job expiry respects a live advance and preserves its stored binding" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{ .artifact_reprocess_job_retention_ms = 0 });
    defer store.deinit();
    const binding: db_mod.types.ModelRotation.Binding = @splat(9);
    const job = try store.startJob(alloc, "docs", "units", .{ .model_binding = binding });
    defer alloc.free(job);
    const queued = try std.json.parseFromSlice(JobState, alloc, job, .{});
    defer queued.deinit();
    const done = blk: {
        const lease = try store.beginAdvance(alloc, queued.value);
        defer lease.deinit(alloc);
        try std.testing.expect(lease.started());
        store.cleanupExpiredJobs();
        try std.testing.expectEqual(1, store.jobs.count());
        const running = try std.json.parseFromSlice(JobState, alloc, lease.encoded, .{});
        defer running.deinit();
        var projection = running.value;
        projection.model_binding = null;
        break :blk try store.recordPass(alloc, projection, .{});
    };
    defer alloc.free(done);
    const completed = try std.json.parseFromSlice(JobState, alloc, done, .{});
    defer completed.deinit();
    try std.testing.expectEqual(binding, completed.value.model_binding.?);
    store.cleanupExpiredJobs();
    try std.testing.expectEqual(0, store.jobs.count());
}

test "artifact reprocess job expiry bounds each in-memory sweep and revisits the swapped slot" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{ .artifact_reprocess_job_retention_ms = 0 });
    defer store.deinit();
    for (0..Store.page_rows + 3) |_| {
        const job = try store.startJob(alloc, "docs", "units", .{});
        alloc.free(job);
    }
    store.cleanupExpiredJobs();
    try std.testing.expectEqual(3, store.jobs.count());
    store.cleanupExpiredJobs();
    try std.testing.expectEqual(0, store.jobs.count());
    try std.testing.expectEqual(0, store.cached_bytes);
}

test "artifact reprocess job recovery bounds hot history and expires a long cursor in its own page" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/job-pages", .{tmp.sub_path});
    defer alloc.free(path);
    const large = try alloc.alloc(u8, Store.page_bytes);
    defer alloc.free(large);
    @memset(large, 'k');
    const last_id = Store.page_rows + 4;
    for (0..2) |pass| {
        var store = Store.init(alloc, .{ .artifact_reprocess_job_retention_ms = 0 });
        defer store.deinit();
        const opened = try alloc.create(OpenedStore);
        {
            errdefer alloc.destroy(opened);
            opened.* = try OpenedStore.open(alloc, path);
            errdefer opened.deinit();
            try store.attachOpenedStore(opened);
        }
        if (pass == 0) {
            for (0..last_id) |n| {
                const job = try store.startJob(alloc, "docs", "units", .{ .from_key = if (n == 0) large else "", .model_binding = @splat(7) });
                alloc.free(job);
            }
            try std.testing.expect(store.jobs.count() <= Store.page_rows and store.cached_bytes <= Store.page_bytes);
            try std.testing.expect(!store.jobs.contains(1));
            continue;
        }
        try std.testing.expectEqual(last_id + 1, store.next_job_id);
        try std.testing.expectEqual(0, store.jobs.count());
        const last = (try store.loadJobAlloc(alloc, last_id)).?;
        defer alloc.free(last);
        const first = (try store.loadJobAlloc(alloc, 1)).?;
        defer alloc.free(first);
        try std.testing.expect(first.len > Store.page_bytes);
        try std.testing.expectEqual(last.len, store.cached_bytes);
        const parsed = try std.json.parseFromSlice(JobState, alloc, first, .{});
        defer parsed.deinit();
        const cancelled = try store.requestCancel(alloc, parsed.value);
        defer alloc.free(cancelled);
        try std.testing.expect(cancelled.len > Store.page_bytes);
        try std.testing.expectEqual(last.len, store.cached_bytes);
        store.cleanupExpiredJobs();
        try std.testing.expect((try store.loadJobAlloc(alloc, 1)) == null);
        try std.testing.expectEqual(last.len, store.cached_bytes);
        try std.testing.expect(store.history_cursor != null);
        store.cleanupExpiredJobs();
        try std.testing.expect(store.history_cursor != null);
        store.cleanupExpiredJobs();
        try std.testing.expect(store.history_cursor == null);
        try std.testing.expect((try store.loadJobAlloc(alloc, last_id)) == null);
        try std.testing.expectEqual(0, store.jobs.count());
    }
}

test "artifact reprocess job cleanup removes recovered durable expired jobs" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/artifact-reprocess-job-cleanup", .{tmp.sub_path});
    defer alloc.free(path);

    {
        var opened = try OpenedStore.open(alloc, path);
        defer opened.deinit();
        const key = try jobKey(alloc, 42);
        defer alloc.free(key);
        const now_ms = nowMillis();
        const expired = try encodeState(alloc, .{
            .job_id = 42,
            .table_name = "docs",
            .artifact_name = "document_units_v1",
            .phase = phaseString(.succeeded),
            .reprocess_status = "complete",
            .from_key = "",
            .to_key = "",
            .limit = 1,
            .created_at_millis = now_ms,
            .last_updated_at_millis = now_ms,
            .expires_at_millis = now_ms,
        });
        defer alloc.free(expired);
        try opened.docstore.put(key, expired);
    }

    {
        const opened = try alloc.create(OpenedStore);
        errdefer alloc.destroy(opened);
        opened.* = try OpenedStore.open(alloc, path);
        var store = Store.init(alloc, .{});
        defer store.deinit();
        try store.attachOpenedStore(opened);

        store.cleanupExpiredJobs();
        try std.testing.expect((try store.loadJobAlloc(alloc, 42)) == null);
    }
}

pub const ModelChange = struct {
    role: enum { reader, recovery, detector, captioner, generator, extractor, classifier, reviewer, transcriber } = .reader,
    provider: []const u8,
    model: []const u8,
    revision: ?[]const u8 = null,
    reprocess: struct {
        selection: enum { none, incomplete, needs_review, previous_model, all } = .none,
        reasons: []const db_mod.types.ReviewReason = &.{},
        limit: u32 = 100,
    } = .{},

    pub const Update = struct { admitted: []const u8, job: ?StartRequest };

    fn text(object: std.json.Value, name: []const u8) ![]const u8 {
        if (object != .object) return error.InvalidModel;
        const v = object.object.get(name) orelse return error.InvalidModel;
        if (v != .string or v.string.len == 0) return error.InvalidModel;
        return v.string;
    }

    fn find(root: std.json.Value, name: []const u8) !std.json.Value {
        if (root != .object) return error.InvalidModel;
        var entries = root.object.iterator();
        while (entries.next()) |entry| {
            const v = entry.value_ptr.*;
            const list = if (std.mem.eql(u8, entry.key_ptr.*, "enrichments")) v else if (v == .object) v.object.get("enrichments") orelse continue else continue;
            if (list != .array) continue;
            for (list.array.items) |item| {
                if (std.mem.eql(u8, text(item, "name") catch continue, name)) return item;
            }
        }
        return error.ArtifactNotFound;
    }

    // The coordinator already observed this generation before returning
    // the job ID. A different catalog here is supersession. A data shard
    // with an earlier projection can instead defer admission.
    pub fn stillInstalled(alloc: std.mem.Allocator, catalog: []const u8, name: []const u8, binding: *const db_mod.types.ModelRotation.Binding) !bool {
        const root = try std.json.parseFromSlice(std.json.Value, alloc, catalog, .{});
        defer root.deinit();
        const item = find(root.value, name) catch |err| switch (err) {
            error.ArtifactNotFound => return false,
            else => return err,
        };
        const policy = item.object.get("execution") orelse return false;
        const current = (try @import("enrichment_catalog_update.zig").modelGeneration(policy)) orelse return false;
        return db_mod.types.ModelRotation.generation(binding) == @as(u64, @intCast(current));
    }

    pub fn guard(table: anytype) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(std.mem.asBytes(&table.table_id));
        hash.update(table.indexes_json);
        return hash.finalResult();
    }

    /// Use arena-owned parsed values. Keep the private recipe opaque on the
    /// way out, including API keys and the existing provider connection.
    pub fn prepare(self: ModelChange, arena: std.mem.Allocator, catalog: []const u8, name: []const u8, first_generation: u62) !?Update {
        const r = self.reprocess;
        if (r.limit == 0 or r.limit > 1000 or r.reasons.len > 8 or (r.reasons.len != 0 and r.selection != .needs_review)) return error.InvalidSelection;
        if (self.model.len == 0 or self.model.len > 256 or self.provider.len == 0) return error.InvalidModel;
        const target = if (self.revision) |rev| blk: {
            if ((!std.mem.eql(u8, self.provider, "antfly") and self.role != .captioner) or std.mem.indexOfScalar(u8, self.model, '@') != null or (rev.len != 40 and rev.len != 64)) return error.InvalidModel;
            for (rev) |c| if (!std.ascii.isHex(c)) return error.InvalidModel;
            break :blk try std.fmt.allocPrint(arena, "{s}@{s}", .{ self.model, rev });
        } else self.model;
        if (target.len > 256) return error.InvalidModel;
        // Inspect protection on the same catalog image used to derive the
        // replacement and its CAS guard. A separate preflight could miss a
        // policy change and also requires an extra metadata round trip.
        if (std.mem.startsWith(u8, name, "_privacy_")) return error.PrivacyManagedArtifact;
        const root = try std.json.parseFromSliceLeaky(std.json.Value, arena, catalog, .{});
        if (try @import("antfly_local_sources").privacy_catalog.current(arena, root)) |resource| {
            defer resource.deinit();
            if (resource.value.policy.mode != .monitor) return error.ProtectedArtifactGraph;
        }
        var item = try find(root, name);
        if (!std.mem.eql(u8, try text(item, "kind"), "asset")) return error.InvalidModel;
        const raw = try text(item, "producer_json");
        const recipe = try std.json.parseFromSliceLeaky(std.json.Value, arena, raw, .{});
        const kind = try text(recipe, "type");
        var cfg = recipe.object.get("config") orelse return error.InvalidModel;
        if (cfg != .object) return error.InvalidModel;
        const pdf = std.mem.eql(u8, kind, "document_extraction");
        const Rotation = db_mod.types.ModelRotation;
        var slot: u8 = Rotation.invocation;
        var original: []const u8 = undefined;
        var provider_name: []const u8 = undefined;
        var visual_provider: ?[]const u8 = null;
        var visual_registry = false;
        if (pdf and self.role != .transcriber) {
            const ocr = cfg.object.get("ocr") orelse return error.InvalidModel;
            if (ocr != .object) return error.InvalidModel;
            const visual = std.mem.eql(u8, text(ocr, "mode") catch "", "visual_descriptions");
            if (self.role == .captioner and !visual) return error.InvalidModel;
            if (visual and r.selection == .needs_review) return error.InvalidSelection;
            visual_registry = visual and std.mem.eql(u8, self.provider, "antfly");
            const primary = ocr.object.get("reader") orelse ocr.object.get("generator") orelse return error.InvalidModel;
            slot = switch (self.role) {
                .reader, .captioner => 0,
                .generator => if (ocr.object.contains("generator")) 0 else return error.InvalidModel,
                .recovery => 1,
                .detector => Rotation.detector,
                else => return error.InvalidModel,
            };
            var spec = switch (slot) {
                1 => ocr.object.get("recovery_generator") orelse primary,
                Rotation.detector => ocr.object.get("detector") orelse return error.InvalidModel,
                else => primary,
            };
            if (slot == 0 and ocr.object.contains("generator")) {
                const assets = @import("antfly_local_sources").storage_db_enrichment_asset_producer;
                const dispatch = assets.modelSpec(.generator, &spec) catch return error.InvalidModel;
                provider_name = dispatch.provider;
                original = dispatch.model;
            } else {
                provider_name = try text(spec, "provider");
                original = if (slot == 1 and !ocr.object.contains("recovery_generator")) try text(ocr, "recovery_model") else try text(spec, "model");
            }
            if (visual and !std.mem.eql(u8, self.provider, "antfly")) {
                if (self.role != .captioner or std.mem.indexOfScalar(u8, self.model, '@') != null) return error.InvalidModel;
                visual_provider = self.provider;
                if (ocr.object.contains("caption_revision"))
                    original = try std.fmt.allocPrint(arena, "{s}@{s}", .{ original, try text(ocr, "caption_revision") });
            }
        } else {
            if (r.selection == .needs_review or (pdf and r.selection == .previous_model)) return error.InvalidSelection;
            if (pdf) {
                const audio = cfg.object.get("transcription") orelse return error.InvalidModel;
                if (audio != .object) return error.InvalidModel;
                const spec = audio.object.get("transcriber") orelse return error.InvalidModel;
                provider_name = try text(spec, "provider");
                original = try text(spec, "model");
            } else {
                const compatible = switch (self.role) {
                    .classifier => std.mem.eql(u8, kind, "decision"),
                    .reviewer, .captioner => std.mem.eql(u8, kind, "generator") or std.mem.eql(u8, kind, "reader"),
                    .reader, .transcriber, .generator, .extractor => std.mem.eql(u8, kind, @tagName(self.role)),
                    else => false,
                };
                if (!compatible) return error.InvalidModel;
                const assets = @import("antfly_local_sources").storage_db_enrichment_asset_producer;
                const spec = assets.modelSpec(assets.ProducerType.parse(kind) orelse return error.InvalidModel, &cfg) catch return error.InvalidModel;
                original = spec.model;
                provider_name = spec.provider;
            }
        }
        if (!std.mem.eql(u8, provider_name, self.provider)) return error.ProviderMismatch;
        const key: []const u8 = switch (slot) {
            0 => "ocr_reader_model",
            1 => "ocr_recovery_model",
            Rotation.detector => "ocr_detector_model",
            else => "invocation_model",
        };
        var policy = item.object.get("execution") orelse .null;
        if (policy == .null) policy = .{ .object = .empty };
        if (policy != .object) return error.InvalidModel;
        const previous = if (policy.object.contains(key)) try text(policy, key) else original;
        if (std.mem.eql(u8, target, previous)) return null;
        // Seed a new series once at admission to avoid reviving a job after
        // delete/recreate. Subsequent changes use the catalog CAS for order.
        const prior = try @import("enrichment_catalog_update.zig").modelGeneration(policy);
        const generation = try std.math.add(i64, prior orelse @as(i64, first_generation), 1);
        try policy.object.put(arena, key, .{ .string = target });
        try policy.object.put(arena, "model_generation", .{ .integer = generation });
        try item.object.put(arena, "execution", policy);
        // Captions publish provider-qualified identity but send the raw
        // provider ID to the adapter. Match the published identity on replay.
        // Registry captions store the same canonical name as
        // configuredRuntimeReader, without the optional transport prefix.
        const attributed = if (visual_provider) |provider|
            try std.fmt.allocPrint(arena, "{s}/{s}", .{ provider, previous })
        else if (visual_registry and std.mem.startsWith(u8, previous, "hf:"))
            previous[3..]
        else
            previous;
        const binding = Rotation.bindRole(slot, attributed, raw, text(policy, "ocr_reader_model") catch "", text(policy, "ocr_recovery_model") catch "", text(policy, "ocr_detector_model") catch "", text(policy, "invocation_model") catch "");
        const update = try std.json.Stringify.valueAlloc(arena, item, .{});
        return .{ .admitted = update, .job = if (r.selection == .none) null else .{
            .model_binding = Rotation.withGeneration(binding, @intCast(generation)),
            .selection = switch (r.selection) {
                .none => unreachable,
                .all => .all,
                .needs_review => .needs_review,
                .previous_model => .previous_model,
                .incomplete => .incomplete,
            },
            .advance = false,
            .reasons = r.reasons,
            .limit = r.limit,
        } };
    }
};

test "model rotation preserves the private recipe and defaults to no replay" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const recipe = "{\"type\":\"document_extraction\",\"config\":{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"a/old\",\"api_url\":\"https://example.test\"}}}}";
    const catalog = try std.json.Stringify.valueAlloc(a, .{ .enrichments = .{.{ .name = "pdf", .kind = "asset", .producer_json = recipe, .execution = .{ .batch_items = 3 } }} }, .{});
    var change = ModelChange{ .model = "a/v2", .provider = "antfly", .revision = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" };
    const privacy = @import("antfly_local_sources").privacy_catalog;
    const protected = try privacy.next(a, null, .{ .mode = .redact_for_search_and_ai, .fields = &.{"body"} }, null);
    const monitoring = try privacy.next(a, null, .{ .mode = .monitor, .fields = &.{"body"} }, null);
    try std.testing.expectError(error.PrivacyManagedArtifact, change.prepare(a, catalog, "_privacy_managed", 0));
    try std.testing.expectError(error.ProtectedArtifactGraph, change.prepare(a, try privacy.replaceResource(a, catalog, protected), "pdf", 0));
    try std.testing.expect((try change.prepare(a, try privacy.replaceResource(a, catalog, monitoring), "pdf", 0)) != null);
    const first = (try change.prepare(a, catalog, "pdf", 0)).?;
    try std.testing.expect(first.job == null);
    const persisted = try std.fmt.allocPrint(a, "{{\"enrichments\":[{s}]}}", .{first.admitted});
    try std.testing.expect((try change.prepare(a, persisted, "pdf", 0)) == null);
    change.model = "a/v3";
    change.reprocess.selection = .previous_model;
    const second = (try change.prepare(a, persisted, "pdf", 123)).?;
    const installed = try std.fmt.allocPrint(a, "{{\"enrichments\":[{s}]}}", .{second.admitted});
    try std.testing.expect(try ModelChange.stillInstalled(a, installed, "pdf", &second.job.?.model_binding.?));
    try std.testing.expect(!try ModelChange.stillInstalled(a, persisted, "pdf", &second.job.?.model_binding.?));
    try std.testing.expect(!try ModelChange.stillInstalled(a, catalog, "pdf", &second.job.?.model_binding.?));
    try std.testing.expect(!try ModelChange.stillInstalled(a, "{}", "pdf", &second.job.?.model_binding.?));
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, second.admitted, .{});
    try std.testing.expectEqualStrings(recipe, try ModelChange.text(parsed, "producer_json"));
    try std.testing.expectEqual(@as(i64, 3), parsed.object.get("execution").?.object.get("batch_items").?.integer);
    try std.testing.expectEqual(db_mod.types.ModelRotation.withGeneration(db_mod.types.ModelRotation.bind(false, "a/v2@" ++ "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", recipe, "a/v3@" ++ "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", ""), 2), second.job.?.model_binding.?);
    change.provider = "vertex";
    change.revision = null;
    try std.testing.expectError(error.ProviderMismatch, change.prepare(a, persisted, "pdf", 0));
    change.reprocess.reasons = &.{.low_confidence};
    try std.testing.expectError(error.InvalidSelection, change.prepare(a, persisted, "pdf", 0));
}

test "model rotation accepts only compatible invocation slots and replay selections" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const provider = .{ .provider = "vertex", .model = "old" };
    const gen = try std.json.Stringify.valueAlloc(a, .{ .type = "generator", .config = .{ .generator = provider } }, .{});
    const catalog = try std.json.Stringify.valueAlloc(a, .{ .enrichments = .{.{ .name = "advice", .kind = "asset", .producer_json = gen }} }, .{});
    var change = ModelChange{ .provider = "vertex", .model = "new", .role = .reviewer };
    const updated = (try change.prepare(a, catalog, "advice", 0)).?;
    try std.testing.expect(updated.job == null);
    try std.testing.expect(std.mem.indexOf(u8, updated.admitted, "\"invocation_model\":\"new\"") != null);
    change.reprocess.selection = .needs_review;
    try std.testing.expectError(error.InvalidSelection, change.prepare(a, catalog, "advice", 0));
    change.reprocess.selection = .previous_model;
    const job = (try change.prepare(a, catalog, "advice", 0)).?.job.?;
    try std.testing.expectEqual(db_mod.types.ModelRotation.invocation, job.model_binding.?[0]);
    change.role = .detector;
    try std.testing.expectError(error.InvalidModel, change.prepare(a, catalog, "advice", 0));
    inline for (.{ .{ "decision", .classifier }, .{ "extractor", .extractor }, .{ "reader", .reader }, .{ "generator", .captioner }, .{ "generator", .generator }, .{ "transcriber", .transcriber } }) |pair| {
        const cfg = if (comptime std.mem.eql(u8, pair[0], "decision")) .{ .decider = provider } else provider;
        const raw = try std.json.Stringify.valueAlloc(a, .{ .type = pair[0], .config = cfg }, .{});
        const old = try std.json.Stringify.valueAlloc(a, .{ .enrichments = .{.{ .name = "item", .kind = "asset", .producer_json = raw }} }, .{});
        change.role = pair[1];
        try std.testing.expect((try change.prepare(a, old, "item", 0)).?.job != null);
    }
}

test "model rotation matches the provider and previous model the OCR generator dispatches" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const recipe =
        \\{"type":"document_extraction","config":{"ocr":{"generator":{"provider":"vertex","model":"wrapper","generator":{"provider":"openai","model":"sent"}}}}}
    ;
    const catalog = try std.json.Stringify.valueAlloc(a, .{ .enrichments = .{.{ .name = "pdf", .kind = "asset", .producer_json = recipe }} }, .{});
    var change = ModelChange{ .role = .generator, .provider = "vertex", .model = "next", .reprocess = .{ .selection = .previous_model } };
    try std.testing.expectError(error.ProviderMismatch, change.prepare(a, catalog, "pdf", 0));
    change.provider = "openai";
    const update = (try change.prepare(a, catalog, "pdf", 0)).?;
    const rotation = db_mod.types.ModelRotation;
    try std.testing.expectEqual(rotation.withGeneration(rotation.bind(false, "sent", recipe, "next", ""), 1), update.job.?.model_binding.?);
}

test "model rotation matches canonical registry captions and rejects literal review selection" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const pin = "@0123456789abcdef0123456789abcdef01234567";
    const reader = .{ .provider = "antfly", .model = "hf:org/old" ++ pin };
    const recipe = try std.json.Stringify.valueAlloc(a, .{ .type = "document_extraction", .config = .{ .ocr = .{ .mode = "visual_descriptions", .reader = reader } } }, .{});
    const catalog = try std.json.Stringify.valueAlloc(a, .{ .enrichments = .{.{ .name = "caption", .kind = "asset", .producer_json = recipe }} }, .{});
    var change = ModelChange{ .role = .captioner, .provider = "antfly", .model = "hf:org/new" ++ pin, .reprocess = .{ .selection = .previous_model } };
    const update = (try change.prepare(a, catalog, "caption", 0)).?;
    try std.testing.expectEqual(db_mod.types.ModelRotation.withGeneration(db_mod.types.ModelRotation.bind(false, "org/old" ++ pin, recipe, change.model, ""), 1), update.job.?.model_binding.?);
    change.reprocess.selection = .needs_review;
    try std.testing.expectError(error.InvalidSelection, change.prepare(a, catalog, "caption", 0));
}

test "model rotation binds hosted caption and detector selectors to the outgoing dispatch" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const pin = "0123456789abcdef0123456789abcdef01234567";
    const generator = .{ .provider = "openai", .model = "old" };
    const recipe = try std.json.Stringify.valueAlloc(a, .{ .type = "document_extraction", .config = .{ .ocr = .{ .mode = "visual_descriptions", .generator = generator, .caption_revision = pin } } }, .{});
    const catalog = try std.json.Stringify.valueAlloc(a, .{ .enrichments = .{.{ .name = "caption", .kind = "asset", .producer_json = recipe }} }, .{});
    var change = ModelChange{ .role = .captioner, .provider = "openai", .model = "new", .reprocess = .{ .selection = .previous_model } };
    const unpinned = (try change.prepare(a, catalog, "caption", 0)).?;
    try std.testing.expectEqual(db_mod.types.ModelRotation.withGeneration(db_mod.types.ModelRotation.bind(false, "openai/old@" ++ pin, recipe, "new", ""), 1), unpinned.job.?.model_binding.?);
    change.revision = pin;
    const update = (try change.prepare(a, catalog, "caption", 0)).?;
    try std.testing.expectEqual(db_mod.types.ModelRotation.withGeneration(db_mod.types.ModelRotation.bind(false, "openai/old@" ++ pin, recipe, "new@" ++ pin, ""), 1), update.job.?.model_binding.?);
    const detector = .{ .provider = "antfly", .model = "owner/detector@" ++ pin };
    const raw = try std.json.Stringify.valueAlloc(a, .{ .type = "document_extraction", .config = .{ .ocr = .{ .mode = "auto", .reader = generator, .detector = detector } } }, .{});
    const installed = try std.json.Stringify.valueAlloc(a, .{ .enrichments = .{.{ .name = "pages", .kind = "asset", .producer_json = raw }} }, .{});
    change.role = .detector;
    change.provider = "antfly";
    change.model = "owner/next";
    const rotated = (try change.prepare(a, installed, "pages", 0)).?;
    const rotation = db_mod.types.ModelRotation;
    try std.testing.expectEqual(db_mod.types.ModelRotation.withGeneration(rotation.bindRole(rotation.detector, detector.model, raw, "", "", "owner/next@" ++ pin, ""), 1), rotated.job.?.model_binding.?);
}
