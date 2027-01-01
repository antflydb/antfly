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

//! Durable research jobs. A job stores the research request and advances one
//! bounded phase per pass; every pass checkpoints `research_state` into the
//! stored request, so a restart resumes from the last completed phase rather
//! than replaying model calls.
//!
//! Jobs are owned by the authenticated principal. Lookups by any other
//! principal report not-found so job IDs do not disclose existence. Stored
//! requests must not carry inline generator API keys (see validateRequest).
//!
//! Concurrency: one advance at a time per job, fenced by an attempt counter
//! and a lease. A pass whose lease expired (crashed or hung advance) is
//! superseded; its late checkpoint is discarded.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const record_json = @import("antfly-json").internal;
const docstore_mod = @import("antfly_local_sources").storage_docstore;
const backend_erased = @import("antfly_local_sources").storage_backend_erased;
const platform_time = @import("antfly_platform").time;
const research_agent = @import("research_agent.zig");
const retrieval_agent = @import("retrieval_agent.zig");
const agent_tools = @import("agent_tools.zig");
const platform_sync = @import("antfly_platform").sync;

pub const StoreConfig = struct {
    namespace: enum { research, documents, retrieval } = .research,
    path: ?[]const u8 = null,
    retention_ms: ?u64 = null,
    /// Jobs per owner that may be queued or running at once.
    max_active_per_owner: usize = 16,
};

const workflow = @import("workflow_storage.zig");
pub const OpenedStore = workflow.OpenedStore;

pub const JobState = enum { queued, running, succeeded, failed, cancelled };

/// Persisted record. `request` is the research request JSON whose
/// research_state is replaced after every pass; `result` is the latest
/// ResearchAgentResult JSON.
pub const Attribution = struct {
    principal: []const u8,
    tenant: ?[]const u8 = null,
    project: ?[]const u8 = null,
    /// Absent on records written before authenticated results carried
    /// evidence of the permissions that produced them.
    read_scope: ?[32]u8 = null,

    pub fn matches(self: Attribution, other: Attribution) bool {
        return std.meta.eql(self.read_scope, other.read_scope) and std.mem.eql(u8, self.principal, other.principal) and
            sameOptionalString(self.tenant, other.tenant) and sameOptionalString(self.project, other.project);
    }

    fn sameOptionalString(left: ?[]const u8, right: ?[]const u8) bool {
        return if (left) |value| if (right) |other| std.mem.eql(u8, value, other) else false else right == null;
    }
};

pub const Record = struct {
    job_id: []const u8,
    owner: []const u8,
    attribution: ?Attribution = null,
    state: JobState,
    phase: []const u8 = "plan",
    query: []const u8 = "",
    request: []const u8,
    result: ?[]const u8 = null,
    attempt: u64 = 0,
    advances: u64 = 0,
    cancel_requested: bool = false,
    last_error: ?[]const u8 = null,
    lease_until_ms: u64 = 0,
    not_before_ms: u64 = 0,
    maintenance_not_before_ms: u64 = 0,
    created_at_ms: u64,
    updated_at_ms: u64,
    expires_at_ms: u64,
    /// Present when the server may run this job with no live request: a
    /// stored credential reference, never a secret. Null keeps the job
    /// request-driven (it advances only while its owner polls or advances).
    delegation: ?Delegation = null,
    /// Metadata leadership term that granted the current lease. After a
    /// handoff the old holder cannot publish, so its lease is void.
    lease_term: u64 = 0,
    lease_token: ?job_state.WorkToken = null,
    /// Replicated stores keep results in separate chunk rows.
    consecutive_failures: u32 = 0,
    result_parts: u32 = 0,
    result_digest: []const u8 = "",

    pub fn jsonStringify(self: Record, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(Record).@"struct".field_names) |name| emit: {
            // Older document owners strictly decode the shared envelope.
            if (comptime std.mem.eql(u8, name, "delegation")) {
                if (self.delegation == null) break :emit;
            } else if (comptime std.mem.eql(u8, name, "lease_token")) {
                if (self.lease_token == null) break :emit;
            } else if (comptime std.mem.eql(u8, name, "lease_term")) {
                if (self.lease_term == 0) break :emit;
            } else if (comptime std.mem.eql(u8, name, "consecutive_failures")) {
                if (self.consecutive_failures == 0) break :emit;
            } else if (comptime std.mem.eql(u8, name, "result_parts")) {
                if (self.result_parts == 0) break :emit;
            } else if (comptime std.mem.eql(u8, name, "result_digest")) {
                if (self.result_digest.len == 0) break :emit;
            }
            try writer.objectField(name);
            try writer.write(@field(self, name));
        }
        try writer.endObject();
    }

    pub fn backgroundEnabled(self: Record) bool {
        return if (self.delegation) |value| value.background else false;
    }

    pub fn terminal(self: Record) bool {
        return switch (self.state) {
            .succeeded, .failed, .cancelled => true,
            .queued, .running => false,
        };
    }
};

/// What the server needs to act for a job's owner in the background. The
/// credential is named, never stored: every pass rebuilds the identity from
/// the live user manager, so deletion, expiry or revocation of the key, or
/// recreation of the user, stops the job.
pub const Delegation = struct {
    /// Synchronous calls retain the admitted scope but have their own worker.
    background: bool = true,
    /// `basic:<user>`, `api-key:<id>`, or the auth-disabled service principal.
    principal: []const u8,
    username: []const u8 = "",
    /// Hex user incarnation bound at admission.
    instance: []const u8 = "",
    /// Tables named by the request. Background passes read nothing else, so
    /// a grant added later cannot widen the job.
    tables: []const []const u8 = &.{},
};

/// Background passes retry transient failures with exponential backoff and
/// give up after this many attempts.
pub const max_attempts: u64 = 24;

pub fn retryBackoffMs(attempt: u64) u64 {
    const shift: u6 = @intCast(@min(attempt, 7));
    return @min(@as(u64, 5_000) << shift, 10 * std.time.ms_per_min);
}

const ResultChunk = struct {
    owner: []const u8,
    state: []const u8 = "succeeded",
    expires_at_ms: u64 = 0,
    data: []const u8,
};

/// Replicated agent results larger than one metadata value are split.
const result_chunk_bytes: usize = 256 * 1024;
pub const max_result_bytes: usize = 16 * result_chunk_bytes;
const job_state = @import("../metadata/job_state.zig");
pub const agent_research_prefix = job_state.agent_key_prefix ++ "research:";
pub const agent_retrieval_prefix = job_state.agent_key_prefix ++ "retrieval:";
/// Metadata job rows need a non-empty owner.
const auth_disabled_owner = "service:auth-disabled";
const escaped_owner = "user:";

pub const Begin = union(enum) {
    /// The caller owns this attempt and must call finish with the record.
    started: Record,
    /// Terminal job; nothing to do.
    terminal: Record,
    /// Another advance holds an unexpired lease.
    busy: Record,
};

pub const Outcome = struct {
    state: JobState,
    phase: []const u8,
    request: []const u8,
    result: []const u8,
    last_error: ?[]const u8 = null,

    pub fn denied(phase: []const u8, reason: []const u8) Outcome {
        // The request itself can contain evidence in a research checkpoint.
        return .{ .state = .failed, .phase = phase, .request = "{}", .result = "{}", .last_error = reason };
    }

    fn forRelease(self: Outcome, runner: research_agent.QueryRunner) !Outcome {
        runner.authorization.check() catch |err| {
            if (!retrieval_agent.isReadPolicyError(err)) return err;
            return denied(self.phase, "authorization_revoked");
        };
        return self;
    }
};

const key_prefix = "__api_research_jobs__:";
const retrieval_key_prefix = "__api_retrieval_jobs__:";

pub const Store = struct {
    alloc: std.mem.Allocator,
    cfg: StoreConfig,
    opened_store: ?*OpenedStore = null,
    /// Engine-owned store (standalone LSM root). Borrowed; outlives `Store`.
    runtime: ?*backend_erased.Store = null,
    replicated: ?@import("../metadata/job_state.zig").Persistence = null,
    work_authority: ?job_state.GroupWorkAuthority = null,
    independent_work_group: bool = false,
    replicated_term: std.atomic.Value(u64) = .init(0),
    replicated_migrated: bool = false,
    replicated_page: ?std.json.Parsed(@import("../metadata/job_state.zig").Page) = null,
    replicated_page_cursor: usize = 0,
    replicated_after: ?[]u8 = null,
    mutex: std.atomic.Mutex = .unlocked,
    /// An ambiguous durable document-state write requires a store reload before
    /// another reservation can be authorized from the in-memory mirror.
    document_write_failed: bool = false,
    /// job_id -> encoded Record, owned by `alloc`.
    jobs: std.StringHashMapUnmanaged([]u8) = .empty,
    agent_cursor: usize = 0,
    cleanup_cursor: usize = 0,
    job_keys: std.ArrayList([]const u8) = .empty,
    /// job_id -> owner and activity, kept beside `jobs` so quota checks do
    /// not re-parse every record. Keys are borrowed from `jobs`.
    meta: std.StringHashMapUnmanaged(Meta) = .empty,

    const Meta = struct { owner: []u8, active: bool, runnable_at: ?u64, expires_at: u64 };

    fn keyPrefix(self: *const Store) []const u8 {
        return switch (self.cfg.namespace) {
            .documents => "__api_document_runs__:",
            .retrieval => retrieval_key_prefix,
            .research => key_prefix,
        };
    }
    pub fn durable(self: *const Store) bool {
        return self.opened_store != null or self.runtime != null or self.replicated != null;
    }

    /// Versioned task metadata reuses durable job storage and owner quotas.
    /// Compare the entire revision/attempt/nonce fence atomically; a restored
    /// record cannot authorize a superseded worker with the same counter.
    pub fn compareDocumentRun(self: *Store, expected: anytype, next: anytype, now_fn: *const fn () u64) !bool {
        return self.compareDocumentRunInTerm(expected, next, now_fn, self.replicated_term.load(.acquire));
    }
    pub fn compareDocumentRunInTerm(self: *Store, expected: anytype, next: anytype, now_fn: *const fn () u64, term: u64) !bool {
        if (self.cfg.namespace != .documents) return error.DocumentStorageNotConfigured;
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        lock(&self.mutex);
        defer self.mutex.unlock();
        if (self.replicated == null and self.document_write_failed) return error.DocumentRunStoreNeedsRecovery;
        var state_key: [160]u8 = undefined;
        const key = try std.fmt.bufPrint(&state_key, "documents/{s}", .{next.run_id});
        const authoritative = if (self.replicated) |source| try source.get(a, key) else self.jobs.get(next.run_id);
        var outer: Record = undefined;
        if (authoritative) |bytes| {
            if (expected == null) return false;
            outer = try record_json.parseFromSliceLeaky(Record, a, bytes, .{ .allocate = .alloc_always });
            if (!std.mem.eql(u8, outer.owner, next.owner)) return false;
            const previous = try record_reader.parseFromSliceLeaky(@TypeOf(next), a, outer.request, .{});
            if (previous.artifact_namespace != null and !std.meta.eql(previous.artifact_namespace, next.artifact_namespace)) return error.DocumentModelRevisionMismatch;
            // Tombstones are permanent fencing records, never reusable IDs.
            if (previous.retired or previous.operation != next.operation or !std.mem.eql(u8, previous.connection, next.connection) or next.retention_until_ms != previous.retention_until_ms) return false;
            try @import("antfly_readers").document_runs.validateIdentityTransition(previous, next);
            if (!std.meta.eql(previous.version(), expected.?) or next.revision != expected.?.revision + 1) return false;
            // Recheck at the metadata linearization point. Artifact IO may
            // have outlived the timestamp used to prepare this transition.
            const now = now_fn();
            if (!next.retired and next.retention_until_ms != 0 and now >= next.retention_until_ms) return error.DocumentRunExpired;
            if (next.retired and (next.retention_until_ms == 0 or now < next.retention_until_ms)) return error.DocumentRunRetentionActive;
            if (previous.state == .running) {
                if (next.attempt == previous.attempt and next.state != .cancelled and now >= previous.lease_until_ms) return error.DocumentRunLeaseLost;
                if (next.attempt > previous.attempt and now < previous.lease_until_ms) return error.DocumentRunBusy;
            }
        } else {
            if (expected != null) return false;
            var active: usize = 0;
            var owners = self.meta.valueIterator();
            while (owners.next()) |meta| if (meta.active and std.mem.eql(u8, meta.owner, next.owner)) {
                active += 1;
            };
            if (active >= self.cfg.max_active_per_owner) return error.TooManyActiveJobs;
            outer = .{ .job_id = next.run_id, .owner = next.owner, .request = "", .state = .queued, .created_at_ms = nowMillis(), .updated_at_ms = nowMillis(), .expires_at_ms = 0 };
        }
        outer.request = try std.json.Stringify.valueAlloc(a, next, .{ .emit_null_optional_fields = false });
        outer.state = std.meta.stringToEnum(JobState, @tagName(next.state)) orelse return error.InvalidDocumentCheckpoint;
        outer.phase = if (next.retired) "document-retired" else "document";
        outer.attempt = next.attempt;
        outer.advances = next.revision;
        outer.lease_until_ms = next.lease_until_ms;
        outer.not_before_ms = next.not_before_ms;
        outer.updated_at_ms = nowMillis();
        outer.expires_at_ms = next.retention_until_ms;
        const expected_hash: ?[32]u8 = if (authoritative) |bytes| @import("../metadata/job_state.zig").digest(bytes) else null;
        return self.writeLocked(outer, if (self.replicated != null) .{ .compare = .{ .expected = if (expected_hash) |*hash| hash else null, .term = term } } else .local);
    }

    pub fn init(alloc: std.mem.Allocator, cfg: StoreConfig) Store {
        return .{ .alloc = alloc, .cfg = cfg };
    }

    pub fn deinit(self: *Store) void {
        if (self.replicated_page) |*page| page.deinit();
        if (self.replicated_after) |after| self.alloc.free(after);
        self.job_keys.deinit(self.alloc);
        var meta_it = self.meta.valueIterator();
        while (meta_it.next()) |meta| self.alloc.free(meta.owner);
        self.meta.deinit(self.alloc);
        var it = self.jobs.iterator();
        while (it.next()) |entry| {
            self.alloc.free(entry.key_ptr.*);
            self.alloc.free(entry.value_ptr.*);
        }
        self.jobs.deinit(self.alloc);
        if (self.opened_store) |store| {
            store.deinit();
            self.alloc.destroy(store);
        }
        self.* = undefined;
    }

    pub fn nextDocument(self: *Store, a: std.mem.Allocator, cursor: *usize) !?Record {
        if (self.cfg.namespace != .documents) return error.DocumentStorageNotConfigured;
        lock(&self.mutex);
        defer self.mutex.unlock();
        if (self.replicated) |source| {
            try self.refreshPageLocked(source);
            const page = &self.replicated_page.?.value;
            while (self.replicated_page_cursor < page.rows.len) {
                const row = page.rows[self.replicated_page_cursor];
                self.replicated_page_cursor += 1;
                if (!std.mem.startsWith(u8, row.key, "documents/") or job_state.isAgentStateKey(row.key)) continue;
                const encoded = (try source.get(a, row.key)) orelse continue;
                return try record_json.parseFromSliceLeaky(Record, a, encoded, .{ .allocate = .alloc_always });
            }
            return null;
        }
        if (self.job_keys.items.len == 0) return null;
        cursor.* %= self.job_keys.items.len;
        const key = self.job_keys.items[cursor.*];
        cursor.* += 1;
        const bytes = self.jobs.get(key) orelse return error.InvalidDocumentCheckpoint;
        return try record_json.parseFromSliceLeaky(Record, a, bytes, .{ .allocate = .alloc_always });
    }
    fn refreshPageLocked(self: *Store, source: @import("../metadata/job_state.zig").Persistence) !void {
        if (self.replicated_page == null or self.replicated_page_cursor >= self.replicated_page.?.value.rows.len) {
            if (self.replicated_page) |*page| page.deinit();
            self.replicated_page = null;
            const encoded = try source.scan(self.alloc, self.replicated_after);
            defer self.alloc.free(encoded);
            var parsed = try record_reader.parseFromSlice(@import("../metadata/job_state.zig").Page, self.alloc, encoded, .{ .allocate = .alloc_always });
            errdefer parsed.deinit();
            if (parsed.value.rows.len > @import("../metadata/job_state.zig").max_page_rows) return error.InvalidDocumentCheckpoint;
            const after = if (parsed.value.next) |next| try self.alloc.dupe(u8, next) else null;
            if (self.replicated_after) |old| {
                if (after) |next| if (std.mem.order(u8, next, old) != .gt) {
                    self.alloc.free(next);
                    return error.InvalidDocumentCheckpoint;
                };
                self.alloc.free(old);
            }
            self.replicated_after = after;
            self.replicated_page = parsed;
            self.replicated_page_cursor = 0;
        }
    }

    pub fn documentCount(self: *Store) usize {
        lock(&self.mutex);
        defer self.mutex.unlock();
        return if (self.replicated != null) @import("../metadata/job_state.zig").max_page_rows else self.job_keys.items.len;
    }
    pub fn retentionMillis(self: *const Store) u64 {
        return self.cfg.retention_ms orelse 7 * 86_400_000;
    }

    pub fn deferDocumentCollection(self: *Store, id: []const u8, owner: []const u8, term: u64, next_ms: u64) !void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        var scratch = std.heap.ArenaAllocator.init(self.alloc);
        defer scratch.deinit();
        const a = scratch.allocator();
        var key_buf: [160]u8 = undefined;
        const bytes = if (self.replicated) |source| (try source.get(a, try std.fmt.bufPrint(&key_buf, "documents/{s}", .{id}))) orelse return error.DocumentRunNotFound else self.jobs.get(id) orelse return error.DocumentRunNotFound;
        var record = try record_json.parseFromSliceLeaky(Record, a, bytes, .{ .allocate = .alloc_always });
        if (!std.mem.eql(u8, record.owner, owner) or !std.mem.eql(u8, record.phase, "document-retired")) return error.InvalidDocumentCheckpoint;
        record.maintenance_not_before_ms = next_ms;
        const hash = @import("../metadata/job_state.zig").digest(bytes);
        _ = try self.writeLocked(record, if (self.replicated != null) .{ .compare = .{ .expected = &hash, .term = term } } else .local);
    }

    /// Delete a retired document run once its artifacts are collected and the
    /// late-upload quarantine has passed. Returns false when the row changed
    /// or is not retired. Replicated stores fail with
    /// `error.TableTopologyProtocolUpgradeRequired` until every metadata
    /// voter decodes deletions; the caller then defers collection.
    pub fn removeRetiredDocument(self: *Store, id: []const u8, owner: []const u8, term: u64) !bool {
        if (self.cfg.namespace != .documents) return error.DocumentStorageNotConfigured;
        lock(&self.mutex);
        defer self.mutex.unlock();
        var scratch = std.heap.ArenaAllocator.init(self.alloc);
        defer scratch.deinit();
        const a = scratch.allocator();
        var key_buf: [160]u8 = undefined;
        const key = try std.fmt.bufPrint(&key_buf, "documents/{s}", .{id});
        if (self.replicated) |source| {
            const bytes = (try source.get(a, key)) orelse return true;
            const record = try record_json.parseFromSliceLeaky(Record, a, bytes, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
            if (!std.mem.eql(u8, record.owner, owner) or !std.mem.eql(u8, record.phase, "document-retired")) return false;
            const digest = @import("../metadata/job_state.zig").digest(bytes);
            return source.remove(key, &digest, term);
        }
        const bytes = self.jobs.get(id) orelse return true;
        const record = try record_json.parseFromSliceLeaky(Record, a, bytes, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
        if (!std.mem.eql(u8, record.owner, owner) or !std.mem.eql(u8, record.phase, "document-retired")) return false;
        const durable_key = try std.fmt.allocPrint(a, "{s}{s}", .{ self.keyPrefix(), id });
        if (self.opened_store) |opened| try opened.docstore.putBatch(&.{}, &.{durable_key});
        if (self.runtime) |runtime| try deleteRuntime(runtime, durable_key);
        const stable_key = self.jobs.getKey(id).?;
        for (self.job_keys.items, 0..) |entry, index| {
            if (entry.ptr == stable_key.ptr) {
                _ = self.job_keys.swapRemove(index);
                break;
            }
        }
        if (self.meta.fetchRemove(id)) |removed| self.alloc.free(removed.value.owner);
        if (self.jobs.fetchRemove(id)) |removed| {
            self.alloc.free(removed.value);
            self.alloc.free(removed.key);
        }
        return true;
    }

    pub fn attachReplicated(self: *Store, persistence: @import("../metadata/job_state.zig").Persistence) !void {
        return self.attachReplicatedWithAuthority(persistence, null);
    }

    pub fn attachReplicatedWithAuthority(self: *Store, persistence: job_state.Persistence, authority: ?job_state.GroupWorkAuthority) !void {
        if (!persistence.valid() or self.cfg.max_active_per_owner != @import("../metadata/job_state.zig").max_active_per_owner) return error.DocumentStorageNotConfigured;
        lock(&self.mutex);
        defer self.mutex.unlock();
        self.replicated = persistence;
        self.work_authority = authority;
    }
    pub fn prepareReplicatedLeadership(self: *Store, term: u64) !void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        const source = self.replicated orelse return;
        if (self.independent_work_group) return;
        self.replicated_term.store(0, .release);
        if (self.cfg.namespace != .documents) {
            // Agent jobs need no mirror: reads go to the authority, quotas and
            // scheduling come from its due index. Restart the sweep.
            self.resetAgentScan();
            self.replicated_term.store(term, .release);
            return;
        }
        // Migrate only on the first authority attachment. Never import a stale
        // mirror again after a handoff or process restart.
        if (!self.replicated_migrated) {
            var it = self.jobs.iterator();
            while (it.next()) |entry| {
                var key_buf: [160]u8 = undefined;
                var scratch = std.heap.ArenaAllocator.init(self.alloc);
                defer scratch.deinit();
                const a = scratch.allocator();
                var record = try record_json.parseFromSliceLeaky(Record, a, entry.value_ptr.*, .{ .allocate = .alloc_always });
                const run = try record_reader.parseFromSliceLeaky(@import("antfly_readers").document_runs.Record, a, record.request, .{});
                record.expires_at_ms = run.retention_until_ms;
                record.not_before_ms = run.not_before_ms;
                record.phase = if (run.retired) "document-retired" else "document";
                _ = try source.compareExchange(try std.fmt.bufPrint(&key_buf, "documents/{s}", .{entry.key_ptr.*}), null, try std.json.Stringify.valueAlloc(a, record, .{}), term);
                // Both CAS outcomes establish an authoritative row. Discard
                // the migration input before a later collection can remove it.
                const local_key = try std.mem.concat(a, u8, &.{ self.keyPrefix(), entry.key_ptr.* });
                if (self.opened_store) |opened| try opened.docstore.putBatch(&.{}, &.{local_key});
                if (self.runtime) |runtime| try deleteRuntime(runtime, local_key);
            }
        }
        var replacement = Store.init(self.alloc, self.cfg);
        defer replacement.deinit();
        // Recovery streams authoritative inventory in bounded pages. Never
        // materialize all historical jobs merely to promote a replacement.
        if (self.replicated_page) |*page| page.deinit();
        self.replicated_page = null;
        self.replicated_page_cursor = 0;
        if (self.replicated_after) |after| self.alloc.free(after);
        self.replicated_after = null;
        std.mem.swap(@TypeOf(self.jobs), &self.jobs, &replacement.jobs);
        std.mem.swap(@TypeOf(self.meta), &self.meta, &replacement.meta);
        std.mem.swap(@TypeOf(self.job_keys), &self.job_keys, &replacement.job_keys);
        self.replicated_term.store(term, .release);
        self.replicated_migrated = true;
        self.document_write_failed = false;
    }

    /// Attach durable storage and recover persisted jobs. Interrupted
    /// attempts return to queued (or cancelled when cancellation was asked).
    pub fn attachOpenedStore(self: *Store, opened: *OpenedStore) !void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        self.opened_store = opened;
        errdefer self.opened_store = null;
        const results = try opened.docstore.scanPrefix(self.alloc, self.keyPrefix());
        defer docstore_mod.DocStore.freeResults(self.alloc, results);
        for (results) |kv| {
            var parsed = record_json.parseFromSlice(Record, self.alloc, kv.value, .{ .ignore_unknown_fields = true }) catch continue;
            defer parsed.deinit();
            var record = parsed.value;
            if (record.state == .running) {
                record.state = if (record.cancel_requested) .cancelled else .queued;
                record.last_error = if (record.cancel_requested) "cancel_requested" else "recovered_interrupted_attempt";
                record.lease_until_ms = 0;
                record.updated_at_ms = nowMillis();
            }
            try self.putLocked(record);
        }
    }

    /// Attach an engine-owned store and recover persisted jobs, as
    /// attachOpenedStore does for a docstore.
    pub fn attachRuntime(self: *Store, runtime: *backend_erased.Store) !void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        self.runtime = runtime;
        errdefer self.runtime = null;
        var rows = std.ArrayListUnmanaged([]u8).empty;
        defer {
            for (rows.items) |row| self.alloc.free(row);
            rows.deinit(self.alloc);
        }
        {
            var txn = try runtime.beginCurrentScan();
            defer txn.abort();
            var cursor = try txn.openCursor();
            defer cursor.close();
            var entry = try cursor.seekAtOrAfter(self.keyPrefix());
            while (entry) |row| : (entry = try cursor.next()) {
                if (!std.mem.startsWith(u8, row.key, self.keyPrefix())) break;
                try rows.append(self.alloc, try self.alloc.dupe(u8, row.value));
            }
        }
        for (rows.items) |value| {
            var parsed = record_json.parseFromSlice(Record, self.alloc, value, .{ .ignore_unknown_fields = true }) catch continue;
            defer parsed.deinit();
            var record = parsed.value;
            if (record.state == .running) {
                record.state = if (record.cancel_requested) .cancelled else .queued;
                record.last_error = if (record.cancel_requested) "cancel_requested" else "recovered_interrupted_attempt";
                record.lease_until_ms = 0;
                record.updated_at_ms = nowMillis();
            }
            try self.putLocked(record);
        }
    }

    /// Create a queued job. Returns error.TooManyActiveJobs when the owner
    /// already has the configured number of non-terminal jobs.
    pub fn create(self: *Store, alloc: std.mem.Allocator, job_id: []const u8, owner: []const u8, query: []const u8, request: []const u8) ![]u8 {
        return self.createDelegated(alloc, job_id, owner, query, request, null, null);
    }

    pub fn createWithAttribution(self: *Store, alloc: std.mem.Allocator, job_id: []const u8, owner: []const u8, query: []const u8, request: []const u8, attribution: ?Attribution) ![]u8 {
        return self.createDelegated(alloc, job_id, owner, query, request, attribution, null);
    }

    /// Create a job the server may run in the background under `delegation`.
    /// A null delegation keeps the job request-driven.
    pub fn createDelegated(self: *Store, alloc: std.mem.Allocator, job_id: []const u8, owner: []const u8, query: []const u8, request: []const u8, attribution: ?Attribution, delegation: ?Delegation) ![]u8 {
        const record = self.queuedRecord(job_id, owner, query, request, attribution, delegation);
        const response = try std.json.Stringify.valueAlloc(alloc, record, .{});
        errdefer alloc.free(response);
        try self.admitQueued(record);
        return response;
    }

    /// Construct the admission receipt from caller-owned request data.
    pub fn queuedRecord(self: *const Store, job_id: []const u8, owner: []const u8, query: []const u8, request: []const u8, attribution: ?Attribution, delegation: ?Delegation) Record {
        const now = nowMillis();
        return .{
            .job_id = job_id,
            .owner = owner,
            .attribution = attribution,
            .delegation = delegation,
            .state = .queued,
            .query = agent_tools.truncateUtf8(query, 4096),
            .request = request,
            .created_at_ms = now,
            .updated_at_ms = now,
            .expires_at_ms = now +| self.retentionMillis(),
        };
    }

    pub fn admitQueued(self: *Store, record: Record) !void {
        std.debug.assert(record.state == .queued);
        var scratch = std.heap.ArenaAllocator.init(self.alloc);
        defer scratch.deinit();
        const a = scratch.allocator();
        lock(&self.mutex);
        defer self.mutex.unlock();
        if (!self.agentReplicated()) {
            // Replicated stores enforce the per-owner quota at the metadata
            // linearization point, across every node.
            var active: usize = 0;
            var it = self.meta.valueIterator();
            while (it.next()) |meta| {
                if (meta.active and std.mem.eql(u8, meta.owner, record.owner)) active += 1;
            }
            if (active >= self.cfg.max_active_per_owner) return error.TooManyActiveJobs;
        }
        var key_buf: [160]u8 = undefined;
        const exists = if (self.agentSource()) |source|
            (try source.get(a, try self.agentKey(&key_buf, record.job_id))) != null
        else
            self.jobs.contains(record.job_id);
        if (exists) return error.JobExists;
        const grant = try self.assignment();
        if (!try self.publishWithToken(a, record, null, grant.generation, grant.token)) return error.JobExists;
    }

    /// Load a record visible to `owner`, parsed into `arena`.
    pub fn load(self: *Store, arena: std.mem.Allocator, job_id: []const u8, owner: []const u8) !?Record {
        lock(&self.mutex);
        defer self.mutex.unlock();
        if (self.cfg.namespace == .documents) {
            if (self.replicated == null and self.document_write_failed) return error.DocumentRunStoreNeedsRecovery;
            var key_buf: [160]u8 = undefined;
            const encoded = if (self.replicated) |source| (try source.get(arena, try std.fmt.bufPrint(&key_buf, "documents/{s}", .{job_id}))) orelse return null else self.jobs.get(job_id) orelse return null;
            const record = try record_json.parseFromSliceLeaky(Record, arena, try arena.dupe(u8, encoded), .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
            if (!std.mem.eql(u8, record.owner, owner)) return null;
            return record;
        }
        const snapshot = (try self.readLocked(arena, job_id, owner)) orelse return null;
        return snapshot.record;
    }

    /// Load a job for the server itself (background driver). No owner check:
    /// the caller must authorize with the record's stored delegation.
    pub fn loadForDriver(self: *Store, arena: std.mem.Allocator, job_id: []const u8) !?Record {
        lock(&self.mutex);
        defer self.mutex.unlock();
        const snapshot = (try self.readLocked(arena, job_id, null)) orelse return null;
        return snapshot.record;
    }

    /// Claim the next attempt. `lease_ms` bounds how long the attempt may run
    /// before another advance may supersede it. A lease granted under an
    /// older metadata term is void: its holder can no longer publish.
    pub fn begin(self: *Store, arena: std.mem.Allocator, job_id: []const u8, owner: []const u8, lease_ms: u64) !?Begin {
        return self.beginAt(arena, job_id, owner, lease_ms, nowMillis());
    }

    fn beginAt(self: *Store, arena: std.mem.Allocator, job_id: []const u8, owner: []const u8, lease_ms: u64, now: u64) !?Begin {
        lock(&self.mutex);
        defer self.mutex.unlock();
        const grant = try self.assignment();
        const term = grant.generation;
        const snapshot = (try self.readLocked(arena, job_id, owner)) orelse return null;
        var record = snapshot.record;
        if (record.terminal()) return .{ .terminal = record };
        const token = grant.token;
        if (token == null and record.lease_token != null) return error.NotLeader;
        if (record.state == .running and now < record.lease_until_ms and record.lease_term == term and std.meta.eql(token, record.lease_token)) return .{ .busy = record };
        if (record.backgroundEnabled() and record.not_before_ms > now and !record.cancel_requested) return .{ .busy = record };
        if (record.cancel_requested) {
            record.state = .cancelled;
            record.last_error = "cancel_requested";
            record.updated_at_ms = now;
            if (!try self.publishWithToken(arena, record, snapshot.prior, term, token)) return .{ .busy = ((try self.readLocked(arena, job_id, owner)) orelse return null).record };
            return .{ .terminal = record };
        }
        record.state = .running;
        record.attempt += 1;
        record.lease_until_ms = now +| lease_ms;
        record.lease_term = term;
        record.lease_token = token;
        record.updated_at_ms = now;
        record.expires_at_ms = now + self.retentionMillis();
        if (!try self.publishWithToken(arena, record, snapshot.prior, term, token)) {
            const current = (try self.readLocked(arena, job_id, owner)) orelse return null;
            return .{ .busy = current.record };
        }
        return .{ .started = record };
    }

    /// Record the outcome of an attempt. A superseded attempt (another advance
    /// claimed the job after this lease expired, or leadership moved) is
    /// discarded. Cancellation requested during the pass wins over a
    /// non-terminal outcome. A transient failure backs off before the next
    /// background pass and fails the job after `max_attempts`.
    pub fn finish(self: *Store, arena: std.mem.Allocator, claimed: Record, outcome: Outcome) !Record {
        const now = nowMillis();
        lock(&self.mutex);
        defer self.mutex.unlock();
        const snapshot = (try self.readLocked(arena, claimed.job_id, claimed.owner)) orelse return error.NotFound;
        var record = snapshot.record;
        if (record.attempt != claimed.attempt or record.state != .running or record.lease_term != claimed.lease_term or !std.meta.eql(record.lease_token, claimed.lease_token)) return record;
        // A cancellation acknowledged during the attempt always wins, even
        // over a terminal outcome; the latest result stays inspectable.
        record.state = if (record.cancel_requested) .cancelled else outcome.state;
        record.phase = outcome.phase;
        record.request = outcome.request;
        record.result = outcome.result;
        record.last_error = if (record.state == .cancelled) "cancel_requested" else outcome.last_error;
        record.not_before_ms = 0;
        if (record.backgroundEnabled() and record.state == .queued and outcome.last_error != null) {
            record.consecutive_failures +|= 1;
            if (record.consecutive_failures >= max_attempts) {
                record.state = .failed;
                record.last_error = "retry_limit_exceeded";
            } else record.not_before_ms = now +| retryBackoffMs(record.consecutive_failures - 1);
        } else record.consecutive_failures = 0;
        record.advances += 1;
        record.lease_until_ms = 0;
        record.updated_at_ms = now;
        record.expires_at_ms = now + self.retentionMillis();
        if (!try self.publishOutcomeLocked(arena, &record, snapshot, claimed.lease_term)) {
            return ((try self.readLocked(arena, claimed.job_id, claimed.owner)) orelse return error.NotFound).record;
        }
        return record;
    }

    /// Persist a completed phase while the attempt keeps its lease, so a crash
    /// in a later phase of the same advance resumes after this one. Returns
    /// null when the attempt was superseded or cancellation was requested:
    /// the caller must stop and call `finish`.
    pub fn checkpoint(self: *Store, arena: std.mem.Allocator, claimed: Record, outcome: Outcome, lease_ms: u64) !?Record {
        const now = nowMillis();
        lock(&self.mutex);
        defer self.mutex.unlock();
        const snapshot = (try self.readLocked(arena, claimed.job_id, claimed.owner)) orelse return error.NotFound;
        var record = snapshot.record;
        if (record.attempt != claimed.attempt or record.state != .running or record.cancel_requested or record.lease_term != claimed.lease_term or !std.meta.eql(record.lease_token, claimed.lease_token)) return null;
        record.consecutive_failures = 0;
        record.phase = outcome.phase;
        record.request = outcome.request;
        record.result = outcome.result;
        record.advances += 1;
        record.lease_until_ms = now +| lease_ms;
        record.updated_at_ms = now;
        record.expires_at_ms = now + self.retentionMillis();
        if (!try self.publishOutcomeLocked(arena, &record, snapshot, claimed.lease_term)) return null;
        return record;
    }

    fn publishOutcomeLocked(self: *Store, arena: std.mem.Allocator, record: *Record, snapshot: Snapshot, term: u64) !bool {
        return self.publishWithToken(arena, record.*, snapshot.prior, term, record.lease_token) catch |err| switch (err) {
            error.AgentJobStateTooLarge, error.AgentJobResultTooLarge => blk: {
                record.state = if (record.cancel_requested) .cancelled else .failed;
                record.last_error = if (record.cancel_requested) "cancel_requested" else @errorName(err);
                record.request = "{}";
                record.result = null;
                record.result_parts = 0;
                record.result_digest = "";
                record.query = "";
                record.lease_until_ms = 0;
                break :blk try self.publishWithToken(arena, record.*, snapshot.prior, term, record.lease_token);
            },
            else => return err,
        };
    }

    pub fn requestCancel(self: *Store, arena: std.mem.Allocator, job_id: []const u8, owner: []const u8) !?Record {
        lock(&self.mutex);
        defer self.mutex.unlock();
        // A replicated write can lose a race with a pass checkpoint; retry on
        // the fresh revision.
        for (0..4) |_| {
            const now = nowMillis();
            const grant = try self.assignment();
            const term = grant.generation;
            const snapshot = (try self.readLocked(arena, job_id, owner)) orelse return null;
            var record = snapshot.record;
            if (record.terminal()) return record;
            record.cancel_requested = true;
            // A running pass observes the flag when it checkpoints.
            if (record.state != .running or now >= record.lease_until_ms or record.lease_term != term or !std.meta.eql(record.lease_token, grant.token)) {
                record.state = .cancelled;
                record.last_error = "cancel_requested";
            }
            record.updated_at_ms = now;
            if (try self.publishWithToken(arena, record, snapshot.prior, term, grant.token)) return record;
        }
        return error.JobStateContention;
    }

    /// Local jobs the server may run now: delegated, queued (or holding a
    /// lapsed lease) and past their backoff. Replicated stores use `nextDue`.
    pub fn runnableLocal(self: *Store, arena: std.mem.Allocator, now: u64, limit: usize) ![]Record {
        lock(&self.mutex);
        defer self.mutex.unlock();
        var out: std.ArrayListUnmanaged(Record) = .empty;
        for (0..@min(self.job_keys.items.len, @max(limit, 32))) |_| {
            if (out.items.len >= limit) break;
            self.agent_cursor %= self.job_keys.items.len;
            const key = self.job_keys.items[self.agent_cursor];
            self.agent_cursor += 1;
            const meta = self.meta.get(key).?;
            if ((meta.runnable_at orelse continue) > now or meta.expires_at <= now) continue;
            const record = try record_json.parseFromSliceLeaky(Record, arena, self.jobs.get(key).?, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
            try out.append(arena, record);
        }
        return out.toOwnedSlice(arena);
    }

    /// Next due row of this agent namespace from the replicated schedule
    /// index: runnable work (queued past `not_before_ms`, or a lapsed lease)
    /// or an expired record to delete. Expired rows are deleted here
    /// and skipped. Stop at the end of the index even if the batch has room.
    pub fn dueReplicated(self: *Store, arena: std.mem.Allocator, now: u64, limit: usize) ![]Record {
        var out: std.ArrayList(Record) = .empty;
        if (limit == 0) return &.{};
        const contract = @import("../metadata/job_state.zig");
        lock(&self.mutex);
        defer self.mutex.unlock();
        const source = self.agentSource() orelse return &.{};
        const grant = try self.assignment();
        const term = grant.generation;
        const publication: AgentPublication = .{ .source = source, .authority = self.work_authority, .token = grant.token, .term = term };
        for (0..2) |_| {
            try self.refreshPageLocked(source);
            const page = &self.replicated_page.?.value;
            while (self.replicated_page_cursor < page.rows.len) {
                const row = page.rows[self.replicated_page_cursor];
                self.replicated_page_cursor += 1;
                if (!std.mem.startsWith(u8, row.key, self.agentPrefix())) continue;
                var scratch = std.heap.ArenaAllocator.init(self.alloc);
                defer scratch.deinit();
                const work = scratch.allocator();
                const bytes = row.value;
                const state = try contract.ownerState(work, bytes);
                if (!contract.active(state) and state.maintenance_not_before_ms > now) continue;
                if (state.expires_at_ms != 0 and state.expires_at_ms <= now and
                    !(state.state == .running and state.lease_until_ms > now))
                {
                    if (contract.active(state)) {
                        // Release the owner quota even if a client never polls again.
                        // A concurrent claim or renewal invalidates this snapshot.
                        var expired = try record_json.parseFromSliceLeaky(Record, work, bytes, .{ .ignore_unknown_fields = true });
                        expired.state = .cancelled;
                        expired.last_error = "expired";
                        expired.lease_until_ms = 0;
                        const retired = try std.json.Stringify.valueAlloc(work, expired, .{});
                        const previous = contract.digest(bytes);
                        if (try publication.compareExchange(row.key, &previous, retired))
                            try expireReplicatedRow(work, publication, row.key, retired, now);
                        continue;
                    }
                    // Retention ended. Agent job ids are random and never
                    // reused, so nothing needs the row as a fence: delete it
                    // (main rows and result chunks expire independently).
                    try expireReplicatedRow(work, publication, row.key, bytes, now);
                    continue;
                }
                if (std.mem.indexOf(u8, row.key[self.agentPrefix().len..], ":") != null) continue; // result chunk
                if (!contract.active(state)) continue;
                var record = try record_json.parseFromSliceLeaky(Record, arena, bytes, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
                decodeAgentOwner(&record);
                try out.append(arena, record);
                if (out.items.len == limit) return out.toOwnedSlice(arena);
            }
            if (self.replicated_after == null) break;
        }
        return out.toOwnedSlice(arena);
    }

    pub fn nextDue(self: *Store, arena: std.mem.Allocator) !?Record {
        const records = try self.dueReplicated(arena, nowMillis(), 1);
        return if (records.len > 0) records[0] else null;
    }

    pub fn cleanupExpiredJobs(self: *Store) void {
        // Document roots must first be tombstoned and their artifact namespaces
        // swept. Generic job cleanup would lose reachability and late-upload
        // fencing evidence, leaving permanent orphans. Replicated agent rows
        // are deleted by the leader's driver through `nextDue`.
        if (self.cfg.namespace == .documents or self.agentReplicated()) return;
        const now = nowMillis();
        lock(&self.mutex);
        defer self.mutex.unlock();
        for (0..@min(self.job_keys.items.len, 32)) |_| {
            if (self.job_keys.items.len == 0) break;
            self.cleanup_cursor %= self.job_keys.items.len;
            const index = self.cleanup_cursor;
            self.cleanup_cursor += 1;
            const job_id = self.job_keys.items[index];
            if (self.meta.get(job_id).?.expires_at > now) {
                if (record_json.parseFromSlice(Record, self.alloc, self.jobs.get(job_id).?, .{ .ignore_unknown_fields = true })) |parsed| {
                    parsed.deinit();
                    continue;
                } else |err| if (err == error.OutOfMemory) continue;
            }
            const key = std.fmt.allocPrint(self.alloc, "{s}{s}", .{ self.keyPrefix(), job_id }) catch continue;
            defer self.alloc.free(key);
            if (self.opened_store) |opened| opened.docstore.putBatch(&.{}, &.{key}) catch continue;
            if (self.runtime) |runtime| deleteRuntime(runtime, key) catch continue;
            _ = self.job_keys.swapRemove(index);
            if (self.meta.fetchRemove(job_id)) |removed| self.alloc.free(removed.value.owner);
            if (self.jobs.fetchRemove(job_id)) |removed| {
                self.alloc.free(removed.value);
                self.alloc.free(removed.key);
            }
        }
    }

    // --- Storage primitives shared by local and replicated agent stores ----

    const Snapshot = struct {
        record: Record,
        /// Exact authoritative bytes, for the compare-and-swap fence.
        prior: ?[]const u8,
    };

    pub fn agentReplicated(self: *const Store) bool {
        return self.cfg.namespace != .documents and self.replicated != null;
    }

    fn agentSource(self: *const Store) ?@import("../metadata/job_state.zig").Persistence {
        if (!self.agentReplicated()) return null;
        return self.replicated;
    }

    /// Agent rows live inside the metadata `documents/` job family so they
    /// share its replicated quota, due-time index and expiry, without a new
    /// Raft command or key family. Document scheduling skips this prefix.
    fn agentPrefix(self: *const Store) []const u8 {
        return switch (self.cfg.namespace) {
            .research => agent_research_prefix,
            .retrieval => agent_retrieval_prefix,
            .documents => unreachable,
        };
    }

    fn agentKey(self: *const Store, buf: []u8, job_id: []const u8) ![]const u8 {
        return std.fmt.bufPrint(buf, "{s}{s}", .{ self.agentPrefix(), job_id });
    }

    fn chunkKey(self: *const Store, buf: []u8, job_id: []const u8, result_digest: []const u8, index: usize) ![]const u8 {
        // Earlier rows used a hex digest and fixed chunk slots. Keep them
        // readable while new generations own distinct, immutable payloads.
        if (result_digest.len == 64) return std.fmt.bufPrint(buf, "{s}{s}:r{d}", .{ self.agentPrefix(), job_id, index });
        return std.fmt.bufPrint(buf, "{s}{s}:{s}:{d}", .{ self.agentPrefix(), job_id, result_digest, index });
    }

    fn resetAgentScan(self: *Store) void {
        if (self.replicated_page) |*page| page.deinit();
        self.replicated_page = null;
        self.replicated_page_cursor = 0;
        if (self.replicated_after) |after| self.alloc.free(after);
        self.replicated_after = null;
    }

    const Assignment = struct { generation: u64, token: ?job_state.WorkToken = null };

    // The caller holds the store mutex, including while changing generations
    // and discarding the previous owner's partially consumed due-page cursor.
    fn assignment(self: *Store) !Assignment {
        if (!self.agentReplicated()) return .{ .generation = 0 };
        const prepared = self.replicated_term.load(.acquire);
        if (!self.independent_work_group and prepared == 0) return error.NotLeader;
        if (self.work_authority) |authority| {
            const token = try authority.acquire();
            if (token.generation == 0) return error.NotLeader;
            if (token.generation != prepared) {
                if (!self.independent_work_group) return error.NotLeader;
                self.resetAgentScan();
                self.replicated_term.store(token.generation, .release);
            }
            return .{ .generation = token.generation, .token = token };
        }
        return .{ .generation = prepared };
    }

    pub fn hasActiveLease(self: *Store, record: Record, now: u64) !bool {
        if (record.state != .running or now >= record.lease_until_ms) return false;
        if (!self.independent_work_group and record.lease_term != self.replicated_term.load(.acquire)) return false;
        const authority = self.work_authority orelse return record.lease_token == null;
        const token = try authority.acquire();
        return token.generation == record.lease_term and std.meta.eql(record.lease_token, @as(?job_state.WorkToken, token));
    }

    fn readLocked(self: *Store, arena: std.mem.Allocator, job_id: []const u8, owner: ?[]const u8) !?Snapshot {
        if (self.agentSource()) |source| {
            var key_buf: [160]u8 = undefined;
            const bytes = (try source.get(arena, try self.agentKey(&key_buf, job_id))) orelse return null;
            var record = try record_json.parseFromSliceLeaky(Record, arena, bytes, .{ .ignore_unknown_fields = true });
            decodeAgentOwner(&record);
            if (owner) |expected| if (!std.mem.eql(u8, record.owner, expected)) return null;
            return .{ .record = try self.hydrateResult(arena, source, record), .prior = bytes };
        }
        const encoded = self.jobs.get(job_id) orelse return null;
        if (owner) |expected| if (!std.mem.eql(u8, self.meta.get(job_id).?.owner, expected)) return null;
        const record = try record_json.parseFromSliceLeaky(Record, arena, try arena.dupe(u8, encoded), .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
        return .{ .record = record, .prior = null };
    }

    fn decodeAgentOwner(record: *Record) void {
        if (std.mem.eql(u8, record.owner, auth_disabled_owner)) {
            record.owner = "";
        } else if (std.mem.startsWith(u8, record.owner, escaped_owner) and (std.mem.eql(u8, record.owner[escaped_owner.len..], auth_disabled_owner) or std.mem.startsWith(u8, record.owner[escaped_owner.len..], escaped_owner))) {
            record.owner = record.owner[escaped_owner.len..];
        }
    }

    /// Keep a row inspectable if its referenced result is missing or corrupt.
    fn hydrateResult(self: *Store, arena: std.mem.Allocator, source: job_state.Persistence, header: Record) !Record {
        if (header.result_parts == 0) return header;
        var record = header;
        record.result = null;
        if (record.result_parts > max_result_bytes / result_chunk_bytes) return record;
        var joined: std.ArrayListUnmanaged(u8) = .empty;
        try joined.ensureTotalCapacityPrecise(arena, @as(usize, record.result_parts) * result_chunk_bytes);
        for (0..record.result_parts) |index| {
            var scratch = std.heap.ArenaAllocator.init(self.alloc);
            defer scratch.deinit();
            const work = scratch.allocator();
            var key_buf: [192]u8 = undefined;
            const chunk_bytes = (try source.get(work, try self.chunkKey(&key_buf, record.job_id, record.result_digest, index))) orelse {
                record.result = null;
                return record;
            };
            const chunk = record_reader.parseFromSliceLeaky(ResultChunk, work, chunk_bytes, .{ .ignore_unknown_fields = true }) catch |err| {
                if (err == error.OutOfMemory) return err;
                record.result = null;
                return record;
            };
            const decoded_len = std.base64.standard.Decoder.calcSizeForSlice(chunk.data) catch {
                record.result = null;
                return record;
            };
            if (decoded_len > result_chunk_bytes) return record;
            const start = joined.items.len;
            try joined.resize(arena, start + decoded_len);
            std.base64.standard.Decoder.decode(joined.items[start..], chunk.data) catch {
                record.result = null;
                return record;
            };
        }
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(joined.items, &digest, .{});
        const hex = std.fmt.bytesToHex(digest, .lower);
        var compact: [43]u8 = undefined;
        const encoded = std.base64.url_safe_no_pad.Encoder.encode(&compact, &digest);
        record.result = if (std.mem.eql(u8, &hex, record.result_digest) or std.mem.eql(u8, encoded, record.result_digest)) joined.items else null;
        return record;
    }

    const AgentPublication = struct {
        source: job_state.Persistence,
        authority: ?job_state.GroupWorkAuthority,
        token: ?job_state.WorkToken,
        term: u64,

        fn compareExchange(self: @This(), key: []const u8, expected: ?[]const u8, bytes: []const u8) !bool {
            if (self.authority) |authority| return authority.publish(self.token orelse return error.NotLeader, key, expected, bytes);
            if (self.token != null) return error.NotLeader;
            return self.source.compareExchange(key, expected, bytes, self.term);
        }
    };

    /// Publish a new revision. Local stores always succeed (or fail with an
    /// IO error). Replicated stores write result chunks first, then the
    /// record with a compare-and-swap on `prior`, fenced by `term`; false
    /// means another writer published first.
    fn publishWithToken(self: *Store, arena: std.mem.Allocator, record: Record, prior: ?[]const u8, term: u64, token: ?job_state.WorkToken) !bool {
        if ((self.work_authority != null) != (token != null)) return error.NotLeader;
        const source = self.agentSource() orelse {
            if (token != null) return error.NotLeader;
            try self.putLocked(record);
            return true;
        };
        const contract = @import("../metadata/job_state.zig");
        if (term == 0 or term != self.replicated_term.load(.acquire)) return error.NotLeader;
        const publication: AgentPublication = .{ .source = source, .authority = self.work_authority, .token = token, .term = term };
        var stored = record;
        if (stored.owner.len == 0) {
            stored.owner = auth_disabled_owner;
        } else if (std.mem.eql(u8, stored.owner, auth_disabled_owner) or std.mem.startsWith(u8, stored.owner, escaped_owner)) {
            stored.owner = try std.mem.concat(arena, u8, &.{ escaped_owner, stored.owner });
        }
        // A request-driven job needs a maintenance visit only at expiry.
        // Keep its explicit poll/advance backoff independent of the due index.
        if (!stored.backgroundEnabled() and !stored.terminal()) stored.maintenance_not_before_ms = stored.expires_at_ms;
        stored.result_parts = 0;
        stored.result_digest = "";
        if (record.result) |result| if (result.len > 2) {
            if (result.len <= result_chunk_bytes) {
                const inline_record = try std.json.Stringify.valueAlloc(arena, stored, .{});
                if (inline_record.len <= contract.max_value_bytes) return self.publishRoot(publication, stored.job_id, inline_record, prior);
            }
            if (result.len > max_result_bytes) return error.AgentJobResultTooLarge;
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(result, &digest, .{});
            var compact: [43]u8 = undefined;
            stored.result_digest = try arena.dupe(u8, std.base64.url_safe_no_pad.Encoder.encode(&compact, &digest));
            stored.result_parts = @intCast(std.math.divCeil(usize, result.len, result_chunk_bytes) catch unreachable);
            stored.result = null;
            const root = try std.json.Stringify.valueAlloc(arena, stored, .{});
            if (root.len > contract.max_value_bytes) return error.AgentJobStateTooLarge;
            var index: usize = 0;
            var offset: usize = 0;
            while (offset < result.len) : (index += 1) {
                var scratch = std.heap.ArenaAllocator.init(self.alloc);
                defer scratch.deinit();
                const work = scratch.allocator();
                const end = @min(result.len, offset + result_chunk_bytes);
                const encoded_len = std.base64.standard.Encoder.calcSize(end - offset);
                const data = try work.alloc(u8, encoded_len);
                _ = std.base64.standard.Encoder.encode(data, result[offset..end]);
                const chunk = try std.json.Stringify.valueAlloc(work, ResultChunk{
                    .owner = stored.owner,
                    .expires_at_ms = stored.expires_at_ms,
                    .data = data,
                }, .{});
                var key_buf: [192]u8 = undefined;
                const key = try self.chunkKey(&key_buf, record.job_id, stored.result_digest, index);
                const existing = try source.get(work, key);
                if (existing) |bytes| {
                    const previous = try record_reader.parseFromSliceLeaky(ResultChunk, work, bytes, .{ .ignore_unknown_fields = true });
                    if (previous.expires_at_ms >= stored.expires_at_ms and std.mem.eql(u8, previous.data, data)) {
                        offset = end;
                        continue;
                    }
                }
                const existing_digest: ?[32]u8 = if (existing) |bytes| contract.digest(bytes) else null;
                if (!try publication.compareExchange(key, if (existing_digest) |*value| value else null, chunk)) return false;
                offset = end;
            }
            return self.publishRoot(publication, stored.job_id, root, prior);
        };
        const encoded = try std.json.Stringify.valueAlloc(arena, stored, .{});
        if (encoded.len > contract.max_value_bytes) return error.AgentJobStateTooLarge;
        return self.publishRoot(publication, stored.job_id, encoded, prior);
    }

    fn publishRoot(self: *Store, publication: AgentPublication, job_id: []const u8, encoded: []const u8, prior: ?[]const u8) !bool {
        const contract = @import("../metadata/job_state.zig");
        var key_buf: [160]u8 = undefined;
        const prior_digest: ?[32]u8 = if (prior) |bytes| contract.digest(bytes) else null;
        return publication.compareExchange(try self.agentKey(&key_buf, job_id), if (prior_digest) |*value| value else null, encoded);
    }

    const Publication = union(enum) { local, compare: struct { expected: ?[]const u8, term: u64 } };
    fn putLocked(self: *Store, record: Record) !void {
        _ = try self.writeLocked(record, .local);
    }
    fn writeLocked(self: *Store, record: Record, publication: Publication) !bool {
        if (publication == .compare) {
            const source = self.replicated orelse return error.DocumentStorageNotConfigured;
            if (publication.compare.term == 0 or publication.compare.term != self.replicated_term.load(.acquire)) return error.DocumentRunLeaseLost;
            const bytes = try std.json.Stringify.valueAlloc(self.alloc, record, .{});
            defer self.alloc.free(bytes);
            var key_buf: [160]u8 = undefined;
            return source.compareExchange(try std.fmt.bufPrint(&key_buf, "documents/{s}", .{record.job_id}), publication.compare.expected, bytes, publication.compare.term);
        }
        const encoded = try std.json.Stringify.valueAlloc(self.alloc, record, .{});
        errdefer self.alloc.free(encoded);
        const owner = try self.alloc.dupe(u8, record.owner);
        errdefer self.alloc.free(owner);
        try self.meta.ensureUnusedCapacity(self.alloc, 1);
        const existing = self.jobs.getKey(record.job_id);
        if (existing == null) try self.job_keys.ensureUnusedCapacity(self.alloc, 1);
        var new_key: ?[]u8 = null;
        defer if (new_key) |key| self.alloc.free(key);
        const stable_key = existing orelse key: {
            try self.jobs.ensureUnusedCapacity(self.alloc, 1);
            new_key = try self.alloc.dupe(u8, record.job_id);
            break :key new_key.?;
        };
        // Finish every fallible cache allocation before durable publication.
        // An IO error can be ambiguous; document runs then refuse admission
        // until reopening reconstructs the authoritative committed record.
        if (publication == .local and (self.opened_store != null or self.runtime != null)) {
            const key = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{ self.keyPrefix(), stable_key });
            defer self.alloc.free(key);
            errdefer if (self.cfg.namespace == .documents) {
                self.document_write_failed = true;
            };
            if (self.opened_store) |opened| try opened.docstore.put(key, encoded);
            if (self.runtime) |runtime| {
                var txn = try runtime.beginWrite();
                errdefer txn.abort();
                try txn.put(key, encoded);
                try txn.commit();
            }
        }
        if (self.jobs.getEntry(stable_key)) |entry| {
            self.alloc.free(entry.value_ptr.*);
            entry.value_ptr.* = encoded;
        } else {
            self.jobs.putAssumeCapacity(stable_key, encoded);
            self.job_keys.appendAssumeCapacity(stable_key);
            new_key = null;
        }
        const slot = self.meta.getOrPutAssumeCapacity(stable_key);
        if (slot.found_existing) self.alloc.free(slot.value_ptr.owner);
        slot.value_ptr.* = .{ .owner = owner, .active = !record.terminal(), .runnable_at = if (record.backgroundEnabled() and !record.terminal()) @max(record.not_before_ms, record.lease_until_ms) else null, .expires_at = @max(record.expires_at_ms, if (record.state == .running) record.lease_until_ms else 0) };
        return true;
    }
};

/// How long an expired agent row waits before deletion is retried while the
/// cluster cannot yet decode job-state deletion.
pub const deletion_retry_ms: u64 = std.time.ms_per_hour;

/// Delete an expired agent row. While some metadata voter cannot decode
/// deletion, push the row's next maintenance check out instead, so the
/// sweep does not revisit it every tick and no tombstone is written.
fn expireReplicatedRow(arena: std.mem.Allocator, publication: Store.AgentPublication, key: []const u8, bytes: []const u8, now: u64) !void {
    const contract = @import("../metadata/job_state.zig");
    const digest = contract.digest(bytes);
    _ = publication.compareExchange(key, &digest, contract.delete_sentinel) catch |err| switch (err) {
        error.TableTopologyProtocolUpgradeRequired => {
            var value = std.json.parseFromSliceLeaky(std.json.Value, arena, bytes, .{ .allocate = .alloc_always }) catch return;
            if (value != .object) return;
            try value.object.put(arena, "maintenance_not_before_ms", .{ .integer = @intCast(@min(now +| deletion_retry_ms, std.math.maxInt(i64))) });
            const deferred = try std.json.Stringify.valueAlloc(arena, value, .{});
            _ = publication.compareExchange(key, &digest, deferred) catch |cas_err| switch (cas_err) {
                error.OutOfMemory, error.NotLeader => return cas_err,
                else => {},
            };
        },
        error.OutOfMemory, error.NotLeader => return err,
        else => {},
    };
}

fn deleteRuntime(runtime: *backend_erased.Store, key: []const u8) !void {
    var txn = try runtime.beginWrite();
    errdefer txn.abort();
    txn.delete(key) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
    try txn.commit();
}

/// Unguessable job identifier from caller-supplied entropy.
pub fn formatJobId(buf: *[36]u8, entropy: [16]u8) []const u8 {
    const hex = std.fmt.bytesToHex(entropy, .lower);
    @memcpy(buf[0..4], "rsj_");
    @memcpy(buf[4..36], &hex);
    return buf[0..36];
}

pub fn validJobId(job_id: []const u8) bool {
    if (job_id.len != 36 or !std.mem.startsWith(u8, job_id, "rsj_")) return false;
    for (job_id[4..]) |c| if (!std.ascii.isHex(c) or std.ascii.isUpper(c)) return false;
    return true;
}

/// Durable jobs persist the request. Reject inline credentials; generators
/// must use `${secret:...}` references, environment fallbacks or server-side
/// connections instead.
pub fn validateRequest(arena: std.mem.Allocator, request: std.json.Value) !void {
    if (request != .object) return error.InvalidResearchAgentRequest;
    if (containsInlineSecret(request)) return error.InlineCredentialNotAllowed;
    _ = arena;
}

fn containsInlineSecret(value: std.json.Value) bool {
    switch (value) {
        .object => |object| {
            var it = object.iterator();
            while (it.next()) |entry| {
                const key = entry.key_ptr.*;
                const sensitive = std.mem.eql(u8, key, "api_key") or std.mem.eql(u8, key, "secret_access_key") or std.mem.eql(u8, key, "session_token") or std.mem.eql(u8, key, "credentials_json");
                if (sensitive and entry.value_ptr.* == .string) {
                    const text = entry.value_ptr.string;
                    if (text.len > 0 and !(std.mem.startsWith(u8, text, "${secret:") or std.mem.startsWith(u8, text, "${env:"))) return true;
                }
                if (containsInlineSecret(entry.value_ptr.*)) return true;
            }
        },
        .array => |array| for (array.items) |item| {
            if (containsInlineSecret(item)) return true;
        },
        else => {},
    }
    return false;
}

/// Normalize a start request: jobs never stream and never ask the user.
pub fn normalizeRequest(arena: std.mem.Allocator, request: std.json.Value) ![]const u8 {
    if (request != .object) return error.InvalidResearchAgentRequest;
    var object = try request.object.clone(arena);
    try object.put(arena, "stream", .{ .bool = false });
    try object.put(arena, "interactive", .{ .bool = false });
    return std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = object }, .{});
}

/// Retain the existing checkpoint diagnostic for a refused model call.
fn jobErrorName(err: anyerror) []const u8 {
    return @errorName(if (err == error.GeneratorConnectionRefused) error.ConnectionRefused else err);
}

/// Errors after which the same pass may succeed if advanced again.
fn transient(err: anyerror) bool {
    return switch (err) {
        // No upstream accepted work when the connection was refused. Keep
        // the last checkpoint so a later explicit advance can retry it.
        error.ConnectionRefused,
        error.GeneratorConnectionRefused,
        error.GeneratorOutboundOverloaded,
        error.RateLimit,
        error.GenerationCapacityUnavailable,
        error.GenerateRequestFailed,
        error.EmptyResponse,
        error.Timeout,
        error.DeadlineExceeded,
        error.Cancelled,
        error.Canceled,
        => true,
        else => false,
    };
}

/// Run up to `max_phases` phases of the stored request and produce the
/// checkpoint to persist. Retryable errors leave the job queued. Other
/// request errors fail the job. Both outcomes carry last_error.
pub fn advance(
    arena: std.mem.Allocator,
    query_runner: research_agent.QueryRunner,
    generator: research_agent.GenerationRunner,
    request_json: []const u8,
    max_phases: usize,
    deadline_ns: ?u64,
) !Outcome {
    const parsed = research_agent.parseRequest(arena, request_json) catch |err| switch (err) {
        else => return .{ .state = .failed, .phase = "plan", .request = request_json, .result = "{}", .last_error = @errorName(err) },
    };
    const current_phase: []const u8 = if (parsed.request.research_state) |state| @tagName(state.phase) else "plan";
    // The stored request's state is server-held, not client-carried.
    const result = research_agent.run(arena, query_runner, generator, parsed, null, .{
        .max_phases = max_phases,
        .deadline_ns = deadline_ns,
        .trusted_state = true,
        .retry_connection_refusal = true,
    }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return if (retrieval_agent.isReadPolicyError(err)) Outcome.denied(current_phase, @errorName(err)) else .{
            .state = if (transient(err)) .queued else .failed,
            .phase = current_phase,
            .request = request_json,
            .result = "{}",
            .last_error = jobErrorName(err),
        },
    };
    var object = parsed.raw;
    const state_json = try std.json.Stringify.valueAlloc(arena, result.research_state, .{ .emit_null_optional_fields = false });
    try object.put(arena, "research_state", try std.json.parseFromSliceLeaky(std.json.Value, arena, state_json, .{ .allocate = .alloc_always }));
    const phase = result.research_state.phase;
    const reason: ?[]const u8 = if (result.incomplete_details) |details| details.reason else null;
    const state: JobState = if (phase == .done)
        .succeeded
    else switch (result.status) {
        .in_progress => .queued,
        .incomplete => if (reason != null and std.mem.eql(u8, reason.?, "deadline")) .queued else .failed,
        .completed => .succeeded,
        .clarification_required, .failed => .failed,
    };
    return .{
        .state = state,
        .phase = @tagName(phase),
        .request = try std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = object }, .{}),
        .result = try std.json.Stringify.valueAlloc(arena, result, .{ .emit_null_optional_fields = false }),
        .last_error = if (state == .failed) reason orelse @tagName(result.status) else null,
    };
}

/// Run up to `max_phases` phases of a claimed job, one phase per pass, and
/// checkpoint after each. Stops early on a terminal or failed phase, on
/// cancellation, or when the attempt is superseded. Always ends with
/// `finish` unless superseded, and returns the latest record.
pub fn advanceClaimed(
    store: *Store,
    arena: std.mem.Allocator,
    query_runner: research_agent.QueryRunner,
    generator: research_agent.GenerationRunner,
    claimed: Record,
    max_phases: usize,
    deadline_ns: ?u64,
    lease_ms: u64,
) !Record {
    var current = claimed;
    var phase: usize = 0;
    while (true) : (phase += 1) {
        const completed = try advance(arena, query_runner, generator, current.request, 1, deadline_ns);
        var outcome = try completed.forRelease(query_runner);
        if (outcome.state == .queued and outcome.last_error != null) {
            // A failed phase produced no result. Release the lease and keep
            // the last completed checkpoint for the next explicit advance.
            outcome.result = current.result orelse outcome.result;
            return store.finish(arena, claimed, outcome);
        }
        const expired = if (deadline_ns) |deadline| platform_time.monotonicNs() >= deadline else false;
        const last = phase + 1 >= max_phases or outcome.state != .queued or expired;
        if (last) return store.finish(arena, claimed, outcome);
        current = (try store.checkpoint(arena, claimed, outcome, lease_ms)) orelse
            return store.finish(arena, claimed, try outcome.forRelease(query_runner));
        if (current.terminal()) return current;
        // All researchers have joined and the next claim will resume from
        // this checkpoint. Prior phases can no longer be replayed.
        generator.checkpointSaved();
    }
}

/// Run a claimed retrieval job in one pass. The stored request is a
/// non-streaming retrieval agent request; its result is the
/// RetrievalAgentResult JSON. Transient upstream failures leave the job
/// queued for the next pass; anything else is terminal.
pub fn advanceRetrievalClaimed(
    store: *Store,
    arena: std.mem.Allocator,
    query_runner: research_agent.QueryRunner,
    generator: research_agent.GenerationRunner,
    claimed: Record,
) !Record {
    const Silent = struct {
        fn emit(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) anyerror!void {}
    };
    var token: u8 = 0;
    const outcome: Outcome = if (retrieval_agent.executeWithEventSink(arena, query_runner, generator, claimed.request, .{
        .sse_only = true,
        .ptr = &token,
        .emit_json_fn = Silent.emit,
    })) |response| .{
        .state = .succeeded,
        .phase = "done",
        .request = claimed.request,
        .result = response.body,
    } else |err| switch (err) {
        error.OutOfMemory => return err,
        else => if (retrieval_agent.isReadPolicyError(err)) Outcome.denied("retrieve", @errorName(err)) else .{
            .state = if (transient(err)) .queued else .failed,
            .phase = "retrieve",
            .request = claimed.request,
            .result = claimed.result orelse "{}",
            .last_error = jobErrorName(err),
        },
    };
    return store.finish(arena, claimed, try outcome.forRelease(query_runner));
}

/// Public ResearchJob JSON for a record. The stored request is not exposed.
pub fn jobJson(arena: std.mem.Allocator, record: Record) ![]const u8 {
    var object = std.json.ObjectMap.empty;
    try object.put(arena, "job_id", .{ .string = record.job_id });
    try object.put(arena, "state", .{ .string = @tagName(record.state) });
    try object.put(arena, "phase", .{ .string = record.phase });
    try object.put(arena, "query", .{ .string = record.query });
    try object.put(arena, "advances", .{ .integer = @intCast(record.advances) });
    try object.put(arena, "cancel_requested", .{ .bool = record.cancel_requested });
    if (record.last_error) |message| try object.put(arena, "last_error", .{ .string = message });
    try object.put(arena, "created_at_ms", .{ .integer = @intCast(record.created_at_ms) });
    try object.put(arena, "updated_at_ms", .{ .integer = @intCast(record.updated_at_ms) });
    try object.put(arena, "expires_at_ms", .{ .integer = @intCast(record.expires_at_ms) });
    if (record.result) |result| if (result.len > 2) {
        const value = std.json.parseFromSliceLeaky(std.json.Value, arena, result, .{ .allocate = .alloc_always }) catch null;
        if (value) |v| try object.put(arena, "result", v);
    };
    return std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = object }, .{});
}

pub fn nowMillis() u64 {
    return @divTrunc(platform_time.realtimeNs(), std.time.ns_per_ms);
}

/// Waiters yield the CPU after a brief spin instead of busy-spinning while
/// another operation writes a record to disk.
fn lock(mutex: *std.atomic.Mutex) void {
    platform_sync.lockYielding(mutex);
}

test "research job store scopes jobs to their owner and fences attempts" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{ .max_active_per_owner = 2 });
    defer store.deinit();
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();

    const created = try store.create(alloc, "rsj_a", "alice", "q", "{\"query\":\"q\"}");
    alloc.free(created);
    try std.testing.expect((try store.load(arena, "rsj_a", "mallory")) == null);
    try std.testing.expectEqual(JobState.queued, (try store.load(arena, "rsj_a", "alice")).?.state);

    const first = (try store.begin(arena, "rsj_a", "alice", 60_000)).?.started;
    try std.testing.expectEqual(@as(u64, 1), first.attempt);
    // A concurrent advance sees the lease.
    try std.testing.expect((try store.begin(arena, "rsj_a", "alice", 60_000)).? == .busy);
    const done = try store.finish(arena, first, .{ .state = .queued, .phase = "research", .request = "{\"query\":\"q\",\"research_state\":{\"phase\":\"research\"}}", .result = "{}" });
    try std.testing.expectEqual(JobState.queued, done.state);
    try std.testing.expectEqualStrings("research", done.phase);
    try std.testing.expectEqual(@as(u64, 1), done.advances);

    // An expired lease is superseded and the late checkpoint is discarded.
    const stale = (try store.begin(arena, "rsj_a", "alice", 0)).?.started;
    const fresh = (try store.begin(arena, "rsj_a", "alice", 60_000)).?.started;
    try std.testing.expectEqual(stale.attempt + 1, fresh.attempt);
    const discarded = try store.finish(arena, stale, .{ .state = .succeeded, .phase = "done", .request = "{}", .result = "{}" });
    try std.testing.expectEqual(JobState.running, discarded.state);

    // Cancellation during a pass wins over a non-terminal checkpoint.
    _ = (try store.requestCancel(arena, "rsj_a", "alice")).?;
    const cancelled = try store.finish(arena, fresh, .{ .state = .queued, .phase = "reflect", .request = "{}", .result = "{}" });
    try std.testing.expectEqual(JobState.cancelled, cancelled.state);
    try std.testing.expect((try store.begin(arena, "rsj_a", "alice", 60_000)).? == .terminal);

    // Active-job quota per owner.
    alloc.free(try store.create(alloc, "rsj_b", "alice", "q", "{}"));
    alloc.free(try store.create(alloc, "rsj_c", "alice", "q", "{}"));
    try std.testing.expectError(error.TooManyActiveJobs, store.create(alloc, "rsj_d", "alice", "q", "{}"));
    alloc.free(try store.create(alloc, "rsj_e", "bob", "q", "{}"));
}

test "research job requests reject inline credentials and ids are well formed" {
    var arena_impl = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const inline_key = try std.json.parseFromSliceLeaky(std.json.Value, arena, "{\"generator\":{\"provider\":\"openai\",\"api_key\":\"sk-live\"}}", .{});
    try std.testing.expectError(error.InlineCredentialNotAllowed, validateRequest(arena, inline_key));
    const nested = try std.json.parseFromSliceLeaky(std.json.Value, arena, "{\"tools\":{\"web_search_config\":{\"provider\":\"exa\",\"api_key\":\"k\"}}}", .{});
    try std.testing.expectError(error.InlineCredentialNotAllowed, validateRequest(arena, nested));
    const referenced = try std.json.parseFromSliceLeaky(std.json.Value, arena, "{\"generator\":{\"provider\":\"openai\",\"api_key\":\"${secret:openai.key}\"}}", .{});
    try validateRequest(arena, referenced);
    var buf: [36]u8 = undefined;
    const id = formatJobId(&buf, @as([16]u8, @splat(0xab)));
    try std.testing.expect(validJobId(id));
    try std.testing.expect(!validJobId("rsj_../../etc"));
}

test "research job store survives reopen and recovers interrupted attempts" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const pid: u64 = @intCast(std.posix.system.getpid());
    const db_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/research-jobs-{d}-{x}", .{ tmp.sub_path, pid, std.testing.random_seed });
    defer alloc.free(db_path);
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    {
        var store = Store.init(alloc, .{});
        defer store.deinit();
        const opened = try alloc.create(OpenedStore);
        opened.* = try OpenedStore.open(alloc, db_path);
        try store.attachOpenedStore(opened);
        alloc.free(try store.createWithAttribution(alloc, "rsj_x", "alice", "q", "{\"query\":\"q\"}", .{ .principal = "alice", .tenant = "acme", .project = "search", .read_scope = @as([32]u8, @splat(7)) }));
        _ = (try store.begin(arena, "rsj_x", "alice", 60_000)).?.started;
    }
    var store = Store.init(alloc, .{});
    defer store.deinit();
    const opened = try alloc.create(OpenedStore);
    opened.* = try OpenedStore.open(alloc, db_path);
    try store.attachOpenedStore(opened);
    const recovered = (try store.load(arena, "rsj_x", "alice")).?;
    try std.testing.expectEqual(JobState.queued, recovered.state);
    try std.testing.expectEqualStrings("recovered_interrupted_attempt", recovered.last_error.?);
    try std.testing.expect(recovered.attribution.?.matches(.{ .principal = "alice", .tenant = "acme", .project = "search", .read_scope = @as([32]u8, @splat(7)) }));
    try std.testing.expect(!recovered.attribution.?.matches(.{ .principal = "alice", .tenant = "other", .project = "search", .read_scope = @as([32]u8, @splat(7)) }));
    try std.testing.expect(!recovered.attribution.?.matches(.{ .principal = "alice", .tenant = "acme", .project = "search", .read_scope = @as([32]u8, @splat(8)) }));
    try std.testing.expect(!recovered.attribution.?.matches(.{ .principal = "alice", .tenant = "acme", .project = "search" }));
    try std.testing.expectEqual(@as(u64, 1), recovered.attempt);
}

test "research job queries are stored on a UTF-8 boundary and quotas use cached metadata" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{ .max_active_per_owner = 1 });
    defer store.deinit();
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    // 4095 ASCII bytes then a multibyte code point across the 4096 limit.
    const query = try std.mem.concat(arena, u8, &.{ z17RepeatString("q", 4095), "\u{1f600}" });
    alloc.free(try store.create(alloc, "rsj_u", "alice", query, "{}"));
    const record = (try store.load(arena, "rsj_u", "alice")).?;
    try std.testing.expect(std.unicode.utf8ValidateSlice(record.query));
    try std.testing.expectError(error.TooManyActiveJobs, store.create(alloc, "rsj_v", "alice", "q", "{}"));
    // A terminal job no longer counts against the quota.
    _ = (try store.requestCancel(arena, "rsj_u", "alice")).?;
    alloc.free(try store.create(alloc, "rsj_v", "alice", "q", "{}"));
}

test "research job cleanup removes records that no longer parse" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();
    alloc.free(try store.create(alloc, "rsj_bad", "alice", "q", "{}"));
    const slot = store.jobs.getPtr("rsj_bad").?;
    alloc.free(slot.*);
    slot.* = try alloc.dupe(u8, "{\"job_id\":\"rsj_bad\",\"owner\":\"\xe4\"");
    store.cleanupExpiredJobs();
    try std.testing.expect(!store.jobs.contains("rsj_bad"));
    try std.testing.expect(!store.meta.contains("rsj_bad"));
}

test "research job cancellation wins over a terminal outcome of the running attempt" {
    const alloc = std.testing.allocator;
    var store = Store.init(alloc, .{});
    defer store.deinit();
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    alloc.free(try store.create(alloc, "rsj_c", "alice", "q", "{}"));
    const claimed = (try store.begin(arena, "rsj_c", "alice", 60_000)).?.started;
    const cancelled = (try store.requestCancel(arena, "rsj_c", "alice")).?;
    try std.testing.expect(cancelled.cancel_requested);
    const final = try store.finish(arena, claimed, .{ .state = .succeeded, .phase = "done", .request = "{}", .result = "{}" });
    try std.testing.expectEqual(JobState.cancelled, final.state);
    try std.testing.expectEqualStrings("{}", final.result.?);
}

fn z17RepeatString(comptime bytes: []const u8, comptime repetitions: usize) *const [bytes.len * repetitions:0]u8 {
    const result = comptime blk: {
        @setEvalBranchQuota(@intCast(@min(std.math.maxInt(u32), 100000 +| (repetitions *| 16))));
        var repeated: [bytes.len * repetitions:0]u8 = undefined;
        for (0..repetitions) |i| @memcpy(repeated[i * bytes.len ..][0..bytes.len], bytes);
        repeated[bytes.len * repetitions] = 0;
        break :blk repeated;
    };
    return &result;
}

test "research job retrieval namespace never recovers research records from a shared root" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const pid: u64 = @intCast(std.posix.system.getpid());
    const db_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/agent-jobs-{d}-{x}", .{ tmp.sub_path, pid, std.testing.random_seed });
    defer alloc.free(db_path);
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    {
        var research = Store.init(alloc, .{});
        defer research.deinit();
        const opened = try alloc.create(OpenedStore);
        opened.* = try OpenedStore.open(alloc, db_path);
        try research.attachOpenedStore(opened);
        alloc.free(try research.create(alloc, "rsj_research", "alice", "q", "{\"query\":\"q\"}"));
    }
    var retrieval = Store.init(alloc, .{ .namespace = .retrieval });
    defer retrieval.deinit();
    const opened = try alloc.create(OpenedStore);
    opened.* = try OpenedStore.open(alloc, db_path);
    try retrieval.attachOpenedStore(opened);
    try std.testing.expect((try retrieval.load(arena, "rsj_research", "alice")) == null);
    alloc.free(try retrieval.create(alloc, "rsj_retrieval", "alice", "q", "{\"query\":\"q\",\"queries\":[{\"table\":\"docs\"}]}"));
    try std.testing.expectEqual(JobState.queued, (try retrieval.load(arena, "rsj_retrieval", "alice")).?.state);
    try std.testing.expect((try retrieval.load(arena, "rsj_retrieval", "mallory")) == null);
}

test "research job replicated store fences a superseded leader, chunks results and tracks owners" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/agent-replicated", .{tmp.sub_path});
    defer a.free(path);
    var backend_owner = try OpenedStore.open(a, path);
    defer backend_owner.deinit();
    const Backend = @import("document_run_storage.zig").SharedJobStateTestBackend;
    var backend = Backend{ .store = backend_owner.docstore };
    var arena_impl = std.heap.ArenaAllocator.init(a);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();

    var old_leader = Store.init(a, .{});
    defer old_leader.deinit();
    try old_leader.attachReplicated(backend.capability());
    // Unprepared replicated stores cannot publish.
    try std.testing.expectError(error.NotLeader, old_leader.create(a, "rsj_unprepared", "alice", "q", "{}"));
    try old_leader.prepareReplicatedLeadership(1);

    const delegation: Delegation = .{ .principal = "api-key:k1", .username = "alice", .instance = "00", .tables = &.{"docs"} };
    a.free(try old_leader.createDelegated(a, "rsj_handoff", "alice", "q", "{\"query\":\"q\"}", null, delegation));
    try std.testing.expectError(error.JobExists, old_leader.create(a, "rsj_handoff", "alice", "q", "{}"));
    const claimed = (try old_leader.begin(arena, "rsj_handoff", "alice", 60_000)).?.started;
    try std.testing.expectEqual(@as(u64, 1), claimed.lease_term);

    // Leadership moves. The old leader's late outcome is rejected by the
    // authority, and its live lease is void for the new term.
    backend.term = 2;
    var new_leader = Store.init(a, .{});
    defer new_leader.deinit();
    try new_leader.attachReplicated(backend.capability());
    try new_leader.prepareReplicatedLeadership(2);
    try std.testing.expectError(error.NotLeader, old_leader.finish(arena, claimed, .{ .state = .succeeded, .phase = "done", .request = claimed.request, .result = "{\"stale\":true}" }));
    const due = (try new_leader.nextDue(arena)).?;
    try std.testing.expectEqualStrings("rsj_handoff", due.job_id);
    try std.testing.expectEqualStrings("api-key:k1", due.delegation.?.principal);
    const reclaimed = (try new_leader.begin(arena, "rsj_handoff", "alice", 60_000)).?.started;
    try std.testing.expectEqual(@as(u64, 2), reclaimed.attempt);

    // A transient failure backs off instead of spinning.
    const backed_off = try new_leader.finish(arena, reclaimed, .{ .state = .queued, .phase = "plan", .request = reclaimed.request, .result = "{}", .last_error = "RateLimit" });
    try std.testing.expect(backed_off.not_before_ms > nowMillis());

    // A result larger than one metadata value round-trips through chunks.
    try std.testing.expect((try new_leader.beginAt(arena, "rsj_handoff", "alice", 60_000, backed_off.not_before_ms - 1)).? == .busy);
    const third = (try new_leader.beginAt(arena, "rsj_handoff", "alice", 60_000, backed_off.not_before_ms)).?.started;
    const large = try arena.alloc(u8, result_chunk_bytes * 2 + 17);
    @memset(large, 'x');
    large[0] = '"';
    large[large.len - 1] = '"';
    _ = try new_leader.finish(arena, third, .{ .state = .succeeded, .phase = "done", .request = third.request, .result = large });
    const loaded = (try new_leader.load(arena, "rsj_handoff", "alice")).?;
    try std.testing.expectEqual(JobState.succeeded, loaded.state);
    try std.testing.expectEqual(@as(u32, 3), loaded.result_parts);
    try std.testing.expectEqualSlices(u8, large, loaded.result.?);
    try std.testing.expect((try new_leader.load(arena, "rsj_handoff", "mallory")) == null);

    // Losing the root CAS after writing a different generation must leave
    // the committed checkpoint readable, including all of its original chunks.
    var stale = loaded;
    const alternate = try arena.dupe(u8, large);
    alternate[1] = 'y';
    stale.result = alternate;
    try std.testing.expect(!try new_leader.publishWithToken(arena, stale, "stale root", 2, null));
    try std.testing.expectEqualSlices(u8, large, (try new_leader.load(arena, loaded.job_id, "alice")).?.result.?);

    a.free(try new_leader.create(a, "rsj_oversized", "alice", "q", "{}"));
    const oversized = (try new_leader.begin(arena, "rsj_oversized", "alice", 60000)).?.started;
    const failed = try new_leader.finish(arena, oversized, .{ .state = .succeeded, .phase = "done", .request = "{}", .result = try arena.alloc(u8, max_result_bytes + 1) });
    try std.testing.expectEqual(JobState.failed, failed.state);
    try std.testing.expectEqualStrings("AgentJobResultTooLarge", failed.last_error.?);

    // An auth-disabled owner is stored under a service owner and read back.
    a.free(try new_leader.create(a, "rsj_anonymous", "", "q", "{}"));
    try std.testing.expectEqualStrings("", (try new_leader.load(arena, "rsj_anonymous", "")).?.owner);
    a.free(try new_leader.create(a, "rsj_named", auth_disabled_owner, "q", "{}"));
    try std.testing.expect((try new_leader.load(arena, "rsj_named", "")) == null);
    try std.testing.expectEqualStrings(auth_disabled_owner, (try new_leader.load(arena, "rsj_named", auth_disabled_owner)).?.owner);
}

test "research job replicated rows are deleted at expiry, or deferred while deletion is unsupported" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/agent-expiry", .{tmp.sub_path});
    defer a.free(path);
    var backend_owner = try OpenedStore.open(a, path);
    defer backend_owner.deinit();
    var backend = @import("document_run_storage.zig").SharedJobStateTestBackend{ .store = backend_owner.docstore };
    var arena_impl = std.heap.ArenaAllocator.init(a);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var store = Store.init(a, .{ .namespace = .retrieval, .retention_ms = 60_000 });
    defer store.deinit();
    try store.attachReplicated(backend.capability());
    try store.prepareReplicatedLeadership(1);
    a.free(try store.create(a, "rsj_expiring", "alice", "q", "{}"));
    // An abandoned queued job must release its active quota at expiry.
    const expires = (try store.loadForDriver(arena, "rsj_expiring")).?.expires_at_ms;
    try std.testing.expectEqual(@as(usize, 0), (try store.dueReplicated(arena, expires, 8)).len);
    try std.testing.expect((try store.load(arena, "rsj_expiring", "alice")) == null);
    // The row is gone from the authority, not replaced by a marker.
    try std.testing.expect((try backend.capability().get(arena, agent_retrieval_prefix ++ "rsj_expiring")) == null);

    // While some voter cannot decode deletion, the row is kept and its next
    // maintenance check is pushed out instead of being revisited every tick.
    backend.deletions_unsupported = true;
    a.free(try store.create(a, "rsj_deferred", "alice", "q", "{}"));
    const cancelled = (try store.requestCancel(arena, "rsj_deferred", "alice")).?;
    try std.testing.expectEqual(@as(usize, 0), (try store.dueReplicated(arena, cancelled.expires_at_ms, 8)).len);
    const kept = (try store.loadForDriver(arena, "rsj_deferred")).?;
    try std.testing.expectEqual(cancelled.expires_at_ms + deletion_retry_ms, kept.maintenance_not_before_ms);
    backend.deletions_unsupported = false;
    try std.testing.expectEqual(@as(usize, 0), (try store.dueReplicated(arena, kept.maintenance_not_before_ms - 1, 8)).len);
    try std.testing.expect((try store.loadForDriver(arena, "rsj_deferred")) != null);
    try std.testing.expectEqual(@as(usize, 0), (try store.dueReplicated(arena, kept.maintenance_not_before_ms, 8)).len);
    try std.testing.expect((try store.loadForDriver(arena, "rsj_deferred")) == null);

    // Retrieval rows never surface through the research namespace.
    var research = Store.init(a, .{});
    defer research.deinit();
    try research.attachReplicated(backend.capability());
    try research.prepareReplicatedLeadership(1);
    a.free(try store.create(a, "rsj_live", "alice", "q", "{}"));
    try std.testing.expect((try research.load(arena, "rsj_live", "alice")) == null);
    const batch = try store.dueReplicated(arena, nowMillis(), 8);
    try std.testing.expectEqual(@as(usize, 1), batch.len);
    try std.testing.expectEqualStrings("rsj_live", batch[0].job_id);
}

test "research job local driver selects only delegated jobs past their backoff" {
    const a = std.testing.allocator;
    var arena_impl = std.heap.ArenaAllocator.init(a);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var store = Store.init(a, .{});
    defer store.deinit();
    const delegation: Delegation = .{ .principal = "basic:alice", .username = "alice", .tables = &.{"docs"} };
    a.free(try store.createDelegated(a, "rsj_driven", "alice", "q", "{}", null, delegation));
    a.free(try store.create(a, "rsj_polled", "alice", "q", "{}"));
    a.free(try store.createDelegated(a, "rsj_waiting", "alice", "q", "{}", null, delegation));
    const claimed = (try store.begin(arena, "rsj_waiting", "alice", 60_000)).?.started;
    _ = try store.finish(arena, claimed, .{ .state = .queued, .phase = "plan", .request = "{}", .result = "{}", .last_error = "RateLimit" });
    const runnable = try store.runnableLocal(arena, nowMillis(), 8);
    try std.testing.expectEqual(@as(usize, 1), runnable.len);
    try std.testing.expectEqualStrings("rsj_driven", runnable[0].job_id);
    try std.testing.expectEqual(@as(u64, 5_000), retryBackoffMs(0));
    try std.testing.expectEqual(@as(u64, 10 * std.time.ms_per_min), retryBackoffMs(30));
}

test "research job retry budget counts consecutive background failures" {
    const a = std.testing.allocator;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const arena = scratch.allocator();
    var store = Store.init(a, .{});
    defer store.deinit();
    const failure: Outcome = .{ .state = .queued, .phase = "plan", .request = "{}", .result = "{}", .last_error = "RateLimit" };
    const progress: Outcome = .{ .state = .queued, .phase = "research", .request = "{}", .result = "{}" };
    const id = "rsj_retry";
    a.free(try store.createDelegated(a, id, "alice", "q", "{}", null, .{ .principal = "basic:alice" }));
    for (0..max_attempts) |_| {
        const claimed = (try store.begin(arena, id, "alice", 60000)).?.started;
        _ = try store.finish(arena, claimed, progress);
    }
    const first = (try store.begin(arena, id, "alice", 60000)).?.started;
    const backed_off = try store.finish(arena, first, failure);
    try std.testing.expectEqual(JobState.queued, backed_off.state);
    try std.testing.expectEqual(retryBackoffMs(0), backed_off.not_before_ms - backed_off.updated_at_ms);
    const second = (try store.beginAt(arena, id, "alice", 60000, backed_off.not_before_ms)).?.started;
    _ = try store.checkpoint(arena, second, progress, 60000);
    try std.testing.expectEqual(@as(u32, 1), (try store.finish(arena, second, failure)).consecutive_failures);
    for (1..max_attempts) |_| {
        const due = (try store.load(arena, id, "alice")).?.not_before_ms;
        const claimed = (try store.beginAt(arena, id, "alice", 60000, due)).?.started;
        _ = try store.finish(arena, claimed, failure);
    }
    try std.testing.expectEqual(JobState.failed, (try store.load(arena, id, "alice")).?.state);

    // A synchronous call retains its scope but only its caller can start it.
    a.free(try store.createDelegated(a, "rsj_sync", "alice", "q", "{}", null, .{ .principal = "basic:alice", .background = false }));
    try std.testing.expectEqual(@as(usize, 0), (try store.runnableLocal(arena, nowMillis(), 8)).len);
    const sync = (try store.begin(arena, "rsj_sync", "alice", 60000)).?.started;
    const retryable = try store.finish(arena, sync, failure);
    try std.testing.expectEqual(@as(u64, 0), retryable.not_before_ms);
}

test "research job admission receipt allocation failure leaves no queued job" {
    var store = Store.init(std.testing.allocator, .{});
    defer store.deinit();
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    try std.testing.expectError(error.OutOfMemory, store.create(failing.allocator(), "rsj_receipt", "alice", "q", "{}"));
    try std.testing.expect(!store.jobs.contains("rsj_receipt"));
}
