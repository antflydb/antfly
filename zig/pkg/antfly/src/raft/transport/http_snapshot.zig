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
const builtin = @import("builtin");
const raft_engine = @import("raft_engine");
const platform_sync = @import("antfly_platform").sync;
const common_http = @import("../../common/http/mod.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const threaded_io_limits = @import("antfly_runtime_fs").threaded_io_limits;
const common = @import("http_common.zig");
const http_server = @import("http_server.zig");
const routes = @import("routes.zig");
const snapshot_transfer = @import("snapshot_transfer.zig");
const snapshot_files = @import("../../storage/snapshot_files.zig");
const mapped_fetch = builtin.os.tag != .windows and builtin.os.tag != .wasi and builtin.os.tag != .freestanding;
const managed_peer = @import("managed_snapshot_peer.zig");
const CheckpointOffer = @import("managed_cohort.zig").CheckpointOffer;
const cohort_snapshot = @import("../../data/storage/managed_apply_snapshot.zig");

pub const default_max_snapshot_bytes = 1 << 30;

pub const HttpSnapshotConfig = struct {
    managed_peer_authority: ?managed_peer.Authority = null,
    /// Exclusive sender capacity borrowed from the enclosing runtime owner.
    sender_io: ?std.Io = null,
    root_dir: []const u8,
    chunk_size: usize = snapshot_transfer.max_chunk_bytes,
    /// Bounded request fan-out for v2 payload chunks. Executors that do not
    /// explicitly advertise concurrent safety remain serialized.
    max_parallel_chunks: usize = 8,
    /// Per-request idle/transport ceiling. The complete transfer is also
    /// fenced by transfer_timeout_ms so successful chunks cannot reset the
    /// operation budget indefinitely.
    request_timeout_ms: u32 = 30_000,
    transfer_timeout_ms: u32 = 5 * 60_000,
    legacy_max_snapshot_bytes: usize = 8 * 1024 * 1024,
    /// Common request/response ceiling for the non-streaming v1 envelope. The
    /// default matches StdHttpExecutorConfig.max_response_bytes so a snapshot
    /// accepted by a default host is fetchable by another default host.
    legacy_fallback_max_request_bytes: usize = 4 * 1024 * 1024,
    max_snapshot_bytes: usize = default_max_snapshot_bytes,
    /// Aggregate logical bytes reserved by local download artifacts. This is
    /// separate from Raft's retained-snapshot admission because a verified
    /// read-only mapping continues to consume filesystem capacity until its
    /// final Raft reference is released.
    max_staging_bytes: usize = 2 << 30,
    /// Snapshot publication runs outside the MultiRaft progress loop. These
    /// bounds include queued and active jobs, so an unavailable peer cannot
    /// retain unbounded snapshot memory or monopolize the send lane.
    async_send_worker_count: u32 = 2,
    async_send_queue_max: usize = 16,
    async_send_queue_max_per_peer: usize = 2,
    async_send_max_bytes: usize = 2 << 30,
    async_send_max_attempts: u32 = 8,
    async_send_retry_base_ms: u64 = 100,
    async_send_retry_max_ms: u64 = 5_000,
};

pub const max_parallel_chunk_workers: usize = 32;

const snapshot_fetch_staging_prefix = ".antfly-snapshot-fetch-";
const snapshot_fetch_staging_suffix = ".part";

/// The snapshot root is an exclusive host resource. On construction no local
/// transfer can still own one of these private artifacts, so every matching
/// file is crash residue and may be removed before new admissions begin.
fn scavengeFetchArtifacts(
    io: std.Io,
    root_dir: []const u8,
) !void {
    try fs_paths.createDirPathPortable(io, root_dir);
    var dir = try std.Io.Dir.cwd().openDir(io, root_dir, .{ .iterate = true });
    defer dir.close(io);
    var deleted = false;
    var iterator = dir.iterate();
    while (try iterator.next(io)) |entry| {
        if (entry.kind != .file or
            !std.mem.startsWith(u8, entry.name, snapshot_fetch_staging_prefix) or
            !std.mem.endsWith(u8, entry.name, snapshot_fetch_staging_suffix))
            continue;
        dir.deleteFile(io, entry.name) catch |err| switch (err) {
            error.FileNotFound => continue,
            else => return err,
        };
        deleted = true;
    }
    if (deleted) try fs_paths.syncDirPortable(io, root_dir);
}

const MappedFetchOwner = struct {
    alloc: std.mem.Allocator,
    mapped: []align(std.heap.page_size_min) u8,
    staging_budget: *SnapshotStagingBudget,
    reserved_bytes: usize,

    fn release(ptr: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        std.posix.munmap(self.mapped);
        self.staging_budget.release(self.reserved_bytes);
        self.staging_budget.releaseRef();
        const alloc = self.alloc;
        alloc.destroy(self);
    }
};

const SnapshotStagingBudget = struct {
    alloc: std.mem.Allocator,
    limit: usize,
    references: std.atomic.Value(usize) = .init(1),
    reserved: std.atomic.Value(usize) = .init(0),

    fn retain(self: *@This()) void {
        const previous = self.references.fetchAdd(1, .monotonic);
        if (previous == std.math.maxInt(usize))
            @panic("snapshot staging budget reference count overflow");
    }

    fn releaseRef(self: *@This()) void {
        const previous = self.references.fetchSub(1, .acq_rel);
        std.debug.assert(previous > 0);
        if (previous != 1) return;
        std.debug.assert(self.reserved.load(.acquire) == 0);
        self.alloc.destroy(self);
    }

    fn reserve(self: *@This(), bytes: usize) !void {
        if (bytes > self.limit) return error.SnapshotStagingBackpressure;
        var current = self.reserved.load(.acquire);
        while (true) {
            if (current > self.limit - bytes)
                return error.SnapshotStagingBackpressure;
            if (self.reserved.cmpxchgWeak(
                current,
                current + bytes,
                .acq_rel,
                .acquire,
            )) |observed| {
                current = observed;
                continue;
            }
            return;
        }
    }

    fn release(self: *@This(), bytes: usize) void {
        if (bytes == 0) return;
        const previous = self.reserved.fetchSub(bytes, .acq_rel);
        std.debug.assert(previous >= bytes);
    }
};

pub const SnapshotTargetResolver = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        resolve_upload_uri: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            node_id: u64,
            snapshot_id: []const u8,
        ) anyerror![]u8,
        resolve_base_uri: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            node_id: u64,
        ) anyerror![]u8 = null,
    };

    pub fn resolveUploadUri(
        self: SnapshotTargetResolver,
        alloc: std.mem.Allocator,
        group_id: u64,
        node_id: u64,
        snapshot_id: []const u8,
    ) ![]u8 {
        return try self.vtable.resolve_upload_uri(self.ptr, alloc, group_id, node_id, snapshot_id);
    }

    pub fn resolveBaseUri(
        self: SnapshotTargetResolver,
        alloc: std.mem.Allocator,
        group_id: u64,
        node_id: u64,
    ) ![]u8 {
        const resolve = self.vtable.resolve_base_uri orelse return error.SnapshotCapabilityEndpointUnavailable;
        return try resolve(self.ptr, alloc, group_id, node_id);
    }
};

pub const SnapshotFetch = struct {
    group_id: u64,
    snapshot_id: []const u8,
    uri: []const u8,
};

pub const AsyncSnapshotSendMetricsSnapshot = struct {
    enqueued: u64 = 0,
    failed: u64 = 0,
    retried: u64 = 0,
    dropped: u64 = 0,
    deduplicated: u64 = 0,
    queue_full: u64 = 0,
    peer_queue_full: u64 = 0,
    admission_deferred: u64 = 0,
    reservation_rollbacks: u64 = 0,
    completions_delivered: u64 = 0,
    completions_failed: u64 = 0,
    cancelled: u64 = 0,
    pending: usize = 0,
    pending_bytes: usize = 0,
    reserved: usize = 0,
    reserved_bytes: usize = 0,
    pending_completions: usize = 0,
};

const AsyncSnapshotSendMetrics = struct {
    enqueued: std.atomic.Value(u64) = .init(0),
    failed: std.atomic.Value(u64) = .init(0),
    retried: std.atomic.Value(u64) = .init(0),
    dropped: std.atomic.Value(u64) = .init(0),
    deduplicated: std.atomic.Value(u64) = .init(0),
    queue_full: std.atomic.Value(u64) = .init(0),
    peer_queue_full: std.atomic.Value(u64) = .init(0),
    admission_deferred: std.atomic.Value(u64) = .init(0),
    reservation_rollbacks: std.atomic.Value(u64) = .init(0),
    completions_delivered: std.atomic.Value(u64) = .init(0),
    completions_failed: std.atomic.Value(u64) = .init(0),
    cancelled: std.atomic.Value(u64) = .init(0),
};

pub const HttpSnapshotTransport = struct {
    const SenderState = enum {
        stopped,
        starting,
        running,
        closing,
    };

    const QueuedSnapshot = struct {
        group_id: u64,
        incarnation: u64,
        from: u64,
        to: u64,
        term: u64,
        attempt_generation: u64,
        snapshot: raft_engine.core.types.Snapshot,
        locator_snapshot_id: ?[]u8 = null,
        locator_uri: ?[]u8 = null,
        locator_format: raft_engine.runtime.snapshot_transport_iface.SnapshotArtifactFormat = .unknown,
        attempts: u32 = 0,
        not_before_ms: u64 = 0,
        /// Owned by the job from enqueue through terminal completion. Keeping
        /// cancellation in the published job state makes shutdown atomic with
        /// worker activation; there is no stack-local pointer to install after
        /// a worker has become visible.
        cancellation: common.RequestCancellation = .{},
        /// Set under send_mutex when the runtime relinquishes this exact
        /// attempt. Workers must release ownership without retry/completion.
        runtime_cancelled: bool = false,

        fn init(
            alloc: std.mem.Allocator,
            req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
        ) !QueuedSnapshot {
            var snapshot = try req.snapshot.clone(alloc);
            errdefer snapshot.deinit(alloc);
            const snapshot_id = if (req.locator) |locator| try alloc.dupe(u8, locator.snapshot_id) else null;
            errdefer if (snapshot_id) |value| alloc.free(value);
            const uri = if (req.locator) |locator| try alloc.dupe(u8, locator.uri) else null;
            return .{
                .group_id = req.group_id,
                .incarnation = req.incarnation,
                .from = req.from,
                .to = req.to,
                .term = req.term,
                .attempt_generation = req.attempt_generation,
                .snapshot = snapshot,
                .locator_snapshot_id = snapshot_id,
                .locator_uri = uri,
                .locator_format = if (req.locator) |locator| locator.format else .unknown,
            };
        }

        fn request(self: *const QueuedSnapshot) raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest {
            return .{
                .group_id = self.group_id,
                .incarnation = self.incarnation,
                .from = self.from,
                .to = self.to,
                .term = self.term,
                .attempt_generation = self.attempt_generation,
                .snapshot = self.snapshot,
                .locator = if (self.locator_snapshot_id) |snapshot_id| .{
                    .snapshot_id = snapshot_id,
                    .uri = self.locator_uri.?,
                    .format = self.locator_format,
                } else null,
            };
        }

        fn sameIdentity(
            self: *const QueuedSnapshot,
            req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
        ) bool {
            if (self.group_id != req.group_id or self.incarnation != req.incarnation or
                self.from != req.from or self.to != req.to or
                self.term != req.term or self.attempt_generation != req.attempt_generation or
                self.snapshot.metadata.index != req.snapshot.metadata.index or
                self.snapshot.metadata.term != req.snapshot.metadata.term)
                return false;
            if (self.locator_snapshot_id == null) return req.locator == null;
            const locator = req.locator orelse return false;
            return self.locator_format == locator.format and
                std.mem.eql(u8, self.locator_snapshot_id.?, locator.snapshot_id) and
                std.mem.eql(u8, self.locator_uri.?, locator.uri);
        }

        fn sameAttemptKey(
            self: *const QueuedSnapshot,
            key: raft_engine.runtime.snapshot_transport_iface.SnapshotAttemptKey,
        ) bool {
            return self.group_id == key.group_id and
                self.incarnation == key.incarnation and
                self.from == key.from and
                self.to == key.to and
                self.term == key.term and
                self.attempt_generation == key.attempt_generation and
                self.snapshot.metadata.index == key.snapshot_index and
                self.snapshot.metadata.term == key.snapshot_term;
        }

        pub fn deinit(self: *QueuedSnapshot, alloc: std.mem.Allocator) void {
            self.snapshot.deinit(alloc);
            if (self.locator_snapshot_id) |value| alloc.free(value);
            if (self.locator_uri) |value| alloc.free(value);
            self.* = undefined;
        }
    };

    alloc: std.mem.Allocator,
    cfg: HttpSnapshotConfig,
    executor: common.RequestExecutor,
    resolver: ?SnapshotTargetResolver = null,
    artifact_io: std.Io,
    owned_artifact_io: ?*std.Io.Threaded = null,
    staging_budget: *SnapshotStagingBudget,
    // Dedicated capacity keeps Raft senders independent of request/artifact fan-out.
    sender_io: ?std.Io.Threaded = null,
    send_workers: []std.Io.Future(void) = &.{},
    send_mutex: std.Io.Mutex = .init,
    send_ready: std.Io.Condition = .init,
    send_state: SenderState = .stopped,
    send_shutdown_requested: bool = false,
    send_queue: std.ArrayListUnmanaged(QueuedSnapshot) = .empty,
    send_active_jobs: []?*QueuedSnapshot = &.{},
    send_active_peers: std.AutoHashMapUnmanaged(u64, void) = .empty,
    send_reserved_peers: std.AutoHashMapUnmanaged(u64, usize) = .empty,
    send_retained_jobs: usize = 0,
    send_retained_bytes: usize = 0,
    send_reserved_jobs: usize = 0,
    send_reserved_bytes: usize = 0,
    send_completions: std.ArrayListUnmanaged(raft_engine.runtime.snapshot_transport_iface.SnapshotCompletion) = .empty,
    send_metrics: AsyncSnapshotSendMetrics = .{},

    pub fn init(
        alloc: std.mem.Allocator,
        cfg: HttpSnapshotConfig,
        executor: common.RequestExecutor,
        resolver: ?SnapshotTargetResolver,
    ) !HttpSnapshotTransport {
        try validateConfig(cfg);
        const io_impl = try alloc.create(std.Io.Threaded);
        errdefer alloc.destroy(io_impl);
        io_impl.* = threaded_io_limits.initService(alloc);
        errdefer io_impl.deinit();
        var snapshot_transport = try initShared(alloc, cfg, executor, resolver, io_impl.io());
        snapshot_transport.owned_artifact_io = io_impl;
        return snapshot_transport;
    }

    pub fn initShared(
        alloc: std.mem.Allocator,
        cfg: HttpSnapshotConfig,
        executor: common.RequestExecutor,
        resolver: ?SnapshotTargetResolver,
        artifact_io: std.Io,
    ) !HttpSnapshotTransport {
        try validateConfig(cfg);
        const staging_budget = try alloc.create(SnapshotStagingBudget);
        errdefer alloc.destroy(staging_budget);
        staging_budget.* = .{ .alloc = alloc, .limit = cfg.max_staging_bytes };
        try scavengeFetchArtifacts(artifact_io, cfg.root_dir);
        return .{
            .alloc = alloc,
            .cfg = cfg,
            .executor = executor,
            .resolver = resolver,
            .artifact_io = artifact_io,
            .staging_budget = staging_budget,
        };
    }

    pub fn deinit(self: *HttpSnapshotTransport) void {
        self.stopAsyncSender();
        self.send_mutex.lockUncancelable(self.artifact_io);
        for (self.send_queue.items) |*job| job.deinit(self.alloc);
        self.send_queue.deinit(self.alloc);
        self.send_active_peers.deinit(self.alloc);
        self.send_reserved_peers.deinit(self.alloc);
        self.send_completions.deinit(self.alloc);
        self.send_mutex.unlock(self.artifact_io);
        // Mapped snapshots may outlive a standalone transport. Their owner
        // retains this control block until the final mapping and reservation
        // are released, avoiding a shutdown-order UAF in embedders.
        self.staging_budget.releaseRef();
        if (self.owned_artifact_io) |io_impl| {
            io_impl.deinit();
            self.alloc.destroy(io_impl);
        }
        self.* = undefined;
    }

    pub fn validateConfig(cfg: HttpSnapshotConfig) !void {
        if (cfg.root_dir.len == 0 or
            cfg.chunk_size < snapshot_transfer.min_chunk_bytes or
            cfg.chunk_size > snapshot_transfer.max_chunk_bytes or
            cfg.max_parallel_chunks == 0 or
            cfg.max_parallel_chunks > max_parallel_chunk_workers or
            cfg.request_timeout_ms == 0 or
            cfg.transfer_timeout_ms < cfg.request_timeout_ms or
            cfg.max_snapshot_bytes == 0 or
            cfg.max_staging_bytes < cfg.max_snapshot_bytes or
            cfg.legacy_fallback_max_request_bytes == 0 or
            cfg.async_send_worker_count == 0 or
            cfg.async_send_queue_max == 0 or
            cfg.async_send_queue_max_per_peer == 0 or
            cfg.async_send_max_bytes < cfg.max_snapshot_bytes or
            cfg.async_send_max_attempts == 0 or
            cfg.async_send_retry_base_ms == 0 or
            cfg.async_send_retry_max_ms < cfg.async_send_retry_base_ms)
            return error.InvalidSnapshotTransferLimits;
    }

    fn transferDeadlineNs(self: *const HttpSnapshotTransport) u64 {
        return self.nowNs() +|
            @as(u64, self.cfg.transfer_timeout_ms) * std.time.ns_per_ms;
    }

    fn requestTimeoutUntil(self: *const HttpSnapshotTransport, deadline_ns: u64) !u32 {
        const now_ns = self.nowNs();
        if (now_ns >= deadline_ns) return error.SnapshotTransferTimeout;
        const remaining_ns = deadline_ns - now_ns;
        const remaining_ms_u64 = @max(
            @as(u64, 1),
            @divTrunc(remaining_ns +| (std.time.ns_per_ms - 1), std.time.ns_per_ms),
        );
        const remaining_ms = std.math.cast(u32, remaining_ms_u64) orelse std.math.maxInt(u32);
        return @min(self.cfg.request_timeout_ms, remaining_ms);
    }

    /// Completion-barrier transport for bootstrap, maintenance, and direct
    /// callers that must not observe the artifact until publication succeeds.
    pub fn transport(self: *HttpSnapshotTransport) raft_engine.runtime.SnapshotTransport {
        return .{
            .ptr = self,
            .sender = .{ .synchronous = publishSnapshotCallback },
            .vtable = &.{
                .fetch_snapshot = fetchSnapshot,
            },
        };
    }

    /// Bounded submission transport for the Raft runtime. Submission owns a
    /// clone of the snapshot and returns once the job is represented in the
    /// bounded process queue; publication failures are retried by the worker.
    pub fn submissionTransport(self: *HttpSnapshotTransport) raft_engine.runtime.SnapshotTransport {
        return .{
            .ptr = self,
            .sender = .{ .asynchronous = .{
                .submit_snapshot = trySubmitSnapshotCallback,
                .drain_completions = drainCompletionsCallback,
                .cancel_submission = cancelSubmissionCallback,
            } },
            .vtable = &.{
                .fetch_snapshot = fetchSnapshot,
            },
        };
    }

    fn senderIo(self: *@This()) std.Io {
        return self.cfg.sender_io orelse self.sender_io.?.io();
    }

    pub fn startAsyncSender(self: *HttpSnapshotTransport) !void {
        self.send_mutex.lockUncancelable(self.artifact_io);
        while (self.send_state == .starting)
            self.send_ready.waitUncancelable(self.artifact_io, &self.send_mutex);
        if (self.send_shutdown_requested) {
            self.send_mutex.unlock(self.artifact_io);
            return error.AsyncSnapshotSenderClosing;
        }
        if (self.send_state == .running) {
            self.send_mutex.unlock(self.artifact_io);
            return;
        }
        if (self.send_state != .stopped) {
            self.send_mutex.unlock(self.artifact_io);
            return error.AsyncSnapshotSenderClosing;
        }
        self.send_state = .starting;
        self.send_mutex.unlock(self.artifact_io);
        errdefer {
            self.send_mutex.lockUncancelable(self.artifact_io);
            // Publish stopped only after all startup rollback defers finish.
            self.send_state = .stopped;
            self.send_ready.broadcast(self.artifact_io);
            self.send_mutex.unlock(self.artifact_io);
        }
        const worker_count: u32 = if (self.executor.supportsConcurrentRequests())
            self.cfg.async_send_worker_count
        else
            1;
        try self.send_queue.ensureTotalCapacity(self.alloc, self.cfg.async_send_queue_max);
        try self.send_active_peers.ensureTotalCapacity(self.alloc, worker_count);
        try self.send_reserved_peers.ensureTotalCapacity(self.alloc, @intCast(self.cfg.async_send_queue_max));
        try self.send_completions.ensureTotalCapacity(self.alloc, self.cfg.async_send_queue_max);
        self.send_active_jobs = try self.alloc.alloc(?*QueuedSnapshot, worker_count);
        errdefer {
            self.alloc.free(self.send_active_jobs);
            self.send_active_jobs = &.{};
        }
        @memset(self.send_active_jobs, null);
        self.send_workers = try self.alloc.alloc(std.Io.Future(void), worker_count);
        if (self.cfg.sender_io == null) self.sender_io = std.Io.Threaded.init(self.alloc, .{
            .async_limit = .nothing,
            .concurrent_limit = .limited(worker_count),
        });
        errdefer {
            if (self.sender_io) |*owned| owned.deinit();
            self.sender_io = null;
        }
        var started: usize = 0;
        errdefer {
            self.send_mutex.lockUncancelable(self.artifact_io);
            self.send_state = .closing;
            self.send_ready.broadcast(self.artifact_io);
            self.send_mutex.unlock(self.artifact_io);
            for (self.send_workers[0..started]) |*worker| _ = worker.await(self.senderIo());
            self.alloc.free(self.send_workers);
            self.send_workers = &.{};
        }
        while (started < self.send_workers.len) : (started += 1) {
            self.send_workers[started] = try self.senderIo().concurrent(asyncSnapshotSenderMain, .{ self, started });
        }
        // Publish running only after every worker handle is initialized. This
        // keeps concurrent stop from ever joining uninitialized storage, while
        // workers wait below for the single atomic lifecycle transition.
        self.send_mutex.lockUncancelable(self.artifact_io);
        self.send_state = .running;
        self.send_ready.broadcast(self.artifact_io);
        self.send_mutex.unlock(self.artifact_io);
    }

    /// Close admission and wake idle senders without joining their futures.
    /// The owner may drive a shared scheduler to quiescence before deinit.
    /// Keep join ownership in stopAsyncSender, including a concurrent start.
    pub fn beginShutdown(self: *HttpSnapshotTransport) void {
        self.send_mutex.lockUncancelable(self.artifact_io);
        defer self.send_mutex.unlock(self.artifact_io);
        self.send_shutdown_requested = true;
        // The starting owner has not published its worker/job arrays yet.
        if (self.send_state == .running) {
            for (self.send_active_jobs) |job| if (job) |value| value.cancellation.cancel();
        }
        self.send_ready.broadcast(self.artifact_io);
    }

    fn stopAsyncSender(self: *HttpSnapshotTransport) void {
        self.send_mutex.lockUncancelable(self.artifact_io);
        while (self.send_state == .starting)
            self.send_ready.waitUncancelable(self.artifact_io, &self.send_mutex);
        if (self.send_state == .closing) {
            while (self.send_state == .closing)
                self.send_ready.waitUncancelable(self.artifact_io, &self.send_mutex);
            self.send_mutex.unlock(self.artifact_io);
            return;
        }
        if (self.send_state == .stopped) {
            self.send_mutex.unlock(self.artifact_io);
            return;
        }
        self.send_state = .closing;
        for (self.send_active_jobs) |job| if (job) |value| value.cancellation.cancel();
        self.send_ready.broadcast(self.artifact_io);
        // Admission clones run outside the mutex after reserving every
        // resource. Wait until those submitters have observed closing and
        // released their reservations before any transport storage is freed.
        while (self.send_reserved_jobs != 0)
            self.send_ready.waitUncancelable(self.artifact_io, &self.send_mutex);
        self.send_mutex.unlock(self.artifact_io);
        for (self.send_workers) |*future| future.await(self.senderIo());
        if (self.send_workers.len > 0) self.alloc.free(self.send_workers);
        self.send_workers = &.{};
        if (self.sender_io) |*sender_io| sender_io.deinit();
        self.sender_io = null;
        if (self.send_active_jobs.len > 0) self.alloc.free(self.send_active_jobs);
        self.send_active_jobs = &.{};
        self.send_mutex.lockUncancelable(self.artifact_io);
        self.send_state = .stopped;
        self.send_ready.broadcast(self.artifact_io);
        self.send_mutex.unlock(self.artifact_io);
    }

    pub fn asyncSendMetricsSnapshot(self: *HttpSnapshotTransport) AsyncSnapshotSendMetricsSnapshot {
        self.send_mutex.lockUncancelable(self.artifact_io);
        const pending = self.send_retained_jobs;
        const pending_bytes = self.send_retained_bytes;
        const reserved = self.send_reserved_jobs;
        const reserved_bytes = self.send_reserved_bytes;
        const pending_completions = self.send_completions.items.len;
        self.send_mutex.unlock(self.artifact_io);
        return .{
            .enqueued = self.send_metrics.enqueued.load(.monotonic),
            .failed = self.send_metrics.failed.load(.monotonic),
            .retried = self.send_metrics.retried.load(.monotonic),
            .dropped = self.send_metrics.dropped.load(.monotonic),
            .deduplicated = self.send_metrics.deduplicated.load(.monotonic),
            .queue_full = self.send_metrics.queue_full.load(.monotonic),
            .peer_queue_full = self.send_metrics.peer_queue_full.load(.monotonic),
            .admission_deferred = self.send_metrics.admission_deferred.load(.monotonic),
            .reservation_rollbacks = self.send_metrics.reservation_rollbacks.load(.monotonic),
            .completions_delivered = self.send_metrics.completions_delivered.load(.monotonic),
            .completions_failed = self.send_metrics.completions_failed.load(.monotonic),
            .cancelled = self.send_metrics.cancelled.load(.monotonic),
            .pending = pending,
            .pending_bytes = pending_bytes,
            .reserved = reserved,
            .reserved_bytes = reserved_bytes,
            .pending_completions = pending_completions,
        };
    }

    pub fn fetch(self: *HttpSnapshotTransport, req: SnapshotFetch) ![]u8 {
        if (self.cfg.managed_peer_authority) |authority| {
            if (try authority.requires_protection(authority.ptr, req.group_id)) return error.SnapshotTransferProtocolUpgradeRequired;
        }
        var resp = try self.executor.execute(self.alloc, .{
            .method = .GET,
            .uri = req.uri,
            .timeout_ms = self.cfg.request_timeout_ms,
        });
        errdefer resp.deinit(self.alloc);
        if (resp.status < 200 or resp.status >= 300) return error.UnexpectedHttpStatus;
        const body = resp.body;
        resp.body = &.{};
        resp.deinit(self.alloc);
        return body;
    }

    fn enqueueSnapshot(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
    ) !raft_engine.runtime.snapshot_transport_iface.AsyncSnapshotSubmitResult {
        if (req.snapshot.data.len > self.cfg.max_snapshot_bytes) return error.SnapshotTooLarge;

        // Reserve every bounded resource before retaining or copying payload
        // bytes. Queue saturation is normal backpressure and takes no
        // ownership from the caller.
        self.send_mutex.lockUncancelable(self.artifact_io);
        if (self.send_state != .running or self.send_shutdown_requested) {
            const lifecycle_err: anyerror = switch (self.send_state) {
                .stopped, .starting => error.AsyncSnapshotSenderNotStarted,
                .closing => error.AsyncSnapshotSenderClosed,
                .running => error.AsyncSnapshotSenderClosed,
            };
            self.send_mutex.unlock(self.artifact_io);
            return lifecycle_err;
        }
        if (self.findDuplicateLocked(req)) {
            _ = self.send_metrics.deduplicated.fetchAdd(1, .monotonic);
            self.send_mutex.unlock(self.artifact_io);
            return .duplicate;
        }
        if (self.send_retained_jobs +| self.send_reserved_jobs +| self.send_completions.items.len >=
            self.cfg.async_send_queue_max)
        {
            _ = self.send_metrics.queue_full.fetchAdd(1, .monotonic);
            _ = self.send_metrics.admission_deferred.fetchAdd(1, .monotonic);
            self.send_mutex.unlock(self.artifact_io);
            return .{ .retry_later = .{ .retry_after_ms = 1 } };
        }
        var peer_jobs: usize = if (self.send_active_peers.contains(req.to)) 1 else 0;
        for (self.send_queue.items) |queued| {
            if (queued.to == req.to) peer_jobs += 1;
        }
        peer_jobs += self.send_reserved_peers.get(req.to) orelse 0;
        if (peer_jobs >= self.cfg.async_send_queue_max_per_peer) {
            _ = self.send_metrics.peer_queue_full.fetchAdd(1, .monotonic);
            _ = self.send_metrics.admission_deferred.fetchAdd(1, .monotonic);
            self.send_mutex.unlock(self.artifact_io);
            return .{ .retry_later = .{ .retry_after_ms = 1 } };
        }
        if (req.snapshot.data.len > self.cfg.async_send_max_bytes -|
            (self.send_retained_bytes +| self.send_reserved_bytes))
        {
            _ = self.send_metrics.queue_full.fetchAdd(1, .monotonic);
            _ = self.send_metrics.admission_deferred.fetchAdd(1, .monotonic);
            self.send_mutex.unlock(self.artifact_io);
            return .{ .retry_later = .{ .retry_after_ms = 1 } };
        }
        self.send_reserved_jobs += 1;
        self.send_reserved_bytes += req.snapshot.data.len;
        const reserved_peer = self.send_reserved_peers.getOrPutAssumeCapacity(req.to);
        if (!reserved_peer.found_existing) reserved_peer.value_ptr.* = 0;
        reserved_peer.value_ptr.* += 1;
        self.send_mutex.unlock(self.artifact_io);

        var reservation_live = true;
        defer if (reservation_live) self.releaseSubmissionReservation(req.to, req.snapshot.data.len, true);
        var job = try QueuedSnapshot.init(self.alloc, req);
        var owns_job = true;
        defer if (owns_job) job.deinit(self.alloc);

        self.send_mutex.lockUncancelable(self.artifact_io);
        defer self.send_mutex.unlock(self.artifact_io);
        self.releaseSubmissionReservationLocked(req.to, req.snapshot.data.len);
        reservation_live = false;
        if (self.send_state != .running or self.send_shutdown_requested) return error.AsyncSnapshotSenderClosed;
        // A concurrent submitter may have published the same identity while
        // this caller prepared its job. Treat that as successful idempotence.
        if (self.findDuplicateLocked(req)) {
            _ = self.send_metrics.deduplicated.fetchAdd(1, .monotonic);
            return .duplicate;
        }
        self.send_queue.appendAssumeCapacity(job);
        owns_job = false;
        job = undefined;
        self.send_retained_jobs += 1;
        self.send_retained_bytes += req.snapshot.data.len;
        _ = self.send_metrics.enqueued.fetchAdd(1, .monotonic);
        self.send_ready.signal(self.artifact_io);
        return .accepted;
    }

    fn findDuplicateLocked(
        self: *const HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
    ) bool {
        for (self.send_queue.items) |*queued| if (queued.sameIdentity(req)) return true;
        for (self.send_active_jobs) |active| if (active) |value| if (value.sameIdentity(req)) return true;
        for (self.send_completions.items) |completion| {
            if (completion.group_id == req.group_id and
                completion.incarnation == req.incarnation and
                completion.from == req.from and
                completion.to == req.to and
                completion.term == req.term and
                completion.attempt_generation == req.attempt_generation and
                completion.snapshot_index == req.snapshot.metadata.index and
                completion.snapshot_term == req.snapshot.metadata.term)
                return true;
        }
        return false;
    }

    fn releaseSubmissionReservation(
        self: *HttpSnapshotTransport,
        peer_id: u64,
        bytes: usize,
        rolled_back: bool,
    ) void {
        self.send_mutex.lockUncancelable(self.artifact_io);
        self.releaseSubmissionReservationLocked(peer_id, bytes);
        self.send_mutex.unlock(self.artifact_io);
        if (rolled_back) _ = self.send_metrics.reservation_rollbacks.fetchAdd(1, .monotonic);
    }

    fn releaseSubmissionReservationLocked(self: *HttpSnapshotTransport, peer_id: u64, bytes: usize) void {
        std.debug.assert(self.send_reserved_jobs > 0 and self.send_reserved_bytes >= bytes);
        self.send_reserved_jobs -= 1;
        self.send_reserved_bytes -= bytes;
        const peer_count = self.send_reserved_peers.getPtr(peer_id) orelse unreachable;
        std.debug.assert(peer_count.* > 0);
        peer_count.* -= 1;
        if (peer_count.* == 0) std.debug.assert(self.send_reserved_peers.remove(peer_id));
        self.send_ready.broadcast(self.artifact_io);
    }

    fn asyncSnapshotSenderMain(self: *HttpSnapshotTransport, worker_index: usize) void {
        while (true) {
            var job: QueuedSnapshot = undefined;
            if (!self.awaitSnapshotJob(worker_index, &job)) return;
            self.sendSnapshotSync(job.request(), &job.cancellation) catch |err| {
                if (self.retrySnapshotJob(worker_index, &job, err)) continue;
                job.deinit(self.alloc);
                continue;
            };
            self.finishSnapshotJob(worker_index, &job);
            job.deinit(self.alloc);
        }
    }

    fn awaitSnapshotJob(
        self: *HttpSnapshotTransport,
        worker_index: usize,
        out: *QueuedSnapshot,
    ) bool {
        while (true) {
            self.send_mutex.lockUncancelable(self.artifact_io);
            while (self.send_state == .starting)
                self.send_ready.waitUncancelable(self.artifact_io, &self.send_mutex);
            if (self.send_state != .running or self.send_shutdown_requested) {
                self.send_mutex.unlock(self.artifact_io);
                return false;
            }
            const now_ms = self.snapshotNowMs();
            for (self.send_queue.items, 0..) |job, index| {
                if (job.not_before_ms > now_ms or self.send_active_peers.contains(job.to)) continue;
                out.* = job;
                _ = self.send_queue.orderedRemove(index);
                self.send_active_peers.putAssumeCapacity(out.to, {});
                self.send_active_jobs[worker_index] = out;
                self.send_mutex.unlock(self.artifact_io);
                return true;
            }
            const pending = self.send_queue.items.len;
            self.send_mutex.unlock(self.artifact_io);
            if (pending == 0) {
                self.send_mutex.lockUncancelable(self.artifact_io);
                if (self.send_state == .running and !self.send_shutdown_requested and self.send_queue.items.len == 0)
                    self.send_ready.waitUncancelable(self.artifact_io, &self.send_mutex);
                self.send_mutex.unlock(self.artifact_io);
            } else {
                self.artifact_io.sleep(std.Io.Duration.fromMilliseconds(@intCast(self.nextSnapshotSendSleepMs())), .awake) catch {};
            }
        }
    }

    fn finishSnapshotJob(
        self: *HttpSnapshotTransport,
        worker_index: usize,
        job: *const QueuedSnapshot,
    ) void {
        self.send_mutex.lockUncancelable(self.artifact_io);
        self.send_active_jobs[worker_index] = null;
        std.debug.assert(self.send_active_peers.remove(job.to));
        std.debug.assert(self.send_retained_jobs > 0 and self.send_retained_bytes >= job.snapshot.data.len);
        self.send_retained_jobs -= 1;
        self.send_retained_bytes -= job.snapshot.data.len;
        if (self.send_state == .running and !self.send_shutdown_requested and !job.runtime_cancelled) {
            self.queueCompletionLocked(job, .delivered);
            _ = self.send_metrics.completions_delivered.fetchAdd(1, .monotonic);
        }
        self.send_ready.broadcast(self.artifact_io);
        self.send_mutex.unlock(self.artifact_io);
    }

    fn retrySnapshotJob(
        self: *HttpSnapshotTransport,
        worker_index: usize,
        job: *QueuedSnapshot,
        err: anyerror,
    ) bool {
        _ = self.send_metrics.failed.fetchAdd(1, .monotonic);
        job.attempts +|= 1;
        const permanent = switch (err) {
            error.SnapshotTooLarge,
            error.InvalidSnapshotChunkSize,
            error.InvalidSnapshotTransferLimits,
            error.SnapshotTransferProtocolUpgradeRequired,
            error.SnapshotArtifactGenerationConflict,
            error.SnapshotArtifactTooLarge,
            => true,
            else => false,
        };
        self.send_mutex.lockUncancelable(self.artifact_io);
        self.send_active_jobs[worker_index] = null;
        std.debug.assert(self.send_active_peers.remove(job.to));
        if (self.send_state == .running and !self.send_shutdown_requested and !job.runtime_cancelled and !permanent and job.attempts < self.cfg.async_send_max_attempts) {
            job.not_before_ms = self.snapshotNowMs() +| self.snapshotRetryDelayMs(job.*);
            job.cancellation = .{};
            self.send_queue.appendAssumeCapacity(job.*);
            job.* = undefined;
            _ = self.send_metrics.retried.fetchAdd(1, .monotonic);
            self.send_ready.broadcast(self.artifact_io);
            self.send_mutex.unlock(self.artifact_io);
            return true;
        }
        std.debug.assert(self.send_retained_jobs > 0 and self.send_retained_bytes >= job.snapshot.data.len);
        self.send_retained_jobs -= 1;
        self.send_retained_bytes -= job.snapshot.data.len;
        _ = self.send_metrics.dropped.fetchAdd(1, .monotonic);
        const publish_failure = self.send_state == .running and !self.send_shutdown_requested and !job.runtime_cancelled;
        if (publish_failure) {
            self.queueCompletionLocked(job, .failed);
            _ = self.send_metrics.completions_failed.fetchAdd(1, .monotonic);
        }
        self.send_ready.broadcast(self.artifact_io);
        self.send_mutex.unlock(self.artifact_io);
        if (publish_failure) std.log.warn(
            "raft snapshot async send dropped group_id={d} peer_id={d} attempts={d} err={s}",
            .{ job.group_id, job.to, job.attempts, @errorName(err) },
        );
        return false;
    }

    fn queueCompletionLocked(
        self: *HttpSnapshotTransport,
        job: *const QueuedSnapshot,
        status: raft_engine.runtime.snapshot_transport_iface.SnapshotCompletionStatus,
    ) void {
        self.send_completions.appendAssumeCapacity(.{
            .group_id = job.group_id,
            .incarnation = job.incarnation,
            .from = job.from,
            .to = job.to,
            .term = job.term,
            .attempt_generation = job.attempt_generation,
            .snapshot_index = job.snapshot.metadata.index,
            .snapshot_term = job.snapshot.metadata.term,
            .status = status,
        });
    }

    fn nextSnapshotSendSleepMs(self: *HttpSnapshotTransport) u64 {
        self.send_mutex.lockUncancelable(self.artifact_io);
        defer self.send_mutex.unlock(self.artifact_io);
        const now_ms = self.snapshotNowMs();
        var delay: u64 = 25;
        for (self.send_queue.items) |job| {
            if (job.not_before_ms <= now_ms) return 1;
            delay = @min(delay, job.not_before_ms - now_ms);
        }
        return @max(@as(u64, 1), delay);
    }

    fn snapshotNowMs(self: *const HttpSnapshotTransport) u64 {
        return self.nowNs() / std.time.ns_per_ms;
    }

    fn nowNs(self: *const HttpSnapshotTransport) u64 {
        return @intCast(@max(0, std.Io.Clock.now(.awake, self.artifact_io).nanoseconds));
    }

    fn snapshotRetryDelayMs(self: *const HttpSnapshotTransport, job: QueuedSnapshot) u64 {
        const shift: u6 = @intCast(@min(job.attempts -| 1, 6));
        const capped = @min(self.cfg.async_send_retry_max_ms, self.cfg.async_send_retry_base_ms << shift);
        if (capped <= 1) return capped;
        const low = capped - capped / 4;
        var seed = job.group_id ^ (job.to *% 0x9e3779b97f4a7c15) ^ job.attempts;
        seed ^= seed >> 30;
        seed *%= 0xbf58476d1ce4e5b9;
        return low + seed % (capped - low + 1);
    }

    pub fn publishSnapshotAndWait(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
    ) !void {
        var cancellation: common.RequestCancellation = .{};
        return self.sendSnapshotSync(req, &cancellation);
    }

    pub fn submitSnapshot(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
    ) !void {
        const result = try self.trySubmitSnapshot(req);
        switch (result) {
            .accepted, .duplicate => {},
            .retry_later => return error.AsyncSnapshotSendQueueFull,
        }
    }

    pub fn trySubmitSnapshot(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
    ) !raft_engine.runtime.snapshot_transport_iface.AsyncSnapshotSubmitResult {
        return self.enqueueSnapshot(req);
    }

    fn publishSnapshotCallback(ptr: *anyopaque, req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest) !void {
        const self: *HttpSnapshotTransport = @ptrCast(@alignCast(ptr));
        return self.publishSnapshotAndWait(req);
    }

    fn trySubmitSnapshotCallback(
        ptr: *anyopaque,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
    ) !raft_engine.runtime.snapshot_transport_iface.AsyncSnapshotSubmitResult {
        const self: *HttpSnapshotTransport = @ptrCast(@alignCast(ptr));
        return self.trySubmitSnapshot(req);
    }

    fn cancelSubmissionCallback(
        ptr: *anyopaque,
        key: raft_engine.runtime.snapshot_transport_iface.SnapshotAttemptKey,
    ) void {
        const self: *HttpSnapshotTransport = @ptrCast(@alignCast(ptr));
        self.cancelSubmission(key);
    }

    fn cancelSubmission(
        self: *HttpSnapshotTransport,
        key: raft_engine.runtime.snapshot_transport_iface.SnapshotAttemptKey,
    ) void {
        var removed: ?QueuedSnapshot = null;
        var cancelled = false;
        self.send_mutex.lockUncancelable(self.artifact_io);
        for (self.send_queue.items, 0..) |*job, index| {
            if (!job.sameAttemptKey(key)) continue;
            removed = self.send_queue.orderedRemove(index);
            std.debug.assert(self.send_retained_jobs > 0 and
                self.send_retained_bytes >= removed.?.snapshot.data.len);
            self.send_retained_jobs -= 1;
            self.send_retained_bytes -= removed.?.snapshot.data.len;
            cancelled = true;
            break;
        }
        if (removed == null) {
            for (self.send_active_jobs) |active| {
                const job = active orelse continue;
                if (!job.sameAttemptKey(key)) continue;
                if (job.runtime_cancelled) break;
                job.runtime_cancelled = true;
                job.cancellation.cancel();
                cancelled = true;
                break;
            }
        }
        if (cancelled) {
            _ = self.send_metrics.cancelled.fetchAdd(1, .monotonic);
            self.send_ready.broadcast(self.artifact_io);
        }
        self.send_mutex.unlock(self.artifact_io);
        if (removed) |*job| job.deinit(self.alloc);
    }

    fn drainCompletionsCallback(
        ptr: *anyopaque,
        out: []raft_engine.runtime.snapshot_transport_iface.SnapshotCompletion,
    ) usize {
        const self: *HttpSnapshotTransport = @ptrCast(@alignCast(ptr));
        if (out.len == 0) return 0;
        self.send_mutex.lockUncancelable(self.artifact_io);
        defer self.send_mutex.unlock(self.artifact_io);
        const count = @min(out.len, self.send_completions.items.len);
        @memcpy(out[0..count], self.send_completions.items[0..count]);
        const remaining = self.send_completions.items.len - count;
        std.mem.copyForwards(
            raft_engine.runtime.snapshot_transport_iface.SnapshotCompletion,
            self.send_completions.items[0..remaining],
            self.send_completions.items[count..],
        );
        self.send_completions.items.len = remaining;
        if (count > 0) self.send_ready.broadcast(self.artifact_io);
        return count;
    }

    fn sendSnapshotSync(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
        cancellation: *common.RequestCancellation,
    ) !void {
        if (req.snapshot.data.len > self.cfg.max_snapshot_bytes) return error.SnapshotTooLarge;
        const snapshot_id = if (req.locator) |locator|
            try self.alloc.dupe(u8, locator.snapshot_id)
        else
            try std.fmt.allocPrint(self.alloc, "{d}-{d}-{d}-{d}-{d}", .{
                req.group_id,
                req.from,
                req.to,
                req.snapshot.metadata.index,
                req.snapshot.metadata.term,
            });
        defer self.alloc.free(snapshot_id);

        const uri = try self.resolveUploadUri(req, snapshot_id);
        defer self.alloc.free(uri);

        var group_id_buf: [32]u8 = undefined;
        var from_buf: [32]u8 = undefined;
        var to_buf: [32]u8 = undefined;
        var term_buf: [32]u8 = undefined;
        const group_id = try std.fmt.bufPrint(&group_id_buf, "{d}", .{req.group_id});
        const from = try std.fmt.bufPrint(&from_buf, "{d}", .{req.from});
        const to = try std.fmt.bufPrint(&to_buf, "{d}", .{req.to});
        const term = try std.fmt.bufPrint(&term_buf, "{d}", .{req.term});
        const live_headers = [_]common.RequestHeader{
            .{ .name = "x-antfly-raft-group-id", .value = group_id },
            .{ .name = "x-antfly-raft-from-node-id", .value = from },
            .{ .name = "x-antfly-raft-to-node-id", .value = to },
            .{ .name = "x-antfly-raft-term", .value = term },
        };
        const headers: []const common.RequestHeader = if (req.from == 0) &.{} else live_headers[0..];

        const managed = try managed_peer.requiresGrant(req.snapshot.data);
        if (self.cfg.managed_peer_authority) |authority| {
            if (try authority.requires_protection(authority.ptr, req.group_id) != managed) return error.ManagedSnapshotPeerRejected;
        }
        const locator_format = if (req.locator) |locator|
            effectiveLocatorFormat(locator, routes.Routes.snapshot_upload_v2)
        else
            .unknown;
        if (managed and (managed_peer.Authority.withCredentials(self.cfg.managed_peer_authority) == null or locator_format == .legacy_envelope_v1 or req.from == 0 or req.to == 0 or req.term == 0))
            return error.SnapshotTransferProtocolUpgradeRequired;
        const requested_format = if (managed) .chunked_manifest_v2 else locator_format;
        const legacy_len = try snapshotEnvelopeEncodedLen(req.snapshot);
        const legacy_fits = legacy_len <= self.cfg.legacy_fallback_max_request_bytes;
        const prefer_v2 = req.snapshot.data.len > self.cfg.legacy_max_snapshot_bytes or !legacy_fits;
        if (requested_format == .chunked_manifest_v2 or
            (requested_format == .unknown and prefer_v2))
        {
            if (try self.resolveV2UploadTarget(req, snapshot_id, uri)) |target| {
                defer target.deinit(self.alloc);
                const capabilities: ?PeerSnapshotV2Capabilities = self.peerSnapshotV2Capabilities(
                    target.capabilities_uri,
                    req.from,
                    cancellation,
                ) catch |err| switch (err) {
                    // A definitive old-peer response permits the compatibility
                    // fallback only for an unversioned artifact that still fits
                    // the bounded legacy envelope. Transient network, auth, and
                    // server failures must remain observable and retryable.
                    error.SnapshotTransferProtocolUpgradeRequired => if (requested_format == .unknown and legacy_fits)
                        null
                    else
                        return err,
                    else => return err,
                };
                if (requested_format == .chunked_manifest_v2) {
                    const value = capabilities orelse
                        return error.SnapshotTransferProtocolUpgradeRequired;
                    return try self.sendChunkedSnapshot(req, snapshot_id, target.upload_uri, &live_headers, value.max_chunk_bytes, cancellation);
                }
                if (capabilities) |value|
                    return try self.sendChunkedSnapshot(req, snapshot_id, target.upload_uri, &live_headers, value.max_chunk_bytes, cancellation);
            }
            if (!legacy_fits or requested_format == .chunked_manifest_v2)
                return error.SnapshotTransferProtocolUpgradeRequired;
        }

        if (requested_format == .legacy_envelope_v1 and !legacy_fits)
            return error.SnapshotTooLarge;
        if (!legacy_fits) return error.SnapshotTransferProtocolUpgradeRequired;
        const body = try encodeSnapshotEnvelopeExact(self.alloc, req.snapshot, legacy_len);
        defer self.alloc.free(body);
        return try self.sendLegacySnapshot(req, uri, headers, body, cancellation);
    }

    const V2UploadTarget = struct {
        upload_uri: []u8,
        capabilities_uri: []u8,

        pub fn deinit(self: @This(), alloc: std.mem.Allocator) void {
            alloc.free(self.upload_uri);
            alloc.free(self.capabilities_uri);
        }
    };

    fn resolveV2UploadTarget(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
        snapshot_id: []const u8,
        legacy_uri: []const u8,
    ) !?V2UploadTarget {
        if (req.locator) |locator| {
            if (effectiveLocatorFormat(locator, routes.Routes.snapshot_upload_v2) == .chunked_manifest_v2) {
                if (try baseUriFromLegacySnapshotUri(
                    self.alloc,
                    legacy_uri,
                    routes.Routes.snapshot_upload_v2,
                    snapshot_id,
                )) |base| {
                    defer self.alloc.free(base);
                    const upload_uri = try self.alloc.dupe(u8, legacy_uri);
                    errdefer self.alloc.free(upload_uri);
                    return .{
                        .upload_uri = upload_uri,
                        .capabilities_uri = try routes.Routes.join(self.alloc, base, routes.Routes.capabilities),
                    };
                }
            }
        }
        const base_uri: ?[]u8 = if (self.resolver) |resolver|
            resolver.resolveBaseUri(self.alloc, req.group_id, req.to) catch
                try baseUriFromLegacySnapshotUri(self.alloc, legacy_uri, routes.Routes.snapshot_upload, snapshot_id)
        else
            try baseUriFromLegacySnapshotUri(self.alloc, legacy_uri, routes.Routes.snapshot_upload, snapshot_id);
        const base = base_uri orelse return null;
        defer self.alloc.free(base);
        const upload_path = try routes.Routes.snapshotUploadPathV2(self.alloc, snapshot_id);
        defer self.alloc.free(upload_path);
        const upload_uri = try routes.Routes.join(self.alloc, base, upload_path);
        errdefer self.alloc.free(upload_uri);
        return .{
            .upload_uri = upload_uri,
            .capabilities_uri = try routes.Routes.join(self.alloc, base, routes.Routes.capabilities),
        };
    }

    fn baseUriFromLegacySnapshotUri(
        alloc: std.mem.Allocator,
        uri: []const u8,
        route_prefix: []const u8,
        snapshot_id: []const u8,
    ) !?[]u8 {
        const pos = std.mem.lastIndexOf(u8, uri, route_prefix) orelse return null;
        if (!snapshotUriUsesRoute(uri, route_prefix, snapshot_id)) return null;
        return try alloc.dupe(u8, uri[0..pos]);
    }

    fn snapshotUriUsesRoute(
        uri: []const u8,
        route_prefix: []const u8,
        snapshot_id: []const u8,
    ) bool {
        const pos = std.mem.lastIndexOf(u8, uri, route_prefix) orelse return false;
        const suffix = uri[pos + route_prefix.len ..];
        return suffix.len == snapshot_id.len + 1 and suffix[0] == '/' and
            std.mem.eql(u8, suffix[1..], snapshot_id);
    }

    fn effectiveLocatorFormat(
        locator: raft_engine.runtime.snapshot_transport_iface.SnapshotLocator,
        v2_route_prefix: []const u8,
    ) raft_engine.runtime.snapshot_transport_iface.SnapshotArtifactFormat {
        if (locator.format != .unknown) return locator.format;
        // V2 route names were persisted before catalogs gained an explicit
        // format field. The stored route is deterministic artifact metadata,
        // unlike the serving peer's mutable capability response.
        if (snapshotUriUsesRoute(locator.uri, v2_route_prefix, locator.snapshot_id))
            return .chunked_manifest_v2;
        return .unknown;
    }

    const PeerSnapshotV2Capabilities = struct {
        max_chunk_bytes: usize,
    };

    fn peerSnapshotV2Capabilities(
        self: *HttpSnapshotTransport,
        capabilities_uri: []const u8,
        source_node_id: u64,
        cancellation: *common.RequestCancellation,
    ) !PeerSnapshotV2Capabilities {
        var resp = try self.executor.execute(self.alloc, .{
            .method = .GET,
            .uri = capabilities_uri,
            .source_node_id = if (source_node_id == 0) null else source_node_id,
            .timeout_ms = self.cfg.request_timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        switch (resp.status) {
            200...299 => {},
            // These statuses are definitive evidence that this peer does not
            // implement the negotiated route generation. Other statuses may
            // be transient or operational and therefore remain retryable.
            404, 405, 501 => return error.SnapshotTransferProtocolUpgradeRequired,
            else => return error.UnexpectedHttpStatus,
        }
        const Capabilities = struct {
            snapshot_transfer_protocol_version: u32 = 0,
            snapshot_transfer_route_version: u32 = 0,
            snapshot_max_chunk_bytes: usize = snapshot_transfer.min_chunk_bytes,
        };
        const parsed = record_reader.parseFromSlice(Capabilities, self.alloc, resp.body, .{
            .ignore_unknown_fields = true,
        }) catch return error.SnapshotTransferProtocolUpgradeRequired;
        defer parsed.deinit();
        if (parsed.value.snapshot_transfer_protocol_version < snapshot_transfer.protocol_version or
            parsed.value.snapshot_transfer_route_version < snapshot_transfer.http_route_version or
            parsed.value.snapshot_max_chunk_bytes < snapshot_transfer.min_chunk_bytes or
            parsed.value.snapshot_max_chunk_bytes > snapshot_transfer.max_chunk_bytes)
            return error.SnapshotTransferProtocolUpgradeRequired;
        return .{ .max_chunk_bytes = parsed.value.snapshot_max_chunk_bytes };
    }

    fn sendLegacySnapshot(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
        uri: []const u8,
        headers: []const common.RequestHeader,
        body: []const u8,
        cancellation: *common.RequestCancellation,
    ) !void {
        var resp = try self.executor.execute(self.alloc, .{
            .method = .POST,
            .uri = uri,
            .headers = headers,
            .source_node_id = if (req.from == 0) null else req.from,
            .content_type = "application/x-antflydb-raft-snapshot",
            .body = body,
            .timeout_ms = self.cfg.request_timeout_ms,
            .cancellation = cancellation,
        });
        defer resp.deinit(self.alloc);
        return mapSnapshotUploadStatus(resp.status);
    }

    fn sendChunkedSnapshot(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
        snapshot_id: []const u8,
        uri: []const u8,
        identity_headers: []const common.RequestHeader,
        peer_max_chunk_bytes: usize,
        cancellation: *common.RequestCancellation,
    ) !void {
        if (self.cfg.chunk_size < snapshot_transfer.min_chunk_bytes or
            self.cfg.chunk_size > snapshot_transfer.max_chunk_bytes)
            return error.InvalidSnapshotChunkSize;
        if (peer_max_chunk_bytes < snapshot_transfer.min_chunk_bytes or
            peer_max_chunk_bytes > snapshot_transfer.max_chunk_bytes)
            return error.InvalidSnapshotChunkSize;
        const transfer_chunk_size = @min(self.cfg.chunk_size, peer_max_chunk_bytes);
        const deadline_ns = self.transferDeadlineNs();
        const manifest: snapshot_transfer.Manifest = .{
            .group_id = req.group_id,
            .from = req.from,
            .to = req.to,
            .request_term = req.term,
            .metadata = req.snapshot.metadata,
            .data_len = req.snapshot.data.len,
            .digest = snapshot_transfer.digest(req.snapshot.data),
        };
        const encoded_manifest = try snapshot_transfer.encode(self.alloc, manifest);
        defer self.alloc.free(encoded_manifest);
        const generation = try snapshot_transfer.generationFromEncodedManifest(encoded_manifest);
        const encoded_generation = snapshot_transfer.encodeGeneration(generation);

        var grant: ?managed_peer.UploadGrant = null;
        if (try managed_peer.requiresGrant(req.snapshot.data)) {
            const authority = self.cfg.managed_peer_authority orelse return error.SnapshotTransferProtocolUpgradeRequired;
            const base = try baseUriFromLegacySnapshotUri(self.alloc, uri, routes.Routes.snapshot_upload_v2, snapshot_id) orelse return error.InvalidSnapshotTransferOperation;
            defer self.alloc.free(base);
            const probe_uri = try routes.Routes.join(self.alloc, base, managed_peer.path);
            defer self.alloc.free(probe_uri);
            grant = try authority.negotiate(self.alloc, self.executor, probe_uri, .{ .group = req.group_id, .from = req.from, .to = req.to, .generation = generation }, .{ .metadata = req.snapshot.metadata, .leader_term = req.term }, try self.requestTimeoutUntil(deadline_ns), cancellation);
        }
        var begin_headers: [8]common.RequestHeader = undefined;
        var begin_count = appendTransferHeaders(&begin_headers, identity_headers, &encoded_generation, "begin", null, null);
        if (grant) |*value| {
            begin_headers[begin_count] = .{ .name = managed_peer.grant_header, .value = value };
            begin_count += 1;
        }
        try self.executeExpectedSuccess(.{
            .method = .POST,
            .uri = uri,
            .headers = begin_headers[0..begin_count],
            .source_node_id = if (req.from == 0) null else req.from,
            .content_type = "application/x-antflydb-raft-snapshot-manifest-v2",
            .body = encoded_manifest,
            .timeout_ms = try self.requestTimeoutUntil(deadline_ns),
            .cancellation = cancellation,
        });
        errdefer {
            var abort_headers: [7]common.RequestHeader = undefined;
            const abort_count = appendTransferHeaders(&abort_headers, identity_headers, &encoded_generation, "abort", null, null);
            self.executeExpectedSuccess(.{
                .method = .DELETE,
                .uri = uri,
                .headers = abort_headers[0..abort_count],
                .source_node_id = if (req.from == 0) null else req.from,
                // Cleanup gets its own bounded attempt even when the transfer
                // context was canceled by a failed chunk.
                .timeout_ms = self.cfg.request_timeout_ms,
            }) catch |err| std.log.warn("snapshot upload abort deferred uri={s} err={s}", .{
                uri,
                @errorName(err),
            });
        }

        try self.sendSnapshotChunks(
            req,
            uri,
            identity_headers,
            encoded_generation,
            transfer_chunk_size,
            grant != null,
            deadline_ns,
            cancellation,
        );

        var commit_headers: [8]common.RequestHeader = undefined;
        var commit_count = appendTransferHeaders(&commit_headers, identity_headers, &encoded_generation, "commit", null, null);
        if (grant) |*value| {
            commit_headers[commit_count] = .{ .name = managed_peer.grant_header, .value = value };
            commit_count += 1;
        }
        try self.executeExpectedSuccess(.{
            .method = .POST,
            .uri = uri,
            .headers = commit_headers[0..commit_count],
            .source_node_id = if (req.from == 0) null else req.from,
            .timeout_ms = try self.requestTimeoutUntil(deadline_ns),
            .cancellation = cancellation,
        });
    }

    fn sendSnapshotChunks(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
        uri: []const u8,
        identity_headers: []const common.RequestHeader,
        encoded_generation: [snapshot_transfer.generation_hex_len]u8,
        chunk_size: usize,
        protected_native: bool,
        deadline_ns: u64,
        cancellation: *common.RequestCancellation,
    ) !void {
        if (req.snapshot.data.len == 0) return;
        const chunk_count = std.math.divCeil(usize, req.snapshot.data.len, chunk_size) catch unreachable;
        const worker_count = if (self.executor.supportsConcurrentRequests())
            @min(chunk_count, self.cfg.max_parallel_chunks)
        else
            1;
        const Context = struct {
            transport: *HttpSnapshotTransport,
            req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
            uri: []const u8,
            identity_headers: []const common.RequestHeader,
            generation: [snapshot_transfer.generation_hex_len]u8,
            chunk_size: usize,
            deadline_ns: u64,
            cancellation: *common.RequestCancellation,
            next_offset: std.atomic.Value(usize) = .init(0),
            failed: std.atomic.Value(bool) = .init(false),
            error_mutex: std.atomic.Mutex = .unlocked,
            first_error: ?anyerror = null,

            fn recordFailure(ctx: *@This(), err: anyerror) void {
                ctx.failed.store(true, .release);
                platform_sync.lockYielding(&ctx.error_mutex);
                if (ctx.first_error == null) ctx.first_error = err;
                ctx.error_mutex.unlock();
                // Publish the causal error before waking sibling requests;
                // otherwise a canceled sibling can obscure it with Cancelled.
                ctx.cancellation.cancel();
            }

            fn run(ctx: *@This()) void {
                while (!ctx.failed.load(.acquire)) {
                    const offset = ctx.next_offset.fetchAdd(ctx.chunk_size, .monotonic);
                    if (offset >= ctx.req.snapshot.data.len) return;
                    ctx.send(offset) catch |err| {
                        ctx.recordFailure(err);
                        return;
                    };
                }
            }

            fn send(ctx: *@This(), offset: usize) !void {
                const end = @min(ctx.req.snapshot.data.len, offset + ctx.chunk_size);
                var offset_buf: [32]u8 = undefined;
                const encoded_offset = try std.fmt.bufPrint(&offset_buf, "{d}", .{offset});
                var headers: [8]common.RequestHeader = undefined;
                const count = appendTransferHeaders(
                    &headers,
                    ctx.identity_headers,
                    &ctx.generation,
                    "chunk",
                    encoded_offset,
                    null,
                );
                try ctx.transport.executeExpectedSuccessWithAllocator(std.heap.page_allocator, .{
                    .method = .PUT,
                    .uri = ctx.uri,
                    .headers = headers[0..count],
                    .source_node_id = if (ctx.req.from == 0) null else ctx.req.from,
                    .content_type = "application/x-antflydb-raft-snapshot-chunk-v2",
                    .body = ctx.req.snapshot.data[offset..end],
                    .timeout_ms = try ctx.transport.requestTimeoutUntil(ctx.deadline_ns),
                    .cancellation = ctx.cancellation,
                });
            }
        };
        var ctx = Context{
            .transport = self,
            .req = req,
            .uri = uri,
            .identity_headers = identity_headers,
            .generation = encoded_generation,
            .chunk_size = chunk_size,
            .deadline_ns = deadline_ns,
            .cancellation = cancellation,
        };
        if (worker_count == 1) {
            Context.run(&ctx);
        } else {
            if (protected_native) {
                // The receiver admits the cipher header before it stages
                // out-of-order body bytes. Keep the rest of the fan-out.
                try ctx.send(0);
                ctx.next_offset.store(chunk_size, .monotonic);
            }
            var group: std.Io.Group = .init;
            for (0..worker_count) |_| group.async(self.artifact_io, Context.run, .{&ctx});
            group.await(self.artifact_io) catch |err| ctx.recordFailure(err);
        }
        if (ctx.first_error) |err| return err;
    }

    fn executeExpectedSuccess(self: *HttpSnapshotTransport, req: common.HttpRequest) !void {
        return self.executeExpectedSuccessWithAllocator(self.alloc, req);
    }

    fn executeExpectedSuccessWithAllocator(
        self: *HttpSnapshotTransport,
        alloc: std.mem.Allocator,
        req: common.HttpRequest,
    ) !void {
        var resp = try self.executor.execute(alloc, req);
        defer resp.deinit(alloc);
        return mapSnapshotUploadStatus(resp.status);
    }

    fn mapSnapshotUploadStatus(status: u16) !void {
        return switch (status) {
            200...299 => {},
            403 => error.ManagedSnapshotPeerRejected,
            409 => error.SnapshotArtifactGenerationConflict,
            413 => error.SnapshotArtifactTooLarge,
            429 => error.SnapshotArtifactPressure,
            else => error.UnexpectedHttpStatus,
        };
    }

    fn fetchSnapshot(
        ptr: *anyopaque,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest,
        receiver: raft_engine.runtime.snapshot_transport_iface.SnapshotReceiver,
    ) !void {
        const self: *HttpSnapshotTransport = @ptrCast(@alignCast(ptr));
        if (managed_peer.isCohortArtifact(req.locator.snapshot_id)) return error.SnapshotTransferProtocolUpgradeRequired;
        const format = effectiveLocatorFormat(req.locator, routes.Routes.snapshot_fetch_v2);
        const pinned = managed_peer.artifactGeneration(req.locator.snapshot_id) catch null;
        const managed = if (self.cfg.managed_peer_authority) |authority| try authority.requires_protection(authority.ptr, req.group_id) else false;
        if (managed != (pinned != null) or (managed and (format != .chunked_manifest_v2 or managed_peer.Authority.withCredentials(self.cfg.managed_peer_authority) == null)))
            return error.SnapshotTransferProtocolUpgradeRequired;
        if (self.cfg.chunk_size < snapshot_transfer.min_chunk_bytes or
            self.cfg.chunk_size > snapshot_transfer.max_chunk_bytes)
            return error.InvalidSnapshotChunkSize;
        switch (effectiveLocatorFormat(req.locator, routes.Routes.snapshot_fetch_v2)) {
            .legacy_envelope_v1 => return try self.fetchSnapshotLegacy(req, receiver),
            .chunked_manifest_v2 => return try self.fetchSnapshotV2Resolved(req, receiver, false),
            .unknown => self.fetchSnapshotLegacy(req, receiver) catch |err| switch (err) {
                // Pre-version locators historically referred to v1. Only a
                // definitive absence permits probing v2; transport failures
                // remain ambiguous and must not silently change protocols.
                error.SnapshotArtifactNotFound => return try self.fetchSnapshotV2Resolved(req, receiver, true),
                else => return err,
            },
        }
    }

    fn fetchSnapshotLegacy(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest,
        receiver: raft_engine.runtime.snapshot_transport_iface.SnapshotReceiver,
    ) !void {
        var legacy = try self.executor.execute(self.alloc, .{
            .method = .GET,
            .uri = req.locator.uri,
            .timeout_ms = self.cfg.request_timeout_ms,
        });
        defer legacy.deinit(self.alloc);
        try mapSnapshotFetchStatus(legacy.status);
        if (legacy.body.len > self.cfg.legacy_fallback_max_request_bytes)
            return error.SnapshotTooLarge;
        var snapshot = try decodeSnapshotEnvelopeWithLimits(self.alloc, legacy.body, .{
            .max_snapshot_bytes = self.cfg.max_snapshot_bytes,
        });
        var snapshot_owned = true;
        defer if (snapshot_owned) snapshot.deinit(self.alloc);
        const data_len = snapshot.data.len;
        var admission_owned = try receiver.admitSnapshot(req, data_len);
        errdefer if (admission_owned) receiver.cancelSnapshotAdmission(data_len);
        var admitted_req = req;
        admitted_req.admission_reserved = admission_owned;
        admitted_req.admitted_snapshot_bytes = if (admission_owned) data_len else 0;
        admission_owned = false;
        snapshot_owned = false;
        try receiver.receiveSnapshot(admitted_req, snapshot);
        var release = self.executor.execute(self.alloc, .{
            .method = .DELETE,
            .uri = req.locator.uri,
            .timeout_ms = self.cfg.request_timeout_ms,
        }) catch |err| {
            // Release was added after the v1 transfer. Consumption succeeded,
            // so an older server must not turn it into a failed restore; its
            // TTL cleanup remains the compatibility fallback.
            std.log.warn("legacy snapshot fetch artifact release deferred snapshot_id={s} err={s}", .{
                req.locator.snapshot_id,
                @errorName(err),
            });
            return;
        };
        defer release.deinit(self.alloc);
        if (release.status < 200 or release.status >= 300) {
            std.log.warn("legacy snapshot fetch artifact release deferred snapshot_id={s} status={d}", .{
                req.locator.snapshot_id,
                release.status,
            });
        }
    }

    fn fetchSnapshotV2Resolved(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest,
        receiver: raft_engine.runtime.snapshot_transport_iface.SnapshotReceiver,
        require_capability: bool,
    ) !void {
        const target = (try self.resolveV2FetchTarget(req)) orelse
            return error.SnapshotTransferProtocolUpgradeRequired;
        defer target.deinit(self.alloc);
        var cancellation: common.RequestCancellation = .{};
        const value = self.peerSnapshotV2Capabilities(target.capabilities_uri, 0, &cancellation) catch |err| switch (err) {
            error.SnapshotTransferProtocolUpgradeRequired => return if (require_capability)
                error.SnapshotArtifactNotFound
            else
                error.SnapshotTransferProtocolUpgradeRequired,
            else => return err,
        };
        return try self.fetchSnapshotV2(req, receiver, target.fetch_uri, value.max_chunk_bytes, null);
    }

    const CohortFetchFence = struct {
        offer: CheckpointOffer,
        commitment: [32]u8,
        voters: []const u64,
        cancelled: ?*const std.atomic.Value(bool),
    };

    pub fn probeCohortReceiver(self: *HttpSnapshotTransport, base_uri: []const u8, group: u64, recipient: u64, commitment: [32]u8, cut: managed_peer.CheckpointCut, shutdown: ?*const std.atomic.Value(bool)) !void {
        const authority = self.cfg.managed_peer_authority orelse return error.SnapshotTransferProtocolUpgradeRequired;
        const probe_uri = try routes.Routes.join(self.alloc, base_uri, managed_peer.path);
        defer self.alloc.free(probe_uri);
        var nonce: snapshot_transfer.Generation = undefined;
        try self.artifact_io.randomSecure(&nonce);
        var cancellation: common.RequestCancellation = .{ .borrowed = shutdown };
        try authority.probeCohort(self.alloc, self.executor, probe_uri, .{
            .group = group,
            .from = authority.local_node_id,
            .to = recipient,
            .generation = nonce,
            .bootstrap_term = cut.leader_term,
            .cohort = commitment,
        }, cut, self.cfg.request_timeout_ms, &cancellation);
    }

    /// Fetch an offer received on an authenticated cohort channel. The caller
    /// supplies the enrolled donor endpoint and rechecks Raft before cutover.
    pub fn fetchCohortCheckpoint(self: *HttpSnapshotTransport, base_uri: []const u8, group: u64, donor: u64, commitment: [32]u8, voters: []const u64, offer: CheckpointOffer, receiver: raft_engine.runtime.snapshot_transport_iface.SnapshotReceiver, cancelled: ?*const std.atomic.Value(bool)) !void {
        if (self.cfg.managed_peer_authority == null) return error.SnapshotTransferProtocolUpgradeRequired;
        const snapshot_id = managed_peer.cohortArtifactId(offer.generation);
        const fetch_path = try routes.Routes.snapshotFetchPathV2(self.alloc, &snapshot_id);
        defer self.alloc.free(fetch_path);
        const fetch_uri = try routes.Routes.join(self.alloc, base_uri, fetch_path);
        defer self.alloc.free(fetch_uri);
        const capabilities_uri = try routes.Routes.join(self.alloc, base_uri, routes.Routes.capabilities);
        defer self.alloc.free(capabilities_uri);
        var cancellation: common.RequestCancellation = .{ .borrowed = cancelled };
        const capabilities = try self.peerSnapshotV2Capabilities(capabilities_uri, 0, &cancellation);
        try self.fetchSnapshotV2(.{
            .group_id = group,
            .from = donor,
            .term = offer.leader_term,
            .locator = .{ .snapshot_id = &snapshot_id, .uri = fetch_uri, .format = .chunked_manifest_v2 },
        }, receiver, fetch_uri, capabilities.max_chunk_bytes, .{ .offer = offer, .commitment = commitment, .voters = voters, .cancelled = cancelled });
    }

    fn mapSnapshotFetchStatus(status: u16) !void {
        return switch (status) {
            200...299 => {},
            404 => error.SnapshotArtifactNotFound,
            403 => error.ManagedSnapshotPeerRejected,
            410 => error.SnapshotArtifactExpired,
            409 => error.SnapshotArtifactGenerationConflict,
            503 => error.SnapshotAdmissionBackpressure,
            else => error.UnexpectedHttpStatus,
        };
    }

    const V2FetchTarget = struct {
        fetch_uri: []u8,
        capabilities_uri: []u8,

        pub fn deinit(self: @This(), alloc: std.mem.Allocator) void {
            alloc.free(self.fetch_uri);
            alloc.free(self.capabilities_uri);
        }
    };

    fn resolveV2FetchTarget(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest,
    ) !?V2FetchTarget {
        if (effectiveLocatorFormat(req.locator, routes.Routes.snapshot_fetch_v2) == .chunked_manifest_v2) {
            if (try baseUriFromLegacySnapshotUri(
                self.alloc,
                req.locator.uri,
                routes.Routes.snapshot_fetch_v2,
                req.locator.snapshot_id,
            )) |base| {
                defer self.alloc.free(base);
                const fetch_uri = try self.alloc.dupe(u8, req.locator.uri);
                errdefer self.alloc.free(fetch_uri);
                return .{
                    .fetch_uri = fetch_uri,
                    .capabilities_uri = try routes.Routes.join(self.alloc, base, routes.Routes.capabilities),
                };
            }
        }
        const base_uri: ?[]u8 = if (self.resolver) |resolver|
            resolver.resolveBaseUri(self.alloc, req.group_id, req.from) catch
                try baseUriFromLegacySnapshotUri(
                    self.alloc,
                    req.locator.uri,
                    routes.Routes.snapshot_fetch,
                    req.locator.snapshot_id,
                )
        else
            try baseUriFromLegacySnapshotUri(
                self.alloc,
                req.locator.uri,
                routes.Routes.snapshot_fetch,
                req.locator.snapshot_id,
            );
        const base = base_uri orelse return null;
        defer self.alloc.free(base);
        const fetch_path = try routes.Routes.snapshotFetchPathV2(self.alloc, req.locator.snapshot_id);
        defer self.alloc.free(fetch_path);
        const fetch_uri = try routes.Routes.join(self.alloc, base, fetch_path);
        errdefer self.alloc.free(fetch_uri);
        return .{
            .fetch_uri = fetch_uri,
            .capabilities_uri = try routes.Routes.join(self.alloc, base, routes.Routes.capabilities),
        };
    }

    // The negotiated grant selects the allowed framing before any response
    // bytes reach the staging file. Recheck after full digest verification.
    const FetchPolicy = union(http_server.SnapshotStore.Payload) {
        ordinary,
        protected_native: []const u8,
        signed_cohort: []const u8,

        fn header(self: @This()) ?[]const u8 {
            return switch (self) {
                .ordinary => null,
                .protected_native, .signed_cohort => |value| value,
            };
        }

        fn accepts(self: @This(), bytes: []const u8) bool {
            return std.meta.activeTag(self).accepts(bytes);
        }
    };

    fn fetchSnapshotV2(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest,
        receiver: raft_engine.runtime.snapshot_transport_iface.SnapshotReceiver,
        fetch_uri: []const u8,
        peer_max_chunk_bytes: usize,
        cohort: ?CohortFetchFence,
    ) !void {
        if (peer_max_chunk_bytes < snapshot_transfer.min_chunk_bytes or
            peer_max_chunk_bytes > snapshot_transfer.max_chunk_bytes)
            return error.InvalidSnapshotChunkSize;
        const transfer_chunk_size = @min(self.cfg.chunk_size, peer_max_chunk_bytes);
        const deadline_ns = self.transferDeadlineNs();
        var cancellation: common.RequestCancellation = .{ .borrowed = if (cohort) |fence| fence.cancelled else null };
        const id = if (cohort) |fence| fence.offer.generation else managed_peer.artifactGeneration(req.locator.snapshot_id) catch null;
        const grant: ?managed_peer.ReadGrant = if (id) |pinned_id| pin: {
            const authority = self.cfg.managed_peer_authority orelse return error.SnapshotTransferProtocolUpgradeRequired;
            const base = try baseUriFromLegacySnapshotUri(self.alloc, fetch_uri, routes.Routes.snapshot_fetch_v2, req.locator.snapshot_id) orelse return error.InvalidSnapshotTransferOperation;
            defer self.alloc.free(base);
            const probe = try routes.Routes.join(self.alloc, base, managed_peer.path);
            defer self.alloc.free(probe);
            break :pin try authority.negotiateRead(self.alloc, self.executor, probe, .{ .group = req.group_id, .from = req.from, .to = authority.local_node_id, .generation = pinned_id, .bootstrap_read = true, .bootstrap_term = req.term, .cohort = if (cohort) |fence| fence.commitment else null }, try self.requestTimeoutUntil(deadline_ns), &cancellation);
        } else null;
        const manifest_headers = [_]common.RequestHeader{
            .{ .name = "x-antfly-raft-snapshot-protocol", .value = "2" },
            .{ .name = "x-antfly-raft-snapshot-operation", .value = "manifest" },
            .{ .name = managed_peer.read_grant_header, .value = if (grant) |*g| g.header() else "" },
        };
        var resp = try self.executor.execute(self.alloc, .{
            .method = .GET,
            .uri = fetch_uri,
            .headers = manifest_headers[0 .. 2 + @as(usize, @intFromBool(grant != null))],
            .timeout_ms = try self.requestTimeoutUntil(deadline_ns),
            .max_response_bytes = snapshot_transfer.max_manifest_bytes,
            .cancellation = &cancellation,
        });
        defer resp.deinit(self.alloc);
        try mapSnapshotFetchStatus(resp.status);
        if (resp.content_type == null or
            !std.mem.eql(u8, resp.content_type.?, "application/x-antflydb-raft-snapshot-manifest-v2"))
            return error.InvalidSnapshotManifestResponse;

        var manifest = try snapshot_transfer.decode(self.alloc, resp.body);
        defer manifest.deinit(self.alloc);
        const generation = try snapshot_transfer.generationFromEncodedManifest(resp.body);
        const encoded_generation = snapshot_transfer.encodeGeneration(generation);
        if (grant) |g| if (!std.mem.eql(u8, &generation, &g.transfer.generation)) return error.SnapshotTransferIdentityMismatch;
        if (manifest.group_id != req.group_id)
            return error.SnapshotTransferIdentityMismatch;
        switch (manifest.purpose()) {
            .bootstrap_artifact => |artifact| if (artifact.owner_node_id != req.from)
                return error.SnapshotTransferIdentityMismatch,
            .live_install => return error.SnapshotTransferIdentityMismatch,
        }
        if (cohort) |fence| {
            if (grant == null) return error.ManagedSnapshotPeerRejected;
            try fence.offer.requireArtifact(manifest, generation, req.group_id, req.from, fence.voters);
        }
        if (grant) |*g| try self.cfg.managed_peer_authority.?.verifyGrantAndCheckpoint(self.alloc, g.transfer, g.proof(), .recipient, .{ .metadata = manifest.metadata, .leader_term = req.term });
        if (manifest.data_len > self.cfg.max_snapshot_bytes) return error.SnapshotTooLarge;
        const data_len = std.math.cast(usize, manifest.data_len) orelse return error.SnapshotTooLarge;
        var admission_owned = try receiver.admitSnapshot(req, data_len);
        errdefer if (admission_owned) receiver.cancelSnapshotAdmission(data_len);
        const policy: FetchPolicy = if (grant) |*g|
            if (cohort != null) .{ .signed_cohort = g.header() } else .{ .protected_native = g.header() }
        else
            .ordinary;
        var snapshot = try self.fetchSnapshotArtifact(
            req,
            fetch_uri,
            encoded_generation,
            transfer_chunk_size,
            data_len,
            manifest.digest,
            policy,
            deadline_ns,
            &cancellation,
        );
        var snapshot_owned = true;
        defer if (snapshot_owned) snapshot.deinit(self.alloc);
        if (!policy.accepts(snapshot.data)) return error.ManagedSnapshotPeerRejected;
        if (grant) |*g| try self.cfg.managed_peer_authority.?.verifyGrantAndCheckpoint(self.alloc, g.transfer, g.proof(), .recipient, .{ .metadata = manifest.metadata, .leader_term = req.term });
        const metadata = manifest.metadata;
        manifest.metadata = .{};
        snapshot.metadata = metadata;
        // SnapshotReceiver owns both allocations once invoked, even when Raft
        // admission returns an error. Relinquish locally before the call so an
        // error cannot double-free the receiver's message.
        var admitted_req = req;
        if (grant) |*g| admitted_req.authorization = g.authorization();
        admitted_req.admission_reserved = admission_owned;
        admitted_req.admitted_snapshot_bytes = if (admission_owned) data_len else 0;
        admission_owned = false;
        snapshot_owned = false;
        try receiver.receiveSnapshot(admitted_req, snapshot);
        // Multiple enrolled voters can need the same recovery cut. The donor
        // retains managed artifacts under its bounded expiry and fetch leases.
        if (grant != null) return;

        const release_headers = [_]common.RequestHeader{
            .{ .name = "x-antfly-raft-snapshot-protocol", .value = "2" },
            .{ .name = "x-antfly-raft-snapshot-operation", .value = "release" },
            .{ .name = "x-antfly-raft-snapshot-generation", .value = &encoded_generation },
        };
        self.executeExpectedSuccess(.{
            .method = .DELETE,
            .uri = fetch_uri,
            .headers = &release_headers,
            .timeout_ms = self.cfg.request_timeout_ms,
        }) catch |err| std.log.warn("snapshot fetch artifact release deferred snapshot_id={s} err={s}", .{
            req.locator.snapshot_id,
            @errorName(err),
        });
    }

    fn fetchSnapshotArtifact(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest,
        fetch_uri: []const u8,
        encoded_generation: [snapshot_transfer.generation_hex_len]u8,
        chunk_size: usize,
        data_len: usize,
        expected_digest: [snapshot_transfer.digest_len]u8,
        policy: FetchPolicy,
        deadline_ns: u64,
        cancellation: *common.RequestCancellation,
    ) !raft_engine.core.types.Snapshot {
        if (data_len == 0) {
            const actual = snapshot_transfer.digest("");
            if (!std.mem.eql(u8, &actual, &expected_digest))
                return error.SnapshotChecksumMismatch;
            return .{};
        }
        try self.staging_budget.reserve(data_len);
        var staging_reservation_owned = true;
        defer if (staging_reservation_owned) self.staging_budget.release(data_len);
        const file_io = self.artifact_io;
        try fs_paths.createDirPathPortable(file_io, self.cfg.root_dir);
        var nonce: [16]u8 = undefined;
        file_io.random(&nonce);
        const staging_path = try std.fmt.allocPrint(
            self.alloc,
            "{s}/{s}{d}-{s}{s}",
            .{
                self.cfg.root_dir,
                snapshot_fetch_staging_prefix,
                req.group_id,
                std.fmt.bytesToHex(&nonce, .lower),
                snapshot_fetch_staging_suffix,
            },
        );
        defer self.alloc.free(staging_path);
        // Every worker, the digest check, and the eventual mapping use the
        // same exclusively created inode. Positional writes are disjoint and
        // all workers are joined before this owner closes the descriptor.
        const staging = try snapshot_files.create(file_io, .cwd(), staging_path, .exclusive);
        var staging_exists = true;
        defer if (staging_exists) std.Io.Dir.cwd().deleteFile(file_io, staging_path) catch {};
        var staging_open = true;
        defer if (staging_open) staging.close(file_io);
        if (comptime mapped_fetch) {
            // Even a process crash cannot leave a named partial payload.
            try std.Io.Dir.cwd().deleteFile(file_io, staging_path);
            staging_exists = false;
            try fs_paths.syncDirPortable(file_io, self.cfg.root_dir);
        }
        try staging.setLength(file_io, data_len);

        try self.fetchSnapshotChunksToFile(
            fetch_uri,
            encoded_generation,
            chunk_size,
            data_len,
            staging,
            policy,
            file_io,
            deadline_ns,
            cancellation,
        );

        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        var hash_buffer: [256 * 1024]u8 = undefined;
        var hash_offset: u64 = 0;
        while (hash_offset < data_len) {
            const wanted: usize = @intCast(@min(hash_buffer.len, data_len - hash_offset));
            const read = try staging.readPositionalAll(file_io, hash_buffer[0..wanted], hash_offset);
            if (read != wanted) return error.SnapshotArtifactTruncated;
            hasher.update(hash_buffer[0..read]);
            hash_offset += read;
        }
        var actual_digest: [snapshot_transfer.digest_len]u8 = undefined;
        hasher.final(&actual_digest);
        if (!std.mem.eql(u8, &actual_digest, &expected_digest))
            return error.SnapshotChecksumMismatch;
        try staging.sync(file_io);

        var snapshot: raft_engine.core.types.Snapshot = .{};
        if (comptime mapped_fetch) {
            const mapped = try std.posix.mmap(
                null,
                data_len,
                .{ .READ = true },
                .{ .TYPE = .SHARED },
                staging.handle,
                0,
            );
            errdefer std.posix.munmap(mapped);
            std.posix.madvise(mapped.ptr, mapped.len, std.posix.MADV.SEQUENTIAL) catch {};
            staging.close(file_io);
            staging_open = false;
            const owner = try self.alloc.create(MappedFetchOwner);
            errdefer self.alloc.destroy(owner);
            self.staging_budget.retain();
            var budget_ref_owned = true;
            errdefer if (budget_ref_owned) self.staging_budget.releaseRef();
            owner.* = .{
                .alloc = self.alloc,
                .mapped = mapped,
                .staging_budget = self.staging_budget,
                .reserved_bytes = data_len,
            };
            snapshot.data = mapped;
            try snapshot.shareExternalData(self.alloc, .{
                .ptr = owner,
                .release = MappedFetchOwner.release,
            }, null);
            budget_ref_owned = false;
            staging_reservation_owned = false;
            return snapshot;
        } else {
            // Compatibility targets without a native mapping API retain a
            // finite copy; supported POSIX production targets remain fully
            // artifact-backed for O(chunk) heap usage.
            snapshot.data = try self.alloc.alloc(u8, data_len);
            errdefer self.alloc.free(snapshot.data);
            const read = try staging.readPositionalAll(file_io, snapshot.data, 0);
            if (read != data_len) return error.SnapshotArtifactTruncated;
            staging.close(file_io);
            staging_open = false;
            try std.Io.Dir.cwd().deleteFile(file_io, staging_path);
            staging_exists = false;
            try fs_paths.syncDirPortable(file_io, self.cfg.root_dir);
            return snapshot;
        }
    }

    fn fetchSnapshotChunksToFile(
        self: *HttpSnapshotTransport,
        fetch_uri: []const u8,
        encoded_generation: [snapshot_transfer.generation_hex_len]u8,
        chunk_size: usize,
        data_len: usize,
        staging: std.Io.File,
        policy: FetchPolicy,
        file_io: std.Io,
        deadline_ns: u64,
        cancellation: *common.RequestCancellation,
    ) !void {
        const chunk_count = std.math.divCeil(usize, data_len, chunk_size) catch unreachable;
        const worker_count = if (self.executor.supportsConcurrentRequests())
            @min(chunk_count, self.cfg.max_parallel_chunks)
        else
            1;
        const Context = struct {
            transport: *HttpSnapshotTransport,
            fetch_uri: []const u8,
            generation: [snapshot_transfer.generation_hex_len]u8,
            chunk_size: usize,
            data_len: usize,
            file: std.Io.File,
            policy: FetchPolicy,
            file_io: std.Io,
            deadline_ns: u64,
            cancellation: *common.RequestCancellation,
            next_offset: std.atomic.Value(usize) = .init(0),
            failed: std.atomic.Value(bool) = .init(false),
            error_mutex: std.atomic.Mutex = .unlocked,
            first_error: ?anyerror = null,

            fn recordFailure(ctx: *@This(), err: anyerror) void {
                ctx.failed.store(true, .release);
                platform_sync.lockYielding(&ctx.error_mutex);
                if (ctx.first_error == null) ctx.first_error = err;
                ctx.error_mutex.unlock();
                // Publish the causal error before waking sibling requests;
                // otherwise a canceled sibling can obscure it with Cancelled.
                ctx.cancellation.cancel();
            }

            fn run(ctx: *@This()) void {
                while (!ctx.failed.load(.acquire)) {
                    const offset = ctx.next_offset.fetchAdd(ctx.chunk_size, .monotonic);
                    if (offset >= ctx.data_len) return;
                    ctx.fetchChunk(offset) catch |err| {
                        ctx.recordFailure(err);
                        return;
                    };
                }
            }

            fn fetchChunk(ctx: *@This(), offset: usize) !void {
                const requested = @min(ctx.chunk_size, ctx.data_len - offset);
                var offset_buf: [32]u8 = undefined;
                var length_buf: [32]u8 = undefined;
                const grant = ctx.policy.header();
                const headers = [_]common.RequestHeader{
                    .{ .name = "x-antfly-raft-snapshot-protocol", .value = "2" },
                    .{ .name = "x-antfly-raft-snapshot-operation", .value = "chunk" },
                    .{ .name = "x-antfly-raft-snapshot-generation", .value = &ctx.generation },
                    .{ .name = "x-antfly-raft-snapshot-offset", .value = try std.fmt.bufPrint(&offset_buf, "{d}", .{offset}) },
                    .{ .name = "x-antfly-raft-snapshot-chunk-length", .value = try std.fmt.bufPrint(&length_buf, "{d}", .{requested}) },
                    .{ .name = managed_peer.read_grant_header, .value = grant orelse "" },
                };
                const response_alloc = std.heap.page_allocator;
                var response = try ctx.transport.executor.execute(response_alloc, .{
                    .method = .GET,
                    .uri = ctx.fetch_uri,
                    .headers = headers[0 .. 5 + @as(usize, @intFromBool(grant != null))],
                    .timeout_ms = try ctx.transport.requestTimeoutUntil(ctx.deadline_ns),
                    .max_response_bytes = requested,
                    .cancellation = ctx.cancellation,
                });
                defer response.deinit(response_alloc);
                try mapSnapshotFetchStatus(response.status);
                if (response.content_type == null or
                    !std.mem.eql(u8, response.content_type.?, "application/x-antflydb-raft-snapshot-chunk-v2") or
                    response.body.len != requested) return error.InvalidSnapshotChunkResponse;
                if (offset == 0 and !ctx.policy.accepts(response.body)) return error.ManagedSnapshotPeerRejected;
                try ctx.file.writePositionalAll(ctx.file_io, response.body, offset);
            }
        };
        var ctx = Context{
            .transport = self,
            .fetch_uri = fetch_uri,
            .generation = encoded_generation,
            .chunk_size = chunk_size,
            .data_len = data_len,
            .file = staging,
            .policy = policy,
            .file_io = file_io,
            .deadline_ns = deadline_ns,
            .cancellation = cancellation,
        };
        if (worker_count == 1) {
            Context.run(&ctx);
        } else {
            if (policy != .ordinary) {
                // Only the protected paths need a serial first request.
                // Do not let later workers stage bytes before admission.
                try ctx.fetchChunk(0);
                ctx.next_offset.store(chunk_size, .monotonic);
            }
            var group: std.Io.Group = .init;
            for (0..worker_count) |_| group.async(self.artifact_io, Context.run, .{&ctx});
            group.await(self.artifact_io) catch |err| ctx.recordFailure(err);
        }
        if (ctx.first_error) |err| return err;
    }

    fn appendTransferHeaders(
        out: []common.RequestHeader,
        identity: []const common.RequestHeader,
        generation: []const u8,
        operation: []const u8,
        offset: ?[]const u8,
        chunk_length: ?[]const u8,
    ) usize {
        std.debug.assert(out.len >= identity.len + 3 + @intFromBool(offset != null) + @intFromBool(chunk_length != null));
        @memcpy(out[0..identity.len], identity);
        var count = identity.len;
        out[count] = .{ .name = "x-antfly-raft-snapshot-protocol", .value = "2" };
        count += 1;
        out[count] = .{ .name = "x-antfly-raft-snapshot-operation", .value = operation };
        count += 1;
        out[count] = .{ .name = "x-antfly-raft-snapshot-generation", .value = generation };
        count += 1;
        if (offset) |value| {
            out[count] = .{ .name = "x-antfly-raft-snapshot-offset", .value = value };
            count += 1;
        }
        if (chunk_length) |value| {
            out[count] = .{ .name = "x-antfly-raft-snapshot-chunk-length", .value = value };
            count += 1;
        }
        return count;
    }

    fn resolveUploadUri(
        self: *HttpSnapshotTransport,
        req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest,
        snapshot_id: []const u8,
    ) ![]u8 {
        if (req.locator) |locator| {
            if (locator.uri.len > 0) return try self.alloc.dupe(u8, locator.uri);
        }
        if (self.resolver) |resolver| {
            return try resolver.resolveUploadUri(self.alloc, req.group_id, req.to, snapshot_id);
        }
        return error.MissingSnapshotUploadUri;
    }

    pub fn encodeSnapshotEnvelope(alloc: std.mem.Allocator, snapshot: raft_engine.core.types.Snapshot) ![]u8 {
        return try encodeSnapshotEnvelopeExact(alloc, snapshot, try snapshotEnvelopeEncodedLen(snapshot));
    }

    fn snapshotEnvelopeEncodedLen(snapshot: raft_engine.core.types.Snapshot) !usize {
        if (snapshot.data.len > std.math.maxInt(u32)) return error.SnapshotTooLarge;
        var len: usize = @sizeOf(u64) * 2;
        const member_sets = [_][]const u64{
            snapshot.metadata.conf_state.voters,
            snapshot.metadata.conf_state.voters_outgoing,
            snapshot.metadata.conf_state.learners,
            snapshot.metadata.conf_state.learners_next,
        };
        for (member_sets) |members| {
            if (members.len > snapshot_transfer.max_members_per_set)
                return error.SnapshotMembershipTooLarge;
            const member_bytes = std.math.mul(usize, members.len, @sizeOf(u64)) catch
                return error.SnapshotTooLarge;
            len = std.math.add(usize, len, @sizeOf(u32)) catch return error.SnapshotTooLarge;
            len = std.math.add(usize, len, member_bytes) catch return error.SnapshotTooLarge;
        }
        len = std.math.add(usize, len, 1 + @sizeOf(u32)) catch return error.SnapshotTooLarge;
        return std.math.add(usize, len, snapshot.data.len) catch return error.SnapshotTooLarge;
    }

    fn encodeSnapshotEnvelopeExact(
        alloc: std.mem.Allocator,
        snapshot: raft_engine.core.types.Snapshot,
        encoded_len: usize,
    ) ![]u8 {
        var out = std.ArrayListUnmanaged(u8).empty;
        defer out.deinit(alloc);
        try out.ensureTotalCapacityPrecise(alloc, encoded_len);

        try appendInt(u64, alloc, &out, snapshot.metadata.index);
        try appendInt(u64, alloc, &out, snapshot.metadata.term);
        try encodeNodeList(alloc, &out, snapshot.metadata.conf_state.voters);
        try encodeNodeList(alloc, &out, snapshot.metadata.conf_state.voters_outgoing);
        try encodeNodeList(alloc, &out, snapshot.metadata.conf_state.learners);
        try encodeNodeList(alloc, &out, snapshot.metadata.conf_state.learners_next);
        try out.append(alloc, @intFromBool(snapshot.metadata.conf_state.auto_leave));
        try appendBytes(alloc, &out, snapshot.data);
        std.debug.assert(out.items.len == encoded_len);
        return try out.toOwnedSlice(alloc);
    }

    pub const SnapshotEnvelopeLimits = struct {
        max_snapshot_bytes: usize = 1 << 30,
        max_members_per_set: usize = snapshot_transfer.max_members_per_set,
    };

    pub fn decodeSnapshotEnvelope(alloc: std.mem.Allocator, bytes: []const u8) !raft_engine.core.types.Snapshot {
        return decodeSnapshotEnvelopeWithLimits(alloc, bytes, .{});
    }

    pub fn decodeSnapshotEnvelopeWithLimits(
        alloc: std.mem.Allocator,
        bytes: []const u8,
        limits: SnapshotEnvelopeLimits,
    ) !raft_engine.core.types.Snapshot {
        var cursor: usize = 0;
        const index = try readInt(u64, bytes, &cursor);
        const term = try readInt(u64, bytes, &cursor);
        var conf_state: raft_engine.core.types.ConfState = .{};
        errdefer conf_state.deinit(alloc);
        conf_state.voters = try decodeNodeList(alloc, bytes, &cursor, limits.max_members_per_set);
        conf_state.voters_outgoing = try decodeNodeList(alloc, bytes, &cursor, limits.max_members_per_set);
        conf_state.learners = try decodeNodeList(alloc, bytes, &cursor, limits.max_members_per_set);
        conf_state.learners_next = try decodeNodeList(alloc, bytes, &cursor, limits.max_members_per_set);
        conf_state.auto_leave = try readBool(bytes, &cursor);
        const data = try readBytes(alloc, bytes, &cursor, limits.max_snapshot_bytes);
        errdefer alloc.free(data);
        if (cursor != bytes.len) return error.InvalidSnapshotEnvelope;
        return .{
            .metadata = .{
                .index = index,
                .term = term,
                .conf_state = conf_state,
            },
            .data = data,
        };
    }

    fn appendInt(comptime T: type, alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: T) !void {
        var buf: [@sizeOf(T)]u8 = undefined;
        std.mem.writeInt(T, &buf, value, .little);
        try out.appendSlice(alloc, &buf);
    }

    fn appendBytes(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), bytes: []const u8) !void {
        if (bytes.len > std.math.maxInt(u32)) return error.SnapshotTooLarge;
        try appendInt(u32, alloc, out, @intCast(bytes.len));
        try out.appendSlice(alloc, bytes);
    }

    fn encodeNodeList(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), nodes: []const u64) !void {
        if (nodes.len > snapshot_transfer.max_members_per_set)
            return error.SnapshotMembershipTooLarge;
        try appendInt(u32, alloc, out, @intCast(nodes.len));
        for (nodes) |node| try appendInt(u64, alloc, out, node);
    }

    fn readInt(comptime T: type, data: []const u8, cursor: *usize) !T {
        if (cursor.* > data.len or data.len - cursor.* < @sizeOf(T))
            return error.InvalidSnapshotEnvelope;
        var buf: [@sizeOf(T)]u8 = undefined;
        @memcpy(&buf, data[cursor.* .. cursor.* + @sizeOf(T)]);
        const value = std.mem.readInt(T, &buf, .little);
        cursor.* += @sizeOf(T);
        return value;
    }

    fn readBool(data: []const u8, cursor: *usize) !bool {
        if (cursor.* >= data.len) return error.InvalidSnapshotEnvelope;
        const raw = data[cursor.*];
        if (raw > 1) return error.InvalidSnapshotEnvelope;
        cursor.* += 1;
        return raw == 1;
    }

    fn readBytes(
        alloc: std.mem.Allocator,
        data: []const u8,
        cursor: *usize,
        max_len: usize,
    ) ![]u8 {
        const encoded_len = try readInt(u32, data, cursor);
        const len = std.math.cast(usize, encoded_len) orelse return error.InvalidSnapshotEnvelope;
        if (len > max_len) return error.SnapshotTooLarge;
        if (cursor.* > data.len or data.len - cursor.* < len)
            return error.InvalidSnapshotEnvelope;
        defer cursor.* += len;
        return try alloc.dupe(u8, data[cursor.* .. cursor.* + len]);
    }

    fn decodeNodeList(
        alloc: std.mem.Allocator,
        data: []const u8,
        cursor: *usize,
        max_len: usize,
    ) ![]u64 {
        const encoded_len = try readInt(u32, data, cursor);
        const len = std.math.cast(usize, encoded_len) orelse return error.InvalidSnapshotEnvelope;
        if (len > max_len) return error.SnapshotMembershipTooLarge;
        const byte_len = std.math.mul(usize, len, @sizeOf(u64)) catch
            return error.InvalidSnapshotEnvelope;
        if (cursor.* > data.len or data.len - cursor.* < byte_len)
            return error.InvalidSnapshotEnvelope;
        const out = try alloc.alloc(u64, len);
        errdefer alloc.free(out);
        for (out) |*node| node.* = try readInt(u64, data, cursor);
        return out;
    }
};

test "http snapshot begin shutdown drains queued and idle VoprIo senders" {
    const vopr = @import("vopr");
    const alloc = std.testing.allocator;
    const Stub = struct {
        fn execute(_: *anyopaque, _: std.mem.Allocator, _: common.HttpRequest) !common.HttpResponse {
            return error.UnexpectedSnapshotRequest;
        }
    };
    for ([_]bool{ false, true }) |enter_worker| {
        var sim = try vopr.vopr_io.VoprIo.init(.{ .required = .of(&.{ .files, .task_scheduling, .synchronization }) });
        defer sim.deinit();
        var token: u8 = 0;
        var transport = try HttpSnapshotTransport.initShared(alloc, .{ .root_dir = "/snapshots", .sender_io = sim.io() }, .{
            .ptr = &token,
            .vtable = &.{ .execute = Stub.execute },
        }, null, sim.io());
        defer transport.deinit();
        try transport.startAsyncSender();
        if (enter_worker) {
            var enabled: vopr.transition.List = .{};
            defer enabled.deinit(alloc);
            var events: vopr.event.Sink = .{};
            defer events.deinit(alloc);
            try sim.scheduler().enumerateReady(&enabled, alloc);
            try std.testing.expectEqual(@as(usize, 1), enabled.items.items.len);
            try sim.scheduler().executeReady(enabled.items.items[0].id, &events, alloc);
            enabled.items.clearRetainingCapacity();
            try sim.scheduler().enumerateReady(&enabled, alloc);
            try std.testing.expectEqual(@as(usize, 0), enabled.items.items.len);
        }
        try std.testing.expect(!sim.tasks.isQuiescent());
        transport.beginShutdown();
        transport.beginShutdown();
        try std.testing.expectError(error.AsyncSnapshotSenderClosing, transport.startAsyncSender());
        try std.testing.expectError(error.AsyncSnapshotSenderClosed, transport.submitSnapshot(.{
            .group_id = 7,
            .to = 2,
            .snapshot = .{ .metadata = .{ .index = 11, .term = 3 }, .data = @constCast("payload") },
        }));
        _ = try sim.cancelAndDrainTasksForTeardown(alloc, 32);
        try std.testing.expect(sim.tasks.isQuiescent());
        transport.stopAsyncSender();
        try sim.ensureNoCapabilityViolation();
    }
}

test "http snapshot transport module compiles" {
    _ = HttpSnapshotConfig;
    _ = SnapshotTargetResolver;
    _ = SnapshotFetch;
    _ = HttpSnapshotTransport;
}

test "http snapshot transfer deadline follows the borrowed monotonic clock" {
    var clock = try @import("vopr").vopr_io.VoprIo.init(.{
        .monotonic_ns = std.time.ns_per_s,
    });
    defer clock.deinit();
    const Unused = struct {
        fn execute(_: *anyopaque, _: std.mem.Allocator, _: common.HttpRequest) !common.HttpResponse {
            return error.UnexpectedRequest;
        }
    };
    var transport = try HttpSnapshotTransport.initShared(std.testing.allocator, .{
        .root_dir = "/snapshot-clock",
        .request_timeout_ms = 10,
        .transfer_timeout_ms = 25,
    }, .{ .ptr = undefined, .vtable = &.{ .execute = Unused.execute } }, null, clock.io());
    defer transport.deinit();
    const deadline = transport.transferDeadlineNs();
    try std.testing.expectEqual(@as(u64, 1025 * std.time.ns_per_ms), deadline);
    try clock.advanceClocks(0, 100 * std.time.ns_per_s, true);
    try std.testing.expectEqual(@as(u32, 10), try transport.requestTimeoutUntil(deadline));
    try clock.advance(20 * std.time.ns_per_ms);
    try std.testing.expectEqual(@as(u32, 5), try transport.requestTimeoutUntil(deadline));
    try clock.advance(4500 * std.time.ns_per_us);
    try std.testing.expectEqual(@as(u32, 1), try transport.requestTimeoutUntil(deadline));
    try clock.advance(500 * std.time.ns_per_us);
    try std.testing.expectError(error.SnapshotTransferTimeout, transport.requestTimeoutUntil(deadline));
}

test "snapshot transport validates direct-construction resource limits" {
    try std.testing.expectError(
        error.InvalidSnapshotTransferLimits,
        HttpSnapshotTransport.validateConfig(.{ .root_dir = "/tmp", .max_parallel_chunks = 0 }),
    );
    try std.testing.expectError(
        error.InvalidSnapshotTransferLimits,
        HttpSnapshotTransport.validateConfig(.{
            .root_dir = "/tmp",
            .max_parallel_chunks = max_parallel_chunk_workers + 1,
        }),
    );
    try std.testing.expectError(
        error.InvalidSnapshotTransferLimits,
        HttpSnapshotTransport.validateConfig(.{ .root_dir = "/tmp", .request_timeout_ms = 0 }),
    );
    try std.testing.expectError(
        error.InvalidSnapshotTransferLimits,
        HttpSnapshotTransport.validateConfig(.{
            .root_dir = "/tmp",
            .request_timeout_ms = 10,
            .transfer_timeout_ms = 9,
        }),
    );
    try std.testing.expectError(
        error.InvalidSnapshotTransferLimits,
        HttpSnapshotTransport.validateConfig(.{
            .root_dir = "/tmp",
            .max_snapshot_bytes = 1024,
            .max_staging_bytes = 1023,
        }),
    );
}

test "snapshot staging budget rejects aggregate overcommit and is reusable" {
    var budget = SnapshotStagingBudget{ .alloc = std.testing.allocator, .limit = 10 };
    try budget.reserve(6);
    try std.testing.expectError(error.SnapshotStagingBackpressure, budget.reserve(5));
    try std.testing.expectEqual(@as(usize, 6), budget.reserved.load(.acquire));
    budget.release(6);
    try budget.reserve(10);
    budget.release(10);
    try std.testing.expectEqual(@as(usize, 0), budget.reserved.load(.acquire));
}

test "snapshot upload status preserves permanent and retryable admission semantics" {
    try HttpSnapshotTransport.mapSnapshotUploadStatus(204);
    try std.testing.expectError(
        error.SnapshotArtifactTooLarge,
        HttpSnapshotTransport.mapSnapshotUploadStatus(413),
    );
    try std.testing.expectError(
        error.SnapshotArtifactPressure,
        HttpSnapshotTransport.mapSnapshotUploadStatus(429),
    );
}

test "async snapshot send lane deduplicates and applies retained ownership bounds" {
    const Executor = struct {
        fn iface(_: *@This()) common.RequestExecutor {
            return .{ .ptr = undefined, .vtable = &.{ .execute = execute } };
        }
        fn execute(_: *anyopaque, _: std.mem.Allocator, _: common.HttpRequest) !common.HttpResponse {
            return error.UnexpectedRequest;
        }
    };
    var executor = Executor{};
    var transport = try HttpSnapshotTransport.init(std.testing.allocator, .{
        .root_dir = "/tmp",
        .max_snapshot_bytes = 8,
        .max_staging_bytes = 8,
        .async_send_queue_max = 1,
        .async_send_queue_max_per_peer = 1,
        .async_send_max_bytes = 8,
    }, executor.iface(), null);
    defer transport.deinit();
    transport.send_state = .running;
    try transport.send_queue.ensureTotalCapacity(std.testing.allocator, 1);
    try transport.send_reserved_peers.ensureTotalCapacity(std.testing.allocator, 1);
    try transport.send_completions.ensureTotalCapacity(std.testing.allocator, 1);

    const first: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest = .{
        .group_id = 7,
        .to = 2,
        .snapshot = .{ .metadata = .{ .index = 11, .term = 3 }, .data = @constCast("payload") },
    };
    try std.testing.expectEqual(
        raft_engine.runtime.snapshot_transport_iface.AsyncSnapshotSubmitResult.accepted,
        try transport.enqueueSnapshot(first),
    );
    try std.testing.expectEqual(
        raft_engine.runtime.snapshot_transport_iface.AsyncSnapshotSubmitResult.duplicate,
        try transport.enqueueSnapshot(first),
    );
    var second = first;
    second.snapshot.metadata.index += 1;
    // Saturation is decided before QueuedSnapshot.init retains or copies the
    // payload. A zero-budget allocator therefore cannot turn ordinary
    // backpressure into an allocation failure.
    const original_alloc = transport.alloc;
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    const deferred = blk: {
        transport.alloc = failing.allocator();
        defer transport.alloc = original_alloc;
        break :blk try transport.enqueueSnapshot(second);
    };
    try std.testing.expect(std.meta.activeTag(deferred) == .retry_later);

    const metrics = transport.asyncSendMetricsSnapshot();
    try std.testing.expectEqual(@as(u64, 1), metrics.enqueued);
    try std.testing.expectEqual(@as(u64, 1), metrics.deduplicated);
    try std.testing.expectEqual(@as(u64, 1), metrics.queue_full);
    try std.testing.expectEqual(@as(usize, 1), metrics.pending);
    try std.testing.expectEqual(@as(usize, 7), metrics.pending_bytes);
    try std.testing.expectEqual(@as(usize, 0), metrics.reserved);
    try std.testing.expectEqual(@as(usize, 0), metrics.reserved_bytes);

    transport.submissionTransport().cancelSubmission(.fromRequest(first));
    const cancelled = transport.asyncSendMetricsSnapshot();
    try std.testing.expectEqual(@as(u64, 1), cancelled.cancelled);
    try std.testing.expectEqual(@as(usize, 0), cancelled.pending);
    try std.testing.expectEqual(@as(usize, 0), cancelled.pending_bytes);
}

test "active async snapshot job honors exact runtime cancellation without a late completion" {
    const Executor = struct {
        fn iface(_: *@This()) common.RequestExecutor {
            return .{ .ptr = undefined, .vtable = &.{ .execute = execute } };
        }
        fn execute(_: *anyopaque, _: std.mem.Allocator, _: common.HttpRequest) !common.HttpResponse {
            return error.UnexpectedRequest;
        }
    };
    var executor = Executor{};
    var transport = try HttpSnapshotTransport.init(std.testing.allocator, .{
        .root_dir = "/tmp",
        .max_snapshot_bytes = 8,
        .max_staging_bytes = 8,
        .async_send_queue_max = 1,
        .async_send_queue_max_per_peer = 1,
        .async_send_max_bytes = 8,
    }, executor.iface(), null);
    defer transport.deinit();
    transport.send_state = .running;
    try transport.send_queue.ensureTotalCapacity(std.testing.allocator, 1);
    try transport.send_active_peers.ensureTotalCapacity(std.testing.allocator, 1);
    try transport.send_reserved_peers.ensureTotalCapacity(std.testing.allocator, 1);
    try transport.send_completions.ensureTotalCapacity(std.testing.allocator, 1);
    var active_jobs = [_]?*HttpSnapshotTransport.QueuedSnapshot{null};
    transport.send_active_jobs = &active_jobs;

    const req: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest = .{
        .group_id = 7,
        .incarnation = 9,
        .to = 2,
        .snapshot = .{ .metadata = .{ .index = 11, .term = 3 }, .data = @constCast("payload") },
    };
    _ = try transport.enqueueSnapshot(req);
    var job: HttpSnapshotTransport.QueuedSnapshot = undefined;
    try std.testing.expect(transport.awaitSnapshotJob(0, &job));
    try std.testing.expect(active_jobs[0].? == &job);

    transport.submissionTransport().cancelSubmission(.fromRequest(req));
    try std.testing.expect(job.cancellation.isCancelled());
    try std.testing.expect(job.runtime_cancelled);

    transport.finishSnapshotJob(0, &job);
    job.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 0), transport.asyncSendMetricsSnapshot().pending_completions);
    var completions: [1]raft_engine.runtime.snapshot_transport_iface.SnapshotCompletion = undefined;
    try std.testing.expectEqual(
        @as(usize, 0),
        transport.submissionTransport().drainCompletions(&completions),
    );
    try std.testing.expectEqual(@as(u64, 1), transport.asyncSendMetricsSnapshot().cancelled);
    transport.send_active_jobs = &.{};
}

test "async snapshot sender shutdown waits for admission reservations" {
    const Executor = struct {
        fn iface(_: *@This()) common.RequestExecutor {
            return .{ .ptr = undefined, .vtable = &.{ .execute = execute } };
        }
        fn execute(_: *anyopaque, _: std.mem.Allocator, _: common.HttpRequest) !common.HttpResponse {
            return error.UnexpectedRequest;
        }
    };
    var executor = Executor{};
    var transport = try HttpSnapshotTransport.init(std.testing.allocator, .{
        .root_dir = "/tmp",
        .max_snapshot_bytes = 8,
        .max_staging_bytes = 8,
        .async_send_queue_max = 1,
        .async_send_queue_max_per_peer = 1,
        .async_send_max_bytes = 8,
    }, executor.iface(), null);
    defer transport.deinit();
    try transport.send_reserved_peers.ensureTotalCapacity(std.testing.allocator, 1);
    transport.send_mutex.lockUncancelable(transport.artifact_io);
    transport.send_state = .running;
    transport.send_reserved_jobs = 1;
    transport.send_reserved_bytes = 1;
    transport.send_reserved_peers.putAssumeCapacity(2, 1);
    transport.send_mutex.unlock(transport.artifact_io);

    const StopContext = struct {
        transport: *HttpSnapshotTransport,
        returned: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) void {
            self.transport.stopAsyncSender();
            self.returned.store(true, .release);
        }
    };
    var stop_context = StopContext{ .transport = &transport };
    var stop_future = try std.testing.io.concurrent(StopContext.run, .{&stop_context});
    var reservation_released = false;
    defer {
        if (!reservation_released) transport.releaseSubmissionReservation(2, 1, false);
        stop_future.await(std.testing.io);
    }

    transport.send_mutex.lockUncancelable(transport.artifact_io);
    while (transport.send_state != .closing)
        transport.send_ready.waitUncancelable(transport.artifact_io, &transport.send_mutex);
    transport.send_mutex.unlock(transport.artifact_io);
    try std.testing.expect(!stop_context.returned.load(.acquire));
    transport.releaseSubmissionReservation(2, 1, false);
    reservation_released = true;
    stop_future.await(std.testing.io);
    try std.testing.expect(stop_context.returned.load(.acquire));
    try std.testing.expectEqual(HttpSnapshotTransport.SenderState.stopped, transport.send_state);
}

test "transient capability failure does not silently downgrade snapshot publication" {
    const Executor = struct {
        legacy_requests: usize = 0,

        fn iface(self: *@This()) common.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute } };
        }
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: common.HttpRequest) !common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (std.mem.eql(u8, req.uri, routes.Routes.capabilities))
                return .{ .status = 503, .body = try alloc.dupe(u8, "temporarily unavailable") };
            self.legacy_requests += 1;
            return .{ .status = 201 };
        }
    };
    var executor = Executor{};
    var transport = try HttpSnapshotTransport.init(std.testing.allocator, .{
        .root_dir = "/tmp",
        .legacy_max_snapshot_bytes = 1,
    }, executor.iface(), null);
    defer transport.deinit();

    try std.testing.expectError(error.UnexpectedHttpStatus, transport.transport().sendSnapshot(.{
        .group_id = 7,
        .from = 1,
        .to = 2,
        .snapshot = .{ .metadata = .{ .index = 11, .term = 3 }, .data = @constCast("v2") },
        .locator = .{
            .snapshot_id = "snap",
            .uri = "/raft/v1/snapshot/upload/snap",
        },
    }));
    try std.testing.expectEqual(@as(usize, 0), executor.legacy_requests);
}

test "snapshot transport scavenges only private crash artifacts" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_dir = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/snapshot-scavenge", .{tmp.sub_path});
    defer alloc.free(root_dir);
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    try fs_paths.createDirPathPortable(io, root_dir);
    const orphan_path = try std.fmt.allocPrint(alloc, "{s}/{s}42{s}", .{
        root_dir,
        snapshot_fetch_staging_prefix,
        snapshot_fetch_staging_suffix,
    });
    defer alloc.free(orphan_path);
    const unrelated_path = try std.fmt.allocPrint(alloc, "{s}/retained.snapshot", .{root_dir});
    defer alloc.free(unrelated_path);
    var orphan = try fs_paths.createFilePortable(io, orphan_path, .{});
    orphan.close(io);
    var unrelated = try fs_paths.createFilePortable(io, unrelated_path, .{});
    unrelated.close(io);

    try scavengeFetchArtifacts(io, root_dir);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, orphan_path, .{}));
    try std.Io.Dir.cwd().access(io, unrelated_path, .{});
}

test "legacy snapshot envelope rejects unbounded and non-canonical frames" {
    const snapshot: raft_engine.core.types.Snapshot = .{
        .metadata = .{ .index = 7, .term = 3 },
        .data = @constCast("payload"),
    };
    const encoded = try HttpSnapshotTransport.encodeSnapshotEnvelope(std.testing.allocator, snapshot);
    defer std.testing.allocator.free(encoded);

    const trailing = try std.testing.allocator.alloc(u8, encoded.len + 1);
    defer std.testing.allocator.free(trailing);
    @memcpy(trailing[0..encoded.len], encoded);
    trailing[encoded.len] = 0xff;
    try std.testing.expectError(
        error.InvalidSnapshotEnvelope,
        HttpSnapshotTransport.decodeSnapshotEnvelope(std.testing.allocator, trailing),
    );

    const oversized_membership = try std.testing.allocator.dupe(u8, encoded);
    defer std.testing.allocator.free(oversized_membership);
    std.mem.writeInt(
        u32,
        oversized_membership[16..20],
        @intCast(snapshot_transfer.max_members_per_set + 1),
        .little,
    );
    try std.testing.expectError(
        error.SnapshotMembershipTooLarge,
        HttpSnapshotTransport.decodeSnapshotEnvelope(std.testing.allocator, oversized_membership),
    );

    try std.testing.expectError(
        error.SnapshotTooLarge,
        HttpSnapshotTransport.decodeSnapshotEnvelopeWithLimits(std.testing.allocator, encoded, .{
            .max_snapshot_bytes = snapshot.data.len - 1,
        }),
    );

    const invalid_bool = try std.testing.allocator.dupe(u8, encoded);
    defer std.testing.allocator.free(invalid_bool);
    // Four empty membership counts follow index and term.
    invalid_bool[16 + 4 * @sizeOf(u32)] = 2;
    try std.testing.expectError(
        error.InvalidSnapshotEnvelope,
        HttpSnapshotTransport.decodeSnapshotEnvelope(std.testing.allocator, invalid_bool),
    );
}

test "legacy snapshot envelope preflight exactly sizes one allocation" {
    var voters = [_]u64{ 1, 2, 3 };
    const snapshot: raft_engine.core.types.Snapshot = .{
        .metadata = .{
            .index = 9,
            .term = 4,
            .conf_state = .{ .voters = &voters },
        },
        .data = @constCast("bounded-payload"),
    };
    const expected_len = try HttpSnapshotTransport.snapshotEnvelopeEncodedLen(snapshot);
    const encoded = try HttpSnapshotTransport.encodeSnapshotEnvelope(std.testing.allocator, snapshot);
    defer std.testing.allocator.free(encoded);
    try std.testing.expectEqual(expected_len, encoded.len);
}

test "unknown locator fetches legacy first while v2 locator is deterministic" {
    const Executor = struct {
        legacy_requests: usize = 0,
        v2_requests: usize = 0,

        fn iface(self: *@This()) common.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute } };
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: common.HttpRequest) !common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (std.mem.indexOf(u8, req.uri, routes.Routes.snapshot_fetch) != null and
                std.mem.indexOf(u8, req.uri, "/raft/v2/") == null)
            {
                self.legacy_requests += 1;
                return .{ .status = 404, .body = try alloc.dupe(u8, "not found") };
            }
            if (std.mem.eql(u8, req.uri, routes.Routes.capabilities)) {
                return .{
                    .status = 200,
                    .body = try alloc.dupe(u8, "{\"snapshot_transfer_protocol_version\":2,\"snapshot_transfer_route_version\":2}"),
                };
            }
            self.v2_requests += 1;
            return .{ .status = 404, .body = try alloc.dupe(u8, "not found") };
        }
    };
    const Receiver = struct {
        fn iface() raft_engine.runtime.snapshot_transport_iface.SnapshotReceiver {
            return .{ .ptr = undefined, .vtable = &.{ .receive_snapshot = receive } };
        }
        fn receive(_: *anyopaque, _: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest, _: raft_engine.core.types.Snapshot) !void {
            return error.UnexpectedSnapshot;
        }
    };

    var executor = Executor{};
    var transport = try HttpSnapshotTransport.init(std.testing.allocator, .{ .root_dir = "/tmp" }, executor.iface(), null);
    defer transport.deinit();
    const base_req: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest = .{
        .group_id = 7,
        .from = 2,
        .locator = .{
            .snapshot_id = "artifact",
            .uri = "/raft/v1/snapshot/fetch/artifact",
        },
    };
    try std.testing.expectError(error.SnapshotArtifactNotFound, transport.transport().fetchSnapshot(base_req, Receiver.iface()));
    try std.testing.expectEqual(@as(usize, 1), executor.legacy_requests);
    try std.testing.expectEqual(@as(usize, 1), executor.v2_requests);

    var routed_v2_req = base_req;
    routed_v2_req.locator.uri = "/raft/v2/snapshot/fetch/artifact";
    try std.testing.expectError(error.SnapshotArtifactNotFound, transport.transport().fetchSnapshot(routed_v2_req, Receiver.iface()));
    try std.testing.expectEqual(@as(usize, 1), executor.legacy_requests);
    try std.testing.expectEqual(@as(usize, 2), executor.v2_requests);

    var versioned_req = base_req;
    versioned_req.locator.format = .chunked_manifest_v2;
    try std.testing.expectError(error.SnapshotArtifactNotFound, transport.transport().fetchSnapshot(versioned_req, Receiver.iface()));
    try std.testing.expectEqual(@as(usize, 1), executor.legacy_requests);
    try std.testing.expectEqual(@as(usize, 3), executor.v2_requests);
}

test "v2 bootstrap artifact validates its owner instead of a Raft sender" {
    const Executor = struct {
        manifest: []const u8,

        fn iface(self: *@This()) common.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute } };
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: common.HttpRequest) !common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (std.mem.eql(u8, req.uri, routes.Routes.capabilities)) return .{
                .status = 200,
                .body = try alloc.dupe(u8, "{\"snapshot_transfer_protocol_version\":2,\"snapshot_transfer_route_version\":2,\"snapshot_max_chunk_bytes\":65536}"),
            };
            if (std.mem.eql(u8, req.header("x-antfly-raft-snapshot-operation") orelse "", "manifest")) {
                return .{
                    .status = 200,
                    .content_type = try alloc.dupe(u8, "application/x-antflydb-raft-snapshot-manifest-v2"),
                    .body = try alloc.dupe(u8, self.manifest),
                };
            }
            return .{ .status = 204 };
        }
    };
    const Receiver = struct {
        seen: bool = false,
        fn iface(self: *@This()) raft_engine.runtime.snapshot_transport_iface.SnapshotReceiver {
            return .{ .ptr = self, .vtable = &.{ .receive_snapshot = receive } };
        }
        fn receive(ptr: *anyopaque, _: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest, snapshot: raft_engine.core.types.Snapshot) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var owned = snapshot;
            defer owned.deinit(std.testing.allocator);
            self.seen = true;
        }
    };

    const manifest: snapshot_transfer.Manifest = .{
        .group_id = 91,
        .from = 0,
        .to = 7,
        .request_term = 0,
        .metadata = .{ .index = 12, .term = 4 },
        .data_len = 0,
        .digest = snapshot_transfer.digest(""),
    };
    const encoded = try snapshot_transfer.encode(std.testing.allocator, manifest);
    defer std.testing.allocator.free(encoded);
    var executor = Executor{ .manifest = encoded };
    var transport = try HttpSnapshotTransport.init(std.testing.allocator, .{ .root_dir = "/tmp" }, executor.iface(), null);
    defer transport.deinit();
    var receiver = Receiver{};
    try transport.transport().fetchSnapshot(.{
        .group_id = 91,
        .from = 7,
        .locator = .{
            .snapshot_id = "artifact",
            .uri = "/raft/v2/snapshot/fetch/artifact",
            .format = .chunked_manifest_v2,
        },
    }, receiver.iface());
    try std.testing.expect(receiver.seen);
}

test "v2 fetch transfers snapshot ownership before receiver errors" {
    const Executor = struct {
        manifest: []const u8,

        fn iface(self: *@This()) common.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute } };
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: common.HttpRequest) !common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (std.mem.eql(u8, req.uri, routes.Routes.capabilities)) return .{
                .status = 200,
                .body = try alloc.dupe(u8, "{\"snapshot_transfer_protocol_version\":2,\"snapshot_transfer_route_version\":2,\"snapshot_max_chunk_bytes\":65536}"),
            };
            const operation = req.header("x-antfly-raft-snapshot-operation") orelse "";
            if (std.mem.eql(u8, operation, "manifest") or std.mem.eql(u8, operation, "chunk")) {
                if (req.timeout_ms == null) return error.TestExpectedTimeout;
                if (req.cancellation == null) return error.TestExpectedCancellation;
            }
            if (std.mem.eql(u8, operation, "manifest")) return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/x-antflydb-raft-snapshot-manifest-v2"),
                .body = try alloc.dupe(u8, self.manifest),
            };
            if (std.mem.eql(u8, operation, "chunk")) return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/x-antflydb-raft-snapshot-chunk-v2"),
                .body = try alloc.dupe(u8, "owned"),
            };
            return .{ .status = 204 };
        }
    };
    const Receiver = struct {
        fn receive(
            _: *anyopaque,
            _: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest,
            input_snapshot: raft_engine.core.types.Snapshot,
        ) !void {
            var snapshot = input_snapshot;
            defer snapshot.deinit(std.testing.allocator);
            return error.TestReceiverRejected;
        }

        fn iface() raft_engine.runtime.snapshot_transport_iface.SnapshotReceiver {
            return .{ .ptr = undefined, .vtable = &.{ .receive_snapshot = receive } };
        }
    };

    const manifest: snapshot_transfer.Manifest = .{
        .group_id = 92,
        .from = 0,
        .to = 8,
        .request_term = 0,
        .metadata = .{ .index = 13, .term = 5 },
        .data_len = "owned".len,
        .digest = snapshot_transfer.digest("owned"),
    };
    const encoded = try snapshot_transfer.encode(std.testing.allocator, manifest);
    defer std.testing.allocator.free(encoded);
    var executor = Executor{ .manifest = encoded };
    var transport = try HttpSnapshotTransport.init(std.testing.allocator, .{ .root_dir = "/tmp" }, executor.iface(), null);
    defer transport.deinit();
    try std.testing.expectError(
        error.TestReceiverRejected,
        transport.transport().fetchSnapshot(.{
            .group_id = 92,
            .from = 8,
            .locator = .{
                .snapshot_id = "owned-error",
                .uri = "/raft/v2/snapshot/fetch/owned-error",
                .format = .chunked_manifest_v2,
            },
        }, Receiver.iface()),
    );
}

test "v2 fetch applies receiver admission before allocating or requesting chunks" {
    const Executor = struct {
        manifest: []const u8,
        chunk_requests: usize = 0,

        fn iface(self: *@This()) common.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute } };
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: common.HttpRequest) !common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (std.mem.eql(u8, req.uri, routes.Routes.capabilities)) return .{
                .status = 200,
                .body = try alloc.dupe(u8, "{\"snapshot_transfer_protocol_version\":2,\"snapshot_transfer_route_version\":2,\"snapshot_max_chunk_bytes\":65536}"),
            };
            const operation = req.header("x-antfly-raft-snapshot-operation") orelse "";
            if (std.mem.eql(u8, operation, "manifest") or std.mem.eql(u8, operation, "chunk")) {
                if (req.timeout_ms == null) return error.TestExpectedTimeout;
                if (req.cancellation == null) return error.TestExpectedCancellation;
            }
            if (std.mem.eql(u8, operation, "manifest")) return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/x-antflydb-raft-snapshot-manifest-v2"),
                .body = try alloc.dupe(u8, self.manifest),
            };
            if (std.mem.eql(u8, operation, "chunk")) self.chunk_requests += 1;
            return error.TestUnexpectedRequest;
        }
    };
    const Receiver = struct {
        fn admit(
            _: *anyopaque,
            _: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest,
            _: usize,
        ) !void {
            return error.SnapshotAdmissionBackpressure;
        }

        fn receive(
            _: *anyopaque,
            _: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest,
            _: raft_engine.core.types.Snapshot,
        ) !void {
            return error.TestUnexpectedReceive;
        }

        fn cancel(_: *anyopaque, _: usize) void {}

        fn iface() raft_engine.runtime.snapshot_transport_iface.SnapshotReceiver {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .admit_snapshot = admit,
                    .cancel_snapshot_admission = cancel,
                    .receive_snapshot = receive,
                },
            };
        }
    };

    const manifest: snapshot_transfer.Manifest = .{
        .group_id = 93,
        .from = 0,
        .to = 8,
        .request_term = 0,
        .metadata = .{ .index = 13, .term = 5 },
        .data_len = snapshot_transfer.min_chunk_bytes,
        .digest = snapshot_transfer.digest("not-used"),
    };
    const encoded = try snapshot_transfer.encode(std.testing.allocator, manifest);
    defer std.testing.allocator.free(encoded);
    var executor = Executor{ .manifest = encoded };
    var transport = try HttpSnapshotTransport.init(std.testing.allocator, .{ .root_dir = "/tmp" }, executor.iface(), null);
    defer transport.deinit();
    try std.testing.expectError(error.SnapshotAdmissionBackpressure, transport.transport().fetchSnapshot(.{
        .group_id = 93,
        .from = 8,
        .locator = .{
            .snapshot_id = "admission",
            .uri = "/raft/v2/snapshot/fetch/admission",
            .format = .chunked_manifest_v2,
        },
    }, Receiver.iface()));
    try std.testing.expectEqual(@as(usize, 0), executor.chunk_requests);
}

test "v2 fetch uses bounded parallel artifact-backed transfer" {
    const chunk_size = snapshot_transfer.min_chunk_bytes;
    const payload = try std.testing.allocator.alloc(u8, chunk_size * 4);
    defer std.testing.allocator.free(payload);
    for (payload, 0..) |*byte, index| byte.* = @truncate(index *% 31);

    const manifest: snapshot_transfer.Manifest = .{
        .group_id = 94,
        .from = 0,
        .to = 8,
        .request_term = 0,
        .metadata = .{ .index = 14, .term = 6 },
        .data_len = payload.len,
        .digest = snapshot_transfer.digest(payload),
    };
    const encoded_manifest = try snapshot_transfer.encode(std.testing.allocator, manifest);
    defer std.testing.allocator.free(encoded_manifest);

    const Executor = struct {
        manifest: []const u8,
        payload: []const u8,
        root: []const u8,
        in_flight: std.atomic.Value(usize) = .init(0),
        peak_in_flight: std.atomic.Value(usize) = .init(0),
        first_wave_ready: std.Io.Event = .unset,
        granted_requests: std.atomic.Value(usize) = .init(0),

        fn iface(self: *@This()) common.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{
                .execute = execute,
                .supports_concurrent_requests = supportsConcurrent,
            } };
        }

        fn supportsConcurrent(_: *const anyopaque) bool {
            return true;
        }

        fn observePeak(self: *@This(), candidate: usize) void {
            var current = self.peak_in_flight.load(.acquire);
            while (candidate > current) {
                if (self.peak_in_flight.cmpxchgWeak(current, candidate, .acq_rel, .acquire)) |observed| {
                    current = observed;
                    continue;
                }
                break;
            }
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: common.HttpRequest) !common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (std.mem.eql(u8, req.uri, routes.Routes.capabilities)) return .{
                .status = 200,
                .body = try alloc.dupe(u8, "{\"snapshot_transfer_protocol_version\":2,\"snapshot_transfer_route_version\":2,\"snapshot_max_chunk_bytes\":65536}"),
            };
            const operation = req.header("x-antfly-raft-snapshot-operation") orelse "";
            if (std.mem.eql(u8, operation, "manifest") or std.mem.eql(u8, operation, "chunk")) {
                if (req.timeout_ms == null) return error.TestExpectedTimeout;
                if (req.cancellation == null) return error.TestExpectedCancellation;
            }
            if (std.mem.eql(u8, operation, "manifest")) return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/x-antflydb-raft-snapshot-manifest-v2"),
                .body = try alloc.dupe(u8, self.manifest),
            };
            if (std.mem.eql(u8, operation, "chunk")) {
                if (req.header(managed_peer.read_grant_header) != null)
                    _ = self.granted_requests.fetchAdd(1, .monotonic);
                const active = self.in_flight.fetchAdd(1, .acq_rel) + 1;
                defer _ = self.in_flight.fetchSub(1, .acq_rel);
                self.observePeak(active);
                // Hold the first requests briefly so the test proves actual
                // overlap instead of merely observing multiple worker threads.
                if (active >= 4) self.first_wave_ready.set(std.testing.io);
                try self.first_wave_ready.waitTimeout(std.testing.io, .{
                    .duration = .{ .raw = .fromSeconds(5), .clock = .awake },
                });
                const offset = try std.fmt.parseUnsigned(usize, req.header("x-antfly-raft-snapshot-offset") orelse return error.MissingOffset, 10);
                const length = try std.fmt.parseUnsigned(usize, req.header("x-antfly-raft-snapshot-chunk-length") orelse return error.MissingLength, 10);
                try std.testing.expectEqual(@as(?usize, length), req.max_response_bytes);
                if (offset == 0 and mapped_fetch) {
                    // This request is still in flight. No worker should need
                    // a named scratch file, even before digest verification.
                    var dir = try std.Io.Dir.cwd().openDir(std.testing.io, self.root, .{ .iterate = true });
                    defer dir.close(std.testing.io);
                    var entries = dir.iterate();
                    while (try entries.next(std.testing.io)) |entry| {
                        try std.testing.expect(!std.mem.startsWith(u8, entry.name, snapshot_fetch_staging_prefix));
                    }
                }
                if (offset > self.payload.len or length > self.payload.len - offset)
                    return error.InvalidRange;
                return .{
                    .status = 200,
                    .content_type = try alloc.dupe(u8, "application/x-antflydb-raft-snapshot-chunk-v2"),
                    .body = try alloc.dupe(u8, self.payload[offset .. offset + length]),
                };
            }
            return .{ .status = 204 };
        }
    };
    const Receiver = struct {
        expected: []const u8,
        received: bool = false,
        owned_snapshot: ?raft_engine.core.types.Snapshot = null,

        fn iface(self: *@This()) raft_engine.runtime.snapshot_transport_iface.SnapshotReceiver {
            return .{ .ptr = self, .vtable = &.{ .receive_snapshot = receive } };
        }

        fn receive(
            ptr: *anyopaque,
            _: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest,
            input_snapshot: raft_engine.core.types.Snapshot,
        ) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (comptime mapped_fetch) try std.testing.expect(input_snapshot.shared_data != null);
            try std.testing.expectEqualSlices(u8, self.expected, input_snapshot.data);
            self.owned_snapshot = input_snapshot;
            self.received = true;
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshot-fetch", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);
    var executor = Executor{ .manifest = encoded_manifest, .payload = payload, .root = root_dir };
    var receiver = Receiver{ .expected = payload };
    var transport = try HttpSnapshotTransport.init(std.testing.allocator, .{
        .root_dir = root_dir,
        .chunk_size = chunk_size,
        .max_parallel_chunks = 4,
    }, executor.iface(), null);
    var transport_live = true;
    defer if (transport_live) transport.deinit();
    defer if (receiver.owned_snapshot) |*snapshot| snapshot.deinit(std.testing.allocator);
    try transport.transport().fetchSnapshot(.{
        .group_id = 94,
        .from = 8,
        .locator = .{
            .snapshot_id = "parallel-artifact",
            .uri = "/raft/v2/snapshot/fetch/parallel-artifact",
            .format = .chunked_manifest_v2,
        },
    }, receiver.iface());
    try std.testing.expect(receiver.received);
    try std.testing.expect(executor.peak_in_flight.load(.acquire) > 1);
    try std.testing.expect(executor.peak_in_flight.load(.acquire) <= 4);
    // Exercise the worker gate directly with the same parallel executor.
    // Reject a mismatched first response before issuing any tail requests or
    // writing a single byte, even though the first HTTP response was valid.
    const native_header = @import("antfly_local_sources").storage_encrypted_backup.magic ++ "\x02\x00";
    const cohort_header = cohort_snapshot.transfer_magic;
    const staging = try snapshot_files.create(std.testing.io, tmp.dir, "receive", .exclusive);
    defer staging.close(std.testing.io);
    const received = try std.testing.allocator.dupe(u8, payload[0 .. chunk_size * 2 + 7]);
    defer std.testing.allocator.free(received);
    executor.payload = received;
    const Policy = HttpSnapshotTransport.FetchPolicy;
    const native: Policy = .{ .protected_native = "grant" };
    const cohort: Policy = .{ .signed_cohort = "grant" };
    const Worker = struct {
        fn fetch(client: *HttpSnapshotTransport, file: std.Io.File, policy: Policy, length: usize) !void {
            var cancellation: common.RequestCancellation = .{};
            try client.fetchSnapshotChunksToFile("/fetch", @splat('0'), snapshot_transfer.min_chunk_bytes, length, file, policy, std.testing.io, client.transferDeadlineNs(), &cancellation);
        }
    };
    for ([_]struct { header: []const u8, policy: Policy }{
        .{ .header = "AFDS\x04", .policy = native },
        .{ .header = "ANTFLYE\n\xff\xff", .policy = native },
        .{ .header = native_header, .policy = cohort },
        .{ .header = cohort_header, .policy = native },
    }) |trial| {
        @memcpy(received[0..trial.header.len], trial.header);
        executor.granted_requests.store(0, .monotonic);
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, Worker.fetch(&transport, staging, trial.policy, received.len));
        try std.testing.expectEqual(1, executor.granted_requests.load(.monotonic));
        try std.testing.expectEqual(0, try staging.length(std.testing.io));
    }
    for ([_]Policy{ native, cohort }) |policy| {
        const header: []const u8 = if (policy == .signed_cohort) cohort_header else native_header;
        @memcpy(received[0..header.len], header);
        executor.granted_requests.store(0, .monotonic);
        try Worker.fetch(&transport, staging, policy, received.len);
        try std.testing.expectEqual(3, executor.granted_requests.load(.monotonic));
        try std.testing.expectEqual(received.len, try staging.length(std.testing.io));
        const decoded = try std.testing.allocator.alloc(u8, received.len);
        defer std.testing.allocator.free(decoded);
        try std.testing.expectEqual(received.len, try staging.readPositionalAll(std.testing.io, decoded, 0));
        try std.testing.expectEqualSlices(u8, received, decoded);
        try staging.setLength(std.testing.io, 0);
    }

    // The mapped snapshot's quota/control lifetime is independent from the
    // standalone transport and remains valid during orderly host teardown.
    transport.deinit();
    transport_live = false;
}

test "http snapshot transport posts and fetches serialized snapshots" {
    const RecordingExecutor = struct {
        server: *http_server.HttpServer,
        v2_requests: usize = 0,

        fn iface(self: *@This()) common.RequestExecutor {
            return .{
                .ptr = self,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: common.HttpRequest) !common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            // Simulate an earlier PR build: it advertised wire version 2 but
            // did not serve the isolated v2 route generation.
            if (std.mem.eql(u8, req.uri, routes.Routes.capabilities)) return .{
                .status = 200,
                .body = try alloc.dupe(u8, "{\"snapshot_transfer_protocol_version\":2}"),
            };
            if (std.mem.indexOf(u8, req.uri, "/raft/v2/snapshot/") != null)
                self.v2_requests += 1;
            return try self.server.handle(req);
        }
    };

    const Receiver = struct {
        seen: usize = 0,
        index: u64 = 0,

        fn iface(self: *@This()) raft_engine.runtime.snapshot_transport_iface.SnapshotReceiver {
            return .{
                .ptr = self,
                .vtable = &.{
                    .receive_snapshot = receiveSnapshot,
                },
            };
        }

        fn receiveSnapshot(
            ptr: *anyopaque,
            req: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest,
            snapshot: raft_engine.core.types.Snapshot,
        ) !void {
            _ = req;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var owned = snapshot;
            defer owned.deinit(std.testing.allocator);
            self.seen += 1;
            self.index = snapshot.metadata.index;
        }
    };

    const Store = struct {
        body: ?[]u8 = null,

        fn iface(self: *@This()) http_server.SnapshotStore {
            return .{
                .ptr = self,
                .vtable = &.{
                    .put_snapshot = putSnapshot,
                    .get_snapshot = getSnapshot,
                    .release_snapshot = releaseSnapshot,
                },
            };
        }

        fn putSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, snapshot_id: []const u8, body: []const u8) !void {
            _ = snapshot_id;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.body) |existing| alloc.free(existing);
            self.body = try alloc.dupe(u8, body);
        }

        fn getSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, snapshot_id: []const u8) ![]u8 {
            _ = snapshot_id;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return try alloc.dupe(u8, self.body.?);
        }

        fn releaseSnapshot(ptr: *anyopaque, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.body) |body| std.testing.allocator.free(body);
            self.body = null;
        }
    };

    const Noop = struct {
        fn iface(_: *@This()) http_server.BatchHandler {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .handle_peer_batch = handlePeerBatch,
                },
            };
        }

        fn handlePeerBatch(_: *anyopaque, batch: raft_engine.runtime.transport_iface.PeerBatch) !void {
            _ = batch;
        }
    };

    var store_impl = Store{};
    defer if (store_impl.body) |body| std.testing.allocator.free(body);
    var noop = Noop{};
    var server = http_server.HttpServer.init(
        std.testing.allocator,
        .{},
        raft_engine.runtime.BinaryCodec.codec(),
        noop.iface(),
        store_impl.iface(),
        null,
    );
    var executor = RecordingExecutor{ .server = &server };
    var transport = try HttpSnapshotTransport.init(std.testing.allocator, .{
        .root_dir = "/tmp",
        // Exercise rolling-upgrade fallback through a v1-only store.
        .legacy_max_snapshot_bytes = 1,
    }, executor.iface(), null);
    defer transport.deinit();

    var voters = [_]u64{ 1, 2 };
    const snapshot_bytes = try std.testing.allocator.dupe(u8, "snapshot-bytes");
    defer std.testing.allocator.free(snapshot_bytes);

    try transport.transport().sendSnapshot(.{
        .group_id = 91,
        .to = 2,
        .snapshot = .{
            .metadata = .{
                .index = 12,
                .term = 4,
                .conf_state = .{
                    .voters = voters[0..],
                },
            },
            .data = snapshot_bytes,
        },
        .locator = .{ .snapshot_id = "snap-1", .uri = "/raft/v1/snapshot/upload/snap-1" },
    });

    var receiver = Receiver{};
    try transport.transport().fetchSnapshot(.{
        .group_id = 91,
        .from = 2,
        .locator = .{ .snapshot_id = "snap-1", .uri = "/raft/v1/snapshot/fetch/snap-1" },
    }, receiver.iface());
    try std.testing.expectEqual(@as(usize, 1), receiver.seen);
    try std.testing.expectEqual(@as(u64, 12), receiver.index);
    try std.testing.expectEqual(@as(usize, 0), executor.v2_requests);
    try std.testing.expect(store_impl.body == null);
}

test "http snapshot transport resolves upload uri when locator is absent" {
    const Resolver = struct {
        seen: usize = 0,
        group_id: u64 = 0,
        node_id: u64 = 0,
        snapshot_id: ?[]u8 = null,

        fn iface(self: *@This()) SnapshotTargetResolver {
            return .{
                .ptr = self,
                .vtable = &.{
                    .resolve_upload_uri = resolveUploadUri,
                },
            };
        }

        pub fn deinit(self: *@This()) void {
            if (self.snapshot_id) |snapshot_id| std.testing.allocator.free(snapshot_id);
            self.* = undefined;
        }

        fn resolveUploadUri(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, node_id: u64, snapshot_id: []const u8) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.seen += 1;
            self.group_id = group_id;
            self.node_id = node_id;
            if (self.snapshot_id) |existing| std.testing.allocator.free(existing);
            self.snapshot_id = try std.testing.allocator.dupe(u8, snapshot_id);
            return try alloc.dupe(u8, "/raft/v1/snapshot/upload/resolved");
        }
    };

    const Executor = struct {
        seen: usize = 0,
        uri: ?[]u8 = null,
        group_id: ?[]u8 = null,
        from: ?[]u8 = null,
        to: ?[]u8 = null,
        term: ?[]u8 = null,
        source_node_id: ?u64 = null,
        body_len: usize = 0,

        fn iface(self: *@This()) common.RequestExecutor {
            return .{
                .ptr = self,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        pub fn deinit(self: *@This()) void {
            if (self.uri) |value| std.testing.allocator.free(value);
            if (self.group_id) |value| std.testing.allocator.free(value);
            if (self.from) |value| std.testing.allocator.free(value);
            if (self.to) |value| std.testing.allocator.free(value);
            if (self.term) |value| std.testing.allocator.free(value);
            self.* = undefined;
        }

        fn capture(dst: *?[]u8, value: ?[]const u8) !void {
            if (dst.*) |existing| std.testing.allocator.free(existing);
            dst.* = if (value) |present| try std.testing.allocator.dupe(u8, present) else null;
        }

        fn execute(ptr: *anyopaque, _: std.mem.Allocator, req: common.HttpRequest) !common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.seen += 1;
            try capture(&self.uri, req.uri);
            try capture(&self.group_id, req.header("x-antfly-raft-group-id"));
            try capture(&self.from, req.header("x-antfly-raft-from-node-id"));
            try capture(&self.to, req.header("x-antfly-raft-to-node-id"));
            try capture(&self.term, req.header("x-antfly-raft-term"));
            self.source_node_id = req.source_node_id;
            self.body_len = req.body.len;
            return .{ .status = 201 };
        }
    };

    var resolver = Resolver{};
    defer resolver.deinit();
    var executor = Executor{};
    defer executor.deinit();
    var transport = try HttpSnapshotTransport.init(std.testing.allocator, .{
        .root_dir = "/tmp",
    }, executor.iface(), resolver.iface());
    defer transport.deinit();

    var voters = [_]u64{ 1, 2, 3 };
    try transport.transport().sendSnapshot(.{
        .group_id = 91,
        .from = 1,
        .to = 2,
        .term = 8,
        .snapshot = .{
            .metadata = .{
                .index = 42,
                .term = 7,
                .conf_state = .{ .voters = voters[0..] },
            },
            .data = @constCast("live-snapshot"),
        },
    });

    try std.testing.expectEqual(@as(usize, 1), resolver.seen);
    try std.testing.expectEqual(@as(u64, 91), resolver.group_id);
    try std.testing.expectEqual(@as(u64, 2), resolver.node_id);
    try std.testing.expectEqualStrings("91-1-2-42-7", resolver.snapshot_id.?);
    try std.testing.expectEqual(@as(usize, 1), executor.seen);
    try std.testing.expectEqualStrings("/raft/v1/snapshot/upload/resolved", executor.uri.?);
    try std.testing.expectEqualStrings("91", executor.group_id.?);
    try std.testing.expectEqualStrings("1", executor.from.?);
    try std.testing.expectEqualStrings("2", executor.to.?);
    try std.testing.expectEqualStrings("8", executor.term.?);
    try std.testing.expectEqual(@as(?u64, 1), executor.source_node_id);
    try std.testing.expect(executor.body_len > 0);
}

test "http snapshot transport omits live upload headers for store-only locator uploads" {
    const Executor = struct {
        seen: usize = 0,
        headers_len: usize = 0,
        source_node_id: ?u64 = 99,

        fn iface(self: *@This()) common.RequestExecutor {
            return .{
                .ptr = self,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(ptr: *anyopaque, _: std.mem.Allocator, req: common.HttpRequest) !common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.seen += 1;
            self.headers_len = req.headers.len;
            self.source_node_id = req.source_node_id;
            try std.testing.expect(req.header("x-antfly-raft-group-id") == null);
            try std.testing.expect(req.body.len > 0);
            return .{ .status = 201 };
        }
    };

    var executor = Executor{};
    var transport = try HttpSnapshotTransport.init(std.testing.allocator, .{
        .root_dir = "/tmp",
    }, executor.iface(), null);
    defer transport.deinit();

    var voters = [_]u64{ 1, 2 };
    try transport.transport().sendSnapshot(.{
        .group_id = 91,
        .to = 2,
        .snapshot = .{
            .metadata = .{
                .index = 12,
                .term = 4,
                .conf_state = .{ .voters = voters[0..] },
            },
            .data = @constCast("store-only-snapshot"),
        },
        .locator = .{ .snapshot_id = "snap-1", .uri = "/raft/v1/snapshot/upload/snap-1" },
    });

    try std.testing.expectEqual(@as(usize, 1), executor.seen);
    try std.testing.expectEqual(@as(usize, 0), executor.headers_len);
    try std.testing.expectEqual(@as(?u64, null), executor.source_node_id);
}

test "versioned v2 store-only upload uses its locator and artifact purpose" {
    const Executor = struct {
        transfer_requests: usize = 0,
        saw_artifact_manifest: bool = false,
        max_chunk_body: usize = 0,

        fn iface(self: *@This()) common.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute } };
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: common.HttpRequest) !common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (std.mem.eql(u8, req.uri, routes.Routes.capabilities)) {
                return .{
                    .status = 200,
                    .body = try std.fmt.allocPrint(
                        alloc,
                        "{{\"snapshot_transfer_protocol_version\":2,\"snapshot_transfer_route_version\":2,\"snapshot_max_chunk_bytes\":{d}}}",
                        .{snapshot_transfer.min_chunk_bytes},
                    ),
                };
            }
            try std.testing.expectEqualStrings("/raft/v2/snapshot/upload/snap-v2", req.uri);
            self.transfer_requests += 1;
            if (std.mem.eql(u8, req.header("x-antfly-raft-snapshot-operation") orelse "", "begin")) {
                var manifest = try snapshot_transfer.decode(alloc, req.body);
                defer manifest.deinit(alloc);
                switch (manifest.purpose()) {
                    .bootstrap_artifact => |purpose| {
                        try std.testing.expectEqual(@as(u64, 2), purpose.owner_node_id);
                        self.saw_artifact_manifest = true;
                    },
                    .live_install => return error.TestUnexpectedResult,
                }
            } else if (std.mem.eql(u8, req.header("x-antfly-raft-snapshot-operation") orelse "", "chunk")) {
                self.max_chunk_body = @max(self.max_chunk_body, req.body.len);
            }
            return .{ .status = 201 };
        }
    };

    var executor = Executor{};
    var transport = try HttpSnapshotTransport.init(std.testing.allocator, .{
        .root_dir = "/tmp",
    }, executor.iface(), null);
    defer transport.deinit();
    const body = try std.testing.allocator.alloc(u8, snapshot_transfer.min_chunk_bytes + 1);
    defer std.testing.allocator.free(body);
    @memset(body, 's');
    try transport.transport().sendSnapshot(.{
        .group_id = 91,
        .to = 2,
        .snapshot = .{
            .metadata = .{ .index = 12, .term = 4 },
            .data = body,
        },
        .locator = .{
            .snapshot_id = "snap-v2",
            .uri = "/raft/v2/snapshot/upload/snap-v2",
            .format = .chunked_manifest_v2,
        },
    });
    try std.testing.expect(executor.saw_artifact_manifest);
    try std.testing.expectEqual(@as(usize, 4), executor.transfer_requests);
    try std.testing.expectEqual(snapshot_transfer.min_chunk_bytes, executor.max_chunk_body);

    // Catalogs written before the explicit format field can still carry the
    // v2 route. That persisted route must remain authoritative after upgrade.
    try transport.transport().sendSnapshot(.{
        .group_id = 91,
        .to = 2,
        .snapshot = .{
            .metadata = .{ .index = 12, .term = 4 },
            .data = body,
        },
        .locator = .{
            .snapshot_id = "snap-v2",
            .uri = "/raft/v2/snapshot/upload/snap-v2",
        },
    });
    try std.testing.expectEqual(@as(usize, 8), executor.transfer_requests);
}

test "async snapshot sender rolls back partial startup and can restart without shared capacity" {
    const UnusedExecutor = struct {
        fn execute(_: *anyopaque, _: std.mem.Allocator, _: common.HttpRequest) !common.HttpResponse {
            return error.UnexpectedRequest;
        }
        fn supportsConcurrent(_: *const anyopaque) bool {
            return true;
        }
    };
    const executor: common.RequestExecutor = .{
        .ptr = undefined,
        .vtable = &.{
            .execute = UnusedExecutor.execute,
            .supports_concurrent_requests = UnusedExecutor.supportsConcurrent,
        },
    };
    var shared = std.Io.Threaded.init(std.testing.allocator, .{
        .async_limit = .nothing,
        .concurrent_limit = .nothing,
    });
    defer shared.deinit();
    var concurrency_failures: usize = 0;
    for (0..32) |fail_index| {
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
        var transport = try HttpSnapshotTransport.initShared(failing.allocator(), .{
            .root_dir = "/tmp",
            .async_send_worker_count = 2,
        }, executor, null, shared.io());
        defer transport.deinit();
        // Fail each startup allocation, including the second future after
        // the first worker has been admitted and is waiting for publication.
        failing.fail_index = failing.alloc_index + fail_index;
        transport.startAsyncSender() catch |err| {
            switch (err) {
                error.OutOfMemory => {},
                error.ConcurrencyUnavailable => concurrency_failures += 1,
                else => return err,
            }
            try std.testing.expectEqual(HttpSnapshotTransport.SenderState.stopped, transport.send_state);
            try std.testing.expectEqual(@as(usize, 0), transport.send_workers.len);
            try std.testing.expectEqual(@as(usize, 0), transport.send_active_jobs.len);
            try std.testing.expect(transport.sender_io == null);
            failing.fail_index = std.math.maxInt(usize);
            try transport.startAsyncSender();
            transport.stopAsyncSender();
            continue;
        };
        transport.stopAsyncSender();
        try std.testing.expect(transport.sender_io == null);
        failing.fail_index = std.math.maxInt(usize);
        try transport.startAsyncSender();
        transport.stopAsyncSender();
        try std.testing.expect(concurrency_failures >= 2);
        return;
    }
    return error.TestUnexpectedResult;
}

test "http snapshot sender borrows capacity and restarts after refused partial startup" {
    const AdmissionLane = @import("test_admission_lane.zig");
    const Unused = struct {
        fn execute(_: *anyopaque, _: std.mem.Allocator, _: common.HttpRequest) !common.HttpResponse {
            return error.UnexpectedRequest;
        }
        fn supportsConcurrent(_: *const anyopaque) bool {
            return true;
        }
        fn done() void {}
    };
    // Task completion does not guarantee immediate Threaded capacity reuse.
    // Inject refusal at each startup prefix, then allow a retry on the same
    // borrowed executor independently of worker-retirement scheduling.
    for (0..4) |refuse_after| {
        var lane = AdmissionLane.init(std.testing.allocator, refuse_after);
        defer lane.deinit();
        const io = lane.io();
        {
            var transport = try HttpSnapshotTransport.initShared(std.testing.allocator, .{
                .root_dir = "/tmp",
                .sender_io = io,
                .async_send_worker_count = 4,
            }, .{ .ptr = undefined, .vtable = &.{ .execute = Unused.execute, .supports_concurrent_requests = Unused.supportsConcurrent } }, null, std.testing.io);
            defer transport.deinit();
            try std.testing.expectError(error.ConcurrencyUnavailable, transport.startAsyncSender());
            try std.testing.expectEqual(refuse_after, lane.admitted);
            try std.testing.expectEqual(lane.admitted, lane.awaited);
            try std.testing.expectEqual(HttpSnapshotTransport.SenderState.stopped, transport.send_state);
            try std.testing.expectEqual(@as(usize, 0), transport.send_workers.len);
            try std.testing.expect(transport.sender_io == null);

            lane.refuse_after = null;
            try transport.startAsyncSender();
            try std.testing.expectEqual(refuse_after + 4, lane.admitted);
            transport.stopAsyncSender();
            try std.testing.expectEqual(lane.admitted, lane.awaited);
            try std.testing.expectEqual(HttpSnapshotTransport.SenderState.stopped, transport.send_state);
            try std.testing.expectEqual(@as(usize, 0), transport.send_workers.len);
            try std.testing.expect(transport.sender_io == null);
        }
        var probe = try io.concurrent(Unused.done, .{});
        probe.await(io);
        try std.testing.expectEqual(refuse_after + 5, lane.admitted);
        try std.testing.expectEqual(lane.admitted, lane.awaited);
    }
}
