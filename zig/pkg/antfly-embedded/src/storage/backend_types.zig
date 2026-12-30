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
const Allocator = std.mem.Allocator;

/// Receives validated finite scores while native record storage is borrowed.
/// Missing and deleted keys emit no value. A failure may leave partial output.
pub const ScoreSink = struct {
    context: *anyopaque,
    write: *const fn (*anyopaque, usize, f64) void,
};

/// Exactly one delivery per physical key, including null for absent/deleted
/// records. On failure output may be partial; callers own error cleanup.
pub const CompleteScoreSink = struct {
    context: *anyopaque,
    write: *const fn (*anyopaque, usize, ?f64) void,
    /// Optional synchronous delivery of a borrowed canonical batch. NaN denotes
    /// an absent/deleted score; all other values are validated finite scores.
    /// The receiver must not retain this slice or mutate its backing storage.
    write_decoded: ?*const fn (*anyopaque, []const f64) void = null,

    pub fn deliverDecoded(self: @This(), scores: []const f64) void {
        if (self.write_decoded) |write_batch| return write_batch(self.context, scores);
        for (scores, 0..) |score, i| self.write(self.context, i, if (std.math.isNan(score)) null else score);
    }
};

/// Shared durability expectations that higher layers can reason about without
/// depending on backend-specific flags like LMDB's no_sync/no_meta_sync.
pub const Durability = enum {
    /// The backend may defer all durable flush work.
    none,
    /// User data is durable, but metadata publication may lag.
    data,
    /// Commit is fully durable and visible after a crash/reopen.
    full,
};

/// Snapshot visibility expected from a read transaction.
pub const ReadVisibility = enum {
    /// Reads observe a stable point-in-time snapshot for the life of the txn.
    snapshot,
    /// Reads may observe later commits while the txn remains open.
    read_committed,
};

/// Transaction mode requested from a backend.
pub const TxnMode = enum {
    read,
    write,
};

/// Write execution style a backend can provide.
pub const WriteBatchMode = enum {
    /// Only single write transactions are available.
    none,
    /// Multiple writes can be committed atomically as one batch.
    atomic,
};

/// A logical namespace/partition hint within a backend.
///
/// A backend may realize this as:
/// - a native named database or column-family-like partition
/// - a prefixed key range in a shared ordered KV space
/// - or a single default namespace when no partitioning is needed
pub const Namespace = struct {
    /// `null` represents the unnamed/default namespace.
    name: ?[]const u8 = null,

    /// Governs whether data blocks loaded solely for this read should be
    /// published in the shared LSM block cache. Indexes and bloom filters are
    /// always retained normally. This is a read hint and is deliberately not
    /// part of namespace identity or persisted state.
    block_cache_admission: BlockCacheAdmission = .retain,
    /// Opt-in owner-bounded local point borrowing; ordinary point APIs keep
    /// their owned-result contract. This hint is not namespace identity.
    borrow_local_point_results: bool = false,
    /// Current-tip batch readers release source generations at the end of the
    /// call. Copy source-owned values at resolution; disk results already carry
    /// a block pin or transaction allocation. Not part of namespace identity.
    own_source_point_results: bool = false,

    pub const BlockCacheAdmission = enum {
        retain,
        transient,
    };

    pub fn retainDataBlocks(self: Namespace) bool {
        return self.block_cache_admission == .retain;
    }
};

/// Range bounds used by ordered scans.
pub const KeyRange = struct {
    start: ?[]const u8 = null,
    end: ?[]const u8 = null,
    start_inclusive: bool = true,
    end_inclusive: bool = false,
};

/// Ordered range scan direction.
pub const ScanOrder = enum {
    forward,
    reverse,
};

/// Initial cursor seek behavior independent of any specific backend.
pub const CursorStart = union(enum) {
    /// Start from the first key in the chosen direction.
    first,
    /// Seek to the first key greater than or equal to `key`.
    at_or_after: []const u8,
    /// Seek to the last key less than or equal to `key`.
    at_or_before: []const u8,
};

/// Transaction-open request independent of any specific backend.
pub const TxnOptions = struct {
    mode: TxnMode = .read,
    visibility: ReadVisibility = .snapshot,
};

pub const BatchMode = enum {
    default,
    bulk_ingest,
};

/// Whether a failed commit may still have applied its write (a WAL append or
/// direct ingest was attempted, or the write was published). The commit
/// returns its original error so internal callers can act on the cause, for
/// example cancellation; a caller that must classify a public outcome
/// installs a record here for the duration of its call. Thread-local because
/// commits run on the calling thread under the backend lock.
pub const CommitProgress = struct {
    maybe_applied: bool = false,
};
pub threadlocal var commit_progress: ?*CommitProgress = null;

pub const BatchOptions = struct {
    /// A caller holding a shared progress driver can yield the entire
    /// operation before opening a writer. Never skip serialization.
    try_write_gate: bool = false,
    /// A writer claims the domains whose data it can inspect or mutate.
    /// Unknown or mixed operations must serialize with both.
    write_domain: enum { general, projection, primary } = .general,
    /// Short primary metadata operations require admission before staging.
    /// Longer intent batches reserve only at the atomic publication boundary.
    reserve_publication_at_open: bool = false,
    /// Only isolated workers can queue at publication while holding a
    /// staged primary overlay. Consensus drivers must yield immediately.
    worker_publication: bool = false,
    /// A synchronous primary batch in a private restore generation. Backends
    /// may use physical writes without changing the commit durability policy.
    unpublished_restore: bool = false,
    /// Optional exact input slice a backend may borrow instead of copying.
    /// The caller keeps it immutable until abort or durable completion
    /// (including the wait on a staged commit). Derived writes remain owned.
    borrowed_input: ?[]const u8 = null,
    mode: BatchMode = .default,
    defer_commit_flush: bool = false,
    /// Topology copy materializes rows whose logical mutations were already
    /// captured at the original owner. Keep native controls and receipts.
    capture_committed_rows: bool = true,
    // Read-throughs performed by a write batch (for example, loading exact
    // vectors while building a derived index) may be one-pass scans. Keep the
    // default reusable, but let those callers avoid filling the shared block
    // cache with source blocks that already have a bounded native workspace.
    block_cache_admission: Namespace.BlockCacheAdmission = .retain,
    /// WS7/§3.2a: `.ride_along` marks this batch as background work that
    /// must never force its own durability barrier -- it becomes durable
    /// only when a later durable commit's checkpoint happens to cover it
    /// (retirement, reclamation, deferred progress/catch-up, status). Only
    /// a caller that can prove the work is safe to lose and redo on crash
    /// may pass this; every synchronous-ack caller must keep `.durable`, or
    /// an acknowledged write could be lost. Distinct from
    /// `defer_commit_flush`, which only defers an LSM memtable flush and
    /// carries no durability meaning (see apply_state.zig's
    /// contributeProgressDeferred for why that distinction matters).
    durability: enum { durable, ride_along } = .durable,

    pub fn reservesAtOpen(self: @This()) bool {
        return self.write_domain == .primary and self.reserve_publication_at_open;
    }
};

pub const BulkIngestFinishOptions = struct {
    pub const ProgressPhase = enum(u8) {
        begin,
        split,
        publish,
        complete,
    };

    pub const Progress = struct {
        phase: ProgressPhase,
        publish_window: u64 = 0,
        split_steps: u64 = 0,
        deferred_leaf_splits: u64 = 0,
        elapsed_ns: u64 = 0,
    };

    compact: bool = true,
    flush: bool = false,
    /// Maintenance target/hint for L0 debt left behind by bulk publish.
    ///
    /// This does not by itself authorize foreground compaction. Foreground
    /// publish paths must also set `max_foreground_compaction_steps`, otherwise
    /// the target is left for scheduled maintenance.
    max_deferred_l0_runs: ?usize = null,
    max_foreground_compaction_steps: usize = 0,
    /// Per-job input cap; null uses the backend policy, zero admits no work.
    /// An explicit cap never permits the oversized-single-job exception.
    max_foreground_compaction_input_bytes: ?u64 = null,
    max_foreground_compaction_ns: ?u64 = null,
    max_deferred_hbc_leaf_splits_per_publish: ?usize = null,
    max_deferred_hbc_leaf_split_members_per_publish: ?usize = null,
    bulk_rebuild_hbc_leaf_min_members: ?usize = null,
    progress_ctx: ?*anyopaque = null,
    progress_fn: ?*const fn (*anyopaque, Progress) void = null,
    /// Optional internal admission fence invoked before each bounded bulk
    /// publication window. Storage engines propagate its error without
    /// publishing the next window, leaving the session resumable/quarantined
    /// according to its caller's durability contract.
    admission_ctx: ?*anyopaque = null,
    admission_fn: ?*const fn (*anyopaque) anyerror!void = null,

    pub fn checkAdmission(self: @This()) !void {
        if (self.admission_fn) |check| if (self.admission_ctx) |ctx| try check(ctx);
    }
};

/// Common range-scan request shape for higher-level storage layers.
pub const RangeScanOptions = struct {
    namespace: Namespace = .{},
    range: KeyRange = .{},
    order: ScanOrder = .forward,
    limit: ?usize = null,
};

/// Common cursor-open request shape for higher-level storage layers.
pub const CursorOptions = struct {
    namespace: Namespace = .{},
    order: ScanOrder = .forward,
    start: CursorStart = .first,
};

/// Capabilities a backend can advertise while the abstraction is still
/// evolving. Higher layers should only depend on capabilities they actively
/// require.
pub const Capabilities = struct {
    max_atomic_compare_write_bytes: ?usize = null,
    ordered_ranges: bool = true,
    reverse_ranges: bool = false,
    cursors: bool = true,
    ordered_append_puts: bool = false,
    /// Bulk append accepts interleaved key ranges and repeated keys with
    /// last-write-wins semantics, without per-entry sorted insertion.
    unordered_bulk_append_puts: bool = false,
    native_namespaces: bool = false,
    duplicate_values: bool = false,
    nested_write_transactions: bool = false,
    write_batches: WriteBatchMode = .atomic,
    single_writer: bool = true,
    read_snapshots: ReadVisibility = .snapshot,
    /// The replay journal keeps one shared lane: per-hint lanes and their
    /// latest-sequence markers are filtered views of it (or, after an
    /// upgrade, stale leftovers of an older layout), never the source of
    /// truth. Consumers read the shared lane and the producer head.
    shared_replay_lane: bool = false,
};

/// Transitional alias while higher-level code migrates terminology away from
/// backend-shaped "keyspace" wording.
pub const Keyspace = Namespace;

/// Shared backend open options that are independent of any specific engine.
pub const OpenOptions = struct {
    read_only: bool = false,
    durability: Durability = .full,
    create_if_missing: bool = true,
};

pub const ReplayEntry = struct {
    sequence: u64,
    payload: []u8,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.payload);
        self.* = undefined;
    }
};

pub const ReplayLaneIterationStats = struct {
    scanned_entries: usize = 0,
    matched_entries: usize = 0,
    last_sequence: u64 = 0,
    scan_batches: usize = 0,
    fallback_used: bool = false,
    /// The batch stopped at its scan budget rather than at its match limit
    /// or the end of the lane: more entries follow `last_sequence`.
    scan_budget_exhausted: bool = false,
};

test "default backend capabilities assume ordered single-writer snapshots" {
    const caps: Capabilities = .{};
    try std.testing.expect(caps.ordered_ranges);
    try std.testing.expect(!caps.reverse_ranges);
    try std.testing.expect(caps.cursors);
    try std.testing.expect(!caps.ordered_append_puts);
    try std.testing.expect(!caps.native_namespaces);
    try std.testing.expect(caps.single_writer);
    try std.testing.expectEqual(WriteBatchMode.atomic, caps.write_batches);
    try std.testing.expectEqual(ReadVisibility.snapshot, caps.read_snapshots);
}

test "default namespace refers to the shared unnamed partition" {
    const namespace: Namespace = .{};
    try std.testing.expectEqual(@as(?[]const u8, null), namespace.name);
}

test "transaction defaults request snapshot reads" {
    const txn: TxnOptions = .{};
    try std.testing.expectEqual(TxnMode.read, txn.mode);
    try std.testing.expectEqual(ReadVisibility.snapshot, txn.visibility);
}

test "range scan defaults target the default namespace in forward order" {
    const scan: RangeScanOptions = .{};
    try std.testing.expectEqual(@as(?[]const u8, null), scan.namespace.name);
    try std.testing.expectEqual(ScanOrder.forward, scan.order);
    try std.testing.expectEqual(@as(?usize, null), scan.limit);
}

test "cursor defaults start at the first key in forward order" {
    const cursor: CursorOptions = .{};
    try std.testing.expectEqual(@as(?[]const u8, null), cursor.namespace.name);
    try std.testing.expectEqual(ScanOrder.forward, cursor.order);
    try std.testing.expectEqual(CursorStart.first, cursor.start);
}
