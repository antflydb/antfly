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

//! Durable table-level store for mmap exact-vector blocks.
//!
//! Publication order is immutable blocks, a fresh WAL generation, then an
//! atomic CURRENT manifest. Source mutations append complete committed WAL
//! batches. A handle is poisoned after an ambiguous append failure and must be
//! reopened, preventing duplicate commits after a failed fsync.

const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");

pub const recovery = @import("vector_block_recovery.zig");

/// Test-only count at the corpus-work boundary, including failed builds.
pub var test_native_base_build_attempts: std.atomic.Value(usize) = .init(0);
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;
const lsm_backend = @import("lsm_backend/mod.zig");
const generation_publication = @import("generation_publication.zig");
const vectorindex = @import("antfly_vectorindex");
const vector_block = vectorindex.vector_block;
const vector_wal = vectorindex.vector_block_wal;
const protected_wal = @import("protected_vector_wal.zig");
const vector_manifest = vectorindex.vector_block_manifest;
const wal_view = @import("vector_wal_view.zig");
const resource_manager_mod = @import("resource_manager.zig");
const exact_io = @import("exact_io.zig");
const internal_keys = @import("internal_keys.zig");
const artifact_codec = @import("db/enrichment/artifact_codec.zig");
const CancellationToken = @import("antfly_cancellation").CancellationToken;

pub const Encoding = vector_block.Encoding;

/// Borrowed only until all validation lanes join. Never attach these signals
/// to a generation, checkpoint handoff, restore, or WAL application.
pub const OpenControl = struct {
    cancellation: CancellationToken = .none,
    foreground: ?*const resource_manager_mod.ResourceManager = null,
    grace_ns: u64 = 50 * std.time.ns_per_ms,
    progress: if (builtin.is_test) ?*std.atomic.Value(usize) else void = if (builtin.is_test) null else {},
    pub const none: OpenControl = .{};

    pub fn recovery(manager: ?*const resource_manager_mod.ResourceManager, cancellation: CancellationToken) OpenControl {
        const enabled = manager != null and builtin.os.tag == .linux and
            @import("dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_PACE_VECTOR_OPEN");
        var control = OpenControl{ .cancellation = cancellation, .foreground = if (enabled) manager else null };
        if (builtin.is_test and enabled) {
            if (@import("antfly_platform").env.getenvU64("ANTFLY_BENCH_VECTOR_OPEN_GRACE_MS")) |ms|
                control.grace_ns = @as(u64, @min(ms, 1000)) * std.time.ns_per_ms;
        }
        return control;
    }

    const max_wait: u64 = 200 * std.time.ns_per_ms;

    fn allowance(work_ns: u64) u64 {
        // Under continuous foreground demand target one validation interval
        // in six, still admitting one shard per lane after at most 200 ms.
        return @min(max_wait, work_ns *| 5);
    }

    /// A sequence of fast queries can look continuously busy. The manager
    /// already records when the last reader leaves. Observe that value as
    /// an epoch; don't add a write or a clock read to the serving path.
    const Lane = struct {
        started: u64 = 0,
        busy_since: u64 = 0,
        last_drain: ?u64 = null,
        validation_ns: u64 = 0,
        completed: u8 = 0,
        slow: bool = false,

        // A single slow shard or a brief I/O burst is a poor reason to
        // extend the overlap with a fast open. Only pace lanes that cannot
        // finish 16 shards in one maximum wait. Require the rate to double
        // before leaving that state. Count time validating, excluding yields.
        fn observe(self: *Lane, work_ns: u64) void {
            self.validation_ns +|= work_ns;
            self.completed += 1;
            if (self.completed < 16) return;
            self.slow = self.validation_ns >= (if (self.slow) max_wait / 2 else max_wait);
            self.validation_ns = 0;
            self.completed = 0;
        }

        fn stalled(self: *Lane, manager: *const resource_manager_mod.ResourceManager, now: u64, grace: u64) bool {
            if (!manager.recentReadDemand(now, 0)) {
                self.last_drain = null;
                return false;
            }
            const epoch = manager.foreground_query_quiet_until_ns.load(.acquire);
            if (self.last_drain != epoch) {
                self.last_drain = epoch;
                self.busy_since = now;
            }
            return now -| self.busy_since >= grace;
        }
    };

    /// Never sleep holding an I/O ticket. Stop as soon as readers drain.
    /// The previous wait is excluded from the next work measurement.
    fn pace(self: OpenControl, lane: *Lane) void {
        self.paceWithClock(lane, @import("antfly_platform").time);
    }

    fn paceWithClock(self: OpenControl, lane: *Lane, comptime clock: type) void {
        const manager = self.foreground orelse return;
        var now = clock.monotonicNs();
        defer lane.started = now;
        const work = now -| lane.started;
        if (lane.started != 0) lane.observe(work);
        if (!lane.stalled(manager, now, self.grace_ns) or !lane.slow) return;
        var budget = allowance(work);
        const deadline = now +| budget;
        while (budget != 0) {
            if (self.cancellation.is_cancelled_fn != null and self.cancellation.isCancelled()) return;
            const step = @min(budget, 2 * std.time.ns_per_ms);
            clock.sleepNs(step);
            now = clock.monotonicNs();
            if (!lane.stalled(manager, now, self.grace_ns)) return;
            budget = @min(budget - step, deadline -| now);
        }
    }
};

const EmptyBaseLayout = struct {
    shard_count: u32,
    encoding: Encoding,
};

fn scorePrecisionForEncoding(encoding: Encoding) vector_manifest.ScorePrecision {
    return switch (encoding) {
        .artifact_reference => .artifact_reference,
        .float32 => .authoritative_float32,
        .float16 => .authoritative_float32_with_bounded_float16,
    };
}

const current_name = "CURRENT";
const max_manifest_bytes = protected_wal.max_vector_manifest_bytes;
const max_wal_bytes: usize = 512 * 1024 * 1024;
const wal_checkpoint_bytes: usize = 64 * 1024 * 1024;
// Ordinary WAL checkpoints should not recursively carry a multi-GiB
// delta tier. Large backlogs merge bounded newest suffixes; complete base
// publication/collection performs the full streaming consolidation.
const checkpoint_merge_input_bytes: u64 = 4 * wal_checkpoint_bytes;
const protected_block = @import("protected_vector_block.zig");
const max_block_bytes: usize = if (@sizeOf(usize) >= 8) 8 * 1024 * 1024 * 1024 else std.math.maxInt(usize);
var positional_read_test_nonce: @import("antfly_platform").atomic.Value(u64) = .init(0);
var retained_block_identity: @import("antfly_platform").atomic.Value(u64) = .init(1);

pub fn checkpointBlockPathAlloc(alloc: Allocator, root_dir: []const u8, generation: u64, shard_id: u32) ![]u8 {
    const name = try std.fmt.allocPrint(alloc, "block-{d}-{d}.afvb", .{ generation, shard_id });
    defer alloc.free(name);
    return try std.fs.path.join(alloc, &.{ root_dir, name });
}

pub fn checkpointWalPathAlloc(alloc: Allocator, root_dir: []const u8, generation: u64) ![]u8 {
    const name = try std.fmt.allocPrint(alloc, "wal-{d}.afvw", .{generation});
    defer alloc.free(name);
    return try std.fs.path.join(alloc, &.{ root_dir, name });
}

pub const RetainedBlock = struct {
    shared: *Shared,

    const segment_source = @import("../segment_source.zig");
    const MappedPayload = segment_source.MappedArtifact;

    const RangeBlock = struct {
        source: segment_source.Source,
        directory: vector_block.Reader.OwnedDirectory,

        fn open(alloc: Allocator, storage: lsm_backend.Storage, path: []const u8, length: u64) !*RangeBlock {
            var source = try storage.openLeasedImmutableSource(alloc, path);
            errdefer source.close();
            if (source.len() != length) return error.VectorBlockDescriptorMismatch;
            const self = try alloc.create(RangeBlock);
            errdefer alloc.destroy(self);
            self.source = source;
            self.directory = try vector_block.Reader.initRange(alloc, .{
                .context = self,
                .logical_len = std.math.cast(usize, length) orelse return error.FileTooBig,
                .read_into = read,
            });
            return self;
        }

        fn read(ptr: *anyopaque, offset: usize, out: []u8) !void {
            const self: *RangeBlock = @ptrCast(@alignCast(ptr));
            try self.source.readInto(offset, out);
        }

        fn destroy(self: *RangeBlock, alloc: Allocator) void {
            self.directory.deinit(alloc);
            self.source.close();
            alloc.destroy(self);
        }
    };

    const Payload = union(enum) {
        mapped: MappedPayload,
        heap: []u8,
        protected: *protected_block.Block,
        ranges: *RangeBlock,
    };

    const Shared = struct {
        alloc: Allocator,
        refs: @import("antfly_platform").atomic.Value(u64) = .init(1),
        identity: u64,
        payload: Payload,
        directory: ?RetainedBlock = null,
        image: []const u8 = &.{},
        representatives: []const u8 = &.{},
        metadata_charge: usize = 0,
    };

    fn init(alloc: Allocator, payload: Payload) !RetainedBlock {
        const shared = try alloc.create(Shared);
        const identity = retained_block_identity.fetchAdd(1, .monotonic);
        std.debug.assert(identity != 0);
        shared.* = .{ .alloc = alloc, .payload = payload, .identity = identity };
        return .{ .shared = shared };
    }

    pub fn retain(self: RetainedBlock) RetainedBlock {
        _ = self.shared.refs.fetchAdd(1, .monotonic);
        return self;
    }

    pub fn bytes(self: RetainedBlock) []const u8 {
        return switch (self.shared.payload) {
            .mapped => |value| value.bytes,
            .heap => |bytes_value| bytes_value,
            .protected, .ranges => unreachable, // Range-backed files never expose one contiguous plaintext image.
        };
    }

    pub fn len(self: RetainedBlock) usize {
        return switch (self.shared.payload) {
            .protected => |owner| @intCast(owner.pages.length),
            .ranges => |owner| @intCast(owner.source.len()),
            else => self.bytes().len,
        };
    }

    fn readAllAt(self: RetainedBlock, out: []u8, offset: usize) !void {
        switch (self.shared.payload) {
            .heap => |bytes_value| {
                if (offset > bytes_value.len or out.len > bytes_value.len - offset) return error.EndOfStream;
                @memcpy(out, bytes_value[offset..][0..out.len]);
            },
            .mapped => |value| try value.readAllAt(out, offset),
            .protected => |owner| try owner.pages.readInto(offset, out),
            .ranges => |owner| try owner.source.readInto(offset, out),
        }
    }

    /// Compaction clones the serving generation. Discarding pages in a
    /// shared mapping also drops the serving owner's resident translations.
    /// Leave shared clean pages to the kernel's normal memory-pressure policy.
    fn exclusiveMappedPages(self: RetainedBlock) ?[]align(std.heap.page_size_min) u8 {
        if (self.shared.refs.load(.acquire) != 1) return null;
        return switch (self.shared.payload) {
            .mapped => |mapped| mapped.bytes,
            .heap, .protected, .ranges => null,
        };
    }

    fn discardResidentPages(self: RetainedBlock) void {
        if (comptime builtin.os.tag != .freestanding) {
            const pages = self.exclusiveMappedPages() orelse return;
            std.posix.madvise(pages.ptr, pages.len, std.posix.MADV.DONTNEED) catch {};
        }
    }

    pub fn deinit(self: *RetainedBlock, _: Allocator) void {
        const shared = self.shared;
        self.* = undefined;
        if (shared.refs.fetchSub(1, .acq_rel) != 1) return;
        if (shared.directory) |*pinned| pinned.deinit(shared.alloc);
        const metadata_charge = shared.metadata_charge;
        defer if (metadata_charge != 0) {
            _ = metadata_used.fetchSub(metadata_charge, .acq_rel);
        };
        switch (shared.payload) {
            .mapped => |mapped| {
                if (comptime builtin.os.tag == .freestanding) {
                    unreachable;
                } else {
                    var owned = mapped;
                    owned.deinit();
                }
            },
            .heap => |heap| shared.alloc.free(heap),
            .protected => |owner| owner.destroy(shared.alloc),
            .ranges => |owner| owner.destroy(shared.alloc),
        }
        shared.alloc.destroy(shared);
    }
};

pub const BatchRecord = struct {
    kind: enum { upsert, tombstone },
    reference: ?struct { digest: [32]u8, dims: u32 } = null,
    key: []const u8,
    source_sequence: u64,
    revision: u64,
    vector: []const f32 = &.{},
};

pub const AppendOptions = struct {
    sync: bool = true,
};

pub const ReclaimStats = struct {
    observed_debt: usize = 0,
    removed: usize = 0,
    remaining_debt: usize = 0,
};

pub const ShardBlock = struct {
    shard_id: u32,
    bytes: []const u8,
};

pub const StagedBlock = struct {
    generation: u64,
    covered_source_sequence: u64,
    shard_id: u32,
    shard_count: u32,
    bytes: u64,
    admission_checksum: u32,
    encoding: Encoding,
    score_precision: vector_manifest.ScorePrecision,
};

/// A durable block awaiting readback. Only verified receipts may be published.
pub const SealedBlock = struct {
    receipt: StagedBlock,
    expected_hash: u64,

    pub fn verify(self: SealedBlock, store: *const Store, cancellation: CancellationToken) !StagedBlock {
        return store.verifyStagedReceipt(self.receipt, self.expected_hash, cancellation);
    }

    pub fn discard(self: SealedBlock, store: *const Store) void {
        store.discardStagedBlocks(&.{self.receipt});
    }
};

// At most eight inode syncs per builder. Manifest publication accepts only
// the receipts verified after the original writer descriptors have synced.
const CheckpointSyncBatch = struct {
    const Pending = struct { sink: lsm_backend.storage_io.AtomicWriteSink, sealed: SealedBlock };
    entries: [8]Pending = undefined,
    len: usize = 0,

    fn append(self: *@This(), sink: lsm_backend.storage_io.AtomicWriteSink, sealed: SealedBlock) void {
        self.entries[self.len] = .{ .sink = sink, .sealed = sealed };
        self.len += 1;
    }

    fn full(self: *const @This()) bool {
        return self.len == self.entries.len;
    }

    fn abort(self: *@This()) void {
        for (self.entries[0..self.len]) |*entry| entry.sink.abort();
        self.len = 0;
    }

    fn finish(self: *@This(), store: *Store, staged: *std.ArrayListUnmanaged(StagedBlock), parent_pending: *bool, profile: bool, seal_ns: *u64, verify_ns: *u64, cancellation: CancellationToken) !void {
        try staged.ensureUnusedCapacity(store.alloc, self.len);
        const entries = self.entries[0..self.len];
        self.len = 0;
        for (entries, 0..) |*entry, i| {
            errdefer for (entries[i + 1 ..]) |*remaining| remaining.sink.abort();
            const clock = @import("antfly_platform").time.monotonicNs;
            const begin = if (profile) clock() else 0;
            if (try entry.sink.finishBeforeParentSync()) parent_pending.* = true;
            const durable = if (profile) clock() else 0;
            staged.appendAssumeCapacity(try entry.sealed.verify(store, cancellation));
            if (profile) {
                seal_ns.* += durable -| begin;
                verify_ns.* += clock() -| durable;
            }
        }
    }
};

/// A projection consumes one vector space within an artifact family. Names
/// alone are insufficient after dimension changes, or when consumers share a
/// family with different dimensions. Coverage hashes are opaque manifest keys;
/// legacy name-only certificates miss this domain and are rebuilt naturally.
pub const ArtifactScope = struct {
    name_hash: u64,
    dimensions: u32,

    pub fn coverageHash(self: ArtifactScope) u64 {
        var bytes: [12]u8 = undefined;
        std.mem.writeInt(u64, bytes[0..8], self.name_hash, .little);
        std.mem.writeInt(u32, bytes[8..12], self.dimensions, .little);
        return std.hash.Wyhash.hash(0x6166766264696d31, &bytes);
    }

    pub fn lessThan(_: void, lhs: ArtifactScope, rhs: ArtifactScope) bool {
        return lhs.coverageHash() < rhs.coverageHash();
    }
};

pub const BaseBuildOptions = struct {
    // Keep both construction phases comfortably below the governed builder
    // slice on memory-constrained nodes. Small per-shard buffers prevent the
    // partition fan-out from retaining hundreds of MiB; 128 shards bound a
    // 1M x 768 float32 spool unit near 24 MiB without doubling cold mmap/open
    // fan-out for every generation.
    shard_count: u32 = 128,
    spool_buffer_bytes: usize = 64 * 1024,
    // Float16 is the compact candidate plane. Fresh writers co-publish a
    // lossless residual for native authoritative float32 completion; callers
    // still inspect score precision to distinguish authoritative completion
    // from deliberately bounded-only projections.
    encoding: vector_block.Encoding = .float16,
    /// Configured artifact families and dimensions, sorted by coverageHash. The
    /// shared base stores each payload once while publishing an independent
    /// exact cardinality/membership certificate for every logical scope.
    artifact_scopes: []const ArtifactScope = &.{},
};

pub const BaseBuildStats = struct {
    vectors: u64 = 0,
    vector_bytes: u64 = 0,
    artifact_bytes_scanned: u64 = 0,
    block_bytes: u64 = 0,
};

/// Durable but unpublished result of one snapshot-bound base build. Immutable
/// blocks may be staged without excluding writers; the caller later rotates
/// the WAL and publishes CURRENT under the short table-level mutation lock.
pub const StagedBaseBuild = struct {
    alloc: Allocator,
    storage: lsm_backend.Storage,
    root_dir: []u8,
    generation: u64,
    covered_source_sequence: u64,
    logical_shard_count: u32 = 0,
    encoding: Encoding = .float32,
    staged: []StagedBlock,
    coverages: []vector_manifest.Coverage,
    stats: BaseBuildStats,
    cleanup_staged: bool = true,

    /// Transfers ownership of the durable blocks to CURRENT. This is also
    /// used after an ambiguous CURRENT result: recovery, not the caller, must
    /// decide whether those files became authoritative.
    pub fn disarmCleanup(self: *StagedBaseBuild) void {
        self.cleanup_staged = false;
    }

    pub fn deinit(self: *StagedBaseBuild) void {
        if (self.cleanup_staged) discardStagedBlocksAt(
            self.alloc,
            self.storage,
            self.root_dir,
            self.staged,
        );
        self.alloc.free(self.root_dir);
        self.alloc.free(self.staged);
        self.alloc.free(self.coverages);
        self.* = undefined;
    }
};

/// A WAL-prefix checkpoint owns its staged files until CURRENT commits.
pub const StagedWalCheckpoint = struct {
    build: StagedBaseBuild,
    boundary: WalPrefixBoundary,
    previous_generation: u64,
    compact_existing: bool,
    selected: ?[]vector_manifest.Segment = null,

    pub fn deinit(self: *StagedWalCheckpoint) void {
        if (self.selected) |selected| self.build.alloc.free(selected);
        self.build.deinit();
    }
};

fn discardStagedBlocksAt(
    alloc: Allocator,
    storage: lsm_backend.Storage,
    root_dir: []const u8,
    staged: []const StagedBlock,
) void {
    for (staged) |receipt| {
        const separator = if (std.mem.endsWith(u8, root_dir, std.fs.path.sep_str)) "" else std.fs.path.sep_str;
        const path = std.fmt.allocPrint(alloc, "{s}{s}block-{d}-{d}.afvb", .{
            root_dir,
            separator,
            receipt.generation,
            receipt.shard_id,
        }) catch continue;
        defer alloc.free(path);
        storage.deleteFileAbsolute(path) catch {};
    }
}

pub const TopologyEpoch = struct {
    base_generation: u64,
    wal_mutation_sequence: u64,
};

pub const BaseWalDisposition = union(enum) {
    /// The staged base establishes a generation with no retained WAL prefix.
    no_tail,
    /// The staged snapshot contains this exact committed prefix; preserve any
    /// later complete batches as the new WAL tail.
    flatten_prefix: WalPrefixBoundary,
    /// A restore installed a complete authoritative source snapshot whose
    /// replay sequence belongs to a new epoch. Drop the imported old-epoch WAL
    /// instead of comparing incomparable sequence numbers.
    reset_source_epoch,
};

pub const WalPrefixBoundary = struct {
    generation: u64,
    committed_bytes: u64,
    covered_source_sequence: u64,
    // In-memory identity of the immutable prefix before this append target.
    manifest_generation: ?u64 = null,
    sealed_count: u8 = 0,

    fn stillPresent(self: WalPrefixBoundary, store: *const Store) bool {
        const manifest = store.manifest orelse return self.manifest_generation == null and self.generation == store.wal_generation;
        if (self.manifest_generation) |prior| {
            if (prior != manifest.latest_generation) return false;
        } else return self.generation == store.wal_generation;
        const sealed = manifest.sealed_wals.slice();
        if (self.generation == store.wal_generation) return self.sealed_count == sealed.len;
        // A backup can rotate the active file while a merge is staging.
        // Accept only the same append target sealed at its original position.
        // A publication that consumed any prefix changed latest_generation.
        if (self.sealed_count >= sealed.len or sealed[self.sealed_count].generation != self.generation) return false;
        var before: u64 = 0;
        for (sealed[0..self.sealed_count]) |extent| before += extent.committed_bytes;
        return self.committed_bytes >= before and
            self.committed_bytes - before <= sealed[self.sealed_count].committed_bytes;
    }
};

const RecoveredWal = struct {
    alloc: Allocator,
    bytes: []u8,
    replay: vector_wal.Replay,

    protected: bool,

    pub fn deinit(self: *RecoveredWal) void {
        self.replay.deinit();
        if (self.protected) std.crypto.secureZero(u8, self.bytes);
        self.alloc.free(self.bytes);
        self.* = undefined;
    }
};

/// Build and reshard spills are disposable, without any recovery authority.
/// A private ephemeral key also prevents a shard or earlier build from being
/// substituted, even while its ciphertext survives an interrupted build.
const BuildSpools = struct {
    store: *const Store,
    paths: [][]u8,
    lengths: []usize,
    scope: ?lsm_backend.WalProtection,

    fn init(store: *const Store, count: usize, generation: ?u64) !BuildSpools {
        const a = store.alloc;
        var scope: ?lsm_backend.WalProtection = null;
        var build_id: [16]u8 = undefined;
        if (store.directoryScope() != null or store.protected_scratch) {
            const io = if (store.directoryScope()) |owner| owner.io else if (comptime builtin.os.tag == .freestanding)
                return error.UnsupportedPlatform
            else
                std.Io.Threaded.global_single_threaded.io();
            var secret: [32]u8 = undefined;
            defer std.crypto.secureZero(u8, &secret);
            try io.randomSecure(&secret);
            try io.randomSecure(&build_id);
            scope = .initForDirectory(io, &secret, build_id);
        }
        errdefer if (scope) |*value| value.deinit();
        const paths = try a.alloc([]u8, count);
        errdefer a.free(paths);
        var assigned: usize = 0;
        errdefer for (paths[0..assigned]) |path| a.free(path);
        const lengths = try a.alloc(usize, count);
        errdefer a.free(lengths);
        @memset(lengths, 0);
        for (paths, 0..) |*path, shard| {
            const name = if (scope != null)
                try std.fmt.allocPrint(a, "spool-{x}-{d}.tmp", .{ &build_id, shard })
            else if (generation) |gen|
                try std.fmt.allocPrint(a, "compact-{d}-{d}.tmp", .{ gen, shard })
            else
                try std.fmt.allocPrint(a, "spool-{d}.tmp", .{shard});
            defer a.free(name);
            path.* = try std.fs.path.join(a, &.{ store.root_dir, name });
            assigned += 1;
        }
        return .{ .store = store, .paths = paths, .lengths = lengths, .scope = scope };
    }

    fn ownsName(name: []const u8) bool {
        if (!std.mem.endsWith(u8, name, ".tmp")) return false;
        var parts = std.mem.splitScalar(u8, name[0 .. name.len - ".tmp".len], '-');
        const prefix = parts.next() orelse return false;
        const first = parts.next() orelse return false;
        const shard = parts.next();
        if (parts.next() != null or generation_publication.fileNumber(u32, shard orelse first, 0) == null) return false;
        if (std.mem.eql(u8, prefix, "compact")) return shard != null and generation_publication.fileNumber(u64, first, 1) != null;
        if (!std.mem.eql(u8, prefix, "spool")) return false;
        if (shard == null) return true;
        if (first.len != 32) return false;
        for (first) |byte| if (!std.ascii.isDigit(byte) and (byte < 'a' or byte > 'f')) return false;
        return true;
    }

    fn deinit(self: *BuildSpools) void {
        if (self.scope) |*scope| scope.deinit();
        for (self.paths) |path| {
            self.store.storage.deleteFileAbsolute(path) catch {};
            self.store.alloc.free(path);
        }
        self.store.alloc.free(self.paths);
        self.store.alloc.free(self.lengths);
    }

    fn flush(self: *BuildSpools, shard: usize, buffer: *std.ArrayListUnmanaged(u8)) !void {
        if (buffer.items.len == 0) return;
        const path = self.paths[shard];
        const offset = self.lengths[shard];
        if (offset == 0) try atomicReplace(self.store.alloc, self.store.storage, path, &.{});
        const next = try std.math.add(usize, offset, buffer.items.len);
        if (next > max_block_bytes) return error.VectorBlockTooLarge;
        if (self.scope) |*scope| {
            var ambiguous: bool = false;
            try protected_wal.append(self.store.alloc, self.store.storage, path, scope, shard, offset, buffer.items, false, &ambiguous);
            std.crypto.secureZero(u8, buffer.items);
        } else try self.store.storage.appendFileAbsolute(self.store.alloc, path, buffer.items, false);
        self.lengths[shard] = next;
        buffer.clearRetainingCapacity();
    }

    fn sync(self: *const BuildSpools, shard: usize) !void {
        if (self.lengths[shard] != 0) try self.store.storage.syncFileContentsAbsolute(self.paths[shard]);
    }

    fn read(self: *const BuildSpools, shard: usize) ![]u8 {
        if (self.lengths[shard] == 0) return self.store.alloc.alloc(u8, 0);
        if (self.scope) |*scope| return protected_wal.readSpool(self.store.alloc, scope, self.store.storage, self.paths[shard], shard, self.lengths[shard]);
        return self.store.storage.readFileAlloc(self.store.alloc, self.paths[shard], boundedReadLimit(max_block_bytes));
    }
    fn free(self: *const BuildSpools, bytes: []u8) void {
        if (self.scope != null) std.crypto.secureZero(u8, bytes);
        self.store.alloc.free(bytes);
    }
};

pub const StartupOwner = enum { exact, source };

pub const Protection = struct {
    directory: ?*const lsm_backend.WalProtection = null,
    protected_scratch: bool = false,
};

pub const Store = struct {
    alloc: Allocator,
    storage: lsm_backend.Storage,
    root_dir: []u8,
    // Each writer or reader generation owns its key copy. Snapshot clones can
    // outlive the source payload service that issued them.
    directory_owner: ?lsm_backend.WalProtection = null,
    protected_scratch: bool = false,
    read_only: bool = false,
    manifest: ?vector_manifest.Manifest = null,
    manifest_segments: []vector_manifest.Segment = &.{},
    manifest_coverages: []vector_manifest.Coverage = &.{},
    shared_manifest: ?*SharedManifest = null,

    wal_generation: u64 = 1,
    wal_committed_bytes: u64 = 0,
    wal_has_mutations: bool = false,
    wal_latest_mutation_sequence: u64 = 0,
    active_wal_min_mutation_sequence: ?u64 = null,
    last_committed_batch: ?u64 = null,
    covered_source_sequence: u64 = 0,
    segment_covered_source_sequence: u64 = 0,
    poisoned: bool = false,

    const SharedManifest = struct {
        refs: std.atomic.Value(usize) = .init(1),
        alloc: Allocator,
        segments: []vector_manifest.Segment,
        coverages: []vector_manifest.Coverage,

        fn retain(self: *@This()) *@This() {
            _ = self.refs.fetchAdd(1, .monotonic);
            return self;
        }
        fn release(self: *@This()) void {
            if (self.refs.fetchSub(1, .acq_rel) != 1) return;
            const alloc = self.alloc;
            alloc.free(self.segments);
            alloc.free(self.coverages);
            alloc.destroy(self);
        }
    };

    pub fn directoryScope(self: *const Store) ?*const lsm_backend.WalProtection {
        return if (self.directory_owner) |*scope| scope else null;
    }

    fn protection(self: *const Store) Protection {
        return .{ .directory = self.directoryScope(), .protected_scratch = self.protected_scratch };
    }

    /// Process-local cache identity. A descriptor alone cannot distinguish
    /// identical shards in different roots or an owner replaced at the same
    /// path. The directory tag binds both the store incarnation and its key.
    /// A staged receipt owns only the digest, never a borrowed path or key.
    fn readerOwner(self: *const Store) [32]u8 {
        const provider = [_]usize{ @intFromPtr(self.storage.ptr), @intFromPtr(self.storage.vtable), @intFromPtr(self.storage.boundary_dispatch) };
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(std.mem.asBytes(&provider));
        hash.update(self.root_dir);
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        const scope = self.directoryScope() orelse return digest;
        return scope.controlTag("antfly/directory/vector-reader-cache/v1", &digest);
    }

    fn requiresAuthenticatedBlockReads(self: *const Store) bool {
        return self.directoryScope() != null or self.storage.vtable.authenticated_immutable_ranges;
    }

    /// The optional metadata image contains plaintext index data. A mapped
    /// input block says nothing about the destination's storage policy.
    pub fn canMapPlaintextBlocks(self: *const Store) bool {
        return !self.requiresAuthenticatedBlockReads() and self.storage.vtable.direct_immutable_mapping;
    }

    fn shareManifest(self: *Store) !void {
        if (self.shared_manifest != null) return;
        const shared = try self.alloc.create(SharedManifest);
        shared.* = .{ .alloc = self.alloc, .segments = self.manifest_segments, .coverages = self.manifest_coverages };
        self.shared_manifest = shared;
    }

    fn ownManifest(self: *Store) !void {
        const shared = self.shared_manifest orelse return;
        const segments = try self.alloc.dupe(vector_manifest.Segment, self.manifest_segments);
        errdefer self.alloc.free(segments);
        const coverages = try self.alloc.dupe(vector_manifest.Coverage, self.manifest_coverages);
        shared.release();
        self.shared_manifest = null;
        self.manifest_segments = segments;
        self.manifest_coverages = coverages;
        if (self.manifest) |*manifest| {
            manifest.segments = segments;
            manifest.coverages = coverages;
        }
    }
    /// Clone the already validated writer state without invoking recovery.
    /// Callers serialize append/publication against the original generation.
    pub fn clone(self: *const Store, alloc: Allocator) !Store {
        const root = try alloc.dupe(u8, self.root_dir);
        errdefer alloc.free(root);
        if (self.shared_manifest) |shared| {
            var result = self.*;
            result.alloc = alloc;
            result.root_dir = root;
            result.shared_manifest = shared.retain();
            return result;
        }
        const segments = try alloc.dupe(vector_manifest.Segment, self.manifest_segments);
        errdefer alloc.free(segments);
        const coverages = try alloc.dupe(vector_manifest.Coverage, self.manifest_coverages);
        var result = self.*;
        result.alloc = alloc;
        result.root_dir = root;
        result.manifest_segments = segments;
        result.manifest_coverages = coverages;
        if (result.manifest) |*manifest| {
            manifest.segments = segments;
            manifest.coverages = coverages;
        }
        return result;
    }

    pub fn open(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8) !Store {
        return openWriter(alloc, storage, root_dir, .{});
    }

    pub fn openWriter(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8, binding: Protection) !Store {
        return openWriterInternal(alloc, storage, root_dir, binding, false);
    }

    pub fn openRepairWriter(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8, binding: Protection) !Store {
        return openWriterInternal(alloc, storage, root_dir, binding, true);
    }

    fn openWriterInternal(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8, binding: Protection, repair: bool) !Store {
        var opened = try openInternalWithState(alloc, storage, root_dir, false, null, null, null, false, &.{}, binding, repair, .none);
        defer for (opened.blocks) |*block| block.deinit(alloc);
        alloc.free(opened.blocks);
        opened.blocks = &.{};
        alloc.free(opened.readers);
        opened.readers = &.{};
        alloc.free(opened.reader_order);
        opened.reader_order = &.{};
        alloc.free(opened.shard_offsets);
        opened.shard_offsets = &.{};
        opened.wal.deinit();
        opened.store.freeWalBytes(opened.wal_bytes);
        opened.wal_bytes = &.{};
        opened.wal_order.deinit(alloc);
        return opened.store;
    }

    pub fn openWithBlocks(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8) !Opened {
        return openReaders(alloc, storage, root_dir, .{}, false, null);
    }

    /// Reader opens never create missing authority or repair a writer's tail.
    pub fn openReadOnlyWithBlocks(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8) !Opened {
        return openReaders(alloc, storage, root_dir, .{}, true, null);
    }

    /// Refresh CURRENT/WAL on the same mount. Its provider, root, protection
    /// and access mode travel together. A different mount must supply its own
    /// binding to openReaders, where candidate blocks are revalidated.
    pub fn openWithBlocksReusing(alloc: Allocator, previous: *const Opened) !Opened {
        return openReaders(alloc, previous.store.storage, previous.store.root_dir, previous.store.protection(), previous.store.read_only, previous);
    }

    pub fn openReaders(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8, binding: Protection, read_only: bool, previous: ?*const Opened) !Opened {
        return openReadersCancellable(alloc, storage, root_dir, binding, read_only, previous, .none);
    }

    /// The signal belongs to the opening owner and is never retained by
    /// the published store. Parallel cold validation needs a thread-safe
    /// boolean probe. Fallible-only checkpoints run on the opening thread.
    pub fn openReadersCancellable(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8, binding: Protection, read_only: bool, previous: ?*const Opened, cancellation: CancellationToken) !Opened {
        return openInternalWithState(alloc, storage, root_dir, true, previous, null, null, read_only, &.{}, binding, false, .{ .cancellation = cancellation });
    }

    pub fn openForAdmission(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8, binding: Protection, read_only: bool, previous: ?*const Opened, control: OpenControl) !Opened {
        return openInternalWithState(alloc, storage, root_dir, true, previous, null, null, read_only, &.{}, binding, false, control);
    }

    pub fn deinit(self: *Store) void {
        if (self.directory_owner) |*scope| scope.deinit();
        if (self.shared_manifest) |shared| shared.release() else {
            if (self.manifest_segments.len != 0) self.alloc.free(self.manifest_segments);
            if (self.manifest_coverages.len != 0) self.alloc.free(self.manifest_coverages);
        }
        self.alloc.free(self.root_dir);
        self.* = undefined;
    }

    pub fn nextBatchId(self: *const Store) !u64 {
        return std.math.add(u64, self.last_committed_batch orelse 0, 1) catch error.VectorWalBatchOverflow;
    }

    pub fn walPrefixBoundary(self: *const Store) WalPrefixBoundary {
        return .{
            .manifest_generation = if (self.manifest) |m| m.latest_generation else null,
            .sealed_count = if (self.manifest) |m| m.sealed_wals.count else 0,
            .generation = self.wal_generation,
            .committed_bytes = self.wal_committed_bytes,
            .covered_source_sequence = self.covered_source_sequence,
        };
    }

    /// Changes only when exact-vector content changes. Coverage-only WAL
    /// commits deliberately leave this epoch stable so derived topology does
    /// not rebuild for unrelated table/source progress.
    pub fn topologyEpoch(self: *const Store) ?TopologyEpoch {
        const manifest = self.manifest orelse return null;
        return .{
            .base_generation = manifest.base_generation,
            .wal_mutation_sequence = self.wal_latest_mutation_sequence,
        };
    }

    pub fn shouldCheckpointWal(self: *const Store) bool {
        return self.walExtentPressure() or (self.wal_has_mutations and self.wal_committed_bytes >= wal_checkpoint_bytes);
    }

    /// Retain headroom for concurrent appends if maintenance falls behind.
    pub fn walNeedsBackpressure(self: *const Store) bool {
        return self.wal_has_mutations and self.wal_committed_bytes >= 2 * wal_checkpoint_bytes;
    }

    pub fn walExtentPressure(self: *const Store) bool {
        const manifest = self.manifest orelse return false;
        return self.wal_has_mutations and manifest.sealed_wals.count + 1 >= vector_manifest.wal_extents.max_extents;
    }

    pub fn checkpointedThrough(self: *const Store) u64 {
        return self.segment_covered_source_sequence;
    }

    pub fn appendBatch(
        self: *Store,
        batch_id: u64,
        records: []const BatchRecord,
        covered_source_sequence: u64,
        options: AppendOptions,
    ) !void {
        var writer = try self.encodeBatch(batch_id, records, covered_source_sequence);
        defer writer.deinit();
        try self.appendEncodedBatch(&writer, records, options);
    }

    pub fn encodeBatch(self: *Store, batch_id: u64, records: []const BatchRecord, covered_source_sequence: u64) !vector_wal.Writer {
        if (self.poisoned) return error.VectorBlockStoreRequiresReopen;
        if (self.manifest == null) return error.MissingVectorBlockManifest;
        if (records.len == 0) return error.EmptyVectorWalBatch;
        var writer = vector_wal.Writer.initAfterCommitted(self.alloc, self.last_committed_batch, self.covered_source_sequence);
        errdefer writer.deinit();
        for (records) |record| {
            if (record.source_sequence < self.segment_covered_source_sequence) return error.VectorWalOverlapsCheckpoint;
            if (record.source_sequence > covered_source_sequence) return error.InvalidVectorWalCommit;
            switch (record.kind) {
                .upsert => if (record.reference) |ref|
                    try writer.appendReference(batch_id, record.source_sequence, record.revision, record.key, ref.dims, &ref.digest)
                else
                    try writer.appendUpsert(batch_id, record.source_sequence, record.revision, record.key, record.vector),
                .tombstone => {
                    if (record.vector.len != 0) return error.InvalidVectorWalRecord;
                    try writer.appendTombstone(batch_id, record.source_sequence, record.revision, record.key);
                },
            }
        }
        try writer.commit(batch_id, covered_source_sequence);
        return writer;
    }

    pub fn appendEncodedBatch(self: *Store, writer: *const vector_wal.Writer, records: []const BatchRecord, options: AppendOptions) !void {
        if (self.poisoned) return error.VectorBlockStoreRequiresReopen;
        try self.appendWriter(writer.last_committed_batch.?, writer.covered_source_sequence, writer.bytes(), options);
        self.wal_has_mutations = self.wal_has_mutations or records.len != 0;
        for (records) |record| {
            self.wal_latest_mutation_sequence = @max(self.wal_latest_mutation_sequence, record.source_sequence);
            self.active_wal_min_mutation_sequence = @min(self.active_wal_min_mutation_sequence orelse record.source_sequence, record.source_sequence);
        }
    }

    pub fn appendCoverage(self: *Store, batch_id: u64, covered_source_sequence: u64, options: AppendOptions) !void {
        var writer = try self.encodeCoverage(batch_id, covered_source_sequence);
        defer writer.deinit();
        try self.appendEncodedBatch(&writer, &.{}, options);
    }

    pub fn encodeCoverage(self: *Store, batch_id: u64, covered_source_sequence: u64) !vector_wal.Writer {
        if (self.poisoned) return error.VectorBlockStoreRequiresReopen;
        if (self.manifest == null) return error.MissingVectorBlockManifest;
        var writer = vector_wal.Writer.initAfterCommitted(self.alloc, self.last_committed_batch, self.covered_source_sequence);
        errdefer writer.deinit();
        try writer.appendCoverage(batch_id, covered_source_sequence);
        try writer.commit(batch_id, covered_source_sequence);
        return writer;
    }

    fn idleWalTip(self: *const Store) !?protected_wal.IdleWal.Tip {
        const base = self.manifest orelse return null;
        if (self.read_only or self.poisoned or self.directory_owner == null or base.requires_primary_rebuild or
            self.wal_generation != base.wal_generation or self.wal_committed_bytes <= base.wal_committed_bytes) return null;
        if (self.wal_committed_bytes > max_wal_bytes) return error.VectorWalTooLarge;
        return .{
            .base = base.latest_generation,
            .generation = self.wal_generation,
            .published = base.wal_committed_bytes,
            .committed = self.wal_committed_bytes,
            .sealed = try base.sealed_wals.bytes(),
            .covered = self.covered_source_sequence,
            .last_batch = self.last_committed_batch orelse return null,
        };
    }

    pub fn needsIdleWalPublication(self: *const Store) !bool {
        return (try self.idleWalTip()) != null;
    }

    pub fn captureIdleWal(self: *const Store) !?protected_wal.IdleWal {
        const tip = try self.idleWalTip() orelse return null;
        return .{
            .alloc = self.alloc,
            .path = try self.walPathAlloc(tip.generation),
            .scope = protected_wal.vectorScope(&self.directory_owner.?),
            .tip = tip,
        };
    }

    /// CURRENT-only publication. Keep the serving generation, source cut,
    /// revision and caches intact. A previous idle pass may have advanced the
    /// on-disk floor beyond the immutable manifest inherited by an append.
    pub fn publishIdleWal(self: *const Store, pending: *const protected_wal.IdleWal) !bool {
        const tip = try self.idleWalTip() orelse return false;
        const path = try self.walPathAlloc(tip.generation);
        defer self.alloc.free(path);
        var scope = protected_wal.vectorScope(&self.directory_owner.?);
        defer scope.deinit();
        if (!pending.matches(tip, path, &scope)) return false;
        const current = try self.currentPathAlloc();
        defer self.alloc.free(current);
        const control = try self.storage.readFileAlloc(self.alloc, current, max_manifest_bytes + protected_wal.manifest_overhead);
        defer self.freeWalBytes(control);
        const plain = try protected_wal.openManifest(&self.directory_owner.?, control);
        var decoded = try vector_manifest.decodeAlloc(self.alloc, plain);
        defer decoded.deinit(self.alloc);
        var durable = decoded.manifest;
        if (durable.wal_committed_bytes < tip.published or durable.wal_committed_bytes > tip.committed)
            return error.InvalidVectorBlockPublicationBoundary;
        // Preserve every other field. In particular an ambiguous scope
        // declaration must be reconciled by its owner, never overwritten.
        var expected = self.manifest.?;
        expected.wal_committed_bytes = durable.wal_committed_bytes;
        const canonical = try expected.encodeAlloc(self.alloc);
        defer self.freeWalBytes(canonical);
        if (!std.mem.eql(u8, plain, canonical)) return error.InvalidVectorBlockPublicationBoundary;
        try pending.fence(self.storage);
        if (durable.wal_committed_bytes == tip.committed) {
            try self.fenceCurrent();
            return true;
        }
        durable.wal_committed_bytes = tip.committed;
        const encoded = try self.encodeManifest(self.alloc, durable);
        defer self.alloc.free(encoded);
        try generation_publication.publishControlFile(self.alloc, self.storage, current, encoded);
        return true;
    }

    /// Called on a preallocated successor under writer exclusion. The old
    /// append target becomes immutable at a complete transaction boundary;
    /// CURRENT names both it and the new empty append target. No WAL is read
    /// or copied. The caller must invalidate its writer on ambiguous failure.
    pub fn sealWal(self: *Store) !bool {
        if (self.poisoned) return error.VectorBlockStoreRequiresReopen;
        var manifest = self.manifest orelse return false;
        const sealed_bytes = try manifest.sealed_wals.bytes();
        if (self.wal_committed_bytes == sealed_bytes or manifest.sealed_wals.count == vector_manifest.wal_extents.max_extents) return false;
        const next_generation = try std.math.add(u64, self.wal_generation, 1);
        const active_path = try self.walPathAlloc(self.wal_generation);
        defer self.alloc.free(active_path);
        const next_path = try self.walPathAlloc(next_generation);
        defer self.alloc.free(next_path);
        const current_path = try self.currentPathAlloc();
        defer self.alloc.free(current_path);
        manifest.sealed_wals.items[manifest.sealed_wals.count] = .{
            .generation = self.wal_generation,
            .committed_bytes = self.wal_committed_bytes - sealed_bytes,
            .covered_source_sequence = self.covered_source_sequence,
            .last_batch = self.last_committed_batch orelse return error.InvalidVectorBlockPublicationBoundary,
            .min_mutation_sequence = self.active_wal_min_mutation_sequence,
        };
        manifest.sealed_wals.count += 1;
        manifest.wal_generation = next_generation;
        manifest.wal_committed_bytes = self.wal_committed_bytes;
        // Preserve the base source floor, especially for an omitted physical
        // base. The sealed WAL itself proves the newer applied watermark.
        const encoded = try self.encodeManifest(self.alloc, manifest);
        defer self.alloc.free(encoded);
        if (try self.activeWalWireBytes(active_path, self.wal_committed_bytes - sealed_bytes) != try self.storage.fileSize(active_path))
            return error.InvalidVectorBlockPublicationBoundary;
        try self.storage.syncFileContentsAbsolute(active_path);
        try atomicReplace(self.alloc, self.storage, next_path, &.{});
        generation_publication.publishControlFile(self.alloc, self.storage, current_path, encoded) catch |err| {
            self.poisoned = err == error.GenerationPublicationDurabilityUncertain;
            return err;
        };
        self.manifest = manifest;
        self.wal_generation = next_generation;
        self.active_wal_min_mutation_sequence = null;
        return true;
    }

    /// Publishes the real, O(1) authority for a logical projection which has no
    /// vectors yet. This is also the transaction bootstrap for a fresh index:
    /// a subsequent complete-snapshot capture may append every vector at this
    /// same source boundary without first scanning primary artifacts.
    pub fn publishEmptyBase(
        self: *Store,
        generation: u64,
        covered_source_sequence: u64,
        options: BaseBuildOptions,
    ) !void {
        if (self.poisoned) return error.VectorBlockStoreRequiresReopen;
        if (self.manifest != null) return error.VectorBlockManifestAlreadyExists;
        if (options.shard_count == 0 or options.shard_count > vector_manifest.max_shards or
            !std.math.isPowerOfTwo(options.shard_count))
        {
            return error.InvalidVectorBlockBuildOptions;
        }
        var previous_scope: ?u64 = null;
        for (options.artifact_scopes) |scope| {
            if (scope.dimensions == 0) return error.InvalidVectorBlockBuildOptions;
            const scope_hash = scope.coverageHash();
            if (previous_scope) |previous| if (scope_hash <= previous) return error.InvalidVectorBlockBuildOptions;
            previous_scope = scope_hash;
        }
        const coverages = try self.alloc.alloc(vector_manifest.Coverage, options.artifact_scopes.len);
        defer self.alloc.free(coverages);
        for (coverages, options.artifact_scopes) |*coverage, scope| coverage.* = .{
            .scope_hash = scope.coverageHash(),
            .vector_count = 0,
            .key_hash_xor = 0,
            .key_hash_sum = 0,
        };
        try self.publishStagedGenerationMode(
            generation,
            covered_source_sequence,
            &.{},
            .replace_base,
            coverages,
            null,
            false,
            .{ .shard_count = options.shard_count, .encoding = options.encoding },
        );
    }

    /// Both the manifest and the requested scope hashes are sorted.
    pub fn hasArtifactScopes(self: *const Store, scope_hashes: []const u64) bool {
        const manifest = self.manifest orelse return false;
        var requested: usize = 0;
        for (manifest.coverages) |coverage| {
            if (requested == scope_hashes.len) return true;
            if (coverage.scope_hash == scope_hashes[requested]) requested += 1;
        }
        return requested == scope_hashes.len;
    }

    pub fn artifactScopesMatch(self: *const Store, other: *const Store) bool {
        const ours = self.manifest orelse return false;
        const theirs = other.manifest orelse return false;
        if (ours.coverages.len != theirs.coverages.len) return false;
        for (ours.coverages, theirs.coverages) |left, right| {
            if (!std.meta.eql(left, right)) return false;
        }
        return true;
    }

    /// Serialize with vector publication. Read the actual CURRENT after a
    /// failed append, since the previous reader may predate a WAL rotation.
    /// Do not open or truncate the WAL while invalidating its serving proof.
    pub fn requirePrimaryRebuild(alloc: Allocator, storage: lsm_backend.Storage, root: []const u8, owner: ?*const lsm_backend.WalProtection) !void {
        const path = try std.fs.path.join(alloc, &.{ root, current_name });
        defer alloc.free(path);
        const current = storage.readFileAlloc(alloc, path, max_manifest_bytes + protected_wal.manifest_overhead) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer alloc.free(current);
        defer if (owner != null) std.crypto.secureZero(u8, current);
        const payload = if (owner) |scope| try protected_wal.openManifest(scope, current) else current;
        var decoded = try vector_manifest.decodeForRepairAlloc(alloc, payload);
        defer decoded.deinit(alloc);
        if (decoded.manifest.requires_primary_rebuild) {
            // A previous publication may have failed after rename.
            try storage.syncFileContentsAbsolute(path);
            try storage.syncParentAbsolute(path);
            return;
        }
        decoded.manifest.requires_primary_rebuild = true;
        const raw = try decoded.manifest.encodeAlloc(alloc);
        defer alloc.free(raw);
        defer if (owner != null) std.crypto.secureZero(u8, raw);
        const encoded = if (owner) |scope| try protected_wal.sealManifest(alloc, scope, raw) else raw;
        defer if (owner != null) alloc.free(encoded);
        try generation_publication.publishControlFile(alloc, storage, path, encoded);
    }

    /// Resolve an already-visible control file before installing a recovered view.
    pub fn fenceCurrent(self: *const Store) !void {
        const path = try self.currentPathAlloc();
        defer self.alloc.free(path);
        try self.storage.syncFileContentsAbsolute(path);
        try self.storage.syncParentAbsolute(path);
    }

    /// Adds logical artifact scopes to an already-authoritative generation.
    /// Scope declaration is a checksummed CURRENT-only transaction: immutable
    /// blocks and the committed WAL prefix do not change, so existing query
    /// leases remain valid. New scopes begin empty and are populated by the
    /// following source-capture WAL transaction before readiness is certified.
    pub fn declareArtifactScopes(self: *Store, scope_hashes: []const u64) !bool {
        if (self.poisoned) return error.VectorBlockStoreRequiresReopen;
        try self.ownManifest();
        const manifest = self.manifest orelse return error.MissingVectorBlockManifest;
        var previous_scope: ?u64 = null;
        for (scope_hashes) |scope_hash| {
            if (previous_scope) |previous| if (scope_hash <= previous) return error.InvalidVectorBlockBuildOptions;
            previous_scope = scope_hash;
        }

        const max_count = std.math.add(usize, manifest.coverages.len, scope_hashes.len) catch
            return error.VectorBlockManifestTooLarge;
        const merged = try self.alloc.alloc(vector_manifest.Coverage, max_count);
        var existing_index: usize = 0;
        var requested_index: usize = 0;
        var merged_count: usize = 0;
        var changed = false;
        while (existing_index < manifest.coverages.len or requested_index < scope_hashes.len) {
            const take_existing = requested_index == scope_hashes.len or
                (existing_index < manifest.coverages.len and
                    manifest.coverages[existing_index].scope_hash < scope_hashes[requested_index]);
            if (take_existing) {
                merged[merged_count] = manifest.coverages[existing_index];
                existing_index += 1;
                merged_count += 1;
                continue;
            }
            if (existing_index < manifest.coverages.len and
                manifest.coverages[existing_index].scope_hash == scope_hashes[requested_index])
            {
                merged[merged_count] = manifest.coverages[existing_index];
                existing_index += 1;
                requested_index += 1;
                merged_count += 1;
                continue;
            }
            merged[merged_count] = .{
                .scope_hash = scope_hashes[requested_index],
                .vector_count = 0,
                .key_hash_xor = 0,
                .key_hash_sum = 0,
            };
            requested_index += 1;
            merged_count += 1;
            changed = true;
        }
        if (!changed) {
            self.alloc.free(merged);
            return false;
        }
        const owned = self.alloc.realloc(merged, merged_count) catch |err| {
            self.alloc.free(merged);
            return err;
        };
        errdefer self.alloc.free(owned);
        var next = manifest;
        next.coverages = owned;
        try next.validate();
        const encoded = try self.encodeManifest(self.alloc, next);
        defer self.alloc.free(encoded);
        const current_path = try self.currentPathAlloc();
        defer self.alloc.free(current_path);
        generation_publication.publishControlFile(self.alloc, self.storage, current_path, encoded) catch |err| {
            self.poisoned = true;
            return err;
        };

        if (self.manifest_coverages.len != 0) self.alloc.free(self.manifest_coverages);
        self.manifest_coverages = owned;
        self.manifest = next;
        self.manifest.?.coverages = self.manifest_coverages;
        return true;
    }

    fn appendWriter(self: *Store, batch_id: u64, covered_source_sequence: u64, bytes: []const u8, options: AppendOptions) !void {
        const next_bytes = std.math.add(u64, self.wal_committed_bytes, bytes.len) catch return error.VectorWalTooLarge;
        if (next_bytes > max_wal_bytes) return error.VectorWalTooLarge;
        const path = try self.walPathAlloc(self.wal_generation);
        defer self.alloc.free(path);
        var may_have_appended: bool = undefined;
        const written = if (self.directory_owner) |*scope|
            protected_wal.append(self.alloc, self.storage, path, scope, self.wal_generation, self.wal_committed_bytes - try self.manifest.?.sealed_wals.bytes(), bytes, options.sync, &may_have_appended)
        else
            self.storage.appendFileAbsoluteChecked(self.alloc, path, bytes, options.sync, &may_have_appended);
        written catch |err| {
            self.poisoned = may_have_appended;
            return err;
        };
        self.wal_committed_bytes = next_bytes;
        self.last_committed_batch = batch_id;
        self.covered_source_sequence = covered_source_sequence;
    }

    /// Publishes either a complete replacement base or a sparse delta. Every
    /// block must already contain the requested generation, shard layout, and
    /// source watermark. The current WAL must be fully represented by the new
    /// generation; concurrent appenders are serialized by the caller.
    pub fn publishGeneration(
        self: *Store,
        generation: u64,
        covered_source_sequence: u64,
        blocks: []const ShardBlock,
        replace_base: bool,
    ) !void {
        if (self.poisoned) return error.VectorBlockStoreRequiresReopen;
        if (blocks.len == 0) return error.EmptyVectorBlockGeneration;
        if (covered_source_sequence != self.covered_source_sequence) return error.InvalidVectorBlockPublicationBoundary;
        const receipts = try self.alloc.alloc(StagedBlock, blocks.len);
        defer self.alloc.free(receipts);
        var previous_shard: ?u32 = null;
        for (blocks, 0..) |block, i| {
            if (previous_shard) |previous| if (block.shard_id <= previous) return error.OutOfOrderVectorBlockShard;
            receipts[i] = try self.stageBlock(generation, covered_source_sequence, block.shard_id, block.bytes);
            previous_shard = block.shard_id;
        }
        try self.publishStagedGeneration(generation, covered_source_sequence, receipts, replace_base);
    }

    fn checkNewGeneration(self: *const Store, generation: u64) !void {
        if (self.manifest) |manifest| {
            if (generation <= manifest.latest_generation) return error.OutOfOrderVectorBlockGeneration;
        }
    }

    /// Makes one immutable block durable without publishing it. Callers can
    /// build, stage, and release one shard at a time, keeping a 3+ GiB corpus
    /// out of process heap during base construction.
    pub fn stageBlock(
        self: *Store,
        generation: u64,
        covered_source_sequence: u64,
        shard_id: u32,
        bytes: []const u8,
    ) !StagedBlock {
        if (self.poisoned) return error.VectorBlockStoreRequiresReopen;
        try self.checkNewGeneration(generation);
        const reader = try vector_block.Reader.init(bytes);
        if (reader.generation != generation or reader.shard_id != shard_id or
            reader.covered_source_sequence != covered_source_sequence)
        {
            return error.InvalidVectorBlockGeneration;
        }
        for (0..reader.count) |i| _ = try reader.entryAt(i);
        const path = try self.blockPathAlloc(generation, shard_id);
        defer self.alloc.free(path);
        if (self.directoryScope()) |owner| {
            var sink = try protected_block.Sink.init(self.alloc, self.storage, path, owner, generation, shard_id, .cold_sequential);
            defer sink.deinit();
            try sink.appendSlice(bytes);
            try sink.finish();
        } else try generation_publication.replaceColdImmutable(self.alloc, self.storage, path, bytes);
        return self.verifyStagedReceipt(.{
            .generation = generation,
            .covered_source_sequence = covered_source_sequence,
            .shard_id = shard_id,
            .shard_count = reader.shard_count,
            .bytes = bytes.len,
            .admission_checksum = reader.admissionChecksum(),
            .encoding = reader.encoding,
            .score_precision = switch (reader.encoding) {
                .artifact_reference => .artifact_reference,
                .float32 => .authoritative_float32,
                .float16 => if (reader.hasExactResiduals())
                    .authoritative_float32_with_bounded_float16
                else
                    .bounded_float16,
            },
        }, std.hash.XxHash64.hash(0, bytes), .none);
    }

    // Verify the file that CURRENT would name before releasing its WAL or
    // predecessor. A fresh mapping avoids validating a cached previous inode
    // when an unpublished generation number is reused after a failed attempt.
    fn verifyStagedReceipt(self: *const Store, receipt: StagedBlock, expected_hash: u64, cancellation: CancellationToken) !StagedBlock {
        const path = try self.blockPathAlloc(receipt.generation, receipt.shard_id);
        defer self.alloc.free(path);
        errdefer self.storage.deleteFileAbsolute(path) catch {};
        try cancellation.check();
        const encrypted = if (self.directoryScope()) |owner|
            try protected_block.Block.openFresh(self.alloc, self.storage, path, owner, receipt.generation, receipt.shard_id, receipt.bytes)
        else
            null;
        defer if (encrypted) |block| block.destroy(self.alloc);
        if (encrypted == null and try self.storage.fileSize(path) != receipt.bytes) return error.VectorBlockDescriptorMismatch;
        var mapped = if (encrypted != null) null else self.storage.mapFreshImmutableArtifact(self.alloc, path, .preserve_cached) catch |err| switch (err) {
            error.MappedArtifactUnsupported, error.MappedArtifactUnavailable => null,
            else => return err,
        };
        defer if (mapped) |*artifact| artifact.deinit();
        if (mapped) |artifact| if (artifact.bytes.len != receipt.bytes) return error.VectorBlockDescriptorMismatch;
        const window = 256 * 1024;
        const size: usize = @intCast(receipt.bytes);
        const scratch = if (mapped == null) try self.alloc.alloc(u8, @min(size, window)) else null;
        defer if (scratch) |buf| {
            if (encrypted != null) std.crypto.secureZero(u8, buf);
            self.alloc.free(buf);
        };
        var hash = std.hash.XxHash64.init(0);
        var offset: usize = 0;
        while (offset < size) {
            try cancellation.check();
            const len = @min(size - offset, window);
            const bytes = if (mapped) |artifact| artifact.bytes[offset..][0..len] else blk: {
                const buf = scratch.?[0..len];
                if (encrypted) |block| try block.pages.readInto(offset, buf) else try self.storage.readFileRangeInto(self.alloc, path, offset, buf);
                break :blk buf;
            };
            hash.update(bytes);
            // The fresh mapping has no readers. Keep verification from
            // accumulating resident pages across a large shard on Linux.
            if (comptime builtin.os.tag == .linux) {
                if (mapped != null and offset + len < size) {
                    std.posix.madvise(@alignCast(bytes.ptr), len, std.posix.MADV.DONTNEED) catch {};
                }
            }
            offset += len;
        }
        if (hash.final() != expected_hash) {
            std.log.warn("staged vector readback mismatch generation={d} shard={d}", .{ receipt.generation, receipt.shard_id });
            return error.VectorBlockDescriptorMismatch;
        }
        return receipt;
    }

    /// Removes an unpublished build reservation. Staged block names are never
    /// referenced by CURRENT until publication, so cleanup is safe even while
    /// readers retain the preceding generation.
    pub fn discardStagedBlocks(self: *const Store, staged: []const StagedBlock) void {
        discardStagedBlocksAt(self.alloc, self.storage, self.root_dir, staged);
    }

    pub const StreamingBlock = struct {
        store: *const Store,
        sink: protected_block.Sink,
        writer: vector_block.StreamingWriter,

        pub fn deinit(self: *StreamingBlock) void {
            self.sink.deinit();
            self.writer.deinit();
        }
        pub fn flushIfNeeded(self: *StreamingBlock) !void {
            try self.writer.flushIfNeeded(&self.sink);
        }
        pub fn finish(self: *StreamingBlock) !StagedBlock {
            return self.finishWithCancellation(.none);
        }
        fn finishWithCancellation(self: *StreamingBlock, cancellation: CancellationToken) !StagedBlock {
            try cancellation.check();
            return (try self.seal()).verify(self.store, cancellation);
        }

        pub fn seal(self: *StreamingBlock) !SealedBlock {
            return self.sealForGeneration(null);
        }

        fn sealForGeneration(self: *StreamingBlock, pending_parent: ?*bool) !SealedBlock {
            const sealed = try self.encodeReceipt();
            if (pending_parent) |pending| {
                if (try self.sink.finishBeforeParentSync()) pending.* = true;
            } else try self.sink.finish();
            return sealed;
        }

        fn encodeReceipt(self: *StreamingBlock) !SealedBlock {
            const result = try self.writer.finish(&self.sink);
            const page = &self.writer.page;
            return .{
                .receipt = .{
                    .generation = page.generation,
                    .covered_source_sequence = page.covered_source_sequence,
                    .shard_id = page.shard_id,
                    .shard_count = page.shard_count,
                    .bytes = result.bytes,
                    .admission_checksum = result.admission_checksum,
                    .encoding = page.encoding,
                    .score_precision = if (page.encoding == .artifact_reference) .artifact_reference else if (page.encoding == .float32) .authoritative_float32 else if (result.exact_residuals) .authoritative_float32_with_bounded_float16 else .bounded_float16,
                },
                .expected_hash = self.writer.file_hash.final(),
            };
        }
    };

    pub fn beginStreamingBlock(self: *Store, generation: u64, sequence: u64, shard: u32, shards: u32, encoding: Encoding) !StreamingBlock {
        return self.beginStreamingBlockWithCacheIntent(generation, sequence, shard, shards, encoding, .cold_sequential);
    }

    fn beginStreamingBlockWithCacheIntent(
        self: *Store,
        generation: u64,
        sequence: u64,
        shard: u32,
        shards: u32,
        encoding: Encoding,
        cache_intent: lsm_backend.storage_io.AtomicWriteCacheIntent,
    ) !StreamingBlock {
        if (self.poisoned) return error.VectorBlockStoreRequiresReopen;
        try self.checkNewGeneration(generation);
        const path = try self.blockPathAlloc(generation, shard);
        defer self.alloc.free(path);
        var sink = try protected_block.Sink.init(self.alloc, self.storage, path, self.directoryScope(), generation, shard, if (warmVectorWritePolicy("all")) .normal else cache_intent);
        errdefer sink.deinit();
        var writer = try vector_block.StreamingWriter.init(self.alloc, &sink, generation, shard, shards, sequence, encoding);
        writer.cluster_projections = @import("dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_PROJECTION_CLUSTERING");
        writer.align_exact_arena = @import("dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_ALIGN_EXACT_ARENA");
        return .{ .store = self, .sink = sink, .writer = writer };
    }

    pub fn publishStagedGeneration(
        self: *Store,
        generation: u64,
        covered_source_sequence: u64,
        staged: []const StagedBlock,
        replace_base: bool,
    ) !void {
        return try self.publishStagedGenerationMode(
            generation,
            covered_source_sequence,
            staged,
            if (replace_base) .replace_base else .append_delta,
            null,
            null,
            false,
            null,
        );
    }

    fn publishStagedBaseWithCoverage(
        self: *Store,
        generation: u64,
        covered_source_sequence: u64,
        staged: []const StagedBlock,
        coverages: []const vector_manifest.Coverage,
    ) !void {
        return try self.publishStagedGenerationMode(
            generation,
            covered_source_sequence,
            staged,
            .replace_base,
            coverages,
            null,
            false,
            null,
        );
    }

    /// Replaces the immutable base built at `covered_source_sequence` while
    /// carrying every batch committed after `flattened` into the new WAL.
    /// The boundary is a byte offset after a complete commit frame, so batches
    /// sharing a source sequence are never filtered or lost.
    pub fn publishStagedBasePreservingWalTail(
        self: *Store,
        generation: u64,
        covered_source_sequence: u64,
        staged: []const StagedBlock,
        coverages: []const vector_manifest.Coverage,
        flattened: WalPrefixBoundary,
    ) !void {
        return try self.publishStagedGenerationMode(
            generation,
            covered_source_sequence,
            staged,
            .replace_base,
            coverages,
            flattened,
            false,
            null,
        );
    }

    /// Publishes an owned staged snapshot and transfers its durable blocks to
    /// CURRENT. Before the CURRENT commit point, errors leave cleanup armed;
    /// after an ambiguous commit result the poisoned Store disarms cleanup so
    /// recovery can safely determine which generation won.
    pub fn publishStagedBaseBuild(
        self: *Store,
        build: *StagedBaseBuild,
        wal_disposition: BaseWalDisposition,
    ) !void {
        const poisoned_before = self.poisoned;
        const flattened_wal: ?WalPrefixBoundary = switch (wal_disposition) {
            .no_tail, .reset_source_epoch => null,
            .flatten_prefix => |boundary| boundary,
        };
        self.publishStagedGenerationMode(
            build.generation,
            build.covered_source_sequence,
            build.staged,
            .replace_base,
            build.coverages,
            flattened_wal,
            wal_disposition == .reset_source_epoch,
            if (build.staged.len == 0) .{
                .shard_count = build.logical_shard_count,
                .encoding = build.encoding,
            } else null,
        ) catch |err| {
            if (!poisoned_before and self.poisoned) build.disarmCleanup();
            return err;
        };
        build.disarmCleanup();
    }

    const PublicationMode = union(enum) {
        replace_base,
        append_delta,
        replace_deltas,
        replace_selected: []const vector_manifest.Segment,

        fn identity(segment: vector_manifest.Segment) u128 {
            return (@as(u128, segment.generation) << 32) | segment.shard_id;
        }

        fn retains(self: @This(), segment: vector_manifest.Segment, base: u64, removed: *const std.AutoHashMapUnmanaged(u128, void)) bool {
            return switch (self) {
                .replace_base => false,
                .append_delta => true,
                .replace_deltas => segment.generation == base,
                .replace_selected => !removed.contains(identity(segment)),
            };
        }
    };

    pub fn publishSelectedSourceSegments(self: *Store, generation: u64, staged: []const StagedBlock, selected: []const vector_manifest.Segment, boundary: WalPrefixBoundary) !void {
        const manifest = self.manifest orelse return error.MissingVectorBlockManifest;
        // Partial physical-base replacement would violate base completeness.
        for (selected) |segment| if (segment.generation == manifest.base_generation) return error.InvalidVectorBlockPublicationBoundary;
        return self.publishStagedGenerationMode(generation, boundary.covered_source_sequence, staged, .{ .replace_selected = selected }, null, boundary, false, null);
    }

    /// Prepare source GC's durable authority and its next reader view before
    /// publication. The caller owns staged-file cleanup until commit starts.
    pub fn prepareSourceCollection(self: *Store, generation: u64, staged: []const StagedBlock, selected: ?[]const vector_manifest.Segment, boundary: WalPrefixBoundary) !PreparedPublication {
        if (selected) |segments| {
            const manifest = self.manifest orelse return error.MissingVectorBlockManifest;
            for (segments) |segment| if (segment.generation == manifest.base_generation) return error.InvalidVectorBlockPublicationBoundary;
        }
        return self.prepareStagedGenerationMode(generation, boundary.covered_source_sequence, staged, if (selected) |segments| .{ .replace_selected = segments } else .replace_base, if (selected == null) &.{} else null, boundary, false, null);
    }

    pub const WalReuse = union(enum) { all, after_batch: u64 };

    pub const PreparedPublication = struct {
        next: Store,
        encoded: []u8,
        current_path: []u8,
        obsolete_paths: std.ArrayListUnmanaged([]u8),
        boundary: WalPrefixBoundary,
        previous_generation: u64,
        wal_reuse: ?WalReuse = null,
        committed: bool = false,

        pub fn deinit(self: *PreparedPublication) void {
            const alloc = self.next.alloc;
            for (self.obsolete_paths.items) |path| alloc.free(path);
            self.obsolete_paths.deinit(alloc);
            alloc.free(self.encoded);
            alloc.free(self.current_path);
            self.next.deinit();
        }
        pub fn openReaders(self: *const PreparedPublication, alloc: Allocator, previous: ?*const Opened) !Opened {
            return self.openReadersValidated(alloc, previous, &.{});
        }
        /// Validated immutable output leases may be prepared while source
        /// writes continue. Only the latest WAL view is bound at publication.
        pub fn openReadersValidated(self: *const PreparedPublication, alloc: Allocator, previous: ?*const Opened, validated: []const ValidatedBlock) !Opened {
            if (self.committed) return error.VectorBlockPublicationAlreadyCommitted;
            // openInternalWithState checks the owner once for the immutable
            // blocks and WAL. Reuse also requires the same committed prefix.
            const reuse_after = if (previous) |old|
                if (old.wal_tree_initialized and std.meta.eql(old.store.walPrefixBoundary(), self.boundary)) self.wal_reuse else null
            else
                null;
            return openInternalWithState(alloc, self.next.storage, self.next.root_dir, true, previous, &self.next, reuse_after, false, validated, self.next.protection(), false, .none);
        }
        /// Only immutable names known obsolete at preparation time are
        /// reclaimed here. A directory sweep would race another staged build.
        pub fn reclaimObsolete(self: *const PreparedPublication) void {
            if (!self.committed) return;
            for (self.obsolete_paths.items) |path| self.next.storage.deleteFileAbsolute(path) catch {};
        }
    };

    pub fn prepareStagedBaseBuild(self: *Store, build: *const StagedBaseBuild, disposition: BaseWalDisposition) !PreparedPublication {
        return self.prepareStagedGenerationMode(
            build.generation,
            build.covered_source_sequence,
            build.staged,
            .replace_base,
            build.coverages,
            switch (disposition) {
                .flatten_prefix => |prefix| prefix,
                else => null,
            },
            disposition == .reset_source_epoch,
            if (build.staged.len == 0) .{ .shard_count = build.logical_shard_count, .encoding = build.encoding } else null,
        );
    }

    pub fn prepareStagedWalCheckpoint(self: *Store, checkpoint: *const StagedWalCheckpoint) !PreparedPublication {
        const build = &checkpoint.build;
        if (self.manifest == null or self.manifest.?.latest_generation != checkpoint.previous_generation)
            return error.InvalidVectorBlockPublicationBoundary;
        return self.prepareStagedGenerationMode(
            build.generation,
            build.covered_source_sequence,
            build.staged,
            if (checkpoint.selected) |selected| .{ .replace_selected = selected } else if (checkpoint.compact_existing) .replace_deltas else .append_delta,
            null,
            checkpoint.boundary,
            false,
            null,
        );
    }

    /// No WAL scan, reader construction, or cleanup occurs at the durable
    /// commit boundary. The caller validates its live generation and writer
    /// token under publication exclusion before entering this method.
    pub fn commitPrepared(self: *Store, prepared: *PreparedPublication) !void {
        if (prepared.committed) return error.VectorBlockPublicationAlreadyCommitted;
        if (self.poisoned) return error.VectorBlockStoreRequiresReopen;
        if (!std.meta.eql(self.walPrefixBoundary(), prepared.boundary) or
            (if (self.manifest) |manifest| manifest.latest_generation else 0) != prepared.previous_generation)
            return error.InvalidVectorBlockPublicationBoundary;
        generation_publication.publishControlFile(self.alloc, self.storage, prepared.current_path, prepared.encoded) catch |err| {
            self.poisoned = err == error.GenerationPublicationDurabilityUncertain;
            return err;
        };
        std.mem.swap(Store, self, &prepared.next);
        prepared.committed = true;
    }

    /// Replaces every existing sparse delta with one merged delta while
    /// retaining the immutable base. Old mmap leases remain valid after their
    /// unlinked files leave CURRENT, so active queries keep generation
    /// isolation without forcing a corpus-sized base rewrite.
    fn publishCompactedDeltaGeneration(
        self: *Store,
        generation: u64,
        covered_source_sequence: u64,
        staged: []const StagedBlock,
    ) !void {
        return try self.publishStagedGenerationMode(
            generation,
            covered_source_sequence,
            staged,
            .replace_deltas,
            null,
            null,
            false,
            null,
        );
    }

    fn publishStagedGenerationMode(
        self: *Store,
        generation: u64,
        covered_source_sequence: u64,
        staged: []const StagedBlock,
        mode: PublicationMode,
        replacement_coverages: ?[]const vector_manifest.Coverage,
        flattened_wal: ?WalPrefixBoundary,
        reset_source_epoch: bool,
        empty_base_layout: ?EmptyBaseLayout,
    ) !void {
        var prepared = try self.prepareStagedGenerationMode(generation, covered_source_sequence, staged, mode, replacement_coverages, flattened_wal, reset_source_epoch, empty_base_layout);
        defer prepared.deinit();
        try self.commitPrepared(&prepared);
        prepared.reclaimObsolete();
        self.reclaimUnreferencedFilesBestEffort();
    }

    fn prepareStagedGenerationMode(
        self: *Store,
        generation: u64,
        covered_source_sequence: u64,
        staged: []const StagedBlock,
        mode: PublicationMode,
        replacement_coverages: ?[]const vector_manifest.Coverage,
        flattened_wal: ?WalPrefixBoundary,
        reset_source_epoch: bool,
        empty_base_layout: ?EmptyBaseLayout,
    ) !PreparedPublication {
        if (self.poisoned) return error.VectorBlockStoreRequiresReopen;
        if (staged.len == 0 and empty_base_layout == null) return error.EmptyVectorBlockGeneration;
        // A complete authoritative snapshot can replace an older base at a
        // newer source watermark when there is no WAL tail to merge. Once the
        // WAL contains mutations, publication must stay at its exact covered
        // boundary or it could silently drop a committed update.
        const replace_base = mode == .replace_base;
        if (empty_base_layout != null and !replace_base) return error.InvalidVectorBlockGeneration;
        if (reset_source_epoch and (!replace_base or flattened_wal != null))
            return error.InvalidVectorBlockPublicationBoundary;
        // A staged delta also captures an exact committed WAL prefix. Later
        // batches remain in the retained tail; only complete base replacement
        // may change the physical shard layout.
        const authoritative_replacement = flattened_wal != null or
            ((replace_base or mode == .replace_selected) and (!self.wal_has_mutations or reset_source_epoch));
        if (!authoritative_replacement and covered_source_sequence != self.covered_source_sequence) return error.InvalidVectorBlockPublicationBoundary;
        if (flattened_wal) |boundary| {
            if (!boundary.stillPresent(self) or
                boundary.covered_source_sequence > covered_source_sequence or
                boundary.committed_bytes > self.wal_committed_bytes or
                (covered_source_sequence > self.covered_source_sequence and
                    boundary.committed_bytes != self.wal_committed_bytes))
            {
                return error.InvalidVectorBlockPublicationBoundary;
            }
        }
        const shard_count = if (staged.len != 0) staged[0].shard_count else empty_base_layout.?.shard_count;
        if (shard_count == 0 or shard_count > vector_manifest.max_shards or !std.math.isPowerOfTwo(shard_count))
            return error.InvalidVectorBlockGeneration;
        const staged_precision: vector_manifest.ScorePrecision = if (staged.len != 0)
            staged[0].score_precision
        else
            scorePrecisionForEncoding(empty_base_layout.?.encoding);
        if (replace_base and staged.len != 0 and staged.len != shard_count) return error.IncompleteVectorBlockBase;
        if (!replace_base and self.manifest == null) return error.MissingVectorBlockManifest;
        try self.checkNewGeneration(generation);
        if (self.manifest) |manifest| {
            // A complete snapshot with no committed WAL tail represents every
            // key at one pinned source boundary, so it may also replace the
            // physical shard layout atomically. Deltas and WAL-backed
            // generations must preserve shard identity or lookups could route
            // around an older committed record.
            if (manifest.shard_count != shard_count and (!authoritative_replacement or !replace_base)) return error.InvalidVectorBlockGeneration;
        }
        var previous_shard: ?u32 = null;
        for (staged, 0..) |receipt, i| {
            if (receipt.generation != generation or receipt.covered_source_sequence != covered_source_sequence or
                receipt.shard_count != shard_count or receipt.shard_id >= shard_count or
                receipt.encoding != staged[0].encoding or receipt.score_precision != staged_precision)
            {
                return error.InvalidVectorBlockGeneration;
            }
            if (previous_shard) |previous| if (receipt.shard_id <= previous) return error.OutOfOrderVectorBlockShard;
            if (replace_base and receipt.shard_id != i) return error.IncompleteVectorBlockBase;
            const path = try self.blockPathAlloc(generation, receipt.shard_id);
            defer self.alloc.free(path);
            const wire_len = if (self.directoryScope() != null) try protected_block.physicalSize(receipt.bytes) else receipt.bytes;
            if (try self.storage.fileSize(path) != wire_len) return error.MissingVectorBlock;
            previous_shard = receipt.shard_id;
        }

        var removed: std.AutoHashMapUnmanaged(u128, void) = .empty;
        defer removed.deinit(self.alloc);
        if (mode == .replace_selected) {
            for (mode.replace_selected) |segment| try removed.put(self.alloc, PublicationMode.identity(segment), {});
        }
        var retained_count: usize = 0;
        const old_base = if (self.manifest) |manifest| manifest.base_generation else 0;
        for (self.manifest_segments) |segment| {
            if (mode.retains(segment, old_base, &removed)) retained_count += 1;
        }
        const next_count = retained_count + staged.len;
        const next_segments = try self.alloc.alloc(vector_manifest.Segment, next_count);
        errdefer self.alloc.free(next_segments);
        var retained_pos: usize = 0;
        for (self.manifest_segments) |segment| {
            if (!mode.retains(segment, old_base, &removed)) continue;
            next_segments[retained_pos] = segment;
            retained_pos += 1;
        }
        for (staged, next_segments[retained_count..]) |receipt, *descriptor| descriptor.* = stagedDescriptor(receipt);
        const coverage_source = if (replace_base)
            replacement_coverages orelse &.{}
        else
            self.manifest_coverages;
        const next_coverages = try self.alloc.dupe(vector_manifest.Coverage, coverage_source);
        errdefer self.alloc.free(next_coverages);
        var recovered_wal: ?RecoveredWal = null;
        defer if (recovered_wal) |*wal| wal.deinit();
        var next_wal_bytes: []const u8 = &.{};
        var next_wal_last_batch: ?u64 = null;
        var next_wal_has_mutations = false;
        var next_wal_latest_mutation_sequence: u64 = 0;
        var next_active_min_sequence: ?u64 = null;
        var retained_wals: ?vector_manifest.wal_extents.Set = null;
        var next_covered_source_sequence = covered_source_sequence;
        if (flattened_wal) |boundary| if (self.manifest) |manifest| {
            if (boundary.covered_source_sequence == covered_source_sequence) {
                // A checkpointed source cut has an empty WAL. Every later
                // transaction is already the retained suffix; reading and
                // rewriting it would duplicate the entire resident WAL.
                const suffix = if (boundary.committed_bytes == 0)
                    manifest.sealed_wals
                else
                    manifest.sealed_wals.afterPrefix(boundary.committed_bytes, boundary.covered_source_sequence);
                if (suffix) |tail| {
                    var nonoverlapping = true;
                    for (tail.slice()) |extent| if (extent.min_mutation_sequence) |minimum| {
                        if (minimum <= covered_source_sequence) nonoverlapping = false;
                    };
                    if (self.active_wal_min_mutation_sequence) |minimum|
                        if (minimum <= covered_source_sequence) {
                            nonoverlapping = false;
                        };
                    if (nonoverlapping) retained_wals = tail;
                }
            }
        };
        if (retained_wals) |tail| {
            next_active_min_sequence = self.active_wal_min_mutation_sequence;
            next_wal_has_mutations = next_active_min_sequence != null;
            for (tail.slice()) |extent| next_wal_has_mutations = next_wal_has_mutations or extent.min_mutation_sequence != null;
            if (next_wal_has_mutations) next_wal_latest_mutation_sequence = self.wal_latest_mutation_sequence;
            next_covered_source_sequence = self.covered_source_sequence;
            if (self.wal_committed_bytes > flattened_wal.?.committed_bytes) next_wal_last_batch = self.last_committed_batch;
        } else if (flattened_wal) |boundary| {
            recovered_wal = try self.recoverWal();
            const recovered = &recovered_wal.?;
            if (@as(u64, @intCast(recovered.replay.committed_bytes)) != self.wal_committed_bytes) {
                return error.InvalidVectorBlockPublicationBoundary;
            }
            const prefix_len = std.math.cast(usize, boundary.committed_bytes) orelse return error.InvalidVectorBlockPublicationBoundary;
            var prefix = try vector_wal.Replay.parse(self.alloc, recovered.bytes[0..prefix_len]);
            defer prefix.deinit();
            if (prefix.committed_bytes != prefix_len or
                (prefix_len != 0 and prefix.covered_source_sequence != boundary.covered_source_sequence))
            {
                return error.InvalidVectorBlockPublicationBoundary;
            }
            next_wal_bytes = recovered.bytes[prefix_len..recovered.replay.committed_bytes];
            if (next_wal_bytes.len != 0) {
                var tail = try vector_wal.Replay.parse(self.alloc, next_wal_bytes);
                defer tail.deinit();
                if (tail.committed_bytes != next_wal_bytes.len) return error.InvalidVectorBlockPublicationBoundary;
                for (tail.records.items) |record| {
                    if (record.kind != .coverage and record.source_sequence <= covered_source_sequence)
                        return error.VectorWalOverlapsCheckpoint;
                    if (record.kind == .upsert or record.kind == .reference or record.kind == .tombstone) {
                        next_wal_has_mutations = true;
                        next_wal_latest_mutation_sequence = @max(next_wal_latest_mutation_sequence, record.source_sequence);
                        next_active_min_sequence = @min(next_active_min_sequence orelse record.source_sequence, record.source_sequence);
                    }
                }
                next_wal_last_batch = tail.last_committed_batch;
                next_covered_source_sequence = @max(covered_source_sequence, tail.covered_source_sequence);
            }
        }
        const next_wal_generation = if (retained_wals != null) self.wal_generation else std.math.add(u64, self.wal_generation, 1) catch return error.VectorWalGenerationOverflow;
        const next_wal_committed_bytes: u64 = if (retained_wals != null) self.wal_committed_bytes - flattened_wal.?.committed_bytes else @intCast(next_wal_bytes.len);
        const next_manifest: vector_manifest.Manifest = .{
            .base_generation = if (replace_base) generation else self.manifest.?.base_generation,
            .latest_generation = generation,
            .wal_generation = next_wal_generation,
            .wal_committed_bytes = next_wal_committed_bytes,
            .sealed_wals = retained_wals orelse .{},
            .covered_source_sequence = if (next_segments.len == 0) covered_source_sequence else next_covered_source_sequence,
            .shard_count = shard_count,
            .segments = next_segments,
            .coverages = next_coverages,
            .score_precision = if (replace_base)
                staged_precision
            else if (self.manifest.?.score_precision == staged_precision)
                staged_precision
            else
                .bounded_float16,
        };
        try next_manifest.validate();
        const encoded = try self.encodeManifest(self.alloc, next_manifest);
        errdefer self.alloc.free(encoded);
        const next_wal_path = try self.walPathAlloc(next_wal_generation);
        defer self.alloc.free(next_wal_path);
        // Allocate post-publication cleanup state before the CURRENT commit
        // point so no allocator failure can make a committed generation look
        // retryable to the caller.
        if (retained_wals == null) try self.replaceWal(next_wal_path, next_wal_generation, next_wal_bytes);
        const current_path = try self.currentPathAlloc();
        errdefer self.alloc.free(current_path);
        const owned_root = try self.alloc.dupe(u8, self.root_dir);
        errdefer self.alloc.free(owned_root);
        var obsolete_paths = std.ArrayListUnmanaged([]u8).empty;
        errdefer {
            for (obsolete_paths.items) |path| self.alloc.free(path);
            obsolete_paths.deinit(self.alloc);
        }

        try obsolete_paths.ensureTotalCapacity(self.alloc, self.manifest_segments.len - retained_count + 1 + vector_manifest.wal_extents.max_extents);
        for (self.manifest_segments) |descriptor| {
            if (mode.retains(descriptor, old_base, &removed)) continue;
            obsolete_paths.appendAssumeCapacity(try self.blockPathAlloc(descriptor.generation, descriptor.shard_id));
        }
        if (retained_wals == null) obsolete_paths.appendAssumeCapacity(try self.walPathAlloc(self.wal_generation));
        if (self.manifest) |manifest| for (manifest.sealed_wals.slice()) |extent| {
            var retained = false;
            if (retained_wals) |tail| for (tail.slice()) |live| {
                if (live.generation == extent.generation) retained = true;
            };
            if (!retained) obsolete_paths.appendAssumeCapacity(try self.walPathAlloc(extent.generation));
        };
        // Retire a directory only when its last shard leaves the manifest.
        var last: ?u64 = null;
        if (metadataEnabled()) for (self.manifest_segments) |segment| {
            if (last == segment.generation) continue;
            last = segment.generation;
            if (hasGeneration(next_segments, segment.generation)) continue;
            try obsolete_paths.ensureUnusedCapacity(self.alloc, 1);
            obsolete_paths.appendAssumeCapacity(try metadataPath(self, segment.generation));
        };
        return .{
            .next = .{
                .alloc = self.alloc,
                .storage = self.storage,
                .directory_owner = self.directory_owner,
                .protected_scratch = self.protected_scratch,
                .root_dir = owned_root,
                .manifest = next_manifest,
                .manifest_segments = next_segments,
                .manifest_coverages = next_coverages,
                .wal_generation = next_wal_generation,
                .wal_committed_bytes = next_wal_committed_bytes,
                .wal_has_mutations = next_wal_has_mutations,
                .wal_latest_mutation_sequence = next_wal_latest_mutation_sequence,
                .active_wal_min_mutation_sequence = next_active_min_sequence,
                .last_committed_batch = next_wal_last_batch,
                .covered_source_sequence = next_covered_source_sequence,
                .segment_covered_source_sequence = covered_source_sequence,
            },
            .encoded = encoded,
            .current_path = current_path,
            .obsolete_paths = obsolete_paths,
            .boundary = self.walPrefixBoundary(),
            .previous_generation = if (self.manifest) |manifest| manifest.latest_generation else 0,
            .wal_reuse = if (retained_wals) |tail|
                if (flattened_wal.?.committed_bytes == 0) .all else .{ .after_batch = self.manifest.?.sealed_wals.items[self.manifest.?.sealed_wals.count - tail.count - 1].last_batch }
            else
                null,
        };
    }

    /// Reconciles immutable blocks and WAL generations against CURRENT. This
    /// recovers both pre-publication staged orphans and post-publication unlink
    /// failures. Active native mmap leases remain valid on POSIX; providers
    /// which cannot unlink an open file leave it for the next retry/open.
    /// The caller must own startup/publication exclusion from unpublished
    /// block builders; observational Store.open calls never invoke this.
    pub fn reclaimUnreferencedFiles(self: *const Store) !ReclaimStats {
        return self.reclaimFiles(null);
    }

    /// The exclusive startup owner can also reclaim unpublished temporary files.
    pub fn reclaimStartupFiles(self: *const Store, owner: StartupOwner) !ReclaimStats {
        return self.reclaimFiles(owner);
    }

    fn reclaimFiles(self: *const Store, startup: ?StartupOwner) !ReclaimStats {
        const names = try self.storage.listFileNamesAlloc(self.alloc, self.root_dir);
        defer lsm_backend.Storage.freeFileNames(self.alloc, names);
        var stats: ReclaimStats = .{};
        for (names) |name| {
            // No protected reader can use the optional plaintext mapping
            // cache, even when its generation is still named by CURRENT.
            const disposable = if (startup) |owner|
                isTemporaryArtifactName(name, owner) or (self.requiresAuthenticatedBlockReads() and parseMetadataGeneration(name) != null)
            else
                false;
            if (!disposable and (!isManagedArtifactName(name) or self.artifactNameIsLive(name))) continue;
            stats.observed_debt += 1;
            const path = try std.fs.path.join(self.alloc, &.{ self.root_dir, name });
            defer self.alloc.free(path);
            self.storage.deleteFileAbsolute(path) catch |err| switch (err) {
                error.FileNotFound => {},
                else => |cause| {
                    if (disposable) return cause;
                    stats.remaining_debt += 1;
                    continue;
                },
            };
            stats.removed += 1;
        }
        return stats;
    }

    fn reclaimUnreferencedFilesBestEffort(self: *const Store) void {
        const stats = self.reclaimUnreferencedFiles() catch |err| {
            std.log.warn("vector-block generation cleanup deferred root={s} err={s}", .{ self.root_dir, @errorName(err) });
            return;
        };
        if (stats.remaining_debt != 0)
            std.log.warn("vector-block generation cleanup retained root={s} observed={} removed={} remaining={}", .{
                self.root_dir,
                stats.observed_debt,
                stats.removed,
                stats.remaining_debt,
            });
    }

    fn artifactNameIsLive(self: *const Store, name: []const u8) bool {
        if (parseMetadataGeneration(name)) |generation| {
            return hasGeneration(self.manifest_segments, generation);
        }
        if (parseWalGeneration(name)) |generation| {
            if (generation == self.wal_generation) return true;
            if (self.manifest) |manifest| for (manifest.sealed_wals.slice()) |extent| {
                if (generation == extent.generation) return true;
            };
            return false;
        }
        const identity = parseBlockIdentity(name) orelse return false;
        // Manifest validation and publication both enforce generation/shard order.
        return std.sort.binarySearch(vector_manifest.Segment, self.manifest_segments, identity, BlockIdentity.compare) != null;
    }

    /// Builds a complete shared base from authoritative embedding artifacts
    /// with bounded memory. The source scan spools by hash shard; each shard is
    /// then sorted, encoded, staged, and released before the next is opened.
    pub fn buildBaseFromArtifacts(
        self: *Store,
        doc_store: anytype,
        generation: u64,
        covered_source_sequence: u64,
        options: BaseBuildOptions,
    ) !BaseBuildStats {
        var txn = try doc_store.beginReadTxn();
        defer txn.abort();
        return try self.buildBaseFromArtifactsTxn(
            doc_store,
            &txn,
            generation,
            covered_source_sequence,
            options,
        );
    }

    /// Snapshot-bound variant used by production publication. The manifest's
    /// source watermark must describe the exact primary snapshot scanned into
    /// the base; accepting a separately-opened scan could publish vectors from
    /// a newer source generation under an older HBC lease.
    pub fn buildBaseFromArtifactsTxn(
        self: *Store,
        doc_store: anytype,
        txn: anytype,
        generation: u64,
        covered_source_sequence: u64,
        options: BaseBuildOptions,
    ) !BaseBuildStats {
        var build = try self.stageBaseFromArtifactsTxn(
            doc_store,
            txn,
            generation,
            covered_source_sequence,
            options,
        );
        defer build.deinit();
        try self.publishStagedBaseBuild(&build, .no_tail);
        return build.stats;
    }

    pub fn stageBaseFromArtifactsTxn(
        self: *Store,
        doc_store: anytype,
        txn: anytype,
        generation: u64,
        covered_source_sequence: u64,
        options: BaseBuildOptions,
    ) !StagedBaseBuild {
        if (builtin.target.cpu.arch.endian() != .little) return error.UnsupportedVectorBlockBuildEndian;
        if (options.shard_count == 0 or options.shard_count > vector_manifest.max_shards or
            !std.math.isPowerOfTwo(options.shard_count) or options.spool_buffer_bytes == 0)
        {
            return error.InvalidVectorBlockBuildOptions;
        }
        var previous_scope: ?u64 = null;
        for (options.artifact_scopes) |scope| {
            if (scope.dimensions == 0) return error.InvalidVectorBlockBuildOptions;
            const scope_hash = scope.coverageHash();
            if (previous_scope) |previous| if (scope_hash <= previous) return error.InvalidVectorBlockBuildOptions;
            previous_scope = scope_hash;
        }
        const coverages = try self.alloc.alloc(vector_manifest.Coverage, options.artifact_scopes.len);
        errdefer self.alloc.free(coverages);
        for (coverages, options.artifact_scopes) |*coverage, scope| coverage.* = .{
            .scope_hash = scope.coverageHash(),
            .vector_count = 0,
            .key_hash_xor = 0,
            .key_hash_sum = 0,
        };
        var scope_names = std.AutoHashMapUnmanaged(u64, void).empty;
        defer scope_names.deinit(self.alloc);
        for (options.artifact_scopes) |scope| try scope_names.put(self.alloc, scope.name_hash, {});
        const buffers = try self.alloc.alloc(std.ArrayListUnmanaged(u8), options.shard_count);
        defer self.alloc.free(buffers);
        for (buffers) |*buffer| buffer.* = .empty;
        defer for (buffers) |*buffer| buffer.deinit(self.alloc);

        // Create a spool only when its shard receives a record. This removes
        // the 128-file create+sync tax from empty tables and avoids physical
        // files for untouched shards during sparse builds.
        var build_spools = try BuildSpools.init(self, options.shard_count, null);
        defer build_spools.deinit();

        var stats: BaseBuildStats = .{};
        const ScanContext = struct {
            alloc: Allocator,
            buffers: []std.ArrayListUnmanaged(u8),
            spools: *BuildSpools,
            shard_count: u32,
            flush_bytes: usize,
            encoding: vector_block.Encoding,
            stats: *BaseBuildStats,
            coverages: []vector_manifest.Coverage,
            scope_names: *const std.AutoHashMapUnmanaged(u64, void),

            fn coverageIndex(ctx: *const @This(), scope_hash: u64) ?usize {
                var lo: usize = 0;
                var hi = ctx.coverages.len;
                while (lo < hi) {
                    const mid = lo + (hi - lo) / 2;
                    if (ctx.coverages[mid].scope_hash < scope_hash) lo = mid + 1 else hi = mid;
                }
                if (lo >= ctx.coverages.len or ctx.coverages[lo].scope_hash != scope_hash) return null;
                return lo;
            }

            fn flush(ctx: *@This(), shard: usize) !void {
                try ctx.spools.flush(shard, &ctx.buffers[shard]);
            }

            fn appendVectorRecord(
                ctx: *@This(),
                key: []const u8,
                artifact: []const u8,
                vector: []const f32,
                coverage_index: usize,
            ) !void {
                const ref = if (ctx.encoding == .artifact_reference) try @import("artifact_payload.zig").Reference.decode(artifact) else null;
                const dims = if (ref) |reference| reference.dims else std.math.cast(u32, vector.len) orelse return error.VectorBlockTooLarge;
                const source_vector_bytes = std.math.mul(usize, vector.len, @sizeOf(f32)) catch return error.VectorBlockTooLarge;
                const encoded_bytes = try vector_block.encodedVectorBytesLen(ctx.encoding, dims);
                const residual_max = if (ctx.encoding == .float16)
                    try vector_block.exactResidualMaxBytes(vector.len)
                else
                    0;
                const record_max = std.math.add(usize, 40 + key.len + encoded_bytes, residual_max) catch return error.VectorBlockTooLarge;
                const hash = vector_block.keyHash(key);
                const shard: usize = @intCast(hash & (@as(u64, ctx.shard_count) - 1));
                var record = try ctx.alloc.alloc(u8, record_max);
                defer ctx.alloc.free(record);
                std.mem.writeInt(u64, record[0..8], hash, .big);
                std.mem.writeInt(u32, record[8..12], @intCast(key.len), .big);
                std.mem.writeInt(u32, record[12..16], dims, .big);
                std.mem.writeInt(u64, record[16..24], std.hash.XxHash64.hash(0, artifact), .big);
                @memcpy(record[40..][0..key.len], key);
                const vector_out = record[40 + key.len ..][0..encoded_bytes];
                const encoded: vector_block.EncodedVectorStats = if (ctx.encoding == .artifact_reference) blk: {
                    @memcpy(vector_out, &ref.?.digest);
                    break :blk .{ .scale = 1, .quantization = .{ .error_norm = 0, .decoded_norm_lower_bound = 0 } };
                } else try vector_block.encodeVectorIntoWithStats(ctx.encoding, vector, vector_out);
                std.mem.writeInt(u32, record[24..28], @bitCast(encoded.scale), .little);
                std.mem.writeInt(u32, record[28..32], @bitCast(encoded.quantization.error_norm), .little);
                std.mem.writeInt(u32, record[32..36], @bitCast(encoded.quantization.decoded_norm_lower_bound), .little);
                const residual_len = if (ctx.encoding == .float16)
                    try vector_block.encodeExactResidualInto(
                        vector,
                        vector_out,
                        encoded.scale,
                        record[40 + key.len + encoded_bytes ..],
                    )
                else
                    0;
                std.mem.writeInt(u32, record[36..40], @intCast(residual_len), .little);
                try ctx.buffers[shard].appendSlice(ctx.alloc, record[0 .. 40 + key.len + encoded_bytes + residual_len]);
                ctx.stats.vectors += 1;
                // Preserve source-byte accounting: the primary artifact and
                // WAL remain float32 even when the transient spool and final
                // query projection use a narrower encoding.
                ctx.stats.vector_bytes += source_vector_bytes;
                ctx.stats.artifact_bytes_scanned += artifact.len;
                const coverage = &ctx.coverages[coverage_index];
                coverage.vector_count +|= 1;
                coverage.key_hash_xor ^= hash;
                coverage.key_hash_sum +%= hash;
                if (ctx.buffers[shard].items.len >= ctx.flush_bytes) try ctx.flush(shard);
            }

            fn scan(raw_ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!@import("docstore.zig").DocStore.ScanAction {
                const ctx: *@This() = @ptrCast(@alignCast(raw_ctx orelse return error.InvalidArgument));
                if (!internal_keys.isEmbeddingArtifactKey(key) and !internal_keys.isDerivedEmbeddingArtifactKey(key)) return .@"continue";
                // The vector projection is shared by active dense indexes, not
                // an archive of every historical embedding artifact. Reject
                // inactive scopes before decoding or spooling their payloads;
                // multiple indexes sharing one scope still store it once.
                const name_hash = internal_keys.embeddingArtifactScopeHash(key) orelse return .@"continue";
                if (!ctx.scope_names.contains(name_hash)) return .@"continue";
                const dims = if (ctx.encoding == .artifact_reference)
                    (try @import("artifact_payload.zig").Reference.decode(value)).dims
                else dims: {
                    const header = try artifact_codec.decodeHeader(value);
                    if (header.kind != .dense_embedding) return .@"continue";
                    break :dims try artifact_codec.decodeDenseEmbeddingDims(value);
                };
                if (dims == 0) return error.InvalidVectorDimensions;
                const scope: ArtifactScope = .{ .name_hash = name_hash, .dimensions = dims };
                const coverage_index = ctx.coverageIndex(scope.coverageHash()) orelse return .@"continue";
                if (ctx.encoding == .artifact_reference) {
                    try ctx.appendVectorRecord(key, value, &.{}, coverage_index);
                    return .@"continue";
                }
                if (try artifact_codec.denseEmbeddingVectorView(value)) |vector| {
                    try ctx.appendVectorRecord(key, value, vector, coverage_index);
                } else {
                    const scratch = try ctx.alloc.alloc(f32, dims);
                    defer ctx.alloc.free(scratch);
                    const vector = try artifact_codec.decodeDenseEmbeddingInto(value, scratch);
                    try ctx.appendVectorRecord(key, value, vector, coverage_index);
                }
                return .@"continue";
            }
        };
        var scan_context: ScanContext = .{
            .alloc = self.alloc,
            .buffers = buffers,
            .spools = &build_spools,
            .shard_count = options.shard_count,
            .flush_bytes = options.spool_buffer_bytes,
            .encoding = options.encoding,
            .stats = &stats,
            .coverages = coverages,
            .scope_names = &scope_names,
        };
        // A split changes ownership without deleting predecessor payloads
        // or advancing replay. Certify only members of this snapshot's range.
        const ranges = @import("db/range_state.zig");
        const owner = try ranges.loadRangeTxn(self.alloc, txn);
        defer ranges.freeRange(self.alloc, owner);
        var members = try ranges.vectorMemberRange(self.alloc, owner);
        defer members.deinit(self.alloc);
        try doc_store.scanReadTxnWithContext(txn, members.start, members.end, .{ .physical_payloads = options.encoding == .artifact_reference }, &scan_context, ScanContext.scan);
        for (0..options.shard_count) |shard| {
            try scan_context.flush(shard);
            try build_spools.sync(shard);
            // ArrayList.clearRetainingCapacity deliberately made the scan
            // fast, but retaining every shard buffer through the build would
            // add shard_count * spool_buffer_bytes to peak anonymous memory.
            buffers[shard].deinit(self.alloc);
            buffers[shard] = .empty;
        }

        // Empty authority is a real V4 manifest with the final logical shard
        // topology and no physical data files. The first WAL checkpoint can
        // therefore publish sparse blocks directly in their serving shards;
        // it never creates a corpus-sized one-shard bootstrap generation.
        const physical_shard_count: u32 = if (stats.vectors == 0) 0 else options.shard_count;
        const staged = try self.alloc.alloc(StagedBlock, physical_shard_count);
        errdefer self.alloc.free(staged);
        var staged_count: usize = 0;
        errdefer self.discardStagedBlocks(staged[0..staged_count]);
        for (0..physical_shard_count) |shard| {
            const spool = try build_spools.read(shard);
            defer build_spools.free(spool);
            var entries = try parseSpoolEntries(self.alloc, spool, options.encoding);
            defer entries.deinit(self.alloc);
            std.mem.sortUnstable(SpoolEntry, entries.items, {}, SpoolEntry.lessThan);
            var output = try self.beginStreamingBlock(
                generation,
                covered_source_sequence,
                @intCast(shard),
                physical_shard_count,
                options.encoding,
            );
            defer output.deinit();
            const writer = &output.writer.page;
            for (entries.items) |entry| {
                if (entry.exact_residual) |residual| {
                    try writer.appendEncodedVectorWithStatsAndResidual(
                        entry.key,
                        covered_source_sequence,
                        entry.revision,
                        entry.dims,
                        entry.vector_bytes,
                        entry.scale,
                        entry.quantization,
                        residual,
                    );
                } else {
                    try writer.appendEncodedVectorWithStats(
                        entry.key,
                        covered_source_sequence,
                        entry.revision,
                        entry.dims,
                        entry.vector_bytes,
                        entry.scale,
                        entry.quantization,
                    );
                }
                try output.flushIfNeeded();
            }
            staged[shard] = try output.finish();
            stats.block_bytes += staged[shard].bytes;
            staged_count += 1;
        }
        const build_root = try self.alloc.dupe(u8, self.root_dir);
        errdefer self.alloc.free(build_root);
        return .{
            .alloc = self.alloc,
            .storage = self.storage,
            .root_dir = build_root,
            .generation = generation,
            .covered_source_sequence = covered_source_sequence,
            .logical_shard_count = options.shard_count,
            .encoding = options.encoding,
            .staged = staged,
            .coverages = coverages,
            .stats = stats,
        };
    }

    fn currentPathAlloc(self: *const Store) ![]u8 {
        return try std.fs.path.join(self.alloc, &.{ self.root_dir, current_name });
    }

    pub fn encodeManifest(self: *const Store, alloc: Allocator, manifest: vector_manifest.Manifest) ![]u8 {
        const raw = try manifest.encodeAlloc(alloc);
        const scope = self.directoryScope() orelse return raw;
        defer alloc.free(raw);
        return protected_wal.sealManifest(alloc, scope, raw);
    }

    pub fn activeWalWireBytes(self: *const Store, path: []const u8, logical: u64) !u64 {
        return self.walWireBytes(path, self.wal_generation, logical, false);
    }

    pub fn walWireBytes(self: *const Store, path: []const u8, generation: u64, logical: u64, sealed: bool) !u64 {
        const scope = self.directoryScope() orelse return logical;
        const n = std.math.cast(usize, logical) orelse return error.VectorWalTooLarge;
        const receipt = try protected_wal.read(self.alloc, scope, path, generation, if (sealed) .{ .exact = n } else .{ .prefix = n }, false);
        defer self.alloc.free(receipt.bytes);
        return receipt.wire_bytes;
    }

    fn replaceWal(self: *const Store, path: []const u8, generation: u64, bytes: []const u8) !void {
        if (self.directory_owner) |*scope| return protected_wal.replace(self.alloc, self.storage, path, scope, generation, bytes);
        return atomicReplace(self.alloc, self.storage, path, bytes);
    }

    fn walPathAlloc(self: *const Store, generation: u64) ![]u8 {
        return try checkpointWalPathAlloc(self.alloc, self.root_dir, generation);
    }

    fn blockPathAlloc(self: *const Store, generation: u64, shard_id: u32) ![]u8 {
        return try checkpointBlockPathAlloc(self.alloc, self.root_dir, generation, shard_id);
    }

    fn freeWalBytes(self: *const Store, bytes: []u8) void {
        if (self.directory_owner != null) std.crypto.secureZero(u8, bytes);
        self.alloc.free(bytes);
    }

    fn recoverWal(self: *const Store) !RecoveredWal {
        var recovered = try self.readWal(false);
        errdefer recovered.deinit();
        if (recovered.replay.committed_bytes != recovered.bytes.len) return error.InvalidVectorBlockPublicationBoundary;
        return recovered;
    }

    /// Recovery assembles immutable committed extents plus the active file.
    /// Only startup reads beyond CURRENT's committed byte count; checkpoint
    /// preparation reads the exact captured prefix. Sealed files must match
    /// their transaction receipts, including coverage-only commits.
    fn readWal(self: *const Store, recover_active: bool) !RecoveredWal {
        const extents = if (self.manifest) |manifest| manifest.sealed_wals else vector_manifest.wal_extents.Set{};
        const sealed_bytes = try extents.bytes();
        if (sealed_bytes > self.wal_committed_bytes or self.wal_committed_bytes > max_wal_bytes) return error.VectorWalTooLarge;
        const active_path = try self.walPathAlloc(self.wal_generation);
        defer self.alloc.free(active_path);
        const active = if (self.directory_owner) |*scope| blk: {
            const mode: protected_wal.ReadMode = if (recover_active) .{ .recover = max_wal_bytes - @as(usize, @intCast(sealed_bytes)) } else .{ .prefix = @intCast(self.wal_committed_bytes - sealed_bytes) };
            const result = protected_wal.readSource(self.alloc, scope, self.storage, active_path, self.wal_generation, mode) catch |err| switch (err) {
                error.FileNotFound => if (self.wal_committed_bytes == sealed_bytes) break :blk try self.alloc.alloc(u8, 0) else return err,
                else => return err,
            };
            break :blk result.bytes;
        } else if (recover_active)
            self.storage.readFileAlloc(self.alloc, active_path, max_wal_bytes - @as(usize, @intCast(sealed_bytes)) + 1) catch |err| switch (err) {
                error.FileNotFound => if (self.wal_committed_bytes == sealed_bytes) try self.alloc.alloc(u8, 0) else return error.MissingVectorWal,
                else => return err,
            }
        else
            try self.storage.readFileRangeAlloc(self.alloc, active_path, 0, @intCast(self.wal_committed_bytes - sealed_bytes));
        if (extents.count == 0) {
            errdefer self.freeWalBytes(active);
            return .{ .alloc = self.alloc, .bytes = active, .replay = try vector_wal.Replay.parse(self.alloc, active), .protected = self.directory_owner != null };
        }
        defer self.freeWalBytes(active);
        const bytes = try self.alloc.alloc(u8, try std.math.add(usize, @intCast(sealed_bytes), active.len));
        errdefer self.freeWalBytes(bytes);
        var replay: vector_wal.Replay = .{ .alloc = self.alloc };
        errdefer replay.deinit();
        var pos: usize = 0;
        for (extents.slice()) |extent| {
            const path = try self.walPathAlloc(extent.generation);
            defer self.alloc.free(path);
            const chunk = bytes[pos..][0..@intCast(extent.committed_bytes)];
            if (self.directory_owner) |*scope| {
                const plain = (try protected_wal.readSource(self.alloc, scope, self.storage, path, extent.generation, .{ .exact = chunk.len })).bytes;
                defer self.freeWalBytes(plain);
                @memcpy(chunk, plain);
            } else {
                if (try self.storage.fileSize(path) != extent.committed_bytes) return error.InvalidVectorWalExtent;
                try self.storage.readFileRangeInto(self.alloc, path, 0, chunk);
            }
            const first_record = replay.records.items.len;
            try replay.appendExtent(chunk);
            if (replay.committed_bytes != pos + chunk.len or
                replay.covered_source_sequence != extent.covered_source_sequence or
                replay.last_committed_batch != extent.last_batch) return error.InvalidVectorWalExtent;
            var min_sequence: ?u64 = null;
            for (replay.records.items[first_record..]) |record| if (record.kind == .upsert or record.kind == .reference or record.kind == .tombstone) {
                min_sequence = @min(min_sequence orelse record.source_sequence, record.source_sequence);
            };
            if (min_sequence != extent.min_mutation_sequence) return error.InvalidVectorWalExtent;
            pos += chunk.len;
        }
        @memcpy(bytes[pos..], active);
        try replay.appendExtent(bytes[pos..]);
        return .{ .alloc = self.alloc, .bytes = bytes, .replay = replay, .protected = self.directory_owner != null };
    }
};

/// Generation-local handle for a vector whose key/revision lookup has already
/// been validated. Immutable block handles retain physical offsets; WAL
/// handles borrow the exact float32 record owned by the same Opened lease.
pub const member_bindings = @import("vector_member_bindings.zig");

pub const LocatedValue = union(enum) {
    wal: vector_block.Value,
    block: struct {
        owner: ?*const Opened = null,
        reader_index: usize,
        reader_generation: u64,
        reader_shard_id: u32,
        location: vector_block.ValueLocation,
    },

    pub fn projectionBytes(self: LocatedValue) usize {
        return switch (self) {
            .wal => 0,
            .block => |value| value.location.vector_len,
        };
    }

    pub fn residualBytes(self: LocatedValue) usize {
        return switch (self) {
            .wal => 0,
            .block => |value| value.location.residual_len,
        };
    }

    pub fn exactScratchBytes(self: LocatedValue) !usize {
        return switch (self) {
            .wal => 0,
            .block => |value| value.location.scratchBytes(),
        };
    }
};

/// One operation owns this buffer. Views expire on the next read or when
/// the leased generation closes. Contiguous readers borrow their payload.
pub const ExactReadBuffer = struct {
    data: std.ArrayList(u8) = .empty,

    fn clear(self: *ExactReadBuffer) void {
        // Reset first because ArrayList marks the old items undefined.
        self.data.clearRetainingCapacity();
        std.crypto.secureZero(u8, self.data.allocatedSlice());
    }

    pub fn deinit(self: *ExactReadBuffer, alloc: Allocator) void {
        self.clear();
        self.data.deinit(alloc);
    }

    pub fn getDigest(self: *ExactReadBuffer, opened: *const Opened, alloc: Allocator, digest: *const [32]u8) !vector_block.Lookup {
        return self.get(opened, alloc, digest, vector_block.keyHash(digest), std.math.maxInt(u64), 1);
    }

    pub fn get(self: *ExactReadBuffer, opened: *const Opened, alloc: Allocator, key: []const u8, hash: u64, sequence: u64, expected_revision: ?u64) !vector_block.Lookup {
        // A reference map and its payload store can have different owners.
        // Resolve through both generations before choosing how to read.
        const found = try opened.locateHashed(key, hash, sequence, expected_revision);
        return switch (found) {
            .missing => .missing,
            .tombstone => |value| .{ .tombstone = value },
            .vector => |located| .{ .vector = try self.view(opened, alloc, located) },
        };
    }

    pub fn view(self: *ExactReadBuffer, opened: *const Opened, alloc: Allocator, located: LocatedValue) !vector_block.Value {
        return opened.viewExact(located) catch |err| switch (err) {
            error.VectorPayloadRequiresScratch => blk: {
                const needed = try located.exactScratchBytes();
                if (needed > self.data.capacity) self.clear();
                try self.data.resize(alloc, needed);
                // An earlier page may already have decrypted successfully.
                errdefer self.clear();
                break :blk try opened.readExactInto(located, self.data.items);
            },
            else => return err,
        };
    }
};

/// Temporary locator plane for the read-only frozen DB benchmark.
pub const FrozenPayloadAliases = struct {
    const planes = @import("benchmark_payload_aliases.zig");
    const File = struct { generation: u64, shard: u32 };

    root: []const u8,
    aliases: planes.Aliases,
    identities: std.AutoHashMapUnmanaged(File, u32),
    enabled: bool,
    redirects: std.atomic.Value(u64) = .init(0),

    pub fn build(alloc: Allocator, root: []const u8, enabled: bool) !FrozenPayloadAliases {
        var disk = try lsm_backend.NativeStorage.init(alloc, .threaded);
        defer disk.deinit();
        var opened = try Store.openReadOnlyWithBlocks(alloc, disk.storage(), root);
        defer opened.deinit();
        var builder: planes.Builder = .{};
        defer builder.deinit(alloc);
        var identities: std.AutoHashMapUnmanaged(File, u32) = .empty;
        errdefer identities.deinit(alloc);
        for (opened.readers, opened.blocks) |reader, block| {
            if (reader.encoding != .float32) continue;
            // These private construction mappings close before query eviction.
            if (block.exclusiveMappedPages()) |mapping| planes.prepareScan(mapping);
            try identities.putNoClobber(alloc, .{ .generation = reader.generation, .shard = reader.shard_id }, reader.admissionChecksum());
            for (0..reader.count) |row| {
                const lookup = try reader.locationAt(row);
                if (lookup != .vector) continue;
                const loc = lookup.vector;
                const bytes = reader.data[loc.vector_offset..][0..loc.vector_len];
                _ = try loc.projectionValueFromPayload(bytes);
                try builder.add(alloc, .{ .generation = reader.generation, .shard = reader.shard_id, .row = @intCast(row) }, bytes);
            }
        }
        const aliases = builder.aliases;
        builder.aliases = .empty;
        return .{ .root = root, .aliases = aliases, .identities = identities, .enabled = enabled };
    }

    pub fn deinit(self: *FrozenPayloadAliases, alloc: Allocator) void {
        self.aliases.deinit(alloc);
        self.identities.deinit(alloc);
    }

    fn bind(self: *FrozenPayloadAliases, source: *const Opened, original: LocatedValue) !LocatedValue {
        if (!self.enabled or original != .block or !std.mem.eql(u8, source.store.root_dir, self.root)) return original;
        const b = original.block;
        const target = self.aliases.get(.{ .generation = b.reader_generation, .shard = b.reader_shard_id, .row = std.math.cast(u32, b.location.index_row) orelse return original }) orelse return original;
        const i = source.readerIndexForGenerationShard(target.generation, target.shard) orelse return original;
        const reader = source.readers[i];
        if (source.readers[b.reader_index].admissionChecksum() != self.identities.get(.{ .generation = b.reader_generation, .shard = b.reader_shard_id }).? or
            reader.admissionChecksum() != self.identities.get(.{ .generation = target.generation, .shard = target.shard }).?) return error.FrozenSourceChanged;
        const lookup = try reader.locationAt(target.row);
        if (lookup != .vector or lookup.vector.encoding != .float32 or lookup.vector.dims != b.location.dims or
            lookup.vector.vector_checksum != b.location.vector_checksum) return error.FrozenPayloadAliasMismatch;
        var loc = lookup.vector;
        loc.source_sequence = b.location.source_sequence;
        loc.revision = b.location.revision;
        _ = self.redirects.fetchAdd(1, .monotonic);
        return .{ .block = .{ .owner = source, .reader_index = i, .reader_generation = target.generation, .reader_shard_id = target.shard, .location = loc } };
    }
};
pub var frozen_payload_aliases: ?*FrozenPayloadAliases = null;

pub const LocatedLookup = union(enum) {
    missing,
    tombstone: vector_block.Tombstone,
    vector: LocatedValue,
};

/// Bounded, optional physical hints shared by immutable source snapshots.
/// Entries never borrow payloads or reader pointers. Each hit must bind its
/// generation/shard to the requesting snapshot before it can be used.
pub const ReferenceLocationCache = struct {
    const Entry = struct {
        occupied: bool = false,
        digest: [32]u8 = undefined,
        generation: u64 = undefined,
        shard: u32 = undefined,
        location: vector_block.ValueLocation = undefined,
    };
    const resources = @import("resource_manager.zig");
    const Stripe = struct {
        mutex: std.atomic.Mutex = .unlocked,
        entries: ?[]Entry = null,
        reservation: ?resources.Reservation = null,
        // Admission on the second observation avoids retaining one-pass scans.
        probation: [64]u64 = @splat(0),
    };
    alloc: Allocator,
    entry_alloc: Allocator,
    count: usize,
    adaptive: bool = false,
    stripes: [16]Stripe = @splat(.{}),
    manager: ?*resources.ResourceManager = null,
    reclaimer: u64 = 0,
    resident_bytes: @import("antfly_platform").atomic.Value(u64) = .init(0),
    reclaimed_bytes: @import("antfly_platform").atomic.Value(u64) = .init(0),
    hits: @import("antfly_platform").atomic.Value(u64) = .init(0),
    misses: @import("antfly_platform").atomic.Value(u64) = .init(0),

    pub fn create(alloc: Allocator, count: usize) !*ReferenceLocationCache {
        return createWithPolicy(alloc, count, false);
    }

    pub fn createWithPolicy(alloc: Allocator, count: usize, adaptive: bool) !*ReferenceLocationCache {
        if (count == 0 or !std.math.isPowerOfTwo(count) or count > 65536) return error.InvalidArgument;
        const self = try alloc.create(ReferenceLocationCache);
        self.* = .{ .alloc = alloc, .entry_alloc = alloc, .count = count, .adaptive = adaptive };
        errdefer self.deinit();
        if (!adaptive) {
            for (self.stripes[0..@min(count, 16)]) |*stripe| {
                stripe.entries = try alloc.alloc(Entry, @max(1, count / 16));
                @memset(stripe.entries.?, .{});
                _ = self.resident_bytes.fetchAdd(stripe.entries.?.len * @sizeOf(Entry), .monotonic);
            }
        }
        return self;
    }

    /// Lazy arrays use thread-safe backing allocation and their own reservations,
    /// never the source writer's serialized BudgetedAllocator.
    pub fn attachManager(self: *ReferenceLocationCache, backing: Allocator, manager: *resources.ResourceManager) !void {
        if (!self.adaptive) return;
        self.entry_alloc = backing;
        self.manager = manager;
        self.reclaimer = try manager.registerReclaimer(.dense_source_payload_state, self, reclaim);
    }

    pub fn reclaim(ptr: *anyopaque, target: u64) u64 {
        const self: *ReferenceLocationCache = @ptrCast(@alignCast(ptr));
        var released: u64 = 0;
        for (&self.stripes) |*stripe| {
            if (released >= target) break;
            if (!stripe.mutex.tryLock()) continue;
            if (stripe.entries) |entries| {
                const bytes = entries.len * @sizeOf(Entry);
                self.entry_alloc.free(entries);
                stripe.entries = null;
                if (stripe.reservation) |*reservation| reservation.release();
                stripe.reservation = null;
                @memset(&stripe.probation, 0);
                _ = self.resident_bytes.fetchSub(bytes, .monotonic);
                released += bytes;
            }
            stripe.mutex.unlock();
        }
        _ = self.reclaimed_bytes.fetchAdd(released, .monotonic);
        return released;
    }

    pub fn deinit(self: *ReferenceLocationCache) void {
        if (self.manager) |manager| manager.unregisterReclaimer(self.reclaimer);
        _ = reclaim(self, std.math.maxInt(u64));
        self.alloc.destroy(self);
    }

    fn get(self: *ReferenceLocationCache, source: *const Opened, digest: []const u8, hash: u64) ?LocatedValue {
        const slot: usize = @intCast(hash & (self.count - 1));
        const stripe = &self.stripes[slot % 16];
        if (stripe.mutex.tryLock()) {
            const entry: Entry = if (stripe.entries) |entries| entries[slot / 16] else .{};
            stripe.mutex.unlock();
            if (entry.occupied and std.mem.eql(u8, &entry.digest, digest)) {
                if (source.readerIndexForGenerationShard(entry.generation, entry.shard)) |reader_index| {
                    _ = self.hits.fetchAdd(1, .monotonic);
                    return .{ .block = .{
                        .reader_index = reader_index,
                        .reader_generation = entry.generation,
                        .reader_shard_id = entry.shard,
                        .location = entry.location,
                    } };
                }
            }
        }
        _ = self.misses.fetchAdd(1, .monotonic);
        return null;
    }

    fn put(self: *ReferenceLocationCache, digest: []const u8, hash: u64, located: LocatedValue) void {
        if (located != .block) return;
        const slot: usize = @intCast(hash & (self.count - 1));
        const stripe = &self.stripes[slot % 16];
        if (!stripe.mutex.tryLock()) return;
        defer stripe.mutex.unlock();
        if (self.adaptive) {
            const probe = &stripe.probation[@intCast((hash >> 16) % stripe.probation.len)];
            const fingerprint = hash | 1;
            if (probe.* != fingerprint) {
                probe.* = fingerprint;
                return;
            }
        }
        if (stripe.entries == null) {
            const count = @max(1, self.count / 16);
            var reservation: ?resources.Reservation = if (self.manager) |manager|
                manager.reserve(.dense_source_payload_state, count * @sizeOf(Entry)) catch return
            else
                null;
            const entries = self.entry_alloc.alloc(Entry, count) catch {
                if (reservation) |*owned| owned.release();
                return;
            };
            @memset(entries, .{});
            stripe.entries = entries;
            stripe.reservation = reservation;
            _ = self.resident_bytes.fetchAdd(entries.len * @sizeOf(Entry), .monotonic);
        }
        stripe.entries.?[slot / 16] = .{
            .occupied = true,
            .digest = digest[0..32].*,
            .generation = located.block.reader_generation,
            .shard = located.block.reader_shard_id,
            .location = located.block.location,
        };
    }
};

/// A compact vector plane whose payload checksum has already been validated,
/// tied to the immutable location and generation lease that owns its bytes.
/// Keeping this view for one query avoids both a second lookup and a second
/// projection read when the RaBitQ interval proof requests exact completion.
pub const LoadedProjection = struct {
    located: LocatedValue,
    value: vector_block.Value,
    /// Only true when a query-owned ProjectionBorrowScope pins these bytes.
    borrowed: bool = false,
};

pub const ProjectionBorrowScope = struct {
    leases: std.ArrayList(resource_manager_mod.ProjectionPageCache.Cache.Lease) = .empty,

    pub fn clear(self: *@This()) void {
        for (self.leases.items) |*lease| lease.deinit();
        self.leases.clearRetainingCapacity();
    }

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        self.clear();
        self.leases.deinit(alloc);
    }
};

/// One independently owned destination in a bounded positional-read batch.
/// Callers retain the Opened generation and every scratch slice until the
/// batch returns. Individual I/O or validation failures are reported on the
/// request so a query can fall back to primary authority without discarding
/// successful siblings.
pub const ProjectionReadRequest = struct {
    located: LocatedValue,
    scratch: []u8,
    result_position: usize = 0,
    value: ?vector_block.Value = null,
    err: ?anyerror = null,
    borrowed: bool = false,
};

pub const ExactReadRequest = struct {
    // Bulk replay, split construction and checkpoint reads bypass admission.
    serving: bool = false,
    cached: bool = false,
    located: LocatedValue,
    scratch: []u8,
    /// Caller destination identity, carried with the request when I/O is sorted.
    result_position: usize = 0,
    value: ?vector_block.Value = null,
    err: ?anyerror = null,
};

pub const ResidualReadRequest = struct {
    projection: LoadedProjection,
    scratch: []u8,
    value: ?vector_block.Value = null,
    err: ?anyerror = null,
};

pub const ReadDispatchStats = struct {
    adaptive_inline_batches: u64 = 0,
    adaptive_wide_batches: u64 = 0,
    adaptive_probe_ns: u64 = 0,
    worker_start_delay_ns: u64 = 0,
    mapped_requests: u64 = 0,
    mapped_bytes: u64 = 0,
    batches: u64 = 0,
    requests: u64 = 0,
    helpers: u64 = 0,
    denied: u64 = 0,
    dispatch_ns: u64 = 0,
    caller_ns: u64 = 0,
    join_ns: u64 = 0,
    worker_wall_ns: u64 = 0,
};

pub const ReadBatchStats = struct {
    dispatch: ReadDispatchStats = .{},
    physical_reads: u64 = 0,
    physical_bytes: u64 = 0,
    cache_hits: u64 = 0,
};

pub const Opened = struct {
    /// A wave is deliberately smaller than an ANN rerank batch. The shared
    /// std.Io runtime supplies global backpressure while this local ceiling
    /// prevents one query from monopolizing its workers or multiplying the
    /// query's transient payload residency.
    const positional_read_wave: usize = 8;

    resource_manager: ?*resource_manager_mod.ResourceManager = null,

    store: Store,
    blocks: []RetainedBlock,
    readers: []vector_block.Reader,
    /// Reader indexes grouped by shard while preserving manifest generation
    /// order inside each group. Queries walk only one shard, newest first.
    reader_order: []usize,
    shard_offsets: []usize,
    shared_catalog: ?*SegmentCatalog = null,

    wal_bytes: []u8,
    wal: vector_wal.Replay,
    wal_order: std.ArrayListUnmanaged(usize),
    wal_tree: ?*wal_view.Node = null,
    wal_tree_initialized: bool = false,
    // Only installed ANN generations participate. Source payloads have a
    // separate WAL, even when both stores use the same resource manager.
    serving_memory: ?*resource_manager_mod.ServingWalMemory = null,

    /// Installation-only hint, validated against the previous durable prefix.
    /// Ordinary clones/appends deliberately do not inherit it.
    wal_inventory_delta: ?Store.WalReuse = null,
    /// Borrowed immutable source generation, owned by the serving generation lease.
    external_payloads: ?*const Opened = null,
    /// Borrowed from the table source owner; clones do not inherit it.
    reference_location_cache: ?*ReferenceLocationCache = null,
    /// Only immutable digest-keyed source stores may attach this hint index.
    source_directory: ?*@import("source_location_directory.zig").Directory = null,

    fn replayBytes(self: *const Opened) u64 {
        return self.wal_bytes.len + self.wal_order.capacity * @sizeOf(usize) +
            self.wal.records.capacity * @sizeOf(vector_wal.Record);
    }

    pub fn attachServingMemory(self: *Opened, manager: *resource_manager_mod.ResourceManager) void {
        if (self.serving_memory) |m| {
            std.debug.assert(m == &manager.serving_wal);
            return;
        }
        self.serving_memory = &manager.serving_wal;
        const bytes = self.replayBytes();
        if (bytes != 0) _ = manager.serving_wal.replay.fetchAdd(bytes, .monotonic);
    }

    // A source read view can release its ownership while a snapshot still
    // pins the backing segment catalog. Track the two lifetimes separately.
    pub const CatalogProbe = struct {
        pub var catalogs = std.atomic.Value(usize).init(0);
        pub var references = std.atomic.Value(usize).init(0);
    };

    const SegmentCatalog = struct {
        membership: ?@import("vector_segment_membership.zig").Membership = null,
        refs: std.atomic.Value(usize) = .init(1),
        alloc: Allocator,
        blocks: []RetainedBlock,
        readers: []vector_block.Reader,
        reader_order: []usize,
        shard_offsets: []usize,

        fn retain(self: *@This()) *@This() {
            if (@import("builtin").is_test) _ = CatalogProbe.references.fetchAdd(1, .monotonic);
            _ = self.refs.fetchAdd(1, .monotonic);
            return self;
        }
        fn release(self: *@This()) void {
            if (@import("builtin").is_test) _ = CatalogProbe.references.fetchSub(1, .monotonic);
            if (self.refs.fetchSub(1, .acq_rel) != 1) return;
            if (@import("builtin").is_test) _ = CatalogProbe.catalogs.fetchSub(1, .monotonic);
            const alloc = self.alloc;
            for (self.blocks) |*block| block.deinit(alloc);
            if (self.membership) |*membership| membership.deinit(alloc);
            alloc.free(self.blocks);
            alloc.free(self.readers);
            alloc.free(self.reader_order);
            alloc.free(self.shard_offsets);
            alloc.destroy(self);
        }
    };

    /// Transfer immutable arrays to a single retained owner. Publication makes
    /// a new catalog; WAL-only successors and reader leases share this one.
    pub fn shareSegmentCatalog(self: *Opened) !void {
        if (self.shared_catalog != null) return;
        const catalog = try self.store.alloc.create(SegmentCatalog);
        errdefer self.store.alloc.destroy(catalog);
        try self.store.shareManifest();
        catalog.* = .{ .alloc = self.store.alloc, .blocks = self.blocks, .readers = self.readers, .reader_order = self.reader_order, .shard_offsets = self.shard_offsets };
        if (@import("builtin").is_test) {
            _ = CatalogProbe.catalogs.fetchAdd(1, .monotonic);
            _ = CatalogProbe.references.fetchAdd(1, .monotonic);
        }
        self.shared_catalog = catalog;
    }

    /// Called under exclusive ownership before publishing the first reader.
    /// Recovered source payloads and their lookup tree then have one owner
    /// shared by subsequent leases, checkpoint cuts, and the next append.
    pub fn shareRecoveredWal(self: *Opened) !void {
        // Source payloads only. Installed serving replay buffers are immutable.
        std.debug.assert(self.serving_memory == null);
        if (self.wal_tree_initialized) return;
        const alloc = self.store.alloc;
        self.wal_tree = try wal_view.adoptReplay(alloc, &self.wal_bytes, self.wal.records.items, self.wal_order.items);
        self.wal.deinit();
        self.wal = .{ .alloc = alloc };
        self.wal_order.deinit(alloc);
        self.wal_order = .empty;
        self.wal_tree_initialized = true;
    }

    /// Populate before publishing this catalog to other readers. WAL-only
    /// successors share the catalog. A new segment inventory starts unfiltered.
    fn buildSegmentMembership(self: *Opened, budget: usize) !bool {
        try self.shareSegmentCatalog();
        const catalog = self.shared_catalog.?;
        std.debug.assert(catalog.refs.load(.acquire) == 1);
        if (catalog.membership == null) {
            catalog.membership = try @import("vector_segment_membership.zig").Membership.build(catalog.alloc, catalog.readers, budget);
        }
        return catalog.membership != null;
    }

    /// Source-store admission is the last point at which newly validated
    /// index pages are known to be hot. WAL successors already own this exact
    /// catalog. A checkpoint can reuse unchanged blocks without faulting them.
    pub fn prepareSourceSegmentCatalog(self: *Opened, previous: ?*const Opened) !void {
        return self.prepareSourceCatalogWithBase(previous, false);
    }

    /// New source digests usually miss every segment. A base-only catalog
    /// can reject these probes too. Seed it while its index is hot so delta
    /// successors can copy the filter instead of inheriting unknown blocks.
    pub fn prepareSourceCatalogWithBase(self: *Opened, previous: ?*const Opened, include_base: bool) !void {
        if (self.shared_catalog != null) return;
        try self.shareSegmentCatalog();
        const manifest = self.store.manifest orelse return;
        if (self.readers.len == 0 or (!include_base and self.readers.len <= manifest.shard_count)) return;
        const Reuse = struct {
            before: ?*const Opened,
            after: *const Opened,
            pub fn copy(reuse: @This(), i: usize, dest: []u64) bool {
                const old = reuse.before orelse return false;
                const reader = reuse.after.readers[i];
                const index = old.readerIndexForGenerationShard(reader.generation, reader.shard_id) orelse return false;
                if (old.blocks[index].shared != reuse.after.blocks[i].shared) return false;
                if (old.shared_catalog) |catalog| if (catalog.membership) |membership| {
                    membership.copySegment(index, dest);
                    return true;
                };
                // This retained block predates the filter. Leave it searchable
                // without scanning cold index pages on the checkpoint path.
                @memset(dest, std.math.maxInt(u64));
                return true;
            }
        };
        const catalog = self.shared_catalog.?;
        catalog.membership = @import("vector_segment_membership.zig").Membership.buildReusing(
            catalog.alloc,
            catalog.readers,
            4 * 1024 * 1024,
            Reuse{ .before = previous, .after = self },
        ) catch null;
    }

    pub fn catalogMetadataBytes(self: *const Opened) u64 {
        const membership_bytes = if (self.shared_catalog) |catalog|
            if (catalog.membership) |membership| membership.bytes() else 0
        else
            0;
        return membership_bytes + self.blocks.len * @sizeOf(RetainedBlock) + self.readers.len * @sizeOf(vector_block.Reader) +
            (self.reader_order.len + self.shard_offsets.len) * @sizeOf(usize) +
            self.store.manifest_segments.len * @sizeOf(vector_manifest.Segment) +
            self.store.manifest_coverages.len * @sizeOf(vector_manifest.Coverage);
    }
    pub fn clone(self: *const Opened, alloc: Allocator) !Opened {
        var unchanged = vector_wal.Writer.initAfterCommitted(alloc, self.store.last_committed_batch, self.store.covered_source_sequence);
        defer unchanged.deinit();
        return self.prepareWalSuccessor(alloc, &unchanged, false);
    }

    /// Allocate a successor before committing its WAL bytes. Immutable block
    /// handles and prior transaction payloads are shared; only the appended
    /// transaction and its AVL paths are new. No filesystem operation occurs.
    pub fn prepareWalSuccessor(self: *const Opened, alloc: Allocator, writer: *const vector_wal.Writer, has_mutations: bool) !Opened {
        var base = if (self.wal_tree) |tree| tree.retain() else null;
        defer if (base) |tree| tree.release();
        if (!self.wal_tree_initialized and self.wal_bytes.len != 0)
            base = try wal_view.extendServing(alloc, null, self.wal_bytes, self.serving_memory);
        const tree = try wal_view.extendServing(alloc, base, writer.bytes(), self.serving_memory);
        errdefer if (tree) |node| node.release();
        var store = try self.store.clone(alloc);
        errdefer store.deinit();
        store.wal_committed_bytes = try std.math.add(u64, store.wal_committed_bytes, writer.bytes().len);
        store.last_committed_batch = writer.last_committed_batch;
        store.covered_source_sequence = writer.covered_source_sequence;
        store.wal_has_mutations = store.wal_has_mutations or has_mutations;
        if (writer.min_mutation_sequence) |sequence|
            store.active_wal_min_mutation_sequence = @min(store.active_wal_min_mutation_sequence orelse sequence, sequence);
        if (has_mutations) store.wal_latest_mutation_sequence = writer.covered_source_sequence;
        if (self.shared_catalog) |catalog| return .{
            .store = store,
            .blocks = self.blocks,
            .readers = self.readers,
            .reader_order = self.reader_order,
            .shard_offsets = self.shard_offsets,
            .shared_catalog = catalog.retain(),
            .wal_bytes = &.{},
            .wal = .{ .alloc = alloc },
            .wal_order = .empty,
            .wal_tree = tree,
            .wal_tree_initialized = true,
            .source_directory = self.source_directory,
        };
        const blocks = try alloc.alloc(RetainedBlock, self.blocks.len);
        errdefer alloc.free(blocks);
        const readers = try alloc.dupe(vector_block.Reader, self.readers);
        errdefer alloc.free(readers);
        const reader_order = try alloc.dupe(usize, self.reader_order);
        errdefer alloc.free(reader_order);
        const shard_offsets = try alloc.dupe(usize, self.shard_offsets);
        for (blocks, self.blocks) |*out, block| out.* = block.retain();
        return .{
            .store = store,
            .blocks = blocks,
            .readers = readers,
            .reader_order = reader_order,
            .shard_offsets = shard_offsets,
            .wal_bytes = &.{},
            .wal = .{ .alloc = alloc },
            .wal_order = .empty,
            .wal_tree = tree,
            .wal_tree_initialized = true,
            .source_directory = self.source_directory,
        };
    }

    /// Maintenance-only view of one immutable generation. Every block uses a
    /// private cold-random descriptor, so sparse projection copying neither
    /// faults the query mmap nor changes its FD cache policy. The existing FD
    /// governor bounds the complete set and preserves its reserved headroom.
    pub const ColdProjectionSession = struct {
        const OrderedProjection = struct {
            reader_index: usize,
            request_index: usize,
            offset: u64,

            fn lessThan(_: void, lhs: OrderedProjection, rhs: OrderedProjection) bool {
                if (lhs.reader_index != rhs.reader_index) return lhs.reader_index < rhs.reader_index;
                if (lhs.offset != rhs.offset) return lhs.offset < rhs.offset;
                return lhs.request_index < rhs.request_index;
            }
        };

        const ProjectionReadGroup = struct {
            session: *ColdProjectionSession,
            requests: []ProjectionReadRequest,
            ordered: []const OrderedProjection,
            ranges: []const lsm_backend.storage_io.ColdReadRange,
            stats: lsm_backend.storage_io.ColdReadStats = .{},

            fn runQueued(_: void, self: *ProjectionReadGroup) std.Io.Cancelable!void {
                try self.run();
            }

            fn run(self: *ProjectionReadGroup) std.Io.Cancelable!void {
                std.debug.assert(self.ordered.len > 0 and self.ordered.len == self.ranges.len);
                const reader_index = self.ordered[0].reader_index;
                self.stats = self.session.readers[reader_index].readRangesInto(self.ranges) catch |err| {
                    for (self.ordered) |ordered| self.requests[ordered.request_index].err = err;
                    self.session.readers[reader_index].releaseScratch();
                    return;
                };
                self.session.readers[reader_index].releaseScratch();
                for (self.ordered) |ordered| {
                    const request = &self.requests[ordered.request_index];
                    const block = request.located.block;
                    request.value = block.location.projectionValueFromPayload(
                        request.scratch[0..block.location.vector_len],
                    ) catch |err| {
                        request.err = err;
                        continue;
                    };
                }
            }
        };

        opened: *const Opened,
        resource_manager: ?*resource_manager_mod.ResourceManager = null,
        readers: []lsm_backend.storage_io.ColdSequentialReader,
        opened_readers: usize = 0,
        ordered: std.ArrayListUnmanaged(OrderedProjection) = .empty,
        ranges: std.ArrayListUnmanaged(lsm_backend.storage_io.ColdReadRange) = .empty,
        groups: std.ArrayListUnmanaged(ProjectionReadGroup) = .empty,

        fn init(logical: *const Opened) !ColdProjectionSession {
            // Locations in a reference map address the pinned source blocks.
            // Open those files while retaining the caller's I/O admission.
            const opened = logical.external_payloads orelse logical;
            if (opened.store.directoryScope() != null) return error.DescriptorAdmissionUnavailable;
            if (opened.blocks.len > opened.store.storage.coldSequentialReaderCapacity())
                return error.DescriptorAdmissionCapacityTooSmall;
            const paths = try opened.store.alloc.alloc([]const u8, opened.readers.len);
            defer opened.store.alloc.free(paths);
            var initialized: usize = 0;
            defer for (paths[0..initialized]) |path| opened.store.alloc.free(path);
            for (opened.readers, paths) |reader, *path| {
                path.* = try opened.store.blockPathAlloc(reader.generation, reader.shard_id);
                initialized += 1;
            }
            const readers = (try opened.store.storage.tryBeginColdRandomReads(opened.store.alloc, paths)) orelse
                return error.DescriptorAdmissionUnavailable;
            return .{ .opened = opened, .resource_manager = logical.resource_manager, .readers = readers, .opened_readers = readers.len };
        }

        pub fn deinit(self: *ColdProjectionSession) void {
            for (self.readers[0..self.opened_readers]) |*reader| reader.deinit();
            self.ordered.deinit(self.opened.store.alloc);
            self.ranges.deinit(self.opened.store.alloc);
            self.groups.deinit(self.opened.store.alloc);
            self.opened.store.alloc.free(self.readers);
            self.* = undefined;
        }

        pub fn readProjectionsIntoBatch(
            self: *ColdProjectionSession,
            maybe_io: ?std.Io,
            requests: []ProjectionReadRequest,
        ) !ReadBatchStats {
            self.ordered.clearRetainingCapacity();
            self.ranges.clearRetainingCapacity();
            self.groups.clearRetainingCapacity();
            try self.ordered.ensureTotalCapacity(self.opened.store.alloc, requests.len);
            try self.ranges.ensureTotalCapacity(self.opened.store.alloc, requests.len);
            for (requests, 0..) |*request, request_index| {
                request.value = null;
                request.err = null;
                switch (request.located) {
                    .wal => |value| request.value = value,
                    .block => |block| {
                        _ = try self.opened.readerForLocated(block.reader_index, block.reader_generation, block.reader_shard_id);
                        if (request.scratch.len < block.location.vector_len) {
                            request.err = error.BufferTooSmall;
                            continue;
                        }
                        self.ordered.appendAssumeCapacity(.{
                            .reader_index = block.reader_index,
                            .request_index = request_index,
                            .offset = @intCast(block.location.vector_offset),
                        });
                    },
                }
            }
            stable_sort.sort(OrderedProjection, self.ordered.items, {}, OrderedProjection.lessThan);

            for (self.ordered.items) |ordered| {
                const request = &requests[ordered.request_index];
                const block = request.located.block;
                self.ranges.appendAssumeCapacity(.{
                    .offset = ordered.offset,
                    .destination = request.scratch[0..block.location.vector_len],
                });
            }
            try self.groups.ensureTotalCapacity(self.opened.store.alloc, self.readers.len);
            var start: usize = 0;
            while (start < self.ordered.items.len) {
                const reader_index = self.ordered.items[start].reader_index;
                var end = start + 1;
                while (end < self.ordered.items.len and self.ordered.items[end].reader_index == reader_index) : (end += 1) {}
                self.groups.appendAssumeCapacity(.{
                    .session = self,
                    .requests = requests,
                    .ordered = self.ordered.items[start..end],
                    .ranges = self.ranges.items[start..end],
                });
                start = end;
            }

            // Each descriptor belongs to exactly one group. Reuse bounded
            // workers across those groups instead of imposing a barrier after
            // every eight shards. No two workers can mutate a reader's scratch,
            // and cancellation joins every worker before these arrays reset.
            // Maintenance borrows the same node-wide extra-read permits as
            // foreground reads, rather than launching ungoverned helper waves.
            try runPositionalReadBatch(
                ProjectionReadGroup,
                {},
                maybe_io,
                self.groups.items,
                ProjectionReadGroup.runQueued,
                self.resource_manager,
            );

            var stats: ReadBatchStats = .{};
            for (self.groups.items) |group| {
                stats.physical_reads +|= group.stats.physical_reads;
                stats.physical_bytes +|= group.stats.physical_bytes;
            }
            return stats;
        }
    };

    pub fn beginColdProjectionSession(self: *const Opened) !ColdProjectionSession {
        return try ColdProjectionSession.init(self);
    }

    pub fn deinit(self: *Opened) void {
        const alloc = self.store.alloc;
        if (self.serving_memory) |m| {
            const bytes = self.replayBytes();
            if (bytes != 0) _ = m.replay.fetchSub(bytes, .monotonic);
        }
        self.store.freeWalBytes(self.wal_bytes);
        self.store.deinit();
        if (self.shared_catalog) |catalog| catalog.release() else {
            for (self.blocks) |*block| block.deinit(alloc);
            alloc.free(self.blocks);
            alloc.free(self.readers);
            alloc.free(self.reader_order);
            alloc.free(self.shard_offsets);
        }
        self.wal.deinit();
        self.wal_order.deinit(alloc);
        if (self.wal_tree) |tree| tree.release();
        self.* = undefined;
    }

    pub fn baseEncoding(self: *const Opened) ?vector_block.Encoding {
        const manifest = self.store.manifest orelse return null;
        if (!manifest.hasPhysicalBase()) return switch (manifest.score_precision) {
            .artifact_reference => .artifact_reference,
            .authoritative_float32 => .float32,
            .bounded_float16, .authoritative_float32_with_bounded_float16 => .float16,
            .unspecified => null,
        };
        const base_shards: usize = @intCast(manifest.shard_count);
        if (self.readers.len < base_shards or base_shards == 0) return null;
        const encoding = self.readers[0].encoding;
        for (self.readers[1..base_shards]) |reader| {
            if (reader.generation != manifest.base_generation or reader.encoding != encoding) return null;
        }
        return encoding;
    }

    pub fn usesBaseEncoding(self: *const Opened, encoding: vector_block.Encoding) bool {
        return self.baseEncoding() == encoding;
    }

    /// Query buffers hold the resolved payload, not the reference-map entry.
    pub fn payloadEncoding(self: *const Opened) ?vector_block.Encoding {
        const encoding = self.baseEncoding() orelse return null;
        if (encoding == .artifact_reference) {
            const source = self.external_payloads orelse return null;
            return source.baseEncoding();
        }
        return encoding;
    }

    pub fn scorePrecision(self: *const Opened) vector_manifest.ScorePrecision {
        const manifest = self.store.manifest orelse return .unspecified;
        if (manifest.score_precision == .artifact_reference) {
            if (self.external_payloads) |source| return source.scorePrecision();
        }
        return manifest.score_precision;
    }

    /// Returns an exact O(shards) cardinality certificate when CURRENT is a
    /// complete immutable base plus coverage-only WAL. Sparse delta blocks or
    /// vector-bearing WAL require key reconciliation, so callers must treat
    /// those layouts as having no cheap certificate rather than guessing from
    /// physical entry counts.
    pub fn baseOnlyVectorCount(self: *const Opened) ?u64 {
        const manifest = self.store.manifest orelse return null;
        if (self.store.wal_has_mutations or manifest.segments.len != baseSegmentCount(manifest)) return null;
        return self.baseVectorCount();
    }

    /// Returns the complete-base certificate for one configured artifact
    /// family. Sparse overlays remain transactionally authoritative but do not
    /// have an additive physical-count interpretation, matching
    /// baseOnlyVectorCount's readiness contract.
    pub fn baseOnlyCoverage(self: *const Opened, scope_hash: u64) ?vector_manifest.Coverage {
        const manifest = self.store.manifest orelse return null;
        if (self.store.wal_has_mutations or manifest.segments.len != baseSegmentCount(manifest)) return null;
        var lo: usize = 0;
        var hi = manifest.coverages.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            if (manifest.coverages[mid].scope_hash < scope_hash) lo = mid + 1 else hi = mid;
        }
        if (lo >= manifest.coverages.len or manifest.coverages[lo].scope_hash != scope_hash) return null;
        return manifest.coverages[lo];
    }

    /// Counts the immutable base without reconciling its WAL/delta overlays.
    /// This distinguishes an empty bootstrap base from an established base
    /// that is serving ordinary online mutations.
    pub fn baseVectorCount(self: *const Opened) ?u64 {
        const manifest = self.store.manifest orelse return null;
        if (!manifest.hasPhysicalBase()) return 0;
        const base_shards: usize = @intCast(manifest.shard_count);
        if (self.readers.len < base_shards) return null;
        var count: u64 = 0;
        for (self.readers[0..base_shards]) |reader| {
            if (reader.generation != manifest.base_generation) return null;
            count = std.math.add(u64, count, reader.count) catch return null;
        }
        return count;
    }

    /// Rewrites the immutable base, sparse deltas, and one committed WAL
    /// prefix as a complete base generation. Publication preserves a later
    /// complete WAL tail atomically. Work is shard-local: at most one output
    /// shard and its compact ordering index are resident at a time,
    /// independent of total corpus size.
    pub fn compactDeltasToBase(self: *Opened) !bool {
        const manifest = self.store.manifest orelse return error.MissingVectorBlockManifest;
        return self.compactDeltasToBaseWithShardCount(manifest.shard_count, 64 * 1024);
    }

    /// Complete-base compaction with an optional topology change. The normal
    /// path preserves shard-local ordering. Bootstrap and format-migration
    /// callers may instead fan the latest live records into bounded temporary
    /// spools, then build one destination shard at a time. This avoids both a
    /// primary-LSM rescan and a corpus-sized in-memory repartition.
    pub fn compactDeltasToBaseWithShardCount(
        self: *Opened,
        target_shard_count: u32,
        spool_buffer_bytes: usize,
    ) !bool {
        var build = (try self.stageDeltasToBaseWithShardCount(target_shard_count, spool_buffer_bytes)) orelse return false;
        defer build.deinit();
        try self.store.publishStagedBaseBuild(&build, .{ .flatten_prefix = self.store.walPrefixBoundary() });
        return true;
    }

    /// Stage immutable output only. The caller reserves the generation and
    /// retains this source view; CURRENT and its live WAL are untouched until
    /// a separately fenced publisher validates and installs the receipt.
    pub fn stageDeltasToBaseWithShardCount(
        self: *Opened,
        target_shard_count: u32,
        spool_buffer_bytes: usize,
    ) !?StagedBaseBuild {
        return self.stageDeltasToBaseCancellable(target_shard_count, spool_buffer_bytes, .none);
    }

    pub fn stageDeltasToBaseCancellable(
        self: *Opened,
        target_shard_count: u32,
        spool_buffer_bytes: usize,
        cancellation: CancellationToken,
    ) !?StagedBaseBuild {
        return self.stageDeltasToBaseWithCacheIntent(target_shard_count, spool_buffer_bytes, cancellation, .cold_sequential);
    }

    pub fn stageDeltasToBaseWithCacheIntent(
        self: *Opened,
        target_shard_count: u32,
        spool_buffer_bytes: usize,
        cancellation: CancellationToken,
        output_cache_intent: lsm_backend.storage_io.AtomicWriteCacheIntent,
    ) !?StagedBaseBuild {
        return self.stageBaseCapturing(target_shard_count, spool_buffer_bytes, cancellation, output_cache_intent, null);
    }

    pub fn stageBaseCapturing(
        self: *Opened,
        target_shard_count: u32,
        spool_buffer_bytes: usize,
        cancellation: CancellationToken,
        output_cache_intent: lsm_backend.storage_io.AtomicWriteCacheIntent,
        capture: ?*CheckpointSharing,
    ) !?StagedBaseBuild {
        const manifest = self.store.manifest orelse return error.MissingVectorBlockManifest;
        if (target_shard_count == 0 or target_shard_count > vector_manifest.max_shards or
            !std.math.isPowerOfTwo(target_shard_count) or spool_buffer_bytes == 0)
        {
            return error.InvalidVectorBlockBuildOptions;
        }
        try cancellation.check();
        if (target_shard_count != manifest.shard_count) {
            return try self.stageDeltasToReshardedBase(target_shard_count, spool_buffer_bytes, cancellation, output_cache_intent, capture);
        }
        const shard_count: usize = @intCast(manifest.shard_count);
        if (!self.store.wal_has_mutations and manifest.segments.len == baseSegmentCount(manifest)) return null;
        if (builtin.is_test) _ = test_native_base_build_attempts.fetchAdd(1, .monotonic);
        const flattened_wal = if (self.store.wal_has_mutations)
            self.store.walPrefixBoundary()
        else
            null;

        const generation = std.math.add(u64, manifest.latest_generation, 1) catch
            return error.VectorBlockGenerationOverflow;
        const encoding = self.baseEncoding() orelse return error.InconsistentVectorBlockEncoding;
        const staged = try self.store.alloc.alloc(StagedBlock, shard_count);
        errdefer self.store.alloc.free(staged);
        const coverages = try self.store.alloc.alloc(vector_manifest.Coverage, manifest.coverages.len);
        errdefer self.store.alloc.free(coverages);
        for (coverages, manifest.coverages) |*coverage, existing| coverage.* = .{
            .scope_hash = existing.scope_hash,
            .vector_count = 0,
            .key_hash_xor = 0,
            .key_hash_sum = 0,
        };
        var staged_count: usize = 0;
        errdefer self.store.discardStagedBlocks(staged[0..staged_count]);
        var scratch = std.ArrayListUnmanaged(f32).empty;
        defer scratch.deinit(self.store.alloc);
        const wal_by_shard = try self.store.alloc.alloc(std.ArrayListUnmanaged(vector_wal.Record), shard_count);
        defer self.store.alloc.free(wal_by_shard);
        for (wal_by_shard) |*items| items.* = .empty;
        defer for (wal_by_shard) |*items| items.deinit(self.store.alloc);
        if (flattened_wal != null) try self.collectLatestWalByShard(wal_by_shard);

        for (0..shard_count) |shard| {
            try cancellation.check();
            var merge = try CompactionMerge.init(self, shard, wal_by_shard[shard].items, generation);
            defer merge.deinit();

            var output = try self.store.beginStreamingBlockWithCacheIntent(
                generation,
                self.store.covered_source_sequence,
                @intCast(shard),
                manifest.shard_count,
                encoding,
                output_cache_intent,
            );
            defer output.deinit();
            var records: usize = 0;
            while (try merge.next()) |latest| : (records += 1) {
                if (records % 1024 == 0) try cancellation.check();
                if (latest.isLive()) noteCoverage(coverages, latest.key, latest.dimensions());
                switch (latest.payload) {
                    .wal_vector => try latest.appendTo(&output.writer.page, self.store.alloc, &scratch),
                    .block_vector, .tombstone => try latest.appendLiveBlockVectorTo(&output.writer.page, encoding),
                }
                if (capture) |c| if (latest.isLive()) c.observe(&output.writer, latest.dimensions());
                try output.flushIfNeeded();
            }
            staged[staged_count] = try output.finishWithCancellation(cancellation);
            staged_count += 1;
            // The next shard cannot reference these immutable input pages.
            // Drop only residency, not the mmap lease, so compaction does not
            // accumulate a corpus-sized RSS high-water.
            self.discardShardResidentPages(shard, .all);
        }
        return .{
            .alloc = self.store.alloc,
            .storage = self.store.storage,
            .root_dir = try self.store.alloc.dupe(u8, self.store.root_dir),
            .generation = generation,
            .covered_source_sequence = self.store.covered_source_sequence,
            .logical_shard_count = target_shard_count,
            .encoding = encoding,
            .staged = staged,
            .coverages = coverages,
            .stats = .{},
        };
    }

    fn stageDeltasToReshardedBase(
        self: *Opened,
        target_shard_count: u32,
        spool_buffer_bytes: usize,
        cancellation: CancellationToken,
        output_cache_intent: lsm_backend.storage_io.AtomicWriteCacheIntent,
        capture: ?*CheckpointSharing,
    ) !StagedBaseBuild {
        const manifest = self.store.manifest orelse return error.MissingVectorBlockManifest;
        if (builtin.is_test) _ = test_native_base_build_attempts.fetchAdd(1, .monotonic);
        const flattened_wal = if (self.store.wal_has_mutations)
            self.store.walPrefixBoundary()
        else
            null;
        const generation = std.math.add(u64, manifest.latest_generation, 1) catch
            return error.VectorBlockGenerationOverflow;
        const encoding = self.baseEncoding() orelse return error.InconsistentVectorBlockEncoding;
        const destination_count: usize = @intCast(target_shard_count);

        const buffers = try self.store.alloc.alloc(std.ArrayListUnmanaged(u8), destination_count);
        defer self.store.alloc.free(buffers);
        for (buffers) |*buffer| buffer.* = .empty;
        defer for (buffers) |*buffer| buffer.deinit(self.store.alloc);
        var build_spools = try BuildSpools.init(&self.store, destination_count, generation);
        defer build_spools.deinit();

        const coverages = try self.store.alloc.alloc(vector_manifest.Coverage, manifest.coverages.len);
        errdefer self.store.alloc.free(coverages);
        for (coverages, manifest.coverages) |*coverage, existing| coverage.* = .{
            .scope_hash = existing.scope_hash,
            .vector_count = 0,
            .key_hash_xor = 0,
            .key_hash_sum = 0,
        };
        var decode_scratch = std.ArrayListUnmanaged(f32).empty;
        defer decode_scratch.deinit(self.store.alloc);

        const SpoolContext = struct {
            alloc: Allocator,
            buffers: []std.ArrayListUnmanaged(u8),
            spools: *BuildSpools,
            shard_count: u32,
            flush_bytes: usize,
            encoding: vector_block.Encoding,
            decode_scratch: *std.ArrayListUnmanaged(f32),

            fn flush(ctx: *@This(), shard: usize) !void {
                try ctx.spools.flush(shard, &ctx.buffers[shard]);
            }

            fn append(ctx: *@This(), record: CompactionRecord) !void {
                if (!record.isLive()) return;
                const dims: u32 = switch (record.payload) {
                    .tombstone => unreachable,
                    .block_vector => |value| value.dims,
                    .wal_vector => |value| value.dims,
                };
                const encoded_len = try vector_block.encodedVectorBytesLen(ctx.encoding, dims);
                const residual_max = if (ctx.encoding == .float16)
                    try vector_block.exactResidualMaxBytes(dims)
                else
                    0;
                const record_max = std.math.add(usize, 40 + record.key.len + encoded_len, residual_max) catch
                    return error.VectorBlockTooLarge;
                const bytes = try ctx.alloc.alloc(u8, record_max);
                defer ctx.alloc.free(bytes);
                std.mem.writeInt(u64, bytes[0..8], record.hash, .big);
                std.mem.writeInt(u32, bytes[8..12], @intCast(record.key.len), .big);
                std.mem.writeInt(u32, bytes[12..16], dims, .big);
                std.mem.writeInt(u64, bytes[16..24], record.revision, .big);
                @memcpy(bytes[40..][0..record.key.len], record.key);
                const vector_out = bytes[40 + record.key.len ..][0..encoded_len];
                var scale: f32 = 1;
                var quantization: vector_block.QuantizationStats = undefined;
                var residual_len: usize = 0;
                switch (record.payload) {
                    .tombstone => unreachable,
                    .block_vector => |value| {
                        if (value.encoding != ctx.encoding) return error.InconsistentVectorBlockEncoding;
                        scale = value.scale;
                        if (value.quantization_error_norm) |error_norm| {
                            quantization = .{
                                .error_norm = error_norm,
                                .decoded_norm_lower_bound = value.decoded_norm_lower_bound orelse return error.CorruptedVectorBlock,
                            };
                            @memcpy(vector_out, value.bytes);
                            if (value.exact_residual) |residual| {
                                @memcpy(bytes[40 + record.key.len + encoded_len ..][0..residual.len], residual);
                                residual_len = residual.len;
                            }
                        } else {
                            try ctx.decode_scratch.resize(ctx.alloc, value.dims);
                            const decoded = try value.decodeInto(ctx.decode_scratch.items);
                            const encoded = try vector_block.encodeVectorIntoWithStats(ctx.encoding, decoded, vector_out);
                            scale = encoded.scale;
                            quantization = encoded.quantization;
                        }
                    },
                    .wal_vector => |value| {
                        if (value.kind == .reference) {
                            if (ctx.encoding != .artifact_reference) return error.InconsistentVectorBlockEncoding;
                            @memcpy(vector_out, value.vector_bytes);
                            quantization = .{ .error_norm = 0, .decoded_norm_lower_bound = 0 };
                        } else {
                            try ctx.decode_scratch.resize(ctx.alloc, value.dims);
                            const decoded = try value.decodeVectorInto(ctx.decode_scratch.items);
                            const encoded = try vector_block.encodeVectorIntoWithStats(ctx.encoding, decoded, vector_out);
                            scale = encoded.scale;
                            quantization = encoded.quantization;
                            if (ctx.encoding == .float16) {
                                residual_len = try vector_block.encodeExactResidualInto(
                                    decoded,
                                    vector_out,
                                    scale,
                                    bytes[40 + record.key.len + encoded_len ..][0..residual_max],
                                );
                            }
                        }
                    },
                }
                std.mem.writeInt(u32, bytes[24..28], @bitCast(scale), .little);
                std.mem.writeInt(u32, bytes[28..32], @bitCast(quantization.error_norm), .little);
                std.mem.writeInt(u32, bytes[32..36], @bitCast(quantization.decoded_norm_lower_bound), .little);
                std.mem.writeInt(u32, bytes[36..40], @intCast(residual_len), .little);
                const shard: usize = @intCast(record.hash & (@as(u64, ctx.shard_count) - 1));
                try ctx.buffers[shard].appendSlice(ctx.alloc, bytes[0 .. 40 + record.key.len + encoded_len + residual_len]);
                if (ctx.buffers[shard].items.len >= ctx.flush_bytes) try ctx.flush(shard);
            }
        };
        var spool: SpoolContext = .{
            .alloc = self.store.alloc,
            .buffers = buffers,
            .spools = &build_spools,
            .shard_count = target_shard_count,
            .flush_bytes = spool_buffer_bytes,
            .encoding = encoding,
            .decode_scratch = &decode_scratch,
        };

        const source_shard_count: usize = @intCast(manifest.shard_count);
        const wal_by_shard = try self.store.alloc.alloc(std.ArrayListUnmanaged(vector_wal.Record), source_shard_count);
        defer self.store.alloc.free(wal_by_shard);
        for (wal_by_shard) |*items| items.* = .empty;
        defer for (wal_by_shard) |*items| items.deinit(self.store.alloc);
        if (flattened_wal != null) try self.collectLatestWalByShard(wal_by_shard);
        for (0..source_shard_count) |source_shard| {
            try cancellation.check();
            var merge = try CompactionMerge.init(self, source_shard, wal_by_shard[source_shard].items, generation);
            defer merge.deinit();
            var records: usize = 0;
            while (try merge.next()) |latest| : (records += 1) {
                if (records % 1024 == 0) try cancellation.check();
                if (latest.isLive()) {
                    noteCoverage(coverages, latest.key, latest.dimensions());
                    try spool.append(latest);
                }
            }
            self.discardShardResidentPages(source_shard, .all);
        }
        for (0..destination_count) |shard| {
            try cancellation.check();
            try spool.flush(shard);
            try build_spools.sync(shard);
            buffers[shard].deinit(self.store.alloc);
            buffers[shard] = .empty;
        }

        const staged = try self.store.alloc.alloc(StagedBlock, destination_count);
        errdefer self.store.alloc.free(staged);
        var staged_count: usize = 0;
        errdefer self.store.discardStagedBlocks(staged[0..staged_count]);
        for (0..destination_count) |shard| {
            try cancellation.check();
            const spool_bytes = try build_spools.read(shard);
            defer build_spools.free(spool_bytes);
            var entries = try parseSpoolEntries(self.store.alloc, spool_bytes, encoding);
            defer entries.deinit(self.store.alloc);
            std.mem.sortUnstable(SpoolEntry, entries.items, {}, SpoolEntry.lessThan);
            var output = try self.store.beginStreamingBlockWithCacheIntent(
                generation,
                self.store.covered_source_sequence,
                @intCast(shard),
                target_shard_count,
                encoding,
                output_cache_intent,
            );
            defer output.deinit();
            const writer = &output.writer.page;
            for (entries.items, 0..) |entry, i| {
                if (i % 1024 == 0) try cancellation.check();
                if (entry.exact_residual) |residual| {
                    try writer.appendEncodedVectorWithStatsAndResidual(
                        entry.key,
                        self.store.covered_source_sequence,
                        entry.revision,
                        entry.dims,
                        entry.vector_bytes,
                        entry.scale,
                        entry.quantization,
                        residual,
                    );
                } else {
                    try writer.appendEncodedVectorWithStats(
                        entry.key,
                        self.store.covered_source_sequence,
                        entry.revision,
                        entry.dims,
                        entry.vector_bytes,
                        entry.scale,
                        entry.quantization,
                    );
                }
                if (capture) |c| c.observe(&output.writer, entry.dims);
                try output.flushIfNeeded();
            }
            staged[staged_count] = try output.finishWithCancellation(cancellation);
            staged_count += 1;
        }
        return .{
            .alloc = self.store.alloc,
            .storage = self.store.storage,
            .root_dir = try self.store.alloc.dupe(u8, self.store.root_dir),
            .generation = generation,
            .covered_source_sequence = self.store.covered_source_sequence,
            .logical_shard_count = target_shard_count,
            .encoding = encoding,
            .staged = staged,
            .coverages = coverages,
            .stats = .{},
        };
    }

    /// Checkpoints the committed mutation WAL into mmap-friendly sparse
    /// blocks. WAL-only checkpoints contain only touched shards. Scheduled
    /// merges coalesce prior deltas and the WAL, selecting a bounded newest
    /// suffix when a full delta merge would exceed the ordinary input budget.
    /// Tombstones continue to mask the base and unselected older runs.
    pub fn checkpointWalToDelta(self: *Opened, force: bool) !bool {
        return self.checkpointWalToDeltaWithPolicy(force, false);
    }

    pub fn checkpointWalToDeltaWithPolicy(self: *Opened, force: bool, append_only: bool) !bool {
        var checkpoint = (try self.stageWalToDeltaWithPolicy(force, append_only)) orelse return false;
        defer checkpoint.deinit();
        var prepared = try self.store.prepareStagedWalCheckpoint(&checkpoint);
        defer prepared.deinit();
        self.store.commitPrepared(&prepared) catch |err| {
            if (self.store.poisoned) checkpoint.build.disarmCleanup();
            return err;
        };
        prepared.reclaimObsolete();
        checkpoint.build.disarmCleanup();
        return true;
    }

    pub fn stageWalToDeltaWithPolicy(self: *Opened, force: bool, append_only: bool) !?StagedWalCheckpoint {
        return self.stageWalCapturing(force, append_only, null);
    }

    pub fn stageWalCapturing(self: *Opened, force: bool, append_only: bool, capture: ?*CheckpointSharing) !?StagedWalCheckpoint {
        return self.stageWalCancellable(force, append_only, capture, .none);
    }

    pub fn stageWalCancellable(self: *Opened, force: bool, append_only: bool, capture: ?*CheckpointSharing, cancellation: CancellationToken) !?StagedWalCheckpoint {
        try cancellation.check();
        if (!self.store.wal_has_mutations) return null;
        var bounded = false;
        if (!append_only) if (self.store.manifest) |manifest| {
            var delta_bytes: u64 = 0;
            var generations: usize = 0;
            var previous = manifest.base_generation;
            for (self.readers, self.blocks) |reader, block| {
                if (reader.generation == manifest.base_generation) continue;
                delta_bytes += block.len();
                if (reader.generation != previous) generations += 1;
                previous = reader.generation;
            }
            const limit = if (self.baseVectorCount() == 0) vector_manifest.max_bootstrap_delta_generations else vector_manifest.max_online_delta_generations;
            bounded = checkpointNeedsBound(delta_bytes, self.store.wal_committed_bytes, generations, limit);
        };
        const tiered = bounded or @import("dense_perf_experiments.zig").enabled("ANTFLY_SOURCE_VECTOR_TIERED_CHECKPOINT");
        return self.stageWalWithTiersCapturing(force, append_only, tiered, capture, cancellation);
    }

    fn stageWalToDeltaWithTiers(self: *Opened, force: bool, append_only: bool, tiered: bool) !?StagedWalCheckpoint {
        return self.stageWalWithTiersCapturing(force, append_only, tiered, null, .none);
    }

    fn stageWalWithTiersCapturing(self: *Opened, force: bool, append_only: bool, tiered: bool, capture: ?*CheckpointSharing, cancellation: CancellationToken) !?StagedWalCheckpoint {
        if (!self.store.wal_has_mutations) return null;
        if (!force and !self.store.shouldCheckpointWal()) return null;
        const manifest = self.store.manifest orelse return error.MissingVectorBlockManifest;
        // Initial ingestion is an append-heavy, mostly disjoint workload over
        // the intentionally empty bootstrap base. Preserve those immutable
        // runs and merge them once at stable tip instead of repeatedly
        // rewriting every vector after each eight WAL checkpoints. Established
        // bases request merges earlier; the bounded policy above limits their
        // input too, leaving larger consolidation to maintenance.
        const base_is_empty = (self.baseVectorCount() orelse 1) == 0;
        const delta_limit = if (base_is_empty)
            vector_manifest.max_bootstrap_delta_generations
        else
            vector_manifest.max_online_delta_generations;
        const hard_limit = deltaGenerationCount(manifest) >= vector_manifest.max_supported_delta_generations;
        const selected = if (tiered and !hard_limit) try self.selectCheckpointTierSuffix(checkpoint_merge_input_bytes) else null;
        errdefer if (selected) |segments| self.store.alloc.free(segments);
        const compact_existing = selected != null or hard_limit or
            (!tiered and !append_only and deltaGenerationCount(manifest) >= delta_limit);
        const generation = std.math.add(u64, manifest.latest_generation, 1) catch return error.VectorBlockGenerationOverflow;
        const encoding = self.baseEncoding() orelse return error.InconsistentVectorBlockEncoding;
        const shard_count: usize = @intCast(manifest.shard_count);

        const wal_by_shard = try self.store.alloc.alloc(std.ArrayListUnmanaged(vector_wal.Record), shard_count);
        defer self.store.alloc.free(wal_by_shard);
        for (wal_by_shard) |*items| items.* = .empty;
        defer for (wal_by_shard) |*items| items.deinit(self.store.alloc);
        try self.collectLatestWalByShard(wal_by_shard);

        var staged = std.ArrayListUnmanaged(StagedBlock).empty;
        defer staged.deinit(self.store.alloc);
        errdefer self.store.discardStagedBlocks(staged.items);
        var scratch = std.ArrayListUnmanaged(f32).empty;
        defer scratch.deinit(self.store.alloc);

        // Tier selection always includes every non-base segment from the
        // first selected generation through the newest one. Keep the exact
        // segment receipts for publication, and use their cutoff for readers.
        const input_selection: CompactionMerge.Selection = if (selected) |segments|
            .{ .suffix_start = segments[0].generation }
        else if (compact_existing) .deltas else .none;
        // Time whole shards so opt-in tracing never reads the clock per vector.
        const profile = @import("db/write_stall_trace.zig").enabled();
        const clock = @import("antfly_platform").time.monotonicNs;
        var encode_ns: u64 = 0;
        var seal_ns: u64 = 0;
        var verify_ns: u64 = 0;
        var parent_pending = false;
        const serial_control = builtin.is_test and @import("dense_perf_experiments.zig").enabled("ANTFLY_BENCH_SERIAL_CHECKPOINT_SYNC");
        var syncing: CheckpointSyncBatch = .{};
        defer syncing.abort();
        for (0..shard_count) |shard| {
            try cancellation.check();
            const begin = if (profile) clock() else 0;
            var merge = try CompactionMerge.initSelected(self, shard, wal_by_shard[shard].items, generation, input_selection);
            defer merge.deinit();
            if (merge.heap.count() == 0) continue;

            // The verifier immediately reads every output byte from the new
            // inode. Keep clean pages reusable while retaining bounded dirty
            // writeback, including for tier merges over an established base.
            var output = try self.store.beginStreamingBlockWithCacheIntent(
                generation,
                self.store.covered_source_sequence,
                @intCast(shard),
                manifest.shard_count,
                encoding,
                .cached_sequential,
            );
            if (!compact_existing and warmVectorWritePolicy("wal")) output.sink.setCacheIntent(.normal);
            defer output.deinit();
            var records: usize = 0;
            while (try merge.next()) |latest| : (records += 1) {
                if (records % 1024 == 0) try cancellation.check();
                // A partial merge must keep tombstones against the base and
                // unselected runs. Compatible values keep their encoded bytes.
                try latest.appendTo(&output.writer.page, self.store.alloc, &scratch);
                if (capture) |c| if (latest.isLive()) c.observe(&output.writer, latest.dimensions());
                try output.flushIfNeeded();
            }
            const encoded = if (profile) clock() else 0;
            if (profile) encode_ns += encoded -| begin;
            if (!serial_control and self.store.storage.vtable.sync_parent_absolute != null and
                output.sink.raw.vtable.start_file_sync != null and output.sink.raw.vtable.finish_before_parent_sync != null)
            {
                const receipt = try output.encodeReceipt();
                syncing.append(try output.sink.startFileSync(), receipt);
                if (profile) seal_ns += clock() -| encoded;
                if (syncing.full()) try syncing.finish(&self.store, &staged, &parent_pending, profile, &seal_ns, &verify_ns, cancellation);
            } else {
                // A provider may choose a different sink per file. Preserve
                // manifest shard order when switching back to serial output.
                try syncing.finish(&self.store, &staged, &parent_pending, profile, &seal_ns, &verify_ns, cancellation);
                try staged.ensureUnusedCapacity(self.store.alloc, 1);
                const sealed = try output.sealForGeneration(if (self.store.storage.vtable.sync_parent_absolute != null) &parent_pending else null);
                const durable = if (profile) clock() else 0;
                staged.appendAssumeCapacity(try sealed.verify(&self.store, cancellation));
                if (profile) {
                    seal_ns += durable -| encoded;
                    verify_ns += clock() -| durable;
                }
            }
            if (compact_existing) self.discardShardResidentPages(shard, input_selection);
        }
        try syncing.finish(&self.store, &staged, &parent_pending, profile, &seal_ns, &verify_ns, cancellation);
        // Every shard file is verified and data-synced. Persist all its names
        // in the common block directory before a caller can publish CURRENT.
        if (parent_pending) {
            const path = try self.store.blockPathAlloc(generation, staged.items[0].shard_id);
            defer self.store.alloc.free(path);
            try self.store.storage.syncParentAbsolute(path);
        }
        if (profile) std.log.info("antfly_stall_wal_blocks generation={d} files={d} encode_flush_ns={d} finish_sync_ns={d} verify_ns={d}", .{
            generation, staged.items.len, encode_ns, seal_ns, verify_ns,
        });
        if (staged.items.len == 0) return error.EmptyVectorBlockGeneration;
        const root = try self.store.alloc.dupe(u8, self.store.root_dir);
        errdefer self.store.alloc.free(root);
        const coverages = try self.store.alloc.alloc(vector_manifest.Coverage, 0);
        errdefer self.store.alloc.free(coverages);
        return .{
            .build = .{
                .alloc = self.store.alloc,
                .storage = self.store.storage,
                .root_dir = root,
                .generation = generation,
                .covered_source_sequence = self.store.covered_source_sequence,
                .logical_shard_count = manifest.shard_count,
                .encoding = encoding,
                .staged = try staged.toOwnedSlice(self.store.alloc),
                .coverages = coverages,
                .stats = .{},
            },
            .boundary = self.store.walPrefixBoundary(),
            .previous_generation = manifest.latest_generation,
            .compact_existing = compact_existing,
            .selected = selected,
        };
    }

    /// Merge only a newest contiguous suffix. New output generation numbers
    /// must never resurrect values hidden by an unmerged newer run.
    fn selectCheckpointTierSuffix(self: *const Opened, max_input_bytes: u64) !?[]vector_manifest.Segment {
        const Run = struct {
            generation: u64,
            bytes: u64,
        };
        var runs: std.ArrayListUnmanaged(Run) = .empty;
        defer runs.deinit(self.store.alloc);
        const manifest = self.store.manifest.?;
        for (self.readers, self.blocks) |reader, block| {
            if (reader.generation == manifest.base_generation) continue;
            // Reader arrays follow the validated manifest's generation order.
            // Aggregate once, avoiding an O(runs² * shards) directory walk.
            if (runs.items.len != 0 and runs.items[runs.items.len - 1].generation == reader.generation)
                runs.items[runs.items.len - 1].bytes += block.len()
            else
                try runs.append(self.store.alloc, .{ .generation = reader.generation, .bytes = block.len() });
        }
        var cut = runs.items.len;
        var size = self.store.wal_committed_bytes;
        while (cut >= 3) {
            const group = runs.items[cut - 3 .. cut];
            var total: u64 = 0;
            for (group) |run| {
                if (run.bytes > size *| 2) return try self.checkpointTierSegments(runs.items, cut);
                total += run.bytes;
            }
            // Count the incoming WAL too. Stopping at this suffix preserves
            // precedence without dragging older large runs into write admission.
            if (total > max_input_bytes -| size) break;
            size += total;
            cut -= 3;
        }
        return try self.checkpointTierSegments(runs.items, cut);
    }

    fn checkpointTierSegments(self: *const Opened, runs: anytype, cut: usize) !?[]vector_manifest.Segment {
        if (cut == runs.len) return null;
        var selected: std.ArrayListUnmanaged(vector_manifest.Segment) = .empty;
        errdefer selected.deinit(self.store.alloc);
        for (self.store.manifest.?.segments) |segment| {
            if (segment.generation >= runs[cut].generation and segment.generation != self.store.manifest.?.base_generation)
                try selected.append(self.store.alloc, segment);
        }
        return try selected.toOwnedSlice(self.store.alloc);
    }

    fn ownsCatalogExclusively(self: *const Opened) bool {
        // WAL successors and compaction clones retain the catalog once,
        // leaving the individual mapping reference counts unchanged.
        const catalog = self.shared_catalog orelse return true;
        return catalog.refs.load(.acquire) == 1;
    }

    fn discardShardResidentPages(self: *const Opened, shard: usize, selection: CompactionMerge.Selection) void {
        if (!self.ownsCatalogExclusively()) return;
        const manifest = self.store.manifest orelse return;
        const start = self.shard_offsets[shard];
        const end = self.shard_offsets[shard + 1];
        for (self.reader_order[start..end]) |reader_index| {
            if (!selection.includes(self.readers[reader_index], manifest.base_generation)) continue;
            self.blocks[reader_index].discardResidentPages();
        }
    }

    fn collectLatestWalByShard(self: *const Opened, by_shard: []std.ArrayListUnmanaged(vector_wal.Record)) !void {
        if (self.wal_tree_initialized) return wal_view.Node.collectByShard(self.wal_tree, self.store.alloc, by_shard);
        var pos: usize = 0;
        while (pos < self.wal_order.items.len) {
            const first = self.wal.records.items[self.wal_order.items[pos]];
            var end = pos + 1;
            while (end < self.wal_order.items.len) : (end += 1) {
                const candidate = self.wal.records.items[self.wal_order.items[end]];
                if (candidate.key_hash != first.key_hash or !std.mem.eql(u8, candidate.key, first.key)) break;
            }
            const latest_index = self.wal_order.items[end - 1];
            const latest = self.wal.records.items[latest_index];
            const shard: usize = @intCast(latest.key_hash & (@as(u64, by_shard.len) - 1));
            try by_shard[shard].append(self.store.alloc, latest);
            pos = end;
        }
    }

    pub fn get(self: *const Opened, key: []const u8, max_source_sequence: u64, expected_revision: ?u64) !vector_block.Lookup {
        return self.getHashed(key, vector_block.keyHash(key), max_source_sequence, expected_revision);
    }

    pub fn getHashed(self: *const Opened, key: []const u8, hash: u64, max_source_sequence: u64, expected_revision: ?u64) !vector_block.Lookup {
        const found = try self.getRawHashed(key, hash, max_source_sequence, expected_revision);
        if (found != .vector or found.vector.encoding != .artifact_reference or self.external_payloads == null) return found;
        return .{ .vector = try self.resolveReference(found.vector) };
    }

    pub fn resolveReference(self: *const Opened, ref: vector_block.Value) !vector_block.Value {
        const source = self.external_payloads orelse return error.MissingVectorPayloadGeneration;
        if (ref.bytes.len != 32) return error.InvalidVectorReference;
        const found = try source.getRawHashed(ref.bytes, vector_block.keyHash(ref.bytes), std.math.maxInt(u64), 1);
        if (found != .vector or found.vector.dims != ref.dims or found.vector.encoding == .artifact_reference) return error.MissingCommittedVectorPayload;
        var value = found.vector;
        value.source_sequence = ref.source_sequence;
        value.revision = ref.revision;
        return value;
    }

    pub fn getRawHashed(self: *const Opened, key: []const u8, hash: u64, max_source_sequence: u64, expected_revision: ?u64) !vector_block.Lookup {
        var saw_revision_mismatch = false;
        if (try self.getWalHashed(key, hash, max_source_sequence)) |record| {
            if (expected_revision == null or expected_revision.? == record.revision) {
                return switch (record.kind) {
                    .upsert, .reference => .{ .vector = .{
                        .source_sequence = record.source_sequence,
                        .revision = record.revision,
                        .dims = record.dims,
                        .bytes = record.vector_bytes,
                        .encoding = if (record.kind == .reference) .artifact_reference else .float32,
                    } },
                    .tombstone => .{ .tombstone = .{ .source_sequence = record.source_sequence, .revision = record.revision } },
                    else => unreachable,
                };
            }
            saw_revision_mismatch = true;
        }
        if (self.source_directory) |directory| if (directory.get(key)) |hint| {
            if (self.readerIndexForGenerationShard(hint.generation, hint.shard)) |reader_index| {
                const found = try self.readers[reader_index].getHashed(key, hash, max_source_sequence, expected_revision);
                if (found == .vector) return found;
            }
        };
        const manifest = self.store.manifest orelse return .missing;
        const target_shard: u32 = @intCast(hash & (@as(u64, manifest.shard_count) - 1));
        const shard_start = self.shard_offsets[target_shard];
        var order_pos = self.shard_offsets[target_shard + 1];
        const membership = if (self.shared_catalog) |c| c.membership else null;
        while (order_pos > shard_start) {
            order_pos -= 1;
            const reader_index = self.reader_order[order_pos];
            if (membership) |filter| if (!filter.mayContain(reader_index, hash)) continue;
            const reader = self.readers[reader_index];
            const found = try reader.getHashed(key, hash, max_source_sequence, null);
            switch (found) {
                .missing => {},
                .vector => |value| {
                    if (expected_revision == null or expected_revision.? == value.revision) return found;
                    saw_revision_mismatch = true;
                },
                .tombstone => |value| {
                    if (expected_revision == null or expected_revision.? == value.revision) return found;
                    saw_revision_mismatch = true;
                },
            }
        }
        if (saw_revision_mismatch) return error.VectorBlockRevisionMismatch;
        return .missing;
    }

    /// Point lookup with mmap metadata and bounded positional payload reads.
    /// Returned vector bytes borrow scratch until the caller's next use.
    pub fn getHashedInto(
        self: *const Opened,
        key: []const u8,
        hash: u64,
        max_source_sequence: u64,
        expected_revision: ?u64,
        scratch: []u8,
    ) !vector_block.Lookup {
        const found = try self.locateHashed(key, hash, max_source_sequence, expected_revision);
        return switch (found) {
            .missing => .missing,
            .tombstone => |value| .{ .tombstone = value },
            .vector => |value| .{ .vector = try self.readExactInto(value, scratch) },
        };
    }

    /// Resolves a key once without touching either immutable payload plane.
    /// The returned location is valid only while this Opened generation is
    /// retained; read methods reject accidental use with a different reader.
    pub fn locateHashed(self: *const Opened, key: []const u8, hash: u64, max_source_sequence: u64, expected_revision: ?u64) !LocatedLookup {
        return self.locatePayload(key, hash, max_source_sequence, expected_revision, true, null, null);
    }

    /// For a lagging posting reader, return only a current vector proven
    /// unchanged since that cut. Never perform a historical lookup here:
    /// it could step past a newer tombstone or an overwritten payload.
    pub fn locateUnchanged(self: *const Opened, key: []const u8, hash: u64, posting_sequence: u64, primary_sequence: u64) !?LocatedValue {
        if (posting_sequence == 0 or posting_sequence >= primary_sequence or
            self.store.covered_source_sequence != primary_sequence) return null;
        const latest = try self.locateHashed(key, hash, primary_sequence, null);
        if (latest != .vector) return null;
        const modified = switch (latest.vector) {
            .wal => |v| v.source_sequence,
            .block => |b| b.location.source_sequence,
        };
        if (modified == 0 or modified > posting_sequence) return null;
        return latest.vector;
    }

    pub fn locateMatrixPayload(self: *const Opened, key: []const u8, hash: u64, redirects: ?*usize) !LocatedLookup {
        return self.locatePayload(key, hash, self.store.covered_source_sequence, null, true, redirects, null);
    }

    pub fn locateMatrixWithDigest(self: *const Opened, key: []const u8, hash: u64, redirects: ?*usize, digest: *?[32]u8) !LocatedLookup {
        return self.locatePayload(key, hash, self.store.covered_source_sequence, null, true, redirects, digest);
    }

    fn locatePayload(self: *const Opened, key: []const u8, hash: u64, max_source_sequence: u64, expected_revision: ?u64, comptime redirect: bool, redirects: ?*usize, digest: ?*?[32]u8) !LocatedLookup {
        if (digest) |out| out.* = null;
        const found = try self.locateRawHashed(key, hash, max_source_sequence, expected_revision);
        if (found != .vector or self.external_payloads == null) return found;
        const encoding = switch (found.vector) {
            .wal => |v| v.encoding,
            .block => |b| b.location.encoding,
        };
        if (encoding != .artifact_reference) return found;
        // Only the small authenticated identity touches the reference map's mmap.
        var reference: [32]u8 = undefined;
        const ref = try self.readExactInto(found.vector, &reference);
        const source = self.external_payloads.?;
        if (ref.bytes.len != 32) return error.InvalidVectorReference;
        const digest_hash = vector_block.keyHash(ref.bytes);
        var target: LocatedLookup = lookup: {
            if (source.reference_location_cache) |cache| {
                if (cache.get(source, ref.bytes, digest_hash)) |located| break :lookup .{ .vector = located };
            }
            const resolved = try source.locateRawHashed(ref.bytes, digest_hash, std.math.maxInt(u64), 1);
            if (resolved == .vector) {
                if (source.reference_location_cache) |cache| cache.put(ref.bytes, digest_hash, resolved.vector);
            }
            break :lookup resolved;
        };
        if (target != .vector) return error.MissingCommittedVectorPayload;
        switch (target.vector) {
            .wal => |*value| {
                if (value.dims != ref.dims or value.encoding == .artifact_reference) return error.InvalidVectorReference;
                value.source_sequence = ref.source_sequence;
                value.revision = ref.revision;
            },
            .block => |*block| {
                if (block.location.dims != ref.dims or block.location.encoding == .artifact_reference) return error.InvalidVectorReference;
                block.owner = source;
                block.location.source_sequence = ref.source_sequence;
                block.location.revision = ref.revision;
            },
        }
        if (redirect) target.vector = source.sharedPayload(target.vector, redirects);
        if (builtin.is_test) if (frozen_payload_aliases) |aliases| {
            target.vector = try aliases.bind(source, target.vector);
        };
        // Only a resolved immutable float32 payload can lend bytes for
        // the lifetime of this generation. Never lend WAL or decoder scratch.
        if (digest) |out| {
            if (target.vector == .block) {
                const loc = target.vector.block.location;
                if (loc.encoding == .float32 and loc.scale == 1 and loc.dims == ref.dims and
                    source.canBorrowBlock(target.vector))
                    out.* = ref.bytes[0..32].*;
            }
        }
        return target;
    }

    /// Collapse an already authenticated reference resolution to a row token.
    /// Tokens belong exclusively to this Opened + external_payloads lease.
    pub fn sourceRow(self: *const Opened, located: LocatedValue) ?member_bindings.Row {
        const source = self.external_payloads orelse return null;
        if (located != .block or located.block.owner != source) return null;
        const block = located.block;
        return .{
            .reader = std.math.cast(u32, block.reader_index) orelse return null,
            .row = std.math.cast(u32, block.location.index_row) orelse return null,
            .source_sequence = block.location.source_sequence,
            .revision = block.location.revision,
        };
    }

    pub fn bindSourceRow(self: *const Opened, row: member_bindings.Row) !LocatedValue {
        const source = self.external_payloads orelse return error.InvalidVectorReference;
        if (row.reader >= source.readers.len) return error.InvalidVectorReference;
        const reader = source.readers[row.reader];
        const found = try reader.locationAt(row.row);
        if (found != .vector or found.vector.encoding == .artifact_reference) return error.InvalidVectorReference;
        var location = found.vector;
        location.source_sequence = row.source_sequence;
        location.revision = row.revision;
        const value: LocatedValue = .{ .block = .{
            .owner = source,
            .reader_index = row.reader,
            .reader_generation = reader.generation,
            .reader_shard_id = reader.shard_id,
            .location = location,
        } };
        if (builtin.is_test) if (frozen_payload_aliases) |aliases| return aliases.bind(source, value);
        return source.sharedPayload(value, null);
    }

    // Only redirect after resolving the logical row and its visibility.
    // Both blocks must have been admitted from the very same image lease.
    // A removed representative (partial compaction) costs a native read.
    fn sharedPayload(self: *const Opened, original: LocatedValue, redirects: ?*usize) LocatedValue {
        if (original != .block) return original;
        const b = original.block;
        const shared = self.blocks[b.reader_index].shared;
        const rows = shared.representatives;
        if (b.location.index_row >= rows.len / 8 or b.location.encoding != .float32) return original;
        const slot = rows[b.location.index_row * 8 ..][0..8];
        const one_based = std.mem.readInt(u32, slot[4..8], .little);
        if (one_based == 0) return original;
        const shard = std.mem.readInt(u32, slot[0..4], .little);
        const i = self.readerIndexForGenerationShard(b.reader_generation, shard) orelse return original;
        const pinned = shared.directory orelse return original;
        const other = self.blocks[i].shared.directory orelse return original;
        if (other.shared != pinned.shared) return original;
        const found = self.readers[i].locationAt(one_based - 1) catch return original;
        if (found != .vector or found.vector.encoding != .float32 or
            found.vector.dims != b.location.dims or found.vector.vector_checksum != b.location.vector_checksum) return original;
        var location = found.vector;
        location.source_sequence = b.location.source_sequence;
        location.revision = b.location.revision;
        if (redirects) |count| count.* += 1;
        return .{ .block = .{
            .owner = b.owner,
            .reader_index = i,
            .reader_generation = b.reader_generation,
            .reader_shard_id = shard,
            .location = location,
        } };
    }

    fn locateRawHashed(
        self: *const Opened,
        key: []const u8,
        hash: u64,
        max_source_sequence: u64,
        expected_revision: ?u64,
    ) !LocatedLookup {
        var saw_revision_mismatch = false;
        if (try self.getWalHashed(key, hash, max_source_sequence)) |record| {
            if (expected_revision == null or expected_revision.? == record.revision) {
                return switch (record.kind) {
                    .upsert, .reference => .{ .vector = .{ .wal = .{
                        .source_sequence = record.source_sequence,
                        .revision = record.revision,
                        .dims = record.dims,
                        .bytes = record.vector_bytes,
                        .encoding = if (record.kind == .reference) .artifact_reference else .float32,
                    } } },
                    .tombstone => .{ .tombstone = .{
                        .source_sequence = record.source_sequence,
                        .revision = record.revision,
                    } },
                    else => unreachable,
                };
            }
            saw_revision_mismatch = true;
        }
        if (self.source_directory) |directory| if (directory.get(key)) |hint| {
            if (self.readerIndexForGenerationShard(hint.generation, hint.shard)) |reader_index| {
                const found = try self.readers[reader_index].locateHashed(key, hash, max_source_sequence, expected_revision);
                if (found == .vector) return .{ .vector = .{ .block = .{
                    .reader_index = reader_index,
                    .reader_generation = hint.generation,
                    .reader_shard_id = hint.shard,
                    .location = found.vector,
                } } };
            }
        };
        const manifest = self.store.manifest orelse return .missing;
        const target_shard: u32 = @intCast(hash & (@as(u64, manifest.shard_count) - 1));
        const shard_start = self.shard_offsets[target_shard];
        var order_pos = self.shard_offsets[target_shard + 1];
        const membership = if (self.shared_catalog) |c| c.membership else null;
        while (order_pos > shard_start) {
            order_pos -= 1;
            const reader_index = self.reader_order[order_pos];
            if (membership) |filter| if (!filter.mayContain(reader_index, hash)) continue;
            const reader = self.readers[reader_index];
            const found = try reader.locateHashed(key, hash, max_source_sequence, null);
            switch (found) {
                .missing => {},
                .tombstone => |value| {
                    if (expected_revision == null or expected_revision.? == value.revision)
                        return .{ .tombstone = value };
                    saw_revision_mismatch = true;
                },
                .vector => |location| {
                    if (expected_revision != null and expected_revision.? != location.revision) {
                        saw_revision_mismatch = true;
                        continue;
                    }
                    return .{ .vector = .{ .block = .{
                        .reader_index = reader_index,
                        .reader_generation = reader.generation,
                        .reader_shard_id = reader.shard_id,
                        .location = location,
                    } } };
                },
            }
        }
        if (saw_revision_mismatch) return error.VectorBlockRevisionMismatch;
        return .missing;
    }

    /// Reads and verifies only the compact candidate plane.
    pub fn readProjectionInto(
        self: *const Opened,
        located: LocatedValue,
        scratch: []u8,
    ) anyerror!vector_block.Value {
        if (located == .block) {
            if (located.block.owner) |owner| {
                if (owner != self) return owner.readProjectionInto(located, scratch);
            }
        }
        return switch (located) {
            .wal => |value| value,
            .block => |block| blk: {
                const reader = try self.readerForLocated(block.reader_index, block.reader_generation, block.reader_shard_id);
                _ = reader;
                if (scratch.len < block.location.vector_len) return error.BufferTooSmall;
                const vector_bytes = scratch[0..block.location.vector_len];
                try self.blocks[block.reader_index].readAllAt(vector_bytes, block.location.vector_offset);
                break :blk try block.location.projectionValueFromPayload(vector_bytes);
            },
        };
    }

    fn runProjectionRead(self: *const Opened, request: *ProjectionReadRequest) std.Io.Cancelable!void {
        if (request.borrowed) return;
        request.value = self.readProjectionInto(request.located, request.scratch) catch |err| {
            request.err = err;
            return;
        };
    }

    /// Starts unrelated immutable payload reads together on Antfly's shared
    /// I/O runtime. Runtimes without concurrent support transparently retain
    /// scalar behavior; cancellation still joins every issued operation before
    /// the caller may release generation-owned descriptors or scratch memory.
    pub fn readProjectionsIntoBatch(
        self: *const Opened,
        io: ?std.Io,
        requests: []ProjectionReadRequest,
    ) !ReadBatchStats {
        // Ordinary callers may reuse request descriptors between batches.
        for (requests) |*request| request.borrowed = false;
        return self.readProjectionBatchImpl(io, requests);
    }

    pub fn readProjectionsIntoBatchBorrowed(
        self: *const Opened,
        io: ?std.Io,
        requests: []ProjectionReadRequest,
        scope: *ProjectionBorrowScope,
        alloc: Allocator,
    ) !ReadBatchStats {
        for (requests) |*request| {
            request.borrowed = false;
            request.value = null;
            request.err = null;
        }
        if (self.resource_manager) |manager| if (manager.dense_projection_borrow_enabled) {
            if (manager.projectionPageCache()) |cache| for (requests) |*request| {
                const item = (self.projectionPageItem(request) catch continue) orelse continue;
                var lease = cache.borrow(item.block.shared.identity, item.page, item.location.vector_offset - item.page, item.location.vector_len) orelse continue;
                const value = item.location.projectionValueFromPayload(lease.bytes) catch {
                    lease.deinit();
                    continue;
                };
                scope.leases.append(alloc, lease) catch {
                    lease.deinit();
                    continue;
                };
                request.value = value;
                request.borrowed = true;
            };
        };
        return self.readProjectionBatchImpl(io, requests);
    }

    fn readProjectionBatchImpl(self: *const Opened, io: ?std.Io, requests: []ProjectionReadRequest) !ReadBatchStats {
        if (self.resource_manager) |manager| if (manager.dense_projection_trace_enabled)
            @import("projection_read_trace.zig").record(self, requests);
        if (self.resource_manager) |manager| if (manager.dense_projection_pages_enabled) {
            // Charge bounded grouping metadata and every possible worker page
            // before entering that stack frame. Budget rejection preserves
            // the established scalar/vector-read path instead of failing queries.
            const scratch_bytes = 256 * (@sizeOf(ProjectionPageItem) + @sizeOf(ProjectionPageGroup)) + positional_read_wave * resource_manager_mod.ProjectionPageCache.page_size;
            if (manager.reserveImmediate(.dense_search_working_set, scratch_bytes)) |reservation| {
                var owned = reservation;
                defer owned.release();
                return self.readProjectionPages(io, requests, manager);
            } else |_| {}
        };
        try runPositionalReadBatch(ProjectionReadRequest, self, io, requests, runProjectionRead, self.resource_manager);
        var stats: ReadBatchStats = .{};
        for (requests) |request| {
            if (request.borrowed) {
                stats.cache_hits += 1;
                continue;
            }
            switch (request.located) {
                .wal => {},
                .block => |block| {
                    stats.physical_reads += 1;
                    stats.physical_bytes +|= block.location.vector_len;
                },
            }
        }
        return stats;
    }

    const ProjectionPageItem = struct {
        request: *ProjectionReadRequest,
        block: RetainedBlock,
        location: vector_block.ValueLocation,
        page: usize,
        fn less(_: void, a: @This(), b: @This()) bool {
            if (a.block.shared.identity != b.block.shared.identity) return a.block.shared.identity < b.block.shared.identity;
            return a.location.vector_offset < b.location.vector_offset;
        }
    };

    const ProjectionPageGroup = struct {
        items: []ProjectionPageItem = &.{},
        cache: ?*resource_manager_mod.ProjectionPageCache.Cache = null,
        fallback: ?*ProjectionReadRequest = null,
        stats: ReadBatchStats = .{},
    };

    fn runProjectionPage(self: *const Opened, group: *ProjectionPageGroup) std.Io.Cancelable!void {
        if (group.fallback) |request| {
            try self.runProjectionRead(request);
            if (request.located == .block) {
                group.stats.physical_reads = 1;
                group.stats.physical_bytes = request.located.block.location.vector_len;
            }
            return;
        }
        const first = group.items[0];
        const last = group.items[group.items.len - 1];
        const start = first.location.vector_offset;
        var end = last.location.vector_offset + last.location.vector_len;
        // Duplicate offsets can have differently sized destinations in invalid
        // input. Never let one malformed sibling shorten another's range.
        for (group.items) |item| end = @max(end, item.location.vector_offset + item.location.vector_len);
        var page: [resource_manager_mod.ProjectionPageCache.page_size]u8 = undefined;
        const result = if (group.cache) |cache| cache.copy(first.block.shared.identity, first.page, start - first.page, page[0 .. end - start]) else .miss;
        var origin = start;
        if (result != .hit) {
            const fill = result == .admit or group.items.len > 1;
            origin = if (fill) first.page else start;
            const read_end = if (fill) @min(first.block.len(), first.page + page.len) else end;
            first.block.readAllAt(page[0 .. read_end - origin], origin) catch |err| {
                for (group.items) |item| item.request.err = err;
                return;
            };
            group.stats.physical_reads = 1;
            group.stats.physical_bytes = read_end - origin;
            if (fill) if (group.cache) |cache| cache.put(first.block.shared.identity, first.page, page[0 .. read_end - origin]);
        } else group.stats.cache_hits = group.items.len;
        for (group.items) |item| {
            const bytes = item.request.scratch[0..item.location.vector_len];
            @memcpy(bytes, page[item.location.vector_offset - origin ..][0..bytes.len]);
            item.request.value = item.location.projectionValueFromPayload(bytes) catch |err| {
                item.request.err = err;
                continue;
            };
        }
    }

    fn projectionPageItem(self: *const Opened, request: *ProjectionReadRequest) !?ProjectionPageItem {
        const located = switch (request.located) {
            .wal => return null,
            .block => |block| block,
        };
        if (located.owner) |owner| if (owner != self) return owner.projectionPageItem(request);
        _ = try self.readerForLocated(located.reader_index, located.reader_generation, located.reader_shard_id);
        const location = located.location;
        if (request.scratch.len < location.vector_len) return error.BufferTooSmall;
        const block = self.blocks[located.reader_index];
        if (location.vector_offset > block.len() or location.vector_len > block.len() - location.vector_offset) return error.EndOfStream;
        const page = location.vector_offset / resource_manager_mod.ProjectionPageCache.page_size * resource_manager_mod.ProjectionPageCache.page_size;
        if (location.vector_len > resource_manager_mod.ProjectionPageCache.page_size - (location.vector_offset - page)) return null;
        return .{ .request = request, .block = block, .location = location, .page = page };
    }

    fn readProjectionPages(self: *const Opened, io: ?std.Io, requests: []ProjectionReadRequest, manager: *resource_manager_mod.ResourceManager) !ReadBatchStats {
        const cache = manager.projectionPageCache();
        var total: ReadBatchStats = .{};
        var begin: usize = 0;
        // Bounded metadata, independent of the configured rerank window. No
        // arena growth or per-vector task allocation is added to the hot path.
        while (begin < requests.len) {
            const end = @min(requests.len, begin + 256);
            var items: [256]ProjectionPageItem = undefined;
            var count: usize = 0;
            var groups: [256]ProjectionPageGroup = undefined;
            var group_count: usize = 0;
            for (requests[begin..end]) |*request| {
                if (request.borrowed) {
                    total.cache_hits += 1;
                    continue;
                }
                request.value = null;
                request.err = null;
                const item = self.projectionPageItem(request) catch |err| {
                    request.err = err;
                    continue;
                };
                if (item) |resolved| {
                    items[count] = resolved;
                    count += 1;
                } else {
                    if (manager.dense_grouped_fallbacks) {
                        groups[group_count] = .{ .fallback = request };
                        group_count += 1;
                        continue;
                    }
                    try self.runProjectionRead(request);
                    if (request.located == .block) {
                        total.physical_reads += 1;
                        total.physical_bytes += request.located.block.location.vector_len;
                    }
                }
            }
            std.mem.sortUnstable(ProjectionPageItem, items[0..count], {}, ProjectionPageItem.less);
            var start: usize = 0;
            while (start < count) {
                var stop = start + 1;
                while (stop < count and items[stop].block.shared == items[start].block.shared and items[stop].page == items[start].page) : (stop += 1) {}
                groups[group_count] = .{ .items = items[start..stop], .cache = cache };
                group_count += 1;
                start = stop;
            }
            try runPositionalReadBatch(ProjectionPageGroup, self, io, groups[0..group_count], runProjectionPage, manager);
            for (groups[0..group_count]) |group| {
                total.physical_reads += group.stats.physical_reads;
                total.physical_bytes += group.stats.physical_bytes;
                total.cache_hits += group.stats.cache_hits;
            }
            begin = end;
        }
        return total;
    }

    /// Returns a zero-copy generation-leased compact view for latency-critical
    /// query scoring. Mapped blocks were admitted with MADV_RANDOM, so this
    /// faults only the vector pages selected by the ANN candidate shell and
    /// leaves ordinary host page pressure free to reclaim them.
    pub fn viewProjection(self: *const Opened, located: LocatedValue) anyerror!LoadedProjection {
        if (located == .block) {
            if (located.block.owner) |owner| {
                if (owner != self) return owner.viewProjection(located);
            }
        }
        return switch (located) {
            .wal => |value| .{ .located = located, .value = value },
            .block => |block| blk: {
                _ = try self.readerForLocated(block.reader_index, block.reader_generation, block.reader_shard_id);
                const vector_bytes = try self.readers[block.reader_index].borrowPayload(block.location.vector_offset, block.location.vector_len);
                break :blk .{
                    .located = located,
                    .value = try block.location.projectionValueFromPayload(vector_bytes),
                };
            },
        };
    }

    /// Binds a projection borrowed from another immutable structure to this
    /// exact-vector generation. Reuse is permitted only when identity lookup,
    /// payload checksum, dimensions, encoding, and quantization metadata all
    /// match the located authoritative record. Callers fall back to reading
    /// the complete exact payload on any mismatch.
    pub fn bindBorrowedProjection(
        self: *const Opened,
        located: LocatedValue,
        bytes: []const u8,
        scale: f32,
        error_norm: f32,
        decoded_norm_lower_bound: f32,
        checksum: u32,
    ) anyerror!LoadedProjection {
        if (located == .block) {
            if (located.block.owner) |owner| {
                if (owner != self) return owner.bindBorrowedProjection(located, bytes, scale, error_norm, decoded_norm_lower_bound, checksum);
            }
        }
        return switch (located) {
            .wal => error.UnsupportedBorrowedVectorProjection,
            .block => |block| blk: {
                _ = try self.readerForLocated(block.reader_index, block.reader_generation, block.reader_shard_id);
                const location = block.location;
                if (location.encoding != .float16 or
                    @as(u32, @bitCast(location.scale)) != @as(u32, @bitCast(scale)) or
                    location.quantization_error_norm == null or
                    @as(u32, @bitCast(location.quantization_error_norm.?)) != @as(u32, @bitCast(error_norm)) or
                    location.decoded_norm_lower_bound == null or
                    @as(u32, @bitCast(location.decoded_norm_lower_bound.?)) != @as(u32, @bitCast(decoded_norm_lower_bound)))
                {
                    return error.VectorBlockProjectionLocationMismatch;
                }
                break :blk .{
                    .located = located,
                    .value = try location.projectionValueFromVerifiedPayload(bytes, checksum),
                };
            },
        };
    }

    /// Reconstructs a generation-local residual handle from an authenticated
    /// posting V5 hint. The posting owns the already-verified float16 bytes;
    /// this method binds them only when the exact-vector lease still contains
    /// the named immutable reader and all projection metadata matches. Any
    /// mismatch is non-authoritative and callers fall back to key lookup.
    pub fn bindPersistedResidualLocation(
        self: *const Opened,
        projection_bytes: []const u8,
        scale: f32,
        error_norm: f32,
        decoded_norm_lower_bound: f32,
        projection_checksum: u32,
        source_sequence: u64,
        hint: vectorindex.types.NativeResidualLocation,
    ) anyerror!LoadedProjection {
        if (self.external_payloads) |source| {
            var projection = try source.bindPersistedResidualLocation(projection_bytes, scale, error_norm, decoded_norm_lower_bound, projection_checksum, source_sequence, hint);
            if (projection.located == .block) projection.located.block.owner = source;
            return projection;
        }
        if (hint.residual_len == 0) return error.VectorBlockProjectionLocationMismatch;
        const index = self.readerIndexForGenerationShard(
            hint.reader_generation,
            hint.reader_shard_id,
        ) orelse return error.VectorBlockLocationGenerationMismatch;
        if (projection_bytes.len % @sizeOf(f16) != 0) return error.VectorBlockProjectionLocationMismatch;
        const projection_dims = projection_bytes.len / @sizeOf(f16);
        const location: vector_block.ValueLocation = .{
            .source_sequence = source_sequence,
            .revision = hint.revision,
            .dims = std.math.cast(u32, projection_dims) orelse return error.VectorBlockProjectionLocationMismatch,
            .encoding = .float16,
            .scale = scale,
            .quantization_error_norm = error_norm,
            .decoded_norm_lower_bound = decoded_norm_lower_bound,
            // The projection payload is owned by the posting generation, so
            // exact completion never reads this offset. Length/checksum still
            // bind it to the shared vector record.
            .vector_offset = 0,
            .vector_len = projection_bytes.len,
            .vector_checksum = projection_checksum,
            .residual_offset = std.math.cast(usize, hint.residual_offset) orelse return error.VectorBlockProjectionLocationMismatch,
            .residual_len = @intCast(hint.residual_len),
            .residual_checksum = hint.residual_checksum,
        };
        return try self.bindBorrowedProjection(
            .{ .block = .{
                .reader_index = index,
                .reader_generation = hint.reader_generation,
                .reader_shard_id = hint.reader_shard_id,
                .location = location,
            } },
            projection_bytes,
            scale,
            error_norm,
            decoded_norm_lower_bound,
            projection_checksum,
        );
    }

    /// Zero-copy authoritative view for callers that did not perform a prior
    /// bounded pass (for example, an ambiguity candidate admitted outside the
    /// original quantized shell).
    pub fn viewExact(self: *const Opened, located: LocatedValue) !vector_block.Value {
        return try self.viewExactFromProjection(try self.viewProjection(located));
    }

    /// Completes a previously validated compact view by touching only its
    /// lossless residual plane. The caller must hold the same Opened lease.
    pub fn viewExactFromProjection(self: *const Opened, projection: LoadedProjection) anyerror!vector_block.Value {
        if (projection.located == .block) {
            if (projection.located.block.owner) |owner| {
                if (owner != self) return owner.viewExactFromProjection(projection);
            }
        }
        return switch (projection.located) {
            .wal => projection.value,
            .block => |block| blk: {
                _ = try self.readerForLocated(block.reader_index, block.reader_generation, block.reader_shard_id);
                const residual_bytes = try self.readers[block.reader_index].borrowPayload(block.location.residual_offset, block.location.residual_len);
                break :blk try block.location.completeProjection(projection.value, residual_bytes);
            },
        };
    }

    /// Reads and verifies the authoritative payload for a previously resolved
    /// location. Float16 entries touch the projection and residual planes;
    /// float32/WAL values have no residual plane.
    pub fn readExactInto(
        self: *const Opened,
        located: LocatedValue,
        scratch: []u8,
    ) anyerror!vector_block.Value {
        if (located == .block) {
            if (located.block.owner) |owner| {
                if (owner != self) return owner.readExactInto(located, scratch);
            }
        }
        return switch (located) {
            .wal => |value| value,
            .block => |block| blk: {
                const reader = try self.readerForLocated(block.reader_index, block.reader_generation, block.reader_shard_id);
                _ = reader;
                const required = try block.location.scratchBytes();
                if (scratch.len < required) return error.BufferTooSmall;
                const vector_bytes = scratch[0..block.location.vector_len];
                const residual_bytes = scratch[block.location.vector_len..required];
                try self.blocks[block.reader_index].readAllAt(vector_bytes, block.location.vector_offset);
                if (residual_bytes.len != 0)
                    try self.blocks[block.reader_index].readAllAt(residual_bytes, block.location.residual_offset);
                break :blk try block.location.valueFromPayload(vector_bytes, residual_bytes);
            },
        };
    }

    // Share the existing reclaimed page budget. Cache only authenticated
    // bytes, never a logical document, version, or pointer into a retired file.
    fn mappedExact(self: *const Opened, request: *ExactReadRequest) !vector_block.Value {
        const block = request.located.block;
        const loc = block.location;
        if (!request.serving or loc.residual_len != 0 or loc.vector_len > request.scratch.len or
            loc.vector_len > resource_manager_mod.ProjectionPageCache.page_size)
            return self.viewExact(request.located);
        const cache = self.resource_manager.?.exactPayloadCache() orelse return self.viewExact(request.located);
        const owner = block.owner orelse self;
        _ = try owner.readerForLocated(block.reader_index, block.reader_generation, block.reader_shard_id);
        const file = owner.blocks[block.reader_index];
        const size = file.bytes().len;
        if (loc.vector_offset > size or loc.vector_len > size - loc.vector_offset or loc.residual_offset > size)
            return error.CorruptedVectorBlock;
        const out = request.scratch[0..loc.vector_len];
        switch (cache.copyExact(file.shared.identity, loc.vector_offset, out)) {
            .hit => {
                const value = try loc.valueFromPayload(out, &.{});
                request.cached = true;
                return value;
            },
            .miss => return self.viewExact(request.located),
            .admit => {
                const value = try self.viewExact(request.located);
                cache.putExact(file.shared.identity, loc.vector_offset, value.bytes);
                return value;
            },
        }
    }

    fn runExactRead(self: *const Opened, request: *ExactReadRequest) std.Io.Cancelable!void {
        request.value = null;
        request.err = null;
        request.cached = false;
        if (self.exactMappedEnabled(request.located)) {
            request.value = self.mappedExact(request) catch |err| {
                request.err = err;
                return;
            };
            return;
        }
        request.value = self.readExactInto(request.located, request.scratch) catch |err| {
            request.err = err;
            return;
        };
    }

    // Mapped dispatch and split hints must agree about the physical
    // owner. Neither may retain bytes from a reusable range buffer.
    fn canBorrowBlock(self: *const Opened, located: LocatedValue) bool {
        const block = located.block;
        const owner = block.owner orelse self;
        if (owner.store.requiresAuthenticatedBlockReads()) return false;
        const reader = owner.readerForLocated(block.reader_index, block.reader_generation, block.reader_shard_id) catch return false;
        return !reader.range_backed;
    }

    fn exactMappedEnabled(self: *const Opened, located: LocatedValue) bool {
        const manager = self.resource_manager orelse return false;
        return manager.dense_exact_mapped and located == .block and located.block.location.encoding == .float32 and self.canBorrowBlock(located);
    }

    // Mapped float32 batches can range from already resident to one fault per
    // vector. Let the dispatcher measure the first reads before adding workers.
    fn adaptiveMappedExactReads(self: *const Opened, requests: []const ExactReadRequest) bool {
        if (requests.len < 2) return false;
        var mapped: usize = 0;
        for (requests) |request| {
            // WAL records already borrow resident bytes from this read view.
            // Their presence must not disable cold-page detection and advice
            // for the mapped portion of a mixed rerank wave.
            if (request.located == .wal) continue;
            if (!self.exactMappedEnabled(request.located)) return false;
            mapped += 1;
        }
        return mapped >= 2;
    }

    fn adviseColdExactReads(self: *const Opened, requests: []const ExactReadRequest) void {
        const manager = self.resource_manager orelse return;
        if (manager.dense_exact_mapped) self.adviseMappedFloat32Reads(requests);
    }

    fn adviseMappedFloat32Reads(self: *const Opened, requests: anytype) void {
        if (comptime builtin.os.tag != .linux) return;
        var advice: ExactPayloadAdvice = .init();
        defer advice.flush();
        var counts: exact_io.Counts = .{};
        const manager = self.resource_manager;
        const shared = if (manager) |m| m.coordinate_exact else false;
        const now = if (shared) readWindowClock({}) else 0;
        for (requests) |*request| {
            if (request.located != .block or request.located.block.location.encoding != .float32) continue;
            const block = request.located.block;
            const owner = block.owner orelse self;
            _ = owner.readerForLocated(block.reader_index, block.reader_generation, block.reader_shard_id) catch continue;
            const retained = owner.blocks[block.reader_index];
            if (retained.shared.payload != .mapped) continue;
            const mapping = retained.shared.payload.mapped.bytes;
            if (@hasField(@TypeOf(request.*), "serving") and request.serving) {
                if (shared) {
                    const offset = block.location.vector_offset;
                    const len = block.location.vector_len;
                    const id = retained.shared.identity;
                    if (manager.?.dense_exact_cache_enabled) {
                        if (manager.?.dense_projection_pages.load(.acquire)) |cache| {
                            if (cache.hasExact(id, offset, len)) {
                                counts.hints_avoided += 1;
                                continue;
                            }
                        }
                    }
                    const range = exactReadAdviceRange(mapping.len, offset, len, advice.page_size) orelse continue;
                    var page = range.start / advice.page_size;
                    var fresh = false;
                    while (page <= (range.end - 1) / advice.page_size) : (page += 1) {
                        if (manager.?.exact_hints.claim(id, page, now)) fresh = true;
                    }
                    if (!fresh) {
                        counts.hints_avoided += 1;
                        continue;
                    }
                }
                counts.hints += 1;
            }
            advice.add(mapping, block.location.vector_offset, block.location.vector_len);
        }
        if (manager) |m| if (m.dense_read_profile) m.exact_meter.add(counts);
    }

    /// Sort complete requests, including their destinations, by retained file
    /// and offset. No payload copy or persistent physical address is introduced.
    pub fn orderExactReadsByLocation(self: *const Opened, requests: []ExactReadRequest) void {
        self.orderPayloadReadsByLocation(ExactReadRequest, requests);
    }

    pub fn orderProjectionReadsByLocation(self: *const Opened, requests: []ProjectionReadRequest) void {
        self.orderPayloadReadsByLocation(ProjectionReadRequest, requests);
    }

    pub fn orderPayloadReadsByLocation(self: *const Opened, comptime Request: type, requests: []Request) void {
        const Order = struct {
            fn lessThan(opened: *const Opened, a: Request, b: Request) bool {
                if (a.located == .wal) return b.located != .wal;
                if (b.located == .wal) return false;
                const left = a.located.block;
                const right = b.located.block;
                const left_owner = @intFromPtr(left.owner orelse opened);
                const right_owner = @intFromPtr(right.owner orelse opened);
                if (left_owner != right_owner) return left_owner < right_owner;
                if (left.reader_index != right.reader_index) return left.reader_index < right.reader_index;
                return left.location.vector_offset < right.location.vector_offset;
            }
        };
        stable_sort.sort(Request, requests, self, Order.lessThan);
    }

    fn measureServingBatch(self: *const Opened, requests: []const ExactReadRequest) void {
        var spans: [256]exact_io.Span = undefined;
        var used: usize = 0;
        var counts: exact_io.Counts = .{};
        for (requests) |request| {
            if (!request.serving) continue;
            if (request.located == .wal) {
                counts.wal += 1;
                continue;
            }
            counts.blocks += 1;
            if (request.cached) {
                counts.cache_hits += 1;
                continue;
            }
            const block = request.located.block;
            const owner = block.owner orelse self;
            // A failed read can be retried from primary storage. Never
            // inspect an unvalidated reader index for the diagnostic.
            if (request.err != null or block.reader_index >= owner.blocks.len) continue;
            spans[used] = .{
                .file = owner.blocks[block.reader_index].shared.identity,
                .offset = block.location.vector_offset,
                .len = block.location.vector_len,
            };
            used += 1;
            if (used == spans.len) {
                counts.measure(&spans, std.heap.pageSize());
                used = 0;
            }
        }
        counts.measure(spans[0..used], std.heap.pageSize());
        self.resource_manager.?.exact_meter.add(counts);
    }

    pub fn readExactIntoBatch(
        self: *const Opened,
        io: ?std.Io,
        requests: []ExactReadRequest,
    ) !ReadBatchStats {
        const SearchIo = @import("benchmark_device_io.zig").SearchIo;
        const previous_phase = if (requests.len != 0) SearchIo.enter(.payload) else null;
        defer if (previous_phase) |phase| {
            _ = SearchIo.enter(phase);
        };
        if (self.resource_manager) |manager| if (manager.dense_projection_trace_enabled)
            @import("projection_read_trace.zig").record(self, requests);
        var stats: ReadBatchStats = .{};
        const profile_reads = if (self.resource_manager) |manager| manager.dense_read_profile else false;
        try runPositionalReadBatchProfiled(ExactReadRequest, self, io, requests, runExactRead, self.resource_manager, if (profile_reads) &stats.dispatch else null);
        if (profile_reads) self.measureServingBatch(requests);
        for (requests) |request| switch (request.located) {
            .wal => {},
            .block => |block| {
                if (self.exactMappedEnabled(request.located)) {
                    if (request.cached) {
                        stats.cache_hits += 1;
                        continue;
                    }
                    // Mapped accesses can fault. These count requested views,
                    // not resident-cache hits or measured device I/O.
                    if (profile_reads) {
                        stats.dispatch.mapped_requests += 1;
                        stats.dispatch.mapped_bytes += block.location.vector_len;
                    }
                    continue;
                }
                stats.physical_reads += @as(u64, 1) + @intFromBool(block.location.residual_len != 0);
                stats.physical_bytes +|= block.location.vector_len +| block.location.residual_len;
            },
        };
        return stats;
    }

    /// Reads only the exact residual for a compact projection already fetched
    /// and validated by the same query. This preserves positional-I/O RSS
    /// behavior without paying a second projection read at exact completion.
    pub fn readExactResidualInto(
        self: *const Opened,
        projection: LoadedProjection,
        residual_scratch: []u8,
    ) anyerror!vector_block.Value {
        if (projection.located == .block) {
            if (projection.located.block.owner) |owner| {
                if (owner != self) return owner.readExactResidualInto(projection, residual_scratch);
            }
        }
        return switch (projection.located) {
            .wal => projection.value,
            .block => |block| blk: {
                _ = try self.readerForLocated(block.reader_index, block.reader_generation, block.reader_shard_id);
                if (residual_scratch.len < block.location.residual_len) return error.BufferTooSmall;
                const residual_bytes = residual_scratch[0..block.location.residual_len];
                if (residual_bytes.len != 0)
                    try self.blocks[block.reader_index].readAllAt(residual_bytes, block.location.residual_offset);
                break :blk try block.location.completeProjection(projection.value, residual_bytes);
            },
        };
    }

    fn runResidualRead(self: *const Opened, request: *ResidualReadRequest) std.Io.Cancelable!void {
        request.value = self.readExactResidualInto(request.projection, request.scratch) catch |err| {
            request.err = err;
            return;
        };
    }

    pub fn readExactResidualsIntoBatch(
        self: *const Opened,
        io: ?std.Io,
        requests: []ResidualReadRequest,
    ) !ReadBatchStats {
        try runPositionalReadBatch(ResidualReadRequest, self, io, requests, runResidualRead, self.resource_manager);
        var stats: ReadBatchStats = .{};
        for (requests) |request| switch (request.projection.located) {
            .wal => {},
            .block => |block| if (block.location.residual_len != 0) {
                stats.physical_reads += 1;
                stats.physical_bytes +|= block.location.residual_len;
            },
        };
        return stats;
    }

    fn readerForLocated(
        self: *const Opened,
        reader_index: usize,
        reader_generation: u64,
        reader_shard_id: u32,
    ) !vector_block.Reader {
        if (reader_index >= self.readers.len or reader_index >= self.blocks.len)
            return error.VectorBlockLocationGenerationMismatch;
        const reader = self.readers[reader_index];
        if (reader.generation != reader_generation or reader.shard_id != reader_shard_id)
            return error.VectorBlockLocationGenerationMismatch;
        return reader;
    }

    /// Manifest order is generation-ascending within each shard. Directory
    /// hints stay logarithmic even with long append-only source chains.
    fn readerIndexForGenerationShard(
        self: *const Opened,
        reader_generation: u64,
        reader_shard_id: u32,
    ) ?usize {
        const manifest = self.store.manifest orelse return null;
        if (reader_shard_id >= manifest.shard_count) return null;
        const shard: usize = @intCast(reader_shard_id);
        var lo = self.shard_offsets[shard];
        var hi = self.shard_offsets[shard + 1];
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            const index = self.reader_order[mid];
            const generation = self.readers[index].generation;
            if (generation == reader_generation) return index;
            if (generation < reader_generation) lo = mid + 1 else hi = mid;
        }
        return null;
    }

    fn getWalHashed(self: *const Opened, key: []const u8, hash: u64, max_source_sequence: u64) !?vector_wal.Record {
        if (self.wal_tree_initialized) return wal_view.Node.lookup(self.wal_tree, key, hash, max_source_sequence);
        var lo: usize = 0;
        var hi = self.wal_order.items.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            const record = self.wal.records.items[self.wal_order.items[mid]];
            if (compareWalKey(record, hash, key) == .lt) lo = mid + 1 else hi = mid;
        }
        var selected: ?vector_wal.Record = null;
        var pos = lo;
        while (pos < self.wal_order.items.len) : (pos += 1) {
            const record = self.wal.records.items[self.wal_order.items[pos]];
            if (compareWalKey(record, hash, key) != .eq) break;
            if (record.source_sequence > max_source_sequence) break;
            selected = record;
        }
        return selected;
    }
};

fn runPositionalReadBatch(
    comptime Request: type,
    context: anytype,
    maybe_io: ?std.Io,
    requests: []Request,
    comptime run: anytype,
    resource_manager: ?*resource_manager_mod.ResourceManager,
) !void {
    return runPositionalReadBatchProfiled(Request, context, maybe_io, requests, run, resource_manager, null);
}

// Limit speculative I/O to the requested float32 payload and at most two
// OS pages per candidate. All bounds and checksums are rechecked by viewExact.
// Coalesce only pages already requested within the dispatched 16-vector
// wave. In particular, never bridge a sparse gap or a mapping boundary.
/// Time bounded groups of already located exact payload reads. Keep a warm
/// wave inline and issue advice only after a slow group with useful work left.
/// Construct a new window after sorting each wave, excluding location and sort.
pub const MappedPayloadWindow = struct {
    last_start_ns: u64 = 0,
    last_count: usize = 0,
    advised_windows: usize = 0,

    pub fn end(self: *@This(), opened: *const Opened, requests: anytype, start: usize) usize {
        if (comptime builtin.os.tag != .linux) return requests.len;
        if (opened.resource_manager) |manager| if (!manager.dense_read_cold_advice) return requests.len;
        const remaining = requests.len - start;
        if (remaining <= 2) return requests.len;
        const next = self.plan(remaining, readWindowClock({}));
        if (next.advise) opened.adviseMappedFloat32Reads(requests[start..][0..next.count]);
        return start + next.count;
    }

    pub fn plan(self: *@This(), remaining: usize, now: u64) struct { count: usize, advise: bool } {
        const cold = self.advised_windows > 0 or (self.last_count != 0 and
            adaptiveReadWorkers(remaining, (now -| self.last_start_ns) / self.last_count) > 1);
        const count = @min(remaining, if (self.last_count == 0) @as(usize, 2) else 16);
        if (cold) self.advised_windows += 1;
        self.last_start_ns = now;
        self.last_count = count;
        return .{ .count = count, .advise = cold };
    }
};

// Experimental bulk split planner. Never change a mapping's policy for
// other readers. Advice covers only small reference files, on repeated
// cold matrix lookups, bounded per wave and per apply.
pub const SplitReferenceAdvice = struct {
    const wave_limit = 8 * 1024 * 1024;
    const apply_limit = 256 * 1024 * 1024;
    next: usize = 0,
    issued: usize = 0,
    cold_rows: usize = 0,

    pub fn observe(self: *@This(), count: usize, elapsed: u64) void {
        if (count != 0 and elapsed / count >= 100 * std.time.ns_per_us) self.cold_rows +|= count;
    }

    fn allowance(self: @This()) usize {
        if (self.cold_rows < 512) return 0;
        return @min(wave_limit, apply_limit - self.issued);
    }

    pub fn submit(self: *@This(), refs: *const Opened) void {
        if (comptime builtin.os.tag != .linux) return;
        if (refs.resource_manager) |manager| if (!manager.dense_read_cold_advice) return;
        var left = self.allowance();
        // Keep only a numeric cursor. Use the current lease for every
        // lookup and never retain a mapping beyond the load.
        const end = @min(refs.blocks.len, self.next +| 128);
        while (left > 0 and self.next < end) : (self.next += 1) {
            if (refs.readers[self.next].encoding != .artifact_reference) continue;
            const payload = refs.blocks[self.next].shared.payload;
            if (payload != .mapped) continue;
            const map = payload.mapped.bytes;
            const size = std.mem.alignForward(usize, map.len, std.heap.pageSize());
            if (size > wave_limit) continue;
            if (size > left) break;
            std.posix.madvise(map.ptr, map.len, std.posix.MADV.WILLNEED) catch continue;
            self.issued += size;
            left -= size;
        }
    }
};

test "retained split matrix native lookup benchmark limits speculative reference reads" {
    var advice: SplitReferenceAdvice = .{};
    advice.observe(11717, 24 * std.time.ns_per_ms);
    advice.observe(166, 5 * std.time.ns_per_s);
    try std.testing.expectEqual(0, advice.allowance());
    advice.observe(346, std.time.ns_per_s);
    try std.testing.expectEqual(SplitReferenceAdvice.wave_limit, advice.allowance());
    advice.issued = SplitReferenceAdvice.apply_limit - 4096;
    try std.testing.expectEqual(4096, advice.allowance());
    advice.issued += 4096;
    try std.testing.expectEqual(0, advice.allowance());
}

test "retained split matrix native lookup benchmark activates advice after a warm prefix" {
    var state: MappedPayloadWindow = .{};
    const probe = state.plan(64, 100);
    try std.testing.expectEqual(@as(usize, 2), probe.count);
    try std.testing.expect(!probe.advise);
    try std.testing.expect(!state.plan(62, 2_100).advise);
    const cold = state.plan(46, 162_100);
    try std.testing.expect(cold.advise);
    try std.testing.expectEqual(@as(usize, 16), cold.count);
    try std.testing.expect(state.plan(30, 163_100).advise);
    try std.testing.expectEqual(@as(usize, 14), state.plan(14, 164_100).count);
    try std.testing.expectEqual(@as(usize, 3), state.advised_windows);
}

/// Shared by the native loader and the cold-payload diagnostic. All
/// mappings must stay pinned through flush. Hints never bridge a page gap.
pub const ExactPayloadAdvice = struct {
    pending: ?ExactAdviceExtent = null,
    page_size: usize,

    pub fn init() @This() {
        return .{ .page_size = std.heap.pageSize() };
    }

    pub fn add(self: *@This(), mapping: []const u8, offset: usize, len: usize) void {
        const range = exactReadAdviceRange(mapping.len, offset, len, self.page_size) orelse return;
        const next: ExactAdviceExtent = .{
            .base = mapping.ptr,
            .start = range.start,
            .end = @min(mapping.len, std.mem.alignForward(usize, range.end, self.page_size)),
        };
        if (self.pending) |*extent| {
            if (extent.merge(next)) return;
            extent.submit();
        }
        self.pending = next;
    }

    pub fn flush(self: *@This()) void {
        if (self.pending) |extent| extent.submit();
        self.pending = null;
    }
};

const ExactAdviceExtent = struct {
    base: [*]const u8,
    start: usize,
    end: usize,

    fn merge(self: *@This(), next: @This()) bool {
        if (self.base != next.base or next.start > self.end or next.end < self.start) return false;
        self.start = @min(self.start, next.start);
        self.end = @max(self.end, next.end);
        return true;
    }

    fn submit(self: @This()) void {
        std.posix.madvise(@alignCast(@constCast(self.base + self.start)), self.end - self.start, std.posix.MADV.WILLNEED) catch {};
    }
};

test "cold exact advice merges adjacent pages without reading gaps or crossing files" {
    const base = "first".ptr;
    var extent: ExactAdviceExtent = .{ .base = base, .start = 4096, .end = 8192 };
    try std.testing.expect(extent.merge(.{ .base = base, .start = 8192, .end = 12288 }));
    try std.testing.expect(extent.merge(.{ .base = base, .start = 0, .end = 8192 }));
    try std.testing.expect(!extent.merge(.{ .base = base, .start = 16384, .end = 20480 }));
    try std.testing.expect(!extent.merge(.{ .base = "second".ptr, .start = 4096, .end = 8192 }));
    try std.testing.expectEqual(@as(usize, 0), extent.start);
    try std.testing.expectEqual(@as(usize, 12288), extent.end);
}

fn exactReadAdviceRange(bytes: usize, offset: usize, len: usize, page_size: usize) ?struct { start: usize, end: usize } {
    if (len == 0 or offset > bytes or len > bytes - offset) return null;
    const start = std.mem.alignBackward(usize, offset, page_size);
    const end = offset + len;
    if (end - start > 2 * page_size) return null;
    return .{ .start = start, .end = end };
}

test {
    _ = @import("posting_directory_reads_bench.zig");
}

test "cold mapped exact candidate latency benchmark" {
    if (comptime builtin.os.tag != .linux) return error.SkipZigTest;
    if (!@import("dense_perf_experiments.zig").enabled("ANTFLY_BENCH_DENSE_COLD_READS")) return error.SkipZigTest;
    const a = std.heap.smp_allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    var disk = try lsm_backend.NativeStorage.init(a, .threaded);
    defer disk.deinit();
    const rows = 16384;
    const Directory = @import("vector_member_directory.zig").Directory;
    const locality = if (std.c.getenv("ANTFLY_BENCH_DENSE_LOCALITY")) |name| std.mem.span(name) else "";
    const posting_order = std.mem.eql(u8, locality, "posting");
    if (locality.len != 0 and !posting_order and !std.mem.eql(u8, locality, "member")) return error.InvalidBenchmarkLayout;
    const Layout = struct {
        // 128 lists of 128 members. Transposition is its own inverse.
        fn transpose(row: usize) usize {
            return row % 128 * 128 + row / 128;
        }
    };
    const build_start = readWindowClock({});
    {
        var store = try Store.open(a, disk.storage(), path);
        defer store.deinit();
        var writer = try vector_block.Writer.initWithEncoding(a, 1, 0, 1, rows, .float32);
        defer writer.deinit();
        var coords: [768]f32 = undefined;
        for (0..rows) |i| {
            const member = if (posting_order) Layout.transpose(i) else i;
            for (&coords, 0..) |*v, j| v.* = @floatFromInt(member + j);
            try writer.appendVector("candidate", i + 1, member + 1, &coords);
        }
        const bytes = try writer.build();
        defer a.free(bytes);
        store.covered_source_sequence = rows;
        try store.publishGeneration(1, rows, &.{.{ .shard_id = 0, .bytes = bytes }}, true);
    }
    const build_ns = readWindowClock({}) - build_start;
    const open_start = readWindowClock({});
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(a);
    manager.dense_exact_mapped = true;
    var opened = try Store.openWithBlocks(a, disk.storage(), path);
    defer opened.deinit();
    opened.resource_manager = &manager;
    var runtime = std.Io.Threaded.init(a, .{ .concurrent_limit = .limited(4) });
    defer runtime.deinit();
    const file_path = try opened.store.blockPathAlloc(1, 0);
    defer a.free(file_path);
    const file = try std.Io.Dir.cwd().openFile(io, file_path, .{});
    defer file.close(io);
    const open_ns = readWindowClock({}) - open_start;
    const concurrent = @import("dense_perf_experiments.zig").enabled("ANTFLY_BENCH_DENSE_COLD_CONCURRENT");
    const clients: usize = if (concurrent) 8 else 1;
    // Fixture-only comparison of persisted member references in the candidate
    // stream versus a second immutable, ID-keyed metadata lookup. Both read
    // real exact vectors and group each wave by physical block location.
    const ReferenceFile = struct {
        file: std.Io.File,
        map: []align(std.heap.page_size_min) u8,
        fn create(dir: std.Io.Dir, name: []const u8, bytes: []const u8) !@This() {
            const f = try dir.createFile(std.testing.io, name, .{ .read = true });
            errdefer f.close(std.testing.io);
            try f.writeStreamingAll(std.testing.io, bytes);
            try f.sync(std.testing.io);
            const m = try std.posix.mmap(null, bytes.len, .{ .READ = true }, .{ .TYPE = .SHARED }, f.handle, 0);
            return .{ .file = f, .map = m };
        }
        fn evict(self: @This()) !void {
            try std.posix.madvise(self.map.ptr, self.map.len, std.posix.MADV.DONTNEED);
            try std.testing.expectEqual(@as(usize, 0), std.os.linux.fadvise(self.file.handle, 0, 0, std.os.linux.POSIX_FADV.DONTNEED));
        }
        fn close(self: @This()) void {
            std.posix.munmap(self.map);
            self.file.close(std.testing.io);
        }
        fn record(row: usize, physical: usize) [24]u8 {
            var r: [24]u8 = undefined;
            std.mem.writeInt(u64, r[0..8], row + 1, .little);
            std.mem.writeInt(u64, r[8..16], 1, .little);
            std.mem.writeInt(u32, r[16..20], 0, .little);
            std.mem.writeInt(u32, r[20..24], @intCast(physical), .little);
            return r;
        }
    };
    const Query = struct {
        requests: [709]ExactReadRequest,
        candidate_bytes: []const u8 = &.{},
        separate: ?*vectorindex.hbc_vector_directory.Reader = null,
        compact: ?Directory = null,
        count: usize = 709,
        elapsed_ns: u64 = 0,
        failure: ?anyerror = null,

        fn run(self: *@This(), snapshot: *const Opened, read_io: std.Io, gate: *std.Io.Event, ready: *std.atomic.Value(usize), dispatch_io: std.Io) void {
            _ = ready.fetchAdd(1, .release);
            gate.waitUncancelable(dispatch_io);
            self.execute(snapshot, read_io);
        }

        fn execute(self: *@This(), snapshot: *const Opened, read_io: std.Io) void {
            const start = readWindowClock({});
            self.read(snapshot, read_io) catch |err| {
                self.failure = err;
            };
            self.elapsed_ns = readWindowClock({}) - start;
        }

        fn read(self: *@This(), snapshot: *const Opened, read_io: std.Io) !void {
            var count: usize = 0;
            while (count < self.count) {
                const end = @min(count + 128, self.count);
                if (self.candidate_bytes.len != 0) {
                    // Use the sorted batch resolver used by production for misses.
                    const Order = struct {
                        member: u64,
                        slot: usize,
                        fn less(_: void, lhs: @This(), rhs: @This()) bool {
                            return lhs.member < rhs.member;
                        }
                    };
                    var restored: [128]?[]const u8 = undefined;
                    if (self.separate) |directory| {
                        var order: [128]Order = undefined;
                        const n = end - count;
                        for (order[0..n], 0..) |*row, i| row.* = .{
                            .member = std.mem.readInt(u64, self.candidate_bytes[(count + i) * 8 ..][0..8], .little),
                            .slot = i,
                        };
                        std.mem.sort(Order, order[0..n], {}, Order.less);
                        var ids: [128]u64 = undefined;
                        var values: [128]?[]const u8 = undefined;
                        for (order[0..n], 0..) |row, i| ids[i] = row.member;
                        try directory.getManySorted(.metadata, ids[0..n], values[0..n]);
                        for (order[0..n], values[0..n]) |row, value| restored[row.slot] = value;
                    }
                    for (self.requests[count..end], count..) |*request, i| {
                        const stride: usize = if (self.separate == null and self.compact == null) 24 else 8;
                        const candidate = self.candidate_bytes[i * stride ..][0..stride];
                        const member = std.mem.readInt(u64, candidate[0..8], .little);
                        const row = if (self.compact) |plane| compact: {
                            const loc = plane.lookup(1, snapshot.readers[0].generation, member) orelse return error.MissingCandidate;
                            if (loc.reader != 0) return error.StaleCandidateReference;
                            break :compact loc.row;
                        } else ref_row: {
                            const ref = if (self.separate != null) restored[i - count] orelse return error.MissingCandidate else candidate;
                            if (ref.len != 24 or std.mem.readInt(u64, ref[0..8], .little) != member or
                                std.mem.readInt(u64, ref[8..16], .little) != snapshot.readers[0].generation or
                                std.mem.readInt(u32, ref[16..20], .little) != snapshot.readers[0].shard_id) return error.StaleCandidateReference;
                            break :ref_row std.mem.readInt(u32, ref[20..24], .little);
                        };
                        const found = try snapshot.readers[0].locationAt(row);
                        if (found != .vector or found.vector.revision != member) return error.WrongCandidateReference;
                        request.* = .{ .located = .{ .block = .{ .reader_index = 0, .reader_generation = snapshot.readers[0].generation, .reader_shard_id = snapshot.readers[0].shard_id, .location = found.vector } }, .result_position = member - 1, .scratch = &.{} };
                    }
                }
                if (self.candidate_bytes.len != 0) snapshot.orderExactReadsByLocation(self.requests[count..end]);
                _ = try snapshot.readExactIntoBatch(read_io, self.requests[count..end]);
                count = end;
            }
        }
    };
    const queries = try a.alloc(Query, clients);
    defer a.free(queries);
    const mixed = @import("dense_perf_experiments.zig").enabled("ANTFLY_BENCH_DENSE_MIXED_WAL");
    const wal_stride = 25;
    const wal_rows = if (mixed) queries.len * ((709 + wal_stride - 1) / wal_stride) else 0;
    const resident = try a.alloc([768]f32, wal_rows);
    defer a.free(resident);
    var wal_index: usize = 0;
    var rng: u32 = 41295;
    for (queries, 0..) |*query, client| {
        query.* = .{ .requests = undefined };
        for (&query.requests, 0..) |*request, i| {
            rng = rng *% 1664525 +% 1013904223;
            // Six nearby lists per caller, with overlap between neighboring callers.
            const row = if (locality.len == 0) (rng >> 8) % rows else Layout.transpose((client * 512 + i) % rows);
            const physical = if (posting_order) Layout.transpose(row) else row;
            if (mixed and i % wal_stride == 0) {
                const components = &resident[wal_index];
                wal_index += 1;
                for (components, 0..) |*component, column| component.* = @floatFromInt(row + column);
                request.* = .{ .located = .{ .wal = .{
                    .source_sequence = row + 1,
                    .revision = row + 1,
                    .dims = 768,
                    .bytes = std.mem.sliceAsBytes(components),
                } }, .result_position = row, .scratch = &.{} };
                continue;
            }
            request.* = .{ .located = .{ .block = .{
                .reader_index = 0,
                .reader_generation = 1,
                .reader_shard_id = 0,
                .location = (try opened.readers[0].locationAt(physical)).vector,
            } }, .result_position = row, .scratch = &.{} };
        }
        if (mixed) {
            var start: usize = 0;
            while (start < query.requests.len) : (start += 128)
                opened.orderExactReadsByLocation(query.requests[start..@min(start + 128, query.requests.len)]);
        }
    }
    const reference_mode = if (std.c.getenv("ANTFLY_BENCH_DENSE_REFERENCE_LAYOUT")) |name| std.mem.span(name) else "";
    const embedded = std.mem.eql(u8, reference_mode, "embedded");
    var candidates: ?ReferenceFile = null;
    defer if (candidates) |f| f.close();
    var directory: ?ReferenceFile = null;
    defer if (directory) |f| f.close();
    var metadata: ?vectorindex.hbc_vector_directory.Reader = null;
    defer if (metadata) |*m| m.deinit();
    const compact = std.mem.eql(u8, reference_mode, "compact");
    const plane = try a.alloc(Directory.Location, if (compact) rows else 0);
    defer a.free(plane);
    var locator_open_ns: u64 = 0;
    const directory_start = readWindowClock({});
    if (reference_mode.len != 0) {
        if (mixed or (!embedded and !compact and !std.mem.eql(u8, reference_mode, "separate"))) return error.InvalidBenchmarkLayout;
        if (!embedded and !compact) {
            var writer = try vectorindex.hbc_vector_directory.Writer.init(a);
            defer writer.deinit();
            for (0..rows) |i| try writer.appendRow(i + 1, null, &ReferenceFile.record(i, if (posting_order) Layout.transpose(i) else i));
            const bytes = try writer.build();
            defer a.free(bytes);
            directory = try ReferenceFile.create(tmp.dir, "metadata", bytes);
            metadata = try vectorindex.hbc_vector_directory.Reader.init(a, directory.?.map);
            metadata.?.mapped_checksum_reads = true;
        }
        if (compact) {
            // The publisher emits the member-to-row directory as it assigns
            // physical rows. Charge cold reading and verifying those bytes to
            // opening, before measuring the first query.
            for (0..rows) |physical| {
                const member = if (posting_order) Layout.transpose(physical) else physical;
                plane[member] = .{ .reader = 0, .row = @intCast(physical) };
            }
            const data = std.mem.sliceAsBytes(plane);
            const expected = std.hash.Wyhash.hash(1, data);
            const persisted = try ReferenceFile.create(tmp.dir, "locator", data);
            defer persisted.close();
            try persisted.evict();
            const restore_start = readWindowClock({});
            @memcpy(data, persisted.map);
            if (std.hash.Wyhash.hash(1, data) != expected) return error.InvalidLocatorDirectory;
            locator_open_ns = readWindowClock({}) - restore_start;
        }
        const stride: usize = if (embedded) 24 else 8;
        var records: std.ArrayList(u8) = .empty;
        defer records.deinit(a);
        const sparse = @import("dense_perf_experiments.zig").enabled("ANTFLY_BENCH_DENSE_REFERENCE_SPARSE");
        for (queries) |*query| {
            if (sparse) query.count = 1;
            for (query.requests[0..query.count]) |request| try records.appendSlice(a, ReferenceFile.record(request.result_position, if (posting_order) Layout.transpose(request.result_position) else request.result_position)[0..stride]);
        }
        candidates = try ReferenceFile.create(tmp.dir, "candidates", records.items);
        for (queries, 0..) |*query, i| {
            const length = query.count * stride;
            query.candidate_bytes = candidates.?.map[i * length ..][0..length];
            if (compact) query.compact = Directory.init(1, 1, 1, plane, 128 * 1024) orelse return error.DirectoryBudgetExceeded;
            query.separate = if (metadata) |*m| m else null;
        }
    }
    std.debug.print("DENSE_LAYOUT locality={s} references={s} vector_file_bytes={d} build_ns={d} open_ns={d} locator_and_candidate_build_ns={d} resident_locator_bytes={d} cold_locator_open_ns={d} metadata_file_bytes={d}\n", .{ locality, reference_mode, opened.blocks[0].shared.payload.mapped.bytes.len, build_ns, open_ns, readWindowClock({}) - directory_start, plane.len * @sizeOf(Directory.Location), locator_open_ns, if (directory) |f| f.map.len else plane.len * @sizeOf(Directory.Location) });
    // Separate query callers share the same production helper budget, as
    // concurrent requests to one index do. Only the fixture's mapping is evicted.
    var callers = std.Io.Threaded.init(a, .{ .concurrent_limit = .limited(clients) });
    defer callers.deinit();
    const dispatch_io = callers.io();
    const mapping = opened.blocks[0].shared.payload.mapped.bytes;
    const page_size = std.heap.pageSize();
    const page_users = try a.alloc(u8, std.math.divCeil(usize, mapping.len, page_size) catch unreachable);
    defer a.free(page_users);
    @memset(page_users, 0);
    for (queries, 0..) |*query, qi| {
        for (query.requests[0..query.count]) |*request| {
            if (request.located == .wal) continue;
            const loc = request.located.block.location;
            const first_page = loc.vector_offset / page_size;
            const last_page = (loc.vector_offset + loc.vector_len - 1) / page_size;
            for (page_users[first_page .. last_page + 1]) |*mask| mask.* |= @as(u8, 1) << @intCast(qi);
        }
    }
    var unique_pages: usize = 0;
    var shared_pages: usize = 0;
    var client_pages: usize = 0;
    for (page_users) |mask| {
        const uses = @popCount(mask);
        unique_pages += @intFromBool(uses != 0);
        shared_pages += @intFromBool(uses > 1);
        client_pages += uses;
    }
    std.debug.print("DENSE_FOOTPRINT page_bytes={d} unique_pages={d} shared_by_multiple_clients={d} sum_client_unique_pages={d}\n", .{ page_size, unique_pages, shared_pages, client_pages });
    const Device = @import("benchmark_device_io.zig").Device;
    const paired = concurrent and @import("dense_perf_experiments.zig").enabled("ANTFLY_BENCH_DENSE_COMPARE_CALLERS");
    const serial_modes: []const bool = if (paired) &.{ true, false } else &.{false};
    const compare = !concurrent or @import("dense_perf_experiments.zig").enabled("ANTFLY_BENCH_DENSE_COMPARE_ADVICE");
    const modes: []const bool = if (compare) &.{ false, true, true, false } else &.{true};
    for (modes) |advice| for (serial_modes) |serial| {
        // The original all-mapped policy disabled both adaptive dispatch and
        // advice for each mixed batch. Compare it on the exact same requests.
        manager.dense_read_adaptive = if (mixed and !advice) false else null;
        manager.dense_read_cold_advice = advice;
        try std.posix.madvise(mapping.ptr, mapping.len, std.posix.MADV.DONTNEED);
        try std.testing.expectEqual(@as(usize, 0), std.os.linux.fadvise(file.handle, 0, 0, std.os.linux.POSIX_FADV.DONTNEED));
        if (candidates) |f| try f.evict();
        if (directory) |f| try f.evict();
        for ([_]bool{ false, true }) |warm| {
            var ready = std.atomic.Value(usize).init(0);
            var gate: std.Io.Event = .unset;
            var threads: [8]std.Io.Future(void) = undefined;
            var started: usize = 0;
            {
                defer {
                    gate.set(dispatch_io);
                    for (threads[0..started]) |*task| task.await(dispatch_io);
                }
                if (!serial) for (queries) |*query| {
                    threads[started] = try dispatch_io.concurrent(Query.run, .{ query, &opened, runtime.io(), &gate, &ready, dispatch_io });
                    started += 1;
                };
                while (ready.load(.acquire) != started) try dispatch_io.sleep(.fromMilliseconds(1), .awake);
                const device_before = try Device.sample();
                const before = std.posix.getrusage(std.posix.rusage.SELF);
                const wave_start = readWindowClock({});
                gate.set(dispatch_io);
                if (serial) for (queries) |*query| query.execute(&opened, runtime.io());
                for (threads[0..started]) |*task| task.await(dispatch_io);
                const wave_ns = readWindowClock({}) - wave_start;
                started = 0;
                const after = std.posix.getrusage(std.posix.rusage.SELF);
                if (device_before) |prev| {
                    const next = (try Device.sample()).?;
                    std.debug.print("DENSE_DEVICE serial={} advice={} warm={} reads={d} bytes={d}\n", .{ serial, advice, warm, next.reads - prev.reads, next.bytes - prev.bytes });
                }
                var fastest: u64 = std.math.maxInt(u64);
                var slowest: u64 = 0;
                for (queries, 0..) |*query, query_index| {
                    if (query.failure) |err| return err;
                    fastest = @min(fastest, query.elapsed_ns);
                    slowest = @max(slowest, query.elapsed_ns);
                    for (query.requests[0..query.count]) |*request| {
                        if (request.err) |err| return err;
                        const vector = request.value.?.vectorView().?;
                        try std.testing.expectEqual(@as(usize, 768), vector.len);
                        const target_row = query_index * 512 + 3;
                        var squared_distance: f64 = 0;
                        for (vector, 0..) |component, column| {
                            try std.testing.expectEqual(@as(f32, @floatFromInt(request.result_position + column)), component);
                            const delta = @as(f64, component) - @as(f64, @floatFromInt(target_row + column));
                            squared_distance += delta * delta;
                        }
                        // Every exact L2 score, including ties, must match the
                        // closed-form oracle for this frozen destination slot.
                        const delta = @as(f64, @floatFromInt(request.result_position)) - @as(f64, @floatFromInt(target_row));
                        try std.testing.expectEqual(768 * delta * delta, squared_distance);
                    }
                }
                std.debug.print("DENSE_RESULT advice={} warm={} candidates={d} ns={d} major_faults={d} clients={d} fastest_ns={d} input_blocks={d} serial={} wave_ns={d}\n", .{ advice, warm, queries[0].count, slowest, after.majflt - before.majflt, clients, fastest, after.inblock - before.inblock, serial, wave_ns });
            }
        }
    };
}

test "storage.vector_block_store adaptive reads detect cold pages with bounded exact payload advice" {
    const page = 4096;
    const range = exactReadAdviceRange(3 * page, page - 20, 3072, page).?;
    try std.testing.expectEqual(@as(usize, 0), range.start);
    try std.testing.expectEqual(@as(usize, page - 20 + 3072), range.end);
    try std.testing.expect(exactReadAdviceRange(page, page - 1, 2, page) == null);
    try std.testing.expect(exactReadAdviceRange(3 * page, 0, 2 * page + 1, page) == null);
    try std.testing.expect(exactReadAdviceRange(page, 0, 0, page) == null);
}

fn adaptiveReadWorkers(remaining: usize, per_read_ns: u64) usize {
    // Dispatch has a fixed cost; require both expensive individual reads and
    // enough remaining work to amortize it. The resource manager still admits
    // every helper and the caller always participates.
    return if (remaining >= 2 and per_read_ns >= 8 * std.time.ns_per_us and
        per_read_ns *| remaining >= 40 * std.time.ns_per_us)
        @min(remaining, Opened.positional_read_wave)
    else
        1;
}

// Time every completed window: two resident reads can precede page faults
// elsewhere in a physically ordered batch. Keep the hot path amortized.
fn adaptiveReadPrefix(context: anytype, requests: anytype, comptime run: anytype, comptime now: anytype, stats: ?*ReadDispatchStats, manager: ?*resource_manager_mod.ResourceManager, io: ?std.Io) !usize {
    var completed: usize = 0;
    var window: usize = 2;
    while (completed < requests.len) {
        // Rejoin the lane between windows so warm prefixes cannot starve
        // queued readers. Exclude admission waits from the cold-read probe.
        const Budget = resource_manager_mod.StorageIo;
        var permit = try Budget.acquireFor(manager, Budget.current, io);
        defer permit.release();
        const end = @min(requests.len, completed + window);
        const start = now(context);
        for (requests[completed..end]) |*request| try run(context, request);
        const elapsed = now(context) -| start;
        const count = end - completed;
        completed = end;
        if (stats) |p| {
            p.adaptive_probe_ns += elapsed;
            p.caller_ns += elapsed;
        }
        if (adaptiveReadWorkers(requests.len - completed, elapsed / count) > 1) break;
        window = 16;
    }
    return completed;
}

fn readWindowClock(_: anytype) u64 {
    return @import("antfly_platform").time.monotonicNs();
}

// A device can deliver a burst of cheap reads between stalls. Give
// interactive work a short head start after a slow replay read. Never
// carry delay across batches or charge time spent awaiting a permit.
const ReplayPace = struct {
    until: u64 = 0,
    remaining: u8 = 12,

    fn observe(self: *@This(), before: u64, after: u64) void {
        if (after -| before >= 2 * std.time.ns_per_ms)
            self.until = after +| 100 * std.time.ns_per_ms;
    }

    fn take(self: *@This(), now: u64, active: bool) bool {
        if (!active or now >= self.until or self.remaining == 0) return false;
        self.remaining -= 1;
        return true;
    }

    fn yield(self: *@This(), manager: *resource_manager_mod.ResourceManager, io: std.Io) std.Io.Cancelable!void {
        if (self.until == 0 or self.remaining == 0 or manager.physical_maintenance_stopping.load(.acquire)) return;
        const now = readWindowClock({});
        if (!self.take(now, manager.foreground_query_sessions.load(.acquire) != 0)) return;
        try io.sleep(.fromMilliseconds(8), .awake);
        const next = &manager.storage_io.next_pace_report_ns;
        const previous = next.load(.monotonic);
        if (now >= previous and next.cmpxchgStrong(previous, now +| std.time.ns_per_s, .monotonic, .monotonic) == null and !builtin.is_test)
            std.log.info("dense replay paced delay_ms=8 at_ns={}", .{now});
    }
};

test "storage.vector_block_store replay helper pace expires and caps delay under continuous pressure" {
    var pace: ReplayPace = .{};
    const ms = std.time.ns_per_ms;
    pace.observe(0, ms);
    try std.testing.expect(!pace.take(ms, true));
    pace.observe(ms, 3 * ms);
    try std.testing.expect(!pace.take(4 * ms, false));
    try std.testing.expect(!pace.take(103 * ms, true));
    for (0..20) |i| {
        const t = (110 + 10 * i) * ms;
        pace.observe(t, t + 3 * ms);
        try std.testing.expectEqual(i < 12, pace.take(t + 4 * ms, true));
    }
}

fn runPositionalReadBatchProfiled(
    comptime Request: type,
    context: anytype,
    maybe_io: ?std.Io,
    requests: []Request,
    comptime run: anytype,
    resource_manager: ?*resource_manager_mod.ResourceManager,
    stats: ?*ReadDispatchStats,
) !void {
    const time = @import("antfly_platform").time;
    if (stats) |p| {
        p.batches += @intFromBool(requests.len != 0);
        p.requests += requests.len;
    }
    const IoBudget = resource_manager_mod.StorageIo;
    const io_class = IoBudget.current;
    const selected_io = if (resource_manager) |manager| (if (manager.dense_read_inline) null else maybe_io) else maybe_io;
    const io = selected_io orelse {
        const start = if (stats != null) time.monotonicNs() else 0;
        defer if (stats) |p| {
            p.caller_ns += time.monotonicNs() - start;
        };
        for (requests) |*request| {
            var permit = try IoBudget.acquireFor(resource_manager, io_class, maybe_io);
            defer permit.release();
            try run(context, request);
        }
        return;
    };
    if (requests.len < 2) {
        const start = if (stats != null) time.monotonicNs() else 0;
        defer if (stats) |p| {
            p.caller_ns += time.monotonicNs() - start;
        };
        for (requests) |*request| {
            var permit = try IoBudget.acquireFor(resource_manager, io_class, maybe_io);
            defer permit.release();
            try run(context, request);
        }
        return;
    }

    const adaptive = if (resource_manager) |m|
        m.dense_read_adaptive orelse (Request == ExactReadRequest and context.adaptiveMappedExactReads(requests))
    else
        false;
    const completed = if (adaptive) try adaptiveReadPrefix(context, requests, run, readWindowClock, stats, resource_manager, maybe_io) else 0;
    if (adaptive) {
        if (completed == requests.len) {
            if (stats) |p| p.adaptive_inline_batches += 1;
            return;
        }
        if (stats) |p| p.adaptive_wide_batches += 1;
    }

    // Keep the same bounded physical concurrency without allocating a task
    // per vector or putting a barrier behind every short wave. The caller is
    // one worker, so an unavailable concurrent lane still makes progress.
    const Work = struct {
        context: @TypeOf(context),
        requests: []Request,
        next: std.atomic.Value(usize) = .init(0),
        manager: ?*resource_manager_mod.ResourceManager,
        class: IoBudget.Class,
        control: IoBudget.Request,
        helper_canceled: std.atomic.Value(bool) = .init(false),
        wait_io: std.Io,
        profiled: bool,
        cold_mapped: bool,
        worker_wall_ns: @import("antfly_platform").atomic.Value(u64) = .init(0),
        worker_start_delay_ns: @import("antfly_platform").atomic.Value(u64) = .init(0),

        fn worker(work: *@This(), submitted: u64) std.Io.Cancelable!void {
            defer if (work.manager) |manager| manager.releaseDenseReadTask();
            const start = if (work.profiled) time.monotonicNs() else 0;
            if (work.profiled) _ = work.worker_start_delay_ns.fetchAdd(start - submitted, .monotonic);
            defer if (work.profiled) {
                _ = work.worker_wall_ns.fetchAdd(time.monotonicNs() - start, .monotonic);
            };
            // Group workers may finish with error.Canceled independently
            // of their parent. A claimed slot is not proof of a completed read.
            work.drain(true) catch {
                work.helper_canceled.store(true, .release);
                return error.Canceled;
            };
        }

        fn drain(work: *@This(), comptime helper: bool) std.Io.Cancelable!void {
            const paced = !helper and work.class == .replay and work.manager != null and
                work.manager.?.storage_io.enabled and work.manager.?.storage_io.query_scoped_helpers and work.manager.?.storage_io.pace_cold_replay;
            var pace: ReplayPace = .{};
            const optional = helper and work.class == .replay and work.manager != null and work.manager.?.storage_io.enabled;
            while (true) {
                // An optional replay helper may exit at any boundary. Acquire
                // before claiming a request so the caller can drain every
                // remaining item when a foreground search arrives.
                var permit: IoBudget.Lease = .{};
                if (optional) permit = work.manager.?.tryReplayHelper() orelse return;
                defer permit.release();
                const index = work.next.fetchAdd(1, .monotonic);
                if (index >= work.requests.len) return;
                if (paced) try pace.yield(work.manager.?, work.wait_io);
                if (!optional) permit = try IoBudget.acquireControlled(work.manager, work.class, work.wait_io, work.control);
                if (comptime builtin.os.tag == .linux and Request == ExactReadRequest and @TypeOf(context) == *const Opened) {
                    // Only hint after real reads crossed the adaptive latency
                    // threshold. Hot batches finish inline without system calls.
                    if (work.cold_mapped and index % 16 == 0)
                        work.context.adviseColdExactReads(work.requests[index..][0..@min(16, work.requests.len - index)]);
                }
                const before = if (paced) readWindowClock({}) else 0;
                try run(work.context, &work.requests[index]);
                if (paced) pace.observe(before, readWindowClock({}));
            }
        }
    };
    var work: Work = .{ .control = IoBudget.request, .class = io_class, .wait_io = io, .context = context, .requests = requests[completed..], .manager = resource_manager, .profiled = stats != null, .cold_mapped = adaptive and completed != 0 and resource_manager.?.dense_read_cold_advice };
    var group = std.Io.Group.init;
    // Drain all tasks even if the caller is cancelled while doing its share:
    // request buffers and the stack-owned queue must never escape this call.
    defer group.cancel(io);
    const dispatch_start = if (stats != null) time.monotonicNs() else 0;
    const ceiling: usize = if (resource_manager) |m| (if (m.dense_read_single_helper and !adaptive) 2 else Opened.positional_read_wave) else Opened.positional_read_wave;
    const lane_limit = if (requests.len - completed > 1 and io_class == .replay and resource_manager != null)
        resource_manager.?.replayParallelism()
    else
        std.math.maxInt(usize);
    const workers = @min(requests.len - completed, ceiling, lane_limit);
    for (1..workers) |_| {
        if (resource_manager) |manager| if (!manager.tryAcquireDenseReadTask()) {
            if (stats) |p| p.denied += 1;
            break;
        };
        group.concurrent(io, Work.worker, .{ &work, if (stats != null) time.monotonicNs() else 0 }) catch {
            if (resource_manager) |manager| manager.releaseDenseReadTask();
            if (stats) |p| p.denied += 1;
            break;
        };
        if (stats) |p| p.helpers += 1;
    }
    const caller_start = if (stats != null) time.monotonicNs() else 0;
    if (stats) |p| p.dispatch_ns += caller_start - dispatch_start;
    try work.drain(false);
    const join_start = if (stats != null) time.monotonicNs() else 0;
    if (stats) |p| p.caller_ns += join_start - caller_start;
    try group.await(io);
    if (work.helper_canceled.load(.acquire)) return error.Canceled;
    if (stats) |p| {
        p.join_ns += time.monotonicNs() - join_start;
        p.worker_wall_ns += work.worker_wall_ns.load(.monotonic);
        p.worker_start_delay_ns += work.worker_start_delay_ns.load(.monotonic);
    }
}

test "storage.vector_block_store mapped exact batches validate CRC and retire stale results" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    var store = try Store.open(alloc, memory.storage(), "/mapped-exact");
    defer store.deinit();
    var writer = try vector_block.Writer.initWithEncoding(alloc, 1, 0, 1, 1, .float32);
    defer writer.deinit();
    try writer.appendVector("a", 1, 1, &.{ 2, 3 });
    const bytes = try writer.build();
    defer alloc.free(bytes);
    store.covered_source_sequence = 1;
    try store.publishGeneration(1, 1, &.{.{ .shard_id = 0, .bytes = bytes }}, true);
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(alloc);
    manager.dense_exact_mapped = true;
    manager.dense_read_profile = true;
    var opened = try Store.openWithBlocks(alloc, memory.storage(), "/mapped-exact");
    defer opened.deinit();
    opened.resource_manager = &manager;
    const located = (try opened.locateHashed("a", vector_block.keyHash("a"), 1, 1)).vector;
    var requests = [_]ExactReadRequest{.{ .located = located, .scratch = &.{} }};
    const mapped_pair = [_]ExactReadRequest{ requests[0], requests[0] };
    try std.testing.expect(!opened.adaptiveMappedExactReads(&requests));
    try std.testing.expect(opened.adaptiveMappedExactReads(&mapped_pair));
    const resident = ExactReadRequest{ .located = .{ .wal = .{ .source_sequence = 1, .revision = 1, .bytes = "", .dims = 0 } }, .scratch = &.{} };
    try std.testing.expect(opened.adaptiveMappedExactReads(&.{ resident, requests[0], requests[0] }));
    try std.testing.expect(!opened.adaptiveMappedExactReads(&.{ resident, requests[0] }));
    try std.testing.expect(!opened.adaptiveMappedExactReads(&.{ resident, resident }));
    const stats = try opened.readExactIntoBatch(null, &requests);
    try std.testing.expectEqual(@as(u64, 0), stats.physical_reads);
    try std.testing.expectEqual(@as(u64, 1), stats.dispatch.mapped_requests);
    var decoded: [2]f32 = undefined;
    try std.testing.expectEqualSlices(f32, &.{ 2, 3 }, try requests[0].value.?.decodeExactInto(&decoded));
    // Heap-backed test file permits corruption without modifying an mmap.
    const payload = opened.blocks[0].shared.payload.heap;
    payload[located.block.location.vector_offset] ^= 1;
    _ = try opened.readExactIntoBatch(null, &requests);
    try std.testing.expect(requests[0].err != null);
    try std.testing.expect(requests[0].value == null);
    payload[located.block.location.vector_offset] ^= 1;
    _ = try opened.readExactIntoBatch(null, &requests);
    try std.testing.expect(requests[0].err == null);
    try std.testing.expect(requests[0].value != null);
    manager.dense_exact_cache_enabled = true;
    manager.dense_projection_pages_enabled = false;
    try std.testing.expect(manager.projectionPageCache() == null);
    var scratch: [8]u8 align(4) = undefined;
    requests[0].scratch = &scratch;
    requests[0].serving = true;
    for (0..2) |_| try std.testing.expectEqual(0, (try opened.readExactIntoBatch(null, &requests)).cache_hits);
    requests[0].located.block.location.revision = 7;
    const cached = try opened.readExactIntoBatch(null, &requests);
    try std.testing.expectEqual(1, cached.cache_hits);
    try std.testing.expectEqual(0, cached.dispatch.mapped_requests);
    try std.testing.expectEqual(7, requests[0].value.?.revision);
    try std.testing.expectEqualSlices(f32, &.{ 2, 3 }, try requests[0].value.?.decodeExactInto(&decoded));
    requests[0].located.block.location.vector_checksum ^= 1;
    _ = try opened.readExactIntoBatch(null, &requests);
    try std.testing.expectEqual(error.VectorBlockPayloadChecksumMismatch, requests[0].err.?);
    requests[0].located = located;
    requests[0].located.block.reader_generation += 1;
    _ = try opened.readExactIntoBatch(null, &requests);
    try std.testing.expect(requests[0].err != null and requests[0].value == null);
    requests[0].located = located;
    try std.testing.expect(resource_manager_mod.ProjectionPageCache.Cache.reclaim(manager.exactPayloadCache().?, std.math.maxInt(u64)) > 0);
    try std.testing.expectEqual(0, (try opened.readExactIntoBatch(null, &requests)).cache_hits);
    requests[0].scratch = &.{};
    manager.dense_exact_mapped = false;
    try std.testing.expect(!opened.adaptiveMappedExactReads(&mapped_pair));
    _ = try opened.readExactIntoBatch(null, &requests);
    try std.testing.expectEqual(error.BufferTooSmall, requests[0].err.?);
    try std.testing.expect(requests[0].value == null);
}

test "storage.vector_block_store replay helper scheduled device contention" {
    if (comptime builtin.os.tag != .linux or builtin.single_threaded) return;
    const perf = @import("dense_perf_experiments.zig");
    if (!perf.enabled("ANTFLY_BENCH_REPLAY_DEVICE")) return;
    const Device = @import("benchmark_device_io.zig").Device;
    const Budget = resource_manager_mod.StorageIo;
    const Runner = struct {
        const Request = struct { page: usize, ok: bool = false };
        file: std.Io.File,
        io: std.Io,
        manager: *resource_manager_mod.ResourceManager,
        start: u64,
        replay_ns: u64 = 0,
        helpers: u64 = 0,
        progress: std.atomic.Value(usize) = .init(0),
        latencies: [8]u64 = @splat(0),
        ends: [8]u64 = @splat(0),

        fn read(self: *@This(), req: *Request) std.Io.Cancelable!void {
            var buf: [4096]u8 = undefined;
            const size = self.file.readPositionalAll(self.io, &buf, req.page * 4096) catch return error.Canceled;
            req.ok = !req.ok and size == buf.len and std.mem.readInt(u64, buf[0..8], .little) == req.page;
            if (req.page >= 512) _ = self.progress.fetchAdd(1, .monotonic);
        }

        fn replay(self: *@This()) void {
            Budget.current = .replay;
            for (0..64) |batch| {
                var items: [32]Request = undefined;
                for (&items, 0..) |*item, i| item.* = .{ .page = 512 + ((batch * 32 + i) * 709) % 2048 };
                var stats: ReadDispatchStats = .{};
                runPositionalReadBatchProfiled(Request, self, self.io, &items, read, self.manager, &stats) catch return;
                for (items) |item| if (!item.ok) return;
                self.helpers += stats.helpers;
            }
            self.replay_ns = readWindowClock({}) - self.start;
        }

        fn query(self: *@This(), id: usize) void {
            const due = self.start + id * 500 * std.time.ns_per_ms;
            const delay = due -| readWindowClock({});
            if (delay != 0) self.io.sleep(.fromNanoseconds(@intCast(delay)), .awake) catch return;
            self.manager.beginForegroundQuery();
            defer self.manager.finishForegroundQuery();
            for (0..64) |i| {
                var item: Request = .{ .page = ((id * 64 + i) * 173) % 512 };
                {
                    var permit = Budget.acquireFor(self.manager, .interactive, self.io) catch return;
                    defer permit.release();
                    read(self, &item) catch return;
                    if (!item.ok) return;
                }
                // Fixed work outside the permit models inter-leaf processing.
                if (i != 63) self.io.sleep(.fromMilliseconds(1), .awake) catch return;
            }
            const end = readWindowClock({});
            self.ends[id] = end - self.start;
            self.latencies[id] = end - due;
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var pool = std.Io.Threaded.init(std.heap.smp_allocator, .{ .concurrent_limit = .limited(8) });
    defer pool.deinit();
    const io = pool.io();
    const file = try tmp.dir.createFile(io, "pages", .{ .read = true });
    defer file.close(io);
    var page: [4096]u8 = @splat(19);
    for (0..2560) |i| {
        std.mem.writeInt(u64, page[0..8], i, .little);
        try file.writeStreamingAll(io, &page);
    }
    try file.sync(io);
    for ([_]usize{ std.os.linux.POSIX_FADV.RANDOM, std.os.linux.POSIX_FADV.DONTNEED }) |hint|
        try std.testing.expectEqual(@as(usize, 0), std.os.linux.fadvise(file.handle, 0, 0, @intCast(hint)));
    var manager = resource_manager_mod.ResourceManager.init(.{ .dense_read_extra_task_limit = 8 });
    defer manager.deinit(std.heap.smp_allocator);
    manager.dense_read_inline = false;
    manager.dense_read_single_helper = false;
    manager.dense_read_adaptive = false;
    const active = perf.enabled("ANTFLY_BENCH_WITH_REPLAY");
    const baseline = try Device.sample() orelse return error.MissingBenchmarkDevice;
    var run: Runner = .{ .io = io, .manager = &manager, .file = file, .start = readWindowClock({}) };
    var progress: usize = 0;
    {
        const worker = if (active) try std.Thread.spawn(.{}, Runner.replay, .{&run}) else null;
        defer if (worker) |thread| thread.join();
        var threads: [8]std.Thread = undefined;
        var started: usize = 0;
        {
            defer for (threads[0..started]) |thread| thread.join();
            for (&threads, 0..) |*thread, id| {
                thread.* = try std.Thread.spawn(.{}, Runner.query, .{ &run, id });
                started += 1;
            }
        }
        progress = run.progress.load(.monotonic);
    }
    const cost = try (try Device.sample() orelse return error.MissingBenchmarkDevice).difference(baseline);
    try std.testing.expect(@reduce(.Min, @as(@Vector(8, u64), run.latencies)) > 0);
    if (active) try std.testing.expect(run.replay_ns > 0 and run.progress.load(.monotonic) == 2048 and progress > 0);
    try std.testing.expect(cost.bytes >= @as(u64, if (active) 2560 else 512) * 4096);
    std.debug.print("\nreplay_wave active={} budget={} scoped={} observed={} paced={} latency_ns={any} wave_ns={} replay_ns={} pages_at_wave={} helpers={} reads={} bytes={}\n", .{
        active,        manager.storage_io.enabled,                    manager.storage_io.query_scoped_helpers, manager.storage_io.next_query_report_ns != 0, manager.storage_io.next_pace_report_ns.load(.monotonic) != 0,
        run.latencies, @reduce(.Max, @as(@Vector(8, u64), run.ends)), run.replay_ns,                           progress,                                     run.helpers,
        cost.reads,    cost.bytes,
    });
}

test "storage.vector_block_store replay helper yields after a foreground arrival" {
    const Budget = resource_manager_mod.StorageIo;
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.storage_io.enabled = true;
    const lane = &manager.storage_io;
    try std.testing.expectEqual(3, manager.replayParallelism());
    var helper = manager.tryReplayHelper().?;
    defer helper.release();
    try std.testing.expectEqual(2, manager.replayParallelism());
    var reader = try Budget.acquireFor(&manager, .interactive, null);
    defer reader.release();
    helper.release();
    try std.testing.expectEqual(1, manager.replayParallelism());
    try std.testing.expect(manager.tryReplayHelper() == null);
    try std.testing.expect(!lane.readPressure());
    var caller = try Budget.acquireFor(&manager, .replay, null);
    defer caller.release();
    reader.release();
    var resumed = manager.tryReplayHelper().?;
    defer resumed.release();
    try std.testing.expectEqual(1, manager.replayParallelism());
    try std.testing.expect(!lane.readPressure());
}

test "storage.vector_block_store replay helpers yield across physical read gaps until the final foreground exit" {
    const Budget = resource_manager_mod.StorageIo;
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    const lane = &manager.storage_io;
    lane.enabled = true;
    lane.query_scoped_helpers = false;
    manager.beginForegroundQuery();
    var reader = try Budget.acquireFor(&manager, .interactive, null);
    try std.testing.expectEqual(1, manager.replayParallelism());
    reader.release();
    // Control admits both speculative workers in the gap.
    try std.testing.expectEqual(3, manager.replayParallelism());
    var existing = manager.tryReplayHelper().?;
    lane.query_scoped_helpers = true;
    manager.beginForegroundQuery();
    existing.release();
    try std.testing.expectEqual(1, manager.replayParallelism());
    try std.testing.expect(lane.next_query_report_ns != 0);
    manager.finishForegroundQuery();
    try std.testing.expect(manager.tryReplayHelper() == null);
    var replay = try Budget.acquireFor(&manager, .replay, null);
    defer replay.release();
    manager.finishForegroundQuery();
    try std.testing.expectEqual(2, manager.replayParallelism());
    var resumed = manager.tryReplayHelper().?;
    defer resumed.release();
}

test "storage.vector_block_store replay helpers leave the foreground pool available while reads keep arriving" {
    const Budget = resource_manager_mod.StorageIo;
    const saved = Budget.current;
    defer Budget.current = saved;
    Budget.current = .replay;
    var runtime = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(8) });
    defer runtime.deinit();
    var manager = resource_manager_mod.ResourceManager.init(.{ .dense_read_extra_task_limit = 8 });
    defer manager.deinit(std.testing.allocator);
    manager.dense_read_inline = false;
    manager.dense_read_single_helper = false;
    manager.dense_read_adaptive = false;
    const Runner = struct {
        fn run(_: void, visits: *usize) std.Io.Cancelable!void {
            visits.* += 1;
        }
    };
    for (0..4) |phase| {
        manager.storage_io.enabled = phase != 0;
        manager.storage_io.query_scoped_helpers = phase == 3;
        if (phase == 3) manager.beginForegroundQuery();
        defer if (phase == 3) manager.finishForegroundQuery();
        var reader = if (phase == 1) try Budget.acquireFor(&manager, .interactive, runtime.io()) else Budget.Lease{};
        defer reader.release();
        var requests: [257]usize = @splat(0);
        var stats: ReadDispatchStats = .{};
        try runPositionalReadBatchProfiled(usize, {}, runtime.io(), &requests, Runner.run, &manager, &stats);
        for (requests) |visits| try std.testing.expectEqual(1, visits);
        try std.testing.expectEqual(0, manager.denseReadTaskStats().active);
        try std.testing.expectEqual(phase != 0, manager.storage_io.reported_replay_pressure);
        switch (phase) {
            0 => try std.testing.expect(stats.helpers > 2),
            1, 3 => try std.testing.expectEqual(0, stats.helpers),
            else => try std.testing.expect(stats.helpers > 0 and stats.helpers <= 2),
        }
    }
}

test "storage.vector_block_store read dispatch profiling preserves request ownership and inline policy" {
    const Request = struct { visits: usize = 0 };
    const Runner = struct {
        fn run(_: void, request: *Request) std.Io.Cancelable!void {
            request.visits += 1;
        }
    };
    var runtime = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(8) });
    defer runtime.deinit();
    var manager = resource_manager_mod.ResourceManager.init(.{ .dense_read_extra_task_limit = 4 });
    defer manager.deinit(std.testing.allocator);
    for (0..4) |mode| {
        manager.dense_read_adaptive = mode == 3;
        const inline_reads = mode == 1;
        manager.dense_read_inline = inline_reads;
        manager.dense_read_single_helper = mode == 2;
        var requests: [257]Request = @splat(.{});
        var stats: ReadDispatchStats = .{};
        try runPositionalReadBatchProfiled(Request, {}, runtime.io(), &requests, Runner.run, &manager, &stats);
        for (requests) |request| try std.testing.expectEqual(@as(usize, 1), request.visits);
        try std.testing.expectEqual(@as(u64, 1), stats.batches);
        try std.testing.expectEqual(@as(u64, requests.len), stats.requests);
        if (inline_reads) try std.testing.expectEqual(@as(u64, 0), stats.helpers);
        if (manager.dense_read_single_helper) try std.testing.expect(stats.helpers <= 1);
        try std.testing.expectEqual(@as(u32, 0), manager.denseReadTaskStats().active);
    }
}

test "storage.vector_block_store bounded read workers process every request once or propagate helper-only cancellation" {
    var runtime = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(1) });
    defer runtime.deinit();
    var manager = resource_manager_mod.ResourceManager.init(.{ .dense_read_extra_task_limit = 1 });
    defer manager.deinit(std.testing.allocator);
    manager.storage_io.enabled = true;
    manager.dense_read_inline = false;
    manager.dense_read_adaptive = false;
    const Context = struct {
        owner: std.Thread.Id,
        canceled: std.atomic.Value(bool) = .init(false),
        fn stop(raw: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            if (self.owner == std.Thread.getCurrentId()) return false;
            self.canceled.store(true, .release);
            return true;
        }
        fn run(self: *@This(), value: *u8) std.Io.Cancelable!void {
            const time = @import("antfly_platform").time;
            const start = time.monotonicNs();
            while (!self.canceled.load(.acquire)) {
                if (time.monotonicNs() -| start > std.time.ns_per_s * 3) return error.Canceled;
                time.yieldBriefly();
            }
            value.* = 1;
        }
    };
    var ctx = Context{ .owner = std.Thread.getCurrentId() };
    const Budget = resource_manager_mod.StorageIo;
    const old = Budget.request;
    defer Budget.request = old;
    Budget.request = .{ .cancel = .{ .ptr = &ctx, .is_cancelled = Context.stop } };
    var values: [32]u8 = @splat(0);
    try std.testing.expectError(error.Canceled, runPositionalReadBatch(u8, &ctx, runtime.io(), &values, Context.run, &manager));
    try std.testing.expect(ctx.canceled.load(.acquire));
    try std.testing.expectEqual(0, manager.denseReadTaskStats().active);
}

test "storage.vector_block_store bounded read workers process every request once with unavailable lanes" {
    const Request = struct { visits: usize = 0 };
    const Runner = struct {
        fn run(_: void, request: *Request) std.Io.Cancelable!void {
            request.visits += 1;
        }
    };
    for ([_]usize{ 0, 1, 8 }) |limit| {
        var runtime = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(limit) });
        defer runtime.deinit();
        var requests: [257]Request = @splat(.{});
        try runPositionalReadBatch(Request, {}, runtime.io(), &requests, Runner.run, null);
        for (requests) |request| try std.testing.expectEqual(@as(usize, 1), request.visits);
    }
    var serial: [17]Request = @splat(.{});
    try runPositionalReadBatch(Request, {}, null, &serial, Runner.run, null);
    for (serial) |request| try std.testing.expectEqual(@as(usize, 1), request.visits);
}

test "storage.vector_block_store governed read workers release permits on completion and cancellation" {
    var runtime = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .limited(8) });
    defer runtime.deinit();
    const Request = struct { visits: u32 = 0, cancel: bool = false };
    const Runner = struct {
        fn run(_: void, request: *Request) std.Io.Cancelable!void {
            request.visits += 1;
            if (request.cancel) return error.Canceled;
        }
    };
    for ([_]u32{ 0, 1, 2 }) |limit| {
        var manager = resource_manager_mod.ResourceManager.init(.{ .dense_read_extra_task_limit = limit });
        defer manager.deinit(std.testing.allocator);
        var requests: [257]Request = @splat(.{});
        try runPositionalReadBatch(Request, {}, runtime.io(), &requests, Runner.run, &manager);
        for (requests) |request| try std.testing.expectEqual(@as(u32, 1), request.visits);
        try std.testing.expectEqual(@as(u32, 0), manager.denseReadTaskStats().active);
        try std.testing.expect(manager.denseReadTaskStats().peak_active <= limit);
        requests = @splat(.{ .cancel = true });
        try std.testing.expectError(error.Canceled, runPositionalReadBatch(Request, {}, runtime.io(), &requests, Runner.run, &manager));
        try std.testing.expectEqual(@as(u32, 0), manager.denseReadTaskStats().active);
    }
}

/// One cursor per already-sorted immutable run plus the sorted, deduplicated
/// WAL stream. Returned payloads borrow cursor buffers until the next call.
/// Cursor scratch is O(number of runs); read-ahead is capped at 4 MiB plus one
/// oversized value/residual pair, independent of the vectors in a shard.
const CompactionMerge = struct {
    // Read-ahead is bounded across all selected inputs and allocated only for
    // winning payloads. Mapped reads use nonblocking descriptor admission and
    // fall back to the pinned mapping, so output permits cannot deadlock reads.
    const ReadWindow = struct {
        bytes: []u8 = &.{},
        identity: u64 = 0,
        start: usize = 0,
        valid: usize = 0,

        pub fn read(self: *ReadWindow, alloc: Allocator, block: RetainedBlock, offset: usize, len: usize, target: usize) ![]const u8 {
            if (self.identity == block.shared.identity and offset >= self.start and offset - self.start <= self.valid and len <= self.valid - (offset - self.start))
                return self.bytes[offset - self.start ..][0..len];
            const block_len = block.len();
            if (offset > block_len or len > block_len - offset) return error.EndOfStream;
            const start = std.mem.alignBackward(usize, offset, 4096);
            const needed = offset - start + len;
            const capacity = @max(target, needed);
            if (self.bytes.len < capacity) self.bytes = try alloc.realloc(self.bytes, capacity);
            self.valid = 0;
            const count = @min(self.bytes.len, block_len - start);
            try block.readAllAt(self.bytes[0..count], start);
            self.identity = block.shared.identity;
            self.start = start;
            self.valid = count;
            return self.bytes[offset - start ..][0..len];
        }
    };
    const InputWindows = struct {
        vector: ReadWindow = .{},
        residual: ReadWindow = .{},
    };
    const Selection = union(enum) {
        all,
        none,
        deltas,
        suffix_start: u64,

        fn includes(self: Selection, reader: vector_block.Reader, base: u64) bool {
            return switch (self) {
                .all => true,
                .none => false,
                .deltas => reader.generation != base,
                .suffix_start => |start| reader.generation != base and reader.generation >= start,
            };
        }
    };
    const Identity = struct {
        hash: u64,
        key: []const u8,
        source_sequence: u64,
        revision: u64,
        generation: u64,

        fn fromBlock(reader: vector_block.Reader, position: usize) Identity {
            const row = reader.sourceIdentityAt(position);
            return .{ .hash = row.hash, .key = row.key, .source_sequence = row.source_sequence, .revision = row.revision, .generation = reader.generation };
        }
        fn fromWal(row: vector_wal.Record, generation: u64) Identity {
            return .{ .hash = row.key_hash, .key = row.key, .source_sequence = row.source_sequence, .revision = row.revision, .generation = generation };
        }
        fn sameKey(self: Identity, other: Identity) bool {
            return self.hash == other.hash and std.mem.eql(u8, self.key, other.key);
        }
    };
    const Head = struct {
        reader: ?usize,
        position: usize,
        identity: Identity,
        window: ?usize = null,
        fn order(_: void, lhs: @This(), rhs: @This()) std.math.Order {
            return compactionOrder(lhs.identity, rhs.identity);
        }
    };
    source: *const Opened,
    wal_indices: []const vector_wal.Record,
    generation: u64,
    heap: std.PriorityQueue(Head, void, Head.order) = .empty,
    windows: std.ArrayListUnmanaged(InputWindows) = .empty,
    window_bytes: usize = 0,
    oversized: InputWindows = .{},

    fn init(source: *const Opened, shard: usize, wal_indices: []const vector_wal.Record, generation: u64) !CompactionMerge {
        return initSelected(source, shard, wal_indices, generation, .all);
    }

    fn initSelected(source: *const Opened, shard: usize, wal_indices: []const vector_wal.Record, generation: u64, selection: Selection) !CompactionMerge {
        var self = CompactionMerge{ .source = source, .wal_indices = wal_indices, .generation = generation };
        errdefer self.deinit();
        const readers = source.reader_order[source.shard_offsets[shard]..source.shard_offsets[shard + 1]];
        var input_count: usize = 0;
        for (readers) |index| {
            const reader = source.readers[index];
            if (reader.count != 0 and selection.includes(reader, source.store.manifest.?.base_generation)) input_count += 1;
        }
        try self.heap.ensureUnusedCapacity(source.store.alloc, input_count + 1);
        try self.windows.ensureTotalCapacity(source.store.alloc, input_count);
        self.window_bytes = @min(64 * 1024, (4 * 1024 * 1024) / @max(1, input_count * 2));
        for (readers) |reader_index| {
            const reader = source.readers[reader_index];
            if (reader.count == 0 or !selection.includes(reader, source.store.manifest.?.base_generation)) continue;
            const window = self.windows.items.len;
            self.windows.appendAssumeCapacity(.{});
            try self.heap.push(source.store.alloc, .{
                .reader = reader_index,
                .position = 0,
                .identity = Identity.fromBlock(reader, 0),
                .window = window,
            });
        }
        if (wal_indices.len != 0) try self.heap.push(source.store.alloc, .{
            .reader = null,
            .position = 0,
            .identity = Identity.fromWal(wal_indices[0], generation),
        });
        return self;
    }

    pub fn deinit(self: *CompactionMerge) void {
        self.source.store.alloc.free(self.oversized.vector.bytes);
        self.source.store.alloc.free(self.oversized.residual.bytes);
        for (self.windows.items) |*window| {
            self.source.store.alloc.free(window.vector.bytes);
            self.source.store.alloc.free(window.residual.bytes);
        }
        self.windows.deinit(self.source.store.alloc);
        self.heap.deinit(self.source.store.alloc);
    }

    fn pop(self: *CompactionMerge) !?Head {
        var head = self.heap.pop() orelse return null;
        const value = head;
        head.position += 1;
        if (head.reader) |index| {
            const reader = self.source.readers[index];
            if (head.position >= reader.count) return value;
            head.identity = Identity.fromBlock(reader, head.position);
        } else {
            if (head.position >= self.wal_indices.len) return value;
            head.identity = Identity.fromWal(self.wal_indices[head.position], self.generation);
        }
        try self.heap.push(self.source.store.alloc, head);
        return value;
    }

    fn next(self: *CompactionMerge) !?CompactionRecord {
        var latest = (try self.pop()) orelse return null;
        while (self.heap.peek()) |head| {
            if (!latest.identity.sameKey(head.identity)) break;
            latest = (try self.pop()).?;
        }
        // Immutable index/key admission establishes ordering. Only the winner
        // is read and CRC-validated, immediately before copying its payload.
        if (latest.reader) |index| {
            const reader = self.source.readers[index];
            const located = try reader.locationAt(latest.position);
            const entry: vector_block.EntryView = .{
                .key = latest.identity.key,
                .value = switch (located) {
                    .missing => unreachable,
                    .tombstone => |value| .{ .tombstone = value },
                    .vector => |location| blk: {
                        const window = &self.windows.items[latest.window.?];
                        const block = self.source.blocks[index];
                        // Oversized values share one pair of buffers per merge.
                        const vector_window = if (location.vector_len + location.vector_offset % 4096 > self.window_bytes) &self.oversized.vector else &window.vector;
                        const residual_window = if (location.residual_len + location.residual_offset % 4096 > self.window_bytes) &self.oversized.residual else &window.residual;
                        const bytes = try vector_window.read(self.source.store.alloc, block, location.vector_offset, location.vector_len, self.window_bytes);
                        const residual = if (location.residual_len == 0) &.{} else try residual_window.read(self.source.store.alloc, block, location.residual_offset, location.residual_len, self.window_bytes);
                        break :blk .{ .vector = try location.valueFromPayload(bytes, residual) };
                    },
                },
            };
            return CompactionRecord.fromBlock(entry, latest.identity.generation);
        }
        return CompactionRecord.fromWal(self.wal_indices[latest.position], self.generation);
    }
};

fn checkpointNeedsBound(delta_bytes: u64, wal_bytes: u64, generations: usize, limit: usize) bool {
    return delta_bytes >= 2 * checkpoint_merge_input_bytes or
        (generations >= limit and delta_bytes +| wal_bytes > checkpoint_merge_input_bytes);
}

test "vector block scheduled online merge is bounded before the large backlog threshold" {
    const mib = 1024 * 1024;
    try std.testing.expect(checkpointNeedsBound(8 * 48 * mib, 48 * mib, 8, 8));
    try std.testing.expect(!checkpointNeedsBound(7 * 48 * mib, 48 * mib, 7, 8));
    try std.testing.expect(!checkpointNeedsBound(6 * 48 * mib, 16 * mib, 6, 24));
    try std.testing.expect(checkpointNeedsBound(512 * mib, 1, 10, 24));
    try std.testing.expect(!checkpointNeedsBound(checkpoint_merge_input_bytes - 48 * mib, 48 * mib, 8, 8));
    try std.testing.expect(checkpointNeedsBound(checkpoint_merge_input_bytes - 48 * mib, 48 * mib + 1, 8, 8));
}

fn compactionOrder(lhs: anytype, rhs: anytype) std.math.Order {
    if (lhs.hash != rhs.hash) return std.math.order(lhs.hash, rhs.hash);
    const key_order = std.mem.order(u8, lhs.key, rhs.key);
    if (key_order != .eq) return key_order;
    if (lhs.source_sequence != rhs.source_sequence) return std.math.order(lhs.source_sequence, rhs.source_sequence);
    if (lhs.revision != rhs.revision) return std.math.order(lhs.revision, rhs.revision);
    return std.math.order(lhs.generation, rhs.generation);
}

const CompactionRecord = struct {
    hash: u64,
    key: []const u8,
    source_sequence: u64,
    revision: u64,
    generation: u64,
    payload: union(enum) {
        tombstone,
        block_vector: vector_block.Value,
        wal_vector: vector_wal.Record,
    },

    fn fromBlock(entry: vector_block.EntryView, generation: u64) CompactionRecord {
        return switch (entry.value) {
            .missing => unreachable,
            .tombstone => |value| .{
                .hash = vector_block.keyHash(entry.key),
                .key = entry.key,
                .source_sequence = value.source_sequence,
                .revision = value.revision,
                .generation = generation,
                .payload = .tombstone,
            },
            .vector => |value| .{
                .hash = vector_block.keyHash(entry.key),
                .key = entry.key,
                .source_sequence = value.source_sequence,
                .revision = value.revision,
                .generation = generation,
                .payload = .{ .block_vector = value },
            },
        };
    }

    fn fromWal(record: vector_wal.Record, generation: u64) CompactionRecord {
        return .{
            .hash = record.key_hash,
            .key = record.key,
            .source_sequence = record.source_sequence,
            .revision = record.revision,
            .generation = generation,
            .payload = switch (record.kind) {
                .upsert, .reference => .{ .wal_vector = record },
                .tombstone => .tombstone,
                else => unreachable,
            },
        };
    }

    fn dimensions(self: CompactionRecord) u32 {
        return switch (self.payload) {
            .tombstone => unreachable,
            .block_vector => |value| value.dims,
            .wal_vector => |value| value.dims,
        };
    }

    fn isLive(self: CompactionRecord) bool {
        return switch (self.payload) {
            .tombstone => false,
            .block_vector, .wal_vector => true,
        };
    }

    fn appendTo(
        self: CompactionRecord,
        writer: *vector_block.Writer,
        alloc: Allocator,
        scratch: *std.ArrayListUnmanaged(f32),
    ) !void {
        switch (self.payload) {
            .tombstone => try writer.appendTombstone(self.key, self.source_sequence, self.revision),
            .block_vector => |value| {
                if (value.encoding == writer.encoding)
                    return self.appendLiveBlockVectorTo(writer, writer.encoding);
                try scratch.resize(alloc, value.dims);
                const vector = try value.decodeExactInto(scratch.items);
                try writer.appendVector(self.key, self.source_sequence, self.revision, vector);
            },
            .wal_vector => |record| {
                if (record.kind == .reference) {
                    if (writer.encoding != .artifact_reference) return error.InconsistentVectorBlockEncoding;
                    return writer.appendEncodedVector(self.key, self.source_sequence, self.revision, record.dims, record.vector_bytes, 1);
                }
                try scratch.resize(alloc, record.dims);
                const vector = try record.decodeVectorInto(scratch.items);
                try writer.appendVector(self.key, self.source_sequence, self.revision, vector);
            },
        }
    }

    /// Complete-base compaction runs only after the WAL has become immutable
    /// delta blocks. Preserve their target encoding byte-for-byte and omit a
    /// latest tombstone: a replacement base is a complete current snapshot,
    /// so there is no older generation left for that tombstone to mask.
    fn appendLiveBlockVectorTo(
        self: CompactionRecord,
        writer: *vector_block.Writer,
        encoding: vector_block.Encoding,
    ) !void {
        switch (self.payload) {
            .tombstone => {},
            .block_vector => |value| {
                if (value.encoding != encoding) return error.InconsistentVectorBlockEncoding;
                if (encoding == .artifact_reference)
                    return writer.appendEncodedVector(self.key, self.source_sequence, self.revision, value.dims, value.bytes, 1);
                if (value.quantization_error_norm) |error_norm| {
                    const quantization: vector_block.QuantizationStats = .{
                        .error_norm = error_norm,
                        .decoded_norm_lower_bound = value.decoded_norm_lower_bound orelse return error.CorruptedVectorBlock,
                    };
                    if (value.exact_residual) |residual| {
                        try writer.appendEncodedVectorWithStatsAndResidual(
                            self.key,
                            self.source_sequence,
                            self.revision,
                            value.dims,
                            value.bytes,
                            value.scale,
                            quantization,
                            residual,
                        );
                    } else {
                        try writer.appendEncodedVectorWithStats(
                            self.key,
                            self.source_sequence,
                            self.revision,
                            value.dims,
                            value.bytes,
                            value.scale,
                            quantization,
                        );
                    }
                } else {
                    return error.CorruptedVectorBlock;
                }
            },
            .wal_vector => return error.VectorWalCheckpointRequired,
        }
    }
};

fn deltaGenerationCount(manifest: vector_manifest.Manifest) usize {
    var count: usize = 0;
    var previous = manifest.base_generation;
    for (manifest.segments[baseSegmentCount(manifest)..]) |segment| {
        if (segment.generation != previous) {
            count += 1;
            previous = segment.generation;
        }
    }
    return count;
}

fn baseSegmentCount(manifest: vector_manifest.Manifest) usize {
    return if (manifest.hasPhysicalBase()) @intCast(manifest.shard_count) else 0;
}

fn openInternalWithState(
    alloc: Allocator,
    storage: lsm_backend.Storage,
    root_dir: []const u8,
    retain_blocks: bool,
    candidate: ?*const Opened,
    prepared: ?*const Store,
    reuse_wal: ?Store.WalReuse,
    read_only: bool,
    validated: []const ValidatedBlock,
    binding: Protection,
    repair: bool,
    control: OpenControl,
) !Opened {
    const cancellation = control.cancellation;
    try cancellation.check();
    const directory_owner = binding.directory;
    if (directory_owner) |owner| if (owner.index_format != .graph) return error.LsmDirectoryIndexProtectionRequired;
    if (directory_owner != null and !storage.supportsHostPathGenerationPublication() and
        (!read_only or !storage.vtable.authenticated_immutable_ranges)) return error.UnsupportedVectorBlockStorage;
    var store: Store = if (prepared) |state| try state.clone(alloc) else blk: {
        const owned_root = try alloc.dupe(u8, root_dir);
        errdefer alloc.free(owned_root);
        if (!read_only) try storage.createDirPath(owned_root);
        break :blk .{
            .alloc = alloc,
            .storage = storage,
            .root_dir = owned_root,
            .directory_owner = if (directory_owner) |scope| scope.* else null,
            .protected_scratch = binding.protected_scratch,
            .read_only = read_only,
        };
    };
    errdefer store.deinit();

    if (prepared == null) {
        const current_path = try store.currentPathAlloc();
        defer alloc.free(current_path);
        var fresh = false;
        const current = storage.readFileAlloc(alloc, current_path, max_manifest_bytes + if (directory_owner != null) protected_wal.manifest_overhead else @as(usize, 0)) catch |err| switch (err) {
            error.FileNotFound => blk: {
                if (read_only) return error.MissingVectorBlockManifest;
                if (directory_owner != null and
                    try generation_publication.needsRecoveryWithoutCurrent(alloc, storage, store.root_dir, parseWalGeneration, null))
                {
                    return error.MissingVectorBlockManifest;
                }
                const wal_path = try store.walPathAlloc(1);
                defer alloc.free(wal_path);
                try atomicReplace(alloc, storage, wal_path, &.{});
                fresh = true;
                break :blk try alloc.alloc(u8, 0);
            },
            else => return err,
        };
        defer store.freeWalBytes(current);
        if (directory_owner != null and !fresh and current.len == 0) return error.InvalidVectorBlockManifest;
        if (current.len != 0) {
            const manifest = if (directory_owner) |scope| try protected_wal.openManifest(scope, current) else current;
            var decoded = if (repair) try vector_manifest.decodeForRepairAlloc(alloc, manifest) else try vector_manifest.decodeAlloc(alloc, manifest);
            store.manifest_segments = decoded.owned_segments;
            decoded.owned_segments = &.{};
            store.manifest_coverages = decoded.owned_coverages;
            decoded.owned_coverages = &.{};
            store.manifest = decoded.manifest;
            store.manifest.?.segments = store.manifest_segments;
            store.manifest.?.coverages = store.manifest_coverages;
            store.wal_generation = store.manifest.?.wal_generation;
            store.wal_committed_bytes = store.manifest.?.wal_committed_bytes;
            store.covered_source_sequence = store.manifest.?.covered_source_sequence;
            store.segment_covered_source_sequence = if (store.manifest_segments.len != 0)
                store.manifest_segments[store.manifest_segments.len - 1].covered_source_sequence
            else
                store.manifest.?.covered_source_sequence;
        }
    }

    // A change of owner is a cache miss. Resolve and authenticate the new
    // backing normally without invalidating the previous reader's lease.
    const reuse_owner = if (candidate != null or validated.len != 0) store.readerOwner() else null;
    const previous = if (candidate) |old|
        if (std.crypto.timing_safe.eql([32]u8, reuse_owner.?, old.store.readerOwner())) old else null
    else
        null;
    const blocks = if (retain_blocks and store.manifest != null)
        try alloc.alloc(RetainedBlock, store.manifest_segments.len)
    else
        try alloc.alloc(RetainedBlock, 0);
    var block_count: usize = 0;
    errdefer {
        for (blocks[0..block_count]) |*block| block.deinit(alloc);
        alloc.free(blocks);
    }
    const readers = try alloc.alloc(vector_block.Reader, blocks.len);
    errdefer alloc.free(readers);
    if (blocks.len >= 64 and previous == null and validated.len == 0) {
        if (try openColdMappedBlocks(&store, blocks, readers, control)) block_count = blocks.len;
    }
    var next_validated: usize = 0;
    if (retain_blocks and block_count == 0) for (store.manifest_segments) |descriptor| {
        try cancellation.check();
        if (previous) |old| {
            if (reusableBlockIndex(old, descriptor)) |old_index| {
                blocks[block_count] = old.blocks[old_index].retain();
                readers[block_count] = old.readers[old_index];
                block_count += 1;
                continue;
            }
        }
        var found: ?ValidatedBlock = null;
        if (next_validated < validated.len and validated[next_validated].matches(descriptor, reuse_owner.?)) {
            const item = validated[next_validated];
            found = .{ .block = item.block.retain(), .reader = item.reader };
            next_validated += 1;
        } else {
            // Callers can supply partial or unordered validated leases.
            for (validated) |item| if (item.matches(descriptor, reuse_owner.?)) {
                found = .{ .block = item.block.retain(), .reader = item.reader };
                break;
            };
        }
        const item = found orelse try readBlockValidated(&store, descriptor);
        blocks[block_count] = item.block;
        readers[block_count] = item.reader;
        block_count += 1;
    };

    try cancellation.check();
    const shard_count: usize = if (store.manifest) |manifest| @intCast(manifest.shard_count) else 0;
    const reader_order = try alloc.alloc(usize, readers.len);
    errdefer alloc.free(reader_order);
    const shard_offsets = try alloc.alloc(usize, shard_count + 1);
    errdefer alloc.free(shard_offsets);
    @memset(shard_offsets, 0);
    for (readers) |reader| shard_offsets[@as(usize, reader.shard_id) + 1] += 1;
    for (0..shard_count) |shard| shard_offsets[shard + 1] += shard_offsets[shard];
    const shard_cursors = try alloc.dupe(usize, shard_offsets[0..shard_count]);
    defer alloc.free(shard_cursors);
    for (readers, 0..) |reader, reader_index| {
        const shard: usize = @intCast(reader.shard_id);
        reader_order[shard_cursors[shard]] = reader_index;
        shard_cursors[shard] += 1;
    }

    const matching_wal = if (previous == null) null else reuse_wal;
    if (matching_wal) |reuse| {
        const tree = switch (reuse) {
            .all => if (previous.?.wal_tree) |node| node.retain() else null,
            .after_batch => |batch| try wal_view.Node.afterBatch(alloc, previous.?.wal_tree, batch),
        };
        return .{
            .store = store,
            .blocks = blocks,
            .readers = readers,
            .reader_order = reader_order,
            .shard_offsets = shard_offsets,
            .wal_bytes = &.{},
            .wal = .{ .alloc = alloc },
            .wal_order = .empty,
            .wal_tree = tree,
            .wal_tree_initialized = true,
            .wal_inventory_delta = reuse,
        };
    }
    const wal_path = try store.walPathAlloc(store.wal_generation);
    defer alloc.free(wal_path);
    const recovered = try store.readWal(true);
    var wal_bytes = recovered.bytes;
    errdefer store.freeWalBytes(wal_bytes);
    var wal = recovered.replay;
    var wal_owned = true;
    errdefer if (wal_owned) wal.deinit();
    if (wal.committed_bytes < store.wal_committed_bytes) return error.VectorWalShorterThanManifest;
    const sealed = if (store.manifest) |*manifest| manifest.sealed_wals.slice() else &.{};
    const sealed_bytes: usize = @intCast(if (store.manifest) |manifest| try manifest.sealed_wals.bytes() else 0);
    const last_sealed_batch = if (sealed.len == 0) null else sealed[sealed.len - 1].last_batch;
    store.active_wal_min_mutation_sequence = null;
    for (wal.records.items) |record| {
        if (record.kind != .coverage and record.source_sequence < store.segment_covered_source_sequence) return error.VectorWalOverlapsCheckpoint;
        if (record.kind == .upsert or record.kind == .reference or record.kind == .tombstone) {
            store.wal_has_mutations = true;
            store.wal_latest_mutation_sequence = @max(store.wal_latest_mutation_sequence, record.source_sequence);
            if (last_sealed_batch == null or record.batch_id > last_sealed_batch.?) {
                store.active_wal_min_mutation_sequence = @min(store.active_wal_min_mutation_sequence orelse record.source_sequence, record.source_sequence);
            }
        }
    }
    if (wal_bytes.len != wal.committed_bytes) {
        const len = wal.committed_bytes;
        if (store.directory_owner != null) std.crypto.secureZero(u8, wal_bytes[len..]);
        if (alloc.resize(wal_bytes, len)) {
            wal_bytes = if (len == 0) &.{} else wal_bytes[0..len];
            wal.valid_bytes = len;
        } else {
            wal.deinit();
            wal_owned = false;
            const committed = try alloc.dupe(u8, wal_bytes[0..len]);
            store.freeWalBytes(wal_bytes);
            wal_bytes = committed;
            wal = try vector_wal.Replay.parse(alloc, wal_bytes);
            wal_owned = true;
        }
        if (!read_only) try store.replaceWal(wal_path, store.wal_generation, wal_bytes[sealed_bytes..]);
    } else if (prepared == null and !read_only and wal.committed_bytes > sealed_bytes) {
        // A complete frame may still be in the page cache after failed sync.
        // Establish durability before a writable owner can reuse that payload.
        try storage.syncFileContentsAbsolute(wal_path);
    }
    // Publish the replayed extent once on cold writer recovery. Staged
    // readers and refreshes must never race the publication owner. The
    // replay above has already repaired or synced the active generation.
    if (directory_owner != null and prepared == null and candidate == null and
        !read_only and store.manifest != null and wal.committed_bytes > store.wal_committed_bytes)
    {
        var durable = store.manifest.?;
        durable.wal_committed_bytes = wal.committed_bytes;
        const encoded = try store.encodeManifest(alloc, durable);
        defer alloc.free(encoded);
        const current_path = try store.currentPathAlloc();
        defer alloc.free(current_path);
        try generation_publication.publishControlFile(alloc, storage, current_path, encoded);
        store.manifest = durable;
    }
    store.wal_committed_bytes = wal.committed_bytes;
    store.last_committed_batch = wal.last_committed_batch;
    store.covered_source_sequence = @max(store.covered_source_sequence, wal.covered_source_sequence);
    var wal_order = std.ArrayListUnmanaged(usize).empty;
    errdefer wal_order.deinit(alloc);
    for (wal.records.items, 0..) |record, index| if (record.kind == .upsert or record.kind == .reference or record.kind == .tombstone) try wal_order.append(alloc, index);
    std.mem.sortUnstable(usize, wal_order.items, &wal, walRecordLessThan);
    return .{
        .store = store,
        .blocks = blocks,
        .readers = readers,
        .reader_order = reader_order,
        .shard_offsets = shard_offsets,
        .wal_bytes = wal_bytes,
        .wal = wal,
        .wal_order = wal_order,
    };
}

const BlockIdentity = struct {
    generation: u64,
    shard_id: u32,

    fn compare(self: BlockIdentity, segment: vector_manifest.Segment) std.math.Order {
        const by_generation = std.math.order(self.generation, segment.generation);
        return if (by_generation == .eq) std.math.order(self.shard_id, segment.shard_id) else by_generation;
    }
};

fn isManagedArtifactName(name: []const u8) bool {
    return parseWalGeneration(name) != null or parseBlockIdentity(name) != null or parseMetadataGeneration(name) != null;
}

/// Only a startup owner with no active builders may remove these names.
/// Ordinary publication reclamation deliberately excludes temporary outputs.
pub fn isTemporaryArtifactName(name: []const u8, owner: StartupOwner) bool {
    const base = lsm_backend.storage_io.atomicSiblingTarget(name) orelse return BuildSpools.ownsName(name);
    return std.mem.eql(u8, base, current_name) or
        (owner == .source and std.meta.stringToEnum(@import("source_vector_control.zig").Name, base) != null) or
        isManagedArtifactName(base) or BuildSpools.ownsName(base);
}

fn parseWalGeneration(name: []const u8) ?u64 {
    return generation_publication.fileGeneration(name, "wal-", ".afvw", 1);
}

fn parseBlockIdentity(name: []const u8) ?BlockIdentity {
    const prefix = "block-";
    const suffix = ".afvb";
    if (!std.mem.startsWith(u8, name, prefix) or !std.mem.endsWith(u8, name, suffix)) return null;
    const body = name[prefix.len .. name.len - suffix.len];
    const separator = std.mem.indexOfScalar(u8, body, '-') orelse return null;
    if (separator == 0 or separator + 1 == body.len or std.mem.indexOfScalar(u8, body[separator + 1 ..], '-') != null)
        return null;
    return .{
        .generation = generation_publication.fileNumber(u64, body[0..separator], 1) orelse return null,
        .shard_id = generation_publication.fileNumber(u32, body[separator + 1 ..], 0) orelse return null,
    };
}

test "vector block startup recognizes only its own unpublished files" {
    for ([_][]const u8{
        "spool-0.tmp",
        "compact-31-7.tmp",
        "spool-1234567890abcdef1234567890abcdef-1.tmp",
        "spool-1234567890abcdef1234567890abcdef-1.tmp.tmp-0",
        "metadata-8.afvmeta.tmp-7",
        "SOURCE_DIRECTORY.tmp-8",
        "GC_DEADLINE.tmp-9",
    }) |name| try std.testing.expect(isTemporaryArtifactName(name, .source));
    try std.testing.expect(!isTemporaryArtifactName("GC_DEADLINE.tmp-9", .exact));
    try std.testing.expect(!isTemporaryArtifactName("SOURCE_CHECKPOINT.tmp-2", .exact));
    for ([_][]const u8{
        "CURRENT",
        "CURRENT.tmp-01",
        "CURRENT.tmp-18446744073709551616",
        "SOURCE_CHECKPOINT.tmp-1x",
        "wal-007.afvw.tmp-2",
        "wal-0.afvw.tmp-2",
        "block-0-7.afvb.tmp-4",
        "metadata-0.afvmeta.tmp-1",
        "compact-0-1.tmp",
        "metadata-1.afvmeta",
        "spool-123-1.tmp",
        "spool-z234567890abcdef1234567890abcdef-1.tmp",
        "spool-4294967296.tmp",
        "compact-2.tmp",
        "compact-1-2-3.tmp",
        "other-1.tmp",
    }) |name| try std.testing.expect(!isTemporaryArtifactName(name, .source));
}

test "vector block store reclaims crash orphans from CURRENT" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const storage = memory.storage();
    try storage.writeFileAbsolute("/vector-gc/block-99-0.afvb", "orphan");
    try storage.writeFileAbsolute("/vector-gc/wal-99.afvw", "orphan");
    try storage.writeFileAbsolute("/vector-gc/unmanaged", "keep");

    try storage.writeFileAbsolute("/vector-gc/block-88-0.afvb.tmp-7", "staged");
    var store = try Store.open(alloc, storage, "/vector-gc");
    defer store.deinit();
    try std.testing.expectEqual(@as(u64, "orphan".len), try storage.fileSize("/vector-gc/block-99-0.afvb"));
    _ = try store.reclaimUnreferencedFiles();
    try std.testing.expectError(error.FileNotFound, storage.fileSize("/vector-gc/block-99-0.afvb"));
    try std.testing.expectError(error.FileNotFound, storage.fileSize("/vector-gc/wal-99.afvw"));
    try std.testing.expectEqual(@as(u64, 0), try storage.fileSize("/vector-gc/wal-1.afvw"));
    try std.testing.expectEqual(@as(u64, "keep".len), try storage.fileSize("/vector-gc/unmanaged"));
    try std.testing.expectEqual(@as(u64, "staged".len), try storage.fileSize("/vector-gc/block-88-0.afvb.tmp-7"));
    _ = try store.reclaimStartupFiles(.exact);
    try std.testing.expectError(error.FileNotFound, storage.fileSize("/vector-gc/block-88-0.afvb.tmp-7"));
}

fn reusableBlockIndex(previous: *const Opened, descriptor: vector_manifest.Segment) ?usize {
    if (previous.readers.len == 0) return null;
    const index = previous.readerIndexForGenerationShard(descriptor.generation, descriptor.shard_id) orelse return null;
    const reader = previous.readers[index];
    if (reader.covered_source_sequence != descriptor.covered_source_sequence or
        previous.blocks[index].len() != descriptor.bytes or
        reader.admissionChecksum() != descriptor.admission_checksum) return null;
    return index;
}

fn walRecordLessThan(replay: *vector_wal.Replay, lhs_index: usize, rhs_index: usize) bool {
    const lhs = replay.records.items[lhs_index];
    const rhs = replay.records.items[rhs_index];
    if (lhs.key_hash != rhs.key_hash) return lhs.key_hash < rhs.key_hash;
    const key_order = std.mem.order(u8, lhs.key, rhs.key);
    if (key_order != .eq) return key_order == .lt;
    if (lhs.source_sequence != rhs.source_sequence) return lhs.source_sequence < rhs.source_sequence;
    if (lhs.revision != rhs.revision) return lhs.revision < rhs.revision;
    return lhs_index < rhs_index;
}

fn compareWalKey(record: vector_wal.Record, hash: u64, key: []const u8) std.math.Order {
    if (record.key_hash != hash) return std.math.order(record.key_hash, hash);
    return std.mem.order(u8, record.key, key);
}

fn stagedDescriptor(staged: StagedBlock) vector_manifest.Segment {
    return .{
        .generation = staged.generation,
        .covered_source_sequence = staged.covered_source_sequence,
        .shard_id = staged.shard_id,
        .bytes = staged.bytes,
        .admission_checksum = staged.admission_checksum,
    };
}

fn noteCoverage(coverages: []vector_manifest.Coverage, key: []const u8, dimensions: u32) void {
    const name_hash = internal_keys.embeddingArtifactScopeHash(key) orelse return;
    const scope: ArtifactScope = .{ .name_hash = name_hash, .dimensions = dimensions };
    const scope_hash = scope.coverageHash();
    const key_hash = vector_block.keyHash(key);
    for (coverages) |*coverage| {
        if (coverage.scope_hash < scope_hash) continue;
        if (coverage.scope_hash > scope_hash) return;
        coverage.vector_count +|= 1;
        coverage.key_hash_xor ^= key_hash;
        coverage.key_hash_sum +%= key_hash;
        return;
    }
}

const SpoolEntry = struct {
    hash: u64,
    key: []const u8,
    revision: u64,
    dims: u32,
    vector_bytes: []const u8,
    scale: f32,
    quantization: vector_block.QuantizationStats,
    exact_residual: ?[]const u8,

    fn lessThan(_: void, lhs: SpoolEntry, rhs: SpoolEntry) bool {
        if (lhs.hash != rhs.hash) return lhs.hash < rhs.hash;
        return std.mem.order(u8, lhs.key, rhs.key) == .lt;
    }
};

fn parseSpoolEntries(
    alloc: Allocator,
    bytes: []const u8,
    encoding: vector_block.Encoding,
) !std.ArrayListUnmanaged(SpoolEntry) {
    var entries = std.ArrayListUnmanaged(SpoolEntry).empty;
    errdefer entries.deinit(alloc);
    var pos: usize = 0;
    while (pos < bytes.len) {
        if (bytes.len - pos < 40) return error.CorruptedVectorBlockSpool;
        const hash = std.mem.readInt(u64, bytes[pos..][0..8], .big);
        const key_len: usize = @intCast(std.mem.readInt(u32, bytes[pos + 8 ..][0..4], .big));
        const dims = std.mem.readInt(u32, bytes[pos + 12 ..][0..4], .big);
        const revision = std.mem.readInt(u64, bytes[pos + 16 ..][0..8], .big);
        const scale: f32 = @bitCast(std.mem.readInt(u32, bytes[pos + 24 ..][0..4], .little));
        const quantization: vector_block.QuantizationStats = .{
            .error_norm = @bitCast(std.mem.readInt(u32, bytes[pos + 28 ..][0..4], .little)),
            .decoded_norm_lower_bound = @bitCast(std.mem.readInt(u32, bytes[pos + 32 ..][0..4], .little)),
        };
        const residual_len: usize = @intCast(std.mem.readInt(u32, bytes[pos + 36 ..][0..4], .little));
        if (key_len == 0 or dims == 0) return error.CorruptedVectorBlockSpool;
        const vector_bytes_len = vector_block.encodedVectorBytesLen(encoding, dims) catch return error.CorruptedVectorBlockSpool;
        const record_len = std.math.add(usize, 40 + key_len + vector_bytes_len, residual_len) catch return error.CorruptedVectorBlockSpool;
        if (record_len > bytes.len - pos) return error.CorruptedVectorBlockSpool;
        const key = bytes[pos + 40 ..][0..key_len];
        if (vector_block.keyHash(key) != hash or !std.math.isFinite(scale) or scale <= 0 or
            !std.math.isFinite(quantization.error_norm) or quantization.error_norm < 0 or
            !std.math.isFinite(quantization.decoded_norm_lower_bound) or quantization.decoded_norm_lower_bound < 0)
            return error.CorruptedVectorBlockSpool;
        const vector_bytes = bytes[pos + 40 + key_len ..][0..vector_bytes_len];
        const exact_residual = if (residual_len == 0)
            null
        else
            bytes[pos + 40 + key_len + vector_bytes_len ..][0..residual_len];
        try entries.append(alloc, .{
            .hash = hash,
            .key = key,
            .revision = revision,
            .dims = dims,
            .vector_bytes = vector_bytes,
            .scale = scale,
            .quantization = quantization,
            .exact_residual = exact_residual,
        });
        pos += record_len;
    }
    return entries;
}

pub const ValidatedBlock = struct {
    block: RetainedBlock,
    reader: vector_block.Reader,
    // Metadata-only views assembled by callers are not admission receipts.
    owner: ?[32]u8 = null,

    fn matches(self: *const @This(), descriptor: vector_manifest.Segment, expected_owner: [32]u8) bool {
        const verified = self.owner orelse return false;
        return self.block.len() == descriptor.bytes and
            self.reader.generation == descriptor.generation and self.reader.shard_id == descriptor.shard_id and
            self.reader.covered_source_sequence == descriptor.covered_source_sequence and
            self.reader.admissionChecksum() == descriptor.admission_checksum and
            std.crypto.timing_safe.eql([32]u8, verified, expected_owner);
    }
    pub fn deinit(self: *@This(), alloc: Allocator) void {
        self.block.deinit(alloc);
        self.* = undefined;
    }
};

pub fn validateStagedBlock(store: *const Store, staged: StagedBlock) !ValidatedBlock {
    var result = try readBlockValidated(store, stagedDescriptor(staged));
    result.owner = store.readerOwner();
    return result;
}

// This optional cache has no authority over CURRENT or WAL replay. One
// generation is rebuilt from its already validated source checkpoint.
// Missing, partial and relocated generations use the native validation path.
const image_limit = 16 * 1024 * 1024;
const catalog_limit = 192 * 1024 * 1024;
// Count the full image once per mapping, including retired generations
// pinned by readers. A denied reservation uses native block validation.
const aggregate_limit = 2 * catalog_limit;
var metadata_used = std.atomic.Value(usize).init(0);

pub fn retainedMetadataBytes() usize {
    return metadata_used.load(.monotonic);
}

fn reserveMetadata(counter: *std.atomic.Value(usize), bytes: usize) bool {
    return reserveWithin(counter, bytes, aggregate_limit);
}

fn reserveWithin(counter: *std.atomic.Value(usize), bytes: usize, cap: usize) bool {
    var used = counter.load(.acquire);
    while (used <= cap and bytes <= cap - used) {
        used = counter.cmpxchgWeak(used, used + bytes, .acq_rel, .acquire) orelse return true;
    }
    return false;
}
const image_magic = "AFVMETA1";
const sharing_magic = "AFVMETA2";
pub threadlocal var test_share_payloads: bool = false;

fn sharingEnabled() bool {
    return (builtin.is_test and test_share_payloads) or @import("dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_SOURCE_SHARING");
}

// The existing CRC only selects a possible representative. Compare
// actual bytes before recording a reference, including signed zeros.
// Limit the scratch table even for very large generation builds.
const PayloadBuilder = struct {
    const Slot = struct { block: u32, row: u32 };
    seen: std.AutoHashMapUnmanaged(u32, Slot) = .empty,

    fn append(self: *@This(), alloc: Allocator, out: *std.ArrayList(u8), batch: []const ValidatedBlock, index: usize) !void {
        const reader = batch[index].reader;
        if (reader.encoding != .float32) return;
        const start = out.items.len;
        if (reader.count > (image_limit - 32 - start) / 8) return error.MetadataTooLarge;
        try out.appendNTimes(alloc, 0, reader.count * 8);
        for (0..reader.count) |row| {
            const current = try reader.locationAt(row);
            if (current != .vector) continue;
            const loc = current.vector;
            const prior = self.seen.get(loc.vector_checksum) orelse {
                if (self.seen.count() < 131072) try self.seen.put(alloc, loc.vector_checksum, .{ .block = @intCast(index), .row = @intCast(row) });
                continue;
            };
            const other = batch[prior.block].reader;
            const prev = (try other.locationAt(prior.row)).vector;
            if (prev.dims != loc.dims) continue;
            const a = reader.data[loc.vector_offset..][0..loc.vector_len];
            const b = other.data[prev.vector_offset..][0..prev.vector_len];
            if (!std.mem.eql(u8, a, b)) continue;
            _ = try loc.projectionValueFromPayload(a);
            const dst = out.items[start + row * 8 ..][0..8];
            std.mem.writeInt(u32, dst[0..4], other.shard_id, .little);
            std.mem.writeInt(u32, dst[4..8], prior.row + 1, .little);
        }
    }
};
const image_hash = std.crypto.hash.sha2.Sha256;
const frame_size = 32 + 4 + 4;
pub threadlocal var test_use_metadata: bool = false;

pub fn metadataEnabled() bool {
    return (builtin.is_test and test_use_metadata) or @import("dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_VECTOR_METADATA");
}

fn parseMetadataGeneration(name: []const u8) ?u64 {
    return generation_publication.fileGeneration(name, "metadata-", ".afvmeta", 1);
}
fn metadataPath(store: *const Store, generation: u64) ![]u8 {
    const name = try std.fmt.allocPrint(store.alloc, "metadata-{d}.afvmeta", .{generation});
    defer store.alloc.free(name);
    return std.fs.path.join(store.alloc, &.{ store.root_dir, name });
}
fn hasGeneration(segments: []const vector_manifest.Segment, generation: u64) bool {
    var lo: usize = 0;
    var hi = segments.len;
    while (lo < hi) {
        const mid = lo + (hi - lo) / 2;
        const g = segments[mid].generation;
        if (g == generation) return true;
        if (g < generation) lo = mid + 1 else hi = mid;
    }
    return false;
}

// One ephemeral collector per checkpoint. Borrow only the current writer
// page. Retain bounded copies for equality checks and sparse hits for
// publication. Scratch exhaustion disables sharing, never the checkpoint.
pub const CheckpointSharing = struct {
    // Bound charged payload, hash table and hit allocations across concurrent builders independently
    // of serving mappings. Exhaustion only reduces deduplication coverage.
    const sample_limit = 96 * 1024 * 1024;
    var sample_bytes = std.atomic.Value(usize).init(0);
    const Row = struct { shard: u32, row: u32 };
    const hit_limit = 131072;
    const Sample = struct { from: Row, bytes: []const u8, repeated: bool = false };
    const Hit = struct { at: Row, from: Row };
    alloc: Allocator,
    budget: *std.atomic.Value(usize) = &sample_bytes,
    samples: std.AutoHashMapUnmanaged(u32, Sample) = .empty,
    repeated_samples: usize = 0,
    hits: std.ArrayList(Hit) = .empty,
    copied: usize = 0,
    live: usize = 0,
    matched_bytes: usize = 0,
    outstanding: usize = 0,
    peak: usize = 0,
    pressure: bool = false,
    stopped: bool = false,
    disabled: bool = false,

    // Include both buffers during growth and a conservative allowance for
    // alignment and allocator bookkeeping. No in-place growth bypasses admission.
    fn charge(n: usize) usize {
        return std.mem.alignForward(usize, n, 64) + 64;
    }

    fn allocate(ptr: *anyopaque, n: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const size = charge(n);
        if (!reserveWithin(self.budget, size, sample_limit)) {
            self.pressure = true;
            return null;
        }
        const mem = self.alloc.rawAlloc(n, alignment, ra) orelse {
            _ = self.budget.fetchSub(size, .acq_rel);
            return null;
        };
        self.outstanding += size;
        self.peak = @max(self.peak, self.outstanding);
        return mem;
    }

    fn free(ptr: *anyopaque, mem: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const size = charge(mem.len);
        self.alloc.rawFree(mem, alignment, ra);
        self.outstanding -= size;
        _ = self.budget.fetchSub(size, .acq_rel);
    }

    fn scratch(self: *@This()) Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = allocate, .free = free, .resize = Allocator.noResize, .remap = Allocator.noRemap } };
    }

    pub fn init(alloc: Allocator) ?CheckpointSharing {
        return if (metadataEnabled() and sharingEnabled()) .{ .alloc = alloc } else null;
    }

    pub fn releaseSamples(self: *@This()) void {
        var iter = self.samples.valueIterator();
        while (iter.next()) |sample| self.scratch().free(sample.bytes);
        self.samples.deinit(self.scratch());
        self.samples = .empty;
        self.copied = 0;
    }

    pub fn deinit(self: *@This()) void {
        self.releaseSamples();
        self.hits.deinit(self.scratch());
        std.debug.assert(self.outstanding == 0);
    }

    fn observe(self: *@This(), writer: *const vector_block.StreamingWriter, dims: u32) void {
        if (self.disabled or writer.page.encoding != .float32) return;
        const bytes = writer.page.vector_data.items;
        const n = @as(usize, dims) * 4;
        const index = writer.count + writer.page.count - 1;
        if (index >= std.math.maxInt(u32) or n == 0 or n > bytes.len) return;
        self.recordChecksum(.{ .shard = writer.page.shard_id, .row = @intCast(index) }, writer.page.lastVectorChecksum(), bytes[bytes.len - n ..]) catch {
            self.disabled = true;
            self.releaseSamples();
        };
    }

    fn record(self: *@This(), at: Row, bytes: []const u8) !void {
        return self.recordChecksum(at, @import("antfly_hash").Crc32.hash(bytes), bytes);
    }

    fn recordChecksum(self: *@This(), at: Row, checksum: u32, bytes: []const u8) !void {
        self.live += 1;
        if (self.stopped or self.hits.items.len == hit_limit) return;
        // Give late repeats a chance, then stop hashing a unique stream.
        if (self.live == 2049 and self.hits.items.len < 32) {
            self.stopped = true;
            self.releaseSamples();
            return;
        }
        // Use the writer's CRC only to select a candidate. A collision
        // keeps the original row independent and earns no sampling credit.
        if (self.samples.getPtr(checksum)) |sample| {
            if (!std.mem.eql(u8, sample.bytes, bytes)) return;
            if (!sample.repeated) {
                sample.repeated = true;
                self.repeated_samples += 1;
            }
            try self.hits.append(self.scratch(), .{ .at = at, .from = sample.from });
            self.matched_bytes +|= bytes.len;
            // The retained hit list is sufficient for publication. Later
            // rows still count toward the minimum useful match fraction.
            if (self.hits.items.len == hit_limit) self.releaseSamples();
            return;
        }
        // A hot value justifies one expansion, regardless of its frequency.
        // Otherwise a few common vectors retain an unrelated unique tail.
        // Once several distinct payloads recur, admit a larger sample
        // before the early-stop check. Frequency alone earns no credit.
        const credit: usize = if (self.repeated_samples < 3) 8 else 128;
        const limit = @min(@as(usize, 65536), 256 + self.repeated_samples * credit);
        if (self.samples.count() >= limit) return;
        // Leave room for hit-list growth even when payloads fill the budget.
        if (self.budget.load(.monotonic) >= sample_limit - 8 * 1024 * 1024) {
            self.pressure = true;
            return;
        }
        const owned = try self.scratch().dupe(u8, bytes);
        errdefer self.scratch().free(owned);
        try self.samples.putNoClobber(self.scratch(), checksum, .{ .from = at, .bytes = owned });
        self.copied += bytes.len;
    }

    fn useful(self: *const @This()) bool {
        return !self.disabled and !self.stopped and self.hits.items.len > 0 and self.hits.items.len * 64 >= self.live;
    }

    // Require at least twice the incremental directory cost in potential
    // payload savings. This is an upper bound on reuse, not a device counter.
    fn worthwhile(self: *const @This(), blocks: []const ValidatedBlock) bool {
        if (!self.useful()) return false;
        var extra: usize = 0;
        for (blocks) |b| extra +|= 4 +| b.reader.count *| 8;
        return extra != 0 and self.matched_bytes / 2 >= extra;
    }

    /// Bind private staged blocks before publication. They are never mutated
    /// after readers can pin them. No disk sidecar or new I/O is required.
    pub fn attach(self: *const @This(), blocks: []const ValidatedBlock, previous: *const Opened, replacing: bool) !usize {
        if (!self.worthwhile(blocks)) return 0;
        var bytes: usize = 0;
        for (blocks) |b| {
            if (b.reader.generation != blocks[0].reader.generation or b.block.shared.directory != null or
                b.block.shared.refs.load(.acquire) != 1) return 0;
            bytes +|= b.reader.count *| 8;
        }
        if (bytes == 0 or bytes > image_limit) return 0;
        const remaining = if (replacing) catalog_limit else catalog_limit -| retainedMetadata(previous.blocks);
        if (bytes > remaining or !reserveMetadata(&metadata_used, bytes)) return 0;
        var owner = create: {
            errdefer _ = metadata_used.fetchSub(bytes, .acq_rel);
            const data = try self.alloc.alloc(u8, bytes);
            errdefer self.alloc.free(data);
            break :create try RetainedBlock.init(self.alloc, .{ .heap = data });
        };
        owner.shared.metadata_charge = bytes;
        defer owner.deinit(self.alloc);
        const data = owner.shared.payload.heap;
        @memset(data, 0);
        var cursor: usize = 0;
        var offset: usize = 0;
        for (blocks) |b| {
            while (cursor < self.hits.items.len and self.hits.items[cursor].at.shard == b.reader.shard_id) : (cursor += 1) {
                const hit = self.hits.items[cursor];
                if (hit.at.row >= b.reader.count) return error.InvalidVectorReference;
                writeSlot(data[offset..], hit);
            }
            offset += b.reader.count * 8;
        }
        if (cursor != self.hits.items.len) return error.InvalidVectorReference;
        offset = 0;
        for (blocks) |b| {
            const size = b.reader.count * 8;
            b.block.shared.directory = owner.retain();
            b.block.shared.representatives = data[offset..][0..size];
            offset += size;
        }
        return bytes;
    }

    fn writeSlot(rows: []u8, hit: Hit) void {
        const dst = rows[@as(usize, hit.at.row) * 8 ..][0..8];
        std.mem.writeInt(u32, dst[0..4], hit.from.shard, .little);
        std.mem.writeInt(u32, dst[4..8], hit.from.row + 1, .little);
    }

    fn append(self: *const @This(), cursor: *usize, alloc: Allocator, out: *std.ArrayList(u8), reader: vector_block.Reader) !void {
        const hits = self.hits.items;
        if (cursor.* == hits.len or hits[cursor.*].at.shard != reader.shard_id) return;
        const start = out.items.len;
        if (reader.count > (image_limit - 32 - start) / 8) return error.MetadataTooLarge;
        try out.appendNTimes(alloc, 0, reader.count * 8);
        while (cursor.* < hits.len and hits[cursor.*].at.shard == reader.shard_id) : (cursor.* += 1) {
            const hit = hits[cursor.*];
            if (hit.at.row >= reader.count) return error.InvalidVectorReference;
            writeSlot(out.items[start..], hit);
        }
    }
};

pub fn cacheCheckpoint(store: *const Store, validated: []const ValidatedBlock, capture: ?*const CheckpointSharing) !void {
    if (validated.len == 0 or !store.canMapPlaintextBlocks()) return;
    if (capture) |c| if (c.worthwhile(validated)) {
        writeMetadata(store, validated, true, c) catch |err| switch (err) {
            error.MetadataTooLarge => return writeMetadata(store, validated, false, null),
            else => return err,
        };
        return;
    };
    return writeMetadata(store, validated, false, null);
}

// Offline retrofit only. Live checkpoints must never rescan cold payloads.
pub fn cacheValidatedGeneration(store: *const Store, validated: []const ValidatedBlock) !void {
    if (validated.len == 0 or !store.canMapPlaintextBlocks()) return;
    if (sharingEnabled()) {
        writeMetadata(store, validated, true, null) catch |err| switch (err) {
            error.MetadataTooLarge => return writeMetadata(store, validated, false, null),
            else => return err,
        };
        return;
    }
    return writeMetadata(store, validated, false, null);
}

fn writeMetadata(store: *const Store, validated: []const ValidatedBlock, sharing: bool, capture: ?*const CheckpointSharing) !void {
    var cursor: usize = 0;
    const generation = validated[0].reader.generation;
    var builder: PayloadBuilder = .{};
    defer builder.seen.deinit(store.alloc);
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(store.alloc);
    try out.appendSlice(store.alloc, if (sharing) sharing_magic else image_magic);
    for (validated, 0..) |item, index| {
        if (item.reader.generation != generation or item.block.shared.payload != .mapped) return;
        const stamp = item.block.shared.payload.mapped.file_stamp orelse return;
        const pos = out.items.len;
        if (frame_size + 32 + @as(usize, if (sharing) 4 else 0) > image_limit - pos) return error.MetadataTooLarge;
        try out.appendSlice(store.alloc, &stamp);
        try out.appendNTimes(store.alloc, 0, if (sharing) 12 else 8);
        try item.reader.appendMetadata(store.alloc, &out, image_limit - 32);
        std.mem.writeInt(u32, out.items[pos + 32 ..][0..4], item.reader.shard_id, .little);
        const end = out.items.len;
        if (sharing) {
            if (capture) |c| {
                try c.append(&cursor, store.alloc, &out, item.reader);
            } else try builder.append(store.alloc, &out, validated, index);
            std.mem.writeInt(u32, out.items[pos + 40 ..][0..4], @intCast(out.items.len - end), .little);
        }
        std.mem.writeInt(u32, out.items[pos + 36 ..][0..4], @intCast(out.items.len - pos - frame_size - @as(usize, if (sharing) 4 else 0)), .little);
    }
    var digest: [32]u8 = undefined;
    if (capture) |c| if (cursor != c.hits.items.len) return error.InvalidVectorReference;
    image_hash.hash(out.items, &digest, .{});
    try out.appendSlice(store.alloc, &digest);
    const path = try metadataPath(store, generation);
    defer store.alloc.free(path);
    try atomicReplace(store.alloc, store.storage, path, out.items);
}

fn attachMetadata(store: *Store, blocks: []RetainedBlock, cancellation: CancellationToken) !void {
    var start: usize = 0;
    var budget: usize = catalog_limit;
    var buffer: ?[]u8 = null;
    defer if (buffer) |scratch| store.alloc.free(scratch);
    while (start < blocks.len and budget > 0) {
        try cancellation.check();
        const generation = store.manifest_segments[start].generation;
        var end = start + 1;
        while (end < blocks.len and store.manifest_segments[end].generation == generation) end += 1;
        budget -= attachGeneration(store, store.manifest_segments[start..end], blocks[start..end], budget, &buffer) catch 0;
        start = end;
    }
}

fn coldMetadata(mapping: RetainedBlock.MappedPayload, alloc: Allocator, buffer: *?[]u8) !?[]u8 {
    if (comptime builtin.os.tag != .linux) return null;
    if (mapping.bytes.len < 256 * 1024 or mapping.try_read_into == null) return null;
    var pages: [image_limit / std.heap.page_size_min]u8 = undefined;
    const count = try std.math.divCeil(usize, mapping.bytes.len, std.heap.pageSize());
    if (std.os.linux.mincore(mapping.bytes.ptr, mapping.bytes.len, &pages) == 0) {
        for (pages[0..count]) |state| {
            if (state & 1 == 0) break;
        } else return null;
    }
    if (buffer.* == null) buffer.* = try alloc.alloc(u8, 1024 * 1024);
    return buffer.*;
}

fn attachGeneration(store: *Store, segments: []const vector_manifest.Segment, blocks: []RetainedBlock, budget: usize, buffer: *?[]u8) !usize {
    const path = try metadataPath(store, segments[0].generation);
    defer store.alloc.free(path);
    var mapping = try store.storage.mapFreshImmutableArtifact(store.alloc, path, .preserve_cached);
    var pinned = RetainedBlock.init(store.alloc, .{ .mapped = mapping }) catch |err| {
        mapping.deinit();
        return err;
    };
    defer pinned.deinit(store.alloc);
    const bytes = mapping.bytes;
    if (bytes.len > @min(budget, image_limit) or bytes.len < image_magic.len + 32) return 0;

    if (!reserveMetadata(&metadata_used, bytes.len)) return 0;
    pinned.shared.metadata_charge = bytes.len;
    const body = bytes[0 .. bytes.len - 32];
    // The digest consumes every byte. Avoid triggering a mapped fault on
    // the first page before the sequential reads have populated the cache.
    var digest: [32]u8 = undefined;
    if (try coldMetadata(mapping, store.alloc, buffer)) |scratch| {
        var hash = image_hash.init(.{});
        var pos: usize = 0;
        while (pos < bytes.len) {
            const dst = scratch[0..@min(scratch.len, bytes.len - pos)];
            try mapping.readAllAt(dst, pos);
            hash.update(dst[0..@min(dst.len, body.len -| pos)]);
            pos += dst.len;
        }
        hash.final(&digest);
    } else image_hash.hash(body, &digest, .{});
    if (!std.mem.eql(u8, &digest, bytes[body.len..])) return 0;
    const extended = std.mem.startsWith(u8, body, sharing_magic);
    if (!extended and !std.mem.startsWith(u8, body, image_magic)) return 0;
    const header: usize = if (extended) frame_size + 4 else frame_size;
    // The paired replay admits the same metadata in both arms. Only the
    // control ignores on-disk redirects. Live writers remain identical.
    const ignore_redirects = builtin.is_test and @import("dense_perf_experiments.zig").enabled("ANTFLY_BENCH_IGNORE_IMAGE_REDIRECTS");
    const use_representatives = extended and sharingEnabled() and !ignore_redirects;
    var rest: []const u8 = body[image_magic.len..];
    // Validate all framing before attaching any leases. Partial generation
    // compaction may leave gaps in the active shard sequence.
    var which: usize = 0;
    var last: ?u32 = null;
    while (rest.len != 0) {
        if (rest.len < header) return 0;
        const shard = std.mem.readInt(u32, rest[32..36], .little);
        const size = std.mem.readInt(u32, rest[36..40], .little);
        if (size == 0 or size > rest.len - header) return 0;
        if (extended) {
            const extra = std.mem.readInt(u32, rest[40..44], .little);
            if (extra >= size or extra % 8 != 0) return 0;
        }
        if (last) |prev| if (shard <= prev) return 0;
        last = shard;
        if (which < segments.len and shard == segments[which].shard_id) {
            const stamp = blocks[which].shared.payload.mapped.file_stamp orelse return 0;
            if (!std.mem.eql(u8, &stamp, rest[0..32])) return 0;
            which += 1;
        }
        rest = rest[header..][size..];
    }
    if (which != segments.len) return 0;
    rest = body[image_magic.len..];
    which = 0;
    while (which < segments.len) {
        const shard = std.mem.readInt(u32, rest[32..36], .little);
        const size = std.mem.readInt(u32, rest[36..40], .little);
        if (shard == segments[which].shard_id) {
            const shared = blocks[which].shared;
            shared.directory = pinned.retain();
            const extra = if (extended) std.mem.readInt(u32, rest[40..44], .little) else 0;
            shared.image = rest[header..][0 .. size - extra];
            if (use_representatives) shared.representatives = rest[header..][size - extra .. size];
            which += 1;
        }
        rest = rest[header..][size..];
    }
    return bytes.len;
}

fn validateCompact(bytes: []const u8, image: []const u8, d: vector_manifest.Segment) !vector_block.Reader {
    if (bytes.len != d.bytes) return error.VectorBlockDescriptorMismatch;
    const r = try vector_block.Reader.initWithMetadata(bytes, image, d.admission_checksum);
    if (r.generation != d.generation or r.shard_id != d.shard_id or r.covered_source_sequence != d.covered_source_sequence) return error.VectorBlockDescriptorMismatch;
    return r;
}

// Validation lanes do not share the store allocator. Account for complete
// pages, including the page holding the final lease.
fn allocateLookupImage(used: *std.atomic.Value(usize), size: usize) !?RetainedBlock {
    if (size == 0 or size > image_limit) return null;
    const page = std.heap.pageSize();
    const charge = std.mem.alignForward(usize, size, page) + std.mem.alignForward(usize, @sizeOf(RetainedBlock.Shared), page);
    if (!reserveWithin(used, charge, catalog_limit)) return null;
    errdefer _ = used.fetchSub(charge, .acq_rel);
    if (!reserveMetadata(&metadata_used, charge)) return error.MetadataBudgetExhausted;
    errdefer _ = metadata_used.fetchSub(charge, .acq_rel);
    const allocator = std.heap.page_allocator;
    const bytes = try allocator.alloc(u8, size);
    errdefer allocator.free(bytes);
    const owner = try RetainedBlock.init(allocator, .{ .heap = bytes });
    owner.shared.metadata_charge = charge;
    return owner;
}

fn retainDigestMetadata(block: RetainedBlock, reader: *vector_block.Reader, used: *std.atomic.Value(usize)) !void {
    if (block.shared.directory != null or reader.compact.len != 0) return;
    const size = reader.digestMetadataSize() orelse return;
    var owner = try allocateLookupImage(used, size) orelse return;
    errdefer {
        _ = used.fetchSub(owner.shared.metadata_charge, .acq_rel);
        owner.deinit(std.heap.page_allocator);
    }
    reader.* = try reader.withDigestMetadata(owner.shared.payload.heap);
    block.shared.directory = owner;
}

// One private append cursor per lane. Only immutable, disjoint slices escape.
// Sharing pages across small blocks bounds rounding loss without making
// retirement of one block depend on the lifetime of the whole catalog.
// Capture lookup policy once per generation. Each validation lane owns
// its own page cursor, just like the single staged checkpoint writer.
const PrefixPolicy = struct {
    small: bool = false,
    references: bool = false,

    fn configured() PrefixPolicy {
        const perf = @import("dense_perf_experiments.zig");
        return .{
            .small = perf.enabled("ANTFLY_EXPERIMENT_SMALL_VECTOR_PREFIXES"),
            .references = perf.linuxDefault("ANTFLY_EXPERIMENT_COMPACT_VECTOR_REFERENCES"),
        };
    }

    fn pages(self: PrefixPolicy) PrefixPages {
        return .{ .small = self.small, .references = self.references };
    }
};

const PrefixPages = struct {
    owner: ?RetainedBlock = null,
    offset: usize = 0,
    small: bool = false,
    references: bool = false,

    fn release(self: *@This()) void {
        if (self.owner) |*owner| owner.deinit(std.heap.page_allocator);
        self.* = .{};
    }

    fn attach(self: *@This(), block: RetainedBlock, reader: *vector_block.Reader, used: *std.atomic.Value(usize)) !void {
        if (block.shared.directory != null or reader.compact.len != 0 or
            reader.count == 0 or (!self.small and reader.count < 256)) return;
        const size = reader.count * @sizeOf(u16);
        const extra = if (self.references) reader.referenceColumnSize() else 0;
        if (self.owner == null or self.owner.?.shared.payload.heap.len - self.offset < size + extra) {
            // Prefer keeping prefix coverage when the larger allocation
            // cannot fit. All memory is charged to the same generation lease.
            const larger = if (extra != 0)
                allocateLookupImage(used, @max(256 * 1024, size + extra)) catch null
            else
                null;
            if (larger) |owner| {
                if (self.owner) |*old| old.deinit(std.heap.page_allocator);
                self.owner = owner;
                self.offset = 0;
            } else if (self.owner == null or self.owner.?.shared.payload.heap.len - self.offset < size) {
                if (self.owner) |*old| old.deinit(std.heap.page_allocator);
                self.owner = null;
                self.offset = 0;
                self.owner = try allocateLookupImage(used, @max(64 * 1024, size)) orelse return;
            }
        }
        const owner = self.owner.?;
        const bytes = owner.shared.payload.heap[self.offset..][0..size];
        reader.* = try reader.withHashPrefixes(bytes);
        block.shared.directory = owner.retain();
        self.offset += size;
        const tail = owner.shared.payload.heap[self.offset..];
        if (extra != 0 and tail.len >= extra) {
            if (reader.withReferenceColumn(tail[0..extra])) |indexed| {
                reader.* = indexed;
                self.offset += extra;
            }
        }
    }
};

// Adjacent blocks can share a lease. Counting a fragmented lease twice is
// conservative. The process budget is charged exactly once at allocation.
fn retainedMetadata(blocks: []const RetainedBlock) usize {
    var last: ?*RetainedBlock.Shared = null;
    var charge: usize = 0;
    for (blocks) |block| if (block.shared.directory) |dir| {
        if (last != dir.shared) charge +|= dir.shared.metadata_charge;
        last = dir.shared;
    };
    return charge;
}

/// Only private, validated blocks may receive new directories. This runs
/// outside publication locks. Already-published leases are never mutated.
pub fn attachStagedPrefixes(validated: []ValidatedBlock, retained: []const RetainedBlock, cancellation: CancellationToken) !void {
    return attachStagedPrefixesWithPolicy(validated, retained, cancellation, .configured());
}

fn attachStagedPrefixesWithPolicy(validated: []ValidatedBlock, retained: []const RetainedBlock, cancellation: CancellationToken, policy: PrefixPolicy) !void {
    var pages = policy.pages();
    defer pages.release();
    var used = std.atomic.Value(usize).init(retainedMetadata(retained));
    for (validated) |*item| {
        try cancellation.check();
        if (item.block.shared.refs.load(.acquire) != 1) continue;
        pages.attach(item.block, &item.reader, &used) catch continue;
    }
}

/// Map on the owning thread so storage and allocator lifetimes are unchanged.
/// Workers own disjoint reader slots and optional private digest images.
/// A stale descriptor or unavailable mapping takes the normal refresh/read path.
fn openColdMappedBlocks(store: *Store, blocks: []RetainedBlock, readers: []vector_block.Reader, control: OpenControl) !bool {
    const cancellation = control.cancellation;
    if (!store.canMapPlaintextBlocks()) return false;
    var mapped: usize = 0;
    var admitted = false;
    const use_metadata = metadataEnabled();
    defer if (!admitted) {
        for (blocks[0..mapped]) |*block| block.deinit(store.alloc);
    };
    for (store.manifest_segments, blocks) |descriptor, *block| {
        try cancellation.check();
        const path = try store.blockPathAlloc(descriptor.generation, descriptor.shard_id);
        defer store.alloc.free(path);
        // A cached fd can refer to an older inode with the same name.
        var mapping = if (use_metadata)
            store.storage.mapFreshImmutableArtifact(store.alloc, path, .preserve_cached) catch return false
        else
            store.storage.mapDirectImmutableArtifact(store.alloc, path) catch return false;
        errdefer mapping.deinit();
        block.* = try RetainedBlock.init(store.alloc, .{ .mapped = mapping });
        mapped += 1;
    }
    if (use_metadata) try attachMetadata(store, blocks, cancellation);
    const resident = @import("dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_RESIDENT_DIGEST_METADATA");
    const prefixes = @import("dense_perf_experiments.zig").linuxDefault("ANTFLY_EXPERIMENT_VECTOR_HASH_PREFIXES");
    const Validation = struct {
        resident: bool,
        prefixes: bool,
        prefix_policy: PrefixPolicy,
        open_reads: ColdOpenReads,
        used: std.atomic.Value(usize) = .init(0),
        descriptors: []const vector_manifest.Segment,
        blocks: []const RetainedBlock,
        readers: []vector_block.Reader,
        failed: std.atomic.Value(bool) = .init(false),
        cancellation: CancellationToken,
        admission: OpenControl,
        canceled: std.atomic.Value(bool) = .init(false),

        pub fn runLane(self: *@This(), lane: usize, lanes: usize) void {
            const from = self.blocks.len * lane / lanes;
            const to = self.blocks.len * (lane + 1) / lanes;
            var pages = self.prefix_policy.pages();
            defer pages.release();
            var pacing: OpenControl.Lane = .{};
            for (from..to) |i| {
                self.admission.pace(&pacing);
                if (self.cancellation.is_cancelled_fn != null and self.cancellation.isCancelled()) {
                    self.canceled.store(true, .release);
                    return;
                }
                const shared = self.blocks[i].shared;
                defer if (builtin.is_test) {
                    if (self.admission.progress) |p| _ = p.fetchAdd(1, .monotonic);
                };
                if (shared.directory != null) {
                    if (validateCompact(shared.payload.mapped.bytes, shared.image, self.descriptors[i])) |reader| {
                        if (shared.representatives.len / 8 != reader.count) shared.representatives = &.{};
                        self.readers[i] = reader;
                        continue;
                    } else |_| {}
                }
                // A lane may only consult its own completed readers.
                const previous = if (i > from) &self.readers[i - 1] else null;
                self.readers[i] = validateColdMappedBlock(shared.payload.mapped.bytes, self.descriptors[i], self.open_reads, previous) catch {
                    self.failed.store(true, .monotonic);
                    return;
                };
                if (self.resident) retainDigestMetadata(self.blocks[i], &self.readers[i], &self.used) catch {};
                if (self.prefixes) pages.attach(self.blocks[i], &self.readers[i], &self.used) catch {};
            }
        }
    };
    var validation: Validation = .{
        .descriptors = store.manifest_segments,
        .cancellation = cancellation,
        .admission = control,
        .blocks = blocks,
        .readers = readers,
        .resident = resident,
        .prefixes = prefixes,
        .prefix_policy = if (prefixes) .configured() else .{},
        .open_reads = .configured(store.manifest_segments, blocks),
    };
    if ((resident or prefixes) and use_metadata) validation.used.store(retainedMetadata(blocks), .monotonic);
    @import("cold_recovery.zig").run(&validation);
    // All lanes have joined. An interrupted generation cannot fall back to
    // opening its blocks individually or expose uninitialized reader slots.
    if (validation.canceled.load(.acquire)) return error.Canceled;
    try cancellation.check();
    admitted = !validation.failed.load(.monotonic);
    // Diagnostic only. On the disposable read-only fixture the observer
    // can now advise away clean vector pages without tearing down the DB.
    // Never alter an existing serving owner's shared translations.
    if (builtin.is_test and builtin.os.tag == .linux and admitted and
        @import("antfly_platform").env.getenvBool("ANTFLY_BENCH_RETAINED_DROP_VECTORS"))
    {
        for (blocks) |block| block.discardResidentPages();
    }
    // Workers never free mappings through a caller-owned allocator.
    if (admitted and use_metadata) for (blocks, readers) |block, reader| {
        const shared = block.shared;
        if (reader.compact.len == 0 and reader.residentDigestBytes() == 0 and reader.hash_prefixes.len == 0) if (shared.directory) |*dir| {
            dir.deinit(shared.alloc);
            shared.directory = null;
            shared.image = &.{};
            shared.representatives = &.{};
        };
    };
    return admitted;
}

fn readBlockValidated(store: *const Store, descriptor: vector_manifest.Segment) !ValidatedBlock {
    const path = try store.blockPathAlloc(descriptor.generation, descriptor.shard_id);
    defer store.alloc.free(path);
    if (store.directoryScope()) |owner| {
        if (descriptor.bytes > max_block_bytes) return error.VectorBlockTooLarge;
        const protected = try protected_block.Block.open(store.alloc, store.storage, path, owner, descriptor.generation, descriptor.shard_id, descriptor.bytes);
        errdefer protected.destroy(store.alloc);
        const reader = protected.directory.reader;
        if (reader.generation != descriptor.generation or reader.shard_id != descriptor.shard_id or
            reader.covered_source_sequence != descriptor.covered_source_sequence or reader.admissionChecksum() != descriptor.admission_checksum)
            return error.VectorBlockDescriptorMismatch;
        return .{ .block = try RetainedBlock.init(store.alloc, .{ .protected = protected }), .reader = reader };
    }
    if (store.storage.vtable.authenticated_immutable_ranges) {
        if (descriptor.bytes > max_block_bytes) return error.VectorBlockTooLarge;
        const range = try RetainedBlock.RangeBlock.open(store.alloc, store.storage, path, descriptor.bytes);
        errdefer range.destroy(store.alloc);
        const reader = range.directory.reader;
        if (reader.generation != descriptor.generation or reader.shard_id != descriptor.shard_id or
            reader.covered_source_sequence != descriptor.covered_source_sequence or reader.admissionChecksum() != descriptor.admission_checksum)
            return error.VectorBlockDescriptorMismatch;
        return .{ .block = try RetainedBlock.init(store.alloc, .{ .ranges = range }), .reader = reader };
    }
    const mapped = store.storage.mapValidatedImmutableArtifact(store.alloc, path, false, descriptor, vector_block.Reader, validateBlockBytes) catch |err| switch (err) {
        error.FileNotFound => return error.MissingVectorBlock,
        error.EmptySegment => return error.VectorBlockDescriptorMismatch,
        else => return err,
    };
    if (mapped) |validated| {
        var owned = validated.artifact;
        errdefer owned.deinit();
        return .{ .block = try RetainedBlock.init(store.alloc, .{ .mapped = owned }), .reader = validated.reader };
    }
    const bytes = store.storage.readFileAlloc(store.alloc, path, boundedReadLimit(max_block_bytes)) catch |err| switch (err) {
        error.FileNotFound => return error.MissingVectorBlock,
        else => return err,
    };
    errdefer store.alloc.free(bytes);
    const reader = try validateBlockBytes(bytes, descriptor);
    return .{ .block = try RetainedBlock.init(store.alloc, .{ .heap = bytes }), .reader = reader };
}

const ColdOpenReads = enum {
    normal,
    planned,
    edges,

    // Estimate the exposure to speculative fault-driven reads. A shard
    // has two sequential metadata runs. Charge at most a 128 KiB window
    // per end and never more than a quarter of the actual file. Compact
    // metadata images normally don't need either scan.
    const min_risk = 64 * 1024 * 1024;
    const max_risk_per_file = 256 * 1024;

    fn exposure(bytes: u64) u64 {
        return if (bytes < OpenEdges.limit) 0 else @min(max_risk_per_file, bytes / 4);
    }

    fn automatic(risk: u64, limit: u64) ColdOpenReads {
        if (limit == 0 or risk < @max(min_risk, limit / 8)) return .normal;
        return .edges;
    }

    fn configured(descriptors: []const vector_manifest.Segment, blocks: []const RetainedBlock) ColdOpenReads {
        if (comptime builtin.os.tag != .linux) return .normal;
        const perf = @import("dense_perf_experiments.zig");
        const edges = perf.enabledOverride("ANTFLY_EXPERIMENT_VECTOR_OPEN_EDGES");
        if (edges orelse false) return .edges;
        if (perf.enabledOverride("ANTFLY_EXPERIMENT_VECTOR_OPEN_PLAN")) |on|
            return if (on) .planned else .normal;
        if (edges != null or !perf.linuxStorageDefaults() or blocks.len < min_risk / max_risk_per_file) return .normal;
        var risk: u64 = 0;
        for (descriptors, blocks) |d, b| {
            if (b.shared.directory == null) risk +|= exposure(d.bytes);
        }
        if (risk < min_risk) return .normal;
        return automatic(risk, @import("antfly_platform").process_memory.systemEnvelope().limit_bytes);
    }
};

/// Adjacent shards typically have similar key and row counts. Hint the
/// header with its key run and the footer with its index, avoiding separate
/// synchronous faults to learn each length. Sizes only influence readahead.
/// All slicing and checksums still use the current file's verified offsets.
const OpenEdges = struct {
    head: usize,
    tail: usize,

    const limit = 64 * 1024;

    fn estimate(len: usize, rows: usize, key_bytes: usize, index_bytes: usize) ?OpenEdges {
        if (rows == 0 or len < limit) return null;
        const page = std.heap.pageSize();
        const head: usize = @min(limit, rows *| key_bytes +| page);
        const tail: usize = @min(limit, index_bytes +| index_bytes / 8 +| page);
        if (head + tail > len / 4) return null;
        return .{ .head = head, .tail = tail };
    }

    fn predict(len: usize, generation: u64, previous: ?*const vector_block.Reader) ?OpenEdges {
        const prior = previous orelse return null;
        if (prior.generation != generation or prior.compact.len != 0 or prior.count == 0 or prior.encoding == .artifact_reference) return null;
        return estimate(len, prior.count, prior.sourceIdentityAt(0).key.len, prior.data.len - prior.index_offset);
    }
};

fn validateColdMappedBlock(bytes: []align(std.heap.page_size_min) u8, descriptor: vector_manifest.Segment, policy: ColdOpenReads, previous: ?*const vector_block.Reader) !vector_block.Reader {
    if (comptime builtin.os.tag != .linux) return validateBlockBytes(bytes, descriptor);
    if (policy != .normal) {
        if (bytes.len != descriptor.bytes) return error.VectorBlockDescriptorMismatch;
        var header: vectorindex.mapped_checksum_read.Hint = .{};
        var footer: vectorindex.mapped_checksum_read.Hint = .{};
        defer header.release();
        defer footer.release();
        if (policy == .edges) {
            if (OpenEdges.predict(bytes.len, descriptor.generation, previous)) |plan| {
                header = vectorindex.mapped_checksum_read.advise(bytes[0..plan.head]);
                footer = vectorindex.mapped_checksum_read.advise(bytes[bytes.len - plan.tail ..]);
            }
        }
        return validateDescriptor(try vector_block.Reader.initMapped(bytes), descriptor);
    }
    std.posix.madvise(bytes.ptr, bytes.len, std.posix.MADV.NORMAL) catch return validateBlockBytes(bytes, descriptor);
    defer if (!@import("dense_perf_experiments.zig").FrozenMappingAdvice.normal(.vector)) {
        std.posix.madvise(bytes.ptr, bytes.len, std.posix.MADV.RANDOM) catch {};
    };
    return validateBlockBytes(bytes, descriptor);
}

fn validateBlockBytes(bytes: []const u8, descriptor: vector_manifest.Segment) !vector_block.Reader {
    if (bytes.len != descriptor.bytes) return error.VectorBlockDescriptorMismatch;
    return validateDescriptor(try vector_block.Reader.init(bytes), descriptor);
}

fn validateDescriptor(reader: vector_block.Reader, descriptor: vector_manifest.Segment) !vector_block.Reader {
    if (reader.generation != descriptor.generation or reader.shard_id != descriptor.shard_id or
        reader.covered_source_sequence != descriptor.covered_source_sequence or reader.admissionChecksum() != descriptor.admission_checksum)
        return error.VectorBlockDescriptorMismatch;
    return reader;
}

fn boundedReadLimit(max_bytes: usize) usize {
    return std.math.add(usize, max_bytes, 1) catch std.math.maxInt(usize);
}

fn atomicReplace(alloc: Allocator, storage: lsm_backend.Storage, path: []const u8, contents: []const u8) !void {
    try generation_publication.replaceImmutable(alloc, storage, path, contents);
}

test "vector block store remaps stale descriptors after cross-view replacement" {
    if (builtin.os.tag != .linux and (builtin.os.tag != .macos or !builtin.link_libc)) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var directory = try @import("../common/test_directory.zig").TestDirectory.init("vector-remap");
    defer directory.cleanup();
    const root = directory.path();
    var reader_storage = try lsm_backend.NativeStorage.init(alloc, .threaded);
    defer reader_storage.deinit();
    var writer_storage = try lsm_backend.NativeStorage.init(alloc, .threaded);
    defer writer_storage.deinit();

    var store = try Store.open(alloc, writer_storage.storage(), root);
    defer store.deinit();
    const path = try store.blockPathAlloc(1, 0);
    defer alloc.free(path);
    try writer_storage.storage().writeFileAbsolute(path, "stale");
    _ = try reader_storage.storage().fileSize(path);

    var block_writer = try vector_block.Writer.init(alloc, 1, 0, 1, 0);
    defer block_writer.deinit();
    try block_writer.appendVector("artifact-a", 0, 1, &.{ 1.0, 2.0 });
    const bytes = try block_writer.build();
    defer alloc.free(bytes);
    try store.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = bytes }}, true);

    var opened = try Store.openWithBlocks(alloc, reader_storage.storage(), root);
    defer opened.deinit();
    try std.testing.expect(opened.blocks[0].shared.payload == .mapped);
    const vector = (try opened.get("artifact-a", 0, 1)).vector;
    var decoded: [2]f32 = undefined;
    try std.testing.expectEqualSlices(f32, &.{ 1.0, 2.0 }, try vector.decodeExactInto(&decoded));
}

test "cold mapped vector blocks retain digest metadata without changing export or version fences" {
    const a = std.testing.allocator;
    const seq = @as(u64, 1) << 40;
    var writer = try vector_block.Writer.init(a, 1, 0, 1, seq + 20);
    defer writer.deinit();
    var keys: [9][32]u8 = undefined;
    for (&keys, 0..) |*key, i| key.* = @splat(@intCast(i));
    std.mem.sort([32]u8, &keys, {}, struct {
        fn less(_: void, lhs: [32]u8, rhs: [32]u8) bool {
            return vector_block.keyHash(&lhs) < vector_block.keyHash(&rhs);
        }
    }.less);
    for (&keys, 0..) |*key, i| {
        try writer.appendVector(key, seq + i, seq + 9 - i, if (i % 2 == 0) &.{ 2, -3 } else &.{ 1, 2, 3 });
    }
    const data = try writer.build();
    defer a.free(data);
    const native = try vector_block.Reader.init(data);
    const rows = try a.alloc(u8, native.digestMetadataSize().?);
    defer a.free(rows);
    try std.testing.expectError(error.InvalidMetadataSize, native.withDigestMetadata(rows[1..]));
    const resident = try native.withDigestMetadata(rows);
    for (&keys, 0..) |*key, i| {
        const hash = vector_block.keyHash(key);
        try std.testing.expectEqual(i, resident.sourceIndex(key, hash).?);
        try std.testing.expectEqualDeep(try native.locationAt(i), try resident.locateHashed(key, hash, seq + i, seq + 9 - i));
        try std.testing.expect((try resident.locateHashed(key, hash, seq + i - 1, null)) == .missing);
    }
    var original: std.ArrayList(u8) = .empty;
    defer original.deinit(a);
    var exported: std.ArrayList(u8) = .empty;
    defer exported.deinit(a);
    try native.appendMetadata(a, &original, 4096);
    try resident.appendMetadata(a, &exported, 4096);
    try std.testing.expectEqualSlices(u8, original.items, exported.items);
}

test "cold mapped vector blocks retain digest metadata through an old lease and preserve payload checks" {
    const a = std.testing.allocator;
    const before = metadata_used.load(.acquire);
    {
        var writer = try vector_block.Writer.init(a, 1, 0, 1, 42);
        defer writer.deinit();
        const key: [32]u8 = @splat(37);
        try writer.appendVector(&key, 42, 3, &.{ 1, 2 });
        const bytes = try writer.build();
        var native = try vector_block.Reader.init(bytes);
        var block = try RetainedBlock.init(a, .{ .heap = bytes });
        var owner = true;
        defer if (owner) block.deinit(a);
        var budget = std.atomic.Value(usize).init(catalog_limit);
        try retainDigestMetadata(block, &native, &budget);
        try std.testing.expectEqual(0, native.residentDigestBytes());
        try std.testing.expect((try native.get(&key, 42, 3)) == .vector);
        budget.store(0, .monotonic);
        try retainDigestMetadata(block, &native, &budget);
        try std.testing.expectEqual(72, native.residentDigestBytes());
        const original = try vector_block.Reader.init(bytes);
        try std.testing.expectEqualDeep(try original.locationAt(0), try native.locationAt(0));
        try std.testing.expectEqualDeep(original.sourceIdentityAt(0), native.sourceIdentityAt(0));
        const hash = original.indexHashAt(0);
        try std.testing.expectEqual(hash, native.indexHashAt(0));
        try std.testing.expectEqual(0, native.sourceIndex(&key, hash).?);
        const other: [32]u8 = @splat(38);
        try std.testing.expect(native.sourceIndex(&other, hash) == null);
        try std.testing.expect((try native.locateHashed(&other, hash, 42, null)) == .missing);
        try std.testing.expectError(error.VectorBlockRevisionMismatch, native.get(&key, 42, 4));
        try std.testing.expectEqual(before + budget.load(.acquire), metadata_used.load(.acquire));
        var lease = block.retain();
        defer lease.deinit(a);
        block.deinit(a);
        owner = false;
        try std.testing.expect((try native.get(&key, 41, null)) == .missing);
        try std.testing.expect((try native.get(&key, 42, 3)) == .vector);
        const offset = (try native.locationAt(0)).vector.vector_offset;
        bytes[offset] ^= 1;
        try std.testing.expectError(error.VectorBlockPayloadChecksumMismatch, native.get(&key, 42, 3));
    }
    try std.testing.expectEqual(before, metadata_used.load(.acquire));
}

test "storage.vector_block_store staged references honor the cold lookup policy before publication" {
    const a = std.testing.allocator;
    const before = metadata_used.load(.acquire);
    var writer = try vector_block.Writer.initWithEncoding(a, 1, 0, 1, 42, .artifact_reference);
    defer writer.deinit();
    const digest: [32]u8 = @splat(29);
    try writer.appendEncodedVector("key", 42, 3, 768, &digest, 1);
    const bytes = try writer.build();
    defer a.free(bytes);
    const native = try vector_block.Reader.init(bytes);
    for ([_]bool{ false, true }) |compact| {
        const policy = PrefixPolicy{ .small = true, .references = compact };
        var inputs = [_]ValidatedBlock{.{
            .block = try RetainedBlock.init(a, .{ .heap = try a.dupe(u8, bytes) }),
            .reader = undefined,
        }};
        const staged = &inputs[0];
        defer staged.deinit(a);
        staged.reader = try vector_block.Reader.init(staged.block.bytes());
        const cancelled = std.atomic.Value(bool).init(true);
        try std.testing.expectError(error.Canceled, attachStagedPrefixesWithPolicy(&inputs, &.{}, .fromAtomic(&cancelled), policy));
        {
            var pinned = staged.block.retain();
            defer pinned.deinit(a);
            try attachStagedPrefixesWithPolicy(&inputs, &.{}, .none, policy);
            try std.testing.expect(staged.block.shared.directory == null);
        }
        try attachStagedPrefixesWithPolicy(&inputs, &.{}, .none, policy);
        try std.testing.expectEqual(1, staged.reader.hash_prefixes.len);
        try std.testing.expectEqual(if (compact) native.referenceColumnSize() else 0, staged.reader.reference_column.len);
        const hash = vector_block.keyHash("key");
        for ([_]u64{ 41, 42 }) |cut| {
            try std.testing.expectEqualDeep(try native.locateHashed("key", hash, cut, null), try staged.reader.locateHashed("key", hash, cut, null));
        }
        try std.testing.expectError(error.VectorBlockRevisionMismatch, staged.reader.locateHashed("key", hash, 42, 4));
    }
    try std.testing.expectEqual(before, metadata_used.load(.acquire));
}

test "storage.vector_block_store compact references share a bounded lease and fall back under pressure" {
    const a = std.testing.allocator;
    const before = metadata_used.load(.acquire);
    {
        var writer = try vector_block.Writer.initWithEncoding(a, 1, 0, 1, 42, .artifact_reference);
        defer writer.deinit();
        const digest: [32]u8 = @splat(29);
        try writer.appendEncodedVector("key", 42, 3, 768, &digest, 1);
        const bytes = try writer.build();
        var block = try RetainedBlock.init(a, .{ .heap = bytes });
        defer block.deinit(a);
        var next = try RetainedBlock.init(a, .{ .heap = try a.dupe(u8, bytes) });
        defer next.deinit(a);
        var reader = try vector_block.Reader.init(bytes);
        var successor = try vector_block.Reader.init(next.bytes());
        var pages: PrefixPages = .{ .references = true };
        defer pages.release();
        var used = std.atomic.Value(usize).init(0);
        try pages.attach(block, &reader, &used);
        try std.testing.expectEqual(0, reader.hash_prefixes.len);
        pages.small = true;
        used.store(catalog_limit, .monotonic);
        try pages.attach(block, &reader, &used);
        try std.testing.expect(block.shared.directory == null);
        used.store(0, .monotonic);
        try pages.attach(block, &reader, &used);
        const charge = used.load(.acquire);
        try pages.attach(next, &successor, &used);
        try std.testing.expectEqual(charge, used.load(.acquire));
        try std.testing.expectEqual(before + charge, metadata_used.load(.acquire));
        try std.testing.expectEqual(block.shared.directory.?.shared, next.shared.directory.?.shared);
        try std.testing.expect(reader.reference_column.len != 0);
        try std.testing.expect(reader.reference_column.ptr != successor.reference_column.ptr);
        pages.release();
        try std.testing.expectEqualSlices(u8, &digest, (try reader.get("key", 42, 3)).vector.bytes);
        try std.testing.expectEqualSlices(u8, &digest, (try successor.get("key", 42, 3)).vector.bytes);
        var fallback = try RetainedBlock.init(a, .{ .heap = try a.dupe(u8, bytes) });
        defer fallback.deinit(a);
        var limited = try vector_block.Reader.init(fallback.bytes());
        pages = .{ .small = true, .references = true };
        used.store(catalog_limit - 128 * 1024, .monotonic);
        try pages.attach(fallback, &limited, &used);
        try std.testing.expectEqual(1, limited.hash_prefixes.len);
        // The preferred 256 KiB slab does not fit. A single tiny column
        // can still use the unused tail of the ordinary 64 KiB slab.
        try std.testing.expectEqual(reader.referenceColumnSize(), limited.reference_column.len);
        try std.testing.expect(used.load(.acquire) <= catalog_limit);
        try std.testing.expectEqualSlices(u8, &digest, (try limited.get("key", 42, 3)).vector.bytes);
    }
    try std.testing.expectEqual(before, metadata_used.load(.acquire));
}

test "cold mapped vector blocks narrow by prefix but verify keys, revisions, tombstones and bytes" {
    const a = std.testing.allocator;
    const before = metadata_used.load(.acquire);
    {
        var writer = try vector_block.Writer.init(a, 1, 0, 1, 5);
        defer writer.deinit();
        var keys: [512]u32 = undefined;
        for (&keys, 0..) |*key, i| key.* = @intCast(i);
        std.mem.sort(u32, &keys, {}, struct {
            fn less(_: void, lhs: u32, rhs: u32) bool {
                return vector_block.keyHash(std.mem.asBytes(&lhs)) < vector_block.keyHash(std.mem.asBytes(&rhs));
            }
        }.less);
        for (&keys) |*number| {
            const key = std.mem.asBytes(number);
            try writer.appendVector(key, 1, 2, &.{ 1, 2 });
            try writer.appendTombstone(key, 3, 4);
            if (number.* % 2 == 0) try writer.appendVector(key, 5, 6, &.{ 2, 3 });
        }
        const bytes = try writer.build();
        var block = try RetainedBlock.init(a, .{ .heap = bytes });
        var lease = block.retain();
        defer lease.deinit(a);
        var released = false;
        defer if (!released) block.deinit(a);
        const native = try vector_block.Reader.init(bytes);
        var indexed = native;
        var pages: PrefixPages = .{};
        defer pages.release();
        var budget = std.atomic.Value(usize).init(catalog_limit);
        try pages.attach(block, &indexed, &budget);
        try std.testing.expectEqual(0, indexed.hash_prefixes.len);
        budget.store(0, .monotonic);
        try pages.attach(block, &indexed, &budget);
        const charge = budget.load(.acquire);
        {
            var next = try RetainedBlock.init(a, .{ .heap = try a.dupe(u8, bytes) });
            defer next.deinit(a);
            var second = try vector_block.Reader.init(next.bytes());
            try pages.attach(next, &second, &budget);
            try std.testing.expectEqual(charge, budget.load(.acquire));
            try std.testing.expectEqual(block.shared.directory.?.shared, next.shared.directory.?.shared);
            try std.testing.expect(indexed.hash_prefixes.ptr != second.hash_prefixes.ptr);
            try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(indexed.hash_prefixes), std.mem.sliceAsBytes(second.hash_prefixes));
        }
        pages.release();
        block.deinit(a);
        released = true;
        try std.testing.expectEqual(indexed.count, indexed.hash_prefixes.len);
        try std.testing.expectEqual(before + budget.load(.acquire), metadata_used.load(.acquire));
        for (&keys) |*number| {
            const key = std.mem.asBytes(number);
            const hash = vector_block.keyHash(key);
            for (0..6) |cut| try std.testing.expectEqualDeep(try native.locateHashed(key, hash, cut, null), try indexed.locateHashed(key, hash, cut, null));
            try std.testing.expectEqual(native.sourceIndex(key, hash), indexed.sourceIndex(key, hash));
            try std.testing.expectError(error.VectorBlockRevisionMismatch, indexed.get(key, 1, 4));
            try std.testing.expect((try indexed.locateHashed("different key", hash, 5, null)) == .missing);
            try std.testing.expect(indexed.sourceIndex("different key", hash) == null);
        }
        const key = std.mem.asBytes(&keys[0]);
        const first = (try indexed.locateHashed(key, vector_block.keyHash(key), 1, 2)).vector;
        bytes[first.vector_offset] ^= 1;
        try std.testing.expectError(error.VectorBlockPayloadChecksumMismatch, indexed.get(key, 1, 2));
    }
    try std.testing.expectEqual(before, metadata_used.load(.acquire));
}

test "cold mapped vector blocks narrow by prefix after publication without hiding the live WAL suffix" {
    const a = std.testing.allocator;
    const before = metadata_used.load(.acquire);
    {
        var memory = lsm_backend.MemoryStorage.init(a);
        defer memory.deinit();
        var store = try Store.open(a, memory.storage(), "/prefix-publication");
        defer store.deinit();
        try store.publishEmptyBase(1, 0, .{ .shard_count = 1, .encoding = .float32 });
        var keys: [256]u32 = undefined;
        var rows: [keys.len]BatchRecord = undefined;
        for (&rows, &keys, 0..) |*row, *key, i| {
            key.* = @intCast(i);
            row.* = .{ .kind = .upsert, .key = std.mem.asBytes(key), .source_sequence = 1, .revision = 1, .vector = &.{1} };
        }
        try store.appendBatch(1, &rows, 1, .{});
        var old = try Store.openWithBlocks(a, memory.storage(), "/prefix-publication");
        defer old.deinit();
        var staged = (try old.stageWalToDeltaWithPolicy(true, false)).?;
        defer staged.deinit();
        try std.testing.expectEqual(1, staged.build.staged.len);
        const updated = rows[0].key;
        const removed = rows[1].key;
        try store.appendBatch(2, &.{
            .{ .kind = .upsert, .key = updated, .source_sequence = 2, .revision = 2, .vector = &.{2} },
            .{ .kind = .tombstone, .key = removed, .source_sequence = 2, .revision = 2 },
        }, 2, .{});
        var prepared = try store.prepareStagedWalCheckpoint(&staged);
        defer prepared.deinit();
        var latest = try Store.openWithBlocks(a, memory.storage(), "/prefix-publication");
        defer latest.deinit();
        var next = blk: {
            var inputs = [_]ValidatedBlock{try validateStagedBlock(&old.store, staged.build.staged[0])};
            defer inputs[0].deinit(a);
            {
                var pinned = inputs[0].block.retain();
                defer pinned.deinit(a);
                try attachStagedPrefixes(&inputs, old.blocks, .none);
                try std.testing.expectEqual(0, inputs[0].reader.hash_prefixes.len);
            }
            try attachStagedPrefixes(&inputs, old.blocks, .none);
            try std.testing.expectEqual(keys.len, inputs[0].reader.hash_prefixes.len);
            break :blk try prepared.openReadersValidated(a, &latest, &inputs);
        };
        defer next.deinit();
        try store.commitPrepared(&prepared);
        staged.build.disarmCleanup();
        try std.testing.expectEqual(keys.len, next.readers[next.readers.len - 1].hash_prefixes.len);
        try std.testing.expectEqualSlices(f32, &.{1}, (try old.get(removed, 1, 1)).vector.vectorView().?);
        try std.testing.expectEqualSlices(f32, &.{2}, (try next.get(updated, 2, 2)).vector.vectorView().?);
        try std.testing.expect((try next.get(removed, 2, 2)) == .tombstone);
        try std.testing.expectEqualSlices(f32, &.{1}, (try next.get(rows[2].key, 2, 1)).vector.vectorView().?);
    }
    try std.testing.expectEqual(before, metadata_used.load(.acquire));
}

test "cold mapped vector blocks validate every shard and scope targeted advice to large working sets" {
    const mib = 1024 * 1024;
    const policy = ColdOpenReads;
    try std.testing.expectEqual(@as(u64, 0), policy.exposure(4096));
    try std.testing.expectEqual(@as(u64, 32768), policy.exposure(128 * 1024));
    try std.testing.expectEqual(@as(u64, 256 * 1024), policy.exposure(std.math.maxInt(u64)));
    try std.testing.expectEqual(policy.normal, policy.automatic(512 * mib, 0));
    try std.testing.expectEqual(policy.normal, policy.automatic(63 * mib, 256 * mib));
    try std.testing.expectEqual(policy.normal, policy.automatic(1024 * mib - 1, 8192 * mib));
    try std.testing.expectEqual(policy.edges, policy.automatic(1024 * mib, 8192 * mib));
}

test "cold mapped vector blocks validate every shard with bounded foreground pacing and cancellation" {
    const Clock = struct {
        var elapsed: u64 = 0;
        var stop_on_sleep: ?*std.atomic.Value(bool) = null;
        var drain_on_sleep: ?*resource_manager_mod.ResourceManager = null;
        fn monotonicNs() u64 {
            return elapsed;
        }
        fn sleepNs(ns: u64) void {
            elapsed += ns;
            if (stop_on_sleep) |flag| flag.store(true, .release);
            if (drain_on_sleep) |mgr| {
                mgr.finishForegroundQuery();
                drain_on_sleep = null;
            }
        }
    };
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    var stopping: std.atomic.Value(bool) = .init(false);
    const control: OpenControl = .{ .foreground = &manager, .cancellation = .fromAtomic(&stopping), .grace_ns = 50 * std.time.ns_per_ms };
    const perf = @import("dense_perf_experiments.zig");
    try std.testing.expect(OpenControl.recovery(null, .none).foreground == null);
    try std.testing.expectEqual(
        builtin.os.tag == .linux and perf.enabled("ANTFLY_EXPERIMENT_PACE_VECTOR_OPEN"),
        OpenControl.recovery(&manager, .none).foreground == &manager,
    );
    const ms = std.time.ns_per_ms;
    Clock.elapsed = 10 * ms;
    var lane: OpenControl.Lane = .{};
    for (0..15) |_| lane.observe(ms);
    lane.observe(100 * ms);
    try std.testing.expect(!lane.slow);
    for (0..16) |_| lane.observe(20 * ms);
    try std.testing.expect(lane.slow);
    for (0..16) |_| lane.observe(9 * ms);
    try std.testing.expect(lane.slow);
    for (0..16) |_| lane.observe(ms);
    try std.testing.expect(!lane.slow);
    for (0..16) |_| lane.observe(20 * ms);
    OpenControl.none.paceWithClock(&lane, Clock);
    try std.testing.expectEqual(@as(u64, 0), lane.started);
    control.paceWithClock(&lane, Clock);
    try std.testing.expectEqual(Clock.elapsed, lane.started);
    manager.beginForegroundQuery();
    control.paceWithClock(&lane, Clock);
    Clock.elapsed += 49 * ms;
    control.paceWithClock(&lane, Clock);
    try std.testing.expectEqual(@as(u64, 59 * ms), lane.started);
    // A drain and a new query between samples must reset the grace period.
    manager.finishForegroundQuery();
    manager.beginForegroundQuery();
    Clock.elapsed += ms;
    control.paceWithClock(&lane, Clock);
    try std.testing.expectEqual(@as(u64, 60 * ms), lane.started);
    Clock.elapsed += 48 * ms;
    control.paceWithClock(&lane, Clock);
    Clock.elapsed += 2 * ms;
    control.paceWithClock(&lane, Clock);
    try std.testing.expectEqual(@as(u64, 120 * ms), lane.started);
    Clock.elapsed += std.time.ns_per_s;
    control.paceWithClock(&lane, Clock);
    try std.testing.expectEqual(@as(u64, 1320 * ms), lane.started);
    stopping.store(true, .release);
    Clock.elapsed += ms;
    control.paceWithClock(&lane, Clock);
    try std.testing.expectEqual(@as(u64, 1321 * ms), lane.started);
    manager.finishForegroundQuery();
    stopping.store(false, .release);
    Clock.elapsed += ms;
    control.paceWithClock(&lane, Clock);
    try std.testing.expectEqual(@as(u64, 1322 * ms), lane.started);
    try std.testing.expect(lane.last_drain == null);
    try std.testing.expectEqual(@as(u64, 200 * ms), OpenControl.allowance(std.math.maxInt(u64)));

    // Both cancellation and a draining reader must interrupt a long
    // allowance on its very first poll. Never wait the full 200 ms.
    manager.beginForegroundQuery();
    control.paceWithClock(&lane, Clock);
    Clock.elapsed += 100 * ms;
    Clock.stop_on_sleep = &stopping;
    control.paceWithClock(&lane, Clock);
    Clock.stop_on_sleep = null;
    try std.testing.expect(stopping.load(.acquire));
    try std.testing.expectEqual(@as(u64, 1424 * ms), lane.started);
    stopping.store(false, .release);
    Clock.elapsed += 100 * ms;
    Clock.drain_on_sleep = &manager;
    control.paceWithClock(&lane, Clock);
    try std.testing.expectEqual(@as(u64, 1526 * ms), lane.started);
    try std.testing.expect(lane.last_drain == null);
}

test "cold mapped vector blocks validate every shard with bounded edge predictions" {
    const max = std.math.maxInt(usize);
    try std.testing.expect(OpenEdges.estimate(0, max, max, max) == null);
    try std.testing.expect(OpenEdges.estimate(64 * 1024, 0, max, max) == null);
    try std.testing.expect(OpenEdges.estimate(128 * 1024, max, max, max) == null);
    const capped = OpenEdges.estimate(1024 * 1024, max, max, max).?;
    try std.testing.expectEqual(OpenEdges.limit, capped.head);
    try std.testing.expectEqual(OpenEdges.limit, capped.tail);
    const hints = OpenEdges.estimate(1536 * 1024, 480, 32, 480 * 88 + 60).?;
    try std.testing.expect(hints.head >= 480 * 32 and hints.tail >= 480 * 88 + 60);
    try std.testing.expect(hints.head + hints.tail < 1536 * 1024 / 4);

    const alloc = std.testing.allocator;
    var writer = try vector_block.Writer.init(alloc, 9, 0, 1, 257);
    defer writer.deinit();
    const vec: [768]f32 = @splat(0.25);
    for (0..256) |i| try writer.appendVector("same-key", i, i + 1, &vec);
    try writer.appendTombstone("same-key", 256, 257);
    const raw = try writer.build();
    defer alloc.free(raw);
    const bytes = try std.heap.page_allocator.alignedAlloc(u8, .fromByteUnits(std.heap.page_size_min), raw.len);
    defer std.heap.page_allocator.free(bytes);
    @memcpy(bytes, raw);
    const prior = try vector_block.Reader.init(raw);
    try std.testing.expect(OpenEdges.predict(bytes.len, 10, &prior) == null);
    try std.testing.expect(OpenEdges.predict(bytes.len, 9, null) == null);
    try std.testing.expect(OpenEdges.predict(bytes.len, 9, &prior) != null);
    var descriptor: vector_manifest.Segment = .{
        .bytes = bytes.len,
        .generation = 9,
        .shard_id = 0,
        .covered_source_sequence = 257,
        .admission_checksum = prior.admissionChecksum(),
    };
    const reader = try validateColdMappedBlock(bytes, descriptor, .edges, &prior);
    const hash = vector_block.keyHash("same-key");
    try std.testing.expect((try reader.locateHashed("same-key", hash, 257, null)) == .tombstone);
    const old = (try reader.locateHashed("same-key", hash, 255, 256)).vector;
    bytes[old.vector_offset] ^= 1;
    try std.testing.expectError(error.VectorBlockPayloadChecksumMismatch, reader.get("same-key", 255, 256));
    bytes[old.vector_offset] ^= 1;
    bytes[prior.index_offset] ^= 1;
    try std.testing.expectError(error.VectorBlockIndexChecksumMismatch, validateColdMappedBlock(bytes, descriptor, .edges, &prior));
    bytes[prior.index_offset] ^= 1;
    descriptor.admission_checksum ^= 1;
    try std.testing.expectError(error.VectorBlockDescriptorMismatch, validateColdMappedBlock(bytes, descriptor, .edges, &prior));
}

test "cold mapped vector blocks validate every shard before admission" {
    if (builtin.os.tag != .linux and (builtin.os.tag != .macos or !builtin.link_libc)) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var directory = try @import("../common/test_directory.zig").TestDirectory.init("vector-cold-open");
    defer directory.cleanup();
    var native = try lsm_backend.NativeStorage.init(alloc, .threaded);
    defer native.deinit();
    const storage = native.storage();
    var store = try Store.open(alloc, storage, directory.path());
    defer store.deinit();
    var inputs: [64]ShardBlock = undefined;
    var count: usize = 0;
    defer for (inputs[0..count]) |input| alloc.free(input.bytes);
    for (&inputs, 0..) |*input, i| {
        var writer = try vector_block.Writer.init(alloc, 1, @intCast(i), inputs.len, 0);
        defer writer.deinit();
        // Use live rows so admission traverses both key bytes and the index.
        var k: u64 = 0;
        var key: [8]u8 = undefined;
        while (true) : (k += 1) {
            std.mem.writeInt(u64, &key, k, .little);
            if (try vector_block.shardForKey(&key, inputs.len) == i) break;
        }
        // Two distinct float32 pairs with equal IEEE CRC32.
        const vector: []const f32 = switch (i) {
            1 => &.{ 585137, 716253 },
            2 => &.{ 566405, 537700 },
            else => &.{ 1, 2 },
        };
        try writer.appendVector(&key, 0, 1, vector);
        input.* = .{ .shard_id = @intCast(i), .bytes = try writer.build() };
        count += 1;
    }
    test_use_metadata = true;
    defer test_use_metadata = false;
    try store.publishGeneration(1, 0, &inputs, true);
    const cache_path = try metadataPath(&store, 1);
    defer alloc.free(cache_path);
    {
        var opened = try Store.openWithBlocks(alloc, storage, directory.path());
        defer opened.deinit();
        var validated: [64]ValidatedBlock = undefined;
        for (opened.readers, 0..) |reader, i| {
            try std.testing.expectEqual(i, reader.shard_id);
            try std.testing.expectEqual(0, reader.compact.len);
            validated[i] = .{ .reader = reader, .block = opened.blocks[i] };
        }
        // A retrofit or checkpoint may borrow an ordinary mapped input.
        // Neither a directory owner nor an authenticated range provider
        // permits publishing its plaintext digest and sharing sidecar.
        {
            var target = Store{ .alloc = alloc, .storage = storage, .root_dir = store.root_dir };
            target.directory_owner = lsm_backend.WalProtection.initForDirectory(std.testing.io, &@splat(71), @splat(17));
            target.directory_owner.?.index_format = .graph;
            defer target.directory_owner.?.deinit();
            try cacheValidatedGeneration(&target, &validated);
            try cacheCheckpoint(&target, &validated, null);
            try std.testing.expectError(error.FileNotFound, storage.fileSize(cache_path));
        }
        {
            var adapter = storage.vtable.*;
            adapter.authenticated_immutable_ranges = true;
            var target = Store{ .alloc = alloc, .storage = storage, .root_dir = store.root_dir };
            target.storage.vtable = &adapter;
            try cacheValidatedGeneration(&target, &validated);
            try cacheCheckpoint(&target, &validated, null);
            try std.testing.expectError(error.FileNotFound, storage.fileSize(cache_path));
        }
        try cacheValidatedGeneration(&store, &validated);
        // A v1 image has no representatives even when the new reader opts in.
        test_share_payloads = true;
        defer test_share_payloads = false;
        var v1 = try Store.openReadOnlyWithBlocks(alloc, storage, directory.path());
        defer v1.deinit();
        try std.testing.expect(v1.readers[63].compact.len != 0);
        try std.testing.expectEqual(0, v1.blocks[63].shared.representatives.len);
        try cacheValidatedGeneration(&store, &validated);
    }
    // Cancel partway through mapping, then again after mappings and
    // metadata leases have been acquired. Unwind after joining every lane.
    // The ordinary reopen below must still see the exact published image.
    const Interrupt = struct {
        calls: std.atomic.Value(usize) = .init(0),
        after: usize,
        fn requested(raw: *const anyopaque) bool {
            const probe: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            return probe.calls.fetchAdd(1, .monotonic) >= probe.after;
        }
    };
    const charged = retainedMetadataBytes();
    if (store.canMapPlaintextBlocks()) {
        for ([_]usize{ 8, inputs.len + 8 }) |after| {
            var interrupt = Interrupt{ .after = after };
            try std.testing.expectError(error.Canceled, Store.openReadersCancellable(alloc, storage, directory.path(), .{}, false, null, .{
                .ptr = &interrupt,
                .is_cancelled_fn = Interrupt.requested,
            }));
            try std.testing.expectEqual(charged, retainedMetadataBytes());
        }
    }
    // A v2 image remains useful to an opted-out reader.
    {
        var disabled = try Store.openReadOnlyWithBlocks(alloc, storage, directory.path());
        defer disabled.deinit();
        try std.testing.expect(disabled.readers[63].compact.len != 0);
        try std.testing.expectEqual(0, disabled.blocks[63].shared.representatives.len);
    }
    test_share_payloads = true;
    defer test_share_payloads = false;
    var lease = blk: {
        var opened = try Store.openReadOnlyWithBlocks(alloc, storage, directory.path());
        defer opened.deinit();
        for (opened.readers) |reader| try std.testing.expect(reader.compact.len > 0);
        try opened.shareSegmentCatalog();
        const view = try opened.clone(alloc);
        try std.testing.expectEqual(opened.shared_catalog, view.shared_catalog);
        break :blk view;
    };
    defer lease.deinit();
    const first = (try lease.readers[1].locationAt(0)).vector;
    const collision = (try lease.readers[2].locationAt(0)).vector;
    try std.testing.expectEqual(first.vector_checksum, collision.vector_checksum);
    try std.testing.expectEqual(2, lease.sharedPayload(.{ .block = .{ .reader_index = 2, .reader_generation = 1, .reader_shard_id = 2, .location = collision } }, null).block.reader_shard_id);
    const source_location = (try lease.readers[63].locationAt(0)).vector;
    var logical: LocatedValue = .{ .block = .{ .reader_index = 63, .reader_generation = 1, .reader_shard_id = 63, .location = source_location } };
    logical.block.location.revision = 42;
    logical.block.location.source_sequence = 17;
    const redirected = lease.sharedPayload(logical, null);
    try std.testing.expectEqual(0, redirected.block.reader_shard_id);
    const result = try lease.viewExact(redirected);
    try std.testing.expectEqual(42, result.revision);
    try std.testing.expectEqual(17, result.source_sequence);
    var decoded: [2]f32 = undefined;
    try std.testing.expectEqualSlices(f32, &.{ 1, 2 }, try result.decodeExactInto(&decoded));
    // Simulate retirement of the representative or rejection of its image.
    const representative = lease.blocks[0].shared;
    const saved = representative.directory;
    representative.directory = null;
    const fallback_row = lease.sharedPayload(logical, null);
    representative.directory = saved;
    try std.testing.expectEqual(63, fallback_row.block.reader_shard_id);
    const original = try storage.readFileAlloc(alloc, cache_path, image_limit);
    defer alloc.free(original);
    original[image_magic.len] ^= 1;
    try atomicReplace(alloc, storage, cache_path, original);
    {
        var fallback = try Store.openReadOnlyWithBlocks(alloc, storage, directory.path());
        defer fallback.deinit();
        for (fallback.readers) |reader| try std.testing.expectEqual(0, reader.compact.len);
    }
    original[image_magic.len] ^= 1;
    try atomicReplace(alloc, storage, cache_path, original);
    const orphan = try metadataPath(&store, 99);
    defer alloc.free(orphan);
    try atomicReplace(alloc, storage, orphan, original);
    _ = try store.reclaimStartupFiles(.exact);
    try std.testing.expectError(error.FileNotFound, storage.fileSize(orphan));
    try std.testing.expectEqual(original.len, try storage.fileSize(cache_path));
    const path = try store.blockPathAlloc(1, 63);
    defer alloc.free(path);
    const corrupt = try alloc.dupe(u8, inputs[63].bytes);
    defer alloc.free(corrupt);
    // Corrupt a key while preserving the header, footer and index checksum.
    const key = (try (try vector_block.Reader.init(inputs[63].bytes)).entryAt(0)).key;
    const offset = @intFromPtr(key.ptr) - @intFromPtr(inputs[63].bytes.ptr);
    corrupt[offset] ^= 1;
    try atomicReplace(alloc, storage, path, corrupt);
    try std.testing.expectError(error.VectorBlockKeyChecksumMismatch, Store.openWithBlocks(alloc, storage, directory.path()));
    corrupt[offset] ^= 1;
    corrupt[36] ^= 1;
    try atomicReplace(alloc, storage, path, corrupt);
    try std.testing.expectError(error.VectorBlockHeaderChecksumMismatch, Store.openWithBlocks(alloc, storage, directory.path()));
    // A fresh open must reject corrupted native metadata despite the valid
    // directory. The retained view still owns both old inodes.
    try std.testing.expect((try lease.get(key, 0, 1)) == .vector);
    try atomicReplace(alloc, storage, path, inputs[63].bytes);
    var replacement = try vector_block.Writer.init(alloc, 2, 0, 1, 0);
    defer replacement.deinit();
    try replacement.appendVector(key, 0, 2, &.{ 3, 4 });
    const fresh = try replacement.build();
    defer alloc.free(fresh);
    try store.publishGeneration(2, 0, &.{.{ .shard_id = 0, .bytes = fresh }}, true);
    try std.testing.expectError(error.FileNotFound, storage.fileSize(cache_path));
    var next = try Store.openWithBlocks(alloc, storage, directory.path());
    defer next.deinit();
    try std.testing.expectEqual(2, (try next.get(key, 0, 2)).vector.revision);
    try std.testing.expectEqual(1, (try lease.get(key, 0, 1)).vector.revision);
    try std.testing.expectEqual(42, (try lease.viewExact(lease.sharedPayload(logical, null))).revision);
}

test "vector block store publishes base and replays committed WAL" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    var store = try Store.open(alloc, memory.storage(), "/vector-block-store");
    defer store.deinit();

    var writer = try vector_block.Writer.init(alloc, 1, 0, 1, 0);
    defer writer.deinit();
    try writer.appendVector("artifact-a", 0, 1, &.{ 1.0, 2.0 });
    const base = try writer.build();
    defer alloc.free(base);
    store.covered_source_sequence = 0;
    try store.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = base }}, true);
    try std.testing.expectEqual(TopologyEpoch{ .base_generation = 1, .wal_mutation_sequence = 0 }, store.topologyEpoch().?);
    {
        var base_opened = try Store.openWithBlocks(alloc, memory.storage(), "/vector-block-store");
        defer base_opened.deinit();
        try std.testing.expectEqual(@as(?u64, 1), base_opened.baseOnlyVectorCount());
    }
    const batch_id = try store.nextBatchId();
    try store.appendBatch(batch_id, &.{.{
        .kind = .upsert,
        .key = "artifact-a",
        .source_sequence = 2,
        .revision = 2,
        .vector = &.{ 3.0, 4.0 },
    }}, 2, .{});
    try std.testing.expectEqual(TopologyEpoch{ .base_generation = 1, .wal_mutation_sequence = 2 }, store.topologyEpoch().?);
    try store.appendCoverage(try store.nextBatchId(), 3, .{});
    try std.testing.expectEqual(TopologyEpoch{ .base_generation = 1, .wal_mutation_sequence = 2 }, store.topologyEpoch().?);
    try std.testing.expect(store.wal_has_mutations);

    // A full replacement cannot change sharding while a committed vector
    // mutation is present in the WAL, even though all replacement shards are
    // otherwise complete.
    var replacement_keys: [2][32]u8 = undefined;
    var replacement_key_lens = [_]usize{ 0, 0 };
    var candidate: usize = 0;
    while (replacement_key_lens[0] == 0 or replacement_key_lens[1] == 0) : (candidate += 1) {
        var candidate_buf: [32]u8 = undefined;
        const key = try std.fmt.bufPrint(&candidate_buf, "replacement-{d}", .{candidate});
        const shard = try vector_block.shardForKey(key, 2);
        if (replacement_key_lens[shard] != 0) continue;
        @memcpy(replacement_keys[shard][0..key.len], key);
        replacement_key_lens[shard] = key.len;
    }
    var replacement_blocks: [2][]u8 = undefined;
    var replacement_block_count: usize = 0;
    defer for (replacement_blocks[0..replacement_block_count]) |block| alloc.free(block);
    for (0..2) |shard| {
        var replacement = try vector_block.Writer.init(alloc, 2, @intCast(shard), 2, 3);
        defer replacement.deinit();
        try replacement.appendVector(replacement_keys[shard][0..replacement_key_lens[shard]], 3, 1, &.{ 1.0, 2.0 });
        replacement_blocks[shard] = try replacement.build();
        replacement_block_count += 1;
    }
    try std.testing.expectError(error.InvalidVectorBlockGeneration, store.publishGeneration(2, 3, &.{
        .{ .shard_id = 0, .bytes = replacement_blocks[0] },
        .{ .shard_id = 1, .bytes = replacement_blocks[1] },
    }, true));

    var opened = try Store.openWithBlocks(alloc, memory.storage(), "/vector-block-store");
    defer opened.deinit();
    try std.testing.expectEqual(@as(u64, 3), opened.store.covered_source_sequence);
    try std.testing.expect(opened.store.wal_has_mutations);
    try std.testing.expectEqual(@as(?u64, null), opened.baseOnlyVectorCount());
    try std.testing.expectEqual(TopologyEpoch{ .base_generation = 1, .wal_mutation_sequence = 2 }, opened.store.topologyEpoch().?);
    try std.testing.expectEqualSlices(f32, &.{ 1.0, 2.0 }, (try opened.get("artifact-a", 1, 1)).vector.vectorView().?);
    var lookup_scratch: [64]u8 = undefined;
    var decoded_base: [2]f32 = undefined;
    try std.testing.expectEqualSlices(
        f32,
        &.{ 1.0, 2.0 },
        try (try opened.getHashedInto(
            "artifact-a",
            vector_block.keyHash("artifact-a"),
            1,
            1,
            &lookup_scratch,
        )).vector.decodeInto(&decoded_base),
    );
    const latest = (try opened.get("artifact-a", 2, 2)).vector;
    try std.testing.expectEqualSlices(f32, &.{ 3.0, 4.0 }, latest.vectorView().?);
    try std.testing.expectEqualSlices(f32, &.{ 3.0, 4.0 }, (try opened.get("artifact-a", 3, 2)).vector.vectorView().?);
    {
        var reused = try Store.openWithBlocksReusing(alloc, &opened);
        defer reused.deinit();
        try std.testing.expect(reused.blocks[0].shared == opened.blocks[0].shared);
        try std.testing.expectEqualSlices(f32, &.{ 3.0, 4.0 }, (try reused.get("artifact-a", 3, 2)).vector.vectorView().?);
    }
}

test "cold projection workers drain multiple shards under admission and reuse the session" {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi)
        return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var native = try lsm_backend.NativeStorage.init(alloc, .threaded);
    defer native.deinit();
    var root_buf: [256]u8 = undefined;
    const root = try std.fmt.bufPrint(&root_buf, "/tmp/antfly-vector-cold-workers-{d}-{d}", .{
        std.posix.system.getpid(), positional_read_test_nonce.fetchAdd(1, .monotonic),
    });
    defer native.storage().deleteTree(root) catch {};
    var store = try Store.open(alloc, native.storage(), root);
    defer store.deinit();
    const shard_count = 16;
    var keys: [shard_count][32]u8 = undefined;
    var key_views: [shard_count][]const u8 = undefined;
    var blocks: [shard_count]ShardBlock = undefined;
    var initialized: usize = 0;
    defer for (blocks[0..initialized]) |block| alloc.free(block.bytes);
    for (&blocks, 0..) |*block, shard| {
        var nonce: u64 = 0;
        while (true) : (nonce += 1) {
            const key = try std.fmt.bufPrint(&keys[shard], "cold-worker-{d}-{d}", .{ shard, nonce });
            if (try vector_block.shardForKey(key, shard_count) != shard) continue;
            key_views[shard] = key;
            break;
        }
        var writer = try vector_block.Writer.initWithEncoding(alloc, 1, @intCast(shard), shard_count, 1, .float16);
        defer writer.deinit();
        try writer.appendVector(key_views[shard], 1, 1, &.{ 1.25, -2.5, 3.75 });
        block.* = .{ .shard_id = @intCast(shard), .bytes = try writer.build() };
        initialized += 1;
    }
    store.covered_source_sequence = 1;
    try store.publishGeneration(1, 1, &blocks, true);
    var opened = try Store.openWithBlocks(alloc, native.storage(), root);
    defer opened.deinit();
    var manager = resource_manager_mod.ResourceManager.init(.{ .dense_read_extra_task_limit = 2 });
    defer manager.deinit(alloc);
    opened.resource_manager = &manager;
    var session = try opened.beginColdProjectionSession();
    defer session.deinit();
    var payloads: [shard_count][64]u8 = undefined;
    var requests: [shard_count]ProjectionReadRequest = undefined;
    for (&requests, 0..) |*request, i| {
        request.* = .{
            .located = (try opened.locateHashed(key_views[i], vector_block.keyHash(key_views[i]), 1, 1)).vector,
            .scratch = &payloads[i],
        };
    }
    for ([_]usize{ 0, 2, 8 }) |limit| {
        var runtime = std.Io.Threaded.init(alloc, .{ .concurrent_limit = .limited(limit) });
        defer runtime.deinit();
        for (0..2) |_| {
            const stats = try session.readProjectionsIntoBatch(runtime.io(), &requests);
            try std.testing.expectEqual(@as(u64, shard_count), stats.physical_reads);
            try std.testing.expectEqual(@as(u32, 0), manager.denseReadTaskStats().active);
            try std.testing.expect(manager.denseReadTaskStats().peak_active <= 2);
            for (requests) |request| {
                try std.testing.expect(request.err == null);
                var decoded: [3]f32 = undefined;
                try std.testing.expectEqualSlices(f32, &.{ 1.25, -2.5, 3.75 }, try request.value.?.decodeInto(&decoded));
            }
        }
    }
    // A logical ANN reference map has different (here, no) physical blocks.
    // Its cold session must consume the already resolved source locations and
    // still use the logical owner's resource admission, not the source's.
    const map_root = try std.fmt.allocPrint(alloc, "{s}/reference-map", .{root});
    defer alloc.free(map_root);
    var map_store = try Store.open(alloc, native.storage(), map_root);
    defer map_store.deinit();
    try map_store.publishEmptyBase(1, 1, .{ .shard_count = 16, .encoding = .artifact_reference });
    var map = try Store.openWithBlocks(alloc, native.storage(), map_root);
    defer map.deinit();
    opened.resource_manager = null;
    map.external_payloads = &opened;
    map.resource_manager = &manager;
    var referenced_session = try map.beginColdProjectionSession();
    defer referenced_session.deinit();
    try std.testing.expect(referenced_session.opened == &opened);
    try std.testing.expect(referenced_session.resource_manager == &manager);
    const referenced_stats = try referenced_session.readProjectionsIntoBatch(null, &requests);
    try std.testing.expectEqual(@as(u64, shard_count), referenced_stats.physical_reads);
    for (requests) |request| {
        try std.testing.expect(request.err == null);
        var decoded: [3]f32 = undefined;
        try std.testing.expectEqualSlices(f32, &.{ 1.25, -2.5, 3.75 }, try request.value.?.decodeInto(&decoded));
    }
    // One invalid destination must not prevent the other shards completing.
    requests[0].scratch = &.{};
    _ = try session.readProjectionsIntoBatch(null, &requests);
    try std.testing.expectEqual(error.BufferTooSmall, requests[0].err.?);
    for (requests[1..]) |request| try std.testing.expect(request.err == null and request.value != null);
}

test "grouped projection queue includes oversized fallbacks and unavailable helpers" {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var runtime = std.Io.Threaded.init(alloc, .{});
    defer runtime.deinit();
    var native = try lsm_backend.NativeStorage.init(alloc, .threaded);
    defer native.deinit();
    var root_buf: [256]u8 = undefined;
    const root = try std.fmt.bufPrint(&root_buf, "/tmp/antfly-vector-grouped-{d}-{d}", .{ std.posix.system.getpid(), positional_read_test_nonce.fetchAdd(1, .monotonic) });
    defer native.storage().deleteTree(root) catch {};
    var store = try Store.open(alloc, native.storage(), root);
    defer store.deinit();
    var writer = try vector_block.Writer.initWithEncoding(alloc, 1, 0, 1, 1, .float32);
    defer writer.deinit();
    const large = @as([4097]f32, @splat(1.25));
    const Entry = struct {
        key: []const u8,
        vector: []const f32,
        fn less(_: void, a: @This(), b: @This()) bool {
            const ah = vector_block.keyHash(a.key);
            const bh = vector_block.keyHash(b.key);
            return if (ah == bh) std.mem.order(u8, a.key, b.key) == .lt else ah < bh;
        }
    };
    var entries = [_]Entry{ .{ .key = "large", .vector = &large }, .{ .key = "small-a", .vector = &.{ 2, 3, 4 } }, .{ .key = "small-b", .vector = &.{ 5, 6, 7 } } };
    std.mem.sort(Entry, &entries, {}, Entry.less);
    for (entries) |entry| try writer.appendVector(entry.key, 1, 1, entry.vector);
    const bytes = try writer.build();
    defer alloc.free(bytes);
    store.covered_source_sequence = 1;
    try store.publishGeneration(1, 1, &.{.{ .shard_id = 0, .bytes = bytes }}, true);
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(alloc);
    manager.dense_projection_pages_enabled = true;
    manager.dense_grouped_fallbacks = true;
    var opened = try Store.openWithBlocks(alloc, native.storage(), root);
    defer opened.deinit();
    opened.resource_manager = &manager;
    var buffers: [3][large.len * 4]u8 = undefined;
    var requests: [3]ProjectionReadRequest = undefined;
    for (entries, 0..) |entry, i| requests[i] = .{ .located = (try opened.locateHashed(entry.key, vector_block.keyHash(entry.key), 1, 1)).vector, .scratch = &buffers[i] };
    for ([_]u32{ 0, 4 }) |helpers| {
        manager.dense_read_extra_task_limit = helpers;
        const stats = try opened.readProjectionsIntoBatch(runtime.io(), &requests);
        try std.testing.expect(stats.physical_reads >= 1 and stats.physical_reads <= 3);
        for (requests, entries) |request, entry| {
            try std.testing.expect(request.err == null);
            var decoded: [large.len]f32 = undefined;
            try std.testing.expectEqualSlices(f32, entry.vector, try request.value.?.decodeInto(&decoded));
        }
    }
}

test "vector block positional lookup reads mmap payload through admitted descriptor cache" {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi)
        return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var native = try lsm_backend.NativeStorage.init(alloc, .threaded);
    defer native.deinit();
    var root_buf: [256]u8 = undefined;
    const root = try std.fmt.bufPrint(&root_buf, "/tmp/antfly-vector-positional-{d}-{d}", .{
        std.posix.system.getpid(),
        positional_read_test_nonce.fetchAdd(1, .monotonic),
    });
    defer native.storage().deleteTree(root) catch {};

    var store = try Store.open(alloc, native.storage(), root);
    defer store.deinit();
    var writer = try vector_block.Writer.initWithEncoding(alloc, 1, 0, 1, 1, .float16);
    defer writer.deinit();
    const TestEntry = struct {
        key: []const u8,
        revision: u64,
        vector: [3]f32,

        fn lessThan(_: void, lhs: @This(), rhs: @This()) bool {
            const lhs_hash = vector_block.keyHash(lhs.key);
            const rhs_hash = vector_block.keyHash(rhs.key);
            if (lhs_hash != rhs_hash) return lhs_hash < rhs_hash;
            return std.mem.order(u8, lhs.key, rhs.key) == .lt;
        }
    };
    var entries = [_]TestEntry{
        .{ .key = "artifact-a", .revision = 7, .vector = .{ 1.25, -2.5, 3.75 } },
        .{ .key = "artifact-b", .revision = 8, .vector = .{ 4.5, 5.25, -6.75 } },
        .{ .key = "artifact-c", .revision = 9, .vector = .{ -7.125, 8.5, 9.875 } },
    };
    std.mem.sort(TestEntry, &entries, {}, TestEntry.lessThan);
    for (entries) |entry| try writer.appendVector(entry.key, 1, entry.revision, &entry.vector);
    const base = try writer.build();
    defer alloc.free(base);
    store.covered_source_sequence = 1;
    try store.publishGeneration(1, 1, &.{.{ .shard_id = 0, .bytes = base }}, true);

    var opened = try Store.openWithBlocks(alloc, native.storage(), root);
    defer opened.deinit();
    switch (opened.blocks[0].shared.payload) {
        .mapped => {},
        .heap, .protected, .ranges => return error.ExpectedMappedVectorBlock,
    }
    var payload_scratch: [256]u8 = undefined;
    const located = (try opened.locateHashed(
        "artifact-a",
        vector_block.keyHash("artifact-a"),
        1,
        7,
    )).vector;
    try std.testing.expect(located.projectionBytes() > 0);
    try std.testing.expect(located.residualBytes() > 0);
    const projection = try opened.readProjectionInto(located, &payload_scratch);
    try std.testing.expect(projection.exact_residual == null);
    var projection_decoded: [3]f32 = undefined;
    _ = try projection.decodeInto(&projection_decoded);
    try std.testing.expectError(error.ExactVectorResidualMissing, projection.decodeExactInto(&projection_decoded));

    const exact = try opened.readExactInto(located, &payload_scratch);
    var exact_decoded: [3]f32 = undefined;
    try std.testing.expectEqualSlices(f32, &.{ 1.25, -2.5, 3.75 }, try exact.decodeExactInto(&exact_decoded));

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const keys = [_][]const u8{ "artifact-a", "artifact-b", "artifact-c" };
    const revisions = [_]u64{ 7, 8, 9 };
    const expected_vectors = [_][3]f32{
        .{ 1.25, -2.5, 3.75 },
        .{ 4.5, 5.25, -6.75 },
        .{ -7.125, 8.5, 9.875 },
    };
    var batch_scratch: [keys.len][256]u8 = undefined;
    var projection_requests: [keys.len]ProjectionReadRequest = undefined;
    for (keys, revisions, 0..) |key, revision, i| {
        const batch_location = (try opened.locateHashed(
            key,
            vector_block.keyHash(key),
            1,
            revision,
        )).vector;
        projection_requests[i] = .{ .located = batch_location, .scratch = &batch_scratch[i] };
    }
    const projection_read_stats = try opened.readProjectionsIntoBatch(io_impl.io(), &projection_requests);
    try std.testing.expectEqual(@as(u64, keys.len), projection_read_stats.physical_reads);
    var expected_projection_bytes: u64 = 0;
    for (projection_requests) |request| expected_projection_bytes += @intCast(request.located.block.location.vector_len);
    try std.testing.expectEqual(expected_projection_bytes, projection_read_stats.physical_bytes);

    var ordered_projections = projection_requests;
    for (&ordered_projections, 0..) |*request, i| {
        request.result_position = i;
        request.value = null;
    }
    std.mem.reverse(ProjectionReadRequest, &ordered_projections);
    opened.orderProjectionReadsByLocation(&ordered_projections);
    _ = try opened.readProjectionsIntoBatch(io_impl.io(), &ordered_projections);
    for (ordered_projections) |request| {
        try std.testing.expect(request.err == null);
        try std.testing.expectEqual(revisions[request.result_position], request.value.?.revision);
        try std.testing.expectEqualSlices(u8, projection_requests[request.result_position].value.?.bytes, request.value.?.bytes);
    }

    {
        var manager = resource_manager_mod.ResourceManager.init(.{});
        defer manager.deinit(alloc);
        manager.dense_projection_pages_enabled = true;
        opened.resource_manager = &manager;
        defer opened.resource_manager = null;
        const grouped = try opened.readProjectionsIntoBatch(io_impl.io(), &projection_requests);
        try std.testing.expectEqual(@as(u64, 1), grouped.physical_reads);
        const cached = try opened.readProjectionsIntoBatch(io_impl.io(), &projection_requests);
        try std.testing.expectEqual(@as(u64, 0), cached.physical_reads);
        try std.testing.expectEqual(@as(u64, keys.len), cached.cache_hits);
        manager.dense_projection_borrow_enabled = true;
        var borrow_scope: ProjectionBorrowScope = .{};
        defer borrow_scope.deinit(alloc);
        const borrowed_stats = try opened.readProjectionsIntoBatchBorrowed(io_impl.io(), &projection_requests, &borrow_scope, alloc);
        try std.testing.expectEqual(@as(u64, 0), borrowed_stats.physical_reads);
        try std.testing.expectEqual(@as(usize, keys.len), borrow_scope.leases.items.len);
        for (projection_requests) |request| {
            try std.testing.expect(request.borrowed);
            try std.testing.expect(request.value.?.bytes.ptr != request.scratch.ptr);
        }
        try std.testing.expectEqual(@as(u64, 0), resource_manager_mod.ProjectionPageCache.Cache.reclaim(manager.projectionPageCache().?, std.math.maxInt(u64)));
        for (projection_requests, expected_vectors) |request, expected| {
            try std.testing.expect(request.err == null);
            var decoded: [3]f32 = undefined;
            try std.testing.expectEqualSlices(f32, &expected, try request.value.?.decodeInto(&decoded));
        }
        borrow_scope.clear();
        var denied_scope: ProjectionBorrowScope = .{};
        var denied_allocator = std.heap.FixedBufferAllocator.init(&.{});
        defer denied_scope.deinit(denied_allocator.allocator());
        _ = try opened.readProjectionsIntoBatchBorrowed(io_impl.io(), &projection_requests, &denied_scope, denied_allocator.allocator());
        try std.testing.expectEqual(@as(usize, 0), denied_scope.leases.items.len);
        for (projection_requests) |request| {
            try std.testing.expect(!request.borrowed);
            try std.testing.expect(request.value != null);
        }
        // Reclamation must be a transparent miss. A bad sibling destination
        // cannot poison successful requests or the shared immutable cache.
        _ = resource_manager_mod.ProjectionPageCache.Cache.reclaim(manager.projectionPageCache().?, std.math.maxInt(u64));
        projection_requests[0].scratch = &.{};
        _ = try opened.readProjectionsIntoBatch(io_impl.io(), &projection_requests);
        try std.testing.expectEqual(error.BufferTooSmall, projection_requests[0].err.?);
        for (projection_requests[1..]) |request| try std.testing.expect(request.err == null);
        projection_requests[0].scratch = &batch_scratch[0];
        _ = try opened.readProjectionsIntoBatch(io_impl.io(), &projection_requests);
    }

    var cold_session = try opened.beginColdProjectionSession();
    defer cold_session.deinit();
    var cold_scratch: [keys.len][256]u8 = undefined;
    var cold_requests: [keys.len]ProjectionReadRequest = undefined;
    for (projection_requests, 0..) |request, i| {
        cold_requests[i] = .{ .located = request.located, .scratch = &cold_scratch[i] };
    }
    const cold_stats = try cold_session.readProjectionsIntoBatch(io_impl.io(), &cold_requests);
    try std.testing.expectEqual(@as(u64, 1), cold_stats.physical_reads);
    try std.testing.expect(cold_stats.physical_reads < projection_read_stats.physical_reads);
    try std.testing.expect(cold_stats.physical_bytes >= projection_read_stats.physical_bytes);
    for (cold_requests, projection_requests) |cold, ordinary| {
        try std.testing.expect(cold.err == null);
        try std.testing.expectEqualSlices(u8, ordinary.value.?.bytes, cold.value.?.bytes);
        try std.testing.expectEqual(ordinary.value.?.scale, cold.value.?.scale);
        try std.testing.expectEqual(ordinary.value.?.quantization_error_norm, cold.value.?.quantization_error_norm);
    }
    var exact_scratch: [keys.len][256]u8 = undefined;
    var exact_requests: [keys.len]ExactReadRequest = undefined;
    for (projection_requests, 0..) |request, i| {
        exact_requests[i] = .{ .located = request.located, .scratch = &exact_scratch[i], .result_position = i };
    }
    const exact_read_stats = try opened.readExactIntoBatch(io_impl.io(), &exact_requests);
    try std.testing.expectEqual(@as(u64, keys.len * 2), exact_read_stats.physical_reads);
    var expected_exact_bytes: u64 = 0;
    for (exact_requests) |request| {
        expected_exact_bytes += @intCast(
            request.located.block.location.vector_len + request.located.block.location.residual_len,
        );
    }
    try std.testing.expectEqual(expected_exact_bytes, exact_read_stats.physical_bytes);
    for (&exact_requests, expected_vectors) |*request, expected_vector| {
        try std.testing.expect(request.err == null);
        const exact_value = request.value orelse return error.TestExpectedExactVector;
        try std.testing.expectEqualSlices(f32, &expected_vector, try exact_value.decodeExactInto(&exact_decoded));
    }
    // Reordering preserves caller destinations and per-request failures. A bad
    // destination must not discard successful siblings or attach their values
    // to the wrong candidate.
    for (&exact_requests) |*request| {
        request.value = null;
        request.err = null;
        if (request.result_position == 0) request.scratch = request.scratch[0..0];
    }
    std.mem.reverse(ExactReadRequest, &exact_requests);
    opened.orderExactReadsByLocation(&exact_requests);
    _ = try opened.readExactIntoBatch(io_impl.io(), &exact_requests);
    for (exact_requests) |request| {
        if (request.result_position == 0) {
            try std.testing.expectEqual(error.BufferTooSmall, request.err.?);
            try std.testing.expect(request.value == null);
        } else {
            try std.testing.expect(request.err == null);
            try std.testing.expectEqualSlices(f32, &expected_vectors[request.result_position], try request.value.?.decodeExactInto(&exact_decoded));
        }
    }
    var residual_scratch: [keys.len][256]u8 = undefined;
    var residual_requests: [keys.len]ResidualReadRequest = undefined;
    for (&projection_requests, 0..) |*request, i| {
        try std.testing.expect(request.err == null);
        const projection_value = request.value orelse return error.TestExpectedProjection;
        const rebound = try opened.bindBorrowedProjection(
            request.located,
            projection_value.bytes,
            projection_value.scale,
            projection_value.quantization_error_norm.?,
            projection_value.decoded_norm_lower_bound.?,
            request.located.block.location.vector_checksum,
        );
        try std.testing.expectEqual(request.located.block.location.revision, rebound.value.revision);
        try std.testing.expectError(
            error.VectorBlockProjectionLocationMismatch,
            opened.bindBorrowedProjection(
                request.located,
                projection_value.bytes,
                projection_value.scale + 1,
                projection_value.quantization_error_norm.?,
                projection_value.decoded_norm_lower_bound.?,
                request.located.block.location.vector_checksum,
            ),
        );
        try std.testing.expectError(
            error.VectorBlockPayloadChecksumMismatch,
            opened.bindBorrowedProjection(
                request.located,
                projection_value.bytes,
                projection_value.scale,
                projection_value.quantization_error_norm.?,
                projection_value.decoded_norm_lower_bound.?,
                request.located.block.location.vector_checksum ^ 1,
            ),
        );
        const block_location = request.located.block;
        const persisted = try opened.bindPersistedResidualLocation(
            projection_value.bytes,
            projection_value.scale,
            projection_value.quantization_error_norm.?,
            projection_value.decoded_norm_lower_bound.?,
            block_location.location.vector_checksum,
            block_location.location.source_sequence,
            .{
                .reader_generation = block_location.reader_generation,
                .reader_shard_id = block_location.reader_shard_id,
                .revision = block_location.location.revision,
                .residual_offset = @intCast(block_location.location.residual_offset),
                .residual_len = @intCast(block_location.location.residual_len),
                .residual_checksum = block_location.location.residual_checksum,
            },
        );
        try std.testing.expectError(
            error.VectorBlockLocationGenerationMismatch,
            opened.bindPersistedResidualLocation(
                projection_value.bytes,
                projection_value.scale,
                projection_value.quantization_error_norm.?,
                projection_value.decoded_norm_lower_bound.?,
                block_location.location.vector_checksum,
                block_location.location.source_sequence,
                .{
                    .reader_generation = block_location.reader_generation + 1,
                    .reader_shard_id = block_location.reader_shard_id,
                    .revision = block_location.location.revision,
                    .residual_offset = @intCast(block_location.location.residual_offset),
                    .residual_len = @intCast(block_location.location.residual_len),
                    .residual_checksum = block_location.location.residual_checksum,
                },
            ),
        );
        residual_requests[i] = .{
            .projection = persisted,
            .scratch = &residual_scratch[i],
        };
    }
    const residual_read_stats = try opened.readExactResidualsIntoBatch(io_impl.io(), &residual_requests);
    try std.testing.expectEqual(@as(u64, keys.len), residual_read_stats.physical_reads);
    var expected_residual_bytes: u64 = 0;
    for (residual_requests) |request| expected_residual_bytes += @intCast(request.projection.located.block.location.residual_len);
    try std.testing.expectEqual(expected_residual_bytes, residual_read_stats.physical_bytes);
    for (&residual_requests, expected_vectors) |*request, expected_vector| {
        try std.testing.expect(request.err == null);
        const exact_value = request.value orelse return error.TestExpectedExactVector;
        try std.testing.expectEqualSlices(f32, &expected_vector, try exact_value.decodeExactInto(&exact_decoded));
    }

    const mapped_projection = try opened.viewProjection(located);
    const block_location = mapped_projection.located.block.location;
    try std.testing.expectEqual(
        @intFromPtr(opened.blocks[0].bytes().ptr) + block_location.vector_offset,
        @intFromPtr(mapped_projection.value.bytes.ptr),
    );
    try std.testing.expect(mapped_projection.value.exact_residual == null);
    const mapped_exact = try opened.viewExactFromProjection(mapped_projection);
    try std.testing.expectEqual(
        @intFromPtr(opened.blocks[0].bytes().ptr) + block_location.residual_offset,
        @intFromPtr(mapped_exact.exact_residual.?.ptr),
    );
    try std.testing.expectEqualSlices(f32, &.{ 1.25, -2.5, 3.75 }, try mapped_exact.decodeExactInto(&exact_decoded));
    try std.testing.expectError(
        error.BufferTooSmall,
        opened.readProjectionInto(located, payload_scratch[0..1]),
    );
    try std.testing.expectError(
        error.BufferTooSmall,
        opened.readExactInto(located, payload_scratch[0..1]),
    );

    const found = try opened.getHashedInto(
        "artifact-a",
        vector_block.keyHash("artifact-a"),
        1,
        7,
        &payload_scratch,
    );
    var decoded: [3]f32 = undefined;
    try std.testing.expectEqualSlices(f32, &.{ 1.25, -2.5, 3.75 }, try found.vector.decodeExactInto(&decoded));
    try std.testing.expectError(
        error.BufferTooSmall,
        opened.getHashedInto("artifact-a", vector_block.keyHash("artifact-a"), 1, 7, payload_scratch[0..1]),
    );
}

test "vector block store publishes snapshot base with committed WAL suffix" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/vector-block-snapshot-wal-suffix";
    var store = try Store.open(alloc, memory.storage(), root);
    defer store.deinit();

    var initial_writer = try vector_block.Writer.init(alloc, 1, 0, 1, 0);
    defer initial_writer.deinit();
    try initial_writer.appendVector("artifact-a", 0, 1, &.{1.0});
    const initial = try initial_writer.build();
    defer alloc.free(initial);
    try store.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = initial }}, true);

    // This lease represents a query that began before the replacement. It
    // must remain on the old immutable generation after CURRENT advances.
    var old_query = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer old_query.deinit();
    const boundary = store.walPrefixBoundary();

    var replacement_writer = try vector_block.Writer.init(alloc, 2, 0, 1, 0);
    defer replacement_writer.deinit();
    try replacement_writer.appendVector("artifact-a", 0, 2, &.{2.0});
    const replacement = try replacement_writer.build();
    defer alloc.free(replacement);
    const staged = [_]StagedBlock{try store.stageBlock(2, 0, 0, replacement)};

    // This complete batch raced the snapshot encoder. Publication retains its
    // exact byte suffix in the next WAL generation instead of replaying or
    // filtering records by source sequence.
    try store.appendBatch(try store.nextBatchId(), &.{.{
        .kind = .upsert,
        .key = "artifact-a",
        .source_sequence = 1,
        .revision = 3,
        .vector = &.{3.0},
    }}, 1, .{});
    try store.publishStagedBasePreservingWalTail(2, 0, &staged, &.{}, boundary);

    try std.testing.expectEqualSlices(f32, &.{1.0}, (try old_query.get("artifact-a", 0, null)).vector.vectorView().?);
    var current = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer current.deinit();
    try std.testing.expectEqual(@as(u64, 2), current.store.manifest.?.base_generation);
    try std.testing.expectEqual(@as(u64, 1), current.store.covered_source_sequence);
    try std.testing.expect(current.store.wal_has_mutations);
    try std.testing.expectEqualSlices(f32, &.{2.0}, (try current.get("artifact-a", 0, 2)).vector.vectorView().?);
    try std.testing.expectEqualSlices(f32, &.{3.0}, (try current.get("artifact-a", 1, 3)).vector.vectorView().?);
}

test "incremental vector WAL successor agrees with recovery and checkpoint" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(alloc);
    defer std.testing.expectEqual(resource_manager_mod.ServingWalMemory.Snapshot{}, manager.serving_wal.snapshot()) catch unreachable;
    const root = "/incremental-vector-wal";
    var store = try Store.open(alloc, memory.storage(), root);
    defer store.deinit();
    try store.publishEmptyBase(1, 0, .{ .shard_count = 1, .encoding = .float16 });
    var empty = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer empty.deinit();
    const rows = [_]BatchRecord{.{ .kind = .upsert, .key = "a", .source_sequence = 1, .revision = 1, .vector = &.{ 1, 2 } }};
    var encoded = try store.encodeBatch(try store.nextBatchId(), &rows, 1);
    defer encoded.deinit();
    empty.attachServingMemory(&manager);
    var first = try empty.prepareWalSuccessor(alloc, &encoded, true);
    defer first.deinit();
    first.attachServingMemory(&manager);
    const pinned_usage = manager.serving_wal.snapshot();
    try std.testing.expectEqual(@sizeOf(wal_view.Node), pinned_usage.nodes);
    try std.testing.expect(pinned_usage.chunks > encoded.bytes().len);
    try store.appendEncodedBatch(&encoded, &rows, .{});
    {
        var replay = try Store.openWithBlocks(alloc, memory.storage(), root);
        defer replay.deinit();
        replay.attachServingMemory(&manager);
        replay.attachServingMemory(&manager);
        try std.testing.expect(replay.replayBytes() > encoded.bytes().len);
        try std.testing.expectEqual(replay.replayBytes(), manager.serving_wal.snapshot().replay);
        try std.testing.expectEqual(pinned_usage.chunks, manager.serving_wal.snapshot().chunks);
    }
    try std.testing.expectEqual(pinned_usage, manager.serving_wal.snapshot());
    const updates = [_]BatchRecord{.{ .kind = .upsert, .key = "a", .source_sequence = 2, .revision = 2, .vector = &.{ 3, 4 } }};
    var second_bytes = try store.encodeBatch(try store.nextBatchId(), &updates, 2);
    defer second_bytes.deinit();
    var second = try first.prepareWalSuccessor(alloc, &second_bytes, true);
    defer second.deinit();
    try store.appendEncodedBatch(&second_bytes, &updates, .{});
    // The first reader still owns the original node. The successor stores
    // one new node and one path copy but only one new transaction chunk.
    try std.testing.expectEqual(3 * @sizeOf(wal_view.Node), manager.serving_wal.snapshot().nodes);
    try std.testing.expectEqual(pinned_usage.chunks + second_bytes.bytes().len +
        (pinned_usage.chunks - encoded.bytes().len), manager.serving_wal.snapshot().chunks);
    try std.testing.expectEqual(@as(usize, 0), second.wal_bytes.len);
    var scratch: [2]f32 = undefined;
    try std.testing.expectEqualSlices(f32, &.{ 1, 2 }, try (try first.get("a", 2, 1)).vector.decodeInto(&scratch));
    try std.testing.expectEqualSlices(f32, &.{ 1, 2 }, try (try second.get("a", 1, 1)).vector.decodeInto(&scratch));
    try std.testing.expectEqualSlices(f32, &.{ 3, 4 }, try (try second.get("a", 2, 2)).vector.decodeInto(&scratch));
    try std.testing.expect(try second.checkpointWalToDelta(true));
    var recovered = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer recovered.deinit();
    try std.testing.expectEqual(@as(u64, 2), recovered.store.covered_source_sequence);
    try std.testing.expectEqualSlices(f32, &.{ 3, 4 }, try (try recovered.get("a", 2, 2)).vector.decodeExactInto(&scratch));
    try std.testing.expectEqualSlices(f32, &.{ 1, 2 }, try (try first.get("a", 2, 1)).vector.decodeInto(&scratch));
}

test "native compaction staging preserves concurrent WAL suffix and old query leases" {
    try testNativeCompactionSuffix(false);
}

test "sealed vector WAL compaction retains active file without copying suffix" {
    try testNativeCompactionSuffix(true);
}

fn testNativeCompactionSuffix(sealed: bool) !void {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/native-compaction-staging-suffix";
    var store = try Store.open(alloc, memory.storage(), root);
    defer store.deinit();
    var writer = try vector_block.Writer.initWithEncoding(alloc, 1, 0, 1, 0, .float16);
    defer writer.deinit();
    try writer.appendVector("b", 0, 1, &.{2.0});
    try writer.appendVector("a", 0, 1, &.{1.0});
    const base = try writer.build();
    defer alloc.free(base);
    try store.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = base }}, true);
    try store.appendBatch(try store.nextBatchId(), &.{.{
        .kind = .upsert,
        .key = "a",
        .source_sequence = 1,
        .revision = 2,
        .vector = &.{3.0},
    }}, 1, .{});
    if (sealed) try std.testing.expect(try store.sealWal());
    var old_query = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer old_query.deinit();
    const prefix = old_query.store.walPrefixBoundary();
    const attempts_before = test_native_base_build_attempts.load(.acquire);
    {
        // Allocation failure happens after admission to corpus staging and
        // must remain visible in the work budget even without a staged result.
        var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
        const original = old_query.store.alloc;
        old_query.store.alloc = failing.allocator();
        defer old_query.store.alloc = original;
        try std.testing.expectError(error.OutOfMemory, old_query.stageDeltasToBaseWithShardCount(1, 4096));
        try std.testing.expectEqual(attempts_before + 1, test_native_base_build_attempts.load(.acquire));
    }
    var staged = (try old_query.stageDeltasToBaseWithShardCount(1, 4096)).?;
    try std.testing.expectEqual(attempts_before + 2, test_native_base_build_attempts.load(.acquire));
    defer staged.deinit();
    try std.testing.expectEqual(@as(u64, 1), store.manifest.?.latest_generation);
    // These source effects commit after the encoder selected its immutable
    // source. Their byte suffix, including tombstones, must survive flattening.
    try store.appendBatch(try store.nextBatchId(), &.{
        .{ .kind = .upsert, .key = "a", .source_sequence = 2, .revision = 3, .vector = &.{4.0} },
        .{ .kind = .tombstone, .key = "b", .source_sequence = 2, .revision = 3 },
    }, 2, .{});
    if (sealed) {
        // Backup retained the new suffix, but the prefix still belongs to
        // the staged build. A different layout or append target does not.
        try std.testing.expect(try store.sealWal());
        var stale = prefix;
        stale.manifest_generation = 0;
        try std.testing.expectError(error.InvalidVectorBlockPublicationBoundary, store.prepareStagedBaseBuild(&staged, .{ .flatten_prefix = stale }));
        stale = prefix;
        stale.sealed_count = 0;
        try std.testing.expectError(error.InvalidVectorBlockPublicationBoundary, store.prepareStagedBaseBuild(&staged, .{ .flatten_prefix = stale }));
    }
    // Reader allocation and suffix copying happen before the durable fence.
    // A source append in that interval must reject this prepared publication.
    var raced = try store.prepareStagedBaseBuild(&staged, .{ .flatten_prefix = prefix });
    defer raced.deinit();
    var prepared_readers = try raced.openReaders(alloc, &old_query);
    defer prepared_readers.deinit();
    try store.appendCoverage(try store.nextBatchId(), 3, .{});
    try std.testing.expectError(error.InvalidVectorBlockPublicationBoundary, store.commitPrepared(&raced));
    try std.testing.expect(!store.poisoned);
    var prepared = try store.prepareStagedBaseBuild(&staged, .{ .flatten_prefix = prefix });
    defer prepared.deinit();
    if (sealed) {
        try std.testing.expectEqual(store.wal_generation, prepared.next.wal_generation);
        try std.testing.expectEqual(store.wal_committed_bytes - prefix.committed_bytes, prepared.next.wal_committed_bytes);
        try std.testing.expectEqual(@as(u8, 1), prepared.next.manifest.?.sealed_wals.count);
        try std.testing.expectEqualDeep(store.manifest.?.sealed_wals.items[1], prepared.next.manifest.?.sealed_wals.items[0]);
    }
    var live_disk = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer live_disk.deinit();
    var live_view = try live_disk.clone(alloc);
    defer live_view.deinit();
    var published_readers = try prepared.openReaders(alloc, &live_view);
    defer published_readers.deinit();
    if (sealed) {
        try std.testing.expectEqual(@as(usize, 0), published_readers.wal_bytes.len);
        const old_value = (try live_view.get("a", 3, 3)).vector;
        const new_value = (try published_readers.get("a", 3, 3)).vector;
        try std.testing.expectEqual(old_value.vectorView().?.ptr, new_value.vectorView().?.ptr);
    }
    try store.commitPrepared(&prepared);
    staged.disarmCleanup();
    prepared.reclaimObsolete();
    var restarted = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer restarted.deinit();
    try std.testing.expectEqual(@as(u64, 3), restarted.store.covered_source_sequence);
    try std.testing.expectEqual(@as(u64, 3), published_readers.store.covered_source_sequence);
    var scratch: [1]f32 = undefined;
    try std.testing.expectEqualSlices(f32, &.{3.0}, try (try old_query.get("a", 1, 2)).vector.decodeInto(&scratch));
    try std.testing.expectEqualSlices(f32, &.{2.0}, try (try old_query.get("b", 1, 1)).vector.decodeInto(&scratch));
    try std.testing.expectEqualSlices(f32, &.{4.0}, try (try restarted.get("a", 2, 3)).vector.decodeInto(&scratch));
    try std.testing.expect((try restarted.get("b", 2, null)) == .tombstone);
}

test "vector block empty cut preserves batch zero in reused publication readers" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/empty-cut-zero-batch";
    var store = try Store.open(alloc, memory.storage(), root);
    defer store.deinit();
    try store.publishEmptyBase(1, 0, .{ .shard_count = 1, .encoding = .float32 });
    const boundary = store.walPrefixBoundary();
    try store.appendBatch(0, &.{.{ .kind = .upsert, .key = "a", .source_sequence = 1, .revision = 1, .vector = &.{3.0} }}, 1, .{});
    var disk = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer disk.deinit();
    var live = try disk.clone(alloc);
    defer live.deinit();
    var output = try store.beginStreamingBlock(2, 0, 0, 1, .float32);
    defer output.deinit();
    const staged = try output.finish();
    var prepared = try store.prepareSourceCollection(2, &.{staged}, &.{}, boundary);
    defer prepared.deinit();
    var readers = try prepared.openReaders(alloc, &live);
    defer readers.deinit();
    try std.testing.expectEqual(@as(usize, 0), readers.wal_bytes.len);
    try std.testing.expect((try readers.get("a", 1, 1)) == .vector);
    try store.commitPrepared(&prepared);
    var reopened = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer reopened.deinit();
    try std.testing.expect((try reopened.get("a", 1, 1)) == .vector);
}

test "vector block reuse binds retained readers staged blocks and WAL to the storage owner" {
    const Fixture = struct {
        prior: Opened,
        staged: ValidatedBlock,
        publication: Store.PreparedPublication,
        tail: f32,

        fn deinit(self: *@This()) void {
            self.staged.deinit(std.testing.allocator);
            self.publication.deinit();
            self.prior.deinit();
        }

        fn blockBytes(generation: u64, key: []const u8) ![]u8 {
            var writer = try vector_block.Writer.initWithEncoding(std.testing.allocator, generation, 0, 1, 0, .float32);
            defer writer.deinit();
            try writer.appendVector(key, 0, 1, &.{7});
            return writer.build();
        }

        fn init(storage: lsm_backend.Storage, root: []const u8, key_byte: u8, value: f32) !@This() {
            const a = std.testing.allocator;
            // The returned leases must survive destruction of both the input
            // protection and the writer. All roots have identical descriptors.
            var protection = lsm_backend.WalProtection.initForDirectory(std.testing.io, &@splat(key_byte), @splat(17));
            defer protection.deinit();
            protection.index_format = .graph;
            const binding: Protection = .{ .directory = &protection };
            var store = try Store.openWriter(a, storage, root, binding);
            defer store.deinit();
            const base = try blockBytes(1, "base");
            defer a.free(base);
            try store.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = base }}, true);
            const boundary = store.walPrefixBoundary();
            try store.appendBatch(1, &.{.{ .kind = .upsert, .key = "tail", .source_sequence = 1, .revision = 1, .vector = &.{value} }}, 1, .{});
            var disk = try Store.openReaders(a, storage, root, binding, true, null);
            defer disk.deinit();
            var prior = try disk.clone(a);
            errdefer prior.deinit();
            const data = try blockBytes(2, "staged");
            defer a.free(data);
            const receipt = try store.stageBlock(2, 0, 0, data);
            var staged = try validateStagedBlock(&store, receipt);
            errdefer staged.deinit(a);
            return .{
                .prior = prior,
                .staged = staged,
                .publication = try store.prepareSourceCollection(2, &.{receipt}, &.{}, boundary),
                .tail = value,
            };
        }

        fn check(self: *const @This(), candidate: *const @This(), reuse: bool) !void {
            try std.testing.expectEqualDeep(self.prior.store.walPrefixBoundary(), candidate.prior.store.walPrefixBoundary());
            try std.testing.expectEqualDeep(self.publication.next.manifest_segments, candidate.publication.next.manifest_segments);
            var admitted = try self.publication.openReadersValidated(std.testing.allocator, &candidate.prior, &.{candidate.staged});
            defer admitted.deinit();
            try std.testing.expectEqual(@as(usize, 2), admitted.blocks.len);
            try std.testing.expectEqual(reuse, admitted.blocks[0].shared == candidate.prior.blocks[0].shared);
            try std.testing.expectEqual(reuse, admitted.blocks[1].shared == candidate.staged.block.shared);
            try std.testing.expectEqual(reuse, admitted.wal_inventory_delta != null);
            try std.testing.expectEqualSlices(f32, &.{self.tail}, (try admitted.get("tail", 1, 1)).vector.vectorView().?);
            try std.testing.expectEqualSlices(f32, &.{candidate.tail}, (try candidate.prior.get("tail", 1, 1)).vector.vectorView().?);
        }
    };
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(base);
    const live = try std.fs.path.join(a, &.{ base, "live" });
    defer a.free(live);
    const peer = try std.fs.path.join(a, &.{ base, "peer" });
    defer a.free(peer);
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    var original = try Fixture.init(native.storage(), live, 41, 1);
    defer original.deinit();
    try original.check(&original, true);
    {
        // Identical paths can be served by distinct storage instances. A
        // provider handoff still has to authenticate the immutable base.
        var next = try lsm_backend.NativeStorage.init(a, .threaded);
        defer next.deinit();
        var reopened = try Store.openReaders(a, next.storage(), live, original.prior.store.protection(), true, &original.prior);
        defer reopened.deinit();
        try std.testing.expect(reopened.blocks[0].shared != original.prior.blocks[0].shared);
        try std.testing.expectEqualSlices(f32, &.{original.tail}, (try reopened.get("tail", 1, 1)).vector.vectorView().?);
    }
    // A copied key does not confer ownership of another root's readers.
    var other = try Fixture.init(native.storage(), peer, 41, 2);
    defer other.deinit();
    try other.check(&original, false);
    // Reinstall at the exact same path and scope ID with a different key.
    // The old generation stays pinned but cannot supply the replacement.
    try tmp.dir.rename("live", tmp.dir, "retired", io);
    var replacement = try Fixture.init(native.storage(), live, 42, 3);
    defer replacement.deinit();
    try replacement.check(&original, false);
    try replacement.check(&replacement, true);
}

test "sealed vector WAL recovers multiple extents and trims only active torn suffix" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/sealed-vector-recovery";
    var store = try Store.open(alloc, memory.storage(), root);
    defer store.deinit();
    try store.publishEmptyBase(1, 0, .{ .shard_count = 1 });
    try store.appendBatch(0, &.{.{ .kind = .upsert, .key = "a", .source_sequence = 0, .revision = 1, .vector = &.{1.0} }}, 0, .{});
    try std.testing.expect(try store.sealWal());
    try store.appendCoverage(try store.nextBatchId(), 5, .{});
    try std.testing.expect(try store.sealWal());
    try std.testing.expect(!try store.sealWal());
    try store.appendBatch(try store.nextBatchId(), &.{.{ .kind = .upsert, .key = "b", .source_sequence = 6, .revision = 1, .vector = &.{2.0} }}, 6, .{});
    const active_bytes = store.wal_committed_bytes - try store.manifest.?.sealed_wals.bytes();
    const path = try store.walPathAlloc(store.wal_generation);
    defer alloc.free(path);
    try memory.storage().appendFileAbsolute(alloc, path, "torn", false);
    var recovered = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer recovered.deinit();
    try std.testing.expectEqual(@as(u64, 0), recovered.store.segment_covered_source_sequence);
    try std.testing.expectEqual(@as(u64, 6), recovered.store.covered_source_sequence);
    try std.testing.expectEqual(active_bytes, try memory.storage().fileSize(path));
    try std.testing.expectEqual(@as(u8, 2), recovered.store.manifest.?.sealed_wals.count);
    try std.testing.expectEqual(@as(?u64, 6), recovered.store.active_wal_min_mutation_sequence);
    try std.testing.expectEqualSlices(f32, &.{1.0}, (try recovered.get("a", 6, 1)).vector.vectorView().?);
    try std.testing.expectEqualSlices(f32, &.{2.0}, (try recovered.get("b", 6, 1)).vector.vectorView().?);
    _ = try recovered.store.reclaimUnreferencedFiles();
    const sealed_path = try store.walPathAlloc(store.manifest.?.sealed_wals.items[0].generation);
    defer alloc.free(sealed_path);
    try std.testing.expectEqual(store.manifest.?.sealed_wals.items[0].committed_bytes, try memory.storage().fileSize(sealed_path));
    try memory.storage().appendFileAbsolute(alloc, sealed_path, "torn", false);
    try std.testing.expectError(error.InvalidVectorWalExtent, Store.openWithBlocks(alloc, memory.storage(), root));
}

test "vector WAL tail repair unwinds allocation failures" {
    const Fixture = struct {
        fn run(recovery_alloc: Allocator) !void {
            const alloc = std.testing.allocator;
            const root = "/vector-repair-allocation";
            var memory = lsm_backend.MemoryStorage.init(alloc);
            defer memory.deinit();
            var store = try Store.open(alloc, memory.storage(), root);
            defer store.deinit();
            try store.publishEmptyBase(1, 0, .{ .shard_count = 1 });
            try store.appendBatch(try store.nextBatchId(), &.{.{
                .kind = .upsert,
                .key = "a",
                .source_sequence = 1,
                .revision = 1,
                .vector = &.{2.0},
            }}, 1, .{});
            const path = try store.walPathAlloc(store.wal_generation);
            defer alloc.free(path);
            try memory.storage().appendFileAbsolute(alloc, path, "torn", false);

            // Force the copy fallback so allocation injection covers its
            // replacement parser even on allocators that can shrink in place.
            var no_resize = std.testing.FailingAllocator.init(recovery_alloc, .{ .resize_fail_index = 0 });
            var recovered = try Store.openWithBlocks(no_resize.allocator(), memory.storage(), root);
            defer recovered.deinit();
            try std.testing.expectEqual(store.wal_committed_bytes, try memory.storage().fileSize(path));
            try std.testing.expectEqualSlices(f32, &.{2.0}, (try recovered.get("a", 1, 1)).vector.vectorView().?);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "sealed vector WAL poisons ambiguous append-target publication" {
    @import("antfly_test_error_logs").expectErrorLogs(1);
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/sealed-vector-ambiguous";
    var store = try Store.open(alloc, memory.storage(), root);
    defer store.deinit();
    try store.publishEmptyBase(1, 0, .{ .shard_count = 1 });
    try store.appendCoverage(1, 1, .{});
    generation_publication.injectPostPublishFailuresForTest(2);
    try std.testing.expectError(error.GenerationPublicationDurabilityUncertain, store.sealWal());
    try std.testing.expect(store.poisoned);
    try std.testing.expectError(error.VectorBlockStoreRequiresReopen, store.appendCoverage(2, 2, .{}));
    var recovered = try Store.open(alloc, memory.storage(), root);
    defer recovered.deinit();
    try std.testing.expectEqual(@as(u64, 1), recovered.covered_source_sequence);
    try std.testing.expectEqual(@as(u8, 1), recovered.manifest.?.sealed_wals.count);
    try recovered.appendCoverage(2, 2, .{});
}

test "vector block store shared manifest declares a new scope without changing old leases" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/vector-block-declare-scope";
    const artifact_a: ArtifactScope = .{ .name_hash = 11, .dimensions = 2 };
    const scope_a = artifact_a.coverageHash();
    const scope_b = std.math.maxInt(u64);
    var store = try Store.open(alloc, memory.storage(), root);
    defer store.deinit();

    try store.publishEmptyBase(1, 7, .{ .artifact_scopes = &.{artifact_a} });
    try store.appendBatch(try store.nextBatchId(), &.{.{
        .kind = .upsert,
        .key = "artifact-a",
        .source_sequence = 7,
        .revision = 3,
        .vector = &.{ 1.0, 2.0 },
    }}, 7, .{});
    const wal_generation = store.wal_generation;
    const wal_bytes = store.wal_committed_bytes;
    try store.shareManifest();
    var prior = try store.clone(alloc);
    defer prior.deinit();
    try std.testing.expect(try store.declareArtifactScopes(&.{ scope_a, scope_b }));
    try std.testing.expectEqual(@as(usize, 1), prior.manifest.?.coverages.len);
    try std.testing.expectEqual(scope_a, prior.manifest.?.coverages[0].scope_hash);
    try std.testing.expect(!try store.declareArtifactScopes(&.{scope_b}));
    try std.testing.expectEqual(wal_generation, store.wal_generation);
    try std.testing.expectEqual(wal_bytes, store.wal_committed_bytes);
    try std.testing.expectEqual(@as(usize, 2), store.manifest.?.coverages.len);
    try std.testing.expectEqual(scope_a, store.manifest.?.coverages[0].scope_hash);
    try std.testing.expectEqual(scope_b, store.manifest.?.coverages[1].scope_hash);
    try std.testing.expectEqual(@as(u64, 0), store.manifest.?.coverages[1].vector_count);

    var reopened = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer reopened.deinit();
    try std.testing.expectEqual(wal_generation, reopened.store.wal_generation);
    try std.testing.expectEqual(wal_bytes, reopened.store.wal_committed_bytes);
    try std.testing.expectEqual(@as(usize, 2), reopened.store.manifest.?.coverages.len);
    var decoded: [2]f32 = undefined;
    try std.testing.expectEqualSlices(
        f32,
        &.{ 1.0, 2.0 },
        try (try reopened.get("artifact-a", 7, 3)).vector.decodeExactInto(&decoded),
    );
}

test "vector block store authoritative snapshot flattens older WAL prefix" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/vector-block-snapshot-flatten-prefix";
    var store = try Store.open(alloc, memory.storage(), root);
    defer store.deinit();

    var initial_writer = try vector_block.Writer.init(alloc, 1, 0, 1, 0);
    defer initial_writer.deinit();
    try initial_writer.appendVector("artifact-a", 0, 1, &.{1.0});
    const initial = try initial_writer.build();
    defer alloc.free(initial);
    try store.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = initial }}, true);
    try store.appendBatch(try store.nextBatchId(), &.{.{
        .kind = .upsert,
        .key = "artifact-a",
        .source_sequence = 1,
        .revision = 2,
        .vector = &.{2.0},
    }}, 1, .{});

    // A separately pinned authoritative snapshot at sequence two contains the
    // complete older WAL prefix. Publishing at that newer watermark may drop
    // the prefix only when its boundary is the current committed WAL end.
    const flattened = store.walPrefixBoundary();
    var replacement_writer = try vector_block.Writer.init(alloc, 2, 0, 1, 2);
    defer replacement_writer.deinit();
    try replacement_writer.appendVector("artifact-a", 2, 3, &.{3.0});
    const replacement = try replacement_writer.build();
    defer alloc.free(replacement);
    const staged = [_]StagedBlock{try store.stageBlock(2, 2, 0, replacement)};
    try store.publishStagedBasePreservingWalTail(2, 2, &staged, &.{}, flattened);

    var current = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer current.deinit();
    try std.testing.expectEqual(@as(u64, 2), current.store.covered_source_sequence);
    try std.testing.expect(!current.store.wal_has_mutations);
    try std.testing.expectEqual(@as(u64, 0), current.store.wal_committed_bytes);
    try std.testing.expectEqualSlices(f32, &.{3.0}, (try current.get("artifact-a", 2, 3)).vector.vectorView().?);
}

test "owned staged base can reset a restored source epoch" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/vector-block-reset-source-epoch";
    var store = try Store.open(alloc, memory.storage(), root);
    defer store.deinit();

    var initial_writer = try vector_block.Writer.init(alloc, 1, 0, 1, 0);
    defer initial_writer.deinit();
    try initial_writer.appendVector("artifact-a", 0, 1, &.{0.0});
    const initial = try initial_writer.build();
    defer alloc.free(initial);
    try store.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = initial }}, true);
    try store.appendBatch(try store.nextBatchId(), &.{.{
        .kind = .upsert,
        .key = "artifact-a",
        .source_sequence = 6,
        .revision = 6,
        .vector = &.{6.0},
    }}, 6, .{});

    // A normal replacement cannot move behind a committed WAL tail. Restore
    // is different: the complete imported source snapshot establishes a new
    // sequence epoch and must retire every mutation from the old source.
    var replacement_writer = try vector_block.Writer.init(alloc, 2, 0, 1, 1);
    defer replacement_writer.deinit();
    try replacement_writer.appendVector("artifact-a", 1, 1, &.{1.0});
    const replacement = try replacement_writer.build();
    defer alloc.free(replacement);
    const receipt = try store.stageBlock(2, 1, 0, replacement);
    var build: StagedBaseBuild = .{
        .alloc = alloc,
        .storage = memory.storage(),
        .root_dir = try alloc.dupe(u8, root),
        .generation = 2,
        .covered_source_sequence = 1,
        .staged = try alloc.dupe(StagedBlock, &.{receipt}),
        .coverages = try alloc.alloc(vector_manifest.Coverage, 0),
        .stats = .{},
    };
    defer build.deinit();
    try store.publishStagedBaseBuild(&build, .reset_source_epoch);

    var current = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer current.deinit();
    try std.testing.expectEqual(@as(u64, 1), current.store.covered_source_sequence);
    try std.testing.expect(!current.store.wal_has_mutations);
    try std.testing.expectEqual(@as(u64, 0), current.store.wal_committed_bytes);
    try std.testing.expectEqualSlices(f32, &.{1.0}, (try current.get("artifact-a", 1, 1)).vector.vectorView().?);
}

test "vector block store poisons ambiguous CURRENT publication" {
    @import("antfly_test_error_logs").expectErrorLogs(1);
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    var store = try Store.open(alloc, memory.storage(), "/vector-block-ambiguous-current");

    var writer = try vector_block.Writer.init(alloc, 1, 0, 1, 0);
    defer writer.deinit();
    try writer.appendVector("artifact-a", 0, 1, &.{ 1.0, 2.0 });
    const base = try writer.build();
    defer alloc.free(base);

    generation_publication.injectPostPublishFailuresForTest(2);
    try std.testing.expectError(
        error.GenerationPublicationDurabilityUncertain,
        store.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = base }}, true),
    );
    try std.testing.expect(store.poisoned);
    try std.testing.expectError(error.VectorBlockStoreRequiresReopen, store.appendCoverage(1, 1, .{}));
    store.deinit();

    store = try Store.open(alloc, memory.storage(), "/vector-block-ambiguous-current");
    defer store.deinit();
    try std.testing.expectEqual(@as(u64, 1), store.manifest.?.base_generation);
    try std.testing.expectEqual(@as(u64, 0), store.covered_source_sequence);
}

test "owned staged base removes blocks after pre-CURRENT rejection" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/vector-block-staged-rejected";
    var store = try Store.open(alloc, memory.storage(), root);
    defer store.deinit();

    var writer = try vector_block.Writer.init(alloc, 1, 0, 1, 0);
    defer writer.deinit();
    try writer.appendVector("artifact-a", 0, 1, &.{ 1.0, 2.0 });
    const base = try writer.build();
    defer alloc.free(base);
    const receipt = try store.stageBlock(1, 0, 0, base);
    const block_path = try store.blockPathAlloc(1, 0);
    defer alloc.free(block_path);

    var build: StagedBaseBuild = .{
        .alloc = alloc,
        .storage = memory.storage(),
        .root_dir = try alloc.dupe(u8, root),
        .generation = 1,
        .covered_source_sequence = 0,
        .staged = try alloc.dupe(StagedBlock, &.{receipt}),
        .coverages = try alloc.alloc(vector_manifest.Coverage, 0),
        .stats = .{},
    };
    // Receipt validation fails before CURRENT. The owner must remove the
    // durable reservation instead of accumulating an unreachable generation.
    build.staged[0].bytes += 1;
    try std.testing.expectError(error.MissingVectorBlock, store.publishStagedBaseBuild(&build, .no_tail));
    build.deinit();
    try std.testing.expectError(error.FileNotFound, memory.storage().fileSize(block_path));
}

test "owned staged base survives ambiguous CURRENT publication" {
    @import("antfly_test_error_logs").expectErrorLogs(1);
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/vector-block-staged-ambiguous";
    var store = try Store.open(alloc, memory.storage(), root);

    var writer = try vector_block.Writer.init(alloc, 1, 0, 1, 0);
    defer writer.deinit();
    try writer.appendVector("artifact-a", 0, 1, &.{ 1.0, 2.0 });
    const base = try writer.build();
    defer alloc.free(base);
    const receipt = try store.stageBlock(1, 0, 0, base);
    const block_path = try store.blockPathAlloc(1, 0);
    defer alloc.free(block_path);

    var build: StagedBaseBuild = .{
        .alloc = alloc,
        .storage = memory.storage(),
        .root_dir = try alloc.dupe(u8, root),
        .generation = 1,
        .covered_source_sequence = 0,
        .staged = try alloc.dupe(StagedBlock, &.{receipt}),
        .coverages = try alloc.alloc(vector_manifest.Coverage, 0),
        .stats = .{},
    };
    generation_publication.injectPostPublishFailuresForTest(2);
    try std.testing.expectError(
        error.GenerationPublicationDurabilityUncertain,
        store.publishStagedBaseBuild(&build, .no_tail),
    );
    try std.testing.expect(store.poisoned);
    build.deinit();
    try std.testing.expect((try memory.storage().fileSize(block_path)) > 0);
    store.deinit();

    store = try Store.open(alloc, memory.storage(), root);
    defer store.deinit();
    try std.testing.expectEqual(@as(u64, 1), store.manifest.?.base_generation);
}

test "vector block store checkpoints and consolidates sparse delta generations" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/vector-block-delta-checkpoint";
    {
        var store = try Store.open(alloc, memory.storage(), root);
        defer store.deinit();
        var writer = try vector_block.Writer.initWithEncoding(alloc, 1, 0, 1, 0, .float16);
        defer writer.deinit();
        try writer.appendVector("artifact-a", 0, 0, &.{1.0});
        const base = try writer.build();
        defer alloc.free(base);
        try store.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = base }}, true);
    }

    // Fill the complete permitted delta chain. Every checkpoint is sparse and
    // leaves the immutable base untouched.
    for (1..vector_manifest.max_online_delta_generations + 1) |step| {
        const sequence: u64 = @intCast(step);
        {
            var store = try Store.open(alloc, memory.storage(), root);
            defer store.deinit();
            const batch_id = try store.nextBatchId();
            try store.appendBatch(batch_id, &.{.{
                .kind = .upsert,
                .key = "artifact-a",
                .source_sequence = sequence,
                .revision = sequence,
                .vector = &.{@floatFromInt(step)},
            }}, sequence, .{});
        }
        {
            var opened = try Store.openWithBlocks(alloc, memory.storage(), root);
            defer opened.deinit();
            try std.testing.expect(try opened.checkpointWalToDelta(true));
            try std.testing.expect(!opened.store.wal_has_mutations);
            try std.testing.expectEqual(@as(usize, step + 1), opened.store.manifest.?.segments.len);
        }
    }

    // The next checkpoint merges all eight old deltas and the WAL into one
    // new delta. It does not rewrite the base and preserves the latest value.
    const final_sequence: u64 = vector_manifest.max_online_delta_generations + 1;
    {
        var store = try Store.open(alloc, memory.storage(), root);
        defer store.deinit();
        const batch_id = try store.nextBatchId();
        try store.appendBatch(batch_id, &.{.{
            .kind = .upsert,
            .key = "artifact-a",
            .source_sequence = final_sequence,
            .revision = final_sequence,
            .vector = &.{@floatFromInt(final_sequence)},
        }}, final_sequence, .{});
    }
    {
        var opened = try Store.openWithBlocks(alloc, memory.storage(), root);
        defer opened.deinit();
        try std.testing.expect(try opened.checkpointWalToDelta(true));
        try std.testing.expectEqual(@as(usize, 2), opened.store.manifest.?.segments.len);
        try std.testing.expectEqual(@as(u64, 1), opened.store.manifest.?.base_generation);
        try std.testing.expect(!opened.store.wal_has_mutations);
    }
    {
        var opened = try Store.openWithBlocks(alloc, memory.storage(), root);
        defer opened.deinit();
        try std.testing.expect(try opened.compactDeltasToBase());
        try std.testing.expectEqual(@as(usize, 1), opened.store.manifest.?.segments.len);
    }
    {
        var recovered = try Store.openWithBlocks(alloc, memory.storage(), root);
        defer recovered.deinit();
        const latest = (try recovered.get("artifact-a", final_sequence, null)).vector;
        try std.testing.expect(latest.quantization_error_norm != null);
        try std.testing.expect(latest.decoded_norm_lower_bound != null);
        try std.testing.expect(latest.exact_residual != null);
        var decoded: [1]f32 = undefined;
        try std.testing.expectEqualSlices(f32, &.{@floatFromInt(final_sequence)}, try latest.decodeExactInto(&decoded));
    }
}

test "vector block store bootstrap checkpoints remain append only past online limit" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/vector-block-bootstrap-linear-checkpoint";
    {
        var store = try Store.open(alloc, memory.storage(), root);
        defer store.deinit();
        var writer = try vector_block.Writer.initWithEncoding(alloc, 1, 0, 1, 0, .float16);
        defer writer.deinit();
        const base = try writer.build();
        defer alloc.free(base);
        try store.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = base }}, true);
    }

    for (1..vector_manifest.max_online_delta_generations + 2) |step| {
        const sequence: u64 = @intCast(step);
        var key_buf: [32]u8 = undefined;
        const key = try std.fmt.bufPrint(&key_buf, "artifact-{d}", .{step});
        {
            var store = try Store.open(alloc, memory.storage(), root);
            defer store.deinit();
            try store.appendBatch(try store.nextBatchId(), &.{.{
                .kind = .upsert,
                .key = key,
                .source_sequence = sequence,
                .revision = sequence,
                .vector = &.{@floatFromInt(step)},
            }}, sequence, .{});
        }
        {
            var opened = try Store.openWithBlocks(alloc, memory.storage(), root);
            defer opened.deinit();
            try std.testing.expect(try opened.checkpointWalToDelta(true));
        }
    }

    var recovered = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer recovered.deinit();
    try std.testing.expectEqual(
        @as(usize, vector_manifest.max_online_delta_generations + 2),
        recovered.store.manifest.?.segments.len,
    );
    try std.testing.expectEqual(
        @as(usize, vector_manifest.max_online_delta_generations + 1),
        deltaGenerationCount(recovered.store.manifest.?),
    );
    try std.testing.expect(recovered.baseOnlyVectorCount() == null);
    var decoded: [1]f32 = undefined;
    const latest_sequence: u64 = vector_manifest.max_online_delta_generations + 1;
    const latest = (try recovered.get("artifact-9", latest_sequence, latest_sequence)).vector;
    try std.testing.expectEqualSlices(f32, &.{9.0}, try latest.decodeInto(&decoded));

    // Stable-tip consolidation changes the bootstrap topology without
    // consulting the source store. Every destination shard is a complete base
    // member, exact residuals survive the spool, and CURRENT is immediately
    // restart-readable at the new routing fan-out.
    try std.testing.expect(try recovered.compactDeltasToBaseWithShardCount(4, 32));
    try std.testing.expectEqual(@as(u32, 4), recovered.store.manifest.?.shard_count);
    try std.testing.expectEqual(@as(usize, 4), recovered.store.manifest.?.segments.len);
    recovered.deinit();
    recovered = try Store.openWithBlocks(alloc, memory.storage(), root);
    try std.testing.expectEqual(@as(?u64, 9), recovered.baseOnlyVectorCount());
    for (1..10) |step| {
        var key_buf: [32]u8 = undefined;
        const key = try std.fmt.bufPrint(&key_buf, "artifact-{d}", .{step});
        const value = (try recovered.get(key, latest_sequence, @intCast(step))).vector;
        try std.testing.expect(value.exact_residual != null);
        try std.testing.expectEqualSlices(f32, &.{@as(f32, @floatFromInt(step))}, try value.decodeExactInto(&decoded));
    }
}

test "vector block store complete base compaction omits latest tombstones" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/vector-block-complete-base-tombstone";
    {
        var store = try Store.open(alloc, memory.storage(), root);
        defer store.deinit();
        var writer = try vector_block.Writer.initWithEncoding(alloc, 1, 0, 1, 0, .float16);
        defer writer.deinit();
        try writer.appendVector("deleted", 0, 1, &.{ 1.0, 2.0 });
        try writer.appendVector("retained", 0, 1, &.{ 3.0, 4.0 });
        const base = try writer.build();
        defer alloc.free(base);
        try store.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = base }}, true);
    }
    {
        var store = try Store.open(alloc, memory.storage(), root);
        defer store.deinit();
        const batch_id = try store.nextBatchId();
        try store.appendBatch(batch_id, &.{.{
            .kind = .tombstone,
            .key = "deleted",
            .source_sequence = 2,
            .revision = 2,
        }}, 2, .{});
    }
    {
        var opened = try Store.openWithBlocks(alloc, memory.storage(), root);
        defer opened.deinit();
        try std.testing.expect(try opened.checkpointWalToDelta(true));
    }
    {
        var opened = try Store.openWithBlocks(alloc, memory.storage(), root);
        defer opened.deinit();
        try std.testing.expect(try opened.compactDeltasToBase());
    }
    {
        var recovered = try Store.openWithBlocks(alloc, memory.storage(), root);
        defer recovered.deinit();
        try std.testing.expectEqual(@as(?u64, 1), recovered.baseOnlyVectorCount());
        try std.testing.expect((try recovered.get("deleted", 2, null)) == .missing);
        const retained = (try recovered.get("retained", 2, null)).vector;
        try std.testing.expect(retained.quantization_error_norm != null);
        try std.testing.expect(retained.decoded_norm_lower_bound != null);
        var decoded: [2]f32 = undefined;
        try std.testing.expectEqualSlices(f32, &.{ 3.0, 4.0 }, try retained.decodeInto(&decoded));
    }
}

test "vector block store reshard compacts committed WAL directly into exact base" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/vector-block-direct-wal-reshard";
    {
        var store = try Store.open(alloc, memory.storage(), root);
        defer store.deinit();
        var writer = try vector_block.Writer.initWithEncoding(alloc, 1, 0, 1, 0, .float16);
        defer writer.deinit();
        try writer.appendVector("updated", 0, 1, &.{ 1.25, -2.5 });
        const base = try writer.build();
        defer alloc.free(base);
        try store.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = base }}, true);
    }
    {
        var store = try Store.open(alloc, memory.storage(), root);
        defer store.deinit();
        try store.appendBatch(try store.nextBatchId(), &.{
            .{
                .kind = .upsert,
                .key = "updated",
                .source_sequence = 2,
                .revision = 2,
                .vector = &.{ 1.234567, -9.876543 },
            },
            .{
                .kind = .tombstone,
                .key = "deleted",
                .source_sequence = 2,
                .revision = 2,
            },
            .{
                .kind = .upsert,
                .key = "inserted",
                .source_sequence = 2,
                .revision = 2,
                .vector = &.{ 3.1415927, 2.7182817 },
            },
        }, 2, .{});
    }
    {
        var opened = try Store.openWithBlocks(alloc, memory.storage(), root);
        defer opened.deinit();
        try std.testing.expect(opened.store.wal_has_mutations);
        try std.testing.expect(try opened.compactDeltasToBaseWithShardCount(4, 32));
        try std.testing.expectEqual(@as(u64, 2), opened.store.manifest.?.base_generation);
        try std.testing.expectEqual(@as(u32, 4), opened.store.manifest.?.shard_count);
        try std.testing.expectEqual(@as(usize, 4), opened.store.manifest.?.segments.len);
        try std.testing.expect(!opened.store.wal_has_mutations);
    }
    {
        var recovered = try Store.openWithBlocks(alloc, memory.storage(), root);
        defer recovered.deinit();
        try std.testing.expectEqual(@as(?u64, 2), recovered.baseOnlyVectorCount());
        try std.testing.expect((try recovered.get("deleted", 2, null)) == .missing);
        var decoded: [2]f32 = undefined;
        const updated = (try recovered.get("updated", 2, 2)).vector;
        try std.testing.expect(updated.exact_residual != null);
        try std.testing.expectEqualSlices(f32, &.{ 1.234567, -9.876543 }, try updated.decodeExactInto(&decoded));
        const inserted = (try recovered.get("inserted", 2, 2)).vector;
        try std.testing.expect(inserted.exact_residual != null);
        try std.testing.expectEqualSlices(f32, &.{ 3.1415927, 2.7182817 }, try inserted.decodeExactInto(&decoded));
    }
}

test "vector block store empty authority checkpoints directly in logical shards" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/vector-block-empty-logical-shards";
    {
        var store = try Store.open(alloc, memory.storage(), root);
        defer store.deinit();
        var build: StagedBaseBuild = .{
            .alloc = alloc,
            .storage = memory.storage(),
            .root_dir = try alloc.dupe(u8, root),
            .generation = 1,
            .covered_source_sequence = 0,
            .logical_shard_count = 4,
            .encoding = .float16,
            .staged = try alloc.alloc(StagedBlock, 0),
            .coverages = try alloc.alloc(vector_manifest.Coverage, 0),
            .stats = .{},
        };
        defer build.deinit();
        try store.publishStagedBaseBuild(&build, .no_tail);
    }
    {
        var opened = try Store.openWithBlocks(alloc, memory.storage(), root);
        defer opened.deinit();
        try std.testing.expectEqual(@as(u32, 4), opened.store.manifest.?.shard_count);
        try std.testing.expectEqual(@as(usize, 0), opened.store.manifest.?.segments.len);
        try std.testing.expectEqual(Encoding.float16, opened.baseEncoding().?);
        try std.testing.expectEqual(@as(?u64, 0), opened.baseOnlyVectorCount());
    }
    {
        var store = try Store.open(alloc, memory.storage(), root);
        defer store.deinit();
        try store.appendBatch(try store.nextBatchId(), &.{
            .{
                .kind = .upsert,
                .key = "logical-a",
                .source_sequence = 1,
                .revision = 1,
                .vector = &.{ 1.234567, -9.876543 },
            },
            .{
                .kind = .upsert,
                .key = "logical-b",
                .source_sequence = 1,
                .revision = 1,
                .vector = &.{ 3.1415927, 2.7182817 },
            },
        }, 1, .{});
    }
    {
        var opened = try Store.openWithBlocks(alloc, memory.storage(), root);
        defer opened.deinit();
        try std.testing.expect(try opened.checkpointWalToDelta(true));
        try std.testing.expect(!opened.store.manifest.?.hasPhysicalBase());
        try std.testing.expect(opened.store.manifest.?.segments.len > 0);
        for (opened.store.manifest.?.segments) |segment| {
            try std.testing.expectEqual(@as(u64, 2), segment.generation);
            try std.testing.expect(segment.shard_id < 4);
        }
    }
    {
        var store = try Store.open(alloc, memory.storage(), root);
        defer store.deinit();
        try store.appendBatch(try store.nextBatchId(), &.{.{
            .kind = .upsert,
            .key = "logical-a",
            .source_sequence = 2,
            .revision = 2,
            .vector = &.{ -6.0221406, 9.1093837 },
        }}, 2, .{});
    }
    {
        var recovered = try Store.openWithBlocks(alloc, memory.storage(), root);
        defer recovered.deinit();
        var decoded: [2]f32 = undefined;
        const value = (try recovered.get("logical-a", 2, 2)).vector;
        // The live WAL is already authoritative float32; lossless residuals
        // are created only when it enters the compact float16 base.
        try std.testing.expectEqual(Encoding.float32, value.encoding);
        try std.testing.expectEqualSlices(f32, &.{ -6.0221406, 9.1093837 }, try value.decodeExactInto(&decoded));
        try std.testing.expect(try recovered.compactDeltasToBaseWithShardCount(4, 32));
        try std.testing.expect(recovered.store.manifest.?.hasPhysicalBase());
        try std.testing.expectEqual(@as(usize, 4), recovered.store.manifest.?.segments.len);
        try std.testing.expect(!recovered.store.wal_has_mutations);
    }
    {
        var recovered = try Store.openWithBlocks(alloc, memory.storage(), root);
        defer recovered.deinit();
        try std.testing.expectEqual(@as(?u64, 2), recovered.baseOnlyVectorCount());
        var decoded: [2]f32 = undefined;
        const value = (try recovered.get("logical-b", 2, 1)).vector;
        try std.testing.expectEqualSlices(f32, &.{ 3.1415927, 2.7182817 }, try value.decodeExactInto(&decoded));
    }
}

test "db range cardinality vector block rebuild excludes retained aliases at the snapshot cut" {
    const t = std.testing;
    const a = t.allocator;
    const ranges = @import("db/range_state.zig");
    const scope: ArtifactScope = .{ .name_hash = internal_keys.embeddingArtifactScopeHashForName("generated"), .dimensions = 3 };
    const payload = try artifact_codec.encodeDenseEmbeddingAlloc(a, null, &.{ 1, 2, 3 });
    defer a.free(payload);
    for ([_]Encoding{ .float16, .float32, .artifact_reference }) |encoding| {
        var backend = @import("mem_backend.zig").Backend.init(a, .{});
        defer backend.close();
        var primary = try @import("docstore.zig").DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
        defer primary.close();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var keys: [3][]const u8 = undefined;
        for ([_][]const u8{ "a", "m\x00", "m\x00z" }, &keys) |document, *key| {
            key.* = try internal_keys.embeddingArtifactKeyForDocumentAlloc(arena.allocator(), document, "generated");
            if (encoding == .artifact_reference) {
                const reference = try @import("artifact_payload.zig").Reference.forArtifact(key.*, payload);
                try primary.put(key.*, &reference.encode());
            } else try primary.put(key.*, payload);
        }
        const encoded = try ranges.encodeRangeAlloc(a, .{ .start = "m\x00", .end = "m\x00z" });
        defer a.free(encoded);
        try primary.put(ranges.range_key, encoded);
        var memory = lsm_backend.MemoryStorage.init(a);
        defer memory.deinit();
        var writer = try Store.open(a, memory.storage(), "/split-vector-base");
        defer writer.deinit();
        const stats = try writer.buildBaseFromArtifacts(&primary, 1, 1, .{ .shard_count = 2, .encoding = encoding, .artifact_scopes = &.{scope} });
        try t.expectEqual(1, stats.vectors);
        var opened = try Store.openWithBlocks(a, memory.storage(), "/split-vector-base");
        defer opened.deinit();
        try t.expectEqual(1, opened.baseOnlyCoverage(scope.coverageHash()).?.vector_count);
        try t.expect((try opened.get(keys[0], 1, null)) == .missing);
        try t.expect((try opened.get(keys[2], 1, null)) == .missing);
    }
}

test "vector block store bulk builder stages bounded shared shards" {
    const alloc = std.testing.allocator;
    const mem_backend = @import("mem_backend.zig");
    const docstore = @import("docstore.zig");
    var primary_backend = mem_backend.Backend.init(alloc, .{});
    defer primary_backend.close();
    const runtime_store = try primary_backend.runtimeStore(alloc, .{});
    var primary = try docstore.DocStore.openRuntime(alloc, runtime_store);
    defer primary.close();

    const key_a = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc-a", "embedding-v1");
    defer alloc.free(key_a);
    const key_b = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc-b", "embedding-v1");
    defer alloc.free(key_b);
    const key_c = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc-c", "embedding-v2");
    defer alloc.free(key_c);
    const payload_a = try artifact_codec.encodeDenseEmbeddingAlloc(alloc, null, &.{ 1.0, 2.0, 3.0 });
    defer alloc.free(payload_a);
    const payload_b = try artifact_codec.encodeDenseEmbeddingAlloc(alloc, null, &.{ 100_000.0, -250_000.0, 6.0 });
    defer alloc.free(payload_b);
    const payload_c = try artifact_codec.encodeDenseEmbeddingAlloc(alloc, null, &.{ 4.0, 5.0, 6.0 });
    defer alloc.free(payload_c);
    try primary.put(key_a, payload_a);
    try primary.put(key_b, payload_b);
    try primary.put(key_c, payload_c);
    try primary.put("ordinary-document", "{\"body\":\"not an artifact\"}");

    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    var store = try Store.open(alloc, memory.storage(), "/vector-block-builder");
    defer store.deinit();
    const embedding_v1: ArtifactScope = .{ .name_hash = internal_keys.embeddingArtifactScopeHashForName("embedding-v1"), .dimensions = 3 };
    const embedding_v1_scope = embedding_v1.coverageHash();
    const stats = try store.buildBaseFromArtifacts(&primary, 1, 9, .{
        .shard_count = 4,
        .spool_buffer_bytes = 32,
        .encoding = .float16,
        .artifact_scopes = &.{embedding_v1},
    });
    try std.testing.expectEqual(@as(u64, 2), stats.vectors);
    try std.testing.expectEqual(@as(u64, 24), stats.vector_bytes);

    // An authoritative snapshot may advance an older base directly when its
    // WAL is empty. This is the safe bootstrap/migration replacement path.
    const payload_a2 = try artifact_codec.encodeDenseEmbeddingAlloc(alloc, null, &.{ 7.0, 8.0, 9.0 });
    defer alloc.free(payload_a2);
    try primary.put(key_a, payload_a2);
    try store.appendCoverage(try store.nextBatchId(), 10, .{});
    try std.testing.expect(!store.wal_has_mutations);
    _ = try store.buildBaseFromArtifacts(&primary, 2, 10, .{
        .shard_count = 8,
        .spool_buffer_bytes = 32,
        .encoding = .float16,
        .artifact_scopes = &.{embedding_v1},
    });
    for (0..8) |shard| {
        if (shard < 4) {
            const old_path = try store.blockPathAlloc(1, @intCast(shard));
            defer alloc.free(old_path);
            try std.testing.expectError(error.FileNotFound, memory.storage().fileSize(old_path));
        }
        const current_path = try store.blockPathAlloc(2, @intCast(shard));
        defer alloc.free(current_path);
        try std.testing.expect((try memory.storage().fileSize(current_path)) > 0);
    }

    var opened = try Store.openWithBlocks(alloc, memory.storage(), "/vector-block-builder");
    defer opened.deinit();
    try std.testing.expectEqual(Encoding.float16, opened.baseEncoding().?);
    try std.testing.expectEqual(
        vector_manifest.ScorePrecision.authoritative_float32_with_bounded_float16,
        opened.scorePrecision(),
    );
    try std.testing.expectEqual(@as(?u64, 2), opened.baseOnlyVectorCount());
    try std.testing.expectEqual(@as(u64, 2), opened.baseOnlyCoverage(embedding_v1_scope).?.vector_count);
    try std.testing.expect(opened.baseOnlyCoverage(internal_keys.embeddingArtifactScopeHashForName("embedding-v2")) == null);
    try std.testing.expect((try opened.get(key_c, 10, null)) == .missing);
    const revision_a = std.hash.XxHash64.hash(0, payload_a2);
    const projected = (try opened.get(key_a, 10, revision_a)).vector;
    try std.testing.expect(projected.quantization_error_norm != null);
    try std.testing.expect(projected.decoded_norm_lower_bound != null);
    try std.testing.expect(projected.exact_residual != null);
    var decoded: [3]f32 = undefined;
    try std.testing.expectEqualSlices(f32, &.{ 7.0, 8.0, 9.0 }, try projected.decodeExactInto(&decoded));
    const revision_b = std.hash.XxHash64.hash(0, payload_b);
    const scaled = (try opened.get(key_b, 10, revision_b)).vector;
    try std.testing.expect(scaled.quantization_error_norm != null);
    try std.testing.expect(scaled.decoded_norm_lower_bound != null);
    try std.testing.expect(scaled.exact_residual != null);
    _ = try scaled.decodeExactInto(&decoded);
    try std.testing.expectEqual(@as(u32, @bitCast(@as(f32, 100_000.0))), @as(u32, @bitCast(decoded[0])));
    try std.testing.expectEqual(@as(u32, @bitCast(@as(f32, -250_000.0))), @as(u32, @bitCast(decoded[1])));
    try std.testing.expect((try opened.get("ordinary-document", 9, null)) == .missing);
}

test "source vector payloads adaptive location cache admits repeats and releases reservations" {
    const alloc = std.testing.allocator;
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(alloc);
    const cache = try ReferenceLocationCache.createWithPolicy(alloc, 65536, true);
    defer cache.deinit();
    try cache.attachManager(alloc, &manager);
    try std.testing.expectEqual(@as(u64, 0), cache.resident_bytes.load(.monotonic));
    const digest = @as([32]u8, @splat(7));
    const located: LocatedValue = .{ .block = .{ .reader_index = 0, .reader_generation = 1, .reader_shard_id = 0, .location = undefined } };
    cache.put(&digest, 42, located);
    try std.testing.expectEqual(@as(u64, 0), cache.resident_bytes.load(.monotonic));
    cache.put(&digest, 42, located);
    const resident = cache.resident_bytes.load(.monotonic);
    try std.testing.expect(resident > 0);
    try std.testing.expectEqual(resident, ReferenceLocationCache.reclaim(cache, resident));
    try std.testing.expectEqual(@as(u64, 0), cache.resident_bytes.load(.monotonic));
    // Reclamation also resets admission history; a fresh scan stays unallocated.
    cache.put(&digest, 42, located);
    try std.testing.expectEqual(@as(u64, 0), cache.resident_bytes.load(.monotonic));
}

test "vector block store staged WAL checkpoint preserves concurrent updates tombstones and old leases" {
    const alloc = std.testing.allocator;
    for ([_]bool{ false, true }) |sealed| {
        var memory = lsm_backend.MemoryStorage.init(alloc);
        defer memory.deinit();
        var store = try Store.open(alloc, memory.storage(), "/staged-wal-suffix");
        defer store.deinit();
        try store.publishEmptyBase(1, 0, .{ .shard_count = 1, .encoding = .float32 });
        try store.appendBatch(1, &.{
            .{ .kind = .upsert, .key = "a", .source_sequence = 1, .revision = 1, .vector = &.{1} },
            .{ .kind = .upsert, .key = "b", .source_sequence = 1, .revision = 1, .vector = &.{2} },
            .{ .kind = .upsert, .key = "stable", .source_sequence = 1, .revision = 1, .vector = &.{5} },
        }, 1, .{});
        if (sealed) try std.testing.expect(try store.sealWal());
        var old = try Store.openWithBlocks(alloc, memory.storage(), "/staged-wal-suffix");
        defer old.deinit();
        var staged = (try old.stageWalToDeltaWithPolicy(true, false)).?;
        defer staged.deinit();
        try store.appendBatch(2, &.{
            .{ .kind = .upsert, .key = "a", .source_sequence = 2, .revision = 2, .vector = &.{3} },
            .{ .kind = .tombstone, .key = "b", .source_sequence = 2, .revision = 2 },
        }, 2, .{});
        var raced = try store.prepareStagedWalCheckpoint(&staged);
        defer raced.deinit();
        try store.appendBatch(3, &.{.{ .kind = .upsert, .key = "c", .source_sequence = 3, .revision = 1, .vector = &.{4} }}, 3, .{});
        try std.testing.expectError(error.InvalidVectorBlockPublicationBoundary, store.commitPrepared(&raced));
        var prepared = try store.prepareStagedWalCheckpoint(&staged);
        defer prepared.deinit();
        try store.commitPrepared(&prepared);
        staged.build.disarmCleanup();
        prepared.reclaimObsolete();
        try std.testing.expectEqualSlices(f32, &.{1}, (try old.get("a", 1, 1)).vector.vectorView().?);
        try std.testing.expectEqualSlices(f32, &.{2}, (try old.get("b", 1, 1)).vector.vectorView().?);
        for (0..2) |_| {
            var reopened = try Store.openWithBlocks(alloc, memory.storage(), "/staged-wal-suffix");
            defer reopened.deinit();
            for ([_][]const u8{ "a", "b", "c", "absent" }) |key|
                try std.testing.expect(try reopened.locateUnchanged(key, vector_block.keyHash(key), 1, 3) == null);
            const hash = vector_block.keyHash("stable");
            try std.testing.expect(try reopened.locateUnchanged("stable", hash, 1, 4) == null);
            try std.testing.expect(try reopened.locateUnchanged("stable", hash, 0, 3) == null);
            const stable = (try reopened.locateUnchanged("stable", hash, 1, 3)).?;
            try std.testing.expectEqualSlices(f32, &.{5}, (try reopened.viewExact(stable)).vectorView().?);
            try std.testing.expectEqualSlices(f32, &.{3}, (try reopened.get("a", 3, 2)).vector.vectorView().?);
            try std.testing.expect((try reopened.get("b", 3, 2)) == .tombstone);
            try std.testing.expectEqualSlices(f32, &.{4}, (try reopened.get("c", 3, 1)).vector.vectorView().?);
        }
    }
}

fn warmVectorWritePolicy(policy: []const u8) bool {
    if (comptime !builtin.link_libc) return false;
    const value = std.c.getenv("ANTFLY_EXPERIMENT_VECTOR_WRITE_CACHE") orelse return false;
    return std.mem.eql(u8, std.mem.span(value), policy);
}

test "vector block tiered checkpoints preserve descriptor progress before joining file sync" {
    if (builtin.os.tag != .linux and builtin.os.tag != .macos) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    const name = try std.fs.path.join(a, &.{ path, "unpublished" });
    defer a.free(name);

    var pool = lsm_backend.storage_io.NativeStoragePool.initWithCapacityForTest(a, 2);
    defer pool.deinit();
    var native = try lsm_backend.NativeStorage.initWithPool(a, .threaded, &pool);
    defer native.deinit();
    for ([_]bool{ true, false }) |abandon| {
        var sink = try native.storage().beginAtomicWrite(a, name);
        var owned = true;
        defer if (owned) sink.abort();
        try sink.appendSlice("durable payload");
        try sink.startFileSync();
        // A builder can need a descriptor before it drains its pending wave.
        // Completion must release the permit even if nobody has joined yet.
        for (0..5000) |_| {
            if (pool.snapshotStats().fd_admitted_descriptors == 0) break;
            try io.sleep(.fromMilliseconds(1), .awake);
        }
        try std.testing.expectEqual(@as(usize, 0), pool.snapshotStats().fd_admitted_descriptors);
        try std.testing.expectError(error.FileNotFound, native.storage().fileSize(name));
        if (abandon) continue;
        owned = false;
        try std.testing.expect(try sink.finishBeforeParentSync());
        try native.storage().syncParentAbsolute(name);
        const file = try tmp.dir.openFile(io, "unpublished", .{});
        defer file.close(io);
        var buf: [15]u8 = undefined;
        try std.testing.expectEqual(buf.len, try file.readPositionalAll(io, &buf, 0));
        try std.testing.expectEqualStrings("durable payload", &buf);
    }
}

test "vector block tiered checkpoints preserve WAL authority on shared directory sync failure" {
    const a = std.testing.allocator;
    const Probe = struct {
        const Sink = lsm_backend.storage_io.AtomicWriteSink;
        var vtable: Sink.VTable = undefined;
        var sealed: usize = 0;
        var barriers: usize = 0;
        var fail_parent: bool = true;
        var fail_file: ?usize = null;
        var started: usize = 0;
        var aborted: usize = 0;
        var base_abort: *const fn (*anyopaque) void = undefined;

        fn start(_: *anyopaque) void {
            started += 1;
        }
        fn abortPending(ptr: *anyopaque) void {
            aborted += 1;
            base_abort(ptr);
        }
        fn begin(ptr: *anyopaque, alloc: Allocator, path: []const u8) !Sink {
            const memory: *lsm_backend.MemoryStorage = @ptrCast(@alignCast(ptr));
            var sink = try memory.storage().beginAtomicWrite(alloc, path);
            if (std.mem.endsWith(u8, path, ".afvb")) {
                vtable = sink.vtable.*;
                base_abort = vtable.abort;
                vtable.abort = abortPending;
                vtable.start_file_sync = start;
                vtable.finish_before_parent_sync = finish;
                sink.vtable = &vtable;
            }
            return sink;
        }
        fn finish(ptr: *anyopaque) !void {
            const index = sealed;
            sealed += 1;
            if (fail_file == index) {
                base_abort(ptr);
                return error.InjectedFileSyncFailure;
            }
            try vtable.finish(ptr);
        }
        fn syncParent(ptr: *anyopaque, path: []const u8) !void {
            if (std.mem.endsWith(u8, path, ".afvb")) {
                barriers += 1;
                try std.testing.expectEqual(@as(usize, 2), sealed);
                if (fail_parent) return error.InjectedDirectorySyncFailure;
            }
            const memory: *lsm_backend.MemoryStorage = @ptrCast(@alignCast(ptr));
            try memory.storage().syncParentAbsolute(path);
        }
    };
    var memory = lsm_backend.MemoryStorage.init(a);
    defer memory.deinit();
    const root = "/group-directory-sync";
    const first = "a";
    const second = for ([_][]const u8{ "b", "c", "d", "e", "f" }) |key| {
        if ((vector_block.keyHash(first) ^ vector_block.keyHash(key)) & 1 != 0) break key;
    } else return error.TestUnexpectedResult;
    {
        var writer = try Store.open(a, memory.storage(), root);
        defer writer.deinit();
        try writer.publishEmptyBase(1, 0, .{ .shard_count = 2, .encoding = .float32 });
        try writer.appendBatch(1, &.{
            .{ .kind = .upsert, .key = first, .source_sequence = 1, .revision = 1, .vector = &.{1} },
            .{ .kind = .upsert, .key = second, .source_sequence = 1, .revision = 1, .vector = &.{2} },
        }, 1, .{});
    }
    for ([_]?usize{ 0, 1, null, null }, [_]bool{ false, false, true, false }) |fail_file, fail_parent| {
        var storage = memory.storage();
        var vtable = storage.vtable.*;
        vtable.begin_atomic_write = Probe.begin;
        vtable.sync_parent_absolute = Probe.syncParent;
        storage.vtable = &vtable;
        var opened = try Store.openWithBlocks(a, storage, root);
        defer opened.deinit();
        try std.testing.expectEqual(@as(u64, 1), opened.store.manifest.?.latest_generation);
        Probe.fail_file = fail_file;
        Probe.fail_parent = fail_parent;
        Probe.started = 0;
        Probe.aborted = 0;
        Probe.sealed = 0;
        Probe.barriers = 0;
        if (fail_file) |index| {
            try std.testing.expectError(error.InjectedFileSyncFailure, opened.checkpointWalToDelta(true));
            try std.testing.expectEqual(1 - index, Probe.aborted);
            try std.testing.expectEqual(@as(usize, 0), Probe.barriers);
        } else if (fail_parent) {
            try std.testing.expectError(error.InjectedDirectorySyncFailure, opened.checkpointWalToDelta(true));
        } else try std.testing.expect(try opened.checkpointWalToDelta(true));
        try std.testing.expectEqual(@as(usize, 2), Probe.started);
        if (fail_file == null) try std.testing.expectEqual(@as(usize, 1), Probe.barriers);
        if (fail_parent or fail_file != null) {
            var recovered = try Store.openWithBlocks(a, memory.storage(), root);
            defer recovered.deinit();
            try std.testing.expectEqual(@as(u64, 1), recovered.store.manifest.?.latest_generation);
            try std.testing.expectEqualSlices(f32, &.{1}, (try recovered.get(first, 1, 1)).vector.vectorView().?);
            try std.testing.expectEqualSlices(f32, &.{2}, (try recovered.get(second, 1, 1)).vector.vectorView().?);
            for (0..2) |shard| {
                const path = try recovered.store.blockPathAlloc(2, @intCast(shard));
                defer a.free(path);
                try std.testing.expectError(error.FileNotFound, memory.storage().fileSize(path));
            }
        }
    }
    var reopened = try Store.openWithBlocks(a, memory.storage(), root);
    defer reopened.deinit();
    try std.testing.expectEqual(@as(u64, 2), reopened.store.manifest.?.latest_generation);
    try std.testing.expectEqualSlices(f32, &.{1}, (try reopened.get(first, 1, 1)).vector.vectorView().?);
    try std.testing.expectEqualSlices(f32, &.{2}, (try reopened.get(second, 1, 1)).vector.vectorView().?);
}

test "vector block tiered checkpoints preserve updates tombstones suffix and repeated reopen" {
    const a = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(a);
    defer memory.deinit();
    const root = "/tiered-checkpoints";
    var initial = try Store.open(a, memory.storage(), root);
    defer initial.deinit();
    var writer = try vector_block.Writer.init(a, 1, 0, 1, 0);
    defer writer.deinit();
    try writer.appendVector("base", 0, 1, &.{0});
    const bytes = try writer.build();
    defer a.free(bytes);
    try initial.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = bytes }}, true);
    var opened = try Store.openWithBlocks(a, memory.storage(), root);
    defer opened.deinit();
    var old = try opened.clone(a);
    defer old.deinit();
    var merges: usize = 0;
    for (1..41) |round| {
        const sequence: u64 = @intCast(round * 2);
        const value = [_]f32{@floatFromInt(round)};
        try opened.store.appendBatch(try opened.store.nextBatchId(), &.{
            .{ .kind = .upsert, .key = "latest", .source_sequence = sequence, .revision = 1, .vector = &value },
            .{ .kind = if (round % 2 == 0) .tombstone else .upsert, .key = "toggle", .source_sequence = sequence, .revision = 1, .vector = if (round % 2 == 0) &.{} else &value },
        }, sequence, .{});
        var next = try Store.openWithBlocks(a, memory.storage(), root);
        opened.deinit();
        opened = next;
        var checkpoint = (try opened.stageWalToDeltaWithTiers(true, false, true)).?;
        defer checkpoint.deinit();
        if (checkpoint.selected != null) merges += 1;
        // The concurrent suffix is newer than the sealed checkpoint cut.
        try opened.store.appendBatch(try opened.store.nextBatchId(), &.{.{ .kind = .upsert, .key = "suffix", .source_sequence = sequence + 1, .revision = 1, .vector = &value }}, sequence + 1, .{});
        var prepared = try opened.store.prepareStagedWalCheckpoint(&checkpoint);
        defer prepared.deinit();
        try opened.store.commitPrepared(&prepared);
        checkpoint.build.disarmCleanup();
        prepared.reclaimObsolete();
        next = try Store.openWithBlocks(a, memory.storage(), root);
        opened.deinit();
        opened = next;
        try std.testing.expectEqualSlices(f32, &value, (try opened.get("latest", sequence + 1, 1)).vector.vectorView().?);
        try std.testing.expectEqualSlices(f32, &value, (try opened.get("suffix", sequence + 1, 1)).vector.vectorView().?);
        const toggle = try opened.get("toggle", sequence + 1, 1);
        if (round % 2 == 0) try std.testing.expect(toggle != .vector) else try std.testing.expectEqualSlices(f32, &value, toggle.vector.vectorView().?);
        try std.testing.expectEqualSlices(f32, &.{0}, (try old.get("base", 0, 1)).vector.vectorView().?);
    }
    try std.testing.expect(merges > 3);
}

test "vector block streaming delta merge skips superseded corruption and preserves exact encoded winners" {
    const a = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(a);
    defer memory.deinit();
    const root = "/streaming-delta-winners";
    var store = try Store.open(a, memory.storage(), root);
    defer store.deinit();
    for (1..11) |generation| {
        var writer = try vector_block.Writer.initWithEncoding(a, generation, 0, 1, 0, .float16);
        defer writer.deinit();
        const value = [_]f32{ @floatFromInt(generation), 1.1234567, -250_000.125 };
        var names = [_][]const u8{ "shared", "encoded", "deleted" };
        std.mem.sort([]const u8, &names, {}, struct {
            fn less(_: void, lhs: []const u8, rhs: []const u8) bool {
                return vector_block.keyHash(lhs) < vector_block.keyHash(rhs);
            }
        }.less);
        for (names) |name| {
            if (std.mem.eql(u8, name, "shared")) try writer.appendVector(name, 0, generation, &value);
            if (std.mem.eql(u8, name, "deleted")) {
                if (generation == 1) try writer.appendVector(name, 0, 1, &.{7});
                if (generation == 10) try writer.appendTombstone(name, 0, 2);
            }
            if (std.mem.eql(u8, name, "encoded") and generation == 2) try writer.appendVector(name, 0, 2, &value);
        }
        const bytes = try writer.build();
        defer a.free(bytes);
        try store.publishGeneration(generation, 0, &.{.{ .shard_id = 0, .bytes = bytes }}, generation == 1);
    }
    const padding = @as([256]f32, @splat(0.25));
    try store.appendBatch(try store.nextBatchId(), &.{
        .{ .kind = .upsert, .key = "wal", .source_sequence = 11, .revision = 1, .vector = &.{3.125} },
        .{ .kind = .upsert, .key = "padding", .source_sequence = 11, .revision = 1, .vector = &padding },
    }, 11, .{});
    var old = try Store.openWithBlocks(a, memory.storage(), root);
    defer old.deinit();
    var input_budget = old.store.wal_committed_bytes;
    for (old.blocks[old.blocks.len - 3 ..]) |block| input_budget += block.len();
    const selected = (try old.selectCheckpointTierSuffix(input_budget)).?;
    defer a.free(selected);
    try std.testing.expectEqual(@as(usize, 3), selected.len);
    for (selected) |segment| try std.testing.expect(segment.generation >= 8);
    try std.testing.expect((try old.selectCheckpointTierSuffix(input_budget - 1)) == null);
    const expected = (try old.get("encoded", 11, 2)).vector;
    // This obsolete payload must never be loaded by the merge cursor.
    const obsolete = (try old.readers[1].get("shared", 11, null)).vector;
    const obsolete_bytes = @constCast(obsolete.bytes);
    obsolete_bytes[0] ^= 1;
    defer obsolete_bytes[0] ^= 1;
    // A corrupt winner still fails before a replacement can be published.
    const winner_bytes = @constCast(expected.bytes);
    winner_bytes[0] ^= 1;
    try std.testing.expectError(error.VectorBlockPayloadChecksumMismatch, old.stageWalToDeltaWithTiers(true, false, false));
    winner_bytes[0] ^= 1;
    var checkpoint = (try old.stageWalToDeltaWithTiers(true, false, false)).?;
    defer checkpoint.deinit();
    try std.testing.expect(checkpoint.compact_existing);
    var prepared = try store.prepareStagedWalCheckpoint(&checkpoint);
    defer prepared.deinit();
    try store.commitPrepared(&prepared);
    checkpoint.build.disarmCleanup();
    prepared.reclaimObsolete();
    var reopened = try Store.openWithBlocks(a, memory.storage(), root);
    defer reopened.deinit();
    const actual = (try reopened.get("encoded", 11, 2)).vector;
    try std.testing.expectEqualSlices(u8, expected.bytes, actual.bytes);
    try std.testing.expectEqual(expected.scale, actual.scale);
    try std.testing.expectEqual(expected.quantization_error_norm, actual.quantization_error_norm);
    try std.testing.expectEqual(expected.decoded_norm_lower_bound, actual.decoded_norm_lower_bound);
    try std.testing.expectEqualSlices(u8, expected.exact_residual.?, actual.exact_residual.?);
    try std.testing.expect((try reopened.get("deleted", 11, null)) == .tombstone);
    var exact: [3]f32 = undefined;
    try std.testing.expectEqualSlices(f32, &.{ 10, 1.1234567, -250_000.125 }, try (try reopened.get("shared", 11, 10)).vector.decodeExactInto(&exact));
    try std.testing.expectEqualSlices(f32, &.{3.125}, try (try reopened.get("wal", 11, 1)).vector.decodeExactInto(exact[0..1]));
}

test "vector block merge read windows bind reused offsets to retained inode identity" {
    const a = std.testing.allocator;
    const first_bytes = try a.alloc(u8, 8192);
    @memset(first_bytes, 17);
    var first = try RetainedBlock.init(a, .{ .heap = first_bytes });
    defer first.deinit(a);
    const next_bytes = try a.alloc(u8, 8192);
    @memset(next_bytes, 93);
    var next = try RetainedBlock.init(a, .{ .heap = next_bytes });
    defer next.deinit(a);
    var window: CompactionMerge.ReadWindow = .{};
    defer a.free(window.bytes);
    try std.testing.expectEqual(@as(u8, 17), (try window.read(a, first, 15, 5000, 4096))[0]);
    try std.testing.expectEqual(@as(u8, 93), (try window.read(a, next, 15, 5000, 4096))[0]);
    try std.testing.expectEqual(@as(u8, 17), (try window.read(a, first, 4090, 100, 4096))[99]);
    try std.testing.expectError(error.EndOfStream, window.read(a, first, 8190, 4, 4096));
}

test "storage.vector_block_store adaptive reads detect cold pages without evicting a serving generation" {
    var bytes: [64]u8 align(std.heap.page_size_min) = @splat(7);
    var shared: RetainedBlock.Shared = .{ .alloc = std.testing.allocator, .identity = 1, .payload = .{ .mapped = .{ .bytes = &bytes } } };
    const serving: RetainedBlock = .{ .shared = &shared };
    var checkpoint = serving.retain();
    // Cloned checkpoint and foreground generation refer to the same mapping.
    try std.testing.expect(checkpoint.exclusiveMappedPages() == null);
    checkpoint.deinit(std.testing.allocator);
    try std.testing.expectEqualSlices(u8, &bytes, serving.exclusiveMappedPages().?);
}

test "storage.vector_block_store adaptive reads detect cold pages and honor cancellation between windows" {
    const Probe = struct {
        calls: usize = 0,
        fn stop(ptr: *const anyopaque) bool {
            const probe: *const @This() = @ptrCast(@alignCast(ptr));
            return probe.calls >= 2;
        }
        fn read(probe: *@This(), _: *u8) !void {
            probe.calls += 1;
        }
        fn now(_: *@This()) u64 {
            return 0;
        }
    };
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.storage_io.enabled = true;
    const Budget = resource_manager_mod.StorageIo;
    const saved = Budget.request;
    defer Budget.request = saved;
    var probe = Probe{};
    Budget.request = .{ .cancel = .{ .ptr = &probe, .is_cancelled = Probe.stop } };
    var requests: [64]u8 = undefined;
    try std.testing.expectError(error.Canceled, adaptiveReadPrefix(&probe, requests[0..], Probe.read, Probe.now, null, &manager, std.testing.io));
    try std.testing.expectEqual(2, probe.calls);
    try std.testing.expectEqual(0, manager.storage_io.lanes[@backingInt(Budget.Class.interactive)].active);
}

test "storage.vector_block_store adaptive reads detect cold pages after a warm prefix" {
    const Clock = struct {
        ns: u64 = 0,

        fn now(self: *@This()) u64 {
            return self.ns;
        }

        fn read(self: *@This(), cost: *u64) !void {
            self.ns += cost.*;
            cost.* = 0;
        }
    };
    var clock: Clock = .{};
    var costs: [128]u64 = @splat(100);
    costs[2] = std.time.ns_per_ms;
    var stats: ReadDispatchStats = .{};
    const prefix = try adaptiveReadPrefix(&clock, costs[0..], Clock.read, Clock.now, &stats, null, null);
    try std.testing.expectEqual(@as(usize, 18), prefix);
    for (costs[0..prefix]) |cost| try std.testing.expectEqual(@as(u64, 0), cost);
    for (costs[prefix..]) |cost| try std.testing.expectEqual(@as(u64, 100), cost);
    try std.testing.expectEqual(clock.ns, stats.caller_ns);
    try std.testing.expectEqual(costs.len - prefix, try adaptiveReadPrefix(&clock, costs[prefix..], Clock.read, Clock.now, null, null, null));
}

test "storage.vector_block_store adaptive read cost and available work gate helpers" {
    try std.testing.expectEqual(@as(usize, 1), adaptiveReadWorkers(200, 1000));
    try std.testing.expectEqual(@as(usize, 1), adaptiveReadWorkers(1, 100000));
    try std.testing.expectEqual(@as(usize, 1), adaptiveReadWorkers(2, 8000));
    try std.testing.expectEqual(@as(usize, 8), adaptiveReadWorkers(30, 50000));
}

test "vector block scopes separate dimensions through rebuild and compaction" {
    const alloc = std.testing.allocator;
    var backend = @import("mem_backend.zig").Backend.init(alloc, .{});
    defer backend.close();
    var primary = try @import("docstore.zig").DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer primary.close();
    const old_key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "old", "shared");
    defer alloc.free(old_key);
    const new_key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "new", "shared");
    defer alloc.free(new_key);
    const old_payload = try artifact_codec.encodeDenseEmbeddingAlloc(alloc, null, &.{ 1, 0, 0 });
    defer alloc.free(old_payload);
    const new_payload = try artifact_codec.encodeDenseEmbeddingAlloc(alloc, null, &.{ 0, 1, 0, 0 });
    defer alloc.free(new_payload);
    const old_scope: ArtifactScope = .{ .name_hash = internal_keys.embeddingArtifactScopeHashForName("shared"), .dimensions = 3 };
    const new_scope: ArtifactScope = .{ .name_hash = old_scope.name_hash, .dimensions = 4 };
    var scopes = [_]ArtifactScope{ old_scope, new_scope };
    std.mem.sortUnstable(ArtifactScope, &scopes, {}, ArtifactScope.lessThan);
    for ([_]Encoding{ .float16, .float32, .artifact_reference }) |encoding| {
        if (encoding == .artifact_reference) {
            const old_ref = try @import("artifact_payload.zig").Reference.forArtifact(old_key, old_payload);
            const new_ref = try @import("artifact_payload.zig").Reference.forArtifact(new_key, new_payload);
            try primary.put(old_key, &old_ref.encode());
            try primary.put(new_key, &new_ref.encode());
        } else {
            try primary.put(old_key, old_payload);
            try primary.put(new_key, new_payload);
        }
        var memory = lsm_backend.MemoryStorage.init(alloc);
        defer memory.deinit();
        var writer = try Store.open(alloc, memory.storage(), "/dimension-scopes");
        defer writer.deinit();
        const stats = try writer.buildBaseFromArtifacts(&primary, 1, 1, .{ .shard_count = 2, .encoding = encoding, .artifact_scopes = &.{new_scope} });
        try std.testing.expectEqual(@as(u64, 1), stats.vectors);
        {
            var opened = try Store.openWithBlocks(alloc, memory.storage(), "/dimension-scopes");
            defer opened.deinit();
            try std.testing.expectEqual(@as(u64, 1), opened.baseOnlyCoverage(new_scope.coverageHash()).?.vector_count);
            try std.testing.expect((try opened.get(old_key, 1, null)) == .missing);
        }
        // Distinct indexes can consume both vector spaces from the same family.
        const both = try writer.buildBaseFromArtifacts(&primary, 2, 2, .{ .shard_count = 2, .encoding = encoding, .artifact_scopes = &scopes });
        try std.testing.expectEqual(@as(u64, 2), both.vectors);
        for ([_]u32{ 2, 4 }, 0..) |shards, round| {
            const sequence: u64 = 3 + round;
            if (encoding == .artifact_reference) {
                const payload = if (round == 0) new_payload else old_payload;
                const reference = try @import("artifact_payload.zig").Reference.forArtifact(old_key, payload);
                try writer.appendBatch(try writer.nextBatchId(), &.{.{ .kind = .upsert, .key = old_key, .source_sequence = sequence, .revision = sequence, .reference = .{ .dims = reference.dims, .digest = reference.digest } }}, sequence, .{});
            } else try writer.appendBatch(try writer.nextBatchId(), &.{.{ .kind = .upsert, .key = old_key, .source_sequence = sequence, .revision = sequence, .vector = if (round == 0) &.{ 0, 1, 0, 0 } else &.{ 1, 0, 0 } }}, sequence, .{});
            {
                var opened = try Store.openWithBlocks(alloc, memory.storage(), "/dimension-scopes");
                defer opened.deinit();
                try std.testing.expect(try opened.compactDeltasToBaseWithShardCount(shards, 64));
            }
            // Reopen the writer after compaction publishes a new CURRENT.
            writer.deinit();
            writer = try Store.open(alloc, memory.storage(), "/dimension-scopes");
            var compacted = try Store.openWithBlocks(alloc, memory.storage(), "/dimension-scopes");
            defer compacted.deinit();
            try std.testing.expectEqual(@as(u64, if (round == 0) 0 else 1), compacted.baseOnlyCoverage(old_scope.coverageHash()).?.vector_count);
            try std.testing.expectEqual(@as(u64, if (round == 0) 2 else 1), compacted.baseOnlyCoverage(new_scope.coverageHash()).?.vector_count);
        }
    }
}

// Keep this test runnable as an isolated child at RLIMIT_NOFILE=256/1024.
fn descriptorCountForTest() !?usize {
    if (comptime builtin.os.tag != .linux) return null;
    var dir = try std.Io.Dir.openDirAbsolute(std.testing.io, "/proc/self/fd", .{ .iterate = true });
    defer dir.close(std.testing.io);
    var iterator = dir.iterate();
    var count: usize = 0;
    while (try iterator.next(std.testing.io)) |_| count += 1;
    return count;
}

test "vector block mapped descriptors stay bounded through publication reopen and active generations" {
    if (builtin.os.tag != .linux and builtin.os.tag != .macos) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    const baseline = try descriptorCountForTest();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    var native_active = true;
    defer if (native_active) native.deinit();
    {
        var store = try Store.open(a, native.storage(), root);
        defer store.deinit();
        const shard_count = 1024;
        const blocks = try a.alloc(ShardBlock, shard_count);
        defer a.free(blocks);
        var built: usize = 0;
        defer for (blocks[0..built]) |block| a.free(block.bytes);
        const vector: [768]f32 = @splat(0.25);
        for (blocks, 0..) |*block, i| {
            var key_buf: [80]u8 = undefined;
            var nonce: u64 = 0;
            const key = while (true) : (nonce += 1) {
                const candidate = try std.fmt.bufPrint(&key_buf, "vector-{d}-{d}", .{ i, nonce });
                if (try vector_block.shardForKey(candidate, shard_count) == i) break candidate;
            };
            var writer = try vector_block.Writer.init(a, 1, @intCast(i), shard_count, 0);
            defer writer.deinit();
            try writer.appendVector(key, 0, 1, &vector);
            block.* = .{ .shard_id = @intCast(i), .bytes = try writer.build() };
            built += 1;
        }
        try store.publishGeneration(1, 0, blocks, true);
        var first = try Store.openWithBlocks(a, native.storage(), root);
        defer first.deinit();
        var reopened = try Store.openWithBlocks(a, native.storage(), root);
        defer reopened.deinit();
        try std.testing.expectEqual(@as(usize, shard_count), first.blocks.len);
        try std.testing.expectEqual(@as(usize, shard_count), reopened.blocks.len);
        const Query = struct {
            block: RetainedBlock,
            expected: []const u8,
            stop: std.atomic.Value(bool) = .init(false),
            reads: std.atomic.Value(usize) = .init(0),
            started: std.Io.Event = .unset,
            failure: ?anyerror = null,
            fn run(query_io: std.Io, self: *@This()) void {
                defer self.started.set(query_io);
                while (!self.stop.load(.acquire)) {
                    var bytes: [64]u8 = undefined;
                    self.block.readAllAt(&bytes, 0) catch |err| {
                        self.failure = err;
                        return;
                    };
                    if (!std.mem.eql(u8, self.expected, &bytes)) {
                        self.failure = error.VectorBlockDescriptorMismatch;
                        return;
                    }
                    _ = self.reads.fetchAdd(1, .monotonic);
                    self.started.set(query_io);
                    query_io.sleep(.fromMilliseconds(1), .awake) catch return;
                }
            }
        };
        var query = Query{ .block = first.blocks[0].retain(), .expected = blocks[0].bytes[0..64] };
        defer query.block.deinit(a);
        var query_runtime = std.Io.Threaded.init(a, .{ .concurrent_limit = .limited(2) });
        defer query_runtime.deinit();
        const query_io = query_runtime.io();
        var task = try query_io.concurrent(Query.run, .{ query_io, &query });
        var task_active = true;
        defer if (task_active) {
            query.stop.store(true, .release);
            task.await(query_io);
        };
        query.started.waitUncancelable(query_io);
        const stats = native.snapshotStats();
        try std.testing.expect(stats.fd_cache_entries > 0);
        try std.testing.expect(stats.fd_admitted_descriptors <= stats.fd_admission_capacity);
        if (try descriptorCountForTest()) |count| {
            try std.testing.expect(count <= baseline.? + stats.fd_admission_capacity + 8);
            std.debug.print("vector FD qualification blocks={d} mappings={d} process_fds={d} storage_fds={d} capacity={d}\n", .{ shard_count, first.blocks.len + reopened.blocks.len, count, stats.fd_admitted_descriptors, stats.fd_admission_capacity });
        }
        // Publish a replacement while both old query generations remain live.
        var replacement_writer = try vector_block.Writer.init(a, 2, 0, 1, 0);
        defer replacement_writer.deinit();
        try replacement_writer.appendVector("new-vector", 0, 2, &vector);
        const replacement = try replacement_writer.build();
        defer a.free(replacement);
        try store.publishGeneration(2, 0, &.{.{ .shard_id = 0, .bytes = replacement }}, true);
        var latest = try Store.openWithBlocks(a, native.storage(), root);
        defer latest.deinit();
        try std.testing.expectEqual(@as(u64, 2), latest.readers[0].generation);
        const old_path = try store.blockPathAlloc(1, 0);
        defer a.free(old_path);
        native.storage().deleteFileAbsolute(old_path) catch |err| switch (err) {
            error.FileNotFound => {}, // Publication may already retire the name.
            else => return err,
        };
        var read_buf: [64]u8 = undefined;
        try first.blocks[0].readAllAt(&read_buf, 0);
        try std.testing.expectEqualSlices(u8, blocks[0].bytes[0..64], &read_buf);
        // A different inode at the same name must never supply old-query bytes.
        try native.storage().writeFileAbsolute(old_path, replacement);
        try reopened.blocks[0].readAllAt(&read_buf, 0);
        try std.testing.expectEqualSlices(u8, blocks[0].bytes[0..64], &read_buf);
        const completed_before = query.reads.load(.acquire);
        var attempts: usize = 0;
        while (query.reads.load(.acquire) <= completed_before and attempts < 5000) : (attempts += 1)
            try query_io.sleep(.fromMilliseconds(1), .awake);
        try std.testing.expect(query.reads.load(.acquire) > completed_before);
        query.stop.store(true, .release);
        task.await(query_io);
        task_active = false;
        if (query.failure) |err| return err;
        try std.testing.expect(query.reads.load(.acquire) > 0);
    }
    native.deinit();
    native_active = false;
    if (try descriptorCountForTest()) |count| try std.testing.expect(count <= baseline.? + 2);
    // A fresh runtime must recover the replacement generation after shutdown.
    var recovered_native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer recovered_native.deinit();
    var recovered = try Store.openWithBlocks(a, recovered_native.storage(), root);
    defer recovered.deinit();
    try std.testing.expectEqual(@as(u64, 2), recovered.readers[0].generation);
}

test "vector block mapped descriptors preserve reads under combined pool pressure and owner shutdown" {
    if (builtin.os.tag != .linux and builtin.os.tag != .macos) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const path = try std.fs.path.join(a, &.{ root, "immutable" });
    defer a.free(path);
    const storage_io = @import("lsm_backend/storage_io.zig");
    var pool = storage_io.NativeStoragePool.initWithCapacityForTest(a, 2);
    defer pool.deinit();
    var native = try lsm_backend.NativeStorage.initWithPool(a, .threaded, &pool);
    var native_active = true;
    defer if (native_active) native.deinit();
    try native.storage().writeFileAbsolute(path, "pinned inode bytes");
    var mapped = try native.storage().mapImmutableArtifact(a, path);
    var mapped_active = true;
    defer if (mapped_active) mapped.deinit();
    var buffer: [6]u8 = undefined;
    try std.testing.expect(try mapped.try_read_into.?(mapped.context.?, 0, &buffer));
    try std.testing.expectEqualStrings("pinned", &buffer);
    // Evict the mapping's idle descriptor and occupy every transient permit.
    // Positional reads must fall back rather than waiting on these permits.
    var permits = try native.acquireFdPermits(2);
    try std.testing.expectEqual(@as(usize, 2), pool.snapshotStats().fd_admitted_descriptors);
    try std.testing.expect(!(try mapped.try_read_into.?(mapped.context.?, 0, &buffer)));
    try mapped.readAllAt(&buffer, 0);
    try std.testing.expectEqualStrings("pinned", &buffer);
    permits.release();
    try mapped.readAllAt(&buffer, 0);
    try std.testing.expectEqualStrings("pinned", &buffer);
    native.deinit();
    native_active = false;
    try mapped.readAllAt(&buffer, 0);
    try std.testing.expectEqualStrings("pinned", &buffer);
    try std.testing.expectError(error.EndOfStream, mapped.readAllAt(&buffer, mapped.bytes.len));
    mapped.deinit();
    mapped_active = false;
    try std.testing.expectEqual(@as(usize, 0), pool.snapshotStats().fd_admitted_descriptors);
}

test "vector block mapped descriptors share process admission with foreign artifact files" {
    if (builtin.os.tag != .linux and builtin.os.tag != .macos) return error.SkipZigTest;
    const storage_io = @import("lsm_backend/storage_io.zig");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    var pool = storage_io.NativeStoragePool.init(a);
    defer pool.deinit();
    const before = pool.snapshotStats();
    var occupying = try native.acquireFdPermits(before.fd_admission_capacity - before.fd_persistent_reserve - before.fd_mapping_reserve);
    defer occupying.release();
    try std.testing.expectError(error.StorageDescriptorPressure, storage_io.ProcessNativeFdPermit.acquire(io));
    occupying.release();
    var foreign = try storage_io.ProcessNativeFdPermit.acquire(io);
    defer foreign.release();
    try std.testing.expectEqual(@as(usize, 1), pool.snapshotStats().fd_admitted_descriptors);
    foreign.release();
    try std.testing.expectEqual(@as(usize, 0), pool.snapshotStats().fd_admitted_descriptors);
}

test "vector block mapped descriptors propagate positional IO errors without mmap fallback" {
    const Fault = struct {
        fn read(_: *anyopaque, _: usize, _: []u8) !bool {
            return error.InputOutput;
        }
    };
    var bytes: [64]u8 align(std.heap.page_size_min) = @splat('m');
    var context: u8 = 0;
    const artifact = RetainedBlock.MappedPayload{ .bytes = &bytes, .context = &context, .try_read_into = Fault.read };
    var out: [4]u8 = @splat('o');
    try std.testing.expectError(error.InputOutput, artifact.readAllAt(&out, 0));
    try std.testing.expectEqualStrings("oooo", &out);
}

test "storage.vector_block_store offline recovery requires the original artifact identity" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir);
    const input = try std.fs.path.join(a, &.{ dir, "damaged.afvb" });
    defer a.free(input);
    const output = try std.fs.path.join(a, &.{ dir, "recovered.afvb" });
    defer a.free(output);
    const vector = [_]f32{ 1, 2, 3 };
    const codec = @import("db/enrichment/artifact_codec.zig");
    const envelope = try codec.encodeAuthoredDenseEmbeddingAlloc(a, &vector);
    defer a.free(envelope);
    const reference = try @import("artifact_payload.zig").Reference.forArtifact("original", envelope);
    var source = try vector_block.Writer.initWithEncoding(a, 1, 0, 1, 1, .float32);
    defer source.deinit();
    try source.appendVector(&reference.digest, 1, 1, &vector);
    const good = try source.build();
    defer a.free(good);
    const broken = try a.dupe(u8, good);
    defer a.free(broken);
    const reader = try vector_block.Reader.init(broken);
    broken[(try reader.locationAt(0)).vector.vector_offset] ^= 1;
    var memory = lsm_backend.MemoryStorage.init(a);
    defer memory.deinit();
    var store = try Store.open(a, memory.storage(), "/damaged-input");
    defer store.deinit();
    try std.testing.expectError(error.VectorBlockPayloadChecksumMismatch, store.stageBlock(1, 1, 0, broken));
    try tmp.dir.writeFile(io, .{ .sub_path = "damaged.afvb", .data = broken });
    try tmp.dir.writeFile(io, .{ .sub_path = "donor.afvb", .data = good });

    for ([_][]const u8{ "wrong", "original" }, 0..) |key, i| {
        var refs = try vector_block.Writer.initWithEncoding(a, 1, 0, 1, 1, .artifact_reference);
        defer refs.deinit();
        try refs.appendEncodedVector(key, 1, 1, vector.len, &reference.digest, 1);
        const encoded = try refs.build();
        defer a.free(encoded);
        try tmp.dir.writeFile(io, .{ .sub_path = "refs.afvb", .data = encoded });
        if (i == 0) {
            try std.testing.expectError(error.NoAuthenticatedVectorDonor, recovery.recover(a, io, input, dir, dir, output));
            try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "recovered.afvb", .{}));
        } else {
            try std.testing.expectEqual(@as(usize, 1), try recovery.recover(a, io, input, dir, dir, output));
            try std.testing.expectError(error.PathAlreadyExists, recovery.recover(a, io, input, dir, dir, output));
        }
    }
    const repaired = try tmp.dir.readFileAlloc(io, "recovered.afvb", a, .unlimited);
    defer a.free(repaired);
    try std.testing.expectEqualSlices(u8, good, repaired);
    const original = try tmp.dir.readFileAlloc(io, "damaged.afvb", a, .unlimited);
    defer a.free(original);
    try std.testing.expectEqualSlices(u8, broken, original);

    // Inspecting an intact block needs no buffer proportional to file size.
    var no_heap = std.heap.FixedBufferAllocator.init(&.{});
    try std.testing.expectError(error.BlockAlreadyHealthy, recovery.recover(no_heap.allocator(), io, output, dir, dir, input));
    try tmp.dir.writeFile(io, .{ .sub_path = "damaged.afvb", .data = "" });
    try std.testing.expectError(error.CorruptedVectorBlock, recovery.recover(a, io, input, dir, dir, output));
}

test "enrolled vector WAL idle publication binds the exact covered tail without advancing the base" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    const storage = native.storage();
    var parent = lsm_backend.WalProtection.initForDirectory(io, &@splat(31), @splat(19));
    defer parent.deinit();
    parent.index_format = .graph;
    var writer = try Store.openWriter(a, storage, root, .{ .directory = &parent });
    defer writer.deinit();
    try writer.publishEmptyBase(1, 0, .{ .shard_count = 1 });
    try writer.appendCoverage(0, 1, .{});
    try std.testing.expect(try writer.sealWal());
    const floor = writer.manifest.?.wal_committed_bytes;
    try writer.appendCoverage(1, 2, .{});
    var stale = (try writer.captureIdleWal()).?;
    defer stale.deinit();
    try stale.verify(protected_wal.frame_magic);
    try writer.appendCoverage(2, 3, .{ .sync = false });
    try std.testing.expect(!try writer.publishIdleWal(&stale));
    var reader = try Store.openReaders(a, storage, root, .{ .directory = &parent }, true, null);
    defer reader.deinit();
    try std.testing.expect(!try reader.store.needsIdleWalPublication());
    try std.testing.expect((try reader.store.captureIdleWal()) == null);
    var pending = (try writer.captureIdleWal()).?;
    defer pending.deinit();
    try std.testing.expectError(error.InvalidVectorWalExtent, writer.publishIdleWal(&pending));
    try pending.verify(protected_wal.frame_magic);
    try std.testing.expect(try writer.publishIdleWal(&pending));
    try std.testing.expectEqual(floor, reader.store.manifest.?.wal_committed_bytes);
    var fresh = try Store.openReaders(a, storage, root, .{ .directory = &parent }, true, null);
    defer fresh.deinit();
    const control = fresh.store.manifest.?;
    try std.testing.expectEqual(writer.wal_committed_bytes, control.wal_committed_bytes);
    try std.testing.expectEqual(floor, try control.sealed_wals.bytes());
    try std.testing.expectEqual(@as(u64, 0), control.covered_source_sequence);
    try std.testing.expectEqual(@as(u64, 3), fresh.store.covered_source_sequence);
    try std.testing.expect((try fresh.store.captureIdleWal()) == null);
}

test "enrolled vector WAL protects sealed and active vectors and restores an exact ciphertext prefix" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDir(io, "live", .default_dir);
    try tmp.dir.createDir(io, "cut", .default_dir);
    const root = try tmp.dir.realPathFileAlloc(io, "live", a);
    defer a.free(root);
    const cut = try tmp.dir.realPathFileAlloc(io, "cut", a);
    defer a.free(cut);
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    const storage = native.storage();
    var parent = lsm_backend.WalProtection.initForDirectory(io, &@splat(83), @splat(71));
    defer parent.deinit();
    try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, Store.openWriter(a, storage, root, .{ .directory = &parent }));
    parent.index_format = .graph;
    parent.write_suite = .aes256_gcm;
    var other = lsm_backend.WalProtection.initForDirectory(io, &@splat(82), @splat(71));
    defer other.deinit();
    other.index_format = .graph;
    // A staged empty generation and interrupted atomic write are safe to
    // ignore before the first publication.
    try tmp.dir.writeFile(io, .{ .sub_path = "live/wal-7.afvw", .data = "" });
    try tmp.dir.writeFile(io, .{ .sub_path = "live/wal-7.afvw.tmp-1", .data = "staging" });
    const marker = "private-vector-patient-unique";
    const values = try a.alloc(f32, 20_000);
    defer a.free(values);
    for (values, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i + 1)) * 0.731;
    {
        var writer = try Store.openWriter(a, storage, root, .{ .directory = &parent });
        defer writer.deinit();
        try writer.publishEmptyBase(1, 0, .{ .shard_count = 1 });
        try writer.appendBatch(0, &.{.{ .kind = .upsert, .key = marker, .source_sequence = 1, .revision = 1, .vector = values }}, 1, .{});
        const logical = writer.wal_committed_bytes;
        const path = try writer.walPathAlloc(writer.wal_generation);
        defer a.free(path);
        const wire = try writer.activeWalWireBytes(path, logical);
        try std.testing.expect(wire > logical);
        try writer.appendBatch(1, &.{.{ .kind = .upsert, .key = "later-patient", .source_sequence = 2, .revision = 1, .vector = &.{7} }}, 2, .{});
        try std.testing.expect(try storage.fileSize(path) > wire);
        try std.testing.expectEqual(wire, try writer.activeWalWireBytes(path, logical));
        const captured = try storage.readFileRangeAlloc(a, path, 0, @intCast(wire));
        defer a.free(captured);
        try std.testing.expectEqual(@as(u16, 3), std.mem.readInt(u16, captured[4..6], .little));
        try std.testing.expect(std.mem.indexOf(u8, captured, marker) == null);
        try std.testing.expect(std.mem.indexOf(u8, captured, std.mem.sliceAsBytes(values[0..8])) == null);
        var receipt = writer.manifest.?;
        receipt.wal_committed_bytes = logical;
        const current = try writer.encodeManifest(a, receipt);
        defer a.free(current);
        const cut_wal = try checkpointWalPathAlloc(a, cut, writer.wal_generation);
        defer a.free(cut_wal);
        try std.testing.expect(writer.wal_generation > 1);
        try storage.writeFileAbsolute(cut_wal, captured);
        // An interrupted restore can leave only a later WAL. Opening it as
        // fresh would let the next publication replace that exact file.
        try std.testing.expectError(error.MissingVectorBlockManifest, Store.openWriter(a, storage, cut, .{ .directory = &parent }));
        try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "cut/wal-1.afvw", .{}));
        try tmp.dir.writeFile(io, .{ .sub_path = "cut/CURRENT", .data = current });
        for (receipt.segments) |segment| {
            const from = try checkpointBlockPathAlloc(a, root, segment.generation, segment.shard_id);
            defer a.free(from);
            const to = try checkpointBlockPathAlloc(a, cut, segment.generation, segment.shard_id);
            defer a.free(to);
            try std.Io.Dir.hardLink(.cwd(), from, .cwd(), to, io, .{});
        }
        try std.testing.expect(try writer.sealWal());
        try writer.appendCoverage(2, 3, .{});
        const active = try writer.walPathAlloc(writer.wal_generation);
        defer a.free(active);
        try storage.appendFileAbsolute(a, active, "AFV", false);
    }
    try std.testing.expectError(error.AuthenticationFailed, Store.openReaders(a, storage, cut, .{ .directory = &other }, true, null));
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(a);
    {
        var snap = try Store.openReaders(a, storage, cut, .{ .directory = &parent }, true, null);
        defer snap.deinit();
        snap.attachServingMemory(&manager);
        try std.testing.expect(snap.replayBytes() >= std.mem.sliceAsBytes(values).len);
        try std.testing.expectEqual(snap.replayBytes(), manager.serving_wal.snapshot().replay);
        try std.testing.expectEqual(@as(u64, 1), snap.store.covered_source_sequence);
        try std.testing.expectEqualSlices(f32, values, (try snap.get(marker, 1, 1)).vector.vectorView().?);
    }
    try std.testing.expectEqual(@as(u64, 0), manager.serving_wal.snapshot().replay);
    {
        var live = try Store.openReaders(a, storage, root, .{ .directory = &parent }, false, null);
        defer live.deinit();
        try std.testing.expectEqual(@as(u64, 3), live.store.covered_source_sequence);
        try std.testing.expectEqual(live.store.wal_committed_bytes, live.store.manifest.?.wal_committed_bytes);
        {
            var reader = try Store.openReaders(a, storage, root, .{ .directory = &parent }, true, null);
            defer reader.deinit();
            try std.testing.expectEqual(live.store.wal_committed_bytes, reader.store.manifest.?.wal_committed_bytes);
        }
        try std.testing.expectEqualSlices(f32, &.{7}, (try live.get("later-patient", 3, 1)).vector.vectorView().?);
        const extent = live.store.manifest.?.sealed_wals.slice()[0];
        const path = try live.store.walPathAlloc(extent.generation);
        defer a.free(path);
        var file = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write });
        defer file.close(io);
        var byte: [1]u8 = undefined;
        try std.testing.expectEqual(@as(usize, 1), try file.readPositionalAll(io, &byte, 79));
        byte[0] ^= 1;
        try file.writePositionalAll(io, &byte, 79);
    }
    try std.testing.expectError(error.AuthenticationFailed, Store.openReaders(a, storage, root, .{ .directory = &parent }, true, null));
}

test "enrolled vector block reads inherit the resolved payload owner across mixed reference maps" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    var protection = lsm_backend.WalProtection.initForDirectory(io, &@splat(42), @splat(17));
    defer protection.deinit();
    protection.index_format = .graph;
    const key = "mixed-reference";
    const vector = try a.alloc(f32, 65536);
    defer a.free(vector);
    for (vector, 0..) |*v, i| v.* = @floatFromInt(i);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(vector), &digest, .{});
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(a);
    manager.dense_exact_mapped = true;
    for ([_]bool{ true, false }) |protected_source| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const root = try tmp.dir.realPathFileAlloc(io, ".", a);
        defer a.free(root);
        const map_path = try std.fs.path.join(a, &.{ root, "refs" });
        defer a.free(map_path);
        const source_path = try std.fs.path.join(a, &.{ root, "payloads" });
        defer a.free(source_path);
        const source_owner = if (protected_source) &protection else null;
        const map_owner = if (protected_source) null else &protection;
        for ([_]bool{ false, true }) |refs| {
            var store = try Store.openWriter(a, native.storage(), if (refs) map_path else source_path, .{ .directory = if (refs) map_owner else source_owner });
            defer store.deinit();
            var writer = try vector_block.Writer.initWithEncoding(a, 1, 0, 1, 1, if (refs) .artifact_reference else .float32);
            defer writer.deinit();
            if (refs) {
                try writer.appendEncodedVector(key, 1, 7, @intCast(vector.len), &digest, 1);
            } else {
                try writer.appendVector(&digest, 1, 1, vector);
            }
            const bytes = try writer.build();
            defer a.free(bytes);
            store.covered_source_sequence = 1;
            try store.publishGeneration(1, 1, &.{.{ .shard_id = 0, .bytes = bytes }}, true);
        }
        var source = try Store.openReaders(a, native.storage(), source_path, .{ .directory = source_owner }, true, null);
        defer source.deinit();
        var map = try Store.openReaders(a, native.storage(), map_path, .{ .directory = map_owner }, true, null);
        defer map.deinit();
        map.external_payloads = &source;
        map.resource_manager = &manager;
        var buffer: ExactReadBuffer = .{};
        defer buffer.deinit(a);
        const hash = vector_block.keyHash(key);
        const found = (try buffer.get(&map, a, key, hash, 1, 7)).vector;
        try std.testing.expectEqual(7, found.revision);
        try std.testing.expectEqualSlices(f32, vector, found.vectorView().?);
        try std.testing.expectEqual(protected_source, buffer.data.capacity != 0);
        const capacity = buffer.data.capacity;
        var no_heap = std.heap.FixedBufferAllocator.init(&.{});
        const repeat = try buffer.get(&map, no_heap.allocator(), key, hash, 1, 7);
        try std.testing.expectEqualSlices(f32, vector, repeat.vector.vectorView().?);
        try std.testing.expectEqual(capacity, buffer.data.capacity);
        var hint: ?[32]u8 = null;
        const located = (try map.locateMatrixWithDigest(key, hash, null, &hint)).vector;
        try std.testing.expectEqual(!protected_source, hint != null);
        try std.testing.expectEqual(!protected_source, map.exactMappedEnabled(located));
    }
}

test "enrolled immutable vector blocks authenticate compact metadata and decode only selected payload pages" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    const storage = native.storage();
    var owner = lsm_backend.WalProtection.initForDirectory(io, &@splat(69), @splat(13));
    defer owner.deinit();
    owner.index_format = .graph;
    const marker = "private-patient-immutable-dense-vector";
    const vector = try a.alloc(f32, 65536);
    defer a.free(vector);
    for (vector, 0..) |*v, i| v.* = @floatFromInt(i);
    {
        var store = try Store.openWriter(a, storage, root, .{ .directory = &owner });
        defer store.deinit();
        var block = try store.beginStreamingBlock(1, 0, 0, 1, .float32);
        defer block.deinit();
        try block.writer.page.appendVector(marker, 0, 1, vector);
        const staged = try block.finish();
        try store.publishStagedGeneration(1, 0, &.{staged}, true);
    }
    const path = try checkpointBlockPathAlloc(a, root, 1, 0);
    defer a.free(path);
    {
        const wire = try storage.readFileAlloc(a, path, 1024 * 1024);
        defer a.free(wire);
        try std.testing.expect(std.mem.indexOf(u8, wire, marker) == null);
        try std.testing.expect(std.mem.indexOf(u8, wire, std.mem.sliceAsBytes(vector[100..128])) == null);
    }
    var wrong = lsm_backend.WalProtection.initForDirectory(io, &@splat(68), @splat(13));
    defer wrong.deinit();
    const logical_size = blk: {
        var valid = try Store.openReaders(a, storage, root, .{ .directory = &owner }, true, null);
        defer valid.deinit();
        const block = valid.blocks[0].shared.payload.protected;
        try std.testing.expect(block.directory.bytes.len < 1024);
        try std.testing.expectEqual(@as(usize, 0), block.tiny.len);
        try std.testing.expectEqualStrings(marker, valid.readers[0].sourceIdentityAt(0).key);
        var buffer: ExactReadBuffer = .{};
        defer buffer.deinit(a);
        const found = (try buffer.get(&valid, a, marker, vector_block.keyHash(marker), 0, 1)).vector;
        try std.testing.expectEqualSlices(f32, vector, found.vectorView().?);
        break :blk block.pages.length;
    };
    try std.testing.expectError(error.AuthenticationFailed, protected_block.Block.open(a, storage, path, &wrong, 1, 0, logical_size));
    try std.testing.expectError(error.AuthenticationFailed, protected_block.Block.open(a, storage, path, &owner, 2, 0, logical_size));
    try std.testing.expectError(error.AuthenticationFailed, protected_block.Block.open(a, storage, path, &owner, 1, 1, logical_size));
    {
        const wire = try storage.readFileAlloc(a, path, 1024 * 1024);
        defer a.free(wire);
        wire[64 * 1024] ^= 1;
        try tmp.dir.writeFile(io, .{ .sub_path = "block-1-0.afvb", .data = wire });
    }
    var damaged = try Store.openReaders(a, storage, root, .{ .directory = &owner }, true, null);
    defer damaged.deinit();
    var buffer: ExactReadBuffer = .{};
    defer buffer.deinit(a);
    try std.testing.expectError(error.AuthenticationFailed, buffer.get(&damaged, a, marker, vector_block.keyHash(marker), 0, 1));
    try std.testing.expect(buffer.data.capacity >= std.mem.sliceAsBytes(vector).len);
    try std.testing.expectEqual(0, buffer.data.items.len);
    try std.testing.expect(std.mem.allEqual(u8, buffer.data.allocatedSlice(), 0));
}

test "enrolled vector block tiered checkpoint seals both shards before publication" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    const storage = native.storage();
    var owner = lsm_backend.WalProtection.initForDirectory(io, &@splat(61), @splat(13));
    defer owner.deinit();
    owner.index_format = .graph;

    const first = "checkpoint-private-vector-first";
    const second = for ([_][]const u8{ "checkpoint-private-vector-second", "checkpoint-private-vector-third", "checkpoint-private-vector-fourth" }) |candidate| {
        if ((vector_block.keyHash(first) ^ vector_block.keyHash(candidate)) & 1 != 0) break candidate;
    } else return error.TestUnexpectedResult;
    {
        var writer = try Store.openWriter(a, storage, root, .{ .directory = &owner });
        defer writer.deinit();
        try writer.publishEmptyBase(1, 0, .{ .shard_count = 2, .encoding = .float32 });
        try writer.appendBatch(1, &.{
            .{ .kind = .upsert, .key = first, .source_sequence = 1, .revision = 1, .vector = &.{ 3, 5 } },
            .{ .kind = .upsert, .key = second, .source_sequence = 1, .revision = 1, .vector = &.{ 7, 11 } },
        }, 1, .{});
    }
    {
        var opened = try Store.openReaders(a, storage, root, .{ .directory = &owner }, false, null);
        defer opened.deinit();
        try std.testing.expect(try opened.checkpointWalToDelta(true));
    }
    var reopened = try Store.openReaders(a, storage, root, .{ .directory = &owner }, true, null);
    defer reopened.deinit();
    const manifest = reopened.store.manifest.?;
    try std.testing.expectEqual(@as(u64, 2), manifest.latest_generation);
    var buffer: ExactReadBuffer = .{};
    defer buffer.deinit(a);
    for ([_][]const u8{ first, second }, [_][]const f32{ &.{ 3, 5 }, &.{ 7, 11 } }) |key, expected| {
        const hash = vector_block.keyHash(key);
        const shard: u32 = @intCast(hash & 1);
        const path = try checkpointBlockPathAlloc(a, root, manifest.latest_generation, shard);
        defer a.free(path);
        const wire = try storage.readFileAlloc(a, path, 1024 * 1024);
        defer a.free(wire);
        try std.testing.expect(std.mem.indexOf(u8, wire, key) == null);
        const lookup = try buffer.get(&reopened, a, key, hash, 1, 1);
        try std.testing.expectEqualSlices(f32, expected, lookup.vector.vectorView().?);
    }
}

test "vector block rebuild fence survives encrypted and ordinary cold opens" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    const storage = native.storage();
    var scope = lsm_backend.WalProtection.initForDirectory(io, &@splat(63), @splat(9));
    defer scope.deinit();
    scope.index_format = .graph;
    for ([_]?*const lsm_backend.WalProtection{ null, &scope }) |owner| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const root = try tmp.dir.realPathFileAlloc(io, ".", a);
        defer a.free(root);
        {
            var writer = try Store.openWriter(a, storage, root, .{ .directory = owner });
            defer writer.deinit();
            try writer.publishEmptyBase(1, 7, .{});
        }
        try Store.requirePrimaryRebuild(a, storage, root, owner);
        try Store.requirePrimaryRebuild(a, storage, root, owner);
        try std.testing.expectError(error.VectorBlockPrimaryRebuildRequired, Store.openReaders(a, storage, root, .{ .directory = owner }, true, null));
        try std.testing.expectError(error.VectorBlockPrimaryRebuildRequired, Store.openWriter(a, storage, root, .{ .directory = owner }));
        var repair = try Store.openRepairWriter(a, storage, root, .{ .directory = owner });
        defer repair.deinit();
        try std.testing.expect(repair.manifest.?.requires_primary_rebuild);
        try std.testing.expectEqual(@as(u64, 7), repair.covered_source_sequence);
    }
}

test "vector block same-owner refresh preserves encrypted read-only authority and scratch" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    var reader = lease: {
        const base = try tmp.dir.realPathFileAlloc(io, ".", a);
        defer a.free(base);
        const root = try std.fs.path.join(a, &.{ base, "blocks" });
        defer a.free(root);
        var owner = lsm_backend.WalProtection.initForDirectory(io, &@splat(41), @splat(17));
        defer owner.deinit();
        owner.index_format = .graph;
        const binding: Protection = .{ .directory = &owner, .protected_scratch = true };
        var writer = try Store.openWriter(a, native.storage(), root, binding);
        defer writer.deinit();
        try writer.publishEmptyBase(1, 7, .{});
        break :lease try Store.openReaders(a, native.storage(), root, binding, true, null);
    };
    defer reader.deinit();
    var refreshed = try Store.openWithBlocksReusing(a, &reader);
    defer refreshed.deinit();
    try t.expect(refreshed.store.read_only and refreshed.store.protected_scratch);
    try t.expect(refreshed.store.directoryScope() != null);
    try t.expectEqual(reader.store.readerOwner(), refreshed.store.readerOwner());
    try t.expectEqual(@as(u64, 7), refreshed.store.covered_source_sequence);

    // An unmounted reader cannot provision a replacement directory or WAL.
    try native.storage().deleteTree(reader.store.root_dir);
    try t.expectError(error.MissingVectorBlockManifest, Store.openWithBlocksReusing(a, &refreshed));
    try t.expectError(error.FileNotFound, tmp.dir.access(io, "blocks", .{}));
}

test "vector block scratch-only builds preserve disposable protection through reader reuse and repair" {
    const t = std.testing;
    const a = t.allocator;
    var memory = lsm_backend.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/virtual/vector-spools";
    const policy: Protection = .{ .protected_scratch = true };
    var writer = try Store.openRepairWriter(a, storage, root, policy);
    defer writer.deinit();
    try writer.publishEmptyBase(1, 0, .{ .shard_count = 2 });
    var reader = try Store.openReaders(a, storage, root, policy, false, null);
    defer reader.deinit();
    var refreshed = try Store.openWithBlocksReusing(a, &reader);
    defer refreshed.deinit();
    for ([_]*Store{ &writer, &refreshed.store }, 0..) |store, i| {
        try t.expect(store.directoryScope() == null);
        var spill = try BuildSpools.init(store, 2, if (i == 0) null else 17);
        defer spill.deinit();
        try t.expect(spill.scope != null);
        const marker = "vector-scratch-only-row";
        var buffer: std.ArrayList(u8) = .empty;
        defer buffer.deinit(a);
        try buffer.appendSlice(a, marker);
        try spill.flush(1, &buffer);
        try spill.sync(1);
        const wire = try storage.readFileAlloc(a, spill.paths[1], 4096);
        defer a.free(wire);
        try t.expect(std.mem.indexOf(u8, wire, marker) == null);
        const decoded = try spill.read(1);
        defer spill.free(decoded);
        try t.expectEqualStrings(marker, decoded);
        wire[wire.len - 1] ^= 1;
        try atomicReplace(a, storage, spill.paths[1], wire);
        try t.expectError(error.AuthenticationFailed, spill.read(1));
    }
}

test "enrolled immutable vector builds seal concurrent shard spools and fail on a modified spill" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    const storage = native.storage();
    var owner = lsm_backend.WalProtection.initForDirectory(io, &@splat(63), @splat(9));
    defer owner.deinit();
    owner.index_format = .graph;
    var store = try Store.openWriter(a, storage, root, .{ .directory = &owner });
    defer store.deinit();
    var first = try BuildSpools.init(&store, 2, null);
    defer first.deinit();
    var second = try BuildSpools.init(&store, 2, 17);
    defer second.deinit();
    try std.testing.expect(!std.mem.eql(u8, first.paths[0], second.paths[0]));
    const marker = "vector-build-private-row";
    var data: std.ArrayList(u8) = .empty;
    defer data.deinit(a);
    try data.appendNTimes(a, 55, 72000);
    try data.appendSlice(a, marker);
    try first.flush(0, &data);
    try data.appendSlice(a, marker);
    try first.flush(0, &data);
    try first.sync(0);
    const wire = try storage.readFileAlloc(a, first.paths[0], 1024 * 1024);
    defer a.free(wire);
    try std.testing.expect(std.mem.indexOf(u8, wire, marker) == null);
    const recovered = try first.read(0);
    defer first.free(recovered);
    try std.testing.expectEqualStrings(marker ++ marker, recovered[72000..]);
    wire[512] ^= 1;
    try atomicReplace(a, storage, first.paths[0], wire);
    try std.testing.expectError(error.AuthenticationFailed, first.read(0));
}

test "vector block streaming rejects damaged payload before replacing the committed WAL" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/stream-integrity";
    var store = try Store.open(alloc, memory.storage(), root);
    defer store.deinit();
    var base_writer = try vector_block.Writer.init(alloc, 1, 0, 1, 0);
    defer base_writer.deinit();
    try base_writer.appendVector("base", 0, 1, &.{2.0});
    const base = try base_writer.build();
    defer alloc.free(base);
    try store.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = base }}, true);
    try std.testing.expectError(error.OutOfOrderVectorBlockGeneration, store.stageBlock(1, 0, 0, base));
    try std.testing.expectError(error.OutOfOrderVectorBlockGeneration, store.beginStreamingBlock(1, 0, 0, 1, .float32));
    try store.appendBatch(1, &.{.{ .kind = .upsert, .key = "a", .source_sequence = 1, .revision = 1, .vector = &.{3.0} }}, 1, .{});

    var output = try store.beginStreamingBlock(2, 1, 0, 1, .float32);
    defer output.deinit();
    try output.writer.page.appendVector("a", 1, 1, &.{3.0});
    output.writer.page.vector_data.items[0] ^= 1;
    try std.testing.expectError(error.VectorBlockPayloadChecksumMismatch, output.finish());

    var reopened = try Store.openWithBlocks(alloc, memory.storage(), root);
    defer reopened.deinit();
    try std.testing.expectEqual(@as(u64, 1), reopened.store.manifest.?.latest_generation);
    var scratch: [1]f32 = undefined;
    try std.testing.expectEqualSlices(f32, &.{3.0}, try (try reopened.get("a", 1, 1)).vector.decodeInto(&scratch));
    try std.testing.expectEqualSlices(f32, &.{2.0}, try (try reopened.get("base", 1, 1)).vector.decodeInto(&scratch));
}

test "vector block readback yields and bounds memory without a mapping" {
    const a = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(a);
    defer memory.deinit();
    var store = try Store.open(a, memory.storage(), "/readback");
    defer store.deinit();
    const data = try a.alloc(u8, 2 * 1024 * 1024);
    defer a.free(data);
    @memset(data, 42);
    const expected = std.hash.XxHash64.hash(0, data);
    const receipt: StagedBlock = .{
        .bytes = data.len,
        .generation = 1,
        .shard_id = 0,
        .shard_count = 1,
        .covered_source_sequence = 0,
        .admission_checksum = 0,
        .encoding = .float32,
        .score_precision = .authoritative_float32,
    };
    const path = try store.blockPathAlloc(1, 0);
    defer a.free(path);
    try atomicReplace(a, store.storage, path, data);
    const arena = try a.alloc(u8, 600 * 1024);
    defer a.free(arena);
    var fixed = std.heap.FixedBufferAllocator.init(arena);
    var verifier = store;
    verifier.alloc = fixed.allocator();
    _ = try verifier.verifyStagedReceipt(receipt, expected, .none);
    const Probe = struct {
        polls: usize = 0,
        fn stop(ptr: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
            self.polls += 1;
            return self.polls == 4;
        }
    };
    var probe: Probe = .{};
    fixed.reset();
    try std.testing.expectError(error.Canceled, verifier.verifyStagedReceipt(receipt, expected, .{ .ptr = &probe, .is_cancelled_fn = Probe.stop }));
    try std.testing.expectError(error.FileNotFound, store.storage.fileSize(path));
    data[data.len - 1] ^= 1;
    try atomicReplace(a, store.storage, path, data);
    fixed.reset();
    try std.testing.expectError(error.VectorBlockDescriptorMismatch, verifier.verifyStagedReceipt(receipt, expected, .none));
}

const SplitOracleRow = struct {
    key: []const u8,
    sha256: []const u8,
    load: usize = 0,
};

fn splitOracleWidths(rows: []const SplitOracleRow, widths: []usize, expected: usize) ![]const usize {
    if (rows.len == 834 and expected == 1334 and widths.len == 8) {
        for (rows) |row| if (row.load != 0) return error.InvalidPlan;
        return &.{ 166, 167, 167, 167, 167 };
    }
    // The caller supplies independent totals from the completed apply.
    // Preserve each load boundary and the production shard/hash/key order.
    if (rows.len != expected or widths.len == 0 or widths.len > expected) return error.InvalidPlan;
    @memset(widths, 0);
    var current: usize = 0;
    for (rows) |row| {
        if (row.load == 0 or row.load > widths.len or row.load < current or row.load > current + 1) return error.InvalidPlan;
        current = row.load;
        widths[current - 1] += 1;
    }
    if (current != widths.len) return error.InvalidPlan;
    return widths;
}

test "retained split matrix native lookup benchmark rejects discontinuous capture" {
    var rows: [1334]SplitOracleRow = undefined;
    for (&rows, 0..) |*row, i| row.* = .{ .load = i / 167 + 1, .key = "", .sha256 = "" };
    var widths: [8]usize = undefined;
    try std.testing.expectEqualSlices(usize, &.{ 167, 167, 167, 167, 167, 167, 167, 165 }, try splitOracleWidths(&rows, &widths, 1334));
    var many: [76]usize = undefined;
    var full: [76]SplitOracleRow = undefined;
    for (&full, 1..) |*row, load| row.* = .{ .load = load, .key = "", .sha256 = "" };
    try std.testing.expectEqual(76, (try splitOracleWidths(&full, &many, full.len)).len);
    try std.testing.expectError(error.InvalidPlan, splitOracleWidths(full[0..75], &many, full.len));
    try std.testing.expectError(error.InvalidPlan, splitOracleWidths(&full, many[0..75], full.len));
    rows[167].load = 3;
    try std.testing.expectError(error.InvalidPlan, splitOracleWidths(&rows, &widths, 1334));
    rows[167].load = 2;
    rows[168].load = 1;
    try std.testing.expectError(error.InvalidPlan, splitOracleWidths(&rows, &widths, 1334));
    try std.testing.expectError(error.InvalidPlan, splitOracleWidths(rows[0..834], &widths, 1334));
}

// Offline replay only. Write the same optional metadata as a streaming
// checkpoint from an already populated, disposable benchmark copy.
pub fn buildSplitBenchmarkImages(original: *const Opened, destination: *Store, writer_series: bool) !u64 {
    if (!builtin.is_test or builtin.os.tag != .linux) return error.RequiresLinuxBenchmark;
    const alloc = destination.alloc;
    const storage = destination.storage;
    const io = std.testing.io;
    const bench = @import("benchmark_device_io.zig");
    var peak: usize = 0;
    var live: usize = 0;
    var matches: usize = 0;
    var size: u64 = 0;
    var i: usize = 0;
    while (i < original.readers.len) {
        const gen = original.readers[i].generation;
        var batch: std.ArrayList(ValidatedBlock) = .empty;
        defer batch.deinit(alloc);
        while (i < original.readers.len and original.readers[i].generation == gen) : (i += 1) {
            const block = original.blocks[i];
            if (block.exclusiveMappedPages()) |mapping| @import("benchmark_payload_aliases.zig").prepareScan(mapping);
            try batch.append(alloc, .{ .reader = original.readers[i], .block = block });
        }
        if (writer_series) {
            // Feed the same bounded collector in physical writer order.
            // This offline scan estimates coverage only. Measure live
            // checkpoint overhead using the incremental WAL fixture.
            var capture: CheckpointSharing = .{ .alloc = alloc };
            defer capture.deinit();
            for (batch.items) |item| {
                const block_reader = item.reader;
                if (block_reader.encoding != .float32) continue;
                for (0..block_reader.count) |row| {
                    const found = try block_reader.locationAt(row);
                    if (found != .vector) continue;
                    const loc = found.vector;
                    const bytes = block_reader.data[loc.vector_offset..][0..loc.vector_len];
                    _ = try loc.projectionValueFromPayload(bytes);
                    try capture.recordChecksum(.{ .shard = block_reader.shard_id, .row = @intCast(row) }, loc.vector_checksum, bytes);
                }
            }
            peak = @max(peak, capture.peak);
            live += capture.live;
            matches += capture.hits.items.len;
            capture.releaseSamples();
            try cacheCheckpoint(destination, batch.items, &capture);
        } else try cacheValidatedGeneration(destination, batch.items);
        const image = try metadataPath(destination, gen);
        defer alloc.free(image);
        size += try storage.fileSize(image);
        const f = try std.Io.Dir.cwd().openFile(io, image, .{});
        defer f.close(io);
        const map = try std.posix.mmap(null, @intCast(try storage.fileSize(image)), .{ .READ = true }, .{ .TYPE = .SHARED }, f.handle, 0);
        defer std.posix.munmap(map);
        if (destination == &original.store) {
            _ = try bench.evictSyncedFixture(alloc, f, map);
        } else _ = try bench.evictMappedFile(alloc, f, map);
    }
    if (destination == &original.store) {
        // The private DB copy must not inherit warm payloads from reconstruction.
        for (original.blocks, original.store.manifest_segments) |block, segment| {
            if (block.shared.payload != .mapped) return error.ExpectedMappedFixture;
            const path = try checkpointBlockPathAlloc(alloc, original.store.root_dir, segment.generation, segment.shard_id);
            defer alloc.free(path);
            const file = try std.Io.Dir.cwd().openFile(io, path, .{});
            defer file.close(io);
            try file.sync(io);
            _ = try bench.evictSyncedFixture(alloc, file, block.shared.payload.mapped.bytes);
        }
    }
    if (writer_series) std.debug.print("split_writer live={} matches={} peak_bytes={}\n", .{ live, matches, peak });
    return size;
}

test "retained split matrix native lookup benchmark" {
    const plan_path = std.c.getenv("ANTFLY_BENCH_SPLIT_PLAN") orelse return error.SkipZigTest;
    const table_path = std.c.getenv("ANTFLY_BENCH_SPLIT_TABLE") orelse return error.MissingTablePath;
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const bench = @import("benchmark_device_io.zig");
    const file = try std.Io.Dir.cwd().openFile(io, std.mem.span(plan_path), .{});
    defer file.close(io);
    var read_buf: [4096]u8 = undefined;
    var reader = file.readerStreaming(io, &read_buf);
    const json = try reader.interface.allocRemaining(alloc, .limited(16 * 1024 * 1024));
    defer alloc.free(json);
    const parsed = try std.json.parseFromSlice([]SplitOracleRow, alloc, json, .{});
    defer parsed.deinit();
    const rows = parsed.value;
    const count_arg = std.c.getenv("ANTFLY_BENCH_SPLIT_LOADS");
    const members_arg = std.c.getenv("ANTFLY_BENCH_SPLIT_MEMBERS");
    if ((count_arg == null) != (members_arg == null)) return error.InvalidPlan;
    const count_arg_value = if (count_arg) |s| try std.fmt.parseInt(usize, std.mem.span(s), 10) else 8;
    const expected_members = if (members_arg) |s| try std.fmt.parseInt(usize, std.mem.span(s), 10) else 1334;
    if (count_arg_value > 4096 or rows.len > 65536 or (members_arg != null and rows.len != expected_members)) return error.InvalidPlan;
    const widths = try alloc.alloc(usize, count_arg_value);
    defer alloc.free(widths);
    const loads = try splitOracleWidths(rows, widths, expected_members);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    for (rows) |*row| {
        if (row.key.len == 0 or row.key.len % 2 != 0 or row.sha256.len != 64) return error.InvalidPlan;
        row.key = try std.fmt.hexToBytes(try arena.allocator().alloc(u8, row.key.len / 2), row.key);
    }
    var disk = try lsm_backend.NativeStorage.init(alloc, .threaded);
    defer disk.deinit();
    const table = std.mem.span(table_path);
    const refs_path = try std.fs.path.join(alloc, &.{ table, "vector-blocks" });
    defer alloc.free(refs_path);
    const source_path = try std.fs.path.join(alloc, &.{ table, "source-vectors" });
    defer alloc.free(source_path);
    var refs = try Store.openReadOnlyWithBlocks(alloc, disk.storage(), refs_path);
    defer refs.deinit();
    const prefetch_mode = if (std.c.getenv("ANTFLY_BENCH_SPLIT_PREFETCH")) |raw| std.mem.span(raw) else "";
    const writer_lookup_series = std.mem.eql(u8, prefetch_mode, "writer_lookup_series");
    const writer_series = writer_lookup_series or std.mem.eql(u8, prefetch_mode, "writer_series");
    const checkpoint_series = writer_series or std.mem.eql(u8, prefetch_mode, "checkpoint_series");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const prepared = if (checkpoint_series) try tmp.dir.realPathFileAlloc(io, ".", alloc) else null;
    defer if (prepared) |path| alloc.free(path);
    if (prepared) |path| {
        test_share_payloads = true;
        test_use_metadata = true;
        const storage = disk.storage();
        const names = try storage.listFileNamesAlloc(alloc, source_path);
        defer lsm_backend.Storage.freeFileNames(alloc, names);
        for (names) |name| {
            if (!std.mem.eql(u8, name, current_name) and parseWalGeneration(name) == null and parseBlockIdentity(name) == null) continue;
            const native = try std.fs.path.join(alloc, &.{ source_path, name });
            defer alloc.free(native);
            try tmp.dir.symLink(io, native, name, .{});
        }
        var original = try Store.openReadOnlyWithBlocks(alloc, storage, source_path);
        defer original.deinit();
        const before = try bench.Device.baseline() orelse return error.MissingBenchmarkDevice;
        const started = readWindowClock({});
        var destination: Store = .{ .alloc = alloc, .storage = storage, .root_dir = path };
        const size = try buildSplitBenchmarkImages(&original, &destination, writer_series);
        const after = try bench.Device.sample() orelse return error.MissingBenchmarkDevice;
        std.debug.print("split_checkpoint build_ns={} image_bytes={} reads={} bytes={}\n", .{ readWindowClock({}) - started, size, after.reads - before.reads, after.bytes - before.bytes });
    }
    defer if (checkpoint_series) {
        test_share_payloads = false;
        test_use_metadata = false;
    };
    const open_before = try bench.Device.baseline();
    const opening = readWindowClock({});
    var source = try Store.openReadOnlyWithBlocks(alloc, disk.storage(), prepared orelse source_path);
    defer source.deinit();
    const open_elapsed = readWindowClock({}) - opening;
    if (open_before) |before| {
        const after = try bench.Device.sample() orelse return error.MissingBenchmarkDevice;
        std.debug.print("split_source_open ns={} reads={} bytes={}\n", .{ open_elapsed, after.reads - before.reads, after.bytes - before.bytes });
    }
    if (@import("dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_RESIDENT_DIGEST_METADATA")) {
        if (checkpoint_series or metadataEnabled()) return error.InvalidBenchmarkCombination;
        var covered: usize = 0;
        var charged: usize = 0;
        for (source.blocks, source.readers) |b, r| {
            if (r.residentDigestBytes() == 0) continue;
            covered += 1;
            charged += b.shared.directory.?.shared.metadata_charge;
        }
        if (covered == 0) return error.MissingResidentDirectory;
        std.debug.print("split_resident_metadata open_ns={} blocks={} resident={} charged={}\n", .{ open_elapsed, source.blocks.len, covered, charged });
    }
    refs.external_payloads = &source;
    if (checkpoint_series) {
        var admitted: usize = 0;
        for (source.blocks) |block| if (block.shared.representatives.len != 0) {
            admitted += 1;
        };
        std.debug.print("split_checkpoint open_ns={} blocks={} admitted={}\n", .{ open_elapsed, source.blocks.len, admitted });
        if (admitted == 0) return error.ExpectedSharingDirectory;
    }
    const share_series = std.mem.eql(u8, prefetch_mode, "share_series");
    const series = checkpoint_series or share_series or std.mem.eql(u8, prefetch_mode, "series");
    const wide_only = std.mem.eql(u8, prefetch_mode, "wide");
    const adaptive = series or wide_only or std.mem.eql(u8, prefetch_mode, "adaptive");
    const prefetch = std.mem.eql(u8, prefetch_mode, "1");
    if (prefetch_mode.len != 0 and !adaptive and !prefetch) return error.InvalidPrefetchMode;
    const sparse_payload = std.c.getenv("ANTFLY_BENCH_SPLIT_RANDOM_PAYLOAD") != null;
    const normal_refs = std.c.getenv("ANTFLY_BENCH_SPLIT_NORMAL_REFS") != null;
    const bulk_refs = std.c.getenv("ANTFLY_BENCH_SPLIT_BULK_REFS") != null;
    if (normal_refs) {
        if (refs.readers.len == 0) return error.ExpectedMappedFixture;
        for (refs.readers) |r| if (r.encoding != .artifact_reference) return error.InvalidBenchmarkCombination;
    }
    const Directory = @import("source_location_directory.zig").Directory;
    const hinted = std.c.getenv("ANTFLY_BENCH_SPLIT_SOURCE_DIRECTORY") != null;
    var directory: ?*Directory = null;
    defer if (directory) |d| {
        source.source_directory = null;
        d.deinit();
    };
    if (hinted) {
        const started = readWindowClock({});
        const d = try Directory.create(alloc);
        directory = d;
        try d.update(&source, true);
        source.source_directory = d;
        std.debug.print("split_directory build_ns={d} entries={d} capacity={d}\n", .{ readWindowClock({}) - started, d.entries.count(), d.entries.capacity() });
    }
    const membership_mode = if (std.c.getenv("ANTFLY_BENCH_SPLIT_MEMBERSHIP")) |raw| std.mem.span(raw) else "";
    const cold_build = std.mem.eql(u8, membership_mode, "cold-build");
    if (std.mem.eql(u8, membership_mode, "1")) {
        const started = readWindowClock({});
        try std.testing.expect(try source.buildSegmentMembership(4 * 1024 * 1024));
        std.debug.print("split_membership build_ns={d} bytes={d}\n", .{ readWindowClock({}) - started, source.shared_catalog.?.membership.?.bytes() });
    } else if (std.mem.eql(u8, membership_mode, "admission")) {
        const started = readWindowClock({});
        try source.prepareSourceSegmentCatalog(null);
        const filter = source.shared_catalog.?.membership orelse return error.ExpectedSegmentFilter;
        std.debug.print("split_membership admission_ns={d} bytes={d}\n", .{ readWindowClock({}) - started, filter.bytes() });
    } else if (membership_mode.len != 0 and !cold_build) return error.InvalidMembershipMode;
    const require_control = std.c.getenv("ANTFLY_BENCH_SPLIT_REQUIRE_SLOW_CONTROL") != null;
    if (require_control and (adaptive or prefetch or hinted or sparse_payload or membership_mode.len != 0)) return error.ExpectedUnoptimizedControl;
    // Pin the immutable locations before eviction to isolate cold payload I/O
    // from the page faults incurred while resolving metadata.
    const payload_only = std.c.getenv("ANTFLY_BENCH_SPLIT_LOCATIONS_READY") != null;
    if (payload_only and (require_control or cold_build or normal_refs)) return error.InvalidBenchmarkCombination;
    if (normal_refs and require_control) return error.InvalidBenchmarkCombination;
    if (bulk_refs and (normal_refs or require_control or payload_only)) return error.InvalidBenchmarkCombination;
    if (normal_refs) std.debug.print("split_normal_refs blocks={d}\n", .{refs.readers.len});
    if (series and payload_only == writer_lookup_series) return error.InvalidBenchmarkCombination;
    const locations = if (payload_only) try alloc.alloc(LocatedValue, rows.len) else null;
    defer if (locations) |values| alloc.free(values);
    if (locations) |values| {
        var wal_rows: usize = 0;
        for (rows, values) |row, *location| {
            const found = try refs.locatePayload(row.key, vector_block.keyHash(row.key), refs.store.covered_source_sequence, null, false, null, null);
            if (found != .vector) return error.MissingOracleMember;
            if (found.vector == .wal) {
                if (row.load == 0) return error.ExpectedMappedFixture;
                wal_rows += 1;
            }
            location.* = found.vector;
        }
        std.debug.print("split_locations mapped={d} wal={d}\n", .{ values.len - wal_rows, wal_rows });
    }
    // Isolate the best case for sharing within this captured workload.
    // Never use oracle hashes to authorize a redirect. Compare the actual
    // immutable payloads before eviction and retain each matrix destination.
    const shared_slots = if (share_series) try alloc.alloc(usize, rows.len) else null;
    defer if (shared_slots) |slots| alloc.free(slots);
    if (shared_slots) |slots| {
        const values = locations.?;
        const before = try bench.Device.baseline() orelse return error.MissingBenchmarkDevice;
        const started = readWindowClock({});
        var unique: std.AutoHashMapUnmanaged([32]u8, usize) = .empty;
        defer unique.deinit(alloc);
        try unique.ensureTotalCapacity(alloc, @intCast(rows.len));
        for ([_]bool{ true, false }) |wal_first| {
            for (values, 0..) |location, slot| {
                if ((location == .wal) != wal_first) continue;
                const value = try refs.viewExact(location);
                if (value.dims != 768 or value.bytes.len != 768 * 4) return error.InvalidVectorDimensions;
                var digest: [32]u8 = undefined;
                std.crypto.hash.sha2.Sha256.hash(value.bytes, &digest, .{});
                const item = unique.getOrPutAssumeCapacity(digest);
                if (item.found_existing) {
                    const previous = try refs.viewExact(values[item.value_ptr.*]);
                    if (!std.mem.eql(u8, value.bytes, previous.bytes)) return error.InvalidPlan;
                } else item.value_ptr.* = slot;
                slots[slot] = item.value_ptr.*;
            }
        }
        const elapsed = readWindowClock({}) - started;
        const after = try bench.Device.sample() orelse return error.MissingBenchmarkDevice;
        std.debug.print("split_share unique={d} prepare_ns={d} reads={d} bytes={d}\n", .{ unique.count(), elapsed, after.reads - before.reads, after.bytes - before.bytes });
    }
    var waves: [2]bench.SplitWave = undefined;
    const matrix = try alloc.alloc([768]f32, rows.len);
    defer alloc.free(matrix);
    const Slot = struct {
        slot: usize,
        hash: u64,
        pub fn less(shards: u32, a: @This(), b: @This()) bool {
            const mask: u64 = shards - 1;
            if ((a.hash & mask) != (b.hash & mask)) return (a.hash & mask) < (b.hash & mask);
            return a.hash < b.hash;
        }
    };
    const work = try alloc.alloc(Slot, std.mem.max(usize, loads));
    defer alloc.free(work);
    // Keep one pinned generation across ABBA. Drop and verify all
    // mapped pages again before each cold arm, outside the timer.
    var pages: usize = 0;
    const trials: usize = if (series) 8 else 2;
    for (0..trials) |iteration| {
        const wave = iteration % 2;
        const candidate = iteration >= 2 and iteration < 6;
        const wide = if (series) !share_series and !checkpoint_series and candidate else wide_only;
        const sharing = share_series and candidate;
        const checkpoint = checkpoint_series and candidate;
        var redirected: usize = 0;
        if (wave == 0) {
            pages = 0;
            for ([_]*Opened{ &refs, &source }) |opened| {
                for (opened.blocks, opened.store.manifest_segments) |block, segment| {
                    if (block.shared.payload != .mapped) return error.ExpectedMappedFixture;
                    const path = try checkpointBlockPathAlloc(alloc, opened.store.root_dir, segment.generation, segment.shard_id);
                    defer alloc.free(path);
                    const f = try std.Io.Dir.cwd().openFile(io, path, .{});
                    defer f.close(io);
                    const map = block.shared.payload.mapped.bytes;
                    pages += try bench.evictMappedFile(alloc, f, map);
                    if (normal_refs and opened == &refs) try std.posix.madvise(map.ptr, map.len, std.posix.MADV.NORMAL);
                    if (sparse_payload and opened == &source) try std.posix.madvise(map.ptr, map.len, std.posix.MADV.RANDOM);
                }
            }
            try std.testing.expect(pages > 0);
        }
        @memset(std.mem.sliceAsBytes(matrix), 0xff);
        try bench.waveResidentMemory(wave == 1, false);
        var advised_windows: usize = 0;
        var location_ns: u64 = 0;
        var payload_ns: u64 = 0;
        var advice: SplitReferenceAdvice = .{};
        var pos: usize = 0;
        const before = try bench.Device.baseline();
        const start = readWindowClock({});
        if (wave == 0 and cold_build) {
            try std.testing.expect(try source.buildSegmentMembership(4 * 1024 * 1024));
            std.debug.print("split_membership cold_build_ns={d} bytes={d}\n", .{ readWindowClock({}) - start, source.shared_catalog.?.membership.?.bytes() });
        }
        for (loads) |members| {
            var cold = false;
            for (work[0..members], pos..) |*slot, n| slot.* = .{ .slot = n, .hash = vector_block.keyHash(rows[n].key) };
            if (rows[0].load == 0) std.mem.sort(Slot, work[0..members], refs.store.manifest.?.shard_count, Slot.less);
            var begin: usize = 0;
            while (begin < members) {
                const count = @min(64, members - begin);
                const Located = struct { located: LocatedValue, slot: usize };
                var reads: [64]Located = undefined;
                const locating = readWindowClock({});
                if (bulk_refs) advice.submit(&refs);
                for (work[begin..][0..count], reads[0..count]) |w, *r| {
                    if (locations) |values| {
                        const original = values[if (sharing) shared_slots.?[w.slot] else w.slot];
                        const located = if (checkpoint) source.sharedPayload(original, &redirected) else original;
                        r.* = .{ .located = located, .slot = w.slot };
                        continue;
                    }
                    // Both lookup arms retain the same compact image. Bind
                    // each reference at its original place in the trace.
                    const found = if (!writer_lookup_series)
                        try refs.locateHashed(rows[w.slot].key, w.hash, refs.store.covered_source_sequence, null)
                    else if (checkpoint)
                        try refs.locateMatrixPayload(rows[w.slot].key, w.hash, &redirected)
                    else
                        try refs.locatePayload(rows[w.slot].key, w.hash, refs.store.covered_source_sequence, null, false, null, null);
                    if (found != .vector) return error.MissingOracleMember;
                    r.* = .{ .located = found.vector, .slot = w.slot };
                }
                const loading = readWindowClock({});
                location_ns += loading - locating;
                if (bulk_refs) advice.observe(count, loading - locating);
                refs.orderPayloadReadsByLocation(Located, reads[0..count]);
                var window: MappedPayloadWindow = .{};
                var start_read: usize = 0;
                while (start_read < count) {
                    // The experimental arm keeps the production cold detector
                    // but issues the rest of this wave at once after it trips.
                    // Never carry the decision across a matrix boundary.
                    const end_read = if (wide and (cold or window.advised_windows != 0)) blk: {
                        refs.adviseMappedFloat32Reads(reads[start_read..count]);
                        window.advised_windows += 1;
                        break :blk count;
                    } else if (adaptive) window.end(&refs, reads[0..count], start_read) else @min(count, start_read + 16);
                    if (prefetch) refs.adviseMappedFloat32Reads(reads[start_read..end_read]);
                    for (reads[start_read..end_read]) |r| {
                        const value = try refs.viewExact(r.located);
                        if (value.dims != 768) return error.InvalidVectorDimensions;
                        const v = try value.decodeExactInto(&matrix[r.slot]);
                        if (v.ptr != matrix[r.slot][0..].ptr) @memcpy(&matrix[r.slot], v);
                    }
                    start_read = end_read;
                }
                cold = cold or window.advised_windows != 0;
                advised_windows += window.advised_windows;
                payload_ns += readWindowClock({}) - loading;
                begin += count;
            }
            pos += members;
        }
        const elapsed = readWindowClock({}) - start;
        const after = try bench.Device.sample();
        try bench.waveResidentMemory(wave == 1, true);
        for (matrix, rows) |*v, row| {
            var actual: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(std.mem.asBytes(v), &actual, .{});
            var expected: [32]u8 = undefined;
            _ = try std.fmt.hexToBytes(&expected, row.sha256);
            try std.testing.expectEqualSlices(u8, &expected, &actual);
        }
        if (checkpoint and redirected == 0) return error.ExpectedRedirect;
        if (bulk_refs) std.debug.print("split_bulk_refs wave={} cold_rows={} advised_bytes={}\n", .{ wave, advice.cold_rows, advice.issued });
        std.debug.print("split_plan loads={d} wide={} sharing={} checkpoint={} redirects={}\n", .{ loads.len, wide, sharing, checkpoint, redirected });
        std.debug.print("retained_split locations_ready={} source_directory={} random_payload={} prefetch={} adaptive={} adaptive_windows={d} wave={d} pages={d} members={d} elapsed_ns={d} location_ns={d} payload_ns={d}\n", .{ payload_only, hinted, sparse_payload, prefetch, adaptive, advised_windows, wave, pages, rows.len, elapsed, location_ns, payload_ns });
        if (before) |first| {
            const last = after orelse return error.MissingBenchmarkDevice;
            waves[wave] = .{ .ns = elapsed, .io = .{ .reads = last.reads - first.reads, .bytes = last.bytes - first.bytes } };
            std.debug.print("retained_split_io reads={d} bytes={d}\n", .{ last.reads - first.reads, last.bytes - first.bytes });
        } else if (require_control or series) return error.MissingBenchmarkDevice;
    }
    if (require_control) try bench.SplitWave.verifyControl(waves[0], waves[1], rows.len * @sizeOf([768]f32));
}

test "retained split matrix native lookup benchmark checks filtered catalog succession" {
    const a = std.testing.allocator;
    var disk = lsm_backend.MemoryStorage.init(a);
    defer disk.deinit();
    const root = "/segment-membership";
    var store = try Store.open(a, disk.storage(), root);
    defer store.deinit();
    var w = try vector_block.Writer.initWithEncoding(a, 1, 0, 1, 0, .float32);
    defer w.deinit();
    try w.appendVector("old", 0, 1, &.{1});
    const bytes = try w.build();
    defer a.free(bytes);
    try store.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = bytes }}, true);
    var first = try Store.openWithBlocks(a, disk.storage(), root);
    defer first.deinit();
    try first.prepareSourceSegmentCatalog(null);
    try std.testing.expect(first.shared_catalog.?.membership == null);
    var filtered = try Store.openWithBlocks(a, disk.storage(), root);
    defer filtered.deinit();
    try filtered.prepareSourceCatalogWithBase(null, true);
    {
        var checkpoint = try filtered.clone(a);
        defer checkpoint.deinit();
        // Block ownership alone would let compaction evict serving pages.
        try std.testing.expectEqual(1, checkpoint.blocks[0].shared.refs.load(.acquire));
        try std.testing.expect(!checkpoint.ownsCatalogExclusively());
    }
    try std.testing.expect(filtered.ownsCatalogExclusively());
    const initial = filtered.shared_catalog.?.membership.?;
    try std.testing.expect(initial.mayContain(0, vector_block.keyHash("old")));
    // Count negative probes rather than assuming any particular missing
    // digest cannot collide with the live key in a single filter word.
    var skipped: usize = 0;
    for (0..1024) |i| {
        var digest: [32]u8 = @splat(0);
        std.mem.writeInt(u64, digest[0..8], i, .little);
        const hash = vector_block.keyHash(&digest);
        if (!initial.mayContain(0, hash)) skipped += 1;
        try std.testing.expect((try filtered.locateHashed(&digest, hash, 1, null)) == .missing);
    }
    try std.testing.expect(skipped > 1000);
    try store.appendBatch(1, &.{
        .{ .kind = .tombstone, .key = "old", .source_sequence = 1, .revision = 2 },
        .{ .kind = .upsert, .key = "new", .source_sequence = 1, .revision = 1, .vector = &.{2} },
    }, 1, .{});
    {
        var cp = try Store.openWithBlocks(a, disk.storage(), root);
        defer cp.deinit();
        try std.testing.expect(try cp.checkpointWalToDelta(true));
    }
    var second = try Store.openWithBlocksReusing(a, &first);
    defer second.deinit();
    try second.prepareSourceSegmentCatalog(&first);
    try std.testing.expect(second.shared_catalog.?.membership != null);
    var next = try Store.openWithBlocksReusing(a, &filtered);
    defer next.deinit();
    try next.prepareSourceCatalogWithBase(&filtered, true);
    const old_index = next.readerIndexForGenerationShard(1, 0).?;
    const successor = next.shared_catalog.?.membership.?;
    try std.testing.expectEqualSlices(u64, initial.words, successor.words[successor.offsets[old_index]..successor.offsets[old_index + 1]]);
    try std.testing.expect((try next.locateHashed("old", vector_block.keyHash("old"), 1, null)) == .tombstone);
    try std.testing.expect((try next.get("old", 0, 1)) == .vector);
    try std.testing.expect((try next.get("new", 1, 1)) == .vector);
    try std.testing.expect((try filtered.get("old", 1, 1)) == .vector);
    try std.testing.expect((try second.locateHashed("old", vector_block.keyHash("old"), 1, null)) == .tombstone);
    try std.testing.expect((try second.get("old", 0, 1)) == .vector);
    try std.testing.expect((try first.get("old", 1, null)) == .vector);
    try std.testing.expect((try first.get("new", 1, null)) == .missing);
    try std.testing.expect((try second.get("new", 1, null)) == .vector);
    var same = try second.clone(a);
    defer same.deinit();
    try same.prepareSourceSegmentCatalog(&second);
    try std.testing.expectEqual(second.shared_catalog, same.shared_catalog);
    try second.store.appendBatch(2, &.{.{ .kind = .upsert, .key = "old", .source_sequence = 2, .revision = 3, .vector = &.{3} }}, 2, .{});
    {
        var cp = try Store.openWithBlocks(a, disk.storage(), root);
        defer cp.deinit();
        try std.testing.expect(try cp.checkpointWalToDelta(true));
    }
    var third = try Store.openWithBlocksReusing(a, &second);
    defer third.deinit();
    try third.prepareSourceSegmentCatalog(&second);
    try std.testing.expect(third.shared_catalog != second.shared_catalog);
    try std.testing.expect((try third.get("old", 2, 3)) == .vector);
    try std.testing.expect((try same.get("old", 2, null)) == .tombstone);
    try std.testing.expect((try third.get("new", 2, null)) == .vector);
}

test "retained split matrix native lookup benchmark compact source reopen" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const source = std.mem.span(std.c.getenv("ANTFLY_BENCH_BLOCK_DIR") orelse return error.SkipZigTest);
    if (!std.fs.path.isAbsolute(source)) return error.ExpectedAbsolutePath;
    const a = std.heap.page_allocator;
    const io = std.testing.io;
    const bench = @import("benchmark_device_io.zig");
    var disk = try lsm_backend.NativeStorage.init(a, .threaded);
    defer disk.deinit();
    const storage = disk.storage();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    // For the bounded HTTP comparison the caller can request the verified
    // images in a fresh directory on the disposable overlay. No authority
    // files or symlinks are exported. Reject existing destinations.
    const export_path = std.c.getenv("ANTFLY_BENCH_METADATA_EXPORT");
    const root = if (export_path) |raw| blk: {
        const target = std.mem.span(raw);
        if (!std.fs.path.isAbsolute(target)) return error.ExpectedAbsolutePath;
        try std.Io.Dir.cwd().createDir(io, target, .default_dir);
        break :blk try a.dupe(u8, target);
    } else try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    test_use_metadata = true;
    defer test_use_metadata = false;
    const start = readWindowClock({});
    const before = (try bench.Device.baseline()) orelse return error.ExpectedDevice;
    var image_bytes: u64 = 0;
    var generations: usize = 0;
    var expected_rows: usize = 0;
    var expected_blocks: usize = 0;
    var paths: std.ArrayList([]u8) = .empty;
    defer {
        for (paths.items) |path| a.free(path);
        paths.deinit(a);
    }
    {
        var opened = try Store.openReadOnlyWithBlocks(a, storage, source);
        defer opened.deinit();
        if (opened.readers.len < 64) return error.ExpectedMappedFixture;
        expected_blocks = opened.readers.len;
        try paths.ensureTotalCapacity(a, expected_blocks * 2);
        for (opened.store.manifest_segments) |seg| paths.appendAssumeCapacity(try checkpointBlockPathAlloc(a, source, seg.generation, seg.shard_id));
        if (export_path == null) {
            const names = try storage.listFileNamesAlloc(a, source);
            defer lsm_backend.Storage.freeFileNames(a, names);
            for (names) |name| {
                if (!std.mem.eql(u8, name, current_name) and parseWalGeneration(name) == null and parseBlockIdentity(name) == null) continue;
                const path = try std.fs.path.join(a, &.{ source, name });
                defer a.free(path);
                try tmp.dir.symLink(io, path, name, .{});
            }
        }
        // Only cache files go to the disposable directory. Neither arm
        // writes to the stopped, read-only source volume.
        var destination: Store = .{ .alloc = a, .storage = storage, .root_dir = root };
        var i: usize = 0;
        while (i < opened.readers.len) {
            const gen = opened.readers[i].generation;
            var batch: std.ArrayList(ValidatedBlock) = .empty;
            defer batch.deinit(a);
            while (i < opened.readers.len and opened.readers[i].generation == gen) : (i += 1) {
                const r = opened.readers[i];
                if (r.compact.len != 0) return error.ExpectedUncachedSource;
                expected_rows += r.count;
                try batch.append(a, .{ .block = opened.blocks[i], .reader = r });
            }
            try cacheValidatedGeneration(&destination, batch.items);
            const path = try metadataPath(&destination, gen);
            paths.appendAssumeCapacity(path);
            image_bytes += try storage.fileSize(path);
            generations += 1;
        }
    }
    const prep = (try bench.Device.sample()).?;
    std.debug.print("STORE_PREP blocks={} rows={} generations={} image={} ns={} reads={} bytes={}\n", .{ expected_blocks, expected_rows, generations, image_bytes, readWindowClock({}) - start, prep.reads - before.reads, prep.bytes - before.bytes });
    try std.testing.expectEqual(expected_blocks + generations, paths.items.len);
    for ([_]bool{ false, true, true, false }) |compact| {
        test_use_metadata = compact;
        var pages: usize = 0;
        var files_checked: usize = 0;
        for (paths.items) |path| {
            const file = try std.Io.Dir.cwd().openFile(io, path, .{});
            defer file.close(io);
            const size = (try file.stat(io)).size;
            const map = try std.posix.mmap(null, size, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
            defer std.posix.munmap(map);
            pages += try bench.evictMappedFile(a, file, map);
            files_checked += 1;
        }
        try std.testing.expectEqual(expected_blocks + generations, files_checked);
        if (export_path != null) {
            std.debug.print("STORE_EXPORT blocks={} generations={} pages={}\n", .{ expected_blocks, generations, pages });
            return;
        }
        for ([_]bool{ false, true }) |warm| {
            const initial = (try bench.Device.sample()).?;
            const t = readWindowClock({});
            var opened = try Store.openReadOnlyWithBlocks(a, storage, root);
            defer opened.deinit();
            try opened.prepareSourceSegmentCatalog(null);
            const elapsed = readWindowClock({}) - t;
            const after = (try bench.Device.sample()).?;
            var rows: usize = 0;
            try std.testing.expectEqual(expected_blocks, opened.readers.len);
            for (opened.readers) |r| {
                if ((r.compact.len != 0) != compact) return error.UnexpectedAdmissionPath;
                for (0..r.count) |idx| {
                    const id = r.sourceIdentityAt(idx);
                    const found = try r.locateHashed(id.key, id.hash, id.source_sequence, id.revision);
                    if (found != .vector or found.vector.index_row != idx) return error.LocationMismatch;
                    rows += 1;
                }
            }
            try std.testing.expectEqual(expected_rows, rows);
            const check = (try bench.Device.sample()).?;
            std.debug.print("STORE_OPEN compact={} warm={} pages={} ns={} reads={} bytes={} lookup_reads={}\n", .{ compact, warm, pages, elapsed, after.reads - initial.reads, after.bytes - initial.bytes, check.reads - after.reads });
            if (!warm and after.reads == initial.reads) return error.ExpectedColdRead;
        }
    }
}

test "cold mapped vector blocks validate every shard checksum collision and saturated sharing" {
    const a = std.testing.allocator;
    var budget = std.atomic.Value(usize).init(0);
    var c: CheckpointSharing = .{ .alloc = a, .budget = &budget };
    defer c.deinit();
    const checksum = 123;
    try c.recordChecksum(.{ .shard = 1, .row = 0 }, checksum, &.{ 0, 0, 0, 0 });
    try c.recordChecksum(.{ .shard = 1, .row = 1 }, checksum, &.{ 0, 0, 0, 128 });
    try c.recordChecksum(.{ .shard = 1, .row = 2 }, checksum, &.{ 0, 0, 0, 0, 0, 0, 0, 0 });
    try std.testing.expectEqual(0, c.hits.items.len);
    try std.testing.expectEqual(0, c.repeated_samples);
    for (0..CheckpointSharing.hit_limit) |row| {
        try c.recordChecksum(.{ .shard = 2, .row = @intCast(row) }, checksum, &.{ 0, 0, 0, 0 });
    }
    try std.testing.expect(c.useful());
    try std.testing.expectEqual(CheckpointSharing.hit_limit, c.hits.items.len);
    try std.testing.expectEqual(1, c.hits.items[0].from.shard);
    try std.testing.expectEqual(0, c.samples.count());
    try std.testing.expectEqual(0, c.copied);
    try c.recordChecksum(.{ .shard = 3, .row = 0 }, 456, "free");
    try std.testing.expectEqual(0, c.samples.count());
    try std.testing.expectEqual(CheckpointSharing.hit_limit + 4, c.live);
}

test "cold mapped vector blocks validate every shard under an aggregate metadata cap" {
    var budget = std.atomic.Value(usize).init(0);
    try std.testing.expect(reserveMetadata(&budget, catalog_limit));
    try std.testing.expect(reserveMetadata(&budget, catalog_limit));
    try std.testing.expect(!reserveMetadata(&budget, 1));
    try std.testing.expectEqual(aggregate_limit, budget.load(.acquire));
    _ = budget.fetchSub(catalog_limit, .acq_rel);
    try std.testing.expect(reserveMetadata(&budget, catalog_limit));

    // Leave room for one payload across two simultaneous builders.
    const initial = CheckpointSharing.sample_limit - 8 * 1024 * 1024 - 4;
    var scratch = std.atomic.Value(usize).init(initial);
    const at = CheckpointSharing.Row{ .shard = 0, .row = 0 };
    for (0..2) |fail_index| {
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_index });
        var broken: CheckpointSharing = .{ .alloc = failing.allocator(), .budget = &scratch };
        defer broken.deinit();
        try std.testing.expectError(error.OutOfMemory, broken.record(at, "abcd"));
        try std.testing.expectEqual(initial, scratch.load(.acquire));
    }
    {
        var first: CheckpointSharing = .{ .alloc = std.testing.allocator, .budget = &scratch };
        defer first.deinit();
        var second: CheckpointSharing = .{ .alloc = std.testing.allocator, .budget = &scratch };
        defer second.deinit();
        try first.record(at, "abcd");
        try second.record(at, "efgh");
        try std.testing.expectEqual(0, second.copied);
        first.releaseSamples();
        try second.record(.{ .shard = 0, .row = 1 }, "ijkl");
        try std.testing.expectEqual(4, second.copied);
    }
    try std.testing.expectEqual(initial, scratch.load(.acquire));

    // No matches means a small dictionary only, with no per-row side table.
    var capture: CheckpointSharing = .{ .alloc = std.testing.allocator };
    defer capture.deinit();
    for (0..1024) |row| {
        var key: [4]u8 = undefined;
        std.mem.writeInt(u32, &key, @intCast(row), .little);
        try capture.record(.{ .shard = 0, .row = @intCast(row) }, &key);
    }
    try std.testing.expectEqual(256, capture.samples.count());
    try std.testing.expect(!capture.useful());
    for (0..16) |row| try capture.record(.{ .shard = 1, .row = @intCast(row) }, &.{ 0, 0, 0, 0 });
    try std.testing.expect(!capture.useful());
    try capture.record(.{ .shard = 1, .row = 16 }, &.{ 0, 0, 0, 0 });
    try std.testing.expect(capture.useful());
    capture.releaseSamples();
    try std.testing.expectEqual(0, capture.samples.count());
    try std.testing.expectEqual(17, capture.hits.items.len);

    var unique: CheckpointSharing = .{ .alloc = std.testing.allocator };
    defer unique.deinit();
    for (0..4096) |n| {
        var key: [4]u8 = undefined;
        std.mem.writeInt(u32, &key, @intCast(n), .little);
        try unique.record(.{ .shard = 0, .row = @intCast(n) }, &key);
    }
    try std.testing.expect(unique.stopped and !unique.useful());
    try std.testing.expectEqual(0, unique.outstanding);
    try std.testing.expect(unique.peak > 256 * 4);
    try std.testing.expectEqual(4096, unique.live);

    // Repeatedly hitting one key must not pay for thousands of cold keys.
    var mixed: CheckpointSharing = .{ .alloc = std.testing.allocator };
    defer mixed.deinit();
    for (0..8192) |n| {
        var key: [4]u8 = undefined;
        std.mem.writeInt(u32, &key, if (n % 4 == 0) 0 else @intCast(n), .little);
        try mixed.record(.{ .shard = 0, .row = @intCast(n) }, &key);
    }
    try std.testing.expectEqual(264, mixed.samples.count());
    try std.testing.expectEqual(2047, mixed.hits.items.len);
    for (mixed.hits.items) |hit| try std.testing.expectEqual(0, hit.from.row);

    // A diverse repeated prefix can fund representatives beyond row 280.
    {
        var diverse: CheckpointSharing = .{ .alloc = std.testing.allocator };
        defer diverse.deinit();
        for (0..515) |n| {
            var key: [4]u8 = undefined;
            std.mem.writeInt(u32, &key, @intCast(if (n < 512) n else n - 512), .little);
            try diverse.record(.{ .shard = 0, .row = @intCast(n) }, &key);
        }
        for (515..644) |n| {
            var key: [4]u8 = undefined;
            std.mem.writeInt(u32, &key, @intCast(@min(n, 642)), .little);
            try diverse.record(.{ .shard = 0, .row = @intCast(n) }, &key);
        }
        try std.testing.expectEqual(4, diverse.hits.items.len);
        try std.testing.expectEqual(642, diverse.hits.items[3].from.row);
    }

    // Race four independent builders against the last 256 KiB of the
    // sampling allowance. Hold them all until reservations have settled.
    if (!builtin.single_threaded) {
        const Worker = struct {
            used: *std.atomic.Value(usize),
            ready: std.atomic.Value(bool) = .init(false),
            release: std.atomic.Value(bool) = .init(false),
            failed: bool = false,
            pressured: bool = false,
            held: usize = 0,

            fn run(w: *@This()) void {
                var builder: CheckpointSharing = .{ .alloc = std.heap.smp_allocator, .budget = w.used };
                defer builder.deinit();
                var bytes: [3072]u8 = @splat(0);
                for (0..256) |r| {
                    std.mem.writeInt(u32, bytes[0..4], @intCast(r), .little);
                    builder.record(.{ .shard = 0, .row = @intCast(r) }, &bytes) catch {
                        w.failed = true;
                        break;
                    };
                }
                w.held = builder.outstanding;
                w.pressured = builder.pressure;
                w.ready.store(true, .release);
                while (!w.release.load(.acquire)) @import("antfly_platform").time.yieldNow();
            }
        };
        const reserved = CheckpointSharing.sample_limit - 8 * 1024 * 1024 - 256 * 1024;
        var used = std.atomic.Value(usize).init(reserved);
        var workers: [4]Worker = @splat(.{ .used = &used });
        var threads: [4]std.Thread = undefined;
        var started: usize = 0;
        {
            defer {
                for (workers[0..started]) |*w| w.release.store(true, .release);
                for (threads[0..started]) |thread| thread.join();
            }
            for (&workers, &threads) |*w, *thread| {
                thread.* = try std.Thread.spawn(.{}, Worker.run, .{w});
                started += 1;
            }
            var held: usize = 0;
            for (&workers) |*w| {
                while (!w.ready.load(.acquire)) @import("antfly_platform").time.yieldNow();
                try std.testing.expect(!w.failed and w.pressured);
                held += w.held;
            }
            try std.testing.expect(held > 0);
            try std.testing.expectEqual(reserved + held, used.load(.acquire));
            try std.testing.expect(used.load(.acquire) <= CheckpointSharing.sample_limit);
        }
        try std.testing.expectEqual(reserved, used.load(.acquire));
    }
}
