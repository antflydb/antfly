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

//! Multi-segment index with MVCC snapshots.
//!
//! Provides IndexSnapshot (immutable, ref-counted view of segments) and
//! IndexWriter (serialized writes with lock-free snapshot reads).
//!
//! Key design choices (improvements over bleve):
//!   - Lock-free snapshot reads via atomic pointer swap (no RWMutex)
//!   - Ref-counted snapshots for safe concurrent read/write access
//!   - Global BM25 stats across all segments for consistent scoring
//!   - Block-Max WAND acceleration when v4 inverted indexes are present
//!   - Per-query arena allocation for zero-alloc iteration

const std = @import("std");
const stable_sort = @import("common/stable_sort.zig");
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;
const segment_mod = @import("segment.zig");
const SegmentView = @import("segment_view.zig").SegmentView;
const inverted = @import("section/inverted.zig");
const typed_dv = @import("section/typed_doc_values.zig");
const roaring = @import("encoding/roaring.zig");
const scorer_mod = @import("search/scorer.zig");
const query_mod = @import("search/query.zig");
const distributed_stats_mod = @import("search/distributed_stats.zig");
const AtomicU64 = @import("antfly_platform").atomic.Value(u64);
const platform_time = @import("antfly_platform").time;
const resource_manager_mod = @import("storage/resource_manager.zig");
const CancellationToken = @import("antfly_cancellation").CancellationToken;

const mapped_residency_cold: u8 = 0;
const mapped_residency_resident: u8 = 1;
const mapped_residency_evicting: u8 = 2;
const mapped_residency_check_interval_ns: u64 = std.time.ns_per_s;
const mapped_residency_recent_ns: u64 = 30 * std.time.ns_per_s;
const mapped_residency_hard_min_age_ns: u64 = 5 * std.time.ns_per_s;

fn spinOrYield() void {
    if (@import("builtin").os.tag == .freestanding) {
        std.atomic.spinLoopHint();
    } else {
        @import("antfly_platform").time.yieldNow();
    }
}

/// An entry in a snapshot: one segment plus optional deletion bitmap.
pub const SegmentReader = segment_mod.SegmentReader;
pub const SegmentSource = @import("segment_source.zig").Source;
pub const PostingsLoader = segment_mod.PostingsLoader;
pub const SegmentData = union(enum) {
    native: @import("segment_source.zig").Source,
    heap: []u8,
    mmap: []align(std.heap.page_size_min) u8,
    owned_view: struct {
        bytes: []const u8,
        owner: *anyopaque,
        release: *const fn (*anyopaque) void,
        file_backed: bool,
        postings_loader: ?PostingsLoader = null,
        advise_random: ?*const fn (*anyopaque) void = null,
        discard_clean_pages: ?*const fn (*anyopaque) void = null,
    },
    artifact: @import("segment_source.zig").MappedArtifact,

    pub fn fromOwnedHeap(segment_bytes: []u8) SegmentData {
        return .{ .heap = segment_bytes };
    }

    pub fn fromMapped(segment_bytes: []align(std.heap.page_size_min) u8) SegmentData {
        return .{ .mmap = segment_bytes };
    }

    pub fn fromMappedArtifact(artifact: @import("segment_source.zig").MappedArtifact) SegmentData {
        return .{ .artifact = artifact };
    }

    pub fn fromNative(input_source: @import("segment_source.zig").Source) SegmentData {
        return .{ .native = input_source };
    }

    pub fn source(self: SegmentData) @import("segment_source.zig").Source {
        return switch (self) {
            .native => |value| value,
            else => .{ .contiguous = self.bytes() },
        };
    }

    pub fn len(self: SegmentData) usize {
        return @intCast(self.source().len());
    }

    pub fn initReader(self: SegmentData, allocator: Allocator) !segment_mod.SegmentReader {
        return switch (self) {
            .native => |value| segment_mod.SegmentReader.initSource(allocator, value),
            .mmap, .artifact => blk: {
                const env = @import("antfly_platform").env;
                var hints = false;
                if (builtin.os.tag == .linux) {
                    hints = env.getenvBoolDefault("ANTFLY_EXPERIMENT_MAPPED_TEXT_CRC", true);
                    if (builtin.is_test) hints = env.getenvBoolDefault("ANTFLY_BENCH_TEXT_CRC_HINTS", hints);
                }
                break :blk segment_mod.SegmentReader.initLocalMapping(allocator, self.bytes(), env.getenvBool("ANTFLY_EXPERIMENT_MAPPED_TEXT_PAGES"), hints);
            },
            else => segment_mod.SegmentReader.init(allocator, self.bytes()),
        };
    }

    pub fn bytes(self: SegmentData) []const u8 {
        return switch (self) {
            .native => unreachable, // Native consumers must use source() or initReader().
            .heap => |data| data,
            .mmap => |data| data,
            .owned_view => |view| view.bytes,
            .artifact => |artifact| artifact.bytes,
        };
    }

    pub fn isFileBacked(self: SegmentData) bool {
        return switch (self) {
            .heap => false,
            .owned_view => |view| view.file_backed,
            else => true,
        };
    }

    pub fn isMapped(self: SegmentData) bool {
        return switch (self) {
            .native, .heap => false,
            .mmap, .artifact => true,
            .owned_view => |view| view.file_backed,
        };
    }

    pub fn madviseAccessPattern(self: SegmentData) void {
        switch (self) {
            .native, .heap => {},
            .owned_view => |view| if (view.advise_random) |advise| advise(view.owner),
            .mmap => |data| adviseMappedRandom(data),
            .artifact => |artifact| adviseMappedRandom(artifact.bytes),
        }
    }

    pub fn madviseDiscardCleanPages(self: SegmentData) void {
        switch (self) {
            .native, .heap => {},
            .owned_view => |view| if (view.discard_clean_pages) |discard| discard(view.owner),
            .mmap => |data| adviseMappedDontNeed(data),
            .artifact => |artifact| adviseMappedDontNeed(artifact.bytes),
        }
    }

    pub fn deinit(self: *SegmentData, alloc: Allocator) void {
        switch (self.*) {
            .native => |*value| value.close(),
            .heap => |data| alloc.free(data),
            .artifact => |*artifact| artifact.deinit(),
            .mmap => |data| {
                if (builtin.os.tag != .freestanding) std.posix.munmap(data);
            },
            .owned_view => |view| view.release(view.owner),
        }
        self.* = undefined;
    }

    fn adviseMappedRandom(data: []align(std.heap.page_size_min) u8) void {
        switch (builtin.os.tag) {
            .linux, .emscripten, .driverkit, .ios, .maccatalyst, .macos, .tvos, .visionos, .watchos, .freebsd => adviseMapped(data, std.c.MADV.RANDOM),
            else => {},
        }
    }

    fn adviseMappedDontNeed(data: []align(std.heap.page_size_min) u8) void {
        switch (builtin.os.tag) {
            .linux, .emscripten, .driverkit, .ios, .maccatalyst, .macos, .tvos, .visionos, .watchos, .freebsd => adviseMapped(data, std.c.MADV.DONTNEED),
            else => {},
        }
    }

    fn adviseMapped(data: []align(std.heap.page_size_min) u8, advice: u32) void {
        std.posix.madvise(data.ptr, data.len, advice) catch {};
    }
};

/// Per-segment shared state, heap-allocated once per physical segment and
/// referenced by every snapshot generation that includes the segment.
/// Lifetime is reference-counted: each snapshot's `segments` slice owns one
/// reference per entry; the segment's resources are freed (and its retired
/// cleanup runs) when the last referencing snapshot releases. A held
/// snapshot therefore pins exactly the segments it can see — not whole
/// later generations, which is what the previous snapshot successor chain
/// pinned (under a merge storm that grew with churn rate × hold time, and a
/// leaked snapshot pinned every future generation).
const StoredKeyDirectory = struct {
    const Entry = struct {
        hash: u64,
        doc: u32,
    };

    entries: []Entry,
    reservation: ?resource_manager_mod.Reservation,
    alloc: Allocator,
    refs: std.atomic.Value(u32) = .init(2),

    fn release(self: *@This()) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        if (self.reservation) |*reservation| reservation.release();
        self.alloc.free(self.entries);
        self.alloc.destroy(self);
    }
};

const StoredKeyDirectoryFlight = struct {
    refs: std.atomic.Value(u32) = .init(1),
    ready: std.Io.Event = .unset,
    failure: ?anyerror = null,
    outcome: std.atomic.Value(Outcome) = .init(.pending),

    const Outcome = enum(u8) { pending, built, unavailable, interrupted, failed };

    fn release(self: *@This(), alloc: Allocator) void {
        if (self.refs.fetchSub(1, .acq_rel) == 1) alloc.destroy(self);
    }
};

pub const SegmentShared = struct {
    const MaskCoverage = std.atomic.Value(enum(u8) { unknown, sparse, covered });
    const deletion_writer_bit: u32 = 1 << 31;

    /// Private visibility state may borrow an immutable physical reader.
    /// On a fork's cell (private tombstones over a shared physical
    /// segment): the physical segment's owner entry, through which this cell
    /// holds one reference. Always the owner, never another fork, so
    /// repeated forks do not chain.
    physical_parent: ?*SegmentEntry = null,
    /// On a physical cell: the one owner entry its forks reference, made by
    /// the first fork and freed with this cell.
    owner: std.atomic.Value(?*SegmentEntry) = .init(null),

    ref_count: u32,
    /// Visibility cells and physical readers may have independent owners.
    allocator: Allocator,
    residency_mutex: std.atomic.Mutex = .unlocked,
    // Shared by all statement masks over this column directory. Serialize
    // only accounting publication with late manager attachment.
    membership_lock: std.atomic.Mutex = .unlocked,
    membership_manager: std.atomic.Value(?*resource_manager_mod.ResourceManager) = .init(null),
    standalone_membership_bytes: u64 = 0,
    standalone_membership_charge: ?resource_manager_mod.Reservation = null,
    text_ownership: @import("storage/text_ownership.zig").Cache = .{},
    stored_key_directory_lock: std.atomic.Mutex = .unlocked,
    stored_key_directories: [2]?*StoredKeyDirectory = @splat(null),
    stored_key_directory_flights: [2]?*StoredKeyDirectoryFlight = @splat(null),
    stored_key_directory_manager: ?*resource_manager_mod.ResourceManager = null,
    stored_key_directory_reclaimer: u64 = 0,
    // One process-level accounting owner per physical mapping. The manager
    // outlives all snapshots/forks sharing this segment, including query pins.
    residency_manager: ?*resource_manager_mod.ResourceManager = null,
    residency_accounted: u64 = 0,
    mapping_bytes: u64 = 0,

    /// Immutable streaming-column admission estimate; zero means uncomputed.
    typed_merge_estimate: @import("antfly_platform").atomic.Value(u64) = .init(0),
    // Includes deleted terms. All visibility masks share the same dictionary.
    inverted_term_count: @import("antfly_platform").atomic.Value(u64) = .init(std.math.maxInt(u64)),
    /// Conservative per-mapping residency state. The virtual mapping remains
    /// intact when this transitions to cold; only clean file-backed pages are
    /// advised away. A subsequent query marks the segment resident again.
    mapped_residency_state: std.atomic.Value(u8) = .init(mapped_residency_cold),
    last_mapped_access_ns: @import("antfly_platform").atomic.Value(u64) = .init(0),
    active_mapped_readers: std.atomic.Value(u32) = .init(0),
    /// Deletion bitmap shared by every snapshot referencing this segment.
    /// `deletion_lock` protects the bitmap's reallocatable containers. The
    /// high bit gates writers and the low bits count readers, avoiding an OS
    /// lock on the query hot path while preventing writer starvation.
    deleted: ?roaring.RoaringBitmap = null,
    /// Cardinality of `deleted`, published independently so every snapshot
    /// generation sharing this segment observes the same live count without
    /// reading roaring containers or taking the deletion lock.
    deleted_count: std.atomic.Value(u32) = .init(0),
    deletion_revision: AtomicU64 = .init(0),
    deletion_lock: std.atomic.Value(u32) = .init(0),
    // A single immutable mask per observed deletion generation. Readers
    // retain it under the deletion lease. The next mutation detaches the
    // cache reference without waiting for those statements to finish.
    statement_visibility: std.atomic.Value(?*SegmentShared) = .init(null),
    visibility_build: std.atomic.Mutex = .unlocked,
    visibility_admitted: std.atomic.Value(bool) = .init(false),
    visibility_reservation: ?resource_manager_mod.Reservation = null,
    // A cached mask borrows the physical data through its statement's
    // inventory. Independent users of the entry (a composed index or a
    // query-bound reader) must separately retain that data. Holding such
    // a reference on the cache itself would create an ownership cycle.
    // Physical column membership is immutable. Whether missing values
    // remain live belongs to this deletion mask, not the writer's latest.
    mask_coverage: []MaskCoverage = &.{},
    visibility_source: ?struct { cell: *SegmentShared, id: u64 } = null,

    /// Lazily populated physical column summaries plus an atomically
    /// maintained count of missing values that still belong to live
    /// documents. Segment admission records only the typed-column names;
    /// decoding is deferred until exact-sort admission asks about a concrete
    /// field. Status reads only summaries already published by that path.
    /// Deletion transitions preserve exact-sort safety.
    typed_doc_values_coverage: []TypedDocValuesFieldCoverage = &.{},
    /// Set when the segment is replaced/removed from the live index. Runs
    /// once the last reference dies, after resources are deinited.
    retired_cleanup: ?RetiredSegmentCleanup = null,
    /// The segment id `retired_cleanup` runs with: the retiring writer's.
    /// Entries sharing this cell carry their own writers' ids (a
    /// composition renames them), so whichever releases last cannot name
    /// the file.
    retired_cleanup_id: u64 = 0,

    fn observeResidency(self: *SegmentShared, manager: ?*resource_manager_mod.ResourceManager) void {
        while (!self.residency_mutex.tryLock()) spinOrYield();
        defer self.residency_mutex.unlock();
        if (manager) |owner| {
            if (self.residency_manager) |previous| std.debug.assert(previous == owner);
            self.residency_manager = owner;
        }
        if (self.residency_manager) |owner| owner.observeUsageWithHostCharge(.full_text_segment_residency, &self.residency_accounted, if (self.mapped_residency_state.load(.acquire) == mapped_residency_cold) 0 else self.mapping_bytes, 0);
    }

    fn noteMappedAccess(self: *SegmentShared) void {
        self.last_mapped_access_ns.store(platform_time.monotonicNs(), .release);
        const prior = self.mapped_residency_state.swap(mapped_residency_resident, .acq_rel);
        if (prior != mapped_residency_resident) self.observeResidency(null);
    }

    fn releaseVisibility(self: *SegmentShared) void {
        if (@atomicRmw(u32, &self.ref_count, .Sub, 1, .acq_rel) == 1)
            SegmentEntry.destroyShared(self.allocator, self);
    }

    fn invalidateVisibility(self: *SegmentShared) void {
        if (self.statement_visibility.swap(null, .acq_rel)) |cell| cell.releaseVisibility();
    }

    fn admitMemberships(self: *SegmentShared, manager: *resource_manager_mod.ResourceManager, control: query_mod.ExecutionControl) !void {
        if (self.membership_manager.load(.acquire) != null) return;
        while (!self.membership_lock.tryLock()) {
            try control.check();
            spinOrYield();
        }
        defer self.membership_lock.unlock();
        if (self.membership_manager.load(.acquire) != null) return;
        if (self.standalone_membership_bytes != 0)
            self.standalone_membership_charge = try manager.reserveWithoutReclaim(.full_text_statement_visibility, self.standalone_membership_bytes);
        self.membership_manager.store(manager, .release);
    }

    fn columnOwner(self: *SegmentShared) *SegmentShared {
        return if (self.visibility_source) |source| source.cell else self;
    }

    fn visibilityBytes(self: *const SegmentShared) u64 {
        const columns = if (self.visibility_source != null) self.mask_coverage.len else self.typed_doc_values_coverage.len;
        return @sizeOf(SegmentShared) + columns * @sizeOf(MaskCoverage) + if (self.deleted) |*mask| mask.cloneExactBytes() else @as(usize, 0);
    }

    fn retainVisibility(self: *SegmentShared, data: SegmentData, id: u64, control: query_mod.ExecutionControl, manager: ?*resource_manager_mod.ResourceManager) !*SegmentShared {
        if (manager) |owner| try self.columnOwner().admitMemberships(owner, control);
        try self.lockDeletionSharedWithControl(control);
        defer self.unlockDeletionShared();
        const cell = blk: {
            if (self.statement_visibility.load(.acquire)) |cached|
                if (manager == null or cached.visibility_admitted.load(.acquire)) break :blk cached;

            // Concurrent cold readers should reserve and copy this generation
            // only once. Admission under the segment lock cannot run reclaimers.
            while (!self.visibility_build.tryLock()) {
                try control.check();
                spinOrYield();
            }
            defer self.visibility_build.unlock();
            if (self.statement_visibility.load(.acquire)) |cached| {
                // A manager can attach after a standalone writer is opened.
                if (manager) |owner| if (cached.visibility_reservation == null) {
                    cached.visibility_reservation = try owner.reserveWithoutReclaim(.full_text_statement_visibility, cached.visibilityBytes());
                    cached.visibility_admitted.store(true, .release);
                };
                break :blk cached;
            }
            var charge: ?resource_manager_mod.Reservation = if (manager) |owner|
                try owner.reserveWithoutReclaim(.full_text_statement_visibility, self.visibilityBytes())
            else
                null;
            errdefer if (charge) |*reservation| reservation.release();
            const a = self.allocator;
            const candidate = try a.create(SegmentShared);
            SegmentEntry.initShared(a, candidate, data, &.{});
            errdefer SegmentEntry.destroyShared(a, candidate);
            candidate.mask_coverage = try a.alloc(MaskCoverage, self.columnOwner().typed_doc_values_coverage.len);
            @memset(candidate.mask_coverage, .init(.unknown));
            candidate.deletion_revision.raw = self.deletionRevision();
            candidate.visibility_source = self.visibility_source orelse .{ .cell = self, .id = id };
            if (self.deleted) |*mask| {
                candidate.deleted = try mask.cloneExact(a);
                // Live counts can be conservatively adjusted outside the
                // writer lease. Derive the exact count from the same mask.
                candidate.deleted_count.store(@intCast(mask.cardinality()), .monotonic);
            }
            try control.check();
            candidate.visibility_reservation = charge;
            candidate.visibility_admitted.store(charge != null, .monotonic);
            self.statement_visibility.store(candidate, .release);
            break :blk candidate;
        };
        _ = @atomicRmw(u32, &cell.ref_count, .Add, 1, .monotonic);
        return cell;
    }

    pub fn lockDeletionShared(self: *SegmentShared) void {
        while (true) {
            const state = self.deletion_lock.load(.acquire);
            if ((state & deletion_writer_bit) == 0 and state < deletion_writer_bit - 1) {
                if (self.deletion_lock.cmpxchgWeak(state, state + 1, .acquire, .monotonic) == null) return;
            }
            spinOrYield();
        }
    }

    fn tryLockDeletionShared(self: *SegmentShared) bool {
        const state = self.deletion_lock.load(.acquire);
        if ((state & deletion_writer_bit) != 0 or state >= deletion_writer_bit - 1) return false;
        return self.deletion_lock.cmpxchgStrong(state, state + 1, .acquire, .monotonic) == null;
    }

    pub fn lockDeletionSharedWithControl(self: *SegmentShared, control: query_mod.ExecutionControl) !void {
        while (true) {
            try control.check();
            if (self.tryLockDeletionShared()) return;
            spinOrYield();
        }
    }

    pub fn unlockDeletionShared(self: *SegmentShared) void {
        const previous = self.deletion_lock.fetchSub(1, .release);
        std.debug.assert((previous & ~deletion_writer_bit) > 0);
    }

    /// Single-threaded browser owners retain the full revision domain without
    /// requiring unsupported wasm32 i64 atomics. Native readers stay atomic.
    pub fn deletionRevision(self: *SegmentShared) u64 {
        if (comptime builtin.single_threaded) return self.deletion_revision.raw;
        return self.deletion_revision.load(.acquire);
    }

    fn lockDeletionExclusive(self: *SegmentShared) void {
        const previous = self.deletion_lock.fetchOr(deletion_writer_bit, .acq_rel);
        std.debug.assert((previous & deletion_writer_bit) == 0);
        while (self.deletion_lock.load(.acquire) != deletion_writer_bit) spinOrYield();
        self.invalidateVisibility();
        if (comptime builtin.single_threaded) {
            self.deletion_revision.raw +%= 1;
        } else {
            _ = self.deletion_revision.fetchAdd(1, .acq_rel);
        }
    }

    fn unlockDeletionExclusive(self: *SegmentShared) void {
        self.deletion_lock.store(0, .release);
    }
};

pub const TypedDocValuesCoverageStatus = enum {
    covered,
    missing_doc_values_section,
    malformed_doc_values_section,
    doc_values_kind_mismatch,
    sparse_live_doc_values,
    invalid_doc_value_doc_id,
    duplicate_doc_value_doc_id,
};

pub const TypedDocValuesFieldCoverage = struct {
    field: []const u8,
    value_type: ?typed_dv.ValueType = null,
    physical_status: TypedDocValuesCoverageStatus = .malformed_doc_values_section,
    /// Sparse columns retain whichever membership set is smaller. When true,
    /// membership_doc_ids contains missing IDs; otherwise it contains present
    /// IDs and absence from the bitmap means the document is missing a value.
    membership_doc_ids: ?roaring.RoaringBitmap = null,
    membership_is_missing: bool = true,
    membership_charge: ?resource_manager_mod.Reservation = null,
    missing_live_count: std.atomic.Value(u32) = .init(0),
    initialized: std.atomic.Value(bool) = .init(false),
    dense_numeric_navigation: std.atomic.Value(enum(u8) { unknown, sparse, dense }) = .init(.unknown),
    initialization_mutex: std.Io.Mutex = .init,

    fn lockInitialization(self: *TypedDocValuesFieldCoverage) void {
        // The winner can spend meaningful time validating and decompressing a
        // large column. Park concurrent request workers instead of repeatedly
        // yielding them for the duration of that scan.
        if (comptime builtin.os.tag == .freestanding) {
            self.initialization_mutex.lockUncancelable(.failing);
        } else {
            std.Io.Threaded.mutexLockUncancelable(&self.initialization_mutex);
        }
    }

    fn unlockInitialization(self: *TypedDocValuesFieldCoverage) void {
        if (comptime builtin.os.tag == .freestanding) {
            self.initialization_mutex.unlock(.failing);
        } else {
            std.Io.Threaded.mutexUnlock(&self.initialization_mutex);
        }
    }

    fn status(self: *const TypedDocValuesFieldCoverage) TypedDocValuesCoverageStatus {
        if (self.physical_status != .sparse_live_doc_values) return self.physical_status;
        return if (self.missing_live_count.load(.acquire) == 0) .covered else .sparse_live_doc_values;
    }

    pub fn deinit(self: *TypedDocValuesFieldCoverage) void {
        if (self.membership_doc_ids) |*membership| membership.deinit();
        if (self.membership_charge) |*charge| charge.release();
        self.* = undefined;
    }
};

pub const CoverageValidation = @import("coverage_validation.zig").CoverageValidation;

fn freeTypedDocValuesCoverage(alloc: Allocator, coverage: []TypedDocValuesFieldCoverage) void {
    for (coverage) |*field| field.deinit();
    if (coverage.len > 0) alloc.free(coverage);
}

fn buildTypedDocValuesCoverageMetadataAlloc(
    alloc: Allocator,
    reader: *const segment_mod.SegmentReader,
) ![]TypedDocValuesFieldCoverage {
    var field_count: usize = 0;
    for (reader.fields) |field| {
        for (field.sections) |section| {
            if (section.section_type == .typed_doc_values) {
                field_count += 1;
                break;
            }
        }
    }
    if (field_count == 0) return &.{};

    const coverage = try alloc.alloc(TypedDocValuesFieldCoverage, field_count);
    var initialized: usize = 0;
    errdefer {
        for (coverage[0..initialized]) |*field| field.deinit();
        alloc.free(coverage);
    }

    for (reader.fields) |field| {
        var has_typed_doc_values = false;
        for (field.sections) |section| {
            if (section.section_type == .typed_doc_values) {
                has_typed_doc_values = true;
                break;
            }
        }
        if (!has_typed_doc_values) continue;

        coverage[initialized] = .{
            .field = field.name,
        };
        initialized += 1;
    }
    std.debug.assert(initialized == coverage.len);
    stable_sort.sort(TypedDocValuesFieldCoverage, coverage, {}, struct {
        fn lessThan(_: void, left: TypedDocValuesFieldCoverage, right: TypedDocValuesFieldCoverage) bool {
            return std.mem.order(u8, left.field, right.field) == .lt;
        }
    }.lessThan);
    return coverage;
}

fn initializeTypedDocValuesFieldCoverage(
    alloc: Allocator,
    shared: *SegmentShared,
    reader: *const segment_mod.SegmentReader,
    coverage: *TypedDocValuesFieldCoverage,
    validation: ?CoverageValidation,
) !void {
    if (coverage.initialized.load(.acquire)) return;
    if (validation) |active| {
        if (active.join_initialization and active.cancellation == null and active.execution_deadline_ns == null and active.worker_stop == null)
            coverage.lockInitialization()
        else
            try active.acquireProof(&coverage.initialization_mutex);
    } else {
        coverage.lockInitialization();
    }
    defer coverage.unlockInitialization();
    if (coverage.initialized.load(.acquire)) return;
    if (validation) |active| try active.checkActive();

    var typed_reader = (reader.typedDocValuesScoped(alloc, coverage.field) catch |err| switch (err) {
        error.InvalidData, error.InvalidSegment, error.CrcMismatch => {
            if (validation) |active| try active.checkActive();
            coverage.physical_status = .malformed_doc_values_section;
            coverage.initialized.store(true, .release);
            return;
        },
        else => return err,
    }) orelse {
        if (validation) |active| try active.checkActive();
        coverage.physical_status = .missing_doc_values_section;
        coverage.initialized.store(true, .release);
        return;
    };
    defer typed_reader.deinit();
    const value_type = typed_reader.value_type;

    var present = try std.DynamicBitSetUnmanaged.initEmpty(alloc, reader.doc_count);
    defer present.deinit(alloc);
    var structural_status: TypedDocValuesCoverageStatus = .covered;
    chunks: for (0..typed_reader.num_chunks) |chunk_idx| {
        if (validation) |active| try active.checkActive();
        const doc_ids = typed_reader.readValidatedChunkDocIds(@intCast(chunk_idx)) catch |err| switch (err) {
            error.InvalidData, error.InvalidSegment, error.CorruptInput, error.CrcMismatch => {
                structural_status = .malformed_doc_values_section;
                break :chunks;
            },
            // A failed range read describes this request, not the immutable column.
            else => return err,
        };
        defer alloc.free(doc_ids);
        for (doc_ids, 0..) |doc_id, doc_idx| {
            if ((doc_idx & 1023) == 0) if (validation) |active| try active.checkActive();
            if (doc_id >= reader.doc_count) {
                structural_status = .invalid_doc_value_doc_id;
                break :chunks;
            }
            if (present.isSet(doc_id)) {
                structural_status = .duplicate_doc_value_doc_id;
                break :chunks;
            }
            present.set(doc_id);
        }
    }
    if (structural_status != .covered) {
        if (validation) |active| try active.checkActive();
        coverage.value_type = value_type;
        coverage.physical_status = structural_status;
        coverage.initialized.store(true, .release);
        return;
    }

    const present_count: u32 = @intCast(present.count());
    const missing_count = reader.doc_count - present_count;
    if (missing_count == 0) {
        if (validation) |active| try active.checkActive();
        coverage.value_type = value_type;
        coverage.physical_status = .covered;
        coverage.initialized.store(true, .release);
        return;
    }

    const retain_missing = missing_count <= present_count;
    var membership = roaring.RoaringBitmap.init(shared.allocator);
    errdefer membership.deinit();
    for (0..reader.doc_count) |doc_id| {
        if ((doc_id & 1023) == 0) if (validation) |active| try active.checkActive();
        if (present.isSet(doc_id) != retain_missing) try membership.add(@intCast(doc_id));
    }
    const membership_bytes = membership.containerCapacityBytes();
    // Decoding immutable segment bytes must not block deletes. Synchronize
    // only the small publication window: a deletion that completed during the
    // scan is included in the initial count, while one that starts afterward
    // observes initialized=true and updates the published membership.
    if (validation) |active| try active.checkActive();
    if (validation) |active| {
        try active.acquireWith(shared, SegmentShared.tryLockDeletionShared);
    } else {
        shared.lockDeletionShared();
    }
    defer shared.unlockDeletionShared();
    while (!shared.membership_lock.tryLock()) {
        if (validation) |active| try active.checkActive();
        spinOrYield();
    }
    {
        defer shared.membership_lock.unlock();
        if (shared.membership_manager.load(.acquire)) |manager| {
            coverage.membership_charge = try manager.reserveWithoutReclaim(.full_text_statement_visibility, membership_bytes);
        } else shared.standalone_membership_bytes += membership_bytes;
    }
    coverage.value_type = value_type;
    coverage.membership_doc_ids = membership;
    coverage.membership_is_missing = retain_missing;
    coverage.physical_status = .sparse_live_doc_values;
    coverage.missing_live_count.store(missingLiveCount(coverage, reader.doc_count, if (shared.deleted) |*deleted| deleted else null), .monotonic);
    coverage.initialized.store(true, .release);
}

fn missingLiveCount(
    coverage: *const TypedDocValuesFieldCoverage,
    doc_count: u32,
    deleted: ?*const roaring.RoaringBitmap,
) u32 {
    const membership = &(coverage.membership_doc_ids orelse return 0);
    const removed = if (deleted) |mask| membership.intersectionCardinality(mask) else 0;
    const live: u32 = @intCast(membership.cardinality() - removed);
    if (coverage.membership_is_missing) return live;
    const deleted_count: u32 = if (deleted) |bitmap| @intCast(bitmap.cardinality()) else 0;
    return (doc_count -| deleted_count) -| live;
}

fn coverageDocIsMissing(coverage: *const TypedDocValuesFieldCoverage, doc_id: u32) bool {
    if (!coverage.initialized.load(.acquire) or coverage.physical_status != .sparse_live_doc_values) return false;
    const membership = &(coverage.membership_doc_ids orelse return false);
    const contains = membership.contains(doc_id);
    return if (coverage.membership_is_missing) contains else !contains;
}

fn updateMissingLiveCountsForDeletedDocs(shared: *SegmentShared, doc_ids: []const u32, deleting: bool) void {
    for (shared.typed_doc_values_coverage) |*coverage| {
        for (doc_ids) |doc_id| {
            if (!coverageDocIsMissing(coverage, doc_id)) continue;
            if (deleting) {
                const previous = coverage.missing_live_count.fetchSub(1, .acq_rel);
                std.debug.assert(previous > 0);
            } else {
                _ = coverage.missing_live_count.fetchAdd(1, .acq_rel);
            }
        }
    }
}

fn publishReplacementMissingLiveCounts(
    shared: *SegmentShared,
    doc_count: u32,
    deleted: ?*const roaring.RoaringBitmap,
    publish_increases: bool,
    /// Counts computed for `deleted` ahead of time, by coverage position;
    /// null where a coverage was not initialized then.
    precomputed: []const ?u32,
) void {
    for (shared.typed_doc_values_coverage, 0..) |*coverage, i| {
        if (!coverage.initialized.load(.acquire) or coverage.physical_status != .sparse_live_doc_values) continue;
        const known: ?u32 = if (i < precomputed.len) precomputed[i] else null;
        const replacement = known orelse missingLiveCount(coverage, doc_count, deleted);
        const current = coverage.missing_live_count.load(.acquire);
        if ((publish_increases and replacement > current) or (!publish_increases and replacement <= current)) {
            coverage.missing_live_count.store(replacement, .release);
        }
    }
}

/// Level-0 segment ids (`persistent.zig` `l0SegmentId`) carry the high bit
/// and never advance the writer's segment id counter.
pub fn isLevel0SegmentId(seg_id: u64) bool {
    return seg_id & (@as(u64, 1) << 63) != 0;
}

pub const SegmentEntry = struct {
    id: u64,
    // Exclusive global document end in this snapshot's physical order.
    // Shared readers, tombstones and document ordinals do not own this offset.
    doc_end: u64 = 0,
    data: SegmentData,
    reader: SegmentView,
    // Local readers cache only section sizes at admission. A range reader
    // stays cold until a request explicitly needs its metadata.
    layout_bytes: ?segment_mod.SegmentLayoutStats = null,
    shared: *SegmentShared,
    // Query-bound native readers borrow the same physical segment pin but own
    // their decoder/navigation state and capability-bound source separately.
    query_base_reader: ?SegmentView = null,
    query_source: ?SegmentSource = null,
    query_ordinal: ?usize = null,
    // Guarded by the query facade's bound_mu. Legacy pointer readers remain
    // pinned; lease readers can release their decoder/source between segments.
    query_users: usize = 0,
    query_stable: bool = false,
    query_age: u64 = 0,

    pub fn typedMergeWorkingSetBytes(self: *const SegmentEntry) !u64 {
        const cached = self.shared.typed_merge_estimate.load(.acquire);
        if (cached != 0) return cached - 1;
        const bytes = try self.reader.typedMergeWorkingSetBytes();
        self.shared.typed_merge_estimate.store(try std.math.add(u64, bytes, 1), .release);
        return bytes;
    }

    fn initShared(alloc: Allocator, shared: *SegmentShared, data: SegmentData, coverage: []TypedDocValuesFieldCoverage) void {
        shared.* = .{ .allocator = alloc, .ref_count = 1, .typed_doc_values_coverage = coverage };
        if (data.isMapped()) {
            // Opening a segment reads headers and dictionaries. Count the
            // whole mapping conservatively until the owner advises it cold.
            shared.mapping_bytes = @intCast(data.bytes().len);
            shared.mapped_residency_state.store(mapped_residency_resident, .release);
        }
    }

    fn createShared(alloc: Allocator, data: SegmentData, reader: *const segment_mod.SegmentReader) !*SegmentShared {
        const coverage = try buildTypedDocValuesCoverageMetadataAlloc(alloc, reader);
        errdefer freeTypedDocValuesCoverage(alloc, coverage);
        const shared = try alloc.create(SegmentShared);
        initShared(alloc, shared, data, coverage);
        return shared;
    }

    fn destroyShared(alloc: Allocator, shared: *SegmentShared) void {
        var charge = shared.visibility_reservation;
        defer if (charge) |*reservation| reservation.release();
        shared.invalidateVisibility();
        shared.text_ownership.deinit();
        if (shared.stored_key_directory_manager) |manager| manager.unregisterReclaimer(shared.stored_key_directory_reclaimer);
        for (shared.stored_key_directories) |slot| {
            if (slot) |directory| directory.release();
        }
        if (shared.residency_manager) |manager| manager.observeUsageWithHostCharge(.full_text_segment_residency, &shared.residency_accounted, 0, 0);
        if (shared.deleted) |*deleted| deleted.deinit();
        alloc.free(shared.mask_coverage);
        freeTypedDocValuesCoverage(alloc, shared.typed_doc_values_coverage);
        if (shared.standalone_membership_charge) |*membership| membership.release();
        alloc.destroy(shared);
    }

    pub fn noteAccess(self: *const SegmentEntry) void {
        if (self.data.isMapped()) self.physicalShared().noteMappedAccess();
    }

    pub fn beginAccess(self: *const SegmentEntry) void {
        if (!self.data.isMapped()) return;
        _ = self.physicalShared().active_mapped_readers.fetchAdd(1, .acq_rel);
        self.physicalShared().noteMappedAccess();
    }

    pub fn endAccess(self: *const SegmentEntry) void {
        if (!self.data.isMapped()) return;
        _ = self.physicalShared().active_mapped_readers.fetchSub(1, .acq_rel);
    }

    /// Composition shares physical immutable state, never another execution's
    /// capability or its private decoder/cache allocations.
    fn physical(self: SegmentEntry) SegmentEntry {
        var result = self;
        if (self.query_base_reader) |base| result.reader = base;
        result.query_base_reader = null;
        result.query_source = null;
        result.query_ordinal = null;
        result.query_users = 0;
        result.query_stable = false;
        result.query_age = 0;
        return result;
    }

    fn retain(self: *const SegmentEntry) void {
        if (self.shared.visibility_source) |source|
            _ = @atomicRmw(u32, &source.cell.ref_count, .Add, 1, .monotonic);
        _ = @atomicRmw(u32, &self.shared.ref_count, .Add, 1, .monotonic);
    }

    /// Drop one reference. The final release deinits the segment's
    /// resources, runs its retired cleanup (if any), and destroys the
    /// shared cell.
    fn releaseRef(self: *SegmentEntry) void {
        if (self.query_base_reader) |base| {
            self.reader.deinit();
            self.query_source.?.close();
            self.reader = base;
            self.query_base_reader = null;
            self.query_source = null;
        }
        if (self.shared.visibility_source) |source| {
            var owner = self.*;
            owner.shared = source.cell;
            owner.id = source.id;
            self.shared.releaseVisibility();
            owner.releaseRef();
            return;
        }
        if (@atomicRmw(u32, &self.shared.ref_count, .Sub, 1, .acq_rel) != 1) return;
        const alloc = self.shared.allocator;
        const seg_id = self.shared.retired_cleanup_id;
        const cleanup = self.shared.retired_cleanup;
        if (self.shared.physical_parent) |parent| {
            // A fork's own cell goes; its reference on the physical segment
            // is released through the owner, whose final release frees the
            // segment, the owner and runs any retirement cleanup.
            destroyShared(alloc, self.shared);
            parent.releaseRef();
            return;
        }
        const owner = self.shared.owner.load(.acquire);
        self.data.madviseDiscardCleanPages();
        self.reader.deinit();
        self.data.deinit(alloc);
        destroyShared(alloc, self.shared);
        // `self` may be the owner: nothing below reads it.
        if (owner) |entry| alloc.destroy(entry);
        if (cleanup) |c| c.run(seg_id);
    }

    /// The cell holding this segment's physical data: its own, or its
    /// owner's when this entry is a fork.
    pub fn physicalShared(self: *const SegmentEntry) *SegmentShared {
        const base = if (self.shared.visibility_source) |source| source.cell else self.shared;
        return if (base.physical_parent) |owner| owner.shared else base;
    }

    /// The owner entry forks of this segment reference, made once per
    /// physical segment from the physical cell's allocator, which frees it.
    /// It takes no reference itself: each fork's cell holds one on the
    /// physical cell through it.
    fn physicalOwner(self: *const SegmentEntry) !*SegmentEntry {
        const cell = self.physicalShared();
        if (cell.owner.load(.acquire)) |owner| return owner;
        const alloc = cell.allocator;
        const owner = try alloc.create(SegmentEntry);
        // Query-bound reader state belongs to the entry that bound it.
        owner.* = self.physical();
        owner.shared = cell;
        if (cell.owner.cmpxchgStrong(null, owner, .acq_rel, .acquire)) |winner| {
            alloc.destroy(owner);
            return winner.?;
        }
        return owner;
    }

    /// Number of live (non-deleted) documents.
    pub fn liveDocCount(self: *const SegmentEntry) u32 {
        return self.reader.doc_count -| self.shared.deleted_count.load(.acquire);
    }

    pub const TypedDocValuesCoverage = struct {
        status: TypedDocValuesCoverageStatus,
        value_type: ?typed_dv.ValueType,
    };

    pub const CachedTypedDocValuesCoverage = union(enum) {
        /// The segment metadata contains no typed-doc-values column for the
        /// requested field.
        missing,
        /// The column exists but no query has paid to validate it yet.
        uninitialized,
        initialized: TypedDocValuesCoverage,
    };

    // The inventory owner keeps the original column directory alive. Cache
    // only one tri-state byte per field on each immutable visibility cell.
    // The metadata-only path must never walk a membership bitmap.
    fn columnStatus(self: *const SegmentEntry, index: usize, coverage: *const TypedDocValuesFieldCoverage, compute: bool) ?TypedDocValuesCoverageStatus {
        if (self.shared.visibility_source == null or coverage.physical_status != .sparse_live_doc_values)
            return coverage.status();
        const slot = &self.shared.mask_coverage[index];
        switch (slot.load(.acquire)) {
            .covered => return .covered,
            .sparse => return .sparse_live_doc_values,
            .unknown => if (!compute) return null,
        }
        const deleted = if (self.shared.deleted) |*mask| mask else null;
        const missing = missingLiveCount(coverage, self.reader.doc_count, deleted);
        slot.store(if (missing == 0) .covered else .sparse, .release);
        return if (missing == 0) .covered else .sparse_live_doc_values;
    }

    /// Inspect the cheap per-segment metadata and any already-published
    /// summary without initiating column decoding. Status and query-builder
    /// paths use this to remain bounded independently of document count.
    pub fn cachedTypedDocValuesCoverage(self: *const SegmentEntry, field: []const u8) CachedTypedDocValuesCoverage {
        var low: usize = 0;
        const owner = self.shared.columnOwner();
        var high = owner.typed_doc_values_coverage.len;
        while (low < high) {
            const mid = low + (high - low) / 2;
            const coverage = &owner.typed_doc_values_coverage[mid];
            switch (std.mem.order(u8, coverage.field, field)) {
                .lt => low = mid + 1,
                .gt => high = mid,
                .eq => {
                    if (!coverage.initialized.load(.acquire)) return .uninitialized;
                    return .{ .initialized = .{
                        .status = self.columnStatus(mid, coverage, false) orelse return .uninitialized,
                        .value_type = coverage.value_type,
                    } };
                },
            }
        }
        return .missing;
    }

    /// Return coverage for a physical typed-doc-values column. The first call
    /// for a concrete field validates and caches its compact membership;
    /// subsequent calls read only the cached summary. Missing columns are
    /// represented by null.
    pub fn typedDocValuesCoverage(self: *const SegmentEntry, field: []const u8) !?TypedDocValuesCoverage {
        return self.typedDocValuesCoverageWithValidation(field, null);
    }

    pub fn typedDocValuesCoverageWithValidation(
        self: *const SegmentEntry,
        field: []const u8,
        validation: ?CoverageValidation,
    ) !?TypedDocValuesCoverage {
        var low: usize = 0;
        const owner = self.shared.columnOwner();
        var high = owner.typed_doc_values_coverage.len;
        while (low < high) {
            const mid = low + (high - low) / 2;
            const coverage = &owner.typed_doc_values_coverage[mid];
            switch (std.mem.order(u8, coverage.field, field)) {
                .lt => low = mid + 1,
                .gt => high = mid,
                .eq => {
                    if (!coverage.initialized.load(.acquire)) {
                        // Lazy validation can touch every page in this one
                        // column. Pin and account the mapping exactly like a
                        // query reader while the first-use scan runs.
                        self.beginAccess();
                        defer self.endAccess();
                        try initializeTypedDocValuesFieldCoverage(self.reader.encoded().alloc, owner, self.reader.encoded(), coverage, validation);
                    }
                    if (validation) |active| try active.checkActive();
                    const status = self.columnStatus(mid, coverage, true).?;
                    if (validation) |active| try active.checkActive();
                    return .{ .status = status, .value_type = coverage.value_type };
                },
            }
        }
        return null;
    }

    /// Prove physical density once for this immutable column. A cold source
    /// requiring a whole-column checksum can become eligible on a later read.
    pub fn hasDenseNumericNavigation(self: *const SegmentEntry, field: []const u8, control: query_mod.ExecutionControl) !bool {
        return self.denseNumericNavigation(field, control, false);
    }

    /// Broad scans already need the column, so they may authenticate a
    /// contiguous section before inspecting its directory.
    pub fn hasDenseNumericScanNavigation(self: *const SegmentEntry, field: []const u8, control: query_mod.ExecutionControl) !bool {
        return self.denseNumericNavigation(field, control, true);
    }

    fn denseNumericNavigation(self: *const SegmentEntry, field: []const u8, control: query_mod.ExecutionControl, allow_checksum: bool) !bool {
        var low: usize = 0;
        const owner = self.shared.columnOwner();
        var high = owner.typed_doc_values_coverage.len;
        while (low < high) {
            const mid = low + (high - low) / 2;
            const coverage = &owner.typed_doc_values_coverage[mid];
            switch (std.mem.order(u8, coverage.field, field)) {
                .lt => low = mid + 1,
                .gt => high = mid,
                .eq => {
                    switch (coverage.dense_numeric_navigation.load(.acquire)) {
                        .dense => return true,
                        .sparse => return false,
                        .unknown => {},
                    }
                    if ((!allow_checksum or control.cancellation != null or control.deadline_ns != null) and
                        !self.reader.hasCheapTypedNavigation(field)) return false;
                    const dense = try self.checkDenseNumericNavigation(field, control);
                    coverage.dense_numeric_navigation.store(if (dense) .dense else .sparse, .release);
                    return dense;
                },
            }
        }
        return false;
    }

    fn checkDenseNumericNavigation(self: *const SegmentEntry, field: []const u8, control: query_mod.ExecutionControl) !bool {
        var typed = (try self.reader.typedDocValuesScoped(self.reader.encoded().alloc, field)) orelse return false;
        defer typed.deinit();
        if (typed.value_type != .numeric_val) return false;
        var next: u64 = 0;
        for (0..typed.num_chunks) |chunk| {
            try control.check();
            const info = typed.chunkInfo(@intCast(chunk)) orelse return false;
            if (info.count == 0 or info.first != next) return false;
            next += info.count;
            if (next != @as(u64, info.last) + 1 or next > self.reader.doc_count) return false;
        }
        return next == self.reader.doc_count;
    }

    pub const DeletionSummary = struct {
        count: u32,
        has_deletions: bool,
    };

    pub fn deletionSummary(self: *const SegmentEntry) DeletionSummary {
        const count = self.shared.deleted_count.load(.acquire);
        return .{ .count = count, .has_deletions = count != 0 };
    }

    pub fn cloneDeleted(self: *const SegmentEntry, alloc: Allocator) !?roaring.RoaringBitmap {
        return (try self.cloneDeletedState(alloc)).bitmap;
    }

    pub const DeletedState = struct {
        bitmap: ?roaring.RoaringBitmap,
        count: u32,
    };

    /// Clone the tombstone bitmap and sample its independently-published count
    /// under one deletion read lease. Merge callers additionally serialize
    /// mutations with the index apply lock, making this a coherent source pair
    /// that can later be validated with an O(1) count comparison.
    pub fn cloneDeletedState(self: *const SegmentEntry, alloc: Allocator) !DeletedState {
        self.shared.lockDeletionShared();
        defer self.shared.unlockDeletionShared();
        return .{
            .bitmap = if (self.shared.deleted) |*deleted| try deleted.clone(alloc) else null,
            .count = self.shared.deleted_count.load(.acquire),
        };
    }

    pub fn layoutBytes(self: *const SegmentEntry) segment_mod.SegmentLayoutStats {
        return self.layout_bytes orelse self.reader.encoded().layoutBytes();
    }

    pub fn layoutStats(self: *const SegmentEntry, detailed_inverted: bool) segment_mod.SegmentLayoutStats {
        const reader = self.reader.encoded();
        if (detailed_inverted) return reader.layoutStatsWithInvertedDetails(true);
        // Range reads may fail transiently. Do not cache a partial result
        // from a request-bound source on the shared physical reader.
        var layout = self.layout_bytes orelse return reader.layoutStats();
        if (layout.inverted_text_bytes == 0) return layout;
        const count = &self.physicalShared().inverted_term_count;
        const cached = count.load(.acquire);
        if (cached == std.math.maxInt(u64)) {
            const measured = reader.layoutStats();
            count.store(measured.inverted_term_count, .release);
            return measured;
        }
        layout.inverted_term_count = cached;
        return layout;
    }

    fn admissionLayoutBytes(data: SegmentData, reader: *const SegmentReader) ?segment_mod.SegmentLayoutStats {
        if (data == .native and data.native == .ranges) return null;
        return reader.layoutBytes();
    }
};

pub const ReplacementSegmentData = struct {
    id: u64,
    data: SegmentData,
    /// An admitted reader created from `data` with the writer allocator.
    /// Preparation consumes and clears this reader even if it later fails;
    /// data ownership still transfers only on publication. This lets remote
    /// owners admit metadata in bounded parallel jobs before the writer lock.
    prepared_reader: ?SegmentReader = null,
    /// Optional tombstones to install in the same snapshot publication as
    /// the replacement data. The caller retains ownership; IndexWriter clones
    /// the bitmap into the replacement SegmentShared cell.
    deleted: ?*const roaring.RoaringBitmap = null,
    /// Like `deleted`, but moved into the cell instead of cloned (allocated
    /// with the writer allocator). Publication clears it; an unpublished
    /// replacement still owns it.
    deleted_owned: ?roaring.RoaringBitmap = null,
};
/// A kept segment's replacement tombstones, published with a segment
/// replacement (`IndexWriter.prepareSegmentsAgainst`). The bitmap is moved
/// into the replacement snapshot's private cell for the segment.
pub const KeptDeletion = struct {
    id: u64,
    bitmap: ?roaring.RoaringBitmap,

    pub fn deinit(self: *KeptDeletion) void {
        if (self.bitmap) |*bitmap| bitmap.deinit();
        self.bitmap = null;
    }
};

/// Undoes an unpublished fork (`buildSegmentReplacement`): its private cell
/// and the parent entry, which took no reference yet.
fn destroyFork(alloc: Allocator, seg: *SegmentEntry, previous: *SegmentShared) void {
    SegmentEntry.destroyShared(alloc, seg.shared);
    seg.shared = previous;
}

pub const RetiredSegmentCleanup = struct {
    ptr: *anyopaque,
    delete: *const fn (ptr: *anyopaque, seg_id: u64) void,
    /// Reservation precedes the durable commit. Each published slot
    /// transfers to a final release, and an aborted plan returns its slots.
    reserve: ?*const fn (*anyopaque, usize) anyerror!void = null,
    cancel: ?*const fn (*anyopaque, usize) void = null,
    retain_context: ?*const fn (ptr: *anyopaque) void = null,
    release_context: ?*const fn (ptr: *anyopaque) void = null,

    fn retained(self: RetiredSegmentCleanup) RetiredSegmentCleanup {
        std.debug.assert((self.retain_context == null) == (self.release_context == null));
        if (self.retain_context) |retain_context| retain_context(self.ptr);
        return self;
    }

    fn run(self: RetiredSegmentCleanup, seg_id: u64) void {
        self.delete(self.ptr, seg_id);
        if (self.release_context) |release_context| release_context(self.ptr);
    }
};

const LiveDocCollector = struct {
    base: *scorer_mod.TopKCollector,
    deleted: ?*const roaring.RoaringBitmap = null,
    doc_offset: u32,

    pub fn topKLimit(self: *const LiveDocCollector) u32 {
        return self.base.topKLimit();
    }

    pub fn minCompetitiveScore(self: *const LiveDocCollector) f32 {
        return self.base.minCompetitiveScore();
    }

    pub fn worstCompetitiveDocId(self: *const LiveDocCollector) ?u32 {
        return self.base.worstCompetitiveDocId();
    }

    pub fn markLowerBound(self: *LiveDocCollector) void {
        self.base.markLowerBound();
    }

    pub fn collect(self: *LiveDocCollector, hit: scorer_mod.ScoredHit) !void {
        if (self.deleted) |deleted| {
            if (deleted.contains(hit.doc_id - self.doc_offset)) return;
        }
        try self.base.collect(hit);
    }
};

/// Cache key for `IndexSnapshot.termDocFreq`. Stores `field` and `term` in a
/// single owned allocation: `[field bytes][term bytes]`, with `field_len`
/// telling us where the split is. This lets us compare with borrowed
/// (field, term) inputs via `getOrPutAdapted` without allocating on hits.
const TermDocFreqKey = struct {
    storage: []const u8,
    field_len: u32,

    fn fieldBytes(self: TermDocFreqKey) []const u8 {
        return self.storage[0..self.field_len];
    }

    fn termBytes(self: TermDocFreqKey) []const u8 {
        return self.storage[self.field_len..];
    }
};

const TermDocFreqAdapted = struct {
    field: []const u8,
    term: []const u8,
};

const TermDocFreqStoredCtx = struct {
    pub fn hash(_: TermDocFreqStoredCtx, k: TermDocFreqKey) u64 {
        var h = std.hash.Wyhash.init(0);
        h.update(k.fieldBytes());
        h.update(&[_]u8{0});
        h.update(k.termBytes());
        return h.final();
    }
    pub fn eql(_: TermDocFreqStoredCtx, a: TermDocFreqKey, b: TermDocFreqKey) bool {
        if (a.field_len != b.field_len) return false;
        return std.mem.eql(u8, a.storage, b.storage);
    }
};

const TermDocFreqAdaptedCtx = struct {
    pub fn hash(_: TermDocFreqAdaptedCtx, k: TermDocFreqAdapted) u64 {
        var h = std.hash.Wyhash.init(0);
        h.update(k.field);
        h.update(&[_]u8{0});
        h.update(k.term);
        return h.final();
    }
    pub fn eql(_: TermDocFreqAdaptedCtx, a: TermDocFreqAdapted, b: TermDocFreqKey) bool {
        if (b.field_len != a.field.len) return false;
        return std.mem.eql(u8, b.fieldBytes(), a.field) and
            std.mem.eql(u8, b.termBytes(), a.term);
    }
};

const TermDocFreqCache = std.HashMapUnmanaged(
    TermDocFreqKey,
    u32,
    TermDocFreqStoredCtx,
    std.hash_map.default_max_load_percentage,
);
const max_term_doc_freq_cache_entries: usize = 4096;
const max_term_doc_freq_cache_key_bytes: usize = 256 * 1024;

const BM25BoundTableKey = struct {
    avg_doc_len_bits: u32,
    k1_bits: u32,
    b_bits: u32,
};

const BM25BoundTableCache = std.AutoHashMapUnmanaged(BM25BoundTableKey, *inverted.BM25BoundTable);
const max_bm25_bound_tables_per_snapshot: usize = 4;

/// Snapshot-owned scalar membership only; no query reader or capability is
/// retained. Both entry count and cloned physical storage have hard ceilings.
const GraphOrdinalNavigation = struct {
    const Entry = struct { ordinal: u32, doc: u32 };
    entries: []Entry,
    refs: std.atomic.Value(usize) = .init(1),
    owner: *GraphPredicateCache,
    alloc: Allocator,
    reservation: resource_manager_mod.Reservation,

    fn ownedBytes(self: *const GraphOrdinalNavigation) usize {
        return self.entries.len * @sizeOf(Entry) + @sizeOf(GraphOrdinalNavigation);
    }

    fn release(self: *@This()) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        const owner = self.owner;
        const bytes = self.ownedBytes();
        const alloc = self.alloc;
        var reservation = self.reservation;
        alloc.free(self.entries);
        alloc.destroy(self);
        _ = owner.resident_bytes.fetchSub(bytes, .acq_rel);
        reservation.release();
    }
};

pub fn scopedGraphMembership(a: Allocator, left: *const roaring.RoaringBitmap, right: *const roaring.RoaringBitmap, control: query_mod.ExecutionControl) !roaring.RoaringBitmap {
    try control.check();
    var result = roaring.RoaringBitmap.init(a);
    errdefer result.deinit();
    const smaller, const larger = if (left.cardinality() <= right.cardinality()) .{ left, right } else .{ right, left };
    var rows = smaller.iterator();
    while (rows.next()) |doc| {
        try control.check();
        if (larger.contains(doc)) try result.add(doc);
    }
    return result;
}

pub const GraphPredicateCache = struct {
    pub const max_bytes: usize = 64 * 1024 * 1024;
    const Entry = struct {
        key: []u8,
        rows: roaring.RoaringBitmap,
        bytes: usize,
        refs: std.atomic.Value(usize) = .init(1),
        owner: *GraphPredicateCache,
        alloc: Allocator,
        reservation: resource_manager_mod.Reservation,

        fn release(self: *@This()) void {
            if (self.refs.fetchSub(1, .acq_rel) != 1) return;
            const owner = self.owner;
            const bytes = self.bytes;
            const a = self.alloc;
            var reservation = self.reservation;
            a.free(self.key);
            self.rows.deinit();
            a.destroy(self);
            _ = owner.resident_bytes.fetchSub(bytes, .acq_rel);
            reservation.release();
        }
    };
    entries: [16]?*Entry = @splat(null),
    ordinal_navigation: ?*GraphOrdinalNavigation = null,
    bytes: usize = 0,
    // Includes builders and evicted entries still pinned by readers.
    resident_bytes: std.atomic.Value(usize) = .init(0),
    cursor: usize = 0,
    hits: usize = 0,
    misses: usize = 0,
    mutex: std.atomic.Mutex = .unlocked,
    flights: [8]std.atomic.Mutex = @splat(.unlocked),
    // The process owner outlives every snapshot reservation and reclaimer.
    manager: std.atomic.Value(?*resource_manager_mod.ResourceManager) = .init(null),
    reclaimer_id: u64 = 0,

    fn attachManager(self: *@This(), manager: ?*resource_manager_mod.ResourceManager) void {
        const owner = manager orelse return;
        _ = self.manager.cmpxchgStrong(null, owner, .acq_rel, .acquire);
    }
    fn ensureReclaimer(self: *@This(), manager: *resource_manager_mod.ResourceManager) bool {
        if (!self.mutex.tryLock()) return false;
        defer self.mutex.unlock();
        if (self.reclaimer_id == 0) self.reclaimer_id = manager.registerReclaimer(.graph_predicate_cache, self, reclaim) catch return false;
        return true;
    }
    fn reclaim(raw: *anyopaque, target: u64) u64 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        var freed: u64 = 0;
        for (0..self.entries.len) |_| {
            if (freed >= target or !self.mutex.tryLock()) break;
            const retired = blk: {
                defer self.mutex.unlock();
                for (self.entries, 0..) |entry, i| if (entry) |value| {
                    // Removing a pinned entry cannot release physical bytes.
                    if (value.refs.load(.acquire) != 1) continue;
                    break :blk self.remove(i);
                };
                break :blk null;
            };
            const entry = retired orelse break;
            const bytes = entry.bytes;
            entry.release();
            freed += bytes;
        }
        if (freed < target and self.mutex.tryLock()) {
            const retired = if (self.ordinal_navigation) |navigation| unused: {
                if (navigation.refs.load(.acquire) != 1) break :unused null;
                self.ordinal_navigation = null;
                break :unused navigation;
            } else null;
            self.mutex.unlock();
            if (retired) |navigation| {
                freed += navigation.ownedBytes();
                navigation.release();
            }
        }
        return freed;
    }

    fn acquireOrdinalNavigation(self: *@This()) ?*GraphOrdinalNavigation {
        if (!self.mutex.tryLock()) return null;
        defer self.mutex.unlock();
        const navigation = self.ordinal_navigation orelse return null;
        _ = navigation.refs.fetchAdd(1, .monotonic);
        return navigation;
    }

    pub fn lockFlight(self: *@This(), key: []const u8, control: query_mod.ExecutionControl) !*std.atomic.Mutex {
        const lock = &self.flights[@intCast(std.hash.Wyhash.hash(0, key) % self.flights.len)];
        while (!lock.tryLock()) {
            try control.check();
            spinOrYield();
        }
        errdefer lock.unlock();
        try control.check();
        return lock;
    }
    pub fn get(self: *@This(), a: Allocator, key: []const u8, control: query_mod.ExecutionControl) !?roaring.RoaringBitmap {
        return self.getScoped(a, key, control, null);
    }

    pub fn getScoped(self: *@This(), a: Allocator, key: []const u8, control: query_mod.ExecutionControl, scope: ?*const roaring.RoaringBitmap) !?roaring.RoaringBitmap {
        return self.getWithinLimit(a, key, control, scope, std.math.maxInt(usize));
    }

    pub fn getWithinLimit(self: *@This(), a: Allocator, key: []const u8, control: query_mod.ExecutionControl, scope: ?*const roaring.RoaringBitmap, clone_limit: usize) !?roaring.RoaringBitmap {
        try control.check();
        while (!self.mutex.tryLock()) {
            try control.check();
            spinOrYield();
        }
        const pinned = blk: {
            for (self.entries) |entry| if (entry) |value| {
                if (std.mem.eql(u8, value.key, key)) {
                    self.hits += 1;
                    _ = value.refs.fetchAdd(1, .monotonic);
                    break :blk value;
                }
            };
            self.misses += 1;
            break :blk null;
        };
        self.mutex.unlock();
        const entry = pinned orelse return null;
        defer entry.release();
        try control.check();
        if (scope) |domain| return try scopedGraphMembership(a, &entry.rows, domain, control);
        if (entry.rows.cloneStorageBound() > clone_limit) return error.GraphCacheCloneTooLarge;
        var rows = try entry.rows.cloneExact(a);
        errdefer rows.deinit();
        try control.check();
        return rows;
    }
    // Only directory mutations hold the mutex. Destruction and copying never do.
    fn remove(self: *@This(), index: usize) ?*Entry {
        const entry = self.entries[index] orelse return null;
        self.entries[index] = null;
        self.bytes -= entry.bytes;
        return entry;
    }
    fn reserve(self: *@This(), bytes: usize) bool {
        var used = self.resident_bytes.load(.acquire);
        while (used <= max_bytes - bytes) {
            used = self.resident_bytes.cmpxchgWeak(used, used + bytes, .acq_rel, .acquire) orelse return true;
        }
        return false;
    }
    pub fn put(self: *@This(), backing: Allocator, key: []const u8, rows: *const roaring.RoaringBitmap) void {
        // Optional storage must refund physical bytes when evicted, rather
        // than leaving allocations retained by a caller's standard arena.
        const a = @import("antfly_platform").allocator.reclaimingScratch(backing);
        const bytes = std.math.add(usize, key.len, rows.cloneStorageBound() + @sizeOf(Entry)) catch return;
        if (bytes > max_bytes) return;
        // No process owner means no provable shared admission: caching is
        // optional, while predicate execution still returns its request set.
        const manager = self.manager.load(.acquire) orelse return;
        if (!self.ensureReclaimer(manager)) return;
        if (manager.admissionDecision(.graph_predicate_cache, bytes).pressure != .normal) return;
        var reservation = manager.reserveWithoutReclaim(.graph_predicate_cache, bytes) catch return;
        var reservation_owned = true;
        defer if (reservation_owned) reservation.release();
        var attempts: usize = 0;
        while (!self.reserve(bytes)) {
            // Optional admission never waits behind another cache operation.
            if (attempts == self.entries.len or !self.mutex.tryLock()) return;
            const retired = self.remove(self.cursor);
            self.cursor = (self.cursor + 1) % self.entries.len;
            self.mutex.unlock();
            if (retired) |entry| entry.release();
            attempts += 1;
        }
        var admitted = false;
        defer if (!admitted) {
            _ = self.resident_bytes.fetchSub(bytes, .acq_rel);
        };
        const owned = a.create(Entry) catch return;
        var installed = false;
        defer if (!installed) a.destroy(owned);
        const owned_key = a.dupe(u8, key) catch return;
        defer if (!installed) a.free(owned_key);
        var owned_rows = rows.cloneExact(a) catch return;
        defer if (!installed) owned_rows.deinit();
        owned.* = .{ .key = owned_key, .rows = owned_rows, .bytes = bytes, .owner = self, .alloc = a, .reservation = reservation };
        if (!self.mutex.tryLock()) return;
        const retired = blk: {
            defer self.mutex.unlock();
            for (self.entries) |entry| if (entry) |value| if (std.mem.eql(u8, value.key, key)) return;
            const retired = self.remove(self.cursor);
            self.entries[self.cursor] = owned;
            self.bytes += bytes;
            self.cursor = (self.cursor + 1) % self.entries.len;
            installed = true;
            admitted = true;
            reservation_owned = false;
            break :blk retired;
        };
        if (retired) |entry| entry.release();
    }
    pub fn deinit(self: *@This(), _: Allocator) void {
        // Join callbacks before the snapshot/callback context can disappear.
        if (self.manager.load(.acquire)) |manager| manager.unregisterReclaimer(self.reclaimer_id);
        self.reclaimer_id = 0;
        if (self.ordinal_navigation) |navigation| navigation.release();
        self.ordinal_navigation = null;
        for (0..self.entries.len) |i| if (self.remove(i)) |entry| entry.release();
        std.debug.assert(self.resident_bytes.load(.acquire) == 0);
    }
};

test "optional numeric range ordinal directory reclaims only unpinned navigation" {
    const a = std.testing.allocator;
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(a);
    var cache: GraphPredicateCache = .{};
    cache.attachManager(&manager);
    defer cache.deinit(a);
    try std.testing.expect(cache.ensureReclaimer(&manager));
    const bytes = @sizeOf(GraphOrdinalNavigation.Entry) + @sizeOf(GraphOrdinalNavigation);
    try std.testing.expect(cache.reserve(bytes));
    const entries = try a.alloc(GraphOrdinalNavigation.Entry, 1);
    entries[0] = .{ .ordinal = 7, .doc = 0 };
    const navigation = try a.create(GraphOrdinalNavigation);
    navigation.* = .{
        .entries = entries,
        .owner = &cache,
        .alloc = a,
        .reservation = try manager.reserveWithoutReclaim(.graph_predicate_cache, bytes),
    };
    cache.ordinal_navigation = navigation;
    const pinned = cache.acquireOrdinalNavigation().?;
    try std.testing.expectEqual(@as(u64, 0), GraphPredicateCache.reclaim(&cache, bytes));
    try std.testing.expectEqual(@as(u32, 7), pinned.entries[0].ordinal);
    pinned.release();
    try std.testing.expectEqual(@as(u64, bytes), GraphPredicateCache.reclaim(&cache, bytes));
    try std.testing.expect(cache.acquireOrdinalNavigation() == null);
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.graph_predicate_cache).used_bytes);
}

test "optional numeric range cursor ordinal spill preserves newest mappings across batches" {
    const a = std.testing.allocator;
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    const prefix = "tenant-with-long-shared-prefix/";
    for ([_][]const u8{ prefix ++ "a", prefix ++ "b", prefix ++ "a", prefix ++ "d", prefix ++ "z" }) |id|
        try segment.addStoredDoc(id, "{}");
    try segment.addDocOrdinals(&.{ 9, 3, 9, 1, 0 });
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const snapshot = writer.acquireSnapshot();
    defer snapshot.release();

    var projection: IndexSnapshot.SortOrdinalBatchProjection = .{};
    defer projection.deinit(a);
    try projection.ensureSegments(a, snapshot.segments.len);
    var lease = try snapshot.leaseSegment(0);
    defer lease.deinit();
    projection.ordinal_ranges[0] = try projection.buildOrdinalSpill(a, snapshot, lease.entry, 0, .{});
    var first = try projection.project(a, snapshot, &.{ 9, 2 }, .{});
    defer first.deinit();
    try std.testing.expectEqual(@as(usize, 1), first.ordinals.count());
    try std.testing.expectEqual(@as(?u32, 9), first.ordinals.get(2));
    var second = try projection.project(a, snapshot, &.{ 1, 3 }, .{});
    defer second.deinit();
    try std.testing.expectEqual(@as(?u32, 1), second.ordinals.get(3));
    try std.testing.expectEqual(@as(?u32, 3), second.ordinals.get(1));

    var frontier: std.AutoHashMapUnmanaged(u32, []const u8) = .empty;
    defer frontier.deinit(a);
    try frontier.put(a, 0, prefix ++ "a");
    try frontier.put(a, 1, prefix ++ "absent");
    try frontier.put(a, 2, prefix ++ "zz");
    try frontier.put(a, 3, prefix);
    // Force the on-disk key directory even for this tiny segment. Inspect
    // its unlinked handle before the first read can populate the page cache.
    projection.key_ranges[0] = try projection.buildKeySpill(a, snapshot, lease.entry, 0, .{});
    const keys = &projection.key_file.?;
    try keys.flush();
    const io = keys.manager.io;
    var raw: [5 * (prefix.len + 1)]u8 = undefined;
    try std.testing.expectEqual(raw.len, keys.size);
    try std.testing.expectEqual(raw.len, try keys.file.readPositionalAll(io, &raw, 0));
    try std.testing.expect(std.mem.indexOf(u8, &raw, prefix) == null);
    try keys.file.writePositionalAll(io, &.{raw[0] ^ 1}, 0);
    try std.testing.expectError(error.InvalidSqlSpill, snapshot.collectSortKeyFrontierDocNumsAlloc(a, frontier, .{}, &projection));
    try std.testing.expect(!projection.spill_disabled);
    try keys.file.writePositionalAll(io, raw[0..1], 0);
    var key_matches = try snapshot.collectSortKeyFrontierDocNumsAlloc(a, frontier, .{}, &projection);
    defer key_matches.deinit();
    try std.testing.expectEqual(@as(usize, 1), key_matches.ordinals.count());
    try std.testing.expectEqual(@as(?u32, 0), key_matches.ordinals.get(2));

    const shared = lease.entry.shared;
    {
        shared.lockDeletionExclusive();
        defer shared.unlockDeletionExclusive();
        if (shared.deleted == null) shared.deleted = roaring.RoaringBitmap.init(shared.allocator);
        try shared.deleted.?.add(2);
        shared.deleted_count.store(1, .release);
    }
    var ordinal_after = try projection.project(a, snapshot, &.{9}, .{});
    defer ordinal_after.deinit();
    try std.testing.expectEqual(@as(?u32, 9), ordinal_after.ordinals.get(0));
    try std.testing.expectEqual(@as(?u32, null), ordinal_after.ordinals.get(2));
    var key_after = try snapshot.collectSortKeyFrontierDocNumsAlloc(a, frontier, .{}, &projection);
    defer key_after.deinit();
    try std.testing.expectEqual(@as(?u32, 0), key_after.ordinals.get(0));
    try std.testing.expectEqual(@as(?u32, null), key_after.ordinals.get(2));

    try std.testing.expect(projection.disableSpill(error.FileTooBig));
    try std.testing.expect(projection.ordinal_file == null);
    try std.testing.expect(projection.key_file == null);
    try std.testing.expect(projection.key_index == null);
    try std.testing.expect(projection.spill_manager == null);
    var scanned_keys = try snapshot.collectSortKeyFrontierDocNumsAlloc(a, frontier, .{}, &projection);
    defer scanned_keys.deinit();
    try std.testing.expectEqual(@as(?u32, 0), scanned_keys.ordinals.get(0));
    try std.testing.expectEqual(@as(usize, 1), scanned_keys.ordinals.count());
    var scanned_ordinals = try projection.project(a, snapshot, &.{ 9, 2 }, .{});
    defer scanned_ordinals.deinit();
    try std.testing.expectEqual(@as(?u32, 9), scanned_ordinals.ordinals.get(0));
    try std.testing.expectEqual(@as(usize, 1), scanned_ordinals.ordinals.count());
    try std.testing.expect(projection.ordinal_cache[0] != null);
}

test "optional numeric range large forward-only ordinal run retains admitted navigation without spill" {
    const a = std.testing.allocator;
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(a);
    const count = 4100;
    const ordinals = try a.alloc(u32, count);
    defer a.free(ordinals);
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    for (ordinals, 0..) |*ordinal, i| {
        ordinal.* = @intCast(i + 1);
        try segment.addStoredDoc("id", "{}");
    }
    ordinals[0] = 0;
    try segment.addDocOrdinals(ordinals);
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const snapshot = writer.acquireSnapshot();
    defer snapshot.release();
    snapshot.graph_predicates.manager.store(&manager, .release);
    {
        var projection: IndexSnapshot.SortOrdinalBatchProjection = .{ .spill_disabled = true };
        defer projection.deinit(a);
        var first = try projection.project(a, snapshot, &.{ 1, 2 }, .{});
        defer first.deinit();
        try std.testing.expectEqual(@as(usize, 1), first.ordinals.count());
        try std.testing.expectEqual(@as(?u32, 2), first.ordinals.get(1));
        const pairs = projection.ordinal_cache[0].?.pairs.ptr;
        try std.testing.expectEqual(@as(u64, count * @sizeOf(u64)), manager.sliceStats(.graph_predicate_cache).used_bytes);
        var second = try projection.project(a, snapshot, &.{count}, .{});
        defer second.deinit();
        try std.testing.expectEqual(@as(?u32, count), second.ordinals.get(count - 1));
        try std.testing.expectEqual(pairs, projection.ordinal_cache[0].?.pairs.ptr);
    }
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.graph_predicate_cache).used_bytes);
    {
        var projection: IndexSnapshot.SortOrdinalBatchProjection = .{ .spill_disabled = true };
        defer projection.deinit(a);
        try projection.ensureSegments(a, snapshot.segments.len);
        const large_run_rows = 1024 * 1024 + 1;
        try std.testing.expect(projection.cacheOrdinals(a, snapshot, 0, large_run_rows));
        try std.testing.expectEqual(@as(usize, large_run_rows), projection.ordinal_cache[0].?.pairs.len);
        try std.testing.expectEqual(@as(u64, large_run_rows * @sizeOf(u64)), manager.sliceStats(.graph_predicate_cache).used_bytes);
    }
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.graph_predicate_cache).used_bytes);
}

test "graph predicate cache clones outside locks and pins evicted membership" {
    const a = std.testing.allocator;
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(a);
    var cache = GraphPredicateCache{};
    cache.attachManager(&manager);
    const Guard = struct {
        cache: *GraphPredicateCache,
        backing: Allocator,
        evict_on_alloc: bool = false,
        fn allocator(self: *@This()) Allocator {
            return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
        }
        fn check(self: *@This()) void {
            std.debug.assert(self.cache.mutex.tryLock());
            self.cache.mutex.unlock();
        }
        fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.check();
            if (self.evict_on_alloc) {
                self.evict_on_alloc = false;
                std.debug.assert(self.cache.mutex.tryLock());
                const retired = self.cache.remove(0);
                self.cache.mutex.unlock();
                if (retired) |entry| entry.release();
            }
            return self.backing.rawAlloc(len, alignment, ret_addr);
        }
        fn resize(ctx: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ret_addr: usize) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.check();
            return self.backing.rawResize(bytes, alignment, len, ret_addr);
        }
        fn remap(ctx: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ret_addr: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.check();
            return self.backing.rawRemap(bytes, alignment, len, ret_addr);
        }
        fn free(ctx: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.check();
            self.backing.rawFree(bytes, alignment, ret_addr);
        }
    };
    var guard = Guard{ .cache = &cache, .backing = a };
    defer cache.deinit(a);
    var rows = roaring.RoaringBitmap.init(a);
    defer rows.deinit();
    try rows.add(7);
    try rows.add(70000);
    cache.put(guard.allocator(), "permissions", &rows);
    try std.testing.expect(cache.bytes > 0);
    guard.evict_on_alloc = true;
    var cloned = (try cache.get(guard.allocator(), "permissions", .{})).?;
    defer cloned.deinit();
    try std.testing.expect(cloned.contains(7) and cloned.contains(70000));
    try std.testing.expectEqual(@as(usize, 0), cache.bytes);
    try std.testing.expectEqual(@as(usize, 0), cache.resident_bytes.load(.acquire));
    // Optional insertion must decline contention rather than wait indefinitely.
    std.debug.assert(cache.mutex.tryLock());
    cache.put(a, "contended", &rows);
    cache.mutex.unlock();
    try std.testing.expectEqual(@as(usize, 0), cache.resident_bytes.load(.acquire));
}

test "graph predicate cache shares process admission across pinned generations and indexes" {
    const a = std.testing.allocator;
    var rows = roaring.RoaringBitmap.init(a);
    defer rows.deinit();
    try rows.add(7);
    const charge = rows.cloneStorageBound() + @sizeOf(GraphPredicateCache.Entry) + 1;
    const limit = charge * 3 - 1;
    var options = resource_manager_mod.Options{ .memory_budget = .{ .hard_limit_bytes = limit } };
    options.budgets[@backingInt(resource_manager_mod.Slice.graph_predicate_cache)] = .{ .hard_limit_bytes = limit };
    var manager = resource_manager_mod.ResourceManager.init(options);
    defer manager.deinit(a);
    var first = try IndexWriter.init(a);
    defer first.deinit();
    first.attachResourceManager(&manager);
    const old = first.acquireSnapshot();
    defer old.release();
    old.graph_predicates.put(a, "a", &rows);
    try first.sealImmutableCollection(1, &.{});
    const fresh = first.acquireSnapshot();
    defer fresh.release();
    fresh.graph_predicates.put(a, "b", &rows);
    var second = try IndexWriter.init(a);
    defer second.deinit();
    second.attachResourceManager(&manager);
    const other = second.acquireSnapshot();
    defer other.release();
    // Every cache is individually below its ceiling, but the third entry
    // would exceed the process-wide slice and aggregate host limit.
    other.graph_predicates.put(a, "c", &rows);
    try std.testing.expectEqual(@as(usize, 0), other.graph_predicates.bytes);
    try std.testing.expectEqual(@as(u64, @intCast(2 * charge)), manager.sliceStats(.graph_predicate_cache).used_bytes);
    const pinned = old.graph_predicates.entries[0].?;
    _ = pinned.refs.fetchAdd(1, .monotonic);
    var pinned_owned = true;
    defer if (pinned_owned) pinned.release();
    // Pressure in another subsystem evicts all physically releasable values,
    // including the newer generation, but cannot refund a pinned entry.
    try std.testing.expectError(error.ResourceBudgetExceeded, manager.reserve(.dense_apply_working_set, limit));
    try std.testing.expectEqual(@as(u64, @intCast(charge)), manager.sliceStats(.graph_predicate_cache).used_bytes);
    try std.testing.expectEqual(@as(usize, 0), fresh.graph_predicates.bytes);
    try std.testing.expectEqual(charge, old.graph_predicates.bytes);
    pinned.release();
    pinned_owned = false;
    var required = try manager.reserve(.dense_apply_working_set, limit);
    defer required.release();
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.graph_predicate_cache).used_bytes);
    other.graph_predicates.put(a, "c", &rows);
    try std.testing.expectEqual(@as(usize, 0), other.graph_predicates.bytes);
    required.release();
    var region = std.heap.ArenaAllocator.init(a);
    defer region.deinit();
    other.graph_predicates.put(region.allocator(), "c", &rows);
    try std.testing.expectEqual(@as(usize, 0), region.queryCapacity());
    try std.testing.expectEqual(@as(u64, @intCast(charge)), manager.sliceStats(.graph_predicate_cache).used_bytes);
    var cached = (try other.graph_predicates.get(a, "c", .{})).?;
    defer cached.deinit();
    try std.testing.expect(cached.contains(7));
}

test "graph predicate cache declines unmanaged and soft-pressure admission" {
    const a = std.testing.allocator;
    var rows = roaring.RoaringBitmap.init(a);
    defer rows.deinit();
    try rows.add(7);
    var cache = GraphPredicateCache{};
    var manager = resource_manager_mod.ResourceManager.init(.{ .memory_budget = .{ .soft_limit_bytes = 1, .hard_limit_bytes = 1024 * 1024 } });
    defer manager.deinit(a);
    defer cache.deinit(a);
    cache.put(a, "a", &rows);
    try std.testing.expectEqual(@as(usize, 0), cache.bytes);
    cache.attachManager(&manager);
    cache.put(a, "a", &rows);
    try std.testing.expectEqual(@as(usize, 0), cache.bytes);
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.graph_predicate_cache).used_bytes);
}

/// Immutable, ref-counted snapshot of the index state.
///
/// Snapshots obtained via `acquireSnapshot()` must be released via `release()`.
/// Snapshots obtained via `snapshot()` are borrowed (no ref change) and must
/// not outlive the next write operation.
pub const IndexSnapshot = struct {
    alloc: Allocator,
    ref_count: u32,
    epoch: u64,
    graph_predicates: GraphPredicateCache = .{},
    graph_ordinal_mutex: std.atomic.Mutex = .unlocked,
    graph_ordinal_incomplete: bool = false,
    segments: []SegmentEntry,
    segment_lookup_mu: std.atomic.Mutex = .unlocked,
    segment_lookup: ?std.AutoHashMapUnmanaged(u64, usize) = null,
    global_total_field_len: std.StringHashMapUnmanaged(u64),
    collection_doc_count: ?u32 = null,
    collection_field_lens: ?std.StringHashMapUnmanaged(u64) = null,
    term_doc_freq_cache_mu: std.atomic.Mutex,
    // Bounded singleflight stripes. Warm hits avoid these; cold readers of
    // the same term batch reuse the first reader's exact, generation-bound result.
    term_doc_freq_flights: [32]std.atomic.Mutex = @splat(.unlocked),
    term_doc_freq_cache: TermDocFreqCache,
    term_doc_freq_cache_eviction_cursor: u32 = 0,
    term_doc_freq_cache_key_bytes: usize = 0,
    term_doc_freq_cache_hits: u64,
    term_doc_freq_cache_misses: u64,
    bm25_bound_table_cache_mu: std.atomic.Mutex,
    bm25_bound_table_cache: BM25BoundTableCache,
    // Scalars only: no source, reader, query capability or borrowed navigation.
    text_summary_mu: std.atomic.Mutex = .unlocked,
    text_summaries: std.StringHashMapUnmanaged(TextTermSummary) = .empty,
    text_summary_key_bytes: usize = 0,
    /// Query facades share scoring state only with this exact immutable corpus.
    /// The owner contains no query capability; cache misses use this facade.
    scoring_owner: ?*IndexSnapshot = null,

    /// The facade borrows the immutable inventory and pins its generation.
    /// Only selected payload readers acquire a query-local decoder/source.
    inventory_owner: ?*IndexSnapshot = null,
    private_visibility: bool = false,
    statement_reservation: ?resource_manager_mod.Reservation = null,
    read_context: ?*anyopaque = null,
    read_context_check: ?*const fn (*anyopaque) anyerror!void = null,
    read_context_io: ?std.Io = null,
    bound_mu: std.atomic.Mutex = .unlocked,
    bound_segments: std.AutoHashMapUnmanaged(usize, *SegmentEntry) = .empty,
    quiesced: bool = false,
    bound_age: u64 = 0,
    retiring_readers: usize = 0,
    /// Installed only on a query facade. Shared scoring caches retain values,
    /// never the caller's credentials, publication lease or read capability.
    text_statistics: ?TextStatistics = null,
    binding_flights: std.AutoHashMapUnmanaged(usize, *BindingFlight) = .empty,
    binding_allocator: ?@import("sql/parallel_scheduler.zig").LockedAllocator = null,
    const idle_reader_limit = 4;
    const BindingFlight = struct {
        references: std.atomic.Value(usize) = .init(2), // map and constructor
        finished: std.atomic.Value(bool) = .init(false),
        ready: std.Io.Event = .unset,
        failure: ?anyerror = null,
        fn release(self: *BindingFlight, a: Allocator) void {
            if (self.references.fetchSub(1, .acq_rel) == 1) a.destroy(self);
        }
    };
    pub fn segmentIndex(self: *const IndexSnapshot, id: u64) !?usize {
        const owner = @constCast(self.inventory_owner orelse self);
        while (!owner.segment_lookup_mu.tryLock()) spinOrYield();
        defer owner.segment_lookup_mu.unlock();
        if (owner.segment_lookup == null) {
            var lookup = std.AutoHashMapUnmanaged(u64, usize).empty;
            try lookup.ensureTotalCapacity(owner.alloc, @intCast(owner.segments.len));
            for (owner.segments, 0..) |segment, i| lookup.putAssumeCapacity(segment.id, i);
            owner.segment_lookup = lookup;
        }
        return owner.segment_lookup.?.get(id);
    }

    fn awaitBinding(self: *const IndexSnapshot, flight: *BindingFlight, cancelable: bool) !void {
        const protection = if (!cancelable) (if (self.read_context_io) |io| io.swapCancelProtection(.blocked) else null) else null;
        defer {
            if (protection) |saved| _ = self.read_context_io.?.swapCancelProtection(saved);
        }
        while (!flight.finished.load(.acquire)) {
            if (cancelable) if (self.read_context_check) |check| try check(self.read_context.?);
            if (self.read_context_io) |io| {
                flight.ready.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromMilliseconds(1) } }) catch |err| switch (err) {
                    error.Timeout => {},
                    else => if (cancelable) return err,
                };
            } else spinOrYield();
        }
        if (cancelable) {
            if (self.read_context_check) |check| try check(self.read_context.?);
            if (flight.failure) |failure| return failure;
        }
    }
    /// Immutable composition must allocate through the inventory owner. A
    /// query facade's locked allocator is tied to that facade's lifetime and
    /// is not the allocator that owns shared readers and visibility cells.
    pub fn inventoryAllocator(self: *const IndexSnapshot) Allocator {
        var owner = self;
        while (owner.inventory_owner) |parent| owner = parent;
        return owner.alloc;
    }

    /// Compatibility borrow: the returned pointer is stable until snapshot
    /// release. Streaming consumers should use a lease to bound visited readers.
    pub fn readSegment(self: *const IndexSnapshot, ordinal: usize) !*SegmentEntry {
        return self.acquireSegment(ordinal, true);
    }
    pub const SegmentLease = struct {
        snapshot: ?*IndexSnapshot,
        entry: *SegmentEntry,
        pub fn clone(self: @This()) !@This() {
            const owner = self.snapshot orelse return self;
            return owner.leaseSegment(self.entry.query_ordinal.?);
        }
        pub fn deinit(self: *@This()) void {
            const owner = self.snapshot orelse return;
            self.snapshot = null;
            owner.releaseSegment(self.entry);
            owner.release();
        }
    };
    pub fn leaseSegment(self: *const IndexSnapshot, ordinal: usize) !SegmentLease {
        const entry = try self.acquireSegment(ordinal, false);
        return .{ .snapshot = if (entry.query_ordinal != null) @constCast(self).retain() else null, .entry = entry };
    }
    fn releaseSegment(self: *IndexSnapshot, entry: *SegmentEntry) void {
        while (!self.bound_mu.tryLock()) spinOrYield();
        std.debug.assert(entry.query_users != 0);
        entry.query_users -= 1;
        self.bound_age +%= 1;
        entry.query_age = self.bound_age;
        if (self.quiesced) {
            self.bound_mu.unlock();
            return;
        }
        var idle: usize = 0;
        var victim: ?*SegmentEntry = null;
        var entries = self.bound_segments.valueIterator();
        while (entries.next()) |slot| {
            const candidate = slot.*;
            if (candidate.query_users != 0 or candidate.query_stable) continue;
            idle += 1;
            if (victim == null or candidate.query_age < victim.?.query_age) victim = candidate;
        }
        const retired = if (idle > idle_reader_limit) victim else null;
        if (retired) |selected| {
            _ = self.bound_segments.remove(selected.query_ordinal.?);
            self.retiring_readers += 1;
        }
        self.bound_mu.unlock();
        if (retired) |selected| {
            // Closing joins speculative I/O outside the inventory lock. The
            // retirement count makes quiescence join this detached owner too.
            selected.releaseRef();
            self.alloc.destroy(selected);
            while (!self.bound_mu.tryLock()) spinOrYield();
            self.retiring_readers -= 1;
            self.bound_mu.unlock();
        }
    }
    fn acquireSegment(self: *const IndexSnapshot, ordinal: usize, stable: bool) !*SegmentEntry {
        if (ordinal >= self.segments.len) return error.InvalidArgument;
        if (self.read_context_check) |check| try check(self.read_context.?);
        const context = self.read_context orelse return &self.segments[ordinal];
        const mutable = @constCast(self);
        while (true) {
            while (!mutable.bound_mu.tryLock()) spinOrYield();
            if (mutable.quiesced) {
                mutable.bound_mu.unlock();
                return error.Canceled;
            }
            if (mutable.bound_segments.get(ordinal)) |entry| {
                if (stable) entry.query_stable = true else entry.query_users += 1;
                mutable.bound_mu.unlock();
                return entry;
            }
            if (mutable.binding_flights.get(ordinal)) |flight| {
                _ = flight.references.fetchAdd(1, .monotonic);
                mutable.bound_mu.unlock();
                defer flight.release(self.alloc);
                try self.awaitBinding(flight, true);
                continue;
            }
            const physical = self.segments[ordinal].physical();
            if (physical.reader.encoded().postings_loader == null and !(physical.data == .native and physical.data.native == .ranges and physical.data.native.ranges.bind_read_context != null)) {
                mutable.bound_mu.unlock();
                return &self.segments[ordinal];
            }
            const flight = self.alloc.create(BindingFlight) catch |err| {
                mutable.bound_mu.unlock();
                return err;
            };
            flight.* = .{};
            mutable.binding_flights.put(self.alloc, ordinal, flight) catch |err| {
                mutable.bound_mu.unlock();
                self.alloc.destroy(flight);
                return err;
            };
            mutable.bound_mu.unlock();
            defer flight.release(self.alloc);
            // Required provider I/O and navigation allocation never hold the
            // inventory lock. Only callers selecting this ordinal join its flight.
            const result = self.bindSegment(physical, ordinal, context);
            var entry = result catch |err| blk: {
                flight.failure = err;
                break :blk null;
            };
            while (!mutable.bound_mu.tryLock()) spinOrYield();
            if (entry) |bound| {
                if (mutable.quiesced) {
                    flight.failure = error.Canceled;
                } else mutable.bound_segments.put(self.alloc, ordinal, bound) catch |err| {
                    flight.failure = err;
                };
                if (flight.failure == null) entry = null; // ready map owns it
            }
            // Keep the flight installed until failed readers have fully closed,
            // so quiescence also joins decoder/source cleanup outside the lock.
            mutable.bound_mu.unlock();
            if (entry) |failed| {
                failed.releaseRef();
                self.alloc.destroy(failed);
            }
            while (!mutable.bound_mu.tryLock()) spinOrYield();
            _ = mutable.binding_flights.remove(ordinal);
            flight.finished.store(true, .release);
            if (self.read_context_io) |io| flight.ready.set(io);
            mutable.bound_mu.unlock();
            flight.release(self.alloc); // map reference
            if (flight.failure) |failure| return failure;
            // Recheck authority and quiescence through the normal ready path.
            if (self.read_context_check) |check| try check(self.read_context.?);
        }
    }
    fn bindSegment(self: *const IndexSnapshot, physical: SegmentEntry, ordinal: usize, context: *anyopaque) !*SegmentEntry {
        const entry = try self.alloc.create(SegmentEntry);
        errdefer self.alloc.destroy(entry);
        entry.* = physical;
        entry.query_ordinal = ordinal;
        if (entry.reader.encodedMut().postings_loader) |*loader| loader.context = context;
        if (entry.data == .native and entry.data.native == .ranges) {
            const range = entry.data.native.ranges;
            if (range.bind_read_context != null) {
                var source = try entry.data.native.bindReadContext(self.alloc, context);
                errdefer source.close();
                const reader = try entry.reader.encoded().bindSource(self.alloc, source);
                entry.query_base_reader = entry.reader;
                entry.query_source = source;
                entry.reader = .fromEncoded(reader);
            }
        }
        entry.retain();
        return entry;
    }
    pub fn segmentOrdinal(self: *const IndexSnapshot, entry: *const SegmentEntry) usize {
        return entry.query_ordinal orelse (@intFromPtr(entry) - @intFromPtr(self.segments.ptr)) / @sizeOf(SegmentEntry);
    }
    pub const TextCandidate = struct { segment_idx: usize, doc_offset: u32 };
    pub const TextStatistics = struct {
        ptr: *anyopaque,
        check: *const fn (*anyopaque) anyerror!void,
        hierarchical: bool = false,
        /// Stable corpus-owned routing order for bounded best-first range planning.
        routing: []const TextCandidate = &.{},
        range_summary: ?*const fn (*anyopaque, Allocator, usize, usize, []const u8, []const u8, f32, inverted.BM25Config) anyerror!TextTermSummary = null,
        candidates: ?*const fn (*anyopaque, Allocator, []const u8, []const u8) anyerror!?[]const TextCandidate = null,
        summaries: ?*const fn (*anyopaque, Allocator, usize, []const u8, []const []const u8, f32, inverted.BM25Config, []TextTermSummary) anyerror!void = null,
        prepare: ?*const fn (*anyopaque, Allocator, []const u8, []const []const u8) anyerror!void = null,
        planning: ?*const fn (*anyopaque, Allocator, usize, []const u8, []const u8, f32, inverted.BM25Config) anyerror!?TextTermSummary = null,
        frequencies: *const fn (*anyopaque, Allocator, []const u8, []const []const u8, []u32) anyerror!void,
        summary: *const fn (*anyopaque, Allocator, usize, []const u8, []const u8, f32, inverted.BM25Config) anyerror!TextTermSummary,
    };
    pub const TextTermSummary = struct { frequency: u32, tf_upper: f32 };
    fn textSummaryKey(a: Allocator, segment: usize, field: []const u8, term: []const u8, average: f32, config: inverted.BM25Config) ![]u8 {
        const key = try a.alloc(u8, 28 + field.len + term.len);
        std.mem.writeInt(u64, key[0..8], segment, .little);
        std.mem.writeInt(u32, key[8..12], @bitCast(average), .little);
        std.mem.writeInt(u32, key[12..16], @bitCast(config.k1), .little);
        std.mem.writeInt(u32, key[16..20], @bitCast(config.b), .little);
        std.mem.writeInt(u64, key[20..28], field.len, .little);
        @memcpy(key[28..][0..field.len], field);
        @memcpy(key[28 + field.len ..], term);
        return key;
    }
    pub fn cachedTextTermSummary(self: *const IndexSnapshot, a: Allocator, segment: usize, field: []const u8, term: []const u8, average: f32, config: inverted.BM25Config) !?TextTermSummary {
        try self.checkScoringReadContext();
        if (self.read_context_check) |check| try check(self.read_context.?);
        if (self.segments[segment].query_source) |source| try source.checkReadContext();
        const key = try textSummaryKey(a, segment, field, term, average, config);
        defer a.free(key);
        const owner = self.scoringCache();
        while (!owner.text_summary_mu.tryLock()) spinOrYield();
        const cached = owner.text_summaries.get(key);
        owner.text_summary_mu.unlock();
        if (cached) |value| return value;
        if (self.text_statistics) |reader| {
            const value = try reader.summary(reader.ptr, a, segment, field, term, average, config);
            try reader.check(reader.ptr);
            if (self.read_context_check) |check| try check(self.read_context.?);
            if (self.segments[segment].query_source) |source| try source.checkReadContext();
            try self.rememberTextTermSummary(segment, field, term, average, config, value);
            return value;
        }
        return null;
    }
    /// Batch only cold exact summaries, reusing routing pages across terms.
    pub fn prefetchTextTermSummaries(self: *const IndexSnapshot, a: Allocator, segment: usize, field: []const u8, terms: []const []const u8, average: f32, config: inverted.BM25Config) !void {
        const reader = self.text_statistics orelse return;
        const batch = reader.summaries orelse return;
        try reader.check(reader.ptr);
        var missing: std.ArrayListUnmanaged([]const u8) = .empty;
        defer missing.deinit(a);
        const owner = self.scoringCache();
        for (terms) |term| {
            const key = try textSummaryKey(a, segment, field, term, average, config);
            defer a.free(key);
            while (!owner.text_summary_mu.tryLock()) spinOrYield();
            const warm = owner.text_summaries.contains(key);
            owner.text_summary_mu.unlock();
            if (!warm) try missing.append(a, term);
        }
        if (missing.items.len == 0) return;
        const values = try a.alloc(TextTermSummary, missing.items.len);
        defer a.free(values);
        try batch(reader.ptr, a, segment, field, missing.items, average, config, values);
        try reader.check(reader.ptr);
        for (missing.items, values) |term, value| try self.rememberTextTermSummary(segment, field, term, average, config, value);
    }
    pub fn rememberTextTermSummary(self: *const IndexSnapshot, segment: usize, field: []const u8, term: []const u8, average: f32, config: inverted.BM25Config, value: TextTermSummary) !void {
        const owner = self.scoringCache();
        while (!owner.text_summary_mu.tryLock()) spinOrYield();
        defer owner.text_summary_mu.unlock();
        if (28 + field.len + term.len > 256 * 1024) return;
        const key = try textSummaryKey(owner.alloc, segment, field, term, average, config);
        errdefer owner.alloc.free(key);
        if (owner.text_summaries.contains(key)) {
            owner.alloc.free(key);
            return;
        }
        // Bounded eviction keeps hot repeated queries reusable without
        // accumulating a per-segment cache for an archive-sized inventory.
        while (owner.text_summaries.count() >= 4096 or key.len > 256 * 1024 - owner.text_summary_key_bytes) {
            var it = owner.text_summaries.iterator();
            const first = it.next() orelse break;
            const old = first.key_ptr.*;
            _ = owner.text_summaries.remove(old);
            owner.text_summary_key_bytes -= old.len;
            owner.alloc.free(old);
        }
        try owner.text_summaries.put(owner.alloc, key, value);
        owner.text_summary_key_bytes += key.len;
    }

    fn scoringCache(self: *const IndexSnapshot) *IndexSnapshot {
        return self.scoring_owner orelse @constCast(self);
    }

    /// Increment reference count. Returns self for chaining.
    pub fn retain(self: *IndexSnapshot) *IndexSnapshot {
        _ = @atomicRmw(u32, &self.ref_count, .Add, 1, .monotonic);
        return self;
    }

    /// A retained snapshot pins immutable data, not the opening query's
    /// authority. Stop capability-bound work before releasing that authority.
    pub fn quiesceReadContext(self: *IndexSnapshot) void {
        // A plain pin shares the writer's physical snapshot. Only a facade
        // owns query authority and may fence reads when that query closes.
        if (self.read_context == null) return;
        self.quiesceOwnedSources();
    }

    fn quiesceOwnedSources(self: *IndexSnapshot) void {
        while (!self.bound_mu.tryLock()) spinOrYield();
        self.quiesced = true;
        while (self.binding_flights.count() != 0) {
            var iterator = self.binding_flights.valueIterator();
            const flight = iterator.next().?.*;
            _ = flight.references.fetchAdd(1, .monotonic);
            self.bound_mu.unlock();
            self.awaitBinding(flight, false) catch {};
            flight.release(self.alloc);
            while (!self.bound_mu.tryLock()) spinOrYield();
        }
        while (self.retiring_readers != 0) {
            self.bound_mu.unlock();
            spinOrYield();
            while (!self.bound_mu.tryLock()) spinOrYield();
        }
        self.bound_mu.unlock();
        // No constructor can publish after the fence. Join source workers
        // without making unrelated completed bindings wait on provider I/O.
        var entries = self.bound_segments.valueIterator();
        while (entries.next()) |entry| if (entry.*.query_source) |source| source.quiesceReadContext();
        if (self.inventory_owner == null) for (self.segments) |entry| if (entry.query_source) |source| source.quiesceReadContext();
    }

    /// Decrement reference count. Frees the snapshot when the count reaches
    /// zero, dropping one reference on each segment it includes — a segment
    /// replaced by a merge (its shared cell marked with a retired cleanup)
    /// is deinited and cleaned up when its LAST referencing snapshot dies,
    /// so a held snapshot pins exactly the segments it can see and nothing
    /// more. Observed in the field as a layoutStats segfault when a status
    /// walk held a snapshot across two publishes during a merge storm: the
    /// pre-refcount code deinited retired segments with the generation that
    /// merged them away, while earlier generations still referenced them.
    pub fn release(self: *IndexSnapshot) void {
        if (@atomicRmw(u32, &self.ref_count, .Sub, 1, .acq_rel) != 1) return;
        self.freeFinal();
    }

    /// Free everything this snapshot owns and destroy it. Only valid once
    /// the refcount has reached zero.
    fn freeFinal(self: *IndexSnapshot) void {
        var charge = self.statement_reservation;
        defer if (charge) |*reservation| reservation.release();
        self.quiesceOwnedSources();
        const alloc = self.alloc;
        self.graph_predicates.deinit(alloc);
        if (self.segment_lookup) |*lookup| lookup.deinit(alloc);
        self.binding_flights.deinit(alloc);
        var entries = self.bound_segments.valueIterator();
        while (entries.next()) |entry| {
            entry.*.releaseRef();
            alloc.destroy(entry.*);
        }
        self.bound_segments.deinit(alloc);
        if (self.private_visibility) {
            for (self.segments) |seg| seg.shared.releaseVisibility();
            alloc.free(self.segments);
        } else if (self.inventory_owner == null) {
            for (self.segments) |*seg| seg.releaseRef();
            alloc.free(self.segments);
        }
        {
            const cache_mu = &self.term_doc_freq_cache_mu;
            while (!cache_mu.tryLock()) {
                spinOrYield();
            }
            defer cache_mu.unlock();
            var cache_it = self.term_doc_freq_cache.keyIterator();
            while (cache_it.next()) |key| alloc.free(key.storage);
            self.term_doc_freq_cache.deinit(alloc);
        }
        {
            const cache_mu = &self.bm25_bound_table_cache_mu;
            while (!cache_mu.tryLock()) spinOrYield();
            defer cache_mu.unlock();
            var table_it = self.bm25_bound_table_cache.valueIterator();
            while (table_it.next()) |table| alloc.destroy(table.*);
            self.bm25_bound_table_cache.deinit(alloc);
        }
        var summaries = self.text_summaries.keyIterator();
        while (summaries.next()) |key| alloc.free(key.*);
        self.text_summaries.deinit(alloc);
        if (self.inventory_owner) |owner| owner.release() else {
            self.global_total_field_len.deinit(alloc);
            if (self.collection_field_lens) |*totals| {
                var names = totals.keyIterator();
                while (names.next()) |name| alloc.free(name.*);
                totals.deinit(alloc);
            }
        }
        if (self.scoring_owner) |owner| owner.release();
        const backing = if (self.binding_allocator) |locked| locked.backing else alloc;
        backing.destroy(self);
    }

    pub fn bm25BoundTable(
        self: *const IndexSnapshot,
        avg_doc_len: f32,
        config: inverted.BM25Config,
    ) !?*const inverted.BM25BoundTable {
        const key = BM25BoundTableKey{
            .avg_doc_len_bits = @bitCast(avg_doc_len),
            .k1_bits = @bitCast(config.k1),
            .b_bits = @bitCast(config.b),
        };
        const mutable = self.scoringCache();
        const cache_mu = &mutable.bm25_bound_table_cache_mu;
        while (!cache_mu.tryLock()) spinOrYield();
        defer cache_mu.unlock();

        if (mutable.bm25_bound_table_cache.get(key)) |table| return table;
        if (mutable.bm25_bound_table_cache.count() >= max_bm25_bound_tables_per_snapshot) return null;

        const table = try mutable.alloc.create(inverted.BM25BoundTable);
        errdefer mutable.alloc.destroy(table);
        table.* = inverted.BM25BoundTable.init(avg_doc_len, config);
        try mutable.bm25_bound_table_cache.put(mutable.alloc, key, table);
        return table;
    }

    /// Search across all segments for the given terms in a field.
    /// Returns up to k results sorted by BM25 score descending, along with the total match count.
    pub fn search(
        self: *const IndexSnapshot,
        alloc: Allocator,
        field: []const u8,
        terms: []const []const u8,
        k: u32,
    ) !scorer_mod.SearchResults {
        return self.searchWithOverride(alloc, field, terms, k, null);
    }

    pub fn searchWithConfig(
        self: *const IndexSnapshot,
        alloc: Allocator,
        field: []const u8,
        terms: []const []const u8,
        k: u32,
        bm25_config: inverted.BM25Config,
    ) !scorer_mod.SearchResults {
        return self.searchWithOverrideAndConfig(alloc, field, terms, k, null, bm25_config);
    }

    pub fn searchWithConfigDiagnostics(
        self: *const IndexSnapshot,
        alloc: Allocator,
        field: []const u8,
        terms: []const []const u8,
        k: u32,
        bm25_config: inverted.BM25Config,
        diagnostics: *scorer_mod.SearchDiagnostics,
    ) !scorer_mod.SearchResults {
        return self.searchInternal(alloc, field, terms, k, null, bm25_config, diagnostics);
    }

    pub fn searchWithOverride(
        self: *const IndexSnapshot,
        alloc: Allocator,
        field: []const u8,
        terms: []const []const u8,
        k: u32,
        override: ?distributed_stats_mod.TextFieldStats,
    ) !scorer_mod.SearchResults {
        return self.searchWithOverrideAndConfig(alloc, field, terms, k, override, .{});
    }

    pub fn searchWithOverrideAndConfig(
        self: *const IndexSnapshot,
        alloc: Allocator,
        field: []const u8,
        terms: []const []const u8,
        k: u32,
        override: ?distributed_stats_mod.TextFieldStats,
        bm25_config: inverted.BM25Config,
    ) !scorer_mod.SearchResults {
        return self.searchInternal(alloc, field, terms, k, override, bm25_config, null);
    }

    pub const TextSegmentPlan = struct {
        segment_idx: usize,
        doc_offset: u32,
        score_upper_bound: f32,
    };
    /// Shared filtered/unfiltered segment bounds. Global statistics are supplied
    /// once by the query; document offsets remain stable after score ordering.
    pub fn planTextSegments(self: *const IndexSnapshot, alloc: Allocator, field: []const u8, terms: []const []const u8, term_doc_freqs: []const u32, global_doc_count: u32, avg_dl: f32, bm25_config: inverted.BM25Config) ![]TextSegmentPlan {
        // Computing query-specific bounds opens every segment dictionary and
        // walks each term's block-max table before opening them again for
        // scoring. On a healthy tiered index (normally <= 10 segments), that
        // fixed work costs more than it saves. Reserve global segment ordering
        // for genuinely fragmented snapshots where pruning can amortize the
        // prepass; WAND still performs block-level pruning inside every
        // segment in the normal production state.
        const use_segment_bound_planning = self.segments.len > 16;

        const plans = try alloc.alloc(TextSegmentPlan, self.segments.len);
        errdefer alloc.free(plans);
        var doc_offset: u32 = 0;
        for (self.segments, 0..) |_, segment_idx| {
            var segment_lease = try self.leaseSegment(segment_idx);
            defer segment_lease.deinit();
            const seg = segment_lease.entry;
            var upper_bound: f32 = std.math.inf(f32);
            if (use_segment_bound_planning) {
                upper_bound = 0;
                if (try seg.reader.invertedIndexScoped(alloc, field)) |opened| {
                    var inv_reader = opened;
                    defer inv_reader.deinit();
                    for (terms, 0..) |term, term_idx| {
                        const lookup_result = (try inv_reader.lookup(term)) orelse continue;
                        const df = if (term_doc_freqs[term_idx] != 0) term_doc_freqs[term_idx] else lookup_result.docFreq();
                        upper_bound += switch (lookup_result) {
                            .postings => |p| if (p.block_max) |block_max|
                                block_max.maxImpactAll(global_doc_count, df, avg_dl, bm25_config)
                            else
                                inverted.bm25MaxScore(global_doc_count, df, bm25_config),
                            .one_hit => |hit| inverted.bm25Score(1, hit.norm_bits, global_doc_count, df, avg_dl, bm25_config),
                        };
                    }
                }
            }
            plans[segment_idx] = .{
                .segment_idx = segment_idx,
                .doc_offset = doc_offset,
                .score_upper_bound = upper_bound,
            };
            doc_offset = std.math.add(u32, doc_offset, seg.reader.doc_count) catch return error.CountOverflow;
        }
        if (use_segment_bound_planning) {
            stable_sort.sort(TextSegmentPlan, plans, {}, struct {
                fn lessThan(_: void, a: TextSegmentPlan, b: TextSegmentPlan) bool {
                    if (a.score_upper_bound == b.score_upper_bound) return a.segment_idx < b.segment_idx;
                    return a.score_upper_bound > b.score_upper_bound;
                }
            }.lessThan);
        }
        return plans;
    }

    fn searchInternal(
        self: *const IndexSnapshot,
        alloc: Allocator,
        field: []const u8,
        terms: []const []const u8,
        k: u32,
        override: ?distributed_stats_mod.TextFieldStats,
        bm25_config: inverted.BM25Config,
        diagnostics: ?*scorer_mod.SearchDiagnostics,
    ) !scorer_mod.SearchResults {
        const live_doc_count = self.liveDocCount();
        if (live_doc_count == 0 or terms.len == 0) return .{ .hits = try alloc.alloc(scorer_mod.ScoredHit, 0), .total_count = 0 };

        const global_doc_count = if (override) |stats| stats.global_doc_count else self.scoringDocCount();
        if (global_doc_count == 0) return .{ .hits = try alloc.alloc(scorer_mod.ScoredHit, 0), .total_count = 0 };
        const avg_dl = if (override) |stats| stats.avgDocLen() else self.avgDocLen(field);
        const bound_table = try self.bm25BoundTable(avg_dl, bm25_config);
        var term_doc_freq_stack: [16]u32 = undefined;
        const term_doc_freqs = if (terms.len <= term_doc_freq_stack.len)
            term_doc_freq_stack[0..terms.len]
        else
            try alloc.alloc(u32, terms.len);
        defer if (terms.len > term_doc_freq_stack.len) alloc.free(term_doc_freqs);
        // One visible segment can be a selected part of a larger sealed
        // collection. Only ordinary local snapshots can use its local DF.
        if (override == null and (self.segments.len > 1 or self.collection_doc_count != null)) {
            try self.termDocFreqs(alloc, field, terms, term_doc_freqs);
        } else for (terms, 0..) |term, i| {
            term_doc_freqs[i] = if (override) |stats| stats.termDocFreq(term) orelse try self.termDocFreq(alloc, field, term) else 0;
        }

        var collector = scorer_mod.TopKCollector.init(alloc, k);
        defer collector.deinit();

        const plans = try self.planTextSegments(alloc, field, terms, term_doc_freqs, global_doc_count, avg_dl, bm25_config);
        defer alloc.free(plans);
        if (diagnostics) |diag| diag.segments_considered +|= @intCast(plans.len);

        for (plans) |plan| {
            var segment_lease = try self.leaseSegment(plan.segment_idx);
            defer segment_lease.deinit();
            const seg = segment_lease.entry;
            // Strict inequality preserves deterministic tie-breaking: a
            // segment whose bound equals the threshold may still contain a
            // lower document ID at the cutoff.
            const threshold = collector.minCompetitiveScore();
            if (threshold > 0 and plan.score_upper_bound < threshold) {
                collector.markLowerBound();
                if (diagnostics) |diag| diag.segments_pruned +|= 1;
                continue;
            }
            seg.beginAccess();
            defer seg.endAccess();
            var inv_reader = (try seg.reader.invertedIndexScoped(alloc, field)) orelse {
                continue;
            };
            defer inv_reader.deinit();

            {
                seg.shared.lockDeletionShared();
                defer seg.shared.unlockDeletionShared();
                var wand = scorer_mod.WANDScorer.init(alloc, k, global_doc_count, avg_dl, bm25_config);
                defer wand.deinit();
                if (bound_table) |table| wand.setBoundTable(table);
                var added_terms: usize = 0;

                for (terms, 0..) |term, term_idx| {
                    const lookup_result = (try inv_reader.lookup(term)) orelse continue;
                    const iter = try lookup_result.iterator(alloc);

                    const block_max: ?inverted.BlockMaxInfo = switch (lookup_result) {
                        .postings => |p| p.block_max,
                        .one_hit => null,
                    };
                    const chunk_size: u32 = switch (lookup_result) {
                        .postings => |p| p.scoringChunkSize(),
                        .one_hit => 1024,
                    };

                    try wand.addTerm(
                        iter,
                        if (term_doc_freqs[term_idx] != 0) term_doc_freqs[term_idx] else lookup_result.docFreq(),
                        block_max,
                        chunk_size,
                        plan.doc_offset,
                    );
                    added_terms += 1;
                }

                if (added_terms == 0) {
                    continue;
                }
                if (diagnostics) |diag| diag.segments_searched +|= 1;

                var live_collector = LiveDocCollector{
                    .base = &collector,
                    .doc_offset = plan.doc_offset,
                };
                if (seg.shared.deleted) |*deleted| {
                    live_collector.deleted = deleted;
                }
                try wand.executeInto(&live_collector);
                if (diagnostics) |diag| diag.addWand(&wand);
            }
        }

        return collector.finishOwned();
    }

    /// Execute a filter across all segments, returning matching global doc IDs.
    pub fn executeFilter(self: *const IndexSnapshot, alloc: Allocator, filter: query_mod.Filter) ![]u32 {
        return query_mod.executeFilter(alloc, self, filter);
    }

    pub fn executeFilterBitmap(self: *const IndexSnapshot, alloc: Allocator, filter: query_mod.Filter) !roaring.RoaringBitmap {
        return query_mod.executeFilterBitmap(alloc, self, filter);
    }

    pub fn countFilterIntersection(
        self: *const IndexSnapshot,
        alloc: Allocator,
        filter: query_mod.Filter,
        global_docs: *const roaring.RoaringBitmap,
    ) !usize {
        return query_mod.countFilterIntersection(alloc, self, filter, global_docs);
    }

    /// Count filter matches without materializing global document IDs.
    pub fn countFilter(self: *const IndexSnapshot, alloc: Allocator, filter: query_mod.Filter) !usize {
        return query_mod.countFilter(alloc, self, filter);
    }

    threadlocal var test_segment_probes: ?*usize = null;

    fn physicalDocCount(self: *const IndexSnapshot) u64 {
        return if (self.segments.len == 0) 0 else self.segments[self.segments.len - 1].doc_end;
    }

    /// Map a global doc ID back to the segment and local doc ID.
    pub fn resolveDocId(self: *const IndexSnapshot, global_id: u32) ?struct { seg_idx: usize, local_id: u32 } {
        // Upper bound skips empty segments. The directory lives inline
        // with the immutable inventory, without a cache lock or allocation.
        var lo: usize = 0;
        var hi = self.segments.len;
        while (lo < hi) {
            if (builtin.is_test) if (test_segment_probes) |n| {
                n.* += 1;
            };
            const mid = lo + (hi - lo) / 2;
            if (self.segments[mid].doc_end <= global_id) lo = mid + 1 else hi = mid;
        }
        if (lo == self.segments.len) return null;
        const segment = &self.segments[lo];
        const base: u32 = @intCast(segment.doc_end - segment.reader.doc_count);
        return .{ .seg_idx = lo, .local_id = global_id - base };
    }

    /// Get a stored document by global doc ID.
    pub fn storedDoc(self: *const IndexSnapshot, global_id: u32) !?segment_mod.SegmentReader.StoredDocRef {
        const resolved = self.resolveDocId(global_id) orelse return null;
        (try self.readSegment(resolved.seg_idx)).noteAccess();
        return try (try self.readSegment(resolved.seg_idx)).reader.storedDoc(resolved.local_id);
    }

    /// Native IDs belong to the supplied read scope, never the segment cache.
    pub fn storedIdScoped(self: *const IndexSnapshot, alloc: Allocator, global_id: u32) !?[]const u8 {
        const resolved = self.resolveDocId(global_id) orelse return null;
        var segment_lease = try self.leaseSegment(resolved.seg_idx);
        defer segment_lease.deinit();
        segment_lease.entry.noteAccess();
        return segment_lease.entry.reader.storedIdScoped(alloc, resolved.local_id);
    }

    pub fn docOrdinal(self: *const IndexSnapshot, global_id: u32) !?u32 {
        const resolved = self.resolveDocId(global_id) orelse return null;
        var segment_lease = try self.leaseSegment(resolved.seg_idx);
        defer segment_lease.deinit();
        segment_lease.entry.noteAccess();
        return try segment_lease.entry.reader.docOrdinal(resolved.local_id);
    }

    /// Get and decompress a stored document by global doc ID into `alloc`.
    /// The caller owns the returned data.
    pub const DecompressedDoc = struct { id: []const u8, data: []u8 };

    pub const StoredDocBlockCache = segment_mod.SegmentReader.StoredDocBlockCache;

    /// Request-owned, bounded decoded blocks for ranked (not physical-order)
    /// result hydration. Returned identity/body expire on the next cache get.
    /// The snapshot must remain pinned until the cache is destroyed.
    pub fn prefetchStoredDoc(self: *const IndexSnapshot, global_id: u32) !void {
        const resolved = self.resolveDocId(global_id) orelse return error.StoredDocMissing;
        try self.segments[resolved.seg_idx].reader.encoded().prefetchStoredDoc(resolved.local_id);
    }

    pub fn storedDocWithBlockCache(self: *const IndexSnapshot, cache: *StoredDocBlockCache, global_id: u32) !?segment_mod.SegmentReader.StoredDocRef {
        const resolved = self.resolveDocId(global_id) orelse return null;
        const segment = try self.readSegment(resolved.seg_idx);
        segment.noteAccess();
        return cache.get(segment.reader.encoded(), resolved.local_id);
    }

    pub fn storedDocDecompressed(self: *const IndexSnapshot, alloc: Allocator, global_id: u32) !?DecompressedDoc {
        const resolved = self.resolveDocId(global_id) orelse return null;
        (try self.readSegment(resolved.seg_idx)).noteAccess();
        const result = (try (try self.readSegment(resolved.seg_idx)).reader.encoded().storedDocDecompressed(alloc, resolved.local_id)) orelse return null;
        return DecompressedDoc{ .id = result.id, .data = result.data };
    }

    /// Borrowed body until the cursor advances to another block. The snapshot
    /// must outlive the cursor. Native identities expire on every cursor get.
    pub fn storedDocWithCursor(self: *const IndexSnapshot, cursor: *segment_mod.SegmentReader.StoredDocCursor, global_id: u32) !?segment_mod.SegmentReader.StoredDocRef {
        const resolved = self.resolveDocId(global_id) orelse return null;
        const segment = try self.readSegment(resolved.seg_idx);
        segment.noteAccess();
        return cursor.get(segment.reader.encoded(), resolved.local_id);
    }

    pub fn docNumsForOrdinalsAlloc(self: *const IndexSnapshot, alloc: Allocator, ordinals: []const u32) ![]u32 {
        if (ordinals.len == 0) return try alloc.alloc(u32, 0);
        const sorted_ordinals = try alloc.dupe(u32, ordinals);
        defer alloc.free(sorted_ordinals);
        stable_sort.sort(u32, sorted_ordinals, {}, u32LessThan);
        const unique_ordinals = sorted_ordinals[0..uniqueSortedU32(sorted_ordinals)];

        const Membership = struct {
            values: []const u32,
            fn contains(membership: @This(), ordinal: u32) bool {
                return containsSortedU32(membership.values, ordinal);
            }
        };
        return self.docNumsForOrdinalMembershipAlloc(alloc, Membership{ .values = unique_ordinals });
    }

    /// Preserve compact resolved membership instead of expanding, copying and
    /// sorting a table-sized ordinal array before each text query.
    pub fn docNumsForOrdinalBitmapAlloc(self: *const IndexSnapshot, alloc: Allocator, ordinals: *const roaring.RoaringBitmap) ![]u32 {
        if (ordinals.cardinality() == 0) return try alloc.alloc(u32, 0);
        return self.docNumsForOrdinalMembershipAlloc(alloc, ordinals);
    }

    pub fn docNumsWithOrdinalsAlloc(self: *const IndexSnapshot, alloc: Allocator) ![]u32 {
        const All = struct {
            fn contains(_: @This(), _: u32) bool {
                return true;
            }
        };
        return self.docNumsForOrdinalMembershipAlloc(alloc, All{});
    }

    /// Stream directly into compact membership without a corpus-sized u32
    /// result array. Check request control even across deleted/sparse rows.
    fn graphOrdinalNavigation(self: *IndexSnapshot, control: query_mod.ExecutionControl) !?*GraphOrdinalNavigation {
        const cache = &self.graph_predicates;
        if (cache.acquireOrdinalNavigation()) |navigation| return navigation;
        if (!self.graph_ordinal_mutex.tryLock()) return null;
        defer self.graph_ordinal_mutex.unlock();
        if (cache.acquireOrdinalNavigation()) |navigation| return navigation;
        if (self.graph_ordinal_incomplete) return null;
        const manager = self.graph_predicates.manager.load(.acquire) orelse return null;
        const total = std.math.cast(u32, self.physicalDocCount()) orelse return error.Overflow;
        const bytes = @as(usize, total) * @sizeOf(GraphOrdinalNavigation.Entry) + @sizeOf(GraphOrdinalNavigation);
        if (bytes > 32 * 1024 * 1024 or !cache.ensureReclaimer(manager)) return null;
        if (manager.admissionDecision(.graph_predicate_cache, bytes).pressure != .normal) return null;
        if (!try self.hasDocOrdinalCoverage()) {
            self.graph_ordinal_incomplete = true;
            return null;
        }
        if (!cache.reserve(bytes)) return null;
        var owned = true;
        defer if (owned) {
            _ = cache.resident_bytes.fetchSub(bytes, .acq_rel);
        };
        var reservation = manager.reserveWithoutReclaim(.graph_predicate_cache, bytes) catch return null;
        defer if (owned) reservation.release();
        const alloc = @import("antfly_platform").allocator.reclaimingScratch(self.alloc);
        const entries = alloc.alloc(GraphOrdinalNavigation.Entry, total) catch return null;
        defer if (owned) alloc.free(entries);
        var offset: u32 = 0;
        for (self.segments, 0..) |segment, segment_index| {
            try control.check();
            var lease = try self.leaseSegment(segment_index);
            defer lease.deinit();
            var cursor = try segment_mod.DocOrdinalCursor.init(lease.entry.reader.encoded());
            for (0..segment.reader.doc_count) |local| {
                if (local % 256 == 0) try control.check();
                const ordinal = (try cursor.get(@intCast(local))) orelse {
                    self.graph_ordinal_incomplete = true;
                    return null;
                };
                const doc = offset + @as(u32, @intCast(local));
                entries[doc] = .{ .ordinal = ordinal, .doc = doc };
            }
            offset += segment.reader.doc_count;
        }
        const Order = struct {
            fn less(_: void, a: GraphOrdinalNavigation.Entry, b: GraphOrdinalNavigation.Entry) bool {
                return if (a.ordinal == b.ordinal) a.doc < b.doc else a.ordinal < b.ordinal;
            }
        };
        stable_sort.sort(GraphOrdinalNavigation.Entry, entries, {}, Order.less);
        try control.check();
        const navigation = alloc.create(GraphOrdinalNavigation) catch return null;
        defer if (owned) alloc.destroy(navigation);
        if (!cache.mutex.tryLock()) return null;
        defer cache.mutex.unlock();
        if (cache.ordinal_navigation != null) return null;
        navigation.* = .{ .entries = entries, .refs = .init(2), .owner = cache, .alloc = alloc, .reservation = reservation };
        cache.ordinal_navigation = navigation;
        owned = false;
        return navigation;
    }

    /// The directory maps physical documents, including deleted copies.
    /// Callers still apply the active segment deletion mask when probing.
    pub const GraphFrontierDocs = struct {
        bitmap: roaring.RoaringBitmap,
        ordinals: std.AutoHashMapUnmanaged(u32, u32) = .empty,
        alloc: Allocator,

        fn init(alloc: Allocator) GraphFrontierDocs {
            return .{ .bitmap = roaring.RoaringBitmap.init(alloc), .alloc = alloc };
        }

        pub fn deinit(self: *GraphFrontierDocs) void {
            self.bitmap.deinit();
            self.ordinals.deinit(self.alloc);
        }

        pub fn add(self: *GraphFrontierDocs, doc: u32, ordinal: u32) !void {
            try self.bitmap.add(doc);
            try self.ordinals.put(self.alloc, doc, ordinal);
        }
    };

    const LiveGraphFrontier = struct {
        target: *GraphFrontierDocs,
        shared: *SegmentShared,
        offset: u32,
        control: query_mod.ExecutionControl,
        newest_by_key: ?*std.AutoHashMapUnmanaged(u32, u32) = null,

        fn isLive(self: LiveGraphFrontier, doc: u32) !bool {
            const deleted = blk: {
                try self.shared.lockDeletionSharedWithControl(self.control);
                defer self.shared.unlockDeletionShared();
                break :blk if (self.shared.deleted) |mask| mask.contains(doc - self.offset) else false;
            };
            return !deleted;
        }

        pub fn add(self: LiveGraphFrontier, doc: u32, ordinal: u32) !void {
            if (!try self.isLive(doc)) return;
            try self.record(doc, ordinal);
        }

        fn record(self: LiveGraphFrontier, doc: u32, ordinal: u32) !void {
            if (self.newest_by_key) |newest| {
                const slot = try newest.getOrPut(self.target.alloc, ordinal);
                if (!slot.found_existing or slot.value_ptr.* < doc) slot.value_ptr.* = doc;
                return;
            }
            try self.target.add(doc, ordinal);
        }

        // Read keys and build candidates without the deletion lock. Subtract
        // the whole segment's current mask at one cut, including on cache hits.
        fn publishMembers(self: LiveGraphFrontier, local: *roaring.RoaringBitmap) !void {
            if (local.isEmpty()) return;
            {
                try self.shared.lockDeletionSharedWithControl(self.control);
                defer self.shared.unlockDeletionShared();
                if (self.shared.deleted) |*mask| local.andNotWith(mask);
            }
            if (local.isEmpty()) return;
            try self.control.check();
            if (self.offset == 0) return self.target.bitmap.orWith(local);
            var shifted = try local.addOffset(self.offset);
            defer shifted.deinit();
            try self.target.bitmap.orWith(&shifted);
        }
    };

    fn seekGraphSegmentFrontier(
        segment: *const SegmentEntry,
        frontier: anytype,
        control: query_mod.ExecutionControl,
        offset: u32,
        docs: *GraphFrontierDocs,
    ) !bool {
        const inverse = (try segment_mod.InverseDocOrdinalReader.init(segment.reader.encoded())) orelse return false;
        const live = LiveGraphFrontier{ .target = docs, .shared = segment.shared, .offset = offset, .control = control };
        var keys = frontier.keyIterator();
        while (keys.next()) |key| {
            try control.check();
            try inverse.addMatches(key.*, offset, live, control);
        }
        return true;
    }

    fn addGraphNavigationFrontier(
        self: *const IndexSnapshot,
        navigation: *const GraphOrdinalNavigation,
        frontier: anytype,
        control: query_mod.ExecutionControl,
        docs: *GraphFrontierDocs,
    ) !void {
        var keys = frontier.keyIterator();
        while (keys.next()) |key| {
            try control.check();
            var low: usize = 0;
            var high = navigation.entries.len;
            while (low < high) {
                const middle = low + (high - low) / 2;
                if (navigation.entries[middle].ordinal < key.*) low = middle + 1 else high = middle;
            }
            while (low < navigation.entries.len and navigation.entries[low].ordinal == key.*) : (low += 1) {
                try control.check();
                const doc = navigation.entries[low].doc;
                const resolved = self.resolveDocId(doc) orelse return error.InvalidSegment;
                const base = doc - resolved.local_id;
                const segment = &self.segments[resolved.seg_idx];
                const live = LiveGraphFrontier{ .target = docs, .shared = segment.shared, .offset = base, .control = control };
                try live.add(doc, key.*);
            }
        }
    }

    pub fn graphOrdinalScanCost(self: *IndexSnapshot) u64 {
        if (self.graph_predicates.acquireOrdinalNavigation()) |navigation| {
            navigation.release();
            return 0;
        }
        var count: u64 = 0;
        for (self.segments) |*segment| {
            if (segment.liveDocCount() == 0 or segment.reader.hasSection(segment_mod.doc_ordinals_field, .synonym)) continue;
            const weight: u64 = if (segment.reader.hasSection(segment_mod.doc_ordinals_field, .doc_ordinals)) 1 else 4;
            count +|= @as(u64, segment.reader.doc_count) * weight;
        }
        return count;
    }

    pub fn graphFrontierDocNumsAlloc(self: *IndexSnapshot, alloc: Allocator, frontier: anytype, control: query_mod.ExecutionControl) !GraphFrontierDocs {
        var scanned = roaring.RoaringBitmap.init(alloc);
        defer scanned.deinit();
        return self.extendGraphFrontierDocNumsAlloc(alloc, frontier, null, &scanned, &scanned, control);
    }

    pub fn collectGraphKeyFrontierDocNumsAlloc(self: *const IndexSnapshot, alloc: Allocator, frontier: std.AutoHashMapUnmanaged(u32, []const u8), control: query_mod.ExecutionControl) !GraphFrontierDocs {
        return try self.collectKeyDocNumsAlloc(alloc, frontier, control, false, null);
    }

    pub fn collectSortKeyFrontierDocNumsAlloc(self: *const IndexSnapshot, alloc: Allocator, frontier: std.AutoHashMapUnmanaged(u32, []const u8), control: query_mod.ExecutionControl, projection: *SortOrdinalBatchProjection) !GraphFrontierDocs {
        projection.key_batches +|= 1;
        try projection.ensureSegments(alloc, self.segments.len);
        return self.collectKeyDocNumsAlloc(alloc, frontier, control, false, projection);
    }

    pub fn collectParentKeyDocNumsAlloc(self: *const IndexSnapshot, alloc: Allocator, frontier: std.AutoHashMapUnmanaged(u32, []const u8), control: query_mod.ExecutionControl) !GraphFrontierDocs {
        return try self.collectKeyDocNumsAlloc(alloc, frontier, control, true, null);
    }

    const KeyMembership = struct {
        keys: std.StringHashMapUnmanaged(void),
        result_alloc: Allocator,
    };

    /// Document filters need membership only. A single parent can match
    /// millions of members, so never materialize a doc-to-ordinal hash table.
    /// Only the resulting bitmap lives beyond the lookup.
    pub fn storedKeyMembershipAlloc(
        self: *const IndexSnapshot,
        result_alloc: Allocator,
        scratch: Allocator,
        keys: std.StringHashMapUnmanaged(void),
        control: query_mod.ExecutionControl,
        match_parent: bool,
    ) !roaring.RoaringBitmap {
        const input = KeyMembership{ .keys = keys, .result_alloc = result_alloc };
        var docs = try self.collectKeyDocNumsAlloc(scratch, input, control, match_parent, null);
        defer docs.ordinals.deinit(docs.alloc);
        return docs.bitmap;
    }

    // Historical text segments may carry physical primary or relational
    // keys. Hash them with their public ID so document filters can find
    // either form in the same directory. Graph and sort joins still
    // compare the exact projected bytes, including the storage kind.
    fn storedRowId(alloc: Allocator, key: []const u8) !?[]const u8 {
        const keys = @import("storage/internal_keys.zig");
        if (!keys.isInternalUserKey(key)) return null;
        const kind = key[key.len - 1];
        if (kind != keys.primary_kind and kind != keys.relational_row_kind) return null;
        if (!keys.isStoredDocumentRowKey(key)) return null;
        const body = key[1 .. key.len - 3];
        return try keys.decodeBodyView(body) orelse try keys.decodeBodyAlloc(alloc, body);
    }

    fn storedProjectionHash(alloc: Allocator, key: []const u8) !u64 {
        return std.hash.Wyhash.hash(0, try storedRowId(alloc, key) orelse key);
    }

    fn storedProjectionKey(alloc: Allocator, key: []const u8, match_parent: bool) ![]const u8 {
        const internal_keys = @import("storage/internal_keys.zig");
        if (match_parent and (internal_keys.isChunkArtifactRecordKey(key) or internal_keys.isAssetArtifactKey(key) or internal_keys.isDocumentUnitArtifactRecordKey(key))) {
            const end = internal_keys.findComponentTerminator(key, 1) orelse return error.InvalidSegment;
            const body = key[1..end];
            return try internal_keys.decodeBodyView(body) orelse try internal_keys.decodeBodyAlloc(alloc, body);
        }
        return key;
    }

    fn reclaimStoredKeyDirectories(raw: *anyopaque, target: u64) u64 {
        const shared: *SegmentShared = @ptrCast(@alignCast(raw));
        if (!shared.stored_key_directory_lock.tryLock()) return 0;
        defer shared.stored_key_directory_lock.unlock();
        var released: u64 = 0;
        for (&shared.stored_key_directories) |*slot| {
            if (released >= target) break;
            const directory = slot.* orelse continue;
            if (directory.refs.load(.acquire) != 1) continue;
            slot.* = null;
            released += directory.entries.len * @sizeOf(StoredKeyDirectory.Entry) + @sizeOf(StoredKeyDirectory);
            directory.release();
        }
        return released;
    }

    fn storedKeyDirectory(
        self: *const IndexSnapshot,
        segment: *const SegmentEntry,
        scratch: *segment_mod.SegmentReadScratch,
        match_parent: bool,
        control: query_mod.ExecutionControl,
        sort_projection: ?*SortOrdinalBatchProjection,
    ) !?*StoredKeyDirectory {
        const shared = segment.shared;
        const mode = @intFromBool(match_parent);
        const slot = &shared.stored_key_directories[mode];
        const flight_slot = &shared.stored_key_directory_flights[mode];
        const room = @as(usize, segment.reader.doc_count) * @sizeOf(StoredKeyDirectory.Entry);
        const manager = self.graph_predicates.manager.load(.acquire);
        if (manager == null and room > 16 * 1024 * 1024) return null;
        const io: ?std.Io = if (comptime @import("builtin").os.tag == .freestanding)
            self.read_context_io
        else
            self.read_context_io orelse std.Io.Threaded.global_single_threaded.io();

        const flight = while (true) {
            try control.check();
            if (!shared.stored_key_directory_lock.tryLock()) {
                spinOrYield();
                continue;
            }
            if (slot.*) |directory| {
                _ = directory.refs.fetchAdd(1, .monotonic);
                shared.stored_key_directory_lock.unlock();
                return directory;
            }
            if (flight_slot.*) |active| {
                _ = active.refs.fetchAdd(1, .monotonic);
                shared.stored_key_directory_lock.unlock();
                defer active.release(shared.allocator);
                while (active.outcome.load(.acquire) == .pending) {
                    try control.check();
                    if (io) |runtime| {
                        active.ready.waitTimeout(runtime, .{ .duration = .{ .clock = .awake, .raw = .fromMilliseconds(2) } }) catch |err| switch (err) {
                            error.Timeout => {},
                            else => return err,
                        };
                    } else spinOrYield();
                }
                switch (active.outcome.load(.acquire)) {
                    .unavailable => return null,
                    .failed => return active.failure.?,
                    else => {},
                }
                // Interrupted builders leave the next live reader free to retry.
                continue;
            }
            if (sort_projection) |projection| {
                // A single batch is cheaper as a bounded scan on a cold
                // segment. Only recurring lookups can amortize the sort.
                if (projection.key_batches < 2 or manager == null or
                    (!projection.spill_disabled and segment.reader.doc_count > projection.remaining_scan_rows))
                {
                    shared.stored_key_directory_lock.unlock();
                    return null;
                }
            }
            if (manager) |owner| {
                if (shared.stored_key_directory_reclaimer == 0) {
                    shared.stored_key_directory_reclaimer = owner.registerReclaimer(.graph_predicate_cache, shared, reclaimStoredKeyDirectories) catch {
                        shared.stored_key_directory_lock.unlock();
                        return null;
                    };
                    shared.stored_key_directory_manager = owner;
                }
            }
            const new = shared.allocator.create(StoredKeyDirectoryFlight) catch {
                shared.stored_key_directory_lock.unlock();
                return null;
            };
            new.* = .{};
            flight_slot.* = new;
            shared.stored_key_directory_lock.unlock();
            break new;
        };
        var directory_out: ?*StoredKeyDirectory = null;
        var failure: ?anyerror = null;
        defer {
            while (!shared.stored_key_directory_lock.tryLock()) spinOrYield();
            slot.* = directory_out;
            flight_slot.* = null;
            flight.failure = failure;
            const outcome: StoredKeyDirectoryFlight.Outcome = if (directory_out != null) .built else if (failure) |err| switch (err) {
                error.InvalidSegment, error.CrcMismatch => .failed,
                else => .interrupted,
            } else .unavailable;
            flight.outcome.store(outcome, .release);
            shared.stored_key_directory_lock.unlock();
            if (io) |runtime| flight.ready.set(runtime);
            flight.release(shared.allocator);
        }
        directory_out = buildStoredKeyDirectory(segment, scratch, match_parent, manager, room, control, sort_projection) catch |err| {
            failure = err;
            return err;
        };
        return directory_out;
    }

    fn buildStoredKeyDirectory(
        segment: *const SegmentEntry,
        scratch: *segment_mod.SegmentReadScratch,
        match_parent: bool,
        manager: ?*resource_manager_mod.ResourceManager,
        room: usize,
        control: query_mod.ExecutionControl,
        sort_projection: ?*SortOrdinalBatchProjection,
    ) !?*StoredKeyDirectory {
        var reservation: ?resource_manager_mod.Reservation = if (manager) |owner|
            owner.reserveWithoutReclaim(.graph_predicate_cache, room + @sizeOf(StoredKeyDirectory)) catch return null
        else
            null;
        var published = false;
        defer if (!published) {
            if (reservation) |*charge| charge.release();
        };
        const alloc = segment.shared.allocator;
        const entries = alloc.alloc(StoredKeyDirectory.Entry, segment.reader.doc_count) catch return null;
        defer if (!published) alloc.free(entries);
        if (sort_projection) |projection| {
            if (!projection.spill_disabled) try projection.chargeScan(segment.reader.doc_count);
        }
        var used: usize = 0;
        for (0..segment.reader.doc_count) |i| {
            if (i % 256 == 0) try control.check();
            const doc: u32 = @intCast(i);
            scratch.reset();
            const key = (try segment.reader.storedIdScoped(scratch.allocator(), doc)) orelse continue;
            const projected = try storedProjectionKey(scratch.allocator(), key, match_parent);
            entries[used] = .{ .hash = try storedProjectionHash(scratch.allocator(), projected), .doc = doc };
            used += 1;
        }
        // Unused slots sort last. Keep the exact allocation extent for release.
        for (entries[used..]) |*entry| entry.* = .{ .hash = std.math.maxInt(u64), .doc = std.math.maxInt(u32) };
        const Order = struct {
            fn less(_: void, left: StoredKeyDirectory.Entry, right: StoredKeyDirectory.Entry) bool {
                return left.hash < right.hash;
            }
        };
        stable_sort.sort(StoredKeyDirectory.Entry, entries[0..used], {}, Order.less);
        try control.check();
        const directory = alloc.create(StoredKeyDirectory) catch return null;
        directory.* = .{ .entries = entries, .reservation = reservation, .alloc = alloc };
        published = true;
        return directory;
    }

    fn collectKeyDocNumsAlloc(self: *const IndexSnapshot, alloc: Allocator, input: anytype, control: query_mod.ExecutionControl, match_parent: bool, sort_projection: ?*SortOrdinalBatchProjection) !GraphFrontierDocs {
        // Graph/sort lookups retain the caller's ordinal for each key.
        // Membership already owns a deduplicated key set for both directory
        // probes and scan fallback. No secondary maps in that specialization.
        const membership = @TypeOf(input) == KeyMembership;
        const frontier = if (membership) input.keys else input;
        const prefer_directory = !membership and sort_projection != null;
        var docs = GraphFrontierDocs.init(if (membership) input.result_alloc else alloc);
        errdefer docs.deinit();
        if (frontier.count() == 0) return docs;
        var newest_by_key: std.AutoHashMapUnmanaged(u32, u32) = .empty;
        defer newest_by_key.deinit(alloc);
        var keys: std.StringHashMapUnmanaged(u32) = .empty;
        defer keys.deinit(alloc);
        var sorted_keys: ?[]SortOrdinalBatchProjection.WantedKey = null;
        defer if (sorted_keys) |items| alloc.free(items);
        var scratch = segment_mod.SegmentReadScratch.init(alloc, 64 * 1024);
        defer scratch.deinit();
        var offset: u32 = 0;
        for (self.segments, 0..) |segment, index| {
            try control.check();
            defer offset += segment.reader.doc_count;
            if (segment.liveDocCount() == 0) continue;
            var lease = try self.leaseSegment(index);
            defer lease.deinit();
            const live = LiveGraphFrontier{
                .target = &docs,
                .shared = lease.entry.shared,
                .offset = offset,
                .control = control,
                .newest_by_key = if (prefer_directory) &newest_by_key else null,
            };
            if (!membership) if (sort_projection) |projection| {
                if (!projection.spill_disabled) {
                    if (projection.key_ranges[index]) |range| {
                        if (sorted_keys == null) sorted_keys = try SortOrdinalBatchProjection.sortWantedKeys(alloc, frontier);
                        if (projection.readKeySpill(range, sorted_keys.?, live)) |_| {
                            continue;
                        } else |err| {
                            if (!projection.disableSpill(err)) return err;
                        }
                    }
                }
            };
            var local = roaring.RoaringBitmap.init(alloc);
            defer local.deinit();
            if (prefer_directory or frontier.count() *| 8 < segment.reader.doc_count) {
                const cached = self.storedKeyDirectory(lease.entry, &scratch, match_parent, control, sort_projection) catch |err| switch (err) {
                    error.QueryCandidateBudgetExceeded => null,
                    else => return err,
                };
                if (cached) |directory| {
                    defer directory.release();
                    var wanted = frontier.iterator();
                    while (wanted.next()) |entry| {
                        try control.check();
                        const key = if (membership) entry.key_ptr.* else entry.value_ptr.*;
                        scratch.reset();
                        const hash = try storedProjectionHash(scratch.allocator(), key);
                        var low: usize = 0;
                        var high = directory.entries.len;
                        while (low < high) {
                            const mid = low + (high - low) / 2;
                            if (directory.entries[mid].hash < hash) low = mid + 1 else high = mid;
                        }
                        for (directory.entries[low..]) |candidate| {
                            if (candidate.hash != hash or candidate.doc == std.math.maxInt(u32)) break;
                            try control.check();
                            scratch.reset();
                            const stored = (try lease.entry.reader.storedIdScoped(scratch.allocator(), candidate.doc)) orelse continue;
                            const projected = try storedProjectionKey(scratch.allocator(), stored, match_parent);
                            if (!std.mem.eql(u8, key, projected)) {
                                if (!membership) continue;
                                const id = try storedRowId(scratch.allocator(), stored) orelse continue;
                                if (!std.mem.eql(u8, key, id)) continue;
                            }
                            if (membership) try local.add(candidate.doc) else try live.add(offset + candidate.doc, entry.key_ptr.*);
                        }
                    }
                    if (membership) try live.publishMembers(&local);
                    continue;
                }
            }
            if (!membership and keys.count() == 0) {
                var wanted = frontier.iterator();
                while (wanted.next()) |entry| {
                    try control.check();
                    try keys.put(alloc, entry.value_ptr.*, entry.key_ptr.*);
                }
            }
            if (!membership) if (sort_projection) |projection| {
                if (!projection.spill_disabled and segment.reader.doc_count > projection.remaining_scan_rows) {
                    if (projection.buildKeySpill(alloc, self, lease.entry, offset, control)) |range| {
                        projection.key_ranges[index] = range;
                        if (sorted_keys == null) sorted_keys = try SortOrdinalBatchProjection.sortWantedKeys(alloc, frontier);
                        if (projection.readKeySpill(range, sorted_keys.?, live)) |_| {
                            continue;
                        } else |err| {
                            if (!projection.disableSpill(err)) return err;
                        }
                    } else |err| {
                        if (!projection.disableSpill(err)) return err;
                    }
                }
                if (!projection.spill_disabled) try projection.chargeScan(segment.reader.doc_count);
            };
            for (0..segment.reader.doc_count) |i| {
                if (i % 256 == 0) try control.check();
                const doc: u32 = @intCast(i);
                if (!membership) {
                    try lease.entry.shared.lockDeletionSharedWithControl(control);
                    defer lease.entry.shared.unlockDeletionShared();
                    if (lease.entry.shared.deleted) |deleted| if (deleted.contains(doc)) continue;
                }
                scratch.reset();
                const key = (try lease.entry.reader.storedIdScoped(scratch.allocator(), doc)) orelse continue;
                const projected = try storedProjectionKey(scratch.allocator(), key, match_parent);
                if (membership) {
                    if (!frontier.contains(projected)) {
                        const id = try storedRowId(scratch.allocator(), key) orelse continue;
                        if (!frontier.contains(id)) continue;
                    }
                    try local.add(doc);
                } else if (keys.get(projected)) |slot| try live.add(offset + doc, slot);
            }
            if (membership) try live.publishMembers(&local);
        }
        var newest = newest_by_key.iterator();
        while (newest.next()) |match| try docs.add(match.value_ptr.*, match.key_ptr.*);
        return docs;
    }

    pub fn collectOrdinalSortFrontierAlloc(self: *const IndexSnapshot, alloc: Allocator, ordinals: []const u32, control: query_mod.ExecutionControl) !GraphFrontierDocs {
        var out = GraphFrontierDocs.init(alloc);
        errdefer out.deinit();
        var frontier: std.AutoHashMapUnmanaged(u32, void) = .empty;
        defer frontier.deinit(alloc);
        for (ordinals) |ordinal| {
            try control.check();
            try frontier.put(alloc, ordinal, {});
        }
        var offset: u32 = 0;
        for (self.segments, 0..) |segment, i| {
            try control.check();
            defer offset += segment.reader.doc_count;
            if (segment.liveDocCount() == 0) continue;
            var lease = try self.leaseSegment(i);
            defer lease.deinit();
            if (ordinals.len *| 16 < segment.reader.doc_count) {
                var segment_docs = GraphFrontierDocs.init(alloc);
                defer segment_docs.deinit();
                const used_inverse = seekGraphSegmentFrontier(lease.entry, frontier, control, offset, &segment_docs) catch |err| switch (err) {
                    error.InvalidSegment, error.CrcMismatch => false,
                    else => return err,
                };
                if (used_inverse) {
                    var pairs = segment_docs.ordinals.iterator();
                    while (pairs.next()) |pair| try out.add(pair.key_ptr.*, pair.value_ptr.*);
                    continue;
                }
            }
            const live = LiveGraphFrontier{ .target = &out, .shared = lease.entry.shared, .offset = offset, .control = control };
            var cursor = try segment_mod.DocOrdinalCursor.init(lease.entry.reader.encoded());
            for (0..segment.reader.doc_count) |doc| {
                if (doc % 256 == 0) try control.check();
                const local: u32 = @intCast(doc);
                const ordinal = (try cursor.get(local)) orelse continue;
                if (frontier.contains(ordinal)) try live.add(offset + local, ordinal);
            }
        }
        return out;
    }

    /// Request-local fallback for cursor counts. Seek modern sidecars and
    /// reuse admitted legacy ordinal navigation across candidate batches.
    pub const SortOrdinalBatchProjection = struct {
        const inline_ordinal_limit = 4096;
        const CachedOrdinals = struct {
            pairs: []u64,
            used: usize = 0,
            reservation: ?resource_manager_mod.Reservation = null,

            fn deinit(self: *CachedOrdinals, alloc: Allocator) void {
                alloc.free(self.pairs);
                if (self.reservation) |*reservation| reservation.release();
            }
        };
        const spill = @import("sql/spill.zig");
        const Datum = @import("sql/scalar.zig").Datum;

        const SpillRange = struct {
            start: u64,
            end: u64,
            bounds: ?segment_mod.InverseDocOrdinalReader.OrdinalBounds = null,
        };

        const KeyPrefix = struct {
            bytes: [16]u8 = undefined,
            len: u8,

            fn fromKey(key: []const u8) KeyPrefix {
                const len = @min(key.len, 16);
                var prefix = KeyPrefix{ .len = @intCast(len) };
                @memcpy(prefix.bytes[0..len], key[0..len]);
                return prefix;
            }

            fn compare(self: *const KeyPrefix, key: []const u8) std.math.Order {
                return std.mem.order(u8, self.bytes[0..self.len], key[0..@min(key.len, self.bytes.len)]);
            }
        };
        const KeyRun = struct {
            start: u64,
            end: u64,
            min: KeyFence,
            max: KeyFence,
        };
        const KeyFence = struct {
            prefix: KeyPrefix,
            offset: u64 = 0,
            length: usize = 0,

            fn compare(self: KeyFence, file: *spill.File, key: []const u8) !std.math.Order {
                const order = self.prefix.compare(key);
                if (order != .eq or self.length == self.prefix.len) {
                    return if (order == .eq) std.math.order(self.length, key.len) else order;
                }
                return compareKeySpill(file, self.offset, self.length, key);
            }
        };

        spill_disabled: bool = builtin.os.tag == .freestanding,
        spill_control: query_mod.ExecutionControl = .{},
        spill_manager: ?spill.Manager = null,

        ordinal_file: ?spill.File = null,
        ordinal_ranges: []?SpillRange = &.{},
        key_file: ?spill.File = null,
        key_index: ?spill.File = null,
        key_ranges: []?KeyRun = &.{},
        remaining_scan_rows: u64 = 0,
        key_batches: u64 = 0,
        attempted_navigation: bool = false,
        navigation: ?*GraphOrdinalNavigation = null,
        ordinal_cache: []?CachedOrdinals = &.{},
        cached_ordinal_count: usize = 0,
        scanned: std.DynamicBitSetUnmanaged = .{},
        bounds: []?segment_mod.InverseDocOrdinalReader.OrdinalBounds = &.{},

        fn disableSpill(self: *@This(), err: anyerror) bool {
            if (!spill.searchSpillUnavailable(err)) return false;
            self.spill_disabled = true;
            self.closeSpill();
            self.attempted_navigation = false;
            return true;
        }

        fn chargeScan(self: *@This(), rows: u32) !void {
            if (rows > self.remaining_scan_rows) return error.QueryCandidateBudgetExceeded;
            self.remaining_scan_rows -= rows;
        }

        fn firstAtLeast(values: []const u32, target: u64) usize {
            var low: usize = 0;
            var high = values.len;
            while (low < high) {
                const mid = low + (high - low) / 2;
                if (values[mid] < target) low = mid + 1 else high = mid;
            }
            return low;
        }

        fn closeSpill(self: *@This()) void {
            if (self.ordinal_file) |*file| file.close();
            if (self.key_file) |*file| file.close();
            if (self.key_index) |*file| file.close();
            self.ordinal_file = null;
            self.key_file = null;
            self.key_index = null;
            if (self.spill_manager) |*manager| manager.deinit();
            self.spill_manager = null;
        }

        pub fn deinit(self: *@This(), alloc: Allocator) void {
            self.closeSpill();
            alloc.free(self.ordinal_ranges);
            alloc.free(self.key_ranges);
            if (self.navigation) |navigation| navigation.release();
            for (self.ordinal_cache) |*slot| if (slot.*) |*cache| cache.deinit(alloc);
            alloc.free(self.ordinal_cache);
            self.scanned.deinit(alloc);
            alloc.free(self.bounds);
        }

        pub fn project(
            self: *@This(),
            alloc: Allocator,
            snapshot: *IndexSnapshot,
            ordinals: []const u32,
            control: query_mod.ExecutionControl,
        ) !GraphFrontierDocs {
            var out = GraphFrontierDocs.init(alloc);
            errdefer out.deinit();
            if (ordinals.len == 0) return out;
            if (self.navigation) |navigation| {
                try addNavigation(snapshot, alloc, navigation, ordinals, control, &out);
                return out;
            }
            try self.ensureSegments(alloc, snapshot.segments.len);
            const sorted = try alloc.dupe(u32, ordinals);
            defer alloc.free(sorted);
            stable_sort.ids(u32, sorted);
            var wanted: std.AutoHashMapUnmanaged(u32, void) = .empty;
            defer wanted.deinit(alloc);
            var newest_scanned: std.AutoHashMapUnmanaged(u32, u32) = .empty;
            defer newest_scanned.deinit(alloc);
            var offset: u32 = 0;
            for (snapshot.segments, 0..) |segment, i| {
                try control.check();
                defer offset += segment.reader.doc_count;
                if (segment.liveDocCount() == 0 or self.scanned.isSet(i)) continue;
                if (self.ordinal_cache[i]) |cache| {
                    try readCachedOrdinals(cache.pairs[0..cache.used], sorted, .{
                        .target = &out,
                        .shared = segment.shared,
                        .offset = offset,
                        .control = control,
                    });
                    continue;
                }
                if (!self.spill_disabled) {
                    if (self.ordinal_ranges[i]) |range| {
                        const live = LiveGraphFrontier{ .target = &out, .shared = segment.shared, .offset = offset, .control = control };
                        if (readOrdinalSpill(&self.ordinal_file.?, range, sorted, live)) |_| {
                            continue;
                        } else |err| {
                            if (!self.disableSpill(err)) return err;
                        }
                    }
                }
                if (self.bounds[i]) |bounds| {
                    if (firstAtLeast(sorted, bounds.min) == firstAtLeast(sorted, @as(u64, bounds.max) + 1)) continue;
                }
                var lease = try snapshot.leaseSegment(i);
                defer lease.deinit();
                var found = GraphFrontierDocs.init(alloc);
                defer found.deinit();
                const seek = seekBounded(lease.entry, sorted, control, offset, &found, &self.bounds[i]) catch |err| switch (err) {
                    error.InvalidSegment, error.CrcMismatch => false,
                    else => return err,
                };
                if (seek) {
                    var matches = found.ordinals.iterator();
                    while (matches.next()) |match| try out.add(match.key_ptr.*, match.value_ptr.*);
                    continue;
                }
                if (!lease.entry.reader.hasSection(segment_mod.doc_ordinals_field, .doc_ordinals)) {
                    self.scanned.set(i);
                    continue;
                }
                const retain_segment = segment.reader.doc_count <= inline_ordinal_limit -| self.cached_ordinal_count;
                if (!retain_segment and !self.attempted_navigation) {
                    self.attempted_navigation = true;
                    self.navigation = snapshot.graph_predicates.acquireOrdinalNavigation();
                    if (self.navigation) |navigation| {
                        try addNavigation(snapshot, alloc, navigation, ordinals, control, &out);
                        return out;
                    }
                }
                if (!retain_segment and !self.spill_disabled) {
                    if (self.buildOrdinalSpill(alloc, snapshot, lease.entry, offset, control)) |range| {
                        self.ordinal_ranges[i] = range;
                        const live = LiveGraphFrontier{ .target = &out, .shared = segment.shared, .offset = offset, .control = control };
                        if (readOrdinalSpill(&self.ordinal_file.?, range, sorted, live)) |_| {
                            continue;
                        } else |err| {
                            if (!self.disableSpill(err)) return err;
                        }
                    } else |err| {
                        if (!self.disableSpill(err)) return err;
                    }
                }
                const cache_segment = self.cacheOrdinals(alloc, snapshot, i, segment.reader.doc_count);
                const cache = if (cache_segment) &self.ordinal_cache[i].? else null;
                if (!cache_segment and wanted.count() == 0) {
                    try wanted.ensureTotalCapacity(alloc, @intCast(sorted.len));
                    for (sorted) |ordinal| wanted.putAssumeCapacity(ordinal, {});
                }
                if (cache_segment) self.remaining_scan_rows -|= segment.reader.doc_count;
                const live = LiveGraphFrontier{
                    .target = &out,
                    .shared = segment.shared,
                    .offset = offset,
                    .control = control,
                    .newest_by_key = &newest_scanned,
                };
                var cursor = try segment_mod.DocOrdinalCursor.init(lease.entry.reader.encoded());
                for (0..segment.reader.doc_count) |doc| {
                    if (doc % 256 == 0) try control.check();
                    const local: u32 = @intCast(doc);
                    const ordinal = (try cursor.get(local)) orelse continue;
                    const global = offset + local;
                    if (cache) |run| {
                        run.pairs[run.used] = (@as(u64, ordinal) << 32) | global;
                        run.used += 1;
                    } else if (wanted.contains(ordinal)) try live.add(global, ordinal);
                }
                if (cache) |run| {
                    const pairs = run.pairs[0..run.used];
                    stable_sort.ids(u64, pairs);
                    try readCachedOrdinals(pairs, sorted, .{
                        .target = &out,
                        .shared = segment.shared,
                        .offset = offset,
                        .control = control,
                    });
                }
            }
            var newest = newest_scanned.iterator();
            while (newest.next()) |match| try out.add(match.value_ptr.*, match.key_ptr.*);
            return out;
        }

        fn cacheOrdinals(self: *@This(), alloc: Allocator, snapshot: *IndexSnapshot, index: usize, rows: u32) bool {
            var reservation: ?resource_manager_mod.Reservation = null;
            if (rows > inline_ordinal_limit -| self.cached_ordinal_count) {
                const manager = snapshot.graph_predicates.manager.load(.acquire) orelse return false;
                const bytes = @as(u64, rows) * @sizeOf(u64);
                if (manager.admissionDecision(.graph_predicate_cache, bytes).pressure != .normal) return false;
                reservation = manager.reserveWithoutReclaim(.graph_predicate_cache, bytes) catch return false;
            }
            const pairs = alloc.alloc(u64, rows) catch {
                if (reservation) |*charge| charge.release();
                return false;
            };
            self.ordinal_cache[index] = .{ .pairs = pairs, .reservation = reservation };
            self.cached_ordinal_count += rows;
            return true;
        }

        fn readCachedOrdinals(pairs: []const u64, sorted: []const u32, live: LiveGraphFrontier) !void {
            if (pairs.len == 0) return;
            for (sorted) |ordinal| {
                try live.control.check();
                var lower: usize = 0;
                var upper = pairs.len;
                while (lower < upper) {
                    const mid = lower + (upper - lower) / 2;
                    if (pairs[mid] >> 32 <= ordinal) lower = mid + 1 else upper = mid;
                }
                while (lower != 0) {
                    lower -= 1;
                    const pair = pairs[lower];
                    if (pair >> 32 != ordinal) break;
                    const doc: u32 = @truncate(pair);
                    if (try live.isLive(doc)) {
                        try live.target.add(doc, ordinal);
                        break;
                    }
                }
            }
        }

        fn ensureSegments(self: *@This(), alloc: Allocator, len: usize) !void {
            if (self.scanned.capacity() != 0) return;
            self.scanned = try .initEmpty(alloc, len);
            self.bounds = try alloc.alloc(?segment_mod.InverseDocOrdinalReader.OrdinalBounds, len);
            @memset(self.bounds, null);
            self.ordinal_ranges = try alloc.alloc(?SpillRange, len);
            @memset(self.ordinal_ranges, null);
            self.ordinal_cache = try alloc.alloc(?CachedOrdinals, len);
            @memset(self.ordinal_cache, null);
            self.key_ranges = try alloc.alloc(?KeyRun, len);
            @memset(self.key_ranges, null);
        }

        fn spillManager(self: *@This(), alloc: Allocator, snapshot: *const IndexSnapshot, control: query_mod.ExecutionControl) *spill.Manager {
            const Check = struct {
                fn run(raw: *anyopaque) !void {
                    const projection: *SortOrdinalBatchProjection = @ptrCast(@alignCast(raw));
                    try projection.spill_control.check();
                }
            };
            if (self.spill_manager == null) {
                self.spill_control = control;
                self.spill_manager = spill.initSearchSpill(
                    alloc,
                    snapshot.read_context_io orelse if (builtin.os.tag == .freestanding) .failing else std.Io.Threaded.global_single_threaded.io(),
                    self,
                    Check.run,
                );
            }
            return &self.spill_manager.?;
        }

        fn buildOrdinalSpill(self: *@This(), alloc: Allocator, snapshot: *const IndexSnapshot, entry: *const SegmentEntry, offset: u32, control: query_mod.ExecutionControl) !SpillRange {
            if (comptime builtin.os.tag == .freestanding) return error.SqlProgramLimitExceeded;
            const manager = self.spillManager(alloc, snapshot, control);
            var sorter = spill.Sort.init(alloc, manager, &.{.{}}, 512 * 1024);
            defer sorter.deinit();
            var cursor = try segment_mod.DocOrdinalCursor.init(entry.reader.encoded());
            // Keep every physical mapping. Deletion visibility is
            // checked when a batch uses the spill, including after rollback.
            for (0..entry.reader.doc_count) |doc| {
                if (doc % 256 == 0) try control.check();
                const local: u32 = @intCast(doc);
                const ordinal = (try cursor.get(local)) orelse continue;
                try sorter.add(.{ .keys = &.{Datum.fromJson(.{ .integer = ordinal })}, .values = &.{}, .ordinal = offset + local });
            }
            try sorter.finish();
            if (self.ordinal_file == null) self.ordinal_file = try manager.create();
            const file = &self.ordinal_file.?;
            const run_start = file.size;
            var bounds: ?segment_mod.InverseDocOrdinalReader.OrdinalBounds = null;
            var buffer: [4096]u8 = undefined;
            var len: usize = 0;
            while (try sorter.nextLeased()) |row| {
                defer row.release();
                const ordinal: u32 = @intCast((try row.keyCell(0)).value.integer);
                if (bounds) |*current| current.max = ordinal else bounds = .{ .min = ordinal, .max = ordinal };
                const pair = (@as(u64, ordinal) << 32) | row.row.ordinal;
                std.mem.writeInt(u64, buffer[len..][0..8], pair, .big);
                len += 8;
                if (len == buffer.len) {
                    try file.writeRaw(file.size, &buffer);
                    len = 0;
                }
            }
            if (len != 0) try file.writeRaw(file.size, buffer[0..len]);
            return .{ .start = run_start / 8, .end = file.size / 8, .bounds = bounds };
        }

        fn readOrdinalSpill(file: *spill.File, range: SpillRange, sorted: []const u32, live: LiveGraphFrontier) !void {
            const bounds = range.bounds orelse return;
            const start = firstAtLeast(sorted, bounds.min);
            const end = firstAtLeast(sorted, @as(u64, bounds.max) + 1);
            for (sorted[start..end]) |ordinal| {
                var lo = range.start;
                var hi = range.end;
                var bytes: [8]u8 = undefined;
                while (lo < hi) {
                    const mid = lo + (hi - lo) / 2;
                    try file.readRaw(mid * 8, &bytes);
                    if (std.mem.readInt(u64, &bytes, .big) >> 32 <= ordinal) lo = mid + 1 else hi = mid;
                }
                while (lo > range.start) {
                    lo -= 1;
                    try file.readRaw(lo * 8, &bytes);
                    const pair = std.mem.readInt(u64, &bytes, .big);
                    if (pair >> 32 != ordinal) break;
                    const doc: u32 = @truncate(pair);
                    if (try live.isLive(doc)) {
                        try live.target.add(doc, ordinal);
                        break;
                    }
                }
            }
        }

        fn buildKeySpill(self: *@This(), alloc: Allocator, snapshot: *const IndexSnapshot, entry: *const SegmentEntry, offset: u32, control: query_mod.ExecutionControl) !KeyRun {
            if (comptime builtin.os.tag == .freestanding) return error.SqlProgramLimitExceeded;
            const manager = self.spillManager(alloc, snapshot, control);
            var sorter = spill.Sort.init(alloc, manager, &.{.{}}, 512 * 1024);
            defer sorter.deinit();
            var scratch = segment_mod.SegmentReadScratch.init(alloc, 64 * 1024);
            defer scratch.deinit();
            for (0..entry.reader.doc_count) |doc| {
                if (doc % 256 == 0) try control.check();
                const local: u32 = @intCast(doc);
                scratch.reset();
                const key = (try entry.reader.storedIdScoped(scratch.allocator(), local)) orelse continue;
                try sorter.add(.{ .keys = &.{Datum.fromJson(.{ .string = key })}, .values = &.{}, .ordinal = offset + local });
            }
            try sorter.finish();
            if (self.key_file == null) self.key_file = try manager.create();
            if (self.key_index == null) self.key_index = try manager.create();
            const index = &self.key_index.?;
            const start = index.size / 16;
            var minimum = KeyFence{ .prefix = KeyPrefix.fromKey("") };
            var maximum = minimum;
            while (try sorter.nextLeased()) |row| {
                defer row.release();
                const key = (try row.keyCell(0)).value.string;
                maximum = .{ .prefix = KeyPrefix.fromKey(key), .offset = self.key_file.?.size, .length = key.len };
                if (index.size / 16 == start) minimum = maximum;
                try appendKeySpill(&self.key_file.?, index, key, @intCast(row.row.ordinal));
            }
            return .{ .start = start, .end = index.size / 16, .min = minimum, .max = maximum };
        }

        fn appendKeySpill(keys: *spill.File, index: *spill.File, key: []const u8, doc: u32) !void {
            var record: [16]u8 = undefined;
            std.mem.writeInt(u64, record[0..8], keys.size, .big);
            std.mem.writeInt(u32, record[8..12], std.math.cast(u32, key.len) orelse return error.InvalidData, .big);
            std.mem.writeInt(u32, record[12..16], doc, .big);
            if (key.len != 0) try keys.writeRaw(keys.size, key);
            try index.writeRaw(index.size, &record);
        }

        fn compareKeySpill(keys: *spill.File, offset: u64, length: usize, key: []const u8) !std.math.Order {
            var scratch: [256]u8 = undefined;
            const shared_len = @min(length, key.len);
            var pos: usize = 0;
            while (pos < shared_len) {
                const count = @min(scratch.len, shared_len - pos);
                try keys.readRaw(offset + pos, scratch[0..count]);
                const order = std.mem.order(u8, scratch[0..count], key[pos..][0..count]);
                if (order != .eq) return order;
                pos += count;
            }
            return std.math.order(length, key.len);
        }

        const WantedKey = struct {
            key: []const u8,
            slot: u32,

            fn less(_: void, left: WantedKey, right: WantedKey) bool {
                return std.mem.lessThan(u8, left.key, right.key);
            }
        };

        fn sortWantedKeys(alloc: Allocator, frontier: std.AutoHashMapUnmanaged(u32, []const u8)) ![]WantedKey {
            const items = try alloc.alloc(WantedKey, frontier.count());
            var it = frontier.iterator();
            for (items) |*item| {
                const entry = it.next().?;
                item.* = .{ .key = entry.value_ptr.*, .slot = entry.key_ptr.* };
            }
            stable_sort.sort(WantedKey, items, {}, WantedKey.less);
            return items;
        }

        fn keyFenceBound(fence: KeyFence, file: *spill.File, keys: []const WantedKey, after: bool) !usize {
            var low: usize = 0;
            var high = keys.len;
            while (low < high) {
                const mid = low + (high - low) / 2;
                const order = try fence.compare(file, keys[mid].key);
                if (order == .gt or (after and order == .eq)) low = mid + 1 else high = mid;
            }
            return low;
        }

        fn readKeySpill(self: *@This(), range: KeyRun, frontier: []const WantedKey, live: LiveGraphFrontier) !void {
            if (range.start == range.end or frontier.len == 0) return;
            const file = &self.key_file.?;
            if (try range.min.compare(file, frontier[frontier.len - 1].key) == .gt or
                try range.max.compare(file, frontier[0].key) == .lt) return;
            const start = try keyFenceBound(range.min, file, frontier, false);
            const end = start + try keyFenceBound(range.max, file, frontier[start..], true);
            const index = &self.key_index.?;
            for (frontier[start..end]) |wanted| {
                const key = wanted.key;
                var low = range.start;
                var high = range.end;
                var record: [16]u8 = undefined;
                while (low < high) {
                    const mid = low + (high - low) / 2;
                    try index.readRaw(mid * 16, &record);
                    const offset = std.mem.readInt(u64, record[0..8], .big);
                    const length = std.mem.readInt(u32, record[8..12], .big);
                    if (try compareKeySpill(&self.key_file.?, offset, length, key) == .gt) high = mid else low = mid + 1;
                }
                while (low > range.start) {
                    low -= 1;
                    try index.readRaw(low * 16, &record);
                    const offset = std.mem.readInt(u64, record[0..8], .big);
                    const length = std.mem.readInt(u32, record[8..12], .big);
                    if (try compareKeySpill(&self.key_file.?, offset, length, key) != .eq) break;
                    const doc = std.mem.readInt(u32, record[12..16], .big);
                    if (try live.isLive(doc)) {
                        try live.record(doc, wanted.slot);
                        break;
                    }
                }
            }
        }

        fn addNavigation(
            snapshot: *const IndexSnapshot,
            alloc: Allocator,
            navigation: *const GraphOrdinalNavigation,
            ordinals: []const u32,
            control: query_mod.ExecutionControl,
            out: *GraphFrontierDocs,
        ) !void {
            var frontier: std.AutoHashMapUnmanaged(u32, void) = .empty;
            defer frontier.deinit(alloc);
            for (ordinals) |ordinal| try frontier.put(alloc, ordinal, {});
            try snapshot.addGraphNavigationFrontier(navigation, frontier, control, out);
        }

        fn seekBounded(
            entry: *const SegmentEntry,
            sorted: []const u32,
            control: query_mod.ExecutionControl,
            offset: u32,
            found: *GraphFrontierDocs,
            cached: *?segment_mod.InverseDocOrdinalReader.OrdinalBounds,
        ) !bool {
            const inverse = (try segment_mod.InverseDocOrdinalReader.init(entry.reader.encoded())) orelse return false;
            const bounds = cached.* orelse try inverse.ordinalBounds() orelse return true;
            cached.* = bounds;
            const start = firstAtLeast(sorted, bounds.min);
            const end = firstAtLeast(sorted, @as(u64, bounds.max) + 1);
            const live = LiveGraphFrontier{ .target = found, .shared = entry.shared, .offset = offset, .control = control };
            for (sorted[start..end]) |ordinal| {
                try control.check();
                try inverse.addMatches(ordinal, offset, live, control);
            }
            return true;
        }
    };

    pub fn extendGraphFrontierDocNumsAlloc(
        self: *IndexSnapshot,
        alloc: Allocator,
        frontier: anytype,
        full_frontier: ?@TypeOf(frontier),
        scanned_legacy: *const roaring.RoaringBitmap,
        newly_scanned: *roaring.RoaringBitmap,
        control: query_mod.ExecutionControl,
    ) !GraphFrontierDocs {
        var docs = GraphFrontierDocs.init(alloc);
        errdefer docs.deinit();
        if (frontier.count() == 0) return docs;
        if (self.graph_predicates.acquireOrdinalNavigation()) |navigation| {
            defer navigation.release();
            try self.addGraphNavigationFrontier(navigation, frontier, control, &docs);
            return docs;
        }
        var attempted_shared = false;
        var offset: u32 = 0;
        var ids: std.StringHashMapUnmanaged(u32) = .empty;
        defer ids.deinit(alloc);
        var scratch = segment_mod.SegmentReadScratch.init(alloc, 64 * 1024);
        defer scratch.deinit();
        for (self.segments, 0..) |segment, segment_index| {
            try control.check();
            const upper = try std.math.add(u32, offset, segment.reader.doc_count);
            defer offset = upper;
            const segment_id: u32 = @intCast(segment_index);
            if (segment.liveDocCount() == 0 or scanned_legacy.contains(segment_id)) continue;
            var lease = try self.leaseSegment(segment_index);
            defer lease.deinit();
            var local = GraphFrontierDocs.init(alloc);
            defer local.deinit();
            const seek = seekGraphSegmentFrontier(lease.entry, frontier, control, offset, &local) catch |err| switch (err) {
                error.InvalidSegment, error.CrcMismatch => false,
                else => return err,
            };
            if (seek) {
                var pairs = local.ordinals.iterator();
                while (pairs.next()) |pair| try docs.add(pair.key_ptr.*, pair.value_ptr.*);
                continue;
            }

            if (!attempted_shared) {
                attempted_shared = true;
                const shared = self.graphOrdinalNavigation(control) catch |err| switch (err) {
                    error.OutOfMemory, error.InvalidSegment, error.CrcMismatch => null,
                    else => return err,
                };
                if (shared) |navigation| {
                    defer navigation.release();
                    try self.addGraphNavigationFrontier(navigation, frontier, control, &docs);
                    return docs;
                }
            }

            // A legacy scan costs the same regardless of the requested
            // ordinal count. When the request can retain the complete
            // legacy frontier, cache it for subsequent clauses.
            const legacy_frontier = full_frontier orelse frontier;
            var cursor = try segment_mod.DocOrdinalCursor.init(lease.entry.reader.encoded());
            const live = LiveGraphFrontier{ .target = &docs, .shared = lease.entry.shared, .offset = offset, .control = control };
            for (0..segment.reader.doc_count) |i| {
                if (i % 256 == 0) try control.check();
                const doc: u32 = @intCast(i);
                const ordinal = if (try cursor.get(doc)) |ordinal| known: {
                    if (!legacy_frontier.contains(ordinal)) continue;
                    break :known ordinal;
                } else legacy: {
                    if (ids.count() == 0) {
                        var keys = legacy_frontier.iterator();
                        while (keys.next()) |key| try ids.put(alloc, key.value_ptr.*, key.key_ptr.*);
                    }
                    scratch.reset();
                    const key = (try lease.entry.reader.storedIdScoped(scratch.allocator(), doc)) orelse continue;
                    break :legacy ids.get(key) orelse continue;
                };
                try live.add(offset + doc, ordinal);
            }
            if (full_frontier != null) try newly_scanned.add(segment_id);
        }
        return docs;
    }

    pub fn tryDocNumBitmapForOrdinalMembershipAlloc(self: *const IndexSnapshot, alloc: Allocator, membership: anytype, control: query_mod.ExecutionControl) !?roaring.RoaringBitmap {
        return self.tryDocNumBitmapForOrdinalMembershipWithCoverageAlloc(alloc, membership, control, false);
    }

    pub fn tryDocNumBitmapForOrdinalMembershipWithCoverageAlloc(self: *const IndexSnapshot, alloc: Allocator, membership: anytype, control: query_mod.ExecutionControl, require_complete: bool) !?roaring.RoaringBitmap {
        var out = roaring.RoaringBitmap.init(alloc);
        errdefer out.deinit();
        var offset: u32 = 0;
        var pending: [256]u32 = undefined;
        var used: usize = 0;
        for (self.segments, 0..) |_, segment_idx| {
            try control.check();
            var lease = try self.leaseSegment(segment_idx);
            defer lease.deinit();
            const seg = lease.entry;
            var cursor: ?segment_mod.DocOrdinalCursor = null;
            // Scorers can already hold this segment's shared deletion guard.
            // A queued writer forbids another shared admission; waiting here
            // would deadlock that writer against our outer scoring guard.
            // Adaptation is optional: keep candidate refinement when busy.
            if (!seg.shared.tryLockDeletionShared()) {
                out.deinit();
                return null;
            }
            defer seg.shared.unlockDeletionShared();
            for (0..seg.reader.doc_count) |local| {
                if (local % 256 == 0) try control.check();
                const doc: u32 = @intCast(local);
                if (seg.shared.deleted) |deleted| if (deleted.contains(doc)) continue;
                if (cursor == null) cursor = try segment_mod.DocOrdinalCursor.init(seg.reader.encoded());
                const ordinal = (try cursor.?.get(doc)) orelse {
                    if (require_complete) {
                        out.deinit();
                        return null;
                    }
                    continue;
                };
                if (membership.contains(ordinal)) {
                    pending[used] = offset + doc;
                    used += 1;
                    if (used == pending.len) {
                        try out.addSortedAscending(&pending);
                        used = 0;
                    }
                }
            }
            offset += seg.reader.doc_count;
        }
        try control.check();
        try out.addSortedAscending(pending[0..used]);
        return out;
    }

    fn docNumsForOrdinalMembershipAlloc(self: *const IndexSnapshot, alloc: Allocator, membership: anytype) ![]u32 {
        var out = std.ArrayListUnmanaged(u32).empty;
        errdefer out.deinit(alloc);

        var doc_offset: u32 = 0;
        for (self.segments, 0..) |_, segment_idx| {
            var segment_lease = try self.leaseSegment(segment_idx);
            defer segment_lease.deinit();
            const seg = segment_lease.entry;
            var ordinals_cursor: ?segment_mod.DocOrdinalCursor = null;
            {
                seg.shared.lockDeletionShared();
                defer seg.shared.unlockDeletionShared();
                for (0..seg.reader.doc_count) |local_usize| {
                    const local_doc: u32 = @intCast(local_usize);
                    if (seg.shared.deleted) |deleted| {
                        if (deleted.contains(local_doc)) continue;
                    }
                    if (ordinals_cursor == null) ordinals_cursor = try segment_mod.DocOrdinalCursor.init(seg.reader.encoded());
                    const ordinal = (try ordinals_cursor.?.get(local_doc)) orelse continue;
                    if (!membership.contains(ordinal)) continue;
                    const global_doc = doc_offset + local_doc;
                    try out.append(alloc, global_doc);
                }
            }
            doc_offset += seg.reader.doc_count;
        }

        return try out.toOwnedSlice(alloc);
    }

    pub fn docOrdinalsForDocNumsAlloc(self: *const IndexSnapshot, alloc: Allocator, doc_nums: []const u32) !?[]u32 {
        const out = try alloc.alloc(u32, doc_nums.len);
        var filled: usize = 0;
        defer if (filled < doc_nums.len) alloc.free(out);
        while (filled < doc_nums.len) {
            const first = doc_nums[filled];
            const resolved = self.resolveDocId(first) orelse return null;
            var lease = try self.leaseSegment(resolved.seg_idx);
            defer lease.deinit();
            const segment = lease.entry;
            segment.noteAccess();
            const offset = first - resolved.local_id;
            var end = filled + 1;
            while (end < doc_nums.len and doc_nums[end] >= offset and doc_nums[end] - offset < segment.reader.doc_count) end += 1;
            // Ranked hits can be sparse and unordered. Keep point reads for
            // isolated hits; share the sidecar header and read window for runs.
            const run = doc_nums[filled..end];
            const clustered = run.len >= 16 and run[run.len - 1] -| first <= run.len *| 16 and std.sort.isSorted(u32, run, {}, std.sort.asc(u32));
            if (clustered) {
                var cursor = try segment_mod.DocOrdinalCursor.init(segment.reader.encoded());
                for (run, out[filled..end]) |num, *ordinal| {
                    ordinal.* = (try cursor.get(num - offset)) orelse return null;
                }
            } else {
                for (run, out[filled..end]) |num, *ordinal| {
                    ordinal.* = (try segment.reader.docOrdinal(num - offset)) orelse return null;
                }
            }
            filled = end;
        }
        return out;
    }

    pub fn hasDocOrdinalCoverage(self: *const IndexSnapshot) !bool {
        for (self.segments) |*seg| {
            if (seg.reader.doc_count == 0) continue;
            if (seg.reader.encoded().deferred != null) {
                if (!seg.reader.hasSection(segment_mod.doc_ordinals_field, .doc_ordinals)) return false;
            } else if (seg.reader.encoded().native) |native| {
                if (native.range.findSection(segment_mod.doc_ordinals_field, .doc_ordinals) == null) return false;
            } else if ((try seg.reader.encoded().sectionView(segment_mod.doc_ordinals_field, .doc_ordinals)) == null) return false;
        }
        return true;
    }

    pub fn hasInvertedField(self: *const IndexSnapshot, field: []const u8) !bool {
        for (self.segments) |*seg| {
            if (seg.reader.encoded().deferred != null) {
                if (seg.reader.hasSection(field, .inverted_text)) return true;
            } else if (seg.reader.encoded().native) |native| {
                if (native.range.findSection(field, .inverted_text) != null) return true;
            } else if (try seg.reader.invertedIndex(field) != null) return true;
        }
        return false;
    }

    /// Current live count for result sizing and empty-index handling. Each
    /// segment publishes its deleted cardinality atomically, so retained
    /// snapshots remain correct while this bounded sum avoids bitmap locking.
    pub fn liveDocCount(self: *const IndexSnapshot) u32 {
        var total: u32 = 0;
        for (self.segments) |*segment| total +|= segment.liveDocCount();
        return total;
    }

    /// Physical rows potentially visited by filter execution before deletion
    /// masks apply. Fully deleted segments contribute no filter work.
    pub fn filterPhysicalDocCount(self: *const IndexSnapshot) u32 {
        var total: u32 = 0;
        for (self.segments) |*segment| if (segment.liveDocCount() != 0) {
            total +|= segment.reader.doc_count;
        };
        return total;
    }

    /// BM25 collection statistics are immutable segment metadata, matching
    /// Lucene/Tantivy. Tombstones mask hits immediately; merges rebuild these
    /// compact statistics without making every delete rewrite scoring data.
    pub fn scoringDocCount(self: *const IndexSnapshot) u32 {
        if (self.collection_doc_count) |count| return count;
        return @intCast(@min(self.physicalDocCount(), std.math.maxInt(u32)));
    }

    pub fn checkScoringReadContext(self: *const IndexSnapshot) !void {
        const mutable = @constCast(self);
        while (!mutable.bound_mu.tryLock()) spinOrYield();
        defer mutable.bound_mu.unlock();
        if (mutable.quiesced) return error.Canceled;
        if (self.text_statistics) |reader| try reader.check(reader.ptr);
        if (self.read_context_check) |check| {
            try check(self.read_context.?);
            return;
        }
        var entries = mutable.bound_segments.valueIterator();
        while (entries.next()) |entry| if (entry.*.query_source) |source| try source.checkReadContext();
        for (self.segments) |segment| if (segment.query_source) |source| if (source == .ranges) {
            try source.checkReadContext();
        };
    }
    fn cachedTermDocFreq(self: *const IndexSnapshot, field: []const u8, term: []const u8) ?u32 {
        const mutable = self.scoringCache();
        const cache_mu = &mutable.term_doc_freq_cache_mu;
        while (!cache_mu.tryLock()) spinOrYield();
        defer cache_mu.unlock();
        return mutable.term_doc_freq_cache.getAdapted(TermDocFreqAdapted{ .field = field, .term = term }, TermDocFreqAdaptedCtx{});
    }
    pub fn termDocFreq(self: *const IndexSnapshot, alloc: Allocator, field: []const u8, term: []const u8) !u32 {
        var result: [1]u32 = undefined;
        try self.termDocFreqs(alloc, field, &.{term}, &result);
        return result[0];
    }
    /// One dictionary reader per segment for all cold terms. Required work
    /// shares global admission and runs inline if no worker lane is available.
    pub fn termDocFreqs(self: *const IndexSnapshot, alloc: Allocator, field: []const u8, terms: []const []const u8, output: []u32) !void {
        if (terms.len != output.len) return error.InvalidArgument;
        try self.checkScoringReadContext();
        @memset(output, 0);
        if (terms.len == 0 or self.liveDocCount() == 0) return;
        const mutable = self.scoringCache();
        var missing_stack: [16]bool = undefined;
        const missing = if (terms.len <= missing_stack.len) missing_stack[0..terms.len] else try alloc.alloc(bool, terms.len);
        defer if (terms.len > missing_stack.len) alloc.free(missing);
        var cold = false;
        for (terms, output, missing) |term, *value, *miss| {
            const cached = self.cachedTermDocFreq(field, term);
            miss.* = cached == null;
            value.* = cached orelse 0;
            cold = cold or miss.*;
            while (!mutable.term_doc_freq_cache_mu.tryLock()) spinOrYield();
            if (miss.*) mutable.term_doc_freq_cache_misses += 1 else mutable.term_doc_freq_cache_hits += 1;
            mutable.term_doc_freq_cache_mu.unlock();
        }
        if (!cold) return;
        var flight_hash = std.hash.Wyhash.init(std.hash.Wyhash.hash(0, field));
        for (terms) |term| {
            flight_hash.update(std.mem.asBytes(&term.len));
            flight_hash.update(term);
        }
        const stripe: usize = @intCast(flight_hash.final() % mutable.term_doc_freq_flights.len);
        const flight = &mutable.term_doc_freq_flights[stripe];
        while (!flight.tryLock()) {
            try self.checkScoringReadContext();
            spinOrYield();
        }
        defer flight.unlock();
        cold = false;
        for (terms, output, missing) |term, *value, *miss| if (miss.*) {
            if (self.cachedTermDocFreq(field, term)) |cached| {
                value.* = cached;
                miss.* = false;
            } else cold = true;
        };
        if (!cold) return;
        if (self.text_statistics) |reader| {
            var names: std.ArrayListUnmanaged([]const u8) = .empty;
            defer names.deinit(alloc);
            for (terms, missing) |term, miss| if (miss) try names.append(alloc, term);
            const values = try alloc.alloc(u32, names.items.len);
            defer alloc.free(values);
            try reader.frequencies(reader.ptr, alloc, field, names.items, values);
            var position: usize = 0;
            for (output, missing) |*value, miss| if (miss) {
                value.* = values[position];
                position += 1;
            };
            try self.checkScoringReadContext();
            for (terms, output, missing) |term, value, miss| if (miss) self.cacheTermDocFreq(field, term, value);
            return;
        }
        const scheduler = @import("sql/parallel_scheduler.zig");
        const Worker = struct {
            fn run(snapshot_ref: *const IndexSnapshot, a: Allocator, name: []const u8, needles: []const []const u8, mask: []const bool, counts: []u32, lane: usize, lanes: usize) anyerror!void {
                @memset(counts, 0);
                var ordinal = lane;
                while (ordinal < snapshot_ref.segments.len) : (ordinal += lanes) {
                    var segment_lease = try snapshot_ref.leaseSegment(ordinal);
                    defer segment_lease.deinit();
                    const segment = segment_lease.entry;
                    if (segment.query_source) |source| if (source == .ranges) {
                        try source.checkReadContext();
                    };
                    var reader = (try segment.reader.invertedIndexScoped(a, name)) orelse continue;
                    defer reader.deinit();
                    for (needles, mask, counts) |term, miss, *count| if (miss) {
                        count.* +|= (try reader.docFrequency(term)) orelse 0;
                    };
                }
            }
        };
        var io: ?std.Io = self.read_context_io;
        for (self.segments) |segment| if (segment.query_source) |source| if (source == .ranges) {
            io = source.ranges.read_io;
            if (io != null) break;
        };
        const lanes: usize = if (io != null) @min(4, @max(1, self.segments.len)) else 1;
        var counts_stack: [64]u32 = undefined;
        const counts = if (terms.len * lanes <= counts_stack.len) counts_stack[0 .. terms.len * lanes] else try alloc.alloc(u32, terms.len * lanes);
        defer if (terms.len * lanes > counts_stack.len) alloc.free(counts);
        var locked: scheduler.LockedAllocator = .{ .backing = alloc };
        var tasks: [4]?scheduler.Task(anyerror!void) = @splat(null);
        defer if (io) |runtime| for (&tasks) |*slot| if (slot.*) |*task| if (task.future != null) {
            task.cancel(runtime) catch {};
        };
        for (1..lanes) |lane| {
            const args = .{ self, locked.allocator(), field, terms, missing, counts[lane * terms.len ..][0..terms.len], lane, lanes };
            tasks[lane] = scheduler.global().submit(io.?, 512 * 1024, Worker.run, args);
            if (tasks[lane] == null) try @call(.auto, Worker.run, args);
        }
        try Worker.run(self, locked.allocator(), field, terms, missing, counts[0..terms.len], 0, lanes);
        if (io) |runtime| for (&tasks) |*slot| if (slot.*) |*task| {
            try task.await(runtime);
        };
        try self.checkScoringReadContext();
        for (terms, output, missing, 0..) |term, *value, miss, index| if (miss) {
            for (0..lanes) |lane| value.* +|= counts[lane * terms.len + index];
            self.cacheTermDocFreq(field, term, value.*);
        };
    }
    fn cacheTermDocFreq(self: *const IndexSnapshot, field: []const u8, term: []const u8, total: u32) void {
        const mutable = self.scoringCache();
        const cache_mu = &mutable.term_doc_freq_cache_mu;
        while (!cache_mu.tryLock()) spinOrYield();
        defer cache_mu.unlock();
        if (mutable.term_doc_freq_cache.getAdapted(TermDocFreqAdapted{ .field = field, .term = term }, TermDocFreqAdaptedCtx{}) != null) return;
        const key_bytes = std.math.add(usize, field.len, term.len) catch return;
        if (key_bytes > max_term_doc_freq_cache_key_bytes) return;
        // Cache admission is optional. Memory pressure must not turn an
        // otherwise successful exact frequency read into a query failure.
        const storage = mutable.alloc.alloc(u8, key_bytes) catch return;
        mutable.term_doc_freq_cache.ensureUnusedCapacity(mutable.alloc, 1) catch {
            mutable.alloc.free(storage);
            return;
        };
        while (mutable.term_doc_freq_cache.count() >= max_term_doc_freq_cache_entries or
            mutable.term_doc_freq_cache_key_bytes > max_term_doc_freq_cache_key_bytes - key_bytes)
        {
            // Sweep hash buckets in a circle so old high-index entries do
            // not remain immortal and eviction does not repeatedly scan an
            // ever-longer empty prefix. No auxiliary key queue is needed.
            var entries = mutable.term_doc_freq_cache.iterator();
            entries.index = @min(mutable.term_doc_freq_cache_eviction_cursor, mutable.term_doc_freq_cache.capacity());
            const victim = entries.next() orelse blk: {
                entries.index = 0;
                break :blk entries.next().?;
            };
            mutable.term_doc_freq_cache_eviction_cursor = entries.index;
            const evicted = victim.key_ptr.*;
            _ = mutable.term_doc_freq_cache.remove(evicted);
            mutable.term_doc_freq_cache_key_bytes -= evicted.storage.len;
            mutable.alloc.free(evicted.storage);
        }
        @memcpy(storage[0..field.len], field);
        @memcpy(storage[field.len..], term);
        mutable.term_doc_freq_cache.putAssumeCapacity(.{ .storage = storage, .field_len = @intCast(field.len) }, total);
        mutable.term_doc_freq_cache_key_bytes += key_bytes;
        return;
    }

    pub fn textAvgDocLen(self: *const IndexSnapshot, field: []const u8) f32 {
        return self.avgDocLen(field);
    }

    /// Return the exact scoring inputs for one term/document pair. This is a
    /// read-only engineering diagnostic used by the correctness-gated search
    /// kernel benchmark; production search does not call it.
    pub fn textTermStats(
        self: *const IndexSnapshot,
        alloc: Allocator,
        field: []const u8,
        term: []const u8,
        doc_ordinal: u32,
    ) !?TextTermStats {
        const doc_nums = try self.docNumsForOrdinalsAlloc(alloc, &.{doc_ordinal});
        defer alloc.free(doc_nums);
        if (doc_nums.len != 1) return null;

        const resolved = self.resolveDocId(doc_nums[0]) orelse return null;
        var inv_reader = (try (try self.readSegment(resolved.seg_idx)).reader.invertedIndexScoped(self.alloc, field)) orelse return null;
        defer inv_reader.deinit();
        const lookup = (try inv_reader.lookup(term)) orelse return null;
        var postings = try lookup.iterator(alloc);
        defer postings.deinit();
        const hit = (try postings.advanceTo(resolved.local_id)) orelse return null;
        if (hit.doc_id != resolved.local_id) return null;

        const global_doc_count = self.scoringDocCount();
        const total_field_len = self.liveTotalFieldLen(field);
        const document_frequency = try self.termDocFreq(alloc, field, term);
        return .{
            .global_doc_count = global_doc_count,
            .total_field_len = total_field_len,
            .average_doc_length = self.avgDocLen(field),
            .document_frequency = document_frequency,
            .document_length = hit.norm,
            .term_frequency = hit.freq,
            .score = inverted.bm25Score(
                hit.freq,
                hit.norm,
                global_doc_count,
                document_frequency,
                self.avgDocLen(field),
                .{},
            ),
        };
    }

    fn avgDocLen(self: *const IndexSnapshot, field: []const u8) f32 {
        const scoring_doc_count = self.scoringDocCount();
        if (scoring_doc_count == 0) return 0;
        return @as(f32, @floatFromInt(self.liveTotalFieldLen(field))) /
            @as(f32, @floatFromInt(scoring_doc_count));
    }

    pub fn liveTotalFieldLen(self: *const IndexSnapshot, field: []const u8) u64 {
        // Kept under the existing API name for compatibility. Like Lucene's
        // sumTotalTermFreq this is immutable segment metadata; deletes affect
        // live-doc masks immediately and statistics when a merge rewrites the
        // segment.
        if (self.collection_field_lens) |totals| return totals.get(field) orelse 0;
        return self.global_total_field_len.get(field) orelse 0;
    }
};

pub const TextTermStats = struct {
    global_doc_count: u32,
    total_field_len: u64,
    average_doc_length: f32,
    document_frequency: u32,
    document_length: u32,
    term_frequency: u32,
    score: f32,
};

fn containsOrdinal(ordinals: []const u32, expected: u32) bool {
    for (ordinals) |ordinal| {
        if (ordinal == expected) return true;
    }
    return false;
}

fn u32LessThan(_: void, left: u32, right: u32) bool {
    return left < right;
}

fn uniqueSortedU32(values: []u32) usize {
    if (values.len == 0) return 0;
    var out: usize = 1;
    for (values[1..]) |value| {
        if (value == values[out - 1]) continue;
        values[out] = value;
        out += 1;
    }
    return out;
}

fn containsSortedU32(values: []const u32, expected: u32) bool {
    return std.sort.binarySearch(u32, values, expected, compareU32) != null;
}

fn compareU32(expected: u32, item: u32) std.math.Order {
    return std.math.order(expected, item);
}

/// Coordinates writes and maintains the current snapshot.
/// Reads are lock-free (atomic snapshot pointer).
/// Writes are serialized (mutex).
pub const IndexWriter = struct {
    alloc: Allocator,
    current: *IndexSnapshot,
    mu: std.atomic.Mutex,
    // Guards the load+retain in acquireSnapshot against the publish in the
    // swap sites. Without it a reader can load `current`, lose the CPU, and
    // retain a snapshot the writer has already swapped out and released to
    // refcount zero — resurrecting freed memory and crashing on the next
    // segment walk (observed as segfaults in layoutStats during merges).
    // Critical sections are a pointer load + refcount op, so a spinlock is
    // appropriate; the heavy release/deinit stays outside it.
    snapshot_mu: std.atomic.Mutex,
    // Managed replay may install tombstones and several segments in separate
    // commits. Maintenance follows current, searches retain the complete base.
    replay_base: ?*IndexSnapshot = null,
    next_segment_id: u64,
    next_epoch: u64,
    retired_segment_cleanup: ?RetiredSegmentCleanup = null,
    resource_manager: ?*resource_manager_mod.ResourceManager = null,
    mapped_residency_mu: std.atomic.Mutex,
    mapped_residency_next_check_ns: @import("antfly_platform").atomic.Value(u64),
    mapped_residency_evictions: u64,

    /// A completely allocated replacement snapshot held behind the writer
    /// mutex. Persistent stores prepare this before committing their metadata
    /// transaction, making publication after durable commit infallible.
    pub const PreparedSegmentReplacement = struct {
        writer: *IndexWriter,
        snapshot: *IndexSnapshot,
        retired: []SegmentEntry,
        cleanup: ?RetiredSegmentCleanup,
        staging_alloc: Allocator,
        carried_count: usize,
        /// Positions among the carried segments whose tombstones this
        /// replacement replaces: each holds a private shared cell over the
        /// same physical segment (`KeptDeletion`), so the snapshot publishes
        /// membership and liveness together while older snapshots keep
        /// theirs. Sorted by position.
        forks: []const Fork = &.{},
        next_segment_id: u64,
        active: bool = true,
        /// Prepared under the writer lock, which it still holds. A
        /// preparation against a pinned snapshot (`prepareSegmentsAgainst`)
        /// holds no lock and publishes only through `publishIfCurrent`.
        locked: bool = true,
        /// The snapshot an unlocked preparation was built from.
        base: ?*const IndexSnapshot = null,

        /// A kept segment given a private cell, at its position among the
        /// carried segments, with the cell it replaced (restored on abort).
        pub const Fork = struct { position: u32, previous: *SegmentShared };

        /// Borrow the newly prepared readers in replacement order until
        /// publish or abort. Carried entries belong to the previous snapshot.
        pub fn addedSegments(self: *const PreparedSegmentReplacement) []const SegmentEntry {
            std.debug.assert(self.active);
            return self.snapshot.segments[self.carried_count..];
        }

        /// Publishes an unlocked preparation if the writer still serves the
        /// snapshot it was built from; otherwise discards it. The lock is
        /// held only for the check and the swap.
        pub fn publishIfCurrent(self: *PreparedSegmentReplacement) bool {
            std.debug.assert(self.active and !self.locked);
            const writer = self.writer;
            writer.lockMutex();
            self.locked = true;
            if (@atomicLoad(*IndexSnapshot, &writer.current, .acquire) != self.base.?) {
                self.abort();
                return false;
            }
            self.snapshot.epoch = writer.next_epoch;
            self.publish();
            return true;
        }

        pub fn publish(self: *PreparedSegmentReplacement) void {
            std.debug.assert(self.active and self.locked);
            const writer = self.writer;
            const old = @atomicLoad(*IndexSnapshot, &writer.current, .acquire);

            // `forks` is sorted: one pass. A fork's cell is the snapshot's;
            // the reference a carried segment would take goes to the
            // physical segment, through its owner.
            var next_fork: usize = 0;
            for (self.snapshot.segments[0..self.carried_count], 0..) |*seg, i| {
                if (next_fork < self.forks.len and self.forks[next_fork].position == i) {
                    seg.shared.physical_parent.?.retain();
                    next_fork += 1;
                } else seg.retain();
            }
            if (self.forks.len > 0) self.staging_alloc.free(self.forks);
            for (self.retired) |*seg| {
                seg.data.madviseDiscardCleanPages();
                // On the physical cell: a fork's release frees only its own.
                const physical_cell = seg.physicalShared();
                std.debug.assert(physical_cell.retired_cleanup == null);
                physical_cell.retired_cleanup = if (self.cleanup) |owner| owner.retained() else null;
                physical_cell.retired_cleanup_id = seg.id;
            }
            if (self.retired.len > 0) self.staging_alloc.free(self.retired);

            writer.next_segment_id = @max(writer.next_segment_id, self.next_segment_id);
            writer.next_epoch += 1;
            writer.publishSnapshot(self.snapshot);
            old.release();
            writer.mu.unlock();
            self.active = false;
        }

        pub fn abort(self: *PreparedSegmentReplacement) void {
            if (!self.active) return;
            if (self.cleanup) |owner| if (owner.cancel) |cancel| cancel(owner.ptr, self.retired.len);
            const writer = self.writer;
            for (self.forks) |fork| destroyFork(writer.alloc, &self.snapshot.segments[fork.position], fork.previous);
            if (self.forks.len > 0) self.staging_alloc.free(self.forks);
            for (self.snapshot.segments[self.carried_count..]) |*seg| {
                SegmentEntry.destroyShared(writer.alloc, seg.shared);
                seg.reader.deinit();
            }
            writer.alloc.free(self.snapshot.segments);
            self.snapshot.global_total_field_len.deinit(writer.alloc);
            writer.alloc.destroy(self.snapshot);
            if (self.retired.len > 0) self.staging_alloc.free(self.retired);
            if (self.locked) writer.mu.unlock();
            self.active = false;
        }
    };

    pub fn lockMutex(self: *IndexWriter) void {
        while (!self.mu.tryLock()) {
            spinOrYield();
        }
    }

    fn lockSnapshotMutex(self: *IndexWriter) void {
        while (!self.snapshot_mu.tryLock()) {
            spinOrYield();
        }
    }

    /// Newly composed inventories can reuse a prefix already numbered in
    /// exactly this order. Reorders and replacements start afresh. Use a
    /// wider end so the last representable global ID has a valid successor.
    fn numberSegments(segments: []SegmentEntry, prefix: usize) []SegmentEntry {
        var end: u64 = if (prefix == 0) 0 else segments[prefix - 1].doc_end;
        for (segments[prefix..]) |*segment| {
            end += segment.reader.doc_count;
            segment.doc_end = end;
        }
        return segments;
    }

    /// Publish a new snapshot. Must be the only way `current` is replaced.
    fn publishSnapshot(self: *IndexWriter, new_snap: *IndexSnapshot) void {
        self.lockMappedResidencyMutex();
        new_snap.graph_predicates.attachManager(self.resource_manager);
        self.mapped_residency_mu.unlock();
        self.lockSnapshotMutex();
        @atomicStore(*IndexSnapshot, &self.current, new_snap, .release);
        self.snapshot_mu.unlock();
    }

    pub fn init(alloc: Allocator) !IndexWriter {
        const snap = try alloc.create(IndexSnapshot);
        snap.* = .{
            .alloc = alloc,
            .ref_count = 1, // writer holds one ref
            .epoch = 0,
            .segments = &.{},
            .global_total_field_len = .empty,
            .term_doc_freq_cache_mu = .unlocked,
            .term_doc_freq_cache = .empty,
            .term_doc_freq_cache_hits = 0,
            .term_doc_freq_cache_misses = 0,
            .bm25_bound_table_cache_mu = .unlocked,
            .bm25_bound_table_cache = .empty,
        };
        return .{
            .alloc = alloc,
            .current = snap,
            .mu = .unlocked,
            .snapshot_mu = .unlocked,
            .next_segment_id = 1,
            .next_epoch = 1,
            .retired_segment_cleanup = null,
            .resource_manager = null,
            .mapped_residency_mu = .unlocked,
            .mapped_residency_next_check_ns = .init(0),
            .mapped_residency_evictions = 0,
        };
    }

    /// Fork a sealed immutable corpus. Both writers share reference-counted
    /// segment readers; the new writer can replace segments without parsing
    /// unchanged readers again. Neither owner may mutate deletion bitmaps or
    /// install retired-file cleanup on these immutable shared segments.
    pub fn forkImmutable(self: *IndexWriter) !IndexWriter {
        std.debug.assert(self.retired_segment_cleanup == null);
        var fork = try IndexWriter.init(self.alloc);
        const snapshot_ref = self.acquireSnapshot();
        fork.current.release();
        fork.current = snapshot_ref;
        fork.next_epoch = snapshot_ref.epoch + 1;
        for (snapshot_ref.segments) |segment| {
            if (!isLevel0SegmentId(segment.id)) fork.next_segment_id = @max(fork.next_segment_id, segment.id + 1);
        }
        return fork;
    }

    /// A query owns its authority context; immutable segment bytes and their
    /// loaded posting blocks remain shared across readers and generations.
    /// Compatibility binder for providers without a separate capability
    /// check. Explicit capabilities use the sparse path below.
    pub fn acquireSnapshotWithReadContext(self: *IndexWriter, context: *anyopaque) !*IndexSnapshot {
        const facade = try self.acquireReadFacade(context);
        errdefer facade.release();
        for (0..facade.segments.len) |i| {
            const entry = try facade.readSegment(i);
            if (entry.query_source) |source| {
                if (source == .ranges and facade.read_context_io == null) facade.read_context_io = source.ranges.read_io;
            }
        }
        return facade;
    }
    pub const ReadCapability = struct { ptr: *anyopaque, check: *const fn (*anyopaque) anyerror!void, io: ?std.Io = null };
    pub fn acquireSnapshotWithReadCapability(self: *IndexWriter, capability: ReadCapability) !*IndexSnapshot {
        try capability.check(capability.ptr);
        const facade = try self.acquireReadFacade(capability.ptr);
        facade.read_context_check = capability.check;
        facade.read_context_io = capability.io;
        return facade;
    }
    fn acquireReadFacade(self: *IndexWriter, context: *anyopaque) !*IndexSnapshot {
        const old = self.acquireSnapshot();
        errdefer old.release();
        const empty = try IndexWriter.init(self.alloc);
        const facade = empty.current;
        facade.segments = old.segments;
        facade.global_total_field_len = old.global_total_field_len;
        facade.collection_doc_count = old.collection_doc_count;
        facade.collection_field_lens = old.collection_field_lens;
        facade.epoch = old.epoch;
        facade.inventory_owner = old;
        facade.graph_predicates.attachManager(old.graph_predicates.manager.load(.acquire));
        facade.read_context = context;
        facade.binding_allocator = .{ .backing = facade.alloc };
        facade.alloc = facade.binding_allocator.?.allocator();
        facade.scoring_owner = old.scoringCache().retain();
        return facade;
    }

    pub const ImmutableSegment = struct { snapshot: *IndexSnapshot, ordinal: usize, target_id: u64 };
    /// Compose a sealed corpus from already admitted physical readers. All
    /// owners retain their own allocator and immutable deletion state. This avoids
    /// loading the same artifact twice when generations overlap partially.
    pub fn shareImmutableSegments(self: *IndexWriter, sources: []const ImmutableSegment) !void {
        if (sources.len == 0) return;
        std.debug.assert(self.retired_segment_cleanup == null);
        self.lockMutex();
        defer self.mu.unlock();
        const old = @atomicLoad(*IndexSnapshot, &self.current, .acquire);
        const segments = try self.alloc.alloc(SegmentEntry, old.segments.len + sources.len);
        errdefer self.alloc.free(segments);
        @memcpy(segments[0..old.segments.len], old.segments);
        var totals = try cloneGlobalFieldLens(self.alloc, old.global_total_field_len);
        errdefer totals.deinit(self.alloc);
        var next_id = self.next_segment_id;
        for (sources, segments[old.segments.len..]) |source, *target| {
            if (source.ordinal >= source.snapshot.segments.len) return error.InvalidSegment;
            const segment = source.snapshot.segments[source.ordinal].physical();
            if (segment.shared.deleted_count.load(.acquire) != 0) return error.InvalidSegment;
            target.* = segment;
            target.id = source.target_id;
            next_id = @max(next_id, source.target_id + 1);
            try addSegmentFieldLens(self.alloc, &totals, segment.reader.encoded());
        }
        // Validate IDs before publishing or retaining any physical reader.
        var ids: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer ids.deinit(self.alloc);
        try ids.ensureTotalCapacity(self.alloc, @intCast(segments.len));
        for (segments) |segment| {
            if (ids.getOrPutAssumeCapacity(segment.id).found_existing) return error.InvalidSegment;
        }
        const empty = try IndexWriter.init(self.alloc);
        const snapshot_ref = empty.current;
        snapshot_ref.segments = numberSegments(segments, old.segments.len);
        snapshot_ref.global_total_field_len = totals;
        snapshot_ref.epoch = self.next_epoch;
        self.next_epoch += 1;
        self.next_segment_id = next_id;
        for (segments) |*segment| segment.retain();
        self.publishSnapshot(snapshot_ref);
        old.release();
    }

    /// Compose one corpus while giving each masked segment private tombstones.
    /// Encoded bytes and physical readers stay shared; the source snapshot is
    /// never mutated. Global BM25 uses this complete corpus, including its delta.
    pub fn shareMaskedImmutableSegments(self: *IndexWriter, sources: []const ImmutableSegment, excluded: []const roaring.RoaringBitmap) !void {
        if (sources.len != excluded.len) return error.InvalidSegment;
        if (sources.len == 0) return;
        var private = try IndexWriter.init(self.alloc);
        defer private.deinit();
        try private.shareImmutableSegments(sources);
        const snapshot_ref = private.snapshot();
        for (snapshot_ref.segments, excluded) |*segment, mask| {
            if (mask.cardinality() == 0) continue;
            if (segment.reader.doc_count == 0 or mask.rank(segment.reader.doc_count) != mask.cardinality()) return error.InvalidSegment;
            const parent = try segment.physicalOwner();
            const shared = try SegmentEntry.createShared(self.alloc, segment.data, segment.reader.encoded());
            errdefer SegmentEntry.destroyShared(self.alloc, shared);
            shared.deleted = try mask.clone(self.alloc);
            shared.deleted_count.store(@intCast(mask.cardinality()), .release);
            shared.physical_parent = parent;
            // The new cell owns only visibility and metadata, and pins the
            // physical segment itself. The reference this snapshot held is
            // on the cell it replaces, which may be a fork (one with no
            // tombstones qualifies), so it is released, not transferred.
            var replaced = segment.*;
            parent.retain();
            segment.shared = shared;
            replaced.releaseRef();
        }
        // The temporary writer is the sole owner until all masks are admitted.
        // Transfer the sealed snapshot into the destination atomically.
        self.lockMutex();
        defer self.mu.unlock();
        if (self.snapshot().segments.len != 0) return error.InvalidSegment;
        const next = private.acquireSnapshot();
        const previous = self.current;
        self.current = next;
        self.next_epoch = private.next_epoch;
        self.next_segment_id = private.next_segment_id;
        previous.release();
    }

    /// Preserve the sealed corpus order when a fork retains readers from a
    /// previous generation. Segment offsets and tied hits must be independent
    /// of cold-load completion order and identical after a cold restart.
    pub fn orderImmutableSegments(self: *IndexWriter, ids: []const u64) !void {
        self.lockMutex();
        defer self.mu.unlock();
        const old = @atomicLoad(*IndexSnapshot, &self.current, .acquire);
        if (ids.len != old.segments.len) return error.InvalidSegment;
        const same = for (ids, old.segments) |id, segment| {
            if (id != segment.id) break false;
        } else true;
        if (same) return;
        var by_id: std.AutoHashMapUnmanaged(u64, SegmentEntry) = .empty;
        defer by_id.deinit(self.alloc);
        for (old.segments) |segment| try by_id.put(self.alloc, segment.id, segment);
        const ordered = try self.alloc.alloc(SegmentEntry, ids.len);
        errdefer self.alloc.free(ordered);
        for (ids, ordered) |id, *segment| segment.* = (by_id.fetchRemove(id) orelse return error.InvalidSegment).value;
        var totals = try cloneGlobalFieldLens(self.alloc, old.global_total_field_len);
        errdefer totals.deinit(self.alloc);
        const empty = try IndexWriter.init(self.alloc);
        const snapshot_ref = empty.current;
        snapshot_ref.segments = numberSegments(ordered, 0);
        snapshot_ref.global_total_field_len = totals;
        snapshot_ref.epoch = self.next_epoch;
        self.next_epoch += 1;
        for (ordered) |*segment| segment.retain();
        self.publishSnapshot(snapshot_ref);
        old.release();
    }

    pub const CollectionField = struct { name: []const u8, total_length: u64 };
    /// Seal global scoring inputs onto a private immutable generation. Physical
    /// readers may be reused unchanged, but global DF caches and field totals
    /// must never alias another publication (or another selected file set).
    pub fn sealImmutableCollection(self: *IndexWriter, documents: u32, fields: []const CollectionField) !void {
        return self.sealCollection(documents, fields, false);
    }
    /// Authenticated lake deltas supply exact live statistics independently of
    /// physical reader metadata. Tombstones are installed before sealing.
    pub fn sealVerifiedMaskedCollection(self: *IndexWriter, documents: u32, fields: []const CollectionField) !void {
        return self.sealCollection(documents, fields, true);
    }
    fn sealCollection(self: *IndexWriter, documents: u32, fields: []const CollectionField, masked: bool) !void {
        self.lockMutex();
        defer self.mu.unlock();
        const old = @atomicLoad(*IndexSnapshot, &self.current, .acquire);
        var visible: u64 = 0;
        for (old.segments) |segment| visible += if (masked) segment.liveDocCount() else segment.reader.doc_count;
        if (documents < visible) return error.InvalidSegment;
        var collection: std.StringHashMapUnmanaged(u64) = .empty;
        errdefer {
            var names = collection.keyIterator();
            while (names.next()) |name| self.alloc.free(name.*);
            collection.deinit(self.alloc);
        }
        for (fields) |field| {
            if (field.name.len == 0) return error.InvalidSegment;
            const entry = try collection.getOrPut(self.alloc, field.name);
            if (entry.found_existing) return error.InvalidSegment;
            // Install an owned name only after allocation succeeds.
            const name = self.alloc.dupe(u8, field.name) catch |err| {
                _ = collection.remove(field.name);
                return err;
            };
            entry.key_ptr.* = name;
            entry.value_ptr.* = field.total_length;
        }
        var lengths = old.global_total_field_len.iterator();
        while (lengths.next()) |field| {
            const length = collection.get(field.key_ptr.*) orelse return error.InvalidSegment;
            if (!masked and length < field.value_ptr.*) return error.InvalidSegment;
        }
        const segments = try self.alloc.dupe(SegmentEntry, old.segments);
        errdefer self.alloc.free(segments);
        var totals = try cloneGlobalFieldLens(self.alloc, old.global_total_field_len);
        errdefer totals.deinit(self.alloc);
        const empty = try IndexWriter.init(self.alloc);
        const snapshot_ref = empty.current;
        snapshot_ref.segments = segments;
        snapshot_ref.global_total_field_len = totals;
        snapshot_ref.collection_doc_count = documents;
        snapshot_ref.collection_field_lens = collection;
        snapshot_ref.epoch = self.next_epoch;
        self.next_epoch += 1;
        for (segments) |*segment| segment.retain();
        self.publishSnapshot(snapshot_ref);
        old.release();
    }

    pub fn attachResourceManager(self: *IndexWriter, manager: *resource_manager_mod.ResourceManager) void {
        self.lockMappedResidencyMutex();
        self.resource_manager = manager;
        self.mapped_residency_next_check_ns.store(0, .release);
        self.mapped_residency_mu.unlock();

        const snap = self.acquireSnapshotRaw();
        defer snap.release();
        snap.graph_predicates.attachManager(manager);
        self.maybeMaintainMappedResidency(snap, platform_time.monotonicNs());
    }

    pub fn setRetiredSegmentCleanup(self: *IndexWriter, cleanup: ?RetiredSegmentCleanup) void {
        self.retired_segment_cleanup = cleanup;
    }

    pub fn deinit(self: *IndexWriter) void {
        self.lockMappedResidencyMutex();
        self.resource_manager = null;
        self.mapped_residency_mu.unlock();

        // Releases the writer's reference; with no outstanding readers this
        // frees the snapshot and drops the final reference on every live
        // segment (whose cells carry no retired cleanup, so closing an index
        // never deletes persisted segment files).
        const snap = @atomicLoad(*IndexSnapshot, &self.current, .acquire);
        snap.release();
        if (self.replay_base) |base| base.release();
    }

    /// Get the current snapshot (lock-free read, no ref change).
    /// The returned pointer is valid as long as the writer is alive
    /// and no concurrent writes occur. For concurrent safety, use acquireSnapshot().
    pub fn snapshot(self: *IndexWriter) *IndexSnapshot {
        return @atomicLoad(*IndexSnapshot, &self.current, .acquire);
    }

    /// Retain an exact SQL postings cut. The inventory and every deletion mask
    /// come from one writer-fenced observation; later deletes cannot alter it.
    pub fn openFilterCursor(self: *IndexWriter, alloc: Allocator, filter: query_mod.Filter, control: query_mod.ExecutionControl, limits: @import("search/filter_cursor.zig").Limits) !*@import("search/filter_cursor.zig").Cursor {
        self.lockMutex();
        defer self.mu.unlock();
        const snapshot_ref = self.acquireSnapshotRaw();
        defer snapshot_ref.release();
        return @import("search/filter_cursor.zig").Cursor.captureLocked(alloc, snapshot_ref, filter, control, limits);
    }

    /// Get the current snapshot with an incremented ref count.
    /// Caller MUST call release() when done. Safe for concurrent use.
    /// Load+retain happens under snapshot_mu so a concurrent publish cannot
    /// release the loaded snapshot to zero before we retain it.
    /// The caller fences replay while pairing this inventory with a primary
    /// transaction. Writers may mutate deletion cells even on retained
    /// segments. Keep the physical owner alive and isolate only visibility.
    pub fn acquireStatementSnapshot(self: *IndexWriter) !*IndexSnapshot {
        return self.acquireStatementSnapshotControlled(.{});
    }

    pub fn acquireStatementSnapshotControlled(self: *IndexWriter, control: query_mod.ExecutionControl) !*IndexSnapshot {
        try control.check();
        const old = self.acquireSnapshot();
        errdefer old.release();
        const a = self.alloc;
        const manager = old.graph_predicates.manager.load(.acquire);
        var charge: ?resource_manager_mod.Reservation = if (manager) |owner|
            try owner.reserveWithoutReclaim(.full_text_statement_visibility, @sizeOf(IndexSnapshot) + old.segments.len * @sizeOf(SegmentEntry))
        else
            null;
        errdefer if (charge) |*reservation| reservation.release();
        const entries = try a.dupe(SegmentEntry, old.segments);
        errdefer a.free(entries);
        var built: usize = 0;
        errdefer for (entries[0..built]) |seg| seg.shared.releaseVisibility();
        for (entries) |*entry| {
            entry.shared = try entry.shared.retainVisibility(entry.data, entry.id, control, manager);
            built += 1;
        }
        try control.check();
        const empty = try IndexWriter.init(a);
        const view = empty.current;
        view.segments = entries;
        view.private_visibility = true;
        view.statement_reservation = charge;
        view.inventory_owner = old;
        view.global_total_field_len = old.global_total_field_len;
        view.collection_doc_count = old.collection_doc_count;
        view.collection_field_lens = old.collection_field_lens;
        view.epoch = old.epoch;
        return view;
    }

    pub fn acquireSnapshot(self: *IndexWriter) *IndexSnapshot {
        const snap = self.acquireSnapshotRaw();
        self.maybeMaintainMappedResidency(snap, platform_time.monotonicNs());
        return snap;
    }

    /// Serialized by the managed index apply guard. A retry after a failed
    /// chunk must keep the original base until the whole replay succeeds.
    pub fn beginReplayPublication(self: *IndexWriter) void {
        self.lockSnapshotMutex();
        defer self.snapshot_mu.unlock();
        if (self.replay_base == null) self.replay_base = self.snapshot().retain();
    }

    pub fn finishReplayPublication(self: *IndexWriter) void {
        self.lockSnapshotMutex();
        const base = self.replay_base;
        self.replay_base = null;
        self.snapshot_mu.unlock();
        if (base) |snap| snap.release();
    }

    pub fn acquireQuerySnapshot(self: *IndexWriter) *IndexSnapshot {
        self.lockSnapshotMutex();
        const snap = (self.replay_base orelse self.snapshot()).retain();
        self.snapshot_mu.unlock();
        self.maybeMaintainMappedResidency(snap, platform_time.monotonicNs());
        return snap;
    }

    /// Read the published epoch without pinning the snapshot or running
    /// mapped-residency maintenance.
    pub fn snapshotEpoch(self: *IndexWriter) u64 {
        self.lockSnapshotMutex();
        defer self.snapshot_mu.unlock();
        return self.snapshot().epoch;
    }

    fn acquireSnapshotRaw(self: *IndexWriter) *IndexSnapshot {
        self.lockSnapshotMutex();
        defer self.snapshot_mu.unlock();
        return @atomicLoad(*IndexSnapshot, &self.current, .acquire).retain();
    }

    fn lockMappedResidencyMutex(self: *IndexWriter) void {
        while (!self.mapped_residency_mu.tryLock()) spinOrYield();
    }

    pub const MappedResidencyStats = struct {
        virtual_mapped_bytes: u64 = 0,
        estimated_resident_bytes: u64 = 0,
        recently_touched_bytes: u64 = 0,
        cold_mapped_bytes: u64 = 0,
        eviction_count: u64 = 0,
    };

    fn mappedResidencyStatsForSnapshot(self: *const IndexWriter, snap: *const IndexSnapshot, now_ns: u64) MappedResidencyStats {
        var stats = MappedResidencyStats{ .eviction_count = self.mapped_residency_evictions };
        for (snap.segments) |*seg| {
            if (!seg.data.isMapped()) continue;
            const bytes: u64 = @intCast(seg.data.len());
            stats.virtual_mapped_bytes +|= bytes;
            if (seg.physicalShared().mapped_residency_state.load(.acquire) != mapped_residency_cold) {
                stats.estimated_resident_bytes +|= bytes;
            } else {
                stats.cold_mapped_bytes +|= bytes;
            }
            const last_access_ns = seg.physicalShared().last_mapped_access_ns.load(.acquire);
            if (last_access_ns != 0 and now_ns -| last_access_ns <= mapped_residency_recent_ns) {
                stats.recently_touched_bytes +|= bytes;
            }
        }
        return stats;
    }

    pub fn mappedResidencyStats(self: *IndexWriter) MappedResidencyStats {
        const snap = self.acquireSnapshotRaw();
        defer snap.release();
        self.lockMappedResidencyMutex();
        defer self.mapped_residency_mu.unlock();
        return self.mappedResidencyStatsForSnapshot(snap, platform_time.monotonicNs());
    }

    fn maybeMaintainMappedResidency(self: *IndexWriter, snap: *IndexSnapshot, now_ns: u64) void {
        const scheduled_ns = self.mapped_residency_next_check_ns.load(.acquire);
        if (scheduled_ns != 0 and now_ns < scheduled_ns) return;
        if (self.mapped_residency_next_check_ns.cmpxchgStrong(
            scheduled_ns,
            now_ns +| mapped_residency_check_interval_ns,
            .acq_rel,
            .acquire,
        ) != null) return;
        self.maintainMappedResidencyAt(snap, now_ns);
    }

    fn maintainMappedResidencyAt(self: *IndexWriter, snap: *IndexSnapshot, now_ns: u64) void {
        self.lockMappedResidencyMutex();
        defer self.mapped_residency_mu.unlock();

        const manager = self.resource_manager orelse return;
        for (snap.segments) |segment| if (segment.data.isFileBacked()) segment.physicalShared().observeResidency(manager);

        var decision = manager.pressureDecision(.full_text_segment_residency);
        if (decision.action != .shrink_cache or decision.pressure == .normal) return;
        const min_age_ns = if (decision.pressure == .hard)
            mapped_residency_hard_min_age_ns
        else
            mapped_residency_recent_ns;

        // The manager only returns a decision. The index owner selects and
        // advises its own clean mappings after the manager mutex is released.
        // Re-evaluate aggregate pressure after each segment so one index does
        // not evict more than is needed when several writers share a manager.
        while (decision.action == .shrink_cache and decision.pressure != .normal) {
            var candidate: ?*SegmentEntry = null;
            var candidate_access_ns: u64 = std.math.maxInt(u64);
            for (snap.segments) |*seg| {
                if (!seg.data.isMapped()) continue;
                if (seg.physicalShared().mapped_residency_state.load(.acquire) != mapped_residency_resident) continue;
                if (seg.physicalShared().active_mapped_readers.load(.acquire) != 0) continue;
                const last_access_ns = seg.physicalShared().last_mapped_access_ns.load(.acquire);
                if (last_access_ns != 0 and now_ns -| last_access_ns < min_age_ns) continue;
                if (candidate == null or last_access_ns < candidate_access_ns) {
                    candidate = seg;
                    candidate_access_ns = last_access_ns;
                }
            }
            const coldest = candidate orelse break;
            if (coldest.physicalShared().mapped_residency_state.cmpxchgStrong(
                mapped_residency_resident,
                mapped_residency_evicting,
                .acq_rel,
                .acquire,
            ) != null) continue;

            coldest.data.madviseDiscardCleanPages();
            if (coldest.physicalShared().last_mapped_access_ns.load(.acquire) == candidate_access_ns) {
                _ = coldest.physicalShared().mapped_residency_state.cmpxchgStrong(
                    mapped_residency_evicting,
                    mapped_residency_cold,
                    .acq_rel,
                    .acquire,
                );
            } else {
                _ = coldest.physicalShared().mapped_residency_state.cmpxchgStrong(
                    mapped_residency_evicting,
                    mapped_residency_resident,
                    .acq_rel,
                    .acquire,
                );
            }
            self.mapped_residency_evictions +|= 1;
            coldest.physicalShared().observeResidency(manager);
            decision = manager.pressureDecision(.full_text_segment_residency);
        }
    }

    /// Add a pre-built segment to the index.
    /// The data is duped internally; caller retains ownership of segment_bytes.
    pub fn addSegment(self: *IndexWriter, segment_bytes: []const u8) !void {
        self.lockMutex();
        defer self.mu.unlock();

        const owned = try self.alloc.dupe(u8, segment_bytes);
        errdefer self.alloc.free(owned);

        var data = SegmentData.fromOwnedHeap(owned);
        var reader = try data.initReader(self.alloc);
        errdefer reader.deinit();

        const seg_id = self.next_segment_id;
        self.next_segment_id += 1;

        // Build new snapshot with this segment appended
        const old = @atomicLoad(*IndexSnapshot, &self.current, .acquire);
        const new_segments = try self.alloc.alloc(SegmentEntry, old.segments.len + 1);
        errdefer self.alloc.free(new_segments);
        @memcpy(new_segments[0..old.segments.len], old.segments);
        const shared = try SegmentEntry.createShared(self.alloc, data, &reader);
        errdefer SegmentEntry.destroyShared(self.alloc, shared);
        new_segments[old.segments.len] = .{
            .id = seg_id,
            .data = data,
            .reader = .fromEncoded(reader),
            .layout_bytes = SegmentEntry.admissionLayoutBytes(data, &reader),
            .shared = shared,
        };

        try self.rebuildSnapshot(new_segments, old.segments.len);
    }

    /// Rebuild and swap the index snapshot from a new segment list.
    ///
    /// `new_segments` is laid out as [carried..., brand-new...] with
    /// `carried_count` entries carried over from the current snapshot: this
    /// function retains one segment reference per carried entry on success
    /// (brand-new entries arrive with their creation reference already owned
    /// by the slice). On error the caller still owns everything it staged.
    fn rebuildSnapshot(self: *IndexWriter, new_segments: []SegmentEntry, carried_count: usize) !void {
        var global_field_lens = try self.buildGlobalFieldLens(new_segments);
        errdefer global_field_lens.deinit(self.alloc);
        const new_snap = try self.alloc.create(IndexSnapshot);
        new_snap.* = .{
            .alloc = self.alloc,
            .ref_count = 1, // writer holds one ref
            .epoch = self.next_epoch,
            .segments = numberSegments(new_segments, carried_count),
            .global_total_field_len = global_field_lens,
            .term_doc_freq_cache_mu = .unlocked,
            .term_doc_freq_cache = .empty,
            .term_doc_freq_cache_hits = 0,
            .term_doc_freq_cache_misses = 0,
            .bm25_bound_table_cache_mu = .unlocked,
            .bm25_bound_table_cache = .empty,
        };
        self.next_epoch += 1;

        const old = @atomicLoad(*IndexSnapshot, &self.current, .acquire);

        for (new_segments[0..carried_count]) |*seg| seg.retain();

        // Atomic swap so concurrent readers see a consistent pointer.
        self.publishSnapshot(new_snap);

        // Release writer's reference to old snapshot.
        old.release();
    }

    fn buildGlobalFieldLens(self: *IndexWriter, segments: []SegmentEntry) !std.StringHashMapUnmanaged(u64) {
        var global_field_lens = std.StringHashMapUnmanaged(u64).empty;
        errdefer global_field_lens.deinit(self.alloc);
        for (segments) |*seg| {
            for (seg.reader.encoded().fields) |*fi| {
                for (fi.sections) |*si| {
                    if (si.section_type != .inverted_text) continue;
                    const inv = (try seg.reader.invertedFieldStats(fi.name)) orelse continue;
                    const gop = try global_field_lens.getOrPut(self.alloc, fi.name);
                    if (!gop.found_existing) gop.value_ptr.* = 0;
                    gop.value_ptr.* += inv.total_field_len;
                }
            }
        }
        return global_field_lens;
    }

    fn cloneGlobalFieldLens(alloc: Allocator, src: std.StringHashMapUnmanaged(u64)) !std.StringHashMapUnmanaged(u64) {
        var cloned = std.StringHashMapUnmanaged(u64).empty;
        errdefer cloned.deinit(alloc);

        var it = src.iterator();
        while (it.next()) |entry| {
            const gop = try cloned.getOrPut(alloc, entry.key_ptr.*);
            if (!gop.found_existing) gop.value_ptr.* = 0;
            gop.value_ptr.* = entry.value_ptr.*;
        }

        return cloned;
    }

    fn addSegmentFieldLens(
        alloc: Allocator,
        global_field_lens: *std.StringHashMapUnmanaged(u64),
        reader: *const segment_mod.SegmentReader,
    ) !void {
        for (reader.fields) |*fi| {
            if (std.mem.eql(u8, fi.name, segment_mod.doc_ordinals_field)) continue;
            for (fi.sections) |*si| {
                if (si.section_type != .inverted_text) continue;
                if (reader.native == null) {
                    const offset: usize = @intCast(si.offset);
                    if (offset > reader.data.len or si.length > reader.data.len - offset) continue;
                }
                const inv = (try reader.invertedFieldStats(fi.name)) orelse continue;
                const gop = try global_field_lens.getOrPut(alloc, fi.name);
                if (!gop.found_existing) gop.value_ptr.* = 0;
                gop.value_ptr.* += inv.total_field_len;
            }
        }
    }

    test "global field lens ignores invalid inverted section slice" {
        var sections = [_]segment_mod.SegmentReader.SectionInfo{.{
            .section_type = .inverted_text,
            .offset = 60,
            .length = 8,
        }};
        var fields = [_]segment_mod.SegmentReader.FieldInfo{.{
            .name = "content",
            .sections = sections[0..],
        }};
        const data = @as([64]u8, @splat(0));
        const reader = segment_mod.SegmentReader{
            .alloc = std.testing.allocator,
            .data = &data,
            .stored_offset = data.len - 56,
            .index_offset = data.len - 56,
            .doc_count = 0,
            .num_fields = 1,
            .fields = fields[0..],
        };
        var field_lens = std.StringHashMapUnmanaged(u64).empty;
        defer field_lens.deinit(std.testing.allocator);

        try IndexWriter.addSegmentFieldLens(std.testing.allocator, &field_lens, &reader);
        try std.testing.expectEqual(@as(usize, 0), field_lens.count());
    }

    /// Like addSegment() but with an explicit segment ID (for recovery).
    pub fn addSegmentWithId(self: *IndexWriter, seg_id: u64, segment_bytes: []const u8) !void {
        const owned = try self.alloc.dupe(u8, segment_bytes);
        try self.addSegmentWithIdOwned(seg_id, owned);
    }

    /// Like addSegmentWithId(), but consumes segment_bytes even on error.
    pub fn addSegmentWithIdOwned(self: *IndexWriter, seg_id: u64, segment_bytes: []u8) !void {
        try self.addSegmentWithIdData(seg_id, SegmentData.fromOwnedHeap(segment_bytes));
    }

    /// Consumes segment_data on success and on error.
    pub fn addSegmentWithIdData(self: *IndexWriter, seg_id: u64, segment_data: SegmentData) !void {
        self.lockMutex();
        defer self.mu.unlock();

        var owned: ?SegmentData = segment_data;
        errdefer if (owned) |*data| data.deinit(self.alloc);

        var reader = try owned.?.initReader(self.alloc);
        if (owned.? == .owned_view) reader.postings_loader = owned.?.owned_view.postings_loader;
        errdefer reader.deinit();

        const old = @atomicLoad(*IndexSnapshot, &self.current, .acquire);
        const new_segments = try self.alloc.alloc(SegmentEntry, old.segments.len + 1);
        errdefer self.alloc.free(new_segments);
        @memcpy(new_segments[0..old.segments.len], old.segments);
        const shared = try SegmentEntry.createShared(self.alloc, owned.?, &reader);
        errdefer SegmentEntry.destroyShared(self.alloc, shared);
        new_segments[old.segments.len] = .{
            .id = seg_id,
            .data = owned.?,
            .reader = .fromEncoded(reader),
            .layout_bytes = SegmentEntry.admissionLayoutBytes(owned.?, &reader),
            .shared = shared,
        };

        if (!isLevel0SegmentId(seg_id) and seg_id >= self.next_segment_id) self.next_segment_id = seg_id + 1;

        var global_field_lens = try cloneGlobalFieldLens(self.alloc, old.global_total_field_len);
        errdefer global_field_lens.deinit(self.alloc);
        try addSegmentFieldLens(self.alloc, &global_field_lens, &reader);

        const new_snap = try self.alloc.create(IndexSnapshot);
        errdefer self.alloc.destroy(new_snap);
        new_snap.* = .{
            .alloc = self.alloc,
            .ref_count = 1,
            .epoch = self.next_epoch,
            .segments = numberSegments(new_segments, old.segments.len),
            .global_total_field_len = global_field_lens,
            .term_doc_freq_cache_mu = .unlocked,
            .term_doc_freq_cache = .empty,
            .term_doc_freq_cache_hits = 0,
            .term_doc_freq_cache_misses = 0,
            .bm25_bound_table_cache_mu = .unlocked,
            .bm25_bound_table_cache = .empty,
        };
        self.next_epoch += 1;

        // Commit point — retain the carried segments for the new snapshot
        // (the appended entry's creation reference is already owned by the
        // slice), then publish.
        for (new_segments[0..old.segments.len]) |*seg| seg.retain();
        self.publishSnapshot(new_snap);
        old.release();
        owned = null;
    }

    /// Atomically replace source segments with a merged segment (for merge).
    pub fn replaceSegments(self: *IndexWriter, old_ids: []const u64, new_id: u64, segment_bytes: []const u8) !void {
        const owned = try self.alloc.dupe(u8, segment_bytes);
        try self.replaceSegmentsOwned(old_ids, new_id, owned);
    }

    /// Like replaceSegments(), but takes ownership of segment_bytes on success.
    pub fn replaceSegmentsOwned(self: *IndexWriter, old_ids: []const u64, new_id: u64, segment_bytes: []u8) !void {
        var data: ?SegmentData = SegmentData.fromOwnedHeap(segment_bytes);
        errdefer if (data) |*owned| owned.deinit(self.alloc);
        try self.replaceSegmentsData(old_ids, new_id, data.?);
        data = null;
    }

    /// Takes ownership of segment_data only after the replacement snapshot is
    /// published successfully. On error, the caller still owns segment_data.
    pub fn replaceSegmentsData(self: *IndexWriter, old_ids: []const u64, new_id: u64, segment_data: SegmentData) !void {
        var replacement = [_]ReplacementSegmentData{.{
            .id = new_id,
            .data = segment_data,
        }};
        try self.replaceSegmentsManyData(old_ids, &replacement);
    }

    /// Takes ownership of replacement data only after the replacement snapshot
    /// is published successfully. On error, the caller still owns each data item.
    pub fn replaceSegmentsManyData(self: *IndexWriter, old_ids: []const u64, replacements: []ReplacementSegmentData) !void {
        if (replacements.len == 0 and old_ids.len == 0) return;

        var prepared = try self.prepareSegmentsManyData(old_ids, replacements);
        prepared.publish();
    }

    /// Stage every fallible allocation needed to replace segments while
    /// holding the writer serialization mutex. Callers must publish or abort.
    pub fn prepareSegmentsManyData(self: *IndexWriter, old_ids: []const u64, replacements: []ReplacementSegmentData) !PreparedSegmentReplacement {
        return try self.prepareSegmentsManyDataWithScratch(self.alloc, old_ids, replacements);
    }

    /// Prepare a durable replacement snapshot while charging short-lived
    /// staging arrays to the caller's admitted work allocator. Every object
    /// retained by the published snapshot still uses the writer allocator;
    /// only the replacement-reader pointer array and retired-entry staging are
    /// scratch. `scratch_alloc` must remain alive until the returned operation
    /// is published or aborted.
    pub fn prepareSegmentsManyDataWithScratch(
        self: *IndexWriter,
        scratch_alloc: Allocator,
        old_ids: []const u64,
        replacements: []ReplacementSegmentData,
    ) !PreparedSegmentReplacement {
        if (old_ids.len == 0 and replacements.len == 0) return error.EmptySegmentReplacement;

        self.lockMutex();
        errdefer self.mu.unlock();
        return try self.buildSegmentReplacement(@atomicLoad(*IndexSnapshot, &self.current, .acquire), scratch_alloc, old_ids, replacements, &.{}, true);
    }

    /// `prepareSegmentsManyData`, also replacing kept segments' tombstones
    /// in the same snapshot (`KeptDeletion`).
    pub fn prepareSegmentsManyDataWithKept(self: *IndexWriter, old_ids: []const u64, replacements: []ReplacementSegmentData, kept: []KeptDeletion) !PreparedSegmentReplacement {
        if (old_ids.len == 0 and replacements.len == 0 and kept.len == 0) return error.EmptySegmentReplacement;
        self.lockMutex();
        errdefer self.mu.unlock();
        return try self.buildSegmentReplacement(@atomicLoad(*IndexSnapshot, &self.current, .acquire), self.alloc, old_ids, replacements, kept, true);
    }

    /// `prepareSegmentsManyDataWithScratch` against `base`, a snapshot the
    /// caller keeps pinned, without the writer lock: the replacement
    /// snapshot, its segment metadata, layout and field statistics are all
    /// built here. Publish with `publishIfCurrent`.
    pub fn prepareSegmentsAgainst(
        self: *IndexWriter,
        base: *IndexSnapshot,
        scratch_alloc: Allocator,
        old_ids: []const u64,
        replacements: []ReplacementSegmentData,
        kept: []KeptDeletion,
    ) !PreparedSegmentReplacement {
        if (old_ids.len == 0 and replacements.len == 0 and kept.len == 0) return error.EmptySegmentReplacement;
        return try self.buildSegmentReplacement(base, scratch_alloc, old_ids, replacements, kept, false);
    }

    fn buildSegmentReplacement(
        self: *IndexWriter,
        old: *IndexSnapshot,
        scratch_alloc: Allocator,
        old_ids: []const u64,
        replacements: []ReplacementSegmentData,
        kept: []KeptDeletion,
        locked: bool,
    ) !PreparedSegmentReplacement {
        const replacement_readers = try scratch_alloc.alloc(segment_mod.SegmentReader, replacements.len);
        var replacement_readers_initialized: usize = 0;
        defer scratch_alloc.free(replacement_readers);
        errdefer {
            for (replacement_readers[0..replacement_readers_initialized]) |*reader| reader.deinit();
        }

        for (replacements, 0..) |*replacement, i| {
            replacement_readers[i] = if (replacement.prepared_reader) |reader| blk: {
                replacement.prepared_reader = null;
                break :blk reader;
            } else try replacement.data.initReader(self.alloc);
            if (replacement.data == .owned_view) replacement_readers[i].postings_loader = replacement.data.owned_view.postings_loader;
            replacement_readers_initialized += 1;
        }

        var retiring = std.AutoHashMapUnmanaged(u64, void).empty;
        defer retiring.deinit(scratch_alloc);
        try retiring.ensureTotalCapacity(scratch_alloc, @intCast(old_ids.len));
        for (old_ids) |id| retiring.putAssumeCapacity(id, {});

        var keep_count: usize = 0;
        var retire_count: usize = 0;
        for (old.segments) |*seg| {
            if (retiring.contains(seg.id)) {
                retire_count += 1;
            } else {
                keep_count += 1;
            }
        }

        const new_segments = try self.alloc.alloc(SegmentEntry, keep_count + replacements.len);
        errdefer self.alloc.free(new_segments);
        const retired = try scratch_alloc.alloc(SegmentEntry, retire_count);
        errdefer scratch_alloc.free(retired);
        var idx: usize = 0;
        var ret_idx: usize = 0;
        for (old.segments) |seg| {
            if (retiring.contains(seg.id)) {
                retired[ret_idx] = seg;
                ret_idx += 1;
            } else {
                new_segments[idx] = seg;
                idx += 1;
            }
        }

        // Kept segments whose tombstones change get a private cell over the
        // same physical segment (as `shareMaskedImmutableSegments` does), so
        // the new tombstones are visible exactly in this snapshot.
        const Fork = PreparedSegmentReplacement.Fork;
        const forks = try scratch_alloc.alloc(Fork, kept.len);
        var forks_created: usize = 0;
        errdefer {
            for (forks[0..forks_created]) |fork| destroyFork(self.alloc, &new_segments[fork.position], fork.previous);
            scratch_alloc.free(forks);
        }
        if (kept.len != 0) {
            // Positions resolved once, not searched per changed segment.
            var positions = std.AutoHashMapUnmanaged(u64, u32).empty;
            defer positions.deinit(scratch_alloc);
            try positions.ensureTotalCapacity(scratch_alloc, @intCast(keep_count));
            for (new_segments[0..keep_count], 0..) |seg, i| positions.putAssumeCapacity(seg.id, @intCast(i));
            for (kept) |*deletion| {
                const position = positions.get(deletion.id) orelse return error.InvalidSegment;
                const seg = &new_segments[position];
                const owner = try seg.physicalOwner();
                const shared = try SegmentEntry.createShared(self.alloc, seg.data, seg.reader.encoded());
                if (deletion.bitmap) |bitmap| {
                    if (bitmap.isEmpty()) deletion.deinit() else {
                        shared.deleted = bitmap;
                        shared.deleted_count.store(@intCast(bitmap.cardinality()), .release);
                        deletion.bitmap = null;
                    }
                }
                shared.physical_parent = owner;
                forks[forks_created] = .{ .position = position, .previous = seg.shared };
                seg.shared = shared;
                forks_created += 1;
            }
            stable_sort.sort(Fork, forks[0..forks_created], {}, struct {
                fn less(_: void, a: Fork, b: Fork) bool {
                    return a.position < b.position;
                }
            }.less);
        }

        var cells_created: usize = 0;
        errdefer for (new_segments[keep_count .. keep_count + cells_created]) |*seg| {
            SegmentEntry.destroyShared(self.alloc, seg.shared);
        };
        for (replacements, 0..) |*replacement, i| {
            const shared = try SegmentEntry.createShared(self.alloc, replacement.data, &replacement_readers[i]);
            var shared_initialized = false;
            errdefer if (!shared_initialized) {
                SegmentEntry.destroyShared(self.alloc, shared);
            };
            if (replacement.deleted_owned) |owned| {
                if (owned.isEmpty()) {
                    var empty = owned;
                    empty.deinit();
                } else {
                    shared.deleted = owned;
                    shared.deleted_count.store(@intCast(owned.cardinality()), .release);
                }
                replacement.deleted_owned = null;
            } else if (replacement.deleted) |deleted| {
                if (!deleted.isEmpty()) {
                    shared.deleted = try deleted.clone(self.alloc);
                    shared.deleted_count.store(@intCast(deleted.cardinality()), .release);
                    // Coverage remains lazy; its first observation includes
                    // this replacement bitmap while holding a deletion lease.
                }
            }
            new_segments[idx] = .{
                .id = replacement.id,
                .data = replacement.data,
                .reader = .fromEncoded(replacement_readers[i]),
                .layout_bytes = SegmentEntry.admissionLayoutBytes(replacement.data, &replacement_readers[i]),
                .shared = shared,
            };
            cells_created += 1;
            shared_initialized = true;
            idx += 1;
        }

        // Appends retain every old segment, so their field-name storage and
        // aggregate totals remain valid. Read only the newly added segments.
        var global_field_lens = try cloneGlobalFieldLens(self.alloc, old.global_total_field_len);
        errdefer global_field_lens.deinit(self.alloc);
        // Only changed readers contribute statistics. Rebind keys below to
        // retained/new reader storage before the old snapshot can disappear.
        for (retired[0..ret_idx]) |*segment| {
            var removed = std.StringHashMapUnmanaged(u64).empty;
            defer removed.deinit(self.alloc);
            try addSegmentFieldLens(self.alloc, &removed, segment.reader.encoded());
            var iterator = removed.iterator();
            while (iterator.next()) |entry| {
                const total = global_field_lens.getPtr(entry.key_ptr.*) orelse return error.InvalidSegment;
                total.* = try std.math.sub(u64, total.*, entry.value_ptr.*);
            }
        }
        for (replacement_readers) |*reader| try addSegmentFieldLens(self.alloc, &global_field_lens, reader);
        if (ret_idx != 0) {
            var rebound = std.StringHashMapUnmanaged(u64).empty;
            errdefer rebound.deinit(self.alloc);
            for (new_segments) |*segment| for (segment.reader.encoded().fields) |field| {
                if (global_field_lens.get(field.name)) |total| try rebound.put(self.alloc, field.name, total);
            };
            global_field_lens.deinit(self.alloc);
            global_field_lens = rebound;
        }
        const new_snap = try self.alloc.create(IndexSnapshot);
        new_snap.* = .{
            .alloc = self.alloc,
            .ref_count = 1,
            // Unlocked, `publishIfCurrent` stamps it under the lock.
            .epoch = if (locked) self.next_epoch else 0,
            .segments = numberSegments(new_segments, if (ret_idx == 0) keep_count else 0),
            .global_total_field_len = global_field_lens,
            .term_doc_freq_cache_mu = .unlocked,
            .term_doc_freq_cache = .empty,
            .term_doc_freq_cache_hits = 0,
            .term_doc_freq_cache_misses = 0,
            .bm25_bound_table_cache_mu = .unlocked,
            .bm25_bound_table_cache = .empty,
        };
        errdefer self.alloc.destroy(new_snap);
        const cleanup = if (retired.len == 0) null else self.retired_segment_cleanup;
        if (cleanup) |owner| if (owner.reserve) |reserve| {
            std.debug.assert(owner.cancel != null);
            try reserve(owner.ptr, retired.len);
        };
        replacement_readers_initialized = 0;
        cells_created = 0;
        // Publication takes the larger of this and the writer's own.
        var next_segment_id: u64 = if (locked) self.next_segment_id else 0;
        for (replacements) |replacement| {
            if (!isLevel0SegmentId(replacement.id) and replacement.id >= next_segment_id) next_segment_id = replacement.id + 1;
        }
        return .{
            .writer = self,
            .snapshot = new_snap,
            .retired = retired,
            .cleanup = cleanup,
            .staging_alloc = scratch_alloc,
            .carried_count = keep_count,
            .forks = forks,
            .next_segment_id = next_segment_id,
            .locked = locked,
            .base = if (locked) null else old,
        };
    }

    /// Atomically remove one or more segments without replacement.
    pub fn removeSegments(self: *IndexWriter, old_ids: []const u64) !void {
        if (old_ids.len == 0) return;
        var prepared = try self.prepareSegmentsManyData(old_ids, &.{});
        prepared.publish();
    }

    /// Set deletion bitmap for a segment by ID (for recovery).
    pub fn setDeletionBitmap(self: *IndexWriter, seg_id: u64, bitmap: roaring.RoaringBitmap) void {
        self.lockMutex();
        defer self.mu.unlock();

        var owned_bitmap = bitmap;
        const snap = @atomicLoad(*IndexSnapshot, &self.current, .acquire);
        for (snap.segments) |*seg| {
            if (seg.id == seg_id) return replaceDeletionLocked(seg, owned_bitmap, &.{});
        }
        // Ownership is transferred to this API even when recovery references
        // a segment that is no longer active.
        owned_bitmap.deinit();
    }

    /// Under the writer lock. Takes `bitmap`.
    fn replaceDeletionLocked(seg: *SegmentEntry, bitmap: roaring.RoaringBitmap, missing_live: []const ?u32) void {
        var owned_bitmap = bitmap;
        const replacement_deleted: u32 = @intCast(owned_bitmap.cardinality());
        const current_deleted = seg.shared.deleted_count.load(.acquire);
        // Restoring a document that lacks a value must make coverage
        // non-queryable before its tombstone disappears. Additional
        // deletions become queryable only after their tombstones are
        // visible to executors.
        publishReplacementMissingLiveCounts(seg.shared, seg.reader.doc_count, &owned_bitmap, true, missing_live);
        // When documents are restored, publish the larger count first;
        // readers may over-fetch while the bitmap is replaced but can
        // never under-fetch newly visible documents. For additional
        // deletions, publish the tombstone first and lower the count
        // afterward.
        if (replacement_deleted < current_deleted) {
            seg.shared.deleted_count.store(replacement_deleted, .release);
        }
        {
            seg.shared.lockDeletionExclusive();
            defer seg.shared.unlockDeletionExclusive();
            if (seg.shared.deleted) |*d| {
                var old_del = d.*;
                old_del.deinit();
            }
            seg.shared.deleted = owned_bitmap;
        }
        if (replacement_deleted >= current_deleted) {
            seg.shared.deleted_count.store(replacement_deleted, .release);
        }
        publishReplacementMissingLiveCounts(seg.shared, seg.reader.doc_count, &seg.shared.deleted.?, false, missing_live);
    }

    /// Delete a document by its external ID.
    /// Returns true if the document was found and deleted, false if not found.
    pub fn deleteById(self: *IndexWriter, doc_id: []const u8) !bool {
        const delete_infos = try self.deleteAllByIdTracked(self.alloc, doc_id);
        defer freeDeleteInfos(self.alloc, delete_infos);
        return delete_infos.len != 0;
    }

    pub const DeleteInfo = struct {
        seg_id: u64,
        bitmap_bytes: []u8,
        local_ids: []u32,
        applied_count: usize,
        created_bitmap: bool,
        deleted_count_incremented: bool,
    };

    pub fn freeDeleteInfos(alloc: Allocator, delete_infos: []DeleteInfo) void {
        for (delete_infos) |delete_info| {
            if (delete_info.bitmap_bytes.len > 0) alloc.free(delete_info.bitmap_bytes);
            alloc.free(delete_info.local_ids);
        }
        alloc.free(delete_infos);
    }

    pub fn rollbackDeleteInfos(self: *IndexWriter, delete_infos: []const DeleteInfo) void {
        self.lockMutex();
        defer self.mu.unlock();
        self.rollbackDeleteInfosLocked(delete_infos);
    }

    fn rollbackDeleteInfosLocked(self: *IndexWriter, delete_infos: []const DeleteInfo) void {
        const snap = @atomicLoad(*IndexSnapshot, &self.current, .acquire);
        for (delete_infos) |delete_info| {
            for (snap.segments) |*seg| {
                if (seg.id != delete_info.seg_id) continue;
                // Raise the count before removing tombstones. A concurrent
                // reader can temporarily over-fetch, but cannot miss a document
                // that becomes visible during rollback.
                updateMissingLiveCountsForDeletedDocs(
                    seg.shared,
                    delete_info.local_ids[0..delete_info.applied_count],
                    false,
                );
                if (delete_info.deleted_count_incremented) {
                    _ = seg.shared.deleted_count.fetchSub(@intCast(delete_info.applied_count), .acq_rel);
                }
                {
                    seg.shared.lockDeletionExclusive();
                    defer seg.shared.unlockDeletionExclusive();
                    if (seg.shared.deleted) |*deleted| {
                        for (delete_info.local_ids[0..delete_info.applied_count]) |local_id| deleted.removeRetainingStorage(local_id);
                        if (delete_info.created_bitmap and deleted.cardinality() == 0) {
                            deleted.deinit();
                            seg.shared.deleted = null;
                        }
                    }
                }
                break;
            }
        }
    }

    /// Delete every live copy of a document and return one updated deletion
    /// bitmap per affected segment for atomic persistence by the caller.
    pub fn deleteAllByIdTracked(self: *IndexWriter, alloc: Allocator, doc_id: []const u8) ![]DeleteInfo {
        return self.deleteAllByIdsTracked(alloc, &.{doc_id});
    }

    /// Delete every live copy of a set of external document IDs with one
    /// traversal of each segment. Returning one bitmap per affected segment
    /// lets persistent callers commit the complete batch atomically.
    pub fn deleteAllByIdsTracked(self: *IndexWriter, alloc: Allocator, doc_ids: []const []const u8) ![]DeleteInfo {
        self.lockMutex();
        var locked = true;
        defer if (locked) self.mu.unlock();

        var wanted = std.StringHashMapUnmanaged(void).empty;
        defer wanted.deinit(alloc);
        for (doc_ids) |doc_id| {
            if (doc_id.len > 0) try wanted.put(alloc, doc_id, {});
        }

        const snap = @atomicLoad(*IndexSnapshot, &self.current, .acquire);
        self.lockSnapshotMutex();
        const staging = self.replay_base != null;
        self.snapshot_mu.unlock();
        var kept: std.ArrayListUnmanaged(KeptDeletion) = .empty;
        defer {
            for (kept.items) |*item| item.deinit();
            kept.deinit(alloc);
        }
        var delete_infos = std.ArrayListUnmanaged(DeleteInfo).empty;
        errdefer {
            if (!staging) self.rollbackDeleteInfosLocked(delete_infos.items);
            for (delete_infos.items) |delete_info| {
                if (delete_info.bitmap_bytes.len > 0) alloc.free(delete_info.bitmap_bytes);
                alloc.free(delete_info.local_ids);
            }
            delete_infos.deinit(alloc);
        }

        for (snap.segments) |*seg| {
            var local_ids = std.ArrayListUnmanaged(u32).empty;
            defer local_ids.deinit(alloc);
            {
                seg.shared.lockDeletionShared();
                defer seg.shared.unlockDeletionShared();
                var identities = @import("segment_source.zig").Scratch.init(alloc, 64 * 1024);
                defer identities.deinit();
                for (0..seg.reader.doc_count) |local_id| {
                    identities.reset();
                    const id = (try seg.reader.storedIdAlloc(identities.allocator(), @intCast(local_id))) orelse continue;
                    if (wanted.contains(id)) {
                        if (seg.shared.deleted) |d| {
                            if (d.contains(@intCast(local_id))) continue;
                        }
                        try local_ids.append(alloc, @intCast(local_id));
                    }
                }
            }
            if (local_ids.items.len == 0) continue;

            const owned_local_ids = try local_ids.toOwnedSlice(alloc);
            if (staging) {
                // Changing shared tombstones would also change snapshots pinned
                // before replay. Fork only touched cells, sharing segment data.
                errdefer alloc.free(owned_local_ids);
                const previous = try seg.cloneDeleted(self.alloc);
                var bitmap = previous orelse roaring.RoaringBitmap.init(self.alloc);
                errdefer bitmap.deinit();
                for (owned_local_ids) |id| try bitmap.add(id);
                const bytes = try bitmap.toBytes(alloc);
                errdefer alloc.free(bytes);
                try kept.ensureUnusedCapacity(alloc, 1);
                try delete_infos.append(alloc, .{
                    .seg_id = seg.id,
                    .bitmap_bytes = bytes,
                    .local_ids = owned_local_ids,
                    .applied_count = owned_local_ids.len,
                    .created_bitmap = previous == null,
                    .deleted_count_incremented = true,
                });
                kept.appendAssumeCapacity(.{ .id = seg.id, .bitmap = bitmap });
                continue;
            }
            var local_ids_transferred = false;
            errdefer if (!local_ids_transferred) alloc.free(owned_local_ids);
            {
                seg.shared.lockDeletionExclusive();
                defer seg.shared.unlockDeletionExclusive();
                const created_bitmap = seg.shared.deleted == null;
                try delete_infos.append(alloc, .{
                    .seg_id = seg.id,
                    .bitmap_bytes = &.{},
                    .local_ids = owned_local_ids,
                    .applied_count = 0,
                    .created_bitmap = created_bitmap,
                    .deleted_count_incremented = false,
                });
                local_ids_transferred = true;
                if (created_bitmap) seg.shared.deleted = roaring.RoaringBitmap.init(self.alloc);
                for (owned_local_ids) |local_id| {
                    try seg.shared.deleted.?.add(local_id);
                    updateMissingLiveCountsForDeletedDocs(seg.shared, &.{local_id}, true);
                    delete_infos.items[delete_infos.items.len - 1].applied_count += 1;
                }
                const applied_count: u32 = @intCast(delete_infos.items[delete_infos.items.len - 1].applied_count);
                _ = seg.shared.deleted_count.fetchAdd(applied_count, .acq_rel);
                delete_infos.items[delete_infos.items.len - 1].deleted_count_incremented = true;
            }
            // Serialization is read-only. Publish the completed mutation
            // before allocating the persisted bitmap so searches are blocked
            // only for the short container update, not for encoding.
            {
                seg.shared.lockDeletionShared();
                defer seg.shared.unlockDeletionShared();
                delete_infos.items[delete_infos.items.len - 1].bitmap_bytes = try seg.shared.deleted.?.toBytes(alloc);
            }
        }
        const result = try delete_infos.toOwnedSlice(alloc);
        errdefer freeDeleteInfos(alloc, result);
        if (kept.items.len != 0) {
            var publication = try self.buildSegmentReplacement(snap, alloc, &.{}, &.{}, kept.items, true);
            publication.publish();
            // publish releases the writer mutex.
            locked = false;
        }
        return result;
    }

    /// Sets committed tombstones on this writer's copy of `seg_id`, if it is
    /// loaded. Used once a write's deletes are durable: queries never see a
    /// delete before it is.
    pub fn applyCommittedDeletes(self: *IndexWriter, seg_id: u64, local_ids: []const u32) !void {
        self.lockMutex();
        defer self.mu.unlock();
        const snap = @atomicLoad(*IndexSnapshot, &self.current, .acquire);
        const index = (try snap.segmentIndex(seg_id)) orelse return;
        const seg = &snap.segments[index];
        seg.shared.lockDeletionExclusive();
        defer seg.shared.unlockDeletionExclusive();
        if (seg.shared.deleted == null) seg.shared.deleted = roaring.RoaringBitmap.init(self.alloc);
        var added: u32 = 0;
        defer _ = seg.shared.deleted_count.fetchAdd(added, .acq_rel);
        for (local_ids) |local_id| {
            if (local_id >= seg.reader.doc_count) continue;
            if (seg.shared.deleted.?.contains(local_id)) continue;
            try seg.shared.deleted.?.add(local_id);
            updateMissingLiveCountsForDeletedDocs(seg.shared, &.{local_id}, true);
            added += 1;
        }
    }

    /// Update a document by its external ID: deletes the old version and indexes the new one.
    pub fn updateById(self: *IndexWriter, doc_id: []const u8, segment_bytes: []const u8) !void {
        _ = try self.deleteById(doc_id);
        try self.addSegment(segment_bytes);
    }
};

// ============================================================================
// Tests
// ============================================================================

fn buildTestSegment(alloc: Allocator, docs: []const struct { terms: []const inverted.InvertedIndexBuilder.TermHit }) ![]u8 {
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();

    for (docs, 0..) |doc, i| {
        try inv_builder.addDocument(@intCast(i), doc.terms);
    }
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("body");
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);

    for (docs, 0..) |_, i| {
        var id_buf: [16]u8 = undefined;
        const id_str = std.fmt.bufPrint(&id_buf, "{d}", .{i}) catch unreachable;
        try seg_writer.addStoredDoc(id_str, "{}");
    }

    return seg_writer.build();
}

fn buildSparseTypedDocValuesTestSegment(alloc: Allocator, doc_count: u32) ![]u8 {
    var values = typed_dv.TypedDocValuesWriter.init(alloc, .u64_val, typed_dv.default_chunk_size);
    defer values.deinit();
    try values.add(0, .{ .u64_val = 42 });
    const value_bytes = try values.build();
    defer alloc.free(value_bytes);

    var segment = segment_mod.SegmentWriter.init(alloc);
    defer segment.deinit();
    const field_index = try segment.addField("rank");
    try segment.addSection(field_index, .typed_doc_values, value_bytes);
    for (0..doc_count) |doc_id| {
        var id_buf: [32]u8 = undefined;
        const id = try std.fmt.bufPrint(&id_buf, "doc:{d}", .{doc_id});
        try segment.addStoredDoc(id, "{}");
    }
    return segment.build();
}

test "published text query pins typed coverage across a deletion before first use" {
    const a = std.testing.allocator;
    const bytes = try buildSparseTypedDocValuesTestSegment(a, 2);
    defer a.free(bytes);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const before = try writer.acquireStatementSnapshot();
    defer before.release();
    try std.testing.expect(try writer.deleteById("doc:1"));
    const after = try writer.acquireStatementSnapshot();
    defer after.release();
    const old = &before.segments[0];
    const new = &after.segments[0];
    try std.testing.expectEqual(.covered, (try new.typedDocValuesCoverage("rank")).?.status);
    try std.testing.expect(old.cachedTypedDocValuesCoverage("rank") == .uninitialized);
    try std.testing.expectEqual(.sparse_live_doc_values, (try old.typedDocValuesCoverage("rank")).?.status);
    try std.testing.expectEqual(.covered, new.cachedTypedDocValuesCoverage("rank").initialized.status);
    try std.testing.expectEqual(.sparse_live_doc_values, old.cachedTypedDocValuesCoverage("rank").initialized.status);
    try std.testing.expect(try new.typedDocValuesCoverage("absent") == null);
}

test "published text query pins sparse present membership once across mask revisions" {
    const a = std.testing.allocator;
    const bytes = try buildSparseTypedDocValuesTestSegment(a, 4);
    defer a.free(bytes);
    const slice = resource_manager_mod.Slice.full_text_statement_visibility;
    for ([_]bool{ false, true }) |late| {
        var manager = resource_manager_mod.ResourceManager.init(.{});
        defer manager.deinit(a);
        {
            var writer = try IndexWriter.init(a);
            var live = true;
            defer if (live) writer.deinit();
            try writer.addSegment(bytes);
            if (!late) writer.attachResourceManager(&manager);
            const old = try writer.acquireStatementSnapshot();
            defer old.release();
            const early = &old.segments[0];
            if (late) {
                try std.testing.expectEqual(.sparse_live_doc_values, (try early.typedDocValuesCoverage("rank")).?.status);
                writer.attachResourceManager(&manager);
            }
            for ([_][]const u8{ "doc:1", "doc:2", "doc:3" }) |id| try std.testing.expect(try writer.deleteById(id));
            const dense = try writer.acquireStatementSnapshot();
            defer dense.release();
            try std.testing.expect(try writer.deleteById("doc:0"));
            const empty = try writer.acquireStatementSnapshot();
            defer empty.release();
            writer.deinit();
            live = false;
            const prior = manager.sliceStats(slice).used_bytes;
            try std.testing.expectEqual(.covered, (try dense.segments[0].typedDocValuesCoverage("rank")).?.status);
            const field = &early.shared.columnOwner().typed_doc_values_coverage[0];
            try std.testing.expect(!field.membership_is_missing);
            const size = field.membership_doc_ids.?.containerCapacityBytes();
            try std.testing.expect(size > 0);
            if (late) try std.testing.expectEqual(size, early.shared.columnOwner().standalone_membership_bytes);
            const expected = prior + if (late) @as(u64, 0) else size;
            try std.testing.expectEqual(.sparse_live_doc_values, (try early.typedDocValuesCoverage("rank")).?.status);
            try std.testing.expectEqual(.covered, (try empty.segments[0].typedDocValuesCoverage("rank")).?.status);
            try std.testing.expectEqual(expected, manager.sliceStats(slice).used_bytes);
        }
        try std.testing.expectEqual(0, manager.sliceStats(slice).used_bytes);
    }
}

test "published text query pins recover from sparse membership admission failure" {
    const a = std.testing.allocator;
    const bytes = try buildSparseTypedDocValuesTestSegment(a, 4);
    defer a.free(bytes);
    const slice = resource_manager_mod.Slice.full_text_statement_visibility;
    const inventory = @sizeOf(IndexSnapshot) + @sizeOf(SegmentEntry);
    var budgets = resource_manager_mod.Options.defaultBudgets();
    budgets[@backingInt(slice)] = .{ .hard_limit_bytes = inventory + @sizeOf(SegmentShared) + @sizeOf(SegmentShared.MaskCoverage) + 1024 };
    var manager = resource_manager_mod.ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(a);
    {
        var writer = try IndexWriter.init(a);
        defer writer.deinit();
        try writer.addSegment(bytes);
        writer.attachResourceManager(&manager);
        const held = try writer.acquireStatementSnapshot();
        defer held.release();
        const segment = &held.segments[0];
        {
            var pressure = try manager.reserveWithoutReclaim(slice, 1024);
            defer pressure.release();
            try std.testing.expectError(error.ResourceBudgetExceeded, segment.typedDocValuesCoverage("rank"));
            try std.testing.expect(segment.cachedTypedDocValuesCoverage("rank") == .uninitialized);
        }
        try std.testing.expect(try writer.deleteById("doc:1"));
        try std.testing.expectEqual(.sparse_live_doc_values, (try segment.typedDocValuesCoverage("rank")).?.status);
    }
    try std.testing.expectEqual(0, manager.sliceStats(slice).used_bytes);
}

test "typed doc values coverage is lazy and retains compact sparse membership" {
    const alloc = std.testing.allocator;
    const segment_bytes = try buildSparseTypedDocValuesTestSegment(alloc, 64);
    defer alloc.free(segment_bytes);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(segment_bytes);

    const segment = &writer.snapshot().segments[0];
    try std.testing.expectEqual(@as(usize, 1), segment.shared.typed_doc_values_coverage.len);
    const cached = &segment.shared.typed_doc_values_coverage[0];
    // Segment publication must not decode typed values or allocate a
    // document-cardinality coverage structure.
    try std.testing.expect(!cached.initialized.load(.acquire));
    try std.testing.expect(cached.membership_doc_ids == null);
    try std.testing.expect(segment.cachedTypedDocValuesCoverage("rank") == .uninitialized);
    try std.testing.expect(segment.cachedTypedDocValuesCoverage("not-indexed") == .missing);

    const coverage = (try segment.typedDocValuesCoverage("rank")).?;
    try std.testing.expectEqual(TypedDocValuesCoverageStatus.sparse_live_doc_values, coverage.status);
    try std.testing.expect(cached.initialized.load(.acquire));
    try std.testing.expect(!cached.membership_is_missing);
    try std.testing.expectEqual(@as(usize, 1), cached.membership_doc_ids.?.cardinality());
    try std.testing.expectEqual(@as(u32, 63), cached.missing_live_count.load(.acquire));
    switch (segment.cachedTypedDocValuesCoverage("rank")) {
        .initialized => |initialized| try std.testing.expectEqual(TypedDocValuesCoverageStatus.sparse_live_doc_values, initialized.status),
        else => return error.TestUnexpectedResult,
    }

    // With present-ID polarity, deleting an absent value decrements coverage;
    // deleting the one present value does not.
    try std.testing.expect(try writer.deleteById("doc:1"));
    try std.testing.expectEqual(@as(u32, 62), cached.missing_live_count.load(.acquire));
    try std.testing.expect(try writer.deleteById("doc:0"));
    try std.testing.expectEqual(@as(u32, 62), cached.missing_live_count.load(.acquire));
}

// A refresh prepares the deletions of the segments it keeps, with their
// coverage counts, outside the writer lock, and installs them in one pass:
// each found at its prepared position, or searched for when it moved.
test "typed doc values coverage admission honors cancellation deadline and contention" {
    const alloc = std.testing.allocator;
    const segment_bytes = try buildSparseTypedDocValuesTestSegment(alloc, 64);
    defer alloc.free(segment_bytes);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(segment_bytes);
    const segment = &writer.snapshot().segments[0];
    const cached = &segment.shared.typed_doc_values_coverage[0];

    try std.testing.expectError(error.Timeout, segment.typedDocValuesCoverageWithValidation("rank", .{
        .execution_deadline_ns = 0,
    }));
    try std.testing.expect(!cached.initialized.load(.acquire));

    var canceled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, segment.typedDocValuesCoverageWithValidation("rank", .{
        .cancellation = CancellationToken.fromAtomic(&canceled),
    }));
    try std.testing.expect(!cached.initialized.load(.acquire));

    {
        segment.shared.lockDeletionExclusive();
        defer segment.shared.unlockDeletionExclusive();
        try std.testing.expectError(error.StorageReadTemporarilyUnavailable, segment.typedDocValuesCoverageWithValidation("rank", .{}));
        try std.testing.expectError(error.Timeout, segment.typedDocValuesCoverageWithValidation("rank", .{
            .join_initialization = true,
            .execution_deadline_ns = platform_time.monotonicNs() + 20 * std.time.ns_per_ms,
        }));
        try std.testing.expect(!cached.initialized.load(.acquire));
    }

    try std.testing.expect(cached.initialization_mutex.tryLock());
    defer cached.unlockInitialization();
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, segment.typedDocValuesCoverageWithValidation("rank", .{}));
    try std.testing.expect(!cached.initialized.load(.acquire));
}

test "typed doc values coverage retries a failed immutable chunk read" {
    const alloc = std.testing.allocator;
    const bytes = try buildSparseTypedDocValuesTestSegment(alloc, 64);
    defer alloc.free(bytes);
    const Backend = struct {
        data: []const u8,
        fail: bool = false,

        fn read(raw: *anyopaque, offset: u64, out: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.fail) return error.StorageReadTemporarilyUnavailable;
            @memcpy(out, self.data[@intCast(offset)..][0..out.len]);
        }

        fn close(_: *anyopaque) void {}
    };
    var backend: Backend = .{ .data = bytes };
    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(.{ .ranges = .{
        .ptr = &backend,
        .length = bytes.len,
        .read_into = Backend.read,
        .close = Backend.close,
    } }));
    // Admission can cache this tiny fixture's only payload page. Bind an
    // independent query reader so its first chunk must reach the backend.
    const physical = &writer.snapshot().segments[0];
    var segment = physical.*;
    segment.reader = .fromEncoded(try physical.reader.encoded().bindSource(alloc, physical.data.source()));
    defer segment.reader.deinit();
    const control: CoverageValidation = .{ .join_initialization = true };
    backend.fail = true;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, segment.typedDocValuesCoverageWithValidation("rank", control));
    try std.testing.expect(!segment.shared.typed_doc_values_coverage[0].initialized.load(.acquire));
    backend.fail = false;
    const recovered = (try segment.typedDocValuesCoverageWithValidation("rank", control)).?;
    try std.testing.expectEqual(TypedDocValuesCoverageStatus.sparse_live_doc_values, recovered.status);
}

test "concurrent typed doc values coverage initialization publishes one stable summary" {
    if (builtin.single_threaded) return error.SkipZigTest;

    const alloc = std.heap.smp_allocator;
    const segment_bytes = try buildSparseTypedDocValuesTestSegment(alloc, 8192);
    defer alloc.free(segment_bytes);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(segment_bytes);
    const segment = &writer.snapshot().segments[0];

    const Reader = struct {
        segment: *const SegmentEntry,
        start: *std.atomic.Value(bool),
        failed: *std.atomic.Value(bool),

        fn run(self: *@This()) void {
            while (!self.start.load(.acquire)) spinOrYield();
            const coverage = (self.segment.typedDocValuesCoverage("rank") catch {
                self.failed.store(true, .release);
                return;
            }) orelse {
                self.failed.store(true, .release);
                return;
            };
            if (coverage.status != .sparse_live_doc_values or coverage.value_type != .u64_val) {
                self.failed.store(true, .release);
            }
        }
    };

    var start = std.atomic.Value(bool).init(false);
    var failed = std.atomic.Value(bool).init(false);
    var reader_a = Reader{ .segment = segment, .start = &start, .failed = &failed };
    var reader_b = Reader{ .segment = segment, .start = &start, .failed = &failed };
    var thread_a = try std.testing.io.concurrent(Reader.run, .{&reader_a});
    defer {
        start.store(true, .release);
        thread_a.await(std.testing.io);
    }
    var thread_b = try std.testing.io.concurrent(Reader.run, .{&reader_b});
    start.store(true, .release);
    thread_a.await(std.testing.io);
    thread_b.await(std.testing.io);

    try std.testing.expect(!failed.load(.acquire));
    const cached = &segment.shared.typed_doc_values_coverage[0];
    try std.testing.expect(cached.initialized.load(.acquire));
    try std.testing.expectEqual(@as(u32, 8191), cached.missing_live_count.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), cached.membership_doc_ids.?.cardinality());
}

test "typed doc values corruption is classified lazily without rejecting segment admission" {
    const alloc = std.testing.allocator;
    var segment = segment_mod.SegmentWriter.init(alloc);
    defer segment.deinit();
    const field_index = try segment.addField("rank");
    try segment.addSection(field_index, .typed_doc_values, "malformed");
    try segment.addStoredDoc("doc:0", "{}");
    const segment_bytes = try segment.build();
    defer alloc.free(segment_bytes);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(segment_bytes);
    const indexed = &writer.snapshot().segments[0];
    try std.testing.expect(!indexed.shared.typed_doc_values_coverage[0].initialized.load(.acquire));

    const coverage = (try indexed.typedDocValuesCoverage("rank")).?;
    try std.testing.expectEqual(TypedDocValuesCoverageStatus.malformed_doc_values_section, coverage.status);
    try std.testing.expect(indexed.shared.typed_doc_values_coverage[0].initialized.load(.acquire));
}

fn mapTestSegment(segment_bytes: []const u8) !SegmentData {
    if (comptime builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi) {
        return error.SkipZigTest;
    }
    const mapped = try std.heap.page_allocator.alignedAlloc(
        u8,
        std.mem.Alignment.fromByteUnits(std.heap.page_size_min),
        segment_bytes.len,
    );
    @memcpy(mapped, segment_bytes);
    return SegmentData.fromMapped(mapped);
}

test "mapped text CRC admission rejects late stored metadata corruption with and without hints" {
    const a = std.testing.allocator;
    var writer = segment_mod.SegmentWriter.init(a);
    defer writer.deinit();
    const id = try a.alloc(u8, 1024);
    defer a.free(id);
    @memset(id, 'x');
    for (0..600) |i| {
        std.mem.writeInt(u32, id[0..4], @intCast(i), .little);
        try writer.addStoredDoc(id, "value");
    }
    const encoded = try writer.build();
    defer a.free(encoded);
    var data = try mapTestSegment(encoded);
    defer data.deinit(a);
    data.madviseAccessPattern();
    const end = encoded.len;
    const start = std.mem.readInt(u64, encoded[end - 48 ..][0..8], .big);
    const len = std.mem.readInt(u64, encoded[end - 32 ..][0..8], .big);
    try std.testing.expect(len > 512 * 1024);
    const last: usize = @intCast(start + len - 1);
    for ([_]bool{ false, true }) |hints| {
        var reader = try segment_mod.SegmentReader.initLocalMapping(a, data.bytes(), false, hints);
        defer reader.deinit();
        try std.testing.expectEqual(600, reader.doc_count);
        data.mmap[last] ^= 1;
        defer data.mmap[last] ^= 1;
        try std.testing.expectError(error.CrcMismatch, segment_mod.SegmentReader.initLocalMapping(a, data.bytes(), false, hints));
    }
}

test "mapped text CRC verifies later windows and leaves heap readers unchanged" {
    const a = std.testing.allocator;
    var writer = segment_mod.SegmentWriter.init(a);
    defer writer.deinit();
    try writer.addStoredDoc("doc", "source");
    const field = try writer.addField("content");
    const payload = try a.alloc(u8, 600 * 1024);
    defer a.free(payload);
    @memset(payload, 0x5a);
    try writer.addSection(field, .inverted_text, payload);
    const encoded = try writer.build();
    defer a.free(encoded);
    var heap = try SegmentData.fromOwnedHeap(encoded).initReader(a);
    defer heap.deinit();
    try std.testing.expect(!heap.mapped_crc_hints);
    const offset: usize = @intCast(heap.fields[0].sections[0].offset);
    var data = try mapTestSegment(encoded);
    defer data.deinit(a);
    {
        var reader = try data.initReader(a);
        defer reader.deinit();
        const env = @import("antfly_platform").env;
        if (env.getenv("ANTFLY_BENCH_TEXT_CRC_HINTS") == null and env.getenv("ANTFLY_EXPERIMENT_MAPPED_TEXT_CRC") == null)
            try std.testing.expectEqual(builtin.os.tag == .linux, reader.mapped_crc_hints);
        try std.testing.expectEqualSlices(u8, payload, (try reader.getSection("content", .inverted_text)).?);
    }
    // A new generation must verify again, even at the same mapping address.
    data.mmap[offset + payload.len - 1] ^= 1;
    var corrupted = try data.initReader(a);
    defer corrupted.deinit();
    for (0..2) |_| try std.testing.expectError(error.CrcMismatch, corrupted.getSection("content", .inverted_text));
}

test "external lake shared immutable mapped segments have one residency owner across forks" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegment(a, &.{.{ .terms = &.{.{ .term = "shared", .freq = 1, .norm = 8 }} }});
    defer a.free(bytes);
    var manager = resource_manager_mod.ResourceManager.init(.{});
    var writer = try IndexWriter.init(a);
    try writer.addSegmentWithIdData(1, try mapTestSegment(bytes));
    writer.attachResourceManager(&manager);
    var fork = try writer.forkImmutable();
    fork.attachResourceManager(&manager);
    try std.testing.expectEqual(@as(u64, @intCast(bytes.len)), manager.sliceStats(.full_text_segment_residency).used_bytes);
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
    writer.deinit();
    try std.testing.expectEqual(@as(u64, @intCast(bytes.len)), manager.sliceStats(.full_text_segment_residency).used_bytes);
    fork.deinit();
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.full_text_segment_residency).used_bytes);
}

test "resource-managed mapped residency evicts cold segments and preserves hot mappings" {
    const alloc = std.testing.allocator;
    const seg_bytes = try buildTestSegment(alloc, &.{
        .{ .terms = &.{.{ .term = "resident", .freq = 1, .norm = 8 }} },
    });
    defer alloc.free(seg_bytes);

    var budgets = resource_manager_mod.Options.defaultBudgets();
    budgets[@backingInt(resource_manager_mod.Slice.full_text_segment_residency)] = .{
        .soft_limit_bytes = @intCast(seg_bytes.len),
        .hard_limit_bytes = @intCast(seg_bytes.len * 8),
    };
    var manager = resource_manager_mod.ResourceManager.init(.{ .budgets = budgets });
    var writer = try IndexWriter.init(alloc);
    var writer_live = true;
    defer if (writer_live) writer.deinit();

    try writer.addSegmentWithIdData(1, try mapTestSegment(seg_bytes));
    try writer.addSegmentWithIdData(2, try mapTestSegment(seg_bytes));
    writer.snapshot().segments[1].noteAccess();
    writer.attachResourceManager(&manager);

    var stats = writer.mappedResidencyStats();
    try std.testing.expectEqual(@as(u64, @intCast(seg_bytes.len * 2)), stats.virtual_mapped_bytes);
    try std.testing.expectEqual(@as(u64, @intCast(seg_bytes.len)), stats.estimated_resident_bytes);
    try std.testing.expectEqual(@as(u64, @intCast(seg_bytes.len)), stats.recently_touched_bytes);
    try std.testing.expectEqual(@as(u64, @intCast(seg_bytes.len)), stats.cold_mapped_bytes);
    try std.testing.expectEqual(@as(u64, 1), stats.eviction_count);
    try std.testing.expectEqual(
        @as(u64, @intCast(seg_bytes.len)),
        manager.sliceStats(.full_text_segment_residency).used_bytes,
    );

    // A query faults the cold mapping back into the conservative estimate.
    // Both mappings are then inside the soft-pressure recent-access window,
    // so the controller reports pressure but does not churn either mapping.
    writer.snapshot().segments[0].noteAccess();
    const now_ns = platform_time.monotonicNs();
    writer.maintainMappedResidencyAt(writer.snapshot(), now_ns);
    stats = writer.mappedResidencyStats();
    try std.testing.expectEqual(@as(u64, @intCast(seg_bytes.len * 2)), stats.estimated_resident_bytes);
    try std.testing.expectEqual(resource_manager_mod.Pressure.soft, manager.sliceStats(.full_text_segment_residency).pressure);

    // Once the older mapping ages beyond the hysteresis window, it is the
    // sole eviction candidate. An active reader still pins it until that
    // access completes, even under pressure.
    const old_segment = &writer.snapshot().segments[0];
    old_segment.beginAccess();
    old_segment.physicalShared().last_mapped_access_ns.store(1, .release);
    const aged_now_ns = @max(now_ns, mapped_residency_recent_ns + std.time.ns_per_s);
    writer.maintainMappedResidencyAt(writer.snapshot(), aged_now_ns);
    stats = writer.mappedResidencyStats();
    try std.testing.expectEqual(@as(u64, @intCast(seg_bytes.len * 2)), stats.estimated_resident_bytes);
    try std.testing.expectEqual(@as(u64, 1), stats.eviction_count);

    old_segment.endAccess();
    writer.maintainMappedResidencyAt(writer.snapshot(), aged_now_ns);
    stats = writer.mappedResidencyStats();
    try std.testing.expectEqual(@as(u64, @intCast(seg_bytes.len)), stats.estimated_resident_bytes);
    try std.testing.expectEqual(@as(u64, 2), stats.eviction_count);

    writer.deinit();
    writer_live = false;
    try std.testing.expectEqual(
        @as(u64, 0),
        manager.sliceStats(.full_text_segment_residency).used_bytes,
    );
}

test "single segment search" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegment(alloc, &.{
        .{ .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{ .{ .term = "hello", .freq = 3, .norm = 15 }, .{ .term = "world", .freq = 1, .norm = 15 } } },
        .{ .terms = &.{.{ .term = "world", .freq = 2, .norm = 8 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    try std.testing.expectEqual(@as(u32, 3), snap.liveDocCount());
    try std.testing.expectEqual(@as(usize, 1), snap.segments.len);

    const results = try snap.search(alloc, "body", &.{"hello"}, 10);
    defer alloc.free(results.hits);
    try std.testing.expectEqual(@as(usize, 2), results.hits.len);
    // Doc 1 (freq=3) should score higher
    try std.testing.expectEqual(@as(u32, 1), results.hits[0].doc_id);
}

test "multi-segment search" {
    const alloc = std.testing.allocator;

    const seg1 = try buildTestSegment(alloc, &.{
        .{ .terms = &.{.{ .term = "search", .freq = 2, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "engine", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg1);

    const seg2 = try buildTestSegment(alloc, &.{
        .{ .terms = &.{.{ .term = "search", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{ .{ .term = "search", .freq = 5, .norm = 12 }, .{ .term = "engine", .freq = 2, .norm = 12 } } },
    });
    defer alloc.free(seg2);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg1);
    try writer.addSegment(seg2);

    const snap = writer.snapshot();
    try std.testing.expectEqual(@as(u32, 4), snap.liveDocCount());
    try std.testing.expectEqual(@as(usize, 2), snap.segments.len);

    const results = try snap.search(alloc, "body", &.{"search"}, 10);
    defer alloc.free(results.hits);
    // 3 docs contain "search" across 2 segments
    try std.testing.expectEqual(@as(usize, 3), results.hits.len);
    try std.testing.expect(results.hits[0].score >= results.hits[1].score);
    try std.testing.expect(results.hits[1].score >= results.hits[2].score);
}

test "snapshot BM25 bound table cache is reused and bounded" {
    const alloc = std.testing.allocator;
    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    const snap = writer.snapshot();

    const first = (try snap.bm25BoundTable(100.0, .{})) orelse return error.TestExpectedEqual;
    const same = (try snap.bm25BoundTable(100.0, .{})) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(first, same);

    for (1..max_bm25_bound_tables_per_snapshot) |i| {
        const config = inverted.BM25Config{ .k1 = 1.2 + @as(f32, @floatFromInt(i)) * 0.1 };
        try std.testing.expect((try snap.bm25BoundTable(100.0, config)) != null);
    }
    try std.testing.expect((try snap.bm25BoundTable(100.0, .{ .k1 = 9.0 })) == null);
    try std.testing.expectEqual(max_bm25_bound_tables_per_snapshot, snap.bm25_bound_table_cache.count());
}

test "multi-segment search merges per-segment top-k globally" {
    const alloc = std.testing.allocator;

    const seg1 = try buildTestSegment(alloc, &.{
        .{ .terms = &.{.{ .term = "rare", .freq = 10, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "rare", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg1);

    const seg2 = try buildTestSegment(alloc, &.{
        .{ .terms = &.{.{ .term = "rare", .freq = 9, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "rare", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg2);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg1);
    try writer.addSegment(seg2);

    const snap = writer.snapshot();
    try std.testing.expectEqual(@as(usize, 2), snap.segments.len);

    const results = try snap.search(alloc, "body", &.{"rare"}, 2);
    defer alloc.free(results.hits);

    try std.testing.expectEqual(@as(usize, 2), results.hits.len);
    try std.testing.expectEqual(@as(u32, 4), results.total_count);
    try std.testing.expectEqual(scorer_mod.TotalHitsRelation.exact, results.total_relation);
    try std.testing.expectEqual(@as(u32, 0), results.hits[0].doc_id);
    try std.testing.expectEqual(@as(u32, 2), results.hits[1].doc_id);
    try std.testing.expect(results.hits[0].score >= results.hits[1].score);
}

test "fragmented snapshot retains segment bound pruning" {
    const alloc = std.testing.allocator;
    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();

    for (0..17) |segment_idx| {
        const freq: u32 = if (segment_idx == 0) 100 else 1;
        const norm: u32 = if (segment_idx == 0) 1 else 100;
        const segment = try buildTestSegment(alloc, &.{
            .{ .terms = &.{.{ .term = "rare", .freq = freq, .norm = norm }} },
        });
        defer alloc.free(segment);
        try writer.addSegment(segment);
    }

    var diagnostics: scorer_mod.SearchDiagnostics = .{};
    const results = try writer.snapshot().searchWithConfigDiagnostics(
        alloc,
        "body",
        &.{"rare"},
        1,
        .{},
        &diagnostics,
    );
    defer alloc.free(results.hits);

    try std.testing.expectEqual(@as(usize, 1), results.hits.len);
    try std.testing.expectEqual(@as(u32, 0), results.hits[0].doc_id);
    try std.testing.expectEqual(@as(u64, 17), diagnostics.segments_considered);
    try std.testing.expect(diagnostics.segments_pruned > 0);
}

test "retained snapshot remains readable after segment replacement" {
    const alloc = std.testing.allocator;

    const seg1 = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "old-a", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg1);

    const seg2 = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "old-b", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg2);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg1);
    try writer.addSegment(seg2);

    const retained = writer.acquireSnapshot();
    defer retained.release();

    const merged = try segment_mod.mergeSegments(alloc, &.{ seg1, seg2 });
    defer alloc.free(merged);
    try writer.replaceSegments(&.{ 1, 2 }, 3, merged);

    const old_results = try retained.search(alloc, "body", &.{"alpha"}, 10);
    defer alloc.free(old_results.hits);
    try std.testing.expectEqual(@as(usize, 2), old_results.hits.len);

    const current_results = try writer.snapshot().search(alloc, "body", &.{"alpha"}, 10);
    defer alloc.free(current_results.hits);
    try std.testing.expectEqual(@as(usize, 2), current_results.hits.len);
    try std.testing.expectEqual(@as(usize, 1), writer.snapshot().segments.len);
}

// A replacement built without the writer lock against a pinned snapshot
// publishes only while the writer still serves that snapshot.
test "replacement prepared against a pinned snapshot publishes only if current" {
    const alloc = std.testing.allocator;
    const seg1 = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "a", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg1);
    const seg2 = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "b", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg2);
    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg1);

    {
        const base = writer.acquireSnapshot();
        defer base.release();
        var replacements = [_]ReplacementSegmentData{.{ .id = 10, .data = SegmentData.fromOwnedHeap(try alloc.dupe(u8, seg2)) }};
        defer replacements[0].data.deinit(alloc);
        var prepared = try writer.prepareSegmentsAgainst(base, alloc, &.{1}, &replacements, &.{});
        defer prepared.abort();
        // The writer moves on before the replacement publishes.
        try writer.addSegment(seg2);
        try std.testing.expect(!prepared.publishIfCurrent());
        try std.testing.expectEqual(@as(usize, 2), writer.snapshot().segments.len);
    }

    const base = writer.acquireSnapshot();
    defer base.release();
    const epoch = base.epoch;
    var replacements = [_]ReplacementSegmentData{.{ .id = 10, .data = SegmentData.fromOwnedHeap(try alloc.dupe(u8, seg2)) }};
    var published = false;
    defer if (!published) replacements[0].data.deinit(alloc);
    var prepared = try writer.prepareSegmentsAgainst(base, alloc, &.{1}, &replacements, &.{});
    defer prepared.abort();
    published = prepared.publishIfCurrent();
    try std.testing.expect(published);
    const current = writer.snapshot();
    try std.testing.expect(current.epoch > epoch);
    try std.testing.expectEqual(@as(usize, 2), current.segments.len);
    try std.testing.expectEqual(@as(u64, 10), current.segments[1].id);
    try std.testing.expect(writer.next_segment_id > 10);
    const results = try current.search(alloc, "body", &.{"alpha"}, 10);
    defer alloc.free(results.hits);
    try std.testing.expectEqual(@as(usize, 2), results.hits.len);
}

// A replacement publishes kept segments' new tombstones with its new
// segments, in one snapshot: an older snapshot keeps its own tombstones, and
// no reader of the new one sees the new copy without the old copy's death.
test "replacement publishes kept tombstones with its segments" {
    const alloc = std.testing.allocator;
    const seg1 = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "a", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
        .{ .id = "b", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg1);
    const seg2 = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "a", .terms = &.{.{ .term = "beta", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg2);
    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg1);

    const before = writer.acquireSnapshot();
    defer before.release();
    var dead = roaring.RoaringBitmap.init(alloc);
    try dead.add(0);
    var kept = [_]KeptDeletion{.{ .id = before.segments[0].id, .bitmap = dead }};
    defer for (&kept) |*item| item.deinit();
    var replacements = [_]ReplacementSegmentData{.{ .id = 10, .data = SegmentData.fromOwnedHeap(try alloc.dupe(u8, seg2)) }};
    var published = false;
    defer if (!published) replacements[0].data.deinit(alloc);
    var prepared = try writer.prepareSegmentsAgainst(before, alloc, &.{}, &replacements, &kept);
    defer prepared.abort();
    try std.testing.expectEqual(@as(u32, 2), before.liveDocCount());
    published = prepared.publishIfCurrent();
    try std.testing.expect(published);

    // The overwrite: the old copy is dead exactly where the new one is live.
    try std.testing.expectEqual(@as(u32, 2), before.liveDocCount());
    const after = writer.acquireSnapshot();
    defer after.release();
    try std.testing.expectEqual(@as(usize, 2), after.segments.len);
    try std.testing.expectEqual(@as(u32, 2), after.liveDocCount());
    const alpha = try after.search(alloc, "body", &.{"alpha"}, 10);
    defer alloc.free(alpha.hits);
    try std.testing.expectEqual(@as(usize, 1), alpha.hits.len);
    const old_alpha = try before.search(alloc, "body", &.{"alpha"}, 10);
    defer alloc.free(old_alpha.hits);
    try std.testing.expectEqual(@as(usize, 2), old_alpha.hits.len);
}

// Each refresh forks a segment's tombstones over its one physical owner, never
// over the previous fork, so released generations go; and retiring a forked
// segment runs its cleanup once, when its physical data is last released.
test "forked segment tombstones share one physical owner and retire once" {
    const alloc = std.testing.allocator;
    RetiredIds.count = 0;
    const seg1 = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "a", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
        .{ .id = "b", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
        .{ .id = "c", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg1);
    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    var token: u8 = 0;
    writer.setRetiredSegmentCleanup(.{ .ptr = &token, .delete = RetiredIds.delete });
    try writer.addSegment(seg1);
    const physical = writer.snapshot().segments[0].shared;
    const id = writer.snapshot().segments[0].id;

    for (0..3) |round| {
        const base = writer.acquireSnapshot();
        defer base.release();
        var dead = roaring.RoaringBitmap.init(alloc);
        try dead.add(@intCast(round));
        var kept = [_]KeptDeletion{.{ .id = id, .bitmap = dead }};
        defer for (&kept) |*item| item.deinit();
        var prepared = try writer.prepareSegmentsAgainst(base, alloc, &.{}, &.{}, &kept);
        defer prepared.abort();
        try std.testing.expect(prepared.publishIfCurrent());
        const forked = &writer.snapshot().segments[0];
        try std.testing.expect(forked.shared != physical);
        try std.testing.expectEqual(physical, forked.physicalShared());
        try std.testing.expectEqual(physical, forked.shared.physical_parent.?.shared);
        try std.testing.expectEqual(@as(u32, 2), writer.snapshot().liveDocCount());
    }
    // Retire the forked segment; its file goes once, with its data.
    try writer.removeSegments(&.{id});
    try std.testing.expectEqual(@as(usize, 1), RetiredIds.count);
    try std.testing.expectEqual(id, RetiredIds.ids[0]);
}

const RetiredIds = struct {
    var ids: [8]u64 = undefined;
    var count: usize = 0;

    fn delete(_: *anyopaque, id: u64) void {
        ids[count] = id;
        count += 1;
    }
};

fn expectAlphaHits(snap: *const IndexSnapshot, expected: usize) !void {
    const results = try snap.search(std.testing.allocator, "body", &.{"alpha"}, 10);
    defer std.testing.allocator.free(results.hits);
    try std.testing.expectEqual(expected, results.hits.len);
}

// A composition renames the segments it shares, and the physical cell's last
// release may come from any of them: cleanup names the file by the id the
// retiring writer gave it.
test "retired cleanup names the retiring writer's segment after a renamed composition" {
    const alloc = std.testing.allocator;
    RetiredIds.count = 0;
    const seg1 = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "a", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
        .{ .id = "b", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg1);
    var source = try IndexWriter.init(alloc);
    var source_open = true;
    defer if (source_open) source.deinit();
    var token: u8 = 0;
    source.setRetiredSegmentCleanup(.{ .ptr = &token, .delete = RetiredIds.delete });
    try source.addSegment(seg1);
    const id = source.snapshot().segments[0].id;

    var composed = try IndexWriter.init(alloc);
    var composed_open = true;
    defer if (composed_open) composed.deinit();
    {
        const snap = source.acquireSnapshot();
        defer snap.release();
        try composed.shareImmutableSegments(&.{.{ .snapshot = snap, .ordinal = 0, .target_id = id + 100 }});
    }
    // Forking the renamed copy makes its entry the physical owner.
    {
        const base = composed.acquireSnapshot();
        defer base.release();
        var kept = [_]KeptDeletion{.{ .id = id + 100, .bitmap = roaring.RoaringBitmap.init(alloc) }};
        defer for (&kept) |*item| item.deinit();
        var prepared = try composed.prepareSegmentsAgainst(base, alloc, &.{}, &.{}, &kept);
        defer prepared.abort();
        try std.testing.expect(prepared.publishIfCurrent());
    }
    try std.testing.expectEqual(id + 100, composed.snapshot().segments[0].shared.physical_parent.?.id);

    try source.removeSegments(&.{id});
    source.deinit();
    source_open = false;
    try std.testing.expectEqual(@as(usize, 0), RetiredIds.count);
    try expectAlphaHits(composed.snapshot(), 2);
    composed.deinit();
    composed_open = false;
    try std.testing.expectEqual(@as(usize, 1), RetiredIds.count);
    try std.testing.expectEqual(id, RetiredIds.ids[0]);
}

// A source segment forked with no tombstones qualifies for a masked
// composition. The composition's fork pins the physical segment itself and
// releases the cell it replaced, whichever side is released first.
test "masked composition over an empty-tombstone fork pins the physical segment in either release order" {
    try maskedCompositionOverForkScenario(true);
    try maskedCompositionOverForkScenario(false);
}

fn maskedCompositionOverForkScenario(composition_first: bool) !void {
    const alloc = std.testing.allocator;
    RetiredIds.count = 0;
    const seg1 = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "a", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
        .{ .id = "b", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
        .{ .id = "c", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg1);
    var source = try IndexWriter.init(alloc);
    var source_open = true;
    defer if (source_open) source.deinit();
    var token: u8 = 0;
    source.setRetiredSegmentCleanup(.{ .ptr = &token, .delete = RetiredIds.delete });
    try source.addSegment(seg1);
    const id = source.snapshot().segments[0].id;
    {
        const base = source.acquireSnapshot();
        defer base.release();
        var kept = [_]KeptDeletion{.{ .id = id, .bitmap = roaring.RoaringBitmap.init(alloc) }};
        defer for (&kept) |*item| item.deinit();
        var prepared = try source.prepareSegmentsAgainst(base, alloc, &.{}, &.{}, &kept);
        defer prepared.abort();
        try std.testing.expect(prepared.publishIfCurrent());
    }
    const fork = &source.snapshot().segments[0];
    try std.testing.expect(fork.shared.physical_parent != null);
    try std.testing.expectEqual(@as(u32, 0), fork.shared.deleted_count.load(.acquire));

    var composed = try IndexWriter.init(alloc);
    var composed_open = true;
    defer if (composed_open) composed.deinit();
    {
        const snap = source.acquireSnapshot();
        defer snap.release();
        var mask = roaring.RoaringBitmap.init(alloc);
        defer mask.deinit();
        try mask.add(1);
        try composed.shareMaskedImmutableSegments(&.{.{ .snapshot = snap, .ordinal = 0, .target_id = id + 100 }}, &.{mask});
    }
    const masked = &composed.snapshot().segments[0];
    try std.testing.expectEqual(fork.physicalShared(), masked.physicalShared());
    try std.testing.expect(masked.shared != fork.shared);
    try expectAlphaHits(composed.snapshot(), 2);
    try expectAlphaHits(source.snapshot(), 3);

    if (composition_first) {
        composed.deinit();
        composed_open = false;
        try expectAlphaHits(source.snapshot(), 3);
        try std.testing.expectEqual(@as(usize, 0), RetiredIds.count);
        try source.removeSegments(&.{id});
    } else {
        try source.removeSegments(&.{id});
        source.deinit();
        source_open = false;
        try std.testing.expectEqual(@as(usize, 0), RetiredIds.count);
        try expectAlphaHits(composed.snapshot(), 2);
        composed.deinit();
        composed_open = false;
    }
    try std.testing.expectEqual(@as(usize, 1), RetiredIds.count);
    try std.testing.expectEqual(id, RetiredIds.ids[0]);
}

test "empty index search" {
    const alloc = std.testing.allocator;

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();

    const snap = writer.snapshot();
    const results = try snap.search(alloc, "body", &.{"hello"}, 10);
    defer alloc.free(results.hits);
    try std.testing.expectEqual(@as(usize, 0), results.hits.len);
}

const TestSegmentDoc = struct {
    id: []const u8,
    terms: []const inverted.InvertedIndexBuilder.TermHit,
};

fn buildTestSegmentWithIds(alloc: Allocator, docs: []const TestSegmentDoc) ![]u8 {
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();

    for (docs, 0..) |doc, i| {
        try inv_builder.addDocument(@intCast(i), doc.terms);
    }
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("body");
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);

    for (docs) |doc| {
        try seg_writer.addStoredDoc(doc.id, "{}");
    }

    return seg_writer.build();
}

test "managed replay keeps replacement tombstones private through the last segment" {
    const a = std.testing.allocator;
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    const first = try buildTestSegmentWithIds(a, &.{.{ .id = "a", .terms = &.{.{ .term = "old", .freq = 1, .norm = 10 }} }});
    defer a.free(first);
    const second = try buildTestSegmentWithIds(a, &.{.{ .id = "b", .terms = &.{.{ .term = "old", .freq = 1, .norm = 10 }} }});
    defer a.free(second);
    try writer.addSegment(first);
    try writer.addSegment(second);
    const before = writer.acquireQuerySnapshot();
    defer before.release();
    writer.beginReplayPublication();
    const deleted = try writer.deleteAllByIdsTracked(a, &.{ "a", "b" });
    defer IndexWriter.freeDeleteInfos(a, deleted);
    try std.testing.expectEqual(0, writer.snapshot().liveDocCount());
    try std.testing.expectEqual(2, before.liveDocCount());
    try writer.addSegment(first);
    writer.beginReplayPublication(); // retry must not expose the prefix
    const during = writer.acquireQuerySnapshot();
    defer during.release();
    try std.testing.expectEqual(before, during);
    try writer.addSegment(second);
    writer.finishReplayPublication();
    const after = writer.acquireQuerySnapshot();
    defer after.release();
    try std.testing.expect(after != before);
    try std.testing.expectEqual(2, after.liveDocCount());
    try std.testing.expectEqual(2, during.liveDocCount());
}

test "deleteById removes document from search results" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "doc-a", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .id = "doc-b", .terms = &.{.{ .term = "hello", .freq = 2, .norm = 10 }} },
        .{ .id = "doc-c", .terms = &.{.{ .term = "world", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    // Before delete: 3 docs, 2 match "hello"
    try std.testing.expectEqual(@as(u32, 3), writer.snapshot().liveDocCount());
    {
        const results = try writer.snapshot().search(alloc, "body", &.{"hello"}, 10);
        defer alloc.free(results.hits);
        try std.testing.expectEqual(@as(usize, 2), results.hits.len);
    }

    // Delete doc-a
    const deleted = try writer.deleteById("doc-a");
    try std.testing.expect(deleted);
    try std.testing.expectEqual(@as(u32, 2), writer.snapshot().liveDocCount());

    // After delete: only doc-b should match "hello"
    {
        const results = try writer.snapshot().search(alloc, "body", &.{"hello"}, 10);
        defer alloc.free(results.hits);
        try std.testing.expectEqual(@as(usize, 1), results.hits.len);
    }

    // Delete non-existent doc
    const not_found = try writer.deleteById("doc-xyz");
    try std.testing.expect(!not_found);

    // Double delete returns false
    const double_del = try writer.deleteById("doc-a");
    try std.testing.expect(!double_del);
}

test "segment term statistics stay immutable while tombstones mask hits" {
    const alloc = std.testing.allocator;

    const seg_bytes = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "doc-a", .terms = &.{.{ .term = "other", .freq = 1, .norm = 10 }} },
        .{ .id = "doc-b", .terms = &.{.{ .term = "common", .freq = 1, .norm = 10 }} },
        .{ .id = "doc-c", .terms = &.{.{ .term = "common", .freq = 1, .norm = 10 }} },
        .{ .id = "doc-d", .terms = &.{.{ .term = "common", .freq = 1, .norm = 10 }} },
        .{ .id = "doc-e", .terms = &.{.{ .term = "common", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    try std.testing.expectEqual(@as(u32, 4), try snap.termDocFreq(alloc, "body", "common"));
    try std.testing.expectEqual(@as(u64, 1), snap.term_doc_freq_cache_misses);

    // A phantom delete leaves the immutable segment statistic cached.
    try std.testing.expect(!try writer.deleteById("doc-missing"));
    try std.testing.expectEqual(@as(u32, 4), try snap.termDocFreq(alloc, "body", "common"));
    try std.testing.expectEqual(@as(u64, 1), snap.term_doc_freq_cache_hits);

    // Real tombstones also leave collection statistics unchanged until merge.
    const tracked = try writer.deleteAllByIdsTracked(alloc, &.{ "doc-a", "doc-d" });
    defer IndexWriter.freeDeleteInfos(alloc, tracked);
    try std.testing.expectEqual(@as(usize, 1), tracked.len);
    try std.testing.expectEqual(@as(u32, 4), try snap.termDocFreq(alloc, "body", "common"));

    writer.rollbackDeleteInfos(tracked);
    try std.testing.expectEqual(@as(u32, 4), try snap.termDocFreq(alloc, "body", "common"));

    // The live-doc mask, not scoring-stat mutation, removes committed hits.
    try std.testing.expect(try writer.deleteById("doc-d"));
    try std.testing.expectEqual(@as(u32, 4), try snap.termDocFreq(alloc, "body", "common"));
    const results = try snap.search(alloc, "body", &.{"common"}, 10);
    defer alloc.free(results.hits);
    try std.testing.expectEqual(@as(usize, 3), results.hits.len);
}

test "retained snapshots share tombstones and immutable BM25 statistics" {
    const alloc = std.testing.allocator;

    const first_segment = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "doc-a", .terms = &.{.{ .term = "common", .freq = 10, .norm = 10 }} },
        .{ .id = "doc-b", .terms = &.{.{ .term = "common", .freq = 20, .norm = 20 }} },
    });
    defer alloc.free(first_segment);
    const second_segment = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "doc-c", .terms = &.{.{ .term = "other", .freq = 30, .norm = 30 }} },
    });
    defer alloc.free(second_segment);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(first_segment);

    const retained = writer.acquireSnapshot();
    defer retained.release();
    try std.testing.expectEqual(@as(u32, 2), try retained.termDocFreq(alloc, "body", "common"));
    try std.testing.expectEqual(@as(u32, 2), retained.liveDocCount());
    try std.testing.expectEqual(@as(u32, 2), retained.scoringDocCount());
    try std.testing.expectApproxEqAbs(@as(f32, 15), retained.textAvgDocLen("body"), 0.00001);

    // Publishing a newer snapshot leaves `retained` alive with its own term
    // cache, while the carried segment deletion state remains shared.
    try writer.addSegment(second_segment);
    try std.testing.expect(try writer.deleteById("doc-a"));

    try std.testing.expectEqual(@as(u32, 2), try retained.termDocFreq(alloc, "body", "common"));
    try std.testing.expectEqual(@as(u32, 1), retained.liveDocCount());
    try std.testing.expectEqual(@as(u32, 2), retained.scoringDocCount());
    try std.testing.expectApproxEqAbs(@as(f32, 15), retained.textAvgDocLen("body"), 0.00001);
    const results = try retained.search(alloc, "body", &.{"common"}, 10);
    defer alloc.free(results.hits);
    try std.testing.expectEqual(@as(usize, 1), results.hits.len);
    try std.testing.expectEqual(@as(u32, 1), results.hits[0].doc_id);
}

test "concurrent searches safely observe in-place deletion publication" {
    if (builtin.single_threaded) return error.SkipZigTest;

    const alloc = std.testing.allocator;
    const doc_count = 256;
    const docs = try alloc.alloc(TestSegmentDoc, doc_count);
    defer alloc.free(docs);
    for (docs, 0..) |*doc, i| {
        doc.* = .{
            .id = try std.fmt.allocPrint(alloc, "doc:{d:0>4}", .{i}),
            .terms = &.{.{ .term = "common", .freq = 1, .norm = 10 }},
        };
    }
    defer for (docs) |doc| alloc.free(@constCast(doc.id));

    const segment = try buildTestSegmentWithIds(alloc, docs);
    defer alloc.free(segment);
    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(segment);

    const Reader = struct {
        snapshot: *const IndexSnapshot,
        start: *std.atomic.Value(bool),
        failed: *std.atomic.Value(bool),
        initial_live_count: u32,

        fn run(self: *@This()) void {
            while (!self.start.load(.acquire)) spinOrYield();
            var previous_live_count = self.initial_live_count;
            for (0..256) |_| {
                const live_count = self.snapshot.liveDocCount();
                if (live_count > previous_live_count) {
                    self.failed.store(true, .release);
                    return;
                }
                previous_live_count = live_count;
                const results = self.snapshot.search(std.heap.smp_allocator, "body", &.{"common"}, 10) catch {
                    self.failed.store(true, .release);
                    return;
                };
                std.heap.smp_allocator.free(results.hits);
            }
        }
    };

    var start = std.atomic.Value(bool).init(false);
    var failed = std.atomic.Value(bool).init(false);
    var reader_a = Reader{ .snapshot = writer.snapshot(), .start = &start, .failed = &failed, .initial_live_count = doc_count };
    var reader_b = Reader{ .snapshot = writer.snapshot(), .start = &start, .failed = &failed, .initial_live_count = doc_count };
    var thread_a = try std.testing.io.concurrent(Reader.run, .{&reader_a});
    defer {
        start.store(true, .release);
        thread_a.await(std.testing.io);
    }
    var thread_b = try std.testing.io.concurrent(Reader.run, .{&reader_b});
    defer {
        start.store(true, .release);
        thread_b.await(std.testing.io);
    }
    start.store(true, .release);
    for (docs[0..64]) |doc| try std.testing.expect(try writer.deleteById(doc.id));
    thread_a.await(std.testing.io);
    thread_b.await(std.testing.io);

    try std.testing.expect(!failed.load(.acquire));
    const results = try writer.snapshot().search(alloc, "body", &.{"common"}, doc_count);
    defer alloc.free(results.hits);
    try std.testing.expectEqual(@as(usize, doc_count - 64), results.hits.len);
}

test "deleteById across multiple segments" {
    const alloc = std.testing.allocator;

    const seg1 = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "s1-a", .terms = &.{.{ .term = "x", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg1);

    const seg2 = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "s2-a", .terms = &.{.{ .term = "x", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg2);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg1);
    try writer.addSegment(seg2);

    try std.testing.expectEqual(@as(u32, 2), writer.snapshot().liveDocCount());

    // Delete from second segment
    const del = try writer.deleteById("s2-a");
    try std.testing.expect(del);
    try std.testing.expectEqual(@as(u32, 1), writer.snapshot().liveDocCount());

    // Only s1-a should remain
    {
        const results = try writer.snapshot().search(alloc, "body", &.{"x"}, 10);
        defer alloc.free(results.hits);
        try std.testing.expectEqual(@as(usize, 1), results.hits.len);
    }
}

test "count candidate scan resolves global IDs in bounded probes across snapshot changes" {
    const a = std.testing.allocator;
    var empty_writer = segment_mod.SegmentWriter.init(a);
    defer empty_writer.deinit();
    const empty = try empty_writer.build();
    defer a.free(empty);
    const one = try buildTestSegmentWithIds(a, &.{
        .{ .id = "one", .terms = &.{.{ .term = "word", .freq = 1, .norm = 10 }} },
    });
    defer a.free(one);
    const two = try buildTestSegmentWithIds(a, &.{
        .{ .id = "two", .terms = &.{.{ .term = "word", .freq = 1, .norm = 10 }} },
        .{ .id = "three", .terms = &.{.{ .term = "word", .freq = 1, .norm = 10 }} },
    });
    defer a.free(two);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    var order: [33]u64 = undefined;
    for (0..order.len) |i| {
        const id: u64 = @intCast(i + 1);
        order[order.len - 1 - i] = id;
        try writer.addSegmentWithId(id, if (i % 8 == 0) empty else if (i % 3 == 0) one else two);
    }
    const baseline = writer.acquireSnapshot();
    defer baseline.release();
    try writer.orderImmutableSegments(&order);
    const reordered = writer.acquireSnapshot();
    defer reordered.release();
    try writer.removeSegments(&.{ 1, 4, 5 });

    var composed = try IndexWriter.init(a);
    defer composed.deinit();
    try composed.shareImmutableSegments(&.{.{ .snapshot = reordered, .ordinal = 1, .target_id = 100 }});
    try composed.shareImmutableSegments(&.{
        .{ .snapshot = baseline, .ordinal = 0, .target_id = 101 },
        .{ .snapshot = baseline, .ordinal = 3, .target_id = 102 },
    });

    for ([_]*IndexSnapshot{ baseline, reordered, writer.snapshot(), composed.snapshot() }) |snap| {
        var probes: usize = 0;
        IndexSnapshot.test_segment_probes = &probes;
        defer IndexSnapshot.test_segment_probes = null;
        var global: u32 = 0;
        for (snap.segments, 0..) |*seg, i| {
            for (0..seg.reader.doc_count) |local| {
                const doc = snap.resolveDocId(global) orelse return error.TestUnexpectedResult;
                try std.testing.expectEqual(i, doc.seg_idx);
                try std.testing.expectEqual(local, doc.local_id);
                global += 1;
            }
        }
        try std.testing.expect(snap.resolveDocId(global) == null);
        try std.testing.expectEqual(global, snap.scoringDocCount());
        // At most six probes per lookup, including the first missing ID.
        try std.testing.expect(probes <= 6 * (global + 1));
    }
}

test "deleteById removes every live duplicate across historical segments" {
    const alloc = std.testing.allocator;

    const old_seg = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "doc:a", .terms = &.{.{ .term = "old", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(old_seg);
    const current_seg = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "doc:a", .terms = &.{.{ .term = "current", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(current_seg);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(old_seg);
    try std.testing.expect(try writer.deleteById("doc:a"));
    try writer.addSegment(current_seg);

    try std.testing.expect(try writer.deleteById("doc:a"));
    try std.testing.expectEqual(@as(u32, 0), writer.snapshot().liveDocCount());
    try std.testing.expect(!try writer.deleteById("doc:a"));

    const old_results = try writer.snapshot().search(alloc, "body", &.{"old"}, 10);
    defer alloc.free(old_results.hits);
    try std.testing.expectEqual(@as(usize, 0), old_results.hits.len);
    const current_results = try writer.snapshot().search(alloc, "body", &.{"current"}, 10);
    defer alloc.free(current_results.hits);
    try std.testing.expectEqual(@as(usize, 0), current_results.hits.len);
}

test "tracked multi-segment deletion can roll back before persistence" {
    const alloc = std.testing.allocator;
    const old_seg = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "doc:a", .terms = &.{.{ .term = "old", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(old_seg);
    const current_seg = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "doc:a", .terms = &.{.{ .term = "current", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(current_seg);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(old_seg);
    try writer.addSegment(current_seg);

    const delete_infos = try writer.deleteAllByIdTracked(alloc, "doc:a");
    defer IndexWriter.freeDeleteInfos(alloc, delete_infos);
    try std.testing.expectEqual(@as(usize, 2), delete_infos.len);
    try std.testing.expectEqual(@as(u32, 0), writer.snapshot().liveDocCount());

    writer.rollbackDeleteInfos(delete_infos);
    try std.testing.expectEqual(@as(u32, 2), writer.snapshot().liveDocCount());
    const old_results = try writer.snapshot().search(alloc, "body", &.{"old"}, 10);
    defer alloc.free(old_results.hits);
    try std.testing.expectEqual(@as(usize, 1), old_results.hits.len);
    const current_results = try writer.snapshot().search(alloc, "body", &.{"current"}, 10);
    defer alloc.free(current_results.hits);
    try std.testing.expectEqual(@as(usize, 1), current_results.hits.len);
}

test "tracked batch deletion removes many IDs with one result per affected segment" {
    const alloc = std.testing.allocator;
    const first = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "doc:a", .terms = &.{.{ .term = "x", .freq = 1, .norm = 10 }} },
        .{ .id = "doc:b", .terms = &.{.{ .term = "x", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(first);
    const second = try buildTestSegmentWithIds(alloc, &.{
        .{ .id = "doc:b", .terms = &.{.{ .term = "x", .freq = 1, .norm = 10 }} },
        .{ .id = "doc:c", .terms = &.{.{ .term = "x", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(second);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(first);
    try writer.addSegment(second);

    const delete_infos = try writer.deleteAllByIdsTracked(alloc, &.{ "doc:b", "missing", "doc:a", "doc:b" });
    defer IndexWriter.freeDeleteInfos(alloc, delete_infos);
    try std.testing.expectEqual(@as(usize, 2), delete_infos.len);
    try std.testing.expectEqual(@as(u32, 1), writer.snapshot().liveDocCount());

    const results = try writer.snapshot().search(alloc, "body", &.{"x"}, 10);
    defer alloc.free(results.hits);
    try std.testing.expectEqual(@as(usize, 1), results.hits.len);
    const remaining = (try writer.snapshot().storedDoc(results.hits[0].doc_id)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("doc:c", remaining.id);
}

test "index writer removeSegments frees staged segment list when retired allocation fails" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    const alloc = failing.allocator();

    const seg1 = try buildTestSegment(alloc, &.{
        .{ .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg1);
    const seg2 = try buildTestSegment(alloc, &.{
        .{ .terms = &.{.{ .term = "beta", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg2);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg1);
    try writer.addSegment(seg2);

    failing.fail_index = failing.alloc_index + 1;
    try std.testing.expectError(error.OutOfMemory, writer.removeSegments(&.{1}));
    failing.fail_index = std.math.maxInt(usize);

    try std.testing.expectEqual(@as(usize, 2), writer.snapshot().segments.len);
}

test "index writer removeSegments frees staged segment lists when rebuild allocation fails" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    const alloc = failing.allocator();

    const seg1 = try buildTestSegment(alloc, &.{
        .{ .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg1);
    const seg2 = try buildTestSegment(alloc, &.{
        .{ .terms = &.{.{ .term = "beta", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg2);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg1);
    try writer.addSegment(seg2);

    failing.fail_index = failing.alloc_index + 2;
    try std.testing.expectError(error.OutOfMemory, writer.removeSegments(&.{1}));
    failing.fail_index = std.math.maxInt(usize);

    try std.testing.expectEqual(@as(usize, 2), writer.snapshot().segments.len);
}

test "published text query pins charged visibility once per mask until its final release" {
    const a = std.testing.allocator;
    const slice = resource_manager_mod.Slice.full_text_statement_visibility;
    const bytes = try buildTestSegmentWithIds(a, &.{
        .{ .id = "a", .terms = &.{.{ .term = "a", .freq = 1, .norm = 1 }} },
        .{ .id = "b", .terms = &.{.{ .term = "b", .freq = 1, .norm = 1 }} },
    });
    defer a.free(bytes);
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(a);
    const inventory = @sizeOf(IndexSnapshot) + @sizeOf(SegmentEntry);
    {
        var writer = try IndexWriter.init(a);
        defer writer.deinit();
        try writer.addSegment(bytes);
        try std.testing.expect(try writer.deleteById("a"));
        // Exercise a manager attaching after an earlier uncharged capture.
        (try writer.acquireStatementSnapshot()).release();
        writer.attachResourceManager(&manager);
        const size = writer.snapshot().segments[0].shared.visibilityBytes();
        try std.testing.expect(size > @sizeOf(SegmentShared));
        {
            const held = try writer.acquireStatementSnapshot();
            defer held.release();
            try std.testing.expectEqual(size + inventory, manager.sliceStats(slice).used_bytes);
            {
                const sibling = try writer.acquireStatementSnapshot();
                defer sibling.release();
                try std.testing.expectEqual(size + 2 * inventory, manager.sliceStats(slice).used_bytes);
                try std.testing.expectEqual(size + 2 * inventory, manager.snapshot().memory.used_bytes);
            }
            try std.testing.expect(try writer.deleteById("b"));
            const newer = try writer.acquireStatementSnapshot();
            defer newer.release();
            const changed = writer.snapshot().segments[0].shared.visibilityBytes();
            try std.testing.expectEqual(size + changed + 2 * inventory, manager.sliceStats(slice).used_bytes);
        }
        try std.testing.expectEqual(writer.snapshot().segments[0].shared.visibilityBytes(), manager.sliceStats(slice).used_bytes);
    }
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(slice).used_bytes);
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);

    var budgets = resource_manager_mod.Options.defaultBudgets();
    budgets[@backingInt(slice)] = .{ .hard_limit_bytes = inventory };
    var bounded = resource_manager_mod.ResourceManager.init(.{ .budgets = budgets });
    defer bounded.deinit(a);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    writer.attachResourceManager(&bounded);
    try std.testing.expectError(error.ResourceBudgetExceeded, writer.acquireStatementSnapshot());
    try std.testing.expectEqual(@as(u64, 0), bounded.sliceStats(slice).used_bytes);
    try std.testing.expectEqual(@as(u64, 0), bounded.snapshot().memory.used_bytes);
}

test "published text query pins observe aggregate and individual retention pressure" {
    const a = std.testing.allocator;
    inline for (.{ .full_text_segment_residency, .full_text_statement_visibility, .lite_docstore_snapshot_cache, .lsm_wal_retention, .lsm_compaction_work }) |slice| {
        var budgets = resource_manager_mod.Options.defaultBudgets();
        budgets[@backingInt(@as(resource_manager_mod.Slice, slice))] = .{ .hard_limit_bytes = 10 };
        var manager = resource_manager_mod.ResourceManager.init(.{ .budgets = budgets });
        defer manager.deinit(a);
        var observed: u64 = 0;
        manager.observeUsage(slice, &observed, 11);
        try std.testing.expect(manager.statementRetentionPressureIsHard());
        manager.observeUsage(slice, &observed, 0);
        try std.testing.expect(!manager.statementRetentionPressureIsHard());
    }
    var manager = resource_manager_mod.ResourceManager.init(.{ .memory_budget = .{ .hard_limit_bytes = 10 } });
    defer manager.deinit(a);
    var observed: u64 = 0;
    manager.observeUsage(.full_text_build_working_set, &observed, 11);
    defer manager.observeUsage(.full_text_build_working_set, &observed, 0);
    try std.testing.expect(manager.statementRetentionPressureIsHard());
}

test "published text query pins physical mapping across composed statement retirement" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegment(a, &.{.{ .terms = &.{.{ .term = "shared", .freq = 1, .norm = 8 }} }});
    defer a.free(bytes);
    var manager = resource_manager_mod.ResourceManager.init(.{});
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, try mapTestSegment(bytes));
    writer.attachResourceManager(&manager);
    {
        var composed = try IndexWriter.init(a);
        defer composed.deinit();
        {
            const view = try writer.acquireStatementSnapshot();
            defer view.release();
            const segment = &view.segments[0];
            segment.beginAccess();
            defer segment.endAccess();
            const base = writer.snapshot().segments[0].shared;
            try std.testing.expectEqual(@as(u32, 1), base.active_mapped_readers.load(.acquire));
            try composed.shareImmutableSegments(&.{.{ .snapshot = view, .ordinal = 0, .target_id = 42 }});
            composed.attachResourceManager(&manager);
            try std.testing.expectEqual(@as(u64, bytes.len), manager.sliceStats(.full_text_segment_residency).used_bytes);
        }
        try writer.replaceSegments(&.{1}, 2, bytes);
        try std.testing.expectEqual(@as(u64, bytes.len), manager.sliceStats(.full_text_segment_residency).used_bytes);
        const result = try composed.snapshot().search(a, "body", &.{"shared"}, 10);
        defer a.free(result.hits);
        try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    }
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.full_text_segment_residency).used_bytes);
}

test "published text query pins immutable deletion revisions across replacement and interrupted capture" {
    const a = std.testing.allocator;
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    const first = try buildTestSegmentWithIds(a, &.{
        .{ .id = "a", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .id = "b", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
    });
    defer a.free(first);
    const second = try buildTestSegmentWithIds(a, &.{
        .{ .id = "c", .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
    });
    defer a.free(second);
    try writer.addSegment(first);
    try writer.addSegment(second);
    try std.testing.expect(try writer.deleteById("a"));

    const held = try writer.acquireStatementSnapshot();
    defer held.release();
    const entries = writer.snapshot().segments;
    const mask = held.segments[0].shared;
    try std.testing.expect(mask.deletionRevision() != 0);
    try std.testing.expectEqual(entries[0].shared.deletionRevision(), mask.deletionRevision());
    {
        const sibling = try writer.acquireStatementSnapshot();
        defer sibling.release();
        try std.testing.expect(sibling.segments[0].shared == mask);
    }
    var cancelled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, writer.acquireStatementSnapshotControlled(.{ .cancellation = CancellationToken.fromAtomic(&cancelled) }));
    {
        // Stop on the second mask after retaining the first one.
        entries[1].shared.lockDeletionExclusive();
        defer entries[1].shared.unlockDeletionExclusive();
        const refs = @atomicLoad(u32, &mask.ref_count, .acquire);
        try std.testing.expectError(error.Timeout, writer.acquireStatementSnapshotControlled(.{
            .deadline_ns = platform_time.monotonicNs() +| 10 * std.time.ns_per_ms,
        }));
        try std.testing.expectEqual(refs, @atomicLoad(u32, &mask.ref_count, .acquire));
    }
    try std.testing.expect(try writer.deleteById("b"));
    const current = try writer.acquireStatementSnapshot();
    defer current.release();
    try std.testing.expect(current.segments[0].shared != mask);
    try std.testing.expect(current.segments[0].shared.deletionRevision() > mask.deletionRevision());

    try writer.replaceSegments(&.{ entries[0].id, entries[1].id }, entries[1].id + 1, second);
    for ([_]*IndexSnapshot{ held, current, writer.snapshot() }, [_]usize{ 2, 1, 1 }) |snapshot, expected| {
        const result = try snapshot.search(a, "body", &.{"hello"}, 10);
        defer a.free(result.hits);
        try std.testing.expectEqual(expected, result.hits.len);
    }
}

test "held snapshot pins exactly the retired segments it references" {
    const alloc = std.testing.allocator;

    const Cleaned = struct {
        ids: std.ArrayListUnmanaged(u64) = .empty,
        fn record(ptr: *anyopaque, seg_id: u64) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.ids.append(std.testing.allocator, seg_id) catch unreachable;
        }
    };
    var cleaned = Cleaned{};
    defer cleaned.ids.deinit(alloc);

    const seg1 = try buildTestSegment(alloc, &.{
        .{ .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg1);
    const seg2 = try buildTestSegment(alloc, &.{
        .{ .terms = &.{.{ .term = "beta", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg2);
    const merged = try buildTestSegment(alloc, &.{
        .{ .terms = &.{.{ .term = "gamma", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(merged);

    var writer = try IndexWriter.init(alloc);
    defer writer.deinit();
    writer.setRetiredSegmentCleanup(.{ .ptr = &cleaned, .delete = Cleaned.record });

    try writer.addSegment(seg1);

    // Hold the generation-1 snapshot across two later publishes — the
    // pattern of a status walk racing a merge storm.
    const held = writer.acquireSnapshot();

    try writer.addSegment(seg2); // generation 2
    const id1 = writer.snapshot().segments[0].id;
    const id2 = writer.snapshot().segments[1].id;
    // Generation 3: retires both segments. seg1 is still referenced by the
    // held gen-1 snapshot; seg2 is referenced only by gen 2, which dies at
    // the gen-3 publish.
    try writer.replaceSegments(&.{ id1, id2 }, id2 + 1, merged);

    // Per-segment refcounts pin exactly what the holder can see: seg2 (never
    // referenced by gen 1) is cleaned up the moment gen 2 dies, while seg1
    // stays alive for the holder. The old successor-chain design pinned BOTH
    // until the holder released.
    try std.testing.expectEqual(@as(usize, 1), cleaned.ids.items.len);
    try std.testing.expectEqual(id2, cleaned.ids.items[0]);

    // Walking the held snapshot must read live segment memory.
    var terms: u64 = 0;
    for (held.segments) |*seg| {
        const layout = seg.layoutStats(true);
        terms +|= layout.inverted_one_hit_terms +| layout.inverted_postings_terms;
    }
    try std.testing.expect(terms > 0);

    // Releasing the holder drops the last reference on seg1; only now does
    // its retired cleanup run.
    held.release();
    try std.testing.expectEqual(@as(usize, 2), cleaned.ids.items.len);
    try std.testing.expectEqual(id1, cleaned.ids.items[1]);
}

test "external lake immutable corpus forks share readers and update scoring totals" {
    const a = std.testing.allocator;
    const first = try buildTestSegmentWithIds(a, &.{.{ .id = "a", .terms = &.{.{ .term = "common", .freq = 10, .norm = 10 }} }});
    defer a.free(first);
    const second = try buildTestSegmentWithIds(a, &.{.{ .id = "b", .terms = &.{.{ .term = "common", .freq = 20, .norm = 20 }} }});
    defer a.free(second);
    var writer = try IndexWriter.init(a);
    var writer_open = true;
    defer if (writer_open) writer.deinit();
    try writer.addSegment(first);
    try writer.addSegment(second);
    var fork = try writer.forkImmutable();
    defer fork.deinit();
    const prior = writer.acquireSnapshot();
    defer prior.release();
    const replacement_bytes = try a.dupe(u8, second);
    var replacements = [_]ReplacementSegmentData{.{ .id = 3, .data = .fromOwnedHeap(replacement_bytes) }};
    fork.replaceSegmentsManyData(&.{1}, &replacements) catch |err| {
        a.free(replacement_bytes);
        return err;
    };
    writer.deinit();
    writer_open = false;
    try fork.orderImmutableSegments(&.{ 3, 2 });
    try std.testing.expectError(error.InvalidSegment, fork.orderImmutableSegments(&.{ 3, 3 }));
    const current = fork.acquireSnapshot();
    defer current.release();
    try std.testing.expect(current.segments[1].shared == prior.segments[1].shared);
    try std.testing.expectApproxEqAbs(@as(f32, 15), prior.textAvgDocLen("body"), 0.00001);
    try std.testing.expectApproxEqAbs(@as(f32, 20), current.textAvgDocLen("body"), 0.00001);
    try std.testing.expectEqual(@as(u32, 2), try current.termDocFreq(a, "body", "common"));
}

fn sharedImmutableCorpusScenario(a: Allocator) !void {
    const bytes = try buildTestSegmentWithIds(a, &.{.{ .id = "shared", .terms = &.{.{ .term = "common", .freq = 10, .norm = 10 }} }});
    defer a.free(bytes);
    var composed = try IndexWriter.init(a);
    defer composed.deinit();
    var left = try IndexWriter.init(a);
    defer left.deinit();
    var right = try IndexWriter.init(a);
    defer right.deinit();
    try left.addSegment(bytes);
    try right.addSegment(bytes);
    const first = left.acquireSnapshot();
    defer first.release();
    const second = right.acquireSnapshot();
    defer second.release();
    try composed.shareImmutableSegments(&.{ .{ .snapshot = first, .ordinal = 0, .target_id = 10 }, .{ .snapshot = second, .ordinal = 0, .target_id = 20 } });
    const joined = composed.acquireSnapshot();
    defer joined.release();
    try std.testing.expectEqual(@as(u32, 2), joined.liveDocCount());
    try std.testing.expect(joined.segments[0].shared == first.segments[0].shared);
    try std.testing.expect(joined.segments[1].shared == second.segments[0].shared);
    try std.testing.expectApproxEqAbs(@as(f32, 10), joined.textAvgDocLen("body"), 0.00001);
    try std.testing.expectEqual(@as(u32, 2), try joined.termDocFreq(a, "body", "common"));
    composed.shareImmutableSegments(&.{.{ .snapshot = first, .ordinal = 0, .target_id = 10 }}) catch |err| {
        if (err == error.OutOfMemory) return err;
        try std.testing.expectEqual(error.InvalidSegment, err);
        return;
    };
    return error.TestUnexpectedResult;
}
test "external lake sealed corpora compose physical readers from several generations" {
    try sharedImmutableCorpusScenario(std.testing.allocator);
}

test "snapshot term frequency cache bounds distinct misses and owned keys" {
    const a = std.testing.allocator;
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    var segment_writer = segment_mod.SegmentWriter.init(a);
    defer segment_writer.deinit();
    try segment_writer.addStoredDoc("doc", "{}");
    const bytes = try segment_writer.build();
    defer a.free(bytes);
    try writer.addSegment(bytes);
    const snapshot = writer.snapshot();
    for (0..10_000) |i| {
        var key: [128]u8 = undefined;
        const term = try std.fmt.bufPrint(&key, "missing-term-with-enough-bytes-to-exercise-the-key-budget-{d}", .{i});
        try std.testing.expectEqual(@as(u32, 0), try snapshot.termDocFreq(a, "body", term));
    }
    try std.testing.expect(snapshot.term_doc_freq_cache.count() <= max_term_doc_freq_cache_entries);
    try std.testing.expect(snapshot.term_doc_freq_cache_key_bytes <= max_term_doc_freq_cache_key_bytes);
    var actual_bytes: usize = 0;
    var keys = snapshot.term_doc_freq_cache.keyIterator();
    while (keys.next()) |key| actual_bytes += key.storage.len;
    try std.testing.expectEqual(actual_bytes, snapshot.term_doc_freq_cache_key_bytes);
    const hits_before = snapshot.term_doc_freq_cache_hits;
    var cached_keys = snapshot.term_doc_freq_cache.keyIterator();
    const cached = cached_keys.next().?.*;
    try std.testing.expectEqual(@as(u32, 0), try snapshot.termDocFreq(a, cached.storage[0..cached.field_len], cached.storage[cached.field_len..]));
    try std.testing.expectEqual(hits_before + 1, snapshot.term_doc_freq_cache_hits);
}

test "snapshot frequency cache allocation failures preserve successful reads" {
    const a = std.testing.allocator;
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    var segment_writer = segment_mod.SegmentWriter.init(a);
    defer segment_writer.deinit();
    try segment_writer.addStoredDoc("doc", "{}");
    const bytes = try segment_writer.build();
    defer a.free(bytes);
    try writer.addSegment(bytes);
    const snapshot = writer.snapshot();
    const mutable = @constCast(snapshot);
    const saved = mutable.alloc;
    defer mutable.alloc = saved;
    for (0..2) |failure| {
        var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = failure });
        mutable.alloc = failing.allocator();
        try std.testing.expectEqual(@as(u32, 0), try snapshot.termDocFreq(a, "body", "missing"));
        try std.testing.expectEqual(@as(u32, 0), snapshot.term_doc_freq_cache.count());
        try std.testing.expectEqual(@as(usize, 0), snapshot.term_doc_freq_cache_key_bytes);
    }
}

fn boundNativeSnapshotScenario(a: Allocator) !void {
    const bytes = try buildTestSegmentWithIds(std.testing.allocator, &.{.{ .id = "one", .terms = &.{.{ .term = "common", .freq = 2, .norm = 2 }} }});
    defer std.testing.allocator.free(bytes);
    const State = struct {
        const Self = @This();
        bytes: []const u8,
        closed: bool = false,
        reads: usize = 0,
        fn read(raw: *anyopaque, offset: u64, out: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.reads += 1;
            @memcpy(out, self.bytes[@intCast(offset)..][0..out.len]);
        }
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.closed = true;
        }
        const Query = struct {
            a: Allocator,
            state: *Self,
            fn read(raw: *anyopaque, offset: u64, out: []u8) !void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                if (self.state.closed) return error.TestReadAfterClose;
                try Self.read(self.state, offset, out);
            }
            fn close(raw: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                self.a.destroy(self);
            }
        };
        fn bind(raw: *anyopaque, alloc: Allocator, _: *anyopaque) !SegmentSource {
            const bound_state: *@This() = @ptrCast(@alignCast(raw));
            const query = try alloc.create(Query);
            query.* = .{ .a = alloc, .state = bound_state };
            return .{ .ranges = .{ .ptr = query, .length = bound_state.bytes.len, .read_into = Query.read, .close = Query.close } };
        }
    };
    var state: State = .{ .bytes = bytes };
    var writer = try IndexWriter.init(a);
    var writer_open = true;
    defer if (writer_open) writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(.{ .ranges = .{ .ptr = &state, .length = bytes.len, .read_into = State.read, .close = State.close, .bind_read_context = State.bind } }));
    const admission_reads = state.reads;
    const bound = try writer.acquireSnapshotWithReadContext(&state);
    var bound_open = true;
    defer if (bound_open) bound.release();
    try std.testing.expectEqual(admission_reads, state.reads);
    try std.testing.expect(bound.segments[0].reader.encoded().fields.ptr == writer.snapshot().segments[0].reader.encoded().fields.ptr);
    var composed = try IndexWriter.init(a);
    defer composed.deinit();
    try composed.shareImmutableSegments(&.{.{ .snapshot = bound, .ordinal = 0, .target_id = 2 }});
    try std.testing.expect(composed.snapshot().segments[0].query_source == null);
    const rebound = try composed.acquireSnapshotWithReadContext(&state);
    defer rebound.release();
    writer.deinit();
    writer_open = false;
    bound.release();
    bound_open = false;
    try std.testing.expect(!state.closed);
    var footer: [4]u8 = undefined;
    try (try rebound.readSegment(0)).query_source.?.readInto(bytes.len - 4, &footer);
    try std.testing.expectEqualSlices(u8, bytes[bytes.len - 4 ..], &footer);
}

test "external lake query-bound native snapshots retain their source and unwind every allocation failure" {
    try boundNativeSnapshotScenario(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, boundNativeSnapshotScenario, .{});
}

test "external lake query scoring caches share only the exact immutable generation" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithIds(a, &.{.{ .id = "one", .terms = &.{.{ .term = "common", .freq = 2, .norm = 2 }} }});
    defer a.free(bytes);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    var context: u8 = 0;
    const first = try writer.acquireSnapshotWithReadContext(&context);
    defer first.release();
    try std.testing.expectEqual(@as(u32, 1), try first.termDocFreq(a, "body", "common"));
    const table = (try first.bm25BoundTable(2, .{})).?;
    const second = try writer.acquireSnapshotWithReadContext(&context);
    defer second.release();
    try std.testing.expectEqual(table, (try second.bm25BoundTable(2, .{})).?);
    const owner = first.scoringCache();
    try std.testing.expectEqual(@as(u64, 1), owner.term_doc_freq_cache_misses);
    try std.testing.expectEqual(@as(u32, 1), try second.termDocFreq(a, "body", "common"));
    try std.testing.expectEqual(@as(u64, 1), owner.term_doc_freq_cache_hits);
    try first.rememberTextTermSummary(0, "body", "common", 2, .{}, .{ .frequency = 1, .tf_upper = 2 });
    try std.testing.expectEqual(@as(u32, 1), (try second.cachedTextTermSummary(a, 0, "body", "common", 2, .{})).?.frequency);
    try std.testing.expect(try second.cachedTextTermSummary(a, 0, "body", "common", 3, .{}) == null);
    try std.testing.expect(try second.cachedTextTermSummary(a, 0, "body", "common", 2, .{ .k1 = 2 }) == null);
    // Publishing a changed corpus must not inherit the old frequency cache.
    try writer.addSegment(bytes);
    const changed = try writer.acquireSnapshotWithReadContext(&context);
    defer changed.release();
    try std.testing.expect(changed.scoringCache() != owner);
    try std.testing.expect(try changed.cachedTextTermSummary(a, 0, "body", "common", 2, .{}) == null);
    try std.testing.expectEqual(@as(u32, 2), try changed.termDocFreq(a, "body", "common"));
    try std.testing.expectEqual(@as(u32, 1), try first.termDocFreq(a, "body", "common"));
}

test "external lake scoring batches mixed warm cold duplicate and absent terms exactly" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithIds(a, &.{
        .{ .id = "one", .terms = &.{ .{ .term = "alpha", .freq = 1, .norm = 2 }, .{ .term = "beta", .freq = 1, .norm = 2 } } },
        .{ .id = "two", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 1 }} },
    });
    defer a.free(bytes);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    try writer.addSegment(bytes);
    const snapshot_ref = writer.snapshot();
    try std.testing.expectEqual(@as(u32, 4), try snapshot_ref.termDocFreq(a, "body", "alpha"));
    var counts: [4]u32 = undefined;
    try snapshot_ref.termDocFreqs(a, "body", &.{ "alpha", "beta", "absent", "beta" }, &counts);
    try std.testing.expectEqualSlices(u32, &.{ 4, 2, 0, 2 }, &counts);
    try snapshot_ref.termDocFreqs(a, "body", &.{ "alpha", "beta", "absent", "beta" }, &counts);
    try std.testing.expectEqualSlices(u32, &.{ 4, 2, 0, 2 }, &counts);
}

test "external lake scoring parallel lanes join before releasing query authority" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithIds(a, &.{.{ .id = "one", .terms = &.{ .{ .term = "alpha", .freq = 1, .norm = 2 }, .{ .term = "beta", .freq = 1, .norm = 2 } } }});
    defer a.free(bytes);
    const State = struct {
        bytes: []const u8,
        canceled: std.atomic.Value(bool) = .init(false),
        reads: std.atomic.Value(usize) = .init(0),
        fn read(raw: *anyopaque, offset: u64, output: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.reads.fetchAdd(1, .monotonic);
            @memcpy(output, self.bytes[@intCast(offset)..][0..output.len]);
        }
        fn close(_: *anyopaque) void {}
        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.canceled.load(.acquire)) return error.Canceled;
        }
        fn bind(raw: *anyopaque, _: Allocator, _: *anyopaque) !SegmentSource {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return .{ .ranges = .{ .ptr = self, .length = self.bytes.len, .read_into = read, .close = close, .read_io = std.testing.io, .check_read_context = check } };
        }
    };
    var state: State = .{ .bytes = bytes };
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    for (0..4) |id| try writer.addSegmentWithIdData(id + 1, .fromNative(.{ .ranges = .{ .ptr = &state, .length = bytes.len, .read_into = State.read, .close = State.close, .bind_read_context = State.bind } }));
    const bound = try writer.acquireSnapshotWithReadContext(&state);
    defer bound.release();
    var counts: [2]u32 = undefined;
    try bound.termDocFreqs(a, "body", &.{ "alpha", "beta" }, &counts);
    try std.testing.expectEqualSlices(u32, &.{ 4, 4 }, &counts);
    const reads = state.reads.load(.acquire);
    try bound.termDocFreqs(a, "body", &.{ "alpha", "beta" }, &counts);
    try std.testing.expectEqual(reads, state.reads.load(.acquire));
    state.canceled.store(true, .release);
    try std.testing.expectError(error.Canceled, bound.termDocFreqs(a, "body", &.{ "alpha", "beta" }, &counts));
    const scheduler = @import("sql/parallel_scheduler.zig").global();
    while (!scheduler.mutex.tryLock()) spinOrYield();
    defer scheduler.mutex.unlock();
    try std.testing.expectEqual(@as(usize, 0), scheduler.workers);
    try std.testing.expectEqual(@as(usize, 0), scheduler.bytes);
}

test "external lake range segment admission defers dictionary diagnostics across replacements" {
    const a = std.testing.allocator;
    var text = inverted.InvertedIndexBuilder.init(a, .{});
    defer text.deinit();
    var segment_writer = segment_mod.SegmentWriter.init(a);
    defer segment_writer.deinit();
    for (0..16384) |doc| {
        var term: [32]u8 = undefined;
        try text.addDocument(@intCast(doc), &.{.{ .term = try std.fmt.bufPrint(&term, "term-{d:0>8}", .{doc}), .freq = 1, .positions = &.{0} }});
        try segment_writer.addUnstoredDoc();
    }
    const section = try text.build();
    defer a.free(section);
    try segment_writer.addSection(try segment_writer.addField("body"), .inverted_text, section);
    const bytes = try segment_writer.build();
    defer a.free(bytes);
    var contiguous = try SegmentReader.init(a, bytes);
    defer contiguous.deinit();
    const expected = contiguous.layoutStats();
    var byte_totals = expected;
    byte_totals.inverted_term_count = 0;
    {
        var local = try IndexWriter.init(a);
        defer local.deinit();
        try local.addSegment(bytes);
        const segment = &local.snapshot().segments[0];
        const count = &segment.physicalShared().inverted_term_count;
        try std.testing.expectEqualDeep(byte_totals, segment.layoutBytes());
        try std.testing.expectEqual(std.math.maxInt(u64), count.load(.acquire));
        try std.testing.expectEqualDeep(expected, segment.layoutStats(false));
        try std.testing.expectEqual(@as(u64, 16384), count.load(.acquire));
        try std.testing.expectEqualDeep(expected, segment.layoutStats(false));
        try std.testing.expectEqualDeep(byte_totals, segment.layoutBytes());
    }
    const State = struct {
        bytes: []const u8,
        reads: usize = 0,
        fn read(raw: *anyopaque, offset: u64, out: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.reads += 1;
            @memcpy(out, self.bytes[@intCast(offset)..][0..out.len]);
        }
        fn close(_: *anyopaque) void {}
        fn data(self: *@This()) SegmentData {
            return .fromNative(.{ .ranges = .{ .ptr = self, .length = self.bytes.len, .read_into = read, .close = close } });
        }
    };
    var state = State{ .bytes = bytes };
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, state.data());
    var entry = &writer.snapshot().segments[0];
    // Opening must stay bounded independently of dictionary term/block count.
    try std.testing.expect(state.reads < 32);
    const opened_reads = state.reads;
    try std.testing.expectEqualDeep(byte_totals, entry.layoutBytes());
    try std.testing.expect(state.reads - opened_reads < 32);
    const admitted_reads = state.reads;
    try std.testing.expectEqualDeep(expected, entry.layoutStats(false));
    // Count all 16,384 terms without visiting 342 dictionary blocks.
    // A range-backed reader still touches the final pair on each call.
    try std.testing.expect(state.reads > admitted_reads);
    try std.testing.expect(state.reads - admitted_reads < 32);
    state.reads = 0;
    var replacements = [_]ReplacementSegmentData{.{ .id = 2, .data = state.data() }};
    try writer.replaceSegmentsManyData(&.{1}, &replacements);
    entry = &writer.snapshot().segments[0];
    try std.testing.expectEqual(@as(u64, 2), entry.id);
    try std.testing.expect(state.reads < 32);
    try std.testing.expectEqualDeep(expected, entry.layoutStats(false));
    try std.testing.expectEqual(@as(u64, 16384), entry.layoutStats(false).inverted_term_count);
    var admitted = [_]ReplacementSegmentData{.{ .id = 3, .data = state.data(), .prepared_reader = try state.data().initReader(a) }};
    defer if (admitted[0].prepared_reader) |*reader| reader.deinit();
    const before_adoption = state.reads;
    try writer.replaceSegmentsManyData(&.{2}, &admitted);
    try std.testing.expect(admitted[0].prepared_reader == null);
    try std.testing.expectEqual(before_adoption, state.reads);
    try std.testing.expectEqual(@as(u64, 3), writer.snapshot().segments[0].id);
    // Fail after reader transfer but before allocating the replacement snapshot.
    // Preparation owns reader cleanup; the unpublished data remains ours.
    var unpublished = [_]ReplacementSegmentData{.{ .id = 4, .data = state.data(), .prepared_reader = try state.data().initReader(a) }};
    defer unpublished[0].data.deinit(a);
    defer if (unpublished[0].prepared_reader) |*reader| reader.deinit();
    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    writer.alloc = failing.allocator();
    const attempted = writer.prepareSegmentsManyDataWithScratch(a, &.{3}, &unpublished);
    writer.alloc = a;
    if (attempted) |value| {
        var unexpected = value;
        unexpected.abort();
        return error.TestExpectedError;
    } else |err| try std.testing.expectEqual(error.OutOfMemory, err);
    try std.testing.expect(unpublished[0].prepared_reader == null);
    try std.testing.expectEqual(@as(u64, 3), writer.snapshot().segments[0].id);
}

test "text statistics mixed warm cold batches fetch only missing slots" {
    const a = std.testing.allocator;
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    try segment.addStoredDoc("one", "{}");
    const bytes = try segment.build();
    try writer.addSegmentWithIdData(1, .fromOwnedHeap(bytes));
    const Provider = struct {
        calls: usize = 0,
        revoked: bool = false,
        fn check(raw: *anyopaque) !void {
            if (@as(*@This(), @ptrCast(@alignCast(raw))).revoked) return error.Canceled;
        }
        fn frequencies(raw: *anyopaque, _: Allocator, _: []const u8, terms: []const []const u8, output: []u32) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(usize, 1), terms.len);
            try std.testing.expectEqualStrings(if (self.calls == 0) "warm" else "cold", terms[0]);
            self.calls += 1;
            @memset(output, 1);
        }
        fn summary(_: *anyopaque, _: Allocator, _: usize, _: []const u8, _: []const u8, _: f32, _: inverted.BM25Config) !IndexSnapshot.TextTermSummary {
            return error.TestUnexpectedSummary;
        }
    };
    var provider: Provider = .{};
    const facade = try writer.acquireSnapshotWithReadContext(&provider);
    defer facade.release();
    facade.text_statistics = .{ .ptr = &provider, .check = Provider.check, .frequencies = Provider.frequencies, .summary = Provider.summary };
    var output: [3]u32 = undefined;
    try facade.termDocFreqs(a, "body", &.{"warm"}, output[0..1]);
    try facade.termDocFreqs(a, "body", &.{ "warm", "cold", "warm" }, &output);
    try std.testing.expectEqualSlices(u32, &.{ 1, 1, 1 }, &output);
    try std.testing.expectEqual(@as(usize, 2), provider.calls);
    provider.revoked = true;
    try std.testing.expectError(error.Canceled, facade.termDocFreqs(a, "body", &.{"warm"}, output[0..1]));
}

fn maskedImmutableCorpusScenario(a: Allocator) !void {
    const bytes = try buildTestSegmentWithIds(a, &.{ .{ .id = "old", .terms = &.{.{ .term = "common", .freq = 1, .norm = 1 }} }, .{ .id = "kept", .terms = &.{.{ .term = "common", .freq = 1, .norm = 1 }} } });
    defer a.free(bytes);
    var archive = try IndexWriter.init(a);
    defer archive.deinit();
    try archive.addSegment(bytes);
    const base = archive.acquireSnapshot();
    defer base.release();
    var mask = roaring.RoaringBitmap.init(a);
    defer mask.deinit();
    try mask.add(0);
    var joined = try IndexWriter.init(a);
    defer joined.deinit();
    try joined.shareMaskedImmutableSegments(&.{.{ .snapshot = base, .ordinal = 0, .target_id = 1 }}, &.{mask});
    const visible = joined.acquireSnapshot();
    defer visible.release();
    try std.testing.expectEqual(@as(u32, 2), base.liveDocCount());
    try std.testing.expectEqual(@as(u32, 1), visible.liveDocCount());
    try std.testing.expect(visible.segments[0].shared != base.segments[0].shared);
    try std.testing.expect(visible.segments[0].data.bytes().ptr == base.segments[0].data.bytes().ptr);
    // The scoring contract matches native Lucene-style immutable segment stats.
    try std.testing.expectEqual(@as(u32, 2), visible.scoringDocCount());
}
test "external lake overlays mask shared archive readers without mutating other snapshots" {
    try maskedImmutableCorpusScenario(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, maskedImmutableCorpusScenario, .{});
}

test "external lake overlays reject private masks outside the physical corpus" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithIds(a, &.{.{ .id = "kept", .terms = &.{.{ .term = "common", .freq = 1, .norm = 1 }} }});
    defer a.free(bytes);
    var archive = try IndexWriter.init(a);
    defer archive.deinit();
    try archive.addSegment(bytes);
    const base = archive.acquireSnapshot();
    defer base.release();
    var mask = roaring.RoaringBitmap.init(a);
    defer mask.deinit();
    try mask.add(base.segments[0].reader.doc_count);
    var joined = try IndexWriter.init(a);
    defer joined.deinit();
    try std.testing.expectError(error.InvalidSegment, joined.shareMaskedImmutableSegments(&.{.{ .snapshot = base, .ordinal = 0, .target_id = 1 }}, &.{mask}));
    try std.testing.expectEqual(@as(u32, 1), base.liveDocCount());
    try std.testing.expectEqual(@as(u32, 0), joined.snapshot().liveDocCount());
    try mask.remove(base.segments[0].reader.doc_count);
    try mask.add(base.segments[0].reader.doc_count - 1);
    try joined.shareMaskedImmutableSegments(&.{.{ .snapshot = base, .ordinal = 0, .target_id = 1 }}, &.{mask});
    try std.testing.expectEqual(@as(u32, 0), joined.snapshot().liveDocCount());
    try std.testing.expectEqual(@as(u32, 1), base.liveDocCount());
}

test "external lake explicit read capabilities bind only selected immutable segments" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithIds(a, &.{.{ .id = "one", .terms = &.{.{ .term = "common", .freq = 2, .norm = 2 }} }});
    defer a.free(bytes);
    const Source = struct {
        bytes: []const u8,
        bindings: usize = 0,
        allowed: bool = true,
        fn read(raw: *anyopaque, offset: u64, out: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            @memcpy(out, self.bytes[@intCast(offset)..][0..out.len]);
        }
        fn close(_: *anyopaque) void {}
        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!self.allowed) return error.Forbidden;
        }
        fn source(self: *@This()) SegmentSource {
            return .{ .ranges = .{ .ptr = self, .length = self.bytes.len, .read_into = read, .close = close, .bind_read_context = bind } };
        }
        fn bind(raw: *anyopaque, _: Allocator, context: *anyopaque) !SegmentSource {
            try check(context);
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.bindings += 1;
            return .{ .ranges = .{ .ptr = self, .length = self.bytes.len, .read_into = read, .close = close, .check_read_context = check } };
        }
    };
    var source: Source = .{ .bytes = bytes };
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    for (0..32) |i| try writer.addSegmentWithIdData(i + 1, .fromNative(source.source()));
    const facade = try writer.acquireSnapshotWithReadCapability(.{ .ptr = &source, .check = Source.check });
    defer facade.release();
    try std.testing.expect(facade.segments.ptr == writer.snapshot().segments.ptr);
    try std.testing.expectEqual(@as(usize, 0), facade.bound_segments.count());
    try std.testing.expectEqual(@as(usize, 0), source.bindings);
    try std.testing.expectEqual(@as(u32, 32), facade.scoringDocCount());
    const selected = try facade.readSegment(17);
    try std.testing.expect(selected == try facade.readSegment(17));
    try std.testing.expectEqual(@as(usize, 17), facade.segmentOrdinal(selected));
    try std.testing.expectEqual(@as(usize, 1), source.bindings);
    try std.testing.expectEqual(@as(usize, 1), facade.bound_segments.count());
    // Active leases survive idle eviction; legacy pointer borrows stay stable.
    var pinned = try facade.leaseSegment(0);
    defer pinned.deinit();
    for (1..32) |ordinal| {
        var lease = try facade.leaseSegment(ordinal);
        try std.testing.expectEqual(ordinal, facade.segmentOrdinal(lease.entry));
        lease.deinit();
        try std.testing.expect(facade.bound_segments.count() <= IndexSnapshot.idle_reader_limit + 2);
        try std.testing.expect(facade.bound_segments.get(0) == pinned.entry);
        try std.testing.expect(facade.bound_segments.get(17) == selected);
    }
    // An evicted reader rebinds rather than borrowing a dead source.
    const before_rebind = source.bindings;
    var rebound = try facade.leaseSegment(1);
    rebound.deinit();
    try std.testing.expectEqual(before_rebind + 1, source.bindings);
    {
        var typed_scope = segment_mod.TypedReadScope.init(a);
        defer typed_scope.deinit();
        for (0..32) |ordinal| {
            var lease = try facade.leaseSegment(ordinal);
            defer lease.deinit();
            try typed_scope.retainSegment(lease);
            try std.testing.expect((try typed_scope.get(lease.entry.reader.encoded(), "absent")) == null);
            try std.testing.expect(typed_scope.entries.items.len <= 4);
            try std.testing.expect(facade.bound_segments.count() <= IndexSnapshot.idle_reader_limit + 7);
        }
    }
    try std.testing.expect(selected == try facade.readSegment(17));
    source.allowed = false;
    try std.testing.expectError(error.Forbidden, facade.readSegment(17));
    try std.testing.expectError(error.Forbidden, facade.termDocFreq(a, "body", "common"));
    source.allowed = true;
    facade.quiesceReadContext();
    try std.testing.expectError(error.Canceled, facade.readSegment(18));
}

test "external lake cold bindings singleflight by ordinal while unrelated providers overlap" {
    if (builtin.single_threaded) return error.SkipZigTest;
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithIds(a, &.{.{ .id = "one", .terms = &.{.{ .term = "common", .freq = 2, .norm = 2 }} }});
    defer a.free(bytes);
    const State = struct {
        bytes: []const u8,
        entered: std.atomic.Value(usize) = .init(0),
        gate: std.Io.Event = .unset,
        fn check(_: *anyopaque) !void {}
        fn read(raw: *anyopaque, offset: u64, out: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            @memcpy(out, self.bytes[@intCast(offset)..][0..out.len]);
        }
        fn close(_: *anyopaque) void {}
        fn bind(raw: *anyopaque, _: Allocator, _: *anyopaque) !SegmentSource {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.entered.fetchAdd(1, .release);
            try self.gate.wait(std.testing.io);
            return .{ .ranges = .{ .ptr = self, .length = self.bytes.len, .read_into = read, .close = close } };
        }
    };
    var first: State = .{ .bytes = bytes };
    var second: State = .{ .bytes = bytes };
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    for ([_]*State{ &first, &second }, 1..) |state, id| try writer.addSegmentWithIdData(id, .fromNative(.{ .ranges = .{ .ptr = state, .length = bytes.len, .read_into = State.read, .close = State.close, .bind_read_context = State.bind } }));
    const snapshot = try writer.acquireSnapshotWithReadCapability(.{ .ptr = &first, .check = State.check, .io = std.testing.io });
    defer snapshot.release();
    const Reader = struct {
        snapshot: *IndexSnapshot,
        ordinal: usize,
        result: ?*SegmentEntry = null,
        failure: ?anyerror = null,
        fn run(self: *@This()) void {
            self.result = self.snapshot.readSegment(self.ordinal) catch |err| {
                self.failure = err;
                return;
            };
        }
    };
    var leader: Reader = .{ .snapshot = snapshot, .ordinal = 0 };
    var waiter: Reader = .{ .snapshot = snapshot, .ordinal = 0 };
    var independent: Reader = .{ .snapshot = snapshot, .ordinal = 1 };
    var left = try std.testing.io.concurrent(Reader.run, .{&leader});
    defer {
        first.gate.set(std.testing.io);
        second.gate.set(std.testing.io);
        left.await(std.testing.io);
    }
    var same = try std.testing.io.concurrent(Reader.run, .{&waiter});
    defer {
        first.gate.set(std.testing.io);
        second.gate.set(std.testing.io);
        same.await(std.testing.io);
    }
    var right = try std.testing.io.concurrent(Reader.run, .{&independent});
    defer {
        first.gate.set(std.testing.io);
        second.gate.set(std.testing.io);
        right.await(std.testing.io);
    }
    // Always release the providers before checking, so a regression fails
    // cleanly instead of leaving a blocked worker in test teardown.
    const deadline = @import("antfly_platform").time.monotonicNs() + 5 * std.time.ns_per_s;
    while ((first.entered.load(.acquire) == 0 or second.entered.load(.acquire) == 0) and @import("antfly_platform").time.monotonicNs() < deadline) spinOrYield();
    const overlap = first.entered.load(.acquire) == 1 and second.entered.load(.acquire) == 1;
    first.gate.set(std.testing.io);
    second.gate.set(std.testing.io);
    left.await(std.testing.io);
    same.await(std.testing.io);
    right.await(std.testing.io);
    try std.testing.expect(overlap);
    try std.testing.expect(leader.failure == null and waiter.failure == null and independent.failure == null);
    try std.testing.expect(leader.result == waiter.result);
    try std.testing.expectEqual(@as(usize, 1), first.entered.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), second.entered.load(.acquire));
    snapshot.quiesceReadContext();
    try std.testing.expectError(error.Canceled, snapshot.readSegment(0));

    first.entered.store(0, .release);
    first.gate = .unset;
    const pending = try writer.acquireSnapshotWithReadCapability(.{ .ptr = &first, .check = State.check, .io = std.testing.io });
    defer pending.release();
    var blocked: Reader = .{ .snapshot = pending, .ordinal = 0 };
    var loading = try std.testing.io.concurrent(Reader.run, .{&blocked});
    defer {
        first.gate.set(std.testing.io);
        loading.await(std.testing.io);
    }
    const loading_deadline = @import("antfly_platform").time.monotonicNs() + 5 * std.time.ns_per_s;
    while (first.entered.load(.acquire) == 0 and @import("antfly_platform").time.monotonicNs() < loading_deadline) spinOrYield();
    if (first.entered.load(.acquire) != 1) return error.TestUnexpectedResult;
    // Canceling a waiter joins only that waiter, not the constructor's I/O.
    var canceled_waiter: Reader = .{ .snapshot = pending, .ordinal = 0 };
    var canceling = try std.testing.io.concurrent(Reader.run, .{&canceled_waiter});
    canceling.cancel(std.testing.io);
    try std.testing.expectEqual(error.Canceled, canceled_waiter.failure.?);
    const Quiesce = struct {
        fn run(value: *IndexSnapshot) void {
            value.quiesceReadContext();
        }
    };
    var teardown = try std.testing.io.concurrent(Quiesce.run, .{pending});
    defer {
        first.gate.set(std.testing.io);
        teardown.await(std.testing.io);
    }
    var fenced = false;
    const fence_deadline = @import("antfly_platform").time.monotonicNs() + 5 * std.time.ns_per_s;
    while (!fenced and @import("antfly_platform").time.monotonicNs() < fence_deadline) {
        while (!pending.bound_mu.tryLock()) spinOrYield();
        fenced = pending.quiesced;
        pending.bound_mu.unlock();
        if (!fenced) spinOrYield();
    }
    first.gate.set(std.testing.io);
    loading.await(std.testing.io);
    teardown.await(std.testing.io);
    try std.testing.expect(fenced);
    try std.testing.expectEqual(error.Canceled, blocked.failure.?);
    try std.testing.expectEqual(@as(u32, 0), pending.bound_segments.count());
    try std.testing.expectEqual(@as(u32, 0), pending.binding_flights.count());
}

fn sealedCollectionScenario(a: Allocator) !void {
    const bytes = try buildTestSegmentWithIds(std.testing.allocator, &.{.{ .id = "one", .terms = &.{.{ .term = "common", .freq = 2, .norm = 2 }} }});
    defer std.testing.allocator.free(bytes);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const old = writer.acquireSnapshot();
    defer old.release();
    try std.testing.expectEqual(@as(u32, 1), try old.termDocFreq(a, "body", "common"));
    var fork = try writer.forkImmutable();
    defer fork.deinit();
    var name: [4]u8 = "body".*;
    try fork.sealImmutableCollection(10, &.{.{ .name = &name, .total_length = 50 }});
    @memset(&name, 'x'); // published field names own their storage
    const sealed = fork.acquireSnapshot();
    defer sealed.release();
    try std.testing.expect(sealed != old);
    try std.testing.expectEqual(@as(u32, 0), sealed.term_doc_freq_cache.count());
    try std.testing.expect(sealed.segments[0].shared == old.segments[0].shared);
    try std.testing.expectEqual(@as(u32, 1), old.scoringDocCount());
    try std.testing.expectEqual(@as(f32, 2), old.textAvgDocLen("body"));
    try std.testing.expectEqual(@as(u32, 10), sealed.scoringDocCount());
    try std.testing.expectEqual(@as(f32, 5), sealed.textAvgDocLen("body"));
    try std.testing.expectEqual(@as(u64, 2), sealed.global_total_field_len.get("body").?);
    const Check = struct {
        fn check(_: *anyopaque) !void {}
    };
    var dummy: u8 = 0;
    const facade = try fork.acquireSnapshotWithReadCapability(.{ .ptr = &dummy, .check = Check.check });
    defer facade.release();
    try std.testing.expectEqual(@as(u32, 10), facade.scoringDocCount());
    try std.testing.expectEqual(@as(f32, 5), facade.textAvgDocLen("body"));
    try std.testing.expectError(error.InvalidSegment, fork.sealImmutableCollection(0, &.{}));
    // Removing all outside files turns this same physical subset into the
    // whole collection. A previously retained reader keeps its old totals.
    try fork.sealImmutableCollection(1, &.{.{ .name = "body", .total_length = 2 }});
    const complete = fork.acquireSnapshot();
    defer complete.release();
    try std.testing.expectEqual(@as(u32, 1), complete.scoringDocCount());
    try std.testing.expectEqual(@as(f32, 2), complete.textAvgDocLen("body"));
    try std.testing.expectEqual(@as(u32, 10), facade.scoringDocCount());
    try std.testing.expectEqual(@as(f32, 5), facade.textAvgDocLen("body"));
    try std.testing.expect(complete.segments[0].shared == sealed.segments[0].shared);
}
test "external lake sealed collection statistics own names and isolate unchanged physical generations under OOM" {
    try sealedCollectionScenario(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, sealedCollectionScenario, .{});
}

test "external lake closing shared physical pins preserves concurrent and subsequent scoring" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegment(a, &.{.{ .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} }});
    defer a.free(bytes);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    try writer.addSegment(bytes);
    const first = writer.acquireSnapshot();
    const concurrent = writer.acquireSnapshot();
    defer concurrent.release();
    const before = try first.search(a, "body", &.{"hello"}, 10);
    defer a.free(before.hits);
    try std.testing.expectEqual(@as(usize, 2), before.hits.len);
    first.quiesceReadContext();
    first.release();
    const during = try concurrent.search(a, "body", &.{"hello"}, 10);
    defer a.free(during.hits);
    try std.testing.expectEqualDeep(before, during);
    const subsequent = writer.acquireSnapshot();
    defer subsequent.release();
    const after = try subsequent.search(a, "body", &.{"hello"}, 10);
    defer a.free(after.hits);
    try std.testing.expectEqualDeep(before, after);
}

test "external lake metadata navigation foreign corpora retain physical allocators and private visibility" {
    const a = std.testing.allocator;
    var physical_budget: @import("sql/memory_budget.zig") = .{ .backing = a, .limit = 8 * 1024 * 1024 };
    var private_budget: @import("sql/memory_budget.zig") = .{ .backing = a, .limit = 8 * 1024 * 1024 };
    const bytes = try buildTestSegmentWithIds(a, &.{
        .{ .id = "first", .terms = &.{.{ .term = "common", .freq = 1, .norm = 1 }} },
        .{ .id = "second", .terms = &.{.{ .term = "common", .freq = 1, .norm = 1 }} },
    });
    defer a.free(bytes);
    var source = try IndexWriter.init(physical_budget.allocator());
    var source_open = true;
    defer if (source_open) source.deinit();
    try source.addSegment(bytes);
    var destination = try IndexWriter.init(private_budget.allocator());
    var destination_open = true;
    defer if (destination_open) destination.deinit();
    const original = source.acquireSnapshot();
    var original_open = true;
    defer if (original_open) original.release();
    var mask = roaring.RoaringBitmap.init(a);
    defer mask.deinit();
    try mask.add(0);
    try destination.shareMaskedImmutableSegments(&.{.{ .snapshot = original, .ordinal = 0, .target_id = 1 }}, &.{mask});
    try std.testing.expectEqual(@as(u32, 0), original.segments[0].shared.deleted_count.load(.acquire));
    try std.testing.expectEqual(@as(u32, 1), destination.snapshot().liveDocCount());
    source.deinit();
    source_open = false;
    original.release();
    original_open = false;
    // The remaining private view keeps the original encoded backing alive.
    try std.testing.expect(physical_budget.live != 0);
    const segment = try destination.snapshot().readSegment(0);
    {
        var decoder = segment_mod.SegmentReader.StoredDocCursor.init(a);
        defer decoder.deinit();
        try std.testing.expectEqualStrings("second", (try decoder.get(segment.reader.encoded(), 1)).?.id);
        try std.testing.expectEqualStrings("first", (try decoder.get(segment.reader.encoded(), 0)).?.id);
        try std.testing.expectEqualStrings("second", (try decoder.get(segment.reader.encoded(), 1)).?.id);
        try std.testing.expectEqual(@as(usize, 1), decoder.decode_count);
    }
    destination.deinit();
    destination_open = false;
    try std.testing.expectEqual(@as(usize, 0), physical_budget.live);
    try std.testing.expectEqual(@as(usize, 0), private_budget.live);
}

test "ordinal projection preserves mixed native legacy deleted and duplicate ordinal rows" {
    const a = std.testing.allocator;
    var first = segment_mod.SegmentWriter.init(a);
    defer first.deinit();
    for ([_][]const u8{ "a", "b", "c", "d" }) |id| try first.addStoredDoc(id, "{}");
    try first.addDocOrdinals(&.{ 9, 0, 2, 9 });
    const first_bytes = try first.build();
    defer a.free(first_bytes);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(.{ .contiguous = first_bytes }));
    var legacy = segment_mod.SegmentWriter.init(a);
    defer legacy.deinit();
    try legacy.addStoredDoc("x", "{}");
    try legacy.addStoredDoc("y", "{}");
    const legacy_bytes = try legacy.build();
    defer a.free(legacy_bytes);
    try writer.addSegment(legacy_bytes);
    var last = segment_mod.SegmentWriter.init(a);
    defer last.deinit();
    try last.addStoredDoc("e", "{}");
    try last.addStoredDoc("f", "{}");
    try last.addDocOrdinals(&.{ 7, 2 });
    const last_bytes = try last.build();
    defer a.free(last_bytes);
    try writer.addSegment(last_bytes);
    const held = writer.acquireSnapshot();
    defer held.release();
    const mapped = (try held.docOrdinalsForDocNumsAlloc(a, &.{ 3, 2, 0, 6, 7, 3, 3 })).?;
    defer a.free(mapped);
    try std.testing.expectEqualSlices(u32, &.{ 9, 2, 9, 7, 2, 9, 9 }, mapped);
    const repeated = (try held.docOrdinalsForDocNumsAlloc(a, &(@as([32]u32, @splat(2))))).?;
    defer a.free(repeated);
    try std.testing.expectEqualSlices(u32, &(@as([32]u32, @splat(2))), repeated);
    for ([_]u32{ 1, 4, 8 }) |unmapped| {
        try std.testing.expect((try held.docOrdinalsForDocNumsAlloc(a, &.{ 0, unmapped })) == null);
    }
    const before = try held.docNumsForOrdinalsAlloc(a, &.{ 2, 9, 7, 9 });
    defer a.free(before);
    try std.testing.expectEqualSlices(u32, &.{ 0, 2, 3, 6, 7 }, before);
    try std.testing.expect(try writer.deleteById("c"));
    const after = try held.docNumsForOrdinalsAlloc(a, &.{ 2, 9, 7, 9 });
    defer a.free(after);
    try std.testing.expectEqualSlices(u32, &.{ 0, 3, 6, 7 }, after);
    var membership = roaring.RoaringBitmap.init(a);
    defer membership.deinit();
    try membership.addSortedAscending(&.{ 2, 7, 9 });
    const bitmap_after = try held.docNumsForOrdinalBitmapAlloc(a, &membership);
    defer a.free(bitmap_after);
    try std.testing.expectEqualSlices(u32, after, bitmap_after);
    const all_after = try held.docNumsWithOrdinalsAlloc(a);
    defer a.free(all_after);
    try std.testing.expectEqualSlices(u32, after, all_after);
    const absent = try held.docNumsForOrdinalsAlloc(a, &.{ 0, 123 });
    defer a.free(absent);
    try std.testing.expectEqual(@as(usize, 0), absent.len);
}

test "ordinal bitmap projection bounds native reads for a broad live population" {
    const a = std.testing.allocator;
    const count = 100_000;
    const ordinals = try a.alloc(u32, count);
    defer a.free(ordinals);
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    for (ordinals, 0..) |*ordinal, i| {
        ordinal.* = @intCast(i + 1);
        var id: [32]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "doc:{d}", .{i}), "{}");
    }
    try segment.addDocOrdinals(ordinals);
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(.{ .contiguous = bytes }));
    const snapshot_ref = writer.acquireSnapshot();
    defer snapshot_ref.release();
    const cache = &snapshot_ref.segments[0].reader.encoded().native.?.metadata_cache.?;
    // One non-visible identity makes the broad live population exclude it.
    // Physical segment rows still include it, just as with a lagging delete.
    var membership = roaring.RoaringBitmap.init(a);
    defer membership.deinit();
    try membership.addRange(2, count + 1);
    const scalar_before = cache.cache.clock;
    const scalar_start = platform_time.monotonicNs();
    const expected = try snapshot_ref.docNumsForOrdinalsAlloc(a, ordinals[1..]);
    defer a.free(expected);
    const scalar_ns = platform_time.monotonicNs() - scalar_start;
    const scalar_probes = cache.cache.clock - scalar_before;
    const before = cache.cache.clock;
    const start = platform_time.monotonicNs();
    const actual = try snapshot_ref.docNumsForOrdinalBitmapAlloc(a, &membership);
    defer a.free(actual);
    const elapsed_ns = platform_time.monotonicNs() - start;
    const probes = cache.cache.clock - before;
    try std.testing.expectEqualSlices(u32, expected, actual);
    try std.testing.expectEqual(@as(usize, count - 1), actual.len);
    try std.testing.expectEqual(@as(u32, 1), actual[0]);
    try std.testing.expectEqual(@as(u32, count - 1), actual[actual.len - 1]);
    try std.testing.expect(probes <= 256);
    std.debug.print("ORDINAL_PROJECTION docs={d} array_us={d} bitmap_us={d} array_probes={d} bitmap_probes={d}\n", .{ count, scalar_ns / 1000, elapsed_ns / 1000, scalar_probes, probes });
}

test "ordinal bitmap streaming projection cancels during traversal" {
    const a = std.testing.allocator;
    var segment = segment_mod.SegmentWriter.init(a);
    defer segment.deinit();
    var ordinals: [2048]u32 = undefined;
    for (&ordinals, 0..) |*ordinal, i| {
        ordinal.* = @intCast(i + 1);
        var id: [32]u8 = undefined;
        try segment.addStoredDoc(try std.fmt.bufPrint(&id, "doc:{d}", .{i}), "{}");
    }
    try segment.addDocOrdinals(&ordinals);
    const bytes = try segment.build();
    defer a.free(bytes);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .fromNative(.{ .contiguous = bytes }));
    const snapshot_ = writer.acquireSnapshot();
    defer snapshot_.release();
    const Harness = struct {
        remaining: usize = 4,
        visited: usize = 0,
        pub fn contains(self: *@This(), _: u32) bool {
            self.visited += 1;
            return true;
        }
        fn check(raw: *const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            if (self.remaining == 0) return error.Canceled;
            self.remaining -= 1;
        }
    };
    var harness: Harness = .{};
    try std.testing.expectError(error.Canceled, snapshot_.tryDocNumBitmapForOrdinalMembershipAlloc(a, &harness, .{
        .cancellation = .{ .ptr = &harness, .check_fn = Harness.check },
    }));
    try std.testing.expect(harness.visited > 0 and harness.visited < ordinals.len);
    try std.testing.expectEqual(@as(usize, 0), harness.visited % 256);
    try std.testing.expectError(error.Timeout, snapshot_.tryDocNumBitmapForOrdinalMembershipAlloc(a, &harness, .{ .deadline_ns = 0 }));
    var complete = (try snapshot_.tryDocNumBitmapForOrdinalMembershipAlloc(a, &harness, .{})).?;
    defer complete.deinit();
    try std.testing.expectEqual(@as(usize, ordinals.len), complete.cardinality());
    // Reproduce scoring's retained reader with a deletion writer queued.
    // The opportunistic population projection must return to the scorer,
    // allowing its outer reader to leave and the writer to make progress.
    const shared = (try snapshot_.readSegment(0)).shared;
    shared.lockDeletionShared();
    const Writer = struct {
        shared: *SegmentShared,
        fn run(self: @This()) void {
            self.shared.lockDeletionExclusive();
            self.shared.unlockDeletionExclusive();
        }
    };
    const deletion = std.Thread.spawn(.{}, Writer.run, .{Writer{ .shared = shared }}) catch |err| {
        shared.unlockDeletionShared();
        return err;
    };
    defer deletion.join();
    defer shared.unlockDeletionShared();
    while ((shared.deletion_lock.load(.acquire) & SegmentShared.deletion_writer_bit) == 0) spinOrYield();
    try std.testing.expect((try snapshot_.tryDocNumBitmapForOrdinalMembershipAlloc(a, &harness, .{})) == null);
}

test "SQL text candidate cuts freeze deletions inventory and keys across compaction" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithIds(a, &.{
        .{ .id = "a", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
        .{ .id = "b", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
        .{ .id = "c", .terms = &.{.{ .term = "beta", .freq = 1, .norm = 10 }} },
    });
    defer a.free(bytes);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const filter: query_mod.Filter = .{ .term = .{ .field = "body", .term = "alpha" } };
    const before = try writer.openFilterCursor(a, filter, .{}, .{});
    defer before.deinit();
    try std.testing.expect(try writer.deleteById("a"));
    const after = try writer.openFilterCursor(a, filter, .{}, .{});
    defer after.deinit();
    try writer.addSegment(bytes);
    const ids = try a.alloc(u64, writer.snapshot().segments.len);
    defer a.free(ids);
    for (writer.snapshot().segments, ids) |segment, *id| id.* = segment.id;
    const merged = try segment_mod.mergeSegments(a, &.{ bytes, bytes });
    defer a.free(merged);
    try writer.replaceSegments(ids, 99, merged);
    var page: [8]u32 = undefined;
    const first = try before.nextPage(&page, 1);
    try std.testing.expectEqualSlices(u32, &.{ 0, 1 }, page[0..first.len]);
    try std.testing.expect(first.exhausted);
    const second = try after.nextPage(&page, 1);
    try std.testing.expectEqualSlices(u32, &.{1}, page[0..second.len]);
    try std.testing.expect(second.exhausted);
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    try std.testing.expectEqualStrings("a", try before.key(scratch.allocator(), 0));
    try std.testing.expectEqualStrings("b", try after.key(scratch.allocator(), 1));
}

test "SQL text candidate pages preserve exact filters and sparse nonterminal progress" {
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithIds(a, &.{
        .{ .id = "a", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
        .{ .id = "b", .terms = &.{ .{ .term = "alpha", .freq = 1, .norm = 10 }, .{ .term = "beta", .freq = 1, .norm = 10 } } },
        .{ .id = "c", .terms = &.{.{ .term = "beta", .freq = 1, .norm = 10 }} },
    });
    defer a.free(bytes);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    for (0..17) |_| try writer.addSegment(bytes);
    const alpha: query_mod.Filter = .{ .term = .{ .field = "body", .term = "alpha" } };
    const beta: query_mod.Filter = .{ .term = .{ .field = "body", .term = "beta" } };
    for ([_]query_mod.Filter{
        alpha,                                                beta,                                                                                 .match_all,                                                                           .match_none,
        .{ .prefix = .{ .field = "body", .prefix = "alp" } }, .{ .bool_filter = .{ .must = &.{ alpha, beta }, .should = &.{}, .must_not = &.{} } }, .{ .bool_filter = .{ .must = &.{}, .should = &.{ alpha, beta }, .must_not = &.{} } }, .{ .bool_filter = .{ .must = &.{alpha}, .should = &.{}, .must_not = &.{beta} } },
    }) |filter| {
        const expected = try writer.snapshot().executeFilter(a, filter);
        defer a.free(expected);
        for ([_]usize{ 1, 2, 3, 7, 64 }) |width| {
            const cursor = try writer.openFilterCursor(a, filter, .{}, .{});
            defer cursor.deinit();
            var result: std.ArrayList(u32) = .empty;
            defer result.deinit(a);
            var buffer: [64]u32 = undefined;
            var pulls: usize = 0;
            while (true) {
                const page = try cursor.nextPage(buffer[0..width], 1);
                try std.testing.expect(page.segments_opened <= 1);
                try result.appendSlice(a, buffer[0..page.len]);
                pulls += 1;
                if (page.exhausted) break;
                try std.testing.expect(pulls <= 128);
            }
            try std.testing.expectEqualSlices(u32, expected, result.items);
            try std.testing.expect(cursor.peakMemoryBytes() < 32 * 1024);
        }
    }
}

test "SQL text candidate failures reject budgets cancel and release every partial capture" {
    const Run = struct {
        fn run(a: Allocator) !void {
            const bytes = try buildTestSegmentWithIds(a, &.{
                .{ .id = "a", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
                .{ .id = "b", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
            });
            defer a.free(bytes);
            var writer = try IndexWriter.init(a);
            defer writer.deinit();
            try writer.addSegment(bytes);
            _ = try writer.deleteById("a");
            const cursor = try writer.openFilterCursor(a, .match_all, .{}, .{});
            defer cursor.deinit();
            var buffer: [1]u32 = undefined;
            const page = try cursor.nextPage(&buffer, 1);
            try std.testing.expectEqual(@as(usize, 1), page.len);
            try std.testing.expectEqual(@as(u32, 1), buffer[0]);
        }
    };
    try Run.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Run.run, .{});
    const a = std.testing.allocator;
    const bytes = try buildTestSegmentWithIds(a, &.{.{ .id = "a", .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} }});
    defer a.free(bytes);
    var writer = try IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, writer.openFilterCursor(a, .match_all, .{}, .{ .segments = 0 }));
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, writer.openFilterCursor(a, .match_all, .{}, .{ .memory_bytes = 0 }));
    try std.testing.expectError(error.Timeout, writer.openFilterCursor(a, .match_all, .{ .deadline_ns = 0 }, .{}));
    const cursor = try writer.openFilterCursor(a, .match_all, .{}, .{});
    defer cursor.deinit();
    var buffer: [1]u32 = undefined;
    try std.testing.expectError(error.InvalidTextFilterCursorBudget, cursor.nextPage(&.{}, 1));
    cursor.control.deadline_ns = 0;
    try std.testing.expectError(error.Timeout, cursor.nextPage(&buffer, 1));
    try std.testing.expectError(error.InvalidTextFilterCursorState, cursor.nextPage(&buffer, 1));
}
