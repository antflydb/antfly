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

pub const passage_io = @import("passage_io.zig");
const std = @import("std");
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;
const types = @import("types.zig");
const hbc = @import("hbc.zig");
const bulk_build = @import("bulk_build.zig");
const kmeans = @import("kmeans.zig");
const search_types = @import("search_types.zig");
const search_mod = @import("search.zig");
const search_runtime = @import("search_runtime.zig");
const search_results = @import("search_results.zig");
const hbc_runtime = @import("hbc_runtime.zig");
const posting = @import("posting.zig");
const store = @import("store.zig");
const spfresh_index = @import("spfresh_index.zig");
const proto = @import("antfly_vector").proto;
const quantizer_mod = @import("antfly_vector").quantizer;
const rabitq = @import("antfly_vector").rabitq;
const vec = @import("antfly_vector").vector;

fn debugHitFromApprox(item: search_results.ApproxSearchResult) search_types.DebugHit {
    return .{
        .id = item.vector_id,
        .distance = item.distance,
        .error_bound = item.error_bound,
        .lower_bound = item.distance - item.error_bound,
        .upper_bound = item.distance + item.error_bound,
    };
}

fn debugPairFromApprox(left: search_results.ApproxSearchResult, right: search_results.ApproxSearchResult) search_types.DebugPair {
    const left_hit = debugHitFromApprox(left);
    const right_hit = debugHitFromApprox(right);
    const interval_gap = right_hit.lower_bound - left_hit.upper_bound;
    return .{
        .left = left_hit,
        .right = right_hit,
        .distance_gap = right.distance - left.distance,
        .interval_gap = interval_gap,
        .overlaps = interval_gap <= 0,
    };
}

fn approxLowerBound(item: search_results.ApproxSearchResult) f32 {
    return item.distance - item.error_bound;
}

fn approxUpperBound(item: search_results.ApproxSearchResult) f32 {
    return item.distance + item.error_bound;
}

fn approxIntervalsOverlap(a: search_results.ApproxSearchResult, b: search_results.ApproxSearchResult) bool {
    return approxLowerBound(a) <= approxUpperBound(b) and approxLowerBound(b) <= approxUpperBound(a);
}

pub const BuiltBulkNode = struct {
    node_id: u64,
    centroid: []f32,
    range: ?types.NodeSplitRange,
    level: u16,
    member_count: usize,
    covering_radius: f32,

    pub fn deinit(self: *BuiltBulkNode, alloc: Allocator) void {
        alloc.free(self.centroid);
        if (self.range) |*range| range.deinit(alloc);
        self.* = undefined;
    }
};

pub const LeafKeyEntry = struct {
    index: usize,
    member_id: u64,
    key: []const u8,
};

const FixedKeyLookup = search_runtime.RerankLookup;

pub const SplitResult = struct {
    c1: []f32,
    g1: []u64,
    c2: []f32,
    g2: []u64,
};

const BulkRecursiveScratch = struct {
    assignments: []u8,
    distances: []f32,
    offsets: []usize,
    partitioned_indexes: []usize,
};

const BulkHierarchicalKmeansScratch = struct {
    points: []kmeans.Point,
    assignments: []usize,
    distances: []f32,
    counts: []usize,
    centroids: []f32,
    next_centroids: []f32,
    entries: []kmeans.Entry,
    partitioned_indexes: []usize,
};

fn txnSupportsGetManySorted(comptime Txn: type) bool {
    return switch (@typeInfo(Txn)) {
        .pointer => |ptr| @hasDecl(ptr.child, "getManySorted"),
        else => @hasDecl(Txn, "getManySorted"),
    };
}

pub fn getNamespacedManySorted(
    self: anytype,
    txn: anytype,
    comptime namespace: store.Namespace,
    keys: []const []const u8,
    values: []?[]const u8,
) !void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "getNamespacedManySorted")) {
        return try self.getNamespacedManySorted(txn, namespace, keys, values);
    }
    return try txn.getManySorted(namespace, keys, values);
}

fn indexHasExternalVectorLoader(self: anytype) bool {
    const Self = @TypeOf(self);
    const Index = switch (@typeInfo(Self)) {
        .pointer => |ptr| ptr.child,
        else => Self,
    };
    if (comptime @hasDecl(Index, "hasExternalVectorLoader")) return self.hasExternalVectorLoader();
    return false;
}

fn recordKmeansRunStats(self: anytype, stats: kmeans.RunStats) void {
    const Self = @TypeOf(self);
    const Index = switch (@typeInfo(Self)) {
        .pointer => |ptr| ptr.child,
        else => Self,
    };
    if (comptime !@hasField(Index, "write_profile")) return;

    self.write_profile.kmeans_assignment_calls += stats.assignment_calls;
    self.write_profile.kmeans_assignment_cpu_calls += stats.assignment_cpu_calls;
    self.write_profile.kmeans_assignment_metal_calls += stats.assignment_metal_calls;
    self.write_profile.kmeans_assignment_points_total += stats.assignment_points_total;
    self.write_profile.kmeans_assignment_ns += stats.assignment_ns;
    self.write_profile.kmeans_assignment_cpu_ns += stats.assignment_cpu_ns;
    self.write_profile.kmeans_assignment_metal_ns += stats.assignment_metal_ns;
    self.write_profile.kmeans_update_calls += stats.update_calls;
    self.write_profile.kmeans_update_cpu_calls += stats.update_cpu_calls;
    self.write_profile.kmeans_update_metal_calls += stats.update_metal_calls;
    self.write_profile.kmeans_update_ns += stats.update_ns;
    self.write_profile.kmeans_update_cpu_ns += stats.update_cpu_ns;
    self.write_profile.kmeans_update_metal_ns += stats.update_metal_ns;
}

fn childType(comptime T: type) type {
    return switch (@typeInfo(T)) {
        .pointer => |ptr| ptr.child,
        else => T,
    };
}

pub fn CachedNodeReadHandle(comptime T: type) type {
    const Index = childType(T);
    const Borrowed = if (comptime @hasDecl(Index, "BorrowedNode")) Index.BorrowedNode else void;
    return union(enum) {
        borrowed: Borrowed,
        owned: types.Node,

        pub fn ptr(self: *const @This()) *const types.Node {
            return switch (self.*) {
                .borrowed => |*lease| if (Borrowed == void) unreachable else lease.ptr(),
                .owned => |*node| node,
            };
        }

        pub fn deinit(self: *@This(), alloc: Allocator) void {
            switch (self.*) {
                .borrowed => |*lease| {
                    if (Borrowed != void) lease.deinit();
                },
                .owned => |*node| node.deinit(alloc),
            }
            self.* = undefined;
        }
    };
}

pub fn CachedQuantizedReadHandle(comptime T: type) type {
    const Index = childType(T);
    const Borrowed = if (comptime @hasDecl(Index, "BorrowedQuantized")) Index.BorrowedQuantized else void;
    return union(enum) {
        borrowed: Borrowed,
        /// The value object is request-owned while all of its slices borrow
        /// from the immutable generation pinned by the surrounding read txn.
        /// It must therefore never run the protobuf-owned deinitializer.
        native_borrowed: hbc_runtime.QuantizedSet,
        owned: hbc_runtime.QuantizedSet,

        pub fn ptr(self: *const @This()) *const hbc_runtime.QuantizedSet {
            return switch (self.*) {
                .borrowed => |*lease| if (Borrowed == void) unreachable else lease.ptr(),
                .native_borrowed => |*qs| qs,
                .owned => |*qs| qs,
            };
        }

        pub fn deinit(self: *@This(), alloc: Allocator) void {
            switch (self.*) {
                .borrowed => |*lease| {
                    if (Borrowed != void) lease.deinit();
                },
                .native_borrowed => {},
                .owned => |*qs| qs.deinit(alloc),
            }
            self.* = undefined;
        }
    };
}

fn CachedVectorReadHandle(comptime T: type) type {
    const Index = childType(T);
    const Borrowed = if (comptime @hasDecl(Index, "BorrowedVector")) Index.BorrowedVector else void;
    return union(enum) {
        borrowed: Borrowed,

        fn view(self: *const @This()) []const f32 {
            return switch (self.*) {
                .borrowed => |*lease| if (Borrowed == void) unreachable else lease.view(),
            };
        }

        pub fn deinit(self: *@This()) void {
            switch (self.*) {
                .borrowed => |*lease| {
                    if (Borrowed != void) lease.deinit();
                },
            }
            self.* = undefined;
        }
    };
}

fn CachedMetadataReadHandle(comptime T: type) type {
    const Index = childType(T);
    const Borrowed = if (comptime @hasDecl(Index, "BorrowedMetadata")) Index.BorrowedMetadata else void;
    return union(enum) {
        borrowed: Borrowed,

        fn view(self: *const @This()) []const u8 {
            return switch (self.*) {
                .borrowed => |*lease| if (Borrowed == void) unreachable else lease.view(),
            };
        }

        pub fn deinit(self: *@This()) void {
            switch (self.*) {
                .borrowed => |*lease| {
                    if (Borrowed != void) lease.deinit();
                },
            }
            self.* = undefined;
        }
    };
}

fn borrowCachedNodeHandle(self: anytype, node_id: u64) !?CachedNodeReadHandle(@TypeOf(self)) {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "borrowCachedNode")) {
        if (self.borrowCachedNode(node_id)) |borrowed| return .{ .borrowed = borrowed };
        return null;
    }
    if (try self.getCachedNodeClone(node_id)) |cached| return .{ .owned = cached };
    return null;
}

// Check on both sides of a retained borrow. A publisher may replace a cache
// entry between the first epoch observation and acquiring its cache lock.
// Old MVCC readers must use their leased storage instead of a current cache.
fn searchCacheUsableForTxn(self: anytype, txn: anytype) bool {
    const Index = comptime childType(@TypeOf(self));
    const Txn = comptime childType(@TypeOf(txn));
    if (comptime @hasDecl(Index, "beginSearchCacheFill") and @hasField(Txn, "cache_fill_epoch")) {
        const expected = txn.cache_fill_epoch orelse return false;
        return self.beginSearchCacheFill() == expected;
    }
    return true;
}

fn borrowSearchCachedNodeHandle(self: anytype, txn: anytype, node_id: u64) !?CachedNodeReadHandle(@TypeOf(self)) {
    if (!searchCacheUsableForTxn(self, txn)) return null;
    const Index = comptime childType(@TypeOf(self));
    var cached: CachedNodeReadHandle(@TypeOf(self)) = if (comptime @hasDecl(Index, "borrowCachedNodeForSearch"))
        .{ .borrowed = self.borrowCachedNodeForSearch(node_id) orelse return null }
    else
        (try borrowCachedNodeHandle(self, node_id)) orelse return null;
    if (searchCacheUsableForTxn(self, txn)) return cached;
    cached.deinit(self.alloc);
    return null;
}

pub fn loadSearchNodeFromStorage(self: anytype, txn: anytype, node_id: u64) !types.Node {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "loadSearchNodeFromStorage")) {
        return try self.loadSearchNodeFromStorage(txn, node_id);
    }
    return try self.loadNodeFromStorage(txn, node_id);
}

test "search cache publication during borrow releases the newer entry" {
    const Index = struct {
        const Self = @This();
        alloc: Allocator,
        epoch: u64 = 0,
        publish_during_borrow: bool = true,
        releases: usize = 0,
        pub const BorrowedNode = struct {
            owner: *Self,
            pub fn deinit(self: *@This()) void {
                self.owner.releases += 1;
            }
        };
        pub fn beginSearchCacheFill(self: *@This()) ?u64 {
            return self.epoch;
        }
        pub fn borrowCachedNodeForSearch(self: *@This(), _: u64) ?BorrowedNode {
            if (self.publish_during_borrow) self.epoch += 2;
            return .{ .owner = self };
        }
    };
    var index: Index = .{ .alloc = std.testing.allocator };
    var txn = struct { cache_fill_epoch: ?u64 = 0 }{};
    try std.testing.expect((try borrowSearchCachedNodeHandle(&index, &txn, 1)) == null);
    try std.testing.expectEqual(@as(usize, 1), index.releases);
    txn.cache_fill_epoch = index.epoch;
    index.publish_during_borrow = false;
    var current = (try borrowSearchCachedNodeHandle(&index, &txn, 1)).?;
    current.deinit(index.alloc);
    try std.testing.expectEqual(@as(usize, 2), index.releases);
}

const SearchCacheFill = struct {
    guarded: bool,
    epoch: ?u64,
};

fn searchCacheFillForTxn(self: anytype, txn: anytype) SearchCacheFill {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "beginSearchCacheFill")) {
        const Txn = comptime childType(@TypeOf(txn));
        if (comptime @hasField(Txn, "cache_fill_epoch")) {
            return .{ .guarded = true, .epoch = txn.cache_fill_epoch };
        }
        // A miss-time epoch is insufficient: the transaction may already be
        // an old MVCC snapshot after a writer completed. Fail closed unless the
        // adapter bound the epoch to transaction creation.
        return .{ .guarded = true, .epoch = null };
    }
    return .{ .guarded = false, .epoch = null };
}

fn cacheSearchNodeAfterLoad(self: anytype, node: *const types.Node, fill: SearchCacheFill) !void {
    const Index = comptime childType(@TypeOf(self));
    if (fill.guarded) {
        const epoch = fill.epoch orelse return;
        if (comptime @hasDecl(Index, "cacheSearchNodeIfFillCurrent")) {
            try self.cacheSearchNodeIfFillCurrent(node, epoch);
        }
        return;
    }
    if (comptime @hasDecl(Index, "cacheSearchNode")) {
        try self.cacheSearchNode(node);
    } else {
        try self.cacheNode(node);
    }
}

fn cacheQuantizedAfterLoad(self: anytype, node_id: u64, qs: *const hbc_runtime.QuantizedSet, fill: SearchCacheFill) !void {
    const Index = comptime childType(@TypeOf(self));
    if (fill.guarded) {
        const epoch = fill.epoch orelse return;
        if (comptime @hasDecl(Index, "cacheQuantizedIfFillCurrent")) {
            try self.cacheQuantizedIfFillCurrent(node_id, qs, epoch);
        }
        return;
    }
    try self.cacheQuantized(node_id, qs);
}

fn cacheMetadataAfterLoad(self: anytype, vector_id: u64, metadata: []const u8, fill: SearchCacheFill) ![]const u8 {
    const Index = comptime childType(@TypeOf(self));
    if (fill.guarded) {
        const epoch = fill.epoch orelse return metadata;
        if (comptime @hasDecl(Index, "cacheMetadataIfFillCurrent")) {
            return try self.cacheMetadataIfFillCurrent(vector_id, metadata, epoch);
        }
        return metadata;
    }
    return try self.cacheMetadata(vector_id, metadata);
}

fn borrowCachedVectorHandle(self: anytype, txn: anytype, vector_id: u64) ?CachedVectorReadHandle(@TypeOf(self)) {
    if (!searchCacheUsableForTxn(self, txn)) return null;
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "borrowCachedVector")) {
        var cached: CachedVectorReadHandle(@TypeOf(self)) = .{ .borrowed = self.borrowCachedVector(vector_id) orelse return null };
        if (searchCacheUsableForTxn(self, txn)) return cached;
        cached.deinit();
    }
    return null;
}

const VectorCacheFill = struct {
    guarded: bool,
    epoch: ?u64,
};

fn beginVectorCacheFillIfSupported(self: anytype, txn: anytype, vector_id: u64) VectorCacheFill {
    if (!searchCacheUsableForTxn(self, txn)) return .{ .guarded = true, .epoch = null };
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "beginVectorCacheFill")) {
        return .{ .guarded = true, .epoch = self.beginVectorCacheFill(vector_id) };
    }
    return .{ .guarded = false, .epoch = null };
}

fn cacheVectorAfterLoad(self: anytype, txn: anytype, vector_id: u64, vector: []const f32, fill: VectorCacheFill) ![]const f32 {
    if (!searchCacheUsableForTxn(self, txn)) return vector;
    const Index = comptime childType(@TypeOf(self));
    if (fill.guarded) {
        const epoch = fill.epoch orelse return vector;
        if (comptime @hasDecl(Index, "cacheVectorIfFillCurrent")) {
            return try self.cacheVectorIfFillCurrent(vector_id, vector, epoch);
        }
        return vector;
    }
    return try self.cacheVector(vector_id, vector);
}

fn abortVectorCacheMutationsIfSupported(self: anytype) void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "abortVectorCacheMutations")) self.abortVectorCacheMutations();
}

fn seedRetainedVectorsAfterCommit(self: anytype, items: []const hbc_runtime.BatchInsertItem, options: anytype) void {
    const Options = @TypeOf(options);
    if (comptime !@hasField(Options, "skip_vector_store")) return;
    if (!options.skip_vector_store) return;
    // Skip-store embeddings are authoritative in the caller's LSM. Cache
    // them only after the index transaction publishes, never from its
    // uncommitted mutation window.
    for (items) |item| _ = self.cacheVector(item.vector_id, item.vector) catch {};
}

fn shouldSeedRetainedVectorCacheOnSkipStore(self: anytype) bool {
    const Index = switch (@typeInfo(@TypeOf(self))) {
        .pointer => |ptr| ptr.child,
        else => @TypeOf(self),
    };
    if (comptime @hasField(Index, "retained_vector_cache_enabled")) {
        if (!self.retained_vector_cache_enabled) return false;
    }
    if (comptime @hasField(Index, "bypass_external_vector_cache")) {
        return !self.bypass_external_vector_cache;
    }
    return true;
}

fn borrowCachedMetadataHandle(self: anytype, txn: anytype, vector_id: u64) ?CachedMetadataReadHandle(@TypeOf(self)) {
    if (!searchCacheUsableForTxn(self, txn)) return null;
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "borrowCachedMetadata")) {
        var cached: CachedMetadataReadHandle(@TypeOf(self)) = .{ .borrowed = self.borrowCachedMetadata(vector_id) orelse return null };
        if (searchCacheUsableForTxn(self, txn)) return cached;
        cached.deinit();
    }
    return null;
}

pub fn txnUsesImmutableGeneration(self: anytype, txn: anytype) bool {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "txnUsesImmutableGeneration")) {
        return self.txnUsesImmutableGeneration(txn);
    }
    return false;
}

pub fn loadNodeReadHandleProfiled(
    self: anytype,
    txn: anytype,
    node_id: u64,
    profile: *search_types.SearchProfile,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !CachedNodeReadHandle(@TypeOf(self)) {
    return loadNodeReadHandleProfiledWithCachePolicy(self, txn, node_id, profile, true, now_fn, elapsed_fn);
}

fn loadNodeReadHandleProfiledWithCachePolicy(
    self: anytype,
    txn: anytype,
    node_id: u64,
    profile: *search_types.SearchProfile,
    comptime use_cache: bool,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !CachedNodeReadHandle(@TypeOf(self)) {
    const lookup_start = now_fn();
    if (use_cache) {
        if (try borrowSearchCachedNodeHandle(self, txn, node_id)) |cached| {
            profile.node_cache_lookup_ns += elapsed_fn(lookup_start);
            return cached;
        }
    }
    profile.node_cache_lookup_ns += elapsed_fn(lookup_start);

    const start = now_fn();
    const fill = if (use_cache) searchCacheFillForTxn(self, txn) else SearchCacheFill{ .guarded = false, .epoch = null };
    var loaded = try loadSearchNodeFromStorage(self, txn, node_id);
    errdefer loaded.deinit(self.alloc);
    if (use_cache) try cacheSearchNodeAfterLoad(self, &loaded, fill);
    profile.node_cache_miss_ns += elapsed_fn(start);
    profile.node_cache_misses += 1;
    return .{ .owned = loaded };
}

pub fn loadNodeReadHandle(
    self: anytype,
    txn: anytype,
    node_id: u64,
) !CachedNodeReadHandle(@TypeOf(self)) {
    return loadNodeReadHandleWithCachePolicy(self, txn, node_id, true);
}

fn loadNodeReadHandleWithCachePolicy(
    self: anytype,
    txn: anytype,
    node_id: u64,
    comptime use_cache: bool,
) !CachedNodeReadHandle(@TypeOf(self)) {
    if (use_cache) {
        if (try borrowSearchCachedNodeHandle(self, txn, node_id)) |cached| return cached;
    }

    const fill = if (use_cache) searchCacheFillForTxn(self, txn) else SearchCacheFill{ .guarded = false, .epoch = null };
    var loaded = try loadSearchNodeFromStorage(self, txn, node_id);
    errdefer loaded.deinit(self.alloc);
    if (use_cache) try cacheSearchNodeAfterLoad(self, &loaded, fill);
    return .{ .owned = loaded };
}

pub fn loadMutationNodeReadHandle(
    self: anytype,
    txn: anytype,
    node_id: u64,
) !CachedNodeReadHandle(@TypeOf(self)) {
    // Mutation routing must see nodes staged by earlier writes in the active
    // publication session. The search helper intentionally bypasses those
    // caches while a session is open so public queries remain on committed
    // state; using it here turns every routed child into an LSM point read.
    if (try borrowCachedNodeHandle(self, node_id)) |cached| return cached;

    var loaded = try self.loadNodeFromStorage(txn, node_id);
    errdefer loaded.deinit(self.alloc);
    try self.cacheNode(&loaded);
    return .{ .owned = loaded };
}

fn loadNativeQuantizedReadView(
    self: anytype,
    txn: anytype,
    node_id: u64,
    is_root: bool,
    expected_count: usize,
) !?hbc_runtime.QuantizedSet {
    const Index = comptime childType(@TypeOf(self));
    if (comptime !@hasDecl(Index, "loadNativeQuantizedView")) return null;
    return self.loadNativeQuantizedView(txn, node_id, is_root, expected_count) catch |err| {
        // Deferred batch maintenance may intentionally leave a quantized
        // payload behind its posting membership. Read handles have always
        // treated that as an unavailable acceleration and fallen back to
        // exact vectors; the native borrowed fast path must preserve the same
        // contract as decoded and cached payloads.
        if (err == error.Corrupted) return null;
        return err;
    };
}

fn loadNativeLeafScanForProbe(self: anytype, txn: anytype, probe: search_types.FlatCentroidProbe, profile: *search_types.SearchProfile) !?hbc_runtime.NativeLeafScanView {
    if (comptime @hasDecl(childType(@TypeOf(self)), "loadNativeLeafScanViewFromHandle")) {
        if (probe.native_scan_resolved) {
            const handle = probe.native_scan_handle orelse return try loadNativeLeafScanReadView(self, txn, probe.posting_id, profile);
            var hint = if (comptime @hasDecl(childType(@TypeOf(self)), "adviseNativeLeafProbe"))
                self.adviseNativeLeafProbe(txn, probe)
            else
                @as(@import("mapped_checksum_read.zig").Hint, .{});
            defer hint.release();
            if (hint.bytes != 0) {
                profile.native_adjacent_leaf_hints += 1;
                profile.native_adjacent_leaf_hint_bytes +|= hint.bytes;
            }
            const loaded = if (comptime @hasDecl(childType(@TypeOf(self)), "loadPlannedLeafScanView"))
                self.loadPlannedLeafScanView(txn, probe.posting_id, handle, probe.refill_checked)
            else
                self.loadNativeLeafScanViewFromHandle(txn, probe.posting_id, handle);
            return loaded catch |err| {
                if (err == error.Corrupted) {
                    profile.native_leaf_misses.getPtr(.invalid).* += 1;
                    return null;
                }
                return err;
            };
        }
    }
    return try loadNativeLeafScanReadView(self, txn, probe.posting_id, profile);
}

fn admitAndLoadTreeLeafScan(
    self: anytype,
    txn: anytype,
    admission: anytype,
    posting_id: u64,
    req: search_types.SearchRequest,
    profile: *search_types.SearchProfile,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) !?hbc_runtime.NativeLeafScanView {
    var probe = search_types.FlatCentroidProbe{ .posting_id = posting_id, .distance = 0, .error_bound = 0 };
    if (comptime @hasDecl(childType(@TypeOf(self)), "admitTreeLeafScan")) {
        const start = now_fn_u64();
        try self.admitTreeLeafScan(admission, txn, &probe, req);
        profile.scan_admission_wait_ns += elapsed_fn_u64(start);
        self.noteSearchAdmissionProfile(admission, profile);
    }
    const lookup_start = now_fn_u64();
    defer profile.native_leaf_lookup_ns += elapsed_fn_u64(lookup_start);
    return loadNativeLeafScanForProbe(self, txn, probe, profile);
}

pub fn finishCandidateScan(self: anytype, admission: anytype, req: search_types.SearchRequest, profile: *search_types.SearchProfile, now: fn () u64, elapsed: fn (u64) u64) !void {
    if (comptime @hasDecl(childType(@TypeOf(self)), "finishCandidateScan")) {
        const start = now();
        try self.finishCandidateScan(admission, req);
        profile.rerank_admission_wait_ns += elapsed(start);
    }
}

fn loadNativeLeafScanReadView(
    self: anytype,
    txn: anytype,
    node_id: u64,
    profile: *search_types.SearchProfile,
) !?hbc_runtime.NativeLeafScanView {
    const Index = comptime childType(@TypeOf(self));
    var reason: search_types.NativeLeafMiss = .ineligible;
    const view = (if (comptime @hasDecl(Index, "loadNativeSearchLeaf"))
        self.loadNativeSearchLeaf(txn, node_id, &reason)
    else if (comptime @hasDecl(Index, "loadNativeLeafScanViewDiagnosed"))
        self.loadNativeLeafScanViewDiagnosed(txn, node_id, &reason)
    else if (comptime @hasDecl(Index, "loadNativeLeafScanView"))
        self.loadNativeLeafScanView(txn, node_id)
    else {
        profile.native_leaf_misses.getPtr(.ineligible).* += 1;
        return null;
    }) catch |err| {
        // A stale or structurally inconsistent acceleration must preserve the
        // established packed-node path. Complete-snapshot validation still
        // checks the authoritative membership/assignment relation there.
        if (err == error.Corrupted) {
            profile.native_leaf_misses.getPtr(.invalid).* += 1;
            return null;
        }
        return err;
    };
    if (view == null) profile.native_leaf_misses.getPtr(reason).* += 1;
    return view;
}

pub fn loadQuantizedReadHandleProfiled(
    self: anytype,
    txn: anytype,
    node_id: u64,
    is_root: bool,
    expected_count: usize,
    profile: *search_types.SearchProfile,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
    is_not_found: fn (anyerror) bool,
) !?CachedQuantizedReadHandle(@TypeOf(self)) {
    return loadQuantizedReadHandleProfiledWithCachePolicy(
        self,
        txn,
        node_id,
        is_root,
        expected_count,
        profile,
        true,
        now_fn,
        elapsed_fn,
        is_not_found,
    );
}

fn borrowSearchCachedQuantizedHandle(self: anytype, txn: anytype, node_id: u64) !?CachedQuantizedReadHandle(@TypeOf(self)) {
    if (!searchCacheUsableForTxn(self, txn)) return null;
    const Index = comptime childType(@TypeOf(self));
    var cached: CachedQuantizedReadHandle(@TypeOf(self)) = if (comptime @hasDecl(Index, "borrowCachedQuantized"))
        .{ .borrowed = self.borrowCachedQuantized(node_id) orelse return null }
    else
        .{ .owned = (try self.getCachedQuantizedClone(node_id)) orelse return null };
    if (searchCacheUsableForTxn(self, txn)) return cached;
    cached.deinit(self.alloc);
    return null;
}

fn loadQuantizedReadHandleProfiledWithCachePolicy(
    self: anytype,
    txn: anytype,
    node_id: u64,
    is_root: bool,
    expected_count: usize,
    profile: *search_types.SearchProfile,
    comptime use_cache: bool,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
    is_not_found: fn (anyerror) bool,
) !?CachedQuantizedReadHandle(@TypeOf(self)) {
    const lookup_start = now_fn();
    if (try loadNativeQuantizedReadView(self, txn, node_id, is_root, expected_count)) |native| {
        profile.quantized_cache_lookup_ns += elapsed_fn(lookup_start);
        return .{ .native_borrowed = native };
    }
    if (use_cache) {
        if (try borrowSearchCachedQuantizedHandle(self, txn, node_id)) |cached| {
            var handle = cached;
            validateQuantizedSet(self, handle.ptr(), expected_count) catch {
                handle.deinit(self.alloc);
                self.invalidateQuantizedCache(node_id);
                return null;
            };
            profile.quantized_cache_lookup_ns += elapsed_fn(lookup_start);
            return handle;
        }
    }
    profile.quantized_cache_lookup_ns += elapsed_fn(lookup_start);

    const start = now_fn();
    const fill = if (use_cache) searchCacheFillForTxn(self, txn) else SearchCacheFill{ .guarded = false, .epoch = null };
    const decoded = loadQuantized(self, txn, node_id, is_root, expected_count, is_not_found) catch |err| {
        if (is_not_found(err) or err == error.Corrupted) return null;
        return err;
    };
    profile.quantized_cache_miss_ns += elapsed_fn(start);
    profile.quantized_cache_misses += 1;
    if (use_cache and self.cache_enabled) {
        cacheQuantizedAfterLoad(self, node_id, &decoded, fill) catch {};
    }
    return .{ .owned = decoded };
}

pub fn loadQuantizedReadHandle(
    self: anytype,
    txn: anytype,
    node_id: u64,
    is_root: bool,
    expected_count: usize,
    is_not_found: fn (anyerror) bool,
) !?CachedQuantizedReadHandle(@TypeOf(self)) {
    if (try loadNativeQuantizedReadView(self, txn, node_id, is_root, expected_count)) |native| {
        return .{ .native_borrowed = native };
    }
    if (try borrowSearchCachedQuantizedHandle(self, txn, node_id)) |cached| {
        var handle = cached;
        validateQuantizedSet(self, handle.ptr(), expected_count) catch {
            handle.deinit(self.alloc);
            self.invalidateQuantizedCache(node_id);
            return null;
        };
        return handle;
    }

    const fill = searchCacheFillForTxn(self, txn);
    const decoded = loadQuantized(self, txn, node_id, is_root, expected_count, is_not_found) catch |err| {
        if (is_not_found(err) or err == error.Corrupted) return null;
        return err;
    };
    if (self.cache_enabled) {
        cacheQuantizedAfterLoad(self, node_id, &decoded, fill) catch {};
    }
    return .{ .owned = decoded };
}

/// Return an independently owned quantized value for mutation paths. Cached
/// entries are immutable while published: writers clone, modify, persist, and
/// replace them instead of retaining a lease and racing readers in place.
fn loadQuantizedOwned(
    self: anytype,
    txn: anytype,
    node_id: u64,
    is_root: bool,
    expected_count: usize,
    is_not_found: fn (anyerror) bool,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !?hbc_runtime.QuantizedSet {
    const started = now_fn();
    defer self.write_profile.quantized_append_load_ns += elapsed_fn(started);
    if (try self.getCachedQuantizedClone(node_id)) |cached_value| {
        var cached = cached_value;
        validateQuantizedSet(self, &cached, expected_count) catch {
            cached.deinit(self.alloc);
            self.invalidateQuantizedCache(node_id);
            return loadQuantized(self, txn, node_id, is_root, expected_count, is_not_found) catch |err| {
                if (is_not_found(err) or err == error.Corrupted) return null;
                return err;
            };
        };
        return cached;
    }

    return loadQuantized(self, txn, node_id, is_root, expected_count, is_not_found) catch |err| {
        if (is_not_found(err) or err == error.Corrupted) return null;
        return err;
    };
}

pub fn recordDeferredQuantizedNode(self: anytype, node_id: u64) !void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "recordDeferredQuantizedNode")) {
        try self.recordDeferredQuantizedNode(node_id);
    }
}

pub fn clearDeferredQuantizedNode(self: anytype, node_id: u64) void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "clearDeferredQuantizedNode")) {
        self.clearDeferredQuantizedNode(node_id);
    }
}

pub fn rebuildDeferredQuantizedNodes(self: anytype, txn: anytype, options: hbc_runtime.BatchInsertOptions) !bool {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "rebuildDeferredQuantizedNodesWithOptions")) {
        try self.rebuildDeferredQuantizedNodesWithOptions(txn, options);
        return true;
    }
    if (comptime @hasDecl(Index, "rebuildDeferredQuantizedNodes")) {
        try self.rebuildDeferredQuantizedNodes(txn);
        return true;
    }
    return false;
}

fn deferLeafSplitToBatchFinish(options: hbc_runtime.BatchInsertOptions) bool {
    return options.defer_leaf_splits_to_batch_finish;
}

fn suppressQuantizedPayloadPersist(options: anytype) bool {
    const Options = @TypeOf(options);
    if (@hasField(Options, "suppress_quantized_payload_persist")) {
        return @field(options, "suppress_quantized_payload_persist");
    }
    return false;
}

fn shouldDeferOversizedLeafSplit(self: anytype, leaf: *const types.Node, options: hbc_runtime.BatchInsertOptions) bool {
    if (!leaf.is_leaf or leaf.members.len <= self.config.leaf_size) return false;
    return deferLeafSplitToBatchFinish(options) or shouldDeferLeafSplitToBulkFinish(self, options);
}

fn normalizeDeferredOversizedLeavesForBatchFinish(self: anytype, txn: anytype, options: hbc_runtime.BatchInsertOptions) !bool {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "normalizeDeferredOversizedLeavesForBatchFinishTxn")) {
        try self.normalizeDeferredOversizedLeavesForBatchFinishTxn(txn, options);
        return true;
    }
    return false;
}

fn publishDeferredNodeKeysForBatchFinish(self: anytype, txn: anytype, options: hbc_runtime.BatchInsertOptions) !void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "publishDeferredNodeKeysForBatchFinishTxn")) {
        try self.publishDeferredNodeKeysForBatchFinishTxn(txn, options);
    }
}

fn batchVectorLookup(options: anytype) ?hbc_runtime.BatchVectorLookup {
    const Options = @TypeOf(options);
    if (comptime @hasField(Options, "batch_vectors")) return options.batch_vectors;
    return null;
}

fn getBatchVectorViewOrScratch(self: anytype, txn: anytype, vector_id: u64, scratch: []f32, options: anytype) ![]const f32 {
    if (batchVectorLookup(options)) |lookup| {
        if (lookup.get(vector_id)) |vector| {
            if (vector.len > scratch.len) return error.BufferTooSmall;
            return vector;
        }
    }
    return try self.getVectorViewOrScratch(txn, vector_id, scratch);
}

fn getBatchVectorScratch(self: anytype, txn: anytype, vector_id: u64, scratch: []f32, options: anytype) ![]const f32 {
    if (batchVectorLookup(options)) |lookup| {
        if (lookup.get(vector_id)) |vector| {
            if (vector.len > scratch.len) return error.BufferTooSmall;
            return vector;
        }
    }
    return try self.getVectorScratch(txn, vector_id, scratch);
}

fn splitWorkspaceContains(self: anytype, vector_id: u64) bool {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "bulkSplitVectorWorkspaceContains")) {
        return self.bulkSplitVectorWorkspaceContains(vector_id);
    }
    return false;
}

fn loadSplitWorkspaceVector(self: anytype, vector_id: u64, out: []f32) bool {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "bulkSplitVectorWorkspaceLookup")) {
        return self.bulkSplitVectorWorkspaceLookup(vector_id, out);
    }
    return false;
}

fn noteSplitWorkspaceLeafPayloadCoverage(self: anytype, member_ids: []const u64) void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "noteBulkSplitLeafPayloadCoverage")) {
        self.noteBulkSplitLeafPayloadCoverage(member_ids);
    }
}

fn copyNonQuantizedLeafPayloadPrefix(
    self: anytype,
    txn: anytype,
    leaf_id: u64,
    leaf_member_count: usize,
    vectors: []f32,
) !?usize {
    const Copier = struct {
        fn copy(index: anytype, set: *const proto.NonQuantizedVectorSet, max_count: usize, out: []f32) ?usize {
            const set_dims: usize = @intCast(set.vectors.dims);
            const count: usize = @intCast(set.vectors.count);
            const floats = std.math.mul(usize, count, set_dims) catch return null;
            if (set_dims != index.config.dims or count > max_count or
                set.vectors.data.len != floats or out.len < floats) return null;
            @memcpy(out[0..floats], set.vectors.data);
            return count;
        }
    };

    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "borrowCachedQuantized")) {
        if (self.borrowCachedQuantized(leaf_id)) |borrowed| {
            var handle = borrowed;
            defer handle.deinit();
            switch (handle.ptr().*) {
                .nonquant => |*set| if (Copier.copy(self, set, leaf_member_count, vectors)) |count| return count,
                .rabit => {},
            }
        }
    } else if (comptime @hasDecl(Index, "getCachedQuantizedPtr")) {
        if (self.getCachedQuantizedPtr(leaf_id)) |cached| switch (cached.*) {
            .nonquant => |*set| if (Copier.copy(self, set, leaf_member_count, vectors)) |count| return count,
            .rabit => {},
        };
    }

    var key_buf: [10]u8 = undefined;
    const encoded = self.getNamespaced(txn, .quant, hbc.encodeQuantKey(&key_buf, leaf_id)) catch return null;
    // Native quantized rows are not a nonquantized protobuf, even when a
    // split is trying the cached-prefix optimization. Dispatch the format
    // before decoding; the exact source-vector loader handles this case.
    if (@import("posting_row_delta.zig").isManifest(encoded)) return null;
    var decoded = proto.NonQuantizedVectorSet.decode(self.alloc, encoded) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return null,
    };
    defer decoded.deinit(self.alloc);
    return Copier.copy(self, &decoded, leaf_member_count, vectors);
}

/// Reconstruct an append-only oversized leaf from its last durable nonquant
/// payload plus the vectors owned by the current mutation session. Leaf members
/// are append ordered, so an all-delta suffix identifies the exact boundary
/// covered by the old payload. This keeps tree mutation on HBC-native data and
/// avoids fetching every old leaf member from the primary document LSM merely
/// to split the leaf. Any ambiguous ordering or stale/missing payload falls
/// back to the ordinary exact-vector loader.
fn loadAppendedLeafVectorsFromNonQuantizedPayload(
    self: anytype,
    txn: anytype,
    leaf: *const types.Node,
    vectors: []f32,
    options: anytype,
) !bool {
    // Inspect the payload that belongs to the pre-mutation leaf. The enlarged
    // leaf can cross the RaBit threshold even though its durable predecessor
    // still has the exact nonquantized prefix needed for this split.
    if (!self.config.use_quantization or !leaf.is_leaf) return false;
    const lookup = batchVectorLookup(options);
    const dims: usize = @intCast(self.config.dims);
    if (vectors.len < leaf.members.len * dims or leaf.members.len == 0) return false;

    var suffix_start = leaf.members.len;
    while (suffix_start > 0) {
        const member_id = leaf.members[suffix_start - 1];
        const in_current_batch = if (lookup) |batch| batch.get(member_id) != null else false;
        if (!in_current_batch and !splitWorkspaceContains(self, member_id)) break;
        suffix_start -= 1;
    }
    if (suffix_start == leaf.members.len) return false;

    const persisted_count = try copyNonQuantizedLeafPayloadPrefix(
        self,
        txn,
        leaf.id,
        leaf.members.len,
        vectors,
    ) orelse return false;
    if (suffix_start > persisted_count) return false;

    // A current-batch member inside the persisted prefix means this is an
    // update/replacement rather than a pure append. The adapter clears its
    // persistent split delta before any batch that is not known-new.
    for (leaf.members[0..persisted_count]) |member_id| {
        const in_current_batch = if (lookup) |batch| batch.get(member_id) != null else false;
        if (in_current_batch) return false;
    }

    for (leaf.members[persisted_count..], persisted_count..) |member_id, member_index| {
        const transformed = vectors[member_index * dims ..][0..dims];
        if (lookup) |batch| if (batch.get(member_id)) |original| {
            if (original.len != dims) return error.InvalidVectorDimensions;
            _ = self.transformVector(original, transformed);
            continue;
        };
        if (!loadSplitWorkspaceVector(self, member_id, transformed)) return false;
    }
    return true;
}

pub fn shouldDeferQuantizedRebuildToBulkFinish(self: anytype, options: hbc_runtime.BatchInsertOptions) bool {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "shouldDeferQuantizedRebuildToBulkFinish")) {
        return self.shouldDeferQuantizedRebuildToBulkFinish(options);
    }
    return false;
}

pub fn shouldDeferLeafSplitToBulkFinish(self: anytype, options: anytype) bool {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "shouldDeferLeafSplitToBulkFinish")) {
        return self.shouldDeferLeafSplitToBulkFinish(options);
    }
    return false;
}

fn optionDeferLeafSplitToBatchFinish(options: anytype) bool {
    const Options = @TypeOf(options);
    if (comptime @hasField(Options, "defer_leaf_splits_to_batch_finish")) {
        return @field(options, "defer_leaf_splits_to_batch_finish");
    }
    return false;
}

fn shouldDeferOversizedLeafQuantizedPayload(self: anytype, node: *const types.Node, options: anytype) bool {
    if (!node.is_leaf) return false;
    if (node.members.len <= self.config.leaf_size) return false;
    if (optionDeferLeafSplitToBatchFinish(options)) return true;
    const Options = @TypeOf(options);
    if (comptime @hasField(Options, "defer_leaf_splits_to_bulk_finish")) {
        if (@field(options, "defer_leaf_splits_to_bulk_finish")) {
            return shouldDeferLeafSplitToBulkFinish(self, options);
        }
    }
    return false;
}

pub fn recordDeferredOversizedLeaf(self: anytype, leaf_id: u64) !void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "recordDeferredOversizedLeaf")) {
        try self.recordDeferredOversizedLeaf(leaf_id);
    }
}

pub fn noteMutatedCachedQuantized(self: anytype, node_id: u64) void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "noteMutatedCachedQuantized")) {
        self.noteMutatedCachedQuantized(node_id);
    }
}

fn invalidateCachedQuantizedIfAvailable(self: anytype, node_id: u64) void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "invalidateQuantizedCache")) {
        self.invalidateQuantizedCache(node_id);
    }
}

pub fn addApplyWorkspaceBytes(self: anytype, bytes: u64) void {
    const Index = comptime childType(@TypeOf(self));
    if (bytes == 0) return;
    if (comptime @hasDecl(Index, "addApplyWorkspaceBytes")) {
        self.addApplyWorkspaceBytes(bytes);
    }
}

pub fn releaseApplyWorkspaceBytes(self: anytype, bytes: u64) void {
    const Index = comptime childType(@TypeOf(self));
    if (bytes == 0) return;
    if (comptime @hasDecl(Index, "releaseApplyWorkspaceBytes")) {
        self.releaseApplyWorkspaceBytes(bytes);
    }
}

fn lessFixedKeyLookup(_: void, lhs: FixedKeyLookup, rhs: FixedKeyLookup) bool {
    return std.mem.order(u8, lhs.key[0..], rhs.key[0..]) == .lt;
}

pub fn loadNode(self: anytype, txn: anytype, node_id: u64) !types.Node {
    if (try self.getCachedNodeClone(node_id)) |cached| return cached;

    var loaded = try self.loadNodeFromStorage(txn, node_id);
    errdefer loaded.deinit(self.alloc);
    try self.cacheNode(&loaded);
    return loaded;
}

pub fn loadNodeProfiled(
    self: anytype,
    txn: anytype,
    node_id: u64,
    profile: *search_types.SearchProfile,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !types.Node {
    if (try self.getCachedNodeClone(node_id)) |cached| return cached;

    const start = now_fn();
    var loaded = try self.loadNodeFromStorage(txn, node_id);
    errdefer loaded.deinit(self.alloc);
    try self.cacheNode(&loaded);
    profile.node_cache_miss_ns += elapsed_fn(start);
    profile.node_cache_misses += 1;
    return loaded;
}

pub fn deleteNode(self: anytype, txn: anytype, node_id: u64) !void {
    var key_buf: [12]u8 = undefined;
    self.deleteNamespaced(txn, .nodes, hbc.encodeNodeKey(&key_buf, node_id, .packed_node)) catch {};
    self.deleteNamespaced(txn, .nodes, hbc.encodeNodeKey(&key_buf, node_id, .range)) catch {};
    self.deleteNamespaced(txn, .nodes, hbc.encodeNodeKey(&key_buf, node_id, .posting)) catch {};
    var qkey_buf: [10]u8 = undefined;
    self.deleteNamespaced(txn, .quant, hbc.encodeQuantKey(&qkey_buf, node_id)) catch {};
    self.invalidateNodeCache(node_id);
    self.invalidateQuantizedCache(node_id);
}

pub fn updateParent(self: anytype, txn: anytype, node_id: u64, new_parent: u64, now_fn: fn () u64, elapsed_fn: fn (u64) u64) !void {
    const start = now_fn();
    defer {
        self.write_profile.update_parent_ns += elapsed_fn(start);
        self.write_profile.update_parent_calls += 1;
    }
    var key_buf: [12]u8 = undefined;
    const packed_data = try self.getNamespaced(txn, .nodes, hbc.encodeNodeKey(&key_buf, node_id, .packed_node));
    const decoded = try hbc.decodePackedNodeValue(packed_data);
    const packed_value = try self.alloc.alloc(u8, hbc.packedNodeValueSize(decoded.centroid_bytes.len, decoded.ids_bytes.len));
    defer self.alloc.free(packed_value);
    var header = decoded.header;
    const old_parent = header.parent;
    header.parent = new_parent;
    _ = try hbc.encodePackedNodeValue(packed_value, header, decoded.covering_radius, decoded.centroid_bytes, decoded.ids_bytes);
    try self.putNamespaced(txn, .nodes, hbc.encodeNodeKey(&key_buf, node_id, .packed_node), packed_value);
    self.invalidateNodeCache(node_id);
    if (self.config.use_quantization and (old_parent == 0) != (new_parent == 0)) {
        self.invalidateQuantizedCache(node_id);
        var node = try loadNode(self, txn, node_id);
        defer node.deinit(self.alloc);
        try refreshQuantized(self, txn, &node, now_fn, elapsed_fn);
    }
}

pub fn loadNodeParent(self: anytype, txn: anytype, node_id: u64) !u64 {
    var key_buf: [12]u8 = undefined;
    const packed_data = try self.getNamespaced(txn, .nodes, hbc.encodeNodeKey(&key_buf, node_id, .packed_node));
    return (try hbc.decodePackedNodeValue(packed_data)).header.parent;
}

pub fn putVector(self: anytype, txn: anytype, vector_id: u64, vector_data: []const f32) !void {
    var key_buf: [10]u8 = undefined;
    try self.putNamespaced(txn, .vecs, hbc.encodeVecKey(&key_buf, vector_id), std.mem.sliceAsBytes(vector_data));
    self.invalidateVectorCache(vector_id);
}

pub fn getVector(self: anytype, txn: anytype, vector_id: u64) ![]f32 {
    var key_buf: [10]u8 = undefined;
    const data = try self.getNamespaced(txn, .vecs, hbc.encodeVecKey(&key_buf, vector_id));
    const n_floats = data.len / 4;
    const result = try self.alloc.alloc(f32, n_floats);
    @memcpy(std.mem.sliceAsBytes(result), data);
    return result;
}

pub fn getVectorInto(self: anytype, txn: anytype, vector_id: u64, scratch: []f32) ![]const f32 {
    if (borrowCachedVectorHandle(self, txn, vector_id)) |cached_handle| {
        var handle = cached_handle;
        defer handle.deinit();
        const cached = handle.view();
        if (cached.len > scratch.len) return error.BufferTooSmall;
        @memcpy(scratch[0..cached.len], cached);
        return scratch[0..cached.len];
    }
    const fill = beginVectorCacheFillIfSupported(self, txn, vector_id);
    var key_buf: [10]u8 = undefined;
    const data = try self.getNamespaced(txn, .vecs, hbc.encodeVecKey(&key_buf, vector_id));
    const view = try vectorViewFromRaw(data, scratch);
    return try cacheVectorAfterLoad(self, txn, vector_id, view, fill);
}

pub fn getVectorIntoUncached(self: anytype, txn: anytype, vector_id: u64, scratch: []f32) ![]const f32 {
    var key_buf: [10]u8 = undefined;
    const data = try self.getNamespaced(txn, .vecs, hbc.encodeVecKey(&key_buf, vector_id));
    return try vectorViewFromRaw(data, scratch);
}

pub fn getVectorViewOrScratch(self: anytype, txn: anytype, vector_id: u64, scratch: []f32) ![]const f32 {
    return getVectorInto(self, txn, vector_id, scratch);
}

pub fn getVectorViewOrScratchWithCursor(self: anytype, cursor: anytype, vector_id: u64, scratch: []f32) ![]const f32 {
    _ = self;
    // A cursor does not carry a transaction-bound cache epoch. Consume its
    // snapshot directly; a miss-time token cannot certify an older cursor.
    var key_buf: [10]u8 = undefined;
    const key = hbc.encodeVecKey(&key_buf, vector_id);
    const entry = (try cursor.seekAtOrAfter(key)) orelse return error.NotFound;
    if (!std.mem.eql(u8, entry.key, key)) return error.NotFound;
    const view = try vectorViewFromRaw(entry.value, scratch);
    return view;
}

pub fn getVectorScratch(self: anytype, txn: anytype, vector_id: u64, scratch: []f32) ![]const f32 {
    if (borrowCachedVectorHandle(self, txn, vector_id)) |cached_handle| {
        var handle = cached_handle;
        defer handle.deinit();
        const cached = handle.view();
        if (cached.len > scratch.len) return error.BufferTooSmall;
        @memcpy(scratch[0..cached.len], cached);
        return scratch[0..cached.len];
    }
    const fill = beginVectorCacheFillIfSupported(self, txn, vector_id);
    var key_buf: [10]u8 = undefined;
    const data = try self.getNamespaced(txn, .vecs, hbc.encodeVecKey(&key_buf, vector_id));
    const view = try vectorViewFromRaw(data, scratch);
    return try cacheVectorAfterLoad(self, txn, vector_id, view, fill);
}

pub fn vectorViewFromRaw(data: []const u8, scratch: []f32) ![]const f32 {
    const n_floats = data.len / 4;
    if ((@intFromPtr(data.ptr) & (@alignOf(f32) - 1)) == 0) {
        const aligned_ptr: [*]align(@alignOf(f32)) const f32 = @ptrCast(@alignCast(data.ptr));
        return aligned_ptr[0..n_floats];
    }
    if (n_floats > scratch.len) return error.BufferTooSmall;
    @memcpy(std.mem.sliceAsBytes(scratch[0..n_floats]), data);
    return scratch[0..n_floats];
}

pub fn putVecLeaf(self: anytype, txn: anytype, vector_id: u64, leaf_id: u64) !void {
    try posting.AssignmentMap.put(self, txn, vector_id, leaf_id);
}

pub fn getVecLeaf(self: anytype, txn: anytype, vector_id: u64) !u64 {
    return try posting.AssignmentMap.get(self, txn, vector_id);
}

pub fn loadMetadataRaw(self: anytype, txn: anytype, vector_id: u64, is_not_found: fn (anyerror) bool) !?[]const u8 {
    return loadMetadataRawWithCachePolicy(self, txn, vector_id, true, is_not_found);
}

pub fn loadMetadataRawUncached(self: anytype, txn: anytype, vector_id: u64, is_not_found: fn (anyerror) bool) !?[]const u8 {
    return loadMetadataRawWithCachePolicy(self, txn, vector_id, false, is_not_found);
}

fn loadMetadataRawWithCachePolicy(
    self: anytype,
    txn: anytype,
    vector_id: u64,
    comptime use_cache: bool,
    is_not_found: fn (anyerror) bool,
) !?[]const u8 {
    const Index = comptime childType(@TypeOf(self));
    // Retained-cache implementations cannot return a raw cached slice: a
    // concurrent reclaimer may evict it immediately after the lookup lock is
    // released. Scalar callers receive the transaction-owned storage view.
    if (use_cache and comptime !@hasDecl(Index, "borrowCachedMetadata")) {
        if (self.getCachedMetadata(vector_id)) |cached| return cached;
    }
    var key_buf: [10]u8 = undefined;
    const fill = if (use_cache) searchCacheFillForTxn(self, txn) else SearchCacheFill{ .guarded = false, .epoch = null };
    const data = self.getNamespaced(txn, .vecs, hbc.encodeVecMetaKey(&key_buf, vector_id)) catch |err| {
        if (is_not_found(err)) return null;
        return err;
    };
    return if (use_cache) try cacheMetadataAfterLoad(self, vector_id, data, fill) else data;
}

pub fn putMetadata(self: anytype, txn: anytype, vector_id: u64, metadata: []const u8) !void {
    var key_buf: [10]u8 = undefined;
    try self.putNamespaced(txn, .vecs, hbc.encodeVecMetaKey(&key_buf, vector_id), metadata);
    _ = try self.cacheMetadata(vector_id, metadata);
}

pub fn loadNodeSplitRange(self: anytype, txn: anytype, node_id: u64, is_not_found: fn (anyerror) bool) !?types.NodeSplitRange {
    var key_buf: [12]u8 = undefined;
    const data = self.getNamespaced(txn, .nodes, hbc.encodeNodeKey(&key_buf, node_id, .range)) catch |err| {
        if (is_not_found(err)) return null;
        return err;
    };
    return try bulk_build.decodeNodeRange(self.alloc, data);
}

fn usesNonQuantizedPayload(node: *const types.Node) bool {
    return node.parent == 0;
}

fn hasFreshStoredPayload(node: *const types.Node) bool {
    return !node.posting_state.payload_dirty;
}

fn shouldDeferPostingCentroidRefresh(self: anytype, node: *const types.Node) bool {
    if (!node.is_leaf or node.centroid.len == 0 or !node.posting_state.centroid_dirty) return false;
    const lag = node.posting_state.mutation_version -| node.posting_state.centroid_version;
    const cap = self.config.stable_posting_origin_max_mutations;
    if (cap != 0 and lag > cap) return false;
    return self.config.lazy_posting_maintenance or (cap != 0 and lag > 1);
}

fn shouldDeferPostingPayloadRefresh(self: anytype, node: *const types.Node) bool {
    return node.is_leaf and
        self.config.lazy_posting_maintenance and
        self.config.use_quantization and
        node.posting_state.payload_dirty;
}

fn savePackedNodeValue(self: anytype, txn: anytype, node: *const types.Node) !void {
    const header = hbc.NodeHeader{
        .is_leaf = node.is_leaf,
        .level = node.level,
        .parent = node.parent,
    };
    const centroid_bytes = std.mem.sliceAsBytes(node.centroid);
    const ids_bytes = if (node.is_leaf) std.mem.sliceAsBytes(node.members) else std.mem.sliceAsBytes(node.children);
    const packed_len = hbc.packedNodeValueSize(centroid_bytes.len, ids_bytes.len);
    const packed_value = try self.alloc.alloc(u8, packed_len);
    defer self.alloc.free(packed_value);
    const encoded = try hbc.encodePackedNodeValue(packed_value, header, node.covering_radius, centroid_bytes, ids_bytes);
    var key_buf: [12]u8 = undefined;
    try self.putNamespaced(txn, .nodes, hbc.encodeNodeKey(&key_buf, node.id, .packed_node), encoded);
}

pub fn saveNode(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !void {
    try saveNodeWithOptions(self, txn, node, .{}, now_fn, elapsed_fn);
}

pub fn saveNodeWithOptions(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    options: anytype,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !void {
    try saveNodeWithOptionsMode(self, txn, node, options, true, now_fn, elapsed_fn);
}

pub fn saveNodeWithOptionsMode(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    options: anytype,
    write_header: bool,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !void {
    const start = now_fn();
    defer {
        self.write_profile.save_node_ns += elapsed_fn(start);
        self.write_profile.save_node_calls += 1;
    }
    try saveNodeBodyInternal(self, txn, node, null, options, write_header, now_fn, elapsed_fn);
    const range_start = now_fn();
    try saveNodeSplitRange(self, txn, node, isNotFoundGeneric);
    self.write_profile.save_split_range_ns += elapsed_fn(range_start);
}

pub fn saveNodeBody(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !void {
    try saveNodeBodyInternal(self, txn, node, null, .{}, true, now_fn, elapsed_fn);
}

fn refreshQuantizedWithKnownVectors(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    vectors: []const f32,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !void {
    if (!self.config.use_quantization) return;
    if (node.centroid.len == 0) return;

    var key_buf: [10]u8 = undefined;
    const count = if (node.is_leaf) node.members.len else node.children.len;
    if (count == 0) {
        self.deleteNamespaced(txn, .quant, hbc.encodeQuantKey(&key_buf, node.id)) catch {};
        self.invalidateQuantizedCache(node.id);
        return;
    }

    const dims: usize = @intCast(self.metadata.dims);
    if (vectors.len < count * dims) return error.InvalidArgument;

    const compute_start = now_fn();
    var qs: hbc_runtime.QuantizedSet = if (usesNonQuantizedPayload(node))
        .{ .nonquant = .{
            .vectors = .{
                .dims = @intCast(dims),
                .count = @intCast(count),
                .data = try self.alloc.dupe(f32, vectors[0 .. count * dims]),
            },
        } }
    else
        .{ .rabit = try self.quantizer.quantize(node.centroid, vectors[0 .. count * dims], count) };
    self.write_profile.quantized_compute_ns += elapsed_fn(compute_start);
    defer qs.deinit(self.alloc);

    const store_start = now_fn();
    try saveQuantized(self, txn, node.id, &qs, now_fn, elapsed_fn);
    self.write_profile.quantized_store_ns += elapsed_fn(store_start);
}

fn saveLeafNodeBodyWithKnownVectors(
    self: anytype,
    txn: anytype,
    node: *types.Node,
    vectors: []const f32,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !void {
    if (!node.is_leaf) return error.InvalidArgument;

    const start = now_fn();
    defer {
        self.write_profile.save_node_ns += elapsed_fn(start);
        self.write_profile.save_node_calls += 1;
    }

    node.covering_radius = coveringRadiusForMatrix(
        self.config.metric,
        node.centroid,
        vectors,
        node.members.len,
    );
    try savePackedNodeValue(self, txn, node);
    try refreshQuantizedWithKnownVectors(self, txn, node, vectors, nowNsU64Fixed, elapsedSinceU64Fixed);
    // Only an exact nonquantized payload can replace the rolling split
    // workspace. RaBit state is query-complete but cannot reconstruct the
    // source vectors required by a later structural split.
    if (usesNonQuantizedPayload(node)) noteSplitWorkspaceLeafPayloadCoverage(self, node.members);
    clearDeferredQuantizedNode(self, node.id);
    try self.cacheNode(node);
}

fn saveLeafNodeWithKnownVectors(
    self: anytype,
    txn: anytype,
    node: *types.Node,
    vectors: []const f32,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !void {
    try saveLeafNodeBodyWithKnownVectors(self, txn, node, vectors, now_fn, elapsed_fn);
    const range_start = now_fn();
    try saveNodeSplitRange(self, txn, node, isNotFoundGeneric);
    self.write_profile.save_split_range_ns += elapsed_fn(range_start);
}

fn copyNodeMemberVectorsFromSource(
    self: anytype,
    node: *const types.Node,
    source_ids: []const u64,
    source_vectors: []const f32,
) ![]f32 {
    if (!node.is_leaf) return error.InvalidArgument;
    const dims: usize = @intCast(self.metadata.dims);
    if (source_vectors.len < source_ids.len * dims) return error.InvalidArgument;

    const out = try self.alloc.alloc(f32, node.members.len * dims);
    errdefer self.alloc.free(out);

    var positions = std.AutoHashMapUnmanaged(u64, usize).empty;
    defer positions.deinit(self.alloc);
    try positions.ensureTotalCapacity(self.alloc, @intCast(source_ids.len));
    for (source_ids, 0..) |source_id, i| {
        positions.putAssumeCapacity(source_id, i);
    }

    for (node.members, 0..) |member_id, i| {
        const source_index = positions.get(member_id) orelse return error.Corrupted;
        const src = source_vectors[source_index * dims ..][0..dims];
        const dst = out[i * dims ..][0..dims];
        @memcpy(dst, src);
    }

    return out;
}

pub fn saveNodeBodyWithAddedVector(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    transformed_vector: []const f32,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !void {
    try saveNodeBodyWithAddedVectorOptions(self, txn, node, transformed_vector, .{}, now_fn, elapsed_fn);
}

pub fn saveNodeBodyWithAddedVectorOptions(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    transformed_vector: []const f32,
    options: anytype,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !void {
    try saveNodeBodyInternal(
        self,
        txn,
        node,
        transformed_vector,
        options,
        true,
        now_fn,
        elapsed_fn,
    );
}

pub fn saveExistingNodeBodyWithAddedVectorOptions(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    transformed_vector: []const f32,
    options: anytype,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !void {
    try saveNodeBodyInternal(
        self,
        txn,
        node,
        transformed_vector,
        options,
        false,
        now_fn,
        elapsed_fn,
    );
}

pub fn saveExistingNodeBodyWithAddedVectorsOptions(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    transformed_vectors: []const f32,
    added_count: usize,
    options: anytype,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !void {
    var posting_state_to_save = node.posting_state;
    var posting_payload_refreshed = node.is_leaf and !self.config.use_quantization;
    const defer_posting_payload_refresh = shouldDeferPostingPayloadRefresh(self, node);

    try savePackedNodeValue(self, txn, node);

    if (defer_posting_payload_refresh) {
        self.write_profile.posting_lazy_payload_deferrals += 1;
    } else if (deferQuantizedRebuild(options) and suppressQuantizedPayloadPersist(options)) {
        self.invalidateQuantizedCache(node.id);
        try recordDeferredQuantizedNode(self, node.id);
    } else if (deferQuantizedRebuild(options)) {
        const quant_start = now_fn();
        if (shouldDeferOversizedLeafQuantizedPayload(self, node, options)) {
            invalidateCachedQuantizedIfAvailable(self, node.id);
            try recordDeferredQuantizedNode(self, node.id);
        } else if (try updateQuantizedWithAddedVectors(self, txn, node, transformed_vectors, added_count, now_fn, elapsed_fn, quant_start)) {
            posting_payload_refreshed = node.is_leaf;
        } else {
            _ = try primeDeferredLeafNonQuantCacheWithAddedVectors(self, txn, node, transformed_vectors, added_count, now_fn, elapsed_fn, quant_start);
            try recordDeferredQuantizedNode(self, node.id);
        }
    } else {
        const quant_start = now_fn();
        if (try updateQuantizedWithAddedVectors(self, txn, node, transformed_vectors, added_count, now_fn, elapsed_fn, quant_start)) {
            posting_payload_refreshed = node.is_leaf;
        } else {
            const refreshed = try refreshQuantizedWithOptionsResult(self, txn, node, options, nowNsU64Fixed, elapsedSinceU64Fixed);
            self.write_profile.refresh_quantized_ns += elapsed_fn(quant_start);
            posting_payload_refreshed = node.is_leaf and (!self.config.use_quantization or refreshed);
        }
    }
    if (node.is_leaf) {
        if (posting_payload_refreshed) posting_state_to_save.notePayloadRefreshed();
        try posting.PostingStore.saveState(self, txn, node.id, posting_state_to_save);
        var node_for_cache = node.*;
        node_for_cache.posting_state = posting_state_to_save;
        try self.cacheNode(&node_for_cache);
    } else {
        try self.cacheNode(node);
    }
}

pub fn saveNodeBodyInternal(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    added_vector: ?[]const f32,
    options: anytype,
    write_header: bool,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !void {
    const defer_quantized_rebuild = deferQuantizedRebuild(options);
    _ = write_header;
    var posting_state_to_save = node.posting_state;
    var posting_payload_refreshed = node.is_leaf and !self.config.use_quantization;
    const defer_posting_payload_refresh = shouldDeferPostingPayloadRefresh(self, node);

    try savePackedNodeValue(self, txn, node);
    if (defer_posting_payload_refresh) {
        self.write_profile.posting_lazy_payload_deferrals += 1;
    } else if (defer_quantized_rebuild and suppressQuantizedPayloadPersist(options)) {
        self.invalidateQuantizedCache(node.id);
        try recordDeferredQuantizedNode(self, node.id);
    } else if (defer_quantized_rebuild) {
        const quant_start = now_fn();
        if (shouldDeferOversizedLeafQuantizedPayload(self, node, options)) {
            invalidateCachedQuantizedIfAvailable(self, node.id);
            try recordDeferredQuantizedNode(self, node.id);
        } else if (added_vector) |v| {
            if (try updateQuantizedWithAddedVector(self, txn, node, v, now_fn, elapsed_fn, quant_start)) {
                posting_payload_refreshed = node.is_leaf;
            } else {
                _ = try primeDeferredLeafNonQuantCacheWithAddedVector(self, txn, node, v, now_fn, elapsed_fn, quant_start);
                try recordDeferredQuantizedNode(self, node.id);
            }
        } else {
            try recordDeferredQuantizedNode(self, node.id);
        }
    } else {
        const quant_start = now_fn();
        if (added_vector) |v| {
            if (try updateQuantizedWithAddedVector(self, txn, node, v, now_fn, elapsed_fn, quant_start)) {
                posting_payload_refreshed = node.is_leaf;
            } else {
                const refreshed = try refreshQuantizedWithOptionsResult(self, txn, node, options, nowNsU64Fixed, elapsedSinceU64Fixed);
                self.write_profile.refresh_quantized_ns += elapsed_fn(quant_start);
                posting_payload_refreshed = node.is_leaf and (!self.config.use_quantization or refreshed);
            }
        } else {
            const refreshed = try refreshQuantizedWithOptionsResult(self, txn, node, options, nowNsU64Fixed, elapsedSinceU64Fixed);
            self.write_profile.refresh_quantized_ns += elapsed_fn(quant_start);
            posting_payload_refreshed = node.is_leaf and (!self.config.use_quantization or refreshed);
        }
    }
    if (node.is_leaf) {
        if (posting_payload_refreshed) posting_state_to_save.notePayloadRefreshed();
        try posting.PostingStore.saveState(self, txn, node.id, posting_state_to_save);
        var node_for_cache = node.*;
        node_for_cache.posting_state = posting_state_to_save;
        try self.cacheNode(&node_for_cache);
    } else {
        try self.cacheNode(node);
    }
}

pub fn updateQuantizedWithAddedVector(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    transformed_vector: []const f32,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
    compute_start: i128,
) !bool {
    if (!self.config.use_quantization) return false;
    if (!node.is_leaf) return false;
    if (node.centroid.len == 0) return false;
    if (node.members.len == 0) return false;

    const previous_count = node.members.len - 1;
    if (comptime @hasDecl(childType(@TypeOf(self)), "appendNativePostingRows")) {
        switch (try self.appendNativePostingRows(txn, node, transformed_vector, 1)) {
            .legacy => {},
            .rebuild => return false,
            .appended => {
                self.write_profile.refresh_quantized_ns += elapsed_fn(compute_start);
                return true;
            },
        }
    }
    var cached = (loadQuantizedOwned(self, txn, node.id, usesNonQuantizedPayload(node), previous_count, isNotFoundGeneric, now_fn, elapsed_fn) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    }) orelse return false;
    defer cached.deinit(self.alloc);
    const mutation_start = now_fn();

    switch (cached) {
        .nonquant => |*set| {
            const old_len = set.vectors.data.len;
            set.vectors.dims = @intCast(self.config.dims);
            set.vectors.count += 1;
            if (set.vectors.data.len == 0) {
                set.vectors.data = try self.alloc.alloc(f32, old_len + transformed_vector.len);
            } else {
                set.vectors.data = try self.alloc.realloc(set.vectors.data, old_len + transformed_vector.len);
            }
            @memcpy(set.vectors.data[old_len..], transformed_vector);
        },
        .rabit => |*set| {
            try self.quantizer.quantizeWithSet(set, transformed_vector, 1);
        },
    }
    noteMutatedCachedQuantized(self, node.id);
    self.write_profile.quantized_compute_ns += elapsed_fn(mutation_start);

    const store_start = now_fn();
    try self.putQuantizedCached(txn, node.id, &cached);
    try self.cacheQuantized(node.id, &cached);
    self.write_profile.quantized_store_ns += elapsed_fn(store_start);
    self.write_profile.refresh_quantized_ns += elapsed_fn(compute_start);
    return true;
}

fn primeDeferredLeafNonQuantCacheWithAddedVector(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    transformed_vector: []const f32,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
    compute_start: i128,
) !bool {
    if (!self.config.use_quantization) return false;
    if (!node.is_leaf) return false;
    if (!usesNonQuantizedPayload(node)) return false;
    if (node.centroid.len == 0) return false;
    if (node.members.len == 0) return false;

    const previous_count = node.members.len - 1;
    if (previous_count == 0) {
        const fresh: hbc_runtime.QuantizedSet = .{ .nonquant = .{
            .vectors = .{
                .dims = @intCast(self.config.dims),
                .count = 1,
                .data = try self.alloc.dupe(f32, transformed_vector),
            },
        } };
        try self.cacheQuantizedOwned(node.id, fresh);
        self.write_profile.quantized_compute_ns += elapsed_fn(compute_start);
        return true;
    }

    var cached = (try loadQuantizedOwned(self, txn, node.id, true, previous_count, isNotFoundGeneric, now_fn, elapsed_fn)) orelse return false;
    defer cached.deinit(self.alloc);
    const mutation_start = now_fn();
    switch (cached) {
        .nonquant => |*set| {
            const old_len = set.vectors.data.len;
            set.vectors.dims = @intCast(self.config.dims);
            set.vectors.count += 1;
            if (old_len == 0) {
                set.vectors.data = try self.alloc.dupe(f32, transformed_vector);
            } else {
                set.vectors.data = try self.alloc.realloc(set.vectors.data, old_len + transformed_vector.len);
                @memcpy(set.vectors.data[old_len..][0..transformed_vector.len], transformed_vector);
            }
            noteMutatedCachedQuantized(self, node.id);
            try self.cacheQuantized(node.id, &cached);
            self.write_profile.quantized_compute_ns += elapsed_fn(mutation_start);
            return true;
        },
        .rabit => return false,
    }
}

pub fn updateQuantizedWithAddedVectors(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    transformed_vectors: []const f32,
    added_count: usize,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
    compute_start: i128,
) !bool {
    if (!self.config.use_quantization) return false;
    if (!node.is_leaf) return false;
    if (node.centroid.len == 0) return false;
    if (node.members.len == 0) return false;
    if (added_count == 0) return true;

    const previous_count = node.members.len - added_count;
    if (comptime @hasDecl(childType(@TypeOf(self)), "appendNativePostingRows")) {
        switch (try self.appendNativePostingRows(txn, node, transformed_vectors, added_count)) {
            .legacy => {},
            .rebuild => return false,
            .appended => {
                self.write_profile.refresh_quantized_ns += elapsed_fn(compute_start);
                return true;
            },
        }
    }
    var cached = (loadQuantizedOwned(self, txn, node.id, usesNonQuantizedPayload(node), previous_count, isNotFoundGeneric, now_fn, elapsed_fn) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    }) orelse return false;
    defer cached.deinit(self.alloc);
    const mutation_start = now_fn();

    switch (cached) {
        .nonquant => |*set| {
            const old_len = set.vectors.data.len;
            set.vectors.dims = @intCast(self.config.dims);
            set.vectors.count += @intCast(added_count);
            if (set.vectors.data.len == 0) {
                set.vectors.data = try self.alloc.alloc(f32, old_len + transformed_vectors.len);
            } else {
                set.vectors.data = try self.alloc.realloc(set.vectors.data, old_len + transformed_vectors.len);
            }
            @memcpy(set.vectors.data[old_len..], transformed_vectors);
        },
        .rabit => |*set| {
            try self.quantizer.quantizeWithSet(set, transformed_vectors, added_count);
        },
    }
    noteMutatedCachedQuantized(self, node.id);
    self.write_profile.quantized_compute_ns += elapsed_fn(mutation_start);

    const store_start = now_fn();
    try self.putQuantizedCached(txn, node.id, &cached);
    try self.cacheQuantized(node.id, &cached);
    self.write_profile.quantized_store_ns += elapsed_fn(store_start);
    self.write_profile.refresh_quantized_ns += elapsed_fn(compute_start);
    return true;
}

fn primeDeferredLeafNonQuantCacheWithAddedVectors(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    transformed_vectors: []const f32,
    added_count: usize,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
    compute_start: i128,
) !bool {
    if (!self.config.use_quantization) return false;
    if (!node.is_leaf) return false;
    if (!usesNonQuantizedPayload(node)) return false;
    if (node.centroid.len == 0) return false;
    if (node.members.len == 0) return false;
    if (added_count == 0) return true;

    const previous_count = node.members.len - added_count;
    if (previous_count == 0) {
        const fresh: hbc_runtime.QuantizedSet = .{ .nonquant = .{
            .vectors = .{
                .dims = @intCast(self.config.dims),
                .count = @intCast(added_count),
                .data = try self.alloc.dupe(f32, transformed_vectors),
            },
        } };
        try self.cacheQuantizedOwned(node.id, fresh);
        self.write_profile.quantized_compute_ns += elapsed_fn(compute_start);
        return true;
    }

    var cached = (try loadQuantizedOwned(self, txn, node.id, true, previous_count, isNotFoundGeneric, now_fn, elapsed_fn)) orelse return false;
    defer cached.deinit(self.alloc);
    const mutation_start = now_fn();
    switch (cached) {
        .nonquant => |*set| {
            const old_len = set.vectors.data.len;
            set.vectors.dims = @intCast(self.config.dims);
            set.vectors.count += @intCast(added_count);
            if (old_len == 0) {
                set.vectors.data = try self.alloc.dupe(f32, transformed_vectors);
            } else {
                set.vectors.data = try self.alloc.realloc(set.vectors.data, old_len + transformed_vectors.len);
                @memcpy(set.vectors.data[old_len..][0..transformed_vectors.len], transformed_vectors);
            }
            noteMutatedCachedQuantized(self, node.id);
            try self.cacheQuantized(node.id, &cached);
            self.write_profile.quantized_compute_ns += elapsed_fn(mutation_start);
            return true;
        },
        .rabit => return false,
    }
}

pub fn computeNodeSplitRange(self: anytype, txn: anytype, node: *const types.Node, is_not_found: fn (anyerror) bool) !?types.NodeSplitRange {
    const Index = switch (@typeInfo(@TypeOf(self))) {
        .pointer => |pointer| pointer.child,
        else => @TypeOf(self),
    };
    if (comptime @hasField(Index, "write_profile")) self.write_profile.range_nodes_examined += 1;
    if (node.is_leaf) {
        var min_key: ?[]u8 = null;
        errdefer if (min_key) |key| self.alloc.free(key);
        var max_key: ?[]u8 = null;
        errdefer if (max_key) |key| self.alloc.free(key);

        const metadata_values = try self.alloc.alloc(?[]const u8, node.members.len);
        defer self.alloc.free(metadata_values);
        try getMetadataManySortedInTxn(self, txn, node.members, metadata_values);
        for (metadata_values) |maybe_metadata| {
            const metadata = maybe_metadata orelse continue;
            if (min_key == null) {
                min_key = try self.alloc.dupe(u8, metadata);
                max_key = try self.alloc.dupe(u8, metadata);
                continue;
            }
            if (std.mem.order(u8, metadata, min_key.?) == .lt) {
                const replacement = try self.alloc.dupe(u8, metadata);
                self.alloc.free(min_key.?);
                min_key = replacement;
            }
            if (std.mem.order(u8, metadata, max_key.?) == .gt) {
                const replacement = try self.alloc.dupe(u8, metadata);
                self.alloc.free(max_key.?);
                max_key = replacement;
            }
        }

        if (min_key == null or max_key == null) {
            if (min_key) |key| self.alloc.free(key);
            if (max_key) |key| self.alloc.free(key);
            return null;
        }
        return .{
            .min_key = min_key.?,
            .max_key = max_key.?,
        };
    }

    var min_key: ?[]u8 = null;
    errdefer if (min_key) |key| self.alloc.free(key);
    var max_key: ?[]u8 = null;
    errdefer if (max_key) |key| self.alloc.free(key);

    const RangeLookup = struct {
        child_id: u64,
        key: [12]u8,
        key_len: u8,

        fn lessThan(_: void, a: @This(), b: @This()) bool {
            return std.mem.order(u8, a.key[0..a.key_len], b.key[0..b.key_len]) == .lt;
        }
    };
    const lookups = try self.alloc.alloc(RangeLookup, node.children.len);
    defer self.alloc.free(lookups);
    for (node.children, lookups) |child_id, *lookup| {
        lookup.child_id = child_id;
        const key = hbc.encodeNodeKey(&lookup.key, child_id, .range);
        lookup.key_len = @intCast(key.len);
    }
    std.mem.sort(RangeLookup, lookups, {}, RangeLookup.lessThan);

    const keys = try self.alloc.alloc([]const u8, lookups.len);
    defer self.alloc.free(keys);
    for (lookups, keys) |*lookup, *key| key.* = lookup.key[0..lookup.key_len];
    const values = try self.alloc.alloc(?[]const u8, lookups.len);
    defer self.alloc.free(values);
    if (comptime txnSupportsGetManySorted(@TypeOf(txn))) {
        try getNamespacedManySorted(self, txn, .nodes, keys, values);
    } else {
        @memset(values, null);
        for (keys, values) |key, *value| {
            value.* = txn.get(.nodes, key) catch |err| {
                if (is_not_found(err)) continue;
                return err;
            };
        }
    }

    for (lookups, values) |lookup, maybe_value| {
        const child_range = blk: {
            if (maybe_value) |value| break :blk try bulk_build.decodeNodeRange(self.alloc, value);
            var child = try loadNode(self, txn, lookup.child_id);
            defer child.deinit(self.alloc);
            const computed = (try computeNodeSplitRange(self, txn, &child, is_not_found)) orelse continue;
            break :blk computed;
        };
        defer {
            var owned = child_range;
            owned.deinit(self.alloc);
        }
        try includeSplitRangeBounds(self.alloc, &min_key, &max_key, &child_range);
    }

    if (min_key == null or max_key == null) {
        if (min_key) |key| self.alloc.free(key);
        if (max_key) |key| self.alloc.free(key);
        return null;
    }
    return .{
        .min_key = min_key.?,
        .max_key = max_key.?,
    };
}

fn includeSplitRangeBounds(
    alloc: std.mem.Allocator,
    min_key: *?[]u8,
    max_key: *?[]u8,
    range: *const types.NodeSplitRange,
) !void {
    if (min_key.* == null) {
        min_key.* = try alloc.dupe(u8, range.min_key);
        errdefer {
            alloc.free(min_key.*.?);
            min_key.* = null;
        }
        max_key.* = try alloc.dupe(u8, range.max_key);
        return;
    }
    if (std.mem.order(u8, range.min_key, min_key.*.?) == .lt) {
        const replacement = try alloc.dupe(u8, range.min_key);
        alloc.free(min_key.*.?);
        min_key.* = replacement;
    }
    if (std.mem.order(u8, range.max_key, max_key.*.?) == .gt) {
        const replacement = try alloc.dupe(u8, range.max_key);
        alloc.free(max_key.*.?);
        max_key.* = replacement;
    }
}

test "internal node split range loads child ranges in one sorted batch" {
    const TestIndex = struct {
        alloc: Allocator,
        write_profile: hbc_runtime.WriteProfile = .{},

        fn putNamespaced(_: *@This(), _: anytype, _: store.Namespace, _: []const u8, _: []const u8) !void {
            return error.WriteFailed;
        }

        fn deleteNamespaced(_: *@This(), _: anytype, _: store.Namespace, _: []const u8) !void {
            return error.UnexpectedDelete;
        }

        fn getCachedMetadata(_: @This(), _: u64) ?[]const u8 {
            return null;
        }

        fn cacheMetadata(_: @This(), _: u64, metadata: []const u8) ![]const u8 {
            return metadata;
        }

        fn getCachedNodeClone(_: @This(), _: u64) !?types.Node {
            return null;
        }

        fn loadNodeFromStorage(_: @This(), _: anytype, _: u64) !types.Node {
            return error.UnexpectedNodeLoad;
        }

        fn cacheNode(_: @This(), _: *const types.Node) !void {}
    };
    const TestTxn = struct {
        first: []const u8,
        second: []const u8,
        calls: usize = 0,

        pub fn getManySorted(self: *@This(), namespace: anytype, keys: []const []const u8, values: []?[]const u8) !void {
            try std.testing.expectEqual(.nodes, namespace);
            try std.testing.expectEqual(@as(usize, 2), keys.len);
            try std.testing.expect(std.mem.order(u8, keys[0], keys[1]) == .lt);
            self.calls += 1;
            values[0] = self.first;
            values[1] = self.second;
        }
    };

    const first = try bulk_build.encodeNodeRange(std.testing.allocator, &.{
        .min_key = @constCast("a"),
        .max_key = @constCast("c"),
    });
    defer std.testing.allocator.free(first);
    const second = try bulk_build.encodeNodeRange(std.testing.allocator, &.{
        .min_key = @constCast("x"),
        .max_key = @constCast("z"),
    });
    defer std.testing.allocator.free(second);

    var children = [_]u64{ 9, 3 };
    const node = types.Node{
        .id = 1,
        .is_leaf = false,
        .level = 0,
        .parent = 0,
        .centroid = &.{},
        .children = &children,
        .members = &.{},
    };
    var index = TestIndex{ .alloc = std.testing.allocator };
    var txn = TestTxn{ .first = first, .second = second };
    var range = (try computeNodeSplitRange(&index, &txn, &node, isNotFoundGeneric)).?;
    defer range.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), txn.calls);
    try std.testing.expectEqualStrings("a", range.min_key);
    try std.testing.expectEqualStrings("z", range.max_key);

    // The computed bounds still belong to the caller if persistence fails.
    try std.testing.expectError(error.WriteFailed, saveNodeSplitRange(&index, &txn, &node, isNotFoundGeneric));
}

test "leaf node split range loads member metadata in one sorted batch" {
    const TestIndex = struct {
        alloc: Allocator,

        fn getCachedMetadata(_: @This(), _: u64) ?[]const u8 {
            return null;
        }

        fn cacheMetadata(_: @This(), _: u64, metadata: []const u8) ![]const u8 {
            return metadata;
        }

        fn getCachedNodeClone(_: @This(), _: u64) !?types.Node {
            return null;
        }

        fn loadNodeFromStorage(_: @This(), _: anytype, _: u64) !types.Node {
            return error.UnexpectedNodeLoad;
        }

        fn cacheNode(_: @This(), _: *const types.Node) !void {}
    };
    const TestTxn = struct {
        calls: usize = 0,

        pub fn getManySorted(self: *@This(), namespace: anytype, keys: []const []const u8, values: []?[]const u8) !void {
            try std.testing.expectEqual(.vecs, namespace);
            try std.testing.expectEqual(@as(usize, 2), keys.len);
            try std.testing.expect(std.mem.order(u8, keys[0], keys[1]) == .lt);
            self.calls += 1;
            values[0] = "a";
            values[1] = "z";
        }
    };

    var members = [_]u64{ 9, 3 };
    const node = types.Node{
        .id = 1,
        .is_leaf = true,
        .level = 0,
        .parent = 0,
        .centroid = &.{},
        .children = &.{},
        .members = &members,
    };
    const index = TestIndex{ .alloc = std.testing.allocator };
    var txn = TestTxn{};
    var range = (try computeNodeSplitRange(index, &txn, &node, isNotFoundGeneric)).?;
    defer range.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 1), txn.calls);
    try std.testing.expectEqualStrings("a", range.min_key);
    try std.testing.expectEqualStrings("z", range.max_key);
}

pub fn saveNodeSplitRange(self: anytype, txn: anytype, node: *const types.Node, is_not_found: fn (anyerror) bool) !void {
    var maybe_range = try computeNodeSplitRange(self, txn, node, is_not_found);
    defer if (maybe_range) |*range| range.deinit(self.alloc);
    try putNodeSplitRange(self, txn, node.id, if (maybe_range) |*range| range else null, is_not_found);
}

pub fn putNodeSplitRange(
    self: anytype,
    txn: anytype,
    node_id: u64,
    range: ?*const types.NodeSplitRange,
    is_not_found: fn (anyerror) bool,
) !void {
    var key_buf: [12]u8 = undefined;
    const key = hbc.encodeNodeKey(&key_buf, node_id, .range);
    if (range) |owned| {
        const encoded = try bulk_build.encodeNodeRange(self.alloc, owned);
        defer self.alloc.free(encoded);
        try self.putNamespaced(txn, .nodes, key, encoded);
        self.write_profile.range_put_calls += 1;
        self.write_profile.range_key_bytes += @intCast(key.len);
        self.write_profile.range_value_bytes += @intCast(encoded.len);
    } else {
        self.deleteNamespaced(txn, .nodes, key) catch |err| {
            if (is_not_found(err)) return;
            return err;
        };
        self.write_profile.range_delete_calls += 1;
        self.write_profile.range_key_bytes += @intCast(key.len);
    }
}

pub fn getMetadata(self: anytype, vector_id: u64) !?[]u8 {
    var txn = try self.beginRuntimeSearchTxn();
    defer txn.abort();

    const data = (try loadMetadataRaw(self, &txn, vector_id, isNotFoundGeneric)) orelse return null;
    return try self.alloc.dupe(u8, data);
}

pub fn getMetadataInTxn(self: anytype, txn: anytype, vector_id: u64, is_not_found: fn (anyerror) bool) !?[]const u8 {
    return loadMetadataRaw(self, txn, vector_id, is_not_found);
}

pub fn getMetadataManySortedInTxn(self: anytype, txn: anytype, vector_ids: []const u64, out_metadata: []?[]const u8) !void {
    const lookups = try self.alloc.alloc(FixedKeyLookup, vector_ids.len);
    defer self.alloc.free(lookups);
    const key_views = try self.alloc.alloc([]const u8, vector_ids.len);
    defer self.alloc.free(key_views);
    const values = try self.alloc.alloc(?[]const u8, vector_ids.len);
    defer self.alloc.free(values);
    try getMetadataManySortedInTxnWithScratch(self, txn, vector_ids, out_metadata, lookups, key_views, values);
}

/// Return transaction-owned metadata views without consulting or populating
/// the retained metadata cache. Single-pass callers such as exact scoring keep
/// the transaction alive for the complete scan and would otherwise pay a
/// clone/lock/eviction cycle for entries they never reuse.
pub fn getMetadataManySortedInTxnUncached(self: anytype, txn: anytype, vector_ids: []const u64, out_metadata: []?[]const u8) !void {
    const lookups = try self.alloc.alloc(FixedKeyLookup, vector_ids.len);
    defer self.alloc.free(lookups);
    const key_views = try self.alloc.alloc([]const u8, vector_ids.len);
    defer self.alloc.free(key_views);
    const values = try self.alloc.alloc(?[]const u8, vector_ids.len);
    defer self.alloc.free(values);
    try getMetadataManySortedInTxnWithScratchProfiled(
        self,
        txn,
        vector_ids,
        out_metadata,
        lookups,
        key_views,
        values,
        false,
        null,
        null,
        null,
    );
}

pub fn getMetadataManySortedInTxnWithScratch(
    self: anytype,
    txn: anytype,
    vector_ids: []const u64,
    out_metadata: []?[]const u8,
    lookup_storage: []FixedKeyLookup,
    key_views_storage: [][]const u8,
    values_storage: []?[]const u8,
) !void {
    return try getMetadataManySortedInTxnWithScratchProfiled(
        self,
        txn,
        vector_ids,
        out_metadata,
        lookup_storage,
        key_views_storage,
        values_storage,
        true,
        null,
        null,
        null,
    );
}

pub fn getMetadataManySortedInTxnWithScratchUncached(
    self: anytype,
    txn: anytype,
    vector_ids: []const u64,
    out_metadata: []?[]const u8,
    lookup_storage: []FixedKeyLookup,
    key_views_storage: [][]const u8,
    values_storage: []?[]const u8,
) !void {
    return try getMetadataManySortedInTxnWithScratchProfiled(
        self,
        txn,
        vector_ids,
        out_metadata,
        lookup_storage,
        key_views_storage,
        values_storage,
        false,
        null,
        null,
        null,
    );
}

fn getMetadataManySortedInTxnWithScratchProfiled(
    self: anytype,
    txn: anytype,
    vector_ids: []const u64,
    out_metadata: []?[]const u8,
    lookup_storage: []FixedKeyLookup,
    key_views_storage: [][]const u8,
    values_storage: []?[]const u8,
    comptime use_cache: bool,
    profile: ?*search_types.SearchProfile,
    now_fn_u64: ?*const fn () u64,
    elapsed_fn_u64: ?*const fn (u64) u64,
) !void {
    if (vector_ids.len != out_metadata.len) return error.InvalidArgument;
    if (lookup_storage.len < vector_ids.len) return error.InvalidArgument;
    if (key_views_storage.len < vector_ids.len) return error.InvalidArgument;
    if (values_storage.len < vector_ids.len) return error.InvalidArgument;
    for (out_metadata) |*slot| slot.* = null;
    if (vector_ids.len == 0) return;

    var lookup_count: usize = 0;
    const Index = comptime childType(@TypeOf(self));
    for (vector_ids, 0..) |vector_id, index| {
        // See loadMetadataRaw: this API returns views that remain live after
        // the function returns, so retained-cache adapters must use the
        // transaction-owned ordered read. Result population uses borrowed
        // handles where the lifetime is naturally bounded.
        if (use_cache and comptime !@hasDecl(Index, "borrowCachedMetadata")) {
            if (self.getCachedMetadata(vector_id)) |cached| {
                if (profile) |p| p.metadata_cache_hits += 1;
                out_metadata[index] = cached;
                continue;
            }
        }
        if (profile) |p| p.metadata_cache_misses += 1;
        var key: [10]u8 = undefined;
        _ = hbc.encodeVecMetaKey(&key, vector_id);
        lookup_storage[lookup_count] = .{
            .item_index = index,
            .vector_id = vector_id,
            .key = key,
        };
        lookup_count += 1;
    }
    if (lookup_count == 0) return;

    const lookups = lookup_storage[0..lookup_count];
    const key_views = key_views_storage[0..lookup_count];
    const values = values_storage[0..lookup_count];
    @memset(values, null);
    std.mem.sort(FixedKeyLookup, lookups, {}, lessFixedKeyLookup);
    for (lookups, 0..) |*lookup, i| key_views[i] = lookup.key[0..];

    const fill = if (use_cache) searchCacheFillForTxn(self, txn) else SearchCacheFill{ .guarded = false, .epoch = null };
    const miss_start = if (now_fn_u64) |now| now() else 0;
    if (comptime txnSupportsGetManySorted(@TypeOf(txn))) {
        try getNamespacedManySorted(self, txn, .vecs, key_views, values);
    } else {
        for (key_views, 0..) |key, i| {
            values[i] = txn.get(.vecs, key) catch |err| switch (err) {
                error.NotFound => null,
                else => if (isNotFoundGeneric(err)) null else return err,
            };
        }
    }
    if (profile) |p| p.metadata_cache_miss_ns += elapsed_fn_u64.?(miss_start);
    for (values, 0..) |maybe_value, i| {
        const value = maybe_value orelse continue;
        out_metadata[lookups[i].item_index] = if (use_cache)
            try cacheMetadataAfterLoad(self, lookups[i].vector_id, value, fill)
        else
            value;
    }
}

test "getMetadataManySortedInTxnWithScratch validates scratch capacity" {
    const TestIndex = struct {
        alloc: Allocator,

        fn getCachedMetadata(_: @This(), _: u64) ?[]const u8 {
            return null;
        }

        fn cacheMetadata(_: @This(), _: u64, metadata: []const u8) ![]const u8 {
            return metadata;
        }
    };

    const TestTxn = struct {
        pub fn getManySorted(_: @This(), _: anytype, _: []const []const u8, _: []?[]const u8) !void {}
    };

    var out_metadata: [2]?[]const u8 = .{ null, null };
    var lookups: [1]FixedKeyLookup = undefined;
    var key_views: [2][]const u8 = undefined;
    var values: [2]?[]const u8 = undefined;
    const index = TestIndex{ .alloc = std.testing.allocator };
    const txn = TestTxn{};

    try std.testing.expectError(
        error.InvalidArgument,
        getMetadataManySortedInTxnWithScratch(
            index,
            txn,
            &.{ 1, 2 },
            out_metadata[0..],
            lookups[0..],
            key_views[0..],
            values[0..],
        ),
    );
}

pub fn getNodeSplitRange(self: anytype, node_id: u64, is_not_found: fn (anyerror) bool) !?types.NodeSplitRange {
    var txn = try self.beginRuntimeReadTxn();
    defer txn.abort();
    return try loadNodeSplitRange(self, &txn, node_id, is_not_found);
}

pub fn classifyNodeForSplitInTxn(
    self: anytype,
    txn: anytype,
    node_id: u64,
    split_key: []const u8,
    is_not_found: fn (anyerror) bool,
) !types.NodeSplitClass {
    const maybe_range = try loadNodeSplitRange(self, txn, node_id, is_not_found);
    if (maybe_range) |range| {
        var owned = range;
        defer owned.deinit(self.alloc);
        return owned.classify(split_key);
    }
    var node = try loadNode(self, txn, node_id);
    defer node.deinit(self.alloc);
    const computed = try computeNodeSplitRange(self, txn, &node, is_not_found);
    if (computed) |range| {
        var owned = range;
        defer owned.deinit(self.alloc);
        return owned.classify(split_key);
    }
    return .unknown;
}

pub fn classifyNodeForSplit(
    self: anytype,
    node_id: u64,
    split_key: []const u8,
    is_not_found: fn (anyerror) bool,
) !types.NodeSplitClass {
    var txn = try self.beginRuntimeReadTxn();
    defer txn.abort();
    return try classifyNodeForSplitInTxn(self, &txn, node_id, split_key, is_not_found);
}

pub fn search(self: anytype, query: []const f32, k: usize, now_fn_u64: fn () u64, elapsed_fn_u64: fn (u64) u64) !search_results.SearchResults {
    const profiled = try searchProfiledRequest(self, .{ .query = query, .k = k }, now_fn_u64, elapsed_fn_u64);
    return profiled.results;
}

pub fn searchWithRequest(
    self: anytype,
    req: search_types.SearchRequest,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) !search_results.SearchResults {
    const profiled = try searchProfiledRequest(self, req, now_fn_u64, elapsed_fn_u64);
    return profiled.results;
}

pub fn searchProfiled(
    self: anytype,
    query: []const f32,
    k: usize,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) !search_types.ProfiledSearchResults {
    return searchProfiledRequest(self, .{ .query = query, .k = k }, now_fn_u64, elapsed_fn_u64);
}

pub fn searchProfiledRequest(
    self: anytype,
    req: search_types.SearchRequest,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) !search_types.ProfiledSearchResults {
    if (!search_types.requiresExhaustiveCoverage(req)) {
        return try searchProfiledRequestAttempt(self, req, null, false, null, null, now_fn_u64, elapsed_fn_u64);
    }

    const Index = comptime childType(@TypeOf(self));
    var pessimistic = false;
    while (true) {
        const capture_durable_snapshot = pessimistic and comptime @hasDecl(Index, "beginCompleteSnapshotRead");
        if (capture_durable_snapshot) {
            // The durable attempt captures both the publication metadata and
            // its MVCC transaction under the reader fence. It therefore has
            // no pre-fence token to invalidate and must terminate rather than
            // joining an unbounded retry loop behind queued publishers.
            notifyBeforeDurableSnapshotCaptureForTestIfSupported(self);
            var durable_generation: ?u64 = null;
            return searchProfiledRequestAttempt(
                self,
                req,
                null,
                true,
                &durable_generation,
                null,
                now_fn_u64,
                elapsed_fn_u64,
            ) catch |err| {
                if (err == error.IncompletePublishedSnapshot) {
                    if (durable_generation) |generation| {
                        noteIncompletePublishedSnapshotIfSupported(self, generation);
                    }
                }
                return err;
            };
        }
        const token = CompleteSnapshotAttempt{
            .snapshot = try loadStableSearchPublishedSnapshot(self, req.cancellation),
            .mutation_epoch = publishedMutationEpoch(self),
        };

        var native_search_view_bound = false;
        const profiled = searchProfiledRequestAttempt(
            self,
            req,
            token.snapshot,
            false,
            null,
            &native_search_view_bound,
            now_fn_u64,
            elapsed_fn_u64,
        ) catch |err| {
            const attempt_current = completeSnapshotAttemptStillCurrent(self, token);
            if (err == error.StalePublishedSnapshot or
                (err == error.IncompletePublishedSnapshot and
                    !attempt_current))
            {
                // The attempt overlapped a publisher. Retry under a short
                // reader fence to capture a durable MVCC transaction.
                // Traversal then runs cache-free after releasing the fence, so
                // writers are not serialized behind the O(N) exhaustive pass.
                pessimistic = true;
                continue;
            }
            if (err == error.IncompletePublishedSnapshot) {
                noteIncompletePublishedSnapshotIfSupported(self, token.snapshot.publish_generation);
            }
            return err;
        };

        // A native generation lease is already a complete MVCC snapshot. Its
        // query remains valid when a later writer toggles the broader cache /
        // publication epoch; retrying would discard useful work and can
        // starve reads under sustained ingestion. Legacy storage still needs
        // the broad-epoch validation because its topology and values are
        // captured independently.
        if (native_search_view_bound or completeSnapshotAttemptStillCurrent(self, token)) return profiled;

        var stale = profiled;
        stale.results.deinit();
        pessimistic = true;
    }
}

const CompleteSnapshotAttempt = struct {
    snapshot: SearchPublishedSnapshot,
    mutation_epoch: u64,
};

pub fn publishedMutationEpoch(self: anytype) u64 {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "publishedMutationEpoch")) return self.publishedMutationEpoch();
    return 0;
}

fn completeSnapshotAttemptStillCurrent(self: anytype, attempt: CompleteSnapshotAttempt) bool {
    return publishedSnapshotStillCurrent(self, attempt.snapshot) and
        publishedMutationEpoch(self) == attempt.mutation_epoch and
        (attempt.mutation_epoch & 1) == 0;
}

fn searchProfiledRequestAttempt(
    self: anytype,
    req: search_types.SearchRequest,
    expected_snapshot: ?SearchPublishedSnapshot,
    comptime capture_durable_snapshot: bool,
    captured_generation_out: ?*?u64,
    native_search_view_bound_out: ?*bool,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) anyerror!search_types.ProfiledSearchResults {
    if (native_search_view_bound_out) |out| out.* = false;
    var profile = search_types.SearchProfile{};
    const Index = comptime childType(@TypeOf(self));
    defer if (!capture_durable_snapshot and comptime @hasDecl(Index, "observeSearchCacheBenefit")) {
        // Full-precision exhaustive scans must not train quantized ANN scan
        // estimates upward for unrelated subsequent approximate requests.
        if (!(self.config.use_quantization and search_types.requiresExhaustiveCoverage(req)))
            self.observeSearchCacheBenefit(&profile);
    };
    const total_start = now_fn_u64();
    try search_types.checkCancelled(req);
    const coverage_policy = search_types.coveragePolicy(req);
    const exhaustive_coverage = coverage_policy == .complete_snapshot;
    var snapshot_fence_held = false;
    if (capture_durable_snapshot and comptime @hasDecl(Index, "beginCompleteSnapshotRead")) {
        try self.beginCompleteSnapshotRead(req.cancellation);
        snapshot_fence_held = true;
    }
    errdefer if (snapshot_fence_held) self.endCompleteSnapshotRead();

    var published_snapshot = if (capture_durable_snapshot)
        try loadStableSearchPublishedSnapshot(self, req.cancellation)
    else
        expected_snapshot orelse try loadStableSearchPublishedSnapshot(self, req.cancellation);
    // A stable empty generation performs no scan and must never queue behind
    // unrelated dense bandwidth. Its immutable snapshot is the query's
    // linearization point. Complete-coverage callers retry only when that
    // snapshot was invalidated before the empty result could be returned.
    while (published_snapshot.active_count == 0) {
        if (captured_generation_out) |out| out.* = published_snapshot.publish_generation;
        if (snapshot_fence_held) {
            self.endCompleteSnapshotRead();
            snapshot_fence_held = false;
        } else if (exhaustive_coverage and !publishedSnapshotStillCurrent(self, published_snapshot)) {
            published_snapshot = try loadStableSearchPublishedSnapshot(self, req.cancellation);
            continue;
        }
        var empty = search_results.SearchResults.init(self.alloc, req.k);
        empty.candidate_coverage = .exhausted;
        profile.total_ns = elapsed_fn_u64(total_start);
        return .{
            .results = empty,
            .profile = profile,
        };
    }
    // Legacy admission obtains a conservative permit before retaining a txn.
    // Native routing pins one immutable SearchView first: flat routing admits
    // its selected frontier once, while tree routing admits cumulative selected
    // leaf work progressively without changing score-dependent traversal.
    try search_types.checkCancelled(req);
    const admission_start = now_fn_u64();
    var search_admission = if (comptime @hasDecl(Index, "acquireSearchAdmission"))
        try self.acquireSearchAdmission(published_snapshot.active_count, published_snapshot.node_count, req)
    else {};
    profile.admission_wait_ns += elapsed_fn_u64(admission_start);
    if (comptime @hasDecl(Index, "noteSearchAdmissionProfile")) {
        self.noteSearchAdmissionProfile(&search_admission, &profile);
    }
    defer if (comptime @hasDecl(Index, "releaseSearchAdmission")) {
        self.releaseSearchAdmission(&search_admission);
    };
    // Native storage binds query topology and posting contents in one
    // immutable serving generation. Admission may have waited across one or
    // more publications, so replace the earlier lock-free estimate with the
    // topology owned by the generation that the transaction will consume.
    var search_view_bound = false;
    if (comptime @hasDecl(Index, "searchViewFromAdmission")) {
        if (self.searchViewFromAdmission(&search_admission)) |view| {
            published_snapshot.root_node = view.root_node;
            published_snapshot.active_count = view.active_count;
            published_snapshot.node_count = view.node_count;
            published_snapshot.publish_generation = view.publish_generation;
            published_snapshot.routing_generation = view.routing_generation;
            search_view_bound = true;
            if (native_search_view_bound_out) |out| out.* = true;
        }
    }
    if (captured_generation_out) |out| out.* = published_snapshot.publish_generation;
    if (published_snapshot.active_count == 0) {
        if (snapshot_fence_held) {
            self.endCompleteSnapshotRead();
            snapshot_fence_held = false;
        } else if (exhaustive_coverage and !search_view_bound and !publishedSnapshotStillCurrent(self, published_snapshot)) {
            return error.StalePublishedSnapshot;
        }
        var empty = search_results.SearchResults.init(self.alloc, req.k);
        empty.candidate_coverage = .exhausted;
        profile.total_ns = elapsed_fn_u64(total_start);
        return .{
            .results = empty,
            .profile = profile,
        };
    }
    var coverage_tracker = CompleteCoverageTracker.init(
        .{ .enabled = false, .held = false },
        published_snapshot.active_count,
    );
    defer if (coverage_tracker.claim_held) {
        // A normal early exit without a completed validation is retryable.
        finishCompleteCoverageValidationIfSupported(self, published_snapshot.publish_generation, false);
    };
    errdefer if (coverage_tracker.claim_held) {
        failCompleteCoverageValidationIfSupported(self, published_snapshot.publish_generation, error.CompleteCoverageValidationFailed);
        coverage_tracker.claim_held = false;
    };
    if (!capture_durable_snapshot) {
        coverage_tracker = CompleteCoverageTracker.init(
            try beginCompleteCoverageValidationIfSupported(
                self,
                exhaustive_coverage,
                published_snapshot.publish_generation,
                req.cancellation,
            ),
            published_snapshot.active_count,
        );
    }
    // The admission lease either owns legacy bandwidth or the native generation
    // whose selected scan work will be admitted below.
    try search_types.checkCancelled(req);
    const setup_start = total_start;
    const txn_start = now_fn_u64();
    var txn = if (comptime @hasDecl(Index, "beginRuntimeSearchTxnForCoverageWithAdmission"))
        try self.beginRuntimeSearchTxnForCoverageWithAdmission(&search_admission, exhaustive_coverage)
    else if (comptime @hasDecl(Index, "beginRuntimeSearchTxnForCoverage"))
        try self.beginRuntimeSearchTxnForCoverage(exhaustive_coverage)
    else
        try self.beginRuntimeSearchTxn();
    defer txn.abort();
    if (!capture_durable_snapshot and exhaustive_coverage and !search_view_bound and !publishedSnapshotStillCurrent(self, published_snapshot)) {
        return error.StalePublishedSnapshot;
    }
    if (snapshot_fence_held) {
        self.endCompleteSnapshotRead();
        snapshot_fence_held = false;
    }
    if (exhaustive_coverage) notifyCompleteSnapshotCapturedForTestIfSupported(self);
    if (capture_durable_snapshot) {
        // Validation can wait on another query's generation flight. Hold the
        // captured MVCC transaction, but never the publication fence, while
        // waiting so publishers remain independent of the O(N) traversal.
        coverage_tracker = CompleteCoverageTracker.init(
            try beginCompleteCoverageValidationIfSupported(
                self,
                exhaustive_coverage,
                published_snapshot.publish_generation,
                req.cancellation,
            ),
            published_snapshot.active_count,
        );
    }
    const use_search_cache = !capture_durable_snapshot;
    profile.runtime_txn_ns += elapsed_fn_u64(txn_start);
    const scratch_start = now_fn_u64();
    var scratch_handle = try self.acquireSearchScratch();
    profile.scratch_acquire_ns += elapsed_fn_u64(scratch_start);
    const scratch = &scratch_handle.scratch;
    const ScratchAdmission = struct {
        index: @TypeOf(self),
        handle: @TypeOf(&scratch_handle),
        fn reserve(context: *anyopaque, target: u64) !void {
            const admission: *@This() = @ptrCast(@alignCast(context));
            if (comptime @hasDecl(Index, "reserveSearchScratchBytes"))
                try admission.index.reserveSearchScratchBytes(admission.handle, target);
        }
    };
    var scratch_admission = ScratchAdmission{ .index = self, .handle = &scratch_handle };
    scratch.admission = .{ .context = &scratch_admission, .reserve = ScratchAdmission.reserve };
    scratch.global_subgroups.reset();
    defer {
        scratch.admission = null;
        scratch.global_subgroups.reset();
        if (exhaustive_coverage) scratch.clearExhaustiveWorkspace(self.alloc);
        if (comptime @hasDecl(Index, "refreshSearchScratchAccounting")) {
            self.refreshSearchScratchAccounting(&scratch_handle);
        }
        self.releaseSearchScratch(&scratch_handle);
    }
    const transformed_query = self.transformVector(req.query, scratch.transformed_query);
    const transformed_query_measure: f32 = switch (self.config.metric) {
        .l2_squared => vec.dot(req.query, req.query),
        .cosine => vec.norm(transformed_query),
        .inner_product => 0,
    };
    const exact_query_measure: f32 = switch (self.config.metric) {
        .l2_squared => vec.dot(req.query, req.query),
        .cosine => vec.norm(req.query),
        .inner_product => 0,
    };
    scratch.certified_query_norm_upper = if (exhaustive_coverage) vec.projectionQueryNormUpper(req.query) else 0;
    const search_width = req.search_width orelse self.config.search_width;
    const epsilon = req.epsilon orelse self.config.epsilon;
    const rerank_factor: usize = req.rerank_factor orelse search_mod.rerankFactor(epsilon);
    const should_rerank = !exhaustive_coverage and self.config.use_quantization and self.config.rerank_policy != .never;
    const candidate_limit: usize = if (should_rerank) req.k * rerank_factor else req.k;
    const candidate_capacity: usize = search_mod.candidateCapacity(search_width, self.metadata.branching_factor);
    const root_node_id = published_snapshot.root_node;

    // Complete-snapshot validation has index-sized workspace. Admit it before
    // route scratch can grow so a rejected exhaustive request leaves no new
    // retained buffers behind. Ordinary ANN skips this block and preserves
    // the compact route-then-scan admission shape.
    const previous_accounted_bytes = scratch_handle.accounted_bytes;
    if (exhaustive_coverage) {
        if (comptime @hasDecl(Index, "reserveSearchScratchBytes")) {
            const assignment_capacity = if (coverage_tracker.enabled)
                CompleteCoverageTracker.assignment_batch_size
            else
                0;
            const target_bytes = try scratch.projectedBytesForExhaustiveCoverage(
                published_snapshot.node_count,
                assignment_capacity,
            );
            try self.reserveSearchScratchBytes(&scratch_handle, target_bytes);
        }
    }
    errdefer if (exhaustive_coverage) {
        if (comptime @hasDecl(Index, "rollbackSearchScratchBytes")) {
            self.rollbackSearchScratchBytes(&scratch_handle, previous_accounted_bytes);
        }
    };
    try coverage_tracker.prepare(self, scratch);
    if (exhaustive_coverage) try scratch.resetCoverageVisited(self.alloc, published_snapshot.node_count);

    // Native flat routing is the bounded first admission phase. It reads only
    // the compact generation-owned centroid directory. Once the immutable
    // frontier is known, the adapter sums its authenticated per-posting costs
    // and obtains scan bandwidth before any candidate payload is touched.
    var ordered_lookup_ns: u64 = 0;
    const read_window = if (comptime builtin.is_test and @hasDecl(Index, "benchmarkPostingWindow")) Index.benchmarkPostingWindow() else 0;
    var ordered_frontier_end: usize = 0;
    var prepared_flat_selection: ?spfresh_index.FlatCentroidSelection = null;
    const use_flat_routing = spfresh_index.usesFlatCentroidDirectoryAtCount(&self.config, published_snapshot.active_count);
    if (use_flat_routing) {
        const search_width_usize: usize = @intCast(search_width);
        const missing_posting_slack = @max(@as(usize, 16), search_width_usize / 100);
        prepared_flat_selection = try spfresh_index.selectFlatPostingsAlloc(
            self,
            &txn,
            transformed_query,
            search_width_usize +| missing_posting_slack,
            &scratch_handle,
            &profile,
            coverage_policy,
            if (exhaustive_coverage or search_view_bound) .{
                .root_node = published_snapshot.root_node,
                .node_count = published_snapshot.node_count,
                .publish_generation = published_snapshot.routing_generation,
            } else null,
            req.cancellation,
            now_fn_u64,
            elapsed_fn_u64,
        );
        if (comptime @hasDecl(Index, "finalizeFlatSearchAdmission")) {
            const scan_admission_start = now_fn_u64();
            try self.finalizeFlatSearchAdmission(
                &search_admission,
                &txn,
                prepared_flat_selection.?.probes,
                req,
            );
            profile.scan_admission_wait_ns += elapsed_fn_u64(scan_admission_start);
            if (comptime @hasDecl(Index, "noteSearchAdmissionProfile")) {
                self.noteSearchAdmissionProfile(&search_admission, &profile);
            }
            // Cold reads are storage work. Exclude them from admission and
            // setup, and never prefetch the missing-posting slack or future
            // adaptive probe waves. Ordinary scoring owns any later reads.
            if (comptime @hasDecl(Index, "readAdmittedFlatPostings")) {
                if (search_admission.ordered_flat_reads) {
                    const frontier = prepared_flat_selection.?.probes;
                    const initial = if (self.config.flat_centroid_probe_count != 0)
                        @min(search_width_usize, self.config.flat_centroid_probe_count)
                    else
                        search_width_usize;
                    ordered_frontier_end = if (exhaustive_coverage) frontier.len else @min(initial, frontier.len);
                    const limit = if (read_window == 0) ordered_frontier_end else @min(read_window, ordered_frontier_end);
                    const lookup_start = now_fn_u64();
                    const queued = search_admission.scan_bandwidth_queue_ns;
                    try self.readAdmittedFlatPostings(&search_admission, &txn, frontier[0..limit], req);
                    ordered_lookup_ns = elapsed_fn_u64(lookup_start);
                    const wait_ns = search_admission.scan_bandwidth_queue_ns -| queued;
                    profile.scan_admission_wait_ns +|= wait_ns;
                    profile.native_leaf_lookup_ns += ordered_lookup_ns -| wait_ns;
                    self.noteSearchAdmissionProfile(&search_admission, &profile);
                }
            }
        }
    }

    hbc_runtime.beginSearchEpoch(self);
    defer hbc_runtime.endSearchEpoch(self);
    // Flat routing already selected its posting frontier. Warming the HBC
    // routing tree here would read and verify nodes outside that frontier.
    if (!use_flat_routing and use_search_cache and comptime @hasDecl(Index, "pinUpperTreeCache")) {
        try self.pinUpperTreeCache(&txn);
    }
    var filter_state = try search_types.RequestFilterState.init(self.alloc, req);
    defer filter_state.deinit(self.alloc);
    const global_plan_prepared = try prepareGlobalSubgroupPlan(self, &txn, &scratch_handle, req, &filter_state, coverage_policy, @intCast(@min(@as(u64, search_width) + 1, published_snapshot.node_count)));
    if (builtin.is_test) if (passage_rerank_probe) |probe| {
        probe.plans += @intFromBool(global_plan_prepared);
    };

    var approx_results = if (exhaustive_coverage)
        try search_results.ApproxSearchResults.initExactCapacity(self.alloc, req.k, candidate_limit)
    else
        try search_results.ApproxSearchResults.initCapacity(self.alloc, req.k, candidate_limit, candidate_limit);
    errdefer approx_results.deinit();
    if (comptime @hasDecl(childType(@TypeOf(self)), "nativeSkipStableOverflow")) {
        approx_results.skip_stable_overflow = !exhaustive_coverage and self.nativeSkipStableOverflow();
    }
    profile.setup_ns += elapsed_fn_u64(setup_start) -| ordered_lookup_ns;

    if (use_flat_routing) {
        const configured_probe_count = if (self.config.flat_centroid_probe_count != 0)
            self.config.flat_centroid_probe_count
        else
            @as(usize, @intCast(search_width));
        const initial_probe_limit = @max(configured_probe_count, @as(usize, 1));
        // The flat directory is compact (one id/radius plus a quantized
        // centroid per posting). Keep a bounded ordered frontier with slack so
        // selective filters can advance without rebuilding it; complete
        // snapshot requests retain the entire directory for their coverage
        // contract.
        const search_width_usize: usize = @intCast(search_width);
        const missing_posting_slack = @max(@as(usize, 16), search_width_usize / 100);
        const selection = prepared_flat_selection orelse try spfresh_index.selectFlatPostingsAlloc(
            self,
            &txn,
            transformed_query,
            search_width_usize +| missing_posting_slack,
            &scratch_handle,
            &profile,
            coverage_policy,
            if (exhaustive_coverage or search_view_bound) .{
                .root_node = published_snapshot.root_node,
                .node_count = published_snapshot.node_count,
                .publish_generation = published_snapshot.routing_generation,
            } else null,
            req.cancellation,
            now_fn_u64,
            elapsed_fn_u64,
        );
        const probes = selection.probes;
        const probe_count = probes.len;
        const effective_initial_probe_limit = if (exhaustive_coverage)
            probe_count
        else
            @min(initial_probe_limit, probe_count);

        var flat_leaves_scored: usize = 0;
        var previous_wave_end: usize = 0;
        var next_wave_end: usize = effective_initial_probe_limit;
        profile.traversal_initial_wave_leaves = @intCast(@min(next_wave_end, std.math.maxInt(u32)));
        for (probes[0..probe_count], 0..) |probe, i| {
            // Flat routing replaces the tree directory, not the caller's ANN
            // effort contract. Proof bounds may stop before search_width, but
            // weak spheres must not silently turn an approximate query into a
            // full posting scan. Filters retain the same bounded-effort
            // semantics as tree traversal.
            if (!exhaustive_coverage and flat_leaves_scored >= @as(usize, @intCast(search_width))) {
                profile.traversal_frontier_remaining = @intCast(selection.total_postings -| i);
                break;
            }
            const wave_boundary = i == next_wave_end and next_wave_end < probe_count;
            // Default initial effort can be the entire wave. Evaluate proof
            // bounds within it too; waiting until the next wave otherwise
            // reaches the ANN effort limit without checking a single bound.
            if (!exhaustive_coverage and i != 0 and (wave_boundary or i % 256 == 0)) {
                // The complete immutable directory carries a suffix minimum
                // over conservative posting-ball bounds. Compare it with the
                // kth-smallest upper endpoint already retained by the
                // quantized candidate shell: when the former is strictly
                // larger, no unseen vector can enter the public top-k. Dirty
                // or unresolved radii leave suffix_bounds_resolved false and
                // retain the established effort/fill behavior.
                if (!exhaustive_coverage and !global_plan_prepared and profile.subgroup_vectors_skipped == 0 and probe.suffix_bounds_resolved) {
                    profile.traversal_bound_resolutions += 1;
                    try scratch.ensureScoreCapacity(self.alloc, approx_results.items.items.len);
                    if (approxTopKUpperBound(
                        approx_results.items.items,
                        req.k,
                        scratch.distances,
                    )) |top_k_upper| {
                        profile.traversal_stop_lower_bound = probe.suffix_member_lower_bound;
                        profile.traversal_stop_result_upper_bound = top_k_upper;
                        if (probe.suffix_member_lower_bound > top_k_upper) {
                            profile.traversal_bound_stops += 1;
                            profile.traversal_frontier_remaining = @intCast(selection.total_postings -| i);
                            break;
                        }
                        profile.traversal_bound_overlap += 1;
                    } else {
                        profile.traversal_bound_fallbacks += 1;
                        profile.traversal_bound_incomplete_topk += 1;
                    }
                } else if (!exhaustive_coverage) {
                    profile.traversal_bound_resolutions += 1;
                    profile.traversal_bound_fallbacks += 1;
                    profile.traversal_bound_unresolved_frontier += 1;
                }
            }
            if (wave_boundary) {
                profile.traversal_waves += 1;
                profile.traversal_max_wave_leaves = @max(
                    profile.traversal_max_wave_leaves,
                    @as(u64, @intCast(next_wave_end - previous_wave_end)),
                );
                // A full candidate heap is not evidence that the selected
                // leaves contain the nearest neighbors. It only bounds the
                // retained shell. Continue honoring the caller's leaf-effort
                // budget unless the conservative suffix radius above proves
                // that every unseen posting is unable to cross public top-k.
                const explored = @max(flat_leaves_scored, 1);
                const eligible = @max(profile.traversal_eligible_vectors, 1);
                const still_needed = @max(candidate_limit -| approx_results.items.items.len, 1);
                const projected_more = std.math.divCeil(
                    usize,
                    still_needed *| explored,
                    @as(usize, @intCast(eligible)),
                ) catch probe_count;
                const current_wave = @max(next_wave_end - previous_wave_end, 1);
                const next_size = @max(current_wave, @min(projected_more, current_wave *| 2));
                previous_wave_end = next_wave_end;
                next_wave_end = @min(probe_count, next_wave_end +| next_size);
            }
            if (i % 64 == 0) try search_types.checkCancelled(req);
            profile.nodes_visited += 1;
            var native_lookup_start = now_fn_u64();
            if (comptime @hasDecl(Index, "rotateScanPermit")) {
                if (try self.rotateScanPermit(&search_admission, req)) {
                    profile.scan_admission_wait_ns += elapsed_fn_u64(native_lookup_start);
                    self.noteSearchAdmissionProfile(&search_admission, &profile);
                    native_lookup_start = now_fn_u64();
                }
            }
            // Test the same admitted frontier in bounded groups. Only
            // fetch a group after the stopping proof at its boundary. The
            // frontier, scoring order and adaptive effort are unchanged.
            if (comptime builtin.is_test and @hasDecl(Index, "benchmarkPostingWindow")) {
                if (read_window != 0 and i != 0 and i < ordered_frontier_end and i % read_window == 0) {
                    const queued = search_admission.scan_bandwidth_queue_ns;
                    const end = @min(ordered_frontier_end, i +| read_window);
                    try self.readAdmittedFlatPostings(&search_admission, &txn, probes[i..end], req);
                    const wait_ns = search_admission.scan_bandwidth_queue_ns -| queued;
                    profile.scan_admission_wait_ns +|= wait_ns;
                    profile.native_leaf_lookup_ns += elapsed_fn_u64(native_lookup_start) -| wait_ns;
                    self.noteSearchAdmissionProfile(&search_admission, &profile);
                    native_lookup_start = now_fn_u64();
                }
            }
            // The read above may have marked this probe as resident.
            const native_leaf = try loadNativeLeafScanForProbe(self, &txn, probes[i], &profile);
            profile.native_leaf_lookup_ns += elapsed_fn_u64(native_lookup_start);
            if (native_leaf) |native_scan| {
                defer native_scan.lease.release();
                profile.native_leaf_scan_hits += 1;
                try coverage_tracker.observe(self, &txn, scratch, probe.posting_id, native_scan.member_ids);
                try @This().scoreNativeLeafScan(
                    self,
                    &txn,
                    probe.posting_id,
                    native_scan,
                    transformed_query,
                    transformed_query_measure,
                    req.query,
                    exact_query_measure,
                    req,
                    &filter_state,
                    &approx_results,
                    scratch,
                    &profile,
                    use_search_cache,
                    now_fn_u64,
                    elapsed_fn_u64,
                );
                profile.leaves_explored += 1;
                flat_leaves_scored += 1;
                continue;
            }
            profile.native_leaf_scan_fallbacks += 1;
            const prior_leaf_score_ns = profile.leaf_score_ns;
            var leaf_handle = loadNodeReadHandleProfiledWithCachePolicy(self, &txn, probe.posting_id, &profile, use_search_cache, now_fn_u64, elapsed_fn_u64) catch |err| {
                try handleTraversalNodeLoadError(err, coverage_policy);
                continue;
            };
            var leaf_handle_active = true;
            defer if (leaf_handle_active) leaf_handle.deinit(self.alloc);
            const leaf = leaf_handle.ptr();
            if (!leaf.is_leaf) {
                leaf_handle.deinit(self.alloc);
                leaf_handle_active = false;
                if (exhaustive_coverage) return error.IncompletePublishedSnapshot;
                continue;
            }
            const leaf_posting = try posting.PostingStore.view(leaf);
            const member_ids = try posting.PostingStore.copyMemberIds(self.alloc, scratch, leaf_posting);
            try coverage_tracker.observe(self, &txn, scratch, leaf_posting.id, member_ids);
            const leaf_id = leaf_posting.id;
            const leaf_uses_nonquantized_payload = leaf_posting.usesNonQuantizedPayload();
            const leaf_has_fresh_stored_payload = leaf_posting.hasFreshStoredPayload();
            leaf_handle.deinit(self.alloc);
            leaf_handle_active = false;
            try @This().scoreLeafMemberIds(self, &txn, leaf_id, leaf_uses_nonquantized_payload, leaf_has_fresh_stored_payload, member_ids, null, null, null, transformed_query, transformed_query_measure, req.query, exact_query_measure, req, &filter_state, null, &approx_results, scratch, &profile, use_search_cache, now_fn_u64, elapsed_fn_u64);
            profile.fallback_leaf_score_ns += profile.leaf_score_ns - prior_leaf_score_ns;
            profile.leaves_explored += 1;
            flat_leaves_scored += 1;
        }

        if (!exhaustive_coverage and
            profile.traversal_frontier_remaining == 0 and
            probe_count < selection.total_postings)
        {
            profile.traversal_frontier_remaining = @intCast(selection.total_postings - probe_count);
        }

        if (flat_leaves_scored > previous_wave_end) {
            profile.traversal_waves += 1;
            profile.traversal_max_wave_leaves = @max(
                profile.traversal_max_wave_leaves,
                @as(u64, @intCast(flat_leaves_scored - previous_wave_end)),
            );
        }

        if (flat_leaves_scored > 0) {
            try validateCompleteCoverage(self, &txn, scratch, &coverage_tracker, published_snapshot.publish_generation);
            try drainGlobalSubgroups(self, &txn, scratch, req, transformed_query, &approx_results, &profile, true, now_fn_u64, elapsed_fn_u64);
            try finishCandidateScan(self, &search_admission, req, &profile, now_fn_u64, elapsed_fn_u64);
            if (should_rerank) {
                var reranked = try rerankResultsWithCachePolicy(self, &txn, &approx_results, req.query, exact_query_measure, req, &filter_state, scratch, &profile, use_search_cache, now_fn_u64, elapsed_fn_u64);
                approx_results.deinit();
                reranked.candidate_coverage = if (profile.traversal_frontier_remaining == 0 and profile.subgroup_vectors_skipped == 0) .exhausted else .more;
                profile.total_ns = elapsed_fn_u64(total_start);
                return .{ .results = reranked, .profile = profile };
            }

            var results = try approx_results.toFinalResults();
            approx_results.deinit();
            results.candidate_coverage = if (profile.traversal_frontier_remaining == 0 and profile.subgroup_vectors_skipped == 0) .exhausted else .more;
            results.sort();
            if (req.load_metadata) try populateMetadataWithCachePolicy(self, &txn, &results, use_search_cache);
            profile.total_ns = elapsed_fn_u64(total_start);
            return .{ .results = results, .profile = profile };
        }
    }

    // Flat-directory searches return above whenever they have a usable
    // frontier. Allocate the tree heap only for the tree route (or a genuinely
    // empty flat directory), avoiding redundant ungoverned work on the common
    // native flat path.
    var candidates = std.PriorityQueue(types.PriorityItem, void, search_types.candidateLessThan).initContext({});
    defer candidates.deinit(self.alloc);
    try candidates.ensureTotalCapacity(self.alloc, candidate_capacity);

    const root_start = now_fn_u64();
    var root_handle = loadNodeReadHandleProfiledWithCachePolicy(self, &txn, root_node_id, &profile, use_search_cache, now_fn_u64, elapsed_fn_u64) catch |err| switch (err) {
        error.NotFound => {
            if (exhaustive_coverage) return error.IncompletePublishedSnapshot;
            approx_results.deinit();
            var empty = search_results.SearchResults.init(self.alloc, req.k);
            empty.candidate_coverage = .exhausted;
            profile.total_ns = elapsed_fn_u64(total_start);
            return .{
                .results = empty,
                .profile = profile,
            };
        },
        else => |unhandled| return @as(anyerror!search_types.ProfiledSearchResults, unhandled),
    };
    var root_handle_active = true;
    defer if (root_handle_active) root_handle.deinit(self.alloc);
    profile.root_load_ns += elapsed_fn_u64(root_start);
    if (exhaustive_coverage and !scratch.markCoverageNodeVisited(root_node_id, published_snapshot.node_count)) {
        return error.IncompletePublishedSnapshot;
    }

    {
        const root = root_handle.ptr();
        if (root.is_leaf) {
            if (try admitAndLoadTreeLeafScan(self, &txn, &search_admission, root.id, req, &profile, now_fn_u64, elapsed_fn_u64)) |native_scan| {
                defer native_scan.lease.release();
                profile.native_leaf_scan_hits += 1;
                try coverage_tracker.observe(self, &txn, scratch, root.id, native_scan.member_ids);
                const leaf_id = root.id;
                root_handle.deinit(self.alloc);
                root_handle_active = false;
                try @This().scoreNativeLeafScan(
                    self,
                    &txn,
                    leaf_id,
                    native_scan,
                    transformed_query,
                    transformed_query_measure,
                    req.query,
                    exact_query_measure,
                    req,
                    &filter_state,
                    &approx_results,
                    scratch,
                    &profile,
                    use_search_cache,
                    now_fn_u64,
                    elapsed_fn_u64,
                );
                try validateCompleteCoverage(self, &txn, scratch, &coverage_tracker, published_snapshot.publish_generation);
                try drainGlobalSubgroups(self, &txn, scratch, req, transformed_query, &approx_results, &profile, true, now_fn_u64, elapsed_fn_u64);
                try finishCandidateScan(self, &search_admission, req, &profile, now_fn_u64, elapsed_fn_u64);
                if (should_rerank) {
                    var reranked = try rerankResultsWithCachePolicy(self, &txn, &approx_results, req.query, exact_query_measure, req, &filter_state, scratch, &profile, use_search_cache, now_fn_u64, elapsed_fn_u64);
                    approx_results.deinit();
                    if (profile.subgroup_vectors_skipped != 0) reranked.candidate_coverage = .more;
                    profile.total_ns = elapsed_fn_u64(total_start);
                    return .{ .results = reranked, .profile = profile };
                }
                var results = try approx_results.toFinalResults();
                approx_results.deinit();
                if (profile.subgroup_vectors_skipped != 0) results.candidate_coverage = .more;
                results.sort();
                if (req.load_metadata) try populateMetadataWithCachePolicy(self, &txn, &results, use_search_cache);
                profile.total_ns = elapsed_fn_u64(total_start);
                return .{ .results = results, .profile = profile };
            }
            profile.native_leaf_scan_fallbacks += 1;
            const prior_leaf_score_ns = profile.leaf_score_ns;
            const root_posting = try posting.PostingStore.view(root);
            const member_ids = try posting.PostingStore.copyMemberIds(self.alloc, scratch, root_posting);
            try coverage_tracker.observe(self, &txn, scratch, root_posting.id, member_ids);
            const leaf_id = root_posting.id;
            const leaf_uses_nonquantized_payload = root_posting.usesNonQuantizedPayload();
            const leaf_has_fresh_stored_payload = root_posting.hasFreshStoredPayload();
            root_handle.deinit(self.alloc);
            root_handle_active = false;
            @This().scoreLeafMemberIds(self, &txn, leaf_id, leaf_uses_nonquantized_payload, leaf_has_fresh_stored_payload, member_ids, null, null, null, transformed_query, transformed_query_measure, req.query, exact_query_measure, req, &filter_state, null, &approx_results, scratch, &profile, use_search_cache, now_fn_u64, elapsed_fn_u64) catch |err| switch (err) {
                error.NotFound => {
                    if (coverage_policy == .complete_snapshot) return error.IncompletePublishedSnapshot;
                    approx_results.deinit();
                    var empty = search_results.SearchResults.init(self.alloc, req.k);
                    empty.candidate_coverage = .exhausted;
                    profile.total_ns = elapsed_fn_u64(total_start);
                    return .{
                        .results = empty,
                        .profile = profile,
                    };
                },
                else => |unhandled| return @as(anyerror!search_types.ProfiledSearchResults, unhandled),
            };
            profile.fallback_leaf_score_ns += profile.leaf_score_ns - prior_leaf_score_ns;
            try validateCompleteCoverage(self, &txn, scratch, &coverage_tracker, published_snapshot.publish_generation);
            try drainGlobalSubgroups(self, &txn, scratch, req, transformed_query, &approx_results, &profile, true, now_fn_u64, elapsed_fn_u64);
            try finishCandidateScan(self, &search_admission, req, &profile, now_fn_u64, elapsed_fn_u64);
            if (should_rerank) {
                var reranked = try rerankResultsWithCachePolicy(self, &txn, &approx_results, req.query, exact_query_measure, req, &filter_state, scratch, &profile, use_search_cache, now_fn_u64, elapsed_fn_u64);
                approx_results.deinit();
                reranked.candidate_coverage = .exhausted;
                profile.total_ns = elapsed_fn_u64(total_start);
                return .{ .results = reranked, .profile = profile };
            }
            var results = try approx_results.toFinalResults();
            approx_results.deinit();
            results.candidate_coverage = .exhausted;
            results.sort();
            if (req.load_metadata) try populateMetadataWithCachePolicy(self, &txn, &results, use_search_cache);
            profile.total_ns = elapsed_fn_u64(total_start);
            return .{ .results = results, .profile = profile };
        }

        try scratch.ensureMemberIdCapacity(self.alloc, root.children.len);
        const root_child_ids = scratch.member_ids[0..root.children.len];
        @memcpy(root_child_ids, root.children);
        const root_id = root.id;
        const root_uses_nonquantized_payload = usesNonQuantizedPayload(root);
        root_handle.deinit(self.alloc);
        root_handle_active = false;
        try addChildCandidatesFromIds(self, &txn, root_id, root_uses_nonquantized_payload, root_child_ids, transformed_query, transformed_query_measure, &candidates, scratch, &profile, coverage_policy, use_search_cache, now_fn_u64, elapsed_fn_u64);
    }

    var beam_state = search_mod.BeamSearchState{};
    const initial_wave_leaves: u32 = @min(search_width, @max(@as(u32, 4), @min(@as(u32, @intCast(req.k)), @as(u32, 16))));
    var previous_wave_leaf: u32 = 0;
    var next_wave_leaf: u32 = initial_wave_leaves;
    profile.traversal_initial_wave_leaves = initial_wave_leaves;
    var traversal_stopped_early = false;
    while (true) {
        try search_types.checkCancelled(req);
        // Best-effort search avoids the exhaustive visited bitmap on its hot
        // path, but still needs a corruption ceiling: a valid strict tree can
        // never pop more nodes than the published node high-water mark.
        if (!exhaustive_coverage and profile.nodes_visited >= published_snapshot.node_count) {
            traversal_stopped_early = true;
            break;
        }
        if (!exhaustive_coverage and beam_state.leaves_explored >= next_wave_leaf) {
            profile.traversal_waves += 1;
            profile.traversal_max_wave_leaves = @max(profile.traversal_max_wave_leaves, next_wave_leaf - previous_wave_leaf);
            if (next_wave_leaf < search_width) {
                const explored = @max(beam_state.leaves_explored, 1);
                const eligible = @max(profile.traversal_eligible_vectors, 1);
                const still_needed = @max(candidate_limit -| approx_results.items.items.len, 1);
                const projected_more_u64 = std.math.divCeil(
                    u64,
                    @as(u64, @intCast(still_needed)) *| explored,
                    eligible,
                ) catch @as(u64, search_width);
                const current_wave = @max(next_wave_leaf - previous_wave_leaf, 1);
                const projected_more: u32 = @intCast(@min(projected_more_u64, std.math.maxInt(u32)));
                const next_size = @max(current_wave, @min(projected_more, current_wave *| 2));
                previous_wave_leaf = next_wave_leaf;
                next_wave_leaf = @min(search_width, next_wave_leaf +| next_size);
            }
        }
        var candidate = candidates.pop() orelse break;
        if (!exhaustive_coverage and search_mod.shouldStopBeamSearch(&beam_state, search_width)) {
            traversal_stopped_early = true;
            break;
        }
        if (exhaustive_coverage and !scratch.markCoverageNodeVisited(candidate.id, published_snapshot.node_count)) {
            return error.IncompletePublishedSnapshot;
        }
        profile.nodes_visited += 1;

        var node_handle = loadNodeReadHandleProfiledWithCachePolicy(self, &txn, candidate.id, &profile, use_search_cache, now_fn_u64, elapsed_fn_u64) catch |err| {
            try handleTraversalNodeLoadError(err, coverage_policy);
            continue;
        };
        var node_handle_active = true;
        defer if (node_handle_active) node_handle.deinit(self.alloc);
        const node = node_handle.ptr();
        if (!candidate.bound_resolved) {
            profile.traversal_bound_resolutions += 1;
            // Mutable ancestors are intentionally not used as proof objects:
            // foreground appends update a posting without rewriting its whole
            // ancestor chain. Resolve/expand those internal nodes first, then
            // order the resulting leaf frontier by durable posting radii.
            const angular_bounds = if (comptime @hasDecl(Index, "nativeAngularBoundsEnabled")) self.nativeAngularBoundsEnabled() else false;
            if (node.is_leaf and (self.config.metric == .l2_squared or (angular_bounds and self.config.metric == .cosine))) {
                const chord_lower = subtreeLowerBound(
                    self.config.metric,
                    transformed_query_measure,
                    candidate,
                    node.centroid,
                    node.covering_radius,
                );
                const lower = if (chord_lower != null and angular_bounds and self.config.metric == .cosine)
                    posting.cosineAngularLowerBound(candidate.distance - candidate.error_bound, node.covering_radius)
                else
                    chord_lower;
                if (lower) |lower_bound| {
                    candidate.lower_bound = lower_bound;
                    candidate.bound_resolved = true;
                    candidate.is_leaf = node.is_leaf;
                } else {
                    profile.traversal_bound_fallbacks += 1;
                    candidate.bound_resolved = true;
                }
            } else {
                profile.traversal_bound_fallbacks += 1;
                candidate.bound_resolved = true;
            }
        }
        const allow_dynamic_pruning = !exhaustive_coverage and !global_plan_prepared and self.config.metric != .inner_product;
        if (allow_dynamic_pruning and !node.is_leaf and search_mod.shouldBreakOnInternalCandidate(candidate, &approx_results)) {
            node_handle.deinit(self.alloc);
            node_handle_active = false;
            traversal_stopped_early = true;
            break;
        }
        if (allow_dynamic_pruning and !node.is_leaf and search_mod.shouldSkipInternalCandidate(candidate, &approx_results, &beam_state, epsilon)) {
            node_handle.deinit(self.alloc);
            node_handle_active = false;
            continue;
        }

        if (node.is_leaf) {
            if (allow_dynamic_pruning and search_mod.shouldSkipLeafCandidate(candidate, &approx_results, &beam_state, epsilon)) {
                node_handle.deinit(self.alloc);
                node_handle_active = false;
                continue;
            }
            if (try admitAndLoadTreeLeafScan(self, &txn, &search_admission, node.id, req, &profile, now_fn_u64, elapsed_fn_u64)) |native_scan| {
                defer native_scan.lease.release();
                profile.native_leaf_scan_hits += 1;
                const leaf_id = node.id;
                node_handle.deinit(self.alloc);
                node_handle_active = false;
                try coverage_tracker.observe(self, &txn, scratch, leaf_id, native_scan.member_ids);
                try @This().scoreNativeLeafScan(
                    self,
                    &txn,
                    leaf_id,
                    native_scan,
                    transformed_query,
                    transformed_query_measure,
                    req.query,
                    exact_query_measure,
                    req,
                    &filter_state,
                    &approx_results,
                    scratch,
                    &profile,
                    use_search_cache,
                    now_fn_u64,
                    elapsed_fn_u64,
                );
                search_mod.noteLeafExplored(&beam_state);
                profile.leaves_explored += 1;
                continue;
            }
            profile.native_leaf_scan_fallbacks += 1;
            const prior_leaf_score_ns = profile.leaf_score_ns;
            const leaf_posting = try posting.PostingStore.view(node);
            const member_ids = try posting.PostingStore.copyMemberIds(self.alloc, scratch, leaf_posting);
            try coverage_tracker.observe(self, &txn, scratch, leaf_posting.id, member_ids);
            const leaf_id = leaf_posting.id;
            const leaf_uses_nonquantized_payload = leaf_posting.usesNonQuantizedPayload();
            const leaf_has_fresh_stored_payload = leaf_posting.hasFreshStoredPayload();
            node_handle.deinit(self.alloc);
            node_handle_active = false;
            try @This().scoreLeafMemberIds(self, &txn, leaf_id, leaf_uses_nonquantized_payload, leaf_has_fresh_stored_payload, member_ids, null, null, null, transformed_query, transformed_query_measure, req.query, exact_query_measure, req, &filter_state, null, &approx_results, scratch, &profile, use_search_cache, now_fn_u64, elapsed_fn_u64);
            profile.fallback_leaf_score_ns += profile.leaf_score_ns - prior_leaf_score_ns;
            search_mod.noteLeafExplored(&beam_state);
            profile.leaves_explored += 1;
        } else {
            try scratch.ensureMemberIdCapacity(self.alloc, node.children.len);
            const child_ids = scratch.member_ids[0..node.children.len];
            @memcpy(child_ids, node.children);
            const node_id = node.id;
            const node_uses_nonquantized_payload = usesNonQuantizedPayload(node);
            node_handle.deinit(self.alloc);
            node_handle_active = false;
            try addChildCandidatesFromIds(self, &txn, node_id, node_uses_nonquantized_payload, child_ids, transformed_query, transformed_query_measure, &candidates, scratch, &profile, coverage_policy, use_search_cache, now_fn_u64, elapsed_fn_u64);
        }
    }

    profile.traversal_frontier_remaining = @intCast(candidates.count() + @intFromBool(traversal_stopped_early));

    try validateCompleteCoverage(self, &txn, scratch, &coverage_tracker, published_snapshot.publish_generation);
    try drainGlobalSubgroups(self, &txn, scratch, req, transformed_query, &approx_results, &profile, true, now_fn_u64, elapsed_fn_u64);
    try finishCandidateScan(self, &search_admission, req, &profile, now_fn_u64, elapsed_fn_u64);

    if (should_rerank) {
        var reranked = try rerankResultsWithCachePolicy(self, &txn, &approx_results, req.query, exact_query_measure, req, &filter_state, scratch, &profile, use_search_cache, now_fn_u64, elapsed_fn_u64);
        approx_results.deinit();
        reranked.candidate_coverage = if (profile.traversal_frontier_remaining == 0 and profile.subgroup_vectors_skipped == 0) .exhausted else .more;
        profile.total_ns = elapsed_fn_u64(total_start);
        return .{ .results = reranked, .profile = profile };
    }

    var results = try approx_results.toFinalResults();
    approx_results.deinit();
    results.candidate_coverage = if (profile.traversal_frontier_remaining == 0 and profile.subgroup_vectors_skipped == 0) .exhausted else .more;
    results.sort();
    if (req.load_metadata) try populateMetadataWithCachePolicy(self, &txn, &results, use_search_cache);
    profile.total_ns = elapsed_fn_u64(total_start);
    return .{ .results = results, .profile = profile };
}

fn publishSearchStateIfSupported(self: anytype) !void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "shouldPublishSearchStateAfterWrite")) {
        if (!self.shouldPublishSearchStateAfterWrite()) return;
    }
    if (comptime @hasDecl(Index, "refreshPublishedSearchStateIo")) {
        try self.refreshPublishedSearchStateIo();
    } else if (comptime @hasDecl(Index, "refreshPublishedSearchState")) {
        self.refreshPublishedSearchState();
    }
}

fn beginPublishSearchStateIfSupported(self: anytype) !bool {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "shouldPublishSearchStateAfterWrite")) {
        if (!self.shouldPublishSearchStateAfterWrite()) return false;
    }
    if (comptime @hasDecl(Index, "beginPublishedSearchStateRefreshIo")) {
        try self.beginPublishedSearchStateRefreshIo();
        return true;
    }
    if (comptime @hasDecl(Index, "beginPublishedSearchStateRefresh")) {
        self.beginPublishedSearchStateRefresh();
        return true;
    }
    return false;
}

fn finishPublishSearchStateIfSupported(self: anytype, publishing: bool) !void {
    if (!publishing) {
        try publishSearchStateIfSupported(self);
        return;
    }
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "finishPublishedSearchStateRefresh")) {
        self.finishPublishedSearchStateRefresh();
    }
}

fn markPublishSearchStateCommittingIfSupported(self: anytype, publishing: bool) !void {
    if (!publishing) return;
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "markPublishedSearchStateCommitting")) {
        try self.markPublishedSearchStateCommitting();
    }
}

fn abortPublishSearchStateIfSupported(self: anytype, publishing: bool) void {
    if (!publishing) return;
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "abortPublishedSearchStateRefresh")) {
        self.abortPublishedSearchStateRefresh();
    }
}

const SearchPublishedSnapshot = struct {
    root_node: u64,
    active_count: u64,
    node_count: u64,
    publish_generation: u64,
    routing_generation: u64,
};

fn waitForStableSearchPublicationIfSupported(
    self: anytype,
    generation: u64,
    cancellation: ?search_types.CancellationToken,
) !void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "waitForPublishedSearchState")) {
        return try self.waitForPublishedSearchState(generation, cancellation);
    }
    if (cancellation) |token| if (token.isCancelled()) return error.Cancelled;
    if (builtin.os.tag == .freestanding) {
        std.atomic.spinLoopHint();
    } else {
        @import("antfly_platform").time.yieldNow();
    }
}

fn loadStableSearchPublishedSnapshot(
    self: anytype,
    cancellation: ?search_types.CancellationToken,
) !SearchPublishedSnapshot {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "boundSearchView")) {
        if (self.boundSearchView()) |view| return .{
            .root_node = view.root_node,
            .active_count = view.active_count,
            .node_count = view.node_count,
            .publish_generation = view.publish_generation,
            .routing_generation = view.routing_generation,
        };
    }
    if (comptime !@hasDecl(Index, "publishedGeneration")) {
        return .{
            .root_node = searchRootNode(self),
            .active_count = self.metadata.active_count,
            .node_count = self.metadata.node_count,
            .publish_generation = 0,
            .routing_generation = 0,
        };
    }

    while (true) {
        const generation = self.publishedGeneration();
        if ((generation & 1) != 0) {
            try waitForStableSearchPublicationIfSupported(self, generation, cancellation);
            continue;
        }
        const snapshot: SearchPublishedSnapshot = .{
            .root_node = self.publishedRootNode(),
            .active_count = self.publishedActiveCount(),
            .node_count = self.publishedNodeCount(),
            .publish_generation = generation,
            .routing_generation = generation,
        };
        const generation_after = self.publishedGeneration();
        if (generation == generation_after and (generation_after & 1) == 0) return snapshot;
        try waitForStableSearchPublicationIfSupported(self, generation_after, cancellation);
    }
}

fn publishedSnapshotStillCurrent(self: anytype, snapshot: SearchPublishedSnapshot) bool {
    const Index = comptime childType(@TypeOf(self));
    if (comptime !@hasDecl(Index, "publishedGeneration")) return true;
    return self.publishedGeneration() == snapshot.publish_generation;
}

fn notifyCompleteSnapshotCapturedForTestIfSupported(self: anytype) void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "notifyCompleteSnapshotCapturedForTest")) {
        self.notifyCompleteSnapshotCapturedForTest();
    }
}

fn notifyBeforeDurableSnapshotCaptureForTestIfSupported(self: anytype) void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "notifyBeforeDurableSnapshotCaptureForTest")) {
        self.notifyBeforeDurableSnapshotCaptureForTest();
    }
}

fn noteIncompletePublishedSnapshotIfSupported(self: anytype, generation: u64) void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "noteIncompletePublishedSnapshotForGeneration")) {
        self.noteIncompletePublishedSnapshotForGeneration(generation);
    } else if (comptime @hasDecl(Index, "noteIncompletePublishedSnapshot")) {
        self.noteIncompletePublishedSnapshot();
    }
}

const CompleteCoverageValidationClaim = struct {
    enabled: bool,
    held: bool,
};

fn beginCompleteCoverageValidationIfSupported(
    self: anytype,
    exhaustive: bool,
    generation: u64,
    cancellation: ?search_types.CancellationToken,
) !CompleteCoverageValidationClaim {
    if (!exhaustive) return .{ .enabled = false, .held = false };
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "beginCompleteCoverageValidation")) {
        const claimed = try self.beginCompleteCoverageValidation(generation, cancellation);
        return .{ .enabled = claimed, .held = claimed };
    }
    if (comptime @hasDecl(Index, "completeCoverageAlreadyValidated")) {
        return .{
            .enabled = !self.completeCoverageAlreadyValidated(generation),
            .held = false,
        };
    }
    return .{ .enabled = true, .held = false };
}

fn finishCompleteCoverageValidationIfSupported(self: anytype, generation: u64, validated: bool) void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "finishCompleteCoverageValidation")) {
        self.finishCompleteCoverageValidation(generation, validated);
    } else if (validated and comptime @hasDecl(Index, "noteCompleteCoverageValidated")) {
        self.noteCompleteCoverageValidated(generation);
    }
}

fn failCompleteCoverageValidationIfSupported(self: anytype, generation: u64, err: anyerror) void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "failCompleteCoverageValidation")) {
        self.failCompleteCoverageValidation(generation, err);
    } else if (comptime @hasDecl(Index, "finishCompleteCoverageValidation")) {
        // Legacy adapters cannot preserve a terminal failure for waiters, but
        // must still release the elected producer claim.
        self.finishCompleteCoverageValidation(generation, false);
    }
}

const CompleteCoverageTracker = struct {
    const assignment_batch_size: usize = 8_192;

    enabled: bool,
    claim_held: bool,
    expected_count: u64,
    observed_count: u64 = 0,
    assignment_count: usize = 0,

    fn init(claim: CompleteCoverageValidationClaim, expected_count: u64) CompleteCoverageTracker {
        return .{
            .enabled = claim.enabled,
            .claim_held = claim.held,
            .expected_count = expected_count,
        };
    }

    fn prepare(self: *CompleteCoverageTracker, index: anytype, scratch: anytype) !void {
        if (!self.enabled) return;
        try scratch.ensureCoverageMemberCapacity(index.alloc, assignment_batch_size);
        try scratch.ensureLookupCapacity(index.alloc, assignment_batch_size);
    }

    fn observe(
        self: *CompleteCoverageTracker,
        index: anytype,
        txn: anytype,
        scratch: anytype,
        leaf_id: u64,
        member_ids: []const u64,
    ) !void {
        if (!self.enabled) return;
        self.observed_count = std.math.add(u64, self.observed_count, @intCast(member_ids.len)) catch
            return error.IncompletePublishedSnapshot;
        if (self.observed_count > self.expected_count) return error.IncompletePublishedSnapshot;
        if (member_ids.len == 0) return;

        // Detect same-posting duplicates exactly without coupling the global
        // validation batch size to a leaf's fanout.
        try scratch.ensureVectorIdCapacity(index.alloc, member_ids.len);
        const sorted_ids = scratch.vector_ids[0..member_ids.len];
        @memcpy(sorted_ids, member_ids);
        std.mem.sort(u64, sorted_ids, {}, std.sort.asc(u64));
        for (sorted_ids[1..], sorted_ids[0 .. sorted_ids.len - 1]) |current, previous| {
            if (current == previous) return error.IncompletePublishedSnapshot;
        }

        for (member_ids) |member_id| {
            if (self.assignment_count == assignment_batch_size) {
                try self.flushAssignments(index, txn, scratch);
            }
            scratch.coverage_members[self.assignment_count] = .{
                .vector_id = member_id,
                .leaf_id = leaf_id,
            };
            self.assignment_count += 1;
        }
    }

    fn flushAssignments(self: *CompleteCoverageTracker, index: anytype, txn: anytype, scratch: anytype) !void {
        if (self.assignment_count == 0) return;
        const assignments = scratch.coverage_members[0..self.assignment_count];
        std.mem.sort(search_runtime.CoverageMember, assignments, {}, struct {
            fn lessThan(_: void, lhs: search_runtime.CoverageMember, rhs: search_runtime.CoverageMember) bool {
                return lhs.vector_id < rhs.vector_id;
            }
        }.lessThan);
        for (assignments[1..], assignments[0 .. assignments.len - 1]) |current, previous| {
            if (current.vector_id == previous.vector_id) return error.IncompletePublishedSnapshot;
        }

        const lookups = scratch.lookups[0..assignments.len];
        const key_views = scratch.key_views[0..assignments.len];
        const values = scratch.values[0..assignments.len];
        for (assignments, 0..) |assignment, i| {
            lookups[i].vector_id = assignment.vector_id;
            _ = hbc.encodeVecLeafKey(&lookups[i].key, assignment.vector_id);
            key_views[i] = lookups[i].key[0..];
        }
        try getNamespacedManySorted(index, txn, .vecs, key_views, values);
        for (assignments, values) |assignment, maybe_value| {
            const value = maybe_value orelse return error.IncompletePublishedSnapshot;
            if (value.len < @sizeOf(u64) or std.mem.readInt(u64, value[0..8], .little) != assignment.leaf_id) {
                return error.IncompletePublishedSnapshot;
            }
        }
        self.assignment_count = 0;
    }

    pub fn validate(self: *CompleteCoverageTracker, index: anytype, txn: anytype, scratch: anytype) !void {
        if (!self.enabled) return;
        if (self.observed_count != self.expected_count) return error.IncompletePublishedSnapshot;
        return self.flushAssignments(index, txn, scratch);
    }
};

fn validateCompleteCoverage(
    self: anytype,
    txn: anytype,
    scratch: anytype,
    tracker: *CompleteCoverageTracker,
    generation: u64,
) !void {
    try tracker.validate(self, txn, scratch);
    if (!tracker.enabled) return;
    finishCompleteCoverageValidationIfSupported(self, generation, true);
    tracker.claim_held = false;
    tracker.enabled = false;
}

fn searchRootNode(self: anytype) u64 {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "publishedRootNode")) {
        return self.publishedRootNode();
    }
    return self.metadata.root_node;
}

pub fn addChildCandidates(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    query: []const f32,
    query_measure: f32,
    candidates: *std.PriorityQueue(types.PriorityItem, void, search_types.candidateLessThan),
    scratch: anytype,
    profile: *search_types.SearchProfile,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) !void {
    try scratch.ensureMemberIdCapacity(self.alloc, node.children.len);
    const child_ids = scratch.member_ids[0..node.children.len];
    @memcpy(child_ids, node.children);
    return try addChildCandidatesFromIds(self, txn, node.id, usesNonQuantizedPayload(node), child_ids, query, query_measure, candidates, scratch, profile, .best_effort, true, now_fn_u64, elapsed_fn_u64);
}

fn addChildCandidatesFromIds(
    self: anytype,
    txn: anytype,
    node_id: u64,
    uses_nonquantized_payload: bool,
    child_ids: []const u64,
    query: []const f32,
    query_measure: f32,
    candidates: *std.PriorityQueue(types.PriorityItem, void, search_types.candidateLessThan),
    scratch: anytype,
    profile: *search_types.SearchProfile,
    coverage_policy: search_types.CoveragePolicy,
    comptime use_search_cache: bool,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) !void {
    const start = now_fn_u64();
    defer profile.child_expand_ns += elapsed_fn_u64(start);
    const child_count = child_ids.len;
    if (self.config.use_quantization) {
        if (try loadQuantizedReadHandleProfiledWithCachePolicy(self, txn, node_id, uses_nonquantized_payload, child_count, profile, use_search_cache, now_fn_u64, elapsed_fn_u64, isNotFoundGeneric)) |quantized_handle| {
            defer {
                var handle = quantized_handle;
                handle.deinit(self.alloc);
            }
            const quantized = quantized_handle.ptr();
            profile.approx_nodes_expanded += 1;

            const count = child_count;
            // Pressure reclamation can free oversized scalar outputs between
            // requests. Tree scoring owns its score-plane capacity separately
            // from member IDs and cannot rely on a previous flat/leaf scorer.
            // Only grow these two scalar planes, not the vector-fetch matrix.
            try scratch.ensureScoreCapacity(self.alloc, count);
            const distances = scratch.distances[0..count];
            const error_bounds = scratch.error_bounds[0..count];

            try self.estimateQuantizedDistances(quantized, query, query_measure, distances, error_bounds, &scratch.estimate);
            for (child_ids, 0..) |child_id, i| {
                _ = error_bounds[i];
                try candidates.push(self.alloc, .{
                    .id = child_id,
                    .distance = distances[i],
                    .error_bound = error_bounds[i],
                    .bound_resolved = false,
                });
            }
            return;
        }
    }

    for (child_ids) |child_id| {
        if (use_search_cache) {
            if (try borrowSearchCachedNodeHandle(self, txn, child_id)) |cached_handle| {
                defer {
                    var handle = cached_handle;
                    handle.deinit(self.alloc);
                }
                const dist = vec.distanceToQuery(query, query_measure, cached_handle.ptr().centroid, self.config.metric);
                try candidates.push(self.alloc, .{ .id = child_id, .distance = dist, .error_bound = 0, .bound_resolved = false });
                continue;
            }
        }

        var child_handle = loadNodeReadHandleWithCachePolicy(self, txn, child_id, use_search_cache) catch |err| {
            try handleTraversalNodeLoadError(err, coverage_policy);
            continue;
        };
        defer child_handle.deinit(self.alloc);
        const dist = vec.distanceToQuery(query, query_measure, child_handle.ptr().centroid, self.config.metric);
        try candidates.push(self.alloc, .{ .id = child_id, .distance = dist, .error_bound = 0, .bound_resolved = false });
    }
}

pub fn scoreLeafMembers(
    self: anytype,
    txn: anytype,
    leaf: *const types.Node,
    approx_query: []const f32,
    approx_query_measure: f32,
    exact_query: []const f32,
    exact_query_measure: f32,
    req: search_types.SearchRequest,
    filter_state: *const search_types.RequestFilterState,
    results: *search_results.ApproxSearchResults,
    scratch: anytype,
    profile: *search_types.SearchProfile,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) !void {
    const leaf_posting = try posting.PostingStore.view(leaf);
    const member_ids = try posting.PostingStore.copyMemberIds(self.alloc, scratch, leaf_posting);
    return try @This().scoreLeafMemberIds(self, txn, leaf_posting.id, leaf_posting.usesNonQuantizedPayload(), leaf_posting.hasFreshStoredPayload(), member_ids, null, null, null, approx_query, approx_query_measure, exact_query, exact_query_measure, req, filter_state, null, results, scratch, profile, true, now_fn_u64, elapsed_fn_u64);
}

fn noteLeafScanBytes(
    profile: *search_types.SearchProfile,
    vector_count: usize,
    bytes_per_vector: u64,
) void {
    const bytes = @as(u64, @intCast(vector_count)) *| bytes_per_vector;
    profile.max_leaf_scan_bytes = @max(profile.max_leaf_scan_bytes, bytes);
    profile.leaf_scan_bytes +|= bytes;
}

/// Eight scores feed the existing SIMD heap-admission gate immediately.
/// Neither leaf-sized output arrays nor identity-position arrays are written.
const NativeCandidateScoreSink = CandidateScoreSink(true);
const NoCopyCandidateScoreSink = CandidateScoreSink(false);

fn prepareGlobalSubgroupPlan(self: anytype, txn: anytype, handle: anytype, req: search_types.SearchRequest, filter: *const search_types.RequestFilterState, coverage: search_types.CoveragePolicy, max_leaves: usize) !bool {
    const Index = childType(@TypeOf(self));
    if (comptime !@hasDecl(Index, "nativeGlobalSubgroupRoutingEnabled")) return false;
    if (!self.nativeGlobalSubgroupRoutingEnabled() or max_leaves == 0 or coverage == .complete_snapshot or self.config.metric != .cosine or
        !self.config.use_quantization or !filter.isTrivial() or req.key_predicate != null or req.filter_prefix.len != 0 or req.distance_over != null or req.distance_under != null) return false;
    const identity = self.nativeGlobalSubgroupLeaseIdentity(txn) orelse return false;
    const plan = &handle.scratch.global_subgroups;
    const target = try std.math.add(u64, handle.scratch.bytes() - plan.bytes(), try plan.projectedBytes(max_leaves));
    try search_types.checkCancelled(req);
    self.reserveSearchScratchBytes(handle, target) catch |err| switch (err) {
        error.ResourceBudgetExceeded => return false,
        else => return err,
    };
    try plan.ensureCapacity(self.alloc, max_leaves);
    plan.generation = identity;
    plan.active = true;
    return true;
}

fn drainGlobalSubgroups(self: anytype, txn: anytype, scratch: anytype, req: search_types.SearchRequest, approx_query: []const f32, results: *search_results.ApproxSearchResults, profile: *search_types.SearchProfile, prune: bool, now: fn () u64, elapsed: fn (u64) u64) !void {
    const planner = @import("global_subgroup_plan.zig");
    const plan = &scratch.global_subgroups;
    if (!plan.active) return;
    if (comptime @hasDecl(childType(@TypeOf(self)), "nativeGlobalSubgroupLeaseIdentity")) {
        if (plan.generation != self.nativeGlobalSubgroupLeaseIdentity(txn)) return error.StalePublishedSnapshot;
    } else return error.StalePublishedSnapshot;
    const route_start = now();
    var total: u64 = 0;
    const certified = prune and if (comptime @hasDecl(childType(@TypeOf(self)), "nativeCertifiedSubgroupsEnabled")) self.nativeCertifiedSubgroupsEnabled() else false;
    const certificate_scale = if (certified) @import("posting_subgroups.zig").View.queryScale(req.query) else null;
    var can_prune = prune and !certified;
    var compact_query: [@import("posting_subgroups.zig").max_dims]i8 = undefined;
    var compact_query_scale: ?f32 = null;
    if (can_prune and req.query.len <= compact_query.len) {
        for (plan.leaves[0..plan.leaf_count]) |leaf| if (leaf.plan.compact != null) {
            compact_query_scale = @import("compact_subgroups.zig").quantize(req.query, compact_query[0..req.query.len]) catch null;
            break;
        };
    }
    for (plan.leaves[0..plan.leaf_count]) |leaf| {
        try search_types.checkCancelled(req);
        for (0..leaf.plan.ends.len) |group| {
            const range = leaf.plan.range(group);
            const count = range.end - range.start;
            total += count;
            const id = leaf.first_group + group;
            // Rank potential witnesses by their worst possible source
            // distance. A missing certificate cannot support a cutoff.
            const score = if (certificate_scale) |scale|
                -(leaf.plan.upperBoundScaled(group, req.query, scale) orelse 2)
            else if (!prune or certified) 0 else if (compact_query_scale != null and leaf.plan.compact != null) compact: {
                profile.subgroup_compact_groups_scored += 1;
                break :compact leaf.plan.compact.?.score(group, compact_query[0..req.query.len], compact_query_scale.?);
            } else planner.dot(req.query, leaf.plan.centers[group * self.config.dims ..][0..self.config.dims]);
            plan.entries[id] = .{ .id = @intCast(id), .weight = @intCast(count), .score = score };
            if (!std.math.isFinite(plan.entries[id].score)) can_prune = false;
        }
    }
    const cancellation: ?quantizer_mod.CancellationToken = if (req.cancellation) |token| .{ .ptr = token.ptr, .is_cancelled_fn = token.is_cancelled_fn } else null;
    const cancel: ?planner.weighted.Cancellation = if (req.cancellation) |token| .{ .ptr = token.ptr, .cancelled = token.is_cancelled_fn } else null;
    if (can_prune) {
        _ = try planner.weighted.select(plan.entries[0..plan.group_count], plan.selected[0..plan.group_count], (total * 3 + 3) / 4, cancel);
    }
    // RaBitQ error intervals are statistical. They cannot certify the k
    // witnesses needed to discard an entire subgroup before scoring.
    const certified_upper = if (certificate_scale != null) try plan.witnessUpper(req.k, total, cancel) else null;
    profile.subgroup_routing_ns += elapsed(route_start);
    const scan_start = now();
    for (plan.leaves[0..plan.leaf_count]) |*leaf| {
        try search_types.checkCancelled(req);
        var ranges: [16]quantizer_mod.ScoreRange = undefined;
        var count: usize = 0;
        var selected_rows: usize = 0;
        for (0..leaf.plan.ends.len) |g| if (!can_prune or plan.selected[leaf.first_group + g]) {
            if (certified) {
                profile.traversal_bound_resolutions += 1;
                if (if (certificate_scale) |scale| leaf.plan.lowerBoundScaled(g, req.query, scale) else null) |lower| {
                    if (certified_upper) |upper| {
                        if (lower > upper) {
                            profile.traversal_bound_stops += 1;
                            continue;
                        }
                        profile.traversal_bound_overlap += 1;
                    } else {
                        profile.traversal_bound_incomplete_topk += 1;
                        profile.traversal_bound_fallbacks += 1;
                    }
                } else {
                    profile.traversal_bound_unresolved_frontier += 1;
                    profile.traversal_bound_fallbacks += 1;
                }
            }
            const range = leaf.plan.range(g);
            selected_rows += range.end - range.start;
            if (count != 0 and ranges[count - 1].end == range.start) {
                ranges[count - 1].end = range.end;
            } else {
                ranges[count] = .{ .start = range.start, .end = range.end };
                count += 1;
            }
        };
        // The range sink sees physical row numbers, including gaps. Feed
        // those same rows through ordinary extended-code refinement.
        var ex_stack: ExRefine.Stack = .{};
        var refine = try ExRefine.init(self, ex_stack.get(self.alloc, self.config.dims), &leaf.set, approx_query, leaf.leaf_id);
        defer if (refine) |*r| {
            profile.ex_refined_vectors += r.refined;
            r.deinit();
        };
        var sink = RangeCandidateScoreSink{ .base = streamedLeafSink(results, leaf.ids, if (refine) |*r| r else null) };
        try self.quantizer.estimateDistancesInRangesTo(&leaf.set, approx_query, &scratch.estimate, cancellation, ranges[0..count], &sink);
        sink.base.flush();
        profile.subgroup_leaves_scored += @intFromBool(can_prune or certified);
        profile.subgroup_vectors_skipped += leaf.ids.len - selected_rows;
        profile.approx_leaves_scored += 1;
        profile.approx_vectors_scored += selected_rows;
        profile.traversal_eligible_vectors += selected_rows;
        noteLeafScanBytes(profile, selected_rows, @as(u64, @intCast(rabitq.codeWidth(self.config.dims))) * @sizeOf(u64));
    }
    profile.leaf_score_ns += elapsed(scan_start);
    plan.reset();
}

/// A prevalidated ascending range plan needs no per-row membership predicate.
/// Gaps flush partial batches before advancing the physical ID cursor.
const RangeCandidateScoreSink = struct {
    base: NoCopyCandidateScoreSink,
    pub fn write(self: *@This(), index: usize, distance: f32, bound: f32) void {
        if (index != self.base.first_row + self.base.count) {
            self.base.flush();
            self.base.first_row = index;
        }
        self.base.write(index, distance, bound);
    }
};

/// One query quantization per leaf; rejected contiguous ranges never load or
/// score their code payload. Flush on gaps to preserve ID/score alignment.
const SubgroupScoreSink = struct {
    base: NoCopyCandidateScoreSink,
    ends: []const u32,
    selected: [@import("posting_subgroups.zig").max_groups]bool = @splat(false),
    group: usize = 0,

    pub fn accepts(self: *@This(), index: usize) bool {
        while (index >= self.ends[self.group]) self.group += 1;
        return self.selected[self.group];
    }
    pub fn write(self: *@This(), index: usize, distance: f32, bound: f32) void {
        if (index != self.base.first_row + self.base.count) {
            self.base.flush();
            self.base.first_row = index;
        }
        self.base.write(index, distance, bound);
    }
};

// Test-only physical row trace. The DB fixture scopes this to one frozen
// query on its worker thread. No vector data or document keys are logged.
pub threadlocal var refinement_trace_ordinal: ?usize = null;

/// Scoped by the generated passage benchmark. These knobs change an ANN
/// decision, so never expose them through a serving configuration.
pub const PassageRerankProbe = struct {
    plans: u64 = 0,
    grouped_leaves: u64 = 0,
    missing_groups: u64 = 0,
    row_snapshots: u64 = 0,
    adaptive: bool = false,
    tail_scale: f32 = 1,
    four_bit_scale: f32 = 1,
    refined: u64 = 0,
    reordered: u64 = 0,
    checked: u64 = 0,
    outside: u64 = 0,
};
pub threadlocal var passage_rerank_probe: ?*PassageRerankProbe = null;

fn passageRefinedBound(bits: u32, bound: f32) f32 {
    if (builtin.is_test and bits == 4) if (passage_rerank_probe) |probe| {
        probe.refined += 1;
        return bound * probe.four_bit_scale;
    };
    return bound;
}

// Test-only sidecar for a frozen HBC fixture. The callback must validate
// membership order and both generations before returning a selected row.
pub const TestOrdinalPlane = if (builtin.is_test) struct {
    ctx: *anyopaque,
    select: *const fn (*anyopaque, u64, []const u64, []usize) anyerror!usize,
    pub threadlocal var active: ?@This() = null;
} else void;

/// Rescores 1-bit candidates with a set's extended (multi-bit) codes:
/// all of them, or only those whose 1-bit lower bound could still enter the
/// candidate heap (`types.QuantizationRefine`).
const ExRefine = struct {
    /// Per-leaf query preparation is two dims-length float arrays; callers
    /// back it with a stack buffer so scoring a leaf never hits the heap.
    const stack_bytes = 32 * 1024;

    /// Stack-backed allocation for one leaf's preparation, or the index
    /// allocator when dims are too large for the buffer.
    const Stack = struct {
        buf: [stack_bytes]u8 align(16) = undefined,
        fba: std.heap.FixedBufferAllocator = undefined,

        fn get(self: *Stack, fallback: Allocator, dims: usize) Allocator {
            // Unit query plus phase-split query, both dims-length f32.
            if (dims * 8 + 64 > stack_bytes) return fallback;
            self.fba = std.heap.FixedBufferAllocator.init(&self.buf);
            return self.fba.allocator();
        }
    };

    // The ordinary scorer refines the entire leaf before admitting its
    // first batch. Streaming that same leaf must observe the same cutoff.
    leaf_cutoff: ?f32 = null,
    /// Prepared on the first rescore. Most leaves have no candidate near
    /// the cutoff, and preparation is O(dims) per leaf.
    est: ?quantizer_mod.ExEstimator = null,
    prepare_failed: bool = false,
    alloc: Allocator,
    query: []const f32,
    set: *const proto.RaBitQuantizedVectorSet,
    all: bool,
    margin: f32 = 2,
    refined: u64 = 0,
    trace_leaf: if (builtin.is_test) u64 else void = if (builtin.is_test) 0 else {},

    /// Returns null when the index is 1-bit or the set has no extended codes
    /// (older payloads keep scoring 1-bit).
    fn init(self: anytype, alloc: Allocator, set: *const proto.RaBitQuantizedVectorSet, approx_query: []const f32, leaf_id: u64) !?ExRefine {
        if (self.config.quantization_bits <= 1 or !set.hasEx()) return null;
        return .{
            .trace_leaf = if (builtin.is_test) leaf_id else {},
            .alloc = alloc,
            .query = approx_query,
            .set = set,
            .all = self.config.quantization_refine == .all,
            .margin = self.config.quantization_refine_margin,
        };
    }

    fn deinit(self: *ExRefine) void {
        if (self.est) |*est| est.deinit(self.alloc);
    }

    fn apply(self: *ExRefine, results: *const search_results.ApproxSearchResults, index: usize, distance: *f32, bound: *f32) void {
        if (!self.all and distance.* - self.margin * bound.* > (self.leaf_cutoff orelse results.admissionCutoff())) return;
        self.applyEligible(index, distance, bound);
    }

    fn applyContiguous(self: *ExRefine, results: *const search_results.ApproxSearchResults, distances: []f32, bounds: []f32) void {
        // Refinement does not mutate the heap. Visit surviving lanes in
        // physical order and keep the scalar comparison for the tail.
        const cutoff = self.leaf_cutoff orelse results.admissionCutoff();
        var start: usize = 0;
        while (start + 8 <= distances.len) : (start += 8) {
            var lanes = @import("refine_mask.zig").eligible(distances[start..][0..8].*, bounds[start..][0..8].*, self.margin, cutoff);
            while (lanes != 0) : (lanes &= lanes - 1) {
                const index = start + @ctz(lanes);
                self.applyEligible(index, &distances[index], &bounds[index]);
            }
        }
        for (start..distances.len) |i| self.apply(results, i, &distances[i], &bounds[i]);
    }

    fn applyEligible(self: *ExRefine, index: usize, distance: *f32, bound: *f32) void {
        if (self.est == null) {
            // On failure keep the (valid, looser) 1-bit estimate and bound.
            if (self.prepare_failed) return;
            self.est = quantizer_mod.ExEstimator.init(self.alloc, self.set, self.query) catch {
                self.prepare_failed = true;
                return;
            };
        }
        const e = self.est.?.estimate(self.set, index);
        distance.* = e.distance;
        bound.* = passageRefinedBound(self.set.ex_bits, e.bound);
        self.refined += 1;
        if (builtin.is_test) if (refinement_trace_ordinal) |ordinal| {
            std.debug.print("passage_refine ordinal={d} posting={d} row={d}\n", .{ ordinal, self.trace_leaf, index });
        };
    }
};

fn CandidateScoreSink(comptime with_projection: bool) type {
    return struct {
        results: *search_results.ApproxSearchResults,
        ids: []const u64,
        plane: if (with_projection) hbc_runtime.NativeProjectionPlane else void = undefined,
        dims: usize = 0,
        first_row: usize = 0,
        count: usize = 0,
        distances: [8]f32 = undefined,
        errors: [8]f32 = undefined,
        refine: ?*ExRefine = null,

        pub fn write(self: *@This(), index: usize, distance_in: f32, bound_in: f32) void {
            std.debug.assert(index == self.first_row + self.count);
            var distance = distance_in;
            var bound = bound_in;
            if (self.refine) |r| r.apply(self.results, index, &distance, &bound);
            self.distances[self.count] = distance;
            self.errors[self.count] = bound;
            self.count += 1;
            if (self.count == self.distances.len) self.flush();
        }

        fn flush(self: *@This()) void {
            if (self.count == 0) return;
            if (with_projection) {
                self.results.addDeferredProjectionRange(self.ids[self.first_row..][0..self.count], self.distances[0..self.count], self.errors[0..self.count], self.plane, self.first_row, self.dims);
            } else {
                self.results.addApproxResults(self.ids[self.first_row..][0..self.count], self.distances[0..self.count], self.errors[0..self.count]);
            }
            self.first_row += self.count;
            self.count = 0;
        }
    };
}

pub fn benchmarkFusedNativeCandidates() !void {
    if (builtin.mode != .fast) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    const dims = 768;
    const count = 512;
    const iterations = 2048;
    const data = try alloc.alloc(f32, dims * count);
    defer alloc.free(data);
    const projected = try alloc.alloc(f16, dims * count);
    defer alloc.free(projected);
    var centroid = @as([dims]f32, @splat(0.1));
    var query: [dims]f32 = undefined;
    var ids: [count]u64 = undefined;
    var checksums = @as([count]u32, @splat(0));
    var scales = @as([count]f32, @splat(1));
    var bounds = @as([count]f32, @splat(0.01));
    var norms = @as([count]f32, @splat(0.1));
    for (&query, 0..) |*value, d| value.* = @as(f32, @floatFromInt(d % 5)) / 9;
    for (0..count) |row| {
        ids[row] = row + 1;
        for (0..dims) |d| {
            const value = @as(f32, @floatFromInt((row * 11 + d * 7) % 31)) / 31;
            data[row * dims + d] = value;
            projected[row * dims + d] = @floatCast(value);
        }
    }
    const plane = hbc_runtime.NativeProjectionPlane{ .dims = dims, .values = projected, .scales = &scales, .error_norms = &bounds, .decoded_norm_lower_bounds = &norms, .checksums = &checksums };
    var quantizer = try quantizer_mod.RaBitQuantizer.init(alloc, dims, 42, .cosine);
    defer quantizer.deinit();
    var quantized = try quantizer.quantize(&centroid, data, count);
    defer quantized.deinit(alloc);
    var estimate = try quantizer_mod.RaBitQuantizer.EstimateScratch.init(alloc, dims);
    defer estimate.deinit(alloc);
    var distances: [count]f32 = undefined;
    var errors: [count]f32 = undefined;
    var results = try search_results.ApproxSearchResults.initCapacity(alloc, 100, 900, 1800);
    defer results.deinit();
    for (0..4) |round| {
        // Alternate order within one process; warm immutable inputs and the
        // same candidate gate isolate sink overhead from HTTP/I/O/admission.
        for (0..2) |mode| {
            const fused = (round + mode) % 2 == 1;
            results.items.clearRetainingCapacity();
            const start = std.Io.Clock.awake.now(std.testing.io).nanoseconds;
            for (0..iterations) |_| {
                if (fused) {
                    var sink = NativeCandidateScoreSink{ .results = &results, .ids = &ids, .plane = plane, .dims = dims };
                    try quantizer.estimateDistancesTo(&quantized, &query, &estimate, null, &sink);
                    sink.flush();
                } else {
                    try quantizer.estimateDistancesWithScratch(&quantized, &query, &distances, &errors, &estimate);
                    results.addDeferredProjectionRange(&ids, &distances, &errors, plane, 0, dims);
                }
            }
            const elapsed = std.Io.Clock.awake.now(std.testing.io).nanoseconds - start;
            std.debug.print("native-score round={} fused={} ns_per_vector={d:.3} retained={}\n", .{ round, fused, @as(f64, @floatFromInt(elapsed)) / (iterations * count), results.items.items.len });
        }
    }
}

pub fn testFusedNativeCandidateParity() !void {
    const alloc = std.testing.allocator;
    const count = 37; // Four complete batches and a partial final batch.
    for ([_]usize{ 3, 64, 65 }) |dims| {
        var data: [65 * count]f32 = undefined;
        var projected: [65 * count]f16 = undefined;
        var centroid: [65]f32 = undefined;
        var query: [65]f32 = undefined;
        var ids: [count]u64 = undefined;
        var checksums: [count]u32 = undefined;
        var scales = @as([count]f32, @splat(1));
        var bounds = @as([count]f32, @splat(0.01));
        var norms = @as([count]f32, @splat(0.1));
        for (0..dims) |d| {
            centroid[d] = @as(f32, @floatFromInt(d % 7)) / 10;
            query[d] = @as(f32, @floatFromInt(d % 5)) / 9;
        }
        for (0..count) |row| {
            ids[row] = row + 1;
            checksums[row] = @intCast(row);
            for (0..dims) |d| {
                const value = @as(f32, @floatFromInt((row * 11 + d * 7) % 31)) / 31;
                data[row * dims + d] = value;
                projected[row * dims + d] = @floatCast(value);
            }
        }
        const plane = hbc_runtime.NativeProjectionPlane{ .dims = dims, .values = projected[0 .. count * dims], .scales = &scales, .error_norms = &bounds, .decoded_norm_lower_bounds = &norms, .checksums = &checksums };
        for ([_]vec.DistanceMetric{ .l2_squared, .inner_product, .cosine }) |metric| {
            var quantizer = try quantizer_mod.RaBitQuantizer.init(alloc, dims, 42, metric);
            defer quantizer.deinit();
            var quantized = try quantizer.quantize(centroid[0..dims], data[0 .. count * dims], count);
            defer quantized.deinit(alloc);
            var estimate = try quantizer_mod.RaBitQuantizer.EstimateScratch.init(alloc, dims);
            defer estimate.deinit(alloc);
            for ([_][]const f32{ query[0..dims], centroid[0..dims] }) |q| {
                var distances: [count]f32 = undefined;
                var errors: [count]f32 = undefined;
                try quantizer.estimateDistancesWithScratch(&quantized, q, &distances, &errors, &estimate);
                var array = try search_results.ApproxSearchResults.initCapacity(alloc, 4, 8, 8);
                defer array.deinit();
                array.addDeferredProjectionRange(&ids, &distances, &errors, plane, 0, dims);
                var fused = try search_results.ApproxSearchResults.initCapacity(alloc, 4, 8, 8);
                defer fused.deinit();
                var sink = NativeCandidateScoreSink{ .results = &fused, .ids = &ids, .plane = plane, .dims = dims };
                try quantizer.estimateDistancesTo(&quantized, q, &estimate, null, &sink);
                sink.flush();
                array.sort();
                fused.sort();
                try std.testing.expectEqualDeep(array.items.items, fused.items.items);
                var plain_array = try search_results.ApproxSearchResults.initCapacity(alloc, 4, 8, 8);
                defer plain_array.deinit();
                plain_array.addApproxResults(&ids, &distances, &errors);
                var plain_fused = try search_results.ApproxSearchResults.initCapacity(alloc, 4, 8, 8);
                defer plain_fused.deinit();
                var plain_sink = NoCopyCandidateScoreSink{ .results = &plain_fused, .ids = &ids };
                try quantizer.estimateDistancesTo(&quantized, q, &estimate, null, &plain_sink);
                plain_sink.flush();
                plain_array.sort();
                plain_fused.sort();
                try std.testing.expectEqualDeep(plain_array.items.items, plain_fused.items.items);
                // Non-contiguous physical ranges retain the array scorer's
                // exact arithmetic/order, including query == centroid and
                // partial SIMD batches on either side of a skipped range.
                var selected_array = try search_results.ApproxSearchResults.initCapacity(alloc, 4, 8, 8);
                defer selected_array.deinit();
                selected_array.addApproxResults(ids[2..7], distances[2..7], errors[2..7]);
                selected_array.addApproxResults(ids[11..], distances[11..], errors[11..]);
                var selected_fused = try search_results.ApproxSearchResults.initCapacity(alloc, 4, 8, 8);
                defer selected_fused.deinit();
                var selected_sink: SubgroupScoreSink = .{ .base = .{ .results = &selected_fused, .ids = &ids }, .ends = &.{ 2, 7, 11, count } };
                selected_sink.selected[1] = true;
                selected_sink.selected[3] = true;
                try quantizer.estimateDistancesTo(&quantized, q, &estimate, null, &selected_sink);
                selected_sink.base.flush();
                selected_array.sort();
                selected_fused.sort();
                try std.testing.expectEqualDeep(selected_array.items.items, selected_fused.items.items);
                var range_fused = try search_results.ApproxSearchResults.initCapacity(alloc, 4, 8, 8);
                defer range_fused.deinit();
                var range_sink = RangeCandidateScoreSink{ .base = .{ .results = &range_fused, .ids = &ids } };
                try quantizer.estimateDistancesInRangesTo(&quantized, q, &estimate, null, &.{ .{ .start = 2, .end = 7 }, .{ .start = 11, .end = count } }, &range_sink);
                range_sink.base.flush();
                range_fused.sort();
                try std.testing.expectEqualDeep(selected_array.items.items, range_fused.items.items);
            }
        }
    }
}

fn scoreNativeLeafScan(
    self: anytype,
    txn: anytype,
    leaf_id: u64,
    scan: hbc_runtime.NativeLeafScanView,
    approx_query: []const f32,
    approx_query_measure: f32,
    exact_query: []const f32,
    exact_query_measure: f32,
    req: search_types.SearchRequest,
    filter_state: *const search_types.RequestFilterState,
    results: *search_results.ApproxSearchResults,
    scratch: anytype,
    profile: *search_types.SearchProfile,
    comptime use_search_cache: bool,
    now: fn () u64,
    elapsed: fn (u64) u64,
) !void {
    profile.native_directory_reuses += @intFromBool(scan.directory_reused);
    if (scan.row_snapshot) |rows| {
        if (builtin.is_test) if (passage_rerank_probe) |probe| {
            probe.row_snapshots += 1;
        };
        profile.native_row_scans += 1;
        profile.native_row_resident_hits += @intFromBool(scan.lease.ctx != null);
        // Drain earlier subgroups before capturing the leaf cutoff, even
        // when the manifest has already been reduced to one run.
        if (scratch.global_subgroups.active) {
            try search_types.checkCancelled(req);
            try drainGlobalSubgroups(self, txn, scratch, req, approx_query, results, profile, false, now, elapsed);
        }
        // Consolidation has already restored a contiguous scoring plane.
        // Reuse the ordinary native scorer, including its no-copy ID batches
        // and extended-code refinement. A sliced run omits deleted rows.
        // Multiple spans still share one prepared query and admission sink.
        if (rows.runs.len == 1) {
            const span = rows.runs[0].scan();
            return scoreLeafMemberIds(self, txn, leaf_id, false, true, span.member_ids, &span.quantized, null, null, approx_query, approx_query_measure, exact_query, exact_query_measure, req, filter_state, results.admissionCutoff(), results, scratch, profile, use_search_cache, now, elapsed);
        }
        if (!search_types.requiresExhaustiveCoverage(req) and filter_state.isTrivial() and req.key_predicate == null and req.filter_prefix.len == 0 and req.distance_over == null and req.distance_under == null) {
            const Sink = struct {
                target: *search_results.ApproxSearchResults,
                ids: [8]u64 = undefined,
                distances: [8]f32 = undefined,
                bounds: [8]f32 = undefined,
                count: usize = 0,
                refine: ?quantizer_mod.ExEstimator = null,
                refine_alloc: Allocator = undefined,
                refine_query: []const f32 = &.{},
                // Run boundaries and eight-row flushes are physical details.
                // Retain the cutoff from entry to the logical leaf.
                leaf_cutoff: f32,
                refine_enabled: bool = false,
                refine_all: bool = false,
                refine_margin: f32 = 2,
                refined: u64 = 0,
                /// Row-aware entry from Snapshot.scoreTo: refines with the
                /// chunk's extended codes before admission.
                pub fn writeRow(out: *@This(), set: *const proto.RaBitQuantizedVectorSet, row: usize, id: u64, distance: f32, bound: f32) void {
                    var d = distance;
                    var b = bound;
                    if (out.refine_enabled and out.refine == null and set.hasEx() and (out.refine_all or d - out.refine_margin * b <= out.leaf_cutoff)) {
                        out.refine = quantizer_mod.ExEstimator.init(out.refine_alloc, set, out.refine_query) catch blk: {
                            out.refine_enabled = false;
                            break :blk null;
                        };
                    }
                    if (out.refine) |*est| {
                        if (set.hasEx() and set.ex_bits == est.codec.bits and (out.refine_all or d - out.refine_margin * b <= out.leaf_cutoff)) {
                            const e = est.estimate(set, row);
                            d = e.distance;
                            b = passageRefinedBound(set.ex_bits, e.bound);
                            out.refined += 1;
                        }
                    }
                    out.write(id, d, b);
                }
                pub fn write(out: *@This(), id: u64, distance: f32, bound: f32) void {
                    out.ids[out.count] = id;
                    out.distances[out.count] = distance;
                    out.bounds[out.count] = bound;
                    out.count += 1;
                    if (out.count == 8) out.flush();
                }
                fn flush(out: *@This()) void {
                    out.target.addApproxResults(out.ids[0..out.count], out.distances[0..out.count], out.bounds[0..out.count]);
                    out.count = 0;
                }
            };
            const start = now();
            var sink = Sink{ .target = results, .leaf_cutoff = results.admissionCutoff(), .refine_all = self.config.quantization_refine == .all, .refine_margin = self.config.quantization_refine_margin };
            var ex_stack: ExRefine.Stack = .{};
            const ex_alloc = ex_stack.get(self.alloc, self.config.dims);
            if (self.config.quantization_bits > 1) {
                sink.refine_enabled = true;
                sink.refine_alloc = ex_alloc;
                sink.refine_query = approx_query;
            }
            defer if (sink.refine) |*est| {
                profile.ex_refined_vectors += sink.refined;
                est.deinit(ex_alloc);
            };
            try rows.scoreTo(&self.quantizer, approx_query, &scratch.estimate, if (req.cancellation) |token| .{ .ptr = token.ptr, .is_cancelled_fn = token.is_cancelled_fn } else null, &sink);
            sink.flush();
            profile.leaf_score_ns += elapsed(start);
            profile.approx_leaves_scored += 1;
            profile.approx_vectors_scored += rows.row_count;
            profile.max_leaf_vectors_considered = @max(profile.max_leaf_vectors_considered, rows.row_count);
            noteLeafScanBytes(profile, rows.row_count, @as(u64, @intCast(rabitq.codeWidth(self.config.dims))) * 8);
            return;
        }
        // Filtered/exact-range requests reuse the existing semantics on each
        // borrowed span. Advance heap admission normally, but never let an
        // earlier span change the later spans' refinement policy.
        const entry_cutoff = results.admissionCutoff();
        for (rows.runs) |run| {
            try search_types.checkCancelled(req);
            const span = run.scan();
            try scoreLeafMemberIds(self, txn, leaf_id, false, true, span.member_ids, &span.quantized, null, null, approx_query, approx_query_measure, exact_query, exact_query_measure, req, filter_state, entry_cutoff, results, scratch, profile, use_search_cache, now, elapsed);
        }
        return;
    }
    return scoreLeafMemberIds(self, txn, leaf_id, false, true, scan.member_ids, &scan.quantized, scan.projections, scan.subgroup_plan, approx_query, approx_query_measure, exact_query, exact_query_measure, req, filter_state, null, results, scratch, profile, use_search_cache, now, elapsed);
}

const FilteredRaBitOutput = struct {
    distances: []f32,
    bounds: []f32,
    remaining: []const usize,

    pub fn accepts(self: *FilteredRaBitOutput, row: usize) bool {
        if (self.remaining.len == 0 or self.remaining[0] != row) return false;
        self.remaining = self.remaining[1..];
        return true;
    }

    pub fn write(self: *FilteredRaBitOutput, row: usize, distance: f32, bound: f32) void {
        self.distances[row] = distance;
        self.bounds[row] = bound;
    }
};

fn scoreFilteredRaBitRows(
    quantizer: *const quantizer_mod.RaBitQuantizer,
    set: *const proto.RaBitQuantizedVectorSet,
    query: []const f32,
    scratch: *quantizer_mod.RaBitQuantizer.EstimateScratch,
    positions: []const usize,
    cancellation: ?search_types.CancellationToken,
    distances: []f32,
    bounds: []f32,
) !void {
    const token: ?quantizer_mod.CancellationToken = if (cancellation) |c| .{ .ptr = c.ptr, .is_cancelled_fn = c.is_cancelled_fn } else null;
    var ranges: [64]quantizer_mod.ScoreRange = undefined;
    var count: usize = 0;
    for (positions) |row| {
        if (count > 0 and ranges[count - 1].end == row) {
            ranges[count - 1].end += 1;
        } else {
            if (count == ranges.len) {
                // A sorted cursor masks fragmented matches without allocating
                // a row bitmap or reading rejected codes.
                var masked = FilteredRaBitOutput{ .distances = distances, .bounds = bounds, .remaining = positions };
                return quantizer.estimateDistancesTo(set, query, scratch, token, &masked) catch |err| return switch (err) {
                    error.Canceled => error.Cancelled,
                    else => err,
                };
            }
            ranges[count] = .{ .start = row, .end = row + 1 };
            count += 1;
        }
    }
    const Output = struct {
        distances: []f32,
        bounds: []f32,

        pub fn write(out: @This(), row: usize, distance: f32, bound: f32) void {
            out.distances[row] = distance;
            out.bounds[row] = bound;
        }
    };
    return quantizer.estimateDistancesInRangesTo(set, query, scratch, token, ranges[0..count], Output{
        .distances = distances,
        .bounds = bounds,
    }) catch |err| return switch (err) {
        error.Canceled => error.Cancelled,
        else => err,
    };
}

fn streamedLeafSink(results: *search_results.ApproxSearchResults, ids: []const u64, refine: ?*ExRefine) NoCopyCandidateScoreSink {
    if (refine) |r| r.leaf_cutoff = results.admissionCutoff();
    return .{ .results = results, .ids = ids, .refine = refine };
}

test "four bit streamed scoring keeps the leaf cutoff after an early heap flush" {
    const alloc = std.testing.allocator;
    const dims = 8;
    const count = 17;
    var quantizer = try quantizer_mod.RaBitQuantizer.init(alloc, dims, 42, .l2_squared);
    defer quantizer.deinit();
    quantizer.ex_bits = 4;
    const centroid: [dims]f32 = @splat(0);
    const query: [dims]f32 = @splat(0.25);
    var vectors: [count * dims]f32 = undefined;
    var ids: [count]u64 = undefined;
    for (&ids, 0..) |*id, i| {
        id.* = i + 1;
        for (vectors[i * dims ..][0..dims], 0..) |*v, j| v.* = @as(f32, @floatFromInt(i + j + 1)) / 64;
    }
    var set = try quantizer.quantize(&centroid, &vectors, count);
    defer set.deinit(alloc);
    var control = try search_results.ApproxSearchResults.initCapacity(alloc, 2, 8, 8);
    defer control.deinit();
    var streamed = try search_results.ApproxSearchResults.initCapacity(alloc, 2, 8, 8);
    defer streamed.deinit();
    var baseline = ExRefine{ .alloc = alloc, .query = &query, .set = &set, .all = false };
    defer baseline.deinit();
    var refined = ExRefine{ .alloc = alloc, .query = &query, .set = &set, .all = false };
    defer refined.deinit();
    // Include partial batches, rejected rows, exact cutoff equality and
    // an all-rejected leaf where the estimator must stay uninitialized.
    for (0..count + 1) |len| {
        for ([_]f32{ -10, 0, 0.5, 1, std.math.inf(f32) }) |cutoff| {
            var scalar = ExRefine{ .alloc = alloc, .query = &query, .set = &set, .all = false, .leaf_cutoff = cutoff };
            defer scalar.deinit();
            var masked = scalar;
            defer masked.deinit();
            var a: [count]f32 = undefined;
            var b: [count]f32 = undefined;
            for (0..count) |i| {
                a[i] = @as(f32, @floatFromInt(i % 5)) * 0.5;
                b[i] = @as(f32, @floatFromInt(i % 3)) * 0.25;
            }
            var d = a;
            var e = b;
            for (0..len) |i| scalar.apply(&control, i, &a[i], &b[i]);
            masked.applyContiguous(&control, d[0..len], e[0..len]);
            try std.testing.expectEqualSlices(u8, std.mem.asBytes(&a), std.mem.asBytes(&d));
            try std.testing.expectEqualSlices(u8, std.mem.asBytes(&b), std.mem.asBytes(&e));
            try std.testing.expectEqual(scalar.refined, masked.refined);
            try std.testing.expectEqual(scalar.est == null, masked.est == null);
        }
    }
    var sink = streamedLeafSink(&streamed, &ids, &refined);
    var distances: [count]f32 = @splat(100);
    var bounds: [count]f32 = @splat(0);
    for (0..count) |i| {
        if (i == 8) try std.testing.expect(streamed.admissionCutoff() < distances[i]);
        sink.write(i, distances[i], bounds[i]);
        baseline.apply(&control, i, &distances[i], &bounds[i]);
    }
    sink.flush();
    control.addApproxResults(&ids, &distances, &bounds);
    try std.testing.expectEqual(@as(u64, count), refined.refined);
    control.sort();
    streamed.sort();
    try std.testing.expectEqualDeep(control.items.items, streamed.items.items);
}

test "filtered RaBitQ scoring skips fragmented rows past the range limit" {
    const alloc = std.testing.allocator;
    const dims = 8;
    const count = 512;
    var quantizer = try quantizer_mod.RaBitQuantizer.init(alloc, dims, 42, .l2_squared);
    defer quantizer.deinit();
    quantizer.ex_bits = 4;
    var scratch = try quantizer_mod.RaBitQuantizer.EstimateScratch.init(alloc, dims);
    defer scratch.deinit(alloc);
    const centroid: [dims]f32 = @splat(0);
    var vectors: [count * dims]f32 = undefined;
    var random_state = std.Random.DefaultPrng.init(71);
    const random = random_state.random();
    for (&vectors) |*value| value.* = random.float(f32);
    var set = try quantizer.quantize(&centroid, &vectors, count);
    defer set.deinit(alloc);

    var positions: [count / 4]usize = undefined;
    for (&positions, 0..) |*row, i| row.* = i * 4;
    const query: [dims]f32 = @splat(0.25);
    for ([_][]const f32{ &query, &centroid }) |q| {
        var expected_distances: [count]f32 = undefined;
        var expected_bounds: [count]f32 = undefined;
        try quantizer.estimateDistancesWithScratch(&set, q, &expected_distances, &expected_bounds, &scratch);
        var distances: [count]f32 = @splat(-1);
        var bounds: [count]f32 = @splat(-1);
        try scoreFilteredRaBitRows(&quantizer, &set, q, &scratch, &positions, null, &distances, &bounds);
        for (0..count) |row| {
            try std.testing.expectEqual(if (row % 4 == 0) expected_distances[row] else -1, distances[row]);
            try std.testing.expectEqual(if (row % 4 == 0) expected_bounds[row] else -1, bounds[row]);
        }
    }

    var results = search_results.ApproxSearchResults.init(alloc, 10);
    defer results.deinit();
    var refine = ExRefine{ .alloc = alloc, .query = &query, .set = &set, .all = true };
    defer refine.deinit();
    var dense_distances: [count]f32 = undefined;
    var dense_bounds: [count]f32 = undefined;
    var sparse_distances: [count]f32 = @splat(-1);
    var sparse_bounds: [count]f32 = @splat(-1);
    try quantizer.estimateDistancesWithScratch(&set, &query, &dense_distances, &dense_bounds, &scratch);
    try scoreFilteredRaBitRows(&quantizer, &set, &query, &scratch, &positions, null, &sparse_distances, &sparse_bounds);
    for (positions) |row| {
        refine.apply(&results, row, &dense_distances[row], &dense_bounds[row]);
        refine.apply(&results, row, &sparse_distances[row], &sparse_bounds[row]);
        try std.testing.expectEqual(dense_distances[row], sparse_distances[row]);
        try std.testing.expectEqual(dense_bounds[row], sparse_bounds[row]);
    }
    try std.testing.expectEqual(@as(u64, positions.len * 2), refine.refined);

    var cancelled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Cancelled, scoreFilteredRaBitRows(
        &quantizer,
        &set,
        &query,
        &scratch,
        &positions,
        search_types.CancellationToken.fromAtomic(&cancelled),
        &sparse_distances,
        &sparse_bounds,
    ));
}

fn scoreLeafMemberIds(
    self: anytype,
    txn: anytype,
    leaf_id: u64,
    leaf_uses_nonquantized_payload: bool,
    leaf_has_fresh_stored_payload: bool,
    member_ids: []const u64,
    native_quantized: ?*const hbc_runtime.QuantizedSet,
    native_projections: ?hbc_runtime.NativeProjectionPlane,
    native_subgroups: ?@import("posting_subgroups.zig").View,
    approx_query: []const f32,
    approx_query_measure: f32,
    exact_query: []const f32,
    exact_query_measure: f32,
    req: search_types.SearchRequest,
    filter_state: *const search_types.RequestFilterState,
    // Present only for borrowed row runs (including a consolidated single run).
    row_leaf_cutoff: ?f32,
    results: *search_results.ApproxSearchResults,
    scratch: anytype,
    profile: *search_types.SearchProfile,
    comptime use_search_cache: bool,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) anyerror!void {
    // Exact scoring streams fixed-size waves, even when a dirty/underfilled
    // topology has an oversized posting. Preserve the complete membership
    // validation performed by the caller, but never decode/retain an entire
    // posting's wide vector payload just to select its top-k contribution.
    const exact_wave_size = 128;
    if (search_types.requiresExhaustiveCoverage(req) and member_ids.len > exact_wave_size) {
        profile.max_leaf_vectors_considered = @max(profile.max_leaf_vectors_considered, member_ids.len);
        const plane = if (native_projections) |value| if (value.validFor(member_ids.len, self.config.dims)) value else null else null;
        var begin: usize = 0;
        while (begin < member_ids.len) {
            try search_types.checkCancelled(req);
            const end = @min(member_ids.len, begin + exact_wave_size);
            try scoreLeafMemberIds(self, txn, leaf_id, leaf_uses_nonquantized_payload, leaf_has_fresh_stored_payload, member_ids[begin..end], null, if (plane) |value| value.slice(begin, end) else null, null, approx_query, approx_query_measure, exact_query, exact_query_measure, req, filter_state, null, results, scratch, profile, use_search_cache, now_fn_u64, elapsed_fn_u64);
            begin = end;
        }
        return;
    }
    try search_types.checkCancelled(req);
    var start = now_fn_u64();
    if (scratch.global_subgroups.active) {
        if (native_quantized != null and native_subgroups != null and native_projections == null and leaf_has_fresh_stored_payload and std.meta.activeTag(native_quantized.?.*) == .rabit) {
            try validateQuantizedSet(self, native_quantized.?, member_ids.len);
            var groups = native_subgroups.?;
            if (comptime @hasDecl(childType(@TypeOf(self)), "nativeCompactSubgroups"))
                groups.compact = self.nativeCompactSubgroups(txn, groups);
            if (scratch.global_subgroups.append(leaf_id, member_ids, native_quantized.?.rabit, groups)) {
                if (builtin.is_test) if (passage_rerank_probe) |probe| {
                    probe.grouped_leaves += 1;
                };
                profile.max_leaf_vectors_considered = @max(profile.max_leaf_vectors_considered, member_ids.len);
                profile.subgroup_routing_ns += elapsed_fn_u64(start);
                return;
            }
        }
        // A dirty/unsupported leaf invalidates pruning for this work plan, not
        // the query. Drain in original order before entering ordinary fallback.
        if (builtin.is_test) if (passage_rerank_probe) |probe| {
            probe.missing_groups += @intFromBool(native_subgroups == null);
        };
        try drainGlobalSubgroups(self, txn, scratch, req, approx_query, results, profile, false, now_fn_u64, elapsed_fn_u64);
        start = now_fn_u64();
    }
    defer profile.leaf_score_ns += elapsed_fn_u64(start);
    profile.max_leaf_vectors_considered = @max(
        profile.max_leaf_vectors_considered,
        @as(u64, @intCast(member_ids.len)),
    );
    const coverage_policy = search_types.coveragePolicy(req);

    // Resolve selective ID and metadata-prefix predicates once per leaf. The
    // sorted metadata batch reuses LSM blocks and replaces the former scalar
    // point lookup (plus cache lock) for every quantized candidate.
    const filters_active = !filter_state.isTrivial() or req.filter_prefix.len > 0 or req.key_predicate != null;
    const NativeIndex = childType(@TypeOf(self));
    const fuse_no_copy = if (comptime @hasDecl(NativeIndex, "nativeFusedNoCopyEnabled")) self.nativeFusedNoCopyEnabled() else false;
    // Exhaustive coverage must not lose true neighbors at the bounded
    // approximate heap. Filter first, then reuse the batched authoritative
    // scoring path below. Scratch remains bounded by one posting and top-k.
    const approximate_scoring = coverage_policy != .complete_snapshot;
    const borrow_ids = approximate_scoring and (fuse_no_copy or row_leaf_cutoff != null) and native_projections == null and
        !filters_active and req.distance_over == null and req.distance_under == null and
        self.config.use_quantization and leaf_has_fresh_stored_payload and native_quantized != null and
        std.meta.activeTag(native_quantized.?.*) == .rabit;
    const direct_no_copy = borrow_ids and fuse_no_copy;
    const direct_native_scoring = borrow_ids or if (native_projections) |plane|
        approximate_scoring and !filters_active and req.distance_over == null and req.distance_under == null and
            self.config.use_quantization and leaf_has_fresh_stored_payload and native_quantized != null and
            std.meta.activeTag(native_quantized.?.*) == .rabit and
            plane.validFor(member_ids.len, @intCast(self.config.dims)) and plane.checksums.len == member_ids.len
    else
        false;
    if (!direct_native_scoring) {
        // Borrowed IDs have no relationship to the capacity of the last
        // cached workspace. A pressure trim can drop any oversized plane.
        try scratch.ensureLeafSelectionCapacity(self.alloc, member_ids.len, req.filter_prefix.len > 0 or req.key_predicate != null);
    }
    // Native unfiltered scoring consumes the leased IDs and identity row
    // order directly. Do not write two scratch arrays for every routed vector
    // only to read them back in the following scoring pass.
    var filtered_count: usize = if (direct_native_scoring) member_ids.len else 0;
    const ordinal_plane = if (builtin.is_test) TestOrdinalPlane.active else null;
    if (builtin.is_test and ordinal_plane != null) {
        if (direct_native_scoring) return error.IncompletePublishedSnapshot;
        const selected = try ordinal_plane.?.select(ordinal_plane.?.ctx, leaf_id, member_ids, scratch.positions[0..member_ids.len]);
        profile.filter_candidates += member_ids.len;
        profile.filter_rejected += member_ids.len - selected;
        for (scratch.positions[0..selected]) |row| {
            const id = member_ids[row];
            if (filter_state.rejects(id)) {
                profile.filter_rejected += 1;
                continue;
            }
            scratch.member_ids[filtered_count] = id;
            scratch.positions[filtered_count] = row;
            filtered_count += 1;
        }
    } else if (!direct_native_scoring) for (member_ids, 0..) |member_id, original_index| {
        if (filters_active) profile.filter_candidates += 1;
        if (filter_state.rejects(member_id)) {
            profile.filter_rejected += 1;
            continue;
        }
        scratch.member_ids[filtered_count] = member_id;
        scratch.positions[filtered_count] = original_index;
        filtered_count += 1;
    };
    if ((req.filter_prefix.len > 0 or req.key_predicate != null) and filtered_count > 0) {
        const filter_start = now_fn_u64();
        profile.filter_metadata_batches += 1;
        const candidates = scratch.member_ids[0..filtered_count];
        try getMetadataManySortedInTxnWithScratchProfiled(
            self,
            txn,
            candidates,
            scratch.metadata[0..filtered_count],
            scratch.lookups[0..filtered_count],
            scratch.key_views[0..filtered_count],
            scratch.values[0..filtered_count],
            use_search_cache,
            profile,
            now_fn_u64,
            elapsed_fn_u64,
        );
        profile.filter_metadata_batch_ns += elapsed_fn_u64(filter_start);
        var prefix_count: usize = 0;
        for (candidates, scratch.metadata[0..filtered_count], scratch.positions[0..filtered_count]) |member_id, maybe_metadata, original_index| {
            const metadata = maybe_metadata orelse {
                // Metadata is optional. Absence is a valid non-match for a
                // prefix predicate, not evidence that vector coverage is
                // incomplete.
                profile.filter_rejected += 1;
                continue;
            };
            if (!std.mem.startsWith(u8, metadata, req.filter_prefix)) {
                profile.filter_rejected += 1;
                continue;
            }
            scratch.key_views[prefix_count] = metadata;
            scratch.metadata[prefix_count] = metadata;
            scratch.member_ids[prefix_count] = member_id;
            scratch.positions[prefix_count] = original_index;
            prefix_count += 1;
        }
        filtered_count = prefix_count;
        if (req.key_predicate) |predicate| {
            var selected: usize = 0;
            var begin: usize = 0;
            while (begin < prefix_count) {
                if (req.cancellation) |token| if (token.is_cancelled_fn(token.ptr)) return error.Cancelled;
                const end = @min(prefix_count, begin + 128);
                var allowed: [128]bool = undefined;
                try predicate.allowsMany(scratch.key_views[begin..end], allowed[0 .. end - begin]);
                for (allowed[0 .. end - begin], begin..) |keep, index| {
                    if (!keep) {
                        profile.filter_rejected += 1;
                        continue;
                    }
                    scratch.member_ids[selected] = scratch.member_ids[index];
                    scratch.positions[selected] = scratch.positions[index];
                    scratch.metadata[selected] = scratch.metadata[index];
                    selected += 1;
                }
                begin = end;
            }
            filtered_count = selected;
        }
    }
    // Record physical positions only after all ID, prefix and key predicates.
    // Emit empty leaves too. Logical keys and vector values stay out of the trace.
    if (builtin.is_test) if (refinement_trace_ordinal) |ordinal| {
        var pos: usize = 0;
        var begin: usize = 0;
        while (begin < member_ids.len) : (begin += 64) {
            const end = @min(member_ids.len, begin + 64);
            var mask: u64 = 0;
            while (pos < filtered_count) : (pos += 1) {
                const physical = if (direct_native_scoring) pos else scratch.positions[pos];
                if (physical >= end) break;
                if (physical < begin) return error.InvalidPhysicalRowOrder;
                mask |= @as(u64, 1) << @intCast(physical - begin);
            }
            std.debug.print("passage_eligible ordinal={d} posting={d} start={d} mask={x}\n", .{ ordinal, leaf_id, begin, mask });
        }
        if (pos != filtered_count) return error.InvalidPhysicalRowOrder;
    };
    if (filtered_count == 0) return;
    profile.traversal_eligible_vectors += @intCast(filtered_count);
    const scoring_member_ids = if (direct_native_scoring) member_ids else scratch.member_ids[0..filtered_count];
    const original_positions: []const usize = if (direct_native_scoring) &.{} else scratch.positions[0..filtered_count];
    if (direct_no_copy) {
        try validateQuantizedSet(self, native_quantized.?, member_ids.len);
        var ex_stack: ExRefine.Stack = .{};
        var refine = try ExRefine.init(self, ex_stack.get(self.alloc, self.config.dims), &native_quantized.?.rabit, approx_query, leaf_id);
        defer if (refine) |*r| {
            profile.ex_refined_vectors += r.refined;
            r.deinit();
        };
        var sink = streamedLeafSink(results, member_ids, if (refine) |*r| r else null);
        try self.quantizer.estimateDistancesTo(
            &native_quantized.?.rabit,
            approx_query,
            &scratch.estimate,
            if (req.cancellation) |token| .{ .ptr = token.ptr, .is_cancelled_fn = token.is_cancelled_fn } else null,
            &sink,
        );
        sink.flush();
        profile.approx_leaves_scored += 1;
        profile.approx_vectors_scored += member_ids.len;
        noteLeafScanBytes(profile, member_ids.len, @as(u64, @intCast(rabitq.codeWidth(self.config.dims))) *| @sizeOf(u64));
        return;
    }
    const has_extra_filters = req.distance_over != null or req.distance_under != null;
    var scoring_req = req;
    scoring_req.filter_prefix = "";
    scoring_req.key_predicate = null;
    scoring_req.filter_ids = &.{};
    scoring_req.exclude_ids = &.{};
    const empty_filter_state = search_types.RequestFilterState{};
    if (if (approximate_scoring) native_projections else null) |projection_plane| {
        const dims: usize = @intCast(self.config.dims);
        if (projection_plane.validFor(member_ids.len, dims)) {
            // The immutable leaf already co-locates RaBitQ and float16. Use
            // the compact code as a first-stage heap admission, retain a
            // generation-leased projection only for admitted candidates, and
            // complete those candidates from float16 before rerank. This
            // avoids decoding every wide projection in the routed shell while
            // preserving the established RaBitQ recall/error-bound contract.
            if (direct_native_scoring) {
                const count = member_ids.len;
                try validateQuantizedSet(self, native_quantized.?, count);
                var ex_stack: ExRefine.Stack = .{};
                var refine = try ExRefine.init(self, ex_stack.get(self.alloc, self.config.dims), &native_quantized.?.rabit, approx_query, leaf_id);
                defer if (refine) |*r| {
                    profile.ex_refined_vectors += r.refined;
                    r.deinit();
                };
                var sink = NativeCandidateScoreSink{ .results = results, .ids = member_ids, .plane = projection_plane, .dims = dims, .refine = if (refine) |*r| r else null };
                try self.quantizer.estimateDistancesTo(
                    &native_quantized.?.rabit,
                    approx_query,
                    &scratch.estimate,
                    if (req.cancellation) |token| .{ .ptr = token.ptr, .is_cancelled_fn = token.is_cancelled_fn } else null,
                    &sink,
                );
                sink.flush();
                profile.approx_leaves_scored += 1;
                profile.approx_vectors_scored += count;
                noteLeafScanBytes(
                    profile,
                    count,
                    @as(u64, @intCast(rabitq.codeWidth(self.config.dims))) *| @sizeOf(u64),
                );
                return;
            }
            const query_norm: f32 = switch (self.config.metric) {
                .inner_product => vec.norm(exact_query),
                .cosine => exact_query_measure,
                .l2_squared => 0,
            };
            try scratch.ensureScoreCapacity(self.alloc, filtered_count);
            const distances = scratch.distances[0..filtered_count];
            const error_bounds = scratch.error_bounds[0..filtered_count];
            for (original_positions, 0..) |original_position, i| {
                if (i % 256 == 0) try search_types.checkCancelled(req);
                const row = projection_plane.values[original_position * dims ..][0..dims];
                try projection_plane.validateRow(original_position);
                const distance = vec.distanceToQueryF16(
                    exact_query,
                    exact_query_measure,
                    row,
                    projection_plane.scales[original_position],
                    self.config.metric,
                );
                const bounded = vec.boundedDistanceFromProjectionMetadata(
                    distance,
                    query_norm,
                    projection_plane.error_norms[original_position],
                    projection_plane.decoded_norm_lower_bounds[original_position],
                    self.config.metric,
                );
                distances[i] = bounded.distance;
                error_bounds[i] = bounded.error_bound;
            }
            if (!has_extra_filters) {
                if (projection_plane.checksums.len == member_ids.len) {
                    results.addApproxResultsWithProjectionPlane(
                        scoring_member_ids,
                        distances,
                        error_bounds,
                        projection_plane.values,
                        projection_plane.scales,
                        projection_plane.error_norms,
                        projection_plane.decoded_norm_lower_bounds,
                        projection_plane.checksums,
                        projection_plane.verification,
                        projection_plane.residual_locations,
                        original_positions,
                        dims,
                    );
                } else {
                    results.addApproxResultsWithProjection(scoring_member_ids, distances, error_bounds, true);
                }
            } else {
                for (scoring_member_ids, 0..) |member_id, i| {
                    if (!try memberMatchesRequestWithCachePolicy(self, txn, member_id, distances[i], error_bounds[i], scoring_req, &empty_filter_state, true, use_search_cache)) continue;
                    const original_position = original_positions[i];
                    results.addApproxResultWithProjectionValue(
                        member_id,
                        distances[i],
                        error_bounds[i],
                        true,
                        if (projection_plane.checksums.len == member_ids.len) .{
                            .values = projection_plane.values[original_position * dims ..][0..dims],
                            .scale = projection_plane.scales[original_position],
                            .error_norm = projection_plane.error_norms[original_position],
                            .decoded_norm_lower_bound = projection_plane.decoded_norm_lower_bounds[original_position],
                            .checksum = projection_plane.checksums[original_position],
                            .residual_location = if (projection_plane.residual_locations) |locations|
                                locations.at(original_position)
                            else
                                null,
                        } else null,
                    );
                }
            }
            profile.approx_leaves_scored += 1;
            profile.approx_vectors_scored += filtered_count;
            noteLeafScanBytes(profile, filtered_count, @as(u64, self.config.dims) *| @sizeOf(f16));
            return;
        }
    }
    if (approximate_scoring and self.config.use_quantization and leaf_has_fresh_stored_payload) {
        var loaded_quantized = if (native_quantized == null)
            try loadQuantizedReadHandleProfiledWithCachePolicy(self, txn, leaf_id, leaf_uses_nonquantized_payload, member_ids.len, profile, use_search_cache, now_fn_u64, elapsed_fn_u64, isNotFoundGeneric)
        else
            null;
        defer if (loaded_quantized) |*handle| handle.deinit(self.alloc);
        const quantized = native_quantized orelse if (loaded_quantized) |*handle| handle.ptr() else null;
        if (quantized) |quantized_set| {
            profile.approx_leaves_scored += 1;
            const count = member_ids.len;
            try scratch.ensureScoreCapacity(self.alloc, count);
            const distances = scratch.distances[0..count];
            const error_bounds = scratch.error_bounds[0..count];
            const scored_count = blk: {
                // Positions are in physical row order. Keep the dense kernel
                // for broad predicates and bound the cost of planning ranges.
                if (filtered_count <= count / 4 and quantized_set.* == .rabit) {
                    try validateQuantizedSet(self, quantized_set, count);
                    try scoreFilteredRaBitRows(
                        &self.quantizer,
                        &quantized_set.rabit,
                        approx_query,
                        &scratch.estimate,
                        original_positions,
                        req.cancellation,
                        distances,
                        error_bounds,
                    );
                    break :blk filtered_count;
                }
                try self.estimateQuantizedDistances(quantized_set, approx_query, approx_query_measure, distances, error_bounds, &scratch.estimate);
                break :blk count;
            };
            if (std.meta.activeTag(quantized_set.*) == .rabit) {
                var ex_stack: ExRefine.Stack = .{};
                if (try ExRefine.init(self, ex_stack.get(self.alloc, self.config.dims), &quantized_set.rabit, approx_query, leaf_id)) |refine_init| {
                    // The heap does not change during this pass, so the cutoff
                    // is conservative: it can only refine more, never less.
                    var refine = refine_init;
                    refine.leaf_cutoff = row_leaf_cutoff;
                    defer refine.deinit();
                    if (direct_native_scoring) {
                        const mask = if (comptime @hasDecl(NativeIndex, "nativeRefineMask")) self.nativeRefineMask() else false;
                        if (mask and !refine.all and count >= 8) {
                            refine.applyContiguous(results, distances, error_bounds);
                        } else {
                            for (0..count) |i| refine.apply(results, i, &distances[i], &error_bounds[i]);
                        }
                    } else {
                        // Filtered members score at their original positions.
                        for (original_positions) |pos| refine.apply(results, pos, &distances[pos], &error_bounds[pos]);
                    }
                    profile.ex_refined_vectors += refine.refined;
                }
            }
            if (!has_extra_filters and !filters_active) {
                var cancellation_index: usize = 0;
                while (cancellation_index < scoring_member_ids.len) : (cancellation_index += 256) {
                    try search_types.checkCancelled(req);
                }
                // The common unfiltered path preserves the posting-local
                // column layout through heap admission. ApproxSearchResults
                // rejects eight candidates at once when all conservative
                // lower bounds are beyond the retained frontier, then replays
                // any possibly competitive group scalar to preserve exact
                // tie and interval semantics.
                results.addApproxResults(scoring_member_ids, distances, error_bounds);
            } else if (!has_extra_filters) {
                for (scoring_member_ids, original_positions) |member_id, i| {
                    if (i % 256 == 0) try search_types.checkCancelled(req);
                    results.addApproxResult(member_id, distances[i], error_bounds[i]);
                }
            } else {
                for (scoring_member_ids, original_positions) |member_id, i| {
                    if (i % 256 == 0) try search_types.checkCancelled(req);
                    if (!try memberMatchesRequestWithCachePolicy(self, txn, member_id, distances[i], error_bounds[i], scoring_req, &empty_filter_state, true, use_search_cache)) continue;
                    results.addApproxResult(member_id, distances[i], error_bounds[i]);
                }
            }
            profile.approx_vectors_scored += scored_count;
            noteLeafScanBytes(
                profile,
                scored_count,
                @as(u64, @intCast(rabitq.codeWidth(self.config.dims))) *| @sizeOf(u64),
            );
            return;
        }
    }

    if (approximate_scoring and self.config.use_quantization) {
        if (!leaf_has_fresh_stored_payload) {
            profile.leaf_payload_stale += 1;
        } else {
            profile.leaf_payload_missing += 1;
        }
    }

    // Only an authoritative fetch needs the wide float32 decode buffer.
    try scratch.ensureVectorFetchCapacity(self.alloc, scoring_member_ids.len);
    const fetch_member_ids = scratch.vector_ids[0..scoring_member_ids.len];
    // Complete coverage still observes every posting and validates its members.
    // A deterministic projection interval can nevertheless prove that a member
    // cannot beat the exact top-k already accumulated. Never use RaBitQ's
    // probabilistic error estimates for this decision, and keep equal bounds
    // for public tie ordering. Dirty/legacy postings retain authoritative scans.
    const exact_cutoff = if (!approximate_scoring)
        exactTopKCutoff(results, req.k)
    else
        null;
    const screening_plane = if (exact_cutoff != null and leaf_has_fresh_stored_payload)
        if (native_projections) |plane|
            if (plane.validFor(member_ids.len, self.config.dims) and plane.checksums.len == member_ids.len) plane else null
        else
            null
    else
        null;
    const screening_query_norm = scratch.certified_query_norm_upper;
    const ScreeningIndex = childType(@TypeOf(self));
    const external_screening = if (comptime @hasDecl(ScreeningIndex, "scoreExternalVectorsBoundedWithScratch"))
        if (exact_cutoff != null and screening_plane == null and indexHasExternalVectorLoader(self))
            try self.scoreExternalVectorsBoundedWithScratch(txn, scoring_member_ids, exact_query, exact_query_measure, screening_query_norm, scratch.distances[0..scoring_member_ids.len], scratch.error_bounds[0..scoring_member_ids.len], scratch.metadata[0..scoring_member_ids.len], req.filter_prefix.len > 0 or req.key_predicate != null, scratch.vector_views, scratch.lookups, scratch.key_views, scratch.values, scratch.vector_batch, profile)
        else
            false
    else
        false;
    var fetch_count: usize = 0;
    var full_precision_count: usize = 0;
    const projection_count_before = profile.exact_projection_vectors_scored;
    for (scoring_member_ids, 0..) |member_id, i| {
        if (i % 256 == 0) try search_types.checkCancelled(req);
        if (external_screening) {
            // Some source rows (WAL values and decoded cache hits) already
            // have authoritative scores. Consume them once, including strict
            // distance predicates, rather than fetching/scoring them again.
            const distance = scratch.distances[i];
            if (scratch.error_bounds[i] == 0 and std.math.isFinite(distance)) {
                full_precision_count += 1;
                if (!has_extra_filters or try memberMatchesRequestWithCachePolicy(self, txn, member_id, distance, 0, scoring_req, &empty_filter_state, false, use_search_cache)) {
                    results.addResult(member_id, distance, 0);
                    profile.exact_vectors_scored += 1;
                }
                continue;
            }
            profile.exact_projection_vectors_scored += 1;
            if (projectionCannotBeatExactCutoff(scratch.distances[i], scratch.error_bounds[i], exact_cutoff.?)) {
                profile.exact_vectors_pruned_by_bound += 1;
                continue;
            }
        }
        // An existing full-vector cache hit is cheaper than two scoring
        // passes. Check it before decoding the optional native projection.
        if (use_search_cache) {
            if (borrowCachedVectorHandle(self, txn, member_id)) |cached_handle| {
                profile.vector_cache_hits += 1;
                var handle = cached_handle;
                defer handle.deinit();
                const dist = vec.distanceToQuery(exact_query, exact_query_measure, handle.view(), self.config.metric);
                if (!approximate_scoring and !std.math.isFinite(dist)) return error.IncompletePublishedSnapshot;
                full_precision_count += 1;
                if (has_extra_filters and !try memberMatchesRequestWithCachePolicy(self, txn, member_id, dist, 0, scoring_req, &empty_filter_state, false, use_search_cache)) continue;
                results.addResult(member_id, dist, 0);
                profile.exact_vectors_scored += 1;
                continue;
            }
        }
        if (screening_plane) |plane| {
            const row = original_positions[i];
            try plane.validateRow(row);
            const bounded = vec.certifiedDistanceToQueryF16(exact_query, exact_query_measure, screening_query_norm, plane.values[row * plane.dims ..][0..plane.dims], plane.scales[row], plane.error_norms[row], plane.decoded_norm_lower_bounds[row], self.config.metric);
            profile.exact_projection_vectors_scored += 1;
            if (std.math.isFinite(plane.error_norms[row]) and plane.error_norms[row] >= 0 and
                projectionCannotBeatExactCutoff(bounded.distance, bounded.error_bound, exact_cutoff.?))
            {
                profile.exact_vectors_pruned_by_bound += 1;
                continue;
            }
        }
        if (!indexHasExternalVectorLoader(self)) profile.vector_cache_misses += 1;
        fetch_member_ids[fetch_count] = member_id;
        if (external_screening) scratch.metadata[fetch_count] = scratch.metadata[i];
        fetch_count += 1;
        full_precision_count += 1;
    }
    const projection_count = profile.exact_projection_vectors_scored - projection_count_before;
    const score_bytes = (@as(u64, @intCast(full_precision_count)) *| @sizeOf(f32) +| projection_count *| @sizeOf(f16)) *| self.config.dims;
    noteLeafScanBytes(profile, 1, score_bytes);

    if (fetch_count == 0) return;

    const exact_distances = scratch.distances[0..fetch_count];
    var external_scored = false;
    const Index = comptime childType(@TypeOf(self));
    if (indexHasExternalVectorLoader(self) and comptime @hasDecl(Index, "scoreExternalVectorsSortedWithScratch")) {
        external_scored = if (comptime @hasDecl(Index, "scoreExternalVectorsWithScratchProfiled"))
            try self.scoreExternalVectorsWithScratchProfiled(txn, fetch_member_ids[0..fetch_count], exact_query, exact_query_measure, exact_distances, scratch.metadata[0..fetch_count], scratch.vector_views, scratch.lookups, scratch.key_views, scratch.values, scratch.vector_batch, external_screening, profile, use_search_cache)
        else if (!use_search_cache and comptime @hasDecl(Index, "scoreExternalVectorsSortedWithScratchUncached"))
            try self.scoreExternalVectorsSortedWithScratchUncached(
                txn,
                fetch_member_ids[0..fetch_count],
                exact_query,
                exact_query_measure,
                exact_distances,
                scratch.metadata,
                scratch.vector_views,
                scratch.lookups,
                scratch.key_views,
                scratch.values,
                scratch.vector_batch,
            )
        else
            try self.scoreExternalVectorsSortedWithScratch(
                txn,
                fetch_member_ids[0..fetch_count],
                exact_query,
                exact_query_measure,
                exact_distances,
                scratch.metadata,
                scratch.vector_views,
                scratch.lookups,
                scratch.key_views,
                scratch.values,
                scratch.vector_batch,
            );
    }

    if (external_scored) {
        for (fetch_member_ids[0..fetch_count], 0..) |member_id, i| {
            const dist = exact_distances[i];
            if (!std.math.isFinite(dist)) {
                if (coverage_policy == .complete_snapshot) return error.IncompletePublishedSnapshot;
                continue;
            }
            if (has_extra_filters and !try memberMatchesRequestWithCachePolicy(self, txn, member_id, dist, 0, scoring_req, &empty_filter_state, false, use_search_cache)) {
                continue;
            }
            results.addResult(member_id, dist, 0);
            profile.exact_vectors_scored += 1;
        }
        return;
    }

    const vector_views = scratch.vector_views[0..fetch_count];
    try loadVectorIdsSortedWithScratchWithCachePolicy(
        self,
        txn,
        fetch_member_ids[0..fetch_count],
        vector_views,
        scratch.lookups,
        scratch.key_views,
        scratch.values,
        scratch.vector,
        scratch.vector_batch,
        use_search_cache,
    );
    const scored_positions = scratch.positions[0..fetch_count];
    var scored_count: usize = 0;
    for (vector_views, 0..) |member_vec, i| {
        if (member_vec.len == 0) continue;
        vector_views[scored_count] = member_vec;
        scored_positions[scored_count] = i;
        scored_count += 1;
    }
    if (coverage_policy == .complete_snapshot and scored_count != fetch_count) {
        return error.IncompletePublishedSnapshot;
    }
    if (scored_count == 0) return;
    try search_types.checkCancelled(req);
    try search_runtime.exactDistancesToStoredVectorsCancellable(
        self.config,
        exact_query,
        exact_query_measure,
        vector_views[0..scored_count],
        exact_distances[0..scored_count],
        req.cancellation,
    );
    try search_types.checkCancelled(req);
    for (scored_positions[0..scored_count], 0..) |member_index, dist_index| {
        if (dist_index % 256 == 0) try search_types.checkCancelled(req);
        const member_id = fetch_member_ids[member_index];
        const dist = exact_distances[dist_index];
        if (!approximate_scoring and !std.math.isFinite(dist)) return error.IncompletePublishedSnapshot;
        if (has_extra_filters and !try memberMatchesRequestWithCachePolicy(self, txn, member_id, dist, 0, scoring_req, &empty_filter_state, false, use_search_cache)) {
            continue;
        }
        results.addResult(member_id, dist, 0);
        profile.exact_vectors_scored += 1;
    }
}

fn exactTopKCutoff(results: *const search_results.ApproxSearchResults, k: usize) ?f32 {
    if (k == 0 or results.items.items.len < k) return null;
    // Complete-snapshot scoring admits finite authoritative scores only. The
    // max-heap root is therefore the cutoff; do not scan O(k) per posting.
    const worst = results.items.peek() orelse return null;
    if (worst.error_bound != 0 or !std.math.isFinite(worst.distance)) return null;
    return worst.distance;
}

fn projectionCannotBeatExactCutoff(distance: f32, error_bound: f32, cutoff: f32) bool {
    return std.math.isFinite(distance) and std.math.isFinite(error_bound) and
        error_bound >= 0 and std.math.isFinite(cutoff) and distance - error_bound > cutoff;
}

test "exact projection screening retains overlaps ties and unresolved bounds" {
    try std.testing.expect(projectionCannotBeatExactCutoff(3, 0.5, 2));
    try std.testing.expect(!projectionCannotBeatExactCutoff(3, 1, 2));
    try std.testing.expect(!projectionCannotBeatExactCutoff(3, 2, 2));
    try std.testing.expect(!projectionCannotBeatExactCutoff(3, -1, 2));
    try std.testing.expect(!projectionCannotBeatExactCutoff(3, std.math.inf(f32), 2));
    try std.testing.expect(!projectionCannotBeatExactCutoff(std.math.nan(f32), 0, 2));
    var results = try search_results.ApproxSearchResults.initCapacity(std.testing.allocator, 2, 2, 2);
    defer results.deinit();
    results.addResult(1, 1, 0);
    try std.testing.expect(exactTopKCutoff(&results, 2) == null);
    results.addResult(2, 2, 0);
    try std.testing.expectEqual(@as(?f32, 2), exactTopKCutoff(&results, 2));
    results.items.items[0].error_bound = 0.01;
    try std.testing.expect(exactTopKCutoff(&results, 2) == null);
}

pub fn rerankResults(
    self: anytype,
    txn: anytype,
    approx_results: *search_results.ApproxSearchResults,
    query: []const f32,
    query_measure: f32,
    req: search_types.SearchRequest,
    filter_state: *const search_types.RequestFilterState,
    scratch: anytype,
    profile: *search_types.SearchProfile,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) !search_results.SearchResults {
    return rerankResultsWithCachePolicy(self, txn, approx_results, query, query_measure, req, filter_state, scratch, profile, true, now_fn_u64, elapsed_fn_u64);
}

fn completeDeferredProjectionScores(
    config: types.HBCConfig,
    query: []const f32,
    query_measure: f32,
    items: []search_results.ApproxSearchResult,
    cancellation: ?search_types.CancellationToken,
) !void {
    const query_norm: f32 = switch (config.metric) {
        .inner_product => vec.norm(query),
        .cosine => query_measure,
        .l2_squared => 0,
    };
    for (items, 0..) |*item, i| {
        if ((i & 0xff) == 0) {
            if (cancellation) |token| if (token.isCancelled()) return error.Cancelled;
        }
        if (item.bounded_projection) continue;
        const projection = item.projection orelse continue;
        if (projection.verify_payload)
            try hbc_runtime.validateProjectionPayload(projection.values, projection.checksum, projection.verification);
        const distance = vec.distanceToQueryF16(
            query,
            query_measure,
            projection.values,
            projection.scale,
            config.metric,
        );
        const bounded = vec.boundedDistanceFromProjectionMetadata(
            distance,
            query_norm,
            projection.error_norm,
            projection.decoded_norm_lower_bound,
            config.metric,
        );
        item.distance = bounded.distance;
        item.error_bound = bounded.error_bound;
        item.bounded_projection = true;
    }
}

test "deferred posting projection completes a RaBit-admitted score" {
    const projection_values = [_]f16{ 1, 2 };
    var items = [_]search_results.ApproxSearchResult{.{
        .vector_id = 7,
        .distance = 123,
        .error_bound = 9,
        .bounded_projection = false,
        .projection = .{
            .values = &projection_values,
            .scale = 1,
            .error_norm = 0,
            .decoded_norm_lower_bound = 0,
            .checksum = 42,
        },
    }};
    try completeDeferredProjectionScores(
        .{ .dims = 2, .metric = .inner_product },
        &.{ 3, 4 },
        0,
        &items,
        null,
    );
    try std.testing.expect(items[0].bounded_projection);
    try std.testing.expectApproxEqAbs(@as(f32, -11), items[0].distance, 0.0001);
    // The projection bound retains the small floating-point arithmetic guard
    // even when the persisted reconstruction error itself is zero.
    try std.testing.expect(items[0].error_bound >= 0);
    try std.testing.expect(items[0].error_bound < 0.001);
}

fn rerankResultsWithCachePolicy(
    self: anytype,
    txn: anytype,
    approx_results: *search_results.ApproxSearchResults,
    query: []const f32,
    query_measure: f32,
    req: search_types.SearchRequest,
    filter_state: *const search_types.RequestFilterState,
    scratch: anytype,
    profile: *search_types.SearchProfile,
    comptime use_search_cache: bool,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) !search_results.SearchResults {
    const start = now_fn_u64();
    const io_stage = passage_io.enter(.rerank);
    defer _ = passage_io.enter(io_stage);
    defer profile.rerank_ns += elapsed_fn_u64(start);
    const coverage_policy = search_types.coveragePolicy(req);
    const ranked_items = approx_results.items.items;
    const compact_sort = if (comptime @hasDecl(childType(@TypeOf(self)), "nativeCompactRerankSort"))
        self.nativeCompactRerankSort()
    else
        false;
    const has_extra_filters = search_runtime.requestHasExtraFilters(req, filter_state);
    try scratch.ensureRerankCapacity(self.alloc, ranked_items.len);

    const prepare_start = now_fn_u64();
    // Candidates admitted by posting-local RaBitQ carry a generation-leased
    // float16 projection. Complete only that bounded heap before ordering;
    // authoritative residual completion below remains limited to intervals
    // that can cross the public top-k boundary.
    const projection_start = now_fn_u64();
    try completeDeferredProjectionScores(self.config, query, query_measure, ranked_items, req.cancellation);
    profile.projection_completion_ns += elapsed_fn_u64(projection_start);
    search_mod.sortRerankCandidates(ranked_items, scratch.vector_ids, scratch.positions, compact_sort);

    var rerank_selection = selectRerankCandidatesInto(scratch.flags[0..ranked_items.len], ranked_items, rerankBoundaryK(req), req, self.config.rerank_policy);

    // A group certificate only excludes distant rows. It does not turn
    // an unambiguous four-bit estimate into an authoritative score.
    const certified_page = profile.subgroup_leaves_scored != 0 and
        (if (comptime @hasDecl(childType(@TypeOf(self)), "nativeCertifiedSubgroupsEnabled")) self.nativeCertifiedSubgroupsEnabled() else false);
    const complete_scores = (req.exact_result_scores or certified_page) and self.config.rerank_policy != .never;
    // Postprocessing may select any returned row. Use the full window for
    // exact completion and its stop proof, keeping pairwise diagnostics at
    // the requested rerank boundary.
    const score_count = if (complete_scores) @min(req.k, ranked_items.len) else rerank_selection.top_k_count;
    if (complete_scores) rerank_selection.rerank_candidate_count += selectEstimatedPrefix(
        ranked_items,
        rerank_selection.flags,
        score_count,
    );

    profile.approx_candidate_count = ranked_items.len;
    profile.top_k_count = rerank_selection.top_k_count;
    profile.rerank_candidate_count = rerank_selection.rerank_candidate_count;
    profile.ambiguous_top_k_pairs = rerank_selection.ambiguous_top_k_pairs;
    profile.ambiguous_boundary_pairs = rerank_selection.ambiguous_boundary_pairs;
    profile.ambiguous_distance_over_hits = rerank_selection.ambiguous_distance_over_hits;
    profile.ambiguous_distance_under_hits = rerank_selection.ambiguous_distance_under_hits;
    profile.full_rerank_due_to_threshold = rerank_selection.full_rerank_due_to_threshold;
    profile.min_distance_gap_top_k = rerank_selection.min_distance_gap_top_k;
    profile.min_interval_gap_top_k = rerank_selection.min_interval_gap_top_k;
    profile.closest_pair_top_k = rerank_selection.closest_pair_top_k;
    profile.boundary_pair = rerank_selection.boundary_pair;
    profile.boundary_tail_error_avg = rerank_selection.boundary_tail_error_avg;
    profile.boundary_tail_error_max = rerank_selection.boundary_tail_error_max;
    profile.boundary_tail_distance_gap_avg = rerank_selection.boundary_tail_distance_gap_avg;
    profile.boundary_tail_distance_gap_min = rerank_selection.boundary_tail_distance_gap_min;
    profile.boundary_tail_distance_gap_max = rerank_selection.boundary_tail_distance_gap_max;
    profile.boundary_tail_interval_gap_avg = rerank_selection.boundary_tail_interval_gap_avg;
    profile.boundary_tail_interval_gap_min = rerank_selection.boundary_tail_interval_gap_min;
    profile.boundary_tail_interval_gap_max = rerank_selection.boundary_tail_interval_gap_max;
    profile.approx_top_count = rerank_selection.approx_top_count;
    profile.approx_top = rerank_selection.approx_top;
    profile.rerank_prepare_ns += elapsed_fn_u64(prepare_start);

    var rerank_count = rerank_selection.rerank_candidate_count;
    var completing_promoted = false;
    const count_bounds = if (comptime @hasDecl(childType(@TypeOf(self)), "nativeCountRerankBounds"))
        self.nativeCountRerankBounds()
    else
        false;
    while (rerank_count > 0) {
        const select_start = now_fn_u64();
        var rerank_positions = selectedRerankCandidatePositionsInto(ranked_items, rerank_selection.flags, scratch.positions[0..rerank_count]);
        profile.rerank_select_positions_ns += elapsed_fn_u64(select_start);
        // The bounded pass can prove that candidates outside the original
        // quantized rerank window overlap the exact top-k boundary. Reserve
        // the full result shell so expanding the completion set remains
        // allocation-free and cannot overrun a rerank-sized view.
        const vector_views = scratch.vector_views[0..ranked_items.len];
        const exact_distances = scratch.distances[0..ranked_items.len];

        var external_scored = false;
        const Index = comptime childType(@TypeOf(self));
        if (indexHasExternalVectorLoader(self) and comptime @hasDecl(Index, "scoreExternalRerankCandidatesSortedWithScratch")) bounded: {
            if (completing_promoted) break :bounded;
            if (comptime @hasDecl(Index, "externalBoundedScoringAvailable")) {
                // Posting-local bounds require no source load. Preserve their
                // full-shell boundary refinement even without native f16.
                for (rerank_positions) |position| {
                    if (!ranked_items[position].bounded_projection) {
                        if (!self.externalBoundedScoringAvailable(txn)) break :bounded;
                        break;
                    }
                }
            }

            // Candidate admission is ordered by the RaBitQ plane, while this
            // pass replaces those estimates with the tighter float16 plane.
            // RaBitQ's stochastic error interval is a rerank-selection policy,
            // not a proof that an unread candidate cannot cross a float16
            // boundary. Refining only a prefix lost 3.4 recall points on the
            // public 50K workload even with exhaustive leaf coverage. Load the
            // complete selected shell before applying the float16 overlap
            // policy below. The external loader still sorts physical reads by
            // shard/offset, so retaining vector-id order here avoids a second
            // query-local sort without sacrificing I/O locality.
            // Posting-local float16 rows already carry this deterministic
            // interval. Compact only the unresolved subset in place; the
            // selection flags retain the complete shell for boundary proof.
            var unresolved_count: usize = 0;
            for (rerank_positions) |index| {
                if (ranked_items[index].bounded_projection) continue;
                rerank_positions[unresolved_count] = index;
                unresolved_count += 1;
            }
            rerank_positions = rerank_positions[0..unresolved_count];
            const max_external_rerank_batch = externalRerankBatchSize(self.config.dims, rerank_positions.len);
            try scratch.ensureVectorDecodeCapacity(self.alloc, max_external_rerank_batch);
            var offset: usize = 0;
            while (offset < rerank_positions.len) {
                try search_types.checkCancelled(req);
                const batch_end = @min(offset + max_external_rerank_batch, rerank_positions.len);
                const batch_positions = rerank_positions[offset..batch_end];
                const batch_distances = exact_distances[0..batch_positions.len];
                const batch_bounds = scratch.error_bounds[0..batch_positions.len];
                const handled = if (!use_search_cache and comptime @hasDecl(Index, "scoreExternalRerankCandidatesSortedWithScratchUncached"))
                    try self.scoreExternalRerankCandidatesSortedWithScratchUncached(
                        txn,
                        ranked_items,
                        batch_positions,
                        query,
                        query_measure,
                        batch_distances,
                        batch_bounds,
                        scratch.vector_ids,
                        scratch.bounded_projections,
                        scratch.metadata,
                        scratch.vector_views,
                        scratch.lookups,
                        scratch.key_views,
                        scratch.values,
                        scratch.vector_batch,
                        scratch.score_bounds[0..batch_positions.len],
                        scratch.score_bounds[batch_positions.len .. 2 * batch_positions.len],
                        profile,
                    )
                else
                    try self.scoreExternalRerankCandidatesSortedWithScratch(
                        txn,
                        ranked_items,
                        batch_positions,
                        query,
                        query_measure,
                        batch_distances,
                        batch_bounds,
                        scratch.vector_ids,
                        scratch.bounded_projections,
                        scratch.metadata,
                        scratch.vector_views,
                        scratch.lookups,
                        scratch.key_views,
                        scratch.values,
                        scratch.vector_batch,
                        scratch.score_bounds[0..batch_positions.len],
                        scratch.score_bounds[batch_positions.len .. 2 * batch_positions.len],
                        profile,
                    );
                if (!handled) {
                    // Include posting-local rows that were compacted out of
                    // the projection reads when falling back to exact scores.
                    rerank_positions = selectedRerankCandidatePositionsInto(ranked_items, rerank_selection.flags, scratch.positions[0..rerank_count]);
                    break :bounded;
                }
                var batch_is_authoritative = true;
                for (batch_positions, 0..) |index, slot| {
                    const item = &ranked_items[index];
                    item.distance = batch_distances[slot];
                    item.error_bound = batch_bounds[slot];
                    item.bounded_projection = true;
                    item.source_scored = item.error_bound == 0;
                    if (!std.math.isFinite(item.distance)) {
                        if (coverage_policy == .complete_snapshot) return error.IncompletePublishedSnapshot;
                        item.distance = std.math.inf(f32);
                        item.error_bound = 0;
                        continue;
                    }
                    if (has_extra_filters and !try memberMatchesRequestWithCachePolicy(
                        self,
                        txn,
                        item.vector_id,
                        item.distance,
                        item.error_bound,
                        req,
                        filter_state,
                        item.error_bound > 0,
                        use_search_cache,
                    )) {
                        item.distance = std.math.inf(f32);
                        item.error_bound = 0;
                        continue;
                    }
                    if (item.error_bound == 0) {
                        profile.exact_vectors_scored += 1;
                        profile.reranked_vectors += 1;
                    } else {
                        batch_is_authoritative = false;
                    }
                }
                // A primary/cache-backed candidate batch has already done the
                // complete exact rerank. Preserve the established profiling
                // semantics without counting a float16 candidate-plane scan
                // as an authoritative completion batch.
                if (batch_is_authoritative) {
                    profile.rerank_batches += 1;
                    profile.rerank_max_batch_size = @max(profile.rerank_max_batch_size, batch_positions.len);
                }
                offset = batch_end;
            }
            external_scored = true;
            search_mod.sortRerankCandidates(ranked_items, scratch.vector_ids, scratch.positions, compact_sort);
            const completion_count = markAuthoritativeCompletionCandidates(
                rerank_selection.flags,
                ranked_items,
                score_count,
                req,
                scratch.score_bounds,
            );
            rerank_positions = selectedRerankCandidatePositionsInto(
                ranked_items,
                rerank_selection.flags,
                scratch.positions[0..completion_count],
            );
        }
        if (indexHasExternalVectorLoader(self) and comptime @hasDecl(Index, "scoreExternalRerankVectorsSortedWithScratch")) {
            // Most exact rerank sets fit in a small, already-reserved scratch
            // window. Score those as one physical-read unit so the external
            // store can order the complete set by file/offset and pay one
            // lease, arena, and sort. Large sets retain 128-entry checkpoints
            // so the boundary proof can still stop before loading a long tail.
            const max_external_rerank_batch = externalRerankBatchSize(self.config.dims, rerank_positions.len);
            try scratch.ensureVectorDecodeCapacity(self.alloc, max_external_rerank_batch);
            const adapt = score_count != 0 and adaptiveExternalRerank(req, self.config);
            if (adapt) {
                // Collect likely witnesses first, then test the most competitive
                // lower bounds. Restore physical loader order within each batch.
                if (builtin.is_test) if (passage_rerank_probe) |probe| {
                    probe.reordered += rerank_positions.len;
                };
                std.mem.sort(usize, rerank_positions, ranked_items, lowerBoundFirst);
            }
            var offset: usize = 0;
            while (offset < rerank_positions.len) {
                try search_types.checkCancelled(req);
                const remaining = rerank_positions.len - offset;
                const batch_end = offset + if (adapt)
                    adaptiveBatchSize(max_external_rerank_batch, score_count, offset, remaining)
                else
                    @min(max_external_rerank_batch, remaining);
                const batch_positions = rerank_positions[offset..batch_end];
                if (adapt) std.mem.sort(usize, batch_positions, ranked_items, struct {
                    fn less(items: []const search_results.ApproxSearchResult, a: usize, b: usize) bool {
                        return items[a].vector_id < items[b].vector_id;
                    }
                }.less);
                const batch_distances = exact_distances[0..batch_positions.len];
                const score_start = now_fn_u64();
                const handled = if (!use_search_cache and comptime @hasDecl(Index, "scoreExternalRerankVectorsSortedWithScratchUncached"))
                    try self.scoreExternalRerankVectorsSortedWithScratchUncached(
                        txn,
                        ranked_items,
                        batch_positions,
                        query,
                        query_measure,
                        batch_distances,
                        scratch.vector_ids,
                        scratch.bounded_projections,
                        scratch.metadata,
                        scratch.vector_views,
                        scratch.lookups,
                        scratch.key_views,
                        scratch.values,
                        scratch.vector_batch,
                        scratch.error_bounds,
                        profile,
                    )
                else
                    try self.scoreExternalRerankVectorsSortedWithScratch(
                        txn,
                        ranked_items,
                        batch_positions,
                        query,
                        query_measure,
                        batch_distances,
                        scratch.vector_ids,
                        scratch.bounded_projections,
                        scratch.metadata,
                        scratch.vector_views,
                        scratch.lookups,
                        scratch.key_views,
                        scratch.values,
                        scratch.vector_batch,
                        scratch.error_bounds,
                        profile,
                    );
                const score_elapsed = elapsed_fn_u64(score_start);
                profile.rerank_prefetch_ns += score_elapsed;
                profile.rerank_vector_load_ns += score_elapsed;
                if (!handled) {
                    if (offset != 0) return error.ExternalRerankCapabilityChanged;
                    // A generation may change between bounded and exact
                    // scoring. Fall back to the authoritative source loader
                    // for this completion set instead of exposing f16 scores.
                    external_scored = false;
                    break;
                }
                external_scored = true;
                profile.rerank_batches += 1;
                profile.rerank_max_batch_size = @max(profile.rerank_max_batch_size, batch_positions.len);

                const apply_start = now_fn_u64();
                for (batch_positions, 0..) |index, slot| {
                    if (slot % 64 == 0) try search_types.checkCancelled(req);
                    const item = &ranked_items[index];
                    const dist = batch_distances[slot];
                    if (builtin.is_test) if (passage_rerank_probe) |probe| {
                        if (std.math.isFinite(dist) and item.error_bound > 0 and !item.bounded_projection) {
                            probe.checked += 1;
                            probe.outside += @intFromBool(@abs(dist - item.distance) > item.error_bound);
                        }
                    };
                    rerank_selection.flags[index] = false;
                    if (!std.math.isFinite(dist)) {
                        if (coverage_policy == .complete_snapshot) return error.IncompletePublishedSnapshot;
                        item.distance = std.math.inf(f32);
                        item.error_bound = 0;
                        continue;
                    }
                    if (has_extra_filters and !try memberMatchesRequestWithCachePolicy(self, txn, item.vector_id, dist, 0, req, filter_state, false, use_search_cache)) {
                        item.distance = std.math.inf(f32);
                        item.error_bound = 0;
                        continue;
                    }
                    item.distance = dist;
                    item.error_bound = 0;
                    item.source_scored = true;
                    profile.exact_vectors_scored += 1;
                    profile.reranked_vectors += 1;
                }
                profile.rerank_apply_ns += elapsed_fn_u64(apply_start);
                offset = batch_end;

                if (offset < rerank_positions.len and remainingRerankCandidatesCannotEnter(
                    ranked_items,
                    rerank_selection.flags,
                    score_count,
                    complete_scores,
                    scratch.distances,
                    count_bounds,
                )) {
                    profile.rerank_candidates_skipped_by_bound += rerank_positions.len - offset;
                    discardPendingRerankCandidates(ranked_items, rerank_selection.flags);
                    break;
                }
            }
        }

        if (!external_scored) {
            const batch_size = externalRerankBatchSize(self.config.dims, rerank_positions.len);
            try scratch.ensureVectorDecodeCapacity(self.alloc, batch_size);
            var offset: usize = 0;
            while (offset < rerank_positions.len) {
                try search_types.checkCancelled(req);
                const positions = rerank_positions[offset..][0..@min(batch_size, rerank_positions.len - offset)];
                offset += positions.len;
                const preload_start = now_fn_u64();
                try loadRerankVectorsSortedWithScratch(
                    self,
                    txn,
                    ranked_items,
                    positions,
                    vector_views,
                    scratch.vector_ids,
                    scratch.lookups,
                    scratch.key_views,
                    scratch.values,
                    scratch.vector,
                    scratch.vector_batch,
                    use_search_cache,
                );
                const preload_elapsed = elapsed_fn_u64(preload_start);
                profile.rerank_prefetch_ns += preload_elapsed;
                profile.rerank_vector_load_ns += preload_elapsed;

                var loaded_count: usize = 0;
                for (positions, 0..) |index, slot| {
                    const item = &ranked_items[index];
                    if (!std.math.isFinite(item.distance)) continue;
                    const member_vec = vector_views[slot];
                    if (member_vec.len == 0) {
                        if (coverage_policy == .complete_snapshot) return error.IncompletePublishedSnapshot;
                        item.distance = std.math.inf(f32);
                        item.error_bound = 0;
                        continue;
                    }
                    vector_views[loaded_count] = member_vec;
                    loaded_count += 1;
                }
                const dist_start = now_fn_u64();
                try search_types.checkCancelled(req);
                try search_runtime.exactDistancesToStoredVectorsCancellable(self.config, query, query_measure, vector_views[0..loaded_count], exact_distances[0..loaded_count], req.cancellation);
                try search_types.checkCancelled(req);
                profile.rerank_distance_ns += elapsed_fn_u64(dist_start);

                profile.rerank_batches += 1;
                profile.rerank_max_batch_size = @max(profile.rerank_max_batch_size, positions.len);
                const apply_start = now_fn_u64();
                var exact_idx: usize = 0;
                for (positions, 0..) |index, slot| {
                    if (slot % 256 == 0) try search_types.checkCancelled(req);
                    const item = &ranked_items[index];
                    if (!std.math.isFinite(item.distance)) continue;
                    const dist = exact_distances[exact_idx];
                    exact_idx += 1;
                    if (!std.math.isFinite(dist)) {
                        item.distance = std.math.inf(f32);
                        item.error_bound = 0;
                        continue;
                    }
                    if (has_extra_filters and !try memberMatchesRequestWithCachePolicy(self, txn, item.vector_id, dist, 0, req, filter_state, false, use_search_cache)) {
                        item.distance = std.math.inf(f32);
                        item.error_bound = 0;
                        continue;
                    }
                    item.distance = dist;
                    item.error_bound = 0;
                    item.source_scored = true;
                    profile.exact_vectors_scored += 1;
                    profile.reranked_vectors += 1;
                }
                profile.rerank_apply_ns += elapsed_fn_u64(apply_start);
            }
        }

        const resort_start = now_fn_u64();
        search_mod.sortRerankCandidates(ranked_items, scratch.vector_ids, scratch.positions, compact_sort);
        profile.rerank_resort_ns += elapsed_fn_u64(resort_start);
        if (!complete_scores) break;
        // Exact scores can promote previously unselected estimates into the
        // returned prefix. Each pass completes or removes every selected row.
        @memset(rerank_selection.flags, false);
        rerank_count = selectEstimatedPrefix(ranked_items, rerank_selection.flags, score_count);
        profile.rerank_candidate_count += rerank_count;
        completing_promoted = true;
    }

    const finalize_start = now_fn_u64();
    // Missing vectors and failed residual filters sort to the end. A short
    // result must not expose those sentinels as public hits.
    var keep = @min(req.k, ranked_items.len);
    while (keep > 0 and !std.math.isFinite(ranked_items[keep - 1].distance)) keep -= 1;
    var exact_results = try search_results.SearchResults.fromSortedApproxSlice(self.alloc, req.k, ranked_items[0..keep]);
    errdefer exact_results.deinit();
    profile.rerank_finalize_ns += elapsed_fn_u64(finalize_start);

    if (req.load_metadata) {
        const metadata_start = now_fn_u64();
        try populateMetadataWithScratch(self, txn, &exact_results, scratch, use_search_cache);
        profile.rerank_metadata_ns += elapsed_fn_u64(metadata_start);
    }
    return exact_results;
}

fn selectEstimatedPrefix(items: []const search_results.ApproxSearchResult, flags: []bool, prefix: usize) usize {
    var added: usize = 0;
    for (items[0..prefix], flags[0..prefix]) |item, *flag| {
        if (flag.* or item.source_scored or !std.math.isFinite(item.distance)) continue;
        flag.* = true;
        added += 1;
    }
    return added;
}

test "public rerank completes estimated prefix members and newly promoted hits" {
    var items = [_]search_results.ApproxSearchResult{
        .{ .vector_id = 7, .distance = 1, .error_bound = 0.1 },
        .{ .vector_id = 8, .distance = 2, .source_scored = true },
        .{ .vector_id = 9, .distance = 3, .error_bound = 0 }, // Clipped RaBitQ estimate.
    };
    var flags = [_]bool{ false, false, false };
    try std.testing.expectEqual(@as(usize, 1), selectEstimatedPrefix(&items, &flags, 2));
    try std.testing.expectEqualSlices(bool, &.{ true, false, false }, &flags);
    try std.testing.expectEqual(@as(usize, 0), selectEstimatedPrefix(&items, &flags, 2));
    items[0].distance = 4;
    items[0].error_bound = 0;
    items[0].source_scored = true;
    search_mod.sortApproxResultsByDistance(&items);
    @memset(&flags, false);
    try std.testing.expectEqual(@as(usize, 1), selectEstimatedPrefix(&items, &flags, 2));
    try std.testing.expectEqualSlices(bool, &.{ false, true, false }, &flags);
    try std.testing.expectEqual(@as(u64, 9), items[1].vector_id);
}

const external_rerank_locality_target_bytes: usize = 2 * 1024 * 1024;
const external_rerank_large_set_batch: usize = 128;

fn pendingLowerDistance(item: search_results.ApproxSearchResult) f32 {
    if (builtin.is_test and !item.bounded_projection) if (passage_rerank_probe) |probe| {
        return item.distance - item.error_bound * probe.tail_scale;
    };
    return item.distance - item.error_bound;
}

fn lowerBoundFirst(items: []const search_results.ApproxSearchResult, a: usize, b: usize) bool {
    const lhs = pendingLowerDistance(items[a]);
    const rhs = pendingLowerDistance(items[b]);
    if (std.math.isNan(lhs) != std.math.isNan(rhs)) return std.math.isNan(lhs);
    if (lhs < rhs) return true;
    if (rhs < lhs) return false;
    return items[a].vector_id < items[b].vector_id;
}

fn adaptiveExternalRerank(req: search_types.SearchRequest, config: anytype) bool {
    const enabled = req.adaptive_rerank or (builtin.is_test and passage_rerank_probe != null and passage_rerank_probe.?.adaptive);
    return enabled and config.metric == .cosine and config.use_quantization and config.quantization_bits == 4 and
        config.rerank_policy == .boundary and !search_types.requiresExhaustiveCoverage(req) and
        req.distance_over == null and req.distance_under == null;
}

test "adaptive external batches preserve exhaustive and threshold requests" {
    const Config = @import("types.zig").HBCConfig;
    var cfg: Config = .{ .dims = 768, .metric = .cosine, .use_quantization = true, .quantization_bits = 4, .rerank_policy = .boundary };
    var req: search_types.SearchRequest = .{ .query = &.{}, .k = 100, .search_effort = 0.5 };
    try std.testing.expect(!adaptiveExternalRerank(req, cfg));
    req.adaptive_rerank = true;
    try std.testing.expect(adaptiveExternalRerank(req, cfg));
    req.search_effort = 1;
    try std.testing.expect(!adaptiveExternalRerank(req, cfg));
    req.search_effort = 0.5;
    req.distance_under = 0.7;
    try std.testing.expect(!adaptiveExternalRerank(req, cfg));
    req.distance_under = null;
    cfg.rerank_policy = .always;
    try std.testing.expect(!adaptiveExternalRerank(req, cfg));
    cfg.rerank_policy = .boundary;
    cfg.quantization_bits = 1;
    try std.testing.expect(!adaptiveExternalRerank(req, cfg));
}

fn adaptiveBatchSize(cap: usize, k: usize, scored: usize, remaining: usize) usize {
    // Get a page of witnesses before testing the boundary. Check more
    // often near the tail while retaining both hard limits.
    const target = if (scored < k) k - scored else std.math.clamp(remaining / 4, 16, 64);
    return @min(cap, target, remaining);
}

test "adaptive external batches respect witness, byte and tail limits" {
    try std.testing.expectEqual(@as(usize, 100), adaptiveBatchSize(128, 100, 0, 300));
    try std.testing.expectEqual(@as(usize, 32), adaptiveBatchSize(32, 100, 32, 400));
    try std.testing.expectEqual(@as(usize, 50), adaptiveBatchSize(128, 100, 100, 200));
    try std.testing.expectEqual(@as(usize, 5), adaptiveBatchSize(128, 100, 295, 5));
}

fn externalRerankBatchSize(dims: usize, candidate_count: usize) usize {
    if (candidate_count == 0) return 0;
    const vector_bytes = std.math.mul(usize, @max(dims, 1), @sizeOf(f32)) catch return external_rerank_large_set_batch;
    // Keep exact reranking interruptible and bound every external fetch by
    // both candidate count and decoded-vector bytes. In particular, small
    // dimensions must not turn an ambiguous full shell into one arbitrarily
    // large request merely because its payload happens to fit in 2 MiB.
    const byte_bounded = @max(external_rerank_locality_target_bytes / vector_bytes, 1);
    return @min(candidate_count, @min(external_rerank_large_set_batch, byte_bounded));
}

test "external rerank batches are bounded by candidates and decoded bytes" {
    try std.testing.expectEqual(@as(usize, 128), externalRerankBatchSize(768, 447));
    try std.testing.expectEqual(@as(usize, 128), externalRerankBatchSize(768, 900));
    try std.testing.expectEqual(@as(usize, 128), externalRerankBatchSize(1536, 341));
    // Very wide vectors remain byte bounded below the ordinary count limit.
    try std.testing.expectEqual(@as(usize, 32), externalRerankBatchSize(16_384, 128));
    // Low-dimensional sets retain the latency/cancellation checkpoint.
    try std.testing.expectEqual(@as(usize, 128), externalRerankBatchSize(2, 1025));
    try std.testing.expectEqual(@as(usize, 31), externalRerankBatchSize(2, 31));
    try std.testing.expectEqual(@as(usize, 0), externalRerankBatchSize(768, 0));
}

fn selectRerankCandidates(
    alloc: std.mem.Allocator,
    ranked_items: []const search_results.ApproxSearchResult,
    k: usize,
    req: search_types.SearchRequest,
    policy: types.HBCConfig.RerankPolicy,
) !RerankSelection {
    const flags = try alloc.alloc(bool, ranked_items.len);
    return selectRerankCandidatesInto(flags, ranked_items, k, req, policy);
}

fn selectRerankCandidatesInto(
    flags_storage: []bool,
    ranked_items: []const search_results.ApproxSearchResult,
    k: usize,
    req: search_types.SearchRequest,
    policy: types.HBCConfig.RerankPolicy,
) RerankSelection {
    const flags = flags_storage[0..ranked_items.len];
    @memset(flags, false);
    var selection = RerankSelection{
        .flags = flags,
        .approx_candidate_count = ranked_items.len,
        .top_k_count = @min(k, ranked_items.len),
    };
    switch (policy) {
        .never => {},
        .always => {
            @memset(flags, true);
            selection.rerank_candidate_count = ranked_items.len;
        },
        .boundary => markBoundaryRerankCandidates(&selection, ranked_items, req),
    }
    return selection;
}

fn rerankBoundaryK(req: search_types.SearchRequest) usize {
    const explicit = req.rerank_k orelse return req.k;
    if (explicit == 0) return 0;
    return @min(explicit, req.k);
}

const RerankSelection = struct {
    flags: []bool,
    approx_candidate_count: usize,
    top_k_count: usize,
    rerank_candidate_count: usize = 0,
    ambiguous_top_k_pairs: usize = 0,
    ambiguous_boundary_pairs: usize = 0,
    ambiguous_distance_over_hits: usize = 0,
    ambiguous_distance_under_hits: usize = 0,
    full_rerank_due_to_threshold: bool = false,
    min_distance_gap_top_k: f32 = std.math.floatMax(f32),
    min_interval_gap_top_k: f32 = std.math.floatMax(f32),
    closest_pair_top_k: ?search_types.DebugPair = null,
    boundary_pair: ?search_types.DebugPair = null,
    boundary_tail_error_sum: f64 = 0,
    boundary_tail_error_avg: f32 = 0,
    boundary_tail_error_max: f32 = 0,
    boundary_tail_distance_gap_sum: f64 = 0,
    boundary_tail_distance_gap_avg: f32 = 0,
    boundary_tail_distance_gap_min: f32 = std.math.floatMax(f32),
    boundary_tail_distance_gap_max: f32 = -std.math.floatMax(f32),
    boundary_tail_interval_gap_sum: f64 = 0,
    boundary_tail_interval_gap_avg: f32 = 0,
    boundary_tail_interval_gap_min: f32 = std.math.floatMax(f32),
    boundary_tail_interval_gap_max: f32 = -std.math.floatMax(f32),
    approx_top_count: usize = 0,
    approx_top: [5]search_types.DebugHit = .{ .{}, .{}, .{}, .{}, .{} },
};

fn markBoundaryRerankCandidates(
    selection: *RerankSelection,
    ranked_items: []const search_results.ApproxSearchResult,
    req: search_types.SearchRequest,
) void {
    const flags = selection.flags;
    const limit = selection.top_k_count;
    if (limit == 0) return;

    selection.approx_top_count = @min(limit, selection.approx_top.len);
    for (0..selection.approx_top_count) |i| {
        selection.approx_top[i] = debugHitFromApprox(ranked_items[i]);
    }

    for (ranked_items[0..limit]) |item| {
        if (req.distance_over) |threshold| {
            if (approxResultMaybeOver(item, threshold) and !approxResultDefinitelyOver(item, threshold)) {
                selection.ambiguous_distance_over_hits += 1;
                @memset(flags, true);
                selection.rerank_candidate_count = ranked_items.len;
                selection.full_rerank_due_to_threshold = true;
                return;
            }
        }
        if (req.distance_under) |threshold| {
            if (approxResultMaybeUnder(item, threshold) and !approxResultDefinitelyUnder(item, threshold)) {
                selection.ambiguous_distance_under_hits += 1;
                @memset(flags, true);
                selection.rerank_candidate_count = ranked_items.len;
                selection.full_rerank_due_to_threshold = true;
                return;
            }
        }
    }

    for (0..limit) |i| {
        for (i + 1..limit) |j| {
            const pair = debugPairFromApprox(ranked_items[i], ranked_items[j]);
            if (pair.distance_gap < selection.min_distance_gap_top_k) {
                selection.min_distance_gap_top_k = pair.distance_gap;
            }
            if (pair.interval_gap < selection.min_interval_gap_top_k) {
                selection.min_interval_gap_top_k = pair.interval_gap;
                selection.closest_pair_top_k = pair;
            }
            if (pair.overlaps) {
                selection.ambiguous_top_k_pairs += 1;
            }
        }
    }
    if (selection.min_distance_gap_top_k == std.math.floatMax(f32)) selection.min_distance_gap_top_k = 0;
    if (selection.min_interval_gap_top_k == std.math.floatMax(f32)) selection.min_interval_gap_top_k = 0;

    const boundary_index = limit - 1;
    if (selection.boundary_pair == null and limit < ranked_items.len) {
        selection.boundary_pair = debugPairFromApprox(ranked_items[boundary_index], ranked_items[limit]);
    }
    if (limit < ranked_items.len) {
        const boundary = ranked_items[boundary_index];
        var boundary_has_overlap = false;
        for (0..ranked_items.len) |j| {
            if (j == boundary_index) continue;
            if (!approxIntervalsOverlap(boundary, ranked_items[j])) continue;
            flags[j] = true;
            boundary_has_overlap = true;
            selection.ambiguous_boundary_pairs += 1;
            const pair = debugPairFromApprox(boundary, ranked_items[j]);
            selection.boundary_tail_error_sum += ranked_items[j].error_bound;
            selection.boundary_tail_error_max = @max(selection.boundary_tail_error_max, ranked_items[j].error_bound);
            selection.boundary_tail_distance_gap_sum += pair.distance_gap;
            selection.boundary_tail_distance_gap_min = @min(selection.boundary_tail_distance_gap_min, pair.distance_gap);
            selection.boundary_tail_distance_gap_max = @max(selection.boundary_tail_distance_gap_max, pair.distance_gap);
            selection.boundary_tail_interval_gap_sum += pair.interval_gap;
            selection.boundary_tail_interval_gap_min = @min(selection.boundary_tail_interval_gap_min, pair.interval_gap);
            selection.boundary_tail_interval_gap_max = @max(selection.boundary_tail_interval_gap_max, pair.interval_gap);
            if (selection.boundary_pair == null or pair.interval_gap < selection.boundary_pair.?.interval_gap) {
                selection.boundary_pair = pair;
            }
        }
        if (boundary_has_overlap) flags[boundary_index] = true;
    }
    if (selection.ambiguous_boundary_pairs > 0) {
        const count = @as(f64, @floatFromInt(selection.ambiguous_boundary_pairs));
        selection.boundary_tail_error_avg = @floatCast(selection.boundary_tail_error_sum / count);
        selection.boundary_tail_distance_gap_avg = @floatCast(selection.boundary_tail_distance_gap_sum / count);
        selection.boundary_tail_interval_gap_avg = @floatCast(selection.boundary_tail_interval_gap_sum / count);
    } else {
        selection.boundary_tail_distance_gap_min = 0;
        selection.boundary_tail_distance_gap_max = 0;
        selection.boundary_tail_interval_gap_min = 0;
        selection.boundary_tail_interval_gap_max = 0;
    }
    selection.rerank_candidate_count = countSelectedRerankCandidates(flags);
}

fn approxResultMaybeOver(item: search_results.ApproxSearchResult, distance: f32) bool {
    return item.distance + item.error_bound >= distance;
}

fn approxResultDefinitelyOver(item: search_results.ApproxSearchResult, distance: f32) bool {
    return item.distance - item.error_bound > distance;
}

fn approxResultMaybeUnder(item: search_results.ApproxSearchResult, distance: f32) bool {
    return item.distance - item.error_bound <= distance;
}

fn approxResultDefinitelyUnder(item: search_results.ApproxSearchResult, distance: f32) bool {
    return item.distance + item.error_bound < distance;
}

fn countSelectedRerankCandidates(flags: []const bool) usize {
    var count: usize = 0;
    for (flags) |selected| {
        if (selected) count += 1;
    }
    return count;
}

/// Selects the minimal provably sufficient float32 completion set after a
/// bounded candidate plane has scored the corpus shell. The kth-smallest
/// upper endpoint is an upper bound on the true kth score; therefore every
/// non-exact candidate whose lower endpoint can cross it is completed. Once
/// those candidates are exact, every omitted interval starts strictly beyond
/// a known top-k witness and cannot change membership or public ordering.
fn markAuthoritativeCompletionCandidates(
    flags: []bool,
    ranked_items: []const search_results.ApproxSearchResult,
    top_k: usize,
    req: search_types.SearchRequest,
    upper_storage: []f32,
) usize {
    @memset(flags, false);
    if (top_k == 0 or ranked_items.len == 0 or upper_storage.len < ranked_items.len) return 0;
    var upper_count: usize = 0;
    for (ranked_items) |item| {
        const upper = item.distance + item.error_bound;
        if (!std.math.isFinite(upper)) continue;
        upper_storage[upper_count] = upper;
        upper_count += 1;
    }
    if (upper_count < @min(top_k, ranked_items.len)) {
        var count: usize = 0;
        for (ranked_items, flags) |item, *selected| {
            selected.* = item.error_bound > 0;
            if (selected.*) count += 1;
        }
        return count;
    }
    std.mem.sort(f32, upper_storage[0..upper_count], {}, struct {
        fn lessThan(_: void, lhs: f32, rhs: f32) bool {
            return lhs < rhs;
        }
    }.lessThan);
    const kth_upper = upper_storage[@min(top_k, upper_count) - 1];
    var count: usize = 0;
    for (ranked_items, flags) |item, *selected| {
        if (item.error_bound <= 0) continue;
        const crosses_membership = item.distance - item.error_bound <= kth_upper;
        const crosses_over = if (req.distance_over) |threshold|
            item.distance - item.error_bound <= threshold and
                item.distance + item.error_bound >= threshold
        else
            false;
        const crosses_under = if (req.distance_under) |threshold|
            item.distance - item.error_bound <= threshold and
                item.distance + item.error_bound >= threshold
        else
            false;
        selected.* = crosses_membership or crosses_over or crosses_under;
        if (selected.*) count += 1;
    }
    return count;
}

/// Returns a conservative upper bound on the true kth score among an already
/// retained bounded candidate shell. A routing lower bound strictly beyond
/// this value proves that an unseen posting cannot contribute to top-k.
fn approxTopKUpperBound(
    ranked_items: []const search_results.ApproxSearchResult,
    top_k: usize,
    upper_storage: []f32,
) ?f32 {
    if (top_k == 0 or ranked_items.len < top_k or upper_storage.len < ranked_items.len) return null;
    var upper_count: usize = 0;
    for (ranked_items) |item| {
        const upper = item.distance + item.error_bound;
        if (!std.math.isFinite(upper)) continue;
        upper_storage[upper_count] = upper;
        upper_count += 1;
    }
    if (upper_count < top_k) return null;
    std.mem.sort(f32, upper_storage[0..upper_count], {}, struct {
        fn lessThan(_: void, lhs: f32, rhs: f32) bool {
            return lhs < rhs;
        }
    }.lessThan);
    return upper_storage[top_k - 1];
}

test "flat routing top-k upper bound is conservative" {
    const items = [_]search_results.ApproxSearchResult{
        .{ .vector_id = 1, .distance = 0.10, .error_bound = 0.02 },
        .{ .vector_id = 2, .distance = 0.20, .error_bound = 0.03 },
        .{ .vector_id = 3, .distance = 0.15, .error_bound = 0.01 },
    };
    var storage: [items.len]f32 = undefined;
    try std.testing.expectApproxEqAbs(@as(f32, 0.16), approxTopKUpperBound(&items, 2, &storage).?, 0.000001);
    try std.testing.expect(approxTopKUpperBound(items[0..1], 2, &storage) == null);
}

test "bounded candidate completion selects every possible top-k crossover" {
    var items = [_]search_results.ApproxSearchResult{
        .{ .vector_id = 1, .distance = 1.0, .error_bound = 0.01 },
        .{ .vector_id = 2, .distance = 2.0, .error_bound = 0.05 },
        .{ .vector_id = 3, .distance = 2.08, .error_bound = 0.08 },
        .{ .vector_id = 4, .distance = 9.0, .error_bound = 0.1 },
    };
    var flags: [items.len]bool = undefined;
    var upper: [items.len]f32 = undefined;
    const count = markAuthoritativeCompletionCandidates(&flags, &items, 2, .{ .query = &.{}, .k = 2 }, &upper);
    try std.testing.expectEqual(@as(usize, 3), count);
    try std.testing.expectEqualSlices(bool, &.{ true, true, true, false }, &flags);

    // Once the first three values are authoritative, the far bounded tail is
    // still omitted and every public top-k score is exact.
    for (items[0..3]) |*item| item.error_bound = 0;
    const complete = markAuthoritativeCompletionCandidates(&flags, &items, 2, .{ .query = &.{}, .k = 2 }, &upper);
    try std.testing.expectEqual(@as(usize, 0), complete);
}

/// Returns true only when `top_k` already-scored/permanently-retained
/// candidates have upper bounds strictly below every still-selected
/// candidate's lower bound. This lets external reranking stop between sorted
/// artifact batches without weakening membership recall.
fn remainingRerankCandidatesCannotEnter(
    ranked_items: []const search_results.ApproxSearchResult,
    pending_flags: []const bool,
    top_k: usize,
    require_source_witnesses: bool,
    upper_storage: []f32,
    count_bounds: bool,
) bool {
    if (top_k == 0 or upper_storage.len < ranked_items.len) return false;
    var retained_count: usize = 0;
    var pending_lower = std.math.inf(f32);
    for (ranked_items, pending_flags) |item, pending| {
        if (pending) {
            pending_lower = @min(pending_lower, pendingLowerDistance(item));
            continue;
        }
        // An estimated hit can still disappear when its source or residual
        // predicate is checked. It cannot witness a full public page yet.
        if (require_source_witnesses and !item.source_scored) continue;
        const upper = item.distance + item.error_bound;
        if (!std.math.isFinite(upper)) continue;
        upper_storage[retained_count] = upper;
        retained_count += 1;
    }
    if (retained_count < top_k or !std.math.isFinite(pending_lower)) return false;
    if (count_bounds) {
        // kth(upper) < min(pending) iff at least k retained witnesses
        // strictly precede it. Equal distances can still change ID order.
        // The existing scratch is contiguous and contains finite bounds only.
        var witnesses: usize = 0;
        for (upper_storage[0..retained_count]) |upper| witnesses += @intFromBool(upper < pending_lower);
        return witnesses >= top_k;
    }
    std.mem.sort(f32, upper_storage[0..retained_count], {}, struct {
        fn lessThan(_: void, lhs: f32, rhs: f32) bool {
            return lhs < rhs;
        }
    }.lessThan);
    return upper_storage[top_k - 1] < pending_lower;
}

test "guarded adaptive batches widen only uncertain tail distances" {
    var items = [_]search_results.ApproxSearchResult{
        .{ .vector_id = 2, .distance = 1, .source_scored = true },
        .{ .vector_id = 1, .distance = 1.25, .error_bound = 0.125 },
    };
    const saved = passage_rerank_probe;
    defer passage_rerank_probe = saved;
    var probe = PassageRerankProbe{ .adaptive = true };
    passage_rerank_probe = &probe;
    var scratch: [items.len]f32 = undefined;
    for ([_]bool{ true, false }) |count| {
        probe.tail_scale = 1;
        items[1].bounded_projection = false;
        try std.testing.expect(remainingRerankCandidatesCannotEnter(&items, &.{ false, true }, 1, true, &scratch, count));
        probe.tail_scale = 2.5;
        try std.testing.expect(!remainingRerankCandidatesCannotEnter(&items, &.{ false, true }, 1, true, &scratch, count));
        items[1].bounded_projection = true;
        try std.testing.expect(remainingRerankCandidatesCannotEnter(&items, &.{ false, true }, 1, true, &scratch, count));
    }
}

test "progressive rerank witness counting agrees with sorted bounds at every cutoff" {
    var items: [37]search_results.ApproxSearchResult = undefined;
    var pending: [items.len]bool = undefined;
    var storage: [items.len]f32 = undefined;
    var prng = std.Random.DefaultPrng.init(593);
    const random = prng.random();
    for (0..48) |trial| {
        for (&items, &pending, 0..) |*item, *flag, i| {
            item.* = .{ .vector_id = i + 1, .distance = if (i == 0) std.math.inf(f32) else @as(f32, @floatFromInt(random.int(u4))) - 8, .error_bound = @floatFromInt(random.int(u2)), .source_scored = random.boolean() };
            flag.* = trial == 0 or (trial > 1 and random.boolean());
        }
        for ([_]bool{ false, true }) |strict| {
            for (0..items.len + 2) |k| {
                const expected = remainingRerankCandidatesCannotEnter(&items, &pending, k, strict, &storage, false);
                try std.testing.expectEqual(expected, remainingRerankCandidatesCannotEnter(&items, &pending, k, strict, &storage, true));
            }
        }
    }
}

test "progressive rerank stops only beyond retained kth upper bound" {
    const items = [_]search_results.ApproxSearchResult{
        .{ .vector_id = 1, .distance = 1.0, .error_bound = 0 },
        .{ .vector_id = 2, .distance = 2.0, .error_bound = 0.1 },
        .{ .vector_id = 3, .distance = 4.0, .error_bound = 0.2 },
        .{ .vector_id = 4, .distance = 6.0, .error_bound = 0.5 },
    };
    var storage: [items.len]f32 = undefined;
    try std.testing.expect(remainingRerankCandidatesCannotEnter(&items, &.{ false, false, true, true }, 2, false, &storage, true));
    try std.testing.expect(!remainingRerankCandidatesCannotEnter(&items, &.{ false, true, true, true }, 2, false, &storage, true));

    try std.testing.expect(!remainingRerankCandidatesCannotEnter(&items, &.{ false, false, true, true }, 2, true, &storage, true));
    var verified = items;
    for (verified[0..2]) |*item| {
        item.source_scored = true;
        item.error_bound = 0;
    }
    try std.testing.expect(remainingRerankCandidatesCannotEnter(&verified, &.{ false, false, true, true }, 2, true, &storage, true));
    // An equal lower bound can still win the ID tie break.
    verified[2].distance = 2;
    verified[2].error_bound = 0;
    verified[2].vector_id = 0;
    try std.testing.expect(!remainingRerankCandidatesCannotEnter(&verified, &.{ false, false, true, true }, 2, true, &storage, true));
    var overlapping = items;
    overlapping[2].distance = 2.0;
    overlapping[2].error_bound = 0.5;
    try std.testing.expect(!remainingRerankCandidatesCannotEnter(&overlapping, &.{ false, false, true, true }, 2, false, &storage, true));
}

fn selectedRerankCandidatePositions(
    alloc: std.mem.Allocator,
    ranked_items: []const search_results.ApproxSearchResult,
    flags: []const bool,
    count: usize,
) ![]usize {
    const positions = try alloc.alloc(usize, count);
    const used = selectedRerankCandidatePositionsInto(ranked_items, flags, positions);
    std.debug.assert(used.len == count);
    return positions;
}

fn selectedRerankCandidatePositionsInto(
    ranked_items: []const search_results.ApproxSearchResult,
    flags: []const bool,
    positions: []usize,
) []usize {
    var out: usize = 0;
    for (flags, 0..) |selected, index| {
        if (!selected) continue;
        positions[out] = index;
        out += 1;
    }
    const used = positions[0..out];
    std.mem.sort(usize, used, ranked_items, struct {
        fn lessThan(items: []const search_results.ApproxSearchResult, a: usize, b: usize) bool {
            return items[a].vector_id < items[b].vector_id;
        }
    }.lessThan);
    return used;
}

fn discardPendingRerankCandidates(
    ranked_items: []search_results.ApproxSearchResult,
    pending_flags: []bool,
) void {
    for (ranked_items, pending_flags) |*item, *pending| {
        if (!pending.*) continue;
        item.distance = std.math.inf(f32);
        item.error_bound = 0;
        pending.* = false;
    }
}

test "bound-skipped rerank candidates cannot re-enter final approximate sort" {
    var items = [_]search_results.ApproxSearchResult{
        .{ .vector_id = 1, .distance = 1.0, .error_bound = 0 },
        .{ .vector_id = 2, .distance = 1.1, .error_bound = 0.2 },
        .{ .vector_id = 3, .distance = 1.2, .error_bound = 0.2 },
    };
    var pending = [_]bool{ false, true, true };
    discardPendingRerankCandidates(&items, &pending);
    try std.testing.expect(std.math.isInf(items[1].distance));
    try std.testing.expect(std.math.isInf(items[2].distance));
    try std.testing.expectEqual(@as(f32, 0), items[1].error_bound);
    try std.testing.expectEqualSlices(bool, &.{ false, false, false }, &pending);
}

fn loadRerankVectorsSorted(
    self: anytype,
    txn: anytype,
    ranked_items: []const search_results.ApproxSearchResult,
    rerank_positions: []const usize,
    vector_views: [][]const f32,
    scratch: []f32,
) !void {
    const lookups = try self.alloc.alloc(FixedKeyLookup, rerank_positions.len);
    defer self.alloc.free(lookups);
    const key_views = try self.alloc.alloc([]const u8, rerank_positions.len);
    defer self.alloc.free(key_views);
    const values = try self.alloc.alloc(?[]const u8, rerank_positions.len);
    defer self.alloc.free(values);
    const vector_ids = try self.alloc.alloc(u64, rerank_positions.len);
    defer self.alloc.free(vector_ids);
    const batch_scratch = try self.alloc.alloc(f32, scratch.len * rerank_positions.len);
    defer self.alloc.free(batch_scratch);
    try loadRerankVectorsSortedWithScratch(self, txn, ranked_items, rerank_positions, vector_views, vector_ids, lookups, key_views, values, scratch, batch_scratch, true);
}

fn loadRerankVectorsSortedWithScratch(
    self: anytype,
    txn: anytype,
    ranked_items: []const search_results.ApproxSearchResult,
    rerank_positions: []const usize,
    vector_views: [][]const f32,
    vector_id_storage: []u64,
    lookup_storage: []FixedKeyLookup,
    key_views_storage: [][]const u8,
    values_storage: []?[]const u8,
    scratch: []f32,
    batch_scratch: []f32,
    comptime use_cache: bool,
) !void {
    if (vector_id_storage.len < rerank_positions.len) return error.InvalidArgument;
    const vector_ids = vector_id_storage[0..rerank_positions.len];
    for (rerank_positions, 0..) |index, slot| vector_ids[slot] = ranked_items[index].vector_id;
    try loadVectorIdsSortedWithScratchWithCachePolicy(self, txn, vector_ids, vector_views, lookup_storage, key_views_storage, values_storage, scratch, batch_scratch, use_cache);
}

fn loadVectorIdsSortedWithScratch(
    self: anytype,
    txn: anytype,
    vector_ids: []const u64,
    vector_views: [][]const f32,
    lookup_storage: []FixedKeyLookup,
    key_views_storage: [][]const u8,
    values_storage: []?[]const u8,
    scratch: []f32,
    batch_scratch: []f32,
) !void {
    return loadVectorIdsSortedWithScratchWithCachePolicy(
        self,
        txn,
        vector_ids,
        vector_views,
        lookup_storage,
        key_views_storage,
        values_storage,
        scratch,
        batch_scratch,
        true,
    );
}

fn loadVectorIdsSortedWithScratchWithCachePolicy(
    self: anytype,
    txn: anytype,
    vector_ids: []const u64,
    vector_views: [][]const f32,
    lookup_storage: []FixedKeyLookup,
    key_views_storage: [][]const u8,
    values_storage: []?[]const u8,
    scratch: []f32,
    batch_scratch: []f32,
    comptime use_cache: bool,
) !void {
    const Index = comptime childType(@TypeOf(self));
    std.debug.assert(vector_views.len >= vector_ids.len);
    std.debug.assert(lookup_storage.len >= vector_ids.len);
    std.debug.assert(key_views_storage.len >= vector_ids.len);
    std.debug.assert(values_storage.len >= vector_ids.len);
    for (vector_views[0..vector_ids.len]) |*view| view.* = &.{};
    if (indexHasExternalVectorLoader(self)) {
        if (comptime @hasDecl(Index, "getExternalVectorViewsSortedWithScratch")) {
            const loaded = if (!use_cache and comptime @hasDecl(Index, "getExternalVectorViewsSortedWithScratchUncached"))
                try self.getExternalVectorViewsSortedWithScratchUncached(
                    txn,
                    vector_ids,
                    vector_views,
                    lookup_storage,
                    key_views_storage,
                    values_storage,
                    scratch,
                    batch_scratch,
                )
            else
                try self.getExternalVectorViewsSortedWithScratch(
                    txn,
                    vector_ids,
                    vector_views,
                    lookup_storage,
                    key_views_storage,
                    values_storage,
                    scratch,
                    batch_scratch,
                );
            if (loaded) return;
        }
        const dims = scratch.len;
        std.debug.assert(batch_scratch.len >= dims * vector_ids.len);
        for (vector_ids, 0..) |vector_id, slot| {
            const slot_scratch = batch_scratch[slot * dims ..][0..dims];
            vector_views[slot] = if (!use_cache and comptime @hasDecl(Index, "getVectorIntoUncached"))
                self.getVectorIntoUncached(txn, vector_id, slot_scratch) catch |err| try missingVectorOrError(err)
            else
                self.getVectorInto(txn, vector_id, slot_scratch) catch |err| try missingVectorOrError(err);
        }
        return;
    }

    if (comptime !txnSupportsGetManySorted(@TypeOf(txn))) {
        const dims = scratch.len;
        std.debug.assert(batch_scratch.len >= dims * vector_ids.len);
        for (vector_ids, 0..) |vector_id, slot| {
            const slot_scratch = batch_scratch[slot * dims ..][0..dims];
            vector_views[slot] = if (!use_cache and comptime @hasDecl(Index, "getVectorIntoUncached"))
                self.getVectorIntoUncached(txn, vector_id, slot_scratch) catch |err| try missingVectorOrError(err)
            else
                self.getVectorInto(txn, vector_id, slot_scratch) catch |err| try missingVectorOrError(err);
        }
        return;
    }

    var lookup_count: usize = 0;
    for (vector_ids, 0..) |vector_id, slot| {
        if (use_cache) {
            if (borrowCachedVectorHandle(self, txn, vector_id)) |cached_handle| {
                var handle = cached_handle;
                defer handle.deinit();
                const cached = handle.view();
                const slot_scratch = batch_scratch[slot * scratch.len ..][0..scratch.len];
                if (cached.len > slot_scratch.len) return error.BufferTooSmall;
                @memcpy(slot_scratch[0..cached.len], cached);
                if (builtin.is_test and comptime @hasDecl(Index, "notifyVectorViewLoadForTest")) {
                    self.notifyVectorViewLoadForTest(vector_id);
                }
                vector_views[slot] = slot_scratch[0..cached.len];
                continue;
            }
        }
        var key: [10]u8 = undefined;
        _ = hbc.encodeVecKey(&key, vector_id);
        lookup_storage[lookup_count] = .{
            .item_index = slot,
            .vector_id = vector_id,
            .key = key,
            .vector_cache_fill_epoch = if (use_cache) beginVectorCacheFillIfSupported(self, txn, vector_id).epoch else 0,
        };
        lookup_count += 1;
    }
    if (lookup_count == 0) return;

    const lookups = lookup_storage[0..lookup_count];
    const key_views = key_views_storage[0..lookup_count];
    const values = values_storage[0..lookup_count];
    std.mem.sort(FixedKeyLookup, lookups, {}, lessFixedKeyLookup);
    for (lookups, 0..) |*lookup, i| key_views[i] = lookup.key[0..];

    if (comptime @hasDecl(Index, "vectorArtifactReadNamespace")) {
        switch (self.vectorArtifactReadNamespace()) {
            .vecs => try getNamespacedManySorted(self, txn, .vecs, key_views, values),
            .vecs_transient => try getNamespacedManySorted(self, txn, .vecs_transient, key_views, values),
            else => unreachable,
        }
    } else {
        try getNamespacedManySorted(self, txn, .vecs, key_views, values);
    }
    for (values, 0..) |maybe_value, i| {
        const value = maybe_value orelse continue;
        if (use_cache) {
            if (borrowCachedVectorHandle(self, txn, lookups[i].vector_id)) |cached_handle| {
                var handle = cached_handle;
                defer handle.deinit();
                const cached = handle.view();
                const slot_scratch = batch_scratch[lookups[i].item_index * scratch.len ..][0..scratch.len];
                if (cached.len > slot_scratch.len) return error.BufferTooSmall;
                @memcpy(slot_scratch[0..cached.len], cached);
                if (builtin.is_test and comptime @hasDecl(Index, "notifyVectorViewLoadForTest")) {
                    self.notifyVectorViewLoadForTest(lookups[i].vector_id);
                }
                vector_views[lookups[i].item_index] = slot_scratch[0..cached.len];
                continue;
            }
        }
        // Cache admission is an optimization, not an ownership contract.
        // Decode into this result's stable batch slot so a rejected cache
        // fill cannot leave every returned view aliasing the shared scalar
        // scratch buffer (and therefore the final vector decoded).
        const slot_scratch = batch_scratch[lookups[i].item_index * scratch.len ..][0..scratch.len];
        const view = try vectorViewFromRaw(value, slot_scratch);
        if (builtin.is_test and comptime @hasDecl(Index, "notifyVectorViewLoadForTest")) {
            self.notifyVectorViewLoadForTest(lookups[i].vector_id);
        }
        if (use_cache) {
            const guarded = comptime @hasDecl(Index, "beginVectorCacheFill");
            vector_views[lookups[i].item_index] = try cacheVectorAfterLoad(self, txn, lookups[i].vector_id, view, .{
                .guarded = guarded,
                .epoch = lookups[i].vector_cache_fill_epoch,
            });
        } else {
            vector_views[lookups[i].item_index] = view;
        }
    }
}

/// Narrow test seam for the cache-admission ownership regression. Keeping the
/// generic loader private in production avoids widening the vector-index API.
pub fn loadVectorIdsSortedWithScratchForTest(
    self: anytype,
    txn: anytype,
    vector_ids: []const u64,
    vector_views: [][]const f32,
    lookup_storage: []search_runtime.RerankLookup,
    key_views_storage: [][]const u8,
    values_storage: []?[]const u8,
    scratch: []f32,
    batch_scratch: []f32,
) !void {
    if (!builtin.is_test) @compileError("test-only vector batch loader seam");
    return try loadVectorIdsSortedWithScratch(
        self,
        txn,
        vector_ids,
        vector_views,
        lookup_storage,
        key_views_storage,
        values_storage,
        scratch,
        batch_scratch,
    );
}

fn missingVectorOrError(err: anyerror) ![]const f32 {
    if (err == error.NotFound) return &.{};
    return err;
}

fn loadTransformedVectorIdsIntoMatrix(
    self: anytype,
    txn: anytype,
    vector_ids: []const u64,
    matrix: []f32,
    options: anytype,
) !void {
    const dims = self.config.dims;
    const matrix_floats = std.math.mul(usize, vector_ids.len, dims) catch return error.BufferTooSmall;
    if (matrix.len < matrix_floats) return error.BufferTooSmall;

    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "loadTransformedVectorIdsIntoMatrixWithWorkspace")) {
        if (try self.loadTransformedVectorIdsIntoMatrixWithWorkspace(
            txn,
            vector_ids,
            matrix,
            options,
        )) return;
    }

    const missing_ids = try self.alloc.alloc(u64, vector_ids.len);
    defer self.alloc.free(missing_ids);
    const missing_positions = try self.alloc.alloc(usize, vector_ids.len);
    defer self.alloc.free(missing_positions);

    var missing_count: usize = 0;
    const lookup = batchVectorLookup(options);
    for (vector_ids, 0..) |vector_id, i| {
        if (lookup) |batch_vectors| {
            if (batch_vectors.get(vector_id)) |vector| {
                const transformed = matrix[i * dims ..][0..dims];
                _ = self.transformVector(vector, transformed);
                continue;
            }
        }
        missing_ids[missing_count] = vector_id;
        missing_positions[missing_count] = i;
        missing_count += 1;
    }
    if (missing_count == 0) return;

    const lookups = try self.alloc.alloc(FixedKeyLookup, missing_count);
    defer self.alloc.free(lookups);
    const key_views = try self.alloc.alloc([]const u8, missing_count);
    defer self.alloc.free(key_views);
    const values = try self.alloc.alloc(?[]const u8, missing_count);
    defer self.alloc.free(values);
    const vector_scratch = try self.alloc.alloc(f32, dims);
    defer self.alloc.free(vector_scratch);

    if (comptime @hasDecl(Index, "loadExternalVectorsTransformedIntoMatrix")) {
        if (try self.loadExternalVectorsTransformedIntoMatrix(
            txn,
            missing_ids[0..missing_count],
            missing_positions[0..missing_count],
            matrix,
            lookups,
            key_views,
            values,
            vector_scratch,
        )) return;
    }

    const vector_views = try self.alloc.alloc([]const f32, missing_count);
    defer self.alloc.free(vector_views);
    const batch_scratch_floats = std.math.mul(usize, missing_count, dims) catch return error.BufferTooSmall;
    const batch_scratch = try self.alloc.alloc(f32, batch_scratch_floats);
    const batch_scratch_bytes = std.math.mul(usize, batch_scratch_floats, @sizeOf(f32)) catch return error.BufferTooSmall;
    addApplyWorkspaceBytes(self, @intCast(batch_scratch_bytes));
    defer {
        releaseApplyWorkspaceBytes(self, @intCast(batch_scratch_bytes));
        self.alloc.free(batch_scratch);
    }

    try loadVectorIdsSortedWithScratch(
        self,
        txn,
        missing_ids[0..missing_count],
        vector_views,
        lookups,
        key_views,
        values,
        vector_scratch,
        batch_scratch,
    );
    for (vector_views, 0..) |vector, i| {
        if (vector.len == 0) return error.NotFound;
        const transformed = matrix[missing_positions[i] * dims ..][0..dims];
        _ = self.transformVector(vector, transformed);
    }
}

pub fn loadPostingVectorsTransformed(
    self: anytype,
    txn: anytype,
    vector_ids: []const u64,
    matrix: []f32,
) !void {
    try loadTransformedVectorIdsIntoMatrix(self, txn, vector_ids, matrix, .{});
}

pub fn loadPostingVectorsTransformedWithOptions(
    self: anytype,
    txn: anytype,
    vector_ids: []const u64,
    matrix: []f32,
    options: anytype,
) !void {
    try loadTransformedVectorIdsIntoMatrix(self, txn, vector_ids, matrix, options);
}

fn recomputeAncestorCentroidsWithOptions(
    self: anytype,
    txn: anytype,
    start_parent_id: u64,
    options: hbc_runtime.BatchInsertOptions,
) !void {
    var parent_id = start_parent_id;
    while (parent_id != 0) {
        var parent = try loadNode(self, txn, parent_id);
        defer parent.deinit(self.alloc);
        try recomputeInternalCentroid(self, txn, &parent);
        try self.saveNodeWithOptionsMode(txn, &parent, options, false);
        parent_id = parent.parent;
    }
}

pub fn repairDirtyPostingsTxn(self: anytype, txn: anytype) !posting.PostingMaintenanceResult {
    return try spfresh_index.repairDirtyPostingsTxn(self, txn);
}

pub fn postingBacklogStatsTxn(self: anytype, txn: anytype) !posting.PostingBacklogStats {
    return try spfresh_index.postingBacklogStatsTxn(self, txn);
}

pub fn runAutoPostingMaintenanceTxn(self: anytype, txn: anytype) !void {
    return try spfresh_index.runAutoPostingMaintenanceTxn(self, txn);
}

pub fn repairDirtyPostingsTxnWithOptions(
    self: anytype,
    txn: anytype,
    options: posting.PostingMaintenanceOptions,
) !posting.PostingMaintenanceResult {
    return try spfresh_index.repairDirtyPostingsTxnWithOptions(self, txn, options);
}

test "loadVectorIdsSortedWithScratch external fallback keeps per-id vector views disjoint" {
    const TestTxn = struct {};
    const TestIndex = struct {
        pub fn hasExternalVectorLoader(_: @This()) bool {
            return true;
        }

        fn getVectorInto(_: @This(), _: TestTxn, vector_id: u64, scratch: []f32) ![]const f32 {
            scratch[0] = @floatFromInt(vector_id);
            scratch[1] = @floatFromInt(vector_id * 10);
            return scratch[0..2];
        }
    };

    const index = TestIndex{};
    const txn = TestTxn{};
    var vector_views: [2][]const f32 = undefined;
    var lookups: [2]FixedKeyLookup = undefined;
    var key_views: [2][]const u8 = undefined;
    var values: [2]?[]const u8 = .{ null, null };
    var scratch: [2]f32 = undefined;
    var batch_scratch: [4]f32 = undefined;

    try loadVectorIdsSortedWithScratch(
        index,
        txn,
        &.{ 1, 2 },
        vector_views[0..],
        lookups[0..],
        key_views[0..],
        values[0..],
        scratch[0..],
        batch_scratch[0..],
    );

    try std.testing.expectEqual(@as(usize, 2), vector_views[0].len);
    try std.testing.expectEqual(@as(usize, 2), vector_views[1].len);
    try std.testing.expectEqual(@as(f32, 1), vector_views[0][0]);
    try std.testing.expectEqual(@as(f32, 10), vector_views[0][1]);
    try std.testing.expectEqual(@as(f32, 2), vector_views[1][0]);
    try std.testing.expectEqual(@as(f32, 20), vector_views[1][1]);
    try std.testing.expect(@intFromPtr(vector_views[0].ptr) != @intFromPtr(vector_views[1].ptr));
}

test "loadTransformedVectorIdsIntoMatrix uses external transformed matrix loader" {
    const TestTxn = struct {};
    const TestConfig = struct {
        dims: usize = 2,
    };
    const TestIndex = struct {
        alloc: std.mem.Allocator,
        config: TestConfig,
        direct_calls: *usize,
        fallback_calls: *usize,

        fn transformVector(_: @This(), original: []const f32, transformed: []f32) []const f32 {
            @memcpy(transformed, original);
            return transformed;
        }

        pub fn loadExternalVectorsTransformedIntoMatrix(
            self: @This(),
            _: TestTxn,
            vector_ids: []const u64,
            matrix_positions: []const usize,
            matrix: []f32,
            _: []FixedKeyLookup,
            _: [][]const u8,
            _: []?[]const u8,
            _: []f32,
        ) !bool {
            self.direct_calls.* += 1;
            for (vector_ids, 0..) |vector_id, i| {
                const out = matrix[matrix_positions[i] * self.config.dims ..][0..self.config.dims];
                out[0] = @floatFromInt(vector_id);
                out[1] = @floatFromInt(vector_id * 10);
            }
            return true;
        }

        fn getVectorViewOrScratch(self: @This(), _: TestTxn, _: u64, _: []f32) ![]const f32 {
            self.fallback_calls.* += 1;
            return error.UnexpectedFallback;
        }

        fn getVectorInto(self: @This(), txn: TestTxn, vector_id: u64, scratch: []f32) ![]const f32 {
            return self.getVectorViewOrScratch(txn, vector_id, scratch);
        }
    };

    var direct_calls: usize = 0;
    var fallback_calls: usize = 0;
    const index = TestIndex{
        .alloc = std.testing.allocator,
        .config = .{},
        .direct_calls = &direct_calls,
        .fallback_calls = &fallback_calls,
    };
    var matrix: [4]f32 = undefined;
    try loadTransformedVectorIdsIntoMatrix(index, TestTxn{}, &.{ 3, 4 }, matrix[0..], .{});

    try std.testing.expectEqual(@as(usize, 1), direct_calls);
    try std.testing.expectEqual(@as(usize, 0), fallback_calls);
    try std.testing.expectEqual(@as(f32, 3), matrix[0]);
    try std.testing.expectEqual(@as(f32, 30), matrix[1]);
    try std.testing.expectEqual(@as(f32, 4), matrix[2]);
    try std.testing.expectEqual(@as(f32, 40), matrix[3]);
}

test "loadVectorIdsSortedWithScratch uses external batch scratch loader" {
    const TestTxn = struct {};
    const TestIndex = struct {
        calls: *usize,

        pub fn hasExternalVectorLoader(_: @This()) bool {
            return true;
        }

        pub fn getExternalVectorViewsSortedWithScratch(
            self: @This(),
            _: TestTxn,
            vector_ids: []const u64,
            vector_views: [][]const f32,
            _: []FixedKeyLookup,
            _: [][]const u8,
            _: []?[]const u8,
            _: []f32,
            batch_scratch: []f32,
        ) !bool {
            self.calls.* += 1;
            for (vector_ids, 0..) |vector_id, slot| {
                const view = batch_scratch[slot * 2 ..][0..2];
                view[0] = @floatFromInt(vector_id);
                view[1] = @floatFromInt(vector_id * 10);
                vector_views[slot] = view;
            }
            return true;
        }

        fn getVectorInto(_: @This(), _: TestTxn, _: u64, _: []f32) ![]const f32 {
            return error.UnexpectedFallback;
        }
    };

    var calls: usize = 0;
    const index = TestIndex{ .calls = &calls };
    const txn = TestTxn{};
    var vector_views: [2][]const f32 = undefined;
    var lookups: [2]FixedKeyLookup = undefined;
    var key_views: [2][]const u8 = undefined;
    var values: [2]?[]const u8 = .{ null, null };
    var scratch: [2]f32 = undefined;
    var batch_scratch: [4]f32 = undefined;

    try loadVectorIdsSortedWithScratch(
        index,
        txn,
        &.{ 1, 2 },
        vector_views[0..],
        lookups[0..],
        key_views[0..],
        values[0..],
        scratch[0..],
        batch_scratch[0..],
    );

    try std.testing.expectEqual(@as(usize, 1), calls);
    try std.testing.expectEqual(@as(f32, 1), vector_views[0][0]);
    try std.testing.expectEqual(@as(f32, 10), vector_views[0][1]);
    try std.testing.expectEqual(@as(f32, 2), vector_views[1][0]);
    try std.testing.expectEqual(@as(f32, 20), vector_views[1][1]);
    try std.testing.expect(@intFromPtr(vector_views[0].ptr) != @intFromPtr(vector_views[1].ptr));
}

test "boundary rerank selects only tail candidates overlapping kth candidate" {
    var ranked_items = [_]search_results.ApproxSearchResult{
        .{ .vector_id = 1, .distance = 0.10, .error_bound = 0.01 },
        .{ .vector_id = 2, .distance = 0.20, .error_bound = 0.01 },
        .{ .vector_id = 3, .distance = 0.205, .error_bound = 0.02 },
        .{ .vector_id = 4, .distance = 0.50, .error_bound = 0.01 },
    };
    const req: search_types.SearchRequest = .{
        .query = &.{},
        .k = 2,
    };

    const boundary = try selectRerankCandidates(std.testing.allocator, ranked_items[0..], req.k, req, .boundary);
    defer std.testing.allocator.free(boundary.flags);
    try std.testing.expect(!boundary.flags[0]);
    try std.testing.expect(boundary.flags[1]);
    try std.testing.expect(boundary.flags[2]);
    try std.testing.expect(!boundary.flags[3]);

    const always = try selectRerankCandidates(std.testing.allocator, ranked_items[0..], req.k, req, .always);
    defer std.testing.allocator.free(always.flags);
    for (always.flags) |selected| try std.testing.expect(selected);

    const never = try selectRerankCandidates(std.testing.allocator, ranked_items[0..], req.k, req, .never);
    defer std.testing.allocator.free(never.flags);
    for (never.flags) |selected| try std.testing.expect(!selected);
}

test "boundary rerank uses explicit rerank boundary below candidate window" {
    const req: search_types.SearchRequest = .{
        .query = &.{},
        .k = 1024,
        .rerank_k = 2,
    };
    try std.testing.expectEqual(@as(usize, 2), rerankBoundaryK(req));

    var ranked_items = [_]search_results.ApproxSearchResult{
        .{ .vector_id = 1, .distance = 0.10, .error_bound = 0.01 },
        .{ .vector_id = 2, .distance = 0.20, .error_bound = 0.01 },
        .{ .vector_id = 3, .distance = 0.205, .error_bound = 0.02 },
        .{ .vector_id = 4, .distance = 0.50, .error_bound = 0.01 },
    };
    var flags = @as([ranked_items.len]bool, @splat(false));
    const selected = selectRerankCandidatesInto(flags[0..], ranked_items[0..], rerankBoundaryK(req), req, .boundary);
    try std.testing.expectEqual(@as(usize, 2), selected.top_k_count);
    try std.testing.expect(!selected.flags[0]);
    try std.testing.expect(selected.flags[1]);
    try std.testing.expect(selected.flags[2]);
    try std.testing.expect(!selected.flags[3]);
}

test "boundary rerank skips stable ordering and top-k-only ambiguity" {
    const req: search_types.SearchRequest = .{
        .query = &.{},
        .k = 2,
    };

    var stable = [_]search_results.ApproxSearchResult{
        .{ .vector_id = 1, .distance = 1.0, .error_bound = 0.01 },
        .{ .vector_id = 2, .distance = 2.0, .error_bound = 0.01 },
        .{ .vector_id = 3, .distance = 3.0, .error_bound = 0.01 },
    };
    const stable_flags = try selectRerankCandidates(std.testing.allocator, stable[0..], req.k, req, .boundary);
    defer std.testing.allocator.free(stable_flags.flags);
    for (stable_flags.flags) |selected| try std.testing.expect(!selected);

    var top_k_only = [_]search_results.ApproxSearchResult{
        .{ .vector_id = 1, .distance = 1.0, .error_bound = 0.3 },
        .{ .vector_id = 2, .distance = 1.2, .error_bound = 0.3 },
        .{ .vector_id = 3, .distance = 3.0, .error_bound = 0.01 },
    };
    const top_k_flags = try selectRerankCandidates(std.testing.allocator, top_k_only[0..], req.k, req, .boundary);
    defer std.testing.allocator.free(top_k_flags.flags);
    try std.testing.expect(top_k_flags.flags[0]);
    try std.testing.expect(top_k_flags.flags[1]);
    try std.testing.expect(!top_k_flags.flags[2]);
}

test "boundary rerank ignores non-boundary top-k to tail overlap" {
    const req: search_types.SearchRequest = .{
        .query = &.{},
        .k = 2,
    };

    var non_boundary_overlap = [_]search_results.ApproxSearchResult{
        .{ .vector_id = 1, .distance = 0.10, .error_bound = 0.05 },
        .{ .vector_id = 2, .distance = 0.40, .error_bound = 0.01 },
        .{ .vector_id = 3, .distance = 0.55, .error_bound = 0.02 },
    };
    const selected = try selectRerankCandidates(std.testing.allocator, non_boundary_overlap[0..], req.k, req, .boundary);
    defer std.testing.allocator.free(selected.flags);
    for (selected.flags) |flag| try std.testing.expect(!flag);
    try std.testing.expectEqual(@as(usize, 0), selected.rerank_candidate_count);
    try std.testing.expectEqual(@as(usize, 0), selected.ambiguous_boundary_pairs);
}

test "boundary rerank includes tail interval overlap from candidate uncertainty" {
    const req: search_types.SearchRequest = .{
        .query = &.{},
        .k = 2,
    };

    var tail_bound_overlap = [_]search_results.ApproxSearchResult{
        .{ .vector_id = 1, .distance = 0.10, .error_bound = 0.01 },
        .{ .vector_id = 2, .distance = 0.40, .error_bound = 0.01 },
        .{ .vector_id = 3, .distance = 0.55, .error_bound = 0.20 },
    };
    const selected = try selectRerankCandidates(std.testing.allocator, tail_bound_overlap[0..], req.k, req, .boundary);
    defer std.testing.allocator.free(selected.flags);
    try std.testing.expect(!selected.flags[0]);
    try std.testing.expect(selected.flags[1]);
    try std.testing.expect(selected.flags[2]);
    try std.testing.expectEqual(@as(usize, 2), selected.rerank_candidate_count);
    try std.testing.expectEqual(@as(usize, 1), selected.ambiguous_boundary_pairs);
}

test "boundary rerank selects boundary overlap band only" {
    const req: search_types.SearchRequest = .{
        .query = &.{},
        .k = 2,
    };

    var boundary_band = [_]search_results.ApproxSearchResult{
        .{ .vector_id = 1, .distance = 0.10, .error_bound = 0.01 },
        .{ .vector_id = 2, .distance = 0.40, .error_bound = 0.10 },
        .{ .vector_id = 3, .distance = 0.45, .error_bound = 0.02 },
        .{ .vector_id = 4, .distance = 0.80, .error_bound = 0.01 },
    };
    const selected = try selectRerankCandidates(std.testing.allocator, boundary_band[0..], req.k, req, .boundary);
    defer std.testing.allocator.free(selected.flags);
    try std.testing.expect(!selected.flags[0]);
    try std.testing.expect(selected.flags[1]);
    try std.testing.expect(selected.flags[2]);
    try std.testing.expect(!selected.flags[3]);
    try std.testing.expectEqual(@as(usize, 2), selected.rerank_candidate_count);
    try std.testing.expectEqual(@as(usize, 1), selected.ambiguous_boundary_pairs);
}

test "boundary rerank threshold ambiguity selects retained approximate set" {
    var ranked_items = [_]search_results.ApproxSearchResult{
        .{ .vector_id = 1, .distance = 1.0, .error_bound = 0.2 },
        .{ .vector_id = 2, .distance = 2.0, .error_bound = 0.2 },
    };
    const distance_over: f32 = 1.1;
    const req: search_types.SearchRequest = .{
        .query = &.{},
        .k = 1,
        .distance_over = distance_over,
    };

    const boundary = try selectRerankCandidates(std.testing.allocator, ranked_items[0..], req.k, req, .boundary);
    defer std.testing.allocator.free(boundary.flags);
    for (boundary.flags) |selected| try std.testing.expect(selected);
}

test "estimate quantized distances rejects stale quantized count" {
    const alloc = std.testing.allocator;
    var quantizer = try quantizer_mod.RaBitQuantizer.init(alloc, 2, 42, .l2_squared);
    defer quantizer.deinit();

    const TestIndex = struct {
        config: types.HBCConfig,
        quantizer: quantizer_mod.RaBitQuantizer,
    };
    const self = TestIndex{
        .config = .{
            .dims = 2,
            .metric = .l2_squared,
        },
        .quantizer = quantizer,
    };

    const data = try alloc.dupe(f32, &.{ 1, 0, 0, 1, 1, 1 });
    defer alloc.free(data);
    const qs = hbc_runtime.QuantizedSet{
        .nonquant = .{
            .vectors = .{
                .dims = 2,
                .count = 3,
                .data = data,
            },
        },
    };

    var distances: [2]f32 = undefined;
    var error_bounds: [2]f32 = undefined;
    var scratch = try quantizer_mod.RaBitQuantizer.EstimateScratch.init(alloc, 2);
    defer scratch.deinit(alloc);

    try std.testing.expectError(
        error.Corrupted,
        estimateQuantizedDistances(&self, &qs, &.{ 1, 0 }, 0, distances[0..], error_bounds[0..], &scratch),
    );
}

test "native quantized read view declines stale payloads" {
    const TestIndex = struct {
        pub fn loadNativeQuantizedView(
            _: *@This(),
            _: void,
            _: u64,
            _: bool,
            _: usize,
        ) !?hbc_runtime.QuantizedSet {
            return error.Corrupted;
        }
    };
    var index: TestIndex = .{};
    try std.testing.expect((try loadNativeQuantizedReadView(&index, {}, 840, false, 169)) == null);
}

test "only root nodes use nonquantized payloads" {
    var root_leaf = types.Node{
        .id = 1,
        .is_leaf = true,
        .level = 0,
        .parent = 0,
        .centroid = &.{},
        .children = &.{},
        .members = &.{},
    };
    try std.testing.expect(usesNonQuantizedPayload(&root_leaf));

    var root_internal = types.Node{
        .id = 2,
        .is_leaf = false,
        .level = 0,
        .parent = 0,
        .centroid = &.{},
        .children = &.{},
        .members = &.{},
    };
    try std.testing.expect(usesNonQuantizedPayload(&root_internal));

    var child_leaf = types.Node{
        .id = 3,
        .is_leaf = true,
        .level = 1,
        .parent = 2,
        .centroid = &.{},
        .children = &.{},
        .members = &.{},
    };
    try std.testing.expect(!usesNonQuantizedPayload(&child_leaf));

    var child_internal = types.Node{
        .id = 4,
        .is_leaf = false,
        .level = 1,
        .parent = 2,
        .centroid = &.{},
        .children = &.{},
        .members = &.{},
    };
    try std.testing.expect(!usesNonQuantizedPayload(&child_internal));
}

test "dirty leaf payloads are not fresh stored payloads" {
    var leaf = types.Node{
        .id = 3,
        .is_leaf = true,
        .level = 1,
        .parent = 2,
        .centroid = &.{},
        .children = &.{},
        .members = &.{},
        .posting_state = .{ .payload_dirty = true, .dirty = true },
    };
    try std.testing.expect(!usesNonQuantizedPayload(&leaf));
    try std.testing.expect(!hasFreshStoredPayload(&leaf));

    leaf.posting_state.notePayloadRefreshed();
    try std.testing.expect(hasFreshStoredPayload(&leaf));
}

test "kmeans bulk builders pack bounded leaves" {
    const go_rand = @import("antfly_vector").go_rand;
    const MockIndex = struct {
        alloc: Allocator,
        config: types.HBCConfig,
        rng: go_rand.GoPcg,
        next_id: u64 = 1,
        leaf_count: usize = 0,
        max_leaf_members: usize = 0,
        internal_count: usize = 0,
        max_internal_children: usize = 0,
        nodes: std.AutoHashMapUnmanaged(u64, types.Node) = .empty,

        pub fn deinit(self: *@This()) void {
            var iterator = self.nodes.valueIterator();
            while (iterator.next()) |node| node.deinit(self.alloc);
            self.nodes.deinit(self.alloc);
        }

        fn nextNodeId(self: *@This()) u64 {
            const id = self.next_id;
            self.next_id += 1;
            return id;
        }

        fn putVecLeaf(_: *@This(), _: anytype, _: u64, _: u64) !void {}

        fn saveNodeBody(self: *@This(), _: anytype, node: *types.Node) !void {
            if (node.is_leaf) {
                self.leaf_count += 1;
                self.max_leaf_members = @max(self.max_leaf_members, node.members.len);
            } else {
                self.internal_count += 1;
                self.max_internal_children = @max(self.max_internal_children, node.children.len);
            }
            var cloned = try node.clone(self.alloc);
            errdefer cloned.deinit(self.alloc);
            if (try self.nodes.fetchPut(self.alloc, node.id, cloned)) |previous| {
                var old = previous.value;
                old.deinit(self.alloc);
            }
        }

        fn putNodeSplitRange(_: *@This(), _: anytype, _: u64, _: anytype) !void {}

        fn updateParent(_: *@This(), _: anytype, _: u64, _: u64) !void {}

        fn getCachedNodeClone(self: *@This(), node_id: u64) !?types.Node {
            const node = self.nodes.get(node_id) orelse return null;
            return try node.clone(self.alloc);
        }

        fn loadNodeFromStorage(self: *@This(), _: anytype, node_id: u64) !types.Node {
            const node = self.nodes.get(node_id) orelse return error.UnexpectedNodeLoad;
            return try node.clone(self.alloc);
        }

        fn cacheNode(_: *@This(), _: *const types.Node) !void {}
    };

    const raw = [_]f32{
        0.0,  0.0,
        0.1,  0.0,
        10.0, 10.0,
        10.1, 10.0,
        20.0, 0.0,
        20.1, 0.0,
    };
    const metadata = [_][]const u8{ "a", "b", "c", "d", "e", "f" };
    var inputs: [6]bulk_build.PreparedBulkBuildInput = undefined;
    for (&inputs, 0..) |*input, i| {
        const vector = raw[i * 2 ..][0..2];
        input.* = .{
            .vector_id = @intCast(i + 1),
            .vector = vector,
            .transformed = vector,
            .metadata = metadata[i],
        };
    }

    var mock = MockIndex{
        .alloc = std.testing.allocator,
        .config = .{
            .dims = 2,
            .leaf_size = 2,
            .branching_factor = 2,
            .metric = .cosine,
            .kmeans_max_iter = 4,
            .kmeans_update_strategy = .segmented,
            .use_quantization = false,
        },
        .rng = go_rand.GoPcg.init(42, 1024),
    };
    defer mock.deinit();

    var built = try buildBulkKmeansFromInputs(&mock, {}, &inputs);
    defer built.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 3), mock.leaf_count);
    try std.testing.expect(mock.max_leaf_members <= 2);
    try std.testing.expect(mock.internal_count > 1);
    try std.testing.expect(mock.max_internal_children <= 2);
    try std.testing.expectEqual(@as(usize, inputs.len), built.member_count);

    const clustering_cases = [_]struct { emeans: bool, sample_size: usize }{
        .{ .emeans = true, .sample_size = 0 },
        .{ .emeans = true, .sample_size = 3 },
        .{ .emeans = false, .sample_size = 3 },
    };
    for (clustering_cases) |case| {
        var experimental = MockIndex{
            .alloc = std.testing.allocator,
            .config = .{ .dims = 2, .leaf_size = 2, .branching_factor = 2, .metric = .l2_squared, .kmeans_backend = .cpu, .use_quantization = false, .bulk_build_training_sample_size = case.sample_size },
            .rng = go_rand.GoPcg.init(42, 1024),
        };
        defer experimental.deinit();
        var e_built = try buildBulkClusteredFromInputs(&experimental, {}, &inputs, case.emeans);
        defer e_built.deinit(std.testing.allocator);
        try std.testing.expectEqual(@as(usize, inputs.len), e_built.member_count);
        try std.testing.expect(experimental.max_leaf_members <= 2);
        try std.testing.expect(experimental.max_internal_children <= 2);
        var seen: [6]bool = @splat(false);
        var nodes = experimental.nodes.valueIterator();
        while (nodes.next()) |node| {
            if (!node.is_leaf) continue;
            for (node.members) |id| {
                try std.testing.expect(!seen[id - 1]);
                seen[id - 1] = true;
            }
        }
        for (seen) |present| try std.testing.expect(present);
    }

    var hierarchical = MockIndex{
        .alloc = std.testing.allocator,
        .config = mock.config,
        .rng = go_rand.GoPcg.init(42, 1024),
    };
    defer hierarchical.deinit();
    var hierarchical_built = try buildBulkHierarchicalKmeansFromInputs(&hierarchical, {}, &inputs);
    defer hierarchical_built.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 3), hierarchical.leaf_count);
    try std.testing.expect(hierarchical.max_leaf_members <= 2);
    try std.testing.expect(hierarchical.internal_count > 0);
    try std.testing.expect(hierarchical.max_internal_children <= 2);
    try std.testing.expectEqual(@as(usize, inputs.len), hierarchical_built.member_count);
}

pub fn populateMetadata(self: anytype, txn: anytype, results: *search_results.SearchResults) !void {
    return populateMetadataWithCachePolicy(self, txn, results, true);
}

fn populateMetadataWithCachePolicy(self: anytype, txn: anytype, results: *search_results.SearchResults, comptime use_cache: bool) !void {
    try self.bindTxnLike(txn);
    if (comptime txnSupportsGetManySorted(@TypeOf(txn))) {
        try populateMetadataBatched(self, txn, results, use_cache);
        return;
    }
    for (results.items.items) |*item| {
        if (item.metadata != null) continue;
        const data = (try loadMetadataRawWithCachePolicy(self, txn, item.vector_id, use_cache, isNotFoundGeneric)) orelse continue;
        item.metadata = try self.alloc.dupe(u8, data);
    }
}

fn populateMetadataWithScratch(self: anytype, txn: anytype, results: *search_results.SearchResults, scratch: anytype, comptime use_cache: bool) !void {
    try self.bindTxnLike(txn);
    if (comptime txnSupportsGetManySorted(@TypeOf(txn))) {
        try populateMetadataBatchedWithScratch(self, txn, results, scratch.lookups, scratch.key_views, scratch.values, use_cache);
        return;
    }
    try populateMetadataWithCachePolicy(self, txn, results, use_cache);
}

fn populateMetadataBatched(self: anytype, txn: anytype, results: *search_results.SearchResults, comptime use_cache: bool) !void {
    const lookups = try self.alloc.alloc(FixedKeyLookup, results.items.items.len);
    defer self.alloc.free(lookups);
    const key_views = try self.alloc.alloc([]const u8, results.items.items.len);
    defer self.alloc.free(key_views);
    const values = try self.alloc.alloc(?[]const u8, results.items.items.len);
    defer self.alloc.free(values);
    try populateMetadataBatchedWithScratch(self, txn, results, lookups, key_views, values, use_cache);
}

fn populateMetadataBatchedWithScratch(
    self: anytype,
    txn: anytype,
    results: *search_results.SearchResults,
    lookup_storage: []FixedKeyLookup,
    key_views_storage: [][]const u8,
    values_storage: []?[]const u8,
    comptime use_cache: bool,
) !void {
    var lookup_count: usize = 0;
    for (results.items.items, 0..) |item, index| {
        if (item.metadata != null) continue;
        if (use_cache) {
            if (borrowCachedMetadataHandle(self, txn, item.vector_id)) |cached_handle| {
                var handle = cached_handle;
                defer handle.deinit();
                results.items.items[index].metadata = try self.alloc.dupe(u8, handle.view());
                continue;
            }
        }
        const Index = comptime childType(@TypeOf(self));
        if (use_cache and comptime !@hasDecl(Index, "borrowCachedMetadata")) {
            if (self.getCachedMetadata(item.vector_id)) |cached| {
                results.items.items[index].metadata = try self.alloc.dupe(u8, cached);
                continue;
            }
        }
        var key: [10]u8 = undefined;
        _ = hbc.encodeVecMetaKey(&key, item.vector_id);
        lookup_storage[lookup_count] = .{
            .item_index = index,
            .vector_id = item.vector_id,
            .key = key,
        };
        lookup_count += 1;
    }
    if (lookup_count == 0) return;

    const lookups = lookup_storage[0..lookup_count];
    const key_views = key_views_storage[0..lookup_count];
    const values = values_storage[0..lookup_count];
    std.mem.sort(FixedKeyLookup, lookups, {}, lessFixedKeyLookup);
    for (lookups, 0..) |*lookup, i| key_views[i] = lookup.key[0..];

    const fill = if (use_cache) searchCacheFillForTxn(self, txn) else SearchCacheFill{ .guarded = false, .epoch = null };
    // The index wrapper may layer an immutable native generation over the
    // compatibility transaction (or use a transaction shell after fully
    // detaching it). Point metadata reads already honor that ownership map;
    // keep the batched fast path on the same snapshot rather than bypassing
    // it through the raw backend transaction.
    try getNamespacedManySorted(self, txn, .vecs, key_views, values);
    for (values, 0..) |maybe_value, i| {
        const value = maybe_value orelse continue;
        if (use_cache) _ = try cacheMetadataAfterLoad(self, lookups[i].vector_id, value, fill);
        results.items.items[lookups[i].item_index].metadata = try self.alloc.dupe(u8, value);
    }
}

pub fn memberMatchesRequest(
    self: anytype,
    txn: anytype,
    vector_id: u64,
    distance: f32,
    error_bound: f32,
    req: search_types.SearchRequest,
    filter_state: *const search_types.RequestFilterState,
    approximate: bool,
) !bool {
    return memberMatchesRequestWithCachePolicy(self, txn, vector_id, distance, error_bound, req, filter_state, approximate, true);
}

fn memberMatchesRequestWithCachePolicy(
    self: anytype,
    txn: anytype,
    vector_id: u64,
    distance: f32,
    error_bound: f32,
    req: search_types.SearchRequest,
    filter_state: *const search_types.RequestFilterState,
    approximate: bool,
    comptime use_cache: bool,
) !bool {
    try self.bindTxnLike(txn);
    if (filter_state.rejects(vector_id)) return false;
    if (req.distance_over) |threshold| {
        if (approximate) {
            if (distance + error_bound < threshold) return false;
        } else if (distance <= threshold) return false;
    }
    if (req.distance_under) |threshold| {
        if (approximate) {
            if (distance - error_bound > threshold) return false;
        } else if (distance >= threshold) return false;
    }
    if (req.filter_prefix.len > 0 or req.key_predicate != null) {
        if (use_cache) {
            if (borrowCachedMetadataHandle(self, txn, vector_id)) |cached_handle| {
                var handle = cached_handle;
                defer handle.deinit();
                if (!std.mem.startsWith(u8, handle.view(), req.filter_prefix)) return false;
                if (req.key_predicate) |predicate| return try predicate.allows(predicate.ptr, handle.view());
                return true;
            }
        }
        const metadata = (try loadMetadataRawWithCachePolicy(self, txn, vector_id, use_cache, isNotFoundGeneric)) orelse return false;
        if (!std.mem.startsWith(u8, metadata, req.filter_prefix)) return false;
        if (req.key_predicate) |predicate| return try predicate.allows(predicate.ptr, metadata);
    }
    return true;
}

pub fn minLeafOccupancy(self: anytype) usize {
    if (self.config.leaf_size <= 2) return 1;
    return self.config.leaf_size / 2;
}

fn normalizeCentroidForMetric(self: anytype, centroid: []f32) void {
    if (self.config.metric == .cosine and centroid.len > 0) {
        _ = vec.normalize(centroid);
    }
}

const coveringRadiusForMatrix = posting.coveringRadiusForMatrix;
const conservativeCosineRadius = posting.conservativeCosineRadius;

fn updateWeightedCentroidAndMeasureCosineShift(
    self: anytype,
    centroid: []f32,
    old_weight: f32,
    new_weight: f32,
    added_sum: []const f32,
) f32 {
    var old_norm_squared: f32 = 0;
    var new_norm_squared: f32 = 0;
    var old_new_dot: f32 = 0;
    for (centroid, added_sum) |*center, added| {
        const old_center = center.*;
        const new_center = (old_center * old_weight + added) / new_weight;
        old_norm_squared += old_center * old_center;
        new_norm_squared += new_center * new_center;
        old_new_dot += old_center * new_center;
        center.* = new_center;
    }
    normalizeCentroidForMetric(self, centroid);
    if (self.config.metric != .cosine) return 0;
    if (!(new_norm_squared > 0) or !std.math.isFinite(new_norm_squared)) return std.math.nan(f32);
    const shift_squared = @max(
        @as(f32, 0),
        old_norm_squared + 1.0 - 2.0 * old_new_dot / @sqrt(new_norm_squared),
    );
    return conservativeCosineRadius(@sqrt(shift_squared));
}

fn expandCosineRadiusAfterBatchAppend(
    node: *types.Node,
    appended: []const f32,
    added_count: usize,
    centroid_shift: f32,
) void {
    if (added_count == 0) return;
    if (node.members.len == added_count) {
        node.covering_radius = coveringRadiusForMatrix(.cosine, node.centroid, appended, added_count);
        return;
    }
    if (!std.math.isFinite(node.covering_radius) or
        node.covering_radius < 0 or
        !std.math.isFinite(centroid_shift) or
        centroid_shift < 0 or
        appended.len < added_count * node.centroid.len)
    {
        node.covering_radius = std.math.nan(f32);
        return;
    }

    var radius = node.covering_radius + centroid_shift;
    for (0..added_count) |row| {
        const candidate = appended[row * node.centroid.len ..][0..node.centroid.len];
        var squared: f32 = 0;
        for (node.centroid, candidate) |center, value| {
            const delta = value - center;
            squared += delta * delta;
        }
        radius = @max(radius, @sqrt(squared));
    }
    node.covering_radius = conservativeCosineRadius(radius);
}

test "cosine append preserves a conservative moving-centroid radius" {
    const TestIndex = struct {
        config: struct { metric: vec.DistanceMetric },
    };
    const index: TestIndex = .{ .config = .{ .metric = .cosine } };
    const old_members = [_]f32{
        1.0, 0.0,
        0.0, 1.0,
    };
    const appended = [_]f32{ -1.0, 0.0 };
    var centroid = [_]f32{ 1.0, 1.0 };
    _ = vec.normalize(&centroid);
    var member_ids = [_]u64{ 1, 2, 3 };
    var node: types.Node = .{
        .id = 1,
        .is_leaf = true,
        .level = 0,
        .parent = 0,
        .centroid = &centroid,
        .covering_radius = coveringRadiusForMatrix(.cosine, &centroid, &old_members, 2),
        .children = &.{},
        .members = &member_ids,
    };

    const shift = updateWeightedCentroidAndMeasureCosineShift(
        index,
        &centroid,
        2.0,
        3.0,
        &appended,
    );
    expandCosineRadiusAfterBatchAppend(&node, &appended, 1, shift);

    for (0..2) |row| {
        const member = old_members[row * 2 ..][0..2];
        try std.testing.expect(@sqrt(vec.l2SquaredDistanceToQuery(&centroid, member)) <= node.covering_radius);
    }
    try std.testing.expect(@sqrt(vec.l2SquaredDistanceToQuery(&centroid, &appended)) <= node.covering_radius);
}

fn expandL2RadiusAfterAppend(node: *types.Node, appended: []const f32) void {
    if (node.members.len <= 1) {
        node.covering_radius = 0;
        return;
    }
    if (!std.math.isFinite(node.covering_radius) or node.covering_radius < 0 or appended.len != node.centroid.len) {
        node.covering_radius = std.math.nan(f32);
        return;
    }
    const old_count: f32 = @floatFromInt(node.members.len - 1);
    var shift_squared: f32 = 0;
    var appended_squared: f32 = 0;
    for (node.centroid, appended) |new_center, value| {
        const appended_delta = value - new_center;
        appended_squared += appended_delta * appended_delta;
        const shift = appended_delta / old_count;
        shift_squared += shift * shift;
    }
    node.covering_radius = @max(node.covering_radius + @sqrt(shift_squared), @sqrt(appended_squared));
}

fn expandStableOriginRadius(metric: vec.DistanceMetric, node: *types.Node, appended: []const f32, added_count: usize) void {
    // The routing anchor did not move. Never reconstruct a fictitious old
    // mean and accumulate its shift into the sphere. Unknown old/new bounds
    // remain unknown; @max must not silently hide a NaN and enable pruning.
    const added_radius = coveringRadiusForMatrix(metric, node.centroid, appended, added_count);
    node.covering_radius = if (std.math.isFinite(node.covering_radius) and node.covering_radius >= 0 and
        std.math.isFinite(added_radius) and added_radius >= 0)
        @max(node.covering_radius, added_radius)
    else
        std.math.nan(f32);
}

fn expandL2RadiusAfterBatchAppend(node: *types.Node, appended: []const f32, added_count: usize) void {
    if (added_count == 0) return;
    if (node.members.len == added_count) {
        node.covering_radius = coveringRadiusForMatrix(.l2_squared, node.centroid, appended, added_count);
        return;
    }
    if (!std.math.isFinite(node.covering_radius) or node.covering_radius < 0 or appended.len < added_count * node.centroid.len) {
        node.covering_radius = std.math.nan(f32);
        return;
    }
    const old_count = node.members.len - added_count;
    const old_count_f: f32 = @floatFromInt(old_count);
    const total_count_f: f32 = @floatFromInt(node.members.len);
    var shift_squared: f32 = 0;
    for (node.centroid, 0..) |new_center, dim| {
        var appended_sum: f32 = 0;
        for (0..added_count) |row| appended_sum += appended[row * node.centroid.len + dim];
        const old_center = (new_center * total_count_f - appended_sum) / old_count_f;
        const shift = old_center - new_center;
        shift_squared += shift * shift;
    }
    var radius = node.covering_radius + @sqrt(shift_squared);
    for (0..added_count) |row| {
        const candidate = appended[row * node.centroid.len ..][0..node.centroid.len];
        var squared: f32 = 0;
        for (node.centroid, candidate) |center, value| {
            const delta = value - center;
            squared += delta * delta;
        }
        radius = @max(radius, @sqrt(squared));
    }
    node.covering_radius = radius;
}

fn subtreeLowerBound(
    metric: vec.DistanceMetric,
    query_measure: f32,
    candidate: types.PriorityItem,
    centroid: []const f32,
    covering_radius: f32,
) ?f32 {
    if (!std.math.isFinite(covering_radius) or covering_radius < 0) return null;
    const centroid_metric_lower = @max(@as(f32, 0), candidate.distance - candidate.error_bound);
    if (!std.math.isFinite(centroid_metric_lower)) return null;
    const centroid_chord_lower = switch (metric) {
        .l2_squared => @sqrt(centroid_metric_lower),
        .cosine => blk: {
            // The cosine transform and centroid maintenance normalize both
            // query and centroid. On the unit sphere cosine distance equals
            // half squared Euclidean chord distance, so the ordinary metric
            // ball triangle inequality gives a sound member lower bound.
            // Degenerate/non-unit centroids retain the width fallback.
            if (!(query_measure > 0) or centroid.len == 0) return null;
            const centroid_norm = vec.norm(centroid);
            if (!std.math.isFinite(centroid_norm) or @abs(centroid_norm - 1.0) > 0.001) return null;
            break :blk @sqrt(2.0 * @min(centroid_metric_lower, 2.0));
        },
        .inner_product => return null,
    };
    const member_chord_lower = @max(@as(f32, 0), centroid_chord_lower - covering_radius);
    return switch (metric) {
        .l2_squared => member_chord_lower * member_chord_lower,
        .cosine => 0.5 * member_chord_lower * member_chord_lower,
        .inner_product => unreachable,
    };
}

test "cosine subtree chord bound is admissible" {
    const query = [_]f32{ 1.0, 0.0, 0.0 };
    const centroid = [_]f32{ 0.8, 0.6, 0.0 };
    const members = [_]f32{
        0.6,  0.8,  0.0,
        0.96, 0.28, 0.0,
        0.8,  0.48, 0.36,
    };
    const radius = coveringRadiusForMatrix(.cosine, &centroid, &members, 3);
    const centroid_distance = vec.distanceToQuery(&query, 1.0, &centroid, .cosine);
    const candidate: types.PriorityItem = .{
        .id = 1,
        .distance = centroid_distance,
        .error_bound = 0.001,
    };
    const lower = subtreeLowerBound(.cosine, 1.0, candidate, &centroid, radius) orelse
        return error.TestUnexpectedResult;
    for (0..3) |row| {
        const member = members[row * 3 ..][0..3];
        const exact = vec.distanceToQuery(&query, 1.0, member, .cosine);
        try std.testing.expect(lower <= exact + 0.000001);
    }
}

test "cosine subtree chord bound rejects degenerate centroid" {
    const candidate: types.PriorityItem = .{ .id = 1, .distance = 1.0 };
    try std.testing.expect(subtreeLowerBound(
        .cosine,
        1.0,
        candidate,
        &[_]f32{ 0.0, 0.0 },
        1.0,
    ) == null);
}

fn retainedResultUpperBound(results: *const search_results.ApproxSearchResults) f32 {
    var upper: f32 = -std.math.inf(f32);
    for (results.items.items) |item| upper = @max(upper, item.distance + item.error_bound);
    return upper;
}

fn candidateFrontierHasOnlyResolvedBounds(candidates: anytype) bool {
    for (candidates.items) |candidate| {
        if (!candidate.bound_resolved or !std.math.isFinite(candidate.lower_bound)) return false;
    }
    return true;
}

fn expandedCoveringRadius(metric: vec.DistanceMetric, centroid: []const f32, child_centroid: []const f32, child_radius: f32) f32 {
    if (metric == .inner_product or !std.math.isFinite(child_radius) or child_radius < 0) return std.math.nan(f32);
    const distance = vec.distanceToQuery(centroid, queryMeasureForMetric(metric, centroid), child_centroid, metric);
    const chord = switch (metric) {
        .l2_squared => @sqrt(@max(distance, 0)),
        .cosine => @sqrt(2.0 * @min(@max(distance, 0), 2.0)),
        .inner_product => unreachable,
    };
    return chord + child_radius;
}

fn computeInternalCoveringRadius(self: anytype, txn: anytype, node: *const types.Node) !f32 {
    if (self.config.metric == .inner_product) return std.math.nan(f32);
    var radius: f32 = 0;
    for (node.children) |child_id| {
        var child = try loadNode(self, txn, child_id);
        defer child.deinit(self.alloc);
        const bound = expandedCoveringRadius(self.config.metric, node.centroid, child.centroid, child.covering_radius);
        if (!std.math.isFinite(bound)) return std.math.nan(f32);
        radius = @max(radius, bound);
    }
    return radius;
}

pub fn recomputeLeafCentroid(self: anytype, txn: anytype, leaf: *types.Node) !void {
    try posting.PostingStore.recomputeCentroid(self, txn, leaf);
}

fn applyLeafCentroidDelta(self: anytype, leaf: *types.Node, delta: []const f32) !void {
    if (leaf.posting_state.mutation_version -| leaf.posting_state.centroid_version > 1) return error.StalePostingCentroid;
    if (leaf.members.len == 0) {
        @memset(leaf.centroid, 0);
        return;
    }
    if (leaf.centroid.len != self.config.dims or delta.len != self.config.dims) {
        return error.InvalidArgument;
    }
    const n: f32 = @floatFromInt(leaf.members.len);
    for (leaf.centroid, 0..) |*c, i| c.* += delta[i] / n;
    normalizeCentroidForMetric(self, leaf.centroid);
    // An in-place replacement removes one old point and adds another. The
    // centroid delta alone cannot tighten the old sphere safely without both
    // endpoints, so maintenance recomputes it and search uses width meanwhile.
    leaf.covering_radius = std.math.nan(f32);
    posting.PostingStore.noteCentroidRefreshed(leaf);
}

const DeferredLeafCentroidDelta = struct {
    leaf_id: u64,
    delta_sum: []f32,
};

fn appendLeafCentroidDelta(
    self: anytype,
    deltas: *std.ArrayListUnmanaged(DeferredLeafCentroidDelta),
    leaf_id: u64,
    old_transformed: []const f32,
    new_transformed: []const f32,
) !void {
    for (deltas.items) |*entry| {
        if (entry.leaf_id != leaf_id) continue;
        for (entry.delta_sum, 0..) |*delta, i| delta.* += new_transformed[i] - old_transformed[i];
        return;
    }
    const delta_sum = try self.alloc.alloc(f32, self.config.dims);
    errdefer self.alloc.free(delta_sum);
    for (delta_sum, 0..) |*delta, i| delta.* = new_transformed[i] - old_transformed[i];
    try deltas.append(self.alloc, .{
        .leaf_id = leaf_id,
        .delta_sum = delta_sum,
    });
}

pub fn recomputeInternalCentroid(self: anytype, txn: anytype, node: *types.Node) !void {
    if (node.children.len == 0) {
        @memset(node.centroid, 0);
        return;
    }
    if (node.centroid.len != self.config.dims) {
        if (node.centroid.len > 0) self.alloc.free(node.centroid);
        node.centroid = try self.alloc.alloc(f32, self.config.dims);
    }
    @memset(node.centroid, 0);
    for (node.children) |child_id| {
        var child = try loadNode(self, txn, child_id);
        defer child.deinit(self.alloc);
        vec.add(node.centroid, child.centroid);
    }
    vec.scale(1.0 / @as(f32, @floatFromInt(node.children.len)), node.centroid);
    normalizeCentroidForMetric(self, node.centroid);
    node.covering_radius = try computeInternalCoveringRadius(self, txn, node);
}

fn updateInternalCentroidForLeafSplit(
    self: anytype,
    parent: *types.Node,
    previous_child_centroid: []const f32,
    left_child_centroid: []const f32,
    right_child_centroid: []const f32,
    previous_child_count: usize,
) !void {
    if (previous_child_count == 0) return error.Corrupted;
    if (parent.centroid.len != self.config.dims) {
        if (parent.centroid.len > 0) self.alloc.free(parent.centroid);
        parent.centroid = try self.alloc.alloc(f32, self.config.dims);
    }

    const old_weight: f32 = @floatFromInt(previous_child_count);
    const new_weight: f32 = @floatFromInt(previous_child_count + 1);

    for (parent.centroid, previous_child_centroid, left_child_centroid, right_child_centroid) |*dst, previous_child, left_child, right_child| {
        dst.* = ((dst.* * old_weight) - previous_child + left_child + right_child) / new_weight;
    }
    normalizeCentroidForMetric(self, parent.centroid);
}

pub fn collapseSingleChildParents(self: anytype, txn: anytype, start_node_id: u64) !void {
    try collapseSingleChildParentsOptions(self, txn, start_node_id, .{});
}

fn collapseSingleChildParentsOptions(
    self: anytype,
    txn: anytype,
    start_node_id: u64,
    options: hbc_runtime.BatchInsertOptions,
) !void {
    var node_id = start_node_id;
    while (node_id != 0) {
        var node = try loadNode(self, txn, node_id);
        defer node.deinit(self.alloc);
        if (node.is_leaf or node.children.len != 1) return;

        const child_id = node.children[0];
        var child = try loadNode(self, txn, child_id);
        defer child.deinit(self.alloc);
        const parent_id = node.parent;
        child.parent = parent_id;
        try self.saveNodeWithOptions(txn, &child, options);

        if (parent_id == 0) {
            self.metadata.root_node = child_id;
            try deleteNode(self, txn, node_id);
            return;
        }

        var parent = try loadNode(self, txn, parent_id);
        defer parent.deinit(self.alloc);
        try parent.ensureUnbacked(self.alloc);
        for (parent.children) |*cid| {
            if (cid.* == node_id) {
                cid.* = child_id;
                break;
            }
        }
        try recomputeInternalCentroid(self, txn, &parent);
        try self.saveNodeWithOptions(txn, &parent, options);
        try deleteNode(self, txn, node_id);
        node_id = parent_id;
    }
}

pub fn delete(self: anytype, vector_id: u64) !void {
    const publishing = try beginPublishSearchStateIfSupported(self);
    errdefer abortPublishSearchStateIfSupported(self, publishing);
    var txn = try self.beginRuntimeWriteTxn();
    errdefer txn.abort();
    errdefer abortVectorCacheMutationsIfSupported(self);
    try deleteTxn(self, &txn, vector_id);
    try runAutoPostingMaintenanceTxn(self, &txn);
    try self.flushMetadata(&txn);
    try markPublishSearchStateCommittingIfSupported(self, publishing);
    try txn.commit();
    try finishPublishSearchStateIfSupported(self, publishing);
}

// ---------------------------------------------------------------------------
// lite-single-commit-write-path.md §3.3a: a stage-only mode for one
// insert/delete, so a caller (antfly-embedded's HBC adapter) can fold this
// index's own namespace mutations into an externally-owned native
// transaction instead of this library committing them itself. Computes the
// SAME namespace mutations `insertWithMetadata`/`delete` would (this
// index's in-memory routing tree -- `self.metadata.{root_node,
// active_count, node_count}` -- and its write-path caches ARE mutated
// already, exactly as the committing path leaves them), but defers
// publishing them to this index's own readers: `published_snapshot_mu` (via
// `beginPublishSearchStateIfSupported`) is held exclusive from `stage`
// through the caller's own `installStagedWrite` or `abortStagedWrite` --
// never released inside this file. Searches concurrent with the staged
// window block on that lock exactly as they would across an ordinary
// synchronous insert/delete; a second staged or ordinary write against the
// same index serializes behind it the same way.
//
// Returns `error.StagedPublicationUnsupported` for every case this mode
// cannot cover: the concrete `Index` type has no published-snapshot
// mechanism at all (nothing to hold across the external commit), or its
// backend cannot harvest pending mutations without committing (every
// backend but Lite's `.native_catalog` -- see
// `store.NamespaceWriteTxn.pendingMutations`). `published_snapshot_mu` is
// already released again (and any in-memory mutation already undone) by
// the time this returns that error, via the SAME errdefers the committing
// `insertWithMetadata`/`delete` rely on; the caller simply falls back to
// those.
pub const StagedWrite = struct {
    publishing: bool,
    /// Owned (allocated via this index's own `self.alloc`): both the
    /// struct array and the byte slices inside, deep-copied out of the
    /// now-aborted transaction's own storage by `dupeOwnedPendingMutationsAlloc`.
    mutations: []const store.PendingMutation,
};

fn freeStagedMutations(alloc: Allocator, mutations: []const store.PendingMutation) void {
    for (mutations) |m| {
        if (m.namespace) |n| alloc.free(n);
        alloc.free(m.key);
        if (!m.is_delete) alloc.free(m.value);
    }
    alloc.free(mutations);
}

fn dupeOwnedPendingMutationsAlloc(alloc: Allocator, items: []const store.PendingMutation) ![]store.PendingMutation {
    // Deep copy: `items` borrows byte slices from the harvested
    // transaction's own storage, invalid once that transaction is aborted.
    const out = try alloc.alloc(store.PendingMutation, items.len);
    var filled: usize = 0;
    // The array is freed whole; only the first `filled` items own copies.
    errdefer {
        for (out[0..filled]) |m| {
            if (m.namespace) |n| alloc.free(n);
            alloc.free(m.key);
            if (!m.is_delete) alloc.free(m.value);
        }
        alloc.free(out);
    }
    for (items, 0..) |m, i| {
        // Each field's copy is freed if a later one for this same item
        // fails; `filled` covers only fully copied items.
        const namespace = if (m.namespace) |n| try alloc.dupe(u8, n) else null;
        errdefer if (namespace) |n| alloc.free(n);
        const key = try alloc.dupe(u8, m.key);
        errdefer alloc.free(key);
        const value = if (m.is_delete) "" else try alloc.dupe(u8, m.value);
        out[i] = .{ .namespace = namespace, .key = key, .value = value, .is_delete = m.is_delete };
        filled = i + 1;
    }
    return out;
}

/// Runs only after `staged.mutations` are already durable in an
/// externally-owned commit. Publishes this index's in-memory metadata
/// (already mutated since `insertWithMetadataStaged`/`deleteStaged`) to
/// its own readers and releases `published_snapshot_mu`.
pub fn installStagedWrite(self: anytype, staged: *StagedWrite) !void {
    defer {
        freeStagedMutations(self.alloc, staged.mutations);
        staged.* = undefined;
    }
    try finishPublishSearchStateIfSupported(self, staged.publishing);
}

/// `staged.mutations` were never committed durably (the caller's own
/// external commit never ran, or failed). Restores this index's in-memory
/// metadata to exactly what it was before `insertWithMetadataStaged`/
/// `deleteStaged` and releases `published_snapshot_mu`.
pub fn abortStagedWrite(self: anytype, staged: *StagedWrite) void {
    abortPublishSearchStateIfSupported(self, staged.publishing);
    freeStagedMutations(self.alloc, staged.mutations);
    staged.* = undefined;
}

/// Stage-only counterpart of `delete`; see the section doc comment above.
pub fn deleteStaged(self: anytype, vector_id: u64) !StagedWrite {
    const publishing = try beginPublishSearchStateIfSupported(self);
    if (!publishing) return error.StagedPublicationUnsupported;
    errdefer abortPublishSearchStateIfSupported(self, publishing);
    var txn = try self.beginRuntimeWriteTxn();
    errdefer txn.abort();
    errdefer abortVectorCacheMutationsIfSupported(self);
    try deleteTxn(self, &txn, vector_id);
    try runAutoPostingMaintenanceTxn(self, &txn);
    try self.flushMetadata(&txn);
    const harvested = (try txn.pendingMutations()) orelse return error.StagedPublicationUnsupported;
    defer self.alloc.free(harvested);
    const owned = try dupeOwnedPendingMutationsAlloc(self.alloc, harvested);
    // Owned here until the returned `StagedWrite` takes it.
    errdefer freeStagedMutations(self.alloc, owned);
    try markPublishSearchStateCommittingIfSupported(self, publishing);
    txn.abort();
    return .{ .publishing = publishing, .mutations = owned };
}

pub fn batchDelete(self: anytype, vector_ids: []const u64) !void {
    if (vector_ids.len == 0) return;
    if (vector_ids.len == 1) return delete(self, vector_ids[0]);

    const publishing = try beginPublishSearchStateIfSupported(self);
    errdefer abortPublishSearchStateIfSupported(self, publishing);
    var batch = try self.beginRuntimeBatchTxn();
    errdefer batch.abort();
    errdefer abortVectorCacheMutationsIfSupported(self);
    try batchDeleteTxn(self, &batch, vector_ids);
    try runAutoPostingMaintenanceTxn(self, &batch);
    try self.flushMetadata(&batch);
    try markPublishSearchStateCommittingIfSupported(self, publishing);
    try batch.commit();
    try finishPublishSearchStateIfSupported(self, publishing);
}

const PreparedBatchDelete = struct {
    vector_id: u64,
    leaf_id: u64,
};

fn lessPreparedBatchDelete(_: void, lhs: PreparedBatchDelete, rhs: PreparedBatchDelete) bool {
    return if (lhs.leaf_id == rhs.leaf_id)
        lhs.vector_id < rhs.vector_id
    else
        lhs.leaf_id < rhs.leaf_id;
}

fn batchDeleteTxn(self: anytype, txn: anytype, vector_ids: []const u64) !void {
    try batchDeleteTxnOptions(self, txn, vector_ids, .{});
}

/// Prepare against the OLD membership and payload version, before deleting
/// keys or changing row positions. Publication remains in the same transaction
/// as membership, routing and vector-to-leaf mappings. No source artifact reads.
fn prepareDeletedLeafRows(self: anytype, txn: anytype, leaf: *const types.Node, deletes: []const u64, options: hbc_runtime.BatchInsertOptions) !?hbc_runtime.QuantizedSet {
    if (!options.preserve_delete_rows or !self.config.use_quantization or
        options.defer_quantized_rebuild or options.suppress_quantized_payload_persist or
        leaf.posting_state.payload_dirty or leaf.members.len == 0 or
        leaf.posting_state.payload_version != leaf.posting_state.mutation_version) return null;
    if (self.config.stable_posting_origin_max_mutations == 0 or
        leaf.posting_state.mutation_version -| leaf.posting_state.centroid_version >= self.config.stable_posting_origin_max_mutations) return null;
    var rows = std.ArrayListUnmanaged(usize).empty;
    defer rows.deinit(self.alloc);
    try rows.ensureTotalCapacity(self.alloc, leaf.members.len);
    for (leaf.members, 0..) |id, row| {
        if (std.mem.indexOfScalar(u64, deletes, id) == null) rows.appendAssumeCapacity(row);
    }
    if (rows.items.len == 0 or rows.items.len == leaf.members.len) return null;
    // Selection never modifies the source planes. Borrow the transaction/cache
    // lease instead of first cloning the entire old payload and then copying
    // its survivors into a second allocation. Release before any mutation.
    var old = (try loadQuantizedReadHandle(self, txn, leaf.id, usesNonQuantizedPayload(leaf), leaf.members.len, isNotFoundGeneric)) orelse return null;
    defer old.deinit(self.alloc);
    return try old.ptr().selectRows(self.alloc, rows.items);
}

fn saveDeletedLeafRows(self: anytype, txn: anytype, leaf: *types.Node, rows: *const hbc_runtime.QuantizedSet) !void {
    if (rows.getCount() != leaf.members.len) return error.InvalidPostingRows;
    try savePackedNodeValue(self, txn, leaf);
    try self.putQuantizedCached(txn, leaf.id, rows);
    try self.cacheQuantized(leaf.id, rows);
    // Only the scoring payload is current. The centroid is a valid routing
    // anchor, not the mean of the remaining membership; retain that debt.
    posting.PostingStore.notePayloadRefreshed(leaf);
    try posting.PostingStore.saveState(self, txn, leaf.id, leaf.posting_state);
    try self.cacheNode(leaf);
    try saveNodeSplitRange(self, txn, leaf, isNotFoundGeneric);
    self.write_profile.delete_preserved_vector_rows += @intCast(leaf.members.len);
}

pub fn prepareNativeDeletedRows(self: anytype, txn: anytype, leaf: *const types.Node, deletes: []const u64, options: hbc_runtime.BatchInsertOptions) !bool {
    if (comptime @hasDecl(childType(@TypeOf(self)), "prepareNativeDeletedRows"))
        return self.prepareNativeDeletedRows(txn, leaf, deletes, options);
    return false;
}

fn finishNativeDeletedRows(self: anytype, txn: anytype, leaf: *types.Node) !void {
    try savePackedNodeValue(self, txn, leaf);
    posting.PostingStore.notePayloadRefreshed(leaf);
    try posting.PostingStore.saveState(self, txn, leaf.id, leaf.posting_state);
    try self.cacheNode(leaf);
    try saveNodeSplitRange(self, txn, leaf, isNotFoundGeneric);
}

/// Eager deletion used to load every surviving vector twice: once for the
/// centroid/radius and again for the scoring payload. Keep one leaf-scoped
/// matrix, preserving the exact arithmetic, member order and dirty versions.
/// Lazy/deferred policies deliberately retain their existing lifecycle.
fn tryRefreshDeletedLeaf(self: anytype, txn: anytype, leaf: *types.Node, options: hbc_runtime.BatchInsertOptions) !bool {
    if (!options.reuse_delete_vectors or !self.config.use_quantization or
        self.config.lazy_posting_maintenance or options.defer_quantized_rebuild or
        options.suppress_quantized_payload_persist or leaf.members.len == 0) return false;

    const matrix_len = try std.math.mul(usize, leaf.members.len, self.config.dims);
    const matrix_bytes = try std.math.mul(usize, matrix_len, @sizeOf(f32));
    const matrix = try self.alloc.alloc(f32, matrix_len);
    addApplyWorkspaceBytes(self, @intCast(matrix_bytes));
    defer {
        releaseApplyWorkspaceBytes(self, @intCast(matrix_bytes));
        self.alloc.free(matrix);
    }
    // Do not use pending insert vectors: this is the surviving membership of
    // the delete phase, before the insertion phase of a mixed batch.
    try posting.PostingStore.loadTransformedVectorsForQuantizedRefresh(self, txn, leaf, matrix, .{});
    try posting.PostingStore.recomputeCentroidFromTransformedVectors(self, leaf, matrix);

    const start = nowNsU64Fixed();
    defer {
        self.write_profile.save_node_ns += elapsedSinceU64Fixed(start);
        self.write_profile.save_node_calls += 1;
    }
    try savePackedNodeValue(self, txn, leaf);
    const quant_start = nowNsU64Fixed();
    try posting.PostingStore.refreshQuantizedPayload(self, txn, leaf, matrix, nowNsU64Fixed, elapsedSinceU64Fixed);
    if (usesNonQuantizedPayload(leaf)) noteSplitWorkspaceLeafPayloadCoverage(self, leaf.members);
    self.write_profile.refresh_quantized_ns += elapsedSinceU64Fixed(quant_start);
    posting.PostingStore.notePayloadRefreshed(leaf);
    try posting.PostingStore.saveState(self, txn, leaf.id, leaf.posting_state);
    try self.cacheNode(leaf);
    const range_start = nowNsU64Fixed();
    try saveNodeSplitRange(self, txn, leaf, isNotFoundGeneric);
    self.write_profile.save_split_range_ns += elapsedSinceU64Fixed(range_start);
    self.write_profile.delete_reused_vector_rows += @intCast(leaf.members.len);
    return true;
}

fn batchDeleteTxnOptions(self: anytype, txn: anytype, vector_ids: []const u64, options: hbc_runtime.BatchInsertOptions) !void {
    try self.bindTxnLike(txn);
    if (vector_ids.len == 0) return;
    if (vector_ids.len == 1) return deleteTxnOptions(self, txn, vector_ids[0], options) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };

    var prepared = std.ArrayListUnmanaged(PreparedBatchDelete).empty;
    defer prepared.deinit(self.alloc);
    try prepared.ensureTotalCapacity(self.alloc, @intCast(vector_ids.len));

    for (vector_ids) |vector_id| {
        const leaf_id = self.getVecLeaf(txn, vector_id) catch |err| blk: {
            if (!isNotFoundGeneric(err)) return err;
            break :blk (try findLeafContainingMember(self, txn, self.metadata.root_node, vector_id)) orelse continue;
        };
        prepared.appendAssumeCapacity(.{ .vector_id = vector_id, .leaf_id = leaf_id });
    }
    if (prepared.items.len == 0) return;

    std.mem.sort(PreparedBatchDelete, prepared.items, {}, lessPreparedBatchDelete);

    var group_start: usize = 0;
    while (group_start < prepared.items.len) {
        var group_end = group_start + 1;
        while (group_end < prepared.items.len and prepared.items[group_end].leaf_id == prepared.items[group_start].leaf_id) : (group_end += 1) {}
        const group = prepared.items[group_start..group_end];
        const leaf_id = group[0].leaf_id;

        var leaf = loadNode(self, txn, leaf_id) catch |err| {
            if (!isNotFoundGeneric(err)) return err;
            // Stale vec→leaf mappings into a deleted node: the vectors are
            // unreachable by search, so drop their keys instead of failing
            // the whole batch, and flag a repair sweep.
            noteTreeLinkInconsistencyIfSupported(self);
            for (group) |entry| deleteVectorKeys(self, txn, entry.vector_id);
            self.metadata.active_count -|= @intCast(group.len);
            group_start = group_end;
            continue;
        };
        defer leaf.deinit(self.alloc);
        try leaf.ensureUnbacked(self.alloc);

        const remove_ids = try self.alloc.alloc(u64, group.len);
        defer self.alloc.free(remove_ids);
        for (group, 0..) |entry, i| remove_ids[i] = entry.vector_id;
        const native_rows = try prepareNativeDeletedRows(self, txn, &leaf, remove_ids, options);
        var preserved_rows = if (native_rows) null else try prepareDeletedLeafRows(self, txn, &leaf, remove_ids, options);
        defer if (preserved_rows) |*rows| rows.deinit(self.alloc);
        const removed_count = try posting.PostingStore.removeMembers(self.alloc, &leaf, remove_ids);
        if (removed_count == 0) {
            group_start = group_end;
            continue;
        }

        const leaf_refreshed = if (native_rows) blk: {
            try finishNativeDeletedRows(self, txn, &leaf);
            break :blk true;
        } else if (preserved_rows) |*rows| blk: {
            try saveDeletedLeafRows(self, txn, &leaf, rows);
            break :blk true;
        } else try tryRefreshDeletedLeaf(self, txn, &leaf, options);
        if (leaf_refreshed) {
            // Centroid, bounds, payload and state were saved together above.
        } else if (leaf.members.len > 0 and shouldDeferPostingCentroidRefresh(self, &leaf)) {
            self.write_profile.posting_lazy_centroid_deferrals += 1;
        } else if (leaf.members.len > 0) {
            try posting.PostingStore.recomputeCentroid(self, txn, &leaf);
        } else {
            @memset(leaf.centroid, 0);
        }

        if (leaf.members.len == 0 and leaf.parent != 0) {
            unlink: {
                var parent = loadNode(self, txn, leaf.parent) catch |err| {
                    if (!isNotFoundGeneric(err)) return err;
                    // Dangling parent pointer: delete the empty leaf and let
                    // the repair sweep clear whatever still references it.
                    noteTreeLinkInconsistencyIfSupported(self);
                    try deleteNode(self, txn, leaf_id);
                    break :unlink;
                };
                defer parent.deinit(self.alloc);
                try parent.ensureUnbacked(self.alloc);
                if (try removeChildLink(self, &parent, leaf_id)) {
                    try recomputeInternalCentroid(self, txn, &parent);
                    try self.saveNodeWithOptions(txn, &parent, options);
                    try deleteNode(self, txn, leaf_id);
                    try collapseSingleChildParentsOptions(self, txn, leaf.parent, options);
                } else {
                    try deleteNode(self, txn, leaf_id);
                }
            }
        } else if (!leaf_refreshed) {
            try self.saveNodeWithOptions(txn, &leaf, options);
        }

        for (group) |entry| deleteVectorKeys(self, txn, entry.vector_id);
        self.metadata.active_count -|= @intCast(removed_count);
        group_start = group_end;
    }
}

/// Removes leaf_id from parent.children, replacing the slice. Returns false
/// — leaving the parent untouched — when the recorded parent does not
/// actually reference the leaf. That happens when a stale parent link
/// survives tree maintenance; rebuilding children with len-1 in that state
/// used to overrun the new array and panic the whole process. When this
/// fires, some OTHER node may still list leaf_id as a child, so the index
/// is flagged for a repairTreeLinks sweep that clears the dangling
/// reference instead of leaving it latent.
fn removeChildLink(self: anytype, parent: anytype, leaf_id: u64) !bool {
    var match_count: usize = 0;
    for (parent.children) |cid| {
        if (cid == leaf_id) match_count += 1;
    }
    if (match_count == 0) {
        std.log.warn("hbc: leaf {d} not referenced by its recorded parent; skipping unlink", .{leaf_id});
        noteTreeLinkInconsistencyIfSupported(self);
        return false;
    }
    if (match_count > 1) {
        // Duplicate links to the same child are corruption. The leaf is
        // being unlinked for deletion, so drop every occurrence — sizing
        // the new array by the exact match count, or the skip loop below
        // would underfill it and persist an uninitialized child id — and
        // flag a repair sweep for the rest of the tree.
        std.log.warn("hbc: leaf {d} referenced {d} times by its parent; removing all links", .{ leaf_id, match_count });
        noteTreeLinkInconsistencyIfSupported(self);
    }
    var new_children = try self.alloc.alloc(u64, parent.children.len - match_count);
    errdefer self.alloc.free(new_children);
    var wi_child: usize = 0;
    for (parent.children) |cid| {
        if (cid == leaf_id) continue;
        new_children[wi_child] = cid;
        wi_child += 1;
    }
    self.alloc.free(parent.children);
    parent.children = new_children;
    return true;
}

/// Signals the concrete index (when it supports it) that a tree-link
/// inconsistency was observed, so background maintenance schedules a
/// repairTreeLinks sweep.
fn noteTreeLinkInconsistencyIfSupported(self: anytype) void {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "noteTreeLinkInconsistency")) {
        self.noteTreeLinkInconsistency();
    }
}

pub const TreeLinkReport = struct {
    nodes_visited: u64 = 0,
    /// Child ids referenced by an internal node whose node record is gone,
    /// plus duplicate references to an already-visited node.
    dangling_children: u64 = 0,
    /// Nodes whose recorded parent differs from the node that references them.
    parent_mismatches: u64 = 0,
    /// Internal nodes with zero children.
    empty_internal_nodes: u64 = 0,
    /// Leaf members whose vec→leaf mapping is missing or points elsewhere.
    vec_leaf_mismatches: u64 = 0,

    pub fn consistent(self: TreeLinkReport) bool {
        return self.dangling_children == 0 and
            self.parent_mismatches == 0 and
            self.empty_internal_nodes == 0 and
            self.vec_leaf_mismatches == 0;
    }
};

/// Walks the tree from the root and checks the structural invariants that
/// maintenance must preserve: every referenced child exists, every node's
/// recorded parent is the node that references it, internal nodes are
/// non-empty, and every leaf member's vec→leaf mapping points back at its
/// leaf. Read-only; usable with a read transaction. Intended for tests and
/// debugging — it visits every node and every member mapping.
pub fn verifyTreeLinks(self: anytype, txn: anytype) !TreeLinkReport {
    var report: TreeLinkReport = .{};
    const QueueItem = struct { id: u64, parent: u64 };
    var queue = std.ArrayListUnmanaged(QueueItem).empty;
    defer queue.deinit(self.alloc);
    var seen = std.AutoHashMapUnmanaged(u64, void).empty;
    defer seen.deinit(self.alloc);

    try queue.append(self.alloc, .{ .id = self.metadata.root_node, .parent = 0 });
    try seen.put(self.alloc, self.metadata.root_node, {});

    var qi: usize = 0;
    while (qi < queue.items.len) : (qi += 1) {
        const item = queue.items[qi];
        var node = loadNode(self, txn, item.id) catch |err| {
            if (!isNotFoundGeneric(err)) return err;
            report.dangling_children += 1;
            continue;
        };
        defer node.deinit(self.alloc);
        report.nodes_visited += 1;
        if (node.parent != item.parent) report.parent_mismatches += 1;
        if (node.is_leaf) {
            for (node.members) |member_id| {
                const mapped = self.getVecLeaf(txn, member_id) catch |err| {
                    if (!isNotFoundGeneric(err)) return err;
                    report.vec_leaf_mismatches += 1;
                    continue;
                };
                if (mapped != item.id) report.vec_leaf_mismatches += 1;
            }
            continue;
        }
        if (node.children.len == 0) report.empty_internal_nodes += 1;
        for (node.children) |child_id| {
            const gop = try seen.getOrPut(self.alloc, child_id);
            if (gop.found_existing) {
                // The same node is referenced from two places (duplicate
                // link or cycle); count it without re-walking.
                report.dangling_children += 1;
                continue;
            }
            try queue.append(self.alloc, .{ .id = child_id, .parent = item.id });
        }
    }
    return report;
}

pub const TreeLinkRepairReport = struct {
    nodes_visited: u64 = 0,
    dangling_children_removed: u64 = 0,
    duplicate_children_removed: u64 = 0,
    parent_pointers_fixed: u64 = 0,
    empty_nodes_removed: u64 = 0,
    vec_leaf_mappings_fixed: u64 = 0,
    /// False when the node budget ran out before the walk finished; call
    /// again to continue (repairs already made are persisted).
    completed: bool = true,

    pub fn repaired(self: TreeLinkRepairReport) u64 {
        return self.dangling_children_removed +
            self.duplicate_children_removed +
            self.parent_pointers_fixed +
            self.empty_nodes_removed +
            self.vec_leaf_mappings_fixed;
    }
};

/// Repairs the invariants verifyTreeLinks checks, treating the reachable
/// children lists as authoritative:
///   - a child id whose node record is gone is dropped from its parent;
///   - a child referenced both here and by its recorded parent keeps the
///     recorded link and loses the duplicate;
///   - a child whose recorded parent is stale (gone, or not referencing it)
///     is repointed at the node that actually references it;
///   - an internal node left with zero children is unlinked and deleted
///     (the root is converted back to an empty leaf instead);
///   - leaf members' vec→leaf mappings are repointed at the leaf that
///     actually holds them.
/// Bounded by `max_nodes` per call; repairs are persisted as the walk goes,
/// so a budget-exhausted sweep (`completed == false`) resumes safely on the
/// next call. Must run inside a write transaction; single-writer, like all
/// HBC maintenance.
pub fn repairTreeLinks(self: anytype, txn: anytype, max_nodes: usize) !TreeLinkRepairReport {
    try self.bindTxnLike(txn);
    var report: TreeLinkRepairReport = .{};
    var queue = std.ArrayListUnmanaged(u64).empty;
    defer queue.deinit(self.alloc);
    var seen = std.AutoHashMapUnmanaged(u64, void).empty;
    defer seen.deinit(self.alloc);

    try queue.append(self.alloc, self.metadata.root_node);
    try seen.put(self.alloc, self.metadata.root_node, {});

    var qi: usize = 0;
    while (qi < queue.items.len) : (qi += 1) {
        if (report.nodes_visited >= max_nodes) {
            report.completed = false;
            break;
        }
        const node_id = queue.items[qi];
        var node = loadNode(self, txn, node_id) catch |err| {
            // A node can disappear mid-sweep when pruning an empty parent
            // collapses part of the tree we already queued.
            if (!isNotFoundGeneric(err)) return err;
            continue;
        };
        defer node.deinit(self.alloc);
        report.nodes_visited += 1;

        if (node.is_leaf) {
            for (node.members) |member_id| {
                const mapped: ?u64 = self.getVecLeaf(txn, member_id) catch |err| blk: {
                    if (!isNotFoundGeneric(err)) return err;
                    break :blk null;
                };
                if (mapped == null or mapped.? != node_id) {
                    try self.putVecLeaf(txn, member_id, node_id);
                    report.vec_leaf_mappings_fixed += 1;
                }
            }
            continue;
        }

        try node.ensureUnbacked(self.alloc);
        var kept = std.ArrayListUnmanaged(u64).empty;
        defer kept.deinit(self.alloc);
        try kept.ensureTotalCapacity(self.alloc, node.children.len);
        var pruned = false;
        for (node.children) |child_id| {
            const child_parent: ?u64 = loadNodeParent(self, txn, child_id) catch |err| blk: {
                if (!isNotFoundGeneric(err)) return err;
                break :blk null;
            };
            if (child_parent == null) {
                report.dangling_children_removed += 1;
                pruned = true;
                continue;
            }
            if (child_parent.? != node_id) {
                if (try nodeReferencesChild(self, txn, child_parent.?, child_id)) {
                    // The recorded parent also references this child: keep
                    // that link, drop this duplicate.
                    report.duplicate_children_removed += 1;
                    pruned = true;
                    continue;
                }
                // Recorded parent is stale; this node actually holds the
                // child, so repoint the child here.
                var child = try loadNode(self, txn, child_id);
                defer child.deinit(self.alloc);
                try child.ensureUnbacked(self.alloc);
                child.parent = node_id;
                try self.saveNode(txn, &child);
                report.parent_pointers_fixed += 1;
            }
            const gop = try seen.getOrPut(self.alloc, child_id);
            if (gop.found_existing) {
                // Second reference to a node we already kept — either a
                // duplicate within this children list or another visited
                // parent legitimately holds it. Drop this occurrence.
                report.duplicate_children_removed += 1;
                pruned = true;
                continue;
            }
            kept.appendAssumeCapacity(child_id);
            try queue.append(self.alloc, child_id);
        }

        if (kept.items.len == 0) {
            if (node_id == self.metadata.root_node) {
                // Convert an emptied root back into an empty leaf, mirroring
                // a freshly created index.
                node.is_leaf = true;
                node.level = 0;
                self.alloc.free(node.children);
                node.children = &.{};
                @memset(node.centroid, 0);
                try self.saveNode(txn, &node);
            } else {
                const parent_id = node.parent;
                try deleteNode(self, txn, node_id);
                report.empty_nodes_removed += 1;
                var parent = loadNode(self, txn, parent_id) catch |err| {
                    if (!isNotFoundGeneric(err)) return err;
                    continue;
                };
                defer parent.deinit(self.alloc);
                try parent.ensureUnbacked(self.alloc);
                if (try removeChildLink(self, &parent, node_id)) {
                    try recomputeInternalCentroid(self, txn, &parent);
                    try self.saveNode(txn, &parent);
                    try collapseSingleChildParents(self, txn, parent_id);
                }
            }
            continue;
        }

        if (pruned) {
            const new_children = try self.alloc.dupe(u64, kept.items);
            self.alloc.free(node.children);
            node.children = new_children;
            try recomputeInternalCentroid(self, txn, &node);
            try self.saveNode(txn, &node);
        }
    }
    return report;
}

/// Standalone repairTreeLinks: opens its own write transaction, flushes
/// metadata (the sweep can change root/node bookkeeping via collapse), and
/// republishes search state — mirroring delete()/batchDelete().
pub fn repairLinks(self: anytype, max_nodes: usize) !TreeLinkRepairReport {
    const publishing = try beginPublishSearchStateIfSupported(self);
    errdefer abortPublishSearchStateIfSupported(self, publishing);
    var txn = try self.beginRuntimeWriteTxn();
    errdefer txn.abort();
    errdefer abortVectorCacheMutationsIfSupported(self);
    const report = try repairTreeLinks(self, &txn, max_nodes);
    try self.flushMetadata(&txn);
    try markPublishSearchStateCommittingIfSupported(self, publishing);
    try txn.commit();
    try finishPublishSearchStateIfSupported(self, publishing);
    return report;
}

fn nodeReferencesChild(self: anytype, txn: anytype, parent_id: u64, child_id: u64) !bool {
    if (parent_id == 0) return false;
    var parent = loadNode(self, txn, parent_id) catch |err| {
        if (!isNotFoundGeneric(err)) return err;
        return false;
    };
    defer parent.deinit(self.alloc);
    if (parent.is_leaf) return false;
    for (parent.children) |cid| {
        if (cid == child_id) return true;
    }
    return false;
}

/// Drops a vector's storage keys (raw vector, vec→leaf mapping, metadata)
/// and invalidates its cache entries. Key deletes are best-effort.
fn deleteVectorKeys(self: anytype, txn: anytype, vector_id: u64) void {
    var vkey_buf: [10]u8 = undefined;
    self.deleteNamespaced(txn, .vecs, hbc.encodeVecKey(&vkey_buf, vector_id)) catch {};
    self.deleteNamespaced(txn, .vecs, hbc.encodeVecLeafKey(&vkey_buf, vector_id)) catch {};
    self.deleteNamespaced(txn, .vecs, hbc.encodeVecMetaKey(&vkey_buf, vector_id)) catch {};
    self.invalidateVectorCache(vector_id);
    self.invalidateMetadataCache(vector_id);
}

pub fn deleteTxn(self: anytype, txn: anytype, vector_id: u64) !void {
    try deleteTxnOptions(self, txn, vector_id, .{});
}

fn deleteTxnOptions(self: anytype, txn: anytype, vector_id: u64, options: hbc_runtime.BatchInsertOptions) !void {
    try self.bindTxnLike(txn);
    var leaf_id = self.getVecLeaf(txn, vector_id) catch |err| blk: {
        if (!isNotFoundGeneric(err)) return err;
        break :blk (try findLeafContainingMember(self, txn, self.metadata.root_node, vector_id)) orelse return error.NotFound;
    };

    var leaf = loadNode(self, txn, leaf_id) catch |err| blk: {
        if (!isNotFoundGeneric(err)) return err;
        // Stale vec→leaf mapping into a deleted node. Fall back to a scan;
        // if no reachable leaf holds the vector, it is unreachable garbage —
        // drop its keys instead of failing the delete, and flag a repair.
        noteTreeLinkInconsistencyIfSupported(self);
        const scanned = (try findLeafContainingMember(self, txn, self.metadata.root_node, vector_id)) orelse {
            deleteVectorKeys(self, txn, vector_id);
            self.metadata.active_count -|= 1;
            return;
        };
        leaf_id = scanned;
        break :blk try loadNode(self, txn, scanned);
    };
    defer leaf.deinit(self.alloc);
    try leaf.ensureUnbacked(self.alloc);

    const native_rows = try prepareNativeDeletedRows(self, txn, &leaf, &.{vector_id}, options);
    var preserved_rows = if (native_rows) null else try prepareDeletedLeafRows(self, txn, &leaf, &.{vector_id}, options);
    defer if (preserved_rows) |*rows| rows.deinit(self.alloc);
    try posting.PostingStore.removeMember(self.alloc, &leaf, vector_id);
    if (preserved_rows == null and !native_rows) leaf.covering_radius = if (leaf.members.len == 0) 0 else std.math.nan(f32);

    const leaf_refreshed = if (native_rows) blk: {
        try finishNativeDeletedRows(self, txn, &leaf);
        break :blk true;
    } else if (preserved_rows) |*rows| blk: {
        try saveDeletedLeafRows(self, txn, &leaf, rows);
        break :blk true;
    } else try tryRefreshDeletedLeaf(self, txn, &leaf, options);
    if (leaf_refreshed) {
        // Centroid, bounds, payload and state were saved together above.
    } else if (leaf.members.len > 0 and shouldDeferPostingCentroidRefresh(self, &leaf)) {
        self.write_profile.posting_lazy_centroid_deferrals += 1;
    } else if (leaf.members.len > 0) {
        try posting.PostingStore.recomputeCentroid(self, txn, &leaf);
    } else {
        @memset(leaf.centroid, 0);
        leaf.covering_radius = 0;
    }

    if (leaf.members.len == 0 and leaf.parent != 0) {
        var parent = loadNode(self, txn, leaf.parent) catch |err| {
            if (!isNotFoundGeneric(err)) return err;
            // Dangling parent pointer: delete the empty leaf and let the
            // repair sweep clear whichever node still references it.
            noteTreeLinkInconsistencyIfSupported(self);
            try deleteNode(self, txn, leaf_id);
            deleteVectorKeys(self, txn, vector_id);
            self.metadata.active_count -|= 1;
            return;
        };
        defer parent.deinit(self.alloc);
        try parent.ensureUnbacked(self.alloc);
        if (try removeChildLink(self, &parent, leaf_id)) {
            try recomputeInternalCentroid(self, txn, &parent);
            try self.saveNodeWithOptions(txn, &parent, options);
            try deleteNode(self, txn, leaf_id);
            try collapseSingleChildParentsOptions(self, txn, leaf.parent, options);
        } else {
            try deleteNode(self, txn, leaf_id);
        }
    } else {
        if (!leaf_refreshed) try self.saveNodeWithOptions(txn, &leaf, options);

        // Row-preserving deletion keeps the leaf serviceable and its centroid
        // debt visible. The bounded layout-maintenance pass may merge it; do
        // not immediately undo the read-free mutation with an eager merge.
        if (preserved_rows == null and !native_rows and leaf.parent != 0 and leaf.members.len < minLeafOccupancy(self)) skip_merge: {
            var parent = loadNode(self, txn, leaf.parent) catch |err| {
                if (!isNotFoundGeneric(err)) return err;
                // Dangling parent pointer: the leaf is already saved; skip
                // the merge attempt and flag a repair.
                noteTreeLinkInconsistencyIfSupported(self);
                break :skip_merge;
            };
            defer parent.deinit(self.alloc);
            try parent.ensureUnbacked(self.alloc);
            var best_sibling_id: u64 = 0;
            var best_dist: f32 = std.math.inf(f32);
            for (parent.children) |cid| {
                if (cid == leaf_id) continue;
                var sibling = loadNode(self, txn, cid) catch |err| {
                    if (!isNotFoundGeneric(err)) return err;
                    // Dangling sibling reference; skip it and flag a repair.
                    noteTreeLinkInconsistencyIfSupported(self);
                    continue;
                };
                defer sibling.deinit(self.alloc);
                if (!sibling.is_leaf) continue;
                if (sibling.members.len + leaf.members.len > self.config.leaf_size) continue;
                const dist = vec.distance(leaf.centroid, sibling.centroid, self.config.metric);
                if (dist < best_dist) {
                    best_dist = dist;
                    best_sibling_id = cid;
                }
            }

            if (best_sibling_id != 0) {
                var sibling = try loadNode(self, txn, best_sibling_id);
                defer sibling.deinit(self.alloc);
                try sibling.ensureUnbacked(self.alloc);
                const merged_len = sibling.members.len + leaf.members.len;
                var merged = try self.alloc.alloc(u64, merged_len);
                @memcpy(merged[0..sibling.members.len], sibling.members);
                @memcpy(merged[sibling.members.len..], leaf.members);
                self.alloc.free(sibling.members);
                sibling.members = merged;
                try posting.PostingStore.recomputeCentroid(self, txn, &sibling);
                try self.saveNodeWithOptions(txn, &sibling, options);
                for (leaf.members) |mid| try self.putVecLeaf(txn, mid, best_sibling_id);

                if (try removeChildLink(self, &parent, leaf_id)) {
                    try recomputeInternalCentroid(self, txn, &parent);
                    try self.saveNodeWithOptions(txn, &parent, options);
                    try deleteNode(self, txn, leaf_id);
                    try collapseSingleChildParentsOptions(self, txn, leaf.parent, options);
                } else {
                    try deleteNode(self, txn, leaf_id);
                }
            }
        }
    }

    deleteVectorKeys(self, txn, vector_id);
    self.metadata.active_count -= 1;
}

fn findLeafContainingMember(self: anytype, txn: anytype, node_id: u64, vector_id: u64) !?u64 {
    if (node_id == 0) return null;
    var node = loadNode(self, txn, node_id) catch |err| {
        if (isNotFoundGeneric(err)) return null;
        return err;
    };
    defer node.deinit(self.alloc);
    if (node.is_leaf) {
        for (node.members) |member_id| {
            if (member_id == vector_id) return node.id;
        }
        return null;
    }
    for (node.children) |child_id| {
        if (try findLeafContainingMember(self, txn, child_id, vector_id)) |leaf_id| return leaf_id;
    }
    return null;
}

pub fn refreshAncestorSplitRangesCounted(self: anytype, txn: anytype, parent_id: u64) !usize {
    var current_id = parent_id;
    var refreshed: usize = 0;
    while (current_id != 0) {
        var node = try loadNode(self, txn, current_id);
        defer node.deinit(self.alloc);
        try saveNodeSplitRange(self, txn, &node, isNotFoundGeneric);
        refreshed += 1;
        current_id = node.parent;
    }
    return refreshed;
}

pub fn refreshAncestorSplitRanges(self: anytype, txn: anytype, parent_id: u64) !void {
    _ = try refreshAncestorSplitRangesCounted(self, txn, parent_id);
}

pub fn extendAncestorSplitRanges(
    self: anytype,
    txn: anytype,
    parent_id: u64,
    child_range: *const types.NodeSplitRange,
) !void {
    var current_id = parent_id;
    while (current_id != 0) {
        const next_parent = try loadNodeParent(self, txn, current_id);
        const maybe_existing = try loadNodeSplitRange(self, txn, current_id, isNotFoundGeneric);
        if (maybe_existing) |existing_range| {
            var updated = existing_range;
            var changed = false;
            if (std.mem.order(u8, child_range.min_key, updated.min_key) == .lt) {
                self.alloc.free(updated.min_key);
                updated.min_key = try self.alloc.dupe(u8, child_range.min_key);
                changed = true;
            }
            if (std.mem.order(u8, child_range.max_key, updated.max_key) == .gt) {
                self.alloc.free(updated.max_key);
                updated.max_key = try self.alloc.dupe(u8, child_range.max_key);
                changed = true;
            }
            if (changed) {
                defer updated.deinit(self.alloc);
                try putNodeSplitRange(self, txn, current_id, &updated, isNotFoundGeneric);
                current_id = next_parent;
                continue;
            }
            updated.deinit(self.alloc);
            break;
        }

        var cloned = try child_range.clone(self.alloc);
        defer cloned.deinit(self.alloc);
        try putNodeSplitRange(self, txn, current_id, &cloned, isNotFoundGeneric);
        current_id = next_parent;
    }
}

pub fn insert(self: anytype, vector_id: u64, vector_data: []const f32, now_fn_u64: fn () u64, elapsed_fn_u64: fn (u64) u64) !void {
    try insertWithMetadata(self, vector_id, vector_data, "", now_fn_u64, elapsed_fn_u64);
}

pub fn insertWithMetadata(
    self: anytype,
    vector_id: u64,
    vector_data: []const f32,
    metadata_value: []const u8,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) !void {
    const publishing = try beginPublishSearchStateIfSupported(self);
    errdefer abortPublishSearchStateIfSupported(self, publishing);
    var txn = try self.beginRuntimeWriteTxn();
    errdefer txn.abort();
    errdefer abortVectorCacheMutationsIfSupported(self);
    const transformed_vector = try self.alloc.alloc(f32, self.config.dims);
    defer self.alloc.free(transformed_vector);
    try insertWithMetadataTxn(self, &txn, vector_id, vector_data, metadata_value, transformed_vector, now_fn_u64, elapsed_fn_u64);
    try runAutoPostingMaintenanceTxn(self, &txn);
    const flush_start = now_fn_u64();
    try self.flushMetadata(&txn);
    self.write_profile.insert_flush_metadata_ns += elapsed_fn_u64(flush_start);
    const commit_start = now_fn_u64();
    try markPublishSearchStateCommittingIfSupported(self, publishing);
    try txn.commit();
    self.write_profile.insert_commit_ns += elapsed_fn_u64(commit_start);
    try finishPublishSearchStateIfSupported(self, publishing);
}

/// Stage-only counterpart of `insertWithMetadata`; see `StagedWrite`'s
/// section doc comment (above `delete`) for the full contract. Covers
/// insert, replacement (an existing `vector_id` reinserted with a new
/// vector/metadata) and the resulting relocation, exactly as
/// `insertWithMetadata` itself does.
pub fn insertWithMetadataStaged(
    self: anytype,
    vector_id: u64,
    vector_data: []const f32,
    metadata_value: []const u8,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) !StagedWrite {
    const publishing = try beginPublishSearchStateIfSupported(self);
    if (!publishing) return error.StagedPublicationUnsupported;
    errdefer abortPublishSearchStateIfSupported(self, publishing);
    var txn = try self.beginRuntimeWriteTxn();
    errdefer txn.abort();
    errdefer abortVectorCacheMutationsIfSupported(self);
    const transformed_vector = try self.alloc.alloc(f32, self.config.dims);
    defer self.alloc.free(transformed_vector);
    try insertWithMetadataTxn(self, &txn, vector_id, vector_data, metadata_value, transformed_vector, now_fn_u64, elapsed_fn_u64);
    try runAutoPostingMaintenanceTxn(self, &txn);
    try self.flushMetadata(&txn);
    const harvested = (try txn.pendingMutations()) orelse return error.StagedPublicationUnsupported;
    defer self.alloc.free(harvested);
    const owned = try dupeOwnedPendingMutationsAlloc(self.alloc, harvested);
    // Owned here until the returned `StagedWrite` takes it.
    errdefer freeStagedMutations(self.alloc, owned);
    try markPublishSearchStateCommittingIfSupported(self, publishing);
    txn.abort();
    return .{ .publishing = publishing, .mutations = owned };
}

pub fn insertWithMetadataTxn(
    self: anytype,
    txn: anytype,
    vector_id: u64,
    vector_data: []const f32,
    metadata_value: []const u8,
    transformed_vector: []f32,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) !void {
    try insertWithMetadataTxnOptions(self, txn, vector_id, vector_data, null, metadata_value, transformed_vector, .{}, now_fn_u64, elapsed_fn_u64);
}

pub fn insertWithMetadataTxnOptions(
    self: anytype,
    txn: anytype,
    vector_id: u64,
    vector_data: []const f32,
    pretransformed_vector: ?[]const f32,
    metadata_value: []const u8,
    transformed_vector: []f32,
    options: anytype,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
) !void {
    self.write_profile.insert_calls += 1;
    return insertWithMetadataTxnOptionsRouted(self, txn, vector_id, vector_data, pretransformed_vector, metadata_value, transformed_vector, options, now_fn_u64, elapsed_fn_u64, null);
}

// Valid only until the next mutation in this transaction. The batch fast path
// already found both postings before deciding that this vector must relocate.
// Reuse that routing decision rather than traversing the identical tree twice.
const MutationRoute = struct {
    existing_leaf: u64,
    target_leaf: u64,
    centroid_cache: ?*RelocationCentroidCache = null,
};

// A bounded, transaction-local authoritative sum. It is never reconstructed
// from a normalized cosine centroid or retained across external revisions.
// Any intervening mutation (including a destination append or merge) invalidates
// the entry. Removals may interleave across sources when their versions match.
const RelocationCentroidCache = struct {
    leaf_id: u64 = 0,
    version: u64 = 0,
    count: usize = 0,
    sum: []f64 = &.{},

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.sum);
    }
};

fn insertWithMetadataTxnOptionsRouted(
    self: anytype,
    txn: anytype,
    vector_id: u64,
    vector_data: []const f32,
    pretransformed_vector: ?[]const f32,
    metadata_value: []const u8,
    transformed_vector: []f32,
    options: anytype,
    now_fn_u64: fn () u64,
    elapsed_fn_u64: fn (u64) u64,
    route: ?MutationRoute,
) !void {
    try self.bindTxnLike(txn);
    const Options = @TypeOf(options);
    const assume_absent_ids = if (@hasField(Options, "assume_absent_ids")) options.assume_absent_ids else false;
    const centroid_only_routing = if (@hasField(Options, "centroid_only_routing")) options.centroid_only_routing else false;
    const allow_quantized_routing = if (@hasField(Options, "allow_quantized_routing")) options.allow_quantized_routing else !centroid_only_routing;
    const defer_quantized_rebuild = if (@hasField(Options, "defer_quantized_rebuild")) options.defer_quantized_rebuild else false;
    const defer_quantized_rebuild_to_bulk_finish = if (@hasField(Options, "defer_quantized_rebuild_to_bulk_finish")) options.defer_quantized_rebuild_to_bulk_finish else false;
    const coalesce_leaf_writes = if (@hasField(Options, "coalesce_leaf_writes")) options.coalesce_leaf_writes else false;
    const skip_vector_store = if (@hasField(Options, "skip_vector_store")) options.skip_vector_store else false;
    const bulk_ingest = if (@hasField(Options, "bulk_ingest")) options.bulk_ingest else false;
    const defer_leaf_splits_to_batch_finish = if (@hasField(Options, "defer_leaf_splits_to_batch_finish")) options.defer_leaf_splits_to_batch_finish else false;
    const defer_leaf_splits_to_bulk_finish = if (@hasField(Options, "defer_leaf_splits_to_bulk_finish")) options.defer_leaf_splits_to_bulk_finish else false;
    const bulk_rebuild_leaf_min_members = if (@hasField(Options, "bulk_rebuild_leaf_min_members")) options.bulk_rebuild_leaf_min_members else 0;
    const batch_vectors = if (@hasField(Options, "batch_vectors")) options.batch_vectors else null;
    const batch_insert_options: hbc_runtime.BatchInsertOptions = .{
        .defer_quantized_rebuild = defer_quantized_rebuild,
        .defer_quantized_rebuild_to_bulk_finish = defer_quantized_rebuild_to_bulk_finish,
        .centroid_only_routing = centroid_only_routing,
        .allow_quantized_routing = allow_quantized_routing,
        .assume_absent_ids = assume_absent_ids,
        .exact_split_routing = if (@hasField(Options, "exact_split_routing")) options.exact_split_routing else false,
        .recompute_coalesced_centroids = if (@hasField(Options, "recompute_coalesced_centroids")) options.recompute_coalesced_centroids else false,
        .coalesce_leaf_writes = coalesce_leaf_writes,
        .skip_vector_store = skip_vector_store,
        .bulk_ingest = bulk_ingest,
        .defer_leaf_splits_to_batch_finish = defer_leaf_splits_to_batch_finish,
        .defer_leaf_splits_to_bulk_finish = defer_leaf_splits_to_bulk_finish,
        .suppress_quantized_payload_persist = if (@hasField(Options, "suppress_quantized_payload_persist")) options.suppress_quantized_payload_persist else false,
        .bulk_rebuild_leaf_min_members = bulk_rebuild_leaf_min_members,
        .batch_vectors = batch_vectors,
    };

    const effective_transformed = if (pretransformed_vector) |existing|
        existing
    else blk: {
        const transform_start = now_fn_u64();
        _ = self.transformVector(vector_data, transformed_vector);
        self.write_profile.insert_transform_ns += elapsed_fn_u64(transform_start);
        break :blk transformed_vector;
    };
    var compare_vector_storage: ?[]f32 = null;
    defer if (compare_vector_storage) |buf| self.alloc.free(buf);
    var previous_vector_storage: ?[]f32 = null;
    defer if (previous_vector_storage) |buf| self.alloc.free(buf);
    var previous_transformed_storage: ?[]f32 = null;
    defer if (previous_transformed_storage) |buf| self.alloc.free(buf);

    const existing_leaf_id = if (route) |resolved| resolved.existing_leaf else if (assume_absent_ids)
        0
    else
        self.getVecLeaf(txn, vector_id) catch |err| blk: {
            if (isNotFoundGeneric(err)) break :blk 0;
            return err;
        };

    if (existing_leaf_id != 0) {
        compare_vector_storage = try self.alloc.alloc(f32, self.config.dims);
        if (try existingVectorMatchesNoOp(self, txn, vector_id, vector_data, metadata_value, compare_vector_storage.?)) {
            self.write_profile.noop_existing_skips += 1;
            return;
        }
        previous_vector_storage = try self.alloc.alloc(f32, self.config.dims);
        previous_transformed_storage = try self.alloc.alloc(f32, self.config.dims);
    }

    const target_leaf_id = blk_leaf: {
        if (existing_leaf_id != 0) {
            const leaf_id = if (route) |resolved| resolved.target_leaf else route_leaf: {
                const find_leaf_start = now_fn_u64();
                const found = try posting.CentroidDirectory.findPosting(self, txn, self.metadata.root_node, effective_transformed, allow_quantized_routing);
                self.write_profile.insert_find_leaf_ns += elapsed_fn_u64(find_leaf_start);
                self.write_profile.insert_find_leaf_calls += 1;
                break :route_leaf found;
            };
            if (existing_leaf_id == leaf_id) {
                if (try tryUpdateExistingVectorInLeafTxnOptions(
                    self,
                    txn,
                    leaf_id,
                    vector_id,
                    vector_data,
                    metadata_value,
                    effective_transformed,
                    previous_vector_storage.?,
                    previous_transformed_storage.?,
                    skip_vector_store,
                    batch_insert_options,
                )) {
                    return;
                }
            } else {
                removeFromLeafWithCachedCentroid(self, txn, existing_leaf_id, vector_id, batch_insert_options, if (route) |r| r.centroid_cache else null) catch |err| switch (err) {
                    error.NotFound => {},
                    else => return err,
                };
            }
            break :blk_leaf leaf_id;
        }

        const find_leaf_start = now_fn_u64();
        const leaf_id = try posting.CentroidDirectory.findPosting(self, txn, self.metadata.root_node, effective_transformed, allow_quantized_routing);
        self.write_profile.insert_find_leaf_ns += elapsed_fn_u64(find_leaf_start);
        self.write_profile.insert_find_leaf_calls += 1;
        break :blk_leaf leaf_id;
    };

    const store_start = now_fn_u64();
    // The embedding may be authoritative in an external LSM rather than this
    // index's vector namespace. Invalidate unconditionally so a retained
    // derivative from an earlier generation cannot survive an update merely
    // because cache seeding is bypassed for this write.
    self.invalidateVectorCache(vector_id);
    if (!skip_vector_store) {
        try putVector(self, txn, vector_id, vector_data);
    } else if (shouldSeedRetainedVectorCacheOnSkipStore(self)) {
        _ = self.cacheVector(vector_id, vector_data) catch {};
    }
    if (metadata_value.len > 0) try putMetadata(self, txn, vector_id, metadata_value);
    self.write_profile.insert_store_vector_ns += elapsed_fn_u64(store_start);

    const mutate_start = now_fn_u64();
    var leaf = try loadNode(self, txn, target_leaf_id);
    defer leaf.deinit(self.alloc);
    try leaf.ensureUnbacked(self.alloc);

    _ = try posting.PostingStore.appendMember(self.alloc, &leaf, vector_id);

    const n = leaf.members.len;
    var cosine_centroid_shift: f32 = 0;
    if (shouldDeferPostingCentroidRefresh(self, &leaf)) {
        self.write_profile.posting_lazy_centroid_deferrals += 1;
    } else if (leaf.posting_state.mutation_version -| leaf.posting_state.centroid_version > 1) {
        // A stale anchor is not an exact mean. At the debt limit reconstruct
        // statistics from authoritative members instead of weighting it.
        // Newly appended members may exist only in this source transaction's
        // vector context, not in the published primary/projection snapshot.
        const matrix_len = try std.math.mul(usize, leaf.members.len, self.config.dims);
        const vectors = try self.alloc.alloc(f32, matrix_len);
        defer self.alloc.free(vectors);
        try loadPostingVectorsTransformedWithOptions(self, txn, leaf.members, vectors, options);
        try posting.PostingStore.recomputeCentroidFromTransformedVectors(self, &leaf, vectors);
    } else if (leaf.centroid.len == 0) {
        leaf.centroid = try self.alloc.dupe(f32, effective_transformed);
        normalizeCentroidForMetric(self, leaf.centroid);
        posting.PostingStore.noteCentroidRefreshed(&leaf);
    } else {
        const nf: f32 = @floatFromInt(n);
        cosine_centroid_shift = updateWeightedCentroidAndMeasureCosineShift(
            self,
            leaf.centroid,
            nf - 1.0,
            nf,
            effective_transformed,
        );
        posting.PostingStore.noteCentroidRefreshed(&leaf);
    }
    if (self.config.stable_posting_origin_max_mutations != 0 and leaf.posting_state.centroid_dirty) {
        expandStableOriginRadius(self.config.metric, &leaf, effective_transformed, 1);
    } else switch (self.config.metric) {
        .l2_squared => expandL2RadiusAfterAppend(&leaf, effective_transformed),
        .cosine => expandCosineRadiusAfterBatchAppend(&leaf, effective_transformed, 1, cosine_centroid_shift),
        .inner_product => leaf.covering_radius = std.math.nan(f32),
    }
    const leaf_overflows = leaf.members.len > self.config.leaf_size;
    const defer_leaf_split = shouldDeferOversizedLeafSplit(self, &leaf, batch_insert_options);
    var save_options = batch_insert_options;
    // Change the intermediate save only. The split sees the original
    // options, verifies the pinned membership and revisions and falls back
    // to exact vectors on any mismatch.
    if (comptime @hasDecl(childType(@TypeOf(self)), "deferImmediateSplitPayload")) {
        if (leaf_overflows and !defer_leaf_split and !batch_insert_options.bulk_ingest and
            !batch_insert_options.defer_quantized_rebuild and batch_insert_options.batch_vectors != null and
            splitReuseEligible(self, &leaf, batch_insert_options) and self.deferImmediateSplitPayload(&leaf))
        {
            save_options.defer_quantized_rebuild = true;
            save_options.suppress_quantized_payload_persist = true;
        }
    }
    save_options.suppress_quantized_payload_persist = save_options.suppress_quantized_payload_persist or defer_leaf_split;

    if (metadata_value.len > 0) {
        var range_changed = false;
        var updated_range: types.NodeSplitRange = blk: {
            if (try loadNodeSplitRange(self, txn, target_leaf_id, isNotFoundGeneric)) |existing| {
                var range = existing;
                if (std.mem.order(u8, metadata_value, range.min_key) == .lt) {
                    self.alloc.free(range.min_key);
                    range.min_key = try self.alloc.dupe(u8, metadata_value);
                    range_changed = true;
                }
                if (std.mem.order(u8, metadata_value, range.max_key) == .gt) {
                    self.alloc.free(range.max_key);
                    range.max_key = try self.alloc.dupe(u8, metadata_value);
                    range_changed = true;
                }
                break :blk range;
            }
            range_changed = true;
            break :blk .{
                .min_key = try self.alloc.dupe(u8, metadata_value),
                .max_key = try self.alloc.dupe(u8, metadata_value),
            };
        };
        defer updated_range.deinit(self.alloc);

        try saveExistingNodeBodyWithAddedVectorOptions(self, txn, &leaf, effective_transformed, save_options, now_fn_u64_adapter(now_fn_u64), elapsed_fn_u64_adapter(elapsed_fn_u64));
        if (range_changed) {
            try putNodeSplitRange(self, txn, leaf.id, &updated_range, isNotFoundGeneric);
            try extendAncestorSplitRanges(self, txn, leaf.parent, &updated_range);
        }
    } else {
        const start = now_fn_u64();
        defer {
            self.write_profile.save_node_ns += elapsed_fn_u64(start);
            self.write_profile.save_node_calls += 1;
        }
        try saveExistingNodeBodyWithAddedVectorOptions(self, txn, &leaf, effective_transformed, save_options, now_fn_u64_adapter(now_fn_u64), elapsed_fn_u64_adapter(elapsed_fn_u64));
        const range_start = now_fn_u64();
        try saveNodeSplitRange(self, txn, &leaf, isNotFoundGeneric);
        self.write_profile.save_split_range_ns += elapsed_fn_u64(range_start);
    }

    try self.putVecLeaf(txn, vector_id, target_leaf_id);
    if (existing_leaf_id == 0) self.metadata.active_count += 1;

    if (leaf_overflows) {
        if (defer_leaf_split) {
            try recordDeferredOversizedLeaf(self, leaf.id);
        } else {
            try self.splitLeafWithOptions(txn, &leaf, batch_insert_options);
        }
    }
    self.write_profile.insert_mutate_leaf_ns += elapsed_fn_u64(mutate_start);
}

fn nodeHasMember(members: []const u64, vector_id: u64) bool {
    for (members) |member_id| {
        if (member_id == vector_id) return true;
    }
    return false;
}

fn tryUpdateExistingVectorInLeafTxnOptions(
    self: anytype,
    txn: anytype,
    leaf_id: u64,
    vector_id: u64,
    vector_data: []const f32,
    metadata_value: []const u8,
    effective_transformed: []const f32,
    previous_vector_storage: []f32,
    previous_transformed_storage: []f32,
    skip_vector_store: bool,
    options: anytype,
) !bool {
    var existing_leaf = try loadNode(self, txn, leaf_id);
    defer existing_leaf.deinit(self.alloc);
    if (!nodeHasMember(existing_leaf.members, vector_id)) return false;

    const previous_transformed = blk_previous: {
        const previous_vector = getPreviousVectorForMutationScratch(self, txn, vector_id, previous_vector_storage) catch |err| switch (err) {
            error.NotFound => break :blk_previous null,
            else => return err,
        };
        _ = self.transformVector(previous_vector, previous_transformed_storage);
        break :blk_previous previous_transformed_storage[0..];
    };
    const store_start = nowNsU64Fixed();
    try storeVectorAndMetadataWithOptions(self, txn, vector_id, vector_data, metadata_value, skip_vector_store);
    self.write_profile.insert_store_vector_ns += elapsedSinceU64Fixed(store_start);
    posting.PostingStore.noteVectorsChanged(&existing_leaf);
    if (shouldDeferPostingCentroidRefresh(self, &existing_leaf)) {
        self.write_profile.posting_lazy_centroid_deferrals += 1;
    } else if (previous_transformed != null and existing_leaf.posting_state.mutation_version -| existing_leaf.posting_state.centroid_version <= 1) {
        const old_transformed = previous_transformed.?;
        const delta_storage = try self.alloc.alloc(f32, self.config.dims);
        defer self.alloc.free(delta_storage);
        for (delta_storage, 0..) |*delta, i| delta.* = effective_transformed[i] - old_transformed[i];
        applyLeafCentroidDelta(self, &existing_leaf, delta_storage) catch {
            try posting.PostingStore.recomputeCentroid(self, txn, &existing_leaf);
        };
    } else {
        try posting.PostingStore.recomputeCentroid(self, txn, &existing_leaf);
    }
    try self.saveNodeWithOptionsMode(txn, &existing_leaf, options, false);
    if (shouldDeferPostingCentroidRefresh(self, &existing_leaf)) {
        if (existing_leaf.parent != 0) self.write_profile.posting_lazy_ancestor_deferrals += 1;
    } else {
        try recomputeAncestorCentroidsWithOptions(self, txn, existing_leaf.parent, options);
    }
    return true;
}

fn tryCoalesceExistingVectorInLeafTxnOptions(
    self: anytype,
    txn: anytype,
    leaf_id: u64,
    vector_id: u64,
    vector_data: []const f32,
    metadata_value: []const u8,
    effective_transformed: []const f32,
    previous_vector_storage: []f32,
    previous_transformed_storage: []f32,
    deferred_recompute_leaf_ids: *std.ArrayListUnmanaged(u64),
    deferred_leaf_centroid_deltas: *std.ArrayListUnmanaged(DeferredLeafCentroidDelta),
    deferred_ancestor_centroid_refresh_ids: *std.ArrayListUnmanaged(u64),
    options: hbc_runtime.BatchInsertOptions,
) !bool {
    if (!options.coalesce_leaf_writes) return false;

    const force_leaf_touch = options.bulk_ingest and options.skip_vector_store;
    if (!force_leaf_touch and try existingVectorMatchesNoOp(self, txn, vector_id, vector_data, metadata_value, previous_vector_storage)) {
        self.write_profile.noop_existing_skips += 1;
        return true;
    }

    const previous_transformed = blk_previous: {
        const previous_vector = getPreviousVectorForMutationScratch(self, txn, vector_id, previous_vector_storage) catch |err| switch (err) {
            error.NotFound => break :blk_previous null,
            else => return err,
        };
        _ = self.transformVector(previous_vector, previous_transformed_storage);
        break :blk_previous previous_transformed_storage[0..];
    };

    const store_start = nowNsU64Fixed();
    try storeVectorAndMetadataWithOptions(self, txn, vector_id, vector_data, metadata_value, options.skip_vector_store);
    self.write_profile.insert_store_vector_ns += elapsedSinceU64Fixed(store_start);

    if (previous_transformed) |old_transformed| {
        try appendLeafCentroidDelta(self, deferred_leaf_centroid_deltas, leaf_id, old_transformed, effective_transformed);
    } else {
        try appendUniqueU64(self.alloc, deferred_recompute_leaf_ids, leaf_id);
    }
    // Later updates may merge this leaf or remove/reparent its ancestors.
    // Resolve the final parent when draining the batch, rather than retaining
    // an ancestor that no longer belongs to the committed topology.
    try appendUniqueU64(self.alloc, deferred_ancestor_centroid_refresh_ids, leaf_id);
    return true;
}

pub fn getPreviousVectorForMutationScratch(self: anytype, txn: anytype, vector_id: u64, scratch: []f32) ![]const f32 {
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "getPreviousVectorForMutationScratch"))
        return self.getPreviousVectorForMutationScratch(txn, vector_id, scratch);
    return getVectorScratch(self, txn, vector_id, scratch);
}

fn existingVectorMatchesNoOp(
    self: anytype,
    txn: anytype,
    vector_id: u64,
    next_vector: []const f32,
    next_metadata: []const u8,
    scratch: []f32,
) !bool {
    const existing_metadata = try getMetadataInTxn(self, txn, vector_id, isNotFoundGeneric);
    if (existing_metadata) |value| {
        if (!std.mem.eql(u8, value, next_metadata)) return false;
    } else if (next_metadata.len != 0) {
        return false;
    }
    const existing_vector = getPreviousVectorForMutationScratch(self, txn, vector_id, scratch) catch |err| switch (err) {
        error.NotFound => return false,
        else => return err,
    };
    if (existing_vector.len != next_vector.len) return false;
    return std.mem.eql(u8, std.mem.sliceAsBytes(existing_vector), std.mem.sliceAsBytes(next_vector));
}

pub fn removeFromLeaf(self: anytype, txn: anytype, leaf_id: u64, vector_id: u64) !void {
    return removeFromLeafWithOptions(self, txn, leaf_id, vector_id, .{});
}

fn removeFromLeafWithOptions(self: anytype, txn: anytype, leaf_id: u64, vector_id: u64, options: hbc_runtime.BatchInsertOptions) !void {
    return removeFromLeafWithCachedCentroid(self, txn, leaf_id, vector_id, options, null);
}

fn refreshRelocationCentroid(self: anytype, txn: anytype, leaf: *types.Node, removed: u64, previous_version: u64, previous_count: usize, options: hbc_runtime.BatchInsertOptions, cache: *RelocationCentroidCache) anyerror!void {
    const dims = self.config.dims;
    if (cache.leaf_id == leaf.id and cache.version == previous_version and
        cache.count == previous_count and leaf.members.len + 1 == previous_count and
        cache.sum.len == dims and leaf.centroid.len == dims)
    {
        const removed_vector = try self.alloc.alloc(f32, dims);
        defer self.alloc.free(removed_vector);
        try loadPostingVectorsTransformedWithOptions(self, txn, &.{removed}, removed_vector, options);
        // Subtractive cancellation and non-finite source values must not turn
        // a valid remaining mean into a poisoned incremental sum.
        for (cache.sum, removed_vector) |sum, value| {
            const remaining = sum - value;
            const magnitude = @abs(sum) + @abs(@as(f64, value));
            if (!std.math.isFinite(remaining) or (magnitude > 0 and
                @abs(remaining) <= magnitude * std.math.floatEps(f64) * @as(f64, @floatFromInt(previous_count))))
            {
                cache.leaf_id = 0;
                return refreshRelocationCentroid(self, txn, leaf, removed, previous_version, previous_count, options, cache);
            }
        }
        const old_center = try self.alloc.dupe(f32, leaf.centroid);
        defer self.alloc.free(old_center);
        for (cache.sum, removed_vector, leaf.centroid) |*sum, value, *center| {
            sum.* -= value;
            center.* = @floatCast(sum.* / @as(f64, @floatFromInt(leaf.members.len)));
        }
        normalizeCentroidForMetric(self, leaf.centroid);
        // Removing a point cannot enlarge the old ball. Moving its center may:
        // expand by the metric center displacement, never tighten speculatively.
        const shift = if (self.config.metric == .l2_squared) l2_shift: {
            var squared: f64 = 0;
            for (leaf.centroid, old_center) |next, old| {
                const delta = @as(f64, next) - old;
                squared += delta * delta;
            }
            break :l2_shift posting.conservativeCosineRadius(@floatCast(@sqrt(squared)));
        } else posting.coveringRadiusForMatrix(self.config.metric, leaf.centroid, old_center, 1);
        leaf.covering_radius = if (std.math.isFinite(shift) and std.math.isFinite(leaf.covering_radius))
            posting.conservativeCosineRadius(leaf.covering_radius + shift)
        else
            std.math.nan(f32);
        posting.PostingStore.noteCentroidRefreshed(leaf);
        self.write_profile.centroid_delta_removals += 1;
    } else {
        cache.leaf_id = 0;
        const vectors = try self.alloc.alloc(f32, try std.math.mul(usize, leaf.members.len, dims));
        defer self.alloc.free(vectors);
        try loadPostingVectorsTransformedWithOptions(self, txn, leaf.members, vectors, options);
        try posting.PostingStore.recomputeCentroidFromTransformedVectors(self, leaf, vectors);
        if (cache.sum.len != dims) {
            const sum = try self.alloc.alloc(f64, dims);
            self.alloc.free(cache.sum);
            cache.sum = sum;
        }
        @memset(cache.sum, 0);
        for (0..leaf.members.len) |row| {
            for (cache.sum, vectors[row * dims ..][0..dims]) |*sum, value| sum.* += value;
        }
    }
    cache.leaf_id = leaf.id;
    cache.version = leaf.posting_state.mutation_version;
    cache.count = leaf.members.len;
}

fn removeFromLeafWithCachedCentroid(self: anytype, txn: anytype, leaf_id: u64, vector_id: u64, options: hbc_runtime.BatchInsertOptions, cache: ?*RelocationCentroidCache) !void {
    try self.bindTxnLike(txn);
    var leaf = try loadNode(self, txn, leaf_id);
    defer leaf.deinit(self.alloc);
    try leaf.ensureUnbacked(self.alloc);

    const previous_version = leaf.posting_state.mutation_version;
    const previous_count = leaf.members.len;
    try posting.PostingStore.removeMember(self.alloc, &leaf, vector_id);

    if (leaf.members.len > 0 and shouldDeferPostingCentroidRefresh(self, &leaf)) {
        self.write_profile.posting_lazy_centroid_deferrals += 1;
    } else if (leaf.members.len > 0) {
        if (cache) |entry| {
            try refreshRelocationCentroid(self, txn, &leaf, vector_id, previous_version, previous_count, options, entry);
        } else try posting.PostingStore.recomputeCentroid(self, txn, &leaf);
    } else {
        @memset(leaf.centroid, 0);
    }

    if (leaf.members.len == 0 and leaf.parent != 0) {
        var parent = loadNode(self, txn, leaf.parent) catch |err| {
            if (!isNotFoundGeneric(err)) return err;
            // Dangling parent pointer: delete the empty leaf and let the
            // repair sweep clear whatever still references it.
            noteTreeLinkInconsistencyIfSupported(self);
            try deleteNode(self, txn, leaf_id);
            return;
        };
        defer parent.deinit(self.alloc);
        try parent.ensureUnbacked(self.alloc);
        if (try removeChildLink(self, &parent, leaf_id)) {
            try recomputeInternalCentroid(self, txn, &parent);
            try self.saveNodeWithOptionsMode(txn, &parent, options, false);
            try deleteNode(self, txn, leaf_id);
            try collapseSingleChildParentsOptions(self, txn, leaf.parent, options);
        } else {
            try deleteNode(self, txn, leaf_id);
        }
        return;
    }

    // Relocation is part of the enclosing batch: source leaves must retain
    // its deferred payload policy just like destination leaves do. Rebuild
    // touched nodes once at finalization, not once for every moved vector.
    try self.saveNodeWithOptionsMode(txn, &leaf, options, false);

    if (leaf.parent != 0 and leaf.members.len < minLeafOccupancy(self)) {
        var parent = loadNode(self, txn, leaf.parent) catch |err| {
            if (!isNotFoundGeneric(err)) return err;
            // Dangling parent pointer: the leaf is already saved; skip the
            // merge attempt and flag a repair.
            noteTreeLinkInconsistencyIfSupported(self);
            return;
        };
        defer parent.deinit(self.alloc);
        try parent.ensureUnbacked(self.alloc);
        var best_sibling_id: u64 = 0;
        var best_dist: f32 = std.math.inf(f32);
        for (parent.children) |cid| {
            if (cid == leaf_id) continue;
            var sibling = loadNode(self, txn, cid) catch |err| {
                if (!isNotFoundGeneric(err)) return err;
                // Dangling sibling reference; skip it and flag a repair.
                noteTreeLinkInconsistencyIfSupported(self);
                continue;
            };
            defer sibling.deinit(self.alloc);
            if (!sibling.is_leaf) continue;
            if (sibling.members.len + leaf.members.len > self.config.leaf_size) continue;
            const dist = vec.distance(leaf.centroid, sibling.centroid, self.config.metric);
            if (dist < best_dist) {
                best_dist = dist;
                best_sibling_id = cid;
            }
        }

        if (best_sibling_id != 0) {
            var sibling = try loadNode(self, txn, best_sibling_id);
            defer sibling.deinit(self.alloc);
            try sibling.ensureUnbacked(self.alloc);
            const merged_len = sibling.members.len + leaf.members.len;
            var merged = try self.alloc.alloc(u64, merged_len);
            var merged_owned = true;
            errdefer if (merged_owned) self.alloc.free(merged);
            @memcpy(merged[0..sibling.members.len], sibling.members);
            @memcpy(merged[sibling.members.len..], leaf.members);
            self.alloc.free(sibling.members);
            sibling.members = merged;
            // sibling's deferred destructor owns the replacement after the
            // transfer, including every subsequent error path.
            merged_owned = false;
            try posting.PostingStore.recomputeCentroid(self, txn, &sibling);
            try self.saveNodeWithOptionsMode(txn, &sibling, options, false);
            for (leaf.members) |mid| try self.putVecLeaf(txn, mid, best_sibling_id);

            if (try removeChildLink(self, &parent, leaf_id)) {
                try recomputeInternalCentroid(self, txn, &parent);
                try self.saveNodeWithOptionsMode(txn, &parent, options, false);
                try deleteNode(self, txn, leaf_id);
                try collapseSingleChildParentsOptions(self, txn, leaf.parent, options);
            } else {
                try deleteNode(self, txn, leaf_id);
            }
        }
    }
}

pub fn splitInternal(self: anytype, txn: anytype, node: *const types.Node) !void {
    try splitInternalWithOptions(self, txn, node, .{}, nowNsI128Fixed, elapsedSinceNsFixed);
}

pub fn splitInternalWithOptions(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    options: anytype,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !void {
    try self.bindTxnLike(txn);
    const start = now_fn();
    defer {
        self.write_profile.split_internal_ns += elapsed_fn(start);
        self.write_profile.split_internal_calls += 1;
    }
    const dims = self.config.dims;
    const count = node.children.len;

    const split_workspace_bytes =
        @as(u64, @intCast(count * dims * @sizeOf(f32))) +
        @as(u64, @intCast(dims * @sizeOf(f32))) +
        @as(u64, @intCast(dims * @sizeOf(f32)));
    addApplyWorkspaceBytes(self, split_workspace_bytes);
    defer releaseApplyWorkspaceBytes(self, split_workspace_bytes);

    const vec_data = try self.alloc.alloc(f32, count * dims);
    defer self.alloc.free(vec_data);

    for (node.children, 0..) |child_id, i| {
        var child = try loadNode(self, txn, child_id);
        defer child.deinit(self.alloc);
        if (child.centroid.len > 0) {
            @memcpy(vec_data[i * dims ..][0..dims], child.centroid[0..dims]);
        } else {
            @memset(vec_data[i * dims ..][0..dims], 0);
        }
    }

    var vector_set = vec.Set{
        .dims = dims,
        .count = count,
        .data = vec_data,
    };

    if (node.children.len < 2) return error.TooFewVectors;
    // Opposing unit vectors can cancel exactly in a replay leaf or a
    // higher directory. A zero centroid ties all cosine scores. Keep it
    // neutral during partitioning without admitting zero source vectors.
    if (self.config.metric == .cosine) {
        for (0..count) |i| {
            const n = vec.norm(vector_set.atConst(i));
            if (n != 0 and (!std.math.isFinite(n) or @abs(n - 1.0) > 1e-3)) return error.NonUnitVector;
        }
    }
    var split = try partitionVectorSet(self, &vector_set, node.children);
    defer {
        if (split.c1.len > 0) self.alloc.free(split.c1);
        if (split.g1.len > 0) self.alloc.free(split.g1);
        if (split.c2.len > 0) self.alloc.free(split.c2);
        if (split.g2.len > 0) self.alloc.free(split.g2);
    }

    const n1_id = self.nextNodeId();
    var n1 = types.Node{
        .id = n1_id,
        .is_leaf = false,
        .level = node.level,
        .parent = node.parent,
        .centroid = split.c1,
        .children = split.g1,
        .members = &.{},
    };
    split.c1 = &.{};
    split.g1 = &.{};
    defer n1.deinit(self.alloc);

    const n2_id = self.nextNodeId();
    var n2 = types.Node{
        .id = n2_id,
        .is_leaf = false,
        .level = node.level,
        .parent = node.parent,
        .centroid = split.c2,
        .children = split.g2,
        .members = &.{},
    };
    split.c2 = &.{};
    split.g2 = &.{};
    defer n2.deinit(self.alloc);

    for (n1.children) |child_id| try updateParent(self, txn, child_id, n1_id, nowNsU64Fixed, elapsedSinceU64Fixed);
    for (n2.children) |child_id| try updateParent(self, txn, child_id, n2_id, nowNsU64Fixed, elapsedSinceU64Fixed);
    n1.covering_radius = try computeInternalCoveringRadius(self, txn, &n1);
    n2.covering_radius = try computeInternalCoveringRadius(self, txn, &n2);

    if (node.parent == 0) {
        const new_root_id = self.nextNodeId();
        const root_centroid = try self.alloc.dupe(f32, n1.centroid);
        defer self.alloc.free(root_centroid);
        vec.add(root_centroid, n2.centroid);
        vec.scale(0.5, root_centroid);
        normalizeCentroidForMetric(self, root_centroid);

        n1.parent = new_root_id;
        n2.parent = new_root_id;

        try saveNodeWithOptions(self, txn, &n1, options, now_fn, elapsed_fn);
        try saveNodeWithOptions(self, txn, &n2, options, now_fn, elapsed_fn);

        const root_children = try self.alloc.alloc(u64, 2);
        defer self.alloc.free(root_children);
        root_children[0] = n1_id;
        root_children[1] = n2_id;

        var new_root = types.Node{
            .id = new_root_id,
            .is_leaf = false,
            .level = node.level + 1,
            .parent = 0,
            .centroid = root_centroid,
            .children = root_children,
            .members = &.{},
        };

        new_root.covering_radius = try computeInternalCoveringRadius(self, txn, &new_root);
        try saveNodeWithOptions(self, txn, &new_root, options, now_fn, elapsed_fn);
        self.metadata.root_node = new_root_id;
    } else {
        try saveNodeWithOptions(self, txn, &n1, options, now_fn, elapsed_fn);
        try saveNodeWithOptions(self, txn, &n2, options, now_fn, elapsed_fn);

        var parent = try loadNode(self, txn, node.parent);
        defer parent.deinit(self.alloc);
        try parent.ensureUnbacked(self.alloc);

        var new_children = try self.alloc.alloc(u64, parent.children.len + 1);
        var wi: usize = 0;
        for (parent.children) |c| {
            if (c == node.id) {
                new_children[wi] = n1_id;
            } else {
                new_children[wi] = c;
            }
            wi += 1;
        }
        new_children[wi] = n2_id;
        self.alloc.free(parent.children);
        parent.children = new_children;
        try recomputeInternalCentroid(self, txn, &parent);
        try self.saveNodeWithOptionsMode(txn, &parent, options, false);

        if (parent.children.len > self.config.branching_factor) {
            try splitInternalWithOptions(self, txn, &parent, options, now_fn, elapsed_fn);
        }
    }
    try deleteNode(self, txn, node.id);
}

pub fn splitLeaf(self: anytype, txn: anytype, leaf: *const types.Node) !void {
    try splitLeafWithOptions(self, txn, leaf, .{}, nowNsI128Fixed, elapsedSinceNsFixed);
}

fn bulkRebuildLeafMinMembers(self: anytype, options: anytype) usize {
    const Options = @TypeOf(options);
    if (comptime @hasField(Options, "bulk_rebuild_leaf_min_members")) {
        if (options.bulk_rebuild_leaf_min_members != 0) return options.bulk_rebuild_leaf_min_members;
    }
    if (comptime @hasField(Options, "bulk_ingest")) {
        if (options.bulk_ingest) {
            const leaf_size: usize = @intCast(self.config.leaf_size);
            return @max(leaf_size * 4, leaf_size + 1);
        }
    }
    return 0;
}

fn shouldBulkRebuildOversizedLeaf(self: anytype, leaf: *const types.Node, options: anytype) bool {
    if (!leaf.is_leaf) return false;
    if (leaf.members.len <= self.config.leaf_size) return false;
    const min_members = bulkRebuildLeafMinMembers(self, options);
    if (min_members == 0) return false;
    return leaf.members.len >= min_members;
}

fn rebuildOversizedLeafAsSubtree(
    self: anytype,
    txn: anytype,
    leaf: *const types.Node,
    options: anytype,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !void {
    const dims = self.config.dims;
    const count = leaf.members.len;

    const matrix_floats = std.math.mul(usize, count, dims) catch return error.BufferTooSmall;
    const matrix_bytes = std.math.mul(usize, matrix_floats, @sizeOf(f32)) catch return error.BufferTooSmall;
    addApplyWorkspaceBytes(self, @intCast(matrix_bytes));
    const matrix = try self.alloc.alloc(f32, matrix_floats);
    defer {
        self.alloc.free(matrix);
        releaseApplyWorkspaceBytes(self, @intCast(matrix_bytes));
    }

    const auditing = comptime builtin.is_test and @hasDecl(childType(@TypeOf(self)), "traceSplitCodes");
    if (auditing) self.beginSplitAudit();
    defer if (auditing) self.endSplitAudit();
    const vector_load_start = now_fn();
    if (!try loadAppendedLeafVectorsFromNonQuantizedPayload(self, txn, leaf, matrix, options)) {
        try loadTransformedVectorIdsIntoMatrix(self, txn, leaf.members, matrix, options);
    }
    self.write_profile.split_leaf_vector_load_ns += elapsed_fn(vector_load_start);
    if (auditing) {
        try self.traceSplitCodes(txn, leaf, matrix, "subtree");
    }

    const metadata = try self.alloc.alloc(?[]const u8, count);
    defer self.alloc.free(metadata);
    const lookups = try self.alloc.alloc(FixedKeyLookup, count);
    defer self.alloc.free(lookups);
    const key_views = try self.alloc.alloc([]const u8, count);
    defer self.alloc.free(key_views);
    const values = try self.alloc.alloc(?[]const u8, count);
    defer self.alloc.free(values);
    const metadata_start = now_fn();
    try getMetadataManySortedInTxnWithScratch(self, txn, leaf.members, metadata, lookups, key_views, values);

    self.write_profile.bulk_leaf_metadata_lookup_ns += elapsed_fn(metadata_start);
    const inputs = try self.alloc.alloc(bulk_build.PreparedBulkBuildInput, count);
    defer self.alloc.free(inputs);
    for (leaf.members, 0..) |member_id, i| {
        const transformed = matrix[i * dims ..][0..dims];
        inputs[i] = .{
            .vector_id = member_id,
            .vector = transformed,
            .transformed = transformed,
            .metadata = metadata[i] orelse "",
        };
    }

    const indexes = try self.alloc.alloc(usize, count);
    defer self.alloc.free(indexes);
    for (indexes, 0..) |*index, i| index.* = i;
    const assignments = try self.alloc.alloc(u8, count);
    defer self.alloc.free(assignments);
    const distances = try self.alloc.alloc(f32, count);
    defer self.alloc.free(distances);
    const offsets = try self.alloc.alloc(usize, count);
    defer self.alloc.free(offsets);
    const partitioned_indexes = try self.alloc.alloc(usize, count);
    defer self.alloc.free(partitioned_indexes);

    var scratch = BulkRecursiveScratch{
        .assignments = assignments,
        .distances = distances,
        .offsets = offsets,
        .partitioned_indexes = partitioned_indexes,
    };

    const subtree_start = now_fn();
    var built = try buildBulkSubtreeRecursive(self, txn, inputs, indexes, &scratch, leaf.parent, leaf.level);
    self.write_profile.bulk_leaf_subtree_build_ns += elapsed_fn(subtree_start);
    defer built.deinit(self.alloc);

    const finalize_start = now_fn();
    if (leaf.parent == 0) {
        if (leaf.id != self.metadata.root_node) return error.Corrupted;
        try deleteNode(self, txn, leaf.id);
        self.metadata.root_node = built.node_id;
    } else {
        var parent = try loadNode(self, txn, leaf.parent);
        defer parent.deinit(self.alloc);
        try parent.ensureUnbacked(self.alloc);
        var replaced = false;
        for (parent.children) |*child_id| {
            if (child_id.* == leaf.id) {
                child_id.* = built.node_id;
                replaced = true;
                break;
            }
        }
        if (!replaced) return error.Corrupted;
        try recomputeInternalCentroid(self, txn, &parent);
        try self.saveNodeWithOptionsMode(txn, &parent, options, false);
        try deleteNode(self, txn, leaf.id);
        try recomputeAncestorCentroidsWithOptions(self, txn, parent.parent, options);
        _ = try refreshAncestorSplitRangesCounted(self, txn, parent.parent);
    }

    self.write_profile.split_leaf_finalize_ns += elapsed_fn(finalize_start);
    self.write_profile.bulk_leaf_rebuild_calls += 1;
    self.write_profile.bulk_leaf_rebuild_members_total += @intCast(count);
    self.write_profile.bulk_leaf_rebuild_members_max = @max(
        self.write_profile.bulk_leaf_rebuild_members_max,
        @as(u64, @intCast(count)),
    );
}

// Persisted non-root scoring rows contain RaBit codes. Materializing those
// rows (including their row chunks) cannot supply exact split vectors.
fn copyExactSplitVectors(self: anytype, txn: anytype, leaf: *const types.Node, out: []f32, options: anytype) !bool {
    if (try loadAppendedLeafVectorsFromNonQuantizedPayload(self, txn, leaf, out, options)) return true;
    if (usesNonQuantizedPayload(leaf)) {
        var exact = (try loadQuantizedReadHandle(self, txn, leaf.id, true, leaf.members.len, isNotFoundGeneric)) orelse return false;
        defer exact.deinit(self.alloc);
        return copyExactSplitSet(self.config.dims, leaf.members.len, exact.ptr(), out);
    }

    var cached = (try borrowSearchCachedQuantizedHandle(self, txn, leaf.id)) orelse return false;
    defer cached.deinit(self.alloc);
    if (cached.ptr().* != .nonquant) return false;
    // An immutable native row takes precedence over the shared cache.
    // Only consult it when the cache could actually supply exact values.
    if (try loadNativeQuantizedReadView(self, txn, leaf.id, false, leaf.members.len)) |native|
        return copyExactSplitSet(self.config.dims, leaf.members.len, &native, out);
    return copyExactSplitSet(self.config.dims, leaf.members.len, cached.ptr(), out);
}

fn copyExactSplitSet(dims: usize, count: usize, value: *const hbc_runtime.QuantizedSet, out: []f32) bool {
    switch (value.*) {
        .nonquant => |*set| {
            if (set.vectors.dims != dims or set.vectors.count != count or set.vectors.data.len != out.len) return false;
            @memcpy(out, set.vectors.data);
            return true;
        },
        .rabit => return false,
    }
}

fn splitReuseEligible(self: anytype, leaf: *const types.Node, options: hbc_runtime.BatchInsertOptions) bool {
    // A delete/reinsert transaction can promote assume_absent_ids after
    // applying deletes. It is never an append-only source batch.
    return leaf.is_leaf and leaf.parent != 0 and self.config.dims >= 2 and
        options.assume_absent_ids and !options.recompute_coalesced_centroids and !options.exact_split_routing and
        options.skip_vector_store and !options.suppress_quantized_payload_persist and
        self.config.use_quantization and self.config.quantization_bits == 4 and
        self.config.metric == .cosine and self.config.split_algo == .kmeans and
        !self.config.experimental_emeans_leaf_splits and !self.config.prefer_key_local_leaf_splits and
        self.quantizer.ex_bits == 4 and
        !(options.defer_quantized_rebuild and shouldDeferQuantizedRebuildToBulkFinish(self, options));
}

// Decode only for k-means routing. Keep the original scoring origin and all
// code planes. Never put approximate coordinates in the exact vector store.
fn prepareSplitReuse(self: anytype, leaf: *const types.Node, options: hbc_runtime.BatchInsertOptions, matrix: []f32) !?hbc_runtime.QuantizedSet {
    if (!splitReuseEligible(self, leaf, options)) return null;
    var arena = std.heap.ArenaAllocator.init(self.alloc);
    defer arena.deinit();
    const tmp = arena.allocator();
    const batch = options.batch_vectors orelse return null;
    const prefix = try self.splitAppendPrefix(tmp, leaf) orelse return null;
    const n = prefix.member_ids.len;
    if (n == 0 or n >= leaf.members.len or !std.mem.eql(u64, prefix.member_ids, leaf.members[0..n])) return null;
    for (prefix.member_ids) |id| if (batch.get(id) != null) return null;
    const d: usize = self.config.dims;
    for (leaf.members[n..], n..) |id, i| {
        const source = batch.get(id) orelse return null;
        if (source.len != d) return null;
        _ = self.transformVector(source, matrix[i * d ..][0..d]);
    }
    if (prefix.quantized != .rabit or prefix.quantized.rabit.ex_bits != 4) return null;
    validateQuantizedSet(self, &prefix.quantized, n) catch return null;
    const codec = try @import("antfly_vector").rabitq_ex.Codec.init(d, 4, .cosine);
    const row = try tmp.alloc(u8, codec.rowBytes());
    if (!decodeSplitRows(codec, &prefix.quantized.rabit, row, matrix, d, 0, n)) return null;
    var result = try prefix.quantized.clone(self.alloc);
    errdefer result.deinit(self.alloc);
    try self.quantizer.quantizeWithSet(&result.rabit, matrix[n * d ..], leaf.members.len - n);
    try validateQuantizedSet(self, &result, leaf.members.len);
    var decoded = n;
    if (builtin.is_test and @hasDecl(childType(@TypeOf(self)), "splitDiagnosticMode")) {
        if (try self.splitDiagnosticMode() == .uniform_route) {
            decoded = leaf.members.len;
            if (!decodeSplitRows(codec, &result.rabit, row, matrix, d, n, decoded)) return error.InvalidSplitDiagnostic;
            std.debug.print("split_diagnostic uniform_route\n", .{});
        }
    }
    if (builtin.is_test) std.debug.print("split_reuse members={} decoded={} exact_suffix={}\n", .{ leaf.members.len, decoded, leaf.members.len - decoded });
    return result;
}

fn decodeSplitRows(codec: @import("antfly_vector").rabitq_ex.Codec, codes: *const proto.RaBitQuantizedVectorSet, row: []u8, matrix: []f32, d: usize, start: usize, end: usize) bool {
    for (start..end) |i| {
        @memcpy(row[0..codec.codeBytes()], codes.exCode(i));
        for ([_]f32{ codes.centroid_distances[i], codes.ex_factors[2 * i], codes.ex_factors[2 * i + 1], codes.centroid_dot_products[i] }, 0..) |x, j|
            std.mem.writeInt(u32, row[codec.codeBytes() + j * 4 ..][0..4], @bitCast(x), .little);
        const out = matrix[i * d ..][0..d];
        codec.decode(codes.centroid, row, out);
        const norm = vec.normalize(out);
        if (!(norm > 0) or !std.math.isFinite(norm)) return false;
    }
    return true;
}

/// Every child member was in the pre-split cap. A lower cosine-distance
/// bound from the child's antipode gives an upper bound from the child,
/// since d(-c,x) + d(c,x) = 2. No reconstruction error enters the bound.
fn inheritedCosineRadius(parent: []const f32, radius: f32, child: []const f32) f32 {
    const diameter = conservativeCosineRadius(2);
    if (parent.len == 0 or parent.len != child.len or !std.math.isFinite(radius) or radius < 0 or radius >= 2) return diameter;
    var pp: f64 = 0;
    var cc: f64 = 0;
    var pc: f64 = 0;
    for (parent, child) |p, c| {
        pp += @as(f64, p) * p;
        cc += @as(f64, c) * c;
        pc += @as(f64, p) * c;
    }
    if (!(pp > 0 and cc > 0) or !std.math.isFinite(pp) or !std.math.isFinite(cc) or !std.math.isFinite(pc)) return diameter;
    // Avoid angular rounding slack when the center did not move.
    if (std.mem.eql(f32, parent, child)) return radius;
    const antipode_distance: f32 = @floatCast(1 + pc / @sqrt(pp * cc));
    const lower = posting.cosineAngularLowerBound(antipode_distance, radius) orelse return diameter;
    return conservativeCosineRadius(@floatCast(@sqrt(@max(0, 4 - 2 * @as(f64, lower)))));
}

fn saveReusedSplitChild(self: anytype, txn: anytype, node: *types.Node, parent: *const types.Node, codes: *const hbc_runtime.QuantizedSet) !void {
    const members = parent.members;
    const rows = try self.alloc.alloc(usize, node.members.len);
    defer self.alloc.free(rows);
    var cursor: usize = 0;
    for (node.members, rows) |id, *row| {
        while (cursor < members.len and members[cursor] != id) cursor += 1;
        if (cursor == members.len) return error.InvalidPostingRows;
        row.* = cursor;
        cursor += 1;
    }
    var child = try codes.selectRows(self.alloc, rows);
    defer child.deinit(self.alloc);
    node.covering_radius = inheritedCosineRadius(parent.centroid, parent.covering_radius, node.centroid);
    if (builtin.is_test) std.debug.print("split_cap parent={d:.6} child={d:.6}\n", .{ parent.covering_radius, node.covering_radius });
    try savePackedNodeValue(self, txn, node);
    try saveQuantized(self, txn, node.id, &child, nowNsU64Fixed, elapsedSinceU64Fixed);
    clearDeferredQuantizedNode(self, node.id);
    try self.cacheNode(node);
    try saveNodeSplitRange(self, txn, node, isNotFoundGeneric);
}

// Reconstructed rows can move an entire repeated group across a partition
// boundary. Count surplus codes at this leaf's common scoring origin. Even
// identical codes are only a signal to load originals, never proof that two
// vectors (or two documents) are interchangeable.
fn repetitiveSplitCodes(alloc: std.mem.Allocator, codes: *const proto.RaBitQuantizedVectorSet) bool {
    const n = codes.getCount();
    const threshold = std.math.divCeil(usize, n, 6) catch unreachable;
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    defer seen.deinit(alloc);
    // Bound optional classification scratch even for oversized leaves.
    if (n > 8192) return true;
    seen.ensureTotalCapacity(alloc, @intCast(n)) catch return true;
    for (0..n) |i| {
        _ = seen.getOrPutAssumeCapacity(codes.exCode(i));
        if (i + 1 - seen.count() >= threshold) return true;
        if (n - seen.count() < threshold) return false;
    }
    return false;
}

// Only used to construct a routing matrix. Equal encoded rows cannot prove
// float32 equality, authorize another document or substitute its scoring row.
const SplitRowContext = struct {
    set: *const proto.RaBitQuantizedVectorSet,

    pub fn hash(ctx: @This(), i: usize) u64 {
        // Repeated extended codes trigger the guard. Mixing the other
        // columns avoids a long collision chain for distinct residuals.
        const s = ctx.set;
        var h = std.hash.Wyhash.init(s.code_counts[i]);
        h.update(s.exCode(i));
        h.update(std.mem.sliceAsBytes(s.codes.atConst(i)));
        h.update(std.mem.sliceAsBytes(s.ex_factors[i * 2 ..][0..2]));
        for ([_][]const f32{ s.centroid_distances, s.centroid_dot_products, s.quantized_dot_products }) |column| {
            h.update(std.mem.asBytes(&column[i]));
        }
        return h.final();
    }

    pub fn eql(ctx: @This(), i: usize, j: usize) bool {
        const s = ctx.set;
        if (s.code_counts[i] != s.code_counts[j]) return false;
        for ([_][]const f32{ s.centroid_distances, s.centroid_dot_products, s.quantized_dot_products }) |column| {
            if (@as(u32, @bitCast(column[i])) != @as(u32, @bitCast(column[j]))) return false;
        }
        return std.mem.eql(u8, std.mem.sliceAsBytes(s.ex_factors[i * 2 ..][0..2]), std.mem.sliceAsBytes(s.ex_factors[j * 2 ..][0..2])) and
            std.mem.eql(u64, s.codes.atConst(i), s.codes.atConst(j)) and
            std.mem.eql(u8, s.exCode(i), s.exCode(j));
    }
};

// prepareSplitReuse proves the old prefix and the exact batch suffix.
// First reserve suffix representatives so they need no read. Assign every
// other representative a compact slot at or before its first prefix member.
fn planMatchingRows(alloc: std.mem.Allocator, codes: *const proto.RaBitQuantizedVectorSet, ids: []const u64, slots: []usize, requested: []u64) !struct { groups: usize, reads: usize } {
    const prefix = slots.len;
    const ctx = SplitRowContext{ .set = codes };
    var map: std.HashMapUnmanaged(usize, usize, SplitRowContext, 80) = .empty;
    defer map.deinit(alloc);
    try map.ensureTotalCapacityContext(alloc, @intCast(ids.len), ctx);
    for (prefix..ids.len) |i| {
        const item = map.getOrPutAssumeCapacityContext(i, ctx);
        if (!item.found_existing) item.value_ptr.* = i;
    }
    var reads: usize = 0;
    for (slots, 0..) |*slot, i| {
        const item = map.getOrPutAssumeCapacityContext(i, ctx);
        if (!item.found_existing) {
            requested[reads] = ids[i];
            item.value_ptr.* = reads;
            reads += 1;
        }
        slot.* = item.value_ptr.*;
    }
    return .{ .groups = map.count(), .reads = reads };
}

fn scatterMatchingRows(matrix: []f32, dims: usize, slots: []const usize) void {
    var end = slots.len;
    while (end > 0) {
        end -= 1;
        const src = slots[end];
        std.debug.assert(src <= end or src >= slots.len);
        if (src != end) @memcpy(matrix[end * dims ..][0..dims], matrix[src * dims ..][0..dims]);
    }
}

const SplitRowPlan = struct {
    slots: []usize,
    selected: []u64,
    groups: usize,
    reads: usize,

    fn deinit(self: @This(), alloc: std.mem.Allocator) void {
        alloc.free(self.selected);
        alloc.free(self.slots);
    }

    // All optional allocations precede the first load or matrix change.
    // A declined plan can safely fall back to the existing exact guard.
    fn init(alloc: std.mem.Allocator, codes: *const proto.RaBitQuantizedVectorSet, ids: []const u64, prefix: usize) ?@This() {
        if (ids.len > 8192 or prefix == 0 or prefix >= ids.len) return null;
        const slots = alloc.alloc(usize, prefix) catch return null;
        const selected = alloc.alloc(u64, prefix) catch {
            alloc.free(slots);
            return null;
        };
        const result = planMatchingRows(alloc, codes, ids, slots, selected) catch {
            alloc.free(selected);
            alloc.free(slots);
            return null;
        };
        return .{ .slots = slots, .selected = selected, .groups = result.groups, .reads = result.reads };
    }
};

fn matchingRowsExperiment(self: anytype, txn: anytype, options: hbc_runtime.BatchInsertOptions, ids: []const u64, matrix: []f32, codes: *const proto.RaBitQuantizedVectorSet) !void {
    const batch = options.batch_vectors orelse return error.InvalidSplitDiagnostic;
    var prefix = ids.len;
    while (prefix > 0 and batch.get(ids[prefix - 1]) != null) prefix -= 1;
    if (prefix == 0 or prefix == ids.len) return error.InvalidSplitDiagnostic;
    const guarded = repetitiveSplitCodes(self.alloc, codes);
    var groups = ids.len;
    var reads: usize = 0;
    if (guarded) {
        const plan = SplitRowPlan.init(self.alloc, codes, ids, prefix) orelse {
            // A fallback is valid for serving, but must fail a benchmark
            // claiming complete representative coverage.
            try loadTransformedVectorIdsIntoMatrix(self, txn, ids, matrix, options);
            std.debug.print("split_exact_routing members={}\nsplit_diagnostic matching_rows_fallback\n", .{ids.len});
            return;
        };
        defer plan.deinit(self.alloc);
        groups = plan.groups;
        reads = plan.reads;
        if (reads > 0) try loadTransformedVectorIdsIntoMatrix(self, txn, plan.selected[0..reads], matrix[0 .. reads * self.config.dims], options);
        scatterMatchingRows(matrix, self.config.dims, plan.slots);
        // Diagnostic only. Equal quantized rows can still have different
        // original coordinates. Load all originals through the same pinned
        // read view, independently of the representative plan.
        if (self.verifySplitRoutingMatrix()) {
            const exact = try self.alloc.alloc(f32, matrix.len);
            defer self.alloc.free(exact);
            try loadTransformedVectorIdsIntoMatrix(self, txn, ids, exact, options);
            const dims = self.config.dims;
            var mismatches: usize = 0;
            for (0..ids.len) |row| {
                const start = row * dims;
                if (!std.mem.eql(u8, std.mem.sliceAsBytes(matrix[start..][0..dims]), std.mem.sliceAsBytes(exact[start..][0..dims]))) mismatches += 1;
            }
            std.debug.print("split_routing_check members={} mismatches={}\n", .{ ids.len, mismatches });
            if (mismatches != 0) return error.ChangedExactSplitRouting;
        }
    }
    std.debug.print("split_matching members={} guarded={} groups={} prefix={} requested={}\nsplit_diagnostic matching_rows\n", .{ ids.len, guarded, groups, prefix, reads });
}

test "four bit split matching rows reuse batch and preserve independent equal-code rows" {
    var center: [16]f32 = @splat(0);
    var counts: [7]u32 = @splat(0);
    var words = [_]u64{ 1, 2, 1, 2, 2, 2, 1 };
    var signs: [7]u64 = @splat(0);
    var scalars: [7]f32 = @splat(1);
    var factors: [14]f32 = @splat(1);
    factors[7] = 2;
    signs[5] = 1;
    const set = proto.RaBitQuantizedVectorSet{ .centroid = &center, .code_counts = &counts, .codes = .{ .width = 1, .count = 7, .data = &signs }, .centroid_distances = &scalars, .quantized_dot_products = &scalars, .centroid_dot_products = &scalars, .ex_bits = 4, .ex_codes = &words, .ex_factors = &factors };
    const ids = [_]u64{ 1, 2, 3, 4, 5, 6, 7 };
    for (0..3) |fail_at| {
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_at });
        try std.testing.expect(SplitRowPlan.init(failing.allocator(), &set, &ids, 6) == null);
        try std.testing.expect(failing.has_induced_failure);
    }
    try std.testing.expect(SplitRowPlan.init(std.testing.allocator, &set, &ids, 0) == null);
    try std.testing.expect(SplitRowPlan.init(std.testing.allocator, &set, &ids, ids.len) == null);
    const oversized: [8193]u64 = undefined;
    try std.testing.expect(SplitRowPlan.init(std.testing.allocator, &set, &oversized, 6) == null);
    // Force every row into the same bucket. A hash alone must never
    // substitute a vector with different sign words or refinement factors.
    const Collision = struct {
        ctx: SplitRowContext,
        pub fn hash(_: @This(), _: usize) u64 {
            return 0;
        }
        pub fn eql(c: @This(), a: usize, b: usize) bool {
            return c.ctx.eql(a, b);
        }
    };
    const collision = Collision{ .ctx = .{ .set = &set } };
    var map: std.HashMapUnmanaged(usize, void, Collision, 80) = .empty;
    defer map.deinit(std.testing.allocator);
    for (0..ids.len) |i| try map.putContext(std.testing.allocator, i, {}, collision);
    try std.testing.expectEqual(4, map.count());
    const bounded = SplitRowPlan.init(std.testing.allocator, &set, &ids, 6) orelse return error.MissingSplitPlan;
    defer bounded.deinit(std.testing.allocator);
    try std.testing.expectEqualSlices(u64, &.{ 2, 4, 6 }, bounded.selected[0..bounded.reads]);
    var slots: [6]usize = undefined;
    var requested: [6]u64 = undefined;
    const plan = try planMatchingRows(std.testing.allocator, &set, &.{ 1, 2, 3, 4, 5, 6, 7 }, &slots, &requested);
    try std.testing.expectEqual(4, plan.groups);
    try std.testing.expectEqualSlices(u64, &.{ 2, 4, 6 }, requested[0..plan.reads]);
    var rows = [_]f32{ 2, 4, 6, 0, 0, 0, 7 };
    scatterMatchingRows(&rows, 1, &slots);
    try std.testing.expectEqualSlices(f32, &.{ 7, 2, 7, 4, 2, 6, 7 }, &rows);
    @memset(&words, 1);
    @memset(&signs, 0);
    @memset(&factors, 1);
    const all_new = try planMatchingRows(std.testing.allocator, &set, &.{ 1, 2, 3, 4, 5, 6, 7 }, &slots, &requested);
    try std.testing.expectEqual(0, all_new.reads);
    scatterMatchingRows(&rows, 1, &slots);
    try std.testing.expectEqualSlices(f32, &@as([7]f32, @splat(7)), &rows);
}

// Diagnostic only. Matching quantized rows are proxy locations for
// partitioning. Never use them to infer exact payload identity or visibility.
fn splitRouteExperiment(self: anytype, txn: anytype, options: hbc_runtime.BatchInsertOptions, ids: []const u64, matrix: []f32, codes: *const proto.RaBitQuantizedVectorSet, mode: anytype) !void {
    var arena = std.heap.ArenaAllocator.init(self.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const batch = options.batch_vectors orelse return error.InvalidSplitDiagnostic;
    const dims = self.config.dims;
    const representatives = try a.alloc(usize, ids.len);
    const sources = try a.alloc(usize, ids.len);
    var groups: std.StringHashMapUnmanaged(usize) = .empty;
    var n: usize = 0;
    var prefix: usize = 0;
    for (ids, 0..) |id, i| {
        const key = codes.exCode(i);
        const entry = try groups.getOrPut(a, key);
        if (!entry.found_existing) {
            entry.value_ptr.* = n;
            sources[n] = i;
            n += 1;
        }
        const group = entry.value_ptr.*;
        representatives[i] = group;
        if (batch.get(id) != null) {
            sources[group] = i;
        } else prefix += 1;
    }
    var reads: usize = 0;
    if (mode == .batch_route) {
        for (representatives, 0..) |g, i| {
            const j = sources[g];
            if (i != j and batch.get(ids[j]) != null and batch.get(ids[i]) == null)
                @memcpy(matrix[i * dims ..][0..dims], matrix[j * dims ..][0..dims]);
        }
    } else if (mode == .all_groups or (ids.len - n) * 4 >= ids.len) {
        if (mode == .guard_route) {
            try loadTransformedVectorIdsIntoMatrix(self, txn, ids, matrix, options);
            reads = prefix;
        } else {
            const selected = try a.alloc(u64, n);
            for (selected, sources[0..n]) |*id, j| {
                id.* = ids[j];
                if (batch.get(id.*) == null) reads += 1;
            }
            const rows = try a.alloc(f32, n * dims);
            try loadTransformedVectorIdsIntoMatrix(self, txn, selected, rows, options);
            for (representatives, 0..) |g, i| {
                if (batch.get(ids[i]) == null) @memcpy(matrix[i * dims ..][0..dims], rows[g * dims ..][0..dims]);
            }
        }
    }
    std.debug.print("split_route_budget members={} groups={} prefix={} requested={}\nsplit_diagnostic {s}\n", .{ ids.len, n, prefix, reads, @tagName(mode) });
}

// The tentative partition estimates which reconstructed vectors are
// closest to its decision boundary. Fetch a bounded subset, then let the
// ordinary splitter run with the original random stream and scoring codes.
fn refineSplitBoundary(self: anytype, txn: anytype, options: hbc_runtime.BatchInsertOptions, ids: []const u64, matrix: []f32, percentage: usize) !void {
    const batch = options.batch_vectors orelse return;
    const dims: usize = self.config.dims;
    const Candidate = struct {
        index: usize,
        gap: f32,
        fn less(_: void, a: @This(), b: @This()) bool {
            return if (a.gap == b.gap) a.index < b.index else a.gap < b.gap;
        }
    };
    var eligible: usize = 0;
    for (ids) |id| if (batch.get(id) == null) {
        eligible += 1;
    };
    if (eligible == 0) return;
    const limit = @min(eligible, (eligible * percentage + 99) / 100);
    if (limit == eligible) return loadTransformedVectorIdsIntoMatrix(self, txn, ids, matrix, options);
    const candidates = try self.alloc.alloc(Candidate, eligible);
    defer self.alloc.free(candidates);
    {
        const prior = self.rng;
        defer self.rng = prior;
        const trial = try self.splitVectorSet(&.{ .dims = dims, .count = ids.len, .data = matrix }, ids);
        defer {
            self.alloc.free(trial.c1);
            self.alloc.free(trial.c2);
            self.alloc.free(trial.g1);
            self.alloc.free(trial.g2);
        }
        var n: usize = 0;
        for (ids, 0..) |id, i| {
            if (batch.get(id) != null) continue;
            const v = matrix[i * dims ..][0..dims];
            const gap = @abs(vec.distance(v, trial.c1, .cosine) - vec.distance(v, trial.c2, .cosine));
            candidates[n] = .{ .index = i, .gap = if (std.math.isFinite(gap)) gap else 0 };
            n += 1;
        }
    }
    std.mem.sortUnstable(Candidate, candidates, {}, Candidate.less);
    // Bound simultaneous temporary exact rows even for oversized leaves.
    var selected: [32]u64 = undefined;
    const rows = try self.alloc.alloc(f32, @min(limit, selected.len) * dims);
    defer self.alloc.free(rows);
    var start: usize = 0;
    while (start < limit) {
        const end = @min(start + selected.len, limit);
        for (candidates[start..end], 0..) |item, i| selected[i] = ids[item.index];
        try loadTransformedVectorIdsIntoMatrix(self, txn, selected[0 .. end - start], rows, options);
        for (candidates[start..end], 0..) |item, i| @memcpy(matrix[item.index * dims ..][0..dims], rows[i * dims ..][0..dims]);
        start = end;
    }
}

pub fn splitLeafWithOptions(
    self: anytype,
    txn: anytype,
    leaf: *const types.Node,
    options: anytype,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !void {
    try self.bindTxnLike(txn);
    const start = now_fn();
    const was_nonroot = leaf.parent != 0;
    defer {
        self.write_profile.split_leaf_ns += elapsed_fn(start);
        self.write_profile.split_leaf_calls += 1;
    }
    const dims = self.config.dims;
    const count = leaf.members.len;
    self.write_profile.split_leaf_input_members_total += @intCast(count);
    if (count > self.config.leaf_size) {
        self.write_profile.split_leaf_input_overflow_members_total += @as(u64, @intCast(count - self.config.leaf_size));
    }

    if (shouldBulkRebuildOversizedLeaf(self, leaf, options)) {
        try rebuildOversizedLeafAsSubtree(self, txn, leaf, options, now_fn, elapsed_fn);
        self.write_profile.nonroot_split_leaf_calls += @intFromBool(was_nonroot);
        return;
    }

    const matrix_floats = std.math.mul(usize, count, dims) catch return error.BufferTooSmall;
    const matrix_bytes = std.math.mul(usize, matrix_floats, @sizeOf(f32)) catch return error.BufferTooSmall;
    addApplyWorkspaceBytes(self, @intCast(matrix_bytes));
    defer releaseApplyWorkspaceBytes(self, @intCast(matrix_bytes));

    const vec_data = try self.alloc.alloc(f32, matrix_floats);
    defer self.alloc.free(vec_data);
    const auditing = comptime builtin.is_test and @hasDecl(childType(@TypeOf(self)), "traceSplitCodes");
    if (auditing) self.beginSplitAudit();
    defer if (auditing) self.endSplitAudit();
    const vector_load_start = now_fn();
    const can_reuse = comptime @hasDecl(childType(@TypeOf(self)), "splitAppendPrefix") and @TypeOf(options) == hbc_runtime.BatchInsertOptions;
    var reused = if (can_reuse) try prepareSplitReuse(self, leaf, options, vec_data) else @as(?hbc_runtime.QuantizedSet, null);
    defer if (reused) |*set| set.deinit(self.alloc);
    if (builtin.is_test and can_reuse) self.recordSplitExperiment(options, count, reused != null);
    // Test-only controls isolate the matrix used to choose members from
    // the payload and radius published for each child. Both pay exact I/O.
    const diagnostic = if (builtin.is_test and can_reuse) try self.splitDiagnosticMode() else .normal;
    if (can_reuse and reused != null and diagnostic == .normal and repetitiveSplitCodes(self.alloc, &reused.?.rabit)) {
        // Keep the validated scoring columns. Restore the routing matrix
        // through the same workspace and batch lookup as an exact split.
        try loadTransformedVectorIdsIntoMatrix(self, txn, leaf.members, vec_data, options);
        if (builtin.is_test) std.debug.print("split_exact_routing members={}\n", .{count});
    } else if (can_reuse and reused != null and diagnostic == .normal and @hasDecl(childType(@TypeOf(self)), "splitRefinementPercent")) {
        const pct = self.splitRefinementPercent();
        if (pct > 0) try refineSplitBoundary(self, txn, options, leaf.members, vec_data, pct);
    }
    if (builtin.is_test and can_reuse and reused != null) switch (diagnostic) {
        .matching_rows => try matchingRowsExperiment(self, txn, options, leaf.members, vec_data, &reused.?.rabit),
        .unguarded_route => std.debug.print("split_diagnostic unguarded_route\n", .{}),
        .batch_route, .guard_route, .representative_route, .all_groups => try splitRouteExperiment(self, txn, options, leaf.members, vec_data, &reused.?.rabit, diagnostic),
        else => {},
    };
    if (builtin.is_test and can_reuse and reused != null and diagnostic == .exact_route) {
        try loadTransformedVectorIdsIntoMatrix(self, txn, leaf.members, vec_data, options);
        std.debug.print("split_diagnostic exact_route\n", .{});
    }
    if (reused == null and !try copyExactSplitVectors(self, txn, leaf, vec_data, options)) {
        try loadTransformedVectorIdsIntoMatrix(self, txn, leaf.members, vec_data, options);
    }
    self.write_profile.split_leaf_vector_load_ns += elapsed_fn(vector_load_start);
    if (auditing) {
        try self.traceSplitCodes(txn, leaf, vec_data, "binary");
    }

    var vector_set = vec.Set{
        .dims = dims,
        .count = count,
        .data = vec_data,
    };

    const partition_start = now_fn();
    var split = if (self.config.experimental_emeans_leaf_splits)
        try splitLeafVectorSetEmeans(self, &vector_set, leaf.members)
    else
        try self.splitVectorSet(&vector_set, leaf.members);
    if (self.config.prefer_key_local_leaf_splits) {
        if (try self.maybeBuildKeyLocalLeafSplit(txn, leaf.members, &vector_set, &split)) |replacement| {
            self.alloc.free(split.c1);
            self.alloc.free(split.g1);
            self.alloc.free(split.c2);
            self.alloc.free(split.g2);
            split = replacement;
        }
    }
    self.write_profile.split_leaf_partition_ns += elapsed_fn(partition_start);
    const partition_workspace_bytes =
        @as(u64, @intCast((split.c1.len + split.c2.len) * @sizeOf(f32))) +
        @as(u64, @intCast((split.g1.len + split.g2.len) * @sizeOf(u64)));
    addApplyWorkspaceBytes(self, partition_workspace_bytes);
    defer {
        releaseApplyWorkspaceBytes(self, partition_workspace_bytes);
        self.alloc.free(split.c1);
        self.alloc.free(split.g1);
        self.alloc.free(split.c2);
        self.alloc.free(split.g2);
    }
    if (builtin.is_test and can_reuse and reused != null and diagnostic == .fresh_children) {
        // Keep the reconstructed partition but refresh the matrix before
        // deriving child codes and covering radii from its actual members.
        reused.?.deinit(self.alloc);
        reused = null;
        try loadTransformedVectorIdsIntoMatrix(self, txn, leaf.members, vec_data, options);
        std.debug.print("split_diagnostic fresh_children\n", .{});
    }

    const finalize_start = now_fn();
    const leaf_id = leaf.id;
    const leaf_parent = leaf.parent;
    const leaf_level = leaf.level;
    const splitting_root = leaf_parent == 0 and leaf_id == self.metadata.root_node;

    const left_id = leaf_id;
    var left_node = types.Node{
        .id = left_id,
        .is_leaf = true,
        .level = leaf_level,
        .parent = leaf_parent,
        .centroid = split.c1,
        .children = &.{},
        .members = split.g1,
    };
    split.c1 = &.{};
    split.g1 = &.{};
    defer left_node.deinit(self.alloc);

    const right_id = self.nextNodeId();
    var right_node = types.Node{
        .id = right_id,
        .is_leaf = true,
        .level = leaf_level,
        .parent = leaf_parent,
        .centroid = split.c2,
        .children = &.{},
        .members = split.g2,
    };
    split.c2 = &.{};
    split.g2 = &.{};
    defer right_node.deinit(self.alloc);

    const publish_known_quantized_now = !(deferQuantizedRebuild(options) and shouldDeferQuantizedRebuildToBulkFinish(self, options));
    var left_vectors: []f32 = &.{};
    defer if (left_vectors.len > 0) self.alloc.free(left_vectors);
    var right_vectors: []f32 = &.{};
    defer if (right_vectors.len > 0) self.alloc.free(right_vectors);
    if (reused == null and (publish_known_quantized_now or self.config.metric != .inner_product)) {
        left_vectors = try copyNodeMemberVectorsFromSource(self, &left_node, leaf.members, vec_data);
        right_vectors = try copyNodeMemberVectorsFromSource(self, &right_node, leaf.members, vec_data);
    }
    if (reused == null and self.config.metric != .inner_product) {
        left_node.covering_radius = coveringRadiusForMatrix(self.config.metric, left_node.centroid, left_vectors, left_node.members.len);
        right_node.covering_radius = coveringRadiusForMatrix(self.config.metric, right_node.centroid, right_vectors, right_node.members.len);
    }

    // Deferred splits can leave a dirty posting at the original leaf ID.
    // Commit the same clean revision to the cache and disk with both eager
    // payloads, whether they were freshly encoded or selected from the base.
    if (publish_known_quantized_now and self.config.use_quantization and self.config.quantization_bits == 4 and self.config.metric == .cosine) {
        for ([_]*types.Node{ &left_node, &right_node }) |child| {
            child.posting_state = leaf.posting_state;
            posting.PostingStore.noteCentroidRefreshed(child);
            posting.PostingStore.notePayloadRefreshed(child);
            try posting.PostingStore.saveState(self, txn, child.id, child.posting_state);
        }
    }

    if (splitting_root) {
        const new_root_id = self.nextNodeId();
        const root_centroid = try self.alloc.dupe(f32, left_node.centroid);
        defer self.alloc.free(root_centroid);
        vec.add(root_centroid, right_node.centroid);
        vec.scale(0.5, root_centroid);
        normalizeCentroidForMetric(self, root_centroid);

        left_node.parent = new_root_id;
        left_node.level = leaf_level + 1;
        right_node.parent = new_root_id;
        right_node.level = leaf_level + 1;

        if (publish_known_quantized_now) {
            try saveLeafNodeWithKnownVectors(self, txn, &left_node, left_vectors, now_fn, elapsed_fn);
            try saveLeafNodeWithKnownVectors(self, txn, &right_node, right_vectors, now_fn, elapsed_fn);
        } else {
            try saveNodeWithOptions(self, txn, &left_node, options, now_fn, elapsed_fn);
            try saveNodeWithOptions(self, txn, &right_node, options, now_fn, elapsed_fn);
        }

        const root_children = try self.alloc.alloc(u64, 2);
        defer self.alloc.free(root_children);
        root_children[0] = left_id;
        root_children[1] = right_id;

        var new_root = types.Node{
            .id = new_root_id,
            .is_leaf = false,
            .level = leaf_level,
            .parent = 0,
            .centroid = try self.alloc.dupe(f32, root_centroid),
            .children = try self.alloc.dupe(u64, root_children),
            .members = &.{},
        };
        defer new_root.deinit(self.alloc);
        new_root.covering_radius = try computeInternalCoveringRadius(self, txn, &new_root);
        try saveNodeWithOptions(self, txn, &new_root, options, now_fn, elapsed_fn);
        self.metadata.root_node = new_root_id;

        for (right_node.members) |vid| try self.putVecLeaf(txn, vid, right_id);
    } else if (leaf_parent != 0) {
        if (can_reuse and reused != null) {
            try saveReusedSplitChild(self, txn, &left_node, leaf, &reused.?);
            try saveReusedSplitChild(self, txn, &right_node, leaf, &reused.?);
        } else if (publish_known_quantized_now) {
            try saveLeafNodeWithKnownVectors(self, txn, &left_node, left_vectors, now_fn, elapsed_fn);
            try saveLeafNodeWithKnownVectors(self, txn, &right_node, right_vectors, now_fn, elapsed_fn);
        } else {
            try self.saveNodeWithOptionsMode(txn, &left_node, options, false);
            try saveNodeWithOptions(self, txn, &right_node, options, now_fn, elapsed_fn);
        }

        for (right_node.members) |vid| try self.putVecLeaf(txn, vid, right_id);

        var parent = try loadNode(self, txn, leaf_parent);
        defer parent.deinit(self.alloc);
        try parent.ensureUnbacked(self.alloc);
        const previous_child_count = parent.children.len;

        var new_children = try self.alloc.alloc(u64, parent.children.len + 1);
        var wi: usize = 0;
        for (parent.children) |c| {
            new_children[wi] = c;
            wi += 1;
        }
        new_children[wi] = right_id;
        self.alloc.free(parent.children);
        parent.children = new_children;
        try updateInternalCentroidForLeafSplit(self, &parent, leaf.centroid, left_node.centroid, right_node.centroid, previous_child_count);
        try self.saveNodeWithOptionsMode(txn, &parent, options, false);

        if (parent.children.len > self.config.branching_factor) {
            try splitInternalWithOptions(self, txn, &parent, options, now_fn, elapsed_fn);
        }
    }
    self.write_profile.split_leaf_finalize_ns += elapsed_fn(finalize_start);
    self.write_profile.nonroot_split_leaf_calls += @intFromBool(was_nonroot);
}

pub fn rebuildOversizedLeafKmeansWithOptions(
    self: anytype,
    txn: anytype,
    leaf: *const types.Node,
    options: anytype,
    now_fn: fn () i128,
    elapsed_fn: fn (i128) u64,
) !bool {
    try self.bindTxnLike(txn);
    if (!leaf.is_leaf) return false;
    if (leaf.members.len <= self.config.leaf_size) return false;
    if (self.config.prefer_key_local_leaf_splits) return false;

    const leaf_size = @max(@as(usize, 1), self.config.leaf_size);
    const replacement_count = std.math.divCeil(usize, leaf.members.len, leaf_size) catch unreachable;
    if (replacement_count < 3) return false;

    const start = now_fn();
    const was_nonroot = leaf.parent != 0;
    defer {
        self.write_profile.split_leaf_ns += elapsed_fn(start);
        self.write_profile.split_leaf_calls += 1;
    }
    self.write_profile.split_leaf_input_members_total += @intCast(leaf.members.len);
    self.write_profile.split_leaf_input_overflow_members_total += @as(u64, @intCast(leaf.members.len - leaf_size));

    const dims: usize = @intCast(self.config.dims);
    const dense_vectors = try self.alloc.alloc(f32, leaf.members.len * dims);
    defer self.alloc.free(dense_vectors);
    const points = try self.alloc.alloc(kmeans.Point, leaf.members.len);
    defer self.alloc.free(points);
    const inputs = try self.alloc.alloc(bulk_build.PreparedBulkBuildInput, leaf.members.len);
    defer self.alloc.free(inputs);
    const auditing = comptime builtin.is_test and @hasDecl(childType(@TypeOf(self)), "traceSplitCodes");
    if (auditing) self.beginSplitAudit();
    defer if (auditing) self.endSplitAudit();
    const vector_load_start = now_fn();
    if (!try copyExactSplitVectors(self, txn, leaf, dense_vectors, options)) {
        // Bound temporary lookup and raw-vector storage for large rebuilds.
        // The output matrix retains leaf order across the batch boundaries.
        var first: usize = 0;
        while (first < leaf.members.len) {
            const end = first + @min(128, leaf.members.len - first);
            try loadTransformedVectorIdsIntoMatrix(self, txn, leaf.members[first..end], dense_vectors[first * dims .. end * dims], options);
            first = end;
        }
    }
    for (leaf.members, 0..) |member_id, i| {
        const vector_slot = dense_vectors[i * dims ..][0..dims];
        points[i] = .{
            .stable_id = member_id,
            .vector = vector_slot,
            .weight = 1,
        };
        inputs[i] = .{
            .vector_id = member_id,
            .vector = vector_slot,
            .transformed = vector_slot,
            .metadata = "",
        };
    }
    self.write_profile.split_leaf_vector_load_ns += elapsed_fn(vector_load_start);
    if (auditing) {
        try self.traceSplitCodes(txn, leaf, dense_vectors, "kmeans");
    }

    const assignments = try self.alloc.alloc(usize, leaf.members.len);
    defer self.alloc.free(assignments);
    const distances = try self.alloc.alloc(f32, leaf.members.len);
    defer self.alloc.free(distances);
    const counts = try self.alloc.alloc(usize, replacement_count);
    defer self.alloc.free(counts);
    const centroids = try self.alloc.alloc(f32, replacement_count * dims);
    defer self.alloc.free(centroids);
    const next_centroids = try self.alloc.alloc(f32, replacement_count * dims);
    defer self.alloc.free(next_centroids);
    const entries = try self.alloc.alloc(kmeans.Entry, leaf.members.len);
    defer self.alloc.free(entries);

    const partition_start = now_fn();
    const stats = try kmeans.run(.{
        .dims = dims,
        .metric = self.config.metric,
        .max_iter = self.config.kmeans_max_iter,
        .backend = self.config.kmeans_backend,
        .update_strategy = self.config.kmeans_update_strategy,
        .dense_vectors = dense_vectors,
    }, points, self.rng.intN(leaf.members.len), centroids, next_centroids, assignments, distances, counts, entries);
    recordKmeansRunStats(self, stats);
    self.write_profile.split_leaf_partition_ns += elapsed_fn(partition_start);

    const finalize_start = now_fn();
    var replacement_ids = std.ArrayListUnmanaged(u64).empty;
    defer replacement_ids.deinit(self.alloc);
    try replacement_ids.ensureTotalCapacity(self.alloc, replacement_count);

    const splitting_root = leaf.parent == 0 and leaf.id == self.metadata.root_node;
    const new_root_id = if (splitting_root) self.nextNodeId() else 0;
    const replacement_parent = if (splitting_root) new_root_id else leaf.parent;
    const replacement_level = if (splitting_root) leaf.level + 1 else leaf.level;
    const publish_known_quantized_now = !(deferQuantizedRebuild(options) and shouldDeferQuantizedRebuildToBulkFinish(self, options));
    var first_replacement = true;

    var cluster_start: usize = 0;
    while (cluster_start < entries.len) {
        const cluster = entries[cluster_start].cluster;
        var cluster_end = cluster_start + 1;
        while (cluster_end < entries.len and entries[cluster_end].cluster == cluster) : (cluster_end += 1) {}

        const cluster_len = cluster_end - cluster_start;
        const leaf_groups = try bulk_build.planBalancedGroupSizes(self.alloc, cluster_len, leaf_size);
        errdefer self.alloc.free(leaf_groups);

        var entry_cursor = cluster_start;
        for (leaf_groups) |group_size| {
            const node_id = if (first_replacement) leaf.id else self.nextNodeId();
            first_replacement = false;
            try replacement_ids.append(self.alloc, node_id);

            const centroid = try self.alloc.alloc(f32, dims);
            errdefer self.alloc.free(centroid);
            @memset(centroid, 0);

            var members = try self.alloc.alloc(u64, group_size);
            errdefer self.alloc.free(members);
            var group_vectors = try self.alloc.alloc(f32, group_size * dims);
            defer self.alloc.free(group_vectors);

            for (0..group_size) |i| {
                const input = inputs[entries[entry_cursor + i].point_index];
                members[i] = input.vector_id;
                vec.add(centroid, input.transformed);
                @memcpy(group_vectors[i * dims ..][0..dims], input.transformed);
                try self.putVecLeaf(txn, input.vector_id, node_id);
            }
            vec.scale(1.0 / @as(f32, @floatFromInt(group_size)), centroid);
            normalizeCentroidForMetric(self, centroid);

            var node = types.Node{
                .id = node_id,
                .is_leaf = true,
                .level = replacement_level,
                .parent = replacement_parent,
                .centroid = centroid,
                .children = &.{},
                .members = members,
            };
            defer node.deinit(self.alloc);
            node.covering_radius = coveringRadiusForMatrix(
                self.config.metric,
                node.centroid,
                group_vectors,
                node.members.len,
            );
            if (publish_known_quantized_now) {
                try saveLeafNodeWithKnownVectors(self, txn, &node, group_vectors, now_fn, elapsed_fn);
            } else {
                try saveNodeWithOptions(self, txn, &node, options, now_fn, elapsed_fn);
            }

            entry_cursor += group_size;
        }
        self.alloc.free(leaf_groups);
        cluster_start = cluster_end;
    }

    if (splitting_root) {
        const child_ids = try self.alloc.dupe(u64, replacement_ids.items);
        errdefer self.alloc.free(child_ids);
        const centroid = try self.alloc.alloc(f32, dims);
        errdefer self.alloc.free(centroid);
        @memset(centroid, 0);
        for (inputs) |input| vec.add(centroid, input.transformed);
        vec.scale(1.0 / @as(f32, @floatFromInt(leaf.members.len)), centroid);
        normalizeCentroidForMetric(self, centroid);

        var root = types.Node{
            .id = new_root_id,
            .is_leaf = false,
            .level = leaf.level,
            .parent = 0,
            .centroid = centroid,
            .children = child_ids,
            .members = &.{},
        };
        defer root.deinit(self.alloc);
        root.covering_radius = try computeInternalCoveringRadius(self, txn, &root);
        try saveNodeWithOptions(self, txn, &root, options, now_fn, elapsed_fn);
        self.metadata.root_node = new_root_id;
    } else {
        var parent = try loadNode(self, txn, leaf.parent);
        defer parent.deinit(self.alloc);
        try parent.ensureUnbacked(self.alloc);

        const old_children = parent.children;
        const new_children = try self.alloc.alloc(u64, old_children.len + replacement_ids.items.len - 1);
        var wi: usize = 0;
        var replaced = false;
        for (old_children) |child_id| {
            if (child_id == leaf.id) {
                for (replacement_ids.items) |replacement_id| {
                    new_children[wi] = replacement_id;
                    wi += 1;
                }
                replaced = true;
            } else {
                new_children[wi] = child_id;
                wi += 1;
            }
        }
        if (!replaced) {
            self.alloc.free(new_children);
            return error.Corrupted;
        }
        self.alloc.free(parent.children);
        parent.children = new_children;
        try recomputeInternalCentroid(self, txn, &parent);
        try self.saveNodeWithOptionsMode(txn, &parent, options, false);

        if (parent.children.len > self.config.branching_factor) {
            try splitInternalWithOptions(self, txn, &parent, options, now_fn, elapsed_fn);
        }
    }
    self.write_profile.split_leaf_finalize_ns += elapsed_fn(finalize_start);
    self.write_profile.nonroot_split_leaf_calls += @intFromBool(was_nonroot);
    return true;
}

pub fn batchInsertWithMetadata(self: anytype, items: []const hbc_runtime.BatchInsertItem, now_fn: fn () u64, elapsed_fn: fn (u64) u64) !void {
    try batchInsertWithMetadataOptions(self, items, .{}, now_fn, elapsed_fn);
}

pub fn batchApply(
    self: anytype,
    writes: []const hbc_runtime.BatchInsertItem,
    deletes: []const u64,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !void {
    try batchApplyOptions(self, writes, deletes, .{}, now_fn, elapsed_fn);
}

pub fn batchApplyOptions(
    self: anytype,
    writes: []const hbc_runtime.BatchInsertItem,
    deletes: []const u64,
    options: hbc_runtime.BatchInsertOptions,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !void {
    if (writes.len == 0 and deletes.len == 0) return;
    if (writes.len == 0) {
        if (deletes.len == 1 and !options.defer_quantized_rebuild and !options.reuse_delete_vectors and !options.preserve_delete_rows) return self.delete(deletes[0]);

        const Index = comptime childType(@TypeOf(self));
        const publishing = try beginPublishSearchStateIfSupported(self);
        errdefer abortPublishSearchStateIfSupported(self, publishing);
        var batch = if (options.bulk_ingest and comptime @hasDecl(Index, "beginRuntimeBatchTxnOptions"))
            try self.beginRuntimeBatchTxnOptions(options)
        else
            try self.beginRuntimeBatchTxn();
        errdefer batch.abort();
        errdefer abortVectorCacheMutationsIfSupported(self);
        if (deletes.len == 1 and !options.defer_quantized_rebuild) {
            // Preserve the eager single-delete NotFound contract when the
            // reuse option prevents dispatch through self.delete above.
            try deleteTxnOptions(self, &batch, deletes[0], options);
        } else {
            try batchDeleteTxnOptions(self, &batch, deletes, options);
        }
        try finalizeWriteTxnOptions(self, &batch, options, now_fn, elapsed_fn);
        const commit_start = now_fn();
        try markPublishSearchStateCommittingIfSupported(self, publishing);
        try batch.commit();
        self.write_profile.insert_commit_ns += elapsed_fn(commit_start);
        try finishPublishSearchStateIfSupported(self, publishing);
        return;
    }
    if (deletes.len == 0) return batchInsertWithMetadataOptions(self, writes, options, now_fn, elapsed_fn);

    const Index = comptime childType(@TypeOf(self));
    const publishing = try beginPublishSearchStateIfSupported(self);
    errdefer abortPublishSearchStateIfSupported(self, publishing);
    var batch = if (options.bulk_ingest and comptime @hasDecl(Index, "beginRuntimeBatchTxnOptions"))
        try self.beginRuntimeBatchTxnOptions(options)
    else
        try self.beginRuntimeBatchTxn();
    errdefer batch.abort();
    errdefer abortVectorCacheMutationsIfSupported(self);

    var insert_options = options;
    insert_options.recompute_coalesced_centroids = true;
    // Replacement batches change membership before adding vectors back. Do
    // not repeatedly rewrite or append to quantized payloads whose centroid
    // and membership changed earlier in this transaction. Queue every source
    // and destination posting and rebuild each final payload once at commit.
    if (insert_options.defer_quantized_rebuild) {
        insert_options.suppress_quantized_payload_persist = true;
    }
    try batchDeleteTxnOptions(self, &batch, deletes, insert_options);

    const caller_assumed_absent = insert_options.assume_absent_ids;
    if (!insert_options.assume_absent_ids and
        try batchWritesAreUniqueAndCoveredByDeletes(self.alloc, writes, deletes))
    {
        insert_options.assume_absent_ids = true;
    }
    // A replacement is absent only because this transaction deleted it. Keep
    // the cheap per-item absent lookup, but do not bulk-route all replacements
    // against the pre-insert topology; sequential routing preserves materially
    // better ANN quality after large replacement batches.
    const grouped = if (writes.len > 1 and caller_assumed_absent and insert_options.coalesce_leaf_writes)
        try batchInsertAssumeAbsentGroupedTxnOptions(self, &batch, writes, insert_options, now_fn, elapsed_fn)
    else
        false;
    if (!grouped) try batchInsertWithMetadataTxnTimed(self, &batch, writes, insert_options, now_fn, elapsed_fn);
    try finalizeWriteTxnOptions(self, &batch, insert_options, now_fn, elapsed_fn);
    const commit_start = now_fn();
    try markPublishSearchStateCommittingIfSupported(self, publishing);
    try batch.commit();
    self.write_profile.insert_commit_ns += elapsed_fn(commit_start);
    try finishPublishSearchStateIfSupported(self, publishing);
    seedRetainedVectorsAfterCommit(self, writes, insert_options);
}

/// Build a bounded replay range without splitting unrelated cold postings.
/// Publish its routing link, metadata, reverse map and codes in the caller's
/// existing HBC transaction. No independent commit or visibility frontier.
fn appendReplaySubtree(self: anytype, txn: anytype, items: []const hbc_runtime.BatchInsertItem, options: hbc_runtime.BatchInsertOptions, now_fn: fn () u64, elapsed_fn: fn (u64) u64) !bool {
    if (!options.assume_absent_ids or !options.skip_vector_store or !options.bulk_ingest or
        self.config.metric != .cosine or !self.config.use_quantization or self.config.quantization_bits != 4 or
        self.config.branching_factor < 2 or self.config.leaf_size == 0 or
        self.metadata.active_count <= self.config.leaf_size or items.len < @as(usize, self.config.leaf_size) * 2) return false;
    const dims: usize = self.config.dims;
    if (dims == 0) return false;
    const max_rows = @min(16 * 1024, 32 * 1024 * 1024 / @sizeOf(f32) / dims);
    const leaf: usize = self.config.leaf_size;
    if (max_rows < 2 * leaf) return false;
    // The full permutation and the transaction span all windows. Only
    // reduce the three window-local arrays when the manager requests it.
    const maximum = @min(items.len, max_rows - max_rows % leaf);
    const fixed = items.len * @sizeOf(usize);
    const row_bytes = dims * @sizeOf(f32) + @sizeOf(bulk_build.PreparedBulkBuildInput) + @sizeOf(PreparedBatchInsert);
    const capacity = if (@hasDecl(@TypeOf(self.*), "replayCapacity"))
        self.replayCapacity(maximum, leaf, fixed + 64, row_bytes)
    else
        maximum;
    try self.bindTxnLike(txn);
    {
        var root = try loadNode(self, txn, self.metadata.root_node);
        defer root.deinit(self.alloc);
        if (root.is_leaf) return false;
    }
    // Only the permutation spans the full transaction. The directory
    // routing pass needs three temporary row indices and a measure per row.
    const workspace: u64 = items.len * @sizeOf(usize) + capacity * (dims * @sizeOf(f32) +
        @sizeOf(bulk_build.PreparedBulkBuildInput) + @sizeOf(PreparedBatchInsert) +
        3 * @sizeOf(usize) + @sizeOf(f32));
    // Only these four arrays are local to the replay window. Never pass
    // their allocator to nodes, transactions or newly published readers.
    const scoped = @hasDecl(@TypeOf(self.*), "replayRegion");
    const local_bytes = fixed + capacity * row_bytes;
    var region = if (scoped) self.replayRegion(local_bytes + 64) else {};
    defer if (scoped) region.deinit();
    // The region has already reserved its pages. Continue accounting for
    // the routing pass and for all bytes when admission falls back.
    const observed = if (scoped and region.usage != null) workspace - local_bytes else workspace;
    addApplyWorkspaceBytes(self, observed);
    defer releaseApplyWorkspaceBytes(self, observed);
    const start = now_fn();
    const a = if (scoped) region.allocator() else self.alloc;
    const order = try a.alloc(usize, items.len);
    defer a.free(order);
    for (order, 0..) |*slot, i| slot.* = i;
    std.mem.sort(usize, order, items, lessBatchInsertItemVectorId);
    // Preserve the ordinary duplicate/update path, including its ordering.
    for (order[1..], order[0 .. order.len - 1]) |i, j| if (items[i].vector_id == items[j].vector_id) return false;
    const inputs = try a.alloc(bulk_build.PreparedBulkBuildInput, capacity);
    defer a.free(inputs);
    const matrix = try a.alloc(f32, dims * capacity);
    defer a.free(matrix);
    const prepared = try a.alloc(PreparedBatchInsert, capacity);
    defer a.free(prepared);
    // Source replay coalesces up to 25k items. Never revert a large,
    // backlogged window to per-leaf splits solely because it spans more
    // than one matrix. Keep all pieces inside the same publication fence.
    var offset: usize = 0;
    while (offset < order.len) {
        const left = order.len - offset;
        const count = if (left > capacity and left - capacity < leaf)
            ((left + 1) / 2)
        else
            @min(left, capacity);
        try appendReplayWindow(self, txn, items, order[offset..][0..count], inputs[0..count], matrix[0 .. count * dims], prepared[0..count]);
        offset += count;
    }
    self.metadata.active_count = try std.math.add(u64, self.metadata.active_count, items.len);
    self.write_profile.bulk_build_tree_ns += elapsed_fn(start);
    return true;
}

/// The slice of the ID permutation belongs to this window alone. After
/// transformation reuse it for the depth-first permutation of local rows.
fn appendReplayWindow(
    self: anytype,
    txn: anytype,
    items: []const hbc_runtime.BatchInsertItem,
    order: []usize,
    inputs: []bulk_build.PreparedBulkBuildInput,
    matrix: []f32,
    prepared: []PreparedBatchInsert,
) !void {
    const dims: usize = self.config.dims;
    for (order, 0..) |slot, i| {
        if (i % 256 == 0) try self.checkConstruction();
        const item = items[slot];
        if (item.vector.len != dims) return error.InvalidDimensions;
        const transformed = matrix[i * dims ..][0..dims];
        if (item.transformed) |existing| {
            if (existing.len != dims) return error.InvalidDimensions;
            @memcpy(transformed, existing);
        } else _ = self.transformVector(item.vector, transformed);
        // A cancelling directory centroid is valid, but a zero source
        // row would leave this posting unsplittable on a later insert.
        // Match the cosine leaf splitter before staging the new members.
        const norm = vec.norm(transformed);
        if (!std.math.isFinite(norm)) return error.InvalidEmeansVector;
        if (@abs(norm - 1.0) > 1e-3) return error.NonUnitVector;
        inputs[i] = .{ .vector_id = item.vector_id, .metadata = item.metadata, .vector = item.vector, .transformed = transformed };
    }
    for (inputs) |input| {
        self.invalidateVectorCache(input.vector_id);
        if (input.metadata.len != 0) {
            var key: [10]u8 = undefined;
            try self.putNamespaced(txn, .vecs, hbc.encodeVecMetaKey(&key, input.vector_id), input.metadata);
        }
    }
    // Preserve depth-first routing order, including neighbors within
    // each child. IDs are unrelated to the geometry. Route against
    // exact centroids so quantization errors do not compound across
    // successive generations. Historical leaf vectors stay on disk.
    {
        var routing = try self.acquireRoutingScratch();
        defer self.releaseRoutingScratch(&routing);
        _ = try routeBatchInsertsToLeaves(self, txn, matrix, inputs.len, false, prepared, &routing.scratch);
    }
    for (prepared, order) |point, *slot| slot.* = point.item_index;
    var cursor: usize = 0;
    while (cursor < prepared.len) {
        try self.checkConstruction();
        const n = @min(prepared.len - cursor, self.config.leaf_size);
        // Avoid a single sparse tail without repacking the rest of the run.
        const remaining = prepared.len - cursor;
        const end = cursor + if (remaining > n and remaining - n < n / 2) (remaining + 1) / 2 else n;
        try attachReplayCluster(self, txn, inputs, order[cursor..end]);
        cursor = end;
    }
}

/// A window can cover many unrelated parts of the tree. Resolve the
/// nearest live parent per cluster. Previous links can split ancestors,
/// so a parent captured during initial routing would no longer be valid.
fn attachReplayCluster(self: anytype, txn: anytype, inputs: []const bulk_build.PreparedBulkBuildInput, indexes: []const usize) !void {
    const a = self.alloc;
    const center = try a.alloc(f32, self.config.dims);
    defer a.free(center);
    @memset(center, 0);
    for (indexes) |i| vec.add(center, inputs[i].transformed);
    normalizeCentroidForMetric(self, center);
    var parent = try loadNode(self, txn, self.metadata.root_node);
    defer parent.deinit(a);
    var depth: usize = 0;
    const leaf_level = while (true) : (depth += 1) {
        if (parent.is_leaf or parent.children.len == 0 or depth >= self.metadata.node_count) return error.Corrupted;
        // Recursive builds can mix leaves and internal children. Only stop
        // when the closest child is itself a leaf.
        var nearest: u64 = 0;
        var level: ?u16 = null;
        var distance = std.math.inf(f32);
        for (parent.children) |child_id| {
            var handle = try loadMutationNodeReadHandle(self, txn, child_id);
            defer handle.deinit(a);
            const child = handle.ptr();
            if (child.centroid.len != center.len) return error.Corrupted;
            const d = vec.distance(center, child.centroid, self.config.metric);
            if (d < distance) {
                distance = d;
                nearest = child_id;
                level = if (child.is_leaf) child.level else null;
            }
        }
        if (nearest == 0) return error.Corrupted;
        if (level) |l| break l;
        const next = try loadNode(self, txn, nearest);
        parent.deinit(a);
        parent = next;
    };
    var built = try buildBulkLeafIndexed(self, txn, self.nextNodeId(), inputs, indexes, parent.id, leaf_level);
    defer built.deinit(a);
    try parent.ensureUnbacked(a);
    const children = try a.alloc(u64, parent.children.len + 1);
    @memcpy(children[0..parent.children.len], parent.children);
    children[parent.children.len] = built.node_id;
    a.free(parent.children);
    parent.children = children;
    const eager = hbc_runtime.BatchInsertOptions{};
    if (parent.children.len > self.config.branching_factor) {
        try splitInternalWithOptions(self, txn, &parent, eager, nowNsI128Fixed, elapsedSinceNsFixed);
        // The old parent may have disappeared, including all ancestors.
        try recomputeAncestorCentroidsWithOptions(self, txn, try loadNodeParent(self, txn, built.node_id), eager);
    } else {
        try recomputeInternalCentroid(self, txn, &parent);
        try self.saveNodeWithOptionsMode(txn, &parent, eager, false);
        try recomputeAncestorCentroidsWithOptions(self, txn, parent.parent, eager);
    }
}

pub fn batchInsertWithMetadataOptions(
    self: anytype,
    items: []const hbc_runtime.BatchInsertItem,
    options: hbc_runtime.BatchInsertOptions,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !void {
    if (items.len == 0) return;

    if (items.len > 1) {
        const Index = comptime childType(@TypeOf(self));
        const publishing = try beginPublishSearchStateIfSupported(self);
        errdefer abortPublishSearchStateIfSupported(self, publishing);
        var batch = if (options.bulk_ingest and comptime @hasDecl(Index, "beginRuntimeBatchTxnOptions"))
            try self.beginRuntimeBatchTxnOptions(options)
        else
            try self.beginRuntimeBatchTxn();
        errdefer batch.abort();
        errdefer abortVectorCacheMutationsIfSupported(self);
        // A bulk session skips per-batch publication, so the normal
        // publication abort cannot restore a partially split tree. Preserve
        // earlier committed batches, which may be ahead of the public root.
        const before = self.metadata;
        errdefer if (comptime @hasDecl(Index, "crossBatchPublicationActive")) {
            if (self.crossBatchPublicationActive()) {
                self.metadata = before;
                self.clearAllCaches();
            }
        };
        const appended = if (comptime @hasField(Index, "bulk_commit_rotation")) options.append_replay_subtree and
            self.bulk_commit_rotation.budget == 0 and try appendReplaySubtree(self, &batch, items, options, now_fn, elapsed_fn) else false;
        const grouped = if (appended) true else if (options.coalesce_leaf_writes)
            try batchInsertAssumeAbsentGroupedTxnOptions(self, &batch, items, options, now_fn, elapsed_fn)
        else
            false;
        if (!grouped) try batchInsertWithMetadataTxnTimed(self, &batch, items, options, now_fn, elapsed_fn);
        try finalizeWriteTxnOptions(self, &batch, options, now_fn, elapsed_fn);
        const commit_start = now_fn();
        try markPublishSearchStateCommittingIfSupported(self, publishing);
        try batch.commit();
        self.write_profile.insert_commit_ns += elapsed_fn(commit_start);
        try finishPublishSearchStateIfSupported(self, publishing);
        if (comptime @hasField(Index, "bulk_commit_rotation")) {
            if (appended) {
                self.write_profile.appended_run_count += 1;
                self.write_profile.appended_run_rows += items.len;
            }
        }
        seedRetainedVectorsAfterCommit(self, items, options);
    } else {
        const publishing = try beginPublishSearchStateIfSupported(self);
        errdefer abortPublishSearchStateIfSupported(self, publishing);
        var txn = try self.beginRuntimeWriteTxn();
        errdefer txn.abort();
        errdefer abortVectorCacheMutationsIfSupported(self);
        try batchInsertWithMetadataTxnTimed(self, &txn, items, options, now_fn, elapsed_fn);
        try finalizeWriteTxnOptions(self, &txn, options, now_fn, elapsed_fn);
        const commit_start = now_fn();
        try markPublishSearchStateCommittingIfSupported(self, publishing);
        try txn.commit();
        self.write_profile.insert_commit_ns += elapsed_fn(commit_start);
        try finishPublishSearchStateIfSupported(self, publishing);
        seedRetainedVectorsAfterCommit(self, items, options);
    }
}

const PreparedBatchInsert = struct {
    item_index: usize,
    leaf_id: u64,
};

const BatchRouteProfile = struct {
    internal_nodes: u64 = 0,
    leaf_groups: u64 = 0,
    routed_items: u64 = 0,
    quantized_nodes: u64 = 0,
    quantized_handle_loads: u64 = 0,
    child_handle_loads: u64 = 0,
    exact_child_scores: u64 = 0,
    fallback_nodes: u64 = 0,
};

fn lessPreparedBatchInsert(_: void, lhs: PreparedBatchInsert, rhs: PreparedBatchInsert) bool {
    return if (lhs.leaf_id == rhs.leaf_id)
        lhs.item_index < rhs.item_index
    else
        lhs.leaf_id < rhs.leaf_id;
}

fn lessBatchInsertItemVectorId(items: []const hbc_runtime.BatchInsertItem, lhs: usize, rhs: usize) bool {
    return items[lhs].vector_id < items[rhs].vector_id;
}

fn batchWritesAreUniqueAndCoveredByDeletes(
    alloc: Allocator,
    writes: []const hbc_runtime.BatchInsertItem,
    deletes: []const u64,
) !bool {
    if (writes.len == 0) return true;
    if (deletes.len == 0) return false;

    if (writes.len <= 16 and deletes.len <= 64) {
        for (writes, 0..) |item, i| {
            for (writes[0..i]) |previous| {
                if (previous.vector_id == item.vector_id) return false;
            }
            var found = false;
            for (deletes) |delete_id| {
                if (delete_id == item.vector_id) {
                    found = true;
                    break;
                }
            }
            if (!found) return false;
        }
        return true;
    }

    var deleted = std.AutoHashMapUnmanaged(u64, void).empty;
    defer deleted.deinit(alloc);
    try deleted.ensureTotalCapacity(alloc, @intCast(deletes.len));
    for (deletes) |delete_id| {
        try deleted.put(alloc, delete_id, {});
    }

    var seen = std.AutoHashMapUnmanaged(u64, void).empty;
    defer seen.deinit(alloc);
    try seen.ensureTotalCapacity(alloc, @intCast(writes.len));
    for (writes) |item| {
        if (!deleted.contains(item.vector_id)) return false;
        if (seen.contains(item.vector_id)) return false;
        try seen.put(alloc, item.vector_id, {});
    }
    return true;
}

fn appendUniqueU64(alloc: std.mem.Allocator, list: *std.ArrayListUnmanaged(u64), value: u64) !void {
    if (value == 0) return;
    for (list.items) |existing| {
        if (existing == value) return;
    }
    try list.append(alloc, value);
}

fn queryMeasureForMetric(metric: vec.DistanceMetric, query: []const f32) f32 {
    return switch (metric) {
        .l2_squared => vec.dot(query, query),
        .cosine => vec.norm(query),
        .inner_product => 0,
    };
}

fn chooseInsertChildForVector(
    self: anytype,
    child_ids: []const u64,
    child_handles: []const CachedNodeReadHandle(@TypeOf(self)),
    query: []const f32,
    query_measure: f32,
    profile: *BatchRouteProfile,
) !u64 {
    var best_child: u64 = 0;
    var best_dist: f32 = std.math.inf(f32);
    for (child_ids, 0..) |child_id, child_index| {
        const child = child_handles[child_index].ptr();
        if (child.centroid.len != query.len) continue;
        profile.exact_child_scores += 1;
        const dist = vec.distanceToQuery(query, query_measure, child.centroid, self.config.metric);
        if (dist < best_dist) {
            best_dist = dist;
            best_child = child_id;
        }
    }
    if (best_child == 0) return error.Corrupted;
    return best_child;
}

fn chooseInsertChildForVectorQuantized(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    child_ids: []const u64,
    retained: *?CachedQuantizedReadHandle(@TypeOf(self)),
    query: []const f32,
    query_measure: f32,
    allow_quantized: bool,
    scratch: anytype,
    profile: *BatchRouteProfile,
) !?u64 {
    if (!allow_quantized or !self.config.use_quantization) return null;
    if (child_ids.len == 0) return null;
    if (comptime @hasDecl(@TypeOf(scratch.*), "ensureCapacity")) {
        try scratch.ensureCapacity(self.alloc, child_ids.len);
    }
    if (scratch.distances.len < child_ids.len or scratch.error_bounds.len < child_ids.len) return null;

    if (retained.* == null) {
        profile.quantized_handle_loads += 1;
        retained.* = try loadQuantizedReadHandle(self, txn, node.id, usesNonQuantizedPayload(node), child_ids.len, isNotFoundGeneric);
    }
    const quantized_handle = if (retained.*) |*handle| handle else {
        profile.fallback_nodes += 1;
        return null;
    };

    const distances = scratch.distances[0..child_ids.len];
    const error_bounds = scratch.error_bounds[0..child_ids.len];
    self.estimateQuantizedDistances(quantized_handle.ptr(), query, query_measure, distances, error_bounds, &scratch.estimate) catch {
        quantized_handle.deinit(self.alloc);
        retained.* = null;
        self.invalidateQuantizedCache(node.id);
        profile.fallback_nodes += 1;
        return null;
    };

    var best_child: u64 = 0;
    var best_dist: f32 = std.math.inf(f32);
    for (child_ids, 0..) |child_id, i| {
        if (distances[i] < best_dist) {
            best_dist = distances[i];
            best_child = child_id;
        }
    }
    if (best_child == 0) return null;
    profile.quantized_nodes += 1;
    return best_child;
}

fn routeBatchNodeToLeaves(
    self: anytype,
    txn: anytype,
    node_id: u64,
    transformed_data: []const f32,
    query_measures: []const f32,
    current_item_indexes: []usize,
    next_item_indexes: []usize,
    choices: []usize,
    allow_quantized: bool,
    prepared: []PreparedBatchInsert,
    prepared_count: *usize,
    scratch: anytype,
    profile: *BatchRouteProfile,
) !void {
    if (current_item_indexes.len == 0) return;
    var node_handle = try loadMutationNodeReadHandle(self, txn, node_id);
    defer node_handle.deinit(self.alloc);
    const node = node_handle.ptr();
    if (node.is_leaf or node.children.len == 0) {
        for (current_item_indexes) |item_index| {
            prepared[prepared_count.*] = .{ .item_index = item_index, .leaf_id = node_id };
            prepared_count.* += 1;
        }
        profile.leaf_groups += 1;
        profile.routed_items += @intCast(current_item_indexes.len);
        return;
    }

    profile.internal_nodes += 1;
    const child_ids = try self.alloc.dupe(u64, node.children);
    defer self.alloc.free(child_ids);

    {
        // Quantized routing uses the parent's child scores. Fetch child
        // centroids only when exact routing is required at this node.
        var quantized: ?CachedQuantizedReadHandle(@TypeOf(self)) = null;
        defer if (quantized) |*handle| handle.deinit(self.alloc);
        var child_handles: std.ArrayList(CachedNodeReadHandle(@TypeOf(self))) = .empty;
        defer {
            for (child_handles.items) |*handle| handle.deinit(self.alloc);
            child_handles.deinit(self.alloc);
        }
        const dims: usize = @intCast(self.config.dims);
        for (current_item_indexes, 0..) |item_index, local_index| {
            const transformed = transformed_data[item_index * dims ..][0..dims];
            const child_id = (try chooseInsertChildForVectorQuantized(
                self,
                txn,
                node,
                child_ids,
                &quantized,
                transformed,
                query_measures[item_index],
                allow_quantized,
                scratch,
                profile,
            )) orelse exact: {
                if (child_handles.items.len == 0) {
                    try child_handles.ensureTotalCapacityPrecise(self.alloc, child_ids.len);
                    for (child_ids) |id| child_handles.appendAssumeCapacity(try loadMutationNodeReadHandle(self, txn, id));
                    profile.child_handle_loads += @intCast(child_ids.len);
                }
                break :exact try chooseInsertChildForVector(
                    self,
                    child_ids,
                    child_handles.items,
                    transformed,
                    query_measures[item_index],
                    profile,
                );
            };
            choices[local_index] = std.mem.indexOfScalar(u64, child_ids, child_id) orelse return error.Corrupted;
        }
    }

    const starts = try self.alloc.alloc(usize, child_ids.len);
    defer self.alloc.free(starts);
    const ends = try self.alloc.alloc(usize, child_ids.len);
    defer self.alloc.free(ends);

    var write_index: usize = 0;
    for (child_ids, 0..) |_, child_index| {
        starts[child_index] = write_index;
        for (current_item_indexes, 0..) |item_index, local_index| {
            if (choices[local_index] != child_index) continue;
            if (write_index >= next_item_indexes.len) return error.Corrupted;
            next_item_indexes[write_index] = item_index;
            write_index += 1;
        }
        ends[child_index] = write_index;
    }

    for (child_ids, 0..) |child_id, child_index| {
        const start = starts[child_index];
        const end = ends[child_index];
        if (start == end) continue;
        try routeBatchNodeToLeaves(
            self,
            txn,
            child_id,
            transformed_data,
            query_measures,
            next_item_indexes[start..end],
            current_item_indexes[0 .. end - start],
            choices[0 .. end - start],
            allow_quantized,
            prepared,
            prepared_count,
            scratch,
            profile,
        );
    }
}

fn routeBatchInsertsToLeaves(
    self: anytype,
    txn: anytype,
    transformed_data: []const f32,
    item_count: usize,
    allow_quantized: bool,
    prepared: []PreparedBatchInsert,
    scratch: anytype,
) !BatchRouteProfile {
    var profile = BatchRouteProfile{};
    if (item_count == 0) return profile;

    const current = try self.alloc.alloc(usize, item_count);
    defer self.alloc.free(current);
    const next = try self.alloc.alloc(usize, item_count);
    defer self.alloc.free(next);
    const choices = try self.alloc.alloc(usize, item_count);
    defer self.alloc.free(choices);
    const query_measures = try self.alloc.alloc(f32, item_count);
    defer self.alloc.free(query_measures);

    const dims: usize = @intCast(self.config.dims);
    for (current, 0..) |*slot, i| {
        slot.* = i;
        const transformed = transformed_data[i * dims ..][0..dims];
        query_measures[i] = queryMeasureForMetric(self.config.metric, transformed);
    }

    var prepared_count: usize = 0;
    try routeBatchNodeToLeaves(
        self,
        txn,
        self.metadata.root_node,
        transformed_data,
        query_measures,
        current,
        next,
        choices,
        allow_quantized,
        prepared,
        &prepared_count,
        scratch,
        &profile,
    );
    if (prepared_count != item_count) return error.Corrupted;
    return profile;
}

fn batchInsertAssumeAbsentGroupedTxnOptions(
    self: anytype,
    txn: anytype,
    items: []const hbc_runtime.BatchInsertItem,
    options: hbc_runtime.BatchInsertOptions,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !bool {
    if (!options.assume_absent_ids or items.len < 2) return false;

    try self.bindTxnLike(txn);

    const dims = self.config.dims;
    var transformed_data = try self.alloc.alloc(f32, items.len * dims);
    defer self.alloc.free(transformed_data);
    var prepared = try self.alloc.alloc(PreparedBatchInsert, items.len);
    defer self.alloc.free(prepared);

    var transform_ns: u64 = 0;
    var find_leaf_ns: u64 = 0;
    var store_vector_ns: u64 = 0;
    const allow_quantized_routing = if (@hasField(@TypeOf(options), "allow_quantized_routing"))
        options.allow_quantized_routing
    else
        !options.centroid_only_routing;
    for (items, 0..) |item, i| {
        const transformed = transformed_data[i * dims ..][0..dims];
        const transform_start = now_fn();
        if (item.transformed) |existing| {
            @memcpy(transformed, existing);
        } else {
            _ = self.transformVector(item.vector, transformed);
        }
        transform_ns += elapsed_fn(transform_start);
    }

    var routing_handle = try self.acquireRoutingScratch();
    defer self.releaseRoutingScratch(&routing_handle);
    const find_start = now_fn();
    const route_profile = try routeBatchInsertsToLeaves(
        self,
        txn,
        transformed_data,
        items.len,
        allow_quantized_routing,
        prepared,
        &routing_handle.scratch,
    );
    find_leaf_ns += elapsed_fn(find_start);

    const sorted_item_indexes = try self.alloc.alloc(usize, items.len);
    defer self.alloc.free(sorted_item_indexes);
    for (sorted_item_indexes, 0..) |*idx, i| idx.* = i;
    std.mem.sort(usize, sorted_item_indexes, items, lessBatchInsertItemVectorId);

    const store_start = now_fn();
    for (sorted_item_indexes) |item_idx| {
        self.invalidateVectorCache(items[item_idx].vector_id);
    }
    for (sorted_item_indexes) |item_idx| {
        const item = items[item_idx];
        if (item.metadata.len == 0) continue;
        var key_buf: [10]u8 = undefined;
        try self.appendNamespaced(txn, .vecs, hbc.encodeVecMetaKey(&key_buf, item.vector_id), item.metadata);
    }
    if (!options.skip_vector_store) {
        for (sorted_item_indexes) |item_idx| {
            const item = items[item_idx];
            var key_buf: [10]u8 = undefined;
            try self.appendNamespaced(txn, .vecs, hbc.encodeVecKey(&key_buf, item.vector_id), std.mem.sliceAsBytes(item.vector));
        }
    } else if (shouldSeedRetainedVectorCacheOnSkipStore(self)) {
        for (sorted_item_indexes) |item_idx| {
            const item = items[item_idx];
            _ = self.cacheVector(item.vector_id, item.vector) catch {};
        }
    }
    store_vector_ns += elapsed_fn(store_start);

    if (prepared.len > 1) std.mem.sort(PreparedBatchInsert, prepared, {}, lessPreparedBatchInsert);

    const fallback_transformed = try self.alloc.alloc(f32, dims);
    defer self.alloc.free(fallback_transformed);
    var mutate_leaf_ns: u64 = 0;
    var grouped_items: usize = 0;
    const centroid_sum = try self.alloc.alloc(f32, dims);
    defer self.alloc.free(centroid_sum);
    var split_candidates = std.ArrayListUnmanaged(u64).empty;
    defer split_candidates.deinit(self.alloc);
    var ancestor_range_refreshes = std.ArrayListUnmanaged(u64).empty;
    defer ancestor_range_refreshes.deinit(self.alloc);
    var fallback_items: usize = 0;
    var grouped_leaf_groups: usize = 0;
    var grouped_split_candidates: usize = 0;
    var grouped_recursive_splits: usize = 0;
    var grouped_split_scan_iterations: usize = 0;
    var grouped_split_queue_peak: usize = 0;
    var grouped_leaf_range_writes: usize = 0;
    var grouped_ancestor_range_refreshes: usize = 0;
    var grouped_ancestor_range_nodes: usize = 0;
    var grouped_node_body_writes: usize = 0;
    var grouped_vec_leaf_writes: usize = 0;
    var deferred_vec_leaf_mappings = std.ArrayListUnmanaged(DeferredVecLeafMapping).empty;
    defer deferred_vec_leaf_mappings.deinit(self.alloc);

    var group_start: usize = 0;
    while (group_start < prepared.len) {
        var group_end = group_start + 1;
        while (group_end < prepared.len and prepared[group_end].leaf_id == prepared[group_start].leaf_id) : (group_end += 1) {}

        var leaf = try loadNode(self, txn, prepared[group_start].leaf_id);
        defer leaf.deinit(self.alloc);
        const group_len = group_end - group_start;
        const post_group_member_count = leaf.members.len + group_len;
        const max_batched_overflow_members: usize = @max(@as(usize, self.config.leaf_size) * 4, @as(usize, self.config.leaf_size) + 1);
        if (group_len < 2 or !leaf.is_leaf or post_group_member_count > max_batched_overflow_members) {
            for (prepared[group_start..group_end]) |entry| {
                const item = items[entry.item_index];
                const transformed = transformed_data[entry.item_index * dims ..][0..dims];
                var fallback_options = options;
                fallback_options.skip_vector_store = true;
                try self.insertWithMetadataTxnOptions(txn, item.vector_id, item.vector, transformed, item.metadata, fallback_transformed, fallback_options);
            }
            fallback_items += group_len;
            group_start = group_end;
            continue;
        }

        const mutate_start = now_fn();
        try leaf.ensureUnbacked(self.alloc);

        const added_member_ids = try self.alloc.alloc(u64, group_len);
        defer self.alloc.free(added_member_ids);
        for (prepared[group_start..group_end], 0..) |entry, j| {
            added_member_ids[j] = items[entry.item_index].vector_id;
        }
        const old_len = try posting.PostingStore.appendMembers(self.alloc, &leaf, added_member_ids);

        const added_vectors = try self.alloc.alloc(f32, group_len * dims);
        defer self.alloc.free(added_vectors);
        var updated_range: ?types.NodeSplitRange = null;
        defer if (updated_range) |*range| range.deinit(self.alloc);
        var range_changed = false;
        @memset(centroid_sum, 0);
        for (prepared[group_start..group_end], 0..) |entry, j| {
            const item = items[entry.item_index];
            const transformed = transformed_data[entry.item_index * dims ..][0..dims];
            @memcpy(added_vectors[j * dims ..][0..dims], transformed);

            for (centroid_sum, 0..) |*sum, dim| sum.* += transformed[dim];

            if (item.metadata.len > 0) {
                if (updated_range == null) {
                    if (try loadNodeSplitRange(self, txn, leaf.id, isNotFoundGeneric)) |existing| {
                        updated_range = existing;
                    } else {
                        updated_range = .{
                            .min_key = try self.alloc.dupe(u8, item.metadata),
                            .max_key = try self.alloc.dupe(u8, item.metadata),
                        };
                        range_changed = true;
                        continue;
                    }
                }

                if (updated_range) |*range| {
                    if (std.mem.order(u8, item.metadata, range.min_key) == .lt) {
                        self.alloc.free(range.min_key);
                        range.min_key = try self.alloc.dupe(u8, item.metadata);
                        range_changed = true;
                    }
                    if (std.mem.order(u8, item.metadata, range.max_key) == .gt) {
                        self.alloc.free(range.max_key);
                        range.max_key = try self.alloc.dupe(u8, item.metadata);
                        range_changed = true;
                    }
                }
            }
        }

        const new_len = leaf.members.len;
        var cosine_centroid_shift: f32 = 0;
        if (shouldDeferPostingCentroidRefresh(self, &leaf)) {
            self.write_profile.posting_lazy_centroid_deferrals += 1;
        } else if (leaf.posting_state.mutation_version -| leaf.posting_state.centroid_version > 1) {
            try posting.PostingStore.recomputeCentroid(self, txn, &leaf);
        } else if (leaf.centroid.len == 0) {
            leaf.centroid = try self.alloc.alloc(f32, dims);
            const denom: f32 = @floatFromInt(group_len);
            for (leaf.centroid, 0..) |*c, dim| c.* = centroid_sum[dim] / denom;
            normalizeCentroidForMetric(self, leaf.centroid);
            posting.PostingStore.noteCentroidRefreshed(&leaf);
        } else {
            const old_f: f32 = @floatFromInt(old_len);
            const new_f: f32 = @floatFromInt(new_len);
            cosine_centroid_shift = updateWeightedCentroidAndMeasureCosineShift(
                self,
                leaf.centroid,
                old_f,
                new_f,
                centroid_sum,
            );
            posting.PostingStore.noteCentroidRefreshed(&leaf);
        }
        if (self.config.stable_posting_origin_max_mutations != 0 and leaf.posting_state.centroid_dirty) {
            expandStableOriginRadius(self.config.metric, &leaf, added_vectors, group_len);
        } else switch (self.config.metric) {
            .l2_squared => expandL2RadiusAfterBatchAppend(&leaf, added_vectors, group_len),
            .cosine => expandCosineRadiusAfterBatchAppend(&leaf, added_vectors, group_len, cosine_centroid_shift),
            .inner_product => leaf.covering_radius = std.math.nan(f32),
        }

        const leaf_overflows = leaf.members.len > self.config.leaf_size;
        const defer_leaf_split = shouldDeferOversizedLeafSplit(self, &leaf, options);
        if (leaf_overflows and !defer_leaf_split) {
            const split_start = now_fn();
            const right_leaf_id = self.metadata.node_count + 1;
            try self.splitLeafWithOptions(txn, &leaf, options);
            mutate_leaf_ns += elapsed_fn(split_start);
            grouped_recursive_splits += 1;
            try split_candidates.append(self.alloc, leaf.id);
            try split_candidates.append(self.alloc, right_leaf_id);
            grouped_split_queue_peak = @max(grouped_split_queue_peak, split_candidates.items.len);
        } else {
            const save_start = now_fn();
            var save_options = options;
            save_options.suppress_quantized_payload_persist = save_options.suppress_quantized_payload_persist or defer_leaf_split;
            try saveExistingNodeBodyWithAddedVectorsOptions(self, txn, &leaf, added_vectors, group_len, save_options, now_fn_u64_adapter(now_fn), elapsed_fn_u64_adapter(elapsed_fn));
            self.write_profile.save_node_ns += elapsed_fn(save_start);
            self.write_profile.save_node_calls += 1;
            grouped_node_body_writes += 1;
        }
        if (updated_range) |*range| {
            if (range_changed and !leaf_overflows) {
                const range_start = now_fn();
                try putNodeSplitRange(self, txn, leaf.id, range, isNotFoundGeneric);
                self.write_profile.save_split_range_ns += elapsed_fn(range_start);
                grouped_leaf_range_writes += 1;
                try appendUniqueU64(self.alloc, &ancestor_range_refreshes, leaf.parent);
            }
        } else if (!leaf_overflows) {
            const range_start = now_fn();
            try saveNodeSplitRange(self, txn, &leaf, isNotFoundGeneric);
            self.write_profile.save_split_range_ns += elapsed_fn(range_start);
            grouped_leaf_range_writes += 1;
        }
        if (leaf_overflows) {
            if (defer_leaf_split) {
                try recordDeferredOversizedLeaf(self, leaf.id);
                for (prepared[group_start..group_end]) |entry| {
                    try self.putVecLeaf(txn, items[entry.item_index].vector_id, leaf.id);
                }
                grouped_vec_leaf_writes += group_len;
            } else {
                try deferred_vec_leaf_mappings.ensureUnusedCapacity(self.alloc, @intCast(group_len));
                for (prepared[group_start..group_end]) |entry| {
                    deferred_vec_leaf_mappings.appendAssumeCapacity(.{
                        .vector_id = items[entry.item_index].vector_id,
                        .leaf_id = leaf.id,
                    });
                }
                grouped_split_candidates += 1;
            }
        } else {
            for (prepared[group_start..group_end]) |entry| {
                try self.putVecLeaf(txn, items[entry.item_index].vector_id, leaf.id);
            }
            grouped_vec_leaf_writes += group_len;
        }
        self.metadata.active_count += @intCast(group_len);
        grouped_leaf_groups += 1;
        grouped_items += group_len;
        mutate_leaf_ns += elapsed_fn(mutate_start);
        group_start = group_end;
    }

    var split_scan_index: usize = 0;
    grouped_split_queue_peak = @max(grouped_split_queue_peak, split_candidates.items.len);
    const max_split_steps = split_candidates.items.len + items.len * 4 + 64;
    while (split_scan_index < split_candidates.items.len) : (split_scan_index += 1) {
        if (split_scan_index > max_split_steps) return error.HBCBatchSplitLimitExceeded;
        grouped_split_scan_iterations += 1;

        const leaf_id = split_candidates.items[split_scan_index];
        var leaf = loadNode(self, txn, leaf_id) catch |err| {
            if (isNotFoundGeneric(err)) continue;
            return err;
        };
        defer leaf.deinit(self.alloc);
        if (leaf.members.len > self.config.leaf_size) {
            try appendUniqueU64(self.alloc, &ancestor_range_refreshes, leaf.parent);
            const right_leaf_id = self.metadata.node_count + 1;
            try self.splitLeafWithOptions(txn, &leaf, options);
            try split_candidates.append(self.alloc, leaf_id);
            try split_candidates.append(self.alloc, right_leaf_id);
            grouped_recursive_splits += 1;
            grouped_split_queue_peak = @max(grouped_split_queue_peak, split_candidates.items.len);
        }
    }

    if (deferred_vec_leaf_mappings.items.len > 0) {
        const deferred_start = now_fn();
        grouped_vec_leaf_writes += try putMissingDeferredVecLeafMappings(self, txn, deferred_vec_leaf_mappings.items);
        mutate_leaf_ns += elapsed_fn(deferred_start);
    }

    for (ancestor_range_refreshes.items) |parent_id| {
        const refreshed = refreshAncestorSplitRangesCounted(self, txn, parent_id) catch |err| {
            if (isNotFoundGeneric(err)) continue;
            return err;
        };
        grouped_ancestor_range_refreshes += 1;
        grouped_ancestor_range_nodes += refreshed;
    }

    self.write_profile.insert_calls += @intCast(grouped_items);
    self.write_profile.insert_transform_ns += transform_ns;
    self.write_profile.insert_find_leaf_ns += find_leaf_ns;
    self.write_profile.insert_store_vector_ns += store_vector_ns;
    self.write_profile.insert_mutate_leaf_ns += mutate_leaf_ns;
    self.write_profile.batch_route_calls += 1;
    self.write_profile.batch_route_internal_nodes += route_profile.internal_nodes;
    self.write_profile.batch_route_leaf_groups += route_profile.leaf_groups;
    self.write_profile.batch_route_items += route_profile.routed_items;
    self.write_profile.batch_route_quantized_nodes += route_profile.quantized_nodes;
    self.write_profile.batch_route_quantized_handle_loads += route_profile.quantized_handle_loads;
    self.write_profile.batch_route_child_handle_loads += route_profile.child_handle_loads;
    self.write_profile.batch_route_exact_child_scores += route_profile.exact_child_scores;
    self.write_profile.batch_route_fallback_nodes += route_profile.fallback_nodes;
    self.write_profile.grouped_leaf_groups += @intCast(grouped_leaf_groups);
    self.write_profile.grouped_items += @intCast(grouped_items);
    self.write_profile.grouped_fallback_items += @intCast(fallback_items);
    self.write_profile.grouped_split_candidates += @intCast(grouped_split_candidates);
    self.write_profile.grouped_recursive_splits += @intCast(grouped_recursive_splits);
    self.write_profile.grouped_split_scan_iterations += @intCast(grouped_split_scan_iterations);
    self.write_profile.grouped_split_queue_peak_total += @intCast(grouped_split_queue_peak);
    self.write_profile.grouped_leaf_range_writes += @intCast(grouped_leaf_range_writes);
    self.write_profile.grouped_ancestor_range_refreshes += @intCast(grouped_ancestor_range_refreshes);
    self.write_profile.grouped_ancestor_range_nodes += @intCast(grouped_ancestor_range_nodes);
    self.write_profile.grouped_node_body_writes += @intCast(grouped_node_body_writes);
    self.write_profile.grouped_vec_leaf_writes += @intCast(grouped_vec_leaf_writes);
    return true;
}

pub fn batchInsertWithMetadataTxn(self: anytype, txn: anytype, items: []const hbc_runtime.BatchInsertItem) !void {
    try batchInsertWithMetadataTxnOptions(self, txn, items, .{});
}

const DeferredVecLeafMapping = struct {
    vector_id: u64,
    leaf_id: u64,
};

fn putMissingDeferredVecLeafMappings(self: anytype, txn: anytype, mappings: []const DeferredVecLeafMapping) !usize {
    var writes: usize = 0;
    for (mappings) |mapping| {
        _ = self.getVecLeaf(txn, mapping.vector_id) catch |err| {
            if (!isNotFoundGeneric(err)) return err;
            try self.putVecLeaf(txn, mapping.vector_id, mapping.leaf_id);
            writes += 1;
            continue;
        };
    }
    return writes;
}

/// Bounded commits for bulk builds larger than one storage commit admits.
/// `budget` 0 disables rotation. The index type owns one of these as
/// `bulk_commit_rotation` and sets the budget only inside a bulk-publication
/// session, where intermediate commits are not published and an interrupted
/// build leaves the bulk-publish marker that forces a rebuild on reopen.
pub const BulkCommitRotation = struct {
    fresh_snapshot: bool = false,
    budget: u64 = 0,
    /// Builder's own estimate of bytes staged since the last commit.
    staged: u64 = 0,
    /// Measure the batch again once the scaled estimate reaches this.
    next_check: u64 = 0,
    /// Largest measured / estimated ratio seen; the estimate misses
    /// per-entry overhead and derived writes, so this only grows.
    ratio: f64 = 1,
    commits: u64 = 0,
};

fn beginBulkBuildBatch(self: anytype) @TypeOf(self.beginRuntimeBatchTxn()) {
    if (comptime @hasDecl(childType(@TypeOf(self)), "beginOfflineBulkBatch")) {
        if (self.bulk_commit_rotation.fresh_snapshot) return self.beginOfflineBulkBatch();
    }
    return self.beginRuntimeBatchTxn();
}

/// Notes `bytes` staged into `txn` by the bulk builder and, at or over the
/// budget, commits it and continues in a fresh runtime batch. Callers invoke
/// it only between complete writes (stored vectors, finished nodes).
fn bulkNoteStaged(self: anytype, txn: anytype, bytes: u64) !void {
    const Index = childType(@TypeOf(self));
    if (comptime !@hasField(Index, "bulk_commit_rotation")) return;
    if (comptime @TypeOf(txn) != *store.NamespaceBatch) return;
    const rotation = &self.bulk_commit_rotation;
    if (rotation.budget == 0) return;
    rotation.staged +|= bytes;
    if (rotation.next_check == 0) rotation.next_check = rotation.budget / 2;
    const scaled: u64 = @intFromFloat(@as(f64, @floatFromInt(rotation.staged)) * rotation.ratio);
    if (scaled < rotation.next_check) return;
    // Measuring can walk the batch, so do it only at halving checkpoints
    // toward the budget (a handful per commit), not on every write.
    const measured = (try txn.stagedBytes()) orelse scaled;
    if (rotation.staged > 0) rotation.ratio = @max(rotation.ratio, @as(f64, @floatFromInt(measured)) / @as(f64, @floatFromInt(rotation.staged)));
    if (measured + rotation.budget / 64 < rotation.budget) {
        rotation.next_check = measured + (rotation.budget - measured) / 2;
        return;
    }
    // On a failed commit the batch is still open; the caller aborts it.
    const commit_started = kmeans.monotonicNs();
    defer self.write_profile.bulk_projection_commit_ns += kmeans.monotonicNs() -| commit_started;
    try txn.commit();
    rotation.commits += 1;
    rotation.staged = 0;
    rotation.next_check = rotation.budget / 2;
    txn.* = beginBulkBuildBatch(self) catch |err| {
        txn.* = store.NamespaceBatch.inert(self.alloc);
        return err;
    };
}

/// Approximate bytes one finished bulk leaf of `count` members stages:
/// vector-to-leaf mappings, the member list and node body, and its RaBitQ
/// payload including extended codes.
fn bulkLeafStagedBytes(self: anytype, count: usize) u64 {
    const dims: u64 = self.config.dims;
    const n: u64 = count;
    const one_bit: u64 = @as(u64, rabitq.codeWidth(self.config.dims)) * 8 + 16;
    const ex: u64 = if (self.config.quantization_bits > 1)
        @as(u64, proto.RaBitQuantizedVectorSet.exWordsPerRow(self.config.dims, self.config.quantization_bits)) * 8 + 8
    else
        0;
    return n * (40 + one_bit + ex) + dims * 8 + 256;
}

/// Conservative estimate of everything a bulk build of `count` vectors
/// stages in one commit. Vector and metadata writes are counted exactly; the
/// tree phase (mappings, node bodies, payloads) measured up to ~4x the leaf
/// estimate, so it is inflated by that factor.
fn bulkBuildStagedBytes(self: anytype, count: usize, metadata_bytes: u64, store_vectors: bool) u64 {
    const vectors: u64 = if (store_vectors) @as(u64, count) * (@as(u64, self.config.dims) * 4 + 16) else 0;
    return vectors + metadata_bytes + @as(u64, count) * 16 + 4 * bulkLeafStagedBytes(self, count);
}

/// Bounded commits cost a read-back of committed nodes during tree
/// construction, so builds that comfortably fit one commit keep the single
/// transaction: switch only above three chunk budgets (three quarters of
/// the LSM commit backlog).
fn bulkBuildNeedsBoundedCommits(self: anytype, staged_estimate: u64, budget: u64) bool {
    _ = self;
    return staged_estimate > budget *| 3;
}

pub fn bulkBuildWithMetadata(
    self: anytype,
    items: []const hbc_runtime.BatchInsertItem,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !void {
    try bulkBuildWithMetadataOptions(self, items, .{}, now_fn, elapsed_fn);
}

pub fn bulkBuildWithMetadataOptions(
    self: anytype,
    items: []const hbc_runtime.BatchInsertItem,
    options: bulk_build.BulkBuildOptions,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !void {
    if (items.len == 0) return;

    const Index = childType(@TypeOf(self));
    if (comptime @hasField(Index, "bulk_commit_rotation") and @hasDecl(Index, "bulkCommitBudgetBytes") and
        @hasDecl(Index, "beginBulkIngestSession"))
    {
        const budget = self.bulkCommitBudgetBytes();
        if (budget != 0 and self.write_session_depth == 0) {
            var metadata_bytes: u64 = 0;
            for (items) |item| metadata_bytes += item.metadata.len + 16;
            if (bulkBuildNeedsBoundedCommits(self, bulkBuildStagedBytes(self, items.len, metadata_bytes, !options.skip_vector_store), budget))
                return bulkBuildWithMetadataBounded(self, items, options, budget, now_fn, elapsed_fn);
        }
    }

    const publishing = try beginPublishSearchStateIfSupported(self);
    errdefer abortPublishSearchStateIfSupported(self, publishing);
    var batch = try self.beginRuntimeBatchTxn();
    errdefer batch.abort();
    errdefer abortVectorCacheMutationsIfSupported(self);
    try bulkBuildWithMetadataTxnOptions(self, &batch, items, options, now_fn, elapsed_fn);
    try finalizeWriteTxnOptions(self, &batch, .{}, now_fn, elapsed_fn);
    const commit_start = now_fn();
    try markPublishSearchStateCommittingIfSupported(self, publishing);
    try batch.commit();
    self.write_profile.insert_commit_ns += elapsed_fn(commit_start);
    try finishPublishSearchStateIfSupported(self, publishing);
    seedRetainedVectorsAfterCommit(self, items, options);
}

/// A bulk build too large for one storage commit: stage it in commits of at
/// most `budget` bytes inside a bulk-publication session. Searches keep the
/// previous (empty) snapshot until the session finish publishes the tree.
fn bulkBuildWithMetadataBounded(
    self: anytype,
    items: []const hbc_runtime.BatchInsertItem,
    options: bulk_build.BulkBuildOptions,
    budget: u64,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !void {
    try self.beginBulkIngestSession();
    var session_open = true;
    errdefer if (session_open) self.abortBulkIngestSession();
    self.bulk_commit_rotation = .{ .budget = budget };
    // Keep `commits` as the last build's statistic.
    defer {
        self.bulk_commit_rotation.budget = 0;
        self.bulk_commit_rotation.staged = 0;
    }
    {
        var batch = try self.beginRuntimeBatchTxn();
        errdefer batch.abort();
        errdefer abortVectorCacheMutationsIfSupported(self);
        try bulkBuildWithMetadataTxnOptions(self, &batch, items, options, now_fn, elapsed_fn);
        try finalizeWriteTxnOptions(self, &batch, .{}, now_fn, elapsed_fn);
        const commit_start = now_fn();
        try batch.commit();
        self.write_profile.insert_commit_ns += elapsed_fn(commit_start);
    }
    self.bulk_commit_rotation.budget = 0;
    session_open = false;
    try self.finishBulkIngestSessionWithOptions(.{});
    seedRetainedVectorsAfterCommit(self, items, options);
}

/// Commit budget for a bulk build of `inputs`, or null when it fits in one
/// storage commit (or the index cannot stage across commits right now).
pub fn preparedBulkBuildCommitBudget(self: anytype, inputs: []const bulk_build.PreparedBulkBuildInput, options: bulk_build.BulkBuildOptions) ?u64 {
    const Index = childType(@TypeOf(self));
    if (comptime !(@hasField(Index, "bulk_commit_rotation") and @hasDecl(Index, "bulkCommitBudgetBytes") and
        @hasDecl(Index, "beginBulkIngestSession"))) return null;
    const budget = self.bulkCommitBudgetBytes();
    if (budget == 0 or self.write_session_depth != 0) return null;
    var metadata_bytes: u64 = 0;
    for (inputs) |input| metadata_bytes += input.metadata.len + 16;
    if (!bulkBuildNeedsBoundedCommits(self, bulkBuildStagedBytes(self, inputs.len, metadata_bytes, !options.skip_vector_store), budget)) return null;
    return budget;
}

/// Bulk build from prepared inputs, staged in commits of at most `budget`
/// bytes inside a bulk-publication session that this call owns. Use when
/// `preparedBulkBuildCommitBudget` returns a budget; smaller builds keep the
/// caller-owned single transaction (`bulkBuildPreparedInputsTxn`).
pub fn bulkBuildPreparedInputsBounded(
    self: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    options: bulk_build.BulkBuildOptions,
    budget: u64,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !void {
    if (inputs.len == 0) return;
    try self.beginBulkIngestSession();
    var session_open = true;
    errdefer if (session_open) self.abortBulkIngestSession();
    self.bulk_commit_rotation = .{ .budget = budget };
    // Keep `commits` as the last build's statistic.
    defer {
        self.bulk_commit_rotation.budget = 0;
        self.bulk_commit_rotation.staged = 0;
    }
    {
        var batch = try self.beginRuntimeBatchTxn();
        errdefer batch.abort();
        errdefer abortVectorCacheMutationsIfSupported(self);
        try bulkBuildPreparedInputsTxnOptions(self, &batch, inputs, options, now_fn, elapsed_fn);
        try finalizeWriteTxnOptions(self, &batch, .{}, now_fn, elapsed_fn);
        const commit_start = now_fn();
        try batch.commit();
        self.write_profile.insert_commit_ns += elapsed_fn(commit_start);
    }
    self.bulk_commit_rotation.budget = 0;
    session_open = false;
    try self.finishBulkIngestSessionWithOptions(.{});
}

pub const bulk_spool = @import("bulk_spool.zig");

pub const SpoolBuildOptions = struct {
    algorithm: enum { lloyd, emeans } = .lloyd,
    sample_bytes: usize = 8 * 1024 * 1024,
    terminal_bytes: usize = 8 * 1024 * 1024,
    compact_partition_bytes: usize = 0,
    prebind_parents: bool = true,
    commit_bytes: u64 = 8 * 1024 * 1024,
    check: ?*const fn (*anyopaque) anyerror!void = null,
    context: ?*anyopaque = null,

    fn checkActive(self: SpoolBuildOptions) !void {
        if (self.check) |check| try check(self.context.?);
    }
};

/// Constructs a fresh private index from an external exact-vector store.
/// The spool contains transformed vectors and is consumed by this call.
pub fn bulkBuildSpool(self: anytype, spool: *bulk_spool.Spool, root: bulk_spool.Spool.Partition, options: SpoolBuildOptions) !void {
    defer spool.remove(root);
    const initial_written = spool.written_bytes;
    const initial_compact = spool.compact_rows;
    const initial_read = spool.read_bytes;
    defer {
        self.write_profile.bulk_spool_partition_bytes += spool.written_bytes - initial_written;
        self.write_profile.bulk_spool_partition_read_bytes += spool.read_bytes - initial_read;
        self.write_profile.bulk_spool_compact_rows += spool.compact_rows - initial_compact;
    }
    if (spool.dims != self.config.dims) return error.InvalidDimensions;
    if (root.count == 0) return;
    if (self.metadata.active_count != 0 or self.write_session_depth != 0) return error.IndexNotEmpty;
    if (options.commit_bytes == 0 or self.config.leaf_size == 0 or (options.check != null and options.context == null)) return error.InvalidBulkBuildConfig;
    if (options.algorithm == .emeans and self.config.metric != .l2_squared) return error.EmeansRequiresL2;
    if (!root.identities_verified) try spool.verifyIdentities(self.alloc, root, .{ .check = options.check, .context = options.context });
    try self.beginBulkIngestSession();
    var session_open = true;
    errdefer if (session_open) self.abortBulkIngestSession();
    self.bulk_commit_rotation = .{ .budget = options.commit_bytes, .fresh_snapshot = true };
    defer {
        self.bulk_commit_rotation.budget = 0;
        self.bulk_commit_rotation.fresh_snapshot = false;
    }
    {
        var batch = try beginBulkBuildBatch(self);
        errdefer batch.abort();
        errdefer abortVectorCacheMutationsIfSupported(self);
        try self.bindTxnLike(&batch);
        try self.prepareEmptyPreparedBulkBuild(&batch, &.{});
        var built = try buildSpoolSubtree(self, &batch, spool, root, options, 0);
        defer built.deinit(self.alloc);
        if (built.member_count != root.count) return error.InvalidBulkSpoolCount;
        self.metadata.root_node = built.node_id;
        self.metadata.active_count = @intCast(root.count);
        const commit_started = kmeans.monotonicNs();
        defer self.write_profile.bulk_projection_commit_ns += kmeans.monotonicNs() -| commit_started;
        try finalizeWriteTxnOptions(self, &batch, .{}, nowNsU64Fixed, elapsedSinceU64Fixed);
        try batch.commit();
    }
    self.bulk_commit_rotation.budget = 0;
    // The next lifecycle boundary streams this private projection into its
    // native generation. Flushing commits is sufficient for that handoff.
    try self.finishBulkIngestSessionWithOptions(.{ .compact = false });
    session_open = false;
}

const spool_max_branches = 16;
const spool_buffer_bytes = 64 * 1024;
const spool_max_key = std.math.maxInt(u16);

fn buildSpoolSubtree(
    self: anytype,
    txn: anytype,
    spool: *bulk_spool.Spool,
    partition: bulk_spool.Spool.Partition,
    options: SpoolBuildOptions,
    parent_id: u64,
) anyerror!BuiltBulkNode {
    try options.checkActive();
    const leaf_size: usize = self.config.leaf_size;
    if (partition.count <= leaf_size) return buildSpoolLeaf(self, txn, spool, partition, options, parent_id);
    const row_bytes = @as(usize, self.config.dims) * @sizeOf(f32) + @sizeOf(bulk_build.PreparedBulkBuildInput) + @sizeOf(kmeans.Point) +
        @sizeOf(kmeans.Entry) + 4 * @sizeOf(usize) + @sizeOf(f32);
    const terminal_rows = (options.terminal_bytes -| partition.metadata_bytes) / row_bytes;
    if (partition.count <= terminal_rows) return buildSpoolLeaf(self, txn, spool, partition, options, parent_id);
    // Admit one small canonical region, then route only checked offsets in its
    // descendants. Large regions retain sequential full-vector partitions.
    var canonical: ?[]u8 = null;
    defer if (canonical) |bytes| {
        spool.canonical = null;
        std.crypto.secureZero(u8, bytes);
        self.alloc.free(bytes);
    };
    const encoded_bytes = std.math.add(u64, std.math.mul(u64, partition.count, @as(u64, self.config.dims) * 4 + 14) catch return error.InvalidBulkSpoolCount, partition.metadata_bytes) catch return error.InvalidBulkSpoolCount;
    if (spool.canonical == null and !partition.indirect and encoded_bytes <= options.compact_partition_bytes) {
        canonical = try spool.canonicalBytes(self.alloc, partition, @intCast(encoded_bytes));
        if (canonical.?.len != encoded_bytes) return error.InvalidBulkSpoolCount;
        spool.canonical = canonical;
        spool.read_bytes = std.math.add(u64, spool.read_bytes, encoded_bytes) catch return error.InvalidBulkSpoolCount;
    }
    const leaf_count = try std.math.divCeil(usize, partition.count, leaf_size);
    const branches = @min(leaf_count, std.math.clamp(self.config.branching_factor, 2, spool_max_branches));
    var partitions: [spool_max_branches]bulk_spool.Spool.Partition = undefined;
    try partitionBulkSpool(self, spool, partition, partitions[0..branches], leaf_count, options);
    spool.remove(partition);
    defer for (partitions[0..branches]) |child| spool.remove(child);

    const node_id = if (options.prebind_parents) self.nextNodeId() else 0;
    var children: [spool_max_branches]BuiltBulkNode = undefined;
    var initialized: usize = 0;
    defer for (children[0..initialized]) |*child| child.deinit(self.alloc);
    var level: u16 = 1;
    for (partitions[0..branches]) |child| {
        if (child.count == 0) continue;
        children[initialized] = try buildSpoolSubtree(self, txn, spool, child, options, node_id);
        spool.remove(child);
        level = @max(level, children[initialized].level + 1);
        initialized += 1;
    }
    var parent = try buildBulkParentFromNodeRangeWithIdentity(self, txn, children[0..initialized], level, if (options.prebind_parents) .{ .node_id = node_id, .parent_id = parent_id } else null);
    errdefer parent.deinit(self.alloc);
    try bulkNoteStaged(self, txn, @as(u64, self.config.dims) * 4 + branches * 64);
    return parent;
}

fn buildSpoolLeaf(self: anytype, txn: anytype, spool: *bulk_spool.Spool, partition: bulk_spool.Spool.Partition, options: SpoolBuildOptions, parent_id: u64) !BuiltBulkNode {
    var arena = @import("antfly_platform").scratch.erasingArena(&self.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const dims: usize = self.config.dims;
    const matrix = try a.alloc(f32, try std.math.mul(usize, partition.count, dims));
    const inputs = try a.alloc(bulk_build.PreparedBulkBuildInput, partition.count);
    const ids = try a.alloc(u64, partition.count);
    const key = try a.alloc(u8, spool_max_key);
    var reader = try spool.openInput(partition, try a.alloc(u8, spool_buffer_bytes));
    defer reader.close();
    for (inputs, ids, 0..) |*input, *id, i| {
        if (i % 256 == 0) try options.checkActive();
        const vector = matrix[i * dims ..][0..dims];
        const row = try spool.readRow(partition, &reader, key, vector, 0);
        id.* = row.id;
        input.* = .{ .vector_id = row.id, .vector = vector, .transformed = vector, .metadata = try a.dupe(u8, row.key) };
    }
    std.mem.sort(u64, ids, {}, std.sort.asc(u64));
    for (ids[1..], ids[0 .. ids.len - 1]) |id, previous| {
        if (id == previous) return error.DuplicateVectorId;
    }
    // The root census already proved global uniqueness without probing the
    // growing projection. Retain the local check as a corruption backstop.
    for (inputs) |input| {
        var encoded: [10]u8 = undefined;
        try self.appendNamespaced(txn, .vecs, hbc.encodeVecMetaKey(&encoded, input.vector_id), input.metadata);
        try bulkNoteStaged(self, txn, input.metadata.len + 16);
    }
    if (partition.count > self.config.leaf_size) {
        return buildBulkHierarchicalKmeansFromInputsWithParent(self, txn, inputs, options, parent_id);
    }
    self.write_profile.bulk_build_leaf_count += 1;
    const profile = &self.write_profile;
    profile.bulk_build_leaf_min_members = if (profile.bulk_build_leaf_count == 1) partition.count else @min(profile.bulk_build_leaf_min_members, partition.count);
    profile.bulk_build_leaf_max_members = @max(profile.bulk_build_leaf_max_members, partition.count);
    return buildBulkLeafWithMatrix(self, txn, self.nextNodeId(), inputs, parent_id, 0, matrix);
}

fn partitionBulkSpool(
    self: anytype,
    spool: *bulk_spool.Spool,
    partition: bulk_spool.Spool.Partition,
    partitions: []bulk_spool.Spool.Partition,
    leaf_count: usize,
    options: SpoolBuildOptions,
) !void {
    const clustering_started = kmeans.monotonicNs();
    defer self.write_profile.bulk_build_leaf_cluster_ns += kmeans.monotonicNs() -| clustering_started;
    var arena = @import("antfly_platform").scratch.erasingArena(&self.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const dims: usize = self.config.dims;
    const branches = partitions.len;
    const sample_count = @min(partition.count, @min(branches * 32, options.sample_bytes / (dims * @sizeOf(f32))));
    if (sample_count < branches) return error.BulkSpoolTrainingBudget;
    const sample = try a.alloc(f32, sample_count * dims);
    const points = try a.alloc(kmeans.Point, sample_count);
    const vector = try a.alloc(f32, dims);
    const key = try a.alloc(u8, spool_max_key);
    const read_buffer = try a.alloc(u8, spool_buffer_bytes);
    if (partition.sample_count >= sample_count) {
        var reader = try spool.openSample(partition, read_buffer);
        defer reader.close();
        for (points, 0..) |*point, row| {
            const value = sample[row * dims ..][0..dims];
            point.* = .{ .stable_id = try bulk_spool.readSample(&reader, value), .vector = value, .weight = 1 };
        }
    } else {
        var reader = try spool.openInput(partition, read_buffer);
        defer reader.close();
        for (0..partition.count) |i| {
            if (i % 256 == 0) try options.checkActive();
            const row = try spool.readRow(partition, &reader, key, vector, 0);
            const slot = if (i < sample_count) i else self.rng.intN(i + 1);
            if (slot >= sample_count) continue;
            const value = sample[slot * dims ..][0..dims];
            @memcpy(value, vector);
            points[slot] = .{ .stable_id = row.id, .vector = value, .weight = 1 };
        }
    }

    const centers = try a.alloc(f32, branches * dims);
    const started = kmeans.monotonicNs();
    const stats = try kmeans.run(.{
        .allocator = a,
        .emeans = options.algorithm == .emeans,
        .dims = dims,
        .metric = self.config.metric,
        .max_iter = self.config.kmeans_max_iter,
        .backend = .cpu,
        .update_strategy = self.config.kmeans_update_strategy,
    }, points, self.rng.intN(points.len), centers, try a.alloc(f32, centers.len), try a.alloc(usize, points.len), try a.alloc(f32, points.len), try a.alloc(usize, branches), try a.alloc(kmeans.Entry, points.len));
    recordKmeansRunStats(self, stats);
    self.write_profile.bulk_build_leaf_training_rows += points.len;
    self.write_profile.bulk_build_leaf_training_ns += kmeans.monotonicNs() -| started;

    const route_started = kmeans.monotonicNs();
    defer self.write_profile.bulk_build_leaf_route_ns += kmeans.monotonicNs() -| route_started;
    try routeBulkSpool(self, spool, partition, partitions, leaf_count, centers, false, options);
}

fn routeBulkSpool(
    self: anytype,
    spool: *bulk_spool.Spool,
    partition: bulk_spool.Spool.Partition,
    partitions: []bulk_spool.Spool.Partition,
    leaf_count: usize,
    centers: []const f32,
    balanced: bool,
    options: SpoolBuildOptions,
) anyerror!void {
    var arena = @import("antfly_platform").scratch.erasingArena(&self.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const dims: usize = self.config.dims;
    const branches = partitions.len;
    const read_buffer = try a.alloc(u8, spool_buffer_bytes);
    const key = try a.alloc(u8, spool_max_key);
    const vector = try a.alloc(f32, dims);
    var remaining: [spool_max_branches]usize = undefined;
    var outputs: [spool_max_branches]bulk_spool.Output = undefined;
    var opened: usize = 0;
    var closed: usize = 0;
    errdefer {
        for (partitions[0..closed]) |child| spool.remove(child);
        for (outputs[closed..opened]) |*output| output.abort();
    }
    var leaf_cursor: usize = 0;
    for (0..branches) |branch| {
        const quota = leaf_count / branches + @intFromBool(branch < leaf_count % branches);
        const extra = partition.count % leaf_count;
        remaining[branch] = quota * (partition.count / leaf_count) + @min(leaf_cursor + quota, extra) - @min(leaf_cursor, extra);
        leaf_cursor += quota;
        outputs[branch] = try spool.create(try a.alloc(u8, spool_buffer_bytes));
        outputs[branch].partition.indirect = spool.canonical != null;
        opened += 1;
        try outputs[branch].enableSample(self.alloc, spool_max_branches * 32, options.sample_bytes, self.rng.intN(std.math.maxInt(usize)));
    }

    var reader = try spool.openInput(partition, read_buffer);
    defer reader.close();
    var physical_offset: u64 = 0;
    for (0..partition.count) |i| {
        if (i % 256 == 0) try options.checkActive();
        const row = try spool.readRow(partition, &reader, key, vector, physical_offset);
        physical_offset += if (partition.indirect) 12 else 14 + row.key.len + dims * 4;
        var best: ?usize = null;
        var best_distance = std.math.inf(f32);
        for (remaining[0..branches], 0..) |capacity, branch| {
            if (balanced and capacity == 0) continue;
            const distance = vec.distance(vector, centers[branch * dims ..][0..dims], self.config.metric);
            if (best == null or distance < best_distance) {
                best = branch;
                best_distance = distance;
            }
        }
        const branch = best orelse return error.InvalidBulkSpoolCount;
        try outputs[branch].appendLocated(row.id, row.key, vector, row.offset);
        if (balanced) remaining[branch] -= 1;
    }
    for (outputs[0..opened], partitions) |*output, *child| {
        child.* = try output.finish();
        closed += 1;
    }

    if (!balanced) {
        const max_count = for (partitions) |child| {
            if (child.count > partition.count - @max(1, partition.count / 4)) break child.count;
        } else 0;
        if (max_count != 0) {
            for (partitions) |child| spool.remove(child);
            return routeBulkSpool(self, spool, partition, partitions, leaf_count, centers, true, options);
        }
    }
}

pub fn bulkBuildWithMetadataTxn(self: anytype, txn: anytype, items: []const hbc_runtime.BatchInsertItem) !void {
    try bulkBuildWithMetadataTxnOptions(self, txn, items, .{}, nowNsU64Fixed, elapsedSinceU64Fixed);
}

pub fn bulkBuildPreparedInputsTxn(self: anytype, txn: anytype, inputs: []const bulk_build.PreparedBulkBuildInput) !void {
    try bulkBuildPreparedInputsTxnOptions(self, txn, inputs, .{}, nowNsU64Fixed, elapsedSinceU64Fixed);
}

pub fn bulkBuildPreparedInputsTxnOptions(
    self: anytype,
    txn: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    options: bulk_build.BulkBuildOptions,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !void {
    if (inputs.len == 0) return;
    try self.bindTxnLike(txn);
    const algo = options.algo orelse self.config.bulk_build_algo;
    if (algo == .emeans) {
        if (self.config.metric != .l2_squared) return error.EmeansRequiresL2;
        if (self.config.kmeans_backend == .metal) return error.EmeansRequiresCpu;
    }
    if (algo == .emeans or (algo == .kmeans and self.config.bulk_build_training_sample_size != 0)) {
        const dims: usize = @intCast(self.config.dims);
        for (inputs) |input| try kmeans.validateClusteringVector(input.transformed, dims);
        const sample_size = self.config.bulk_build_training_sample_size;
        const cluster_count = std.math.divCeil(usize, inputs.len, @max(@as(usize, 1), self.config.leaf_size)) catch unreachable;
        if (sample_size != 0 and (sample_size < cluster_count or sample_size > inputs.len)) return error.InvalidBulkTrainingSample;
    }
    try self.prepareEmptyPreparedBulkBuild(txn, inputs);

    const sorted_indexes = try self.alloc.alloc(usize, inputs.len);
    defer self.alloc.free(sorted_indexes);
    for (sorted_indexes, 0..) |*idx, i| idx.* = i;
    std.mem.sort(usize, sorted_indexes, inputs, struct {
        fn lessThan(ctx: []const bulk_build.PreparedBulkBuildInput, a: usize, b: usize) bool {
            return ctx[a].vector_id < ctx[b].vector_id;
        }
    }.lessThan);

    const store_start = now_fn();
    for (sorted_indexes) |input_idx| {
        self.invalidateVectorCache(inputs[input_idx].vector_id);
    }
    for (sorted_indexes) |input_idx| {
        const input = inputs[input_idx];
        if (input.metadata.len > 0) {
            var key_buf: [10]u8 = undefined;
            try self.appendNamespaced(txn, .vecs, hbc.encodeVecMetaKey(&key_buf, input.vector_id), input.metadata);
            try bulkNoteStaged(self, txn, input.metadata.len + 16);
        }
    }
    if (!options.skip_vector_store) {
        for (sorted_indexes) |input_idx| {
            const input = inputs[input_idx];
            var key_buf: [10]u8 = undefined;
            try self.appendNamespaced(txn, .vecs, hbc.encodeVecKey(&key_buf, input.vector_id), std.mem.sliceAsBytes(input.vector));
            try bulkNoteStaged(self, txn, input.vector.len * @sizeOf(f32) + 16);
        }
    } else if (shouldSeedRetainedVectorCacheOnSkipStore(self)) {
        for (sorted_indexes) |input_idx| {
            const input = inputs[input_idx];
            _ = self.cacheVector(input.vector_id, input.vector) catch {};
        }
    }
    self.write_profile.bulk_build_store_ns += elapsed_fn(store_start);

    const build_start = now_fn();
    var built = switch (algo) {
        .recursive => try self.buildBulkRecursiveFromInputs(txn, inputs),
        .hilbert_seeded => try self.buildBulkHilbertSeeded(txn, inputs),
        .doc_key_seeded => try self.buildBulkDocKeySeeded(txn, inputs),
        .kmeans => try self.buildBulkKmeansFromInputs(txn, inputs),
        .emeans => try buildBulkClusteredFromInputs(self, txn, inputs, true),
    };
    defer built.deinit(self.alloc);
    self.write_profile.bulk_build_tree_ns += elapsed_fn(build_start);
    self.metadata.root_node = built.node_id;
    self.metadata.active_count = @intCast(inputs.len);
}

pub fn bulkBuildWithMetadataTxnOptions(
    self: anytype,
    txn: anytype,
    items: []const hbc_runtime.BatchInsertItem,
    options: bulk_build.BulkBuildOptions,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !void {
    if (items.len == 0) return;
    try self.bindTxnLike(txn);
    try self.prepareEmptyBulkBuild(txn, items);

    var inputs = try self.alloc.alloc(bulk_build.PreparedBulkBuildInput, items.len);
    defer self.alloc.free(inputs);
    const dims: usize = @intCast(self.config.dims);
    const all_pretransformed = blk: {
        for (items) |item| {
            if (item.transformed == null) break :blk false;
        }
        break :blk true;
    };
    const transformed_storage = if (all_pretransformed)
        null
    else
        try self.alloc.alloc(f32, items.len * dims);
    defer if (transformed_storage) |storage| self.alloc.free(storage);

    for (items, 0..) |item, i| {
        const transformed = if (item.transformed) |existing|
            existing
        else blk: {
            const storage = transformed_storage.?;
            const transformed_slot = storage[i * dims ..][0..dims];
            break :blk self.transformVector(item.vector, transformed_slot);
        };

        inputs[i] = .{
            .vector_id = item.vector_id,
            .vector = item.vector,
            .transformed = transformed,
            .metadata = item.metadata,
        };
    }

    try bulkBuildPreparedInputsTxnOptions(self, txn, inputs, options, now_fn, elapsed_fn);
}

pub fn buildBulkRecursiveFromInputs(
    self: anytype,
    txn: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
) !BuiltBulkNode {
    const indexes = try self.alloc.alloc(usize, inputs.len);
    defer self.alloc.free(indexes);
    for (indexes, 0..) |*index, i| index.* = i;
    const assignments = try self.alloc.alloc(u8, inputs.len);
    defer self.alloc.free(assignments);
    const distances = try self.alloc.alloc(f32, inputs.len);
    defer self.alloc.free(distances);
    const offsets = try self.alloc.alloc(usize, inputs.len);
    defer self.alloc.free(offsets);
    const partitioned_indexes = try self.alloc.alloc(usize, inputs.len);
    defer self.alloc.free(partitioned_indexes);

    var scratch = BulkRecursiveScratch{
        .assignments = assignments,
        .distances = distances,
        .offsets = offsets,
        .partitioned_indexes = partitioned_indexes,
    };
    return try buildBulkSubtreeRecursive(self, txn, inputs, indexes, &scratch, 0, 0);
}

pub fn buildBulkHilbertSeeded(
    self: anytype,
    txn: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
) !BuiltBulkNode {
    const Entry = struct {
        input: bulk_build.PreparedBulkBuildInput,
        embedding: []const u8,
    };

    const entries = try self.alloc.alloc(Entry, inputs.len);
    defer self.alloc.free(entries);
    const hilbert = try self.getHilbert();
    const embedding_len = hilbert.byteLen();
    const embeddings = try self.alloc.alloc(u8, inputs.len * embedding_len);
    defer self.alloc.free(embeddings);
    const coords = try self.alloc.alloc(u32, hilbert.dimension);
    defer self.alloc.free(coords);

    for (inputs, 0..) |input, i| {
        const embedding = embeddings[i * embedding_len ..][0..embedding_len];
        try hilbert.encodeVecBytesInto(input.transformed, coords, embedding);
        entries[i] = .{
            .input = input,
            .embedding = embedding,
        };
    }
    std.mem.sort(Entry, entries, {}, struct {
        fn lessThan(_: void, a: Entry, b: Entry) bool {
            return std.mem.order(u8, a.embedding, b.embedding) == .lt;
        }
    }.lessThan);

    var current_count: usize = 0;
    var current = try self.alloc.alloc(BuiltBulkNode, entries.len);
    defer {
        for (current[0..current_count]) |*node| node.deinit(self.alloc);
        self.alloc.free(current);
    }

    const leaf_groups = try bulk_build.planBalancedGroupSizes(self.alloc, entries.len, @max(@as(usize, 1), self.config.leaf_size));
    defer self.alloc.free(leaf_groups);

    var entry_cursor: usize = 0;
    for (leaf_groups) |group_size| {
        const node_id = self.nextNodeId();
        var group_inputs = try self.alloc.alloc(bulk_build.PreparedBulkBuildInput, group_size);
        errdefer self.alloc.free(group_inputs);
        for (0..group_size) |i| {
            group_inputs[i] = entries[entry_cursor + i].input;
        }
        current[current_count] = try buildBulkLeaf(self, txn, node_id, group_inputs, 0, 0);
        self.alloc.free(group_inputs);
        current_count += 1;
        entry_cursor += group_size;
    }

    var current_level: u16 = 0;
    while (current_count > 1) {
        current_level += 1;
        const branch_groups = try bulk_build.planBalancedGroupSizes(self.alloc, current_count, @max(@as(usize, 2), self.config.branching_factor));
        errdefer self.alloc.free(branch_groups);

        var next = try self.alloc.alloc(BuiltBulkNode, branch_groups.len);
        var next_count: usize = 0;
        errdefer {
            for (next[0..next_count]) |*node| node.deinit(self.alloc);
            self.alloc.free(next);
        }

        var child_cursor: usize = 0;
        for (branch_groups) |group_size| {
            const node_id = self.nextNodeId();
            var child_ids = try self.alloc.alloc(u64, group_size);
            errdefer self.alloc.free(child_ids);

            const centroid = try self.alloc.alloc(f32, self.config.dims);
            errdefer self.alloc.free(centroid);
            @memset(centroid, 0);

            var merged_range: ?types.NodeSplitRange = null;
            errdefer if (merged_range) |*owned| owned.deinit(self.alloc);

            for (0..group_size) |i| {
                const child = &current[child_cursor + i];
                child_ids[i] = child.node_id;
                addWeightedVector(centroid, child.centroid, child.member_count);
                try self.updateParent(txn, child.node_id, node_id);
                if (merged_range == null) {
                    if (child.range) |range| merged_range = try range.clone(self.alloc);
                } else {
                    var old_range = merged_range;
                    merged_range = try bulk_build.mergeNodeSplitRanges(self.alloc, old_range, child.range);
                    if (old_range) |*owned| owned.deinit(self.alloc);
                }
            }
            const member_count = sumBulkMemberCounts(current[child_cursor .. child_cursor + group_size]);
            vec.scale(1.0 / @as(f32, @floatFromInt(member_count)), centroid);
            normalizeCentroidForMetric(self, centroid);

            var node = types.Node{
                .id = node_id,
                .is_leaf = false,
                .level = current_level,
                .parent = 0,
                .centroid = centroid,
                .children = child_ids,
                .members = &.{},
            };
            node.covering_radius = try computeInternalCoveringRadius(self, txn, &node);
            try self.saveNodeBody(txn, &node);
            try self.putNodeSplitRange(txn, node_id, if (merged_range) |*owned| owned else null);
            self.alloc.free(child_ids);

            next[next_count] = .{
                .node_id = node_id,
                .centroid = centroid,
                .range = merged_range,
                .level = current_level,
                .member_count = member_count,
                .covering_radius = node.covering_radius,
            };
            next_count += 1;
            child_cursor += group_size;
        }
        self.alloc.free(branch_groups);

        for (current[0..current_count]) |*node| node.deinit(self.alloc);
        self.alloc.free(current);
        current = next;
        current_count = next_count;
    }

    return .{
        .node_id = current[0].node_id,
        .centroid = try self.alloc.dupe(f32, current[0].centroid),
        .range = if (current[0].range) |range| try range.clone(self.alloc) else null,
        .level = current[0].level,
        .member_count = current[0].member_count,
        .covering_radius = current[0].covering_radius,
    };
}

pub fn buildBulkDocKeySeeded(
    self: anytype,
    txn: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
) !BuiltBulkNode {
    const Entry = struct {
        input: bulk_build.PreparedBulkBuildInput,
    };

    const entries = try self.alloc.alloc(Entry, inputs.len);
    defer self.alloc.free(entries);
    for (inputs, 0..) |input, i| entries[i] = .{ .input = input };

    std.mem.sort(Entry, entries, {}, struct {
        fn lessThan(_: void, a: Entry, b: Entry) bool {
            return switch (std.mem.order(u8, a.input.metadata, b.input.metadata)) {
                .lt => true,
                .eq => a.input.vector_id < b.input.vector_id,
                .gt => false,
            };
        }
    }.lessThan);

    var current_count: usize = 0;
    var current = try self.alloc.alloc(BuiltBulkNode, entries.len);
    defer {
        for (current[0..current_count]) |*node| node.deinit(self.alloc);
        self.alloc.free(current);
    }

    const leaf_groups = try bulk_build.planBalancedGroupSizes(self.alloc, entries.len, @max(@as(usize, 1), self.config.leaf_size));
    defer self.alloc.free(leaf_groups);

    var entry_cursor: usize = 0;
    for (leaf_groups) |group_size| {
        const node_id = self.nextNodeId();
        var group_inputs = try self.alloc.alloc(bulk_build.PreparedBulkBuildInput, group_size);
        errdefer self.alloc.free(group_inputs);
        for (0..group_size) |i| {
            group_inputs[i] = entries[entry_cursor + i].input;
        }
        current[current_count] = try buildBulkLeaf(self, txn, node_id, group_inputs, 0, 0);
        self.alloc.free(group_inputs);
        current_count += 1;
        entry_cursor += group_size;
    }

    return try buildBulkParentLevels(self, txn, current, current_count);
}

pub fn buildBulkKmeansFromInputs(
    self: anytype,
    txn: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
) !BuiltBulkNode {
    return buildBulkClusteredFromInputs(self, txn, inputs, false);
}

fn buildBulkClusteredFromInputs(
    self: anytype,
    txn: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    emeans: bool,
) !BuiltBulkNode {
    if (emeans and self.config.metric != .l2_squared) return error.EmeansRequiresL2;
    if (emeans and self.config.kmeans_backend == .metal) return error.EmeansRequiresCpu;
    if (inputs.len == 0) return error.TooFewVectors;
    if (inputs.len <= self.config.leaf_size) {
        return try buildBulkLeaf(self, txn, self.nextNodeId(), inputs, 0, 0);
    }

    const leaf_size = @max(@as(usize, 1), self.config.leaf_size);
    const cluster_count = std.math.divCeil(usize, inputs.len, leaf_size) catch unreachable;
    const dims: usize = @intCast(self.config.dims);

    const points = try self.alloc.alloc(kmeans.Point, inputs.len);
    defer self.alloc.free(points);
    for (points, inputs) |*point, input| {
        point.* = .{
            .stable_id = input.vector_id,
            .vector = input.transformed,
            .weight = 1,
        };
    }

    // Prepared bulk callers normally own one contiguous transformed matrix.
    // Preserve the Metal assignment fast path without cloning that entire
    // matrix; non-contiguous callers remain correct through the CPU backend.
    const dense_vectors: ?[]const f32 = blk: {
        if (inputs.len == 0 or inputs[0].transformed.len != dims) break :blk null;
        const base = inputs[0].transformed.ptr;
        for (inputs, 0..) |input, i| {
            if (input.transformed.len != dims or input.transformed.ptr != base + i * dims) break :blk null;
        }
        break :blk base[0 .. inputs.len * dims];
    };

    const assignments = try self.alloc.alloc(usize, inputs.len);
    defer self.alloc.free(assignments);
    const distances = try self.alloc.alloc(f32, inputs.len);
    defer self.alloc.free(distances);
    const counts = try self.alloc.alloc(usize, cluster_count);
    defer self.alloc.free(counts);
    const centroids = try self.alloc.alloc(f32, cluster_count * dims);
    defer self.alloc.free(centroids);
    const next_centroids = try self.alloc.alloc(f32, cluster_count * dims);
    defer self.alloc.free(next_centroids);
    const entries = try self.alloc.alloc(kmeans.Entry, inputs.len);
    defer self.alloc.free(entries);

    const sample_size = self.config.bulk_build_training_sample_size;
    if (sample_size != 0 and (sample_size < cluster_count or sample_size > points.len)) {
        return error.InvalidBulkTrainingSample;
    }
    const sampled = sample_size != 0 and sample_size < points.len;
    const cluster_started = kmeans.monotonicNs();
    const sample = if (sampled) try self.alloc.dupe(kmeans.Point, points[0..sample_size]) else null;
    defer if (sample) |values| self.alloc.free(values);
    if (sample) |values| {
        // Reservoir sampling gives every row equal inclusion probability
        // without assuming that Parquet row groups are shuffled.
        for (sample_size..points.len) |i| {
            const slot = self.rng.intN(i + 1);
            if (slot < sample_size) values[slot] = points[i];
        }
    }
    const training = sample orelse points;
    const config: kmeans.RunConfig = .{
        .emeans = emeans,
        .allocator = self.alloc,
        .dims = dims,
        .metric = self.config.metric,
        .max_iter = self.config.kmeans_max_iter,
        .backend = self.config.kmeans_backend,
        .update_strategy = self.config.kmeans_update_strategy,
        .dense_vectors = if (sampled) null else dense_vectors,
    };
    const stats = try kmeans.run(config, training, self.rng.intN(training.len), centroids, next_centroids, assignments[0..training.len], distances[0..training.len], counts, entries[0..training.len]);
    const trained = kmeans.monotonicNs();
    recordKmeansRunStats(self, stats);
    if (sampled) {
        recordKmeansRunStats(self, try kmeans.assignFixedCenters(config, points, centroids, assignments, distances, entries));
    }
    if (comptime @hasField(childType(@TypeOf(self)), "write_profile")) {
        const finished = kmeans.monotonicNs();
        self.write_profile.bulk_build_leaf_cluster_ns += finished -| cluster_started;
        self.write_profile.bulk_build_leaf_training_rows = training.len;
        self.write_profile.bulk_build_leaf_training_ns += trained -| cluster_started;
        self.write_profile.bulk_build_leaf_route_ns += if (sampled) finished -| trained else 0;
    }

    var current_count: usize = 0;
    var current = try self.alloc.alloc(BuiltBulkNode, inputs.len);
    defer {
        for (current[0..current_count]) |*node| node.deinit(self.alloc);
        self.alloc.free(current);
    }

    var cluster_start: usize = 0;
    while (cluster_start < entries.len) {
        const cluster = entries[cluster_start].cluster;
        var cluster_end = cluster_start + 1;
        while (cluster_end < entries.len and entries[cluster_end].cluster == cluster) : (cluster_end += 1) {}

        const cluster_len = cluster_end - cluster_start;
        const leaf_groups = try bulk_build.planBalancedGroupSizes(self.alloc, cluster_len, leaf_size);
        errdefer self.alloc.free(leaf_groups);

        var entry_cursor = cluster_start;
        for (leaf_groups) |group_size| {
            const node_id = self.nextNodeId();
            var group_inputs = try self.alloc.alloc(bulk_build.PreparedBulkBuildInput, group_size);
            errdefer self.alloc.free(group_inputs);
            for (0..group_size) |i| {
                group_inputs[i] = inputs[entries[entry_cursor + i].point_index];
            }
            current[current_count] = try buildBulkLeaf(self, txn, node_id, group_inputs, 0, 0);
            self.alloc.free(group_inputs);
            current_count += 1;
            if (comptime @hasField(childType(@TypeOf(self)), "write_profile")) {
                const profile = &self.write_profile;
                profile.bulk_build_leaf_min_members = if (profile.bulk_build_leaf_count == 0)
                    group_size
                else
                    @min(profile.bulk_build_leaf_min_members, group_size);
                profile.bulk_build_leaf_max_members = @max(profile.bulk_build_leaf_max_members, group_size);
                profile.bulk_build_leaf_count += 1;
            }
            entry_cursor += group_size;
        }
        self.alloc.free(leaf_groups);

        cluster_start = cluster_end;
    }

    return try buildBulkKmeansParentLevels(self, txn, current, current_count);
}

/// Builds a learned k-way hierarchy without comparing every vector against
/// every final leaf. The spooled builder reuses this partitioning and the
/// native leaf writers inside bounded terminal regions.
pub fn buildBulkHierarchicalKmeansFromInputs(
    self: anytype,
    txn: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
) !BuiltBulkNode {
    return buildBulkHierarchicalKmeansFromInputsOptions(self, txn, inputs, null);
}

fn buildBulkHierarchicalKmeansFromInputsOptions(
    self: anytype,
    txn: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    options: ?SpoolBuildOptions,
) !BuiltBulkNode {
    return buildBulkHierarchicalKmeansFromInputsWithParent(self, txn, inputs, options, 0);
}

fn buildBulkHierarchicalKmeansFromInputsWithParent(
    self: anytype,
    txn: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    options: ?SpoolBuildOptions,
    parent_id: u64,
) !BuiltBulkNode {
    if (inputs.len == 0) return error.TooFewVectors;
    const dims: usize = @intCast(self.config.dims);
    const leaf_size = @max(@as(usize, 1), self.config.leaf_size);
    const max_clusters = @min(
        @max(@as(usize, 2), if (options != null) @min(self.config.branching_factor, spool_max_branches) else self.config.branching_factor),
        std.math.divCeil(usize, inputs.len, leaf_size) catch unreachable,
    );

    const indexes = try self.alloc.alloc(usize, inputs.len);
    defer self.alloc.free(indexes);
    for (indexes, 0..) |*index, i| index.* = i;

    const points = try self.alloc.alloc(kmeans.Point, inputs.len);
    defer self.alloc.free(points);
    const assignments = try self.alloc.alloc(usize, inputs.len);
    defer self.alloc.free(assignments);
    const distances = try self.alloc.alloc(f32, inputs.len);
    defer self.alloc.free(distances);
    const counts = try self.alloc.alloc(usize, max_clusters);
    defer self.alloc.free(counts);
    const centroids = try self.alloc.alloc(f32, max_clusters * dims);
    defer self.alloc.free(centroids);
    const next_centroids = try self.alloc.alloc(f32, max_clusters * dims);
    defer self.alloc.free(next_centroids);
    const entries = try self.alloc.alloc(kmeans.Entry, inputs.len);
    defer self.alloc.free(entries);
    const partitioned_indexes = try self.alloc.alloc(usize, inputs.len);
    defer self.alloc.free(partitioned_indexes);
    var scratch: BulkHierarchicalKmeansScratch = .{
        .points = points,
        .assignments = assignments,
        .distances = distances,
        .counts = counts,
        .centroids = centroids,
        .next_centroids = next_centroids,
        .entries = entries,
        .partitioned_indexes = partitioned_indexes,
    };

    const target_leaf_count = std.math.divCeil(usize, inputs.len, leaf_size) catch unreachable;
    return try buildBulkHierarchicalKmeansSubtree(self, txn, inputs, indexes, target_leaf_count, &scratch, options, parent_id);
}

fn buildBulkHierarchicalKmeansSubtree(
    self: anytype,
    txn: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    indexes: []usize,
    target_leaf_count: usize,
    scratch: *BulkHierarchicalKmeansScratch,
    options: ?SpoolBuildOptions,
    parent_id: u64,
) !BuiltBulkNode {
    if (options) |config| try config.checkActive();
    const leaf_size = @max(@as(usize, 1), self.config.leaf_size);
    if (target_leaf_count == 1) {
        if (indexes.len > leaf_size) return error.UnbalancedBulkSplit;
        if (comptime @hasField(childType(@TypeOf(self)), "write_profile")) {
            if (options != null) {
                self.write_profile.bulk_build_leaf_count += 1;
                const profile = &self.write_profile;
                profile.bulk_build_leaf_min_members = if (profile.bulk_build_leaf_count == 1) indexes.len else @min(profile.bulk_build_leaf_min_members, indexes.len);
                profile.bulk_build_leaf_max_members = @max(profile.bulk_build_leaf_max_members, indexes.len);
            }
        }
        if (comptime @hasDecl(childType(@TypeOf(self)), "putNamespaced")) {
            return buildBulkLeafIndexed(self, txn, self.nextNodeId(), inputs, indexes, parent_id, 0);
        }
        const selected = try self.alloc.alloc(bulk_build.PreparedBulkBuildInput, indexes.len);
        defer self.alloc.free(selected);
        for (selected, indexes) |*out, input_index| out.* = inputs[input_index];
        return buildBulkLeaf(self, txn, self.nextNodeId(), selected, parent_id, 0);
    }

    const dims: usize = @intCast(self.config.dims);
    const cluster_count = @min(
        @max(@as(usize, 2), if (options != null) @min(self.config.branching_factor, spool_max_branches) else self.config.branching_factor),
        target_leaf_count,
    );
    const points = scratch.points[0..indexes.len];
    for (points, indexes) |*point, input_index| point.* = .{
        .stable_id = inputs[input_index].vector_id,
        .vector = inputs[input_index].transformed,
        .weight = 1,
    };

    const sample_size = if (options) |config| @min(points.len, @min(cluster_count * 32, config.sample_bytes / (dims * @sizeOf(f32)))) else points.len;
    if (sample_size < cluster_count) return error.BulkSpoolTrainingBudget;
    const sample = if (sample_size < points.len) try self.alloc.dupe(kmeans.Point, points[0..sample_size]) else null;
    defer if (sample) |values| self.alloc.free(values);
    if (sample) |values| {
        for (sample_size..points.len) |i| {
            const slot = self.rng.intN(i + 1);
            if (slot < sample_size) values[slot] = points[i];
        }
    }
    const training = sample orelse points;
    const training_started = kmeans.monotonicNs();
    const stats = try kmeans.run(.{
        .allocator = self.alloc,
        .emeans = if (options) |config| config.algorithm == .emeans else false,
        .dims = dims,
        .metric = self.config.metric,
        .max_iter = self.config.kmeans_max_iter,
        // Subtrees are index views over the caller-owned matrix. The CPU
        // backend accepts those views without cloning the source matrix.
        .backend = .cpu,
        .update_strategy = self.config.kmeans_update_strategy,
        .dense_vectors = null,
    }, training, self.rng.intN(training.len), scratch.centroids[0 .. cluster_count * dims], scratch.next_centroids[0 .. cluster_count * dims], scratch.assignments[0..training.len], scratch.distances[0..training.len], scratch.counts[0..cluster_count], scratch.entries[0..training.len]);
    recordKmeansRunStats(self, stats);
    if (comptime @hasField(childType(@TypeOf(self)), "write_profile")) {
        if (options != null) {
            self.write_profile.bulk_build_leaf_training_rows += training.len;
            const training_ns = kmeans.monotonicNs() -| training_started;
            self.write_profile.bulk_build_leaf_training_ns += training_ns;
            self.write_profile.bulk_build_leaf_cluster_ns += training_ns;
        }
    }

    const child_leaf_counts = try self.alloc.alloc(usize, cluster_count);
    defer self.alloc.free(child_leaf_counts);
    const group_sizes = try self.alloc.alloc(usize, cluster_count);
    defer self.alloc.free(group_sizes);
    const base_leaf_count = target_leaf_count / cluster_count;
    const extra_leaf_count = target_leaf_count % cluster_count;
    var leaf_cursor: usize = 0;
    const base_leaf_size = indexes.len / target_leaf_count;
    const extra_vector_count = indexes.len % target_leaf_count;
    for (child_leaf_counts, group_sizes, 0..) |*child_leaves, *group_size, cluster| {
        child_leaves.* = base_leaf_count + @intFromBool(cluster < extra_leaf_count);
        const next_leaf_cursor = leaf_cursor + child_leaves.*;
        group_size.* = child_leaves.* * base_leaf_size +
            @min(next_leaf_cursor, extra_vector_count) - @min(leaf_cursor, extra_vector_count);
        leaf_cursor = next_leaf_cursor;
    }
    if (leaf_cursor != target_leaf_count) return error.UnbalancedBulkSplit;

    const route_started = kmeans.monotonicNs();
    try assignBalancedHierarchicalKmeansGroups(
        self,
        points,
        scratch.centroids[0 .. cluster_count * dims],
        group_sizes,
        scratch.assignments[0..indexes.len],
        scratch.distances[0..indexes.len],
        scratch.counts[0..cluster_count],
        scratch.partitioned_indexes[0..indexes.len],
    );
    const write_positions = try self.alloc.alloc(usize, cluster_count);
    defer self.alloc.free(write_positions);
    var write_cursor: usize = 0;
    for (write_positions, group_sizes) |*position, group_size| {
        position.* = write_cursor;
        write_cursor += group_size;
    }
    if (write_cursor != indexes.len) return error.UnbalancedBulkSplit;
    for (scratch.assignments[0..indexes.len], 0..) |cluster, local_index| {
        if (cluster >= cluster_count or write_positions[cluster] >= indexes.len) return error.UnbalancedBulkSplit;
        scratch.partitioned_indexes[write_positions[cluster]] = indexes[local_index];
        write_positions[cluster] += 1;
    }
    @memcpy(indexes, scratch.partitioned_indexes[0..indexes.len]);

    if (comptime @hasField(childType(@TypeOf(self)), "write_profile")) {
        if (options != null) {
            const route_ns = kmeans.monotonicNs() -| route_started;
            self.write_profile.bulk_build_leaf_route_ns += route_ns;
            self.write_profile.bulk_build_leaf_cluster_ns += route_ns;
        }
    }
    const prebind = if (options) |config| config.prebind_parents else true;
    const node_id = if (prebind) self.nextNodeId() else 0;
    const children = try self.alloc.alloc(BuiltBulkNode, cluster_count);
    var child_count: usize = 0;
    defer {
        for (children[0..child_count]) |*child| child.deinit(self.alloc);
        self.alloc.free(children);
    }
    var index_start: usize = 0;
    var parent_level: u16 = 1;
    for (group_sizes, child_leaf_counts) |group_size, child_target_leaf_count| {
        children[child_count] = try buildBulkHierarchicalKmeansSubtree(
            self,
            txn,
            inputs,
            indexes[index_start .. index_start + group_size],
            child_target_leaf_count,
            scratch,
            options,
            node_id,
        );
        parent_level = @max(parent_level, children[child_count].level +| 1);
        child_count += 1;
        index_start += group_size;
    }
    var parent = try buildBulkParentFromNodeRangeWithIdentity(self, txn, children, parent_level, if (prebind) .{ .node_id = node_id, .parent_id = parent_id } else null);
    errdefer parent.deinit(self.alloc);
    if (options != null) try bulkNoteStaged(self, txn, @as(u64, self.config.dims) * 4 + cluster_count * 64);
    return parent;
}

fn assignBalancedHierarchicalKmeansGroups(
    self: anytype,
    points: []const kmeans.Point,
    centroids: []const f32,
    capacities: []const usize,
    assignments: []usize,
    margins: []f32,
    counts: []usize,
    order: []usize,
) !void {
    const dims: usize = @intCast(self.config.dims);
    if (points.len != assignments.len or points.len != margins.len or points.len != order.len or
        capacities.len != counts.len or centroids.len != capacities.len * dims)
        return error.BufferTooSmall;

    for (points, 0..) |point, point_index| {
        var best = std.math.inf(f32);
        var second = std.math.inf(f32);
        for (0..capacities.len) |cluster| {
            const centroid = centroids[cluster * dims ..][0..dims];
            const distance = vec.distance(point.vector, centroid, self.config.metric);
            if (distance < best) {
                second = best;
                best = distance;
            } else if (distance < second) {
                second = distance;
            }
        }
        const margin = second - best;
        margins[point_index] = if (std.math.isFinite(margin)) margin else 0;
        order[point_index] = point_index;
    }
    const SortContext = struct { margins: []const f32, points: []const kmeans.Point };
    std.mem.sort(usize, order, SortContext{ .margins = margins, .points = points }, struct {
        fn lessThan(context: SortContext, a: usize, b: usize) bool {
            if (context.margins[a] != context.margins[b]) return context.margins[a] > context.margins[b];
            return context.points[a].stable_id < context.points[b].stable_id;
        }
    }.lessThan);

    @memset(counts, 0);
    for (order) |point_index| {
        var selected: ?usize = null;
        var selected_distance = std.math.inf(f32);
        for (0..capacities.len) |cluster| {
            if (counts[cluster] >= capacities[cluster]) continue;
            const centroid = centroids[cluster * dims ..][0..dims];
            const distance = vec.distance(points[point_index].vector, centroid, self.config.metric);
            if (selected == null or distance < selected_distance) {
                selected = cluster;
                selected_distance = distance;
            }
        }
        const cluster = selected orelse return error.UnbalancedBulkSplit;
        assignments[point_index] = cluster;
        counts[cluster] += 1;
    }
    for (counts, capacities) |count, capacity| {
        if (count != capacity) return error.UnbalancedBulkSplit;
    }
}

pub fn splitVectorSet(
    self: anytype,
    vectors: *const vec.Set,
    ids: []const u64,
) !SplitResult {
    if (ids.len < 2) return error.TooFewVectors;
    if (self.config.metric == .cosine) try vec.validateUnitVectorSet(vectors);
    return partitionVectorSet(self, vectors, ids);
}

fn partitionVectorSet(self: anytype, vectors: *const vec.Set, ids: []const u64) !SplitResult {
    return switch (self.config.split_algo) {
        .kmeans => splitVectorSetKmeans(self, vectors, ids),
        .hilbert => splitVectorSetHilbert(self, vectors, ids),
    };
}

pub fn maybeBuildKeyLocalLeafSplit(
    self: anytype,
    txn: anytype,
    member_ids: []const u64,
    vectors: *const vec.Set,
    current: *const SplitResult,
) !?SplitResult {
    if (member_ids.len < 2) return null;

    var entries = try self.alloc.alloc(LeafKeyEntry, member_ids.len);
    defer self.alloc.free(entries);
    for (member_ids, 0..) |member_id, i| {
        const key = (try self.loadMetadataRaw(txn, member_id)) orelse return null;
        entries[i] = .{
            .index = i,
            .member_id = member_id,
            .key = key,
        };
    }
    std.mem.sort(LeafKeyEntry, entries, {}, struct {
        fn lessThan(_: void, a: LeafKeyEntry, b: LeafKeyEntry) bool {
            return std.mem.order(u8, a.key, b.key) == .lt;
        }
    }.lessThan);

    const count = member_ids.len;
    const min_count = (count * self.config.kmeans_min_balance_pct + 99) / 100;
    const left_count = std.math.clamp(count / 2, min_count, count - min_count);

    const current_score = try splitObjective(self, vectors, member_ids, current);
    const candidate_score = try orderedLeafSplitObjective(self, vectors, entries, left_count);
    if (current_score == 0) return null;
    if (candidate_score > current_score * self.config.key_local_leaf_split_penalty) return null;

    return try buildOrderedLeafSplit(self, vectors, entries, left_count);
}

pub fn saveQuantized(self: anytype, txn: anytype, node_id: u64, qs: *const hbc_runtime.QuantizedSet, now_fn: fn () u64, elapsed_fn: fn (u64) u64) !void {
    const encode_start = now_fn();
    const data = switch (qs.*) {
        .rabit => |*set| try set.encode(self.alloc),
        .nonquant => |*set| try set.encode(self.alloc),
    };
    self.write_profile.quantized_encode_ns += elapsed_fn(encode_start);
    defer self.alloc.free(data);
    var key_buf: [10]u8 = undefined;
    const put_start = now_fn();
    try self.putNamespaced(txn, .quant, hbc.encodeQuantKey(&key_buf, node_id), data);
    self.write_profile.quantized_put_ns += elapsed_fn(put_start);
    try self.cacheQuantized(node_id, qs);
}

pub fn putQuantizedCached(self: anytype, txn: anytype, node_id: u64, qs: *const hbc_runtime.QuantizedSet, now_fn: fn () u64, elapsed_fn: fn (u64) u64) !void {
    const encode_start = now_fn();
    const data = switch (qs.*) {
        .rabit => |*set| try set.encode(self.alloc),
        .nonquant => |*set| try set.encode(self.alloc),
    };
    self.write_profile.quantized_encode_ns += elapsed_fn(encode_start);
    defer self.alloc.free(data);
    var key_buf: [10]u8 = undefined;
    const put_start = now_fn();
    try self.putNamespaced(txn, .quant, hbc.encodeQuantKey(&key_buf, node_id), data);
    self.write_profile.quantized_put_ns += elapsed_fn(put_start);
}

pub fn loadQuantized(self: anytype, txn: anytype, node_id: u64, is_root: bool, expected_count: usize, is_not_found: fn (anyerror) bool) !hbc_runtime.QuantizedSet {
    _ = is_not_found;
    const Index = comptime childType(@TypeOf(self));
    if (comptime @hasDecl(Index, "loadRowQuantized")) {
        if (try self.loadRowQuantized(txn, node_id, is_root, expected_count)) |quantized| return quantized;
    }
    if (comptime @hasDecl(Index, "loadNativeQuantizedView")) {
        if (try self.loadNativeQuantizedView(txn, node_id, is_root, expected_count)) |native| {
            return try native.clone(self.alloc);
        }
    }
    var key_buf: [10]u8 = undefined;
    const data = try self.getNamespaced(txn, .quant, hbc.encodeQuantKey(&key_buf, node_id));
    var decoded = if (is_root)
        hbc_runtime.QuantizedSet{ .nonquant = try proto.NonQuantizedVectorSet.decode(self.alloc, data) }
    else
        hbc_runtime.QuantizedSet{ .rabit = try proto.RaBitQuantizedVectorSet.decode(self.alloc, data) };
    errdefer decoded.deinit(self.alloc);
    try validateQuantizedSet(self, &decoded, expected_count);
    return decoded;
}

pub fn getQuantized(self: anytype, txn: anytype, node_id: u64, is_root: bool, expected_count: usize, is_not_found: fn (anyerror) bool) !?CachedQuantizedReadHandle(@TypeOf(self)) {
    return try loadQuantizedReadHandle(self, txn, node_id, is_root, expected_count, is_not_found);
}

pub fn getQuantizedProfiled(
    self: anytype,
    txn: anytype,
    node_id: u64,
    is_root: bool,
    expected_count: usize,
    profile: *search_types.SearchProfile,
    is_not_found: fn (anyerror) bool,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !?CachedQuantizedReadHandle(@TypeOf(self)) {
    return try loadQuantizedReadHandleProfiled(self, txn, node_id, is_root, expected_count, profile, now_fn, elapsed_fn, is_not_found);
}

fn loadQuantizedProfiledOwned(
    self: anytype,
    txn: anytype,
    node_id: u64,
    is_root: bool,
    expected_count: usize,
    profile: *search_types.SearchProfile,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
    is_not_found: fn (anyerror) bool,
) !?hbc_runtime.QuantizedSet {
    if (try self.getCachedQuantizedClone(node_id)) |cached_value| {
        var cached = cached_value;
        validateQuantizedSet(self, &cached, expected_count) catch {
            cached.deinit(self.alloc);
            self.invalidateQuantizedCache(node_id);
            const start = now_fn();
            const decoded = loadQuantized(self, txn, node_id, is_root, expected_count, is_not_found) catch |err| {
                if (is_not_found(err) or err == error.Corrupted) return null;
                return err;
            };
            profile.quantized_cache_miss_ns += elapsed_fn(start);
            profile.quantized_cache_misses += 1;
            if (self.cache_enabled) self.cacheQuantized(node_id, &decoded) catch {};
            return decoded;
        };
        return cached;
    }

    const start = now_fn();
    const decoded = loadQuantized(self, txn, node_id, is_root, expected_count, is_not_found) catch |err| {
        if (is_not_found(err) or err == error.Corrupted) return null;
        return err;
    };
    profile.quantized_cache_miss_ns += elapsed_fn(start);
    profile.quantized_cache_misses += 1;
    if (self.cache_enabled) {
        self.cacheQuantized(node_id, &decoded) catch {};
    }
    return decoded;
}

pub fn estimateQuantizedDistances(
    self: anytype,
    qs: *const hbc_runtime.QuantizedSet,
    query: []const f32,
    query_measure: f32,
    distances: []f32,
    error_bounds: []f32,
    scratch: *quantizer_mod.RaBitQuantizer.EstimateScratch,
) !void {
    const count = qs.getCount();
    if (distances.len != count or error_bounds.len != count) return error.Corrupted;
    try validateQuantizedSet(self, qs, count);

    switch (qs.*) {
        .rabit => |*set| try self.quantizer.estimateDistancesWithScratch(set, query, distances, error_bounds, scratch),
        .nonquant => |*set| {
            const dims: usize = @intCast(set.vectors.dims);
            for (0..count) |i| {
                const candidate = set.vectors.data[i * dims ..][0..dims];
                distances[i] = vec.distanceToQuery(query, query_measure, candidate, self.config.metric);
                error_bounds[i] = 0;
            }
        },
    }
}

pub fn refreshQuantized(self: anytype, txn: anytype, node: *const types.Node, now_fn: fn () u64, elapsed_fn: fn (u64) u64) !void {
    return try refreshQuantizedWithOptions(self, txn, node, .{}, now_fn, elapsed_fn);
}

pub fn refreshQuantizedWithOptions(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    options: anytype,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !void {
    _ = try refreshQuantizedWithOptionsResult(self, txn, node, options, now_fn, elapsed_fn);
}

/// Rebuild and publish freshness in the same transaction. Callers that save
/// the complete node themselves use refreshQuantizedWithOptions instead.
pub fn rebuildQuantizedNodeWithOptions(self: anytype, txn: anytype, node: *types.Node, options: anytype, now_fn: fn () u64, elapsed_fn: fn (u64) u64) !void {
    if (!try refreshQuantizedWithOptionsResult(self, txn, node, options, now_fn, elapsed_fn)) return;
    if (node.is_leaf) {
        posting.PostingStore.notePayloadRefreshed(node);
        try posting.PostingStore.saveState(self, txn, node.id, node.posting_state);
        try self.cacheNode(node);
    }
}

fn refreshQuantizedWithOptionsResult(
    self: anytype,
    txn: anytype,
    node: *const types.Node,
    options: anytype,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !bool {
    if (!self.config.use_quantization) return false;
    if (node.centroid.len == 0) return false;

    var key_buf: [10]u8 = undefined;
    const count = if (node.is_leaf) node.members.len else node.children.len;
    if (count == 0) {
        self.deleteNamespaced(txn, .quant, hbc.encodeQuantKey(&key_buf, node.id)) catch {};
        self.invalidateQuantizedCache(node.id);
        return false;
    }

    const dims: usize = @intCast(self.metadata.dims);
    const vectors = try self.alloc.alloc(f32, count * dims);
    defer self.alloc.free(vectors);

    const load_start = now_fn();
    if (node.is_leaf) {
        posting.PostingStore.loadTransformedVectorsForQuantizedRefresh(self, txn, node, vectors, options) catch |err| {
            if (err != error.NotFound) return err;
            self.deleteNamespaced(txn, .quant, hbc.encodeQuantKey(&key_buf, node.id)) catch {};
            self.invalidateQuantizedCache(node.id);
            return false;
        };
        const load_elapsed = elapsed_fn(load_start);
        self.write_profile.quantized_vector_load_ns += load_elapsed;
        self.write_profile.quantized_leaf_vector_load_ns += load_elapsed;
    } else {
        for (node.children, 0..) |child_id, i| {
            var child = try loadNode(self, txn, child_id);
            defer child.deinit(self.alloc);
            if (child.centroid.len == 0) {
                @memset(vectors[i * dims ..][0..dims], 0);
                continue;
            }
            @memcpy(vectors[i * dims ..][0..dims], child.centroid[0..dims]);
        }
        const load_elapsed = elapsed_fn(load_start);
        self.write_profile.quantized_vector_load_ns += load_elapsed;
        self.write_profile.quantized_internal_child_load_ns += load_elapsed;
    }

    if (node.is_leaf) {
        try posting.PostingStore.refreshQuantizedPayload(self, txn, node, vectors, now_fn, elapsed_fn);
        if (usesNonQuantizedPayload(node)) noteSplitWorkspaceLeafPayloadCoverage(self, node.members);
        return true;
    }

    if (try self.getCachedQuantizedClone(node.id)) |cached_value| {
        var cached = cached_value;
        defer cached.deinit(self.alloc);
        switch (cached) {
            .nonquant => |*set| {
                if (!usesNonQuantizedPayload(node)) {
                    const compute_start = now_fn();
                    var fresh: hbc_runtime.QuantizedSet = .{ .rabit = try self.quantizer.quantize(node.centroid, vectors, count) };
                    self.write_profile.quantized_compute_ns += elapsed_fn(compute_start);
                    defer fresh.deinit(self.alloc);
                    const store_start = now_fn();
                    try saveQuantized(self, txn, node.id, &fresh, now_fn, elapsed_fn);
                    self.write_profile.quantized_store_ns += elapsed_fn(store_start);
                    return true;
                }
                set.vectors.dims = @intCast(dims);
                set.vectors.count = @intCast(count);
                if (set.vectors.data.len == 0) {
                    set.vectors.data = try self.alloc.alloc(f32, count * dims);
                } else {
                    set.vectors.data = try self.alloc.realloc(set.vectors.data, count * dims);
                }
                @memcpy(set.vectors.data, vectors);
                const store_start = now_fn();
                try putQuantizedCached(self, txn, node.id, &cached, now_fn, elapsed_fn);
                try self.cacheQuantized(node.id, &cached);
                noteMutatedCachedQuantized(self, node.id);
                self.write_profile.quantized_store_ns += elapsed_fn(store_start);
                return true;
            },
            .rabit => |*set| {
                if (usesNonQuantizedPayload(node)) {
                    const compute_start = now_fn();
                    var fresh: hbc_runtime.QuantizedSet = .{ .nonquant = .{
                        .vectors = .{
                            .dims = @intCast(dims),
                            .count = @intCast(count),
                            .data = try self.alloc.dupe(f32, vectors),
                        },
                    } };
                    self.write_profile.quantized_compute_ns += elapsed_fn(compute_start);
                    defer fresh.deinit(self.alloc);
                    const store_start = now_fn();
                    try saveQuantized(self, txn, node.id, &fresh, now_fn, elapsed_fn);
                    self.write_profile.quantized_store_ns += elapsed_fn(store_start);
                    return true;
                }
                const compute_start = now_fn();
                try self.quantizer.quantizeInto(set, node.centroid, vectors, count);
                self.write_profile.quantized_compute_ns += elapsed_fn(compute_start);
                const store_start = now_fn();
                try putQuantizedCached(self, txn, node.id, &cached, now_fn, elapsed_fn);
                try self.cacheQuantized(node.id, &cached);
                noteMutatedCachedQuantized(self, node.id);
                self.write_profile.quantized_store_ns += elapsed_fn(store_start);
                return true;
            },
        }
    }

    const compute_start = now_fn();
    var qs: hbc_runtime.QuantizedSet = if (usesNonQuantizedPayload(node))
        .{ .nonquant = .{
            .vectors = .{
                .dims = @intCast(dims),
                .count = @intCast(count),
                .data = try self.alloc.dupe(f32, vectors),
            },
        } }
    else
        .{ .rabit = try self.quantizer.quantize(node.centroid, vectors, count) };
    self.write_profile.quantized_compute_ns += elapsed_fn(compute_start);
    defer qs.deinit(self.alloc);
    const store_start = now_fn();
    try saveQuantized(self, txn, node.id, &qs, now_fn, elapsed_fn);
    self.write_profile.quantized_store_ns += elapsed_fn(store_start);
    return true;
}

pub fn batchInsertWithMetadataTxnOptions(
    self: anytype,
    txn: anytype,
    items: []const hbc_runtime.BatchInsertItem,
    options: hbc_runtime.BatchInsertOptions,
) !void {
    return batchInsertWithMetadataTxnTimed(self, txn, items, options, nowNsU64Fixed, elapsedSinceU64Fixed);
}

// Preserve the caller's clock on the ungrouped streaming path. The batch
// loop owns the insert count even when an item bypasses the routed helper.
fn batchInsertWithMetadataTxnTimed(
    self: anytype,
    txn: anytype,
    items: []const hbc_runtime.BatchInsertItem,
    options: hbc_runtime.BatchInsertOptions,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !void {
    try self.bindTxnLike(txn);
    var transformed_vector_storage = try self.alloc.alloc(f32, self.config.dims);
    const transformed_vector = transformed_vector_storage[0..];
    defer self.alloc.free(transformed_vector);
    const previous_vector_storage = try self.alloc.alloc(f32, self.config.dims);
    defer self.alloc.free(previous_vector_storage);
    const previous_transformed_storage = try self.alloc.alloc(f32, self.config.dims);
    defer self.alloc.free(previous_transformed_storage);
    var deferred_recompute_leaf_ids = std.ArrayListUnmanaged(u64).empty;
    defer deferred_recompute_leaf_ids.deinit(self.alloc);
    var deferred_leaf_centroid_deltas = std.ArrayListUnmanaged(DeferredLeafCentroidDelta).empty;
    defer {
        for (deferred_leaf_centroid_deltas.items) |entry| self.alloc.free(entry.delta_sum);
        deferred_leaf_centroid_deltas.deinit(self.alloc);
    }
    var deferred_ancestor_centroid_refresh_ids = std.ArrayListUnmanaged(u64).empty;
    defer deferred_ancestor_centroid_refresh_ids.deinit(self.alloc);
    var membership_changed = options.recompute_coalesced_centroids;
    // Bound temporary sums independently of batch size. A direct-mapped cache
    // retains interleaved source leaves without weakening mutation-version
    // checks; collisions simply rebuild. At 1536 dimensions this is 192 KiB.
    var centroid_cache: [16]RelocationCentroidCache = @splat(.{});
    defer for (&centroid_cache) |*entry| entry.deinit(self.alloc);
    for (items) |item| {
        if (comptime @hasDecl(childType(@TypeOf(self)), "checkConstruction")) try self.checkConstruction();
        var route: ?MutationRoute = null;
        self.write_profile.insert_calls += 1;
        const effective_transformed = if (item.transformed) |existing|
            existing
        else blk: {
            const transform_start = now_fn();
            _ = self.transformVector(item.vector, transformed_vector);
            self.write_profile.insert_transform_ns += elapsed_fn(transform_start);
            break :blk transformed_vector;
        };

        if (!options.assume_absent_ids) {
            const existing_leaf_id = self.getVecLeaf(txn, item.vector_id) catch |err| blk: {
                if (isNotFoundGeneric(err)) break :blk 0;
                return err;
            };
            if (existing_leaf_id != 0) {
                if (!options.coalesce_leaf_writes and try existingVectorMatchesNoOp(self, txn, item.vector_id, item.vector, item.metadata, previous_vector_storage)) {
                    self.write_profile.noop_existing_skips += 1;
                    continue;
                }
                const find_leaf_start = now_fn();
                const allow_quantized_routing = if (@hasField(@TypeOf(options), "allow_quantized_routing"))
                    options.allow_quantized_routing
                else
                    !options.centroid_only_routing;
                const leaf_id = try posting.CentroidDirectory.findPosting(self, txn, self.metadata.root_node, effective_transformed, allow_quantized_routing);
                self.write_profile.insert_find_leaf_ns += elapsed_fn(find_leaf_start);
                self.write_profile.insert_find_leaf_calls += 1;
                route = .{ .existing_leaf = existing_leaf_id, .target_leaf = leaf_id, .centroid_cache = if (options.skip_vector_store and options.defer_quantized_rebuild) &centroid_cache[@intCast(existing_leaf_id % centroid_cache.len)] else null };
                if (existing_leaf_id == leaf_id) {
                    if (try tryCoalesceExistingVectorInLeafTxnOptions(
                        self,
                        txn,
                        leaf_id,
                        item.vector_id,
                        item.vector,
                        item.metadata,
                        effective_transformed,
                        previous_vector_storage,
                        previous_transformed_storage,
                        &deferred_recompute_leaf_ids,
                        &deferred_leaf_centroid_deltas,
                        &deferred_ancestor_centroid_refresh_ids,
                        options,
                    )) {
                        continue;
                    }
                    if (try tryUpdateExistingVectorInLeafTxnOptions(
                        self,
                        txn,
                        leaf_id,
                        item.vector_id,
                        item.vector,
                        item.metadata,
                        effective_transformed,
                        previous_vector_storage,
                        previous_transformed_storage,
                        options.skip_vector_store,
                        options,
                    )) {
                        continue;
                    }
                }
            }
        }

        membership_changed = true;
        try insertWithMetadataTxnOptionsRouted(self, txn, item.vector_id, item.vector, effective_transformed, item.metadata, transformed_vector, options, now_fn, elapsed_fn, route);
    }

    for (deferred_leaf_centroid_deltas.items) |entry| {
        if (comptime @hasDecl(childType(@TypeOf(self)), "checkConstruction")) try self.checkConstruction();
        // A missing previous version already schedules this leaf for a single
        // final reconstruction. Do not save it twice or apply a partial delta.
        if (std.mem.indexOfScalar(u64, deferred_recompute_leaf_ids.items, entry.leaf_id) != null) continue;
        var leaf = loadNode(self, txn, entry.leaf_id) catch |err| {
            if (isNotFoundGeneric(err)) continue;
            return err;
        };
        defer leaf.deinit(self.alloc);
        if (!leaf.is_leaf) continue;
        const mutate_start = now_fn();
        posting.PostingStore.noteVectorsChanged(&leaf);
        if (shouldDeferPostingCentroidRefresh(self, &leaf)) {
            self.write_profile.posting_lazy_centroid_deferrals += 1;
        } else if (membership_changed or leaf.posting_state.mutation_version -| leaf.posting_state.centroid_version > 1) {
            try posting.PostingStore.recomputeCentroid(self, txn, &leaf);
        } else applyLeafCentroidDelta(self, &leaf, entry.delta_sum) catch {
            try posting.PostingStore.recomputeCentroid(self, txn, &leaf);
        };
        try self.saveNodeWithOptionsMode(txn, &leaf, options, false);
        self.write_profile.insert_mutate_leaf_ns += elapsed_fn(mutate_start);
    }

    for (deferred_recompute_leaf_ids.items) |leaf_id| {
        if (comptime @hasDecl(childType(@TypeOf(self)), "checkConstruction")) try self.checkConstruction();
        var leaf = loadNode(self, txn, leaf_id) catch |err| {
            if (isNotFoundGeneric(err)) continue;
            return err;
        };
        defer leaf.deinit(self.alloc);
        if (!leaf.is_leaf) continue;
        const mutate_start = now_fn();
        posting.PostingStore.noteVectorsChanged(&leaf);
        if (shouldDeferPostingCentroidRefresh(self, &leaf)) {
            self.write_profile.posting_lazy_centroid_deferrals += 1;
        } else {
            try posting.PostingStore.recomputeCentroid(self, txn, &leaf);
        }
        try self.saveNodeWithOptionsMode(txn, &leaf, options, false);
        self.write_profile.insert_mutate_leaf_ns += elapsed_fn(mutate_start);
    }

    var refreshed_parents = std.ArrayListUnmanaged(u64).empty;
    defer refreshed_parents.deinit(self.alloc);
    for (deferred_ancestor_centroid_refresh_ids.items) |leaf_id| {
        if (comptime @hasDecl(childType(@TypeOf(self)), "checkConstruction")) try self.checkConstruction();
        var leaf = loadNode(self, txn, leaf_id) catch |err| {
            if (isNotFoundGeneric(err)) continue;
            return err;
        };
        defer leaf.deinit(self.alloc);
        const parent_id = leaf.parent;
        if (parent_id == 0 or std.mem.indexOfScalar(u64, refreshed_parents.items, parent_id) != null) continue;
        try refreshed_parents.append(self.alloc, parent_id);
        if (self.config.lazy_posting_maintenance) {
            if (parent_id != 0) self.write_profile.posting_lazy_ancestor_deferrals += 1;
            continue;
        }
        const mutate_start = now_fn();
        try recomputeAncestorCentroidsWithOptions(self, txn, parent_id, options);
        self.write_profile.insert_mutate_leaf_ns += elapsed_fn(mutate_start);
    }
}

fn storeVectorAndMetadataWithOptions(
    self: anytype,
    txn: anytype,
    vector_id: u64,
    vector_data: []const f32,
    metadata_value: []const u8,
    skip_vector_store: bool,
) !void {
    self.invalidateVectorCache(vector_id);
    if (!skip_vector_store) {
        try putVector(self, txn, vector_id, vector_data);
    } else if (shouldSeedRetainedVectorCacheOnSkipStore(self)) {
        _ = self.cacheVector(vector_id, vector_data) catch {};
    }
    if (metadata_value.len > 0) try putMetadata(self, txn, vector_id, metadata_value);
}

pub fn finalizeWriteTxnOptions(
    self: anytype,
    txn: anytype,
    options: hbc_runtime.BatchInsertOptions,
    now_fn: fn () u64,
    elapsed_fn: fn (u64) u64,
) !void {
    try self.bindTxnLike(txn);
    if (deferLeafSplitToBatchFinish(options)) {
        _ = try normalizeDeferredOversizedLeavesForBatchFinish(self, txn, options);
    }
    if (options.defer_quantized_rebuild) {
        if (!shouldDeferQuantizedRebuildToBulkFinish(self, options)) {
            const rebuild_start = now_fn();
            if (!try rebuildDeferredQuantizedNodes(self, txn, options)) {
                try rebuildAllQuantized(self, txn);
            }
            self.write_profile.refresh_quantized_ns += elapsed_fn(rebuild_start);
        }
    }
    try runAutoPostingMaintenanceTxn(self, txn);
    const flush_start = now_fn();
    try self.flushMetadata(txn);
    self.write_profile.insert_flush_metadata_ns += elapsed_fn(flush_start);
    try publishDeferredNodeKeysForBatchFinish(self, txn, options);
}

pub fn rebuildAllQuantized(self: anytype, txn: anytype) !void {
    try rebuildQuantizedSubtree(self, txn, self.metadata.root_node);
}

fn buildBulkSubtreeRecursive(
    self: anytype,
    txn: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    indexes: []usize,
    scratch: *BulkRecursiveScratch,
    parent_id: u64,
    level: u16,
) !BuiltBulkNode {
    if (indexes.len == 0) return error.TooFewVectors;

    const node_id = self.nextNodeId();
    if (indexes.len <= self.config.leaf_size) {
        return try buildBulkLeafIndexed(self, txn, node_id, inputs, indexes, parent_id, level);
    }

    const left_len = try partitionBulkInputIndexesInPlace(self, inputs, indexes, scratch);

    var left = try buildBulkSubtreeRecursive(self, txn, inputs, indexes[0..left_len], scratch, node_id, level + 1);
    defer left.deinit(self.alloc);
    var right = try buildBulkSubtreeRecursive(self, txn, inputs, indexes[left_len..], scratch, node_id, level + 1);
    defer right.deinit(self.alloc);

    const centroid = try self.alloc.alloc(f32, self.config.dims);
    errdefer self.alloc.free(centroid);
    @memset(centroid, 0);
    addWeightedVector(centroid, left.centroid, left.member_count);
    addWeightedVector(centroid, right.centroid, right.member_count);
    const member_count = left.member_count + right.member_count;
    vec.scale(1.0 / @as(f32, @floatFromInt(member_count)), centroid);
    normalizeCentroidForMetric(self, centroid);

    var child_ids = try self.alloc.alloc(u64, 2);
    errdefer self.alloc.free(child_ids);
    child_ids[0] = left.node_id;
    child_ids[1] = right.node_id;

    var node = types.Node{
        .id = node_id,
        .is_leaf = false,
        .level = level,
        .parent = parent_id,
        .centroid = centroid,
        .children = child_ids,
        .members = &.{},
    };
    node.covering_radius = try computeInternalCoveringRadius(self, txn, &node);
    try self.saveNodeBody(txn, &node);
    self.alloc.free(child_ids);

    var range = try bulk_build.mergeNodeSplitRanges(self.alloc, left.range, right.range);
    errdefer if (range) |*owned| owned.deinit(self.alloc);
    try self.putNodeSplitRange(txn, node_id, if (range) |*owned| owned else null);

    return .{
        .node_id = node_id,
        .centroid = centroid,
        .range = range,
        .level = level,
        .member_count = member_count,
        .covering_radius = node.covering_radius,
    };
}

fn buildBulkLeafIndexed(
    self: anytype,
    txn: anytype,
    node_id: u64,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    indexes: []const usize,
    parent_id: u64,
    level: u16,
) !BuiltBulkNode {
    const centroid = try self.alloc.alloc(f32, self.config.dims);
    errdefer self.alloc.free(centroid);
    @memset(centroid, 0);

    var members = try self.alloc.alloc(u64, indexes.len);
    errdefer self.alloc.free(members);
    var range = try bulk_build.initNodeSplitRangeFromInput(self.alloc, inputs[indexes[0]]);
    errdefer {
        var owned = range;
        owned.deinit(self.alloc);
    }

    for (indexes, 0..) |input_idx, i| {
        const input = inputs[input_idx];
        members[i] = input.vector_id;
        vec.add(centroid, input.transformed);
        try self.putVecLeaf(txn, input.vector_id, node_id);
        try bulk_build.extendNodeSplitRangeFromInput(self.alloc, &range, input);
    }
    vec.scale(1.0 / @as(f32, @floatFromInt(indexes.len)), centroid);
    normalizeCentroidForMetric(self, centroid);

    var node = types.Node{
        .id = node_id,
        .is_leaf = true,
        .level = level,
        .parent = parent_id,
        .centroid = centroid,
        .children = &.{},
        .members = members,
    };
    const leaf_vectors = try self.alloc.alloc(f32, indexes.len * self.config.dims);
    defer self.alloc.free(leaf_vectors);
    for (indexes, 0..) |input_idx, i| {
        const transformed = inputs[input_idx].transformed;
        @memcpy(leaf_vectors[i * self.config.dims ..][0..self.config.dims], transformed);
    }
    try saveLeafNodeBodyWithKnownVectors(self, txn, &node, leaf_vectors, nowNsI128Fixed, elapsedSinceNsFixed);
    try self.putNodeSplitRange(txn, node_id, &range);
    // Before freeing members: a failed rotation unwinds through the errdefers.
    try bulkNoteStaged(self, txn, bulkLeafStagedBytes(self, indexes.len));
    self.alloc.free(members);

    return .{
        .node_id = node_id,
        .centroid = centroid,
        .range = range,
        .level = level,
        .member_count = indexes.len,
        .covering_radius = node.covering_radius,
    };
}

fn buildBulkParentLevels(
    self: anytype,
    txn: anytype,
    initial_nodes: []BuiltBulkNode,
    initial_count: usize,
) !BuiltBulkNode {
    var current = initial_nodes;
    var current_count = initial_count;
    var owns_current = false;
    defer if (owns_current) {
        for (current[0..current_count]) |*node| node.deinit(self.alloc);
        self.alloc.free(current);
    };

    var current_level: u16 = if (current_count == 0) 0 else current[0].level;
    while (current_count > 1) {
        current_level += 1;
        const branch_groups = try bulk_build.planBalancedGroupSizes(self.alloc, current_count, @max(@as(usize, 2), self.config.branching_factor));
        errdefer self.alloc.free(branch_groups);

        var next = try self.alloc.alloc(BuiltBulkNode, branch_groups.len);
        var next_count: usize = 0;
        errdefer {
            for (next[0..next_count]) |*node| node.deinit(self.alloc);
            self.alloc.free(next);
        }

        var child_cursor: usize = 0;
        for (branch_groups) |group_size| {
            const node_id = self.nextNodeId();
            var child_ids = try self.alloc.alloc(u64, group_size);
            errdefer self.alloc.free(child_ids);

            const centroid = try self.alloc.alloc(f32, self.config.dims);
            errdefer self.alloc.free(centroid);
            @memset(centroid, 0);

            var merged_range: ?types.NodeSplitRange = null;
            errdefer if (merged_range) |*owned| owned.deinit(self.alloc);

            for (0..group_size) |i| {
                const child = &current[child_cursor + i];
                child_ids[i] = child.node_id;
                addWeightedVector(centroid, child.centroid, child.member_count);
                try self.updateParent(txn, child.node_id, node_id);
                if (merged_range == null) {
                    if (child.range) |range| merged_range = try range.clone(self.alloc);
                } else {
                    var old_range = merged_range;
                    merged_range = try bulk_build.mergeNodeSplitRanges(self.alloc, old_range, child.range);
                    if (old_range) |*owned| owned.deinit(self.alloc);
                }
            }
            const member_count = sumBulkMemberCounts(current[child_cursor .. child_cursor + group_size]);
            vec.scale(1.0 / @as(f32, @floatFromInt(member_count)), centroid);
            normalizeCentroidForMetric(self, centroid);

            var node = types.Node{
                .id = node_id,
                .is_leaf = false,
                .level = current_level,
                .parent = 0,
                .centroid = centroid,
                .children = child_ids,
                .members = &.{},
            };
            node.covering_radius = try computeInternalCoveringRadius(self, txn, &node);
            try self.saveNodeBody(txn, &node);
            try self.putNodeSplitRange(txn, node_id, if (merged_range) |*owned| owned else null);
            self.alloc.free(child_ids);

            next[next_count] = .{
                .node_id = node_id,
                .centroid = centroid,
                .range = merged_range,
                .level = current_level,
                .member_count = member_count,
                .covering_radius = node.covering_radius,
            };
            next_count += 1;
            child_cursor += group_size;
        }
        self.alloc.free(branch_groups);

        if (owns_current) {
            for (current[0..current_count]) |*node| node.deinit(self.alloc);
            self.alloc.free(current);
        }
        current = next;
        current_count = next_count;
        owns_current = true;
    }

    return .{
        .node_id = current[0].node_id,
        .centroid = try self.alloc.dupe(f32, current[0].centroid),
        .range = if (current[0].range) |range| try range.clone(self.alloc) else null,
        .level = current[0].level,
        .member_count = current[0].member_count,
        .covering_radius = current[0].covering_radius,
    };
}

fn buildBulkKmeansParentLevels(
    self: anytype,
    txn: anytype,
    initial_nodes: []BuiltBulkNode,
    initial_count: usize,
) !BuiltBulkNode {
    var current = initial_nodes;
    var current_count = initial_count;
    var owns_current = false;
    defer if (owns_current) {
        for (current[0..current_count]) |*node| node.deinit(self.alloc);
        self.alloc.free(current);
    };

    var current_level: u16 = if (current_count == 0) 0 else current[0].level;
    while (current_count > 1) {
        current_level += 1;
        const max_group_size = @max(@as(usize, 2), self.config.branching_factor);

        const next = if (current_count <= max_group_size) blk: {
            const out = try self.alloc.alloc(BuiltBulkNode, 1);
            out[0] = try buildBulkParentFromNodeRange(self, txn, current[0..current_count], current_level);
            break :blk out;
        } else try buildBulkKmeansParentLevel(self, txn, current[0..current_count], current_level, max_group_size);
        errdefer {
            for (next) |*node| node.deinit(self.alloc);
            self.alloc.free(next);
        }

        if (owns_current) {
            for (current[0..current_count]) |*node| node.deinit(self.alloc);
            self.alloc.free(current);
        }
        current = next;
        current_count = next.len;
        owns_current = true;
    }

    return .{
        .node_id = current[0].node_id,
        .centroid = try self.alloc.dupe(f32, current[0].centroid),
        .range = if (current[0].range) |range| try range.clone(self.alloc) else null,
        .level = current[0].level,
        .member_count = current[0].member_count,
        .covering_radius = current[0].covering_radius,
    };
}

fn buildBulkKmeansParentLevel(
    self: anytype,
    txn: anytype,
    nodes: []BuiltBulkNode,
    level: u16,
    max_group_size: usize,
) ![]BuiltBulkNode {
    const dims: usize = @intCast(self.config.dims);
    const cluster_count = std.math.divCeil(usize, nodes.len, max_group_size) catch unreachable;

    const dense_vectors = try self.alloc.alloc(f32, nodes.len * dims);
    defer self.alloc.free(dense_vectors);
    const points = try self.alloc.alloc(kmeans.Point, nodes.len);
    defer self.alloc.free(points);
    for (points, nodes, 0..) |*point, node, i| {
        const vector = dense_vectors[i * dims ..][0..dims];
        @memcpy(vector, node.centroid);
        point.* = .{
            .stable_id = node.node_id,
            .vector = vector,
            .weight = node.member_count,
        };
    }

    const assignments = try self.alloc.alloc(usize, nodes.len);
    defer self.alloc.free(assignments);
    const distances = try self.alloc.alloc(f32, nodes.len);
    defer self.alloc.free(distances);
    const counts = try self.alloc.alloc(usize, cluster_count);
    defer self.alloc.free(counts);
    const centroids = try self.alloc.alloc(f32, cluster_count * dims);
    defer self.alloc.free(centroids);
    const next_centroids = try self.alloc.alloc(f32, cluster_count * dims);
    defer self.alloc.free(next_centroids);
    const entries = try self.alloc.alloc(kmeans.Entry, nodes.len);
    defer self.alloc.free(entries);

    const stats = try kmeans.run(.{
        .dims = dims,
        .metric = self.config.metric,
        .max_iter = self.config.kmeans_max_iter,
        .backend = self.config.kmeans_backend,
        .update_strategy = self.config.kmeans_update_strategy,
        .dense_vectors = dense_vectors,
    }, points, self.rng.intN(nodes.len), centroids, next_centroids, assignments, distances, counts, entries);
    recordKmeansRunStats(self, stats);

    var out = try self.alloc.alloc(BuiltBulkNode, nodes.len);
    var out_count: usize = 0;
    errdefer {
        for (out[0..out_count]) |*node| node.deinit(self.alloc);
        self.alloc.free(out);
    }

    var cluster_start: usize = 0;
    while (cluster_start < entries.len) {
        const cluster = entries[cluster_start].cluster;
        var cluster_end = cluster_start + 1;
        while (cluster_end < entries.len and entries[cluster_end].cluster == cluster) : (cluster_end += 1) {}

        const cluster_len = cluster_end - cluster_start;
        const groups = try bulk_build.planBalancedGroupSizes(self.alloc, cluster_len, max_group_size);
        errdefer self.alloc.free(groups);

        var entry_cursor = cluster_start;
        for (groups) |group_size| {
            const group = try self.alloc.alloc(usize, group_size);
            errdefer self.alloc.free(group);
            for (0..group_size) |i| {
                group[i] = entries[entry_cursor + i].point_index;
            }
            out[out_count] = try buildBulkParentFromNodeIndexes(self, txn, nodes, group, level);
            self.alloc.free(group);
            out_count += 1;
            entry_cursor += group_size;
        }
        self.alloc.free(groups);

        cluster_start = cluster_end;
    }

    return try self.alloc.realloc(out, out_count);
}

const BulkParentIdentity = struct { node_id: u64, parent_id: u64 };

fn buildBulkParentFromNodeRange(
    self: anytype,
    txn: anytype,
    nodes: []BuiltBulkNode,
    level: u16,
) !BuiltBulkNode {
    return buildBulkParentFromNodeRangeWithIdentity(self, txn, nodes, level, null);
}

/// Fresh recursive construction reserves the parent before its children. Their
/// packed headers and quantized payloads are then born in their final form.
fn buildBulkParentFromNodeRangeWithIdentity(
    self: anytype,
    txn: anytype,
    nodes: []BuiltBulkNode,
    level: u16,
    identity: ?BulkParentIdentity,
) !BuiltBulkNode {
    const indexes = try self.alloc.alloc(usize, nodes.len);
    defer self.alloc.free(indexes);
    for (indexes, 0..) |*index, i| index.* = i;
    return try buildBulkParentFromNodeIndexesWithIdentity(self, txn, nodes, indexes, level, identity);
}

fn buildBulkParentFromNodeIndexes(
    self: anytype,
    txn: anytype,
    nodes: []BuiltBulkNode,
    indexes: []const usize,
    level: u16,
) !BuiltBulkNode {
    return buildBulkParentFromNodeIndexesWithIdentity(self, txn, nodes, indexes, level, null);
}

fn buildBulkParentFromNodeIndexesWithIdentity(
    self: anytype,
    txn: anytype,
    nodes: []BuiltBulkNode,
    indexes: []const usize,
    level: u16,
    identity: ?BulkParentIdentity,
) !BuiltBulkNode {
    const node_id = if (identity) |reserved| reserved.node_id else self.nextNodeId();
    var child_ids = try self.alloc.alloc(u64, indexes.len);
    errdefer self.alloc.free(child_ids);

    const centroid = try self.alloc.alloc(f32, self.config.dims);
    errdefer self.alloc.free(centroid);
    @memset(centroid, 0);

    var merged_range: ?types.NodeSplitRange = null;
    errdefer if (merged_range) |*owned| owned.deinit(self.alloc);

    var member_count: usize = 0;
    for (indexes, 0..) |node_index, i| {
        const child = &nodes[node_index];
        child_ids[i] = child.node_id;
        addWeightedVector(centroid, child.centroid, child.member_count);
        member_count += child.member_count;
        if (identity == null) try self.updateParent(txn, child.node_id, node_id);
        if (merged_range == null) {
            if (child.range) |range| merged_range = try range.clone(self.alloc);
        } else {
            var old_range = merged_range;
            merged_range = try bulk_build.mergeNodeSplitRanges(self.alloc, old_range, child.range);
            if (old_range) |*owned| owned.deinit(self.alloc);
        }
    }
    vec.scale(1.0 / @as(f32, @floatFromInt(member_count)), centroid);
    normalizeCentroidForMetric(self, centroid);

    var node = types.Node{
        .id = node_id,
        .is_leaf = false,
        .level = level,
        .parent = if (identity) |reserved| reserved.parent_id else 0,
        .centroid = centroid,
        .children = child_ids,
        .members = &.{},
    };
    // The child proof is already owned by the depth-first builder. Loading
    // every child back from immutable projection runs adds table probes and
    // decoding solely to recover this scalar and its retained centroid.
    node.covering_radius = if (self.config.metric == .inner_product) std.math.nan(f32) else 0;
    if (self.config.metric != .inner_product) for (indexes) |node_index| {
        const child = &nodes[node_index];
        const bound = expandedCoveringRadius(self.config.metric, centroid, child.centroid, child.covering_radius);
        if (!std.math.isFinite(bound)) {
            node.covering_radius = std.math.nan(f32);
            break;
        }
        node.covering_radius = @max(node.covering_radius, bound);
    };
    if (comptime @hasDecl(childType(@TypeOf(self)), "putNamespaced")) {
        const child_vectors = try self.alloc.alloc(f32, indexes.len * self.config.dims);
        defer self.alloc.free(child_vectors);
        for (indexes, 0..) |node_index, row| {
            @memcpy(child_vectors[row * self.config.dims ..][0..self.config.dims], nodes[node_index].centroid);
        }
        const save_started = nowNsU64Fixed();
        defer {
            self.write_profile.save_node_ns += elapsedSinceU64Fixed(save_started);
            self.write_profile.save_node_calls += 1;
        }
        try savePackedNodeValue(self, txn, &node);
        try refreshQuantizedWithKnownVectors(self, txn, &node, child_vectors, nowNsU64Fixed, elapsedSinceU64Fixed);
        clearDeferredQuantizedNode(self, node.id);
        try self.cacheNode(&node);
    } else {
        try self.saveNodeBody(txn, &node);
    }
    try self.putNodeSplitRange(txn, node_id, if (merged_range) |*owned| owned else null);
    self.alloc.free(child_ids);

    return .{
        .node_id = node_id,
        .centroid = centroid,
        .range = merged_range,
        .level = level,
        .member_count = member_count,
        .covering_radius = node.covering_radius,
    };
}

fn buildBulkLeaf(
    self: anytype,
    txn: anytype,
    node_id: u64,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    parent_id: u64,
    level: u16,
) !BuiltBulkNode {
    return buildBulkLeafWithMatrix(self, txn, node_id, inputs, parent_id, level, null);
}

fn buildBulkLeafWithMatrix(
    self: anytype,
    txn: anytype,
    node_id: u64,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    parent_id: u64,
    level: u16,
    matrix: ?[]const f32,
) !BuiltBulkNode {
    const centroid = try self.alloc.alloc(f32, self.config.dims);
    errdefer self.alloc.free(centroid);
    @memset(centroid, 0);

    var members = try self.alloc.alloc(u64, inputs.len);
    errdefer self.alloc.free(members);
    var range = try bulk_build.initNodeSplitRangeFromInput(self.alloc, inputs[0]);
    errdefer {
        var owned = range;
        owned.deinit(self.alloc);
    }

    for (inputs, 0..) |input, i| {
        members[i] = input.vector_id;
        vec.add(centroid, input.transformed);
        try self.putVecLeaf(txn, input.vector_id, node_id);
        try bulk_build.extendNodeSplitRangeFromInput(self.alloc, &range, input);
    }
    vec.scale(1.0 / @as(f32, @floatFromInt(inputs.len)), centroid);
    normalizeCentroidForMetric(self, centroid);

    var node = types.Node{
        .id = node_id,
        .is_leaf = true,
        .level = level,
        .parent = parent_id,
        .centroid = centroid,
        .children = &.{},
        .members = members,
    };
    save_body: {
        if (comptime @hasDecl(childType(@TypeOf(self)), "putNamespaced")) {
            if (matrix) |vectors| {
                try saveLeafNodeBodyWithKnownVectors(self, txn, &node, vectors, nowNsI128Fixed, elapsedSinceNsFixed);
                break :save_body;
            }
        }
        if (self.config.metric != .inner_product) {
            const radius_matrix = try self.alloc.alloc(f32, inputs.len * self.config.dims);
            defer self.alloc.free(radius_matrix);
            for (inputs, 0..) |input, row| {
                @memcpy(radius_matrix[row * self.config.dims ..][0..self.config.dims], input.transformed);
            }
            node.covering_radius = coveringRadiusForMatrix(self.config.metric, node.centroid, radius_matrix, inputs.len);
        }
        try self.saveNodeBody(txn, &node);
    }
    try self.putNodeSplitRange(txn, node_id, &range);
    // Before freeing members: a failed rotation unwinds through the errdefers.
    try bulkNoteStaged(self, txn, bulkLeafStagedBytes(self, inputs.len));
    self.alloc.free(members);

    return .{
        .node_id = node_id,
        .centroid = centroid,
        .range = range,
        .level = level,
        .member_count = inputs.len,
        .covering_radius = node.covering_radius,
    };
}

fn addWeightedVector(dst: []f32, src: []const f32, count: usize) void {
    const weight: f32 = @floatFromInt(count);
    for (dst, src) |*d, s| {
        d.* += s * weight;
    }
}

fn sumBulkMemberCounts(nodes: []const BuiltBulkNode) usize {
    var total: usize = 0;
    for (nodes) |node| total += node.member_count;
    return total;
}

fn partitionBulkInputIndexesInPlace(
    self: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    indexes: []usize,
    scratch: *BulkRecursiveScratch,
) !usize {
    if (indexes.len < 2) return error.TooFewVectors;
    if (self.config.metric == .cosine) {
        for (indexes) |input_idx| {
            if (@abs(vec.norm(inputs[input_idx].transformed) - 1.0) > 1e-3) return error.NonUnitVector;
        }
    }
    return switch (self.config.split_algo) {
        .kmeans => partitionBulkInputIndexesKmeans(self, inputs, indexes, scratch),
        .hilbert => partitionBulkInputIndexesHilbert(self, inputs, indexes, scratch),
    };
}

/// Partition views over the caller-owned vector plane. The previous recursive
/// builder copied every vector in the current subtree into one contiguous
/// matrix before each split. At the root that duplicated the complete corpus
/// (3.07 GB for 1M x 768), and every lower level recopied it again. Keeping
/// only indexes and O(N) scalar scratch makes the builder usable with mmap'd
/// exact-vector generations while preserving the same two-means algorithm.
fn partitionBulkInputIndexesKmeans(
    self: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    indexes: []usize,
    scratch: *BulkRecursiveScratch,
) !usize {
    const count = indexes.len;
    const dims: usize = @intCast(self.config.dims);
    const assignments = scratch.assignments[0..count];
    const distances = scratch.distances[0..count];
    const offsets = scratch.offsets[0..count];
    const partitioned_indexes = scratch.partitioned_indexes[0..count];

    const left_centroid = try self.alloc.alloc(f32, dims);
    defer self.alloc.free(left_centroid);
    const right_centroid = try self.alloc.alloc(f32, dims);
    defer self.alloc.free(right_centroid);
    const new_left = try self.alloc.alloc(f32, dims);
    defer self.alloc.free(new_left);
    const new_right = try self.alloc.alloc(f32, dims);
    defer self.alloc.free(new_right);

    const left_idx = self.rng.intN(count);
    @memcpy(left_centroid, inputs[indexes[left_idx]].transformed);

    var dist_sum: f32 = 0;
    var min_dist: f32 = std.math.inf(f32);
    for (indexes, 0..) |input_idx, i| {
        const input_vector = inputs[input_idx].transformed;
        var distance = vec.distance(input_vector, left_centroid, self.config.metric);
        if (self.config.metric == .inner_product) {
            const norm = vec.norm(input_vector);
            if (norm != 0) distance /= norm;
        }
        distances[i] = distance;
        dist_sum += distance;
        min_dist = @min(min_dist, distance);
    }
    dist_sum += @as(f32, @floatFromInt(count)) * -min_dist;
    if (min_dist != 0) {
        for (distances) |*distance| distance.* -= min_dist;
    }
    if (dist_sum > 0) vec.scale(1.0 / dist_sum, distances);

    var cumulative: f32 = 0;
    const random = self.rng.float32();
    var right_idx: usize = count - 1;
    for (distances, 0..) |probability, i| {
        cumulative += probability;
        if (random < cumulative) {
            right_idx = i;
            break;
        }
    }
    @memcpy(right_centroid, inputs[indexes[right_idx]].transformed);

    const tolerance = calcIndexedTolerance(self, inputs, indexes);
    for (0..self.config.kmeans_max_iter) |_| {
        assignIndexedPartitions(self, inputs, indexes, left_centroid, right_centroid, assignments, distances, offsets);
        calcIndexedPartitionCentroids(inputs, indexes, assignments, new_left, new_right);
        const left_shift = vec.l2SquaredDistance(left_centroid, new_left);
        const right_shift = vec.l2SquaredDistance(right_centroid, new_right);
        @memcpy(left_centroid, new_left);
        @memcpy(right_centroid, new_right);
        if (left_shift + right_shift <= tolerance) break;
    }
    assignIndexedPartitions(self, inputs, indexes, left_centroid, right_centroid, assignments, distances, offsets);

    var left_count: usize = 0;
    for (assignments) |assignment| {
        if (assignment == 0) left_count += 1;
    }
    if (left_count == 0 or left_count == count) return error.UnbalancedBulkSplit;

    var left_position: usize = 0;
    var right_position: usize = left_count;
    for (indexes, assignments) |input_idx, assignment| {
        if (assignment == 0) {
            partitioned_indexes[left_position] = input_idx;
            left_position += 1;
        } else {
            partitioned_indexes[right_position] = input_idx;
            right_position += 1;
        }
    }
    @memcpy(indexes, partitioned_indexes);
    return left_count;
}

fn partitionBulkInputIndexesHilbert(
    self: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    indexes: []usize,
    scratch: *BulkRecursiveScratch,
) !usize {
    const Entry = struct {
        position: usize,
        embedding: []const u8,
    };
    const count = indexes.len;
    const entries = try self.alloc.alloc(Entry, count);
    defer self.alloc.free(entries);
    const hilbert = try self.getHilbert();
    const embedding_len = hilbert.byteLen();
    const embeddings = try self.alloc.alloc(u8, count * embedding_len);
    defer self.alloc.free(embeddings);
    const coords = try self.alloc.alloc(u32, hilbert.dimension);
    defer self.alloc.free(coords);
    const assignments = scratch.assignments[0..count];
    const partitioned_indexes = scratch.partitioned_indexes[0..count];

    for (indexes, 0..) |input_idx, position| {
        const embedding = embeddings[position * embedding_len ..][0..embedding_len];
        try hilbert.encodeVecBytesInto(inputs[input_idx].transformed, coords, embedding);
        entries[position] = .{ .position = position, .embedding = embedding };
    }
    std.mem.sort(Entry, entries, {}, struct {
        fn lessThan(_: void, a: Entry, b: Entry) bool {
            const order = std.mem.order(u8, a.embedding, b.embedding);
            return order == .lt or (order == .eq and a.position < b.position);
        }
    }.lessThan);

    const left_count = count / 2;
    @memset(assignments, 1);
    for (entries[0..left_count]) |entry| assignments[entry.position] = 0;
    var left_position: usize = 0;
    var right_position: usize = left_count;
    for (indexes, assignments) |input_idx, assignment| {
        if (assignment == 0) {
            partitioned_indexes[left_position] = input_idx;
            left_position += 1;
        } else {
            partitioned_indexes[right_position] = input_idx;
            right_position += 1;
        }
    }
    @memcpy(indexes, partitioned_indexes);
    return left_count;
}

fn assignIndexedPartitions(
    self: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    indexes: []const usize,
    left_centroid: []const f32,
    right_centroid: []const f32,
    assignments: []u8,
    distances: []f32,
    offsets: []usize,
) void {
    const spherical = self.config.metric == .cosine;
    var inv_left_norm: f32 = 1;
    var inv_right_norm: f32 = 1;
    if (spherical) {
        const left_norm = vec.norm(left_centroid);
        if (left_norm != 0) inv_left_norm = 1.0 / left_norm;
        const right_norm = vec.norm(right_centroid);
        if (right_norm != 0) inv_right_norm = 1.0 / right_norm;
    }

    var left_count: usize = 0;
    for (indexes, 0..) |input_idx, i| {
        const input_vector = inputs[input_idx].transformed;
        const left_distance = if (spherical)
            -vec.dot(input_vector, left_centroid) * inv_left_norm
        else if (self.config.metric == .inner_product)
            -vec.dot(input_vector, left_centroid)
        else
            vec.l2SquaredDistance(input_vector, left_centroid);
        const right_distance = if (spherical)
            -vec.dot(input_vector, right_centroid) * inv_right_norm
        else if (self.config.metric == .inner_product)
            -vec.dot(input_vector, right_centroid)
        else
            vec.l2SquaredDistance(input_vector, right_centroid);
        distances[i] = left_distance - right_distance;
        if (distances[i] < 0) left_count += 1;
    }

    const count = indexes.len;
    const min_count = (count * self.config.kmeans_min_balance_pct + 99) / 100;
    if (left_count >= min_count and count - left_count >= min_count) {
        for (distances, 0..) |distance, i| assignments[i] = if (distance < 0) 0 else 1;
        return;
    }

    for (offsets, 0..) |*offset, i| offset.* = i;
    std.mem.sort(usize, offsets, distances, struct {
        fn lessThan(ctx: []f32, a: usize, b: usize) bool {
            return ctx[a] < ctx[b] or (ctx[a] == ctx[b] and a < b);
        }
    }.lessThan);
    const adjusted_left = if (left_count < min_count)
        min_count
    else if (count - left_count < min_count)
        count - min_count
    else
        left_count;
    for (offsets, 0..) |offset, i| assignments[offset] = if (i < adjusted_left) 0 else 1;
}

fn calcIndexedPartitionCentroids(
    inputs: []const bulk_build.PreparedBulkBuildInput,
    indexes: []const usize,
    assignments: []const u8,
    left_centroid: []f32,
    right_centroid: []f32,
) void {
    @memset(left_centroid, 0);
    @memset(right_centroid, 0);
    var left_count: usize = 0;
    var right_count: usize = 0;
    for (indexes, assignments) |input_idx, assignment| {
        if (assignment == 0) {
            vec.add(left_centroid, inputs[input_idx].transformed);
            left_count += 1;
        } else {
            vec.add(right_centroid, inputs[input_idx].transformed);
            right_count += 1;
        }
    }
    if (left_count > 0) vec.scale(1.0 / @as(f32, @floatFromInt(left_count)), left_centroid);
    if (right_count > 0) vec.scale(1.0 / @as(f32, @floatFromInt(right_count)), right_centroid);
}

fn calcIndexedTolerance(
    self: anytype,
    inputs: []const bulk_build.PreparedBulkBuildInput,
    indexes: []const usize,
) f32 {
    if (indexes.len < 2) return 0;
    const dims: usize = @intCast(self.config.dims);
    const means = self.alloc.alloc(f32, dims) catch return 0;
    defer self.alloc.free(means);
    const m2 = self.alloc.alloc(f32, dims) catch return 0;
    defer self.alloc.free(m2);
    @memset(means, 0);
    @memset(m2, 0);

    for (indexes, 0..) |input_idx, i| {
        const input_vector = inputs[input_idx].transformed;
        const sample_index: f32 = @floatFromInt(i + 1);
        for (0..dims) |dimension| {
            const delta = input_vector[dimension] - means[dimension];
            means[dimension] += delta / sample_index;
            const delta2 = input_vector[dimension] - means[dimension];
            m2[dimension] += delta * delta2;
        }
    }
    var variance_sum: f32 = 0;
    const inverse_count_minus_one = 1.0 / @as(f32, @floatFromInt(indexes.len - 1));
    for (m2) |value| variance_sum += value * inverse_count_minus_one;
    return (variance_sum / @as(f32, @floatFromInt(dims))) * 1e-4;
}

/// Leaf-only experiment. Internal splits and recursive bulk partitioning retain
/// the established splitVectorSet implementation. Recompute the returned means
/// after enforcing occupancy, since balanced labels can differ from argmin.
fn splitLeafVectorSetEmeans(self: anytype, vectors: *const vec.Set, ids: []const u64) !SplitResult {
    if (self.config.metric != .l2_squared) return error.EmeansRequiresL2;
    if (self.config.kmeans_backend == .metal) return error.EmeansRequiresCpu;
    if (self.config.split_algo != .kmeans) return error.EmeansRequiresKmeansSplit;
    if (ids.len < 2) return error.TooFewVectors;
    const count = ids.len;
    const dims: usize = self.config.dims;
    if (vectors.count != count or vectors.dims != dims or vectors.data.len != count * dims) return error.InvalidDimensions;
    if (self.config.kmeans_min_balance_pct > 50) return error.InvalidSplitBalance;

    // Includes runEmeans's permutation, mass and closing statistics. Output
    // groups/centroids are accounted by splitLeafWithOptions after return.
    const scratch_bytes = count * (@sizeOf(kmeans.Point) + 2 * @sizeOf(usize) + @sizeOf(f32) + @sizeOf(kmeans.Entry)) +
        6 * dims * @sizeOf(f32) + 2 * (@sizeOf(f32) + @sizeOf(usize));
    addApplyWorkspaceBytes(self, @intCast(scratch_bytes));
    defer releaseApplyWorkspaceBytes(self, @intCast(scratch_bytes));
    const points = try self.alloc.alloc(kmeans.Point, count);
    defer self.alloc.free(points);
    for (points, ids, 0..) |*point, id, i| point.* = .{ .stable_id = id, .vector = vectors.atConst(i) };
    const centers = try self.alloc.alloc(f32, 2 * dims);
    defer self.alloc.free(centers);
    const sums = try self.alloc.alloc(f32, 2 * dims);
    defer self.alloc.free(sums);
    const labels = try self.alloc.alloc(usize, count);
    defer self.alloc.free(labels);
    const distances = try self.alloc.alloc(f32, count);
    defer self.alloc.free(distances);
    const entries = try self.alloc.alloc(kmeans.Entry, count);
    defer self.alloc.free(entries);
    var counts: [2]usize = undefined;
    const stats = try kmeans.run(.{
        .dims = dims,
        .metric = .l2_squared,
        .max_iter = self.config.kmeans_max_iter,
        .emeans = true,
        .allocator = self.alloc,
        .backend = self.config.kmeans_backend,
    }, points, self.rng.intN(count), centers, sums, labels, distances, &counts, entries);
    recordKmeansRunStats(self, stats);
    self.write_profile.emeans_leaf_split_calls += 1;

    const minimum = @min(count / 2, @max(1, (count * self.config.kmeans_min_balance_pct + 99) / 100));
    if (counts[0] < minimum or counts[1] < minimum) {
        // Rank by relative preference for the left cluster, breaking ties by
        // stable ID and input position. This also splits identical vectors.
        for (entries, points, 0..) |*entry, point, i| entry.* = .{
            .point_index = i,
            .cluster = 0,
            .distance = vec.l2SquaredDistance(point.vector, centers[0..dims]) - vec.l2SquaredDistance(point.vector, centers[dims..]),
        };
        std.mem.sort(kmeans.Entry, entries, ids, struct {
            fn lessThan(stable_ids: []const u64, a: kmeans.Entry, b: kmeans.Entry) bool {
                if (a.distance != b.distance) return a.distance < b.distance;
                const aid = stable_ids[a.point_index];
                const bid = stable_ids[b.point_index];
                return aid < bid or (aid == bid and a.point_index < b.point_index);
            }
        }.lessThan);
        counts[0] = std.math.clamp(counts[0], minimum, count - minimum);
        counts[1] = count - counts[0];
        for (entries, 0..) |entry, i| labels[entry.point_index] = @intFromBool(i >= counts[0]);
        self.write_profile.emeans_leaf_split_rebalances += 1;
    }

    const left = try self.alloc.alloc(u64, counts[0]);
    errdefer self.alloc.free(left);
    const right = try self.alloc.alloc(u64, counts[1]);
    errdefer self.alloc.free(right);
    const c1 = try self.alloc.alloc(f32, dims);
    errdefer self.alloc.free(c1);
    const c2 = try self.alloc.alloc(f32, dims);
    errdefer self.alloc.free(c2);
    @memset(c1, 0);
    @memset(c2, 0);
    var cursor = [_]usize{ 0, 0 };
    for (labels, ids, points) |label, id, point| {
        const group = if (label == 0) left else right;
        group[cursor[label]] = id;
        cursor[label] += 1;
        vec.add(if (label == 0) c1 else c2, point.vector);
    }
    vec.scale(1.0 / @as(f32, @floatFromInt(counts[0])), c1);
    vec.scale(1.0 / @as(f32, @floatFromInt(counts[1])), c2);
    return .{ .c1 = c1, .g1 = left, .c2 = c2, .g2 = right };
}

// A collision can lose a reuse opportunity, never merge two different rows.
// Compare the actual partition inputs (including reconstructed prefixes).
// This map must never be used as evidence of equal authoritative payloads.
fn splitRepresentatives(alloc: Allocator, vectors: *const vec.Set, slots: []u64, scratch: []f32) ?[]u32 {
    const count = slots.len;
    if (count < 64 or count > std.math.maxInt(u32) or vectors.dims < 64) return null;
    @memset(slots, 0);
    const reps = std.mem.bytesAsSlice(u32, std.mem.sliceAsBytes(scratch));
    var saved: usize = 0;
    var collisions: usize = 0;
    for (reps, 0..) |*rep, i| {
        const v = vectors.atConst(i);
        const fingerprint = [4]f32{ v[0], v[v.len / 3], v[v.len / 2], v[v.len - 1] };
        const slot = &slots[@intCast(std.hash.Wyhash.hash(0, std.mem.asBytes(&fingerprint)) % count)];
        rep.* = @intCast(i);
        if (slot.* != 0) {
            const j: usize = @intCast(slot.* - 1);
            if (std.mem.eql(u8, std.mem.sliceAsBytes(v), std.mem.sliceAsBytes(vectors.atConst(j)))) {
                rep.* = @intCast(j);
                saved += 1;
                continue;
            }
            // Sparse rows can all share the same sampled coordinates.
            // Stop comparing full rows if the fingerprint has no selectivity.
            collisions += 1;
            if (saved == 0 and collisions >= 16 and collisions * 2 > i) return null;
        }
        slot.* = i + 1;
    }
    if (saved < count / 8) return null;
    return alloc.dupe(u32, reps) catch null;
}

fn splitVectorSetKmeans(
    self: anytype,
    vectors: *const vec.Set,
    ids: []const u64,
) !SplitResult {
    return splitVectorSetKmeansImpl(self, vectors, ids, true);
}

fn splitVectorSetKmeansImpl(self: anytype, vectors: *const vec.Set, ids: []const u64, reuse_distances: bool) !SplitResult {
    const dims = self.config.dims;
    const count = ids.len;

    const left_centroid = try self.alloc.alloc(f32, dims);
    errdefer self.alloc.free(left_centroid);
    const right_centroid = try self.alloc.alloc(f32, dims);
    errdefer self.alloc.free(right_centroid);
    const new_left = try self.alloc.alloc(f32, dims);
    defer self.alloc.free(new_left);
    const new_right = try self.alloc.alloc(f32, dims);
    defer self.alloc.free(new_right);
    const assignments = try self.alloc.alloc(u64, count);
    defer self.alloc.free(assignments);
    const temp_dists = try self.alloc.alloc(f32, count);
    defer self.alloc.free(temp_dists);

    const reps = if (reuse_distances) splitRepresentatives(self.alloc, vectors, assignments, temp_dists) else null;
    if (reps) |r| addApplyWorkspaceBytes(self, r.len * @sizeOf(u32));
    defer if (reps) |r| {
        releaseApplyWorkspaceBytes(self, r.len * @sizeOf(u32));
        self.alloc.free(r);
    };
    const left_idx = self.rng.intN(count);
    @memcpy(left_centroid, vectors.atConst(left_idx));

    var dist_sum: f32 = 0;
    var min_dist: f32 = std.math.inf(f32);
    for (0..count) |i| {
        if (reps) |r| if (r[i] != i) {
            const d = temp_dists[r[i]];
            temp_dists[i] = d;
            dist_sum += d;
            min_dist = @min(min_dist, d);
            continue;
        };
        var d = vec.distance(vectors.atConst(i), left_centroid, self.config.metric);
        if (self.config.metric == .inner_product) {
            const norm = vec.norm(vectors.atConst(i));
            if (norm != 0) d /= norm;
        }
        temp_dists[i] = d;
        dist_sum += d;
        min_dist = @min(min_dist, d);
    }
    dist_sum += @as(f32, @floatFromInt(count)) * -min_dist;
    if (min_dist != 0) {
        for (temp_dists) |*d| d.* -= min_dist;
    }
    if (dist_sum > 0) {
        vec.scale(1.0 / dist_sum, temp_dists);
    }
    var cum: f32 = 0;
    const rnd = self.rng.float32();
    var right_idx: usize = count - 1;
    for (temp_dists, 0..) |p, i| {
        cum += p;
        if (rnd < cum) {
            right_idx = i;
            break;
        }
    }
    @memcpy(right_centroid, vectors.atConst(right_idx));

    const tolerance = calcTolerance(self, vectors, count);
    const max_iter = self.config.kmeans_max_iter;
    for (0..max_iter) |_| {
        try assignPartitions(self, vectors, count, left_centroid, right_centroid, assignments, temp_dists, reps);
        // Accumulate every member in original order for bit-identical
        // multiplicity weighting, including ties assigned to both children.
        calcPartitionCentroids(vectors, count, assignments, new_left, new_right);
        const left_shift = vec.l2SquaredDistance(left_centroid, new_left);
        const right_shift = vec.l2SquaredDistance(right_centroid, new_right);
        @memcpy(left_centroid, new_left);
        @memcpy(right_centroid, new_right);
        if (left_shift + right_shift <= tolerance) break;
    }

    try assignPartitions(self, vectors, count, left_centroid, right_centroid, assignments, temp_dists, reps);

    if (self.config.metric == .cosine) {
        _ = vec.normalize(left_centroid);
        _ = vec.normalize(right_centroid);
    }

    var g1_count: usize = 0;
    for (assignments) |a| {
        if (a == 0) g1_count += 1;
    }
    return finishPartition(self.alloc, ids, assignments, g1_count, left_centroid, right_centroid);
}

// Both splitters know the exact sizes. Keep centroid ownership with
// the caller until both result buffers have been allocated.
fn finishPartition(
    alloc: Allocator,
    ids: []const u64,
    assignments: []const u64,
    left_count: usize,
    left_centroid: []f32,
    right_centroid: []f32,
) !SplitResult {
    const out_g1 = try alloc.alloc(u64, left_count);
    errdefer alloc.free(out_g1);
    const out_g2 = try alloc.alloc(u64, ids.len - left_count);
    errdefer alloc.free(out_g2);

    var left_pos: usize = 0;
    var right_pos: usize = 0;
    for (assignments, 0..) |a, i| {
        if (a == 0) {
            out_g1[left_pos] = ids[i];
            left_pos += 1;
        } else {
            out_g2[right_pos] = ids[i];
            right_pos += 1;
        }
    }

    return .{
        .c1 = left_centroid,
        .g1 = out_g1,
        .c2 = right_centroid,
        .g2 = out_g2,
    };
}

test "Hilbert directory split releases both groups on allocation failure" {
    const Check = struct {
        alloc: Allocator,
        config: struct { dims: u32 = 2, metric: vec.DistanceMetric = .cosine } = .{},
        hilbert: vec.Hilbert,

        fn getHilbert(self: *@This()) !*vec.Hilbert {
            return &self.hilbert;
        }

        fn run(a: Allocator) !void {
            var index = @This(){ .alloc = a, .hilbert = try vec.Hilbert.init(a, 2) };
            defer index.hilbert.deinit();
            var matrix = [_]f32{ 1, 0, 0, 0, -1, 0 };
            const split = try splitVectorSetHilbert(&index, &.{ .dims = 2, .count = 3, .data = &matrix }, &.{ 1, 2, 3 });
            defer a.free(split.c1);
            defer a.free(split.c2);
            defer a.free(split.g1);
            defer a.free(split.g2);
            try std.testing.expectEqual(@as(usize, 1), split.g1.len);
            try std.testing.expectEqual(@as(usize, 2), split.g2.len);
            try std.testing.expectEqual(@as(u64, 6), split.g1[0] + split.g2[0] + split.g2[1]);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

fn splitVectorSetHilbert(
    self: anytype,
    vectors: *const vec.Set,
    ids: []const u64,
) !SplitResult {
    const dims = self.config.dims;
    const count = ids.len;
    const assignments = try self.alloc.alloc(u64, count);
    defer self.alloc.free(assignments);

    const Entry = struct {
        index: usize,
        embedding: []const u8,
    };
    const entries = try self.alloc.alloc(Entry, count);
    defer self.alloc.free(entries);

    const hilbert = try self.getHilbert();
    const embedding_len = hilbert.byteLen();
    const embeddings = try self.alloc.alloc(u8, count * embedding_len);
    defer self.alloc.free(embeddings);
    const coords = try self.alloc.alloc(u32, hilbert.dimension);
    defer self.alloc.free(coords);

    for (0..count) |i| {
        const embedding = embeddings[i * embedding_len ..][0..embedding_len];
        try hilbert.encodeVecBytesInto(vectors.atConst(i), coords, embedding);
        entries[i] = .{
            .index = i,
            .embedding = embedding,
        };
    }

    std.mem.sort(Entry, entries, {}, struct {
        fn lessThan(_: void, a: Entry, b: Entry) bool {
            return std.mem.order(u8, a.embedding, b.embedding) == .lt;
        }
    }.lessThan);

    const split_point = count / 2;
    for (entries, 0..) |entry, i| {
        assignments[entry.index] = if (i < split_point) 0 else 1;
    }

    const left_centroid = try self.alloc.alloc(f32, dims);
    errdefer self.alloc.free(left_centroid);
    const right_centroid = try self.alloc.alloc(f32, dims);
    errdefer self.alloc.free(right_centroid);
    calcPartitionCentroids(vectors, count, assignments, left_centroid, right_centroid);

    if (self.config.metric == .cosine) {
        _ = vec.normalize(left_centroid);
        _ = vec.normalize(right_centroid);
    }

    return finishPartition(self.alloc, ids, assignments, split_point, left_centroid, right_centroid);
}

fn assignPartitions(
    self: anytype,
    vectors: *const vec.Set,
    count: usize,
    left_centroid: []const f32,
    right_centroid: []const f32,
    assignments: []u64,
    temp_dists: []f32,
    reps: ?[]const u32,
) !void {
    const spherical = self.config.metric == .cosine;

    var inv_left_norm: f32 = 1;
    var inv_right_norm: f32 = 1;
    if (spherical) {
        const ln = vec.norm(left_centroid);
        if (ln != 0) inv_left_norm = 1.0 / ln;
        const rn = vec.norm(right_centroid);
        if (rn != 0) inv_right_norm = 1.0 / rn;
    }

    var left_count: usize = 0;
    for (0..count) |i| {
        if (reps) |r| if (r[i] != i) {
            temp_dists[i] = temp_dists[r[i]];
            if (temp_dists[i] < 0) left_count += 1;
            continue;
        };
        const v = vectors.atConst(i);
        var left_dist: f32 = undefined;
        var right_dist: f32 = undefined;
        if (spherical) {
            left_dist = -vec.dot(v, left_centroid) * inv_left_norm;
            right_dist = -vec.dot(v, right_centroid) * inv_right_norm;
        } else if (self.config.metric == .inner_product) {
            left_dist = -vec.dot(v, left_centroid);
            right_dist = -vec.dot(v, right_centroid);
        } else {
            left_dist = vec.l2SquaredDistance(v, left_centroid);
            right_dist = vec.l2SquaredDistance(v, right_centroid);
        }
        temp_dists[i] = left_dist - right_dist;
        if (temp_dists[i] < 0) left_count += 1;
    }

    const min_count = (count * self.config.kmeans_min_balance_pct + 99) / 100;
    if (left_count >= min_count and (count - left_count) >= min_count) {
        for (0..count) |i| {
            assignments[i] = if (temp_dists[i] < 0) 0 else 1;
        }
        return;
    }

    const offsets = try self.alloc.alloc(usize, count);
    defer self.alloc.free(offsets);
    for (0..count) |i| offsets[i] = i;

    stableSortOffsetsByDistance(offsets, temp_dists);

    var adj_left = left_count;
    if (adj_left < min_count) {
        adj_left = min_count;
    } else if (count - adj_left < min_count) {
        adj_left = count - min_count;
    }

    for (0..count) |i| {
        if (i < adj_left) {
            assignments[offsets[i]] = 0;
        } else {
            assignments[offsets[i]] = 1;
        }
    }
}

fn stableSortOffsetsByDistance(offsets: []usize, distances: []const f32) void {
    var i: usize = 1;
    while (i < offsets.len) : (i += 1) {
        const key = offsets[i];
        const key_dist = distances[key];
        var j = i;
        while (j > 0 and distances[offsets[j - 1]] > key_dist) : (j -= 1) {
            offsets[j] = offsets[j - 1];
        }
        offsets[j] = key;
    }
}

fn calcPartitionCentroids(
    vectors: *const vec.Set,
    count: usize,
    assignments: []const u64,
    c0: []f32,
    c1: []f32,
) void {
    @memset(c0, 0);
    @memset(c1, 0);
    var n0: usize = 0;
    var n1: usize = 0;
    for (0..count) |i| {
        const v = vectors.atConst(i);
        if (assignments[i] == 0) {
            vec.add(c0, v);
            n0 += 1;
        } else {
            vec.add(c1, v);
            n1 += 1;
        }
    }
    if (n0 > 0) vec.scale(1.0 / @as(f32, @floatFromInt(n0)), c0);
    if (n1 > 0) vec.scale(1.0 / @as(f32, @floatFromInt(n1)), c1);
}

fn calcTolerance(self: anytype, vectors: *const vec.Set, count: usize) f32 {
    if (count < 2) return 0;
    const dims = self.config.dims;

    const means = self.alloc.alloc(f32, dims) catch return 0;
    defer self.alloc.free(means);
    const m2 = self.alloc.alloc(f32, dims) catch return 0;
    defer self.alloc.free(m2);

    @memset(means, 0);
    @memset(m2, 0);

    for (0..count) |i| {
        const v = vectors.atConst(i);
        const sample_index: f32 = @floatFromInt(i + 1);
        for (0..dims) |d| {
            const delta = v[d] - means[d];
            means[d] += delta / sample_index;
            const delta2 = v[d] - means[d];
            m2[d] += delta * delta2;
        }
    }

    var variance_sum: f32 = 0;
    const inv_count_minus_one = 1.0 / @as(f32, @floatFromInt(count - 1));
    for (0..dims) |d| {
        variance_sum += m2[d] * inv_count_minus_one;
    }
    return (variance_sum / @as(f32, @floatFromInt(dims))) * 1e-4;
}

fn buildOrderedLeafSplit(
    self: anytype,
    vectors: *const vec.Set,
    entries: []const LeafKeyEntry,
    left_count: usize,
) !SplitResult {
    const dims = self.config.dims;
    const left_centroid = try self.alloc.alloc(f32, dims);
    errdefer self.alloc.free(left_centroid);
    const right_centroid = try self.alloc.alloc(f32, dims);
    errdefer self.alloc.free(right_centroid);
    @memset(left_centroid, 0);
    @memset(right_centroid, 0);

    const g1 = try self.alloc.alloc(u64, left_count);
    errdefer self.alloc.free(g1);
    const g2 = try self.alloc.alloc(u64, entries.len - left_count);
    errdefer self.alloc.free(g2);

    for (entries[0..left_count], 0..) |entry, i| {
        g1[i] = entry.member_id;
        vec.add(left_centroid, vectors.atConst(entry.index));
    }
    for (entries[left_count..], 0..) |entry, i| {
        g2[i] = entry.member_id;
        vec.add(right_centroid, vectors.atConst(entry.index));
    }

    vec.scale(1.0 / @as(f32, @floatFromInt(g1.len)), left_centroid);
    vec.scale(1.0 / @as(f32, @floatFromInt(g2.len)), right_centroid);
    if (self.config.metric == .cosine) {
        _ = vec.normalize(left_centroid);
        _ = vec.normalize(right_centroid);
    }

    return .{
        .c1 = left_centroid,
        .g1 = g1,
        .c2 = right_centroid,
        .g2 = g2,
    };
}

fn splitObjective(
    self: anytype,
    vectors: *const vec.Set,
    member_ids: []const u64,
    split: *const SplitResult,
) !f32 {
    var left = std.AutoHashMapUnmanaged(u64, void).empty;
    defer left.deinit(self.alloc);
    try left.ensureTotalCapacity(self.alloc, @intCast(split.g1.len));
    for (split.g1) |id| left.putAssumeCapacity(id, {});

    var total: f32 = 0;
    for (member_ids, 0..) |member_id, i| {
        const centroid = if (left.contains(member_id)) split.c1 else split.c2;
        total += vec.distance(vectors.atConst(i), centroid, self.config.metric);
    }
    return total;
}

fn orderedLeafSplitObjective(
    self: anytype,
    vectors: *const vec.Set,
    entries: []const LeafKeyEntry,
    left_count: usize,
) !f32 {
    const dims = self.config.dims;
    const left_centroid = try self.alloc.alloc(f32, dims);
    defer self.alloc.free(left_centroid);
    const right_centroid = try self.alloc.alloc(f32, dims);
    defer self.alloc.free(right_centroid);
    @memset(left_centroid, 0);
    @memset(right_centroid, 0);

    for (entries[0..left_count]) |entry| vec.add(left_centroid, vectors.atConst(entry.index));
    for (entries[left_count..]) |entry| vec.add(right_centroid, vectors.atConst(entry.index));
    vec.scale(1.0 / @as(f32, @floatFromInt(left_count)), left_centroid);
    vec.scale(1.0 / @as(f32, @floatFromInt(entries.len - left_count)), right_centroid);
    if (self.config.metric == .cosine) {
        _ = vec.normalize(left_centroid);
        _ = vec.normalize(right_centroid);
    }

    var total: f32 = 0;
    for (entries[0..left_count]) |entry| total += vec.distance(vectors.atConst(entry.index), left_centroid, self.config.metric);
    for (entries[left_count..]) |entry| total += vec.distance(vectors.atConst(entry.index), right_centroid, self.config.metric);
    return total;
}

fn validateQuantizedSet(self: anytype, qs: *const hbc_runtime.QuantizedSet, expected_count: usize) !void {
    switch (qs.*) {
        .nonquant => |*set| {
            const dims: usize = @intCast(set.vectors.dims);
            if (dims != self.config.dims) return error.Corrupted;
            if (set.getCount() != expected_count) return error.Corrupted;
            if (set.vectors.data.len != expected_count * self.config.dims) return error.Corrupted;
        },
        .rabit => |*set| {
            if (set.metric != self.config.metric) return error.Corrupted;
            if (set.centroid.len != self.config.dims) return error.Corrupted;
            if (set.getCount() != expected_count) return error.Corrupted;

            const expected_width = rabitq.codeWidth(self.config.dims);
            if (set.codes.width != expected_width) return error.Corrupted;
            if (set.codes.count != expected_count) return error.Corrupted;
            if (set.codes.data.len != expected_count * expected_width) return error.Corrupted;
            if (set.code_counts.len != expected_count) return error.Corrupted;
            if (set.centroid_distances.len != expected_count) return error.Corrupted;
            if (set.quantized_dot_products.len != expected_count) return error.Corrupted;
            if (self.config.metric != .l2_squared and set.centroid_dot_products.len != expected_count) {
                return error.Corrupted;
            }
            // Extended codes are optional (older payloads lack them) but must
            // be complete when present.
            if (set.ex_bits != 0 and (set.ex_bits > 8 or !set.hasEx())) return error.Corrupted;
        },
    }
}

fn rebuildQuantizedSubtree(self: anytype, txn: anytype, node_id: u64) !void {
    var node = try loadNode(self, txn, node_id);
    defer node.deinit(self.alloc);
    if (!node.is_leaf) {
        for (node.children) |child_id| {
            try rebuildQuantizedSubtree(self, txn, child_id);
        }
    }
    try rebuildQuantizedNodeWithOptions(self, txn, &node, .{}, nowNsU64Fixed, elapsedSinceU64Fixed);
}

fn deferQuantizedRebuild(options: anytype) bool {
    const Options = @TypeOf(options);
    if (@hasField(Options, "defer_quantized_rebuild")) {
        return @field(options, "defer_quantized_rebuild");
    }
    return false;
}

fn isNotFoundGeneric(err: anyerror) bool {
    return err == error.NotFound;
}

/// Approximate searches tolerate stale topology references so repair can run
/// without turning a partially useful index into an outage. Full-effort
/// searches promise coverage of the published snapshot, so the same missing
/// node must be surfaced instead of silently weakening that contract.
fn handleTraversalNodeLoadError(err: anyerror, coverage_policy: search_types.CoveragePolicy) !void {
    if (!isNotFoundGeneric(err)) return err;
    if (coverage_policy == .complete_snapshot) return error.IncompletePublishedSnapshot;
}

fn nowNsI128Fixed() i128 {
    return 0;
}

fn elapsedSinceNsFixed(start: i128) u64 {
    _ = start;
    return 0;
}

fn nowNsU64Fixed() u64 {
    return 0;
}

fn elapsedSinceU64Fixed(start: u64) u64 {
    _ = start;
    return 0;
}

fn now_fn_u64_adapter(now_fn: fn () u64) fn () i128 {
    return struct {
        const inner = now_fn;
        fn call() i128 {
            return @intCast(inner());
        }
    }.call;
}

fn elapsed_fn_u64_adapter(elapsed_fn: fn (u64) u64) fn (i128) u64 {
    return struct {
        const inner = elapsed_fn;
        fn call(start: i128) u64 {
            return inner(@intCast(start));
        }
    }.call;
}

fn checkEmeansLeafSplit(alloc: Allocator, identical: bool) !void {
    const go_rand = @import("antfly_vector").go_rand;
    const Mock = struct {
        alloc: Allocator,
        config: types.HBCConfig = .{ .dims = 3, .experimental_emeans_leaf_splits = true, .kmeans_backend = .cpu },
        rng: go_rand.GoPcg = go_rand.GoPcg.init(42, 1024),
        write_profile: hbc_runtime.WriteProfile = .{},
    };
    var mock = Mock{ .alloc = alloc };
    var raw: [33]f32 = @splat(0);
    if (!identical) @memset(raw[30..], 100);
    const vectors = vec.Set{ .dims = 3, .count = 11, .data = &raw };
    const ids = [_]u64{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 };
    const split = try splitLeafVectorSetEmeans(&mock, &vectors, &ids);
    defer alloc.free(split.g1);
    defer alloc.free(split.g2);
    defer alloc.free(split.c1);
    defer alloc.free(split.c2);
    try std.testing.expect(split.g1.len >= 4 and split.g2.len >= 4);
    var seen: [11]bool = @splat(false);
    for ([_][]const u64{ split.g1, split.g2 }, [_][]const f32{ split.c1, split.c2 }) |group, centroid| {
        var expected: [3]f32 = @splat(0);
        for (group) |id| {
            try std.testing.expect(!seen[id - 1]);
            seen[id - 1] = true;
            vec.add(&expected, vectors.atConst(id - 1));
        }
        vec.scale(1.0 / @as(f32, @floatFromInt(group.len)), &expected);
        for (expected, centroid) |want, got| try std.testing.expectApproxEqAbs(want, got, 0.0001);
    }
    for (seen) |present| try std.testing.expect(present);
    try std.testing.expectEqual(@as(u64, 1), mock.write_profile.emeans_leaf_split_calls);
    try std.testing.expectEqual(@as(u64, 66), mock.write_profile.kmeans_assignment_points_total);
    if (identical) try std.testing.expectEqual(@as(u64, 1), mock.write_profile.emeans_leaf_split_rebalances);
}

// Diagnostic only. Isolate the routing loss of one split from ANN scoring.
// A query visits one child and reranks its members exactly; the oracle
// scores the entire unsplit leaf. All arms share data, queries and RNG.
test "four bit split inherited cap encloses all parent directions and fails open on unknown radii" {
    const parent = [_]f32{ 2, 0 };
    const diameter = conservativeCosineRadius(2);
    for ([_]f32{ -1, std.math.nan(f32), std.math.inf(f32), 2, 4 }) |r| {
        try std.testing.expectEqual(diameter, inheritedCosineRadius(&parent, r, &parent));
    }
    try std.testing.expectEqual(diameter, inheritedCosineRadius(&parent, 0.1, &.{ 0, 0 }));
    try std.testing.expectEqual(diameter, inheritedCosineRadius(&parent, 0.1, &.{ std.math.nan(f32), 0 }));
    try std.testing.expectEqual(diameter, inheritedCosineRadius(&parent, 0.1, &.{ -1, 0 }));
    try std.testing.expect(inheritedCosineRadius(&parent, 0.1, &parent) < 0.101);
    for (0..65) |i| {
        const alpha = @as(f64, @floatFromInt(i)) * std.math.pi / 64;
        const child = [_]f32{ @floatCast(3 * @cos(alpha)), @floatCast(3 * @sin(alpha)) };
        for (0..65) |j| {
            const theta = @as(f64, @floatFromInt(j)) * std.math.pi / 64;
            const inherited = inheritedCosineRadius(&parent, conservativeCosineRadius(@floatCast(2 * @sin(theta / 2))), &child);
            const exact = 2 * @sin(@min(@as(f64, std.math.pi), alpha + theta) / 2);
            try std.testing.expect(@as(f64, inherited) >= exact);
        }
    }
}

test "four bit split reuse preserves scoring origin and rejects non-append membership" {
    const a = std.testing.allocator;
    const Mock = struct {
        alloc: std.mem.Allocator,
        config: types.HBCConfig,
        quantizer: quantizer_mod.RaBitQuantizer,
        prefix: hbc_runtime.NativeLeafScanView,
        update: bool = false,
        pub fn splitAppendPrefix(m: *@This(), _: std.mem.Allocator, _: *const types.Node) !?hbc_runtime.NativeLeafScanView {
            return m.prefix;
        }
        fn get(ptr: *const anyopaque, id: u64) ?[]const f32 {
            const m: *const @This() = @ptrCast(@alignCast(ptr));
            return if (id == 3 or (id == 1 and m.update)) &.{ 0, 0, 1, 0 } else null;
        }
        fn transformVector(_: *@This(), src: []const f32, out: []f32) []const f32 {
            @memcpy(out, src);
            return out;
        }
    };
    const origin = [_]f32{ 0.5, 0.5, 0.5, 0.5 };
    const data = [_]f32{ 1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 0 };
    var idx: Mock = .{ .alloc = a, .config = .{ .dims = 4, .metric = .cosine, .use_quantization = true, .quantization_bits = 4, .split_algo = .kmeans, .prefer_key_local_leaf_splits = false }, .quantizer = try quantizer_mod.RaBitQuantizer.init(a, 4, 42, .cosine), .prefix = undefined };
    defer idx.quantizer.deinit();
    idx.quantizer.ex_bits = 4;
    idx.prefix = .{ .member_ids = &.{ 1, 2 }, .quantized = .{ .rabit = try idx.quantizer.quantize(&origin, data[0..8], 2) } };
    defer idx.prefix.quantized.deinit(a);
    var ids = [_]u64{ 1, 2, 3 };
    const node: types.Node = .{ .id = 2, .is_leaf = true, .level = 1, .parent = 1, .centroid = &.{}, .children = &.{}, .members = &ids };
    var matrix: [12]f32 = undefined;
    var opts: hbc_runtime.BatchInsertOptions = .{ .skip_vector_store = true, .assume_absent_ids = true, .batch_vectors = .{ .ptr = &idx, .getFn = Mock.get } };
    var reused = (try prepareSplitReuse(&idx, &node, opts, &matrix)) orelse return error.ExpectedSplitReuse;
    defer reused.deinit(a);
    var exact = try idx.quantizer.quantize(&origin, &data, 3);
    defer exact.deinit(a);
    try std.testing.expectEqualDeep(exact, reused.rabit);
    try std.testing.expectEqualSlices(f32, data[8..], matrix[8..]);
    try vec.validateUnitVectorSet(&.{ .dims = 4, .count = 3, .data = &matrix });
    // A valid reusable prefix must not influence stable replay placement.
    opts.exact_split_routing = true;
    try std.testing.expect(try prepareSplitReuse(&idx, &node, opts, &matrix) == null);
    opts.exact_split_routing = false;
    opts.assume_absent_ids = false;
    try std.testing.expect(try prepareSplitReuse(&idx, &node, opts, &matrix) == null);
    opts.assume_absent_ids = true;
    opts.recompute_coalesced_centroids = true;
    try std.testing.expect(try prepareSplitReuse(&idx, &node, opts, &matrix) == null);
    opts.recompute_coalesced_centroids = false;
    idx.config.quantization_bits = 1;
    try std.testing.expect(try prepareSplitReuse(&idx, &node, opts, &matrix) == null);
    idx.config.quantization_bits = 4;
    var root = node;
    root.parent = 0;
    try std.testing.expect(try prepareSplitReuse(&idx, &root, opts, &matrix) == null);
    idx.update = true;
    try std.testing.expect(try prepareSplitReuse(&idx, &node, opts, &matrix) == null);
    idx.update = false;
    ids = .{ 2, 1, 3 };
    try std.testing.expect(try prepareSplitReuse(&idx, &node, opts, &matrix) == null);
    ids = .{ 1, 2, 4 };
    try std.testing.expect(try prepareSplitReuse(&idx, &node, opts, &matrix) == null);
}

test "duplicate partition distances preserve weighted splits and collision safety" {
    const a = std.testing.allocator;
    const d = 768;
    const n = 512;
    const data = try a.alloc(f32, n * d);
    defer a.free(data);
    const set = vec.Set{ .count = n, .dims = d, .data = data };
    var ids: [n]u64 = undefined;
    var slots: [n]u64 = undefined;
    var scratch: [n]f32 = undefined;
    var rng = std.Random.DefaultPrng.init(17);
    const rand = rng.random();
    for ([_]usize{ n, 73, 1, 0, 73 }, 0..) |unique, case| {
        const reconstructed = case == 4;
        if (unique == 73) rng = std.Random.DefaultPrng.init(17);
        for (&ids, 0..) |*id, i| {
            id.* = 1000 + i;
            const row = data[i * d ..][0..d];
            if (unique == 0) {
                @memset(row, 0);
                row[1 + i] = 1; // all fingerprints collide
            } else if (i < unique) {
                for (row) |*x| x.* = rand.floatNorm(f32);
                _ = vec.normalize(row);
            } else @memcpy(row, set.atConst(i % unique));
        }
        if (reconstructed) {
            // Same 73 source vectors, but the last 64 are fresh appends.
            const codec = try @import("antfly_vector").rabitq_ex.Codec.init(d, 4, .cosine);
            const code = try a.alloc(u8, codec.rowBytes());
            defer a.free(code);
            var center: [d]f32 = undefined;
            for (&center) |*x| x.* = rand.floatNorm(f32);
            _ = vec.normalize(&center);
            for (0..n - 64) |i| {
                const row = data[i * d ..][0..d];
                try codec.encodeAlloc(a, &center, row, code);
                codec.decode(&center, code, row);
                _ = vec.normalize(row);
            }
        }
        const reps = splitRepresentatives(a, &set, &slots, &scratch);
        defer if (reps) |r| a.free(r);
        try std.testing.expectEqual(unique == 1 or unique == 73, reps != null);
        var ns = [_]u64{ 0, 0 };
        const runs = if (builtin.mode == .fast) 40 else 2;
        for (0..runs) |seed| {
            var splits: [2]SplitResult = undefined;
            var completed: usize = 0;
            defer for (splits[0..completed]) |s| {
                a.free(s.c1);
                a.free(s.c2);
                a.free(s.g1);
                a.free(s.g2);
            };
            for (0..2) |j| {
                const mode = (seed + j) % 2;
                var index = .{ .alloc = a, .config = types.HBCConfig{ .metric = .cosine, .dims = d }, .rng = @import("antfly_vector").go_rand.GoPcg.init(seed, 42) };
                const start = kmeans.monotonicNs();
                splits[j] = try splitVectorSetKmeansImpl(&index, &set, &ids, mode == 1);
                ns[mode] += kmeans.monotonicNs() -| start;
                completed += 1;
            }
            try std.testing.expect(splits[0].g1.len > 0 and splits[0].g2.len > 0);
            try std.testing.expectEqual(n, splits[0].g1.len + splits[0].g2.len);
            try std.testing.expectEqualSlices(u64, splits[0].g1, splits[1].g1);
            try std.testing.expectEqualSlices(u64, splits[0].g2, splits[1].g2);
            try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(splits[0].c1), std.mem.sliceAsBytes(splits[1].c1));
            try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(splits[0].c2), std.mem.sliceAsBytes(splits[1].c2));
        }
        if (builtin.mode == .fast) std.debug.print("split_distances unique={} reconstructed={} runs={} control_ns={} adaptive_ns={}\n", .{ unique, reconstructed, runs, ns[0], ns[1] });
    }
}

test "four bit split routing guards repeated codes per leaf" {
    var center: [16]f32 = @splat(0);
    var counts: [13]u32 = @splat(0);
    var words = [_]u64{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 };
    var codes = proto.RaBitQuantizedVectorSet{ .centroid = &center, .code_counts = &counts, .ex_bits = 4, .ex_codes = &words };
    const a = std.testing.allocator;
    try std.testing.expect(!repetitiveSplitCodes(a, &codes));
    words[12] = 1;
    words[11] = 1;
    try std.testing.expect(!repetitiveSplitCodes(a, &codes));
    words[10] = 2;
    try std.testing.expect(repetitiveSplitCodes(a, &codes));
    codes.code_counts = counts[0..12];
    try std.testing.expect(repetitiveSplitCodes(a, &codes));
    @memset(&words, 0);
    try std.testing.expect(repetitiveSplitCodes(a, &codes));
    for (&words, 0..) |*word, i| word.* = i;
    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    try std.testing.expect(repetitiveSplitCodes(failing.allocator(), &codes));
}

test "four bit split routing against exhaustive cosine" {
    const a = std.testing.allocator;
    const d = 768;
    const n = 512;
    const av = @import("antfly_vector");
    const codec = try av.rabitq_ex.Codec.init(d, 4, .cosine);
    const original = try a.alloc(f32, n * d);
    defer a.free(original);
    const decoded = try a.alloc(f32, n * d);
    defer a.free(decoded);
    const mixed = try a.alloc(f32, n * d);
    defer a.free(mixed);
    const code = try a.alloc(u8, codec.rowBytes());
    defer a.free(code);
    const Item = struct {
        row: usize,
        score: f32,
        fn less(_: void, x: @This(), y: @This()) bool {
            return if (x.score == y.score) x.row < y.row else x.score < y.score;
        }
    };
    var ids: [n]u64 = undefined;
    for (&ids, 0..) |*id, i| id.* = i;
    var prng = std.Random.DefaultPrng.init(8135);
    const random = prng.random();
    for ([_]f32{ 0, 0.12, 0.4 }) |signal| {
        var axis: [d]f32 = undefined;
        var origin: [d]f32 = undefined;
        for (&axis, &origin) |*x, *y| {
            x.* = random.floatNorm(f32);
            y.* = random.floatNorm(f32);
        }
        _ = vec.normalize(&axis);
        _ = vec.normalize(&origin);
        var residual_error: [n]f32 = undefined;
        var decoded_norm: [n]f32 = undefined;
        var origin_dot: [n]f32 = undefined;
        for (0..n) |i| {
            const row = original[i * d ..][0..d];
            const approx = decoded[i * d ..][0..d];
            const side = if (i % 2 == 0) signal else -signal;
            for (row, axis, origin) |*x, b, c| x.* = random.floatNorm(f32) * 0.036 + c + side * b;
            _ = vec.normalize(row);
            try codec.encodeAlloc(a, &origin, row, code);
            codec.decode(&origin, code, approx);
            const factors = code[codec.codeBytes()..];
            const cosine: f32 = @bitCast(std.mem.readInt(u32, factors[8..12], .little));
            origin_dot[i] = @bitCast(std.mem.readInt(u32, factors[12..16], .little));
            residual_error[i] = codec.rowResidualNorm(code) * @sqrt(@max(0, 2 - 2 * cosine));
            decoded_norm[i] = vec.norm(approx);
            _ = vec.normalize(approx);
        }
        var queries: [64][d]f32 = undefined;
        for (&queries, 0..) |*q, i| {
            for (q, axis, origin) |*x, b, c| x.* = random.floatNorm(f32) * 0.036 + c + (if (i % 2 == 0) signal else -signal) * b;
            _ = vec.normalize(q);
        }
        const parent_radius = coveringRadiusForMatrix(.cosine, &origin, original, n);
        for ([_]u64{ 17, 31, 83 }) |seed| {
            var control: [n]bool = undefined;
            var margin: [n]Item = undefined;
            for ([_]usize{ n, 0, 64, 128 }) |exact| {
                @memcpy(mixed, decoded);
                if (exact == n) @memcpy(mixed, original) else for (margin[0..exact]) |item| {
                    const start = item.row * d;
                    @memcpy(mixed[start..][0..d], original[start..][0..d]);
                }
                var index = .{ .alloc = a, .config = types.HBCConfig{ .metric = .cosine, .dims = d }, .rng = av.go_rand.GoPcg.init(seed, 42) };
                const split = try splitVectorSetKmeans(&index, &.{ .dims = d, .count = n, .data = mixed }, &ids);
                defer a.free(split.c1);
                defer a.free(split.c2);
                defer a.free(split.g1);
                defer a.free(split.g2);
                var left: [n]bool = @splat(false);
                for (split.g1) |id| left[id] = true;
                if (exact == n) control = left;
                var changed: usize = 0;
                for (0..n) |i| {
                    changed += @intFromBool(left[i] != control[i]);
                    if (exact == 0) {
                        const v = decoded[i * d ..][0..d];
                        margin[i] = .{ .row = i, .score = @abs(vec.dot(v, split.c1) - vec.dot(v, split.c2)) };
                    }
                }
                if (exact == 0) std.mem.sort(Item, &margin, {}, Item.less);
                // Never publish a radius measured on reconstructions. Count
                // original rows that would fall outside that pruning bound.
                var outside: usize = 0;
                var radius_fetches: usize = 0;
                for ([_][]const u64{ split.g1, split.g2 }, [_][]const f32{ split.c1, split.c2 }) |group, center| {
                    // Synthetic unit-vector experiment only. The origin dot
                    // is stored exactly up to rounding. Only the component
                    // perpendicular to the origin incurs reconstruction error.
                    // This slack is empirical, not a production error proof.
                    if (exact == 0) {
                        const along = vec.dot(center, &origin);
                        var perp: [d]f32 = undefined;
                        for (&perp, center, origin) |*p, c, o| p.* = c - along * o;
                        const length = vec.norm(&perp);
                        var bounds: [n]Item = undefined;
                        for (group, 0..) |id, j| {
                            const i: usize = @intCast(id);
                            const approx = decoded[i * d ..][0..d];
                            const lower = along * origin_dot[i] + decoded_norm[i] * vec.dot(approx, &perp) - length * residual_error[i] - 0.0001;
                            bounds[j] = .{ .row = i, .score = lower };
                        }
                        std.mem.sort(Item, bounds[0..group.len], {}, Item.less);
                        var worst = std.math.inf(f32);
                        for (bounds[0..group.len]) |candidate| {
                            if (candidate.score >= worst) break;
                            const i = candidate.row;
                            worst = @min(worst, vec.dot(center, original[i * d ..][0..d]));
                            radius_fetches += 1;
                        }
                        for (group) |id| {
                            const off = @as(usize, @intCast(id)) * d;
                            try std.testing.expect(vec.dot(center, original[off..][0..d]) >= worst);
                        }
                    }
                    const child = try a.alloc(f32, group.len * d);
                    defer a.free(child);
                    for (group, 0..) |id, j| {
                        const off = @as(usize, @intCast(id)) * d;
                        @memcpy(child[j * d ..][0..d], mixed[off..][0..d]);
                    }
                    const radius = coveringRadiusForMatrix(.cosine, center, child, group.len);
                    const inherited = inheritedCosineRadius(&origin, parent_radius, center);
                    for (group) |id| {
                        const off = @as(usize, @intCast(id)) * d;
                        const row = original[off..][0..d];
                        var dot: f64 = 0;
                        var xx: f64 = 0;
                        var cc: f64 = 0;
                        for (row, center) |x, c| {
                            dot += @as(f64, x) * c;
                            xx += @as(f64, x) * x;
                            cc += @as(f64, c) * c;
                        }
                        const squared = 2 - 2 * dot / @sqrt(xx * cc);
                        try std.testing.expect(squared <= @as(f64, inherited) * inherited);
                        if (squared > @as(f64, radius) * radius) outside += 1;
                    }
                }
                if (exact == n) try std.testing.expectEqual(0, outside);
                if (exact == 0) std.debug.print("split_radius signal={d:.2} seed={} fetches={} total={}\n", .{ signal, seed, radius_fetches, n });
                var hits: usize = 0;
                var hits10: usize = 0;
                for (&queries) |*q| {
                    var rank: [n]Item = undefined;
                    for (&rank, 0..) |*r, i| r.* = .{ .row = i, .score = -vec.dot(q, original[i * d ..][0..d]) };
                    std.mem.sort(Item, &rank, {}, Item.less);
                    const go_left = vec.dot(q, split.c1) >= vec.dot(q, split.c2);
                    for (rank[0..100], 0..) |item, j| {
                        if (left[item.row] == go_left) {
                            hits += 1;
                            hits10 += @intFromBool(j < 10);
                        }
                    }
                }
                std.debug.print("split_route signal={d:.2} seed={} exact={} changed={} hits10={} hits100={} outside={}\n", .{ signal, seed, exact, @min(changed, n - changed), hits10, hits, outside });
            }
        }
    }
}

test "e-means leaf split preserves balance members and exact means" {
    try checkEmeansLeafSplit(std.testing.allocator, true);
    try checkEmeansLeafSplit(std.testing.allocator, false);
}

test "e-means leaf split frees scratch and output on allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, checkEmeansLeafSplit, .{false});
}

test "e-means leaf split rejects unsupported configuration" {
    const go_rand = @import("antfly_vector").go_rand;
    const Mock = struct {
        alloc: Allocator = std.testing.allocator,
        config: types.HBCConfig = .{ .dims = 3, .metric = .cosine },
        rng: go_rand.GoPcg = go_rand.GoPcg.init(42, 1024),
        write_profile: hbc_runtime.WriteProfile = .{},
    };
    var mock = Mock{};
    var raw: [6]f32 = @splat(0);
    const vectors = vec.Set{ .dims = 3, .count = 2, .data = &raw };
    const ids = [_]u64{ 1, 2 };
    try std.testing.expectError(error.EmeansRequiresL2, splitLeafVectorSetEmeans(&mock, &vectors, &ids));
    mock.config.metric = .l2_squared;
    mock.config.kmeans_backend = .metal;
    try std.testing.expectError(error.EmeansRequiresCpu, splitLeafVectorSetEmeans(&mock, &vectors, &ids));
    mock.config.kmeans_backend = .cpu;
    mock.config.split_algo = .hilbert;
    try std.testing.expectError(error.EmeansRequiresKmeansSplit, splitLeafVectorSetEmeans(&mock, &vectors, &ids));
}

test "staged mutation copies free every partial item when an allocation fails" {
    const items = [_]store.PendingMutation{
        .{ .namespace = "nodes", .key = "k1", .value = "v1" },
        .{ .namespace = "vecs", .key = "k2", .value = "v2" },
        .{ .namespace = null, .key = "k3", .is_delete = true },
    };
    var fail_index: usize = 0;
    while (fail_index < 16) : (fail_index += 1) {
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_index });
        const alloc = failing.allocator();
        if (dupeOwnedPendingMutationsAlloc(alloc, &items)) |owned| {
            freeStagedMutations(alloc, owned);
        } else |err| try std.testing.expectEqual(error.OutOfMemory, err);
    }
}
