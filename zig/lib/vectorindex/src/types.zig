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

/// Compact physical hint for the lossless residual owned by a shared native
/// exact-vector generation. Consumers must validate every field against the
/// generation lease and fall back to authoritative key lookup on mismatch.
pub const NativeResidualLocation = struct {
    reader_generation: u64,
    reader_shard_id: u32,
    revision: u64,
    residual_offset: u64,
    residual_len: u32,
    residual_checksum: u32,
};

pub const NativeResidualLocationPlane = struct {
    reader_generations: []const u64,
    reader_shard_ids: []const u32,
    revisions: []const u64,
    residual_offsets: []const u64,
    residual_lengths: []const u32,
    residual_checksums: []const u32,

    pub fn validFor(self: @This(), count: usize) bool {
        return self.reader_generations.len == count and
            self.reader_shard_ids.len == count and
            self.revisions.len == count and
            self.residual_offsets.len == count and
            self.residual_lengths.len == count and
            self.residual_checksums.len == count;
    }

    pub fn at(self: @This(), index: usize) ?NativeResidualLocation {
        if (!self.validFor(self.reader_generations.len) or index >= self.reader_generations.len) return null;
        return .{
            .reader_generation = self.reader_generations[index],
            .reader_shard_id = self.reader_shard_ids[index],
            .revision = self.revisions[index],
            .residual_offset = self.residual_offsets[index],
            .residual_len = self.residual_lengths[index],
            .residual_checksum = self.residual_checksums[index],
        };
    }

    pub fn slice(self: @This(), start: usize, end: usize) @This() {
        return .{
            .reader_generations = self.reader_generations[start..end],
            .reader_shard_ids = self.reader_shard_ids[start..end],
            .revisions = self.revisions[start..end],
            .residual_offsets = self.residual_offsets[start..end],
            .residual_lengths = self.residual_lengths[start..end],
            .residual_checksums = self.residual_checksums[start..end],
        };
    }
};
const Allocator = std.mem.Allocator;
const vec = @import("antfly_vector").vector;

pub const HBCConfig = struct {
    pub fn newIndexBits(self: HBCConfig) u8 {
        return if (self.quantization_bits != 0) self.quantization_bits else self.defaultBits();
    }

    pub fn defaultBits(self: HBCConfig) u8 {
        return if (self.use_quantization and self.dims >= 2) 4 else 1;
    }

    // Select rotation only after reading the persisted width. Older one-bit
    // indexes may have neither a width byte nor an explicit rotation option.
    pub fn applyStoredBits(self: *HBCConfig, bits: u8) !void {
        if (bits == 0 or bits > 8) return error.Corrupted;
        if (bits > 1) {
            if (self.dims < 2) return error.InvalidIndexConfig;
            if (self.quantization_bits == 0) self.use_random_ortho_trans = true;
            if (!self.use_random_ortho_trans) return error.QuantizationBitsRequireRotation;
        }
        self.quantization_bits = bits;
    }

    pub const RerankPolicy = enum {
        always,
        boundary,
        never,
    };

    pub const KmeansUpdateStrategy = enum {
        auto,
        scatter,
        segmented,
        metal,
    };

    pub const KmeansBackend = enum {
        auto,
        cpu,
        metal,
    };

    pub const CentroidDirectoryMode = enum {
        auto,
        hbc,
        flat_rabitq,
        flat_exact,
    };

    storage_backend: StorageBackend = .lsm,
    dims: u32,
    metric: vec.DistanceMetric = .l2_squared,
    split_algo: vec.ClustAlgorithm = .kmeans,
    /// Opt-in CPU L2 e-means for ordinary binary leaf splits only.
    experimental_emeans_leaf_splits: bool = false,
    branching_factor: u32 = 16,
    leaf_size: u32 = 100,
    search_width: u32 = 32,
    epsilon: f32 = 0.1,
    kmeans_max_iter: u32 = 16,
    kmeans_min_balance_pct: u32 = 33,
    kmeans_backend: KmeansBackend = .auto,
    kmeans_update_strategy: KmeansUpdateStrategy = .auto,
    use_quantization: bool = true,
    rerank_policy: RerankPolicy = .always,
    quantizer_seed: u64 = 42,
    use_random_ortho_trans: bool = false,
    /// RaBitQ bits per dimension. Above 1, every quantized set also carries
    /// extended RaBitQ codes (`antfly_vector.rabitq_ex`) and leaf scoring
    /// refines 1-bit estimates with them (`quantization_refine`). Extended
    /// codes assume `use_random_ortho_trans`.
    /// Zero requests automatic selection at open. Never persist zero.
    quantization_bits: u8 = 0,
    quantization_refine: QuantizationRefine = .near_cutoff,
    /// `near_cutoff` rescores a candidate when its 1-bit estimate minus this
    /// many 1-bit error bounds could still enter the heap. The 1-bit bound
    /// is roughly 1.3 standard deviations, so small values miss neighbors.
    quantization_refine_margin: f32 = 2,
    bulk_build_algo: BulkBuildAlgo = .hilbert_seeded,
    /// Optional reservoir size for Lloyd and e-means bulk leaf training. Zero uses all rows.
    bulk_build_training_sample_size: usize = 0,
    prefer_key_local_leaf_splits: bool = false,
    key_local_leaf_split_penalty: f32 = 1.10,
    max_cached_nodes: usize = 100_000,
    max_cached_vectors: usize = 100_000,
    max_cached_metadata: usize = 100_000,
    pinned_tree_depth: u8 = 3,
    max_pinned_tree_nodes: usize = 4096,
    map_size: usize = 256 * 1024 * 1024,
    no_sync: bool = false,
    no_meta_sync: bool = false,
    defer_page_mutation: bool = false,
    lazy_posting_maintenance: bool = false,
    /// Default-off stable-origin experiment. Bounds remain conservative while
    /// centroid statistics lag; this cap forces refresh under sustained churn.
    stable_posting_origin_max_mutations: u32 = 0,
    auto_posting_maintenance_max_postings: usize = 0,
    centroid_directory_mode: CentroidDirectoryMode = .auto,
    flat_exact_min_postings: usize = 1024,
    flat_centroid_block_size: usize = 8192,
    flat_centroid_probe_count: usize = 0,
};

/// How leaf scoring uses extended codes when `quantization_bits > 1`.
pub const QuantizationRefine = enum {
    /// Score with 1-bit codes, then rescore with extended codes only the
    /// candidates whose 1-bit lower bound could still enter the candidate
    /// heap. Fixes admission at a fraction of the cost of scoring all.
    near_cutoff,
    /// Score every member with extended codes.
    all,
};

pub const StorageBackend = enum {
    lsm,
    /// WS4-for-vectors: one native commit per HBC publication, via
    /// `storage/native_catalog_backend.zig`, instead of an LSM instance (its
    /// own WAL) on Lite's virtual filesystem. See
    /// `docs/design/lite-performance/lite-single-commit-write-path.md`.
    /// Lite-only: the hosted server never selects this. Orthogonal to the
    /// experimental native posting-WAL raw-storage AUTHORITY mode
    /// (`hbc_backend.OpenedBackend.native`): a `.native_catalog`-backed
    /// index is never promoted to that mode.
    native_catalog,
};

pub const BulkBuildAlgo = enum {
    recursive,
    hilbert_seeded,
    doc_key_seeded,
    kmeans,
    /// Experimental CPU L2 leaf clustering; parent levels still use Lloyd.
    emeans,
};

pub const Node = struct {
    id: u64,
    is_leaf: bool,
    level: u16,
    parent: u64,
    centroid: []f32,
    /// Euclidean radius around `centroid` covering every vector in this
    /// subtree. NaN is the backward-compatible "unknown" value.
    covering_radius: f32 = std.math.nan(f32),
    children: []u64,
    members: []u64,
    posting_state: PostingState = .{},
    backing: []align(@alignOf(u64)) u8 = &.{},

    pub fn deinit(self: *Node, alloc: Allocator) void {
        if (self.backing.len > 0) {
            alloc.free(self.backing);
        } else {
            if (self.centroid.len > 0) alloc.free(self.centroid);
            if (self.children.len > 0) alloc.free(self.children);
            if (self.members.len > 0) alloc.free(self.members);
        }
        self.* = undefined;
    }

    /// Convert from backed mode (slices are sub-views of a single backing
    /// buffer) to individually-owned mode so fields can be independently
    /// freed or replaced.  No-op if already unbacked.
    pub fn ensureUnbacked(self: *Node, alloc: Allocator) !void {
        if (self.backing.len == 0) return;
        const centroid = try alloc.dupe(f32, self.centroid);
        errdefer alloc.free(centroid);
        const children = try alloc.dupe(u64, self.children);
        errdefer alloc.free(children);
        const members = try alloc.dupe(u64, self.members);
        alloc.free(self.backing);
        self.backing = &.{};
        self.centroid = centroid;
        self.children = children;
        self.members = members;
    }

    pub fn clone(self: Node, alloc: Allocator) !Node {
        const centroid = try alloc.dupe(f32, self.centroid);
        errdefer alloc.free(centroid);
        const children = try alloc.dupe(u64, self.children);
        errdefer alloc.free(children);
        const members = try alloc.dupe(u64, self.members);
        return .{
            .id = self.id,
            .is_leaf = self.is_leaf,
            .level = self.level,
            .parent = self.parent,
            .centroid = centroid,
            .covering_radius = self.covering_radius,
            .children = children,
            .members = members,
            .posting_state = self.posting_state,
            .backing = &.{},
        };
    }
};

pub const PostingState = struct {
    mutation_version: u64 = 0,
    centroid_version: u64 = 0,
    payload_version: u64 = 0,
    dirty: bool = false,
    centroid_dirty: bool = false,
    payload_dirty: bool = false,

    pub fn noteMembersChanged(self: *PostingState, member_count: usize) void {
        _ = member_count;
        self.mutation_version +|= 1;
        self.dirty = true;
        self.centroid_dirty = true;
        self.payload_dirty = true;
    }

    pub fn noteCentroidRefreshed(self: *PostingState) void {
        self.centroid_version = self.mutation_version;
        self.centroid_dirty = false;
        self.refreshDirtyFlag();
    }

    pub fn notePayloadRefreshed(self: *PostingState) void {
        self.payload_version = self.mutation_version;
        self.payload_dirty = false;
        self.refreshDirtyFlag();
    }

    fn refreshDirtyFlag(self: *PostingState) void {
        self.dirty = self.centroid_dirty or self.payload_dirty;
    }
};

pub const PriorityItem = struct {
    id: u64,
    distance: f32,
    error_bound: f32 = 0,
    /// Admissible subtree lower bound, distinct from centroid quantization
    /// error. Unknown bounds remain NaN and force the width fallback.
    lower_bound: f32 = std.math.nan(f32),
    bound_resolved: bool = true,
    is_leaf: bool = false,

    pub fn definitelyCloser(self: PriorityItem, other: PriorityItem) bool {
        return self.distance + self.error_bound < other.distance - other.error_bound;
    }

    pub fn maybeCloser(self: PriorityItem, other: PriorityItem) bool {
        return self.distance - self.error_bound <= other.distance + other.error_bound;
    }
};

pub const NodeSplitClass = enum {
    left_only,
    right_only,
    mixed,
    unknown,
};

pub const NodeSplitRange = struct {
    min_key: []u8,
    max_key: []u8,

    pub fn deinit(self: *NodeSplitRange, alloc: Allocator) void {
        alloc.free(self.min_key);
        alloc.free(self.max_key);
        self.* = undefined;
    }

    pub fn clone(self: *const NodeSplitRange, alloc: Allocator) !NodeSplitRange {
        return init(alloc, self.min_key, self.max_key);
    }

    pub fn init(alloc: Allocator, min: []const u8, max: []const u8) !NodeSplitRange {
        const min_key = try alloc.dupe(u8, min);
        errdefer alloc.free(min_key);
        return .{
            .min_key = min_key,
            .max_key = try alloc.dupe(u8, max),
        };
    }

    pub fn classify(self: *const NodeSplitRange, split_key: []const u8) NodeSplitClass {
        if (std.mem.order(u8, self.max_key, split_key) == .lt) return .left_only;
        if (std.mem.order(u8, self.min_key, split_key) != .lt) return .right_only;
        return .mixed;
    }
};

pub const SplitPlanningStats = struct {
    left_only: usize = 0,
    right_only: usize = 0,
    mixed: usize = 0,
    unknown: usize = 0,
    leaves: usize = 0,
    internal: usize = 0,
};

pub const SplitReusePlan = struct {
    right_only_roots: []u64,
    mixed_leaves: []u64,

    pub fn deinit(self: *SplitReusePlan, alloc: Allocator) void {
        alloc.free(self.right_only_roots);
        alloc.free(self.mixed_leaves);
        self.* = undefined;
    }
};

pub const SplitRebuildWork = struct {
    right_only_roots: usize = 0,
    mixed_leaves: usize = 0,
    right_only_members: usize = 0,
    mixed_right_members: usize = 0,

    pub fn totalRightMembers(self: SplitRebuildWork) usize {
        return self.right_only_members + self.mixed_right_members;
    }
};

test "node clone frees partial ownership after allocation failure" {
    const Check = struct {
        fn run(a: Allocator) !void {
            var centroid = [_]f32{ 1, 2 };
            var children = [_]u64{ 3, 4 };
            var members = [_]u64{ 5, 6 };
            const node: Node = .{ .id = 1, .is_leaf = false, .level = 1, .parent = 0, .centroid = &centroid, .children = &children, .members = &members };
            var copy = try node.clone(a);
            defer copy.deinit(a);
            try std.testing.expectEqualSlices(f32, &centroid, copy.centroid);
            try std.testing.expectEqualSlices(u64, &children, copy.children);
            try std.testing.expectEqualSlices(u64, &members, copy.members);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "HBC automatic width respects stored codecs and one-dimensional vectors" {
    const defaults = HBCConfig{ .dims = 768 };
    var fresh = defaults;
    try fresh.applyStoredBits(fresh.newIndexBits());
    try std.testing.expectEqual(@as(u8, 4), fresh.quantization_bits);
    try std.testing.expect(fresh.use_random_ortho_trans);
    var old = defaults;
    try old.applyStoredBits(1);
    try std.testing.expect(!old.use_random_ortho_trans);
    try std.testing.expectEqual(@as(u8, 1), old.quantization_bits);
    try std.testing.expectEqual(@as(u8, 1), (HBCConfig{ .dims = 1 }).newIndexBits());
    try std.testing.expectEqual(@as(u8, 1), (HBCConfig{ .dims = 768, .use_quantization = false }).newIndexBits());
    try std.testing.expectEqual(@as(u8, 1), (HBCConfig{ .dims = 768, .quantization_bits = 1 }).newIndexBits());
    try std.testing.expectError(error.Corrupted, old.applyStoredBits(0));
    try std.testing.expectError(error.QuantizationBitsRequireRotation, old.applyStoredBits(4));
}
