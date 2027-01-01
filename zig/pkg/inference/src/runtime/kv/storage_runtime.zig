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
const platform = @import("antfly_platform");
const Cleanup = @import("../../execution/cleanup_context.zig").Context;
const block = @import("block.zig");
const writable = @import("writable_blocks.zig");
const block_table = @import("block_table.zig");
const manager_mod = @import("manager.zig");
const pool_mod = @import("pool.zig");
const storage_mod = @import("storage.zig");
pub const device_clone = @import("device_clone.zig");
pub const block_copy = @import("block_copy.zig");
pub const device_capacity = @import("device_capacity.zig");

pub const SequenceId = manager_mod.SequenceId;

pub fn swaRingPageCount(
    page_size_tokens: u16,
    sliding_window: usize,
    max_inflight_tokens: usize,
    allow_swa_ring: bool,
) !usize {
    if (!allow_swa_ring or sliding_window == 0 or max_inflight_tokens == 0 or page_size_tokens == 0) return 0;
    const live_span = (std.math.add(usize, sliding_window, max_inflight_tokens) catch return error.KvCapacityTooSmall) - 1;
    // The oldest and newest live tokens can occupy partial pages. Include the
    // worst-case alignment slack so those pages never alias in the ring.
    const padded_span = std.math.add(usize, live_span, @as(usize, page_size_tokens) - 1) catch return error.KvCapacityTooSmall;
    return std.math.divCeil(usize, padded_span, page_size_tokens) catch return error.KvCapacityTooSmall;
}

pub fn physicalPageForLogical(logical_page: usize, ring_page_count: usize) usize {
    return if (ring_page_count > 0) logical_page % ring_page_count else logical_page;
}

/// A page-table result can borrow a reusable cyclic cache or own a one-shot
/// table for arbitrary physical block ids. Callers must always call `deinit`.
pub const PageTokenOffsets = union(enum) {
    borrowed: []const u32,
    owned: []u32,

    pub fn values(self: PageTokenOffsets) []const u32 {
        return switch (self) {
            .borrowed => |offsets| offsets,
            .owned => |offsets| offsets,
        };
    }

    pub fn deinit(self: PageTokenOffsets, allocator: std.mem.Allocator) void {
        switch (self) {
            .borrowed => {},
            .owned => |offsets| allocator.free(offsets),
        }
    }
};

/// Reuses the monotonically-growing logical-to-ring offset prefix for SWA.
/// The owning backend is single-threaded; returned borrowed slices remain
/// valid until its next cache request.
pub const PageTokenOffsetCache = struct {
    offsets: std.ArrayListUnmanaged(u32) = .empty,
    page_size_tokens: usize = 0,
    ring_page_count: usize = 0,
    mapped_limit: usize = 0,

    /// Cold caller reserves exact bounded request geometry before gates/SDK.
    pub fn reserveMapped(self: *PageTokenOffsetCache, allocator: std.mem.Allocator, blocks: usize) !void {
        if (blocks == 0) return error.KvCapacityTooSmall;
        try self.offsets.ensureTotalCapacity(allocator, blocks);
        self.mapped_limit = blocks;
    }
    fn ensureMapped(self: *PageTokenOffsetCache, allocator: std.mem.Allocator, blocks: usize) !void {
        if (blocks == 0 or (self.mapped_limit != 0 and blocks > self.mapped_limit)) return error.KvCapacityTooSmall;
        try self.offsets.ensureTotalCapacity(allocator, blocks);
    }
    pub fn getMapped(self: *PageTokenOffsetCache, allocator: std.mem.Allocator, ids: []const block.KvBlockId, blocks: usize, page: usize) !PageTokenOffsets {
        if (page == 0 or ids.len < blocks) return error.KvCapacityTooSmall;
        // Validate the complete source before changing cached geometry/data.
        for (ids[0..blocks]) |id| {
            const value = std.math.mul(usize, @as(usize, id), page) catch return error.KvCapacityTooSmall;
            if (value > std.math.maxInt(u32)) return error.KvCapacityTooSmall;
        }
        try self.ensureMapped(allocator, blocks);
        self.offsets.items.len = blocks;
        self.page_size_tokens = 0;
        self.ring_page_count = 0; // Mapped bytes cannot satisfy an old ring key.
        for (self.offsets.items, ids[0..blocks]) |*offset, id| offset.* = @intCast(@as(usize, id) * page);
        return .{ .borrowed = self.offsets.items };
    }
    pub fn getIdentity(self: *PageTokenOffsetCache, allocator: std.mem.Allocator, blocks: usize, page: usize) !PageTokenOffsets {
        if (blocks == 0 or page == 0) return error.KvCapacityTooSmall;
        const last = std.math.mul(usize, blocks - 1, page) catch return error.KvCapacityTooSmall;
        if (last > std.math.maxInt(u32)) return error.KvCapacityTooSmall;
        try self.ensureMapped(allocator, blocks);
        const same = self.ring_page_count == 0 and self.page_size_tokens == page;
        const first = if (same) self.offsets.items.len else 0;
        self.offsets.items.len = @max(if (same) self.offsets.items.len else 0, blocks);
        for (self.offsets.items[first..], first..) |*offset, index| offset.* = @intCast(index * page);
        self.ring_page_count = 0;
        self.page_size_tokens = page;
        return .{ .borrowed = self.offsets.items[0..blocks] };
    }

    pub fn deinit(self: *PageTokenOffsetCache, allocator: std.mem.Allocator) void {
        self.offsets.deinit(allocator);
        self.* = .{};
    }

    pub fn get(
        self: *PageTokenOffsetCache,
        allocator: std.mem.Allocator,
        page_size_tokens: usize,
        ring_page_count: usize,
        needed_blocks: usize,
        cache_enabled: bool,
    ) !PageTokenOffsets {
        if (page_size_tokens == 0 or ring_page_count == 0 or needed_blocks == 0) return error.KvCapacityTooSmall;
        const largest_offset = std.math.mul(usize, ring_page_count - 1, page_size_tokens) catch return error.KvCapacityTooSmall;
        if (largest_offset > std.math.maxInt(u32)) return error.KvCapacityTooSmall;

        if (!cache_enabled) {
            const owned = try allocator.alloc(u32, needed_blocks);
            fillCyclicPageTokenOffsets(owned, page_size_tokens, ring_page_count, 0);
            return .{ .owned = owned };
        }

        const same_geometry = self.page_size_tokens == page_size_tokens and self.ring_page_count == ring_page_count;
        if (!same_geometry) {
            var replacement: std.ArrayListUnmanaged(u32) = .empty;
            errdefer replacement.deinit(allocator);
            try replacement.resize(allocator, needed_blocks);
            fillCyclicPageTokenOffsets(replacement.items, page_size_tokens, ring_page_count, 0);
            var old = self.offsets;
            self.offsets = replacement;
            self.page_size_tokens = page_size_tokens;
            self.ring_page_count = ring_page_count;
            old.deinit(allocator);
        } else if (needed_blocks > self.offsets.items.len) {
            const first_to_fill = self.offsets.items.len;
            try self.offsets.resize(allocator, needed_blocks);
            fillCyclicPageTokenOffsets(self.offsets.items, page_size_tokens, ring_page_count, first_to_fill);
        }
        return .{ .borrowed = self.offsets.items[0..needed_blocks] };
    }
};

/// Compatibility name; one backing cache now also owns mapped/identity tables.
pub const CyclicPageTableCache = PageTokenOffsetCache;

fn fillCyclicPageTokenOffsets(offsets: []u32, page_size_tokens: usize, ring_page_count: usize, start: usize) void {
    for (offsets[start..], start..) |*offset, logical_page| {
        offset.* = @intCast(physicalPageForLogical(logical_page, ring_page_count) * page_size_tokens);
    }
}

/// Grow global/full-history KV buffers by 1.5x after the exact first
/// allocation. Later growth is page-aligned so all callers reserve the same
/// physical capacity.
pub fn geometricKvTokenCapacity(current: usize, required: usize, page_size_tokens: usize) !usize {
    if (required == 0 or required <= current) return @max(current, required);
    if (current == 0) return required;
    const half = current / 2 + current % 2;
    const grown = std.math.add(usize, current, half) catch return error.KvCapacityTooSmall;
    var target = @max(required, grown);
    if (page_size_tokens > 1) {
        const pages = std.math.divCeil(usize, target, page_size_tokens) catch return error.KvCapacityTooSmall;
        target = std.math.mul(usize, pages, page_size_tokens) catch return error.KvCapacityTooSmall;
    }
    return target;
}

/// Token count a sequence is known to reach: its prompt and the generation
/// that follows, the latter bounded so a large output limit on a short prompt
/// does not hold planes it may never fill. Past the bound the planes grow as
/// they always have.
pub fn knownSequenceTokens(prompt_tokens: usize, output_tokens: usize) usize {
    return prompt_tokens +| @min(output_tokens, @max(prompt_tokens / 8, 1024));
}

/// Page-aligned capacity of a full-history plane sized once for a sequence
/// whose final token count is known. Two pages of slack hold the page a
/// decode step maps ahead.
pub fn knownSequenceBackingTokens(known_tokens: usize, page_size_tokens: usize) ?usize {
    if (known_tokens == 0 or page_size_tokens == 0) return null;
    const pages = std.math.divCeil(usize, known_tokens, page_size_tokens) catch return null;
    const padded = std.math.add(usize, pages, 2) catch return null;
    return std.math.mul(usize, padded, page_size_tokens) catch null;
}

/// Capacity a full-history plane ends at when it was sized once for the
/// known count and the sequence then runs to `total_tokens`: the reservation
/// itself, or the growth steps past it.
pub fn sizedOnceKvTokenCapacity(prompt_tokens: usize, output_tokens: usize, page_size_tokens: usize) !usize {
    const total = std.math.add(usize, prompt_tokens, output_tokens) catch return error.KvCapacityTooSmall;
    var capacity = knownSequenceBackingTokens(knownSequenceTokens(prompt_tokens, output_tokens), page_size_tokens) orelse return error.KvCapacityTooSmall;
    while (capacity < total) capacity = try geometricKvTokenCapacity(capacity, capacity + 1, page_size_tokens);
    return capacity;
}

test "a plane sized once ends at its reservation or at the growth steps past it" {
    try std.testing.expectEqual(@as(usize, 262_144 + 32), try sizedOnceKvTokenCapacity(262_080, 64, 16));
    try std.testing.expectEqual(@as(usize, 2_112 + 32), try sizedOnceKvTokenCapacity(2_000, 100, 16));
    // 20 + 1,024 known tokens reserve 1,088; 32,768 more grow it by halves.
    const grown = try sizedOnceKvTokenCapacity(20, 32_768, 16);
    try std.testing.expect(grown >= 32_788 and grown < 32_788 * 3 / 2 + 32);
    try std.testing.expectEqual(@as(?usize, null), knownSequenceBackingTokens(0, 16));
}

pub const SequenceState = struct {
    id: SequenceId,
    active: bool = true,
    block_table: block_table.SequenceBlockTable = .{},
    reserved_tail_blocks: std.ArrayListUnmanaged(block.KvBlockId) = .empty,
    /// Allocate reserved device slots lazily on the first write. Logical
    /// length still advances only through appendTokens.
    initial_device_capacity_tokens: usize = 0,
    device_capacity_limit_tokens: usize = 0,
    compacted: bool = false,

    pub fn deinit(self: *SequenceState, allocator: std.mem.Allocator) void {
        self.block_table.deinit(allocator);
        self.reserved_tail_blocks.deinit(allocator);
    }
};

/// Opaque device reference threaded through to backend-specific device-write
/// hooks. Backends interpret `handle` (e.g. Metal: MTLBuffer handle). `byte_len`
/// is a defensive cap — the impl verifies it matches the suffix bytes implied
/// by the KvSuffixWrite context.
pub const DeviceKvRef = struct {
    handle: *anyopaque,
    byte_offset: usize,
    byte_len: usize,
};

/// Rows a backend keeps for one sliding layer whose device storage holds only
/// the rows its window can still read: the window with one page of slack
/// below it, the largest suffix one write appends, and `headroom` further
/// rows so a short decode never moves the store. `end_limit_tokens` is the
/// request's known last token, zero when unknown. Admission and the CUDA
/// device storage share this number.
pub fn deviceWindowStoreTokens(window: usize, max_suffix_tokens: usize, end_limit_tokens: usize) !usize {
    const keep = std.mem.alignForward(usize, try std.math.add(usize, window, 16), 16);
    const suffix = std.mem.alignForward(usize, @max(max_suffix_tokens, 1), 16);
    const want = try std.math.add(usize, try std.math.add(usize, keep, suffix), device_window_decode_headroom_tokens);
    if (end_limit_tokens == 0) return want;
    return @min(want, std.mem.alignForward(usize, end_limit_tokens, 16));
}
pub const device_window_decode_headroom_tokens: usize = 1024;

/// Whether a sliding layer of a request that ends at `end_limit_tokens` keeps
/// its full history on the device all the same. Below sixteen windows of rows
/// a window store saves little, and a request that short replays its decode
/// steps over rows that never move, however many tokens it generates. The
/// rule depends on the window and the request alone, so request setup,
/// admission and the device storage reach the same answer.
pub fn deviceWindowKeepsHistory(window: usize, end_limit_tokens: usize) !bool {
    if (end_limit_tokens == 0) return false;
    const keep = std.mem.alignForward(usize, try std.math.add(usize, window, 16), 16);
    return std.mem.alignForward(usize, end_limit_tokens, 16) <= try std.math.mul(usize, keep, device_window_history_windows);
}
pub const device_window_history_windows: usize = 16;

test "a device window store holds the window, one write and decode headroom, bounded by the request" {
    try std.testing.expectEqual(@as(usize, 1040 + 2048 + 1024), try deviceWindowStoreTokens(1024, 2048, 0));
    try std.testing.expectEqual(@as(usize, 528 + 16 + 1024), try deviceWindowStoreTokens(512, 1, 0));
    try std.testing.expectEqual(@as(usize, 96), try deviceWindowStoreTokens(512, 31, 95));
    try std.testing.expectEqual(@as(usize, 1040 + 2048 + 1024), try deviceWindowStoreTokens(1024, 2048, 262144));
    try std.testing.expectError(error.Overflow, deviceWindowStoreTokens(std.math.maxInt(usize) - 8, 1, 0));
    // A request of at most sixteen windows of rows keeps its history; a
    // longer one, or one whose end is unknown, keeps the window.
    try std.testing.expect(try deviceWindowKeepsHistory(1024, 16 * 1040));
    try std.testing.expect(!try deviceWindowKeepsHistory(1024, 16 * 1040 + 1));
    try std.testing.expect(try deviceWindowKeepsHistory(512, 8000));
    try std.testing.expect(!try deviceWindowKeepsHistory(512, 8449));
    try std.testing.expect(!try deviceWindowKeepsHistory(512, 0));
}

pub const KvSuffixWrite = struct {
    sequence_id: SequenceId,
    layer_index: usize,
    total_token_count: usize,
    /// Admitted, page-aligned capacity, separate from valid attention length.
    /// Zero preserves incremental device allocation.
    device_capacity_tokens: usize = 0,
    /// Maximum admitted capacity for this request; zero keeps legacy growth.
    device_capacity_limit_tokens: usize = 0,
    suffix_token_count: usize,
    /// Absolute position of the first suffix token in the sequence — passed
    /// through to the kernel so it can tag the span with position_offset.
    position_offset: usize,
    num_kv_heads: u32,
    head_dim: u32,
    sliding_window: usize = 0,
    max_inflight_tokens: usize = 0,
    allow_swa_ring: bool = false,
    /// Keep global-layer storage private to this sequence so a later lossy
    /// compaction can release the original backing allocation safely.
    sequence_owned_global: bool = false,
    logical_blocks: ?[]const block.KvBlockId = null,
    page_size_tokens: u16 = 0,
    /// Set by `prepareDeviceSuffixWrite`: the write starts at the sequence's
    /// first token and no other KV row in the pool is live, so a backend may
    /// replace a growing plane without copying it (see `poolRowsDeadBeyond`).
    no_live_rows: bool = false,
};

pub const KvLayerGather = struct {
    sequence_id: SequenceId,
    layer_index: usize,
    token_count: usize,
    num_kv_heads: u32,
    head_dim: u32,
};

pub const DeviceKvLayerGather = struct {
    sequence_id: SequenceId,
    layer_index: usize,
    token_count: usize,
    num_kv_heads: u32,
    head_dim: u32,
    /// A fused backend operation may need the paged slot descriptor before it
    /// encodes the suffix that makes the full logical span readable. This is
    /// valid only while the backend owns an ordered active frame. Ordinary
    /// gathers leave this at zero and therefore require full written coverage.
    pending_suffix_token_count: usize = 0,
};

pub const DeviceKvLayerWriteCommit = struct {
    sequence_id: SequenceId,
    layer_index: usize,
    total_token_count: usize,
    position_offset: usize,
};

pub const DeviceKvLayerReserve = struct {
    sequence_id: SequenceId,
    layer_index: usize,
    token_capacity: usize,
    position_offset: usize,
    num_kv_heads: u32,
    head_dim: u32,
    sliding_window: usize = 0,
    max_inflight_tokens: usize = 0,
    allow_swa_ring: bool = false,
    sequence_owned_global: bool = false,
    logical_blocks: ?[]const block.KvBlockId = null,
    page_size_tokens: u16 = 0,
    /// As `KvSuffixWrite.no_live_rows`, for a sequence with no tokens yet.
    no_live_rows: bool = false,
};

pub const DeviceKvLayer = struct {
    runtime: ?*anyopaque = null,
    k: DeviceKvRef,
    v: DeviceKvRef,
    token_count: usize,
    row_width: usize,
    position_offset: usize,
    value_element_bytes: usize,
};

pub const DevicePagedKvLayer = struct {
    runtime: ?*anyopaque = null,
    slot: usize,
    format: u32,
    token_count: usize,
    key_row_bytes: usize,
    base_key_row_bytes: usize,
    v_row_stride: usize,
    page_size_tokens: u16 = 0,
    /// Non-zero when logical pages wrap through a fixed physical SWA ring.
    ring_page_count: usize = 0,
    position_offset: usize,
    /// Present only for a compacted global-attention donor. The slice is
    /// owned by the backend hook and remains valid until the next mutation of
    /// this sequence/layer binding or sequence release.
    key_positions: ?[]const u32 = null,
};

pub const SelectedGlobalKvRepack = struct {
    sequence_id: SequenceId,
    layer_index: usize,
    /// Slot observed before selection. Prevents committing against a binding
    /// replaced by another compaction or retry.
    expected_source_slot: usize,
    expected_written_tokens: usize,
    /// Physical source row for each selected position, in the same order.
    source_token_offsets: []const u32,
    key_positions: []const u32,
    num_kv_heads: u32,
    head_dim: u32,
};

pub const SelectedAttentionScore = struct {
    sequence_id: SequenceId,
    layer_index: usize,
    queries: []const f32,
    query_positions: []const u32,
    key_positions: []const u32,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    score_scale: f32,
    softcap: f32 = 0,
    scores_out: []f32,
    check_ctx: ?*anyopaque,
    check_fn: *const fn (?*anyopaque) callconv(.c) c_int,
};

/// Backend-provided hook that services device-resident KV reads and writes
/// without going through the host KvPool. Installed by Metal provisioning;
/// absent on native paths.
///
/// - `writeLayerKvSuffix`: encode device-resident k/v into backend storage.
/// - `gatherLayerKv`: materialize host f32 rows from backend storage. Null
///   when the backend has no device-side read path, forcing callers to use
///   the default storage-backed gather. Returning `error.DeviceReadFallback`
///   tells callers to retry via the host path for this specific read.
pub const attention_match_snapshot = @import("attention_match_snapshot.zig");

pub const DeviceWriteHook = struct {
    ctx: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        /// Concrete physical mutation owner, called synchronously before any
        /// logical publication. A sequence limits the mutation to dropping its
        /// own references. Null covers whole-storage mutation. No current
        /// Epoch is stored in this hook.
        prepareMutationWithCleanup: ?*const fn (*anyopaque, *const anyopaque, ?SequenceId, Cleanup) anyerror!void = null,
        planCapacity: ?*const fn (*anyopaque, *const anyopaque, usize, u16, []const device_capacity.LayerGeometry, *device_capacity.Plan) anyerror!void = null,
        growCapacity: ?*const fn (*anyopaque, *const anyopaque, *const device_capacity.Plan, *device_capacity.Claim, *const @import("../../execution/retirement_sink.zig").Epoch) anyerror!void = null,
        deinitWithBoundary: ?*const fn (*anyopaque, std.mem.Allocator, ?*const @import("../../execution/retirement_sink.zig").Epoch) void = null,
        /// Authoritative, fenced exact-prefix readback. Unlike gatherLayerKv,
        /// this path never retries through host pool storage.
        readExactAttentionMatchKv: ?*const fn (*anyopaque, attention_match_snapshot.Range, []f32, []f32) anyerror!void = null,
        /// Clone into an empty, separately owned hook. Both bindings must remain
        /// locked by the caller. Success fences copies; failure leaves both
        /// bindings unchanged. No aliasing or implicit host fallback is allowed.
        /// Synchronous exact COW into already-owned full-history page capacity.
        /// Failure after submit must drain or fail closed before returning.
        copySharedBlockPrefixes: ?*const fn (*anyopaque, *const anyopaque, block_copy.Request) anyerror!void = null,
        cloneExactPrefix: ?*const fn (ctx: *anyopaque, source: DeviceWriteHook, request: device_clone.Request) anyerror!device_clone.Result = null,
        writeLayerKvSuffix: *const fn (
            ctx: *anyopaque,
            write: KvSuffixWrite,
            k: DeviceKvRef,
            v: DeviceKvRef,
        ) anyerror!void,
        /// Optional device-side gather. When null, `KvStorageRuntime.gatherLayerKv`
        /// falls back to the default readToken loop over the host KvPool.
        gatherLayerKv: ?*const fn (
            ctx: *anyopaque,
            gather: KvLayerGather,
            k_out: []f32,
            v_out: []f32,
        ) anyerror!void = null,
        gatherLayerKeys: ?*const fn (
            ctx: *anyopaque,
            gather: KvLayerGather,
            k_out: []f32,
        ) anyerror!void = null,
        /// Optional device-side raw f32 gather. This exposes backend-owned
        /// device buffers for decode kernels that can consume KV without
        /// materializing host rows. Backends return `DeviceReadFallback` when
        /// the layer is not represented as raw f32 device rows.
        gatherLayerKvDevice: ?*const fn (
            ctx: *anyopaque,
            gather: DeviceKvLayerGather,
        ) anyerror!DeviceKvLayer = null,
        /// Optional device-side paged/encoded gather. This exposes the
        /// backend-owned encoded KV slot and format metadata for attention
        /// kernels that can consume compressed or dtype-specific KV directly.
        pagedLayerKvDevice: ?*const fn (
            ctx: *anyopaque,
            gather: DeviceKvLayerGather,
        ) anyerror!DevicePagedKvLayer = null,
        /// Optional device-side capacity reservation. This lets runtimes grow
        /// persistent device KV buffers at sequence-mutation boundaries instead
        /// of reallocating from the attention hot path.
        reserveLayerKvDevice: ?*const fn (
            ctx: *anyopaque,
            reserve: DeviceKvLayerReserve,
        ) anyerror!void = null,
        /// Commit metadata for a suffix write encoded by a fused backend
        /// operation. The fused operation owns the device write; this callback
        /// advances readable coverage only after encoding succeeded.
        commitLayerKvDeviceWrite: ?*const fn (
            ctx: *anyopaque,
            commit: DeviceKvLayerWriteCommit,
        ) anyerror!void = null,
        /// Transactionally repack selected encoded K/V rows into a new
        /// sequence-owned slot. Implementations must leave the old binding
        /// untouched on failure.
        repackSelectedGlobalKv: ?*const fn (
            ctx: *anyopaque,
            repack: SelectedGlobalKvRepack,
        ) anyerror!DevicePagedKvLayer = null,
        scoreSelectedAttention: ?*const fn (ctx: *anyopaque, request: SelectedAttentionScore) anyerror!void = null,
        /// Optional notification that a sequence tail was truncated. Device
        /// coverage metadata must shrink with the logical block table so a
        /// subsequent correction/retry can rewrite the rolled-back positions.
        /// Called after mutation preflight. This infallible notification must
        /// not retire graph ownership or mutate the owner's block table.
        truncateSequence: ?*const fn (
            ctx: *anyopaque,
            sequence_id: SequenceId,
            retained_token_count: usize,
        ) void = null,
        /// Optional notification that a sequence has been released — the hook
        /// can reclaim any per-sequence resources (device slot reservations,
        /// cache entries, etc.). Called from `releaseSequence` before the
        /// sequence state is cleared. Null = no-op.
        releaseSequence: ?*const fn (ctx: *anyopaque, sequence_id: SequenceId) void = null,
        releaseSequenceWithCleanup: ?*const fn (ctx: *anyopaque, sequence_id: SequenceId, current: Cleanup) anyerror!void = null,
        /// True only when the backend can consume donor-scoped selected KV
        /// with an explicit absolute position per retained row. A backend must
        /// leave this false until storage, attention kernels, and transactional
        /// replacement are all wired; callers use it to fail closed.
        supportsSelectedGlobalKv: ?*const fn (ctx: *const anyopaque) bool = null,
        deinit: *const fn (ctx: *anyopaque, allocator: std.mem.Allocator) void,
    };

    pub fn writeLayerKvSuffix(
        self: DeviceWriteHook,
        write: KvSuffixWrite,
        k: DeviceKvRef,
        v: DeviceKvRef,
    ) !void {
        return self.vtable.writeLayerKvSuffix(self.ctx, write, k, v);
    }

    pub fn attentionMatchReader(self: DeviceWriteHook) !attention_match_snapshot.Reader {
        return .{ .context = self.ctx, .read_fn = self.vtable.readExactAttentionMatchKv orelse return error.DeviceReadUnsupported };
    }

    pub fn cloneExactPrefix(self: DeviceWriteHook, source: DeviceWriteHook, request: device_clone.Request) !device_clone.Result {
        if (self.ctx == source.ctx or self.vtable != source.vtable) return error.InvalidDeviceKvClone;
        const clone_fn = self.vtable.cloneExactPrefix orelse return error.DeviceKvCloneUnsupported;
        try request.check();
        return clone_fn(self.ctx, source, request);
    }

    pub fn gatherLayerKv(
        self: DeviceWriteHook,
        gather: KvLayerGather,
        k_out: []f32,
        v_out: []f32,
    ) !void {
        const gather_fn = self.vtable.gatherLayerKv orelse return error.DeviceReadUnsupported;
        return gather_fn(self.ctx, gather, k_out, v_out);
    }

    pub fn gatherLayerKvDevice(self: DeviceWriteHook, gather: DeviceKvLayerGather) !DeviceKvLayer {
        const gather_fn = self.vtable.gatherLayerKvDevice orelse return error.DeviceReadUnsupported;
        return gather_fn(self.ctx, gather);
    }

    pub fn pagedLayerKvDevice(self: DeviceWriteHook, gather: DeviceKvLayerGather) !DevicePagedKvLayer {
        const gather_fn = self.vtable.pagedLayerKvDevice orelse return error.DeviceReadUnsupported;
        return gather_fn(self.ctx, gather);
    }

    pub fn reserveLayerKvDevice(self: DeviceWriteHook, reserve: DeviceKvLayerReserve) !void {
        const reserve_fn = self.vtable.reserveLayerKvDevice orelse return error.DeviceWriteUnsupported;
        return reserve_fn(self.ctx, reserve);
    }

    pub fn commitLayerKvDeviceWrite(self: DeviceWriteHook, commit: DeviceKvLayerWriteCommit) !void {
        const commit_fn = self.vtable.commitLayerKvDeviceWrite orelse return error.DeviceWriteUnsupported;
        return commit_fn(self.ctx, commit);
    }

    pub fn repackSelectedGlobalKv(self: DeviceWriteHook, repack: SelectedGlobalKvRepack) !DevicePagedKvLayer {
        const repack_fn = self.vtable.repackSelectedGlobalKv orelse return error.DeviceWriteUnsupported;
        return repack_fn(self.ctx, repack);
    }

    pub fn scoreSelectedAttention(self: DeviceWriteHook, request: SelectedAttentionScore) !void {
        const score_fn = self.vtable.scoreSelectedAttention orelse return error.DeviceReadUnsupported;
        return score_fn(self.ctx, request);
    }

    pub fn prepareMutationWithCleanup(self: DeviceWriteHook, sequence: ?SequenceId, current: Cleanup) !void {
        if (self.vtable.prepareMutationWithCleanup) |prepare| try prepare(self.ctx, self.vtable, sequence, current);
    }

    fn truncateSequence(self: DeviceWriteHook, sequence_id: SequenceId, retained_token_count: usize) void {
        const truncate_fn = self.vtable.truncateSequence orelse return;
        truncate_fn(self.ctx, sequence_id, retained_token_count);
    }

    pub fn releaseSequence(self: DeviceWriteHook, sequence_id: SequenceId) void {
        const release_fn = self.vtable.releaseSequence orelse return;
        release_fn(self.ctx, sequence_id);
    }

    pub fn supportsSelectedGlobalKv(self: DeviceWriteHook) bool {
        const supports_fn = self.vtable.supportsSelectedGlobalKv orelse return false;
        return supports_fn(self.ctx);
    }

    pub fn deinit(self: DeviceWriteHook, allocator: std.mem.Allocator) void {
        self.vtable.deinit(self.ctx, allocator);
    }
};

pub const KvStorageRuntime = struct {
    allocator: std.mem.Allocator,
    storage: storage_mod.KvStorage,
    sequences: std.ArrayListUnmanaged(SequenceState) = .empty,
    free_sequence_indices: std.ArrayListUnmanaged(usize) = .empty,
    logical_blocks_with_reservations: std.ArrayListUnmanaged(block.KvBlockId) = .empty,
    /// Optional backend-provided fast path for device-resident suffix writes.
    /// When set, `writeLayerKvSuffixDevice` goes through the hook; otherwise
    /// callers must materialize host slices and use `writeLayerKvSuffix`.
    device_write_hook: ?DeviceWriteHook = null,

    pub fn init(allocator: std.mem.Allocator, config: pool_mod.KvPoolConfig) !KvStorageRuntime {
        var storage = try storage_mod.initHost(allocator, config);
        storage.setPoolId(0);
        return .{
            .allocator = allocator,
            .storage = storage,
        };
    }

    /// Construct a runtime over a caller-provided storage. The runtime takes
    /// ownership of the storage — deinit will tear it down.
    pub fn initWithStorage(allocator: std.mem.Allocator, storage: storage_mod.KvStorage) KvStorageRuntime {
        var owned = storage;
        owned.setPoolId(0);
        return .{
            .allocator = allocator,
            .storage = owned,
        };
    }

    pub fn deinit(self: *KvStorageRuntime) void {
        self.deinitWithBoundary(null);
    }
    pub fn deinitWithBoundary(self: *KvStorageRuntime, cleanup: ?*const @import("../../execution/retirement_sink.zig").Epoch) void {
        if (cleanup != null) if (self.device_write_hook) |hook| hook.prepareMutationWithCleanup(null, .{ .boundary = cleanup }) catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        for (self.sequences.items, 0..) |_, idx| {
            self.releaseSequenceByIndex(idx, null) catch {};
        }
        for (self.sequences.items) |*seq_state| seq_state.deinit(self.allocator);
        self.sequences.deinit(self.allocator);
        self.free_sequence_indices.deinit(self.allocator);
        self.logical_blocks_with_reservations.deinit(self.allocator);
        if (self.device_write_hook) |hook| {
            if (hook.vtable.deinitWithBoundary) |close| close(hook.ctx, self.allocator, cleanup) else hook.deinit(self.allocator);
        }
        self.storage.deinit(self.allocator);
    }

    /// Install a backend-specific device-write hook. The runtime takes
    /// ownership — `deinit` tears the hook down. Passing null clears the hook.
    pub fn setDeviceWriteHook(self: *KvStorageRuntime, hook: ?DeviceWriteHook) void {
        self.setDeviceWriteHookWithBoundary(hook, null);
    }
    pub fn setDeviceWriteHookWithBoundary(self: *KvStorageRuntime, hook: ?DeviceWriteHook, cleanup: ?*const @import("../../execution/retirement_sink.zig").Epoch) void {
        if (self.device_write_hook) |existing| {
            if (existing.vtable.deinitWithBoundary) |close| close(existing.ctx, self.allocator, cleanup) else existing.deinit(self.allocator);
        }
        self.device_write_hook = hook;
    }

    pub fn supportsSelectedGlobalKv(self: *const KvStorageRuntime) bool {
        const hook = self.device_write_hook orelse return false;
        return hook.supportsSelectedGlobalKv();
    }

    pub fn repackSelectedGlobalKv(
        self: *KvStorageRuntime,
        repack: SelectedGlobalKvRepack,
    ) !DevicePagedKvLayer {
        const hook = self.device_write_hook orelse return error.DeviceWriteUnsupported;
        _ = try self.sequenceMut(repack.sequence_id);
        return hook.repackSelectedGlobalKv(repack);
    }

    pub fn pagedLayerKvDevice(
        self: *KvStorageRuntime,
        sequence_id: SequenceId,
        layer_index: usize,
        token_count: usize,
        num_kv_heads: u32,
        head_dim: u32,
    ) !DevicePagedKvLayer {
        const hook = self.device_write_hook orelse return error.DeviceReadUnsupported;
        return hook.pagedLayerKvDevice(.{
            .sequence_id = sequence_id,
            .layer_index = layer_index,
            .token_count = token_count,
            .num_kv_heads = num_kv_heads,
            .head_dim = head_dim,
        });
    }

    pub fn gatherLayerKeys(
        self: *KvStorageRuntime,
        allocator: std.mem.Allocator,
        sequence_id: SequenceId,
        layer_index: usize,
        token_count: usize,
    ) ![]f32 {
        const hook = self.device_write_hook orelse return error.DeviceReadUnsupported;
        const width = self.storage.keyValuesPerToken();
        const keys = try allocator.alloc(f32, try std.math.mul(usize, token_count, width));
        errdefer allocator.free(keys);
        const gather_fn = hook.vtable.gatherLayerKeys orelse return error.DeviceReadUnsupported;
        try gather_fn(hook.ctx, .{
            .sequence_id = sequence_id,
            .layer_index = layer_index,
            .token_count = token_count,
            .num_kv_heads = self.storage.config.num_kv_heads,
            .head_dim = self.storage.config.head_dim,
        }, keys);
        return keys;
    }

    pub fn scoreSelectedAttention(self: *KvStorageRuntime, request: SelectedAttentionScore) !void {
        const hook = self.device_write_hook orelse return error.DeviceReadUnsupported;
        return hook.scoreSelectedAttention(request);
    }

    /// Device-resident suffix write. Requires a device-write hook installed.
    /// Returns `error.DeviceWriteUnsupported` when no hook is present so
    /// callers can fall back to the host-slice path.
    pub fn writeLayerKvSuffixDevice(
        self: *KvStorageRuntime,
        write: KvSuffixWrite,
        k: DeviceKvRef,
        v: DeviceKvRef,
    ) !void {
        const hook = self.device_write_hook orelse return error.DeviceWriteUnsupported;
        try hook.writeLayerKvSuffix(try self.prepareDeviceSuffixWrite(write), k, v);
    }

    /// Resolve ownership and COW before the device writer reads physical pages.
    /// The returned block list is borrowed until the next storage mutation.
    pub fn prepareDeviceSuffixWrite(self: *KvStorageRuntime, write: KvSuffixWrite) !KvSuffixWrite {
        const sequence_state = try self.sequenceMut(write.sequence_id);
        if (write.suffix_token_count > write.total_token_count) return error.InvalidKvShape;
        const page_size = self.storage.config.page_size_tokens;
        const reserved_capacity = (sequence_state.block_table.blocks.items.len + sequence_state.reserved_tail_blocks.items.len) * page_size;
        if (write.total_token_count > reserved_capacity) return error.KvCapacityTooSmall;
        try self.ensureWritableRange(sequence_state, write.total_token_count - write.suffix_token_count, write.suffix_token_count);
        var enriched = write;
        enriched.device_capacity_tokens = sequence_state.initial_device_capacity_tokens;
        enriched.device_capacity_limit_tokens = sequence_state.device_capacity_limit_tokens;
        if (enriched.device_capacity_limit_tokens != 0 and write.total_token_count > enriched.device_capacity_limit_tokens)
            return error.KvCapacityTooSmall;
        enriched.allow_swa_ring = enriched.allow_swa_ring and sequence_state.block_table.shared_prefix_blocks == 0;
        enriched.logical_blocks = try self.logicalBlocksWithReservations(write.sequence_id);
        enriched.page_size_tokens = page_size;
        enriched.no_live_rows = write.total_token_count == write.suffix_token_count and self.poolRowsDeadBeyond(sequence_state);
        return enriched;
    }

    /// True when `state` is the only attached sequence, shares no prefix and
    /// holds every block in use: no row of the pool outside its own blocks
    /// is read again. A retained prefix (prompt cache) or another sequence
    /// keeps its blocks in use, so this is false while either exists.
    fn poolRowsDeadBeyond(self: *KvStorageRuntime, state: *const SequenceState) bool {
        if (state.block_table.shared_prefix_blocks != 0) return false;
        var attached: usize = 0;
        for (self.sequences.items) |sequence| attached += @intFromBool(sequence.active);
        if (attached != 1) return false;
        const pool = self.storage.hostPool() orelse return false;
        const in_use = pool.liveBlocks() - pool.freeListBlocks();
        return in_use == state.block_table.blocks.items.len + state.reserved_tail_blocks.items.len;
    }

    pub fn reserveLayerKvDeviceCapacity(
        self: *KvStorageRuntime,
        sequence_id: SequenceId,
        layer_index: usize,
        token_capacity: usize,
        position_offset: usize,
        num_kv_heads: u32,
        head_dim: u32,
        sliding_window: usize,
        max_inflight_tokens: usize,
        allow_swa_ring: bool,
    ) !void {
        const hook = self.device_write_hook orelse return error.DeviceWriteUnsupported;
        if (token_capacity == 0) return;
        try self.reserveTokenCapacity(sequence_id, token_capacity);
        const sequence_state = try self.sequenceMut(sequence_id);
        try hook.reserveLayerKvDevice(.{
            .sequence_id = sequence_id,
            .layer_index = layer_index,
            .token_capacity = token_capacity,
            .position_offset = position_offset,
            .num_kv_heads = num_kv_heads,
            .head_dim = head_dim,
            .sliding_window = sliding_window,
            .max_inflight_tokens = max_inflight_tokens,
            .allow_swa_ring = allow_swa_ring and sequence_state.block_table.shared_prefix_blocks == 0,
            .logical_blocks = try self.logicalBlocksWithReservations(sequence_id),
            .page_size_tokens = self.storage.config.page_size_tokens,
            .no_live_rows = sequence_state.block_table.tokenCount(self.storage.config.page_size_tokens) == 0 and self.poolRowsDeadBeyond(sequence_state),
        });
    }

    pub fn reserveSelectedGlobalKvDeviceCapacity(
        self: *KvStorageRuntime,
        sequence_id: SequenceId,
        layer_index: usize,
        token_capacity: usize,
        position_offset: usize,
        num_kv_heads: u32,
        head_dim: u32,
    ) !void {
        const hook = self.device_write_hook orelse return error.DeviceWriteUnsupported;
        if (token_capacity == 0) return;
        try self.reserveTokenCapacity(sequence_id, token_capacity);
        try hook.reserveLayerKvDevice(.{
            .sequence_id = sequence_id,
            .layer_index = layer_index,
            .token_capacity = token_capacity,
            .position_offset = position_offset,
            .num_kv_heads = num_kv_heads,
            .head_dim = head_dim,
            .sequence_owned_global = true,
            .logical_blocks = try self.logicalBlocksWithReservations(sequence_id),
            .page_size_tokens = self.storage.config.page_size_tokens,
        });
    }

    /// Advance backend-readable coverage after a fused device operation has
    /// successfully encoded its KV suffix into the reserved slot.
    pub fn commitLayerKvDeviceWrite(
        self: *KvStorageRuntime,
        sequence_id: SequenceId,
        layer_index: usize,
        total_token_count: usize,
        position_offset: usize,
    ) !void {
        const hook = self.device_write_hook orelse return error.DeviceWriteUnsupported;
        try hook.commitLayerKvDeviceWrite(.{
            .sequence_id = sequence_id,
            .layer_index = layer_index,
            .total_token_count = total_token_count,
            .position_offset = position_offset,
        });
    }

    pub fn poolId(self: *const KvStorageRuntime) block.KvPoolId {
        return self.storage.pool_id;
    }

    pub fn getPool(self: *const KvStorageRuntime, pool_id: block.KvPoolId) ?*const storage_mod.KvStorage {
        if (pool_id != self.storage.pool_id) return null;
        return &self.storage;
    }

    pub fn getPoolMut(self: *KvStorageRuntime, pool_id: block.KvPoolId) ?*storage_mod.KvStorage {
        if (pool_id != self.storage.pool_id) return null;
        return &self.storage;
    }

    /// A reserved, INACTIVE sequence slot. No numerical device endpoint may
    /// observe it until commit; abort therefore recycles metadata without a
    /// hook release or cleanup authority inferred from empty row geometry.
    pub const PendingAttachment = struct {
        runtime: *KvStorageRuntime,
        sequence_id: SequenceId,
        active: bool = true,

        fn state(self: *@This()) *SequenceState {
            std.debug.assert(self.active);
            const row = &self.runtime.sequences.items[self.sequence_id - 1];
            std.debug.assert(!row.active);
            return row;
        }
        pub fn prepareGeneratedAppend(self: *@This(), count: usize, reserve_to: usize, current: Cleanup) !writable.PreparedAppend {
            return self.runtime.prepareGeneratedOnState(self.state(), count, reserve_to, current);
        }
        pub fn canPrepareAppend(self: *@This(), count: usize) bool {
            return self.runtime.canPrepareOnState(self.state(), count);
        }
        pub fn preparePrefillAppend(self: *@This(), count: usize, reserve_to: usize, current: Cleanup) !writable.PreparedAppend {
            return self.runtime.preparePrefillOnState(self.state(), count, reserve_to, current);
        }
        pub fn commit(self: *@This()) void {
            self.state().active = true;
            self.active = false;
        }
        pub fn abort(self: *@This()) void {
            if (!self.active) return;
            const row = self.state();
            // Callers abort prepared page owners before this token. Committed
            // plans and this token publish together without fallible work.
            std.debug.assert(row.block_table.blocks.items.len == 0 and row.reserved_tail_blocks.items.len == 0);
            self.runtime.free_sequence_indices.appendAssumeCapacity(self.sequence_id - 1);
            self.active = false;
        }
    };

    pub fn prepareAttachment(self: *KvStorageRuntime, pool_id: block.KvPoolId) !PendingAttachment {
        if (pool_id != self.storage.pool_id) return error.InvalidPoolId;
        if (self.recycledSequenceIndex()) |idx| {
            const id: SequenceId = @intCast(idx + 1);
            const seq_state = &self.sequences.items[idx];
            seq_state.id = id;
            seq_state.active = false;
            seq_state.compacted = false;
            seq_state.initial_device_capacity_tokens = 0;
            seq_state.device_capacity_limit_tokens = 0;
            seq_state.block_table.reset();
            seq_state.reserved_tail_blocks.clearRetainingCapacity();
            return .{ .runtime = self, .sequence_id = id };
        }
        const next = try std.math.add(usize, self.sequences.items.len, 1);
        const id = std.math.cast(SequenceId, next) orelse return error.KvSequenceLimitExceeded;
        // Reserve every future retirement slot before publishing this ID.
        // Valid retirement/reuse never allocates, including destructor cleanup.
        try self.free_sequence_indices.ensureTotalCapacity(self.allocator, next);
        try self.sequences.ensureUnusedCapacity(self.allocator, 1);
        self.sequences.appendAssumeCapacity(.{ .id = id, .active = false });
        return .{ .runtime = self, .sequence_id = id };
    }

    pub fn attachSequence(self: *KvStorageRuntime, pool_id: block.KvPoolId) !SequenceId {
        var pending = try self.prepareAttachment(pool_id);
        pending.commit();
        return pending.sequence_id;
    }

    pub fn attachSequenceWithRetainedBlocks(self: *KvStorageRuntime, pool_id: block.KvPoolId, block_ids: []const block.KvBlockId, token_count: usize) !SequenceId {
        if (pool_id != self.storage.pool_id) return error.InvalidPoolId;
        const page_size = self.storage.config.page_size_tokens;
        if (page_size == 0) return error.InvalidPoolId;
        const retained_token_count = std.math.mul(usize, block_ids.len, @as(usize, page_size)) catch return error.InvalidKvShape;
        if (token_count != retained_token_count) return error.InvalidKvShape;

        const sequence_id = try self.attachSequence(pool_id);
        errdefer self.releaseSequence(sequence_id) catch {};
        const sequence_state = try self.sequenceMut(sequence_id);
        try sequence_state.block_table.blocks.ensureTotalCapacity(self.allocator, block_ids.len);

        for (block_ids) |block_id| {
            try self.storage.retain(block_id);
            sequence_state.block_table.blocks.appendAssumeCapacity(block_id);
        }
        sequence_state.block_table.markSharedPrefix(@intCast(block_ids.len));
        if (block_ids.len > 0) sequence_state.block_table.tail_tokens = page_size;
        return sequence_id;
    }

    pub fn releaseSequenceWithCleanup(self: *KvStorageRuntime, sequence_id: SequenceId, current: Cleanup) !void {
        try self.releaseSequenceUsing(sequence_id, current);
    }

    pub fn releaseSequence(self: *KvStorageRuntime, sequence_id: SequenceId) !void {
        try self.releaseSequenceUsing(sequence_id, null);
    }

    fn releaseSequenceUsing(self: *KvStorageRuntime, sequence_id: SequenceId, current: ?Cleanup) !void {
        const idx = sequenceIndex(sequence_id) orelse return error.InvalidSequenceId;
        if (idx >= self.sequences.items.len) return error.InvalidSequenceId;
        try self.releaseSequenceByIndex(idx, current);
    }

    /// The CUDA device capacity a request reserved for its whole length
    /// (`reserveDeviceTokenCapacity`), or null where it set none: none of
    /// its writes reach past it.
    pub fn deviceCapacityLimitTokens(self: *const KvStorageRuntime, sequence_id: SequenceId) ?usize {
        const idx = sequenceIndex(sequence_id) orelse return null;
        if (idx >= self.sequences.items.len or !self.sequences.items[idx].active) return null;
        const limit = self.sequences.items[idx].device_capacity_limit_tokens;
        return if (limit == 0) null else limit;
    }

    pub fn tokenCount(self: *const KvStorageRuntime, sequence_id: SequenceId) ?usize {
        const idx = sequenceIndex(sequence_id) orelse return null;
        if (idx >= self.sequences.items.len) return null;
        if (!self.sequences.items[idx].active) return null;
        return self.sequences.items[idx].block_table.tokenCount(self.storage.config.page_size_tokens);
    }

    pub fn retainSequencePrefixBlocks(self: *KvStorageRuntime, sequence_id: SequenceId, token_count: usize, out: *std.ArrayListUnmanaged(block.KvBlockId)) !void {
        const sequence_state = try self.sequenceMut(sequence_id);
        const page_size = self.storage.config.page_size_tokens;
        if (page_size == 0) return error.InvalidPoolId;
        if (token_count % page_size != 0) return error.InvalidKvShape;
        if (token_count > sequence_state.block_table.tokenCount(page_size)) return error.KvCapacityTooSmall;
        const block_count = token_count / page_size;

        out.clearRetainingCapacity();
        errdefer {
            for (out.items) |block_id| _ = self.storage.releaseRef(self.allocator, block_id) catch {};
            out.clearRetainingCapacity();
        }
        try out.ensureTotalCapacity(self.allocator, block_count);
        for (sequence_state.block_table.blocks.items[0..block_count]) |block_id| {
            try self.storage.retain(block_id);
            out.appendAssumeCapacity(block_id);
        }
    }

    pub fn releaseRetainedBlocks(self: *KvStorageRuntime, block_ids: []const block.KvBlockId) void {
        for (block_ids) |block_id| _ = self.storage.releaseRef(self.allocator, block_id) catch {};
    }

    pub fn blockTable(self: *KvStorageRuntime, sequence_id: SequenceId) ?*const block_table.SequenceBlockTable {
        const idx = sequenceIndex(sequence_id) orelse return null;
        if (idx >= self.sequences.items.len) return null;
        if (!self.sequences.items[idx].active) return null;
        return &self.sequences.items[idx].block_table;
    }

    pub fn sequenceMut(self: *KvStorageRuntime, sequence_id: SequenceId) !*SequenceState {
        const idx = sequenceIndex(sequence_id) orelse return error.InvalidSequenceId;
        if (idx >= self.sequences.items.len) return error.InvalidSequenceId;
        if (!self.sequences.items[idx].active) return error.InvalidSequenceId;
        return &self.sequences.items[idx];
    }

    fn ensureWritableRange(self: *KvStorageRuntime, state: *SequenceState, first: usize, count: usize) !void {
        return self.ensureWritableRangeUsing(state, first, count, .{});
    }
    fn ensureWritableRangeUsing(self: *KvStorageRuntime, state: *SequenceState, first: usize, count: usize, current: Cleanup) !void {
        const provider: ?block_copy.Provider = if (self.device_write_hook) |hook| if (hook.vtable.copySharedBlockPrefixes) |copy| .{ .context = hook.ctx, .implementation = hook.vtable, .copy_and_wait = copy, .cleanup = current } else null else null;
        try writable.ensureRangeWithProvider(&self.storage, &state.block_table, &state.reserved_tail_blocks, self.allocator, first, count, state.id, self.device_write_hook == null, provider);
    }

    pub fn reserveTailBlock(self: *KvStorageRuntime, sequence_id: SequenceId) !block.KvBlockId {
        return self.reserveTailBlockWithCleanup(sequence_id, .{});
    }
    pub fn reserveTailBlockWithCleanup(self: *KvStorageRuntime, sequence_id: SequenceId, current: Cleanup) !block.KvBlockId {
        const sequence_state = try self.sequenceMut(sequence_id);
        if (sequence_state.block_table.last() != null) {
            if (sequence_state.block_table.tail_tokens < self.storage.config.page_size_tokens) {
                try self.ensureWritableRangeUsing(sequence_state, (sequence_state.block_table.blocks.items.len - 1) * self.storage.config.page_size_tokens, 1, current);
                return sequence_state.block_table.last().?;
            }
        }
        if (sequence_state.reserved_tail_blocks.items.len > 0) {
            const id = sequence_state.reserved_tail_blocks.items[0];
            try sequence_state.block_table.append(self.allocator, id);
            std.mem.copyForwards(
                block.KvBlockId,
                sequence_state.reserved_tail_blocks.items[0 .. sequence_state.reserved_tail_blocks.items.len - 1],
                sequence_state.reserved_tail_blocks.items[1..],
            );
            sequence_state.reserved_tail_blocks.items.len -= 1;
            return id;
        }
        return writable.appendAcquired(&self.storage, &sequence_state.block_table, self.allocator);
    }

    /// Metadata query only. Caller pins this runtime/provider across query,
    /// pre-admission and the separately excluded numerical growth operation.
    pub fn planDeviceCapacity(self: *KvStorageRuntime, physical_tokens: usize) !device_capacity.Plan {
        const geometry = try device_capacity.Geometry.dense(self.storage.config.num_layers_packed, self.storage.config.num_kv_heads, self.storage.config.head_dim);
        return self.planDeviceCapacityFor(physical_tokens, &geometry);
    }
    /// Immutable decoder metadata declares actual required KV owner IDs and
    /// head rows. Backends validate these against their concrete encoding.
    pub fn planDeviceCapacityFor(self: *KvStorageRuntime, physical_tokens: usize, geometry: *const device_capacity.Geometry) !device_capacity.Plan {
        if (geometry.count == 0 or geometry.count > 256) return error.DeviceKvCapacityUnsupported;
        for (geometry.items()) |layer| if (layer.index >= self.storage.config.num_layers_packed or layer.num_kv_heads > self.storage.config.num_kv_heads or layer.head_dim > self.storage.config.head_dim) return error.InvalidDeviceCapacityLayout;
        const hook = self.device_write_hook orelse return error.DeviceKvCapacityUnsupported;
        const query = hook.vtable.planCapacity orelse return error.DeviceKvCapacityUnsupported;
        var plan: device_capacity.Plan = undefined;
        try query(hook.ctx, hook.vtable, physical_tokens, self.storage.config.page_size_tokens, geometry.items(), &plan);
        return plan;
    }
    /// The claim was fully admitted BEFORE the actual numerical gate. The
    /// explicit cleanup epoch covers that provider and its outer model gate.
    pub fn growDeviceCapacity(self: *KvStorageRuntime, plan: *const device_capacity.Plan, claim: *device_capacity.Claim, cleanup: *const @import("../../execution/retirement_sink.zig").Epoch) !void {
        const hook = self.device_write_hook orelse return error.DeviceKvCapacityUnsupported;
        const grow = hook.vtable.growCapacity orelse return error.DeviceKvCapacityUnsupported;
        try grow(hook.ctx, hook.vtable, plan, claim, cleanup);
    }

    pub fn reserveTokenCapacity(self: *KvStorageRuntime, sequence_id: SequenceId, token_capacity: usize) !void {
        if (token_capacity == 0) return;
        const sequence_state = try self.sequenceMut(sequence_id);
        const page_size: usize = self.storage.config.page_size_tokens;
        if (page_size == 0) return error.InvalidPoolId;
        if (token_capacity <= sequence_state.block_table.tokenCount(@intCast(page_size))) return;
        const logical_blocks = std.math.divCeil(usize, token_capacity, page_size) catch return error.InvalidPoolId;
        const copies = writable.tailCopies(&self.storage, &sequence_state.block_table) orelse return error.InvalidBlockId;
        const target_blocks = try std.math.add(usize, logical_blocks, copies);
        var available_blocks = sequence_state.block_table.blocks.items.len + sequence_state.reserved_tail_blocks.items.len;
        while (available_blocks < target_blocks) : (available_blocks += 1) {
            {
                try sequence_state.reserved_tail_blocks.ensureUnusedCapacity(self.allocator, 1);
                const id = try self.storage.acquire(self.allocator);
                sequence_state.reserved_tail_blocks.appendAssumeCapacity(id);
            }
        }
    }

    /// Request-local CUDA FP16 reservation. No token is made visible and no
    /// device allocation occurs until its layer receives a real suffix write.
    pub fn reserveDeviceTokenCapacity(self: *KvStorageRuntime, sequence_id: SequenceId, token_capacity: usize, token_limit: usize) !void {
        if (self.storage.config.backend != .cuda or self.storage.config.dtype != .f16) return error.DeviceWriteUnsupported;
        // A finite context bound is compatible with stable reserved slots
        // when the entire reservation stays below it: no trim can occur in
        // that interval. Preserve the configured retention limit unchanged.
        if (self.storage.config.sliding_window_size) |window|
            if (token_limit > window) return error.DeviceWriteUnsupported;
        const page_size: usize = self.storage.config.page_size_tokens;
        if (page_size == 0 or token_capacity == 0 or token_capacity > token_limit) return error.KvCapacityTooSmall;
        const initial_pages = try std.math.divCeil(usize, token_capacity, page_size);
        const limit_pages = try std.math.divCeil(usize, token_limit, page_size);
        const initial = try std.math.mul(usize, initial_pages, page_size);
        const limit = try std.math.mul(usize, limit_pages, page_size);
        try self.reserveTokenCapacity(sequence_id, limit);
        const sequence = try self.sequenceMut(sequence_id);
        sequence.initial_device_capacity_tokens = initial;
        sequence.device_capacity_limit_tokens = limit;
    }

    pub fn logicalBlocksWithReservations(self: *KvStorageRuntime, sequence_id: SequenceId) ![]const block.KvBlockId {
        const sequence_state = try self.sequenceMut(sequence_id);
        self.logical_blocks_with_reservations.clearRetainingCapacity();
        try self.logical_blocks_with_reservations.appendSlice(self.allocator, sequence_state.block_table.blocks.items);
        try self.logical_blocks_with_reservations.appendSlice(self.allocator, sequence_state.reserved_tail_blocks.items);
        return self.logical_blocks_with_reservations.items;
    }

    pub fn appendTokens(self: *KvStorageRuntime, sequence_id: SequenceId, count: u16) !void {
        return self.appendTokensWithCleanup(sequence_id, count, .{});
    }
    pub fn canPrepareGeneratedAppend(self: *KvStorageRuntime, sequence_id: SequenceId, count: usize) bool {
        return self.canPrepareOnState(self.sequenceMut(sequence_id) catch return false, count);
    }
    pub fn prepareGeneratedAppendWithCleanup(self: *KvStorageRuntime, sequence_id: SequenceId, count: usize, reserve_to: usize, current: Cleanup) !writable.PreparedAppend {
        const state = self.sequenceMut(sequence_id) catch return error.SharedKvWriteUnsupported;
        return self.prepareGeneratedOnState(state, count, reserve_to, current);
    }
    fn prepareGeneratedOnState(self: *KvStorageRuntime, state: *SequenceState, count: usize, reserve_to: usize, current: Cleanup) !writable.PreparedAppend {
        if (!self.canPrepareOnState(state, count)) return error.SharedKvWriteUnsupported;
        const provider: ?block_copy.Provider = if (self.device_write_hook) |hook| if (hook.vtable.copySharedBlockPrefixes) |copy| .{ .context = hook.ctx, .implementation = hook.vtable, .copy_and_wait = copy, .cleanup = current } else null else null;
        var prepared = try writable.prepareAppend(&self.storage, &state.block_table, &state.reserved_tail_blocks, self.allocator, count, reserve_to, if (state.compacted) null else if (self.storage.config.sliding_window_size) |window| @as(usize, window) else null, state.id, self.device_write_hook == null, provider);
        errdefer prepared.abort();
        // Front retirement/reuse may invalidate a real device capture owner.
        // Authorize and drain that mutation with the actual current B before
        // infallible commit. Ordinary tail appends query no hook or SDK state.
        if (prepared.drop_pages != 0) if (self.device_write_hook) |hook| try hook.prepareMutationWithCleanup(state.id, current);
        return prepared;
    }
    fn canPrepareOnState(self: *KvStorageRuntime, state: *SequenceState, count: usize) bool {
        if (count == 0) return false;
        const provider: ?block_copy.Provider = if (self.device_write_hook) |hook| if (hook.vtable.copySharedBlockPrefixes) |copy| .{ .context = hook.ctx, .implementation = hook.vtable, .copy_and_wait = copy } else null else null;
        return writable.canPrepareAppend(&self.storage, &state.block_table, &state.reserved_tail_blocks, self.device_write_hook == null, provider);
    }
    fn preparePrefillOnState(self: *KvStorageRuntime, state: *SequenceState, count: usize, reserve_to: usize, current: Cleanup) !writable.PreparedAppend {
        const provider: ?block_copy.Provider = if (self.device_write_hook) |hook| if (hook.vtable.copySharedBlockPrefixes) |copy| .{ .context = hook.ctx, .implementation = hook.vtable, .copy_and_wait = copy, .cleanup = current } else null else null;
        return writable.prepareAppend(&self.storage, &state.block_table, &state.reserved_tail_blocks, self.allocator, count, reserve_to, null, state.id, self.device_write_hook == null, provider);
    }
    pub fn canPreparePrefillAppend(self: *KvStorageRuntime, sequence_id: SequenceId, count: usize) bool {
        const state = self.sequenceMut(sequence_id) catch return false;
        return self.canPrepareOnState(state, count);
    }
    /// Preserve the original full prompt history. Prefill never runs the
    /// generated-decode sliding-window retirement policy.
    pub fn preparePrefillAppendWithCleanup(self: *KvStorageRuntime, sequence_id: SequenceId, count: usize, reserve_to: usize, current: Cleanup) !writable.PreparedAppend {
        return self.preparePrefillOnState(try self.sequenceMut(sequence_id), count, reserve_to, current);
    }

    pub fn appendTokensWithCleanup(self: *KvStorageRuntime, sequence_id: SequenceId, count: u16, current: Cleanup) !void {
        var remaining = count;
        const sequence_state = try self.sequenceMut(sequence_id);
        while (remaining > 0) {
            _ = try self.reserveTailBlockWithCleanup(sequence_id, current);
            const space = self.storage.config.page_size_tokens - sequence_state.block_table.tail_tokens;
            const consumed = @min(space, remaining);
            sequence_state.block_table.tail_tokens += consumed;
            remaining -= consumed;
        }
    }

    pub fn writeFullLayerKv(
        self: *KvStorageRuntime,
        sequence_id: SequenceId,
        layer_index: usize,
        token_count: usize,
        k_rows: []const f32,
        v_rows: []const f32,
    ) !void {
        const sequence_state = try self.sequenceMut(sequence_id);
        const key_width = self.storage.keyValuesPerToken();
        const value_width = self.storage.valueValuesPerToken();
        if (k_rows.len != token_count * key_width or v_rows.len != token_count * value_width) return error.InvalidKvShape;
        if (token_count > sequence_state.block_table.tokenCount(self.storage.config.page_size_tokens)) return error.KvCapacityTooSmall;

        try self.ensureWritableRange(sequence_state, 0, token_count);

        for (0..token_count) |token_idx| {
            const block_idx = token_idx / self.storage.config.page_size_tokens;
            const token_offset = token_idx % self.storage.config.page_size_tokens;
            const block_id = sequence_state.block_table.blocks.items[block_idx];
            const key_start = token_idx * key_width;
            const value_start = token_idx * value_width;
            try self.storage.writeToken(block_id, layer_index, token_offset, k_rows[key_start .. key_start + key_width], v_rows[value_start .. value_start + value_width]);
        }
    }

    /// Logical page `index` of a sequence: appended pages, then its reserved
    /// tail pages in the order they will be appended.
    fn sequenceBlock(state: *const SequenceState, index: usize) block.KvBlockId {
        const appended = state.block_table.blocks.items;
        return if (index < appended.len) appended[index] else state.reserved_tail_blocks.items[index - appended.len];
    }

    pub fn writeLayerKvSuffix(
        self: *KvStorageRuntime,
        sequence_id: SequenceId,
        layer_index: usize,
        total_token_count: usize,
        suffix_token_count: usize,
        k_rows: []const f32,
        v_rows: []const f32,
    ) !void {
        const sequence_state = try self.sequenceMut(sequence_id);
        const key_width = self.storage.keyValuesPerToken();
        const value_width = self.storage.valueValuesPerToken();
        if (suffix_token_count > total_token_count) return error.InvalidKvShape;
        if (suffix_token_count == 0) return;
        const actual_key_width = k_rows.len / suffix_token_count;
        const actual_value_width = v_rows.len / suffix_token_count;
        if (k_rows.len != suffix_token_count * actual_key_width or v_rows.len != suffix_token_count * actual_value_width) return error.InvalidKvShape;
        if (actual_key_width > key_width or actual_value_width > value_width) return error.InvalidKvShape;
        // A run-ahead step writes rows the sequence reserved but has not yet
        // appended, as the device write path does.
        const page_tokens: usize = self.storage.config.page_size_tokens;
        const reserved_tokens = (sequence_state.block_table.blocks.items.len + sequence_state.reserved_tail_blocks.items.len) * page_tokens;
        if (total_token_count > @max(sequence_state.block_table.tokenCount(self.storage.config.page_size_tokens), reserved_tokens)) return error.KvCapacityTooSmall;

        const start_token = total_token_count - suffix_token_count;
        try self.ensureWritableRange(sequence_state, start_token, suffix_token_count);
        if (actual_key_width == key_width and actual_value_width == value_width) {
            for (0..suffix_token_count) |suffix_idx| {
                const token_idx = start_token + suffix_idx;
                const block_idx = token_idx / self.storage.config.page_size_tokens;
                const token_offset = token_idx % self.storage.config.page_size_tokens;
                const block_id = sequenceBlock(sequence_state, block_idx);
                const key_start = suffix_idx * key_width;
                const value_start = suffix_idx * value_width;
                try self.storage.writeToken(block_id, layer_index, token_offset, k_rows[key_start .. key_start + key_width], v_rows[value_start .. value_start + value_width]);
            }
        } else {
            const allocator = std.heap.page_allocator;
            const k_padded = try allocator.alloc(f32, key_width);
            defer allocator.free(k_padded);
            const v_padded = try allocator.alloc(f32, value_width);
            defer allocator.free(v_padded);
            @memset(k_padded, 0);
            @memset(v_padded, 0);

            for (0..suffix_token_count) |suffix_idx| {
                const token_idx = start_token + suffix_idx;
                const block_idx = token_idx / self.storage.config.page_size_tokens;
                const token_offset = token_idx % self.storage.config.page_size_tokens;
                const block_id = sequenceBlock(sequence_state, block_idx);
                const key_start = suffix_idx * actual_key_width;
                const value_start = suffix_idx * actual_value_width;
                @memcpy(k_padded[0..actual_key_width], k_rows[key_start .. key_start + actual_key_width]);
                @memcpy(v_padded[0..actual_value_width], v_rows[value_start .. value_start + actual_value_width]);
                try self.storage.writeToken(block_id, layer_index, token_offset, k_padded, v_padded);
                @memset(k_padded[actual_key_width..], 0);
                @memset(v_padded[actual_value_width..], 0);
            }
        }
    }

    pub fn gatherLayerKv(
        self: *KvStorageRuntime,
        allocator: std.mem.Allocator,
        sequence_id: SequenceId,
        layer_index: usize,
        token_count: usize,
    ) !struct { k: []f32, v: []f32 } {
        const idx = sequenceIndex(sequence_id) orelse return error.InvalidSequenceId;
        if (idx >= self.sequences.items.len) return error.InvalidSequenceId;
        const seq_state = &self.sequences.items[idx];
        const key_width = self.storage.keyValuesPerToken();
        const value_width = self.storage.valueValuesPerToken();
        if (token_count > seq_state.block_table.tokenCount(self.storage.config.page_size_tokens)) return error.KvCapacityTooSmall;

        const k = try allocator.alloc(f32, token_count * key_width);
        errdefer allocator.free(k);
        const v = try allocator.alloc(f32, token_count * value_width);
        errdefer allocator.free(v);

        // Phase 6 fast path: if a device hook provides gatherLayerKv, use it
        // so the device-resident span buffer is the source of truth. Falls
        // back to the per-token readToken loop on `error.DeviceReadUnsupported`
        // or `error.DeviceReadFallback` from the hook.
        if (self.device_write_hook) |hook| blk: {
            hook.gatherLayerKv(.{
                .sequence_id = sequence_id,
                .layer_index = layer_index,
                .token_count = token_count,
                .num_kv_heads = self.storage.config.num_kv_heads,
                .head_dim = self.storage.config.head_dim,
            }, k, v) catch |err| switch (err) {
                error.DeviceReadUnsupported, error.DeviceReadFallback => break :blk,
                else => return err,
            };
            return .{ .k = k, .v = v };
        }

        for (0..token_count) |token_idx| {
            const block_idx = token_idx / self.storage.config.page_size_tokens;
            const token_offset = token_idx % self.storage.config.page_size_tokens;
            const block_id = seq_state.block_table.blocks.items[block_idx];
            const row = try self.storage.readToken(block_id, layer_index, token_offset);
            const key_start = token_idx * key_width;
            const value_start = token_idx * value_width;
            @memcpy(k[key_start .. key_start + key_width], row.k);
            @memcpy(v[value_start .. value_start + value_width], row.v);
        }

        return .{ .k = k, .v = v };
    }

    /// Backend truncation is the last callback phase BEFORE either paired
    /// metadata commit. No fallible work may follow commitBackend(). Logical
    /// commit itself is callback/allocator-free, as with the manager owner.
    pub const PreparedTruncate = struct {
        logical: writable.PreparedTruncate,
        hook: ?DeviceWriteHook,
        sequence_id: SequenceId,
        changed: bool,
        backend_committed: bool = false,

        pub fn futureLogicalBlockCount(self: *const @This()) usize {
            return self.logical.futureLogicalBlockCount();
        }
        pub fn futureReservedBlockCount(self: *const @This()) usize {
            return self.logical.futureReservedBlockCount();
        }
        pub fn futureTokenCount(self: *const @This()) usize {
            return self.logical.futureTokenCount();
        }
        pub fn idsChanged(self: *const @This()) bool {
            return self.logical.idsChanged();
        }
        pub fn commitBackend(self: *@This()) void {
            if (self.backend_committed) return;
            std.debug.assert(self.logical.active);
            self.backend_committed = true;
            if (self.changed) if (self.hook) |hook| hook.truncateSequence(self.sequence_id, self.futureTokenCount());
        }
        pub fn commit(self: *@This()) void {
            std.debug.assert(!self.changed or self.hook == null or self.backend_committed);
            self.logical.commit();
        }
        pub fn abort(self: *@This()) void {
            std.debug.assert(!self.changed or !self.backend_committed or !self.logical.active);
            self.logical.abort();
        }
    };

    pub fn canPrepareTruncate(self: *KvStorageRuntime, sequence_id: SequenceId) bool {
        _ = self.sequenceMut(sequence_id) catch return false;
        return writable.canPrepareTruncate(&self.storage);
    }
    pub fn prepareTruncateWithCleanup(self: *KvStorageRuntime, sequence_id: SequenceId, count: usize, current: Cleanup) !PreparedTruncate {
        const state = try self.sequenceMut(sequence_id);
        var logical = try writable.prepareTruncate(&self.storage, &state.block_table, &state.reserved_tail_blocks, self.allocator, count);
        errdefer logical.abort();
        const before = state.block_table.tokenCount(self.storage.config.page_size_tokens); // checked by the shared plan
        const changed = before != logical.futureTokenCount();
        if (changed) if (self.device_write_hook) |hook| try hook.prepareMutationWithCleanup(sequence_id, current);
        return .{ .logical = logical, .hook = self.device_write_hook, .sequence_id = sequence_id, .changed = changed };
    }

    pub fn truncateSequence(self: *KvStorageRuntime, sequence_id: SequenceId, count: usize) !usize {
        return self.truncateSequenceWithCleanup(sequence_id, count, .{});
    }

    pub fn truncateSequenceWithCleanup(self: *KvStorageRuntime, sequence_id: SequenceId, count: usize, current: Cleanup) !usize {
        const sequence_state = try self.sequenceMut(sequence_id);
        const page_size = self.storage.config.page_size_tokens;
        const before = sequence_state.block_table.tokenCount(page_size);
        if (count == 0 or before == 0) return 0;
        if (self.device_write_hook) |hook| try hook.prepareMutationWithCleanup(sequence_id, current);

        const dropped_block_ids = sequence_state.block_table.dropTailTokens(page_size, count);
        const after = sequence_state.block_table.tokenCount(page_size);
        if (self.device_write_hook) |hook| hook.truncateSequence(sequence_id, after);
        for (dropped_block_ids) |block_id| {
            _ = try self.storage.releaseRef(self.allocator, block_id);
        }
        return before - after;
    }

    pub fn trimSequenceToWindow(self: *KvStorageRuntime, sequence_id: SequenceId, keep_tokens: usize) !usize {
        const sequence_state = try self.sequenceMut(sequence_id);
        const page_size = self.storage.config.page_size_tokens;
        const before = sequence_state.block_table.tokenCount(page_size);
        if (keep_tokens >= before) return 0;

        const drop_tokens = before - keep_tokens;
        const drop_full_blocks = @min(drop_tokens / page_size, sequence_state.block_table.fullBlockCount(page_size));
        if (drop_full_blocks == 0) return 0;

        const dropped = try self.allocator.dupe(block.KvBlockId, sequence_state.block_table.blocks.items[0..drop_full_blocks]);
        defer self.allocator.free(dropped);
        std.mem.copyForwards(block.KvBlockId, sequence_state.block_table.blocks.items[0 .. sequence_state.block_table.blocks.items.len - drop_full_blocks], sequence_state.block_table.blocks.items[drop_full_blocks..]);
        sequence_state.block_table.blocks.items.len -= drop_full_blocks;
        for (dropped) |block_id| {
            _ = try self.storage.releaseRef(self.allocator, block_id);
        }
        return drop_full_blocks * page_size;
    }

    pub fn trimSequenceToSlidingWindow(self: *KvStorageRuntime, sequence_id: SequenceId) !usize {
        const idx = sequenceIndex(sequence_id) orelse return error.InvalidSequenceId;
        if (idx >= self.sequences.items.len) return error.InvalidSequenceId;
        if (!self.sequences.items[idx].active) return error.InvalidSequenceId;
        if (self.sequences.items[idx].compacted) return 0;
        const keep_tokens = self.storage.config.sliding_window_size orelse return 0;
        return self.trimSequenceToWindow(sequence_id, keep_tokens);
    }

    fn releaseSequenceByIndex(self: *KvStorageRuntime, idx: usize, current: ?Cleanup) !void {
        if (idx >= self.sequences.items.len) return;
        const seq_state = &self.sequences.items[idx];
        if (!seq_state.active) return;
        if (self.device_write_hook) |hook| release: {
            if (current) |cleanup| {
                if (hook.vtable.releaseSequenceWithCleanup) |checked| {
                    try checked(hook.ctx, seq_state.id, cleanup);
                    break :release;
                }
                try hook.prepareMutationWithCleanup(seq_state.id, cleanup);
            }
            hook.releaseSequence(seq_state.id);
        }
        for (seq_state.block_table.blocks.items) |block_id| {
            _ = try self.storage.releaseRef(self.allocator, block_id);
        }
        for (seq_state.reserved_tail_blocks.items) |block_id| {
            _ = try self.storage.releaseRef(self.allocator, block_id);
        }
        seq_state.block_table.reset();
        seq_state.reserved_tail_blocks.clearRetainingCapacity();
        seq_state.compacted = false;
        seq_state.initial_device_capacity_tokens = 0;
        seq_state.device_capacity_limit_tokens = 0;
        seq_state.active = false;
        self.free_sequence_indices.appendAssumeCapacity(idx);
    }

    fn recycledSequenceIndex(self: *KvStorageRuntime) ?usize {
        const idx = self.free_sequence_indices.pop() orelse return null;
        std.debug.assert(idx < self.sequences.items.len and !self.sequences.items[idx].active);
        return idx;
    }
};

fn sequenceIndex(sequence_id: SequenceId) ?usize {
    if (sequence_id == 0) return null;
    return sequence_id - 1;
}

test "storage runtime pads and gathers asymmetric kv row widths" {
    const allocator = std.testing.allocator;
    var runtime = try KvStorageRuntime.init(allocator, .{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 8,
        .key_values_per_token = 6,
        .value_values_per_token = 4,
    });
    defer runtime.deinit();

    const sequence_id = try runtime.attachSequence(runtime.poolId());
    try runtime.appendTokens(sequence_id, 2);

    try runtime.writeLayerKvSuffix(
        sequence_id,
        0,
        2,
        2,
        &.{ 1, 2, 3, 11, 12, 13 },
        &.{ 4, 5, 14, 15 },
    );

    const gathered = try runtime.gatherLayerKv(allocator, sequence_id, 0, 2);
    defer allocator.free(gathered.k);
    defer allocator.free(gathered.v);

    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 0, 0, 0, 11, 12, 13, 0, 0, 0 }, gathered.k);
    try std.testing.expectEqualSlices(f32, &.{ 4, 5, 0, 0, 14, 15, 0, 0 }, gathered.v);
}

test "storage runtime reserves future token capacity without advancing token count" {
    const allocator = std.testing.allocator;
    var runtime = try KvStorageRuntime.init(allocator, .{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 4,
    });
    defer runtime.deinit();

    const sequence_id = try runtime.attachSequence(runtime.poolId());
    try runtime.appendTokens(sequence_id, 2);
    try runtime.reserveTokenCapacity(sequence_id, 10);

    try std.testing.expectEqual(@as(?usize, 2), runtime.tokenCount(sequence_id));
    try std.testing.expectEqual(@as(usize, 1), runtime.blockTable(sequence_id).?.len());

    const logical_blocks = try runtime.logicalBlocksWithReservations(sequence_id);
    try std.testing.expectEqual(@as(usize, 3), logical_blocks.len);

    try runtime.appendTokens(sequence_id, 3);
    try std.testing.expectEqual(@as(?usize, 5), runtime.tokenCount(sequence_id));
    try std.testing.expectEqual(@as(usize, 2), runtime.blockTable(sequence_id).?.len());

    const logical_blocks_after_append = try runtime.logicalBlocksWithReservations(sequence_id);
    try std.testing.expectEqual(@as(usize, 3), logical_blocks_after_append.len);
}

test "storage runtime writes a run-ahead row into reserved pages before it is appended" {
    const allocator = std.testing.allocator;
    var runtime = try KvStorageRuntime.init(allocator, .{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 4,
    });
    defer runtime.deinit();

    const sequence_id = try runtime.attachSequence(runtime.poolId());
    // Four rows fill the first page; the run-ahead row 4 lands in a reserved
    // page and row 3 in the appended page.
    try runtime.appendTokens(sequence_id, 4);
    try runtime.reserveTokenCapacity(sequence_id, 8);
    const row = [_]f32{ 1, 2, 3, 4 };
    try runtime.writeLayerKvSuffix(sequence_id, 0, 5, 1, &row, &row);
    try std.testing.expectEqual(@as(?usize, 4), runtime.tokenCount(sequence_id));
    try std.testing.expectError(error.KvCapacityTooSmall, runtime.writeLayerKvSuffix(sequence_id, 0, 9, 1, &row, &row));
    try runtime.appendTokens(sequence_id, 1);
    const gathered = try runtime.gatherLayerKv(allocator, sequence_id, 0, 5);
    defer allocator.free(gathered.k);
    defer allocator.free(gathered.v);
    try std.testing.expectEqualSlices(f32, &row, gathered.k[gathered.k.len - 4 ..]);
}

test "storage runtime can attach sequence with retained blocks" {
    const allocator = std.testing.allocator;
    var runtime = try KvStorageRuntime.init(allocator, .{
        .backend = .metal,
        .dtype = .f32,
        .page_size_tokens = 2,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 4,
    });
    defer runtime.deinit();

    const source_id = try runtime.attachSequence(runtime.poolId());
    try runtime.appendTokens(source_id, 4);

    var blocks: std.ArrayListUnmanaged(block.KvBlockId) = .empty;
    defer blocks.deinit(allocator);
    try runtime.retainSequencePrefixBlocks(source_id, 4, &blocks);
    defer runtime.releaseRetainedBlocks(blocks.items);

    try std.testing.expectError(
        error.InvalidKvShape,
        runtime.attachSequenceWithRetainedBlocks(runtime.poolId(), blocks.items, 2),
    );

    const derived_id = try runtime.attachSequenceWithRetainedBlocks(runtime.poolId(), blocks.items, 4);
    const storage = runtime.getPool(runtime.poolId()).?;
    try std.testing.expectEqual(@as(u32, 3), storage.blockInfo(0).?.refcount);
    try std.testing.expectEqual(@as(u32, 3), storage.blockInfo(1).?.refcount);

    try runtime.releaseSequence(derived_id);
    try std.testing.expectEqual(@as(u32, 2), storage.blockInfo(0).?.refcount);
    try std.testing.expectEqual(@as(u32, 2), storage.blockInfo(1).?.refcount);
}

test "storage runtime retain paths do not leak block refs on allocation failure" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    const allocator = failing.allocator();
    var runtime = try KvStorageRuntime.init(allocator, .{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 2,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 4,
    });
    defer {
        failing.fail_index = std.math.maxInt(usize);
        failing.resize_fail_index = std.math.maxInt(usize);
        runtime.deinit();
    }

    const source_id = try runtime.attachSequence(runtime.poolId());
    try runtime.appendTokens(source_id, 4);
    const empty_id = try runtime.attachSequence(runtime.poolId());
    try runtime.releaseSequence(empty_id);

    const storage = runtime.getPool(runtime.poolId()).?;
    try std.testing.expectEqual(@as(u32, 1), storage.blockInfo(0).?.refcount);
    try std.testing.expectEqual(@as(u32, 1), storage.blockInfo(1).?.refcount);

    const source_blocks = runtime.blockTable(source_id).?.blocks.items;
    failing.fail_index = failing.alloc_index;
    failing.resize_fail_index = failing.resize_index;
    try std.testing.expectError(
        error.OutOfMemory,
        runtime.attachSequenceWithRetainedBlocks(runtime.poolId(), source_blocks, 4),
    );
    failing.fail_index = std.math.maxInt(usize);
    failing.resize_fail_index = std.math.maxInt(usize);
    try std.testing.expectEqual(@as(?usize, null), runtime.tokenCount(empty_id));
    try std.testing.expectEqual(@as(u32, 1), storage.blockInfo(0).?.refcount);
    try std.testing.expectEqual(@as(u32, 1), storage.blockInfo(1).?.refcount);

    var retained: std.ArrayListUnmanaged(block.KvBlockId) = .empty;
    defer retained.deinit(allocator);
    failing.fail_index = failing.alloc_index;
    failing.resize_fail_index = failing.resize_index;
    try std.testing.expectError(
        error.OutOfMemory,
        runtime.retainSequencePrefixBlocks(source_id, 4, &retained),
    );
    failing.fail_index = std.math.maxInt(usize);
    failing.resize_fail_index = std.math.maxInt(usize);
    try std.testing.expectEqual(@as(usize, 0), retained.items.len);
    try std.testing.expectEqual(@as(u32, 1), storage.blockInfo(0).?.refcount);
    try std.testing.expectEqual(@as(u32, 1), storage.blockInfo(1).?.refcount);
}

test "storage runtime reuses released sequence slots" {
    const allocator = std.testing.allocator;
    var runtime = try KvStorageRuntime.init(allocator, .{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 2,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 4,
    });
    defer runtime.deinit();

    const first = try runtime.attachSequence(runtime.poolId());
    try runtime.appendTokens(first, 2);
    try runtime.releaseSequence(first);

    const second = try runtime.attachSequence(runtime.poolId());
    try std.testing.expectEqual(first, second);
    try std.testing.expectEqual(@as(usize, 1), runtime.sequences.items.len);
    try std.testing.expectEqual(@as(?usize, 0), runtime.tokenCount(second));
}

const TestDeviceWriteHookContext = struct {
    calls: usize = 0,
    last_total_token_count: usize = 0,
    last_device_capacity_tokens: usize = 0,
    last_device_capacity_limit_tokens: usize = 0,
    last_logical_block_count: usize = 0,
    last_page_size_tokens: u16 = 0,
    last_allow_swa_ring: bool = false,
    truncate_calls: usize = 0,
    last_truncated_sequence_id: SequenceId = 0,
    last_retained_token_count: usize = 0,
};

fn testDeviceWriteLayerKvSuffix(ctx: *anyopaque, write: KvSuffixWrite, _: DeviceKvRef, _: DeviceKvRef) anyerror!void {
    const typed: *TestDeviceWriteHookContext = @ptrCast(@alignCast(ctx));
    typed.calls += 1;
    typed.last_total_token_count = write.total_token_count;
    typed.last_device_capacity_tokens = write.device_capacity_tokens;
    typed.last_device_capacity_limit_tokens = write.device_capacity_limit_tokens;
    typed.last_logical_block_count = if (write.logical_blocks) |blocks| blocks.len else 0;
    typed.last_page_size_tokens = write.page_size_tokens;
    typed.last_allow_swa_ring = write.allow_swa_ring;
}

fn testDeviceWriteHookDeinit(_: *anyopaque, _: std.mem.Allocator) void {}

fn testDeviceTruncateSequence(ctx: *anyopaque, sequence_id: SequenceId, retained_token_count: usize) void {
    const typed: *TestDeviceWriteHookContext = @ptrCast(@alignCast(ctx));
    typed.truncate_calls += 1;
    typed.last_truncated_sequence_id = sequence_id;
    typed.last_retained_token_count = retained_token_count;
}

const test_device_write_hook_vtable = DeviceWriteHook.VTable{
    .writeLayerKvSuffix = testDeviceWriteLayerKvSuffix,
    .truncateSequence = testDeviceTruncateSequence,
    .deinit = testDeviceWriteHookDeinit,
};

test "storage runtime rejects aliased cross-backend and cancelled device clones" {
    const Mock = struct {
        calls: usize = 0,

        fn clone(ctx: *anyopaque, _: DeviceWriteHook, _: device_clone.Request) !device_clone.Result {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.calls += 1;
            return error.UnexpectedDeviceCopy;
        }

        fn cancelled(_: ?*anyopaque) !void {
            return error.CompactionCancelled;
        }

        const vtable = DeviceWriteHook.VTable{
            .cloneExactPrefix = clone,
            .writeLayerKvSuffix = testDeviceWriteLayerKvSuffix,
            .deinit = testDeviceWriteHookDeinit,
        };
    };
    var source_context = Mock{};
    var destination_context = Mock{};
    const source = DeviceWriteHook{ .ctx = &source_context, .vtable = &Mock.vtable };
    const destination = DeviceWriteHook{ .ctx = &destination_context, .vtable = &Mock.vtable };
    const unsupported_source = DeviceWriteHook{ .ctx = &source_context, .vtable = &test_device_write_hook_vtable };
    const unsupported_destination = DeviceWriteHook{ .ctx = &destination_context, .vtable = &test_device_write_hook_vtable };
    const request = device_clone.Request{
        .source_sequence = 0,
        .destination_sequence = 0,
        .tokens = 1,
        .capacity = 16,
        .page_size = 16,
        .source_blocks = &.{0},
        .destination_blocks = &.{0},
        .donors = &.{.{ .layer = 0, .heads = 1, .dim = 4 }},
        .max_bytes = 1024,
        .check_fn = Mock.cancelled,
    };
    try std.testing.expectError(error.InvalidDeviceKvClone, source.cloneExactPrefix(source, request));
    try std.testing.expectError(error.InvalidDeviceKvClone, destination.cloneExactPrefix(unsupported_source, request));
    try std.testing.expectError(error.DeviceKvCloneUnsupported, unsupported_destination.cloneExactPrefix(unsupported_source, request));
    try std.testing.expectError(error.CompactionCancelled, destination.cloneExactPrefix(source, request));
    try std.testing.expectEqual(@as(usize, 0), source_context.calls);
    try std.testing.expectEqual(@as(usize, 0), destination_context.calls);
}

test "storage runtime notifies device hooks after tail truncation" {
    const allocator = std.testing.allocator;
    var runtime = try KvStorageRuntime.init(allocator, .{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 4,
    });
    defer runtime.deinit();

    var hook_context = TestDeviceWriteHookContext{};
    runtime.setDeviceWriteHook(.{
        .ctx = &hook_context,
        .vtable = &test_device_write_hook_vtable,
    });
    try std.testing.expect(!runtime.supportsSelectedGlobalKv());

    const sequence_id = try runtime.attachSequence(runtime.poolId());
    try runtime.appendTokens(sequence_id, 7);
    try std.testing.expectEqual(@as(usize, 3), try runtime.truncateSequence(sequence_id, 3));
    try std.testing.expectEqual(@as(usize, 1), hook_context.truncate_calls);
    try std.testing.expectEqual(sequence_id, hook_context.last_truncated_sequence_id);
    try std.testing.expectEqual(@as(usize, 4), hook_context.last_retained_token_count);
}

test "CUDA prefill KV reservation separates valid rows from device capacity and resets on release" {
    var runtime = try KvStorageRuntime.init(std.testing.allocator, .{
        .backend = .cuda,
        .dtype = .f16,
        .page_size_tokens = 4,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 4,
        .store_cpu_bytes = false,
    });
    defer runtime.deinit();
    var context = TestDeviceWriteHookContext{};
    runtime.setDeviceWriteHook(.{ .ctx = &context, .vtable = &test_device_write_hook_vtable });
    const sequence = try runtime.attachSequence(runtime.poolId());
    try runtime.reserveDeviceTokenCapacity(sequence, 10, 16);
    try std.testing.expectEqual(@as(?usize, 0), runtime.tokenCount(sequence));
    try runtime.appendTokens(sequence, 2);
    var marker: f32 = 1;
    const ref = DeviceKvRef{ .handle = @ptrCast(&marker), .byte_offset = 0, .byte_len = @sizeOf(f32) };
    var write = KvSuffixWrite{
        .sequence_id = sequence,
        .layer_index = 0,
        .total_token_count = 2,
        .suffix_token_count = 1,
        .position_offset = 0,
        .num_kv_heads = 1,
        .head_dim = 1,
    };
    try runtime.writeLayerKvSuffixDevice(write, ref, ref);
    try std.testing.expectEqual(@as(usize, 2), context.last_total_token_count);
    try std.testing.expectEqual(@as(usize, 12), context.last_device_capacity_tokens);
    try std.testing.expectEqual(@as(usize, 16), context.last_device_capacity_limit_tokens);
    try std.testing.expectEqual(@as(?usize, 2), runtime.tokenCount(sequence));
    try runtime.appendTokens(sequence, 11);
    write.total_token_count = 13;
    try runtime.writeLayerKvSuffixDevice(write, ref, ref);
    try std.testing.expectEqual(@as(usize, 12), context.last_device_capacity_tokens);
    try std.testing.expectEqual(@as(usize, 16), context.last_device_capacity_limit_tokens);
    try std.testing.expectEqual(@as(?usize, 13), runtime.tokenCount(sequence));
    try runtime.releaseSequence(sequence);
    const reused = try runtime.attachSequence(runtime.poolId());
    try std.testing.expectEqual(sequence, reused);
    try runtime.appendTokens(reused, 1);
    write.total_token_count = 1;
    // Caller-supplied hints cannot bypass the runtime's reservation authority.
    write.device_capacity_tokens = 1000;
    write.device_capacity_limit_tokens = 1000;
    try runtime.writeLayerKvSuffixDevice(write, ref, ref);
    try std.testing.expectEqual(@as(usize, 0), context.last_device_capacity_tokens);
    try std.testing.expectEqual(@as(usize, 0), context.last_device_capacity_limit_tokens);
}

test "storage runtime device writes count reserved blocks as capacity" {
    const allocator = std.testing.allocator;
    var runtime = try KvStorageRuntime.init(allocator, .{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 4,
    });
    defer runtime.deinit();

    var hook_context = TestDeviceWriteHookContext{};
    runtime.setDeviceWriteHook(.{
        .ctx = &hook_context,
        .vtable = &test_device_write_hook_vtable,
    });

    const sequence_id = try runtime.attachSequence(runtime.poolId());
    try runtime.appendTokens(sequence_id, 2);
    try runtime.reserveTokenCapacity(sequence_id, 10);

    var k_value: f32 = 1.0;
    var v_value: f32 = 2.0;
    const ref_len = @sizeOf(f32);
    try runtime.writeLayerKvSuffixDevice(
        .{
            .sequence_id = sequence_id,
            .layer_index = 0,
            .total_token_count = 10,
            .suffix_token_count = 1,
            .position_offset = 0,
            .num_kv_heads = 1,
            .head_dim = 1,
            .allow_swa_ring = true,
        },
        .{ .handle = @ptrCast(&k_value), .byte_offset = 0, .byte_len = ref_len },
        .{ .handle = @ptrCast(&v_value), .byte_offset = 0, .byte_len = ref_len },
    );

    try std.testing.expectEqual(@as(usize, 1), hook_context.calls);
    try std.testing.expectEqual(@as(usize, 10), hook_context.last_total_token_count);
    try std.testing.expectEqual(@as(usize, 3), hook_context.last_logical_block_count);
    try std.testing.expectEqual(@as(u16, 4), hook_context.last_page_size_tokens);
    try std.testing.expect(hook_context.last_allow_swa_ring);
}

test "a device write from a sole sequence's first token marks the pool's other rows dead" {
    const allocator = std.testing.allocator;
    var runtime = try KvStorageRuntime.init(allocator, .{
        .backend = .metal,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 4,
    });
    defer runtime.deinit();
    const write = struct {
        fn at(id: SequenceId, total: usize, suffix: usize) KvSuffixWrite {
            return .{ .sequence_id = id, .layer_index = 0, .total_token_count = total, .suffix_token_count = suffix, .position_offset = total - suffix, .num_kv_heads = 1, .head_dim = 4 };
        }
    };

    // A finished request leaves its blocks on the free list: dead.
    const first = try runtime.attachSequence(runtime.poolId());
    try runtime.appendTokens(first, 8);
    try runtime.releaseSequence(first);
    const second = try runtime.attachSequence(runtime.poolId());
    try runtime.reserveTokenCapacity(second, 12);
    try std.testing.expect((try runtime.prepareDeviceSuffixWrite(write.at(second, 12, 12))).no_live_rows);
    // A later chunk reads the rows before it.
    try std.testing.expect(!(try runtime.prepareDeviceSuffixWrite(write.at(second, 12, 4))).no_live_rows);

    // A retained prefix keeps its blocks in use.
    try runtime.appendTokens(second, 8);
    var retained: std.ArrayListUnmanaged(block.KvBlockId) = .empty;
    defer retained.deinit(allocator);
    try runtime.retainSequencePrefixBlocks(second, 8, &retained);
    try runtime.releaseSequence(second);
    const third = try runtime.attachSequence(runtime.poolId());
    try runtime.reserveTokenCapacity(third, 4);
    try std.testing.expect(!(try runtime.prepareDeviceSuffixWrite(write.at(third, 4, 4))).no_live_rows);
    runtime.releaseRetainedBlocks(retained.items);
    try std.testing.expect((try runtime.prepareDeviceSuffixWrite(write.at(third, 4, 4))).no_live_rows);

    // So does another attached sequence.
    const other = try runtime.attachSequence(runtime.poolId());
    try std.testing.expect(!(try runtime.prepareDeviceSuffixWrite(write.at(third, 4, 4))).no_live_rows);
    try runtime.releaseSequence(other);
}

test "SWA ring geometry includes the largest in-flight suffix" {
    try std.testing.expectEqual(@as(usize, 0), try swaRingPageCount(128, 512, 128, false));
    try std.testing.expectEqual(@as(usize, 0), try swaRingPageCount(128, 0, 128, true));
    try std.testing.expectEqual(@as(usize, 6), try swaRingPageCount(128, 512, 128, true));
    try std.testing.expectEqual(@as(usize, 9), try swaRingPageCount(128, 512, 512, true));
    try std.testing.expectEqual(@as(usize, 41), try swaRingPageCount(16, 512, 128, true));

    try std.testing.expectEqual(@as(usize, 0), physicalPageForLogical(0, 5));
    try std.testing.expectEqual(@as(usize, 4), physicalPageForLogical(4, 5));
    try std.testing.expectEqual(@as(usize, 0), physicalPageForLogical(5, 5));
    try std.testing.expectEqual(@as(usize, 1), physicalPageForLogical(6, 5));
    try std.testing.expectEqual(@as(usize, 6), physicalPageForLogical(6, 0));
}

test "cyclic page table cache reuses and extends ring offsets" {
    const allocator = std.testing.allocator;
    var cache: CyclicPageTableCache = .{};
    defer cache.deinit(allocator);

    const first = try cache.get(allocator, 16, 3, 4, true);
    defer first.deinit(allocator);
    try std.testing.expect(first == .borrowed);
    try std.testing.expectEqualSlices(u32, &.{ 0, 16, 32, 0 }, first.values());

    const extended = try cache.get(allocator, 16, 3, 7, true);
    defer extended.deinit(allocator);
    try std.testing.expect(extended == .borrowed);
    try std.testing.expectEqualSlices(u32, &.{ 0, 16, 32, 0, 16, 32, 0 }, extended.values());

    const shorter = try cache.get(allocator, 16, 3, 2, true);
    defer shorter.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 7), cache.offsets.items.len);
    try std.testing.expectEqualSlices(u32, &.{ 0, 16 }, shorter.values());

    const changed = try cache.get(allocator, 8, 2, 5, true);
    defer changed.deinit(allocator);
    try std.testing.expectEqualSlices(u32, &.{ 0, 8, 0, 8, 0 }, changed.values());

    const uncached = try cache.get(allocator, 16, 3, 2, false);
    defer uncached.deinit(allocator);
    try std.testing.expect(uncached == .owned);
    try std.testing.expectEqualSlices(u32, &.{ 0, 16 }, uncached.values());
}

test "global KV capacity grows geometrically and page aligns" {
    try std.testing.expectEqual(@as(usize, 100), try geometricKvTokenCapacity(0, 100, 16));
    try std.testing.expectEqual(@as(usize, 160), try geometricKvTokenCapacity(100, 101, 16));
    try std.testing.expectEqual(@as(usize, 160), try geometricKvTokenCapacity(160, 150, 16));
    try std.testing.expectEqual(@as(usize, 240), try geometricKvTokenCapacity(160, 200, 16));
    try std.testing.expectError(error.KvCapacityTooSmall, geometricKvTokenCapacity(std.math.maxInt(usize) - 1, std.math.maxInt(usize), 16));
}

test "storage runtime disables SWA ring for retained prompt prefixes" {
    const allocator = std.testing.allocator;
    var runtime = try KvStorageRuntime.init(allocator, .{
        .backend = .native,
        .dtype = .f32,
        .page_size_tokens = 4,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 1,
    });
    defer runtime.deinit();

    var hook_context = TestDeviceWriteHookContext{};
    runtime.setDeviceWriteHook(.{
        .ctx = &hook_context,
        .vtable = &test_device_write_hook_vtable,
    });

    const sequence_id = try runtime.attachSequence(runtime.poolId());
    try runtime.appendTokens(sequence_id, 1);
    (try runtime.sequenceMut(sequence_id)).block_table.markSharedPrefix(1);

    var k_value: f32 = 1.0;
    var v_value: f32 = 2.0;
    try runtime.writeLayerKvSuffixDevice(
        .{
            .sequence_id = sequence_id,
            .layer_index = 0,
            .total_token_count = 1,
            .suffix_token_count = 1,
            .position_offset = 0,
            .num_kv_heads = 1,
            .head_dim = 1,
            .sliding_window = 512,
            .max_inflight_tokens = 128,
            .allow_swa_ring = true,
        },
        .{ .handle = @ptrCast(&k_value), .byte_offset = 0, .byte_len = @sizeOf(f32) },
        .{ .handle = @ptrCast(&v_value), .byte_offset = 0, .byte_len = @sizeOf(f32) },
    );

    try std.testing.expectEqual(@as(usize, 1), hook_context.calls);
    try std.testing.expect(!hook_context.last_allow_swa_ring);
}

test "LightOnOCR3 CUDA graph reservation remains within a finite retention window" {
    const allocator = std.testing.allocator;
    var runtime = try KvStorageRuntime.init(allocator, .{
        .backend = .cuda,
        .dtype = .f16,
        .page_size_tokens = 4,
        .num_layers_packed = 1,
        .num_kv_heads = 1,
        .head_dim = 2,
        .sliding_window_size = 16,
    });
    defer runtime.deinit();
    const sequence = try runtime.attachSequence(runtime.poolId());
    try runtime.appendTokens(sequence, 2);
    const before = runtime.storage.liveBlocks();
    try std.testing.expectError(error.DeviceWriteUnsupported, runtime.reserveDeviceTokenCapacity(sequence, 10, 17));
    try std.testing.expectEqual(before, runtime.storage.liveBlocks());
    try std.testing.expectEqual(@as(usize, 0), (try runtime.sequenceMut(sequence)).device_capacity_limit_tokens);
    try runtime.reserveDeviceTokenCapacity(sequence, 10, 16);
    try std.testing.expectEqual(@as(?usize, 2), runtime.tokenCount(sequence));
    try std.testing.expectEqual(@as(?u32, 16), runtime.storage.config.sliding_window_size);
    try std.testing.expectEqual(@as(usize, 12), (try runtime.sequenceMut(sequence)).initial_device_capacity_tokens);
    try std.testing.expectEqual(@as(usize, 16), (try runtime.sequenceMut(sequence)).device_capacity_limit_tokens);
    try runtime.appendTokens(sequence, 14);
    try std.testing.expectEqual(@as(usize, 0), try runtime.trimSequenceToSlidingWindow(sequence));
    try std.testing.expectEqual(@as(?usize, 16), runtime.tokenCount(sequence));
}

test "storage runtime truncates without allocation and notifies device before releasing borrowed tail" {
    const a = std.testing.allocator;
    var runtime = try KvStorageRuntime.init(a, .{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_kv_heads = 1, .head_dim = 2 });
    defer runtime.deinit();
    const sequence = try runtime.attachSequence(runtime.poolId());
    try runtime.appendTokens(sequence, 9);
    const last = runtime.blockTable(sequence).?.blocks.items[4];
    const Probe = struct {
        runtime: *KvStorageRuntime,
        last: block.KvBlockId,
        called: bool = false,
        fn write(_: *anyopaque, _: KvSuffixWrite, _: DeviceKvRef, _: DeviceKvRef) !void {
            return error.UnsupportedOperation;
        }
        fn truncate(raw: *anyopaque, id: SequenceId, retained: usize) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(retained == 2 and self.runtime.tokenCount(id).? == 2);
            std.debug.assert(self.runtime.storage.hostPool().?.storage(self.last).?.meta.refcount == 1);
            self.called = true;
        }
        fn deinit(_: *anyopaque, _: std.mem.Allocator) void {}
        const table = DeviceWriteHook.VTable{ .writeLayerKvSuffix = write, .truncateSequence = truncate, .deinit = deinit };
    };
    var probe = Probe{ .runtime = &runtime, .last = last };
    runtime.setDeviceWriteHook(.{ .ctx = &probe, .vtable = &Probe.table });
    var failure = std.testing.FailingAllocator.init(a, .{ .fail_index = 0, .resize_fail_index = 0 });
    runtime.allocator = failure.allocator();
    defer runtime.allocator = a;
    try std.testing.expectEqual(@as(usize, 7), try runtime.truncateSequence(sequence, 7));
    try std.testing.expect(probe.called and !failure.has_induced_failure);
    try std.testing.expectEqual(@as(usize, 4), runtime.storage.hostPool().?.free_list.items.len);
}

test "storage runtime custom retirement errors propagate without pretending rollback succeeded" {
    const a = std.testing.allocator;
    var runtime = try KvStorageRuntime.init(a, .{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_kv_heads = 1, .head_dim = 2 });
    defer runtime.deinit();
    const sequence = try runtime.attachSequence(runtime.poolId());
    try runtime.appendTokens(sequence, 3);
    const tail = runtime.blockTable(sequence).?.blocks.items[1];
    const original = runtime.storage.vtable;
    defer runtime.storage.vtable = original;
    var altered = original.*;
    const Failing = struct {
        fn release(_: *anyopaque, _: std.mem.Allocator, _: block.KvBlockId) !bool {
            return error.CustomRetirementFailure;
        }
    };
    altered.releaseRef = Failing.release;
    runtime.storage.vtable = &altered;
    try std.testing.expectError(error.CustomRetirementFailure, runtime.truncateSequence(sequence, 1));
    // The provider explicitly declined retirement. Its caller still owns that
    // tail and repairs it before teardown; the error was never swallowed.
    _ = try runtime.storage.hostPool().?.releaseRef(a, tail);
}

test "storage runtime retained prefix truncation append and suffix write isolate the source" {
    const a = std.testing.allocator;
    var runtime = try KvStorageRuntime.init(a, .{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_kv_heads = 1, .head_dim = 1 });
    defer runtime.deinit();
    const source = try runtime.attachSequence(runtime.poolId());
    try runtime.appendTokens(source, 6);
    try runtime.writeFullLayerKv(source, 0, 6, &.{ 1, 2, 3, 4, 5, 6 }, &.{ 11, 12, 13, 14, 15, 16 });
    const derived = try runtime.attachSequenceWithRetainedBlocks(runtime.poolId(), runtime.blockTable(source).?.blocks.items, 6);
    _ = try runtime.truncateSequence(derived, 1);
    {
        var no_op = std.testing.FailingAllocator.init(a, .{ .fail_index = 0, .resize_fail_index = 0 });
        runtime.allocator = no_op.allocator();
        defer runtime.allocator = a;
        try runtime.reserveTokenCapacity(derived, 5);
        try std.testing.expect(!no_op.has_induced_failure);
        try std.testing.expectEqual(@as(usize, 0), (try runtime.sequenceMut(derived)).reserved_tail_blocks.items.len);
    }
    try runtime.appendTokens(derived, 1);
    try runtime.writeLayerKvSuffix(derived, 0, 6, 1, &.{99}, &.{100});
    const source_values = try runtime.gatherLayerKv(a, source, 0, 6);
    defer a.free(source_values.k);
    defer a.free(source_values.v);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4, 5, 6 }, source_values.k);
    const derived_values = try runtime.gatherLayerKv(a, derived, 0, 6);
    defer a.free(derived_values.k);
    defer a.free(derived_values.v);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4, 5, 99 }, derived_values.k);
}

test "storage runtime device and custom owners decline shared partial writes before mutation" {
    const a = std.testing.allocator;
    var runtime = try KvStorageRuntime.init(a, .{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_kv_heads = 1, .head_dim = 1 });
    defer runtime.deinit();
    const source = try runtime.attachSequence(runtime.poolId());
    try runtime.appendTokens(source, 6);
    try runtime.writeFullLayerKv(source, 0, 6, &.{ 1, 2, 3, 4, 5, 6 }, &.{ 11, 12, 13, 14, 15, 16 });
    const derived = try runtime.attachSequenceWithRetainedBlocks(runtime.poolId(), runtime.blockTable(source).?.blocks.items, 6);
    _ = try runtime.truncateSequence(derived, 1);
    const tail = runtime.blockTable(derived).?.last().?;
    const original = runtime.storage.vtable;
    var custom = original.*;
    runtime.storage.vtable = &custom;
    try std.testing.expectError(error.SharedKvWriteUnsupported, runtime.appendTokens(derived, 1));
    try std.testing.expectEqual(@as(?usize, 5), runtime.tokenCount(derived));
    try std.testing.expectEqual(tail, runtime.blockTable(derived).?.last().?);
    runtime.storage.vtable = original;
    const Probe = struct {
        calls: usize = 0,
        fn write(raw: *anyopaque, _: KvSuffixWrite, _: DeviceKvRef, _: DeviceKvRef) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
        }
        fn deinit(_: *anyopaque, _: std.mem.Allocator) void {}
        const table = DeviceWriteHook.VTable{ .writeLayerKvSuffix = write, .deinit = deinit };
    };
    var probe = Probe{};
    runtime.setDeviceWriteHook(.{ .ctx = &probe, .vtable = &Probe.table });
    try std.testing.expectError(error.SharedKvWriteUnsupported, runtime.appendTokens(derived, 1));
    try std.testing.expectEqual(@as(?usize, 5), runtime.tokenCount(derived));
    try std.testing.expectEqual(tail, runtime.blockTable(derived).?.last().?);
    try std.testing.expectError(error.SharedKvWriteUnsupported, runtime.writeLayerKvSuffix(derived, 0, 5, 1, &.{99}, &.{100}));
    try std.testing.expectEqual(@as(usize, 0), probe.calls);
    // Full shared prefixes still append a separate unique page. The ordinary
    // device suffix path retains its existing capability and schedule.
    const full = try runtime.attachSequenceWithRetainedBlocks(runtime.poolId(), runtime.blockTable(source).?.blocks.items, 6);
    try runtime.appendTokens(full, 1);
    var dummy: f32 = 7;
    const reference = DeviceKvRef{ .handle = @ptrCast(&dummy), .byte_offset = 0, .byte_len = 4 };
    try runtime.writeLayerKvSuffixDevice(.{ .sequence_id = full, .layer_index = 0, .total_token_count = 7, .suffix_token_count = 1, .position_offset = 0, .num_kv_heads = 1, .head_dim = 1, .sliding_window = 0, .max_inflight_tokens = 1 }, reference, reference);
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
    const source_values = try runtime.gatherLayerKv(a, source, 0, 6);
    defer a.free(source_values.k);
    defer a.free(source_values.v);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4, 5, 6 }, source_values.k);
}

test "storage runtime failed tail metadata append leaves no orphaned acquired KV ref" {
    const a = std.testing.allocator;
    var failures: usize = 0;
    var success = false;
    for (0..32) |failure_index| {
        var runtime = try KvStorageRuntime.init(a, .{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_kv_heads = 1, .head_dim = 1 });
        defer runtime.deinit();
        const sequence = try runtime.attachSequence(runtime.poolId());
        var failure = std.testing.FailingAllocator.init(a, .{ .fail_index = failure_index, .resize_fail_index = 0 });
        runtime.allocator = failure.allocator();
        defer runtime.allocator = a;
        runtime.appendTokens(sequence, 1) catch |err| {
            if (err != error.OutOfMemory) return err;
            failures += 1;
        };
        const state = try runtime.sequenceMut(sequence);
        var refs: usize = 0;
        for (runtime.storage.hostPool().?.blocks.items) |entry| refs += entry.meta.refcount;
        try std.testing.expectEqual(state.block_table.blocks.items.len + state.reserved_tail_blocks.items.len, refs);
        if (!failure.has_induced_failure) {
            success = true;
            break;
        }
    }
    try std.testing.expect(success and failures != 0);
}

fn exerciseRuntimeRetiredSequenceMetadata(a: std.mem.Allocator) !void {
    var manager = try KvStorageRuntime.init(a, .{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_kv_heads = 1, .head_dim = 1 });
    defer manager.deinit();
    const pool_id = manager.poolId();
    var ids: [17]SequenceId = undefined;
    for (&ids) |*id| {
        id.* = try manager.attachSequence(pool_id);
        try manager.appendTokens(id.*, 1);
    }
    try std.testing.expect(manager.free_sequence_indices.capacity >= manager.sequences.items.len);
    const selected = [_]usize{ 2, 15, 7, 0 };
    var failure = std.testing.FailingAllocator.init(a, .{ .fail_index = 0, .resize_fail_index = 0 });
    manager.allocator = failure.allocator();
    defer manager.allocator = a;
    for (0..3) |_| {
        for (selected) |index| {
            try manager.releaseSequence(ids[index]);
            try manager.releaseSequence(ids[index]); // idempotent, no duplicate ID
        }
        try std.testing.expectEqual(selected.len, manager.free_sequence_indices.items.len);
        for (0..selected.len) |index| {
            const selected_index = selected[selected.len - index - 1];
            const reused = try manager.attachSequence(pool_id);
            try std.testing.expectEqual(ids[selected_index], reused);
            try std.testing.expectEqual(@as(?usize, 0), manager.tokenCount(reused));
        }
        try std.testing.expectEqual(@as(usize, 0), manager.free_sequence_indices.items.len);
        try std.testing.expectEqual(@as(usize, 17), manager.sequences.items.len);
    }
    try std.testing.expect(!failure.has_induced_failure);
    // Reusing a retired slot preserves every unrelated live sequence.
    try std.testing.expectEqual(@as(?usize, 1), manager.tokenCount(ids[1]));
}

test "storage runtime noncontiguous sequence retirement and reuse require no allocator calls" {
    try exerciseRuntimeRetiredSequenceMetadata(std.testing.allocator);
}
test "storage runtime sequence and recycler publication unwind every allocation failure" {
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, exerciseRuntimeRetiredSequenceMetadata, .{});
}

test "storage runtime cold recycler metadata failure publishes no sequence or ID gap" {
    const a = std.testing.allocator;
    for (0..2) |index| {
        var manager = try KvStorageRuntime.init(a, .{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_kv_heads = 1, .head_dim = 1 });
        defer manager.deinit();
        const pool_id = manager.poolId();
        var failure = std.testing.FailingAllocator.init(a, .{ .fail_index = index });
        manager.allocator = failure.allocator();
        defer manager.allocator = a;
        try std.testing.expectError(error.OutOfMemory, manager.attachSequence(pool_id));
        try std.testing.expectEqual(@as(usize, 0), manager.sequences.items.len);
        try std.testing.expectEqual(@as(usize, 0), manager.free_sequence_indices.items.len);
        failure.fail_index = std.math.maxInt(usize);
        const id = try manager.attachSequence(pool_id);
        try std.testing.expectEqual(@as(SequenceId, 1), id);
        try std.testing.expect(manager.free_sequence_indices.capacity >= manager.sequences.items.len);
    }
}

test "storage runtime custom retirement failure preserves the active sequence and is never recycled" {
    const a = std.testing.allocator;
    var manager = try KvStorageRuntime.init(a, .{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_kv_heads = 1, .head_dim = 1 });
    defer manager.deinit();
    const pool_id = manager.poolId();
    const id = try manager.attachSequence(pool_id);
    try manager.appendTokens(id, 1);
    const storage = manager.getPoolMut(pool_id).?;
    const original = storage.vtable;
    var altered = original.*;
    const Refuse = struct {
        fn release(_: *anyopaque, _: std.mem.Allocator, _: block.KvBlockId) !bool {
            return error.CustomRetirementFailure;
        }
    };
    altered.releaseRef = Refuse.release;
    storage.vtable = &altered;
    defer storage.vtable = original;
    try std.testing.expectError(error.CustomRetirementFailure, manager.releaseSequence(id));
    try std.testing.expect((try manager.sequenceMut(id)).active);
    try std.testing.expectEqual(@as(usize, 0), manager.free_sequence_indices.items.len);
    storage.vtable = original;
    try manager.releaseSequence(id);
    try std.testing.expectEqual(@as(usize, 1), manager.free_sequence_indices.items.len);
}

test "page token offsets share bounded scratch across mapped identity and cyclic layouts failure atomically" {
    const a = std.testing.allocator;
    var cache = PageTokenOffsetCache{};
    defer cache.deinit(a);
    const ring = try cache.get(a, 2, 2, 4, true);
    try std.testing.expectEqualSlices(u32, &.{ 0, 2, 0, 2 }, ring.values());
    try cache.reserveMapped(a, 4);
    var fail = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    const mapped = try cache.getMapped(fail.allocator(), &.{ 5, 0, 2 }, 3, 2);
    try std.testing.expectEqualSlices(u32, &.{ 10, 0, 4 }, mapped.values());
    const identity = try cache.getIdentity(fail.allocator(), 4, 2);
    try std.testing.expectEqualSlices(u32, &.{ 0, 2, 4, 6 }, identity.values());
    try std.testing.expectError(error.KvCapacityTooSmall, cache.getMapped(fail.allocator(), &.{ 0, 1, 2, 3, 4 }, 5, 2));
    try std.testing.expectError(error.KvCapacityTooSmall, cache.getMapped(fail.allocator(), &.{std.math.maxInt(u32)}, 1, 2));
    try std.testing.expectEqualSlices(u32, &.{ 0, 2, 4, 6 }, identity.values());
    const restored = try cache.get(a, 2, 2, 4, true);
    try std.testing.expectEqualSlices(u32, &.{ 0, 2, 0, 2 }, restored.values());
    try std.testing.expectEqual(@as(usize, 0), fail.allocations);
    var legacy = PageTokenOffsetCache{};
    defer legacy.deinit(a);
    const old = try legacy.get(a, 2, 2, 4, true);
    var allocation_failure = std.testing.FailingAllocator.init(a, .{ .fail_index = 0, .resize_fail_index = 0 });
    const more = try a.alloc(block.KvBlockId, legacy.offsets.capacity + 1);
    defer a.free(more);
    @memset(more, 0);
    try std.testing.expectError(error.OutOfMemory, legacy.getMapped(allocation_failure.allocator(), more, more.len, 2));
    try std.testing.expectEqualSlices(u32, &.{ 0, 2, 0, 2 }, old.values());
    try std.testing.expectEqual(@as(usize, 2), legacy.ring_page_count);
    try std.testing.expectEqual(@as(usize, 2), legacy.page_size_tokens);
}

test "prepared generated storage append authorizes front retirement before publication and skips ordinary tail hook" {
    const Probe = struct {
        calls: usize = 0,
        fn prepare(raw: *anyopaque, implementation: *const anyopaque, sequence: ?SequenceId, _: Cleanup) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (implementation != @as(*const anyopaque, @ptrCast(&table))) return error.ForeignMutationHook;
            try std.testing.expectEqual(@as(?SequenceId, 1), sequence);
            self.calls += 1;
            return error.FrontMutationRefused;
        }
        fn write(_: *anyopaque, _: KvSuffixWrite, _: DeviceKvRef, _: DeviceKvRef) !void {
            return error.UnexpectedNumericalWrite;
        }
        fn close(_: *anyopaque, _: std.mem.Allocator) void {}
        const table: DeviceWriteHook.VTable = .{ .prepareMutationWithCleanup = prepare, .writeLayerKvSuffix = write, .deinit = close };
    };
    const a = std.testing.allocator;
    var storage = try KvStorageRuntime.init(a, .{ .backend = .native, .dtype = .f32, .page_size_tokens = 4, .num_kv_heads = 1, .head_dim = 1, .sliding_window_size = 4 });
    defer storage.deinit();
    const sequence = try storage.attachSequence(storage.poolId());
    try storage.appendTokens(sequence, 1);
    var probe: Probe = .{};
    storage.setDeviceWriteHook(.{ .ctx = &probe, .vtable = &Probe.table });
    {
        var prepared = try storage.prepareGeneratedAppendWithCleanup(sequence, 1, 0, .{});
        defer prepared.abort();
        prepared.commit();
    }
    try std.testing.expectEqual(@as(usize, 0), probe.calls);
    try std.testing.expectEqual(@as(usize, 2), storage.tokenCount(sequence).?);
    try storage.appendTokens(sequence, 5);
    const before = try a.dupe(block.KvBlockId, (try storage.sequenceMut(sequence)).block_table.blocks.items);
    defer a.free(before);
    try std.testing.expectError(error.FrontMutationRefused, storage.prepareGeneratedAppendWithCleanup(sequence, 1, 0, .{}));
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
    try std.testing.expectEqual(@as(usize, 7), storage.tokenCount(sequence).?);
    try std.testing.expectEqualSlices(block.KvBlockId, before, (try storage.sequenceMut(sequence)).block_table.blocks.items);
}

test "checked sequence release preserves pages until the device owner accepts cleanup" {
    const Probe = struct {
        reject: bool = true,
        checked_calls: usize = 0,
        legacy_calls: usize = 0,

        fn write(_: *anyopaque, _: KvSuffixWrite, _: DeviceKvRef, _: DeviceKvRef) !void {
            return error.UnexpectedWrite;
        }
        fn prepare(_: *anyopaque, _: *const anyopaque, _: ?SequenceId, _: Cleanup) !void {
            return error.UnexpectedLegacyPreparation;
        }
        fn checked(raw: *anyopaque, sequence: SequenceId, current: Cleanup) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(sequence != 0);
            try std.testing.expect(current.outside_execution);
            self.checked_calls += 1;
            if (self.reject) return error.ReleaseDeclined;
        }
        fn release(raw: *anyopaque, _: SequenceId) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.legacy_calls += 1;
        }
        fn close(_: *anyopaque, _: std.mem.Allocator) void {}
        const table: DeviceWriteHook.VTable = .{
            .prepareMutationWithCleanup = prepare,
            .writeLayerKvSuffix = write,
            .releaseSequence = release,
            .releaseSequenceWithCleanup = checked,
            .deinit = close,
        };
    };
    var probe: Probe = .{};
    var storage = try KvStorageRuntime.init(std.testing.allocator, .{ .backend = .native, .dtype = .f32, .page_size_tokens = 4, .num_kv_heads = 1, .head_dim = 1 });
    defer storage.deinit();
    const sequence = try storage.attachSequence(storage.poolId());
    try storage.appendTokens(sequence, 3);
    storage.setDeviceWriteHook(.{ .ctx = &probe, .vtable = &Probe.table });
    const current: Cleanup = .{ .outside_execution = true };
    try std.testing.expectError(error.ReleaseDeclined, storage.releaseSequenceWithCleanup(sequence, current));
    try std.testing.expectEqual(@as(?usize, 3), storage.tokenCount(sequence));
    probe.reject = false;
    try storage.releaseSequenceWithCleanup(sequence, current);
    try std.testing.expectEqual(@as(?usize, null), storage.tokenCount(sequence));
    try std.testing.expectEqual(@as(usize, 2), probe.checked_calls);
    try std.testing.expectEqual(@as(usize, 0), probe.legacy_calls);
    const recycled = try storage.attachSequence(storage.poolId());
    try std.testing.expectEqual(sequence, recycled);
    try std.testing.expectEqual(@as(?usize, 0), storage.tokenCount(recycled));
    try storage.releaseSequenceWithCleanup(recycled, current);
    try std.testing.expectEqual(@as(usize, 3), probe.checked_calls);
    try std.testing.expectEqual(@as(usize, 0), probe.legacy_calls);
}

test "unpublished storage attachment abort skips hooks and full prefill publishes only after page commit" {
    const Fixture = struct {
        releases: usize = 0,
        fn write(_: *anyopaque, _: KvSuffixWrite, _: DeviceKvRef, _: DeviceKvRef) !void {
            return error.UnexpectedUnpublishedWrite;
        }
        fn release(raw: *anyopaque, _: SequenceId) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.releases += 1;
        }
        fn close(_: *anyopaque, _: std.mem.Allocator) void {}
        const hook: DeviceWriteHook.VTable = .{ .writeLayerKvSuffix = write, .releaseSequence = release, .deinit = close };
        fn check(a: std.mem.Allocator) !void {
            var probe: @This() = .{};
            var storage = try KvStorageRuntime.init(a, .{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_kv_heads = 1, .head_dim = 1, .sliding_window_size = 2 });
            defer storage.deinit();
            storage.setDeviceWriteHook(.{ .ctx = &probe, .vtable = &hook });
            var abandoned = try storage.prepareAttachment(storage.poolId());
            defer abandoned.abort();
            const id = abandoned.sequence_id;
            try std.testing.expect(storage.tokenCount(id) == null);
            try std.testing.expectError(error.InvalidSequenceId, storage.sequenceMut(id));
            {
                var pages = try abandoned.preparePrefillAppend(21, 0, .{});
                defer pages.abort();
                try std.testing.expectEqual(@as(usize, 21), pages.futureTokenCount());
                try std.testing.expect(storage.tokenCount(id) == null);
            }
            abandoned.abort();
            try std.testing.expectEqual(@as(usize, 0), probe.releases);
            var pending = try storage.prepareAttachment(storage.poolId());
            defer pending.abort();
            try std.testing.expectEqual(id, pending.sequence_id);
            var pages = try pending.preparePrefillAppend(3, 0, .{});
            defer pages.abort();
            pages.commit();
            const invisible_until_attachment_commit = storage.tokenCount(id) == null;
            pending.commit();
            try std.testing.expect(invisible_until_attachment_commit);
            // Window2 must not trim this original three-token prefill.
            try std.testing.expectEqual(@as(?usize, 3), storage.tokenCount(id));
            try std.testing.expectEqual(@as(usize, 0), probe.releases);
            try storage.releaseSequence(id);
            try std.testing.expectEqual(@as(usize, 1), probe.releases);
        }
    };
    try Fixture.check(std.testing.allocator);
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.check, .{});
}

test "prepared storage truncate notifies backend while old logical owner is coherent" {
    const Probe = struct {
        runtime: *KvStorageRuntime,
        sequence: SequenceId,
        prepares: usize = 0,
        truncates: usize = 0,
        refuse: bool = false,
        violation: bool = false,
        fn prepare(raw: *anyopaque, implementation: *const anyopaque, sequence: ?SequenceId, _: Cleanup) !void {
            if (implementation != @as(*const anyopaque, @ptrCast(&table))) return error.ForeignMutationHook;
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.prepares += 1;
            if (sequence != self.sequence or self.runtime.tokenCount(self.sequence) != 23) self.violation = true;
            if (self.refuse) return error.TruncateMutationRefused;
        }
        fn truncate(raw: *anyopaque, sequence: SequenceId, retained: usize) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.truncates += 1;
            if (sequence != self.sequence or retained != 1 or self.runtime.tokenCount(sequence) != 23) self.violation = true;
        }
        fn write(_: *anyopaque, _: KvSuffixWrite, _: DeviceKvRef, _: DeviceKvRef) !void {
            return error.UnexpectedNumericalWrite;
        }
        fn close(_: *anyopaque, _: std.mem.Allocator) void {}
        const table: DeviceWriteHook.VTable = .{ .prepareMutationWithCleanup = prepare, .truncateSequence = truncate, .writeLayerKvSuffix = write, .deinit = close };
    };
    const a = std.testing.allocator;
    var storage = try KvStorageRuntime.init(a, .{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_kv_heads = 1, .head_dim = 1 });
    defer storage.deinit();
    const sequence = try storage.attachSequence(storage.poolId());
    try storage.appendTokens(sequence, 23);
    var probe = Probe{ .runtime = &storage, .sequence = sequence };
    storage.setDeviceWriteHook(.{ .ctx = &probe, .vtable = &Probe.table });
    probe.refuse = true;
    try std.testing.expectError(error.TruncateMutationRefused, storage.prepareTruncateWithCleanup(sequence, 22, .{}));
    try std.testing.expectEqual(@as(?usize, 23), storage.tokenCount(sequence));
    probe.refuse = false;
    {
        var abandoned = try storage.prepareTruncateWithCleanup(sequence, 22, .{});
        defer abandoned.abort();
    }
    try std.testing.expectEqual(@as(usize, 0), probe.truncates);
    var prepared = try storage.prepareTruncateWithCleanup(sequence, 22, .{});
    defer prepared.abort();
    try std.testing.expectEqual(@as(?usize, 23), storage.tokenCount(sequence));
    prepared.commitBackend(); // still OLD coherent metadata at the endpoint
    const old_until_logical_commit = storage.tokenCount(sequence) == 23;
    prepared.commit(); // pure metadata publication; deferred cleanup follows
    try std.testing.expect(old_until_logical_commit);
    try std.testing.expectEqual(@as(?usize, 1), storage.tokenCount(sequence));
    try std.testing.expectEqual(@as(usize, 1), probe.truncates);
    try std.testing.expect(!probe.violation);
}
