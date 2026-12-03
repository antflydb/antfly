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
const context = @import("context.zig");
const driver = @import("driver.zig");

pub const max_packet_rows = @import("../kernel_geometry.zig").cuda_paged_decode_packet_rows;
pub const max_verified_pair_pages = 16;
pub const max_blocks = 4096;
// Native decoder KV pages contain 16 tokens. The packet bounds aggregate
// table ownership; individual request/context ceilings remain independent.
pub const max_native_context_tokens = max_blocks * 16;

// The checked-in packet artifact is PTX 9.0 (CUDA 13.0). Older drivers
// retain the ordinary CUDA attention path rather than attempting this ABI.
pub fn packetSupported(compute_major: i32, driver_version: i32) bool {
    return compute_major >= 8 and driver_version >= 13000;
}

/// Concrete geometry of the checked-in packet, shared by numerical dispatch
/// and graph preflight. Other shapes keep the ordinary attention route.
pub fn geometrySupported(heads: usize, kv_heads: usize, head_dim: usize) bool {
    return head_dim == 256 and ((heads == 8 and kv_heads == 2) or (heads == 16 and kv_heads == 4));
}

pub fn useChunk128(requested: ?bool, heads: usize) bool {
    return requested orelse (heads == 16);
}

/// The partial values and their softmax statistics have the same lifetime.
pub const ScratchLayout = struct {
    chunk128: bool,
    chunks: u32,
    output_elements: usize,
    statistics_offset: usize,
    bytes: usize,

    pub fn init(rows: usize, heads: usize, kv_heads: usize, dim: usize, tokens: usize, chunk128: bool) !ScratchLayout {
        return initPositions(rows, heads, kv_heads, dim, tokens, chunk128, 1);
    }

    pub fn initPair(rows: usize, heads: usize, kv_heads: usize, dim: usize, tokens: usize) !ScratchLayout {
        return initPositions(rows, heads, kv_heads, dim, tokens, false, 2);
    }

    fn initPositions(rows: usize, heads: usize, kv_heads: usize, dim: usize, tokens: usize, chunk128: bool, comptime positions: usize) !ScratchLayout {
        const min_rows: usize = if (positions == 1) 2 else 1;
        if (rows < min_rows or rows > max_packet_rows or !geometrySupported(heads, kv_heads, dim) or tokens < positions or tokens > std.math.maxInt(u32))
            return error.InvalidShape;
        const chunk_size: usize = if (chunk128) 128 else 32;
        const chunks = (tokens - 1) / chunk_size + 1;
        // The split kernel maps packet rows and context chunks to grid.y.
        if (chunks > 65535 / rows) return error.InvalidShape;
        const partial_rows = try std.math.mul(usize, rows * positions * heads, chunks);
        const bytes = try std.math.mul(usize, partial_rows, (dim + 2) * @sizeOf(f32));
        return .{
            .chunk128 = chunk128,
            .chunks = @intCast(chunks),
            .output_elements = rows * positions * heads * dim,
            .statistics_offset = partial_rows * dim * @sizeOf(f32),
            .bytes = bytes,
        };
    }
};

/// Split only the paged-attention operation. A single oversized row keeps
/// its existing scalar path. Avoid stranding a final row when it fits with
/// its neighbor in a second packet.
pub fn livePacketRows(block_counts: []const usize) usize {
    if (block_counts.len == 0) return 0;
    var used: usize = 0;
    var rows: usize = 0;
    for (block_counts[0..@min(max_packet_rows, block_counts.len)]) |blocks| {
        if (blocks == 0 or blocks > max_blocks - used) break;
        used += blocks;
        rows += 1;
    }
    if (rows > 2 and block_counts.len - rows == 1 and block_counts[rows] != 0 and
        block_counts[rows] <= max_blocks - block_counts[rows - 1]) return rows - 1;
    return @max(1, rows);
}

test "paged attention partitions on live blocks and keeps a viable last packet" {
    const full: [max_packet_rows]usize = @splat(max_blocks / max_packet_rows);
    try std.testing.expectEqual(max_packet_rows, livePacketRows(&full));
    const over: [max_packet_rows]usize = @splat(max_blocks / max_packet_rows + 1);
    try std.testing.expectEqual(@as(usize, 62), livePacketRows(&over));
    try std.testing.expectEqual(@as(usize, 2), livePacketRows(over[62..]));
    try std.testing.expectEqual(@as(usize, 1), livePacketRows(&.{ max_blocks + 1, 1 }));
    try std.testing.expectEqual(@as(usize, 2), livePacketRows(&.{ 1, max_blocks - 1, max_blocks }));
}

/// Every accepted row belongs to one of the existing two parameter-table
/// slots. Store a single split point; the second packet ends at cohort width.
pub const PacketRows = struct {
    first: usize,
    tail: usize,

    pub fn init(rows: usize, first: usize) error{InvalidShape}!PacketRows {
        if (first < 2 or first > max_packet_rows or first > rows) return error.InvalidShape;
        const tail = rows - first;
        if (tail == 1 or tail > max_packet_rows) return error.InvalidShape;
        return .{ .first = first, .tail = tail };
    }

    pub fn count(self: PacketRows) usize {
        return if (self.tail == 0) 1 else 2;
    }

    pub fn at(self: PacketRows, packet: usize) usize {
        std.debug.assert(packet < self.count());
        return if (packet == 0) self.first else self.tail;
    }
};

/// Counts name only the exact logical prefix through the agreed replay end.
pub fn graphPackets(ends: []const usize, page_size: usize, counts: []usize) ?PacketRows {
    if (ends.len < 2) return null;
    return planPackets(ends, page_size, counts);
}

/// A single verified page still supplies two causal query positions.
pub fn verifiedPairPackets(ends: []const usize, page_size: usize, counts: []usize) ?PacketRows {
    if (ends.len > max_verified_pair_pages) return null;
    return planPackets(ends, page_size, counts);
}

fn planPackets(ends: []const usize, page_size: usize, counts: []usize) ?PacketRows {
    if (page_size == 0 or ends.len == 0 or ends.len > 2 * max_packet_rows or counts.len != ends.len) return null;
    for (ends, counts) |end, *count| {
        if (end == 0 or end > max_native_context_tokens) return null;
        count.* = (end - 1) / page_size + 1;
        if (count.* > max_blocks) return null;
    }
    if (ends.len == 1) return .{ .first = 1, .tail = 0 };
    const plan = PacketRows.init(ends.len, livePacketRows(counts)) catch return null;
    if (plan.tail != 0 and livePacketRows(counts[plan.first..]) != plan.tail) return null;
    return plan;
}

test "verified pair packet admits one page through its declared KV extent" {
    var counts: [1]usize = undefined;
    const one = verifiedPairPackets(&.{4033}, 16, &counts).?;
    try std.testing.expectEqual(@as(usize, 1), one.count());
    try std.testing.expectEqual(@as(usize, 1), one.at(0));
    try std.testing.expectEqual(@as(usize, 253), counts[0]);
    try std.testing.expect(verifiedPairPackets(&.{0}, 16, &counts) == null);
    try std.testing.expect(verifiedPairPackets(&.{max_native_context_tokens + 1}, 16, &counts) == null);
    try std.testing.expect(graphPackets(&.{4033}, 16, &counts) == null);
}

test "captured packet checks a bounded prefix without enlarging its fixed block table" {
    var counts: [max_packet_rows]usize = undefined;
    const dense_requested: [22]usize = @splat(3072);
    const requested = graphPackets(&dense_requested, 16, counts[0..22]).?;
    try std.testing.expectEqualDeep(PacketRows{ .first = 20, .tail = 2 }, requested);
    const dense_horizon: [22]usize = @splat(511 + 128);
    try std.testing.expectEqual(@as(usize, 1), graphPackets(&dense_horizon, 16, counts[0..22]).?.count());
    for (counts[0..22]) |count| try std.testing.expectEqual(@as(usize, 40), count);
    const at_capacity: [max_packet_rows]usize = @splat(1024);
    try std.testing.expectEqual(@as(usize, 1), graphPackets(&at_capacity, 16, &counts).?.count());
    var over = at_capacity;
    over[0] += 1;
    try std.testing.expectEqualDeep(PacketRows{ .first = 62, .tail = 2 }, graphPackets(&over, 16, &counts).?);
    const dense: [16]usize = @splat(4029 + 128);
    try std.testing.expectEqualDeep(PacketRows{ .first = 14, .tail = 2 }, graphPackets(&dense, 16, counts[0..16]).?);
    const too_many: [32]usize = @splat(8192);
    try std.testing.expect(graphPackets(&too_many, 16, counts[0..32]) == null);
    try std.testing.expect(graphPackets(&.{ 65536, 16, 16 }, 16, counts[0..3]) == null);
}

/// Resolve packet scratch for the entire two-step graph before staging any
/// inputs. Both packets share one admitted scratch span.
pub const DecodeScratch = struct {
    pub const Geometry = struct { heads: usize, kv_heads: usize, dim: usize };

    geometry: Geometry,
    tokens: usize,
    full_rows: usize,
    full: ScratchLayout,
    tail_rows: usize,
    tail: ?ScratchLayout,

    pub fn init(rows: usize, tokens: usize, geometry: Geometry, chunk128: bool) !DecodeScratch {
        return initPackets(try PacketRows.init(rows, @min(rows, max_packet_rows)), tokens, geometry, chunk128);
    }

    pub fn initPackets(packets: PacketRows, tokens: usize, geometry: Geometry, chunk128: bool) !DecodeScratch {
        const full_rows = packets.first;
        const tail_rows = packets.tail;
        return .{
            .geometry = geometry,
            .tokens = tokens,
            .full_rows = full_rows,
            .full = try ScratchLayout.init(full_rows, geometry.heads, geometry.kv_heads, geometry.dim, tokens, chunk128),
            .tail_rows = tail_rows,
            .tail = if (tail_rows == 0) null else try ScratchLayout.init(tail_rows, geometry.heads, geometry.kv_heads, geometry.dim, tokens, chunk128),
        };
    }

    pub fn forPacket(self: DecodeScratch, rows: usize, tokens: usize, geometry: Geometry) !ScratchLayout {
        if (tokens > self.tokens or !std.meta.eql(geometry, self.geometry)) return error.InvalidExecutionPlan;
        if (rows == self.full_rows) return self.full;
        if (rows == self.tail_rows) return self.tail orelse error.InvalidExecutionPlan;
        return error.InvalidExecutionPlan;
    }
};

test "bounded CUDA decoder attention admits contexts above 1024 within its launch geometry" {
    try std.testing.expectEqual(@as(u32, 33), (try ScratchLayout.init(2, 8, 2, 256, 1025, false)).chunks);
    try std.testing.expectError(error.InvalidShape, ScratchLayout.init(64, 8, 2, 256, 32768, false));
    try std.testing.expectEqual(@as(u32, 256), (try ScratchLayout.init(64, 8, 2, 256, 32768, true)).chunks);
}

test "bounded CUDA decoder declares the full and tail paged attention scratch" {
    const geometry: DecodeScratch.Geometry = .{ .heads = 8, .kv_heads = 2, .dim = 256 };
    const plan = try DecodeScratch.init(67, 321, geometry, false);
    try std.testing.expectEqualDeep(try ScratchLayout.init(64, 8, 2, 256, 321, false), try plan.forPacket(64, 319, geometry));
    try std.testing.expectEqualDeep(try ScratchLayout.init(3, 8, 2, 256, 321, false), try plan.forPacket(3, 320, geometry));
    try std.testing.expectError(error.InvalidExecutionPlan, plan.forPacket(3, 322, geometry));
    try std.testing.expectError(error.InvalidExecutionPlan, plan.forPacket(2, 319, geometry));
    try std.testing.expectError(error.InvalidShape, DecodeScratch.init(65, 321, geometry, false));
}

test "LightOnOCR3 batched attention policy checks artifact support and preserves chunk override" {
    try std.testing.expect(!packetSupported(7, 13000));
    try std.testing.expect(!packetSupported(8, 12900));
    try std.testing.expect(packetSupported(8, 13000));
    try std.testing.expect(packetSupported(12, 13020));
    try std.testing.expect(!useChunk128(null, 8));
    try std.testing.expect(useChunk128(null, 16));
    try std.testing.expect(!useChunk128(false, 16));
    try std.testing.expect(useChunk128(true, 8));
}

pub const Page = extern struct {
    tokens: u32 = 0,
    query_position: u32 = 0,
    block_count: u32 = 0,
    block_offset: u32 = 0,
};
pub const PageTable = extern struct {
    pages: [max_packet_rows]Page,
    blocks: [max_blocks]u32,
};
comptime {
    if (@sizeOf(PageTable) != 17408) @compileError("attention device page table ABI changed");
}
const CombineParams = extern struct {
    out: driver.CUdeviceptr,
    partials: driver.CUdeviceptr,
    statistics: driver.CUdeviceptr,
    rows: u32,
    chunks: u32,
};
comptime {
    if (@sizeOf(CombineParams) != 32 or @offsetOf(CombineParams, "rows") != 24)
        @compileError("attention partial reduction ABI changed");
}

pub const Params = extern struct {
    q: driver.CUdeviceptr = 0,
    k: driver.CUdeviceptr = 0,
    v: driver.CUdeviceptr = 0,
    out: driver.CUdeviceptr = 0,
    partials: driver.CUdeviceptr = 0,
    statistics: driver.CUdeviceptr = 0,
    new_k: driver.CUdeviceptr = 0,
    new_v: driver.CUdeviceptr = 0,
    items: u32 = 0,
    heads: u32 = 0,
    kv_heads: u32 = 0,
    chunks: u32 = 0,
    page_size: u32 = 0,
    row_values: u32 = 0,
    capacity: u32 = 0,
    pages: [max_packet_rows]Page = @splat(.{}),
    blocks: [max_blocks]u32 = @splat(0),
    graph_progress: driver.CUdeviceptr = 0,
    graph_step: u32 = 0,
    page_table_offset: u32 = 0,

    /// Reserve a row in packet order. Oversized cohorts can be partitioned
    /// before copying any block IDs into a packet that cannot launch.
    pub fn reservePage(self: *Params, index: usize, tokens: usize, query: usize, block_count: usize) bool {
        if (self.items > self.pages.len or self.page_size == 0 or index >= self.items or index >= self.pages.len or block_count == 0 or
            tokens == 0 or tokens > std.math.maxInt(u32) or query >= tokens) return false;
        const capacity = std.math.mul(usize, block_count, self.page_size) catch return false;
        if (tokens > capacity or (index != 0 and self.pages[index - 1].block_count == 0)) return false;
        const offset: usize = if (index == 0) 0 else @as(usize, self.pages[index - 1].block_offset) + self.pages[index - 1].block_count;
        if (offset > max_blocks or block_count > max_blocks - offset) return false;
        self.pages[index] = .{ .tokens = @intCast(tokens), .query_position = @intCast(query), .block_count = @intCast(block_count), .block_offset = @intCast(offset) };
        return true;
    }

    pub fn appendPage(self: *Params, index: usize, tokens: usize, query: usize, ids: []const u32) bool {
        if (!self.reservePage(index, tokens, query, ids.len)) return false;
        @memcpy(self.blocks[self.pages[index].block_offset..][0..ids.len], ids);
        return true;
    }

    /// Validate each block once. Shared read-only blocks are legal, but each
    /// written suffix block must be absent from every other page table,
    /// including the slots reserved for graph replay.
    pub fn suffixWritesDisjoint(self: *const Params, capacity_tokens: usize) bool {
        return suffixesDisjoint(1, 1, @as(*const [1]Params, @ptrCast(self)), capacity_tokens);
    }

    pub fn blockIds(self: *const Params, page: Page) []const u32 {
        return self.blocks[page.block_offset..][0..page.block_count];
    }
};

/// Check all packets together before the first write. Each writable logical
/// block must be the sole occurrence of its physical ID, including within its
/// own table. A two-token suffix can straddle two independently owned blocks.
pub fn pairSuffixesDisjoint(packets: []const Params, capacity_tokens: usize) bool {
    return suffixesDisjoint(2, 2, packets, capacity_tokens);
}

fn suffixesDisjoint(comptime positions: usize, comptime max_packets: usize, packets: []const Params, capacity_tokens: usize) bool {
    if (packets.len == 0 or packets.len > max_packets) return false;
    const Index = struct {
        const slots = std.math.ceilPowerOfTwoAssert(usize, 2 * positions * max_packets * max_packet_rows);
        const shift: u5 = @intCast(32 - @as(usize, std.math.log2_int(usize, slots)));
        ids: [slots]u32 = undefined,
        // Packet ordinal and entry offset uniquely identify one logical block.
        owners: [slots]u16 = @splat(0),

        fn slot(self: *const @This(), id: u32) usize {
            var index: usize = (id *% @as(u32, 0x9e3779b9)) >> shift;
            while (self.owners[index] != 0 and self.ids[index] != id)
                index = (index + 1) & (slots - 1);
            return index;
        }
    };
    var tails: Index = .{};
    for (packets, 0..) |*packet, i| {
        if (packet.items < (if (positions == 1) @as(u32, 2) else 1) or packet.items > max_packet_rows or packet.page_size == 0) return false;
        var end: usize = 0;
        for (packet.pages[0..packet.items]) |page| {
            if (page.tokens < positions or page.block_offset != end or page.block_count > max_blocks - end) return false;
            end += page.block_count;
            const first = (page.tokens - positions) / packet.page_size;
            const last = (page.tokens - 1) / packet.page_size;
            if (last >= page.block_count) return false;
            for (first..last + 1) |block| {
                const offset = page.block_offset + block;
                const id = packet.blocks[offset];
                const slot = tails.slot(id);
                if (tails.owners[slot] != 0) return false;
                tails.ids[slot] = id;
                tails.owners[slot] = @intCast(1 + i * max_blocks + offset);
            }
        }
    }
    for (packets, 0..) |*packet, i| {
        const capacity_blocks = capacity_tokens / packet.page_size;
        const last = packet.pages[packet.items - 1];
        for (packet.blocks[0 .. last.block_offset + last.block_count], 0..) |id, offset| {
            if (id >= capacity_blocks) return false;
            const writer = tails.owners[tails.slot(id)];
            if (writer != 0 and writer != 1 + i * max_blocks + offset) return false;
        }
    }
    return true;
}

test "CUDA attention suffix validation allows shared reads and rejects aliased writes" {
    var packet: Params = .{ .items = 2, .page_size = 16 };
    try std.testing.expect(packet.appendPage(0, 17, 16, &.{ 0, 2, 4 }));
    try std.testing.expect(packet.appendPage(1, 17, 16, &.{ 0, 3, 5 }));
    try std.testing.expect(packet.suffixWritesDisjoint(96));
    try std.testing.expect(!packet.suffixWritesDisjoint(95));
    try std.testing.expect(packet.appendPage(1, 17, 16, &.{ 0, 2, 5 }));
    try std.testing.expect(!packet.suffixWritesDisjoint(96));
    try std.testing.expect(packet.appendPage(1, 17, 16, &.{ 0, 3, 2 }));
    try std.testing.expect(!packet.suffixWritesDisjoint(96));
}

comptime {
    if (2 * max_blocks > std.math.maxInt(u16)) @compileError("CUDA suffix owner index overflow");
    if (@sizeOf(Page) != 16 or @sizeOf(Params) != 17520 or @offsetOf(Params, "pages") != 92)
        @compileError("LightOn CUDA attention packet ABI changed");
}

// Native export names remain the compatibility ABI of the qualified PTX.
const catalog = @import("../../tile/cuda_standalone.zig");
const Program = @import("embedded_module.zig").EmbeddedModule(struct {
    pub const image = @import("embedded_module.zig").profile(catalog.paged_attention_bf16).image;
}, catalog.paged_attention_bf16_entries);

test "verified pair attention protects both writable blocks across packet boundaries" {
    var packets: [2]Params = @splat(.{ .items = 1, .page_size = 16 });
    try std.testing.expect(packets[0].appendPage(0, 17, 16, &.{ 1, 2 }));
    try std.testing.expect(packets[1].appendPage(0, 33, 32, &.{ 0, 3, 4 }));
    try std.testing.expect(pairSuffixesDisjoint(&packets, 80));
    try std.testing.expect(!pairSuffixesDisjoint(&packets, 79));
    for ([_]u32{ 1, 2 }) |shared| {
        try std.testing.expect(packets[1].appendPage(0, 33, 32, &.{ shared, 3, 4 }));
        try std.testing.expect(!pairSuffixesDisjoint(&packets, 80));
    }
}

pub const Module = struct {
    program: Program = .{},
    calls: usize = 0,
    suffix_write_calls: usize = 0,
    chunk128_calls: usize = 0,
    items: usize = 0,

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        self.program.deinitChecked(ctx) catch return;
        self.* = .{};
    }
    pub fn init(self: *Module, ctx: *context.CudaContext) !void {
        try self.program.init(ctx);
    }
    pub fn advanceGraph(self: *Module, ctx: *context.CudaContext, positions: driver.CUdeviceptr, progress: driver.CUdeviceptr, count: u32) !void {
        if (count == 0 or count > 384) return error.InvalidShape;
        var p = positions;
        var c = progress;
        var n = count;
        var args = [_]?*anyopaque{ &p, &c, &n };
        try self.program.launch(ctx, .advance_graph, 1, 1, 512, &args);
    }
    pub fn writeSuffix(self: *Module, ctx: *context.CudaContext, params: *Params) !void {
        var args = [_]?*anyopaque{@ptrCast(params)};
        try self.program.launch(ctx, .write_suffix, (params.row_values + 127) / 128, params.items, 128, &args);
        self.suffix_write_calls += 1;
    }
    /// Inputs and outputs are [item][2 consecutive positions][head][256].
    /// Page metadata names the second position of each independently owned row.
    pub fn writePairSuffix(self: *Module, ctx: *context.CudaContext, params: *Params) !void {
        var args = [_]?*anyopaque{@ptrCast(params)};
        try self.program.launch(ctx, .write_pair_suffix, (params.row_values + 127) / 128, params.items * 2, 128, &args);
        self.suffix_write_calls += 1;
    }

    pub fn runPair(self: *Module, ctx: *context.CudaContext, params: *Params) !void {
        var args = [_]?*anyopaque{@ptrCast(params)};
        try self.program.launch(ctx, .grouped_pair_chunks32_d256, params.kv_heads, params.items * params.chunks, 256, &args);
        try self.combine(ctx, params, 2 * params.items * params.heads);
        self.calls += 1;
        self.items += params.items;
    }

    fn combine(self: *Module, ctx: *context.CudaContext, params: *const Params, rows: u32) !void {
        var merge = CombineParams{ .out = params.out, .partials = params.partials, .statistics = params.statistics, .rows = rows, .chunks = params.chunks };
        var args = [_]?*anyopaque{@ptrCast(&merge)};
        try self.program.launch(ctx, .combine_partials, rows, 1, 128, &args);
    }

    pub fn run(self: *Module, ctx: *context.CudaContext, params: *Params, chunk128: bool) !void {
        var args = [_]?*anyopaque{@ptrCast(params)};
        // Long packets expose enough independent chunks to share each K/V read
        // across a group even when the fixed page table splits off a few rows.
        const sm121 = ctx.info.compute_major == 12 and ctx.info.compute_minor == 1;
        const grouped = (params.heads == 8 and !chunk128 and
            (params.items >= 8 or (sm121 and params.items >= 2 and params.chunks >= 128))) or
            (params.heads == 16 and chunk128 and
                (params.items >= 16 or (sm121 and params.items >= 8 and params.chunks >= 32)));
        const entry: Program.Entry = if (grouped)
            (if (chunk128) .grouped_chunks128_d128 else .grouped_chunks32_d128)
        else if (chunk128) .chunks128_d128 else .chunks_d128;
        try self.program.launch(ctx, entry, if (grouped) params.kv_heads else params.heads, params.items * params.chunks, 128, &args);
        try self.combine(ctx, params, params.items * params.heads);
        self.calls += 1;
        self.chunk128_calls += @intFromBool(chunk128);
        self.items += params.items;
    }
};

test "LightOnOCR3 CUDA attention packets snapshot independent full page tables" {
    var params = Params{ .items = 4, .page_size = 16 };
    var source: [1024]u32 = undefined;
    for (&source, 0..) |*value, i| value.* = @intCast(i * 3 + 1);
    try std.testing.expect(params.appendPage(0, 2697, 2696, source[0..169]));
    @memset(&source, 42);
    try std.testing.expect(params.appendPage(1, 8192, 8191, source[0..512]));
    try std.testing.expectEqual(@as(u32, 169), params.pages[1].block_offset);
    try std.testing.expectEqual(@as(u32, 1), params.blockIds(params.pages[0])[0]);
    try std.testing.expectEqual(@as(u32, 505), params.blockIds(params.pages[0])[168]);
    try std.testing.expectEqual(@as(u32, 42), params.blockIds(params.pages[1])[511]);
    try std.testing.expect(params.appendPage(2, 16384, 16383, &source));
    try std.testing.expect(params.appendPage(3, 16384, 16383, &source));
}

test "LightOnOCR3 CUDA attention packet capacity is aggregate and fails before mutation" {
    var params = Params{ .items = 4, .page_size = 16 };
    const ids: [max_blocks]u32 = @splat(7);
    try std.testing.expect(params.appendPage(0, 65536, 65535, &ids));
    try std.testing.expect(!params.appendPage(1, 1, 0, ids[0..1]));
    try std.testing.expectEqual(@as(u32, 0), params.pages[1].block_count);
    try std.testing.expect(!params.appendPage(4, 1, 0, ids[0..1]));
    try std.testing.expect(!params.appendPage(0, 0, 0, ids[0..1]));
    try std.testing.expect(!params.appendPage(0, 1, 1, ids[0..1]));
}

test "CUDA captured attention geometry matches the actual packet before any SDK access" {
    try std.testing.expect(geometrySupported(8, 2, 256));
    try std.testing.expect(geometrySupported(16, 4, 256));
    for ([_][3]usize{ .{ 2, 1, 32 }, .{ 8, 2, 128 }, .{ 16, 2, 256 }, .{ 8, 4, 256 }, .{ 0, 0, 0 } }) |shape|
        try std.testing.expect(!geometrySupported(shape[0], shape[1], shape[2]));
}
