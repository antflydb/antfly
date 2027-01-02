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

//! Immutable, mmap-friendly RaBitQ posting payload directory.
//!
//! The outer posting segment owns durability, checksum validation, and the
//! generation lease. This codec keeps the hot fixed-width arrays naturally
//! aligned and exposes borrowed slices, avoiding a second decoded heap copy
//! for every immutable posting visited by a query.

const std = @import("std");
const Crc32 = @import("antfly_hash").Crc32;
const proto = @import("antfly_vector").proto;
const hbc_runtime = @import("hbc_runtime.zig");
const subgroups = @import("posting_subgroups.zig");

pub const ReadHint = @import("mapped_checksum_read.zig").Hint;

const Allocator = std.mem.Allocator;
const magic: [4]u8 = "AFQD".*;
// V3 preserves omission of the unused L2 centroid-dot protobuf column. Search
// still borrows a zero-filled plane, but mutation patches require byte-exact
// reconstruction. Only the current, unreleased format is supported.
const version: u16 = 3;
// Byte 7 was zero in earlier v3 writers and is covered by the admission
// CRC. Older readers ignore it. A zero or unknown value proves nothing.
const all_rows_have_members: u8 = 1;
// HBC also writes internal routing rows without member IDs. In a mixed
// directory certify only the physical width of those rows. This constrains
// the possible layouts without making a claim about any specific leaf.
const canonical_routing_width: u8 = 2;

fn noteRoutingWidth(hint: *u8, dims: usize, width: usize) void {
    if (hint.* == 0) return;
    hint.* = if (width == std.math.divCeil(usize, dims, 64) catch unreachable) canonical_routing_width else 0;
}
const header_size: usize = 64;
const entry_header_size: usize = 32;
// The compact index is authenticated eagerly and remains resident. Keep the
// two serving costs here so routing can charge exactly the selected postings
// without touching one large payload page per leaf.
const index_entry_size: usize = 52;

/// A one-posting directory authenticates the final index entry against
/// its header. Only combine the current trailer and next header if their
/// pages touch. Both slices must belong to the same pinned segment.
pub fn adjacentMetadataPages(segment: []const u8, left: []const u8, right: []const u8, page: usize) []const u8 {
    if (left.len < header_size + index_entry_size or right.len < header_size + index_entry_size) return &.{};
    const base = @intFromPtr(segment.ptr);
    const a = @intFromPtr(left.ptr);
    const b = @intFromPtr(right.ptr);
    if (a < base or b < a or b - a < left.len or b - base > segment.len or right.len > segment.len - (b - base)) return &.{};
    const end = a + left.len;
    if ((end - 1) / page + 1 < b / page) return &.{};
    const start = std.mem.alignBackward(usize, end - index_entry_size, page);
    const limit = b + header_size;
    if (limit - start <= page) return &.{};
    return segment[@max(start, base) - base .. limit - base];
}

pub fn adviseMetadataPages(pages: []const u8) ReadHint {
    return @import("mapped_checksum_read.zig").advise(pages);
}
const entry_alignment: usize = 64;
const entry_flag_member_ids: u32 = 1 << 0;
const entry_flag_projection_plane: u32 = 1 << 1;
const entry_flag_residual_locations: u32 = 1 << 2;
const entry_flag_omitted_l2_centroid_dots: u32 = 1 << 3;
const entry_flag_subgroups: u32 = 1 << 4;
/// Extended (multi-bit) RaBitQ columns follow the centroid dots: u64 codes
/// (`exWordsPerRow` per row) then two f32 factors per row. The bit count is
/// the u32 at entry header offset 24. Builds that predate the flag reject
/// such entries instead of misreading them.
const entry_flag_ex_codes: u32 = 1 << 5;
const known_entry_flags: u32 = entry_flag_member_ids | entry_flag_projection_plane | entry_flag_residual_locations | entry_flag_omitted_l2_centroid_dots | entry_flag_subgroups | entry_flag_ex_codes;

/// Bytes of a set's extended columns (zero without them).
fn exColumnBytes(set: *const proto.RaBitQuantizedVectorSet) usize {
    if (!set.hasEx()) return 0;
    return set.ex_codes.len * @sizeOf(u64) + set.ex_factors.len * @sizeOf(f32);
}

/// One bounded leaf's permuted build columns. Authoritative float32 vectors
/// and residuals are not copied or moved by this serving-layout operation.
const ReorderedLeaf = struct {
    set: proto.RaBitQuantizedVectorSet,
    members: []u8,
    projections: []hbc_runtime.NativeProjectionBuildValue,
    plan_bytes: []u8,

    fn init(alloc: Allocator, set: *const proto.RaBitQuantizedVectorSet, members: []const u8, projections: []const hbc_runtime.NativeProjectionBuildValue, plan: subgroups.View) !ReorderedLeaf {
        try plan.validate();
        if (set.getCount() != plan.rows.len or set.centroid.len != plan.dims or members.len != plan.rows.len * 8 or
            (projections.len != 0 and projections.len != plan.rows.len)) return error.InvalidSubgroupPlan;
        var reordered = try reorderSet(alloc, set, plan.rows, false);
        errdefer reordered.deinit(alloc);
        const ids = try alloc.alloc(u8, members.len);
        errdefer alloc.free(ids);
        for (plan.rows, 0..) |original, serving| @memcpy(ids[serving * 8 ..][0..8], members[original * 8 ..][0..8]);
        const values = try alloc.alloc(hbc_runtime.NativeProjectionBuildValue, projections.len);
        errdefer alloc.free(values);
        if (projections.len != 0) for (plan.rows, 0..) |original, serving| {
            values[serving] = projections[original];
        };
        const encoded = try plan.encode(alloc);
        return .{ .set = reordered, .members = ids, .projections = values, .plan_bytes = encoded };
    }

    pub fn deinit(self: *ReorderedLeaf, alloc: Allocator) void {
        self.set.deinit(alloc);
        alloc.free(self.members);
        alloc.free(self.projections);
        alloc.free(self.plan_bytes);
    }
};

fn reorderSet(alloc: Allocator, source: *const proto.RaBitQuantizedVectorSet, rows: []const u32, inverse: bool) !proto.RaBitQuantizedVectorSet {
    const count = source.getCount();
    if (rows.len != count or source.codes.width <= 0 or source.codes.data.len != count * @as(usize, @intCast(source.codes.width)) or
        source.code_counts.len != count or source.centroid_distances.len != count or source.quantized_dot_products.len != count or
        (source.centroid_dot_products.len != 0 and source.centroid_dot_products.len != count)) return error.InvalidSubgroupPlan;
    var result = try source.clone(alloc);
    const width: usize = @intCast(source.codes.width);
    for (rows, 0..) |canonical, serving| {
        const src = if (inverse) serving else canonical;
        const dst = if (inverse) canonical else serving;
        @memcpy(result.codes.data[dst * width ..][0..width], source.codes.data[src * width ..][0..width]);
        result.code_counts[dst] = source.code_counts[src];
        result.centroid_distances[dst] = source.centroid_distances[src];
        result.quantized_dot_products[dst] = source.quantized_dot_products[src];
        if (source.centroid_dot_products.len != 0) result.centroid_dot_products[dst] = source.centroid_dot_products[src];
        if (source.hasEx()) {
            const ew = proto.RaBitQuantizedVectorSet.exWordsPerRow(source.centroid.len, source.ex_bits);
            @memcpy(result.ex_codes[dst * ew ..][0..ew], source.ex_codes[src * ew ..][0..ew]);
            result.ex_factors[dst * 2 ..][0..2].* = source.ex_factors[src * 2 ..][0..2].*;
        }
    }
    return result;
}

/// The candidate CRC covers every byte except the wide projection matrix.
/// Each projection row has its own authenticated CRC in the metadata columns.
/// This avoids faulting the matrix merely to begin a compact RaBitQ scan.
const ProjectionRange = struct {
    start: u64 = 0,
    len: u64 = 0,
    fn checksum(self: @This(), bytes: []const u8) !u32 {
        return self.checksumForRead(bytes, false);
    }
    fn checksumForRead(self: @This(), bytes: []const u8, mapped: bool) !u32 {
        const start = std.math.cast(usize, self.start) orelse return error.InvalidQuantizedDirectory;
        const len = std.math.cast(usize, self.len) orelse return error.InvalidQuantizedDirectory;
        if (start > bytes.len or len > bytes.len - start) return error.InvalidQuantizedDirectory;
        var crc = Crc32.init();
        for ([_][]const u8{ bytes[0..start], bytes[start + len ..] }) |region| {
            var hint: @import("mapped_checksum_read.zig").Hint = if (mapped) @import("mapped_checksum_read.zig").advise(region) else .{};
            defer hint.release();
            crc.update(region);
        }
        return crc.final();
    }
};

/// Conservative per-generation serving costs. These are authenticated in the
/// compact directory header, so restart can restore admission without touching
/// one payload page per leaf. Online overlays may only raise these values until
/// the next complete generation is published.
pub const AdmissionStats = struct {
    max_leaf_vectors: u64 = 0,
    max_unfiltered_scan_bytes: u64 = 0,
    max_filtered_scan_bytes: u64 = 0,

    pub fn merge(self: *AdmissionStats, other: AdmissionStats) void {
        self.max_leaf_vectors = @max(self.max_leaf_vectors, other.max_leaf_vectors);
        self.max_unfiltered_scan_bytes = @max(self.max_unfiltered_scan_bytes, other.max_unfiltered_scan_bytes);
        self.max_filtered_scan_bytes = @max(self.max_filtered_scan_bytes, other.max_filtered_scan_bytes);
    }

    pub fn observeFallbackLeaf(self: *AdmissionStats, count: usize, dims: usize) void {
        const vectors: u64 = @intCast(count);
        const scan_bytes = vectors *| @as(u64, @intCast(dims)) *| @sizeOf(f32);
        self.observeLeaf(count, .{ .unfiltered = scan_bytes, .filtered = scan_bytes });
    }

    pub fn observeLeaf(self: *AdmissionStats, count: u64, scan_bytes: ScanBytes) void {
        self.max_leaf_vectors = @max(self.max_leaf_vectors, @as(u64, @intCast(count)));
        self.max_unfiltered_scan_bytes = @max(self.max_unfiltered_scan_bytes, scan_bytes.unfiltered);
        self.max_filtered_scan_bytes = @max(self.max_filtered_scan_bytes, scan_bytes.filtered);
    }
};

pub const ScanBytes = struct {
    unfiltered: u64 = 0,
    filtered: u64 = 0,
};

fn leafScanBytes(
    count: usize,
    width: usize,
    dims: usize,
    has_members: bool,
    has_projections: bool,
) ScanBytes {
    if (!has_members) return .{};
    const vectors: u64 = @intCast(count);
    const quantized = vectors *| @as(u64, @intCast(width)) *| @sizeOf(u64);
    return .{
        .unfiltered = quantized,
        .filtered = if (has_projections)
            vectors *| @as(u64, @intCast(dims)) *| @sizeOf(f16)
        else
            quantized,
    };
}

fn encodeAdmissionStats(header: *[header_size]u8, stats: AdmissionStats) void {
    writeU64(header, 32, stats.max_leaf_vectors);
    writeU64(header, 40, stats.max_unfiltered_scan_bytes);
    writeU64(header, 48, stats.max_filtered_scan_bytes);
    writeU32(header, 56, Crc32.hash(header[0..56]));
    writeU32(header, 60, 0);
}

fn decodeAdmissionStats(data: []const u8) !AdmissionStats {
    if (data.len < header_size or readU32(data, 60) != 0 or
        readU32(data, 56) != Crc32.hash(data[0..56]))
    {
        return error.QuantizedDirectoryAdmissionChecksumMismatch;
    }
    return .{
        .max_leaf_vectors = readU64(data, 32),
        .max_unfiltered_scan_bytes = readU64(data, 40),
        .max_filtered_scan_bytes = readU64(data, 48),
    };
}

fn appendZeros(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), count: usize) !void {
    try out.appendNTimes(alloc, 0, count);
}

fn alignOutput(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), alignment: usize) !void {
    const aligned = std.mem.alignForward(usize, out.items.len, alignment);
    try appendZeros(alloc, out, aligned - out.items.len);
}

fn appendU32(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u32) !void {
    var bytes: [4]u8 = undefined;
    std.mem.writeInt(u32, &bytes, value, .little);
    try out.appendSlice(alloc, &bytes);
}

fn appendU64(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u64) !void {
    var bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &bytes, value, .little);
    try out.appendSlice(alloc, &bytes);
}

fn writeU16(bytes: []u8, offset: usize, value: u16) void {
    std.mem.writeInt(u16, bytes[offset..][0..2], value, .little);
}

fn writeU32(bytes: []u8, offset: usize, value: u32) void {
    std.mem.writeInt(u32, bytes[offset..][0..4], value, .little);
}

fn writeU64(bytes: []u8, offset: usize, value: u64) void {
    std.mem.writeInt(u64, bytes[offset..][0..8], value, .little);
}

fn writeF32(bytes: []u8, offset: usize, value: f32) void {
    writeU32(bytes, offset, @bitCast(value));
}

fn readU16(bytes: []const u8, offset: usize) u16 {
    return std.mem.readInt(u16, bytes[offset..][0..2], .little);
}

fn readU32(bytes: []const u8, offset: usize) u32 {
    return std.mem.readInt(u32, bytes[offset..][0..4], .little);
}

fn readU64(bytes: []const u8, offset: usize) u64 {
    return std.mem.readInt(u64, bytes[offset..][0..8], .little);
}

fn readF32(bytes: []const u8, offset: usize) f32 {
    return @bitCast(readU32(bytes, offset));
}

pub const Writer = struct {
    alloc: Allocator,
    dims: usize,
    metric: u8,
    out: std.ArrayListUnmanaged(u8) = .empty,
    posting_ids: std.ArrayListUnmanaged(u64) = .empty,
    offsets: std.ArrayListUnmanaged(u64) = .empty,
    projection_ranges: std.ArrayListUnmanaged(ProjectionRange) = .empty,
    scan_bytes: std.ArrayListUnmanaged(ScanBytes) = .empty,
    admission_stats: AdmissionStats = .{},
    membership_hint: u8 = all_rows_have_members,
    finished: bool = false,

    pub fn init(alloc: Allocator, dims: usize, metric: u8) !Writer {
        if (dims == 0 or dims > std.math.maxInt(u32)) return error.InvalidQuantizedDirectoryConfig;
        var self: Writer = .{ .alloc = alloc, .dims = dims, .metric = metric };
        errdefer self.deinit();
        try appendZeros(alloc, &self.out, header_size);
        return self;
    }

    pub fn deinit(self: *Writer) void {
        self.out.deinit(self.alloc);
        self.posting_ids.deinit(self.alloc);
        self.offsets.deinit(self.alloc);
        self.projection_ranges.deinit(self.alloc);
        self.scan_bytes.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn append(self: *Writer, posting_id: u64, set: *const proto.RaBitQuantizedVectorSet) !void {
        return self.appendWithMemberBytes(posting_id, set, &.{});
    }

    /// Appends the leaf membership beside its fixed-width RaBitQ planes. The
    /// packed HBC node already encodes IDs as little-endian u64 values, so the
    /// checkpoint flattener can copy those bytes without allocating a second
    /// corpus-sized ID array. Internal postings pass an empty slice.
    pub fn appendWithMemberBytes(
        self: *Writer,
        posting_id: u64,
        set: *const proto.RaBitQuantizedVectorSet,
        member_id_bytes: []const u8,
    ) !void {
        return self.appendWithLeafPlanes(posting_id, set, member_id_bytes, &.{});
    }

    pub fn appendWithLeafPlanes(
        self: *Writer,
        posting_id: u64,
        set: *const proto.RaBitQuantizedVectorSet,
        member_id_bytes: []const u8,
        projections: []const hbc_runtime.NativeProjectionBuildValue,
    ) !void {
        return self.appendLeaf(posting_id, set, member_id_bytes, projections, &.{});
    }

    pub fn appendWithSubgroups(self: *Writer, posting_id: u64, set: *const proto.RaBitQuantizedVectorSet, member_id_bytes: []const u8, projections: []const hbc_runtime.NativeProjectionBuildValue, plan: subgroups.View) !void {
        var leaf = try ReorderedLeaf.init(self.alloc, set, member_id_bytes, projections, plan);
        defer leaf.deinit(self.alloc);
        try self.appendLeaf(posting_id, &leaf.set, leaf.members, leaf.projections, leaf.plan_bytes);
    }

    fn appendLeaf(self: *Writer, posting_id: u64, set: *const proto.RaBitQuantizedVectorSet, member_id_bytes: []const u8, projections: []const hbc_runtime.NativeProjectionBuildValue, subgroup_bytes: []const u8) !void {
        if (self.finished) return error.QuantizedDirectoryWriterFinished;
        if (posting_id == 0 or set.centroid.len != self.dims) return error.InvalidQuantizedDirectoryEntry;
        const count = set.getCount();
        const width = std.math.cast(usize, set.codes.width) orelse return error.InvalidQuantizedDirectoryEntry;
        const encoded_count = std.math.cast(i64, count) orelse return error.InvalidQuantizedDirectoryEntry;
        const code_values = std.math.mul(usize, count, width) catch return error.InvalidQuantizedDirectoryEntry;
        const scalar_bytes = std.math.mul(usize, count, @sizeOf(f32)) catch return error.InvalidQuantizedDirectoryEntry;
        const omitted_l2_centroid_dots = self.metric == 0 and set.centroid_dot_products.len == 0;
        const member_bytes_expected = std.math.mul(usize, count, @sizeOf(u64)) catch
            return error.InvalidQuantizedDirectoryEntry;
        if (count == 0 or width == 0 or
            set.codes.count != encoded_count or
            set.codes.data.len != code_values or
            set.code_counts.len != count or
            set.centroid_distances.len != count or
            set.quantized_dot_products.len != count or
            (set.centroid_dot_products.len != count and !omitted_l2_centroid_dots) or
            (member_id_bytes.len != 0 and member_id_bytes.len != member_bytes_expected) or
            (projections.len != 0 and (projections.len != count or member_id_bytes.len == 0)))
        {
            return error.InvalidQuantizedDirectoryEntry;
        }
        if (projections.len != 0) {
            const projection_bytes = std.math.mul(usize, self.dims, @sizeOf(f16)) catch
                return error.InvalidQuantizedDirectoryEntry;
            for (projections) |projection| {
                if (projection.bytes.len != projection_bytes or
                    !std.math.isFinite(projection.scale) or projection.scale <= 0 or
                    !std.math.isFinite(projection.error_norm) or projection.error_norm < 0 or
                    !std.math.isFinite(projection.decoded_norm_lower_bound) or projection.decoded_norm_lower_bound < 0)
                {
                    return error.InvalidQuantizedDirectoryEntry;
                }
            }
            const has_locations = projections[0].residual_location != null;
            for (projections) |projection| {
                if ((projection.residual_location != null) != has_locations)
                    return error.InvalidQuantizedDirectoryEntry;
                if (projection.residual_location) |location| {
                    if (location.reader_generation == 0 or location.residual_len == 0)
                        return error.InvalidQuantizedDirectoryEntry;
                }
            }
        }
        if (self.posting_ids.getLastOrNull()) |previous| {
            if (posting_id <= previous) return error.UnsortedQuantizedDirectory;
        }

        if (set.ex_bits != 0 and !set.hasEx()) return error.InvalidQuantizedDirectoryEntry;
        if (member_id_bytes.len == 0) noteRoutingWidth(&self.membership_hint, self.dims, width);
        var serving_bytes = leafScanBytes(
            count,
            width,
            self.dims,
            member_id_bytes.len != 0,
            projections.len != 0,
        );
        serving_bytes.unfiltered +|= subgroup_bytes.len + exColumnBytes(set);
        serving_bytes.filtered +|= subgroup_bytes.len + exColumnBytes(set);
        if (member_id_bytes.len != 0) {
            const vectors: u64 = @intCast(count);
            self.admission_stats.merge(.{
                .max_leaf_vectors = vectors,
                .max_unfiltered_scan_bytes = serving_bytes.unfiltered,
                .max_filtered_scan_bytes = serving_bytes.filtered,
            });
        }

        try alignOutput(self.alloc, &self.out, entry_alignment);
        const entry_offset = self.out.items.len;
        try self.posting_ids.append(self.alloc, posting_id);
        errdefer _ = self.posting_ids.pop();
        try self.offsets.append(self.alloc, @intCast(entry_offset));
        errdefer _ = self.offsets.pop();
        try self.scan_bytes.append(self.alloc, serving_bytes);
        errdefer _ = self.scan_bytes.pop();
        try self.projection_ranges.append(self.alloc, .{});
        errdefer _ = self.projection_ranges.pop();
        try appendZeros(self.alloc, &self.out, entry_header_size);
        writeU64(self.out.items, entry_offset, posting_id);
        writeU32(self.out.items, entry_offset + 8, @intCast(count));
        writeU32(self.out.items, entry_offset + 12, @intCast(width));
        writeF32(self.out.items, entry_offset + 16, set.centroid_norm);
        var flags: u32 = 0;
        if (subgroup_bytes.len != 0) flags |= entry_flag_subgroups;
        if (omitted_l2_centroid_dots) flags |= entry_flag_omitted_l2_centroid_dots;
        if (set.hasEx()) {
            flags |= entry_flag_ex_codes;
            writeU32(self.out.items, entry_offset + 24, set.ex_bits);
        }
        if (member_id_bytes.len != 0) {
            flags |= entry_flag_member_ids;
            try self.out.appendSlice(self.alloc, member_id_bytes);
        }
        if (projections.len != 0) {
            flags |= entry_flag_projection_plane;
            if (projections[0].residual_location != null) flags |= entry_flag_residual_locations;
        }
        writeU32(self.out.items, entry_offset + 20, flags);
        try self.out.appendSlice(self.alloc, std.mem.sliceAsBytes(set.centroid));
        try alignOutput(self.alloc, &self.out, @alignOf(u64));
        try self.out.appendSlice(self.alloc, std.mem.sliceAsBytes(set.codes.data));
        try self.out.appendSlice(self.alloc, std.mem.sliceAsBytes(set.code_counts));
        try self.out.appendSlice(self.alloc, std.mem.sliceAsBytes(set.centroid_distances));
        try self.out.appendSlice(self.alloc, std.mem.sliceAsBytes(set.quantized_dot_products));
        if (omitted_l2_centroid_dots)
            try appendZeros(self.alloc, &self.out, scalar_bytes)
        else
            try self.out.appendSlice(self.alloc, std.mem.sliceAsBytes(set.centroid_dot_products));
        if (set.hasEx()) {
            try alignOutput(self.alloc, &self.out, @alignOf(u64));
            try self.out.appendSlice(self.alloc, std.mem.sliceAsBytes(set.ex_codes));
            try self.out.appendSlice(self.alloc, std.mem.sliceAsBytes(set.ex_factors));
        }
        if (projections.len != 0) {
            // Keep each column contiguous: a leaf scan streams the f16 matrix,
            // while boundary math reads the much smaller metadata columns.
            try alignOutput(self.alloc, &self.out, @alignOf(f16));
            self.projection_ranges.items[self.projection_ranges.items.len - 1] = .{
                .start = @intCast(self.out.items.len - entry_offset),
                .len = @intCast(projections.len * self.dims * @sizeOf(f16)),
            };
            for (projections) |projection| try self.out.appendSlice(self.alloc, projection.bytes);
            try alignOutput(self.alloc, &self.out, @alignOf(f32));
            for (projections) |projection| try self.out.appendSlice(self.alloc, std.mem.asBytes(&projection.scale));
            for (projections) |projection| try self.out.appendSlice(self.alloc, std.mem.asBytes(&projection.error_norm));
            for (projections) |projection| try self.out.appendSlice(self.alloc, std.mem.asBytes(&projection.decoded_norm_lower_bound));
            for (projections) |projection| try self.out.appendSlice(self.alloc, std.mem.asBytes(&projection.checksum));
            if (projections[0].residual_location != null) {
                // Persist explicit columns so the record has no ABI padding
                // and every mmap view retains natural alignment.
                try alignOutput(self.alloc, &self.out, @alignOf(u64));
                for (projections) |projection| try appendU64(self.alloc, &self.out, projection.residual_location.?.reader_generation);
                try alignOutput(self.alloc, &self.out, @alignOf(u32));
                for (projections) |projection| try appendU32(self.alloc, &self.out, projection.residual_location.?.reader_shard_id);
                try alignOutput(self.alloc, &self.out, @alignOf(u64));
                for (projections) |projection| try appendU64(self.alloc, &self.out, projection.residual_location.?.revision);
                for (projections) |projection| try appendU64(self.alloc, &self.out, projection.residual_location.?.residual_offset);
                try alignOutput(self.alloc, &self.out, @alignOf(u32));
                for (projections) |projection| try appendU32(self.alloc, &self.out, projection.residual_location.?.residual_len);
                for (projections) |projection| try appendU32(self.alloc, &self.out, projection.residual_location.?.residual_checksum);
            }
        }
        if (subgroup_bytes.len != 0) {
            try alignOutput(self.alloc, &self.out, 4);
            try self.out.appendSlice(self.alloc, subgroup_bytes);
        }
    }

    pub fn observeFallbackLeaf(self: *Writer, count: usize) void {
        self.admission_stats.observeFallbackLeaf(count, self.dims);
    }

    pub fn build(self: *Writer) ![]u8 {
        if (self.finished) return error.QuantizedDirectoryWriterFinished;
        self.finished = true;
        try alignOutput(self.alloc, &self.out, entry_alignment);
        const index_offset = self.out.items.len;
        for (self.posting_ids.items, self.offsets.items, self.scan_bytes.items, 0..) |posting_id, offset, serving_bytes, index| {
            const end = if (index + 1 < self.offsets.items.len) self.offsets.items[index + 1] else @as(u64, @intCast(index_offset));
            const start_usize: usize = @intCast(offset);
            const end_usize: usize = @intCast(end);
            const start = self.out.items.len;
            try appendZeros(self.alloc, &self.out, index_entry_size);
            writeU64(self.out.items, start, posting_id);
            writeU64(self.out.items, start + 8, offset);
            const range = self.projection_ranges.items[index];
            writeU32(self.out.items, start + 16, try range.checksum(self.out.items[start_usize..end_usize]));
            writeU64(self.out.items, start + 20, serving_bytes.unfiltered);
            writeU64(self.out.items, start + 28, serving_bytes.filtered);
            writeU64(self.out.items, start + 36, range.start);
            writeU64(self.out.items, start + 44, range.len);
        }
        @memcpy(self.out.items[0..4], &magic);
        writeU16(self.out.items, 4, version);
        self.out.items[6] = self.metric;
        if (self.posting_ids.items.len != 0) self.out.items[7] = self.membership_hint;
        writeU32(self.out.items, 8, @intCast(self.dims));
        writeU32(self.out.items, 12, Crc32.hash(self.out.items[index_offset..]));
        writeU64(self.out.items, 16, @intCast(self.posting_ids.items.len));
        writeU64(self.out.items, 24, @intCast(index_offset));
        encodeAdmissionStats(self.out.items[0..header_size], self.admission_stats);
        const owned = try self.out.toOwnedSlice(self.alloc);
        self.out = .empty;
        return owned;
    }
};

/// File-backed counterpart to `Writer`. Leaf payloads are emitted directly
/// into an enclosing atomic sink while only the compact posting index remains
/// resident. Offsets are relative to this nested container, allowing it to be
/// embedded in a posting segment without a corpus-sized intermediate slice.
pub const StreamingWriter = struct {
    alloc: Allocator,
    dims: usize,
    metric: u8,
    base_offset: usize,
    posting_ids: std.ArrayListUnmanaged(u64) = .empty,
    offsets: std.ArrayListUnmanaged(u64) = .empty,
    projection_ranges: std.ArrayListUnmanaged(ProjectionRange) = .empty,
    checksums: std.ArrayListUnmanaged(u32) = .empty,
    scan_bytes: std.ArrayListUnmanaged(ScanBytes) = .empty,
    admission_stats: AdmissionStats = .{},
    membership_hint: u8 = all_rows_have_members,
    active_crc: ?Crc32 = null,
    finished: bool = false,

    pub const Finish = struct {
        offset: usize,
        len: usize,
        /// Nested admission validates the header/index and lazily checks every
        /// leaf. The outer container therefore intentionally omits a second
        /// full-payload checksum that would reread the entire staged file.
        outer_checksum: u32 = 0,
    };

    pub fn init(alloc: Allocator, sink: anytype, dims: usize, metric: u8) !StreamingWriter {
        if (dims == 0 or dims > std.math.maxInt(u32)) return error.InvalidQuantizedDirectoryConfig;
        const base_offset = sink.len();
        var zeros: [header_size]u8 = @splat(0);
        try sink.appendSlice(&zeros);
        return .{
            .alloc = alloc,
            .dims = dims,
            .metric = metric,
            .base_offset = base_offset,
        };
    }

    pub fn deinit(self: *StreamingWriter) void {
        self.posting_ids.deinit(self.alloc);
        self.offsets.deinit(self.alloc);
        self.projection_ranges.deinit(self.alloc);
        self.checksums.deinit(self.alloc);
        self.scan_bytes.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn appendWithLeafPlanes(
        self: *StreamingWriter,
        sink: anytype,
        posting_id: u64,
        set: *const proto.RaBitQuantizedVectorSet,
        member_id_bytes: []const u8,
        projections: []const hbc_runtime.NativeProjectionBuildValue,
    ) !void {
        return self.appendLeaf(sink, posting_id, set, member_id_bytes, projections, &.{});
    }

    pub fn appendWithSubgroups(self: *StreamingWriter, sink: anytype, posting_id: u64, set: *const proto.RaBitQuantizedVectorSet, member_id_bytes: []const u8, projections: []const hbc_runtime.NativeProjectionBuildValue, plan: subgroups.View) !void {
        var leaf = try ReorderedLeaf.init(self.alloc, set, member_id_bytes, projections, plan);
        defer leaf.deinit(self.alloc);
        try self.appendLeaf(sink, posting_id, &leaf.set, leaf.members, leaf.projections, leaf.plan_bytes);
    }

    /// Carry a verified standalone leaf into a new directory without decoding
    /// protobuf columns, undoing its permutation, or rebuilding projections.
    /// This reuses encoding, not physical disk extents. Wide projection planes
    /// and their generation-specific residual locators are deliberately barred.
    pub fn appendOwnedNoCopyEntry(self: *StreamingWriter, sink: anytype, posting_id: u64, source: *const VerifiedReader.OwnedView) !usize {
        if (self.finished) return error.QuantizedDirectoryWriterFinished;
        const reader = try Reader.init(source.encoded);
        if (reader.dims != self.dims or reader.metric != self.metric or reader.posting_count != 1 or
            reader.indexId(0) != posting_id or source.view.projections != null or source.view.member_ids.len == 0)
            return error.InvalidQuantizedDirectoryEntry;
        if (self.posting_ids.getLastOrNull()) |previous| if (posting_id <= previous) return error.UnsortedQuantizedDirectory;
        const bytes = source.encoded[reader.indexOffset(0)..reader.index_offset];
        if (reader.projectionRange(0).len != 0 or Crc32.hash(bytes) != reader.indexChecksum(0))
            return error.QuantizedDirectoryChecksumMismatch;
        if (bytes.len < entry_header_size or readU32(bytes, 20) & entry_flag_member_ids == 0)
            return error.InvalidQuantizedDirectoryEntry;
        const cost = reader.indexScanBytes(0);
        try self.scan_bytes.append(self.alloc, cost);
        errdefer _ = self.scan_bytes.pop();
        try self.beginEntry(sink, posting_id);
        try self.projection_ranges.append(self.alloc, .{});
        try self.appendEntryBytes(sink, bytes);
        self.admission_stats.observeLeaf(source.view.count, cost);
        return bytes.len;
    }

    fn appendLeaf(self: *StreamingWriter, sink: anytype, posting_id: u64, set: *const proto.RaBitQuantizedVectorSet, member_id_bytes: []const u8, projections: []const hbc_runtime.NativeProjectionBuildValue, subgroup_bytes: []const u8) !void {
        if (self.finished) return error.QuantizedDirectoryWriterFinished;
        if (posting_id == 0 or set.centroid.len != self.dims) return error.InvalidQuantizedDirectoryEntry;
        const count = set.getCount();
        const width = std.math.cast(usize, set.codes.width) orelse return error.InvalidQuantizedDirectoryEntry;
        const encoded_count = std.math.cast(i64, count) orelse return error.InvalidQuantizedDirectoryEntry;
        const code_values = std.math.mul(usize, count, width) catch return error.InvalidQuantizedDirectoryEntry;
        const scalar_bytes = std.math.mul(usize, count, @sizeOf(f32)) catch return error.InvalidQuantizedDirectoryEntry;
        const omitted_l2_centroid_dots = self.metric == 0 and set.centroid_dot_products.len == 0;
        const member_bytes_expected = std.math.mul(usize, count, @sizeOf(u64)) catch
            return error.InvalidQuantizedDirectoryEntry;
        if (count == 0 or width == 0 or
            set.codes.count != encoded_count or
            set.codes.data.len != code_values or
            set.code_counts.len != count or
            set.centroid_distances.len != count or
            set.quantized_dot_products.len != count or
            (set.centroid_dot_products.len != count and !omitted_l2_centroid_dots) or
            (member_id_bytes.len != 0 and member_id_bytes.len != member_bytes_expected) or
            (projections.len != 0 and (projections.len != count or member_id_bytes.len == 0)))
        {
            return error.InvalidQuantizedDirectoryEntry;
        }
        if (projections.len != 0) {
            const projection_bytes = std.math.mul(usize, self.dims, @sizeOf(f16)) catch
                return error.InvalidQuantizedDirectoryEntry;
            for (projections) |projection| {
                if (projection.bytes.len != projection_bytes or
                    !std.math.isFinite(projection.scale) or projection.scale <= 0 or
                    !std.math.isFinite(projection.error_norm) or projection.error_norm < 0 or
                    !std.math.isFinite(projection.decoded_norm_lower_bound) or projection.decoded_norm_lower_bound < 0)
                {
                    return error.InvalidQuantizedDirectoryEntry;
                }
            }
            const has_locations = projections[0].residual_location != null;
            for (projections) |projection| {
                if ((projection.residual_location != null) != has_locations)
                    return error.InvalidQuantizedDirectoryEntry;
                if (projection.residual_location) |location| {
                    if (location.reader_generation == 0 or location.residual_len == 0)
                        return error.InvalidQuantizedDirectoryEntry;
                }
            }
        }
        if (self.posting_ids.getLastOrNull()) |previous| {
            if (posting_id <= previous) return error.UnsortedQuantizedDirectory;
        }

        if (set.ex_bits != 0 and !set.hasEx()) return error.InvalidQuantizedDirectoryEntry;
        if (member_id_bytes.len == 0) noteRoutingWidth(&self.membership_hint, self.dims, width);
        var serving_bytes = leafScanBytes(
            count,
            width,
            self.dims,
            member_id_bytes.len != 0,
            projections.len != 0,
        );
        serving_bytes.unfiltered +|= subgroup_bytes.len + exColumnBytes(set);
        serving_bytes.filtered +|= subgroup_bytes.len + exColumnBytes(set);
        if (member_id_bytes.len != 0) {
            const vectors: u64 = @intCast(count);
            self.admission_stats.merge(.{
                .max_leaf_vectors = vectors,
                .max_unfiltered_scan_bytes = serving_bytes.unfiltered,
                .max_filtered_scan_bytes = serving_bytes.filtered,
            });
        }

        try self.scan_bytes.append(self.alloc, serving_bytes);
        errdefer _ = self.scan_bytes.pop();
        try self.beginEntry(sink, posting_id);
        var header: [entry_header_size]u8 = @splat(0);
        writeU64(&header, 0, posting_id);
        writeU32(&header, 8, @intCast(count));
        writeU32(&header, 12, @intCast(width));
        writeF32(&header, 16, set.centroid_norm);
        var flags: u32 = 0;
        if (subgroup_bytes.len != 0) flags |= entry_flag_subgroups;
        if (omitted_l2_centroid_dots) flags |= entry_flag_omitted_l2_centroid_dots;
        if (set.hasEx()) {
            flags |= entry_flag_ex_codes;
            writeU32(&header, 24, set.ex_bits);
        }
        if (member_id_bytes.len != 0) flags |= entry_flag_member_ids;
        if (projections.len != 0) {
            flags |= entry_flag_projection_plane;
            if (projections[0].residual_location != null) flags |= entry_flag_residual_locations;
        }
        writeU32(&header, 20, flags);
        try self.appendEntryBytes(sink, &header);
        if (member_id_bytes.len != 0) try self.appendEntryBytes(sink, member_id_bytes);
        try self.appendEntryBytes(sink, std.mem.sliceAsBytes(set.centroid));
        try self.alignEntry(sink, @alignOf(u64));
        try self.appendEntryBytes(sink, std.mem.sliceAsBytes(set.codes.data));
        try self.appendEntryBytes(sink, std.mem.sliceAsBytes(set.code_counts));
        try self.appendEntryBytes(sink, std.mem.sliceAsBytes(set.centroid_distances));
        try self.appendEntryBytes(sink, std.mem.sliceAsBytes(set.quantized_dot_products));
        if (omitted_l2_centroid_dots)
            try self.appendEntryZeros(sink, scalar_bytes)
        else
            try self.appendEntryBytes(sink, std.mem.sliceAsBytes(set.centroid_dot_products));
        if (set.hasEx()) {
            try self.alignEntry(sink, @alignOf(u64));
            try self.appendEntryBytes(sink, std.mem.sliceAsBytes(set.ex_codes));
            try self.appendEntryBytes(sink, std.mem.sliceAsBytes(set.ex_factors));
        }
        if (projections.len != 0) {
            try self.alignEntry(sink, @alignOf(f16));
            try self.projection_ranges.append(self.alloc, .{
                .start = @intCast(sink.len() - self.base_offset - self.offsets.items[self.offsets.items.len - 1]),
                .len = @intCast(projections.len * self.dims * @sizeOf(f16)),
            });
            // The compact checksum excludes only these independently checked
            // rows. Projection metadata and locations remain covered below.
            for (projections) |projection| try sink.appendSlice(projection.bytes);
            try self.alignEntry(sink, @alignOf(f32));
            for (projections) |projection| try self.appendEntryBytes(sink, std.mem.asBytes(&projection.scale));
            for (projections) |projection| try self.appendEntryBytes(sink, std.mem.asBytes(&projection.error_norm));
            for (projections) |projection| try self.appendEntryBytes(sink, std.mem.asBytes(&projection.decoded_norm_lower_bound));
            for (projections) |projection| try self.appendEntryBytes(sink, std.mem.asBytes(&projection.checksum));
            if (projections[0].residual_location != null) {
                try self.alignEntry(sink, @alignOf(u64));
                for (projections) |projection| try self.appendEntryU64(sink, projection.residual_location.?.reader_generation);
                try self.alignEntry(sink, @alignOf(u32));
                for (projections) |projection| try self.appendEntryU32(sink, projection.residual_location.?.reader_shard_id);
                try self.alignEntry(sink, @alignOf(u64));
                for (projections) |projection| try self.appendEntryU64(sink, projection.residual_location.?.revision);
                for (projections) |projection| try self.appendEntryU64(sink, projection.residual_location.?.residual_offset);
                try self.alignEntry(sink, @alignOf(u32));
                for (projections) |projection| try self.appendEntryU32(sink, projection.residual_location.?.residual_len);
                for (projections) |projection| try self.appendEntryU32(sink, projection.residual_location.?.residual_checksum);
            }
        } else try self.projection_ranges.append(self.alloc, .{});
        if (subgroup_bytes.len != 0) {
            try self.alignEntry(sink, 4);
            try self.appendEntryBytes(sink, subgroup_bytes);
        }
    }

    pub fn observeFallbackLeaf(self: *StreamingWriter, count: usize) void {
        self.admission_stats.observeFallbackLeaf(count, self.dims);
    }

    pub fn finish(self: *StreamingWriter, sink: anytype) !Finish {
        if (self.finished) return error.QuantizedDirectoryWriterFinished;
        self.finished = true;
        try self.finishActiveEntry(sink);
        const index_offset = sink.len() - self.base_offset;
        var index_crc = Crc32.init();
        for (self.posting_ids.items, self.offsets.items, self.checksums.items, self.scan_bytes.items, self.projection_ranges.items) |posting_id, offset, checksum, serving_bytes, range| {
            var encoded: [index_entry_size]u8 = undefined;
            writeU64(&encoded, 0, posting_id);
            writeU64(&encoded, 8, offset);
            writeU32(&encoded, 16, checksum);
            writeU64(&encoded, 20, serving_bytes.unfiltered);
            writeU64(&encoded, 28, serving_bytes.filtered);
            writeU64(&encoded, 36, range.start);
            writeU64(&encoded, 44, range.len);
            try sink.appendSlice(&encoded);
            index_crc.update(&encoded);
        }
        var header: [header_size]u8 = @splat(0);
        @memcpy(header[0..4], &magic);
        writeU16(&header, 4, version);
        header[6] = self.metric;
        if (self.posting_ids.items.len != 0) header[7] = self.membership_hint;
        writeU32(&header, 8, @intCast(self.dims));
        writeU32(&header, 12, index_crc.final());
        writeU64(&header, 16, @intCast(self.posting_ids.items.len));
        writeU64(&header, 24, @intCast(index_offset));
        encodeAdmissionStats(&header, self.admission_stats);
        try sink.writeAt(self.base_offset, &header);
        return .{
            .offset = self.base_offset,
            .len = sink.len() - self.base_offset,
        };
    }

    fn beginEntry(self: *StreamingWriter, sink: anytype, posting_id: u64) !void {
        if (self.active_crc != null) {
            try self.finishActiveEntry(sink);
        } else {
            const local_len = sink.len() - self.base_offset;
            const aligned = std.mem.alignForward(usize, local_len, entry_alignment);
            var zeros: [entry_alignment]u8 = @splat(0);
            try sink.appendSlice(zeros[0 .. aligned - local_len]);
        }
        try self.posting_ids.append(self.alloc, posting_id);
        errdefer _ = self.posting_ids.pop();
        try self.offsets.append(self.alloc, @intCast(sink.len() - self.base_offset));
        errdefer _ = self.offsets.pop();
        self.active_crc = Crc32.init();
    }

    fn finishActiveEntry(self: *StreamingWriter, sink: anytype) !void {
        if (self.active_crc == null) return;
        try self.alignEntry(sink, entry_alignment);
        try self.checksums.append(self.alloc, self.active_crc.?.final());
        self.active_crc = null;
    }

    fn appendEntryBytes(self: *StreamingWriter, sink: anytype, bytes: []const u8) !void {
        try sink.appendSlice(bytes);
        self.active_crc.?.update(bytes);
    }

    fn appendEntryZeros(self: *StreamingWriter, sink: anytype, count: usize) !void {
        var zeros: [entry_alignment]u8 = @splat(0);
        var remaining = count;
        while (remaining != 0) {
            const n = @min(remaining, zeros.len);
            try self.appendEntryBytes(sink, zeros[0..n]);
            remaining -= n;
        }
    }

    fn alignEntry(self: *StreamingWriter, sink: anytype, alignment: usize) !void {
        const local_len = sink.len() - self.base_offset;
        const aligned = std.mem.alignForward(usize, local_len, alignment);
        try self.appendEntryZeros(sink, aligned - local_len);
    }

    fn appendEntryU32(self: *StreamingWriter, sink: anytype, value: u32) !void {
        var bytes: [4]u8 = undefined;
        std.mem.writeInt(u32, &bytes, value, .little);
        try self.appendEntryBytes(sink, &bytes);
    }

    fn appendEntryU64(self: *StreamingWriter, sink: anytype, value: u64) !void {
        var bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &bytes, value, .little);
        try self.appendEntryBytes(sink, &bytes);
    }
};

pub const View = struct {
    metric: u8,
    centroid: []const f32,
    codes: []const u64,
    code_counts: []const u32,
    centroid_distances: []const f32,
    quantized_dot_products: []const f32,
    centroid_dot_products: []const f32,
    centroid_norm: f32,
    omitted_l2_centroid_dots: bool = false,
    /// Present only in leaf entries. Internal postings
    /// retain an empty slice and continue through the packed-node path.
    member_ids: []const u64,
    projections: ?hbc_runtime.NativeProjectionPlane,
    count: usize,
    width: usize,
    subgroup_plan: ?subgroups.View = null,
    /// Extended RaBitQ columns (`entry_flag_ex_codes`); empty when absent.
    ex_bits: u32 = 0,
    ex_codes: []const u64 = &.{},
    ex_factors: []const f32 = &.{},

    pub const CanonicalRead = struct {
        value: proto.RaBitQuantizedVectorSet,
        owned: bool,
        pub fn deinit(self: *CanonicalRead, alloc: Allocator) void {
            if (self.owned) self.value.deinit(alloc);
            self.* = undefined;
        }
    };

    /// Serving order is independent of the mutation protocol's canonical row
    /// order. Only mutation/rewrite paths pay this bounded inverse mapping.
    pub fn canonical(self: View, alloc: Allocator) !CanonicalRead {
        const serving = self.asProto();
        return if (self.subgroup_plan) |plan|
            .{ .value = try reorderSet(alloc, &serving, plan.rows, true), .owned = true }
        else
            .{ .value = serving, .owned = false };
    }

    pub fn canonicalScratchBytes(self: View) u64 {
        return if (self.subgroup_plan != null)
            @as(u64, @intCast(self.centroid.len * 4 + self.codes.len * 8 + self.count * 16 + self.ex_codes.len * 8 + self.ex_factors.len * 4))
        else
            0;
    }

    pub fn asProto(self: View) proto.RaBitQuantizedVectorSet {
        return .{
            .metric = @fromBackingInt(self.metric),
            .centroid = @constCast(self.centroid),
            .codes = .{
                .count = @intCast(self.count),
                .width = @intCast(self.width),
                .data = @constCast(self.codes),
            },
            .code_counts = @constCast(self.code_counts),
            .centroid_distances = @constCast(self.centroid_distances),
            .quantized_dot_products = @constCast(self.quantized_dot_products),
            .centroid_dot_products = if (self.omitted_l2_centroid_dots) &.{} else @constCast(self.centroid_dot_products),
            .centroid_norm = self.centroid_norm,
            .ex_bits = self.ex_bits,
            .ex_codes = @constCast(self.ex_codes),
            .ex_factors = @constCast(self.ex_factors),
        };
    }
};

pub const Reader = struct {
    data: []const u8,
    index_data: []const u8,
    dims: usize,
    metric: u8,
    posting_count: usize,
    index_offset: usize,
    index_checksum: u32,
    routing_flags: u8,
    admission_stats: AdmissionStats,

    pub fn init(data: []const u8) !Reader {
        if (data.len < header_size) return error.InvalidQuantizedDirectory;
        if (@intFromPtr(data.ptr) % @alignOf(u64) != 0) return error.MisalignedQuantizedDirectory;
        const index = try indexRegion(data[0..header_size], data.len);
        return initParts(data[0..header_size], data[index.offset..], index.offset, data);
    }

    const IndexRegion = struct { offset: usize, len: usize };

    fn indexRegion(header: []const u8, length: usize) !IndexRegion {
        if (header.len != header_size or !std.mem.eql(u8, header[0..4], &magic)) return error.InvalidQuantizedDirectory;
        if (readU16(header, 4) != version) return error.UnsupportedQuantizedDirectoryVersion;
        const count = std.math.cast(usize, readU64(header, 16)) orelse return error.QuantizedDirectoryTooLarge;
        const offset = std.math.cast(usize, readU64(header, 24)) orelse return error.QuantizedDirectoryTooLarge;
        const len = std.math.mul(usize, count, index_entry_size) catch return error.InvalidQuantizedDirectory;
        if (readU32(header, 8) == 0 or offset < header_size or offset > length or len != length - offset)
            return error.InvalidQuantizedDirectory;
        return .{ .offset = offset, .len = len };
    }

    fn initParts(header: []const u8, index_data: []const u8, index_offset: usize, data: []const u8) !Reader {
        const posting_count = index_data.len / index_entry_size;
        if (Crc32.hash(index_data) != readU32(header, 12)) return error.QuantizedDirectoryIndexChecksumMismatch;
        var previous_id: u64 = 0;
        var previous_offset: usize = 0;
        for (0..posting_count) |index| {
            const cursor = index * index_entry_size;
            const posting_id = readU64(index_data, cursor);
            const offset = std.math.cast(usize, readU64(index_data, cursor + 8)) orelse return error.InvalidQuantizedDirectory;
            if (posting_id == 0 or (index != 0 and posting_id <= previous_id) or
                offset < header_size or offset % entry_alignment != 0 or
                offset > index_offset -| entry_header_size or (index != 0 and offset <= previous_offset))
            {
                return error.InvalidQuantizedDirectory;
            }
            previous_id = posting_id;
            previous_offset = offset;
        }
        return .{
            .data = data,
            .dims = readU32(header, 8),
            .index_data = index_data,
            .metric = header[6],
            .posting_count = posting_count,
            .index_offset = index_offset,
            .index_checksum = readU32(header, 12),
            .routing_flags = header[7],
            .admission_stats = try decodeAdmissionStats(header),
        };
    }

    pub fn admissionStats(self: Reader) AdmissionStats {
        return self.admission_stats;
    }

    fn indexId(self: Reader, index: usize) u64 {
        return readU64(self.index_data, index * index_entry_size);
    }

    fn indexOffset(self: Reader, index: usize) usize {
        return @intCast(readU64(self.index_data, index * index_entry_size + 8));
    }

    fn indexChecksum(self: Reader, index: usize) u32 {
        return readU32(self.index_data, index * index_entry_size + 16);
    }

    fn projectionRange(self: Reader, index: usize) ProjectionRange {
        const cursor = index * index_entry_size;
        return .{ .start = readU64(self.index_data, cursor + 36), .len = readU64(self.index_data, cursor + 44) };
    }

    fn indexScanBytes(self: Reader, index: usize) ScanBytes {
        const cursor = index * index_entry_size;
        return .{
            .unfiltered = readU64(self.index_data, cursor + 20),
            .filtered = readU64(self.index_data, cursor + 28),
        };
    }

    fn findIndex(self: Reader, posting_id: u64) ?usize {
        var low: usize = 0;
        var high = self.posting_count;
        while (low < high) {
            const mid = low + (high - low) / 2;
            const id = self.indexId(mid);
            if (id < posting_id) low = mid + 1 else high = mid;
        }
        if (low == self.posting_count or self.indexId(low) != posting_id) return null;
        return low;
    }

    fn entryBytes(self: Reader, index: usize) ![]const u8 {
        if (index >= self.posting_count) return error.InvalidQuantizedDirectory;
        const start = self.indexOffset(index);
        const end = if (index + 1 < self.posting_count) self.indexOffset(index + 1) else self.index_offset;
        if (start > end or end > self.index_offset) return error.InvalidQuantizedDirectory;
        if (self.data.len < end) return error.QuantizedEntryRequiresLease;
        return self.data[start..end];
    }

    pub fn get(self: Reader, posting_id: u64) !?View {
        const index = self.findIndex(posting_id) orelse return null;
        return try self.viewAt(index, true);
    }

    /// Exact authenticated bandwidth charge for one immutable leaf. This
    /// consults only the eagerly verified compact index and therefore does not
    /// fault, checksum, or decode the posting payload before admission.
    pub fn scanBytes(self: Reader, posting_id: u64, filtered: bool) ?u64 {
        const index = self.findIndex(posting_id) orelse return null;
        const bytes = self.indexScanBytes(index);
        return if (filtered) bytes.filtered else bytes.unfiltered;
    }

    fn viewAt(self: Reader, index: usize, validate_subgroups: bool) !View {
        const entry = try self.entryBytes(index);
        return self.viewEntry(index, entry, validate_subgroups);
    }

    // Directory offsets are 64-byte aligned. Decode relative to the start
    // of this entry so mapped and private reads use the same layout checks.
    fn viewEntry(self: Reader, index: usize, entry: []const u8, validate_subgroups: bool) !View {
        const end = entry.len;
        const posting_id = self.indexId(index);
        if (end < entry_header_size or readU64(entry, 0) != posting_id) {
            return error.InvalidQuantizedDirectory;
        }
        const count: usize = readU32(entry, 8);
        const width: usize = readU32(entry, 12);
        if (count == 0 or width == 0) return error.InvalidQuantizedDirectory;
        const flags = readU32(entry, 20);
        if (flags & entry_flag_member_ids == 0) {
            if (self.routing_flags == all_rows_have_members) return error.InvalidQuantizedDirectory;
            if (self.routing_flags == canonical_routing_width and width != try std.math.divCeil(usize, self.dims, 64))
                return error.InvalidQuantizedDirectory;
        }
        const omitted_l2_centroid_dots = flags & entry_flag_omitted_l2_centroid_dots != 0;
        if (omitted_l2_centroid_dots and self.metric != 0)
            return error.InvalidQuantizedDirectory;
        if (flags & ~known_entry_flags != 0 or
            (flags & entry_flag_residual_locations != 0 and flags & entry_flag_projection_plane == 0))
        {
            return error.InvalidQuantizedDirectory;
        }
        var cursor: usize = entry_header_size;
        const member_ids: []const u64 = if (flags & entry_flag_member_ids != 0) blk: {
            const member_bytes = std.math.mul(usize, count, @sizeOf(u64)) catch return error.InvalidQuantizedDirectory;
            const member_end = std.math.add(usize, cursor, member_bytes) catch return error.InvalidQuantizedDirectory;
            if (member_end > end) return error.InvalidQuantizedDirectory;
            const raw: []align(@alignOf(u64)) const u8 = @alignCast(entry[cursor..member_end]);
            cursor = member_end;
            break :blk std.mem.bytesAsSlice(u64, raw);
        } else &.{};
        const centroid_bytes = std.math.mul(usize, self.dims, @sizeOf(f32)) catch return error.InvalidQuantizedDirectory;
        const code_values = std.math.mul(usize, count, width) catch return error.InvalidQuantizedDirectory;
        const code_bytes = std.math.mul(usize, code_values, @sizeOf(u64)) catch return error.InvalidQuantizedDirectory;
        const scalar_bytes = std.math.mul(usize, count, @sizeOf(f32)) catch return error.InvalidQuantizedDirectory;
        const centroid_end = std.math.add(usize, cursor, centroid_bytes) catch return error.InvalidQuantizedDirectory;
        if (centroid_end > end) return error.InvalidQuantizedDirectory;
        const centroid_raw: []align(@alignOf(f32)) const u8 = @alignCast(entry[cursor..centroid_end]);
        const centroid = std.mem.bytesAsSlice(f32, centroid_raw);
        cursor = std.mem.alignForward(usize, centroid_end, @alignOf(u64));
        const codes_end = std.math.add(usize, cursor, code_bytes) catch return error.InvalidQuantizedDirectory;
        if (codes_end > end) return error.InvalidQuantizedDirectory;
        const codes_raw: []align(@alignOf(u64)) const u8 = @alignCast(entry[cursor..codes_end]);
        const codes = std.mem.bytesAsSlice(u64, codes_raw);
        cursor = codes_end;
        const code_counts_end = std.math.add(usize, cursor, scalar_bytes) catch return error.InvalidQuantizedDirectory;
        const distances_end = std.math.add(usize, code_counts_end, scalar_bytes) catch return error.InvalidQuantizedDirectory;
        const dots_end = std.math.add(usize, distances_end, scalar_bytes) catch return error.InvalidQuantizedDirectory;
        const centroid_dots_end = std.math.add(usize, dots_end, scalar_bytes) catch return error.InvalidQuantizedDirectory;
        if (centroid_dots_end > end) return error.InvalidQuantizedDirectory;
        const code_counts_raw: []align(@alignOf(u32)) const u8 = @alignCast(entry[cursor..code_counts_end]);
        const distances_raw: []align(@alignOf(f32)) const u8 = @alignCast(entry[code_counts_end..distances_end]);
        const dots_raw: []align(@alignOf(f32)) const u8 = @alignCast(entry[distances_end..dots_end]);
        const centroid_dots_raw: []align(@alignOf(f32)) const u8 = @alignCast(entry[dots_end..centroid_dots_end]);
        cursor = centroid_dots_end;
        var ex_bits: u32 = 0;
        var ex_codes: []const u64 = &.{};
        var ex_factors: []const f32 = &.{};
        if (flags & entry_flag_ex_codes != 0) {
            ex_bits = readU32(entry, 24);
            if (ex_bits == 0 or ex_bits > 8) return error.InvalidQuantizedDirectory;
            const ew = proto.RaBitQuantizedVectorSet.exWordsPerRow(self.dims, ex_bits);
            const ex_code_bytes = std.math.mul(usize, count * ew, @sizeOf(u64)) catch return error.InvalidQuantizedDirectory;
            const ex_factor_bytes = std.math.mul(usize, count * 2, @sizeOf(f32)) catch return error.InvalidQuantizedDirectory;
            cursor = std.mem.alignForward(usize, cursor, @alignOf(u64));
            const ex_codes_end = std.math.add(usize, cursor, ex_code_bytes) catch return error.InvalidQuantizedDirectory;
            const ex_factors_end = std.math.add(usize, ex_codes_end, ex_factor_bytes) catch return error.InvalidQuantizedDirectory;
            if (ex_factors_end > end) return error.InvalidQuantizedDirectory;
            const ex_codes_raw: []align(@alignOf(u64)) const u8 = @alignCast(entry[cursor..ex_codes_end]);
            const ex_factors_raw: []align(@alignOf(f32)) const u8 = @alignCast(entry[ex_codes_end..ex_factors_end]);
            ex_codes = std.mem.bytesAsSlice(u64, ex_codes_raw);
            ex_factors = std.mem.bytesAsSlice(f32, ex_factors_raw);
            cursor = ex_factors_end;
        } else if (readU32(entry, 24) != 0) return error.InvalidQuantizedDirectory;
        const projections: ?hbc_runtime.NativeProjectionPlane = if (flags & entry_flag_projection_plane != 0) blk: {
            if (member_ids.len != count) return error.InvalidQuantizedDirectory;
            cursor = std.mem.alignForward(usize, cursor, @alignOf(f16));
            const projection_values = std.math.mul(usize, count, self.dims) catch return error.InvalidQuantizedDirectory;
            const projection_bytes = std.math.mul(usize, projection_values, @sizeOf(f16)) catch return error.InvalidQuantizedDirectory;
            const projection_end = std.math.add(usize, cursor, projection_bytes) catch return error.InvalidQuantizedDirectory;
            if (projection_end > end) return error.InvalidQuantizedDirectory;
            const projection_raw: []align(@alignOf(f16)) const u8 = @alignCast(entry[cursor..projection_end]);
            const range = self.projectionRange(index);
            if (range.start != cursor or range.len != projection_bytes) return error.InvalidQuantizedDirectory;
            cursor = std.mem.alignForward(usize, projection_end, @alignOf(f32));
            const metadata_columns: usize = 4;
            const metadata_bytes = std.math.mul(usize, scalar_bytes, metadata_columns) catch return error.InvalidQuantizedDirectory;
            const metadata_end = std.math.add(usize, cursor, metadata_bytes) catch return error.InvalidQuantizedDirectory;
            if (metadata_end > end) return error.InvalidQuantizedDirectory;
            const scale_raw: []align(@alignOf(f32)) const u8 = @alignCast(entry[cursor .. cursor + scalar_bytes]);
            cursor += scalar_bytes;
            const error_raw: []align(@alignOf(f32)) const u8 = @alignCast(entry[cursor .. cursor + scalar_bytes]);
            cursor += scalar_bytes;
            const norm_raw: []align(@alignOf(f32)) const u8 = @alignCast(entry[cursor .. cursor + scalar_bytes]);
            cursor += scalar_bytes;
            const checksums: []const u32 = blk_checksums: {
                const checksum_raw: []align(@alignOf(u32)) const u8 = @alignCast(entry[cursor .. cursor + scalar_bytes]);
                cursor += scalar_bytes;
                break :blk_checksums std.mem.bytesAsSlice(u32, checksum_raw);
            };
            const residual_locations: ?hbc_runtime.NativeResidualLocationPlane = if (flags & entry_flag_residual_locations != 0) blk_locations: {
                cursor = std.mem.alignForward(usize, cursor, @alignOf(u64));
                const u64_column_bytes = std.math.mul(usize, count, @sizeOf(u64)) catch return error.InvalidQuantizedDirectory;
                const u32_column_bytes = std.math.mul(usize, count, @sizeOf(u32)) catch return error.InvalidQuantizedDirectory;
                const generations_end = std.math.add(usize, cursor, u64_column_bytes) catch return error.InvalidQuantizedDirectory;
                if (generations_end > end) return error.InvalidQuantizedDirectory;
                const generations_raw: []align(@alignOf(u64)) const u8 = @alignCast(entry[cursor..generations_end]);
                cursor = std.mem.alignForward(usize, generations_end, @alignOf(u32));
                const shards_end = std.math.add(usize, cursor, u32_column_bytes) catch return error.InvalidQuantizedDirectory;
                if (shards_end > end) return error.InvalidQuantizedDirectory;
                const shards_raw: []align(@alignOf(u32)) const u8 = @alignCast(entry[cursor..shards_end]);
                cursor = std.mem.alignForward(usize, shards_end, @alignOf(u64));
                const revisions_end = std.math.add(usize, cursor, u64_column_bytes) catch return error.InvalidQuantizedDirectory;
                const offsets_end = std.math.add(usize, revisions_end, u64_column_bytes) catch return error.InvalidQuantizedDirectory;
                if (offsets_end > end) return error.InvalidQuantizedDirectory;
                const revisions_raw: []align(@alignOf(u64)) const u8 = @alignCast(entry[cursor..revisions_end]);
                const offsets_raw: []align(@alignOf(u64)) const u8 = @alignCast(entry[revisions_end..offsets_end]);
                cursor = std.mem.alignForward(usize, offsets_end, @alignOf(u32));
                const lengths_end = std.math.add(usize, cursor, u32_column_bytes) catch return error.InvalidQuantizedDirectory;
                const residual_checksums_end = std.math.add(usize, lengths_end, u32_column_bytes) catch return error.InvalidQuantizedDirectory;
                if (residual_checksums_end > end) return error.InvalidQuantizedDirectory;
                const lengths_raw: []align(@alignOf(u32)) const u8 = @alignCast(entry[cursor..lengths_end]);
                const residual_checksums_raw: []align(@alignOf(u32)) const u8 = @alignCast(entry[lengths_end..residual_checksums_end]);
                cursor = residual_checksums_end;
                break :blk_locations .{
                    .reader_generations = std.mem.bytesAsSlice(u64, generations_raw),
                    .reader_shard_ids = std.mem.bytesAsSlice(u32, shards_raw),
                    .revisions = std.mem.bytesAsSlice(u64, revisions_raw),
                    .residual_offsets = std.mem.bytesAsSlice(u64, offsets_raw),
                    .residual_lengths = std.mem.bytesAsSlice(u32, lengths_raw),
                    .residual_checksums = std.mem.bytesAsSlice(u32, residual_checksums_raw),
                };
            } else null;
            break :blk .{
                .dims = self.dims,
                .values = std.mem.bytesAsSlice(f16, projection_raw),
                .scales = std.mem.bytesAsSlice(f32, scale_raw),
                .error_norms = std.mem.bytesAsSlice(f32, error_raw),
                .decoded_norm_lower_bounds = std.mem.bytesAsSlice(f32, norm_raw),
                .checksums = checksums,
                .residual_locations = residual_locations,
            };
        } else blk: {
            const range = self.projectionRange(index);
            if (range.start != 0 or range.len != 0) return error.InvalidQuantizedDirectory;
            break :blk null;
        };
        const subgroup_plan: ?subgroups.View = if (flags & entry_flag_subgroups != 0) blk: {
            cursor = std.mem.alignForward(usize, cursor, 4);
            if (cursor > end or end - cursor < 24 or member_ids.len != count) return error.InvalidQuantizedDirectory;
            const length: usize = readU32(entry, cursor + 8);
            if (length > end - cursor) return error.InvalidQuantizedDirectory;
            const plan = try subgroups.decodeBorrowedLayout(entry[cursor..][0..length]);
            if (validate_subgroups) try plan.validate();
            if (plan.dims != self.dims or plan.rows.len != count) return error.InvalidQuantizedDirectory;
            cursor += length;
            break :blk plan;
        } else null;
        if (!std.mem.allEqual(u8, entry[cursor..end], 0)) return error.InvalidQuantizedDirectory;
        if (omitted_l2_centroid_dots and !std.mem.allEqual(u8, centroid_dots_raw, 0))
            return error.InvalidQuantizedDirectory;
        return View{
            .metric = self.metric,
            .centroid = centroid,
            .codes = codes,
            .code_counts = std.mem.bytesAsSlice(u32, code_counts_raw),
            .centroid_distances = std.mem.bytesAsSlice(f32, distances_raw),
            .quantized_dot_products = std.mem.bytesAsSlice(f32, dots_raw),
            .centroid_dot_products = std.mem.bytesAsSlice(f32, centroid_dots_raw),
            .centroid_norm = readF32(entry, 16),
            .omitted_l2_centroid_dots = omitted_l2_centroid_dots,
            .member_ids = member_ids,
            .projections = projections,
            .count = count,
            .width = width,
            .subgroup_plan = subgroup_plan,
            .ex_bits = ex_bits,
            .ex_codes = ex_codes,
            .ex_factors = ex_factors,
        };
    }
};

// An advisory snapshot only. Callers retain byte limits and normal demand
// reads because residency may change immediately after mincore returns.
fn mappedResident(bytes: []const u8) ?bool {
    if (comptime @import("builtin").os.tag != .linux) return null;
    const size = std.heap.pageSize();
    const start = @intFromPtr(bytes.ptr);
    const aligned = std.mem.alignBackward(usize, start, size);
    const length = start - aligned + bytes.len;
    var pages: [1024 * 1024 / std.heap.page_size_min + 1]u8 = undefined;
    const count = std.math.divCeil(usize, length, size) catch return null;
    if (count > pages.len or std.os.linux.mincore(@ptrFromInt(aligned), length, &pages) != 0) return null;
    for (pages[0..count]) |bits| if (bits & 1 == 0) return false;
    return true;
}

/// Lazily authenticates each independently indexed posting exactly once. This
/// preserves mmap-lazy restart while ensuring a corrupted payload can never be
/// consumed merely because the compact directory index itself was valid.
pub const VerifiedReader = struct {
    const unknown: u8 = 0;
    const valid: u8 = 1;
    const corrupt: u8 = 2;

    alloc: Allocator,
    reader: Reader,
    owns_metadata: bool = true,
    owned_index: ?[]u8 = null,
    range: ?@import("posting_segment.zig").VerifiedReader.ValueRange = null,
    verification: []std.atomic.Value(u8),
    projection_offsets: []usize,
    projection_verification: []std.atomic.Value(u8),
    // Immutable singleton delta directories can be numerous. Preserve
    // the compact-index proof across eviction, never a payload verdict.
    singleton_membership: enum { unknown, absent, members, projected } = .unknown,
    mapped_checksum_reads: bool = false,
    refill_evicted: bool = false,
    selected_reads: bool = false,
    adaptive_reads: bool = false,
    sample_refill: bool = false,
    hot: HotLeaves = .{},
    residency: if (@import("builtin").is_test) ?@import("passage_residency.zig").Budget else void = if (@import("builtin").is_test) null else {},
    pending: []std.atomic.Mutex = &.{},
    active: std.atomic.Value(u32) = .init(0),
    epoch: std.atomic.Value(u32) = .init(0),
    // Optional frozen-wave instrumentation. Never change production defaults.
    benchmark_span: if (@import("builtin").is_test) usize else void = if (@import("builtin").is_test) 0 else {},
    benchmark_groups: if (@import("builtin").is_test) std.atomic.Value(usize) else void = if (@import("builtin").is_test) .init(0) else {},
    benchmark_hints: if (@import("builtin").is_test) WavePostingHints else void = if (@import("builtin").is_test) .{} else {},

    pub fn init(alloc: Allocator, data: []const u8) !VerifiedReader {
        const reader = try Reader.init(data);
        return initMetadata(alloc, reader, null);
    }

    pub fn initRange(alloc: Allocator, source: @import("posting_segment.zig").VerifiedReader.ValueRange, max_bytes: usize) !VerifiedReader {
        var header: [header_size]u8 = undefined;
        try source.readInto(0, &header);
        const region = try Reader.indexRegion(&header, source.len);
        const count = region.len / index_entry_size;
        const metadata = region.len +| count *| (@sizeOf(std.atomic.Value(u8)) + @sizeOf(usize)) +| @sizeOf(usize);
        if (metadata > max_bytes) return error.ProtectedPostingGenerationTooLarge;
        const bytes = try alloc.alloc(u8, region.len);
        errdefer {
            std.crypto.secureZero(u8, bytes);
            alloc.free(bytes);
        }
        try source.readInto(region.offset, bytes);
        const reader = try Reader.initParts(&header, bytes, region.offset, &.{});
        for (0..count) |i| {
            const end = if (i + 1 < count) reader.indexOffset(i + 1) else reader.index_offset;
            if (end - reader.indexOffset(i) > max_query_bytes - header_size - entry_alignment - index_entry_size) return error.ProtectedPostingGenerationTooLarge;
        }
        var result = try initMetadata(alloc, reader, null);
        result.range = source;
        result.owned_index = bytes;
        return result;
    }

    /// The caller independently pins the identical immutable mapping for
    /// the successor lifetime. Only decoded metadata is reusable. Verification
    /// state and query coordination belong to each reader independently.
    pub fn reopenPinned(self: *const VerifiedReader, alloc: Allocator) !VerifiedReader {
        if (self.range != null) return error.QuantizedEntryRequiresLease;
        var next = try initMetadata(alloc, self.reader, self.projection_offsets);
        next.singleton_membership = self.singleton_membership;
        return next;
    }

    fn initMetadata(alloc: Allocator, reader: Reader, previous: ?[]const usize) !VerifiedReader {
        const verification = try alloc.alloc(std.atomic.Value(u8), reader.posting_count);
        errdefer alloc.free(verification);
        for (verification) |*state| state.* = .init(unknown);
        const offsets = try alloc.alloc(usize, reader.posting_count + 1);
        errdefer alloc.free(offsets);
        if (previous) |source| {
            @memcpy(offsets, source);
        } else {
            offsets[0] = 0;
            for (0..reader.posting_count) |index| {
                const range = reader.projectionRange(index);
                const start = reader.indexOffset(index);
                const end = if (index + 1 < reader.posting_count) reader.indexOffset(index + 1) else reader.index_offset;
                if (range.start > end - start or range.len > end - start - range.start) return error.InvalidQuantizedDirectory;
                const rows = if (reader.data.len == 0) 0 else range.len / (@as(u64, reader.dims) * 2);
                offsets[index + 1] = try std.math.add(usize, offsets[index], std.math.cast(usize, rows) orelse return error.InvalidQuantizedDirectory);
            }
        }
        const rows = try alloc.alloc(std.atomic.Value(u8), offsets[reader.posting_count]);
        for (rows) |*state| state.* = .init(unknown);
        return .{ .alloc = alloc, .reader = reader, .verification = verification, .projection_offsets = offsets, .projection_verification = rows };
    }

    /// The enclosing retained segment owns and pins all metadata and ciphertext.
    pub fn borrow(self: VerifiedReader) VerifiedReader {
        var result = self;
        result.owns_metadata = false;
        return result;
    }

    pub fn deinit(self: *VerifiedReader) void {
        if (!self.owns_metadata) return;
        if (self.owned_index) |bytes| {
            std.crypto.secureZero(u8, bytes);
            self.alloc.free(bytes);
        }
        self.hot.deinit(self.verification.len);
        self.alloc.free(self.pending);
        if (@import("builtin").is_test) if (self.residency) |*budget| budget.deinit(self.alloc);
        self.alloc.free(self.verification);
        self.alloc.free(self.projection_offsets);
        self.alloc.free(self.projection_verification);
        self.* = undefined;
    }

    pub const EntryLocation = struct {
        offset: u64,
        len: usize,
    };

    /// Exposes the immutable container only for translating a nested offset
    /// into its enclosing generation file. Query callers should continue to
    /// use `get`, which retains the zero-copy mmap view.
    pub fn encodedBytes(self: *const VerifiedReader) []const u8 {
        return self.reader.data;
    }

    pub fn admissionStats(self: *const VerifiedReader) AdmissionStats {
        return self.reader.admissionStats();
    }

    pub fn scanBytes(self: *const VerifiedReader, posting_id: u64, filtered: bool) ?u64 {
        const index = self.resolveIndex(posting_id) orelse return null;
        return self.scanBytesAt(index, filtered);
    }

    fn residentRoutes(self: *const VerifiedReader) ?[]const HotLeaves.Route {
        if (self.hot.limit == 0) return null;
        const slots = self.hot.slots.load(.acquire) orelse return null;
        const routes = slots[0].routes.load(.acquire) orelse return null;
        return routes[0..self.reader.posting_count];
    }

    pub fn resolveIndex(self: *const VerifiedReader, posting_id: u64) ?usize {
        if (self.residentRoutes()) |routes| {
            return std.sort.binarySearch(HotLeaves.Route, routes, posting_id, HotLeaves.Route.compare);
        }
        return self.reader.findIndex(posting_id);
    }

    /// A resident payload bypasses getSearchAt, so a denied route copy
    /// otherwise never retries for a fully hot working set. Only retry on
    /// a search that already had to consult the mapped directory. Keep
    /// maintenance lookups and resident borrows free of promotion work.
    pub fn resolveSearchIndex(self: *VerifiedReader, posting_id: u64) ?usize {
        if (self.hot.limit == 0) return self.reader.findIndex(posting_id);
        if (self.residentRoutes()) |routes|
            return std.sort.binarySearch(HotLeaves.Route, routes, posting_id, HotLeaves.Route.compare);
        const index = self.reader.findIndex(posting_id) orelse return null;
        const slots = self.hot.slots.load(.acquire) orelse return index;
        if (slots[index].phase.load(.monotonic) == .ready)
            self.hot.tryRoutes(&slots[0], self.reader);
        return index;
    }

    pub fn scanBytesAt(self: *const VerifiedReader, index: usize, filtered: bool) u64 {
        std.debug.assert(index < self.reader.posting_count);
        const bytes = if (self.residentRoutes()) |routes| routes[index].cost else self.reader.indexScanBytes(index);
        return if (filtered) bytes.filtered else bytes.unfiltered;
    }

    /// Maintenance hint only. A nonempty projection plane implies that the
    /// writer included member IDs. Scan cost alone is ambiguous because
    /// extended codes can contribute bytes even without members. Consumers
    /// still authenticate the entry and projection rows on actual access.
    pub fn hasProjectedMembers(self: *const VerifiedReader, posting_id: u64) !bool {
        const index = self.resolveIndex(posting_id) orelse return false;
        if (self.verification[index].load(.acquire) == corrupt) return error.QuantizedDirectoryChecksumMismatch;
        const bytes = self.reader.projectionRange(index).len;
        if (bytes == 0) return false;
        if (self.scanBytesAt(index, false) == 0 or self.scanBytesAt(index, true) < bytes)
            return error.InvalidQuantizedDirectory;
        return true;
    }

    /// AFQD v3 omits the member flag from its compact index. A memberless
    /// row has no subgroups or projections, so its only possible nonzero
    /// scan charge is the extended codes and their two f32 factors. Rule
    /// out that layout conservatively. Fall back to a verified payload for
    /// ambiguous entries, including small leaves with significant padding.
    fn couldBeMemberless(self: *const VerifiedReader, index: usize, charge: u64) !bool {
        const location = self.locationAt(index) orelse return error.InvalidQuantizedDirectory;
        const len = location.len;
        const dims: u64 = self.reader.dims;
        const prefix = std.mem.alignForward(u64, entry_header_size + dims * @sizeOf(f32), @alignOf(u64));
        if (charge > len -| prefix) return error.InvalidQuantizedDirectory;
        const remaining = len - prefix - charge;
        for (1..9) |bits| {
            const words = (dims * bits + 63) / 64;
            const stride = words * @sizeOf(u64) + 2 * @sizeOf(f32);
            if (charge % stride != 0) continue;
            const count = charge / stride;
            // Four f32-sized scalar columns, at least one code word
            // per row, then less than one alignment unit of padding.
            const scalars = count * 4 * @sizeOf(f32);
            const column = count * @sizeOf(u64);
            if (self.reader.routing_flags == canonical_routing_width) {
                const expected = scalars + column * ((dims + 63) / 64);
                if (remaining >= expected and remaining - expected < entry_alignment) return true;
                continue;
            }
            if (remaining >= scalars + column and (remaining - scalars) % column < entry_alignment) return true;
        }
        return false;
    }

    // Called before publication, after the owner verified the singleton ID.
    // A legacy ambiguous member column must keep using the verified row.
    pub fn captureSingletonMembership(self: *VerifiedReader, id: u64) !void {
        if (self.reader.posting_count != 1 or self.resolveIndex(id) != 0) return error.InvalidQuantizedDirectory;
        if (try self.hasProjectedMembers(id)) {
            self.singleton_membership = .projected;
            return;
        }
        const charge = self.scanBytesAt(0, false);
        self.singleton_membership = if (charge == 0) .absent else if (self.reader.routing_flags == all_rows_have_members or !try self.couldBeMemberless(0, charge)) .members else .unknown;
    }

    // Only the generation's resolved singleton owner can supply the ID
    // proof. Keep known corruption sticky even after caching this hint.
    pub fn resolvedSingletonMembership(self: *const VerifiedReader, require_projection: bool) !?bool {
        if (self.singleton_membership == .unknown) return null;
        if (self.verification[0].load(.acquire) == corrupt) return error.QuantizedDirectoryChecksumMismatch;
        return switch (self.singleton_membership) {
            .projected => true,
            .members => !require_projection,
            .absent => false,
            .unknown => unreachable,
        };
    }

    pub fn hasScanMembers(self: *VerifiedReader, posting_id: u64, require_projection: bool) !bool {
        return self.hasScanMembersDiagnosed(posting_id, require_projection, null);
    }

    pub fn hasScanMembersDiagnosed(self: *VerifiedReader, posting_id: u64, require_projection: bool, payload_checks: ?*u64) !bool {
        if (try self.hasProjectedMembers(posting_id)) return true;
        if (require_projection) return false;
        const index = self.resolveIndex(posting_id) orelse return false;
        const charge = self.scanBytesAt(index, false);
        if (charge == 0) return false;
        // This hint only skips optional repair discovery. Serving still
        // verifies the entire entry and checks its member column.
        if (self.reader.routing_flags == all_rows_have_members) return true;
        if (!try self.couldBeMemberless(index, charge)) return true;
        if (payload_checks) |checks| checks.* += 1;
        if (self.range != null) {
            var owned = (try self.readOwned(self.alloc, posting_id)) orelse return error.InvalidQuantizedDirectory;
            defer owned.deinit();
            return owned.view.member_ids.len == owned.view.count;
        }
        const view = try self.getAt(index, posting_id);
        return view.member_ids.len == view.count;
    }

    /// Only authenticated compact-index bytes are consulted; no payload pages
    /// are faulted while reconstructing optional acceleration debt on restart.
    pub fn missingProjectionLeafAt(self: *const VerifiedReader, index: usize) ?u64 {
        if (index >= self.reader.posting_count or self.reader.indexScanBytes(index).unfiltered == 0 or
            self.reader.projectionRange(index).len != 0) return null;
        return self.reader.indexId(index);
    }

    /// Returns the exact independently checksummed entry range. Maintenance
    /// can use this with a private cold reader instead of faulting a complete
    /// corpus-sized query mmap while rewriting a generation.
    pub fn entryLocation(self: *const VerifiedReader, posting_id: u64) ?EntryLocation {
        const index = self.reader.findIndex(posting_id) orelse return null;
        return self.locationAt(index);
    }

    // The owner enables planning once, before publication. Generation leases
    // cover all claims and waiters. There is no cross-generation slot reuse.
    pub fn enableOrderedReads(self: *VerifiedReader) !void {
        if (!self.mapped_checksum_reads or self.pending.len != 0) return error.InvalidOrderedReadSetup;
        if (self.reader.posting_count > max_slots) return error.OrderedDirectoryTooLarge;
        self.pending = try self.alloc.alloc(std.atomic.Mutex, self.reader.posting_count);
        @memset(self.pending, .unlocked);
    }

    const max_slots = 1 << 20;
    pub const ordered_limit = 256 * 1024;
    const workers = 4;
    var buffers = std.atomic.Value(u32).init(0);
    pub const ReadStats = struct { calls: usize = 0, bytes: usize = 0, yielded: bool = false };

    fn notifyReaders(self: *VerifiedReader, io: std.Io) void {
        _ = self.epoch.fetchAdd(1, .release);
        io.futexWake(u32, &self.epoch.raw, std.math.maxInt(u32));
    }

    fn waitForReaders(self: *VerifiedReader, io: std.Io, observed: u32) !void {
        // The request token can expire separately from the I/O task.
        try io.futexWaitTimeout(u32, &self.epoch.raw, observed, .{ .duration = .{ .clock = .awake, .raw = .fromMilliseconds(10) } });
    }

    /// Consume a private bitmap of authenticated directory positions. A
    /// positional read populates the kernel cache only. The mapped entry is
    /// still authoritative, including its independent CRC and layout checks.
    pub fn readOrdered(self: *VerifiedReader, alloc: Allocator, io: std.Io, selected: *std.DynamicBitSetUnmanaged, source: anytype) !ReadStats {
        return self.readOrderedBounded(alloc, io, selected, source, ordered_limit);
    }

    pub fn readOrderedBounded(self: *VerifiedReader, alloc: Allocator, io: std.Io, selected: *std.DynamicBitSetUnmanaged, source: anytype, span_limit: usize) !ReadStats {
        return self.readOrderedSlice(alloc, io, selected, source, span_limit, null);
    }

    /// The predicate only observes contention. The caller may block for
    /// readmission *after* return, when no claims, worker or buffer remain.
    /// The bitmap retains exactly the unconsumed selection across a yield.
    pub fn readOrderedSlice(self: *VerifiedReader, alloc: Allocator, io: std.Io, selected: *std.DynamicBitSetUnmanaged, source: anytype, span_limit: usize, pause: anytype) !ReadStats {
        if (span_limit != ordered_limit and span_limit != 1024 * 1024) return error.InvalidOrderedReadSetup;
        var stats: ReadStats = .{};
        if (self.pending.len == 0 or selected.bit_length != self.pending.len) return error.InvalidOrderedReadSetup;
        if (comptime @TypeOf(pause) == @TypeOf(null)) {
            if (selected.count() < 2) return stats;
        } else if (selected.findFirstSet() == null) return stats;
        while (true) {
            try source.check();
            const observed = self.epoch.load(.acquire);
            if (self.active.fetchAdd(1, .acq_rel) < workers) break;
            _ = self.active.fetchSub(1, .release);
            try self.waitForReaders(io, observed);
        }
        defer {
            _ = self.active.fetchSub(1, .release);
            self.notifyReaders(io);
        }
        // Other directories must not queue behind a busy generation.
        defer _ = buffers.fetchSub(1, .release);
        if (buffers.fetchAdd(1, .acq_rel) >= 8) return stats;
        var buf: []u8 = &.{};
        defer alloc.free(buf);
        while (selected.findFirstSet()) |next_selected| {
            try source.check();
            const observed = self.epoch.load(.acquire);
            var progress = false;
            // Skip unset words, including the tail of a sparse selection. The
            // iterator may have cached bits consumed by the previous extent.
            var pos = next_selected;
            var remaining = selected.iterator(.{});
            while (remaining.next()) |first| {
                if (first < pos) continue;
                pos = first + 1;
                if (!self.wantsOrderedRead(first)) {
                    selected.unset(first);
                    progress = true;
                    continue;
                }
                const loc = self.locationAt(first) orelse return error.InvalidQuantizedDirectory;
                if (loc.len > span_limit) {
                    selected.unset(first);
                    progress = true;
                    continue;
                }
                if (!self.pending[first].tryLock()) {
                    // The owner may still be assembling this range. Do not
                    // steal its tail one slot at a time. Leave these bits set
                    // for retry if its selection ends earlier or it cancels.
                    var skipped = loc.len;
                    while (pos < self.pending.len and selected.isSet(pos) and self.wantsOrderedRead(pos)) {
                        const next = self.locationAt(pos) orelse return error.InvalidQuantizedDirectory;
                        if (next.offset != loc.offset + skipped or next.len > span_limit - skipped) break;
                        skipped += next.len;
                        pos += 1;
                    }
                    continue;
                }
                defer for (self.pending[first..pos]) |*claim| claim.unlock();
                if (!self.wantsOrderedRead(first)) {
                    selected.unset(first);
                    progress = true;
                    continue;
                }
                var length = loc.len;
                while (pos < self.pending.len and selected.isSet(pos) and self.wantsOrderedRead(pos)) {
                    const next = self.locationAt(pos) orelse return error.InvalidQuantizedDirectory;
                    if (next.offset != loc.offset + length or next.len > span_limit - length or !self.pending[pos].tryLock()) break;
                    // A previous owner may have finished between the
                    // eligibility check and the successful claim.
                    if (!self.wantsOrderedRead(pos)) {
                        self.pending[pos].unlock();
                        break;
                    }
                    length += next.len;
                    pos += 1;
                }
                try source.check();
                // Reserve the wider scratch only when a claimed range needs it.
                // Drop the smaller allocation before growing so a worker never
                // holds two buffers. A failed allocation leaves unverified slots
                // available for ordinary mapped access or another caller.
                if (length > buf.len) {
                    alloc.free(buf);
                    buf = &.{};
                    const capacity = if (length <= ordered_limit) ordered_limit else span_limit;
                    buf = alloc.alloc(u8, capacity) catch return stats;
                }
                try source.read(@intCast(loc.offset), buf[0..length]);
                stats.calls += 1;
                stats.bytes += length;
                try source.check();
                for (first..pos) |slot| {
                    _ = try self.getAtWithAdvice(slot, self.reader.indexId(slot), true);
                    selected.unset(slot);
                }
                progress = true;
                if (comptime @TypeOf(pause) != @TypeOf(null)) {
                    if (pause.shouldYield() and selected.findFirstSet() != null) {
                        stats.yielded = true;
                        return stats;
                    }
                }
            }
            // Publish a batch of completed slots only after dropping claims.
            if (progress) self.notifyReaders(io) else try self.waitForReaders(io, observed);
        }
        return stats;
    }

    fn locationAt(self: *const VerifiedReader, index: usize) ?EntryLocation {
        const start = self.reader.indexOffset(index);
        const end = if (index + 1 < self.reader.posting_count)
            self.reader.indexOffset(index + 1)
        else
            self.reader.index_offset;
        if (start > end or end > self.reader.index_offset) return null;
        return .{ .offset = @intCast(start), .len = end - start };
    }

    pub const OwnedView = struct {
        alloc: Allocator,
        encoded: []align(entry_alignment) u8,
        view: View,
        secret: bool = false,

        pub fn deinit(self: *OwnedView) void {
            if (self.secret) std.crypto.secureZero(u8, self.encoded);
            self.alloc.free(self.encoded);
            self.* = undefined;
        }
    };

    fn verifyPrivateEntry(self: *VerifiedReader, posting_id: u64, entry: []const u8) !usize {
        const index = self.reader.findIndex(posting_id) orelse return error.InvalidQuantizedDirectory;
        const location = self.entryLocation(posting_id) orelse return error.InvalidQuantizedDirectory;
        if (entry.len != location.len) return error.InvalidQuantizedDirectory;

        const state = self.verification[index].load(.acquire);
        if (state == corrupt) return error.QuantizedDirectoryChecksumMismatch;
        // `valid` certifies the generation's retained mapping, not these new
        // bytes read through a maintenance-private descriptor. Authenticate
        // every private read before it can be copied into a new generation;
        // a warm query must not allow later disk corruption to be republished.
        if (try self.reader.projectionRange(index).checksum(entry) != self.reader.indexChecksum(index)) {
            self.verification[index].store(corrupt, .release);
            return error.QuantizedDirectoryChecksumMismatch;
        }

        return index;
    }

    /// The view borrows a checkpoint worker's aligned window and must be
    /// consumed before the next read. Never certify the serving mapping
    /// from a private read or inherit its positive verification state.
    pub fn decodeBorrowedEntry(self: *VerifiedReader, posting_id: u64, entry: []align(entry_alignment) const u8) !View {
        const index = try self.verifyPrivateEntry(posting_id, entry);
        const view = try self.reader.viewEntry(index, entry, true);
        if (view.projections) |plane| for (0..view.count) |row| try plane.validateRow(row);
        return view;
    }

    /// Authenticates and decodes one entry read through a maintenance-private
    /// descriptor. A tiny synthetic one-entry directory lets the canonical
    /// parser remain the sole authority for layout/version validation. The
    /// returned allocation owns every slice in `view` and is bounded by one
    /// leaf rather than the corpus.
    pub fn decodeOwnedEntry(
        self: *VerifiedReader,
        alloc: Allocator,
        posting_id: u64,
        entry: []const u8,
    ) !OwnedView {
        return self.loadOwnedEntry(alloc, posting_id, entry);
    }

    fn loadOwnedEntry(self: *VerifiedReader, alloc: Allocator, posting_id: u64, input: ?[]const u8) !OwnedView {
        const index = self.reader.findIndex(posting_id) orelse return error.InvalidQuantizedDirectory;
        const location = self.entryLocation(posting_id) orelse return error.InvalidQuantizedDirectory;
        if (self.verification[index].load(.acquire) == corrupt) return error.QuantizedDirectoryChecksumMismatch;
        const entry_offset = std.mem.alignForward(usize, header_size, entry_alignment);
        const index_offset = std.math.add(usize, entry_offset, location.len) catch
            return error.QuantizedDirectoryTooLarge;
        const total_len = std.math.add(usize, index_offset, index_entry_size) catch
            return error.QuantizedDirectoryTooLarge;
        const encoded = try alloc.alignedAlloc(u8, .fromByteUnits(entry_alignment), total_len);
        errdefer {
            if (self.range != null) std.crypto.secureZero(u8, encoded);
            alloc.free(encoded);
        }
        const target = encoded[entry_offset..index_offset];
        if (input) |bytes| {
            if (bytes.len != target.len) return error.InvalidQuantizedDirectory;
            @memcpy(target, bytes);
        } else try self.range.?.readInto(@intCast(location.offset), target);
        // A previous verification belonged to a different private buffer.
        if (try self.reader.projectionRange(index).checksum(target) != self.reader.indexChecksum(index)) {
            self.verification[index].store(corrupt, .release);
            return error.QuantizedDirectoryChecksumMismatch;
        }
        @memset(encoded[0..entry_offset], 0);

        @memcpy(encoded[0..4], &magic);
        writeU16(encoded, 4, version);
        encoded[6] = self.reader.metric;
        encoded[7] = self.reader.routing_flags;
        writeU32(encoded, 8, @intCast(self.reader.dims));
        writeU64(encoded, 16, 1);
        writeU64(encoded, 24, @intCast(index_offset));
        writeU64(encoded, index_offset, posting_id);
        writeU64(encoded, index_offset + 8, @intCast(entry_offset));
        writeU32(encoded, index_offset + 16, self.reader.indexChecksum(index));
        const serving_bytes = self.reader.indexScanBytes(index);
        writeU64(encoded, index_offset + 20, serving_bytes.unfiltered);
        writeU64(encoded, index_offset + 28, serving_bytes.filtered);
        const range = self.reader.projectionRange(index);
        writeU64(encoded, index_offset + 36, range.start);
        writeU64(encoded, index_offset + 44, range.len);
        writeU32(encoded, 12, Crc32.hash(encoded[index_offset..]));
        encodeAdmissionStats(encoded[0..header_size], self.reader.admission_stats);

        const standalone = try Reader.init(encoded);
        const view = (try standalone.get(posting_id)) orelse return error.InvalidQuantizedDirectory;
        if (view.projections) |plane| for (0..view.count) |row| try plane.validateRow(row);
        return .{ .alloc = alloc, .encoded = encoded, .view = view, .secret = self.range != null };
    }

    fn readOwned(self: *VerifiedReader, a: Allocator, id: u64) !?OwnedView {
        const loc = self.entryLocation(id) orelse return null;
        if (self.range != null) return try self.loadOwnedEntry(a, id, null);
        return try self.decodeOwnedEntry(a, id, self.reader.data[@intCast(loc.offset)..][0..loc.len]);
    }

    pub fn get(self: *VerifiedReader, posting_id: u64) !?View {
        const index = self.reader.findIndex(posting_id) orelse return null;
        return try self.getAt(index, posting_id);
    }

    /// Scheduling hint for a pinned reader. getAt always checks the actual
    /// verification state before returning a view.
    pub fn needsVerificationAt(self: *const VerifiedReader, index: usize) bool {
        return index < self.verification.len and self.verification[index].load(.acquire) == unknown;
    }

    /// A successor can own a hot copy before verifying its own mapping.
    /// Only the search path consumes that copy. Maintenance still verifies
    /// the original representation independently.
    pub fn hotSearchReady(self: *const VerifiedReader, index: usize) bool {
        if (self.hot.limit == 0 or index >= self.verification.len) return false;
        const slots = self.hot.slots.load(.acquire) orelse return false;
        return slots[index].phase.load(.acquire) == .ready;
    }

    /// The usual dense frontier amortizes planning over many adjacent leaves.
    /// On a large, partly evicted index a filtered query can still touch dozens
    /// of nonadjacent leaves. A positional read per selected leaf avoids a
    /// separate synchronous fault for each 4 KiB page of a verified entry.
    /// For tree traversal, estimate density from this request's previous
    /// selections in the same aligned group. A second distinct posting in a
    /// group enables a positional read. Never fetch unselected neighbors.
    pub fn clusteredSelection(groups: *[4]std.atomic.Value(u64), index: usize) bool {
        if (index >= max_slots) return false;
        const group = index / 32;
        const tag = @as(u64, group) << 32;
        const bit = @as(u64, 1) << @intCast(index % 32);
        const slot = &groups[group % groups.len];
        var prev = slot.load(.monotonic);
        while (true) {
            const prior = if (prev >> 32 == group) prev & 0xffff_ffff else 0;
            prev = slot.cmpxchgWeak(prev, tag | prior | bit, .monotonic, .monotonic) orelse
                return (prior & ~bit) != 0;
        }
    }

    /// Flat routing knows the selection density before issuing any reads.
    /// Widen dense waves only. Never bridge a gap in the selection bitmap.
    pub fn selectedSpan(maximum: usize, count: usize, selected: usize) usize {
        if (count == 0 or selected < 2 or selected *| 8 < count) return @min(maximum, ordered_limit);
        return maximum;
    }

    /// A tree traversal or late probe selects one leaf at a time. Reuse the
    /// ordered-reader claims and process buffer cap without waiting behind
    /// another owner. Read only cold, projection-free leaves. The caller
    /// still obtains its view and validates the original mapped bytes.
    pub fn readSelected(self: *VerifiedReader, alloc: Allocator, index: usize, mapping: anytype, io: std.Io) !usize {
        return self.readSelectedWithProbe(alloc, index, mapping, io, mappedResident);
    }

    fn readSelectedWithProbe(self: *VerifiedReader, alloc: Allocator, index: usize, mapping: anytype, io: std.Io, comptime resident: fn ([]const u8) ?bool) !usize {
        if (!self.selected_reads or index >= self.pending.len or !self.wantsOrderedRead(index)) return 0;
        const loc = self.locationAt(index) orelse return error.InvalidQuantizedDirectory;
        if (loc.len == 0 or loc.len > ordered_limit) return 0;
        const data = self.reader.data;
        const start = @intFromPtr(data.ptr);
        const origin = @intFromPtr(mapping.bytes.ptr);
        if (start < origin or start - origin > mapping.bytes.len or data.len > mapping.bytes.len - (start - origin)) return 0;
        if (!self.pending[index].tryLock()) return 0;
        defer {
            self.pending[index].unlock();
            self.notifyReaders(io);
        }
        const entry = data[@intCast(loc.offset)..][0..loc.len];
        if (resident(entry) orelse true) return 0;
        defer _ = buffers.fetchSub(1, .release);
        if (buffers.fetchAdd(1, .acq_rel) >= 8) return 0;
        const scratch = alloc.alloc(u8, loc.len) catch return 0;
        defer alloc.free(scratch);
        if (!try mapping.tryReadAllAt(scratch, start - origin + @as(usize, @intCast(loc.offset)))) return 0;
        return loc.len;
    }

    pub fn acceptsFlatPlan(count: usize, probes: usize, refill: bool) bool {
        if (count == 0 or probes < 2) return false;
        if (count <= probes *| 8) return true;
        // Bound the extra selection bitmap to 64 KiB. Smaller requests retain
        // per-leaf advice and never queue for an ordered-read worker.
        return refill and probes >= 16 and count <= 64 * 1024 * 8;
    }

    pub fn canGroupColdEntry(self: *const VerifiedReader, index: usize) bool {
        // A published successor can inherit an authenticated scoring copy
        // without inheriting verification of its mapping. Check the copy
        // before touching even the projection offsets in the mapped index.
        // This is only a hint. Eviction falls back to checked getAt.
        return self.mapped_checksum_reads and self.needsVerificationAt(index) and
            !self.hotSearchReady(index) and self.reader.projectionRange(index).len == 0;
    }

    // Verification survives file-cache eviction. Refill only a selected,
    // mapped scoring plane, under the same claims as first verification.
    // A residency miss never changes integrity or visibility state.
    pub fn wantsOrderedRead(self: *const VerifiedReader, index: usize) bool {
        if (self.range != null) return false;
        if (self.canGroupColdEntry(index)) return true;
        if (comptime @import("builtin").os.tag != .linux) return false;
        if (!self.refill_evicted or !self.mapped_checksum_reads or index >= self.verification.len or
            self.verification[index].load(.acquire) != valid or self.hotSearchReady(index) or
            self.reader.projectionRange(index).len != 0) return false;
        const loc = self.locationAt(index) orelse return false;
        const limit = 1024 * 1024;
        if (loc.len == 0 or loc.len > limit) return false;
        return !(mappedResident(self.reader.data[@intCast(loc.offset)..][0..loc.len]) orelse true);
    }

    /// Tree traversal and adaptive follow-up probes have no complete
    /// frontier to group. Charge advice through scoring of this leaf only.
    pub fn adviseEvicted(self: *const VerifiedReader, index: usize) ReadHint {
        if (!self.refill_evicted or self.needsVerificationAt(index) or !self.wantsOrderedRead(index)) return .{};
        const entry = self.reader.entryBytes(index) catch return .{};
        return @import("mapped_checksum_read.zig").advise(entry);
    }

    const Span = @import("mapped_checksum_read.zig").AdjacentSpan;

    /// Only group adjacent selected entries. An independently checksummed
    /// projection plane must never become speculative I/O for a base scan.
    pub fn planAdjacentSpan(self: *const VerifiedReader, selected: *std.DynamicBitSetUnmanaged, index: usize) Span {
        if (index >= selected.bit_length or !selected.isSet(index)) return .{};
        const span = self.adjacentWithin(index, index -| 255, @min(index +| 255, selected.bit_length - 1), selected);
        selected.setRangeValue(.{ .start = index - span.before, .end = index + span.after + 1 }, false);
        return span;
    }

    fn adjacentLimit(self: *const VerifiedReader) usize {
        if (@import("builtin").is_test and self.benchmark_span != 0)
            return @min(self.benchmark_span, @import("mapped_checksum_read.zig").max_advice_bytes);
        return 128 * 1024;
    }

    fn adjacentWithin(self: *const VerifiedReader, index: usize, left: usize, right: usize, selected: ?*const std.DynamicBitSetUnmanaged) Span {
        const cap = self.adjacentLimit();
        const entry = self.reader.entryBytes(index) catch return .{};
        var start = @intFromPtr(entry.ptr);
        var end = start + entry.len;
        var first = index;
        var last = index;
        while (first > left) {
            if (selected) |bits| if (!bits.isSet(first - 1)) break;
            const prev = self.reader.entryBytes(first - 1) catch break;
            const addr = @intFromPtr(prev.ptr);
            if (addr + prev.len != start or end - std.mem.alignBackward(usize, addr, std.heap.pageSize()) > cap) break;
            start = addr;
            first -= 1;
        }
        const aligned = std.mem.alignBackward(usize, start, std.heap.pageSize());
        while (last < right) {
            if (selected) |bits| if (!bits.isSet(last + 1)) break;
            const next = self.reader.entryBytes(last + 1) catch break;
            if (@intFromPtr(next.ptr) != end or end + next.len - aligned > cap) break;
            end += next.len;
            last += 1;
        }
        return .{ .before = @intCast(index - first), .after = @intCast(last - index) };
    }

    pub fn adviseAdjacent(self: *const VerifiedReader, index: usize, span: Span) @import("mapped_checksum_read.zig").Hint {
        if ((span.before == 0 and span.after == 0) or !self.canGroupColdEntry(index) or span.before > index or
            span.after >= self.reader.posting_count - index) return .{};
        const first = self.reader.entryBytes(index - span.before) catch return .{};
        const last = self.reader.entryBytes(index + span.after) catch return .{};
        const start = @intFromPtr(first.ptr) - @intFromPtr(self.reader.data.ptr);
        const end = @intFromPtr(last.ptr) - @intFromPtr(self.reader.data.ptr) + last.len;
        if (start >= end or end - start > self.adjacentLimit()) return .{};
        return @import("mapped_checksum_read.zig").advise(self.reader.data[start..end]);
    }

    /// Set before publication. All directories, including those pinned by
    /// old queries, contend for one process budget. No lock or allocation on
    /// the normal path. Idle copies can be reclaimed across pinned generations.
    pub fn enableHotLeaves(self: *VerifiedReader, limit: usize) void {
        if (limit == 0 or !self.mapped_checksum_reads or self.hot.limit != 0) return;
        self.hot.limit = limit;
    }

    /// Both mappings must still be pinned. An appended delta can reuse
    /// exactly the same immutable base allocation. Equality of posting IDs
    /// or offsets alone says nothing about the underlying bytes.
    pub fn inheritHotLeaves(self: *VerifiedReader, old: *const VerifiedReader) bool {
        if (self.hot.limit == 0 or self.hot.limit != old.hot.limit or self.hot.counter != old.hot.counter or
            self.reader.data.ptr != old.reader.data.ptr or self.reader.data.len != old.reader.data.len or
            self.verification.len != old.verification.len or self.hot.slots.load(.acquire) != null) return false;
        const slots = old.hot.slots.load(.acquire) orelse return false;
        _ = slots[0].owners.fetchAdd(1, .monotonic);
        self.hot.slots.store(slots, .release);
        return true;
    }

    /// Only search handles count toward promotion. Maintenance and mutation
    /// reads must neither populate the cache nor copy from it during rebuild.
    pub fn borrowResident(self: *VerifiedReader, index: usize, posting_id: u64, lease: *hbc_runtime.NativeLeafLease) !?View {
        if (!self.hotSearchReady(index)) return null;
        if (self.verification[index].load(.acquire) == corrupt) return error.QuantizedDirectoryChecksumMismatch;
        const slots = self.hot.slots.load(.acquire) orelse return null;
        const slot = &slots[index];
        const view = slot.borrow(lease) orelse return null;
        // decodeOwnedEntry authenticated this one-entry directory before
        // publication. Check its own ID under the lease. Reading the source
        // index here could fault pages before storage admission on every hit.
        const encoded = slot.value.directory.encoded;
        if (readU64(encoded, encoded.len - index_entry_size) != posting_id) {
            lease.release();
            lease.* = .{};
            return error.InvalidQuantizedDirectory;
        }
        return view;
    }

    pub fn getSearchAt(self: *VerifiedReader, index: usize, posting_id: u64, lease: *hbc_runtime.NativeLeafLease) !View {
        std.debug.assert(lease.ctx == null);
        if (self.hot.limit == 0) return self.getAt(index, posting_id);
        if (index >= self.verification.len or self.reader.indexId(index) != posting_id)
            return error.InvalidQuantizedDirectory;
        const state = self.verification[index].load(.acquire);
        if (state == corrupt) return error.QuantizedDirectoryChecksumMismatch;
        // Projection rows are independently authenticated. Never pull the
        // entire plane into memory for a quantized search.
        if (self.reader.projectionRange(index).len != 0) return self.getAt(index, posting_id);
        const slot = self.hot.ensureDirectorySlot(self.verification.len, index, self.reader) orelse return self.getAt(index, posting_id);
        switch (slot.phase.load(.acquire)) {
            .ready => if (slot.borrow(lease)) |view| return view,
            .seen => if (state == valid and slot.phase.cmpxchgStrong(.seen, .copying, .acq_rel, .acquire) == null) {
                var published = false;
                defer if (!published) {
                    slot.phase.store(.seen, .release);
                };
                const entry = try self.reader.entryBytes(index);
                const charge = HotLeaves.entryCharge(entry.len) orelse return self.getAt(index, posting_id);
                if (!self.hot.reserve(charge, true)) return self.getAt(index, posting_id);
                defer if (!published) self.hot.release(charge);
                const owned = self.decodeOwnedEntry(std.heap.page_allocator, posting_id, entry) catch |err| switch (err) {
                    error.OutOfMemory => return self.getAt(index, posting_id),
                    else => return err,
                };
                slot.value = .{ .directory = owned };
                published = true;
                slot.borrowers = 1;
                lease.* = slot.makeLease();
                slot.phase.store(.ready, .release);
                return slot.value.directory.view;
            },
            .cold => {
                const result = try self.getAt(index, posting_id);
                _ = slot.phase.cmpxchgStrong(.cold, .seen, .release, .monotonic);
                return result;
            },
            .copying => {},
        }
        return self.getAt(index, posting_id);
    }

    pub fn getAt(self: *VerifiedReader, index: usize, posting_id: u64) !View {
        return self.getAtWithAdvice(index, posting_id, false);
    }

    /// An accepted adjacent hint already covers the whole leaf. Avoid
    /// charging it twice while preserving identity, CRC and layout checks.
    pub fn getAtWithAdvice(self: *VerifiedReader, index: usize, posting_id: u64, already_advised: bool) !View {
        if (index >= self.reader.posting_count or self.reader.indexId(index) != posting_id) return error.InvalidQuantizedDirectory;
        const state = self.verification[index].load(.acquire);
        if (state == corrupt) return error.QuantizedDirectoryChecksumMismatch;
        if (state == unknown) {
            const entry = try self.reader.entryBytes(index);
            if (try self.reader.projectionRange(index).checksumForRead(entry, self.mapped_checksum_reads and !already_advised) != self.reader.indexChecksum(index)) {
                self.verification[index].store(corrupt, .release);
                return error.QuantizedDirectoryChecksumMismatch;
            }
        }
        var view = try self.reader.viewAt(index, state != valid);
        if (view.projections) |*plane| {
            const states = self.projection_verification[self.projection_offsets[index]..self.projection_offsets[index + 1]];
            if (states.len != view.count) return error.InvalidQuantizedDirectory;
            plane.verification = states;
        }
        if (state != valid) self.verification[index].store(valid, .release);
        if (@import("builtin").is_test and state == valid) if (self.residency) |*budget| {
            try budget.pin(index + 2, try self.reader.entryBytes(index));
        };
        return view;
    }
};

pub const max_query_bytes = 64 * 1024 * 1024;

/// Ranged leaf views are stable until the query releases its transaction.
/// Native mmap directories already provide generation-stable slices.
pub const QueryViews = struct {
    const Key = struct { reader: usize, id: u64 };
    entries: std.AutoHashMapUnmanaged(Key, VerifiedReader.OwnedView) = .empty,
    resident_bytes: usize = 0,

    pub fn deinit(self: *QueryViews, alloc: Allocator) void {
        var entries = self.entries.valueIterator();
        while (entries.next()) |entry| entry.deinit();
        self.entries.deinit(alloc);
        self.* = .{};
    }

    fn mapCharge(count: usize) usize {
        return if (count == 0) 0 else @max(16, count * 4) * (@sizeOf(Key) + @sizeOf(VerifiedReader.OwnedView) + 1);
    }

    pub fn charge(self: *const QueryViews) usize {
        return self.resident_bytes + mapCharge(self.entries.count());
    }

    pub fn get(self: *QueryViews, alloc: Allocator, reader: *VerifiedReader, id: u64, limit: usize) !?View {
        if (reader.range == null) return reader.get(id);
        const key: Key = .{ .reader = @intFromPtr(reader), .id = id };
        if (self.entries.getPtr(key)) |entry| return entry.view;
        const location = reader.entryLocation(id) orelse return null;
        const size = std.mem.alignForward(usize, header_size, entry_alignment) +| location.len +| index_entry_size;
        // Leave room for the hash table through its next doubling. The table
        // uses at most four slots per live entry, including its initial group.
        const metadata = mapCharge(@as(usize, self.entries.count()) + 1);
        if (size +| metadata > limit -| self.resident_bytes) return error.ResourceBudgetExceeded;
        try self.entries.ensureUnusedCapacity(alloc, 1);
        const entry = (try reader.readOwned(alloc, id)) orelse return error.InvalidQuantizedDirectory;
        self.entries.putAssumeCapacity(key, entry);
        self.resident_bytes += entry.encoded.len;
        return entry.view;
    }
};

// Anonymous page-backed copies need no mlock privileges. Charge the slot
// table as well as complete page-rounded allocations before allocating.
// No pointer returned to a scoring thread is evicted while it is borrowed.
const row_delta = @import("posting_row_delta.zig");

/// Promotion is per immutable row snapshot, using the same global budget,
/// lease discipline and idle LRU as the classic quantized directory.
pub const HotRows = struct {
    hot: HotLeaves = .{},
    seen: std.atomic.Value(bool) = .init(false),

    pub fn init(limit: usize) HotRows {
        return .{ .hot = .{ .limit = limit } };
    }

    pub fn deinit(self: *HotRows) void {
        self.hot.deinit(1);
    }

    pub fn borrow(self: *HotRows, source: *const row_delta.Snapshot) !?hbc_runtime.NativeLeafScanView {
        if (self.hot.limit == 0) return null;
        if (!self.seen.load(.monotonic)) {
            self.seen.store(true, .monotonic);
            return null;
        }
        const len = row_delta.ResidentImage.size(source) orelse return null;
        const charge = HotLeaves.rounded(len);
        if (charge + HotLeaves.rounded(@sizeOf(HotLeaves.Slot)) > self.hot.limit) return null;
        const slot = self.hot.ensureSlot(1, 0) orelse return null;
        var lease: hbc_runtime.NativeLeafLease = .{};
        if (!slot.pin(&lease)) {
            const phase = slot.phase.load(.acquire);
            if (phase != .cold and phase != .seen) return null;
            if (slot.phase.cmpxchgStrong(phase, .copying, .acq_rel, .acquire) != null) return null;
            var published = false;
            defer if (!published) {
                slot.phase.store(.seen, .release);
            };
            if (!self.hot.reserve(charge, true)) return null;
            defer if (!published) self.hot.release(charge);
            const image = row_delta.ResidentImage.init(source, len) catch |err| switch (err) {
                error.OutOfMemory => return null,
                else => return err,
            };
            slot.value = .{ .rows = image };
            slot.borrowers = 1;
            lease = slot.makeLease();
            published = true;
            slot.phase.store(.ready, .release);
        }
        return .{ .lease = lease, .member_ids = slot.value.rows.members, .row_snapshot = slot.value.rows.snapshot, .quantized = .{ .rabit = .{} } };
    }
};

/// Includes cached row images and reservations across live generations.
pub fn hotLeafBytes() usize {
    return HotLeaves.used.bytes.load(.monotonic);
}

const HotLeaves = struct {
    const Payload = union(enum) {
        directory: VerifiedReader.OwnedView,
        rows: row_delta.ResidentImage,

        fn charge(self: *const Payload) usize {
            return rounded(switch (self.*) {
                .directory => |*entry| entry.encoded.len,
                .rows => |*rows| rows.buffer.len,
            });
        }

        fn deinit(self: *Payload) void {
            switch (self.*) {
                inline else => |*payload| payload.deinit(),
            }
        }
    };

    const Counter = struct {
        bytes: std.atomic.Value(usize) = .init(0),
        mutex: std.atomic.Mutex = .unlocked,
        first: ?*Slot = null,
        last: ?*Slot = null,
        // Replacing a never-reused image under pressure turns a broad scan
        // into allocation and copy work on every leaf. Sample replacement
        // attempts until a victim has actually paid for its promotion.
        bypass: std.atomic.Value(u8) = .init(0),

        const retry_stride = 32;

        fn permitReplacement(self: *@This()) bool {
            const remaining = self.bypass.load(.monotonic);
            if (remaining == 0) return true;
            _ = self.bypass.cmpxchgStrong(remaining, remaining - 1, .monotonic, .monotonic);
            return false;
        }

        fn lock(self: *@This()) void {
            while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        }

        fn unlink(self: *@This(), slot: *Slot) void {
            if (slot.prev) |prev| prev.next = slot.next else self.first = slot.next;
            if (slot.next) |next| next.prev = slot.prev else self.last = slot.prev;
            slot.next = null;
            slot.prev = null;
        }

        // Only unborrowed copies are linked. Select a complete victim set
        // before detaching anything. A large leaf or slot table must not
        // flush eight smaller serving leaves and still fail admission.
        noinline fn replace(self: *@This(), limit: usize, charge: usize) bool {
            const width = 8;
            var victims: [width]*Slot = undefined;
            var count: usize = 0;
            var reclaimed: usize = 0;
            var detached: [width]Payload = undefined;
            self.lock();
            {
                defer self.mutex.unlock();
                const used_bytes = self.bytes.load(.monotonic);
                const need = used_bytes -| (limit - charge);
                // One second chance for a hit since the last sweep. A
                // stale hot set must eventually yield to a new generation.
                var spared: [width]*Slot = undefined;
                var protected: usize = 0;
                var next = self.first;
                while (reclaimed < need and count + protected < width) {
                    const slot = next orelse break;
                    next = slot.next;
                    if (slot.recent) {
                        spared[protected] = slot;
                        protected += 1;
                    } else {
                        victims[count] = slot;
                        count += 1;
                        reclaimed += slot.value.charge();
                    }
                }
                // A single speculative promotion can push the oldest
                // serving entry out and cause a cascade on the next scan.
                // Check the idle tail once if it lies beyond our window.
                // Only take it if it can replace the entire remaining set.
                if (reclaimed < need and protected != 0 and next != null) {
                    const newest = self.last.?;
                    if (!newest.reused and newest.value.charge() >= need - reclaimed) {
                        victims[count] = newest;
                        count += 1;
                        reclaimed += newest.value.charge();
                    }
                }
                // If the entire window was hot and we have to evict
                // from it, do not age the rest on mere inspection. Only
                // consume second chances when they actually saved a leaf.
                const spared_by_policy = reclaimed >= need;
                for (spared[0..protected]) |slot| {
                    if (reclaimed >= need) break;
                    victims[count] = slot;
                    count += 1;
                    reclaimed += slot.value.charge();
                }
                if (reclaimed < need) return false;
                // Reserve only the shortfall. Keep detached pages charged
                // until freed, including any surplus over the new request.
                // A concurrent free-space reservation may change the plan.
                const extra = charge -| reclaimed;
                if (self.bytes.cmpxchgStrong(used_bytes, used_bytes + extra, .monotonic, .monotonic) != null) return false;
                if (spared_by_policy) {
                    for (spared[0..protected]) |slot| slot.recent = false;
                }
                for (victims[0..count], 0..) |slot, i| {
                    self.unlink(slot);
                    if (!slot.reused) self.bypass.store(retry_stride - 1, .monotonic);
                    slot.reused = false;
                    slot.recent = false;
                    detached[i] = slot.value;
                    slot.phase.store(.seen, .release);
                }
            }
            // Generations may retire immediately after unlock. Use only
            // detached allocations from here on, never their former slots.
            for (detached[0..count]) |*owned| owned.deinit();
            if (reclaimed > charge) _ = self.bytes.fetchSub(reclaimed - charge, .monotonic);
            return true;
        }
    };
    var used: Counter = .{};
    const Route = struct {
        id: u64,
        cost: ScanBytes,

        fn compare(key: u64, value: Route) std.math.Order {
            return std.math.order(key, value.id);
        }
    };

    const Slot = struct {
        const Phase = enum(u8) { cold, seen, copying, ready };
        // Only slot zero owns the immutable admission table. A later
        // search can install it after a cold first touch. Successors share
        // both the single-flight state and the last-owner release.
        routes: std.atomic.Value(?[*]Route) = .init(null),
        route_retry: std.atomic.Value(u8) = .init(0),
        owners: std.atomic.Value(usize) = .init(1), // only slot zero owns the array
        phase: std.atomic.Value(Phase) = .init(.cold),
        value: Payload = undefined,
        counter: *Counter,
        borrowers: usize = 0,
        reused: bool = false, // protected by the counter lock
        recent: bool = false,
        next: ?*Slot = null,
        prev: ?*Slot = null,

        fn makeLease(self: *Slot) hbc_runtime.NativeLeafLease {
            return .{ .ctx = self, .release_fn = drop };
        }

        fn borrow(self: *Slot, lease: *hbc_runtime.NativeLeafLease) ?View {
            if (!self.pin(lease)) return null;
            return self.value.directory.view;
        }

        fn pin(self: *Slot, lease: *hbc_runtime.NativeLeafLease) bool {
            const budget = self.counter;
            budget.lock();
            defer budget.mutex.unlock();
            if (self.phase.load(.acquire) != .ready) return false;
            if (self.borrowers == 0) budget.unlink(self);
            self.borrowers += 1;
            self.reused = true;
            self.recent = true;
            lease.* = self.makeLease();
            return true;
        }

        fn drop(raw: *anyopaque) void {
            const self: *Slot = @ptrCast(@alignCast(raw));
            const budget = self.counter;
            budget.lock();
            defer budget.mutex.unlock();
            std.debug.assert(self.borrowers > 0);
            self.borrowers -= 1;
            if (self.borrowers != 0) return;
            self.prev = budget.last;
            if (budget.last) |tail| tail.next = self else budget.first = self;
            budget.last = self;
        }
    };

    limit: usize = 0,
    counter: *Counter = &used,
    denied_index: std.atomic.Value(usize) = .init(std.math.maxInt(usize)),
    slots: std.atomic.Value(?[*]Slot) = .init(null),

    fn entryCharge(len: usize) ?usize {
        if (len > 1024 * 1024) return null;
        return rounded(std.mem.alignForward(usize, header_size, entry_alignment) + len + index_entry_size);
    }

    fn rounded(n: usize) usize {
        return std.mem.alignForward(usize, n, std.heap.pageSize());
    }

    fn reserve(self: *HotLeaves, charge: usize, allow_eviction: bool) bool {
        if (charge > self.limit) return false;
        // Bound time spent evicting small entries for a large request.
        // First touches never displace another generation's serving leaf.
        var n = self.counter.bytes.load(.monotonic);
        while (true) {
            if (charge <= self.limit -| n) {
                n = self.counter.bytes.cmpxchgWeak(n, n + charge, .monotonic, .monotonic) orelse return true;
            } else {
                if (!allow_eviction or !self.counter.permitReplacement()) return false;
                return self.counter.replace(self.limit, charge);
            }
        }
    }

    fn release(self: *HotLeaves, charge: usize) void {
        _ = self.counter.bytes.fetchSub(charge, .monotonic);
    }

    fn ensureSlot(self: *HotLeaves, count: usize, index: usize) ?*Slot {
        return self.ensureDirectorySlot(count, index, null);
    }

    // Resolve selected IDs and exact scan charges without faulting the
    // mapped index before bandwidth admission. Only a serving touch may
    // copy metadata. Singleton deltas already carry their charges. Bound
    // the first-touch scan and never displace payloads to make room.
    fn copyRoutes(self: *HotLeaves, reader: Reader) ?[*]Route {
        const count = reader.posting_count;
        const charge = rounded(count * @sizeOf(Route));
        if (!self.reserve(charge, false)) return null;
        var published = false;
        defer if (!published) self.release(charge);
        const index_bytes = reader.index_data;
        // On Linux skip cold indexes, including when residency is unknown.
        // Keep the original checksum to avoid fetching a separate header page.
        if (comptime @import("builtin").os.tag == .linux) {
            if (!(mappedResident(index_bytes) orelse false)) return null;
        }
        if (Crc32.hash(index_bytes) != reader.index_checksum) return null;
        const routes = std.heap.page_allocator.alloc(Route, count) catch return null;
        for (routes, 0..) |*route, i| {
            route.* = .{ .id = reader.indexId(i), .cost = reader.indexScanBytes(i) };
        }
        published = true;
        return routes.ptr;
    }

    fn releaseRoutes(self: *HotLeaves, first: *Slot, count: usize) void {
        const routes = first.routes.load(.acquire) orelse return;
        std.heap.page_allocator.free(routes[0..count]);
        self.release(rounded(count * @sizeOf(Route)));
    }

    fn ensureDirectorySlot(self: *HotLeaves, count: usize, index: usize, directory: ?Reader) ?*Slot {
        if (self.slots.load(.acquire)) |ptr| {
            if (directory) |reader| if (count > 1 and ptr[index].phase.load(.monotonic) == .seen)
                self.tryRoutes(&ptr[0], reader);
            return &ptr[index];
        }
        if (count > self.limit / @sizeOf(Slot)) return null;
        const charge = rounded(count * @sizeOf(Slot));
        // Remember the first denied leaf without allocating a slot table.
        // A second request for it may reclaim idle entries from older
        // directories even when the aggregate budget is completely full.
        const unseen = std.math.maxInt(usize);
        const repeated = self.denied_index.cmpxchgStrong(index, unseen, .monotonic, .monotonic) == null;
        if (!self.reserve(charge, repeated)) {
            _ = self.denied_index.cmpxchgStrong(unseen, index, .monotonic, .monotonic);
            return null;
        }
        const slots = std.heap.page_allocator.alloc(Slot, count) catch {
            self.release(charge);
            return null;
        };
        for (slots) |*item| item.* = .{ .counter = self.counter };
        if (self.slots.cmpxchgStrong(null, slots.ptr, .acq_rel, .acquire)) |existing| {
            std.heap.page_allocator.free(slots);
            self.release(charge);
            return &existing.?[index];
        }
        if (directory) |reader| if (count > 1) self.tryRoutes(&slots[0], reader);
        return &slots[index];
    }

    // One claimant per pinned table. Retry on repeated leaf accesses only,
    // at most once per 64 opportunities. Never delay a reader for a copy.
    fn tryRoutes(self: *HotLeaves, first: *Slot, reader: Reader) void {
        if (first.routes.load(.acquire) != null) return;
        // Don't contend on the retry counter for permanently ineligible tables.
        const count = reader.posting_count;
        if (count < 2 or count > (1024 * 1024) / index_entry_size or
            rounded(count * @sizeOf(Route)) > self.limit / 16) return;
        const busy = std.math.maxInt(u8);
        const remaining = first.route_retry.load(.acquire);
        if (remaining == busy) return;
        if (remaining != 0) {
            _ = first.route_retry.cmpxchgStrong(remaining, remaining - 1, .monotonic, .monotonic);
            return;
        }
        if (first.route_retry.cmpxchgStrong(0, busy, .acq_rel, .acquire) != null) return;
        defer first.route_retry.store(63, .release);
        if (first.routes.load(.acquire) != null) return;
        if (self.copyRoutes(reader)) |routes| first.routes.store(routes, .release);
    }

    fn deinit(self: *HotLeaves, count: usize) void {
        const ptr = self.slots.load(.acquire) orelse return;
        if (ptr[0].owners.fetchSub(1, .acq_rel) != 1) return;
        const slots = ptr[0..count];
        self.releaseRoutes(&slots[0], count);
        var charge = rounded(slots.len * @sizeOf(Slot));
        for (slots) |*item| if (item.phase.load(.acquire) == .ready) {
            self.counter.lock();
            if (item.phase.load(.acquire) != .ready) {
                self.counter.mutex.unlock();
                continue;
            }
            std.debug.assert(item.borrowers == 0);
            self.counter.unlink(item);
            self.counter.mutex.unlock();
            charge += item.value.charge();
            item.value.deinit();
        };
        std.heap.page_allocator.free(slots);
        self.release(charge);
    }
};

/// Experimental scheduler for benchmarks sharing one pinned immutable reader.
pub const WavePostingHints = struct {
    first: ?*Registration = null,
    mutex: std.Io.Mutex = .init,

    pub const Registration = struct {
        planner: *WavePostingHints,
        next: ?*Registration,
        remaining: std.DynamicBitSetUnmanaged,
        alloc: Allocator,

        pub fn retire(self: *Registration, io: std.Io) void {
            const planner = self.planner;
            planner.mutex.lockUncancelable(io);
            var link = &planner.first;
            while (link.* != self) link = &link.*.?.next;
            link.* = self.next;
            planner.mutex.unlock(io);
            self.remaining.deinit(self.alloc);
            self.alloc.destroy(self);
        }
    };

    /// Own a copy of the caller's selections until completion or cancellation.
    pub fn register(self: *@This(), alloc: Allocator, io: std.Io, selected: std.DynamicBitSetUnmanaged) !*Registration {
        const registration = try alloc.create(Registration);
        errdefer alloc.destroy(registration);
        const remaining = try selected.clone(alloc);
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        registration.* = .{ .planner = self, .next = self.first, .remaining = remaining, .alloc = alloc };
        self.first = registration;
        return registration;
    }

    fn wanted(self: *const @This(), i: usize) bool {
        var cursor = self.first;
        while (cursor) |item| : (cursor = item.next) {
            if (item.remaining.isSet(i)) return true;
        }
        return false;
    }

    fn available(self: *const @This(), slot: usize, left_limit: usize, right_limit: usize) ?VerifiedReader.Span {
        if (!self.wanted(slot)) return null;
        var left = slot;
        while (left > left_limit and self.wanted(left - 1)) left -= 1;
        var right = slot;
        while (right < right_limit and self.wanted(right + 1)) right += 1;
        return .{ .before = @intCast(slot - left), .after = @intCast(right - slot) };
    }

    pub fn advise(self: *@This(), io: std.Io, reader: *const VerifiedReader, slot: usize) @import("mapped_checksum_read.zig").Hint {
        if (!reader.canGroupColdEntry(slot)) return .{};
        const bounds = bounds: {
            self.mutex.lockUncancelable(io);
            defer self.mutex.unlock(io);
            break :bounds self.available(slot, slot -| 255, @min(slot + 255, reader.reader.posting_count - 1)) orelse return .{};
        };
        // Directory navigation can itself fault. Inspect immutable entry offsets outside the lock.
        const physical = reader.adjacentWithin(slot, slot - bounds.before, slot + bounds.after, null);
        const claim = claim: {
            self.mutex.lockUncancelable(io);
            defer self.mutex.unlock(io);
            const span = self.available(slot, slot - physical.before, slot + physical.after) orelse return .{};
            var cursor = self.first;
            while (cursor) |item| : (cursor = item.next) {
                item.remaining.setRangeValue(.{ .start = slot - span.before, .end = slot + span.after + 1 }, false);
            }
            break :claim span;
        };
        return reader.adviseAdjacent(slot, claim);
    }
};

test "retiring overlapping posting selections removes only the departing caller" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var planner: WavePostingHints = .{};
    var bits = try std.DynamicBitSetUnmanaged.initEmpty(alloc, 5);
    defer bits.deinit(alloc);
    bits.set(1);
    bits.set(2);
    const first = try planner.register(alloc, io, bits);
    bits.unset(1);
    bits.set(3);
    const second = try planner.register(alloc, io, bits);
    try std.testing.expectEqual(@as(u8, 1), planner.available(2, 0, 4).?.before);
    first.retire(io);
    const span = planner.available(2, 0, 4).?;
    try std.testing.expectEqual(@as(u8, 0), span.before);
    try std.testing.expectEqual(@as(u8, 1), span.after);
    second.retire(io);
    try std.testing.expect(planner.available(2, 0, 4) == null);
}

const TestingSink = struct {
    alloc: Allocator,
    out: std.ArrayListUnmanaged(u8) = .empty,

    pub fn deinit(self: *TestingSink) void {
        self.out.deinit(self.alloc);
    }

    fn len(self: *const TestingSink) usize {
        return self.out.items.len;
    }

    fn appendSlice(self: *TestingSink, bytes: []const u8) !void {
        try self.out.appendSlice(self.alloc, bytes);
    }

    fn writeAt(self: *TestingSink, offset: usize, bytes: []const u8) !void {
        if (offset > self.out.items.len or bytes.len > self.out.items.len - offset) return error.InvalidOffset;
        @memcpy(self.out.items[offset..][0..bytes.len], bytes);
    }
};

fn exerciseSubgroupColumns(alloc: Allocator) !void {
    const set = proto.RaBitQuantizedVectorSet{
        .metric = .cosine,
        .centroid = @constCast(&[_]f32{ 1, 2, 3 }),
        .codes = .{ .count = 4, .width = 1, .data = @constCast(&[_]u64{ 7, 9, 11, 13 }) },
        .code_counts = @constCast(&[_]u32{ 2, 3, 4, 5 }),
        .centroid_distances = @constCast(&[_]f32{ 0.25, 0.5, 0.75, 1 }),
        .quantized_dot_products = @constCast(&[_]f32{ 1.25, 1.5, 1.75, 2 }),
        .centroid_dot_products = @constCast(&[_]f32{ 2.25, 2.5, 2.75, 3 }),
        .centroid_norm = 3.5,
    };
    const ids = [_]u64{ 101, 202, 303, 404 };
    const plan: subgroups.View = .{ .dims = 3, .rows = &.{ 2, 0, 3, 1 }, .ends = &.{ 2, 4 }, .centers = &.{ 1, 0, 0, 0, 1, 0 }, .radii = &.{ 0.1, 0.2 } };
    const expected = try set.encode(alloc);
    defer alloc.free(expected);
    var writer = try Writer.init(alloc, 3, 2);
    defer writer.deinit();
    try writer.appendWithSubgroups(7, &set, std.mem.sliceAsBytes(&ids), &.{}, plan);
    const encoded = try writer.build();
    defer alloc.free(encoded);
    var reader = try VerifiedReader.init(alloc, encoded);
    defer reader.deinit();
    const view = (try reader.get(7)).?;
    try std.testing.expectEqualSlices(u64, &.{ 303, 101, 404, 202 }, view.member_ids);
    try std.testing.expectEqualSlices(u64, &.{ 11, 7, 13, 9 }, view.codes);
    try std.testing.expectEqualSlices(u32, plan.rows, view.subgroup_plan.?.rows);
    var canonical = try view.canonical(alloc);
    defer canonical.deinit(alloc);
    const restored = try canonical.value.encode(alloc);
    defer alloc.free(restored);
    try std.testing.expectEqualSlices(u8, expected, restored);
    const location = reader.entryLocation(7).?;
    var owned = try reader.decodeOwnedEntry(alloc, 7, encoded[@intCast(location.offset)..][0..location.len]);
    defer owned.deinit();
    var reused_sink: TestingSink = .{ .alloc = alloc };
    defer reused_sink.deinit();
    var reused = try StreamingWriter.init(alloc, &reused_sink, 3, 2);
    defer reused.deinit();
    try std.testing.expectEqual(location.len, try reused.appendOwnedNoCopyEntry(&reused_sink, 7, &owned));
    try std.testing.expectError(error.UnsortedQuantizedDirectory, reused.appendOwnedNoCopyEntry(&reused_sink, 7, &owned));
    _ = try reused.finish(&reused_sink);
    try std.testing.expectEqualSlices(u8, encoded, reused_sink.out.items);
    // Verify private bytes independently even after a successful prior reuse.
    owned.encoded[header_size + entry_header_size] ^= 1;
    var corrupt_sink: TestingSink = .{ .alloc = alloc };
    defer corrupt_sink.deinit();
    var corrupt_writer = try StreamingWriter.init(alloc, &corrupt_sink, 3, 2);
    defer corrupt_writer.deinit();
    try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, corrupt_writer.appendOwnedNoCopyEntry(&corrupt_sink, 7, &owned));
    var sink: TestingSink = .{ .alloc = alloc };
    defer sink.deinit();
    var streaming = try StreamingWriter.init(alloc, &sink, 3, 2);
    defer streaming.deinit();
    try streaming.appendWithSubgroups(&sink, 7, &set, std.mem.sliceAsBytes(&ids), &.{}, plan);
    _ = try streaming.finish(&sink);
    try std.testing.expectEqualSlices(u8, encoded, sink.out.items);
}

test "subgroup serving layout reconstructs canonical mutation bytes and streams identically" {
    try exerciseSubgroupColumns(std.testing.allocator);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, exerciseSubgroupColumns, .{});
}

test "streaming quantized directory is byte-compatible with buffered writer" {
    const alloc = std.testing.allocator;
    const set = proto.RaBitQuantizedVectorSet{
        .metric = .cosine,
        .centroid = @constCast(&[_]f32{ 1, 2, 3 }),
        .codes = .{ .count = 2, .width = 1, .data = @constCast(&[_]u64{ 7, 9 }) },
        .code_counts = @constCast(&[_]u32{ 2, 3 }),
        .centroid_distances = @constCast(&[_]f32{ 0.25, 0.5 }),
        .quantized_dot_products = @constCast(&[_]f32{ 1.25, 1.5 }),
        .centroid_dot_products = @constCast(&[_]f32{ 2.25, 2.5 }),
        .centroid_norm = 3.5,
    };
    const member_ids = [_]u64{ 101, 202 };
    const first = [_]f16{ 1, 2, 3 };
    const second = [_]f16{ 4, 5, 6 };
    const first_location: hbc_runtime.NativeResidualLocation = .{
        .reader_generation = 11,
        .reader_shard_id = 2,
        .revision = 31,
        .residual_offset = 4096,
        .residual_len = 19,
        .residual_checksum = 41,
    };
    const second_location: hbc_runtime.NativeResidualLocation = .{
        .reader_generation = 11,
        .reader_shard_id = 3,
        .revision = 32,
        .residual_offset = 8192,
        .residual_len = 23,
        .residual_checksum = 43,
    };
    const projections = [_]hbc_runtime.NativeProjectionBuildValue{
        .{ .bytes = std.mem.sliceAsBytes(&first), .scale = 1, .error_norm = 0.01, .decoded_norm_lower_bound = 3.7, .checksum = Crc32.hash(std.mem.sliceAsBytes(&first)), .residual_location = first_location },
        .{ .bytes = std.mem.sliceAsBytes(&second), .scale = 2, .error_norm = 0.02, .decoded_norm_lower_bound = 8.7, .checksum = Crc32.hash(std.mem.sliceAsBytes(&second)), .residual_location = second_location },
    };

    var buffered = try Writer.init(alloc, 3, 2);
    defer buffered.deinit();
    try std.testing.expectError(error.InvalidQuantizedDirectoryEntry, buffered.appendWithLeafPlanes(7, &set, &.{}, &projections));
    try buffered.appendWithLeafPlanes(7, &set, std.mem.sliceAsBytes(&member_ids), &projections);
    try buffered.append(11, &set);
    const expected = try buffered.build();
    defer alloc.free(expected);

    var sink: TestingSink = .{ .alloc = alloc };
    defer sink.deinit();
    var streaming = try StreamingWriter.init(alloc, &sink, 3, 2);
    defer streaming.deinit();
    try std.testing.expectError(error.InvalidQuantizedDirectoryEntry, streaming.appendWithLeafPlanes(&sink, 7, &set, &.{}, &projections));
    try streaming.appendWithLeafPlanes(&sink, 7, &set, std.mem.sliceAsBytes(&member_ids), &projections);
    try streaming.appendWithLeafPlanes(&sink, 11, &set, &.{}, &.{});
    const finish = try streaming.finish(&sink);
    try std.testing.expectEqual(@as(usize, 0), finish.offset);
    try std.testing.expectEqual(expected.len, finish.len);
    try std.testing.expectEqualSlices(u8, expected, sink.out.items);

    var verified = try VerifiedReader.init(alloc, sink.out.items);
    defer verified.deinit();
    try std.testing.expectEqual(AdmissionStats{
        .max_leaf_vectors = 2,
        .max_unfiltered_scan_bytes = 16,
        .max_filtered_scan_bytes = 12,
    }, verified.admissionStats());
    try std.testing.expectEqual(@as(?u64, 16), verified.scanBytes(7, false));
    try std.testing.expectEqual(@as(?u64, 12), verified.scanBytes(7, true));
    try std.testing.expectEqual(@as(?u64, 0), verified.scanBytes(11, false));
    try std.testing.expectEqual(@as(?u64, null), verified.scanBytes(99, false));
    const view = (try verified.get(7)).?;
    try std.testing.expectEqualSlices(u64, &member_ids, view.member_ids);
    const locations = view.projections.?.residual_locations.?;
    try std.testing.expectEqual(first_location, locations.at(0).?);
    try std.testing.expectEqual(second_location, locations.at(1).?);

    const location = verified.entryLocation(7).?;
    var owned = try verified.decodeOwnedEntry(
        alloc,
        7,
        sink.out.items[@intCast(location.offset)..][0..location.len],
    );
    defer owned.deinit();
    try std.testing.expectEqualSlices(u64, &member_ids, owned.view.member_ids);
    try std.testing.expectEqualSlices(f16, &first, owned.view.projections.?.values[0..first.len]);
    try std.testing.expectEqual(first_location, owned.view.projections.?.residual_locations.?.at(0).?);

    // The warm mapping was verified above, but a subsequent private read is
    // independently authenticated. Never persist bytes on the strength of a
    // different buffer's cached validation result.
    const changed_entry = try alloc.dupe(u8, sink.out.items[@intCast(location.offset)..][0..location.len]);
    defer alloc.free(changed_entry);
    changed_entry[16] ^= 1; // centroid norm: valid layout, incorrect checksum
    try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, verified.decodeOwnedEntry(alloc, 7, changed_entry));

    var cold = try VerifiedReader.init(alloc, sink.out.items);
    defer cold.deinit();
    var cold_owned = try cold.decodeOwnedEntry(alloc, 7, sink.out.items[@intCast(location.offset)..][0..location.len]);
    defer cold_owned.deinit();
    try std.testing.expectEqual(VerifiedReader.unknown, cold.verification[cold.resolveIndex(7).?].load(.acquire));
    try std.testing.expect(try cold.hasProjectedMembers(7));
    try std.testing.expect(!try cold.hasProjectedMembers(11));
    try std.testing.expect(!try cold.hasProjectedMembers(99));
    try std.testing.expect(cold.needsVerificationAt(0));
    // A directory hint is never a successful payload check.
    sink.out.items[@as(usize, @intCast(location.offset)) + 16] ^= 1;
    try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, cold.get(7));
    try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, cold.hasProjectedMembers(7));
}

test "quantized directory persists conservative fallback admission" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 3, 0);
    defer writer.deinit();
    writer.observeFallbackLeaf(9);
    const encoded = try writer.build();
    defer alloc.free(encoded);

    const reader = try Reader.init(encoded);
    try std.testing.expectEqual(AdmissionStats{
        .max_leaf_vectors = 9,
        .max_unfiltered_scan_bytes = 108,
        .max_filtered_scan_bytes = 108,
    }, reader.admissionStats());

    var corrupted = try alloc.dupe(u8, encoded);
    defer alloc.free(corrupted);
    corrupted[40] ^= 1;
    try std.testing.expectError(error.QuantizedDirectoryAdmissionChecksumMismatch, Reader.init(corrupted));

    const unreleased_prototype = try alloc.dupe(u8, encoded);
    defer alloc.free(unreleased_prototype);
    writeU16(unreleased_prototype, 4, 1);
    try std.testing.expectError(error.UnsupportedQuantizedDirectoryVersion, Reader.init(unreleased_prototype));
    writeU16(unreleased_prototype, 4, 2);
    try std.testing.expectError(error.UnsupportedQuantizedDirectoryVersion, Reader.init(unreleased_prototype));
    writeU16(unreleased_prototype, 4, version + 1);
    try std.testing.expectError(error.UnsupportedQuantizedDirectoryVersion, Reader.init(unreleased_prototype));
}

test "quantized directory round trips borrowed aligned views" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 3, 2);
    defer writer.deinit();
    const first = proto.RaBitQuantizedVectorSet{
        .metric = .cosine,
        .centroid = @constCast(&[_]f32{ 1, 2, 3 }),
        .codes = .{ .count = 2, .width = 1, .data = @constCast(&[_]u64{ 7, 9 }) },
        .code_counts = @constCast(&[_]u32{ 2, 3 }),
        .centroid_distances = @constCast(&[_]f32{ 0.25, 0.5 }),
        .quantized_dot_products = @constCast(&[_]f32{ 1.25, 1.5 }),
        .centroid_dot_products = @constCast(&[_]f32{ 2.25, 2.5 }),
        .centroid_norm = 3.5,
    };
    const first_ids = [_]u64{ 101, 202 };
    try writer.appendWithMemberBytes(7, &first, std.mem.sliceAsBytes(&first_ids));
    try writer.append(11, &first);
    const encoded = try writer.build();
    defer alloc.free(encoded);
    const reader = try Reader.init(encoded);
    try std.testing.expect((try reader.get(8)) == null);
    const ids_view = (try reader.get(7)).?;
    try std.testing.expectEqualSlices(u64, &first_ids, ids_view.member_ids);
    const view = (try reader.get(11)).?;
    try std.testing.expectEqual(@as(usize, 0), view.member_ids.len);
    try std.testing.expectEqualSlices(f32, first.centroid, view.centroid);
    try std.testing.expectEqualSlices(u64, first.codes.data, view.codes);
    try std.testing.expectEqualSlices(u32, first.code_counts, view.code_counts);
    try std.testing.expectEqual(first.centroid_norm, view.centroid_norm);
    const borrowed = view.asProto();
    try std.testing.expectEqualSlices(u64, first.codes.data, borrowed.codes.data);
}

test "quantized directory co-locates bounded float16 leaf projections" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 3, 2);
    defer writer.deinit();
    const set = proto.RaBitQuantizedVectorSet{
        .metric = .cosine,
        .centroid = @constCast(&[_]f32{ 1, 2, 3 }),
        .codes = .{ .count = 2, .width = 1, .data = @constCast(&[_]u64{ 7, 9 }) },
        .code_counts = @constCast(&[_]u32{ 2, 3 }),
        .centroid_distances = @constCast(&[_]f32{ 0.25, 0.5 }),
        .quantized_dot_products = @constCast(&[_]f32{ 1.25, 1.5 }),
        .centroid_dot_products = @constCast(&[_]f32{ 2.25, 2.5 }),
        .centroid_norm = 3.5,
    };
    const member_ids = [_]u64{ 101, 202 };
    const first = [_]f16{ 1, 2, 3 };
    const second = [_]f16{ 4, 5, 6 };
    const first_location: hbc_runtime.NativeResidualLocation = .{
        .reader_generation = 11,
        .reader_shard_id = 2,
        .revision = 31,
        .residual_offset = 4096,
        .residual_len = 19,
        .residual_checksum = 41,
    };
    const second_location: hbc_runtime.NativeResidualLocation = .{
        .reader_generation = 12,
        .reader_shard_id = 3,
        .revision = 32,
        .residual_offset = 8192,
        .residual_len = 23,
        .residual_checksum = 43,
    };
    const projections = [_]hbc_runtime.NativeProjectionBuildValue{
        .{ .bytes = std.mem.sliceAsBytes(&first), .scale = 1, .error_norm = 0.01, .decoded_norm_lower_bound = 3.7, .checksum = Crc32.hash(std.mem.sliceAsBytes(&first)), .residual_location = first_location },
        .{ .bytes = std.mem.sliceAsBytes(&second), .scale = 2, .error_norm = 0.02, .decoded_norm_lower_bound = 8.7, .checksum = Crc32.hash(std.mem.sliceAsBytes(&second)), .residual_location = second_location },
    };
    try writer.appendWithLeafPlanes(7, &set, std.mem.sliceAsBytes(&member_ids), &projections);
    const encoded = try writer.build();
    defer alloc.free(encoded);

    var reader = try VerifiedReader.init(alloc, encoded);
    defer reader.deinit();
    reader.mapped_checksum_reads = true;
    try std.testing.expect(reader.needsVerificationAt(0));
    try std.testing.expect(!reader.canGroupColdEntry(0));
    reader.mapped_checksum_reads = false;
    const view = (try reader.get(7)).?;
    const plane = view.projections orelse return error.TestExpectedProjectionPlane;
    try std.testing.expect(plane.validFor(2, 3));
    try std.testing.expectEqualSlices(f16, &first, plane.values[0..3]);
    try std.testing.expectEqualSlices(f16, &second, plane.values[3..6]);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2 }, plane.scales);
    try std.testing.expectEqualSlices(f32, &.{ 0.01, 0.02 }, plane.error_norms);
    try std.testing.expectEqualSlices(f32, &.{ 3.7, 8.7 }, plane.decoded_norm_lower_bounds);
    try plane.validateRow(0);
    try plane.validateRow(1);
    try std.testing.expectEqual(@as(u8, 1), plane.verification.?[0].load(.acquire));
    try std.testing.expect(reader.missingProjectionLeafAt(0) == null);
    const locations = plane.residual_locations orelse return error.TestExpectedResidualLocations;
    try std.testing.expectEqual(first_location, locations.at(0).?);
    try std.testing.expectEqual(second_location, locations.at(1).?);

    // A cold compact scan validates no wide matrix bytes. Corruption in a
    // deferred row must still fail before that row can influence its score.
    const payload_offset = @intFromPtr(plane.values.ptr) - @intFromPtr(encoded.ptr);
    encoded[payload_offset] ^= 1;
    defer encoded[payload_offset] ^= 1;
    var cold = try VerifiedReader.init(alloc, encoded);
    defer cold.deinit();
    const cold_view = (try cold.get(7)).?;
    try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, cold_view.projections.?.validateRow(0));
    try std.testing.expectEqual(@as(u8, 2), cold_view.projections.?.verification.?[0].load(.acquire));
    try cold_view.projections.?.validateRow(1);
}

test "quantized directory preserves omitted l2 protobuf bytes for WAL patches" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 2, 0);
    defer writer.deinit();
    const set = proto.RaBitQuantizedVectorSet{
        .metric = .l2_squared,
        .centroid = @constCast(&[_]f32{ 1, 2 }),
        .codes = .{ .count = 2, .width = 1, .data = @constCast(&[_]u64{ 7, 9 }) },
        .code_counts = @constCast(&[_]u32{ 2, 3 }),
        .centroid_distances = @constCast(&[_]f32{ 0.25, 0.5 }),
        .quantized_dot_products = @constCast(&[_]f32{ 1.25, 1.5 }),
        .centroid_dot_products = @constCast(&[_]f32{}),
        .centroid_norm = 3.5,
    };
    try writer.append(7, &set);
    const encoded = try writer.build();
    defer alloc.free(encoded);
    const reader = try Reader.init(encoded);
    const view = (try reader.get(7)).?;
    try std.testing.expectEqualSlices(f32, &.{ 0, 0 }, view.centroid_dot_products);
    const original = try set.encode(alloc);
    defer alloc.free(original);
    const restored = try view.asProto().encode(alloc);
    defer alloc.free(restored);
    try std.testing.expectEqualSlices(u8, original, restored);
    var sink: TestingSink = .{ .alloc = alloc };
    defer sink.deinit();
    var streaming = try StreamingWriter.init(alloc, &sink, 2, 0);
    defer streaming.deinit();
    try streaming.appendWithLeafPlanes(&sink, 7, &set, &.{}, &.{});
    _ = try streaming.finish(&sink);
    try std.testing.expectEqualSlices(u8, encoded, sink.out.items);
    var verified = try VerifiedReader.init(alloc, sink.out.items);
    defer verified.deinit();
    const location = verified.entryLocation(7).?;
    var owned = try verified.decodeOwnedEntry(alloc, 7, sink.out.items[location.offset..][0..location.len]);
    defer owned.deinit();
    const cold_restored = try owned.view.asProto().encode(alloc);
    defer alloc.free(cold_restored);
    try std.testing.expectEqualSlices(u8, original, cold_restored);
    const wal = @import("posting_wal.zig");
    var next = set;
    next.centroid_norm = 4.5;
    const replacement = try next.encode(alloc);
    defer alloc.free(replacement);
    const patch = try wal.encodeReplacementPatchAlloc(alloc, .quantized_checkpoint, original, replacement);
    defer alloc.free(patch);
    for ([_][]const u8{ restored, cold_restored }) |base| {
        const applied = try wal.applyReplacementPatchAlloc(alloc, patch, base);
        defer alloc.free(applied.replacement);
        try std.testing.expectEqualSlices(u8, replacement, applied.replacement);
    }
    // The representation change that caused the original restart mismatch
    // remains invalid. Current directories must reproduce the original bytes.
    var expanded = set;
    expanded.centroid_dot_products = @constCast(&[_]f32{ 0, 0 });
    const changed_base = try expanded.encode(alloc);
    defer alloc.free(changed_base);
    try std.testing.expectError(error.PostingPatchBaseMismatch, wal.applyReplacementPatchAlloc(alloc, patch, changed_base));
}

test "quantized directory rejects truncation" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 1, 0);
    defer writer.deinit();
    const set = proto.RaBitQuantizedVectorSet{
        .centroid = @constCast(&[_]f32{1}),
        .codes = .{ .count = 1, .width = 1, .data = @constCast(&[_]u64{1}) },
        .code_counts = @constCast(&[_]u32{1}),
        .centroid_distances = @constCast(&[_]f32{1}),
        .quantized_dot_products = @constCast(&[_]f32{1}),
        .centroid_dot_products = @constCast(&[_]f32{1}),
    };
    try writer.append(1, &set);
    const encoded = try writer.build();
    defer alloc.free(encoded);
    try std.testing.expectError(error.InvalidQuantizedDirectory, Reader.init(encoded[0 .. encoded.len - 1]));
}

test "quantized directory authenticates its compact index eagerly" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 1, 0);
    defer writer.deinit();
    const set = proto.RaBitQuantizedVectorSet{
        .centroid = @constCast(&[_]f32{1}),
        .codes = .{ .count = 1, .width = 1, .data = @constCast(&[_]u64{1}) },
        .code_counts = @constCast(&[_]u32{1}),
        .centroid_distances = @constCast(&[_]f32{1}),
        .quantized_dot_products = @constCast(&[_]f32{1}),
        .centroid_dot_products = @constCast(&[_]f32{1}),
    };
    try writer.append(1, &set);
    const encoded = try writer.build();
    defer alloc.free(encoded);
    encoded[encoded.len - index_entry_size] ^= 1;
    try std.testing.expectError(error.QuantizedDirectoryIndexChecksumMismatch, Reader.init(encoded));
}

test "hot posting admission routes share only a pinned mapping and preserve both charges" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 1, 0);
    defer writer.deinit();
    const set = proto.RaBitQuantizedVectorSet{
        .centroid = @constCast(&[_]f32{1}),
        .codes = .{ .count = 1, .width = 1, .data = @constCast(&[_]u64{1}) },
        .code_counts = @constCast(&[_]u32{1}),
        .centroid_distances = @constCast(&[_]f32{1}),
        .quantized_dot_products = @constCast(&[_]f32{1}),
        .centroid_dot_products = @constCast(&[_]f32{1}),
    };
    for ([_]u64{ 5, 12, 99 }) |id| try writer.append(id, &set);
    const encoded = try writer.build();
    defer alloc.free(encoded);
    var budget: HotLeaves.Counter = .{};
    const page = std.heap.pageSize();
    // Initial pressure can deny the route table while leaving room for
    // the slots. A promoted payload then bypasses getSearchAt indefinitely.
    {
        var reader = try VerifiedReader.init(alloc, encoded);
        defer reader.deinit();
        reader.hot.counter = &budget;
        reader.mapped_checksum_reads = true;
        reader.enableHotLeaves(32 * page);
        const pressure = reader.hot.limit - HotLeaves.rounded(3 * @sizeOf(HotLeaves.Slot));
        try std.testing.expect(reader.hot.reserve(pressure, false));
        var pin: hbc_runtime.NativeLeafLease = .{};
        defer pin.release();
        _ = try reader.getSearchAt(1, 12, &pin);
        reader.hot.release(pressure);
        _ = try reader.getSearchAt(1, 12, &pin);
        pin.release();
        pin = .{};
        try std.testing.expect(reader.hotSearchReady(1));
        try std.testing.expect(reader.residentRoutes() == null);
        const before = budget.bytes.load(.acquire);
        for (0..64) |_| _ = reader.resolveIndex(12);
        try std.testing.expect(reader.residentRoutes() == null);
        for (0..64) |_| {
            try std.testing.expectEqual(@as(?usize, 1), reader.resolveSearchIndex(12));
            try std.testing.expect((try reader.borrowResident(1, 12, &pin)) != null);
            pin.release();
            pin = .{};
        }
        try std.testing.expect(reader.residentRoutes() != null);
        try std.testing.expectEqual(before + page, budget.bytes.load(.acquire));
    }
    try std.testing.expectEqual(@as(usize, 0), budget.bytes.load(.acquire));
    {
        var successor = try VerifiedReader.init(alloc, encoded);
        defer successor.deinit();
        successor.hot.counter = &budget;
        successor.mapped_checksum_reads = true;
        successor.enableHotLeaves(32 * page);
        const slots_charge = HotLeaves.rounded(3 * @sizeOf(HotLeaves.Slot));
        {
            var old = try VerifiedReader.init(alloc, encoded);
            defer old.deinit();
            old.hot.counter = &budget;
            old.mapped_checksum_reads = true;
            old.enableHotLeaves(32 * page);
            const pressure = old.hot.limit - slots_charge;
            try std.testing.expect(old.hot.reserve(pressure, false));
            var lease: hbc_runtime.NativeLeafLease = .{};
            defer lease.release();
            _ = try old.getSearchAt(1, 12, &lease);
            try std.testing.expect(old.residentRoutes() == null);
            try std.testing.expect(successor.inheritHotLeaves(&old));
            old.hot.release(pressure);
            // A reused slot can retry after pressure clears. A failed CRC
            // must leave the original mapping and budget intact.
            const last = encoded.len - 1;
            encoded[last] ^= 1;
            for (0..64) |_| _ = old.hot.ensureDirectorySlot(3, 1, old.reader);
            encoded[last] ^= 1;
            try std.testing.expect(old.residentRoutes() == null);
            try std.testing.expectEqual(slots_charge, budget.bytes.load(.acquire));
            try std.testing.expect(old.hot.reserve(pressure, false));
            for (0..63) |_| {
                _ = try successor.getSearchAt(1, 12, &lease);
                try std.testing.expect(lease.ctx == null);
            }
            try std.testing.expect(successor.residentRoutes() == null);
            old.hot.release(pressure);
            const Race = struct {
                start: std.Io.Event = .unset,
                failed: std.atomic.Value(bool) = .init(false),

                fn run(self: *@This(), reader: *VerifiedReader) void {
                    self.start.waitUncancelable(std.testing.io);
                    var pin: hbc_runtime.NativeLeafLease = .{};
                    defer pin.release();
                    _ = reader.getSearchAt(1, 12, &pin) catch {
                        self.failed.store(true, .release);
                        return;
                    };
                    // Both the mapped fallback and the newly installed
                    // table must agree while another caller is publishing.
                    if (reader.resolveIndex(12) != 1 or reader.resolveIndex(13) != null)
                        self.failed.store(true, .release);
                }
            };
            var race: Race = .{};
            {
                var threads: [8]std.Thread = undefined;
                var started: usize = 0;
                defer {
                    race.start.set(std.testing.io);
                    for (threads[0..started]) |thread| thread.join();
                }
                for (&threads, 0..) |*thread, i| {
                    thread.* = try std.Thread.spawn(.{}, Race.run, .{ &race, if (i % 2 == 0) &old else &successor });
                    started += 1;
                }
            }
            try std.testing.expect(!race.failed.load(.acquire));
            try std.testing.expect(successor.residentRoutes() != null);
            try std.testing.expectEqual(successor.residentRoutes().?.ptr, old.residentRoutes().?.ptr);
        }
        const entry = try successor.reader.entryBytes(1);
        try std.testing.expectEqual(slots_charge + page + HotLeaves.entryCharge(entry.len).?, budget.bytes.load(.acquire));
        try std.testing.expectEqual(@as(?usize, 1), successor.resolveIndex(12));
    }
    try std.testing.expectEqual(0, budget.bytes.load(.acquire));
    {
        var successor = try VerifiedReader.init(alloc, encoded);
        defer successor.deinit();
        successor.hot.counter = &budget;
        successor.mapped_checksum_reads = true;
        successor.enableHotLeaves(32 * page);
        {
            var source = try VerifiedReader.init(alloc, encoded);
            defer source.deinit();
            source.hot.counter = &budget;
            source.mapped_checksum_reads = true;
            source.enableHotLeaves(32 * page);
            try std.testing.expect(source.residentRoutes() == null);
            var lease: hbc_runtime.NativeLeafLease = .{};
            defer lease.release();
            _ = try source.getSearchAt(1, 12, &lease);
            try std.testing.expect(source.residentRoutes() != null);
            try std.testing.expectEqual(HotLeaves.rounded(3 * @sizeOf(HotLeaves.Slot)) + page, budget.bytes.load(.acquire));
            try std.testing.expect(successor.inheritHotLeaves(&source));
            try std.testing.expectEqual(source.residentRoutes().?.ptr, successor.residentRoutes().?.ptr);
        }
        for ([_]u64{ 0, 5, 6, 12, 98, 99, 100 }) |id| {
            try std.testing.expectEqual(successor.reader.findIndex(id), successor.resolveIndex(id));
            inline for (.{ false, true }) |filtered| {
                try std.testing.expectEqual(successor.reader.scanBytes(id, filtered), successor.scanBytes(id, filtered));
            }
        }
        // Sharing admission metadata cannot certify a successor's payload.
        try std.testing.expect(successor.needsVerificationAt(1));
        encoded[successor.reader.indexOffset(1) + entry_header_size] ^= 1;
        try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, successor.getAt(1, 12));
    }
    try std.testing.expectEqual(0, budget.bytes.load(.acquire));
    {
        var small = try VerifiedReader.init(alloc, encoded);
        defer small.deinit();
        small.hot.counter = &budget;
        small.mapped_checksum_reads = true;
        small.enableHotLeaves(2 * page);
        var lease: hbc_runtime.NativeLeafLease = .{};
        defer lease.release();
        _ = try small.getSearchAt(0, 5, &lease);
        try std.testing.expect(small.residentRoutes() == null);
        try std.testing.expectEqual(small.reader.scanBytes(5, true), small.scanBytes(5, true));
    }
    try std.testing.expectEqual(0, budget.bytes.load(.acquire));
}

test "adjacent posting hints preserve holes, verified rows, and checksum failures" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 1, 0);
    defer writer.deinit();
    const set = proto.RaBitQuantizedVectorSet{
        .centroid = @constCast(&[_]f32{1}),
        .codes = .{ .count = 1, .width = 1, .data = @constCast(&[_]u64{1}) },
        .code_counts = @constCast(&[_]u32{1}),
        .centroid_distances = @constCast(&[_]f32{1}),
        .quantized_dot_products = @constCast(&[_]f32{1}),
        .centroid_dot_products = @constCast(&[_]f32{1}),
    };
    for (1..7) |id| try writer.append(id, &set);
    const encoded = try writer.build();
    defer alloc.free(encoded);
    var reader = try VerifiedReader.init(alloc, encoded);
    defer reader.deinit();
    try std.testing.expect(!reader.canGroupColdEntry(0));
    reader.mapped_checksum_reads = true;
    var selected = try std.DynamicBitSetUnmanaged.initEmpty(alloc, 6);
    defer selected.deinit(alloc);
    for ([_]usize{ 0, 1, 2, 4, 5 }) |i| {
        try std.testing.expect(reader.canGroupColdEntry(i));
        selected.set(i);
    }
    const group = reader.planAdjacentSpan(&selected, 1);
    try std.testing.expectEqual(@as(u8, 1), group.before);
    try std.testing.expectEqual(@as(u8, 1), group.after);
    try std.testing.expectEqual(@as(usize, 2), selected.count());
    const last = reader.planAdjacentSpan(&selected, 4);
    try std.testing.expectEqual(@as(u8, 0), last.before);
    try std.testing.expectEqual(@as(u8, 1), last.after);
    try std.testing.expectEqual(@as(usize, 0), selected.count());
    // This test uses an owned buffer. Only the Linux mmap fixture issues advice.
    reader.mapped_checksum_reads = false;
    _ = try reader.getAt(1, 2);
    reader.mapped_checksum_reads = true;
    try std.testing.expect(!reader.canGroupColdEntry(1));
    try std.testing.expect(reader.canGroupColdEntry(0));
    reader.mapped_checksum_reads = false;
    encoded[entry_alignment + entry_header_size] ^= 0x80;
    // Advice only influences scheduling. A hit cannot certify an entry.
    try std.testing.expectError(error.InvalidQuantizedDirectory, reader.getAtWithAdvice(0, 2, true));
    try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, reader.getAtWithAdvice(0, 1, true));
    try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, reader.getAt(0, 1));
}

test "quantized directory verifies posting payload lazily" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 1, 0);
    defer writer.deinit();
    const set = proto.RaBitQuantizedVectorSet{
        .centroid = @constCast(&[_]f32{1}),
        .codes = .{ .count = 1, .width = 1, .data = @constCast(&[_]u64{1}) },
        .code_counts = @constCast(&[_]u32{1}),
        .centroid_distances = @constCast(&[_]f32{1}),
        .quantized_dot_products = @constCast(&[_]f32{1}),
        .centroid_dot_products = @constCast(&[_]f32{1}),
    };
    try writer.append(1, &set);
    const encoded = try writer.build();
    defer alloc.free(encoded);
    encoded[entry_alignment + entry_header_size] ^= 0x80;
    var reader = try VerifiedReader.init(alloc, encoded);
    defer reader.deinit();
    try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, reader.get(1));
    try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, reader.get(1));
}

test "L2 append after directory materialization publishes a valid larger checkpoint" {
    const alloc = std.testing.allocator;
    var q = try @import("antfly_vector").quantizer.RaBitQuantizer.init(alloc, 2, 42, .l2_squared);
    defer q.deinit();
    var set = try q.quantize(&.{ 1, 2 }, &.{ 2, 3, 4, 5 }, 2);
    defer set.deinit(alloc);
    // An explicit all-zero L2 centroid-dot plane is also a valid input.
    // Appending must normalize it without leaving a stale count-sized plane.
    set.centroid_dot_products = try alloc.alloc(f32, 2);
    @memset(set.centroid_dot_products, 0);
    try q.quantizeWithSet(&set, &.{ 6, 7 }, 1);
    try std.testing.expectEqual(@as(usize, 3), set.getCount());
    try std.testing.expectEqual(@as(usize, 0), set.centroid_dot_products.len);
    var writer = try Writer.init(alloc, 2, 0);
    defer writer.deinit();
    try writer.append(7, &set);
    const encoded = try writer.build();
    defer alloc.free(encoded);
    const reader = try Reader.init(encoded);
    const view = (try reader.get(7)).?;
    try std.testing.expectEqual(@as(usize, 3), view.centroid_distances.len);
}

test "quantized directory distinguishes memberless extended codes without warming ordinary serving rows" {
    const alloc = std.testing.allocator;
    const dims = 768;
    const n = 168;
    var prng = std.Random.DefaultPrng.init(7);
    const rand = prng.random();
    const vectors = try alloc.alloc(f32, n * dims);
    defer alloc.free(vectors);
    for (vectors) |*v| v.* = rand.floatNorm(f32);
    var q = try @import("antfly_vector").quantizer.RaBitQuantizer.init(alloc, dims, 42, .cosine);
    defer q.deinit();
    var ids: [n]u64 = undefined;
    for (&ids, 0..) |*id, i| id.* = i + 1;
    for ([_]u32{ 0, 4, 8 }) |bits| {
        q.ex_bits = @intCast(bits);
        var set = try q.quantize(&@as([dims]f32, @splat(0.1)), vectors, n);
        defer set.deinit(alloc);
        var writer = try Writer.init(alloc, dims, 2);
        defer writer.deinit();
        try writer.append(1, &set);
        try writer.appendWithMemberBytes(2, &set, std.mem.sliceAsBytes(&ids));
        const bytes = try writer.build();
        defer alloc.free(bytes);
        var reader = try VerifiedReader.init(alloc, bytes);
        defer reader.deinit();
        try std.testing.expect(!try reader.hasScanMembers(1, false));
        try std.testing.expect(!try reader.hasScanMembers(2, true));
        try std.testing.expect(try reader.hasScanMembers(2, false));
        try std.testing.expect(reader.needsVerificationAt(1));
        try std.testing.expectEqualSlices(u64, &ids, (try reader.get(2)).?.member_ids);
    }
}

test "quantized directory discovers 4-bit maintenance coverage without decoding cold entries" {
    const alloc = std.testing.allocator;
    const dims = 768;
    const n = 168;
    var q = try @import("antfly_vector").quantizer.RaBitQuantizer.init(alloc, dims, 42, .cosine);
    defer q.deinit();
    q.ex_bits = 4;
    const vectors = try alloc.alloc(f32, n * dims);
    defer alloc.free(vectors);
    var rng = std.Random.DefaultPrng.init(17);
    for (vectors) |*v| v.* = rng.random().floatNorm(f32);
    var set = try q.quantize(&@as([dims]f32, @splat(0.1)), vectors, n);
    defer set.deinit(alloc);
    var ids: [n]u64 = undefined;
    for (&ids, 0..) |*id, i| id.* = i + 1;
    var writer = try Writer.init(alloc, dims, 2);
    defer writer.deinit();
    var sink: TestingSink = .{ .alloc = alloc };
    defer sink.deinit();
    var streaming = try StreamingWriter.init(alloc, &sink, dims, 2);
    defer streaming.deinit();
    // The routing row has quantized codes but no member IDs.
    for (1..9) |id| {
        try writer.appendWithMemberBytes(id, &set, std.mem.sliceAsBytes(&ids));
        try streaming.appendWithLeafPlanes(&sink, id, &set, std.mem.sliceAsBytes(&ids), &.{});
    }
    try writer.append(9, &set);
    try streaming.appendWithLeafPlanes(&sink, 9, &set, &.{}, &.{});
    _ = try streaming.finish(&sink);
    const bytes = try writer.build();
    defer alloc.free(bytes);
    try std.testing.expectEqualSlices(u8, bytes, sink.out.items);
    // Recreate the old header over the very same rows.
    try std.testing.expectEqual(canonical_routing_width, bytes[7]);
    const legacy = sink.out.items;
    legacy[7] = 0;
    try std.testing.expectError(error.QuantizedDirectoryAdmissionChecksumMismatch, Reader.init(legacy));
    writeU32(legacy, 56, Crc32.hash(legacy[0..56]));
    var old = try VerifiedReader.init(alloc, legacy);
    defer old.deinit();
    var current = try VerifiedReader.init(alloc, bytes);
    defer current.deinit();
    for (0..8) |i| {
        try std.testing.expect(try old.hasScanMembers(i + 1, false));
        try std.testing.expect(!old.needsVerificationAt(i));
        try std.testing.expect(try current.hasScanMembers(i + 1, false));
        try std.testing.expect(!try current.hasScanMembers(i + 1, true));
        try std.testing.expect(current.needsVerificationAt(i));
    }
    try std.testing.expect(!try current.hasScanMembers(9, false));
    try std.testing.expectEqualSlices(u64, &ids, (try current.get(1)).?.member_ids);
    bytes[header_size + entry_header_size] ^= 1;
    var damaged = try VerifiedReader.init(alloc, bytes);
    defer damaged.deinit();
    try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, damaged.get(1));
    try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, damaged.hasScanMembers(1, false));
}

test "adjacent posting hints pair selected 4-bit leaves within the page budget" {
    const alloc = std.testing.allocator;
    const dims = 768;
    const n = 168;
    var prng = std.Random.DefaultPrng.init(3);
    const rand = prng.random();
    const vectors = try alloc.alloc(f32, n * dims);
    defer alloc.free(vectors);
    for (vectors) |*v| v.* = rand.floatNorm(f32);
    var q = try @import("antfly_vector").quantizer.RaBitQuantizer.init(alloc, dims, 42, .cosine);
    defer q.deinit();
    q.ex_bits = 4;
    var set = try q.quantize(&@as([dims]f32, @splat(0.1)), vectors, n);
    defer set.deinit(alloc);
    try std.testing.expect(set.hasEx());
    var member_ids: [n]u64 = undefined;
    for (&member_ids, 0..) |*id, i| id.* = 100 + i;

    var buffered = try Writer.init(alloc, dims, 2);
    defer buffered.deinit();
    for (1..6) |id| try buffered.appendWithMemberBytes(id, &set, std.mem.sliceAsBytes(&member_ids));
    const encoded = try buffered.build();
    defer alloc.free(encoded);
    var reader = try VerifiedReader.init(alloc, encoded);
    defer reader.deinit();
    var selected = try std.DynamicBitSetUnmanaged.initFull(alloc, 5);
    defer selected.deinit(alloc);
    selected.unset(3);
    // The original ceiling cannot cover two typical extended leaves.
    try std.testing.expectEqual(@as(u8, 0), reader.planAdjacentSpan(&selected, 0).after);
    selected.set(0);
    reader.benchmark_span = 256 * 1024;
    try std.testing.expectEqual(@as(u8, 1), reader.planAdjacentSpan(&selected, 0).after);
    try std.testing.expectEqual(@as(usize, 2), selected.count());
    try std.testing.expectEqual(@as(u8, 0), reader.planAdjacentSpan(&selected, 2).after);
    try std.testing.expect(selected.isSet(4));
    for (0..5) |i| try std.testing.expectEqual(@as(u32, 4), (try reader.getAt(i, i + 1)).ex_bits);
}

test "quantized directory carries extended RaBitQ columns through both writers" {
    const alloc = std.testing.allocator;
    const dims = 16;
    const n = 6;
    var prng = std.Random.DefaultPrng.init(3);
    const rand = prng.random();
    const vectors = try alloc.alloc(f32, n * dims);
    defer alloc.free(vectors);
    for (vectors) |*v| v.* = rand.floatNorm(f32);
    var q = try @import("antfly_vector").quantizer.RaBitQuantizer.init(alloc, dims, 42, .cosine);
    defer q.deinit();
    q.ex_bits = 4;
    var set = try q.quantize(&@as([dims]f32, @splat(0.1)), vectors, n);
    defer set.deinit(alloc);
    try std.testing.expect(set.hasEx());
    var member_ids: [n]u64 = undefined;
    for (&member_ids, 0..) |*id, i| id.* = 100 + i;

    var buffered = try Writer.init(alloc, dims, 2);
    defer buffered.deinit();
    try buffered.appendWithMemberBytes(7, &set, std.mem.sliceAsBytes(&member_ids));
    const expected = try buffered.build();
    defer alloc.free(expected);

    var sink: TestingSink = .{ .alloc = alloc };
    defer sink.deinit();
    var streaming = try StreamingWriter.init(alloc, &sink, dims, 2);
    defer streaming.deinit();
    try streaming.appendWithLeafPlanes(&sink, 7, &set, std.mem.sliceAsBytes(&member_ids), &.{});
    _ = try streaming.finish(&sink);
    try std.testing.expectEqualSlices(u8, expected, sink.out.items);

    const reader = try Reader.init(expected);
    const view = (try reader.get(7)).?;
    try std.testing.expectEqual(@as(u32, 4), view.ex_bits);
    const borrowed = view.asProto();
    try std.testing.expect(borrowed.hasEx());
    try std.testing.expectEqualSlices(u64, set.ex_codes, borrowed.ex_codes);
    try std.testing.expectEqualSlices(f32, set.ex_factors, borrowed.ex_factors);
    // Scan admission charges the extra columns.
    try std.testing.expect(reader.scanBytes(7, false).? >= exColumnBytes(&set));

    // Reordering for a serving layout moves extended rows with their codes.
    const rows = [_]u32{ 5, 4, 3, 2, 1, 0 };
    var reordered = try reorderSet(alloc, &set, &rows, false);
    defer reordered.deinit(alloc);
    try std.testing.expectEqualSlices(u8, set.exCode(5), reordered.exCode(0));
    var back = try reorderSet(alloc, &reordered, &rows, true);
    defer back.deinit(alloc);
    try std.testing.expectEqualSlices(u64, set.ex_codes, back.ex_codes);

    // A set claiming extended codes without complete columns is rejected.
    var broken = try set.clone(alloc);
    defer broken.deinit(alloc);
    broken.ex_factors = broken.ex_factors[0 .. broken.ex_factors.len - 2];
    var w2 = try Writer.init(alloc, dims, 2);
    defer w2.deinit();
    try std.testing.expectError(error.InvalidQuantizedDirectoryEntry, w2.append(9, &broken));
    broken.ex_factors.len += 2;
}

fn orderedTestSet() proto.RaBitQuantizedVectorSet {
    return proto.RaBitQuantizedVectorSet{
        .metric = .cosine,
        .centroid = @constCast(&[_]f32{ 1, 2, 3 }),
        .codes = .{ .count = 2, .width = 1, .data = @constCast(&[_]u64{ 7, 9 }) },
        .code_counts = @constCast(&[_]u32{ 2, 3 }),
        .centroid_distances = @constCast(&[_]f32{ 0.25, 0.5 }),
        .quantized_dot_products = @constCast(&[_]f32{ 1.25, 1.5 }),
        .centroid_dot_products = @constCast(&[_]f32{ 2.25, 2.5 }),
        .centroid_norm = 3.5,
    };
}

test "ordered posting single selected entry respects contention and still verifies corruption" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 3, 2);
    defer writer.deinit();
    const set = orderedTestSet();
    try writer.append(5, &set);
    try writer.append(7, &set);
    const encoded = try writer.build();
    defer alloc.free(encoded);
    var dir = try VerifiedReader.init(alloc, encoded);
    defer dir.deinit();
    dir.mapped_checksum_reads = true;
    try dir.enableOrderedReads();
    const loc = dir.entryLocation(7).?;
    const Source = struct {
        bytes: []const u8,
        offset: usize,
        len: usize,
        calls: usize = 0,
        fn cold(_: []const u8) ?bool {
            return false;
        }
        fn warm(_: []const u8) ?bool {
            return true;
        }
        fn tryReadAllAt(self: *@This(), out: []u8, start: usize) !bool {
            try std.testing.expectEqual(self.offset, start);
            try std.testing.expectEqual(self.len, out.len);
            self.calls += 1;
            if (self.calls == 1) return error.EndOfStream;
            @memset(out, 0);
            return true;
        }
    };
    var source = Source{ .bytes = encoded, .offset = @intCast(loc.offset), .len = loc.len };
    const io = std.testing.io;
    try std.testing.expectEqual(0, try dir.readSelectedWithProbe(alloc, 1, &source, io, Source.cold));
    dir.selected_reads = true;
    try std.testing.expectEqual(0, try dir.readSelectedWithProbe(alloc, 1, &source, io, Source.warm));
    try std.testing.expect(dir.pending[1].tryLock());
    try std.testing.expectEqual(0, try dir.readSelectedWithProbe(alloc, 1, &source, io, Source.cold));
    dir.pending[1].unlock();
    try std.testing.expectError(error.EndOfStream, dir.readSelectedWithProbe(alloc, 1, &source, io, Source.cold));
    try std.testing.expectEqual(loc.len, try dir.readSelectedWithProbe(alloc, 1, &source, io, Source.cold));
    try std.testing.expectEqual(2, source.calls);
    try std.testing.expect(dir.needsVerificationAt(1));
    encoded[@intCast(loc.offset)] ^= 1;
    try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, dir.getAt(1, 7));
    _ = try dir.getAt(0, 5);
}

test "ordered posting selection density bounds sparse reads and preserves narrow controls" {
    var recent: [4]std.atomic.Value(u64) = @splat(.init(0));
    try std.testing.expect(!VerifiedReader.clusteredSelection(&recent, 31));
    try std.testing.expect(!VerifiedReader.clusteredSelection(&recent, 31));
    try std.testing.expect(!VerifiedReader.clusteredSelection(&recent, 32));
    try std.testing.expect(VerifiedReader.clusteredSelection(&recent, 0));
    try std.testing.expect(!VerifiedReader.clusteredSelection(&recent, 128));
    try std.testing.expect(!VerifiedReader.clusteredSelection(&recent, 0));
    try std.testing.expect(VerifiedReader.clusteredSelection(&recent, 33));
    try std.testing.expect(!VerifiedReader.clusteredSelection(&recent, 1 << 20));
    const wide = 1024 * 1024;
    const small = VerifiedReader.ordered_limit;
    try std.testing.expectEqual(small, VerifiedReader.selectedSpan(wide, 0, 0));
    try std.testing.expectEqual(small, VerifiedReader.selectedSpan(wide, 8, 1));
    try std.testing.expectEqual(small, VerifiedReader.selectedSpan(wide, 256, 31));
    try std.testing.expectEqual(wide, VerifiedReader.selectedSpan(wide, 256, 32));
    try std.testing.expectEqual(small, VerifiedReader.selectedSpan(small, 256, 256));
}

test "ordered posting reads widen contiguous spans without crossing a hole" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 3, 2);
    defer writer.deinit();
    const set = orderedTestSet();
    const total = 5000;
    for (1..total + 1) |id| try writer.append(id, &set);
    const encoded = try writer.build();
    defer alloc.free(encoded);
    const Source = struct {
        dir: *VerifiedReader,
        limit: usize,
        largest: usize = 0,

        pub fn check(_: *@This()) !void {}
        pub fn read(self: *@This(), offset: usize, out: []u8) !void {
            const hole = self.dir.locationAt(total / 2).?;
            try std.testing.expect(out.len <= self.limit);
            try std.testing.expect(offset + out.len <= hole.offset or offset >= hole.offset + hole.len);
            self.largest = @max(self.largest, out.len);
            @memcpy(out, self.dir.reader.data[offset..][0..out.len]);
        }
    };
    var stats: [2]VerifiedReader.ReadStats = undefined;
    for ([_]usize{ VerifiedReader.ordered_limit, 1024 * 1024 }, &stats) |limit, *result| {
        var reader = try VerifiedReader.init(alloc, encoded);
        defer reader.deinit();
        reader.mapped_checksum_reads = true;
        try reader.enableOrderedReads();
        var bits = try std.DynamicBitSetUnmanaged.initFull(alloc, total);
        defer bits.deinit(alloc);
        bits.unset(total / 2);
        var src = Source{ .dir = &reader, .limit = limit };
        result.* = try reader.readOrderedBounded(alloc, std.testing.io, &bits, &src, limit);
        try std.testing.expectEqual(@as(usize, 0), bits.count());
        for (0..total) |n| try std.testing.expectEqual(n == total / 2, reader.needsVerificationAt(n));
        if (limit > VerifiedReader.ordered_limit) try std.testing.expect(src.largest > VerifiedReader.ordered_limit);
    }
    try std.testing.expectEqual(stats[0].bytes, stats[1].bytes);
    try std.testing.expect(stats[1].calls < stats[0].calls);

    // Force a handoff at every extent. Re-enter with the same pending
    // bitmap, but new worker and buffer ownership. Include a singleton tail.
    {
        const Pause = struct {
            pub fn shouldYield(_: @This()) bool {
                return true;
            }
        };
        var sliced = try VerifiedReader.init(alloc, encoded);
        defer sliced.deinit();
        sliced.mapped_checksum_reads = true;
        try sliced.enableOrderedReads();
        var remaining = try std.DynamicBitSetUnmanaged.initFull(alloc, total);
        defer remaining.deinit(alloc);
        remaining.unset(total / 2);
        var src = Source{ .dir = &sliced, .limit = VerifiedReader.ordered_limit };
        var bytes: usize = 0;
        var calls: usize = 0;
        while (true) {
            const prior = remaining.count();
            const part = try sliced.readOrderedSlice(alloc, std.testing.io, &remaining, &src, src.limit, Pause{});
            try std.testing.expectEqual(1, part.calls);
            try std.testing.expect(remaining.count() < prior);
            try std.testing.expectEqual(0, sliced.active.load(.acquire));
            for (sliced.pending) |*claim| {
                try std.testing.expect(claim.tryLock());
                claim.unlock();
            }
            bytes += part.bytes;
            calls += part.calls;
            if (!part.yielded) break;
        }
        try std.testing.expectEqual(stats[0].bytes, bytes);
        try std.testing.expectEqual(stats[0].calls, calls);
        try std.testing.expectEqual(0, remaining.count());
        for (0..total) |n| try std.testing.expectEqual(n == total / 2, sliced.needsVerificationAt(n));
        remaining.set(total / 2);
        // This is now the only selected entry. Use a source without a hole.
        const Final = struct {
            data: []const u8,
            pub fn check(_: @This()) !void {}
            pub fn read(self: @This(), offset: usize, out: []u8) !void {
                @memcpy(out, self.data[offset..][0..out.len]);
            }
        };
        const last = try sliced.readOrderedSlice(alloc, std.testing.io, &remaining, Final{ .data = encoded }, src.limit, Pause{});
        try std.testing.expect(!last.yielded and last.calls == 1 and remaining.count() == 0);
    }

    // With just enough scratch for the original span, a wide reader must
    // finish the short prefix, release all claims on OOM and allow retry.
    var reader = try VerifiedReader.init(alloc, encoded);
    defer reader.deinit();
    reader.mapped_checksum_reads = true;
    try reader.enableOrderedReads();
    var bits = try std.DynamicBitSetUnmanaged.initFull(alloc, total);
    defer bits.deinit(alloc);
    bits.unset(2);
    bits.unset(total / 2);
    const scratch = try alloc.alloc(u8, VerifiedReader.ordered_limit);
    defer alloc.free(scratch);
    var fixed = std.heap.FixedBufferAllocator.init(scratch);
    var src = Source{ .dir = &reader, .limit = 1024 * 1024 };
    const partial = try reader.readOrderedBounded(fixed.allocator(), std.testing.io, &bits, &src, src.limit);
    try std.testing.expectEqual(@as(usize, 1), partial.calls);
    try std.testing.expectEqual(@as(usize, total - 4), bits.count());
    try std.testing.expectEqual(@as(usize, 0), fixed.end_index);
    for (reader.pending) |*claim| {
        try std.testing.expect(claim.tryLock());
        claim.unlock();
    }
    const retry = try reader.readOrderedBounded(alloc, std.testing.io, &bits, &src, src.limit);
    try std.testing.expectEqual(@as(usize, 0), bits.count());
    try std.testing.expectEqual(stats[1].bytes, partial.bytes + retry.bytes + reader.locationAt(2).?.len);
    for (0..total) |n| try std.testing.expectEqual(n == 2 or n == total / 2, reader.needsVerificationAt(n));
}

test "ordered posting reads coordinate eight callers and release claims on failure" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 3, 2);
    defer writer.deinit();
    const set = orderedTestSet();
    for (1..6) |id| try writer.append(id, &set);
    const encoded = try writer.build();
    defer alloc.free(encoded);
    var reader = try VerifiedReader.init(alloc, encoded);
    defer reader.deinit();
    reader.mapped_checksum_reads = true;
    try reader.enableOrderedReads();
    const Source = struct {
        dir: *VerifiedReader,
        calls: std.atomic.Value(u32) = .init(0),
        failed: std.atomic.Value(bool) = .init(false),
        entered: std.atomic.Value(u32) = .init(0),
        fault: enum { read_error, cancel, none } = .read_error,
        release: std.Io.Event = .unset,

        pub fn check(self: *@This()) !void {
            if (self.fault == .cancel and self.calls.load(.acquire) > 0) return error.Cancelled;
        }

        pub fn read(self: *@This(), offset: usize, out: []u8) !void {
            if (self.fault == .read_error) return error.InjectedReadError;
            _ = self.calls.fetchAdd(1, .acq_rel);
            if (self.fault == .none) self.release.waitUncancelable(std.testing.io);
            const hole = self.dir.locationAt(2).?;
            if (out.len > VerifiedReader.ordered_limit or (offset < hole.offset + hole.len and offset + out.len > hole.offset)) return error.CrossedUnselectedSlot;
            @memcpy(out, self.dir.reader.data[offset..][0..out.len]);
        }

        fn run(self: *@This(), selected: *std.DynamicBitSetUnmanaged) void {
            _ = self.entered.fetchAdd(1, .release);
            _ = self.dir.readOrdered(std.testing.allocator, std.testing.io, selected, self) catch {
                self.failed.store(true, .release);
                return;
            };
        }
    };
    var source = Source{ .dir = &reader };
    var selected = try std.DynamicBitSetUnmanaged.initFull(alloc, 5);
    defer selected.deinit(alloc);
    selected.unset(2);
    const io = std.testing.io;
    try std.testing.expectError(error.InvalidOrderedReadSetup, reader.readOrderedBounded(alloc, io, &selected, &source, 0));
    try std.testing.expectError(error.InvalidOrderedReadSetup, reader.readOrderedBounded(alloc, io, &selected, &source, 1024 * 1024 + 1));
    // Pause another caller immediately after it claims slot zero.
    // A competing caller must start at the disjoint range, leaving
    // slot one for the paused owner. Abort before verifying any slot.
    {
        const Probe = struct {
            offset: ?usize = null,
            pub fn check(_: *@This()) !void {}
            pub fn read(self: *@This(), offset: usize, _: []u8) !void {
                self.offset = offset;
                return error.InjectedReadError;
            }
        };
        var probe = Probe{};
        try std.testing.expect(reader.pending[0].tryLock());
        defer reader.pending[0].unlock();
        try std.testing.expectError(error.InjectedReadError, reader.readOrdered(alloc, io, &selected, &probe));
        try std.testing.expectEqual(reader.locationAt(3).?.offset, probe.offset.?);
        try std.testing.expectEqual(@as(usize, 4), selected.count());
    }
    try std.testing.expectError(error.InjectedReadError, reader.readOrderedBounded(alloc, io, &selected, &source, 1024 * 1024));
    try std.testing.expectError(error.InjectedReadError, reader.readOrdered(alloc, io, &selected, &source));
    source.fault = .cancel;
    try std.testing.expectError(error.Cancelled, reader.readOrdered(alloc, io, &selected, &source));
    try std.testing.expectEqual(@as(usize, 4), selected.count());
    source.fault = .none;
    source.calls.store(0, .release);
    var bits: [8]std.DynamicBitSetUnmanaged = undefined;
    var initialized: usize = 0;
    defer for (bits[0..initialized]) |*b| b.deinit(alloc);
    {
        var threads: [8]std.Thread = undefined;
        var started: usize = 0;
        defer {
            source.release.set(io);
            for (threads[0..started]) |t| t.join();
        }
        for (&threads, &bits) |*t, *b| {
            b.* = try selected.clone(alloc);
            initialized += 1;
            t.* = try std.Thread.spawn(.{}, Source.run, .{ &source, b });
            started += 1;
        }
        while (source.entered.load(.acquire) < 8) std.atomic.spinLoopHint();
    }
    try std.testing.expect(!source.failed.load(.acquire));
    try std.testing.expectEqual(@as(u32, 2), source.calls.load(.acquire));
    for (bits) |b| try std.testing.expectEqual(@as(usize, 0), b.count());
    try std.testing.expect(reader.needsVerificationAt(2));
    // The resident, verified entries must leave this selection without
    // another read. An unverified hole remains eligible for verification.
    reader.refill_evicted = true;
    try std.testing.expect(!reader.wantsOrderedRead(0));
    try std.testing.expect(reader.wantsOrderedRead(2));
    try std.testing.expect(!reader.wantsOrderedRead(reader.verification.len));
    try std.testing.expectEqual(@as(usize, 0), (try reader.readOrdered(alloc, io, &selected, &source)).calls);
    selected.set(2);
    try std.testing.expectEqual(@as(usize, 0), (try reader.readOrdered(alloc, io, &selected, &source)).calls);
    try std.testing.expect(reader.needsVerificationAt(2));

    // Same slots, different generation. No claim or CRC state carries over.
    var successor = try VerifiedReader.init(alloc, encoded);
    defer successor.deinit();
    successor.mapped_checksum_reads = true;
    try successor.enableOrderedReads();
    const off = successor.locationAt(1).?.offset;
    encoded[off] ^= 1;
    defer encoded[off] ^= 1;
    selected.unset(2);
    selected.set(0);
    selected.set(1);
    source.dir = &successor;
    successor.refill_evicted = true;
    try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, successor.readOrdered(alloc, io, &selected, &source));
    try std.testing.expect(!successor.wantsOrderedRead(1));
    try std.testing.expectEqual(0, successor.adviseEvicted(1).bytes);
    try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, successor.getAt(1, 2));
}

test "hot posting copies share a hard budget across generations and refuse corrupt promotions" {
    const alloc = std.testing.allocator;
    const dims = 16;
    const n = 6;
    var prng = std.Random.DefaultPrng.init(3);
    const random = prng.random();
    var vectors: [n * dims]f32 = undefined;
    for (&vectors) |*v| v.* = random.floatNorm(f32);
    var q = try @import("antfly_vector").quantizer.RaBitQuantizer.init(alloc, dims, 42, .cosine);
    defer q.deinit();
    q.ex_bits = 4;
    var set = try q.quantize(&@as([dims]f32, @splat(0.1)), &vectors, n);
    defer set.deinit(alloc);
    var ids = [_]u64{ 1, 2, 3, 4, 5, 6 };
    var writer = try Writer.init(alloc, dims, 2);
    defer writer.deinit();
    try writer.appendWithMemberBytes(7, &set, std.mem.sliceAsBytes(&ids));
    const data = try writer.build();
    defer alloc.free(data);
    ids[0] = 100;
    var next_writer = try Writer.init(alloc, dims, 2);
    defer next_writer.deinit();
    try next_writer.appendWithMemberBytes(7, &set, std.mem.sliceAsBytes(&ids));
    const next = try next_writer.build();
    defer alloc.free(next);
    var used: HotLeaves.Counter = .{};
    const limit = 3 * std.heap.pageSize();
    {
        var successor = try VerifiedReader.init(alloc, next);
        defer successor.deinit();
        successor.hot.counter = &used;
        successor.mapped_checksum_reads = true;
        successor.enableHotLeaves(limit);
        {
            var old = try VerifiedReader.init(alloc, data);
            defer old.deinit();
            old.hot.counter = &used;
            old.mapped_checksum_reads = true;
            old.enableHotLeaves(limit);
            // Maintenance verification must not count as an access.
            _ = try old.getAt(0, 7);
            try std.testing.expectEqual(0, used.bytes.load(.acquire));
            var mapped_lease: hbc_runtime.NativeLeafLease = .{};
            const mapped = try old.getSearchAt(0, 7, &mapped_lease);
            defer mapped_lease.release();
            const Race = struct {
                start: std.Io.Event = .unset,
                failed: std.atomic.Value(bool) = .init(false),

                fn run(self: *@This(), reader: *VerifiedReader, expected: View) void {
                    self.start.waitUncancelable(std.testing.io);
                    for (0..8) |_| {
                        var lease: hbc_runtime.NativeLeafLease = .{};
                        defer lease.release();
                        const actual = reader.getSearchAt(0, 7, &lease) catch {
                            self.failed.store(true, .release);
                            return;
                        };
                        if (!std.mem.eql(u64, expected.member_ids, actual.member_ids) or
                            !std.mem.eql(u64, expected.ex_codes, actual.ex_codes))
                            self.failed.store(true, .release);
                    }
                }
            };
            var race: Race = .{};
            {
                var threads: [8]std.Thread = undefined;
                var started: usize = 0;
                defer {
                    race.start.set(std.testing.io);
                    for (threads[0..started]) |thread| thread.join();
                }
                for (&threads) |*thread| {
                    thread.* = try std.Thread.spawn(.{}, Race.run, .{ &race, &old, mapped });
                    started += 1;
                }
            }
            try std.testing.expect(!race.failed.load(.acquire));
            var copied_lease: hbc_runtime.NativeLeafLease = .{};
            const copied = try old.getSearchAt(0, 7, &copied_lease);
            defer copied_lease.release();
            try std.testing.expect(mapped.codes.ptr != copied.codes.ptr);
            var identity_lease: hbc_runtime.NativeLeafLease = .{};
            try std.testing.expectError(error.InvalidQuantizedDirectory, old.borrowResident(0, 8, &identity_lease));
            try std.testing.expect(identity_lease.ctx == null);
            const resident = (try old.borrowResident(0, 7, &identity_lease)).?;
            try std.testing.expectEqual(copied.codes.ptr, resident.codes.ptr);
            identity_lease.release();
            try std.testing.expectEqualSlices(u64, mapped.ex_codes, copied.ex_codes);
            try std.testing.expectEqualSlices(f32, mapped.ex_factors, copied.ex_factors);
            try std.testing.expectEqualSlices(u64, mapped.member_ids, copied.member_ids);
            try std.testing.expectError(error.InvalidQuantizedDirectory, old.getSearchAt(0, 9, &mapped_lease));
            try std.testing.expect(!successor.inheritHotLeaves(&old));
            {
                var same = try VerifiedReader.init(alloc, data);
                defer same.deinit();
                same.hot.counter = &used;
                same.mapped_checksum_reads = true;
                same.enableHotLeaves(limit);
                try std.testing.expect(!same.hotSearchReady(0));
                try std.testing.expect(same.inheritHotLeaves(&old));
                try std.testing.expect(same.hotSearchReady(0));
                try std.testing.expect(same.needsVerificationAt(0));
                try std.testing.expect(!same.canGroupColdEntry(0));
                try std.testing.expect(!same.wantsOrderedRead(0));
                var shared: hbc_runtime.NativeLeafLease = .{};
                defer shared.release();
                try std.testing.expectEqual(copied.codes.ptr, (try same.getSearchAt(0, 7, &shared)).codes.ptr);
                try std.testing.expect(!same.inheritHotLeaves(&old));
            }
            var fresh_lease: hbc_runtime.NativeLeafLease = .{};
            const fresh = try successor.getSearchAt(0, 7, &fresh_lease);
            defer fresh_lease.release();
            try std.testing.expectEqual(100, fresh.member_ids[0]);
            try std.testing.expectEqual(fresh.codes.ptr, (try successor.getSearchAt(0, 7, &mapped_lease)).codes.ptr);
            try std.testing.expectEqual(limit, used.bytes.load(.acquire));
            var retained_lease: hbc_runtime.NativeLeafLease = .{};
            const retained = try old.getSearchAt(0, 7, &retained_lease);
            defer retained_lease.release();
            try std.testing.expectEqual(copied.codes.ptr, retained.codes.ptr);
            try std.testing.expectEqual(1, retained.member_ids[0]);
            // Both readers remain alive. Only releasing both borrowers
            // makes this copy reclaimable by the competing generation.
            copied_lease.release();
            copied_lease = .{};
            try std.testing.expect(!used.replace(limit, std.heap.pageSize()));
            retained_lease.release();
            retained_lease = .{};
            var other: hbc_runtime.NativeLeafLease = .{};
            defer other.release();
            const promoted = try successor.getSearchAt(0, 7, &other);
            try std.testing.expect(promoted.codes.ptr != fresh.codes.ptr);
            try std.testing.expect(!old.hotSearchReady(0));
            try std.testing.expectEqual(100, promoted.member_ids[0]);
            try std.testing.expectEqual(limit, used.bytes.load(.acquire));
        }
        // The successor has one table and one idle payload. A new
        // generation with a two-page limit cannot allocate even a table
        // until it has demonstrated reuse. The first touch must leave
        // the serving generation intact.
        {
            var newer: HotLeaves = .{ .counter = &used, .limit = 2 * std.heap.pageSize() };
            defer newer.deinit(1);
            var inherited = try VerifiedReader.init(alloc, next);
            defer inherited.deinit();
            inherited.hot.counter = &used;
            inherited.mapped_checksum_reads = true;
            inherited.enableHotLeaves(limit);
            try std.testing.expect(inherited.inheritHotLeaves(&successor));
            try std.testing.expect(!inherited.canGroupColdEntry(0));
            try std.testing.expect(newer.ensureSlot(1, 0) == null);
            try std.testing.expect(successor.hotSearchReady(0));
            try std.testing.expect(newer.ensureSlot(1, 0) != null);
            try std.testing.expect(!successor.hotSearchReady(0));
            try std.testing.expect(inherited.canGroupColdEntry(0));
            try std.testing.expect(inherited.wantsOrderedRead(0));
            var expired: hbc_runtime.NativeLeafLease = .{};
            try std.testing.expect((try inherited.borrowResident(0, 7, &expired)) == null);
            try std.testing.expectEqual(100, (try inherited.getAt(0, 7)).member_ids[0]);
            try std.testing.expect(!inherited.needsVerificationAt(0));
            try std.testing.expectEqual(newer.limit, used.bytes.load(.acquire));
            try std.testing.expectEqual(HotLeaves.Counter.retry_stride - 1, used.bypass.load(.monotonic));
            for (1..HotLeaves.Counter.retry_stride) |_| try std.testing.expect(!newer.reserve(std.heap.pageSize(), true));
            try std.testing.expect(used.permitReplacement());
        }
        try std.testing.expectEqual(std.heap.pageSize(), used.bytes.load(.acquire));
        // A promoted row snapshot must compete for the same pages as a
        // classic scoring view, without evicting a live scoring lease.
        {
            const chunk = try row_delta.Chunk.build(alloc, .{ .incarnation = 71, .leaf = 7, .origin = 11 }, 12, 12, &ids, &set);
            defer chunk.release();
            var snapshot = try row_delta.Snapshot.init(alloc, chunk.identity, 12, 10, &.{.{ .chunk = chunk, .start = 0, .len = n }});
            defer snapshot.deinit();
            var rows = HotRows.init(limit);
            rows.hot.counter = &used;
            defer rows.deinit();
            try std.testing.expect(try rows.borrow(&snapshot) == null);
            try std.testing.expectEqual(std.heap.pageSize(), used.bytes.load(.acquire));
            const scan = (try rows.borrow(&snapshot)).?;
            try std.testing.expectEqual(limit, used.bytes.load(.acquire));
            try std.testing.expectEqualSlices(u64, &ids, scan.member_ids);
            const copy = scan.row_snapshot.?.runs[0].chunk.view;
            try std.testing.expectEqualSlices(u64, set.ex_codes, copy.ex_codes);
            try std.testing.expectEqualSlices(f32, set.ex_factors, copy.ex_factors);
            var classic_lease: hbc_runtime.NativeLeafLease = .{};
            defer classic_lease.release();
            _ = try successor.getSearchAt(0, 7, &classic_lease);
            try std.testing.expect(classic_lease.ctx == null);
            try std.testing.expect(!used.replace(limit, std.heap.pageSize()));
            scan.lease.release();
            _ = try successor.getSearchAt(0, 7, &classic_lease);
            try std.testing.expect(classic_lease.ctx != null);
            try std.testing.expect(try rows.borrow(&snapshot) == null);
        }
        // Force reclamation independent of the retry stride left by the
        // row victim. The corruption check must run on a fresh promotion.
        try std.testing.expect(used.replace(limit, 2 * std.heap.pageSize()));
        successor.hot.release(2 * std.heap.pageSize());
        try std.testing.expectEqual(std.heap.pageSize(), used.bytes.load(.acquire));
        var corrupt_lease: hbc_runtime.NativeLeafLease = .{};
        next[entry_alignment + entry_header_size] ^= 1;
        try std.testing.expectError(error.QuantizedDirectoryChecksumMismatch, successor.getSearchAt(0, 7, &corrupt_lease));
        try std.testing.expectEqual(std.heap.pageSize(), used.bytes.load(.acquire));
    }
    try std.testing.expectEqual(0, used.bytes.load(.acquire));
}

test "hot posting admission preserves useful copies when a replacement cannot fit" {
    const page = std.heap.pageSize();
    var budget: HotLeaves.Counter = .{};
    const count = 9;
    var cache = HotLeaves{ .counter = &budget, .limit = HotLeaves.rounded(count * @sizeOf(HotLeaves.Slot)) + count * page };
    defer cache.deinit(count);
    const slots = try seedHotLeaves(&cache, count, page);
    const before = budget.bytes.load(.acquire);
    // An allocation requiring nine evictions exceeds a single reclaim turn.
    try std.testing.expect(!cache.reserve(cache.limit - before + 9 * page, true));
    try std.testing.expectEqual(before, budget.bytes.load(.acquire));
    for (slots) |*slot| try std.testing.expectEqual(HotLeaves.Slot.Phase.ready, slot.phase.load(.acquire));
    // Two pinned entries also prevent an eight-page replacement.
    var pins = [_]hbc_runtime.NativeLeafLease{ .{}, .{} };
    defer for (&pins) |*pin| pin.release();
    for (&pins, 0..) |*pin, i| try std.testing.expect(slots[i].pin(pin));
    try std.testing.expect(!cache.reserve(cache.limit - before + 8 * page, true));
    try std.testing.expectEqual(before, budget.bytes.load(.acquire));
    const amount = cache.limit - before + 7 * page;
    try std.testing.expect(cache.reserve(amount, true));
    defer cache.release(amount);
    try std.testing.expectEqual(cache.limit, budget.bytes.load(.acquire));
    for (slots, 0..) |*slot, i| try std.testing.expectEqual(i < 2, slot.phase.load(.acquire) == .ready);
}

test "hot posting admission favors reused serving data over speculative copies" {
    const page = std.heap.pageSize();
    var budget: HotLeaves.Counter = .{};
    var cache = HotLeaves{ .counter = &budget, .limit = HotLeaves.rounded(3 * @sizeOf(HotLeaves.Slot)) + 3 * page };
    defer cache.deinit(3);
    const slots = try seedHotLeaves(&cache, 3, page);
    const amount = cache.limit - budget.bytes.load(.acquire) + page;
    try std.testing.expect(cache.reserve(amount, true));
    defer cache.release(amount);
    try std.testing.expectEqual(HotLeaves.Slot.Phase.ready, slots[0].phase.load(.acquire));
    try std.testing.expectEqual(HotLeaves.Slot.Phase.seen, slots[1].phase.load(.acquire));
    try std.testing.expectEqual(HotLeaves.Slot.Phase.ready, slots[2].phase.load(.acquire));
    try std.testing.expectEqual(cache.limit, budget.bytes.load(.acquire));
    // Without another hit the old entry loses protection on the next turn.
    try std.testing.expect(budget.replace(cache.limit, page));
    defer cache.release(page);
    try std.testing.expectEqual(HotLeaves.Slot.Phase.seen, slots[0].phase.load(.acquire));
}

test "hot posting admission reclaims a speculative tail before cascading across serving leaves" {
    const page = std.heap.pageSize();
    var budget: HotLeaves.Counter = .{};
    const count = 12;
    var cache = HotLeaves{ .counter = &budget, .limit = HotLeaves.rounded(count * @sizeOf(HotLeaves.Slot)) + count * page };
    defer cache.deinit(count);
    const slots = try seedHotLeaves(&cache, count, page);
    for (slots) |*slot| {
        slot.recent = true;
        slot.reused = true;
    }
    // One new promotion evicts slot zero. Recreate an unproven entry
    // in the same slot and let the next scan reclaim it.
    try std.testing.expect(cache.reserve(page, true));
    try std.testing.expectEqual(HotLeaves.Slot.Phase.seen, slots[0].phase.load(.acquire));
    const storage = try std.heap.page_allocator.alignedAlloc(u8, .fromByteUnits(entry_alignment), page);
    slots[0].value = .{ .directory = .{ .alloc = std.heap.page_allocator, .encoded = storage, .view = undefined } };
    slots[0].phase.store(.ready, .release);
    slots[0].borrowers = 1;
    var lease = slots[0].makeLease();
    lease.release();
    try std.testing.expect(cache.reserve(page, true));
    defer cache.release(page);
    for (slots[1..]) |*slot| try std.testing.expectEqual(HotLeaves.Slot.Phase.ready, slot.phase.load(.acquire));
    try std.testing.expectEqual(HotLeaves.Slot.Phase.seen, slots[0].phase.load(.acquire));
}

test "hot posting admission reserves concurrent multi-leaf replacements exactly once" {
    const page = std.heap.pageSize();
    const count = 8;
    const limit = HotLeaves.rounded(count * @sizeOf(HotLeaves.Slot)) + count * page;
    var budget: HotLeaves.Counter = .{};
    var cache = HotLeaves{ .counter = &budget, .limit = limit };
    defer cache.deinit(count);
    const slots = try seedHotLeaves(&cache, count, page);
    var pin: hbc_runtime.NativeLeafLease = .{};
    try std.testing.expect(slots[0].pin(&pin));
    defer pin.release();
    const Race = struct {
        start: std.Io.Event = .unset,
        won: std.atomic.Value(usize) = .init(0),
        fn run(self: *@This(), counter: *HotLeaves.Counter, cap: usize, bytes: usize) void {
            self.start.waitUncancelable(std.testing.io);
            if (counter.replace(cap, bytes)) _ = self.won.fetchAdd(1, .monotonic);
        }
    };
    var race = Race{};
    {
        var threads: [4]std.Thread = undefined;
        var started: usize = 0;
        defer {
            race.start.set(std.testing.io);
            for (threads[0..started]) |thread| thread.join();
        }
        for (&threads) |*thread| {
            thread.* = try std.Thread.spawn(.{}, Race.run, .{ &race, &budget, limit, 3 * page });
            started += 1;
        }
    }
    const won = race.won.load(.acquire);
    defer cache.release(won * 3 * page);
    try std.testing.expectEqual(2, won);
    try std.testing.expectEqual(limit, budget.bytes.load(.acquire));
    try std.testing.expectEqual(HotLeaves.Slot.Phase.ready, slots[0].phase.load(.acquire));
    try std.testing.expectEqual(HotLeaves.Slot.Phase.ready, slots[7].phase.load(.acquire));
}

test "hot posting admission accounts for both surplus and partial free space" {
    const page = std.heap.pageSize();
    var budget: HotLeaves.Counter = .{};
    const table = HotLeaves.rounded(@sizeOf(HotLeaves.Slot));
    for ([_]usize{ 1, 3 }) |pages| {
        var cache = HotLeaves{ .counter = &budget, .limit = table + 3 * page };
        {
            defer cache.deinit(1);
            const slot = &(try seedHotLeaves(&cache, 1, pages * page))[0];
            const charge = (4 - pages) * page;
            try std.testing.expect(cache.reserve(charge, true));
            defer cache.release(charge);
            try std.testing.expectEqual(HotLeaves.Slot.Phase.seen, slot.phase.load(.acquire));
            try std.testing.expectEqual(table + charge, budget.bytes.load(.acquire));
        }
        try std.testing.expectEqual(0, budget.bytes.load(.acquire));
    }
}

fn seedHotLeaves(cache: *HotLeaves, count: usize, bytes: usize) ![]HotLeaves.Slot {
    for (0..count) |i| {
        const slot = cache.ensureSlot(count, i) orelse return error.OutOfMemory;
        if (!cache.reserve(bytes, false)) return error.OutOfMemory;
        const storage = std.heap.page_allocator.alignedAlloc(u8, .fromByteUnits(entry_alignment), bytes) catch |err| {
            cache.release(bytes);
            return err;
        };
        slot.value = .{ .directory = .{ .alloc = std.heap.page_allocator, .encoded = storage, .view = undefined } };
        slot.phase.store(.ready, .release);
        slot.borrowers = 1;
        slot.reused = i == 0;
        slot.recent = slot.reused;
        var lease = slot.makeLease();
        lease.release();
    }
    return cache.slots.load(.acquire).?[0..count];
}

test "ordered posting refill admits bounded sparse frontiers without changing dense admission" {
    const plan = VerifiedReader.acceptsFlatPlan;
    try std.testing.expect(!plan(0, 64, true));
    try std.testing.expect(!plan(25000, 1, true));
    try std.testing.expect(!plan(25000, 15, true));
    try std.testing.expect(!plan(25000, 512, false));
    try std.testing.expect(plan(25000, 512, true));
    try std.testing.expect(plan(524288, 16, true));
    try std.testing.expect(!plan(524289, 16, true));
    try std.testing.expect(plan(16, 2, false));
    try std.testing.expect(plan(16, 2, true));
}
