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

//! Merge a split GGUF checkpoint (`<name>-00001-of-000NN.gguf`, `-00002-...`,
//! ...) into a single GGUF file.
//!
//! Every mmap-based GGUF consumer in this runtime (`models/mapped_gguf.zig`,
//! session loaders, the export tooling) carries exactly one `gguf_path` and
//! mmaps exactly one file. Rather than teach each consumer to stitch shards
//! together, a pulled split checkpoint is assembled into one file up front
//! and every downstream path stays split-agnostic.
//!
//! The merged file's metadata is shard 1's metadata with the `split.*` keys
//! removed; its tensor table is every shard's tensor infos concatenated in
//! shard order, with offsets and alignment recomputed from scratch (so the
//! merged file need not reuse any shard's original byte layout). Tensor
//! payloads are copied shard-by-shard in bounded chunks: no shard, nor the
//! output file, is ever read or held in memory in full.
const std = @import("std");
const format = @import("format.zig");
const tensor_types = @import("tensor_types.zig");
const writer = @import("writer.zig");
const c_file = @import("../util/c_file.zig");

pub const MergeError = error{
    NotASplitGguf,
    NotFirstShard,
    InvalidShardCount,
    ShardCountMismatch,
    MissingSplitTensorsCount,
    TensorCountMismatch,
};

/// Raised by `verifyMergedOutput` when a merged file re-parses but fails a
/// post-write integrity check. `mergeSplitGguf` itself never produces a file
/// that fails these checks; they exist to catch corruption between that
/// write and the caller's later decision to delete the source shards.
pub const VerifyError = error{
    UnmergedSplitMetadata,
};

pub const MergeStats = struct {
    shard_count: u32,
    tensor_count: usize,
    output_bytes: u64,
};

/// A merged file re-parsed and validated from the bytes actually on disk,
/// independent of the in-memory stats `mergeSplitGguf` returned when it
/// wrote them. `sha256` is the lowercase hex digest of the whole file.
pub const VerifiedMerge = struct {
    tensor_count: usize,
    output_bytes: u64,
    sha256: [64]u8,
};

/// Re-parse and validate a file written by `mergeSplitGguf` before a caller
/// deletes the shards it was built from: its tensor count must equal
/// `expected_tensor_count` (normally the `tensor_count` `mergeSplitGguf`
/// just returned), no `split.*` metadata key may have survived, and every
/// tensor's data range must fit inside the file.
pub fn verifyMergedOutput(
    allocator: std.mem.Allocator,
    output_path: []const u8,
    expected_tensor_count: usize,
) !VerifiedMerge {
    var region = try c_file.MmapRegion.init(allocator, output_path);
    defer region.deinit();
    var parsed = try format.parse(allocator, region.data);
    defer parsed.deinit(allocator);

    if (parsed.tensors.len != expected_tensor_count) return MergeError.TensorCountMismatch;
    for (parsed.metadata) |entry| {
        if (std.mem.startsWith(u8, entry.key, "split.")) return VerifyError.UnmergedSplitMetadata;
    }
    try format.validateTensorDataRanges(&parsed, region.data.len);

    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(region.data, &digest, .{});
    return .{
        .tensor_count = parsed.tensors.len,
        .output_bytes = region.data.len,
        .sha256 = std.fmt.bytesToHex(digest, .lower),
    };
}

/// The decomposed `-00001-of-00003.gguf` suffix of a split shard's file name.
/// Exported so callers that select and group Hub files (`registry/download.zig`)
/// share this exact parse with the merge it then performs.
pub const SplitName = struct {
    /// Everything before the shard index, e.g. "Qwen4-35B-A3B-Q4_K_M".
    prefix: []const u8,
    shard_index: u32,
    shard_count: u32,
    index_width: usize,
    count_width: usize,

    pub fn pathFor(self: SplitName, allocator: std.mem.Allocator, dir: []const u8, shard_index: u32) ![]u8 {
        var index_buf: [20]u8 = undefined;
        var count_buf: [20]u8 = undefined;
        const index_str = zeroPad(&index_buf, shard_index, self.index_width);
        const count_str = zeroPad(&count_buf, self.shard_count, self.count_width);
        const name = try std.fmt.allocPrint(allocator, "{s}-{s}-of-{s}.gguf", .{ self.prefix, index_str, count_str });
        defer allocator.free(name);
        return std.fs.path.join(allocator, &.{ dir, name });
    }
};

/// Parse the "-<index>-of-<count>.gguf" suffix off a split shard's base name.
/// Returns null for a name that is not a split shard (e.g. an ordinary,
/// unsplit GGUF file).
pub fn parseSplitName(name: []const u8) ?SplitName {
    if (!std.mem.endsWith(u8, name, ".gguf")) return null;
    const without_ext = name[0 .. name.len - ".gguf".len];

    const of_at = std.mem.lastIndexOf(u8, without_ext, "-of-") orelse return null;
    const count_str = without_ext[of_at + "-of-".len ..];
    if (count_str.len == 0 or !allDigits(count_str)) return null;

    const before = without_ext[0..of_at];
    const dash_at = std.mem.lastIndexOfScalar(u8, before, '-') orelse return null;
    const index_str = before[dash_at + 1 ..];
    if (index_str.len == 0 or !allDigits(index_str)) return null;

    const shard_index = std.fmt.parseInt(u32, index_str, 10) catch return null;
    const shard_count = std.fmt.parseInt(u32, count_str, 10) catch return null;
    if (shard_count == 0 or shard_index == 0 or shard_index > shard_count) return null;

    return .{
        .prefix = before[0..dash_at],
        .shard_index = shard_index,
        .shard_count = shard_count,
        .index_width = index_str.len,
        .count_width = count_str.len,
    };
}

fn allDigits(s: []const u8) bool {
    for (s) |c| if (!std.ascii.isDigit(c)) return false;
    return true;
}

/// Format `value` into `buf` as decimal, left-padded with '0' to at least
/// `width` digits (wider if `value` itself needs more digits). `buf` must be
/// at least `max(width, 10)` bytes.
fn zeroPad(buf: []u8, value: u32, width: usize) []const u8 {
    var digit_buf: [10]u8 = undefined;
    const digits = std.fmt.bufPrint(&digit_buf, "{d}", .{value}) catch unreachable;
    const total = @max(width, digits.len);
    const pad = total - digits.len;
    @memset(buf[0..pad], '0');
    std.mem.copyForwards(u8, buf[pad..total], digits);
    return buf[0..total];
}

fn findUintMetadata(metadata: []const format.MetadataEntry, key: []const u8) ?u64 {
    for (metadata) |entry| {
        if (!std.mem.eql(u8, entry.key, key)) continue;
        return switch (entry.value) {
            .u8 => |v| v,
            .u16 => |v| v,
            .u32 => |v| v,
            .u64 => |v| v,
            .i8 => |v| if (v >= 0) @intCast(v) else null,
            .i16 => |v| if (v >= 0) @intCast(v) else null,
            .i32 => |v| if (v >= 0) @intCast(v) else null,
            .i64 => |v| if (v >= 0) @intCast(v) else null,
            else => null,
        };
    }
    return null;
}

/// One mmapped shard, kept open from header-parse time through the data-copy
/// pass so its file descriptor stays valid for `copyFileRange`.
const Shard = struct {
    region: c_file.MmapRegion,
    parsed: format.File,

    fn deinit(self: *Shard, allocator: std.mem.Allocator) void {
        self.parsed.deinit(allocator);
        self.region.deinit();
    }

    fn openFile(self: *const Shard) std.Io.File {
        return .{ .handle = self.region.fd, .flags = .{ .nonblocking = false } };
    }
};

/// Merge the split GGUF checkpoint named by `first_shard_path` (its
/// `-00001-of-000NN.gguf` shard) into a single valid GGUF file at
/// `output_path`. The destination is written atomically: a partially merged
/// file is never visible at `output_path`.
pub fn mergeSplitGguf(
    allocator: std.mem.Allocator,
    io: std.Io,
    first_shard_path: []const u8,
    output_path: []const u8,
) !MergeStats {
    const dir = std.fs.path.dirname(first_shard_path) orelse ".";
    const base = std.fs.path.basename(first_shard_path);
    const split_name = parseSplitName(base) orelse return MergeError.NotASplitGguf;
    if (split_name.shard_index != 1) return MergeError.NotFirstShard;
    if (split_name.shard_count == 0) return MergeError.InvalidShardCount;

    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const shards = try arena.alloc(Shard, split_name.shard_count);
    var shards_opened: usize = 0;
    defer {
        var i = shards_opened;
        while (i > 0) {
            i -= 1;
            shards[i].deinit(arena);
        }
    }

    for (0..split_name.shard_count) |i| {
        const shard_index: u32 = @intCast(i + 1);
        const path = if (shard_index == 1)
            try arena.dupe(u8, first_shard_path)
        else
            try split_name.pathFor(arena, dir, shard_index);

        var region = try c_file.MmapRegion.init(arena, path);
        errdefer region.deinit();
        region.preserveFileCacheOnDeinit();
        var parsed = if (shard_index == 1)
            try format.parse(arena, region.data)
        else
            try format.parseStructure(arena, region.data);
        errdefer parsed.deinit(arena);
        try format.validateTensorDataRanges(&parsed, region.data.len);

        shards[i] = .{ .region = region, .parsed = parsed };
        shards_opened = i + 1;
    }

    const first = &shards[0].parsed;
    const declared_split_count = findUintMetadata(first.metadata, "split.count") orelse return MergeError.MissingSplitTensorsCount;
    if (declared_split_count != split_name.shard_count) return MergeError.ShardCountMismatch;
    const declared_tensor_total = findUintMetadata(first.metadata, "split.tensors.count") orelse
        return MergeError.MissingSplitTensorsCount;

    // Merged metadata is shard 1's metadata, minus every `split.*` key.
    var merged_metadata = std.ArrayListUnmanaged(format.MetadataEntry).empty;
    for (first.metadata) |entry| {
        if (std.mem.startsWith(u8, entry.key, "split.")) continue;
        try merged_metadata.append(arena, entry);
    }

    // Tensor specs for the merged header, and where each tensor's payload
    // currently lives, in shard order.
    var tensor_specs = std.ArrayListUnmanaged(writer.TensorSpec).empty;
    const SourceLocation = struct { shard: usize, data_offset: u64, byte_len: u64 };
    var sources = std.ArrayListUnmanaged(SourceLocation).empty;

    for (shards, 0..) |shard, shard_idx| {
        for (shard.parsed.tensors) |tensor| {
            try tensor_specs.append(arena, .{
                .name = tensor.name,
                .dimensions = tensor.dimensions,
                .tensor_type = tensor.tensor_type,
            });
            const byte_len = tensor_types.byteLen(tensor.tensor_type, tensor.dimensions) orelse
                return error.UnsupportedTensorType;
            try sources.append(arena, .{ .shard = shard_idx, .data_offset = tensor.data_offset, .byte_len = byte_len });
        }
    }

    if (tensor_specs.items.len != declared_tensor_total) return MergeError.TensorCountMismatch;

    var layout = try writer.buildLayout(arena, merged_metadata.items, tensor_specs.items);
    defer layout.deinit(arena);

    const out_dir = try std.Io.Dir.cwd().createDirPathOpen(io, std.fs.path.dirname(output_path) orelse ".", .{});
    defer out_dir.close(io);
    var staged = try out_dir.createFileAtomic(io, std.fs.path.basename(output_path), .{ .replace = true });
    defer staged.deinit(io);

    try staged.file.writeStreamingAll(io, layout.header_bytes);
    const data_region_offset = std.mem.alignForward(usize, layout.header_bytes.len, @intCast(layout.alignment));
    try writeZeroPadding(io, staged.file, data_region_offset - layout.header_bytes.len);

    var scratch: [1024 * 1024]u8 = undefined;
    var current_offset: u64 = 0;
    for (sources.items, layout.offsets) |source, target_offset| {
        if (target_offset < current_offset) return error.InvalidTensorOffset;
        try writeZeroPadding(io, staged.file, @intCast(target_offset - current_offset));
        try copyFileRange(io, staged.file, shards[source.shard].openFile(), source.data_offset, source.byte_len, &scratch);
        current_offset = target_offset + source.byte_len;
    }

    try staged.replace(io);

    return .{
        .shard_count = split_name.shard_count,
        .tensor_count = tensor_specs.items.len,
        .output_bytes = data_region_offset + current_offset,
    };
}

fn copyFileRange(io: std.Io, dest: std.Io.File, source: std.Io.File, offset: u64, len: u64, scratch: []u8) !void {
    var written: u64 = 0;
    while (written < len) {
        const chunk = scratch[0..@intCast(@min(scratch.len, len - written))];
        try c_file.readRegionFromFd(source.handle, chunk, offset + written);
        try dest.writeStreamingAll(io, chunk);
        written += chunk.len;
    }
}

fn writeZeroPadding(io: std.Io, file: std.Io.File, count: usize) !void {
    if (count == 0) return;
    var buf: [4096]u8 = @as([4096]u8, @splat(0));
    var remaining = count;
    while (remaining > 0) {
        const chunk = @min(remaining, buf.len);
        try file.writeStreamingAll(io, buf[0..chunk]);
        remaining -= chunk;
    }
}

test "parseSplitName accepts a standard three-shard suffix" {
    const parsed = parseSplitName("Qwen4-35B-A3B-Q4_K_M-00001-of-00003.gguf").?;
    try std.testing.expectEqualStrings("Qwen4-35B-A3B-Q4_K_M", parsed.prefix);
    try std.testing.expectEqual(@as(u32, 1), parsed.shard_index);
    try std.testing.expectEqual(@as(u32, 3), parsed.shard_count);
    try std.testing.expectEqual(@as(usize, 5), parsed.index_width);
    try std.testing.expectEqual(@as(usize, 5), parsed.count_width);
}

test "parseSplitName rejects non-split and malformed names" {
    try std.testing.expect(parseSplitName("plain-model.gguf") == null);
    try std.testing.expect(parseSplitName("model-of-00003.gguf") == null);
    try std.testing.expect(parseSplitName("model-00001-of-.gguf") == null);
    try std.testing.expect(parseSplitName("model-00005-of-00003.gguf") == null);
    try std.testing.expect(parseSplitName("model-00000-of-00003.gguf") == null);
}

test "pathFor regenerates sibling shard names with the same zero padding" {
    const parsed = parseSplitName("model-00001-of-00003.gguf").?;
    const allocator = std.testing.allocator;
    const path = try parsed.pathFor(allocator, "/tmp/models", 2);
    defer allocator.free(path);
    try std.testing.expectEqualStrings("/tmp/models/model-00002-of-00003.gguf", path);
}
