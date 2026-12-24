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

//! End-to-end tests for `merge.zig` against small synthetic multi-shard
//! GGUF files written to a real temp directory (the merge function mmaps
//! and pread()s real file descriptors, so an in-memory fixture cannot
//! exercise it).

const std = @import("std");
const format = @import("format.zig");
const merge = @import("merge.zig");

const MetaValue = union(enum) {
    string: []const u8,
    u32: u32,
};

const MetaFixture = struct {
    key: []const u8,
    value: MetaValue,
};

const TensorFixture = struct {
    name: []const u8,
    dims: []const u64,
    data: []const f32,
};

fn appendLe(comptime T: type, allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), value: T) !void {
    var buf: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &buf, value, .little);
    try data.appendSlice(allocator, &buf);
}

fn appendString(allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    try appendLe(u64, allocator, data, value.len);
    try data.appendSlice(allocator, value);
}

/// Build the bytes of one GGUF shard: `metadata` entries followed by
/// `tensors`, laid out with the default 32-byte alignment.
fn buildShardBytes(allocator: std.mem.Allocator, metadata: []const MetaFixture, tensors: []const TensorFixture) ![]u8 {
    var data = std.ArrayListUnmanaged(u8).empty;
    errdefer data.deinit(allocator);

    try data.appendSlice(allocator, "GGUF");
    try appendLe(u32, allocator, &data, 3);
    try appendLe(u64, allocator, &data, tensors.len);
    try appendLe(u64, allocator, &data, metadata.len);

    for (metadata) |entry| {
        try appendString(allocator, &data, entry.key);
        switch (entry.value) {
            .string => |s| {
                try appendLe(u32, allocator, &data, 8); // MetadataValueType.string
                try appendString(allocator, &data, s);
            },
            .u32 => |v| {
                try appendLe(u32, allocator, &data, 4); // MetadataValueType.u32
                try appendLe(u32, allocator, &data, v);
            },
        }
    }

    var offsets = try allocator.alloc(u64, tensors.len);
    defer allocator.free(offsets);
    var cursor: u64 = 0;
    for (tensors, 0..) |tensor, i| {
        offsets[i] = cursor;
        cursor += tensor.data.len * @sizeOf(f32);
        if (cursor % 32 != 0) cursor += 32 - (cursor % 32);
    }

    for (tensors, offsets) |tensor, offset| {
        try appendString(allocator, &data, tensor.name);
        try appendLe(u32, allocator, &data, @intCast(tensor.dims.len));
        for (tensor.dims) |dim| try appendLe(u64, allocator, &data, dim);
        try appendLe(u32, allocator, &data, 0); // KnownTensorType.F32
        try appendLe(u64, allocator, &data, offset);
    }

    while (data.items.len % 32 != 0) try data.append(allocator, 0);
    const data_region_start = data.items.len;
    for (tensors, offsets) |tensor, offset| {
        while (data.items.len < data_region_start + offset) try data.append(allocator, 0);
        try data.appendSlice(allocator, std.mem.sliceAsBytes(tensor.data));
    }

    return data.toOwnedSlice(allocator);
}

fn writeShard(io: std.Io, dir: std.Io.Dir, allocator: std.mem.Allocator, name: []const u8, metadata: []const MetaFixture, tensors: []const TensorFixture) !void {
    const bytes = try buildShardBytes(allocator, metadata, tensors);
    defer allocator.free(bytes);
    try dir.writeFile(io, .{ .sub_path = name, .data = bytes });
}

test "mergeSplitGguf combines tensors from every shard and strips split.* metadata" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const tmp_path = path_buf[0..try tmp.dir.realPath(io, &path_buf)];

    const shared_metadata = [_]MetaFixture{
        .{ .key = "general.architecture", .value = .{ .string = "qwen4exp" } },
        .{ .key = "general.name", .value = .{ .string = "merge-fixture" } },
        .{ .key = "split.count", .value = .{ .u32 = 2 } },
        .{ .key = "split.tensors.count", .value = .{ .u32 = 2 } },
    };
    const tensor_a_data = [_]f32{ 1.0, 2.0, 3.0, 4.0 };
    const tensor_b_data = [_]f32{ -1.0, -2.0, -3.0, -4.0, -5.0, -6.0 };

    // Shard 1: metadata-only, no tensors (mirrors the real release's layout).
    try writeShard(io, tmp.dir, allocator, "model-00001-of-00002.gguf", &shared_metadata, &.{});
    // Shard 2: every tensor.
    try writeShard(io, tmp.dir, allocator, "model-00002-of-00002.gguf", &.{}, &.{
        .{ .name = "blk.0.weight", .dims = &.{ 2, 2 }, .data = &tensor_a_data },
        .{ .name = "blk.1.weight", .dims = &.{ 3, 2 }, .data = &tensor_b_data },
    });

    const first_shard_path = try std.fs.path.join(allocator, &.{ tmp_path, "model-00001-of-00002.gguf" });
    defer allocator.free(first_shard_path);
    const output_path = try std.fs.path.join(allocator, &.{ tmp_path, "model.gguf" });
    defer allocator.free(output_path);

    const stats = try merge.mergeSplitGguf(allocator, io, first_shard_path, output_path);
    try std.testing.expectEqual(@as(u32, 2), stats.shard_count);
    try std.testing.expectEqual(@as(usize, 2), stats.tensor_count);

    const merged_bytes = try tmp.dir.readFileAlloc(io, "model.gguf", allocator, .limited(1024 * 1024));
    defer allocator.free(merged_bytes);

    var parsed = try format.parse(allocator, merged_bytes);
    defer parsed.deinit(allocator);

    for (parsed.metadata) |entry| {
        try std.testing.expect(!std.mem.startsWith(u8, entry.key, "split."));
    }
    try std.testing.expectEqualStrings("qwen4exp", (findMeta(parsed.metadata, "general.architecture") orelse return error.TestFailed).string);
    try std.testing.expectEqualStrings("merge-fixture", (findMeta(parsed.metadata, "general.name") orelse return error.TestFailed).string);

    try std.testing.expectEqual(@as(usize, 2), parsed.tensors.len);
    try std.testing.expectEqualStrings("blk.0.weight", parsed.tensors[0].name);
    try std.testing.expectEqualStrings("blk.1.weight", parsed.tensors[1].name);

    const tensor_a_bytes = merged_bytes[parsed.tensors[0].data_offset .. parsed.tensors[0].data_offset + tensor_a_data.len * @sizeOf(f32)];
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&tensor_a_data), tensor_a_bytes);
    const tensor_b_bytes = merged_bytes[parsed.tensors[1].data_offset .. parsed.tensors[1].data_offset + tensor_b_data.len * @sizeOf(f32)];
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&tensor_b_data), tensor_b_bytes);
}

test "mergeSplitGguf spreads tensors across three shards in shard order" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const tmp_path = path_buf[0..try tmp.dir.realPath(io, &path_buf)];

    const metadata = [_]MetaFixture{
        .{ .key = "general.architecture", .value = .{ .string = "qwen4exp" } },
        .{ .key = "split.count", .value = .{ .u32 = 3 } },
        .{ .key = "split.tensors.count", .value = .{ .u32 = 2 } },
    };
    const tensor_a = [_]f32{ 10.0, 20.0 };
    const tensor_b = [_]f32{ 30.0, 40.0, 50.0 };

    try writeShard(io, tmp.dir, allocator, "qwen-00001-of-00003.gguf", &metadata, &.{});
    try writeShard(io, tmp.dir, allocator, "qwen-00002-of-00003.gguf", &.{}, &.{.{ .name = "blk.0", .dims = &.{2}, .data = &tensor_a }});
    try writeShard(io, tmp.dir, allocator, "qwen-00003-of-00003.gguf", &.{}, &.{.{ .name = "blk.1", .dims = &.{3}, .data = &tensor_b }});

    const first_shard_path = try std.fs.path.join(allocator, &.{ tmp_path, "qwen-00001-of-00003.gguf" });
    defer allocator.free(first_shard_path);
    const output_path = try std.fs.path.join(allocator, &.{ tmp_path, "qwen-merged.gguf" });
    defer allocator.free(output_path);

    const stats = try merge.mergeSplitGguf(allocator, io, first_shard_path, output_path);
    try std.testing.expectEqual(@as(u32, 3), stats.shard_count);
    try std.testing.expectEqual(@as(usize, 2), stats.tensor_count);

    const merged_bytes = try tmp.dir.readFileAlloc(io, "qwen-merged.gguf", allocator, .limited(1024 * 1024));
    defer allocator.free(merged_bytes);
    var parsed = try format.parse(allocator, merged_bytes);
    defer parsed.deinit(allocator);

    try std.testing.expectEqualStrings("blk.0", parsed.tensors[0].name);
    try std.testing.expectEqualStrings("blk.1", parsed.tensors[1].name);
}

test "mergeSplitGguf rejects a declared split.tensors.count that does not match the shards" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const tmp_path = path_buf[0..try tmp.dir.realPath(io, &path_buf)];

    const metadata = [_]MetaFixture{
        .{ .key = "general.architecture", .value = .{ .string = "qwen4exp" } },
        .{ .key = "split.count", .value = .{ .u32 = 2 } },
        .{ .key = "split.tensors.count", .value = .{ .u32 = 99 } },
    };
    const tensor_a = [_]f32{1.0};

    try writeShard(io, tmp.dir, allocator, "bad-00001-of-00002.gguf", &metadata, &.{});
    try writeShard(io, tmp.dir, allocator, "bad-00002-of-00002.gguf", &.{}, &.{.{ .name = "only", .dims = &.{1}, .data = &tensor_a }});

    const first_shard_path = try std.fs.path.join(allocator, &.{ tmp_path, "bad-00001-of-00002.gguf" });
    defer allocator.free(first_shard_path);
    const output_path = try std.fs.path.join(allocator, &.{ tmp_path, "bad-merged.gguf" });
    defer allocator.free(output_path);

    try std.testing.expectError(error.TensorCountMismatch, merge.mergeSplitGguf(allocator, io, first_shard_path, output_path));
}

fn findMeta(metadata: []const format.MetadataEntry, key: []const u8) ?format.MetadataValue {
    for (metadata) |entry| {
        if (std.mem.eql(u8, entry.key, key)) return entry.value;
    }
    return null;
}

test "verifyMergedOutput accepts a correctly merged file and reports its digest" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const tmp_path = path_buf[0..try tmp.dir.realPath(io, &path_buf)];

    const metadata = [_]MetaFixture{
        .{ .key = "general.architecture", .value = .{ .string = "qwen4exp" } },
        .{ .key = "split.count", .value = .{ .u32 = 2 } },
        .{ .key = "split.tensors.count", .value = .{ .u32 = 2 } },
    };
    const tensor_a = [_]f32{ 1.0, 2.0 };
    const tensor_b = [_]f32{ 3.0, 4.0, 5.0 };

    try writeShard(io, tmp.dir, allocator, "verify-00001-of-00002.gguf", &metadata, &.{});
    try writeShard(io, tmp.dir, allocator, "verify-00002-of-00002.gguf", &.{}, &.{
        .{ .name = "blk.0", .dims = &.{2}, .data = &tensor_a },
        .{ .name = "blk.1", .dims = &.{3}, .data = &tensor_b },
    });

    const first_shard_path = try std.fs.path.join(allocator, &.{ tmp_path, "verify-00001-of-00002.gguf" });
    defer allocator.free(first_shard_path);
    const output_path = try std.fs.path.join(allocator, &.{ tmp_path, "verify-merged.gguf" });
    defer allocator.free(output_path);

    const stats = try merge.mergeSplitGguf(allocator, io, first_shard_path, output_path);
    const verified = try merge.verifyMergedOutput(allocator, output_path, stats.tensor_count);
    try std.testing.expectEqual(@as(usize, 2), verified.tensor_count);
    try std.testing.expectEqual(stats.output_bytes, verified.output_bytes);

    // The digest is of the exact bytes on disk: re-hashing them independently
    // must agree with what verifyMergedOutput reported.
    const merged_bytes = try tmp.dir.readFileAlloc(io, "verify-merged.gguf", allocator, .limited(1024 * 1024));
    defer allocator.free(merged_bytes);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(merged_bytes, &digest, .{});
    const expected_hex = std.fmt.bytesToHex(digest, .lower);
    try std.testing.expectEqualStrings(&expected_hex, &verified.sha256);
}

test "verifyMergedOutput rejects a tensor count that disagrees with the caller's expectation" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const tmp_path = path_buf[0..try tmp.dir.realPath(io, &path_buf)];

    const metadata = [_]MetaFixture{
        .{ .key = "general.architecture", .value = .{ .string = "qwen4exp" } },
        .{ .key = "split.count", .value = .{ .u32 = 2 } },
        .{ .key = "split.tensors.count", .value = .{ .u32 = 1 } },
    };
    const tensor_a = [_]f32{1.0};

    try writeShard(io, tmp.dir, allocator, "mismatch-00001-of-00002.gguf", &metadata, &.{});
    try writeShard(io, tmp.dir, allocator, "mismatch-00002-of-00002.gguf", &.{}, &.{
        .{ .name = "blk.0", .dims = &.{1}, .data = &tensor_a },
    });

    const first_shard_path = try std.fs.path.join(allocator, &.{ tmp_path, "mismatch-00001-of-00002.gguf" });
    defer allocator.free(first_shard_path);
    const output_path = try std.fs.path.join(allocator, &.{ tmp_path, "mismatch-merged.gguf" });
    defer allocator.free(output_path);

    const stats = try merge.mergeSplitGguf(allocator, io, first_shard_path, output_path);
    // A caller that insists on a different tensor count than the file
    // actually holds (e.g. a stale expectation) must not be told the file is
    // fine.
    try std.testing.expectError(error.TensorCountMismatch, merge.verifyMergedOutput(allocator, output_path, stats.tensor_count + 1));
}

test "an interrupted (failing) merge leaves every shard in place and writes no file under the output name" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const tmp_path = path_buf[0..try tmp.dir.realPath(io, &path_buf)];

    // A declared tensor total that does not match the shards makes
    // mergeSplitGguf fail after it has opened and validated every shard but
    // before it writes anything at the output path -- the same failure shape
    // as a merge interrupted partway through (mergeSplitGguf's own output
    // write goes through a temp file and an atomic rename, so a real
    // interruption during that write is equally incapable of producing a
    // visible file at the final name).
    const metadata = [_]MetaFixture{
        .{ .key = "general.architecture", .value = .{ .string = "qwen4exp" } },
        .{ .key = "split.count", .value = .{ .u32 = 2 } },
        .{ .key = "split.tensors.count", .value = .{ .u32 = 99 } },
    };
    const tensor_a = [_]f32{1.0};

    try writeShard(io, tmp.dir, allocator, "interrupted-00001-of-00002.gguf", &metadata, &.{});
    try writeShard(io, tmp.dir, allocator, "interrupted-00002-of-00002.gguf", &.{}, &.{
        .{ .name = "blk.0", .dims = &.{1}, .data = &tensor_a },
    });

    const first_shard_path = try std.fs.path.join(allocator, &.{ tmp_path, "interrupted-00001-of-00002.gguf" });
    defer allocator.free(first_shard_path);
    const output_path = try std.fs.path.join(allocator, &.{ tmp_path, "interrupted-merged.gguf" });
    defer allocator.free(output_path);

    try std.testing.expectError(error.TensorCountMismatch, merge.mergeSplitGguf(allocator, io, first_shard_path, output_path));

    // Both shards are untouched and no file exists under the merged name.
    try std.testing.expect((try tmp.dir.statFile(io, "interrupted-00001-of-00002.gguf", .{})).kind == .file);
    try std.testing.expect((try tmp.dir.statFile(io, "interrupted-00002-of-00002.gguf", .{})).kind == .file);
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "interrupted-merged.gguf", .{}));

    // A re-run with correct metadata (as a retried pull would do with the
    // same shards still on disk) now succeeds: the earlier failure did not
    // leave any stale state behind that blocks a clean resume.
    const fixed_metadata = [_]MetaFixture{
        .{ .key = "general.architecture", .value = .{ .string = "qwen4exp" } },
        .{ .key = "split.count", .value = .{ .u32 = 2 } },
        .{ .key = "split.tensors.count", .value = .{ .u32 = 1 } },
    };
    try writeShard(io, tmp.dir, allocator, "interrupted-00001-of-00002.gguf", &fixed_metadata, &.{});
    const stats = try merge.mergeSplitGguf(allocator, io, first_shard_path, output_path);
    try std.testing.expectEqual(@as(usize, 1), stats.tensor_count);
    _ = try merge.verifyMergedOutput(allocator, output_path, stats.tensor_count);
}
