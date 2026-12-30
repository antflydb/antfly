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

// SafeTensors file parser.
//
// Format:
//   - 8 bytes: header size as little-endian u64
//   - N bytes: JSON header with tensor metadata
//   - Remaining: raw tensor data
//
// The JSON header maps tensor names to metadata:
//   { "tensor_name": { "dtype": "F32", "shape": [768, 512], "data_offsets": [0, 1572864] } }

const std = @import("std");
const Uncontrolled = c_file.Uncontrolled;
const Tensor = @import("../backends/tensor.zig").Tensor;
const DType = @import("../backends/tensor.zig").DType;

pub const max_header_size = 100 * 1024 * 1024; // 100MB sanity limit

pub const Encoding = enum { dense, e4m3fn };

pub const HeaderOptions = struct {
    allow_e4m3fn: bool = false,
    max_tensors: ?usize = null,
};

/// Admission can limit the entire inventory, including the index, every
/// shard length prefix and every physical tensor in the opened shard headers.
pub const MetadataBudget = struct {
    bytes: usize,
    tensors: usize,

    pub fn openReader(self: *MetadataBudget, allocator: std.mem.Allocator, path: []const u8) !MMapReader {
        if (self.bytes < 8) return error.MetadataBudgetExceeded;
        var reader = MMapReader.openFileAbsoluteWithOptions(allocator, path, std.math.maxInt(usize), self.bytes - 8, .{ .max_tensors = self.tensors }) catch |err| switch (err) {
            error.HeaderTooLarge => return error.MetadataBudgetExceeded,
            else => return err,
        };
        self.bytes -= @intCast(reader.data_offset);
        self.tensors -= reader.header.tensors.count();
        if (reader.mmap_region) |*region| region.preserveFileCacheOnDeinit();
        return reader;
    }
};

/// Count entries without retaining names, shapes or a JSON value tree.
fn checkTensorCount(allocator: std.mem.Allocator, bytes: []const u8, index: bool, limit: usize) !void {
    var scanner = std.json.Scanner.initCompleteInput(allocator, bytes);
    defer scanner.deinit();
    if (try scanner.next() != .object_begin) return error.InvalidHeader;
    var count: usize = 0;
    while (try scanner.peekNextTokenType() == .string) {
        const key = try scanner.nextAllocMax(allocator, .alloc_if_needed, bytes.len);
        defer if (key == .allocated_string) allocator.free(key.allocated_string);
        const name = if (key == .string) key.string else key.allocated_string;
        if (index and std.mem.eql(u8, name, "weight_map")) {
            if (try scanner.next() != .object_begin) return error.InvalidWeightMap;
            while (try scanner.peekNextTokenType() == .string) {
                if (count == limit) return error.MetadataBudgetExceeded;
                count += 1;
                try scanner.skipValue(); // tensor name
                if (try scanner.peekNextTokenType() != .string) return error.InvalidWeightMap;
                try scanner.skipValue(); // shard filename
            }
            if (try scanner.next() != .object_end) return error.InvalidWeightMap;
        } else {
            if (!index and !std.mem.eql(u8, name, "__metadata__")) {
                if (count == limit) return error.MetadataBudgetExceeded;
                count += 1;
            }
            switch (try scanner.peekNextTokenType()) {
                .object_end, .array_end, .end_of_document => return error.InvalidHeader,
                else => try scanner.skipValue(),
            }
        }
    }
    if (try scanner.next() != .object_end) return error.InvalidHeader;
}

pub const TensorMeta = struct {
    dtype: DType,
    shape: []const i64,
    data_start: u64,
    data_end: u64,
    encoding: Encoding = .dense,
};

pub const Header = struct {
    allocator: std.mem.Allocator,
    tensors: std.StringHashMapUnmanaged(TensorMeta),
    metadata: std.StringHashMapUnmanaged([]const u8),

    pub fn deinit(self: *Header) void {
        var it = self.tensors.iterator();
        while (it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            self.allocator.free(entry.value_ptr.shape);
        }
        self.tensors.deinit(self.allocator);
        var metadata_it = self.metadata.iterator();
        while (metadata_it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            self.allocator.free(entry.value_ptr.*);
        }
        self.metadata.deinit(self.allocator);
    }

    pub fn tensorNames(self: *const Header, allocator: std.mem.Allocator) ![][]const u8 {
        var names = std.ArrayListUnmanaged([]const u8).empty;
        errdefer names.deinit(allocator);
        var it = self.tensors.iterator();
        while (it.next()) |entry| {
            try names.append(allocator, entry.key_ptr.*);
        }
        return try names.toOwnedSlice(allocator);
    }
};

/// Parse a SafeTensors file header from raw bytes.
/// Returns the header and the byte offset where tensor data begins.
pub fn parseHeader(allocator: std.mem.Allocator, file_bytes: []const u8) !struct { header: Header, data_offset: u64 } {
    const parsed = try parseHeaderWithOptions(allocator, file_bytes, .{});
    return .{ .header = parsed.header, .data_offset = parsed.data_offset };
}

pub fn parseHeaderWithOptions(allocator: std.mem.Allocator, file_bytes: []const u8, options: HeaderOptions) !struct { header: Header, data_offset: u64 } {
    if (file_bytes.len < 8) return error.FileTooSmall;

    const header_size = std.mem.readInt(u64, file_bytes[0..8], .little);
    if (header_size > max_header_size) return error.HeaderTooLarge;
    if (header_size == 0) return error.EmptyHeader;

    const total_header = 8 + header_size;
    if (file_bytes.len < total_header) return error.FileTruncated;

    const json_bytes = file_bytes[8..@intCast(total_header)];
    if (options.max_tensors) |limit| try checkTensorCount(allocator, json_bytes, false, limit);
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
    defer parsed.deinit();

    const root = parsed.value;
    if (root != .object) return error.InvalidHeader;

    var tensors = std.StringHashMapUnmanaged(TensorMeta){};
    errdefer {
        var tensor_it = tensors.iterator();
        while (tensor_it.next()) |entry| {
            allocator.free(entry.key_ptr.*);
            allocator.free(entry.value_ptr.shape);
        }
        tensors.deinit(allocator);
    }
    var metadata = std.StringHashMapUnmanaged([]const u8){};
    errdefer {
        var metadata_it = metadata.iterator();
        while (metadata_it.next()) |entry| {
            allocator.free(entry.key_ptr.*);
            allocator.free(entry.value_ptr.*);
        }
        metadata.deinit(allocator);
    }

    var obj_it = root.object.iterator();
    while (obj_it.next()) |entry| {
        const key = entry.key_ptr.*;
        const val = entry.value_ptr.*;

        if (std.mem.eql(u8, key, "__metadata__")) {
            if (val != .object) return error.InvalidMetadata;
            var metadata_it = val.object.iterator();
            while (metadata_it.next()) |metadata_entry| {
                const metadata_value = switch (metadata_entry.value_ptr.*) {
                    .string => |value| value,
                    else => return error.InvalidMetadata,
                };
                const owned_metadata_key = try allocator.dupe(u8, metadata_entry.key_ptr.*);
                errdefer allocator.free(owned_metadata_key);
                const owned_metadata_value = try allocator.dupe(u8, metadata_value);
                errdefer allocator.free(owned_metadata_value);
                try metadata.put(allocator, owned_metadata_key, owned_metadata_value);
            }
            continue;
        }

        if (val != .object) continue;

        const dtype_name = jsonString(val.object.get("dtype")) orelse return error.UnsupportedDType;
        const e4m3fn = options.allow_e4m3fn and std.mem.eql(u8, dtype_name, "F8_E4M3");
        const dtype = if (e4m3fn) .u8 else parseDType(dtype_name) orelse return error.UnsupportedDType;
        const shape = try parseShape(allocator, val.object.get("shape") orelse return error.MissingShape);
        errdefer allocator.free(shape);
        const offsets = val.object.get("data_offsets") orelse return error.MissingOffsets;
        if (offsets != .array or offsets.array.items.len != 2) return error.InvalidOffset;
        const data_start = jsonU64(offsets.array.items[0]) orelse return error.InvalidOffset;
        const data_end = jsonU64(offsets.array.items[1]) orelse return error.InvalidOffset;

        const owned_key = try allocator.dupe(u8, key);
        errdefer allocator.free(owned_key);
        try tensors.put(allocator, owned_key, .{
            .dtype = dtype,
            .shape = shape,
            .data_start = data_start,
            .data_end = data_end,
            .encoding = if (e4m3fn) .e4m3fn else .dense,
        });
    }

    return .{
        .header = .{
            .allocator = allocator,
            .tensors = tensors,
            .metadata = metadata,
        },
        .data_offset = total_header,
    };
}

fn jsonString(val: ?std.json.Value) ?[]const u8 {
    const v = val orelse return null;
    return switch (v) {
        .string => |s| s,
        else => null,
    };
}

fn jsonU64(val: std.json.Value) ?u64 {
    return switch (val) {
        .integer => |i| if (i >= 0) @intCast(i) else null,
        else => null,
    };
}

fn parseShape(allocator: std.mem.Allocator, val: std.json.Value) ![]const i64 {
    if (val != .array) return error.InvalidShape;
    const items = val.array.items;
    const shape = try allocator.alloc(i64, items.len);
    errdefer allocator.free(shape);
    for (items, 0..) |item, i| {
        shape[i] = switch (item) {
            .integer => |v| if (v >= 0) v else return error.InvalidShape,
            else => return error.InvalidShape,
        };
    }
    return shape;
}

fn parseDType(name: ?[]const u8) ?DType {
    const s = name orelse return null;
    if (std.mem.eql(u8, s, "F32")) return .f32;
    if (std.mem.eql(u8, s, "F16")) return .f16;
    if (std.mem.eql(u8, s, "BF16")) return .bf16;
    if (std.mem.eql(u8, s, "F64")) return .f64;
    if (std.mem.eql(u8, s, "I8")) return .i8;
    if (std.mem.eql(u8, s, "I16")) return .i16;
    if (std.mem.eql(u8, s, "I32")) return .i32;
    if (std.mem.eql(u8, s, "I64")) return .i64;
    if (std.mem.eql(u8, s, "U8") or std.mem.eql(u8, s, "BOOL")) return .u8;
    return null;
}

const c_file = @import("../util/c_file.zig");

/// Memory-mapped SafeTensors file reader.
pub const MMapReader = struct {
    allocator: std.mem.Allocator,
    header: Header,
    data_offset: u64,
    file_bytes: []const u8,
    mmap_region: ?c_file.MmapRegion = null,
    file_storage_owned: bool = true,
    borrow_tensor_data: bool = false,

    /// Adopt allocator-owned bytes already in memory. Use the explicitly
    /// borrowed constructor for storage whose lifetime belongs to a caller.
    pub fn fromBytes(allocator: std.mem.Allocator, file_bytes: []const u8) !MMapReader {
        const result = try parseHeader(allocator, file_bytes);
        return .{
            .allocator = allocator,
            .header = result.header,
            .data_offset = result.data_offset,
            .file_bytes = file_bytes,
        };
    }

    /// Parse a caller-owned immutable snapshot. Aligned tensor data borrows
    /// that snapshot until tensor and reader users drain; deinit frees metadata
    /// only. Unlike fromBytes, this API does not adopt the input allocation.
    pub fn fromBorrowedBytesLimited(allocator: std.mem.Allocator, file_bytes: []const u8, max_header_bytes: usize) !MMapReader {
        if (file_bytes.len < 8) return error.FileTooSmall;
        if (std.mem.readInt(u64, file_bytes[0..8], .little) > max_header_bytes) return error.HeaderTooLarge;
        var reader = try fromBytes(allocator, file_bytes);
        reader.file_storage_owned = false;
        reader.borrow_tensor_data = true;
        return reader;
    }

    /// Create a reader by reading a file from a directory handle.
    pub fn openFile(allocator: std.mem.Allocator, dir: std.fs.Dir, sub_path: []const u8) !MMapReader {
        const file = try dir.openFile(sub_path, .{});
        defer file.close();

        const stat = try file.stat();
        const file_bytes = try allocator.alloc(u8, stat.size);
        errdefer allocator.free(file_bytes);

        const bytes_read = try file.readAll(file_bytes);
        if (bytes_read != stat.size) return error.IncompleteRead;

        const result = try parseHeader(allocator, file_bytes);
        return .{
            .allocator = allocator,
            .header = result.header,
            .data_offset = result.data_offset,
            .file_bytes = file_bytes,
        };
    }

    fn validatedTensorBytes(self: *const MMapReader, meta: TensorMeta) ![]const u8 {
        if (meta.data_start > meta.data_end) return error.InvalidOffset;
        const abs_start = std.math.add(u64, self.data_offset, meta.data_start) catch return error.DataOutOfBounds;
        const abs_end = std.math.add(u64, self.data_offset, meta.data_end) catch return error.DataOutOfBounds;
        if (abs_end > self.file_bytes.len) return error.DataOutOfBounds;
        var elements: usize = 1;
        for (meta.shape) |dim| {
            if (dim < 0) return error.InvalidShape;
            elements = std.math.mul(usize, elements, std.math.cast(usize, dim) orelse return error.InvalidShape) catch return error.InvalidShape;
        }
        const expected_bytes = std.math.mul(usize, elements, meta.dtype.byteSize()) catch return error.InvalidShape;
        if (meta.data_end - meta.data_start != expected_bytes) return error.InvalidTensorSize;
        return self.file_bytes[@intCast(abs_start)..@intCast(abs_end)];
    }

    /// A proven alias of this actual mapped source, without reading/copying its
    /// payload. Borrowed synthetic buffers and unaligned tensors earn no credit.
    pub fn mappedF32Bytes(self: *const MMapReader, name: []const u8) !usize {
        const meta = self.header.tensors.get(name) orelse return error.TensorNotFound;
        if (meta.dtype != .f32 or self.mmap_region == null) return 0;
        const raw = try self.validatedTensorBytes(meta);
        return if (@intFromPtr(raw.ptr) % @alignOf(f32) == 0) raw.len else 0;
    }

    /// Shared by the reader and pre-admission accounting for retained copies.
    pub fn borrowsDenseBytes(self: *const MMapReader, raw: []const u8, dtype: DType) bool {
        return (self.mmap_region != null or self.borrow_tensor_data) and @intFromPtr(raw.ptr) % dtype.byteSize() == 0;
    }

    pub fn readTensor(self: *const MMapReader, name: []const u8) !Tensor {
        const meta = self.header.tensors.get(name) orelse return error.TensorNotFound;
        if (meta.encoding != .dense) return error.UnsupportedDType;
        const raw = try self.validatedTensorBytes(meta);

        if (self.borrowsDenseBytes(raw, meta.dtype)) {
            // Data is mmap'd — return borrowed view (no copy).
            return .{
                .data = @constCast(raw),
                .dtype = meta.dtype,
                .shape = meta.shape,
                .name = name,
                .allocator = self.allocator,
                .owns_data = false,
                .owns_shape = false,
                .mmap_source_bytes = self.file_bytes,
            };
        }

        const owned_shape = try self.allocator.dupe(i64, meta.shape);
        errdefer self.allocator.free(owned_shape);
        const owned = try self.allocator.alignedAlloc(u8, .@"8", raw.len);
        @memcpy(owned, raw);
        return .{
            .data = owned,
            .dtype = meta.dtype,
            .shape = owned_shape,
            .name = name,
            .allocator = self.allocator,
            .owns_data = true,
            .owns_shape = true,
            .data_alignment = .@"8",
        };
    }

    /// The encoding is carried in the header and interpreted by the caller's
    /// packed-weight adapter. Bytes borrow the reader's source lifetime.
    pub fn rawTensorBytes(self: *const MMapReader, name: []const u8) ![]const u8 {
        return self.validatedTensorBytes(self.header.tensors.get(name) orelse return error.TensorNotFound);
    }

    /// Open a SafeTensors file by absolute path using mmap.
    pub fn openFileAbsolute(allocator: std.mem.Allocator, path: []const u8) !MMapReader {
        return openFileAbsoluteLimited(allocator, path, std.math.maxInt(usize), max_header_size);
    }

    /// The supplied allocator owns parsed metadata until deinit. Callers can
    /// impose an independent heap budget without copying the mapped payload.
    pub fn openFileAbsoluteLimited(allocator: std.mem.Allocator, path: []const u8, max_file_bytes: usize, max_header_bytes: usize) !MMapReader {
        return openFileAbsoluteWithOptions(allocator, path, max_file_bytes, max_header_bytes, .{});
    }

    pub fn openFileAbsoluteWithOptions(allocator: std.mem.Allocator, path: []const u8, max_file_bytes: usize, max_header_bytes: usize, options: HeaderOptions) !MMapReader {
        var mmap_region = try c_file.MmapRegion.initLimited(allocator, path, max_file_bytes);
        errdefer mmap_region.deinit();

        if (mmap_region.data.len < 8) return error.FileTooSmall;
        if (std.mem.readInt(u64, mmap_region.data[0..8], .little) > max_header_bytes) return error.HeaderTooLarge;
        const result = try parseHeaderWithOptions(allocator, mmap_region.data, options);
        // Header parse done — switch to random-access advice for inference.
        mmap_region.adviseRandom();
        return .{
            .allocator = allocator,
            .header = result.header,
            .data_offset = result.data_offset,
            .file_bytes = mmap_region.data,
            .mmap_region = mmap_region,
        };
    }

    pub fn deinit(self: *MMapReader) void {
        self.header.deinit();
        if (self.mmap_region) |*region| {
            region.deinit();
        } else if (self.file_storage_owned) {
            self.allocator.free(self.file_bytes);
        }
    }
};

/// Load model index for sharded SafeTensors models.
/// The index maps tensor names to shard filenames.
pub const ShardedIndex = struct {
    weight_map: std.StringHashMapUnmanaged([]const u8), // tensor name -> shard filename
    allocator: std.mem.Allocator,

    pub fn loadLimited(allocator: std.mem.Allocator, json_bytes: []const u8, max_tensors: usize) !ShardedIndex {
        try checkTensorCount(allocator, json_bytes, true, max_tensors);
        return load(allocator, json_bytes);
    }

    pub fn load(allocator: std.mem.Allocator, json_bytes: []const u8) !ShardedIndex {
        const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{});
        defer parsed.deinit();

        const root = parsed.value;
        if (root != .object) return error.InvalidIndex;

        const wm = root.object.get("weight_map") orelse return error.MissingWeightMap;
        if (wm != .object) return error.InvalidWeightMap;

        var weight_map = std.StringHashMapUnmanaged([]const u8){};
        errdefer {
            var cleanup_it = weight_map.iterator();
            while (cleanup_it.next()) |entry| {
                allocator.free(entry.key_ptr.*);
                allocator.free(entry.value_ptr.*);
            }
            weight_map.deinit(allocator);
        }
        var it = wm.object.iterator();
        while (it.next()) |entry| {
            const tensor_name = try allocator.dupe(u8, entry.key_ptr.*);
            errdefer allocator.free(tensor_name);
            const filename = switch (entry.value_ptr.*) {
                .string => |name| blk: {
                    try validateShardPath(name);
                    break :blk try allocator.dupe(u8, name);
                },
                else => return error.InvalidWeightMap,
            };
            errdefer allocator.free(filename);
            try weight_map.put(allocator, tensor_name, filename);
        }

        return .{ .weight_map = weight_map, .allocator = allocator };
    }

    pub fn deinit(self: *ShardedIndex) void {
        var it = self.weight_map.iterator();
        while (it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            self.allocator.free(entry.value_ptr.*);
        }
        self.weight_map.deinit(self.allocator);
    }
};

const TensorInterval = struct {
    start: u64,
    end: u64,
};

fn tensorIntervalLessThan(_: void, lhs: TensorInterval, rhs: TensorInterval) bool {
    return lhs.start < rhs.start or (lhs.start == rhs.start and lhs.end < rhs.end);
}

/// Validate the complete structural contract of one safetensors file without
/// materializing tensor payloads. The file is mmap'd, so only the bounded JSON
/// header and filesystem pages needed by the kernel are touched.
pub fn validateReader(allocator: std.mem.Allocator, reader: *const MMapReader) !void {
    return validateReaderWithControl(allocator, reader, Uncontrolled{});
}

fn validateReaderWithControl(allocator: std.mem.Allocator, reader: *const MMapReader, control: anytype) !void {
    try control.check();
    if (reader.header.tensors.count() == 0) return error.EmptyTensorSet;
    const data_bytes: u64 = @intCast(reader.file_bytes.len - @as(usize, @intCast(reader.data_offset)));
    const intervals = try allocator.alloc(TensorInterval, reader.header.tensors.count());
    defer allocator.free(intervals);

    var interval_index: usize = 0;
    var tensor_it = reader.header.tensors.iterator();
    while (tensor_it.next()) |entry| : (interval_index += 1) {
        try control.check();
        const tensor = entry.value_ptr.*;
        if (tensor.data_start > tensor.data_end or tensor.data_end > data_bytes)
            return error.DataOutOfBounds;

        var element_count: usize = 1;
        for (tensor.shape) |dim| {
            const size = std.math.cast(usize, dim) orelse return error.InvalidShape;
            element_count = std.math.mul(usize, element_count, size) catch
                return error.InvalidShape;
        }
        const expected_bytes = std.math.mul(usize, element_count, tensor.dtype.byteSize()) catch
            return error.InvalidTensorSize;
        const encoded_bytes = tensor.data_end - tensor.data_start;
        const encoded_size = std.math.cast(usize, encoded_bytes) orelse
            return error.InvalidTensorSize;
        if (encoded_size != expected_bytes) return error.InvalidTensorSize;
        intervals[interval_index] = .{ .start = tensor.data_start, .end = tensor.data_end };
    }

    try control.check();
    std.mem.sort(TensorInterval, intervals, {}, tensorIntervalLessThan);
    var covered_end: u64 = 0;
    for (intervals) |interval| {
        try control.check();
        if (interval.start != covered_end) return error.InvalidTensorLayout;
        covered_end = interval.end;
    }
    if (covered_end != data_bytes) return error.InvalidTensorLayout;
}

fn validateShardPath(path: []const u8) !void {
    if (path.len == 0 or std.fs.path.isAbsolute(path)) return error.InvalidShardPath;
    if (std.mem.indexOfScalar(u8, path, 0) != null or
        std.mem.indexOfScalar(u8, path, '\\') != null)
        return error.InvalidShardPath;

    var components = std.mem.splitScalar(u8, path, '/');
    while (components.next()) |component| {
        if (component.len == 0 or
            std.mem.eql(u8, component, ".") or
            std.mem.eql(u8, component, ".."))
            return error.InvalidShardPath;
    }
}

pub const ArtifactDependencies = struct {
    allocator: std.mem.Allocator,
    paths: [][]u8,

    pub fn deinit(self: *ArtifactDependencies) void {
        for (self.paths) |path| self.allocator.free(path);
        self.allocator.free(self.paths);
        self.* = undefined;
    }
};

/// Return every filesystem object that determines the selected SafeTensors
/// artifact set. Callers use this to invalidate compatibility/admission plans
/// when a shard changes without rewriting the index.
pub fn inspectArtifactDependencies(
    allocator: std.mem.Allocator,
    single_path: ?[]const u8,
    index_path: ?[]const u8,
) !ArtifactDependencies {
    var paths = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (paths.items) |path| allocator.free(path);
        paths.deinit(allocator);
    }

    if (single_path) |path| {
        const owned_path = try allocator.dupe(u8, path);
        paths.append(allocator, owned_path) catch |err| {
            allocator.free(owned_path);
            return err;
        };
        return .{
            .allocator = allocator,
            .paths = try paths.toOwnedSlice(allocator),
        };
    }

    const path = index_path orelse return error.NoSafetensorsArtifact;
    const owned_index_path = try allocator.dupe(u8, path);
    paths.append(allocator, owned_index_path) catch |err| {
        allocator.free(owned_index_path);
        return err;
    };
    const index_bytes = try c_file.readFileMax(allocator, path, max_header_size);
    defer allocator.free(index_bytes);
    var index = try ShardedIndex.load(allocator, index_bytes);
    defer index.deinit();
    if (index.weight_map.count() == 0) return error.EmptyWeightMap;

    const model_dir = std.fs.path.dirname(path) orelse return error.InvalidPath;
    var seen_shards = std.StringHashMapUnmanaged(void).empty;
    defer seen_shards.deinit(allocator);
    var index_it = index.weight_map.iterator();
    while (index_it.next()) |entry| {
        const shard_name = entry.value_ptr.*;
        if (seen_shards.contains(shard_name)) continue;
        try seen_shards.put(allocator, shard_name, {});
        const shard_path = try std.fs.path.join(allocator, &.{ model_dir, shard_name });
        errdefer allocator.free(shard_path);
        try paths.append(allocator, shard_path);
    }

    return .{
        .allocator = allocator,
        .paths = try paths.toOwnedSlice(allocator),
    };
}

/// Validate the exact safetensors route selected by the runtime. A standalone
/// file takes precedence over an index, matching TensorStore.openFromManifest.
/// For sharded models every unique shard is opened once, its header is checked,
/// and every index entry must resolve to a tensor declared by that shard.
pub fn validateArtifactSet(
    allocator: std.mem.Allocator,
    single_path: ?[]const u8,
    index_path: ?[]const u8,
) !void {
    return validateArtifactSetWithControl(allocator, single_path, index_path, Uncontrolled{});
}

pub fn validateArtifactSetWithControl(allocator: std.mem.Allocator, single_path: ?[]const u8, index_path: ?[]const u8, control: anytype) !void {
    return validateArtifactSetWithOptions(allocator, single_path, index_path, control, .{});
}

pub fn validateArtifactSetWithOptions(allocator: std.mem.Allocator, single_path: ?[]const u8, index_path: ?[]const u8, control: anytype, options: HeaderOptions) !void {
    try control.check();
    if (single_path) |path| {
        var reader = try MMapReader.openFileAbsoluteWithOptions(allocator, path, std.math.maxInt(usize), max_header_size, options);
        defer reader.deinit();
        return validateReaderWithControl(allocator, &reader, control);
    }
    const path = index_path orelse return error.NoSafetensorsArtifact;
    const index_bytes = try c_file.readFileWithControl(allocator, control.io orelse std.Options.debug_io, path, control);
    defer allocator.free(index_bytes);
    var index = try ShardedIndex.load(allocator, index_bytes);
    defer index.deinit();
    if (index.weight_map.count() == 0) return error.EmptyWeightMap;

    const ShardPlan = struct {
        path: []u8,
        tensor_names: std.ArrayListUnmanaged([]const u8) = .empty,
    };
    var plans = std.StringHashMapUnmanaged(ShardPlan).empty;
    defer {
        var cleanup_it = plans.valueIterator();
        while (cleanup_it.next()) |plan| {
            allocator.free(plan.path);
            plan.tensor_names.deinit(allocator);
        }
        plans.deinit(allocator);
    }

    const model_dir = std.fs.path.dirname(path) orelse return error.InvalidPath;
    var index_it = index.weight_map.iterator();
    while (index_it.next()) |entry| {
        try control.check();
        const shard_name = entry.value_ptr.*;
        if (plans.getPtr(shard_name)) |plan| {
            try plan.tensor_names.append(allocator, entry.key_ptr.*);
            continue;
        }

        const shard_path = try std.fs.path.join(allocator, &.{ model_dir, shard_name });
        plans.put(allocator, shard_name, .{ .path = shard_path }) catch |err| {
            allocator.free(shard_path);
            return err;
        };
        try plans.getPtr(shard_name).?.tensor_names.append(allocator, entry.key_ptr.*);
    }

    var plan_it = plans.valueIterator();
    while (plan_it.next()) |plan| {
        try control.check();
        var reader = try MMapReader.openFileAbsoluteWithOptions(allocator, plan.path, std.math.maxInt(usize), max_header_size, options);
        defer reader.deinit();
        try validateReaderWithControl(allocator, &reader, control);
        for (plan.tensor_names.items) |tensor_name| {
            try control.check();
            if (!reader.header.tensors.contains(tensor_name))
                return error.IndexTensorMissingFromShard;
        }
    }
}

// -- Tests --

test "parse header" {
    const allocator = std.testing.allocator;

    // Build a minimal safetensors file in memory.
    const json_str =
        \\{"__metadata__":{"format":"pt"},"test_tensor":{"dtype":"F32","shape":[2,3],"data_offsets":[0,24]}}
    ;
    var buf: [8 + json_str.len + 24]u8 = undefined;
    std.mem.writeInt(u64, buf[0..8], json_str.len, .little);
    @memcpy(buf[8..][0..json_str.len], json_str);
    // Fill tensor data with zeros.
    @memset(buf[8 + json_str.len ..], 0);

    var result = try parseHeader(allocator, &buf);
    defer result.header.deinit();

    const meta = result.header.tensors.get("test_tensor") orelse return error.TestFailed;
    try std.testing.expectEqual(DType.f32, meta.dtype);
    try std.testing.expectEqual(@as(usize, 2), meta.shape.len);
    try std.testing.expectEqual(@as(i64, 2), meta.shape[0]);
    try std.testing.expectEqual(@as(i64, 3), meta.shape[1]);
    try std.testing.expectEqual(@as(u64, 0), meta.data_start);
    try std.testing.expectEqual(@as(u64, 24), meta.data_end);
    try std.testing.expectEqualStrings("pt", result.header.metadata.get("format").?);
    try std.testing.expectEqual(@as(u64, 8 + json_str.len), result.data_offset);
}

test "parse header rejects negative offsets" {
    const allocator = std.testing.allocator;
    const json_str =
        \\{"test_tensor":{"dtype":"F32","shape":[1],"data_offsets":[-1,3]}}
    ;
    var buf: [8 + json_str.len + 4]u8 = undefined;
    std.mem.writeInt(u64, buf[0..8], json_str.len, .little);
    @memcpy(buf[8..][0..json_str.len], json_str);
    @memset(buf[8 + json_str.len ..], 0);
    try std.testing.expectError(error.InvalidOffset, parseHeader(allocator, &buf));
}

test "read tensor from bytes" {
    const allocator = std.testing.allocator;

    const json_str =
        \\{"weights": {"dtype": "F32", "shape": [4], "data_offsets": [0, 16]}}
    ;
    const data_size = 16;
    var buf: [8 + json_str.len + data_size]u8 = undefined;
    std.mem.writeInt(u64, buf[0..8], json_str.len, .little);
    @memcpy(buf[8..][0..json_str.len], json_str);

    // Write f32 values: 1.0, 2.0, 3.0, 4.0
    const data_start = 8 + json_str.len;
    const floats = [_]f32{ 1.0, 2.0, 3.0, 4.0 };
    @memcpy(buf[data_start..][0..data_size], std.mem.asBytes(&floats));

    const file_bytes = try allocator.dupe(u8, &buf);
    var reader = try MMapReader.fromBytes(allocator, file_bytes);
    defer reader.deinit();

    var tensor = try reader.readTensor("weights");
    defer tensor.deinit();

    try std.testing.expectEqual(DType.f32, tensor.dtype);
    try std.testing.expectEqual(@as(usize, 4), tensor.elementCount());
    const values = tensor.asFloat32();
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), values[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 4.0), values[3], 1e-6);
}

fn exerciseOwnedTensor(a: std.mem.Allocator) !void {
    const json = "{\"weights\":{\"dtype\":\"F32\",\"shape\":[2],\"data_offsets\":[0,8]}}";
    const bytes = try a.alloc(u8, 8 + json.len + 8);
    std.mem.writeInt(u64, bytes[0..8], json.len, .little);
    @memcpy(bytes[8..][0..json.len], json);
    @memset(bytes[8 + json.len ..], 0);
    var reader = MMapReader.fromBytes(a, bytes) catch |err| {
        a.free(bytes);
        return err;
    };
    defer reader.deinit();
    var tensor = try reader.readTensor("weights");
    defer tensor.deinit();
    try std.testing.expectEqual(@as(usize, 2), tensor.elementCount());
    const meta = reader.header.tensors.getPtr("weights").?;
    meta.data_start = 9;
    try std.testing.expectError(error.InvalidOffset, reader.readTensor("weights"));
    meta.data_start = 0;
    meta.data_end = std.math.maxInt(u64);
    try std.testing.expectError(error.DataOutOfBounds, reader.readTensor("weights"));
    meta.data_end = 4;
    try std.testing.expectError(error.InvalidTensorSize, reader.readTensor("weights"));
    meta.data_end = 8;
    @constCast(meta.shape)[0] = std.math.maxInt(i64);
    try std.testing.expectError(error.InvalidShape, reader.readTensor("weights"));
}

test "safetensors tensor bounds and owned shape allocation failures are safe" {
    try exerciseOwnedTensor(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, exerciseOwnedTensor, .{});
}

fn exerciseBorrowedSnapshot(a: std.mem.Allocator) !void {
    const json = "{\"weights\":{\"dtype\":\"F32\",\"shape\":[2],\"data_offsets\":[0,8]}}";
    const header_size = comptime std.mem.alignForward(usize, json.len, 8);
    var bytes: [8 + header_size + 8]u8 align(8) = undefined;
    std.mem.writeInt(u64, bytes[0..8], header_size, .little);
    @memset(bytes[8 .. 8 + header_size], ' ');
    @memcpy(bytes[8..][0..json.len], json);
    @memcpy(bytes[8 + header_size ..], std.mem.asBytes(&[_]f32{ 1, -2 }));
    var reader = try MMapReader.fromBorrowedBytesLimited(a, &bytes, 1024);
    defer reader.deinit();
    var tensor = try reader.readTensor("weights");
    defer tensor.deinit();
    try std.testing.expect(!tensor.owns_data and !tensor.owns_shape);
    try std.testing.expectEqual(@as(usize, 0), try reader.mappedF32Bytes("weights"));
    try std.testing.expectEqual(@intFromPtr(&bytes) + 8 + header_size, @intFromPtr(tensor.data.ptr));
    try std.testing.expectEqualSlices(f32, &.{ 1, -2 }, tensor.asFloat32());
    try std.testing.expectError(error.HeaderTooLarge, MMapReader.fromBorrowedBytesLimited(a, &bytes, 1));
}

test "safetensors borrowed immutable snapshot keeps caller bytes and zero-copy aligned tensors through allocation failures" {
    try exerciseBorrowedSnapshot(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, exerciseBorrowedSnapshot, .{});
}

test "safetensors unaligned mapped payload becomes an aligned owned tensor" {
    const a = std.testing.allocator;
    const compat = @import("../io/compat.zig");
    const json = "{\"weights\":{\"dtype\":\"F32\",\"shape\":[2],\"data_offsets\":[0,8]}}";
    const padding = (3 + 4 - json.len % 4) % 4;
    const header_len = json.len + padding;
    var bytes: [8 + header_len + 8]u8 = undefined;
    std.mem.writeInt(u64, bytes[0..8], header_len, .little);
    @memcpy(bytes[8..][0..json.len], json);
    @memset(bytes[8 + json.len ..][0..padding], ' ');
    const values = [_]f32{ 1.25, -2.5 };
    @memcpy(bytes[8 + header_len ..], std.mem.asBytes(&values));
    var temporary = std.testing.tmpDir(.{});
    defer temporary.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/unaligned.safetensors", .{temporary.sub_path});
    defer a.free(path);
    try compat.cwd().writeFile(compat.io(), .{ .sub_path = path, .data = &bytes });
    const absolute = try compat.cwd().realPathFileAlloc(compat.io(), path, a);
    defer a.free(absolute);
    try std.testing.expectError(error.FileTooLarge, MMapReader.openFileAbsoluteLimited(a, absolute, 1, 1024));
    try std.testing.expectError(error.HeaderTooLarge, MMapReader.openFileAbsoluteLimited(a, absolute, 1024, 1));
    var reader = try MMapReader.openFileAbsoluteLimited(a, absolute, 1024, 1024);
    defer reader.deinit();
    try std.testing.expect(@intFromPtr(reader.file_bytes[reader.data_offset..].ptr) % 4 != 0);
    try std.testing.expectEqual(@as(usize, 0), try reader.mappedF32Bytes("weights"));
    var tensor = try reader.readTensor("weights");
    defer tensor.deinit();
    try std.testing.expect(tensor.owns_data and tensor.owns_shape);
    try std.testing.expect(tensor.isAlignedFor(f32));
    try std.testing.expectEqualSlices(f32, &values, tensor.asFloat32());
}

test "Decider CUDA metadata admission bounds the index and charges each physical shard once" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const index =
        \\{"weight_map":{"a":"one","b":"two"}}
    ;
    const first =
        \\{"__metadata__":{"format":"pt"},"a":{"dtype":"BF16","shape":[1],"data_offsets":[0,2]}}
    ;
    const second =
        \\{"b":{"dtype":"BF16","shape":[1],"data_offsets":[0,2]}}
    ;
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "index.json", .data = index });
    inline for (.{ "one", "two" }, .{ first, second }) |path, json| {
        var raw: [8 + json.len + 2]u8 = @splat(0);
        std.mem.writeInt(u64, raw[0..8], json.len, .little);
        @memcpy(raw[8..][0..json.len], json);
        try tmp.dir.writeFile(std.testing.io, .{ .sub_path = path, .data = &raw });
    }
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, "index.json", a);
    defer a.free(path);
    const budget: MetadataBudget = .{ .bytes = index.len + 8 + first.len + 8 + second.len, .tensors = 2 };
    const reader = try ShardedReader.initAbsoluteWithBudget(a, path, budget);
    defer reader.deinit();
    _ = try reader.findTensorMeta("a");
    const after_first = reader.metadata_budget.?;
    _ = try reader.findTensorMeta("a");
    try std.testing.expectEqual(after_first, reader.metadata_budget.?);
    _ = try reader.findTensorMeta("b");
    try std.testing.expectEqual(MetadataBudget{ .bytes = 0, .tensors = 0 }, reader.metadata_budget.?);

    try std.testing.expectError(error.MetadataBudgetExceeded, ShardedReader.initAbsoluteWithBudget(a, path, .{ .bytes = index.len - 1, .tensors = 2 }));
    try std.testing.expectError(error.MetadataBudgetExceeded, ShardedReader.initAbsoluteWithBudget(a, path, .{ .bytes = budget.bytes, .tensors = 1 }));

    // Oversized shard declaration followed by invalid JSON: the budget guard
    // must run before parsing. Reading the earlier shard uses some of it up.
    const limited = try ShardedReader.initAbsoluteWithBudget(a, path, .{ .bytes = budget.bytes - 1, .tensors = 2 });
    defer limited.deinit();
    _ = try limited.findTensorMeta("a");
    var invalid: [8 + second.len]u8 = @splat('!');
    std.mem.writeInt(u64, invalid[0..8], second.len, .little);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "two", .data = &invalid });
    try std.testing.expectError(error.MetadataBudgetExceeded, limited.findTensorMeta("b"));
}

test "Decider CUDA metadata admission checks tensor count before materializing a header" {
    const a = std.testing.allocator;
    try checkTensorCount(a, "{\"__metadata__\":{},\"a\":{}}", false, 1);
    try std.testing.expectError(error.MetadataBudgetExceeded, checkTensorCount(a, "{\"a\":{},\"b\":malformed}", false, 1));
    try std.testing.expectError(error.MetadataBudgetExceeded, checkTensorCount(a, "{\"weight_map\":{\"a\":\"one\",\"b\":malformed}}", true, 1));
}

test "sharded index" {
    const allocator = std.testing.allocator;

    const json_str =
        \\{"weight_map": {"bert.embeddings.weight": "model-00001-of-00002.safetensors", "bert.encoder.weight": "model-00002-of-00002.safetensors"}}
    ;

    var index = try ShardedIndex.load(allocator, json_str);
    defer index.deinit();

    const shard1 = index.weight_map.get("bert.embeddings.weight") orelse return error.TestFailed;
    try std.testing.expectEqualStrings("model-00001-of-00002.safetensors", shard1);

    const shard2 = index.weight_map.get("bert.encoder.weight") orelse return error.TestFailed;
    try std.testing.expectEqualStrings("model-00002-of-00002.safetensors", shard2);
}

test "artifact validation checks shard headers and index membership" {
    const allocator = std.testing.allocator;
    const shard_json =
        \\{"weight":{"dtype":"F32","shape":[2],"data_offsets":[0,8]}}
    ;
    var shard_bytes: [8 + shard_json.len + 8]u8 = undefined;
    std.mem.writeInt(u64, shard_bytes[0..8], shard_json.len, .little);
    @memcpy(shard_bytes[8..][0..shard_json.len], shard_json);
    @memset(shard_bytes[8 + shard_json.len ..], 0);

    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{
        .sub_path = "model-00001-of-00001.safetensors",
        .data = &shard_bytes,
    });
    try dir.dir.writeFile(std.testing.io, .{
        .sub_path = "model.safetensors.index.json",
        .data =
        \\{"weight_map":{"weight":"model-00001-of-00001.safetensors"}}
        ,
    });
    const root = try std.fs.path.join(
        allocator,
        &.{ ".zig-cache", "tmp", dir.sub_path[0..] },
    );
    defer allocator.free(root);
    const index_path = try std.fs.path.join(
        allocator,
        &.{ root, "model.safetensors.index.json" },
    );
    defer allocator.free(index_path);
    try validateArtifactSet(allocator, null, index_path);
    var dependencies = try inspectArtifactDependencies(allocator, null, index_path);
    defer dependencies.deinit();
    try std.testing.expectEqual(@as(usize, 2), dependencies.paths.len);
    try std.testing.expectEqualStrings(index_path, dependencies.paths[0]);
    try std.testing.expect(std.mem.endsWith(
        u8,
        dependencies.paths[1],
        "model-00001-of-00001.safetensors",
    ));

    try dir.dir.writeFile(std.testing.io, .{
        .sub_path = "model.safetensors.index.json",
        .data =
        \\{"weight_map":{"other":"model-00001-of-00001.safetensors"}}
        ,
    });
    try std.testing.expectError(
        error.IndexTensorMissingFromShard,
        validateArtifactSet(allocator, null, index_path),
    );
}

test "artifact validation rejects shard path traversal" {
    const allocator = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{
        .sub_path = "model.safetensors.index.json",
        .data =
        \\{"weight_map":{"weight":"../outside.safetensors"}}
        ,
    });
    const index_path = try std.fs.path.join(
        allocator,
        &.{
            ".zig-cache",
            "tmp",
            dir.sub_path[0..],
            "model.safetensors.index.json",
        },
    );
    defer allocator.free(index_path);
    try std.testing.expectError(
        error.InvalidShardPath,
        validateArtifactSet(allocator, null, index_path),
    );
    try std.testing.expectError(error.InvalidShardPath, ShardedReader.initAbsolute(allocator, index_path));
}

pub const ShardedReader = struct {
    allocator: std.mem.Allocator,
    model_dir: []const u8,
    index: ShardedIndex,
    readers: std.StringHashMapUnmanaged(*MMapReader),
    keep_file_cache: bool = false,
    metadata_budget: ?MetadataBudget = null,
    options: HeaderOptions,

    pub fn initAbsolute(allocator: std.mem.Allocator, index_path: []const u8) !*ShardedReader {
        return initAbsoluteWithOptions(allocator, index_path, .{});
    }

    pub fn initAbsoluteWithOptions(allocator: std.mem.Allocator, index_path: []const u8, options: HeaderOptions) !*ShardedReader {
        return initShards(allocator, index_path, options, null);
    }

    pub fn initAbsoluteWithBudget(allocator: std.mem.Allocator, index_path: []const u8, budget: MetadataBudget) !*ShardedReader {
        return initShards(allocator, index_path, .{}, budget);
    }

    fn initShards(allocator: std.mem.Allocator, index_path: []const u8, options: HeaderOptions, budget: ?MetadataBudget) !*ShardedReader {
        const self = try allocator.create(ShardedReader);
        errdefer allocator.destroy(self);

        var remaining = budget;
        const index_bytes = if (remaining) |limit|
            c_file.readFileMax(allocator, index_path, limit.bytes) catch |err| switch (err) {
                error.FileTooLarge => return error.MetadataBudgetExceeded,
                else => return err,
            }
        else
            try c_file.readFile(allocator, index_path);
        defer allocator.free(index_bytes);
        if (remaining) |*limits| limits.bytes -= index_bytes.len;

        const model_dir_slice = std.fs.path.dirname(index_path) orelse return error.InvalidPath;
        const model_dir = try allocator.dupe(u8, model_dir_slice);
        errdefer allocator.free(model_dir);
        self.* = .{
            .allocator = allocator,
            .model_dir = model_dir,
            .options = options,
            .index = if (remaining) |limits| try ShardedIndex.loadLimited(allocator, index_bytes, limits.tensors) else try ShardedIndex.load(allocator, index_bytes),
            .readers = .{},
            .metadata_budget = remaining,
        };
        return self;
    }

    pub fn findTensorMeta(self: *ShardedReader, name: []const u8) !struct {
        reader: *MMapReader,
        meta: TensorMeta,
    } {
        const resolved = try self.findTensorMetaWithShard(name);
        return .{ .reader = resolved.reader, .meta = resolved.meta };
    }

    pub fn findTensorMetaWithShard(self: *ShardedReader, name: []const u8) !struct {
        shard_name: []const u8,
        reader: *MMapReader,
        meta: TensorMeta,
    } {
        const shard_name = self.index.weight_map.get(name) orelse return error.TensorNotFound;
        const reader = try self.getOrOpenReader(shard_name);
        const meta = reader.header.tensors.get(name) orelse return error.TensorNotFound;
        return .{ .shard_name = shard_name, .reader = reader, .meta = meta };
    }

    fn getOrOpenReader(self: *ShardedReader, shard_name: []const u8) !*MMapReader {
        if (self.readers.get(shard_name)) |reader| return reader;

        const shard_path = try std.fmt.allocPrint(self.allocator, "{s}/{s}", .{ self.model_dir, shard_name });
        defer self.allocator.free(shard_path);

        const reader = try self.allocator.create(MMapReader);
        errdefer self.allocator.destroy(reader);
        var budget = self.metadata_budget;
        reader.* = if (budget) |*remaining|
            try remaining.openReader(self.allocator, shard_path)
        else
            try MMapReader.openFileAbsoluteWithOptions(self.allocator, shard_path, std.math.maxInt(usize), max_header_size, self.options);
        errdefer reader.deinit();

        const key = try self.allocator.dupe(u8, shard_name);
        errdefer self.allocator.free(key);
        try self.readers.put(self.allocator, key, reader);
        self.metadata_budget = budget;
        return reader;
    }

    pub fn listNames(self: *ShardedReader, allocator: std.mem.Allocator) ![][]const u8 {
        var names = std.ArrayListUnmanaged([]const u8).empty;
        errdefer names.deinit(allocator);
        var it = self.index.weight_map.iterator();
        while (it.next()) |entry| {
            try names.append(allocator, entry.key_ptr.*);
        }
        return try names.toOwnedSlice(allocator);
    }

    pub fn deinit(self: *ShardedReader) void {
        var reader_it = self.readers.iterator();
        while (reader_it.next()) |entry| {
            if (self.keep_file_cache) {
                if (entry.value_ptr.*.mmap_region) |*region| region.preserveFileCacheOnDeinit();
            }
            entry.value_ptr.*.deinit();
            self.allocator.destroy(entry.value_ptr.*);
            self.allocator.free(entry.key_ptr.*);
        }
        self.readers.deinit(self.allocator);
        self.index.deinit();
        self.allocator.free(self.model_dir);
        self.allocator.destroy(self);
    }
};
