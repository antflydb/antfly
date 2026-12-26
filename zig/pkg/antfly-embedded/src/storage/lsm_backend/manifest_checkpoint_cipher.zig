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

//! A live checkpoint streams its body followed by the finalized frame header
//! through the authenticated immutable page codec. Moving the 32-byte header
//! to the end lets the catalog writer patch it without a second encryption
//! pass or a plaintext temporary. The reader presents the original order.
const std = @import("std");
const pages = @import("run_cipher.zig");
const io = @import("storage_io.zig");
const segments = @import("../../segment_source.zig");
const Protection = @import("wal_cipher.zig").Protection;
const Allocator = std.mem.Allocator;

pub const header_len = 32;

fn pageProtection(scope: *const Protection, sequence: u64) !pages.Protection {
    if (scope.runs == null) return error.LsmProtectionModeMismatch;
    var base = scope.manifestKey("antfly/directory/live-manifest/checkpoint-pages/v1");
    defer std.crypto.secureZero(u8, &base);
    var sequence_le: [8]u8 = undefined;
    std.mem.writeInt(u64, &sequence_le, sequence, .little);
    var result: pages.Protection = .{ .key = undefined, .io = scope.io };
    std.crypto.auth.hmac.sha2.HmacSha256.create(&result.key, &sequence_le, &base);
    return result;
}

pub fn verifyCiphertext(source: segments.Source, scope: *const Protection, id: u64, sequence: u64, buffer: []u8) !pages.Reader.VerifiedCiphertext {
    if (id == 0) return error.InvalidArgument;
    var key = try pageProtection(scope, sequence);
    defer key.deinit();
    const evidence = try pages.Reader.verifyCiphertext(source, &key, id, buffer);
    if (evidence.logical_bytes < header_len) return error.InvalidManifest;
    return evidence;
}

pub fn physicalSize(logical: usize) !usize {
    return std.math.cast(usize, try pages.physicalSize(logical)) orelse error.FileTooBig;
}

// Apply the physical file limit once to the streaming writer, without
// recomputing page framing overhead for every field in each manifest entry.
pub fn logicalLimit(physical_limit: usize) !usize {
    var low: usize = header_len;
    if (try physicalSize(low) > physical_limit) return error.FileTooBig;
    var high = physical_limit;
    while (low < high) {
        const mid = low + (high - low) / 2 + 1;
        const framed = physicalSize(mid) catch {
            high = mid - 1;
            continue;
        };
        if (framed <= physical_limit) low = mid else high = mid - 1;
    }
    return low;
}

pub const Writer = struct {
    pages: pages.Writer,

    pub fn init(self: *Writer, sink: *io.AtomicWriteSink, scope: *const Protection, id: u64, sequence: u64) !void {
        var key = try pageProtection(scope, sequence);
        defer key.deinit();
        if (scope.write_suite == .aes256_gcm) key.write_suite = .aes_256_gcm;
        try self.pages.init(sink, &key, id);
    }

    pub fn append(self: *Writer, body: []const u8) !void {
        var sink = self.pages.sink();
        try sink.appendSlice(body);
    }

    pub fn finish(self: *Writer, header: *const [header_len]u8) !void {
        try self.append(header);
        try self.pages.finish();
    }

    pub fn deinit(self: *Writer) void {
        self.pages.deinit();
    }
};

/// An immutable checkpoint is named by its descriptor until replay verifies
/// CURRENT a second time. Native providers additionally pin the actual inode.
const FileRanges = struct {
    storage: io.Storage,
    allocator: Allocator,
    path: []u8,

    fn read(ptr: *anyopaque, offset: u64, out: []u8) !void {
        const file: *FileRanges = @ptrCast(@alignCast(ptr));
        try file.storage.readFileRangeInto(file.allocator, file.path, offset, out);
    }

    fn close(ptr: *anyopaque) void {
        const file: *FileRanges = @ptrCast(@alignCast(ptr));
        file.allocator.free(file.path);
        file.allocator.destroy(file);
    }

    fn open(allocator: Allocator, storage: io.Storage, path: []const u8, length: u64) !segments.Source {
        const file = try allocator.create(FileRanges);
        errdefer allocator.destroy(file);
        file.* = .{ .storage = storage, .allocator = allocator, .path = try allocator.dupe(u8, path) };
        return .{ .ranges = .{ .ptr = file, .length = length, .read_into = read, .close = close } };
    }
};

pub const Reader = struct {
    file: pages.Reader,
    mapping: ?segments.MappedArtifact,
    header: [header_len]u8,
    length: u64,

    pub fn open(allocator: Allocator, storage: io.Storage, path: []const u8, id: u64, sequence: u64, scope: *const Protection, physical_size: u64) !Reader {
        var key = try pageProtection(scope, sequence);
        defer key.deinit();
        var mapping: ?segments.MappedArtifact = if (storage.vtable.direct_immutable_mapping and storage.vtable.map_fresh_immutable_artifact != null)
            try storage.mapFreshImmutableArtifact(allocator, path, .preserve_cached)
        else
            null;
        errdefer if (mapping) |*m| m.deinit();
        var source: segments.Source = if (mapping) |m|
            .{ .contiguous = m.bytes }
        else
            try FileRanges.open(allocator, storage, path, physical_size);
        errdefer source.close();
        if (source.len() != physical_size) return error.InvalidManifest;
        var file = try pages.Reader.open(source, &key, id);
        errdefer file.deinit();
        if (file.length < header_len) return error.InvalidManifest;
        var header: [header_len]u8 = undefined;
        try file.readInto(file.length - header_len, &header);
        return .{ .file = file, .mapping = mapping, .length = file.length, .header = header };
    }

    pub fn readInto(self: *const Reader, offset: u64, out: []u8) !void {
        if (offset > self.length or out.len > self.length - offset) return error.EndOfStream;
        errdefer std.crypto.secureZero(u8, out);
        const n: usize = @intCast(@min(header_len -| offset, out.len));
        if (n != 0) @memcpy(out[0..n], self.header[@intCast(offset)..][0..n]);
        if (n < out.len) try self.file.readInto(offset + n - header_len, out[n..]);
    }

    pub fn deinit(self: *Reader) void {
        self.file.deinit();
        self.file.source.close();
        if (self.mapping) |*m| m.deinit();
        std.crypto.secureZero(u8, &self.header);
    }
};
