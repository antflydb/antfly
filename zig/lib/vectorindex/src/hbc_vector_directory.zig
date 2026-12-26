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

//! Block-oriented immutable vector-to-leaf and vector-metadata directory.
//!
//! V2 groups the union of vector IDs into independently checksummed row
//! blocks. Each ID is encoded once; presence bitmaps select the required
//! fixed-width leaf plane and optional metadata plane. Delta-coded IDs carry
//! restart points so point lookup has bounded decode work. A compact root is
//! validated at open while block indexes and values are validated on demand.

const std = @import("std");
const Crc32 = @import("antfly_hash").Crc32;
const Allocator = std.mem.Allocator;
const Range = @import("posting_segment.zig").VerifiedReader.ValueRange;
const CheckWord = @import("antfly_platform").atomic.Value(u64);
const checked_region = @import("checked_region.zig");

const magic: [4]u8 = "AFVD".*;
const version: u16 = 2;
const header_size: usize = 8;
const block_entry_limit: usize = 256;
const block_data_target: usize = 64 * 1024;
const id_restart_interval: usize = 16;
const descriptor_size: usize = 68;
const footer_size: usize = 40;

pub const Kind = enum(u8) { leaf = 1, metadata = 2 };
const IdEncoding = enum(u8) { raw = 0, restart_varint = 1 };
const MetadataEndEncoding = enum(u8) { u16 = 0, u32 = 1 };

const Descriptor = struct {
    encoding: IdEncoding,
    metadata_end_encoding: MetadataEndEncoding,
    count: usize,
    first_id: u64,
    last_id: u64,
    data_offset: usize,
    data_len: usize,
    index_offset: usize,
    index_len: usize,
    data_checksum: u32,
    index_checksum: u32,
    metadata_count: usize,
    metadata_data_checksum: u32,
};

const BufferSink = struct {
    alloc: Allocator,
    out: std.ArrayListUnmanaged(u8) = .empty,

    fn len(self: *const BufferSink) usize {
        return self.out.items.len;
    }
    fn appendSlice(self: *BufferSink, bytes: []const u8) !void {
        try self.out.appendSlice(self.alloc, bytes);
    }
};

pub const Writer = struct {
    alloc: Allocator,
    sink: BufferSink,
    streaming: StreamingWriter,

    pub fn init(alloc: Allocator) !Writer {
        var sink: BufferSink = .{ .alloc = alloc };
        errdefer sink.out.deinit(alloc);
        const streaming = try StreamingWriter.init(alloc, &sink);
        return .{ .alloc = alloc, .sink = sink, .streaming = streaming };
    }
    pub fn deinit(self: *Writer) void {
        self.streaming.deinit();
        self.sink.out.deinit(self.alloc);
        self.* = undefined;
    }
    pub fn appendRow(self: *Writer, id: u64, leaf: ?[]const u8, metadata: ?[]const u8) !void {
        try self.streaming.appendRow(&self.sink, id, leaf, metadata);
    }
    pub fn build(self: *Writer) ![]u8 {
        const finish = try self.streaming.finish(&self.sink);
        if (finish.offset != 0 or finish.len != self.sink.out.items.len) return error.CorruptedVectorDirectory;
        return try self.sink.out.toOwnedSlice(self.alloc);
    }
};

/// File-backed writer retaining only one block plus compact root descriptors.
pub const StreamingWriter = struct {
    alloc: Allocator,
    base_offset: usize,
    ids: std.ArrayListUnmanaged(u64) = .empty,
    leaf_data_scratch: std.ArrayListUnmanaged(u8) = .empty,
    metadata_data_scratch: std.ArrayListUnmanaged(u8) = .empty,
    metadata_ends: std.ArrayListUnmanaged(u32) = .empty,
    index_scratch: std.ArrayListUnmanaged(u8) = .empty,
    descriptors: std.ArrayListUnmanaged(Descriptor) = .empty,
    active_data_offset: usize = 0,
    active_data_len: usize = 0,
    leaf_presence: [block_entry_limit / 8]u8 = @splat(0),
    metadata_presence: [block_entry_limit / 8]u8 = @splat(0),
    entry_count: u64 = 0,
    leaf_entry_count: u64 = 0,
    metadata_entry_count: u64 = 0,
    previous_id: ?u64 = null,
    finished: bool = false,

    pub const Finish = struct {
        offset: usize,
        len: usize,
        entry_count: u64,
        leaf_entry_count: u64,
        metadata_entry_count: u64,
        block_count: usize,
        value_bytes: u64,
        index_bytes: u64,
        root_bytes: usize,
        /// The nested format checksums its root and lazily validates
        /// blocks, so the outer segment need not reread the staged range.
        outer_checksum: u32 = 0,
    };

    pub fn init(alloc: Allocator, sink: anytype) !StreamingWriter {
        const base_offset = sink.len();
        var header: [header_size]u8 = @splat(0);
        @memcpy(header[0..4], &magic);
        writeU16(&header, 4, version);
        try sink.appendSlice(&header);
        var self: StreamingWriter = .{ .alloc = alloc, .base_offset = base_offset };
        errdefer self.deinit();
        try self.ids.ensureTotalCapacity(alloc, block_entry_limit);
        try self.metadata_ends.ensureTotalCapacity(alloc, block_entry_limit);
        return self;
    }
    pub fn deinit(self: *StreamingWriter) void {
        self.ids.deinit(self.alloc);
        self.leaf_data_scratch.deinit(self.alloc);
        self.metadata_data_scratch.deinit(self.alloc);
        self.metadata_ends.deinit(self.alloc);
        self.index_scratch.deinit(self.alloc);
        self.descriptors.deinit(self.alloc);
        self.* = undefined;
    }
    pub fn reserveEntries(self: *StreamingWriter, count: usize) !void {
        if (self.finished) return error.VectorDirectoryWriterFinished;
        const blocks = std.math.divCeil(usize, count, block_entry_limit) catch return error.VectorDirectoryTooLarge;
        try self.descriptors.ensureTotalCapacity(self.alloc, blocks);
    }
    pub fn appendRow(self: *StreamingWriter, sink: anytype, id: u64, leaf: ?[]const u8, metadata: ?[]const u8) !void {
        if (self.finished) return error.VectorDirectoryWriterFinished;
        if (leaf == null and metadata == null) return error.EmptyVectorDirectoryRow;
        if (self.previous_id) |previous| if (id <= previous) return error.OutOfOrderVectorDirectoryEntry;
        if (leaf) |value| if (value.len != @sizeOf(u64)) return error.InvalidVectorLeafValue;
        const metadata_len = if (metadata) |value| value.len else 0;
        _ = std.math.cast(u32, metadata_len) orelse return error.VectorDirectoryTooLarge;
        const value_len = std.math.add(usize, if (leaf != null) @sizeOf(u64) else 0, metadata_len) catch
            return error.VectorDirectoryTooLarge;
        if (self.ids.items.len == block_entry_limit or
            (self.ids.items.len != 0 and
                (self.active_data_len >= block_data_target or value_len > block_data_target - self.active_data_len)))
        {
            try self.flushBlock(sink);
        }
        if (self.ids.items.len == 0) {
            self.active_data_offset = sink.len() - self.base_offset;
            self.active_data_len = 0;
        }
        const row = self.ids.items.len;
        try self.ids.append(self.alloc, id);
        if (leaf) |value| {
            setPresence(&self.leaf_presence, row);
            try self.leaf_data_scratch.appendSlice(self.alloc, value);
            self.leaf_entry_count = std.math.add(u64, self.leaf_entry_count, 1) catch return error.VectorDirectoryTooLarge;
        }
        if (metadata) |value| {
            setPresence(&self.metadata_presence, row);
            try self.metadata_data_scratch.appendSlice(self.alloc, value);
            self.metadata_ends.appendAssumeCapacity(std.math.cast(u32, self.metadata_data_scratch.items.len) orelse
                return error.VectorDirectoryTooLarge);
            self.metadata_entry_count = std.math.add(u64, self.metadata_entry_count, 1) catch return error.VectorDirectoryTooLarge;
        }
        self.active_data_len = std.math.add(usize, self.active_data_len, value_len) catch return error.VectorDirectoryTooLarge;
        self.entry_count = std.math.add(u64, self.entry_count, 1) catch return error.VectorDirectoryTooLarge;
        self.previous_id = id;
    }
    pub fn finish(self: *StreamingWriter, sink: anytype) !Finish {
        if (self.finished) return error.VectorDirectoryWriterFinished;
        self.finished = true;
        try self.flushBlock(sink);
        const root_offset = sink.len() - self.base_offset;
        self.index_scratch.clearRetainingCapacity();
        for (self.descriptors.items) |descriptor_value| {
            const encoded = encodeDescriptor(descriptor_value);
            try self.index_scratch.appendSlice(self.alloc, &encoded);
        }
        try sink.appendSlice(self.index_scratch.items);
        var footer: [footer_size]u8 = @splat(0);
        writeU64(&footer, 0, @intCast(root_offset));
        writeU64(&footer, 8, @intCast(self.descriptors.items.len));
        writeU64(&footer, 16, self.entry_count);
        writeU32(&footer, 24, Crc32.hash(self.index_scratch.items));
        writeU16(&footer, 28, version);
        writeU32(&footer, 32, Crc32.hash(footer[0..32]));
        @memcpy(footer[36..40], &magic);
        try sink.appendSlice(&footer);
        var value_bytes: u64 = 0;
        var index_bytes: u64 = 0;
        for (self.descriptors.items) |descriptor_value| {
            value_bytes = std.math.add(u64, value_bytes, descriptor_value.data_len) catch
                return error.VectorDirectoryTooLarge;
            index_bytes = std.math.add(u64, index_bytes, descriptor_value.index_len) catch
                return error.VectorDirectoryTooLarge;
        }
        return .{
            .offset = self.base_offset,
            .len = sink.len() - self.base_offset,
            .entry_count = self.entry_count,
            .leaf_entry_count = self.leaf_entry_count,
            .metadata_entry_count = self.metadata_entry_count,
            .block_count = self.descriptors.items.len,
            .value_bytes = value_bytes,
            .index_bytes = index_bytes,
            .root_bytes = self.descriptors.items.len * descriptor_size,
        };
    }
    fn flushBlock(self: *StreamingWriter, sink: anytype) !void {
        if (self.ids.items.len == 0) return;
        if (self.leaf_data_scratch.items.len + self.metadata_data_scratch.items.len != self.active_data_len)
            return error.CorruptedVectorDirectory;

        // One block write preserves leaf and metadata planes contiguously while
        // retaining only bounded scratch. The production sink is pwrite-like,
        // so this is deliberately not one append per row.
        self.index_scratch.clearRetainingCapacity();
        try self.index_scratch.appendSlice(self.alloc, self.leaf_data_scratch.items);
        try self.index_scratch.appendSlice(self.alloc, self.metadata_data_scratch.items);
        try sink.appendSlice(self.index_scratch.items);
        const leaf_data_checksum = Crc32.hash(self.leaf_data_scratch.items);
        const metadata_data_checksum = Crc32.hash(self.metadata_data_scratch.items);

        self.index_scratch.clearRetainingCapacity();
        const raw_len = std.math.mul(usize, self.ids.items.len, @sizeOf(u64)) catch return error.VectorDirectoryTooLarge;
        const restart_count = std.math.divCeil(usize, self.ids.items.len, id_restart_interval) catch
            return error.VectorDirectoryTooLarge;
        var restart_len = std.math.mul(usize, restart_count, 12) catch return error.VectorDirectoryTooLarge;
        for (self.ids.items, 0..) |current, row| {
            if (row % id_restart_interval == 0) continue;
            restart_len = std.math.add(usize, restart_len, varintLength(current - self.ids.items[row - 1])) catch
                return error.VectorDirectoryTooLarge;
        }
        const encoding: IdEncoding = if (restart_len < raw_len) .restart_varint else .raw;
        switch (encoding) {
            .raw => for (self.ids.items) |id| try appendU64(self.alloc, &self.index_scratch, id),
            .restart_varint => {
                var delta_offset: usize = 0;
                var restart_row: usize = 0;
                while (restart_row < self.ids.items.len) : (restart_row += id_restart_interval) {
                    try appendU64(self.alloc, &self.index_scratch, self.ids.items[restart_row]);
                    try appendU32(self.alloc, &self.index_scratch, @intCast(delta_offset));
                    const group_end = @min(restart_row + id_restart_interval, self.ids.items.len);
                    for (self.ids.items[restart_row + 1 .. group_end], self.ids.items[restart_row .. group_end - 1]) |current, previous| {
                        delta_offset = std.math.add(usize, delta_offset, varintLength(current - previous)) catch
                            return error.VectorDirectoryTooLarge;
                    }
                }
                for (self.ids.items, 0..) |current, row| {
                    if (row % id_restart_interval != 0)
                        try appendVarint(self.alloc, &self.index_scratch, current - self.ids.items[row - 1]);
                }
            },
        }
        const bitmap_len = presenceBytes(self.ids.items.len);
        try self.index_scratch.appendSlice(self.alloc, self.leaf_presence[0..bitmap_len]);
        try self.index_scratch.appendSlice(self.alloc, self.metadata_presence[0..bitmap_len]);
        const metadata_end_encoding: MetadataEndEncoding = if (self.metadata_data_scratch.items.len <= std.math.maxInt(u16))
            .u16
        else
            .u32;
        for (self.metadata_ends.items) |end| switch (metadata_end_encoding) {
            .u16 => try appendU16(self.alloc, &self.index_scratch, @intCast(end)),
            .u32 => try appendU32(self.alloc, &self.index_scratch, end),
        };
        const index_offset = sink.len() - self.base_offset;
        try sink.appendSlice(self.index_scratch.items);
        try self.descriptors.append(self.alloc, .{
            .encoding = encoding,
            .metadata_end_encoding = metadata_end_encoding,
            .count = self.ids.items.len,
            .first_id = self.ids.items[0],
            .last_id = self.ids.items[self.ids.items.len - 1],
            .data_offset = self.active_data_offset,
            .data_len = self.active_data_len,
            .index_offset = index_offset,
            .index_len = self.index_scratch.items.len,
            .data_checksum = leaf_data_checksum,
            .index_checksum = Crc32.hash(self.index_scratch.items),
            .metadata_count = self.metadata_ends.items.len,
            .metadata_data_checksum = metadata_data_checksum,
        });
        self.ids.clearRetainingCapacity();
        self.leaf_data_scratch.clearRetainingCapacity();
        self.metadata_data_scratch.clearRetainingCapacity();
        self.metadata_ends.clearRetainingCapacity();
        @memset(&self.leaf_presence, 0);
        @memset(&self.metadata_presence, 0);
        self.active_data_len = 0;
    }
};

pub const Reader = struct {
    alloc: Allocator,
    data: []const u8,
    root_offset: usize,
    block_count: usize,
    entry_count: usize,
    root_bytes: []const u8,
    range: ?Range = null,
    owns_metadata: bool = true,
    mapped_checksum_reads: bool = false,
    compact_metadata_reads: bool = false,
    verified_indexes: []CheckWord,
    verified_leaf_data: []CheckWord,
    verified_metadata_data: []CheckWord,
    block_view: ?BlockView = null,

    const BlockView = struct { index: []const u8, leaf: []const u8 = &.{}, metadata: []const u8 = &.{} };

    fn rootRegion(header: []const u8, footer: []const u8, length: usize) !checked_region.Region {
        if (!std.mem.eql(u8, header[0..4], &magic) or !std.mem.eql(u8, footer[36..40], &magic)) return error.CorruptedVectorDirectory;
        if (readU16(header, 4) != version or readU16(header, 6) != 0 or readU16(footer, 28) != version or readU16(footer, 30) != 0) return error.UnsupportedVectorDirectoryVersion;
        if (readU32(footer, 32) != Crc32.hash(footer[0..32])) return error.VectorDirectoryChecksumMismatch;
        return checked_region.exactTail(length, footer_size, header_size, readU64(footer, 0), readU64(footer, 8), descriptor_size) catch error.CorruptedVectorDirectory;
    }

    pub fn init(alloc: Allocator, data: []const u8) !Reader {
        if (data.len < header_size + footer_size) return error.CorruptedVectorDirectory;
        const footer = data[data.len - footer_size ..];
        const root = try rootRegion(data[0..header_size], footer, data.len);
        return initParts(alloc, data, null, root.offset, root.slice(data), footer);
    }

    pub fn initRange(alloc: Allocator, source: Range, budget: usize) !Reader {
        if (source.len < header_size + footer_size) return error.CorruptedVectorDirectory;
        var header: [header_size]u8 = undefined;
        var footer: [footer_size]u8 = undefined;
        try source.readInto(0, &header);
        try source.readInto(source.len - footer_size, &footer);
        const root = try rootRegion(&header, &footer, source.len);
        if (root.len > budget) return error.ProtectedPostingGenerationTooLarge;
        const bytes = try alloc.alloc(u8, root.len);
        errdefer {
            std.crypto.secureZero(u8, bytes);
            alloc.free(bytes);
        }
        try source.readInto(root.offset, bytes);
        return initParts(alloc, &.{}, source, root.offset, bytes, &footer);
    }

    fn initParts(alloc: Allocator, data: []const u8, range: ?Range, offset: usize, root: []const u8, footer: []const u8) !Reader {
        if (readU32(footer, 24) != Crc32.hash(root)) return error.VectorDirectoryChecksumMismatch;
        const block_count = root.len / descriptor_size;
        const words = if (range != null) 0 else std.math.divCeil(usize, block_count, @bitSizeOf(u64)) catch return error.CorruptedVectorDirectory;
        const indexes = try alloc.alloc(CheckWord, words);
        errdefer alloc.free(indexes);
        const leaves = try alloc.alloc(CheckWord, words);
        errdefer alloc.free(leaves);
        const metadata = try alloc.alloc(CheckWord, words);
        errdefer alloc.free(metadata);
        for (indexes, leaves, metadata) |*a, *b, *c| {
            a.* = .init(0);
            b.* = .init(0);
            c.* = .init(0);
        }
        const reader: Reader = .{
            .alloc = alloc,
            .data = data,
            .range = range,
            .root_offset = offset,
            .root_bytes = root,
            .block_count = block_count,
            .entry_count = std.math.cast(usize, readU64(footer, 16)) orelse return error.CorruptedVectorDirectory,
            .verified_indexes = indexes,
            .verified_leaf_data = leaves,
            .verified_metadata_data = metadata,
        };
        try reader.validateRoot();
        return reader;
    }

    pub fn borrow(self: Reader) Reader {
        var result = self;
        result.owns_metadata = false;
        return result;
    }

    pub fn deinit(self: *Reader) void {
        if (!self.owns_metadata) return;
        if (self.range != null) {
            std.crypto.secureZero(u8, @constCast(self.root_bytes));
            self.alloc.free(self.root_bytes);
        }
        self.alloc.free(self.verified_indexes);
        self.alloc.free(self.verified_leaf_data);
        self.alloc.free(self.verified_metadata_data);
        self.* = undefined;
    }

    pub fn get(self: Reader, kind: Kind, id: u64) !?[]const u8 {
        if (self.range != null) return error.VectorDirectoryRequiresLease;
        const block_index = self.findBlock(id) orelse return null;
        const descriptor_value = try self.descriptor(block_index);
        try self.validateBlock(block_index, descriptor_value, kind);
        const row = (try self.findRow(descriptor_value, id)) orelse return null;
        return try self.valueAt(descriptor_value, kind, row);
    }
    /// Resolve a sorted batch with one descriptor/verification per touched
    /// block. Views borrow this immutable reader; absent rows stay absent.
    pub fn getManySorted(self: Reader, kind: Kind, ids: []const u64, values: []?[]const u8) !void {
        if (self.range != null) return error.VectorDirectoryRequiresLease;
        if (ids.len != values.len) return error.InvalidArgument;
        for (ids, 0..) |id, i| if (i != 0 and ids[i - 1] > id) return error.InvalidArgument;
        @memset(values, null);
        var hint: @import("mapped_checksum_read.zig").Hint = .{};
        defer hint.release();
        var covered_until: usize = 0;
        var position: usize = 0;
        while (position < ids.len) {
            const block = self.findBlock(ids[position]) orelse {
                position += 1;
                continue;
            };
            const descriptor_value = try self.descriptor(block);
            if (@import("builtin").os.tag == .linux and self.mapped_checksum_reads and kind == .metadata and position >= covered_until and
                ids.len - position > 1 and !isVerified(self.verified_metadata_data, block))
            {
                hint.release();
                if (try self.metadataReadWindow(ids[position..], block, descriptor_value)) |window| {
                    hint = @import("mapped_checksum_read.zig").advise(window.bytes);
                    if (hint.bytes != 0) covered_until = position + window.ids;
                }
            }
            try self.validateBlockWithAdvice(block, descriptor_value, kind, position < covered_until);
            while (position < ids.len and ids[position] <= descriptor_value.last_id) : (position += 1) {
                const row = (try self.findRow(descriptor_value, ids[position])) orelse continue;
                values[position] = try self.valueAt(descriptor_value, kind, row);
            }
        }
    }

    const ReadWindow = struct { bytes: []const u8, ids: usize };

    // Before the index checksum passes we cannot trust the presence bitmap.
    // At most eight bytes per row precede the metadata. Even if every row
    // has a leaf, the remaining suffix and row index must both be read.
    fn metadataSuffix(self: Reader, desc: Descriptor) []const u8 {
        const offset = desc.data_offset + @min(desc.count * @sizeOf(u64), desc.data_len);
        return self.data[offset .. desc.index_offset + desc.index_len];
    }

    fn compactWindow(self: Reader, ids: []const u64, first: usize, desc: Descriptor) !?ReadWindow {
        const page = std.heap.pageSize();
        const start = desc.index_offset + desc.index_len - self.metadataSuffix(desc).len;
        var block = first;
        var current = desc;
        var consumed: usize = 0;
        var end = start;
        while (current.metadata_count != 0 and !isVerified(self.verified_metadata_data, block)) {
            const next = current.index_offset + current.index_len;
            if (next - start > @import("mapped_checksum_read.zig").max_advice_bytes) break;
            // Join only consecutive requested blocks whose necessary page
            // ranges overlap or touch. Do not add a page of leaf-only data.
            if (block != first and
                std.mem.alignBackward(usize, @intFromPtr(self.metadataSuffix(current).ptr), page) >
                    std.mem.alignForward(usize, @intFromPtr(self.data.ptr) + end, page)) break;
            end = next;
            while (consumed < ids.len and ids[consumed] <= current.last_id) consumed += 1;
            if (consumed == ids.len or block + 1 == self.block_count) break;
            block += 1;
            current = try self.descriptor(block);
            if (ids[consumed] < current.first_id or ids[consumed] > current.last_id) break;
        }
        if (end <= desc.index_offset + desc.index_len) return null;
        return .{ .bytes = self.data[start..end], .ids = consumed };
    }

    // Bundle checksum reads only for cold blocks in this sorted request. Limit
    // gaps to one quarter of requested block bytes and use the shared advice
    // budget. Readers can always fall back to per-block demand and validation.
    fn metadataReadWindow(self: Reader, ids: []const u64, first: usize, desc: Descriptor) !?ReadWindow {
        if (self.compact_metadata_reads and desc.count * @sizeOf(u64) > (desc.data_len + desc.index_len) / 4)
            return self.compactWindow(ids, first, desc);
        var block = first;
        var current = desc;
        var used: usize = 0;
        var consumed: usize = 0;
        var result: ?ReadWindow = null;
        while (current.metadata_count != 0 and !isVerified(self.verified_metadata_data, block)) {
            const end = current.index_offset + current.index_len;
            const extent = end - desc.data_offset;
            if (extent > @import("mapped_checksum_read.zig").max_advice_bytes) break;
            const block_bytes = current.data_len + current.index_len;
            // Leaf-only bytes can account for up to eight bytes per row.
            if (current.count * @sizeOf(u64) > block_bytes / 4) break;
            used += block_bytes;
            if (extent - used > used / 4) break;
            while (consumed < ids.len and ids[consumed] <= current.last_id) consumed += 1;
            if (block != first) result = .{ .bytes = self.data[desc.data_offset..end], .ids = consumed };
            if (consumed == ids.len) break;
            block = self.findBlock(ids[consumed]) orelse break;
            current = try self.descriptor(block);
        }
        return result;
    }

    pub fn contains(self: Reader, kind: Kind, id: u64) !bool {
        const block_index = self.findBlock(id) orelse return false;
        const descriptor_value = try self.descriptor(block_index);
        if (self.range != null) {
            var block = try self.readBlock(self.alloc, block_index, null, max_query_bytes);
            defer block.deinit();
            const view = block.view(self);
            const row = (try view.findRow(descriptor_value, id)) orelse return false;
            return view.present(descriptor_value, kind, row);
        }
        try self.validateBlock(block_index, descriptor_value, null);
        const row = (try self.findRow(descriptor_value, id)) orelse return false;
        return self.present(descriptor_value, kind, row);
    }

    fn findBlock(self: Reader, id: u64) ?usize {
        var lo: usize = 0;
        var hi = self.block_count;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            const descriptor_value = self.descriptor(mid) catch return null;
            if (descriptor_value.last_id < id) lo = mid + 1 else hi = mid;
        }
        if (lo >= self.block_count) return null;
        const descriptor_value = self.descriptor(lo) catch return null;
        if (id < descriptor_value.first_id or id > descriptor_value.last_id) return null;
        return lo;
    }

    pub fn readOwned(self: Reader, alloc: Allocator, kind: Kind, id: u64) !?[]u8 {
        const i = self.findBlock(id) orelse return null;
        var block = try self.readBlock(alloc, i, kind, max_block_bytes);
        defer block.deinit();
        const view = block.view(self);
        const row = (try view.findRow(block.descriptor, id)) orelse return null;
        const value = (try view.valueAt(block.descriptor, kind, row)) orelse return null;
        if (block.takePlane(value)) |owned| return owned;
        return try alloc.dupe(u8, value);
    }

    fn readBlock(self: Reader, alloc: Allocator, block_index: usize, kind: ?Kind, limit: usize) !OwnedBlock {
        const source = self.range orelse return error.CorruptedVectorDirectory;
        const d = try self.descriptor(block_index);
        if (d.index_len > limit) return error.ResourceBudgetExceeded;
        var block: OwnedBlock = .{ .alloc = alloc, .id = block_index, .kind = kind, .root = self.root_bytes.ptr, .descriptor = d, .index = try alloc.alloc(u8, d.index_len) };
        errdefer block.deinit();
        // Metadata ends exactly where the index begins. The index must
        // validate before we know how much of that page belongs to it.
        var scratch: [4096]u8 = undefined;
        const prefix = try source.readWithPrefix(d.index_offset, block.index, if (kind == .metadata and d.metadata_count != 0) &scratch else scratch[0..0]);
        defer std.crypto.secureZero(u8, prefix);
        var flags: [3]CheckWord = @splat(.init(0));
        var view = block.view(self);
        view.verified_indexes = flags[0..1];
        view.verified_leaf_data = flags[1..2];
        view.verified_metadata_data = flags[2..3];
        try view.validateBlock(0, d, null);
        if (kind) |plane| {
            const leaf_bytes = countPresence(view.leafBitmap(d), d.count) * @sizeOf(u64);
            const offset = if (plane == .leaf) 0 else leaf_bytes;
            const length = if (plane == .leaf) leaf_bytes else d.data_len - leaf_bytes;
            if (length > limit - d.index_len) return error.ResourceBudgetExceeded;
            block.values = try alloc.alloc(u8, length);
            const reused = @min(prefix.len, length);
            const unread = length - reused;
            if (unread != 0) try source.readInto(d.data_offset + offset, block.values[0..unread]);
            @memcpy(block.values[unread..], prefix[prefix.len - reused ..]);
            if (plane == .leaf) view.block_view.?.leaf = block.values else view.block_view.?.metadata = block.values;
            try view.validateBlock(0, d, plane);
        }
        return block;
    }

    pub const Item = struct { kind: Kind, id: u64, value: []const u8 };
    pub const Iterator = struct {
        reader: Reader,
        kind: Kind = .leaf,
        all_kinds: bool = false,
        block_index: usize = 0,
        row: usize = 0,
        descriptor_value: ?Descriptor = null,
        delta_cursor: usize = 0,
        current_id: u64 = 0,
        active: ?OwnedBlock = null,

        pub fn deinit(self: *Iterator) void {
            if (self.active) |*block| block.deinit();
            self.active = null;
        }

        fn blockReader(self: *Iterator) Reader {
            return if (self.active) |block| block.view(self.reader) else self.reader;
        }

        pub fn next(self: *Iterator) !?Item {
            while (true) {
                while (self.descriptor_value == null or self.row >= self.descriptor_value.?.count) {
                    self.deinit();
                    if (self.block_index >= self.reader.block_count) {
                        if (self.all_kinds and self.kind == .leaf) {
                            self.kind = .metadata;
                            self.block_index = 0;
                            self.descriptor_value = null;
                            continue;
                        }
                        return null;
                    }
                    const current_block = self.block_index;
                    const descriptor_value = try self.reader.descriptor(current_block);
                    if (self.reader.range != null)
                        self.active = try self.reader.readBlock(self.reader.alloc, current_block, self.kind, max_block_bytes)
                    else
                        try self.reader.validateBlock(current_block, descriptor_value, self.kind);
                    self.block_index += 1;
                    self.row = 0;
                    self.delta_cursor = 0;
                    self.current_id = descriptor_value.first_id;
                    self.descriptor_value = descriptor_value;
                }
                const descriptor_value = self.descriptor_value.?;
                const id = try self.decodeNextId(descriptor_value);
                const row = self.row;
                self.row += 1;
                if (try self.blockReader().valueAt(descriptor_value, self.kind, row)) |value|
                    return .{ .kind = self.kind, .id = id, .value = value };
            }
        }

        fn decodeNextId(self: *Iterator, descriptor_value: Descriptor) !u64 {
            const reader = self.blockReader();
            return switch (descriptor_value.encoding) {
                .raw => readU64(reader.idBytes(descriptor_value), self.row * @sizeOf(u64)),
                .restart_varint => blk: {
                    const row_in_group = self.row % id_restart_interval;
                    if (row_in_group == 0) {
                        const restart = reader.restartAt(descriptor_value, self.row / id_restart_interval);
                        self.current_id = restart.id;
                        self.delta_cursor = restart.delta_offset;
                    } else {
                        const decoded = try readVarint(reader.deltaBytes(descriptor_value), &self.delta_cursor);
                        self.current_id = std.math.add(u64, self.current_id, decoded) catch return error.CorruptedVectorDirectory;
                    }
                    break :blk self.current_id;
                },
            };
        }
    };
    pub fn iterator(self: Reader) Iterator {
        return .{ .reader = self, .all_kinds = true };
    }
    pub fn kindIterator(self: Reader, kind: Kind) Iterator {
        return .{ .reader = self, .kind = kind };
    }
    pub fn entryCount(self: Reader) usize {
        return self.entry_count;
    }

    fn descriptor(self: Reader, index: usize) !Descriptor {
        if (index >= self.block_count) return error.CorruptedVectorDirectory;
        return decodeDescriptor(self.root_bytes[index * descriptor_size ..][0..descriptor_size]);
    }
    fn validateRoot(self: Reader) !void {
        var previous: ?Descriptor = null;
        var previous_end = header_size;
        var observed_entries: usize = 0;
        for (0..self.block_count) |index| {
            const current = try self.descriptor(index);
            if (current.count == 0 or current.count > block_entry_limit or current.first_id > current.last_id) return error.CorruptedVectorDirectory;
            if (current.data_offset != previous_end or current.data_offset > current.index_offset) return error.CorruptedVectorDirectory;
            if (current.data_len != current.index_offset - current.data_offset) return error.CorruptedVectorDirectory;
            if (current.index_offset > self.root_offset or current.index_len > self.root_offset - current.index_offset) return error.CorruptedVectorDirectory;
            if (self.range != null) {
                if (current.data_len +| current.index_len > max_block_bytes) return error.ProtectedPostingGenerationTooLarge;
                // Native writers put a value larger than their target in a
                // singleton block. That lets a query take the entire plane.
                if (current.data_len > max_block_bytes / 2 and current.metadata_count > 1) return error.ProtectedPostingGenerationTooLarge;
            }
            if (current.metadata_count > current.count) return error.CorruptedVectorDirectory;
            const bitmap_bytes = std.math.mul(usize, presenceBytes(current.count), 2) catch return error.CorruptedVectorDirectory;
            const lengths_len = std.math.mul(usize, current.metadata_count, metadataEndWidth(current)) catch return error.CorruptedVectorDirectory;
            if (current.index_len < bitmap_bytes + lengths_len) return error.CorruptedVectorDirectory;
            if (current.encoding == .raw) {
                const ids_len = std.math.mul(usize, current.count, @sizeOf(u64)) catch return error.CorruptedVectorDirectory;
                if (current.index_len - bitmap_bytes - lengths_len != ids_len) return error.CorruptedVectorDirectory;
            } else {
                const restart_count = std.math.divCeil(usize, current.count, id_restart_interval) catch
                    return error.CorruptedVectorDirectory;
                const minimum_ids_len = std.math.mul(usize, restart_count, 12) catch return error.CorruptedVectorDirectory;
                const ids_len = current.index_len - bitmap_bytes - lengths_len;
                if (ids_len < minimum_ids_len or ids_len > minimum_ids_len + (current.count - restart_count) * 10) return error.CorruptedVectorDirectory;
            }
            if (previous) |old| if (current.first_id <= old.last_id) return error.CorruptedVectorDirectory;
            observed_entries = std.math.add(usize, observed_entries, current.count) catch return error.CorruptedVectorDirectory;
            previous_end = current.index_offset + current.index_len;
            previous = current;
        }
        if (observed_entries != self.entry_count) return error.CorruptedVectorDirectory;
        if (previous_end != self.root_offset) return error.CorruptedVectorDirectory;
    }
    fn validateBlock(self: Reader, block_index: usize, descriptor_value: Descriptor, verify_data: ?Kind) !void {
        return self.validateBlockWithAdvice(block_index, descriptor_value, verify_data, false);
    }
    fn validateBlockWithAdvice(self: Reader, block_index: usize, descriptor_value: Descriptor, verify_data: ?Kind, covered: bool) !void {
        var block_hint: @import("mapped_checksum_read.zig").Hint = .{};
        defer block_hint.release();
        var advised_metadata = covered;
        if (!isVerified(self.verified_indexes, block_index)) {
            const index = self.indexBytes(descriptor_value);
            if (self.mapped_checksum_reads and !covered) {
                // The metadata plane immediately precedes the row index. One
                // bounded read covers both checksums on a first metadata hit.
                const extent = descriptor_value.data_len + index.len;
                if (verify_data == .metadata and descriptor_value.metadata_count != 0 and
                    descriptor_value.count * @sizeOf(u64) <= extent / 4 and extent <= @import("mapped_checksum_read.zig").max_advice_bytes)
                {
                    block_hint = @import("mapped_checksum_read.zig").advise(self.data[descriptor_value.data_offset..][0..extent]);
                    advised_metadata = true;
                } else if (self.compact_metadata_reads and verify_data == .metadata and descriptor_value.metadata_count != 0) {
                    block_hint = @import("mapped_checksum_read.zig").advise(self.metadataSuffix(descriptor_value));
                    advised_metadata = block_hint.bytes != 0;
                } else block_hint = @import("mapped_checksum_read.zig").advise(index);
            }
            if (Crc32.hash(index) != descriptor_value.index_checksum) return error.VectorDirectoryChecksumMismatch;
            switch (descriptor_value.encoding) {
                .raw => {
                    var previous = readU64(index, 0);
                    if (previous != descriptor_value.first_id) return error.CorruptedVectorDirectory;
                    for (1..descriptor_value.count) |row| {
                        const id = readU64(index, row * @sizeOf(u64));
                        if (id <= previous) return error.CorruptedVectorDirectory;
                        previous = id;
                    }
                    if (previous != descriptor_value.last_id) return error.CorruptedVectorDirectory;
                },
                .restart_varint => {
                    const restart_count = self.restartCount(descriptor_value);
                    const deltas = self.deltaBytes(descriptor_value);
                    var previous_id: ?u64 = null;
                    for (0..restart_count) |restart_index| {
                        const restart = self.restartAt(descriptor_value, restart_index);
                        if (restart.delta_offset > deltas.len) return error.CorruptedVectorDirectory;
                        if (previous_id) |old| if (restart.id <= old) return error.CorruptedVectorDirectory;
                        var cursor = restart.delta_offset;
                        var id = restart.id;
                        const first_row = restart_index * id_restart_interval;
                        const end_row = @min(first_row + id_restart_interval, descriptor_value.count);
                        var row = first_row + 1;
                        while (row < end_row) : (row += 1) {
                            const delta = try readVarint(deltas, &cursor);
                            if (delta == 0) return error.CorruptedVectorDirectory;
                            id = std.math.add(u64, id, delta) catch return error.CorruptedVectorDirectory;
                        }
                        const expected_end = if (restart_index + 1 < restart_count)
                            self.restartAt(descriptor_value, restart_index + 1).delta_offset
                        else
                            deltas.len;
                        if (cursor != expected_end) return error.CorruptedVectorDirectory;
                        previous_id = id;
                    }
                    if (self.restartAt(descriptor_value, 0).id != descriptor_value.first_id or
                        previous_id.? != descriptor_value.last_id) return error.CorruptedVectorDirectory;
                },
            }
            if (countPresence(self.leafBitmap(descriptor_value), descriptor_value.count) +
                countPresence(self.metadataBitmap(descriptor_value), descriptor_value.count) == 0)
                return error.CorruptedVectorDirectory;
            for (0..descriptor_value.count) |row| {
                if (!self.present(descriptor_value, .leaf, row) and !self.present(descriptor_value, .metadata, row))
                    return error.CorruptedVectorDirectory;
            }
            const bitmap_len = presenceBytes(descriptor_value.count);
            const used_tail_bits: u3 = @intCast(descriptor_value.count % 8);
            if (used_tail_bits != 0) {
                const unused_mask = ~((@as(u8, 1) << used_tail_bits) - 1);
                if (self.leafBitmap(descriptor_value)[bitmap_len - 1] & unused_mask != 0 or
                    self.metadataBitmap(descriptor_value)[bitmap_len - 1] & unused_mask != 0)
                    return error.CorruptedVectorDirectory;
            }
            if (countPresence(self.metadataBitmap(descriptor_value), descriptor_value.count) != descriptor_value.metadata_count)
                return error.CorruptedVectorDirectory;
            const leaf_bytes = countPresence(self.leafBitmap(descriptor_value), descriptor_value.count) * @sizeOf(u64);
            if (leaf_bytes > descriptor_value.data_len) return error.CorruptedVectorDirectory;
            var previous_end: usize = 0;
            for (0..descriptor_value.metadata_count) |ordinal| {
                const end = try self.metadataEnd(descriptor_value, ordinal);
                if (end < previous_end or end > descriptor_value.data_len - leaf_bytes) return error.CorruptedVectorDirectory;
                previous_end = end;
            }
            if (leaf_bytes + previous_end != descriptor_value.data_len) return error.CorruptedVectorDirectory;
            markVerified(self.verified_indexes, block_index);
        }
        if (verify_data) |kind| {
            switch (kind) {
                .leaf => if (!isVerified(self.verified_leaf_data, block_index)) {
                    const bytes = self.leafDataBytes(descriptor_value);
                    var hint: @import("mapped_checksum_read.zig").Hint = if (self.mapped_checksum_reads) @import("mapped_checksum_read.zig").advise(bytes) else .{};
                    defer hint.release();
                    if (Crc32.hash(bytes) != descriptor_value.data_checksum)
                        return error.VectorDirectoryChecksumMismatch;
                    markVerified(self.verified_leaf_data, block_index);
                },
                .metadata => if (!isVerified(self.verified_metadata_data, block_index)) {
                    const bytes = self.metadataDataBytes(descriptor_value);
                    var hint: @import("mapped_checksum_read.zig").Hint = if (self.mapped_checksum_reads and !advised_metadata) @import("mapped_checksum_read.zig").advise(bytes) else .{};
                    defer hint.release();
                    if (Crc32.hash(bytes) != descriptor_value.metadata_data_checksum)
                        return error.VectorDirectoryChecksumMismatch;
                    markVerified(self.verified_metadata_data, block_index);
                },
            }
        }
    }
    fn findRow(self: Reader, descriptor_value: Descriptor, id: u64) !?usize {
        const ids = self.idBytes(descriptor_value);
        return switch (descriptor_value.encoding) {
            .raw => blk: {
                var lo: usize = 0;
                var hi = descriptor_value.count;
                while (lo < hi) {
                    const mid = lo + (hi - lo) / 2;
                    if (readU64(ids, mid * @sizeOf(u64)) < id) lo = mid + 1 else hi = mid;
                }
                if (lo < descriptor_value.count and readU64(ids, lo * @sizeOf(u64)) == id) break :blk lo;
                break :blk null;
            },
            .restart_varint => blk: {
                const restart_count = self.restartCount(descriptor_value);
                var lo: usize = 0;
                var hi = restart_count;
                while (lo < hi) {
                    const mid = lo + (hi - lo) / 2;
                    if (self.restartAt(descriptor_value, mid).id <= id) lo = mid + 1 else hi = mid;
                }
                if (lo == 0) break :blk null;
                const restart_index = lo - 1;
                const restart = self.restartAt(descriptor_value, restart_index);
                var cursor = restart.delta_offset;
                var found = restart.id;
                var row = restart_index * id_restart_interval;
                if (found == id) break :blk row;
                const end_row = @min(row + id_restart_interval, descriptor_value.count);
                row += 1;
                while (row < end_row) : (row += 1) {
                    found = std.math.add(u64, found, try readVarint(self.deltaBytes(descriptor_value), &cursor)) catch return error.CorruptedVectorDirectory;
                    if (found == id) break :blk row;
                    if (found > id) break;
                }
                break :blk null;
            },
        };
    }
    fn valueAt(self: Reader, descriptor_value: Descriptor, kind: Kind, row: usize) !?[]const u8 {
        if (row >= descriptor_value.count) return error.CorruptedVectorDirectory;
        if (!self.present(descriptor_value, kind, row)) return null;
        return switch (kind) {
            .leaf => blk: {
                const ordinal = presenceRank(self.leafBitmap(descriptor_value), row);
                break :blk self.leafDataBytes(descriptor_value)[ordinal * @sizeOf(u64) ..][0..@sizeOf(u64)];
            },
            .metadata => blk: {
                const ordinal = presenceRank(self.metadataBitmap(descriptor_value), row);
                const offset = try self.metadataOffset(descriptor_value, ordinal);
                const len = try self.metadataLength(descriptor_value, ordinal);
                break :blk self.metadataDataBytes(descriptor_value)[offset..][0..len];
            },
        };
    }
    fn indexBytes(self: Reader, descriptor_value: Descriptor) []const u8 {
        if (self.block_view) |view| return view.index;
        return self.data[descriptor_value.index_offset..][0..descriptor_value.index_len];
    }
    fn idBytes(self: Reader, descriptor_value: Descriptor) []const u8 {
        const suffix_len = presenceBytes(descriptor_value.count) * 2 + descriptor_value.metadata_count * metadataEndWidth(descriptor_value);
        return self.indexBytes(descriptor_value)[0 .. descriptor_value.index_len - suffix_len];
    }
    fn restartCount(_: Reader, descriptor_value: Descriptor) usize {
        return std.math.divCeil(usize, descriptor_value.count, id_restart_interval) catch unreachable;
    }
    const Restart = struct { id: u64, delta_offset: usize };
    fn restartAt(self: Reader, descriptor_value: Descriptor, index: usize) Restart {
        const ids = self.idBytes(descriptor_value);
        const offset = index * 12;
        return .{ .id = readU64(ids, offset), .delta_offset = readU32(ids, offset + 8) };
    }
    fn deltaBytes(self: Reader, descriptor_value: Descriptor) []const u8 {
        const ids = self.idBytes(descriptor_value);
        return ids[self.restartCount(descriptor_value) * 12 ..];
    }
    fn leafBitmap(self: Reader, descriptor_value: Descriptor) []const u8 {
        const ids_len = self.idBytes(descriptor_value).len;
        return self.indexBytes(descriptor_value)[ids_len..][0..presenceBytes(descriptor_value.count)];
    }
    fn metadataBitmap(self: Reader, descriptor_value: Descriptor) []const u8 {
        const ids_len = self.idBytes(descriptor_value).len;
        const bitmap_len = presenceBytes(descriptor_value.count);
        return self.indexBytes(descriptor_value)[ids_len + bitmap_len ..][0..bitmap_len];
    }
    fn present(self: Reader, descriptor_value: Descriptor, kind: Kind, row: usize) bool {
        const bitmap = switch (kind) {
            .leaf => self.leafBitmap(descriptor_value),
            .metadata => self.metadataBitmap(descriptor_value),
        };
        return hasPresence(bitmap, row);
    }
    fn dataBytes(self: Reader, descriptor_value: Descriptor) []const u8 {
        return self.data[descriptor_value.data_offset..][0..descriptor_value.data_len];
    }
    fn leafDataBytes(self: Reader, descriptor_value: Descriptor) []const u8 {
        if (self.block_view) |view| return view.leaf;
        const len = countPresence(self.leafBitmap(descriptor_value), descriptor_value.count) * @sizeOf(u64);
        return self.data[descriptor_value.data_offset..][0..len];
    }
    fn metadataDataBytes(self: Reader, descriptor_value: Descriptor) []const u8 {
        if (self.block_view) |view| return view.metadata;
        const leaf_len = self.leafDataBytes(descriptor_value).len;
        return self.data[descriptor_value.data_offset + leaf_len ..][0 .. descriptor_value.data_len - leaf_len];
    }
    fn metadataLength(self: Reader, descriptor_value: Descriptor, ordinal: usize) !usize {
        if (ordinal >= descriptor_value.metadata_count) return error.CorruptedVectorDirectory;
        return (try self.metadataEnd(descriptor_value, ordinal)) - try self.metadataOffset(descriptor_value, ordinal);
    }
    fn metadataOffset(self: Reader, descriptor_value: Descriptor, ordinal: usize) !usize {
        if (ordinal >= descriptor_value.metadata_count) return error.CorruptedVectorDirectory;
        return if (ordinal == 0) 0 else try self.metadataEnd(descriptor_value, ordinal - 1);
    }
    fn metadataEnd(self: Reader, descriptor_value: Descriptor, ordinal: usize) !usize {
        if (ordinal >= descriptor_value.metadata_count) return error.CorruptedVectorDirectory;
        const index = self.indexBytes(descriptor_value);
        const width = metadataEndWidth(descriptor_value);
        const offset = index.len - descriptor_value.metadata_count * width + ordinal * width;
        return switch (descriptor_value.metadata_end_encoding) {
            .u16 => readU16(index, offset),
            .u32 => readU32(index, offset),
        };
    }
};

pub const max_query_bytes = 64 * 1024 * 1024;
const max_block_bytes = max_query_bytes - 8 * 1024;

pub const OwnedBlock = struct {
    alloc: Allocator,
    id: usize,
    kind: ?Kind,
    root: [*]const u8,
    descriptor: Descriptor,
    index: []u8,
    values: []u8 = &.{},

    fn view(self: OwnedBlock, reader: Reader) Reader {
        var result = reader;
        result.block_view = .{
            .index = self.index,
            .leaf = if (self.kind == .leaf) self.values else &.{},
            .metadata = if (self.kind == .metadata) self.values else &.{},
        };
        return result;
    }

    fn deinit(self: *OwnedBlock) void {
        std.crypto.secureZero(u8, self.index);
        self.alloc.free(self.index);
        std.crypto.secureZero(u8, self.values);
        self.alloc.free(self.values);
        self.* = undefined;
    }

    fn takePlane(self: *OwnedBlock, value: []const u8) ?[]u8 {
        if (value.len == 0 or value.len != self.values.len or value.ptr != self.values.ptr) return null;
        const owned = self.values;
        self.values = &.{};
        return owned;
    }

    pub fn residentBytes(self: *const OwnedBlock) usize {
        return self.index.len + self.values.len;
    }
};

/// Owns selected values until the query releases them, plus one reusable
/// verified block plane. Sparse probes never pin a whole block per result.
pub const QueryRows = struct {
    const Key = struct { directory: usize, id: u64, kind: Kind };
    rows: std.AutoHashMapUnmanaged(Key, []u8) = .empty,
    selected_bytes: usize = 0,
    active: ?OwnedBlock = null,

    pub fn deinit(self: *QueryRows, alloc: Allocator) void {
        if (self.active) |*block| block.deinit();
        var rows = self.rows.valueIterator();
        while (rows.next()) |record| {
            std.crypto.secureZero(u8, record.*);
            alloc.free(record.*);
        }
        self.rows.deinit(alloc);
        self.* = .{};
    }

    fn mapCharge(count: usize) usize {
        return if (count == 0) 0 else @max(16, count * 4) * (@sizeOf(Key) + @sizeOf([]u8) + 1);
    }

    pub fn charge(self: *const QueryRows) usize {
        return self.selected_bytes + mapCharge(self.rows.count()) + if (self.active) |block| block.residentBytes() else 0;
    }

    pub fn get(self: *QueryRows, alloc: Allocator, reader: Reader, kind: Kind, id: u64, limit: usize) !?[]const u8 {
        if (reader.range == null) return reader.get(kind, id);
        const key: Key = .{ .directory = @intFromPtr(reader.root_bytes.ptr), .id = id, .kind = kind };
        if (self.rows.get(key)) |found| return found;
        const index = reader.findBlock(id) orelse return null;
        const map_bytes = mapCharge(@as(usize, self.rows.count()) + 1);
        if (map_bytes + self.selected_bytes > limit) return error.ResourceBudgetExceeded;
        const remaining = limit - (map_bytes + self.selected_bytes);
        if (self.active == null or self.active.?.root != reader.root_bytes.ptr or self.active.?.id != index or self.active.?.kind != kind) {
            if (self.active) |*old| old.deinit();
            self.active = null;
            self.active = try reader.readBlock(alloc, index, kind, remaining);
        }
        const block = &self.active.?;
        if (block.residentBytes() > remaining) return error.ResourceBudgetExceeded;
        const view = block.view(reader);
        const row = (try view.findRow(block.descriptor, id)) orelse return null;
        const value = (try view.valueAt(block.descriptor, kind, row)) orelse return null;
        try self.rows.ensureUnusedCapacity(alloc, 1);
        const owned = if (block.takePlane(value)) |plane| taken: {
            block.deinit();
            self.active = null;
            break :taken plane;
        } else copied: {
            if (value.len > remaining -| block.residentBytes()) return error.ResourceBudgetExceeded;
            break :copied try alloc.dupe(u8, value);
        };
        self.rows.putAssumeCapacity(key, owned);
        self.selected_bytes += owned.len;
        return owned;
    }
};

fn metadataEndWidth(descriptor_value: Descriptor) usize {
    return switch (descriptor_value.metadata_end_encoding) {
        .u16 => @sizeOf(u16),
        .u32 => @sizeOf(u32),
    };
}

fn presenceBytes(count: usize) usize {
    return std.math.divCeil(usize, count, 8) catch unreachable;
}
fn setPresence(bitmap: []u8, row: usize) void {
    bitmap[row / 8] |= @as(u8, 1) << @intCast(row % 8);
}
fn hasPresence(bitmap: []const u8, row: usize) bool {
    return bitmap[row / 8] & (@as(u8, 1) << @intCast(row % 8)) != 0;
}
fn presenceRank(bitmap: []const u8, row: usize) usize {
    var total: usize = 0;
    const whole = row / 8;
    for (bitmap[0..whole]) |byte| total += @popCount(byte);
    if (row % 8 != 0) total += @popCount(bitmap[whole] & ((@as(u8, 1) << @intCast(row % 8)) - 1));
    return total;
}
fn countPresence(bitmap: []const u8, count: usize) usize {
    var total: usize = 0;
    for (bitmap) |byte| total += @popCount(byte);
    const unused = bitmap.len * 8 - count;
    if (unused != 0) total -= @popCount(bitmap[bitmap.len - 1] >> @intCast(8 - unused));
    return total;
}

fn isVerified(words: []@import("antfly_platform").atomic.Value(u64), block_index: usize) bool {
    const word = block_index / @bitSizeOf(u64);
    const mask = @as(u64, 1) << @intCast(block_index % @bitSizeOf(u64));
    return words[word].load(.acquire) & mask != 0;
}

fn markVerified(words: []@import("antfly_platform").atomic.Value(u64), block_index: usize) void {
    const word = block_index / @bitSizeOf(u64);
    const mask = @as(u64, 1) << @intCast(block_index % @bitSizeOf(u64));
    _ = words[word].fetchOr(mask, .release);
}

fn encodeDescriptor(value: Descriptor) [descriptor_size]u8 {
    var out: [descriptor_size]u8 = @splat(0);
    out[0] = @backingInt(value.encoding);
    out[1] = @backingInt(value.metadata_end_encoding);
    writeU32(&out, 4, @intCast(value.count));
    writeU64(&out, 8, value.first_id);
    writeU64(&out, 16, value.last_id);
    writeU64(&out, 24, @intCast(value.data_offset));
    writeU64(&out, 32, @intCast(value.data_len));
    writeU64(&out, 40, @intCast(value.index_offset));
    writeU32(&out, 48, @intCast(value.index_len));
    writeU32(&out, 52, value.data_checksum);
    writeU32(&out, 56, value.index_checksum);
    writeU32(&out, 60, @intCast(value.metadata_count));
    writeU32(&out, 64, value.metadata_data_checksum);
    return out;
}
fn decodeDescriptor(bytes: []const u8) !Descriptor {
    if (bytes.len != descriptor_size or readU16(bytes, 2) != 0) return error.CorruptedVectorDirectory;
    const encoding: IdEncoding = switch (bytes[0]) {
        @backingInt(IdEncoding.raw) => .raw,
        @backingInt(IdEncoding.restart_varint) => .restart_varint,
        else => return error.CorruptedVectorDirectory,
    };
    const metadata_end_encoding: MetadataEndEncoding = switch (bytes[1]) {
        @backingInt(MetadataEndEncoding.u16) => .u16,
        @backingInt(MetadataEndEncoding.u32) => .u32,
        else => return error.CorruptedVectorDirectory,
    };
    return .{
        .encoding = encoding,
        .metadata_end_encoding = metadata_end_encoding,
        .count = readU32(bytes, 4),
        .first_id = readU64(bytes, 8),
        .last_id = readU64(bytes, 16),
        .data_offset = std.math.cast(usize, readU64(bytes, 24)) orelse return error.CorruptedVectorDirectory,
        .data_len = std.math.cast(usize, readU64(bytes, 32)) orelse return error.CorruptedVectorDirectory,
        .index_offset = std.math.cast(usize, readU64(bytes, 40)) orelse return error.CorruptedVectorDirectory,
        .index_len = readU32(bytes, 48),
        .data_checksum = readU32(bytes, 52),
        .index_checksum = readU32(bytes, 56),
        .metadata_count = readU32(bytes, 60),
        .metadata_data_checksum = readU32(bytes, 64),
    };
}

fn varintLength(value: u64) usize {
    var remaining = value;
    var len: usize = 1;
    while (remaining >= 0x80) : (len += 1) remaining >>= 7;
    return len;
}
fn appendVarint(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u64) !void {
    var remaining = value;
    while (remaining >= 0x80) {
        try out.append(alloc, @as(u8, @truncate(remaining)) | 0x80);
        remaining >>= 7;
    }
    try out.append(alloc, @truncate(remaining));
}
fn readVarint(bytes: []const u8, cursor: *usize) !u64 {
    var value: u64 = 0;
    var shift: u6 = 0;
    var count: usize = 0;
    while (cursor.* < bytes.len and count < 10) : (count += 1) {
        const byte = bytes[cursor.*];
        cursor.* += 1;
        if (count == 9 and byte > 1) return error.CorruptedVectorDirectory;
        value |= @as(u64, byte & 0x7f) << shift;
        if (byte & 0x80 == 0) return value;
        shift += 7;
    }
    return error.CorruptedVectorDirectory;
}
fn appendU32(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u32) !void {
    var buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &buf, value, .big);
    try out.appendSlice(alloc, &buf);
}
fn appendU16(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u16) !void {
    var buf: [2]u8 = undefined;
    std.mem.writeInt(u16, &buf, value, .big);
    try out.appendSlice(alloc, &buf);
}
fn appendU64(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u64) !void {
    var buf: [8]u8 = undefined;
    std.mem.writeInt(u64, &buf, value, .big);
    try out.appendSlice(alloc, &buf);
}
fn writeU16(bytes: []u8, offset: usize, value: u16) void {
    std.mem.writeInt(u16, bytes[offset..][0..2], value, .big);
}
fn writeU32(bytes: []u8, offset: usize, value: u32) void {
    std.mem.writeInt(u32, bytes[offset..][0..4], value, .big);
}
fn writeU64(bytes: []u8, offset: usize, value: u64) void {
    std.mem.writeInt(u64, bytes[offset..][0..8], value, .big);
}
fn readU16(bytes: []const u8, offset: usize) u16 {
    return std.mem.readInt(u16, bytes[offset..][0..2], .big);
}
fn readU32(bytes: []const u8, offset: usize) u32 {
    return std.mem.readInt(u32, bytes[offset..][0..4], .big);
}
fn readU64(bytes: []const u8, offset: usize) u64 {
    return std.mem.readInt(u64, bytes[offset..][0..8], .big);
}

test "HBC vector directory round trips union row blocks" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc);
    defer writer.deinit();
    try writer.appendRow(7, "leaf-007", "doc:7");
    try writer.appendRow(42, "leaf-042", null);
    const bytes = try writer.build();
    defer alloc.free(bytes);
    var reader = try Reader.init(alloc, bytes);
    defer reader.deinit();
    try std.testing.expectEqualStrings("leaf-042", (try reader.get(.leaf, 42)).?);
    try std.testing.expectEqualStrings("doc:7", (try reader.get(.metadata, 7)).?);
    try std.testing.expectEqual(@as(?[]const u8, null), try reader.get(.metadata, 42));
    var it = reader.iterator();
    const first = (try it.next()).?;
    try std.testing.expectEqual(Kind.leaf, first.kind);
    try std.testing.expectEqual(@as(u64, 7), first.id);
    try std.testing.expectEqualStrings("leaf-007", first.value);
    try std.testing.expect((try it.next()) != null);
    try std.testing.expect((try it.next()) != null);
    try std.testing.expect((try it.next()) == null);
}

test "HBC vector directory streaming writer is byte-compatible" {
    const alloc = std.testing.allocator;
    const Sink = struct {
        alloc: Allocator,
        out: std.ArrayListUnmanaged(u8) = .empty,
        fn len(self: *const @This()) usize {
            return self.out.items.len;
        }
        fn appendSlice(self: *@This(), bytes: []const u8) !void {
            try self.out.appendSlice(self.alloc, bytes);
        }
    };
    var expected_writer = try Writer.init(alloc);
    defer expected_writer.deinit();
    try expected_writer.appendRow(7, "leaf-007", "doc:7");
    try expected_writer.appendRow(42, "leaf-042", null);
    const expected = try expected_writer.build();
    defer alloc.free(expected);
    var sink: Sink = .{ .alloc = alloc };
    defer sink.out.deinit(alloc);
    try sink.appendSlice("prefix");
    var streaming = try StreamingWriter.init(alloc, &sink);
    defer streaming.deinit();
    try streaming.appendRow(&sink, 7, "leaf-007", "doc:7");
    try streaming.appendRow(&sink, 42, "leaf-042", null);
    const finish = try streaming.finish(&sink);
    try std.testing.expectEqual(@as(usize, "prefix".len), finish.offset);
    try std.testing.expectEqual(expected.len, finish.len);
    try std.testing.expectEqual(@as(u64, 2), finish.entry_count);
    try std.testing.expectEqual(@as(u64, 2), finish.leaf_entry_count);
    try std.testing.expectEqual(@as(u64, 1), finish.metadata_entry_count);
    try std.testing.expectEqual(@as(usize, 1), finish.block_count);
    try std.testing.expectEqual(@as(u64, 21), finish.value_bytes);
    try std.testing.expect(finish.index_bytes < 32);
    try std.testing.expectEqual(@as(usize, descriptor_size), finish.root_bytes);
    try std.testing.expectEqualSlices(u8, expected, sink.out.items[finish.offset..][0..finish.len]);
    var reader = try Reader.init(alloc, sink.out.items[finish.offset..][0..finish.len]);
    defer reader.deinit();
    try std.testing.expect(try reader.contains(.leaf, 42));
    try std.testing.expect(!try reader.contains(.metadata, 42));
    try std.testing.expectEqualStrings("leaf-042", (try reader.get(.leaf, 42)).?);
}

test "HBC vector directory streaming writer batches physical appends by block" {
    const alloc = std.testing.allocator;
    const Sink = struct {
        alloc: Allocator,
        out: std.ArrayListUnmanaged(u8) = .empty,
        append_calls: usize = 0,
        fn len(self: *const @This()) usize {
            return self.out.items.len;
        }
        fn appendSlice(self: *@This(), bytes: []const u8) !void {
            self.append_calls += 1;
            try self.out.appendSlice(self.alloc, bytes);
        }
    };
    const count = block_entry_limit * 4;
    var sink: Sink = .{ .alloc = alloc };
    defer sink.out.deinit(alloc);
    var writer = try StreamingWriter.init(alloc, &sink);
    defer writer.deinit();
    try writer.reserveEntries(count * 2);
    var leaf: [8]u8 = undefined;
    for (0..count) |index| {
        std.mem.writeInt(u64, &leaf, @intCast(index + 1), .little);
        try writer.appendRow(&sink, @intCast(index * 3 + 1), &leaf, "doc");
    }
    const finish = try writer.finish(&sink);
    const expected_blocks: usize = 4;
    try std.testing.expectEqual(expected_blocks, finish.block_count);
    // Header + two writes per block (data/index) + root + footer. The count is
    // independent of entry cardinality within a block.
    try std.testing.expectEqual(@as(usize, 1 + expected_blocks * 2 + 1 + 1), sink.append_calls);
}

test "HBC vector directory validates blocks lazily" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc);
    defer writer.deinit();
    try writer.appendRow(7, "leaf-007", "doc:7");
    const bytes = try writer.build();
    defer alloc.free(bytes);
    var clean = try Reader.init(alloc, bytes);
    defer clean.deinit();
    const leaf = try clean.descriptor(0);
    bytes[leaf.data_offset] ^= 1;
    var reader = try Reader.init(alloc, bytes);
    defer reader.deinit();
    try std.testing.expectEqualStrings("doc:7", (try reader.get(.metadata, 7)).?);
    try std.testing.expectError(error.VectorDirectoryChecksumMismatch, reader.get(.leaf, 7));
}

test "HBC vector directory supports sparse IDs across block boundaries" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc);
    defer writer.deinit();
    var leaf: [8]u8 = undefined;
    for (0..block_entry_limit + 3) |index| {
        std.mem.writeInt(u64, &leaf, @intCast(index + 1000), .little);
        const id = @as(u64, @intCast(index)) * 1009 + 7;
        try writer.appendRow(id, &leaf, if (index == 0) "first" else null);
    }
    try writer.appendRow(999_999_937, null, "last");
    const bytes = try writer.build();
    defer alloc.free(bytes);
    var reader = try Reader.init(alloc, bytes);
    defer reader.deinit();
    try std.testing.expectEqual(@as(usize, block_entry_limit + 4), reader.entryCount());
    try std.testing.expectEqualStrings("first", (try reader.get(.metadata, 7)).?);
    try std.testing.expectEqualStrings("last", (try reader.get(.metadata, 999_999_937)).?);
    try std.testing.expect(try reader.contains(.leaf, @as(u64, block_entry_limit + 2) * 1009 + 7));
    try std.testing.expect(!try reader.contains(.leaf, 8));
}

test "HBC vector directory row-block overhead stays bounded" {
    const alloc = std.testing.allocator;
    const count = 4096;
    var writer = try Writer.init(alloc);
    defer writer.deinit();
    var leaf: [8]u8 = undefined;
    for (0..count) |index| {
        std.mem.writeInt(u64, &leaf, @intCast(index % 127 + 1), .little);
        try writer.appendRow(@intCast(index * 3 + 1), &leaf, "");
    }
    const bytes = try writer.build();
    defer alloc.free(bytes);

    // Empty metadata isolates structural overhead. V1 used 58 bytes of index
    // per logical vector before leaf values; V2 remains below 16 bytes total.
    try std.testing.expect(bytes.len < count * 16);
    var reader = try Reader.init(alloc, bytes);
    defer reader.deinit();
    try std.testing.expectEqual(@as(usize, count), reader.entryCount());
    try std.testing.expect(try reader.contains(.metadata, (count - 1) * 3 + 1));
    try std.testing.expectEqual(@as(usize, 0), (try reader.get(.metadata, (count - 1) * 3 + 1)).?.len);
}

test "HBC vector directory widens metadata ends only for oversized blocks" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc);
    defer writer.deinit();
    var leaf: [8]u8 = @splat(0);
    try writer.appendRow(1, &leaf, "small");
    const oversized = try alloc.alloc(u8, std.math.maxInt(u16) + 1);
    defer alloc.free(oversized);
    @memset(oversized, 0xa5);
    try writer.appendRow(2, &leaf, oversized);
    const bytes = try writer.build();
    defer alloc.free(bytes);

    var reader = try Reader.init(alloc, bytes);
    defer reader.deinit();
    try std.testing.expectEqual(MetadataEndEncoding.u16, (try reader.descriptor(0)).metadata_end_encoding);
    try std.testing.expectEqual(MetadataEndEncoding.u32, (try reader.descriptor(1)).metadata_end_encoding);
    try std.testing.expectEqualStrings("small", (try reader.get(.metadata, 1)).?);
    try std.testing.expectEqual(oversized.len, (try reader.get(.metadata, 2)).?.len);
}

test "HBC vector directory rejects wrapped root regions before slicing" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc);
    defer writer.deinit();
    try writer.appendRow(7, "leaf-007", null);
    const bytes = try writer.build();
    defer alloc.free(bytes);
    const footer = bytes[bytes.len - footer_size ..];
    writeU64(footer, 0, std.math.maxInt(u64) - 7);
    writeU64(footer, 8, 1);
    writeU32(footer, 32, Crc32.hash(footer[0..32]));
    try std.testing.expectError(error.CorruptedVectorDirectory, Reader.init(alloc, bytes));
}

test "HBC vector directory rejects unchecksummed bytes before root" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc);
    defer writer.deinit();
    try writer.appendRow(7, "leaf-007", null);
    try writer.appendRow(8, "leaf-008", null);
    const bytes = try writer.build();
    defer alloc.free(bytes);

    const footer = bytes[bytes.len - footer_size ..];
    const root_offset = std.math.cast(usize, readU64(footer, 0)) orelse unreachable;
    const root = bytes[root_offset .. bytes.len - footer_size];
    const old_index_len = readU32(root, 48);
    try std.testing.expect(old_index_len > 0);
    writeU32(root, 48, old_index_len - 1);
    writeU32(footer, 24, Crc32.hash(root));
    writeU32(footer, 32, Crc32.hash(footer[0..32]));

    try std.testing.expectError(error.CorruptedVectorDirectory, Reader.init(alloc, bytes));
}

test "HBC vector directory sorted batch preserves missing rows boundaries and checksums" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc);
    defer writer.deinit();
    for (1..700) |id| try writer.appendRow(id * 3, "leaf-001", if (id % 5 == 0) null else "document");
    const bytes = try writer.build();
    defer alloc.free(bytes);
    var reader = try Reader.init(alloc, bytes);
    defer reader.deinit();
    const ids = [_]u64{ 0, 3, 3, 4, 15, 765, 768, 771, 1536, 2097, 3000 };
    var results: [ids.len]?[]const u8 = undefined;
    inline for (.{ Kind.leaf, Kind.metadata }) |kind| {
        try reader.getManySorted(kind, &ids, &results);
        for (ids, results) |id, result| {
            const expected = try reader.get(kind, id);
            if (expected) |value| try std.testing.expectEqualStrings(value, result.?) else try std.testing.expect(result == null);
        }
    }
    try std.testing.expectError(error.InvalidArgument, reader.getManySorted(.metadata, &.{ 9, 3 }, results[0..2]));
    const descriptor = try reader.descriptor(0);
    bytes[descriptor.data_offset + reader.leafDataBytes(descriptor).len] ^= 1;
    var corrupt = try Reader.init(alloc, bytes);
    defer corrupt.deinit();
    try std.testing.expectError(error.VectorDirectoryChecksumMismatch, corrupt.getManySorted(.metadata, &.{3}, results[0..1]));
}

test "HBC vector directory ranged lookup transfers oversized singleton metadata within one query budget" {
    const posting = @import("posting_segment.zig");
    const a = std.testing.allocator;
    const value = try a.alloc(u8, 128 * 1024);
    defer a.free(value);
    @memset(value, 71);
    var native = try Writer.init(a);
    defer native.deinit();
    try native.appendRow(7, "leaf-007", value);
    try native.appendRow(13, "leaf-013", "tail");
    const contents = try native.build();
    defer a.free(contents);
    var outer = posting.Writer.init(a);
    defer outer.deinit();
    try outer.appendValueAt(0, .vector_directory, 1, contents);
    const file = try outer.build();
    defer a.free(file);
    var envelope = try posting.VerifiedReader.init(a, file);
    defer envelope.deinit();
    const extent = (try envelope.nestedValueRange(0, .vector_directory)).?;
    try std.testing.expectError(error.ProtectedPostingGenerationTooLarge, Reader.initRange(a, extent, 0));
    var reader = try Reader.initRange(a, extent, 4096);
    defer reader.deinit();
    var rows: QueryRows = .{};
    defer rows.deinit(a);
    try std.testing.expectError(error.ResourceBudgetExceeded, rows.get(a, reader, .metadata, 7, value.len));
    const one = (try rows.get(a, reader, .metadata, 7, value.len + 4096)).?;
    try std.testing.expectEqualSlices(u8, value, one);
    try std.testing.expect(rows.active == null);
    try std.testing.expect(rows.charge() < value.len + 4096);
    try std.testing.expectEqual(one.ptr, (try rows.get(a, reader, .metadata, 7, value.len + 4096)).?.ptr);
    const owned = (try reader.readOwned(a, .metadata, 7)).?;
    defer a.free(owned);
    try std.testing.expectEqualSlices(u8, value, owned);
    const desc = try reader.descriptor(0);
    file[extent.offset + desc.data_offset + 128] ^= 1;
    var other: QueryRows = .{};
    defer other.deinit(a);
    try std.testing.expectError(error.VectorDirectoryChecksumMismatch, other.get(a, reader, .metadata, 7, max_query_bytes));
    try std.testing.expectEqualStrings("leaf-007", (try other.get(a, reader, .leaf, 7, max_query_bytes)).?);
    try std.testing.expectEqualStrings("tail", (try other.get(a, reader, .metadata, 13, max_query_bytes)).?);
}

test "metadata read windows coalesce requested neighbors and retain independent checksums" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc);
    defer writer.deinit();
    const metadata: [64]u8 = @splat('a');
    for (1..1025) |id| try writer.appendRow(id, "leaf-001", &metadata);
    const bytes = try writer.build();
    defer alloc.free(bytes);
    var reader = try Reader.init(alloc, bytes);
    defer reader.deinit();
    const first = try reader.descriptor(0);
    const next = try reader.descriptor(1);
    const window = (try reader.metadataReadWindow(&.{ 1, 1, 257, 769 }, 0, first)).?;
    try std.testing.expectEqual(@as(usize, 3), window.ids);
    try std.testing.expectEqual(next.index_offset + next.index_len - first.data_offset, window.bytes.len);
    try std.testing.expect(try reader.metadataReadWindow(&.{ 1, 769 }, 0, first) == null);
    try std.testing.expect(try reader.metadataReadWindow(&.{ 1, 1 }, 0, first) == null);
    bytes[next.index_offset - 1] ^= 1;
    try std.testing.expectError(error.VectorDirectoryChecksumMismatch, reader.validateBlockWithAdvice(1, next, .metadata, true));
    try std.testing.expect(!isVerified(reader.verified_metadata_data, 1));
}

test "HBC vector directory authenticates the shared metadata and index page once" {
    const posting = @import("posting_segment.zig");
    const Fixture = struct {
        data: []u8,
        pages: usize = 0,
        const start = 20;
        const base = 37;
        fn read(ptr: *anyopaque, offset: usize, out: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (offset < base or out.len == 0) return error.UnexpectedRead;
            self.pages += (offset + out.len - 1 - start) / 4096 - (offset - start) / 4096 + 1;
            @memcpy(out, self.data[offset - base ..][0..out.len]);
        }
        fn noPayload(_: *anyopaque, _: usize, _: usize, _: usize) ![]const u8 {
            return error.UnexpectedPayloadRead;
        }
    };
    const a = std.testing.allocator;
    const metadata: [8200]u8 = @splat(73);
    // A tiny value, a partial last page, a split index, and an aligned index.
    for ([_]usize{ 18, 8000, 8158, 8159 }) |size| {
        var writer = try Writer.init(a);
        defer writer.deinit();
        try writer.appendRow(7, "leaf-007", metadata[0..size]);
        const bytes = try writer.build();
        defer a.free(bytes);
        var fixture: Fixture = .{ .data = bytes };
        var source: posting.Reader = .{ .data = &.{}, .index_offset = 0, .directory_offset = 0, .entry_count = 0, .index_crc = Crc32.init() };
        source.range = .{
            .context = &fixture,
            .length = Fixture.base + bytes.len,
            .read_into = Fixture.read,
            .borrow_value = Fixture.noPayload,
            .pages = .{ .start = Fixture.start, .size = 4096 },
        };
        var reader = try Reader.initRange(a, .{ .source = source, .offset = Fixture.base, .len = bytes.len }, 4096);
        defer reader.deinit();
        const d = try reader.descriptor(0);
        fixture.pages = 0;
        var block = try reader.readBlock(a, 0, .metadata, d.index_len + size);
        defer block.deinit();
        try std.testing.expectEqualSlices(u8, metadata[0..size], block.values);
        try std.testing.expectEqual(size + d.index_len, block.residentBytes());
        const end = Fixture.base + d.index_offset + d.index_len - Fixture.start;
        try std.testing.expectEqual((end + 4095) / 4096, fixture.pages);
        try std.testing.expectError(error.ResourceBudgetExceeded, reader.readBlock(a, 0, .metadata, d.index_len + size - 1));
        bytes[d.index_offset - 1] ^= 1;
        try std.testing.expectError(error.VectorDirectoryChecksumMismatch, reader.readBlock(a, 0, .metadata, max_query_bytes));
        const leaf = (try reader.readOwned(a, .leaf, 7)).?;
        defer a.free(leaf);
        try std.testing.expectEqualStrings("leaf-007", leaf);
    }
}

test "compact metadata windows cover requested suffixes without crossing sparse gaps" {
    const a = std.testing.allocator;
    var writer = try Writer.init(a);
    defer writer.deinit();
    const metadata: [14]u8 = @splat('m');
    for (1..769) |id| try writer.appendRow(id, "leaf-001", &metadata);
    const bytes = try writer.build();
    defer a.free(bytes);
    var reader = try Reader.init(a, bytes);
    defer reader.deinit();
    const first = try reader.descriptor(0);
    const next = try reader.descriptor(1);
    const ids = [_]u64{ 1, 256, 257, 258 };
    try std.testing.expect(try reader.metadataReadWindow(&ids, 0, first) == null);
    reader.compact_metadata_reads = true;
    const window = (try reader.metadataReadWindow(&ids, 0, first)).?;
    try std.testing.expectEqual(ids.len, window.ids);
    try std.testing.expectEqual(first.data_offset + 256 * 8, @intFromPtr(window.bytes.ptr) - @intFromPtr(bytes.ptr));
    try std.testing.expectEqual(next.index_offset + next.index_len, first.data_offset + 256 * 8 + window.bytes.len);
    try std.testing.expect(try reader.metadataReadWindow(&.{ 1, 513 }, 0, first) == null);
    try std.testing.expect(try reader.metadataReadWindow(&.{ 1, 256 }, 0, first) == null);
    // Advice cannot confer checksum coverage on the following block.
    bytes[next.index_offset - 1] ^= 1;
    try reader.validateBlockWithAdvice(0, first, .metadata, true);
    try std.testing.expectError(error.VectorDirectoryChecksumMismatch, reader.validateBlockWithAdvice(1, next, .metadata, true));
    try std.testing.expect(!isVerified(reader.verified_metadata_data, 1));
}
