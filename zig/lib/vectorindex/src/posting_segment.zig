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

//! Immutable posting-family segment container.
//!
//! This is the physical file-format foundation for a future
//! vector posting store. Payloads are deliberately opaque: packed posting
//! snapshots, quantized payload checkpoints, and mutation records can evolve
//! independently of this physical container. This module changes the physical
//! layout from one LSM key/value per record to one posting-local indexed
//! segment blob.

const std = @import("std");
const Crc32 = @import("antfly_hash").Crc32;
const Allocator = std.mem.Allocator;
const posting = @import("posting.zig");
const checked_region = @import("checked_region.zig");

pub const PostingId = posting.PostingId;

const magic: [4]u8 = "AFPS".*;
const version: u16 = 4;
const index_entry_size: usize = 8 + 1 + 8 + 8 + 8 + 4;
const footer_size: usize = 8 + 8 + 4 + 2 + 2 + 4 + 4;

pub const EntryKind = enum(u8) {
    base = 1,
    delta = 2,
    centroid_directory = 3,
    quantized_checkpoint = 4,
    tombstone = 5,
    posting_state = 6,
    node_range = 7,
    vector_leaf = 8,
    vector_metadata = 9,
    index_metadata = 10,
    vector_directory = 11,
    base_tombstone = 12,
    quantized_checkpoint_tombstone = 13,
    posting_state_tombstone = 14,
    node_range_tombstone = 15,
    vector_leaf_tombstone = 16,
    vector_metadata_tombstone = 17,
    index_metadata_tombstone = 18,
    /// Replacement patches use the posting-WAL AFPD codec and are relative to
    /// the same logical value in the preceding immutable segment generation.
    base_patch = 19,
    quantized_checkpoint_patch = 20,
    /// Complete mmap-friendly RaBitQ leaf directory. Per-posting WAL/delta
    /// records remain authoritative overlays above this immutable base.
    quantized_directory = 21,
    row_chunk = 22,
};

pub const DeltaValue = struct {
    sequence: u64,
    value: []const u8,
};

pub const SequencedValue = DeltaValue;

const PendingEntry = struct {
    posting_id: PostingId,
    kind: EntryKind,
    sequence: u64,
    value: []const u8,
    owned: bool,
};

const nested_container_alignment: usize = 64;

fn isNativeNestedContainer(kind: EntryKind) bool {
    return switch (kind) {
        .centroid_directory, .vector_directory, .quantized_directory, .row_chunk => true,
        else => false,
    };
}

const EntryKey = struct {
    posting_id: PostingId,
    kind: EntryKind,
    sequence: u64,
};

const IndexEntry = struct {
    posting_id: PostingId,
    kind: EntryKind,
    sequence: u64,
    offset: usize,
    len: usize,
    checksum: u32,

    fn value(self: IndexEntry, data: []const u8) ![]const u8 {
        const bytes = try self.rawValue(data);
        if (Crc32.hash(bytes) != self.checksum) return error.PostingSegmentChecksumMismatch;
        return bytes;
    }

    fn rawValue(self: IndexEntry, data: []const u8) ![]const u8 {
        const end = std.math.add(usize, self.offset, self.len) catch return error.CorruptedPostingSegment;
        if (end > data.len) return error.CorruptedPostingSegment;
        return data[self.offset..end];
    }
};

pub const Writer = struct {
    alloc: Allocator,
    entries: std.ArrayListUnmanaged(PendingEntry) = .empty,
    finished: bool = false,

    pub fn init(alloc: Allocator) Writer {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *Writer) void {
        for (self.entries.items) |entry| if (entry.owned) self.alloc.free(@constCast(entry.value));
        self.entries.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn appendBase(self: *Writer, posting_id: PostingId, value: []const u8) !void {
        try self.appendBaseAt(posting_id, 0, value);
    }

    pub fn appendBaseAt(self: *Writer, posting_id: PostingId, sequence: u64, value: []const u8) !void {
        try self.appendEntry(.{
            .posting_id = posting_id,
            .kind = .base,
            .sequence = sequence,
        }, value);
    }

    /// Transfers ownership of `value`, including on error.
    pub fn appendBaseOwned(self: *Writer, posting_id: PostingId, value: []u8) !void {
        try self.appendBaseOwnedAt(posting_id, 0, value);
    }

    /// Transfers ownership of `value`, including on error.
    pub fn appendBaseOwnedAt(self: *Writer, posting_id: PostingId, sequence: u64, value: []u8) !void {
        try self.appendEntryOwned(.{
            .posting_id = posting_id,
            .kind = .base,
            .sequence = sequence,
        }, value);
    }

    pub fn appendCentroidDirectory(self: *Writer, posting_id: PostingId, value: []const u8) !void {
        try self.appendCentroidDirectoryAt(posting_id, 0, value);
    }

    pub fn appendCentroidDirectoryAt(self: *Writer, posting_id: PostingId, sequence: u64, value: []const u8) !void {
        try self.appendEntry(.{
            .posting_id = posting_id,
            .kind = .centroid_directory,
            .sequence = sequence,
        }, value);
    }

    pub fn appendQuantizedCheckpoint(self: *Writer, posting_id: PostingId, value: []const u8) !void {
        try self.appendQuantizedCheckpointAt(posting_id, 0, value);
    }

    pub fn appendQuantizedCheckpointAt(self: *Writer, posting_id: PostingId, sequence: u64, value: []const u8) !void {
        try self.appendEntry(.{
            .posting_id = posting_id,
            .kind = .quantized_checkpoint,
            .sequence = sequence,
        }, value);
    }

    /// Transfers ownership of `value`, including on error.
    pub fn appendQuantizedCheckpointOwned(self: *Writer, posting_id: PostingId, value: []u8) !void {
        try self.appendQuantizedCheckpointOwnedAt(posting_id, 0, value);
    }

    /// Transfers ownership of `value`, including on error.
    pub fn appendQuantizedCheckpointOwnedAt(self: *Writer, posting_id: PostingId, sequence: u64, value: []u8) !void {
        try self.appendEntryOwned(.{
            .posting_id = posting_id,
            .kind = .quantized_checkpoint,
            .sequence = sequence,
        }, value);
    }

    pub fn appendPostingStateAt(self: *Writer, posting_id: PostingId, sequence: u64, value: []const u8) !void {
        try self.appendEntry(.{
            .posting_id = posting_id,
            .kind = .posting_state,
            .sequence = sequence,
        }, value);
    }

    /// Appends any current HBC-derived value. The physical container is keyed
    /// by a generic u64 identity even though the historical API calls it a
    /// posting id; vector ids and the singleton metadata id therefore share
    /// the same compact index without key encoding overhead.
    pub fn appendValueAt(self: *Writer, id: PostingId, kind: EntryKind, sequence: u64, value: []const u8) !void {
        try self.appendEntry(.{ .posting_id = id, .kind = kind, .sequence = sequence }, value);
    }

    /// Borrows an immutable value until `build` returns. Checkpoint builders
    /// retain the mmap/query generation that owns these bytes, so compaction
    /// can stream values into its output without first allocating one heap
    /// copy per entry.
    pub fn appendValueBorrowedAt(self: *Writer, id: PostingId, kind: EntryKind, sequence: u64, value: []const u8) !void {
        try self.appendEntryBorrowed(.{ .posting_id = id, .kind = kind, .sequence = sequence }, value);
    }

    /// Transfers ownership of `value`, including on error.
    pub fn appendValueOwnedAt(self: *Writer, id: PostingId, kind: EntryKind, sequence: u64, value: []u8) !void {
        try self.appendEntryOwned(.{ .posting_id = id, .kind = kind, .sequence = sequence }, value);
    }

    pub fn appendTombstone(self: *Writer, posting_id: PostingId, sequence: u64) !void {
        try self.appendEntry(.{
            .posting_id = posting_id,
            .kind = .tombstone,
            .sequence = sequence,
        }, &.{});
    }

    pub fn appendDelta(self: *Writer, posting_id: PostingId, sequence: u64, value: []const u8) !void {
        try self.appendEntry(.{
            .posting_id = posting_id,
            .kind = .delta,
            .sequence = sequence,
        }, value);
    }

    fn appendEntry(self: *Writer, key: EntryKey, value: []const u8) !void {
        const owned = try self.alloc.dupe(u8, value);
        try self.appendEntryOwned(key, owned);
    }

    fn appendEntryOwned(self: *Writer, key: EntryKey, owned: []u8) !void {
        errdefer self.alloc.free(owned);
        if (self.finished) return error.PostingSegmentWriterFinished;
        try self.entries.append(self.alloc, .{
            .posting_id = key.posting_id,
            .kind = key.kind,
            .sequence = key.sequence,
            .value = owned,
            .owned = true,
        });
    }

    fn appendEntryBorrowed(self: *Writer, key: EntryKey, value: []const u8) !void {
        if (self.finished) return error.PostingSegmentWriterFinished;
        try self.entries.append(self.alloc, .{
            .posting_id = key.posting_id,
            .kind = key.kind,
            .sequence = key.sequence,
            .value = value,
            .owned = false,
        });
    }

    pub fn build(self: *Writer) ![]u8 {
        if (self.finished) return error.PostingSegmentWriterFinished;
        std.mem.sort(PendingEntry, self.entries.items, {}, pendingEntryLessThan);
        try rejectDuplicateEntries(self.entries.items);

        var out = std.ArrayListUnmanaged(u8).empty;
        errdefer out.deinit(self.alloc);
        var index_entries = try std.ArrayListUnmanaged(IndexEntry).initCapacity(self.alloc, self.entries.items.len);
        defer index_entries.deinit(self.alloc);

        var payload_len: usize = 0;
        for (self.entries.items) |entry| {
            if (isNativeNestedContainer(entry.kind)) {
                payload_len = std.mem.alignForward(usize, payload_len, nested_container_alignment);
            }
            payload_len = std.math.add(usize, payload_len, entry.value.len) catch return error.PostingSegmentTooLarge;
        }
        var output_len = std.math.add(usize, payload_len, footer_size) catch return error.PostingSegmentTooLarge;
        output_len = std.math.add(usize, output_len, std.math.mul(usize, self.entries.items.len, index_entry_size) catch return error.PostingSegmentTooLarge) catch return error.PostingSegmentTooLarge;
        try out.ensureTotalCapacity(self.alloc, output_len);
        self.finished = true;

        // Consume each owned value after copying it into the final allocation.
        // With exact capacity reserved above, checkpoint construction retains
        // roughly one payload copy instead of holding complete input and output
        // payloads concurrently.
        for (self.entries.items) |*entry| {
            if (isNativeNestedContainer(entry.kind)) {
                const aligned = std.mem.alignForward(usize, out.items.len, nested_container_alignment);
                try out.appendNTimes(self.alloc, 0, aligned - out.items.len);
            }
            const offset = out.items.len;
            try out.appendSlice(self.alloc, entry.value);
            const value_len = entry.value.len;
            const checksum = Crc32.hash(entry.value);
            if (entry.owned) self.alloc.free(@constCast(entry.value));
            entry.value = &.{};
            entry.owned = false;
            index_entries.appendAssumeCapacity(.{
                .posting_id = entry.posting_id,
                .kind = entry.kind,
                .sequence = entry.sequence,
                .offset = offset,
                .len = value_len,
                .checksum = checksum,
            });
        }

        const index_offset = out.items.len;
        for (index_entries.items) |entry| try appendIndexEntry(self.alloc, &out, entry);
        const index_bytes = out.items[index_offset..];
        try appendU64(self.alloc, &out, @intCast(index_offset));
        try appendU64(self.alloc, &out, @intCast(index_entries.items.len));
        try appendU32(self.alloc, &out, Crc32.hash(index_bytes));
        try appendU16(self.alloc, &out, version);
        try appendU16(self.alloc, &out, 0);
        const footer_without_checksum = out.items[out.items.len - 24 ..];
        try appendU32(self.alloc, &out, Crc32.hash(footer_without_checksum));
        try out.appendSlice(self.alloc, &magic);
        std.debug.assert(out.items.len == output_len);
        return try out.toOwnedSlice(self.alloc);
    }
};

/// Writes an immutable segment directly to a durable atomic sink. Only the
/// fixed-size index remains in memory; payloads are checksummed and released
/// by the caller as soon as `appendValueAt` returns. The sink is intentionally
/// passed to each operation so this codec stays independent of the storage
/// implementation used by the server.
pub const StreamingWriter = struct {
    alloc: Allocator,
    entries: std.ArrayListUnmanaged(IndexEntry) = .empty,
    finished: bool = false,

    pub const Finish = struct {
        bytes: usize,
        admission_checksum: u32,
    };

    pub fn init(alloc: Allocator) StreamingWriter {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *StreamingWriter) void {
        self.entries.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn appendValueAt(
        self: *StreamingWriter,
        sink: anytype,
        id: PostingId,
        kind: EntryKind,
        sequence: u64,
        value: []const u8,
    ) !void {
        if (self.finished) return error.PostingSegmentWriterFinished;
        if (isNativeNestedContainer(kind)) try alignStreamingSink(sink, nested_container_alignment);
        const offset = sink.len();
        try sink.appendSlice(value);
        try self.entries.append(self.alloc, .{
            .posting_id = id,
            .kind = kind,
            .sequence = sequence,
            .offset = offset,
            .len = value.len,
            .checksum = Crc32.hash(value),
        });
    }

    pub fn alignForValue(self: *StreamingWriter, sink: anytype, kind: EntryKind) !void {
        if (self.finished) return error.PostingSegmentWriterFinished;
        if (isNativeNestedContainer(kind)) try alignStreamingSink(sink, nested_container_alignment);
    }

    /// Registers a nested container already written into this same sink.
    /// `checksum` binds the complete nested bytes just like a normal value;
    /// nested readers still validate their own index and per-entry checksums.
    pub fn appendWrittenValueAt(
        self: *StreamingWriter,
        sink: anytype,
        id: PostingId,
        kind: EntryKind,
        sequence: u64,
        offset: usize,
        len: usize,
        checksum: u32,
    ) !void {
        if (self.finished) return error.PostingSegmentWriterFinished;
        if (!isNativeNestedContainer(kind) or offset % nested_container_alignment != 0)
            return error.InvalidWrittenPostingSegmentValue;
        const end = std.math.add(usize, offset, len) catch return error.PostingSegmentTooLarge;
        if (end > sink.len()) return error.InvalidWrittenPostingSegmentValue;
        try self.entries.append(self.alloc, .{
            .posting_id = id,
            .kind = kind,
            .sequence = sequence,
            .offset = offset,
            .len = len,
            .checksum = checksum,
        });
    }

    const directory_batch_entries = 128;

    pub fn finish(self: *StreamingWriter, sink: anytype) !Finish {
        return self.finishChecked(sink, struct {
            pub fn check(_: @This()) error{}!void {}
        }{});
    }

    /// On failure the caller must abort the unpublished atomic sink. Check
    /// before sorting, between index writes and immediately before the caller
    /// may seal the file. No cancellation enters the durable publication step.
    pub fn finishChecked(self: *StreamingWriter, sink: anytype, control: anytype) !Finish {
        if (self.finished) return error.PostingSegmentWriterFinished;
        self.finished = true;
        try control.check();
        std.mem.sort(IndexEntry, self.entries.items, {}, indexEntryLessThan);
        try rejectDuplicateIndexEntries(self.entries.items);

        const index_offset = sink.len();
        var admission_crc = Crc32.init();
        // Native sinks can issue a positional write per append. Keep the
        // scratch size independent of the number of records in the WAL.
        var batch: [directory_batch_entries][index_entry_size]u8 = undefined;
        var remaining: []const IndexEntry = self.entries.items;
        while (remaining.len != 0) {
            try control.check();
            const count = @min(remaining.len, batch.len);
            for (batch[0..count], remaining[0..count]) |*encoded, entry|
                encoded.* = encodeIndexEntry(entry);
            const bytes = std.mem.sliceAsBytes(batch[0..count]);
            try sink.appendSlice(bytes);
            admission_crc.update(bytes);
            remaining = remaining[count..];
        }

        var footer: [footer_size]u8 = undefined;
        std.mem.writeInt(u64, footer[0..8], @intCast(index_offset), .big);
        std.mem.writeInt(u64, footer[8..16], @intCast(self.entries.items.len), .big);
        std.mem.writeInt(u32, footer[16..20], admission_crc.final(), .big);
        std.mem.writeInt(u16, footer[20..22], version, .big);
        std.mem.writeInt(u16, footer[22..24], 0, .big);
        std.mem.writeInt(u32, footer[24..28], Crc32.hash(footer[0..24]), .big);
        @memcpy(footer[28..32], &magic);
        try control.check();
        try sink.appendSlice(&footer);
        try control.check();

        // Admission fingerprints the authenticated index and footer. It is
        // deliberately independent of payload size, so restart can admit a
        // multi-gigabyte mmap without faulting every page.
        admission_crc.update(&footer);
        return .{ .bytes = sink.len(), .admission_checksum = admission_crc.final() };
    }
};

fn updateSegmentChecksum(crc: *Crc32, bytes: []const u8, mapped: bool) void {
    const advice = @import("mapped_checksum_read.zig");
    if (!mapped or bytes.len < std.heap.page_size_min or @import("builtin").os.tag != .linux) {
        crc.update(bytes);
        return;
    }
    var rest = bytes;
    while (rest.len != 0) {
        const count = @min(advice.max_advice_bytes, rest.len);
        var hint = advice.advise(rest[0..count]);
        crc.update(rest[0..count]);
        hint.release();
        rest = rest[count..];
    }
}

pub const Reader = struct {
    data: []const u8,
    index_offset: usize,
    directory_offset: usize,
    range: ?Range = null,
    index_crc: Crc32,
    entry_count: usize,
    mapped_checksums: bool = false,

    pub const Range = struct {
        context: *anyopaque,
        length: usize,
        read_into: *const fn (*anyopaque, usize, []u8) anyerror!void,
        max_index_bytes: usize = std.math.maxInt(usize),
        /// Logical boundaries of independently authenticated pages. Only
        /// sources that already read a full page for each probe supply this.
        pages: ?struct { start: usize, size: usize } = null,
        borrow_value: *const fn (*anyopaque, usize, usize, usize) anyerror![]const u8,
    };

    /// The compact buffer retains only the verified index and footer. Payload
    /// views keep their normal generation lifetime through the owning source.
    pub fn initRange(alloc: Allocator, range: Range) !Reader {
        if (range.length < footer_size) return error.CorruptedPostingSegment;
        var footer: [footer_size]u8 = undefined;
        try range.read_into(range.context, range.length - footer_size, &footer);
        if (readU32(footer[24..28]) != Crc32.hash(footer[0..24])) return error.PostingSegmentChecksumMismatch;
        const region = checked_region.exactTail(range.length, footer_size, 0, readU64(footer[0..8]), readU64(footer[8..16]), index_entry_size) catch return error.CorruptedPostingSegment;
        if (region.len + footer_size > range.max_index_bytes) return error.ProtectedPostingGenerationTooLarge;
        const data = try alloc.alloc(u8, region.len + footer_size);
        errdefer {
            std.crypto.secureZero(u8, data);
            alloc.free(data);
        }
        try range.read_into(range.context, region.offset, data[0..region.len]);
        @memcpy(data[region.len..], &footer);
        return initParts(data, range, false);
    }

    pub fn init(data: []const u8) !Reader {
        return initWithMappedChecksums(data, false);
    }

    /// Set mapped only for pinned, immutable file-backed bytes.
    pub fn initWithMappedChecksums(data: []const u8, mapped: bool) !Reader {
        return initParts(data, null, mapped);
    }

    fn initParts(data: []const u8, range: ?Range, mapped: bool) !Reader {
        if (data.len < footer_size) return error.CorruptedPostingSegment;
        const footer = data[data.len - footer_size ..];
        if (!std.mem.eql(u8, footer[footer_size - magic.len ..], &magic)) return error.BadPostingSegmentMagic;
        const segment_version = readU16(footer[20..22]);
        if (segment_version != version) return error.UnsupportedPostingSegmentVersion;
        if (readU16(footer[22..24]) != 0) return error.UnsupportedPostingSegmentFlags;
        if (readU32(footer[24..28]) != Crc32.hash(footer[0..24])) return error.PostingSegmentChecksumMismatch;
        const entry_count_u64 = readU64(footer[8..16]);
        const entry_count = std.math.cast(usize, entry_count_u64) orelse return error.CorruptedPostingSegment;
        const index_region = checked_region.exactTail(
            if (range) |source| source.length else data.len,
            footer_size,
            0,
            readU64(footer[0..8]),
            entry_count_u64,
            index_entry_size,
        ) catch return error.CorruptedPostingSegment;
        var index_crc = Crc32.init();
        const directory_offset = data.len - footer_size - index_region.len;
        updateSegmentChecksum(&index_crc, data[directory_offset..][0..index_region.len], mapped);
        if (readU32(footer[16..20]) != index_crc.final()) return error.PostingSegmentChecksumMismatch;
        const reader: Reader = .{
            .data = data,
            .index_offset = index_region.offset,
            .directory_offset = directory_offset,
            .range = range,
            .index_crc = index_crc,
            .mapped_checksums = mapped,
            .entry_count = entry_count,
        };
        try reader.validateIndex();
        return reader;
    }

    fn rawValue(self: Reader, index: usize, entry: IndexEntry) ![]const u8 {
        if (self.range) |source| return source.borrow_value(source.context, index, entry.offset, entry.len);
        return entry.rawValue(self.data);
    }

    fn value(self: Reader, index: usize, entry: IndexEntry) ![]const u8 {
        const bytes = try self.rawValue(index, entry);
        if (Crc32.hash(bytes) != entry.checksum) return error.PostingSegmentChecksumMismatch;
        return bytes;
    }

    pub fn getBase(self: Reader, posting_id: PostingId) !?[]const u8 {
        const result = try self.getLatest(posting_id, .base);
        return if (result) |found| found.value else null;
    }

    pub fn getBaseValue(self: Reader, posting_id: PostingId) !?SequencedValue {
        return try self.getLatest(posting_id, .base);
    }

    pub fn getCentroidDirectory(self: Reader, posting_id: PostingId) !?[]const u8 {
        const result = try self.getLatest(posting_id, .centroid_directory);
        return if (result) |found| found.value else null;
    }

    pub fn getCentroidDirectoryValue(self: Reader, posting_id: PostingId) !?SequencedValue {
        return try self.getLatest(posting_id, .centroid_directory);
    }

    pub fn getQuantizedCheckpoint(self: Reader, posting_id: PostingId) !?[]const u8 {
        const result = try self.getLatest(posting_id, .quantized_checkpoint);
        return if (result) |found| found.value else null;
    }

    pub fn getQuantizedCheckpointValue(self: Reader, posting_id: PostingId) !?SequencedValue {
        return try self.getLatest(posting_id, .quantized_checkpoint);
    }

    pub fn getPostingState(self: Reader, posting_id: PostingId) !?[]const u8 {
        const result = try self.getLatest(posting_id, .posting_state);
        return if (result) |found| found.value else null;
    }

    pub fn getValue(self: Reader, id: PostingId, kind: EntryKind) !?[]const u8 {
        const result = try self.getLatest(id, kind);
        return if (result) |found| found.value else null;
    }

    /// Fingerprints the eagerly validated index and footer without touching
    /// opaque payload pages. `init` has already checked their shape and the
    /// index carries a checksum for every payload value.
    pub fn admissionChecksum(self: Reader) u32 {
        var crc = self.index_crc;
        crc.update(self.data[self.data.len - footer_size ..]);
        return crc.final();
    }

    /// The admission checksum covers the contiguous index and footer. Locate
    /// that range before a bounded pass over authenticated plaintext pages.
    pub fn readAdmissionOffset(source: anytype) !usize {
        const length = std.math.cast(usize, source.length) orelse return error.CorruptedPostingSegment;
        if (length < footer_size) return error.CorruptedPostingSegment;
        var footer: [footer_size]u8 = undefined;
        try source.readInto(length - footer_size, &footer);
        if (!std.mem.eql(u8, footer[footer_size - magic.len ..], &magic)) return error.BadPostingSegmentMagic;
        if (readU16(footer[20..22]) != version) return error.UnsupportedPostingSegmentVersion;
        if (readU16(footer[22..24]) != 0) return error.UnsupportedPostingSegmentFlags;
        if (readU32(footer[24..28]) != Crc32.hash(footer[0..24])) return error.PostingSegmentChecksumMismatch;
        const region = checked_region.exactTail(length, footer_size, 0, readU64(footer[0..8]), readU64(footer[8..16]), index_entry_size) catch return error.CorruptedPostingSegment;
        return region.offset;
    }

    pub fn deltas(self: Reader, posting_id: PostingId) DeltaIterator {
        return .{
            .reader = self,
            .posting_id = posting_id,
            .index = self.keyBound(posting_id, .delta, .first),
        };
    }

    fn getLatest(self: Reader, posting_id: PostingId, kind: EntryKind) !?SequencedValue {
        const index = (try self.latestIndex(posting_id, kind)) orelse return null;
        const found = try self.indexEntry(index);
        return .{ .sequence = found.sequence, .value = try self.value(index, found) };
    }

    fn latestIndex(self: Reader, posting_id: PostingId, kind: EntryKind) !?usize {
        const end = self.keyBound(posting_id, kind, .past);
        if (end == 0) return null;
        const key = self.keyPrefix(end - 1);
        if (readU64(key[0..8]) != posting_id or key[8] != @backingInt(kind)) return null;
        return end - 1;
    }

    // Keys are ordered by (id, kind, sequence). Most IDs in a rerank
    // batch miss a given overlay. A single seek past the leaf binding can
    // rule out both a value and its tombstone, even for gapped vector IDs.
    fn latestMetadataIndex(self: Reader, id: PostingId) !?usize {
        // init validated the entire sorted directory. Read only the
        // fixed-width key prefix on the search path, never payload offsets.
        var i = self.keyBound(id, .vector_metadata, .first);
        if (i == self.entry_count) return null;
        const first = try self.indexEntry(i);
        if (first.posting_id != id) return null;
        // Other record families can share this numeric ID. Retain the
        // bounded seek in that case rather than walking unrelated history.
        if (first.kind != .vector_metadata and first.kind != .vector_metadata_tombstone) {
            if (@backingInt(first.kind) > @backingInt(EntryKind.vector_metadata_tombstone)) return null;
            return self.latestIndex(id, .vector_metadata_tombstone);
        }
        // Same precedence as the point API: newest value if present,
        // otherwise newest tombstone. Verify only the selected payload.
        while (i + 1 < self.entry_count) {
            const next = try self.indexEntry(i + 1);
            if (next.posting_id != id or next.kind != first.kind) break;
            i += 1;
        }
        return i;
    }

    // Reader.init authenticates the entire index and checks key order.
    // Locate a family without decoding sequence, offset, length or CRC at
    // every binary-search step. The selected record still goes through
    // indexEntry and payload verification before its contents are returned.
    fn keyPrefix(self: Reader, index: usize) *const [9]u8 {
        // Range-backed readers retain only the directory and footer. The
        // segment offset is valid for payload bounds, not for this buffer.
        return self.data[self.directory_offset + index * index_entry_size ..][0..9];
    }

    fn keyBound(self: Reader, id: PostingId, kind: EntryKind, comptime bound: enum { first, past }) usize {
        var lo: usize = 0;
        var hi = self.entry_count;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            const key = self.keyPrefix(mid);
            const candidate = readU64(key[0..8]);
            const advance = if (bound == .first) key[8] < @backingInt(kind) else key[8] <= @backingInt(kind);
            if (candidate < id or (candidate == id and advance)) lo = mid + 1 else hi = mid;
        }
        return lo;
    }

    fn indexEntry(self: Reader, index: usize) !IndexEntry {
        if (index >= self.entry_count) return error.CorruptedPostingSegment;
        const pos = self.directory_offset + index * index_entry_size;
        const raw = self.data[pos .. pos + index_entry_size];
        const kind: EntryKind = switch (raw[8]) {
            @backingInt(EntryKind.base) => .base,
            @backingInt(EntryKind.delta) => .delta,
            @backingInt(EntryKind.centroid_directory) => .centroid_directory,
            @backingInt(EntryKind.quantized_checkpoint) => .quantized_checkpoint,
            @backingInt(EntryKind.tombstone) => .tombstone,
            @backingInt(EntryKind.posting_state) => .posting_state,
            @backingInt(EntryKind.node_range) => .node_range,
            @backingInt(EntryKind.vector_leaf) => .vector_leaf,
            @backingInt(EntryKind.vector_metadata) => .vector_metadata,
            @backingInt(EntryKind.index_metadata) => .index_metadata,
            @backingInt(EntryKind.vector_directory) => .vector_directory,
            @backingInt(EntryKind.base_tombstone) => .base_tombstone,
            @backingInt(EntryKind.quantized_checkpoint_tombstone) => .quantized_checkpoint_tombstone,
            @backingInt(EntryKind.posting_state_tombstone) => .posting_state_tombstone,
            @backingInt(EntryKind.node_range_tombstone) => .node_range_tombstone,
            @backingInt(EntryKind.vector_leaf_tombstone) => .vector_leaf_tombstone,
            @backingInt(EntryKind.vector_metadata_tombstone) => .vector_metadata_tombstone,
            @backingInt(EntryKind.index_metadata_tombstone) => .index_metadata_tombstone,
            @backingInt(EntryKind.base_patch) => .base_patch,
            @backingInt(EntryKind.quantized_checkpoint_patch) => .quantized_checkpoint_patch,
            @backingInt(EntryKind.quantized_directory) => .quantized_directory,
            @backingInt(EntryKind.row_chunk) => .row_chunk,
            else => return error.CorruptedPostingSegment,
        };
        const offset = std.math.cast(usize, readU64(raw[17..25])) orelse return error.CorruptedPostingSegment;
        const len = std.math.cast(usize, readU64(raw[25..33])) orelse return error.CorruptedPostingSegment;
        return .{
            .posting_id = readU64(raw[0..8]),
            .kind = kind,
            .sequence = readU64(raw[9..17]),
            .offset = offset,
            .len = len,
            .checksum = readU32(raw[33..37]),
        };
    }

    fn validateIndex(self: Reader) !void {
        var previous: ?IndexEntry = null;
        var referenced: usize = 0;
        var index: usize = 0;
        while (index < self.entry_count) : (index += 1) {
            const entry = try self.indexEntry(index);
            const end = std.math.add(usize, entry.offset, entry.len) catch return error.CorruptedPostingSegment;
            if (end > self.index_offset) return error.CorruptedPostingSegment;
            if (self.range != null) {
                // Cap generation-lifetime borrowed payload allocations at the
                // physical logical payload size even for malformed aliasing.
                if (entry.len > self.index_offset - referenced) return error.CorruptedPostingSegment;
                referenced += entry.len;
            }
            if (previous) |prev| {
                if (compareEntryKey(prev.posting_id, prev.kind, prev.sequence, entry.posting_id, entry.kind, entry.sequence) != .lt) {
                    return error.CorruptedPostingSegment;
                }
            }
            previous = entry;
        }
    }
};

/// Checksums the eagerly validated footer and index, excluding opaque payload
/// bytes that already carry lazy per-entry checksums. A durable publication
/// pointer can use this fingerprint to admit an mmap without faulting every
/// payload page at startup.
pub fn admissionChecksum(data: []const u8) !u32 {
    const reader = try Reader.init(data);
    return reader.admissionChecksum();
}

/// Resolve immutable metadata newest first. Already resolved positions belong
/// to a newer generation. A deletion resolves its position to null.
pub fn resolveMetadataDeltas(deltas: []VerifiedReader, ids: []const u64, values: []?[]const u8, resolved: []bool) !void {
    return resolveMetadataDeltasFiltered(deltas, ids, values, resolved, &.{}, null);
}

pub fn resolveMetadataDeltasFiltered(deltas: []VerifiedReader, ids: []const u64, values: []?[]const u8, resolved: []bool, hashes: []const u64, filter: anytype) !void {
    if (@TypeOf(filter) != @TypeOf(null)) std.debug.assert(ids.len == hashes.len);
    std.debug.assert(ids.len == values.len and ids.len == resolved.len);
    var remaining = deltas.len;
    while (remaining > 0) {
        remaining -= 1;
        for (ids, 0..) |id, i| {
            if (resolved[i]) continue;
            if (@TypeOf(filter) != @TypeOf(null) and !filter.mayContain(remaining, hashes[i])) continue;
            // Keep ordinary probes as the control until the optional
            // generation filters have passed the full lifecycle gate.
            if (@TypeOf(filter) == @TypeOf(null)) {
                if (try deltas[remaining].getValue(id, .vector_metadata)) |value| {
                    values[i] = value;
                } else if (try deltas[remaining].getValue(id, .vector_metadata_tombstone)) |_| {
                    values[i] = null;
                } else continue;
                resolved[i] = true;
                continue;
            }
            resolved[i] = try deltas[remaining].resolveMetadata(id, &values[i]);
        }
    }
}

pub const VerifiedReader = struct {
    const Verification = std.atomic.Value(u8);
    const unknown: u8 = 0;
    const valid: u8 = 1;
    const corrupt: u8 = 2;

    alloc: Allocator,
    reader: Reader,
    verification: []Verification,
    owns_verification: bool = true,

    pub fn init(alloc: Allocator, data: []const u8) !VerifiedReader {
        return initFromReader(alloc, try Reader.init(data));
    }

    /// The caller retains the immutable bytes backing the validated reader.
    pub fn initFromReader(alloc: Allocator, reader: Reader) !VerifiedReader {
        const verification = try alloc.alloc(Verification, reader.entry_count);
        for (verification) |*state| state.* = Verification.init(unknown);
        return .{ .alloc = alloc, .reader = reader, .verification = verification };
    }

    /// The owner must outlive every borrowed reader.
    pub fn borrow(self: VerifiedReader) VerifiedReader {
        var borrowed = self;
        borrowed.owns_verification = false;
        return borrowed;
    }

    pub fn deinit(self: *VerifiedReader) void {
        if (self.owns_verification) self.alloc.free(self.verification);
        self.* = undefined;
    }

    pub fn getBase(self: *VerifiedReader, posting_id: PostingId) !?[]const u8 {
        const result = try self.getLatest(posting_id, .base);
        return if (result) |found| found.value else null;
    }

    pub fn getQuantizedCheckpoint(self: *VerifiedReader, posting_id: PostingId) !?[]const u8 {
        const result = try self.getLatest(posting_id, .quantized_checkpoint);
        return if (result) |found| found.value else null;
    }

    pub fn getPostingState(self: *VerifiedReader, posting_id: PostingId) !?[]const u8 {
        const result = try self.getLatest(posting_id, .posting_state);
        return if (result) |found| found.value else null;
    }

    /// A miss leaves the slot untouched so the caller can consult an older
    /// generation. A verified tombstone resolves to null and stops the walk.
    pub fn resolveMetadata(self: *VerifiedReader, id: PostingId, slot: *?[]const u8) !bool {
        const index = (try self.reader.latestMetadataIndex(id)) orelse return false;
        const entry = try self.reader.indexEntry(index);
        const value = try self.verifiedValue(index, entry);
        slot.* = if (entry.kind == .vector_metadata) value else null;
        return true;
    }

    /// Index-only planning hint. Reading a payload still requires getValue.
    pub fn containsEntry(self: *const VerifiedReader, id: PostingId, kind: EntryKind) !bool {
        return try self.reader.latestIndex(id, kind) != null;
    }

    pub fn getValue(self: *VerifiedReader, id: PostingId, kind: EntryKind) !?[]const u8 {
        const result = try self.getLatest(id, kind);
        return if (result) |found| found.value else null;
    }

    /// Offset planning on the authenticated directory only. Callers must
    /// still verify the value through the normal reader before using it.
    pub fn latestPayloadExtent(self: *const VerifiedReader, id: PostingId, kind: EntryKind) !?struct { offset: usize, len: usize } {
        const index = (try self.reader.latestIndex(id, kind)) orelse return null;
        const entry = try self.reader.indexEntry(index);
        return .{ .offset = entry.offset, .len = entry.len };
    }

    /// An iterator already chose the winning entry. Look up its length
    /// without touching the payload or growing the compactor's sort keys.
    pub fn payloadLengthAt(self: *const VerifiedReader, index: usize) !usize {
        return (try self.reader.indexEntry(index)).len;
    }

    /// Prime the pages of the selected version before checksum or patch
    /// processing. The hint cannot supply replacement bytes or bypass normal
    /// validation. The returned slice always belongs to this segment.
    pub fn getValueWithReadHint(self: *VerifiedReader, id: PostingId, kind: EntryKind, hint: anytype) !?[]const u8 {
        const index = (try self.reader.latestIndex(id, kind)) orelse return null;
        const entry = try self.reader.indexEntry(index);
        const bytes = try entry.rawValue(self.reader.data);
        try hint.prime(bytes);
        return try self.verifiedValue(index, entry);
    }

    pub fn entries(self: *VerifiedReader) VerifiedEntryIterator {
        return .{ .reader = self };
    }

    /// Iterates the eagerly authenticated fixed-size index without touching
    /// payload pages. Restart-time planners use this to find only the small set
    /// of posting bodies shadowed by immutable deltas.
    pub fn keys(self: *VerifiedReader) EntryKeyIterator {
        return .{ .reader = self };
    }

    /// Descending (posting ID, kind, sequence), newest version of each key first.
    pub fn reverseKeys(self: *VerifiedReader) EntryKeyIterator {
        return .{ .reader = self, .index = self.reader.entry_count, .order = .reverse };
    }

    /// One entry per (posting ID, kind), in forward key order with the
    /// same version as a point lookup.
    pub fn latestKeys(self: *VerifiedReader) EntryKeyIterator {
        return .{ .reader = self, .order = .latest };
    }

    /// Complete opaque payload region, excluding the hot authenticated index
    /// and footer. Generation owners may use this range to release clean mmap
    /// residency after a one-pass compaction scan without making subsequent
    /// point lookups refault the binary-search index.
    pub fn payloadBytes(self: *const VerifiedReader) []const u8 {
        return self.reader.data[0..self.reader.directory_offset];
    }

    pub const ValueRange = struct {
        source: Reader,
        offset: usize,
        len: usize,

        /// The outer index has already authenticated this value's extent. A
        /// nested reader can never address bytes from the next posting.
        pub fn readInto(self: ValueRange, relative: usize, out: []u8) !void {
            if (relative > self.len or out.len > self.len - relative) return error.CorruptedPostingSegment;
            const start = try std.math.add(usize, self.offset, relative);
            if (self.source.range) |range| return range.read_into(range.context, start, out);
            @memcpy(out, self.source.data[start..][0..out.len]);
        }

        /// Keep the bytes immediately preceding a read when they share its
        /// first page. Never cross the nested value boundary. The caller owns
        /// and erases the returned slice of scratch.
        pub fn readWithPrefix(self: ValueRange, relative: usize, out: []u8, scratch: []u8) ![]u8 {
            if (relative > self.len or out.len > self.len - relative) return error.CorruptedPostingSegment;
            if (self.source.range) |range| if (range.pages) |pages| {
                const absolute = try std.math.add(usize, self.offset, relative);
                if (out.len != 0 and pages.size != 0 and pages.size <= scratch.len and absolute > pages.start) {
                    const within = (absolute - pages.start) % pages.size;
                    const prefix = @min(relative, within);
                    if (prefix != 0) {
                        const first = @min(out.len, pages.size - within);
                        const page = scratch[0 .. prefix + first];
                        errdefer std.crypto.secureZero(u8, page);
                        try self.readInto(relative - prefix, page);
                        @memcpy(out[0..first], page[prefix..]);
                        std.crypto.secureZero(u8, page[prefix..]);
                        if (first < out.len) try self.readInto(relative + first, out[first..]);
                        return page[0..prefix];
                    }
                }
            };
            try self.readInto(relative, out);
            return scratch[0..0];
        }
    };

    pub fn nestedValueRange(self: *const VerifiedReader, id: PostingId, kind: EntryKind) !?ValueRange {
        if (kind != .quantized_directory and kind != .vector_directory) return error.NotNestedPostingContainer;
        const index = (try self.reader.latestIndex(id, kind)) orelse return null;
        return try self.valueRangeAt(index);
    }

    fn valueRangeAt(self: *const VerifiedReader, index: usize) !ValueRange {
        const entry = try self.reader.indexEntry(index);
        return .{ .source = self.reader, .offset = entry.offset, .len = entry.len };
    }

    /// Returns a nested container without checksumming its complete payload.
    /// The posting segment index still authenticates the container bounds;
    /// the nested format must validate its own header/index and lazily verify
    /// each value. Restrict this API so ordinary posting values cannot bypass
    /// their payload checksum by accident.
    pub fn getNestedContainer(self: *VerifiedReader, id: PostingId, kind: EntryKind) !?[]const u8 {
        if (kind != .vector_directory and kind != .quantized_directory) return error.NotNestedPostingContainer;
        const index = (try self.reader.latestIndex(id, kind)) orelse return null;
        return try self.nestedContainerAt(index);
    }

    pub fn nestedContainerAt(self: *VerifiedReader, index: usize) ![]const u8 {
        const entry = try self.reader.indexEntry(index);
        if (entry.kind != .vector_directory and entry.kind != .quantized_directory) return error.NotNestedPostingContainer;
        return self.reader.rawValue(index, entry);
    }

    pub fn valueAt(self: *VerifiedReader, index: usize) ![]const u8 {
        return self.verifiedValue(index, try self.reader.indexEntry(index));
    }

    fn getLatest(self: *VerifiedReader, posting_id: PostingId, kind: EntryKind) !?SequencedValue {
        const index = (try self.reader.latestIndex(posting_id, kind)) orelse return null;
        const entry = try self.reader.indexEntry(index);
        return .{ .sequence = entry.sequence, .value = try self.verifiedValue(index, entry) };
    }

    fn verifiedValue(self: *VerifiedReader, index: usize, entry: IndexEntry) ![]const u8 {
        const bytes = try self.reader.rawValue(index, entry);
        switch (self.verification[index].load(.acquire)) {
            valid => return bytes,
            corrupt => return error.PostingSegmentChecksumMismatch,
            else => {},
        }
        var crc = Crc32.init();
        updateSegmentChecksum(&crc, bytes, self.reader.mapped_checksums);
        if (crc.final() != entry.checksum) {
            self.verification[index].store(corrupt, .release);
            return error.PostingSegmentChecksumMismatch;
        }
        self.verification[index].store(valid, .release);
        return bytes;
    }
};

pub const VerifiedEntry = struct {
    id: PostingId,
    kind: EntryKind,
    sequence: u64,
    value: []const u8,
};

pub const VerifiedEntryIterator = struct {
    reader: *VerifiedReader,
    index: usize = 0,

    pub fn next(self: *VerifiedEntryIterator) !?VerifiedEntry {
        if (self.index >= self.reader.reader.entry_count) return null;
        const index = self.index;
        self.index += 1;
        const entry = try self.reader.reader.indexEntry(index);
        return .{
            .id = entry.posting_id,
            .kind = entry.kind,
            .sequence = entry.sequence,
            .value = try self.reader.verifiedValue(index, entry),
        };
    }
};

pub const EntryKeyView = struct {
    payload_offset: usize,
    index: usize,
    id: PostingId,
    kind: EntryKind,
    sequence: u64,
    payload_len: usize,
};

pub const EntryKeyIterator = struct {
    reader: *VerifiedReader,
    index: usize = 0,
    order: enum { forward, reverse, latest } = .forward,

    pub fn next(self: *EntryKeyIterator) !?EntryKeyView {
        const reader = self.reader.reader;
        if (self.order == .reverse) {
            if (self.index == 0) return null;
            self.index -= 1;
        } else {
            if (self.index >= reader.entry_count) return null;
            if (self.order == .latest) {
                // Adjacent versions share the encoded posting ID and kind.
                const prefix_len = @sizeOf(PostingId) + 1;
                var pos = reader.directory_offset + self.index * index_entry_size;
                while (self.index + 1 < reader.entry_count) {
                    const next_pos = pos + index_entry_size;
                    if (!std.mem.eql(u8, reader.data[pos..][0..prefix_len], reader.data[next_pos..][0..prefix_len])) break;
                    self.index += 1;
                    pos = next_pos;
                }
            }
        }
        const index = self.index;
        const entry = try reader.indexEntry(index);
        if (self.order != .reverse) self.index += 1;
        return .{ .index = index, .payload_offset = entry.offset, .id = entry.posting_id, .kind = entry.kind, .sequence = entry.sequence, .payload_len = entry.len };
    }
};

pub const DeltaIterator = struct {
    reader: Reader,
    posting_id: PostingId,
    index: usize,

    pub fn next(self: *DeltaIterator) !?DeltaValue {
        if (self.index >= self.reader.entry_count) return null;
        const entry = try self.reader.indexEntry(self.index);
        if (entry.posting_id != self.posting_id or entry.kind != .delta) return null;
        self.index += 1;
        return .{
            .sequence = entry.sequence,
            .value = try self.reader.value(self.index - 1, entry),
        };
    }
};

fn appendIndexEntry(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), entry: IndexEntry) !void {
    try appendU64(alloc, out, entry.posting_id);
    try out.append(alloc, @backingInt(entry.kind));
    try appendU64(alloc, out, entry.sequence);
    try appendU64(alloc, out, @intCast(entry.offset));
    try appendU64(alloc, out, @intCast(entry.len));
    try appendU32(alloc, out, entry.checksum);
}

fn encodeIndexEntry(entry: IndexEntry) [index_entry_size]u8 {
    var out: [index_entry_size]u8 = undefined;
    std.mem.writeInt(u64, out[0..8], entry.posting_id, .big);
    out[8] = @backingInt(entry.kind);
    std.mem.writeInt(u64, out[9..17], entry.sequence, .big);
    std.mem.writeInt(u64, out[17..25], @intCast(entry.offset), .big);
    std.mem.writeInt(u64, out[25..33], @intCast(entry.len), .big);
    std.mem.writeInt(u32, out[33..37], entry.checksum, .big);
    return out;
}

fn alignStreamingSink(sink: anytype, alignment: usize) !void {
    const aligned = std.mem.alignForward(usize, sink.len(), alignment);
    var zeros: [nested_container_alignment]u8 = @splat(0);
    try sink.appendSlice(zeros[0 .. aligned - sink.len()]);
}

fn rejectDuplicateIndexEntries(entries: []const IndexEntry) !void {
    if (entries.len < 2) return;
    for (entries[1..], entries[0 .. entries.len - 1]) |cur, prev| {
        if (prev.posting_id == cur.posting_id and prev.kind == cur.kind and prev.sequence == cur.sequence)
            return error.DuplicatePostingSegmentEntry;
    }
}

fn indexEntryLessThan(_: void, lhs: IndexEntry, rhs: IndexEntry) bool {
    return compareEntryKey(lhs.posting_id, lhs.kind, lhs.sequence, rhs.posting_id, rhs.kind, rhs.sequence) == .lt;
}

fn rejectDuplicateEntries(entries: []const PendingEntry) !void {
    if (entries.len < 2) return;
    var i: usize = 1;
    while (i < entries.len) : (i += 1) {
        const prev = entries[i - 1];
        const cur = entries[i];
        if (prev.posting_id == cur.posting_id and prev.kind == cur.kind and prev.sequence == cur.sequence) {
            return error.DuplicatePostingSegmentEntry;
        }
    }
}

fn pendingEntryLessThan(_: void, lhs: PendingEntry, rhs: PendingEntry) bool {
    return compareEntryKey(lhs.posting_id, lhs.kind, lhs.sequence, rhs.posting_id, rhs.kind, rhs.sequence) == .lt;
}

fn compareEntryKey(lhs_posting_id: PostingId, lhs_kind: EntryKind, lhs_sequence: u64, rhs_posting_id: PostingId, rhs_kind: EntryKind, rhs_sequence: u64) std.math.Order {
    if (lhs_posting_id < rhs_posting_id) return .lt;
    if (lhs_posting_id > rhs_posting_id) return .gt;
    if (@backingInt(lhs_kind) < @backingInt(rhs_kind)) return .lt;
    if (@backingInt(lhs_kind) > @backingInt(rhs_kind)) return .gt;
    if (lhs_sequence < rhs_sequence) return .lt;
    if (lhs_sequence > rhs_sequence) return .gt;
    return .eq;
}

fn appendU16(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u16) !void {
    var buf: [2]u8 = undefined;
    std.mem.writeInt(u16, &buf, value, .big);
    try out.appendSlice(alloc, &buf);
}

fn appendU32(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u32) !void {
    var buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &buf, value, .big);
    try out.appendSlice(alloc, &buf);
}

fn appendU64(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u64) !void {
    var buf: [8]u8 = undefined;
    std.mem.writeInt(u64, &buf, value, .big);
    try out.appendSlice(alloc, &buf);
}

fn readU16(bytes: *const [2]u8) u16 {
    return std.mem.readInt(u16, bytes, .big);
}

fn readU32(bytes: *const [4]u8) u32 {
    return std.mem.readInt(u32, bytes, .big);
}

fn readU64(bytes: *const [8]u8) u64 {
    return std.mem.readInt(u64, bytes, .big);
}

pub fn testStoresPointAndOrderedDeltaValues() !void {
    const alloc = std.testing.allocator;
    const base = "packed-posting-v1";
    const base_v2 = "packed-posting-v2";
    const delta_4 = "insert:40";
    const delta_5 = "delete:20";
    const centroid = "centroid-directory-v1";
    const quantized = "rabitq-checkpoint-v1";
    const posting_state = "posting-state-v1";

    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.appendDelta(7, 5, delta_5);
    try writer.appendCentroidDirectory(7, centroid);
    try writer.appendBaseAt(7, 10, base);
    try writer.appendBaseAt(7, 12, base_v2);
    try writer.appendQuantizedCheckpoint(7, quantized);
    try writer.appendPostingStateAt(7, 12, posting_state);
    try writer.appendDelta(7, 4, delta_4);

    const bytes = try writer.build();
    defer alloc.free(bytes);

    const reader = try Reader.init(bytes);
    try std.testing.expectEqualSlices(u8, base_v2, (try reader.getBase(7)).?);
    const latest_base = (try reader.getBaseValue(7)).?;
    try std.testing.expectEqual(@as(u64, 12), latest_base.sequence);
    try std.testing.expectEqualSlices(u8, centroid, (try reader.getCentroidDirectory(7)).?);
    try std.testing.expectEqualSlices(u8, quantized, (try reader.getQuantizedCheckpoint(7)).?);
    try std.testing.expectEqualSlices(u8, posting_state, (try reader.getPostingState(7)).?);
    try std.testing.expect(try reader.getBase(8) == null);

    var verified = try VerifiedReader.initFromReader(alloc, reader);
    defer verified.deinit();
    var keys = verified.reverseKeys();
    for ([_]u64{ 12, 0, 0, 5, 4, 12, 10 }) |sequence| {
        const key = (try keys.next()).?;
        try std.testing.expectEqual(sequence, key.sequence);
    }
    try std.testing.expect((try keys.next()) == null);

    var iter = reader.deltas(7);
    const first = (try iter.next()).?;
    try std.testing.expectEqual(@as(u64, 4), first.sequence);
    try std.testing.expectEqualSlices(u8, delta_4, first.value);
    const second = (try iter.next()).?;
    try std.testing.expectEqual(@as(u64, 5), second.sequence);
    try std.testing.expectEqualSlices(u8, delta_5, second.value);
    try std.testing.expect(try iter.next() == null);
}

pub fn testRejectsDuplicateLogicalEntries() !void {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.appendBase(1, "a");
    try writer.appendBase(1, "b");
    try std.testing.expectError(error.DuplicatePostingSegmentEntry, writer.build());
}

pub fn testBorrowedValuesStreamIntoOwnedSegment() !void {
    const alloc = std.testing.allocator;
    var borrowed: [25]u8 = "borrowed-checkpoint-value".*;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.appendValueBorrowedAt(4, .base, 9, &borrowed);
    const bytes = try writer.build();
    defer alloc.free(bytes);

    borrowed[0] = 'X';
    const reader = try Reader.init(bytes);
    try std.testing.expectEqualStrings("borrowed-checkpoint-value", (try reader.getBase(4)).?);
}

pub fn testValidatesFooterAndVersion() !void {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.appendBase(1, "a");
    const bytes = try writer.build();
    defer alloc.free(bytes);

    var bad_magic = try alloc.dupe(u8, bytes);
    defer alloc.free(bad_magic);
    bad_magic[bad_magic.len - 1] = 'x';
    try std.testing.expectError(error.BadPostingSegmentMagic, Reader.init(bad_magic));

    const unsupported_segment = try alloc.dupe(u8, bytes);
    defer alloc.free(unsupported_segment);
    for ([_]u16{ 0, 1, 2, 3, version + 1 }) |unsupported| {
        std.mem.writeInt(u16, unsupported_segment[unsupported_segment.len - footer_size + 20 ..][0..2], unsupported, .big);
        try std.testing.expectError(error.UnsupportedPostingSegmentVersion, Reader.init(unsupported_segment));
    }

    var bad_version = try alloc.dupe(u8, bytes);
    defer alloc.free(bad_version);
    bad_version[bad_version.len - magic.len - 7] = 1;
    try std.testing.expectError(error.UnsupportedPostingSegmentVersion, Reader.init(bad_version));
}

pub fn testValidatesIndexAndPayloadChecksums() !void {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.appendBase(1, "payload");
    const bytes = try writer.build();
    defer alloc.free(bytes);

    var bad_index = try alloc.dupe(u8, bytes);
    defer alloc.free(bad_index);
    const index_offset: usize = @intCast(readU64(bad_index[bad_index.len - footer_size ..][0..8]));
    bad_index[index_offset] ^= 1;
    try std.testing.expectError(error.PostingSegmentChecksumMismatch, Reader.init(bad_index));

    var bad_payload = try alloc.dupe(u8, bytes);
    defer alloc.free(bad_payload);
    bad_payload[0] ^= 1;
    const reader = try Reader.init(bad_payload);
    try std.testing.expectError(error.PostingSegmentChecksumMismatch, reader.getBase(1));
}

pub fn testVerifiedReaderMemoizesPayloadStatus() !void {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.appendBase(1, "payload");
    const bytes = try writer.build();
    defer alloc.free(bytes);

    var verified = try VerifiedReader.init(alloc, bytes);
    defer verified.deinit();
    try std.testing.expectEqualSlices(u8, "payload", (try verified.getBase(1)).?);
    try std.testing.expectEqualSlices(u8, "payload", (try verified.getBase(1)).?);
    const base_index = (try verified.reader.latestIndex(1, .base)).?;
    try std.testing.expectEqual(VerifiedReader.valid, verified.verification[base_index].load(.acquire));

    var corrupt_bytes = try alloc.dupe(u8, bytes);
    defer alloc.free(corrupt_bytes);
    corrupt_bytes[0] ^= 1;
    var corrupt_reader = try VerifiedReader.init(alloc, corrupt_bytes);
    defer corrupt_reader.deinit();
    var keys = corrupt_reader.keys();
    try std.testing.expectEqual(EntryKeyView{
        .payload_offset = 0,
        .index = 0,
        .id = 1,
        .kind = .base,
        .sequence = 0,
        .payload_len = "payload".len,
    }, (try keys.next()).?);
    try std.testing.expect((try keys.next()) == null);
    const corrupt_index = (try corrupt_reader.reader.latestIndex(1, .base)).?;
    try std.testing.expectEqual(VerifiedReader.unknown, corrupt_reader.verification[corrupt_index].load(.acquire));
    try std.testing.expectError(error.PostingSegmentChecksumMismatch, corrupt_reader.getBase(1));
    try std.testing.expectError(error.PostingSegmentChecksumMismatch, corrupt_reader.getBase(1));
    try std.testing.expectEqual(VerifiedReader.corrupt, corrupt_reader.verification[corrupt_index].load(.acquire));
}

test "posting segment stores base centroid and ordered delta values" {
    try testStoresPointAndOrderedDeltaValues();
}

test "posting segment rejects duplicate logical entries" {
    try testRejectsDuplicateLogicalEntries();
}

test "posting segment streams borrowed values into owned output" {
    try testBorrowedValuesStreamIntoOwnedSegment();
}

test "posting segment validates footer and version" {
    try testValidatesFooterAndVersion();
}

test "posting segment validates index and payload checksums" {
    try testValidatesIndexAndPayloadChecksums();
}

test "posting segment verified reader memoizes payload status" {
    try testVerifiedReaderMemoizesPayloadStatus();
}

test "posting family bounds agree with decoded keys across versions and gaps" {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    const last = std.math.maxInt(u64);
    for ([_]u64{ last, 1, 0, 256 }) |id| {
        for ([_]EntryKind{ .base, .posting_state, .quantized_checkpoint_patch }) |kind| {
            try writer.appendValueAt(id, kind, last, "last");
            try writer.appendValueAt(id, kind, 0, "first");
        }
    }
    const bytes = try writer.build();
    defer alloc.free(bytes);
    var verified = try VerifiedReader.init(alloc, bytes);
    defer verified.deinit();
    const reader = verified.reader;
    const Fixture = struct {
        data: []const u8,
        fn read(ptr: *anyopaque, offset: usize, out: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            @memcpy(out, self.data[offset..][0..out.len]);
        }
        fn noPayload(_: *anyopaque, _: usize, _: usize, _: usize) ![]const u8 {
            return error.UnexpectedPayloadRead;
        }
    };
    var fixture: Fixture = .{ .data = bytes };
    const compact = try Reader.initRange(alloc, .{ .context = &fixture, .length = bytes.len, .read_into = Fixture.read, .borrow_value = Fixture.noPayload });
    defer alloc.free(compact.data);
    try std.testing.expect(compact.data.len < bytes.len);
    for ([_]u64{ 0, 1, 2, 255, 256, 257, last - 1, last }) |id| {
        for (std.enums.values(EntryKind)) |kind| {
            var first: usize = 0;
            var past: usize = 0;
            for (0..reader.entry_count) |i| {
                const entry = try reader.indexEntry(i);
                const order = compareEntryKey(entry.posting_id, entry.kind, 0, id, kind, 0);
                first += @intFromBool(order == .lt);
                past += @intFromBool(order != .gt);
            }
            try std.testing.expectEqual(first, reader.keyBound(id, kind, .first));
            try std.testing.expectEqual(past, reader.keyBound(id, kind, .past));
            try std.testing.expectEqual(first, compact.keyBound(id, kind, .first));
            try std.testing.expectEqual(past, compact.keyBound(id, kind, .past));
            const found = try verified.getValue(id, kind);
            if (past == first) try std.testing.expect(found == null) else try std.testing.expectEqualStrings("last", found.?);
        }
    }
}

test "posting segment stores compact HBC derived families" {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.appendValueAt(7, .node_range, 10, "range");
    try writer.appendValueAt(42, .vector_leaf, 10, "leaf");
    try writer.appendValueAt(42, .vector_metadata, 10, "metadata");
    try writer.appendValueAt(0, .index_metadata, 10, "index");
    const bytes = try writer.build();
    defer alloc.free(bytes);
    try std.testing.expect((try admissionChecksum(bytes)) != 0);
    var reader = try VerifiedReader.init(alloc, bytes);
    defer reader.deinit();
    try std.testing.expectEqualStrings("range", (try reader.getValue(7, .node_range)).?);
    try std.testing.expectEqualStrings("leaf", (try reader.getValue(42, .vector_leaf)).?);
    try std.testing.expectEqualStrings("metadata", (try reader.getValue(42, .vector_metadata)).?);
    try std.testing.expectEqualStrings("index", (try reader.getValue(0, .index_metadata)).?);
}

test "posting segment nested container avoids eager payload verification" {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.appendValueAt(0, .vector_directory, 1, "nested payload");
    try writer.appendValueAt(0, .quantized_directory, 1, "quantized payload");
    const bytes = try writer.build();
    defer alloc.free(bytes);
    var reader = try VerifiedReader.init(alloc, bytes);
    defer reader.deinit();
    try std.testing.expectEqualStrings("nested payload", (try reader.getNestedContainer(0, .vector_directory)).?);
    const quantized = (try reader.getNestedContainer(0, .quantized_directory)).?;
    const quantized_index = (try reader.reader.latestIndex(0, .quantized_directory)).?;
    const quantized_entry = try reader.reader.indexEntry(quantized_index);
    try std.testing.expectEqual(@as(usize, 0), quantized_entry.offset % nested_container_alignment);
    try std.testing.expectEqualStrings("quantized payload", quantized);
    try std.testing.expectError(error.NotNestedPostingContainer, reader.getNestedContainer(0, .base));
}

test "posting segment streaming directory batches writes without changing bytes" {
    const alloc = std.testing.allocator;
    const Sink = struct {
        out: std.ArrayListUnmanaged(u8) = .empty,
        calls: usize = 0,

        fn len(self: *const @This()) usize {
            return self.out.items.len;
        }

        fn appendSlice(self: *@This(), bytes: []const u8) !void {
            self.calls += 1;
            try self.out.appendSlice(std.testing.allocator, bytes);
        }
    };
    var sink: Sink = .{};
    defer sink.out.deinit(alloc);
    var control = Writer.init(alloc);
    defer control.deinit();
    var writer = StreamingWriter.init(alloc);
    defer writer.deinit();
    // Reverse the directory order and include a partial final batch.
    // Sorting must preserve all payload offsets.
    const count = 4097;
    for (0..count) |i| {
        const value: []const u8 = if (i % 2 == 0) "even" else "odd";
        try control.appendValueAt(i, .base, 8, value);
        try writer.appendValueAt(&sink, i, .base, 8, value);
    }
    std.mem.reverse(IndexEntry, writer.entries.items);
    const expected = try control.build();
    defer alloc.free(expected);
    sink.calls = 0;
    const result = try writer.finish(&sink);
    try std.testing.expectEqualSlices(u8, expected, sink.out.items);
    try std.testing.expectEqual(try admissionChecksum(expected), result.admission_checksum);
    try std.testing.expectEqual(@as(usize, 34), sink.calls);
}

test "posting segment streaming cancellation prevents sealing the directory" {
    const Probe = struct {
        written: usize = 0,
        stop_at: usize,
        fail_write: bool = false,

        fn len(self: *const @This()) usize {
            return self.written;
        }
        fn appendSlice(self: *@This(), bytes: []const u8) !void {
            if (self.fail_write and self.written >= self.stop_at) return error.NoSpaceLeft;
            self.written += bytes.len;
        }
        pub fn check(self: *const @This()) !void {
            if (self.written >= self.stop_at) return error.Canceled;
        }
    };
    const count = 257;
    // A device failure after one batch must not append a footer or allow
    // the caller to resume the same partially written directory.
    {
        var probe: Probe = .{ .stop_at = StreamingWriter.directory_batch_entries * index_entry_size, .fail_write = true };
        var writer = StreamingWriter.init(std.testing.allocator);
        defer writer.deinit();
        for (0..count) |i| try writer.appendValueAt(&probe, i, .tombstone, 1, "");
        try std.testing.expectError(error.NoSpaceLeft, writer.finish(&probe));
        try std.testing.expectEqual(probe.stop_at, probe.written);
        try std.testing.expectError(error.PostingSegmentWriterFinished, writer.finish(&probe));
    }
    for ([_]usize{ 0, StreamingWriter.directory_batch_entries * index_entry_size, count * index_entry_size, count * index_entry_size + footer_size }) |stop_at| {
        var probe: Probe = .{ .stop_at = stop_at };
        var writer = StreamingWriter.init(std.testing.allocator);
        defer writer.deinit();
        for (0..count) |i| try writer.appendValueAt(&probe, i, .tombstone, 1, "");
        try std.testing.expectError(error.Canceled, writer.finishChecked(&probe, &probe));
        try std.testing.expectEqual(stop_at, probe.written);
        try std.testing.expectError(error.PostingSegmentWriterFinished, writer.finish(&probe));
    }
}

test "posting segment streaming writer is byte-compatible and admission-safe" {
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

    var expected_writer = Writer.init(alloc);
    defer expected_writer.deinit();
    try expected_writer.appendValueAt(0, .index_metadata, 9, "metadata");
    try expected_writer.appendValueAt(0, .quantized_directory, 9, "nested");
    try expected_writer.appendValueAt(7, .base, 9, "posting");
    const expected = try expected_writer.build();
    defer alloc.free(expected);

    var sink: Sink = .{ .alloc = alloc };
    defer sink.out.deinit(alloc);
    var streaming = StreamingWriter.init(alloc);
    defer streaming.deinit();
    try streaming.appendValueAt(&sink, 0, .index_metadata, 9, "metadata");
    try streaming.appendValueAt(&sink, 0, .quantized_directory, 9, "nested");
    try streaming.appendValueAt(&sink, 7, .base, 9, "posting");
    const finish = try streaming.finish(&sink);
    try std.testing.expectEqual(expected.len, finish.bytes);
    try std.testing.expectEqualSlices(u8, expected, sink.out.items);
    try std.testing.expectEqual(try admissionChecksum(expected), finish.admission_checksum);
}

test "immutable metadata overlays preserve deletion, resurrection and newer pinned values" {
    const alloc = std.testing.allocator;
    var first = Writer.init(alloc);
    defer first.deinit();
    try first.appendValueBorrowedAt(1, .vector_metadata, 1, "old");
    try first.appendValueBorrowedAt(2, .vector_metadata_tombstone, 1, "");
    var second = Writer.init(alloc);
    defer second.deinit();
    try second.appendValueBorrowedAt(1, .vector_metadata_tombstone, 2, "");
    try second.appendValueBorrowedAt(2, .vector_metadata, 2, "new");
    const older = try first.build();
    defer alloc.free(older);
    const newer = try second.build();
    defer alloc.free(newer);
    var readers: [2]VerifiedReader = undefined;
    readers[0] = try VerifiedReader.init(alloc, older);
    defer readers[0].deinit();
    readers[1] = try VerifiedReader.init(alloc, newer);
    defer readers[1].deinit();
    const ids = [_]u64{ 1, 2, 2, 3, 4, 5 };
    var values = [_]?[]const u8{ null, null, "wal", null, null, null };
    var resolved = [_]bool{ false, false, true, false, true, false };
    const original_values = values;
    const original_resolved = resolved;
    try resolveMetadataDeltas(&readers, &ids, &values, &resolved);
    try std.testing.expectEqualSlices(bool, &.{ true, true, true, false, true, false }, &resolved);
    try std.testing.expect(values[0] == null and values[3] == null and values[4] == null);
    try std.testing.expectEqualStrings("new", values[1].?);
    try std.testing.expectEqualStrings("wal", values[2].?);
    const Filter = struct {
        pub fn mayContain(_: @This(), _: usize, id: u64) bool {
            return id != 5; // Also reports a possible hit for missing ID 3.
        }
    };
    var filtered_values = original_values;
    var filtered_resolved = original_resolved;
    try resolveMetadataDeltasFiltered(&readers, &ids, &filtered_values, &filtered_resolved, &ids, Filter{});
    try std.testing.expectEqualSlices(bool, &resolved, &filtered_resolved);
    for (values, filtered_values) |expected, actual| {
        if (expected) |value| try std.testing.expectEqualStrings(value, actual.?) else try std.testing.expect(actual == null);
    }
}

test "immutable metadata lookup matches two point probes through mixed records and corrupt deletions" {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    for (0..256) |id| {
        if (id % 2 == 0) try writer.appendValueBorrowedAt(id, .vector_leaf, 1, "leaf");
        if (id % 3 == 0) try writer.appendValueBorrowedAt(id, .vector_leaf_tombstone, 2, "");
        if (id % 5 == 0) try writer.appendValueBorrowedAt(id, .vector_metadata_tombstone, 2, "");
        if (id % 7 == 0) {
            try writer.appendValueBorrowedAt(id, .vector_metadata, 1, "older");
            try writer.appendValueBorrowedAt(id, .vector_metadata, 3, "newer");
        }
        if (id % 11 == 0) try writer.appendValueBorrowedAt(id, .row_chunk, 1, "chunk");
    }
    try writer.appendValueBorrowedAt(258, .vector_metadata_tombstone, 1, "delete");
    const bytes = try writer.build();
    defer alloc.free(bytes);
    var reader = try VerifiedReader.init(alloc, bytes);
    defer reader.deinit();
    for (0..260) |id| {
        const expected = (try reader.reader.latestIndex(id, .vector_metadata)) orelse
            try reader.reader.latestIndex(id, .vector_metadata_tombstone);
        try std.testing.expectEqual(expected, try reader.reader.latestMetadataIndex(id));
        if (id != 258) {
            var slot: ?[]const u8 = "untouched";
            try std.testing.expectEqual(expected != null, try reader.resolveMetadata(id, &slot));
            if (id < 256 and id % 7 == 0) {
                try std.testing.expectEqualStrings("newer", slot.?);
            } else if (id < 256 and id % 5 == 0) {
                try std.testing.expect(slot == null);
            } else {
                try std.testing.expectEqualStrings("untouched", slot.?);
            }
        }
    }
    const entry = try reader.reader.indexEntry((try reader.reader.latestMetadataIndex(258)).?);
    bytes[entry.offset] ^= 1;
    var values = [_]?[]const u8{null};
    var resolved = [_]bool{false};
    const All = struct {
        pub fn mayContain(_: @This(), _: usize, _: u64) bool {
            return true;
        }
    };
    try std.testing.expectError(error.PostingSegmentChecksumMismatch, resolveMetadataDeltasFiltered(@as(*[1]VerifiedReader, @ptrCast(&reader)), &.{258}, &values, &resolved, &.{258}, All{}));
    try std.testing.expect(!resolved[0]);
}
