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

//! Streaming replay owns only live metadata, one record being decoded and a
//! fixed I/O buffer. The catalog is unpublished until every complete frame is
//! checked; a corrupt frame discards the entire candidate, never a partial edit.
const std = @import("std");
const manifest = @import("../lsm/manifest.zig");
const storage_io = @import("storage_io.zig");
const set = @import("manifest_set.zig");
const checkpoint_cipher = @import("manifest_checkpoint_cipher.zig");
const edit_cipher = @import("manifest_edit_cipher.zig");
const Protection = @import("wal_cipher.zig").Protection;
const Crc32 = @import("antfly_hash").Crc32;
const Allocator = std.mem.Allocator;

pub const RecoveryState = struct {
    descriptor: set.Descriptor,
    segment_ids: [set.max_segments]u64 = @splat(0),
    segment_count: usize = 0,
    last_sequence: u64 = 0,
    checkpoint_bytes: u64 = 0,
    valid_bytes: u64 = 0,
    valid_active_size: u64 = 0,
    torn_tail_bytes: u64 = 0,
};

pub const Catalog = struct {
    runs: std.AutoHashMapUnmanaged(u64, manifest.OwnedRunMeta) = .empty,
    paths: std.StringHashMapUnmanaged(manifest.OwnedObsoletePathMeta) = .empty,
    next_run_id: u64 = 0,
    next_sequence: u64 = 0,
    active_segment: u64 = 0,
    segments: usize = 0,
    bytes_read: u64 = 0,
    recovery: ?RecoveryState = null,

    pub fn deinit(self: *Catalog, allocator: Allocator) void {
        var runs = self.runs.valueIterator();
        while (runs.next()) |run| run.deinit(allocator);
        self.runs.deinit(allocator);
        var paths = self.paths.valueIterator();
        while (paths.next()) |path| path.deinit(allocator);
        self.paths.deinit(allocator);
        self.* = .{};
    }
};

const Reader = struct {
    source: union(enum) {
        file,
        checkpoint: *const checkpoint_cipher.Reader,
        edit: struct { physical: *Reader, frame: *const edit_cipher.Frame },
    } = .file,
    storage: storage_io.Storage,
    allocator: Allocator,
    path: []const u8,
    size: u64,
    offset: u64 = 0,
    buffer: []u8,
    diagnostic: *set.Diagnostic,
    diagnostic_base: u64 = 0,
    used: usize = 0,
    filled: usize = 0,
    remaining: ?u64 = null,
    outer: Crc32 = Crc32.init(),
    inner: ?Crc32 = null,

    pub fn read(self: *Reader, out: []u8) anyerror!void {
        if (out.len > self.size - self.offset) return error.InvalidManifest;
        if (self.remaining) |remaining| {
            if (out.len > remaining) return error.InvalidManifest;
            self.remaining = remaining - out.len;
        }
        var dest = out;
        while (dest.len != 0) {
            if (self.used == self.filled) {
                const remaining = self.size - self.offset;
                switch (self.source) {
                    .file => {
                        self.filled = @intCast(@min(self.buffer.len, remaining));
                        try self.storage.readFileRangeInto(self.allocator, self.path, self.offset, self.buffer[0..self.filled]);
                    },
                    .checkpoint => |cipher| {
                        self.filled = @intCast(@min(self.buffer.len, remaining));
                        try cipher.readInto(self.offset, self.buffer[0..self.filled]);
                    },
                    .edit => |edit| {
                        self.filled = @intCast(@min(edit_cipher.page_len, remaining));
                        try edit.physical.read(self.buffer[0 .. self.filled + edit_cipher.tag_len]);
                        const tag = self.buffer[self.filled..][0..edit_cipher.tag_len].*;
                        try edit.frame.openPage(self.offset / edit_cipher.page_len, self.buffer[0..self.filled], tag);
                    },
                }
                self.used = 0;
            }
            const len = @min(dest.len, self.filled - self.used);
            @memcpy(dest[0..len], self.buffer[self.used..][0..len]);
            self.used += len;
            self.offset += len;
            dest = dest[len..];
        }
        if (self.remaining != null) self.outer.update(out);
        if (self.inner) |*crc| crc.update(out);
    }

    fn int(self: *Reader, comptime T: type) !T {
        var raw: [@sizeOf(T)]u8 = undefined;
        try self.read(&raw);
        return std.mem.readInt(T, &raw, .little);
    }

    fn bytes(self: *Reader, len: usize) ![]u8 {
        if (len > (self.remaining orelse self.size - self.offset)) return error.InvalidManifest;
        const result = try self.allocator.alloc(u8, len);
        errdefer self.allocator.free(result);
        try self.read(result);
        return result;
    }

    fn optionalBytes(self: *Reader, len: usize) !?[]u8 {
        return if (len == 0) null else try self.bytes(len);
    }

    fn run(self: *Reader, version: u32, next_id: u64) !manifest.OwnedRunMeta {
        const id = try self.int(u64);
        const legacy_sequence = if (version == 10) try self.int(u64) else id;
        var out: manifest.OwnedRunMeta = .{
            .id = id,
            .visibility_id = legacy_sequence,
            .level = try self.int(u32),
            .size_bytes = try self.int(u64),
            .path = &.{},
            .smallest_namespace_name = null,
            .smallest_key = &.{},
            .largest_namespace_name = null,
            .largest_key = &.{},
            .entry_count = 0,
        };
        errdefer out.deinit(self.allocator);
        inline for (.{ "logical_entry_bytes", "physical_entry_bytes", "raw_blocks", "compressed_blocks", "compression_codec_mask" }) |field|
            @field(out.compression_stats, field) = try self.int(u64);
        const path_len = try self.int(u32);
        const lower_ns_len = try self.int(u32);
        const lower_len = try self.int(u32);
        const upper_ns_len = try self.int(u32);
        const upper_len = try self.int(u32);
        out.entry_count = try self.int(u32);
        if (version >= 11) {
            const tombstones = try self.int(u64);
            if (tombstones != std.math.maxInt(u64)) {
                if (tombstones > out.entry_count) return error.InvalidManifest;
                out.tombstone_count = @intCast(tombstones);
            }
            out.oldest_tombstone_unix_ns = try self.int(u64);
            out.visibility_id = try self.int(u64);
            const gc = try self.int(u32);
            if (gc > 1) return error.InvalidManifest;
            out.gc_requested = gc != 0;
        }
        try manifest.RunMeta.validateIds(out.id, out.visibility_id, next_id);
        if (path_len == 0) return error.InvalidManifest;
        out.path = try self.bytes(path_len);
        out.smallest_namespace_name = try self.optionalBytes(lower_ns_len);
        out.smallest_key = try self.bytes(lower_len);
        out.largest_namespace_name = try self.optionalBytes(upper_ns_len);
        out.largest_key = try self.bytes(upper_len);
        return out;
    }

    // A record can be rejected before replay reaches the checksum. Finish
    // the outer CRC only on that error path to distinguish damaged bytes
    // from a well-formed edit that disagrees with its predecessor.
    fn diagnoseRejectedFrame(self: *Reader) void {
        self.inner = null;
        var scratch: [4096]u8 = undefined;
        while (self.remaining.? != 0) {
            const n: usize = @intCast(@min(self.remaining.?, scratch.len));
            self.read(scratch[0..n]) catch return;
        }
        self.remaining = null;
        const checksum = self.int(u32) catch return;
        if (checksum != self.outer.final()) self.diagnostic.check = "frame_payload_checksum";
    }

    /// Only a short append to an active segment is recoverable. A complete
    /// final edit may have been synced and its WAL retired. Reject corruption
    /// even at EOF and discard the private replay catalog on any error.
    fn frame(self: *Reader, catalog: *Catalog, checkpoint: bool, sealed: bool) !bool {
        self.diagnostic.offset = self.diagnostic_base + self.offset;
        self.diagnostic.check = "frame_length";
        if (self.size - self.offset < 24) {
            if (sealed and self.offset != self.size) return error.InvalidManifest;
            return false;
        }
        var header: [24]u8 = undefined;
        try self.read(&header);
        self.diagnostic.check = "frame_header_checksum";
        if (Crc32.hash(header[0..20]) != std.mem.readInt(u32, header[20..24], .little)) return error.InvalidManifest;
        self.diagnostic.check = "frame_sequence_or_kind";
        if (std.mem.readInt(u64, header[8..16], .little) != catalog.next_sequence or
            std.mem.readInt(u32, header[16..20], .little) != @intFromBool(checkpoint)) return error.InvalidManifest;
        self.diagnostic.check = "frame_length";
        const len = std.mem.readInt(u64, header[0..8], .little);
        if (len > std.math.maxInt(u32)) return error.InvalidManifest;
        if (len + 4 > self.size - self.offset) {
            if (sealed) return error.InvalidManifest;
            return false;
        }
        self.diagnostic.check = "frame_removed_runs";
        self.remaining = len;
        self.outer = Crc32.init();
        self.readFramePayload(catalog, checkpoint) catch |err| {
            if (err == error.InvalidManifest or err == error.UnsupportedVersion) {
                if (self.remaining != null) self.diagnoseRejectedFrame();
            }
            return err;
        };
        return true;
    }

    fn readFramePayload(self: *Reader, catalog: *Catalog, checkpoint: bool) !void {
        const removed_runs = try self.int(u32);
        if (removed_runs > self.remaining.? / 8 or (checkpoint and removed_runs != 0)) return error.InvalidManifest;
        for (0..removed_runs) |_| {
            var old = catalog.runs.fetchRemove(try self.int(u64)) orelse return error.InvalidManifest;
            old.value.deinit(self.allocator);
        }
        self.diagnostic.check = "frame_removed_paths";
        const removed_paths = try self.int(u32);
        if (removed_paths > self.remaining.? / 4 or (checkpoint and removed_paths != 0)) return error.InvalidManifest;
        for (0..removed_paths) |_| {
            const path = try self.bytes(try self.int(u32));
            defer self.allocator.free(path);
            var old = catalog.paths.fetchRemove(path) orelse return error.InvalidManifest;
            old.value.deinit(self.allocator);
        }
        self.diagnostic.check = "frame_manifest_header";
        self.inner = Crc32.init();
        var magic: [8]u8 = undefined;
        try self.read(&magic);
        if (!std.mem.eql(u8, &magic, manifest.magic)) return error.InvalidManifest;
        const version = try self.int(u32);
        if (version != manifest.version and version != 10 and version != 9) return error.UnsupportedVersion;
        const next_id = try self.int(u64);
        if (!checkpoint and next_id < catalog.next_run_id) {
            self.diagnostic.check = "frame_next_run_id";
            return error.InvalidManifest;
        }
        self.diagnostic.check = "frame_record_counts";
        const runs = try self.int(u32);
        const paths = try self.int(u32);
        if (runs > self.remaining.? / @as(u64, if (version >= 11) 112 else if (version >= 10) 92 else 84) or paths > self.remaining.? / 12) return error.InvalidManifest;
        self.diagnostic.check = "frame_run_metadata";
        for (0..runs) |_| {
            var entry = try self.run(version, next_id);
            errdefer entry.deinit(self.allocator);
            const slot = try catalog.runs.getOrPut(self.allocator, entry.id);
            if (slot.found_existing) slot.value_ptr.deinit(self.allocator);
            slot.value_ptr.* = entry;
        }
        self.diagnostic.check = "frame_obsolete_paths";
        for (0..paths) |_| {
            const deadline = try self.int(u64);
            const path_len = try self.int(u32);
            if (path_len == 0) return error.InvalidManifest;
            const path = try self.bytes(path_len);
            errdefer self.allocator.free(path);
            const slot = try catalog.paths.getOrPut(self.allocator, path);
            if (slot.found_existing) slot.value_ptr.deinit(self.allocator);
            slot.key_ptr.* = path;
            slot.value_ptr.* = .{ .path = path, .delete_after_ns = deadline };
        }
        self.diagnostic.check = "frame_payload_checksum";
        const inner = self.inner.?.final();
        self.inner = null;
        if (try self.int(u32) != inner or self.remaining.? != 0) return error.InvalidManifest;
        self.remaining = null;
        if (try self.int(u32) != self.outer.final()) return error.InvalidManifest;
        catalog.next_sequence = std.math.add(u64, catalog.next_sequence, 1) catch return error.InvalidManifest;
        catalog.next_run_id = next_id;
    }
};

/// Outer file reads coalesce adjacent small edits into the same I/O window.
/// The inner parser receives one authenticated plaintext page at a time.
fn replayProtectedEdit(physical: *Reader, catalog: *Catalog, scope: *const Protection, segment: u64, sealed: bool, limit: usize, buffer: []u8) !bool {
    physical.diagnostic.offset = physical.offset;
    physical.diagnostic.check = "protected_frame_header";
    const available = physical.size - physical.offset;
    var header: [edit_cipher.header_len]u8 = undefined;
    const n: usize = @intCast(@min(available, header.len));
    try physical.read(header[0..n]);
    var frame = try edit_cipher.openHeader(scope, segment, catalog.next_sequence, header[0..n], limit) orelse
        return if (sealed) error.InvalidManifest else false;
    defer frame.deinit();
    if (frame.wire_len > available) return if (sealed) error.InvalidManifest else false;
    var inner = Reader{
        .diagnostic = physical.diagnostic,
        .diagnostic_base = physical.offset - header.len,
        .source = .{ .edit = .{ .physical = physical, .frame = &frame } },
        .storage = physical.storage,
        .allocator = physical.allocator,
        .path = physical.path,
        .size = frame.length,
        .buffer = buffer,
    };
    if (!try inner.frame(catalog, false, true) or inner.offset != frame.length) return error.InvalidManifest;
    return true;
}

pub fn load(allocator: Allocator, storage: storage_io.Storage, root: []const u8, descriptor: set.Descriptor, limit: usize) !Catalog {
    return loadScoped(allocator, storage, root, descriptor, limit, null);
}

pub fn loadScoped(allocator: Allocator, storage: storage_io.Storage, root: []const u8, descriptor: set.Descriptor, limit: usize, protection: ?*const Protection) !Catalog {
    var diagnostic: set.Diagnostic = .{};
    return loadWithDiagnostic(allocator, storage, root, descriptor, limit, protection, &diagnostic);
}

pub fn loadWithDiagnostic(allocator: Allocator, storage: storage_io.Storage, root: []const u8, descriptor: set.Descriptor, limit: usize, protection: ?*const Protection, diagnostic: *set.Diagnostic) !Catalog {
    diagnostic.* = .{ .checkpoint = descriptor.checkpoint, .file = .checkpoint, .id = descriptor.checkpoint, .check = "read_checkpoint" };
    const scope = set.directoryScope(protection);
    var catalog: Catalog = .{ .next_sequence = descriptor.sequence, .recovery = .{ .descriptor = descriptor } };
    errdefer catalog.deinit(allocator);
    const buffer = try allocator.alloc(u8, 64 * 1024);
    defer allocator.free(buffer);
    defer if (scope != null) std.crypto.secureZero(u8, buffer);
    const checkpoint = try set.pathAlloc(allocator, root, descriptor.checkpoint, .checkpoint);
    defer allocator.free(checkpoint);
    const size = try storage.fileSize(checkpoint);
    if (size > limit) return error.FileTooBig;
    {
        var reader = Reader{ .storage = storage, .allocator = allocator, .path = checkpoint, .size = size, .buffer = buffer, .diagnostic = diagnostic };
        var cipher: ?checkpoint_cipher.Reader = null;
        defer if (cipher) |*opened| opened.deinit();
        if (scope) |key| {
            cipher = try checkpoint_cipher.Reader.open(allocator, storage, checkpoint, descriptor.checkpoint, descriptor.sequence, key, size);
            reader.size = cipher.?.length;
            reader.source = .{ .checkpoint = &cipher.? };
            if (reader.size > limit) return error.FileTooBig;
        }
        var magic: [8]u8 = undefined;
        try reader.read(&magic);
        diagnostic.check = "checkpoint_magic";
        if (!std.mem.eql(u8, &magic, manifest.journal_magic) or !try reader.frame(&catalog, true, true)) return error.InvalidManifest;
        diagnostic.check = "checkpoint_trailing_bytes";
        if (reader.offset != reader.size) return error.InvalidManifest;
    }
    catalog.bytes_read = size;
    catalog.recovery.?.checkpoint_bytes = size;
    catalog.recovery.?.valid_bytes = size;
    const edit_buffer = if (scope != null) try allocator.alloc(u8, edit_cipher.page_len + edit_cipher.tag_len) else null;
    defer if (edit_buffer) |owned| {
        std.crypto.secureZero(u8, owned);
        allocator.free(owned);
    };
    var id = descriptor.first_segment;
    while (catalog.segments < set.max_segments) {
        // NEXT is observed before the segment length: a sealed segment cannot
        // change underneath this read. An active append is bounded by its size
        // snapshot, and only its last incomplete frame may be ignored.
        diagnostic.* = .{ .checkpoint = descriptor.checkpoint, .file = .next, .id = id, .check = "segment_link" };
        const next = try set.nextSegmentScoped(allocator, storage, root, id, scope);
        diagnostic.file = .journal;
        diagnostic.check = "read_journal";
        const path = try set.pathAlloc(allocator, root, id, .journal);
        defer allocator.free(path);
        const segment_size = try storage.fileSize(path);
        if (segment_size > limit -| catalog.bytes_read) return error.FileTooBig;
        diagnostic.check = "journal_header";
        var reader = Reader{ .storage = storage, .allocator = allocator, .path = path, .size = segment_size, .buffer = buffer, .diagnostic = diagnostic };
        if (scope != null) {
            reader.offset = try set.readSegmentHeader(allocator, storage, path, id, catalog.next_sequence, scope);
            if (reader.offset > segment_size) return error.InvalidManifest;
        } else {
            var header: [set.header_len]u8 = undefined;
            try reader.read(&header);
            if (!std.mem.eql(u8, header[0..8], "ALSMSEG1") or std.mem.readInt(u64, header[8..16], .little) != id or std.mem.readInt(u64, header[16..24], .little) != catalog.next_sequence or Crc32.hash(header[0..24]) != std.mem.readInt(u32, header[24..28], .little)) return error.InvalidManifest;
        }
        var valid_end = reader.offset;
        while (reader.offset < reader.size) {
            const complete = if (scope) |key|
                try replayProtectedEdit(&reader, &catalog, key, id, next != null, limit, edit_buffer.?)
            else
                try reader.frame(&catalog, false, next != null);
            if (!complete) break;
            valid_end = reader.offset;
        }
        catalog.recovery.?.segment_ids[catalog.segments] = id;
        catalog.recovery.?.segment_count += 1;
        catalog.recovery.?.last_sequence = catalog.next_sequence - 1;
        catalog.recovery.?.valid_bytes += if (scope != null) valid_end else valid_end - set.header_len;
        catalog.recovery.?.valid_active_size = valid_end;
        catalog.recovery.?.torn_tail_bytes = segment_size - valid_end;
        catalog.bytes_read += segment_size;
        catalog.active_segment = id;
        catalog.segments += 1;
        id = next orelse {
            // Both online open and offline inspection require another file ID.
            if (@max(descriptor.checkpoint, catalog.active_segment) == std.math.maxInt(u64)) {
                diagnostic.check = "file_id_exhausted";
                return error.InvalidManifest;
            }
            return catalog;
        };
    }
    return error.ManifestJournalBacklogExceeded;
}

test "streaming replay validates large records with bounded reads and allocation failure cleanup" {
    const allocator = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(allocator);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/streaming-replay";
    const key = try allocator.alloc(u8, 128 * 1024 + 7);
    defer allocator.free(key);
    @memset(key, 'k');
    const Source = struct {
        key: []const u8,
        index: usize = 0,
        path_done: bool = false,
        pub fn runCount(_: *@This()) usize {
            return 3;
        }
        pub fn obsoleteCount(_: *@This()) usize {
            return 1;
        }
        pub fn nextRun(self: *@This()) ?manifest.RunMeta {
            if (self.index == 3) return null;
            self.index += 1;
            return .{ .id = self.index, .level = 1, .size_bytes = 1024, .path = "runs/example.tbl", .smallest_namespace_name = "docs", .smallest_key = self.key, .largest_namespace_name = "docs", .largest_key = self.key, .entry_count = 1 };
        }
        pub fn nextObsolete(self: *@This()) ?manifest.ObsoletePathMeta {
            if (self.path_done) return null;
            self.path_done = true;
            return .{ .path = "runs/old.tbl", .delete_after_ns = 42 };
        }
    };
    var source: Source = .{ .key = key };
    const descriptor: set.Descriptor = .{ .checkpoint = 4, .first_segment = 4, .sequence = 0 };
    _ = try set.writeCheckpoint(allocator, storage, root, 4, 0, 5, &source, 2 * 1024 * 1024);
    try set.createSegment(allocator, storage, root, 4, 1);
    const edit = try manifest.encodeJournalFrameAlloc(allocator, 1, false, &.{2}, &.{"runs/old.tbl"}, .{
        .next_run_id = 6,
        .runs = &.{.{ .id = 1, .level = 2, .size_bytes = 2048, .path = "runs/example.tbl", .smallest_namespace_name = "docs", .smallest_key = "new", .largest_namespace_name = "docs", .largest_key = "new", .entry_count = 2 }},
        .obsolete_paths = &.{.{ .path = "runs/new.tbl", .delete_after_ns = 84 }},
    });
    defer allocator.free(edit);
    const segment = try set.pathAlloc(allocator, root, 4, .journal);
    defer allocator.free(segment);
    try storage.appendFileAbsolute(allocator, segment, edit, true);
    const Checked = struct {
        fn file(ptr: *anyopaque, alloc: Allocator, path: []const u8, limit: usize) ![]u8 {
            if (limit > 64 * 1024) return error.UnboundedManifestRead;
            const backing: *storage_io.MemoryStorage = @ptrCast(@alignCast(ptr));
            return backing.storage().readFileAlloc(alloc, path, limit);
        }
        fn range(ptr: *anyopaque, path: []const u8, offset: u64, out: []u8) !void {
            if (out.len > 64 * 1024) return error.UnboundedManifestRead;
            const backing: *storage_io.MemoryStorage = @ptrCast(@alignCast(ptr));
            return backing.storage().readFileRangeInto(std.testing.allocator, path, offset, out);
        }
        fn check(alloc: Allocator, checked: storage_io.Storage, desc: set.Descriptor) !void {
            var catalog = try load(alloc, checked, "/streaming-replay", desc, 2 * 1024 * 1024);
            defer catalog.deinit(alloc);
            try std.testing.expectEqual(@as(u32, 2), catalog.runs.count());
            try std.testing.expectEqualStrings("new", catalog.runs.get(1).?.smallest_key);
            try std.testing.expect(!catalog.runs.contains(2));
            try std.testing.expect(!catalog.paths.contains("runs/old.tbl"));
            try std.testing.expectEqual(@as(u64, 84), catalog.paths.get("runs/new.tbl").?.delete_after_ns);
        }
    };
    var checked_vtable = storage.vtable.*;
    checked_vtable.read_file_alloc = Checked.file;
    checked_vtable.read_file_range_into = Checked.range;
    const checked: storage_io.Storage = .{ .ptr = storage.ptr, .vtable = &checked_vtable };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(allocator, Checked.check, .{ checked, descriptor });
    try std.testing.expectError(error.UnboundedManifestRead, set.load(allocator, checked, root, descriptor, 2 * 1024 * 1024));
    // Corruption after earlier valid records still discards the entire catalog.
    const checkpoint = try set.pathAlloc(allocator, root, 4, .checkpoint);
    defer allocator.free(checkpoint);
    const raw = try storage.readFileAlloc(allocator, checkpoint, 2 * 1024 * 1024);
    defer allocator.free(raw);
    for ([_]usize{ 40, 64 * 1024, raw.len - 1 }) |offset| {
        raw[offset] ^= 1;
        try set.replace(allocator, storage, checkpoint, raw);
        try std.testing.expectError(error.InvalidManifest, load(allocator, checked, root, descriptor, 2 * 1024 * 1024));
        raw[offset] ^= 1;
    }
}

test "lsm publication snapshot distinguishes missing inputs from damaged complete frames" {
    const allocator = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(allocator);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/rejected-frame";
    try storage.createDirPath(root);
    const descriptor = set.Descriptor{ .checkpoint = 1, .first_segment = 1, .sequence = 0 };
    const base = try manifest.encodeJournalFrameAlloc(allocator, 0, true, &.{}, &.{}, .{ .next_run_id = 3, .runs = &.{} });
    defer allocator.free(base);
    const path = try set.pathAlloc(allocator, root, 1, .checkpoint);
    defer allocator.free(path);
    try set.replace(allocator, storage, path, base);
    const segment = try set.pathAlloc(allocator, root, 1, .journal);
    defer allocator.free(segment);
    const edit = try manifest.encodeJournalFrameAlloc(allocator, 1, false, &.{2}, &.{}, .{ .next_run_id = 4, .runs = &.{} });
    defer allocator.free(edit);
    for ([_][]const u8{ "frame_removed_runs", "frame_payload_checksum" }) |expected| {
        try set.createSegment(allocator, storage, root, 1, 1);
        try storage.appendFileAbsolute(allocator, segment, edit, true);
        var diagnostic: set.Diagnostic = .{};
        try std.testing.expectError(error.InvalidManifest, loadWithDiagnostic(allocator, storage, root, descriptor, 4096, null, &diagnostic));
        try std.testing.expectEqualStrings(expected, diagnostic.check);
        try std.testing.expectEqual(@as(u64, set.header_len), diagnostic.offset);
        edit[28] ^= 1;
    }
}

test "streaming replay reads healthy final frames once across buffer boundaries" {
    const Forward = struct {
        data: []const u8,
        position: usize = 0,

        fn range(ptr: *anyopaque, _: []const u8, offset: u64, out: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(self.position, offset);
            @memcpy(out, self.data[self.position..][0..out.len]);
            self.position += out.len;
        }
    };
    const alloc = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(alloc);
    defer memory.deinit();
    var vtable = memory.storage().vtable.*;
    vtable.read_file_range_into = Forward.range;
    const frame = try manifest.encodeJournalFrameAlloc(alloc, 0, false, &.{}, &.{}, .{ .next_run_id = 1, .runs = &.{} });
    defer alloc.free(frame);
    // Exercise a fully buffered edit, a split checksum and a multi-buffer edit.
    for ([_]usize{ frame.len, frame.len - 2, 17 }) |capacity| {
        const buffer = try alloc.alloc(u8, capacity);
        defer alloc.free(buffer);
        var source: Forward = .{ .data = frame };
        var diagnostic: set.Diagnostic = .{};
        var reader: Reader = .{
            .storage = .{ .ptr = &source, .vtable = &vtable },
            .allocator = alloc,
            .path = "journal",
            .size = frame.len,
            .buffer = buffer,
            .diagnostic = &diagnostic,
        };
        var catalog: Catalog = .{};
        defer catalog.deinit(alloc);
        try std.testing.expect(try reader.frame(&catalog, false, false));
        try std.testing.expectEqual(frame.len, source.position);
        try std.testing.expectEqual(@as(u64, 1), catalog.next_sequence);
    }
}

test "streaming replay ignores only a torn final frame and never applies part of it" {
    const allocator = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(allocator);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/torn-replay";
    const Source = struct {
        index: usize = 0,
        pub fn runCount(_: *@This()) usize {
            return 2;
        }
        pub fn obsoleteCount(_: *@This()) usize {
            return 0;
        }
        pub fn nextRun(self: *@This()) ?manifest.RunMeta {
            if (self.index == 2) return null;
            self.index += 1;
            return .{ .id = self.index, .level = 1, .size_bytes = 1024, .path = "runs/example.tbl", .smallest_namespace_name = null, .smallest_key = "a", .largest_namespace_name = null, .largest_key = "z", .entry_count = 1 };
        }
        pub fn nextObsolete(_: *@This()) ?manifest.ObsoletePathMeta {
            return null;
        }
    };
    var source: Source = .{};
    const descriptor: set.Descriptor = .{ .checkpoint = 4, .first_segment = 4, .sequence = 0 };
    _ = try set.writeCheckpoint(allocator, storage, root, 4, 0, 3, &source, 1024 * 1024);
    try set.createSegment(allocator, storage, root, 4, 1);
    const segment = try set.pathAlloc(allocator, root, 4, .journal);
    defer allocator.free(segment);
    const added: manifest.RunMeta = .{ .id = 3, .level = 0, .size_bytes = 64, .path = "runs/example.tbl", .smallest_namespace_name = null, .smallest_key = "m", .largest_namespace_name = null, .largest_key = "n", .entry_count = 1 };
    const first = try manifest.encodeJournalFrameAlloc(allocator, 1, false, &.{}, &.{}, .{ .next_run_id = 4, .runs = &.{added} });
    defer allocator.free(first);
    // The second edit removes a run before it adds one, so a replay that
    // applied records ahead of the checksum would lose run 1.
    var replacement = added;
    replacement.id = 4;
    const second = try manifest.encodeJournalFrameAlloc(allocator, 2, false, &.{1}, &.{}, .{ .next_run_id = 5, .runs = &.{replacement} });
    defer allocator.free(second);
    try storage.appendFileAbsolute(allocator, segment, first, true);
    const committed = try storage.readFileAlloc(allocator, segment, 1024 * 1024);
    defer allocator.free(committed);

    const Tail = struct {
        fn write(alloc: Allocator, backing: storage_io.Storage, path: []const u8, head: []const u8, parts: []const []const u8) !void {
            var bytes: std.ArrayListUnmanaged(u8) = .empty;
            defer bytes.deinit(alloc);
            try bytes.appendSlice(alloc, head);
            for (parts) |part| try bytes.appendSlice(alloc, part);
            try set.replace(alloc, backing, path, bytes.items);
        }
        // Storage reads must not consume the allocation-failure budget.
        fn range(ptr: *anyopaque, path: []const u8, offset: u64, out: []u8) !void {
            const backing: *storage_io.MemoryStorage = @ptrCast(@alignCast(ptr));
            return backing.storage().readFileRangeInto(std.testing.allocator, path, offset, out);
        }
        fn expectCommitted(alloc: Allocator, backing: storage_io.Storage, desc: set.Descriptor, valid: usize, torn: usize) !void {
            var catalog = try load(alloc, backing, "/torn-replay", desc, 1024 * 1024);
            defer catalog.deinit(alloc);
            try std.testing.expectEqual(@as(u32, 3), catalog.runs.count());
            try std.testing.expect(catalog.runs.contains(1) and catalog.runs.contains(3) and !catalog.runs.contains(4));
            try std.testing.expectEqual(@as(u64, 4), catalog.next_run_id);
            try std.testing.expectEqual(@as(u64, 2), catalog.next_sequence);
            try std.testing.expectEqual(@as(u64, valid), catalog.recovery.?.valid_active_size);
            try std.testing.expectEqual(@as(u64, torn), catalog.recovery.?.torn_tail_bytes);
        }
    };
    var diagnostic: set.Diagnostic = .{};
    var checked_vtable = storage.vtable.*;
    checked_vtable.read_file_range_into = Tail.range;
    const checked: storage_io.Storage = .{ .ptr = storage.ptr, .vtable = &checked_vtable };

    // Short header, partial payload and partial checksum all stop before
    // the edit, including when the full removal list is already on disk.
    for ([_]usize{ 1, 23, 24, second.len / 2, second.len - 1 }) |len| {
        try Tail.write(allocator, storage, segment, committed, &.{second[0..len]});
        try Tail.expectCommitted(allocator, storage, descriptor, committed.len, len);
    }
    try @import("antfly_platform").allocator.checkAllAllocationFailures(allocator, Tail.expectCommitted, .{ checked, descriptor, committed.len, second.len - 1 });

    // A writer predating run-ID checks could emit a checksummed edit whose
    // next file ID aliases a live SST. Keep its sequence and both CRCs valid.
    const collision = try allocator.dupe(u8, second);
    defer allocator.free(collision);
    const payload = collision[24 .. collision.len - 4];
    const body = payload[16 .. payload.len - 4]; // one removed run, no removed paths
    std.mem.writeInt(u64, body[12..20], 4, .little);
    std.mem.writeInt(u32, payload[payload.len - 4 ..][0..4], Crc32.hash(body), .little);
    std.mem.writeInt(u32, collision[collision.len - 4 ..][0..4], Crc32.hash(payload), .little);
    try Tail.write(allocator, storage, segment, committed, &.{collision});
    try std.testing.expectError(error.InvalidManifest, loadWithDiagnostic(allocator, storage, root, descriptor, 1024 * 1024, null, &diagnostic));
    try std.testing.expectEqualStrings("frame_run_metadata", diagnostic.check);

    // A complete frame is authoritative even when it ends at EOF.
    const damaged = try allocator.dupe(u8, second);
    defer allocator.free(damaged);
    for ([_]usize{ 24, damaged.len / 2, damaged.len - 1 }) |offset| {
        damaged[offset] ^= 0x40;
        try Tail.write(allocator, storage, segment, committed, &.{damaged});
        try std.testing.expectError(error.InvalidManifest, loadWithDiagnostic(allocator, storage, root, descriptor, 1024 * 1024, null, &diagnostic));
        try std.testing.expectEqualStrings("frame_payload_checksum", diagnostic.check);
        try std.testing.expectEqual(@as(u64, committed.len), diagnostic.offset);
        damaged[offset] ^= 0x40;
    }
    const zeros: [96]u8 = @splat(0);
    try Tail.write(allocator, storage, segment, committed, &.{&zeros});
    try std.testing.expectError(error.InvalidManifest, loadWithDiagnostic(allocator, storage, root, descriptor, 1024 * 1024, null, &diagnostic));
    try std.testing.expectEqualStrings("frame_header_checksum", diagnostic.check);

    // Committed bytes after a damaged frame make it corruption, not a tail.
    damaged[damaged.len / 2] ^= 0x40;
    const third = try manifest.encodeJournalFrameAlloc(allocator, 3, false, &.{}, &.{}, .{ .next_run_id = 5, .runs = &.{} });
    defer allocator.free(third);
    try Tail.write(allocator, storage, segment, committed, &.{ damaged, third });
    try std.testing.expectError(error.InvalidManifest, loadWithDiagnostic(allocator, storage, root, descriptor, 1024 * 1024, null, &diagnostic));
    try std.testing.expectEqualStrings("frame_payload_checksum", diagnostic.check);
    try std.testing.expectEqual(@as(u64, committed.len), diagnostic.offset);
    // Invalid headers cannot establish the size of an incomplete append.
    var garbage = zeros;
    garbage[3] = 1;
    try Tail.write(allocator, storage, segment, committed, &.{&garbage});
    try std.testing.expectError(error.InvalidManifest, loadWithDiagnostic(allocator, storage, root, descriptor, 1024 * 1024, null, &diagnostic));
    try std.testing.expectEqualStrings("frame_header_checksum", diagnostic.check);
    garbage = zeros;
    garbage[zeros.len - 1] = 1;
    try Tail.write(allocator, storage, segment, committed, &.{&garbage});
    try std.testing.expectError(error.InvalidManifest, loadWithDiagnostic(allocator, storage, root, descriptor, 1024 * 1024, null, &diagnostic));
    // A frame whose checksum holds but whose records do not apply was written
    // wrong; it is reported as such and is not a tail.
    const unknown = try manifest.encodeJournalFrameAlloc(allocator, 2, false, &.{99}, &.{}, .{ .next_run_id = 5, .runs = &.{} });
    defer allocator.free(unknown);
    try Tail.write(allocator, storage, segment, committed, &.{unknown});
    try std.testing.expectError(error.InvalidManifest, loadWithDiagnostic(allocator, storage, root, descriptor, 1024 * 1024, null, &diagnostic));
    try std.testing.expectEqualStrings("frame_removed_runs", diagnostic.check);

    // Once sealed, a segment has no tail to forgive.
    try Tail.write(allocator, storage, segment, committed, &.{damaged});
    try set.rotate(allocator, storage, root, 4, 5, 2);
    try std.testing.expectError(error.InvalidManifest, loadWithDiagnostic(allocator, storage, root, descriptor, 1024 * 1024, null, &diagnostic));
    try std.testing.expectEqualStrings("frame_payload_checksum", diagnostic.check);
    try Tail.write(allocator, storage, segment, committed, &.{&zeros});
    try std.testing.expectError(error.InvalidManifest, loadWithDiagnostic(allocator, storage, root, descriptor, 1024 * 1024, null, &diagnostic));
}

test "streaming manifest replay churn benchmark" {
    if (@import("builtin").mode != .fast) return error.SkipZigTest;
    const allocator = std.heap.smp_allocator;
    const time = @import("antfly_platform").time;
    for ([_]usize{ 64, 256, 1024 }) |edits| {
        var memory = storage_io.MemoryStorage.init(allocator);
        defer memory.deinit();
        const storage = memory.storage();
        const root = "/replay-benchmark";
        const descriptor: set.Descriptor = .{ .checkpoint = 1001, .first_segment = 1001, .sequence = 0 };
        const Source = struct {
            index: usize = 0,
            pub fn runCount(_: *@This()) usize {
                return 1000;
            }
            pub fn obsoleteCount(_: *@This()) usize {
                return 0;
            }
            pub fn nextRun(self: *@This()) ?manifest.RunMeta {
                if (self.index == 1000) return null;
                self.index += 1;
                return .{ .id = self.index, .level = 1, .size_bytes = 1024, .path = "runs/example.tbl", .smallest_namespace_name = "docs", .smallest_key = "key", .largest_namespace_name = "docs", .largest_key = "key", .entry_count = 1 };
            }
            pub fn nextObsolete(_: *@This()) ?manifest.ObsoletePathMeta {
                return null;
            }
        };
        var source: Source = .{};
        const limit = 128 * 1024 * 1024;
        _ = try set.writeCheckpoint(allocator, storage, root, 1001, 0, 1002, &source, limit);
        try set.createSegment(allocator, storage, root, 1001, 1);
        const path = try set.pathAlloc(allocator, root, 1001, .journal);
        defer allocator.free(path);
        {
            const key = try allocator.alloc(u8, 16 * 1024);
            defer allocator.free(key);
            @memset(key, 'k');
            var suffix: std.ArrayListUnmanaged(u8) = .empty;
            defer suffix.deinit(allocator);
            for (0..edits) |i| {
                const frame = try manifest.encodeJournalFrameAlloc(allocator, i + 1, false, &.{}, &.{}, .{ .next_run_id = 1002 + i, .runs = &.{.{ .id = 123, .level = 1, .size_bytes = 1024, .path = "runs/example.tbl", .smallest_namespace_name = "docs", .smallest_key = key, .largest_namespace_name = "docs", .largest_key = key, .entry_count = 1 }} });
                defer allocator.free(frame);
                try suffix.appendSlice(allocator, frame);
            }
            try storage.appendFileAbsolute(allocator, path, suffix.items, true);
        }
        var elapsed: [2][3]u64 = undefined;
        var retained: [2]usize = undefined;
        var allocated: [2]usize = undefined;
        for (0..3) |sample| for (0..2) |turn| {
            const mode = (sample + turn) % 2;
            var tracker = std.testing.FailingAllocator.init(allocator, .{});
            const tracked = tracker.allocator();
            const started = time.monotonicNs();
            if (mode == 0) {
                const loaded = try set.load(tracked, storage, root, descriptor, limit);
                var decoded = manifest.decodeBorrowedOwnedAlloc(tracked, loaded.bytes) catch |err| {
                    tracked.free(loaded.bytes);
                    return err;
                };
                elapsed[mode][sample] = time.monotonicNs() - started;
                retained[mode] = tracker.allocated_bytes - tracker.freed_bytes;
                allocated[mode] = tracker.allocated_bytes;
                try std.testing.expectEqual(@as(usize, 1000), decoded.runs.len);
                decoded.deinit(tracked);
            } else {
                var decoded = try load(tracked, storage, root, descriptor, limit);
                elapsed[mode][sample] = time.monotonicNs() - started;
                retained[mode] = tracker.allocated_bytes - tracker.freed_bytes;
                allocated[mode] = tracker.allocated_bytes;
                try std.testing.expectEqual(@as(u32, 1000), decoded.runs.count());
                decoded.deinit(tracked);
            }
            try std.testing.expectEqual(tracker.allocated_bytes, tracker.freed_bytes);
        };
        std.debug.print("\nLSM replay edits={d} buffered_ns={any} streaming_ns={any} buffered_retained_bytes={d} streaming_retained_bytes={d} buffered_allocated_bytes={d} streaming_allocated_bytes={d}\n", .{ edits, elapsed[0], elapsed[1], retained[0], retained[1], allocated[0], allocated[1] });
    }
}

test "protected live manifest edits authenticate scope sequence extents and pages during streaming replay" {
    const a = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/protected-edits";
    try storage.createDirPath(root);
    const descriptor = set.Descriptor{ .checkpoint = 4, .first_segment = 4, .sequence = 0 };
    var key = Protection.initForDirectory(std.testing.io, &@splat(4), @splat(9));
    defer key.deinit();
    const empty = try manifest.encodeJournalFrameAlloc(a, 0, true, &.{}, &.{}, .{ .next_run_id = 5, .runs = &.{} });
    defer a.free(empty);
    const checkpoint = try set.pathAlloc(a, root, 4, .checkpoint);
    defer a.free(checkpoint);
    _ = try set.writeEncodedCheckpoint(a, storage, checkpoint, 4, 0, empty, &key);
    try set.createSegmentScoped(a, storage, root, 4, 1, &key);

    const private_key = try a.alloc(u8, 2 * edit_cipher.page_len + 17);
    defer a.free(private_key);
    @memset(private_key, 'q');
    const encoded = try manifest.encodeJournalFrameAlloc(a, 1, false, &.{}, &.{}, .{
        .next_run_id = 6,
        .runs = &.{.{ .id = 5, .level = 1, .size_bytes = 100, .path = "runs/5.tbl", .smallest_namespace_name = "docs", .smallest_key = private_key, .largest_namespace_name = "docs", .largest_key = "zz", .entry_count = 2 }},
    });
    defer a.free(encoded);
    const sealed = try edit_cipher.sealAlloc(a, &key, 4, 1, encoded);
    defer a.free(sealed);
    try std.testing.expect(std.mem.indexOf(u8, sealed, private_key[0..64]) == null);
    try std.testing.expectEqual(try edit_cipher.sealedSize(encoded.len), sealed.len);
    const retry = try edit_cipher.sealAlloc(a, &key, 4, 1, encoded);
    defer a.free(retry);
    try std.testing.expect(!std.mem.eql(u8, retry, sealed));
    var sibling = Protection.initForDirectory(std.testing.io, &@splat(4), @splat(10));
    defer sibling.deinit();
    try std.testing.expectError(error.AuthenticationFailed, edit_cipher.openHeader(&sibling, 4, 1, sealed, sealed.len));
    try std.testing.expectError(error.AuthenticationFailed, edit_cipher.openHeader(&key, 7, 1, sealed, sealed.len));
    try std.testing.expectError(error.AuthenticationFailed, edit_cipher.openHeader(&key, 4, 2, sealed, sealed.len));
    try std.testing.expectError(error.FileTooBig, edit_cipher.openHeader(&key, 4, 1, sealed, sealed.len - 1));

    const limit = 1 << 20;
    const segment = try set.pathAlloc(a, root, 4, .journal);
    defer a.free(segment);
    const header = try storage.readFileAlloc(a, segment, 256);
    defer a.free(header);
    try storage.appendFileAbsolute(a, segment, sealed, true);
    {
        // Catch any attempt to read a whole edit or a whole journal on replay.
        const Checked = struct {
            fn range(ptr: *anyopaque, path: []const u8, offset: u64, out: []u8) !void {
                if (out.len > 64 * 1024 + edit_cipher.tag_len) return error.UnboundedManifestRead;
                const backing: *storage_io.MemoryStorage = @ptrCast(@alignCast(ptr));
                try backing.storage().readFileRangeInto(std.testing.allocator, path, offset, out);
            }
        };
        var table = storage.vtable.*;
        table.read_file_range_into = Checked.range;
        const checked: storage_io.Storage = .{ .ptr = storage.ptr, .vtable = &table };
        var catalog = try loadScoped(a, checked, root, descriptor, limit, &key);
        defer catalog.deinit(a);
        try std.testing.expectEqualSlices(u8, private_key, catalog.runs.get(5).?.smallest_key);
        try std.testing.expectEqual(@as(u64, 2), catalog.next_sequence);
        try std.testing.expectEqual(try storage.fileSize(checkpoint) + try storage.fileSize(segment), catalog.recovery.?.valid_bytes);
    }

    for ([_]usize{ 8, edit_cipher.header_len - 1, edit_cipher.header_len, edit_cipher.header_len + edit_cipher.page_len + edit_cipher.tag_len, sealed.len - 1 }) |index| {
        try storage.writeFileAbsolute(segment, header);
        sealed[index] ^= 1;
        // A complete altered header is rejected even when there is no body.
        const end = if (index < edit_cipher.header_len) edit_cipher.header_len else sealed.len;
        try storage.appendFileAbsolute(a, segment, sealed[0..end], true);
        try std.testing.expectError(error.AuthenticationFailed, loadScoped(a, storage, root, descriptor, limit, &key));
        sealed[index] ^= 1;
    }
    // A second valid edit at the wrong sequence cannot be adopted.
    try storage.writeFileAbsolute(segment, header);
    try storage.appendFileAbsolute(a, segment, sealed, true);
    try storage.appendFileAbsolute(a, segment, sealed, true);
    try std.testing.expectError(error.AuthenticationFailed, loadScoped(a, storage, root, descriptor, limit, &key));

    for ([_]usize{ 3, edit_cipher.header_len - 1, edit_cipher.header_len, sealed.len - 1 }) |cut| {
        try storage.writeFileAbsolute(segment, header);
        try storage.appendFileAbsolute(a, segment, sealed[0..cut], true);
        var torn = try loadScoped(a, storage, root, descriptor, limit, &key);
        defer torn.deinit(a);
        try std.testing.expectEqual(@as(u64, 1), torn.next_sequence);
        try std.testing.expectEqual(@as(u64, header.len), torn.recovery.?.valid_active_size);
        try std.testing.expectEqual(@as(u64, cut), torn.recovery.?.torn_tail_bytes);
    }
    try set.rotateScoped(a, storage, root, 4, 7, 1, &key);
    try std.testing.expectError(error.InvalidManifest, loadScoped(a, storage, root, descriptor, limit, &key));
}
