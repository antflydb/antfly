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

//! Durable checkpoint/segment namespace. A sealed segment's NEXT link is
//! published before its successor can acknowledge an edit. Both the old and
//! new checkpoint therefore reach the same advancing suffix during rollover.
const std = @import("std");
const storage_io = @import("storage_io.zig");
const manifest = @import("../lsm/manifest.zig");
const checkpoint_cipher = @import("manifest_checkpoint_cipher.zig");
const edit_cipher = @import("manifest_edit_cipher.zig");
const sealed_manifest = @import("wal_checkpoint.zig");
const Protection = @import("wal_cipher.zig").Protection;
const Crc32 = @import("antfly_hash").Crc32;
const Allocator = std.mem.Allocator;
const Storage = storage_io.Storage;

pub const magic = "ALSMSET1";
pub const protected_magic = "AFDMSET1";
const protected_segment_magic = "AFDMSEG1";
const protected_link_magic = "AFDMNXT1";
const mac_len = 32;

pub fn directoryScope(protection: ?*const Protection) ?*const Protection {
    if (protection) |scope| if (scope.runs != null) return scope;
    return null;
}

pub fn segmentHeaderLen(scope: ?*const Protection) usize {
    return if (directoryScope(scope) != null) 24 + mac_len else header_len;
}

pub fn descriptorLen(scope: ?*const Protection) usize {
    return if (directoryScope(scope) != null) 32 + mac_len else 36;
}

pub fn isDescriptor(raw: []const u8) bool {
    return std.mem.startsWith(u8, raw, magic) or std.mem.startsWith(u8, raw, protected_magic);
}

fn controlMac(scope: *const Protection, payload: []const u8) [mac_len]u8 {
    var key = scope.manifestKey("antfly/directory/manifest/control-key/v1");
    defer std.crypto.secureZero(u8, &key);
    var tag: [mac_len]u8 = undefined;
    std.crypto.auth.hmac.sha2.HmacSha256.create(&tag, payload, &key);
    return tag;
}

fn verifyControl(scope: *const Protection, raw: []const u8, comptime expected_magic: *const [8]u8, comptime data_len: usize) !void {
    if (raw.len != data_len + mac_len or !std.mem.eql(u8, raw[0..8], expected_magic)) return error.InvalidManifest;
    if (!std.crypto.timing_safe.eql([mac_len]u8, raw[data_len..][0..mac_len].*, controlMac(scope, raw[0..data_len]))) return error.AuthenticationFailed;
}

const segment_magic = "ALSMSEG1";
const link_magic = "ALSMNXT1";
pub const header_len = 28;
pub const max_segments = 64;
pub const max_sealed_manifest_bytes = sealed_manifest.max_manifest_bytes;

/// Location of the last check attempted. Keep paths and record contents out
/// of the error identity sent to remote clients.
pub const Diagnostic = struct {
    file: ?Kind = null,
    id: u64 = 0,
    checkpoint: u64 = 0,
    offset: u64 = 0,
    check: []const u8 = "read_descriptor",

    pub fn format(self: Diagnostic, writer: *std.Io.Writer) !void {
        try writer.writeAll("file=");
        if (self.file) |kind| {
            try writer.print("manifest-{d}.{s}", .{ self.id, @tagName(kind) });
        } else try writer.writeAll("manifest.bin");
        try writer.print(" checkpoint={d} offset={d} check={s}", .{ self.checkpoint, self.offset, self.check });
    }
};

pub const Descriptor = struct {
    checkpoint: u64,
    first_segment: u64,
    sequence: u64,

    pub fn encode(self: @This()) [36]u8 {
        var bytes: [36]u8 = undefined;
        @memcpy(bytes[0..8], magic);
        std.mem.writeInt(u64, bytes[8..16], self.checkpoint, .little);
        std.mem.writeInt(u64, bytes[16..24], self.first_segment, .little);
        std.mem.writeInt(u64, bytes[24..32], self.sequence, .little);
        std.mem.writeInt(u32, bytes[32..36], Crc32.hash(bytes[0..32]), .little);
        return bytes;
    }

    pub fn decode(raw: []const u8) !@This() {
        var diagnostic: Diagnostic = .{};
        return decodeWithDiagnostic(raw, &diagnostic);
    }

    pub fn decodeWithDiagnostic(raw: []const u8, diagnostic: *Diagnostic) !@This() {
        diagnostic.* = .{ .check = "descriptor_header" };
        if (raw.len != 36 or !std.mem.eql(u8, raw[0..8], magic)) return error.InvalidManifest;
        diagnostic.check = "descriptor_checksum";
        if (Crc32.hash(raw[0..32]) != std.mem.readInt(u32, raw[32..36], .little)) return error.InvalidManifest;
        diagnostic.check = "descriptor_ids";
        const out = Descriptor{
            .checkpoint = std.mem.readInt(u64, raw[8..16], .little),
            .first_segment = std.mem.readInt(u64, raw[16..24], .little),
            .sequence = std.mem.readInt(u64, raw[24..32], .little),
        };
        if (out.checkpoint == 0 or out.first_segment == 0) return error.InvalidManifest;
        return out;
    }
};

pub fn decodeDescriptor(raw: []const u8, protection: ?*const Protection) !Descriptor {
    if (directoryScope(protection)) |scope| {
        if (std.mem.startsWith(u8, raw, magic)) return error.LsmManifestMigrationRequired;
        try verifyControl(scope, raw, protected_magic, 32);
        const descriptor = Descriptor{
            .checkpoint = std.mem.readInt(u64, raw[8..16], .little),
            .first_segment = std.mem.readInt(u64, raw[16..24], .little),
            .sequence = std.mem.readInt(u64, raw[24..32], .little),
        };
        if (descriptor.checkpoint == 0 or descriptor.first_segment == 0) return error.InvalidManifest;
        return descriptor;
    }
    if (std.mem.startsWith(u8, raw, protected_magic)) return error.LsmWalKeyRequired;
    return Descriptor.decode(raw);
}

pub const Kind = enum { checkpoint, journal, next };

pub fn identify(path: []const u8) ?struct { id: u64, kind: Kind } {
    const name = std.fs.path.basename(path);
    if (!std.mem.startsWith(u8, name, "manifest-")) return null;
    const dot = std.mem.lastIndexOfScalar(u8, name, '.') orelse return null;
    if (dot <= 9) return null;
    const id = std.fmt.parseInt(u64, name[9..dot], 10) catch return null;
    const kind = std.meta.stringToEnum(Kind, name[dot + 1 ..]) orelse return null;
    return .{ .id = id, .kind = kind };
}

pub fn pathAlloc(allocator: Allocator, root: []const u8, id: u64, kind: Kind) ![]u8 {
    return std.fmt.allocPrint(allocator, "{s}/manifest-{d}.{s}", .{ root, id, @tagName(kind) });
}

/// Only atomic-writer siblings of owned manifest names are inventory garbage.
/// Callers must hold the native writer lease with no publication in flight.
pub fn isTemporaryFile(name: []const u8) bool {
    const marker = std.mem.lastIndexOf(u8, name, ".tmp-") orelse return false;
    const nonce = name[marker + 5 ..];
    if (nonce.len == 0) return false;
    for (nonce) |byte| if (!std.ascii.isDigit(byte)) return false;
    _ = std.fmt.parseUnsigned(u64, nonce, 10) catch return false;
    const target = name[0..marker];
    return std.mem.eql(u8, target, "manifest.bin") or identify(target) != null;
}

fn header(tag: *const [8]u8, id: u64, value: u64) [header_len]u8 {
    var out: [header_len]u8 = undefined;
    @memcpy(out[0..8], tag);
    std.mem.writeInt(u64, out[8..16], id, .little);
    std.mem.writeInt(u64, out[16..24], value, .little);
    std.mem.writeInt(u32, out[24..28], Crc32.hash(out[0..24]), .little);
    return out;
}

fn parseHeader(raw: []const u8, tag: *const [8]u8, id: u64) !u64 {
    if (raw.len < header_len or !std.mem.eql(u8, raw[0..8], tag) or std.mem.readInt(u64, raw[8..16], .little) != id or Crc32.hash(raw[0..24]) != std.mem.readInt(u32, raw[24..28], .little)) return error.InvalidManifest;
    return std.mem.readInt(u64, raw[16..24], .little);
}

pub fn nextSegment(allocator: Allocator, storage: Storage, root: []const u8, id: u64) !?u64 {
    return nextSegmentScoped(allocator, storage, root, id, null);
}

pub fn nextSegmentScoped(allocator: Allocator, storage: Storage, root: []const u8, id: u64, scope: ?*const Protection) !?u64 {
    const path = try pathAlloc(allocator, root, id, .next);
    defer allocator.free(path);
    const len = segmentHeaderLen(scope);
    const raw = storage.readFileAlloc(allocator, path, len + 1) catch |err| switch (err) {
        error.FileNotFound => return null,
        // A link has exactly one fixed-size header. The storage drivers
        // signal an oversized read differently, but both mean a bad link.
        error.StreamTooLong, error.FileTooBig => return error.InvalidManifest,
        else => return err,
    };
    defer allocator.free(raw);
    if (raw.len != len) return error.InvalidManifest;
    const next = try decodeHeader(raw, link_magic, protected_link_magic, id, scope);
    if (next <= id) return error.InvalidManifest;
    return next;
}

fn decodeHeader(raw: []const u8, comptime plain_magic: *const [8]u8, comptime keyed_magic: *const [8]u8, id: u64, protection: ?*const Protection) !u64 {
    if (directoryScope(protection)) |scope| {
        try verifyControl(scope, raw, keyed_magic, 24);
        if (std.mem.readInt(u64, raw[8..16], .little) != id) return error.InvalidManifest;
        return std.mem.readInt(u64, raw[16..24], .little);
    }
    return parseHeader(raw, plain_magic, id);
}

pub fn readSegmentHeader(allocator: Allocator, storage: Storage, path: []const u8, id: u64, expected_sequence: u64, scope: ?*const Protection) !usize {
    var bytes: [24 + mac_len]u8 = undefined;
    const raw = bytes[0..segmentHeaderLen(scope)];
    try storage.readFileRangeInto(allocator, path, 0, raw);
    if (try decodeHeader(raw, segment_magic, protected_segment_magic, id, scope) != expected_sequence) return error.InvalidManifest;
    return raw.len;
}

pub const CipherVerification = struct {
    sha256: [32]u8,
    aes256_gcm_frames: u64 = 0,
};

/// Authenticate one retained journal segment in its actual sequence order.
/// A complete retirement scan rejects a torn tail even if recovery can
/// otherwise ignore it. The scratch buffer holds one page and its tag.
pub fn verifyJournalCiphertext(input: *std.Io.Reader, size: u64, scope: *const Protection, id: u64, expected_sequence: ?u64) !CipherVerification {
    if (id == 0) return error.InvalidArgument;
    if (scope.runs == null) return error.LsmProtectionModeMismatch;
    var segment_header: [24 + mac_len]u8 = undefined;
    if (size < segment_header.len) return error.InvalidManifest;
    try input.readSliceAll(&segment_header);
    const first_sequence = try decodeHeader(&segment_header, segment_magic, protected_segment_magic, id, scope);
    if (expected_sequence) |expected| if (first_sequence != expected) return error.InvalidManifest;
    var digest = std.crypto.hash.sha2.Sha256.init(.{});
    digest.update(&segment_header);
    var result: CipherVerification = .{ .sha256 = undefined };
    var page_buffer: [edit_cipher.page_len + edit_cipher.tag_len]u8 = undefined;
    var remaining = size - segment_header.len;
    var sequence = first_sequence;
    while (remaining > 0) {
        var edit_header: [edit_cipher.header_len]u8 = undefined;
        if (remaining < edit_header.len) return error.InvalidManifest;
        try input.readSliceAll(&edit_header);
        digest.update(&edit_header);
        var frame = (try edit_cipher.openHeader(scope, id, sequence, &edit_header, std.math.maxInt(usize))) orelse return error.InvalidManifest;
        defer frame.deinit();
        if (frame.wire_len > remaining) return error.InvalidManifest;
        var plain_left = frame.length;
        var page: u64 = 0;
        while (plain_left != 0) : (page += 1) {
            const n = @min(plain_left, edit_cipher.page_len);
            const wire = page_buffer[0 .. n + edit_cipher.tag_len];
            try input.readSliceAll(wire);
            digest.update(wire);
            try frame.openPage(page, wire[0..n], wire[n..][0..edit_cipher.tag_len].*);
            std.crypto.secureZero(u8, wire[0..n]);
            plain_left -= n;
        }
        switch (frame.suite) {
            .aes_256_gcm => result.aes256_gcm_frames += 1,
        }
        remaining -= frame.wire_len;
        sequence = std.math.add(u64, sequence, 1) catch return error.InvalidManifest;
    }
    var trailing: [1]u8 = undefined;
    if (try input.readSliceShort(&trailing) != 0) return error.SourceFileChanged;
    result.sha256 = digest.finalResult();
    return result;
}

pub fn verifyCheckpointCiphertext(allocator: Allocator, source: @import("../../segment_source.zig").Source, scope: *const Protection, id: u64, sequence: u64) !CipherVerification {
    const scan = try allocator.alloc(u8, @import("run_cipher.zig").batch_bytes);
    defer allocator.free(scan);
    const verified = try checkpoint_cipher.verifyCiphertext(source, scope, id, sequence, scan);
    return .{
        .sha256 = verified.sha256,
        .aes256_gcm_frames = @intFromBool(verified.suite == .aes_256_gcm),
    };
}

pub fn verifyRetainedLink(raw: []const u8, scope: *const Protection, id: u64) !void {
    if (scope.runs == null) return error.LsmProtectionModeMismatch;
    if (id == 0 or try decodeHeader(raw, link_magic, protected_link_magic, id, scope) <= id) return error.InvalidManifest;
}

pub fn verifySealedManifestCipher(allocator: Allocator, scope: *const Protection, bytes: []const u8) !@import("wal_cipher.zig").Suite {
    // The checkpoint reader enforces the exact encoding for managed and
    // parent-derived directory scopes. Never admit an unprotected scope.
    if ((!scope.managed and scope.runs == null) or bytes.len > max_sealed_manifest_bytes) return error.InvalidManifest;
    const plain = try sealed_manifest.open(allocator, scope, bytes);
    defer {
        std.crypto.secureZero(u8, plain);
        allocator.free(plain);
    }
    if (!std.mem.startsWith(u8, plain, manifest.magic)) return error.InvalidManifest;
    return .aes256_gcm;
}

fn writeHeader(allocator: Allocator, storage: Storage, path: []const u8, comptime plain_magic: *const [8]u8, comptime keyed_magic: *const [8]u8, id: u64, sequence: u64, protection: ?*const Protection) !void {
    if (directoryScope(protection)) |scope| {
        var raw: [24 + mac_len]u8 = undefined;
        @memcpy(raw[0..8], keyed_magic);
        std.mem.writeInt(u64, raw[8..16], id, .little);
        std.mem.writeInt(u64, raw[16..24], sequence, .little);
        raw[24..].* = controlMac(scope, raw[0..24]);
        return replace(allocator, storage, path, &raw);
    }
    return replace(allocator, storage, path, &header(plain_magic, id, sequence));
}

pub fn replace(allocator: Allocator, storage: Storage, path: []const u8, bytes: []const u8) !void {
    var sink = try storage.beginAtomicWrite(allocator, path);
    var owned = true;
    errdefer if (owned) sink.abort();
    try sink.appendSlice(bytes);
    owned = false;
    try sink.finish();
}

pub fn createSegment(allocator: Allocator, storage: Storage, root: []const u8, id: u64, first_sequence: u64) !void {
    return createSegmentScoped(allocator, storage, root, id, first_sequence, null);
}

pub fn createSegmentScoped(allocator: Allocator, storage: Storage, root: []const u8, id: u64, first_sequence: u64, protection: ?*const Protection) !void {
    const path = try pathAlloc(allocator, root, id, .journal);
    defer allocator.free(path);
    try writeHeader(allocator, storage, path, segment_magic, protected_segment_magic, id, first_sequence, protection);
}

/// The caller serializes this handoff with appends. A failed or ambiguous
/// handoff must fence further appends until recovery or a new set publication.
pub fn rotate(allocator: Allocator, storage: Storage, root: []const u8, previous: u64, next: u64, first_sequence: u64) !void {
    return rotateScoped(allocator, storage, root, previous, next, first_sequence, null);
}

pub fn rotateScoped(allocator: Allocator, storage: Storage, root: []const u8, previous: u64, next: u64, first_sequence: u64, protection: ?*const Protection) !void {
    if (next <= previous) return error.InvalidManifest;
    try createSegmentScoped(allocator, storage, root, next, first_sequence, protection);
    const path = try pathAlloc(allocator, root, previous, .next);
    defer allocator.free(path);
    try writeHeader(allocator, storage, path, link_magic, protected_link_magic, previous, next, protection);
}

pub fn publish(allocator: Allocator, storage: Storage, root: []const u8, descriptor: Descriptor) !void {
    return publishScoped(allocator, storage, root, descriptor, null);
}

pub fn publishScoped(allocator: Allocator, storage: Storage, root: []const u8, descriptor: Descriptor, protection: ?*const Protection) !void {
    const path = try std.fs.path.join(allocator, &.{ root, "manifest.bin" });
    defer allocator.free(path);
    if (directoryScope(protection)) |scope| {
        var raw: [32 + mac_len]u8 = undefined;
        @memcpy(raw[0..8], protected_magic);
        std.mem.writeInt(u64, raw[8..16], descriptor.checkpoint, .little);
        std.mem.writeInt(u64, raw[16..24], descriptor.first_segment, .little);
        std.mem.writeInt(u64, raw[24..32], descriptor.sequence, .little);
        raw[32..].* = controlMac(scope, raw[0..32]);
        return replace(allocator, storage, path, &raw);
    }
    try replace(allocator, storage, path, &descriptor.encode());
}

/// One pass over pinned metadata, with fixed scratch independent of SST count
/// or key length. The framing header is patched before the atomic sink finishes.
pub fn writeCheckpoint(allocator: Allocator, storage: Storage, root: []const u8, id: u64, sequence: u64, next_run_id: u64, source: anytype, limit: usize) !usize {
    return writeCheckpointScoped(allocator, storage, root, id, sequence, next_run_id, source, limit, null);
}

pub fn writeCheckpointScoped(allocator: Allocator, storage: Storage, root: []const u8, id: u64, sequence: u64, next_run_id: u64, source: anytype, limit: usize, scope: ?*const Protection) !usize {
    const logical_limit = if (scope != null) try checkpoint_cipher.logicalLimit(limit) else limit;
    const path = try pathAlloc(allocator, root, id, .checkpoint);
    defer allocator.free(path);
    var sink = try storage.beginAtomicWrite(allocator, path);
    var owned = true;
    errdefer if (owned) sink.abort();
    const encryption = if (scope) |key| blk: {
        const cipher = try allocator.create(checkpoint_cipher.Writer);
        errdefer allocator.destroy(cipher);
        try cipher.init(&sink, key, id, sequence);
        break :blk cipher;
    } else null;
    defer if (encryption) |cipher| {
        cipher.deinit();
        allocator.destroy(cipher);
    };
    const buffer = try allocator.alloc(u8, 64 * 1024);
    defer allocator.free(buffer);
    defer if (encryption != null) std.crypto.secureZero(u8, buffer);
    const Writer = struct {
        sink: *storage_io.AtomicWriteSink,
        encryption: ?*checkpoint_cipher.Writer,
        buffer: []u8,
        used: usize = 0,
        total: usize = 0,
        limit: usize,
        inner: Crc32 = Crc32.init(),
        outer: Crc32 = Crc32.init(),

        fn append(self: *@This(), bytes: []const u8) !void {
            if (bytes.len > self.limit -| self.total) return error.FileTooBig;
            self.total += bytes.len;
            var remaining = bytes;
            while (remaining.len != 0) {
                const len = @min(remaining.len, self.buffer.len - self.used);
                @memcpy(self.buffer[self.used..][0..len], remaining[0..len]);
                self.used += len;
                remaining = remaining[len..];
                if (self.used == self.buffer.len) try self.flush();
            }
        }
        fn flush(self: *@This()) !void {
            if (self.encryption) |cipher| {
                try cipher.append(self.buffer[0..self.used]);
            } else try self.sink.appendSlice(self.buffer[0..self.used]);
            self.used = 0;
        }
        fn body(self: *@This(), bytes: []const u8) !void {
            self.outer.update(bytes);
            try self.append(bytes);
        }
        fn logical(self: *@This(), bytes: []const u8) !void {
            self.inner.update(bytes);
            try self.body(bytes);
        }
    };
    var writer = Writer{ .sink = &sink, .encryption = encryption, .buffer = buffer, .limit = logical_limit };
    if (encryption != null) {
        writer.total = checkpoint_cipher.header_len;
    } else try writer.append(&(@as([32]u8, @splat(0))));
    try writer.body(&(@as([8]u8, @splat(0))));
    var inner_header: [28]u8 = undefined;
    @memcpy(inner_header[0..8], manifest.magic);
    std.mem.writeInt(u32, inner_header[8..12], manifest.version, .little);
    std.mem.writeInt(u64, inner_header[12..20], next_run_id, .little);
    std.mem.writeInt(u32, inner_header[20..24], @intCast(source.runCount()), .little);
    std.mem.writeInt(u32, inner_header[24..28], @intCast(source.obsoleteCount()), .little);
    try writer.logical(&inner_header);
    var runs: usize = 0;
    while (source.nextRun()) |run| {
        try run.validateForJournal(next_run_id);
        runs += 1;
        try writer.logical(&manifest.runHeader(run));
        try writer.logical(run.path);
        if (run.smallest_namespace_name) |name| try writer.logical(name);
        try writer.logical(run.smallest_key);
        if (run.largest_namespace_name) |name| try writer.logical(name);
        try writer.logical(run.largest_key);
    }
    var paths: usize = 0;
    while (source.nextObsolete()) |obsolete| {
        if (obsolete.path.len == 0) return error.InvalidManifest;
        paths += 1;
        var path_header: [12]u8 = undefined;
        std.mem.writeInt(u64, path_header[0..8], obsolete.delete_after_ns, .little);
        std.mem.writeInt(u32, path_header[8..12], @intCast(obsolete.path.len), .little);
        try writer.logical(&path_header);
        try writer.logical(obsolete.path);
    }
    if (runs != source.runCount() or paths != source.obsoleteCount()) return error.InvalidManifest;
    var checksum: [4]u8 = undefined;
    std.mem.writeInt(u32, &checksum, writer.inner.final(), .little);
    try writer.body(&checksum);
    const body_len = writer.total - 32;
    std.mem.writeInt(u32, &checksum, writer.outer.final(), .little);
    try writer.append(&checksum);
    try writer.flush();
    var frame_header: [32]u8 = undefined;
    @memcpy(frame_header[0..8], manifest.journal_magic);
    std.mem.writeInt(u64, frame_header[8..16], body_len, .little);
    std.mem.writeInt(u64, frame_header[16..24], sequence, .little);
    std.mem.writeInt(u32, frame_header[24..28], 1, .little);
    std.mem.writeInt(u32, frame_header[28..32], Crc32.hash(frame_header[8..28]), .little);
    if (encryption) |cipher| {
        try cipher.finish(&frame_header);
    } else try sink.writeAt(0, &frame_header);
    const physical = sink.len();
    owned = false;
    try sink.finish();
    return physical;
}

pub fn writeEncodedCheckpoint(allocator: Allocator, storage: Storage, path: []const u8, id: u64, sequence: u64, encoded: []const u8, scope: ?*const Protection) !usize {
    const key = scope orelse {
        try replace(allocator, storage, path, encoded);
        return encoded.len;
    };
    if (encoded.len < checkpoint_cipher.header_len) return error.InvalidManifest;
    var sink = try storage.beginAtomicWrite(allocator, path);
    var owned = true;
    errdefer if (owned) sink.abort();
    const cipher = try allocator.create(checkpoint_cipher.Writer);
    defer allocator.destroy(cipher);
    try cipher.init(&sink, key, id, sequence);
    defer cipher.deinit();
    try cipher.append(encoded[checkpoint_cipher.header_len..]);
    try cipher.finish(encoded[0..checkpoint_cipher.header_len]);
    const physical = sink.len();
    owned = false;
    try sink.finish();
    return physical;
}

pub const Loaded = struct {
    bytes: []u8,
    descriptor: Descriptor,
    active_segment: u64,
    segments: usize,
};

/// Reconstructs the codec stream before mounting any SST. An incomplete frame
/// is permitted only in the last, unsealed segment. All links and sequence
/// boundaries are validated; orphan files are never adopted by listing.
pub fn load(allocator: Allocator, storage: Storage, root: []const u8, descriptor: Descriptor, limit: usize) !Loaded {
    const checkpoint_path = try pathAlloc(allocator, root, descriptor.checkpoint, .checkpoint);
    defer allocator.free(checkpoint_path);
    const checkpoint = try storage.readFileAlloc(allocator, checkpoint_path, limit +| 1);
    defer allocator.free(checkpoint);
    if (checkpoint.len > limit) return error.FileTooBig;
    var bytes: std.ArrayListUnmanaged(u8) = .empty;
    errdefer bytes.deinit(allocator);
    try bytes.appendSlice(allocator, checkpoint);
    if (checkpoint.len < 36 or !std.mem.startsWith(u8, checkpoint, manifest.journal_magic) or std.mem.readInt(u64, checkpoint[16..24], .little) != descriptor.sequence or std.mem.readInt(u32, checkpoint[24..28], .little) != 1 or Crc32.hash(checkpoint[8..28]) != std.mem.readInt(u32, checkpoint[28..32], .little)) return error.InvalidManifest;
    if (std.mem.readInt(u64, checkpoint[8..16], .little) != checkpoint.len - 36 or Crc32.hash(checkpoint[32 .. checkpoint.len - 4]) != std.mem.readInt(u32, checkpoint[checkpoint.len - 4 ..][0..4], .little)) return error.InvalidManifest;
    var expected = std.math.add(u64, descriptor.sequence, 1) catch return error.InvalidManifest;
    var id = descriptor.first_segment;
    var count: usize = 0;
    while (count < max_segments) {
        count += 1;
        const path = try pathAlloc(allocator, root, id, .journal);
        defer allocator.free(path);
        const link_path = try pathAlloc(allocator, root, id, .next);
        defer allocator.free(link_path);
        const link = storage.readFileAlloc(allocator, link_path, header_len + 1) catch |err| switch (err) {
            error.FileNotFound => null,
            else => return err,
        };
        defer if (link) |owned| allocator.free(owned);
        // Read NEXT first: once it exists this segment is immutable. Reading
        // the bytes first could pair an in-progress append with a later seal.
        const raw = try storage.readFileAlloc(allocator, path, (limit -| bytes.items.len) +| (header_len + 1));
        defer allocator.free(raw);
        if (try parseHeader(raw, segment_magic, id) != expected) return error.InvalidManifest;
        var offset: usize = header_len;
        while (offset < raw.len) {
            if (raw.len - offset < 24) break;
            const frame = raw[offset..];
            if (Crc32.hash(frame[0..20]) != std.mem.readInt(u32, frame[20..24], .little) or std.mem.readInt(u64, frame[8..16], .little) != expected or std.mem.readInt(u32, frame[16..20], .little) != 0) return error.InvalidManifest;
            const len = std.mem.readInt(u64, frame[0..8], .little);
            if (len > std.math.maxInt(u32)) return error.InvalidManifest;
            if (len > frame.len - 24 or frame.len - 24 - @as(usize, @intCast(len)) < 4) break;
            offset += 28 + @as(usize, @intCast(len));
            expected = std.math.add(u64, expected, 1) catch return error.InvalidManifest;
        }
        if (link != null and offset != raw.len) return error.InvalidManifest;
        if (raw.len - header_len > limit -| bytes.items.len) return error.FileTooBig;
        try bytes.appendSlice(allocator, raw[header_len..]);
        if (link) |next_link| {
            if (next_link.len != header_len) return error.InvalidManifest;
            const next = try parseHeader(next_link, link_magic, id);
            if (next <= id) return error.InvalidManifest;
            id = next;
        } else return .{ .bytes = try bytes.toOwnedSlice(allocator), .descriptor = descriptor, .active_segment = id, .segments = count };
    }
    return error.ManifestJournalBacklogExceeded;
}

test "lsm publication snapshot rejects unreplayable records before replacing a checkpoint or appending an edit" {
    const allocator = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(allocator);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/publication";
    try storage.createDirPath(root);
    const path = try pathAlloc(allocator, root, 1, .checkpoint);
    defer allocator.free(path);
    const base = try manifest.encodeJournalFrameAlloc(allocator, 0, true, &.{}, &.{}, .{ .next_run_id = 3, .runs = &.{} });
    defer allocator.free(base);
    try replace(allocator, storage, path, base);
    const Source = struct {
        run: ?manifest.RunMeta,
        pub fn runCount(_: *@This()) usize {
            return 1;
        }
        pub fn obsoleteCount(_: *@This()) usize {
            return 0;
        }
        pub fn nextRun(self: *@This()) ?manifest.RunMeta {
            defer self.run = null;
            return self.run;
        }
        pub fn nextObsolete(_: *@This()) ?manifest.ObsoletePathMeta {
            return null;
        }
    };
    for (0..6) |i| {
        var run = manifest.RunMeta{ .id = 2, .level = 0, .size_bytes = 1, .path = "runs/2.tbl", .smallest_namespace_name = null, .smallest_key = "a", .largest_namespace_name = null, .largest_key = "z", .entry_count = 1 };
        switch (i) {
            0 => run.id = 0,
            1 => run.visibility_id = 3,
            2 => run.tombstone_count = 2,
            3 => run.id = 3,
            4 => {
                run.id = 4;
                run.visibility_id = 1;
            },
            else => run.path = "",
        }
        var source = Source{ .run = run };
        try std.testing.expectError(error.InvalidManifest, writeCheckpoint(allocator, storage, root, 1, 0, 3, &source, 4096));
        try std.testing.expectError(error.InvalidManifest, manifest.encodeJournalFrameAlloc(allocator, 1, false, &.{}, &.{}, .{ .next_run_id = 3, .runs = &.{run} }));
    }
    const intact = try storage.readFileAlloc(allocator, path, 4096);
    defer allocator.free(intact);
    try std.testing.expectEqualSlices(u8, base, intact);
}

test "manifest set checkpoint handoff preserves the advancing suffix from either descriptor" {
    const allocator = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(allocator);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/manifest-set";
    try storage.createDirPath(root);
    const old = Descriptor{ .checkpoint = 1, .first_segment = 1, .sequence = 0 };
    const base = try manifest.encodeJournalFrameAlloc(allocator, 0, true, &.{}, &.{}, .{ .next_run_id = 2, .runs = &.{} });
    defer allocator.free(base);
    const path = try pathAlloc(allocator, root, 1, .checkpoint);
    defer allocator.free(path);
    try replace(allocator, storage, path, base);
    try createSegment(allocator, storage, root, 1, 1);
    try publish(allocator, storage, root, old);
    const first_edit = try manifest.encodeJournalFrameAlloc(allocator, 1, false, &.{}, &.{}, .{ .next_run_id = 3, .runs = &.{} });
    defer allocator.free(first_edit);
    const segment = try pathAlloc(allocator, root, 1, .journal);
    defer allocator.free(segment);
    try storage.appendFileAbsolute(allocator, segment, first_edit, true);
    try rotate(allocator, storage, root, 1, 2, 2);
    const checkpoint = try manifest.encodeJournalFrameAlloc(allocator, 1, true, &.{}, &.{}, .{ .next_run_id = 3, .runs = &.{} });
    defer allocator.free(checkpoint);
    const new_path = try pathAlloc(allocator, root, 2, .checkpoint);
    defer allocator.free(new_path);
    const Source = struct {
        pub fn runCount(_: *@This()) usize {
            return 0;
        }
        pub fn obsoleteCount(_: *@This()) usize {
            return 0;
        }
        pub fn nextRun(_: *@This()) ?manifest.RunMeta {
            return null;
        }
        pub fn nextObsolete(_: *@This()) ?manifest.ObsoletePathMeta {
            return null;
        }
    };
    var source: Source = .{};
    try std.testing.expectEqual(checkpoint.len, try writeCheckpoint(allocator, storage, root, 2, 1, 3, &source, 4096));
    const streamed = try storage.readFileAlloc(allocator, new_path, 4096);
    defer allocator.free(streamed);
    try std.testing.expectEqualSlices(u8, checkpoint, streamed);
    const tail = try manifest.encodeJournalFrameAlloc(allocator, 2, false, &.{}, &.{}, .{ .next_run_id = 4, .runs = &.{} });
    defer allocator.free(tail);
    const active_path = try pathAlloc(allocator, root, 2, .journal);
    defer allocator.free(active_path);
    try storage.appendFileAbsolute(allocator, active_path, tail, true);
    const current = Descriptor{ .checkpoint = 2, .first_segment = 2, .sequence = 1 };
    for ([_]Descriptor{ old, current }) |descriptor| {
        const loaded = try load(allocator, storage, root, descriptor, 4096);
        defer allocator.free(loaded.bytes);
        var decoded = try manifest.decodeAlloc(allocator, loaded.bytes);
        defer decoded.deinit(allocator);
        try std.testing.expectEqual(@as(u64, 4), decoded.next_run_id);
        try std.testing.expectEqual(@as(u64, 2), loaded.active_segment);
        var replayed = try @import("manifest_replay.zig").load(allocator, storage, root, descriptor, 4096);
        defer replayed.deinit(allocator);
        try std.testing.expectEqual(decoded.next_run_id, replayed.next_run_id);
        try std.testing.expectEqual(loaded.active_segment, replayed.active_segment);
    }
    try publish(allocator, storage, root, current);
    try std.testing.expectEqualDeep(current, try Descriptor.decode(&current.encode()));
    // A torn tail is permitted only while its segment is active. Once sealed,
    // recovery must not skip it and adopt edits from a successor.
    try storage.appendFileAbsolute(allocator, active_path, tail[0..7], true);
    const torn = try load(allocator, storage, root, current, 4096);
    defer allocator.free(torn.bytes);
    var decoded_torn = try manifest.decodeAlloc(allocator, torn.bytes);
    defer decoded_torn.deinit(allocator);
    try std.testing.expectEqual(@as(u64, 4), decoded_torn.next_run_id);
    var replayed_torn = try @import("manifest_replay.zig").load(allocator, storage, root, current, 4096);
    defer replayed_torn.deinit(allocator);
    try std.testing.expectEqual(decoded_torn.next_run_id, replayed_torn.next_run_id);
    try rotate(allocator, storage, root, 2, 3, 3);
    try std.testing.expectError(error.InvalidManifest, load(allocator, storage, root, current, 4096));
    try std.testing.expectError(error.InvalidManifest, @import("manifest_replay.zig").load(allocator, storage, root, current, 4096));
}

test "protected live manifest checkpoint streams and authenticates header body and publication" {
    const a = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/manifest-checkpoint-cipher";
    try storage.createDirPath(root);
    var scope = Protection.initForDirectory(std.testing.io, &@splat(0x21), @splat(8));
    defer scope.deinit();
    scope.setWriteSuite(.aes256_gcm);
    var sibling = Protection.initForDirectory(std.testing.io, &@splat(0x21), @splat(9));
    defer sibling.deinit();
    const bound = try a.alloc(u8, 145 * 1024 + 7);
    defer a.free(bound);
    @memset(bound, 'z');
    const meta: manifest.RunMeta = .{
        .id = 2,
        .level = 0,
        .size_bytes = 100,
        .path = "runs/2.tbl",
        .smallest_namespace_name = "private metadata namespace",
        .smallest_key = "private lower row key",
        .largest_namespace_name = "private metadata namespace",
        .largest_key = bound,
        .entry_count = 2,
    };
    const Source = struct {
        entry: manifest.RunMeta,
        available: bool = true,
        pub fn runCount(_: *@This()) usize {
            return 1;
        }
        pub fn obsoleteCount(_: *@This()) usize {
            return 0;
        }
        pub fn nextRun(self: *@This()) ?manifest.RunMeta {
            if (!self.available) return null;
            self.available = false;
            return self.entry;
        }
        pub fn nextObsolete(_: *@This()) ?manifest.ObsoletePathMeta {
            return null;
        }
    };
    var source: Source = .{ .entry = meta };
    const plain = try manifest.encodeJournalFrameAlloc(a, 11, true, &.{}, &.{}, .{ .next_run_id = 13, .runs = &.{meta} });
    defer a.free(plain);
    const limit = try checkpoint_cipher.physicalSize(plain.len);
    try std.testing.expectEqual(plain.len, try checkpoint_cipher.logicalLimit(limit));
    const path = try pathAlloc(a, root, 12, .checkpoint);
    defer a.free(path);
    try std.testing.expectEqual(limit, try writeCheckpointScoped(a, storage, root, 12, 11, 13, &source, limit, &scope));
    const streamed = try storage.readFileAlloc(a, path, limit);
    defer a.free(streamed);
    {
        const io = std.testing.io;
        const keys = @import("../../common/directory_key.zig");
        const backup_files = @import("../../common/backup_files.zig");
        var temp = std.testing.tmpDir(.{});
        defer temp.cleanup();
        try temp.dir.writeFile(io, .{ .sub_path = "keyring.json", .data =
            \\{"active":"manifest","keys":[{"id":"manifest","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
        });
        const ring_path = try temp.dir.realPathFileAlloc(io, "keyring.json", a);
        defer a.free(ring_path);
        var ring: @import("../../common/secret_keyring.zig").Keyring = .{ .alloc = a, .io = io, .path = ring_path };
        const managed: keys.Managed = .{ .io = io, .provider = ring.provider(), .owner = "retained-checkpoint" };
        var material: keys.Material = .{ .key = @splat(0x21), .store_id = @splat(8) };
        defer material.deinit();
        const wrapped = try material.wrap(a, io, managed);
        defer a.free(wrapped);
        try temp.dir.writeFile(io, .{ .sub_path = keys.basename, .data = wrapped });
        try temp.dir.writeFile(io, .{ .sub_path = "manifest-12.checkpoint", .data = streamed });
        const envelope = try temp.dir.realPathFileAlloc(io, keys.basename, a);
        defer a.free(envelope);
        const retained = try temp.dir.realPathFileAlloc(io, "manifest-12.checkpoint", a);
        defer a.free(retained);
        var request: backup_files.DirectoryManifestArtifact = .{
            .path = retained,
            .envelope = envelope,
            .owner = managed.owner,
            .keyring = ring_path,
            .kind = .checkpoint,
            .manifest_id = 12,
            .sequence = 11,
        };
        const report = try backup_files.verifyDirectoryManifestArtifact(a, io, request, 1024 * 1024);
        defer a.free(report);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, report, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(@as(i64, 1), parsed.value.object.get("aes256_gcm_frames").?.integer);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(streamed, &digest, .{});
        try std.testing.expectEqualStrings(&std.fmt.bytesToHex(digest, .lower), parsed.value.object.get("sha256").?.string);
        request.sequence = 12;
        try std.testing.expectError(error.AuthenticationFailed, backup_files.verifyDirectoryManifestArtifact(a, io, request, 1024 * 1024));
    }
    try std.testing.expect(std.mem.indexOf(u8, streamed, "private lower row key") == null);
    try std.testing.expect(std.mem.indexOf(u8, streamed, "private metadata namespace") == null);
    try std.testing.expect(std.mem.indexOf(u8, streamed, bound[0..64]) == null);
    source.available = true;
    try std.testing.expectError(error.FileTooBig, writeCheckpointScoped(a, storage, root, 12, 11, 13, &source, limit - 1, &scope));
    {
        const preserved = try storage.readFileAlloc(a, path, limit);
        defer a.free(preserved);
        try std.testing.expectEqualSlices(u8, streamed, preserved);
    }

    const out = try a.alloc(u8, plain.len);
    defer a.free(out);
    for (0..2) |attempt| {
        if (attempt == 1) {
            try std.testing.expectEqual(limit, try writeEncodedCheckpoint(a, storage, path, 12, 11, plain, &scope));
            const republished = try storage.readFileAlloc(a, path, limit);
            defer a.free(republished);
            try std.testing.expect(!std.mem.eql(u8, streamed, republished));
        }
        var reader = try checkpoint_cipher.Reader.open(a, storage, path, 12, 11, &scope, limit);
        defer reader.deinit();
        try std.testing.expectEqual(@as(u64, plain.len), reader.length);
        try reader.readInto(0, out[0..13]);
        try reader.readInto(13, out[13..70532]);
        try reader.readInto(70532, out[70532..]);
        try std.testing.expectEqualSlices(u8, plain, out);
        try std.testing.expectError(error.EndOfStream, reader.readInto(plain.len, out[0..1]));
    }
    try std.testing.expectError(error.AuthenticationFailed, checkpoint_cipher.Reader.open(a, storage, path, 12, 11, &sibling, limit));
    try std.testing.expectError(error.AuthenticationFailed, checkpoint_cipher.Reader.open(a, storage, path, 13, 11, &scope, limit));
    try std.testing.expectError(error.AuthenticationFailed, checkpoint_cipher.Reader.open(a, storage, path, 12, 12, &scope, limit));

    // A modified page near the front doesn't affect discovery of the header,
    // which the writer appended at the end. Its first logical read must fail.
    streamed[0] ^= 1;
    try storage.writeFileAbsolute(path, streamed);
    var damaged = try checkpoint_cipher.Reader.open(a, storage, path, 12, 11, &scope, limit);
    defer damaged.deinit();
    try std.testing.expectError(error.AuthenticationFailed, damaged.readInto(0, out));
    try std.testing.expect(std.mem.allEqual(u8, out, 0));
    streamed[0] ^= 1;
    streamed[streamed.len - 1] ^= 1;
    try storage.writeFileAbsolute(path, streamed);
    try std.testing.expectError(error.AuthenticationFailed, checkpoint_cipher.Reader.open(a, storage, path, 12, 11, &scope, limit));
}
