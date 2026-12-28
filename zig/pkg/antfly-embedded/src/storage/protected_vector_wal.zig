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

//! Store canonical vector transactions in bounded, authenticated frames.
//! WAL receipts retain their logical byte counts. A native physical checkpoint
//! translates a committed transaction boundary into a ciphertext prefix.
const std = @import("std");
const cipher = @import("lsm_backend/wal_cipher.zig");
const storage_io = @import("lsm_backend/storage_io.zig");
const vector_wal = @import("antfly_vectorindex").vector_block_wal;
const Allocator = std.mem.Allocator;
pub const frame_magic = "AFVE";
pub const posting_frame_magic = "AFPE";
// A maximally admitted 1024-shard, 64-delta manifest is roughly 2.7 MiB
// before scoped coverage certificates.
pub const max_vector_manifest_bytes: usize = 4 * 1024 * 1024;
const chunk_bytes = 64 * 1024;
const buffer_bytes = chunk_bytes + cipher.overhead;

pub const ReadMode = union(enum) {
    /// Read at most this much verified plaintext. A torn append receives one
    /// partial-frame byte so the vector transaction parser schedules repair.
    recover: usize,
    /// Stop exactly at the captured commit, ignoring any newer append.
    prefix: usize,
    /// Sealed extents must end at precisely this logical byte count.
    exact: usize,
};

/// A writer can observe a committed tail, then release its admission locks
/// while authenticating the active extent. This is neither a retained-file
/// receipt nor permission to publish a superseded generation.
pub const IdleWal = struct {
    pub const Tip = struct {
        base: u64,
        generation: u64,
        published: u64,
        committed: u64,
        sealed: u64,
        covered: u64,
        last_batch: u64,
    };

    alloc: Allocator,
    path: []u8,
    scope: cipher.Protection,
    tip: Tip,
    wire_bytes: ?u64 = null,

    pub fn deinit(self: *IdleWal) void {
        self.scope.deinit();
        self.alloc.free(self.path);
        self.* = undefined;
    }

    /// Do not materialize WAL plaintext. An append, truncation or generation
    /// change during the scan must be checked against the live owner first.
    pub fn verify(self: *IdleWal, comptime magic: *const [4]u8) !void {
        self.wire_bytes = null;
        if (self.tip.committed <= self.tip.published or self.tip.published < self.tip.sealed)
            return error.InvalidVectorWalExtent;
        const logical = std.math.cast(usize, self.tip.committed - self.tip.sealed) orelse return error.InvalidVectorWalExtent;
        const result = try readScoped(self.alloc, &self.scope, self.path, self.tip.generation, .{ .exact = logical }, false, magic);
        defer self.alloc.free(result.bytes);
        self.wire_bytes = result.wire_bytes;
    }

    pub fn matches(self: *const IdleWal, tip: Tip, path: []const u8, scope: *const cipher.Protection) bool {
        return std.meta.eql(self.tip, tip) and std.mem.eql(u8, self.path, path) and
            std.mem.eql(u8, &self.scope.scope_id, &scope.scope_id) and
            std.crypto.timing_safe.eql([32]u8, self.scope.key, scope.key);
    }

    /// Called only under the exclusive writer gate for this exact cut.
    pub fn fence(self: *const IdleWal, storage: storage_io.Storage) !void {
        const expected = self.wire_bytes orelse return error.InvalidVectorWalExtent;
        try storage.syncFileContentsAbsolute(self.path);
        if (try storage.fileSize(self.path) != expected) return error.InvalidVectorWalExtent;
    }
};

pub const ReadResult = struct { bytes: []u8, wire_bytes: u64 };
const Sha256 = std.crypto.hash.sha2.Sha256;

pub const Verification = struct {
    sha256: [32]u8,
    checkpoint_at_eof: ?bool,
    aes256_gcm_records: u64,
};

pub const CipherCounts = struct {
    aes256_gcm_records: u64 = 0,
};

const Cancellation = @import("antfly_cancellation").CancellationToken;
const Audit = struct {
    // Physical scans may need to confirm a CURRENT prefix even when
    // subsequent appends have advanced the active file beyond that cut.
    pending_prefix: ?usize = null,
    checkpoint_at_eof: ?bool = null,
    hash: ?Sha256 = Sha256.init(.{}),
    counts: CipherCounts = .{},
    cancellation: Cancellation = .none,
};

pub fn vectorScope(parent: *const cipher.Protection) cipher.Protection {
    return parent.deriveIndex("vector-blocks", "antfly/directory/vector-wal/v1");
}

pub fn read(a: Allocator, parent: *const cipher.Protection, path: []const u8, generation: u64, mode: ReadMode, collect: bool) !ReadResult {
    var scope = vectorScope(parent);
    defer scope.deinit();
    return readScoped(a, &scope, path, generation, mode, collect, frame_magic);
}

const Source = @import("../segment_source.zig").Source;

pub fn readSource(a: Allocator, parent: *const cipher.Protection, storage: storage_io.Storage, path: []const u8, generation: u64, mode: ReadMode) !ReadResult {
    if (!storage.vtable.authenticated_immutable_ranges) return read(a, parent, path, generation, mode, true);
    var source = try storage.openLeasedImmutableSource(a, path);
    defer source.close();
    var scope = vectorScope(parent);
    defer scope.deinit();
    return readBacking(a, &scope, .{ .ranges = source }, source.len(), generation, mode, true, frame_magic, null);
}

/// Disposable spools may live on a virtual store with no host path. Read
/// their authenticated frames through the writer's own storage adapter.
pub fn readSpool(a: Allocator, parent: *const cipher.Protection, storage: storage_io.Storage, path: []const u8, shard: u64, length: usize) ![]u8 {
    if (storage.supportsHostPathGenerationPublication()) return (try read(a, parent, path, shard, .{ .exact = length }, true)).bytes;
    var scope = vectorScope(parent);
    defer scope.deinit();
    const source: Backing = .{ .spool = .{ .storage = storage, .alloc = a, .path = path } };
    return (try readBacking(a, &scope, source, try storage.fileSize(path), shard, .{ .exact = length }, true, frame_magic, null)).bytes;
}

const Backing = union(enum) {
    file: std.Io.File,
    ranges: Source,
    spool: struct { storage: storage_io.Storage, alloc: Allocator, path: []const u8 },
    fn readAt(self: Backing, io: std.Io, out: []u8, offset: u64) !void {
        switch (self) {
            .file => |file| if (try file.readPositionalAll(io, out, offset) != out.len) return error.EndOfStream,
            .ranges => |source| try source.readInto(offset, out),
            .spool => |spool| try spool.storage.readFileRangeInto(spool.alloc, spool.path, offset, out),
        }
    }
};

pub fn readScoped(a: Allocator, scope: *const cipher.Protection, path: []const u8, generation: u64, mode: ReadMode, collect: bool, comptime magic: *const [4]u8) !ReadResult {
    if (comptime @import("builtin").os.tag == .freestanding) return error.UnsupportedPlatform;
    const file = try std.Io.Dir.cwd().openFile(scope.io, path, .{ .follow_symlinks = false, .allow_directory = false });
    defer file.close(scope.io);
    const stat = try file.stat(scope.io);
    if (stat.kind != .file) return error.UnsupportedFileType;
    return readBacking(a, scope, .{ .file = file }, stat.size, generation, mode, collect, magic, null);
}

/// Verify a complete immutable extent without materializing its plaintext.
/// A missing commit boundary authorizes only a physical frame audit.
pub fn verifyScoped(a: Allocator, scope: *const cipher.Protection, file: std.Io.File, size: u64, generation: u64, committed_bytes: ?usize, checkpoint_prefix: ?usize, comptime magic: *const [4]u8) !Verification {
    if (checkpoint_prefix != null and (committed_bytes != null or checkpoint_prefix == 0)) return error.InvalidArgument;
    var audit: Audit = .{ .pending_prefix = checkpoint_prefix };
    const mode: ReadMode = if (committed_bytes) |limit| .{ .exact = limit } else .{ .recover = std.math.maxInt(usize) };
    const result = try readBacking(a, scope, .{ .file = file }, size, generation, mode, false, magic, &audit);
    defer a.free(result.bytes);
    // The recovery reader can stop before an incomplete append. An audit
    // must authenticate the entire file, including the last frame.
    if (audit.pending_prefix != null or result.wire_bytes != size or size == 0) return error.InvalidVectorWalExtent;
    return .{
        .sha256 = audit.hash.?.finalResult(),
        .checkpoint_at_eof = audit.checkpoint_at_eof,
        .aes256_gcm_records = audit.counts.aes256_gcm_records,
    };
}

/// The surrounding backup has already verified the file digest. Authenticate
/// every frame and enforce the retained commit boundary without hashing twice.
pub fn inspectScopedCiphers(a: Allocator, scope: *const cipher.Protection, file: std.Io.File, size: u64, generation: u64, committed_bytes: usize, comptime magic: *const [4]u8, cancellation: Cancellation) !CipherCounts {
    return inspectBackingCiphers(a, scope, .{ .file = file }, size, generation, committed_bytes, magic, cancellation);
}

pub fn inspectSourceCiphers(a: Allocator, scope: *const cipher.Protection, source: Source, generation: u64, committed_bytes: usize, comptime magic: *const [4]u8, cancellation: Cancellation) !CipherCounts {
    return inspectBackingCiphers(a, scope, .{ .ranges = source }, source.len(), generation, committed_bytes, magic, cancellation);
}

fn inspectBackingCiphers(a: Allocator, scope: *const cipher.Protection, backing: Backing, size: u64, generation: u64, committed_bytes: usize, comptime magic: *const [4]u8, cancellation: Cancellation) !CipherCounts {
    try cancellation.check();
    var audit: Audit = .{ .hash = null, .cancellation = cancellation };
    const result = try readBacking(a, scope, backing, size, generation, .{ .exact = committed_bytes }, false, magic, &audit);
    defer a.free(result.bytes);
    return audit.counts;
}

fn readBacking(a: Allocator, scope: *const cipher.Protection, source: Backing, file_size: u64, generation: u64, mode: ReadMode, collect: bool, comptime magic: *const [4]u8, audit: ?*Audit) !ReadResult {
    const limit = switch (mode) {
        inline else => |value| value,
    };
    var payload: std.ArrayList(u8) = .empty;
    errdefer {
        std.crypto.secureZero(u8, payload.items);
        payload.deinit(a);
    }
    if (collect and mode != .recover) try payload.ensureTotalCapacityPrecise(a, limit);
    var buffer: [buffer_bytes]u8 = undefined;
    var used: usize = 0;
    defer std.crypto.secureZero(u8, buffer[0..used]);
    var logical: usize = 0;
    var physical: u64 = 0;
    while (physical < file_size and (mode == .recover or logical < limit)) {
        if (audit) |report| try report.cancellation.check();
        const n: usize = @intCast(@min(cipher.header_len, file_size - physical));
        try source.readAt(scope.io, buffer[0..n], physical);
        const prefix = @min(n, magic.len);
        if (!std.mem.eql(u8, buffer[0..prefix], magic[0..prefix])) return error.InvalidVectorWalMagic;
        const position = cipher.Position{ .lane = .main, .segment = generation, .offset = logical };
        var header = (try cipher.openHeader(scope, position, buffer[0..n])) orelse break;
        defer header.deinit();
        if (header.len == 0 or header.len > chunk_bytes or header.sequence != logical) return error.InvalidVectorWalExtent;
        const size = header.len + cipher.overhead;
        if (size > file_size - physical) break;
        if (header.len > limit - logical) return error.VectorWalTooLarge;
        used = @max(used, size);
        const tail = buffer[cipher.header_len..size];
        try source.readAt(scope.io, tail, physical + cipher.header_len);
        if (audit) |report| {
            if (report.hash) |*hash| hash.update(buffer[0..size]);
        }
        const frame = (try header.openBody(buffer[0..size])) orelse return error.EndOfStream;
        if (audit) |report| switch (header.suite()) {
            .aes256_gcm => report.counts.aes256_gcm_records += 1,
        };
        if (collect) try payload.appendSlice(a, frame.payload);
        logical += header.len;
        if (audit) |report| {
            if (report.pending_prefix == logical) {
                report.pending_prefix = null;
                // The prefix must end at an authenticated frame boundary.
                // Later frames still require writer recovery before retirement.
                report.checkpoint_at_eof = physical + size == file_size;
            }
        }
        physical += size;
    }
    if (mode != .recover and logical != limit) return error.InvalidVectorWalExtent;
    if (mode == .exact and physical != file_size) return error.InvalidVectorWalExtent;
    if (mode == .recover and physical != file_size) {
        if (collect) try payload.append(a, 0);
    }
    return .{ .bytes = try payload.toOwnedSlice(a), .wire_bytes = physical };
}

const Destination = union(enum) {
    atomic: *storage_io.AtomicWriteSink,
    tail: struct { a: Allocator, storage: storage_io.Storage, path: []const u8, sync: bool, may_have_appended: *bool },

    fn write(self: Destination, bytes: []const u8, last: bool) !void {
        switch (self) {
            .atomic => |sink| try sink.appendSlice(bytes),
            .tail => |tail| {
                var ambiguous = false;
                tail.storage.appendFileAbsoluteChecked(tail.a, tail.path, bytes, last and tail.sync, &ambiguous) catch |err| {
                    tail.may_have_appended.* = tail.may_have_appended.* or ambiguous;
                    return err;
                };
                tail.may_have_appended.* = true;
            },
        }
    }
};

fn writeTransaction(scope: *const cipher.Protection, generation: u64, offset: u64, bytes: []const u8, dest: Destination, comptime magic: *const [4]u8) !void {
    var wire: [buffer_bytes]u8 = undefined;
    var used: usize = 0;
    defer std.crypto.secureZero(u8, wire[0..used]);
    var pos: usize = 0;
    while (pos < bytes.len) {
        const n = @min(chunk_bytes, bytes.len - pos);
        const frame = wire[0 .. n + cipher.overhead];
        used = @max(used, frame.len);
        @memcpy(frame[cipher.header_len..][0..n], bytes[pos..][0..n]);
        const start = try std.math.add(u64, offset, pos);
        try cipher.seal(scope, .{ .lane = .main, .segment = generation, .offset = start }, std.mem.readInt(u32, magic, .little), start, frame);
        pos += n;
        try dest.write(frame, pos == bytes.len);
    }
}

pub fn append(a: Allocator, storage: storage_io.Storage, path: []const u8, parent: *const cipher.Protection, generation: u64, offset: u64, bytes: []const u8, sync: bool, may_have_appended: *bool) !void {
    var scope = vectorScope(parent);
    defer scope.deinit();
    return appendScoped(a, storage, path, &scope, generation, offset, bytes, sync, may_have_appended, frame_magic);
}

pub fn appendScoped(a: Allocator, storage: storage_io.Storage, path: []const u8, scope: *const cipher.Protection, generation: u64, offset: u64, bytes: []const u8, sync: bool, may_have_appended: *bool, comptime magic: *const [4]u8) !void {
    may_have_appended.* = false;
    try writeTransaction(scope, generation, offset, bytes, .{ .tail = .{ .a = a, .storage = storage, .path = path, .sync = sync, .may_have_appended = may_have_appended } }, magic);
}

pub fn replace(a: Allocator, storage: storage_io.Storage, path: []const u8, parent: *const cipher.Protection, generation: u64, bytes: []const u8) !void {
    var scope = vectorScope(parent);
    defer scope.deinit();
    return replaceScoped(a, storage, path, &scope, generation, bytes, frame_magic, vector_wal.committedTransactionLen);
}

pub fn replaceScoped(a: Allocator, storage: storage_io.Storage, path: []const u8, scope: *const cipher.Protection, generation: u64, bytes: []const u8, comptime magic: *const [4]u8, comptime transactionLen: anytype) !void {
    var output = try storage.beginAtomicWrite(a, path);
    var active = true;
    defer if (active) output.abort();
    var pos: usize = 0;
    while (pos < bytes.len) {
        const n = try transactionLen(bytes[pos..]);
        try writeTransaction(scope, generation, pos, bytes[pos..][0..n], .{ .atomic = &output }, magic);
        pos += n;
    }
    active = false;
    try output.finish();
}

pub const manifest_overhead = cipher.overhead;
const manifest_magic = "AFVM";
pub const posting_manifest_magic = "AFPM";
const manifest_position = cipher.Position{ .lane = .main, .segment = 0, .offset = 0 };

pub fn postingControlScope(owner: *const cipher.Protection) cipher.Protection {
    return owner.deriveIndex("CURRENT", "antfly/directory/hbc-posting-control/v1");
}

fn vectorManifestScope(parent: *const cipher.Protection) cipher.Protection {
    return parent.deriveIndex("vector-blocks", "antfly/directory/vector-manifest/v1");
}

pub fn sealManifest(a: Allocator, parent: *const cipher.Protection, bytes: []const u8) ![]u8 {
    var scope = vectorManifestScope(parent);
    defer scope.deinit();
    return sealControl(a, &scope, bytes, manifest_magic);
}

pub fn sealControl(a: Allocator, scope: *const cipher.Protection, bytes: []const u8, comptime magic: *const [4]u8) ![]u8 {
    const wire = try a.alloc(u8, try std.math.add(usize, bytes.len, manifest_overhead));
    errdefer {
        std.crypto.secureZero(u8, wire);
        a.free(wire);
    }
    @memcpy(wire[cipher.header_len..][0..bytes.len], bytes);
    try cipher.seal(scope, manifest_position, std.mem.readInt(u32, magic, .little), 0, wire);
    return wire;
}

pub fn openManifest(parent: *const cipher.Protection, bytes: []u8) ![]u8 {
    return (try inspectManifest(parent, bytes)).payload;
}

pub fn inspectManifest(parent: *const cipher.Protection, bytes: []u8) !VerifiedControl {
    var scope = vectorManifestScope(parent);
    defer scope.deinit();
    return inspectControl(&scope, bytes, manifest_magic);
}

pub fn openControl(scope: *const cipher.Protection, bytes: []u8, comptime magic: *const [4]u8) ![]u8 {
    return (try inspectControl(scope, bytes, magic)).payload;
}

pub const VerifiedControl = struct { payload: []u8, suite: cipher.Suite };

pub fn inspectControl(scope: *const cipher.Protection, bytes: []u8, comptime magic: *const [4]u8) !VerifiedControl {
    if (!std.mem.startsWith(u8, bytes, magic)) return error.InvalidVectorBlockManifest;
    var header = (try cipher.openHeader(scope, manifest_position, bytes)) orelse return error.InvalidVectorBlockManifest;
    defer header.deinit();
    const frame = (try header.openBody(bytes)) orelse return error.InvalidVectorBlockManifest;
    if (frame.sequence != 0 or frame.size != bytes.len) return error.InvalidVectorBlockManifest;
    return .{ .payload = frame.payload, .suite = header.suite() };
}
