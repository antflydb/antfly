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

//! Retained source-copy storage. AFB offsets, certificates and transfer
//! receipts refer to logical bytes. Each replica seals its own local copy.
//! A WAL-only mount does not enroll durable artifacts.
const std = @import("std");
const snapshot_files = @import("antfly_runtime_fs").snapshot_files;
const Sha256 = std.crypto.hash.sha2.Sha256;
const codec = @import("../backup_codec.zig");
const Mount = @import("protection.zig").Mount;
const Cipher = @import("../lite/file_cipher.zig").FileCipher;
const Protection = @import("../lsm_backend/mod.zig").WalProtection;
const block = 64 * 1024;
const stride = block + Cipher.overhead;
const magic = "AFSRC01";
const header_size = 56;
const body_domain = "antfly/online-source/artifact/body/v1";

fn parent(mount: Mount) ?*const Protection {
    return switch (mount.indexes()) {
        .directory => |owner| owner,
        .plaintext, .scratch_only => null,
    };
}

fn sealedSize(size: u64) !u64 {
    const frames = size / block + @as(u64, @intFromBool(size % block != 0));
    return std.math.add(u64, size, header_size + frames * Cipher.overhead);
}

pub fn physicalSize(mount: Mount, size: u64) !u64 {
    return if (parent(mount) != null) sealedSize(size) else size;
}

pub fn logicalSize(alloc: std.mem.Allocator, io: std.Io, path: []const u8, mount: Mount, pin: [32]u8) !u64 {
    const file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    var artifact = try Artifact.init(alloc, io, file, mount, pin, .read);
    defer artifact.deinit();
    return artifact.size;
}

// Row decoding alternates between the certified footer, blob header and
// payload. Cache at most these three authenticated pages per slot lease.
const Page = struct {
    start: ?u64 = null,
    bytes: [block]u8 = undefined,
};

/// Borrow the descriptor under its existing slot lease. Each fresh file gets
/// a random generation. Retry writes at a given offset use new sealAt nonces.
pub const Artifact = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    file: std.Io.File,
    cipher: ?Cipher = null,
    size: u64 = 0,
    frame: ?*[stride]u8 = null,
    pages: [3]?*Page = @splat(null),
    victim: usize = 0,

    pub const Mode = union(enum) { create, reopen: u64, read };

    pub fn init(alloc: std.mem.Allocator, io: std.Io, file: std.Io.File, mount: Mount, pin: [32]u8, mode: Mode) !Artifact {
        return initScoped(alloc, io, file, parent(mount), pin, mode);
    }

    pub fn initScoped(alloc: std.mem.Allocator, io: std.Io, file: std.Io.File, owner: ?*const Protection, pin: [32]u8, mode: Mode) !Artifact {
        return initInternal(alloc, io, file, owner, pin, mode, null);
    }

    fn initInternal(alloc: std.mem.Allocator, io: std.Io, file: std.Io.File, owner: ?*const Protection, pin: [32]u8, mode: Mode, digest: ?*Sha256) !Artifact {
        var result: Artifact = .{ .alloc = alloc, .io = io, .file = file };
        const stat = try file.stat(io);
        if (stat.kind != .file) return error.SourceSnapshotCorrupt;
        if (mode == .create) try file.setLength(io, 0);
        if (owner) |key| {
            var header: [header_size]u8 = undefined;
            if (mode == .create) {
                header[0..7].* = magic.*;
                header[7] = switch (key.write_suite) {
                    .aes256_gcm => 2,
                };
                try io.randomSecure(header[8..24]);
            } else if (stat.size < header_size or try file.readPositionalAll(io, &header, 0) != header.len or !std.mem.eql(u8, header[0..7], magic)) return error.SourceSnapshotCorrupt;
            var binding: [56]u8 = undefined;
            binding[0..32].* = pin;
            binding[32..].* = header[0..24].*;
            const tag = key.controlTag("antfly/online-source/artifact/header/v1", &binding);
            if (mode == .create) {
                header[24..].* = tag;
                try file.writePositionalAll(io, &header, 0);
            } else if (!std.crypto.timing_safe.eql([32]u8, tag, header[24..].*)) return error.SourceSnapshotCorrupt;
            if (digest) |hash| hash.update(&header);
            result.cipher = .{
                .suite = switch (header[7]) {
                    2 => .aes256_gcm,
                    else => return error.SourceSnapshotCorrupt,
                },
                .file_id = header[8..24].*,
                .key = key.controlTag("antfly/online-source/artifact/key/v1", &binding),
            };
        } else if (mode != .create) {
            var prefix: [magic.len]u8 = undefined;
            if (try file.readPositionalAll(io, &prefix, 0) == prefix.len and std.mem.eql(u8, &prefix, magic)) return error.LsmDirectoryKeyRequired;
        }
        errdefer result.deinit();
        switch (mode) {
            .create => {},
            .reopen => |next| {
                // A crash can leave a torn frame after the durable receipt.
                if (stat.size < try result.diskSize(next)) return error.SourceSnapshotCorrupt;
                result.size = next;
            },
            .read => {
                result.size = stat.size;
                if (result.cipher != null) {
                    const bytes = stat.size - header_size;
                    const tail = bytes % stride;
                    if (tail != 0 and tail <= Cipher.overhead) return error.SourceSnapshotCorrupt;
                    result.size = bytes / stride * block + (tail -| Cipher.overhead);
                }
            },
        }
        return result;
    }

    pub fn deinit(self: *Artifact) void {
        if (self.cipher) |*key| key.deinit();
        if (self.frame) |frame| self.alloc.destroy(frame);
        for (self.pages) |entry| {
            if (entry) |page| {
                std.crypto.secureZero(u8, &page.bytes);
                self.alloc.destroy(page);
            }
        }
        self.* = undefined;
    }

    pub fn verifierKey(self: *const Artifact) ?*const Cipher {
        return if (self.cipher) |*key| key else null;
    }

    pub fn diskSize(self: *const Artifact, size: u64) !u64 {
        return if (self.cipher == null) size else sealedSize(size);
    }

    fn scratch(self: *Artifact) !*[stride]u8 {
        if (self.frame == null) self.frame = try self.alloc.create([stride]u8);
        return self.frame.?;
    }

    pub fn append(self: *Artifact, bytes: []const u8) !void {
        if (self.cipher) |*key| {
            if (self.size % block != 0) return error.SourceSnapshotIncomplete;
            for (self.pages) |entry| {
                if (entry) |page| page.start = null;
            }
            const buf = try self.scratch();
            var remaining = bytes;
            while (remaining.len != 0) {
                const n = @min(block, remaining.len);
                const frame = buf[0 .. n + Cipher.overhead];
                try key.sealAt(self.io, body_domain, self.size, &[0]u8{}, remaining[0..n], frame);
                try self.file.writePositionalAll(self.io, frame, try sealedSize(self.size));
                remaining = remaining[n..];
                self.size += n;
            }
        } else {
            try self.file.writePositionalAll(self.io, bytes, self.size);
            self.size += bytes.len;
        }
    }

    /// Chunk boundaries on a restore transport need not coincide with
    /// authenticated pages. Only the final partial page can need resealing.
    pub fn appendFragment(self: *Artifact, bytes: []const u8) !void {
        const tail: usize = @intCast(self.size % block);
        if (self.cipher == null or tail == 0) return self.append(bytes);
        const page = try self.alloc.create([block]u8);
        defer {
            std.crypto.secureZero(u8, page);
            self.alloc.destroy(page);
        }
        const start = self.size - tail;
        try self.readFrame(start, page[0..tail], null);
        const n = @min(block - tail, bytes.len);
        @memcpy(page[tail..][0..n], bytes[0..n]);
        self.size = start;
        try self.append(page[0 .. tail + n]);
        if (n < bytes.len) try self.append(bytes[n..]);
    }

    pub fn sync(self: *Artifact) !void {
        try self.file.setLength(self.io, try self.diskSize(self.size));
        try self.file.sync(self.io);
    }

    pub fn reader(self: *Artifact) codec.FileReader {
        var raw = codec.FileReader.init(self.io, self.file, self.size);
        if (self.cipher != null) raw.view = .{ .context = self, .read = readView };
        return raw;
    }

    fn readFrame(self: *Artifact, start: u64, plain: []u8, digest: ?*Sha256) !void {
        const frame = (try self.scratch())[0 .. plain.len + Cipher.overhead];
        if (try self.file.readPositionalAll(self.io, frame, try sealedSize(start)) != frame.len) return error.SourceSnapshotCorrupt;
        self.cipher.?.openAt(body_domain, start, &[0]u8{}, frame, plain) catch return error.SourceSnapshotCorrupt;
        if (digest) |hash| hash.update(frame);
    }

    fn load(self: *Artifact, start: u64, n: usize) !*Page {
        for (self.pages) |entry| {
            if (entry) |page| {
                if (page.start == start) return page;
            }
        }
        const slot = &self.pages[self.victim];
        self.victim = (self.victim + 1) % self.pages.len;
        if (slot.* == null) slot.* = try self.alloc.create(Page);
        const page = slot.*.?;
        page.start = null;
        try self.readFrame(start, page.bytes[0..n], null);
        page.start = start;
        return page;
    }

    fn readView(ptr: *anyopaque, output: []u8, offset: u64) anyerror!usize {
        const self: *Artifact = @ptrCast(@alignCast(ptr));
        if (offset >= self.size) return 0;
        const out = output[0..@min(output.len, self.size - offset)];
        var done: usize = 0;
        while (done < out.len) {
            const position = offset + done;
            const start = position - position % block;
            const n: usize = @intCast(@min(block, self.size - start));
            const page = try self.load(start, n);
            const skip: usize = @intCast(position - start);
            const take = @min(n - skip, out.len - done);
            @memcpy(out[done..][0..take], page.bytes[skip..][0..take]);
            done += take;
        }
        return done;
    }
};

pub const Evidence = struct {
    sha256: [32]u8,
    logical_bytes: u64,
    source_cipher: []const u8,
};

/// Verify the physical inventory in one pass, hashing the exact header and
/// frames authenticated under the mounted owner. Requiring the AFB trailer at
/// logical EOF also rejects truncation at an otherwise valid frame boundary.
/// Publication and replay separately verify the replicated cut certificate.
pub fn verifyRetained(alloc: std.mem.Allocator, io: std.Io, file: std.Io.File, physical_size: u64, owner: *const Protection, pin: [32]u8) !Evidence {
    const bundle = @import("../backup_bundle.zig");
    var hash = Sha256.init(.{});
    var archive = try Artifact.initInternal(alloc, io, file, owner, pin, .read, &hash);
    defer archive.deinit();
    if (try sealedSize(archive.size) != physical_size) return error.SourceFileChanged;
    if (archive.size < codec.header_size + bundle.trailer_size) return error.SourceSnapshotCorrupt;
    const plain = try alloc.alloc(u8, block);
    defer alloc.free(plain);
    defer std.crypto.secureZero(u8, plain);
    var trailer: [bundle.trailer_size]u8 = undefined;
    const trailer_start = archive.size - trailer.len;
    var offset: u64 = 0;
    while (offset < archive.size) {
        const n: usize = @intCast(@min(block, archive.size - offset));
        try archive.readFrame(offset, plain[0..n], &hash);
        if (offset == 0) {
            var raw = codec.SliceReader.init(plain[0..n]);
            const header = raw.readHeader() catch return error.SourceSnapshotCorrupt;
            if (header.format_version != codec.format_version or header.table_count != 1 or header.shard_count != 1) return error.SourceSnapshotCorrupt;
        }
        if (offset + n > trailer_start) {
            const src: usize = @intCast(trailer_start -| offset);
            const dst: usize = @intCast(offset -| trailer_start);
            @memcpy(trailer[dst..][0 .. n - src], plain[src..n]);
        }
        offset += n;
    }
    const footer = bundle.decodeTrailer(&trailer, archive.size) catch return error.SourceSnapshotCorrupt;
    if (footer.footer_offset < codec.header_size or trailer_start - footer.footer_offset - footer.footer_payload_size != codec.block_envelope_overhead) return error.SourceSnapshotCorrupt;
    return .{ .sha256 = hash.finalResult(), .logical_bytes = archive.size, .source_cipher = archive.cipher.?.suite.name() };
}

pub const Writer = struct {
    artifact: *Artifact,
    interface: std.Io.Writer,
    failure: ?anyerror = null,
    closed: bool = false,
    const Frames = @import("../authenticated_stream.zig").FrameWriter(Writer, .fixed_blocks, emit);

    pub fn init(artifact: *Artifact, buffer: *[block]u8) Writer {
        return .{ .artifact = artifact, .interface = .{ .vtable = &Frames.vtable, .buffer = buffer } };
    }

    fn emit(self: *Writer) !void {
        try self.artifact.append(self.interface.buffer[0..self.interface.end]);
    }

    pub fn finish(self: *Writer) !void {
        try Frames.finish(self);
        try self.artifact.sync();
    }
};

test "relational index system retained source authenticates blocks, retries and generations" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var owner = Protection.initForDirectory(io, &@splat(1), @splat(2));
    defer owner.deinit();
    var other = Protection.initForDirectory(io, &@splat(1), @splat(3));
    defer other.deinit();
    const pin: [32]u8 = @splat(4);
    const tail = "private-source-canary-2da348c2";
    const file = try tmp.dir.createFile(io, "source.receiving", .{ .read = true });
    defer file.close(io);
    for ([_]bool{ false, true }) |aes| {
        if (aes) owner.setWriteSuite(.aes256_gcm);
        var before: [tail.len + Cipher.overhead]u8 = undefined;
        var after: [before.len]u8 = undefined;
        const position = try sealedSize(block);
        const page = try alloc.alloc(u8, block);
        defer alloc.free(page);
        @memset(page, 'x');
        {
            var archive = try Artifact.initScoped(alloc, io, file, &owner, pin, .create);
            defer archive.deinit();
            var buffer: [block]u8 = undefined;
            var writer = Writer.init(&archive, &buffer);
            try writer.interface.writeAll(page[0..7]);
            try writer.interface.flush();
            try writer.interface.writeAll(page[7..]);
            try writer.interface.writeAll(tail);
            try writer.finish();
            try std.testing.expectEqual(before.len, try file.readPositionalAll(io, &before, position));
            try std.testing.expect(std.mem.indexOf(u8, &before, tail) == null);
        }
        try std.testing.expectError(error.SourceSnapshotCorrupt, Artifact.initScoped(alloc, io, file, &other, pin, .read));
        try std.testing.expectError(error.SourceSnapshotCorrupt, Artifact.initScoped(alloc, io, file, &owner, @splat(7), .read));
        try std.testing.expectError(error.LsmDirectoryKeyRequired, Artifact.initScoped(alloc, io, file, null, pin, .read));
        {
            // Only the first page was acknowledged. Overwriting the same
            // uncommitted bytes must use a fresh nonce.
            var archive = try Artifact.initScoped(alloc, io, file, &owner, pin, .{ .reopen = block });
            defer archive.deinit();
            try archive.append(tail);
            try archive.sync();
            try std.testing.expectEqual(after.len, try file.readPositionalAll(io, &after, position));
            try std.testing.expect(!std.mem.eql(u8, &before, &after));
        }
        var result: [tail.len + 1]u8 = undefined;
        {
            var archive = try Artifact.initScoped(alloc, io, file, &owner, pin, .read);
            defer archive.deinit();
            try std.testing.expectEqual(block + tail.len, archive.size);
            try std.testing.expectEqual(result.len, try archive.reader().readAt(&result, block - 1));
            try std.testing.expectEqualStrings("x" ++ tail, &result);
        }
        after[0] ^= 1;
        try file.writePositionalAll(io, &after, position);
        {
            var archive = try Artifact.initScoped(alloc, io, file, &owner, pin, .read);
            defer archive.deinit();
            try std.testing.expectError(error.SourceSnapshotCorrupt, archive.reader().readAt(&result, block));
        }
        // A valid old frame at the same offset cannot cross a reseal.
        var fresh = try Artifact.initScoped(alloc, io, file, &owner, pin, .create);
        defer fresh.deinit();
        try fresh.append(page);
        try fresh.append(tail);
        try fresh.sync();
        try file.writePositionalAll(io, &before, position);
        try std.testing.expectError(error.SourceSnapshotCorrupt, fresh.reader().readAt(&result, block));
    }
}

test "relational index system source staging protects interrupted copies and rejects retained aliases" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const name = "source.receiving";
    const content = "acknowledged bytes";
    {
        const file = try snapshot_files.createFile(io, tmp.dir, name, .preserve);
        defer file.close(io);
        try std.testing.expect(snapshot_files.canLink(try file.stat(io)));
        try file.writePositionalAll(io, content, 0);
        if (@import("builtin").os.tag != .windows) try file.setPermissions(io, .fromMode(0o644));
    }
    {
        const file = try snapshot_files.createFile(io, tmp.dir, name, .preserve);
        defer file.close(io);
        try std.testing.expect(snapshot_files.canLink(try file.stat(io)));
        var bytes: [content.len]u8 = undefined;
        try std.testing.expectEqual(content.len, try file.readPositionalAll(io, &bytes, 0));
        try std.testing.expectEqualStrings(content, &bytes);
    }
    if (@import("builtin").os.tag == .windows) return;
    std.Io.Dir.hardLink(tmp.dir, name, tmp.dir, "retained", io, .{}) catch |err| switch (err) {
        error.OperationUnsupported, error.PermissionDenied, error.AccessDenied => return,
        else => return err,
    };
    try std.testing.expectError(error.InvalidSnapshotStagingFile, snapshot_files.createFile(io, tmp.dir, name, .replace));
    var bytes: [content.len]u8 = undefined;
    try std.testing.expectEqualStrings(content, try tmp.dir.readFile(io, "retained", &bytes));
}
