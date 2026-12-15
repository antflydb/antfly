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

//! Process-local scratch keys and sequential files. No key material or
//! file length metadata is recovered from the backing directory.
const std = @import("std");
const A = std.mem.Allocator;

/// One disposable key per logical scratch file. The owner must advance
/// the version on every rewrite, including reuse after truncation. Offset
/// and version occupy disjoint nonce fields. Neither is read from disk.
pub const ScratchKey = struct {
    const Aead = std.crypto.aead.chacha_poly.XChaCha20Poly1305;
    pub const tag_len = Aead.tag_length;
    bytes: [Aead.key_length]u8,

    pub fn init(io: std.Io) !ScratchKey {
        var key: ScratchKey = undefined;
        errdefer key.deinit();
        try io.randomSecure(&key.bytes);
        return key;
    }

    pub fn deinit(self: *ScratchKey) void {
        std.crypto.secureZero(u8, &self.bytes);
    }

    fn nonce(offset: u64, version: u64) [Aead.nonce_length]u8 {
        var result: [Aead.nonce_length]u8 = undefined;
        result[0..8].* = "AFSCR001".*;
        std.mem.writeInt(u64, result[8..16], offset, .little);
        std.mem.writeInt(u64, result[16..24], version, .little);
        return result;
    }

    pub fn seal(self: *const ScratchKey, offset: u64, version: u64, plaintext: []const u8, cipher: []u8) [tag_len]u8 {
        var tag: [tag_len]u8 = undefined;
        Aead.encrypt(cipher, &tag, plaintext, "", nonce(offset, version), self.bytes);
        return tag;
    }

    pub fn open(self: *const ScratchKey, offset: u64, version: u64, cipher: []const u8, tag: [tag_len]u8, plaintext: []u8) error{AuthenticationFailed}!void {
        errdefer std.crypto.secureZero(u8, plaintext);
        try Aead.decrypt(plaintext, cipher, tag, "", nonce(offset, version), self.bytes);
    }
};

/// A single builder owns the directory. Completed files are immutable.
/// Writers and readers borrow their buffers from the builder's quota.
/// Only a live owner can open a name, including after a stage handoff.
pub const Files = struct {
    a: A,
    dir: std.Io.Dir,
    io: std.Io,
    files: std.StringHashMapUnmanaged(*Entry) = .empty,

    const Entry = struct {
        key: ScratchKey,
        block: usize,
        length: u64 = 0,
        ready: bool = false,

        fn physical(self: *const Entry, offset: u64) !u64 {
            const blocks = try std.math.divCeil(u64, offset, self.block);
            return std.math.add(u64, offset, try std.math.mul(u64, blocks, ScratchKey.tag_len));
        }
    };

    pub fn deinit(self: *Files) void {
        var it = self.files.iterator();
        while (it.next()) |item| self.dispose(item.key_ptr.*, item.value_ptr.*);
        self.files.deinit(self.a);
    }

    fn dispose(self: *Files, name: []const u8, entry: *Entry) void {
        entry.key.deinit();
        self.a.destroy(entry);
        self.dir.deleteFile(self.io, name) catch {};
        self.a.free(name);
    }

    pub fn remove(self: *Files, name: []const u8) void {
        if (self.files.fetchRemove(name)) |item| self.dispose(item.key, item.value);
    }

    pub fn create(self: *Files, name: []const u8, buffer: []u8) !Writer {
        if (name.len == 0 or std.mem.indexOfAny(u8, name, "/\\\x00") != null or
            std.mem.eql(u8, name, ".") or std.mem.eql(u8, name, "..")) return error.InvalidFileName;
        if (buffer.len <= ScratchKey.tag_len) return error.NoSpaceLeft;
        if (self.files.contains(name)) return error.PathAlreadyExists;
        try self.files.ensureUnusedCapacity(self.a, 1);
        const path = try self.a.dupe(u8, name);
        errdefer self.a.free(path);
        const entry = try self.a.create(Entry);
        errdefer self.a.destroy(entry);
        const wire = buffer[0..@min(buffer.len, 64 * 1024)];
        entry.* = .{ .block = wire.len - ScratchKey.tag_len, .key = try ScratchKey.init(self.io) };
        errdefer entry.key.deinit();
        const file = try self.dir.createFile(self.io, name, .{ .exclusive = true, .permissions = .fromMode(0o600) });
        self.files.putAssumeCapacity(path, entry);
        return .{ .entry = entry, .file = file, .io = self.io, .wire = wire, .interface = .{ .buffer = wire[0..entry.block], .vtable = &Writer.Frames.vtable } };
    }

    fn lookup(self: *const Files, name: []const u8) !*const Entry {
        const entry = self.files.get(name) orelse return error.FileNotFound;
        if (!entry.ready) return error.FileNotFound;
        return entry;
    }

    pub fn fileSize(self: *const Files, name: []const u8) !u64 {
        return (try self.lookup(name)).length;
    }

    pub fn open(self: *const Files, name: []const u8, buffer: []u8) !Reader {
        const entry = try self.lookup(name);
        if (buffer.len < entry.block + ScratchKey.tag_len) return error.NoSpaceLeft;
        const file = try self.dir.openFile(self.io, name, .{});
        errdefer file.close(self.io);
        if (try file.length(self.io) != try entry.physical(entry.length)) return error.AuthenticationFailed;
        return .{ .entry = entry, .file = file, .io = self.io, .wire = buffer[0 .. entry.block + ScratchKey.tag_len] };
    }

    pub fn readFileRangeAlloc(self: *const Files, a: A, name: []const u8, offset: u64, length: usize) ![]u8 {
        const entry = try self.lookup(name);
        if (offset > entry.length or length > entry.length - offset) return error.EndOfStream;
        const buffer = try self.a.alloc(u8, entry.block + ScratchKey.tag_len);
        defer self.a.free(buffer);
        var input = try self.open(name, buffer);
        defer input.close();
        input.pos = offset;
        const out = try a.alloc(u8, length);
        errdefer a.free(out);
        try input.readSliceAll(out);
        return out;
    }

    pub const Writer = struct {
        interface: std.Io.Writer,
        wire: []u8,
        file: std.Io.File,
        io: std.Io,
        entry: *Entry,
        failure: ?anyerror = null,
        closed: bool = false,
        const Frames = @import("authenticated_stream.zig").FrameWriter(Writer, .fixed_blocks, emit);

        fn emit(self: *Writer) !void {
            const bytes = self.interface.buffered();
            const offset = self.entry.length;
            const end = try std.math.add(u64, offset, bytes.len);
            const tag = self.entry.key.seal(offset, 0, bytes, bytes);
            self.wire[bytes.len..][0..ScratchKey.tag_len].* = tag;
            try self.file.writePositionalAll(self.io, self.wire[0 .. bytes.len + ScratchKey.tag_len], try self.entry.physical(offset));
            self.entry.length = end;
        }

        pub fn finish(self: *Writer) !void {
            try Frames.finish(self);
            self.entry.ready = true;
        }

        pub fn close(self: *Writer) void {
            std.crypto.secureZero(u8, self.wire);
            self.file.close(self.io);
        }
    };

    pub const Reader = struct {
        file: std.Io.File,
        io: std.Io,
        entry: *const Entry,
        wire: []u8,
        pos: u64 = 0,
        pending: []const u8 = &.{},

        pub fn close(self: *Reader) void {
            std.crypto.secureZero(u8, self.wire);
            self.file.close(self.io);
        }

        fn fill(self: *Reader) !void {
            if (self.pos == self.entry.length) return error.EndOfStream;
            const skip: usize = @intCast(self.pos % self.entry.block);
            const start = self.pos - skip;
            const n: usize = @intCast(@min(self.entry.block, self.entry.length - start));
            const wire = self.wire[0 .. n + ScratchKey.tag_len];
            if (try self.file.readPositionalAll(self.io, wire, try self.entry.physical(start)) != wire.len) return error.AuthenticationFailed;
            try self.entry.key.open(start, 0, wire[0..n], wire[n..][0..ScratchKey.tag_len].*, wire[0..n]);
            self.pending = wire[skip..n];
        }

        pub fn readSliceAll(self: *Reader, out: []u8) !void {
            var dest = out;
            while (dest.len != 0) {
                if (self.pending.len == 0) try self.fill();
                const n = @min(dest.len, self.pending.len);
                @memcpy(dest[0..n], self.pending[0..n]);
                self.pending = self.pending[n..];
                self.pos += n;
                dest = dest[n..];
            }
        }
    };
};
