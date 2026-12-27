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

//! Process-local scratch sequential files and random-access pages. No key material or
//! file length metadata is recovered from the backing directory.
const std = @import("std");
const A = std.mem.Allocator;

/// Borrow a stable allocator for the lifetime of a scratch arena. Wipe whole
/// chunks when the arena releases them, including data from earlier logical
/// frees and temporary copies. Only in-place growth can preserve that promise.
pub fn erasingArena(backing: *const A) std.heap.ArenaAllocator {
    const Chunks = struct {
        fn child(ptr: *anyopaque) A {
            const allocator: *const A = @ptrCast(@alignCast(ptr));
            return allocator.*;
        }
        fn alloc(ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
            return child(ptr).rawAlloc(len, alignment, ra);
        }
        fn resize(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
            return len >= bytes.len and child(ptr).rawResize(bytes, alignment, len, ra);
        }
        fn free(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
            std.crypto.secureZero(u8, bytes);
            child(ptr).rawFree(bytes, alignment, ra);
        }
    };
    return .init(.{ .ptr = @constCast(backing), .vtable = &.{
        .alloc = Chunks.alloc,
        .resize = Chunks.resize,
        .remap = A.noRemap,
        .free = Chunks.free,
    } });
}

test "scratch arena erases every chunk before returning it to the parent" {
    const Probe = struct {
        releases: usize = 0,
        clean: bool = true,
        fn alloc(_: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
            return std.testing.allocator.rawAlloc(len, alignment, ra);
        }
        fn free(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.clean = self.clean and std.mem.allEqual(u8, bytes, 0);
            self.releases += 1;
            std.testing.allocator.rawFree(bytes, alignment, ra);
        }
    };
    var probe = Probe{};
    const parent = A{ .ptr = &probe, .vtable = &.{ .alloc = Probe.alloc, .resize = A.noResize, .remap = A.noRemap, .free = Probe.free } };
    {
        var arena = erasingArena(&parent);
        defer arena.deinit();
        const a = arena.allocator();
        const key = try a.dupe(u8, "private-key");
        const matrix = try a.alloc(u8, 64 * 1024);
        @memset(matrix, 42);
        a.free(key);
    }
    try std.testing.expect(probe.releases >= 2);
    try std.testing.expect(probe.clean);
}

/// One disposable key per logical scratch file. The owner must advance
/// the version on every rewrite, including reuse after truncation. Offset
/// selects the nonce and version selects the key. Both come from process memory.
const ScratchKey = struct {
    const Aead = std.crypto.aead.aes_gcm.Aes256Gcm;
    const tag_len = Aead.tag_length;
    bytes: [Aead.key_length]u8,

    fn init(io: std.Io) !ScratchKey {
        var key: ScratchKey = undefined;
        errdefer key.deinit();
        try io.randomSecure(&key.bytes);
        return key;
    }

    fn deinit(self: *ScratchKey) void {
        std.crypto.secureZero(u8, &self.bytes);
    }

    // Rekey each GiB of logical address space, and on every rewrite.
    // Preserve all 64 bits of both counters without truncating a GCM nonce.
    fn frameKey(self: *const ScratchKey, offset: u64, version: u64) [Aead.key_length]u8 {
        var context: [24]u8 = undefined;
        context[0..8].* = "AFSCRG01".*;
        std.mem.writeInt(u64, context[8..16], offset >> 30, .little);
        std.mem.writeInt(u64, context[16..24], version, .little);
        var result: [Aead.key_length]u8 = undefined;
        std.crypto.auth.hmac.sha2.HmacSha256.create(&result, &context, &self.bytes);
        return result;
    }

    fn nonce(offset: u64) [Aead.nonce_length]u8 {
        var result: [Aead.nonce_length]u8 = @splat(0);
        std.mem.writeInt(u64, result[4..12], offset, .little);
        return result;
    }

    fn seal(self: *const ScratchKey, offset: u64, version: u64, plaintext: []const u8, cipher: []u8) [tag_len]u8 {
        var tag: [tag_len]u8 = undefined;
        var key = self.frameKey(offset, version);
        defer std.crypto.secureZero(u8, &key);
        Aead.encrypt(cipher, &tag, plaintext, "", nonce(offset), key);
        return tag;
    }

    fn open(self: *const ScratchKey, offset: u64, version: u64, cipher: []const u8, tag: [tag_len]u8, plaintext: []u8) error{AuthenticationFailed}!void {
        errdefer std.crypto.secureZero(u8, plaintext);
        var key = self.frameKey(offset, version);
        defer std.crypto.secureZero(u8, &key);
        try Aead.decrypt(plaintext, cipher, tag, "", nonce(offset), key);
    }

    // The caller supplies the expected logical length and generation from
    // process memory. The buffer may alias the input for in-place writes.
    fn writeFrame(self: *const ScratchKey, file: std.Io.File, io: std.Io, physical_offset: u64, offset: u64, version: u64, data: []const u8, buffer: []u8) !void {
        const wire = buffer[0 .. data.len + tag_len];
        const tag = self.seal(offset, version, data, wire[0..data.len]);
        wire[data.len..][0..tag_len].* = tag;
        try file.writePositionalAll(io, wire, physical_offset);
    }

    fn readFrame(self: *const ScratchKey, file: std.Io.File, io: std.Io, physical_offset: u64, offset: u64, version: u64, size: usize, buffer: []u8, comptime truncated: anyerror) ![]u8 {
        const wire = buffer[0 .. size + tag_len];
        if (try file.readPositionalAll(io, wire, physical_offset) != wire.len) return truncated;
        const data = wire[0..size];
        try self.open(offset, version, data, wire[size..][0..tag_len].*, data);
        return data;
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
        // A failed generation must stay unavailable to every open reader,
        // even one that still has authenticated bytes in its local buffer.
        failed: std.atomic.Value(bool) = .init(false),

        fn invalidate(self: *Entry) error{AuthenticationFailed} {
            self.failed.store(true, .release);
            return error.AuthenticationFailed;
        }

        fn check(self: *const Entry) !void {
            if (self.failed.load(.acquire)) return error.AuthenticationFailed;
        }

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

    fn lookup(self: *const Files, name: []const u8) !*Entry {
        const entry = self.files.get(name) orelse return error.FileNotFound;
        if (!entry.ready) return error.FileNotFound;
        try entry.check();
        return entry;
    }

    pub fn fileSize(self: *const Files, name: []const u8) !u64 {
        return (try self.lookup(name)).length;
    }

    pub fn open(self: *const Files, name: []const u8, buffer: []u8) !Reader {
        const entry = try self.lookup(name);
        if (buffer.len < entry.block + ScratchKey.tag_len) return error.NoSpaceLeft;
        const file = self.dir.openFile(self.io, name, .{}) catch |err| switch (err) {
            error.FileNotFound => return entry.invalidate(),
            else => return err,
        };
        errdefer file.close(self.io);
        if (try file.length(self.io) != try entry.physical(entry.length)) return entry.invalidate();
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
        errdefer {
            std.crypto.secureZero(u8, out);
            a.free(out);
        }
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
            try self.entry.key.writeFrame(self.file, self.io, try self.entry.physical(offset), offset, 0, bytes, self.wire);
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
        entry: *Entry,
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
            const plain = self.entry.key.readFrame(self.file, self.io, try self.entry.physical(start), start, 0, n, self.wire, error.AuthenticationFailed) catch |err| switch (err) {
                error.AuthenticationFailed => return self.entry.invalidate(),
                else => return err,
            };
            self.pending = plain[skip..];
        }

        pub fn readSliceAll(self: *Reader, out: []u8) !void {
            var dest = out;
            errdefer {
                const copied = out.len - dest.len;
                self.pos -= copied;
                std.crypto.secureZero(u8, out[0..copied]);
                std.crypto.secureZero(u8, self.wire);
                self.pending = &.{};
            }
            try self.entry.check();
            if (self.pos > self.entry.length or out.len > self.entry.length - self.pos) return error.EndOfStream;
            while (dest.len != 0) {
                if (self.pending.len == 0) try self.fill();
                const n = @min(dest.len, self.pending.len);
                @memcpy(dest[0..n], self.pending[0..n]);
                self.pending = self.pending[n..];
                self.pos += n;
                dest = dest[n..];
            }
            try self.entry.check();
        }
    };
};

/// Random access with inline tags and lazily allocated rewrite counters.
pub fn BlockSpool(comptime page_size: usize) type {
    return struct {
        const Self = @This();
        const wire_size = page_size + ScratchKey.tag_len;

        pub fn wireLength(length: u64) u64 {
            return length + (std.math.divCeil(u64, length, page_size) catch unreachable) * ScratchKey.tag_len;
        }

        allocator: std.mem.Allocator,
        state: State,
        block: [wire_size]u8 = undefined,
        cached_start: ?usize = null,
        /// Retain the key and rewrite counters without retaining a block buffer
        /// for every closed file in a scratch namespace.
        pub const State = struct {
            const group_size = 256;
            const Group = [group_size]u32;
            key: ScratchKey,

            // An old page at the same offset still has a valid tag under this key.
            // Keep its expected generation outside the file, including offsets
            // reclaimed by compaction. Append-only runs need no generation array.
            high_water_blocks: usize = 0,
            // A late patch needs only one pointer per 256 preceding pages.
            // Allocate counters only for groups that actually change.
            groups: std.ArrayListUnmanaged(?*Group) = .empty,
            allocated_groups: usize = 0,

            pub fn rewriteBytes(self: *const State) usize {
                return self.groups.capacity * @sizeOf(?*Group) + self.allocated_groups * @sizeOf(Group);
            }

            fn generation(self: *const State, index: usize) u32 {
                const slot = index / group_size;
                if (slot >= self.groups.items.len) return 0;
                const group = self.groups.items[slot] orelse return 0;
                return group[index % group_size];
            }

            fn advance(self: *State, a: A, index: usize) !void {
                const slot = index / group_size;
                const old = self.groups.items.len;
                if (slot >= old) {
                    try self.groups.resize(a, slot + 1);
                    @memset(self.groups.items[old..], null);
                }
                const group = self.groups.items[slot] orelse blk: {
                    const created = try a.create(Group);
                    created.* = @splat(0);
                    self.groups.items[slot] = created;
                    self.allocated_groups += 1;
                    break :blk created;
                };
                const counter = &group[index % group_size];
                counter.* = try std.math.add(u32, counter.*, 1);
            }

            pub fn deinit(self: *State, a: std.mem.Allocator) void {
                self.key.deinit();
                for (self.groups.items) |group| if (group) |ptr| a.destroy(ptr);
                self.groups.deinit(a);
            }
        };

        pub fn create(allocator: std.mem.Allocator, io: std.Io) !*Self {
            const spool = try allocator.create(Self);
            errdefer allocator.destroy(spool);
            spool.* = .{ .allocator = allocator, .state = .{ .key = try ScratchKey.init(io) } };
            return spool;
        }

        pub fn destroy(self: *Self, allocator: std.mem.Allocator) void {
            self.deinit();
            allocator.destroy(self);
        }

        fn deinit(self: *Self) void {
            self.state.deinit(self.allocator);
            std.crypto.secureZero(u8, &self.block);
        }

        fn generation(self: *const Self, index: usize) u64 {
            return self.state.generation(index);
        }

        fn beginWrite(self: *Self, index: usize) !void {
            if (index > self.state.high_water_blocks) return error.InvalidAtomicWriteOffset;
            if (index == self.state.high_water_blocks) {
                self.state.high_water_blocks += 1;
                return;
            }
            // Never reuse a nonce, even when the file write subsequently fails.
            try self.state.advance(self.allocator, index);
        }

        fn physical(start: usize) u64 {
            std.debug.assert(start % page_size == 0);
            return @as(u64, start / page_size) * wire_size;
        }

        pub fn writeBlock(self: *Self, file: std.Io.File, io: std.Io, start: usize, data: []const u8) !void {
            std.debug.assert(data.len != 0 and data.len <= page_size);
            self.cached_start = null;
            const index = start / page_size;
            try self.beginWrite(index);
            try self.state.key.writeFrame(file, io, physical(start), start, self.generation(index), data, &self.block);
        }

        /// Seal a partial tail before publishing a file to other readers.
        pub fn appendSealed(self: *Self, file: std.Io.File, io: std.Io, total: usize, bytes: []const u8) !void {
            var rest = bytes;
            var pos = total;
            while (rest.len > 0) {
                const used = pos % page_size;
                const n = @min(rest.len, page_size - used);
                if (used == 0) {
                    try self.writeBlock(file, io, pos, rest[0..n]);
                } else {
                    _ = try self.load(file, io, pos, pos - used);
                    @memcpy(self.block[used..][0..n], rest[0..n]);
                    try self.writeBlock(file, io, pos - used, self.block[0 .. used + n]);
                }
                pos += n;
                rest = rest[n..];
            }
        }

        fn load(self: *Self, file: std.Io.File, io: std.Io, total: usize, start: usize) ![]u8 {
            const size = @min(total - start, page_size);
            const plain = self.block[0..size];
            if (self.cached_start == start) return plain;
            self.cached_start = null;
            const decoded = try self.state.key.readFrame(file, io, physical(start), start, self.generation(start / page_size), size, &self.block, error.EndOfStream);
            self.cached_start = start;
            return decoded;
        }

        pub fn read(self: *Self, file: std.Io.File, io: std.Io, total: usize, offset: usize, out: []u8) !void {
            if (offset > total or out.len > total - offset) return error.EndOfStream;
            var done: usize = 0;
            // A later frame may fail after an authenticated prefix has
            // already been copied into the caller's pooled buffer.
            errdefer std.crypto.secureZero(u8, out[0..done]);
            while (done < out.len) {
                const at = offset + done;
                const start = at - at % page_size;
                const block = try self.load(file, io, total, start);
                const part = block[at - start ..];
                const amount = @min(part.len, out.len - done);
                @memcpy(out[done..][0..amount], part[0..amount]);
                done += amount;
            }
        }

        pub fn patch(self: *Self, file: std.Io.File, io: std.Io, total: usize, offset: usize, data: []const u8) !void {
            if (offset > total or data.len > total - offset) return error.InvalidAtomicWriteOffset;
            var done: usize = 0;
            while (done < data.len) {
                const at = offset + done;
                const start = at - at % page_size;
                const block = try self.load(file, io, total, start);
                const part = block[at - start ..];
                const amount = @min(part.len, data.len - done);
                @memcpy(part[0..amount], data[done..][0..amount]);
                try self.writeBlock(file, io, start, block);
                done += amount;
            }
        }
    };
}

/// Keep the partial final block in memory so short appends do not
/// repeatedly encrypt the same page.
pub fn BufferedFile(comptime size: usize) type {
    return struct {
        const Self = @This();
        pub const page_size = size;
        const Pages = BlockSpool(page_size);
        pub const wireLength = Pages.wireLength;
        spool: Pages,
        tail: [page_size]u8 = undefined,
        // A failed mutation can leave a prefix changed. A failed load makes
        // even a previously cached view unsuitable for further publication.
        failure: ?anyerror = null,

        fn fail(self: *Self, err: anyerror) anyerror {
            self.failure = err;
            return err;
        }

        pub fn check(self: *const Self) !void {
            if (self.failure) |err| return err;
        }

        pub fn create(a: A, io: std.Io) !*Self {
            return createWithStateAllocator(a, a, io);
        }

        /// A published file can outlive the temporary writer. Allocate its
        /// replay metadata from the namespace that will own it after sealing.
        pub fn createWithStateAllocator(a: A, state_allocator: A, io: std.Io) !*Self {
            const self = try a.create(Self);
            errdefer a.destroy(self);
            self.* = .{ .spool = .{ .allocator = state_allocator, .state = .{ .key = try ScratchKey.init(io) } } };
            return self;
        }

        pub fn destroy(self: *Self, a: std.mem.Allocator) void {
            self.spool.deinit();
            std.crypto.secureZero(u8, &self.tail);
            a.destroy(self);
        }

        pub fn append(self: *Self, file: std.Io.File, io: std.Io, total: usize, data: []const u8) !void {
            try self.check();
            _ = std.math.add(usize, total, data.len) catch |err| return self.fail(err);
            var pos = total;
            var remaining = data;
            while (remaining.len != 0) {
                const used = pos % page_size;
                const take = @min(page_size - used, remaining.len);
                if (take == page_size) {
                    self.spool.writeBlock(file, io, pos, remaining[0..take]) catch |err| return self.fail(err);
                } else {
                    @memcpy(self.tail[used..][0..take], remaining[0..take]);
                    if (used + take == page_size) self.spool.writeBlock(file, io, pos - used, &self.tail) catch |err| return self.fail(err);
                }
                pos += take;
                remaining = remaining[take..];
            }
        }

        /// The callback borrows each authenticated slice until it returns.
        /// It must not access the file recursively or retain a slice.
        fn visitRange(self: *Self, file: std.Io.File, io: std.Io, total: usize, offset: usize, length: usize, context: anytype, comptime visit: anytype) !void {
            try self.check();
            if (offset > total or length > total - offset) return error.EndOfStream;
            const tail_start = total - total % page_size;
            const end = offset + length;
            var pos = offset;
            while (pos < end and pos < tail_start) {
                const start = pos - pos % page_size;
                const page = self.spool.load(file, io, tail_start, start) catch |err| return self.fail(err);
                const next = @min(end, start + page_size);
                try visit(context, page[pos - start .. next - start]);
                pos = next;
            }
            if (pos < end) try visit(context, self.tail[pos - tail_start .. end - tail_start]);
        }

        pub fn read(self: *Self, file: std.Io.File, io: std.Io, total: usize, offset: usize, out: []u8) !void {
            const Copy = struct {
                fn write(dest: *[]u8, bytes: []const u8) !void {
                    @memcpy(dest.*[0..bytes.len], bytes);
                    dest.* = dest.*[bytes.len..];
                }
            };
            var remaining = out;
            errdefer std.crypto.secureZero(u8, out[0 .. out.len - remaining.len]);
            try self.visitRange(file, io, total, offset, out.len, &remaining, Copy.write);
        }

        pub fn checksum(self: *Self, file: std.Io.File, io: std.Io, total: usize, offset: usize, length: usize, comptime Crc: type) !u32 {
            try self.check();
            const Update = struct {
                fn write(crc: *Crc, bytes: []const u8) !void {
                    crc.update(bytes);
                }
            };
            var crc = Crc.init();
            self.visitRange(file, io, total, offset, length, &crc, Update.write) catch |err| return self.fail(err);
            return crc.final();
        }

        pub fn patch(self: *Self, file: std.Io.File, io: std.Io, total: usize, offset: usize, data: []const u8) !void {
            try self.check();
            if (offset > total or data.len > total - offset) return self.fail(error.EndOfStream);
            const tail_start = total - total % page_size;
            const on_disk = @min(tail_start -| offset, data.len);
            if (on_disk != 0) self.spool.patch(file, io, tail_start, offset, data[0..on_disk]) catch |err| return self.fail(err);
            if (on_disk != data.len) @memcpy(self.tail[offset + on_disk - tail_start ..][0 .. data.len - on_disk], data[on_disk..]);
        }

        /// For owners transferring the sealed file to a reader. Check the
        /// failure even at exact page boundaries where there is no tail I/O.
        fn sealTail(self: *Self, file: std.Io.File, io: std.Io, total: usize) !void {
            try self.check();
            const used = total % page_size;
            if (used != 0) self.spool.writeBlock(file, io, total - used, self.tail[0..used]) catch |err| return self.fail(err);
        }

        /// Move the key and all replay metadata together. Only destruction
        /// is valid on this writer after the handoff, even if rename fails.
        pub fn sealForPublication(self: *Self, file: std.Io.File, io: std.Io, total: usize, destination: *Pages.State) !void {
            try self.sealTail(file, io, total);
            destination.* = self.spool.state;
            self.spool.state.key.deinit();
            self.spool.state.groups = .empty;
            self.spool.state.allocated_groups = 0;
            self.failure = error.ScratchPublished;
        }

        pub fn truncate(self: *Self, file: std.Io.File, io: std.Io, total: usize, length: usize) !void {
            try self.check();
            if (length > total) return error.EndOfStream;
            const tail_bytes = length % page_size;
            const start = length - tail_bytes;
            if (tail_bytes != 0 and start < total - total % page_size)
                self.spool.read(file, io, total - total % page_size, start, self.tail[0..tail_bytes]) catch |err| return self.fail(err);
            self.spool.cached_start = null;
            file.setLength(io, Pages.wireLength(start)) catch |err| return self.fail(err);
        }
    };
}

// Keep raw file creation private. Only authenticated owners can return
// a usable scratch handle. The last owner also cleans up retained names
// when cancellation interrupted the initial unlink.
const PrivateFile = struct {
    allocator: A,
    io: std.Io,
    file: std.Io.File,
    path: ?[]u8,

    fn create(a: A, io: std.Io, directory: []const u8) !PrivateFile {
        var random: [16]u8 = undefined;
        try io.randomSecure(&random);
        var name_buf: [64]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, ".antfly-scratch-{x}", .{random});
        const path = try std.fs.path.join(a, &.{ directory, name });
        errdefer a.free(path);
        const cwd = std.Io.Dir.cwd();
        const file = try cwd.createFile(io, path, .{ .read = true, .exclusive = true, .permissions = .fromMode(0o600) });
        var result: PrivateFile = .{ .allocator = a, .io = io, .file = file, .path = path };
        if (comptime @import("builtin").os.tag != .windows) {
            cwd.deleteFile(io, path) catch return result;
            a.free(path);
            result.path = null;
        }
        return result;
    }

    fn deinit(self: *PrivateFile) void {
        self.file.close(self.io);
        if (self.path) |path| {
            const previous = self.io.swapCancelProtection(.blocked);
            defer _ = self.io.swapCancelProtection(previous);
            std.Io.Dir.cwd().deleteFile(self.io, path) catch {};
            self.allocator.free(path);
        }
        self.* = undefined;
    }
};

/// Append-only, individually authenticated records. Keep references in
/// memory. An offset is consumed before the first write attempt, including
/// partial writes, so retrying cannot reuse a nonce.
pub const RecordFile = struct {
    pub const Ref = struct { offset: u64, len: usize };
    pub const overhead = ScratchKey.tag_len;
    backing: PrivateFile,
    key: ScratchKey,
    end: u64 = 0,

    pub fn create(a: A, io: std.Io, directory: []const u8) !RecordFile {
        var backing = try PrivateFile.create(a, io, directory);
        errdefer backing.deinit();
        return .{ .backing = backing, .key = try ScratchKey.init(io) };
    }

    pub fn deinit(self: *RecordFile) void {
        self.key.deinit();
        self.backing.deinit();
        self.* = undefined;
    }

    pub fn append(self: *RecordFile, data: []const u8) !Ref {
        const ref: Ref = .{ .offset = self.end, .len = data.len };
        const size = try std.math.add(usize, data.len, overhead);
        const wire = try self.backing.allocator.alloc(u8, size);
        defer self.backing.allocator.free(wire);
        self.end = try std.math.add(u64, self.end, size);
        try self.key.writeFrame(self.backing.file, self.backing.io, ref.offset, ref.offset, 0, data, wire);
        return ref;
    }

    pub fn read(self: *const RecordFile, a: A, ref: Ref) ![]u8 {
        const size = std.math.add(usize, ref.len, overhead) catch return error.InvalidRecord;
        if (ref.offset > self.end or size > self.end - ref.offset) return error.InvalidRecord;
        const wire = try a.alloc(u8, size);
        errdefer a.free(wire);
        const data = try self.key.readFrame(self.backing.file, self.backing.io, ref.offset, ref.offset, 0, ref.len, wire, error.InvalidRecord);
        if (ref.len != 0 and a.resize(wire, ref.len)) return data;
        errdefer std.crypto.secureZero(u8, data);
        const result = try a.dupe(u8, data);
        std.crypto.secureZero(u8, data);
        a.free(wire);
        return result;
    }

    pub fn fileForTest(self: *const RecordFile) std.Io.File {
        if (!@import("builtin").is_test) @compileError("raw scratch access is test-only");
        return self.backing.file;
    }
};

/// A disposable, seekable file. The owner supplies placement only. Keep the
/// key, file, and logical end together across rewrites and truncation.
pub fn TemporaryFile(comptime size: usize) type {
    return struct {
        const Self = @This();
        const Buffer = BufferedFile(size);
        backing: PrivateFile,
        buffer: *Buffer,
        length: usize = 0,

        pub fn create(a: A, io: std.Io, directory: []const u8) !Self {
            const buffer = try Buffer.create(a, io);
            errdefer buffer.destroy(a);
            return .{ .backing = try PrivateFile.create(a, io, directory), .buffer = buffer };
        }

        pub fn deinit(self: *Self) void {
            self.buffer.destroy(self.backing.allocator);
            self.backing.deinit();
            self.* = undefined;
        }

        pub fn residentBytes(self: *const Self) usize {
            return @sizeOf(Buffer) + self.buffer.spool.state.rewriteBytes() + if (self.backing.path) |p| p.len else 0;
        }

        pub fn diskLength(length: usize) usize {
            return @intCast(Buffer.wireLength(length - length % size));
        }

        /// Bound both the logical stream and the sealed pages on disk.
        /// An incomplete final page lives entirely in the owner's buffer.
        pub fn maxLogicalLength(limit: u64) u64 {
            const budget = @min(limit, std.math.maxInt(usize));
            return @min(budget, budget / (size + ScratchKey.tag_len) * size + (size - 1));
        }

        pub const Writer = struct {
            interface: std.Io.Writer,
            target: *Self,
            failure: ?anyerror = null,
            closed: bool = false,
            const Frames = @import("authenticated_stream.zig").FrameWriter(Writer, .fixed_blocks, emit);

            fn emit(self: *Writer) !void {
                try self.target.append(self.interface.buffered());
            }

            pub fn end(self: *Writer) !void {
                try Frames.finish(self);
            }
        };

        /// Flush completes the stream only at end(). The caller owns the
        /// nonempty buffer and must clear it even on cancellation.
        pub fn writer(self: *Self, buffer: []u8) Writer {
            std.debug.assert(buffer.len != 0);
            return .{ .target = self, .interface = .{ .buffer = buffer, .vtable = &Writer.Frames.vtable } };
        }

        pub fn check(self: *const Self) !void {
            try self.buffer.check();
        }

        pub fn append(self: *Self, data: []const u8) !void {
            try self.buffer.append(self.backing.file, self.backing.io, self.length, data);
            self.length += data.len;
        }

        pub fn patch(self: *Self, offset: usize, data: []const u8) !void {
            try self.buffer.patch(self.backing.file, self.backing.io, self.length, offset, data);
        }

        pub fn read(self: *Self, offset: usize, out: []u8) !void {
            try self.buffer.read(self.backing.file, self.backing.io, self.length, offset, out);
        }

        pub fn checksum(self: *Self, offset: usize, length: usize, comptime Crc: type) !u32 {
            return self.buffer.checksum(self.backing.file, self.backing.io, self.length, offset, length, Crc);
        }

        /// Reauthenticate every disk page before forwarding it for publication.
        /// The caller must abort the unpublished destination on any error.
        pub fn replay(self: *Self, sink: anytype) !void {
            const Forward = struct {
                fn write(dest: @TypeOf(sink), bytes: []const u8) !void {
                    try dest.appendSlice(bytes);
                }
            };
            self.buffer.spool.cached_start = null;
            try self.buffer.visitRange(self.backing.file, self.backing.io, self.length, 0, self.length, sink, Forward.write);
        }

        pub fn truncate(self: *Self, length: usize) !void {
            try self.buffer.truncate(self.backing.file, self.backing.io, self.length, length);
            self.length = length;
        }

        pub fn sharesKeyForTest(self: *const Self, other: *const Self) bool {
            if (!@import("builtin").is_test) @compileError("scratch key comparison is test-only");
            return std.mem.eql(u8, &self.buffer.spool.state.key.bytes, &other.buffer.spool.state.key.bytes);
        }

        pub fn fileForTest(self: *const Self) std.Io.File {
            if (!@import("builtin").is_test) @compileError("raw scratch access is test-only");
            return self.backing.file;
        }
    };
}

/// Random-access authenticated scratch for one temporary logical file.
/// Each file owns its key, even when the backing store recycles an extent.
/// Tags and the latest page counters stay in memory, so physical offsets
/// and byte quotas need no adjustment and stale ciphertext fails to open.
/// Supply the owning subsystem's errors for invalid or exhausted storage.
/// Use the same allocator for the entire lifetime. The backing file must
/// provide readStored([]u8, u64) !usize and writeStored([]const u8, u64) !void.
/// Only the owner accesses this state. A background writer needs only the
/// prepared ciphertext and its offset.
pub fn ProtectedPages(comptime invalid: anyerror, comptime exhausted: anyerror) type {
    return struct {
        const Self = @This();
        pub const page_size = 4096;
        pub const Page = struct { counter: u64, tag: [ScratchKey.tag_len]u8 };

        key: ScratchKey,
        counter: u64 = 0,
        length: u64 = 0,
        pages: std.ArrayList(Page) = .empty,

        pub fn init(a: A, io: std.Io) !*Self {
            const state = try a.create(Self);
            errdefer a.destroy(state);
            state.* = .{ .key = try ScratchKey.init(io) };
            return state;
        }

        pub fn deinit(self: *Self, a: A) void {
            self.key.deinit();
            self.pages.deinit(a);
            a.destroy(self);
        }

        pub fn residentBytes(self: *const Self) usize {
            return @sizeOf(Self) + self.pages.capacity * @sizeOf(Page);
        }

        fn reserve(self: *Self, a: A, end: u64) !void {
            const count = std.math.divCeil(u64, end, page_size) catch unreachable;
            try self.pages.ensureTotalCapacity(a, std.math.cast(usize, count) orelse return exhausted);
        }

        // Callers check counter space before sealing. A nonce is consumed
        // even if the subsequent write fails or is interrupted.
        fn seal(self: *Self, start: u64, plain: []const u8, cipher: []u8) Page {
            self.counter += 1;
            return .{ .counter = self.counter, .tag = self.key.seal(start, self.counter, plain, cipher) };
        }

        /// Seal an aligned batch of complete new pages in place. All checks
        /// and allocations precede mutation. On success the caller must write
        /// the resulting bytes verbatim and wait for completion before access.
        /// Discard the file and its state if the write cannot be completed.
        pub fn prepareAppend(self: *Self, a: A, bytes: []u8, offset: u64) !void {
            if (offset != self.length or offset % page_size != 0 or bytes.len % page_size != 0) return invalid;
            const end = std.math.add(u64, offset, bytes.len) catch return exhausted;
            if (bytes.len / page_size > std.math.maxInt(u64) - self.counter) return exhausted;
            try self.reserve(a, end);
            var pos: usize = 0;
            while (pos < bytes.len) : (pos += page_size) {
                const part = bytes[pos..][0..page_size];
                const page = self.seal(offset + pos, part, part);
                self.pages.appendAssumeCapacity(page);
            }
            self.length = end;
        }

        pub fn transfer(self: *Self, a: A, file: anytype, comptime writing: bool, bytes: if (writing) []const u8 else []u8, offset: u64) !void {
            errdefer if (!writing) std.crypto.secureZero(u8, bytes);
            const end = std.math.add(u64, offset, bytes.len) catch return exhausted;
            if (offset > self.length or (!writing and end > self.length)) return invalid;
            if (writing) try self.reserve(a, end);
            var plain: [page_size]u8 = undefined;
            defer std.crypto.secureZero(u8, &plain);
            var cipher: [page_size]u8 = undefined;
            var pos: usize = 0;
            while (pos < bytes.len) {
                const at = offset + pos;
                const start = at - at % page_size;
                const within: usize = @intCast(at - start);
                const index: usize = @intCast(start / page_size);
                const n = @min(page_size - within, bytes.len - pos);
                const old: usize = @intCast(@min(page_size, self.length - start));
                const part = bytes[pos..][0..n];
                const partial = within != 0 or n < old;
                if (!writing or partial) {
                    const page = self.pages.items[index];
                    if (try file.readStored(cipher[0..old], start) != old) return invalid;
                    const dest = if (!writing and !partial) part else plain[0..old];
                    self.key.open(start, page.counter, cipher[0..old], page.tag, dest) catch return invalid;
                }
                if (writing) {
                    const len = @max(old, within + n);
                    if (partial) @memcpy(plain[within..][0..n], part);
                    if (self.counter == std.math.maxInt(u64)) return exhausted;
                    const page = self.seal(start, if (partial) plain[0..len] else part, cipher[0..len]);
                    try file.writeStored(cipher[0..len], start);
                    if (index == self.pages.items.len) self.pages.appendAssumeCapacity(page) else self.pages.items[index] = page;
                    self.length = @max(self.length, start + len);
                } else if (partial) @memcpy(part, plain[within..][0..n]);
                pos += n;
            }
        }
    };
}

test "protected spill batch preparation consumes counters and authenticates full pages" {
    const Pages = ProtectedPages(error.InvalidScratch, error.ScratchLimit);
    const size = Pages.page_size;
    const Backing = struct {
        disk: [2 * size]u8 = undefined,
        reject: bool = false,

        pub fn readStored(self: *@This(), out: []u8, offset: u64) !usize {
            @memcpy(out, self.disk[@intCast(offset)..][0..out.len]);
            return out.len;
        }

        pub fn writeStored(self: *@This(), data: []const u8, offset: u64) !void {
            if (self.reject) return error.WriteFailed;
            @memcpy(self.disk[@intCast(offset)..][0..data.len], data);
        }
    };
    const a = std.testing.allocator;
    const state = try Pages.init(a, std.testing.io);
    defer state.deinit(a);
    var batch: [2 * size]u8 = @splat('b');
    try std.testing.expectError(error.InvalidScratch, state.prepareAppend(a, batch[0 .. size - 1], 0));
    try std.testing.expectError(error.InvalidScratch, state.prepareAppend(a, &batch, size));
    state.counter = std.math.maxInt(u64) - 1;
    try std.testing.expectError(error.ScratchLimit, state.prepareAppend(a, &batch, 0));
    try std.testing.expect(std.mem.allEqual(u8, &batch, 'b'));
    try std.testing.expectEqual(0, state.length);
    try std.testing.expectEqual(0, state.pages.items.len);
    state.counter = 0;

    var storage: Backing = .{ .reject = true };
    try std.testing.expectError(error.WriteFailed, state.transfer(a, &storage, true, batch[0..size], 0));
    try std.testing.expectEqual(1, state.counter);
    try std.testing.expectEqual(0, state.length);
    try state.prepareAppend(a, &batch, 0);
    try std.testing.expectEqual(3, state.counter);
    try std.testing.expectEqual(batch.len, state.length);
    try std.testing.expect(!std.mem.eql(u8, batch[0..size], batch[size..]));
    storage.reject = false;
    try storage.writeStored(&batch, 0);

    var out: [2 * size]u8 = undefined;
    try state.transfer(a, &storage, false, &out, 0);
    try std.testing.expect(std.mem.allEqual(u8, &out, 'b'));
    try state.transfer(a, &storage, true, "xy", size - 1);
    try std.testing.expectEqual(5, state.counter);
    try state.transfer(a, &storage, false, &out, 0);
    try std.testing.expectEqualStrings("xy", out[size - 1 .. size + 1]);
    try storage.writeStored(batch[size..], size);
    try std.testing.expectError(error.InvalidScratch, state.transfer(a, &storage, false, &out, 0));
    try std.testing.expect(std.mem.allEqual(u8, &out, 0));
}

test "sequential scratch authenticates a range spanning full blocks and a short tail" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var files: Files = .{ .a = a, .io = io, .dir = tmp.dir };
    defer files.deinit();
    const data = "abcdefghABCDEFGHend";
    var buf: [8 + ScratchKey.tag_len]u8 = undefined;
    {
        var writer = try files.create("range", &buf);
        defer writer.close();
        try writer.interface.writeAll(data);
        try writer.finish();
    }
    try std.testing.expectEqualSlices(u8, &@as([buf.len]u8, @splat(0)), &buf);
    const range = try files.readFileRangeAlloc(a, "range", 6, data.len - 6);
    defer a.free(range);
    try std.testing.expectEqualSlices(u8, data[6..], range);
    {
        const file = try tmp.dir.openFile(io, "range", .{ .mode = .read_write });
        defer file.close(io);
        var wire: [data.len + 3 * ScratchKey.tag_len]u8 = undefined;
        try std.testing.expectEqual(wire.len, try file.readPositionalAll(io, &wire, 0));
        try std.testing.expect(std.mem.indexOf(u8, &wire, data[0..8]) == null);
        wire[wire.len - 1] ^= 1;
        try file.writePositionalAll(io, &wire, 0);
    }
    try std.testing.expectError(error.AuthenticationFailed, files.readFileRangeAlloc(a, "range", 6, data.len - 6));
}

test "sequential scratch invalidates cached readers and erases partial output" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var files: Files = .{ .a = std.testing.allocator, .io = io, .dir = tmp.dir };
    defer files.deinit();
    const data = "abcdefghABCDEFGHend";
    var buf: [8 + ScratchKey.tag_len]u8 = undefined;
    for (0..3) |failure| {
        {
            var writer = try files.create("range", &buf);
            defer writer.close();
            try writer.interface.writeAll(data);
            try writer.finish();
        }
        {
            var cached_buf: [buf.len]u8 = undefined;
            var cached = try files.open("range", &cached_buf);
            defer cached.close();
            var sample: [data.len]u8 = @splat(9);
            try cached.readSliceAll(sample[0..1]);
            try std.testing.expectError(error.EndOfStream, cached.readSliceAll(&sample));
            try cached.readSliceAll(sample[1..2]);
            try std.testing.expectEqualStrings("ab", sample[0..2]);
            if (failure == 0) {
                var damaged = try files.open("range", &buf);
                defer damaged.close();
                const file = try tmp.dir.openFile(io, "range", .{ .mode = .read_write });
                defer file.close(io);
                var tag: [1]u8 = undefined;
                try std.testing.expectEqual(1, try file.readPositionalAll(io, &tag, buf.len * 2 - 1));
                tag[0] ^= 1;
                try file.writePositionalAll(io, &tag, buf.len * 2 - 1);
                try std.testing.expectError(error.AuthenticationFailed, damaged.readSliceAll(&sample));
                try std.testing.expectEqual(0, damaged.pos);
                try std.testing.expect(std.mem.allEqual(u8, sample[0..8], 0));
                try std.testing.expect(std.mem.allEqual(u8, sample[8..], 9));
                try std.testing.expect(std.mem.allEqual(u8, &buf, 0));
            } else {
                if (failure == 1) {
                    const file = try tmp.dir.openFile(io, "range", .{ .mode = .read_write });
                    defer file.close(io);
                    try file.setLength(io, 1);
                } else try tmp.dir.deleteFile(io, "range");
                try std.testing.expectError(error.AuthenticationFailed, files.open("range", &buf));
            }
            try std.testing.expectError(error.AuthenticationFailed, cached.readSliceAll(sample[0..1]));
            try std.testing.expect(std.mem.allEqual(u8, &cached_buf, 0));
            try std.testing.expectError(error.AuthenticationFailed, files.fileSize("range"));
            try std.testing.expectError(error.AuthenticationFailed, files.open("range", &buf));
        }
        files.remove("range");
    }
}

test "temporary scratch binds matching offsets to independent files and owns the logical end" {
    if (comptime @import("builtin").os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(path);
    const File = TemporaryFile(64);
    var first = try File.create(a, io, path);
    defer first.deinit();
    var second = try File.create(a, io, path);
    defer second.deinit();
    const data: [83]u8 = @splat('a');
    try first.append(&data);
    try second.append(&data);
    try first.patch(63, "xyz");
    var out: [3]u8 = undefined;
    try first.read(63, &out);
    try std.testing.expectEqualStrings("xyz", &out);
    try std.testing.expectError(error.EndOfStream, first.truncate(84));
    try std.testing.expectEqual(83, first.length);
    try first.truncate(64);
    try std.testing.expectError(error.EndOfStream, first.read(63, &out));
    try first.append("bc");
    try first.read(63, &out);
    try std.testing.expectEqualStrings("xbc", &out);

    var wire: [File.diskLength(data.len)]u8 = undefined;
    try std.testing.expectEqual(wire.len, try first.fileForTest().readPositionalAll(io, &wire, 0));
    try second.fileForTest().writePositionalAll(io, &wire, 0);
    try std.testing.expectError(error.AuthenticationFailed, second.read(0, &out));
}

test "record scratch consumes failed offsets and authenticates empty and variable lengths" {
    if (comptime @import("builtin").os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(path);
    var records = try RecordFile.create(a, io, path);
    defer records.deinit();
    const empty = try records.append("");
    const Inject = struct {
        fn failAfterWrite(userdata: ?*anyopaque, file: std.Io.File, header: []const u8, data: []const []const u8, splat: usize, offset: u64) std.Io.File.WritePositionalError!usize {
            _ = try std.testing.io.vtable.fileWritePositional(userdata, file, header, data, splat, offset);
            return error.InputOutput;
        }
    };
    {
        var vtable = io.vtable.*;
        vtable.fileWritePositional = Inject.failAfterWrite;
        records.backing.io.vtable = &vtable;
        defer records.backing.io = io;
        try std.testing.expectError(error.InputOutput, records.append("lost"));
    }
    const retry = try records.append("kept");
    try std.testing.expectEqual(2 * RecordFile.overhead + 4, retry.offset);
    const value = try records.read(a, retry);
    defer a.free(value);
    try std.testing.expectEqualStrings("kept", value);
    const zero = try records.read(a, empty);
    defer a.free(zero);
    try std.testing.expectEqual(0, zero.len);
    try std.testing.expectError(error.AuthenticationFailed, records.read(a, .{ .offset = retry.offset, .len = 3 }));
    try std.testing.expectError(error.InvalidRecord, records.read(a, .{ .offset = retry.offset, .len = 5 }));
    try std.testing.expectError(error.InvalidRecord, records.read(a, .{ .offset = 0, .len = std.math.maxInt(usize) }));
    try std.testing.expectError(error.InvalidRecord, records.read(a, .{ .offset = std.math.maxInt(u64), .len = 0 }));
}

test "scratch writer accounts for tags at exact disk boundaries and authenticates replay" {
    if (comptime @import("builtin").os.tag == .freestanding) return error.SkipZigTest;
    const File = TemporaryFile(64);
    for (0..1024) |budget| {
        const limit: usize = @intCast(File.maxLogicalLength(budget));
        try std.testing.expect(limit <= budget and File.diskLength(limit) <= budget);
        try std.testing.expect(limit == budget or File.diskLength(limit + 1) > budget);
    }
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(path);
    var file = try File.create(a, std.testing.io, path);
    defer file.deinit();
    var buffer: [47]u8 = undefined;
    var stream = file.writer(&buffer);
    const input: [193]u8 = @splat('v');
    try stream.interface.writeAll(input[0..33]);
    try stream.interface.flush();
    try stream.interface.writeAll(input[33..]);
    try stream.end();
    try std.testing.expectError(error.WriteFailed, stream.end());
    try std.testing.expectEqual(input.len, file.length);
    try std.testing.expectEqual(File.diskLength(input.len), (try file.fileForTest().stat(std.testing.io)).size);
    var output: [input.len]u8 = undefined;
    try file.read(0, &output);
    try std.testing.expectEqualSlices(u8, &input, &output);
    try file.fileForTest().writePositionalAll(std.testing.io, &@as([80]u8, @splat(0)), 0);
    try std.testing.expectError(error.AuthenticationFailed, file.read(0, &output));
}

test "authenticated scratch visits bounded ranges and rechecks cached pages on publication" {
    if (comptime @import("builtin").os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(path);
    const File = TemporaryFile(64);
    var file = try File.create(a, io, path);
    defer file.deinit();
    const Sink = struct {
        bytes: [147]u8 = undefined,
        used: usize = 0,
        limit: usize = 147,

        fn appendSlice(self: *@This(), data: []const u8) !void {
            if (self.used + data.len > self.limit) return error.NoSpaceLeft;
            @memcpy(self.bytes[self.used..][0..data.len], data);
            self.used += data.len;
        }
    };
    var input: [147]u8 = undefined;
    for (&input, 0..) |*byte, i| byte.* = @intCast(i);
    var sink = Sink{};
    try file.replay(&sink);
    try std.testing.expectEqual(0, sink.used);
    try file.append(&input);
    for ([_]usize{ 0, 1, 63, 64, 65, 127, 128, 129, input.len }) |start| {
        for ([_]usize{ start, @min(start + 1, input.len), input.len }) |end| {
            const n = end - start;
            const crc = try file.checksum(start, n, std.hash.Crc32);
            try std.testing.expectEqual(std.hash.Crc32.hash(input[start..end]), crc);
            var out: [input.len]u8 = undefined;
            try file.read(start, out[0..n]);
            try std.testing.expectEqualSlices(u8, input[start..end], out[0..n]);
        }
    }
    try std.testing.expectError(error.EndOfStream, file.read(input.len, sink.bytes[0..1]));
    sink.limit = 64;
    try std.testing.expectError(error.NoSpaceLeft, file.replay(&sink));
    try std.testing.expectEqual(64, sink.used);
    sink = .{};
    try file.replay(&sink);
    try std.testing.expectEqualSlices(u8, &input, sink.bytes[0..sink.used]);

    _ = try file.checksum(0, 1, std.hash.Crc32);
    try file.fileForTest().writePositionalAll(io, &@as([80]u8, @splat(0)), 0);
    sink = .{};
    try std.testing.expectError(error.AuthenticationFailed, file.replay(&sink));
    try std.testing.expectEqual(0, sink.used);
}

test "scratch rejects all reuse after a failed mutation, checksum or page load" {
    if (comptime @import("builtin").os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(path);
    const Sink = struct {
        fn appendSlice(_: *@This(), _: []const u8) !void {
            return error.UnexpectedOutput;
        }
    };
    const Fault = enum { patch, checksum, truncate, read, replay };
    for (std.enums.values(Fault)) |fault| {
        var file = try TemporaryFile(64).create(a, io, path);
        defer file.deinit();
        try file.append(&@as([128]u8, @splat(3)));
        const raw = file.fileForTest();
        var saved: [1]u8 = undefined;
        try std.testing.expectEqual(1, try raw.readPositionalAll(io, &saved, 80));
        try raw.writePositionalAll(io, &.{saved[0] ^ 1}, 80);
        var sink = Sink{};
        var byte: [1]u8 = undefined;
        switch (fault) {
            .patch => try std.testing.expectError(error.AuthenticationFailed, file.patch(63, "ab")),
            .checksum => try std.testing.expectError(error.EndOfStream, file.checksum(1, std.math.maxInt(usize), std.hash.Crc32)),
            .truncate => try std.testing.expectError(error.AuthenticationFailed, file.truncate(65)),
            .read => {
                var sample: [4]u8 = @splat(9);
                try std.testing.expectError(error.AuthenticationFailed, file.read(62, &sample));
                try std.testing.expectEqualSlices(u8, &.{ 0, 0, 9, 9 }, &sample);
            },
            .replay => {
                try raw.setLength(io, 0);
                try std.testing.expectError(error.EndOfStream, file.replay(&sink));
            },
        }
        try raw.writePositionalAll(io, &saved, 80);
        const expected: anyerror = if (fault == .checksum or fault == .replay) error.EndOfStream else error.AuthenticationFailed;
        try std.testing.expectError(expected, file.append("x"));
        try std.testing.expectError(expected, file.read(0, &byte));
        try std.testing.expectError(expected, file.checksum(0, 0, std.hash.Crc32));
        try std.testing.expectError(expected, file.patch(0, ""));
        try std.testing.expectError(expected, file.truncate(0));
        try std.testing.expectError(expected, file.buffer.sealTail(raw, io, file.length));
        try std.testing.expectError(expected, file.replay(&sink));
    }
}

test "sparse scratch rewrites retain generations across empty groups within a bounded budget" {
    const Pages = BlockSpool(8192);
    var memory: [64 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&memory);
    // Model the last page of an 8 GiB append-only run without creating it.
    const count = 1024 * 1024;
    var spool = Pages{ .allocator = fixed.allocator(), .state = .{
        .key = .{ .bytes = @splat(0) },
        .high_water_blocks = count,
    } };
    defer spool.deinit();
    try std.testing.expectEqual(0, spool.state.rewriteBytes());
    for ([_]usize{ count - 1, 255, 256, 255 }) |page| try spool.beginWrite(page);
    try std.testing.expectEqual(3, spool.state.allocated_groups);
    try std.testing.expect(spool.state.rewriteBytes() <= memory.len);
    try std.testing.expectEqual(2, spool.generation(255));
    try std.testing.expectEqual(1, spool.generation(256));
    try std.testing.expectEqual(0, spool.generation(count / 2));
    try std.testing.expectEqual(1, spool.generation(count - 1));
    try spool.beginWrite(count);
    try std.testing.expectEqual(0, spool.generation(count));
    spool.state.groups.items[0].?[255] = std.math.maxInt(u32);
    try std.testing.expectError(error.Overflow, spool.beginWrite(255));
    try std.testing.expectEqual(std.math.maxInt(u32), spool.generation(255));
}

test "scratch publication transfers rewrite ownership and permanently closes the writer" {
    if (comptime @import("builtin").os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const raw = try tmp.dir.createFile(io, "publish", .{ .read = true });
    defer raw.close(io);
    const writer = try BufferedFile(64).create(a, io);
    defer writer.destroy(a);
    const data = @as([64]u8, @splat('a')) ++ "tail";
    try writer.append(raw, io, 0, data);
    try writer.patch(raw, io, data.len, 63, "XY");
    const bytes = writer.spool.state.rewriteBytes();
    try std.testing.expect(bytes > 0);
    var reader = BlockSpool(64){ .allocator = a, .state = undefined };
    try writer.sealForPublication(raw, io, data.len, &reader.state);
    defer reader.deinit();
    try std.testing.expectEqual(bytes, reader.state.rewriteBytes());
    try std.testing.expectEqual(0, writer.spool.state.rewriteBytes());
    try std.testing.expectError(error.ScratchPublished, writer.append(raw, io, data.len, "x"));
    try std.testing.expectError(error.ScratchPublished, writer.sealForPublication(raw, io, data.len, &reader.state));
    var out: [5]u8 = undefined;
    try reader.read(raw, io, data.len, 63, &out);
    try std.testing.expectEqualStrings("XYail", &out);
}

test "scratch counter allocation failure preserves prior generations and prevents publication" {
    if (comptime @import("builtin").os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const raw = try tmp.dir.createFile(io, "limited", .{ .read = true });
    defer raw.close(io);
    // The directory and first counter group fit. A second group cannot.
    var memory: [1536]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&memory);
    const writer = try BufferedFile(64).createWithStateAllocator(a, fixed.allocator(), io);
    defer writer.destroy(a);
    const page: [64]u8 = @splat(7);
    for (0..257) |i| try writer.append(raw, io, i * page.len, &page);
    const total = 257 * page.len;
    try writer.patch(raw, io, total, 0, "X");
    try std.testing.expectError(error.OutOfMemory, writer.patch(raw, io, total, 256 * page.len, "Y"));
    try std.testing.expectEqual(1, writer.spool.state.generation(0));
    try std.testing.expectEqual(0, writer.spool.state.generation(256));
    var destination: BlockSpool(64).State = undefined;
    try std.testing.expectError(error.OutOfMemory, writer.sealForPublication(raw, io, total, &destination));
}

test "scratch AES-GCM binds high offset and revision bits independently" {
    var key = try ScratchKey.init(std.testing.io);
    defer key.deinit();
    const high = @as(u64, 1) << 63;
    var ciphertext: [4]u8 = undefined;
    const tag = key.seal(high, high, "data", &ciphertext);
    var decoded: [4]u8 = undefined;
    try std.testing.expectError(error.AuthenticationFailed, key.open(0, high, &ciphertext, tag, &decoded));
    try std.testing.expectError(error.AuthenticationFailed, key.open(high, 0, &ciphertext, tag, &decoded));
    try std.testing.expectEqualSlices(u8, &@as([4]u8, @splat(0)), &decoded);
    try key.open(high, high, &ciphertext, tag, &decoded);
    try std.testing.expectEqualStrings("data", &decoded);
}
