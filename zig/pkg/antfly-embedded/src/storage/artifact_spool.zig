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

//! Random-access scratch for one index builder. Only the running builder
//! holds the ephemeral key. Completed blocks can be patched and re-sealed.
const std = @import("std");
const ScratchKey = @import("authenticated_scratch.zig").ScratchKey;

pub const block_size = 64 * 1024;
pub const Spool = BlockSpool(block_size);

pub fn wireLength(length: u64) u64 {
    return Spool.wireLength(length);
}

fn BlockSpool(comptime page_size: usize) type {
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
            key: ScratchKey,

            // An old page at the same offset still has a valid tag under this key.
            // Keep its expected generation outside the file, including offsets
            // reclaimed by compaction. Append-only runs need no generation array.
            high_water_blocks: usize = 0,
            rewrites: std.ArrayListUnmanaged(u32) = .empty,

            pub fn deinit(self: *State, a: std.mem.Allocator) void {
                self.key.deinit();
                self.rewrites.deinit(a);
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
            return if (index < self.state.rewrites.items.len) self.state.rewrites.items[index] else 0;
        }

        fn beginWrite(self: *Self, index: usize) !void {
            if (index > self.state.high_water_blocks) return error.InvalidAtomicWriteOffset;
            if (index == self.state.high_water_blocks) {
                self.state.high_water_blocks += 1;
                return;
            }
            const old = self.state.rewrites.items.len;
            if (old <= index) {
                try self.state.rewrites.resize(self.allocator, index + 1);
                @memset(self.state.rewrites.items[old..], 0);
            }
            // Never reuse a nonce, even when the file write subsequently fails.
            self.state.rewrites.items[index] = try std.math.add(u32, self.state.rewrites.items[index], 1);
        }

        fn physical(start: usize) u64 {
            std.debug.assert(start % page_size == 0);
            return @as(u64, start / page_size) * wire_size;
        }

        pub fn writeBlock(self: *Self, file: std.Io.File, io: std.Io, start: usize, data: []const u8) !void {
            std.debug.assert(data.len != 0 and data.len <= page_size);
            self.cached_start = null;
            const wire = self.block[0 .. data.len + ScratchKey.tag_len];
            const index = start / page_size;
            try self.beginWrite(index);
            // The offset and in-memory generation identify the write under
            // this run's key. Only ciphertext and its tag go to the file.
            const tag = self.state.key.seal(start, self.generation(index), data, wire[0..data.len]);
            wire[data.len..][0..ScratchKey.tag_len].* = tag;
            try file.writePositionalAll(io, wire, physical(start));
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
            const wire = self.block[0 .. size + ScratchKey.tag_len];
            if (try file.readPositionalAll(io, wire, physical(start)) != wire.len) return error.EndOfStream;
            const tag = wire[size..][0..ScratchKey.tag_len].*;
            try self.state.key.open(start, self.generation(start / page_size), wire[0..size], tag, plain);
            self.cached_start = start;
            return plain;
        }

        pub fn read(self: *Self, file: std.Io.File, io: std.Io, total: usize, offset: usize, out: []u8) !void {
            if (offset > total or out.len > total - offset) return error.EndOfStream;
            var done: usize = 0;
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

/// Leave room for the four-way 64 KiB read cache under a 96 KiB limit.
pub const RunFile = BufferedFile(8 * 1024);
/// Atomic artifacts transfer their state to a reader with the same geometry.
pub const ArtifactFile = BufferedFile(block_size);

/// Keep the partial final block in memory so short appends do not
/// repeatedly encrypt the same page.
fn BufferedFile(comptime size: usize) type {
    return struct {
        const Self = @This();
        pub const page_size = size;
        const Pages = BlockSpool(page_size);
        pub const wireLength = Pages.wireLength;
        spool: Pages,
        tail: [page_size]u8 = undefined,

        pub fn create(a: std.mem.Allocator, io: std.Io) !*Self {
            const self = try a.create(Self);
            errdefer a.destroy(self);
            self.* = .{ .spool = .{ .allocator = a, .state = .{ .key = try ScratchKey.init(io) } } };
            return self;
        }

        pub fn destroy(self: *Self, a: std.mem.Allocator) void {
            self.spool.deinit();
            std.crypto.secureZero(u8, &self.tail);
            a.destroy(self);
        }

        pub fn append(self: *Self, file: std.Io.File, io: std.Io, total: usize, data: []const u8) !void {
            var pos = total;
            var remaining = data;
            while (remaining.len != 0) {
                const used = pos % page_size;
                const take = @min(page_size - used, remaining.len);
                if (take == page_size) {
                    try self.spool.writeBlock(file, io, pos, remaining[0..take]);
                } else {
                    @memcpy(self.tail[used..][0..take], remaining[0..take]);
                    if (used + take == page_size) try self.spool.writeBlock(file, io, pos - used, &self.tail);
                }
                pos += take;
                remaining = remaining[take..];
            }
        }

        pub fn read(self: *Self, file: std.Io.File, io: std.Io, total: usize, offset: usize, out: []u8) !void {
            if (offset > total or out.len > total - offset) return error.EndOfStream;
            const tail_start = total - total % page_size;
            const from_disk = @min(tail_start -| offset, out.len);
            if (from_disk != 0) try self.spool.read(file, io, tail_start, offset, out[0..from_disk]);
            if (from_disk != out.len) @memcpy(out[from_disk..], self.tail[offset + from_disk - tail_start ..][0 .. out.len - from_disk]);
        }

        pub fn patch(self: *Self, file: std.Io.File, io: std.Io, total: usize, offset: usize, data: []const u8) !void {
            if (offset > total or data.len > total - offset) return error.EndOfStream;
            const tail_start = total - total % page_size;
            const on_disk = @min(tail_start -| offset, data.len);
            if (on_disk != 0) try self.spool.patch(file, io, tail_start, offset, data[0..on_disk]);
            if (on_disk != data.len) @memcpy(self.tail[offset + on_disk - tail_start ..][0 .. data.len - on_disk], data[on_disk..]);
        }

        pub fn truncate(self: *Self, file: std.Io.File, io: std.Io, total: usize, length: usize) !void {
            if (length > total) return error.EndOfStream;
            const tail_bytes = length % page_size;
            const start = length - tail_bytes;
            if (tail_bytes != 0 and start < total - total % page_size)
                try self.spool.read(file, io, total - total % page_size, start, self.tail[0..tail_bytes]);
            self.spool.cached_start = null;
            try file.setLength(io, Pages.wireLength(start));
        }
    };
}

test "encrypted full text scratch rejects replay after truncation and regrowth" {
    const wire_size = RunFile.page_size + ScratchKey.tag_len;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "run", .{ .read = true });
    defer file.close(io);
    const run = try RunFile.create(a, io);
    defer run.destroy(a);

    const bytes = try a.alloc(u8, 3 * RunFile.page_size);
    defer a.free(bytes);
    @memset(bytes, 'x');
    try run.append(file, io, 0, bytes);
    try std.testing.expectEqual(0, run.spool.state.rewrites.capacity);
    try std.testing.expectEqual(3 * (RunFile.page_size + 16), (try file.stat(io)).size);
    const previous = try a.alloc(u8, wire_size);
    defer a.free(previous);
    try std.testing.expectEqual(previous.len, try file.readPositionalAll(io, previous, 2 * wire_size));

    var sample: [64]u8 = undefined;
    try std.testing.expectEqual(sample.len, try file.readPositionalAll(io, &sample, 0));
    try std.testing.expect(!std.mem.eql(u8, &sample, previous[0..sample.len]));

    // The partial second block moves into the tail. Both the second and
    // third offsets are reused when the compacted run grows again.
    const retained = RunFile.page_size + 37;
    try run.truncate(file, io, bytes.len, retained);
    @memset(bytes[retained .. 2 * RunFile.page_size], 'y');
    try run.append(file, io, retained, bytes[retained..]);
    // The third page has identical plaintext at the same offset. It must
    // use a different nonce after compaction recycled its physical space.
    try std.testing.expectEqual(sample.len, try file.readPositionalAll(io, &sample, 2 * wire_size));
    try std.testing.expect(!std.mem.eql(u8, &sample, previous[0..sample.len]));
    const out = try a.alloc(u8, bytes.len);
    defer a.free(out);
    try run.read(file, io, bytes.len, 0, out);
    try std.testing.expectEqualSlices(u8, bytes, out);
    // Reading the first block evicts the cached third block.
    try run.read(file, io, bytes.len, 0, out[0..1]);
    try file.writePositionalAll(io, previous, 2 * wire_size);
    try std.testing.expectError(error.AuthenticationFailed, run.read(file, io, bytes.len, 2 * RunFile.page_size, out[0..1]));
}
