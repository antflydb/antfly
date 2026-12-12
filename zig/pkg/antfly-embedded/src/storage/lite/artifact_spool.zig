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
const FileCipher = @import("file_cipher.zig").FileCipher;

pub const block_size = 64 * 1024;
const wire_size = block_size + FileCipher.overhead;
const domain = "antfly/lite/artifact-spool/v1";

pub fn wireLength(length: u64) u64 {
    return length + (std.math.divCeil(u64, length, block_size) catch unreachable) * FileCipher.overhead;
}

pub const Spool = struct {
    key: FileCipher,
    block: [wire_size]u8 = undefined,
    cached_start: ?usize = null,

    pub fn create(allocator: std.mem.Allocator, io: std.Io) !*Spool {
        const spool = try allocator.create(Spool);
        errdefer allocator.destroy(spool);
        spool.* = .{ .key = try FileCipher.create(io) };
        return spool;
    }

    pub fn destroy(self: *Spool, allocator: std.mem.Allocator) void {
        self.key.deinit();
        std.crypto.secureZero(u8, &self.block);
        allocator.destroy(self);
    }

    fn physical(start: usize) u64 {
        std.debug.assert(start % block_size == 0);
        return @as(u64, start / block_size) * wire_size;
    }

    pub fn writeBlock(self: *Spool, file: std.Io.File, io: std.Io, start: usize, data: []const u8) !void {
        std.debug.assert(data.len != 0 and data.len <= block_size);
        self.cached_start = null;
        const wire = self.block[0 .. data.len + FileCipher.overhead];
        try self.key.sealAt(io, domain, start, &[0]u8{}, data, wire);
        try file.writePositionalAll(io, wire, physical(start));
    }

    fn load(self: *Spool, file: std.Io.File, io: std.Io, total: usize, start: usize) ![]u8 {
        const size = @min(total - start, block_size);
        const plain = self.block[0..size];
        if (self.cached_start == start) return plain;
        self.cached_start = null;
        const wire = self.block[0 .. size + FileCipher.overhead];
        if (try file.readPositionalAll(io, wire, physical(start)) != wire.len) return error.EndOfStream;
        try self.key.openAt(domain, start, &[0]u8{}, wire, plain);
        self.cached_start = start;
        return plain;
    }

    pub fn read(self: *Spool, file: std.Io.File, io: std.Io, total: usize, offset: usize, out: []u8) !void {
        if (offset > total or out.len > total - offset) return error.EndOfStream;
        var done: usize = 0;
        while (done < out.len) {
            const at = offset + done;
            const start = at - at % block_size;
            const block = try self.load(file, io, total, start);
            const part = block[at - start ..];
            const amount = @min(part.len, out.len - done);
            @memcpy(out[done..][0..amount], part[0..amount]);
            done += amount;
        }
    }

    pub fn patch(self: *Spool, file: std.Io.File, io: std.Io, total: usize, offset: usize, data: []const u8) !void {
        if (offset > total or data.len > total - offset) return error.InvalidAtomicWriteOffset;
        var done: usize = 0;
        while (done < data.len) {
            const at = offset + done;
            const start = at - at % block_size;
            const block = try self.load(file, io, total, start);
            const part = block[at - start ..];
            const amount = @min(part.len, data.len - done);
            @memcpy(part[0..amount], data[done..][0..amount]);
            try self.writeBlock(file, io, start, block);
            done += amount;
        }
    }
};

/// A private seekable run. Keep the partial final block in memory so short
/// appended ranges can be sealed without repeatedly encrypting the same page.
pub const RunFile = struct {
    spool: Spool,
    tail: [block_size]u8 = undefined,

    pub fn create(a: std.mem.Allocator, io: std.Io) !*RunFile {
        const self = try a.create(RunFile);
        errdefer a.destroy(self);
        self.* = .{ .spool = .{ .key = try FileCipher.create(io) } };
        return self;
    }

    pub fn destroy(self: *RunFile, a: std.mem.Allocator) void {
        self.spool.key.deinit();
        std.crypto.secureZero(u8, &self.spool.block);
        std.crypto.secureZero(u8, &self.tail);
        a.destroy(self);
    }

    pub fn append(self: *RunFile, file: std.Io.File, io: std.Io, total: usize, data: []const u8) !void {
        var pos = total;
        var remaining = data;
        while (remaining.len != 0) {
            const used = pos % block_size;
            const take = @min(block_size - used, remaining.len);
            if (take == block_size) {
                try self.spool.writeBlock(file, io, pos, remaining[0..take]);
            } else {
                @memcpy(self.tail[used..][0..take], remaining[0..take]);
                if (used + take == block_size) try self.spool.writeBlock(file, io, pos - used, &self.tail);
            }
            pos += take;
            remaining = remaining[take..];
        }
    }

    pub fn read(self: *RunFile, file: std.Io.File, io: std.Io, total: usize, offset: usize, out: []u8) !void {
        if (offset > total or out.len > total - offset) return error.EndOfStream;
        const tail_start = total - total % block_size;
        const from_disk = @min(tail_start -| offset, out.len);
        if (from_disk != 0) try self.spool.read(file, io, tail_start, offset, out[0..from_disk]);
        if (from_disk != out.len) @memcpy(out[from_disk..], self.tail[offset + from_disk - tail_start ..][0 .. out.len - from_disk]);
    }

    pub fn patch(self: *RunFile, file: std.Io.File, io: std.Io, total: usize, offset: usize, data: []const u8) !void {
        if (offset > total or data.len > total - offset) return error.EndOfStream;
        const tail_start = total - total % block_size;
        const on_disk = @min(tail_start -| offset, data.len);
        if (on_disk != 0) try self.spool.patch(file, io, tail_start, offset, data[0..on_disk]);
        if (on_disk != data.len) @memcpy(self.tail[offset + on_disk - tail_start ..][0 .. data.len - on_disk], data[on_disk..]);
    }

    pub fn truncate(self: *RunFile, file: std.Io.File, io: std.Io, total: usize, length: usize) !void {
        if (length > total) return error.EndOfStream;
        const tail_bytes = length % block_size;
        const start = length - tail_bytes;
        if (tail_bytes != 0 and start < total - total % block_size)
            try self.spool.read(file, io, total - total % block_size, start, self.tail[0..tail_bytes]);
        self.spool.cached_start = null;
        try file.setLength(io, wireLength(start));
    }
};
