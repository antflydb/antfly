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

//! Encrypted filesystem objects keep the fixed metadata at the logical end.
//! A streamed upload can hash and seal each byte once without a plaintext
//! staging file or patching previously authenticated pages.
const std = @import("std");
const types = @import("types.zig");
const A = std.mem.Allocator;
const File = std.Io.File;
const Token = ?types.CancellationToken;
const Key = [32]u8;

pub const Input = union(enum) {
    bytes: []const u8,
    source: types.UploadSource,

    pub fn len(self: Input) u64 {
        return switch (self) {
            .bytes => |b| b.len,
            .source => |s| s.size,
        };
    }
};

pub const Reader = struct {
    file: File,
    length: u64,
    aes256_gcm: bool = false,
    state: ?*anyopaque = null,
    read_fn: *const fn (*anyopaque, u64, []u8) anyerror!void = undefined,
    close_fn: *const fn (A, *anyopaque) void = undefined,

    pub fn deinit(self: Reader, a: A) void {
        if (self.state) |ptr| self.close_fn(a, ptr);
    }

    pub fn readPositionalAll(self: Reader, io: std.Io, out: []u8, offset: u64) !usize {
        if (self.state) |ptr| {
            try self.read_fn(ptr, offset, out);
            return out.len;
        }
        return self.file.readPositionalAll(io, out, offset);
    }
};

const Source = struct {
    file: File,
    io: std.Io,
    size: u64,
    cancellation: Token,
    remaining: ?*u64,

    pub fn len(self: Source) u64 {
        return self.size;
    }
    pub fn readInto(self: Source, offset: u64, out: []u8) !void {
        if (self.cancellation) |token| try token.check();
        if (self.remaining) |budget| {
            if (budget.* < out.len) return error.ArtifactReadBudgetExceeded;
            budget.* -= out.len;
        }
        if (try self.file.readPositionalAll(self.io, out, offset) != out.len) return error.CorruptObject;
    }
};

const Sink = struct {
    out: *std.Io.Writer,
    pub fn append(self: Sink, bytes: []const u8) !void {
        try self.out.writeAll(bytes);
    }
};

pub const Binding = struct {
    bucket: []const u8,
    key: []const u8,

    fn derive(self: Binding, root: *const Key, out: *Key) void {
        var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(root);
        mac.update("antfly/filesystem-object/v1\x00");
        var n: [8]u8 = undefined;
        std.mem.writeInt(u64, &n, self.bucket.len, .little);
        mac.update(&n);
        mac.update(self.bucket);
        mac.update(self.key);
        mac.final(out);
    }
};

pub const Codec = struct {
    key: Key,
    open: *const fn (A, *const Key, Binding, Source) anyerror!Reader,
    write: *const fn (A, std.Io, *const Key, Binding, *std.Io.Writer, Input, []const u8, Token) anyerror![64]u8,

    pub fn create(a: A, comptime pages: type, comptime header_size: usize, comptime encode: fn (*[header_size]u8, u64, usize, []const u8) void, key: *const Key) !*Codec {
        const Adapter = struct {
            const Stats = struct { logical_bytes: u64, physical_bytes: u64 = 0, physical_reads: u64 = 0 };
            const Pinned = pages.ReaderFor(Source, Stats, null);
            fn close(alloc: A, ptr: *anyopaque) void {
                const input: *Pinned = @ptrCast(@alignCast(ptr));
                input.deinit();
                alloc.destroy(input);
            }
            fn read(ptr: *anyopaque, offset: u64, out: []u8) !void {
                const input: *Pinned = @ptrCast(@alignCast(ptr));
                try input.readInto(offset, out);
            }
            fn open(alloc: A, root: *const Key, binding: Binding, source: Source) !Reader {
                var scope = pages.Protection{ .io = source.io, .key = undefined };
                defer scope.deinit();
                binding.derive(root, &scope.key);
                const input = try alloc.create(Pinned);
                errdefer alloc.destroy(input);
                input.* = try Pinned.open(source, &scope, 0);
                return .{ .file = source.file, .length = input.length, .aes256_gcm = input.suite == .aes_256_gcm, .state = input, .read_fn = read, .close_fn = close };
            }
            fn write(alloc: A, io: std.Io, root: *const Key, binding: Binding, out: *std.Io.Writer, input: Input, content_type: []const u8, cancellation: Token) ![64]u8 {
                var scope = pages.Protection{ .io = io, .key = undefined };
                defer scope.deinit();
                binding.derive(root, &scope.key);
                const writer = try alloc.create(pages.WriterFor(Sink));
                defer alloc.destroy(writer);
                try writer.init(.{ .out = out }, &scope, 0);
                defer writer.deinit();
                var hash = std.crypto.hash.sha2.Sha256.init(.{});
                const chunk = pages.batch_blocks * pages.block_len;
                const buf = try alloc.alloc(u8, if (input == .source) @min(input.len(), chunk) else 0);
                defer {
                    std.crypto.secureZero(u8, buf);
                    alloc.free(buf);
                }
                var offset: u64 = 0;
                while (offset < input.len()) {
                    if (cancellation) |token| try token.check();
                    const n: usize = @intCast(@min(input.len() - offset, chunk));
                    const bytes = switch (input) {
                        .bytes => |body| body[@intCast(offset)..][0..n],
                        .source => |source| blk: {
                            try source.readExact(offset, buf[0..n], cancellation);
                            break :blk buf[0..n];
                        },
                    };
                    hash.update(bytes);
                    try writer.append(bytes);
                    offset += n;
                }
                if (input == .source) try input.source.verifyEnd(cancellation);
                const etag = std.fmt.bytesToHex(hash.finalResult(), .lower);
                var fixed: [header_size]u8 = undefined;
                encode(&fixed, input.len(), content_type.len, &etag);
                try writer.append(content_type);
                try writer.append(&fixed);
                try writer.finish();
                return etag;
            }
        };
        const result = try a.create(Codec);
        result.* = .{ .key = key.*, .open = Adapter.open, .write = Adapter.write };
        return result;
    }
    pub fn destroy(self: *Codec, a: A) void {
        std.crypto.secureZero(u8, &self.key);
        a.destroy(self);
    }
};
