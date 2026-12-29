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

//! A mounted artifact namespace. IDs retain the SHA-256 of the logical
//! contents. The key binds all pages to that ID, including any upload fence.
const std = @import("std");
const local = @import("antfly_local_sources");
const record = local.common_secret_record;
const pages = local.common_authenticated_pages;
const stores = @import("store.zig");
const Token = @import("antfly_cancellation").CancellationToken;
const Allocator = std.mem.Allocator;
const Envelope = record.KeyEnvelope(32, error.InvalidArtifactKey);
pub const marker = "artifact.key";
pub const lock_name = marker ++ ".lock";
const key_scope = "antfly/artifact-store/root/v1";
pub const max_envelope = Envelope.maxEncodedBytes(.{ .scope = key_scope.len });
pub const Dependency = record.KeyDependency;

pub const Config = struct {
    owner: []const u8,
    provider: record.KeyProvider,

    pub fn envelope(self: Config) Envelope {
        return .{ .provider = self.provider, .identity = .{ .scope = key_scope, .key = self.owner, .revision = 1 } };
    }
};

pub const Mount = struct {
    key: [32]u8,
    encoded: []u8,
    dependency: record.KeyDependency,

    pub fn open(a: Allocator, io: std.Io, path: []const u8, config: Config) !Mount {
        const encoded = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(max_envelope));
        errdefer a.free(encoded);
        var result: Mount = .{ .encoded = encoded, .key = undefined, .dependency = undefined };
        result.dependency = try config.envelope().unlock(encoded, &result.key);
        return result;
    }

    pub fn deinit(self: *Mount, a: Allocator) void {
        std.crypto.secureZero(u8, &self.key);
        a.free(self.encoded);
    }

    fn scope(self: *const Mount, io: std.Io, id: []const u8) pages.Protection {
        var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(&self.key);
        mac.update("antfly/artifact-store/object/v1\x00");
        mac.update(id);
        var result: pages.Protection = .{ .io = io, .key = undefined };
        mac.final(&result.key);
        return result;
    }

    pub fn write(self: *const Mount, a: Allocator, io: std.Io, id: []const u8, contents: []const u8, out: *std.Io.Writer, token: Token) !void {
        var protection = self.scope(io, id);
        defer protection.deinit();
        const writer = try a.create(pages.WriterFor(Destination));
        defer a.destroy(writer);
        try writer.init(.{ .out = out }, &protection, 0);
        defer writer.deinit();
        var rest = contents;
        while (rest.len > 0) {
            try token.check();
            const n = @min(rest.len, pages.batch_blocks * pages.block_len);
            try writer.append(rest[0..n]);
            rest = rest[n..];
        }
        try writer.finish();
    }

    /// The destination audit verifies the plaintext digest against the ID
    /// before publication. No plaintext staging file is needed.
    pub fn copyFrom(self: *const Mount, a: Allocator, io: std.Io, id: []const u8, previous: ?*const Mount, file: std.Io.File, out: std.Io.File, scratch: []u8) !void {
        var source = if (previous) |old| try old.reader(file, io, id, .none) else null;
        defer if (source) |*input| input.deinit();
        const length = if (source) |*input| input.length else try file.length(io);
        var protection = self.scope(io, id);
        defer protection.deinit();
        var buffer: [4096]u8 = undefined;
        var output = out.writer(io, &buffer);
        const writer = try a.create(pages.WriterFor(Destination));
        defer a.destroy(writer);
        try writer.init(.{ .out = &output.interface }, &protection, 0);
        defer writer.deinit();
        var offset: u64 = 0;
        while (offset < length) {
            const bytes = scratch[0..@min(scratch.len, length - offset)];
            if (source) |*input| {
                try input.readInto(offset, bytes);
            } else if (try file.readPositionalAll(io, bytes, offset) != bytes.len) return error.SourceFileChanged;
            try writer.append(bytes);
            offset += bytes.len;
        }
        try writer.finish();
        try output.end();
    }

    pub fn reader(self: *const Mount, file: std.Io.File, io: std.Io, id: []const u8, token: Token) !Reader {
        var protection = self.scope(io, id);
        defer protection.deinit();
        const source = Source{ .file = file, .io = io, .size = try file.length(io), .token = token };
        return Reader.open(source, &protection, 0) catch |err| return integrity(err);
    }

    pub fn verify(self: *const Mount, io: std.Io, path: []const u8, id: []const u8, expected: u64, checksum: []const u8, token: Token) !void {
        return self.verifyAt(io, .cwd(), path, id, expected, checksum, token);
    }

    pub fn verifyAt(self: *const Mount, io: std.Io, base: std.Io.Dir, path: []const u8, id: []const u8, expected: u64, checksum: []const u8, token: Token) !void {
        const file = try base.openFile(io, path, .{ .follow_symlinks = false });
        defer file.close(io);
        var input = try self.reader(file, io, id, token);
        defer input.deinit();
        if (input.length != expected) return error.ArtifactIntegrityMismatch;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        var buffer: [64 * 1024]u8 = undefined;
        defer std.crypto.secureZero(u8, &buffer);
        var offset: u64 = 0;
        while (offset < expected) {
            const bytes = buffer[0..@min(buffer.len, expected - offset)];
            input.readInto(offset, bytes) catch |err| return integrity(err);
            hash.update(bytes);
            offset += bytes.len;
        }
        if (!std.mem.eql(u8, &std.fmt.bytesToHex(hash.finalResult(), .lower), checksum)) return error.ArtifactIntegrityMismatch;
        try token.check();
    }

    pub fn read(self: *const Mount, a: Allocator, io: std.Io, path: []const u8, id: []const u8, offset: u64, size: ?usize, expected: ?u64, budget: ?*u64, token: Token) ![]u8 {
        return self.readAt(a, io, .cwd(), path, id, offset, size, expected, budget, token);
    }

    pub fn readAt(self: *const Mount, a: Allocator, io: std.Io, base: std.Io.Dir, path: []const u8, id: []const u8, offset: u64, size: ?usize, expected: ?u64, budget: ?*u64, token: Token) ![]u8 {
        const file = try base.openFile(io, path, .{ .follow_symlinks = false });
        defer file.close(io);
        if (budget) |b| try stores.chargeReadBudget(b, try pages.physicalSize(0));
        var input = try self.reader(file, io, id, token);
        defer input.deinit();
        if (expected) |length| if (input.length != length) return error.ArtifactIntegrityMismatch;
        if (offset > input.length) return error.InvalidRange;
        const n = std.math.cast(usize, if (size) |limit| @min(input.length - offset, limit) else input.length - offset) orelse return error.ArtifactTooLarge;
        // The store already charged logical bytes. Charge page amplification
        // before any body read, including the tags of partially read pages.
        if (budget) |b| try stores.chargeReadBudget(b, input.rangeStats(offset, n).physical_bytes -| n);
        const result = try a.alloc(u8, n);
        errdefer {
            std.crypto.secureZero(u8, result);
            a.free(result);
        }
        input.readInto(offset, result) catch |err| return integrity(err);
        try token.check();
        return result;
    }
};

fn integrity(err: anyerror) anyerror {
    return switch (err) {
        error.AuthenticationFailed, error.InvalidTableFile, error.EndOfStream, error.UnsupportedVersion, error.Overflow => error.ArtifactIntegrityMismatch,
        else => err,
    };
}

const Destination = struct {
    out: *std.Io.Writer,
    pub fn append(self: Destination, bytes: []const u8) !void {
        try self.out.writeAll(bytes);
    }
};

const Source = struct {
    file: std.Io.File,
    io: std.Io,
    size: u64,
    token: Token,
    pub fn len(self: Source) u64 {
        return self.size;
    }
    pub fn readInto(self: Source, offset: u64, out: []u8) !void {
        try self.token.check();
        if (try self.file.readPositionalAll(self.io, out, offset) != out.len) return error.EndOfStream;
    }
};
const Stats = struct { logical_bytes: u64, physical_bytes: u64 = 0, physical_reads: u64 = 0 };
const Reader = pages.ReaderFor(Source, Stats, null);
