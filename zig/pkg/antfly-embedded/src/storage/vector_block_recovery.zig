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

//! Offline reconstruction of immutable, authored float32 source vectors.
//! A CRC selects potential donors. The original logical artifact identity
//! authorizes each replacement before any output file can become visible.
const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const block = @import("antfly_vectorindex").vector_block;
const payload = @import("artifact_payload.zig");
const codec = @import("db/enrichment/artifact_codec.zig");
const Allocator = std.mem.Allocator;

const Damage = struct {
    digest: payload.Digest,
    offset: usize,
    len: usize,
    crc: u32,
    recovered: bool = false,
};

const Plan = struct {
    alloc: Allocator,
    damage: std.ArrayList(Damage) = .empty,
    by_digest: std.AutoHashMapUnmanaged(payload.Digest, ?[]u8) = .empty,
    remaining: usize = 0,

    fn deinit(self: *Plan) void {
        var keys = self.by_digest.valueIterator();
        while (keys.next()) |slot| if (slot.*) |key| self.alloc.free(key);
        self.damage.deinit(self.alloc);
        self.by_digest.deinit(self.alloc);
    }

    fn inspect(self: *Plan, reader: block.Reader) !void {
        if (reader.encoding != .float32) return error.ExpectedFloat32SourceBlock;
        for (0..reader.count) |i| {
            _ = reader.entryAt(i) catch |err| {
                if (err != error.VectorBlockPayloadChecksumMismatch) return err;
                const loc = (try reader.locationAt(i)).vector;
                const key = reader.sourceIdentityAt(i).key;
                if (key.len != 32 or loc.scale != 1 or loc.residual_len != 0) return error.InvalidVectorReference;
                const digest = key[0..32].*;
                try self.damage.append(self.alloc, .{ .digest = digest, .offset = loc.vector_offset, .len = loc.vector_len, .crc = loc.vector_checksum });
                try self.by_digest.put(self.alloc, digest, null);
                continue;
            };
        }
        self.remaining = self.damage.items.len;
        stable_sort.sort(Damage, self.damage.items, {}, struct {
            fn less(_: void, a: Damage, b: Damage) bool {
                return a.crc < b.crc;
            }
        }.less);
    }

    fn consume(self: *Plan, io: std.Io, reader: block.Reader, output: ?std.Io.File) !void {
        const staged = output orelse {
            if (reader.encoding != .artifact_reference) return;
            for (0..reader.count) |i| {
                const found = try reader.locationAt(i);
                if (found != .vector) continue;
                const loc = found.vector;
                const digest = reader.data[loc.vector_offset..][0..32].*;
                const key = self.by_digest.getPtr(digest) orelse continue;
                const ref = try reader.entryAt(i);
                if (key.*) |old| {
                    if (!std.mem.eql(u8, old, ref.key)) return error.ConflictingVectorReferences;
                } else key.* = try self.alloc.dupe(u8, ref.key);
            }
            return;
        };
        if (reader.encoding != .float32) return;
        for (0..reader.count) |i| {
            if (self.remaining == 0) break;
            const found = try reader.locationAt(i);
            if (found != .vector) continue;
            const loc = found.vector;
            const first = std.sort.lowerBound(Damage, self.damage.items, loc.vector_checksum, struct {
                fn order(crc: u32, d: Damage) std.math.Order {
                    return std.math.order(crc, d.crc);
                }
            }.order);
            for (self.damage.items[first..]) |*d| {
                if (d.crc != loc.vector_checksum) break;
                if (d.recovered or d.len != loc.vector_len or loc.scale != 1) continue;
                const key = self.by_digest.get(d.digest).? orelse continue;
                const donor = reader.entryAt(i) catch |err| {
                    if (err == error.VectorBlockPayloadChecksumMismatch) continue;
                    return err;
                };
                const scratch = try self.alloc.alloc(f32, loc.dims);
                defer self.alloc.free(scratch);
                const vector = try donor.value.vector.decodeExactInto(scratch);
                const envelope = try codec.encodeAuthoredDenseEmbeddingAlloc(self.alloc, vector);
                defer self.alloc.free(envelope);
                const reference = try payload.Reference.forArtifact(key, envelope);
                if (!std.mem.eql(u8, &reference.digest, &d.digest)) continue;
                try staged.writePositionalAll(io, donor.value.vector.bytes, d.offset);
                d.recovered = true;
                self.remaining -= 1;
            }
        }
    }

    fn scan(self: *Plan, io: std.Io, dirname: []const u8, output: ?std.Io.File) !void {
        var dir = try std.Io.Dir.cwd().openDir(io, dirname, .{ .iterate = true });
        defer dir.close(io);
        var files = dir.iterate();
        while (try files.next(io)) |entry| {
            if (self.remaining == 0) break;
            if (entry.kind != .file or !std.mem.endsWith(u8, entry.name, ".afvb")) continue;
            const file = try dir.openFile(io, entry.name, .{});
            defer file.close(io);
            var mapping = try mapBlock(io, file);
            defer mapping.destroy(io);
            try self.consume(io, try block.Reader.init(mapping.memory), output);
        }
    }
};

fn mapBlock(io: std.Io, file: std.Io.File) !std.Io.File.MemoryMap {
    const length = std.math.cast(usize, try file.length(io)) orelse return error.FileTooBig;
    if (length == 0) return error.CorruptedVectorBlock;
    return file.createMemoryMap(io, .{ .len = length, .protection = .{ .read = true }, .populate = false });
}

/// Inputs may be read-only snapshots. Patch a temporary file through its own
/// descriptor and verify it before publishing it at a previously unused name.
pub fn recover(alloc: Allocator, io: std.Io, target: []const u8, references: []const u8, donors: []const u8, output: []const u8) !usize {
    const cwd = std.Io.Dir.cwd();
    const input = try cwd.openFile(io, target, .{});
    defer input.close(io);
    var original = try mapBlock(io, input);
    defer original.destroy(io);
    var plan = Plan{ .alloc = alloc };
    defer plan.deinit();
    try plan.inspect(try block.Reader.init(original.memory));
    if (plan.remaining == 0) return error.BlockAlreadyHealthy;
    try plan.scan(io, references, null);

    var dir = try cwd.openDir(io, std.fs.path.dirname(output) orelse ".", .{});
    defer dir.close(io);
    var nonce: u64 = undefined;
    io.random(std.mem.asBytes(&nonce));
    const temporary: []const u8 = ".recover-" ++ std.fmt.hex(nonce);
    const destination = std.fs.path.basename(output);
    if (std.mem.eql(u8, temporary, destination)) return error.PathAlreadyExists;
    const staged = try dir.createFile(io, temporary, .{ .read = true, .exclusive = true, .permissions = .fromMode(0o600) });
    errdefer dir.deleteFile(io, temporary) catch {};
    {
        defer staged.close(io);
        try staged.writeStreamingAll(io, original.memory);
        try plan.scan(io, donors, staged);
        if (plan.remaining != 0) return error.NoAuthenticatedVectorDonor;
        var mapping = try mapBlock(io, staged);
        defer mapping.destroy(io);
        const verified = try block.Reader.init(mapping.memory);
        for (0..verified.count) |i| _ = try verified.entryAt(i);
        try staged.sync(io);
    }
    try dir.renamePreserve(temporary, dir, destination, io);
    return plan.damage.items.len;
}
