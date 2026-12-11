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

//! Bounded authenticated records for a local immutable Raft checkpoint. Each
//! file gets fresh key material bound to an independently supplied replica owner
//! and Raft cut. Retained links continue to open after the replica is removed.
const std = @import("std");
const record = @import("../common/secret_record.zig");
const keyring = @import("../common/secret_keyring.zig");
pub const Cipher = @import("lite/file_cipher.zig").FileCipher;
const Sha = std.crypto.hash.sha2.Sha256;
pub const block_bytes = 64 * 1024;
pub const max_wrapped = record.header_bytes + 3 * 1024 + record.max_wrapped_key_bytes + 48 + 16;
pub const header_domain = "antfly/raft/snapshot/receipt/v1";
pub const manifest_domain = "antfly/raft/snapshot/manifest/v1";
pub const body_domain = "antfly/raft/snapshot/body/v1";

pub const Config = struct {
    owner: []const u8,
    keyring_path: []const u8,
    wrapping_key_id: ?[]const u8 = null,

    pub fn clone(self: Config, a: std.mem.Allocator) !Config {
        const owner = try a.dupe(u8, self.owner);
        errdefer a.free(owner);
        const keyring_path = try a.dupe(u8, self.keyring_path);
        errdefer a.free(keyring_path);
        return .{
            .owner = owner,
            .keyring_path = keyring_path,
            .wrapping_key_id = if (self.wrapping_key_id) |id| try a.dupe(u8, id) else null,
        };
    }
    pub fn free(self: Config, a: std.mem.Allocator) void {
        a.free(self.owner);
        a.free(self.keyring_path);
        if (self.wrapping_key_id) |id| a.free(id);
    }
};

fn binding(config: Config, index: u64, term: u64) ![64]u8 {
    if (config.owner.len == 0 or config.keyring_path.len == 0 or index == 0 or term == 0) return error.InvalidSnapshotRetention;
    var hash = Sha.init(.{});
    hash.update("antfly/raft/snapshot/replica-cut/v1\x00");
    var cut: [16]u8 = undefined;
    std.mem.writeInt(u64, cut[0..8], index, .little);
    std.mem.writeInt(u64, cut[8..16], term, .little);
    hash.update(&cut);
    hash.update(config.owner);
    return std.fmt.bytesToHex(hash.finalResult(), .lower);
}

pub fn wrap(a: std.mem.Allocator, io: std.Io, config: Config, index: u64, term: u64, cipher: *const Cipher) ![]u8 {
    const id = try binding(config, index, term);
    var ring: keyring.Keyring = .{ .alloc = a, .io = io, .path = config.keyring_path, .wrapping_key_id = config.wrapping_key_id };
    var plain: [48]u8 = undefined;
    defer std.crypto.secureZero(u8, &plain);
    plain[0..16].* = cipher.file_id;
    plain[16..48].* = cipher.key;
    return record.seal(a, io, ring.provider(), .{ .scope = "antfly/raft/snapshot/file-key/v1", .key = &id, .revision = 1 }, &plain);
}

pub fn unlock(a: std.mem.Allocator, io: std.Io, config: Config, index: u64, term: u64, wrapped: []const u8) !Cipher {
    if (wrapped.len > max_wrapped or (try record.decode(wrapped)).ciphertext.len != 48) return error.InvalidSnapshotPayloadHeader;
    const id = try binding(config, index, term);
    var ring: keyring.Keyring = .{ .alloc = a, .io = io, .path = config.keyring_path };
    var plain = try record.open(a, ring.provider(), .{ .scope = "antfly/raft/snapshot/file-key/v1", .key = &id, .revision = 1 }, wrapped);
    defer plain.deinit(a);
    return .{ .file_id = plain.bytes[0..16].*, .key = plain.bytes[16..48].* };
}

/// A source may flush between arbitrary writes. Only finish emits a short
/// final chunk, which keeps offsets and authenticated lengths deterministic.
pub const BlockWriter = struct {
    io: std.Io,
    cipher: *const Cipher,
    output: *std.Io.Writer,
    written: u64 = 0,
    limit: u64,
    interface: std.Io.Writer,
    buffer: [block_bytes + Cipher.overhead]u8 = undefined,
    failure: ?anyerror = null,

    pub fn init(self: *BlockWriter, io: std.Io, cipher: *const Cipher, output: *std.Io.Writer, limit: u64) void {
        self.* = .{ .io = io, .cipher = cipher, .output = output, .limit = limit, .interface = .{ .vtable = &.{ .drain = drain, .flush = hold }, .buffer = self.buffer[0..block_bytes] } };
    }

    fn hold(_: *std.Io.Writer) std.Io.Writer.Error!void {}

    fn emit(self: *BlockWriter) !void {
        const n = self.interface.end;
        if (n > self.limit - self.written) return error.SnapshotArtifactSizeMismatch;
        if (n == 0) return;
        const sealed = self.buffer[0 .. n + Cipher.overhead];
        try self.cipher.sealAt(self.io, body_domain, self.written, &[0]u8{}, self.buffer[0..n], sealed);
        try self.output.writeAll(sealed);
        self.written += n;
        self.interface.end = 0;
    }

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *BlockWriter = @fieldParentPtr("interface", w);
        if (self.failure != null) return error.WriteFailed;
        if (w.end == w.buffer.len) self.emit() catch |err| {
            self.failure = err;
            return error.WriteFailed;
        };
        for (data, 0..) |part, i| {
            if (part.len == 0 or (i + 1 == data.len and splat == 0)) continue;
            const n = @min(w.buffer.len - w.end, part.len);
            @memcpy(w.buffer[w.end..][0..n], part[0..n]);
            w.end += n;
            return n;
        }
        return 0;
    }

    pub fn finish(self: *BlockWriter) !void {
        if (self.failure) |err| return err;
        try self.emit();
        if (self.written != self.limit) return error.SnapshotArtifactSizeMismatch;
    }

    pub fn deinit(self: *BlockWriter) void {
        std.crypto.secureZero(u8, &self.buffer);
    }
};
