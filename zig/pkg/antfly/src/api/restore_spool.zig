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

//! Durable, bounded source materialization. Only manifest-declared primary and
//! catalog files are needed to decode rows; fresh targets rebuild projections.
//! Local portable transfer spool. Only complete authenticated frames enter
//! the artifact file. A repository's short intermediate suffix travels in
//! the encrypted, atomically replaced progress record.
const std = @import("std");
const local = @import("antfly_local_sources");
const fs = @import("antfly_runtime_fs").fs_paths;
const native = local.storage_db_native_backup;
const FileCipher = local.storage_lite_file_cipher.FileCipher;
const record = local.common_secret_record;
const FileReader = local.storage_backup_codec.FileReader;
pub const block_bytes = 64 * 1024;
pub const overhead = FileCipher.overhead;
const record_bytes = block_bytes + overhead;
const body_domain = "antfly/restore/spool/body/v1";
pub const key_name = "source.spool.key";
const key_domain = "antfly/restore/spool/key/v1";
const key_payload_bytes = 49;
const Envelope = record.KeyEnvelope(key_payload_bytes, error.InvalidRestoreSourceCheckpoint);

/// The cipher and its public receipt move together into a spool, decoder
/// or retained view. Child files inherit the tree's wrapping authority.
pub const Cipher = struct {
    file: FileCipher,
    registration: record.KeyDependency.Registration,

    pub fn deinit(self: *Cipher) void {
        self.file.deinit();
        self.registration.deinit();
    }

    pub fn sealAt(self: *const Cipher, io: std.Io, comptime domain: []const u8, offset: u64, binding: anytype, plaintext: []const u8, stored: []u8) !void {
        return self.file.sealAt(io, domain, offset, binding, plaintext, stored);
    }

    pub fn openAt(self: *const Cipher, comptime domain: []const u8, offset: u64, binding: anytype, stored: []const u8, plain: []u8) !void {
        return self.file.openAt(domain, offset, binding, stored, plain);
    }
};

fn envelope(provider: record.KeyProvider, owner: []const u8) Envelope {
    return .{ .provider = provider, .identity = .{ .scope = key_domain, .key = owner, .revision = 1 } };
}

fn unlock(binding: Envelope, bytes: []const u8, secret: *[key_payload_bytes]u8) !record.KeyDependency {
    const dependency = binding.unlock(bytes, secret) catch |err| switch (err) {
        error.UnsupportedVersion => return error.InvalidRestoreSourceCheckpoint,
        else => return err,
    };
    if (secret[0] != 2) return error.InvalidRestoreSourceCheckpoint;
    return dependency;
}

const max_key_bytes = Envelope.maxEncodedBytes(.{ .scope = key_domain.len });
const Buffer = struct {
    sealed: [record_bytes]u8 = undefined,
    plain: [block_bytes]u8 = undefined,
};

pub fn ownerForScope(digest: [32]u8, primary_owner: []const u8) [64]u8 {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly/restore-portable-decoder/v1\x00");
    hash.update(&digest);
    hash.update(primary_owner);
    return std.fmt.bytesToHex(hash.finalResult(), .lower);
}

/// Read-only retirement audit. Never create a missing spool or key.
pub fn verifyEnvelope(alloc: std.mem.Allocator, io: std.Io, path: []const u8, primary_owner: []const u8, scope: [32]u8, keyring: []const u8) ![]u8 {
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = alloc, .io = io, .path = keyring };
    const owner = ownerForScope(scope, primary_owner);
    const bytes = try native.readFileAlloc(alloc, io, path, max_key_bytes);
    defer alloc.free(bytes);
    var secret: [key_payload_bytes]u8 = undefined;
    defer std.crypto.secureZero(u8, &secret);
    const dependency = try unlock(envelope(ring.provider(), &owner), bytes, &secret);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    return dependency.reportJson(alloc, .restore_spool, .{
        .format = "restore_spool_key",
        .sha256 = std.fmt.bytesToHex(digest, .lower)[0..],
    }, .{});
}

/// Open the wrapping-key-backed cipher before opening its authenticated work
/// file. A missing envelope for an existing file is a recovery error.
pub fn openCipher(alloc: std.mem.Allocator, io: std.Io, root: []const u8, protected_path: []const u8, managed: local.common_directory_key.Managed) !Cipher {
    const key_path = try std.fs.path.join(alloc, &.{ root, key_name });
    defer alloc.free(key_path);
    const binding = envelope(managed.provider, managed.owner);
    const existing = native.readFileAlloc(alloc, io, key_path, max_key_bytes) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    if (existing) |bytes| {
        defer alloc.free(bytes);
        var secret: [key_payload_bytes]u8 = undefined;
        defer std.crypto.secureZero(u8, &secret);
        const dependency = try unlock(binding, bytes, &secret);
        const registration = try dependency.register(alloc);
        return .{
            .file = .{ .file_id = secret[1..17].*, .key = secret[17..49].*, .suite = .aes256_gcm },
            .registration = registration,
        };
    }
    if (try present(io, protected_path)) return error.InvalidRestoreSourceCheckpoint;
    var cipher = try FileCipher.createWithSuite(io, .aes256_gcm);
    defer cipher.deinit();
    var secret: [key_payload_bytes]u8 = undefined;
    defer std.crypto.secureZero(u8, &secret);
    secret[0] = 2;
    secret[1..17].* = cipher.file_id;
    secret[17..49].* = cipher.key;
    const wrapped = try binding.wrapTracked(alloc, io, &secret);
    defer alloc.free(wrapped.encoded);
    var registration = try wrapped.dependency.register(alloc);
    errdefer registration.deinit();
    const proposed = try std.fs.path.join(alloc, &.{ root, key_name ++ ".next" });
    defer alloc.free(proposed);
    _ = try native.writeFileDurable(io, proposed, wrapped.encoded);
    try std.Io.Dir.rename(.cwd(), proposed, .cwd(), key_path, io);
    try fs.syncDirPortable(io, root);
    return .{ .file = cipher, .registration = registration };
}

pub fn requireUnprotected(alloc: std.mem.Allocator, io: std.Io, root: []const u8, protected_path: []const u8) !void {
    const key_path = try std.fs.path.join(alloc, &.{ root, key_name });
    defer alloc.free(key_path);
    if (try present(io, key_path) or try present(io, protected_path)) return error.LsmDirectoryKeyRequired;
}

fn present(io: std.Io, path: []const u8) !bool {
    _ = std.Io.Dir.cwd().statFile(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    return true;
}

pub const Spool = struct {
    file: std.Io.File,
    io: std.Io,
    total: u64,
    alloc: std.mem.Allocator,
    cipher: ?Cipher = null,
    buffer: ?*Buffer = null,
    cached_block: ?u64 = null,

    pub fn open(alloc: std.mem.Allocator, io: std.Io, root: []const u8, total: u64, key: ?local.common_directory_key.Managed) !Spool {
        const path = try std.fs.path.join(alloc, &.{ root, if (key == null) "source.afb" else "source.afb.enc" });
        defer alloc.free(path);
        var cipher: ?Cipher = if (key) |managed| try openCipher(alloc, io, root, path, managed) else unprotected: {
            const protected_path = try std.fs.path.join(alloc, &.{ root, "source.afb.enc" });
            defer alloc.free(protected_path);
            try requireUnprotected(alloc, io, root, protected_path);
            break :unprotected null;
        };
        errdefer if (cipher) |*value| value.deinit();
        const buffer = if (key != null) try alloc.create(Buffer) else null;
        errdefer if (buffer) |owned| alloc.destroy(owned);
        const file = try fs.createFilePortable(io, path, .{ .read = true, .truncate = false, .permissions = .fromMode(0o600) });
        return .{ .file = file, .io = io, .total = total, .alloc = alloc, .cipher = cipher, .buffer = buffer };
    }

    /// Each staged file has its own cipher under the one wrapped tree key.
    pub fn openTreeFile(alloc: std.mem.Allocator, io: std.Io, path: []const u8, total: u64, tree: *const Cipher, identity: []const u8, read_only: bool) !Spool {
        var cipher: FileCipher = .{ .file_id = tree.file.file_id, .key = undefined, .suite = tree.file.suite };
        defer cipher.deinit();
        var derive = std.crypto.auth.hmac.sha2.HmacSha256.init(&tree.file.key);
        defer std.crypto.secureZero(u8, std.mem.asBytes(&derive));
        derive.update("antfly/restore/vector-file/v1\x00");
        derive.update(identity);
        derive.final(&cipher.key);

        const buffer = try alloc.create(Buffer);
        errdefer alloc.destroy(buffer);
        const file = if (read_only)
            try std.Io.Dir.cwd().openFile(io, path, .{ .follow_symlinks = false, .allow_directory = false })
        else
            try fs.createFilePortable(io, path, .{ .read = true, .truncate = false, .permissions = .fromMode(0o600) });
        errdefer file.close(io);
        const registration = try tree.registration.value.register(alloc);
        var spool: Spool = .{
            .file = file,
            .io = io,
            .total = total,
            .alloc = alloc,
            .cipher = .{ .file = cipher, .registration = registration },
            .buffer = buffer,
        };
        errdefer if (spool.cipher) |*key| key.deinit();
        if (read_only) {
            const info = try file.stat(io);
            if (info.kind != .file or info.size != try spool.physicalSize(total)) return error.InvalidRestoreSourceCheckpoint;
        }
        return spool;
    }

    pub fn deinit(self: *Spool) void {
        self.file.close(self.io);
        if (self.cipher) |*cipher| cipher.deinit();
        if (self.buffer) |buffer| {
            std.crypto.secureZero(u8, &buffer.plain);
            self.alloc.destroy(buffer);
        }
    }

    pub fn physicalSize(self: *const Spool, offset: u64) !u64 {
        if (offset > self.total) return error.InvalidRestoreSourceCheckpoint;
        if (self.cipher == null) return offset;
        const complete_blocks = offset / block_bytes;
        const full_size = try std.math.mul(u64, complete_blocks, record_bytes);
        const tail = offset % block_bytes;
        return if (tail != 0 and offset == self.total) try std.math.add(u64, full_size, tail + overhead) else full_size;
    }

    /// The supplied tail contains the acknowledged short frame, recovered
    /// from progress. It remains recoverable until the caller commits progress.
    pub fn append(self: *Spool, offset: u64, bytes: []const u8, tail: []u8) !usize {
        if (bytes.len == 0 or offset > self.total or bytes.len > self.total - offset)
            return error.InvalidRestoreSourceCheckpoint;
        if (self.cipher == null) {
            try self.file.writePositionalAll(self.io, bytes, offset);
            return 0;
        }
        const buffer = self.buffer.?;
        const prefix: usize = @intCast(offset % block_bytes);
        if (tail.len != 0 and tail.len != block_bytes or (prefix != 0 and tail.len == 0)) return error.InvalidRestoreSourceCheckpoint;
        var pending = bytes;
        var position = offset - prefix;
        if (prefix != 0) {
            const added = @min(block_bytes - prefix, pending.len);
            @memcpy(tail[prefix..][0..added], pending[0..added]);
            pending = pending[added..];
            const length = prefix + added;
            if (length < block_bytes and position + length != self.total) return length;
            try self.writeFrame(position, tail[0..length], &buffer.sealed);
            position += length;
        }
        while (pending.len != 0) {
            const length = @min(pending.len, block_bytes);
            if (length < block_bytes and position + length != self.total) {
                if (tail.len == 0) return error.InvalidRestoreSourceCheckpoint;
                @memcpy(tail[0..length], pending);
                return length;
            }
            try self.writeFrame(position, pending[0..length], &buffer.sealed);
            pending = pending[length..];
            position += length;
        }
        return 0;
    }

    fn writeFrame(self: *Spool, offset: u64, plain: []const u8, storage: *[record_bytes]u8) !void {
        const sealed = storage[0 .. plain.len + overhead];
        try self.cipher.?.sealAt(self.io, body_domain, offset, &[0]u8{}, plain, sealed);
        try self.file.writePositionalAll(self.io, sealed, try self.physicalSize(offset));
        self.cached_block = null;
    }

    /// Borrow for one verification step. The open spool owns the lifetime
    /// and the authenticated dependency of both data and verifier progress.
    pub fn verifierKey(self: *const Spool) ?*const FileCipher {
        return if (self.cipher) |*cipher| &cipher.file else null;
    }

    pub fn reader(self: *Spool) FileReader {
        var raw = FileReader.init(self.io, self.file, self.total);
        if (self.cipher != null) raw.view = .{ .context = self, .read = readView };
        return raw;
    }

    fn readView(ptr: *anyopaque, output: []u8, offset: u64) anyerror!usize {
        const self: *Spool = @ptrCast(@alignCast(ptr));
        if (offset >= self.total) return 0;
        const out = output[0..@min(output.len, self.total - offset)];
        const buffer = self.buffer.?;
        var cursor: usize = 0;
        while (cursor < out.len) {
            const position = offset + cursor;
            const start = position - position % block_bytes;
            const length: usize = @intCast(@min(block_bytes, self.total - start));
            const skip: usize = @intCast(position - start);
            if (self.cached_block != start) {
                self.cached_block = null;
                const sealed = buffer.sealed[0 .. length + overhead];
                if (try self.file.readPositionalAll(self.io, sealed, try self.physicalSize(start)) != sealed.len)
                    return error.SourceSnapshotCorrupt;
                self.cipher.?.openAt(body_domain, start, &[0]u8{}, sealed, buffer.plain[0..length]) catch return error.SourceSnapshotCorrupt;
                self.cached_block = start;
            }
            const count = @min(length - skip, out.len - cursor);
            @memcpy(out[cursor..][0..count], buffer.plain[skip..][0..count]);
            cursor += count;
        }
        return out.len;
    }
};
