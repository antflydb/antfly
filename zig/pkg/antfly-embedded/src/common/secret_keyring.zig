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

//! Mounted bootstrap keyring. Reloaded per operation so atomic file replacement
//! can rotate the active wrapping key while retaining previous decrypt keys.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const record = @import("secret_record.zig");
const contract = @import("secret_contract.zig");
const XChaCha = std.crypto.aead.chacha_poly.XChaCha20Poly1305;
const Aes = std.crypto.aead.aes_gcm.Aes256Gcm;
const Hkdf = std.crypto.kdf.hkdf.Hkdf(std.crypto.auth.hmac.sha2.HmacSha384);
const legacy_wrapped_len = XChaCha.nonce_length + @sizeOf(record.DataKey) + XChaCha.tag_length;
const aes_prefix = "AFKW\x01";
const aes_salt_len = 24;
const aes_header_len = aes_prefix.len + aes_salt_len;
const aes_cipher_end = aes_header_len + @sizeOf(record.DataKey);
const aes_wrapped_len = aes_cipher_end + Aes.tag_length;
const aes_nonce: [Aes.nonce_length]u8 = @splat(0);

const kms = @import("antfly_credentials").kms;
/// One KMS unwrap per mounted owner and exact wrapping context. Each open
/// still loads the current keyring and authenticates the complete record.
/// The owner joins all borrowers before clearing this slot.
pub const KmsMount = struct {
    io: std.Io,
    mutex: std.Io.Mutex = .init,
    binding: ?[32]u8 = null,
    key: record.DataKey = @splat(0),

    pub fn deinit(self: *KmsMount) void {
        std.crypto.secureZero(u8, &self.key);
        self.binding = null;
    }

    /// One envelope per attempt. Defer finish before opening the marker.
    /// A miss holds the slot until the caller authenticates the record
    /// and verifies its expected namespace. Hits authenticate in parallel.
    pub const Attempt = struct {
        mount: ?*KmsMount,
        state: enum { unused, hit, locked } = .unused,

        pub fn finish(self: *Attempt, accepted: bool) void {
            const mount = self.mount orelse return;
            if (accepted and self.state == .hit) return;
            if (self.state != .locked) mount.mutex.lockUncancelable(mount.io);
            defer mount.mutex.unlock(mount.io);
            // Missing or invalid input, including failures before unwrap,
            // and a switch to a local provider all retire the old key.
            if (!accepted or self.state == .unused) mount.deinit();
        }
    };

    fn unwrap(self: *KmsMount, attempt: *Attempt, ring: *Keyring, loaded: *const Keyring.Loaded, associated: []const u8, bytes: []const u8, out: *record.DataKey) !void {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/kms-mount/v1\x00");
        for ([_][]const u8{ ring.path, loaded.raw, associated, bytes }) |field| {
            hash.update(&std.mem.toBytes(@as(u64, field.len)));
            hash.update(field);
        }
        const binding = hash.finalResult();
        // Coalesce simultaneous cold opens. No lock is held during object I/O.
        if (attempt.state != .unused) return error.InvalidArgument;
        self.mutex.lockUncancelable(self.io);
        attempt.state = .locked;
        if (self.binding) |old| {
            if (std.crypto.timing_safe.eql([32]u8, old, binding)) {
                out.* = self.key;
                attempt.state = .hit;
                self.mutex.unlock(self.io);
                return;
            }
            self.deinit();
        }
        errdefer std.crypto.secureZero(u8, out);
        try kms.unwrap(ring.alloc, ring.io, loaded.entry.aws_kms.?, loaded.entry.id, associated, bytes, out);
        self.key = out.*;
        self.binding = binding;
    }
};

pub const Keyring = struct {
    /// Retain the original mount point across changes of working directory.
    /// Keep projected symlinks and their ".." components intact for rotation.
    pub fn ownPath(allocator: std.mem.Allocator, io: std.Io, path: []const u8) ![]u8 {
        if (std.fs.path.isAbsolute(path)) return allocator.dupe(u8, path);
        const cwd = try std.process.currentPathAlloc(io, allocator);
        defer allocator.free(cwd);
        return std.fs.path.join(allocator, &.{ cwd, path });
    }

    kms_attempt: ?*KmsMount.Attempt = null,
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    /// Optional host-selected key for new envelopes. Reads still use each
    /// authenticated envelope's stored key ID.
    wrapping_key_id: ?[]const u8 = null,
    const Cipher = enum { @"aes256-gcm" };
    const Entry = struct {
        id: []const u8,
        key: ?[]const u8 = null,
        aws_kms: ?kms.Options = null,
        cipher: ?Cipher = null,
    };
    const Config = struct { active: []const u8, keys: []const Entry };

    pub fn validate(self: *Keyring) !void {
        var loaded = self.load(self.wrapping_key_id) catch |err| switch (err) {
            error.WrappingKeyNotFound => return error.InvalidArgument,
            else => return err,
        };
        loaded.deinit();
    }

    pub fn activeIdAlloc(self: *Keyring, alloc: std.mem.Allocator) ![]u8 {
        var loaded = try self.load(null);
        defer loaded.deinit();
        return alloc.dupe(u8, loaded.entry.id);
    }

    pub fn idFingerprint(id: []const u8) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/wrapping-key-id/v1\x00");
        hash.update(id);
        return hash.finalResult();
    }

    pub fn idByFingerprintAlloc(self: *Keyring, alloc: std.mem.Allocator, fingerprint: [32]u8) ![]u8 {
        var loaded = try self.load(null);
        defer loaded.deinit();
        for (loaded.config.keys) |item| {
            if (std.crypto.timing_safe.eql([32]u8, idFingerprint(item.id), fingerprint))
                return alloc.dupe(u8, item.id);
        }
        return error.WrappingKeyNotFound;
    }

    pub fn provider(self: *Keyring) record.KeyProvider {
        return .{ .ptr = self, .vtable = &.{ .wrap = wrap, .unwrap = unwrap } };
    }
    const Loaded = struct {
        arena: std.heap.ArenaAllocator,
        raw: []const u8,
        config: Config,
        entry: Entry,

        fn deinit(self: *Loaded) void {
            self.arena.deinit();
            self.* = undefined;
        }
    };

    fn load(self: *Keyring, requested: ?[]const u8) !Loaded {
        // The scanner can allocate unescaped strings before a later field
        // fails. Keep file growth, parser scratch and decoded keys in the
        // same erasing owner, including when no Config is returned.
        var arena = @import("antfly_platform").scratch.erasingArena(&self.alloc);
        errdefer arena.deinit();
        const scratch = arena.allocator();
        const raw = std.Io.Dir.cwd().readFileAlloc(self.io, self.path, scratch, .limited(64 * 1024)) catch return error.Unavailable;
        const config = record_reader.parseFromSliceLeaky(Config, scratch, raw, .{ .allocate = .alloc_if_needed }) catch return error.CorruptInput;
        const id = requested orelse config.active;
        try contract.validateName(config.active);
        var selected: ?Entry = null;
        var has_active = false;
        for (config.keys, 0..) |item, i| {
            try contract.validateName(item.id);
            for (config.keys[0..i]) |previous| if (std.mem.eql(u8, previous.id, item.id)) return error.CorruptInput;
            if (item.key) |hex| {
                if (item.aws_kms != null or hex.len != 64) return error.CorruptInput;
                for (hex) |c| if (!std.ascii.isHex(c)) return error.CorruptInput;
            } else if (item.aws_kms) |options| {
                if (comptime @import("builtin").os.tag == .freestanding) return error.UnsupportedOperation;
                kms.validate(item.id, options) catch return error.CorruptInput;
            } else return error.CorruptInput;
            has_active = has_active or std.mem.eql(u8, item.id, config.active);
            if (std.mem.eql(u8, id, item.id)) selected = item;
        }
        if (!has_active) return error.CorruptInput;
        return .{ .arena = arena, .raw = raw, .config = config, .entry = selected orelse return error.WrappingKeyNotFound };
    }

    fn loadForEnvelope(self: *Keyring, requested: ?[]const u8) !Loaded {
        return self.load(requested) catch |err| switch (err) {
            error.WrappingKeyNotFound => error.Unavailable,
            else => err,
        };
    }
    fn aad(alloc: std.mem.Allocator, identity: record.Identity, id: []const u8) ![]u8 {
        // JSON array framing is unambiguous, including names containing delimiters.
        return std.json.Stringify.valueAlloc(alloc, .{ "antfly-wrapping-key-v1", identity.scope, identity.key, identity.revision, id }, .{});
    }
    fn wrap(ptr: *anyopaque, alloc: std.mem.Allocator, identity: record.Identity, key: *const record.DataKey) !record.WrappedKey {
        const self: *Keyring = @ptrCast(@alignCast(ptr));
        var loaded = try self.loadForEnvelope(self.wrapping_key_id);
        defer loaded.deinit();
        const associated = try aad(alloc, identity, loaded.entry.id);
        defer alloc.free(associated);
        const owned_id = try alloc.dupe(u8, loaded.entry.id);
        errdefer alloc.free(owned_id);
        if (loaded.entry.aws_kms) |options| {
            if (comptime @import("builtin").os.tag == .freestanding) return error.UnsupportedOperation;
            return .{ .key_id = owned_id, .bytes = try kms.wrap(alloc, self.io, options, owned_id, associated, key), .cipher = .aes256_gcm };
        }
        var local: record.DataKey = undefined;
        defer std.crypto.secureZero(u8, &local);
        _ = try std.fmt.hexToBytes(&local, loaded.entry.key.?);
        const out = try alloc.alloc(u8, aes_wrapped_len);
        errdefer alloc.free(out);
        @memcpy(out[0..aes_prefix.len], aes_prefix);
        const salt = out[aes_prefix.len..aes_header_len];
        try self.io.randomSecure(salt);
        var derived = aesWrappingKey(salt, &local);
        defer std.crypto.secureZero(u8, &derived);
        Aes.encrypt(out[aes_header_len..aes_cipher_end], out[aes_cipher_end..aes_wrapped_len], key, associated, aes_nonce, derived);
        return .{
            .key_id = owned_id,
            .bytes = out,
            .cipher = .aes256_gcm,
        };
    }

    fn aesWrappingKey(salt: []const u8, local: *const record.DataKey) record.DataKey {
        var extracted = Hkdf.extract(salt, local);
        defer std.crypto.secureZero(u8, &extracted);
        var derived: record.DataKey = undefined;
        // A fresh wrapping key per envelope allows one fixed nonce per key.
        Hkdf.expand(&derived, "antfly/local-key-wrap/aes256-gcm/v1", extracted);
        return derived;
    }

    fn unwrap(ptr: *anyopaque, identity: record.Identity, id: []const u8, bytes: []const u8, key: *record.DataKey) !void {
        const self: *Keyring = @ptrCast(@alignCast(ptr));
        var loaded = try self.loadForEnvelope(id);
        defer loaded.deinit();
        const associated = try aad(self.alloc, identity, id);
        defer self.alloc.free(associated);
        if (loaded.entry.aws_kms) |options| {
            if (comptime @import("builtin").os.tag == .freestanding) return error.UnsupportedOperation;
            if (self.kms_attempt) |attempt| {
                if (attempt.mount) |mount| return mount.unwrap(attempt, self, &loaded, associated, bytes, key);
            }
            return kms.unwrap(self.alloc, self.io, options, loaded.entry.id, associated, bytes, key);
        }
        errdefer std.crypto.secureZero(u8, key);
        var local: record.DataKey = undefined;
        defer std.crypto.secureZero(u8, &local);
        _ = try std.fmt.hexToBytes(&local, loaded.entry.key.?);
        switch (bytes.len) {
            legacy_wrapped_len => XChaCha.decrypt(key, bytes[24..56], bytes[56..72].*, associated, bytes[0..24].*, local) catch return error.CorruptInput,
            aes_wrapped_len => {
                if (!std.mem.eql(u8, bytes[0..aes_prefix.len], aes_prefix)) return error.CorruptInput;
                var derived = aesWrappingKey(bytes[aes_prefix.len..aes_header_len], &local);
                defer std.crypto.secureZero(u8, &derived);
                Aes.decrypt(key, bytes[aes_header_len..aes_cipher_end], bytes[aes_cipher_end..aes_wrapped_len].*, associated, aes_nonce, derived) catch return error.CorruptInput;
            },
            else => return error.CorruptInput,
        }
    }
};

test "secret record local keyring defaults to AES wrappers and opens released credentials" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"old","keys":[{"id":"old","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "ring", a);
    defer a.free(path);
    var ring = Keyring{ .alloc = a, .io = io, .path = path };
    const identity = record.Identity{ .scope = "backup", .key = "database", .revision = 1 };
    const key: record.DataKey = @splat(7);
    var old = try Keyring.wrap(&ring, a, identity, &key);
    defer old.deinit(a);
    try std.testing.expectEqual(aes_wrapped_len, old.bytes.len);
    // v0.3.12 (d1030ad86d) local keyring and AFSE v1 framing, independently
    // encoded with Go x/crypto/chacha20poly1305.NewX. Synthetic key 0xaa,
    // data key 0x07, wrapping nonce 0x11 and credential nonce 0x22.
    const hex =
        "414653450100010001000000000000000600080003004800000012000000222222222222222222222222222222" ++
        "2222222222222222226261636b757064617461626173656f6c6411111111111111111111111111111111111111" ++
        "1111111111be23a38aa5b657866b2ad3760339a78d43a3d8b52d20b04f6bb44c83b48e72fe87b98e9dce720d6a" ++
        "614ea42bff4a3dc1e0529fe15e509cf2f8e475ea1e17bf1ba312e87f6c87cbd70d33e3a4904cf38a145b";
    var released: [hex.len / 2]u8 = undefined;
    _ = try std.fmt.hexToBytes(&released, hex);
    var value = try record.open(a, ring.provider(), identity, &released);
    defer value.deinit(a);
    try std.testing.expectEqualStrings("v0.3.12 credential", value.bytes);
    const Envelope = record.KeyEnvelope("v0.3.12 credential".len, error.BadSize);
    const envelope = Envelope{ .provider = ring.provider(), .identity = identity };
    var destination: ["v0.3.12 credential".len]u8 = @splat(0xff);
    try std.testing.expectError(error.UnsupportedVersion, envelope.unlock(&released, &destination));
    try std.testing.expect(std.mem.allEqual(u8, &destination, 0));
    var recovered: record.DataKey = undefined;

    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"new","keys":[
        \\ {"id":"old","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","cipher":"aes256-gcm"},
        \\ {"id":"new","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","cipher":"aes256-gcm"},
        \\ {"id":"alias","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}
        \\]}
    });
    try ring.validate();
    var current = try Keyring.wrap(&ring, a, identity, &key);
    defer current.deinit(a);
    try std.testing.expectEqualStrings("new", current.key_id);
    try std.testing.expectEqual(aes_wrapped_len, current.bytes.len);
    try std.testing.expectEqualSlices(u8, aes_prefix, current.bytes[0..aes_prefix.len]);
    try Keyring.unwrap(&ring, identity, old.key_id, old.bytes, &recovered);
    try std.testing.expectEqual(key, recovered);
    try Keyring.unwrap(&ring, identity, current.key_id, current.bytes, &recovered);
    try std.testing.expectEqual(key, recovered);
    try std.testing.expectError(error.CorruptInput, Keyring.unwrap(&ring, identity, "alias", current.bytes, &recovered));
    var other = identity;
    other.revision += 1;
    try std.testing.expectError(error.CorruptInput, Keyring.unwrap(&ring, other, current.key_id, current.bytes, &recovered));

    for ([_]usize{ 4, aes_prefix.len, aes_header_len, aes_cipher_end }) |offset| {
        current.bytes[offset] ^= 1;
        try std.testing.expectError(error.CorruptInput, Keyring.unwrap(&ring, identity, current.key_id, current.bytes, &recovered));
        try std.testing.expectEqual(@as(record.DataKey, @splat(0)), recovered);
        current.bytes[offset] ^= 1;
    }
    try std.testing.expectError(error.CorruptInput, Keyring.unwrap(&ring, identity, current.key_id, current.bytes[0 .. current.bytes.len - 1], &recovered));
    var second = try Keyring.wrap(&ring, a, identity, &key);
    defer second.deinit(a);
    try std.testing.expect(!std.mem.eql(u8, second.bytes[aes_prefix.len..aes_header_len], current.bytes[aes_prefix.len..aes_header_len]));

    ring.wrapping_key_id = "old";
    const active = try ring.activeIdAlloc(a);
    defer a.free(active);
    try std.testing.expectEqualStrings("new", active);
    const pinned = try record.seal(a, io, ring.provider(), identity, &key);
    defer a.free(pinned);
    try std.testing.expectEqualStrings("old", (try record.decode(pinned)).key_id);
    var opened = try record.open(a, ring.provider(), identity, pinned);
    defer opened.deinit(a);
    try std.testing.expectEqualSlices(u8, &key, opened.bytes);
    try Keyring.unwrap(&ring, identity, current.key_id, current.bytes, &recovered);
    try std.testing.expectEqual(key, recovered);
    ring.wrapping_key_id = "missing";
    try std.testing.expectError(error.InvalidArgument, ring.validate());
    try std.testing.expectError(error.Unavailable, record.seal(a, io, ring.provider(), identity, &key));
}

test "secret record keyring erases parsed chunks after successful and interrupted decoding" {
    const A = std.mem.Allocator;
    const Probe = struct {
        releases: usize = 0,
        clean: bool = true,

        fn alloc(_: *anyopaque, n: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
            return std.testing.allocator.rawAlloc(n, alignment, ra);
        }
        fn free(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.clean = self.clean and std.mem.allEqual(u8, bytes, 0);
            self.releases += 1;
            std.testing.allocator.rawFree(bytes, alignment, ra);
        }
    };
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", std.testing.allocator);
    defer std.testing.allocator.free(path);
    const file_name = try std.fs.path.join(std.testing.allocator, &.{ path, "ring" });
    defer std.testing.allocator.free(file_name);
    var probe: Probe = .{};
    var ring = Keyring{
        .alloc = .{ .ptr = &probe, .vtable = &.{ .alloc = Probe.alloc, .resize = A.noResize, .remap = A.noRemap, .free = Probe.free } },
        .io = io,
        .path = file_name,
    };
    // The escape forces a separate decoded key even with alloc_if_needed.
    const entry =
        \\{"id":"old","key":"\u0061aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
    ;
    const prefix = "{\"active\":\"old\",\"keys\":[" ++ entry;
    for ([_][]const u8{ prefix ++ "]}", prefix ++ ",", prefix ++ "," ++ entry ++ "]}" }, 0..) |bytes, i| {
        const before = probe.releases;
        try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data = bytes });
        if (i == 0) {
            try ring.validate();
        } else {
            try std.testing.expectError(error.CorruptInput, ring.validate());
        }
        try std.testing.expect(probe.releases > before);
        try std.testing.expect(probe.clean);
    }
}
