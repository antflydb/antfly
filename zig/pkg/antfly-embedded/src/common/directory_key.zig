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

//! The AFSE v1 ciphertext contains the 16-byte store ID followed by the
//! 32-byte directory data key. Indexed owners append a format byte.
//! The authenticated owner survives path moves.
//! A wrapping-key change only requires replacing this small file.
const std = @import("std");
const record = @import("secret_record.zig");
const contract = @import("secret_contract.zig");

pub const basename = "directory.key";
const scope = "antfly/directory-primary-key/v1";
const payload_bytes = 16 + @sizeOf(record.DataKey);
pub const max_envelope_bytes = record.header_bytes + scope.len + 2 * contract.max_identity_bytes +
    record.max_wrapped_key_bytes + payload_bytes + 1 + std.crypto.aead.chacha_poly.XChaCha20Poly1305.tag_length;

pub const Managed = struct {
    io: std.Io,
    provider: record.KeyProvider,
    /// Stable, unique owner supplied by the caller. Visible in the envelope
    /// and KMS context, so use an opaque catalog identifier for sensitive names.
    owner: []const u8,
    /// Creation policy. Existing roots take the authenticated on-disk version.
    protect_text_indexes: bool = false,
    protect_sparse_indexes: bool = false,

    fn identity(self: Managed) record.Identity {
        return .{ .scope = scope, .key = self.owner, .revision = 1 };
    }
};

pub const Material = struct {
    key: record.DataKey,
    store_id: [16]u8,
    protect_text_indexes: bool = false,
    protect_sparse_indexes: bool = false,

    pub fn create(io: std.Io) !Material {
        var material: Material = .{ .key = undefined, .store_id = undefined };
        errdefer material.deinit();
        try io.randomSecure(&material.store_id);
        try io.randomSecure(&material.key);
        return material;
    }

    pub fn deinit(self: *Material) void {
        std.crypto.secureZero(u8, &self.key);
    }

    pub fn wrap(self: *const Material, alloc: std.mem.Allocator, io: std.Io, managed: Managed) ![]u8 {
        var payload: [payload_bytes + 1]u8 = undefined;
        defer std.crypto.secureZero(u8, &payload);
        @memcpy(payload[0..16], &self.store_id);
        @memcpy(payload[16..payload_bytes], &self.key);
        if (self.protect_sparse_indexes and !self.protect_text_indexes) return error.InvalidArgument;
        payload[payload_bytes] = if (self.protect_sparse_indexes) 2 else 1;
        return record.seal(alloc, io, managed.provider, managed.identity(), payload[0 .. payload_bytes + @as(usize, @intFromBool(self.protect_text_indexes))]);
    }
};

pub fn open(alloc: std.mem.Allocator, managed: Managed, encoded: []const u8) !Material {
    if (encoded.len > max_envelope_bytes) return error.CorruptInput;
    const view = try record.decode(encoded);
    if (view.ciphertext.len != payload_bytes and view.ciphertext.len != payload_bytes + 1) return error.CorruptInput;
    var payload = try record.open(alloc, managed.provider, managed.identity(), encoded);
    defer payload.deinit(alloc);
    const has_text = payload.bytes.len > payload_bytes;
    const has_sparse = if (has_text) switch (payload.bytes[payload_bytes]) {
        1 => false,
        2 => true,
        else => return error.CorruptInput,
    } else false;
    return .{ .protect_text_indexes = has_text, .protect_sparse_indexes = has_sparse, .store_id = payload.bytes[0..16].*, .key = payload.bytes[16..][0..32].* };
}

test "managed directory key binds the owner and preserves store identity across key retirement" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Keyring = @import("secret_keyring.zig").Keyring;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "a.json", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "b.json", .data =
        \\{"active":"b","keys":[{"id":"b","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const path_a = try tmp.dir.realPathFileAlloc(io, "a.json", alloc);
    defer alloc.free(path_a);
    const path_b = try tmp.dir.realPathFileAlloc(io, "b.json", alloc);
    defer alloc.free(path_b);
    var ring_a = Keyring{ .alloc = alloc, .io = io, .path = path_a };
    var ring_b = Keyring{ .alloc = alloc, .io = io, .path = path_b };
    const old = Managed{ .io = io, .provider = ring_a.provider(), .owner = "owner-1" };
    const new = Managed{ .io = io, .provider = ring_b.provider(), .owner = old.owner };
    var material = try Material.create(io);
    defer material.deinit();
    var second = try Material.create(io);
    defer second.deinit();
    try std.testing.expect(!std.mem.eql(u8, &material.store_id, &second.store_id));
    try std.testing.expect(!std.mem.eql(u8, &material.key, &second.key));
    const envelope = try material.wrap(alloc, io, old);
    defer alloc.free(envelope);
    try std.testing.expect(std.mem.indexOf(u8, envelope, &material.key) == null);
    try std.testing.expectError(error.Unavailable, open(alloc, new, envelope));
    // Substitution is rejected before contacting even an unavailable provider.
    try std.testing.expectError(error.CorruptInput, open(alloc, .{ .io = io, .provider = ring_b.provider(), .owner = "owner-2" }, envelope));
    const tampered = try alloc.dupe(u8, envelope);
    defer alloc.free(tampered);
    tampered[tampered.len - 1] ^= 1;
    try std.testing.expectError(error.CorruptInput, open(alloc, old, tampered));
    var current = try open(alloc, old, envelope);
    defer current.deinit();
    try std.testing.expect(!current.protect_text_indexes);
    // Rewrapping cannot promote an old primary to a wider coverage claim.
    var requested = new;
    requested.protect_text_indexes = true;
    const still_legacy = try current.wrap(alloc, io, requested);
    defer alloc.free(still_legacy);
    var legacy = try open(alloc, requested, still_legacy);
    defer legacy.deinit();
    try std.testing.expect(!legacy.protect_text_indexes);
    second.protect_text_indexes = true;
    const with_text = try second.wrap(alloc, io, new);
    defer alloc.free(with_text);
    var enrolled = try open(alloc, new, with_text);
    defer enrolled.deinit();
    try std.testing.expect(enrolled.protect_text_indexes);
    try std.testing.expect(!enrolled.protect_sparse_indexes);
    requested.protect_sparse_indexes = true;
    var historical = try open(alloc, requested, with_text);
    defer historical.deinit();
    try std.testing.expect(!historical.protect_sparse_indexes);

    second.protect_sparse_indexes = true;
    const indexed = try second.wrap(alloc, io, new);
    defer alloc.free(indexed);
    var full = try open(alloc, new, indexed);
    defer full.deinit();
    try std.testing.expect(full.protect_text_indexes and full.protect_sparse_indexes);
    const rotated = try current.wrap(alloc, io, new);
    defer alloc.free(rotated);
    var restored = try open(alloc, new, rotated);
    defer restored.deinit();
    try std.testing.expectEqualSlices(u8, &material.store_id, &restored.store_id);
    try std.testing.expectEqualSlices(u8, &material.key, &restored.key);
    try std.testing.expectError(error.Unavailable, open(alloc, old, rotated));
    const invalid = try record.seal(alloc, io, old.provider, old.identity(), "short");
    defer alloc.free(invalid);
    try std.testing.expectError(error.CorruptInput, open(alloc, old, invalid));
    try std.testing.expectError(error.EntropyUnavailable, Material.create(std.Io.failing));
}
