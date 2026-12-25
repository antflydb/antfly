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

//! Administrator-approved identity for a physical store root. Ordinary store
//! registration advertises a key; it cannot grant that key retirement authority.
const std = @import("std");
const incarnation = @import("antfly_local_sources").metadata_incarnation;
const Ed25519 = std.crypto.sign.Ed25519;

pub const Identity = struct {
    metadata_incarnation: incarnation.MetadataClusterIncarnation,
    node_id: u64,
    store_id: u64,
    root_incarnation: u128,
    public_key: [32]u8,

    pub fn validate(self: @This()) !void {
        if (!incarnation.isValid(self.metadata_incarnation) or self.node_id == 0 or
            self.store_id == 0 or self.root_incarnation == 0 or std.mem.allEqual(u8, &self.public_key, 0))
            return error.InvalidStoreRootEnrollment;
        _ = Ed25519.PublicKey.fromBytes(self.public_key) catch return error.InvalidStoreRootEnrollment;
    }

    pub fn sameStore(self: @This(), other: @This()) bool {
        return self.node_id == other.node_id and self.store_id == other.store_id and
            std.mem.eql(u8, &self.metadata_incarnation, &other.metadata_incarnation);
    }

    pub fn digest(self: @This()) ![32]u8 {
        try self.validate();
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/store-root-enrollment/v1");
        hash.update(&self.metadata_incarnation);
        var numbers: [32]u8 = undefined;
        std.mem.writeInt(u64, numbers[0..8], self.node_id, .little);
        std.mem.writeInt(u64, numbers[8..16], self.store_id, .little);
        std.mem.writeInt(u128, numbers[16..32], self.root_incarnation, .little);
        hash.update(&numbers);
        hash.update(&self.public_key);
        var result: [32]u8 = undefined;
        hash.final(&result);
        return result;
    }
};

pub const Request = struct {
    identity: Identity,
    /// Proof of possession is in addition to the administrator's body-bound
    /// grant. Neither possession nor the service credential grants enrollment.
    signature: [64]u8,
    replaces_root: ?u128 = null,

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        if (self.replaces_root) |old|
            return writer.write(.{ .identity = self.identity, .signature = self.signature, .replaces_root = old });
        return writer.write(.{ .identity = self.identity, .signature = self.signature });
    }

    fn digest(self: @This()) ![32]u8 {
        const identity = try self.identity.digest();
        const old = self.replaces_root orelse return identity;
        if (old == 0 or old == self.identity.root_incarnation) return error.InvalidStoreRootEnrollment;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/store-root-replacement/v1");
        hash.update(&identity);
        var bytes: [16]u8 = undefined;
        std.mem.writeInt(u128, &bytes, old, .little);
        hash.update(&bytes);
        var result: [32]u8 = undefined;
        hash.final(&result);
        return result;
    }

    pub fn validate(self: @This()) !void {
        const message = try self.digest();
        const verifier = Ed25519.PublicKey.fromBytes(self.identity.public_key) catch return error.InvalidStoreRootEnrollment;
        Ed25519.Signature.fromBytes(self.signature).verify(&message, verifier) catch return error.InvalidStoreRootEnrollment;
    }

    pub fn sign(identity: Identity, seed: [32]u8) !@This() {
        return signWithReplacement(identity, seed, null);
    }

    pub fn signWithReplacement(identity: Identity, seed: [32]u8, replaces_root: ?u128) !@This() {
        const pair = try Ed25519.KeyPair.generateDeterministic(seed);
        if (!std.mem.eql(u8, &identity.public_key, &pair.public_key.toBytes())) return error.InvalidStoreRootEnrollment;
        var request: @This() = .{ .identity = identity, .signature = undefined, .replaces_root = replaces_root };
        request.signature = (try pair.sign(&try request.digest(), null)).toBytes();
        return request;
    }
};

pub fn prefix(buf: []u8, group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:store-root-enrollment:", .{group_id});
}

pub fn key(buf: []u8, group_id: u64, store_id: u64, root: u128) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:store-root-enrollment:{x:0>16}:{x:0>32}", .{ group_id, store_id, root });
}

pub const Authority = struct {
    origin: u128,
    generation: u64 = 0,
    successor: ?Identity = null,
};

/// Under the enrollment projection prefix so snapshots carry the fence.
pub fn authorityKey(buf: []u8, group_id: u64, store_id: u64, root: u128) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:store-root-enrollment:authority:{x:0>16}:{x:0>32}", .{ group_id, store_id, root });
}

pub fn authorityPrefix(buf: []u8, group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:store-root-enrollment:authority:", .{group_id});
}

test "store root enrollment proof binds cluster node store root and verifier" {
    const seed: [32]u8 = @splat(7);
    const pair = try Ed25519.KeyPair.generateDeterministic(seed);
    const identity: Identity = .{ .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .node_id = 3, .store_id = 5, .root_incarnation = 7, .public_key = pair.public_key.toBytes() };
    const request = try Request.sign(identity, seed);
    try request.validate();
    var forged = request;
    forged.identity.node_id += 1;
    try std.testing.expectError(error.InvalidStoreRootEnrollment, forged.validate());
    forged = request;
    forged.identity.store_id += 1;
    try std.testing.expectError(error.InvalidStoreRootEnrollment, forged.validate());
    forged = request;
    forged.identity.root_incarnation += 1;
    try std.testing.expectError(error.InvalidStoreRootEnrollment, forged.validate());
    forged = request;
    forged.identity.metadata_incarnation = "ffffffffffffffffffffffffffffffff".*;
    try std.testing.expectError(error.InvalidStoreRootEnrollment, forged.validate());

    const prior: u128 = (1 << 100) + 9;
    const replacement = try Request.signWithReplacement(identity, seed, prior);
    try replacement.validate();
    forged = replacement;
    forged.replaces_root = prior + 1;
    try std.testing.expectError(error.InvalidStoreRootEnrollment, forged.validate());
    forged.replaces_root = null;
    try std.testing.expectError(error.InvalidStoreRootEnrollment, forged.validate());
    const bytes = try std.json.Stringify.valueAlloc(std.testing.allocator, replacement, .{});
    defer std.testing.allocator.free(bytes);
    const parsed = try std.json.parseFromSlice(Request, std.testing.allocator, bytes, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(prior, parsed.value.replaces_root.?);
    try parsed.value.validate();
}
