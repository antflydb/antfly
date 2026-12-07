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
const key_policy = @import("antfly_local_sources").common_config.primary_key_policy;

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

    /// Compare a linearizable administrative enrollment response to the exact
    /// identity selected independently by the caller's current catalog.
    pub fn requireEnrolled(self: Identity, a: std.mem.Allocator, bytes: []const u8) !void {
        if (bytes.len == 0 or bytes.len > 4096) return error.StoreRootEnrollmentChanged;
        const confirmed = std.json.parseFromSlice(Identity, a, bytes, .{ .ignore_unknown_fields = false, .max_value_len = 4096 }) catch |err|
            return if (err == error.OutOfMemory) err else error.StoreRootEnrollmentChanged;
        defer confirmed.deinit();
        if (!std.meta.eql(confirmed.value, self)) return error.StoreRootEnrollmentChanged;
    }

    /// Construct a range owner only after confirming the exact current store
    /// enrollment against the authoritative metadata response.
    pub fn managedTableReplica(self: Identity, a: std.mem.Allocator, observed: []const u8, group: key_policy.SnapshotBinding) !key_policy.ManagedTableReplica {
        try self.requireEnrolled(a, observed);
        try group.validate();
        if (!std.mem.eql(u8, &self.metadata_incarnation, &group.metadata_incarnation)) return error.StoreRootEnrollmentChanged;
        return .{ .group = group, .store_enrollment = try self.digest() };
    }

    /// Verify the storage acknowledgment against the catalog's reserved file,
    /// exact immutable policy digest, current placement and store enrollment.
    pub fn confirmManagedTableFile(self: Identity, a: std.mem.Allocator, observed: []const u8, group: key_policy.SnapshotBinding, policy_id: [16]u8, file_policy: [32]u8, expected: key_policy.ManagedFileExpectation, installed: key_policy.ManagedFileProof) ![16]u8 {
        const replica = try self.managedTableReplica(a, observed, group);
        const binding = try replica.bindFile(group.namespace.table_id, policy_id, file_policy);
        try expected.confirm(binding, installed);
        return installed.file_id;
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

    pub fn validate(self: @This()) !void {
        const digest = try self.identity.digest();
        const verifier = Ed25519.PublicKey.fromBytes(self.identity.public_key) catch return error.InvalidStoreRootEnrollment;
        Ed25519.Signature.fromBytes(self.signature).verify(&digest, verifier) catch return error.InvalidStoreRootEnrollment;
    }

    pub fn sign(identity: Identity, seed: [32]u8) !@This() {
        const pair = try Ed25519.KeyPair.generateDeterministic(seed);
        if (!std.mem.eql(u8, &identity.public_key, &pair.public_key.toBytes())) return error.InvalidStoreRootEnrollment;
        const digest = try identity.digest();
        return .{ .identity = identity, .signature = (try pair.sign(&digest, null)).toBytes() };
    }
};

pub fn prefix(buf: []u8, group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:store-root-enrollment:", .{group_id});
}

pub fn key(buf: []u8, group_id: u64, store_id: u64, root: u128) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:store-root-enrollment:{x:0>16}:{x:0>32}", .{ group_id, store_id, root });
}

test "store root enrollment proof binds cluster node store root and verifier" {
    const seed: [32]u8 = @splat(7);
    const pair = try Ed25519.KeyPair.generateDeterministic(seed);
    const identity: Identity = .{ .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .node_id = 3, .store_id = 5, .root_incarnation = 7, .public_key = pair.public_key.toBytes() };
    const a = std.testing.allocator;
    const group: key_policy.SnapshotBinding = .{ .metadata_incarnation = identity.metadata_incarnation, .metadata_group_id = 1, .group_id = 11, .namespace = .{ .table_id = 7, .shard_id = 9, .range_id = 11 } };
    const observed = try std.json.Stringify.valueAlloc(a, identity, .{});
    defer a.free(observed);
    const replica = try identity.managedTableReplica(a, observed, group);
    const bound = try replica.bindFile(7, @splat(8), @splat(9));
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, replica.bindFile(42, @splat(8), @splat(9)));
    var changed = identity;
    changed.root_incarnation += 1;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, changed.managedTableReplica(a, observed, group));
    var other_group = group;
    other_group.metadata_incarnation = "ffffffffffffffffffffffffffffffff".*;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, identity.managedTableReplica(a, observed, other_group));
    const observed_change = try std.json.Stringify.valueAlloc(a, changed, .{});
    defer a.free(observed_change);
    const other_replica = try changed.managedTableReplica(a, observed_change, group);
    try std.testing.expect(!std.mem.eql(u8, &bound, &try other_replica.bindFile(7, @splat(8), @splat(9))));
    const file_id: [16]u8 = @splat(19);
    const signing = "0123456789abcdef0123456789abcdef";
    const expected = try key_policy.ManagedFileExpectation.init(signing, bound, file_id);
    const reserved: key_policy.ManagedFileProof = .{ .file_id = file_id, .tag = key_policy.ManagedFileProof.tagFor(.reservation, signing, bound, file_id) };
    const installed: key_policy.ManagedFileProof = .{ .file_id = file_id, .tag = key_policy.ManagedFileProof.tagFor(.installed, signing, bound, file_id) };
    try std.testing.expectEqual(file_id, try identity.confirmManagedTableFile(a, observed, group, @splat(8), @splat(9), expected, installed));
    try std.testing.expectError(error.Forbidden, identity.confirmManagedTableFile(a, observed, group, @splat(8), @splat(9), expected, reserved));
    try std.testing.expectError(error.Forbidden, changed.confirmManagedTableFile(a, observed_change, group, @splat(8), @splat(9), expected, installed));
    var other_file = installed;
    other_file.file_id[0] ^= 1;
    try std.testing.expectError(error.Forbidden, identity.confirmManagedTableFile(a, observed, group, @splat(8), @splat(9), expected, other_file));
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
}
