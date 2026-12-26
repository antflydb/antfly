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

//! Resolves a catalog policy against an operator-controlled local keyring directory.
const std = @import("std");
const incarnation = @import("../metadata/incarnation.zig");
const table_storage = @import("table_storage.zig");
const keyrings = @import("secret_keyring.zig");

pub const PolicyId = table_storage.PrimaryKeyPolicyId;

pub const Namespace = struct { table_id: u64, shard_id: u64, range_id: u64 };

pub const Binding = struct {
    metadata_incarnation: incarnation.MetadataClusterIncarnation,
    /// Verified root_identity.State.incarnation of the physical replica root.
    replica_root_incarnation: u128,
    group_id: u64,
    role: union(enum) {
        table_primary: Namespace,
        consensus_wal: struct { raft_node_id: u64, namespace: ?Namespace = null },
        data_apply: struct { raft_node_id: u64, namespace: Namespace },
    },

    pub fn owner(self: Binding, policy: PolicyId) ![64]u8 {
        if (!incarnation.isValid(self.metadata_incarnation) or self.replica_root_incarnation == 0 or self.group_id == 0)
            return error.InvalidPrimaryKeyPolicyBinding;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/node-primary-key-policy/v1");
        hash.update(&policy.bytes);
        hash.update(&self.metadata_incarnation);
        addInt(&hash, self.replica_root_incarnation);
        addInt(&hash, self.group_id);
        switch (self.role) {
            .table_primary => |scope| {
                if (scope.table_id == 0 or scope.shard_id == 0 or scope.range_id == 0) return error.InvalidPrimaryKeyPolicyBinding;
                hash.update("table-primary");
                addInt(&hash, scope.table_id);
                addInt(&hash, scope.shard_id);
                addInt(&hash, scope.range_id);
            },
            .data_apply => |scope| {
                if (scope.raft_node_id == 0) return error.InvalidPrimaryKeyPolicyBinding;
                hash.update("data-apply");
                addInt(&hash, scope.raft_node_id);
                try addReplicaNamespace(&hash, scope.namespace);
            },
            .consensus_wal => |scope| {
                if (scope.raft_node_id == 0) return error.InvalidPrimaryKeyPolicyBinding;
                hash.update("consensus-wal");
                addInt(&hash, scope.raft_node_id);
                if (scope.namespace) |ns| try addReplicaNamespace(&hash, ns);
            },
        }
        return std.fmt.bytesToHex(hash.finalResult(), .lower);
    }

    fn addReplicaNamespace(hash: *std.crypto.hash.sha2.Sha256, ns: Namespace) !void {
        if (ns.table_id == 0 or ns.shard_id == 0 or ns.range_id == 0) return error.InvalidPrimaryKeyPolicyBinding;
        hash.update("physical-namespace/v1");
        addInt(hash, ns.table_id);
        addInt(hash, ns.shard_id);
        addInt(hash, ns.range_id);
    }

    fn addInt(hash: *std.crypto.hash.sha2.Sha256, value: anytype) void {
        var bytes: [@sizeOf(@TypeOf(value))]u8 = undefined;
        std.mem.writeInt(@TypeOf(value), &bytes, value, .big);
        hash.update(&bytes);
    }
};

pub const Resolved = struct {
    owner: [64]u8,
    keyring_path: []u8,

    pub fn deinit(self: *Resolved, a: std.mem.Allocator) void {
        a.free(self.keyring_path);
        self.* = undefined;
    }
};

pub const Registry = struct {
    /// Borrowed from this node's configuration.
    directory: ?[]const u8 = null,

    pub fn validate(self: Registry) !void {
        if (self.directory) |dir| {
            if (!std.fs.path.isAbsolute(dir) or dir.len >= std.fs.max_path_bytes or std.mem.indexOfScalar(u8, dir, 0) != null)
                return error.InvalidConfig;
        }
    }

    pub fn resolve(self: Registry, a: std.mem.Allocator, io: std.Io, policy: PolicyId, scope: Binding) !Resolved {
        const owner = try scope.owner(policy);
        return .{ .owner = owner, .keyring_path = try self.keyringPath(a, io, policy) };
    }

    pub fn keyringPath(self: Registry, a: std.mem.Allocator, io: std.Io, policy: PolicyId) ![]u8 {
        const dir = self.directory orelse return error.ManagedPrimaryKeyPolicyUnavailable;
        try self.validate();
        const filename = std.fmt.bytesToHex(policy.bytes, .lower) ++ ".json";
        const path = try std.fs.path.join(a, &.{ dir, filename });
        errdefer a.free(path);
        var keyring: keyrings.Keyring = .{ .alloc = a, .io = io, .path = path };
        keyring.validate() catch |err| switch (err) {
            error.Unavailable => return error.ManagedPrimaryKeyPolicyUnavailable,
            else => return err,
        };
        return path;
    }
};

/// Administrative transfer authority, shared only across the enrolled
/// replicas of the same catalog incarnation, group, namespace and policy.
pub const SnapshotBinding = struct {
    metadata_incarnation: incarnation.MetadataClusterIncarnation,
    metadata_group_id: u64,
    group_id: u64,
    namespace: Namespace,

    pub fn validate(self: SnapshotBinding) !void {
        if (!incarnation.isValid(self.metadata_incarnation) or self.metadata_group_id == 0 or self.group_id == 0 or self.group_id == self.metadata_group_id or
            self.namespace.table_id == 0 or self.namespace.shard_id == 0 or self.namespace.range_id == 0) return error.InvalidPrimaryKeyPolicyBinding;
    }

    fn bindGroup(self: SnapshotBinding, hash: *std.crypto.hash.sha2.Sha256, policy: PolicyId) !void {
        try self.validate();
        hash.update(&self.metadata_incarnation);
        hash.update(&policy.bytes);
        Binding.addInt(hash, self.metadata_group_id);
        Binding.addInt(hash, self.group_id);
        try Binding.addReplicaNamespace(hash, self.namespace);
    }

    pub fn scope(self: SnapshotBinding, policy: PolicyId) ![16]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/portable-raft-snapshot-key-policy/v1");
        try self.bindGroup(&hash, policy);
        return hash.finalResult()[0..16].*;
    }
};

/// Bind both authenticated wrapping identities in a managed replica rotation.
pub fn managedReplicaWrappingDigest(file_key_id: []const u8, field_key_id: []const u8) ![32]u8 {
    const contract = @import("secret_contract.zig");
    try contract.validateName(file_key_id);
    try contract.validateName(field_key_id);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly/managed-table/rotation-wrappers/v1\x00");
    hash.update(file_key_id);
    hash.update(&.{0});
    hash.update(field_key_id);
    return hash.finalResult();
}

/// The catalog and file owner authenticate identical canonical definition
/// bytes. An absent relational schema selects a distinct document domain.
pub fn managedTablePolicyDigest(description: []const u8, issuer: []const u8, schema: ?[]const u8) [32]u8 {
    const Sha = std.crypto.hash.sha2.Sha256;
    var hash = Sha.init(.{});
    if (schema) |bytes| {
        hash.update("antfly/protected-relational-policy/v1\x00");
        var schema_hash: [32]u8 = undefined;
        Sha.hash(bytes, &schema_hash, .{});
        hash.update(&schema_hash);
    } else hash.update("antfly/protected-document-policy/v1\x00");
    hash.update(description);
    hash.update(issuer);
    return hash.finalResult();
}

pub const ManagedFileProof = struct {
    file_id: [16]u8,
    tag: [32]u8,

    pub const Purpose = enum { reservation, installed };

    pub fn tagFor(purpose: Purpose, secret: []const u8, binding: [32]u8, file_id: [16]u8) [32]u8 {
        var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(secret);
        mac.update(switch (purpose) {
            .installed => "antfly/protected-table/file-enrollment/v1\x00",
            .reservation => "antfly/protected-table/file-reservation/v1\x00",
        });
        mac.update(&binding);
        mac.update(&file_id);
        var tag: [32]u8 = undefined;
        mac.final(&tag);
        return tag;
    }

    pub fn installedDigest(self: ManagedFileProof) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/managed-table/installed-receipt/v1\x00");
        hash.update(&self.file_id);
        hash.update(&self.tag);
        return hash.finalResult();
    }

    pub fn verify(self: ManagedFileProof, purpose: Purpose, secret: []const u8, binding: [32]u8) !void {
        if (secret.len < 32 or !std.crypto.timing_safe.eql([32]u8, self.tag, tagFor(purpose, secret, binding, self.file_id))) return error.Forbidden;
    }
};

/// A committed plan can be verified by any metadata voter. Only the storage
/// owner with the signing secret can produce the installed acknowledgment.
pub const ManagedFileExpectation = struct {
    owner_binding: [32]u8,
    file_id: [16]u8,
    installed_digest: [32]u8,

    pub fn init(secret: []const u8, binding: [32]u8, file_id: [16]u8) !ManagedFileExpectation {
        if (secret.len < 32) return error.Forbidden;
        var proof: ManagedFileProof = .{ .file_id = file_id, .tag = ManagedFileProof.tagFor(.installed, secret, binding, file_id) };
        defer std.crypto.secureZero(u8, &proof.tag);
        return .{ .owner_binding = binding, .file_id = file_id, .installed_digest = proof.installedDigest() };
    }

    pub fn confirm(self: ManagedFileExpectation, current_binding: [32]u8, observed: ManagedFileProof) !void {
        if (!std.crypto.timing_safe.eql([32]u8, self.owner_binding, current_binding) or
            !std.mem.eql(u8, &self.file_id, &observed.file_id) or
            !std.crypto.timing_safe.eql([32]u8, self.installed_digest, observed.installedDigest())) return error.Forbidden;
    }
};

/// A metadata-confirmed physical store root and its assigned table range.
pub const ManagedTableReplica = struct {
    group: SnapshotBinding,
    store_enrollment: [32]u8,

    pub fn bindFile(self: ManagedTableReplica, table_id: u64, policy_id: [16]u8, file_policy: [32]u8) ![32]u8 {
        if (self.group.namespace.table_id != table_id or std.mem.allEqual(u8, &policy_id, 0) or std.mem.allEqual(u8, &self.store_enrollment, 0))
            return error.InvalidPrimaryKeyPolicyBinding;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/managed-table/replica-file/v1\x00");
        try self.group.bindGroup(&hash, .{ .bytes = policy_id });
        hash.update(&self.store_enrollment);
        hash.update(&file_policy);
        return hash.finalResult();
    }
};

pub const SnapshotKeyring = struct { scope: [16]u8, keyring_path: []const u8 };

pub const SnapshotRegistry = struct {
    directory: ?[]const u8 = null,

    pub const ResolvedSnapshot = struct {
        scope: [16]u8,
        keyring_path: []u8,

        pub fn deinit(self: *@This(), a: std.mem.Allocator) void {
            a.free(self.keyring_path);
            self.* = undefined;
        }
    };

    pub fn validate(self: SnapshotRegistry) !void {
        try (Registry{ .directory = self.directory }).validate();
    }

    pub fn resolve(self: SnapshotRegistry, a: std.mem.Allocator, io: std.Io, policy: PolicyId, binding: SnapshotBinding) !ResolvedSnapshot {
        const scope = try binding.scope(policy);
        const registry = Registry{ .directory = self.directory };
        return .{ .scope = scope, .keyring_path = try registry.keyringPath(a, io, policy) };
    }
};

test "managed primary key policy bindings distinguish roles and trusted physical identities" {
    const policy = try PolicyId.parse("00112233445566778899aabbccddeeff");
    const scope: Binding = .{
        .metadata_incarnation = "00112233445566778899aabbccddeeff".*,
        .replica_root_incarnation = 42,
        .group_id = 17,
        .role = .{ .table_primary = .{ .table_id = 23, .shard_id = 5, .range_id = 13 } },
    };
    const reference = try scope.owner(policy);
    try std.testing.expectEqualStrings("1e97711248ab1d4fee62e75b5606b2d91a0d6d7c13cf3d8ab35548bf18d4b6ac", &reference);
    var wal = scope;
    wal.role = .{ .consensus_wal = .{ .raft_node_id = 12 } };
    const wal_owner = try wal.owner(policy);
    try std.testing.expectEqualStrings("1e1714095ffa885fac060ce276a8f9a860d04617e4029d5ef118421732d24287", &wal_owner);
    var apply = scope;
    apply.role = .{ .data_apply = .{ .raft_node_id = 12, .namespace = scope.role.table_primary } };
    try std.testing.expectEqualStrings("84b7009c2dad6201063a12b68613c7d77141dab7d68ac0638b282207186ae9f4", &(try apply.owner(policy)));
    apply.role.data_apply.raft_node_id = 0;
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, apply.owner(policy));
    wal.role.consensus_wal.namespace = scope.role.table_primary;
    try std.testing.expectEqualStrings("75742a773a9b8054bd4ac9a8afc05bb5cc954b19e940f788b8d40172b873f24b", &(try wal.owner(policy)));
    wal.role.consensus_wal.raft_node_id = 5;
    try std.testing.expect(!std.meta.eql(wal_owner, try wal.owner(policy)));
    wal.role.consensus_wal.raft_node_id = 0;
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, wal.owner(policy));
    inline for (.{ "table_id", "shard_id", "range_id" }) |field| {
        var other = scope;
        @field(other.role.table_primary, field) += 1;
        try std.testing.expect(!std.meta.eql(reference, try other.owner(policy)));
        @field(other.role.table_primary, field) = 0;
        try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, other.owner(policy));
    }
    inline for (.{ "group_id", "replica_root_incarnation" }) |field| {
        var other = scope;
        @field(other, field) += 1;
        try std.testing.expect(!std.meta.eql(reference, try other.owner(policy)));
        @field(other, field) = 0;
        try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, other.owner(policy));
    }
    var other = scope;
    other.metadata_incarnation[0] = '1';
    try std.testing.expect(!std.meta.eql(reference, try other.owner(policy)));
    other.metadata_incarnation = incarnation.zero;
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, other.owner(policy));
    var alternate = policy;
    alternate.bytes[0] += 1;
    try std.testing.expect(!std.meta.eql(reference, try scope.owner(alternate)));
}

test "managed primary key policy registry validates only the named local keyring" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const policy = try PolicyId.parse("00112233445566778899aabbccddeeff");
    const binding: Binding = .{
        .metadata_incarnation = "00112233445566778899aabbccddeeff".*,
        .replica_root_incarnation = 42,
        .group_id = 17,
        .role = .{ .consensus_wal = .{ .raft_node_id = 12 } },
    };
    try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, (Registry{}).resolve(a, io, policy, binding));
    try std.testing.expectError(error.InvalidConfig, (Registry{ .directory = "relative" }).resolve(a, io, policy, binding));
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    const registry: Registry = .{ .directory = path };
    try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, registry.resolve(a, io, policy, binding));
    const filename = "00112233445566778899aabbccddeeff.json";
    try tmp.dir.writeFile(io, .{ .sub_path = filename, .data = "{}" });
    try std.testing.expectError(error.CorruptInput, registry.resolve(a, io, policy, binding));
    const raw = "{\"active\":\"k\",\"keys\":[{\"id\":\"k\",\"key\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}]}";
    try tmp.dir.writeFile(io, .{ .sub_path = filename, .data = raw });
    var resolved = try registry.resolve(a, io, policy, binding);
    defer resolved.deinit(a);
    try std.testing.expectEqualStrings(filename, std.fs.path.basename(resolved.keyring_path));
    var ring: keyrings.Keyring = .{ .alloc = a, .io = io, .path = resolved.keyring_path };
    const directory_key = @import("directory_key.zig");
    const managed: directory_key.Managed = .{ .io = io, .owner = &resolved.owner, .provider = ring.provider() };
    var material = try directory_key.Material.create(io);
    defer material.deinit();
    const bytes = try material.wrap(a, io, managed);
    defer a.free(bytes);
    var reopened = try directory_key.open(a, managed, bytes);
    defer reopened.deinit();
    try std.testing.expectEqualSlices(u8, &material.key, &reopened.key);
    var changed = binding;
    changed.role.consensus_wal.raft_node_id += 1;
    var misplaced = managed;
    const changed_owner = try changed.owner(policy);
    misplaced.owner = &changed_owner;
    try std.testing.expectError(error.CorruptInput, directory_key.open(a, misplaced, bytes));
}
