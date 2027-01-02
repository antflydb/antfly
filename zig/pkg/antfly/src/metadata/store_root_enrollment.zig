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
const record_reader = @import("antfly-json").records;
const incarnation = @import("antfly_local_sources").metadata_incarnation;
const Ed25519 = std.crypto.sign.Ed25519;
const key_policy = @import("antfly_local_sources").common_config.primary_key_policy;

const root_keys = @import("antfly_local_sources").storage_db_root_signing_identity;
const MLDSA87 = root_keys.MLDSA87;
pub const max_command_bytes = 32 * 1024;
const enrollment_proof = @import("detached_proof.zig").Family.store_root_enrollment;
pub const pq_context = enrollment_proof.context();

pub fn decodeHex(comptime n: usize, input: []const u8) ![n]u8 {
    if (input.len != n * 2) return error.InvalidStoreRootEnrollment;
    for (input) |c| if (!std.ascii.isDigit(c) and !(c >= 'a' and c <= 'f')) return error.InvalidStoreRootEnrollment;
    var bytes: [n]u8 = undefined;
    _ = try std.fmt.hexToBytes(&bytes, input);
    return bytes;
}

/// A copy of the verifier read from authenticated metadata. It is tied to the
/// currently registered physical root, rather than a key sent by a peer.
pub const PqPin = struct {
    key_id: [32]u8,
    public_key: root_keys.PqPublicKey,
};

pub const PqPinWire = struct {
    key_id: []const u8,
    public_key: []const u8,

    pub fn toDomain(self: PqPinWire) !PqPin {
        const public = try decodeHex(@sizeOf(root_keys.PqPublicKey), self.public_key);
        const key_id = try decodeHex(32, self.key_id);
        if (!std.crypto.timing_safe.eql([32]u8, key_id, root_keys.pqKeyId(&public)))
            return error.InvalidStoreRootEnrollment;
        return .{ .key_id = key_id, .public_key = public };
    }
};

pub fn encodePqPins(alloc: std.mem.Allocator, pins: [2]?PqPin) ![]u8 {
    var keys: [2][2 * @sizeOf(root_keys.PqPublicKey)]u8 = undefined;
    var ids: [2][64]u8 = undefined;
    var result: [2]?PqPinWire = @splat(null);
    for (pins, &keys, &ids, &result) |optional, *public_hex, *id, *wire| {
        const pin = optional orelse continue;
        public_hex.* = std.fmt.bytesToHex(pin.public_key, .lower);
        id.* = std.fmt.bytesToHex(pin.key_id, .lower);
        wire.* = .{ .key_id = id, .public_key = public_hex };
    }
    return std.json.Stringify.valueAlloc(alloc, result, .{});
}

pub const PqBinding = struct {
    public_key: []const u8,
    signature: []const u8,

    pub fn publicBytes(self: @This()) ![MLDSA87.PublicKey.encoded_length]u8 {
        return decodeHex(MLDSA87.PublicKey.encoded_length, self.public_key);
    }
};

pub fn writeFields(value: anytype, writer: anytype) @TypeOf(writer.*).Error!void {
    try writer.beginObject();
    inline for (@typeInfo(@TypeOf(value)).@"struct".field_names) |field| {
        if (!value.nativeJsonSkipField(field)) {
            try writer.objectField(field);
            try writer.write(@field(value, field));
        }
    }
    try writer.endObject();
}

pub const Identity = struct {
    metadata_incarnation: incarnation.MetadataClusterIncarnation,
    node_id: u64,
    store_id: u64,
    root_incarnation: u128,
    public_key: [32]u8,
    pq_key_id: ?[32]u8 = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return std.mem.eql(u8, field, "pq_key_id") and self.pq_key_id == null;
    }

    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try writeFields(self, writer);
    }

    pub fn legacy(self: @This()) @This() {
        var result = self;
        result.pq_key_id = null;
        return result;
    }

    /// Older attestation domains bind the Ed25519 identity. A caller presenting
    /// a PQ identifier must always match the enrolled identifier as well.
    pub fn matchesClaim(self: @This(), claim: @This()) bool {
        return std.meta.eql(self.legacy(), claim.legacy()) and
            (claim.pq_key_id == null or std.meta.eql(self.pq_key_id, claim.pq_key_id));
    }

    pub fn validate(self: @This()) !void {
        if (!incarnation.isValid(self.metadata_incarnation) or self.node_id == 0 or
            self.store_id == 0 or self.root_incarnation == 0 or std.mem.allEqual(u8, &self.public_key, 0))
            return error.InvalidStoreRootEnrollment;
        _ = Ed25519.PublicKey.fromBytes(self.public_key) catch return error.InvalidStoreRootEnrollment;
    }

    /// Compare a linearizable administrative enrollment response to the exact
    /// identity selected independently by the caller's current catalog.
    pub fn requireEnrolled(self: Identity, a: std.mem.Allocator, bytes: []const u8) !void {
        _ = try self.confirmedIdentity(a, bytes);
    }

    pub const max_record_bytes = 4096;

    /// Snapshot admission, standby replay and historical verification must
    /// accept the same bounded enrollment records. Return a value copy before
    /// the next read can invalidate the transaction's borrowed bytes.
    pub fn decodeRecord(a: std.mem.Allocator, bytes: []const u8) !Identity {
        if (bytes.len == 0 or bytes.len > max_record_bytes) return error.StoreRootEnrollmentChanged;
        const confirmed = record_reader.parseFromSlice(Identity, a, bytes, .{ .ignore_unknown_fields = false, .max_value_len = max_record_bytes }) catch |err|
            return if (err == error.OutOfMemory) err else error.StoreRootEnrollmentChanged;
        defer confirmed.deinit();
        confirmed.value.validate() catch return error.StoreRootEnrollmentChanged;
        return confirmed.value;
    }

    /// A historical claim can predate enrollment, so only the catalog can
    /// supply the verifier ID.
    pub fn confirmedIdentity(self: Identity, a: std.mem.Allocator, bytes: []const u8) !Identity {
        const confirmed = try decodeRecord(a, bytes);
        if (!confirmed.matchesClaim(self)) return error.StoreRootEnrollmentChanged;
        return confirmed;
    }

    /// Construct a range owner only after confirming the exact current store
    /// enrollment against the authoritative metadata response.
    pub fn managedTableReplica(self: Identity, a: std.mem.Allocator, observed: []const u8, group: key_policy.SnapshotBinding) !key_policy.ManagedTableReplica {
        try self.requireEnrolled(a, observed);
        try group.validate();
        if (!std.mem.eql(u8, &self.metadata_incarnation, &group.metadata_incarnation)) return error.StoreRootEnrollmentChanged;
        return .{ .group = group, .store_enrollment = try self.legacy().digest() };
    }

    /// Verify the storage acknowledgment against the catalog's reserved file,
    /// exact immutable policy digest, current placement and store enrollment.
    pub fn confirmManagedTableFile(self: Identity, a: std.mem.Allocator, observed: []const u8, group: key_policy.SnapshotBinding, policy_id: [16]u8, file_policy: [32]u8, expected: key_policy.ManagedFileExpectation, installed: key_policy.ManagedFileProof) ![16]u8 {
        const replica = try self.managedTableReplica(a, observed, group);
        const binding = try replica.bindFile(group.namespace.table_id, policy_id, file_policy);
        try expected.confirm(binding, installed);
        return installed.file_id;
    }

    pub fn sameStore(self: @This(), other: @This()) bool {
        return self.node_id == other.node_id and self.store_id == other.store_id and
            std.mem.eql(u8, &self.metadata_incarnation, &other.metadata_incarnation);
    }

    pub fn digest(self: @This()) ![32]u8 {
        try self.validate();
        var hash = std.crypto.hash.Blake3.init(.{});
        if (self.pq_key_id) |id| {
            hash.update(pq_context);
            hash.update(&id);
        } else hash.update("antfly/store-root-enrollment/v1");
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

/// Caller-owned encoding shared by standalone startup and admin enrollment.
/// The signed request borrows the public bytes until serialization completes.
pub const HybridProof = struct {
    public_key: [2 * MLDSA87.PublicKey.encoded_length]u8,
    signature: [2 * MLDSA87.Signature.encoded_length]u8,

    pub fn sign(self: *@This(), identity: Identity, legacy: root_keys.State, pq: *const root_keys.PqIdentity) !Request {
        return self.signWithReplacement(identity, legacy, pq, null);
    }

    pub fn signWithReplacement(self: *@This(), identity: Identity, legacy: root_keys.State, pq: *const root_keys.PqIdentity, replaces_root: ?u128) !Request {
        if (identity.root_incarnation != pq.root_incarnation or legacy.root_incarnation != pq.root_incarnation or
            !std.mem.eql(u8, &identity.public_key, &legacy.public_key)) return error.InvalidStoreRootEnrollment;
        // An initial promotion may add a verifier. An explicit catalog pin
        // must still describe the prepared physical root on a retry.
        if (identity.pq_key_id) |expected| {
            if (!std.mem.eql(u8, &expected, &pq.key_id)) return error.InvalidStoreRootEnrollment;
        }
        var target = identity;
        target.pq_key_id = pq.key_id;
        const digest = try (Request{ .identity = target, .signature = undefined, .replaces_root = replaces_root }).signingDigest();
        var public: root_keys.PqPublicKey = undefined;
        const next_signature = enrollment_proof.signWithVerifier(pq, &digest, &public) catch |err| switch (err) {
            error.InvalidRootSigningIdentity => return error.InvalidStoreRootEnrollment,
            else => return err,
        };
        self.public_key = std.fmt.bytesToHex(public, .lower);
        self.signature = std.fmt.bytesToHex(next_signature, .lower);
        return .{
            .identity = target,
            .replaces_root = replaces_root,
            .signature = try legacy.sign(&digest),
            .mldsa87 = .{ .public_key = &self.public_key, .signature = &self.signature },
        };
    }
};

pub const Request = struct {
    identity: Identity,
    /// Proof of possession is in addition to the administrator's body-bound
    /// grant. Neither possession nor the service credential grants enrollment.
    signature: [64]u8,
    replaces_root: ?u128 = null,
    mldsa87: ?PqBinding = null,

    /// The final proposal must fence all voters, even after an earlier
    /// preflight. Historical replacement and enrollment rows keep their
    /// original decoder requirements. Validate signatures at admission.
    pub fn decoderVersion(alloc: std.mem.Allocator, bytes: []const u8) std.mem.Allocator.Error!u16 {
        const protocol = @import("topology_protocol.zig");
        if (bytes.len > max_command_bytes) return protocol.current_version;
        const parsed = record_reader.parseFromSlice(Request, alloc, bytes, .{}) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return protocol.current_version,
        };
        defer parsed.deinit();
        const request = parsed.value;
        if (request.mldsa87 != null or request.identity.pq_key_id != null) return protocol.pq_store_root_version;
        if (request.replaces_root != null) return protocol.store_root_replacement_version;
        return protocol.store_root_enrollment_version;
    }

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return (std.mem.eql(u8, field, "mldsa87") and self.mldsa87 == null) or
            (std.mem.eql(u8, field, "replaces_root") and self.replaces_root == null);
    }

    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try writeFields(self, writer);
    }

    pub fn signingDigest(self: @This()) ![32]u8 {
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
        const digest = try self.signingDigest();
        root_keys.verify(self.identity.public_key, &digest, self.signature) catch return error.InvalidStoreRootEnrollment;
        if (self.identity.pq_key_id) |expected| {
            const proof = self.mldsa87 orelse return error.InvalidStoreRootEnrollment;
            const public = try proof.publicBytes();
            const sig = try decodeHex(MLDSA87.Signature.encoded_length, proof.signature);
            enrollment_proof.verifyPinned(expected, &public, &digest, &sig) catch return error.InvalidStoreRootEnrollment;
        } else if (self.mldsa87 != null) return error.InvalidStoreRootEnrollment;
    }

    /// Only fixtures may construct classical records for historical replay.
    pub fn sign(identity: Identity, seed: [32]u8) !@This() {
        return signWithReplacement(identity, seed, null);
    }

    pub fn signWithReplacement(identity: Identity, seed: [32]u8, replaces_root: ?u128) !@This() {
        if (!@import("builtin").is_test) @compileError("new store-root enrollments require ML-DSA-87");
        var root: root_keys.State = .{ .seed = seed, .root_incarnation = identity.root_incarnation, .public_key = identity.public_key };
        defer std.crypto.secureZero(u8, &root.seed);
        var request: @This() = .{ .identity = identity, .signature = undefined, .replaces_root = replaces_root };
        request.signature = root.sign(&try request.signingDigest()) catch return error.InvalidStoreRootEnrollment;
        return request;
    }
};

pub const pq_key_suffix = ":mldsa87";
pub const native_restore_pq_required_suffix = ":native-restore-mldsa87";

/// Journal coverage is limited to the canonical physical-root address,
/// its enrolled verifier, and the irreversible native restore marker.
pub fn recordParent(address: []const u8) ?[]const u8 {
    const head = "metadata:";
    const middle = ":store-root-enrollment:";
    const store_start = head.len + 16 + middle.len;
    const root_start = store_start + 16 + 1;
    const end = root_start + 32;
    if (address.len < end or !std.mem.startsWith(u8, address, head) or
        !std.mem.eql(u8, address[head.len + 16 .. store_start], middle) or address[root_start - 1] != ':') return null;
    const suffix = address[end..];
    if (suffix.len != 0 and !std.mem.eql(u8, suffix, pq_key_suffix) and !std.mem.eql(u8, suffix, native_restore_pq_required_suffix)) return null;
    for ([_][]const u8{ address[head.len..][0..16], address[store_start..][0..16], address[root_start..end] }) |field| {
        if (std.mem.allEqual(u8, field, '0')) return null;
        for (field) |digit| switch (digit) {
            '0'...'9', 'a'...'f' => {},
            else => return null,
        };
    }
    return address[0..end];
}

pub fn pqKey(buf: []u8, group_id: u64, store_id: u64, root: u128) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:store-root-enrollment:{x:0>16}:{x:0>32}" ++ pq_key_suffix, .{ group_id, store_id, root });
}

pub fn nativeRestorePqRequiredKey(buf: []u8, group_id: u64, store_id: u64, root: u128) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:store-root-enrollment:{x:0>16}:{x:0>32}" ++ native_restore_pq_required_suffix, .{ group_id, store_id, root });
}

pub fn nativeRestorePqRequiredParent(group: u64, candidate: []const u8) ?[]const u8 {
    if (!std.mem.endsWith(u8, candidate, native_restore_pq_required_suffix)) return null;
    var buf: [96]u8 = undefined;
    const head = prefix(&buf, group) catch unreachable;
    if (!std.mem.startsWith(u8, candidate, head)) return null;
    return candidate[0 .. candidate.len - native_restore_pq_required_suffix.len];
}

pub fn prefix(buf: []u8, group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:store-root-enrollment:", .{group_id});
}

pub fn storePrefix(buf: []u8, group_id: u64, store_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:store-root-enrollment:{x:0>16}:", .{ group_id, store_id });
}

pub fn key(buf: []u8, group_id: u64, store_id: u64, root: u128) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:store-root-enrollment:{x:0>16}:{x:0>32}", .{ group_id, store_id, root });
}

pub const Authority = struct {
    origin: u128,
    generation: u64 = 0,
    successor: ?Identity = null,
};

const authority_kind = ":store-root-enrollment:authority:";

/// Under the enrollment projection prefix so snapshots carry the fence.
pub fn authorityKey(buf: []u8, group_id: u64, store_id: u64, root: u128) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}" ++ authority_kind ++ "{x:0>16}:{x:0>32}", .{ group_id, store_id, root });
}

pub fn authorityPrefix(buf: []u8, group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}" ++ authority_kind, .{group_id});
}

pub const AuthorityAddress = struct { group: u64, store: u64, root: u128 };

/// A replacement edge is private checkpoint state, even when either endpoint
/// has a released classical enrollment. Share its address with offline repair.
pub fn authorityAddress(address: []const u8) !?AuthorityAddress {
    const start = "metadata:".len;
    const end = start + 16;
    if (address.len < end or !std.mem.startsWith(u8, address, "metadata:") or
        !std.mem.startsWith(u8, address[end..], authority_kind)) return null;
    const tail = address[end + authority_kind.len ..];
    if (tail.len != 49 or tail[16] != ':') return error.InvalidStoreRootEnrollment;
    const group = try std.fmt.parseInt(u64, address[start..end], 16);
    const store = try std.fmt.parseInt(u64, tail[0..16], 16);
    const root = try std.fmt.parseInt(u128, tail[17..], 16);
    var buf: [128]u8 = undefined;
    if (group == 0 or store == 0 or root == 0 or !std.mem.eql(u8, address, try authorityKey(&buf, group, store, root)))
        return error.InvalidStoreRootEnrollment;
    return .{ .group = group, .store = store, .root = root };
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
    const protocol = @import("topology_protocol.zig");
    try expectDecoderFloor(request, protocol.store_root_enrollment_version);
    try expectDecoderFloor(try Request.signWithReplacement(identity, seed, 3), protocol.store_root_replacement_version);
    try std.testing.expectEqual(protocol.current_version, try Request.decoderVersion(a, "{"));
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

fn expectDecoderFloor(request: Request, floor: u16) !void {
    const a = std.testing.allocator;
    const encoded = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(encoded);
    try std.testing.expectEqual(floor, try @import("service.zig").transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_store_root_enrollment = encoded }));
}

test "store root enrollment authenticates its ML-DSA verifier and proof" {
    const seed: [32]u8 = @splat(7);
    const pair = try Ed25519.KeyPair.generateDeterministic(seed);
    const pq_seed: [32]u8 = @splat(13);
    const public = (try MLDSA87.KeyPair.generateDeterministic(pq_seed)).public_key.toBytes();
    const root: root_keys.PqIdentity = .{ .root_incarnation = 7, .seed = pq_seed, .key_id = root_keys.pqKeyId(&public) };
    const identity: Identity = .{
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .node_id = 3,
        .store_id = 5,
        .root_incarnation = root.root_incarnation,
        .public_key = pair.public_key.toBytes(),
        .pq_key_id = root.key_id,
    };
    var request = try Request.sign(identity, seed);
    try std.testing.expectError(error.InvalidStoreRootEnrollment, request.validate());
    const encoded_public = std.fmt.bytesToHex(public, .lower);
    const digest = try identity.digest();
    // Independent fixture for the original enrollment domain.
    const signature = std.fmt.bytesToHex(try root.sign(&digest, "antfly/store-root-enrollment/v2/ml-dsa-87"), .lower);
    request.mldsa87 = .{ .public_key = &encoded_public, .signature = &signature };
    try request.validate();
    const legacy: root_keys.State = .{ .root_incarnation = 7, .seed = seed, .public_key = identity.public_key };
    var proof: HybridProof = undefined;
    const promoted = try proof.sign(identity.legacy(), legacy, &root);
    try std.testing.expectEqualDeep(identity, promoted.identity);
    try promoted.validate();
    const protocol = @import("topology_protocol.zig");
    try expectDecoderFloor(promoted, protocol.pq_store_root_version);
    try expectDecoderFloor(try proof.signWithReplacement(identity, legacy, &root, 3), protocol.pq_store_root_version);
    const retry = try proof.sign(identity, legacy, &root);
    try retry.validate();
    var conflict = identity;
    conflict.pq_key_id.?[0] ^= 1;
    try std.testing.expectError(error.InvalidStoreRootEnrollment, proof.sign(conflict, legacy, &root));

    const wrong_public = std.fmt.bytesToHex((try MLDSA87.KeyPair.generateDeterministic(@splat(14))).public_key.toBytes(), .lower);
    request.mldsa87.?.public_key = &wrong_public;
    try std.testing.expectError(error.InvalidStoreRootEnrollment, request.validate());
}
