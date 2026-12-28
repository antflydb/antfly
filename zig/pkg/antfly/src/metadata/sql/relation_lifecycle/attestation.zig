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

//! Durable initialized/adopted primary facts. Only the native owner may
//! produce the observation; enrollment, Boot and metadata cuts are rejoined
//! independently when the signed postimage is published.
const std = @import("std");
const persistence = @import("antfly_local_sources").common_topology_records.RelationPersistence;
const enrollment = @import("../../store_root_enrollment.zig");
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;

/// Existing intents may follow the same physical image through a clean
/// process restart. Process/reporter freshness is rejoined separately; it is
/// not part of this immutable root authority.
pub fn nativeAuthorityDigest(identity: enrollment.Identity, pin: persistence.PhysicalPin) ![32]u8 {
    try identity.validate();
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly/native-relation/control-root/v1\x00");
    hash.update(&try identity.digest());
    hash.update(&try pin.encode());
    var out: [32]u8 = undefined;
    hash.final(&out);
    return out;
}

pub fn nativeReportDigest(report: anytype) ![32]u8 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly/native-relation/group-observation/v1\x00");
    var writer = std.Io.Writer.Hashing(std.crypto.hash.Blake3).initHasher(hash, &.{});
    try std.json.Stringify.value(report, .{}, &writer.writer);
    var out: [32]u8 = undefined;
    writer.hasher.final(&out);
    return out;
}

pub const CreationScope = struct {
    plan_id: [16]u8,
    plan_digest: [32]u8,

    pub fn validate(self: CreationScope) !void {
        if (std.mem.allEqual(u8, &self.plan_id, 0) or std.mem.allEqual(u8, &self.plan_digest, 0)) return error.InvalidSqlRelationPersistence;
    }
};

// Keep the signature outside the 4 KiB lifetime row and every copy of an
// image in the recovery ledger. Version 2 commits to the additional proof
// in the classical digest and in all dependent image and adoption digests.
const binding_proof = @import("../../hybrid_proof.zig").detached.Family.binding;
const pq_context = binding_proof.context();
pub const pq_prefix = "\x00\x00__metadata__:system_catalog:";
pub fn proofPrefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, pq_prefix ++ "{d}:sql_binding_pq:", .{group});
}
fn requiredBytes(reader: anytype, key: []const u8) ![]const u8 {
    return reader.get(key) catch |err| return if (err == error.NotFound) error.InvalidSqlRelationPersistence else err;
}

pub fn validProofRow(suffix: []const u8, value: []const u8) bool {
    const floor = std.mem.startsWith(u8, suffix, "required:");
    const hex = if (floor) suffix["required:".len..] else if (std.mem.startsWith(u8, suffix, "signature:")) suffix["signature:".len..] else return false;
    if (floor) {
        if (hex.len != 16 or std.mem.allEqual(u8, hex, '0') or !std.mem.eql(u8, value, &.{2})) return false;
    } else if (hex.len != 64 or value.len != @sizeOf(signing.PqSignature)) return false;
    for (hex) |c| switch (c) {
        '0'...'9', 'a'...'f' => {},
        else => return false,
    };
    return true;
}

pub fn floorKey(buf: []u8, group: u64, store: u64) ![]const u8 {
    var prefix: [96]u8 = undefined;
    return std.fmt.bufPrint(buf, "{s}required:{x:0>16}", .{ try proofPrefix(&prefix, group), store });
}

pub const SignedBinding = struct {
    version: u8 = 1,
    kind: enum { initialized, adopted },
    metadata_group_id: u64,
    boot_generation: u64,
    identity: enrollment.Identity,
    reporter_incarnation: u64,
    binding: persistence.NativeBinding,
    /// The existing hidden restore/population reservation owns this receipt
    /// before its globally allocated target table becomes publicly visible.
    creation_scope: ?CreationScope = null,
    previous_descriptor_fingerprint: ?[32]u8 = null,
    previous_binding_digest: ?[32]u8 = null,
    signature: [64]u8 = @splat(0),

    pub fn digest(self: SignedBinding) ![32]u8 {
        try self.identity.validate();
        try self.binding.validate();
        if ((self.version != 1 and self.version != 2) or self.metadata_group_id == 0 or self.boot_generation == 0 or self.reporter_incarnation == 0 or
            self.identity.node_id != self.binding.descriptor.owner_node_id or self.identity.store_id != self.binding.descriptor.owner_store_id or
            ((self.kind == .adopted) != (self.previous_descriptor_fingerprint != null)) or
            ((self.kind == .adopted) != (self.previous_binding_digest != null)) or
            (self.kind == .adopted and self.binding.descriptor.kind != .unlogged)) return error.InvalidSqlRelationPersistence;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/sql-relation-native-durable-binding/v1\x00");
        hash.update(&.{ self.version, @backingInt(self.kind) });
        hash.update(&try self.identity.digest());
        hash.update(&try self.binding.digest());
        hash.update(&.{@intFromBool(self.creation_scope != null)});
        if (self.creation_scope) |scope| {
            try scope.validate();
            hash.update(&scope.plan_id);
            hash.update(&scope.plan_digest);
        }
        var number: [8]u8 = undefined;
        for ([_]u64{ self.metadata_group_id, self.boot_generation, self.reporter_incarnation }) |value| {
            std.mem.writeInt(u64, &number, value, .little);
            hash.update(&number);
        }
        if (self.previous_binding_digest) |previous| {
            if (std.mem.allEqual(u8, &previous, 0)) return error.InvalidSqlRelationPersistence;
            hash.update(&previous);
        }
        if (self.previous_descriptor_fingerprint) |previous| {
            if (std.mem.allEqual(u8, &previous, 0)) return error.InvalidSqlRelationPersistence;
            hash.update(&previous);
        }
        var result: [32]u8 = undefined;
        hash.final(&result);
        return result;
    }

    pub fn sign(value: SignedBinding, root: signing.State) !SignedBinding {
        if (value.identity.root_incarnation != root.root_incarnation or !std.mem.eql(u8, &value.identity.public_key, &root.public_key)) return error.SqlRelationOwnerChanged;
        var result = value;
        result.signature = try root.sign(&try value.digest());
        return result;
    }

    pub fn proofKey(self: *const SignedBinding, buf: []u8) ![]const u8 {
        var prefix: [96]u8 = undefined;
        return std.fmt.bufPrint(buf, "{s}signature:{s}", .{ try proofPrefix(&prefix, self.metadata_group_id), std.fmt.bytesToHex(try self.digest(), .lower) });
    }

    fn transcript(self: *const SignedBinding, key_id: [32]u8) ![48]u8 {
        if (self.version != 2) return error.InvalidSqlRelationPersistence;
        var hash = std.crypto.hash.sha2.Sha384.init(.{});
        hash.update(pq_context ++ "\x00");
        hash.update(&key_id);
        hash.update(&try self.digest());
        hash.update(&self.signature);
        return hash.finalResult();
    }

    pub fn signHybrid(self: *SignedBinding, root: signing.State, pq: *const signing.PqIdentity) !signing.PqSignature {
        try self.verify();
        if (pq.root_incarnation != root.root_incarnation) return error.SqlRelationOwnerChanged;
        var next = self.*;
        next.version = 2;
        next = try next.sign(root);
        const signature = try binding_proof.signRaw(pq, &try next.transcript(pq.key_id));
        self.* = next;
        return signature;
    }

    pub fn verifyPq(self: *const SignedBinding, public: *const signing.PqPublicKey, signature_bytes: *const signing.PqSignature) !void {
        try self.verify();
        binding_proof.verifyRaw(public, &try self.transcript(signing.pqKeyId(public)), signature_bytes) catch return error.InvalidSqlRelationPersistence;
    }

    /// Compare two already authenticated observations of a retained image.
    /// Clean restarts can replace the process receipt. Intermediate receipts
    /// may have been overwritten, so only consecutive boots can be joined
    /// directly here. Fresh adoption still requires the exact predecessor.
    pub fn retainsImage(self: *const SignedBinding, first: *const SignedBinding) !bool {
        if (self.boot_generation == first.boot_generation)
            return std.mem.eql(u8, &try self.digest(), &try first.digest());
        if (self.boot_generation < first.boot_generation or self.kind != .adopted or
            self.version < first.version or self.metadata_group_id != first.metadata_group_id or
            std.mem.eql(u8, &self.binding.native_instance, &first.binding.native_instance) or
            !std.meta.eql(self.creation_scope, first.creation_scope) or
            !std.mem.eql(u8, &try self.identity.digest(), &try first.identity.digest()) or
            !self.binding.descriptor.eql(first.binding.descriptor) or
            !(try persistence.PhysicalPin.fromBinding(self.binding)).eql(try persistence.PhysicalPin.fromBinding(first.binding)) or
            !std.mem.eql(u8, &(self.previous_descriptor_fingerprint orelse return false), &try first.binding.descriptor.fingerprint()))
            return false;
        if (self.boot_generation - first.boot_generation == 1)
            return std.mem.eql(u8, &(self.previous_binding_digest orelse return false), &try first.digest());
        return true;
    }

    // The physical enrollment is immutable. A successor reporter's key
    // must never be used to authenticate an earlier boot's image.
    pub fn verifyRetainedPq(self: *const SignedBinding, reader: anytype, group: u64) !void {
        if (self.metadata_group_id != group or (self.version != 1 and self.version != 2)) return error.InvalidSqlRelationPersistence;
        const hybrid = @import("../../hybrid_proof.zig");
        var buf: [256]u8 = undefined;
        if (self.version == 2) {
            const floor = try requiredBytes(reader, try floorKey(&buf, group, self.identity.store_id));
            if (!std.mem.eql(u8, floor, &.{2})) return error.InvalidSqlRelationPersistence;
        }
        var scratch: [8192]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&scratch);
        // A v1 image has no detached verifier to check the inner signature.
        if (self.version == 1) try self.verify();
        // A v1 image can predate enrollment. A retained pin for its exact
        // root is authoritative even after a different root takes over.
        const enrolled = hybrid.lookupEnrollment(fixed.allocator(), reader, group, self.identity, 4096) catch |err| {
            if (err != error.NotFound) return err;
            if (self.version == 1 and self.identity.pq_key_id == null) return;
            return error.InvalidSqlRelationPersistence;
        };
        if (self.version == 1) return;
        // Copy before fetching the detached signature from the same reader.
        const public = (hybrid.lookupVerifier(reader, group, enrolled) catch |err| switch (err) {
            error.NotFound => return error.InvalidSqlRelationPersistence,
            else => return err,
        }).*;
        const sig = try requiredBytes(reader, try self.proofKey(&buf));
        if (sig.len != @sizeOf(signing.PqSignature)) return error.InvalidSqlRelationPersistence;
        try self.verifyPq(&public, sig[0..@sizeOf(signing.PqSignature)]);
    }

    // Local structural and classical verification. A v2 admission additionally
    // calls verifyPq and durable metadata readers call verifyRetainedPq.
    pub fn verify(self: SignedBinding) !void {
        signing.verify(self.identity.public_key, &try self.digest(), self.signature) catch return error.InvalidSqlRelationPersistence;
    }
};
