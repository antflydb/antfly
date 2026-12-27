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

//! Image-bound completion of native empty-target acceptance installation.
//! This proves only a committed target effect, never a source retirement or
//! transaction decision. The metadata writer independently rejoins the current
//! target attempt, initialized image, Boot and root enrollment before admission.
const std = @import("std");
const local = @import("antfly_local_sources");
const lifetime = local.common_topology_records.RelationPersistence;
const native = local.storage_db_native_empty_generation;
const identity = local.storage_db_doc_identity_namespace;
const signing = local.storage_db_root_signing_identity;
const enrollment = @import("store_root_enrollment.zig");
const Digest = [32]u8;
const pq_context = detached.Family.restore.context();
const proofs = @import("hybrid_proof.zig");
const detached = proofs.detached;
const Sha384 = std.crypto.hash.sha2.Sha384;

const PqProof = struct {
    signature: detached.EncodedSignature,

    pub fn nativeJsonStringify(self: PqProof, writer: anytype) @TypeOf(writer.*).Error!void {
        try writer.beginObject();
        try writer.objectField("signature");
        try writer.write(self.signature[0..]);
        try writer.endObject();
    }

    pub const jsonStringify = nativeJsonStringify;

    fn decode(self: *const PqProof) !signing.PqSignature {
        return detached.decodeSignature(&self.signature) catch return error.InvalidRestoreStaging;
    }
};

pub const Proof = @import("store_root_attestation.zig").ProofFor(.native_restore);
pub const Attempt = struct {
    number: u64,
    digest: Digest,
    pub fn validate(self: Attempt) !void {
        if (self.number == 0 or std.mem.allEqual(u8, &self.digest, 0)) return error.InvalidRestoreStaging;
    }
};
pub const Acceptance = struct {
    metadata_group_id: u64,
    group_id: u64,
    range_id: u64,
    plan_digest: Digest,
    attempt: Attempt,
    initialized_digest: Digest,
    descriptor_fingerprint: Digest,
    boot_generation: u64,
    native_instance: [16]u8,
    installed: native.Receipt,
    proof: Proof,
    native_restore_mldsa87: ?PqProof = null,

    pub fn nativeJsonSkipField(self: Acceptance, comptime name: []const u8) bool {
        return std.mem.eql(u8, name, "native_restore_mldsa87") and self.native_restore_mldsa87 == null;
    }

    pub fn jsonStringify(self: Acceptance, writer: anytype) @TypeOf(writer.*).Error!void {
        try enrollment.writeFields(self, writer);
    }

    fn validateFacts(self: Acceptance) !void {
        try self.attempt.validate();
        _ = try self.installed.encode();
        const pin = self.proof.native_pin orelse return error.InvalidRestoreStaging;
        try pin.validate();
        if (self.metadata_group_id == 0 or self.group_id == 0 or self.range_id == 0 or self.boot_generation == 0 or
            std.mem.allEqual(u8, &self.native_instance, 0) or std.mem.allEqual(u8, &self.plan_digest, 0) or
            std.mem.allEqual(u8, &self.initialized_digest, 0) or std.mem.allEqual(u8, &self.descriptor_fingerprint, 0) or
            self.proof.authority != .native or self.range_id != pin.range_id or
            !self.installed.position.namespace.eql(.{ .table_id = pin.table_id, .shard_id = pin.shard_id, .range_id = pin.range_id })) return error.InvalidRestoreStaging;
    }
    pub fn digest(self: Acceptance) !Digest {
        try self.validateFacts();
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/native-restore-acceptance/logical/v1\x00");
        try self.hashFacts(&hash);
        var out: Digest = undefined;
        hash.final(&out);
        return out;
    }

    fn hashFacts(self: *const Acceptance, hash: anytype) !void {
        for ([_]u64{ self.metadata_group_id, self.group_id, self.range_id, self.attempt.number, self.boot_generation }) |value| {
            hashInt(hash, u64, value);
        }
        hash.update(&self.plan_digest);
        hash.update(&self.attempt.digest);
        hash.update(&self.initialized_digest);
        hash.update(&self.descriptor_fingerprint);
        hash.update(&self.native_instance);
        hash.update(&try self.installed.encode());
        hash.update(&try self.proof.native_pin.?.encode());
    }

    fn hashInt(hash: anytype, comptime T: type, value: T) void {
        var bytes: [@sizeOf(T)]u8 = undefined;
        std.mem.writeInt(T, &bytes, value, .little);
        hash.update(&bytes);
    }

    fn pqTranscript(self: *const Acceptance, key_id: [32]u8) ![Sha384.digest_length]u8 {
        try self.validateFacts();
        const root = self.proof.identity;
        try root.validate();
        var hash = Sha384.init(.{});
        hash.update(pq_context ++ "\x00");
        try self.hashFacts(&hash);
        hash.update(&root.metadata_incarnation);
        hashInt(&hash, u64, root.node_id);
        hashInt(&hash, u64, root.store_id);
        hashInt(&hash, u128, root.root_incarnation);
        hash.update(&root.public_key);
        if (root.pq_key_id) |claimed| {
            if (!std.crypto.timing_safe.eql(Digest, claimed, key_id)) return error.InvalidGenerationPublication;
        }
        hash.update(&.{@intFromBool(root.pq_key_id != null)});
        hash.update(&key_id);
        hashInt(&hash, u64, self.proof.reporter_incarnation);
        hashInt(&hash, u64, self.proof.root_generation);
        hash.update(&self.proof.authority.native);
        hash.update(&self.proof.signature);
        var out: [Sha384.digest_length]u8 = undefined;
        hash.final(&out);
        return out;
    }

    pub fn countersign(self: *Acceptance, root: *const signing.PqIdentity, enrolled_key_id: Digest) !void {
        try self.verify();
        if (root.root_incarnation != self.proof.identity.root_incarnation or
            !std.crypto.timing_safe.eql(Digest, root.key_id, enrolled_key_id)) return error.InvalidGenerationPublication;
        self.native_restore_mldsa87 = .{ .signature = try detached.Family.restore.sign(root, &try self.pqTranscript(enrolled_key_id)) };
    }

    /// The verifier must come from the enrollment for this receipt's physical root.
    pub fn verifyPq(self: *const Acceptance, public: *const signing.PqPublicKey) !void {
        try self.verify();
        const pq = &(self.native_restore_mldsa87 orelse return error.InvalidGenerationPublication);
        const key_id = signing.pqKeyId(public);
        const raw = try pq.decode();
        detached.Family.restore.verifyRaw(public, &try self.pqTranscript(key_id), &raw) catch
            return error.InvalidGenerationPublication;
    }

    /// Rejoin admitted evidence with its immutable enrollment. The current
    /// store report may refer to a successor root or another reporter.
    pub fn verifyRetainedPq(self: *const Acceptance, a: std.mem.Allocator, reader: anytype, group: u64) !void {
        if (self.metadata_group_id != group) return error.InvalidRestoreStaging;
        const claim = self.proof.identity;
        const historical = self.native_restore_mldsa87 == null;
        if (historical) try self.verify();
        const confirmed = proofs.lookupEnrollment(a, reader, group, claim, 4096) catch |err| switch (err) {
            // A released receipt may predate enrollment. If its original
            // root is recorded, that pin is authoritative even after rotation.
            error.NotFound => {
                if (historical and claim.pq_key_id == null) return;
                return err;
            },
            error.StoreRootEnrollmentChanged => return error.InvalidRestoreStaging,
            else => return err,
        };
        if (historical) return;
        const key_id = confirmed.pq_key_id orelse return error.InvalidRestoreStaging;
        var buf: [256]u8 = undefined;
        const required = try reader.get(try enrollment.nativeRestorePqRequiredKey(&buf, group, claim.store_id, claim.root_incarnation));
        if (!std.mem.eql(u8, required, &key_id)) return error.InvalidRestoreStaging;
        const public = proofs.lookupVerifier(reader, group, confirmed) catch |err| switch (err) {
            error.StoreRootEnrollmentChanged => return error.InvalidRestoreStaging,
            else => return err,
        };
        try self.verifyPq(public);
    }

    /// Old receipts keep their logical completion ID. The extended form binds
    /// both signatures so a stored hybrid receipt cannot lose its extension
    /// while keeping its existing completion ID.
    pub fn completionDigest(self: *const Acceptance) !Digest {
        const pq = &(self.native_restore_mldsa87 orelse return self.digest());
        const classical = try self.proof.commitment(try self.digest());
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/native-restore-acceptance/hybrid-completion/v1\x00");
        hash.update(&classical);
        hash.update(&pq.signature);
        var out: Digest = undefined;
        hash.final(&out);
        return out;
    }
    pub fn verify(self: Acceptance) !void {
        try self.proof.verify(try self.digest());
    }
    pub fn requireLogical(self: Acceptance, group: u64, plan: Digest, scope: Digest, install: native.Install, descriptor: lifetime.Descriptor, namespace: identity.Namespace) !void {
        if (!std.mem.eql(u8, &install.scope, &scope)) return error.InvalidRestoreStaging;
        return self.requireLogicalProof(group, plan, scope, install.origin.kind(), try install.origin.digest(), try install.digest(), descriptor, namespace);
    }

    pub fn requireLogicalProof(self: Acceptance, group: u64, plan: Digest, scope: Digest, origin_kind: @FieldType(@FieldType(Acceptance, "installed"), "origin_kind"), origin_digest: Digest, install_digest: Digest, descriptor: lifetime.Descriptor, namespace: identity.Namespace) !void {
        try self.verify();
        if (descriptor.kind != .unlogged or group != self.group_id or self.range_id != namespace.range_id or
            !std.mem.eql(u8, &plan, &self.plan_digest) or !std.mem.eql(u8, &scope, &self.installed.scope) or
            self.installed.origin_kind != origin_kind or !std.mem.eql(u8, &origin_digest, &self.installed.origin_digest) or
            !std.mem.eql(u8, &install_digest, &self.installed.install_digest) or
            !std.mem.eql(u8, &try descriptor.fingerprint(), &self.descriptor_fingerprint)) return error.InvalidRestoreStaging;
        const pin = self.proof.native_pin.?;
        if (pin.data_generation != descriptor.data_generation or pin.table_id != namespace.table_id or pin.shard_id != namespace.shard_id or pin.range_id != namespace.range_id or
            self.proof.identity.node_id != descriptor.owner_node_id or self.proof.identity.store_id != descriptor.owner_store_id) return error.InvalidRestoreStaging;
    }
    /// Adoption preserves the signing root and native authority even when
    /// the reporter changes. Recheck both against the signed image on replay
    /// without requiring a later enrollment or the original process.
    pub fn requireImageAuthority(self: *const Acceptance, owner: enrollment.Identity) !void {
        const pin = self.proof.native_pin orelse return error.InvalidGenerationPublication;
        if (self.proof.authority != .native or
            !std.mem.eql(u8, &try self.proof.identity.digest(), &try owner.digest()) or
            !std.mem.eql(u8, &self.proof.authority.native, &try @import("sql/relation_lifecycle/attestation.zig").nativeAuthorityDigest(owner, pin)))
            return error.InvalidGenerationPublication;
    }

    /// Historical accepted evidence survives clean process adoption, but never
    /// an attempt/root replacement. The current PID is checked separately at
    /// admission; it is not a permanent restriction on an accepted receipt.
    pub fn requireImage(self: Acceptance, initialized: lifetime.NativeBinding, attempt: Attempt) !void {
        try self.verify();
        try initialized.validate();
        try attempt.validate();
        if (!std.meta.eql(self.attempt, attempt) or !self.proof.native_pin.?.eql(try lifetime.PhysicalPin.fromBinding(initialized)) or
            self.proof.identity.node_id != initialized.descriptor.owner_node_id or self.proof.identity.store_id != initialized.descriptor.owner_store_id or
            !std.mem.eql(u8, &self.descriptor_fingerprint, &try initialized.descriptor.fingerprint())) return error.InvalidRestoreStaging;
    }
    /// The caller has authenticated the retained binding at this metadata
    /// cut. Only clean adoption permits a receipt from an earlier boot.
    /// Within one boot the original process and full image are still known.
    pub fn requireRetainedImage(self: *const Acceptance, initialized: *const @import("sql/relation_lifecycle/attestation.zig").SignedBinding, attempt: Attempt) !void {
        try self.requireImage(initialized.binding, attempt);
        try self.requireImageAuthority(initialized.identity);
        if (self.metadata_group_id != initialized.metadata_group_id or self.boot_generation > initialized.boot_generation)
            return error.InvalidRestoreStaging;
        if (self.boot_generation == initialized.boot_generation) {
            if (self.proof.reporter_incarnation != initialized.reporter_incarnation or
                !std.mem.eql(u8, &self.native_instance, &initialized.binding.native_instance) or
                !std.mem.eql(u8, &self.initialized_digest, &try initialized.binding.digest())) return error.InvalidRestoreStaging;
        } else if (initialized.kind != .adopted or std.mem.eql(u8, &self.native_instance, &initialized.binding.native_instance)) {
            return error.InvalidRestoreStaging;
        }
    }

    /// Accepting-writer check after current initialized/Boot enrollment has
    /// been authenticated in the same metadata transaction. Stored historical
    /// signatures remain verifiable, but cannot acknowledge a replacement image.
    pub fn requireInitialized(self: Acceptance, initialized: lifetime.NativeBinding, generation: u64, instance: [16]u8, attempt: Attempt) !void {
        try self.requireImage(initialized, attempt);
        if (initialized.has_user_data or initialized.has_transaction_state or
            !std.mem.eql(u8, &self.initialized_digest, &try initialized.digest()) or
            !std.mem.eql(u8, &self.descriptor_fingerprint, &try initialized.descriptor.fingerprint()) or
            self.boot_generation != generation or !std.mem.eql(u8, &self.native_instance, &instance) or
            !std.mem.eql(u8, &initialized.native_instance, &instance)) return error.InvalidRestoreStaging;
    }
};

test "SQL relation lifetime native restore acceptance binds actual image position attempt and current initialized Boot" {
    const a = std.testing.allocator;
    const seed: [32]u8 = @splat(7);
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const root: local.storage_db_root_signing_identity.State = .{ .root_incarnation = 11, .seed = seed, .public_key = pair.public_key.toBytes() };
    const descriptor: lifetime.Descriptor = .{ .kind = .unlogged, .owner_node_id = 9, .owner_store_id = 11, .generation_instance = @splat(1), .data_generation = 3 };
    const initialized: lifetime.NativeBinding = .{
        .descriptor = descriptor,
        .native_instance = @splat(1),
        .table_id = 7,
        .shard_id = 17,
        .range_id = 27,
        .physical_root_incarnation = std.math.maxInt(u128) - 9,
        .schema_version = 1,
        .schema_digest = @splat(4),
        .catalog_generation = 1,
        .catalog_fingerprint = @splat(5),
    };
    const pin = try lifetime.PhysicalPin.fromBinding(initialized);
    const enrolled: @import("store_root_enrollment.zig").Identity = .{ .metadata_incarnation = @splat('a'), .node_id = 9, .store_id = 11, .root_incarnation = root.root_incarnation, .public_key = root.public_key };
    const install: native.Install = .{ .scope = @splat(2), .origin = .{ .lost_source = .{ .checkpoint_digest = @splat(3), .source = .{ .physical_root_incarnation = 55, .table_id = 6, .shard_id = 16, .range_id = 26, .data_generation = 2 } } }, .transitions = &.{} };
    var receipt: Acceptance = .{
        .metadata_group_id = 1,
        .group_id = 17,
        .range_id = 27,
        .plan_digest = @splat(6),
        .attempt = .{ .number = 1, .digest = @splat(8) },
        .initialized_digest = try initialized.digest(),
        .descriptor_fingerprint = try descriptor.fingerprint(),
        .boot_generation = 5,
        .native_instance = initialized.native_instance,
        .installed = .{ .scope = install.scope, .origin_kind = install.origin.kind(), .origin_digest = try install.origin.digest(), .install_digest = try install.digest(), .position = .{ .namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 27 }, .sequence = 2 } },
        .proof = .{ .identity = enrolled, .reporter_incarnation = 3, .authority = .{ .native = try @import("sql/relation_lifecycle/attestation.zig").nativeAuthorityDigest(enrolled, pin) }, .native_pin = pin, .root_generation = 1, .signature = @splat(0) },
    };
    receipt.proof = try receipt.proof.sign(root, try receipt.digest());
    try receipt.requireLogical(17, receipt.plan_digest, install.scope, install, descriptor, receipt.installed.position.namespace);
    try receipt.requireInitialized(initialized, 5, initialized.native_instance, receipt.attempt);
    const schema_install: native.Install = .{ .scope = install.scope, .origin = .{ .schema_only_snapshot = .{ .manifest_digest = @splat(41), .schema_digest = @splat(42), .source_table_id = 6 } }, .transitions = &.{} };
    var schema_receipt = receipt;
    schema_receipt.installed.origin_kind = schema_install.origin.kind();
    schema_receipt.installed.origin_digest = try schema_install.origin.digest();
    schema_receipt.installed.install_digest = try schema_install.digest();
    schema_receipt.proof = try schema_receipt.proof.sign(root, try schema_receipt.digest());
    try schema_receipt.requireLogical(17, schema_receipt.plan_digest, schema_install.scope, schema_install, descriptor, schema_receipt.installed.position.namespace);
    try std.testing.expectError(error.InvalidRestoreStaging, schema_receipt.requireLogical(17, schema_receipt.plan_digest, install.scope, install, descriptor, schema_receipt.installed.position.namespace));
    try std.testing.expectError(error.InvalidRestoreStaging, receipt.requireLogical(17, receipt.plan_digest, schema_install.scope, schema_install, descriptor, receipt.installed.position.namespace));
    const bytes = try std.json.Stringify.valueAlloc(a, receipt, .{});
    defer a.free(bytes);
    var dynamic = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
    defer dynamic.deinit();
    const through_value = try std.json.Stringify.valueAlloc(a, dynamic.value, .{});
    defer a.free(through_value);
    var decoded = try std.json.parseFromSlice(Acceptance, a, through_value, .{});
    defer decoded.deinit();
    try decoded.value.verify();
    try std.testing.expectEqualDeep(receipt, decoded.value);
    const owner: @import("restore_staging.zig").OwnerReceipt = .{ .group_id = receipt.group_id, .range_id = receipt.range_id, .plan_digest = receipt.plan_digest, .completion_digest = try receipt.digest(), .native_empty_acceptance = receipt };
    const durable = try owner.encodeDurable(a);
    defer a.free(durable);
    try std.testing.expectEqualDeep(owner, try @import("restore_staging.zig").OwnerReceipt.decodeNative(a, durable));
    try std.testing.expect(std.mem.indexOf(u8, durable, "native_restore_mldsa87") == null);

    const pq_seed: [32]u8 = @splat(12);
    const pq_pair = try signing.MLDSA87.KeyPair.generateDeterministic(pq_seed);
    const pq_public = pq_pair.public_key.toBytes();
    const key_id = signing.pqKeyId(&pq_public);
    var pq_root: signing.PqIdentity = .{ .root_incarnation = root.root_incarnation, .seed = pq_seed, .key_id = key_id };
    defer std.crypto.secureZero(u8, &pq_root.seed);
    try std.testing.expectError(error.InvalidGenerationPublication, receipt.verifyPq(&pq_public));
    var hybrid = receipt;
    try std.testing.expectError(error.InvalidGenerationPublication, hybrid.countersign(&pq_root, @splat(4)));
    try hybrid.countersign(&pq_root, key_id);
    try hybrid.verifyPq(&pq_public);
    try std.testing.expectEqual(try receipt.digest(), try hybrid.digest());
    const wrong_pair = try signing.MLDSA87.KeyPair.generateDeterministic(@splat(13));
    try std.testing.expectError(error.InvalidGenerationPublication, hybrid.verifyPq(&wrong_pair.public_key.toBytes()));
    var moved = hybrid;
    moved.attempt.number += 1;
    moved.proof = try moved.proof.sign(root, try moved.digest());
    try moved.verify();
    try std.testing.expectError(error.InvalidGenerationPublication, moved.verifyPq(&pq_public));

    var hybrid_owner = owner;
    hybrid_owner.native_empty_acceptance = hybrid;
    hybrid_owner.completion_digest = try hybrid.completionDigest();
    // A valid historical receipt can still replay, but cannot initiate
    // a new submission while a metadata group is awaiting activation.
    {
        const stages = @import("restore_staging.zig");
        var command: stages.Command = .{ .id = @splat(1), .expected_revision = 1, .action = .target_admissions_activated, .receipt = owner };
        const legacy_bytes = try std.json.Stringify.valueAlloc(a, command, .{});
        defer a.free(legacy_bytes);
        var replay = try stages.parseCommand(a, legacy_bytes);
        defer replay.deinit();
        try std.testing.expectEqualDeep(owner, replay.value.receipt.?);
        try std.testing.expectError(error.InvalidRestoreStaging, stages.parseSubmission(a, legacy_bytes));

        command.receipt = hybrid_owner;
        const fresh_bytes = try std.json.Stringify.valueAlloc(a, command, .{});
        defer a.free(fresh_bytes);
        var submitted = try stages.parseSubmission(a, fresh_bytes);
        defer submitted.deinit();
        try submitted.value.receipt.?.native_empty_acceptance.?.verifyPq(&pq_public);
    }
    const hybrid_durable = try hybrid_owner.encodeDurable(a);
    defer a.free(hybrid_durable);
    try std.testing.expect(hybrid_durable.len - durable.len < 6300);
    const record = try @import("restore_staging.zig").ReceiptRecord.decode(hybrid_durable);
    const recovered = try @import("restore_staging.zig").OwnerReceipt.decodeNative(a, record.payload);
    try std.testing.expectEqualDeep(hybrid_owner, recovered);
    try recovered.native_empty_acceptance.?.verifyPq(&pq_public);
    const Reader = struct {
        rows: []const struct { key: []const u8, value: []const u8 },

        pub fn get(self: @This(), key: []const u8) ![]const u8 {
            for (self.rows) |row| if (std.mem.eql(u8, key, row.key)) return row.value;
            return error.NotFound;
        }
    };
    const group = receipt.metadata_group_id;
    var keys: [4][256]u8 = undefined;
    var prior = enrolled;
    prior.pq_key_id = key_id;
    const prior_bytes = try std.json.Stringify.valueAlloc(a, prior, .{});
    defer a.free(prior_bytes);
    var successor = enrolled;
    successor.root_incarnation += 1;
    const successor_public = wrong_pair.public_key.toBytes();
    successor.pq_key_id = signing.pqKeyId(&successor_public);
    const successor_bytes = try std.json.Stringify.valueAlloc(a, successor, .{});
    defer a.free(successor_bytes);
    const rows: Reader = .{ .rows = &.{
        .{ .key = try enrollment.key(&keys[0], group, enrolled.store_id, enrolled.root_incarnation), .value = prior_bytes },
        .{ .key = try enrollment.nativeRestorePqRequiredKey(&keys[1], group, enrolled.store_id, enrolled.root_incarnation), .value = &key_id },
        .{ .key = try enrollment.pqKey(&keys[2], group, enrolled.store_id, enrolled.root_incarnation), .value = &pq_public },
        .{ .key = try enrollment.key(&keys[3], group, successor.store_id, successor.root_incarnation), .value = successor_bytes },
    } };
    const retained = &recovered.native_empty_acceptance.?;
    try retained.verifyRetainedPq(a, rows, group);
    // Snapshot readers can invalidate the previous value on every get.
    // Enrollment and activation must be consumed before reading the key.
    const BorrowedReader = struct {
        source: Reader,
        scratch: [4096]u8 = undefined,

        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            const value = try self.source.get(key);
            @memset(&self.scratch, 0);
            @memcpy(self.scratch[0..value.len], value);
            return self.scratch[0..value.len];
        }
    };
    var borrowed: BorrowedReader = .{ .source = rows };
    try retained.verifyRetainedPq(a, &borrowed, group);
    try std.testing.expectError(error.InvalidRestoreStaging, retained.verifyRetainedPq(a, rows, group + 1));
    try std.testing.expectError(error.NotFound, retained.verifyRetainedPq(a, Reader{ .rows = rows.rows[3..] }, group));
    // Later enrollment must not retroactively require a countersignature.
    try receipt.verifyRetainedPq(a, rows, group);
    // Keep the original enrollment and public key intact. A hybrid receipt
    // also needs its own activation record, even after root replacement.
    var replacement = rows.rows[0..3].*;
    replacement[1].value = &successor.pq_key_id.?;
    try std.testing.expectError(error.InvalidRestoreStaging, retained.verifyRetainedPq(a, Reader{ .rows = &replacement }, group));
    const missing_activation: Reader = .{ .rows = &.{ rows.rows[0], rows.rows[2], rows.rows[3] } };
    try std.testing.expectError(error.NotFound, retained.verifyRetainedPq(a, missing_activation, group));
    replacement[1] = rows.rows[1];
    try std.testing.expectError(error.NotFound, retained.verifyRetainedPq(a, Reader{ .rows = replacement[0..2] }, group));
    replacement[2].value = pq_public[0 .. pq_public.len - 1];
    try std.testing.expectError(error.InvalidRestoreStaging, retained.verifyRetainedPq(a, Reader{ .rows = &replacement }, group));
    replacement[2] = rows.rows[2];
    const classical_bytes = try std.json.Stringify.valueAlloc(a, enrolled.legacy(), .{});
    defer a.free(classical_bytes);
    // A detached key and the activation marker cannot promote an old
    // enrollment to a hybrid enrollment during checkpoint recovery.
    replacement[0].value = classical_bytes;
    try std.testing.expectError(error.InvalidRestoreStaging, retained.verifyRetainedPq(a, Reader{ .rows = &replacement }, group));
    try receipt.verifyRetainedPq(a, Reader{ .rows = &replacement }, group);
    replacement[0].value = successor_bytes;
    try std.testing.expectError(error.InvalidRestoreStaging, receipt.verifyRetainedPq(a, Reader{ .rows = &replacement }, group));
    try std.testing.expectError(error.InvalidRestoreStaging, retained.verifyRetainedPq(a, Reader{ .rows = &replacement }, group));
    replacement[0] = rows.rows[0];
    replacement[2].value = &successor_public;
    try std.testing.expectError(error.InvalidRestoreStaging, retained.verifyRetainedPq(a, Reader{ .rows = &replacement }, group));
    const pre_enrollment: Reader = .{ .rows = &.{} };
    try receipt.verifyRetainedPq(a, pre_enrollment, group);
    try std.testing.expectError(error.InvalidRestoreStaging, receipt.verifyRetainedPq(a, pre_enrollment, group + 1));
    var damaged_receipt = receipt;
    damaged_receipt.proof.signature[0] ^= 1;
    try std.testing.expectError(error.InvalidGenerationPublication, damaged_receipt.verifyRetainedPq(a, pre_enrollment, group));

    hybrid_owner.native_empty_acceptance.?.native_restore_mldsa87 = null;
    try std.testing.expectError(error.InvalidRestoreStaging, hybrid_owner.validateNative());

    var ordinary = owner;
    ordinary.native_empty_acceptance = null;
    const old_bytes = try ordinary.encodeDurable(a);
    defer a.free(old_bytes);
    try std.testing.expectEqualSlices(u8, &ordinary.completion_digest, old_bytes);
    // Preserve the actual historical OwnerReceipt serializer: integrity
    // identities have always used arrays, unlike std.json's UTF-8 heuristic.
    const LegacyOwnerReceipt = struct {
        pub fn nativeJsonSkipField(self: @This(), comptime name: []const u8) bool {
            return std.mem.eql(u8, name, "population") and self.population == null;
        }
        pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
            try @import("antfly_local_sources").storage_db_relational_integrity_json.write(self, writer);
        }
        population: ?@import("antfly_local_sources").storage_db_relational_population_contract.Cursor = null,
        group_id: u64,
        range_id: u64,
        plan_digest: [32]u8,
        completion_digest: [32]u8,
    };
    const old_wire = try std.json.Stringify.valueAlloc(a, LegacyOwnerReceipt{ .group_id = ordinary.group_id, .range_id = ordinary.range_id, .plan_digest = ordinary.plan_digest, .completion_digest = ordinary.completion_digest }, .{});
    defer a.free(old_wire);
    const current_wire = try std.json.Stringify.valueAlloc(a, ordinary, .{});
    defer a.free(current_wire);
    try std.testing.expectEqualSlices(u8, old_wire, current_wire);
    try std.testing.expectError(error.InvalidRestoreStaging, @import("restore_staging.zig").OwnerReceipt.decodeNative(a, current_wire));
    var adopted = initialized;
    adopted.native_instance = @splat(98);
    try receipt.requireImage(adopted, receipt.attempt);
    try std.testing.expectError(error.InvalidRestoreStaging, receipt.requireInitialized(adopted, 6, adopted.native_instance, receipt.attempt));
    var reattested = receipt;
    reattested.boot_generation = 6;
    reattested.native_instance = adopted.native_instance;
    reattested.initialized_digest = try adopted.digest();
    reattested.proof = try reattested.proof.sign(root, try reattested.digest());
    try reattested.requireInitialized(adopted, 6, adopted.native_instance, reattested.attempt);
    try std.testing.expectEqualDeep(receipt.installed, reattested.installed);
    var dirty = initialized;
    dirty.has_user_data = true;
    try std.testing.expectError(error.InvalidRestoreStaging, receipt.requireInitialized(dirty, 5, initialized.native_instance, receipt.attempt));
    dirty = initialized;
    dirty.has_transaction_state = true;
    try std.testing.expectError(error.InvalidRestoreStaging, receipt.requireInitialized(dirty, 5, initialized.native_instance, receipt.attempt));
    var other_image = initialized;
    other_image.physical_root_incarnation -= 1;
    try std.testing.expectError(error.InvalidRestoreStaging, receipt.requireInitialized(other_image, 5, initialized.native_instance, receipt.attempt));
    var other_attempt = receipt.attempt;
    other_attempt.number += 1;
    try std.testing.expectError(error.InvalidRestoreStaging, receipt.requireInitialized(initialized, 5, initialized.native_instance, other_attempt));
    other_attempt = receipt.attempt;
    other_attempt.digest[0] ^= 1;
    try std.testing.expectError(error.InvalidRestoreStaging, receipt.requireInitialized(initialized, 5, initialized.native_instance, other_attempt));
    try std.testing.expectError(error.InvalidRestoreStaging, receipt.requireInitialized(initialized, 6, initialized.native_instance, receipt.attempt));
    try std.testing.expectError(error.InvalidRestoreStaging, receipt.requireInitialized(initialized, 5, @splat(99), receipt.attempt));
    var altered = receipt;
    altered.installed.position.sequence += 1;
    try std.testing.expectError(error.InvalidGenerationPublication, altered.verify());
    altered = receipt;
    altered.proof.signature[0] ^= 1;
    try std.testing.expectError(error.InvalidGenerationPublication, altered.verify());
    altered = receipt;
    altered.installed.origin_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidGenerationPublication, altered.verify());
    altered = receipt;
    altered.proof.native_pin.?.physical_root_incarnation -= 1;
    try std.testing.expectError(error.InvalidGenerationPublication, altered.verify());
    var wrong_descriptor = descriptor;
    wrong_descriptor.data_generation += 1;
    try std.testing.expectError(error.InvalidRestoreStaging, receipt.requireLogical(17, receipt.plan_digest, install.scope, install, wrong_descriptor, receipt.installed.position.namespace));
    // Equal logical installation bytes on another physical target are not an
    // equal accepted completion. A new receipt still requires a real effect.
    altered = receipt;
    const other_pin = try lifetime.PhysicalPin.fromBinding(other_image);
    altered.proof.native_pin = other_pin;
    altered.proof.authority = .{ .native = try @import("sql/relation_lifecycle/attestation.zig").nativeAuthorityDigest(enrolled, other_pin) };
    altered.initialized_digest = try other_image.digest();
    altered.proof = try altered.proof.sign(root, try altered.digest());
    try altered.requireInitialized(other_image, 5, initialized.native_instance, altered.attempt);
    try std.testing.expect(!std.mem.eql(u8, &try receipt.digest(), &try altered.digest()));
}
