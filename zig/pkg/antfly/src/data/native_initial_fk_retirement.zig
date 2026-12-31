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

//! Local discovery journal for hidden native FK images. Metadata decides
//! cancellation. This journal makes the image discoverable across a crash
//! before the first provision receipt, including an interrupted first open.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const fs = @import("antfly_runtime_fs").fs_paths;
const publication = @import("../metadata/fk_generation_publication.zig");

const directory = "native-initial-fk";
const max_marker_bytes = 4096;
const signing = local.storage_db_root_signing_identity;
const max_provision_bytes = max_marker_bytes + @sizeOf(signing.EncodedSignature) + 64;

pub const Marker = struct {
    group_id: u64,
    metadata_incarnation: local.metadata_incarnation.MetadataClusterIncarnation,
    namespace: local.storage_db_doc_identity_namespace.Namespace,
    plan_id: publication.Id,
    plan_digest: publication.Digest,
    descriptor_fingerprint: [32]u8,

    pub fn validate(self: Marker) !void {
        if (self.group_id == 0 or self.namespace.table_id == 0 or self.namespace.shard_id == 0 or self.namespace.range_id == 0 or
            !local.metadata_incarnation.isValid(self.metadata_incarnation) or
            std.mem.allEqual(u8, &self.plan_id, 0) or std.mem.allEqual(u8, &self.plan_digest, 0) or
            std.mem.allEqual(u8, &self.descriptor_fingerprint, 0)) return error.InvalidInitialChildPublication;
    }

    pub fn matches(self: Marker, state: publication.InitialPublication) bool {
        return state.plan.child.table_id == self.namespace.table_id and
            std.mem.eql(u8, &state.plan.id, &self.plan_id) and
            std.mem.eql(u8, &state.plan_digest, &self.plan_digest);
    }

    pub fn requireColdImage(
        self: Marker,
        image: local.common_topology_records.RelationPersistence.UnpublishedImageInspection,
        initialized_root: ?u128,
    ) !void {
        if ((image.has_user_data orelse false) or (image.has_transaction_state orelse false)) return error.InitialChildPublicationChanged;
        if (!image.primary_present) {
            if (image.initial_child != null or (image.root_present and initialized_root != null)) return error.InitialChildPublicationChanged;
            return;
        }
        const descriptor = image.descriptor orelse return error.InitialChildPublicationChanged;
        const namespace = image.namespace orelse return error.InitialChildPublicationChanged;
        if (namespace.table_id != self.namespace.table_id or namespace.shard_id != self.namespace.shard_id or namespace.range_id != self.namespace.range_id or
            image.has_user_data != false or image.has_transaction_state != false or
            !std.mem.eql(u8, &self.descriptor_fingerprint, &try descriptor.fingerprint()))
            return error.InitialChildPublicationChanged;
        if (initialized_root) |root| {
            if (image.physical_root_incarnation != root or image.initial_child == null) return error.InitialChildPublicationChanged;
        }
        if (image.initial_child) |record| {
            if (record.row_count != 0 or
                !std.mem.eql(u8, &self.plan_id, &record.plan_id) or
                !std.mem.eql(u8, &self.plan_digest, &record.plan_digest)) return error.InitialChildPublicationChanged;
        }
    }
};

fn fileName(buffer: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buffer, "{x:0>16}.json", .{group});
}

const SignedBinding = @import("../metadata/sql/relation_lifecycle/attestation.zig").SignedBinding;

pub fn persist(a: std.mem.Allocator, io: std.Io, root: []const u8, marker: Marker) !void {
    try marker.validate();
    var name: [21]u8 = undefined;
    try writeImmutable(a, io, root, try fileName(&name, marker.group_id), marker);
}

fn provisionName(buffer: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buffer, "{x:0>16}.binding", .{group});
}

/// Finalize before publication. Recovery must adopt the exact v2 digest
/// sent to metadata, even if the original acknowledgement never arrived.
pub const BindingProof = struct {
    binding: SignedBinding,
    signature: signing.EncodedSignature,

    pub fn sign(original: SignedBinding, root: signing.State, pq: *const signing.PqIdentity) !BindingProof {
        var binding = original;
        const signature = try binding.signHybrid(root, pq);
        return .{ .binding = binding, .signature = signing.encodeSignature(&signature) };
    }
};

pub fn persistProvision(a: std.mem.Allocator, io: std.Io, root: []const u8, marker: Marker, original: SignedBinding, owner: signing.State, pq: *const signing.PqIdentity) !BindingProof {
    const proof = try BindingProof.sign(original, owner, pq);
    try requireProvision(marker, proof.binding);
    var name: [24]u8 = undefined;
    try writeImmutable(a, io, root, try provisionName(&name, marker.group_id), proof);
    return proof;
}

pub const ProvisionJournal = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    marker: Marker,
    owner: *const signing.State,
    signer: *const signing.PqIdentity,
    result: ?BindingProof = null,

    pub fn persist(raw: *anyopaque, original: SignedBinding) !void {
        const self_journal: *@This() = @ptrCast(@alignCast(raw));
        self_journal.result = try persistProvision(self_journal.alloc, self_journal.io, self_journal.path, self_journal.marker, original, self_journal.owner.*, self_journal.signer);
    }
};

fn replacementName(buffer: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buffer, "{x:0>16}.replacement", .{group});
}

/// Reserve the absent physical path before the first replacement open. A
/// restart may reopen a partial replacement only with the exact reservation.
pub fn reserveReplacement(a: std.mem.Allocator, io: std.Io, root: []const u8, marker: Marker, old_root: u128, previous: [32]u8, image: local.common_topology_records.RelationPersistence.UnpublishedImageInspection) !bool {
    if (image.physical_root_incarnation == old_root) return false;
    const path = try std.fs.path.join(a, &.{ root, directory });
    defer a.free(path);
    var dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer dir.close(io);
    var buffer: [32]u8 = undefined;
    const name = try replacementName(&buffer, marker.group_id);
    const current = dir.readFileAlloc(io, name, a, .limited(previous.len + 1)) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    defer if (current) |bytes| a.free(bytes);
    if (current) |bytes| {
        if (bytes.len != previous.len) return error.InitialChildPublicationChanged;
        if (std.mem.eql(u8, bytes, &previous)) {
            if (image.primary_present and !image.catalog_present) {
                if (image.has_user_data != false or image.has_transaction_state != false or image.initial_child != null or
                    (image.namespace != null and !std.meta.eql(image.namespace.?, .{ .table_id = marker.namespace.table_id, .shard_id = marker.namespace.shard_id, .range_id = marker.namespace.range_id })))
                    return error.InitialChildPublicationChanged;
            } else try marker.requireColdImage(image, null);
            return true;
        }
    }
    if (image.root_present or image.primary_present) return error.InitialChildPublicationChanged;
    var file = try dir.createFileAtomic(io, name, .{ .replace = true });
    defer file.deinit(io);
    try file.file.writeStreamingAll(io, &previous);
    try file.file.sync(io);
    try file.link(io);
    try fs.syncDirectoryHandlePortable(io, dir);
    return true;
}

fn requireProvision(marker: Marker, proof: SignedBinding) !void {
    try marker.validate();
    const scope = proof.creation_scope orelse return error.InitialChildPublicationChanged;
    const image = proof.binding;
    if (proof.kind != .initialized or
        !std.mem.eql(u8, &proof.identity.metadata_incarnation, &marker.metadata_incarnation) or
        !std.mem.eql(u8, &scope.plan_id, &marker.plan_id) or
        !std.mem.eql(u8, &scope.plan_digest, &marker.plan_digest) or
        image.table_id != marker.namespace.table_id or image.shard_id != marker.namespace.shard_id or image.range_id != marker.namespace.range_id or
        !std.mem.eql(u8, &try image.descriptor.fingerprint(), &marker.descriptor_fingerprint))
        return error.InitialChildPublicationChanged;
}

fn writeImmutable(a: std.mem.Allocator, io: std.Io, root: []const u8, name: []const u8, value: anytype) !void {
    const path = try std.fs.path.join(a, &.{ root, directory });
    defer a.free(path);
    try fs.createDirPathPortable(io, path);
    var dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer dir.close(io);
    const encoded = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(encoded);
    const limit = if (@TypeOf(value) == BindingProof) max_provision_bytes else max_marker_bytes;
    if (encoded.len > limit) return error.InvalidInitialChildPublication;
    var file = try dir.createFileAtomic(io, name, .{ .replace = false });
    defer file.deinit(io);
    try file.file.writeStreamingAll(io, encoded);
    try file.file.sync(io);
    file.link(io) catch |err| switch (err) {
        error.PathAlreadyExists => {
            const before = try dir.readFileAlloc(io, name, a, .limited(limit));
            defer a.free(before);
            if (!std.mem.eql(u8, before, encoded)) return error.InitialChildPublicationChanged;
        },
        else => return err,
    };
    try fs.syncDirectoryHandlePortable(io, dir);
    try fs.syncDirPortable(io, root);
}

fn read(a: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, name: []const u8) !?Marker {
    const bytes = dir.readFileAlloc(io, name, a, .limited(max_marker_bytes)) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer a.free(bytes);
    const parsed = try record_reader.parseFromSlice(Marker, a, bytes, .{});
    defer parsed.deinit();
    try parsed.value.validate();
    var canonical: [21]u8 = undefined;
    if (!std.mem.eql(u8, name, try fileName(&canonical, parsed.value.group_id)))
        return error.InvalidInitialChildPublication;
    return parsed.value;
}

pub fn loadProvision(a: std.mem.Allocator, io: std.Io, root: []const u8, marker: Marker, pq: *const signing.PqIdentity) !?BindingProof {
    const path = try std.fs.path.join(a, &.{ root, directory });
    defer a.free(path);
    var dir = std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer dir.close(io);
    return readProvision(a, io, dir, marker, pq);
}

fn readProvision(a: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, marker: Marker, pq: *const signing.PqIdentity) !?BindingProof {
    var name: [24]u8 = undefined;
    const bytes = dir.readFileAlloc(io, try provisionName(&name, marker.group_id), a, .limited(max_provision_bytes)) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer a.free(bytes);
    const parsed = try record_reader.parseFromSlice(BindingProof, a, bytes, .{});
    defer parsed.deinit();
    const proof = &parsed.value;
    // The runtime pins the signer to both SQL and FK enrollment. Never
    // accept a verifier from the journal itself.
    if (proof.binding.identity.root_incarnation != pq.root_incarnation) return error.SqlRelationOwnerChanged;
    const signature = try signing.decodeSignature(&proof.signature);
    try proof.binding.verifyPq(&try pq.verifier(), &signature);
    try requireProvision(marker, proof.binding);
    return parsed.value;
}

pub const Cursor = struct {
    recovery: @import("fk_retirement_worker.zig").RecoveryCursor = .{},

    pub fn deinit(self: *Cursor) void {
        self.recovery.deinit();
    }

    pub fn next(self: *Cursor, a: std.mem.Allocator, io: std.Io, root: []const u8) !?Marker {
        const path = try std.fs.path.join(a, &.{ root, directory });
        defer a.free(path);
        if (!try self.recovery.ensure(io, path)) return null;
        while (try self.recovery.iterator.next(io)) |entry| {
            if (entry.kind != .file or !std.mem.endsWith(u8, entry.name, ".json")) continue;
            if (try read(a, io, self.recovery.dir.?, entry.name)) |marker| return marker;
        }
        self.deinit();
        return null;
    }

    pub fn loadProvision(self: *Cursor, a: std.mem.Allocator, io: std.Io, marker: Marker, pq: *const signing.PqIdentity) !?BindingProof {
        const dir = self.recovery.dir orelse return error.InvalidInitialChildPublication;
        return readProvision(a, io, dir, marker, pq);
    }

    pub fn complete(self: *Cursor, io: std.Io, marker: Marker) !void {
        const dir = self.recovery.dir orelse return error.InvalidInitialChildPublication;
        var provision: [24]u8 = undefined;
        dir.deleteFile(io, try provisionName(&provision, marker.group_id)) catch |err| if (err != error.FileNotFound) return err;
        var replacement: [32]u8 = undefined;
        dir.deleteFile(io, try replacementName(&replacement, marker.group_id)) catch |err| if (err != error.FileNotFound) return err;
        var name_buf: [21]u8 = undefined;
        const name = try fileName(&name_buf, marker.group_id);
        dir.deleteFile(io, name) catch |err| if (err != error.FileNotFound) return err;
        try fs.syncDirectoryHandlePortable(io, dir);
    }
};

test "native FK replacement reserves only a missing path and retries the same empty attempt" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(root);
    const marker: Marker = .{
        .group_id = 17,
        .metadata_incarnation = @splat('1'),
        .namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 4 },
        .plan_id = @splat(5),
        .plan_digest = @splat(6),
        .descriptor_fingerprint = @splat(7),
    };
    try persist(a, io, root, marker);
    const before: [32]u8 = @splat(8);
    const Image = local.common_topology_records.RelationPersistence.UnpublishedImageInspection;
    const absent: Image = .{ .root_present = false, .primary_present = false };
    const original: Image = .{ .root_present = true, .primary_present = true, .physical_root_incarnation = 9 };
    var partial: Image = .{
        .root_present = true,
        .primary_present = true,
        .physical_root_incarnation = 10,
        .has_user_data = false,
        .has_transaction_state = false,
    };
    try std.testing.expect(!try reserveReplacement(a, io, root, marker, 9, before, original));
    try std.testing.expectError(error.InitialChildPublicationChanged, reserveReplacement(a, io, root, marker, 9, before, partial));
    try std.testing.expect(try reserveReplacement(a, io, root, marker, 9, before, absent));
    try std.testing.expect(try reserveReplacement(a, io, root, marker, 9, before, partial));
    try std.testing.expectError(error.InitialChildPublicationChanged, reserveReplacement(a, io, root, marker, 9, @splat(11), partial));
    partial.has_user_data = true;
    try std.testing.expectError(error.InitialChildPublicationChanged, reserveReplacement(a, io, root, marker, 9, before, partial));
}

test "native FK provision recovers the exact hybrid predecessor before metadata acknowledgement" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(root);
    const seed: [32]u8 = @splat(7);
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const owner: signing.State = .{ .root_incarnation = 11, .seed = seed, .public_key = pair.public_key.toBytes() };
    const pq_seed: [32]u8 = @splat(42);
    var pq_pair = try signing.MLDSA87.KeyPair.generateDeterministic(pq_seed);
    defer std.crypto.secureZero(u8, std.mem.asBytes(&pq_pair.secret_key));
    const pq: signing.PqIdentity = .{ .root_incarnation = owner.root_incarnation, .seed = pq_seed, .key_id = signing.pqKeyId(&pq_pair.public_key.toBytes()) };
    const original = try SignedBinding.sign(.{
        .kind = .initialized,
        .metadata_group_id = 1,
        .boot_generation = 2,
        .identity = .{ .metadata_incarnation = @splat('a'), .node_id = 9, .store_id = 11, .root_incarnation = owner.root_incarnation, .public_key = owner.public_key },
        .reporter_incarnation = 3,
        .binding = .{ .descriptor = .{ .kind = .unlogged, .owner_node_id = 9, .owner_store_id = 11, .generation_instance = @splat(1), .data_generation = 7 }, .native_instance = @splat(1), .table_id = 7, .shard_id = 172, .range_id = 272, .physical_root_incarnation = std.math.maxInt(u128) - 1, .schema_version = 1, .schema_digest = @splat(5), .catalog_generation = 1, .catalog_fingerprint = @splat(6) },
        .creation_scope = .{ .plan_id = @splat(5), .plan_digest = @splat(6) },
    }, owner);
    const marker: Marker = .{
        .group_id = 17,
        .metadata_incarnation = original.identity.metadata_incarnation,
        .namespace = .{ .table_id = 7, .shard_id = 172, .range_id = 272 },
        .plan_id = original.creation_scope.?.plan_id,
        .plan_digest = original.creation_scope.?.plan_digest,
        .descriptor_fingerprint = try original.binding.descriptor.fingerprint(),
    };
    try persist(a, io, root, marker);
    const sent = try persistProvision(a, io, root, marker, original, owner, &pq);
    _ = try persistProvision(a, io, root, marker, original, owner, &pq);
    var cursor: Cursor = .{};
    defer cursor.deinit();
    const discovered = (try cursor.next(a, io, root)).?;
    const recovered = (try cursor.loadProvision(a, io, discovered, &pq)).?;
    try std.testing.expectEqual(2, recovered.binding.version);
    try std.testing.expectEqualSlices(u8, &sent.signature, &recovered.signature);
    var successor = recovered.binding;
    successor.kind = .adopted;
    successor.boot_generation += 1;
    successor.reporter_incarnation += 1;
    successor.binding.native_instance = @splat(2);
    successor.previous_binding_digest = try recovered.binding.digest();
    successor.previous_descriptor_fingerprint = try recovered.binding.binding.descriptor.fingerprint();
    const adopted = try BindingProof.sign(try SignedBinding.sign(successor, owner), owner, &pq);
    try @import("../metadata/sql/relation_lifecycle/lifetimes.zig").requireAdoption(sent.binding, adopted.binding);

    const other_seed: [32]u8 = @splat(43);
    var other_pair = try signing.MLDSA87.KeyPair.generateDeterministic(other_seed);
    defer std.crypto.secureZero(u8, std.mem.asBytes(&other_pair.secret_key));
    const other: signing.PqIdentity = .{ .root_incarnation = owner.root_incarnation, .seed = other_seed, .key_id = signing.pqKeyId(&other_pair.public_key.toBytes()) };
    try std.testing.expectError(error.InvalidSqlRelationPersistence, loadProvision(a, io, root, marker, &other));
    var damaged = sent;
    damaged.signature[0] = if (damaged.signature[0] == 'A') 'B' else 'A';
    const bytes = try std.json.Stringify.valueAlloc(a, damaged, .{});
    defer a.free(bytes);
    const path = directory ++ "/0000000000000011.binding";
    try tmp.dir.writeFile(io, .{ .sub_path = path, .data = bytes });
    try std.testing.expectError(error.InvalidSqlRelationPersistence, cursor.loadProvision(a, io, discovered, &pq));
    const bare = try std.json.Stringify.valueAlloc(a, .{ .binding = sent.binding }, .{});
    defer a.free(bare);
    try tmp.dir.writeFile(io, .{ .sub_path = path, .data = bare });
    try std.testing.expectError(error.MissingField, loadProvision(a, io, root, marker, &pq));
}
