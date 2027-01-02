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

const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const birth = @import("../metadata/native_primary_birth.zig");
const transfer = @import("native_backup_transfer.zig");
const repository = @import("../storage/backup_repository.zig");
const local = @import("antfly_local_sources");
const Context = local.api_operation.RequestContext;
const Allocator = std.mem.Allocator;
const Sha256 = std.crypto.hash.sha2.Sha256;
const Source = @import("status_source.zig").StatusSource;

pub const representation = repository.native_encrypted_portable;
pub const catalog_path = "catalog.afe";
pub const max_shard_bytes = 65 * 1024 * 1024 * 1024;
pub const max_catalog_bytes = 16 * 1024 * 1024;
pub const max_catalog_wire = max_catalog_bytes + 128 * 1024;

pub const Catalog = struct {
    version: u32 = 1,
    backup_id: []const u8,
    attempt_id: []const u8,
    plan: birth.BackupPlan,
    receipts: []const birth.BackupReceipt,
};

/// An archive stream belongs to exactly one catalog or shard namespace.
/// A duplicate claim can reject an upload early, but only recovery verifies
/// each namespace and registers its key. The identifiers are borrowed.
pub const StreamSet = struct {
    members: std.StringHashMapUnmanaged(void) = .empty,

    pub fn deinit(self: *StreamSet, a: Allocator) void {
        self.members.deinit(a);
    }

    pub fn add(self: *StreamSet, a: Allocator, member: []const u8) !void {
        if ((try self.members.getOrPut(a, member)).found_existing) return error.BackupIntegrityFailure;
    }
};

pub const ManifestSigners = struct {
    mldsa: Signer(repository.manifest_attestation.mldsa_signature_bytes),
    slhdsa: Signer(repository.manifest_attestation.slhdsa_signature_bytes),

    pub fn Signer(comptime size: usize) type {
        return struct {
            ptr: *anyopaque,
            sign: *const fn (
                *anyopaque,
                *const [repository.manifest_attestation.statement_bytes]u8,
                *[size]u8,
                Context,
            ) anyerror!void,
        };
    }

    const Invocation = struct {
        signers: ManifestSigners,
        context: Context,

        fn sign(
            ptr: *anyopaque,
            statement: *const [repository.manifest_attestation.statement_bytes]u8,
            mldsa: *[repository.manifest_attestation.mldsa_signature_bytes]u8,
            slhdsa: *[repository.manifest_attestation.slhdsa_signature_bytes]u8,
        ) !void {
            const self: *Invocation = @ptrCast(@alignCast(ptr));
            try self.context.ensureActive();
            try self.signers.mldsa.sign(self.signers.mldsa.ptr, statement, mldsa, self.context);
            try self.context.ensureActive();
            try self.signers.slhdsa.sign(self.signers.slhdsa.ptr, statement, slhdsa, self.context);
            try self.context.ensureActive();
        }
    };
};

pub const ManifestSigning = struct {
    authentication: repository.ManifestAuthentication,
    signers: ManifestSigners,
};

pub const HostedSignerConfiguration = @import("../storage/native_backup_signers.zig").Configuration;

pub const HostedSigners = struct {
    const Endpoint = @import("../storage/native_backup_signers.zig").Endpoint;

    const EndpointClient = struct {
        endpoint: Endpoint,
        alloc: Allocator,
        io: std.Io,

        fn cancel(ptr: *const anyopaque) bool {
            const context: *const Context = @ptrCast(@alignCast(ptr));
            return context.isCancellationRequested();
        }

        fn sign(
            comptime size: usize,
            ptr: *anyopaque,
            statement: *const [repository.manifest_attestation.statement_bytes]u8,
            out: *[size]u8,
            context: Context,
        ) !void {
            const self: *EndpointClient = @ptrCast(@alignCast(ptr));
            const timeout_ms = (try context.remainingTimeoutMs()) orelse transfer.max_timeout_ms;
            return self.endpoint.fetch(self.alloc, self.io, statement, out, timeout_ms, .{
                .ptr = &context,
                .is_cancelled_fn = cancel,
            });
        }

        fn mldsa(
            ptr: *anyopaque,
            statement: *const [repository.manifest_attestation.statement_bytes]u8,
            out: *[repository.manifest_attestation.mldsa_signature_bytes]u8,
            context: Context,
        ) !void {
            return sign(repository.manifest_attestation.mldsa_signature_bytes, ptr, statement, out, context);
        }

        fn slhdsa(
            ptr: *anyopaque,
            statement: *const [repository.manifest_attestation.statement_bytes]u8,
            out: *[repository.manifest_attestation.slhdsa_signature_bytes]u8,
            context: Context,
        ) !void {
            return sign(repository.manifest_attestation.slhdsa_signature_bytes, ptr, statement, out, context);
        }
    };

    mldsa: EndpointClient,
    slhdsa: EndpointClient,

    pub fn init(configured: *const HostedSignerConfiguration, alloc: Allocator, io: std.Io) HostedSigners {
        return .{
            .mldsa = .{ .endpoint = configured.mldsa(), .alloc = alloc, .io = io },
            .slhdsa = .{ .endpoint = configured.slhdsa(), .alloc = alloc, .io = io },
        };
    }

    pub fn signing(self: *HostedSigners, configured: *HostedSignerConfiguration) ManifestSigning {
        return .{
            .authentication = .{ .policy = &configured.policy, .verifier = configured.provider.verifier() },
            .signers = .{
                .mldsa = .{ .ptr = &self.mldsa, .sign = EndpointClient.mldsa },
                .slhdsa = .{ .ptr = &self.slhdsa, .sign = EndpointClient.slhdsa },
            },
        };
    }
};

/// Single-table exports cannot seal a tenant policy cut or coordinate
/// recovery of the private grants table with its dependent tables.
pub fn requiresTenantPolicyBackup(configured: ?local.common_config.TenantProfile, table_id: u64) bool {
    const profile = configured orelse return false;
    if (profile.grants_table_id == table_id) return true;
    const entry = profile.lookup(table_id) catch return false;
    return !entry.shared_reference;
}

// Shard keys belong to the data processes. Retain the transfer's claim
// beside its bound receipt without granting the catalog publisher access
// to those keys. Repository blob encryption is a separate layer.
const TransferredShard = struct {
    receipt: birth.BackupReceipt,
    claim: local.storage_encrypted_backup.TransferClaim,
};

const SealedCatalog = struct {
    object: repository.ObjectRef,
    registration: local.common_secret_record.KeyDependency.Registration,
};

pub const Coordinator = struct {
    source: Source,
    transfer_client: transfer.Client,
    backend: repository.Backend,
    io: std.Io,
    staging_root: []const u8,
    catalog_keyring_path: []const u8,
    tenant_profile: ?local.common_config.TenantProfile = null,
    signers: ManifestSigners,
    required_signers: ?repository.manifest_attestation.PolicyPin = null,
    required_cipher: local.storage_encrypted_backup.Cipher = .aes256_gcm,

    /// Apply the same absolute cutoff before borrowing a token for repository
    /// I/O and when called directly with a custom backend.
    pub fn boundedContext(input: Context) !Context {
        var context = try input.platformDeadline();
        const time = @import("antfly_platform").time;
        context.deadline_ns = @min(context.deadline_ns orelse std.math.maxInt(u64), time.monotonicNs() +| @as(u64, transfer.max_timeout_ms) * std.time.ns_per_ms);
        return context;
    }

    /// Returns the immutable manifest digest after the create-only ref commits.
    pub fn publish(self: Coordinator, alloc: Allocator, table: []const u8, backup_id: []const u8, input: Context) ![64]u8 {
        try repository.validateBackupId(backup_id);
        try @import("tables.zig").validateInternalTableMutationName(table);
        const context = try boundedContext(input);
        try context.ensureActive();
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const original = try self.readPlan(a, table, context);
        const plan = (try record_reader.parseFromSliceLeaky(?birth.BackupPlan, a, original, .{})) orelse return error.TableNotFound;
        try birth.validateTable(plan.table);
        // Use the ID from the same plan that fences the shard captures.
        if (requiresTenantPolicyBackup(self.tenant_profile, plan.table.table_id)) return error.TenantPolicyBackupConflict;
        try plan.publication.validate();
        if (!std.mem.eql(u8, plan.table.name, table) or plan.table.table_id != plan.publication.table_id or
            plan.ranges.len != plan.table.min_ranges) return error.IncompleteBackupInventory;

        // A caller can supply a generic repository backend. Require its
        // verifier here, after classifying the table and before any capture.
        // attestPublication verifies both responses against this same policy.
        try @import("../storage/native_backup_signers.zig").requireSigning(
            self.required_signers,
            if (self.backend.attestation) |authentication| authentication.policy else null,
        );
        const ref_path = try repository.refPathAlloc(alloc, backup_id);
        defer alloc.free(ref_path);
        if (try self.backend.contains(self.backend.context, ref_path)) return error.BackupAlreadyExists;

        var nonce: [16]u8 = undefined;
        try self.io.randomSecure(&nonce);
        const attempt_id = try std.fmt.allocPrint(a, "native-{s}", .{std.fmt.bytesToHex(nonce, .lower)});
        var catalog: ?SealedCatalog = null;
        defer if (catalog) |*sealed| sealed.registration.deinit();
        const claims = try a.alloc(local.storage_encrypted_backup.TransferClaim, plan.ranges.len);
        var claimed: usize = 0;
        defer for (claims[0..claimed]) |*claim| claim.deinit(alloc);
        const directory = try transfer.createScratch(a, self.io, self.staging_root);
        defer transfer.removeScratch(self.io, directory);
        var streams: StreamSet = .{};
        defer streams.deinit(alloc);
        const receipts = try a.alloc(birth.BackupReceipt, plan.ranges.len);
        const shards = try a.alloc(repository.Shard, plan.ranges.len);
        const objects = try a.alloc(repository.ObjectRef, plan.ranges.len + 1);
        for (plan.ranges, receipts, shards, objects[1..]) |range, *receipt, *shard, *object| {
            try context.ensureActive();
            const name = try std.fmt.allocPrint(a, "shard-{d}.afe", .{range.group_id});
            const destination = try std.fs.path.join(a, &.{ directory, name });
            const captured = try self.collectRange(alloc, plan.routeRequest(range), attempt_id, destination, self.required_cipher, context);
            claims[claimed] = captured.claim;
            claimed += 1;
            try streams.add(alloc, &claims[claimed - 1].stream_id);
            receipt.* = captured.receipt;
            shard.* = .{
                .group_id = range.group_id,
                .start_key_base64 = try base64(a, range.start_key),
                .end_key_base64 = if (range.end_key) |key| try base64(a, key) else null,
                .object_paths = try a.dupe([]const u8, &.{name}),
                .capture_revision = receipt.applied_index,
                .checkpoint_revision = receipt.document_index,
            };
            object.* = try objectRef(a, name, "encrypted_shard", receipt.artifact_size_bytes, receipt.artifact_sha256);
        }
        try plan.requireCoverage(a, attempt_id, receipts);
        catalog = try self.writeCatalog(a, directory, .{ .backup_id = backup_id, .attempt_id = attempt_id, .plan = plan, .receipts = receipts }, context);
        try streams.add(alloc, catalog.?.registration.value.identity.key);
        objects[0] = catalog.?.object;
        const catalog_sha256 = objects[0].content_sha256;
        stable_sort.sort(repository.Shard, shards, {}, struct {
            fn lessThan(_: void, lhs: repository.Shard, rhs: repository.Shard) bool {
                return lhs.group_id < rhs.group_id;
            }
        }.lessThan);
        stable_sort.sort(repository.ObjectRef, objects, {}, struct {
            fn lessThan(_: void, lhs: repository.ObjectRef, rhs: repository.ObjectRef) bool {
                return std.mem.lessThan(u8, lhs.logical_path, rhs.logical_path);
            }
        }.lessThan);
        const blobs = try blobInventory(a, objects);
        const now = std.Io.Timestamp.now(self.io, .real).toNanoseconds();
        const snapshot: repository.SnapshotPlan = .{ .manifest = .{
            .backup_id = backup_id,
            .table_id = plan.table.table_id,
            .table_name = table,
            .catalog_sha256 = catalog_sha256,
            .representation = .portable,
            .created_at_unix_ns = now,
            .compatibility = .{ .storage_engine = representation },
            .shards = shards,
            .objects = objects,
            .blobs = blobs,
        } };
        const remaining = (try context.remainingTimeoutMs()).?;
        const fencing_token = @max(1, std.mem.readInt(u64, nonce[0..8], .big));
        var session = try repository.beginPublication(a, self.backend, snapshot, attempt_id, fencing_token, now, now + @as(i128, remaining) * std.time.ns_per_ms);
        defer session.deinit(a);
        var finalizing = false;
        defer if (!finalizing) {
            _ = repository.abortPublication(a, self.backend, session) catch {};
        };
        const uploaded = try repository.uploadSnapshotBlobsFromDirectoryWithCancellation(a, self.io, self.backend, snapshot, session, directory, context.deadlineCancellation());
        var invocation: ManifestSigners.Invocation = .{ .signers = self.signers, .context = context };
        try repository.attestPublication(
            a,
            self.backend,
            session,
            std.Io.Timestamp.now(self.io, .real).toNanoseconds(),
            .{ .context = &invocation, .sign = ManifestSigners.Invocation.sign },
        );
        const current = try self.readPlan(a, table, context);
        if (!std.mem.eql(u8, original, current)) return error.CatalogGenerationChanged;
        try context.ensureActive();
        finalizing = true;
        const commit_time = std.Io.Timestamp.now(self.io, .real).toNanoseconds();
        _ = repository.finishPublication(a, self.backend, snapshot, session, uploaded, .{ .next = .{
            .backup_id = backup_id,
            .manifest_sha256 = session.manifest_sha256,
            .generation = 1,
            .updated_at_unix_ns = commit_time,
        } }, commit_time) catch |err| {
            var observed = repository.resolveSnapshot(a, self.backend, backup_id) catch return err;
            defer observed.deinit();
            if (!std.mem.eql(u8, observed.ref.value.manifest_sha256, session.manifest_sha256))
                return error.BackupAlreadyExists;
        };
        return session.manifest_sha256[0..64].*;
    }

    fn readPlan(self: Coordinator, a: Allocator, table: []const u8, context: Context) ![]u8 {
        const bytes = try self.source.systemCatalog(a, context, .{ .native_primary_backup_plan = table });
        errdefer a.free(bytes);
        if (bytes.len > birth.BackupPlan.max_encoded_bytes) return error.CatalogCommandTooLarge;
        return bytes;
    }

    fn collectRange(self: Coordinator, a: Allocator, request: birth.BackupRouteRequest, attempt_id: []const u8, destination: []const u8, required_cipher: local.storage_encrypted_backup.Cipher, context: Context) !TransferredShard {
        const bytes = try self.source.systemCatalog(a, context, .{ .native_primary_backup_route = request });
        defer a.free(bytes);
        if (bytes.len > birth.PointRoute.max_encoded_bytes) return error.CatalogCommandTooLarge;
        const parsed = try record_reader.parseFromSlice(?birth.PointRoute, a, bytes, .{});
        defer parsed.deinit();
        const route = parsed.value orelse return error.CatalogGenerationChanged;
        if (!std.meta.eql(request.expected, route.binding())) return error.CatalogGenerationChanged;
        var mismatched_cipher = false;
        for ([_]bool{ true, false }) |try_hint| {
            for (route.endpoints) |endpoint| {
                if ((endpoint.target.node_id == route.mounted.leader_id) != try_hint) continue;
                const url = endpoint.api_url orelse continue;
                const receipt = self.download(a, url, .{
                    .route = request,
                    .backup_id = attempt_id,
                    .minimum_index = route.mounted.index,
                    .timeout_ms = (try context.remainingTimeoutMs()).?,
                }, destination, required_cipher, context) catch |err| switch (err) {
                    error.ReadUnavailable, error.RemoteUnavailable, error.UnsupportedOperation => continue,
                    error.BackupWriteCipherPolicyMismatch => {
                        mismatched_cipher = true;
                        continue;
                    },
                    else => return err,
                };
                return receipt;
            }
        }
        if (mismatched_cipher) return error.BackupWriteCipherPolicyMismatch;
        return error.ReadUnavailable;
    }

    fn download(self: Coordinator, a: Allocator, endpoint: []const u8, request: transfer.Request, path: []const u8, required_cipher: local.storage_encrypted_backup.Cipher, context: Context) !TransferredShard {
        const file = try std.Io.Dir.createFileAbsolute(self.io, path, .{ .exclusive = true, .read = true });
        errdefer std.Io.Dir.cwd().deleteFile(self.io, path) catch {};
        defer file.close(self.io);
        var buffer: [64 * 1024]u8 = undefined;
        var writer = file.writer(self.io, &buffer);
        const receipt = try self.transfer_client.fetch(a, endpoint, request, max_shard_bytes, &writer.interface, required_cipher, context);
        try writer.end();
        try context.ensureActive();
        var claim = try transfer.readShardClaim(a, self.io, file);
        errdefer claim.deinit(a);
        if (claim.payload_cipher != required_cipher) return error.BackupWriteCipherPolicyMismatch;
        return .{ .receipt = receipt, .claim = claim };
    }

    fn writeCatalog(self: Coordinator, a: Allocator, directory: []const u8, catalog: Catalog, context: Context) !SealedCatalog {
        try context.ensureActive();
        const path = try std.fs.path.join(a, &.{ directory, catalog_path });
        const file = try std.Io.Dir.createFileAbsolute(self.io, path, .{ .exclusive = true });
        defer file.close(self.io);
        var buffer: [64 * 1024]u8 = undefined;
        var writer = file.writer(self.io, &buffer);
        var hashing = std.Io.Writer.Hashed(Sha256).initHasher(&writer.interface, .init(.{}), &.{});
        var keys: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = self.io, .path = self.catalog_keyring_path };
        var sealer = try local.storage_encrypted_backup.Sealer.initWithCipher(a, self.io, keys.provider(), self.required_cipher, "", &hashing.writer);
        defer sealer.deinit(a);
        try std.json.Stringify.value(catalog, .{}, &sealer.interface);
        // Never advertise a catalog the recovery reader cannot admit.
        if (sealer.plaintextSize() > max_catalog_bytes) return error.BackupInputLimitExceeded;
        try context.ensureActive();
        try sealer.finish();
        try hashing.writer.flush();
        try writer.end();
        if (writer.logicalPos() > max_catalog_wire) return error.BackupInputLimitExceeded;
        const object = try objectRef(a, catalog_path, "catalog", writer.logicalPos(), hashing.hasher.finalResult());
        return .{ .object = object, .registration = try (try sealer.completedDependency()).register(a) };
    }
};

fn base64(a: Allocator, value: []const u8) ![]const u8 {
    const encoder = std.base64.standard.Encoder;
    return encoder.encode(try a.alloc(u8, encoder.calcSize(value.len)), value);
}

fn objectRef(a: Allocator, path: []const u8, role: []const u8, size: u64, digest: [32]u8) !repository.ObjectRef {
    return .{
        .logical_path = path,
        .role = role,
        .content_sha256 = try a.dupe(u8, &std.fmt.bytesToHex(digest, .lower)),
        .logical_size_bytes = size,
    };
}

fn blobInventory(a: Allocator, objects: []const repository.ObjectRef) ![]repository.BlobRef {
    const blobs = try a.alloc(repository.BlobRef, objects.len);
    for (objects, blobs) |object, *blob| blob.* = .{
        .content_sha256 = object.content_sha256,
        .storage_sha256 = object.content_sha256,
        .representative_object_path = object.logical_path,
        .logical_size_bytes = object.logical_size_bytes,
        .stored_size_bytes = object.logical_size_bytes,
    };
    stable_sort.sort(repository.BlobRef, blobs, {}, struct {
        fn lessThan(_: void, lhs: repository.BlobRef, rhs: repository.BlobRef) bool {
            return std.mem.lessThan(u8, lhs.content_sha256, rhs.content_sha256);
        }
    }.lessThan);
    // Native catalogs and shards have distinct authenticated identities.
    // Repository-level deduplication cannot alias two members of this cut.
    for (blobs, 0..) |blob, i| {
        if (i != 0 and std.mem.eql(u8, blobs[i - 1].content_sha256, blob.content_sha256))
            return error.BackupIntegrityFailure;
    }
    return blobs;
}
