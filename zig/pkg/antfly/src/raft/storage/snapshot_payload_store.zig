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
const snapshot_files = @import("../../storage/snapshot_files.zig");
const Published = snapshot_files.Published;
const fs_paths = @import("antfly_runtime_fs").fs_paths;

const Sha256 = std.crypto.hash.sha2.Sha256;
const envelope_magic = "AFRSPAY\x00";
const protected = @import("snapshot_payload_encryption.zig");
const Descriptor = @import("antfly_local_sources").common_secret_record.KeyDependency.Descriptor;
pub const Keyring = protected.Config;
const envelope_version: u32 = 1;
const envelope_header_len: usize = 72;
const manifest_envelope_version: u32 = 2;
const manifest_header_len: usize = 112;
pub const max_application_manifest_bytes = @import("raft_engine").runtime.storage_iface.SnapshotArtifact.max_application_manifest_bytes;
const digest_domain = "antfly-raft-snapshot-payload-v1\x00";
const copy_buffer_len = 64 * 1024;
const payload_path_format = "{s}/state-{d}-{d}.snap";
pub const max_payload_bytes: u64 = 1 << 30;

fn temporaryId(io: std.Io) !u64 {
    var bytes: [8]u8 = undefined;
    try io.randomSecure(&bytes);
    return std.mem.readInt(u64, &bytes, .little);
}

const retention = @import("../../replication/snapshot_retention.zig");
pub const SnapshotIdentity = retention.Position;
pub const CapturedPayload = retention.CapturedPayload;
pub const RetainedSnapshot = retention.RetainedSnapshot;

/// Produced only by successful streamed publication or full cold validation.
/// Keeping this small value with the durable replica cursor avoids hashing a
/// gigabyte-sized image again while holding publication serialization to pin it.
pub const PayloadReceipt = struct {
    identity: SnapshotIdentity,
    payload_len: u64,
    digest: [32]u8,
    manifest_len: u64,
    manifest_digest: [32]u8,

    pub fn matchesInline(self: PayloadReceipt, data: []const u8) bool {
        return self.matchesImage(data, "");
    }

    pub fn matchesImage(self: PayloadReceipt, data: []const u8, manifest: []const u8) bool {
        if (self.payload_len != data.len or self.manifest_len != manifest.len) return false;
        var hash = Sha256.init(.{});
        updateDigestIdentity(&hash, self.identity.index, self.identity.term, self.payload_len);
        updateManifestIdentity(&hash, self.manifest_len);
        hash.update(manifest);
        hash.update(data);
        return std.mem.eql(u8, &hash.finalResult(), &self.digest);
    }
};

/// Borrow the replica's directory and resolved wrapping policy as one unit.
/// The owner constructs this view after opening its journal. Callers cannot
/// vary protection between publishing, replaying and retaining the same cut.
pub const Directory = struct {
    io: std.Io,
    path: []const u8,
    keyring: ?Keyring,

    pub fn publish(self: Directory, alloc: std.mem.Allocator, id: SnapshotIdentity, source: anytype) !PayloadReceipt {
        return writeArtifact(alloc, self.io, self.path, id.index, id.term, source, self.keyring);
    }

    /// Authenticate the exact staged stream before it can claim a durable name.
    /// A failed verification owns only the private file, even on a retry.
    pub fn publishVerified(self: Directory, alloc: std.mem.Allocator, id: SnapshotIdentity, source: anytype, application: anytype) !PayloadReceipt {
        return (try stageArtifactImpl(alloc, self.io, self.path, id.index, id.term, source, self.keyring, true, application)).receipt;
    }

    pub fn publishBytes(self: Directory, alloc: std.mem.Allocator, id: SnapshotIdentity, bytes: []const u8) !PayloadReceipt {
        return self.publish(alloc, id, SliceSource{ .bytes = bytes });
    }

    pub fn read(self: Directory, alloc: std.mem.Allocator, id: SnapshotIdentity) ![]u8 {
        return readPayload(alloc, self.io, self.path, id.index, id.term, self.keyring);
    }

    /// The protected application witness crosses Raft with the body,
    /// independently of whether this voter also encrypts its journal.
    /// Read directly into the buffer Raft will share with the sender.
    pub fn readDirectoryTransfer(self: Directory, alloc: std.mem.Allocator, expected: PayloadReceipt) ![]u8 {
        const wire = @import("../../replication/return_image.zig").Transfer;
        const id = expected.identity;
        const path = try pathAlloc(alloc, self.path, id.index, id.term);
        defer alloc.free(path);
        const published = try Published.openFile(self.io, .cwd(), path, null, error.InvalidSnapshot);
        defer published.file.close(self.io);
        var opened = try OpenEnvelope.init(alloc, published.file, self.io, id, self.keyring);
        defer opened.deinit();
        if (!std.meta.eql(expected, opened.receipt())) return error.SnapshotPayloadIdentityConflict;
        const wire_size = try wire.size(expected.payload_len, expected.manifest_len);
        // Clear envelopes do not authenticate the payload length. Check the
        // bounded witness before allocating the potentially large body.
        const witness = switch (opened) {
            .clear => |envelope| try readOpenManifest(alloc, published.file, self.io, envelope),
            .managed => null,
        };
        defer if (witness) |manifest| alloc.free(manifest);
        const bytes = try alloc.alloc(u8, wire_size);
        errdefer {
            std.crypto.secureZero(u8, bytes);
            alloc.free(bytes);
        }
        const target = try wire.payload(bytes, @intCast(expected.manifest_len));
        switch (opened) {
            .managed => |*encrypted| {
                const manifest = try encrypted.body(alloc, target, UnboundedContext{});
                defer alloc.free(manifest);
                defer std.crypto.secureZero(u8, manifest);
                try wire.finish(bytes, manifest);
            },
            .clear => |envelope| {
                try readClearBody(published.file, self.io, envelope, witness.?, target);
                try wire.finish(bytes, witness.?);
            },
        }
        try published.requireCurrent(self.io, .cwd());
        return bytes;
    }

    pub fn verifyReturnCheckpoint(self: Directory, alloc: std.mem.Allocator, receipt: PayloadReceipt, group: u64, cut: u64, plan: [32]u8, application: anytype, expected_receipts: [32]u8) !void {
        if (self.keyring == null) return error.LsmDirectoryKeyRequired;
        const Check = struct {
            app: @TypeOf(application),
            group_id: u64,
            boundary: u64,
            approved: [32]u8,
            rows: [32]u8,
            pub fn verifyDirectoryCheckpoint(check: @This(), id: SnapshotIdentity, len: u64, manifest: []const u8, reader: *std.Io.Reader) !void {
                try check.app.verifyReturnCheckpoint(check.group_id, check.boundary, check.approved, id.index, id.term, len, manifest, reader, check.rows);
            }
        };
        _ = try self.verifyPublishedTransfer(alloc, receipt.identity, receipt, Check{ .app = application, .group_id = group, .boundary = cut, .approved = plan, .rows = expected_receipts });
    }

    /// Keep the same file open through transfer verification and journal
    /// validation. A partial application read cannot qualify a checkpoint.
    pub fn verifyPublishedTransfer(self: Directory, alloc: std.mem.Allocator, id: SnapshotIdentity, expected: ?PayloadReceipt, application: anytype) !PayloadReceipt {
        const path = try pathAlloc(alloc, self.path, id.index, id.term);
        defer alloc.free(path);
        return self.verifyTransferFile(alloc, .{ .path = path }, id, expected, application);
    }

    const TransferSource = union(enum) { path: []const u8, staged: Published };

    fn verifyTransferFile(self: Directory, alloc: std.mem.Allocator, source: TransferSource, id: SnapshotIdentity, expected: ?PayloadReceipt, application: anytype) !PayloadReceipt {
        // Verify the producer's still-open descriptor when validating a
        // private candidate. A new lookup could select a retry's file.
        const published = switch (source) {
            .path => |path| try Published.openFile(self.io, .cwd(), path, null, error.InvalidSnapshot),
            .staged => |candidate| candidate,
        };
        defer if (source == .path) published.file.close(self.io);
        var opened = try OpenEnvelope.init(alloc, published.file, self.io, id, self.keyring);
        defer opened.deinit();
        const receipt = opened.receipt();
        if (expected) |r| if (!std.meta.eql(r, receipt)) return error.SnapshotPayloadIdentityConflict;
        if (receipt.payload_len == 0 or receipt.manifest_len == 0) return error.InvalidSnapshot;
        switch (opened) {
            .managed => |*encrypted| {
                const manifest = try encrypted.manifest(alloc);
                defer alloc.free(manifest);
                defer std.crypto.secureZero(u8, manifest);
                // BodyReader owns a separate copy of the file key.
                const stream = try protected.BodyReader.fromOpened(alloc, encrypted.*, manifest, .{});
                defer stream.deinit();
                try application.verifyDirectoryCheckpoint(id, receipt.payload_len, manifest, &stream.interface);
                try stream.finish();
            },
            .clear => |envelope| {
                const Check = struct {
                    app: @TypeOf(application),
                    receipt: PayloadReceipt,
                    pub fn inspect(check: @This(), reader: *std.Io.Reader, witness: []const u8) !void {
                        try check.app.verifyDirectoryCheckpoint(check.receipt.identity, check.receipt.payload_len, witness, reader);
                    }
                };
                try inspectClearEnvelope(alloc, self.io, published.file, envelope, Check{ .app = application, .receipt = receipt }, null);
            },
        }
        try published.requireCurrent(self.io, .cwd());
        return receipt;
    }

    pub const ProtectedImage = struct {
        receipt: PayloadReceipt,
        envelope: protected.FileReceipt,
        payload: []u8,
        manifest: []u8,

        pub fn deinit(self: ProtectedImage, alloc: std.mem.Allocator) void {
            std.crypto.secureZero(u8, self.payload);
            alloc.free(self.payload);
            std.crypto.secureZero(u8, self.manifest);
            alloc.free(self.manifest);
        }
    };

    /// Resume a bounded protected handoff from one pinned publication.
    /// Only an absent snapshot can be created. A missing wrapping key or
    /// an invalid body must never trigger replacement with a fresh image.
    pub fn readProtectedIfPresent(self: Directory, alloc: std.mem.Allocator, id: SnapshotIdentity, limit: u64) !?ProtectedImage {
        const keys = self.keyring orelse return error.LsmDirectoryKeyRequired;
        const path = try pathAlloc(alloc, self.path, id.index, id.term);
        defer alloc.free(path);
        const published = Published.openFile(self.io, .cwd(), path, null, error.InvalidSnapshot) catch |err| switch (err) {
            error.FileNotFound => return null,
            else => return err,
        };
        defer published.file.close(self.io);
        var opened = try protected.Open.init(alloc, published.file, self.io, id.index, id.term, keys);
        defer opened.deinit();
        const receipt = opened.h.receipt;
        if (receipt.payload_len > limit or receipt.manifest_len > max_application_manifest_bytes)
            return error.SnapshotPayloadTooLarge;
        const payload = try alloc.alloc(u8, @intCast(receipt.payload_len));
        errdefer {
            std.crypto.secureZero(u8, payload);
            alloc.free(payload);
        }
        const manifest = try opened.body(alloc, payload, UnboundedContext{});
        errdefer {
            std.crypto.secureZero(u8, manifest);
            alloc.free(manifest);
        }
        try published.requireCurrent(self.io, .cwd());
        return .{ .receipt = receipt, .envelope = opened.envelope, .payload = payload, .manifest = manifest };
    }

    pub fn verify(self: Directory, alloc: std.mem.Allocator, id: SnapshotIdentity, digest: ?*ManagedPayloadDigest) !PayloadReceipt {
        return (try validateReceiptWithManagedDigest(alloc, self.io, self.path, id.index, id.term, self.keyring, digest)).receipt;
    }

    pub fn retain(self: Directory, alloc: std.mem.Allocator, receipt: PayloadReceipt, reference: [32]u8) !RetainedSnapshot {
        return retainPublishedWithKeyring(alloc, self.io, self.path, receipt, reference, self.keyring);
    }

    pub fn pin(self: Directory, target: *RetentionTarget, receipt: PayloadReceipt) !void {
        try target.pinWithKeyring(self.path, receipt, .automatic, self.keyring);
    }
};

/// Link/open under the owner mutex, unlock outside it. Until authentication
/// succeeds a protected inode is unresolved. A second use of that inode must
/// yield the original dependency even after keyring rotation.
const RetainedEnvelope = struct {
    receipt: ?protected.FileReceipt = null,

    fn dependency(self: *const RetainedEnvelope, managed: bool) !?Descriptor {
        if (!managed) return null;
        if (self.receipt) |*receipt| return receipt.descriptor();
        return error.UnverifiedSnapshotDependency;
    }

    fn enroll(self: *RetainedEnvelope, envelope: *const protected.FileReceipt) !void {
        if (self.receipt) |*prior| {
            if (!std.meta.eql(prior.*, envelope.*)) return error.SnapshotPayloadIdentityConflict;
        } else self.receipt = envelope.*;
    }
};

/// Prepare the destination outside replica publication serialization. pin()
/// performs only bounded envelope checks, an inode link/open, and no fsync or
/// payload/manifest scan. finish() owns the slow durability work after unlock.
/// The caller must persist its retention intent before pinning; abandoning this
/// object never unlinks a possible outstanding lifecycle obligation.
pub const RetentionTarget = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    directory: []u8,
    path: []u8,
    reference: [32]u8,
    file: ?std.Io.File = null,
    expected: ?PayloadReceipt = null,
    copy_required: bool = false,
    keyring: ?Keyring = null,
    retained: RetainedEnvelope = .{},

    pub const Mode = enum { automatic, copy };

    pub fn dependency(self: *const RetentionTarget) !?Descriptor {
        if (self.file == null) return error.SnapshotNotPublished;
        return self.retained.dependency(self.keyring != null);
    }

    pub fn init(alloc: std.mem.Allocator, io: std.Io, destination: []const u8, reference: [32]u8) !@This() {
        if (std.mem.allEqual(u8, &reference, 0)) return error.InvalidSnapshotRetention;
        const directory = try retainedDirAlloc(alloc, destination);
        errdefer alloc.free(directory);
        const path = try retainedPathAlloc(alloc, destination, reference);
        errdefer alloc.free(path);
        try fs_paths.createDirPathPortable(io, directory);
        try fs_paths.syncDirPortable(io, destination);
        return .{ .alloc = alloc, .io = io, .directory = directory, .path = path, .reference = reference };
    }

    pub fn deinit(self: *@This()) void {
        if (self.file) |file| file.close(self.io);
        if (self.keyring) |keys| keys.free(self.alloc);
        self.alloc.free(self.path);
        self.alloc.free(self.directory);
        self.* = undefined;
    }

    /// The provider must qualify this exact durable checkpoint and serialize
    /// against source supersession until this method has pinned an open inode.
    /// The Io runtime belongs to the target, not the potentially retiring group.
    pub fn pin(self: *@This(), source: []const u8, receipt: PayloadReceipt, mode: Mode) !void {
        return self.pinWithKeyring(source, receipt, mode, null);
    }

    pub fn pinWithKeyring(self: *@This(), source: []const u8, receipt: PayloadReceipt, mode: Mode, config: ?Keyring) !void {
        if (self.file != null or receipt.identity.index == 0 or receipt.identity.term == 0) return error.InvalidSnapshotRetention;
        var buffer: [std.Io.Dir.max_path_bytes]u8 = undefined;
        const path = try std.fmt.bufPrint(&buffer, payload_path_format, .{ source, receipt.identity.index, receipt.identity.term });
        const published = try Published.openFile(self.io, .cwd(), path, null, error.InvalidSnapshotRetention);
        var file = published.file;
        errdefer file.close(self.io);
        try checkPinnedShape(file, self.io, receipt, config != null);
        var copy = mode == .copy or !snapshot_files.canLink(published.before);
        if (!copy) std.Io.Dir.hardLink(.cwd(), path, .cwd(), self.path, self.io, .{}) catch |err| switch (err) {
            error.PathAlreadyExists => {},
            // Multiple local disks and filesystems without hard links use one
            // streaming verified copy after releasing publication ownership.
            error.CrossDevice, error.OperationUnsupported, error.LinkQuotaExceeded => copy = true,
            else => return err,
        };
        if (!copy) {
            const retained = (try Published.openFile(self.io, .cwd(), self.path, null, error.InvalidSnapshotRetention)).file;
            errdefer retained.close(self.io);
            try checkPinnedShape(retained, self.io, receipt, config != null);
            file.close(self.io);
            file = retained;
        }
        self.keyring = if (config) |keys| try keys.clone(self.alloc) else null;
        self.file = file;
        self.expected = receipt;
        self.copy_required = copy;
    }

    /// No replica-state pointer or publication lock is needed from here on.
    /// Cross-filesystem copies hash each payload byte once with a fixed buffer,
    /// fsync before atomic no-replace publication, and never rebind a reference.
    pub fn finish(self: *@This(), alloc: std.mem.Allocator) !RetainedSnapshot {
        return self.finishWithContext(alloc, UnboundedContext{});
    }

    pub fn finishWithContext(self: *@This(), alloc: std.mem.Allocator, context: anytype) !RetainedSnapshot {
        try context.ensureActive();
        const expected = self.expected orelse return error.SnapshotNotPublished;
        if (self.copy_required) try self.publishCopy(expected, context);
        const file = self.file orelse return error.SnapshotNotPublished;
        const before = try file.stat(self.io);
        var envelope = try OpenEnvelope.init(alloc, file, self.io, expected.identity, self.keyring);
        defer envelope.deinit();
        if (!std.meta.eql(expected, envelope.receipt())) return error.SnapshotPayloadIdentityConflict;
        const manifest = try envelope.manifest(alloc, file, self.io);
        errdefer alloc.free(manifest);
        // Retry this even when the link already existed: the previous attempt
        // may have completed linking but lost the directory-sync response.
        try fs_paths.syncDirPortable(self.io, self.directory);
        try context.ensureActive();
        // Retiring the donor link can change ctime while we read. Its
        // contents must stay fixed, and the *retained* name must still
        // select this descriptor before we report a durable reference.
        const selected: Published = .{ .file = file, .before = try file.stat(self.io), .path = self.path };
        if (before.size != selected.before.size or !std.meta.eql(before.mtime, selected.before.mtime)) return error.SourceFileChanged;
        try selected.requireCurrent(self.io, .cwd());
        if (envelope == .managed) try self.retained.enroll(&envelope.managed.envelope);
        return .{ .reference = self.reference, .identity = expected.identity, .payload_len = expected.payload_len, .digest = expected.digest, .application_manifest = manifest };
    }

    fn publishCopy(self: *@This(), expected: PayloadReceipt, context: anytype) !void {
        const source = self.file orelse return error.SnapshotNotPublished;
        var envelope = try OpenEnvelope.init(self.alloc, source, self.io, expected.identity, self.keyring);
        defer envelope.deinit();
        if (!std.meta.eql(expected, envelope.receipt())) return error.SnapshotPayloadIdentityConflict;
        const base = std.fs.path.dirname(self.directory) orelse return error.InvalidSnapshotRetention;
        // The standard snapshot orphan collector recognizes this temporary
        // name. It is never a published retention reference or source receipt.
        const temporary = try std.fmt.allocPrint(self.alloc, "{s}/state-{d}-{d}.snap.tmp-{d}", .{ base, expected.identity.index, expected.identity.term, try temporaryId(self.io) });
        defer self.alloc.free(temporary);
        const copied = try snapshot_files.create(self.io, std.Io.Dir.cwd(), temporary, .exclusive);
        defer copied.close(self.io);
        var temporary_owned = true;
        defer if (temporary_owned) snapshot_files.discardStaging(self.io, .cwd(), temporary, copied);
        const length = switch (envelope) {
            .clear => |e| e.payloadOffset() + e.payload_len,
            .managed => |e| e.h.fileSize(),
        };
        const header_length = switch (envelope) {
            .clear => |e| e.headerLen(),
            .managed => |e| e.h.bodyOffset(),
        };
        const expected_digest = switch (envelope) {
            .clear => expected.digest,
            .managed => |e| e.h.ciphertext_digest,
        };
        var digest = Sha256.init(.{});
        if (envelope == .clear) {
            updateDigestIdentity(&digest, expected.identity.index, expected.identity.term, expected.payload_len);
            updateManifestIdentity(&digest, expected.manifest_len);
        }
        var buffer: [copy_buffer_len]u8 = undefined;
        var offset: u64 = 0;
        while (offset < length) {
            try context.ensureActive();
            const wanted: usize = @intCast(@min(buffer.len, length - offset));
            const count = try source.readPositionalAll(self.io, buffer[0..wanted], offset);
            if (count != wanted) return error.SnapshotPayloadTruncated;
            const skip: usize = @intCast(@min(count, header_length -| offset));
            digest.update(buffer[skip..count]);
            try copied.writePositionalAll(self.io, buffer[0..count], offset);
            offset += count;
        }
        var actual: [32]u8 = undefined;
        digest.final(&actual);
        if (!std.crypto.timing_safe.eql([32]u8, actual, expected_digest)) return error.SnapshotPayloadChecksumMismatch;
        try context.ensureActive();
        const candidate = try snapshot_files.pinStaging(self.io, .cwd(), temporary, copied);
        try copied.sync(self.io);
        try context.ensureActive();
        try candidate.requireCurrent(self.io, .cwd());
        const moved: ?Published = if (std.Io.Dir.renamePreserve(.cwd(), temporary, .cwd(), self.path, self.io)) |_| blk: {
            temporary_owned = false;
            break :blk try snapshot_files.rebindStaging(self.io, candidate, .cwd(), self.path);
        } else |err| switch (err) {
            error.PathAlreadyExists => null,
            else => return err,
        };
        const installed = try Published.openFile(self.io, .cwd(), self.path, null, error.InvalidSnapshotRetention);
        errdefer installed.file.close(self.io);
        if (moved) |published| {
            if (!snapshot_files.sameVersion(installed.before, published.before)) return error.SourceFileChanged;
        }
        try checkPinnedShape(installed.file, self.io, expected, self.keyring != null);
        try installed.requireCurrent(self.io, .cwd());
        source.close(self.io);
        self.file = installed.file;
        self.copy_required = false;
    }
};

/// A managed header hides logical digests. Compare its public cut and sizes
/// under the publication lock; finish authenticates both digests after unlock.
fn checkPinnedShape(file: std.Io.File, io: std.Io, expected: PayloadReceipt, managed: bool) !void {
    const id = expected.identity;
    if (managed) {
        const header = try protected.peek(file, io, id.index, id.term);
        if (expected.payload_len != header.receipt.payload_len or expected.manifest_len != header.receipt.manifest_len) return error.SnapshotPayloadIdentityConflict;
    } else {
        const receipt = (try readEnvelope(file, io, id.index, id.term)).receipt();
        if (!std.meta.eql(expected, receipt)) return error.SnapshotPayloadIdentityConflict;
    }
}

const OpenEnvelope = union(enum) {
    clear: Envelope,
    managed: protected.Open,

    fn init(a: std.mem.Allocator, file: std.Io.File, io: std.Io, id: SnapshotIdentity, config: ?Keyring) !OpenEnvelope {
        return if (config) |keys|
            .{ .managed = try protected.Open.init(a, file, io, id.index, id.term, keys) }
        else
            .{ .clear = try readEnvelope(file, io, id.index, id.term) };
    }
    fn deinit(self: *OpenEnvelope) void {
        if (self.* == .managed) self.managed.deinit();
    }
    fn receipt(self: *const OpenEnvelope) PayloadReceipt {
        return switch (self.*) {
            .clear => |e| e.receipt(),
            .managed => |*e| e.h.receipt,
        };
    }
    fn manifest(self: *const OpenEnvelope, a: std.mem.Allocator, file: std.Io.File, io: std.Io) ![]u8 {
        return switch (self.*) {
            .clear => |e| readOpenManifest(a, file, io, e),
            .managed => |*e| e.manifest(a),
        };
    }
};

/// Synchronous entry for providers already on a private control
/// lane. Shared Raft callers use RetentionTarget to finish outside their mutex.
pub fn retainPublished(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, receipt: PayloadReceipt, reference: [32]u8) !RetainedSnapshot {
    return retainPublishedWithKeyring(alloc, io, snapshot_dir, receipt, reference, null);
}

pub fn retainPublishedWithKeyring(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, receipt: PayloadReceipt, reference: [32]u8, config: ?Keyring) !RetainedSnapshot {
    var target = try RetentionTarget.init(alloc, io, snapshot_dir, reference);
    defer target.deinit();
    try target.pinWithKeyring(snapshot_dir, receipt, .automatic, config);
    return target.finish(alloc);
}

/// Recovery of an already-retained reference does not require the latest Raft
/// snapshot to still name it. Full payload validation remains streaming/bounded.
pub fn readRetained(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, reference: [32]u8, identity: SnapshotIdentity) !RetainedSnapshot {
    var reader = try openRetained(alloc, io, snapshot_dir, reference, identity);
    defer reader.deinit();
    return reader.read(alloc);
}

/// Owns the opened immutable inode, not a replica-state pointer or borrowed
/// snapshot path. Open under the owner's serialization, then validate outside
/// it on an independently leased IO runtime. Latest-snapshot GC and reference
/// retirement cannot redirect this reader to replacement bytes.
pub const RetainedReader = struct {
    file: std.Io.File,
    io: std.Io,
    reference: [32]u8,
    identity: SnapshotIdentity,
    owned_keyring: ?struct { config: Keyring, alloc: std.mem.Allocator } = null,
    retained: RetainedEnvelope = .{},
    lifetime: ?struct { ptr: *anyopaque, release: *const fn (*anyopaque) void } = null,

    pub fn dependency(self: *const RetainedReader) !?Descriptor {
        return self.retained.dependency(self.owned_keyring != null);
    }

    pub fn deinit(self: *@This()) void {
        self.file.close(self.io);
        if (self.owned_keyring) |owned| owned.config.free(owned.alloc);
        if (self.lifetime) |lifetime| lifetime.release(lifetime.ptr);
        self.* = undefined;
    }

    pub fn openManagedBody(self: *@This(), alloc: std.mem.Allocator, expected: RetainedSnapshot, context: @import("antfly_local_sources").api_operation.RequestContext) !*protected.BodyReader {
        if (!std.meta.eql(expected.identity, self.identity) or !std.mem.eql(u8, &expected.reference, &self.reference)) return error.SnapshotPayloadIdentityMismatch;
        const keys = self.owned_keyring orelse return error.InvalidSnapshotRetention;
        const body = try protected.BodyReader.init(alloc, self.file, self.io, expected, keys.config, context);
        errdefer body.deinit();
        try self.retained.enroll(&body.opened.envelope);
        return body;
    }

    pub fn read(self: *@This(), alloc: std.mem.Allocator) !RetainedSnapshot {
        return self.readWithContext(alloc, UnboundedContext{});
    }

    /// Recover the exact image already authenticated by the producer's durable
    /// capture. Check its envelope, length and independently checksummed bounded
    /// manifest without rereading a potentially gigabyte-sized body each turn.
    /// The receiving stream still verifies the complete body before publication.
    pub fn readCaptured(self: *@This(), alloc: std.mem.Allocator, expected: CapturedPayload, context: anytype) !RetainedSnapshot {
        return self.readVerified(alloc, expected, context);
    }

    pub fn readWithContext(self: *@This(), alloc: std.mem.Allocator, context: anytype) !RetainedSnapshot {
        return self.readVerified(alloc, null, context);
    }

    fn readVerified(self: *@This(), alloc: std.mem.Allocator, captured: ?CapturedPayload, context: anytype) !RetainedSnapshot {
        try context.ensureActive();
        var opened = try OpenEnvelope.init(alloc, self.file, self.io, self.identity, if (self.owned_keyring) |owned| owned.config else null);
        defer opened.deinit();
        const r = opened.receipt();
        const manifest = if (captured) |expected| compact: {
            if (r.payload_len != expected.payload_len or !std.crypto.timing_safe.eql([32]u8, r.digest, expected.digest))
                return error.SnapshotPayloadIdentityConflict;
            break :compact try opened.manifest(alloc, self.file, self.io);
        } else switch (opened) {
            .clear => |e| validated: {
                try validateOpenFileWithContext(self.file, self.io, e, context);
                break :validated try readOpenManifest(alloc, self.file, self.io, e);
            },
            .managed => |*e| try e.body(alloc, null, context),
        };
        errdefer alloc.free(manifest);
        try context.ensureActive();
        if (opened == .managed) try self.retained.enroll(&opened.managed.envelope);
        return .{ .reference = self.reference, .identity = self.identity, .payload_len = r.payload_len, .digest = r.digest, .application_manifest = manifest };
    }
};

pub fn openRetained(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, reference: [32]u8, identity: SnapshotIdentity) !RetainedReader {
    return openRetainedWithKeyring(alloc, io, snapshot_dir, reference, identity, null);
}

pub fn openRetainedWithKeyring(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, reference: [32]u8, identity: SnapshotIdentity, config: ?Keyring) !RetainedReader {
    if (identity.index == 0 or identity.term == 0 or std.mem.allEqual(u8, &reference, 0)) return error.InvalidSnapshotRetention;
    const path = try retainedPathAlloc(alloc, snapshot_dir, reference);
    defer alloc.free(path);
    const file = (try Published.openFile(io, .cwd(), path, null, error.InvalidSnapshotRetention)).file;
    errdefer file.close(io);
    return .{ .file = file, .io = io, .reference = reference, .identity = identity, .owned_keyring = if (config) |keys| .{ .config = try keys.clone(alloc), .alloc = alloc } else null };
}

/// Requires the caller's independently authorized retirement decision. This is
/// deliberately not performed by latest-snapshot GC. Missing links are exact
/// idempotent retries; a conflicting body must never release another reference.
pub fn releaseRetained(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, retained: RetainedSnapshot) !void {
    return releaseReference(alloc, io, snapshot_dir, retained.reference, retained.identity, .{ .payload_len = retained.payload_len, .digest = retained.digest });
}

/// Trusted retirement lane only. A reserved, never-submitted producer can
/// discharge its exact reference without a capture receipt. Accepted captures
/// must supply their authenticated saved length/digest. This is not permission
/// to retire either kind: the caller owns the durable lifecycle decision.
pub fn releaseReference(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, reference: [32]u8, identity: SnapshotIdentity, expected: ?CapturedPayload) !void {
    return releaseReferenceWithKeyring(alloc, io, snapshot_dir, reference, identity, expected, null);
}

pub fn releaseReferenceWithKeyring(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, reference: [32]u8, identity: SnapshotIdentity, expected: ?CapturedPayload, config: ?Keyring) !void {
    if (identity.index == 0 or identity.term == 0 or std.mem.allEqual(u8, &reference, 0)) return error.InvalidSnapshotRetention;
    const path = try retainedPathAlloc(alloc, snapshot_dir, reference);
    defer alloc.free(path);
    const retained_dir = try retainedDirAlloc(alloc, snapshot_dir);
    defer alloc.free(retained_dir);
    if (Published.openFile(io, .cwd(), path, null, error.InvalidSnapshotRetention)) |published| {
        const file = published.file;
        defer file.close(io);
        var opened = try OpenEnvelope.init(alloc, file, io, identity, config);
        defer opened.deinit();
        const r = opened.receipt();
        if (expected) |capture| if (r.payload_len != capture.payload_len or !std.crypto.timing_safe.eql([32]u8, r.digest, capture.digest))
            return error.SnapshotPayloadIdentityConflict;
        try published.requireCurrent(io, .cwd());
        try std.Io.Dir.cwd().deleteFile(io, path);
    } else |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    }
    // Re-sync on missing-link retries too: the prior unlink may have succeeded
    // while its directory synchronization failed.
    try fs_paths.syncDirPortable(io, retained_dir);
}

fn retainedDirAlloc(alloc: std.mem.Allocator, snapshot_dir: []const u8) ![]u8 {
    return std.fmt.allocPrint(alloc, "{s}/retained", .{snapshot_dir});
}

fn retainedPathAlloc(alloc: std.mem.Allocator, snapshot_dir: []const u8, reference: [32]u8) ![]u8 {
    return std.fmt.allocPrint(alloc, "{s}/retained/{s}.snap", .{ snapshot_dir, std.fmt.bytesToHex(reference, .lower) });
}

const SliceSource = struct {
    bytes: []const u8,

    pub fn len(self: @This()) u64 {
        return self.bytes.len;
    }

    pub fn writeTo(self: @This(), writer: *std.Io.Writer) !void {
        try writer.writeAll(self.bytes);
    }
};

const Envelope = struct {
    index: u64,
    term: u64,
    payload_len: u64,
    digest: [Sha256.digest_length]u8,
    manifest_len: u64 = 0,
    manifest_digest: [Sha256.digest_length]u8 = @splat(0),

    fn headerLen(self: @This()) usize {
        return if (self.manifest_len == 0) envelope_header_len else manifest_header_len;
    }
    fn payloadOffset(self: @This()) u64 {
        return self.headerLen() + self.manifest_len;
    }
    fn receipt(self: @This()) PayloadReceipt {
        return .{ .identity = .{ .index = self.index, .term = self.term }, .payload_len = self.payload_len, .digest = self.digest, .manifest_len = self.manifest_len, .manifest_digest = self.manifest_digest };
    }
};

pub fn writeAtomically(
    alloc: std.mem.Allocator,
    io: std.Io,
    snapshot_dir: []const u8,
    index: u64,
    term: u64,
    data: []const u8,
) !void {
    _ = try writeWithReceipt(alloc, io, snapshot_dir, index, term, data);
}

pub fn writeWithReceipt(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, index: u64, term: u64, data: []const u8) !PayloadReceipt {
    return writeBytes(alloc, io, snapshot_dir, index, term, data, null);
}

pub fn writeArtifactAtomically(
    alloc: std.mem.Allocator,
    io: std.Io,
    snapshot_dir: []const u8,
    index: u64,
    term: u64,
    artifact: anytype,
) !void {
    _ = try writeArtifactWithReceipt(alloc, io, snapshot_dir, index, term, artifact);
}

pub fn writeArtifactWithReceipt(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, index: u64, term: u64, artifact: anytype) !PayloadReceipt {
    return writeArtifact(alloc, io, snapshot_dir, index, term, artifact, null);
}

pub fn writeBytes(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, index: u64, term: u64, data: []const u8, keyring: ?Keyring) !PayloadReceipt {
    return writeArtifact(alloc, io, snapshot_dir, index, term, SliceSource{ .bytes = data }, keyring);
}

pub fn writeArtifact(
    alloc: std.mem.Allocator,
    io: std.Io,
    snapshot_dir: []const u8,
    index: u64,
    term: u64,
    source: anytype,
    keyring: ?Keyring,
) !PayloadReceipt {
    return (try stageArtifact(alloc, io, snapshot_dir, index, term, source, keyring)).receipt;
}

/// A matching payload can already be owned by a durable snapshot. A failed
/// staging attempt may only roll back a file it installed. The caller holds
/// its publication reservation until WAL admission or rollback.
pub const StagedArtifact = struct {
    receipt: PayloadReceipt,
    envelope: ?protected.FileReceipt,
    installed: bool,
    version: std.Io.File.Stat,

    pub fn discard(self: @This(), _: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8) void {
        if (!self.installed) return;
        deleteVersion(io, snapshot_dir, self.receipt.identity.index, self.receipt.identity.term, self.version);
    }
};

pub fn stageArtifact(
    alloc: std.mem.Allocator,
    io: std.Io,
    snapshot_dir: []const u8,
    index: u64,
    term: u64,
    source: anytype,
    keyring: ?Keyring,
) !StagedArtifact {
    return stageArtifactImpl(alloc, io, snapshot_dir, index, term, source, keyring, false, {});
}

fn stageArtifactImpl(
    alloc: std.mem.Allocator,
    io: std.Io,
    snapshot_dir: []const u8,
    index: u64,
    term: u64,
    source: anytype,
    keyring: ?Keyring,
    comptime verify: bool,
    application: anytype,
) !StagedArtifact {
    try fs_paths.createDirPathPortable(io, snapshot_dir);
    const final_path = try pathAlloc(alloc, snapshot_dir, index, term);
    defer alloc.free(final_path);
    const tmp_path = try std.fmt.allocPrint(alloc, "{s}.tmp-{d}", .{
        final_path,
        try temporaryId(io),
    });
    defer alloc.free(tmp_path);
    const payload_len = source.len();
    if (payload_len > max_payload_bytes) return error.SnapshotPayloadTooLarge;
    const Source = switch (@typeInfo(@TypeOf(source))) {
        .pointer => |ptr| ptr.child,
        else => @TypeOf(source),
    };
    const manifest = if (comptime @hasDecl(Source, "applicationManifest")) source.applicationManifest() else "";
    if (manifest.len > max_application_manifest_bytes) return error.SnapshotPayloadTooLarge;
    const file = try snapshot_files.create(io, std.Io.Dir.cwd(), tmp_path, .exclusive);
    defer file.close(io);
    var tmp_owned = true;
    defer if (tmp_owned) snapshot_files.discardStaging(io, .cwd(), tmp_path, file);
    var envelope: ?protected.FileReceipt = null;
    const published = if (keyring) |config| encrypted: {
        const sealed = try protected.writeFile(alloc, io, file, config, index, term, source, manifest);
        envelope = sealed.envelope;
        break :encrypted sealed.receipt;
    } else try writeClearFile(file, io, index, term, source, manifest);
    const candidate = try snapshot_files.pinStaging(io, .cwd(), tmp_path, file);
    try file.sync(io);
    try candidate.requireCurrent(io, .cwd());
    if (verify) {
        const directory: Directory = .{ .io = io, .path = snapshot_dir, .keyring = keyring };
        _ = try directory.verifyTransferFile(alloc, .{ .staged = candidate }, published.identity, published, application);
    }
    var installed = true;
    const version = if (std.Io.Dir.renamePreserve(.cwd(), tmp_path, .cwd(), final_path, io)) |_| moved: {
        tmp_owned = false;
        break :moved (try snapshot_files.rebindStaging(io, candidate, .cwd(), final_path)).before;
    } else |err| switch (err) {
        error.PathAlreadyExists => retry: {
            installed = false;
            // An idempotent publication may have been rewrapped. Keep the
            // winner's actual dependency, never that of the discarded file.
            const existing = try validateReceiptWithManagedDigest(alloc, io, snapshot_dir, index, term, keyring, null);
            if (!std.meta.eql(existing.receipt, published)) return error.SnapshotPayloadIdentityConflict;
            envelope = existing.envelope;
            try candidate.requireCurrent(io, .cwd());
            try std.Io.Dir.cwd().deleteFile(io, tmp_path);
            tmp_owned = false;
            break :retry existing.version;
        },
        else => return err,
    };
    try fs_paths.syncDirPortable(io, snapshot_dir);
    if (!snapshot_files.sameVersion(version, try std.Io.Dir.cwd().statFile(io, final_path, .{ .follow_symlinks = false }))) return error.SourceFileChanged;
    return .{ .receipt = published, .installed = installed, .envelope = envelope, .version = version };
}

fn writeClearFile(file: std.Io.File, io: std.Io, index: u64, term: u64, source: anytype, manifest: []const u8) !PayloadReceipt {
    const payload_len = source.len();
    const header_len: usize = if (manifest.len == 0) envelope_header_len else manifest_header_len;
    var file_buffer: [copy_buffer_len]u8 = undefined;
    var file_writer = file.writer(io, &file_buffer);
    try file_writer.interface.splatByteAll(0, header_len);

    var hash_buffer: [copy_buffer_len]u8 = undefined;
    var hashed = file_writer.interface.hashed(Sha256.init(.{}), &hash_buffer);
    updateDigestIdentity(&hashed.hasher, index, term, payload_len);
    updateManifestIdentity(&hashed.hasher, manifest.len);
    try hashed.writer.writeAll(manifest);
    try source.writeTo(&hashed.writer);
    try hashed.writer.flush();
    try file_writer.end();

    const expected_file_len = std.math.add(u64, header_len + manifest.len, payload_len) catch
        return error.SnapshotPayloadTooLarge;
    if (try file.length(io) != expected_file_len) return error.SnapshotArtifactSizeMismatch;

    var digest: [Sha256.digest_length]u8 = undefined;
    hashed.hasher.final(&digest);
    var published_envelope: Envelope = .{
        .index = index,
        .term = term,
        .payload_len = payload_len,
        .digest = digest,
        .manifest_len = manifest.len,
    };
    if (manifest.len != 0) Sha256.hash(manifest, &published_envelope.manifest_digest, .{});
    const header = encodeEnvelope(published_envelope);
    try file.writePositionalAll(io, header[0..header_len], 0);
    return published_envelope.receipt();
}

pub fn readAlloc(
    alloc: std.mem.Allocator,
    io: std.Io,
    snapshot_dir: []const u8,
    index: u64,
    term: u64,
) ![]u8 {
    return readPayload(alloc, io, snapshot_dir, index, term, null);
}

/// A descriptor pins the published inode across compaction. Only bounded
/// metadata is copied under the Raft lock; both payload passes run outside it.
pub const PublishedCheckpoint = struct {
    file: std.Io.File,
    io: std.Io,
    keys: Keyring,
    metadata: @import("raft_engine").core.types.SnapshotMetadata,
    receipt: PayloadReceipt,

    pub fn pin(a: std.mem.Allocator, io: std.Io, dir: []const u8, keyring: Keyring, metadata: @import("raft_engine").core.types.SnapshotMetadata, receipt: PayloadReceipt) !PublishedCheckpoint {
        if (receipt.identity.index == 0 or receipt.identity.index != metadata.index or receipt.identity.term != metadata.term) return error.SnapshotPayloadIdentityMismatch;
        const path = try pathAlloc(a, dir, metadata.index, metadata.term);
        defer a.free(path);
        var file = (try Published.openFile(io, .cwd(), path, null, error.InvalidSnapshot)).file;
        errdefer file.close(io);
        const keys = try keyring.clone(a);
        errdefer keys.free(a);
        return .{ .file = file, .io = io, .keys = keys, .metadata = try metadata.clone(a), .receipt = receipt };
    }

    pub fn deinit(self: *@This(), a: std.mem.Allocator) void {
        self.keys.free(a);
        self.file.close(self.io);
        self.metadata.deinit(a);
        self.* = undefined;
    }

    pub fn reader(self: *const @This(), a: std.mem.Allocator, context: @import("antfly_local_sources").api_operation.RequestContext) !*protected.BodyReader {
        return protected.BodyReader.initPublished(a, self.file, self.io, self.receipt, self.keys, context);
    }
};

pub fn readPayload(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, index: u64, term: u64, config: ?Keyring) ![]u8 {
    const path = try pathAlloc(alloc, snapshot_dir, index, term);
    defer alloc.free(path);
    var file = (try Published.openFile(io, .cwd(), path, null, error.InvalidSnapshot)).file;
    defer file.close(io);
    if (config) |keys| {
        var opened = try protected.Open.init(alloc, file, io, index, term, keys);
        defer opened.deinit();
        const payload = try alloc.alloc(u8, @intCast(opened.h.receipt.payload_len));
        errdefer {
            std.crypto.secureZero(u8, payload);
            alloc.free(payload);
        }
        const app = try opened.body(alloc, payload, UnboundedContext{});
        alloc.free(app);
        return payload;
    }
    const envelope = try readEnvelope(file, io, index, term);
    if (envelope.payload_len > std.math.maxInt(usize)) return error.SnapshotPayloadTooLarge;
    const manifest = try readOpenManifest(alloc, file, io, envelope);
    defer alloc.free(manifest);
    const payload = try alloc.alloc(u8, @intCast(envelope.payload_len));
    errdefer alloc.free(payload);
    try readClearBody(file, io, envelope, manifest, payload);
    return payload;
}

fn readClearBody(file: std.Io.File, io: std.Io, envelope: Envelope, manifest: []const u8, payload: []u8) !void {
    if (payload.len != envelope.payload_len or try file.readPositionalAll(io, payload, envelope.payloadOffset()) != payload.len)
        return error.SnapshotPayloadSizeMismatch;
    try verifyDigest(envelope, manifest, payload);
}

/// Explicit recovery mode for an encrypted directory transfer in a
/// clear journal. The caller pins the source file across this operation.
/// Never fall back here after a WAL key or authentication failure.
pub fn inspectClearTransfer(a: std.mem.Allocator, io: std.Io, file: std.Io.File, index: u64, term: u64, inspector: anytype) !struct { receipt: PayloadReceipt, sha256: [32]u8 } {
    const envelope = try readEnvelope(file, io, index, term);
    var full = Sha256.init(.{});
    try inspectClearEnvelope(a, io, file, envelope, inspector, &full);
    return .{ .receipt = envelope.receipt(), .sha256 = full.finalResult() };
}

fn inspectClearEnvelope(a: std.mem.Allocator, io: std.Io, file: std.Io.File, envelope: Envelope, inspector: anytype, full: ?*Sha256) !void {
    if (envelope.manifest_len == 0 or envelope.payload_len == 0) return error.InvalidSnapshot;
    const witness = try readOpenManifest(a, file, io, envelope);
    defer a.free(witness);
    defer std.crypto.secureZero(u8, witness);
    if (full) |digest| {
        // readEnvelope checks every field and permits just the canonical
        // v2 header for a nonempty manifest.
        digest.update(&encodeEnvelope(envelope));
        digest.update(witness);
    }
    const Audit = struct {
        logical: Sha256,
        object: ?*Sha256,
        pub fn update(hash: *@This(), bytes: []const u8) void {
            hash.logical.update(bytes);
            if (hash.object) |digest| digest.update(bytes);
        }
    };
    var file_buffer: [16384]u8 = undefined;
    var input = file.reader(io, &file_buffer);
    try input.seekTo(envelope.payloadOffset());
    var limited = input.interface.limited(.limited64(envelope.payload_len), &.{});
    var hash_buffer: [8192]u8 = undefined;
    var hashed = limited.interface.hashed(Audit{
        .logical = logicalHasher(envelope.index, envelope.term, envelope.payload_len, witness),
        .object = full,
    }, &hash_buffer);
    try inspector.inspect(&hashed.reader, witness);
    if (limited.remaining != .nothing or limited.interface.bufferedLen() != 0 or hashed.reader.bufferedLen() != 0)
        return error.SnapshotPayloadSizeMismatch;
    if (!std.crypto.timing_safe.eql([32]u8, hashed.hasher.logical.finalResult(), envelope.digest))
        return error.SnapshotPayloadChecksumMismatch;
}

pub fn validate(
    alloc: std.mem.Allocator,
    io: std.Io,
    snapshot_dir: []const u8,
    index: u64,
    term: u64,
) !void {
    _ = try validateWithReceipt(alloc, io, snapshot_dir, index, term);
}

pub fn validateWithReceipt(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, index: u64, term: u64) !PayloadReceipt {
    return validateReceipt(alloc, io, snapshot_dir, index, term, null);
}

pub fn validateReceipt(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, index: u64, term: u64, config: ?Keyring) !PayloadReceipt {
    return (try validateReceiptWithManagedDigest(alloc, io, snapshot_dir, index, term, config, null)).receipt;
}

/// The Raft transfer generation uses just the portable application bytes.
/// Accumulate that digest during the existing authenticated cold WAL scan.
pub const ManagedPayloadDigest = struct {
    hasher: Sha256 = .init(.{}),
    is_portable: bool = false,

    pub fn update(self: *@This(), offset: usize, bytes: []const u8) void {
        if (offset == 0) self.is_portable = @import("../../replication/native_snapshot_delegate.zig").Image.matchesProtection(bytes, true);
        if (self.is_portable) self.hasher.update(bytes);
    }
};

test "managed checkpoint snapshot retention rejects inconsistent protection on live and cold paths" {
    const peer = @import("../transport/managed_snapshot_peer.zig");
    const encrypted = @import("antfly_local_sources").storage_encrypted_backup;
    for ([_][]const u8{ encrypted.magic, encrypted.magic ++ "\x01", encrypted.magic ++ "\x01\x00", encrypted.magic ++ "\xff\xff" }) |broken| {
        var cold: ManagedPayloadDigest = .{};
        cold.update(0, broken);
        try std.testing.expect(!cold.is_portable);
        try std.testing.expect(!peer.protected(broken));
        try std.testing.expect(!peer.Image.matchesProtection(broken, false));
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, peer.requiresGrant(broken));
    }
    {
        const header = encrypted.magic ++ "\x02\x00";
        try std.testing.expectEqual(encrypted.Cipher.aes256_gcm, try encrypted.declaredCipher(header));
        var cold: ManagedPayloadDigest = .{};
        cold.update(0, header);
        cold.update(header.len, "body");
        try std.testing.expect(cold.is_portable);
        try std.testing.expect(try peer.requiresGrant(header));
        try std.testing.expect(!peer.Image.matchesProtection(header, false));
        var hash = Sha256.init(.{});
        hash.update(header);
        hash.update("body");
        try std.testing.expectEqual(hash.finalResult(), cold.hasher.finalResult());
    }
    try std.testing.expect(!try peer.requiresGrant("AFDS\x04"));
}

pub const ValidatedArtifact = struct {
    receipt: PayloadReceipt,
    envelope: ?protected.FileReceipt,
    version: std.Io.File.Stat,
};

pub fn validateReceiptWithManagedDigest(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, index: u64, term: u64, config: ?Keyring, digest: ?*ManagedPayloadDigest) !ValidatedArtifact {
    const path = try pathAlloc(alloc, snapshot_dir, index, term);
    defer alloc.free(path);
    const published = try Published.openFile(io, .cwd(), path, null, error.InvalidSnapshot);
    defer published.file.close(io);
    if (config) |keys| {
        var opened = try protected.Open.init(alloc, published.file, io, index, term, keys);
        defer opened.deinit();
        const app = try opened.bodyWithManagedDigest(alloc, null, UnboundedContext{}, digest);
        alloc.free(app);
        try published.requireCurrent(io, .cwd());
        return .{ .receipt = opened.h.receipt, .envelope = opened.envelope, .version = published.before };
    }
    if (digest != null) return error.ManagedSnapshotPeerRejected;
    const envelope = try readEnvelope(published.file, io, index, term);

    try validateOpenFile(published.file, io, envelope);
    try published.requireCurrent(io, .cwd());
    return .{ .receipt = envelope.receipt(), .envelope = null, .version = published.before };
}

/// Bounded, independently checksummed application bytes. This proves neither
/// payload validity nor replica-checkpoint publication: callers must join the
/// committed checkpoint and validate the payload before granting authority.
pub fn readApplicationManifest(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, index: u64, term: u64) ![]u8 {
    return readApplicationManifestWithKeyring(alloc, io, snapshot_dir, index, term, null);
}

pub fn readApplicationManifestWithKeyring(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, index: u64, term: u64, config: ?Keyring) ![]u8 {
    const path = try pathAlloc(alloc, snapshot_dir, index, term);
    defer alloc.free(path);
    var file = (try Published.openFile(io, .cwd(), path, null, error.InvalidSnapshot)).file;
    defer file.close(io);
    var envelope = try OpenEnvelope.init(alloc, file, io, .{ .index = index, .term = term }, config);
    defer envelope.deinit();
    return envelope.manifest(alloc, file, io);
}

/// Read a protected application manifest only from the exact artifact
/// previously streamed and authenticated by the snapshot owner.
pub fn readBoundApplicationManifest(alloc: std.mem.Allocator, io: std.Io, snapshot_dir: []const u8, expected: PayloadReceipt, keys: Keyring) ![]u8 {
    const path = try pathAlloc(alloc, snapshot_dir, expected.identity.index, expected.identity.term);
    defer alloc.free(path);
    const file = (try Published.openFile(io, .cwd(), path, null, error.InvalidSnapshot)).file;
    defer file.close(io);
    var envelope = try OpenEnvelope.init(alloc, file, io, expected.identity, keys);
    defer envelope.deinit();
    if (!std.meta.eql(expected, envelope.receipt())) return error.SnapshotPayloadIdentityConflict;
    return envelope.manifest(alloc, file, io);
}

fn readOpenManifest(alloc: std.mem.Allocator, file: std.Io.File, io: std.Io, envelope: Envelope) ![]u8 {
    const result = try alloc.alloc(u8, @intCast(envelope.manifest_len));
    errdefer alloc.free(result);
    if (result.len != 0) {
        if (try file.readPositionalAll(io, result, envelope.headerLen()) != result.len) return error.SnapshotPayloadSizeMismatch;
        var digest: [32]u8 = undefined;
        Sha256.hash(result, &digest, .{});
        if (!std.crypto.timing_safe.eql([32]u8, digest, envelope.manifest_digest)) return error.SnapshotPayloadChecksumMismatch;
    }
    return result;
}

const UnboundedContext = struct {
    pub fn ensureActive(_: @This()) !void {}
};

fn validateOpenFile(file: std.Io.File, io: std.Io, envelope: Envelope) !void {
    return validateOpenFileWithContext(file, io, envelope, UnboundedContext{});
}

fn validateOpenFileWithContext(file: std.Io.File, io: std.Io, envelope: Envelope, context: anytype) !void {
    try context.ensureActive();
    var hasher = Sha256.init(.{});
    updateDigestIdentity(&hasher, envelope.index, envelope.term, envelope.payload_len);
    updateManifestIdentity(&hasher, envelope.manifest_len);
    var buffer: [copy_buffer_len]u8 = undefined;
    // Validate compact navigation/provenance before touching the potentially
    // huge payload, with the SAME fixed buffer reused for streaming below.
    if (envelope.manifest_len != 0) {
        const manifest = buffer[0..@intCast(envelope.manifest_len)];
        if (try file.readPositionalAll(io, manifest, envelope.headerLen()) != manifest.len) return error.SnapshotPayloadSizeMismatch;
        var digest: [32]u8 = undefined;
        Sha256.hash(manifest, &digest, .{});
        if (!std.crypto.timing_safe.eql([32]u8, digest, envelope.manifest_digest)) return error.SnapshotPayloadChecksumMismatch;
        hasher.update(manifest);
    }
    var offset: u64 = 0;
    while (offset < envelope.payload_len) {
        try context.ensureActive();
        const wanted: usize = @intCast(@min(buffer.len, envelope.payload_len - offset));
        const read = try file.readPositionalAll(io, buffer[0..wanted], envelope.payloadOffset() + offset);
        if (read != wanted) return error.SnapshotPayloadSizeMismatch;
        hasher.update(buffer[0..read]);
        offset += read;
    }
    var actual: [Sha256.digest_length]u8 = undefined;
    hasher.final(&actual);
    if (!std.crypto.timing_safe.eql([Sha256.digest_length]u8, actual, envelope.digest))
        return error.SnapshotPayloadChecksumMismatch;
}

fn readEnvelope(file: std.Io.File, io: std.Io, expected_index: u64, expected_term: u64) !Envelope {
    if (try file.length(io) < envelope_header_len) return error.InvalidSnapshotPayloadHeader;
    var header: [manifest_header_len]u8 = @splat(0);
    if (try file.readPositionalAll(io, header[0..envelope_header_len], 0) != envelope_header_len) return error.InvalidSnapshotPayloadHeader;
    if (!std.mem.eql(u8, header[0..envelope_magic.len], envelope_magic))
        return error.InvalidSnapshotPayloadHeader;
    const version = std.mem.readInt(u32, header[8..12], .little);
    if (version != envelope_version and version != manifest_envelope_version)
        return error.UnsupportedSnapshotPayloadVersion;
    const header_len: usize = if (version == envelope_version) envelope_header_len else manifest_header_len;
    if (std.mem.readInt(u32, header[12..16], .little) != header_len)
        return error.InvalidSnapshotPayloadHeader;
    var manifest_len: u64 = 0;
    if (version == manifest_envelope_version) {
        if (try file.readPositionalAll(io, header[envelope_header_len..], envelope_header_len) != manifest_header_len - envelope_header_len) return error.InvalidSnapshotPayloadHeader;
        manifest_len = std.mem.readInt(u64, header[72..80], .little);
        if (manifest_len == 0 or manifest_len > max_application_manifest_bytes) return error.SnapshotPayloadTooLarge;
    }

    const index = std.mem.readInt(u64, header[16..24], .little);
    const term = std.mem.readInt(u64, header[24..32], .little);
    const payload_len = std.mem.readInt(u64, header[32..40], .little);
    if (index != expected_index or term != expected_term) return error.SnapshotPayloadIdentityMismatch;
    if (payload_len > max_payload_bytes) return error.SnapshotPayloadTooLarge;
    const expected_file_len = std.math.add(u64, header_len + manifest_len, payload_len) catch
        return error.SnapshotPayloadTooLarge;
    if (try file.length(io) != expected_file_len) return error.SnapshotPayloadSizeMismatch;

    var digest: [Sha256.digest_length]u8 = undefined;
    @memcpy(&digest, header[40..72]);
    return .{ .index = index, .term = term, .payload_len = payload_len, .digest = digest, .manifest_len = manifest_len, .manifest_digest = if (manifest_len == 0) @splat(0) else header[80..112].* };
}

fn encodeEnvelope(envelope: Envelope) [manifest_header_len]u8 {
    var header: [manifest_header_len]u8 = @splat(0);
    @memcpy(header[0..8], envelope_magic);
    std.mem.writeInt(u32, header[8..12], if (envelope.manifest_len == 0) envelope_version else manifest_envelope_version, .little);
    std.mem.writeInt(u32, header[12..16], @intCast(envelope.headerLen()), .little);
    std.mem.writeInt(u64, header[16..24], envelope.index, .little);
    std.mem.writeInt(u64, header[24..32], envelope.term, .little);
    std.mem.writeInt(u64, header[32..40], envelope.payload_len, .little);
    @memcpy(header[40..72], &envelope.digest);
    if (envelope.manifest_len != 0) {
        std.mem.writeInt(u64, header[72..80], envelope.manifest_len, .little);
        header[80..112].* = envelope.manifest_digest;
    }
    return header;
}

pub fn logicalHasher(index: u64, term: u64, payload_len: u64, manifest: []const u8) Sha256 {
    var hash = Sha256.init(.{});
    updateDigestIdentity(&hash, index, term, payload_len);
    updateManifestIdentity(&hash, manifest.len);
    hash.update(manifest);
    return hash;
}

fn updateDigestIdentity(hasher: *Sha256, index: u64, term: u64, payload_len: u64) void {
    hasher.update(digest_domain);
    var encoded: [24]u8 = undefined;
    std.mem.writeInt(u64, encoded[0..8], index, .little);
    std.mem.writeInt(u64, encoded[8..16], term, .little);
    std.mem.writeInt(u64, encoded[16..24], payload_len, .little);
    hasher.update(&encoded);
}

fn updateManifestIdentity(hasher: *Sha256, length: u64) void {
    if (length == 0) return; // Preserve every existing version-one byte/digest.
    hasher.update("antfly-raft-snapshot-application-manifest-v1\x00");
    var encoded: [8]u8 = undefined;
    std.mem.writeInt(u64, &encoded, length, .little);
    hasher.update(&encoded);
}

fn verifyDigest(envelope: Envelope, manifest: []const u8, payload: []const u8) !void {
    var hasher = Sha256.init(.{});
    updateDigestIdentity(&hasher, envelope.index, envelope.term, envelope.payload_len);
    updateManifestIdentity(&hasher, manifest.len);
    hasher.update(manifest);
    hasher.update(payload);
    var actual: [Sha256.digest_length]u8 = undefined;
    hasher.final(&actual);
    if (!std.crypto.timing_safe.eql([Sha256.digest_length]u8, actual, envelope.digest))
        return error.SnapshotPayloadChecksumMismatch;
}

pub fn delete(
    _: std.mem.Allocator,
    io: std.Io,
    snapshot_dir: []const u8,
    index: u64,
    term: u64,
) void {
    deleteVersion(io, snapshot_dir, index, term, null);
}

fn deleteVersion(io: std.Io, snapshot_dir: []const u8, index: u64, term: u64, version: ?std.Io.File.Stat) void {
    if (index == 0) return;
    // Admission can fail for lack of memory after staging succeeded.
    // Rollback must not need another allocation to name the owned file.
    var buffer: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = std.fmt.bufPrint(&buffer, payload_path_format, .{ snapshot_dir, index, term }) catch return;
    const previous = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(previous);
    if (version) |installed| {
        const current = std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false }) catch return;
        if (!snapshot_files.sameVersion(installed, current)) return;
    }
    snapshot_files.discardFile(io, .cwd(), path);
}

/// First enrollment must start with an empty external payload directory.
/// On reopen the authenticated WAL identifies the current file. Retained files
/// remain independently verifiable after that WAL or replica is retired.
pub fn requireManagedDirectory(io: std.Io, directory: []const u8, enrolled: bool) !void {
    const dir = try std.Io.Dir.cwd().openDir(io, directory, .{ .iterate = true, .follow_symlinks = false });
    defer dir.close(io);
    var it = dir.iterate();
    while (try it.next(io)) |entry| {
        if (!enrolled) return error.UnsupportedSnapshotFormat;
        if (entry.kind == .directory and std.mem.eql(u8, entry.name, "retained")) {
            const retained = try dir.openDir(io, entry.name, .{ .iterate = true, .follow_symlinks = false });
            defer retained.close(io);
            var refs = retained.iterate();
            while (try refs.next(io)) |ref| {
                if (ref.kind != .file or !isRetainedPayloadName(ref.name)) return error.UnsupportedSnapshotFormat;
                try requireManagedFile(io, retained, ref.name);
            }
            continue;
        }
        if (entry.kind != .file) return error.UnsupportedSnapshotFormat;
        const kind = payloadKind(entry.name) orelse return error.UnsupportedSnapshotFormat;
        // An interrupted encrypted publication may have an incomplete header.
        // The ordinary orphan collector discards these unpublished temporaries.
        if (kind == .published) try requireManagedFile(io, dir, entry.name);
    }
}

fn requireManagedFile(io: std.Io, dir: std.Io.Dir, name: []const u8) !void {
    const file = try dir.openFile(io, name, .{ .follow_symlinks = false, .allow_directory = false });
    defer file.close(io);
    var prefix: [12]u8 = undefined;
    if (try file.readPositionalAll(io, &prefix, 0) != prefix.len or !std.mem.eql(u8, prefix[0..8], envelope_magic) or
        std.mem.readInt(u32, prefix[8..12], .little) != protected.version) return error.UnsupportedSnapshotFormat;
}

pub fn cleanupOrphans(
    alloc: std.mem.Allocator,
    io: std.Io,
    snapshot_dir: []const u8,
    current_index: u64,
    current_term: u64,
) !void {
    const keep_name = if (current_index == 0)
        null
    else
        try std.fmt.allocPrint(alloc, "state-{d}-{d}.snap", .{ current_index, current_term });
    defer if (keep_name) |name| alloc.free(name);

    var dir = std.Io.Dir.cwd().openDir(io, snapshot_dir, .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer dir.close(io);

    var iter = dir.iterateAssumeFirstIteration();
    while (try iter.next(io)) |entry| {
        if (entry.kind != .file or payloadKind(entry.name) == null) continue;
        if (keep_name) |name| if (std.mem.eql(u8, entry.name, name)) continue;
        dir.deleteFile(io, entry.name) catch |err| switch (err) {
            error.FileNotFound => {},
            else => std.log.warn("raft orphan snapshot payload cleanup failed path={s}/{s} error={s}", .{
                snapshot_dir,
                entry.name,
                @errorName(err),
            }),
        };
    }
}

/// RetentionTarget publishes the lowercase encoding of a nonzero reference.
pub fn isRetainedPayloadName(name: []const u8) bool {
    if (name.len != 69 or !std.mem.endsWith(u8, name, ".snap")) return false;
    const reference = name[0..64];
    for (reference) |byte| if (!std.ascii.isDigit(byte) and (byte < 'a' or byte > 'f')) return false;
    return !std.mem.allEqual(u8, reference, '0');
}

const PayloadKind = enum { published, staging };

/// Only names our writers emit can be discarded or admitted without a
/// complete header. Use the same decimal grammar as generation cleanup.
fn payloadKind(name: []const u8) ?PayloadKind {
    const fileNumber = @import("antfly_local_sources").storage_generation_publication.fileNumber;
    if (!std.mem.startsWith(u8, name, "state-")) return null;
    const snapshot_suffix = std.mem.indexOf(u8, name, ".snap") orelse return null;
    const identity = name["state-".len..snapshot_suffix];
    const separator = std.mem.indexOfScalar(u8, identity, '-') orelse return null;
    _ = fileNumber(u64, identity[0..separator], 0) orelse return null;
    _ = fileNumber(u64, identity[separator + 1 ..], 0) orelse return null;

    const remainder = name[snapshot_suffix + ".snap".len ..];
    if (remainder.len == 0) return .published;
    if (!std.mem.startsWith(u8, remainder, ".tmp-")) return null;
    _ = fileNumber(u64, remainder[".tmp-".len..], 0) orelse return null;
    return .staging;
}

pub fn pathAlloc(alloc: std.mem.Allocator, snapshot_dir: []const u8, index: u64, term: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, payload_path_format, .{ snapshot_dir, index, term });
}

test "raft snapshot retention binds the qualified receipt and preserves application provenance" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/retention", .{tmp.sub_path});
    defer a.free(dir);
    const Source = struct {
        pub fn len(_: @This()) u64 {
            return "payload".len;
        }
        pub fn applicationManifest(_: @This()) []const u8 {
            return "actual-native-stream-receipt";
        }
        pub fn writeTo(_: @This(), writer: *std.Io.Writer) !void {
            try writer.writeAll("payload");
        }
    };
    const receipt = try writeArtifactWithReceipt(a, io, dir, 4, 2, Source{});
    const reference: [32]u8 = @splat(7);
    var bad = receipt;
    bad.digest[0] ^= 1;
    try std.testing.expectError(error.SnapshotPayloadIdentityConflict, retainPublished(a, io, dir, bad, reference));
    try std.testing.expectError(error.InvalidSnapshotRetention, retainPublished(a, io, dir, receipt, @splat(0)));
    var retained = try retainPublished(a, io, dir, receipt, reference);
    defer retained.deinit(a);
    var retry = try retainPublished(a, io, dir, receipt, reference);
    defer retry.deinit(a);
    try std.testing.expectEqualStrings((Source{}).applicationManifest(), retained.application_manifest);
    try std.testing.expectEqualDeep(retained.digest, retry.digest);
    delete(a, io, dir, 4, 2);
    try cleanupOrphans(a, io, dir, 0, 0);
    var recovered = try readRetained(a, io, dir, reference, receipt.identity);
    defer recovered.deinit(a);
    try std.testing.expectEqualStrings(retained.application_manifest, recovered.application_manifest);
    try std.testing.expectEqualDeep(receipt.digest, recovered.digest);
    const path = try retainedPathAlloc(a, dir, reference);
    defer a.free(path);
    {
        var file = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write });
        defer file.close(io);
        try file.writePositionalAll(io, "X", manifest_header_len + receipt.manifest_len);
        try file.sync(io);
    }
    try std.testing.expectError(error.SnapshotPayloadChecksumMismatch, readRetained(a, io, dir, reference, receipt.identity));
    // Authorized retirement must remain possible even if the source payload
    // later develops bit rot. It still checks the exact immutable body identity.
    try releaseRetained(a, io, dir, retained);
    try releaseRetained(a, io, dir, retained);
}

test "raft node retention finishes after replica deletion and publishes bounded copies without reference rebinding" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const source = try std.fs.path.join(a, &.{ root, "group-7" });
    defer a.free(source);
    const destination = try std.fs.path.join(a, &.{ root, "node-retention" });
    defer a.free(destination);
    const Artifact = struct {
        pub fn len(_: @This()) u64 {
            return 3 * copy_buffer_len;
        }
        pub fn applicationManifest(_: @This()) []const u8 {
            return "retained-manifest";
        }
        pub fn writeTo(_: @This(), writer: *std.Io.Writer) !void {
            try writer.splatByteAll('A', 3 * copy_buffer_len);
        }
    };
    for ([_]RetentionTarget.Mode{ .automatic, .copy }, 0..) |mode, iteration| {
        const receipt = try writeArtifactWithReceipt(a, io, source, 5, 2, Artifact{});
        const reference: [32]u8 = @splat(@intCast(iteration + 1));
        var target = try RetentionTarget.init(a, io, destination, reference);
        defer target.deinit();
        try target.pin(source, receipt, mode);
        // No replica/provider pointer or path is retained by the pending pin.
        try std.Io.Dir.cwd().deleteTree(io, source);
        if (mode == .copy) {
            const Budget = struct {
                checks: usize = 0,
                pub fn ensureActive(self: *@This()) !void {
                    self.checks += 1;
                    if (self.checks == 4) return error.Canceled;
                }
            };
            var budget: Budget = .{};
            try std.testing.expectError(error.Canceled, target.finishWithContext(a, &budget));
            try std.testing.expectEqual(@as(usize, 4), budget.checks);
            try std.testing.expectError(error.FileNotFound, readRetained(a, io, destination, reference, receipt.identity));
        }
        var retained = try target.finish(a);
        defer retained.deinit(a);
        try std.testing.expectEqual(receipt.digest, retained.digest);
        try std.testing.expectEqualStrings((Artifact{}).applicationManifest(), retained.application_manifest);
        var cold = try readRetained(a, io, destination, reference, receipt.identity);
        defer cold.deinit(a);
        try std.testing.expectEqual(retained.digest, cold.digest);
        // A different published body with the same index/term cannot replace
        // this exact reference, whether linking or copying is selected.
        const conflicting = try writeWithReceipt(a, io, source, 5, 2, "different image");
        var other = try RetentionTarget.init(a, io, destination, reference);
        defer other.deinit();
        if (mode == .automatic) {
            try std.testing.expectError(error.SnapshotPayloadIdentityConflict, other.pin(source, conflicting, mode));
        } else {
            try other.pin(source, conflicting, mode);
            try std.testing.expectError(error.SnapshotPayloadIdentityConflict, other.finish(a));
        }
        var unchanged = try readRetained(a, io, destination, reference, receipt.identity);
        defer unchanged.deinit(a);
        try std.testing.expectEqual(receipt.digest, unchanged.digest);
        // This test authorizes only its own fixture's local retirement; it
        // does not claim a metadata obligation or synthesize an adoption ACK.
        try releaseRetained(a, io, destination, retained);
        try releaseRetained(a, io, destination, retained);
        try std.Io.Dir.cwd().deleteTree(io, source);
    }
}

test "raft node retention privately copies a permissive donor without changing the source" {
    if (@import("builtin").os.tag == .windows) return;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const source = try std.fs.path.join(a, &.{ root, "group-7" });
    defer a.free(source);
    const destination = try std.fs.path.join(a, &.{ root, "node-retention" });
    defer a.free(destination);
    const receipt = try writeWithReceipt(a, io, source, 5, 2, "earlier snapshot");
    const path = try pathAlloc(a, source, 5, 2);
    defer a.free(path);
    const file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    try std.testing.expect(snapshot_files.canLink(try file.stat(io)));
    try file.setPermissions(io, .fromMode(0o644));
    var target = try RetentionTarget.init(a, io, destination, @splat(7));
    defer target.deinit();
    try target.pin(source, receipt, .automatic);
    try std.testing.expect(target.copy_required);
    var retained = try target.finish(a);
    defer retained.deinit(a);
    try std.testing.expectEqual(receipt.digest, retained.digest);
    try std.testing.expect(snapshot_files.canLink(try target.file.?.stat(io)));
    try std.testing.expect(!snapshot_files.canLink(try file.stat(io)));
}

test "raft copied retention rejects corrupt source bytes and leaves no published partial image" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const source = try std.fs.path.join(a, &.{ root, "source" });
    defer a.free(source);
    const destination = try std.fs.path.join(a, &.{ root, "destination" });
    defer a.free(destination);
    const receipt = try writeWithReceipt(a, io, source, 5, 2, "actual published source");
    const reference: [32]u8 = @splat(5);
    var target = try RetentionTarget.init(a, io, destination, reference);
    defer target.deinit();
    try target.pin(source, receipt, .copy);
    const path = try pathAlloc(a, source, 5, 2);
    defer a.free(path);
    {
        var corrupted = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write });
        defer corrupted.close(io);
        try corrupted.writePositionalAll(io, "X", envelope_header_len);
        try corrupted.sync(io);
    }
    try std.testing.expectError(error.SnapshotPayloadChecksumMismatch, target.finish(a));
    try std.testing.expectError(error.FileNotFound, readRetained(a, io, destination, reference, receipt.identity));
    var directory = try std.Io.Dir.cwd().openDir(io, destination, .{ .iterate = true });
    defer directory.close(io);
    var iterator = directory.iterate();
    var count: usize = 0;
    while (try iterator.next(io)) |entry| {
        try std.testing.expectEqualStrings("retained", entry.name);
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 1), count);
}

test "raft retained snapshot reader survives unlink and cancels bounded verification" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/detached-retained", .{tmp.sub_path});
    defer a.free(dir);
    const bytes = try a.alloc(u8, 3 * copy_buffer_len);
    defer a.free(bytes);
    @memset(bytes, 'a');
    const receipt = try writeWithReceipt(a, io, dir, 4, 2, bytes);
    const reference: [32]u8 = @splat(19);
    var retained = try retainPublished(a, io, dir, receipt, reference);
    defer retained.deinit(a);
    var reader = try openRetained(a, io, dir, reference, receipt.identity);
    defer reader.deinit();
    const Context = struct {
        checks: usize = 0,
        pub fn ensureActive(self: *@This()) !void {
            self.checks += 1;
            if (self.checks == 4) return error.DeadlineExceeded;
        }
    };
    var context: Context = .{};
    try std.testing.expectError(error.DeadlineExceeded, reader.readWithContext(a, &context));
    try std.testing.expectEqual(@as(usize, 4), context.checks);
    var captured_context: Context = .{};
    const authenticated: CapturedPayload = .{ .payload_len = receipt.payload_len, .digest = receipt.digest };
    var captured = try reader.readCaptured(a, authenticated, &captured_context);
    defer captured.deinit(a);
    try std.testing.expectEqual(@as(usize, 2), captured_context.checks);
    try std.testing.expectEqualDeep(receipt.digest, captured.digest);
    var wrong_capture = authenticated;
    wrong_capture.digest[0] ^= 1;
    try std.testing.expectError(error.SnapshotPayloadIdentityConflict, reader.readCaptured(a, wrong_capture, UnboundedContext{}));
    wrong_capture = authenticated;
    wrong_capture.payload_len += 1;
    try std.testing.expectError(error.SnapshotPayloadIdentityConflict, reader.readCaptured(a, wrong_capture, UnboundedContext{}));
    // A cancelled attempt owns no metadata authority and does not unlink the
    // producer's durable obligation. A cold open still verifies the same image.
    var cold = try readRetained(a, io, dir, reference, receipt.identity);
    defer cold.deinit(a);
    try std.testing.expectEqualDeep(receipt.digest, cold.digest);
    const Lifetime = struct {
        released: bool = false,
        fn release(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(!self.released);
            self.released = true;
        }
    };
    var lifetime: Lifetime = .{};
    {
        var owned = try openRetained(a, io, dir, reference, receipt.identity);
        owned.lifetime = .{ .ptr = &lifetime, .release = Lifetime.release };
        defer owned.deinit();
        try std.testing.expectError(error.SnapshotPayloadIdentityMismatch, blk: {
            owned.identity.term += 1;
            break :blk owned.read(a);
        });
        try std.testing.expect(!lifetime.released);
    }
    try std.testing.expect(lifetime.released);
    delete(a, io, dir, 4, 2);
    try releaseRetained(a, io, dir, retained);
    try std.testing.expectError(error.FileNotFound, readRetained(a, io, dir, reference, receipt.identity));
    _ = try writeWithReceipt(a, io, dir, 5, 3, "replacement");
    // The old descriptor remains valid even after all its directory entries
    // disappear. It cannot follow a replacement CURRENT or reference path.
    var detached = try reader.read(a);
    defer detached.deinit(a);
    try std.testing.expectEqualDeep(receipt.digest, detached.digest);
    try std.testing.expectEqual(@as(u64, bytes.len), detached.payload_len);
    try std.testing.expectEqualDeep(receipt.identity, detached.identity);
}

test "raft snapshot payload envelope validates identity length and checksum" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const snapshot_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_dir);

    try writeAtomically(std.testing.allocator, io, snapshot_dir, 9, 3, "current");
    try validate(std.testing.allocator, io, snapshot_dir, 9, 3);
    const current = try readAlloc(std.testing.allocator, io, snapshot_dir, 9, 3);
    defer std.testing.allocator.free(current);
    try std.testing.expectEqualStrings("current", current);
    try writeAtomically(std.testing.allocator, io, snapshot_dir, 9, 3, "current");
    try std.testing.expectError(
        error.SnapshotPayloadIdentityConflict,
        writeAtomically(std.testing.allocator, io, snapshot_dir, 9, 3, "different"),
    );
    const unchanged = try readAlloc(std.testing.allocator, io, snapshot_dir, 9, 3);
    defer std.testing.allocator.free(unchanged);
    try std.testing.expectEqualStrings("current", unchanged);
    const path = try pathAlloc(std.testing.allocator, snapshot_dir, 9, 3);
    defer std.testing.allocator.free(path);
    var file = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write });
    defer file.close(io);
    var wrong_index: [8]u8 = undefined;
    std.mem.writeInt(u64, &wrong_index, 8, .little);
    try file.writePositionalAll(io, &wrong_index, 16);
    try std.testing.expectError(error.SnapshotPayloadIdentityMismatch, validate(std.testing.allocator, io, snapshot_dir, 9, 3));
    std.mem.writeInt(u64, &wrong_index, 9, .little);
    try file.writePositionalAll(io, &wrong_index, 16);
    try file.writePositionalAll(io, "X", envelope_header_len + 1);
    try std.testing.expectError(error.SnapshotPayloadChecksumMismatch, validate(std.testing.allocator, io, snapshot_dir, 9, 3));
}

test "raft snapshot payload application manifest is atomic bounded and independently checksummed" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/manifest-payload", .{tmp.sub_path});
    defer a.free(dir);
    const io = std.testing.io;
    const Source = struct {
        manifest: []const u8,
        pub fn len(_: @This()) u64 {
            return "payload".len;
        }
        pub fn writeTo(_: @This(), writer: *std.Io.Writer) !void {
            try writer.writeAll("payload");
        }
        pub fn applicationManifest(self: @This()) []const u8 {
            return self.manifest;
        }
    };
    var source: Source = .{ .manifest = "actual-native-stream-receipt" };
    try writeArtifactAtomically(a, io, dir, 9, 3, &source);
    try validate(a, io, dir, 9, 3);
    const payload = try readAlloc(a, io, dir, 9, 3);
    defer a.free(payload);
    try std.testing.expectEqualStrings("payload", payload);
    const manifest = try readApplicationManifest(a, io, dir, 9, 3);
    defer a.free(manifest);
    try std.testing.expectEqualStrings(source.manifest, manifest);
    try writeArtifactAtomically(a, io, dir, 9, 3, source);
    try std.testing.expectError(error.SnapshotPayloadIdentityConflict, writeArtifactAtomically(a, io, dir, 9, 3, Source{ .manifest = "different" }));
    const too_large = try a.alloc(u8, max_application_manifest_bytes + 1);
    defer a.free(too_large);
    try std.testing.expectError(error.SnapshotPayloadTooLarge, writeArtifactAtomically(a, io, dir, 10, 3, Source{ .manifest = too_large }));
    const path = try pathAlloc(a, dir, 9, 3);
    defer a.free(path);
    var file = try std.Io.Dir.cwd().openFile(io, path, .{ .mode = .read_write });
    defer file.close(io);
    // A valid small manifest is not proof that the separately stored payload
    // is intact or that a replica checkpoint has committed this artifact.
    try file.writePositionalAll(io, "X", manifest_header_len + source.manifest.len);
    const retained = try readApplicationManifest(a, io, dir, 9, 3);
    defer a.free(retained);
    try std.testing.expectEqualStrings(source.manifest, retained);
    try std.testing.expectError(error.SnapshotPayloadChecksumMismatch, validate(a, io, dir, 9, 3));
    try std.testing.expectError(error.SnapshotPayloadChecksumMismatch, readAlloc(a, io, dir, 9, 3));
    try file.writePositionalAll(io, "X", manifest_header_len);
    try std.testing.expectError(error.SnapshotPayloadChecksumMismatch, readApplicationManifest(a, io, dir, 9, 3));
    try std.testing.expectError(error.SnapshotPayloadChecksumMismatch, validate(a, io, dir, 9, 3));
    // A bad tiny manifest must reject before allocating a large sparse body.
    const large_payload = 32 * 1024 * 1024;
    var size_bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &size_bytes, large_payload, .little);
    try file.writePositionalAll(io, &size_bytes, 32);
    try file.setLength(io, manifest_header_len + source.manifest.len + large_payload);
    var bounded_memory: [8192]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&bounded_memory);
    try std.testing.expectError(error.SnapshotPayloadChecksumMismatch, readAlloc(bounded.allocator(), io, dir, 9, 3));
    try std.testing.expectError(error.SnapshotPayloadChecksumMismatch, validate(a, io, dir, 9, 3));
    try writeAtomically(a, io, dir, 11, 3, "legacy-payload");
    const absent = try readApplicationManifest(a, io, dir, 11, 3);
    defer a.free(absent);
    try std.testing.expectEqual(@as(usize, 0), absent.len);
}

test "raft snapshot payload publication rejects an artifact length contract violation" {
    const MisreportedSource = struct {
        bytes: []const u8,

        pub fn len(self: @This()) u64 {
            return self.bytes.len + 1;
        }

        pub fn writeTo(self: @This(), writer: *std.Io.Writer) !void {
            try writer.writeAll(self.bytes);
        }
    };
    const OversizedSource = struct {
        pub fn len(_: @This()) u64 {
            return max_payload_bytes + 1;
        }

        pub fn writeTo(_: @This(), _: *std.Io.Writer) !void {
            unreachable;
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const snapshot_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/artifact-length", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_dir);

    try std.testing.expectError(
        error.SnapshotArtifactSizeMismatch,
        writeArtifact(std.testing.allocator, io, snapshot_dir, 4, 2, MisreportedSource{ .bytes = "short" }, null),
    );
    try std.testing.expectError(
        error.SnapshotPayloadTooLarge,
        writeArtifact(std.testing.allocator, io, snapshot_dir, 5, 2, OversizedSource{}, null),
    );
    const path = try pathAlloc(std.testing.allocator, snapshot_dir, 4, 2);
    defer std.testing.allocator.free(path);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(io, path, .{}));
}

test "raft snapshot payload cleanup retains only the durable identity" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const snapshot_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_dir);

    try writeAtomically(std.testing.allocator, io, snapshot_dir, 7, 2, "old");
    try writeAtomically(std.testing.allocator, io, snapshot_dir, 9, 3, "current");
    const stale_tmp = try std.fmt.allocPrint(std.testing.allocator, "{s}/state-10-4.snap.tmp-1", .{snapshot_dir});
    defer std.testing.allocator.free(stale_tmp);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = stale_tmp, .data = "partial" });

    try cleanupOrphans(std.testing.allocator, io, snapshot_dir, 9, 3);
    const current = try readAlloc(std.testing.allocator, io, snapshot_dir, 9, 3);
    defer std.testing.allocator.free(current);
    try std.testing.expectEqualStrings("current", current);

    const old_path = try pathAlloc(std.testing.allocator, snapshot_dir, 7, 2);
    defer std.testing.allocator.free(old_path);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(io, old_path, .{}));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(io, stale_tmp, .{}));
}

test "raft snapshot admission and cleanup claim only canonical staging and publication names" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);

    const partial = "state-10-4.snap.tmp-0";
    try tmp.dir.writeFile(io, .{ .sub_path = partial, .data = "partial" });
    try std.testing.expectError(error.UnsupportedSnapshotFormat, requireManagedDirectory(io, root, false));
    try requireManagedDirectory(io, root, true);
    try cleanupOrphans(a, io, root, 0, 0);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, partial, .{}));

    for ([_][]const u8{
        "state-010-4.snap.tmp-1",
        "state-10-04.snap.tmp-1",
        "state-10-4.snap.tmp-01",
        "state-10-4.snap.tmp-1_2",
        "state-10-4.snap.tmp-+1",
        "state-10-4.snap.tmp-18446744073709551616",
        "state-10-4.snap.tmp-",
        "state-10-4.snap.tmp-1.copy",
        "state-010-4.snap",
        "state-1_0-4.snap",
    }) |alias| {
        try tmp.dir.writeFile(io, .{ .sub_path = alias, .data = "unknown" });
        try std.testing.expectError(error.UnsupportedSnapshotFormat, requireManagedDirectory(io, root, true));
        try cleanupOrphans(a, io, root, 0, 0);
        try tmp.dir.access(io, alias, .{});
        try tmp.dir.deleteFile(io, alias);
    }
}

test "raft snapshot clear journal carries a sealed directory witness through transfer and a complete streamed inspection" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    const dir: Directory = .{ .io = io, .path = path, .keyring = null };
    const id: SnapshotIdentity = .{ .index = 37, .term = 5 };
    const wire = @import("../../replication/return_image.zig");
    // The application callback owns authentication of the inner format.
    // Exercise a non-aligned body larger than both streaming buffers.
    const body = try a.alloc(u8, 131_123);
    defer a.free(body);
    @memset(body, 7);
    const image: wire.Image = .{ .bytes = body, .manifest = "application-witness" };
    const receipt = try dir.publish(a, id, image);
    const transfer = try dir.readDirectoryTransfer(a, receipt);
    defer a.free(transfer);
    const unwrapped = try wire.Transfer.decode(transfer);
    try t.expectEqualSlices(u8, body, unwrapped.bytes);
    try t.expectEqualStrings(image.manifest, unwrapped.manifest);
    const Check = struct {
        partial: bool = false,
        pub fn inspect(self: @This(), input: *std.Io.Reader, manifest: []const u8) !void {
            try t.expectEqualStrings("application-witness", manifest);
            var buf: [2048]u8 = undefined;
            var left: usize = if (self.partial) 131_122 else 131_123;
            while (left != 0) {
                const n = @min(left, buf.len);
                try input.readSliceAll(buf[0..n]);
                left -= n;
            }
        }
        pub fn verifyDirectoryCheckpoint(self: @This(), pos: SnapshotIdentity, len: u64, manifest: []const u8, input: *std.Io.Reader) !void {
            try t.expectEqual(id, pos);
            try t.expectEqual(131_123, len);
            try self.inspect(input, manifest);
        }
    };
    // Neither an existing identical receipt nor a complete outer envelope
    // permits a verifier to stop before the last application byte.
    try t.expectError(error.SnapshotPayloadSizeMismatch, dir.publishVerified(a, id, image, Check{ .partial = true }));
    try t.expectEqual(receipt, try dir.verifyPublishedTransfer(a, id, null, Check{}));
    const name = try pathAlloc(a, path, id.index, id.term);
    defer a.free(name);
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, name, a, .limited(1 << 20));
    defer a.free(raw);
    {
        const file = try std.Io.Dir.cwd().openFile(io, name, .{});
        defer file.close(io);
        try t.expectError(error.SnapshotPayloadSizeMismatch, inspectClearTransfer(a, io, file, id.index, id.term, Check{ .partial = true }));
        const verified = try inspectClearTransfer(a, io, file, id.index, id.term, Check{});
        try t.expectEqual(receipt, verified.receipt);
        var digest: [32]u8 = undefined;
        Sha256.hash(raw, &digest, .{});
        try t.expectEqual(digest, verified.sha256);
    }
    raw[raw.len - 1] ^= 1;
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = name, .data = raw });
    try t.expectError(error.SnapshotPayloadChecksumMismatch, dir.verifyPublishedTransfer(a, id, receipt, Check{}));
    try t.expectError(error.SnapshotPayloadChecksumMismatch, dir.readDirectoryTransfer(a, receipt));
    const plain = try dir.publishBytes(a, .{ .index = 38, .term = 5 }, "body without witness");
    try t.expectError(error.InvalidSnapshot, dir.verifyPublishedTransfer(a, plain.identity, null, Check{}));
    try t.expectError(error.InvalidSnapshot, dir.readDirectoryTransfer(a, plain));
}

test "managed consensus snapshot return checks the publication again after the last authenticated read" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "keys", a);
    defer a.free(path);
    const dir: Directory = .{
        .io = io,
        .path = std.fs.path.dirname(path).?,
        .keyring = .{ .owner = "consensus/group-9/replica-1", .keyring_path = path },
    };
    const image: @import("../../replication/return_image.zig").Image = .{ .bytes = "payload", .manifest = "witness" };
    const receipt = try dir.publish(a, .{ .index = 21, .term = 4 }, image);
    const file = try pathAlloc(a, dir.path, 21, 4);
    defer a.free(file);
    // Rename identical ciphertext over the path while the old descriptor is
    // still readable. Both copies authenticate and have the same receipt.
    const ciphertext = try std.Io.Dir.cwd().readFileAlloc(io, file, a, .limited(1 << 20));
    defer a.free(ciphertext);
    try tmp.dir.writeFile(io, .{ .sub_path = "identical", .data = ciphertext });
    const Check = struct {
        root: std.Io.Dir,
        dest: ?[]const u8,

        pub fn verifyReturnCheckpoint(self: @This(), _: u64, _: u64, _: [32]u8, _: u64, _: u64, _: u64, _: []const u8, reader: *std.Io.Reader, expected_receipts: [32]u8) !void {
            try std.testing.expectEqual(@as([32]u8, @splat(8)), expected_receipts);
            var bytes: [7]u8 = undefined;
            try reader.readSliceAll(&bytes);
            try std.testing.expectEqualStrings("payload", &bytes);
            if (self.dest) |dest| try std.Io.Dir.rename(self.root, "identical", .cwd(), dest, std.testing.io);
        }
    };
    try std.testing.expectError(error.SourceFileChanged, dir.verifyReturnCheckpoint(a, receipt, 9, 19, @splat(7), Check{ .root = tmp.dir, .dest = file }, @splat(8)));
    try dir.verifyReturnCheckpoint(a, receipt, 9, 19, @splat(7), Check{ .root = tmp.dir, .dest = null }, @splat(8));
}

test "managed consensus snapshot preserves logical receipts and authenticates retained ciphertext copies" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},{"id":"b","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "wrong", .data =
        \\{"active":"a","keys":[{"id":"a","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "keys", a);
    defer a.free(path);
    const wrong_path = try tmp.dir.realPathFileAlloc(io, "wrong", a);
    defer a.free(wrong_path);
    const keys: Keyring = .{ .owner = "consensus/group-9/replica-1", .keyring_path = path };
    const wrong_owner: Keyring = .{ .owner = "consensus/group-9/replica-2", .keyring_path = path };
    const wrong_key: Keyring = .{ .owner = keys.owner, .keyring_path = wrong_path };
    const root = std.fs.path.dirname(path).?;
    const managed = try std.fs.path.join(a, &.{ root, "managed" });
    defer a.free(managed);
    const clear = try std.fs.path.join(a, &.{ root, "clear" });
    defer a.free(clear);
    const retained = try std.fs.path.join(a, &.{ root, "node-retained" });
    defer a.free(retained);
    const marker = "a-private-snapshot-row|";
    const data = try a.alloc(u8, 7500 * marker.len);
    defer a.free(data);
    for (0..7500) |i| @memcpy(data[i * marker.len ..][0..marker.len], marker);
    const source = struct {
        bytes: []const u8,
        pub fn len(self: @This()) u64 {
            return self.bytes.len;
        }
        pub fn applicationManifest(_: @This()) []const u8 {
            return "schema-private-commitment";
        }
        pub fn writeTo(self: @This(), writer: *std.Io.Writer) !void {
            try writer.writeAll(self.bytes[0..7]);
            try writer.flush();
            try writer.writeAll(self.bytes[7..]);
        }
    }{ .bytes = data };
    const receipt = try writeArtifact(a, io, managed, 21, 4, source, keys);
    try std.testing.expectEqualDeep(try writeArtifact(a, io, clear, 21, 4, source, null), receipt);
    const file_path = try pathAlloc(a, managed, 21, 4);
    defer a.free(file_path);
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, file_path, a, .limited(1 << 20));
    defer a.free(raw);
    try std.testing.expect(std.mem.indexOf(u8, raw, "a-private-snapshot-row|") == null);
    try std.testing.expect(std.mem.indexOf(u8, raw, source.applicationManifest()) == null);
    try std.testing.expect(std.mem.indexOf(u8, raw, &receipt.manifest_digest) == null);
    try std.testing.expect(std.mem.indexOf(u8, raw, &receipt.digest) == null);
    // Losing authority on a retry cannot erase an earlier durable image.
    var retry_keys = keys;
    retry_keys.wrapping_key_id = "b";
    const retry = try stageArtifact(a, io, managed, 21, 4, source, retry_keys);
    try std.testing.expect(!retry.installed);
    try std.testing.expectEqualDeep(receipt, retry.receipt);
    try std.testing.expectEqualStrings("a", retry.envelope.?.descriptor().key_reference);
    const pending = try stageArtifact(a, io, managed, 22, 4, source, retry_keys);
    try std.testing.expect(pending.installed);
    try std.testing.expectEqualStrings("b", pending.envelope.?.descriptor().key_reference);
    // Model a canceled storage lane even on platforms whose unlink runs
    // synchronously. Rollback must preserve cancellation for its caller.
    const Canceled = struct {
        threadlocal var protection: std.Io.CancelProtection = .unblocked;
        fn swap(_: ?*anyopaque, next: std.Io.CancelProtection) std.Io.CancelProtection {
            const prior = protection;
            protection = next;
            return prior;
        }
        fn unlink(userdata: ?*anyopaque, dir: std.Io.Dir, name: []const u8) std.Io.Dir.DeleteFileError!void {
            if (protection == .unblocked) return error.Canceled;
            return std.testing.io.vtable.dirDeleteFile(userdata, dir, name);
        }
    };
    var vtable = io.vtable.*;
    vtable.swapCancelProtection = Canceled.swap;
    vtable.dirDeleteFile = Canceled.unlink;
    const canceled: std.Io = .{ .userdata = io.userdata, .vtable = &vtable };
    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    retry.discard(failing.allocator(), canceled, managed);
    pending.discard(failing.allocator(), canceled, managed);
    try std.testing.expectEqual(std.Io.CancelProtection.unblocked, Canceled.protection);
    const scratch = try std.fs.path.join(a, &.{ root, "transfer" });
    defer a.free(scratch);
    try tmp.dir.createDir(io, "transfer", .fromMode(0o700));
    try tmp.dir.writeFile(io, .{ .sub_path = "transfer/primary.afe", .data = raw });
    snapshot_files.discardScratch(canceled, scratch);
    try std.testing.expectEqual(std.Io.CancelProtection.unblocked, Canceled.protection);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "transfer", .{}));
    try std.testing.expectEqualDeep(receipt, try validateReceipt(a, io, managed, 21, 4, keys));
    const canceled_path = try pathAlloc(a, managed, 22, 4);
    defer a.free(canceled_path);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(io, canceled_path, .{}));
    try std.testing.expectError(error.SnapshotPayloadIdentityConflict, writeBytes(a, io, managed, 21, 4, "different-cut", keys));
    try std.testing.expectError(error.UnsupportedSnapshotPayloadVersion, readPayload(a, io, managed, 21, 4, null));
    try std.testing.expectError(error.CorruptInput, validateReceipt(a, io, managed, 21, 4, wrong_owner));
    try std.testing.expectError(error.CorruptInput, validateReceipt(a, io, managed, 21, 4, wrong_key));
    const decoded = try readPayload(a, io, managed, 21, 4, keys);
    defer a.free(decoded);
    try std.testing.expectEqualSlices(u8, source.bytes, decoded);
    const app = try readApplicationManifestWithKeyring(a, io, managed, 21, 4, keys);
    defer a.free(app);
    try std.testing.expectEqualStrings(source.applicationManifest(), app);
    const empty = try writeBytes(a, io, managed, 22, 4, "", keys);
    // A late rollback from the canceled operation must leave the retry's
    // new generation intact, even at the same logical index and term.
    pending.discard(failing.allocator(), canceled, managed);
    try std.testing.expectEqual(std.Io.CancelProtection.unblocked, Canceled.protection);
    try std.testing.expectEqualDeep(empty, try validateReceipt(a, io, managed, 22, 4, keys));

    const ref: [32]u8 = @splat(0xab);
    var target = try RetentionTarget.init(a, io, retained, ref);
    defer target.deinit();
    if (@import("builtin").os.tag != .windows) {
        // Even a valid protected body may not stand in for a retained name.
        // A failed release must leave the reference and donor unchanged.
        try std.Io.Dir.cwd().symLink(io, file_path, target.path, .{});
        try std.testing.expectError(error.InvalidSnapshotRetention, openRetainedWithKeyring(a, io, retained, ref, receipt.identity, keys));
        try std.testing.expectError(error.InvalidSnapshotRetention, releaseReferenceWithKeyring(a, io, retained, ref, receipt.identity, null, keys));
        try std.testing.expectError(error.InvalidSnapshotRetention, target.pinWithKeyring(managed, receipt, .automatic, keys));
        try std.Io.Dir.cwd().deleteFile(io, target.path);
        try std.testing.expectEqualDeep(receipt, try validateReceipt(a, io, managed, 21, 4, keys));
    }
    try target.pinWithKeyring(managed, receipt, .copy, keys);
    try std.testing.expectError(error.UnverifiedSnapshotDependency, target.dependency());
    const file = try std.Io.Dir.cwd().openFile(io, file_path, .{ .mode = .read_write });
    defer file.close(io);
    const last = raw.len - 1;
    try file.writePositionalAll(io, &.{raw[last] ^ 1}, last);
    try std.testing.expectError(error.AuthenticationFailed, validateReceipt(a, io, managed, 21, 4, keys));
    try std.testing.expectError(error.SnapshotPayloadChecksumMismatch, target.finish(a));
    try std.testing.expectError(error.UnverifiedSnapshotDependency, target.dependency());
    try file.writePositionalAll(io, raw[last..], last);
    try file.writePositionalAll(io, &.{raw[84] ^ 1}, 84);
    try std.testing.expectError(error.AuthenticationFailed, validateReceipt(a, io, managed, 21, 4, keys));
    try file.writePositionalAll(io, raw[84..85], 84);
    try std.Io.Dir.cwd().deleteFile(io, file_path);
    var captured = try target.finish(a);
    defer captured.deinit(a);
    try std.testing.expectEqualDeep(retry.envelope.?.descriptor(), (try target.dependency()).?);
    try std.testing.expectEqualSlices(u8, source.applicationManifest(), captured.application_manifest);
    const retained_raw = try std.Io.Dir.cwd().readFileAlloc(io, target.path, a, .limited(1 << 20));
    defer a.free(retained_raw);
    try std.testing.expectEqualSlices(u8, raw, retained_raw);
    try requireManagedDirectory(io, retained, true);
    // Valid encrypted bytes cannot turn an unowned name into a retained reference.
    for ([_]u8{ 'A', '0' }) |digit| {
        const digits: [64]u8 = @splat(digit);
        const alias = try std.fmt.allocPrint(a, "{s}/{s}.snap", .{ target.directory, &digits });
        defer a.free(alias);
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = alias, .data = raw });
        try std.testing.expectError(error.UnsupportedSnapshotFormat, requireManagedDirectory(io, retained, true));
        try std.Io.Dir.cwd().deleteFile(io, alias);
    }
    const expected: CapturedPayload = .{ .payload_len = receipt.payload_len, .digest = receipt.digest };
    var reader = try openRetainedWithKeyring(a, io, retained, ref, receipt.identity, keys);
    defer reader.deinit();
    try std.testing.expectError(error.UnverifiedSnapshotDependency, reader.dependency());
    try std.testing.expectError(error.CorruptInput, releaseReferenceWithKeyring(a, io, retained, ref, receipt.identity, expected, wrong_owner));
    try releaseReferenceWithKeyring(a, io, retained, ref, receipt.identity, expected, keys);
    try releaseReferenceWithKeyring(a, io, retained, ref, receipt.identity, expected, keys);
    const stream = try reader.openManagedBody(a, captured, .{});
    defer stream.deinit();
    try std.testing.expectEqualDeep(retry.envelope.?.descriptor(), (try reader.dependency()).?);
    try std.testing.expectError(error.SnapshotPayloadSizeMismatch, stream.finish());
    const streamed = try a.alloc(u8, source.bytes.len);
    defer a.free(streamed);
    try stream.interface.readSliceAll(streamed);
    try stream.finish();
    try std.testing.expectEqualSlices(u8, source.bytes, streamed);
    var restored = try reader.read(a);
    defer restored.deinit(a);
    try std.testing.expectEqualDeep(captured, restored);
    try std.testing.expectEqualDeep(retry.envelope.?.descriptor(), (try reader.dependency()).?);
}
