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

//! Portable, authenticated data-apply snapshots. Only trusted replica
//! configuration selects the wrapping authority. Unlike the underlying
//! directory keys, this scope can be shared by replicas of the same group.
const std = @import("std");
const snapshot_files = @import("../../storage/snapshot_files.zig");
const Backend = @import("../../storage/replica_protection.zig").Backend;
const local = @import("antfly_local_sources");
const record = local.common_secret_record;
const codec = local.storage_encrypted_backup;
const Allocator = std.mem.Allocator;
const native_snapshot = @import("../../raft/storage/native_snapshot.zig");
const shard_state = @import("shard_state_store.zig");
const protocol = @import("../../common/data_raft_protocol.zig");
const row_log = @import("../managed_row_log.zig");
const payload_store = @import("../../raft/storage/snapshot_payload_store.zig");
const payload_limit = payload_store.max_payload_bytes;
const witness_limit = @import("raft_engine").runtime.storage_iface.SnapshotArtifact.max_application_manifest_bytes;
pub const transfer_magic = "AFCOV1\x00\x00";
const transfer_header_len = transfer_magic.len + @sizeOf(u32);

pub fn isCohortTransfer(bytes: []const u8) bool {
    return std.mem.startsWith(u8, bytes, transfer_magic);
}

pub const CohortCut = struct {
    group: u64,
    term: u64,
    index: u64,
    donor: u64,
    cohort: [32]u8,
};

pub const CohortFile = struct {
    bytes: u64,
    sha256: [32]u8,

    /// Hash a staged inode using bounded memory. Publication must use the
    /// same immutable staged bytes.
    pub fn measure(io: std.Io, path: []const u8) !CohortFile {
        const file = try open(io, path);
        defer file.close(io);
        return measureFile(io, file, null);
    }

    fn open(io: std.Io, path: []const u8) !std.Io.File {
        return std.Io.Dir.cwd().openFile(io, path, .{ .follow_symlinks = false, .allow_directory = false });
    }

    pub fn requireFile(self: CohortFile, io: std.Io, file: std.Io.File) !void {
        if (!std.meta.eql(self, try measureFile(io, file, self.bytes))) return error.InvalidSnapshot;
    }

    fn measureFile(io: std.Io, file: std.Io.File, expected_bytes: ?u64) !CohortFile {
        const before = try file.stat(io);
        if (before.kind != .file or before.size == 0) return error.InvalidSnapshot;
        if (before.size > payload_limit) return error.SnapshotPayloadTooLarge;
        if (expected_bytes) |expected| {
            if (before.size != expected) return error.InvalidSnapshot;
        }
        var digest = std.crypto.hash.sha2.Sha256.init(.{});
        var scratch: [64 * 1024]u8 = undefined;
        var offset: u64 = 0;
        while (offset < before.size) {
            const bytes = scratch[0..@min(scratch.len, before.size - offset)];
            if (try file.readPositionalAll(io, bytes, offset) != bytes.len) return error.SourceFileChanged;
            digest.update(bytes);
            offset += bytes.len;
        }
        const after = try file.stat(io);
        if (before.size != after.size or !std.meta.eql(before.mtime, after.mtime) or !std.meta.eql(before.ctime, after.ctime))
            return error.SourceFileChanged;
        return .{ .bytes = before.size, .sha256 = digest.finalResult() };
    }

    fn stage(self: CohortFile, io: std.Io, input: *std.Io.Reader, path: []const u8) !std.Io.File {
        const file = try std.Io.Dir.cwd().createFile(io, path, .{ .read = true, .exclusive = true, .permissions = .fromMode(0o600) });
        errdefer {
            file.close(io);
            snapshot_files.discardFile(io, .cwd(), path);
        }
        var digest = std.crypto.hash.sha2.Sha256.init(.{});
        var scratch: [64 * 1024]u8 = undefined;
        var offset: u64 = 0;
        while (offset < self.bytes) {
            const bytes = scratch[0..@min(scratch.len, self.bytes - offset)];
            try input.readSliceAll(bytes);
            digest.update(bytes);
            try file.writePositionalAll(io, bytes, offset);
            offset += bytes.len;
        }
        if (!std.mem.eql(u8, &self.sha256, &digest.finalResult())) return error.InvalidSnapshot;
        try file.sync(io);
        return file;
    }
};

/// Redacted committed-entry evidence retained for recovery after WAL trim.
/// The ordered position remains the receipt stored by the Lite primary.
pub const CohortPrimaryEvidence = struct {
    position: local.storage_db_types.OrderedApplyReceipt,
    command_digest: [32]u8,
    conditional_outcome: ?local.storage_managed_operation.Outcome,
};

pub const CohortActivation = struct {
    index: u64,
    term: u64,
    protocol: row_log.Activation.Protocol,
    proof_sha256: [32]u8,

    pub fn identify(index: u64, term: u64, kind: row_log.Activation.Protocol, encoded: []const u8) CohortActivation {
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(encoded, &digest, .{});
        return .{ .index = index, .term = term, .protocol = kind, .proof_sha256 = digest };
    }
};

/// Bind each committed position to the complete hybrid activation in the
/// projection. Two different challenges can be signed during the same term.
pub const CohortDecoderState = struct {
    initial: ?CohortActivation = null,
    operation: ?CohortActivation = null,
    no_match: ?CohortActivation = null,

    pub fn validate(self: CohortDecoderState, cut: ?CohortCut) !void {
        const initial = self.initial orelse {
            if (self.operation != null or self.no_match != null)
                return error.InvalidSnapshot;
            return;
        };
        if (initial.protocol != .protected_wal) return error.InvalidSnapshot;
        if (self.no_match != null and self.operation == null) return error.InvalidSnapshot;
        var index: u64 = 0;
        var term: u64 = 1;
        for ([_]?CohortActivation{ initial, self.operation, self.no_match }, [_]row_log.Activation.Protocol{ initial.protocol, .operation_wal, .no_match_wal }) |activation, expected| {
            const proof = activation orelse continue;
            if (proof.protocol != expected or proof.index <= index or proof.term < term or std.mem.allEqual(u8, &proof.proof_sha256, 0))
                return error.InvalidSnapshot;
            if (cut) |bound| {
                if (proof.index > bound.index or proof.term > bound.term or (proof.index == bound.index and proof.term != bound.term))
                    return error.InvalidSnapshot;
            }
            index = proof.index;
            term = proof.term;
        }
    }
};

pub const CohortManifest = struct {
    version: u8 = 1,
    cut: CohortCut,
    primary_receipt: ?CohortPrimaryEvidence,
    decoder: CohortDecoderState,
    projection: CohortFile,
    primary: CohortFile,

    fn validate(self: CohortManifest) !void {
        if (self.version != 1 or self.cut.group == 0 or self.cut.term == 0 or self.cut.index == 0 or self.cut.donor == 0 or
            std.mem.allEqual(u8, &self.cut.cohort, 0) or self.projection.bytes == 0 or self.primary.bytes == 0 or
            self.projection.bytes > payload_limit or self.primary.bytes > payload_limit - self.projection.bytes)
            return error.InvalidSnapshot;
        if (self.primary_receipt) |receipt| {
            const position = receipt.position;
            if (position.term == 0 or position.index == 0 or position.term > self.cut.term or position.index > self.cut.index or
                (position.index == self.cut.index and position.term != self.cut.term))
                return error.InvalidSnapshot;
        }
        try self.decoder.validate(self.cut);
    }

    fn requireFiles(self: CohortManifest, io: std.Io, projection: std.Io.File, primary: std.Io.File) !void {
        try self.projection.requireFile(io, projection);
        try self.primary.requireFile(io, primary);
    }

    fn stagePayload(self: CohortManifest, io: std.Io, input: *std.Io.Reader, projection_path: []const u8, primary_path: []const u8) !VerifiedCohortFiles {
        const projection = try self.projection.stage(io, input, projection_path);
        errdefer {
            projection.close(io);
            snapshot_files.discardFile(io, .cwd(), projection_path);
        }
        const primary = try self.primary.stage(io, input, primary_path);
        errdefer {
            primary.close(io);
            snapshot_files.discardFile(io, .cwd(), primary_path);
        }
        const trailing: ?u8 = input.peekByte() catch |err| switch (err) {
            error.EndOfStream => null,
            else => return err,
        };
        if (trailing != null) return error.InvalidSnapshot;
        return .{ .manifest = self, .projection = projection, .primary = primary };
    }
};

/// Owns the exact inodes authenticated against the manifest. Keep the
/// staging directory private and consume the handles without reopening paths.
pub const VerifiedCohortFiles = struct {
    manifest: CohortManifest,
    projection: std.Io.File,
    primary: std.Io.File,

    /// The outer Raft artifact carries the sealed application manifest.
    /// Its body is the projection ciphertext followed by the Lite image.
    pub fn writePayload(self: VerifiedCohortFiles, io: std.Io, output: *std.Io.Writer) !void {
        try self.writePayloadWithContext(io, output, .{});
    }

    fn writePayloadWithContext(self: VerifiedCohortFiles, io: std.Io, output: *std.Io.Writer, context: local.api_operation.RequestContext) !void {
        var scratch: [64 * 1024]u8 = undefined;
        for ([_]std.Io.File{ self.projection, self.primary }, [_]CohortFile{ self.manifest.projection, self.manifest.primary }) |file, expected| {
            var offset: u64 = 0;
            while (offset < expected.bytes) {
                try context.ensureActive();
                const bytes = scratch[0..@min(scratch.len, expected.bytes - offset)];
                if (try file.readPositionalAll(io, bytes, offset) != bytes.len) return error.SourceFileChanged;
                try output.writeAll(bytes);
                offset += bytes.len;
            }
        }
    }

    pub fn deinit(self: *VerifiedCohortFiles, io: std.Io) void {
        self.primary.close(io);
        self.projection.close(io);
        self.* = undefined;
    }
};

/// Borrowed source for the Raft artifact writer. The caller keeps the file
/// handles and sealed application manifest alive until publication returns.
pub const CohortPayload = struct {
    io: std.Io,
    files: VerifiedCohortFiles,
    sealed_manifest: []const u8,

    pub fn len(self: CohortPayload) u64 {
        const manifest = self.files.manifest;
        return manifest.projection.bytes + manifest.primary.bytes;
    }

    pub fn applicationManifest(self: CohortPayload) []const u8 {
        return self.sealed_manifest;
    }

    pub fn writeTo(self: CohortPayload, output: *std.Io.Writer) !void {
        try self.files.writePayload(self.io, output);
    }

    pub fn transferBytes(self: CohortPayload) !u64 {
        if (self.sealed_manifest.len == 0 or self.sealed_manifest.len > witness_limit) return error.InvalidSnapshot;
        const total = transfer_header_len + self.sealed_manifest.len + self.len();
        if (total > payload_limit) return error.SnapshotPayloadTooLarge;
        return total;
    }

    /// The peer artifact carries its sealed application manifest in-band.
    /// The local retained artifact stores that manifest in its own envelope.
    pub fn writeTransfer(self: CohortPayload, output: *std.Io.Writer, context: local.api_operation.RequestContext) !void {
        _ = try self.transferBytes();
        try context.ensureActive();
        try output.writeAll(transfer_magic);
        try output.writeInt(u32, @intCast(self.sealed_manifest.len), .big);
        try output.writeAll(self.sealed_manifest);
        try self.files.writePayloadWithContext(self.io, output, context);
    }
};

pub const StagedCohortTransfer = struct {
    files: VerifiedCohortFiles,
    sealed_manifest: []u8,

    pub fn deinit(self: *StagedCohortTransfer, a: Allocator, io: std.Io) void {
        self.files.deinit(io);
        a.free(self.sealed_manifest);
        self.* = undefined;
    }
};

/// The replica's durable retention record and the consumer's independent
/// expected reference/term. The application authority supplies group and cut.
pub const RetainedEvidence = struct {
    expected_reference: [32]u8,
    expected_term: u64,
    retained: payload_store.RetainedSnapshot,

    pub fn requirePayload(self: RetainedEvidence, index: u64, encoded: []const u8) !void {
        const item = self.retained;
        if (index == 0 or self.expected_term == 0 or item.identity.index != index or item.identity.term != self.expected_term or
            std.mem.allEqual(u8, &self.expected_reference, 0) or !std.mem.eql(u8, &item.reference, &self.expected_reference) or
            item.payload_len != encoded.len or encoded.len > payload_limit or item.application_manifest.len > witness_limit)
            return error.InvalidSnapshotRetention;
        var hash = payload_store.logicalHasher(index, self.expected_term, item.payload_len, item.application_manifest);
        hash.update(encoded);
        if (!std.mem.eql(u8, &hash.finalResult(), &item.digest)) return error.InvalidSnapshotRetention;
    }
};

const CheckpointCiphers = struct {
    envelope_cipher: []const u8,
    manifest_cipher: []const u8,
    runs: u64,
    aes256_gcm_runs: u64 = 0,
};

/// Every dependency in a retained inventory must be recoverable under the
/// same mounted keyring generations. Secret projections may be symlinks.
pub const KeyringPin = struct {
    path: []const u8,
    stat: std.Io.File.Stat,

    pub fn capture(io: std.Io, path: []const u8) !KeyringPin {
        return .{ .path = path, .stat = try local.common_backup_files.keyringStat(io, path) };
    }

    pub fn check(self: KeyringPin, io: std.Io) !void {
        try local.common_backup_files.verifySourcePath(io, self.path, self.stat);
    }
};

/// Bind the outer journal and any nested transfer to one set of mounted
/// keyring generations. A transfer may finish before WAL replay or staging
/// does. Recheck every dependency at publication and before reporting it.
pub const RetainedCheckpoint = struct {
    const Pin = KeyringPin;
    pub const Transfer = struct { keyring: []const u8, scope: [16]u8 };
    pub const Options = struct {
        journal: ?[]const u8 = null,
        replacement: ?[]const u8 = null,
        transfer: ?Transfer = null,
    };

    alloc: Allocator,
    io: std.Io,
    backend: Backend,
    published: ?Pin,
    predecessor: ?Pin = null,
    transfer: ?struct { pin: Pin, scope: [16]u8 } = null,
    keys: ?TransferKeys = null,

    pub fn begin(a: Allocator, io: std.Io, backend: Backend, options: Options) !RetainedCheckpoint {
        switch (backend) {
            .raft => if (options.journal == null) return error.InvalidConfiguration,
            .quepaxa => if (options.replacement != null or (options.journal == null and options.transfer == null)) return error.InvalidConfiguration,
        }
        return pinKeys(a, io, backend, options);
    }

    /// Only a protected Raft directory may have a sealed portable image in
    /// a clear local envelope. This path cannot rewrap or audit a projection.
    pub fn beginRaftTransfer(a: Allocator, io: std.Io, transfer: Transfer) !RetainedCheckpoint {
        return pinKeys(a, io, .raft, .{ .transfer = transfer });
    }

    fn pinKeys(a: Allocator, io: std.Io, backend: Backend, options: Options) !RetainedCheckpoint {
        const destination = options.replacement orelse options.journal;
        var result: RetainedCheckpoint = .{
            .alloc = a,
            .io = io,
            .backend = backend,
            .published = if (destination) |path| try Pin.capture(io, path) else null,
        };
        if (options.replacement != null) {
            // A retry authenticates the installed snapshot with the successor
            // alone. An actual rewrap must also prove the predecessor pin.
            result.predecessor = Pin.capture(io, options.journal.?) catch |err| switch (err) {
                error.Unavailable => null,
            };
        }
        if (options.transfer) |settings| {
            if (std.mem.allEqual(u8, &settings.scope, 0)) return error.InvalidConfiguration;
            result.transfer = .{ .pin = try Pin.capture(io, settings.keyring), .scope = settings.scope };
        }
        return result;
    }

    pub fn deinit(self: *RetainedCheckpoint) void {
        if (self.keys) |keys| keys.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn verifyTransfer(self: *RetainedCheckpoint, group: u64, index: u64, term: u64, reader: *std.Io.Reader, witness: []const u8, max_bytes: u64) !void {
        const check: ReturnCheck = if (self.backend == .raft and self.published == null) .directory else .inventory;
        return self.verifyRetained(check, group, index, term, reader, witness, max_bytes);
    }

    /// The QuePaxa image for a protected return must also be eligible for
    /// translation into a fresh Raft origin. Generic key audits can inspect
    /// managed checkpoints that never activated the handoff protocol.
    pub fn verifyReturnSource(self: *RetainedCheckpoint, group: u64, index: u64, term: u64, reader: *std.Io.Reader, witness: []const u8, max_bytes: u64) !void {
        if (self.backend != .quepaxa) return error.InvalidConfiguration;
        return self.verifyRetained(.source, group, index, term, reader, witness, max_bytes);
    }

    fn verifyRetained(self: *RetainedCheckpoint, check: ReturnCheck, group: u64, index: u64, term: u64, reader: *std.Io.Reader, witness: []const u8, max_bytes: u64) !void {
        const transfer = self.transfer orelse return error.InvalidConfiguration;
        if (self.keys != null) return error.InvalidSnapshot;
        var ring: local.common_secret_keyring.Keyring = .{ .alloc = self.alloc, .io = self.io, .path = transfer.pin.path };
        const authority: Authority = .{ .scope = transfer.scope, .provider = ring.provider() };
        const keys = try authority.verifyBackendTransferKeys(self.backend, self.alloc, self.io, group, index, term, reader, witness, max_bytes, check);
        errdefer keys.deinit(self.alloc);
        if (self.backend == .quepaxa and (keys.witness == null or keys.primary == null))
            return error.InvalidApplicationSnapshot;
        try transfer.pin.check(self.io);
        self.keys = keys;
    }

    /// This receipt describes the immutable imported rows. Raft receipts
    /// appended after the cut can differ between checkpoints of a live group.
    pub fn nativeReturn(self: *const RetainedCheckpoint) ?NativeReturnReport {
        const keys = self.keys orelse return null;
        return keys.native_return;
    }

    /// Borrow the verified dependencies until deinit. Even a journal without
    /// a nested transfer must still match the verified generation at handoff.
    pub fn report(self: *const RetainedCheckpoint, rewrapped: bool) !?TransferReport {
        try self.requireStable(rewrapped);
        const keys = self.keys orelse return null;
        return .{
            .index = keys.index,
            .transfer_scope = std.fmt.bytesToHex(self.transfer.?.scope, .lower),
            .transfer_ciphers = keys.ciphers,
            .transfer_dependencies = keys.descriptors(),
            .transfer_materialization = std.fmt.bytesToHex(keys.materialization, .lower),
            .payload_key_id = keys.payload.key_id,
            .witness_key_id = if (keys.witness) |dep| dep.key_id else null,
            .primary_key_id = if (keys.primary) |dep| dep.key_id else null,
            .frozen_key_id = if (keys.frozen) |dep| dep.key_id else null,
        };
    }

    pub fn requireStable(self: *const RetainedCheckpoint, rewrapped: bool) !void {
        if (self.transfer) |transfer| {
            if (self.keys == null) return error.InvalidSnapshot;
            try transfer.pin.check(self.io);
        }
        if (rewrapped) {
            const predecessor = self.predecessor orelse return error.SourceFileChanged;
            try predecessor.check(self.io);
        }
        if (self.published) |pin| try pin.check(self.io);
    }
};

pub const TransferCiphers = struct {
    payload: struct { envelope_cipher: []const u8, cipher: []const u8 },
    witness: ?[]const u8 = null,
    primary: ?CheckpointCiphers = null,
    frozen: ?CheckpointCiphers = null,
};

/// The nested checkpoint has one dependency format for both consensus
/// engines. Raft also exposes these fields on its outer snapshot report.
pub const TransferReport = struct {
    index: u64,
    transfer_scope: [32]u8,
    transfer_ciphers: TransferCiphers,
    transfer_dependencies: TransferKeys.Dependencies,
    transfer_materialization: [32]u8,
    payload_key_id: []const u8,
    witness_key_id: ?[]const u8,
    primary_key_id: ?[]const u8,
    frozen_key_id: ?[]const u8,
};

pub const NativeReturnReport = struct {
    plan_sha256: [64]u8,
    cut: u64,
    receipt_set_sha256: [64]u8,
    receipt_count: u64,
};

/// A return translates between two exact backend-specific encodings.
pub fn requireReturnProtocol(backend: Backend, version: u16) !void {
    const required = switch (backend) {
        .quepaxa => protocol.quepaxa_portable_native_snapshot_protocol_version,
        .raft => protocol.raft_portable_native_snapshot_protocol_version,
    };
    if (version != required) return error.UnsupportedSnapshotFormat;
}

/// The durable marker can advance to the mounted statement floor after
/// portable transfer activation. It is not a peer decoder advertisement.
fn isDirectoryMarker(backend: Backend, version: u16) bool {
    return switch (backend) {
        .raft => protocol.isRaftDirectoryMarker(version),
        .quepaxa => protocol.isQuePaxaDirectoryMarker(version),
    };
}

fn requireDirectoryProtocol(backend: Backend, version: u16) !void {
    if (!isDirectoryMarker(backend, version)) return error.UnsupportedSnapshotFormat;
}

const ReturnCheck = union(enum) {
    inventory,
    directory,
    source,
    target: Authority.ReturnBinding,
};

const ReturnInspection = struct {
    requirement: @import("raft_return_receipts.zig").NativeRequirement,
    report: NativeReturnReport,
};

const TransferKeys = struct {
    index: u64,
    native_return: ?NativeReturnReport = null,
    ciphers: TransferCiphers,
    materialization: [16]u8,
    payload: record.KeyDependency,
    witness: ?record.KeyDependency = null,
    primary: ?record.KeyDependency = null,
    frozen: ?record.KeyDependency = null,

    const Descriptor = record.KeyDependency.Descriptor;
    const Dependencies = struct {
        payload: Descriptor,
        witness: ?Descriptor,
        primary: ?Descriptor,
        frozen: ?Descriptor,
    };

    pub fn descriptors(self: TransferKeys) Dependencies {
        return .{
            .payload = self.payload.describe(.raft_transfer_payload),
            .witness = if (self.witness) |dep| dep.describe(.raft_transfer_witness) else null,
            .primary = if (self.primary) |dep| dep.describe(.raft_transfer_primary) else null,
            .frozen = if (self.frozen) |dep| dep.describe(.raft_transfer_frozen) else null,
        };
    }

    pub fn deinit(self: TransferKeys, a: Allocator) void {
        self.payload.free(a);
        if (self.witness) |dep| dep.free(a);
        if (self.primary) |dep| dep.free(a);
        if (self.frozen) |dep| dep.free(a);
    }
};

pub const Authority = struct {
    scope: [16]u8,
    provider: record.KeyProvider,

    pub fn cohortPrimaryIdentity(self: Authority, cut: CohortCut, key: []u8) !record.Identity {
        var short: [96]u8 = undefined;
        const owner = try self.name(&short, cut.group, cut.index);
        return .{
            .scope = "antfly/data-raft/cohort-primary/v1",
            .key = try std.fmt.bufPrint(key, "{s}/term-{d}/donor-{d}/{x}", .{ owner, cut.term, cut.donor, &cut.cohort }),
            .revision = 1,
        };
    }

    pub fn cohortProjectionIdentity(self: Authority, cut: CohortCut, key: []u8) !record.Identity {
        return payloadIdentity(try self.name(key, cut.group, cut.index));
    }

    fn cohortManifestIdentity(self: Authority, cut: CohortCut, key: []u8) !record.Identity {
        var short: [96]u8 = undefined;
        const owner = try self.name(&short, cut.group, cut.index);
        return .{
            .scope = "antfly/data-raft/cohort-checkpoint/v1",
            .key = try std.fmt.bufPrint(key, "{s}/term-{d}/donor-{d}", .{ owner, cut.term, cut.donor }),
            .revision = 1,
        };
    }

    pub fn sealCohortManifest(self: Authority, a: Allocator, io: std.Io, manifest: CohortManifest) ![]u8 {
        try manifest.validate();
        const encoded = try std.json.Stringify.valueAlloc(a, manifest, .{});
        defer a.free(encoded);
        var key: [160]u8 = undefined;
        const sealed = try record.seal(a, io, self.provider, try self.cohortManifestIdentity(manifest.cut, &key), encoded);
        errdefer a.free(sealed);
        if (sealed.len > witness_limit) return error.SnapshotPayloadTooLarge;
        return sealed;
    }

    pub fn openCohortManifest(self: Authority, a: Allocator, expected: CohortCut, encrypted: []const u8) !CohortManifest {
        if (encrypted.len > witness_limit) return error.SnapshotPayloadTooLarge;
        var key: [160]u8 = undefined;
        var bytes = try record.open(a, self.provider, try self.cohortManifestIdentity(expected, &key), encrypted);
        defer bytes.deinit(a);
        const parsed = try std.json.parseFromSlice(CohortManifest, a, bytes.bytes, .{});
        defer parsed.deinit();
        try parsed.value.validate();
        if (!std.meta.eql(expected, parsed.value.cut)) return error.InvalidSnapshot;
        return parsed.value;
    }

    pub fn openCohortFiles(self: Authority, a: Allocator, io: std.Io, expected: CohortCut, encrypted: []const u8, projection_path: []const u8, primary_path: []const u8) !VerifiedCohortFiles {
        const manifest = try self.openCohortManifest(a, expected, encrypted);
        const projection = try CohortFile.open(io, projection_path);
        errdefer projection.close(io);
        const primary = try CohortFile.open(io, primary_path);
        errdefer primary.close(io);
        try manifest.requireFiles(io, projection, primary);
        return .{ .manifest = manifest, .projection = projection, .primary = primary };
    }

    /// Receive an exact, bounded artifact into caller-owned private staging.
    /// Verify each ciphertext as it is written and keep both open for import.
    pub fn stageCohortPayload(self: Authority, a: Allocator, io: std.Io, expected: CohortCut, encrypted: []const u8, input: *std.Io.Reader, projection_path: []const u8, primary_path: []const u8) !VerifiedCohortFiles {
        const manifest = try self.openCohortManifest(a, expected, encrypted);
        return manifest.stagePayload(io, input, projection_path, primary_path);
    }

    /// Stage the bounded peer artifact after authenticating its offer.
    /// Paths must be unused entries in the installer's private directory.
    pub fn stageCohortTransfer(self: Authority, a: Allocator, io: std.Io, expected: CohortCut, offered_bytes: u64, offered_manifest: [32]u8, input: *std.Io.Reader, projection_path: []const u8, primary_path: []const u8) !StagedCohortTransfer {
        if (offered_bytes <= transfer_header_len or offered_bytes > payload_limit) return error.InvalidSnapshotRetention;
        var header: [transfer_header_len]u8 = undefined;
        try input.readSliceAll(&header);
        if (!std.mem.eql(u8, header[0..transfer_magic.len], transfer_magic)) return error.InvalidSnapshot;
        const size = std.mem.readInt(u32, header[transfer_magic.len..], .big);
        if (size == 0 or size > witness_limit or size >= offered_bytes - transfer_header_len) return error.InvalidSnapshot;
        const sealed = try a.alloc(u8, size);
        errdefer a.free(sealed);
        try input.readSliceAll(sealed);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(sealed, &digest, .{});
        if (!std.mem.eql(u8, &offered_manifest, &digest)) return error.InvalidSnapshotRetention;
        const manifest = try self.openCohortManifest(a, expected, sealed);
        if (offered_bytes - transfer_header_len - size != manifest.projection.bytes + manifest.primary.bytes)
            return error.InvalidSnapshotRetention;
        return .{
            .files = try manifest.stagePayload(io, input, projection_path, primary_path),
            .sealed_manifest = sealed,
        };
    }

    /// Recover an independently selected Raft reference. Verify the outer
    /// retained stream's receipt before returning the staged inner files.
    pub fn stageRetainedCohort(self: Authority, a: Allocator, io: std.Io, expected: CohortCut, evidence: RetainedEvidence, retained: *payload_store.RetainedReader, context: local.api_operation.RequestContext, projection_path: []const u8, primary_path: []const u8) !VerifiedCohortFiles {
        const item = evidence.retained;
        if (expected.term != evidence.expected_term or item.identity.term != expected.term or item.identity.index != expected.index or
            std.mem.allEqual(u8, &evidence.expected_reference, 0) or !std.mem.eql(u8, &item.reference, &evidence.expected_reference))
            return error.InvalidSnapshotRetention;
        const manifest = try self.openCohortManifest(a, expected, item.application_manifest);
        if (item.payload_len != manifest.projection.bytes + manifest.primary.bytes) return error.InvalidSnapshotRetention;
        const body = try retained.openManagedBody(a, item, context);
        defer body.deinit();
        var staged = manifest.stagePayload(io, &body.interface, projection_path, primary_path) catch |err| {
            if (err == error.ReadFailed) try body.finish();
            return err;
        };
        errdefer {
            staged.deinit(io);
            snapshot_files.discardFile(io, .cwd(), primary_path);
            snapshot_files.discardFile(io, .cwd(), projection_path);
        }
        try body.finish();
        return staged;
    }

    pub fn restoreCohortProjection(self: Authority, a: Allocator, io: std.Io, group: u64, index: u64, file: std.Io.File, target: *local.storage_docstore.DocStore, metadata: []const local.storage_docstore.KVPair) !void {
        var file_buffer: [32 * 1024]u8 = undefined;
        var input = file.reader(io, &file_buffer);
        var name_buf: [96]u8 = undefined;
        var frames = try codec.Opener.initScoped(a, self.provider, &input.interface, payloadIdentity(try self.name(&name_buf, group, index)), payload_limit);
        defer frames.deinit(a);
        if (frames.manifest.bytes.len != 16) return error.InvalidGroupStateSnapshot;
        var projected: FrameInput = .{ .frames = &frames };
        try shard_state.stageCohortProjection(target, a, group, &projected, metadata);
    }

    fn name(self: Authority, buffer: []u8, group: u64, index: u64) ![]const u8 {
        if (group == 0 or std.mem.allEqual(u8, &self.scope, 0)) return error.InvalidManagedApplyIdentity;
        return std.fmt.bufPrint(buffer, "{x}/group-{d}/index-{d}", .{ &self.scope, group, index });
    }

    pub const PortableNativeScope = struct {
        primary: [128]u8,
        frozen: [128]u8,
    };

    pub fn transferNativeKeys(self: Authority, io: std.Io, group: u64, index: u64, has_frozen: bool, scope: *PortableNativeScope, backend: Backend) !native_snapshot.ManagedCutKeys {
        var cut_buffer: [96]u8 = undefined;
        const cut = try self.name(&cut_buffer, group, index);
        return .{
            .primary = .{ .io = io, .provider = self.provider, .owner = try std.fmt.bufPrint(&scope.primary, "{s}/native/{s}/primary", .{ @tagName(backend), cut }) },
            .frozen = if (has_frozen) .{ .io = io, .provider = self.provider, .owner = try std.fmt.bufPrint(&scope.frozen, "{s}/native/{s}/frozen", .{ @tagName(backend), cut }) } else null,
        };
    }

    pub fn start(self: Authority, a: Allocator, io: std.Io, group: u64, index: u64, out: *std.Io.Writer) !SealedWriter {
        var buffer: [96]u8 = undefined;
        const owner = try self.name(&buffer, group, index);
        var id: [16]u8 = undefined;
        try io.randomSecure(&id);
        return .{ .materialization = id, .stream = try codec.Sealer.initScoped(a, io, self.provider, payloadIdentity(owner), &id, out) };
    }

    pub const witness_scope = @import("../../replication/native_snapshot_delegate.zig").witness_scope;

    fn witnessIdentity(self: Authority, buf: []u8, group: u64, index: u64, id: [16]u8) !record.Identity {
        var short: [96]u8 = undefined;
        const owner = try self.name(&short, group, index);
        return .{ .scope = witness_scope, .key = try std.fmt.bufPrint(buf, "{s}/{x}", .{ owner, &id }), .revision = 1 };
    }

    fn openWitness(self: Authority, a: Allocator, group: u64, index: u64, materialization: [16]u8, encoded: []const u8) !record.SecretBytes {
        if (encoded.len > witness_limit) return error.SnapshotPayloadTooLarge;
        var buffer: [144]u8 = undefined;
        const expected = try self.witnessIdentity(&buffer, group, index, materialization);
        return record.open(a, self.provider, expected, encoded);
    }

    pub fn sealWitness(self: Authority, a: Allocator, io: std.Io, group: u64, index: u64, id: [16]u8, bytes: []const u8) ![]u8 {
        if (bytes.len == 0) return &.{};
        if (bytes.len > witness_limit) return error.SnapshotPayloadTooLarge;
        var buffer: [144]u8 = undefined;
        const encoded = try record.seal(a, io, self.provider, try self.witnessIdentity(&buffer, group, index, id), bytes);
        errdefer a.free(encoded);
        if (encoded.len > witness_limit) return error.SnapshotPayloadTooLarge;
        return encoded;
    }

    const ReturnBinding = struct { cut: u64, plan: [32]u8, receipts: [32]u8 };

    /// A later Raft checkpoint can be much larger than the bounded handoff.
    /// Verify the retained origin and every nested key with the same frame
    /// reader as inventory, without loading the checkpoint into memory.
    pub fn verifyReturnTransfer(self: Authority, a: Allocator, io: std.Io, group: u64, cut: u64, plan: [32]u8, index: u64, term: u64, reader: *std.Io.Reader, witness: []const u8, max_bytes: u64, expected_receipts: [32]u8) !void {
        if (cut < 2 or index <= cut or witness.len == 0) return error.InvalidSnapshot;
        const keys = try self.verifyBackendTransferKeys(.raft, a, io, group, index, term, reader, witness, max_bytes, .{ .target = .{
            .cut = cut,
            .plan = plan,
            .receipts = expected_receipts,
        } });
        defer keys.deinit(a);
        if (keys.primary == null or keys.witness == null) return error.InvalidSnapshot;
    }

    /// An ordinary directory has no return authorization. Check the exact
    /// Raft cut, witness and nested keys before publishing either WAL record.
    pub fn verifyDirectoryTransfer(self: Authority, a: Allocator, io: std.Io, group: u64, index: u64, term: u64, reader: *std.Io.Reader, witness: []const u8, max_bytes: u64) !void {
        const keys = try self.verifyBackendTransferKeys(.raft, a, io, group, index, term, reader, witness, max_bytes, .directory);
        defer keys.deinit(a);
    }

    /// Native directory identities bind the consensus backend even though
    /// the payload and witness share the same framing and key provider.
    fn verifyBackendTransferKeys(self: Authority, backend: Backend, a: Allocator, io: std.Io, group: u64, index: u64, term: u64, reader: *std.Io.Reader, witness: []const u8, max_bytes: u64, check: ReturnCheck) !TransferKeys {
        if (index == 0 or term == 0 or witness.len > witness_limit) return error.InvalidSnapshot;
        if (check == .directory and (backend != .raft or witness.len == 0)) return error.InvalidSnapshot;
        var name_buf: [96]u8 = undefined;
        const expected = payloadIdentity(try self.name(&name_buf, group, index));
        var payload_id: []u8 = undefined;
        var frames = try codec.Opener.initScopedWithKeyId(a, self.provider, reader, expected, @min(max_bytes, payload_limit), &payload_id);
        defer a.free(payload_id);
        defer frames.deinit(a);
        if (frames.manifest.bytes.len != 16) return error.InvalidGroupStateSnapshot;
        const payload: record.KeyDependency = .{ .identity = expected, .key_id = payload_id, .cipher = frames.header.envelope_cipher };
        var keys: TransferKeys = .{
            .index = index,
            .payload = try payload.dupe(a),
            .materialization = frames.manifest.bytes[0..16].*,
            .ciphers = .{ .payload = .{ .envelope_cipher = payload.cipher.name(), .cipher = frames.header.cipher.name() } },
        };
        errdefer keys.deinit(a);
        var input = FrameInput{ .frames = &frames };
        const format = @import("../../replication/native_snapshot_delegate.zig");
        if (!try input.matches(format.snapshot_magic.len, format.snapshot_magic)) return error.InvalidGroupStateSnapshot;
        const version = try input.int(u8);
        if (version != 3 and version != format.native_version) return error.UnsupportedSnapshotFormat;
        try input.skipBytes();
        try input.skipBytes();
        if (version == format.native_version) {
            if (try input.int(u8) != 0) return error.InvalidGroupStateSnapshot;
        } else {
            if (witness.len != 0) return error.InvalidSnapshot;
            try input.skipEntries();
        }
        // Inspect the durable marker on both backends. Discover an authenticated
        // Raft return even during an ordinary key inventory.
        const inspected = if (version == format.native_version)
            try input.inspectReturn(a, backend, group, check, index, witness.len != 0)
        else blk: {
            if (check != .inventory) return error.UnsupportedSnapshotFormat;
            try input.skipEntries();
            break :blk null;
        };
        if (version == format.native_version) {
            const size = try input.int(u64);
            const total = try std.math.add(u64, input.position, size);
            if (total > @min(max_bytes, payload_limit)) return error.SnapshotPayloadTooLarge;
            var prefix: [native_snapshot.max_identity_prefix]u8 = undefined;
            defer std.crypto.secureZero(u8, &prefix);
            const header = prefix[0..native_snapshot.header_size];
            try input.read(header);
            if (!std.mem.startsWith(u8, header, native_snapshot.managed_magic)) return error.UnsupportedSnapshotFormat;
            const n = try native_snapshot.identityPrefixSize(header, size);
            try input.read(prefix[header.len..n]);
            const identity = try native_snapshot.identityPrefix(prefix[0..n], size);
            if (identity.group_id != group or identity.through_index != index or identity.native_term > term) return error.InvalidSnapshot;
            if (inspected) |origin| {
                if (witness.len == 0) return error.InvalidSnapshot;
                try origin.requirement.require(identity.namespace, identity.native_index, identity.native_term);
                keys.native_return = origin.report;
            }
            var hash = std.crypto.hash.sha2.Sha256.init(.{});
            hash.update(prefix[0..n]);
            var scope: PortableNativeScope = undefined;
            const native = try self.transferNativeKeys(io, group, index, identity.frozen_base != null, &scope, backend);
            keys.primary = try input.checkpointDependency(a, &hash, std.mem.readInt(u64, header[64..72], .little), native.primary, &keys.ciphers.primary);
            if (native.frozen) |frozen| {
                var count: [8]u8 = undefined;
                try input.read(&count);
                hash.update(&count);
                keys.frozen = try input.checkpointDependency(a, &hash, std.mem.readInt(u64, &count, .little), frozen, &keys.ciphers.frozen);
            }
            const digest = hash.finalResult();
            if (!try input.matches(digest.len, &digest) or input.position != total) return error.InvalidSnapshot;
            if (witness.len != 0) {
                var buf: [144]u8 = undefined;
                const binding = try self.witnessIdentity(&buf, group, index, frames.manifest.bytes[0..16].*);
                var clear = try record.open(a, self.provider, binding, witness);
                defer clear.deinit(a);
                const parsed = try std.json.parseFromSlice(native_snapshot.MaterializationWitness, a, clear.bytes, .{ .max_value_len = witness_limit });
                defer parsed.deinit();
                try parsed.value.requireFor(group, index, term, total);
                if (parsed.value.native_size != size or !std.meta.eql(parsed.value.stream.identity, identity) or
                    !std.mem.eql(u8, &parsed.value.stream.footer_digest, &digest)) return error.InvalidSnapshot;
                const view = try record.decode(witness);
                const witness_dep: record.KeyDependency = .{ .identity = binding, .key_id = view.key_id, .cipher = view.cipher };
                keys.witness = try witness_dep.dupe(a);
                keys.ciphers.witness = view.cipher.name();
            }
        }
        try input.finish();
        if (check == .directory and (keys.primary == null or keys.witness == null or keys.native_return != null))
            return error.InvalidSnapshot;
        return keys;
    }

    /// Validate the complete retained ciphertext, its projected range and the
    /// real native stream receipt before using it for a source proof. Only one
    /// frame from each encryption layer and the bounded identity are resident.
    pub fn verifyRetainedWitness(self: Authority, a: Allocator, group: u64, expected_range: shard_state.AppliedDataRange, evidence: RetainedEvidence, retained: *payload_store.RetainedReader, context: local.api_operation.RequestContext) !std.json.Parsed(native_snapshot.MaterializationWitness) {
        const item = evidence.retained;
        if (item.identity.index == 0 or item.identity.term == 0 or item.identity.term != evidence.expected_term or
            std.mem.allEqual(u8, &evidence.expected_reference, 0) or !std.mem.eql(u8, &item.reference, &evidence.expected_reference) or
            item.application_manifest.len > witness_limit) return error.InvalidSnapshotRetention;
        const body = try retained.openManagedBody(a, item, context);
        defer body.deinit();
        var name_buf: [96]u8 = undefined;
        var frames = try codec.Opener.initScoped(a, self.provider, &body.interface, payloadIdentity(try self.name(&name_buf, group, item.identity.index)), payload_limit);
        defer frames.deinit(a);
        if (frames.manifest.bytes.len != 16) return error.InvalidGroupStateSnapshot;
        var identity_buf: [144]u8 = undefined;
        const expected = try self.witnessIdentity(&identity_buf, group, item.identity.index, frames.manifest.bytes[0..16].*);
        var clear = try record.open(a, self.provider, expected, item.application_manifest);
        defer clear.deinit(a);
        var parsed = try std.json.parseFromSlice(native_snapshot.MaterializationWitness, a, clear.bytes, .{ .max_value_len = witness_limit, .allocate = .alloc_always });
        errdefer parsed.deinit();
        const witness = parsed.value;
        const size = std.math.add(u64, witness.native_offset, witness.native_size) catch return error.InvalidSnapshot;
        if (size > payload_limit) return error.InvalidSnapshot;
        try witness.requireFor(group, item.identity.index, evidence.expected_term, size);
        var input = FrameInput{ .frames = &frames };
        try input.requireNativeProjection(a, group, expected_range, witness);
        if (input.pending.len != 0 or try frames.nextFrame() != null or input.position != size) return error.InvalidSnapshot;
        try body.finish();
        return parsed;
    }

    pub fn open(self: Authority, a: Allocator, group: u64, index: u64, wire: []const u8) !Opened {
        if (wire.len > payload_limit) return error.SnapshotPayloadTooLarge;
        var buffer: [96]u8 = undefined;
        var input: std.Io.Reader = .fixed(wire);
        var opened = try codec.Opener.initScoped(a, self.provider, &input, payloadIdentity(try self.name(&buffer, group, index)), payload_limit);
        defer opened.deinit(a);
        if (opened.manifest.bytes.len != 16) return error.InvalidGroupStateSnapshot;
        const output = try a.alloc(u8, wire.len);
        var used: usize = 0;
        errdefer {
            std.crypto.secureZero(u8, output[0..used]);
            a.free(output);
        }
        while (try opened.nextFrame()) |frame| {
            if (frame.len > output.len - used) return error.InvalidGroupStateSnapshot;
            @memcpy(output[used..][0..frame.len], frame);
            used += frame.len;
        }
        return .{ .allocation = output, .bytes = output[0..used], .materialization = opened.manifest.bytes[0..16].*, .authority = self, .group_id = group, .applied_index = index };
    }
};

/// Capture only range and control records from authenticated frames. An
/// announced field size never causes an allocation before its bytes arrive.
/// Clear superseded buffers as well as the final one, including on failure.
const control_block_bytes = 64 * 1024;
const ProjectionBuffer = struct {
    alloc: Allocator,
    bytes: []u8 = &.{},
    used: usize = 0,
    header_len: ?usize = null,
    replay: bool = false,

    fn append(self: *ProjectionBuffer, part: []const u8) !void {
        if (self.replay) return;
        const end = try std.math.add(usize, self.used, part.len);
        if (self.header_len) |header| if (end - header > control_block_bytes) {
            // Preserve just the range and empty entries. The first pass
            // still parses the complete control list and the native length.
            std.crypto.secureZero(u8, self.bytes[header..self.used]);
            self.used = header;
            self.replay = true;
            return;
        };
        if (end > payload_limit) return error.SnapshotPayloadTooLarge;
        if (end > self.bytes.len) {
            const capacity = @min(payload_limit, @max(end, self.bytes.len *| 2, 1024));
            // An in-place extension leaves no copy of the plaintext and
            // avoids retaining every intermediate size in a bounded arena.
            if (self.bytes.len != 0 and self.alloc.resize(self.bytes, capacity)) {
                self.bytes.len = capacity;
            } else {
                const replacement = try self.alloc.alloc(u8, capacity);
                @memcpy(replacement[0..self.used], self.bytes[0..self.used]);
                self.clear();
                self.bytes = replacement;
            }
        }
        @memcpy(self.bytes[self.used..end], part);
        self.used = end;
    }

    fn clear(self: *ProjectionBuffer) void {
        std.crypto.secureZero(u8, self.bytes[0..self.used]);
        self.alloc.free(self.bytes);
    }
};

pub const NativeAdmission = union(enum) {
    live,
    /// The WAL checked the committed term before forwarding this frame.
    directory: []const u8,
    /// Local staging authenticates the separately retained witness before
    /// installing the initial handoff body. No later cut uses this path.
    staged_return,
    retained: RetainedEvidence,
    quepaxa: struct { witness: []const u8, term: u64 },
};

/// The transport owns the immutable ciphertext. Cache small projections and
/// replay large control histories in whole-record blocks. A single additional
/// frame serves both control replay and managed run footer lookahead.
/// The Opener and FrameInput borrow fields of this object, so it stays pinned.
pub const NativeInput = struct {
    alloc: Allocator,
    wire: std.Io.Reader,
    opener: codec.Opener,
    source: FrameInput,
    projection: ProjectionBuffer,
    payload_start: codec.Opener.BufferedPosition,
    replay: ?codec.Opener.Replay,
    controls: ?FrameInput,
    block: ProjectionBuffer,
    controls_end: usize,
    state: shard_state.GroupStateSnapshotStream,
    projection_summary: shard_state.ProjectionControls,
    prefix: [native_snapshot.max_identity_prefix]u8,
    prefix_len: usize,
    size: u64,
    expected: native_snapshot.Identity,
    expected_digest: ?[32]u8,
    managed: bool,
    consumed: u64,
    phase: enum { reading, verified, failed },

    pub fn begin(a: Allocator, authority: Authority, group: u64, index: u64, wire: []const u8, admission: NativeAdmission) !*NativeInput {
        if (wire.len > payload_limit) return error.SnapshotPayloadTooLarge;
        if (admission == .retained) try admission.retained.requirePayload(index, wire);
        const self = try a.create(NativeInput);
        errdefer a.destroy(self);
        self.alloc = a;
        self.wire = .fixed(wire);
        var name_buf: [96]u8 = undefined;
        self.opener = try codec.Opener.initScoped(a, authority.provider, &self.wire, payloadIdentity(try authority.name(&name_buf, group, index)), wire.len);
        errdefer self.opener.deinit(a);
        if (self.opener.manifest.bytes.len != 16) return error.InvalidGroupStateSnapshot;
        self.payload_start = try self.opener.bufferedPosition();
        self.projection = .{ .alloc = a };
        self.replay = null;
        self.controls = null;
        self.phase = .reading;
        self.block = .{ .alloc = a };
        errdefer self.releaseProjection();
        self.source = .{ .frames = &self.opener, .capture = &self.projection };
        const format = @import("../../replication/native_snapshot_delegate.zig");
        if (!try self.source.matches(format.snapshot_magic.len, format.snapshot_magic)) return error.InvalidGroupStateSnapshot;
        if (try self.source.int(u8) != format.native_version) return error.UnsupportedSnapshotFormat;
        try self.source.skipBytes();
        try self.source.skipBytes();
        if (try self.source.int(u8) != 0) return error.InvalidGroupStateSnapshot;
        self.projection.header_len = self.projection.used;
        try self.source.skipEntries();
        self.controls_end = @intCast(self.source.position);
        self.size = try self.source.int(u64);
        self.source.capture = null;
        const total = try std.math.add(u64, self.source.position, self.size);
        if (total > wire.len) return error.InvalidGroupStateSnapshot;
        const prefix = self.projection.bytes[0..self.projection.used];
        self.state = if (self.projection.replay)
            try shard_state.GroupStateSnapshotStream.initNativeReplay(prefix, self.size, .{ .context = self, .refill = refillControls })
        else
            try shard_state.GroupStateSnapshotStream.initNativeProjection(prefix);
        if (self.state.streamed_native_size != self.size) return error.InvalidGroupStateSnapshot;
        self.projection_summary = try shard_state.inspectGroupStateSnapshotStream(a, group, self.state);
        const version = self.projection_summary.protocol_version;
        if (!protocol.isManagedNativeMarker(version)) return error.UnsupportedSnapshotFormat;

        errdefer std.crypto.secureZero(u8, &self.prefix);
        const header = self.prefix[0..native_snapshot.header_size];
        try self.source.read(header);
        self.prefix_len = try native_snapshot.identityPrefixSize(header, self.size);
        try self.source.read(self.prefix[header.len..self.prefix_len]);
        self.expected = try native_snapshot.identityPrefix(self.prefix[0..self.prefix_len], self.size);
        if (self.expected.group_id != group or self.expected.through_index != index) return error.InvalidSnapshot;
        self.managed = std.mem.startsWith(u8, header, native_snapshot.managed_magic);
        if (!self.managed and admission != .quepaxa) return error.UnsupportedSnapshotFormat;
        if (self.managed and admission == .quepaxa) try requireDirectoryProtocol(.quepaxa, version);

        self.expected_digest = null;
        if (admission == .staged_return) {
            try requireStagedReturn(self.projection_summary, self.expected);
        } else if (admission != .live) {
            const encoded = switch (admission) {
                .retained => |item| item.retained.application_manifest,
                .quepaxa => |item| item.witness,
                .directory => |witness| blk: {
                    try requireDirectoryProtocol(.raft, version);
                    break :blk witness;
                },
                .staged_return, .live => unreachable,
            };
            var clear = try authority.openWitness(a, group, index, self.opener.manifest.bytes[0..16].*, encoded);
            defer clear.deinit(a);
            const parsed = try std.json.parseFromSlice(native_snapshot.MaterializationWitness, a, clear.bytes, .{ .max_value_len = witness_limit });
            defer parsed.deinit();
            const witness = parsed.value;
            switch (admission) {
                .retained => |item| try witness.requireFor(group, index, item.expected_term, total),
                .quepaxa => |item| try witness.requireFor(group, index, item.term, total),
                // The application ABI carries no independent term. Join the
                // sealed receipt to the complete authenticated native identity
                // here and compare its footer in finish().
                .directory => try witness.validate(total),
                .staged_return, .live => unreachable,
            }
            if (witness.native_size != self.size or !std.meta.eql(witness.stream.identity, self.expected)) return error.InvalidSnapshot;
            self.expected_digest = witness.stream.footer_digest;
        }
        self.consumed = 0;
        return self;
    }

    fn requireStagedReturn(controls: shard_state.ProjectionControls, identity: native_snapshot.Identity) !void {
        try requireReturnProtocol(.raft, controls.protocol_version);
        const origin = controls.return_manifest orelse return error.InvalidSnapshot;
        const floor = origin.native_floor orelse return error.InvalidSnapshot;
        if (origin.cut < 2 or origin.cut != identity.through_index or
            !std.mem.eql(u8, &floor.namespace, &identity.namespace) or
            floor.index != identity.native_index or floor.term != identity.native_term)
            return error.InvalidSnapshot;
    }

    fn releaseProjection(self: *NativeInput) void {
        self.block.clear();
        if (self.replay) |*cursor| cursor.deinit(self.alloc);
        self.projection.clear();
    }

    fn restartReplay(self: *NativeInput, position: codec.Opener.BufferedPosition) !FrameInput {
        self.controls = null;
        if (self.replay) |*cursor| {
            try cursor.restart(position);
        } else self.replay = try position.replay(self.alloc);
        return .{ .frames = &self.opener, .replay = &self.replay.? };
    }

    fn refillControls(ctx: *anyopaque, offset: usize) ![]const u8 {
        const self: *NativeInput = @ptrCast(@alignCast(ctx));
        if (self.phase == .failed or offset < self.projection.used or offset >= self.controls_end)
            return error.InvalidGroupStateSnapshot;
        errdefer self.phase = .failed;
        if (self.controls == null or self.controls.?.position != offset) {
            var reader = try self.restartReplay(self.payload_start);
            try reader.discardExact(offset, .none);
            self.controls = reader;
        }
        const reader = &self.controls.?;
        std.crypto.secureZero(u8, self.block.bytes[0..self.block.used]);
        self.block.used = 0;
        reader.capture = &self.block;
        defer reader.capture = null;
        // Stop at record boundaries. A single large delta can exceed the
        // target, but memory is independent of the number of receipts.
        while (self.block.used < control_block_bytes) {
            switch (try reader.int(u8)) {
                0 => {
                    if (reader.position != self.controls_end) return error.InvalidGroupStateSnapshot;
                    break;
                },
                1 => {
                    try reader.skipBytes();
                    try reader.skipBytes();
                    if (reader.position >= self.controls_end) return error.InvalidGroupStateSnapshot;
                },
                else => return error.InvalidGroupStateSnapshot,
            }
        }
        return self.block.bytes[0..self.block.used];
    }

    /// Only the authenticated run footer is previewed. The caller also
    /// consumes and compares the footer in the forward transcript.
    pub fn peek(self: *NativeInput, offset: u64, dest: []u8, cancellation: local.storage_db_types.CancellationToken) !void {
        if (self.phase != .reading) return error.InvalidSnapshot;
        errdefer self.phase = .failed;
        try cancellation.check();
        const remaining = self.size - self.consumed;
        if (offset > remaining or dest.len > remaining - offset or self.consumed < self.prefix_len)
            return error.InvalidSnapshot;
        const pending = self.source.pending;
        if (offset <= pending.len and dest.len <= pending.len - offset) {
            @memcpy(dest, pending[@intCast(offset)..][0..dest.len]);
            return;
        }
        var reader = try self.restartReplay(try self.opener.bufferedPosition());
        reader.pending = pending;
        try reader.discardExact(offset, cancellation);
        try reader.read(dest);
    }

    pub fn read(self: *NativeInput, dest: []u8) !void {
        if (self.phase != .reading) return error.InvalidSnapshot;
        errdefer self.phase = .failed;
        if (dest.len > self.size - self.consumed) return error.InvalidSnapshot;
        var copied: usize = 0;
        if (self.consumed < self.prefix_len) {
            const pos: usize = @intCast(self.consumed);
            copied = @min(self.prefix_len - pos, dest.len);
            @memcpy(dest[0..copied], self.prefix[pos..][0..copied]);
        }
        try self.source.read(dest[copied..]);
        self.consumed += dest.len;
    }

    /// Called only after the native receiver has verified the inner footer.
    /// A late failure must leave both candidate generations unpublished.
    pub fn finish(self: *NativeInput, digest: [32]u8) !void {
        if (self.phase != .reading) return error.InvalidSnapshot;
        self.phase = .failed;
        if (self.consumed != self.size) return error.InvalidSnapshot;
        if (self.expected_digest) |expected| if (!std.mem.eql(u8, &digest, &expected)) return error.InvalidSnapshot;
        try self.source.finish();
        self.phase = .verified;
    }

    pub fn verifiedProjection(self: *const NativeInput) !shard_state.GroupStateSnapshotStream {
        if (self.phase != .verified) return error.InvalidSnapshot;
        return self.state;
    }

    pub fn deinit(self: *NativeInput) void {
        const a = self.alloc;
        std.crypto.secureZero(u8, &self.prefix);
        self.releaseProjection();
        self.opener.deinit(a);
        a.destroy(self);
    }
};

const FrameInput = struct {
    frames: *codec.Opener,
    replay: ?*codec.Opener.Replay = null,
    capture: ?*ProjectionBuffer = null,
    pending: []const u8 = &.{},
    position: u64 = 0,

    fn take(self: *FrameInput, n: usize) ![]const u8 {
        if (self.pending.len == 0) {
            const frame = if (self.replay) |replay| try replay.nextFrame() else try self.frames.nextFrame();
            self.pending = frame orelse return error.InvalidGroupStateSnapshot;
        }
        const part = self.pending[0..@min(n, self.pending.len)];
        if (self.capture) |out| try out.append(part);
        self.pending = self.pending[part.len..];
        self.position += part.len;
        return part;
    }

    pub fn read(self: *FrameInput, dest: []u8) !void {
        var rest = dest;
        while (rest.len != 0) {
            const part = try self.take(rest.len);
            @memcpy(rest[0..part.len], part);
            rest = rest[part.len..];
        }
    }

    pub fn int(self: *FrameInput, comptime T: type) !T {
        var buf: [@sizeOf(T)]u8 = undefined;
        try self.read(&buf);
        return std.mem.readInt(T, &buf, .little);
    }

    pub fn finish(self: *FrameInput) !void {
        if (self.pending.len != 0 or try self.frames.nextFrame() != null) return error.InvalidGroupStateSnapshot;
    }

    fn matches(self: *FrameInput, size: usize, expected: []const u8) !bool {
        var result = size == expected.len;
        var pos: usize = 0;
        while (pos != size) {
            const bytes = try self.take(size - pos);
            if (result) result = std.mem.eql(u8, bytes, expected[pos..][0..bytes.len]);
            pos += bytes.len;
        }
        return result;
    }

    fn discardExact(self: *FrameInput, length: u64, cancellation: local.storage_db_types.CancellationToken) !void {
        var left = length;
        while (left != 0) {
            try cancellation.check();
            left -= (try self.take(@intCast(left))).len;
        }
    }

    fn skipBytes(self: *FrameInput) !void {
        _ = try self.matches(try self.int(u32), "");
    }

    fn skipEntries(self: *FrameInput) !void {
        while (true) switch (try self.int(u8)) {
            0 => return,
            1 => {
                try self.skipBytes();
                try self.skipBytes();
            },
            else => return error.InvalidGroupStateSnapshot,
        };
    }

    // The immutable manifest commits only to the imported receipts. Raft
    // appends a separate ordered journal whose successes advance the minimum
    // primary index. Compare retained receipts at install time against the
    // live projection, where both histories are available.
    fn inspectReturn(self: *FrameInput, a: Allocator, backend: Backend, group: u64, check: ReturnCheck, through: u64, has_witness: bool) !?ReturnInspection {
        const receipts = @import("raft_return_receipts.zig");
        const protocol_key = try shard_state.groupRaftBatchProtocolKeyAlloc(a, group);
        defer a.free(protocol_key);
        const group_separator = std.mem.lastIndexOfScalar(u8, protocol_key, ':') orelse return error.InvalidGroupStateSnapshot;
        const protocol_prefix = protocol_key[0 .. group_separator + 1];
        var key: [128]u8 = undefined;
        defer std.crypto.secureZero(u8, &key);
        var raw: [@max(receipts.Manifest.max_encoded_len, receipts.max_record_len)]u8 = undefined;
        defer std.crypto.secureZero(u8, &raw);
        if (@max(protocol_key.len, receipts.manifest_key.len, @sizeOf(receipts.Key), @sizeOf(receipts.RaftKey)) > key.len)
            return error.InvalidGroupStateSnapshot;
        var version: ?u16 = null;
        var origin: ?receipts.Manifest = null;
        var imported = receipts.Stream.init();
        var previous: ?receipts.RaftKey = null;
        var last_success: u64 = 0;
        while (true) {
            switch (try self.int(u8)) {
                0 => break,
                1 => {},
                else => return error.InvalidGroupStateSnapshot,
            }
            const len = try self.int(u32);
            if (check == .inventory and len != protocol_key.len and len != receipts.manifest_key.len and
                len != @sizeOf(receipts.Key) and len != @sizeOf(receipts.RaftKey))
            {
                if (origin != null) return error.InvalidGroupStateSnapshot;
                _ = try self.matches(len, "");
                try self.skipBytes();
                continue;
            }
            // A projection can carry large split and merge controls. Inspect
            // their key prefix without ever buffering an entire control.
            const name = key[0..@min(len, key.len)];
            try self.read(name);
            if (len > name.len) _ = try self.matches(len - name.len, "");
            const size = try self.int(u32);
            const marker = std.mem.eql(u8, name, protocol_key);
            // Both live directory and handoff images put their single protocol marker first.
            if (check != .inventory and !marker and (version == null or std.mem.startsWith(u8, name, protocol_prefix)))
                return error.UnsupportedSnapshotFormat;
            if (marker) {
                if (version != null or size != 2) return error.UnsupportedSnapshotFormat;
                const value = try self.int(u16);
                if (!protocol.validBatchBarrier(value)) return error.UnsupportedSnapshotFormat;
                version = value;
            } else if (backend == .quepaxa and check == .inventory) {
                // A generic QuePaxa key audit has no imported Raft history.
                _ = try self.matches(size, "");
            } else if (check == .source or check == .directory) {
                // Neither an ordinary directory nor a return source may
                // import an existing voter history without its approval.
                if (std.mem.startsWith(u8, name, receipts.manifest_key) or
                    std.mem.startsWith(u8, name, receipts.receipt_prefix) or
                    std.mem.startsWith(u8, name, receipts.raft_receipt_prefix))
                    return error.ConflictingHandoff;
                _ = try self.matches(size, "");
            } else if (std.mem.eql(u8, name, receipts.manifest_key)) {
                try requireDirectoryProtocol(.raft, version orelse 0);
                if (origin != null or size > receipts.Manifest.max_encoded_len) return error.InvalidGroupStateSnapshot;
                try self.read(raw[0..size]);
                const manifest = try receipts.Manifest.decode(raw[0..size]);
                if (check == .target) {
                    const binding = check.target;
                    if (manifest.cut != binding.cut or !std.mem.eql(u8, &manifest.plan, &binding.plan) or
                        !std.mem.eql(u8, &manifest.digest, &binding.receipts))
                        return error.ConflictingHandoff;
                }
                if (manifest.cut < 2 or manifest.cut > through or std.mem.allEqual(u8, &manifest.plan, 0))
                    return error.InvalidGroupStateSnapshot;
                // Only checkpoints after the exact translated cut may have
                // advanced the durable marker to the statement floor.
                if (manifest.cut == through) try requireReturnProtocol(.raft, version orelse 0);
                if (manifest.native_floor == null) return error.MissingHandoffOrigin;
                origin = manifest;
            } else if (std.mem.startsWith(u8, name, receipts.receipt_prefix)) {
                if (origin == null or previous != null or size > receipts.max_record_len) return error.InvalidGroupStateSnapshot;
                try self.read(raw[0..size]);
                try imported.add(origin.?.cut, name, raw[0..size]);
            } else if (std.mem.startsWith(u8, name, receipts.raft_receipt_prefix)) {
                if (origin == null or size > receipts.max_record_len) return error.InvalidGroupStateSnapshot;
                if (previous) |prior| if (std.mem.order(u8, &prior, name) != .lt) return error.InvalidGroupStateSnapshot;
                try self.read(raw[0..size]);
                const result = try receipts.decodeRaftRecord(name, raw[0..size], origin.?.cut, through);
                const rejection = @import("../../replication/return_outcome.zig").decode(&result.outcome) catch return error.InvalidGroupStateSnapshot;
                if (rejection == null) last_success = @max(last_success, result.index);
                previous = name[0..@sizeOf(receipts.RaftKey)].*;
            } else {
                if (origin != null) return error.InvalidGroupStateSnapshot;
                _ = try self.matches(size, "");
            }
        }
        const manifest = origin orelse {
            if (check == .target) return error.MissingHandoffOrigin;
            if (check == .source) try requireReturnProtocol(.quepaxa, version orelse 0);
            if (check == .directory) try requireDirectoryProtocol(.raft, version orelse 0);
            // Old generic managed projections did not need a native receipt.
            // An activated portable checkpoint always does, including when
            // a retained copy is opened only for key inventory.
            if (check == .inventory and !has_witness and isDirectoryMarker(backend, version orelse 0))
                return error.InvalidSnapshot;
            return null;
        };
        try imported.validate(manifest);
        return .{
            .requirement = .{ .floor = manifest.native_floor.?, .last_success_index = last_success },
            .report = .{
                .plan_sha256 = std.fmt.bytesToHex(manifest.plan, .lower),
                .cut = manifest.cut,
                .receipt_set_sha256 = std.fmt.bytesToHex(manifest.digest, .lower),
                .receipt_count = manifest.count,
            },
        };
    }

    /// Validate the NRSP4 controls and file digests without staging any runs.
    /// Each envelope can predate the payload and have a distinct wrapping key.
    fn checkpointDependency(self: *FrameInput, a: Allocator, overall: *std.crypto.hash.sha2.Sha256, count: u64, owner: local.storage_lsm_backend.DirectoryKey, evidence: *?CheckpointCiphers) !record.KeyDependency {
        const Run = local.storage_lsm_backend_run_cipher.Reader;
        var scope: ?local.storage_lsm_backend_wal.Protection = null;
        defer if (scope) |*key| key.deinit();
        var counts: CheckpointCiphers = undefined;
        var dependency: ?record.KeyDependency = null;
        errdefer if (dependency) |dep| dep.free(a);
        const format = local.storage_lsm_backend.checkpoint_format;
        if (count < 2 or count > native_snapshot.max_files) return error.InvalidSnapshot;
        var manifest: []u8 = &.{};
        defer a.free(manifest);
        var previous: u64 = 0;
        for (0..@intCast(count)) |i| {
            var header: [16]u8 = undefined;
            try self.read(&header);
            overall.update(&header);
            const id = std.mem.readInt(u64, header[0..8], .little);
            const size = std.mem.readInt(u64, header[8..16], .little);
            if ((i < 2 and id != 0) or (i >= 2 and id <= previous) or size > payload_limit) return error.InvalidSnapshot;
            previous = id;
            if ((i == 0 and size > format.max_manifest_bytes) or (i == 1 and size > format.max_managed_key_bytes)) return error.InvalidSnapshot;
            const control = if (i < 2) try a.alloc(u8, @intCast(size)) else null;
            // The authenticated transfer covers the entire file. Retain only
            // its footer to establish the inner suite, even across frames.
            var footer: Run.Footer = undefined;
            if (i >= 2 and size < footer.len) return error.InvalidSnapshot;
            if (i == 0) manifest = control.?;
            defer if (i == 1) a.free(control.?);
            var hash = std.crypto.hash.sha2.Sha256.init(.{});
            var pos: usize = 0;
            while (pos < size) {
                const part = try self.take(@intCast(size - pos));
                if (control) |bytes| {
                    @memcpy(bytes[pos..][0..part.len], part);
                } else {
                    const start: usize = @intCast(size - footer.len);
                    const skip = start -| pos;
                    if (skip < part.len) @memcpy(footer[pos + skip - start ..][0 .. part.len - skip], part[skip..]);
                }
                overall.update(part);
                hash.update(part);
                pos += part.len;
            }
            const digest = hash.finalResult();
            if (!try self.matches(digest.len, &digest)) return error.InvalidSnapshot;
            overall.update(&digest);
            if (i == 1) {
                var view: record.KeyDependency = undefined;
                scope = try format.openManagedControls(a, owner, control.?, manifest, &view);
                dependency = try view.dupe(a);
                counts = .{
                    .envelope_cipher = view.cipher.name(),
                    .manifest_cipher = "aes256-gcm",
                    .runs = count - 2,
                };
                a.free(manifest);
                manifest = &.{};
            } else if (i >= 2) {
                const protection = if (scope.?.runs) |*key| key else return error.InvalidSnapshot;
                switch (try Run.verifyFooter(&footer, size, protection, id)) {
                    .aes_256_gcm => counts.aes256_gcm_runs += 1,
                }
            }
        }
        evidence.* = counts;
        return dependency orelse error.InvalidSnapshot;
    }

    fn requireNativeProjection(self: *FrameInput, a: Allocator, group: u64, byte_range: shard_state.AppliedDataRange, witness: native_snapshot.MaterializationWitness) !void {
        const format = @import("../../replication/native_snapshot_delegate.zig");
        if (!try self.matches(format.snapshot_magic.len, format.snapshot_magic) or try self.int(u8) != format.native_version or
            !try self.matches(try self.int(u32), byte_range.start) or !try self.matches(try self.int(u32), byte_range.end) or
            try self.int(u8) != 0) return error.InvalidGroupStateSnapshot;
        const protocol_key = try shard_state.groupRaftBatchProtocolKeyAlloc(a, group);
        defer a.free(protocol_key);
        var found = false;
        while (true) {
            switch (try self.int(u8)) {
                0 => break,
                1 => {},
                else => return error.InvalidGroupStateSnapshot,
            }
            const is_protocol = try self.matches(try self.int(u32), protocol_key);
            const length = try self.int(u32);
            if (is_protocol) {
                if (found or length != 2 or !protocol.isManagedNativeMarker(try self.int(u16))) return error.UnsupportedSnapshotFormat;
                found = true;
            } else _ = try self.matches(length, "");
        }
        if (!found) return error.UnsupportedSnapshotFormat;
        if (try self.int(u64) != witness.native_size or self.position != witness.native_offset) return error.InvalidSnapshot;
        var prefix: [native_snapshot.max_identity_prefix]u8 = undefined;
        defer std.crypto.secureZero(u8, &prefix);
        const header = prefix[0..native_snapshot.header_size];
        try self.read(header);
        if (!std.mem.startsWith(u8, header, native_snapshot.managed_magic)) return error.UnsupportedSnapshotFormat;
        const n = try native_snapshot.identityPrefixSize(header, witness.native_size);
        try self.read(prefix[header.len..n]);
        if (!std.meta.eql(try native_snapshot.identityPrefix(prefix[0..n], witness.native_size), witness.stream.identity)) return error.InvalidSnapshot;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(prefix[0..n]);
        var remaining: usize = @intCast(witness.native_size - n - 32);
        while (remaining != 0) {
            const part = try self.take(remaining);
            hash.update(part);
            remaining -= part.len;
        }
        const actual = hash.finalResult();
        if (!std.mem.eql(u8, &actual, &witness.stream.footer_digest) or !try self.matches(actual.len, &actual)) return error.InvalidSnapshot;
    }
};

fn payloadIdentity(owner: []const u8) record.Identity {
    return .{ .scope = "antfly/data-raft/apply-snapshot/v1", .key = owner, .revision = 1 };
}

pub const SealedWriter = struct {
    materialization: [16]u8,
    stream: codec.Sealer,
};

/// Bound actual ciphertext bytes before either memory growth or a spool write.
pub const BoundedWriter = struct {
    out: *std.Io.Writer,
    writer: std.Io.Writer = .{ .buffer = &.{}, .vtable = &.{ .drain = drain } },
    written: u64 = 0,

    pub fn init(out: *std.Io.Writer) BoundedWriter {
        return .{ .out = out };
    }

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *BoundedWriter = @fieldParentPtr("writer", w);
        const n = std.Io.Writer.countSplat(data, splat);
        if (n > payload_limit - self.written) return error.WriteFailed;
        for (data[0 .. data.len - 1]) |part| try self.out.writeAll(part);
        try self.out.splatBytesAll(data[data.len - 1], splat);
        self.written += n;
        return n;
    }
};

/// Logical snapshots and callers that need random access use a private
/// slice. The native install path consumes authenticated frames directly.
pub const Opened = struct {
    allocation: []u8,
    bytes: []u8,
    materialization: [16]u8,
    authority: Authority,
    group_id: u64,
    applied_index: u64,

    /// A legacy native witness describes offsets in the decrypted logical
    /// snapshot. Require this exact verified materialization to recover it.
    pub fn openWitness(self: Opened, a: Allocator, encoded: []const u8) !record.SecretBytes {
        return self.authority.openWitness(a, self.group_id, self.applied_index, self.materialization, encoded);
    }

    pub fn requireNativeIdentity(self: Opened, state: shard_state.GroupStateSnapshotStream) !void {
        const native = state.native_primary orelse return;
        if (!protocol.isManagedNativeMarker(try state.batchProtocolVersion(self.group_id)) or
            !std.mem.startsWith(u8, native, native_snapshot.managed_magic)) return error.UnsupportedSnapshotFormat;
        const actual = try native_snapshot.identity(native);
        if (actual.group_id != self.group_id or actual.through_index != self.applied_index) return error.InvalidSnapshot;
    }

    pub fn deinit(self: *Opened, a: Allocator) void {
        std.crypto.secureZero(u8, self.bytes);
        a.free(self.allocation);
        self.* = undefined;
    }
};

test "data raft apply store verifies transfer keys against durable directory markers and exact handoff floors" {
    const t = std.testing;
    try t.expect(!protocol.isManagedNativeMarker(protocol.native_managed_snapshot_protocol_version - 1));
    try t.expect(protocol.isManagedNativeMarker(protocol.native_managed_snapshot_protocol_version));
    try t.expect(protocol.isManagedNativeMarker(protocol.statement_version));
    try t.expect(!protocol.isManagedNativeMarker(protocol.statement_version + 1));
    for (126..137) |version| try t.expect(!protocol.isManagedNativeMarker(@intCast(version)));
    const Case = struct { version: u16, raft: bool, quepaxa: bool };
    for ([_]Case{
        .{ .version = protocol.batch_protocol_version, .raft = false, .quepaxa = false },
        .{ .version = protocol.quepaxa_portable_native_snapshot_protocol_version, .raft = false, .quepaxa = true },
        .{ .version = protocol.raft_portable_native_snapshot_protocol_version, .raft = true, .quepaxa = true },
        .{ .version = protocol.statement_version, .raft = true, .quepaxa = true },
        .{ .version = protocol.statement_version + 1, .raft = false, .quepaxa = false },
    }) |case| {
        try t.expectEqual(case.raft, isDirectoryMarker(.raft, case.version));
        try t.expectEqual(case.quepaxa, isDirectoryMarker(.quepaxa, case.version));
    }
    for ([_]Backend{ .raft, .quepaxa }) |backend| {
        try t.expectError(error.UnsupportedSnapshotFormat, requireReturnProtocol(backend, protocol.statement_version));
        for (126..137) |version| {
            try t.expectError(error.UnsupportedSnapshotFormat, requireDirectoryProtocol(backend, @intCast(version)));
            try t.expectError(error.UnsupportedSnapshotFormat, requireReturnProtocol(backend, @intCast(version)));
        }
    }
}

test "data raft apply store accepts an unframed directory body only at its verified native return floor" {
    const t = std.testing;
    const identity: native_snapshot.Identity = .{ .group_id = 17, .namespace = @splat(4), .through_index = 4, .native_index = 2, .native_term = 1 };
    var controls: shard_state.ProjectionControls = .{ .protocol_version = protocol.raft_portable_native_snapshot_protocol_version, .return_manifest = null };
    try t.expectError(error.InvalidSnapshot, NativeInput.requireStagedReturn(controls, identity));
    controls.return_manifest = .{ .cut = 4, .plan = @splat(7), .count = 0, .digest = @splat(2) };
    try t.expectError(error.InvalidSnapshot, NativeInput.requireStagedReturn(controls, identity));
    controls.return_manifest.?.native_floor = .{ .namespace = identity.namespace, .index = identity.native_index, .term = identity.native_term };
    try NativeInput.requireStagedReturn(controls, identity);
    var later = identity;
    later.through_index += 1;
    try t.expectError(error.InvalidSnapshot, NativeInput.requireStagedReturn(controls, later));
    controls.return_manifest.?.native_floor.?.term += 1;
    try t.expectError(error.InvalidSnapshot, NativeInput.requireStagedReturn(controls, identity));
    controls.return_manifest.?.native_floor.?.term = identity.native_term;
    controls.protocol_version = protocol.quepaxa_portable_native_snapshot_protocol_version;
    try t.expectError(error.UnsupportedSnapshotFormat, NativeInput.requireStagedReturn(controls, identity));
}

test "data raft apply store verifies transfer keys against the returned checkpoint receipt set" {
    const t = std.testing;
    const a = t.allocator;
    const receipts = @import("raft_return_receipts.zig");
    const outcome = @import("../../replication/return_outcome.zig");
    const group = 17;
    const through = 9;
    const Fixture = struct {
        fn read(authority: Authority, expected: Authority.ReturnBinding, controls: []const shard_state.AppliedDataKV) !receipts.NativeRequirement {
            const inspected = (try inspect(authority, controls, expected)) orelse return error.MissingHandoffOrigin;
            return inspected.requirement;
        }
        fn inspect(authority: Authority, controls: []const shard_state.AppliedDataKV, expected: ?Authority.ReturnBinding) !?ReturnInspection {
            return inspectAs(authority, controls, if (expected) |value| .{ .target = value } else .inventory);
        }

        fn inspectAs(authority: Authority, controls: []const shard_state.AppliedDataKV, check: ReturnCheck) !?ReturnInspection {
            return inspectWithWitness(authority, controls, check, true);
        }

        fn inspectWithWitness(authority: Authority, controls: []const shard_state.AppliedDataKV, check: ReturnCheck, has_witness: bool) !?ReturnInspection {
            return inspectFor(authority, if (check == .source) .quepaxa else .raft, controls, check, has_witness);
        }

        fn inspectFor(authority: Authority, backend: Backend, controls: []const shard_state.AppliedDataKV, check: ReturnCheck, has_witness: bool) !?ReturnInspection {
            const snapshot = try shard_state.encodeGroupStateSnapshot(a, .{ .start = "a", .end = "z" }, &.{}, controls);
            defer a.free(snapshot);
            const view = try shard_state.GroupStateSnapshotStream.init(snapshot);
            var output = std.Io.Writer.Allocating.init(a);
            defer output.deinit();
            var sealed = try authority.start(a, t.io, group, through, &output.writer);
            defer sealed.stream.deinit(a);
            try sealed.stream.interface.writeAll(snapshot[view.controls_pos..]);
            try sealed.stream.finish();
            var reader: std.Io.Reader = .fixed(output.written());
            var buf: [96]u8 = undefined;
            const owner = try authority.name(&buf, group, through);
            var frames = try codec.Opener.initScoped(a, authority.provider, &reader, payloadIdentity(owner), payload_limit);
            defer frames.deinit(a);
            var input: FrameInput = .{ .frames = &frames };
            const result = try input.inspectReturn(a, backend, group, check, through, has_witness);
            try input.finish();
            return result;
        }
    };
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(t.io, .{ .sub_path = "keys.json", .data =
        \\{"active":"transfer","keys":[{"id":"transfer","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(t.io, "keys.json", a);
    defer a.free(path);
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = t.io, .path = path };
    const authority: Authority = .{ .scope = @splat(0x41), .provider = ring.provider() };
    const protocol_key = try shard_state.groupRaftBatchProtocolKeyAlloc(a, group);
    defer a.free(protocol_key);
    var version: [2]u8 = undefined;
    std.mem.writeInt(u16, &version, protocol.raft_portable_native_snapshot_protocol_version, .little);
    const original: receipts.Record = .{ .index = 2, .value = 3, .outcome = try outcome.encode(null), .request_digest = @splat(23) };
    const imported_key = receipts.keyFor(42);
    var imported_bytes: [receipts.max_record_len]u8 = undefined;
    const imported = original.encode(&imported_bytes);
    var stream = receipts.Stream.init();
    try stream.add(4, &imported_key, imported);
    const binding: Authority.ReturnBinding = .{ .cut = 4, .plan = @splat(7), .receipts = stream.finish() };
    const floor: receipts.NativeFloor = .{ .namespace = @splat(4), .index = 2, .term = 1 };
    const manifest: receipts.Manifest = .{
        .cut = binding.cut,
        .plan = binding.plan,
        .count = stream.count,
        .digest = binding.receipts,
        .identified = stream.identified,
        .native_floor = floor,
    };
    var manifest_bytes: [receipts.Manifest.max_encoded_len]u8 = undefined;
    const meta: shard_state.AppliedDataKV = .{ .key = protocol_key, .value = &version };
    const origin: shard_state.AppliedDataKV = .{ .key = receipts.manifest_key, .value = manifest.encode(&manifest_bytes) };
    const source: shard_state.AppliedDataKV = .{ .key = &imported_key, .value = imported };
    var local_bytes: [receipts.max_record_len]u8 = undefined;
    var local_result = original;
    local_result.index = 6;
    const success_key = receipts.raftKeyFor(8);
    const success: shard_state.AppliedDataKV = .{ .key = &success_key, .value = local_result.encode(&local_bytes) };
    var rejected_bytes: [receipts.max_record_len]u8 = undefined;
    local_result.index = 8;
    local_result.outcome = try outcome.encode(error.IntentConflict);
    const rejected_key = receipts.raftKeyFor(9);
    const rejected: shard_state.AppliedDataKV = .{ .key = &rejected_key, .value = local_result.encode(&rejected_bytes) };
    // A key inventory may cover an ordinary managed checkpoint with no
    // return controls. A source bundle must prove exactly QuePaxa's marker.
    try t.expect((try Fixture.inspect(authority, &.{}, null)) == null);
    try t.expect((try Fixture.inspectWithWitness(authority, &.{}, .inventory, false)) == null);
    try t.expectError(error.InvalidSnapshot, Fixture.inspectWithWitness(authority, &.{meta}, .inventory, false));
    try t.expect((try Fixture.inspectAs(authority, &.{meta}, .directory)) == null);
    try t.expectError(error.UnsupportedSnapshotFormat, Fixture.inspectAs(authority, &.{}, .directory));
    try t.expectError(error.ConflictingHandoff, Fixture.inspectAs(authority, &.{ meta, origin, source }, .directory));
    try t.expectError(error.UnsupportedSnapshotFormat, Fixture.inspectAs(authority, &.{}, .source));
    try t.expectError(error.UnsupportedSnapshotFormat, Fixture.inspectAs(authority, &.{meta}, .source));
    std.mem.writeInt(u16, &version, protocol.quepaxa_portable_native_snapshot_protocol_version, .little);
    try t.expect((try Fixture.inspectAs(authority, &.{meta}, .source)) == null);
    try t.expectError(error.UnsupportedSnapshotFormat, Fixture.inspectAs(authority, &.{meta}, .directory));
    try t.expectError(error.UnsupportedSnapshotFormat, Fixture.inspectAs(authority, &.{ meta, meta }, .source));
    const other_key = try shard_state.groupRaftBatchProtocolKeyAlloc(a, group + 1);
    defer a.free(other_key);
    const other: shard_state.AppliedDataKV = .{ .key = other_key, .value = &version };
    try t.expectError(error.UnsupportedSnapshotFormat, Fixture.inspectAs(authority, &.{ meta, other }, .source));
    for ([_]shard_state.AppliedDataKV{ origin, source, success }) |nested| {
        try t.expectError(error.ConflictingHandoff, Fixture.inspectAs(authority, &.{ meta, nested }, .source));
    }
    try t.expectError(error.UnsupportedSnapshotFormat, Fixture.inspect(authority, &.{ meta, origin, source }, null));
    std.mem.writeInt(u16, &version, protocol.batch_protocol_version, .little);
    try t.expectError(error.UnsupportedSnapshotFormat, Fixture.inspectAs(authority, &.{meta}, .source));
    std.mem.writeInt(u16, &version, protocol.maximum_decodable_batch_protocol_version + 1, .little);
    try t.expectError(error.UnsupportedSnapshotFormat, Fixture.inspect(authority, &.{ meta, origin, source }, null));
    for (126..137) |reserved| {
        std.mem.writeInt(u16, &version, @intCast(reserved), .little);
        try t.expectError(error.UnsupportedSnapshotFormat, Fixture.inspectAs(authority, &.{meta}, .directory));
        for ([_]Backend{ .raft, .quepaxa }) |backend| {
            try t.expectError(error.UnsupportedSnapshotFormat, Fixture.inspectFor(authority, backend, &.{meta}, .inventory, true));
        }
    }
    std.mem.writeInt(u16, &version, protocol.statement_version, .little);
    try t.expect((try Fixture.inspectAs(authority, &.{meta}, .directory)) == null);
    try t.expectError(error.UnsupportedSnapshotFormat, Fixture.inspectAs(authority, &.{meta}, .source));
    for ([_]Backend{ .raft, .quepaxa }) |backend| {
        try t.expect((try Fixture.inspectFor(authority, backend, &.{meta}, .inventory, true)) == null);
        try t.expectError(error.InvalidSnapshot, Fixture.inspectFor(authority, backend, &.{meta}, .inventory, false));
    }
    const advanced = try Fixture.read(authority, binding, &.{ meta, origin, source, success, rejected });
    try t.expectEqualDeep(receipts.NativeRequirement{ .floor = floor, .last_success_index = 6 }, advanced);
    std.mem.writeInt(u16, &version, protocol.raft_portable_native_snapshot_protocol_version, .little);
    try t.expectError(error.UnsupportedSnapshotFormat, Fixture.read(authority, binding, &.{ meta, other, origin, source }));
    const requirement = try Fixture.read(authority, binding, &.{ meta, origin, source, success, rejected });
    try t.expectEqualDeep(receipts.NativeRequirement{ .floor = floor, .last_success_index = 6 }, requirement);
    try t.expectError(error.IncompleteHandoff, requirement.require(floor.namespace, 5, 2));
    try requirement.require(floor.namespace, 6, 2);
    const inventory = (try Fixture.inspect(authority, &.{ meta, origin, source, success, rejected }, null)).?;
    try t.expectEqualDeep(requirement, inventory.requirement);
    try t.expectEqual(std.fmt.bytesToHex(binding.plan, .lower), inventory.report.plan_sha256);
    try t.expectEqual(binding.cut, inventory.report.cut);
    try t.expectEqual(1, inventory.report.receipt_count);
    try t.expectEqual(std.fmt.bytesToHex((try receipts.Manifest.decode(origin.value)).digest, .lower), inventory.report.receipt_set_sha256);
    try t.expect((try Fixture.inspect(authority, &.{meta}, null)) == null);
    try t.expectError(error.MissingHandoffOrigin, Fixture.read(authority, binding, &.{meta}));
    try t.expectError(error.ConflictingHandoff, Fixture.inspect(authority, &.{ meta, origin, source }, .{ .cut = binding.cut, .plan = @splat(8), .receipts = binding.receipts }));
    var crossed = binding;
    crossed.receipts[0] ^= 1;
    try t.expectError(error.ConflictingHandoff, Fixture.read(authority, crossed, &.{ meta, origin, source, success, rejected }));
    try t.expectError(error.InvalidGroupStateSnapshot, Fixture.inspect(authority, &.{ meta, origin, success }, null));
    const rejected_only = try Fixture.read(authority, binding, &.{ meta, origin, source, rejected });
    try t.expectEqual(0, rejected_only.last_success_index);
    try rejected_only.require(floor.namespace, floor.index, floor.term);
    try t.expectError(error.InvalidGroupStateSnapshot, Fixture.read(authority, binding, &.{ meta, origin, success }));
    try t.expectError(error.InvalidGroupStateSnapshot, Fixture.read(authority, binding, &.{ meta, origin, source, rejected, success }));
    try t.expectError(error.InvalidGroupStateSnapshot, Fixture.read(authority, binding, &.{ meta, origin, source, success, success }));
    try t.expectError(error.InvalidGroupStateSnapshot, Fixture.read(authority, binding, &.{ meta, origin, success, source }));
    imported_bytes[8] ^= 1;
    try t.expectError(error.InvalidGroupStateSnapshot, Fixture.read(authority, binding, &.{ meta, origin, source }));
    imported_bytes[8] ^= 1;
    local_result.index = through + 1;
    _ = local_result.encode(&rejected_bytes);
    try t.expectError(error.InvalidGroupStateSnapshot, Fixture.read(authority, binding, &.{ meta, origin, source, rejected }));
    local_result.index = 8;
    local_result.outcome = @splat(0xff);
    _ = local_result.encode(&rejected_bytes);
    try t.expectError(error.InvalidGroupStateSnapshot, Fixture.read(authority, binding, &.{ meta, origin, source, rejected }));
}

test "data raft apply store verifies transfer keys only after the complete scoped payload" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"transfer","keys":[{"id":"transfer","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "keys.json", a);
    defer a.free(path);
    try tmp.dir.writeFile(io, .{ .sub_path = "journal.json", .data = "outer keyring" });
    const journal = try tmp.dir.realPathFileAlloc(io, "journal.json", a);
    defer a.free(journal);
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = path };
    const authority: Authority = .{ .scope = @splat(0x41), .provider = ring.provider() };
    var output = std.Io.Writer.Allocating.init(a);
    defer output.deinit();
    var sealed = try authority.start(a, io, 17, 29, &output.writer);
    defer sealed.stream.deinit(a);
    const body = try shard_state.encodeGroupStateSnapshot(a, .{ .start = "a", .end = "z" }, &.{.{ .key = "k", .value = "row" }}, &.{});
    defer a.free(body);
    try sealed.stream.interface.writeAll(body);
    try sealed.stream.finish();
    const encoded = output.written();
    var reader: std.Io.Reader = .fixed(encoded);
    const options: RetainedCheckpoint.Options = .{
        .journal = journal,
        .transfer = .{ .keyring = path, .scope = authority.scope },
    };
    var audit = try RetainedCheckpoint.begin(a, io, .raft, options);
    defer audit.deinit();
    try std.testing.expectError(error.InvalidSnapshot, audit.report(false));
    try audit.verifyTransfer(17, 29, 3, &reader, "", encoded.len);
    const report = (try audit.report(false)).?;
    try std.testing.expectEqual(29, report.index);
    try std.testing.expectEqualStrings("transfer", report.payload_key_id);
    try std.testing.expectEqualStrings("aes256-gcm", report.transfer_ciphers.payload.cipher);
    try std.testing.expect(report.transfer_ciphers.primary == null and report.transfer_ciphers.frozen == null and report.transfer_ciphers.witness == null);
    try std.testing.expect(report.witness_key_id == null);
    try std.testing.expect(report.primary_key_id == null and report.frozen_key_id == null);
    var rejected = try RetainedCheckpoint.begin(a, io, .quepaxa, options);
    defer rejected.deinit();
    reader = .fixed(encoded);
    try std.testing.expectError(error.InvalidApplicationSnapshot, rejected.verifyTransfer(17, 29, 3, &reader, "", encoded.len));
    try std.testing.expectError(error.InvalidSnapshot, rejected.report(false));
    var invalid = try RetainedCheckpoint.begin(a, io, .raft, options);
    defer invalid.deinit();
    reader = .fixed(encoded);
    try std.testing.expectError(error.CorruptInput, invalid.verifyTransfer(18, 29, 3, &reader, "", encoded.len));
    reader = .fixed(encoded);
    try std.testing.expectError(error.CorruptInput, invalid.verifyTransfer(17, 30, 3, &reader, "", encoded.len));
    reader = .fixed(encoded);
    try std.testing.expectError(error.BackupExpansionLimitExceeded, invalid.verifyTransfer(17, 29, 3, &reader, "", 1));
    reader = .fixed(encoded);
    try std.testing.expectError(error.InvalidSnapshot, invalid.verifyTransfer(17, 29, 3, &reader, "extra", encoded.len));
    reader = .fixed(encoded[0 .. encoded.len - 1]);
    try std.testing.expectError(error.EndOfStream, invalid.verifyTransfer(17, 29, 3, &reader, "", encoded.len));
    encoded[encoded.len - 1] ^= 1;
    reader = .fixed(encoded);
    try std.testing.expectError(error.InvalidEncryptedBackup, invalid.verifyTransfer(17, 29, 3, &reader, "", encoded.len));
    encoded[encoded.len - 1] ^= 1;
    // A replacement with identical material still changes the generation.
    var pending = try RetainedCheckpoint.begin(a, io, .raft, options);
    defer pending.deinit();
    try tmp.dir.writeFile(io, .{ .sub_path = "replacement.json", .data =
        \\{"active":"transfer","keys":[{"id":"transfer","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    try tmp.dir.rename("replacement.json", tmp.dir, "keys.json", io);
    try std.testing.expectError(error.SourceFileChanged, audit.report(false));
    reader = .fixed(encoded);
    try std.testing.expectError(error.SourceFileChanged, pending.verifyTransfer(17, 29, 3, &reader, "", encoded.len));
    try std.testing.expect(pending.keys == null);
}

test "data raft apply store verifies transfer keys and pins Raft and QuePaxa journals through publication" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // Only the file generation is consulted here. Envelope authentication
    // decides whether a rewrap changed the candidate or verified a retry.
    try tmp.dir.writeFile(io, .{ .sub_path = "current", .data = "mounted" });
    try tmp.dir.writeFile(io, .{ .sub_path = "successor", .data = "mounted" });
    const current = try tmp.dir.realPathFileAlloc(io, "current", a);
    defer a.free(current);
    const successor = try tmp.dir.realPathFileAlloc(io, "successor", a);
    defer a.free(successor);
    const rotation: RetainedCheckpoint.Options = .{ .journal = current, .replacement = successor };
    try t.expectError(error.InvalidConfiguration, RetainedCheckpoint.begin(a, io, .raft, .{}));
    const portable: RetainedCheckpoint.Transfer = .{ .keyring = current, .scope = @splat(1) };
    try t.expectError(error.InvalidConfiguration, RetainedCheckpoint.begin(a, io, .raft, .{ .transfer = portable }));
    var inner = try RetainedCheckpoint.beginRaftTransfer(a, io, portable);
    defer inner.deinit();
    try t.expectError(error.InvalidSnapshot, inner.requireStable(false));
    try t.expectError(error.InvalidConfiguration, RetainedCheckpoint.begin(a, io, .quepaxa, .{}));
    try t.expectError(error.InvalidConfiguration, RetainedCheckpoint.begin(a, io, .quepaxa, rotation));
    var history = try RetainedCheckpoint.begin(a, io, .quepaxa, .{ .journal = current });
    defer history.deinit();
    var snapshot = try RetainedCheckpoint.begin(a, io, .raft, .{ .journal = current });
    defer snapshot.deinit();
    var candidate = try RetainedCheckpoint.begin(a, io, .raft, rotation);
    defer candidate.deinit();
    try history.requireStable(false);
    try snapshot.requireStable(false);
    try candidate.requireStable(true);
    try tmp.dir.rename("current", tmp.dir, "retired", io);
    try t.expectError(error.SourceFileChanged, history.requireStable(false));
    try t.expectError(error.SourceFileChanged, snapshot.requireStable(false));
    try t.expectError(error.SourceFileChanged, candidate.requireStable(true));

    // The predecessor is no longer mounted after a completed rotation.
    var retry = try RetainedCheckpoint.begin(a, io, .raft, rotation);
    defer retry.deinit();
    try retry.requireStable(false);
    try t.expectError(error.SourceFileChanged, retry.requireStable(true));
    try tmp.dir.rename("retired", tmp.dir, "successor", io);
    try t.expectError(error.SourceFileChanged, retry.requireStable(false));
}
