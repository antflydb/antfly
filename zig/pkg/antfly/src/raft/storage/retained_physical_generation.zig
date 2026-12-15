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

//! Key dependency audit for one stopped physical managed cohort generation.

const std = @import("std");
const local = @import("antfly_local_sources");
const cohort = @import("retained_cohort_evidence.zig");
const checkpoint = @import("../../data/storage/managed_apply_snapshot.zig");
const projection = @import("../../data/storage/apply_store.zig");
const record = local.common_secret_record;
const directory_key = local.common_directory_key;
const lsm_wal = local.storage_lsm_backend_wal;
const manifest_set = local.storage_lsm_backend_manifest_set;
const run_cipher = local.storage_lsm_backend_run_cipher;
const A = std.mem.Allocator;
const Sha256 = std.crypto.hash.sha2.Sha256;

pub const descriptor_limit = 1024 * 1024;
const member_limit = 65536;
const snap_prefix = "snapshots/";

pub const CutIdentity = struct {
    term: u64,
    index: u64,
    donor: u64,

    fn cut(self: CutIdentity, group: u64, digest: [32]u8) checkpoint.CohortCut {
        return .{ .group = group, .term = self.term, .index = self.index, .donor = self.donor, .cohort = digest };
    }

    fn validate(self: CutIdentity) !void {
        if (self.term == 0 or self.index == 0 or self.donor == 0) return error.InvalidManagedApplyIdentity;
    }
};

pub const SnapshotMember = struct {
    path: []const u8,
    cut: CutIdentity,
};

/// Old checkpoint sequences are no longer in the live descriptor. A pin
/// selects the key derivation input only. Paths are matched against the
/// trusted walk and are never opened from this inventory.
pub const HistoricalCheckpoint = struct {
    path: []const u8,
    sequence: u64,
};

fn writeDescriptor(desc: anytype, writer: anytype) !void {
    try writer.beginObject();
    inline for (@typeInfo(@TypeOf(desc)).@"struct".field_names) |field| {
        if (!std.mem.eql(u8, field, "historical_checkpoints") or desc.historical_checkpoints.len != 0) {
            try writer.objectField(field);
            try writer.write(@field(desc, field));
        }
    }
    try writer.endObject();
}

pub const Descriptor = struct {
    group: u64,
    wal_owner: []const u8,
    apply_scope: []const u8,
    primary_binding: []const u8,
    file_id: []const u8,
    kind: PrimaryKind,
    cohort: []const u8,
    scope: []const u8,
    base_cut: CutIdentity,
    snapshots: []const SnapshotMember,
    historical_checkpoints: []const HistoricalCheckpoint = &.{},

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writeDescriptor(self, writer);
    }
};

pub const OrdinaryDescriptor = struct {
    group: u64,
    wal_owner: []const u8,
    apply_scope: []const u8,
    cohort: ?[]const u8 = null,
    scope: ?[]const u8 = null,
    snapshots: []const SnapshotMember,
    historical_checkpoints: []const HistoricalCheckpoint = &.{},

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writeDescriptor(self, writer);
    }
};

pub const OrdinaryInput = struct {
    path: []const u8,
    descriptor: OrdinaryDescriptor,
    directory_keyring: []const u8,
    transfer_keyring: ?[]const u8,
    max_bytes: u64,
    audit_wal_ciphers: bool = false,
    audit_manifest_ciphers: bool = false,
    audit_run_ciphers: bool = false,
};

pub const Input = struct {
    path: []const u8,
    descriptor: Descriptor,
    directory_keyring: []const u8,
    field_keyring: []const u8,
    transfer_keyring: []const u8,
    max_bytes: u64,
    audit_wal_ciphers: bool = false,
    audit_manifest_ciphers: bool = false,
    audit_run_ciphers: bool = false,
};

pub const PrimaryInput = struct {
    path: []const u8,
    primary_binding: [32]u8,
    file_id: [16]u8,
    kind: PrimaryKind,
    directory_keyring: []const u8,
    field_keyring: []const u8,
    max_bytes: u64,
};

pub const PrimaryKind = enum { document, relational };

/// Verify an independently retained, stopped primary even when its Raft
/// WAL and apply directories were copied elsewhere.
pub fn verifyPrimary(a: A, io: std.Io, input: PrimaryInput) ![]u8 {
    const source = try std.Io.Dir.cwd().openFile(io, input.path, .{ .follow_symlinks = false, .allow_directory = false });
    defer source.close(io);
    const before = try source.stat(io);
    if (before.kind != .file) return error.UnsupportedSnapshotFormat;
    if (before.size > input.max_bytes) return error.BackupInputLimitExceeded;
    const digest = try hashFile(io, source, before.size);

    var directories: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = input.directory_keyring };
    var fields: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = input.field_keyring };
    const keys = try local.storage_lite_protected_documents.auditReplicaKeys(a, io, input.path, .{
        .binding = input.primary_binding,
        .file_id = input.file_id,
        .relational = input.kind == .relational,
        .file_keys = directories.provider(),
        .field_keys = fields.provider(),
    });
    defer keys.deinit(a);

    const after = try std.Io.Dir.cwd().statFile(io, input.path, .{ .follow_symlinks = false });
    if (!sameVersion(before, after) or !sameVersion(before, try source.stat(io))) return error.SourceFileChanged;
    return std.json.Stringify.valueAlloc(a, .{
        .format = "raft_managed_primary",
        .sha256 = std.fmt.bytesToHex(digest, .lower),
        .primary_binding = std.fmt.bytesToHex(input.primary_binding, .lower),
        .file_id = std.fmt.bytesToHex(input.file_id, .lower),
        .kind = @tagName(input.kind),
        .primary_file = .{
            .key_dependency = keys.file.describe(.file),
            .wrapping_key_id = keys.file.key_id,
            .cipher = keys.file_cipher.name(),
            .envelope_cipher = keys.file_envelope_cipher.name(),
            .scope_cipher = keys.file.cipher.name(),
        },
        .primary_field = .{
            .key_dependency = keys.field.describe(.field),
            .wrapping_key_id = keys.field.key_id,
            .cipher = keys.field.cipher.name(),
            .value_cipher = keys.field_value_cipher.name(),
        },
    }, .{});
}

const Wrapper = struct {
    key_dependency: record.KeyDependency.Descriptor,
    role: []const u8,
    wrapping_key_id: []const u8,
    path: []const u8,
    cipher: []const u8,
    envelope_cipher: ?[]const u8 = null,
    scope_cipher: ?[]const u8 = null,
    value_cipher: ?[]const u8 = null,

    fn authenticatedManifest(path: []const u8, encoded: []const u8) !Wrapper {
        const view = try record.decode(encoded);
        const dep: record.KeyDependency = .{ .identity = view.identity, .key_id = view.key_id, .cipher = view.cipher };
        return .{ .role = "cohort_manifest", .path = path, .wrapping_key_id = view.key_id, .cipher = view.cipher.name(), .key_dependency = dep.describe(.raft_manifest) };
    }

    pub fn jsonStringify(self: Wrapper, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(Wrapper).@"struct".field_names) |field| {
            const value = @field(self, field);
            if (@typeInfo(@TypeOf(value)) != .optional or value != null) {
                try writer.objectField(field);
                try writer.write(value);
            }
        }
        try writer.endObject();
    }
};

const Member = struct {
    path: []const u8,
    stat: std.Io.File.Stat,
    sha256: [32]u8,
};

const WalCipherEvidence = struct {
    segments: usize = 0,
    aes256_gcm_records: u64 = 0,
    xchacha20_poly1305_records: u64 = 0,
};

const RunCipherEvidence = struct {
    aes256_gcm_files: usize = 0,
    chacha20_poly1305_files: usize = 0,
};

const ManifestCipherEvidence = struct {
    journals: usize = 0,
    checkpoints: usize = 0,
    sealed_manifests: usize = 0,
    // Standalone sealed manifests use the WAL suite. Journal edits and
    // paged checkpoints use the run suite with a shorter ChaCha nonce.
    xchacha20_poly1305_frames: u64 = 0,
    unverified_checkpoints: usize = 0,
    links: usize = 0,
    aes256_gcm_frames: u64 = 0,
    chacha20_poly1305_frames: u64 = 0,

    fn add(self: *ManifestCipherEvidence, evidence: manifest_set.CipherVerification) [32]u8 {
        self.aes256_gcm_frames += evidence.aes256_gcm_frames;
        self.chacha20_poly1305_frames += evidence.chacha20_poly1305_frames;
        return evidence.sha256;
    }
};

const Paths = struct {
    const wal = "raft-log/state-wal";
    const sentinel = "managed-apply/data-apply-store";
    const primary = "primary.aflite";
    const manifest = "cohort.manifest";
    apply_group: []const u8,

    fn init(a: A, group: u64) !Paths {
        return .{ .apply_group = try std.fmt.allocPrint(a, "managed-apply/data-apply-groups/group-{d}", .{group}) };
    }

    fn owners(self: Paths) [3][]const u8 {
        return .{ wal, sentinel, self.apply_group };
    }
};

pub fn verify(alloc: A, io: std.Io, input: Input) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const desc = input.descriptor;
    if (desc.group == 0 or desc.snapshots.len == 0 or desc.snapshots.len > member_limit) return error.InvalidManagedApplyIdentity;
    try local.common_secret_contract.validateName(desc.wal_owner);
    try desc.base_cut.validate();
    const apply_scope = try decodeHex(16, desc.apply_scope);
    const binding = try decodeHex(32, desc.primary_binding);
    const file_id = try decodeHex(16, desc.file_id);
    const cohort_digest = try decodeHex(32, desc.cohort);
    const transfer_scope = try decodeHex(16, desc.scope);
    const paths = try Paths.init(a, desc.group);
    const expected_snapshots = try inventorySnapshots(a, desc.snapshots);

    const root = try std.Io.Dir.cwd().openDir(io, input.path, .{ .iterate = true, .follow_symlinks = false });
    defer root.close(io);
    const before = try root.stat(io);
    var directories: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = input.directory_keyring };
    var fields: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = input.field_keyring };
    var transfer: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = input.transfer_keyring };
    var scan: Scan = .{
        .a = a,
        .scratch = alloc,
        .io = io,
        .path = input.path,
        .paths = paths,
        .expected_snapshots = expected_snapshots,
        .snapshot_keys = .{
            .group = desc.group,
            .wal_owner = desc.wal_owner,
            .cohort_digest = cohort_digest,
            .scope = transfer_scope,
            .directory_keyring = input.directory_keyring,
            .transfer_keyring = input.transfer_keyring,
        },
        .remaining = input.max_bytes,
        .wal_ciphers = if (input.audit_wal_ciphers) .{} else null,
        .manifest_ciphers = if (input.audit_manifest_ciphers or desc.historical_checkpoints.len != 0) .{} else null,
        .run_ciphers = if (input.audit_run_ciphers) .{} else null,
    };
    defer scan.deinit();
    try scan.pinHistoricalCheckpoints(desc.historical_checkpoints);
    try scan.auditOwnerDirectories(root, desc.group, desc.wal_owner, apply_scope, directories.provider());
    try scan.auditManifest(root, desc.base_cut.cut(desc.group, cohort_digest), .{ .scope = transfer_scope, .provider = transfer.provider() });
    try scan.walk(root, "");
    const primary_member = for (scan.members.items) |member| {
        if (std.mem.eql(u8, member.path, Paths.primary)) break member;
    } else return error.InvalidManagedApplyIdentity;
    const primary_path = try std.fs.path.join(a, &.{ input.path, Paths.primary });
    const primary = try local.storage_lite_protected_documents.auditReplicaKeys(a, io, primary_path, .{
        .binding = binding,
        .file_id = file_id,
        .relational = desc.kind == .relational,
        .file_keys = directories.provider(),
        .field_keys = fields.provider(),
    });
    defer primary.deinit(a);
    try scan.wrappers.appendSlice(a, &.{
        .{
            .role = "primary_file",
            .key_dependency = primary.file.describe(.file),
            .wrapping_key_id = primary.file.key_id,
            .path = primary_member.path,
            .cipher = primary.file_cipher.name(),
            .envelope_cipher = primary.file_envelope_cipher.name(),
            .scope_cipher = primary.file.cipher.name(),
        },
        .{
            .role = "primary_field",
            .key_dependency = primary.field.describe(.field),
            .wrapping_key_id = primary.field.key_id,
            .path = primary_member.path,
            .cipher = primary.field.cipher.name(),
            .value_cipher = primary.field_value_cipher.name(),
        },
    });

    const digest = try scan.finishDigest(root, before, "antfly/raft/retained-physical-generation/v1\x00");

    return std.json.Stringify.valueAlloc(alloc, .{
        .format = "raft_physical_generation",
        .sha256 = std.fmt.bytesToHex(digest, .lower),
        .descriptor = desc,
        .wrappers = scan.wrappers.items,
        .files = scan.members.items.len,
        .wal_ciphers = scan.wal_ciphers,
        .manifest_ciphers = scan.manifest_ciphers,
        .run_ciphers = scan.run_ciphers,
    }, .{});
}

/// Audit the ordinary node's three scoped storage trees. Rotation
/// artifacts and the original primary are independently retained copies.
pub fn verifyOrdinary(alloc: A, io: std.Io, input: OrdinaryInput) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const desc = input.descriptor;
    if (desc.group == 0 or desc.snapshots.len > member_limit) return error.InvalidManagedApplyIdentity;
    try local.common_secret_contract.validateName(desc.wal_owner);
    const apply_scope = try decodeHex(16, desc.apply_scope);
    const snapshot_keys: ?SnapshotKeys = if (desc.snapshots.len != 0) .{
        .group = desc.group,
        .wal_owner = desc.wal_owner,
        .cohort_digest = try decodeHex(32, desc.cohort orelse return error.InvalidSnapshot),
        .scope = try decodeHex(16, desc.scope orelse return error.InvalidSnapshot),
        .directory_keyring = input.directory_keyring,
        .transfer_keyring = input.transfer_keyring orelse return error.InvalidSnapshot,
    } else null;
    if (snapshot_keys == null and (desc.cohort != null or desc.scope != null)) return error.InvalidSnapshot;

    const root = try std.Io.Dir.cwd().openDir(io, input.path, .{ .follow_symlinks = false });
    defer root.close(io);
    const before = try root.stat(io);
    var directories: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = input.directory_keyring };
    var scan: Scan = .{
        .a = a,
        .scratch = alloc,
        .io = io,
        .path = input.path,
        .paths = try Paths.init(a, desc.group),
        .expected_snapshots = try inventorySnapshots(a, desc.snapshots),
        .snapshot_keys = snapshot_keys,
        .remaining = input.max_bytes,
        .wal_ciphers = if (input.audit_wal_ciphers) .{} else null,
        .manifest_ciphers = if (input.audit_manifest_ciphers or desc.historical_checkpoints.len != 0) .{} else null,
        .run_ciphers = if (input.audit_run_ciphers) .{} else null,
    };
    defer scan.deinit();
    try scan.pinHistoricalCheckpoints(desc.historical_checkpoints);
    const inspect_members = input.audit_wal_ciphers or scan.manifest_ciphers != null or input.audit_run_ciphers;
    if (inspect_members) try scan.auditOwnerDirectories(root, desc.group, desc.wal_owner, apply_scope, directories.provider());
    // Walk these paths relative to the retained node directory. Anything
    // under the scoped trees that lacks a known format fails the scan.
    for ([_][]const u8{ "raft-log", "managed-apply", "snapshots" }) |name| {
        const dir = try root.openDir(io, name, .{ .iterate = true, .follow_symlinks = false });
        defer dir.close(io);
        try scan.walk(dir, name);
    }
    if (!inspect_members) try scan.auditOwnerDirectories(root, desc.group, desc.wal_owner, apply_scope, directories.provider());
    const digest = try scan.finishDigest(root, before, "antfly/raft/retained-ordinary-state/v1\x00");
    return std.json.Stringify.valueAlloc(alloc, .{
        .format = "raft_ordinary_state",
        .sha256 = std.fmt.bytesToHex(digest, .lower),
        .descriptor = desc,
        .wrappers = scan.wrappers.items,
        .files = scan.members.items.len,
        .wal_ciphers = scan.wal_ciphers,
        .manifest_ciphers = scan.manifest_ciphers,
        .run_ciphers = scan.run_ciphers,
    }, .{});
}

fn inventorySnapshots(a: A, snapshots: []const SnapshotMember) !std.StringHashMapUnmanaged(CutIdentity) {
    var result: std.StringHashMapUnmanaged(CutIdentity) = .{};
    errdefer result.deinit(a);
    for (snapshots) |member| {
        try member.cut.validate();
        try validateSnapshotPath(a, member.path, member.cut);
        const entry = try result.getOrPut(a, member.path);
        if (entry.found_existing) return error.InvalidManagedApplyIdentity;
        entry.value_ptr.* = member.cut;
    }
    return result;
}

const SnapshotKeys = struct {
    group: u64,
    wal_owner: []const u8,
    cohort_digest: [32]u8,
    scope: [16]u8,
    directory_keyring: []const u8,
    transfer_keyring: []const u8,
};

const Scan = struct {
    a: A,
    scratch: A,
    io: std.Io,
    path: []const u8,
    paths: Paths,
    expected_snapshots: std.StringHashMapUnmanaged(CutIdentity),
    snapshot_keys: ?SnapshotKeys,
    remaining: u64,
    wrappers: std.ArrayList(Wrapper) = .empty,
    members: std.ArrayList(Member) = .empty,
    directories: std.ArrayList(struct { path: []const u8, stat: std.Io.Dir.Stat }) = .empty,
    visited: usize = 0,
    historical: std.StringHashMapUnmanaged(u64) = .{},
    wal_ciphers: ?WalCipherEvidence = null,
    manifest_ciphers: ?ManifestCipherEvidence = null,
    run_ciphers: ?RunCipherEvidence = null,
    run_buffer: ?[]u8 = null,
    owner_keys: [3]?lsm_wal.Protection = @splat(null),
    manifest_owners: [3]ManifestOwner = @splat(.{}),

    fn pinHistoricalCheckpoints(self: *Scan, pins: []const HistoricalCheckpoint) !void {
        if (pins.len > member_limit) return error.InvalidManifest;
        for (pins) |pin| {
            const entry = try self.historical.getOrPut(self.a, pin.path);
            if (entry.found_existing) return error.InvalidManifest;
            entry.value_ptr.* = pin.sequence;
        }
    }

    fn deinit(self: *Scan) void {
        if (self.run_buffer) |buffer| self.scratch.free(buffer);
        for (&self.owner_keys) |*owner| if (owner.*) |*key| {
            key.deinit();
        };
    }

    fn auditOwnerDirectories(self: *Scan, root: std.Io.Dir, group: u64, wal_owner: []const u8, apply_scope: [16]u8, provider: record.KeyProvider) !void {
        const apply_keys: projection.ManagedApplyKeys = .{ .node_scope = apply_scope, .io = self.io, .provider = provider };
        const keys = [_]directory_key.Managed{
            .{ .owner = wal_owner, .io = self.io, .provider = provider },
            try apply_keys.directory(self.a, null),
            try apply_keys.directory(self.a, group),
        };
        const roles = [_][]const u8{ "consensus_wal", "apply_sentinel", "apply_group" };
        for (self.paths.owners(), roles, keys, 0..) |path, role, managed, index| {
            const owner_key = &self.owner_keys[index];
            try self.auditDirectoryKey(root, path, role, managed, owner_key);
            if (self.manifest_ciphers != null) {
                const descriptor_path = try std.fs.path.join(self.a, &.{ path, "manifest.bin" });
                const key = if (owner_key.*) |*protection| protection else return error.InvalidManagedApplyIdentity;
                const raw = try self.readMember(self.scratch, root, descriptor_path, manifest_set.max_sealed_manifest_bytes);
                defer self.scratch.free(raw);
                if (manifest_set.isDescriptor(raw)) {
                    self.manifest_owners[index].descriptor = try manifest_set.decodeDescriptor(raw, key);
                } else {
                    const suite = try manifest_set.verifySealedManifestCipher(self.scratch, key, raw);
                    self.manifest_owners[index].sealed = true;
                    const counts = &self.manifest_ciphers.?;
                    counts.sealed_manifests += 1;
                    switch (suite) {
                        .aes256_gcm => counts.aes256_gcm_frames += 1,
                        .xchacha20_poly1305 => counts.xchacha20_poly1305_frames += 1,
                    }
                }
            }
        }
    }

    fn finishDigest(self: *Scan, root: std.Io.Dir, before: std.Io.Dir.Stat, domain: []const u8) ![32]u8 {
        if (self.expected_snapshots.count() != 0) return error.InvalidSnapshot;
        if (self.historical.count() != 0) return error.InvalidManifest;
        if (self.manifest_ciphers != null) for (self.manifest_owners) |owner| {
            if (!owner.sealed and (!owner.saw_checkpoint or !owner.saw_first_journal)) return error.InvalidManifest;
        };
        std.mem.sort(Member, self.members.items, {}, struct {
            fn lessThan(_: void, lhs: Member, rhs: Member) bool {
                return std.mem.lessThan(u8, lhs.path, rhs.path);
            }
        }.lessThan);
        var hash = Sha256.init(.{});
        hash.update(domain);
        for (self.members.items) |member| {
            const after = try root.statFile(self.io, member.path, .{ .follow_symlinks = false });
            if (!sameVersion(member.stat, after)) return error.SourceFileChanged;
            var sizes: [12]u8 = undefined;
            std.mem.writeInt(u32, sizes[0..4], @intCast(member.path.len), .big);
            std.mem.writeInt(u64, sizes[4..12], member.stat.size, .big);
            hash.update(&sizes);
            hash.update(member.path);
            hash.update(&member.sha256);
        }
        for (self.directories.items) |dir| {
            if (!sameVersion(dir.stat, try root.statFile(self.io, dir.path, .{ .follow_symlinks = false }))) return error.SourceFileChanged;
        }
        const root_after = try std.Io.Dir.cwd().statFile(self.io, self.path, .{ .follow_symlinks = false });
        if (!sameVersion(before, root_after)) return error.SourceFileChanged;
        return hash.finalResult();
    }

    fn auditDirectoryKey(self: *Scan, root: std.Io.Dir, path: []const u8, role: []const u8, managed: directory_key.Managed, owner_key: *?lsm_wal.Protection) !void {
        const member = try std.fs.path.join(self.a, &.{ path, directory_key.basename });
        const encoded = try self.readMember(self.a, root, member, directory_key.max_envelope_bytes);
        var dependency: record.KeyDependency = undefined;
        var material = try directory_key.unlock(managed, encoded, &dependency);
        defer material.deinit();
        if (material.index_format != .primary) return error.UnsupportedSnapshotFormat;
        if (self.wal_ciphers != null or self.manifest_ciphers != null or self.run_ciphers != null)
            owner_key.* = lsm_wal.Protection.initForManaged(self.io, &material);
        try self.wrappers.append(self.a, .{ .role = role, .path = member, .key_dependency = dependency.describe(.directory), .wrapping_key_id = dependency.key_id, .cipher = dependency.cipher.name() });
    }

    fn auditManifest(self: *Scan, root: std.Io.Dir, cut: checkpoint.CohortCut, transfer: checkpoint.Authority) !void {
        const encoded = try self.readMember(self.a, root, Paths.manifest, @import("snapshot_payload_store.zig").max_application_manifest_bytes);
        _ = try transfer.openCohortManifest(self.a, cut, encoded);
        try self.wrappers.append(self.a, try Wrapper.authenticatedManifest(Paths.manifest, encoded));
    }

    fn beginMember(self: *Scan, file: std.Io.File) !std.Io.File.Stat {
        const stat = try file.stat(self.io);
        if (stat.kind != .file) return error.UnsupportedSnapshotFormat;
        if (stat.size > self.remaining) return error.BackupInputLimitExceeded;
        self.remaining -= stat.size;
        return stat;
    }

    fn readMember(self: *Scan, allocator: A, dir: std.Io.Dir, path: []const u8, limit: u64) ![]u8 {
        const file = try dir.openFile(self.io, path, .{ .follow_symlinks = false, .allow_directory = false });
        defer file.close(self.io);
        const stat = try self.beginMember(file);
        if (stat.size > limit) return error.BackupInputLimitExceeded;
        const bytes = try allocator.alloc(u8, @intCast(stat.size));
        errdefer allocator.free(bytes);
        if (try file.readPositionalAll(self.io, bytes, 0) != bytes.len) return error.SourceFileChanged;
        var sha: [32]u8 = undefined;
        Sha256.hash(bytes, &sha, .{});
        try self.members.append(self.a, .{ .path = path, .stat = stat, .sha256 = sha });
        return bytes;
    }

    fn walk(self: *Scan, dir: std.Io.Dir, prefix: []const u8) anyerror!void {
        const before = try dir.stat(self.io);
        if (prefix.len != 0) try self.directories.append(self.a, .{ .path = prefix, .stat = before });
        var iter = dir.iterate();
        while (try iter.next(self.io)) |entry| {
            self.visited += 1;
            if (self.visited > member_limit) return error.BackupInputLimitExceeded;
            const path = if (prefix.len == 0) try self.a.dupe(u8, entry.name) else try std.fmt.allocPrint(self.a, "{s}/{s}", .{ prefix, entry.name });
            switch (entry.kind) {
                .directory => {
                    if (!self.allowsDirectory(path)) return error.UnsupportedSnapshotFormat;
                    const child = try dir.openDir(self.io, entry.name, .{ .iterate = true, .follow_symlinks = false });
                    defer child.close(self.io);
                    try self.walk(child, path);
                },
                .file => try self.auditMember(dir, entry.name, path),
                else => return error.UnsupportedSnapshotFormat,
            }
        }
        if (!sameVersion(before, try dir.stat(self.io))) return error.SourceFileChanged;
    }

    fn allowsDirectory(self: *const Scan, path: []const u8) bool {
        if (oneOf(path, &.{ "raft-log", "managed-apply", "managed-apply/data-apply-groups", "managed-apply/snapshot-spool", "snapshots", "snapshots/retained" })) return true;
        for (self.paths.owners()) |base| {
            if (std.mem.eql(u8, path, base)) return true;
            if (childOf(path, base)) |suffix| {
                if (oneOf(suffix, &.{ "runs", "wal", "wal/replay" })) return true;
            }
        }
        return false;
    }

    fn auditMember(self: *Scan, dir: std.Io.Dir, name: []const u8, path: []const u8) !void {
        if (oneOf(path, &.{ ".aflite-lease-publication.lock", "primary.aflite.aflite-lock", "primary.aflite.lock" })) return;
        if (std.mem.eql(u8, path, Paths.manifest)) return;

        const cut = self.expected_snapshots.fetchRemove(path);
        var wal_member: ?WalMember = null;
        var manifest_member: ?ManifestMember = null;
        var run_member: ?RunMember = null;
        if (cut == null and !std.mem.eql(u8, path, Paths.primary)) {
            for (self.paths.owners(), 0..) |base, owner| {
                if (childOf(path, base)) |child| {
                    if (oneOf(child, &.{ "writer.lock", "wal.lock", directory_key.basename })) {
                        return;
                    }
                    if (self.manifest_ciphers != null and std.mem.eql(u8, child, "manifest.bin")) return;
                    wal_member = try WalMember.parse(child, owner);
                    manifest_member = ManifestMember.parse(child, owner);
                    if (self.run_ciphers != null) run_member = try RunMember.parse(child, owner);
                    if (wal_member != null or manifest_member != null or knownLsmFile(child)) break;
                    return error.UnsupportedSnapshotFormat;
                }
            } else return error.UnsupportedSnapshotFormat;
        }

        const file = try dir.openFile(self.io, name, .{ .follow_symlinks = false, .allow_directory = false });
        defer file.close(self.io);
        const stat = try self.beginMember(file);
        const sha = if (cut) |expected|
            try self.auditSnapshot(expected.key, expected.value, stat.size)
        else if (wal_member != null and self.wal_ciphers != null)
            try self.auditWal(file, stat.size, wal_member.?)
        else if (manifest_member != null and self.manifest_ciphers != null)
            try self.auditLsmManifest(file, path, stat.size, manifest_member.?)
        else if (run_member) |run|
            try self.auditRun(file, stat.size, run)
        else
            try hashFile(self.io, file, stat.size);
        if (!sameVersion(stat, try file.stat(self.io))) return error.SourceFileChanged;
        try self.members.append(self.a, .{ .path = path, .stat = stat, .sha256 = sha });
    }

    fn auditRun(self: *Scan, file: std.Io.File, size: u64, member: RunMember) ![32]u8 {
        const owner = if (self.owner_keys[member.owner]) |*protection| protection else return error.InvalidManagedApplyIdentity;
        const protection = if (owner.runs) |*key| key else return error.InvalidManagedApplyIdentity;
        var input = file.reader(self.io, &.{});
        const source = local.segment_source.Source.borrowedFileReader(&input, size);
        if (self.run_buffer == null) self.run_buffer = try self.scratch.alloc(u8, run_cipher.batch_bytes);
        const evidence = try run_cipher.Reader.verifyCiphertext(source, protection, member.id, self.run_buffer.?);
        const counts = &self.run_ciphers.?;
        switch (evidence.suite) {
            .aes_256_gcm => counts.aes256_gcm_files += 1,
            .chacha20_poly1305 => counts.chacha20_poly1305_files += 1,
        }
        return evidence.sha256;
    }

    fn auditWal(self: *Scan, file: std.Io.File, size: u64, member: WalMember) ![32]u8 {
        const key = if (self.owner_keys[member.owner]) |*protection| protection else return error.InvalidManagedApplyIdentity;
        var buffer: [64 * 1024]u8 = undefined;
        var input = file.reader(self.io, &buffer);
        const evidence = try lsm_wal.verifyRetainedSegment(self.scratch, &input.interface, size, key, member.lane, member.segment);
        const counts = &self.wal_ciphers.?;
        counts.segments += 1;
        counts.aes256_gcm_records += evidence.aes256_gcm_records;
        counts.xchacha20_poly1305_records += evidence.xchacha20_poly1305_records;
        return evidence.sha256;
    }

    fn auditLsmManifest(self: *Scan, file: std.Io.File, path: []const u8, size: u64, member: ManifestMember) ![32]u8 {
        const key = if (self.owner_keys[member.owner]) |*protection| protection else return error.InvalidManagedApplyIdentity;
        const owner = &self.manifest_owners[member.owner];
        const descriptor = owner.descriptor orelse return error.InvalidManifest;
        const counts = &self.manifest_ciphers.?;
        var buffer: [64 * 1024]u8 = undefined;
        var input = file.reader(self.io, &buffer);
        switch (member.kind) {
            .journal => {
                const is_first = member.id == descriptor.first_segment;
                if (is_first and owner.saw_first_journal) return error.InvalidManifest;
                const expected = if (is_first) std.math.add(u64, descriptor.sequence, 1) catch return error.InvalidManifest else null;
                const evidence = try manifest_set.verifyJournalCiphertext(&input.interface, size, key, member.id, expected);
                if (is_first) owner.saw_first_journal = true;
                counts.journals += 1;
                return counts.add(evidence);
            },
            .checkpoint => {
                const current = member.id == descriptor.checkpoint;
                const sequence = if (current) descriptor.sequence else if (self.historical.fetchRemove(path)) |pin| pin.value else {
                    counts.unverified_checkpoints += 1;
                    return hashFile(self.io, file, size);
                };
                if (current and owner.saw_checkpoint) return error.InvalidManifest;
                const source = local.segment_source.Source.borrowedFileReader(&input, size);
                const evidence = try manifest_set.verifyCheckpointCiphertext(self.scratch, source, key, member.id, sequence);
                if (current) owner.saw_checkpoint = true;
                counts.checkpoints += 1;
                return counts.add(evidence);
            },
            .next => {
                const length = manifest_set.segmentHeaderLen(key);
                if (size != length) return error.InvalidManifest;
                const raw = buffer[0..length];
                if (try file.readPositionalAll(self.io, raw, 0) != length) return error.SourceFileChanged;
                try manifest_set.verifyRetainedLink(raw, key, member.id);
                counts.links += 1;
                var digest: [32]u8 = undefined;
                Sha256.hash(raw, &digest, .{});
                return digest;
            },
        }
    }

    fn auditSnapshot(self: *Scan, path: []const u8, expected: CutIdentity, size: u64) ![32]u8 {
        const keys = self.snapshot_keys orelse return error.InvalidSnapshot;
        const absolute = try std.fs.path.join(self.a, &.{ self.path, path });
        const report = try cohort.verify(self.scratch, self.io, .{
            .path = absolute,
            .owner = keys.wal_owner,
            .keyring = keys.directory_keyring,
            .transfer_keyring = keys.transfer_keyring,
            .cut = expected.cut(keys.group, keys.cohort_digest),
            .scope = keys.scope,
            .max_bytes = size,
        });
        defer self.scratch.free(report);
        const Dependency = struct { key_dependency: record.KeyDependency.Descriptor, cipher: []const u8, envelope_cipher: ?[]const u8 = null };
        const Evidence = struct {
            sha256: []const u8,
            snapshot: Dependency,
            manifest: Dependency,
            projection: Dependency,
            primary: Dependency,
        };
        // The scratch report is released after this call. Own all decoded
        // strings in the scan arena, including nested envelope identities.
        const verified = try std.json.parseFromSliceLeaky(Evidence, self.a, report, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
        inline for (.{ "snapshot", "manifest", "projection", "primary" }) |role| {
            const part = @field(verified, role);
            try self.wrappers.append(self.a, .{
                .role = role,
                .key_dependency = part.key_dependency,
                .wrapping_key_id = part.key_dependency.key_reference,
                .cipher = part.cipher,
                .envelope_cipher = part.envelope_cipher,
                .path = path,
            });
        }
        return decodeHex(32, verified.sha256);
    }
};

fn hashFile(io: std.Io, file: std.Io.File, size: u64) ![32]u8 {
    var hash = Sha256.init(.{});
    var buffer: [64 * 1024]u8 = undefined;
    var offset: u64 = 0;
    while (offset < size) {
        const bytes = buffer[0..@min(buffer.len, size - offset)];
        if (try file.readPositionalAll(io, bytes, offset) != bytes.len) return error.SourceFileChanged;
        hash.update(bytes);
        offset += bytes.len;
    }
    return hash.finalResult();
}

fn childOf(path: []const u8, parent: []const u8) ?[]const u8 {
    return if (path.len > parent.len + 1 and path[parent.len] == '/' and std.mem.startsWith(u8, path, parent))
        path[parent.len + 1 ..]
    else
        null;
}

fn oneOf(path: []const u8, names: []const []const u8) bool {
    for (names) |name| if (std.mem.eql(u8, name, path)) return true;
    return false;
}

fn numbered(name: []const u8, suffix: []const u8) bool {
    if (name.len <= suffix.len or !std.mem.endsWith(u8, name, suffix)) return false;
    for (name[0 .. name.len - suffix.len]) |digit| if (!std.ascii.isDigit(digit)) return false;
    return true;
}

fn knownLsmFile(path: []const u8) bool {
    if (oneOf(path, &.{ "manifest.bin", "wal.protection", "wal/index", "wal/checkpoint.index", "wal/replay.index", "wal/replay.segments", "wal/replay-main.segments" })) return true;
    if (childOf(path, "runs")) |name| return numbered(name, ".tbl");
    return false;
}

const ManifestOwner = struct {
    descriptor: ?manifest_set.Descriptor = null,
    sealed: bool = false,
    saw_checkpoint: bool = false,
    saw_first_journal: bool = false,
};

const ManifestMember = struct {
    owner: usize,
    kind: manifest_set.Kind,
    id: u64,

    fn parse(path: []const u8, owner: usize) ?ManifestMember {
        if (std.mem.indexOfScalar(u8, path, '/') != null) return null;
        const member = manifest_set.identify(path) orelse return null;
        if (member.id == 0) return null;
        const digits = path["manifest-".len .. path.len - @tagName(member.kind).len - 1];
        for (digits) |byte| if (!std.ascii.isDigit(byte)) return null;
        return .{ .owner = owner, .kind = member.kind, .id = member.id };
    }
};

const WalMember = struct {
    owner: usize,
    lane: lsm_wal.Lane,
    segment: u64,

    fn parse(path: []const u8, owner: usize) !?WalMember {
        const replay = childOf(path, "wal/replay");
        const name = replay orelse childOf(path, "wal") orelse return null;
        if (!numbered(name, ".log")) return null;
        const segment = std.fmt.parseInt(u64, name[0 .. name.len - ".log".len], 10) catch return error.UnsupportedSnapshotFormat;
        if (segment == 0) return error.UnsupportedSnapshotFormat;
        return .{ .owner = owner, .lane = if (replay != null) .changefeed else .main, .segment = segment };
    }
};

const RunMember = struct {
    owner: usize,
    id: u64,

    fn parse(path: []const u8, owner: usize) !?RunMember {
        const name = childOf(path, "runs") orelse return null;
        if (!numbered(name, ".tbl")) return null;
        const id = std.fmt.parseInt(u64, name[0 .. name.len - ".tbl".len], 10) catch return error.UnsupportedSnapshotFormat;
        if (id == 0) return error.UnsupportedSnapshotFormat;
        return .{ .owner = owner, .id = id };
    }
};

fn validateSnapshotPath(a: A, path: []const u8, cut: CutIdentity) !void {
    if (std.mem.startsWith(u8, path, snap_prefix ++ "retained/")) {
        const name = path[(snap_prefix ++ "retained/").len..];
        if (name.len != 69 or !std.mem.endsWith(u8, name, ".snap")) return error.UnsupportedSnapshotFormat;
        _ = try decodeHex(32, name[0..64]);
        return;
    }
    const expected = try std.fmt.allocPrint(a, snap_prefix ++ "state-{d}-{d}.snap", .{ cut.index, cut.term });
    defer a.free(expected);
    if (!std.mem.eql(u8, path, expected)) return error.UnsupportedSnapshotFormat;
}

fn decodeHex(comptime len: usize, bytes: []const u8) ![len]u8 {
    if (bytes.len != len * 2) return error.InvalidManagedApplyIdentity;
    var result: [len]u8 = undefined;
    for (bytes) |byte| if (!std.ascii.isDigit(byte) and (byte < 'a' or byte > 'f')) return error.InvalidManagedApplyIdentity;
    _ = try std.fmt.hexToBytes(&result, bytes);
    if (std.mem.allEqual(u8, &result, 0)) return error.InvalidManagedApplyIdentity;
    return result;
}

fn sameVersion(before: std.Io.File.Stat, after: std.Io.File.Stat) bool {
    return before.kind == after.kind and before.inode == after.inode and before.size == after.size and
        std.meta.eql(before.mtime, after.mtime) and std.meta.eql(before.ctime, after.ctime);
}

test "retained ordinary Raft state audits all three owners and rejects unlisted files" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const keyring_path = try std.fs.path.join(a, &.{ root, "keys.json" });
    defer a.free(keyring_path);
    const node = try std.fs.path.join(a, &.{ root, "node-4" });
    defer a.free(node);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"wal-key","keys":[
        \\{"id":"wal-key","key":"0101010101010101010101010101010101010101010101010101010101010101"},
        \\{"id":"sentinel-key","key":"0202020202020202020202020202020202020202020202020202020202020202"},
        \\{"id":"apply-key","key":"0303030303030303030303030303030303030303030303030303030303030303"}]}
    });
    const group = 31;
    const apply_scope = @as([16]u8, @splat(9));
    const scope_hex = std.fmt.bytesToHex(apply_scope, .lower);
    const input: OrdinaryInput = .{
        .path = node,
        .descriptor = .{
            .group = group,
            .wal_owner = "ordinary-consensus-wal",
            .apply_scope = &scope_hex,
            .snapshots = &.{},
        },
        .directory_keyring = keyring_path,
        .transfer_keyring = null,
        .max_bytes = 1 << 20,
    };
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = keyring_path };
    const apply_keys: projection.ManagedApplyKeys = .{ .io = io, .provider = ring.provider(), .node_scope = apply_scope };
    const sentinel = try apply_keys.directory(a, null);
    defer a.free(sentinel.owner);
    const projection_key = try apply_keys.directory(a, group);
    defer a.free(projection_key.owner);
    var material = try directory_key.Material.create(io);
    defer material.deinit();
    const owners = [_]struct { dir: []const u8, key: []const u8, managed: directory_key.Managed }{
        .{ .dir = "node-4/raft-log/state-wal", .key = "wal-key", .managed = .{ .io = io, .owner = input.descriptor.wal_owner, .provider = ring.provider() } },
        .{ .dir = "node-4/managed-apply/data-apply-store", .key = "sentinel-key", .managed = sentinel },
        .{ .dir = "node-4/managed-apply/data-apply-groups/group-31", .key = "apply-key", .managed = projection_key },
    };
    for (owners) |owner| {
        try tmp.dir.createDirPath(io, owner.dir);
        var dir = try tmp.dir.openDir(io, owner.dir, .{});
        defer dir.close(io);
        ring.wrapping_key_id = owner.key;
        const envelope = try material.wrap(a, io, owner.managed);
        defer a.free(envelope);
        try dir.writeFile(io, .{ .sub_path = directory_key.basename, .data = envelope });
        try dir.writeFile(io, .{ .sub_path = "manifest.bin", .data = "retained bytes" });
    }
    try tmp.dir.createDirPath(io, "node-4/snapshots");
    try tmp.dir.createDirPath(io, "node-4/cohort-rotation");
    try tmp.dir.writeFile(io, .{ .sub_path = "node-4/cohort-rotation/independent", .data = "separate copy" });

    const report = try verifyOrdinary(a, io, input);
    defer a.free(report);
    const Result = struct { format: []const u8, wrappers: []const Wrapper, files: usize };
    const parsed = try std.json.parseFromSlice(Result, a, report, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    try std.testing.expectEqualStrings("raft_ordinary_state", parsed.value.format);
    try std.testing.expectEqual(@as(usize, 6), parsed.value.files);
    try std.testing.expectEqual(@as(usize, 3), parsed.value.wrappers.len);
    for (parsed.value.wrappers, owners) |wrapper, owner| {
        try std.testing.expectEqualStrings(owner.key, wrapper.wrapping_key_id);
        try std.testing.expectEqualStrings(owner.key, wrapper.key_dependency.key_reference);
        try std.testing.expectEqualStrings(owner.managed.owner, wrapper.key_dependency.member);
        try std.testing.expectEqual(.directory, wrapper.key_dependency.role);
        try std.testing.expectEqualStrings(wrapper.cipher, wrapper.key_dependency.cipher);
        try std.testing.expectEqualStrings("xchacha20-poly1305", wrapper.cipher);
    }

    var memory = local.storage_lsm_backend_storage_io.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    const memory_root = "/retained-consensus";
    try storage.createDirPath(memory_root);
    var wal_key = lsm_wal.Protection.initForManaged(io, &material);
    defer wal_key.deinit();
    var state: local.storage_lsm_backend_state.State = .{};
    defer state.deinit(a);
    try state.upsert(a, .{}, "record", "value", false);
    for ([_]@TypeOf(wal_key.write_suite){ .xchacha20_poly1305, .aes256_gcm }, 1..) |suite, sequence| {
        wal_key.setWriteSuite(suite);
        _ = try lsm_wal.appendStateWithOptions(storage, a, memory_root, &state, true, .{ .protection = &wal_key });
        _ = try lsm_wal.appendReplay(storage, a, memory_root, sequence, "value", true, .{ .protection = &wal_key });
    }
    try tmp.dir.createDirPath(io, "node-4/raft-log/state-wal/wal/replay");
    const main_segment = "wal/00000000000000000001.log";
    const replay_segment = "wal/replay/00000000000000000001.log";
    const main_wire = try storage.readFileAlloc(a, memory_root ++ "/" ++ main_segment, 4096);
    defer a.free(main_wire);
    const replay_wire = try storage.readFileAlloc(a, memory_root ++ "/" ++ replay_segment, 4096);
    defer a.free(replay_wire);
    try tmp.dir.writeFile(io, .{ .sub_path = "node-4/raft-log/state-wal/" ++ main_segment, .data = main_wire });
    try tmp.dir.writeFile(io, .{ .sub_path = "node-4/raft-log/state-wal/" ++ replay_segment, .data = replay_wire });

    const EvidenceReport = struct { sha256: []const u8, wal_ciphers: ?WalCipherEvidence };
    const key_only = try verifyOrdinary(a, io, input);
    defer a.free(key_only);
    const key_report = try std.json.parseFromSlice(EvidenceReport, a, key_only, .{ .ignore_unknown_fields = true });
    defer key_report.deinit();
    var audit_input = input;
    audit_input.audit_wal_ciphers = true;
    const audited = try verifyOrdinary(a, io, audit_input);
    defer a.free(audited);
    const audit_report = try std.json.parseFromSlice(EvidenceReport, a, audited, .{ .ignore_unknown_fields = true });
    defer audit_report.deinit();
    try std.testing.expectEqualStrings(key_report.value.sha256, audit_report.value.sha256);
    try std.testing.expect(key_report.value.wal_ciphers == null);
    try std.testing.expectEqual(WalCipherEvidence{
        .segments = 2,
        .aes256_gcm_records = 2,
        .xchacha20_poly1305_records = 2,
    }, audit_report.value.wal_ciphers.?);
    replay_wire[replay_wire.len - 1] ^= 1;
    try tmp.dir.writeFile(io, .{ .sub_path = "node-4/raft-log/state-wal/" ++ replay_segment, .data = replay_wire });
    try std.testing.expectError(error.AuthenticationFailed, verifyOrdinary(a, io, audit_input));
    replay_wire[replay_wire.len - 1] ^= 1;
    try tmp.dir.writeFile(io, .{ .sub_path = "node-4/raft-log/state-wal/" ++ replay_segment, .data = replay_wire });

    const run_dir = "node-4/raft-log/state-wal/runs";
    try tmp.dir.createDirPath(io, run_dir);
    var run_key = wal_key.runs.?;
    defer run_key.deinit();
    for ([_]run_cipher.Suite{ .aes_256_gcm, .chacha20_poly1305 }, 1..) |suite, id| {
        run_key.write_suite = suite;
        const name = try std.fmt.allocPrint(a, "{d}.tbl", .{id});
        defer a.free(name);
        const staged = try std.fs.path.join(a, &.{ memory_root, name });
        defer a.free(staged);
        var output = try storage.beginAtomicWrite(a, staged);
        {
            errdefer output.abort();
            var writer: run_cipher.Writer = undefined;
            try writer.init(&output, &run_key, id);
            defer writer.deinit();
            var sink = writer.sink();
            const content: [8192]u8 = @splat(0xa5);
            try sink.appendSlice(&content);
            try writer.finish();
        }
        try output.finish();
        const wire = try storage.readFileAlloc(a, staged, 16 * 1024);
        defer a.free(wire);
        // Forward-only snapshot audits authenticate this retained tail
        // after the complete run has passed through the transfer hash.
        const Reader = run_cipher.Reader;
        var footer: Reader.Footer = wire[wire.len - @sizeOf(Reader.Footer) ..][0..@sizeOf(Reader.Footer)].*;
        try std.testing.expectEqual(suite, try Reader.verifyFooter(&footer, wire.len, &run_key, id));
        try std.testing.expectError(error.InvalidTableFile, Reader.verifyFooter(&footer, wire.len - 1, &run_key, id));
        try std.testing.expectError(error.AuthenticationFailed, Reader.verifyFooter(&footer, wire.len, &run_key, id + 1));
        footer[footer.len - 1] ^= 1;
        try std.testing.expectError(error.AuthenticationFailed, Reader.verifyFooter(&footer, wire.len, &run_key, id));
        const path = try std.fs.path.join(a, &.{ run_dir, name });
        defer a.free(path);
        try tmp.dir.writeFile(io, .{ .sub_path = path, .data = wire });
    }
    const RunReport = struct { sha256: []const u8, run_ciphers: ?RunCipherEvidence };
    const pinned_runs = try verifyOrdinary(a, io, input);
    defer a.free(pinned_runs);
    const parsed_pinned_runs = try std.json.parseFromSlice(RunReport, a, pinned_runs, .{ .ignore_unknown_fields = true });
    defer parsed_pinned_runs.deinit();
    audit_input.audit_run_ciphers = true;
    const run_report = try verifyOrdinary(a, io, audit_input);
    defer a.free(run_report);
    const parsed_runs = try std.json.parseFromSlice(RunReport, a, run_report, .{ .ignore_unknown_fields = true });
    defer parsed_runs.deinit();
    try std.testing.expectEqualStrings(parsed_pinned_runs.value.sha256, parsed_runs.value.sha256);
    try std.testing.expect(parsed_pinned_runs.value.run_ciphers == null);
    try std.testing.expectEqual(RunCipherEvidence{
        .aes256_gcm_files = 1,
        .chacha20_poly1305_files = 1,
    }, parsed_runs.value.run_ciphers.?);
    const run_wire = try storage.readFileAlloc(a, memory_root ++ "/1.tbl", 16 * 1024);
    defer a.free(run_wire);
    run_wire[0] ^= 1;
    try tmp.dir.writeFile(io, .{ .sub_path = run_dir ++ "/1.tbl", .data = run_wire });
    try std.testing.expectError(error.AuthenticationFailed, verifyOrdinary(a, io, audit_input));
    run_wire[0] ^= 1;
    try tmp.dir.writeFile(io, .{ .sub_path = run_dir ++ "/1.tbl", .data = run_wire });
    try tmp.dir.writeFile(io, .{ .sub_path = run_dir ++ "/3.tbl", .data = run_wire });
    try std.testing.expectError(error.AuthenticationFailed, verifyOrdinary(a, io, audit_input));
    try tmp.dir.deleteFile(io, run_dir ++ "/3.tbl");

    const manifest = local.storage_lsm_manifest;
    const ManifestReport = struct { sha256: []const u8, manifest_ciphers: ManifestCipherEvidence };
    {
        const plain = try manifest.encodeAlloc(a, .{ .next_run_id = 1, .runs = &.{} });
        defer a.free(plain);
        for (owners, 0..) |owner, i| {
            wal_key.setWriteSuite(if (i == 0) .xchacha20_poly1305 else .aes256_gcm);
            const sealed = try local.storage_lsm_backend.checkpoint_format.seal(a, &wal_key, plain);
            defer a.free(sealed);
            var dir = try tmp.dir.openDir(io, owner.dir, .{});
            defer dir.close(io);
            try dir.writeFile(io, .{ .sub_path = "manifest.bin", .data = sealed });
        }
        audit_input.audit_manifest_ciphers = true;
        const standalone = try verifyOrdinary(a, io, audit_input);
        defer a.free(standalone);
        const result = try std.json.parseFromSlice(ManifestReport, a, standalone, .{ .ignore_unknown_fields = true });
        defer result.deinit();
        try std.testing.expectEqual(ManifestCipherEvidence{
            .sealed_manifests = 3,
            .aes256_gcm_frames = 2,
            .xchacha20_poly1305_frames = 1,
        }, result.value.manifest_ciphers);
    }
    const checkpoint_bytes = try manifest.encodeJournalFrameAlloc(a, 5, true, &.{}, &.{}, .{ .next_run_id = 1, .runs = &.{} });
    defer a.free(checkpoint_bytes);
    _ = try manifest_set.writeEncodedCheckpoint(a, storage, memory_root ++ "/manifest-4.checkpoint", 4, 5, checkpoint_bytes, &wal_key);
    try manifest_set.createSegmentScoped(a, storage, memory_root, 5, 6, &wal_key);
    try manifest_set.rotateScoped(a, storage, memory_root, 5, 6, 6, &wal_key);
    try manifest_set.publishScoped(a, storage, memory_root, .{
        .checkpoint = 4,
        .first_segment = 5,
        .sequence = 5,
    }, &wal_key);
    _ = try manifest_set.writeEncodedCheckpoint(a, storage, memory_root ++ "/manifest-7.checkpoint", 7, 5, checkpoint_bytes, &wal_key);
    for (owners) |owner| {
        var dir = try tmp.dir.openDir(io, owner.dir, .{});
        defer dir.close(io);
        inline for (.{ "manifest.bin", "manifest-4.checkpoint", "manifest-5.journal", "manifest-5.next", "manifest-6.journal", "manifest-7.checkpoint" }) |name| {
            const bytes = try storage.readFileAlloc(a, memory_root ++ "/" ++ name, 4096);
            defer a.free(bytes);
            try dir.writeFile(io, .{ .sub_path = name, .data = bytes });
        }
    }
    audit_input.audit_manifest_ciphers = true;
    const manifest_report = try verifyOrdinary(a, io, audit_input);
    defer a.free(manifest_report);
    const parsed_manifest = try std.json.parseFromSlice(ManifestReport, a, manifest_report, .{ .ignore_unknown_fields = true });
    defer parsed_manifest.deinit();
    try std.testing.expectEqual(ManifestCipherEvidence{
        .journals = 6,
        .checkpoints = 3,
        .unverified_checkpoints = 3,
        .links = 3,
        .aes256_gcm_frames = 3,
    }, parsed_manifest.value.manifest_ciphers);
    const pinned_manifests = try verifyOrdinary(a, io, input);
    defer a.free(pinned_manifests);
    const parsed_pinned = try std.json.parseFromSlice(EvidenceReport, a, pinned_manifests, .{ .ignore_unknown_fields = true });
    defer parsed_pinned.deinit();
    try std.testing.expectEqualStrings(parsed_pinned.value.sha256, parsed_manifest.value.sha256);
    {
        var pinned = audit_input;
        var pins: [3]HistoricalCheckpoint = undefined;
        const paths = try Paths.init(a, group);
        defer a.free(paths.apply_group);
        for (paths.owners(), &pins) |base, *pin| {
            pin.* = .{ .path = try std.fs.path.join(a, &.{ base, "manifest-7.checkpoint" }), .sequence = 5 };
        }
        defer for (pins) |pin| a.free(pin.path);
        pinned.descriptor.historical_checkpoints = &pins;
        const qualified = try verifyOrdinary(a, io, pinned);
        defer a.free(qualified);
        const verified = try std.json.parseFromSlice(ManifestReport, a, qualified, .{ .ignore_unknown_fields = true });
        defer verified.deinit();
        try std.testing.expectEqualStrings(parsed_pinned.value.sha256, verified.value.sha256);
        try std.testing.expectEqual(@as(usize, 6), verified.value.manifest_ciphers.checkpoints);
        try std.testing.expectEqual(@as(usize, 0), verified.value.manifest_ciphers.unverified_checkpoints);
        try std.testing.expectEqual(@as(u64, 6), verified.value.manifest_ciphers.aes256_gcm_frames);
        pins[0].sequence += 1;
        try std.testing.expectError(error.AuthenticationFailed, verifyOrdinary(a, io, pinned));
        pins[0].sequence -= 1;
        pinned.descriptor.historical_checkpoints = &.{ pins[0], pins[0] };
        try std.testing.expectError(error.InvalidManifest, verifyOrdinary(a, io, pinned));
        pinned.descriptor.historical_checkpoints = &.{.{ .path = "raft-log/state-wal/manifest-4.checkpoint", .sequence = 5 }};
        try std.testing.expectError(error.InvalidManifest, verifyOrdinary(a, io, pinned));
    }
    const damaged_link = try storage.readFileAlloc(a, memory_root ++ "/manifest-5.next", 4096);
    defer a.free(damaged_link);
    damaged_link[damaged_link.len - 1] ^= 1;
    try tmp.dir.writeFile(io, .{ .sub_path = "node-4/raft-log/state-wal/manifest-5.next", .data = damaged_link });
    try std.testing.expectError(error.AuthenticationFailed, verifyOrdinary(a, io, audit_input));

    const extra = "node-4/snapshots/state-27-2.snap";
    try tmp.dir.writeFile(io, .{ .sub_path = extra, .data = "unknown snapshot" });
    try std.testing.expectError(error.UnsupportedSnapshotFormat, verifyOrdinary(a, io, input));
    try tmp.dir.deleteFile(io, extra);

    try tmp.dir.deleteFile(io, "node-4/managed-apply/data-apply-groups/group-31/directory.key");
    try std.testing.expectError(error.FileNotFound, verifyOrdinary(a, io, input));
}
