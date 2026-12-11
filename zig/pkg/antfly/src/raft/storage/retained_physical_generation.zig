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
const projection = @import("../../data/storage/raft_apply_store.zig");
const record = local.common_secret_record;
const directory_key = local.common_directory_key;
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
    snapshots: []const struct {
        path: []const u8,
        cut: CutIdentity,
    },
};

pub const Input = struct {
    path: []const u8,
    descriptor: Descriptor,
    directory_keyring: []const u8,
    field_keyring: []const u8,
    transfer_keyring: []const u8,
    max_bytes: u64,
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
        .primary_file = .{ .wrapping_key_id = keys.file_key, .cipher = keys.file_cipher.name() },
        .primary_field = .{ .wrapping_key_id = keys.field_key, .cipher = cohort.cipherName(keys.field_cipher) },
    }, .{});
}

const Wrapper = struct {
    role: []const u8,
    wrapping_key_id: []const u8,
    path: []const u8,
};

const Member = struct {
    path: []const u8,
    stat: std.Io.File.Stat,
    sha256: [32]u8,
};

const Paths = struct {
    const wal = "raft-log/state-wal";
    const sentinel = "managed-apply/data-apply-store";
    const primary = "primary.aflite";
    const manifest = "cohort.manifest";
    apply_group: []const u8,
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
    const paths: Paths = .{ .apply_group = try std.fmt.allocPrint(a, "managed-apply/data-apply-groups/group-{d}", .{desc.group}) };
    var expected_snapshots = std.StringHashMapUnmanaged(CutIdentity){};
    for (desc.snapshots) |member| {
        try member.cut.validate();
        try validateSnapshotPath(a, member.path, member.cut);
        const entry = try expected_snapshots.getOrPut(a, member.path);
        if (entry.found_existing) return error.InvalidManagedApplyIdentity;
        entry.value_ptr.* = member.cut;
    }

    const root = try std.Io.Dir.cwd().openDir(io, input.path, .{ .iterate = true, .follow_symlinks = false });
    defer root.close(io);
    const before = try root.stat(io);
    var directories: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = input.directory_keyring };
    var fields: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = input.field_keyring };
    var transfer: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = input.transfer_keyring };
    const apply_keys: projection.ManagedApplyKeys = .{ .node_scope = apply_scope, .io = io, .provider = directories.provider() };
    var scan: Scan = .{
        .a = a,
        .scratch = alloc,
        .io = io,
        .input = input,
        .paths = paths,
        .expected_snapshots = expected_snapshots,
        .cohort_digest = cohort_digest,
        .transfer = .{ .scope = transfer_scope, .provider = transfer.provider() },
        .remaining = input.max_bytes,
    };
    try scan.auditDirectoryKey(root, Paths.wal, "consensus_wal", .{ .owner = desc.wal_owner, .io = io, .provider = directories.provider() });
    try scan.auditDirectoryKey(root, Paths.sentinel, "apply_sentinel", try apply_keys.directory(a, null));
    try scan.auditDirectoryKey(root, paths.apply_group, "apply_group", try apply_keys.directory(a, desc.group));
    try scan.auditManifest(root, desc.base_cut.cut(desc.group, cohort_digest));
    try scan.walk(root, "");
    if (scan.expected_snapshots.count() != 0) return error.InvalidSnapshot;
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
        .{ .role = "primary_file", .wrapping_key_id = primary.file_key, .path = primary_member.path },
        .{ .role = "primary_field", .wrapping_key_id = primary.field_key, .path = primary_member.path },
    });

    std.mem.sort(Member, scan.members.items, {}, struct {
        fn lessThan(_: void, lhs: Member, rhs: Member) bool {
            return std.mem.lessThan(u8, lhs.path, rhs.path);
        }
    }.lessThan);
    var hash = Sha256.init(.{});
    hash.update("antfly/raft/retained-physical-generation/v1\x00");
    for (scan.members.items) |member| {
        const after = try root.statFile(io, member.path, .{ .follow_symlinks = false });
        if (!sameVersion(member.stat, after)) return error.SourceFileChanged;
        var sizes: [12]u8 = undefined;
        std.mem.writeInt(u32, sizes[0..4], @intCast(member.path.len), .big);
        std.mem.writeInt(u64, sizes[4..12], member.stat.size, .big);
        hash.update(&sizes);
        hash.update(member.path);
        hash.update(&member.sha256);
    }
    for (scan.directories.items) |dir| {
        if (!sameVersion(dir.stat, try root.statFile(io, dir.path, .{ .follow_symlinks = false }))) return error.SourceFileChanged;
    }
    const root_after = try std.Io.Dir.cwd().statFile(io, input.path, .{ .follow_symlinks = false });
    if (!sameVersion(before, root_after)) return error.SourceFileChanged;

    return std.json.Stringify.valueAlloc(alloc, .{
        .format = "raft_physical_generation",
        .sha256 = std.fmt.bytesToHex(hash.finalResult(), .lower),
        .descriptor = desc,
        .wrappers = scan.wrappers.items,
        .files = scan.members.items.len,
    }, .{});
}

const Scan = struct {
    a: A,
    scratch: A,
    io: std.Io,
    input: Input,
    paths: Paths,
    expected_snapshots: std.StringHashMapUnmanaged(CutIdentity),
    cohort_digest: [32]u8,
    transfer: checkpoint.Authority,
    remaining: u64,
    wrappers: std.ArrayList(Wrapper) = .empty,
    members: std.ArrayList(Member) = .empty,
    directories: std.ArrayList(struct { path: []const u8, stat: std.Io.Dir.Stat }) = .empty,
    visited: usize = 0,

    fn auditDirectoryKey(self: *Scan, root: std.Io.Dir, path: []const u8, role: []const u8, managed: directory_key.Managed) !void {
        const member = try std.fs.path.join(self.a, &.{ path, directory_key.basename });
        const encoded = try self.readMember(root, member, directory_key.max_envelope_bytes);
        var material = try directory_key.open(self.a, managed, encoded);
        defer material.deinit();
        if (material.index_format != .primary) return error.UnsupportedSnapshotFormat;
        try self.wrappers.append(self.a, .{ .role = role, .wrapping_key_id = (try record.decode(encoded)).key_id, .path = member });
    }

    fn auditManifest(self: *Scan, root: std.Io.Dir, cut: checkpoint.CohortCut) !void {
        const encoded = try self.readMember(root, Paths.manifest, @import("snapshot_payload_store.zig").max_application_manifest_bytes);
        _ = try self.transfer.openCohortManifest(self.a, cut, encoded);
        try self.wrappers.append(self.a, .{ .role = "cohort_manifest", .wrapping_key_id = (try record.decode(encoded)).key_id, .path = Paths.manifest });
    }

    fn beginMember(self: *Scan, file: std.Io.File) !std.Io.File.Stat {
        const stat = try file.stat(self.io);
        if (stat.kind != .file) return error.UnsupportedSnapshotFormat;
        if (stat.size > self.remaining) return error.BackupInputLimitExceeded;
        self.remaining -= stat.size;
        return stat;
    }

    fn readMember(self: *Scan, dir: std.Io.Dir, path: []const u8, limit: u64) ![]u8 {
        const file = try dir.openFile(self.io, path, .{ .follow_symlinks = false, .allow_directory = false });
        defer file.close(self.io);
        const stat = try self.beginMember(file);
        if (stat.size > limit) return error.BackupInputLimitExceeded;
        const bytes = try self.a.alloc(u8, @intCast(stat.size));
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
        for ([_][]const u8{ Paths.wal, Paths.sentinel, self.paths.apply_group }) |base| {
            if (std.mem.eql(u8, path, base)) return true;
            if (childOf(path, base)) |suffix| {
                if (oneOf(suffix, &.{ "runs", "wal" })) return true;
            }
        }
        return false;
    }

    fn auditMember(self: *Scan, dir: std.Io.Dir, name: []const u8, path: []const u8) !void {
        if (oneOf(path, &.{ ".aflite-lease-publication.lock", "primary.aflite.aflite-lock", "primary.aflite.lock" })) return;
        if (std.mem.eql(u8, path, Paths.manifest)) return;

        const cut = self.expected_snapshots.fetchRemove(path);
        if (cut == null and !std.mem.eql(u8, path, Paths.primary)) {
            for ([_][]const u8{ Paths.sentinel, Paths.wal, self.paths.apply_group }) |base| {
                if (childOf(path, base)) |child| {
                    if (oneOf(child, &.{ "writer.lock", "wal.lock", directory_key.basename })) {
                        return;
                    }
                    if (knownLsmFile(child)) break;
                    return error.UnsupportedSnapshotFormat;
                }
            } else return error.UnsupportedSnapshotFormat;
        }

        const file = try dir.openFile(self.io, name, .{ .follow_symlinks = false, .allow_directory = false });
        defer file.close(self.io);
        const stat = try self.beginMember(file);
        const sha = if (cut) |expected|
            try self.auditSnapshot(expected.key, expected.value, stat.size)
        else
            try hashFile(self.io, file, stat.size);
        if (!sameVersion(stat, try file.stat(self.io))) return error.SourceFileChanged;
        try self.members.append(self.a, .{ .path = path, .stat = stat, .sha256 = sha });
    }

    fn auditSnapshot(self: *Scan, path: []const u8, expected: CutIdentity, size: u64) ![32]u8 {
        const absolute = try std.fs.path.join(self.a, &.{ self.input.path, path });
        const report = try cohort.verify(self.scratch, self.io, .{
            .path = absolute,
            .owner = self.input.descriptor.wal_owner,
            .keyring = self.input.directory_keyring,
            .transfer_keyring = self.input.transfer_keyring,
            .cut = expected.cut(self.input.descriptor.group, self.cohort_digest),
            .scope = self.transfer.scope,
            .max_bytes = size,
        });
        defer self.scratch.free(report);
        const Dependency = struct { wrapping_key_id: []const u8 };
        const Evidence = struct {
            sha256: []const u8,
            snapshot: Dependency,
            manifest: Dependency,
            projection: Dependency,
            primary: Dependency,
        };
        const parsed = try std.json.parseFromSlice(Evidence, self.scratch, report, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        const verified = parsed.value;
        inline for (.{ "snapshot", "manifest", "projection", "primary" }) |role| {
            try self.wrappers.append(self.a, .{
                .role = role,
                .wrapping_key_id = try self.a.dupe(u8, @field(verified, role).wrapping_key_id),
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
    if (std.mem.startsWith(u8, path, "manifest-")) {
        const name = path["manifest-".len..];
        return numbered(name, ".checkpoint") or numbered(name, ".journal");
    }
    if (childOf(path, "runs")) |name| return numbered(name, ".tbl");
    if (childOf(path, "wal")) |name| return numbered(name, ".log");
    return false;
}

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
