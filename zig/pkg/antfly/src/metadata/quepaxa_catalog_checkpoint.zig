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

//! Offline verification of a catalog voter's selected, protected checkpoint.
//! The committed snapshot can precede a QWG1 journal cut. Only the snapshot
//! anchor is authenticated here. WAL replay remains the recovering host's job.
const std = @import("std");
const A = std.mem.Allocator;
const Dir = std.Io.Dir;
const File = std.Io.File;
const local = @import("antfly_local_sources");
const fs = @import("antfly_runtime_fs").fs_paths;
const replica = @import("../replication/replica_root.zig");
const wal = @import("../quepaxa/voter_wal.zig");
const files = @import("../storage/snapshot_files.zig");
const protected = @import("../raft/storage/snapshot_payload_encryption.zig");
const KeyringPin = @import("../data/storage/managed_apply_snapshot.zig").KeyringPin;
const snapshot = @import("quepaxa_snapshot.zig");
const rebuild = @import("quepaxa_rebuild.zig");
const runtime = @import("quepaxa_catalog_runtime.zig");

pub const application = @import("quepaxa_catalog.zig").application_id;
pub const group = local.common_group_ids.main_metadata_group_id;
pub const epoch: u64 = 1;
const marker_name = "quepaxa-generation.v1";
const pending_name = wal.snapshot_name ++ ".rewrap";

pub const Operation = union(enum) {
    verify: ?[]const u8,
    rewrap: struct { id: [16]u8, current: []const u8, replacement: []const u8 },
};

pub const Input = struct {
    path: []const u8,
    incarnation: [32]u8,
    node: u64,
    voters: []const u64,
    voter_generation: ?[32]u8 = null,
    operation: Operation,
    max_bytes: u64 = local.common_backup_files.default_input_limit,
};

pub fn run(a: A, io: std.Io, input: Input) ![]u8 {
    const raw = @import("antfly_platform").env.getenvSlice("ANTFLY_QUEPAXA_PEER_KEY") orelse
        return error.MissingQuePaxaPeerKey;
    if (raw.len != 64) return error.InvalidQuePaxaPeerKey;
    var shared: [32]u8 = undefined;
    defer std.crypto.secureZero(u8, &shared);
    _ = std.fmt.hexToBytes(&shared, raw) catch return error.InvalidQuePaxaPeerKey;
    return runWithKey(a, io, input, &shared);
}

fn runWithKey(a: A, io: std.Io, input: Input, shared: *const [32]u8) ![]u8 {
    if (input.path.len == 0 or input.max_bytes == 0 or !local.metadata_incarnation.isValid(input.incarnation))
        return error.InvalidArguments;
    if (input.voter_generation) |v| if (!local.metadata_incarnation.isValid(v)) return error.InvalidArguments;
    var previous: u64 = 0;
    var found = false;
    for (input.voters) |id| {
        if (id <= previous) return error.InvalidArguments;
        previous = id;
        if (id == input.node) found = true;
    }
    if (!found) return error.InvalidArguments;
    return switch (input.voters.len) {
        3 => runCatalog(3, a, io, input, shared),
        5 => runCatalog(5, a, io, input, shared),
        else => error.InvalidArguments,
    };
}

fn ReplicaLog(comptime count: usize) type {
    return @import("quepaxa").ReplicaLog(count, @import("../storage/wal_runtime.zig").WAL);
}

fn configuration(comptime count: usize, input: Input) ReplicaLog(count).Config {
    return .{
        .application = application,
        .group = group,
        .epoch = epoch,
        .incarnation = input.incarnation,
        .ordered_membership = true,
        .node = input.node,
        .members = input.voters[0..count].*,
    };
}

fn peerKey(a: A, io: std.Io, input: Input, shared: *const [32]u8, cfg: anytype) ![32]u8 {
    var effective = try rebuild.peerKey(a, io, input.path, .{
        .group = group,
        .incarnation = input.incarnation,
        .voter_generation = input.voter_generation,
        .mode = .recover,
    }, shared.*);
    defer std.crypto.secureZero(u8, &effective);
    return cfg.peerKey(effective);
}

/// Unlike opening a voter, an offline inspection must never claim or finish
/// enrolling a directory. Check the exact node-specific genesis on every bind.
fn checkEnrollment(io: std.Io, root: Dir, claim: []const u8, rebuilt: bool) !void {
    var claimed = false;
    var ready = false;
    var marker = false;
    var it = root.iterate();
    while (try it.next(io)) |entry| {
        if (std.mem.startsWith(u8, entry.name, replica.claim_prefix)) {
            if (entry.kind != .file or claimed or !std.mem.eql(u8, entry.name, claim))
                return error.ReplicaManifestMismatch;
            claimed = true;
        } else if (std.mem.eql(u8, entry.name, replica.ready_name)) {
            if (entry.kind != .file) return error.InvalidReplicaEnrollment;
            ready = true;
        } else if (std.mem.eql(u8, entry.name, marker_name)) {
            if (entry.kind != .file) return error.InvalidReplicaEnrollment;
            marker = true;
        } else if (std.mem.eql(u8, entry.name, replica.lock_name)) {
            if (entry.kind != .file) return error.InvalidReplicaEnrollment;
        } else if (std.mem.eql(u8, entry.name, replica.metadata_migration_pending) or
            std.mem.eql(u8, entry.name, "quepaxa-generation.pending"))
        {
            return error.InvalidReplicaEnrollment;
        }
    }
    if (!claimed or !ready) return error.InvalidReplicaEnrollment;
    if (marker != rebuilt) return error.WrongVoterGeneration;
}

const Selection = struct {
    root: Dir,
    runtime_lock: ?runtime.MetadataRootLock,
    lock: ?File,
    marker: ?files.Published,
    selector: files.Published,
    generation: wal.Generation,
    dir: Dir,
    source: files.Published,
    claim: []const u8,

    fn open(a: A, io: std.Io, input: Input, claim: []const u8, limit: u64) !Selection {
        const root = try Dir.cwd().openDir(io, input.path, .{ .iterate = true, .follow_symlinks = false });
        errdefer root.close(io);
        try checkEnrollment(io, root, claim, input.voter_generation != null);
        // A rebuild holds this sibling lock across closing and reopening the
        // same replica. Take the locks in runtime order. Read-only verification
        // can be invoked from a stopped rotation already holding both locks.
        const runtime_lock = if (input.operation == .rewrap)
            try runtime.lockMetadataRoot(a, io, input.path, .quepaxa)
        else
            null;
        errdefer if (runtime_lock) |f| f.close(io);
        const lock = if (input.operation == .rewrap) try replica.lockReplica(io, root) else null;
        errdefer if (lock) |f| f.close(io);
        const marker = if (input.voter_generation != null)
            try files.Published.openFile(io, root, marker_name, 32, error.WrongVoterGeneration)
        else
            null;
        errdefer if (marker) |m| m.file.close(io);
        const selector = try files.Published.openFile(io, root, wal.selected_name, null, error.InvalidVoterWalGeneration);
        errdefer selector.file.close(io);
        const generation = try wal.Generation.read(io, root) orelse return error.InvalidVoterWalGeneration;
        if (generation.checkpoint == .copied) return error.InvalidVoterWalGeneration;
        if (input.operation == .rewrap and !std.meta.eql(generation.id, input.operation.rewrap.id))
            return error.InvalidVoterWalGeneration;
        const dir = try generation.openForReplay(io, root);
        errdefer dir.close(io);
        const source = try files.Published.openFile(io, dir, wal.snapshot_name, limit, error.InvalidMetadataSnapshot);
        errdefer source.file.close(io);
        const result: Selection = .{
            .root = root,
            .runtime_lock = runtime_lock,
            .lock = lock,
            .marker = marker,
            .selector = selector,
            .generation = generation,
            .dir = dir,
            .source = source,
            .claim = claim,
        };
        try result.check(io, input, source);
        return result;
    }

    fn close(self: Selection, io: std.Io) void {
        self.source.file.close(io);
        self.dir.close(io);
        self.selector.file.close(io);
        if (self.marker) |m| m.file.close(io);
        if (self.lock) |f| f.close(io);
        if (self.runtime_lock) |f| f.close(io);
        self.root.close(io);
    }

    fn check(self: *const Selection, io: std.Io, input: Input, installed: files.Published) !void {
        const root = try Dir.cwd().openDir(io, input.path, .{ .iterate = true, .follow_symlinks = false });
        defer root.close(io);
        if ((try root.stat(io)).inode != (try self.root.stat(io)).inode) return error.SourceFileChanged;
        try checkEnrollment(io, root, self.claim, self.marker != null);
        if (self.runtime_lock) |held| try held.requireCurrent(io);
        if (self.lock) |f| {
            const named = try root.statFile(io, replica.lock_name, .{ .follow_symlinks = false });
            if (named.kind != .file or named.inode != (try f.stat(io)).inode) return error.SourceFileChanged;
        }
        if (self.marker) |m| try m.requireCurrent(io, root);
        try self.selector.requireCurrent(io, root);
        if (!std.meta.eql(try wal.Generation.read(io, root), @as(?wal.Generation, self.generation)))
            return error.SourceFileChanged;
        const dir = try self.generation.openForReplay(io, root);
        defer dir.close(io);
        if ((try dir.stat(io)).inode != (try self.dir.stat(io)).inode) return error.SourceFileChanged;
        try installed.requireCurrent(io, dir);
    }
};

fn runCatalog(comptime count: usize, a: A, io: std.Io, input: Input, shared: *const [32]u8) ![]u8 {
    const cfg = configuration(count, input);
    const claim = replica.claim_prefix ++ std.fmt.bytesToHex(try cfg.genesisIdentity(), .lower);
    const limit = @min(input.max_bytes, ReplicaLog(count).PeerProtocol.max_handoff_snapshot_bytes);
    const selection = try Selection.open(a, io, input, claim, limit);
    defer selection.close(io);
    var key = try peerKey(a, io, input, shared, cfg);
    defer std.crypto.secureZero(u8, &key);
    var owner: [128]u8 = undefined;
    const explicit: ?[]const u8 = switch (input.operation) {
        .verify => |path| path,
        .rewrap => |rings| rings.current,
    };
    const current = if (explicit) |path|
        try snapshot.protectionWithKeyring(&owner, cfg, path)
    else
        try snapshot.protection(&owner, cfg) orelse return error.MissingSnapshotKeyring;
    const anchor = selection.generation.snapshot;
    const header = try protected.peek(selection.source.file, io, anchor.index, epoch);
    if (header.receipt.manifest_len != 0 or header.receipt.payload_len > limit)
        return error.InvalidMetadataSnapshot;
    const inspector: snapshot.Snapshot.Inspector = .{
        .group = group,
        .index = anchor.index,
        .prefix = anchor.hash,
        .key = &key,
        .encoded_len = header.receipt.payload_len,
    };
    try io.checkCancel();
    return inspect(a, io, input, &selection, current, &inspector, limit);
}

fn inspect(a: A, io: std.Io, input: Input, selection: *const Selection, current: protected.Config, required: *const snapshot.Snapshot.Inspector, limit: u64) ![]u8 {
    // The generic verifier accepts an optional visitor. The catalog must
    // always supply its inner-cut verifier, including on a completed retry.
    const inspector: ?*const snapshot.Snapshot.Inspector = required;
    const source = selection.source;
    const index = selection.generation.snapshot.index;
    const rings = switch (input.operation) {
        .verify => {
            const pin = try KeyringPin.capture(io, current.keyring_path);
            const result = try protected.verifyInspected(a, io, source.file, index, epoch, current, inspector);
            try pin.check(io);
            try selection.check(io, input, source);
            return report(a, input, selection.generation, current.owner, source.before.size, &result);
        },
        .rewrap => |r| r,
    };

    // A fully installed retry can authenticate using the replacement alone.
    // An actual change also requires a stable predecessor keyring.
    if (rings.replacement.len == 0) return error.InvalidArguments;
    const replacement: protected.Config = .{ .owner = current.owner, .keyring_path = rings.replacement };
    const output = try KeyringPin.capture(io, rings.replacement);
    const previous = KeyringPin.capture(io, current.keyring_path) catch |err| switch (err) {
        error.Unavailable => null,
    };
    const dir = selection.dir;
    const staged = try files.create(io, dir, pending_name, .replace);
    defer staged.close(io);
    var pending = true;
    defer if (pending) files.discardStaging(io, dir, pending_name, staged);
    const result = try protected.rewrapInspected(a, io, source.file, staged, index, epoch, current, replacement, inspector);
    if (result.changed) {
        try (previous orelse return error.Unavailable).check(io);
        try staged.sync(io);
    }
    const candidate = try files.pinStaging(io, dir, pending_name, staged);
    if (candidate.before.size > limit) return error.SnapshotPayloadTooLarge;
    try output.check(io);
    try selection.check(io, input, source);
    try io.checkCancel();
    const prior = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(prior);
    const installed = if (result.changed)
        try files.moveStaging(io, dir, candidate, dir, wal.snapshot_name, .replace)
    else blk: {
        try candidate.requireCurrent(io, dir);
        try dir.deleteFile(io, pending_name);
        break :blk source;
    };
    pending = false;
    // A retry also finishes a possible interruption after the prior rename.
    try fs.syncDirectoryHandlePortable(io, dir);
    try output.check(io);
    try selection.check(io, input, installed);
    return report(a, input, selection.generation, current.owner, installed.before.size, &result);
}

const SnapshotReport = struct {
    owner: []const u8,
    size_bytes: u64,
    result: *const protected.Verification,

    pub fn jsonStringify(self: SnapshotReport, stream: anytype) @TypeOf(stream.*).Error!void {
        const verified = self.result;
        try verified.dependency().writeReport(stream, .raft_snapshot, .{
            .format = "quepaxa_catalog_snapshot",
            .owner = self.owner,
            .index = verified.receipt.identity.index,
            .term = verified.receipt.identity.term,
            .size_bytes = self.size_bytes,
            .sha256 = std.fmt.bytesToHex(verified.sha256, .lower),
            .digest = std.fmt.bytesToHex(verified.receipt.digest, .lower),
            .ciphertext_digest = std.fmt.bytesToHex(verified.ciphertext_digest, .lower),
            .cipher = verified.cipher,
            .changed = verified.changed,
        }, .{});
    }
};

fn report(a: A, input: Input, generation: wal.Generation, owner: []const u8, size_bytes: u64, result: *const protected.Verification) ![]u8 {
    const voter_generation: ?[]const u8 = if (input.voter_generation) |*v| v else null;
    return std.json.Stringify.valueAlloc(a, .{
        .version = 1,
        .incarnation = std.fmt.bytesToHex(input.incarnation, .lower),
        .application = application,
        .group = group,
        .epoch = epoch,
        .id = std.fmt.bytesToHex(generation.id, .lower),
        .cut_index = generation.cut.index,
        .cut_hash = std.fmt.bytesToHex(generation.cut.hash, .lower),
        .snapshot_index = generation.snapshot.index,
        .snapshot_hash = std.fmt.bytesToHex(generation.snapshot.hash, .lower),
        .catalog_node = input.node,
        .catalog_voters = input.voters,
        .voter_generation = voter_generation,
        .catalog_snapshot = SnapshotReport{ .owner = owner, .size_bytes = size_bytes, .result = result },
    }, .{});
}

test "file checkpoint preserves metadata snapshot authority across compacted and rebuilt catalog rewrap" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Receipt = struct {
        version: u8,
        incarnation: []const u8,
        application: u64,
        group: u64,
        epoch: u64,
        id: []const u8,
        cut_index: u64,
        cut_hash: []const u8,
        snapshot_index: u64,
        snapshot_hash: []const u8,
        catalog_node: u64,
        catalog_voters: []const u64,
        voter_generation: ?[]const u8,
        catalog_snapshot: struct {
            format: []const u8,
            owner: []const u8,
            index: u64,
            term: u64,
            size_bytes: u64,
            sha256: []const u8,
            digest: []const u8,
            ciphertext_digest: []const u8,
            cipher: []const u8,
            changed: bool,
            key_dependency: local.common_secret_record.KeyDependency.Descriptor,
            wrapping_key_id: []const u8,
            envelope_cipher: []const u8,
        },

        fn expectBinding(verified: @This(), input: Input, generation: wal.Generation, owner: []const u8, staged: wal.StagedFiles) !void {
            try std.testing.expectEqual(1, verified.version);
            try std.testing.expectEqual(application, verified.application);
            try std.testing.expectEqual(group, verified.group);
            try std.testing.expectEqual(epoch, verified.epoch);
            try std.testing.expectEqualStrings(&std.fmt.bytesToHex(input.incarnation, .lower), verified.incarnation);
            try std.testing.expectEqualStrings(&std.fmt.bytesToHex(generation.id, .lower), verified.id);
            try std.testing.expectEqual(generation.cut.index, verified.cut_index);
            try std.testing.expectEqualStrings(&std.fmt.bytesToHex(generation.cut.hash, .lower), verified.cut_hash);
            try std.testing.expectEqual(generation.snapshot.index, verified.snapshot_index);
            try std.testing.expectEqualStrings(&std.fmt.bytesToHex(generation.snapshot.hash, .lower), verified.snapshot_hash);
            try std.testing.expectEqual(input.node, verified.catalog_node);
            try std.testing.expectEqualSlices(u64, input.voters, verified.catalog_voters);
            if (input.voter_generation) |v| {
                try std.testing.expectEqualStrings(&v, verified.voter_generation.?);
            } else try std.testing.expect(verified.voter_generation == null);
            const original = verified.catalog_snapshot;
            try std.testing.expectEqualStrings("quepaxa_catalog_snapshot", original.format);
            try std.testing.expectEqualStrings(owner, original.owner);
            try std.testing.expectEqual(generation.snapshot.index, original.index);
            try std.testing.expectEqual(epoch, original.term);
            try std.testing.expectEqual(staged.snapshot.size, original.size_bytes);
            try std.testing.expect(!original.changed);
            try std.testing.expectEqual(1, original.key_dependency.version);
            try std.testing.expectEqual(.raft_snapshot, original.key_dependency.role);
            try std.testing.expectEqual(.cold_reopen_and_read, original.key_dependency.recovery);
            try std.testing.expectEqualStrings("a", original.key_dependency.key_reference);
            try std.testing.expectEqualStrings("a", original.wrapping_key_id);
        }
    };

    // Cover both the QWG1 compaction (snapshot behind journal cut) and the
    // QWG2 install under a rebuilt three-voter transport generation.
    inline for (.{ 5, 3 }) |count| {
        const rebuilt = count == 3;
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        try tmp.dir.writeFile(io, .{ .sub_path = "old", .data =
            \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
        });
        try tmp.dir.writeFile(io, .{ .sub_path = "next", .data =
            \\{"active":"replacement","keys":[{"id":"replacement","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
        });
        const old = try tmp.dir.realPathFileAlloc(io, "old", a);
        defer a.free(old);
        const next = try tmp.dir.realPathFileAlloc(io, "next", a);
        defer a.free(next);
        try tmp.dir.createDir(io, "voter", .default_dir);
        const root = try tmp.dir.openDir(io, "voter", .{ .iterate = true });
        defer root.close(io);
        const path = try tmp.dir.realPathFileAlloc(io, "voter", a);
        defer a.free(path);
        const members = [_]u64{ 1, 5, 7, 9, 12 };
        const input: Input = .{
            .path = path,
            .incarnation = "db1234567890abcdef1234567890abcd".*,
            .voter_generation = if (rebuilt) "de1234567890abcdef1234567890abcd".* else null,
            .node = members[1],
            .voters = members[0..count],
            .operation = .{ .verify = old },
        };
        const cfg = configuration(count, input);
        const claim = replica.claim_prefix ++ std.fmt.bytesToHex(try cfg.genesisIdentity(), .lower);
        try root.writeFile(io, .{ .sub_path = claim, .data = "" });
        try root.writeFile(io, .{ .sub_path = replica.ready_name, .data = "" });
        if (input.voter_generation) |v| try root.writeFile(io, .{ .sub_path = marker_name, .data = &v });
        const generation = if (rebuilt)
            try wal.Generation.stageSnapshotInstall(io, root, .{ .index = 13, .hash = @splat(23) })
        else
            try wal.Generation.stage(io, root, .{ .index = 19, .hash = @splat(27) }, .{ .index = 13, .hash = @splat(23) });
        const dir = try generation.openDir(io, root);
        defer dir.close(io);
        try dir.createDir(io, wal.wal_name, .default_dir);
        const journal = try dir.openDir(io, wal.wal_name, .{});
        defer journal.close(io);
        const shared: [32]u8 = @splat(41);
        const effective = try rebuild.peerKey(a, io, input.path, .{
            .group = group,
            .incarnation = input.incarnation,
            .voter_generation = input.voter_generation,
        }, shared);
        const key = cfg.peerKey(effective);
        const payload = try a.alloc(u8, 2 * 64 * 1024 + 13);
        @memset(payload, 38);
        const bytes = try snapshot.Snapshot.sealOwned(a, payload, group, generation.snapshot.index, generation.snapshot.hash, key);
        defer a.free(bytes);
        var owner: [128]u8 = undefined;
        const policy = try snapshot.protectionWithKeyring(&owner, cfg, old);
        const staged = blk: {
            const file = try files.create(io, dir, wal.snapshot_name, .exclusive);
            defer file.close(io);
            const Source = struct {
                data: []const u8,

                pub fn len(self: @This()) u64 {
                    return self.data.len;
                }

                pub fn writeTo(self: @This(), writer: *std.Io.Writer) !void {
                    try writer.writeAll(self.data);
                }
            };
            _ = try protected.writeFile(a, io, file, policy, generation.snapshot.index, epoch, Source{ .data = bytes }, "");
            try file.sync(io);
            break :blk wal.StagedFiles{
                .snapshot = try file.stat(io),
                .journal = try wal.JournalPin.capture(io, journal, false),
            };
        };
        try generation.publish(io, root, &staged);

        const before = try runWithKey(a, io, input, &shared);
        defer a.free(before);
        const opened = try std.json.parseFromSlice(Receipt, a, before, .{});
        defer opened.deinit();
        const verified = opened.value;
        try std.testing.expectEqual(1, verified.version);
        try std.testing.expectEqual(application, verified.application);
        try std.testing.expectEqual(group, verified.group);
        try std.testing.expectEqual(epoch, verified.epoch);
        try std.testing.expectEqualStrings(&std.fmt.bytesToHex(input.incarnation, .lower), verified.incarnation);
        try std.testing.expectEqualStrings(&std.fmt.bytesToHex(generation.id, .lower), verified.id);
        try std.testing.expectEqual(generation.cut.index, verified.cut_index);
        try std.testing.expectEqualStrings(&std.fmt.bytesToHex(generation.cut.hash, .lower), verified.cut_hash);
        try std.testing.expectEqual(generation.snapshot.index, verified.snapshot_index);
        try std.testing.expectEqualStrings(&std.fmt.bytesToHex(generation.snapshot.hash, .lower), verified.snapshot_hash);
        try std.testing.expectEqual(input.node, verified.catalog_node);
        try std.testing.expectEqualSlices(u64, input.voters, verified.catalog_voters);
        if (input.voter_generation) |v| {
            try std.testing.expectEqualStrings(&v, verified.voter_generation.?);
        } else try std.testing.expect(verified.voter_generation == null);
        const original = verified.catalog_snapshot;
        try std.testing.expectEqualStrings("quepaxa_catalog_snapshot", original.format);
        try std.testing.expectEqualStrings(policy.owner, original.owner);
        try std.testing.expectEqual(generation.snapshot.index, original.index);
        try std.testing.expectEqual(epoch, original.term);
        try std.testing.expectEqual(staged.snapshot.size, original.size_bytes);
        try std.testing.expect(!original.changed);
        try std.testing.expectEqual(1, original.key_dependency.version);
        try std.testing.expectEqual(.raft_snapshot, original.key_dependency.role);
        try std.testing.expectEqual(.cold_reopen_and_read, original.key_dependency.recovery);
        try std.testing.expectEqualStrings("a", original.key_dependency.key_reference);
        try std.testing.expectEqualStrings("a", original.wrapping_key_id);

        var wrong = input;
        wrong.max_bytes = staged.snapshot.size - 1;
        try std.testing.expectError(error.SnapshotPayloadTooLarge, runWithKey(a, io, wrong, &shared));
        wrong = input;
        wrong.node = members[0];
        try std.testing.expectError(error.ReplicaManifestMismatch, runWithKey(a, io, wrong, &shared));
        wrong = input;
        wrong.voters = &.{ 5, 1, 7 };
        try std.testing.expectError(error.InvalidArguments, runWithKey(a, io, wrong, &shared));
        wrong.voters = &.{ 1, 5, 8 };
        try std.testing.expectError(error.ReplicaManifestMismatch, runWithKey(a, io, wrong, &shared));
        wrong = input;
        wrong.voter_generation = "ff1234567890abcdef1234567890abcd".*;
        try std.testing.expectError(error.WrongVoterGeneration, runWithKey(a, io, wrong, &shared));
        const other: [32]u8 = @splat(33);
        try std.testing.expectError(error.InvalidMetadataSnapshot, runWithKey(a, io, input, &other));

        var rotate = input;
        rotate.operation = .{ .rewrap = .{ .id = generation.id, .current = old, .replacement = next } };
        {
            const lock = try runtime.lockMetadataRoot(a, io, input.path, .quepaxa);
            defer lock.close(io);
            try std.testing.expectError(error.MetadataRootAlreadyOpen, runWithKey(a, io, rotate, &shared));
            const read = try runWithKey(a, io, input, &shared);
            a.free(read);
        }
        {
            const lock = try replica.lockReplica(io, root);
            defer lock.close(io);
            try std.testing.expectError(error.ReplicaAlreadyOpen, runWithKey(a, io, rotate, &shared));
        }
        {
            const selection = try Selection.open(a, io, rotate, claim, input.max_bytes);
            defer selection.close(io);
            // The replica and selected snapshot are unchanged. A newly locked
            // sibling cannot authorize publication with the previous handle.
            try Dir.renamePreserve(tmp.dir, "voter.metadata-runtime.lock", tmp.dir, "retired.lock", io);
            const replacement_lock = try runtime.lockMetadataRoot(a, io, path, .quepaxa);
            defer replacement_lock.close(io);
            try replacement_lock.requireCurrent(io);
            try std.testing.expectError(error.SourceFileChanged, selection.check(io, rotate, selection.source));
        }
        wrong = rotate;
        wrong.operation.rewrap.id[0] ^= 1;
        try std.testing.expectError(error.InvalidVoterWalGeneration, runWithKey(a, io, wrong, &shared));
        try std.testing.expectError(error.InvalidMetadataSnapshot, runWithKey(a, io, rotate, &other));
        {
            // A valid selector checksum does not establish the authenticated cut.
            // Swapping even an equivalent selector must invalidate an old audit.
            const selection = try Selection.open(a, io, input, claim, input.max_bytes);
            defer selection.close(io);
            var other_cut = generation;
            other_cut.snapshot.hash[0] ^= 1;
            if (other_cut.cut.index == other_cut.snapshot.index) other_cut.cut.hash = other_cut.snapshot.hash;
            try other_cut.publish(io, root, &staged);
            try std.testing.expectError(error.InvalidMetadataSnapshot, runWithKey(a, io, rotate, &shared));
            try generation.publish(io, root, &staged);
            try std.testing.expectError(error.SourceFileChanged, selection.check(io, input, selection.source));
        }
        const recovered = try runWithKey(a, io, input, &shared);
        defer a.free(recovered);
        try std.testing.expectEqualStrings(before, recovered);
        {
            const interrupted = try files.create(io, dir, pending_name, .exclusive);
            defer interrupted.close(io);
            try interrupted.writePositionalAll(io, "interrupted rewrap", 0);
        }
        const after = try runWithKey(a, io, rotate, &shared);
        defer a.free(after);
        const updated = try std.json.parseFromSlice(Receipt, a, after, .{});
        defer updated.deinit();
        const changed = updated.value.catalog_snapshot;
        try std.testing.expect(changed.changed);
        try std.testing.expectEqualStrings("replacement", changed.wrapping_key_id);
        try std.testing.expectEqualStrings("replacement", changed.key_dependency.key_reference);
        try std.testing.expectEqualStrings(original.digest, changed.digest);
        try std.testing.expectEqualStrings(original.ciphertext_digest, changed.ciphertext_digest);
        try std.testing.expect(!std.mem.eql(u8, original.sha256, changed.sha256));
        try std.testing.expectEqualDeep(@as(?wal.Generation, generation), try wal.Generation.read(io, root));
        try tmp.dir.deleteFile(io, "old");
        const retry = try runWithKey(a, io, rotate, &shared);
        defer a.free(retry);
        var reopen = input;
        reopen.operation = .{ .verify = next };
        const current = try runWithKey(a, io, reopen, &shared);
        defer a.free(current);
        try std.testing.expectEqualStrings(current, retry);
        var image = try snapshot.Snapshot.openGeneration(a, io, dir, wal.snapshot_name, group, generation.snapshot.index, epoch, key, input.max_bytes, .{ .owner = policy.owner, .keyring_path = next });
        defer image.deinit();
        try std.testing.expectEqualSlices(u8, bytes, image.encoded());
        try std.testing.expectError(error.FileNotFound, dir.statFile(io, pending_name, .{}));
    }
}
