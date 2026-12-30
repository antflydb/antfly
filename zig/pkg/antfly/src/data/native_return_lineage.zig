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

//! Verify one physical, stopped donor against records pinned by the catalog
//! operator. This does not grant retirement. The audit must also account for
//! every other copy, the authenticated image and rows, and every live target.
const std = @import("std");
const local = @import("antfly_local_sources");
const qp = @import("quepaxa");
const successor = @import("../metadata/quepaxa_successor_plan.zig");
const cutover = @import("../metadata/native_return_cutover.zig");
const Genesis = @import("../metadata/initial_placement.zig").Genesis;
const Identity = @import("../metadata/store_root_enrollment.zig").Identity;
const handoff = @import("../replication/handoff.zig");
const protection = @import("../storage/replica_protection.zig");
const files = @import("../storage/snapshot_files.zig");
const wal = @import("../storage/wal_runtime.zig");
const replica_wal = @import("../quepaxa/replica_wal.zig");
const voter_wal = @import("../quepaxa/voter_wal.zig");
const history = @import("quepaxa_history_archives.zig");
const Allocator = std.mem.Allocator;
const Dir = std.Io.Dir;
const Hash = [32]u8;
const invalid = error.InvalidNativeReturnLineage;

/// Bind the exact public seal records independently of their transport order
/// or JSON byte-array spelling. Authentication still requires verifySeals.
pub fn sealDigest(seals: []const handoff.Receipt) !Hash {
    var storage: [255]*const handoff.Receipt = undefined;
    if (seals.len == 0 or seals.len > storage.len or std.mem.allEqual(u8, &seals[0].plan, 0))
        return error.InvalidHandoffPlan;
    const ordered = storage[0..seals.len];
    for (seals, ordered) |*seal, *slot| slot.* = seal;
    std.mem.sort(*const handoff.Receipt, ordered, {}, struct {
        fn less(_: void, lhs: *const handoff.Receipt, rhs: *const handoff.Receipt) bool {
            return lhs.node < rhs.node;
        }
    }.less);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("Antfly native return source seals v1");
    var count: [8]u8 = undefined;
    std.mem.writeInt(u64, &count, @intCast(seals.len), .little);
    hash.update(&count);
    var previous: u64 = 0;
    for (ordered) |seal| {
        if (seal.node <= previous or !std.meta.eql(seal.plan, seals[0].plan) or
            std.mem.allEqual(u8, &seal.authenticator, 0)) return error.ConflictingHandoff;
        hash.update(&seal.frame());
        previous = seal.node;
    }
    return hash.finalResult();
}

pub const Input = struct {
    directory: []const u8,
    keyring: []const u8,
    envelope: Hash,
    incarnation: [32]u8,
    node: u64,
    group: u64,
    epoch: u64,
    activation_path: []const u8,
    activation: Hash,
    cutover_path: []const u8,
    cutover: Hash,
    authorized: Hash,
    archive: ?Hash = null,

    fn validate(self: Input) !void {
        if (self.directory.len == 0 or self.keyring.len == 0 or self.activation_path.len == 0 or
            self.cutover_path.len == 0 or self.node == 0 or self.group == 0 or
            (self.epoch != 1 and self.epoch != 2) or (self.archive != null and self.epoch != 1) or
            !std.mem.eql(u8, std.fs.path.basename(self.directory), "wal"))
            return error.InvalidArguments;
        for ([_]Hash{ self.envelope, self.activation, self.cutover, self.authorized, self.archive orelse self.authorized }) |digest| {
            if (std.mem.allEqual(u8, &digest, 0)) return error.InvalidArguments;
        }
    }
};

const Record = struct {
    format: []const u8,
    version: u32,
    activation_sha256: []const u8,
    approved_digest: []const u8,
    command: cutover.Command,
    source_seals: []const handoff.Receipt,
};

// This entire record, including all physical verifier IDs, must match the
// independently pinned activation. Never source a verifier from a signature.
const Activation = struct {
    format: []const u8,
    version: u32,
    metadata_group: u64,
    metadata_incarnation: [32]u8,
    genesis: Genesis,
    plan: successor.Plan,
    readiness: successor.Readiness,
    active: successor.ReadyCut,
    enrollments: []const Identity,

    fn enrollment(self: Activation, node: u64) !Identity {
        for (self.enrollments) |entry| if (entry.node_id == node) return entry;
        return invalid;
    }

    fn requireMembers(self: Activation, roster: []const Genesis.Member) !void {
        for (roster) |member| {
            const identity = try self.enrollment(member.node_id);
            if (identity.store_id != member.store_id or identity.root_incarnation != member.root_incarnation or
                !std.meta.eql(identity.public_key, member.root_public_key)) return invalid;
        }
    }

    fn requireEnrollments(self: Activation, command: cutover.Command, source: Genesis) !void {
        const targets = command.plan.target_voters;
        // Exactly one voter changed in place. The removed voter remains
        // enrolled for historical verification and cannot be a new target.
        if (self.enrollments.len != self.genesis.members.len + 1 + targets.len) return invalid;
        for (self.enrollments, 0..) |identity, i| {
            try identity.validate();
            const pin = identity.pq_key_id orelse return invalid;
            if (!std.meta.eql(identity.metadata_incarnation, self.metadata_incarnation) or
                std.mem.allEqual(u8, &pin, 0)) return invalid;
            for (self.enrollments[0..i]) |other| {
                if (other.node_id >= identity.node_id or other.store_id == identity.store_id or
                    other.root_incarnation == identity.root_incarnation or std.meta.eql(other.public_key, identity.public_key) or
                    std.meta.eql(other.pq_key_id, identity.pq_key_id)) return invalid;
            }
        }
        try self.requireMembers(self.genesis.members);
        try self.requireMembers(source.members);
        try self.readiness.verify(self.plan);
        for (self.readiness.receipts) |*receipt| {
            const identity = try self.enrollment(receipt.node_id);
            if (!std.meta.eql(identity.pq_key_id.?, try receipt.proof.keyId())) return invalid;
        }
        var destinations: [255]cutover.readiness.Destination = undefined;
        if (targets.len > destinations.len) return invalid;
        const enrolled = destinations[0..targets.len];
        for (targets, enrolled) |node, *target| {
            const identity = try self.enrollment(node);
            target.* = .{
                .node_id = node,
                .store_id = identity.store_id,
                .root_incarnation = identity.root_incarnation,
                .public_key = identity.public_key,
                .pq_key_id = identity.pq_key_id,
            };
        }
        try command.requireFreshDestinations(self.genesis, source, enrolled);
        try cutover.readiness.verifyAll(command.plan, command.scope, enrolled, command.ready);
    }

    fn authenticate(self: Activation, input: Input, record: Record, peer: Hash) !void {
        const command = record.command;
        const plan = command.plan;
        if (self.version != 1 or record.version != 1 or
            !std.mem.eql(u8, self.format, "native_return_repair_activation") or
            !std.mem.eql(u8, record.format, "native_return_repair_cutover") or
            !std.mem.eql(u8, record.activation_sha256, &std.fmt.bytesToHex(input.activation, .lower)) or
            !std.mem.eql(u8, record.approved_digest, &std.fmt.bytesToHex(input.authorized, .lower)) or
            self.metadata_group != local.common_group_ids.main_metadata_group_id or
            self.metadata_group != command.scope.metadata_group or
            !std.meta.eql(self.metadata_incarnation, input.incarnation) or
            !std.meta.eql(command.scope.metadata_incarnation, input.incarnation) or
            !std.meta.eql(self.active, self.readiness.ready) or plan.source_group != input.group or
            !plan.protected_native or !plan.identified_rows or plan.source_epoch != 2 or
            (plan.source_voters.len != 3 and plan.source_voters.len != 5)) return invalid;
        try command.validate();
        const source = try command.sourceAssignment(self.genesis, .{ .plan = self.plan, .ready = self.active });
        try self.requireEnrollments(command, source);
        try plan.verifySeals(.{ .plan_digest = input.authorized, .verification_root = peer }, record.source_seals);
    }
};

fn pinned(a: Allocator, io: std.Io, file: files.Published, expected: Hash) ![]u8 {
    if (file.before.size == 0) return invalid;
    const bytes = try a.alloc(u8, @intCast(file.before.size));
    errdefer a.free(bytes);
    if (try file.file.readPositionalAll(io, bytes, 0) != bytes.len) return error.SourceFileChanged;
    var digest: Hash = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    if (!std.meta.eql(expected, digest)) return invalid;
    return bytes;
}

fn loadPeerKey(key: *Hash) !void {
    const raw = @import("antfly_platform").env.getenvSlice("ANTFLY_QUEPAXA_PEER_KEY") orelse return error.MissingQuePaxaPeerKey;
    if (raw.len != 64) return error.InvalidQuePaxaPeerKey;
    _ = std.fmt.hexToBytes(key, raw) catch return error.InvalidQuePaxaPeerKey;
    if (std.mem.allEqual(u8, key, 0)) return error.InvalidQuePaxaPeerKey;
}

fn verifyArchive(a: Allocator, io: std.Io, path: []const u8, input: Input, config: anytype, activation: Activation) !void {
    // The history verifier authenticates the complete sealed log and any
    // optional transfer. Also pin the *ordered* original roster and identity,
    // which are absent from its compact inventory receipt.
    const dir = try Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer dir.close(io);
    const manifest = try files.Published.openFile(io, dir, "archive.v1.json", 4095, invalid);
    defer manifest.file.close(io);
    const json = try pinned(a, io, manifest, input.archive.?);
    defer a.free(json);
    const shape = try std.json.parseFromSlice(struct {
        catalog: @import("../metadata/api.zig").CatalogIdentity,
        config: @TypeOf(config),
        cut: qp.membership.Anchor,
        snapshot: ?qp.membership.Anchor = null,
        handoff: ?qp.membership.Anchor = null,
    }, a, json, .{});
    defer shape.deinit();
    const ready = activation.active;
    if (shape.value.catalog.metadata_group_id != activation.metadata_group or
        !std.meta.eql(shape.value.catalog.metadata_incarnation, input.incarnation) or
        !std.meta.eql(shape.value.config, config) or shape.value.snapshot != null or
        shape.value.cut.index != ready.cut.index or !std.meta.eql(shape.value.cut.hash, ready.cut.hash))
        return invalid;
    const encoded = try std.json.Stringify.valueAlloc(a, ready, .{});
    defer a.free(encoded);
    const audit = try history.verifyRetained(a, io, path, input.keyring, input.archive.?, encoded);
    defer a.free(audit);
    const current = try Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer current.close(io);
    try manifest.requireCurrent(io, current);
}

fn verifyWal(comptime count: usize, a: Allocator, io: std.Io, input: Input, activation: Activation, plan: handoff.ReturnPlan) !void {
    const Log = qp.ReplicaLog(count, wal.WAL);
    const ready = activation.active;
    const roster = if (input.epoch == 1) activation.genesis.members else activation.plan.successor;
    if (roster.len != count) return invalid;
    var members: [count]u64 = undefined;
    for (roster, &members) |member, *node| node.* = member.node_id;
    if (std.mem.indexOfScalar(u64, &members, input.node) == null) return invalid;
    const parent: qp.membership.Anchor = .{ .index = ready.cut.index, .hash = ready.cut.hash };
    const config: Log.Config = .{
        .group = input.group,
        .node = input.node,
        .members = members,
        .epoch = input.epoch,
        .ordered_membership = true,
        .incarnation = input.incarnation,
        .application = plan.source_application,
        .parent = if (input.epoch == 2) parent else null,
    };
    const path = std.fs.path.dirname(input.directory) orelse return invalid;
    if (input.archive != null) return verifyArchive(a, io, path, input, config, activation);
    const root = try Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer root.close(io);
    // Never open the original WAL as an alternative to a selected generation.
    if (try voter_wal.Generation.read(io, root) != null) return invalid;
    const journal_path = try a.dupeSentinel(u8, input.directory, 0);
    defer a.free(journal_path);
    var owner: protection.OwnerBuffer = undefined;
    var options: wal.WalOptions = .{ .backend = .lsm, .read_only = true };
    try replica_wal.bindJournal(&options, &owner, config, .wal, input.keyring, .retained);
    var journal = try wal.WAL.open(journal_path.ptr, options);
    defer journal.close();
    var log = try Log.recover(a, &journal, config);
    defer log.deinit();
    const verified = try log.handoffInfo(a);
    if (verified.compacted_through != 0 or verified.snapshot_base != null or
        verified.anchor.index != log.committed or !std.meta.eql(try log.prefixHash(parent.index), parent.hash))
        return invalid;
    if (input.epoch == 1) {
        if (!std.meta.eql(verified.anchor, parent) or
            !std.meta.eql(try log.successorPlanDigest(a), @as(?Hash, ready.plan_digest))) return invalid;
    } else {
        try log.requirePredecessorPlan(a, ready.plan_digest);
        const seal = try log.raftReturn(a);
        if (verified.anchor.index != plan.cut or seal.cut != plan.cut or
            !std.meta.eql(seal.plan_digest, input.authorized) or
            !std.meta.eql(try log.prefixHash(plan.cut - 1), plan.prefix_hash)) return invalid;
    }
    const current = try Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer current.close(io);
    if (try voter_wal.Generation.read(io, current) != null) return error.SourceFileChanged;
}

fn report(a: Allocator, input: Input, activation: Activation, record: Record) ![]u8 {
    const plan = record.command.plan;
    var predecessor: [5]u64 = undefined;
    for (activation.genesis.members, 0..) |member, i| predecessor[i] = member.node_id;
    const roots = try a.alloc(struct { node: u64, root: [32]u8 }, activation.enrollments.len);
    defer a.free(roots);
    for (activation.enrollments, roots) |identity, *value| {
        var root: [16]u8 = undefined;
        std.mem.writeInt(u128, &root, identity.root_incarnation, .little);
        value.* = .{ .node = identity.node_id, .root = std.fmt.bytesToHex(root, .lower) };
    }
    return std.json.Stringify.valueAlloc(a, .{
        .format = "native_return_lineage",
        .version = 1,
        .activation_sha256 = std.fmt.bytesToHex(input.activation, .lower),
        .cutover_sha256 = std.fmt.bytesToHex(input.cutover, .lower),
        .plan_sha256 = std.fmt.bytesToHex(input.authorized, .lower),
        .source_seals_sha256 = std.fmt.bytesToHex(try sealDigest(record.source_seals), .lower),
        .envelope_sha256 = std.fmt.bytesToHex(input.envelope, .lower),
        .manifest_sha256 = if (input.archive) |hash| std.fmt.bytesToHex(hash, .lower) else null,
        .source_incarnation = input.incarnation,
        .group = input.group,
        .application = plan.source_application,
        .node = input.node,
        .epoch = input.epoch,
        .ready = activation.active,
        .predecessor_voters = predecessor[0..activation.genesis.members.len],
        .roots = roots,
        .cut = plan.cut,
        .prefix_hash = std.fmt.bytesToHex(plan.prefix_hash, .lower),
        .image_sha256 = std.fmt.bytesToHex(plan.snapshot_sha256, .lower),
        .receipts_sha256 = std.fmt.bytesToHex(plan.receipts_sha256, .lower),
    }, .{});
}

pub fn verify(a: Allocator, io: std.Io, input: Input) ![]u8 {
    try input.validate();
    const cwd = Dir.cwd();
    const first = try files.Published.openFile(io, cwd, input.activation_path, 2 * successor.max_bytes, invalid);
    defer first.file.close(io);
    const second = try files.Published.openFile(io, cwd, input.cutover_path, cutover.max_bytes + successor.max_bytes, invalid);
    defer second.file.close(io);
    const activation_json = try pinned(a, io, first, input.activation);
    defer a.free(activation_json);
    const cutover_json = try pinned(a, io, second, input.cutover);
    defer a.free(cutover_json);
    const activation = try std.json.parseFromSlice(Activation, a, activation_json, .{});
    defer activation.deinit();
    const record = try std.json.parseFromSlice(Record, a, cutover_json, .{});
    defer record.deinit();
    {
        var peer: Hash = undefined;
        defer std.crypto.secureZero(u8, &peer);
        try loadPeerKey(&peer);
        try activation.value.authenticate(input, record.value, peer);
    }
    const dir = try cwd.openDir(io, input.directory, .{ .follow_symlinks = false });
    defer dir.close(io);
    const enrolled = try protection.Journal.enrollment(io, dir, .retained) orelse return invalid;
    const envelope = try files.Published.openFile(io, dir, "directory.key", local.common_directory_key.max_envelope_bytes, invalid);
    defer envelope.file.close(io);
    const bytes = try pinned(a, io, envelope, input.envelope);
    defer a.free(bytes);
    if (!files.sameVersion(envelope.before, enrolled.key)) return error.SourceFileChanged;
    const plan = record.value.command.plan;
    switch (plan.source_voters.len) {
        inline 3, 5 => |n| try verifyWal(n, a, io, input, activation.value, plan),
        else => return invalid,
    }
    const selected = try cwd.openDir(io, input.directory, .{ .follow_symlinks = false });
    defer selected.close(io);
    const current = try protection.Journal.enrollment(io, selected, .retained) orelse return error.SourceFileChanged;
    if (!files.sameVersion(current.marker, enrolled.marker)) return error.SourceFileChanged;
    try envelope.requireCurrent(io, selected);
    try first.requireCurrent(io, cwd);
    try second.requireCurrent(io, cwd);
    return report(a, input, activation.value, record.value);
}

test "native return lineage binds every public ARQ1 record in voter order" {
    const t = std.testing;
    const low: handoff.Receipt = .{ .node = 2, .plan = @splat(1), .authenticator = @splat(2) };
    const high: handoff.Receipt = .{ .node = 300, .plan = @splat(1), .authenticator = @splat(44) };
    const expected = try sealDigest(&.{ low, high });
    try t.expectEqualStrings("036ba12b6948c25dc13e94e1d5477b88fdacfe7f70b73dfbda93f521c8b98457", &std.fmt.bytesToHex(expected, .lower));
    try t.expectEqual(expected, try sealDigest(&.{ high, low }));
    try t.expect(!std.meta.eql(expected, try sealDigest(&.{low})));
    var changed = low;
    changed.authenticator[0] ^= 1;
    try t.expect(!std.meta.eql(expected, try sealDigest(&.{ changed, high })));
    try t.expectError(error.ConflictingHandoff, sealDigest(&.{ changed, high, low }));
    changed.plan[0] ^= 1;
    try t.expectError(error.ConflictingHandoff, sealDigest(&.{ changed, high }));
    try t.expectError(error.InvalidHandoffPlan, sealDigest(&.{}));
}

test "native return lineage pins repair signers and every reopened target" {
    const fixture = @import("../metadata/consensus_proof_fixture.zig");
    const incarnation: [32]u8 = @splat('a');
    const catalog = local.common_group_ids.main_metadata_group_id;
    var identities: [6]Identity = undefined;
    var physical: [6]fixture.State = undefined;
    var members: [4]Genesis.Member = undefined;
    for (&identities, &physical, 0..) |*identity, *root, i| {
        const node: u64 = @intCast(i + 1);
        const seed: [32]u8 = @splat(@as(u8, @intCast(node)));
        const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
        root.* = .{ .root_incarnation = node + 20, .seed = seed, .public_key = pair.public_key.toBytes() };
        identity.* = .{
            .metadata_incarnation = incarnation,
            .node_id = node,
            .store_id = node + 10,
            .root_incarnation = root.root_incarnation,
            .public_key = root.public_key,
            .pq_key_id = (try fixture.signer(root.*)).key_id,
        };
        if (i < members.len) members[i] = .{
            .node_id = node,
            .store_id = identity.store_id,
            .root_incarnation = identity.root_incarnation,
            .root_public_key = identity.public_key,
        };
    }
    const repair: successor.Plan = .{
        .metadata_group = catalog,
        .metadata_incarnation = incarnation,
        .table_id = 9,
        .group = 12,
        .application = 91,
        .predecessor_epoch = 1,
        .predecessor = members[0..3],
        .successor = &.{ members[0], members[1], members[3] },
    };
    const active = try successor.ReadyCut.init(repair, .{ .index = 5, .hash = @splat(5) });
    var proofs: [2]successor.ReadyReceipt = undefined;
    for (&proofs, physical[0..2], members[0..2]) |*proof, root, member| {
        proof.* = try successor.ReadyReceipt.sign(active, member, root, &try fixture.signer(root));
    }
    const activation: Activation = .{
        .format = "native_return_repair_activation",
        .version = 1,
        .metadata_group = catalog,
        .metadata_incarnation = incarnation,
        .genesis = repair.assignment(repair.predecessor),
        .plan = repair,
        .readiness = .{ .ready = active, .receipts = &proofs },
        .active = active,
        .enrollments = &identities,
    };
    var plan: handoff.ReturnPlan = .{
        .migration = 3,
        .source_group = 12,
        .source_epoch = 2,
        .source_application = 91,
        .source_incarnation = incarnation,
        .source_voters = &.{ 1, 2, 4 },
        .target_group = 12,
        .target_incarnation = @splat('b'),
        .target_voters = &.{ 5, 6 },
        .image_source = 1,
        .identified_rows = true,
        .protected_native = true,
        .cut = 8,
        .prefix_hash = @splat(3),
        .snapshot_sha256 = @splat(4),
        .receipts_sha256 = @splat(7),
    };
    plan.capture_pin = try plan.captureAuthenticator(@splat(8));
    const scope: cutover.readiness.Scope = .{
        .metadata_group = catalog,
        .metadata_incarnation = incarnation,
        .table_id = 9,
        .target_group = 12,
        .plan_digest = try plan.digest(),
    };
    var ready: [2]cutover.readiness.Receipt = undefined;
    for (&ready, physical[4..], identities[4..]) |*receipt, root, identity| {
        receipt.* = try cutover.readiness.Receipt.sign(scope, .{
            .node_id = identity.node_id,
            .store_id = identity.store_id,
            .root_incarnation = identity.root_incarnation,
            .public_key = identity.public_key,
        }, root, &try fixture.signer(root));
    }
    const command: cutover.Command = .{ .plan = plan, .scope = scope, .ready = &ready };
    const source = try command.sourceAssignment(activation.genesis, .{ .plan = repair, .ready = active });
    try activation.requireEnrollments(command, source);
    // Possession of a valid signing pair cannot override an enrollment pin.
    const original = identities;
    identities[0].pq_key_id = @as(Hash, @splat(15));
    try std.testing.expectError(invalid, activation.requireEnrollments(command, source));
    identities = original;
    identities[2].pq_key_id = null;
    try std.testing.expectError(invalid, activation.requireEnrollments(command, source));
    identities = original;
    identities[4].pq_key_id = @as(Hash, @splat(16));
    try std.testing.expectError(error.InvalidReturnReadinessSignature, activation.requireEnrollments(command, source));
}
