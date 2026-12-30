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

//! Immutable managed checkpoint succession evidence. The metadata owner
//! appends this archive in the same transaction as the live installation,
//! roster and policy floor. Only the owner commits or aborts the transaction.
//! Deterministic replay checks signed ciphertext commitments without KMS I/O.
//! The data owner authenticates and opens the sealed manifests at recovery.
const std = @import("std");
const local = @import("antfly_local_sources");
const signing = local.storage_db_root_signing_identity;
const secret = local.common_secret_record;
const policy = @import("managed_checkpoint_policy.zig");
const cohort = @import("managed_replica_cohort.zig");
const successor = @import("managed_checkpoint_successor.zig");
const history = @import("managed_checkpoint_history.zig");
const files = @import("managed_successor_files.zig");
const table_file = @import("managed_table_file.zig");
const hybrid = @import("hybrid_proof.zig");
const activation = @import("../raft/transport/managed_checkpoint_activation.zig");
const lineage = @import("../data/storage/managed_decoder_lineage.zig");
const selection = @import("../data/cohort_selection.zig");
const A = std.mem.Allocator;
const Hash = std.crypto.hash.sha2.Sha256;
pub const Digest = [32]u8;

// All integers in keys and values are big endian. Revision zero holds the
// original activation. The forward edge at each predecessor prevents forks.
// Split the signed history record so no row exceeds the existing roster cap.
const kind = ":managed-checkpoint-archive:v1:";
const index_part = 0;
const edge_part = 1;
const roster_part = 2;
const source_part = 3;
const converted_part = 4;
const record_part = 5;
const first_slot = 0x100;
const max_manifest = @import("raft_engine").runtime.storage_iface.SnapshotArtifact.max_application_manifest_bytes;
const max_pages = (history.max_bytes + cohort.max_bytes - 1) / cohort.max_bytes;
pub const max_rows_per_transition = 5 + max_pages + cohort.max_replicas;
pub const max_key_bytes = 128;
pub const max_value_bytes = cohort.max_bytes;
pub const max_transition_bytes = Index.size + 2 * policy.Activation.encoded_size + 32 + cohort.max_bytes +
    2 * max_manifest + history.max_bytes + cohort.max_replicas * Slot.limit;

comptime {
    if (max_manifest > max_value_bytes or Slot.limit > max_value_bytes or Index.size > max_value_bytes or
        record_part + max_pages > first_slot or cohort.max_replicas > std.math.maxInt(u8))
        @compileError("managed checkpoint archive layout exceeds its bounded row format");
}

pub fn prefix(buf: []u8, group: u64) ![]const u8 {
    if (group == 0) return error.InvalidCheckpointActivation;
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}" ++ kind, .{group});
}

pub const Address = struct {
    data: u64,
    revision: u64,
    part: u16,

    pub fn key(self: Address, buf: []u8, group: u64) ![]const u8 {
        if (!local.common_group_ids.isDataGroupId(self.data) or self.data == group or
            (self.revision == 0 and self.part != index_part) or
            (self.part >= record_part + max_pages and (self.part < first_slot or self.part >= first_slot + cohort.max_replicas)))
            return error.InvalidCheckpointActivation;
        const head = try prefix(buf, group);
        const suffix = try std.fmt.bufPrint(buf[head.len..], "{x:0>16}:{x:0>16}:{x:0>4}", .{ self.data, self.revision, self.part });
        return buf[0 .. head.len + suffix.len];
    }
};

/// Address-only cross-check for a single data group in byte order. Each
/// predecessor owns its outgoing edge. The initial predecessor has no
/// index of its own, and the terminal publication has no outgoing edge.
/// Only the metadata owner replays the private values and signed history.
pub const AddressSequence = struct {
    phase: enum { empty, origin, predecessor, indexed } = .empty,
    revision: u64 = 0,
    part: u16 = 0,
    outgoing: bool = false,
    prior_slots: u16 = 0,

    pub const Tip = struct { revision: u64, slots: u16 };

    pub fn present(self: *const AddressSequence) bool {
        return self.phase != .empty;
    }

    fn slots(self: *const AddressSequence) !u16 {
        // A replacement preserves the number of replicas. Every index
        // names a surviving donor and a different incoming voter.
        if (self.part < first_slot + 1) return error.InvalidCheckpointActivation;
        const count = self.part - first_slot + 1;
        if (self.prior_slots != 0 and self.prior_slots != count) return error.InvalidCheckpointActivation;
        return count;
    }

    /// The caller decodes canonical addresses and associates them by group.
    pub fn observe(self: *AddressSequence, address: Address) !void {
        switch (self.phase) {
            .empty => {
                if (address.revision != 0 or address.part != index_part) return error.InvalidCheckpointActivation;
                self.phase = .origin;
            },
            .origin => {
                if (address.revision == 0 or address.part != edge_part) return error.InvalidCheckpointActivation;
                self.phase = .predecessor;
            },
            .predecessor => {
                if (address.revision <= self.revision or address.part != index_part) return error.InvalidCheckpointActivation;
                self.phase = .indexed;
            },
            .indexed => {
                if (address.revision != self.revision) {
                    if (address.revision < self.revision or address.part != index_part or !self.outgoing)
                        return error.InvalidCheckpointActivation;
                    self.prior_slots = try self.slots();
                    self.outgoing = false;
                } else {
                    // The terminal index skips its edge. A contiguous
                    // history of one or more pages precedes the file slots.
                    const terminal_roster = self.part == index_part and address.part == roster_part;
                    const first_file = self.part >= record_part and self.part < first_slot and address.part == first_slot;
                    if (!terminal_roster and !first_file and address.part != self.part + 1)
                        return error.InvalidCheckpointActivation;
                    if (address.part == edge_part) self.outgoing = true;
                }
            },
        }
        self.revision = address.revision;
        self.part = address.part;
    }

    pub fn terminal(self: *const AddressSequence) !?Tip {
        if (!self.present()) return null;
        if (self.phase != .indexed or self.outgoing) return error.InvalidCheckpointActivation;
        return .{ .revision = self.revision, .slots = try self.slots() };
    }
};

pub fn decodeKey(group: u64, key: []const u8) !?Address {
    var buf: [max_key_bytes]u8 = undefined;
    const head = try prefix(&buf, group);
    if (!std.mem.startsWith(u8, key, head)) return null;
    const raw = key[head.len..];
    if (raw.len != 38) return error.InvalidCheckpointActivation;
    const address: Address = .{
        .data = std.fmt.parseInt(u64, raw[0..16], 16) catch return error.InvalidCheckpointActivation,
        .revision = std.fmt.parseInt(u64, raw[17..33], 16) catch return error.InvalidCheckpointActivation,
        .part = std.fmt.parseInt(u16, raw[34..38], 16) catch return error.InvalidCheckpointActivation,
    };
    if (!std.mem.eql(u8, key, try address.key(&buf, group))) return error.InvalidCheckpointActivation;
    return address;
}

pub fn recordGroup(key: []const u8) !?u64 {
    const start = "metadata:".len;
    const end = start + 16;
    if (key.len < end or !std.mem.startsWith(u8, key, "metadata:") or !std.mem.startsWith(u8, key[end..], kind))
        return null;
    const group = std.fmt.parseInt(u64, key[start..end], 16) catch return error.InvalidCheckpointActivation;
    if (try decodeKey(group, key) == null) return error.InvalidCheckpointActivation;
    return group;
}

pub fn isRecordKey(key: []const u8) bool {
    return (recordGroup(key) catch return false) != null;
}

const Location = struct {
    group: u64,
    data: u64,
    revision: u64,

    fn at(self: Location, buf: []u8, part: u16) ![]const u8 {
        return (Address{ .data = self.data, .revision = self.revision, .part = part }).key(buf, self.group);
    }

    fn prior(self: Location, revision: u64) Location {
        return .{ .group = self.group, .data = self.data, .revision = revision };
    }
};

fn digest(bytes: []const u8) Digest {
    var result: Digest = undefined;
    Hash.hash(bytes, &result, .{});
    return result;
}

fn absorb(hash: *Hash, bytes: []const u8) void {
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(bytes.len), .big);
    hash.update(&len);
    hash.update(bytes);
}

fn manifestIdentity(buf: *[160]u8, binding: [16]u8, seal: successor.Seal) secret.Identity {
    const cut = seal.cut;
    return .{
        .scope = "antfly/data-raft/cohort-checkpoint/v1",
        .key = std.fmt.bufPrint(buf, "{x}/group-{d}/index-{d}/term-{d}/donor-{d}", .{ &binding, cut.group, cut.index, cut.term, cut.donor }) catch unreachable,
        .revision = 1,
    };
}

pub fn requireManifest(scope: cohort.Scope, seal: successor.Seal, encrypted: []const u8) !void {
    if (encrypted.len == 0 or encrypted.len > max_manifest or !std.meta.eql(digest(encrypted), seal.manifest_sha256))
        return error.CheckpointActivationChanged;
    var buf: [160]u8 = undefined;
    const expected = manifestIdentity(&buf, try scope.range.scope(.{ .bytes = scope.primary_policy }), seal);
    const envelope = try secret.decode(encrypted);
    if (envelope.cipher != .aes256_gcm or envelope.ciphertext.len == 0 or !expected.eql(envelope.identity))
        return error.InvalidCheckpointActivation;
}

// A skew binary jump covers one parent, or two equal older jumps and
// one parent. This needs one fixed-size link per publication and at most
// one extra index lookup to derive the next link. Revisions need not be
// contiguous. We compare them only after authenticating the target header.
const Jump = struct {
    span: u64 = 0,
    revision: u64 = 0,
    checksum: Digest = @splat(0),

    fn after(reader: anytype, where: Location, parent: Index) !Jump {
        if (parent.jump.span != 0) {
            const middle = try parent.jump.follow(reader, where, parent.published.scope);
            if (middle.jump.span == parent.jump.span) {
                if (parent.jump.span >= (std.math.maxInt(u64) >> 1)) return error.CheckpointActivationChanged;
                return .{
                    .span = 2 * parent.jump.span + 1,
                    .revision = middle.jump.revision,
                    .checksum = middle.jump.checksum,
                };
            }
        }
        return .{ .span = 1, .revision = parent.published.revision, .checksum = parent.checksum };
    }

    fn follow(self: Jump, reader: anytype, where: Location, scope: policy.Scope) !Index {
        var buf: [max_key_bytes]u8 = undefined;
        const bytes = try reader.get(try where.prior(self.revision).at(&buf, index_part));
        if (bytes.len != Index.size) return error.InvalidCheckpointActivation;
        const floor = try policy.Activation.decode(bytes[Index.floor_at..Index.previous_at]);
        if (floor.revision != self.revision or !std.meta.eql(floor.scope, scope)) return error.CheckpointActivationChanged;
        const target = try Index.decode(bytes, floor);
        if (!std.meta.eql(target.checksum, self.checksum)) return error.CheckpointActivationChanged;
        return target;
    }
};

const Index = struct {
    decision: successor.Decision,
    published: policy.Activation,
    previous: Digest,
    count: u8,
    record_bytes: u32,
    jump: Jump = .{},
    body_checksum: Digest = @splat(0),
    checksum: Digest = @splat(0),

    const magic = "AFMSA\x01";
    const floor_at = magic.len + successor.Decision.encoded_size;
    const previous_at = floor_at + policy.Activation.encoded_size;
    const count_at = previous_at + 32;
    const size_at = count_at + 1;
    const span_at = size_at + 4;
    const revision_at = span_at + 8;
    const jump_at = revision_at + 8;
    const body_at = jump_at + 32;
    const checksum_at = body_at + 32;
    const size = checksum_at + 32;

    fn encode(self: Index) ![size]u8 {
        var bytes: [size]u8 = undefined;
        bytes[0..magic.len].* = magic.*;
        bytes[magic.len..floor_at].* = try self.decision.encode();
        bytes[floor_at..previous_at].* = try self.published.encode();
        bytes[previous_at..count_at].* = self.previous;
        bytes[count_at] = self.count;
        std.mem.writeInt(u32, bytes[size_at..span_at], self.record_bytes, .big);
        std.mem.writeInt(u64, bytes[span_at..revision_at], self.jump.span, .big);
        std.mem.writeInt(u64, bytes[revision_at..jump_at], self.jump.revision, .big);
        bytes[jump_at..body_at].* = self.jump.checksum;
        bytes[body_at..checksum_at].* = self.body_checksum;
        bytes[checksum_at..].* = self.checksum;
        return bytes;
    }

    fn decode(bytes: []const u8, floor: policy.Activation) !Index {
        if (bytes.len != size or !std.mem.startsWith(u8, bytes, magic)) return error.InvalidCheckpointActivation;
        const result: Index = .{
            .decision = try successor.Decision.decode(bytes[magic.len..floor_at]),
            .published = try policy.Activation.decode(bytes[floor_at..previous_at]),
            .previous = bytes[previous_at..count_at].*,
            .count = bytes[count_at],
            .record_bytes = std.mem.readInt(u32, bytes[size_at..span_at], .big),
            .jump = .{
                .span = std.mem.readInt(u64, bytes[span_at..revision_at], .big),
                .revision = std.mem.readInt(u64, bytes[revision_at..jump_at], .big),
                .checksum = bytes[jump_at..body_at].*,
            },
            .body_checksum = bytes[body_at..checksum_at].*,
            .checksum = bytes[checksum_at..][0..32].*,
        };
        if (!std.meta.eql(result.checksum, commitment(bytes)) or
            !std.meta.eql(result.published, floor) or result.count < 2 or result.record_bytes == 0 or
            result.record_bytes > history.max_bytes or std.mem.allEqual(u8, &result.checksum, 0) or
            !std.meta.eql(result.decision.predecessor.scope, floor.scope) or
            !std.meta.eql(result.decision.cut.cohort, floor.cohort) or
            result.decision.cut.catalog_revision < result.decision.predecessor.revision or
            result.decision.predecessor.revision >= floor.revision or result.decision.cut.catalog_revision >= floor.revision)
            return error.CheckpointActivationChanged;
        const link = result.jump;
        const before = result.decision.predecessor.revision;
        if (std.mem.allEqual(u8, &result.previous, 0)) {
            if (!std.meta.eql(link, Jump{})) return error.CheckpointActivationChanged;
        } else if (link.span == 0 or link.span >= floor.revision or (link.span & (link.span +% 1)) != 0 or
            link.revision == 0 or link.revision > before or std.mem.allEqual(u8, &link.checksum, 0) or
            (link.span == 1) != (link.revision == before) or (link.span == 1 and !std.meta.eql(link.checksum, result.previous)))
            return error.CheckpointActivationChanged;
        return result;
    }

    // Committing the body digest in the header lets a remote reader check
    // a short ancestry path without downloading every intervening payload.
    fn bodyHash() Hash {
        var hash = Hash.init(.{});
        hash.update("antfly/managed-checkpoint-archive/body/v1");
        return hash;
    }

    fn commitment(bytes: []const u8) Digest {
        var hash = Hash.init(.{});
        hash.update("antfly/managed-checkpoint-archive/v1");
        hash.update(bytes[0..checksum_at]);
        return hash.finalResult();
    }

    fn finish(self: *Index, body: Digest) ![size]u8 {
        self.body_checksum = body;
        var bytes = try self.encode();
        self.checksum = commitment(&bytes);
        bytes[checksum_at..].* = self.checksum;
        return bytes;
    }

    fn edge(self: Index) ![policy.Activation.encoded_size + 32]u8 {
        return (try self.published.encode()) ++ self.checksum;
    }

    fn requireAfter(self: Index, old: Index) !void {
        const before = old.decision.target.converted;
        const after = self.decision.sealed;
        if (!std.meta.eql(self.decision.predecessor, old.published) or !std.meta.eql(self.previous, old.checksum) or
            self.decision.membership.generation <= old.decision.membership.generation or
            self.decision.cut.catalog_revision < old.published.revision or
            after.cut.index < before.cut.index or after.cut.term < before.cut.term or
            (after.cut.index == before.cut.index and !std.meta.eql(after, before)))
            return error.CheckpointActivationChanged;
    }

    fn rows(self: Index) usize {
        return 5 + (@as(usize, self.record_bytes) + cohort.max_bytes - 1) / cohort.max_bytes + self.count;
    }
};

// Each slot keeps the original file rows verbatim, including any retained
// rotation chain. The offer's plan and installation receipt already appear
// in the next row. Store only its detached signatures and wrapper commitment.
const Slot = struct {
    previous: []const u8,
    next: []const u8,
    signature: [64]u8,
    mldsa87: signing.EncodedSignature,
    wrapping: Digest,

    const pq_at = 4 + 64;
    const wrap_at = pq_at + @sizeOf(signing.EncodedSignature);
    const fixed = wrap_at + 32;
    const limit = 128 * 1024;

    fn encode(buf: []u8, pair: files.Slot, installation: *const files.Installation) ![]const u8 {
        const before = pair.previous.value;
        const after = pair.next.value;
        if (before.len == 0 or after.len == 0 or before.len > limit - fixed or after.len > limit - fixed - before.len)
            return error.CatalogCommandTooLarge;
        std.mem.writeInt(u32, buf[0..4], @intCast(before.len), .big);
        buf[4..pq_at].* = installation.offer.signature;
        buf[pq_at..wrap_at].* = installation.offer.mldsa87;
        buf[wrap_at..fixed].* = installation.wrapping_sha256;
        @memcpy(buf[fixed..][0..before.len], before);
        @memcpy(buf[fixed + before.len ..][0..after.len], after);
        return buf[0 .. fixed + before.len + after.len];
    }

    fn decode(bytes: []const u8) !Slot {
        if (bytes.len <= fixed or bytes.len > limit) return error.InvalidCheckpointActivation;
        const n: usize = std.mem.readInt(u32, bytes[0..4], .big);
        if (n == 0 or n >= bytes.len - fixed) return error.InvalidCheckpointActivation;
        return .{
            .previous = bytes[fixed..][0..n],
            .next = bytes[fixed + n ..],
            .signature = bytes[4..pq_at].*,
            .mldsa87 = bytes[pq_at..wrap_at].*,
            .wrapping = bytes[wrap_at..fixed].*,
        };
    }
};

fn Indexed(comptime Rows: type) type {
    return struct {
        rows: Rows,

        pub fn get(self: @This(), key: []const u8) anyerror![]const u8 {
            if (comptime @typeInfo(@TypeOf(self.rows.get(key))) == .optional)
                return self.rows.get(key) orelse error.NotFound;
            return self.rows.get(key);
        }
    };
}

/// Adapt a snapshot index with optional lookups to the metadata transaction
/// reader interface. Keep the underlying index alive during verification.
pub fn indexed(rows: anytype) Indexed(@TypeOf(rows)) {
    return .{ .rows = rows };
}

fn optional(reader: anytype, key: []const u8) !?[]const u8 {
    return reader.get(key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
}

fn absent(reader: anytype, key: []const u8) !void {
    if (try optional(reader, key) != null) return error.CheckpointActivationChanged;
}

fn requireEdge(reader: anytype, where: Location, index: Index) !void {
    var buf: [max_key_bytes]u8 = undefined;
    const edge = try reader.get(try where.prior(index.decision.predecessor.revision).at(&buf, edge_part));
    if (!std.mem.eql(u8, edge, &try index.edge())) return error.CheckpointActivationChanged;
}

pub fn bootstrapHandoff(reader: anytype, group: u64, scope: policy.Scope, floor: ?policy.Activation) !?policy.Handoff {
    if (floor) |active| return handoff(reader, group, active);
    const origin: Location = .{ .group = group, .data = scope.data_group, .revision = 0 };
    var buf: [max_key_bytes]u8 = undefined;
    try absent(reader, try origin.at(&buf, index_part));
    return null;
}

/// A normal bootstrap needs only the current index and its forward edge.
/// A missing terminal cannot silently make an archived range an initial one.
pub fn handoff(reader: anytype, group: u64, floor: policy.Activation) !?policy.Handoff {
    const where: Location = .{ .group = group, .data = floor.scope.data_group, .revision = floor.revision };
    var buf: [max_key_bytes]u8 = undefined;
    try absent(reader, try where.at(&buf, edge_part));
    const bytes = (try optional(reader, try where.at(&buf, index_part))) orelse {
        try absent(reader, try where.prior(0).at(&buf, index_part));
        return null;
    };
    const index = try Index.decode(bytes, floor);
    try requireEdge(reader, where, index);
    return .{ .published = floor, .checksum = index.checksum };
}

// The skew binary decomposition contains at most one span per bit plus
// one repeated smallest span. After skipping whole spans, descent within
// one span takes at most a parent and one jump per remaining level. Bound
// work by the u64 revision space, never by the number of replacements.
const max_ancestor_steps = 3 * @bitSizeOf(u64) + 2;
pub const max_ancestor_rows = 2 * max_ancestor_steps + 2;
pub const max_ancestor_bytes = (max_ancestor_steps + 2) * Index.size + max_ancestor_steps * (policy.Activation.encoded_size + 32);

/// Follow only retained parent links from the independently pinned terminal.
/// No caller-selected revision can address another range or an orphaned fork.
pub fn requireAncestor(reader: anytype, group: u64, request: policy.HandoffRead) !void {
    const terminal = request.terminal;
    const prior = request.prior orelse return;
    if (prior.operation != null or prior.published.revision >= terminal.published.revision or
        !std.meta.eql(prior.published.scope, terminal.published.scope)) return error.CheckpointActivationChanged;
    var where: Location = .{ .group = group, .data = terminal.published.scope.data_group, .revision = terminal.published.revision };
    var buf: [max_key_bytes]u8 = undefined;
    var index = try Index.decode(try reader.get(try where.at(&buf, index_part)), terminal.published);
    if (!std.meta.eql(index.checksum, terminal.checksum)) return error.CheckpointActivationChanged;
    for (0..max_ancestor_steps) |_| {
        const parent = index.decision.predecessor;
        if (parent.revision < prior.published.revision or std.mem.allEqual(u8, &index.previous, 0))
            return error.CheckpointActivationChanged;
        try requireEdge(reader, where, index);
        // Always finish with an immediate predecessor check, including
        // the forward edge out of the requested ancestor.
        if (index.jump.span > 1 and index.jump.revision > prior.published.revision) {
            index = try index.jump.follow(reader, where, terminal.published.scope);
            where = where.prior(index.published.revision);
            continue;
        }
        where = where.prior(parent.revision);
        const older = try Index.decode(try reader.get(try where.at(&buf, index_part)), parent);
        try index.requireAfter(older);
        if (parent.revision == prior.published.revision) {
            if (!std.meta.eql(parent, prior.published) or !std.meta.eql(older.checksum, prior.checksum))
                return error.CheckpointActivationChanged;
            return;
        }
        index = older;
    }
    return error.CheckpointActivationChanged;
}

/// Borrowed until the next reader operation. read() authenticates the bytes
/// against the selected cohort digest before it accesses another archive row.
pub fn handoffRoster(reader: anytype, group: u64, selected: policy.Handoff) ![]const u8 {
    const where: Location = .{ .group = group, .data = selected.published.scope.data_group, .revision = selected.published.revision };
    var buf: [max_key_bytes]u8 = undefined;
    return reader.get(try where.at(&buf, roster_part));
}

fn retainedKeys(owner: A, scratch: A, reader: anytype, group: u64, members: cohort.Cohort) ![]signing.PqPublicKey {
    const keys = try owner.alloc(signing.PqPublicKey, members.replicas.len);
    errdefer owner.free(keys);
    for (members.replicas, keys) |*member, *key| {
        const public = (try hybrid.retainedRootVerifier(scratch, reader, group, member.identity, true)) orelse return error.InvalidCheckpointVerifier;
        key.* = public.*;
    }
    return keys;
}

pub const Commit = struct {
    decision: successor.Decision,
    current: successor.Current,
    published: policy.Activation,
    approvals: []const activation.Approval,
    installations: []const files.Installation,
    source_manifest: []const u8,
    converted_manifest: []const u8,
};

/// The caller publishes precisely this roster and these next file values.
/// Pin the checksum alongside the approved publication for independent reads.
pub const Publication = struct {
    checksum: Digest,
    roster: []const u8,
    plan: files.Plan,

    pub fn deinit(self: Publication, a: A) void {
        a.free(self.roster);
        self.plan.deinit(a);
    }
};

const Body = struct {
    where: Location,
    roster: []const u8,
    source: []const u8,
    converted: []const u8,
    record: []const u8,
    slots: []const files.Slot,
    installations: []const files.Installation,

    fn part(self: Body, txn: anytype, n: u16, bytes: []const u8, hash: ?*Hash) !void {
        var buf: [max_key_bytes]u8 = undefined;
        const key = try self.where.at(&buf, n);
        if (hash) |state| {
            try absent(txn, key);
            absorb(state, bytes);
        } else try txn.put(key, bytes);
    }

    fn visit(self: Body, txn: anytype, scratch: []u8, hash: ?*Hash) !void {
        try self.part(txn, roster_part, self.roster, hash);
        try self.part(txn, source_part, self.source, hash);
        try self.part(txn, converted_part, self.converted, hash);
        var rest = self.record;
        var page: u16 = record_part;
        while (rest.len != 0) : (page += 1) {
            const n = @min(rest.len, cohort.max_bytes);
            try self.part(txn, page, rest[0..n], hash);
            rest = rest[n..];
        }
        for (self.slots, self.installations, 0..) |slot, *installation, i| {
            try self.part(txn, first_slot + @as(u16, @intCast(i)), try Slot.encode(scratch, slot, installation), hash);
        }
    }
};

/// Inputs remain immutable for the duration of this call and must not alias
/// the transaction's reusable read buffer. Nothing is written before the
/// roster, every vote and file, both envelopes and every destination pass.
/// A write failure must abort the caller's entire metadata transaction.
pub fn append(a: A, txn: anytype, commit: Commit) !Publication {
    const current = commit.current;
    const scope = current.previous.scope;
    const decision = commit.decision;
    const where: Location = .{ .group = scope.range.metadata_group_id, .data = scope.range.group_id, .revision = commit.published.revision };
    const prior = where.prior(current.predecessor.revision);
    try requireManifest(scope, decision.sealed, commit.source_manifest);
    try requireManifest(scope, decision.target.converted, commit.converted_manifest);
    const plan = try files.preflight(a, txn, decision, current, commit.installations);
    errdefer plan.deinit(a);
    const keys = try retainedKeys(a, a, txn, where.group, current.previous);
    defer a.free(keys);
    const record = try history.encode(a, decision, .{ .current = current, .previous_keys = keys, .published = commit.published }, commit.approvals);
    defer a.free(record);
    const roster = try std.json.Stringify.valueAlloc(a, current.successor, .{});
    errdefer a.free(roster);
    if (roster.len > cohort.max_bytes or !std.meta.eql(cohort.durableDigest(roster), commit.published.cohort))
        return error.CheckpointActivationChanged;

    var buf: [max_key_bytes]u8 = undefined;
    const parent = if (try optional(txn, try prior.at(&buf, index_part))) |raw| try Index.decode(raw, current.predecessor) else null;
    var index: Index = .{
        .decision = decision,
        .published = commit.published,
        .previous = if (parent) |old| old.checksum else @splat(0),
        .count = @intCast(plan.slots.len),
        .record_bytes = @intCast(record.len),
    };
    const origin = where.prior(0);
    if (parent) |old| {
        try index.requireAfter(old);
        index.jump = try Jump.after(txn, prior, old);
        // Recheck the immediately preceding publication in bounded space.
        // Its archive and surviving live files must still agree, even if
        // rotation or a reporter restart intervened between publications.
        var verified = try read(a, txn, .{
            .metadata_group = where.group,
            .published = current.predecessor,
            .roster = try txn.get(try cohort.key(&buf, where.group, where.data)),
            .snapshot_index = current.catalog_revision,
            .checksum = old.checksum,
        });
        defer verified.deinit(a);
        try verified.requireCurrentFiles(a, txn);
        if (verified.plan.recipients.len != plan.slots.len) return error.CheckpointActivationChanged;
        for (plan.slots, plan.recipients, verified.plan.recipients) |slot, current_file, prior_file|
            try requireInheritedWrapping(slot, current_file, prior_file.wrapping_sha256);
    } else try absent(txn, try origin.at(&buf, index_part));
    try absent(txn, try prior.at(&buf, edge_part));
    try absent(txn, try where.at(&buf, index_part));
    try absent(txn, try where.at(&buf, edge_part));
    const body: Body = .{
        .where = where,
        .roster = roster,
        .source = commit.source_manifest,
        .converted = commit.converted_manifest,
        .record = record,
        .slots = plan.slots,
        .installations = commit.installations,
    };
    const scratch = try a.alloc(u8, Slot.limit);
    defer a.free(scratch);
    var hash = Index.bodyHash();
    try body.visit(txn, scratch, &hash);
    const header = try index.finish(hash.finalResult());
    _ = try Index.decode(&header, commit.published);
    const edge = try index.edge();
    const initial = try current.predecessor.encode();

    try body.visit(txn, scratch, null);
    if (parent == null) try txn.put(try origin.at(&buf, index_part), &initial);
    try txn.put(try prior.at(&buf, edge_part), &edge);
    try txn.put(try where.at(&buf, index_part), &header);
    return .{ .checksum = index.checksum, .roster = roster, .plan = plan };
}

/// Compare a predecessor's original installation to its later rotated state.
/// Rotation may advance, but the owner, reservation and signed receipt remain
/// fixed for the life of that cohort.
fn requireOriginal(a: A, group: u64, key: []const u8, installed: []const u8, later: []const u8, public: *const signing.PqPublicKey) !table_file.Entry {
    const first = try table_file.validateStored(a, group, key, installed);
    const next = try table_file.validateStored(a, group, key, later);
    try next.requireRetainedInstallation(&first, public);
    return next;
}

fn requireInheritedWrapping(slot: files.Slot, recipient: successor.Recipient, inherited: Digest) !void {
    const selected = if (slot.previous.selected_wrapping) |pin| pin.digest.? else inherited;
    if (!std.meta.eql(selected, recipient.wrapping_sha256)) return error.CheckpointActivationChanged;
}

fn requirePreviousFiles(a: A, reader: anytype, prior: Location, plan: files.Plan, keys: []const signing.PqPublicKey) !void {
    var buf: [max_key_bytes]u8 = undefined;
    if (plan.slots.len != keys.len) return error.CheckpointActivationChanged;
    for (plan.slots, plan.recipients, keys, 0..) |slot, recipient, *public, i| {
        const pair = try Slot.decode(try reader.get(try prior.at(&buf, first_slot + @as(u16, @intCast(i)))));
        _ = try requireOriginal(a, prior.group, slot.previous.key, pair.next, slot.previous.value, public);
        try requireInheritedWrapping(slot, recipient, pair.wrapping);
    }
}

/// Trusted metadata from outside the archive. A caller with a previous
/// publication receipt can additionally pin the exact archived byte sequence.
pub const Terminal = struct {
    metadata_group: u64,
    published: policy.Activation,
    roster: []const u8,
    snapshot_index: u64,
    checksum: ?Digest = null,
};

/// The control client releases its JSON parser before returning. Keep the
/// two authenticated wrapper names inline and serialize only their text.
const Wrapper = struct {
    bytes: [local.common_secret_contract.max_identity_bytes]u8 = @splat(0),

    fn init(name: []const u8) !Wrapper {
        try local.common_secret_contract.validateName(name);
        var result: Wrapper = .{};
        @memcpy(result.bytes[0..name.len], name);
        return result;
    }

    fn nameBytes(self: *const Wrapper) []const u8 {
        return std.mem.sliceTo(&self.bytes, 0);
    }

    pub fn jsonStringify(self: *const Wrapper, writer: anytype) !void {
        try writer.write(self.nameBytes());
    }

    pub fn jsonParse(a: A, source: anytype, options: std.json.ParseOptions) !Wrapper {
        const name = try std.json.innerParse([]const u8, a, source, options);
        return init(name) catch return error.UnexpectedToken;
    }
};

/// One authenticated transition per control reply, newest first. The
/// genesis activation is the retained policy row at revision zero, never a
/// caller-selected stopping point. A missing previous checksum is terminal
/// only when this transition starts at that exact activation.
pub const ManifestPage = struct {
    published: policy.Activation,
    checksum: Digest,
    predecessor: policy.Activation,
    previous_checksum: ?Digest,
    origin: policy.Activation,
    binding: [16]u8,
    source: successor.Seal,
    converted: successor.Seal,
    wrappers: [2]Wrapper,

    pub fn require(self: *const ManifestPage, selected: policy.Handoff) !void {
        _ = try self.published.encode();
        _ = try self.predecessor.encode();
        _ = try self.origin.encode();
        if (selected.operation != null or !std.meta.eql(self.published, selected.published) or
            !std.meta.eql(self.checksum, selected.checksum) or std.mem.allEqual(u8, &self.checksum, 0) or
            !std.meta.eql(self.published.scope, self.predecessor.scope) or !std.meta.eql(self.origin.scope, self.published.scope) or
            self.predecessor.revision >= self.published.revision or self.origin.revision > self.predecessor.revision or
            std.meta.eql(self.predecessor.cohort, self.published.cohort) or
            self.converted.cut.index <= self.source.cut.index or self.converted.cut.term < self.source.cut.term or
            (self.previous_checksum == null) != std.meta.eql(self.predecessor, self.origin))
            return error.CheckpointActivationChanged;
        if (self.previous_checksum) |parent| {
            if (self.origin.revision >= self.predecessor.revision or std.mem.allEqual(u8, &parent, 0))
                return error.CheckpointActivationChanged;
        }
        const cohorts = [_]Digest{ self.predecessor.cohort, self.published.cohort };
        for ([_]successor.Seal{ self.source, self.converted }, cohorts, &self.wrappers) |seal, roster, *wrapper| {
            try selection.validateSelection(self.published.scope.data_group, roster, .{
                .cut = seal.cut,
                .manifest_sha256 = seal.manifest_sha256,
            });
            try local.common_secret_contract.validateName(wrapper.nameBytes());
        }
    }

    pub fn previous(self: *const ManifestPage) ?policy.Handoff {
        return .{ .published = self.predecessor, .checksum = self.previous_checksum orelse return null };
    }

    const Manifest = struct {
        manifest_sha256: Digest,
        dependency: secret.KeyDependency.Descriptor,

        pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
            try writer.beginObject();
            try writer.objectField("manifest_sha256");
            try writer.write(self.manifest_sha256);
            try self.dependency.writeDependency(writer);
            try writer.endObject();
        }
    };

    fn manifest(self: *const ManifestPage, buf: *[160]u8, seal: successor.Seal, wrapper: *const Wrapper) Manifest {
        // requireManifest checked this exact AFSE identity, revision and
        // cipher against the signed ciphertext before constructing the page.
        const dependency: secret.KeyDependency = .{
            .identity = manifestIdentity(buf, self.binding, seal),
            .key_id = wrapper.nameBytes(),
            .cipher = .aes256_gcm,
        };
        return .{ .manifest_sha256 = seal.manifest_sha256, .dependency = dependency.describe(.raft_manifest) };
    }

    pub fn writeDependencies(self: *const ManifestPage, writer: anytype) !void {
        var source: [160]u8 = undefined;
        var converted: [160]u8 = undefined;
        try writer.write(.{
            .published = self.published,
            .checksum = self.checksum,
            .predecessor = self.predecessor,
            .previous_checksum = self.previous_checksum,
            .origin = self.origin,
            .source = self.manifest(&source, self.source, &self.wrappers[0]),
            .converted = self.manifest(&converted, self.converted, &self.wrappers[1]),
        });
    }
};

pub const Verified = struct {
    arena: std.heap.ArenaAllocator,
    archive: lineage.Archive,
    origin: policy.Activation,
    plan: files.Plan,
    checksum: Digest,
    previous_checksum: Digest,
    previous_roster: []const u8,
    row_count: usize,
    voters: []const activation.Voter,
    decision: successor.Decision,

    /// Historical placement, never a new live admission. replayFiles
    /// reconstructed each reporter from the verified installation receipt
    /// and validated the complete voter transcript against the decision.
    pub fn current(self: *const Verified) successor.Current {
        const anchors = self.archive.anchors;
        return .{
            .predecessor = anchors.predecessor,
            .authorized_revision = self.decision.authorized_revision,
            .sealed = self.decision.sealed,
            .membership = self.decision.membership,
            .target = anchors.target,
            .previous = anchors.previous,
            .successor = anchors.next,
            .voters = self.voters,
            .keys = anchors.next_keys,
            .catalog_revision = anchors.approved.catalog_revision,
        };
    }

    /// A journal can publish only the exact addresses of this transition.
    /// The first transition contributes the single immutable origin.
    pub fn ownsAddress(self: *const Verified, address: Address) bool {
        const anchors = self.archive.anchors;
        if (address.data != anchors.published.scope.data_group) return false;
        if (address.revision == 0) return address.part == index_part and self.previous() == null;
        if (address.revision == anchors.predecessor.revision) return address.part == edge_part;
        if (address.revision != anchors.published.revision) return false;
        const pages = (self.archive.record.len + cohort.max_bytes - 1) / cohort.max_bytes;
        return address.part == index_part or
            (address.part >= roster_part and address.part < record_part + pages) or
            (address.part >= first_slot and address.part < first_slot + self.plan.slots.len);
    }

    /// Borrowed until deinit. For data recovery present archive views to
    /// managed_decoder_lineage.recover in increasing publication order.
    pub fn previous(self: *const Verified) ?Terminal {
        if (std.mem.allEqual(u8, &self.previous_checksum, 0)) return null;
        const anchors = self.archive.anchors;
        return .{
            .metadata_group = anchors.previous.scope.range.metadata_group_id,
            .published = anchors.predecessor,
            .roster = self.previous_roster,
            .snapshot_index = anchors.snapshot_index,
            .checksum = self.previous_checksum,
        };
    }

    /// Borrowed wrapping-key references for retirement inventory. Both
    /// ciphertexts remain recovery dependencies after a new key is selected.
    pub fn manifestKeyIds(self: *const Verified) ![2][]const u8 {
        return .{
            (try secret.decode(self.archive.source_manifest)).key_id,
            (try secret.decode(self.archive.converted_manifest)).key_id,
        };
    }

    fn manifestPage(self: *const Verified) !ManifestPage {
        const scope = self.archive.anchors.next.scope;
        const ids = try self.manifestKeyIds();
        return .{
            .published = self.archive.anchors.published,
            .checksum = self.checksum,
            .predecessor = self.decision.predecessor,
            .previous_checksum = if (self.previous() != null) self.previous_checksum else null,
            .origin = self.origin,
            .binding = try scope.range.scope(.{ .bytes = scope.primary_policy }),
            .source = self.decision.sealed,
            .converted = self.decision.target.converted,
            .wrappers = .{ try Wrapper.init(ids[0]), try Wrapper.init(ids[1]) },
        };
    }

    /// A historical selector must follow the authenticated parent links
    /// from the same live terminal, exactly as for a voter handoff.
    pub fn inventory(self: *const Verified, a: A, reader: anytype, selected: policy.Handoff) !ManifestPage {
        const anchors = self.archive.anchors;
        const group = anchors.previous.scope.range.metadata_group_id;
        // A valid historical proof can have a committed outgoing edge. It
        // must never masquerade as the tip of a shorter inventory.
        const tip = (try handoff(reader, group, anchors.published)) orelse return error.CheckpointActivationChanged;
        if (!std.meta.eql(tip.checksum, self.checksum)) return error.CheckpointActivationChanged;
        if (std.meta.eql(tip, selected)) return self.manifestPage();
        try requireAncestor(reader, group, .{ .terminal = tip, .prior = selected });
        var older = try read(a, reader, .{
            .metadata_group = group,
            .published = selected.published,
            .roster = try handoffRoster(reader, group, selected),
            .snapshot_index = anchors.snapshot_index,
            .checksum = selected.checksum,
        });
        defer older.deinit(a);
        if (!std.meta.eql(older.origin, self.origin)) return error.CheckpointActivationChanged;
        return older.manifestPage();
    }

    /// For the terminal transition verify the independently selected live
    /// installations as well. Their rotations may have advanced since commit.
    pub fn requireCurrentFiles(self: *const Verified, a: A, reader: anytype) !void {
        const anchors = self.archive.anchors;
        const group = anchors.next.scope.range.metadata_group_id;
        for (self.plan.slots, anchors.next_keys) |slot, *public| {
            if (!std.mem.eql(u8, slot.previous.key, slot.next.key)) try absent(reader, slot.previous.key);
            const value = try reader.get(slot.next.key);
            const row = try requireOriginal(a, group, slot.next.key, slot.next.value, value, public);
            try row.verifyHybridRotationProofs(a, public);
        }
    }

    pub fn deinit(self: *Verified, a: A) void {
        self.plan.deinit(a);
        self.arena.deinit();
        self.* = undefined;
    }
};

fn ownedPart(owner: A, reader: anytype, where: Location, part: u16, limit: usize, hash: *Hash) ![]const u8 {
    var buf: [max_key_bytes]u8 = undefined;
    const value = try reader.get(try where.at(&buf, part));
    if (value.len == 0 or value.len > limit) return error.InvalidCheckpointActivation;
    absorb(hash, value);
    return owner.dupe(u8, value);
}

fn ownRoster(owner: A, scratch: A, raw: []const u8, count: usize) !cohort.Cohort {
    const parsed = try cohort.checked(scratch, raw);
    defer parsed.deinit();
    if (parsed.value.replicas.len != count) return error.IncompleteCheckpointActivation;
    return .{ .scope = parsed.value.scope, .replicas = try owner.dupe(cohort.Replica, parsed.value.replicas) };
}

/// Present the old transaction view to the same read-only file preflight
/// used at publication. Enrollment lookups always go to the trusted reader.
/// File rows are independent copies because a get may invalidate its result.
fn replayFiles(a: A, reader: anytype, where: Location, index: Index, anchors: history.Anchors, previous_bytes: []const u8, voters: []activation.Voter, hash: *Hash) !files.Plan {
    const Before = struct {
        trusted: @TypeOf(reader),
        rows: std.StringHashMapUnmanaged([]const u8) = .empty,

        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            if (self.rows.get(key)) |bytes| return bytes;
            if (table_file.isRecordKey(key)) return error.NotFound;
            return self.trusted.get(key);
        }
    };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var before: Before = .{ .trusted = reader };
    var buf: [192]u8 = undefined;
    const group = where.group;
    const data = where.data;
    const floor = try anchors.predecessor.encode();
    try before.rows.put(scratch, try scratch.dupe(u8, try policy.key(&buf, group, data)), &floor);
    try before.rows.put(scratch, try scratch.dupe(u8, try cohort.key(&buf, group, data)), previous_bytes);
    const scope = anchors.next.scope;
    const table = scope.range.namespace.table_id;
    const installations = try scratch.alloc(files.Installation, index.count);
    const commitments = try scratch.alloc(Digest, index.count);
    for (installations, voters, commitments, anchors.previous.replicas, anchors.next.replicas, 0..) |*installation, *voter, *commitment, *previous, *next, i| {
        const raw = try reader.get(try where.at(&buf, first_slot + @as(u16, @intCast(i))));
        const slot = try Slot.decode(raw);
        absorb(hash, raw);
        const address = try table_file.keyFor(&buf, group, table, data, previous.identity.store_id);
        try before.rows.put(scratch, try scratch.dupe(u8, address), try scratch.dupe(u8, slot.previous));
        const member = next.identity;
        const row = try table_file.validateStored(a, group, try table_file.keyFor(&buf, group, table, data, member.store_id), slot.next);
        if (row.rotation != null or row.previous_selection != null) return error.CheckpointActivationChanged;
        const ack = row.installed orelse return error.IncompleteCheckpointActivation;
        commitment.* = digest(slot.next);
        installation.* = .{
            .placement = .{
                .identity = member,
                .group = scope.range,
                .replica_id = i + 1,
                .reporter_incarnation = ack.root.reporter_incarnation,
                .root_generation = ack.root.root_generation,
            },
            .offer = .{ .plan = row.plan, .signature = slot.signature, .mldsa87 = slot.mldsa87 },
            .installed = ack,
            .wrapping_sha256 = slot.wrapping,
        };
        voter.* = .{
            .node = member.node_id,
            .store = member.store_id,
            .physical_root = member.root_incarnation,
            .reporter = ack.root.reporter_incarnation,
            .classical_key = member.public_key,
            .pq_key_id = next.activation_key_id,
        };
    }
    if (!std.meta.eql(index.body_checksum, hash.finalResult())) return error.CheckpointActivationChanged;
    const decision = index.decision;
    const plan = try files.preflight(a, &before, decision, .{
        .predecessor = anchors.predecessor,
        .authorized_revision = decision.authorized_revision,
        .sealed = decision.sealed,
        .membership = decision.membership,
        .previous = anchors.previous,
        .successor = anchors.next,
        .target = anchors.target,
        .voters = voters,
        .keys = anchors.next_keys,
        .catalog_revision = anchors.approved.catalog_revision,
    }, installations);
    errdefer plan.deinit(a);
    for (plan.slots, commitments) |slot, expected| {
        if (!std.meta.eql(expected, digest(slot.next.value))) return error.CheckpointActivationChanged;
    }
    return plan;
}

/// Verify one publication from the independently selected floor and roster.
/// All output slices are owned. Only public verifiers from retained enrollment
/// are used, including the key of the departed physical root.
pub fn read(a: A, reader: anytype, terminal: Terminal) !Verified {
    const published = terminal.published;
    const group = terminal.metadata_group;
    const where: Location = .{ .group = group, .data = published.scope.data_group, .revision = published.revision };
    if (published.revision > terminal.snapshot_index or terminal.roster.len == 0 or terminal.roster.len > cohort.max_bytes or
        !std.meta.eql(cohort.durableDigest(terminal.roster), published.cohort))
        return error.CheckpointActivationChanged;
    var buf: [max_key_bytes]u8 = undefined;
    const index = try Index.decode(try reader.get(try where.at(&buf, index_part)), published);
    if (terminal.checksum) |expected| if (!std.meta.eql(expected, index.checksum)) return error.CheckpointActivationChanged;
    try requireEdge(reader, where, index);
    const decision = index.decision;
    const prior = where.prior(decision.predecessor.revision);
    const first = try policy.Activation.decode(try reader.get(try where.prior(0).at(&buf, index_part)));
    if (std.mem.allEqual(u8, &index.previous, 0)) {
        if (!std.meta.eql(first, decision.predecessor)) return error.CheckpointActivationChanged;
        try absent(reader, try prior.at(&buf, index_part));
    } else {
        if (!std.meta.eql(first.scope, published.scope) or first.revision >= decision.predecessor.revision)
            return error.CheckpointActivationChanged;
        const parent = try Index.decode(try reader.get(try prior.at(&buf, index_part)), decision.predecessor);
        try index.requireAfter(parent);
        // Recompute every skip link during ordinary archive reads, including
        // snapshot admission and replay. Never adopt a writer-selected fork.
        if (!std.meta.eql(index.jump, try Jump.after(reader, prior, parent))) return error.CheckpointActivationChanged;
    }

    var arena = std.heap.ArenaAllocator.init(a);
    errdefer arena.deinit();
    const owner = arena.allocator();
    var hash = Index.bodyHash();
    const roster = try ownedPart(owner, reader, where, roster_part, cohort.max_bytes, &hash);
    if (!std.meta.eql(cohort.durableDigest(roster), published.cohort)) return error.CheckpointActivationChanged;
    const next = try ownRoster(owner, a, roster, index.count);
    if (next.scope.range.metadata_group_id != group or next.scope.range.group_id != where.data) return error.CheckpointActivationChanged;
    const source = try ownedPart(owner, reader, where, source_part, max_manifest, &hash);
    const converted = try ownedPart(owner, reader, where, converted_part, max_manifest, &hash);
    try requireManifest(next.scope, decision.sealed, source);
    try requireManifest(next.scope, decision.target.converted, converted);

    const record = try owner.alloc(u8, index.record_bytes);
    var offset: usize = 0;
    var page: u16 = record_part;
    while (offset < record.len) : (page += 1) {
        const bytes = try reader.get(try where.at(&buf, page));
        if (bytes.len != @min(record.len - offset, cohort.max_bytes)) return error.InvalidCheckpointActivation;
        absorb(&hash, bytes);
        @memcpy(record[offset..][0..bytes.len], bytes);
        offset += bytes.len;
    }
    const witness = try history.decode(record);
    try witness.decision.requireRetry(decision);
    const previous = try ownRoster(owner, a, witness.previous_bytes, index.count);
    const anchors: history.Anchors = .{
        .predecessor = decision.predecessor,
        .previous = previous,
        .previous_keys = try retainedKeys(owner, a, reader, group, previous),
        .next = next,
        .next_keys = try retainedKeys(owner, a, reader, group, next),
        .approved = decision.cut,
        .target = decision.target,
        .published = published,
        .snapshot_index = terminal.snapshot_index,
    };
    try history.verify(a, record, anchors);
    const voters = try owner.alloc(activation.Voter, index.count);
    const plan = try replayFiles(a, reader, where, index, anchors, witness.previous_bytes, voters, &hash);
    errdefer plan.deinit(a);
    if (!std.mem.allEqual(u8, &index.previous, 0)) try requirePreviousFiles(a, reader, prior, plan, anchors.previous_keys);
    return .{
        .arena = arena,
        .archive = .{ .record = record, .anchors = anchors, .source_manifest = source, .converted_manifest = converted },
        .origin = first,
        .plan = plan,
        .checksum = index.checksum,
        .previous_checksum = index.previous,
        .previous_roster = witness.previous_bytes,
        .row_count = index.rows(),
        .voters = voters,
        .decision = decision,
    };
}

/// Resolve the per-slot wrapping at the independently selected floor, before
/// any later live rotations. A converted file starts without a rotation row,
/// so its authenticated recipient replaces the original table pins.
pub fn inheritedWrapping(a: A, reader: anytype, group: u64, floor: policy.Activation, count: usize, initial: files.Wrapping) ![]files.Wrapping {
    if (count == 0 or count > cohort.max_replicas) return error.InvalidCheckpointActivation;
    const result = try a.alloc(files.Wrapping, count);
    errdefer a.free(result);
    @memset(result, initial);
    const tip = try handoff(reader, group, floor) orelse return result;
    var buf: [max_key_bytes]u8 = undefined;
    var proof = try read(a, reader, .{
        .metadata_group = group,
        .published = floor,
        .roster = try reader.get(try cohort.key(&buf, group, floor.scope.data_group)),
        .snapshot_index = floor.revision,
        .checksum = tip.checksum,
    });
    defer proof.deinit(a);
    try proof.requireCurrentFiles(a, reader);
    if (proof.plan.slots.len != count) return error.CheckpointActivationChanged;
    for (proof.plan.slots, proof.plan.recipients, result) |slot, recipient, *pin| {
        if (slot.previous.selected_wrapping) |selected| {
            pin.* = selected;
        } else if (initial.digest == null or !std.meta.eql(initial.digest.?, recipient.wrapping_sha256)) {
            pin.* = .{ .digest = recipient.wrapping_sha256 };
        }
    }
    return result;
}

/// Validate a complete chain with at most two adjacent generations resident.
/// The count includes the origin and every forward edge. Snapshot import
/// uses it to reject orphaned pages, unselected forks and extra slot rows.
pub fn verifyChain(a: A, reader: anytype, terminal: Terminal) !usize {
    return verifyAll(a, reader, terminal, false);
}

fn verifyAll(a: A, reader: anytype, terminal: Terminal, comptime check_live: bool) !usize {
    var buf: [max_key_bytes]u8 = undefined;
    const last: Location = .{ .group = terminal.metadata_group, .data = terminal.published.scope.data_group, .revision = terminal.published.revision };
    var checked = try read(a, reader, terminal);
    defer checked.deinit(a);
    try absent(reader, try last.at(&buf, edge_part));
    if (check_live) try checked.requireCurrentFiles(a, reader);
    var count = 1 + checked.row_count;
    while (checked.previous()) |parent| {
        const older = try read(a, reader, parent);
        checked.deinit(a);
        checked = older;
        count = try std.math.add(usize, count, checked.row_count);
    }
    return count;
}

/// Common verification for an in-memory snapshot and a checkpoint cursor.
/// The caller counts unique addresses in the same authenticated input.
pub fn validateSnapshotRange(a: A, reader: anytype, group: u64, cluster: Digest, snapshot_index: u64, data: u64, count: usize) !void {
    var buf: [max_key_bytes]u8 = undefined;
    const floor = try policy.Activation.decode(try reader.get(try policy.key(&buf, group, data)));
    if (floor.scope.data_group != data or !std.meta.eql(floor.scope.metadata_incarnation, cluster))
        return error.InvalidMetadataSnapshot;
    const roster = try reader.get(try cohort.key(&buf, group, data));
    if (try verifyAll(a, reader, .{ .metadata_group = group, .published = floor, .roster = roster, .snapshot_index = snapshot_index }, true) != count)
        return error.InvalidMetadataSnapshot;
}

/// The reader must index the same authenticated snapshot, including retained
/// enrollment rows. Terminal identity comes from the live policy and cohort
/// prefixes in that snapshot, independently of archive contents.
pub fn validateSnapshotRows(a: A, values: anytype, group: u64, cluster: Digest, snapshot_index: u64, rows: anytype) !void {
    const reader = indexed(values);
    var counts: std.AutoHashMapUnmanaged(u64, usize) = .empty;
    defer counts.deinit(a);
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    defer seen.deinit(a);
    var buf: [max_key_bytes]u8 = undefined;
    const head = try prefix(&buf, group);
    for (rows) |row| {
        if (!std.mem.startsWith(u8, row.key, head)) continue;
        const address = (try decodeKey(group, row.key)) orelse return error.InvalidMetadataSnapshot;
        if (row.value.len == 0 or row.value.len > max_value_bytes or (try seen.getOrPut(a, row.key)).found_existing)
            return error.InvalidMetadataSnapshot;
        const slot = try counts.getOrPut(a, address.data);
        if (!slot.found_existing) slot.value_ptr.* = 0;
        slot.value_ptr.* += 1;
    }
    var it = counts.iterator();
    while (it.next()) |entry| {
        try validateSnapshotRange(a, reader, group, cluster, snapshot_index, entry.key_ptr.*, entry.value_ptr.*);
    }
}

/// Run before replacing existing metadata, including when the incoming
/// snapshot contains zero history rows. A valid older history cannot erase
/// or rewrite an already published archive.
pub fn requireSnapshotRetains(group: u64, existing: anytype, incoming: anytype) !void {
    var buf: [max_key_bytes]u8 = undefined;
    const head = try prefix(&buf, group);
    for (existing) |row| {
        if (!std.mem.startsWith(u8, row.key, head)) continue;
        _ = try decodeKey(group, row.key);
        const next = (try optional(indexed(incoming), row.key)) orelse return error.CheckpointProofDowngrade;
        if (!std.mem.eql(u8, row.value, next)) return error.CheckpointProofDowngrade;
    }
}

/// Obtain the predecessor generation from the authenticated archive, never
/// from a caller's desired membership or an estimated Raft position.
fn previousGeneration(reader: anytype, group: u64, floor: policy.Activation, sealed: successor.Seal) !u64 {
    var buf: [max_key_bytes]u8 = undefined;
    const prior = Location{ .group = group, .data = floor.scope.data_group, .revision = floor.revision };
    try absent(reader, try prior.at(&buf, edge_part));
    if (try optional(reader, try prior.at(&buf, index_part))) |raw| {
        const old = try Index.decode(raw, floor);
        const before = old.decision.target.converted;
        if (sealed.cut.index < before.cut.index or sealed.cut.term < before.cut.term or
            (sealed.cut.index == before.cut.index and !std.meta.eql(sealed, before)))
            return error.CheckpointActivationChanged;
        try requireEdge(reader, prior, old);
        return old.decision.membership.generation;
    }
    try absent(reader, try prior.prior(0).at(&buf, index_part));
    return 0;
}

pub fn nextGeneration(reader: anytype, group: u64, floor: policy.Activation, initial: u64, sealed: successor.Seal) !u64 {
    const prior = try previousGeneration(reader, group, floor, sealed);
    return std.math.add(u64, @max(initial, prior), 1) catch error.CheckpointActivationChanged;
}

/// Reject a stale generation before an incoming learner can be admitted.
/// Publication repeats this check and verifies the complete prior archive.
pub fn requireSuccessor(reader: anytype, group: u64, floor: policy.Activation, generation: u64, sealed: successor.Seal) !void {
    if (generation <= try previousGeneration(reader, group, floor, sealed)) return error.CheckpointActivationChanged;
}

fn outgoing(reader: anytype, group: u64, floor: policy.Activation) !Index {
    var buf: [max_key_bytes]u8 = undefined;
    const before: Location = .{ .group = group, .data = floor.scope.data_group, .revision = floor.revision };
    const edge = try reader.get(try before.at(&buf, edge_part));
    if (edge.len != policy.Activation.encoded_size + 32) return error.InvalidMetadataSnapshot;
    const after = try policy.Activation.decode(edge[0..policy.Activation.encoded_size]);
    const where = before.prior(after.revision);
    const index = try Index.decode(try reader.get(try where.at(&buf, index_part)), after);
    if (!std.meta.eql(index.decision.predecessor, floor)) return error.InvalidMetadataSnapshot;
    try requireEdge(reader, where, index);
    return index;
}

/// The caller has verified the full incoming chain. Use its immutable
/// predecessor edge when a newer snapshot has already consumed an intent.
pub fn archivedDecision(reader: anytype, group: u64, floor: policy.Activation) !successor.Decision {
    return (try outgoing(reader, group, floor)).decision;
}

/// Check that an installation present in an older snapshot was retained.
/// Intervening restarts can legitimately reissue the same recipient's proof.
/// On journal replay the final proof and detached signatures must be exact.
pub fn requireArchivedCandidate(a: A, reader: anytype, group: u64, floor: policy.Activation, candidate: *const files.Installation, exact: bool) !void {
    const index = try outgoing(reader, group, floor);
    const slot = candidate.placement.replica_id;
    if (slot == 0 or slot > index.count) return error.InvalidMetadataSnapshot;
    const where: Location = .{ .group = group, .data = floor.scope.data_group, .revision = index.published.revision };
    var buf: [192]u8 = undefined;
    const pair = try Slot.decode(try reader.get(try where.at(&buf, first_slot + @as(u16, @intCast(slot - 1)))));
    const selected = try table_file.validateStored(a, group, try candidate.offer.plan.key(&buf), pair.next);
    const installed = selected.installed orelse return error.InvalidMetadataSnapshot;
    if (!std.meta.eql(selected.plan, candidate.offer.plan) or !std.meta.eql(candidate.wrapping_sha256, pair.wrapping) or
        candidate.placement.root_generation != installed.root.root_generation or
        !std.meta.eql(candidate.installed.file, installed.file)) return error.InvalidMetadataSnapshot;
    if (exact and (!std.meta.eql(installed, candidate.installed) or
        !std.meta.eql(candidate.offer.signature, pair.signature) or !std.meta.eql(candidate.offer.mldsa87, pair.mldsa87) or
        !std.meta.eql(candidate.placement.identity, installed.root.identity) or
        !std.meta.eql(candidate.placement.group, selected.plan.group) or
        candidate.placement.reporter_incarnation != installed.root.reporter_incarnation))
        return error.CheckpointActivationChanged;
}

/// Only after validateSnapshotRows, allow a prior roster to move from its
/// live address into the signed history of its immediate successor.
pub fn requireArchivedRoster(values: anytype, group: u64, floor: policy.Activation, roster: []const u8) !void {
    if (roster.len == 0 or roster.len > cohort.max_bytes or !std.meta.eql(cohort.durableDigest(roster), floor.cohort))
        return error.InvalidMetadataSnapshot;
    _ = try outgoing(indexed(values), group, floor);
}

/// After validating the incoming chain, an address may have been reused by
/// a successor, or dropped for a departed store. Require the prior floor's
/// exact installation and a non-regressing rotation at that transition.
pub fn requireArchivedFile(a: A, values: anytype, group: u64, floor: policy.Activation, key: []const u8, value: []const u8) !void {
    const old = try table_file.validateStored(a, group, key, value);
    const plan = old.plan;
    if (plan.group.group_id != floor.scope.data_group or !std.meta.eql(plan.group.metadata_incarnation, floor.scope.metadata_incarnation) or
        !std.meta.eql(plan.cohort_digest, @as(?Digest, floor.cohort)) or plan.replica_id == 0 or plan.replica_id > cohort.max_replicas)
        return error.InvalidMetadataSnapshot;
    const reader = indexed(values);
    const index = try outgoing(reader, group, floor);
    if (plan.replica_id > index.count) return error.InvalidMetadataSnapshot;
    var buf: [192]u8 = undefined;
    const where: Location = .{ .group = group, .data = floor.scope.data_group, .revision = index.published.revision };
    const slot = try Slot.decode(try reader.get(try where.at(&buf, first_slot + @as(u16, @intCast(plan.replica_id - 1)))));
    const next = try table_file.validateStored(a, group, try plan.key(&buf), slot.previous);
    const public = (try hybrid.retainedRootVerifier(a, reader, group, plan.identity, true)) orelse return error.InvalidCheckpointVerifier;
    try next.requireRetainedInstallation(&old, public);
}

test "managed checkpoint activation resolves every ancestor beyond 64 replacements and rejects a detached jump" {
    // Exercise only the index and authenticated paths. Signed installations,
    // approvals and manifests are covered by the full archive fixture below.
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const HeaderRows = struct {
        rows: std.StringHashMapUnmanaged([]const u8) = .empty,
        reads: usize = 0,

        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            self.reads += 1;
            return self.rows.get(key) orelse error.NotFound;
        }

        fn put(self: *@This(), a: A, group_id: u64, index: *Index, body: Digest) !void {
            const where: Location = .{ .group = group_id, .data = index.published.scope.data_group, .revision = index.published.revision };
            var buf: [max_key_bytes]u8 = undefined;
            const header = try index.finish(body);
            try self.rows.put(a, try a.dupe(u8, try where.at(&buf, index_part)), try a.dupe(u8, &header));
            const before = where.prior(index.decision.predecessor.revision);
            try self.rows.put(a, try a.dupe(u8, try before.at(&buf, edge_part)), try a.dupe(u8, &try index.edge()));
        }
    };
    const group = 1;
    const scope: policy.Scope = .{ .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .data_group = 37 };
    var headers: HeaderRows = .{};
    const tips = try alloc.alloc(policy.Handoff, 255);
    var parent: ?Index = null;
    var floor: policy.Activation = .{ .scope = scope, .revision = 1, .cohort = @splat(1) };
    var source: successor.Seal = .{
        .cut = .{ .group = scope.data_group, .term = 2, .index = 1, .donor = 8, .cohort = floor.cohort },
        .manifest_sha256 = @splat(5),
    };
    for (tips, 0..) |*tip, i| {
        const where: Location = .{ .group = group, .data = scope.data_group, .revision = floor.revision };
        const published: policy.Activation = .{
            .scope = scope,
            .revision = floor.revision + 4 + i % 5,
            .cohort = if (i % 2 == 0) @splat(2) else @splat(1),
        };
        var converted = source;
        converted.cut.cohort = published.cohort;
        converted.cut.index += 3;
        converted.manifest_sha256[0] ^= 1;
        var index: Index = .{
            .decision = .{
                .predecessor = floor,
                .authorized_revision = floor.revision,
                .sealed = source,
                .membership = .{
                    .generation = i + 2,
                    .joint_term = 2,
                    .joint_index = source.cut.index + 1,
                    .exit_term = 2,
                    .exit_index = source.cut.index + 2,
                },
                .target = .{ .converted = converted, .recipients_sha256 = @splat(7) },
                .cut = .{
                    .metadata_incarnation = scope.metadata_incarnation,
                    .data_group = scope.data_group,
                    .catalog_revision = floor.revision + 1,
                    .leader = 8,
                    .leader_term = 2,
                    .cohort = published.cohort,
                    .nonce = @splat(3),
                },
            },
            .published = published,
            .previous = if (parent) |old| old.checksum else @splat(0),
            .jump = if (parent) |old| try Jump.after(&headers, where, old) else .{},
            .count = 3,
            .record_bytes = 1,
        };
        if (parent) |old| try index.requireAfter(old);
        try headers.put(alloc, group, &index, digest("archive test body"));
        tip.* = .{ .published = published, .checksum = index.checksum };
        parent = index;
        floor = published;
        source = converted;
    }
    const terminal = tips[tips.len - 1];
    for (tips[0 .. tips.len - 1]) |prior| {
        headers.reads = 0;
        try requireAncestor(&headers, group, .{ .terminal = terminal, .prior = prior });
        try t.expect(headers.reads <= 32);
    }
    var orphan = tips[0];
    orphan.published.revision += 1;
    try t.expectError(error.CheckpointActivationChanged, requireAncestor(&headers, group, .{ .terminal = terminal, .prior = orphan }));

    // Replace a jump target with another structurally valid header and
    // its matching edge. It cannot authenticate against the pinned tip.
    const location: Location = .{ .group = group, .data = scope.data_group, .revision = floor.revision };
    var fork = try parent.?.jump.follow(&headers, location, scope);
    try headers.put(alloc, group, &fork, digest("detached body"));
    try t.expectError(error.CheckpointActivationChanged, requireAncestor(&headers, group, .{ .terminal = terminal, .prior = tips[0] }));
}

test "managed checkpoint activation archive keys are canonical and bounded" {
    const t = std.testing;
    var buf: [max_key_bytes]u8 = undefined;
    const at: Address = .{ .data = 37, .revision = 46, .part = first_slot + cohort.max_replicas - 1 };
    const key = try at.key(&buf, 1);
    try t.expect(isRecordKey(key));
    try t.expectEqual(at, (try decodeKey(1, key)).?);
    try t.expect(try decodeKey(2, key) == null);
    try t.expectError(error.InvalidCheckpointActivation, decodeKey(1, key[0 .. key.len - 1]));
    buf[key.len - 1] = 'E';
    try t.expectError(error.InvalidCheckpointActivation, decodeKey(1, key));
    var wrong = at;
    wrong.part += 1;
    try t.expectError(error.InvalidCheckpointActivation, wrong.key(&buf, 1));
    wrong = at;
    wrong.revision = 0;
    try t.expectError(error.InvalidCheckpointActivation, wrong.key(&buf, 1));
    wrong.part = index_part;
    try t.expectEqual(wrong, (try decodeKey(1, try wrong.key(&buf, 1))).?);
}

pub const testing = if (@import("builtin").is_test) struct {
    fn lessKey(_: void, left: []const u8, right: []const u8) bool {
        return std.mem.lessThan(u8, left, right);
    }

    /// Exercise the public address check on the private writer's actual
    /// output, including an edge-only initial predecessor and a later rejoin.
    fn checkAddresses(a: A, txn: anytype, terminal: Terminal, expected_slots: usize) !void {
        var keys: std.ArrayList([]const u8) = .empty;
        defer keys.deinit(a);
        var it = txn.rows.keyIterator();
        while (it.next()) |key| {
            if (try decodeKey(terminal.metadata_group, key.*) != null) try keys.append(a, key.*);
        }
        std.mem.sort([]const u8, keys.items, {}, lessKey);
        var sequence: AddressSequence = .{};
        for (keys.items) |key| {
            const address = (try decodeKey(terminal.metadata_group, key)).?;
            try std.testing.expectEqual(terminal.published.scope.data_group, address.data);
            try sequence.observe(address);
        }
        const tip = (try sequence.terminal()).?;
        try std.testing.expectEqual(terminal.published.revision, tip.revision);
        try std.testing.expectEqual(expected_slots, @as(usize, tip.slots));
    }

    /// The signed successor fixture supplies genuine installations, a
    /// completed predecessor rotation and both encrypted manifests.
    pub fn testArchive(a: A, base: anytype, commit: Commit, authority: anytype, roots: []const signing.State, pq: []const signing.PqIdentity) !void {
        const t = std.testing;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const Overlay = struct {
            source: @TypeOf(base),
            alloc: A,
            rows: std.StringHashMapUnmanaged([]const u8) = .empty,
            borrowed: std.ArrayList(u8) = .empty,
            writes: usize = 0,
            fail_after: ?usize = null,
            removed: ?[]const u8 = null,

            pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
                self.borrowed.clearRetainingCapacity();
                if (self.removed) |deleted| if (std.mem.eql(u8, key, deleted)) return error.NotFound;
                const bytes = self.rows.get(key) orelse try self.source.get(key);
                try self.borrowed.appendSlice(self.alloc, bytes);
                return self.borrowed.items;
            }

            pub fn put(self: *@This(), key: []const u8, value: []const u8) !void {
                if (self.fail_after) |n| if (self.writes == n) return error.WriteFailed;
                self.writes += 1;
                try self.rows.put(self.alloc, try self.alloc.dupe(u8, key), try self.alloc.dupe(u8, value));
            }
        };
        const group = commit.current.previous.scope.range.metadata_group_id;
        const data = commit.published.scope.data_group;
        const where: Location = .{ .group = group, .data = data, .revision = commit.published.revision };
        var buf: [256]u8 = undefined;
        var txn: Overlay = .{ .source = base, .alloc = scratch };
        var invalid = commit;
        invalid.source_manifest = commit.converted_manifest;
        try t.expectError(error.CheckpointActivationChanged, append(a, &txn, invalid));
        invalid = commit;
        invalid.approvals = commit.approvals[1..];
        try t.expectError(error.IncompleteCheckpointActivation, append(a, &txn, invalid));
        invalid = commit;
        const installations = try scratch.dupe(files.Installation, commit.installations);
        installations[1].wrapping_sha256[7] ^= 1;
        invalid.installations = installations;
        try t.expectError(error.CheckpointActivationChanged, append(a, &txn, invalid));
        try t.expectEqual(@as(usize, 0), txn.writes);

        // Drop the failed transaction and retry from the unchanged base.
        var failed: Overlay = .{ .source = base, .alloc = scratch, .fail_after = 2 };
        try t.expectError(error.WriteFailed, append(a, &failed, commit));
        try t.expectEqual(@as(usize, 2), failed.writes);
        try t.expectError(error.NotFound, failed.get(try where.at(&buf, index_part)));
        try t.expectError(error.NotFound, base.get(try where.at(&buf, roster_part)));
        const publication = try append(a, &txn, commit);
        defer publication.deinit(a);
        const count = txn.writes;
        try t.expect(count <= 1 + max_rows_per_transition);
        try t.expectError(error.CheckpointActivationChanged, append(a, &txn, commit));
        try t.expectEqual(count, txn.writes);
        const terminal: Terminal = .{
            .metadata_group = group,
            .published = commit.published,
            .snapshot_index = commit.published.revision + 1,
            .roster = publication.roster,
            .checksum = publication.checksum,
        };
        var verified = try read(a, &txn, terminal);
        defer verified.deinit(a);
        try t.expect(verified.previous() == null);
        try t.expectEqualSlices(u8, commit.source_manifest, verified.archive.source_manifest);
        try t.expectEqualSlices(u8, commit.converted_manifest, verified.archive.converted_manifest);
        const wrappers = try verified.manifestKeyIds();
        try t.expectEqualStrings("k", wrappers[0]);
        try t.expectEqualStrings("k-next", wrappers[1]);
        for (publication.plan.slots, verified.plan.slots, publication.plan.recipients, verified.plan.recipients) |expected, actual, recipient, replayed| {
            try t.expectEqualSlices(u8, expected.previous.key, actual.previous.key);
            try t.expectEqualSlices(u8, expected.previous.value, actual.previous.value);
            try t.expectEqualSlices(u8, expected.next.key, actual.next.key);
            try t.expectEqualSlices(u8, expected.next.value, actual.next.value);
            try t.expectEqual(recipient, replayed);
        }
        const old_file = verified.plan.slots[0].previous;
        try t.expect((try table_file.validateStored(a, group, old_file.key, old_file.value)).hasRotationSelection());
        const recovered = try lineage.recover(a, authority, &.{verified.archive}, .{});
        try t.expectEqual(commit.published, recovered.published);
        try t.expectEqual(count, try verifyChain(a, &txn, terminal));
        try checkAddresses(a, &txn, terminal, publication.plan.slots.len);
        var wrong = terminal;
        wrong.snapshot_index = commit.published.revision - 1;
        try t.expectError(error.CheckpointActivationChanged, read(a, &txn, wrong));
        wrong = terminal;
        wrong.checksum.?[0] ^= 1;
        try t.expectError(error.CheckpointActivationChanged, read(a, &txn, wrong));
        wrong = terminal;
        wrong.roster = verified.previous_roster;
        try t.expectError(error.CheckpointActivationChanged, read(a, &txn, wrong));

        const Row = struct { key: []const u8, value: []const u8 };
        const rows = try scratch.alloc(Row, count);
        var it = txn.rows.iterator();
        for (rows) |*row| {
            const entry = it.next().?;
            row.* = .{ .key = entry.key_ptr.*, .value = entry.value_ptr.* };
        }
        // Publish into the overlay only. The snapshot must use the current
        // floor, roster and installations independently of the archive.
        try txn.put(try policy.key(&buf, group, data), &try commit.published.encode());
        try txn.put(try cohort.key(&buf, group, data), publication.roster);
        for (publication.plan.slots) |slot| try txn.put(slot.next.key, slot.next.value);
        const departed = publication.plan.slots[2].previous;
        txn.removed = departed.key;
        const cluster = commit.published.scope.metadata_incarnation;
        try validateSnapshotRows(a, &txn, group, cluster, terminal.snapshot_index, rows);
        try requireSnapshotRetains(group, rows, &txn.rows);
        try t.expectError(error.InvalidMetadataSnapshot, validateSnapshotRows(a, &txn, group, cluster, terminal.snapshot_index, rows[1..]));
        try requireArchivedRoster(&txn, group, commit.current.predecessor, verified.previous_roster);
        try t.expectError(error.InvalidMetadataSnapshot, requireArchivedRoster(&txn, group, commit.current.predecessor, publication.roster));
        try requireArchivedFile(a, &txn, group, commit.current.predecessor, departed.key, departed.value);
        try requireArchivedFile(a, &txn, group, commit.current.predecessor, old_file.key, old_file.value);
        try txn.put(old_file.key, old_file.value);
        try t.expectError(error.CheckpointActivationChanged, verified.requireCurrentFiles(a, &txn));
        try txn.put(verified.plan.slots[0].next.key, verified.plan.slots[0].next.value);

        const slot_key = try scratch.dupe(u8, try where.at(&buf, first_slot));
        const raw = txn.rows.get(slot_key).?;
        const changed = try scratch.dupe(u8, raw);
        changed[Slot.wrap_at] ^= 1;
        try txn.put(slot_key, changed);
        try t.expectError(error.CheckpointActivationChanged, read(a, &txn, terminal));
        try t.expectError(error.CheckpointActivationChanged, inheritedWrapping(a, &txn, group, commit.published, publication.plan.slots.len, .{}));
        try t.expectError(error.CheckpointProofDowngrade, requireSnapshotRetains(group, rows, &txn));
        try txn.put(slot_key, raw);
        try testSecond(a, &txn, commit, terminal, authority, roots, pq);
        const enrollment = @import("store_root_enrollment.zig");
        const owner = commit.current.previous.replicas[2].identity;
        try txn.put(try enrollment.pqKey(&buf, group, owner.store_id, owner.root_incarnation), &commit.current.keys[2]);
        try t.expectError(error.InvalidCatalogRecord, read(a, &txn, terminal));
    }

    /// Rejoin the former third voter in the second slot after a newer cut.
    /// Old receipts remain bound to their original cohort and replica IDs.
    fn testSecond(a: A, txn: anytype, first: Commit, earlier: Terminal, authority: anytype, roots: []const signing.State, pq: []const signing.PqIdentity) !void {
        const t = std.testing;
        const prior = first.current.successor;
        const next = try a.dupe(cohort.Replica, prior.replicas);
        defer a.free(next);
        next[1] = first.current.previous.replicas[2];
        const voters = try a.alloc(activation.Voter, next.len);
        defer a.free(voters);
        const keys = try a.alloc(signing.PqPublicKey, next.len);
        defer a.free(keys);
        for (next, voters, keys) |*member, *voter, *key| {
            const id = member.identity;
            voter.* = .{
                .node = id.node_id,
                .store = id.store_id,
                .physical_root = id.root_incarnation,
                .reporter = member.reporter_incarnation + 1,
                .classical_key = id.public_key,
                .pq_key_id = member.activation_key_id,
            };
            key.* = try pq[@intCast(id.node_id - 1)].verifier();
        }
        var manifest = try authority.openCohortManifest(a, first.decision.target.converted.cut, first.converted_manifest);
        manifest.cut.index = 7;
        manifest.cut.donor = 1;
        const source = try authority.sealCohortManifest(a, t.io, manifest);
        defer a.free(source);
        var current: successor.Current = .{
            .predecessor = first.published,
            .authorized_revision = 58,
            .sealed = try successor.Seal.open(a, authority, manifest.cut, source),
            .membership = .{ .generation = 10, .joint_term = 9, .joint_index = 9, .exit_term = 10, .exit_index = 11 },
            .previous = prior,
            .successor = .{ .scope = prior.scope, .replicas = next },
            .voters = voters,
            .keys = keys,
            .catalog_revision = 60,
        };
        manifest.cut.cohort = (try current.replacement().prepare(a)).successor;
        manifest.cut.index = 12;
        manifest.cut.term = 10;
        const converted = try authority.sealCohortManifest(a, t.io, manifest);
        defer a.free(converted);
        const installations = try a.alloc(files.Installation, next.len);
        defer a.free(installations);
        for (next, voters, installations, 1..) |*member, voter, *installation, i| {
            const signer: usize = @intCast(voter.node - 1);
            installation.* = try files.testing.install(a, prior.scope, manifest.cut.cohort, member, i, voter.reporter, roots[signer], &pq[signer]);
        }
        // The predecessor has a committed rotation in the first archived
        // slot. A new file cannot revert that slot to the initial table key,
        // even when its own live rotation state is empty.
        {
            const initial: Digest = @splat(37);
            const pins = try inheritedWrapping(a, txn, earlier.metadata_group, first.published, next.len, .{ .digest = initial });
            defer a.free(pins);
            for (first.installations, pins) |*entry, pin| try t.expectEqual(entry.wrapping_sha256, pin.digest.?);
            const candidates = try a.alloc(?files.Installation, next.len);
            defer a.free(candidates);
            @memset(candidates, null);
            candidates[0] = installations[0];
            candidates[0].?.wrapping_sha256 = initial;
            try t.expectError(error.StoreRootEnrollmentChanged, files.pendingOperation(a, txn, current, candidates, pins));
            candidates[0] = installations[0];
            _ = try files.pendingOperation(a, txn, current, candidates, pins);
        }
        current.target = try files.resolveTarget(a, txn, current, installations, try successor.Seal.open(a, authority, manifest.cut, converted));
        const decision = try successor.plan(a, current, 1, 10);
        const approvals = try a.alloc(activation.Approval, next.len);
        defer a.free(approvals);
        const receipts = try a.alloc(activation.Verified, next.len);
        defer a.free(receipts);
        for (voters, approvals, receipts) |voter, *approval, *receipt| {
            const signer: usize = @intCast(voter.node - 1);
            const message = try voter.message(decision.cut);
            approval.* = .{ .classical = try roots[signer].sign(&message), .pq = try pq[signer].sign(&message, activation.context) };
            receipt.* = try decision.verifyApproval(current, voter.node, approval);
        }
        const published = try decision.publish(a, current, receipts, 61);
        const next_commit: Commit = .{
            .current = current,
            .decision = decision,
            .approvals = approvals,
            .published = published,
            .installations = installations,
            .source_manifest = source,
            .converted_manifest = converted,
        };
        var buf: [max_key_bytes]u8 = undefined;
        const parent: Location = .{ .group = earlier.metadata_group, .data = earlier.published.scope.data_group, .revision = earlier.published.revision };
        const parent_key = try parent.at(&buf, converted_part);
        try txn.put(parent_key, source);
        const before = txn.writes;
        try t.expectError(error.CheckpointActivationChanged, append(a, txn, next_commit));
        try t.expectEqual(before, txn.writes);
        try txn.put(parent_key, first.converted_manifest);
        const result = try append(a, txn, next_commit);
        defer result.deinit(a);
        const terminal: Terminal = .{
            .metadata_group = earlier.metadata_group,
            .published = published,
            .snapshot_index = published.revision,
            .roster = result.roster,
            .checksum = result.checksum,
        };
        var second = try read(a, txn, terminal);
        defer second.deinit(a);
        var previous = try read(a, txn, second.previous().?);
        defer previous.deinit(a);
        try t.expectEqual(earlier.checksum.?, previous.checksum);
        try t.expectError(error.CheckpointActivationChanged, handoff(txn, earlier.metadata_group, earlier.published));
        const tip = (try handoff(txn, terminal.metadata_group, published)).?;
        try t.expectEqual(second.checksum, tip.checksum);
        var request: policy.HandoffRead = .{ .terminal = tip, .prior = .{ .published = earlier.published, .checksum = previous.checksum } };
        try t.expectError(error.CheckpointActivationChanged, previous.inventory(a, txn, request.prior.?));
        try requireAncestor(txn, terminal.metadata_group, request);
        request.prior.?.checksum[0] ^= 1;
        try t.expectError(error.CheckpointActivationChanged, requireAncestor(txn, terminal.metadata_group, request));
        request.prior = tip;
        try t.expectError(error.CheckpointActivationChanged, requireAncestor(txn, terminal.metadata_group, request));
        try t.expectEqual(@as(u64, 2), second.plan.replacement_slot);
        try t.expectEqual(1 + previous.row_count + second.row_count, try verifyChain(a, txn, terminal));
        try checkAddresses(a, txn, terminal, result.plan.slots.len);
        try t.expectError(error.CheckpointActivationChanged, verifyChain(a, txn, earlier));
        const cold = try lineage.recover(a, authority, &.{ previous.archive, second.archive }, .{});
        try t.expectEqual(published, cold.published);

        // Reopen through the operator's read-only, terminal-pinned protocol.
        // The new active key wraps both current manifests. Retiring either
        // earlier key still breaks recovery, even after all live files move.
        const plan = @import("managed_checkpoint_plan.zig");
        const client = @import("managed_checkpoint_client.zig");
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var owner: plan.testing.Owner(@TypeOf(txn)) = .{
            .a = arena.allocator(),
            .base = txn,
            .current = current,
            .revision = published.revision,
            .publications = 1,
        };
        const data = published.scope.data_group;
        try owner.put(try policy.key(&buf, terminal.metadata_group, data), &try published.encode());
        try owner.put(try cohort.key(&buf, terminal.metadata_group, data), result.roster);
        for (result.plan.slots) |slot| {
            if (!std.mem.eql(u8, slot.previous.key, slot.next.key)) owner.removed = slot.previous.key;
            try owner.put(slot.next.key, slot.next.value);
        }
        const context: local.api_operation.RequestContext = .{ .setting_admin = true };
        const receipt = try client.submit(&owner, a, context, &.{ .publish = .{
            .ref = (try plan.Controller.init(a, current)).binding().ref,
            .decision = decision,
            .observed_archive = .{ .revision = published.revision, .checksum = result.checksum },
        } });
        const entries = try client.ArchiveDependencies.collect(&owner, a, context, &receipt);
        defer entries.deinit(a);
        try t.expectEqual(@as(usize, 2), entries.pages.len);
        const latest = entries.pages[0];
        const oldest = entries.pages[1];
        try t.expectEqual(published, latest.published);
        try t.expectEqual(first.published, oldest.published);
        try t.expectEqual(oldest.checksum, latest.previous_checksum.?);
        try t.expectEqual(first.decision.predecessor, latest.origin);
        try t.expectEqual(latest.origin, oldest.origin);
        try t.expectEqual(oldest.origin, oldest.predecessor);
        try t.expect(oldest.previous_checksum == null);
        for (&latest.wrappers) |*wrapper| try t.expectEqualStrings("k-live", wrapper.nameBytes());
        try t.expectEqualStrings("k", oldest.wrappers[0].nameBytes());
        try t.expectEqualStrings("k-next", oldest.wrappers[1].nameBytes());
        var shortened = latest;
        shortened.previous_checksum = null;
        try t.expectError(error.CheckpointActivationChanged, shortened.require(tip));
        var unrelated = latest.previous().?;
        unrelated.checksum[0] ^= 1;
        try t.expectError(error.CheckpointActivationChanged, second.inventory(a, txn, unrelated));
        // A valid live receipt and a complete latest transition cannot
        // replace a missing historical manifest or its genesis record.
        const removed = txn.removed;
        defer txn.removed = removed;
        txn.removed = try parent.at(&buf, source_part);
        try t.expectError(error.NotFound, client.ArchiveDependencies.collect(&owner, a, context, &receipt));
        txn.removed = try parent.prior(0).at(&buf, index_part);
        try t.expectError(error.NotFound, client.ArchiveDependencies.collect(&owner, a, context, &receipt));

        // Rejoining voter 3 displaced voter 2. The live keys still verify,
        // but both cold admission and retirement inventory must resolve
        // voter 2's original ML-DSA-87 binding for the signed transitions.
        const enrollment = @import("store_root_enrollment.zig");
        const retired = prior.replicas[1].identity;
        const group = terminal.metadata_group;
        const cluster = published.scope.metadata_incarnation;
        const count = 1 + previous.row_count + second.row_count;
        var root_buf: [256]u8 = undefined;
        var pq_buf: [256]u8 = undefined;
        const root_key = try enrollment.key(&root_buf, group, retired.store_id, retired.root_incarnation);
        const pq_key = try enrollment.pqKey(&pq_buf, group, retired.store_id, retired.root_incarnation);
        const Missing = enum { root, verifier, binding };
        for (std.meta.tags(Missing)) |missing| {
            txn.removed = switch (missing) {
                .root => root_key,
                .verifier => pq_key,
                .binding => removed,
            };
            if (missing == .binding)
                try owner.put(root_key, try std.json.Stringify.valueAlloc(owner.a, retired.legacy(), .{}));
            const live = try retainedKeys(a, a, &owner, group, current.successor);
            defer a.free(live);
            for (keys, live) |*expected, *actual| try t.expectEqualSlices(u8, expected, actual);
            try t.expectError(error.InvalidCatalogRecord, validateSnapshotRange(a, &owner, group, cluster, terminal.snapshot_index, data, count));
            try t.expectError(error.InvalidCatalogRecord, client.ArchiveDependencies.collect(&owner, a, context, &receipt));
            if (missing == .binding) try t.expect(owner.rows.remove(root_key));
        }
        txn.removed = removed;
        try validateSnapshotRange(a, &owner, group, cluster, terminal.snapshot_index, data, count);
        const restored = try client.ArchiveDependencies.collect(&owner, a, context, &receipt);
        defer restored.deinit(a);
        try t.expectEqualDeep(entries.pages, restored.pages);
        try t.expectEqual(1, owner.publications);
    }
} else struct {};
