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

// SPDX-License-Identifier: Apache-2.0

//! Durable evidence from both QuePaxa groups for one ordered split publication.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const placement = @import("initial_placement.zig");
const group_ids = @import("antfly_local_sources").common_group_ids;
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
const protocol = @import("topology_protocol.zig");
const transitions = @import("transition_state.zig");
const activation = @import("storage/statement_activation.zig");
const Split = activation.Split;

const ConsensusProof = @import("detached_proof.zig").ConsensusProof;
// The largest publication contains two three-signature quorums.
pub const max_observation_bytes = 20 * 1024;
pub const max_bytes = 2 * 3 * max_observation_bytes + 8 * 1024;

pub const Scope = struct {
    metadata_group: u64,
    metadata_incarnation: [32]u8,
    table_id: u64,
    reservation: placement.SplitReservation,
    destination_group: u64,
    sequence: u64,
    // Absence denotes the original placement, which signs epoch one.
    source_epoch: ?u64 = null,

    pub fn jsonStringify(self: Scope, writer: anytype) !void {
        try placement.writePlacementJson(self, writer, &.{"source_epoch"});
    }

    pub fn epochFor(self: Scope, role: Role) u64 {
        return if (role == .source) self.source_epoch orelse 1 else 1;
    }

    pub fn decoderVersion(_: Scope, _: usize) u16 {
        return protocol.consensus_proof_version;
    }

    pub fn matchesDestination(self: Scope, group: u64, table: u64, destination: u64, proof: placement.SplitReservation) bool {
        return self.metadata_group == group and self.table_id == table and
            self.destination_group == destination and std.meta.eql(self.reservation, proof);
    }

    pub fn validate(self: Scope) !void {
        try group_ids.requireDataGroupId(self.destination_group);
        try self.reservation.validate(self.destination_group);
        if (self.source_epoch) |epoch| if (epoch <= 1) return error.InvalidQuePaxaSplitCutover;
        if (self.metadata_group == 0 or self.table_id == 0 or
            std.mem.allEqual(u8, &self.metadata_incarnation, 0))
            return error.InvalidQuePaxaSplitCutover;
    }
};

pub const Role = enum(u8) { source = 1, destination = 2 };

pub const Cut = struct {
    index: u64,
    digest: [32]u8,

    pub fn validate(self: Cut) !void {
        if (self.index == 0 or std.mem.allEqual(u8, &self.digest, 0))
            return error.InvalidQuePaxaSplitCutover;
    }
};

pub const Publication = struct {
    cut: Cut,
    sequence: u64,
};

pub const suffix = "/quepaxa/split-cutover-receipt";
pub const readiness_suffix = "/quepaxa/split-cutover-readiness-mldsa87";
pub const max_request_bytes = 2048;

pub const Readiness = struct {
    root_incarnation: u128,
    pq_key_id: [32]u8,
    metadata_group: u64,
    metadata_incarnation: [32]u8,
    table_id: u64,
    epoch: u64,
    node_id: u64,
};

pub const Request = struct {
    scope: Scope,
    role: Role,
    expected_cut: ?Cut = null,
    statement_decision: ?[32]u8 = null,

    pub fn jsonStringify(self: Request, writer: anytype) !void {
        try placement.writePlacementJson(self, writer, &.{"statement_decision"});
    }

    pub fn group(self: Request) u64 {
        return switch (self.role) {
            .source => self.scope.reservation.source_group_id,
            .destination => self.scope.destination_group,
        };
    }

    pub fn validate(self: Request) !void {
        try self.scope.validate();
        if (self.expected_cut) |cut| try cut.validate();
        if (self.statement_decision) |id| {
            if (self.expected_cut == null or std.mem.allEqual(u8, &id, 0))
                return error.InvalidQuePaxaSplitCutover;
        }
    }
};

/// Derive both receipt requests from a committed SSD2 decision and its
/// installed successors. Never let a responding voter select a newer tip.
/// This binds the two proofs together. The metadata transaction still
/// verifies each installation and each quorum against enrolled voters.
pub const Mounted = struct {
    scope: Scope,
    decision: [32]u8,
    source: Cut,
    destination: Cut,
    source_config: activation.QuePaxaConfig,
    destination_config: activation.QuePaxaConfig,

    pub fn init(a: std.mem.Allocator, decision_bytes: []const u8, record: transitions.SplitTransitionRecord, owners: []const Split.Installed) !Mounted {
        if (!std.mem.startsWith(u8, decision_bytes, "SSD2")) return error.InvalidQuePaxaSplitCutover;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const temp = arena.allocator();
        const decoded = try Split.Decision.read(temp, decision_bytes);
        const plan = try decoded.split.prepare(temp, activation.Receipt.from(decoded.prior), decoded.prior);
        return fromPrepared(&plan, decoded.sequence, Split.Publication.identity(decision_bytes), record, owners);
    }

    /// Apply already has a validated plan and identity for the durable
    /// decision. Do not decode the cover again or trust a submitted scope.
    pub fn fromPrepared(plan: *const Split.Prepared, sequence: u64, decision: [32]u8, record: transitions.SplitTransitionRecord, owners: []const Split.Installed) !Mounted {
        const contract = record.table_contract;
        try contract.validateForSplit();
        if (record.phase != .cutover_pending or record.rollback_reason != null or
            contract.table_id != plan.next.table or record.transition_id != plan.transition or
            record.attempt_epoch != plan.attempt or record.source_group_id != plan.source or
            record.destination_group_id != plan.destination or
            !std.mem.eql(u8, plan.boundary, record.split_key orelse return error.InvalidQuePaxaSplitCutover) or
            !std.mem.eql(u8, plan.end, record.source_range_end orelse "") or
            std.mem.allEqual(u8, &decision, 0) or owners.len != plan.next.ranges.len)
            return error.InvalidQuePaxaSplitCutover;

        // The successor cover inserts the daughter immediately after the
        // source. Retained ranges elsewhere in the cover can use Raft.
        const slot = for (plan.next.ranges, 0..) |range, i| {
            if (range.group == plan.source) break i;
        } else return error.InvalidQuePaxaSplitCutover;
        if (slot + 1 >= owners.len or plan.next.ranges[slot + 1].group != plan.destination)
            return error.InvalidQuePaxaSplitCutover;
        const parent = plan.next.ranges[slot];
        const config = parent.quepaxa orelse return error.InvalidQuePaxaSplitCutover;
        const destination_config = plan.next.ranges[slot + 1].quepaxa orelse return error.InvalidQuePaxaSplitCutover;
        if (parent.shard != contract.source_identity.shard_id or parent.range != contract.source_identity.range_id or
            config.epoch == 0 or destination_config.epoch != 1)
            return error.InvalidQuePaxaSplitCutover;
        const scope: Scope = .{
            .metadata_group = plan.next.metadata_group,
            .metadata_incarnation = plan.next.incarnation,
            .table_id = plan.next.table,
            .reservation = placement.SplitReservation.fromRecord(record),
            .destination_group = plan.destination,
            .sequence = sequence,
            .source_epoch = if (config.epoch == 1) null else config.epoch,
        };
        try scope.validate();
        return .{
            .scope = scope,
            .decision = decision,
            .source = try installedCut(&plan.next, plan.source, &owners[slot]),
            .destination = try installedCut(&plan.next, plan.destination, &owners[slot + 1]),
            .source_config = config,
            .destination_config = destination_config,
        };
    }

    fn installedCut(next: *const activation.Intent, group: u64, owner: *const Split.Installed) !Cut {
        if (owner.mounted.group != group) return error.InvalidQuePaxaSplitCutover;
        _ = try next.validateMountedRange(owner.mounted);
        try owner.ack.validatePosition(owner.mounted);
        const prefix = owner.ack.quepaxa orelse return error.InvalidQuePaxaSplitCutover;
        const cut: Cut = .{ .index = prefix.index, .digest = prefix.hash };
        try cut.validate();
        return cut;
    }

    pub fn request(self: Mounted, role: Role) Request {
        return .{
            .scope = self.scope,
            .role = role,
            .expected_cut = if (role == .source) self.source else self.destination,
            .statement_decision = self.decision,
        };
    }

    /// Check the binding only. Command.decode and the enrolled-voter checks
    /// remain mandatory at the metadata publication boundary.
    pub fn validate(self: Mounted, command: Command) !void {
        if (!std.meta.eql(command.scope, self.scope) or
            !std.meta.eql(command.source.cut, self.source) or
            !std.meta.eql(command.destination.cut, self.destination))
            return error.InvalidQuePaxaSplitCutover;
    }
};

pub const Observation = struct {
    cut: Cut,
    receipt: Receipt,
};

pub const Port = struct {
    ptr: *anyopaque,
    ready: ?*const fn (*anyopaque, u64, Readiness) bool = null,
    capture_fn: @FieldType(VTable, "capture"),
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const Context = @import("antfly_local_sources").api_operation.RequestContext;
    const VTable = struct {
        capture: *const fn (*anyopaque, std.mem.Allocator, u64, Request, Context) anyerror!Observation,
    };
    const Boundary = @import("antfly_local_sources").runtime_callback_abi.Boundary(VTable);

    pub fn capture(self: Port, alloc: std.mem.Allocator, group: u64, request: Request, context: Context) !Observation {
        return Boundary.call("capture", self.boundary_dispatch, self.capture_fn, .{ self.ptr, alloc, group, request, context });
    }
};

pub const Receipt = struct {
    node_id: u64,
    proof: ConsensusProof,

    /// Source voters attest to the finalized boundary and destination ack.
    /// Destination voters attest to completed import and replay at that sequence.
    pub fn sign(scope: Scope, role: Role, cut: Cut, member: placement.Genesis.Member, root: signing.State, pq: *const signing.PqIdentity) !Receipt {
        if (root.root_incarnation != member.root_incarnation or
            !std.mem.eql(u8, &root.public_key, &member.root_public_key))
            return error.WrongReplicaRoot;
        return .{
            .node_id = member.node_id,
            .proof = try ConsensusProof.sign(.quepaxa_split_cutover, root, pq, try message(scope, role, cut, member)),
        };
    }

    pub fn verify(self: *const Receipt, scope: Scope, role: Role, cut: Cut, member: placement.Genesis.Member) !void {
        if (self.node_id != member.node_id) return error.InvalidQuePaxaSplitCutover;
        try self.proof.verify(.quepaxa_split_cutover, member.root_public_key, try message(scope, role, cut, member));
    }
};

pub const Quorum = struct {
    cut: Cut,
    receipts: []const Receipt,

    pub fn matchesVoterCount(self: Quorum, count: usize) bool {
        return placement.supportsHostedVoterCount(count) and self.receipts.len == count / 2 + 1;
    }

    fn validate(self: Quorum) !void {
        try self.cut.validate();
        if (self.receipts.len != 2 and self.receipts.len != 3) return error.InvalidQuePaxaSplitCutover;
        for (self.receipts, 0..) |*receipt, i| {
            if (receipt.node_id == 0) return error.InvalidQuePaxaSplitCutover;
            for (self.receipts[0..i]) |*previous| {
                if (receipt.node_id == previous.node_id) return error.InvalidQuePaxaSplitCutover;
            }
        }
    }
};

pub const Command = struct {
    scope: Scope,
    source: Quorum,
    destination: Quorum,

    pub fn voterCount(self: Command) usize {
        return self.source.receipts.len * 2 - 1;
    }

    pub fn decode(alloc: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Command) {
        if (bytes.len > max_bytes) return error.InvalidQuePaxaSplitCutover;
        const parsed = try record_reader.parseFromSlice(Command, alloc, bytes, .{});
        errdefer parsed.deinit();
        try parsed.value.scope.validate();
        try parsed.value.source.validate();
        try parsed.value.destination.validate();
        if (parsed.value.source.receipts.len != parsed.value.destination.receipts.len) return error.InvalidQuePaxaSplitCutover;
        return parsed;
    }
};

pub fn requiredDecoder(_: std.mem.Allocator, _: []const u8) std.mem.Allocator.Error!u16 {
    return protocol.consensus_proof_version;
}

fn message(scope: Scope, role: Role, cut: Cut, member: placement.Genesis.Member) ![32]u8 {
    try scope.validate();
    try cut.validate();
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly-quepaxa-split-cutover-v3");
    var epoch: [8]u8 = undefined;
    std.mem.writeInt(u64, &epoch, scope.epochFor(.source), .big);
    hash.update(&epoch);
    hash.update(&.{@backingInt(role)});
    hash.update(&scope.metadata_incarnation);
    hash.update(&cut.digest);
    for ([_]u64{
        scope.metadata_group,              scope.table_id,
        scope.reservation.transition_id,   scope.reservation.attempt_epoch,
        scope.reservation.source_group_id, scope.destination_group,
        scope.sequence,                    cut.index,
        member.node_id,                    member.store_id,
    }) |value| {
        var encoded: [8]u8 = undefined;
        std.mem.writeInt(u64, &encoded, value, .big);
        hash.update(&encoded);
    }
    var root: [16]u8 = undefined;
    std.mem.writeInt(u128, &root, member.root_incarnation, .big);
    hash.update(&root);
    return hash.finalResult();
}

test "metadata raft apply store statement frontier cutover requests preserve legacy JSON and require a named decision cut" {
    const a = std.testing.allocator;
    var req: Request = .{
        .scope = .{
            .metadata_group = 1,
            .metadata_incarnation = @splat(7),
            .table_id = 9,
            .reservation = .{ .transition_id = 5, .attempt_epoch = 1, .source_group_id = 17 },
            .destination_group = 18,
            .sequence = 0,
        },
        .role = .source,
    };
    try req.validate();
    const legacy = try std.json.Stringify.valueAlloc(a, req, .{});
    defer a.free(legacy);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "statement_decision") == null);
    const parsed = try std.json.parseFromSlice(Request, a, legacy, .{});
    defer parsed.deinit();
    try std.testing.expectEqualDeep(req, parsed.value);
    req.statement_decision = @as([32]u8, @splat(3));
    try std.testing.expectError(error.InvalidQuePaxaSplitCutover, req.validate());
    req.expected_cut = .{ .index = 7, .digest = @splat(8) };
    try req.validate();
    const wire = try std.json.Stringify.valueAlloc(a, req, .{});
    defer a.free(wire);
    try std.testing.expect(wire.len <= max_request_bytes);
    const named = try std.json.parseFromSlice(Request, a, wire, .{});
    defer named.deinit();
    try std.testing.expectEqualDeep(req, named.value);
    req.statement_decision = @as([32]u8, @splat(0));
    try std.testing.expectError(error.InvalidQuePaxaSplitCutover, req.validate());
    req.statement_decision = null;
    try req.validate();
}

test "metadata raft apply store statement frontier binds both QuePaxa split cutovers to installed successor prefixes" {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const visibility = local.storage_db_apply_receipts.visibility;
    const bounds = local.storage_statement_read_fence.RankedRead.rangeDigest;
    const keys = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(9));
    const signer: signing.State = .{ .root_incarnation = 7, .seed = @splat(9), .public_key = keys.public_key.toBytes() };
    const source: activation.Range = .{
        .group = 17,
        .shard = 5,
        .range = 6,
        .bounds = bounds("h", "z"),
        .primary_root = 11,
        .placement = .{ .node = 1, .store = 2, .replica = 1, .version = 3, .root = signer.root_incarnation },
        .quepaxa = try activation.QuePaxaConfig.init(2, 42, &.{ 1, 2, 3 }),
    };
    var daughter = source;
    daughter.group = 18;
    daughter.primary_root = 12;
    daughter.bounds = bounds("s", "z");
    daughter.quepaxa = try activation.QuePaxaConfig.init(1, 43, &.{ 1, 3, 2 });
    const prior: activation.Intent = .{ .metadata_group = 1, .incarnation = @splat('7'), .table = 9, .generation = 2, .definition = @splat(12), .baseline = 1, .ranges = &.{source} };
    const split: Split = .{ .fence_generation = 5, .prior_epoch = 11, .next_epoch = 12, .transition = 5, .attempt = 1, .source = source.group, .destination = daughter, .start = "h", .boundary = "s", .end = "z" };
    const record: transitions.SplitTransitionRecord = .{
        .transition_id = split.transition,
        .attempt_epoch = split.attempt,
        .source_group_id = source.group,
        .destination_group_id = daughter.group,
        .phase = .cutover_pending,
        .split_key = split.boundary,
        .source_range_end = split.end,
        .table_contract = .{ .table_id = prior.table, .table_name = "rows", .indexes_json = "{}", .source_identity = .{ .shard_id = 5, .range_id = 6 }, .target_identity = .{ .shard_id = 5, .range_id = 6 } },
    };
    const plan = try split.prepare(a, activation.Receipt.from(prior), prior);
    defer a.free(plan.next.ranges);
    const time = @FieldType(visibility.Progress, "closed").tick(12);
    const point: visibility.Progress = .{
        .owner = .{ .lineage = (try prior.timeline()).lineage, .incarnation = try source.domain(prior.table) },
        .position = .{ .term = 2, .index = 10 },
        .closed = time,
        .last = time,
        .seal = try Split.Frozen.expectedSeal(&plan, source, 43),
    };
    const frozen = try Split.Frozen.signAt(&plan, 0, source.placement, point, .{ .position = point.position, .seal = point.seal }, 43, signer, .{ .config = source.quepaxa.?, .index = 10, .hash = @splat(13) });
    const decision: Split.Decision = .{ .prior = prior, .split = split, .sequence = 43, .proofs = &.{frozen} };
    const bytes = try decision.encode(a);
    defer a.free(bytes);
    var owners: [2]Split.Installed = undefined;
    for (plan.next.ranges, &owners, 0..) |receiver, *owner, i| {
        const config = receiver.quepaxa.?;
        const position: @TypeOf(point.position) = .{ .term = config.epoch, .index = if (i == 0) 11 else 4 };
        const cut = try Split.successor(&plan, receiver, frozen, signer.public_key, 43, if (i == 0) 0 else 3, position);
        const prefix: activation.QuePaxaPrefix = .{ .config = config, .index = position.index, .hash = @splat(if (i == 0) 14 else 15) };
        owner.* = try Split.Installed.signAt(&plan, receiver, cut, .{
            .binding = .{ .root = receiver.primary_root, .namespace = .{ .table_id = 9, .shard_id = 5, .range_id = 6 } },
            .progress = .{ .owner = cut.entry.owner, .position = position, .last = time, .closed = time },
        }, signer, prefix);
        try owner.verify(&plan, i, frozen, signer.public_key, 43, signer.public_key);
    }
    const mounted = try Mounted.init(a, bytes, record, &owners);
    const id = Split.Publication.identity(bytes);
    try std.testing.expectEqualDeep(mounted, try Mounted.fromPrepared(&plan, 43, id, record, &owners));
    try std.testing.expectEqual(2, mounted.scope.epochFor(.source));
    try std.testing.expectEqual(1, mounted.scope.epochFor(.destination));
    try std.testing.expectEqual(43, mounted.scope.sequence);
    for ([_]Role{ .source, .destination }, owners) |role, owner| {
        const req = mounted.request(role);
        try req.validate();
        try std.testing.expectEqualDeep(id, req.statement_decision.?);
        try std.testing.expectEqual(owner.mounted.group, req.group());
        try std.testing.expectEqual(owner.ack.index, req.expected_cut.?.index);
        try std.testing.expectEqualDeep(owner.ack.quepaxa.?.hash, req.expected_cut.?.digest);
    }
    // Here only the binding is under test. Receipt verification is separate.
    const command: Command = .{ .scope = mounted.scope, .source = .{ .cut = mounted.source, .receipts = &.{} }, .destination = .{ .cut = mounted.destination, .receipts = &.{} } };
    try mounted.validate(command);
    var wrong = command;
    wrong.source.cut.index += 1;
    try std.testing.expectError(error.InvalidQuePaxaSplitCutover, mounted.validate(wrong));
    wrong = command;
    wrong.destination.cut.digest[0] ^= 1;
    try std.testing.expectError(error.InvalidQuePaxaSplitCutover, mounted.validate(wrong));
    wrong = command;
    wrong.scope.source_epoch = null;
    try std.testing.expectError(error.InvalidQuePaxaSplitCutover, mounted.validate(wrong));
    var stale = record;
    stale.attempt_epoch += 1;
    try std.testing.expectError(error.InvalidQuePaxaSplitCutover, Mounted.fromPrepared(&plan, 43, id, stale, &owners));
    stale = record;
    stale.phase = .finalizing;
    try std.testing.expectError(error.InvalidQuePaxaSplitCutover, Mounted.fromPrepared(&plan, 43, id, stale, &owners));
    stale = record;
    stale.source_range_end = null;
    try std.testing.expectError(error.InvalidQuePaxaSplitCutover, Mounted.fromPrepared(&plan, 43, id, stale, &owners));
    try std.testing.expectError(error.InvalidQuePaxaSplitCutover, Mounted.init(a, "SSD1", record, &owners));
    try std.testing.expectError(error.InvalidQuePaxaSplitCutover, Mounted.fromPrepared(&plan, 43, id, record, &.{ owners[1], owners[0] }));
    owners[0].ack.index += 1;
    try std.testing.expectError(error.InvalidTimelinePosition, Mounted.fromPrepared(&plan, 43, id, record, &owners));
    owners[0].ack.index -= 1;
    owners[1].ack.quepaxa.?.config.roster[0] ^= 1;
    try std.testing.expectError(error.InvalidTimelineOwner, Mounted.fromPrepared(&plan, 43, id, record, &owners));
}
