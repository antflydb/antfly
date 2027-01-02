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

//! Canonical plan identity for a single QuePaxa data-group transition.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const group_ids = @import("antfly_local_sources").common_group_ids;
const initial = @import("initial_placement.zig");
const Genesis = initial.Genesis;
const identity = @import("../replication/quepaxa_table_identity.zig");
const Hash = std.crypto.hash.sha2.Sha256;
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
pub const max_bytes = 128 * 1024;

pub const StoreObservation = struct {
    pub const max_failures = 64;
    store_id: u64,
    reporter_incarnation: u64,
    status_generation: u64,
    physical_root: u128,
    routes: [32]u8,

    pub fn fromStore(store: @import("table_manager.zig").StoreRecord) ?StoreObservation {
        if (!store.live or store.drain_requested or store.store_id == 0 or store.reporter_incarnation == 0 or
            store.status_generation == 0 or store.replica_root_incarnation == 0 or store.api_url.len == 0 or store.raft_url.len == 0)
            return null;
        var hash = Hash.init(.{});
        writeInt(&hash, u64, store.node_id);
        writeInt(&hash, u64, store.api_url.len);
        hash.update(store.api_url);
        hash.update(store.raft_url);
        hash.update(&store.replica_root_public_key);
        return .{
            .store_id = store.store_id,
            .reporter_incarnation = store.reporter_incarnation,
            .status_generation = store.status_generation,
            .physical_root = store.replica_root_incarnation,
            .routes = hash.finalResult(),
        };
    }

    pub fn matchesAny(store: @import("table_manager.zig").StoreRecord, observations: []const StoreObservation) bool {
        if (observations.len == 0) return false;
        const actual = fromStore(store) orelse return false;
        for (observations) |observed| {
            if (std.meta.eql(actual, observed)) return true;
        }
        return false;
    }
};

pub const RepairQuery = struct {
    pub const Dedicated = struct { table_id: u64, pool_index: usize };
    pub const Pool = struct { tenant_id: []const u8, node_ids: []const u64, partition_only: bool = false };
    after: ?[]const u8 = null,
    failures: []const StoreObservation = &.{},
    rebalance: bool = false,
    // Local planning input. Never included in a committed plan or
    // interpreted at replica apply. Only reserved pools need to cross
    // the storage ABI. Keep credentials and request limits out of it.
    pools: []const Pool = &.{},
    dedicated: []const Dedicated = &.{},
    keyed_tables: []const u64 = &.{},

    pub fn attach(self: *RepairQuery, a: std.mem.Allocator, profile: @import("antfly_local_sources").common_config.TenantProfile) !void {
        var pools: std.ArrayList(Pool) = .empty;
        errdefer pools.deinit(a);
        var indices: std.StringHashMapUnmanaged(usize) = .empty;
        defer indices.deinit(a);
        for (profile.placement.overrides) |rule| {
            if (rule.node_ids.len == 0) continue;
            try indices.put(a, rule.tenant_id, pools.items.len);
            try pools.append(a, .{ .tenant_id = rule.tenant_id, .node_ids = rule.node_ids, .partition_only = rule.consensus_groups == .partition });
        }
        if (pools.items.len == 0) return;
        var tables: std.ArrayList(u64) = .empty;
        errdefer tables.deinit(a);
        var dedicated: std.ArrayList(Dedicated) = .empty;
        errdefer dedicated.deinit(a);
        try tables.appendSlice(a, profile.placement.staging_table_ids);
        if (profile.placement.tenant_index_ranges) try tables.append(a, profile.grants_table_id orelse return error.InvalidConfig);
        for (profile.tables) |table| {
            if (table.placementTenant()) |tenant| {
                if (indices.get(tenant)) |index| try dedicated.append(a, .{ .table_id = table.table_id, .pool_index = index });
            } else if (table.tenant_keys) try tables.append(a, table.table_id);
        }
        self.dedicated = dedicated.items;
        self.pools = pools.items;
        self.keyed_tables = tables.items;
    }
};

pub const ProbePage = struct {
    pub const max_wire_bytes = 128 * 1024;
    pub const Target = struct {
        observed: StoreObservation,
        api_url: []const u8,
        peer_url: []const u8,
    };
    after: ?[]const u8 = null,
    targets: []const Target = &.{},
};

pub const PlanPage = struct {
    pub const max_cursor_bytes = 192;
    after: ?[]const u8 = null,
    plan: ?Plan = null,
};

/// Positive, short-lived observation for a protected return. A historical
/// null plan lookup proves neither decoder readiness nor return authority.
pub const NativeReturnPreflight = struct {
    group: u64,
    predecessor_epoch: u64,
    metadata_group: u64,
    metadata_incarnation: [32]u8,
    native_return_decoder: u16,
    unreserved: bool,
    native_return_reservation: ?[32]u8,

    pub fn require(a: std.mem.Allocator, bytes: []const u8, group: u64, epoch: u64, metadata_group: u64, metadata_incarnation: [32]u8) !void {
        try verify(a, bytes, group, epoch, metadata_group, metadata_incarnation, null);
    }

    pub fn requireReservation(a: std.mem.Allocator, bytes: []const u8, group: u64, epoch: u64, metadata_group: u64, metadata_incarnation: [32]u8, required: [32]u8) !void {
        try verify(a, bytes, group, epoch, metadata_group, metadata_incarnation, required);
    }

    fn verify(a: std.mem.Allocator, bytes: []const u8, group: u64, epoch: u64, metadata_group: u64, metadata_incarnation: [32]u8, required: ?[32]u8) !void {
        if (bytes.len > 4096) return error.TableTopologyProtocolUpgradeRequired;
        const parsed = std.json.parseFromSlice(NativeReturnPreflight, a, bytes, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.TableTopologyProtocolUpgradeRequired,
        };
        defer parsed.deinit();
        const proof = parsed.value;
        if (!group_ids.isDataGroupId(group) or epoch == 0 or epoch == std.math.maxInt(u64) or
            !group_ids.isSystemGroupId(metadata_group) or std.mem.allEqual(u8, &metadata_incarnation, 0) or
            proof.group != group or proof.predecessor_epoch != epoch or proof.metadata_group != metadata_group or
            !std.meta.eql(proof.metadata_incarnation, metadata_incarnation)) return error.WrongReplicaPlacement;
        if (!proof.unreserved) return error.ConflictingSuccessorPlan;
        if (proof.native_return_decoder < @import("topology_protocol.zig").native_return_cutover_version)
            return error.TableTopologyProtocolUpgradeRequired;
        if (required) |digest| {
            const admitted = proof.native_return_reservation orelse return error.SuccessorPlanNotApplied;
            if (!std.meta.eql(admitted, digest)) return error.ConflictingSuccessorPlan;
        }
    }
};

pub const Plan = struct {
    metadata_group: u64,
    metadata_incarnation: [32]u8,
    table_id: u64,
    group: u64,
    application: u64,
    predecessor_epoch: u64,
    predecessor: []const Genesis.Member,
    successor: []const Genesis.Member,
    fk_reservation: @FieldType(Genesis, "fk_reservation") = null,
    restore_origin: ?identity.RestoreOrigin = null,
    split_reservation: @FieldType(Genesis, "split_reservation") = null,

    pub fn jsonStringify(self: Plan, writer: anytype) !void {
        try @import("initial_placement.zig").writePlacementJson(self, writer, &.{ "fk_reservation", "restore_origin", "split_reservation" });
    }

    pub fn decode(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Plan) {
        if (bytes.len > max_bytes) return error.InvalidSuccessorPlan;
        var parsed = try record_reader.parseFromSlice(Plan, a, bytes, .{ .allocate = .alloc_always });
        errdefer parsed.deinit();
        try parsed.value.validate();
        return parsed;
    }

    pub fn validate(self: Plan) !void {
        if (!group_ids.isSystemGroupId(self.metadata_group) or
            std.mem.allEqual(u8, &self.metadata_incarnation, 0) or
            self.application == 0 or self.predecessor_epoch == 0 or
            self.predecessor_epoch == std.math.maxInt(u64)) return error.InvalidSuccessorPlan;
        if (self.restore_origin) |restored| restored.validateFor(self.table_id, self.group) catch
            return error.InvalidSuccessorPlan;
        for ([_][]const Genesis.Member{ self.predecessor, self.successor }) |members| {
            self.assignment(members).validate() catch
                return error.InvalidSuccessorPlan;
        }
        for (self.successor) |next| {
            for (self.predecessor) |prior| {
                if ((prior.root_incarnation == next.root_incarnation or
                    std.mem.eql(u8, &prior.root_public_key, &next.root_public_key)) and
                    !std.meta.eql(prior, next)) return error.InvalidSuccessorPlan;
            }
        }
    }

    pub fn applicationFor(self: Plan, table: []const u8) !u64 {
        if (self.fk_reservation) |proof|
            return identity.initialForeignKey(self.metadata_group, self.metadata_incarnation, self.table_id, table, proof);
        if (self.restore_origin) |restored|
            return restored.applicationId(self.metadata_group, self.metadata_incarnation, self.table_id, table);
        if (self.split_reservation) |proof|
            return identity.splitDestination(self.metadata_group, self.metadata_incarnation, self.table_id, table, proof, self.group);
        return identity.routed(self.metadata_group, self.metadata_incarnation, self.table_id, table);
    }

    pub fn assignment(self: Plan, members: []const Genesis.Member) Genesis {
        return .{
            .group_id = self.group,
            .table_id = self.table_id,
            .members = members,
            .fk_reservation = self.fk_reservation,
            .restore_reservation = if (self.restore_origin) |origin| origin.reservation else null,
            .split_reservation = self.split_reservation,
        };
    }

    pub fn matchesGenesis(self: Plan, genesis: Genesis) bool {
        return self.predecessor_epoch == 1 and self.matchesPredecessor(genesis);
    }

    pub fn matchesPredecessor(self: Plan, genesis: Genesis) bool {
        return self.matchesRoster(self.predecessor, genesis);
    }

    /// Check the complete ordered physical assignments, not just the voter IDs.
    pub fn matchesSuccessor(self: Plan, genesis: Genesis) bool {
        return self.matchesRoster(self.successor, genesis);
    }

    fn matchesRoster(self: Plan, members: []const Genesis.Member, genesis: Genesis) bool {
        if (self.table_id != genesis.table_id or self.group != genesis.group_id or
            !std.meta.eql(self.fk_reservation, genesis.fk_reservation) or
            !std.meta.eql(self.assignment(members).restore_reservation, genesis.restore_reservation) or
            !std.meta.eql(self.split_reservation, genesis.split_reservation) or
            members.len != genesis.members.len) return false;
        for (members, genesis.members) |expected, observed| {
            if (!std.meta.eql(expected, observed)) return false;
        }
        return true;
    }

    /// Commit the physical assignments and their order before choosing the
    /// terminal slot. The seal and its prefix hash later identify the cut.
    pub fn digest(self: Plan) ![32]u8 {
        try self.validate();
        var hash = Hash.init(.{});
        hash.update("antfly-quepaxa-data-successor-plan-v1");
        hash.update(&self.metadata_incarnation);
        for ([_]u64{ self.metadata_group, self.table_id, self.group, self.application, self.predecessor_epoch }) |value| {
            writeInt(&hash, u64, value);
        }
        for ([_][]const Genesis.Member{ self.predecessor, self.successor }) |members| {
            writeInt(&hash, u8, @intCast(members.len));
            for (members) |member| {
                writeInt(&hash, u64, member.node_id);
                writeInt(&hash, u64, member.store_id);
                writeInt(&hash, u128, member.root_incarnation);
                hash.update(&member.root_public_key);
            }
        }
        if (self.fk_reservation) |proof| {
            hash.update("initial-foreign-key-v1");
            hash.update(&proof.plan_id);
            hash.update(&proof.plan_digest);
            writeInt(&hash, u64, proof.range_id);
        }
        if (self.restore_origin) |restored| {
            hash.update("published-restore-v1");
            hash.update(&restored.reservation.plan_id);
            hash.update(&restored.reservation.plan_digest);
            hash.update(&restored.scope_digest);
            writeInt(&hash, u64, restored.target.range_id);
        }
        if (self.split_reservation) |split| {
            hash.update("published-split-v1");
            writeInt(&hash, u64, split.transition_id);
            writeInt(&hash, u64, split.attempt_epoch);
            writeInt(&hash, u64, split.source_group_id);
        }
        return hash.finalResult();
    }
};

/// Identifies the durable checkpoint attested to by the next voter set.
pub const ReadyCut = struct {
    pub const Cut = struct { index: u64, hash: [32]u8 };

    group: u64,
    predecessor_epoch: u64,
    plan_digest: [32]u8,
    cut: Cut,

    pub fn init(plan: Plan, cut: Cut) !ReadyCut {
        const ready: ReadyCut = .{
            .group = plan.group,
            .predecessor_epoch = plan.predecessor_epoch,
            .plan_digest = try plan.digest(),
            .cut = cut,
        };
        try ready.validate();
        return ready;
    }

    pub fn decode(a: std.mem.Allocator, bytes: []const u8) !ReadyCut {
        if (bytes.len > 4096) return error.InvalidSuccessorReadiness;
        const parsed = try record_reader.parseFromSlice(ReadyCut, a, bytes, .{});
        defer parsed.deinit();
        try parsed.value.validate();
        return parsed.value;
    }

    fn validate(self: ReadyCut) !void {
        if (!group_ids.isDataGroupId(self.group) or self.predecessor_epoch == 0 or
            self.predecessor_epoch == std.math.maxInt(u64) or self.cut.index == 0 or
            std.mem.allEqual(u8, &self.cut.hash, 0) or std.mem.allEqual(u8, &self.plan_digest, 0))
            return error.InvalidSuccessorReadiness;
    }

    fn message(self: ReadyCut, node_id: u64) [32]u8 {
        var hash = Hash.init(.{});
        hash.update("antfly-quepaxa-successor-readiness-v1");
        writeInt(&hash, u64, self.group);
        writeInt(&hash, u64, self.predecessor_epoch);
        hash.update(&self.plan_digest);
        writeInt(&hash, u64, self.cut.index);
        hash.update(&self.cut.hash);
        writeInt(&hash, u64, node_id);
        return hash.finalResult();
    }
};

/// Linearizable serving admission from the catalog after placement cutover.
pub const Serving = struct {
    plan: Plan,
    ready: ReadyCut,

    pub fn genesis(self: Serving) Genesis {
        return self.plan.assignment(self.plan.successor);
    }

    pub fn validate(self: Serving) !void {
        if (!std.meta.eql(self.ready, try ReadyCut.init(self.plan, self.ready.cut)))
            return error.InvalidSuccessorReadiness;
    }
};

pub const ReadyReceipt = struct {
    node_id: u64,
    proof: @import("detached_proof.zig").ConsensusProof,

    // Base64 public key, two signatures and JSON framing. This is separate
    // from the small command sent to request staging.
    pub const max_response_bytes = 12 * 1024;

    /// The caller holds the replica root and has verified durable application.
    pub fn sign(ready: ReadyCut, member: Genesis.Member, root: signing.State, pq: *const signing.PqIdentity) !ReadyReceipt {
        try ready.validate();
        if (member.root_incarnation != root.root_incarnation or pq.root_incarnation != root.root_incarnation or
            !std.mem.eql(u8, &member.root_public_key, &root.public_key)) return error.WrongReplicaRoot;
        return .{ .node_id = member.node_id, .proof = try @import("detached_proof.zig").ConsensusProof.sign(.quepaxa_successor_readiness, root, pq, ready.message(member.node_id)) };
    }

    /// Checks cryptographic possession. The catalog separately pins the
    /// supplied ML-DSA verifier to this physical root before publication.
    pub fn verify(self: *const ReadyReceipt, ready: ReadyCut, member: Genesis.Member) !void {
        if (self.node_id != member.node_id) return error.InvalidSuccessorReadiness;
        self.proof.verify(.quepaxa_successor_readiness, member.root_public_key, ready.message(self.node_id)) catch
            return error.InvalidSuccessorReadiness;
    }
};

pub const Readiness = struct {
    ready: ReadyCut,
    receipts: []const ReadyReceipt,

    pub fn decode(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Readiness) {
        if (bytes.len > max_bytes) return error.InvalidSuccessorReadiness;
        var parsed = try record_reader.parseFromSlice(Readiness, a, bytes, .{ .allocate = .alloc_always });
        errdefer parsed.deinit();
        try parsed.value.ready.validate();
        if (parsed.value.receipts.len == 0 or parsed.value.receipts.len > 255) return error.InvalidSuccessorReadiness;
        return parsed;
    }

    pub fn verify(self: Readiness, plan: Plan) !void {
        if (!std.meta.eql(self.ready, try ReadyCut.init(plan, self.ready.cut))) return error.InvalidSuccessorReadiness;
        if (self.receipts.len <= plan.successor.len / 2) return error.IncompleteSuccessorReadiness;
        if (self.receipts.len > plan.successor.len) return error.InvalidSuccessorReadiness;
        var seen: [255]bool = @splat(false);
        for (self.receipts) |*receipt| {
            const index = for (plan.successor, 0..) |member, index| {
                if (receipt.node_id == member.node_id) break index;
            } else return error.InvalidSuccessorReadiness;
            if (seen[index]) return error.InvalidSuccessorReadiness;
            seen[index] = true;
            try receipt.verify(self.ready, plan.successor[index]);
        }
    }
};

fn writeInt(hash: *Hash, comptime T: type, value: T) void {
    var bytes: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &bytes, value, .big);
    hash.update(&bytes);
}

test "QuePaxa successor plan binds published restore scope and preserves ordinary wire" {
    const a = std.testing.allocator;
    const members = [_]Genesis.Member{
        .{ .node_id = 1, .store_id = 1, .root_incarnation = 11, .root_public_key = @splat(1) },
        .{ .node_id = 2, .store_id = 2, .root_incarnation = 12, .root_public_key = @splat(2) },
        .{ .node_id = 3, .store_id = 3, .root_incarnation = 13, .root_public_key = @splat(3) },
        .{ .node_id = 4, .store_id = 4, .root_incarnation = 14, .root_public_key = @splat(4) },
    };
    var plan: Plan = .{
        .metadata_group = group_ids.main_metadata_group_id,
        .metadata_incarnation = @splat('a'),
        .table_id = 42,
        .group = 13,
        .application = 9,
        .predecessor_epoch = 1,
        .predecessor = members[0..3],
        .successor = members[1..],
    };
    const plain = try std.json.Stringify.valueAlloc(a, plan, .{});
    defer a.free(plain);
    for ([_][]const u8{ "fk_reservation", "restore_origin", "split_reservation" }) |field|
        try std.testing.expect(std.mem.indexOf(u8, plain, field) == null);

    plan.restore_origin = .{
        .reservation = .{ .plan_id = @splat(6), .plan_digest = @splat(7) },
        .scope_digest = @splat(5),
        .target = .{ .table_id = 42, .shard_id = 13, .range_id = 1 },
    };
    const wire = try std.json.Stringify.valueAlloc(a, plan, .{});
    defer a.free(wire);
    const parsed = try Plan.decode(a, wire);
    defer parsed.deinit();
    try std.testing.expectEqualDeep(plan, parsed.value);

    const ready = try ReadyCut.init(plan, .{ .index = 12, .hash = @splat(8) });
    var serving: Serving = .{ .plan = plan, .ready = ready };
    try serving.validate();
    const next = serving.genesis();
    try std.testing.expectEqualDeep(plan.restore_origin.?.reservation, next.restore_reservation.?);
    try std.testing.expect(plan.matchesSuccessor(next));
    serving.plan.restore_origin.?.reservation.plan_digest[0] ^= 1;
    try std.testing.expect(!serving.plan.matchesSuccessor(next));
    try std.testing.expectError(error.InvalidSuccessorReadiness, serving.validate());
    serving.plan = plan;
    serving.plan.restore_origin.?.scope_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidSuccessorReadiness, serving.validate());
    plan.restore_origin.?.scope_digest = @as([32]u8, @splat(0));
    try std.testing.expectError(error.InvalidSuccessorPlan, plan.validate());
    plan.restore_origin.?.scope_digest = @as([32]u8, @splat(5));
    plan.fk_reservation = .{ .plan_id = @splat(6), .plan_digest = @splat(7), .child_table_id = 42, .range_id = 1 };
    try std.testing.expectError(error.InvalidSuccessorPlan, plan.validate());
}
