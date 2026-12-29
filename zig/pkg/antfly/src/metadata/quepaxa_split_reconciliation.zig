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

//! Drive admitted QuePaxa splits through authenticated data-shard controls.
const std = @import("std");
const planning = @import("reconciler.zig");
const catalog_http = @import("quepaxa_catalog_http.zig");
const ReadCut = @import("quepaxa_catalog.zig").ReadCut;
const ApiHttpClient = @import("../api/http_client.zig").ApiHttpClient;
const cutover = @import("quepaxa_split_cutover.zig");
const placement = @import("initial_placement.zig");
const topology = @import("topology_protocol.zig");
const transitions = @import("transition_state.zig");
const controller = @import("transition_controller.zig").TransitionController;
const stores = @import("table_manager.zig");
const jobs = @import("job_state.zig");
const PlacementIntent = @import("../raft/reconciler.zig").PlacementIntent;

const Assignment = struct {
    genesis: placement.Genesis,
    source_epoch: ?u64 = null,

    fn readiness(self: Assignment, cut: ReadCut) cutover.Readiness {
        return .{
            .metadata_group = cut.group,
            .metadata_incarnation = cut.incarnation,
            .table_id = self.genesis.table_id,
            .epoch = self.source_epoch orelse 1,
            .node_id = 0,
            .root_incarnation = 0,
            .pq_key_id = @splat(0),
        };
    }
};

const Voter = struct {
    member: placement.Genesis.Member,
    endpoint: []const u8,
};

pub const Reconciler = struct {
    after: u64 = 0,

    pub fn step(self: *Reconciler, group: anytype, work: jobs.WorkToken, client: anytype) !void {
        var arena = std.heap.ArenaAllocator.init(group.peer.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const cut = try group.readWorkCut(work);
        const record = (try group.store.nextActiveSplitTransition(a, cut.group, self.after)) orelse return;
        self.after = record.transition_id;

        const reservation = placement.SplitReservation.fromRecord(record);
        const intents = try group.store.listShardPlacementIntents(a, cut.group, record.source_group_id);
        const source = (try admittedAssignment(a, group.store, cut.group, record.source_group_id, null, intents)) orelse return;
        const table = record.table_contract.table_id;
        if (source.genesis.table_id != table or !placement.supportsHostedVoterCount(source.genesis.members.len)) return;

        // A source can start rebuilding its document namespace after admission.
        // Once finalizing is committed the source may already have cut over.
        if (record.phase != .finalizing and record.phase != .rolling_back and record.rollback_reason == null) {
            const range = (try group.store.getRange(a, cut.group, record.source_group_id)) orelse return;
            const readiness = try group.store.ownerReadiness(a, cut.group, .{
                .table_id = table,
                .split_attempt_epoch = record.attempt_epoch,
                .owners = &.{.{
                    .group_id = record.source_group_id,
                    .shard_id = stores.rangeDocIdentityShardId(range),
                    .range_id = stores.rangeDocIdentityRangeId(range),
                }},
            }, .{});
            switch (readiness.status) {
                .ready => {},
                .topology_changed => return,
                .identity_unavailable => {
                    var rollback = record;
                    rollback.phase = .rolling_back;
                    rollback.rollback_reason = planning.doc_identity_transition_rollback_reason;
                    try group.applyObservedWork(work, cut, .{ .upsert_split_transition = rollback });
                    return;
                },
            }
        }

        const source_voters = try activeVoters(a, group.store, cut.group, source.genesis);
        if (countVoters(source_voters) < majority(source_voters.len)) return;
        const observation = (try observeSource(client, source_voters, record)) orelse return;
        const status = observation.value.status;
        const decision = controller.planSplit(record, observation.value);

        const needs_destination = decision.action == .bootstrap_split_destination or
            decision.action == .catch_up_split_destination or decision.next_phase == .finalizing or
            status.phase == .finalized;
        const destination_voters = if (needs_destination) voters: {
            const destination_intents = try group.store.listShardPlacementIntents(a, cut.group, record.destination_group_id);
            const destination = (try admittedAssignment(a, group.store, cut.group, record.destination_group_id, reservation, destination_intents)) orelse return;
            if (destination.genesis.table_id != table or destination.genesis.members.len != source_voters.len or
                !std.meta.eql(destination.genesis.split_reservation, @as(?placement.SplitReservation, reservation))) return;
            const voters = try activeVoters(a, group.store, cut.group, destination.genesis);
            if (countVoters(voters) < majority(voters.len)) return;
            break :voters voters;
        } else &.{};

        if (decision.next_phase == .finalizing or status.phase == .finalized) {
            var destination = source.readiness(cut);
            destination.epoch = 1;
            if (!try readinessQuorum(group.store, client, source.genesis.group_id, source_voters, source.readiness(cut)) or
                !try readinessQuorum(group.store, client, record.destination_group_id, destination_voters, destination)) return;
            // Enroll before the source can finalize so a surviving metadata
            // quorum can publish even if one voter later becomes unavailable.
            try group.ensureSplitCutoverReady(source.source_epoch, source.genesis.members.len);
            const floor = topology.consensus_proof_version;
            const activation = try group.store.topologyActivation(cut.group);
            if (activation == null or activation.?.version < floor) {
                const bytes = try std.json.Stringify.valueAlloc(a, group.topologyActivation(floor), .{});
                try group.applyObservedWork(work, null, .{ .activate_topology_protocol = bytes });
                return;
            }
        }

        if (status.phase != .finalized) {
            if (record.phase != decision.next_phase and
                (decision.next_phase == .rolling_back or decision.next_phase == .rolled_back or
                    @backingInt(decision.next_phase) > @backingInt(record.phase)))
            {
                var next = record;
                next.phase = decision.next_phase;
                try group.applyObservedWork(work, if (decision.next_phase == .finalizing) cut else null, .{ .upsert_split_transition = next });
                // Data owners admit each action against the committed phase.
                return;
            }
            if (decision.action == .none) return;
            _ = try group.readWorkCut(work);
            _ = client.fetchGroupShardExecute(observation.endpoint, record.source_group_id, decision.action) catch |err| switch (@as(anyerror, err)) {
                error.Canceled, error.Cancelled, error.OutOfMemory => return err,
                else => return,
            };
            return;
        }
        if (record.phase != .finalizing or status.source_delta_sequence != status.dest_delta_sequence)
            return error.InvalidQuePaxaSplitCutover;

        const scope: cutover.Scope = .{
            .metadata_group = cut.group,
            .metadata_incarnation = cut.incarnation,
            .table_id = table,
            .reservation = reservation,
            .destination_group = record.destination_group_id,
            .sequence = status.dest_delta_sequence,
            .source_epoch = source.source_epoch,
        };
        const source_quorum = (try collect(a, group.store, client, source_voters, .{ .scope = scope, .role = .source })) orelse return;
        const destination_quorum = (try collect(a, group.store, client, destination_voters, .{ .scope = scope, .role = .destination })) orelse return;
        const bytes = try std.json.Stringify.valueAlloc(a, cutover.Command{
            .scope = scope,
            .source = source_quorum,
            .destination = destination_quorum,
        }, .{});
        try group.applyObservedWork(work, null, .{ .publish_quepaxa_split = bytes });
    }
};

pub fn admitAutomatic(group: anytype, work: jobs.WorkToken, client: *ApiHttpClient, planner: *planning.Reconciler) !void {
    if (planner.config.disable_shard_alloc or !planner.config.hasRangeWork()) return;
    // Decoder enrollment itself advances the prefix. Store reports can
    // also race the readiness and median probes on every periodic tick.
    // Rebuild the plan from scratch on a proven conflict. Publication
    // still requires the same work token and the newly observed cut.
    for (0..4) |attempt| {
        _ = planRanges(group, work, client, planner, null) catch |err| switch (err) {
            error.PrefixChanged => continue,
            else => return err,
        };
        if (attempt != 0)
            std.log.debug("QuePaxa automatic range scan replanned after catalog changes retries={d}", .{attempt});
        return;
    }
    return error.PrefixChanged;
}

pub const ForcedScan = struct { cut: ReadCut, request_id: u128 };

/// The membership driver calls this at the end of a balanced placement
/// scan. A new range admission or missing voter evidence keeps the operator
/// request live. Only a conclusive scan at that same cut allows removal.
pub fn planRanges(group: anytype, work: jobs.WorkToken, client: *ApiHttpClient, planner: *planning.Reconciler, forced: ?ForcedScan) !bool {
    var cut: ?ReadCut = null;
    var snapshot = try catalog_http.captureWorkSnapshot(group, work, .{}, &cut);
    defer catalog_http.catalogSource(group).freeAdminSnapshot(&snapshot);
    if (forced) |scan| {
        if (!std.meta.eql(scan.cut, cut.?)) return error.PrefixChanged;
        const request = snapshot.reallocation_request orelse return error.PrefixChanged;
        if (request.request_id != scan.request_id) return error.PrefixChanged;
    }

    var manager = stores.TableManager.init(planner.alloc);
    defer manager.deinit();
    for (snapshot.tables) |table| try manager.upsertTable(table);
    for (snapshot.ranges) |range| try manager.upsertRange(range);
    const Lookup = AdmissionLookup(@TypeOf(group.*));
    var lookup = Lookup{ .group = group, .cut = cut.?, .client = client, .tables = snapshot.tables };
    var plan = try planner.computePlan(&manager, &.{}, &.{}, .{
        .topology_guard = .init(group.store, cut.?.group),
        .quepaxa_guard = .{ .ptr = &lookup, .can_merge = Lookup.canMerge, .split_key = Lookup.splitKey },
        .tables = snapshot.tables,
        .ranges = snapshot.ranges,
        .placement_intents = snapshot.placement_intents,
        .stores = snapshot.stores,
        .merged_group_statuses = snapshot.merged_group_statuses,
        .restore_progresses = snapshot.restore_progresses,
        .split_transitions = snapshot.split_transitions,
        .merge_transitions = snapshot.merge_transitions,
        .reallocation_request = if (forced != null) snapshot.reallocation_request else null,
    });
    defer plan.deinit(planner.alloc);
    for (plan.split_admissions) |admission| {
        if (try group.store.tableHasPendingQuePaxaSuccessor(cut.?.group, admission.record.table_contract.table_id)) continue;
        var arena = std.heap.ArenaAllocator.init(planner.alloc);
        defer arena.deinit();
        const source = (try admittedAssignment(arena.allocator(), group.store, cut.?.group, admission.record.source_group_id, null, snapshot.placement_intents)) orelse continue;
        try group.ensureSplitCutoverReady(source.source_epoch, source.genesis.members.len);
        try group.applyObservedWork(work, cut.?, .{ .admit_split_transition = .{
            .expected_source_epoch = admission.expected_source_epoch,
            .record = admission.record,
        } });
        return false;
    }
    try admitAutomaticMerge(group, work, cut.?, plan.merge_upserts, planner);
    return plan.range_reallocation_complete and plan.split_admissions.len == 0 and plan.merge_upserts.len == 0;
}

fn admitAutomaticMerge(
    group: anytype,
    work: jobs.WorkToken,
    cut: ReadCut,
    candidates: []const transitions.MergeTransitionRecord,
    planner: *planning.Reconciler,
) !void {
    for (candidates) |record| {
        if (!group.allow_online_merge_admissions) return;
        if (record.phase != .prepare or record.online != null) continue;
        try group.ensureOnlineMergeReady();
        const table = record.table_contract.table_id;
        if ((try group.store.getTableTransitionFence(cut.group, table)).active() or
            try group.store.tableHasPendingQuePaxaSuccessor(cut.group, table)) continue;

        // A driver can roll back an ineligible donor and release its
        // queued record before the next planner scan.
        try group.applyObservedWork(work, cut, .{ .upsert_merge_transition = record });
        try planner.recordAutomaticMergeAttempt(record);
        return;
    }
}

fn AdmissionLookup(comptime Group: type) type {
    return struct {
        group: *Group,
        cut: ReadCut,
        client: *ApiHttpClient,
        tables: []const stores.TableRecord,

        // A successor can seal the serving configuration before its
        // placement changes. Both transitions publish only at our read
        // cut, so a later reservation also invalidates the proposal.
        fn available(self: *@This(), a: std.mem.Allocator, intents: []const PlacementIntent) !?Assignment {
            const id = intents[0].record.group_id;
            if (try self.group.store.hasPendingQuePaxaSuccessor(self.cut.group, id)) return null;
            const source = (try admittedAssignment(a, self.group.store, self.cut.group, id, null, intents)) orelse return null;
            const count = source.genesis.members.len;
            if (!placement.supportsHostedVoterCount(count) or (count == 5 and !self.group.allow_five_voter_shards)) return null;
            const table = for (self.tables) |table| {
                if (table.table_id == source.genesis.table_id) break table;
            } else return null;
            if (table.desired_replica_count != count) return null;
            return source;
        }

        fn canMerge(raw: *anyopaque, intents: []const PlacementIntent) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!self.group.allow_online_merge_admissions) return false;
            var arena = std.heap.ArenaAllocator.init(self.group.peer.alloc);
            defer arena.deinit();
            const source = (try self.available(arena.allocator(), intents)) orelse return false;
            return !(try self.group.store.getTableTransitionFence(self.cut.group, source.genesis.table_id)).active();
        }

        fn splitKey(raw: *anyopaque, a: std.mem.Allocator, intents: []const PlacementIntent, boundary: ?[]const u8) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            var arena = std.heap.ArenaAllocator.init(self.group.peer.alloc);
            defer arena.deinit();
            const source = (try self.available(arena.allocator(), intents)) orelse return null;
            const group_id = source.genesis.group_id;
            const voters = try activeVoters(arena.allocator(), self.group.store, self.cut.group, source.genesis);
            if (!try readinessQuorum(self.group.store, self.client, group_id, voters, source.readiness(self.cut))) return null;
            if (boundary) |key| return try a.dupe(u8, key);
            for (voters) |candidate| {
                const voter = candidate orelse continue;
                const key = self.client.fetchGroupDbMedianKey(voter.endpoint, group_id) catch |err| switch (@as(anyerror, err)) {
                    error.Canceled, error.Cancelled, error.OutOfMemory => return err,
                    else => continue,
                };
                if (key) |bytes| {
                    defer self.client.alloc.free(bytes);
                    return try a.dupe(u8, bytes);
                }
                return null;
            }
            return null;
        }
    };
}

pub fn admittedAssignment(a: std.mem.Allocator, store: anytype, group: u64, shard: u64, reservation: ?placement.SplitReservation, intents: []const PlacementIntent) !?Assignment {
    for (intents) |intent| {
        const record = intent.record;
        if (record.group_id != shard or record.metadata_version == 0 or record.bootstrap_mode != .quepaxa_genesis) continue;
        var request: placement.AdmissionRequest = .{
            .group_id = shard,
            .node_id = record.local_node_id,
            .store_id = intent.store_id,
            .split = reservation,
        };
        var raw = try store.quepaxaReplicaAdmissionJson(a, group, request);
        // A published restore retains its original bootstrap identity. Only
        // retry a negative source lookup, never a private split destination.
        if (reservation == null and std.mem.eql(u8, raw, "null")) {
            request.restore = true;
            raw = try store.quepaxaReplicaAdmissionJson(a, group, request);
        }
        if (try std.json.parseFromSliceLeaky(?placement.Admission, a, raw, .{})) |admission| {
            if (request.restore and !(admission.restore_owner orelse continue).published) continue;
            if (admission.successor) |successor| {
                if (reservation != null or !admission.genesis.matchesSuccessorPlacement(intent)) continue;
                return .{ .genesis = admission.genesis, .source_epoch = successor.ready.predecessor_epoch + 1 };
            }
            if (admission.genesis.matchesPlacement(intent)) return .{ .genesis = admission.genesis };
        }
    }
    return null;
}

fn activeVoters(arena: std.mem.Allocator, store: anytype, group: u64, genesis: placement.Genesis) ![]const ?Voter {
    const result = try arena.alloc(?Voter, genesis.members.len);
    @memset(result, null);
    for (genesis.members, result) |member, *voter| {
        const header = (try store.readStore(arena, group, member.store_id, false)) orelse continue;
        if (header.store_id == member.store_id and header.node_id == member.node_id and
            header.replica_root_incarnation == member.root_incarnation and
            std.mem.eql(u8, &header.replica_root_public_key, &member.root_public_key) and header.api_url.len != 0)
            voter.* = .{ .member = member, .endpoint = header.api_url };
    }
    return result;
}

fn majority(count: usize) usize {
    return count / 2 + 1;
}

fn countVoters(voters: []const ?Voter) usize {
    var count: usize = 0;
    for (voters) |voter| count += @intFromBool(voter != null);
    return count;
}

fn readinessQuorum(store: anytype, client: anytype, group: u64, voters: []const ?Voter, request: cutover.Readiness) !bool {
    var ready: usize = 0;
    for (voters) |candidate| {
        const voter = candidate orelse continue;
        var probe = request;
        probe.node_id = voter.member.node_id;
        probe.root_incarnation = voter.member.root_incarnation;
        probe.pq_key_id = (try store.consensusMemberPin(request.metadata_group, request.metadata_incarnation, voter.member)) orelse continue;
        if (client.fetchSplitCutoverReadiness(voter.endpoint, group, probe) catch |err| switch (@as(anyerror, err)) {
            error.Canceled, error.Cancelled, error.OutOfMemory => return err,
            else => false,
        }) ready += 1;
        if (ready == majority(voters.len)) return true;
    }
    return false;
}

const SourceObservation = struct {
    endpoint: []const u8,
    value: transitions.SplitObservation,
};

fn observeSource(client: anytype, voters: []const ?Voter, record: transitions.SplitTransitionRecord) !?SourceObservation {
    for (voters) |candidate| {
        const voter = candidate orelse continue;
        const reply = client.fetchGroupShardObserveSplit(voter.endpoint, record.source_group_id, record) catch |err| switch (@as(anyerror, err)) {
            error.Canceled, error.Cancelled, error.OutOfMemory => return err,
            else => continue,
        };
        if (reply.source_local_leader) return .{ .endpoint = voter.endpoint, .value = reply };
    }
    return null;
}

fn collect(a: std.mem.Allocator, store: anytype, client: anytype, voters: []const ?Voter, request: cutover.Request) !?cutover.Quorum {
    const seen = try a.alloc(cutover.Observation, voters.len);
    defer a.free(seen);
    const matching = try a.alloc(cutover.Receipt, majority(voters.len));
    defer a.free(matching);
    const needed = majority(voters.len);
    var count: usize = 0;
    for (voters) |candidate| {
        const voter = candidate orelse continue;
        const reply = client.fetchSplitCutoverReceipt(voter.endpoint, request, .{}) catch |err| switch (@as(anyerror, err)) {
            error.Canceled, error.Cancelled, error.OutOfMemory => return err,
            else => continue,
        };
        reply.receipt.verify(request.scope, request.role, reply.cut, voter.member) catch continue;
        const pin = (try store.consensusMemberPin(request.scope.metadata_group, request.scope.metadata_incarnation, voter.member)) orelse continue;
        if (!std.meta.eql(pin, try reply.receipt.proof.keyId())) continue;
        seen[count] = reply;
        count += 1;
        var matched: usize = 0;
        for (seen[0..count]) |*previous| {
            if (!std.meta.eql(reply.cut, previous.cut)) continue;
            matching[matched] = previous.receipt;
            matched += 1;
            if (matched == needed) return .{ .cut = reply.cut, .receipts = try a.dupe(cutover.Receipt, matching[0..matched]) };
        }
    }
    return null;
}
