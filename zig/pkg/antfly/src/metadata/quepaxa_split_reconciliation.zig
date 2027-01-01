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
const record_reader = @import("antfly-json").records;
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
    const Restore = struct {
        table: []const u8,
        origin: @import("../replication/quepaxa_table_identity.zig").RestoreOrigin,
    };

    genesis: placement.Genesis,
    source_epoch: ?u64 = null,
    restore: ?Restore = null,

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

        const definition = (try group.store.getTable(a, cut.group, table)) orelse return;
        const timeline = definition.statement_timeline != null;
        // A frozen parent can be resolved only by the ordered successor
        // or retirement protocol. Never run legacy finalize/rollback here.
        if (timeline and (record.phase == .cutover_pending or record.phase == .rolling_back)) return;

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
                    if (timeline) return advanceCopy(group, work, cut, record, rollback);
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
        if (timeline) {
            // Even an empty copy passes through both admission stages.
            // Only statement parent recovery can select an exact freeze.
            if (@import("service.zig").statementCopyPhase(.{ .record = record, .execution = controller.describeSplit(record, observation.value) })) |phase| {
                var next = record;
                next.phase = phase;
                return advanceCopy(group, work, cut, record, next);
            }
            if (decision.next_phase == .finalizing or status.phase == .finalized or record.rollback_reason != null) return;
        }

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
            if (!timeline and record.phase != decision.next_phase and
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

fn advanceCopy(group: anytype, work: jobs.WorkToken, cut: ReadCut, prior: transitions.SplitTransitionRecord, next: transitions.SplitTransitionRecord) !void {
    const Owner = @import("quepaxa_catalog_runtime.zig").StatementOwner(@TypeOf(group.*));
    var owner = try Owner.reader(group);
    if (!std.meta.eql(owner.token, work)) return error.NotLeader;
    const Service = @import("service.zig").MetadataHttpService;
    var command = try Service.statementSplitCommand(&owner, prior, prior.phase, next.phase, .{}) orelse return error.InvalidTableTransitionFence;
    command.advance_statement_split.record = next;
    try group.applyObservedWork(work, cut, command);
}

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
        const command = try group.planSplitReservation(arena.allocator(), admission.record, admission.expected_source_epoch, .{});
        try group.applyObservedWork(work, cut.?, command);
        return false;
    }
    try admitAutomaticMerge(group, work, cut.?, snapshot.tables, plan.merge_upserts, planner);
    return plan.range_reallocation_complete and plan.split_admissions.len == 0 and plan.merge_upserts.len == 0;
}

fn admitAutomaticMerge(
    group: anytype,
    work: jobs.WorkToken,
    cut: ReadCut,
    tables: []const stores.TableRecord,
    candidates: []const transitions.MergeTransitionRecord,
    planner: *planning.Reconciler,
) !void {
    for (candidates) |record| {
        if (record.phase != .prepare or record.online != null or record.rollback_reason != null) continue;
        const table = record.table_contract.table_id;
        const definition = for (tables) |candidate| {
            if (candidate.table_id == table) break candidate;
        } else continue;
        if (definition.awaitingStatementTimeline()) continue;
        if (definition.statement_timeline != null) {
            try group.ensureMountedSuccessorActivation(.{});
        } else {
            if (!group.allow_online_merge_admissions) continue;
            try group.ensureOnlineMergeReady();
        }
        if ((try group.store.getTableTransitionFence(cut.group, table)).active() or
            try group.store.tableHasPendingQuePaxaSuccessor(cut.group, table)) continue;

        // A driver can roll back an ineligible donor and release its
        // queued record before the next planner scan.
        try group.applyObservedWork(work, cut, .{ .upsert_merge_transition = record });
        if (definition.statement_timeline != null) {
            const stored = try group.store.getMergeTransition(planner.alloc, cut.group, record.transition_id) orelse return;
            defer stores.freeMergeTransitionRecord(planner.alloc, stored);
            if (!stored.table_contract.eql(record.table_contract) or stored.online != null or
                stored.donor_group_id != record.donor_group_id or stored.receiver_group_id != record.receiver_group_id or
                stored.allow_doc_identity_reassignment != record.allow_doc_identity_reassignment) return;
        }
        try planner.recordAutomaticMergeAttempt(record);
        return;
    }
}

// A successor can seal the serving configuration before its placement
// changes. A later reservation also invalidates the observed proposal.
fn available(a: std.mem.Allocator, group: anytype, cut: ReadCut, tables: []const stores.TableRecord, id: u64, intents: []const PlacementIntent) !?struct { source: Assignment, table: *const stores.TableRecord } {
    if (try group.store.hasPendingQuePaxaSuccessor(cut.group, id)) return null;
    const source = try admittedAssignment(a, group.store, cut.group, id, null, intents) orelse return null;
    const count = source.genesis.members.len;
    if (!placement.supportsHostedVoterCount(count) or (count == placement.max_hosted_voters and !group.allow_five_voter_shards)) return null;
    for (tables) |*table| {
        if (table.table_id == source.genesis.table_id and table.desired_replica_count == count)
            return .{ .source = source, .table = table };
    }
    return null;
}

pub fn canMergeSource(group: anytype, cut: ReadCut, tables: []const stores.TableRecord, id: u64, intents: []const PlacementIntent) !bool {
    var arena = std.heap.ArenaAllocator.init(group.peer.alloc);
    defer arena.deinit();
    const admitted = try available(arena.allocator(), group, cut, tables, id, intents) orelse return false;
    const table = admitted.table;
    if (table.awaitingStatementTimeline() or (try group.store.getTableTransitionFence(cut.group, table.table_id)).active()) return false;
    if (table.statement_timeline == null) return group.allow_online_merge_admissions;
    return group.store.consensusQuorumEnrolled(cut.group, cut.incarnation, admitted.source.genesis.members);
}

fn AdmissionLookup(comptime Group: type) type {
    return struct {
        group: *Group,
        cut: ReadCut,
        client: *ApiHttpClient,
        tables: []const stores.TableRecord,

        fn canMerge(raw: *anyopaque, intents: []const PlacementIntent) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return canMergeSource(self.group, self.cut, self.tables, intents[0].record.group_id, intents);
        }

        fn splitKey(raw: *anyopaque, a: std.mem.Allocator, intents: []const PlacementIntent, boundary: ?[]const u8) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            var arena = std.heap.ArenaAllocator.init(self.group.peer.alloc);
            defer arena.deinit();
            const admitted = try available(arena.allocator(), self.group, self.cut, self.tables, intents[0].record.group_id, intents) orelse return null;
            const source = admitted.source;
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
        if (try record_reader.parseFromSliceLeaky(?placement.Admission, a, raw, .{})) |admission| {
            var current: Assignment = .{ .genesis = admission.genesis };
            if (request.restore) {
                const owner = admission.restore_owner orelse continue;
                if (!owner.published) continue;
                const origin = try @import("../replication/quepaxa_table_identity.zig").RestoreOrigin.fromScope(owner.scope);
                if (!std.meta.eql(origin.reservation, admission.genesis.restore_reservation orelse continue)) continue;
                if (admission.successor) |next| if (!std.meta.eql(origin, next.plan.restore_origin orelse continue)) continue;
                current.restore = .{ .table = owner.table_name, .origin = origin };
            }
            if (admission.successor) |successor| {
                if (reservation != null or !admission.genesis.matchesSuccessorPlacement(intent)) continue;
                current.source_epoch = successor.ready.predecessor_epoch + 1;
                return current;
            }
            if (admission.genesis.matchesPlacement(intent)) return current;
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

const operation = @import("antfly_local_sources").api_operation;

/// Get the current serving assignment, including a successor roster or
/// the original reservation of a source that was itself split off earlier.
/// A changed config requires fresh metadata, never a quorum over a subset.
fn statementVoters(a: std.mem.Allocator, store: anytype, table: []const u8, mounted: cutover.Mounted, role: cutover.Role, context: operation.RequestContext) !?[]const ?Voter {
    const identity = @import("../replication/quepaxa_table_identity.zig");
    const Config = @import("storage/statement_activation.zig").QuePaxaConfig;
    const request = mounted.request(role);
    try request.validate();
    try context.ensureActive();
    const scope = request.scope;
    const group = scope.metadata_group;
    const shard = request.group();
    const hidden = if (role == .destination) scope.reservation else null;
    const intents = try store.listShardPlacementIntents(a, group, shard);
    if (intents.len > placement.max_hosted_voters) return null;
    const current = (try admittedAssignment(a, store, group, shard, hidden, intents)) orelse return null;
    const genesis = current.genesis;
    const epoch = current.source_epoch orelse 1;
    if (genesis.group_id != shard or genesis.table_id != scope.table_id or
        !placement.supportsHostedVoterCount(genesis.members.len) or
        genesis.fk_reservation != null or
        epoch != scope.epochFor(role) or (hidden != null and !std.meta.eql(hidden, genesis.split_reservation))) return null;
    try genesis.validate();
    const application = if (genesis.restore_reservation != null) blk: {
        const restored = current.restore orelse return null;
        if (hidden != null or !std.mem.eql(u8, restored.table, table)) return null;
        try restored.origin.validateFor(scope.table_id, shard);
        break :blk try restored.origin.applicationId(group, scope.metadata_incarnation, scope.table_id, table);
    } else if (genesis.split_reservation) |proof|
        try identity.splitDestination(group, scope.metadata_incarnation, scope.table_id, table, proof, shard)
    else
        try identity.routed(group, scope.metadata_incarnation, scope.table_id, table);
    var nodes: [placement.max_hosted_voters]u64 = undefined;
    for (genesis.members, 0..) |member, i| nodes[i] = member.node_id;
    const actual = try Config.init(epoch, application, nodes[0..genesis.members.len]);
    const expected = if (role == .source) mounted.source_config else mounted.destination_config;
    if (!std.meta.eql(actual, expected)) return null;

    try context.ensureActive();
    const voters = try activeVoters(a, store, group, genesis);
    const selected = try a.alloc(?Voter, voters.len);
    @memset(selected, null);
    for (intents) |intent| {
        const matches = if (current.source_epoch != null) genesis.matchesSuccessorPlacement(intent) else genesis.matchesPlacement(intent);
        if (!matches) continue;
        const i: usize = @intCast(intent.record.replica_id - 1);
        selected[i] = voters[i];
    }
    if (countVoters(selected) < majority(selected.len)) return null;
    return selected;
}

/// One deadline bounds both role quorums. Return only the ordinary cutover
/// command, owned by the caller. Replicated apply revalidates enrollment and
/// both exact prefixes with the installed owners in the same transaction.
pub fn collectStatementCutover(a: std.mem.Allocator, store: anytype, client: anytype, mounted: cutover.Mounted, request: operation.RequestContext) !?[]const u8 {
    const context = try request.platformDeadline();
    if (context.deadline_ns == null) return error.InvalidTableTransitionFence;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const temp = arena.allocator();
    const scope = mounted.scope;
    const table = (try store.getTable(temp, scope.metadata_group, scope.table_id)) orelse return null;
    if (table.table_id != scope.table_id) return null;
    const left = (try statementVoters(temp, store, table.name, mounted, .source, context)) orelse return null;
    const right = (try statementVoters(temp, store, table.name, mounted, .destination, context)) orelse return null;
    if (left.len != right.len) return null;
    const command: cutover.Command = .{
        .scope = scope,
        .source = (try collectWithContext(temp, store, client, left, mounted.request(.source), context, countVoters(right))) orelse return null,
        .destination = (try collectWithContext(temp, store, client, right, mounted.request(.destination), context, 0)) orelse return null,
    };
    try context.ensureActive();
    try mounted.validate(command);
    const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
    errdefer a.free(bytes);
    if (bytes.len > cutover.max_bytes) return error.InvalidQuePaxaSplitCutover;
    try context.ensureActive();
    return bytes;
}

fn collect(a: std.mem.Allocator, store: anytype, client: anytype, voters: []const ?Voter, request: cutover.Request) !?cutover.Quorum {
    return collectWithContext(a, store, client, voters, request, .{}, 0);
}

// A stalled first voter must leave time for its peers and the other role.
// Recompute from the shared deadline so fast probes return their unused time.
fn receiptDeadline(now: u64, deadline: u64, probes: usize) !u64 {
    if (now >= deadline) return error.DeadlineExceeded;
    return now + (deadline - now) / @as(u64, @intCast(probes));
}

fn collectWithContext(a: std.mem.Allocator, store: anytype, client: anytype, voters: []const ?Voter, request: cutover.Request, context: operation.RequestContext, later_probes: usize) !?cutover.Quorum {
    const seen = try a.alloc(cutover.Observation, voters.len);
    defer a.free(seen);
    const matching = try a.alloc(cutover.Receipt, majority(voters.len));
    defer a.free(matching);
    const needed = majority(voters.len);
    var count: usize = 0;
    for (voters, 0..) |candidate, i| {
        const voter = candidate orelse continue;
        try context.ensureActive();
        var attempt = context;
        if (context.deadline_ns) |deadline| {
            const remaining = countVoters(voters[i..]) + later_probes;
            attempt.deadline_ns = try receiptDeadline(@import("antfly_platform").time.monotonicNs(), deadline, remaining);
        }
        const reply = client.fetchSplitCutoverReceipt(voter.endpoint, request, attempt) catch |err| {
            try context.ensureActive();
            switch (@as(anyerror, err)) {
                error.Canceled, error.Cancelled, error.OutOfMemory => return err,
                else => continue,
            }
        };
        try context.ensureActive();
        if (request.expected_cut) |expected| {
            if (!std.meta.eql(expected, reply.cut)) continue;
        }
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

test "metadata raft apply store statement frontier collects both enrolled QuePaxa quorums at the exact installed cuts" {
    const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
    const identity = @import("../replication/quepaxa_table_identity.zig");
    const Config = @import("storage/statement_activation.zig").QuePaxaConfig;
    const Fixture = struct {
        const nodes = [_]u64{ 1, 2, 3 };
        const origin: placement.SplitReservation = .{ .source_group_id = 16, .transition_id = 4, .attempt_epoch = 1 };
        members: [3]placement.Genesis.Member = undefined,
        keys: [3]signing.State = undefined,
        pq: [3]signing.PqIdentity = undefined,
        shifted: bool = false,
        withdrawn: bool = false,
        pending_successor: bool = false,
        transition_active: bool = false,
        restored: ?placement.RestoreOwner = null,
        timeout_first: bool = false,
        bounded_timeouts: usize = 0,
        calls: usize = 0,

        pub fn hasPendingQuePaxaSuccessor(self: *@This(), _: u64, _: u64) !bool {
            return self.pending_successor;
        }

        pub fn getTableTransitionFence(self: *@This(), _: u64, _: u64) !@import("storage/raft_apply_contract.zig").TableTransitionFence {
            return .{ .active_count = @intFromBool(self.transition_active) };
        }

        pub fn consensusQuorumEnrolled(self: *@This(), _: u64, _: [32]u8, members: []const placement.Genesis.Member) !bool {
            try std.testing.expectEqualDeep(@as([]const placement.Genesis.Member, &self.members), members);
            return !self.withdrawn;
        }

        pub fn getTable(_: *@This(), _: std.mem.Allocator, _: u64, table: u64) !?stores.TableRecord {
            return .{ .table_id = table, .name = "rows" };
        }

        pub fn listShardPlacementIntents(self: *@This(), alloc: std.mem.Allocator, _: u64, shard: u64) ![]PlacementIntent {
            const intents = try alloc.alloc(PlacementIntent, nodes.len);
            for (intents, self.members) |*intent, member| intent.* = .{
                .store_id = member.store_id,
                .record = .{ .group_id = shard, .local_node_id = member.node_id, .replica_id = member.node_id, .metadata_version = 1, .bootstrap_mode = .quepaxa_genesis },
                .peer_node_ids = &nodes,
            };
            return intents;
        }

        pub fn quepaxaReplicaAdmissionJson(self: *@This(), alloc: std.mem.Allocator, group: u64, req: placement.AdmissionRequest) ![]u8 {
            const intents = try self.listShardPlacementIntents(alloc, group, req.group_id);
            if (req.group_id == 17) if (self.restored) |owner| {
                if (!req.restore) return alloc.dupe(u8, "null");
                return std.json.Stringify.valueAlloc(alloc, placement.Admission{
                    .genesis = .{ .table_id = 9, .group_id = 17, .members = &self.members, .restore_reservation = .{ .plan_id = owner.scope.plan_id, .plan_digest = owner.scope.plan_digest } },
                    .intent = intents[@intCast(req.node_id - 1)],
                    .restore_owner = owner,
                }, .{});
            };
            const proof = if (req.group_id == 17) origin else req.split orelse return error.InvalidInitialPlacement;
            return std.json.Stringify.valueAlloc(alloc, placement.Admission{
                .genesis = .{ .table_id = 9, .group_id = req.group_id, .members = &self.members, .split_reservation = proof },
                .intent = intents[@intCast(req.node_id - 1)],
            }, .{});
        }

        pub fn readStore(self: *@This(), _: std.mem.Allocator, _: u64, store: u64, _: bool) !?stores.StoreRecord {
            const member = self.members[@intCast(store - 101)];
            if (member.node_id == 3 and !self.timeout_first) return null;
            return .{
                .store_id = member.store_id,
                .node_id = member.node_id,
                .replica_root_incarnation = member.root_incarnation,
                .replica_root_public_key = member.root_public_key,
                .api_url = if (member.node_id == 1) "first" else if (member.node_id == 2) "second" else "third",
            };
        }

        pub fn consensusMemberPin(self: *@This(), _: u64, _: [32]u8, member: placement.Genesis.Member) !?[32]u8 {
            if (self.withdrawn and member.node_id == 2) return null;
            return self.pq[@intCast(member.node_id - 1)].key_id;
        }

        pub fn fetchSplitCutoverReceipt(self: *@This(), endpoint: []const u8, req: cutover.Request, context: operation.RequestContext) !cutover.Observation {
            if (context.deadline_ns == null or req.statement_decision == null) return error.InvalidQuePaxaSplitCutover;
            self.calls += 1;
            const i: usize = if (std.mem.eql(u8, endpoint, "first")) 0 else if (std.mem.eql(u8, endpoint, "second")) 1 else 2;
            if (self.timeout_first and i == 0) {
                if (context.deadline_ns.? < std.math.maxInt(u64)) self.bounded_timeouts += 1;
                return error.TimedOut;
            }
            var cut = req.expected_cut orelse return error.InvalidQuePaxaSplitCutover;
            if (self.shifted) cut.index += 1;
            return .{ .cut = cut, .receipt = try cutover.Receipt.sign(req.scope, req.role, cut, self.members[i], self.keys[i], &self.pq[i]) };
        }
    };
    const a = std.testing.allocator;
    var fixture: Fixture = .{};
    for (Fixture.nodes, 0..) |node, i| {
        const seed: [32]u8 = @splat(@intCast(node));
        const key = (try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed)).public_key.toBytes();
        const public = (try signing.MLDSA87.KeyPair.generateDeterministic(seed)).public_key.toBytes();
        fixture.members[i] = .{ .node_id = node, .store_id = 100 + node, .root_incarnation = node, .root_public_key = key };
        fixture.keys[i] = .{ .root_incarnation = node, .seed = seed, .public_key = key };
        fixture.pq[i] = .{ .root_incarnation = node, .seed = seed, .key_id = signing.pqKeyId(&public) };
    }
    const reservation: placement.SplitReservation = .{ .source_group_id = 17, .transition_id = 5, .attempt_epoch = 1 };
    const incarnation: [32]u8 = @splat('7');
    {
        // A published split child can merge with the legacy online
        // driver disabled. Both admission paths still require its quorum.
        var group = .{
            .peer = .{ .alloc = std.testing.allocator },
            .store = &fixture,
            .allow_five_voter_shards = false,
            .allow_online_merge_admissions = false,
        };
        const cut = ReadCut{ .group = 1, .index = 4, .incarnation = incarnation, .prefix = @splat(2) };
        const intents = try fixture.listShardPlacementIntents(a, 1, 17);
        defer a.free(intents);
        var table: stores.TableRecord = .{ .table_id = 9, .name = "rows", .desired_replica_count = 3 };
        try std.testing.expect(!try canMergeSource(&group, cut, &.{table}, 17, intents));
        table.requires_statement_timeline = true;
        try std.testing.expect(!try canMergeSource(&group, cut, &.{table}, 17, intents));
        table.statement_timeline = .{ .activation_epoch = 3, .lineage = @splat(1) };
        try std.testing.expect(try canMergeSource(&group, cut, &.{table}, 17, intents));
        fixture.pending_successor = true;
        try std.testing.expect(!try canMergeSource(&group, cut, &.{table}, 17, intents));
        fixture.pending_successor = false;
        fixture.transition_active = true;
        try std.testing.expect(!try canMergeSource(&group, cut, &.{table}, 17, intents));
        fixture.transition_active = false;
        fixture.withdrawn = true;
        try std.testing.expect(!try canMergeSource(&group, cut, &.{table}, 17, intents));
        fixture.withdrawn = false;
    }
    const mounted: cutover.Mounted = .{
        .scope = .{ .metadata_group = 1, .metadata_incarnation = incarnation, .table_id = 9, .reservation = reservation, .destination_group = 18, .sequence = 43 },
        .decision = @splat(8),
        .source = .{ .index = 11, .digest = @splat(14) },
        .destination = .{ .index = 4, .digest = @splat(15) },
        .source_config = try Config.init(1, try identity.splitDestination(1, incarnation, 9, "rows", Fixture.origin, 17), &Fixture.nodes),
        .destination_config = try Config.init(1, try identity.splitDestination(1, incarnation, 9, "rows", reservation, 18), &Fixture.nodes),
    };
    const context: operation.RequestContext = .{ .deadline_ns = std.math.maxInt(u64) };
    try std.testing.expectError(error.InvalidTableTransitionFence, collectStatementCutover(a, &fixture, &fixture, mounted, .{}));
    var stale = mounted;
    stale.destination_config.roster[0] ^= 1;
    try std.testing.expect(try collectStatementCutover(a, &fixture, &fixture, stale, context) == null);
    try std.testing.expectEqual(0, fixture.calls);
    fixture.shifted = true;
    try std.testing.expect(try collectStatementCutover(a, &fixture, &fixture, mounted, context) == null);
    try std.testing.expectEqual(2, fixture.calls);
    fixture.shifted = false;
    fixture.withdrawn = true;
    try std.testing.expect(try collectStatementCutover(a, &fixture, &fixture, mounted, context) == null);
    fixture.withdrawn = false;
    const bytes = (try collectStatementCutover(a, &fixture, &fixture, mounted, context)).?;
    defer a.free(bytes);
    const parsed = try cutover.Command.decode(a, bytes);
    defer parsed.deinit();
    try mounted.validate(parsed.value);
    try std.testing.expectEqual(3, parsed.value.voterCount());
    for ([_]cutover.Role{ .source, .destination }) |role| {
        const quorum = if (role == .source) parsed.value.source else parsed.value.destination;
        for (quorum.receipts, fixture.members[0..2]) |*receipt, member| {
            try receipt.verify(mounted.scope, role, quorum.cut, member);
        }
    }

    // The first enrolled voter times out on each side. Both quorums can
    // still be collected from voters 2 and 3 within the original request.
    fixture.calls = 0;
    fixture.timeout_first = true;
    const recovered = (try collectStatementCutover(a, &fixture, &fixture, mounted, context)).?;
    defer a.free(recovered);
    try std.testing.expectEqual(6, fixture.calls);
    try std.testing.expectEqual(2, fixture.bounded_timeouts);
    const accepted = try cutover.Command.decode(a, recovered);
    defer accepted.deinit();
    try mounted.validate(accepted.value);
    for ([_]cutover.Role{ .source, .destination }) |role| {
        const quorum = if (role == .source) accepted.value.source else accepted.value.destination;
        for (quorum.receipts, fixture.members[1..]) |*receipt, member| {
            try receipt.verify(mounted.scope, role, quorum.cut, member);
        }
    }

    // A staged restore cannot sign as a source before publication. Once
    // public it must still reproduce the application in the installed cut.
    fixture.timeout_first = false;
    fixture.calls = 0;
    fixture.restored = .{
        .table_name = "rows",
        .published = false,
        .scope = .{
            .plan_id = @splat(1),
            .plan_digest = @splat(2),
            .source_artifact_digest = @splat(3),
            .source_descriptor_digest = @splat(4),
            .source_namespace = .{ .table_id = 8, .shard_id = 15, .range_id = 15 },
            .target_namespace = .{ .table_id = 9, .shard_id = 17, .range_id = 17 },
            .target_schema_digest = @splat(5),
        },
    };
    const restored = try identity.RestoreOrigin.fromScope(fixture.restored.?.scope);
    var restored_mount = mounted;
    restored_mount.source_config = try Config.init(1, try restored.applicationId(1, incarnation, 9, "rows"), &Fixture.nodes);
    try std.testing.expect(try collectStatementCutover(a, &fixture, &fixture, restored_mount, context) == null);
    fixture.restored.?.published = true;
    try std.testing.expect(try collectStatementCutover(a, &fixture, &fixture, mounted, context) == null);
    try std.testing.expectEqual(0, fixture.calls);
    const restored_bytes = (try collectStatementCutover(a, &fixture, &fixture, restored_mount, context)).?;
    defer a.free(restored_bytes);
    const restored_command = try cutover.Command.decode(a, restored_bytes);
    defer restored_command.deinit();
    try restored_mount.validate(restored_command.value);
}

test "metadata raft apply store statement frontier budgets cutover probes within one deadline" {
    try std.testing.expectEqual(@as(u64, 1100), try receiptDeadline(1000, 1600, 6));
    try std.testing.expectEqual(@as(u64, 1200), try receiptDeadline(1100, 1600, 5));
    try std.testing.expectEqual(@as(u64, 1300), try receiptDeadline(1150, 1600, 3));
    try std.testing.expectEqual(@as(u64, 1600), try receiptDeadline(1300, 1600, 1));
    try std.testing.expectError(error.DeadlineExceeded, receiptDeadline(1600, 1600, 1));
}
