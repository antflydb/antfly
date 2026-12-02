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

//! Bounded relation catalog progression for the single durable metadata owner.
//! Publication uses the same source CAS, local proof and capability activation
//! as replicated metadata, without manufacturing Raft terms or apply receipts.
const std = @import("std");
const worker = @import("relation_reconciliation_worker.zig");
const control = @import("relation_reconciliation_command.zig");
const protocol = @import("topology_protocol.zig");
const r = @import("antfly_local_sources").system_catalog_relation_reconciliation;
const incarnation = @import("antfly_local_sources").metadata_incarnation;

pub const Mode = enum { background, startup };
pub const Outcome = enum { applied, scanning, idle, published };

pub fn startupPublicationReady(work: r.Work) bool {
    const epoch = work.epoch orelse return false;
    const published = work.published_epoch orelse return false;
    return work.root != null and published.eql(epoch) and work.published_coverage == .constraint_names;
}

pub const Coordinator = struct {
    next_round_at_ns: u64 = 0,
    prefer_gc: bool = false,

    /// Caller serializes this lane with catalog mutations and excludes HA
    /// owners. One durable intent at most per round; scans are bounded by the
    /// storage owner and every apply rechecks the observed source/root cut.
    pub fn step(self: *Coordinator, store: anytype, alloc: std.mem.Allocator, group: u64, identity: incarnation.MetadataClusterIncarnation, node_id: u64, now_ns: u64, mode: Mode) !Outcome {
        if (mode == .background) {
            if (now_ns < self.next_round_at_ns) return .idle;
            self.next_round_at_ns = now_ns +| worker.round_interval_ns;
        }
        try store.expireRelationPublicationProofs(now_ns);
        const activation: protocol.Activation = .{
            // Standalone has one binary and one metadata/data membership.
            // Advertise its current decoder cohort, not the original relation
            // mutation floor: later view, role-default and sequence records
            // must not rely on a synthetic test-only activation. Feature
            // readiness, publication/owner ACKs and SQL ingress capabilities
            // remain separate gates. HA is excluded by the caller.
            .version = protocol.current_version,
            .incarnation = identity,
            .member_count = 1,
            .membership_fingerprint = @import("reallocation_request.zig").membershipFingerprint(&.{node_id}),
        };
        const admitted = try store.topologyActivation(group);
        if (admitted == null or !admitted.?.satisfies(activation)) {
            const bytes = try std.json.Stringify.valueAlloc(alloc, activation, .{});
            defer alloc.free(bytes);
            try store.applyStandaloneCommand(group, .{ .activate_topology_protocol = bytes });
            return .applied;
        }
        const work = try store.relationReconciliationWork(group);
        if (mode == .startup) {
            if (startupPublicationReady(work)) return .published;
            if (work.epoch) |epoch| {
                if (work.current) |state| if (state.epoch.eql(epoch)) switch (state.failure) {
                    .none => {},
                    .name_conflict => return error.CatalogAlreadyExists,
                    .source_limit => return error.CatalogCommandTooLarge,
                };
            }
        }
        const command: control.Command = blk: {
            // Share the replicated worker's generation-building migration.
            // A relation-only seal is not proof of constraint-name coverage.
            var occupancy = activation;
            occupancy.version = protocol.constraint_occupancy_version;
            if (try worker.coverageMigration(work, group, occupancy)) |migration| {
                try store.cancelRelationPublicationProof(group);
                break :blk migration;
            }
            if (!(self.prefer_gc and work.garbage != null)) {
                if (work.current) |state| {
                    if (state.epoch.eql(work.epoch.?) and state.phase == .ready and state.failure == .none and
                        (work.root == null or !work.root.?.eql(r.Generation.of(&state))))
                    {
                        const proof = (try store.stepRelationPublicationProof(state, now_ns)) orelse return .scanning;
                        var publication_activation = activation;
                        publication_activation.version = control.publicationVersion(proof.state.coverage);
                        break :blk .{ .publish = .{ .state = proof.state, .prior = proof.root, .activation = publication_activation } };
                    }
                }
            }
            try store.cancelRelationPublicationProof(group);
            break :blk (try worker.nextIntent(work, group, self.prefer_gc)) orelse return .idle;
        };
        const bytes = try command.encodeAlloc(alloc);
        defer alloc.free(bytes);
        try store.applyStandaloneCommand(group, .{ .apply_relation_reconciliation = bytes });
        self.prefer_gc = command != .garbage;
        return .applied;
    }
};
