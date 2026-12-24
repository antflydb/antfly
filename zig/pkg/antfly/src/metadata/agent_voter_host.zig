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

//! Co-located agent voters use the metadata host's existing peer listener.
//! The server borrows both capabilities until its workers and listener drain.
const std = @import("std");
const jobs = @import("quepaxa_jobs.zig");
const placement = @import("agent_placement.zig");
const incarnation = @import("antfly_local_sources").metadata_incarnation;
const replica = @import("quepaxa_replica_host.zig");

pub const Profile = struct {
    group: u64,
    incarnation: incarnation.MetadataClusterIncarnation,
    mode: placement.Mode = .recover,
    /// Set only on a designated worker. The expected generation fences a
    /// delayed restart after a later handoff, including a return to this ID.
    claim_from_generation: ?u64 = null,
    /// Rebuild a missing job projection from a paired backup and the voter's
    /// retained WAL before accepting peer or worker requests.
    recover_job_projection_from_backup: ?[]const u8 = null,
    /// Recover both projections from one authenticated package and the
    /// retained Raft and QuePaxa WALs before mounting either group.
    recover_paired_projections_from_backup: ?[]const u8 = null,
};

const AgentProfile = Profile;
const Application = struct {
    pub const Profile = AgentProfile;
    pub const Voter = jobs.Voter;
    pub const id = jobs.bound_application_id;
    pub const invalid_profile = error.InvalidAgentPlacement;
    pub const activate = activateAgent;
    pub const restoreProjection = restoreAgentProjection;
    pub const RecoveryTarget = @import("agent_backup.zig").CatalogRecoveryTarget;
};

pub fn Host(comptime voters: usize) type {
    return replica.Host(voters, Application);
}

fn restoreAgentProjection(self: anytype, key: [32]u8, target: ?Application.RecoveryTarget) !void {
    const job_path = self.profile.recover_job_projection_from_backup;
    const paired_path = self.profile.recover_paired_projections_from_backup;
    if ((paired_path != null) != (target != null) or (paired_path != null and job_path != null)) return error.InvalidAgentBackupRecovery;
    const path = paired_path orelse job_path orelse return;
    if (self.profile.mode != .recover or self.genesis.pending) return error.InvalidAgentBackupRecovery;
    try jobs.restoreProjection(self.a, self.genesis.io, &self.log, &self.store, path, key, target);
}

/// Idempotent on restart. Only a source leader provisions, and the
/// optional worker claim follows verification of both durable grants.
fn activateAgent(self: anytype, source: anytype) !void {
    if (source.confirmedAgentGroup()) |_| {} else |err| switch (err) {
        error.MissingAgentPlacement => {
            if (self.profile.mode == .recover or source.localMetadataLeadershipTerm() == null) return error.MissingAgentPlacement;
            try self.voter.jobs.provisionSource(try source.requestedAgentPlacement());
            try source.reserveAgentPlacement();
        },
        else => return err,
    }
    if (self.profile.claim_from_generation) |previous| {
        const owner = try self.voter.jobs.claim(previous);
        std.log.info("agent worker assigned group={d} node={d} generation={d}", .{ self.profile.group, owner.node, owner.generation });
    }
}
