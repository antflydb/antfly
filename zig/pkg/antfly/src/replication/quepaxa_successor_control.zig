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

//! Body-bound internal data-server controls for a reserved QuePaxa replacement.
const std = @import("std");
const local = @import("antfly_local_sources");
const operation = local.api_operation;
const successor = @import("../metadata/quepaxa_successor_plan.zig");

pub const max_request_bytes = 8192;
pub const suffix = "/quepaxa-successor";
pub const LearnerCheckpoint = struct { index: u64 };

/// A fresh destination can check its decoder and load its enrolled signing
/// keys before it has a shard. This response cannot authorize activation.
pub const Destination = struct {
    member: @import("../metadata/initial_placement.zig").Genesis.Member,
    plan_digest: [32]u8,
    decoder_version: u16,
};

pub const DestinationProbe = struct {
    ptr: *anyopaque,
    observe: *const fn (*anyopaque, @FieldType(Destination, "member")) anyerror!?Destination,
};

pub const Command = struct {
    group: u64,
    table: []const u8,
    predecessor_epoch: u64,
    plan_digest: [32]u8,
    action: union(enum) {
        check_destination: struct { node_id: u64 },
        prepare_protected_compaction: void,
        seal: void,
        stage: struct { donor_node: u64, cut: successor.ReadyCut.Cut, compacted_history: bool = false },
        prepare_learner: void,
        copy_learner: struct { donor_node: u64, index: u64 },
    },

    pub fn validate(self: Command, group: u64, table: []const u8) !void {
        if (!local.common_group_ids.isDataGroupId(group) or self.group != group or
            table.len == 0 or !std.mem.eql(u8, self.table, table) or self.predecessor_epoch == 0 or
            self.predecessor_epoch == std.math.maxInt(u64) or
            std.mem.allEqual(u8, &self.plan_digest, 0)) return error.InvalidSuccessorControl;
        switch (self.action) {
            .check_destination => |target| if (target.node_id == 0) return error.InvalidSuccessorControl,
            .seal, .prepare_learner, .prepare_protected_compaction => {},
            .copy_learner => |copy| if (copy.donor_node == 0 or copy.index == 0) return error.InvalidSuccessorControl,
            .stage => |stage| if (stage.donor_node == 0 or stage.cut.index == 0 or
                std.mem.allEqual(u8, &stage.cut.hash, 0)) return error.InvalidSuccessorControl,
        }
    }
};

// Runtime and HTTP handler can be compiled in separate Zig modules.
pub const Result = union(enum) {
    success: []u8,
    failure: struct { status: u16, message: []const u8 },

    pub fn fromError(group: u64, err: anyerror) Result {
        const status: u16 = switch (err) {
            error.InvalidSuccessorControl, error.InvalidSuccessorPlan, error.InvalidSuccessorReadiness => 400,
            error.WrongReplicaPlacement, error.WrongReplicaRoot, error.WrongSuccessor, error.WrongPredecessorHistory, error.ParentNotSealed, error.ConfigurationSealed, error.ReplicaManifestMismatch, error.ConflictingSuccessorReadiness, error.SuccessorAlreadyActive, error.StoreRootEnrollmentChanged => 409,
            error.NotFound, error.SuccessorPlanNotApplied => 404,
            error.HandoffUnavailable, error.HandoffCompactedHistoryUnsupported, error.HandoffSnapshotUnsupported, error.ApplicationSnapshotUnavailable, error.ApplicationSnapshotRecoveryRequired, error.TableNotMounted, error.ReplicaNotServing, error.ApplyBudgetExhausted, error.IncompleteHandoff, error.MetadataSnapshotUnavailable, error.TransitionDestinationProvisioningBusy, error.ProposalBudgetExhausted, error.SuccessorPlanQuorumUnavailable, error.RaftApplyWriterUnavailable, error.StorageBusy, error.UnsupportedOperation => 503,
            error.Canceled, error.Cancelled => 408,
            error.DeadlineExceeded, error.Timeout => 504,
            error.TableTopologyProtocolUpgradeRequired, error.ApplicationDecoderUnavailable => 426,
            else => {
                std.log.err("QuePaxa successor control failed for group {d} with {s}", .{ group, @errorName(err) });
                return .{ .failure = .{ .status = 500, .message = "successor control failed" } };
            },
        };
        return .{ .failure = .{ .status = status, .message = @errorName(err) } };
    }
};

pub const Port = struct {
    ptr: *anyopaque,
    execute: *const fn (*anyopaque, std.mem.Allocator, Command, operation.RequestContext) Result,
};
