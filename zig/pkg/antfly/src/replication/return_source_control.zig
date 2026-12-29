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

//! Bounded authenticated control for a mounted native QuePaxa return source.
const std = @import("std");
const handoff = @import("handoff.zig");
const export_source = @import("return_export.zig");
const operation = @import("antfly_local_sources").api_operation;

pub const max_request_bytes = 2 * 1024 * 1024;
pub const max_snapshot_bytes = @import("return_image.zig").max_source_snapshot_bytes;
const max_entries = handoff.max_protected_receipts;

pub const Command = union(enum) {
    // A protocol activation changes durable state, so it needs a separate
    // grant bound to the exact source configuration. Drafts stay read-only.
    prepare_protected_compaction: struct {
        group: u64,
        table: []const u8,
        incarnation: [32]u8,
        epoch: u64,
        voters: []const u64,
    },
    draft: struct {
        destination: export_source.Destination,
        entries: u64,
        snapshot_bytes: usize,
    },
    seal: Approval,
    attest: struct { approval: Approval, receipts: []const handoff.ReplayReceipt },
};

/// The catalog chooses the source configuration. The caller borrows its
/// roster until the mounted operation completes. No HTTP parameter can
/// supply the inherited parent cut.
pub const Membership = struct {
    group: u64,
    epoch: u64,
    application: u64,
    incarnation: [32]u8,
    voters: []const u64,
    parent: ?struct { index: u64, hash: [32]u8 } = null,

    fn check(self: Membership, peer: anytype, checkpoint: anytype) !void {
        try peer.mutex.lock(peer.io);
        defer peer.mutex.unlock(peer.io);
        const cfg = &peer.log.config;
        if (cfg.group != self.group or cfg.epoch != self.epoch or cfg.application != self.application or
            !cfg.ordered_membership or cfg.snapshot_base != null or
            !std.meta.eql(cfg.incarnation, @as(?[32]u8, self.incarnation)) or
            !std.mem.eql(u64, &cfg.members, self.voters)) return error.WrongReplicaPlacement;
        if (self.parent) |approved| {
            const parent = cfg.parent orelse return error.WrongReplicaPlacement;
            if (self.epoch != 2 or !try checkpoint.raftReturnProtected() or
                parent.index != approved.index or approved.index == 0 or approved.index > peer.log.committed or
                !std.meta.eql(parent.hash, approved.hash) or
                !std.meta.eql(try peer.log.prefixHash(approved.index), approved.hash))
                return error.WrongReplicaPlacement;
        } else if (self.epoch != 1 or cfg.parent != null) return error.WrongReplicaPlacement;
    }
};

pub const Approval = struct {
    plan: handoff.ReturnPlan,
    approved: [32]u8,

    fn require(self: Approval) !void {
        if (!std.mem.eql(u8, &self.approved, &try self.plan.digest())) return error.ConflictingHandoff;
    }
};

// The HTTP server and data runtime may be compiled in separate Zig modules.
// Translate failures in the runtime before crossing its local error numbering.
pub const Result = union(enum) {
    success: []u8,
    failure: struct { status: u16, message: []const u8 },

    pub fn fromError(command: Command, group: u64, err: anyerror) Result {
        const status: u16, const message: []const u8 = switch (err) {
            error.WrongReplicaPlacement,
            error.ConflictingHandoff,
            error.PrefixChanged,
            error.WrongSuccessor,
            error.ParentNotSealed,
            error.ConfigurationSealed,
            error.WrongHandoffApplication,
            error.InvalidApplicationSnapshot,
            error.MissingImageSourceAttestation,
            error.InvalidHandoffReceipt,
            => .{ 409, @errorName(err) },
            error.HandoffEntryLimitExceeded, error.HandoffSnapshotTooLarge => .{ 413, @errorName(err) },
            error.InvalidRaftReturnControl, error.InvalidHandoffPlan => .{ 400, @errorName(err) },
            error.ApplicationDecoderUnavailable => .{ 426, @errorName(err) },
            error.SuccessorPlanNotApplied, error.ConflictingSuccessorPlan, error.SnapshotRequired => .{ 409, @errorName(err) },
            error.TableTopologyProtocolUpgradeRequired => .{ 426, @errorName(err) },
            error.QuorumUnavailable,
            error.TableNotMounted,
            error.MetadataSnapshotUnavailable,
            error.RaftReturnSourceBusy,
            error.ProposalBudgetExhausted,
            error.UnsupportedOperation,
            error.ApplicationResultsUnavailable,
            error.ApplicationResultPending,
            error.HandoffSnapshotUnavailable,
            error.RaftApplyWriterUnavailable,
            => .{ 503, @errorName(err) },
            error.Canceled, error.Cancelled => .{ 408, @errorName(err) },
            error.DeadlineExceeded, error.Timeout => .{ 504, "return control deadline exceeded" },
            else => blk: {
                std.log.err("native return source {s} failed for group {d} with {s}", .{ @tagName(command), group, @errorName(err) });
                break :blk .{ 500, "return control failed" };
            },
        };
        return .{ .failure = .{ .status = status, .message = message } };
    }
};

pub const Port = struct {
    ptr: *anyopaque,
    execute: *const fn (*anyopaque, std.mem.Allocator, u64, []const u8, Command, operation.RequestContext) Result,
};

pub fn execute(a: std.mem.Allocator, mount: anytype, membership: Membership, command: Command, context: operation.RequestContext) ![]u8 {
    const peer = mount.peer;
    const checkpoint = mount.sink;
    try context.ensureActive();
    try membership.check(peer, checkpoint);
    switch (command) {
        .prepare_protected_compaction => |request| {
            const cfg = &peer.log.config;
            if (request.group != cfg.group or request.epoch != cfg.epoch or
                !std.mem.eql(u8, request.table, mount.binding.table) or
                !std.meta.eql(cfg.incarnation, @as(?[32]u8, request.incarnation)) or
                !std.mem.eql(u64, request.voters, &cfg.members)) return error.WrongReplicaPlacement;
            if (!try checkpoint.raftReturnProtected()) return error.WrongHandoffApplication;
            const index = try mount.prepareProtectedCompaction(context);
            return std.json.Stringify.valueAlloc(a, .{ .applied_index = index }, .{});
        },
        .draft => |draft_request| {
            if (draft_request.entries == 0 or draft_request.entries > max_entries or
                draft_request.snapshot_bytes == 0 or draft_request.snapshot_bytes > max_snapshot_bytes or
                !draft_request.destination.identified_rows)
                return error.InvalidRaftReturnControl;
            var draft = try peer.draftRaftReturn(checkpoint, draft_request.destination, .{
                .entries = draft_request.entries,
                .snapshot_bytes = draft_request.snapshot_bytes,
            });
            defer draft.deinit();
            try context.ensureActive();
            const base64 = std.base64.standard.Encoder;
            const snapshot = try a.alloc(u8, base64.calcSize(draft.snapshot.len));
            defer a.free(snapshot);
            const manifest = try a.alloc(u8, base64.calcSize(draft.application_manifest.len));
            defer a.free(manifest);
            const digest = std.fmt.bytesToHex(try draft.plan.digest(), .lower);
            return std.json.Stringify.valueAlloc(a, .{
                .plan = draft.plan,
                .plan_digest = &digest,
                .receipts = draft.receipts,
                .snapshot_base64 = base64.encode(snapshot, draft.snapshot),
                .manifest_base64 = base64.encode(manifest, draft.application_manifest),
            }, .{});
        },
        .seal => |approval| {
            try approval.require();
            const plan = approval.plan;
            if (!plan.identified_rows or plan.image_source != peer.log.config.node) return error.InvalidRaftReturnControl;
            const sealed = try peer.approvedRaftReturnCut(plan.cut, approval.approved);
            {
                try peer.mutex.lock(peer.io);
                defer peer.mutex.unlock(peer.io);
                if (plan.protected_native != try checkpoint.raftReturnProtected()) return error.WrongHandoffApplication;
                if (plan.protected_native) {
                    const key = handoff.voterKey(peer.config.key, peer.log.config.group, peer.log.config.node);
                    try export_source.verifyPinned(peer.alloc, peer.log, checkpoint, plan, key, max_entries);
                }
            }
            if (!plan.protected_native and sealed == null) {
                var draft = try peer.draftRaftReturn(checkpoint, .fromPlan(plan), .{ .entries = max_entries, .snapshot_bytes = max_snapshot_bytes });
                defer draft.deinit();
                if (!std.mem.eql(u8, &try draft.plan.digest(), &approval.approved)) return error.ConflictingHandoff;
                try checkpoint.recordVerifiedRaftReturnImage(approval.approved);
            }
            try context.ensureActive();
            if (sealed) |cut| return std.json.Stringify.valueAlloc(a, .{ .cut = cut }, .{});
            const entropy: std.Random.IoSource = .{ .io = peer.io };
            const cut = try peer.sealApprovedRaftReturn(plan, approval.approved, entropy.interface(), 16);
            return std.json.Stringify.valueAlloc(a, .{ .cut = cut }, .{});
        },
        .attest => |request| {
            try request.approval.require();
            const plan = request.approval.plan;
            if (!plan.identified_rows or request.receipts.len > max_entries) return error.InvalidRaftReturnControl;
            const node = peer.log.config.node;
            const key = handoff.voterKey(peer.config.key, plan.source_group, node);
            const receipt = if (plan.image_source == node)
                try peer.attestApprovedRaftReturnImage(plan, checkpoint, request.receipts, key)
            else
                try peer.attestRaftReturnWitness(plan, checkpoint, request.receipts, key);
            return std.json.Stringify.valueAlloc(a, receipt, .{});
        },
    }
}
