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

//! Completion of one ordered metadata transition.
const std = @import("std");
const operation = @import("antfly_local_sources").api_operation;
const replicated = @import("../common/replicated_write.zig");
const authority = @import("authority.zig");
const TransitionCommand = @import("storage/mod.zig").TransitionCommand;

/// Wait for durable application of the exact command the backend admitted.
/// Each backend verifies its own receipt. Callers can use the applied index
/// and perform any operation-specific checks against the projection.
pub fn apply(backend: anytype, request: operation.RequestContext, command: TransitionCommand) !replicated.AppliedCommand {
    try request.ensureActive();
    const receipt = backend.proposeTransitionCommandWithReceipt(command) catch |err| {
        if (authority.isMutationNotAdmittedError(err)) return error.NotLeader;
        return err;
    };
    try awaitReceipt(backend, request, receipt, .command);
    return .{ .applied_index = receipt.index };
}

/// A workflow can only replay when the backend proves the *whole*
/// operation did not apply. Losing the last step of a compound workflow
/// cannot establish that. Never expose a post-admission authority error
/// as a pre-admission rejection.
pub fn awaitReceipt(backend: anytype, request: operation.RequestContext, receipt: anytype, scope: enum { command, workflow }) !void {
    backend.waitForTransitionAppliedWithContext(receipt, request) catch |err| {
        if (scope == .command and err == error.MetadataProposalSuperseded) return error.MetadataMutationNotApplied;
        return outcomeUnknown(err);
    };
}

/// Use only with a journal keyed by group incarnation, request identity
/// and a digest of the exact operation. A successful wait already proves
/// local application. A lost proposal reply or interrupted wait permits
/// one new consistent observation within the caller's original deadline.
/// A matching visible definition alone can never establish this outcome.
pub fn awaitJournal(backend: anytype, request: operation.RequestContext, proposal: anytype) !void {
    return awaitEffect(backend, request, proposal, .applied_receipt);
}

/// Finish a conditional command whose caller can prove the complete, immutable
/// effect by querying its original identity. This applies to idempotent root
/// enrollment and acknowledgment as well as request journals. Never infer
/// success from the presence of a row, or re-enter admission on a lost reply.
/// Checkpoint approvals additionally require the current roster after apply.
pub fn awaitEffect(
    backend: anytype,
    request: operation.RequestContext,
    proposal: anytype,
    comptime proof: enum { applied_receipt, current_authority },
) !void {
    if (proposal) |receipt| {
        if (backend.waitForTransitionAppliedWithContext(receipt, request)) |_| {
            if (proof == .applied_receipt) return;
        } else |_| {}
    } else |err| {
        // Preserve all definite rejections, including pre-admission expiry.
        if (err != error.MetadataMutationOutcomeUnknown) return err;
    }
    request.ensureActive() catch return error.MetadataMutationOutcomeUnknown;
    backend.ensureLinearizableReadWithContext(request) catch return error.MetadataMutationOutcomeUnknown;
}

/// SQL outcome readers return owned JSON. An absent receipt is encoded
/// as null, which carries no evidence that the command was rejected.
pub fn journalResult(
    backend: anytype,
    request: operation.RequestContext,
    proposal: anytype,
    store: anytype,
    alloc: std.mem.Allocator,
    observation: anytype,
    comptime lookup: anytype,
) ![]u8 {
    try awaitJournal(backend, request, proposal);
    return requiredResult(store, alloc, backend.metadata_group_id, observation, lookup);
}

/// Call only after a local apply or a certified observation of the journal.
pub fn requiredResult(store: anytype, alloc: std.mem.Allocator, group: u64, observation: anytype, comptime lookup: anytype) ![]u8 {
    const bytes = lookup(store, alloc, group, observation) catch return error.MetadataMutationOutcomeUnknown;
    if (!std.mem.eql(u8, bytes, "null")) return bytes;
    alloc.free(bytes);
    return error.MetadataMutationOutcomeUnknown;
}

pub fn outcomeUnknown(err: anyerror) anyerror {
    std.log.warn("metadata transition outcome became ambiguous after admission err={s}", .{@errorName(err)});
    return error.MetadataMutationOutcomeUnknown;
}

test "catalog receipt observation never turns an admitted workflow back into a rejection" {
    const Backend = struct {
        err: anyerror = error.NotLeader,

        pub fn waitForTransitionAppliedWithContext(self: *@This(), _: u64, _: operation.RequestContext) !void {
            return self.err;
        }
    };
    var backend: Backend = .{};
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, awaitReceipt(&backend, .{}, @as(u64, 1), .command));
    backend.err = error.MetadataProposalSuperseded;
    try std.testing.expectError(error.MetadataMutationNotApplied, awaitReceipt(&backend, .{}, @as(u64, 1), .command));
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, awaitReceipt(&backend, .{}, @as(u64, 1), .workflow));
}

test "catalog journal recovers an exact outcome without replaying an uncertain proposal" {
    const Fixture = struct {
        metadata_group_id: u64 = 3,
        lost: bool = false,
        unavailable: bool = false,
        waits: usize = 0,
        barriers: usize = 0,
        reads: usize = 0,

        pub fn waitForTransitionAppliedWithContext(self: *@This(), index: u64, _: operation.RequestContext) !void {
            self.waits += 1;
            try std.testing.expectEqual(17, index);
            if (self.lost) return error.NotLeader;
        }

        pub fn ensureLinearizableReadWithContext(self: *@This(), _: operation.RequestContext) !void {
            self.barriers += 1;
            if (self.unavailable) return error.MetadataSnapshotUnavailable;
        }

        fn lookup(self: *@This(), alloc: std.mem.Allocator, group: u64, id: u64) ![]u8 {
            self.reads += 1;
            try std.testing.expectEqual(self.metadata_group_id, group);
            return alloc.dupe(u8, if (id == 42) "123" else "null");
        }

        fn result(self: *@This(), proposal: anyerror!u64, id: u64) ![]u8 {
            return journalResult(self, .{}, proposal, self, std.testing.allocator, id, lookup);
        }
    };
    const a = std.testing.allocator;
    var backend: Fixture = .{};
    const direct = try backend.result(17, 42);
    defer a.free(direct);
    try std.testing.expectEqual(0, backend.barriers);
    backend.lost = true;
    const interrupted = try backend.result(17, 42);
    defer a.free(interrupted);
    try std.testing.expectEqualStrings(direct, interrupted);
    const ambiguous = try backend.result(error.MetadataMutationOutcomeUnknown, 42);
    defer a.free(ambiguous);
    try std.testing.expectEqualStrings(direct, ambiguous);
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, backend.result(17, 43));
    try std.testing.expectError(error.MetadataMutationNotApplied, backend.result(error.MetadataMutationNotApplied, 42));
    try std.testing.expectEqual(3, backend.waits);
    try std.testing.expectEqual(3, backend.barriers);
    backend.unavailable = true;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, backend.result(17, 42));
    try std.testing.expectEqual(4, backend.reads);
    try std.testing.expectEqual(4, backend.barriers);
    const lost: anyerror!u64 = error.MetadataMutationOutcomeUnknown;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, awaitJournal(&backend, .{ .deadline_ns = 1 }, lost));
    try std.testing.expectEqual(4, backend.barriers);
}
