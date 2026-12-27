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
