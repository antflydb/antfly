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
    backend.waitForTransitionAppliedWithContext(receipt, request) catch |err| {
        if (err == error.MetadataProposalSuperseded) return error.MetadataMutationNotApplied;
        return outcomeUnknown(err);
    };
    return .{ .applied_index = receipt.index };
}

pub fn outcomeUnknown(err: anyerror) anyerror {
    std.log.warn("metadata transition outcome became ambiguous after admission err={s}", .{@errorName(err)});
    return error.MetadataMutationOutcomeUnknown;
}
