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

//! Compile-time contract for one catalog request. A backend carries the
//! request's read position, work authority (if present), and receipt type.
//! Keep the same backend through validation, submission and observation.
//! Acquiring work belongs to the scheduler. Only the destination can
//! validate that authority atomically with accepting a transition.
const service = @import("service.zig");
const Request = @import("antfly_local_sources").api_operation.RequestContext;

pub const ensureDecoderActivation = service.ensureDurableDecoderActivation;
pub const commitConditional = service.proposeCatalogWithContext;

/// Capture the position which commitConditional must validate. Refreshing
/// between preflight and proposal would detach the check from the mutation.
pub fn readConsistent(backend: anytype, request: Request) !@TypeOf(backend.projectedStore().?) {
    try backend.ensureLinearizableReadWithContext(request);
    return backend.projectedStore() orelse error.MissingMetadataStore;
}

/// After admission a failed wait or observation cannot prove rejection.
/// Release the admission lock before entering this function.
pub fn awaitApplied(backend: anytype, request: Request, receipt: anytype) !void {
    backend.waitForTransitionAppliedWithContext(receipt, request) catch return error.MetadataMutationOutcomeUnknown;
    backend.ensureLinearizableReadWithContext(request) catch return error.MetadataMutationOutcomeUnknown;
}

/// Reject obsolete queued work before doing any RPC. Each proposal still
/// carries this original token to the destination for atomic validation.
pub fn validateWorkAuthority(backend: anytype, request: Request) !void {
    const expected = request.metadata_work orelse return error.NotLeader;
    if (!@import("std").meta.eql(expected, try backend.acquireCatalogWork(request))) return error.NotLeader;
}
