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
const std = @import("std");
const service = @import("service.zig");
const Request = @import("antfly_local_sources").api_operation.RequestContext;
const Transition = @import("storage/mod.zig").TransitionCommand;

pub const ensureDecoderActivation = service.ensureDurableDecoderActivation;
pub const commitConditional = service.proposeCatalogWithContext;
pub const awaitEffect = @import("transition_commit.zig").awaitEffect;

/// The command carries its own compare, checked again at the actual log
/// position before the first write. Stale commands must be durable no-ops,
/// and callers must verify the exact application receipt after commit.
/// Keep this a closed set. An arbitrary Transition cannot opt out of the
/// original read position, even if it happens to have a request ID.
pub const ApplyCompare = union(enum) {
    checkpoint_publication: []const u8,

    /// Check the nested command kind at the boundary that relaxes the
    /// read position. A label on arbitrary bytes is insufficient.
    pub fn validateKind(self: ApplyCompare, a: std.mem.Allocator) !void {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        switch (self) {
            .checkpoint_publication => |bytes| _ = try @import("managed_checkpoint_change.zig").decodePublication(arena.allocator(), bytes),
        }
    }

    pub fn command(self: ApplyCompare) Transition {
        return switch (self) {
            .checkpoint_publication => |bytes| .{ .apply_managed_checkpoint_successor = bytes },
        };
    }
};

pub fn commitComparedAtApply(backend: anytype, request: Request, comparison: ApplyCompare) @TypeOf(commitConditional(backend, request, comparison.command())) {
    if (comptime @hasDecl(@TypeOf(backend.*), "proposeComparedAtApply")) {
        try request.ensureActive();
        if (request.metadata_work == null)
            return backend.proposeComparedAtApply(comparison, request.sql_completion_submission);
    }
    return commitConditional(backend, request, comparison.command());
}

/// Capture the position which commitConditional must validate. Refreshing
/// between preflight and proposal would detach the check from the mutation.
pub fn readConsistent(backend: anytype, request: Request) !@TypeOf(backend.projectedStore().?) {
    try backend.ensureLinearizableReadWithContext(request);
    return backend.projectedStore() orelse error.MissingMetadataStore;
}

/// After admission a failed wait or observation cannot prove rejection.
/// Release the admission lock before entering this function.
pub fn awaitApplied(backend: anytype, request: Request, receipt: anytype) !void {
    try @import("transition_commit.zig").awaitReceipt(backend, request, receipt, .workflow);
    backend.ensureLinearizableReadWithContext(request) catch return error.MetadataMutationOutcomeUnknown;
}

/// An RPC or queued job may name the original assignment explicitly.
/// Never substitute a new generation or a different group on a retry.
pub fn assignedContext(context: Request, owner: @import("antfly_local_sources").api_operation.GroupWorkToken) !Request {
    try context.ensureActive();
    if (context.metadata_work) |previous| {
        if (!@import("std").meta.eql(previous, owner)) return error.NotLeader;
    }
    var owned = context;
    owned.metadata_work = owner;
    return owned;
}

/// Reject obsolete queued work before doing any RPC. Each proposal still
/// carries this original token to the destination for atomic validation.
pub fn validateWorkAuthority(backend: anytype, request: Request) !void {
    const expected = request.metadata_work orelse return error.NotLeader;
    if (!@import("std").meta.eql(expected, try backend.acquireCatalogWork(request))) return error.NotLeader;
}

/// A public operation borrows the long-lived service or opens one local
/// session on its host. The latter owns the read cut for this request only.
/// Nothing stored in the public server may point at the per-call session.
pub fn PublicCall(comptime Service: type) type {
    const scoped = @hasDecl(Service, "openPublicSession");
    return struct {
        const Self = @This();
        storage: if (scoped) Service else *Service,

        pub fn init(ptr: *anyopaque, request: Request) Self {
            return .{ .storage = if (scoped) Service.openPublicSession(ptr, request) else @ptrCast(@alignCast(ptr)) };
        }

        pub fn servicePtr(self: *Self) *Service {
            return if (scoped) &self.storage else self.storage;
        }

        /// Both public and internal RPCs enter through this boundary.
        /// The shared dispatcher selects the retry policy for the command.
        pub fn systemCatalog(ptr: *anyopaque, alloc: @import("std").mem.Allocator, request: Request, input: @import("../system_catalog/server_call.zig").Call) anyerror![]u8 {
            const native = try request.platformDeadline();
            var call = init(ptr, native);
            const svc = call.servicePtr();
            if (native.metadata_work) |owner| {
                if (!native.setting_admin or owner.group != svc.metadata_group_id) return error.Forbidden;
                try validateWorkAuthority(svc, native);
            }
            return @import("../system_catalog/operations.zig").call(svc, alloc, native, input);
        }

        /// Only a backend with proof that an attempt was never applied may
        /// re-enter a handler. Never replay a timeout or ambiguous admission.
        pub fn invoke(ptr: *anyopaque, request: Request, comptime handler: anytype, args: anytype) anyerror!@typeInfo(@TypeOf(@call(.auto, handler, .{@as(*Service, undefined)} ++ args))).error_union.payload {
            var call = init(ptr, request);
            const svc = call.servicePtr();
            if (scoped) return svc.executePublicRequest(request, handler, args);
            return @call(.auto, handler, .{svc} ++ args);
        }
    };
}
