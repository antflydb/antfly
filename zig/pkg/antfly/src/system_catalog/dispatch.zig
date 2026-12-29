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

//! Common system-catalog request boundary. The exhaustive handler switch
//! lives in operations.zig. The session supplies proof of a read position,
//! decoder activation, and whether a conditional proposal lost its slot.
const std = @import("std");
const Call = @import("server_call.zig").Call;
const Context = @import("antfly_local_sources").api_operation.RequestContext;
const service = @import("../metadata/service.zig");
const topology_protocol = @import("../metadata/topology_protocol.zig");
const ProofPolicy = @import("../metadata/hybrid_proof.zig").Policy;

const session_contract = @import("../metadata/catalog_session.zig");

/// Restore workers can reach the same handler through local API calls and
/// signed RPCs. Bind both to the submitted assignment before any read,
/// decoder activation or retry. The destination checks it again on submit.
fn assignedRequest(svc: anytype, request: Context, input: Call) !Context {
    const Session = @TypeOf(svc.*);
    switch (input.policy().assignment) {
        .none => {},
        .publication => {
            if (@hasDecl(Session, "requirePublicationAssignment")) {
                try svc.requirePublicationAssignment(request);
            } else if (@hasDecl(Session, "acquireCatalogWork")) {
                if (!request.setting_admin or request.metadata_work == null) return error.Forbidden;
                try session_contract.validateWorkAuthority(svc, request);
            }
        },
        .restore => {
            if (!request.setting_admin) return error.Forbidden;
            if (!@hasDecl(Session, "acquireCatalogWork")) return error.UnsupportedOperation;
            const token = input.restore_worker_apply.owner;
            if (request.restore_work) |original| {
                if (!std.meta.eql(token, original)) return error.NotLeader;
            }
            const bound = try session_contract.assignedContext(request, token);
            try session_contract.validateWorkAuthority(svc, bound);
            if (@hasDecl(Session, "bindCatalogWork")) try svc.bindCatalogWork(token);
            return bound;
        },
    }
    return request;
}

pub fn execute(svc: anytype, alloc: std.mem.Allocator, request: Context, input: Call, comptime handler: anytype) anyerror![]u8 {
    try request.ensureActive();
    const contract = input.policy();
    const Session = @TypeOf(svc.*);
    if (contract.protocol != .application) {
        if (@hasDecl(Session, "protocolCommand")) return svc.protocolCommand(alloc, request, input);
        return error.UnsupportedOperation;
    }
    const context = try assignedRequest(svc, request, input);
    if (@hasDecl(Session, "retryCatalogMutation")) {
        switch (contract.retry) {
            .never, .coordinator => {},
            .conditional => {
                // The prepare form of a native drop is a pure lookup.
                if (contract.access != .native_drop or input.isMutation())
                    return svc.retryCatalogMutation(context, handler, .{ alloc, context, input });
            },
            .contended => return svc.retryContendedCatalogMutation(context, handler, .{ alloc, context, input }),
        }
    }
    return handler(svc, alloc, context, input);
}

/// Some sessions must commit an activation record before validation can
/// use a new decoder. The ordinary operation still validates the exact
/// transition and membership again at the point of submission.
pub fn prepare(session: anytype, a: std.mem.Allocator, request: Context, input: Call) !void {
    if (!@hasDecl(@TypeOf(session.*), "ensureSubmissionDecoder")) return;
    switch (input.policy().decoder) {
        .catalog_definition => {
            const mutation = input.mutate;
            if (mutation.mutation.kind == .graph)
                try session.ensureSubmissionDecoder(request, topology_protocol.graph_definition_version);
        },
        .sql_catalog => {
            const command = input.sql_catalog_mutate;
            if (!request.setting_admin) return error.Forbidden;
            if (command.sql_relation) |relation| {
                if (relation.change == .sql_index_retirement)
                    try session.ensureSubmissionDecoder(request, topology_protocol.index_command_fence_version);
            }
            if (command.sql_view) |view| {
                if (view.operation == .publish and view.operation.publish.definition.requiredFormat() >= 3)
                    try session.ensureSubmissionDecoder(request, topology_protocol.sql_document_view_indexes_version);
            }
        },
        .view => {
            const view_request = input.sql_view_mutate;
            if (!request.setting_admin) return error.Forbidden;
            try view_request.mutation.validate();
            const view = view_request.mutation.operation;
            if (view == .publish and view.publish.definition.requiredFormat() >= 3)
                try session.ensureSubmissionDecoder(request, topology_protocol.sql_document_view_indexes_version);
        },
        .relational_index => {
            if (!request.index_publication_authority) return error.Forbidden;
            if ((input == .relational_index_prepare or input == .relational_index_begin) and !request.setting_admin) return error.Forbidden;
            const required = switch (input) {
                .relational_index_source_accept => |value| value.decoderVersion(),
                .relational_index_source_complete => |value| value.decoderVersion(),
                .relational_index_publish_decide => topology_protocol.index_publication_decision_version,
                .relational_index_owner_ack => |ack| if (ack.signed.mldsa87 != null or ack.owner_mldsa87 != null) ProofPolicy.index_publication.version() else if (ack.signed.quepaxa != null) topology_protocol.quepaxa_index_receipt_version else topology_protocol.index_publication_head_version,
                .relational_index_prepare => |preparation| tbl: {
                    try session.ensureLinearizableReadWithContext(request);
                    break :tbl try (session.projectedStore() orelse return error.MissingMetadataStore).relationalIndexPlacementDecoder(session.metadata_group_id, preparation.guard.owner.table_id);
                },
                .relational_index_begin => |begin| tbl: {
                    try session.ensureLinearizableReadWithContext(request);
                    const plan = begin.begin.plan;
                    const placement = try (session.projectedStore() orelse return error.MissingMetadataStore).relationalIndexPlacementDecoder(session.metadata_group_id, plan.before.table_id);
                    break :tbl @max(placement, topology_protocol.indexPublicationBeginVersion(plan.index_command_fence != null));
                },
                .relational_index_cancel => topology_protocol.index_publication_head_version,
                else => unreachable,
            };
            try session.ensureSubmissionDecoder(request, required);
        },
        .table_retirement => {
            const command = input.table_retirement_submit;
            if (!request.setting_admin or !request.schema_validation_authority) return error.Forbidden;
            const required = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_table_retirement = command });
            // A document source also needs the scope-retirement decoder
            // when the manifest has no explicit mode marker.
            try session.ensureSubmissionDecoder(request, @max(required, topology_protocol.sql_scope_retirement_version));
        },
        .scope_retirement => {
            const command = input.scope_retirement_submit;
            if (!request.setting_admin or !request.schema_validation_authority) return error.Forbidden;
            try command.validate(a);
            const bytes = try command.encodeAlloc(a);
            defer a.free(bytes);
            const required = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_scope_retirement = bytes });
            try session.ensureSubmissionDecoder(request, required);
        },
        .schema_validation => {
            const command = input.schema_validation_submit;
            const ledger = @import("../metadata/schema_validation/ledger.zig");
            if (!request.schema_validation_authority or (ledger.requiresAdmissionAuthority(command) and !request.setting_admin)) return error.Forbidden;
            if (command.len == 0 or command.len > ledger.max_command_bytes) return error.InvalidGenerationPublication;
            if (request.metadata_work == null and try ledger.requiresCoordinatorAuthority(a, command)) return error.Forbidden;
            const required = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_schema_validation = command });
            try session.ensureSubmissionDecoder(request, ledger.submissionDecoderVersion(command, required));
        },
        .sql_lock => {
            if (!request.setting_admin) return error.Forbidden;
            const required = switch (input) {
                .sql_lock_read => |query| blk: {
                    try query.validate();
                    if (query.standalone) return error.InvalidCatalogMutation;
                    break :blk query.requiredDecoderVersion();
                },
                .sql_lock_mutate => |command| blk: {
                    try command.validate();
                    if (command.standalone) return error.InvalidCatalogMutation;
                    break :blk command.requiredDecoderVersion();
                },
                .sql_lock_outcome => unreachable,
                else => unreachable,
            };
            try session.ensureSubmissionDecoder(request, required);
        },
        .publication_completion => {
            if (!request.fk_generation_publication_authority) return error.Forbidden;
            const required = @import("operations.zig").sqlPublicationCompletionDecoder(input);
            if (required != 0) try session.ensureSubmissionDecoder(request, required);
        },
        .relation_persistence => {
            if (!request.setting_admin) return error.Forbidden;
            if (input == .sql_relation_boot_submit and request.sql_command_fence != null) return error.Forbidden;
            const required = if (input == .sql_relation_boot_submit)
                @import("../metadata/schema_reader_wire.zig").sqlRelationBootDecoderVersion(input.sql_relation_boot_submit)
            else
                topology_protocol.sql_relation_persistence_version;
            try session.ensureSubmissionDecoder(request, required);
        },
        .store_root => {
            const proof = input.store_root_enroll;
            if (!request.setting_admin) return error.Forbidden;
            if (proof.mldsa87 == null) return error.InvalidStoreRootEnrollment;
            try proof.validate();
            try session.ensureSubmissionDecoder(request, ProofPolicy.sql_binding.version());
        },
        .foreign_key => {
            const prepare_request = input.fk_initial_create_prepare;
            if (!request.fk_generation_publication_authority) return error.Forbidden;
            if (prepare_request.partition_by != null or prepare_request.partition_of != null)
                try session.ensureSubmissionDecoder(request, topology_protocol.sql_partition_membership_version);
        },
        .row_policy => {
            if (!request.setting_admin or (input != .policy_definition_mutate and !request.row_policy_install_authority)) return error.Forbidden;
            try session.ensureSubmissionDecoder(request, topology_protocol.sql_row_policy_intent_version);
        },
        .restore_control => {
            if (!request.setting_admin) return error.Forbidden;
            // Staging validates a potentially large snapshot plan before
            // acquiring its conditional prefix in restore_coordinator_control.
            // Cohort writes have no staging envelope and need the cut here.
            if (input == .backup_cohort_write) try session.ensureCatalogMutationReadWithContext(request);
        },
        .native_return => {
            if (!request.setting_admin) return error.Forbidden;
            try session.ensureSubmissionDecoder(request, session.nativeReturnDecoder());
        },
        .transition => {},
    }
}

pub fn prepareFkPublication(session: anytype, a: std.mem.Allocator, request: Context, command: @import("../metadata/fk_generation_publication.zig").Command) !void {
    if (!@hasDecl(@TypeOf(session.*), "ensureSubmissionDecoder")) return;
    if (!request.fk_generation_publication_authority) return error.Forbidden;
    if (command.action == .begin) {
        const plan = command.plan orelse return error.InvalidGenerationPublication;
        try plan.requireAdmissionCoverage();
        const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
        defer a.free(bytes);
        if (bytes.len > @import("../metadata/fk_generation_publication.zig").max_bytes) return error.CatalogCommandTooLarge;
        const required = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_fk_generation_publication = bytes });
        const floor = if (plan.isDocumentSource() or plan.table_retirement != null)
            topology_protocol.sql_scope_retirement_version
        else if (plan.sql_drop != null)
            topology_protocol.sql_drop_generation_version
        else
            topology_protocol.fk_generation_column_addition_version;
        try session.ensureSubmissionDecoder(request, @max(floor, required));
    }
}

test "catalog restore workers keep their assignment from admission through publication" {
    const Token = @import("antfly_local_sources").api_operation.GroupWorkToken;
    const Fixture = struct {
        current: Token,
        reads: usize = 0,
        submissions: usize = 0,
        move_after_read: bool = false,

        pub fn acquireCatalogWork(self: *@This(), _: Context) !Token {
            return self.current;
        }

        fn publish(self: *@This(), alloc: std.mem.Allocator, request: Context, input: Call) ![]u8 {
            self.reads += 1;
            try std.testing.expectEqualDeep(input.restore_worker_apply.owner, request.metadata_work.?);
            if (self.move_after_read) {
                // The assignment returns to the same node after handoff.
                self.current.generation += 2;
            }
            try session_contract.validateWorkAuthority(self, request);
            self.submissions += 1;
            return alloc.dupe(u8, input.restore_worker_apply.command_json);
        }
    };
    const a = std.testing.allocator;
    const admin = Context{ .setting_admin = true };
    inline for (.{ .raft, .quepaxa }) |engine| {
        var fixture = Fixture{ .current = .{ .engine = engine, .group = 1, .node = 5, .generation = 3, .incarnation = @splat(1) } };
        var call: Call = .{ .restore_worker_apply = .{ .owner = fixture.current, .command_json = "progress" } };
        try std.testing.expectError(error.Forbidden, execute(&fixture, a, .{}, call, Fixture.publish));
        var conflict = admin;
        conflict.restore_work = fixture.current;
        conflict.restore_work.?.group += 1;
        try std.testing.expectError(error.NotLeader, execute(&fixture, a, conflict, call, Fixture.publish));
        try std.testing.expectEqual(0, fixture.reads);
        fixture.move_after_read = true;
        try std.testing.expectError(error.NotLeader, execute(&fixture, a, admin, call, Fixture.publish));
        fixture.move_after_read = false;
        try std.testing.expectError(error.NotLeader, execute(&fixture, a, admin, call, Fixture.publish));
        fixture.current = call.restore_worker_apply.owner;
        fixture.current.incarnation = @splat(3);
        try std.testing.expectError(error.NotLeader, execute(&fixture, a, admin, call, Fixture.publish));
        try std.testing.expectEqual(1, fixture.reads);
        try std.testing.expectEqual(0, fixture.submissions);
        call.restore_worker_apply.owner = fixture.current;
        const response = try execute(&fixture, a, admin, call, Fixture.publish);
        defer a.free(response);
        try std.testing.expectEqualStrings("progress", response);
        try std.testing.expectEqual(1, fixture.submissions);
    }
}
