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

//! Route an explicitly identified managed CREATE through durable metadata.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const catalog = local.sql_catalog;
const domain = local.system_catalog_domain;
const Context = local.api_operation.RequestContext;
const server_mod = @import("antfly_source_root").antfly_sources.http_server;
const birth = @import("../../../metadata/managed_table_birth.zig");
const Call = @import("../../../system_catalog/server_call.zig").Call;

pub fn execute(server: *server_mod.ApiHttpServer, identity: ?server_mod.AuthenticatedIdentity, context: Context, allocators: catalog.DdlAllocators, target: domain.Target, create: catalog.CreateTableDefinition, expected_namespace: ?u64) !catalog.DdlOutcome {
    if (!server.cfg.sql_catalog_session_authority or server.cfg.managed_grant_secret == null) return error.UnsupportedSqlExecution;
    const request = create.managed_cluster_enrollment orelse return error.SqlInvalidParameterValue;
    const fence = context.sql_command_fence orelse return error.SqlConnectionBusy;
    try @import("catalog_auth.zig").authorizeTarget(server, identity, allocators.scratch, target);
    var arena = std.heap.ArenaAllocator.init(allocators.scratch);
    defer arena.deinit();
    const a = arena.allocator();
    const namespace_id = try server.catalogNamespaceId(a, context, target);
    if (expected_namespace) |expected| if (namespace_id != expected) return error.CatalogGenerationChanged;
    var private = context;
    private.setting_admin = true;
    const reserve: Call = .{ .reserve_managed_table = .{
        .namespace_id = namespace_id,
        .logical_name = target.table,
        .issuer = "antfly/sql-managed-table/v1",
        .primary_policy = request.primary_policy,
        .policy_id = request.enrollment_id,
        .schema_json = create.schema_json,
        .expected_target = target,
        .command_fence = fence.*,
    } };
    const bytes = server.source.systemCatalog(a, private, reserve) catch |err| switch (err) {
        error.MetadataMutationOutcomeUnknown => return error.SqlMutationOutcomeUnknown,
        else => return err,
    };
    const parsed = birth.checked(a, bytes) catch return error.SqlMutationOutcomeUnknown;
    defer parsed.deinit();
    const pending = parsed.value;
    const policy = pending.definition.policy;
    if (pending.namespace_id != namespace_id or pending.group != fence.group or !pending.reserve_ranges or
        pending.command_fence == null or !std.mem.eql(u8, &pending.command_fence.?.principal, &fence.principal) or
        !std.mem.eql(u8, &policy.id, &request.enrollment_id) or !std.mem.eql(u8, &pending.primary_policy, &request.primary_policy) or
        !std.mem.eql(u8, policy.table, target.table) or !std.mem.eql(u8, policy.database, target.database) or
        !std.mem.eql(u8, policy.proof_binding.?.namespace, target.namespace)) return error.SqlMutationOutcomeUnknown;

    const result = allocators.result;
    var receipt = catalog.DdlReceipt.initPending(result, target.database, target.namespace, target.table, policy.table_id, 1) catch
        return error.SqlMutationOutcomeUnknown;
    errdefer {
        result.free(receipt.database);
        result.free(receipt.namespace);
        result.free(receipt.table);
        result.free(receipt.table_id);
        if (receipt.idempotency_key) |key| result.free(key);
    }
    receipt.idempotency_key = result.dupe(u8, &std.fmt.bytesToHex(request.enrollment_id, .lower)) catch return error.SqlMutationOutcomeUnknown;

    // The accepting lease guards reservation. The committed reservation now
    // owns setup and publication, including progress driven by another operator.
    private.sql_command_fence = null;
    private.sql_completion = null;
    private.sql_completion_submission = null;
    var query: birth.AdvanceRequest = .{ .enrollment = .{ .target = target, .policy_id = policy.id } };
    while (true) {
        const progress_bytes = server.source.systemCatalog(a, private, .{ .advance_managed_table = query }) catch |err| switch (err) {
            error.CatalogPublicationProofPending,
            error.MetadataMutationOutcomeUnknown,
            error.TableTopologyProtocolUpgradeRequired,
            error.DeadlineExceeded,
            error.Canceled,
            error.Cancelled,
            error.NotLeader,
            error.ReadUnavailable,
            => return .{ .mutation_outcome = .committed_pending, .receipt = receipt },
            else => return err,
        };
        defer a.free(progress_bytes);
        const progress = record_reader.parseFromSlice(birth.AdvanceProgress, a, progress_bytes, .{}) catch return error.SqlMutationOutcomeUnknown;
        defer progress.deinit();
        const status = progress.value.enrollment;
        if (!std.mem.eql(u8, &status.policy_id, &policy.id) or status.table_id != policy.table_id or
            status.catalog_id != pending.catalog_id or status.catalog_epoch != policy.catalog_epoch) return error.SqlMutationOutcomeUnknown;
        if (status.state == .published) {
            const digest = status.installation orelse return error.SqlMutationOutcomeUnknown;
            if (std.mem.allEqual(u8, &digest, 0)) return error.SqlMutationOutcomeUnknown;
            receipt.managed_installation_digest = result.dupe(u8, &std.fmt.bytesToHex(digest, .lower)) catch
                return error.SqlMutationOutcomeUnknown;
            receipt.state = .ready;
            return .{ .mutation_outcome = .committed, .receipt = receipt };
        }
        const next = progress.value.next_shard orelse return .{ .mutation_outcome = .committed_pending, .receipt = receipt };
        if (next <= query.from_shard or next >= pending.placement.?.ranges) return error.SqlMutationOutcomeUnknown;
        query.from_shard = next;
    }
}

test "managed SQL CREATE returns a pending enrollment and the exact published installation" {
    const a = std.testing.allocator;
    const Fixture = struct {
        const cluster = "11111111111111111111111111111111".*;
        const digest: [32]u8 = @splat(0xab);
        pending: ?birth.Pending = null,
        reserved: usize = 0,
        advances: usize = 0,
        mismatch: bool = false,

        fn call(ptr: *anyopaque, alloc: std.mem.Allocator, context: Context, input: Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expect(context.setting_admin);
            switch (input) {
                .reserve_managed_table => |request| {
                    try request.validate();
                    try std.testing.expectEqualDeep(context.sql_command_fence.?.*, request.command_fence.?);
                    try std.testing.expectEqualStrings("records", request.expected_target.?.table);
                    try std.testing.expectEqual(@as([16]u8, @splat(3)), request.primary_policy);
                    try std.testing.expectEqual(@as([16]u8, @splat(4)), request.policy_id);
                    var prepared = try birth.Pending.prepare(alloc, request, request.command_fence.?.group, cluster, domain.default_database_name, domain.default_namespace_name, 19, 7);
                    prepared.placement = .{ .transition_generation = 0 };
                    prepared.reserve_ranges = true;
                    self.pending = prepared;
                    self.reserved += 1;
                    return std.json.Stringify.valueAlloc(alloc, prepared, .{});
                },
                .advance_managed_table => |query| {
                    try std.testing.expect(context.sql_command_fence == null);
                    try std.testing.expectEqualStrings("records", query.enrollment.target.table);
                    const prepared = self.pending.?;
                    const policy = prepared.definition.policy;
                    try std.testing.expectEqual(policy.id, query.enrollment.policy_id);
                    self.advances += 1;
                    const published = self.advances > 1;
                    const progress: birth.AdvanceProgress = .{ .enrollment = .{
                        .catalog_id = prepared.catalog_id,
                        .table_id = if (self.mismatch) policy.table_id ^ 1 else policy.table_id,
                        .policy_id = policy.id,
                        .catalog_epoch = policy.catalog_epoch,
                        .state = if (published) .published else .reserved,
                        .installation = if (published) digest else null,
                    } };
                    return std.json.Stringify.valueAlloc(alloc, progress, .{});
                },
                else => return error.TestUnexpectedResult,
            }
        }
    };
    var fixture: Fixture = .{};
    var api = server_mod.ApiHttpServer.init(a, .{ .sql_catalog_session_authority = true, .managed_grant_secret = "test-only" }, .{
        .ptr = &fixture,
        .vtable = &.{ .status = undefined, .system_catalog = Fixture.call },
    }, null, null);
    defer api.deinit();
    const Fence = local.storage_pessimistic_lock_authority.CommandFence;
    const fence: Fence = .{
        .backend = .{ .id = @splat(2), .incarnation = @splat(0x11), .fence = 1 },
        .command = .{ .sequence = 1, .nonce = @splat(3), .executor = @splat(4) },
        .database = domain.default_database_id,
        .principal = @splat(8),
        .standalone = false,
    };
    var identity: ?server_mod.AuthenticatedIdentity = null;
    var adapter: @import("../execution/execution.zig").Adapter = .{
        .server = &api,
        .identity = &identity,
        .context = .{ .sql_command_fence = &fence },
        .database = domain.default_database_name,
        .namespace = domain.default_namespace_name,
    };
    const grant = "'{\"field\":\"notes\",\"read_role\":\"11111111111111111111111111111111\",\"write_role\":\"22222222222222222222222222222222\",\"decrypt_role\":\"33333333333333333333333333333333\"}'";
    const sql = "CREATE TABLE records (notes BYTEA NOT NULL) WITH (antfly.storage_mode='protected_relational', antfly.managed_encryption=" ++ grant;
    const primary = ", antfly.primary_key_policy='03030303030303030303030303030303'";
    const enrollment = "04040404040404040404040404040404";
    const compiler = local.sql_compiler;
    try std.testing.expectError(error.SqlInvalidParameterValue, compiler.compile(a, sql ++ primary ++ ")", .{}));
    try std.testing.expectError(error.SqlInvalidParameterValue, compiler.compile(a, sql ++ primary ++ ", antfly.enrollment_id='bad')", .{}));
    var compiled = try compiler.compile(a, sql ++ primary ++ ", antfly.enrollment_id='" ++ enrollment ++ "')", .{});
    defer compiled.deinit();

    var first = try local.sql_runtime.execute(a, adapter.backend(), &compiled, &.{}, .{});
    defer first.deinit();
    try std.testing.expectEqualStrings("DDL PENDING", first.output.command_tag);
    const pending_receipt = first.output.ddl_receipt.?;
    try std.testing.expectEqual(.pending, pending_receipt.state);
    try std.testing.expectEqualStrings(enrollment, pending_receipt.idempotency_key.?);
    try std.testing.expect(pending_receipt.managed_installation_digest == null);
    var second = try local.sql_runtime.execute(a, adapter.backend(), &compiled, &.{}, .{});
    defer second.deinit();
    try std.testing.expectEqualStrings("CREATE TABLE", second.output.command_tag);
    const ready = second.output.ddl_receipt.?;
    try std.testing.expectEqual(.ready, ready.state);
    try std.testing.expectEqualStrings(pending_receipt.table_id, ready.table_id);
    try std.testing.expectEqualStrings(&std.fmt.bytesToHex(Fixture.digest, .lower), ready.managed_installation_digest.?);
    try std.testing.expectEqual(@as(usize, 2), fixture.reserved);
    fixture.mismatch = true;
    try std.testing.expectError(error.SqlMutationOutcomeUnknown, local.sql_runtime.execute(a, adapter.backend(), &compiled, &.{}, .{}));
}
