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

//! Prepared ordinary DDL and authorization-bound recovery on the native journal.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const domain = local.system_catalog_domain;
const http = @import("antfly_source_root").antfly_sources.http_server;
const native = @import("../../../system_catalog/catalog_mutations.zig");
const common = @import("../recovery/catalog_recovery.zig");
const A = std.mem.Allocator;
const Context = local.api_operation.RequestContext;
const base64 = std.base64.url_safe_no_pad;
const Command = @import("../../../metadata/storage/raft_apply_contract.zig").SystemCatalogCommand;
pub const Token = struct { version: u8 = 11, kind: common.Receipt.Kind, request: native.Observation };

fn kind(target: native.Target) common.Receipt.Kind {
    return switch (target.kind) {
        .table => .table,
        .view => .view,
        .routine => .procedure,
        .database => .database,
        .namespace => .namespace,
        .tablespace => .tablespace,
        .query_source => .query_source,
        .collation => .collation,
        .publication => .publication,
        .subscription => .subscription,
        else => unreachable,
    };
}
fn operation(target: native.Target) common.Receipt.Operation {
    return switch (target.action) {
        .create => .create,
        .drop => .drop,
        .rename => .rename,
        .comment, .set_tablespace, .set_definition, .alter => .alter,
    };
}
pub fn authorize(server: *http.ApiHttpServer, identity: ?http.AuthenticatedIdentity, a: A, target: native.Target) !void {
    try target.validateLabels();
    if (server.cfg.auth_enabled and identity == null) return error.Forbidden;
    const routes = @import("../../../system_catalog/routes.zig");
    const resource = try routes.resourceNameAlloc(a, .{ .kind = target.kind, .database = target.database, .namespace = target.namespace, .name = target.name });
    defer a.free(resource);
    if (!try http.resourcePermissionCurrentlyAllowed(identity, routes.permissionKind(target.kind), resource, .admin)) return error.Forbidden;
}
fn authorizeInContext(server: *http.ApiHttpServer, identity: ?http.AuthenticatedIdentity, context: Context, a: A, target: native.Target) !void {
    if (server.cfg.auth_enabled and identity == null) return error.Forbidden;
    if (target.kind == .namespace and context.sql_command_fence != null) if (context.sql_relation_owner) |owner| {
        try owner.validate();
        var buffer: [72]u8 = undefined;
        if (std.mem.eql(u8, target.name, try owner.namespace(&buffer))) return;
    };
    return authorize(server, identity, a, target);
}

fn withToken(a: A, request: native.Observation, token: []const u8) !common.Receipt {
    const database = try a.dupe(u8, request.target.database);
    errdefer a.free(database);
    const namespace = try a.dupe(u8, request.target.namespace);
    errdefer a.free(namespace);
    const name = try a.dupe(u8, request.target.name);
    const diagnostic = local.sql_errors.describe(error.SqlMutationOutcomeUnknown);
    return .{ .kind = kind(request.target), .operation = operation(request.target), .database = database, .namespace = namespace, .name = name, .recovery_token = token, .diagnostic = .{ .code = diagnostic.code, .message = diagnostic.message, .retryable = false } };
}
pub fn newReceipt(a: A, scratch: A, request: native.Observation) !common.Receipt {
    try request.validate();
    const json = try std.json.Stringify.valueAlloc(scratch, Token{ .kind = kind(request.target), .request = request }, .{});
    defer scratch.free(json);
    const size = base64.Encoder.calcSize(json.len);
    if (size > common.max_token_bytes) return error.InvalidSqlRecoveryToken;
    const token = try a.alloc(u8, size);
    errdefer a.free(token);
    _ = base64.Encoder.encode(token, json);
    return withToken(a, request, token);
}
pub fn decodeOutcome(a: A, bytes: []const u8, request: native.Observation) ?native.Outcome {
    request.validate() catch return null;
    var parsed = record_reader.parseFromSlice(?native.Outcome, a, bytes, .{}) catch return null;
    defer parsed.deinit();
    const outcome = parsed.value orelse return null;
    if (request.target.kind == .subscription) {
        switch (outcome) {
            .pending => return null,
            .rejected => {},
            .success => |result| {
                result.validate() catch return null;
                const revision = request.expected_revision + @as(u64, if (result.no_op) 0 else request.revision_delta);
                if (result.revision != revision or result.lock_effect != null or result.cascade_notice != null) return null;
                // A subscription owns its generation independently of the
                // catalog. DROP can first retain the definition for draining.
                const valid = switch (request.target.action) {
                    .create => !result.no_op and result.removed == 0 and result.identity != null and result.identity.?.generation == 1,
                    .alter => result.removed == 0 and result.identity != null,
                    .drop => if (result.identity != null)
                        !result.no_op and result.removed == 0
                    else
                        result.removed == @intFromBool(!result.no_op),
                    else => false,
                };
                if (!valid) return null;
            },
        }
        return outcome;
    }
    if (request.target.kind == .publication) {
        switch (outcome) {
            .pending => |pending| {
                pending.validate() catch return null;
                if (pending.work != .publication or pending.revision != request.expected_revision + request.revision_delta or
                    !pending.matchesIncarnation(request.admission.incarnation) or
                    !std.mem.eql(u8, &pending.work.publication.operation, &request.admission.request.nonce)) return null;
            },
            .success => |result| {
                result.validate() catch return null;
                const drop = request.target.action == .drop;
                if (result.no_op) {
                    if (!drop or result.revision != request.expected_revision or result.identity != null or result.removed != 0) return null;
                } else if (result.revision <= request.expected_revision + request.revision_delta or
                    drop != (result.identity == null) or result.removed != @intFromBool(drop)) return null;
            },
            .rejected => {},
        }
        return outcome;
    }
    if (outcome == .pending) {
        const pending = outcome.pending;
        pending.validate() catch return null;
        if (pending.work != .policy_pair or request.target.kind != .table or request.target.action != .alter or
            pending.work.policy_pair.table_id != request.target.table_id or pending.revision != request.expected_revision + request.revision_delta or
            !pending.matchesIncarnation(request.admission.incarnation)) return null;
    }
    if (outcome == .success) {
        const result = outcome.success;
        result.validate() catch return null;
        const noop = request.target.kind == .view and request.target.action == .drop and result.no_op;
        if (noop and result.identity != null) return null;
        if (result.revision != request.expected_revision + @as(u64, if (noop) 0 else request.revision_delta) or result.removed != @intFromBool(request.target.action == .drop and !noop) or (result.no_op and !noop) or result.lock_effect != null or result.cascade_notice != null) return null;
        if (!noop and (request.target.action == .drop or request.target.kind == .table) != (result.identity == null)) return null;
        if (result.identity) |identity| if (request.target.kind != .view and identity.generation != result.revision) return null;
    }
    return outcome;
}
fn complete(receipt: *common.Receipt, request: native.Observation, outcome: native.Outcome) void {
    common.complete(receipt, outcome);
    if (outcome == .pending and outcome.pending.work == .policy_pair) {
        // Catalog allocator identity is the logical SQL OID. Public table
        // receipts retain the physical table identity carried by this request.
        receipt.object_id = request.target.table_id;
    }
    if (outcome == .success and request.target.kind == .table and request.target.action != .drop and request.target.table_id != 0) {
        receipt.object_id = request.target.table_id;
        receipt.generation = outcome.success.revision;
    }
}
var receipt_diagnostics: local.api_bounded_diagnostic_gate.Gate = .{};

/// A reply can be lost while the submitted command is still in flight.
/// Poll only its exact journal identity. A missing entry is never a
/// rejection, even after all observation attempts have been used.
pub fn observe(server: *http.ApiHttpServer, identity: ?http.AuthenticatedIdentity, context: Context, a: A, request: native.Observation) ?native.Outcome {
    return readReceipt(server, identity, context, a, request, .after_submission) catch |err| {
        if (receipt_diagnostics.admit(@import("antfly_platform").time.monotonicNs()))
            std.log.warn("SQL catalog receipt unresolved kind={s} action={s} err={s}", .{ @tagName(request.target.kind), @tagName(request.target.action), @errorName(err) });
        return null;
    };
}

fn readReceipt(server: *http.ApiHttpServer, identity: ?http.AuthenticatedIdentity, context: Context, a: A, request: native.Observation, mode: enum { after_submission, status }) !native.Outcome {
    const ddl_read = @import("ddl_read.zig");
    var private = context;
    private.setting_admin = true;
    // Absence and transient read failures share a single caller budget.
    // Explicit status requests return the first authoritative absence.
    const max_attempts = 3;
    for (0..max_attempts) |attempt| {
        try context.ensureActive();
        try authorizeInContext(server, identity, context, a, request.target);
        const failure = if (server.source.systemCatalog(a, private, .{ .sql_catalog_outcome = request })) |bytes| blk: {
            defer a.free(bytes);
            if (!std.mem.eql(u8, bytes, "null"))
                return decodeOutcome(a, bytes, request) orelse error.InvalidCatalogReceipt;
            if (mode == .status) return error.CatalogReceiptAbsent;
            break :blk error.CatalogReceiptAbsent;
        } else |err| blk: {
            if (!ddl_read.retryable(err)) return err;
            break :blk err;
        };
        if (attempt + 1 == max_attempts) return failure;
        if (try context.remainingTimeoutMs()) |ms| if (ms <= ddl_read.pause_ms) return failure;
        try ddl_read.pause(server, context);
    }
    unreachable;
}

pub fn recoverIfOrdinary(server: *http.ApiHttpServer, identity: ?http.AuthenticatedIdentity, context: Context, a: A, encoded: []const u8) !?common.Receipt {
    if (encoded.len == 0 or encoded.len > common.max_token_bytes) return error.InvalidSqlRecoveryToken;
    var region: std.heap.ArenaAllocator = .init(a);
    defer region.deinit();
    const scratch = region.allocator();
    const size = base64.Decoder.calcSizeForSlice(encoded) catch return error.InvalidSqlRecoveryToken;
    const bytes = try scratch.alloc(u8, size);
    base64.Decoder.decode(bytes, encoded) catch return error.InvalidSqlRecoveryToken;
    const header = record_reader.parseFromSliceLeaky(struct { version: u8 }, scratch, bytes, .{ .ignore_unknown_fields = true }) catch return error.InvalidSqlRecoveryToken;
    if (header.version != 11) return null;
    const token = record_reader.parseFromSliceLeaky(Token, scratch, bytes, .{ .allocate = .alloc_always }) catch return error.InvalidSqlRecoveryToken;
    token.request.validate() catch return error.InvalidSqlRecoveryToken;
    if (token.kind != kind(token.request.target)) return error.InvalidSqlRecoveryToken;
    try authorizeInContext(server, identity, context, scratch, token.request.target);
    const owned = try a.dupe(u8, encoded);
    errdefer a.free(owned);
    var receipt = try withToken(a, token.request, owned);
    if (readReceipt(server, identity, context, scratch, token.request, .status) catch null) |outcome| complete(&receipt, token.request, outcome);
    return receipt;
}

pub const Reply = struct {
    legacy: ?[]u8 = null,
    receipt: ?common.Receipt = null,
    table_id: u64 = 0,
    table_id_text: ?[]u8 = null,
    unknown: bool = false,
    pending: bool = false,
    pub fn takeReceipt(self: *@This()) ?common.Receipt {
        const receipt = self.receipt;
        self.receipt = null;
        return receipt;
    }
    pub fn takeTableId(self: *@This()) ?[]u8 {
        const text = self.table_id_text;
        self.table_id_text = null;
        return text;
    }
    pub fn deinit(self: *@This(), a: A) void {
        if (self.table_id_text) |text| a.free(text);
        if (self.legacy) |bytes| a.free(bytes);
        if (self.receipt) |receipt| receipt.deinit(a);
        self.* = undefined;
    }
};
pub fn submit(server: *http.ApiHttpServer, identity: ?http.AuthenticatedIdentity, context: Context, allocators: local.sql_catalog.DdlAllocators, request: domain.Request) !Reply {
    return submitIntent(server, identity, context, allocators, request, null, null, null);
}
pub fn submitView(server: *http.ApiHttpServer, identity: ?http.AuthenticatedIdentity, context: Context, allocators: local.sql_catalog.DdlAllocators, view: @import("../../../system_catalog/views.zig").Request) !Reply {
    return submitIntent(server, identity, context, allocators, .{ .mutation = @import("../../../system_catalog/views.zig").command(view).mutation }, view, null, null);
}
pub fn submitRelation(server: *http.ApiHttpServer, identity: ?http.AuthenticatedIdentity, context: Context, allocators: local.sql_catalog.DdlAllocators, intent: @import("../../../system_catalog/relations.zig").Intent) !Reply {
    try intent.validate();
    const relation = @import("../../../system_catalog/relations.zig");
    return submitIntent(server, identity, context, allocators, .{ .mutation = relation.mutation(intent.guard(), intent.action()) }, null, intent, null);
}
pub fn submitSecurityLabel(server: *http.ApiHttpServer, identity: ?http.AuthenticatedIdentity, context: Context, allocators: local.sql_catalog.DdlAllocators, intent: @import("../../../system_catalog/security_labels.zig").Intent) !Reply {
    return submitIntent(server, identity, context, allocators, .{ .mutation = intent.mutation() }, null, null, intent);
}
fn submitIntent(server: *http.ApiHttpServer, identity: ?http.AuthenticatedIdentity, context: Context, allocators: local.sql_catalog.DdlAllocators, request: domain.Request, view: ?@import("../../../system_catalog/views.zig").Request, relation: ?@import("../../../system_catalog/relations.zig").Intent, security_label: ?@import("../../../system_catalog/security_labels.zig").Intent) !Reply {
    // Generated labels are compiler placeholders, not public constraint/index
    // identities. The existing native preparation and atomic admission select
    // namespace-aware names even for connectionless statements.
    // A concurrent catalog mutation can supersede the last-command marker before
    // the CREATE DATABASE caller sees it. Use the retained operation receipt
    // when this distributed ingress can authorize the journal RPCs.
    const journal_database_create = request.mutation.kind == .database and
        request.mutation.action == .create and server.cfg.deployment_mode == .distributed and
        server.cfg.effectiveSettingAuthority() != null;
    if (!journal_database_create and context.sql_command_fence == null and view == null and relation == null and security_label == null and request.mutation.kind != .collation and request.mutation.kind != .subscription and request.generated_constraint_names.len == 0) return .{ .legacy = try server.source.systemCatalog(allocators.result, context, .{ .mutate = request }) };
    var region: std.heap.ArenaAllocator = .init(allocators.scratch);
    defer region.deinit();
    const scratch = region.allocator();
    var private = context;
    private.setting_admin = true;
    private.sql_selinux_ingress = null;
    try authorizeInContext(server, identity, context, scratch, .{ .kind = request.mutation.kind, .action = request.mutation.action, .database = request.mutation.database, .namespace = request.mutation.namespace, .name = request.mutation.name, .table_id = 0 });
    const io = server.sharedApiIo() orelse return error.UnsupportedSqlExecution;
    var nonce: [16]u8 = undefined;
    try io.randomSecure(&nonce);
    const command_fence = if (context.sql_command_fence) |fence| @as(?@import("../../../system_catalog/command_fence.zig").Fence, fence.*) else null;
    const bytes = server.source.systemCatalog(scratch, private, .{ .sql_catalog_prepare = .{ .request = request, .nonce = nonce, .command_fence = command_fence, .view = view, .relation = relation, .security_label = security_label } }) catch |err| {
        // HA can allocate ordinary CREATE names atomically under its catalog
        // lock. This RPC only prepared a command and has no durable effects.
        if (err == error.UnsupportedSqlExecution and server.cfg.deployment_mode == .standalone and
            command_fence == null and request.mutation.kind == .table and request.mutation.action == .create and
            request.generated_constraint_names.len != 0 and request.column_sequences.len == 0 and request.creation_sources.len == 0)
            return .{ .legacy = try server.source.systemCatalog(allocators.result, context, .{ .mutate = request }) };
        return err;
    };
    const command = if (security_label != null and std.mem.eql(u8, security_label.?.provider orelse "", "selinux")) kernel: {
        const signer = context.sql_selinux_ingress orelse return error.SecurityLabelProviderNotLoaded;
        const security = @import("../../../system_catalog/security_labels.zig");
        const challenge = try record_reader.parseFromSliceLeaky(security.SelinuxChallenge, scratch, bytes, .{});
        const admission = challenge.admission.request;
        if (!std.mem.eql(u8, &admission.nonce, &nonce) or !std.meta.eql(admission.command_fence, command_fence)) return error.InvalidCatalogMutation;
        const tag = "antfly:security-label-intent:v1";
        if (!std.mem.eql(u8, &try native.canonicalDigest(tag, challenge.prepared.intent), &try native.canonicalDigest(tag, security_label.?))) return error.InvalidCatalogMutation;
        try context.ensureActive();
        const approval = signer.approve(signer.ptr, scratch, challenge.authority, try challenge.cut()) catch |err| switch (err) {
            error.SelinuxAdmissionChanged => return error.CatalogGenerationChanged,
            error.SelinuxUnavailable => return error.SecurityLabelProviderNotLoaded,
            error.SelinuxDenied, error.InvalidSelinuxApproval, error.SelinuxPeerUnavailable => return error.Forbidden,
            else => return err,
        };
        break :kernel try challenge.finish(approval);
    } else try record_reader.parseFromSliceLeaky(Command, scratch, bytes, .{});
    if ((command.sql_collation_ddl != null) != (request.mutation.kind == .collation)) return error.InvalidCatalogMutation;
    if ((command.sql_subscription_ddl != null) != (request.mutation.kind == .subscription)) return error.InvalidCatalogMutation;
    const observation = try native.observation(scratch, command);
    if (request.creation_revision orelse request.collation_revision) |revision| if (observation.expected_revision != revision) return error.CatalogGenerationChanged;
    if (view) |requested| if (observation.expected_revision != requested.expected_revision) return error.InvalidCatalogMutation;
    if (relation) |requested| {
        const prepared = command.sql_relation orelse return error.InvalidCatalogMutation;
        if (!try prepared.matches(requested)) return error.InvalidCatalogMutation;
    } else if (command.sql_relation != null) return error.InvalidCatalogMutation;
    if (security_label) |requested| {
        const actual = (command.sql_security_label orelse return error.InvalidCatalogMutation).intent;
        const digest = native.canonicalDigest;
        if (!std.mem.eql(u8, &try digest("antfly:security-label-intent:v1", actual), &try digest("antfly:security-label-intent:v1", requested))) return error.InvalidCatalogMutation;
    } else if (command.sql_security_label != null) return error.InvalidCatalogMutation;
    // A faulty/foreign preparer cannot redirect permission or recovery labels.
    if (!try native.matchesViewIntent(scratch, command.sql_view, if (view) |value| value.mutation else null)) return error.InvalidCatalogMutation;
    if (!try native.matchesIntent(scratch, command.mutation, request.mutation) or !std.mem.eql(u8, &observation.admission.request.nonce, &nonce) or !std.meta.eql(observation.admission.request.command_fence, command_fence)) return error.InvalidCatalogMutation;
    if (request.physical_name) |name| if (!std.mem.eql(u8, name, command.mutation.storage_name)) return error.InvalidCatalogMutation;
    try authorizeInContext(server, identity, context, scratch, observation.target);
    var receipt = try newReceipt(allocators.result, scratch, observation);
    errdefer receipt.deinit(allocators.result);
    const table_id_text = if (request.mutation.kind == .table and request.mutation.action == .create) try std.fmt.allocPrint(allocators.result, "{d}", .{observation.target.table_id}) else null;
    errdefer if (table_id_text) |text| allocators.result.free(text);
    try context.ensureActive();
    const reply = try common.submitJournaled(server.source, scratch, private, .{ .sql_catalog_mutate = command });
    var outcome = if (reply) |value| decodeOutcome(scratch, value, observation) else null;
    if (outcome == null) outcome = observe(server, identity, context, scratch, observation);
    if (outcome) |known| {
        // A retained native refusal proves that this schema owner was never
        // changed, even though its rejection record crossed consensus.
        if (known == .rejected and relation != null and relation.?.action() == .alter) if (context.sql_completion_submission) |submitted| {
            submitted.* = false;
        };
        if (known == .pending and known.pending.work == .policy_pair) {
            complete(&receipt, observation, known);
            return .{ .receipt = receipt, .table_id = observation.target.table_id, .table_id_text = table_id_text, .pending = true };
        }
        _ = try known.result();
        complete(&receipt, observation, known);
        return .{ .receipt = receipt, .table_id = observation.target.table_id, .table_id_text = table_id_text };
    }
    return .{ .receipt = receipt, .table_id = observation.target.table_id, .table_id_text = table_id_text, .unknown = true };
}
