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

//! One admission and response path for system catalog RPCs, including the
//! bounded binary endpoints. Authenticate and bind authority before calling
//! the owner. Once the call can submit, keep the outcome conservative.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const system_catalog = @import("antfly_local_sources").system_catalog_domain;
const httpx = @import("httpx");
const metadata_authority = @import("authority.zig");
const operation = @import("antfly_local_sources").api_operation;
const raft_mutation_forwarding = @import("../api/raft_mutation_forwarding.zig");
const http_common = @import("antfly_local_sources").common_http_http_common;
const api_table_catalog = @import("../api/table_catalog.zig");
const routes = @import("http_routes.zig");

var schema_admission_diagnostics: @import("antfly_local_sources").api_bounded_diagnostic_gate.Gate = .{};
var journal_admission_diagnostics: @import("antfly_local_sources").api_bounded_diagnostic_gate.Gate = .{};
var checkpoint_admission_diagnostics: @import("antfly_local_sources").api_bounded_diagnostic_gate.Gate = .{};

pub fn serve(self: *const @import("http_server.zig").MetadataHttpServer, ctx: *httpx.Context, transport: enum { json, schema, retirement, scope, population }) !httpx.Response {
    const raw_population = transport == .population;
    const raw_scope = transport == .scope;
    const raw_schema = transport == .schema;
    const raw_retirement = transport == .retirement;
    try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_proposed);
    const body = (try ctx.body()) orelse return ctx.status(400).text("missing body");
    const Call = @import("../system_catalog/server_call.zig").Call;
    const ledger = @import("schema_validation/ledger.zig");
    const maximum: usize = if (raw_population) @import("query_population_job.zig").max_command_bytes else if (raw_scope) @import("retirement/scope/wire.zig").max_command_bytes else if (raw_retirement) @import("retirement/table/ledger.zig").max_command_bytes else if (raw_schema) (if (ledger.requiresAdmissionAuthority(body)) ledger.max_command_bytes else ledger.max_control_command_bytes) else system_catalog.max_command_bytes;
    if (body.len > maximum) return ctx.status(413).text("catalog request too large");
    var parsed: ?std.json.Parsed(Call) = null;
    defer if (parsed) |*value| value.deinit();
    var scope: ?std.json.Parsed(@import("retirement/scope/wire.zig").Request) = null;
    defer if (scope) |*value| value.deinit();
    var population: ?std.json.Parsed(@import("query_population_job.zig").Request) = null;
    defer if (population) |*value| value.deinit();
    const input: Call = if (raw_population) blk: {
        if (!std.mem.eql(u8, ctx.header("content-type") orelse "", "application/octet-stream")) return ctx.status(415).text("population admission requires raw transport");
        population = record_reader.parseFromSlice(@import("query_population_job.zig").Request, ctx.allocator, body, .{}) catch return ctx.status(400).text("invalid population job control");
        if (!population.?.value.isMutation()) return ctx.status(415).text("population observations require catalog read transport");
        break :blk .{ .query_population_job = population.?.value };
    } else if (raw_scope) blk: {
        if (!std.mem.eql(u8, ctx.header("content-type") orelse "", "application/octet-stream")) return ctx.status(415).text("lifecycle submission requires raw transport");
        scope = record_reader.parseFromSlice(@import("retirement/scope/wire.zig").Request, ctx.allocator, body, .{}) catch return ctx.status(400).text("invalid scope retirement");
        break :blk .{ .scope_retirement_submit = scope.?.value };
    } else if (raw_retirement) blk: {
        if (!std.mem.eql(u8, ctx.header("content-type") orelse "", "application/octet-stream")) return ctx.status(415).text("lifecycle submission requires raw transport");
        break :blk .{ .table_retirement_submit = body };
    } else if (raw_schema) blk: {
        if (!std.mem.eql(u8, ctx.header("content-type") orelse "", "application/octet-stream"))
            return ctx.status(415).text("schema validation requires binary transport");
        break :blk .{ .schema_validation_submit = body };
    } else blk: {
        parsed = record_reader.parseFromSlice(Call, ctx.allocator, body, .{}) catch return ctx.status(400).text("invalid catalog request");
        switch (parsed.?.value.wire()) {
            .catalog, .store_bound => {},
            else => return ctx.status(415).text("catalog operation requires its dedicated transport"),
        }
        break :blk parsed.?.value;
    };
    // Ticket pages name a physical store. The shared service/read grant
    // authenticates a node, not that store, so admitting this call would
    // let one node enumerate another store's retirement work. Keep the
    // transport closed until store-bound principal verification exists.
    if (input.wire() == .store_bound)
        return ctx.status(501).text("store-bound initial FK retirement reads are not active");
    // This transport authenticates the calling service, not a setting
    // administrator. Never infer an admin grant from request JSON.
    const authority = @import("../system_catalog/setting_authority.zig");
    const admin_grant = input.requiresAdministrativeGrant();
    if (input.serviceToken().rejection()) |reason| {
        if (ctx.header(@import("../api/internal_service_auth.zig").header_name) == null)
            return ctx.status(403).text(reason);
    }
    if (admin_grant or input.requiresSettingAuthorityReadGrant()) {
        if (ctx.header(@import("../api/internal_service_auth.zig").header_name) == null) return ctx.status(403).text("setting authority requires an authenticated service");
        authority.verify(
            self.setting_authority_secret orelse return ctx.status(403).text("setting authority unavailable"),
            self.setting_authority_issuer orelse return ctx.status(403).text("setting authority unavailable"),
            if (admin_grant) .admin else .read,
            body,
            @intCast(@divFloor(std.Io.Clock.real.now(ctx.io).nanoseconds, std.time.ns_per_s)),
            ctx.header(authority.header_name) orelse return ctx.status(403).text("setting authority grant required"),
        ) catch return ctx.status(403).text("invalid setting authority grant");
    }
    // A signed administrator grant cannot substitute for a local
    // scheduler's assignment. Refuse while the response still proves
    // that no command was submitted.
    if (input.policy().requiresLocalAssignment()) return ctx.status(403).text("local catalog work assignment required");
    const forwarding = (raft_mutation_forwarding.parseValues(
        ctx.header(routes.Routes.raft_mutation_remaining_ms_header),
        ctx.header(routes.Routes.raft_mutation_forwards_remaining_header),
        ctx.header(routes.Routes.raft_mutation_campaign_allowed_header),
        .{ .max_remaining_ms = raft_mutation_forwarding.max_remaining_ms, .max_forwards = raft_mutation_forwarding.max_forwards },
    ) catch return ctx.status(400).text("invalid forwarding context")) orelse return ctx.status(400).text("missing forwarding context");
    var context = systemCatalogRequestContext(ctx, forwarding.remaining_ms);
    context.setting_admin = admin_grant;
    input.bindVerifiedAuthority(&context);
    // Reject malformed private lookups before reading the catalog identity
    // or asking the metadata owner to establish a quorum cut.
    if (input == .resolve_many) input.authorizeDelegation(context) catch |err|
        return ctx.status(system_catalog.httpStatus(err)).text(@errorName(err));
    const callback = self.source.vtable.system_catalog orelse return ctx.status(426).text("catalog upgrade required");
    // Existing data servers read the catalog identity headers on resolver
    // mutations. Keep those headers during rolling data-server upgrades.
    const identity_reader = if (!input.isMutation() or input.policy().mutation_identity)
        self.source.vtable.catalog_identity orelse return ctx.status(426).text("catalog identity upgrade required")
    else
        null;
    var timing: operation.CatalogTiming = .{};
    if (input == .resolve_many and std.mem.eql(u8, ctx.header(operation.CatalogTiming.header) orelse "", "1"))
        context.catalog_timing = &timing;
    const owner_span = operation.CatalogTiming.begin(context.catalog_timing, "owner_ns");
    const first_identity = operation.CatalogTiming.begin(context.catalog_timing, "identity_ns");
    const read_identity = if (identity_reader) |read| read(self.source.ptr) catch |err|
        return ctx.status(system_catalog.httpStatus(err)).text(@errorName(err)) else null;
    first_identity.stop();
    // Reject unsigned enrollment while the response still proves that
    // no catalog owner was invoked. Older commands remain replayable.
    if (input == .store_root_enroll and input.store_root_enroll.mldsa87 == null)
        return ctx.status(400).text("InvalidStoreRootEnrollment");
    // An exact catalog receipt is read behind the backend's linearizable
    // read barrier. A follower can serve it without proposal authority.
    if (input.policy().consistency == .authoritative)
        self.source.preflightTableMutationAuthority() catch |err| return metadataMutationError(ctx, err);
    var submitted = false;
    context.sql_completion_submission = &submitted;
    var compare_rejected = false;
    if (input == .resolver_authority_mutate) context.catalog_compare_rejected = &compare_rejected;
    var scope_supersession_ready = false;
    if (input == .sql_prepared_read) context.sql_scope_supersession_ready = &scope_supersession_ready;
    var sequence_decoder_ready = false;
    if (input == .sql_sequence_snapshot) context.sql_sequence_decoder_ready = &sequence_decoder_ready;
    // Default to unknown before invoking an owner. Any later allocation
    // failure must not preserve a stale not-proposed response header.
    try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_unknown);
    if (input.isMutation() and !input.tracksSQLSubmission()) context.markSQLSubmission();
    const checkpoint = input == .change_managed_checkpoint;
    const journaled = input == .sql_catalog_mutate;
    const start_ns = if (raw_schema or checkpoint or journaled) @import("antfly_platform").time.monotonicNs() else 0;
    const response = callback(self.source.ptr, ctx.allocator, context, input) catch |err| {
        // Report the stage of a failed journaled DDL request without
        // exposing object names, labels, SQL text or recovery tokens.
        if (journaled and err != error.MetadataMutationNotApplied) {
            const now = @import("antfly_platform").time.monotonicNs();
            if (journal_admission_diagnostics.admit(now))
                std.log.warn("SQL catalog mutation interrupted submitted={} budget_ms={d} elapsed_ms={d} err={s}", .{
                    submitted, forwarding.remaining_ms, (now -| start_ns) / std.time.ns_per_ms, @errorName(err),
                });
        }
        if (raw_schema) {
            const now = @import("antfly_platform").time.monotonicNs();
            if (schema_admission_diagnostics.admit(now))
                std.log.warn("schema validation admission deferred submitted={} budget_ms={d} elapsed_ms={d} err={s}", .{
                    submitted, forwarding.remaining_ms, (now -| start_ns) / std.time.ns_per_ms, @errorName(err),
                });
        }
        // The operator sees an unknown outcome for both an interrupted RPC
        // and an unavailable proof. Retain the local reason and elapsed
        // budget without logging a signed command or any voter material.
        if (checkpoint and system_catalog.httpStatus(err) >= 500) {
            const now = @import("antfly_platform").time.monotonicNs();
            if (checkpoint_admission_diagnostics.admit(now))
                std.log.warn("managed checkpoint catalog deferred err={s} budget_ms={d} elapsed_ms={d}", .{
                    @errorName(err), forwarding.remaining_ms, (now -| start_ns) / std.time.ns_per_ms,
                });
        }
        if (err == error.MetadataMutationNotApplied) return metadataMutationError(ctx, err);
        if (compare_rejected and (err == error.CatalogGenerationChanged or err == error.ResolverCurationConflict)) {
            try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_applied);
            return ctx.status(409).text(@errorName(err));
        }
        if (!submitted) {
            try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_proposed);
            // A stale snapshot is a routing failure only while the
            // owner can prove this request never reached proposal.
            if (metadata_authority.isRetryableError(err)) return ctx.status(503).text(@errorName(err));
        } else if (input == .mutate) {
            std.log.warn("catalog mutation failed after possible submission kind={s} action={s} err={s}", .{ @tagName(input.mutate.mutation.kind), @tagName(input.mutate.mutation.action), @errorName(err) });
        }
        return ctx.status(system_catalog.httpStatus(err)).text(@errorName(err));
    };
    defer ctx.allocator.free(response);
    if (read_identity) |before| {
        const second_identity = operation.CatalogTiming.begin(context.catalog_timing, "identity_ns");
        const after = identity_reader.?(self.source.ptr) catch |err|
            return ctx.status(system_catalog.httpStatus(err)).text(@errorName(err));
        second_identity.stop();
        if (!std.meta.eql(before, after))
            return ctx.status(503).text("metadata identity changed during catalog read");
        if (context.catalog_timing) |profile| {
            owner_span.stop();
            var buffer: operation.CatalogTiming.Buffer = undefined;
            // Diagnostics cannot invalidate an otherwise complete read.
            ctx.setHeader(operation.CatalogTiming.header, profile.encode(&buffer)) catch {};
        }
        const incarnation = after.metadata_incarnation;
        // Header insertion owns its copy; avoid leaking temporary values
        // when the HTTP context uses a general-purpose allocator.
        var group_buf: [20]u8 = undefined;
        try ctx.setHeader("x-antfly-catalog-metadata-group", try std.fmt.bufPrint(&group_buf, "{d}", .{after.metadata_group_id}));
        try ctx.setHeader("x-antfly-catalog-metadata-incarnation", &incarnation);
        // Only acknowledge a completed, identity-stable read. A QuePaxa
        // owner has checked the complete live membership at this cut.
        if (input.requiresSqlSnapshotCapability()) try ctx.setHeader(@import("http_client.zig").MetadataHttpClient.sql_snapshot_header, if (self.source.quorum_ranked_sql) "2" else "1");
        if (scope_supersession_ready) try ctx.setHeader(@import("http_client.zig").MetadataHttpClient.sql_scope_supersession_header, "1");
        if (sequence_decoder_ready) try ctx.setHeader(@import("http_client.zig").MetadataHttpClient.sql_sequence_decoder_header, "1");
    }
    try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_committed);
    try ctx.setHeader("content-type", input.responseContentType());
    if (input.isSchemaValidationCall() or input == .transaction_session_read) try ctx.setHeader("cache-control", "no-store");
    _ = ctx.response.body(response);
    return ctx.response.build();
}

pub fn requestContext(ctx: *httpx.Context) operation.RequestContext {
    return .{
        .cancellation = if (ctx.cancellation != null or ctx.cancellation_probe != null) .{
            .ptr = ctx,
            .is_cancelled_fn = struct {
                fn call(raw: *const anyopaque) bool {
                    const context: *const httpx.Context = @ptrCast(@alignCast(raw));
                    return context.isCancellationRequested();
                }
            }.call,
        } else .none,
        .request_id = ctx.header("x-request-id") orelse "",
        // The ingress cutoff is meaningful only on its originating clock.
        // Handlers that tightened it to platform time already cleared the I/O.
        .deadline_ns = ctx.application_deadline_ns,
        .deadline_io = if (ctx.application_deadline_io) |io| @import("antfly_runtime_abi").io_abi.Borrow.init(&io) else null,
    };
}

pub fn systemCatalogRequestContext(ctx: *httpx.Context, remaining_ms: u32) operation.RequestContext {
    var context = requestContext(ctx);
    const clock = api_table_catalog.RoutingBudget.initIo(null, ctx.io);
    const forwarded_deadline = clock.nowNs() +| @as(u64, remaining_ms) * std.time.ns_per_ms;
    const admitted = clock.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
    context.deadline_ns = @min(forwarded_deadline, admitted orelse forwarded_deadline);
    context.deadline_io = clock.io;
    return context;
}

pub fn metadataReadError(ctx: *httpx.Context, err: anyerror) !httpx.Response {
    if (metadata_authority.isRetryableError(err)) {
        try ctx.setHeader("Retry-After", "1");
        try ctx.setHeader(http_common.metadata_not_leader_header, http_common.metadata_not_leader_value);
        return ctx.status(503).text(metadata_authority.unavailable_message);
    }
    return switch (err) {
        error.InvalidArgument => ctx.status(400).text("invalid path parameter"),
        error.UnsupportedOperation => ctx.status(405).text("unsupported operation"),
        error.Canceled => ctx.status(408).text("request canceled"),
        error.CatalogPublicationProofPending => ctx.status(503).text(@errorName(err)),
        error.DeadlineExceeded,
        error.CatalogRoutingSnapshotTimeout,
        => ctx.status(504).text("request deadline exceeded"),
        else => err,
    };
}

pub fn metadataMutationError(ctx: *httpx.Context, err: anyerror) !httpx.Response {
    if (err == error.InvalidTableDefinitionReplacement) {
        try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_proposed);
        return ctx.status(400).text("invalid table definition replacement");
    }
    if (routes.isDefinitionConflict(err)) {
        try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_proposed);
        return ctx.status(409).text(@errorName(err));
    }
    if (err == error.ResolverCurationConflict) {
        try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_proposed);
        return ctx.status(system_catalog.httpStatus(err)).text(@errorName(err));
    }
    if (err == error.MetadataMutationNotApplied) {
        try ctx.setHeader(routes.Routes.raft_mutation_outcome_header, routes.Routes.raft_mutation_outcome_not_applied);
        try ctx.setHeader("Retry-After", "1");
        return ctx.status(503).text(routes.Routes.mutation_not_applied_message);
    }
    if (err == error.UnsupportedOperation) return ctx.status(405).text("unsupported operation");
    if (err == error.InvalidRestoreProgressRequest)
        return ctx.status(400).text("invalid restore progress request");
    if (err == error.ReallocationProtocolUpgradeRequired)
        return ctx.status(503).text(routes.Routes.reallocation_upgrade_required);
    if (err == error.TableTopologyProtocolUpgradeRequired) {
        try ctx.setHeader("Retry-After", "1");
        try ctx.setHeader(
            routes.Routes.raft_mutation_outcome_header,
            routes.Routes.raft_mutation_outcome_not_proposed,
        );
        return ctx.status(426).text("metadata topology protocol upgrade required");
    }
    if (err == error.MetadataTopologyCommandTooLarge) {
        // Encoding rejected the complete command before Raft
        // admission. Preserve that replay proof and return an actionable
        // capacity response instead of a generic server error.
        try ctx.setHeader(
            routes.Routes.raft_mutation_outcome_header,
            routes.Routes.raft_mutation_outcome_not_proposed,
        );
        return ctx.status(413).text(routes.Routes.topology_command_too_large_message);
    }
    if (metadata_authority.isMutationNotAdmittedError(err)) {
        // Raft rejected this command before assigning a log index. Only
        // this narrower proof authorizes an at-most-once client to route
        // the same mutation to another metadata replica.
        try ctx.setHeader(
            http_common.metadata_mutation_not_admitted_header,
            http_common.metadata_mutation_not_admitted_value,
        );
        // The handler changes this header to `unknown` immediately before
        // execution. Restore the stronger outcome when Raft proves that
        // it never assigned a log index so the forwarding client may
        // safely rediscover the leader and retry.
        try ctx.setHeader(
            routes.Routes.raft_mutation_outcome_header,
            routes.Routes.raft_mutation_outcome_not_proposed,
        );
    }
    if (err == error.MetadataMutationOutcomeUnknown or err == error.MetadataProposalApplyTimeout) {
        // Authority moved after the mutation may have been admitted. Emit
        // the broad retry hint without the non-admission proof so
        // at-most-once clients converge through observation instead of a
        // blind replay.
        try ctx.setHeader("Retry-After", "1");
        try ctx.setHeader(http_common.metadata_not_leader_header, http_common.metadata_not_leader_value);
        return ctx.status(503).text(metadata_authority.unavailable_message);
    }
    return metadataReadError(ctx, err);
}
