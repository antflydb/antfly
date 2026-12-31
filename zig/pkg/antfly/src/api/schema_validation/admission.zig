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

//! Single-attempt admission and exact durable completion. Once a begin may
//! have crossed the proposal boundary, neither cancellation nor transport loss
//! permits replaying it. Only immutable job observations resolve uncertainty.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const ledger = @import("../../metadata/schema_validation/ledger.zig");
const receipts = @import("../../metadata/schema_validation/receipt.zig");
const barriers = @import("../../metadata/schema_validation/publication.zig");
const builder = @import("plan_builder.zig");
const catalog = local.sql_catalog;
const operation = local.api_operation;
const time = @import("antfly_platform").time;
const observation_budget_ns = 2 * std.time.ns_per_s;
const readiness_retry_ns = 2 * std.time.ns_per_s;
const submission_budget_ns = @as(u64, @import("../raft_mutation_forwarding.zig").max_remaining_ms) * std.time.ns_per_ms;
const max_observation_bytes = 16 * 1024;

pub const BeginAttempt = union(enum) { reply: []u8, rejected: anyerror };

/// A source/report lag is a definite pre-proposal rejection, not an uncertain
/// admission. Keep the SAME owned plan and signed physical cuts while waiting
/// for authority reports to catch up. An unknown delivery is never retried.
pub fn beginWhenReady(source: anytype, a: std.mem.Allocator, io: std.Io, input: operation.RequestContext, command: []const u8) !BeginAttempt {
    var context = input.platformDeadline() catch |err| return .{ .rejected = err };
    // The readiness window limits when another attempt can start. Cutting
    // the in-flight RPC off at that boundary can lose an admitted receipt
    // while the owner is still applying the command. Never extend the caller.
    const start = time.monotonicNs();
    const caller_deadline = context.deadline_ns orelse std.math.maxInt(u64);
    const deadline = @min(caller_deadline, start +| readiness_retry_ns);
    context.deadline_ns = @min(caller_deadline, start +| submission_budget_ns);
    var retry_ns: u64 = 20 * std.time.ns_per_ms;
    while (true) {
        input.ensureActive() catch |err| return .{ .rejected = err };
        if (time.monotonicNs() >= deadline) return .{ .rejected = error.CatalogPublicationProofPending };
        const reply = source.systemCatalog(a, context, .{ .schema_validation_submit = command }) catch |err| switch (@as(anyerror, err)) {
            // submitSchemaValidation wraps ALL post-proposal wait/read errors
            // in MetadataMutationOutcomeUnknown. Remote transports return
            // these names only with the explicit not-proposed disposition.
            error.IndexOwnerReceiptChanged, error.CatalogPublicationProofPending, error.CatalogOccupancyNotReady, error.MetadataMutationNotApplied => {
                input.ensureActive() catch |inactive| return .{ .rejected = inactive };
                const remaining = deadline -| time.monotonicNs();
                if (remaining == 0) return .{ .rejected = error.CatalogPublicationProofPending };
                io.sleep(.fromNanoseconds(@min(remaining, retry_ns)), .awake) catch return .{ .rejected = error.Canceled };
                retry_ns = @min(retry_ns * 2, 250 * std.time.ns_per_ms);
                continue;
            },
            else => return err,
        };
        return .{ .reply = reply };
    }
}

fn unresolved(input: catalog.DdlReceipt, known: bool) catalog.DdlOutcome {
    var receipt = input;
    receipt.state = if (known) .pending else .admission_unknown;
    receipt.diagnostic = if (known)
        "Schema validation was durably admitted. Retain the schema validation token and observe completion without replaying DDL."
    else
        "Schema validation admission is unresolved. Retain the schema validation token; absent or unavailable observations do not permit replaying DDL.";
    return .{ .mutation_outcome = if (known) .committed_pending else null, .receipt = receipt };
}

fn terminal(input: catalog.DdlReceipt, head: barriers.Head) !?catalog.DdlOutcome {
    try head.validate();
    return switch (head.phase) {
        .succeeded => blk: {
            var receipt = input;
            receipt.state = .ready;
            receipt.diagnostic = "Schema validation, installation, publication and all owner fence releases completed. Later DDL may supersede this schema.";
            break :blk .{ .mutation_outcome = .committed, .receipt = receipt };
        },
        .canceled => switch (head.failure) {
            .not_null_violation => error.SqlNotNullViolation,
            .foreign_key_violation => error.ForeignKeyParentMissing,
            .requested => error.Canceled,
            .owner_failed, .none => error.SchemaValidationJobChanged,
        },
        else => null,
    };
}

fn observation(a: std.mem.Allocator, bytes: []const u8, lookup: ledger.Lookup) !?barriers.Head {
    if (bytes.len == 0 or bytes.len > max_observation_bytes) return error.InvalidCatalogRecord;
    var parsed = try record_reader.parseFromSlice(receipts.Observation, a, bytes, .{});
    defer parsed.deinit();
    if (!try parsed.value.isAcknowledged(.{ .lookup = lookup, .expected = .admission })) return null;
    return parsed.value.head;
}

fn read(source: anytype, a: std.mem.Allocator, context: operation.RequestContext, lookup: ledger.Lookup) !?barriers.Head {
    const bytes = try source.systemCatalog(a, context, .{ .schema_validation_receipt_read = .{ .lookup = lookup, .expected = .admission } });
    defer a.free(bytes);
    return observation(a, bytes, lookup);
}

/// Only explicit caller cancellation/deadline can request cancellation. Give
/// cleanup its own short budget, but never return rollback before the complete
/// terminal cohort proves that every physical fence has been released.
fn interrupted(source: anytype, a: std.mem.Allocator, io: std.Io, original: operation.RequestContext, lookup: ledger.Lookup, receipt: catalog.DdlReceipt, completion: catalog.DdlAllocators.Completion, initial_known: bool) !catalog.DdlOutcome {
    if (completion != .until_deadline) return unresolved(receipt, initial_known);
    if (original.ensureActive()) |_| {
        return unresolved(receipt, initial_known);
    } else |err| if (err != error.Canceled and err != error.DeadlineExceeded) return unresolved(receipt, initial_known);
    var context = original;
    context.cancellation = .none;
    context.deadline_io = null;
    context.deadline_ns = @import("antfly_platform").time.monotonicNs() +| 2 * std.time.ns_per_s;
    var attempted_revision: ?u64 = null;
    var known = initial_known;
    while (true) {
        context.ensureActive() catch return unresolved(receipt, known);
        const head = (read(source, a, context, lookup) catch return unresolved(receipt, known)) orelse return unresolved(receipt, known);
        known = true;
        if (try terminal(receipt, head)) |outcome| return outcome;
        switch (head.phase) {
            .installing, .installed, .releasing => return unresolved(receipt, true),
            .validating, .validated => if (attempted_revision == null or head.revision > attempted_revision.?) {
                attempted_revision = head.revision;
                const command = try std.json.Stringify.valueAlloc(a, ledger.Command{ .cancel = .{ .decision = .{ .lookup = lookup, .revision = head.revision }, .failure = .requested } }, .{});
                defer a.free(command);
                const reply = source.systemCatalog(a, context, .{ .schema_validation_submit = command }) catch null;
                if (reply) |bytes| a.free(bytes);
                // A newer durable head, not the cancel reply, is the only
                // reason another revision-CAS may become eligible.
            },
            .canceling => {},
            .succeeded, .canceled => unreachable,
        }
        io.sleep(.fromMilliseconds(20), .awake) catch return unresolved(receipt, known);
    }
}

fn awaitCompletion(source: anytype, a: std.mem.Allocator, io: std.Io, original: operation.RequestContext, lookup: ledger.Lookup, receipt: catalog.DdlReceipt, completion: catalog.DdlAllocators.Completion, initial: ?barriers.Head) !catalog.DdlOutcome {
    if (initial) |value| if (try terminal(receipt, value)) |outcome| return outcome;
    var known = initial != null;
    const request = original.platformDeadline() catch return interrupted(source, a, io, original, lookup, receipt, completion, known);
    // A read can race a submitted begin or a voter catching up. Spend a
    // bounded window observing the original identity even for clients that
    // wait indefinitely for an admitted job. Never submit from this loop.
    const deadline = @min(request.deadline_ns orelse std.math.maxInt(u64), time.monotonicNs() +| observation_budget_ns);
    var retry_ns: u64 = 20 * std.time.ns_per_ms;
    while (true) {
        var context = request;
        if (completion == .bounded or !known) context.deadline_ns = deadline;
        context.ensureActive() catch return interrupted(source, a, io, original, lookup, receipt, completion, known);
        const head = read(source, a, context, lookup) catch |err| blk: {
            if (!@import("../../metadata/authority.zig").isRetryableError(err) and
                err != error.MetadataReplicationPending and err != error.Timeout and err != error.RemoteUnavailable)
                return interrupted(source, a, io, original, lookup, receipt, completion, known);
            break :blk null;
        };
        if (head) |value| {
            known = true;
            if (try terminal(receipt, value)) |outcome| return outcome;
            retry_ns = 20 * std.time.ns_per_ms;
        } else if (known) return interrupted(source, a, io, original, lookup, receipt, completion, true);
        const remaining = (context.deadline_ns orelse std.math.maxInt(u64)) -| time.monotonicNs();
        if (remaining != 0) io.sleep(.fromNanoseconds(@min(remaining, retry_ns)), .awake) catch return interrupted(source, a, io, original, lookup, receipt, completion, known);
        if (!known) retry_ns = @min(retry_ns * 2, 250 * std.time.ns_per_ms);
    }
}

/// Consumes owned on every outcome. Receipt/token storage must already belong
/// to the result allocator, so post-admission OOM cannot erase recovery identity.
pub fn submitOwned(source: anytype, a: std.mem.Allocator, io: std.Io, context: operation.RequestContext, owned: *builder.Owned, receipt: catalog.DdlReceipt, completion: catalog.DdlAllocators.Completion) !catalog.DdlOutcome {
    var released = false;
    defer if (!released) owned.deinit();
    if (!context.setting_admin or !context.schema_validation_authority) return error.Forbidden;
    try context.ensureActive();
    if (!std.mem.eql(u8, receipt.schema_validation_token orelse return error.InvalidGenerationPublication, &owned.recovery_token)) return error.InvalidGenerationPublication;
    const lookup = owned.lookup;
    const attempt = beginWhenReady(source, a, io, context, owned.command) catch |err| switch (@as(anyerror, err)) {
        // Definite pre-admission rejections. Errors after proposal/wait use
        // MetadataMutationOutcomeUnknown; never infer non-send from an error.
        error.MetadataReplicationPending => return error.CatalogPublicationProofPending,
        error.Forbidden, error.CatalogGenerationChanged, error.GenerationPublicationChanged, error.MetadataIncarnationMismatch, error.TableTopologyProtocolUpgradeRequired, error.CatalogOccupancyNotReady, error.CatalogPublicationProofPending, error.UnsupportedNativeIndexOwner, error.RowPolicyUnsupported => return err,
        else => {
            std.log.debug("schema validation begin requires receipt observation err={s}", .{@errorName(err)});
            owned.deinit();
            released = true;
            return awaitCompletion(source, a, io, context, lookup, receipt, completion, null);
        },
    };
    const reply = switch (attempt) {
        .reply => |bytes| bytes,
        .rejected => |err| return err,
    };
    owned.deinit();
    released = true;
    defer a.free(reply);
    const initial = observation(a, reply, lookup) catch null;
    return awaitCompletion(source, a, io, context, lookup, receipt, completion, initial);
}

test "system catalog schema validation admission preserves the submission budget and caller deadline" {
    const Source = struct {
        deadline: ?u64 = null,
        pub fn systemCatalog(self: *@This(), a: std.mem.Allocator, context: operation.RequestContext, _: @import("../../system_catalog/server_call.zig").Call) ![]u8 {
            self.deadline = context.deadline_ns;
            return a.dupe(u8, "admitted");
        }
    };
    var source: Source = .{};
    const a = std.testing.allocator;
    const start = time.monotonicNs();
    const result = try beginWhenReady(&source, a, std.testing.io, .{}, "begin");
    try std.testing.expect(result == .reply);
    defer a.free(result.reply);
    try std.testing.expect(source.deadline.? >= start + submission_budget_ns);
    try std.testing.expect(source.deadline.? <= time.monotonicNs() + submission_budget_ns);
    const caller = time.monotonicNs() + std.time.ns_per_s;
    const bounded = try beginWhenReady(&source, a, std.testing.io, .{ .deadline_ns = caller }, "begin");
    try std.testing.expect(bounded == .reply);
    defer a.free(bounded.reply);
    try std.testing.expectEqual(caller, source.deadline.?);
}

test "system catalog schema validation admission waits for known nonsends with one prepared identity and never retries uncertainty" {
    const Source = struct {
        mode: enum { lag, unknown, lag_then_unknown },
        calls: usize = 0,
        lag_error: anyerror = error.IndexOwnerReceiptChanged,
        pub fn systemCatalog(self: *@This(), a: std.mem.Allocator, _: operation.RequestContext, call: @import("../../system_catalog/server_call.zig").Call) ![]u8 {
            try std.testing.expect(call == .schema_validation_submit);
            try std.testing.expectEqualStrings("same-owned-command", call.schema_validation_submit);
            self.calls += 1;
            if (self.mode != .unknown and self.calls == 1) return self.lag_error;
            if (self.mode != .lag) return error.MetadataMutationOutcomeUnknown;
            return a.dupe(u8, "accepted");
        }
    };
    const a = std.testing.allocator;
    for ([_]anyerror{ error.IndexOwnerReceiptChanged, error.CatalogPublicationProofPending, error.CatalogOccupancyNotReady, error.MetadataMutationNotApplied }) |lag_error| {
        for ([_]@FieldType(Source, "mode"){ .lag, .unknown, .lag_then_unknown }) |mode| {
            var source: Source = .{ .mode = mode, .lag_error = lag_error };
            if (mode == .lag) {
                const attempt = try beginWhenReady(&source, a, std.testing.io, .{}, "same-owned-command");
                try std.testing.expect(attempt == .reply);
                defer a.free(attempt.reply);
                try std.testing.expectEqualStrings("accepted", attempt.reply);
            } else try std.testing.expectError(error.MetadataMutationOutcomeUnknown, beginWhenReady(&source, a, std.testing.io, .{}, "same-owned-command"));
            try std.testing.expectEqual(@as(usize, if (mode == .unknown) 1 else 2), source.calls);
        }
    }
    var expired: Source = .{ .mode = .lag };
    const attempt = try beginWhenReady(&expired, a, std.testing.io, .{ .deadline_ns = 0 }, "same-owned-command");
    try std.testing.expect(attempt == .rejected and attempt.rejected == error.DeadlineExceeded);
    try std.testing.expectEqual(@as(usize, 0), expired.calls);
}

test "system catalog schema validation observes late admission without replay and rejects foreign receipts" {
    const Source = struct {
        head: barriers.Head,
        foreign: bool,
        reads: usize = 0,

        pub fn systemCatalog(self: *@This(), a: std.mem.Allocator, context: operation.RequestContext, call: @import("../../system_catalog/server_call.zig").Call) ![]u8 {
            try std.testing.expect(call == .schema_validation_receipt_read);
            const request = call.schema_validation_receipt_read;
            try std.testing.expect(request.expected == .admission);
            try request.lookup.require(self.head);
            self.reads += 1;
            if (self.reads <= 3) try std.testing.expect(context.deadline_ns != null);
            var value: receipts.Observation = .{ .lookup = request.lookup };
            switch (self.reads) {
                1 => return error.MetadataSnapshotUnavailable,
                2 => {},
                3 => {
                    var head = self.head;
                    if (self.foreign) head.plan_digest[0] ^= 1;
                    value.head = head;
                    value.observed = .admission;
                },
                else => return error.Forbidden,
            }
            return std.json.Stringify.valueAlloc(a, value, .{});
        }
    };
    const head: barriers.Head = .{ .metadata_group_id = 21, .metadata_incarnation = @splat('1'), .table_id = 7, .id = @splat(1), .plan_digest = @splat(2), .owner_count = 2 };
    const receipt: catalog.DdlReceipt = .{ .database = "default", .namespace = "public", .table = "docs", .table_id = "7", .schema_version = 1, .state = .pending, .schema_validation_token = "original-token" };
    for ([_]bool{ false, true }) |foreign| {
        var source: Source = .{ .head = head, .foreign = foreign };
        const outcome = try awaitCompletion(&source, std.testing.allocator, std.testing.io, .{}, ledger.Lookup.fromHead(head), receipt, .bounded, null);
        try std.testing.expectEqual(@as(usize, if (foreign) 3 else 4), source.reads);
        try std.testing.expectEqualStrings("original-token", outcome.receipt.?.schema_validation_token.?);
        if (foreign) {
            try std.testing.expectEqual(.admission_unknown, outcome.receipt.?.state);
            try std.testing.expect(outcome.mutation_outcome == null);
        } else {
            try std.testing.expectEqual(.pending, outcome.receipt.?.state);
            try std.testing.expectEqual(.committed_pending, outcome.mutation_outcome.?);
        }
    }
}
