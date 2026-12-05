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

//! Supervised bounded maintenance. Remote CAS state retains the exact request
//! across retries; foreground publication never depends on job success.
const std = @import("std");
const local = @import("antfly_local_sources");
const catalog = local.serverless_external_source_mod.lake_catalog;
const configured = @import("../serverless/configured_object_store_support.zig");
const ingestion = @import("../serverless/lake_ingestion.zig");
const maintenance = @import("lake_maintenance.zig");
const A = std.mem.Allocator;
pub const Policy = struct {
    enabled: bool = false,
    interval_ms: u64 = 60 * 60 * 1000,
    compact: bool = true,
    wal_gc: bool = true,
    vacuum: bool = false,
    exclusive_ownership: bool = false,
    max_rows: u64 = 16384,
    max_bytes: u64 = 32 * 1024 * 1024,
    max_deleted: usize = 128,
    retain_ms: u64 = 7 * 24 * 60 * 60 * 1000,
    keep_latest: usize = 2,
    pub fn validate(self: Policy, rest: bool) !void {
        if (self.interval_ms < 60000 or self.interval_ms > 30 * 24 * 60 * 60 * 1000 or self.max_rows == 0 or self.max_rows > 16384 or self.max_bytes == 0 or self.max_bytes > 32 * 1024 * 1024 or self.max_deleted == 0 or self.max_deleted > 4096 or self.retain_ms < 600000 or self.keep_latest < 1 or self.keep_latest > 1024) return error.InvalidLakeMaintenanceLimits;
        // Automatic REST vacuum cannot prove external metadata writers quiesced.
        if (self.vacuum and (!self.exclusive_ownership or rest)) return error.LakeMaintenanceOwnershipRequired;
    }
};
const State = struct {
    sequence: u64 = 0,
    stage: u8 = 0,
    next_ms: u64 = 0,
    lease_until_ms: u64 = 0,
    claim_token: [16]u8 = @splat(0),
    request: ?[]const u8 = null,
    last_result: ?[]const u8 = null,
    failures: u32 = 0,
    last_error: ?[]const u8 = null,
    /// When the cycle a `storage.lake_maintenance` policy skipped first came
    /// due; overdue time counts from here, so the policy's no_starvation
    /// rule forces the stage a full interval later.
    skipped_since_ms: ?u64 = null,
};

/// Omits unset optional fields, so a scheduler from before a field existed
/// still reads the state.
const state_json: std.json.Stringify.Options = .{ .emit_null_optional_fields = false };
fn backlog(result: std.json.Value) bool {
    if (result != .object) return false;
    if (result.object.get("conflicted")) |value| if (value == .bool and value.bool) return false;
    const remaining = result.object.get("remaining_snapshots") orelse return false;
    return remaining == .integer and remaining.integer > 0;
}
/// Asks `storage.lake_maintenance` whether to run a stage about to be
/// planned; without an active policy the scheduler runs it.
fn skipStage(state: State, now_ms: u64, interval_ms: u64, table_name: []const u8) bool {
    const due_since = state.skipped_since_ms orelse state.next_ms;
    const action = @import("agent_policy.zig").decideLakeStage(state.stage, now_ms, due_since, interval_ms, state.failures, table_name) orelse return false;
    return action == .skip;
}

fn beginClaim(state: *State, io: std.Io, now: u64) void {
    // ETag stores can reproduce a revision when two claims have identical
    // bodies (including the same millisecond). A nonce prevents that ABA.
    io.random(&state.claim_token);
    state.lease_until_ms = now +| 120000;
}

/// Completion cleanup changes only our claimed scheduler revision. A parent
/// cancellation must not strand its two-minute lease across orderly restart.
/// A new owner/revision wins; failures retain the ordinary expiry fallback.
fn releaseClaim(a: A, client: *@import("objectstore").Client, bucket: []const u8, key: []const u8, revision: @import("objectstore").ObjectRevision, state: State, io: ?std.Io) void {
    var released = state;
    released.lease_until_ms = 0;
    const bytes = std.json.Stringify.valueAlloc(a, released, state_json) catch return;
    defer a.free(bytes);
    const cleanup: catalog.types.Context = .{ .io = io, .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 2 * std.time.ns_per_s };
    var result = client.compareAndPut(bucket, key, bytes, revision, .{ .cancellation = catalog.types.contextCancellation(&cleanup) }) catch return;
    result.deinit(client.allocator);
}

pub fn run(a: A, server: *@import("http_server.zig").ApiHttpServer, table: local.common_topology_records.TableRecord, binding: local.serverless_external_source_catalog_binding.Binding, options: configured.BindingObjectStoreOpenOptions, parent: catalog.types.Context) !?u64 {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var loaded = try configured.executeLakeCatalogAlloc(a, binding, options, parent, .load);
    defer loaded.deinit(a);
    const root = try catalog.metadata.parse(scratch, loaded.table.metadata_json);
    const property = (try catalog.metadata.get(root, "properties")).object.get("antfly.maintenance.policy") orelse return null;
    const policy = try std.json.parseFromSliceLeaky(Policy, scratch, try catalog.metadata.str(property), .{});
    try policy.validate(binding.catalog.?.type == .rest);
    if (!policy.enabled) return null;
    var opened = try ingestion.openQueue(a, binding, options);
    defer opened.deinit();
    var client = opened.client;
    const key = try std.fmt.allocPrint(scratch, "{s}/maintenance/scheduler.json", .{try ingestion.prefix(scratch, opened.prefix, binding, options)});
    var saved = client.getObject(opened.bucket, key, .{ .cancellation = catalog.types.contextCancellation(&parent) }) catch |err| switch (err) {
        error.NotFound, error.ObjectNotFound, error.FileNotFound => null,
        else => return err,
    };
    defer if (saved) |*value| value.deinit(client.allocator);
    if (saved) |value| if (value.body.len > 65536) return error.InvalidLakeMaintenanceLimits;
    var state: State = if (saved) |value| try std.json.parseFromSliceLeaky(State, scratch, value.body, .{ .ignore_unknown_fields = true }) else .{};
    if (state.stage > 3 or (state.request != null and state.request.?.len > 16384)) return error.InvalidLakeMaintenanceLimits;
    if (state.request != null) {
        const enabled = switch (state.stage) {
            0 => policy.compact,
            1 => policy.wal_gc,
            2 => policy.vacuum,
            else => false,
        };
        if (!enabled) return null;
    }
    const now: u64 = @intCast(@import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms);
    if (state.lease_until_ms > now) return null;
    if (state.next_ms > now) {
        // An unrelated write may wake publication before the scheduled retry.
        // Restore the delayed wakeup while the unfinished request remains.
        return if (state.request != null and state.failures == 0) state.next_ms - now else null;
    }
    if (state.request == null) {
        while (state.stage < 3) : (state.stage += 1) {
            const enabled = switch (state.stage) {
                0 => policy.compact,
                1 => policy.wal_gc,
                2 => policy.vacuum,
                else => unreachable,
            };
            if (enabled) break;
        }
        if (state.stage == 3) {
            state.stage = 0;
            state.sequence = try std.math.add(u64, state.sequence, 1);
            state.next_ms = now +| policy.interval_ms;
        } else {
            if (skipStage(state, now, policy.interval_ms, table.name)) {
                // Skip the rest of this cycle and wait an interval, keeping
                // the time it first came due.
                if (state.skipped_since_ms == null) state.skipped_since_ms = state.next_ms;
                state.stage = 0;
                state.sequence = try std.math.add(u64, state.sequence, 1);
                state.next_ms = now +| policy.interval_ms;
                var skipped = client.compareAndPut(opened.bucket, key, try std.json.Stringify.valueAlloc(scratch, state, state_json), if (saved) |value| value.metadata.writeRevision() orelse return error.MissingObjectRevision else null, .{ .cancellation = catalog.types.contextCancellation(&parent) }) catch |err| switch (err) {
                    error.PreconditionFailed, error.ConditionalCheckFailed => return null,
                    else => return err,
                };
                skipped.deinit(client.allocator);
                return null;
            }
            state.skipped_since_ms = null;
            const action = switch (state.stage) {
                0 => "compact",
                1 => "wal_gc",
                2 => "vacuum",
                else => unreachable,
            };
            state.request = try std.json.Stringify.valueAlloc(scratch, .{ .action = action, .operation_id = try std.fmt.allocPrint(scratch, "scheduled-{d}-{s}", .{ state.sequence, action }), .dry_run = false, .exclusive_ownership = policy.exclusive_ownership, .max_rows = policy.max_rows, .max_bytes = policy.max_bytes, .max_deleted = policy.max_deleted, .retain_ms = policy.retain_ms, .keep_latest = policy.keep_latest }, .{});
        }
    }
    // Work has a shorter monotonic deadline than the ownership lease. Allow
    // clock skew using the same grace contract as reader leases.
    beginClaim(&state, parent.io orelse return error.UnsupportedOperation, now);
    var claimed = client.compareAndPut(opened.bucket, key, try std.json.Stringify.valueAlloc(scratch, state, state_json), if (saved) |value| value.metadata.writeRevision() orelse return error.MissingObjectRevision else null, .{ .cancellation = catalog.types.contextCancellation(&parent) }) catch |err| switch (err) {
        error.PreconditionFailed, error.ConditionalCheckFailed => return null,
        else => return err,
    };
    defer claimed.deinit(client.allocator);
    const claimed_revision = claimed.writeRevision() orelse return error.MissingObjectRevision;
    var finished = false;
    defer if (!finished) releaseClaim(a, &client, opened.bucket, key, claimed_revision, state, parent.io);
    var mutated = false;
    var continuation_delay_ms: ?u64 = null;
    if (state.request) |request| {
        var context = parent;
        const deadline = @import("antfly_platform").time.monotonicNs() +| 60 * std.time.ns_per_s;
        context.deadline_ns = if (context.deadline_ns) |existing| @min(existing, deadline) else deadline;
        if (maintenance.execute(a, server, table, binding, options, context, .{}, request)) |result| {
            defer a.free(result.body);
            state.last_result = try scratch.dupe(u8, result.body);
            state.last_error = null;
            state.failures = 0;
            mutated = result.mutated;
            const completed = try std.json.parseFromSliceLeaky(std.json.Value, scratch, result.body, .{});
            const complete = if (completed.object.get("complete")) |value| value == .bool and value.bool else true;
            if (!complete) {
                // Keep the same durable operation ID and give a bounded step
                // time to make progress before starting another provider pass.
                const delay_ms = @max(result.retry_delay_ms, 250);
                state.next_ms = now +| delay_ms;
                continuation_delay_ms = delay_ms;
            }
            if (complete) {
                state.request = null;
                // A bounded vacuum that left expirable snapshots plans the next
                // batch under a fresh operation ID instead of waiting a full
                // interval, so a large backlog drains in consecutive passes.
                if (state.stage == 2 and backlog(completed)) {
                    state.sequence = try std.math.add(u64, state.sequence, 1);
                } else state.stage += 1;
            }
        } else |err| {
            state.failures +|= 1;
            state.last_error = @errorName(err);
            state.next_ms = now +| @min(@as(u64, 300000), @as(u64, 1000) << @intCast(@min(state.failures, 8)));
        }
    }
    state.lease_until_ms = 0;
    var completed = try client.compareAndPut(opened.bucket, key, try std.json.Stringify.valueAlloc(scratch, state, state_json), claimed_revision, .{ .cancellation = catalog.types.contextCancellation(&parent) });
    completed.deinit(client.allocator);
    finished = true;
    return if (mutated) 0 else continuation_delay_ms;
}

test "external lake scheduled maintenance releases interrupted claims without overwriting a replacement owner" {
    const a = std.testing.allocator;
    const os = @import("objectstore");
    var memory = os.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var state: State = .{ .sequence = 7, .stage = 1, .request = "retained request" };
    beginClaim(&state, std.testing.io, 3000);
    const encoded = try std.json.Stringify.valueAlloc(a, state, .{});
    defer a.free(encoded);
    var claimed = try client.compareAndPut("db", "scheduler", encoded, null, .{});
    defer claimed.deinit(client.allocator);
    const revision = claimed.writeRevision().?;
    releaseClaim(a, &client, "db", "scheduler", revision, state, std.testing.io);
    var saved = try client.getObject("db", "scheduler", .{});
    defer saved.deinit(client.allocator);
    var parsed = try std.json.parseFromSlice(State, a, saved.body, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u64, 0), parsed.value.lease_until_ms);
    try std.testing.expectEqualStrings(state.request.?, parsed.value.request.?);
    // Reusing the old revision cannot release or rewrite the successor's claim.
    var next = state;
    beginClaim(&next, std.testing.io, 3000);
    try std.testing.expectEqual(state.lease_until_ms, next.lease_until_ms);
    try std.testing.expect(!std.mem.eql(u8, &state.claim_token, &next.claim_token));
    const next_bytes = try std.json.Stringify.valueAlloc(a, next, .{});
    defer a.free(next_bytes);
    var successor = try client.compareAndPut("db", "scheduler", next_bytes, saved.metadata.writeRevision().?, .{});
    defer successor.deinit(client.allocator);
    releaseClaim(a, &client, "db", "scheduler", revision, state, std.testing.io);
    var unchanged = try client.getObject("db", "scheduler", .{});
    defer unchanged.deinit(client.allocator);
    try std.testing.expectEqualStrings(next_bytes, unchanged.body);
}

test "external lake scheduler requires bounded policy and prohibits automatic REST vacuum" {
    try (Policy{}).validate(false);
    try std.testing.expectError(error.InvalidLakeMaintenanceLimits, (Policy{ .interval_ms = 1 }).validate(false));
    try std.testing.expectError(error.LakeMaintenanceOwnershipRequired, (Policy{ .vacuum = true }).validate(false));
    try std.testing.expectError(error.LakeMaintenanceOwnershipRequired, (Policy{ .vacuum = true, .exclusive_ownership = true }).validate(true));
    try (Policy{ .vacuum = true, .exclusive_ownership = true }).validate(false);
}

pub fn status(a: A, binding: local.serverless_external_source_catalog_binding.Binding, options: configured.BindingObjectStoreOpenOptions, context: catalog.types.Context) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var loaded = try configured.executeLakeCatalogAlloc(a, binding, options, context, .load);
    defer loaded.deinit(a);
    const root = try catalog.metadata.parse(scratch, loaded.table.metadata_json);
    const property = (try catalog.metadata.get(root, "properties")).object.get("antfly.maintenance.policy");
    const policy = if (property) |value| try std.json.parseFromSliceLeaky(Policy, scratch, try catalog.metadata.str(value), .{}) else Policy{};
    var opened = try ingestion.openQueue(a, binding, options);
    defer opened.deinit();
    var client = opened.client;
    const key = try std.fmt.allocPrint(scratch, "{s}/maintenance/scheduler.json", .{try ingestion.prefix(scratch, opened.prefix, binding, options)});
    var saved = client.getObject(opened.bucket, key, .{ .cancellation = catalog.types.contextCancellation(&context) }) catch |err| switch (err) {
        error.NotFound, error.ObjectNotFound, error.FileNotFound => null,
        else => return err,
    };
    defer if (saved) |*value| value.deinit(client.allocator);
    if (saved) |value| if (value.body.len > 65536) return error.InvalidLakeMaintenanceLimits;
    const state: ?State = if (saved) |value| try std.json.parseFromSliceLeaky(State, scratch, value.body, .{}) else null;
    return std.json.Stringify.valueAlloc(a, .{ .policy = policy, .state = state }, .{});
}

test "external lake scheduler continues a vacuum backlog only after a clean bounded pass" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try std.testing.expect(backlog(try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"complete\":true,\"remaining_snapshots\":3}", .{})));
    try std.testing.expect(!backlog(try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"complete\":true,\"remaining_snapshots\":0}", .{})));
    try std.testing.expect(!backlog(try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"complete\":true,\"conflicted\":true,\"remaining_snapshots\":3}", .{})));
    try std.testing.expect(!backlog(try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"complete\":true}", .{})));
}
