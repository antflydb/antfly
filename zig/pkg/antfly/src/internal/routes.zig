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

const std = @import("std");
const openapi = @import("antfly_internal_openapi");

pub const base = "/internal/v1";
pub const raft_placement = base ++ "/raft/committed-placement-v1";
pub const native_primary_prepare = base ++ "/native-primary/prepare-v1";
pub const native_primary_mount = base ++ "/native-primary/mount-proof-v1";
pub const native_primary_retirement_support = base ++ "/native-primary/retirement-support-v1";
pub const native_primary_retirement_fence = base ++ "/native-primary/retirement-fence-v1";
pub const native_primary_retirement_applied = base ++ "/native-primary/retirement-applied-v1";
pub const native_primary_retirement_drain = base ++ "/native-primary/retirement-drain-v2";
pub const native_primary_canceled_restore_drain = base ++ "/native-primary/canceled-restore-drain-v1";
pub const native_primary_point_read = base ++ "/native-primary/point-read-v1";
pub const native_primary_point_write = base ++ "/native-primary/point-write-v1";
pub const native_primary_restore_replay = base ++ "/native-primary/restore-replay-v1";
pub const native_primary_restore_completion = base ++ "/native-primary/restore-completion-v1";
pub const native_primary_restore_progress = base ++ "/native-primary/restore-progress-v1";
pub const native_primary_backup = base ++ "/native-primary/backup-shard-v1";
pub const managed_file_offer = base ++ "/managed/file-offer-v1";
pub const managed_cohort_attest = base ++ "/managed/cohort-attest-v1";
pub const managed_grant_confirm = base ++ "/managed/grant-confirm-v1";
pub const context_statement = base ++ "/context/statement-members-v1";
pub const managed_point_read = base ++ "/managed/point-read-v1";
pub const managed_range_read = base ++ "/managed/range-read-v1";
pub const managed_point_write = base ++ "/managed/point-write-v1";
pub const standby = base ++ "/standby";
pub const standby_replication = standby ++ "/replication";
pub const standby_replication_identify = standby_replication ++ "/identify";
pub const standby_replication_slots = standby_replication ++ "/slots";
pub const standby_replication_start = standby_replication ++ "/start";
pub const standby_replication_status = standby_replication ++ "/status";

/// The pre-0.3 spelling of the replication routes. Servers keep answering on
/// it for one minor release so a rolling upgrade can mix versions; remove
/// after 0.4.
pub const legacy_standby = base ++ "/ha";
pub const legacy_standby_replication = legacy_standby ++ "/replication";
pub const legacy_standby_replication_identify = legacy_standby_replication ++ "/identify";
pub const legacy_standby_replication_slots = legacy_standby_replication ++ "/slots";
pub const legacy_standby_replication_start = legacy_standby_replication ++ "/start";
pub const legacy_standby_replication_status = legacy_standby_replication ++ "/status";

// Deprecated aliases for the canonical constants above; remove after 0.4.
pub const ha = standby;
pub const hot_standby_replication = standby_replication;
pub const hot_standby_replication_identify = standby_replication_identify;
pub const hot_standby_replication_slots = standby_replication_slots;
pub const hot_standby_replication_start = standby_replication_start;
pub const hot_standby_replication_status = standby_replication_status;

const alias_pairs = [_][2][]const u8{
    .{ legacy_standby_replication_identify, standby_replication_identify },
    .{ legacy_standby_replication_slots, standby_replication_slots },
    .{ legacy_standby_replication_start, standby_replication_start },
    .{ legacy_standby_replication_status, standby_replication_status },
};

/// Maps a legacy `/internal/v1/ha/replication/...` request path onto its
/// canonical constant. Every replication route is fixed, so this needs no
/// allocation; unrelated paths are returned unchanged.
pub fn canonicalReplicationPath(path: []const u8) []const u8 {
    for (alias_pairs) |pair| {
        if (std.mem.eql(u8, path, pair[0])) return pair[1];
    }
    return path;
}

/// Inverse of `canonicalReplicationPath`, used by clients that must fall back
/// to a pre-0.3 primary.
pub fn legacyReplicationPath(path: []const u8) []const u8 {
    for (alias_pairs) |pair| {
        if (std.mem.eql(u8, path, pair[1])) return pair[0];
    }
    return path;
}

test "internal routes define standby replication paths and their legacy aliases" {
    try std.testing.expectEqualStrings("/internal/v1/standby/replication/identify", standby_replication_identify);
    try std.testing.expectEqualStrings("/internal/v1/standby/replication/slots", standby_replication_slots);
    try std.testing.expectEqualStrings("/internal/v1/standby/replication/start", standby_replication_start);
    try std.testing.expectEqualStrings("/internal/v1/standby/replication/status", standby_replication_status);
    try std.testing.expectEqualStrings("/internal/v1/ha/replication/identify", legacy_standby_replication_identify);
    try std.testing.expectEqualStrings(standby_replication_status, canonicalReplicationPath(legacy_standby_replication_status));
    try std.testing.expectEqualStrings(standby_replication_status, canonicalReplicationPath(standby_replication_status));
    try std.testing.expectEqualStrings(legacy_standby_replication_start, legacyReplicationPath(standby_replication_start));
    try std.testing.expectEqualStrings("/internal/v1/other", canonicalReplicationPath("/internal/v1/other"));
    try std.testing.expectEqualStrings(standby_replication_identify, hot_standby_replication_identify);
}

test "internal routes match generated OpenAPI standby replication operations" {
    for (expected_hot_standby_replication_routes) |route| {
        try expectGeneratedRoute(route.operation_id, route.method, route.full_path);
    }
    try expectEveryGeneratedHotStandbyReplicationRouteCovered();
}

const ExpectedRoute = struct {
    operation_id: []const u8,
    method: []const u8,
    full_path: []const u8,
};

const expected_hot_standby_replication_routes = [_]ExpectedRoute{
    .{ .operation_id = "identifyHAReplicationSystem", .method = "GET", .full_path = standby_replication_identify },
    .{ .operation_id = "createHAReplicationStreamingSlot", .method = "POST", .full_path = standby_replication_slots },
    .{ .operation_id = "startHAReplication", .method = "POST", .full_path = standby_replication_start },
    .{ .operation_id = "updateHAStandbyStatus", .method = "POST", .full_path = standby_replication_status },
};

fn expectGeneratedRoute(operation_id: []const u8, method: []const u8, full_path: []const u8) !void {
    try std.testing.expect(std.mem.startsWith(u8, full_path, base));
    const spec_path = full_path[base.len..];

    for (openapi.server.routes) |route| {
        if (!std.mem.eql(u8, route.operation_id, operation_id)) continue;
        try std.testing.expectEqualStrings(method, route.method);
        try std.testing.expectEqualStrings(spec_path, route.path);
        return;
    }

    std.debug.print("missing generated internal OpenAPI route for operation '{s}'\n", .{operation_id});
    return error.TestExpectedGeneratedRoute;
}

fn expectEveryGeneratedHotStandbyReplicationRouteCovered() !void {
    for (openapi.server.routes) |generated| {
        if (!std.mem.startsWith(u8, generated.path, "/standby/replication/")) continue;
        if (expectedHotStandbyReplicationRoute(generated) != null) continue;

        std.debug.print(
            "generated internal OpenAPI HA replication route {s} {s} ({s}) is not covered by zig/pkg/antfly/src/internal/routes.zig\n",
            .{ generated.method, generated.path, generated.operation_id },
        );
        return error.TestExpectedGeneratedRouteCovered;
    }
}

fn expectedHotStandbyReplicationRoute(generated: openapi.server.Route) ?ExpectedRoute {
    for (expected_hot_standby_replication_routes) |expected| {
        if (!std.mem.eql(u8, generated.operation_id, expected.operation_id)) continue;
        if (!std.mem.eql(u8, generated.method, expected.method)) continue;
        if (!std.mem.startsWith(u8, expected.full_path, base)) continue;
        if (!std.mem.eql(u8, generated.path, expected.full_path[base.len..])) continue;
        return expected;
    }
    return null;
}
