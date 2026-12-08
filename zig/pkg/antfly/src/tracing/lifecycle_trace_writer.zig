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

//! NDJSON writer for raft host replica-lifecycle observations
//! (raft/lifecycle_trace.zig), consumed by
//! zig/specs/tla/raft/TraceAntflyManagedHostLifecycle.tla.
//!
//! One line per event:
//!   {"tag":"antfly-trace","event":{"name":"<event>","node":N,"seq":K,...}}
//! Groups are numbered 1.. by first appearance on this node; a replica
//! identity (replica id, local node, initial-FK generation, restore flag) is
//! written as {"g":G,"id":I,"restore":B}, with I numbered 1.. by first
//! appearance. Raw group ids are kept in "gids" lists for debugging.

const std = @import("std");
const lt = @import("../raft/lifecycle_trace.zig");

pub const LifecycleNdjsonTraceWriter = struct {
    writer: *std.Io.Writer,
    node: u64,
    /// Only events from this node are written; null writes every node.
    target_node: ?u64 = null,
    seq: u64 = 0,
    gids: [128]u64 = undefined,
    gid_count: usize = 0,
    ids: [128]lt.Replica = undefined,
    id_count: usize = 0,
    failed: bool = false,

    pub fn lifecycleTrace(self: *LifecycleNdjsonTraceWriter) lt.LifecycleTrace {
        return .{ .ptr = self, .vtable = &.{ .emit = emit } };
    }

    fn emit(ptr: *anyopaque, event: *const lt.Event) void {
        const self: *LifecycleNdjsonTraceWriter = @ptrCast(@alignCast(ptr));
        if (self.target_node) |target| if (target != self.node) return;
        self.write(event) catch {
            self.failed = true;
        };
    }

    fn groupIndex(self: *LifecycleNdjsonTraceWriter, gid: u64) u64 {
        for (self.gids[0..self.gid_count], 0..) |known, i| if (known == gid) return i + 1;
        if (self.gid_count == self.gids.len) return 0;
        self.gids[self.gid_count] = gid;
        self.gid_count += 1;
        return self.gid_count;
    }

    fn idIndex(self: *LifecycleNdjsonTraceWriter, r: lt.Replica) u64 {
        for (self.ids[0..self.id_count], 0..) |known, i| {
            if (known.replica == r.replica and known.node == r.node and
                known.fk_generation == r.fk_generation and known.restore == r.restore) return i + 1;
        }
        if (self.id_count == self.ids.len) return 0;
        self.ids[self.id_count] = .{ .group = 0, .replica = r.replica, .node = r.node, .fk_generation = r.fk_generation, .restore = r.restore };
        self.id_count += 1;
        return self.id_count;
    }

    fn head(self: *LifecycleNdjsonTraceWriter, w: *std.Io.Writer, name: []const u8) !void {
        self.seq += 1;
        try w.print("{{\"tag\":\"antfly-trace\",\"event\":{{\"name\":\"{s}\",\"node\":{d},\"seq\":{d}", .{ name, self.node, self.seq });
    }

    fn groups(self: *LifecycleNdjsonTraceWriter, w: *std.Io.Writer, field: []const u8, gids: []const u64) !void {
        try w.print(",\"{s}\":[", .{field});
        for (gids, 0..) |gid, i| {
            if (i != 0) try w.writeAll(",");
            try w.print("{d}", .{self.groupIndex(gid)});
        }
        try w.writeAll("]");
    }

    fn replica(self: *LifecycleNdjsonTraceWriter, w: *std.Io.Writer, r: lt.Replica) !void {
        try w.print("{{\"g\":{d},\"gid\":{d},\"id\":{d},\"replica\":{d},\"restore\":{}}}", .{ self.groupIndex(r.group), r.group, self.idIndex(r), r.replica, r.restore });
    }

    fn replicas(self: *LifecycleNdjsonTraceWriter, w: *std.Io.Writer, field: []const u8, rs: []const lt.Replica) !void {
        try w.print(",\"{s}\":[", .{field});
        for (rs, 0..) |r, i| {
            if (i != 0) try w.writeAll(",");
            try self.replica(w, r);
        }
        try w.writeAll("]");
    }

    fn write(self: *LifecycleNdjsonTraceWriter, event: *const lt.Event) !void {
        const w = self.writer;
        switch (event.*) {
            .host_start => |e| {
                try self.head(w, "host_start");
                try self.replicas(w, "catalog", e.catalog);
                try self.groups(w, "restored", e.restored);
                try self.groups(w, "skipped", e.skipped);
                try self.groups(w, "live", e.live);
            },
            .plan => |e| {
                try self.head(w, "plan");
                try self.replicas(w, "intents", e.intents);
                try self.replicas(w, "catalog", e.catalog);
                try self.groups(w, "live", e.live);
                try self.groups(w, "ensures", e.ensures);
                try self.groups(w, "bootstrap", e.bootstrap);
                try self.groups(w, "upserts", e.upserts);
                try self.groups(w, "removals", e.removals);
            },
            .prepared => |e| {
                try self.head(w, "prepared");
                try self.groups(w, "failed", e.failed);
            },
            .classified => |e| {
                try self.head(w, "classified");
                try self.groups(w, "failed", e.failed);
                try self.groups(w, "policy_blocked", e.policy_blocked);
            },
            .aborted => try self.head(w, "aborted"),
            .admitted => |e| {
                try self.head(w, "admitted");
                try self.groups(w, "upserts", e.upserts);
            },
            .published => |e| {
                try self.head(w, "published");
                try self.groups(w, "failed", e.failed);
                try self.groups(w, "live", e.live);
            },
            .retire_prepared => |e| {
                try self.head(w, "retire_prepared");
                try self.groups(w, "removals", e.removals);
                try w.print(",\"suppressed\":{}", .{e.suppressed});
            },
            .finished => |e| {
                try self.head(w, "finished");
                try self.groups(w, "removals", e.removals);
                try w.print(",\"catalog_committed\":{},\"suppressed\":{}", .{ e.catalog_committed, e.suppressed });
                try self.groups(w, "live", e.live);
            },
            .plan_failed => |e| {
                try self.head(w, "plan_failed");
                try w.print(",\"stage\":\"{s}\"", .{e.stage});
            },
            .ensure_direct => |e| {
                try self.head(w, "ensure_direct");
                try w.writeAll(",\"replica\":");
                try self.replica(w, e.replica);
                try self.groups(w, "live", e.live);
            },
            .remove_direct => |e| {
                try self.head(w, "remove_direct");
                try w.print(",\"g\":{d}", .{self.groupIndex(e.group)});
                try self.groups(w, "live", e.live);
            },
        }
        try w.writeAll("}}\n");
    }
};
