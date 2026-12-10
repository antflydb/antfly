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

//! NDJSON writer for MultiRaft Ready pipeline observations
//! (raft_engine.runtime.ready_trace), consumed by
//! zig/specs/tla/raft/TraceAntflyRaftReadyPipeline.tla.
//!
//! One line per event:
//!   {"tag":"antfly-trace","event":{"name":"<event>","node":N,"seq":K,...}}
//! Group ids are reported both raw ("gid") and as the model's group index
//! ("g", 1-based, by first appearance on this node), so the Trace module can
//! use small integers.

const std = @import("std");
const raft_engine = @import("raft_engine");
const rt = raft_engine.runtime.ready_trace;

pub const ReadyNdjsonTraceWriter = struct {
    writer: *std.Io.Writer,
    node: u64,
    /// Only events from this node are written; null writes every node.
    target_node: ?u64 = null,
    seq: u64 = 0,
    gids: [64]u64 = undefined,
    gid_count: usize = 0,
    failed: bool = false,

    pub fn readyTrace(self: *ReadyNdjsonTraceWriter) rt.ReadyTrace {
        return .{ .ptr = self, .vtable = &.{ .emit = emit } };
    }

    fn emit(ptr: *anyopaque, event: *const rt.Event) void {
        const self: *ReadyNdjsonTraceWriter = @ptrCast(@alignCast(ptr));
        if (self.target_node) |target| if (target != self.node) return;
        self.write(event) catch {
            self.failed = true;
        };
    }

    fn index(self: *ReadyNdjsonTraceWriter, gid: u64) u64 {
        for (self.gids[0..self.gid_count], 0..) |known, i| if (known == gid) return i + 1;
        if (self.gid_count == self.gids.len) return 0;
        self.gids[self.gid_count] = gid;
        self.gid_count += 1;
        return self.gid_count;
    }

    fn head(self: *ReadyNdjsonTraceWriter, w: *std.Io.Writer, name: []const u8) !void {
        self.seq += 1;
        try w.print("{{\"tag\":\"antfly-trace\",\"event\":{{\"name\":\"{s}\",\"node\":{d},\"seq\":{d}", .{ name, self.node, self.seq });
    }

    fn group(self: *ReadyNdjsonTraceWriter, w: *std.Io.Writer, field: []const u8, gid: u64) !void {
        try w.print(",\"{s}\":{d},\"{s}id\":{d}", .{ field, self.index(gid), field, gid });
    }

    fn groupList(self: *ReadyNdjsonTraceWriter, w: *std.Io.Writer, field: []const u8, gids: []const u64) !void {
        try w.print(",\"{s}\":[", .{field});
        for (gids, 0..) |gid, i| {
            if (i != 0) try w.writeAll(",");
            try w.print("{d}", .{self.index(gid)});
        }
        try w.writeAll("]");
    }

    fn snap(self: *ReadyNdjsonTraceWriter, w: *std.Io.Writer, s: rt.GroupSnapshot) !void {
        try w.print(
            "{{\"g\":{d},\"gid\":{d},\"present\":{},\"term\":{d},\"vote\":{d},\"commit\":{d},\"last\":{d},\"stable\":{d},\"applied\":{d},\"has_ready\":{},\"msgs\":{d},\"reads\":{d},\"quiesced\":{},\"quarantined\":{},\"pending\":{}}}",
            .{ self.index(s.group), s.group, s.present, s.term, s.vote, s.commit, s.last, s.stable, s.applied, s.has_ready, s.messages, s.read_states, s.quiesced, s.quarantined, s.pending },
        );
    }

    fn write(self: *ReadyNdjsonTraceWriter, event: *const rt.Event) !void {
        const w = self.writer;
        switch (event.*) {
            .host_init => try self.head(w, "host_init"),
            .group_added => |s| {
                try self.head(w, "group_added");
                try self.group(w, "g", s.group);
                try w.writeAll(",\"snap\":");
                try self.snap(w, s);
            },
            .group_removed => |gid| {
                try self.head(w, "group_removed");
                try self.group(w, "g", gid);
            },
            .group_quiesced => |gid| {
                try self.head(w, "group_quiesced");
                try self.group(w, "g", gid);
            },
            .group_resumed => |gid| {
                try self.head(w, "group_resumed");
                try self.group(w, "g", gid);
            },
            .round_begin => |e| {
                try self.head(w, "round_begin");
                try w.print(",\"lane\":\"{s}\",\"max_ready_steps\":{d},\"ready_cursor\":{d},\"pending_apply\":{d},\"pending_outbox\":{d}", .{ @tagName(e.lane), e.max_ready_steps, e.ready_cursor, e.pending_apply, e.pending_outbox });
                try w.writeAll(",\"groups\":[");
                for (e.groups, 0..) |s, i| {
                    if (i != 0) try w.writeAll(",");
                    try self.snap(w, s);
                }
                try w.writeAll("]");
                try self.groupList(w, "fair_q", e.fair_q);
                try self.groupList(w, "cont_q", e.cont_q);
            },
            .drain_begin => |e| {
                try self.head(w, "drain_begin");
                try w.print(",\"lane\":\"{s}\"", .{@tagName(e.lane)});
                try self.groupList(w, "fair_q", e.fair_q);
                try self.groupList(w, "cont_q", e.cont_q);
            },
            .tick => |e| {
                try self.head(w, "tick");
                try self.group(w, "g", e.snap.group);
                try w.print(",\"hinted\":{},\"skipped\":{},\"snap\":", .{ e.hinted, e.skipped });
                try self.snap(w, e.snap);
            },
            .activity => |e| {
                try self.head(w, "activity");
                try self.group(w, "g", e.snap.group);
                try w.print(",\"kind\":\"{s}\",\"quarantined\":{},\"snap\":", .{ @tagName(e.kind), e.quarantined });
                try self.snap(w, e.snap);
            },
            .hint => |e| {
                try self.head(w, "hint");
                try self.group(w, "g", e.group);
            },
            .ready_pick => |e| {
                try self.head(w, "ready_pick");
                try self.group(w, "g", e.group);
                try w.print(",\"pass\":\"{s}\",\"fallback\":{}", .{ @tagName(e.pass), e.fallback });
            },
            .ready_outcome => |e| {
                try self.head(w, "ready_outcome");
                try self.group(w, "g", e.group);
                try w.print(
                    ",\"outcome\":\"{s}\",\"has_more\":{},\"persist\":{},\"msgs\":{d},\"committed\":{d},\"clo\":{d},\"chi\":{d},\"reads\":{d},\"conf\":{},\"heartbeats\":{d},\"snap\":",
                    .{ @tagName(e.outcome), e.has_more, e.persist, e.messages, e.committed, e.committed_lo, e.committed_hi, e.read_states, e.conf_applied, e.heartbeats },
                );
                try self.snap(w, e.snap);
            },
            .pass_end => |e| {
                try self.head(w, "pass_end");
                try w.print(",\"pass\":\"{s}\",\"steps\":{d},\"attempts\":{d},\"progressed\":{d},\"next_continuation\":{}", .{ @tagName(e.pass), e.steps, e.attempts, e.progressed, e.next_continuation });
                try self.groupList(w, "fair_q", e.fair_q);
                try self.groupList(w, "cont_q", e.cont_q);
            },
            .quarantine => |e| {
                try self.head(w, "quarantine");
                try self.group(w, "g", e.group);
                try w.print(",\"reason\":\"{s}\",\"incident\":{d},\"observed_bytes\":{d}", .{ e.reason, e.incident, e.observed_bytes });
            },
            .quarantine_resume => |e| {
                try self.head(w, "quarantine_resume");
                try self.group(w, "g", e.group);
                try w.print(",\"incident\":{d}", .{e.incident});
            },
            .transport_flush => |e| {
                try self.head(w, "transport_flush");
                try w.print(",\"msgs\":{d}", .{e.messages});
            },
            .apply => |e| {
                try self.head(w, "apply");
                try self.group(w, "g", e.group);
                try w.print(",\"entries\":{d},\"lo\":{d},\"hi\":{d},\"reads\":{d},\"snapshot\":{}", .{ e.entries, e.lo, e.hi, e.read_states, e.snapshot });
            },
        }
        try w.writeAll("}}\n");
    }
};
