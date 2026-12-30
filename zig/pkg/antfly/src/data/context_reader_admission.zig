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

//! A prior statement intent is a reader floor only while its original
//! voter configuration is provable. Older command decoders reject the
//! carries_statement_audience field and cannot replay past this entry.
//! Do not infer the independent reader from a batch or snapshot version.
const std = @import("std");
const raft = @import("raft_engine").core;
const batch = @import("raft_batch.zig");
const protocol = @import("../common/data_raft_protocol.zig");
const dependencies = @import("antfly_local_sources").storage_db_enrichment_context_dependency_store;

const Sha256 = std.crypto.hash.sha2.Sha256;
pub const max_intent_bytes = 128 * 1024;

pub const Scope = struct {
    group: u64,
    incarnation: u64,
    leader_term: u64,
    voters: usize,
    roster: [32]u8,

    pub fn eligible(self: Scope, version: u16, effect: u16, affirmative_peers: usize) bool {
        // The local leader is also a reader. Retained history can cover
        // missing voters only after an active majority has answered.
        return version == protocol.batch_context_inherited_rows_protocol_version and
            effect == protocol.statement_audience_protocol and
            self.voters >= 3 and affirmative_peers < self.voters and affirmative_peers >= self.voters / 2;
    }
};

/// Borrowed from the group under its Raft owner lock. No allocations,
/// storage calls, JSON decoding or network probes under that lock.
pub const History = struct {
    status: raft.Status,
    incarnation: u64,
    pending_conf: u64,
    stable: u64,
    entries: []const raft.Entry,

    pub fn capture(host: anytype, id: u64) ?History {
        const group = host.runtime_host.group(id) orelse return null;
        const core = &group.raw_node.raft;
        if (core.log.snapshot_index != 0) return null;
        return .{
            .status = group.status(),
            .incarnation = host.runtime_host.group_incarnations.get(id) orelse return null,
            .pending_conf = core.pending_conf_index,
            .stable = core.log.stable_index,
            .entries = core.log.entries.items,
        };
    }

    pub fn scope(self: History) ?Scope {
        const s = self.status;
        const c = s.conf_state;
        if (s.group_id == 0 or self.incarnation == 0 or s.soft.role != .leader or
            s.soft.leader_id != s.id or s.hard.current_term == 0 or
            c.voters.len < 3 or c.learners.len != 0 or c.learners_next.len != 0 or
            c.voters_outgoing.len != 0 or c.auto_leave or
            std.mem.indexOfScalar(u64, c.voters, s.id) == null or
            self.pending_conf > s.applied_index or s.applied_index > s.hard.commit_index or
            s.hard.commit_index > s.last_index or s.last_index != self.entries.len or
            self.entries.len > 4096) return null;
        return .{
            .group = s.group_id,
            .incarnation = self.incarnation,
            .leader_term = s.hard.current_term,
            .voters = c.voters.len,
            .roster = digest(std.mem.sliceAsBytes(c.voters)),
        };
    }

    // Require a contiguous log from genesis, including its pending tail.
    // This rejects replacement followed by restoration of the same IDs.
    // A compacted or long history needs the ordinary all-reader probe.
    fn unchanged(self: History, expected: Scope) bool {
        if (!std.meta.eql(expected, self.scope() orelse return false)) return false;
        var term: u64 = 0;
        for (self.entries, 1..) |entry, index| {
            if (entry.index != index or entry.entry_type != .normal or entry.term == 0 or
                entry.term < term or entry.term > expected.leader_term) return false;
            term = entry.term;
        }
        return true;
    }

    pub fn candidate(self: History, expected: Scope) ?Pin {
        if (!self.unchanged(expected)) return null;
        var remaining: usize = 1024 * 1024;
        var index: usize = @intCast(@min(self.status.applied_index, self.stable));
        while (index != 0) : (index -= 1) {
            const entry = self.entries[index - 1];
            if (entry.data.len > max_intent_bytes) continue;
            if (entry.data.len > remaining) return null;
            remaining -= entry.data.len;
            if (std.mem.indexOf(u8, entry.data, "\"carries_statement_audience\":true") == null) continue;
            return .{ .scope = expected, .index = entry.index, .term = entry.term, .digest = digest(entry.data) };
        }
        return null;
    }
};

fn digest(bytes: []const u8) [32]u8 {
    var result: [32]u8 = undefined;
    Sha256.hash(bytes, &result, .{});
    return result;
}

pub const Pin = struct {
    scope: Scope,
    index: u64,
    term: u64,
    digest: [32]u8,

    pub fn current(self: Pin, host: anytype) bool {
        return self.matches(History.capture(host, self.scope.group) orelse return false);
    }

    fn matches(self: Pin, history: History) bool {
        if (!history.unchanged(self.scope) or self.index == 0 or
            self.index > @min(history.status.applied_index, history.stable)) return false;
        const entry = history.entries[@intCast(self.index - 1)];
        return self.term == entry.term and entry.data.len <= max_intent_bytes and
            std.mem.eql(u8, &self.digest, &digest(entry.data));
    }

    /// The literal field scan is only a candidate lookup. Require the
    /// identical committed projection and a typed statement intent.
    pub fn verify(self: Pin, a: std.mem.Allocator, durable: u16, bytes: []const u8) !bool {
        if (durable < protocol.batch_context_inherited_rows_protocol_version or
            bytes.len > max_intent_bytes or !std.mem.eql(u8, &self.digest, &digest(bytes))) return false;
        if (!batch.looksLikeEnvelope(bytes)) return false;
        var decoded = try batch.decodeForApply(a, bytes);
        defer decoded.deinit(a);
        if (decoded != .batch or decoded.batch.protocol_barrier_version != null) return false;
        const command = decoded.batch.batch.req.context_dependency orelse return false;
        if (!command.carries_statement_audience) return false;
        for (command.puts) |put| {
            const key = try a.alloc(u8, put.key.len / 2);
            defer a.free(key);
            _ = try std.fmt.hexToBytes(key, put.key);
            if (!std.mem.startsWith(u8, key, &dependencies.familyPrefix(dependencies.intent_family)) or
                dependencies.intentDocKey(key) == null) continue;
            const value = try a.alloc(u8, put.value.len / 2);
            defer a.free(value);
            _ = try std.fmt.hexToBytes(value, put.value);
            if ((try dependencies.intentEvidence(a, key, value)).statement_audience) return true;
        }
        return false;
    }
};

const consumer_tests = if (@hasDecl(@import("antfly_source_root"), "implementation_tests_only") and
    @import("antfly_source_root").implementation_tests_only) struct {} else struct {
    test "raft model protocol preflight checks the artifact reader independently of the batch floor after cold voter loss" {
        const t = std.testing;
        const a = t.allocator;
        const floor = protocol.batch_context_inherited_rows_protocol_version;
        const effect = protocol.statement_audience_protocol;
        const key = try dependencies.intentKeyAlloc(a, "doc", "summary");
        defer a.free(key);
        const encoded = try std.fmt.allocPrint(a, "{x}", .{key});
        defer a.free(encoded);
        const value = std.fmt.bytesToHex("{\"statement_coverage\":true}", .lower);
        const intent = try batch.encode(a, "docs", .{ .context_dependency = .{
            .puts = &.{.{ .key = encoded, .value = &value }},
            .carries_statement_audience = true,
        } });
        defer a.free(intent);
        var entries = [_]raft.Entry{
            .{ .term = 1, .index = 1 },
            .{ .term = 1, .index = 2, .data = intent },
            .{ .term = 2, .index = 3 },
            .{ .term = 2, .index = 4 },
        };
        var history = History{
            .status = .{
                .id = 2,
                .group_id = 7,
                .soft = .{ .leader_id = 2, .role = .leader },
                .hard = .{ .current_term = 2, .commit_index = 3 },
                .conf_state = .{ .voters = @constCast(&[_]u64{ 1, 2, 3 }) },
                .last_index = 4,
                .applied_index = 3,
            },
            .incarnation = 8,
            .pending_conf = 2,
            .stable = 3,
            .entries = &entries,
        };
        const scope = history.scope().?;
        const pin = history.candidate(scope).?;
        try t.expect(scope.eligible(floor, effect, 1));
        try t.expect(!scope.eligible(floor, effect, 0));
        try t.expect(!scope.eligible(floor + 1, effect, 1));
        try t.expect(!scope.eligible(floor, effect + 1, 1));
        try t.expect(pin.matches(history));
        try t.expect(try pin.verify(a, floor, intent));
        try t.expect(!try pin.verify(a, floor - 1, intent));
        try t.expect(!try pin.verify(a, floor, intent[1..]));

        // Even a valid command and literal field must identify a real intent.
        const other = try batch.encode(a, "docs", .{ .context_dependency = .{
            .puts = &.{.{ .key = "01", .value = "02" }},
            .carries_statement_audience = true,
        } });
        defer a.free(other);
        entries[1].data = other;
        try t.expect(!pin.matches(history));
        try t.expect(!try history.candidate(scope).?.verify(a, floor, other));
        entries[1].data = intent;

        inline for (.{ "learners", "learners_next", "voters_outgoing" }) |field| {
            var changed = history;
            @field(changed.status.conf_state, field) = @constCast(&[_]u64{4});
            try t.expect(changed.candidate(scope) == null);
        }
        var replaced = history;
        replaced.status.conf_state.voters = @constCast(&[_]u64{ 4, 2, 3 });
        try t.expect(!pin.matches(replaced));
        replaced = history;
        replaced.incarnation += 1;
        try t.expect(!pin.matches(replaced));
        replaced = history;
        replaced.status.hard.current_term += 1;
        try t.expect(!pin.matches(replaced));
        replaced = history;
        replaced.pending_conf = 4;
        try t.expect(!pin.matches(replaced));
        replaced = history;
        replaced.entries = entries[1..];
        try t.expect(!pin.matches(replaced));
        entries[0].index = 2;
        try t.expect(history.candidate(scope) == null);
        entries[0].index = 1;
        entries[0].entry_type = .conf_change;
        try t.expect(!pin.matches(history));
        entries[0].entry_type = .normal;
        entries[3].entry_type = .conf_change_v2;
        try t.expect(!pin.matches(history));
        entries[3].entry_type = .normal;
        history.stable = 1;
        try t.expect(history.candidate(scope) == null);
        history.stable = 3;
        history.pending_conf = 1;
        history.status.applied_index = 1;
        try t.expect(history.candidate(scope) == null);
        history.status.applied_index = 3;
        history.status.hard.commit_index = 1;
        try t.expect(history.candidate(scope) == null);
    }
};
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}
