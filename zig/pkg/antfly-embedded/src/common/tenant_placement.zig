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

//! Operator intent only. No request field selects a placement or an identity.
const std = @import("std");
const S = []const u8;
const A = std.mem.Allocator;

pub const Indexes = enum { adaptive, shared, dedicated };
pub const Groups = enum { shared, dedicated, coalesce };

pub const Limits = struct {
    concurrency: ?u16 = null,
    reserved_slots: u16 = 0,
    maintenance_concurrency: ?u16 = null,
    cluster_concurrency: ?u16 = null,
    requests_per_minute: ?u32 = null,
    memory_bytes: ?usize = null,
    scan_rows: ?usize = null,
    spill_bytes: ?u64 = null,
    evidence_rows: usize = 65536,
    evidence_bytes: usize = 24 << 20,
    candidates: usize = 16384,
    index_read_bytes: usize = 16 << 20,
    index_write_bytes: usize = 16 << 20,
    result_bytes: ?usize = null,
    posting_bytes: ?u64 = null,
    timeout_ms: ?u32 = null,

    pub fn tighten(self: Limits, sql: anytype) void {
        if (self.memory_bytes) |n| sql.retained_bytes = @min(n, sql.retained_bytes);
        if (self.scan_rows) |n| sql.scan_rows = @min(n, sql.scan_rows);
        if (self.spill_bytes) |n| sql.spill_bytes = @min(n, sql.spill_bytes);
    }

    fn validate(self: Limits) !void {
        if (self.cluster_concurrency == 0 or (self.cluster_concurrency orelse 0) > 256 or self.requests_per_minute == 0) return error.InvalidConfig;
        if (self.memory_bytes == 0 or self.scan_rows == 0 or self.evidence_rows == 0 or self.evidence_rows > 65536 or
            self.evidence_bytes == 0 or self.evidence_bytes > 24 << 20) return error.InvalidConfig;
        if (self.concurrency == 0 or self.maintenance_concurrency == 0 or self.candidates == 0 or
            self.candidates > 16384 or self.posting_bytes == 0 or self.result_bytes == 0 or self.timeout_ms == 0) return error.InvalidConfig;
        inline for (.{ self.index_read_bytes, self.index_write_bytes }) |n| {
            if (n == 0 or n > 16 << 20) return error.InvalidConfig;
        }
    }
};

pub const Rule = struct {
    tenant_id: S,
    indexes: Indexes = .adaptive,
    consensus_groups: Groups = .shared,
    /// Exclusive data-node pool. Empty means the ordinary shared pool.
    node_ids: []const u64 = &.{},
    limits: Limits = .{},

    fn before(_: void, left: Rule, right: Rule) bool {
        return std.mem.lessThan(u8, left.tenant_id, right.tenant_id);
    }
};

pub const Policy = struct {
    /// Unserved destinations only. Classification for layout cannot
    /// substitute for admitting the table through the policy registry.
    staging_table_ids: []const u64 = &.{},
    overrides: []const Rule = &.{},
    shared_slots: ?u32 = null,
    // Opaque deployment acknowledgement, never routing authority.
    revision: ?S = null,

    pub fn validate(self: Policy, tenant_keys: bool) !void {
        if (self.revision) |value| {
            if (value.len != 64) return error.InvalidConfig;
            for (value) |c| if (!std.ascii.isDigit(c) and (c < 'a' or c > 'f')) return error.InvalidConfig;
        }
        if (self.shared_slots == 0 or self.overrides.len > 4096) return error.InvalidConfig;
        const a = std.heap.page_allocator;
        var tenants: std.StringHashMapUnmanaged(void) = .empty;
        defer tenants.deinit(a);
        var nodes: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer nodes.deinit(a);
        for (self.overrides) |rule| {
            const id = rule.tenant_id;
            if (id.len == 0 or id.len > 256 or std.mem.indexOfScalar(u8, id, 0) != null or !std.unicode.utf8ValidateSlice(id) or
                (try tenants.getOrPut(a, id)).found_existing) return error.InvalidConfig;
            try rule.limits.validate();
            if (rule.consensus_groups != .shared and !tenant_keys) return error.InvalidConfig;
            if (rule.node_ids.len > 256 or (rule.node_ids.len != 0 and rule.consensus_groups != .dedicated)) return error.InvalidConfig;
            for (rule.node_ids) |node| {
                if (node == 0 or (try nodes.getOrPut(a, node)).found_existing) return error.InvalidConfig;
            }
        }
    }

    pub fn clone(self: Policy, a: A) !Policy {
        const rules = try a.dupe(Rule, self.overrides);
        errdefer a.free(rules);
        var n: usize = 0;
        errdefer for (rules[0..n]) |r| {
            a.free(r.tenant_id);
            a.free(r.node_ids);
        };
        for (rules) |*r| {
            r.tenant_id = try a.dupe(u8, r.tenant_id);
            errdefer a.free(r.tenant_id);
            r.node_ids = try a.dupe(u64, r.node_ids);
            n += 1;
        }
        std.mem.sort(Rule, rules, {}, Rule.before);
        const staging = try a.dupe(u64, self.staging_table_ids);
        errdefer a.free(staging);
        return .{ .overrides = rules, .staging_table_ids = staging, .shared_slots = self.shared_slots, .revision = if (self.revision) |r| try a.dupe(u8, r) else null };
    }
    pub fn deinit(self: Policy, a: A) void {
        a.free(self.staging_table_ids);
        if (self.revision) |r| a.free(r);
        for (self.overrides) |r| {
            a.free(r.tenant_id);
            a.free(r.node_ids);
        }
        a.free(self.overrides);
    }

    /// The serving config owns a sorted clone. Absent overrides are shared.
    pub fn forTenant(self: Policy, tenant: S) Rule {
        var rest = self.overrides;
        while (rest.len != 0) {
            const mid = rest.len / 2;
            switch (std.mem.order(u8, rest[mid].tenant_id, tenant)) {
                .eq => return rest[mid],
                .lt => rest = rest[mid + 1 ..],
                .gt => rest = rest[0..mid],
            }
        }
        return .{ .tenant_id = tenant };
    }
};

const Span = struct {
    start: S,
    end: S,
    rule: Rule,
    fn less(_: void, l: Span, r: Span) bool {
        return std.mem.lessThan(u8, l.start, r.start);
    }
};

// Compiled once per reconciliation. The primary key order is base64url
// order, which need not match raw tenant ID order.
pub const Plan = struct {
    spans: []const Span = &.{},
    reserved: std.AutoHashMapUnmanaged(u64, void) = .empty,

    pub fn init(a: A, policy: Policy) !Plan {
        var result: Plan = .{};
        errdefer result.deinit(a);
        var spans: std.ArrayList(Span) = .empty;
        defer spans.deinit(a);
        errdefer for (spans.items) |s| {
            a.free(s.start);
            a.free(s.end);
        };
        for (policy.overrides) |rule| {
            if (rule.consensus_groups == .shared) continue;
            for (rule.node_ids) |id| try result.reserved.put(a, id, {});
            const codec = std.base64.url_safe_no_pad.Encoder;
            const n = codec.calcSize(rule.tenant_id.len);
            const start = try a.alloc(u8, n + 3);
            errdefer a.free(start);
            @memcpy(start[0..2], "t/");
            _ = codec.encode(start[2..][0..n], rule.tenant_id);
            start[n + 2] = '/';
            const end = try a.dupe(u8, start);
            errdefer a.free(end);
            end[n + 2] = '0';
            try spans.append(a, .{ .start = start, .end = end, .rule = rule });
        }
        std.mem.sort(Span, spans.items, {}, Span.less);
        result.spans = try spans.toOwnedSlice(a);
        return result;
    }

    pub fn deinit(self: *Plan, a: A) void {
        for (self.spans) |s| {
            a.free(s.start);
            a.free(s.end);
        }
        a.free(self.spans);
        self.reserved.deinit(a);
    }

    fn first(self: Plan, from: S) usize {
        var lo: usize = 0;
        var hi = self.spans.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            if (std.mem.lessThan(u8, from, self.spans[mid].end)) hi = mid else lo = mid + 1;
        }
        return lo;
    }

    // A half-open range may already lie entirely inside a large tenant.
    // Its interior splits remain governed by ordinary size policy.
    pub fn cut(self: Plan, from: S, to: S) ?S {
        for (self.spans[self.first(from)..]) |s| {
            if (to.len != 0 and !std.mem.lessThan(u8, s.start, to)) break;
            if (s.rule.consensus_groups != .dedicated) continue;
            const key = if (std.mem.lessThan(u8, from, s.start)) s.start else s.end;
            if (to.len == 0 or std.mem.lessThan(u8, key, to)) return key;
            break;
        }
        return null;
    }

    pub fn coalesce(self: Plan, at: S) bool {
        const i = self.first(at);
        return (i < self.spans.len and self.spans[i].rule.consensus_groups == .coalesce and std.mem.eql(u8, self.spans[i].start, at)) or
            (i > 0 and self.spans[i - 1].rule.consensus_groups == .coalesce and std.mem.eql(u8, self.spans[i - 1].end, at));
    }

    pub fn pool(self: Plan, from: S, to: S) []const u64 {
        const i = self.first(from);
        if (i == self.spans.len or to.len == 0) return &.{};
        const s = self.spans[i];
        if (std.mem.lessThan(u8, from, s.start) or std.mem.lessThan(u8, s.end, to)) return &.{};
        return s.rule.node_ids;
    }

    pub fn allows(self: Plan, nodes: []const u64, node: u64) bool {
        if (nodes.len == 0) return !self.reserved.contains(node);
        return std.mem.indexOfScalar(u64, nodes, node) != null;
    }
};

test "tenant placement protects both boundaries, permits interior ranges and releases demoted tenants" {
    const a = std.testing.allocator;
    const policy: Policy = .{ .overrides = &.{
        .{ .tenant_id = "b", .consensus_groups = .coalesce },
        .{ .tenant_id = "a", .consensus_groups = .dedicated, .node_ids = &.{8} },
    } };
    try policy.validate(true);
    try std.testing.expectError(error.InvalidConfig, policy.validate(false));
    const copy = try policy.clone(a);
    defer copy.deinit(a);
    try std.testing.expectEqual(Groups.shared, copy.forTenant("c").consensus_groups);
    try std.testing.expectEqual(Groups.dedicated, copy.forTenant("a").consensus_groups);
    var plan = try Plan.init(a, copy);
    defer plan.deinit(a);
    try std.testing.expectEqualStrings("t/YQ/", plan.cut("", "").?);
    try std.testing.expectEqualStrings("t/YQ0", plan.cut("t/YQ/", "").?);
    try std.testing.expect(plan.cut("t/YQ/", "t/YQ0") == null);
    try std.testing.expect(plan.cut("t/YQ/MQ", "t/YQ0") == null);
    try std.testing.expectEqualSlices(u64, &.{8}, plan.pool("t/YQ/MQ", "t/YQ0"));
    try std.testing.expectEqual(0, plan.pool("", "t/YQ0").len);
    try std.testing.expect(plan.coalesce("t/Yg/") and plan.coalesce("t/Yg0"));
    try std.testing.expect(!plan.coalesce("t/YQ0"));
}
