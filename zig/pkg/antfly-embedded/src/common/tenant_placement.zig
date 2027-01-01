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
const stable_sort = @import("stable_sort.zig");
const S = []const u8;
const A = std.mem.Allocator;

pub const Indexes = enum { adaptive, shared, dedicated };
pub const Groups = enum { shared, dedicated, coalesce, partition };

/// A provisioned, protected physical table with its own native engines.
/// Only deployment configuration can enroll a target. No request allocates
/// a group or selects a destination name.
pub const Partition = struct {
    tenant_id: S,
    name: S,
    mode: enum { shared, dedicated, automatic, catalog },
    /// Catalog pools multiplex the same protected destination. An exact
    /// per-tenant control record and an authorized worker are still required.
    pooled: bool = false,
    generation: u64 = 1,
    /// Reserved data processes. Enforced by the deployment controller.
    isolate: bool = false,
    promote_writes: u32 = 1000,
    demote_writes: u32 = 50,
    window_ms: u32 = 60000,
    windows: u8 = 3,
    cooldown_ms: u32 = 900000,

    pub fn validate(self: Partition) !void {
        if (self.pooled != (self.tenant_id.len == 0) or (self.pooled and (self.mode != .catalog or self.isolate)) or
            self.tenant_id.len > 256 or std.mem.indexOfScalar(u8, self.tenant_id, 0) != null or
            !std.unicode.utf8ValidateSlice(self.tenant_id) or self.name.len == 0 or self.name.len > 63 or
            self.generation == 0 or self.promote_writes <= self.demote_writes or self.window_ms < 1000 or self.windows < 2 or
            self.cooldown_ms < self.window_ms) return error.InvalidConfig;
        for (self.name, 0..) |c, i| if (c != '_' and !std.ascii.isLower(c) and !(i > 0 and std.ascii.isDigit(c))) return error.InvalidConfig;
    }
};

pub const Owner = struct {
    target: u64,
    partition: u64,
    epoch: u64,
    moved_ms: u64,

    pub fn dedicated(self: Owner, root: u64, candidate: u64) !bool {
        if (self.partition != candidate or root == candidate or (self.target != candidate and self.target != root) or
            (self.epoch == 0 and (self.target != root or self.moved_ms != 0))) return error.Forbidden;
        return self.target == candidate;
    }
};

/// A single durable record per configured pair, advanced with a CAS.
/// Count committed change batches on the current owner. A stale, skipped
/// or backwards sample cannot contribute to a consecutive streak.
pub const Observation = struct {
    epoch: u64,
    generation: u64,
    at_ms: u64,
    sequence: u64,
    streak: u8 = 0,
    moving: bool = false,
    work: ?control.Work = null,
    pressure: ?std.meta.FieldEnum(control.Work) = null,

    pub fn sample(self: Observation, p: Partition, owner: Owner, sequence: u64, now: u64) !Observation {
        return self.measure(p, owner, sequence, now, null, null);
    }

    pub fn measure(self: Observation, p: Partition, owner: Owner, sequence: u64, now: u64, request: ?control.Request, work_sample: ?control.Work) !Observation {
        const reset: Observation = .{ .epoch = owner.epoch, .generation = p.generation, .at_ms = now, .sequence = sequence, .work = work_sample };
        if ((self.work == null) != (work_sample == null)) return reset;
        if (self.epoch != owner.epoch or self.generation != p.generation) return reset;
        if (sequence < self.sequence) return error.VersionConflict;
        // Group members keep sampling until the common decision is durable.
        // A single cold member must not latch an old vote for demotion.
        if ((self.moving and (request == null or (request.?.mode != .observe and request.?.members.len == 0))) or now -| self.at_ms < p.window_ms) return self;
        if (now - self.at_ms >= @as(u64, p.window_ms) * 2 or (owner.epoch != 0 and now -| owner.moved_ms < p.cooldown_ms)) return reset;
        const work = @as(u128, sequence - self.sequence) * p.window_ms;
        const duration: u128 = now - self.at_ms;
        const dedicated = owner.target == owner.partition;
        var next = reset;
        if (request) |r| next.pressure = try control.Work.signal(self.work orelse return error.InvalidConfig, work_sample orelse return error.InvalidConfig, r, now - self.at_ms, p.window_ms, dedicated);
        const trigger = if (dedicated) next.pressure == null and work <= duration * p.demote_writes else next.pressure != null or work >= duration * p.promote_writes;
        if (trigger) {
            next.streak = self.streak +| 1;
            next.moving = next.streak >= (if (dedicated and request != null) request.?.cold_windows orelse p.windows else p.windows);
        }
        return next;
    }
};

test "move decisions need consecutive measured windows and expire across owners and profiles" {
    var p = Partition{ .tenant_id = "a", .name = "copy", .mode = .automatic, .promote_writes = 10, .demote_writes = 1, .windows = 2, .window_ms = 1000, .cooldown_ms = 3000 };
    var owner = Owner{ .target = 7, .partition = 9, .epoch = 0, .moved_ms = 0 };
    var s = Observation{ .epoch = 0, .generation = 1, .at_ms = 0, .sequence = 0 };
    s = try s.sample(p, owner, 11, 1000);
    try std.testing.expectEqual(1, s.streak);
    try std.testing.expectError(error.VersionConflict, s.sample(p, owner, 10, 2000));
    try std.testing.expectEqual(s, try s.sample(p, owner, 99, 900));
    s = try s.sample(p, owner, 400, 3000);
    try std.testing.expectEqual(0, s.streak);
    s = try s.sample(p, owner, 411, 4100);
    s = try s.sample(p, owner, 421, 5100);
    try std.testing.expect(s.moving);
    owner = .{ .target = 9, .partition = 9, .epoch = 1, .moved_ms = 5100 };
    s = try s.sample(p, owner, 1, 5100);
    s = try s.sample(p, owner, 1, 6500);
    try std.testing.expectEqual(0, s.streak);
    s = try s.sample(p, owner, 1, 8100);
    s = try s.sample(p, owner, 1, 9100);
    try std.testing.expect(s.moving);
    p.generation += 1;
    try std.testing.expect(!(try s.sample(p, owner, 1, 9500)).moving);
    try std.testing.expectError(error.Forbidden, owner.dedicated(7, 8));
}

pub const Limits = struct {
    document_units: ?u16 = null,
    concurrency: ?u16 = null,
    reserved_slots: u16 = 0,
    maintenance_concurrency: ?u16 = null,
    cluster_concurrency: ?u16 = null,
    requests_per_minute: ?u32 = null,
    memory_bytes: ?usize = null,
    scan_rows: ?usize = null,
    spill_bytes: ?u64 = null,
    evidence_rows: usize = 65536,
    evidence_bytes: ?usize = null,
    candidates: usize = 16384,
    index_read_bytes: usize = 16 << 20,
    index_write_bytes: usize = 16 << 20,
    result_bytes: ?usize = null,
    posting_bytes: ?u64 = null,
    timeout_ms: ?u32 = null,

    const max_publication_bytes = 24 << 20;

    /// An explicit operator budget includes the visibility record. Without
    /// an override, keep the publisher and grant limits independent.
    pub fn publicationBytes(self: Limits, visibility_bytes: usize) usize {
        const total = self.evidence_bytes orelse return max_publication_bytes;
        return total -| visibility_bytes;
    }

    pub fn documentMemory(self: Limits) usize {
        const ceiling = 128 << 20;
        return @min(ceiling, self.memory_bytes orelse ceiling);
    }

    pub fn tighten(self: Limits, sql: anytype) void {
        if (self.memory_bytes) |n| sql.retained_bytes = @min(n, sql.retained_bytes);
        if (self.scan_rows) |n| sql.scan_rows = @min(n, sql.scan_rows);
        if (self.spill_bytes) |n| sql.spill_bytes = @min(n, sql.spill_bytes);
    }

    fn validate(self: Limits) !void {
        if (self.cluster_concurrency == 0 or (self.cluster_concurrency orelse 0) > 256 or self.requests_per_minute == 0) return error.InvalidConfig;
        if (self.memory_bytes == 0 or self.scan_rows == 0 or self.evidence_rows == 0 or self.evidence_rows > 65536 or
            self.evidence_bytes == 0 or (self.evidence_bytes orelse 0) > max_publication_bytes) return error.InvalidConfig;
        if (self.document_units == 0 or self.concurrency == 0 or self.maintenance_concurrency == 0 or self.candidates == 0 or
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
    // The inventory bounds cost. All automatic workers in a cluster
    // share a durable start-rate limit, independent of ingress count.
    automatic_slots: u16 = 0,
    /// Permit local administrators to manage preauthorized catalog pairs.
    sql_management: bool = false,
    /// Run admitted catalog plans on the native maintenance scheduler.
    managed_workers: bool = false,
    transfers: ?control.Budget = null,
    migration_interval_ms: u32 = 60000,
    /// Unserved destinations only. Classification for layout cannot
    /// substitute for admitting the table through the policy registry.
    staging_table_ids: []const u64 = &.{},
    /// Classify the immutable tenant index page spans in the grants table.
    tenant_index_ranges: bool = false,
    overrides: []const Rule = &.{},
    shared_slots: ?u32 = null,
    document_units: ?u32 = null,
    // Opaque deployment acknowledgement, never routing authority.
    revision: ?S = null,

    pub fn validate(self: Policy, tenant_keys: bool) !void {
        if ((self.sql_management or self.managed_workers) and (self.transfers == null or self.automatic_slots == 0)) return error.InvalidConfig;
        if (self.transfers) |b| try b.validate();
        if (self.revision) |value| {
            if (value.len != 64) return error.InvalidConfig;
            for (value) |c| if (!std.ascii.isDigit(c) and (c < 'a' or c > 'f')) return error.InvalidConfig;
        }
        if (self.document_units == 0 or self.shared_slots == 0 or self.overrides.len > 4096) return error.InvalidConfig;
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
            // A whole-table handoff requires at least three healthy voters,
            // independently of the optional host isolation contract.
            if (rule.consensus_groups == .partition and rule.node_ids.len < 3) return error.InvalidConfig;
            if (rule.node_ids.len > 256 or (rule.node_ids.len != 0 and rule.consensus_groups != .dedicated and rule.consensus_groups != .partition)) return error.InvalidConfig;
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
        stable_sort.sort(Rule, rules, {}, Rule.before);
        const staging = try a.dupe(u64, self.staging_table_ids);
        errdefer a.free(staging);
        var copy = self;
        copy.overrides = rules;
        copy.staging_table_ids = staging;
        copy.revision = if (self.revision) |r| try a.dupe(u8, r) else null;
        return copy;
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

pub const control = @import("tenant_control.zig");

test "document, tool and worker memory limits only tighten the local ceiling" {
    try std.testing.expectEqual(128 << 20, (Limits{}).documentMemory());
    try std.testing.expectEqual(128 << 20, (Limits{ .memory_bytes = 256 << 20 }).documentMemory());
    try std.testing.expectEqual(8 << 20, (Limits{ .memory_bytes = 8 << 20 }).documentMemory());
}

test "explicit evidence budgets account for visibility without reducing the legacy maximum" {
    const maximum = 24 << 20;
    try std.testing.expectEqual(maximum, (Limits{}).publicationBytes(32 << 10));
    const limited: Limits = .{ .evidence_bytes = maximum };
    try limited.validate();
    try std.testing.expectEqual(maximum - 200, limited.publicationBytes(200));
    try std.testing.expectEqual(0, (Limits{ .evidence_bytes = 1 }).publicationBytes(200));
    try std.testing.expectError(error.InvalidConfig, (Limits{ .evidence_bytes = 0 }).validate());
    try std.testing.expectError(error.InvalidConfig, (Limits{ .evidence_bytes = maximum + 1 }).validate());
}

test "serving clone retains transfer limits and metering" {
    const policy = Policy{ .automatic_slots = 3, .document_units = 9, .transfers = .{ .concurrent = 2, .page_rows = 4, .meter_reads = true } };
    const serving = try policy.clone(std.testing.allocator);
    defer serving.deinit(std.testing.allocator);
    try std.testing.expectEqual(policy.transfers, serving.transfers);
    try std.testing.expectEqual(policy.document_units, serving.document_units);
}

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
            if (rule.consensus_groups == .partition) continue;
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
        stable_sort.sort(Span, spans.items, {}, Span.less);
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
