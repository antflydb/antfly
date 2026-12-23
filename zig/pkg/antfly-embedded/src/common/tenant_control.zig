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

//! Versioned operator requests and bounded transfer accounting. Authority
//! always comes from the separately authenticated tenant and owner record.
const std = @import("std");
const S = []const u8;

/// Bounded read-side sampling. Eviction drops estimates without pooling
/// different identities. An idle or new tenant makes no storage requests.
pub const Meter = struct {
    const Slot = struct { tag: [32]u8 = @splat(0), start: u64 = 0, recent: u64 = 0, work: Work = .{} };
    const Bucket = struct { mutex: std.Io.Mutex = .init, entries: [4]Slot = @splat(.{}) };
    buckets: [64]Bucket = @splat(.{}),

    pub fn record(self: *Meter, root: u64, tenant: S, at_ms: u64, delta: Work) ?Work {
        var state = std.crypto.hash.Blake3.init(.{});
        state.update(std.mem.asBytes(&root));
        state.update(tenant);
        var tag: [32]u8 = undefined;
        state.final(&tag);
        const bucket = &self.buckets[tag[0] % self.buckets.len];
        bucket.mutex.lockUncancelable(std.Options.debug_io);
        defer bucket.mutex.unlock(std.Options.debug_io);
        var victim = &bucket.entries[0];
        for (&bucket.entries) |*entry| {
            if (std.meta.eql(entry.tag, tag)) {
                entry.recent = at_ms;
                if (at_ms < entry.start or at_ms - entry.start >= 60000) {
                    entry.work = .{};
                    entry.start = at_ms;
                }
                entry.work.add(delta);
                if (at_ms - entry.start < 1000) return null;
                const result = entry.work;
                entry.work = .{};
                entry.start = at_ms;
                return result;
            }
            if (entry.recent < victim.recent) victim = entry;
        }
        victim.* = .{ .tag = tag, .recent = at_ms, .start = at_ms, .work = delta };
        return null;
    }
};

test "a hundred thousand cold scopes allocate no per-tenant counters" {
    var meter = Meter{};
    var buf: [12]u8 = undefined;
    for (0..100000) |i| {
        const id = try std.fmt.bufPrint(&buf, "{d}", .{i});
        try std.testing.expect(meter.record(1, id, i + 1, .{ .reads = 1 }) == null);
    }
    try std.testing.expect(meter.record(1, "hot", 110000, .{ .reads = 1 }) == null);
    try std.testing.expect(meter.record(2, "hot", 110500, .{ .reads = 3 }) == null);
    try std.testing.expectEqual(2, meter.record(1, "hot", 111000, .{ .reads = 1 }).?.reads);
    try std.testing.expect(meter.record(1, "hot", 410000, .{ .reads = 1 }) == null);
}

pub const Budget = struct {
    concurrent: u16 = 1,
    lease_ms: u32 = 60000,
    bytes_per_second: u64 = 100 << 20,
    page_rows: u8 = 64,
    meter_reads: bool = false,
    target_page_ms: u32 = 0,
    foreground_slots: u16 = 0,
    page_quantum: u8 = 0,

    pub fn validate(self: Budget) !void {
        if (self.concurrent == 0 or self.concurrent > 256 or self.lease_ms < 1000 or self.lease_ms > 300000 or
            self.bytes_per_second < 2 << 20 or self.page_rows == 0 or self.page_rows > 128 or self.target_page_ms > 30000 or self.page_quantum > 64) return error.InvalidConfig;
    }
};

pub const Member = struct { root: u64, target: u64, source: S };
pub const Goal = enum { shared, dedicated, automatic, observe, indexes, retire };
pub const Request = struct {
    root: u64,
    target: u64,
    generation: u64,
    mode: Goal,
    worker: S,
    text: bool = false,
    vector: bool = false,
    members: []const Member = &.{},
    promote: Work = .{},
    demote: Work = .{},
    cold_windows: ?u8 = null,

    pub fn validate(self: Request, root: u64, target: u64, floor: u64) !void {
        if (self.root != root or self.target != target or root == 0 or target == 0 or root == target or
            self.generation < floor or self.generation == 0 or self.worker.len > 256 or
            !(std.mem.startsWith(u8, self.worker, "basic:") and self.worker.len > 6 or
                std.mem.startsWith(u8, self.worker, "api-key:") and self.worker.len > 8) or
            std.mem.indexOfScalar(u8, self.worker, 0) != null or
            (self.mode == .indexes) != (self.text or self.vector) or
            self.members.len > 8 or (self.members.len > 0 and (self.mode == .indexes or self.mode == .retire)) or
            (self.cold_windows orelse 2) < 2) return error.InvalidConfig;
        inline for (@typeInfo(Work).@"struct".field_names) |f| {
            const hot = @field(self.promote, f);
            const cold = @field(self.demote, f);
            if ((hot != 0 or cold != 0) and hot <= cold) return error.InvalidConfig;
        }
        var found = false;
        for (self.members, 0..) |m, i| {
            if (m.root == 0 or m.target == 0 or m.root == m.target or m.source.len == 0 or m.source.len > 63 or
                (i > 0 and self.members[i - 1].root >= m.root)) return error.InvalidConfig;
            if (m.root == root and m.target == target) found = true;
            for (self.members[0..i]) |other| if (other.target == m.target or other.root == m.target or other.target == m.root) return error.InvalidConfig;
        }
        if (self.members.len != 0 and (!found or self.members.len < 2)) return error.InvalidConfig;
    }
};

pub const Work = struct {
    reads: u64 = 0,
    read_bytes: u64 = 0,
    write_bytes: u64 = 0,
    text_queries: u64 = 0,
    vector_queries: u64 = 0,
    candidates: u64 = 0,
    index_bytes: u64 = 0,
    service_us: u64 = 0,

    pub fn add(self: *Work, delta: Work) void {
        inline for (@typeInfo(Work).@"struct".field_names) |f| @field(self.*, f) +|= @field(delta, f);
    }
    pub fn needsReads(self: Work) bool {
        var other = self;
        other.write_bytes = 0;
        return !std.meta.eql(other, Work{});
    }
    pub fn signal(previous: Work, now: Work, request: Request, elapsed: u64, window: u32, dedicated: bool) !?std.meta.FieldEnum(Work) {
        inline for (@typeInfo(Work).@"struct".field_names) |f| {
            const hot = @field(request.promote, f);
            if (hot != 0) {
                const prior = @field(previous, f);
                const current = @field(now, f);
                if (current < prior) return error.VersionConflict;
                const amount = @as(u128, current - prior) * window;
                if (if (dedicated) amount > @as(u128, elapsed) * @field(request.demote, f) else amount >= @as(u128, elapsed) * hot)
                    return @field(std.meta.FieldEnum(Work), f);
            }
        }
        return null;
    }
};

// A renewed worker and a replacement can race, but the ledger version is
// a predicate of the same commit as the page and the position. Expiration
// only releases capacity. It cannot publish a stale page.
/// Per-ingress feedback only. A collision evicts an estimate, never a quota,
/// lease, or cursor. No scheduler lock spans storage or network I/O.
pub const Governor = struct {
    const Sample = struct { tag: u64 = 0, rows: u8 = 0, resume_ns: u64 = 0 };
    mutex: std.Io.Mutex = .init,
    samples: [256]Sample = @splat(.{}),

    pub const Turn = struct { tag: u64, rows: u8, ceiling: u8, start: u64, target: u64 };
    pub fn begin(self: *Governor, id: S, generation: u64, budget: Budget, ceiling: u8, at: u64) ?Turn {
        const tag = std.hash.Wyhash.hash(generation, id);
        const cap = @min(budget.page_rows, ceiling);
        var turn: Turn = .{ .tag = tag, .rows = cap, .ceiling = cap, .start = at, .target = @as(u64, budget.target_page_ms) * std.time.ns_per_ms };
        if (turn.target == 0) return turn;
        self.mutex.lockUncancelable(std.Options.debug_io);
        defer self.mutex.unlock(std.Options.debug_io);
        const sample = self.samples[tag % self.samples.len];
        if (tag == sample.tag and sample.rows != 0) {
            if (sample.resume_ns > at) return null;
            turn.rows = @min(sample.rows, cap);
        }
        return turn;
    }

    pub const Result = enum { success, busy, oversized };

    pub fn finish(self: *Governor, turn: Turn, at: u64, result: Result) void {
        if (turn.target == 0) return;
        const elapsed = at -| turn.start;
        // Storage and replication have a fixed per-commit cost. Cutting
        // every slow page down to a single row can amplify that cost. A
        // busy lease needs a delay, not a smaller transaction. Only an
        // actual size limit may force a page below the latency floor.
        const floor = @min(turn.rows, @max(1, turn.ceiling / 4));
        const next = switch (result) {
            .busy => turn.rows,
            .oversized => @max(1, turn.rows / 2),
            .success => if (elapsed > turn.target) @max(floor, turn.rows / 2) else if (elapsed < turn.target / 2) @min(turn.ceiling, turn.rows +| @max(1, turn.ceiling / 16)) else turn.rows,
        };
        self.mutex.lockUncancelable(std.Options.debug_io);
        defer self.mutex.unlock(std.Options.debug_io);
        self.samples[turn.tag % self.samples.len] = .{ .tag = turn.tag, .rows = next, .resume_ns = if (result != .success) at +| @min(turn.target, std.time.ns_per_s) else 0 };
    }
};

test "migration feedback shrinks, backs off and recovers within the configured ceiling" {
    var g: Governor = .{};
    const b: Budget = .{ .page_rows = 12, .target_page_ms = 100 };
    const ms = std.time.ns_per_ms;
    const first = g.begin("a", 1, b, 32, 0).?;
    try std.testing.expectEqual(12, first.rows);
    g.finish(first, 101 * ms, .success);
    const slow = g.begin("a", 1, b, 32, 102 * ms).?;
    try std.testing.expectEqual(6, slow.rows);
    g.finish(slow, 103 * ms, .oversized);
    try std.testing.expect(g.begin("a", 1, b, 32, 150 * ms) == null);
    const ready = g.begin("a", 1, b, 32, 204 * ms).?;
    try std.testing.expectEqual(3, ready.rows);
    g.finish(ready, 405 * ms, .success);
    const floor = g.begin("a", 1, b, 32, 406 * ms).?;
    try std.testing.expectEqual(3, floor.rows);
    g.finish(floor, 407 * ms, .busy);
    const resumed = g.begin("a", 1, b, 32, 508 * ms).?;
    try std.testing.expectEqual(3, resumed.rows);
    g.finish(resumed, 509 * ms, .success);
    try std.testing.expectEqual(4, g.begin("a", 1, b, 32, 510 * ms).?.rows);
    try std.testing.expectEqual(12, g.begin("a", 2, b, 32, 510 * ms).?.rows);
    try std.testing.expectEqual(2, g.begin("a", 1, b, 2, 510 * ms).?.rows);
}

test "turns release leases across ingresses without refunding a single byte" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const b: Budget = .{ .page_quantum = 2 };
    const held = try (Ledger{}).charge(a, b, "a", 1000, 100, false);
    try std.testing.expectError(error.TenantOverloaded, held.charge(a, b, "b", 1001, 1, false));
    const yielded = try held.charge(a, b, "a", 1002, 200, false);
    try std.testing.expectEqual(0, yielded.slots.len);
    const other = try yielded.charge(a, b, "b", 1003, 50, false);
    try std.testing.expectEqual(350, other.used);
    try std.testing.expectError(error.InvalidConfig, (Budget{ .page_quantum = 65 }).validate());
    try std.testing.expectError(error.InvalidConfig, (Budget{ .target_page_ms = 30001 }).validate());
}

pub const Ledger = struct {
    const Slot = struct { key: [32]u8, until_ms: u64, pages: ?u8 = null };
    slots: []const Slot = &.{},
    second: u64 = 0,
    used: u64 = 0,

    pub fn charge(self: Ledger, a: std.mem.Allocator, budget: Budget, identity: S, now: u64, bytes: u64, done: bool) !Ledger {
        if (self.slots.len > 256) return error.InvalidConfig;
        if (bytes > budget.bytes_per_second) return error.SqlProgramLimitExceeded;
        const second = @max(now / 1000, self.second);
        const used = if (self.second == second) self.used else 0;
        if (bytes > budget.bytes_per_second -| used) return error.TenantOverloaded;
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(identity, &digest, .{});
        var slots: std.ArrayList(Slot) = .empty;
        errdefer slots.deinit(a);
        var pages: u8 = 1;
        var renewed = false;
        for (self.slots) |slot| {
            if (slot.until_ms <= now) continue;
            if (std.meta.eql(digest, slot.key)) {
                renewed = true;
                pages +|= slot.pages orelse 0;
                continue;
            }
            try slots.append(a, slot);
        }
        if (!renewed and slots.items.len >= budget.concurrent and (!done or bytes != 0)) return error.TenantOverloaded;
        if (!done and (budget.page_quantum == 0 or pages < budget.page_quantum)) {
            try slots.append(a, .{ .key = digest, .until_ms = now +| budget.lease_ms, .pages = if (budget.page_quantum == 0) null else pages });
        }
        return .{ .slots = try slots.toOwnedSlice(a), .second = second, .used = used + bytes };
    }
};

test "global copy slots survive retries, expire, and obey byte windows" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const b = Budget{ .bytes_per_second = 2 << 20, .lease_ms = 2000 };
    const first = try (Ledger{}).charge(a, b, "a", 1000, 2 << 20, false);
    try std.testing.expectError(error.TenantOverloaded, first.charge(a, b, "a", 999, 1, false));
    try std.testing.expectError(error.TenantOverloaded, first.charge(a, b, "b", 2000, 1, false));
    try std.testing.expectError(error.TenantOverloaded, first.charge(a, b, "b", 2000, 1, true));
    const renewed = try first.charge(a, b, "a", 2000, 1, false);
    const ended = try renewed.charge(a, b, "a", 3000, 1, true);
    try std.testing.expectEqual(0, ended.slots.len);
    _ = try renewed.charge(a, b, "b", 4000, 1, false);
}
test "catalog rejects scope changes and computes rates using complete intervals" {
    var req = Request{ .root = 2, .target = 3, .worker = "basic:w", .generation = 2, .mode = .observe, .promote = .{ .vector_queries = 5 }, .demote = .{ .vector_queries = 1 } };
    try req.validate(2, 3, 2);
    try std.testing.expectError(error.InvalidConfig, req.validate(2, 4, 2));
    try std.testing.expectError(error.InvalidConfig, req.validate(2, 3, 3));
    try std.testing.expect(try Work.signal(.{}, .{ .vector_queries = 5 }, req, 1100, 1000, false) == null);
    try std.testing.expect(try Work.signal(.{}, .{ .vector_queries = 6 }, req, 1100, 1000, false) == .vector_queries);
    try std.testing.expect(try Work.signal(.{}, .{ .vector_queries = 2 }, req, 1100, 1000, true) != null);
    req.members = &.{ .{ .root = 2, .target = 3, .source = "a" }, .{ .root = 2, .target = 4, .source = "b" } };
    try std.testing.expectError(error.InvalidConfig, req.validate(2, 3, 1));
}
