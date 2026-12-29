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

//! Scheduling and range fences for an append-only HBC projection. Boundaries
//! are exclusive offsets in an immutable, versioned source. They are not
//! document IDs or WAL sequence numbers. Mutations require separate coverage.
const std = @import("std");
const Crc32 = @import("antfly_hash").Crc32;

pub const limit = 16;
pub const Span = struct {
    start: u64,
    end: u64,
    generation: u64,

    pub fn size(self: Span) u64 {
        return self.end - self.start;
    }
};

/// Zero-based rows for a sealed, append-only source. The producer may
/// deliver an incomplete record. Only the final sealed end allows a short
/// tail. An ordinary live journal already has explicit record boundaries.
pub fn recordEnd(from: u64, available: u64, sealed: u64, rows: u64) !?u64 {
    if (rows == 0 or from > available or available > sealed or (from != sealed and from % rows != 0)) return error.InvalidRange;
    if (from == sealed) return null;
    const end = @min(from +| rows, sealed);
    return if (end <= available) end else null;
}

test "sealing ignores partial arrivals and publishes one final tail" {
    try std.testing.expect(try recordEnd(0, 3, 9, 4) == null);
    try std.testing.expectEqual(@as(?u64, 4), try recordEnd(0, 9, 9, 4));
    try std.testing.expectEqual(@as(?u64, 8), try recordEnd(4, 8, 9, 4));
    try std.testing.expectEqual(@as(?u64, 9), try recordEnd(8, 9, 9, 4));
    try std.testing.expect(try recordEnd(9, 9, 9, 4) == null);
    try std.testing.expectError(error.InvalidRange, recordEnd(3, 7, 9, 4));
    try std.testing.expectError(error.InvalidRange, recordEnd(4, 10, 9, 4));
}

pub const Plan = struct {
    first: usize,
    count: usize,
    // One sealed range may also be rebuilt geometrically, without
    // changing its identity, membership, or searchable frontier.
    recluster: bool = false,
};

pub const Layout = struct {
    epoch: u64,
    generation: u64 = 0,
    len: usize = 0,
    runs: [limit]Span = undefined,

    pub fn through(self: *const Layout) u64 {
        return if (self.len == 0) 0 else self.runs[self.len - 1].end;
    }

    pub fn validate(self: *const Layout) !void {
        if (self.len > limit or self.epoch == 0) return error.InvalidManifest;
        var end: u64 = 0;
        for (self.runs[0..self.len], 0..) |run, i| {
            if (run.start != end or run.end <= run.start or run.generation == 0 or run.generation > self.generation) return error.InvalidManifest;
            for (self.runs[0..i]) |earlier| if (earlier.generation == run.generation) return error.InvalidManifest;
            end = run.end;
        }
    }

    pub fn append(self: *Layout, epoch: u64, start: u64, end: u64) !void {
        if (epoch != self.epoch or start != self.through() or end <= start) return error.StaleRange;
        if (self.len == limit) return error.TooManySegments;
        self.generation = try std.math.add(u64, self.generation, 1);
        self.runs[self.len] = .{ .start = start, .end = end, .generation = self.generation };
        self.len += 1;
    }

    // Revalidate only the planned inputs. Appends to the right must not
    // starve publication. A reset or overlapping consolidation invalidates it.
    pub fn replace(self: *Layout, source: *const Layout, plan: Plan) !void {
        if (plan.recluster) {
            if (plan.count != 1) return error.StaleRange;
        } else if (plan.count < 2) return error.StaleRange;
        if (source.epoch != self.epoch or plan.first > source.len or plan.count > source.len - plan.first or plan.first + plan.count > self.len) return error.StaleRange;
        const end = plan.first + plan.count;
        for (plan.first..end) |i| if (!std.meta.eql(self.runs[i], source.runs[i])) return error.StaleRange;
        self.generation = try std.math.add(u64, self.generation, 1);
        self.runs[plan.first].end = self.runs[end - 1].end;
        self.runs[plan.first].generation = self.generation;
        std.mem.copyForwards(Span, self.runs[plan.first + 1 ..][0 .. self.len - end], self.runs[end..self.len]);
        self.len -= plan.count - 1;
    }

    // Four equal-size runs amortize the cost of reading external vectors
    // again. Under hard pressure choose the smallest adjacent pair instead
    // of repeatedly rebuilding the largest run. Once drained, rebuild once.
    pub fn planMerge(self: *const Layout, drained: bool) ?Plan {
        if (self.len < 2) return null;
        if (drained) return .{ .first = 0, .count = self.len };
        var best: ?Plan = null;
        var cost: u64 = std.math.maxInt(u64);
        for (1..self.len) |last| {
            if (last >= 3) {
                const first = last - 3;
                var lo: u64 = std.math.maxInt(u64);
                var hi: u64 = 0;
                for (self.runs[first .. last + 1]) |run| {
                    lo = @min(lo, run.size());
                    hi = @max(hi, run.size());
                }
                if (hi <= lo *| 2) return .{ .first = first, .count = 4 };
            }
            const n = self.runs[last].end - self.runs[last - 1].start;
            if (self.len >= limit - 1 and (best == null or cost > n)) {
                cost = n;
                best = .{ .first = last - 1, .count = 2 };
            }
        }
        return best;
    }

    const magic = "AFHBCR01";
    pub const max_bytes = magic.len + 24 + limit * 24 + 4;
    pub fn encode(self: *const Layout, dest: *[max_bytes]u8) ![]const u8 {
        try self.validate();
        @memcpy(dest[0..8], magic);
        std.mem.writeInt(u64, dest[8..16], self.epoch, .little);
        std.mem.writeInt(u64, dest[16..24], self.generation, .little);
        std.mem.writeInt(u64, dest[24..32], self.len, .little);
        var pos: usize = 32;
        for (self.runs[0..self.len]) |run| {
            for ([_]u64{ run.start, run.end, run.generation }) |field| {
                std.mem.writeInt(u64, dest[pos..][0..8], field, .little);
                pos += 8;
            }
        }
        std.mem.writeInt(u32, dest[pos..][0..4], Crc32.hash(dest[0..pos]), .little);
        return dest[0 .. pos + 4];
    }
    pub fn decode(src: []const u8, epoch: u64) !Layout {
        if (src.len < 36 or !std.mem.eql(u8, src[0..8], magic)) return error.InvalidManifest;
        const count = std.mem.readInt(u64, src[24..32], .little);
        if (count > limit or src.len != 36 + count * 24) return error.InvalidManifest;
        if (Crc32.hash(src[0 .. src.len - 4]) != std.mem.readInt(u32, src[src.len - 4 ..][0..4], .little)) return error.InvalidManifest;
        var self = Layout{ .epoch = std.mem.readInt(u64, src[8..16], .little), .generation = std.mem.readInt(u64, src[16..24], .little), .len = @intCast(count) };
        if (self.epoch != epoch) return error.WrongSource;
        var pos: usize = 32;
        for (self.runs[0..self.len]) |*run| {
            run.* = .{ .start = std.mem.readInt(u64, src[pos..][0..8], .little), .end = std.mem.readInt(u64, src[pos + 8 ..][0..8], .little), .generation = std.mem.readInt(u64, src[pos + 16 ..][0..8], .little) };
            pos += 24;
        }
        try self.validate();
        return self;
    }
};

/// One policy per index. Enter at two complete segment lengths and stay in
/// this mode until the last range is published. Ordinary callers never wait
/// to accumulate a minimum number of writes.
pub const Policy = struct {
    target: u64,
    streaming: bool = false,
    pub const Decision = enum { idle, ordinary, seal, backpressure };
    pub fn decide(self: *Policy, durable: u64, searchable: u64, runs: usize) !Decision {
        if (self.target == 0 or durable < searchable or runs > limit) return error.InvalidFrontier;
        const debt = durable - searchable;
        if (debt == 0) {
            self.streaming = false;
            return .idle;
        }
        if (debt >= self.target *| 2) self.streaming = true;
        if (!self.streaming) return .ordinary;
        return if (runs == limit) .backpressure else .seal;
    }

    /// Geometry experiment for replay collected one complete journal
    /// record at a time. Mutable lag and the previous worker's mode must
    /// not change the choice for the same durable record, even on retry.
    pub fn attachRecord(durable: u64, through: u64, rows: usize, leaf_size: usize) bool {
        return through != 0 and durable >= through and leaf_size != 0 and rows / leaf_size >= 2;
    }

    /// through is the end of a window that has not yet been applied. A
    /// coalesced window can consume all outstanding source sequences and
    /// still contain many leaves. Stay in catch-up through its final window.
    pub fn attachReplay(self: *Policy, durable: u64, through: u64, rows: usize, leaf_size: usize) bool {
        if (through == 0 or durable < through or leaf_size == 0 or self.target == 0) return false;
        const full_leaves = rows / leaf_size;
        const attach = self.streaming or durable - through >= self.target *| 2 or full_leaves >= 8;
        self.streaming = attach and durable > through;
        return attach and full_leaves >= 2;
    }
};

test "record placement is invariant to lag and preceding catch-up" {
    var scheduled = Policy{ .target = 16 };
    try std.testing.expect(!scheduled.attachReplay(3, 3, 256, 128));
    try std.testing.expect(scheduled.attachReplay(80, 3, 256, 128));
    for ([_]u64{ 3, 4, 80, std.math.maxInt(u64) }) |durable| {
        try std.testing.expect(Policy.attachRecord(durable, 3, 256, 128));
        try std.testing.expect(!Policy.attachRecord(durable, 3, 255, 128));
    }
    try std.testing.expect(!Policy.attachRecord(2, 3, 256, 128));
    try std.testing.expect(!Policy.attachRecord(3, 0, 256, 128));
    try std.testing.expect(!Policy.attachRecord(3, 3, 256, 0));
}

test "coalesced replay window counts as work even at the durable frontier" {
    var policy = Policy{ .target = 16 };
    try std.testing.expect(!policy.attachReplay(1, 1, 128, 128));
    try std.testing.expect(!policy.attachReplay(5, 4, 512, 128));
    try std.testing.expect(policy.attachReplay(13, 12, 1024, 128));
    try std.testing.expect(policy.attachReplay(13, 13, 256, 128));
    try std.testing.expect(!policy.streaming);
    try std.testing.expect(!policy.attachReplay(14, 14, 256, 128));
    try std.testing.expect(policy.attachReplay(43, 43, 3712, 128));
    try std.testing.expect(!policy.attachReplay(43, 44, 4096, 128));
    try std.testing.expect(!policy.attachReplay(76, 44, 128, 128));
    try std.testing.expect(policy.streaming);
    try std.testing.expect(policy.attachReplay(76, 76, 512, 128));
    try std.testing.expect(!policy.streaming);
}

/// Single observer. React to sustained service pressure, and let an
/// occasional slow probe age out without stopping consolidation.
pub const SearchPressure = struct {
    slow: u8 = 0,
    fast: u8 = 0,
    paced: bool = false,

    pub fn sample(self: *SearchPressure, elapsed_ns: u64, target_ns: u64) bool {
        if (elapsed_ns > target_ns) {
            self.slow +|= 1;
            self.fast = 0;
            if (self.slow >= 2) self.paced = true;
        } else {
            self.slow = 0;
            self.fast = if (elapsed_ns <= target_ns - target_ns / 5) self.fast +| 1 else 0;
            if (self.fast >= 3) self.paced = false;
        }
        return self.paced;
    }
};

test "pressure pacing ignores one outlier and requires headroom to exit" {
    var p = SearchPressure{};
    try std.testing.expect(!p.sample(51, 50));
    try std.testing.expect(!p.sample(45, 50));
    try std.testing.expect(!p.sample(51, 50));
    try std.testing.expect(p.sample(100, 50));
    try std.testing.expect(p.sample(40, 50));
    try std.testing.expect(p.sample(45, 50));
    try std.testing.expect(p.sample(40, 50));
    try std.testing.expect(p.sample(39, 50));
    try std.testing.expect(!p.sample(10, 50));
}

test "merge revalidates its inputs but admits newer searchable rows" {
    var current = Layout{ .epoch = 4 };
    for (0..4) |i| try current.append(4, i * 20, i * 20 + 20);
    const cut = current;
    const plan = cut.planMerge(false).?;
    try current.append(4, 80, 90);
    try current.replace(&cut, plan);
    try std.testing.expectEqual(@as(u64, 90), current.through());
    try std.testing.expectEqual(@as(usize, 2), current.len);
    try std.testing.expectEqual(@as(u64, 5), current.runs[1].generation);
    try std.testing.expectError(error.StaleRange, current.replace(&cut, plan));
    var restored = cut;
    restored.epoch = 5;
    try std.testing.expectError(error.StaleRange, restored.replace(&cut, plan));
    try std.testing.expectError(error.StaleRange, current.append(4, 89, 100));
    const prior = current;
    try current.replace(&prior, prior.planMerge(true).?);
    try std.testing.expectEqual(@as(usize, 1), current.len);
    try std.testing.expectEqual(@as(usize, 4), cut.len);
}

test "manifest rejects corruption, source replacement and gaps" {
    var m = Layout{ .epoch = 42 };
    try m.append(42, 0, 100);
    try m.append(42, 100, 121);
    var bytes: [Layout.max_bytes]u8 = undefined;
    const data = try m.encode(&bytes);
    try std.testing.expectEqual(@as(u64, 121), (try Layout.decode(data, 42)).through());
    try std.testing.expectError(error.WrongSource, Layout.decode(data, 43));
    try std.testing.expectError(error.InvalidManifest, Layout.decode(data[0 .. data.len - 1], 42));
    bytes[16] ^= 1;
    try std.testing.expectError(error.InvalidManifest, Layout.decode(data, 42));
    m.runs[1].start += 1;
    try std.testing.expectError(error.InvalidManifest, m.encode(&bytes));
}

test "sustained debt switches on bounded builds then drains" {
    var policy = Policy{ .target = 32 };
    try std.testing.expectEqual(Policy.Decision.ordinary, try policy.decide(8, 0, 0));
    try std.testing.expectEqual(Policy.Decision.seal, try policy.decide(72, 8, 1));
    try std.testing.expectEqual(Policy.Decision.seal, try policy.decide(72, 71, 2));
    try std.testing.expectEqual(Policy.Decision.backpressure, try policy.decide(72, 71, limit));
    try std.testing.expectEqual(Policy.Decision.idle, try policy.decide(72, 72, 1));
    try std.testing.expectError(error.InvalidFrontier, policy.decide(72, 73, 1));
    var current = Layout{ .epoch = 1 };
    for (0..limit) |i| try current.append(1, i * 8, i * 8 + 8);
    try std.testing.expectError(error.TooManySegments, current.append(1, 128, 136));
    while (current.planMerge(false)) |plan| {
        const before = current;
        try current.replace(&before, plan);
    }
    try std.testing.expect(current.len < limit);
}

test "geometric replacement is fenced by the pinned source generation" {
    var live = Layout{ .epoch = 42 };
    try live.append(42, 0, 64);
    const old = live;
    try live.append(42, 64, 80);
    try std.testing.expectError(error.StaleRange, live.replace(&old, .{ .first = 0, .count = 1 }));
    const plan = Plan{ .first = 0, .count = 1, .recluster = true };
    try live.replace(&old, plan);
    try std.testing.expectEqual(@as(u64, 80), live.through());
    try std.testing.expectEqual(@as(usize, 2), live.len);
    try std.testing.expectEqual(@as(u64, 2), live.runs[1].generation);
    try std.testing.expectError(error.StaleRange, live.replace(&old, plan));
    try live.validate();
}

/// One append producer, one consolidation worker, any number of readers.
/// Host owns the immutable source, the durable manifest and the run files.
/// A published run carries one reference plus one per pinned view. Calls to
/// Host.build, persist and release can do disk I/O and never hold the read gate.
pub fn Controller(comptime Host: type) type {
    return struct {
        const Self = @This();
        const Run = Host.Run;
        pub const View = struct {
            layout: Layout,
            runs: [limit]*Run = undefined,
            pub fn items(self: *const View) []const *Run {
                return self.runs[0..self.layout.len];
            }
            pub fn release(self: *View, host: *Host) void {
                for (self.items()) |item| host.release(item);
                self.* = undefined;
            }
        };
        host: *Host,
        io: std.Io,
        gate: std.Io.Mutex = .init,
        changed: std.Io.Condition = .init,
        publication: std.Io.Mutex = .init,
        live: View,
        // An owner may request an offline-quality successor for a single
        // sealed generation. A restart after publication must not repeat it.
        recluster_generation: ?u64 = null,
        drained: bool = false,
        stopping: std.atomic.Value(bool) = .init(false),
        failure: ?anyerror = null,
        merges: usize = 0,
        concurrent_merges: usize = 0,
        high_water: usize = 0,

        fn retainLocked(self: *Self) View {
            for (self.live.items()) |item| self.host.retain(item);
            return self.live;
        }
        pub fn pin(self: *Self) View {
            self.gate.lockUncancelable(self.io);
            defer self.gate.unlock(self.io);
            return self.retainLocked();
        }
        pub fn stop(self: *Self) void {
            self.stopping.store(true, .release);
            self.gate.lockUncancelable(self.io);
            defer self.gate.unlock(self.io);
            self.changed.broadcast(self.io);
        }
        pub fn drain(self: *Self) void {
            self.gate.lockUncancelable(self.io);
            defer self.gate.unlock(self.io);
            self.drained = true;
            self.changed.broadcast(self.io);
        }
        pub fn waitForSlot(self: *Self) !struct { through: u64, runs: usize } {
            self.gate.lockUncancelable(self.io);
            defer self.gate.unlock(self.io);
            while (true) {
                if (self.failure) |err| return err;
                if (self.drained or self.stopping.load(.acquire)) return error.Cancelled;
                if (self.live.layout.len < limit) return .{ .through = self.live.layout.through(), .runs = self.live.layout.len };
                self.changed.waitUncancelable(self.io, &self.gate);
            }
        }

        const Merge = struct { view: *const View, plan: Plan };

        pub fn publish(self: *Self, candidate: *Run, span: Span, epoch: u64, merge: ?Merge) !void {
            return self.publishImpl(candidate, span, epoch, merge, null);
        }

        /// A fourth append can immediately trigger consolidation. Retain its
        /// exact searchable view before the merger can replace those inputs.
        pub fn appendAndPin(self: *Self, candidate: *Run, span: Span, epoch: u64) !View {
            var view: View = undefined;
            try self.publishImpl(candidate, span, epoch, null, &view);
            return view;
        }

        /// Serialize the small manifest commit, never the construction. On
        /// failure the caller still owns the candidate. After an uncertain
        /// durable rename the host must retain both copies and force reopen.
        fn publishImpl(self: *Self, candidate: *Run, span: Span, epoch: u64, merge: ?Merge, capture: ?*View) !void {
            self.publication.lockUncancelable(self.io);
            defer self.publication.unlock(self.io);
            if (self.stopping.load(.acquire)) return error.Cancelled;
            // A candidate can finish after the worker failed or the producer
            // drained. Recheck admission here even if waitForSlot succeeded.
            {
                self.gate.lockUncancelable(self.io);
                defer self.gate.unlock(self.io);
                if (self.failure) |err| return err;
                if (self.drained and merge == null) return error.Cancelled;
            }
            // publication serializes all writers. No reader can mutate live.
            var next = self.live;
            if (merge) |m| {
                if (epoch != m.view.layout.epoch) return error.WrongSource;
                try next.layout.replace(&m.view.layout, m.plan);
                const i = m.plan.first;
                const n = m.plan.count;
                if (span.start != next.layout.runs[i].start or span.end != next.layout.runs[i].end) return error.StaleRange;
                next.runs[i] = candidate;
                std.mem.copyForwards(*Run, next.runs[i + 1 ..][0 .. next.layout.len - i - 1], self.live.runs[i + n .. self.live.layout.len]);
            } else {
                try next.layout.append(epoch, span.start, span.end);
                next.runs[next.layout.len - 1] = candidate;
            }
            self.host.persist(&next.layout) catch |err| {
                // Fence queued publishers before releasing publication, even
                // if the failed replacement has an uncertain durable outcome.
                self.recordFailure(err);
                return err;
            };
            self.gate.lockUncancelable(self.io);
            self.live = next;
            if (capture) |view| view.* = self.retainLocked();
            self.high_water = @max(self.high_water, next.layout.len);
            if (merge != null) {
                self.merges += 1;
                if (!self.drained) self.concurrent_merges += 1;
            }
            self.changed.broadcast(self.io);
            self.gate.unlock(self.io);
            // The worker still pins these inputs, so releasing the catalogue
            // references here cannot trigger unmapping or unlinking.
            if (merge) |m| for (m.view.items()[m.plan.first..][0..m.plan.count]) |item| {
                self.host.retire(item);
                self.host.release(item);
            };
        }

        fn mergeLoop(self: *Self) !void {
            while (true) {
                self.gate.lockUncancelable(self.io);
                const plan = while (true) {
                    if (self.failure != null or self.stopping.load(.acquire)) {
                        self.gate.unlock(self.io);
                        return;
                    }
                    if (self.live.layout.planMerge(self.drained)) |plan| break plan;
                    if (self.drained and self.live.layout.len == 1 and
                        self.recluster_generation == self.live.layout.runs[0].generation)
                        break Plan{ .first = 0, .count = 1, .recluster = true };
                    if (self.drained) {
                        self.gate.unlock(self.io);
                        return;
                    }
                    self.changed.waitUncancelable(self.io, &self.gate);
                };
                var input = self.retainLocked();
                self.gate.unlock(self.io);
                defer input.release(self.host);
                const span = Span{ .start = input.layout.runs[plan.first].start, .end = input.layout.runs[plan.first + plan.count - 1].end, .generation = 0 };
                const merged = try self.host.build(span, input.items()[plan.first..][0..plan.count], &self.stopping);
                errdefer self.host.release(merged);
                try self.publish(merged, span, input.layout.epoch, .{ .view = &input, .plan = plan });
            }
        }
        fn recordFailure(self: *Self, err: anyerror) void {
            self.gate.lockUncancelable(self.io);
            defer self.gate.unlock(self.io);
            if (self.failure == null) self.failure = err;
            self.changed.broadcast(self.io);
        }
        pub fn run(self: *Self) void {
            self.mergeLoop() catch |err| self.recordFailure(err);
        }
    };
}

const Fixture = struct {
    const Run = struct {
        refs: std.atomic.Value(usize) = .init(1),
        retired: std.atomic.Value(bool) = .init(false),
    };
    io: std.Io,
    started: std.Io.Event = .unset,
    resume_build: std.Io.Event = .unset,
    merged: [2]Run = .{ .{}, .{} },
    built: usize = 0,
    fail: bool = false,
    fn retain(_: *Fixture, run: *Run) void {
        _ = run.refs.fetchAdd(1, .monotonic);
    }
    fn release(_: *Fixture, run: *Run) void {
        std.debug.assert(run.refs.fetchSub(1, .acq_rel) > 0);
    }
    fn retire(_: *Fixture, run: *Run) void {
        run.retired.store(true, .release);
    }
    fn persist(self: *Fixture, _: *const Layout) !void {
        if (self.fail) return error.InterruptedPublication;
    }
    fn build(self: *Fixture, _: Span, _: []const *Run, _: *std.atomic.Value(bool)) !*Run {
        if (self.built == 0) {
            self.started.set(self.io);
            self.resume_build.waitUncancelable(self.io);
        }
        defer self.built += 1;
        return &self.merged[self.built];
    }
};

test "HBC geometry retains the four-run publication through immediate consolidation" {
    const io = std.testing.io;
    var host = Fixture{ .io = io };
    var service = Controller(Fixture){ .io = io, .host = &host, .live = .{ .layout = .{ .epoch = 1 } } };
    var inputs: [4]Fixture.Run = @splat(.{});
    for (0..3) |i| try service.publish(&inputs[i], .{ .start = i * 10, .end = i * 10 + 10, .generation = 0 }, 1, null);
    var before = try service.appendAndPin(&inputs[3], .{ .start = 30, .end = 40, .generation = 0 }, 1);

    defer service.live.release(&host);
    defer before.release(&host);
    // The worker can publish a four-way merge before drain or the
    // querying thread's next instruction. Reproduce that order directly.
    {
        var basis = service.pin();
        defer basis.release(&host);
        const plan = basis.layout.planMerge(false) orelse return error.MissingMerge;
        try service.publish(&host.merged[0], .{ .start = 0, .end = 40, .generation = 0 }, 1, .{ .view = &basis, .plan = plan });
    }
    try std.testing.expectEqual(@as(usize, 1), service.live.items().len);
    try std.testing.expectEqual(@as(usize, 4), before.items().len);
    for (&inputs, before.items()) |*input, pinned| {
        try std.testing.expect(input == pinned and input.retired.load(.acquire));
        try std.testing.expectEqual(@as(usize, 1), input.refs.load(.acquire));
    }
}

test "pinned reader and new append survive a paused worker and failed manifest" {
    for ([_]bool{ false, true }) |inject| {
        const io = std.testing.io;
        var fixture = Fixture{ .io = io };
        const Service = Controller(Fixture);
        var service = Service{ .io = io, .host = &fixture, .live = .{ .layout = .{ .epoch = 1 } } };
        var initial: [5]Fixture.Run = @splat(.{});
        for (0..4) |i| try service.publish(&initial[i], .{ .start = i * 10, .end = i * 10 + 10, .generation = 0 }, 1, null);
        var old = service.pin();
        const thread = try std.Thread.spawn(.{}, Service.run, .{&service});
        var joined = false;
        defer if (!joined) {
            service.stop();
            fixture.resume_build.set(io);
            thread.join();
        };
        fixture.started.waitUncancelable(io);
        try service.publish(&initial[4], .{ .start = 40, .end = 49, .generation = 0 }, 1, null);
        var suffix = service.pin();
        try std.testing.expectEqual(@as(u64, 49), suffix.layout.through());
        suffix.release(&fixture);
        fixture.fail = inject;
        service.drain();
        fixture.resume_build.set(io);
        thread.join();
        joined = true;
        try std.testing.expectEqual(@as(u64, 40), old.layout.through());
        try std.testing.expectEqual(@as(u64, 49), service.live.layout.through());
        try std.testing.expectEqual(@as(usize, if (inject) 5 else 1), service.live.layout.len);
        if (inject) try std.testing.expect(service.failure.? == error.InterruptedPublication) else try std.testing.expect(service.failure == null);
        try std.testing.expectEqual(!inject, initial[0].retired.load(.acquire));
        try std.testing.expect(initial[0].refs.load(.acquire) > 0);
        old.release(&fixture);
        service.live.release(&fixture);
        for (&initial) |*item| try std.testing.expectEqual(@as(usize, 0), item.refs.load(.acquire));
        for (fixture.merged[0..fixture.built]) |item| try std.testing.expectEqual(@as(usize, 0), item.refs.load(.acquire));
    }
}

test "failed manifest fences already admitted appends" {
    const io = std.testing.io;
    var host = Fixture{ .io = io, .fail = true };
    var service = Controller(Fixture){ .io = io, .host = &host, .live = .{ .layout = .{ .epoch = 1 } } };
    var candidate = Fixture.Run{};
    defer host.release(&candidate);
    const span = Span{ .start = 0, .end = 10, .generation = 0 };
    try std.testing.expectError(error.InterruptedPublication, service.appendAndPin(&candidate, span, 1));
    try std.testing.expectEqual(@as(usize, 1), candidate.refs.load(.acquire));
    host.fail = false;
    try std.testing.expectError(error.InterruptedPublication, service.publish(&candidate, span, 1, null));
    try std.testing.expectError(error.InterruptedPublication, service.waitForSlot());
    try std.testing.expectEqual(@as(u64, 0), service.live.layout.through());
}
