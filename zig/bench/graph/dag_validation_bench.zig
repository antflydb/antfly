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

//! In-memory graph validation and authority reservation benchmarks. The
//! timings exclude durable storage, network, and artifact publication.
const std = @import("std");
const authority = @import("dag_authority");
const dag = authority.validation_kernel;
const A = std.mem.Allocator;
const Shape = enum { deep, wide, replacement, shared_replacement };
const Clock = struct {
    io: std.Io,
    origin: std.Io.Timestamp,
    fn now(raw: *anyopaque) u64 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return @intCast(self.origin.durationTo(std.Io.Clock.awake.now(self.io)).toNanoseconds());
    }
};
const Reader = struct {
    shape: Shape,
    names: []const [8]u8,
    pub fn next(self: @This(), _: A, source: []const u8, after: ?[]const u8, _: *dag.Budget) !?dag.Row {
        const id: usize = @intCast(std.mem.readInt(u64, source[0..8], .big));
        const target: usize = switch (self.shape) {
            .deep => if (after == null and id + 1 < self.names.len) id + 1 else return null,
            .wide => blk: {
                if (id != 0) return null;
                const next_id: usize = if (after) |cursor| @intCast(std.mem.readInt(u64, cursor[0..8], .big) + 1) else 1;
                if (next_id >= self.names.len) return null;
                break :blk next_id;
            },
            .shared_replacement => blk: {
                if (after != null) return null;
                const width = (self.names.len - 2) / 2;
                if (id == 0) break :blk self.names.len - 1;
                if (id <= width) break :blk width + 1;
                if (id + 1 < self.names.len) break :blk id + 1;
                return null;
            },
            .replacement => blk: {
                if (after != null) return null;
                if (id == 0) break :blk self.names.len - 1;
                if (id + 1 < self.names.len) break :blk id + 1;
                return null;
            },
        };
        return .{ .key = &self.names[target], .target = &self.names[target] };
    }
};

noinline fn reserve(state: *authority.State, attempt: authority.Attempt) !authority.Token {
    return state.begin(1, state.revision, attempt);
}

fn benchmarkAuthority(io: std.Io, a: A, output: *std.Io.Writer) !void {
    const rounds = 100_000;
    for ([_]usize{ 0, 1, 7, 63 }) |contenders| {
        var samples: [7]u64 = undefined;
        var rejected: usize = 0;
        for (0..samples.len + 1) |sample| {
            var state: authority.State = .{ .domain = @splat(1), .owner_epoch = 1, .phase = .active };
            rejected = 0;
            var clock: Clock = .{ .io = io, .origin = std.Io.Clock.awake.now(io) };
            for (0..rounds) |round| {
                var winner: authority.Attempt = .{ .id = @splat(1), .transaction = @splat(1), .candidate = @splat(1) };
                std.mem.writeInt(u64, winner.id[0..8], round, .big);
                const token = try reserve(&state, winner);
                for (0..contenders) |index| {
                    var challenger = winner;
                    challenger.id[31] = @intCast(index + 2);
                    _ = reserve(&state, challenger) catch |err| switch (err) {
                        error.GraphConstraintBusy => {
                            rejected += 1;
                            continue;
                        },
                        else => return err,
                    };
                    return error.InvalidBenchmarkResult;
                }
                _ = try state.resolve(token, .aborted);
            }
            if (rejected != rounds * contenders) return error.InvalidBenchmarkResult;
            if (sample != 0) samples[sample - 1] = Clock.now(&clock);
        }
        std.mem.sort(u64, &samples, {}, std.sort.asc(u64));
        const operations = rounds * (contenders + 2);
        const json = try std.json.Stringify.valueAlloc(a, .{
            .scenario = "authority_reservation_contention",
            .contenders_per_reservation = contenders,
            .rounds = rounds,
            .busy_rejections = rejected,
            .median_ns_per_operation = samples[samples.len / 2] / operations,
            .scope = "in-memory authority begin, busy rejection, and abort",
        }, .{});
        defer a.free(json);
        try output.writeAll(json);
        try output.writeByte('\n');
        try output.flush();
    }
}

// The ledger performs all reachability reads before staging accepted adjacency.
// Pin an ordered key snapshot for those reads, as a transactional store does.
const Ledger = struct {
    rows: std.BufMap,
    keys: []const []const u8 = &.{},

    pub fn get(self: *Ledger, key: []const u8) ![]const u8 {
        return self.rows.get(key) orelse error.NotFound;
    }
    pub fn put(self: *Ledger, key: []const u8, value: []const u8) !void {
        try self.rows.put(key, value);
    }
    pub fn delete(self: *Ledger, key: []const u8) !void {
        self.rows.remove(key);
    }
    fn order(_: void, left: []const u8, right: []const u8) bool {
        return std.mem.lessThan(u8, left, right);
    }
    fn pin(self: *Ledger, a: A) !void {
        const keys = try a.alloc([]const u8, self.rows.count());
        var entries = self.rows.iterator();
        for (keys) |*key| key.* = try a.dupe(u8, entries.next().?.key_ptr.*);
        std.mem.sort([]const u8, keys, {}, order);
        self.keys = keys;
    }
    const Cursor = struct {
        keys: []const []const u8,
        position: usize = 0,
        const Entry = struct { key: []const u8 };
        pub fn close(_: *Cursor) void {}
        pub fn next(self: *Cursor) !?Entry {
            if (self.position == self.keys.len) return null;
            const key = self.keys[self.position];
            self.position += 1;
            return .{ .key = key };
        }
        pub fn seekAtOrAfter(self: *Cursor, key: []const u8) !?Entry {
            self.position = std.sort.lowerBound([]const u8, self.keys, key, struct {
                fn compare(needle: []const u8, item: []const u8) std.math.Order {
                    return std.mem.order(u8, needle, item);
                }
            }.compare);
            return self.next();
        }
    };
    pub fn openCursor(self: *Ledger) !Cursor {
        return .{ .keys = self.keys };
    }
};

fn applyGeneratedManifest(a: A, ledger: *Ledger, revision: u64, replacements: []const authority.Contributions.Replacement, budget: *dag.Budget) !void {
    const domain: authority.Digest = @splat(1);
    const versions: authority.Digest = @splat(@intCast(revision + 1));
    const attempt: authority.Attempt = .{
        .id = versions,
        .transaction = versions[0..16].*,
        .candidate = authority.Contributions.candidate(versions, replacements),
    };
    const begin = try authority.Storage.beginUnreserved(ledger, domain, 1, revision, attempt);
    var witness: dag.Witness = .{};
    const receipt = try authority.Contributions.prepareAndAccept(a, ledger, begin.reserved, versions, replacements, budget, &witness);
    if (receipt.outcome != .accepted or receipt.revision != revision + 1) return error.InvalidBenchmarkResult;
}

fn benchmarkGenerated(io: std.Io, a: A, output: *std.Io.Writer) !void {
    for ([_]usize{ 100, 1_000, 10_000 }) |width| {
        var fixture = std.heap.ArenaAllocator.init(a);
        defer fixture.deinit();
        const targets = try fixture.allocator().alloc([]const u8, width + width / 2);
        for (targets, 0..) |*target, id| {
            const name = try fixture.allocator().create([8]u8);
            std.mem.writeInt(u64, name, id, .big);
            target.* = name;
        }
        const R = authority.Contributions.Replacement;
        const first: R = .{ .owner = @splat(1), .source = "producer", .targets = targets[0..width] };
        const surviving: R = .{ .owner = @splat(2), .source = "producer", .targets = targets[0 .. width / 4] };
        var replacement = first;
        replacement.targets = targets[width / 2 ..];
        var samples: [7]u64 = undefined;
        var stats: dag.Stats = .{};
        for (0..samples.len + 1) |round| {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            var ledger: Ledger = .{ .rows = std.BufMap.init(a) };
            defer ledger.rows.deinit();
            try authority.Storage.create(&ledger, @splat(1), 1);
            try authority.Storage.activateNewIncarnation(&ledger, @splat(1), 1);
            var clock: Clock = .{ .io = io, .origin = std.Io.Clock.awake.now(io) };
            var budget: dag.Budget = .{ .clock = .{ .context = &clock, .now = Clock.now } };
            try applyGeneratedManifest(a, &ledger, 0, &.{ first, surviving }, &budget);
            try ledger.pin(arena.allocator());
            budget.stats = .{};
            clock.origin = std.Io.Clock.awake.now(io);
            try applyGeneratedManifest(a, &ledger, 1, &.{replacement}, &budget);
            const elapsed = Clock.now(&clock);
            if (round != 0) samples[round - 1] = elapsed;
            stats = budget.stats;
            if (!try authority.Contributions.matchesReplacement(a, &ledger, @splat(1), replacement)) return error.InvalidBenchmarkResult;
        }
        std.mem.sort(u64, &samples, {}, std.sort.asc(u64));
        const json = try std.json.Stringify.valueAlloc(a, .{
            .scenario = "generated_manifest_replacement",
            .targets_per_manifest = width,
            .removed = width / 2,
            .added = width / 2,
            .removed_with_surviving_owner = width / 4,
            .median_ns = samples[samples.len / 2],
            .stats = stats,
            .scope = "candidate hash, owner diff, cycle validation, ledger staging and acceptance receipt in memory",
        }, .{});
        defer a.free(json);
        try output.writeAll(json);
        try output.writeByte('\n');
        try output.flush();
    }
}

pub fn main(init: std.process.Init) !void {
    var buffer: [4096]u8 = undefined;
    var output = std.Io.File.stdout().writer(init.io, &buffer);
    const a = init.gpa;
    inline for (.{ Shape.deep, .wide, .replacement, .shared_replacement }) |shape| {
        for ([_]usize{ 1_000, 10_000, 100_000 }) |size| {
            const count = if (shape == .shared_replacement) 2 * size + 2 else size;
            const names = try a.alloc([8]u8, count);
            defer a.free(names);
            for (names, 0..) |*name, i| std.mem.writeInt(u64, name, i, .big);
            const reader: Reader = .{ .shape = shape, .names = names };
            const shared_changes = try a.alloc(dag.Change, if (shape == .shared_replacement) size + 1 else 0);
            defer a.free(shared_changes);
            if (shape == .shared_replacement) {
                shared_changes[0] = .{ .source = &names[0], .target = &names[count - 1], .present = false };
                for (1..size + 1) |i| shared_changes[i] = .{ .source = &names[0], .target = &names[i], .present = true };
            }
            var samples: [7]u64 = undefined;
            var stats: dag.Stats = .{};
            for (0..samples.len + 1) |sample| {
                var clock: Clock = .{ .io = init.io, .origin = std.Io.Clock.awake.now(init.io) };
                var budget: dag.Budget = .{
                    .limits = .{ .nodes = count + 1, .edges = 3 * count, .requests = 3 * count, .memory = 128 * 1024 * 1024, .deadline_ns = 10 * std.time.ns_per_s },
                    .clock = .{ .context = &clock, .now = Clock.now },
                };
                var witness: dag.Witness = .{};
                const changes = [_]dag.Change{
                    .{ .source = &names[0], .target = &names[count - 1], .present = false },
                    .{ .source = &names[0], .target = &names[1], .present = true },
                };
                if (shape == .shared_replacement) {
                    try dag.validate(a, reader, shared_changes, &budget, &witness);
                } else if (shape == .replacement) {
                    try dag.validate(a, reader, &changes, &budget, &witness);
                } else try dag.validateExisting(a, reader, &.{&names[0]}, &.{}, &budget, &witness);
                const elapsed = Clock.now(&clock);
                if (sample != 0) samples[sample - 1] = elapsed;
                stats = budget.stats;
                if (stats.nodes != count) return error.InvalidBenchmarkResult;
            }
            std.mem.sort(u64, &samples, {}, std.sort.asc(u64));
            const json = try std.json.Stringify.valueAlloc(a, .{ .shape = @tagName(shape), .size = size, .median_ns = samples[samples.len / 2], .stats = stats, .scope = "validation kernel, in-memory accepted adjacency" }, .{});
            defer a.free(json);
            try output.interface.writeAll(json);
            try output.interface.writeByte('\n');
            try output.flush();
        }
    }
    try benchmarkAuthority(init.io, a, &output.interface);
    try benchmarkGenerated(init.io, a, &output.interface);
}
