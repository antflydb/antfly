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

//! Run each configuration in its own process for independent peak RSS.
//! The primary loader is deterministic and resident. Replicated mode drives
//! the planner and applies committed records without network traffic.
const std = @import("std");
const storage = @import("storage/leann_store.zig");
const replicas = @import("storage/leann_replicated.zig");
const WalProtection = @import("storage/lsm_backend/mod.zig").WalProtection;
const directory_key = @import("common/directory_key.zig");

// The standalone benchmark owns its WAL timing state. No native engine
// archive supplies it in this process.
comptime {
    if (@import("storage_engine_options").shared_storage_core)
        @import("storage/db/operation_trace.zig").provideState();
}

const Allocator = std.mem.Allocator;
const Mode = enum { plain, encrypted };
const Role = enum { local, replicated };
const k = 10;

fn now(io: std.Io) i96 {
    return std.Io.Timestamp.now(io, .awake).nanoseconds;
}

const Dataset = struct {
    data: []f32,
    dims: usize,
    reads: u64 = 0,

    fn init(a: Allocator, n: usize, dims: usize) !Dataset {
        var prng = std.Random.DefaultPrng.init(42);
        const rng = prng.random();
        const centers = try a.alloc(f32, 32 * dims);
        defer a.free(centers);
        for (centers) |*x| x.* = rng.floatNorm(f32) * 3;
        const data = try a.alloc(f32, try std.math.mul(usize, n, dims));
        for (0..n) |i| {
            const c = rng.uintLessThan(usize, 32);
            for (0..dims) |j| data[i * dims + j] = centers[c * dims + j] + rng.floatNorm(f32);
        }
        return .{ .data = data, .dims = dims };
    }

    fn row(self: *Dataset, id: usize) []const f32 {
        return self.data[id * self.dims ..][0..self.dims];
    }

    fn load(raw: *anyopaque, a: Allocator, id: u64, _: []const u8) ![]f32 {
        const self: *Dataset = @ptrCast(@alignCast(raw));
        if (id >= self.data.len / self.dims) return error.InvalidVectorId;
        self.reads += 1;
        return a.dupe(f32, self.row(@intCast(id)));
    }

    fn queries(self: *Dataset, a: Allocator, store: *storage.LeannStore, count: usize) ![32]u8 {
        const rows = self.data.len / self.dims;
        var prng = std.Random.DefaultPrng.init(197);
        var digest = std.crypto.hash.sha2.Sha256.init(.{});
        for (0..count) |_| {
            const query = self.row(prng.random().uintLessThan(usize, rows));
            var result = try store.search(a, .{ .query = query, .k = k });
            defer result.deinit();
            if (result.items.items.len != k) return error.IncompleteRanking;
            for (result.items.items) |hit| {
                if (hit.vector_id >= rows or !std.math.isFinite(hit.distance)) return error.InvalidRanking;
                var key_buf: [40]u8 = undefined;
                const expected = try keyFor(&key_buf, hit.vector_id);
                if (!std.mem.eql(u8, hit.metadata orelse return error.MissingMetadata, expected)) return error.WrongMetadata;
                digest.update(expected);
                var distance: [4]u8 = undefined;
                std.mem.writeInt(u32, &distance, @bitCast(hit.distance), .little);
                digest.update(&distance);
            }
        }
        return digest.finalResult();
    }
};

fn keyFor(buf: []u8, id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "synthetic-profile-{x:0>16}", .{id});
}

fn fetch(raw: *anyopaque, a: Allocator, generation: u64, digest: u64) ![]u8 {
    const blob: *const replicas.Planned.Blob = @ptrCast(@alignCast(raw));
    if (blob.generation != generation or blob.digest != digest) return error.GenerationUnavailable;
    return a.dupe(u8, blob.bytes);
}

fn build(a: Allocator, store: *storage.LeannStore, data: *Dataset, rows: usize) !void {
    const Item = struct { vector_id: u64, vector: []const f32, metadata: []const u8 };
    var batch: [256]Item = undefined;
    var keys: [batch.len][40]u8 = undefined;
    var offset: usize = 0;
    while (offset < rows) {
        const items = batch[0..@min(rows - offset, batch.len)];
        for (items, offset..) |*item, id| item.* = .{
            .vector_id = id,
            .vector = data.row(id),
            .metadata = try keyFor(&keys[id - offset], id),
        };
        try store.apply(items, &.{});
        offset += items.len;
    }
    if (store.isReplicated()) {
        var sequence: u64 = 0;
        while (try store.planRecord(a)) |value| {
            var plan = value;
            defer plan.deinit(a);
            const loader: ?storage.GenerationFetcher = if (plan.blob) |*blob|
                .{ .ctx = blob, .fetch = fetch }
            else
                null;
            sequence += 1;
            if (try store.applyRecord(plan.record, sequence, loader) != .applied) return error.UncommittedGraph;
        }
    }
    const stats = store.stats();
    if (stats.live != rows or stats.graph_nodes != rows or stats.pending != 0) return error.IncompleteGraph;
}

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const a = std.heap.c_allocator;
    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, a);
    defer args.deinit();
    _ = args.skip();
    const dir = args.next() orelse return error.MissingTrialDirectory;
    const role = std.meta.stringToEnum(Role, args.next() orelse return error.MissingRole) orelse return error.InvalidRole;
    const mode = std.meta.stringToEnum(Mode, args.next() orelse return error.MissingMode) orelse return error.InvalidMode;
    const rows = try std.fmt.parseInt(u32, args.next() orelse return error.MissingRows, 10);
    const dims = try std.fmt.parseInt(u32, args.next() orelse return error.MissingDimensions, 10);
    const queries = try std.fmt.parseInt(u32, args.next() orelse return error.MissingQueryCount, 10);
    if (args.next() != null or rows < k or dims < 2 or queries == 0) return error.InvalidBenchmark;
    try std.Io.Dir.cwd().createDir(io, dir, .fromMode(0o700));
    defer std.Io.Dir.cwd().deleteDir(io, dir) catch {};
    var data = try Dataset.init(a, rows, dims);
    defer a.free(data.data);
    // Exercise the same directory enrollment as a managed index. A
    // primary-only key cannot authorize a graph or its retained generation.
    var material = try directory_key.Material.create(io);
    defer material.deinit();
    material.index_format = directory_key.IndexFormat.current;
    var parent = WalProtection.initForManaged(io, &material);
    defer parent.deinit();
    const options = storage.Options{
        .dims = dims,
        .metric = .l2_squared,
        .replicated = role == .replicated,
        .build_threshold = rows,
        .directory_index = if (mode == .encrypted) .{ .parent = &parent, .name = "profiles" } else null,
    };
    const loader: storage.VectorLoader = .{ .ctx = &data, .load = Dataset.load };
    const file = try std.fs.path.join(a, &.{ dir, if (options.replicated) replicas.file_name else storage.file_name });
    defer a.free(file);
    defer std.Io.Dir.cwd().deleteFile(io, file) catch {};
    const started = now(io);
    const trial = blk: {
        const store = try storage.LeannStore.open(a, io, dir, options);
        defer store.deinit();
        store.setLoader(loader);
        try build(a, store, &data, rows);
        const ready = now(io);
        try store.sync();
        const written = now(io);
        const expected = try data.queries(a, store, queries);
        break :blk .{ .ready = ready, .written = written, .expected = expected };
    };
    const size = (try std.Io.Dir.cwd().statFile(io, file, .{ .follow_symlinks = false })).size;
    const before = now(io);
    const cold = try storage.LeannStore.open(a, io, dir, options);
    defer cold.deinit();
    cold.setLoader(loader);
    const opened = now(io);
    data.reads = 0;
    const digest = try data.queries(a, cold, queries);
    const finished = now(io);
    if (!std.meta.eql(trial.expected, digest) or cold.liveCount() != rows or data.reads == 0) return error.ReopenMismatch;
    if (mode == .encrypted) {
        var wrong = options;
        wrong.directory_index.?.name = "other-index";
        if (storage.LeannStore.open(a, io, dir, wrong)) |reader| {
            reader.deinit();
            return error.AcceptedWrongIndex;
        } else |err| if (err != error.AuthenticationFailed) return err;
    }
    var buf: [1024]u8 = undefined;
    var out = std.Io.File.stdout().writer(io, &buf);
    try std.json.Stringify.value(.{
        .role = @tagName(role),
        .mode = @tagName(mode),
        .rows = rows,
        .dims = dims,
        .queries = queries,
        .k = k,
        .build_ns = trial.ready - started,
        .sync_ns = trial.written - trial.ready,
        .reopen_ns = opened - before,
        .query_ns = finished - opened,
        .graph_bytes = size,
        .vector_reads = data.reads,
        .ranking_sha256 = std.fmt.bytesToHex(digest, .lower)[0..],
    }, .{}, &out.interface);
    try out.interface.writeByte('\n');
    try out.interface.flush();
}
