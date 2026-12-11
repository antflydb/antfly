// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const vi = @import("antfly_vector_index");
const vec = @import("antfly_vector").vector;
const dir = vi.quantized_directory;
const dims = 768;
const Row = struct { id: u64, leaf: u64, slot: usize, packed_offset: usize, file: usize, offset: usize };
const Query = struct { ordinal: usize, vector: [dims]f32, rows: []Row };
const Plan = struct { queries: []Query, paths: []const []const u8 = &.{} };
const BuildMap = struct { postings: []u64, members: [][2]u64 };
const Map = struct {
    file: std.Io.File,
    bytes: []align(std.heap.page_size_min) u8,
    fn open(io: std.Io, path: []const u8) !Map {
        if (@import("builtin").cpu.arch.endian() != .little) return error.UnsupportedByteOrder;
        const f = try std.Io.Dir.cwd().openFile(io, path, .{});
        errdefer f.close(io);
        return .{ .file = f, .bytes = try std.posix.mmap(null, @intCast(try f.length(io)), .{ .READ = true }, .{ .TYPE = .PRIVATE }, f.handle, 0) };
    }
    fn close(m: Map, io: std.Io) void {
        std.posix.munmap(m.bytes);
        m.file.close(io);
    }
    fn vector(m: Map, offset: usize) ![]const f32 {
        if (offset % @alignOf(f32) != 0 or offset > m.bytes.len or m.bytes.len - offset < dims * 4) return error.InvalidVectorOffset;
        return std.mem.bytesAsSlice(f32, @as([]align(4) const u8, @alignCast(m.bytes[offset..][0 .. dims * 4])));
    }
    fn evict(m: Map, a: std.mem.Allocator) !void {
        if (@import("builtin").os.tag != .linux) return error.RequiresLinux;
        try std.posix.madvise(m.bytes.ptr, m.bytes.len, std.posix.MADV.DONTNEED);
        if (std.os.linux.fadvise(m.file.handle, 0, 0, std.os.linux.POSIX_FADV.DONTNEED) != 0) return error.EvictionFailed;
        const bits = try a.alloc(u8, try std.math.divCeil(usize, m.bytes.len, std.heap.pageSize()));
        defer a.free(bits);
        if (std.os.linux.mincore(m.bytes.ptr, m.bytes.len, bits.ptr) != 0) return error.ResidencyUnavailable;
        for (bits) |v| if (v & 1 != 0) return error.FixturePagesStillResident;
    }
};

// Public fixture: member IDs follow packed row order, with 128 members per
// posting. The retained workload uses its original directory and membership.
pub fn buildSynthetic(init: std.process.Init, vectors: []const u8, output: []const u8) !void {
    const a = std.heap.smp_allocator;
    const payload = try Map.open(init.io, vectors);
    defer payload.close(init.io);
    if (payload.bytes.len % (dims * 4) != 0) return error.InvalidVectorOffset;
    const count = payload.bytes.len / (dims * 4);
    var q = try @import("antfly_vector").quantizer.RaBitQuantizer.init(a, dims, 2067, .cosine);
    defer q.deinit();
    var writer = try dir.Writer.init(a, dims, 2);
    defer writer.deinit();
    const coordinates = std.mem.bytesAsSlice(f32, payload.bytes);
    var ids: [128]u64 = undefined;
    var first: usize = 0;
    while (first < count) {
        const n: usize = @min(count - first, ids.len);
        const values = coordinates[first * dims ..][0 .. n * dims];
        var center: [dims]f32 = @splat(0);
        for (ids[0..n], 0..) |*id, i| {
            id.* = first + i;
            for (&center, values[i * dims ..][0..dims]) |*sum, x| sum.* += x;
        }
        for (&center) |*sum| sum.* /= @floatFromInt(n);
        var set = try q.quantize(&center, values, n);
        defer set.deinit(a);
        try writer.appendWithMemberBytes(1 + first / ids.len, &set, std.mem.sliceAsBytes(ids[0..n]));
        first += n;
    }
    try writeDirectory(init.io, a, &writer, output);
}

fn writeDirectory(io: std.Io, a: std.mem.Allocator, writer: *dir.Writer, output: []const u8) !void {
    const data = try writer.build();
    defer a.free(data);
    const f = try std.Io.Dir.cwd().createFile(io, output, .{ .exclusive = true });
    defer f.close(io);
    errdefer std.Io.Dir.cwd().deleteFile(io, output) catch {};
    try f.writeStreamingAll(io, data);
    try f.sync(io);
    std.debug.print("projection_directory bytes={d}\n", .{data.len});
}

pub fn build(init: std.process.Init, original: []const u8, vectors: []const u8, manifest: []const u8, output: []const u8) !void {
    const a = std.heap.smp_allocator;
    const base = try Map.open(init.io, original);
    defer base.close(init.io);
    const exact = try Map.open(init.io, vectors);
    defer exact.close(init.io);
    var reader = try dir.VerifiedReader.init(a, base.bytes);
    defer reader.deinit();
    const raw = try std.Io.Dir.cwd().readFileAlloc(init.io, manifest, a, .limited(64 * 1024 * 1024));
    defer a.free(raw);
    const parsed = try std.json.parseFromSlice(BuildMap, a, raw, .{});
    defer parsed.deinit();
    if (reader.reader.dims != dims or reader.reader.posting_count != parsed.value.postings.len) return error.InvalidFixture;
    var offsets = std.AutoHashMap(u64, usize).init(a);
    defer offsets.deinit();
    for (parsed.value.members) |m| {
        if (m[1] % (dims * 4) != 0) return error.InvalidVectorOffset;
        const entry = try offsets.getOrPut(m[0]);
        if (entry.found_existing) return error.DuplicateMember;
        entry.value_ptr.* = @intCast(m[1]);
    }
    var writer = try dir.Writer.init(a, dims, reader.reader.metric);
    defer writer.deinit();
    for (parsed.value.postings, 0..) |leaf, n| {
        const view = try reader.getAt(n, leaf);
        if (view.projections != null or view.subgroup_plan != null) return error.UnsupportedFixture;
        const values = try a.alloc(vi.hbc_runtime.NativeProjectionBuildValue, view.member_ids.len);
        defer a.free(values);
        const half = try a.alloc([dims]f16, values.len);
        defer a.free(half);
        for (view.member_ids, values, half) |id, *v, *h| {
            const x = try exact.vector(offsets.get(id) orelse return error.UnknownMember);
            const bytes = std.mem.asBytes(h);
            const enc = try vi.vector_block.encodeVectorIntoWithStats(.float16, x, bytes);
            v.* = .{ .bytes = bytes, .scale = enc.scale, .error_norm = enc.quantization.error_norm, .decoded_norm_lower_bound = enc.quantization.decoded_norm_lower_bound, .checksum = std.hash.Crc32.hash(bytes) };
        }
        try writer.appendWithLeafPlanes(leaf, &view.asProto(), std.mem.sliceAsBytes(view.member_ids), values);
    }
    try writeDirectory(init.io, a, &writer, output);
    std.debug.print("projection_source original_bytes={d} members={d}\n", .{ base.bytes.len, offsets.count() });
}

const Score = struct {
    id: u64,
    d: f32,
    fn less(_: void, a: @This(), b: @This()) bool {
        return a.d < b.d or (a.d == b.d and a.id < b.id);
    }
};
// Exhaustive packed-source reference, independent of the posting directory,
// projection certificates, native locations and timed worker's shortlist.
fn referenceDigest(allocator: std.mem.Allocator, query: Query, packed_source: Map) ![32]u8 {
    if (query.rows.len == 0) return error.EmptyQuery;
    const scores = try allocator.alloc(Score, query.rows.len);
    defer allocator.free(scores);
    const norm = vec.norm(&query.vector);
    for (query.rows, scores) |row, *score| {
        const distance = vec.distanceToQuery(&query.vector, norm, try packed_source.vector(row.packed_offset), .cosine);
        if (!std.math.isFinite(distance)) return error.InvalidDistance;
        score.* = .{ .id = row.id, .d = distance };
    }
    std.mem.sort(Score, scores, {}, Score.less);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    for (scores[0..@min(100, scores.len)]) |score| {
        hash.update(std.mem.asBytes(&score.id));
        hash.update(std.mem.asBytes(&score.d));
    }
    return hash.finalResult();
}
const Worker = struct {
    io: std.Io,
    q: Query,
    reader: *dir.VerifiedReader,
    exact: Map,
    native_files: []const ?Map,
    bounded: bool,
    adjacent: bool,
    wave_hints: ?*dir.WavePostingHints,
    gate: *std.Io.Event,
    ready: *std.atomic.Value(usize),
    failure: ?anyerror = null,
    elapsed: u64 = 0,
    finished: u64 = 0,
    kept: usize = 0,
    digest: [32]u8 = undefined,
    fn run(w: *@This()) void {
        _ = w.ready.fetchAdd(1, .release);
        w.gate.waitUncancelable(w.io);
        const start = now(w.io);
        w.score() catch |e| {
            w.failure = e;
        };
        w.finished = now(w.io);
        w.elapsed = w.finished - start;
    }
    fn score(w: *@This()) !void {
        var arena = std.heap.ArenaAllocator.init(std.heap.smp_allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const q = w.q;
        const k = @min(q.rows.len, 100);
        if (k == 0) return error.EmptyQuery;
        const query_norm = vec.norm(&q.vector);
        const norm = vec.projectionQueryNormUpper(&q.vector);
        const lower = try a.alloc(f64, q.rows.len);
        const upper = try a.alloc(f64, q.rows.len);
        var selected = std.DynamicBitSetUnmanaged{};
        if (w.adjacent and q.rows.len > 1) {
            selected = try std.DynamicBitSetUnmanaged.initEmpty(a, w.reader.reader.posting_count);
            for (q.rows) |row| {
                const slot = w.reader.resolveIndex(row.leaf) orelse return error.MissingLeaf;
                if (w.reader.canGroupColdEntry(slot)) selected.set(slot);
            }
        }
        const cold_hints = selected.bit_length != 0 and selected.count() != 0;
        if (cold_hints) {
            if (w.wave_hints) |hints| hints.register(w.io, selected);
        }
        for (q.rows, 0..) |r, i| {
            const index = w.reader.resolveIndex(r.leaf) orelse return error.MissingLeaf;
            const view = read: {
                if (cold_hints) {
                    var hint = if (w.wave_hints) |hints|
                        hints.advise(w.io, w.reader, index)
                    else
                        w.reader.adviseAdjacent(index, w.reader.planAdjacentSpan(&selected, index));
                    defer hint.release();
                    break :read try w.reader.getAt(index, r.leaf);
                }
                break :read try w.reader.getAt(index, r.leaf);
            };
            if (r.slot >= view.member_ids.len or view.member_ids[r.slot] != r.id) return error.MemberMismatch;
            if (w.bounded) {
                const plane = view.projections orelse return error.MissingProjection;
                try plane.validateRow(r.slot);
                const b = vec.certifiedDistanceToQueryF16(&q.vector, query_norm, norm, plane.values[r.slot * dims ..][0..dims], plane.scales[r.slot], plane.error_norms[r.slot], plane.decoded_norm_lower_bounds[r.slot], .cosine);
                lower[i] = @as(f64, b.distance) - b.error_bound;
                upper[i] = @as(f64, b.distance) + b.error_bound;
            } else if (view.projections != null) return error.UnexpectedProjection;
        }
        if (w.bounded) std.mem.sort(f64, upper, {}, std.sort.asc(f64));
        const scores = try a.alloc(Score, q.rows.len);
        for (q.rows, 0..) |r, i| {
            if (w.bounded and lower[i] > upper[k - 1]) continue;
            const payload = if (w.native_files.len == 0) try w.exact.vector(r.packed_offset) else try w.native_files[r.file].?.vector(r.offset);
            const d = vec.distanceToQuery(&q.vector, query_norm, payload, .cosine);
            if (!std.math.isFinite(d)) return error.InvalidDistance;
            scores[w.kept] = .{ .d = d, .id = r.id };
            w.kept += 1;
        }
        if (w.kept < k) return error.IncompleteRanking;
        std.mem.sort(Score, scores[0..w.kept], {}, Score.less);
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        for (scores[0..k]) |s| {
            hash.update(std.mem.asBytes(&s.id));
            hash.update(std.mem.asBytes(&s.d));
        }
        hash.final(&w.digest);
    }
};
fn now(io: std.Io) u64 {
    return @intCast(std.Io.Clock.awake.now(io).nanoseconds);
}
pub const Placement = enum { packed_file, native };
pub const Advice = enum {
    normal,
    random,
    posting_normal,
    vector_normal,

    fn randomForPosting(self: Advice) bool {
        return self == .random or self == .vector_normal;
    }

    fn randomForVector(self: Advice) bool {
        return self == .random or self == .posting_normal;
    }
};

pub fn measure(init: std.process.Init, directory: []const u8, vectors: []const u8, manifest: []const u8, mode: []const u8, width: usize, placement: Placement, advice: Advice) !void {
    if (width != 1 and width != 8) return error.InvalidWidth;
    const bounded = std.mem.eql(u8, mode, "bounded");
    const shared_adjacent = std.mem.eql(u8, mode, "exact_shared_adjacent");
    const adjacent = shared_adjacent or std.mem.eql(u8, mode, "exact_adjacent");
    if (!bounded and !adjacent and !std.mem.eql(u8, mode, "exact")) return error.InvalidMode;
    const a = init.arena.allocator();
    const io = init.io;
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, manifest, a, .limited(16 * 1024 * 1024));
    const plan = try std.json.parseFromSliceLeaky(Plan, a, raw, .{ .ignore_unknown_fields = true });
    if (plan.queries.len != 8) return error.InvalidFixture;
    const base = try Map.open(io, directory);
    defer base.close(io);
    const exact = try Map.open(io, vectors);
    defer exact.close(io);
    if (placement == .native and plan.paths.len == 0) return error.MissingNativeFiles;
    const files = try a.alloc(?Map, if (placement == .native) plan.paths.len else 0);
    @memset(files, null);
    defer for (files) |m| {
        if (m) |mapped| mapped.close(io);
    };
    var expected: [8][32]u8 = undefined;
    for (plan.queries[0..width], 0..) |q, i| {
        expected[i] = try referenceDigest(std.heap.smp_allocator, q, exact);
        for (plan.queries[0..i]) |earlier| if (earlier.ordinal == q.ordinal) return error.DuplicateOrdinal;
        for (q.rows) |r| {
            if (r.packed_offset % (dims * 4) != 0) return error.InvalidVectorOffset;
            if (placement == .packed_file) continue;
            if (r.file == 0 or r.file >= files.len) return error.InvalidNativeSlot;
            if (files[r.file] == null) files[r.file] = try Map.open(io, plan.paths[r.file]);
            // Establish identical authoritative coordinates before resetting residency.
            if (!std.mem.eql(u8, std.mem.sliceAsBytes(try files[r.file].?.vector(r.offset)), std.mem.sliceAsBytes(try exact.vector(r.packed_offset)))) return error.NativePayloadMismatch;
        }
    }
    try base.evict(std.heap.smp_allocator);
    if (advice.randomForPosting()) try std.posix.madvise(base.bytes.ptr, base.bytes.len, std.posix.MADV.RANDOM);
    if (placement == .packed_file) {
        try exact.evict(std.heap.smp_allocator);
        if (advice.randomForVector()) try std.posix.madvise(exact.bytes.ptr, exact.bytes.len, std.posix.MADV.RANDOM);
    }
    for (files) |m| if (m) |mapped| {
        try mapped.evict(std.heap.smp_allocator);
        if (advice.randomForVector()) try std.posix.madvise(mapped.bytes.ptr, mapped.bytes.len, std.posix.MADV.RANDOM);
    };
    var reader = try dir.VerifiedReader.init(std.heap.smp_allocator, base.bytes);
    defer reader.deinit();
    if (reader.reader.dims != dims) return error.InvalidFixture;
    reader.mapped_checksum_reads = true;
    for ([_]bool{ false, true }) |warm| {
        var wave_hints: ?dir.WavePostingHints = if (shared_adjacent)
            .{ .pending = try std.DynamicBitSetUnmanaged.initEmpty(a, reader.reader.posting_count) }
        else
            null;
        defer if (wave_hints) |*hints| hints.pending.deinit(a);
        var gate = std.Io.Event.unset;
        var ready = std.atomic.Value(usize).init(0);
        var workers: [8]Worker = undefined;
        var threads: [8]std.Thread = undefined;
        var started: usize = 0;
        errdefer {
            gate.set(io);
            for (threads[0..started]) |t| t.join();
        }
        for (plan.queries[0..width], 0..) |q, i| {
            workers[i] = .{ .io = io, .q = q, .exact = exact, .native_files = files, .bounded = bounded, .adjacent = adjacent, .wave_hints = if (wave_hints) |*hints| hints else null, .gate = &gate, .ready = &ready, .reader = &reader };
            threads[i] = try std.Thread.spawn(.{}, Worker.run, .{&workers[i]});
            started += 1;
        }
        while (ready.load(.acquire) != width) std.atomic.spinLoopHint();
        const readCounters = @import("retained_payload.zig").readPseudoFile;
        const before = try readCounters(io, a, "/sys/fs/cgroup/io.stat");
        const start = now(io);
        gate.set(io);
        for (threads[0..started]) |t| t.join();
        started = 0;
        const after = try readCounters(io, a, "/sys/fs/cgroup/io.stat");
        var last = start;
        for (workers[0..width], 0..) |w, i| {
            if (w.failure) |e| return e;
            if (!std.mem.eql(u8, &expected[i], &w.digest)) return error.ExactRankingMismatch;
            last = @max(last, w.finished);
            std.debug.print("projection_query ordinal={d} n={d} exact={d} ns={d} sha={x} warm={}\n", .{ w.q.ordinal, w.q.rows.len, w.kept, w.elapsed, w.digest, warm });
        }
        std.debug.print("projection_wave ns={d} warm={} peak_rss_kib={d}\nBEFORE\n{s}AFTER\n{s}", .{ last - start, warm, std.posix.getrusage(std.posix.rusage.SELF).maxrss, before, after });
    }
}
