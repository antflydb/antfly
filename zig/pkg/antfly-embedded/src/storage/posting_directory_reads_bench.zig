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

const std = @import("std");
const vi = @import("antfly_vectorindex");
const clock = @import("antfly_platform").time;
const leaves = 2624;
const rows = 112;
const dims = 768;
const a = std.heap.smp_allocator;
const opening_leaves = 1212;
const OpeningPlan = [8][opening_leaves]u16;

const Plane = enum { original, posting, centroid, together };

const Presence = enum { scalar, batched, resident_filter, resident_layer_filters };
const Membership = @import("vector_segment_membership.zig").Membership;

const BuildHashes = struct {
    hashes: []const u64,
    count: usize,
    pub fn indexHashAt(self: @This(), row: usize) u64 {
        return self.hashes[row];
    }
};

fn buildSegment(include_centroids: bool, singleton_count: usize, absent_probes: bool, filter_hashes: ?*std.ArrayListUnmanaged(u64)) ![]u8 {
    var c = try vi.centroid_directory.Writer.init(a, dims, 1, 64);
    defer c.deinit();
    var q = try vi.quantized_directory.Writer.init(a, dims, 2);
    defer q.deinit();
    var v = try vi.hbc_vector_directory.Writer.init(a);
    defer v.deinit();
    var centroid: [dims]f32 = @splat(1);
    var codes: [rows * (dims / 64)]u64 = @splat(0x5555555555555555);
    const extended = std.c.getenv("ANTFLY_BENCH_POSTING_4BIT") != null;
    var extra: [rows * dims / 16]u64 = @splat(0x1234567812345678);
    var factors: [rows * 2]f32 = @splat(1);
    var counts: [rows]u32 = @splat(dims / 2);
    var values: [rows]f32 = @splat(1);
    for (1..leaves + 1) |id| {
        if (include_centroids) {
            centroid[0] = @floatFromInt(id);
            try c.append(id, 1, &centroid, 1);
        }
        codes[0] = id;
        try q.append(id, &.{ .metric = .cosine, .centroid = &centroid, .codes = .{ .count = rows, .width = dims / 64, .data = &codes }, .code_counts = &counts, .centroid_distances = &values, .quantized_dot_products = &values, .centroid_dot_products = &values, .centroid_norm = 1, .ex_bits = if (extended) 4 else 0, .ex_codes = if (extended) &extra else &.{}, .ex_factors = if (extended) &factors else &.{} });
        for (0..rows) |r| {
            const member = (id - 1) * rows + r + 1;
            var metadata: [52]u8 = @splat('x');
            std.mem.writeInt(u64, metadata[0..8], member, .little);
            const member_id = if (absent_probes) 2 * member - 1 else member;
            try v.appendRow(member_id, "leaf-001", &metadata);
            if (filter_hashes) |hashes| try hashes.append(a, Membership.hashMemberId(member_id));
        }
    }
    var segment = vi.posting_segment.Writer.init(a);
    defer segment.deinit();
    const qb = try q.build();
    defer a.free(qb);
    const vb = try v.build();
    defer a.free(vb);
    try segment.appendValueBorrowedAt(0, .quantized_directory, 1, qb);
    try segment.appendValueBorrowedAt(0, .vector_directory, 1, vb);
    if (include_centroids) {
        const cb = try c.build();
        defer a.free(cb);
        try segment.appendValueAt(0, .centroid_directory, 1, cb);
    }
    for (0..singleton_count) |slot| {
        const id = leaves + slot + 1;
        var single = try vi.quantized_directory.Writer.init(a, dims, 2);
        defer single.deinit();
        codes[0] = id;
        try single.append(id, &.{ .metric = .cosine, .centroid = &centroid, .codes = .{ .count = rows, .width = dims / 64, .data = &codes }, .code_counts = &counts, .centroid_distances = &values, .quantized_dot_products = &values, .centroid_dot_products = &values, .centroid_norm = 1, .ex_bits = if (extended) 4 else 0, .ex_codes = if (extended) &extra else &.{}, .ex_factors = if (extended) &factors else &.{} });
        const encoded = try single.build();
        defer a.free(encoded);
        try segment.appendValueAt(id, .quantized_directory, 1, encoded);
    }
    return segment.build();
}

const WavePostingHints = vi.quantized_directory.WavePostingHints;

const Caller = struct {
    id: usize,
    elapsed: u64 = 0,
    failure: ?anyerror = null,
    sparse: bool,
    opening_effort: bool = false,
    adjacent_on_access: bool = false,
    reuse_advice: bool = false,
    advised: usize = 0,
    wave_hints: ?*WavePostingHints = null,
    opening_plan: ?*const OpeningPlan = null,
    singletons: []vi.quantized_directory.VerifiedReader = &.{},
    metadata_only: bool,
    presence: ?Presence = null,
    membership: ?*const Membership = null,
    mixed_presence: bool = false,
    base_probes: usize = 0,
    delta_membership: ?*const Membership = null,

    plane: Plane,
    segment: *vi.posting_segment.VerifiedReader,
    deltas: []vi.posting_segment.VerifiedReader,

    fn checkPresence(self: *Caller, v: *vi.hbc_vector_directory.Reader, policy: Presence) !void {
        // Interleave gaps throughout the directory. Half the probes represent
        // sequential legacy ordinals and half represent dispersed hashed IDs.
        var ids: [2048]u64 = undefined;
        for (0..1024) |i| {
            ids[i] = 2 * (i + 1);
            ids[1024 + i] = 2 * (1025 + ((i * 65537) % (rows * leaves - 1025)));
        }
        if (self.mixed_presence) {
            for (0..512) |i| {
                const pair = (i * 65537) % (rows * leaves / 16);
                ids[i * 4 ..][0..4].* = .{ pair * 32 + 1, pair * 32 + 15, pair * 32 + 31, pair * 32 + 2 };
            }
        }
        std.mem.sort(u64, &ids, {}, std.sort.asc(u64));
        for (0..8) |i| {
            const window = ids[i * 256 ..][0..256];
            var found: [256]?[]const u8 = @splat(null);
            if (policy == .scalar) {
                self.base_probes += window.len;
                for (window, 0..) |id, slot| {
                    var k = self.deltas.len;
                    while (k != 0) {
                        k -= 1;
                        if (try self.deltas[k].getValue(id, .vector_metadata)) |value| {
                            found[slot] = value;
                            break;
                        }
                        if (try self.deltas[k].getValue(id, .vector_metadata_tombstone) != null) break;
                    } else found[slot] = try v.get(.metadata, id);
                }
            } else {
                var values: [256]?[]const u8 = @splat(null);
                var resolved: [256]bool = @splat(false);
                if (self.delta_membership) |m| {
                    var hashes: [256]u64 = undefined;
                    for (window, &hashes) |id, *hash| hash.* = Membership.hashMemberId(id);
                    try vi.posting_segment.resolveMetadataDeltasFiltered(self.deltas, window, &found, &resolved, &hashes, m);
                } else try vi.posting_segment.resolveMetadataDeltas(self.deltas, window, &found, &resolved);
                var positions: [256]usize = undefined;
                var possible: [256]u64 = undefined;
                var n: usize = 0;
                for (window, 0..) |id, slot| {
                    if (resolved[slot]) continue;
                    if (self.membership) |m| if (!m.mayContain(0, Membership.hashMemberId(id))) continue;
                    possible[n] = id;
                    positions[n] = slot;
                    n += 1;
                }
                self.base_probes += n;
                try v.getManySorted(.metadata, possible[0..n], values[0..n]);
                for (positions[0..n], values[0..n]) |slot, value| found[slot] = value;
            }
            for (window, found) |id, value| {
                if (id % 2 == 0) {
                    if (value != null) return error.UnexpectedPresence;
                } else if (self.deltas.len != 0 and id % 16 == 15) {
                    if (((id + 1) / 16 + self.deltas.len) % 2 == 0) {
                        if (value != null) return error.StaleDeletedMetadata;
                    } else if (!std.mem.eql(u8, value orelse return error.MissingMetadata, &.{@intCast(self.deltas.len)})) return error.WrongDelta;
                } else {
                    var expected: [52]u8 = @splat('x');
                    std.mem.writeInt(u64, expected[0..8], (id + 1) / 2, .little);
                    if (!std.mem.eql(u8, value orelse return error.MissingMetadata, &expected)) return error.WrongMetadata;
                }
            }
        }
    }

    fn read(self: *Caller, q: *vi.quantized_directory.VerifiedReader, v: *vi.hbc_vector_directory.Reader) !void {
        var rand = std.Random.DefaultPrng.init(4001 + self.id);
        const random = rand.random();
        if (self.plane == .centroid or self.plane == .together) {
            const encoded = (try self.segment.getValue(0, .centroid_directory)) orelse return error.MissingCentroids;
            const centroids = try vi.centroid_directory.Reader.init(encoded);
            var blocks = centroids.blocks();
            // Unit query along coordinate zero. Every candidate has a unique score.
            var best: u64 = 0;
            var score: f32 = 0;
            while (try blocks.next()) |block| {
                for (block.posting_ids, 0..) |id, i| {
                    const value = block.vectors[i * dims];
                    if (value != @as(f32, @floatFromInt(id))) return error.WrongCentroid;
                    if (value > score) {
                        best = id;
                        score = value;
                    }
                }
            }
            if (best != leaves) return error.WrongRanking;
            if (self.plane == .centroid) return;
        }
        if (self.presence) |policy| return self.checkPresence(v, policy);
        if (self.metadata_only) {
            var remaining: usize = 521;
            while (remaining != 0) {
                var storage: [256]u64 = undefined;
                const ids = storage[0..@min(storage.len, remaining)];
                for (ids) |*id| id.* = 1 + random.uintLessThan(usize, rows * leaves);
                std.mem.sort(u64, ids, {}, std.sort.asc(u64));
                var values: [256]?[]const u8 = undefined;
                var resolved: [256]bool = @splat(false);
                try vi.posting_segment.resolveMetadataDeltas(self.deltas, ids, values[0..ids.len], resolved[0..ids.len]);
                var missing: [256]u64 = undefined;
                var base: [256]?[]const u8 = undefined;
                var count: usize = 0;
                for (ids, resolved[0..ids.len]) |id, found| {
                    if (found) continue;
                    missing[count] = id;
                    count += 1;
                }
                try v.getManySorted(.metadata, missing[0..count], base[0..count]);
                var next: usize = 0;
                for (resolved[0..ids.len], 0..) |found, i| {
                    if (found) continue;
                    values[i] = base[next];
                    next += 1;
                }
                for (ids, values[0..ids.len]) |id, maybe_value| {
                    if (id % 8 == 0 and self.deltas.len != 0) {
                        if ((id / 8 + self.deltas.len) % 2 == 0) {
                            if (maybe_value != null) return error.ResurrectedMetadata;
                        } else if (!std.mem.eql(u8, maybe_value orelse return error.MissingMetadata, &.{@intCast(self.deltas.len)})) return error.WrongDelta;
                        continue;
                    }
                    const value = maybe_value orelse return error.MissingMetadata;
                    var expected: [52]u8 = @splat('x');
                    std.mem.writeInt(u64, expected[0..8], id, .little);
                    if (!std.mem.eql(u8, &expected, value)) return error.WrongMetadata;
                }
                remaining -= ids.len;
            }
            return;
        }
        if (self.opening_plan) |plan| {
            const slots = &plan[self.id];
            try self.consumeSlots(q, slots[0..if (self.sparse) 1 else slots.len]);
        } else if (self.opening_effort and !self.sparse) {
            // Each frozen query visits 1,212 leaves. A flat frontier visits
            // each leaf at most once. Use a private, repeatable permutation.
            var order: [leaves]usize = undefined;
            for (&order, 0..) |*leaf, i| leaf.* = i + 1;
            var slots: [opening_leaves]u16 = undefined;
            for (&slots, 0..) |*slot, i| {
                const j = i + random.uintLessThan(usize, leaves - i);
                std.mem.swap(usize, &order[i], &order[j]);
                slot.* = @intCast(order[i] - 1);
            }
            try self.consumeSlots(q, &slots);
        } else {
            for (0..if (self.sparse) @as(usize, 1) else 64) |_| {
                try checkPosting(q, 1 + random.uintLessThan(usize, leaves));
            }
        }
        if (self.plane == .posting) return;
        for (0..if (self.sparse) @as(usize, 1) else 701) |_| {
            const id = 1 + random.uintLessThan(usize, rows * leaves);
            const value = (try v.get(.metadata, id)) orelse return error.MissingMetadata;
            if (std.mem.readInt(u64, value[0..8], .little) != id) return error.WrongMetadata;
        }
    }
    fn consumeSlots(self: *Caller, q: *vi.quantized_directory.VerifiedReader, slots: []const u16) !void {
        if (self.adjacent_on_access and slots.len > 1) {
            var remaining = try std.DynamicBitSetUnmanaged.initEmpty(a, leaves);
            defer remaining.deinit(a);
            for (slots) |slot| if (slot < leaves and q.canGroupColdEntry(slot)) {
                remaining.set(slot);
            };
            const registration = if (self.wave_hints) |hints| try hints.register(a, std.testing.io, remaining) else null;
            defer if (registration) |r| r.retire(std.testing.io);
            for (slots) |slot| {
                if (slot >= leaves) {
                    try checkPosting(&self.singletons[slot - leaves], @as(usize, slot) + 1);
                    continue;
                }
                var hint = if (self.wave_hints) |hints|
                    hints.advise(std.testing.io, q, slot)
                else
                    q.adviseAdjacent(slot, q.planAdjacentSpan(&remaining, slot));
                defer hint.release();
                self.advised += @intFromBool(hint.bytes != 0);
                const leaf = @as(usize, slot) + 1;
                const view = try q.getAtWithAdvice(slot, leaf, self.reuse_advice and hint.bytes != 0);
                if (view.count != rows or view.codes[0] != leaf) return error.WrongPosting;
            }
            return;
        }
        for (slots) |slot| try checkPosting(if (slot < leaves) q else &self.singletons[slot - leaves], @as(usize, slot) + 1);
    }

    fn checkPosting(q: *vi.quantized_directory.VerifiedReader, leaf: usize) !void {
        const view = (try q.get(leaf)) orelse return error.MissingPosting;
        if (view.count != rows or view.codes[0] != leaf) return error.WrongPosting;
    }

    fn run(self: *Caller, q: *vi.quantized_directory.VerifiedReader, v: *vi.hbc_vector_directory.Reader, gate: *std.Io.Event, ready: *std.atomic.Value(usize)) void {
        _ = ready.fetchAdd(1, .release);
        gate.waitUncancelable(std.testing.io);
        const start = clock.monotonicNs();
        self.read(q, v) catch |err| {
            self.failure = err;
        };
        self.elapsed = clock.monotonicNs() - start;
    }
};

test "cold posting directory traversal benchmark" {
    if (comptime @import("builtin").os.tag != .linux) return error.SkipZigTest;
    if (std.c.getenv("ANTFLY_BENCH_POSTING_READS") == null) return error.SkipZigTest;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var file = try tmp.dir.createFile(io, "posting.afps", .{ .read = true });
    defer file.close(io);
    const plane: Plane = if (std.c.getenv("ANTFLY_BENCH_POSTING_PLANE")) |raw|
        std.meta.stringToEnum(Plane, std.mem.span(raw)) orelse return error.UnknownPlane
    else
        .original;
    const Mode = enum { random, normal, checksum, directory };
    const sparse = std.c.getenv("ANTFLY_BENCH_POSTING_SPARSE") != null;
    const Verification = enum { fresh, fresh_demand, validated, adjacent, shared_adjacent };
    const verification = if (std.c.getenv("ANTFLY_BENCH_POSTING_VERIFICATION")) |value|
        std.meta.stringToEnum(Verification, std.mem.span(value)) orelse return error.InvalidVerificationMode
    else
        null;
    const width = if (std.c.getenv("ANTFLY_BENCH_POSTING_CALLERS")) |value|
        try std.fmt.parseInt(usize, std.mem.span(value), 10)
    else
        8;
    const Trial = vi.mapped_checksum_read.Trial;
    const original_limit = Trial.limit;
    defer Trial.limit = original_limit;
    if (std.c.getenv("ANTFLY_BENCH_POSTING_HINT_MIB")) |raw| {
        const mib = try std.fmt.parseInt(usize, std.mem.span(raw), 10);
        if (mib != 1 and mib != 2) return error.InvalidPostingBudget;
        Trial.limit = mib * 1024 * 1024;
    }
    const reuse_advice = std.c.getenv("ANTFLY_BENCH_REUSE_ADVICE") != null;
    const extended = std.c.getenv("ANTFLY_BENCH_POSTING_4BIT") != null;
    const opening_effort = std.c.getenv("ANTFLY_BENCH_POSTING_OPENING_EFFORT") != null;
    var singleton_count: usize = 0;
    const opening = if (std.c.getenv("ANTFLY_BENCH_POSTING_OPENING_PLAN")) |path| blk: {
        if (!opening_effort) return error.InvalidVerificationWorkload;
        const raw = try std.Io.Dir.cwd().readFileAlloc(io, std.mem.span(path), a, .limited(256 * 1024));
        defer a.free(raw);
        const parsed = try std.json.parseFromSlice(OpeningPlan, a, raw, .{});
        errdefer parsed.deinit();
        for (&parsed.value) |*slots| {
            var seen: [2 * leaves]bool = @splat(false);
            for (slots) |slot| {
                if (slot >= seen.len or seen[slot]) return error.InvalidPostingSlot;
                seen[slot] = true;
                if (slot >= leaves) singleton_count = @max(singleton_count, @as(usize, slot) + 1 - leaves);
            }
        }
        break :blk parsed;
    } else null;
    defer if (opening) |plan| plan.deinit();
    const opening_plan = if (opening) |*plan| &plan.value else null;
    if ((verification == .adjacent or verification == .shared_adjacent) and !opening_effort) return error.InvalidVerificationWorkload;
    if (opening_effort and verification == null) return error.InvalidVerificationWorkload;
    const mixed = std.c.getenv("ANTFLY_BENCH_POSTING_MIXED") != null;
    const presence = if (std.c.getenv("ANTFLY_BENCH_POSTING_PRESENCE")) |raw|
        std.meta.stringToEnum(Presence, std.mem.span(raw)) orelse return error.InvalidPresenceMode
    else
        null;
    if (presence != null and (width != 1 or plane != .original)) return error.InvalidPresenceWorkload;
    const mixed_presence = std.c.getenv("ANTFLY_BENCH_POSTING_MIXED_PRESENCE") != null;
    if (mixed_presence and presence == null) return error.InvalidPresenceWorkload;
    const metadata_only = presence != null or std.c.getenv("ANTFLY_BENCH_POSTING_METADATA_ONLY") != null;
    if (metadata_only and (mixed or sparse)) return error.ConflictingBenchShapes;
    if (width != 8 and (width != 1 or (verification == null and presence == null))) return error.InvalidCallerCount;
    if (verification != null and (plane != .posting or metadata_only or mixed)) return error.InvalidVerificationWorkload;
    if (mixed and sparse) return error.ConflictingBenchShapes;
    const depth = if (std.c.getenv("ANTFLY_BENCH_POSTING_DELTAS")) |raw| try std.fmt.parseInt(usize, std.mem.span(raw), 10) else 0;
    if (depth > 4 or (depth != 0 and !metadata_only)) return error.InvalidDeltaDepth;
    var hashes: std.ArrayListUnmanaged(u64) = .empty;
    defer hashes.deinit(a);
    const base_filter = presence == .resident_filter or presence == .resident_layer_filters;
    const size = blk: {
        const segment = try buildSegment(plane != .original, singleton_count, presence != null, if (base_filter) &hashes else null);
        defer a.free(segment);
        try file.writeStreamingAll(io, segment);
        try file.sync(io);
        break :blk segment.len;
    };
    var membership: ?Membership = null;
    defer if (membership) |*m| m.deinit(a);
    if (base_filter) {
        const started = clock.monotonicNs();
        const input = BuildHashes{ .hashes = hashes.items, .count = hashes.items.len };
        membership = try Membership.build(a, &[_]BuildHashes{input}, 1024 * 1024) orelse return error.MembershipBudgetExceeded;
        const built_ns = clock.monotonicNs() - started;
        if (hashes.items.len != rows * leaves) return error.IncompleteMembership;
        for (hashes.items) |hash| if (!membership.?.mayContain(0, hash)) return error.FalseNegativeMembership;
        std.debug.print("POSTING_BASE_MEMBERSHIP rows={d} bytes={d} temporary_hash_bytes={d} build_from_hashes_ns={d}\n", .{ hashes.items.len, membership.?.bytes(), hashes.capacity * @sizeOf(u64), built_ns });
        hashes.clearAndFree(a);
    }
    var layer_hashes: [4]std.ArrayListUnmanaged(u64) = @splat(.empty);
    defer for (&layer_hashes) |*layer| layer.deinit(a);
    var delta_membership: ?Membership = null;
    defer if (delta_membership) |*m| m.deinit(a);
    var files: [4]std.Io.File = undefined;
    var sizes: [4]usize = undefined;
    var opened: usize = 0;
    defer for (files[0..opened]) |f| f.close(io);
    for (0..depth) |i| {
        var writer = vi.posting_segment.Writer.init(a);
        defer writer.deinit();
        const value = [1]u8{@intCast(i + 1)};
        for (1..rows * leaves / 8 + 1) |k| {
            const deleted = (k + i + 1) % 2 == 0;
            const id = if (presence != null) 16 * k - 1 else 8 * k;
            if (presence == .resident_layer_filters) try layer_hashes[i].append(a, Membership.hashMemberId(id));
            try writer.appendValueBorrowedAt(id, if (deleted) .vector_metadata_tombstone else .vector_metadata, i + 1, &value);
        }
        const bytes = try writer.build();
        defer a.free(bytes);
        const name = [1]u8{@as(u8, 'a') + @as(u8, @intCast(i))};
        files[i] = try tmp.dir.createFile(io, &name, .{ .read = true });
        opened += 1;
        sizes[i] = bytes.len;
        try files[i].writeStreamingAll(io, bytes);
        try files[i].sync(io);
    }
    if (presence == .resident_layer_filters and depth != 0) {
        var layers: [4]BuildHashes = undefined;
        for (layer_hashes[0..depth], layers[0..depth]) |hash_list, *layer| layer.* = .{ .hashes = hash_list.items, .count = hash_list.items.len };
        const started = clock.monotonicNs();
        delta_membership = try Membership.build(a, layers[0..depth], 1024 * 1024) orelse return error.MembershipBudgetExceeded;
        const elapsed = clock.monotonicNs() - started;
        for (layer_hashes[0..depth], 0..) |hash_list, i| {
            for (hash_list.items) |hash| if (!delta_membership.?.mayContain(i, hash)) return error.FalseNegativeMembership;
        }
        std.debug.print("POSTING_DELTA_MEMBERSHIP layers={d} bytes={d} build_from_hashes_ns={d}\n", .{ depth, delta_membership.?.bytes(), elapsed });
        for (&layer_hashes) |*layer| layer.clearAndFree(a);
    }
    for ([_]Mode{ .random, .checksum, .directory, .normal, .normal, .directory, .checksum, .random }) |mode| {
        if ((presence != null or std.c.getenv("ANTFLY_BENCH_POSTING_DELTAS") != null) and mode != .checksum) continue;
        if (plane != .original and mode != .checksum) continue;
        if (mode == .directory and !metadata_only) continue;
        try std.testing.expectEqual(@as(usize, 0), std.os.linux.fadvise(file.handle, 0, 0, std.os.linux.POSIX_FADV.DONTNEED));
        const Device = @import("benchmark_device_io.zig").Device;
        const open_device = if (metadata_only) try Device.sample() else null;
        const open_start = clock.monotonicNs();
        const mapped = mode == .checksum and std.c.getenv("ANTFLY_BENCH_POSTING_DEMAND_CRC") == null;
        var mappings: [4][]align(std.heap.page_size_min) u8 = undefined;
        var readers: [4]vi.posting_segment.VerifiedReader = undefined;
        var initialized: usize = 0;
        defer for (0..initialized) |i| {
            readers[i].deinit();
            std.posix.munmap(mappings[i]);
        };
        for (0..depth) |i| {
            try std.testing.expectEqual(@as(usize, 0), std.os.linux.fadvise(files[i].handle, 0, 0, std.os.linux.POSIX_FADV.DONTNEED));
            const mapping = try std.posix.mmap(null, sizes[i], .{ .READ = true }, .{ .TYPE = .SHARED }, files[i].handle, 0);
            errdefer std.posix.munmap(mapping);
            try std.posix.madvise(mapping.ptr, mapping.len, std.posix.MADV.RANDOM);
            readers[i] = try vi.posting_segment.VerifiedReader.initFromReader(a, try vi.posting_segment.Reader.initWithMappedChecksums(mapping, mapped));
            mappings[i] = mapping;
            initialized += 1;
        }
        const map = try std.posix.mmap(null, size, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
        defer std.posix.munmap(map);
        try std.posix.madvise(map.ptr, map.len, if (mode == .normal) std.posix.MADV.NORMAL else std.posix.MADV.RANDOM);
        var segment = try vi.posting_segment.VerifiedReader.initFromReader(a, try vi.posting_segment.Reader.initWithMappedChecksums(map, mapped));
        defer segment.deinit();
        var q = try vi.quantized_directory.VerifiedReader.init(a, (try segment.getNestedContainer(0, .quantized_directory)).?);
        defer q.deinit();
        var v = try vi.hbc_vector_directory.Reader.init(a, (try segment.getNestedContainer(0, .vector_directory)).?);
        defer v.deinit();
        v.mapped_checksum_reads = mode == .checksum;
        q.mapped_checksum_reads = mode == .checksum and verification != .fresh_demand;
        if (extended) q.benchmark_span = 256 * 1024;
        const singletons = try a.alloc(vi.quantized_directory.VerifiedReader, singleton_count);
        defer a.free(singletons);
        var singletons_open: usize = 0;
        defer for (singletons[0..singletons_open]) |*single| single.deinit();
        for (singletons, 0..) |*single, i| {
            const bytes = (try segment.getNestedContainer(leaves + i + 1, .quantized_directory)) orelse return error.MissingPosting;
            single.* = try vi.quantized_directory.VerifiedReader.init(a, bytes);
            singletons_open += 1;
            single.mapped_checksum_reads = q.mapped_checksum_reads;
        }
        if (mode == .directory) {
            // Start all three readers with random advice. Isolate changing
            // the nested metadata mapping after opening and validating roots.
            const page = std.heap.pageSize();
            const start = std.mem.alignBackward(usize, @intFromPtr(v.data.ptr), page);
            try std.posix.madvise(@ptrFromInt(start), @intFromPtr(v.data.ptr) - start + v.data.len, std.posix.MADV.NORMAL);
        }
        if (verification) |state| {
            const start = clock.monotonicNs();
            const before = try Device.baseline();
            if (state == .validated) {
                for (0..width) |id| {
                    var caller = Caller{ .id = id, .plane = plane, .segment = &segment, .deltas = &.{}, .metadata_only = false, .sparse = sparse };
                    try caller.read(&q, &v);
                }
            }
            const elapsed = clock.monotonicNs() - start;
            // Keep the verified reader and its heap state. Drop all clean
            // file pages in both arms, including pages touched by validation.
            const pages = try @import("benchmark_device_io.zig").evictMappedFile(a, file, map);
            if (before) |first| {
                const last = (try Device.sample()).?;
                std.debug.print("POSTING_VERIFICATION state={s} callers={d} leaves_per_caller={d} captured_slots={} singleton_dirs={d} prepare_ns={d} setup_reads={d} setup_bytes={d} evicted_pages={d}\n", .{ @tagName(state), width, if (sparse) @as(usize, 1) else if (opening_effort) opening_leaves else @as(usize, 64), opening_plan != null, singleton_count, elapsed, last.reads - first.reads, last.bytes - first.bytes, pages });
            }
        }
        if (open_device) |begin| {
            const end = (try Device.sample()).?;
            std.debug.print("POSTING_OPEN mode={s} ns={d} reads={d} bytes={d}\n", .{ @tagName(mode), clock.monotonicNs() - open_start, end.reads - begin.reads, end.bytes - begin.bytes });
        }
        if (presence != null) {
            const evict = @import("benchmark_device_io.zig").evictMappedFile;
            var pages = try evict(a, file, map);
            for (files[0..depth], mappings[0..depth]) |delta_file, mapping| pages += try evict(a, delta_file, mapping);
            std.debug.print("POSTING_PRESENCE_EVICTION pages={d}\n", .{pages});
        }
        for ([_]bool{ false, true }) |warm| {
            var wave_hints: ?WavePostingHints = if (verification == .shared_adjacent)
                .{}
            else
                null;
            var gate: std.Io.Event = .unset;
            var ready = std.atomic.Value(usize).init(0);
            var callers: [8]Caller = undefined;
            var threads: [8]std.Thread = undefined;
            var started: usize = 0;
            var start_ns: u64 = 0;
            const device_start = try Device.sample();
            Trial.declined.store(0, .monotonic);
            var before: std.c.rusage = undefined;
            try std.testing.expectEqual(@as(c_int, 0), std.c.getrusage(std.c.rusage.SELF, &before));
            {
                defer {
                    gate.set(io);
                    for (threads[0..started]) |thread| thread.join();
                }
                for (callers[0..width], 0..) |*caller, id| {
                    caller.* = .{ .id = id, .reuse_advice = reuse_advice, .opening_effort = opening_effort, .adjacent_on_access = verification == .adjacent or verification == .shared_adjacent, .wave_hints = if (wave_hints) |*hints| hints else null, .opening_plan = opening_plan, .singletons = singletons, .plane = plane, .segment = &segment, .deltas = readers[0..depth], .metadata_only = metadata_only, .presence = presence, .mixed_presence = mixed_presence, .delta_membership = if (delta_membership) |*m| m else null, .membership = if (membership) |*m| m else null, .sparse = sparse or (mixed and id % 2 == 1) };
                    threads[id] = try std.Thread.spawn(.{}, Caller.run, .{ caller, &q, &v, &gate, &ready });
                    started += 1;
                }
                while (ready.load(.acquire) != started) std.atomic.spinLoopHint();
                start_ns = clock.monotonicNs();
            }
            const wave_ns = clock.monotonicNs() - start_ns;
            var after: std.c.rusage = undefined;
            try std.testing.expectEqual(@as(c_int, 0), std.c.getrusage(std.c.rusage.SELF, &after));
            var advised: usize = 0;
            var slowest: u64 = 0;
            var slowest_sparse: u64 = 0;
            var slowest_broad: u64 = 0;
            for (callers[0..width]) |c| {
                if (c.failure) |err| return err;
                advised += c.advised;
                slowest = @max(slowest, c.elapsed);
                if (c.sparse) slowest_sparse = @max(slowest_sparse, c.elapsed) else slowest_broad = @max(slowest_broad, c.elapsed);
            }
            if (extended) std.debug.print("POSTING_BUDGET bytes={d} declined={d} warm={}\n", .{ Trial.limit, Trial.declined.load(.monotonic), warm });
            if (extended or reuse_advice) std.debug.print("POSTING_ADVICE extended={} reuse={} warm={} accepted={d}\n", .{ extended, reuse_advice, warm, advised });
            std.debug.print("POSTING_WAVE plane={s} advice={s} warm={} elapsed_ns={d} slowest_ns={d}\n", .{ @tagName(plane), @tagName(mode), warm, wave_ns, slowest });
            if (presence) |policy| {
                std.debug.print("POSTING_PRESENCE policy={s} warm={} callers=1 {s}=2048 deltas={d} elapsed_ns={d}\n", .{ @tagName(policy), warm, if (mixed_presence) "mixed" else "absent", depth, slowest });
                std.debug.print("POSTING_BASE_PROBES warm={} count={d}\n", .{ warm, callers[0].base_probes });
            } else if (metadata_only) std.debug.print("POSTING_METADATA advice={s} warm={} callers=8 ids_per_caller=521 deltas={d} slowest_ns={d}\n", .{ @tagName(mode), warm, depth, slowest });
            if (mixed) std.debug.print("POSTING_MIXED advice={s} warm={} broad_clients=4 sparse_clients=4 broad_max_ns={d} sparse_max_ns={d}\n", .{ @tagName(mode), warm, slowest_broad, slowest_sparse });
            if (device_start) |begin| {
                const end = (try Device.sample()).?;
                std.debug.print("POSTING_IO mode={s} sparse={} warm={} reads={d} bytes={d}\n", .{ @tagName(mode), sparse, warm, end.reads - begin.reads, end.bytes - begin.bytes });
            }
            std.debug.print("POSTING_DIRECTORY bytes={d} clients={d} advice={s} warm={} slowest_ns={d} input_blocks={d} major_faults={d}\n", .{ size, width, @tagName(mode), warm, slowest, after.inblock - before.inblock, after.majflt - before.majflt });
        }
    }
}
