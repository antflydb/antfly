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

//! Offline measurement only. Never publish a row based on these counters.
const std = @import("std");
const vi = @import("vectorindex");
const View = vi.quantized_directory.View;
const Reader = vi.quantized_directory.Reader;
const Allocator = std.mem.Allocator;
const Rows = std.AutoHashMapUnmanaged(u64, View);
const Set = std.AutoHashMapUnmanaged(u64, void);

fn same(x: anytype, y: @TypeOf(x)) bool {
    return std.mem.eql(u8, std.mem.sliceAsBytes(x), std.mem.sliceAsBytes(y));
}

fn compatible(x: View, y: View) bool {
    return x.metric == y.metric and x.width == y.width and x.ex_bits == y.ex_bits and
        x.omitted_l2_centroid_dots == y.omitted_l2_centroid_dots and
        @as(u32, @bitCast(x.centroid_norm)) == @as(u32, @bitCast(y.centroid_norm)) and same(x.centroid, y.centroid);
}

fn sameRow(x: View, i: usize, y: View, j: usize) bool {
    const w = x.width;
    const e = x.ex_codes.len / x.count;
    return same(x.codes[i * w ..][0..w], y.codes[j * w ..][0..w]) and
        same(x.ex_codes[i * e ..][0..e], y.ex_codes[j * e ..][0..e]) and
        same(x.ex_factors[i * 2 ..][0..2], y.ex_factors[j * 2 ..][0..2]) and
        x.code_counts[i] == y.code_counts[j] and
        same(x.centroid_distances[i..][0..1], y.centroid_distances[j..][0..1]) and
        same(x.quantized_dot_products[i..][0..1], y.quantized_dot_products[j..][0..1]) and
        same(x.centroid_dot_products[i..][0..1], y.centroid_dot_products[j..][0..1]);
}

const chunks = vi.posting_row_delta;

const Stats = struct {
    encoded_leaves: usize = 0,
    delta_chunk_bytes: usize = 0,
    manifest_bytes: usize = 0,
    retained_base_bytes: usize = 0,
    replaced_directory_bytes: usize = 0,
    ineligible_planes: usize = 0,
    segment_bytes: usize = 0,
    directory_bytes: usize = 0,
    leaves: usize = 0,
    unchanged: usize = 0,
    append_only: usize = 0,
    partial: usize = 0,
    new: usize = 0,
    moved: usize = 0,
    requantized: usize = 0,
    split_sources: usize = 0,
    split_children: usize = 0,
    routing_rows: usize = 0,
    tombstones: usize = 0,
    missing_directory: usize = 0,
    rows: usize = 0,
    code_bytes: usize = 0,
    reusable_code_bytes: usize = 0,
    append_code_bytes: usize = 0,
    small_append_code_bytes: usize = 0,
    unchanged_code_bytes: usize = 0,

    // Rebuild an equivalent two-run snapshot. This measures the exact
    // encoding of a first append once a compact row base exists.
    fn measure(s: *Stats, alloc: Allocator, id: u64, old: View, v: View, current_bytes: usize) !void {
        if (old.subgroup_plan != null or v.subgroup_plan != null or old.projections != null or v.projections != null) {
            s.ineligible_planes += 1;
            return;
        }
        const identity: chunks.Identity = .{ .incarnation = 1, .leaf = id, .origin = 1 };
        const base = try chunks.Chunk.build(alloc, identity, 2, 2, old.member_ids, &old.asProto());
        defer base.release();
        var snapshot = try chunks.Snapshot.init(alloc, identity, 2, 2, &.{.{ .chunk = base, .start = 0, .len = @intCast(old.count) }});
        defer snapshot.deinit();
        var tail = v.asProto();
        const n = old.count;
        tail.codes.count = @intCast(v.count - n);
        tail.codes.data = tail.codes.data[n * v.width ..];
        tail.code_counts = tail.code_counts[n..];
        tail.centroid_distances = tail.centroid_distances[n..];
        tail.quantized_dot_products = tail.quantized_dot_products[n..];
        if (tail.centroid_dot_products.len != 0) tail.centroid_dot_products = tail.centroid_dot_products[n..];
        tail.ex_codes = tail.ex_codes[n * (v.ex_codes.len / v.count) ..];
        tail.ex_factors = tail.ex_factors[2 * n ..];
        const delta = try chunks.Chunk.buildWithOrigin(alloc, base.origin, 3, 3, v.member_ids[n..], &tail);
        defer delta.release();
        var combined = try snapshot.mutate(2, 3, 3, &.{}, delta);
        defer combined.deinit();
        const manifest = try combined.encode();
        defer alloc.free(manifest);
        const stats = try chunks.ManifestStats.decode(manifest);
        if (stats.needsRepack(.{}, 0) or (chunks.Policy{}).needsRepack(&combined, 0)) return error.UnexpectedRepack;
        var at: usize = 0;
        for (combined.runs) |run| {
            const scan = run.scan();
            const set = scan.quantized.rabit;
            const span: View = .{
                .count = scan.member_ids.len,
                .member_ids = scan.member_ids,
                .metric = @intCast(@backingInt(set.metric)),
                .centroid = set.centroid,
                .centroid_norm = set.centroid_norm,
                .width = @intCast(set.codes.width),
                .codes = set.codes.data,
                .code_counts = set.code_counts,
                .centroid_distances = set.centroid_distances,
                .quantized_dot_products = set.quantized_dot_products,
                .centroid_dot_products = set.centroid_dot_products,
                .ex_bits = set.ex_bits,
                .ex_codes = set.ex_codes,
                .ex_factors = set.ex_factors,
                .projections = null,
            };
            if (!compatible(v, span)) return error.OriginMismatch;
            for (scan.member_ids, 0..) |member, i| {
                if (at >= v.count or member != v.member_ids[at] or !sameRow(span, i, v, at)) return error.ChangedScoringRow;
                at += 1;
            }
        }
        if (at != v.count) return error.MissingScoringRow;
        s.encoded_leaves += 1;
        s.delta_chunk_bytes += delta.bytes.len;
        s.manifest_bytes += manifest.len;
        s.retained_base_bytes += base.origin.bytes.len + base.bytes.len;
        s.replaced_directory_bytes += current_bytes;
    }

    fn observe(s: *Stats, old: ?View, v: View, structural: bool) !void {
        if (v.count == 0 or v.ex_bits != 4 or v.member_ids.len != v.count) return error.ExpectedFourBitLeaf;
        s.leaves += 1;
        s.rows += v.count;
        const stride = (v.width + v.ex_codes.len / v.count) * 8;
        s.code_bytes += stride * v.count;
        if (structural) {
            s.moved += 1;
            return;
        }
        const prev = old orelse {
            s.new += 1;
            return;
        };
        if (!compatible(prev, v)) {
            s.requantized += 1;
            return;
        }
        var kept: usize = 0;
        var prefix = true;
        for (v.member_ids, 0..) |id, i| {
            const slot = if (i < prev.count and prev.member_ids[i] == id) i else std.mem.indexOfScalar(u64, prev.member_ids, id) orelse continue;
            if (slot != i) prefix = false;
            if (sameRow(prev, slot, v, i)) kept += 1;
        }
        s.reusable_code_bytes += stride * kept;
        if (prefix and kept == prev.count and v.count == prev.count) {
            s.unchanged += 1;
            s.unchanged_code_bytes += stride * kept;
        } else if (prefix and kept == prev.count) {
            s.append_only += 1;
            s.append_code_bytes += stride * kept;
            if (v.count - prev.count <= prev.count / 4) s.small_append_code_bytes += stride * kept;
        } else s.partial += 1;
    }
};

fn account(alloc: Allocator, prior: *Rows, reader: *vi.posting_segment.VerifiedReader, base: bool) !Stats {
    var stats: Stats = .{ .segment_bytes = reader.reader.data.len };
    var changed: Set = .empty;
    defer changed.deinit(alloc);
    var sizes: std.AutoHashMapUnmanaged(u64, usize) = .empty;
    defer sizes.deinit(alloc);
    var next: Rows = .empty;
    defer next.deinit(alloc);
    const directory = if (base) try Reader.init(try reader.getNestedContainer(0, .quantized_directory) orelse return error.MissingDirectory) else null;
    var entries = reader.latestKeys();
    while (try entries.next()) |entry| {
        switch (entry.kind) {
            .row_chunk => return error.ExpectedDirectoryBaseline,
            .base, .base_patch, .quantized_checkpoint, .quantized_checkpoint_patch, .quantized_checkpoint_tombstone, .base_tombstone => {
                try changed.put(alloc, entry.id, {});
                if (entry.kind == .base_tombstone and prior.contains(entry.id)) stats.tombstones += 1;
                if (directory) |d| if (entry.kind == .base) {
                    if (try d.get(entry.id)) |view| {
                        if (view.member_ids.len == 0) {
                            stats.routing_rows += 1;
                            continue;
                        }
                        try next.put(alloc, entry.id, view);
                    }
                };
            },
            .quantized_directory => {
                if (base) {
                    stats.directory_bytes += entry.payload_len;
                    continue;
                }
                const d = try Reader.init(try reader.valueAt(entry.index));
                if (d.posting_count != 1) return error.ExpectedSingleLeaf;
                try sizes.put(alloc, entry.id, entry.payload_len);
                try next.put(alloc, entry.id, try d.get(entry.id) orelse return error.MissingDirectory);
                stats.directory_bytes += entry.payload_len;
            },
            else => {},
        }
    }
    if (directory) |d| if (d.posting_count != next.count() + stats.routing_rows) return error.MissingBaseLeaf;
    // Cross-leaf moves include split children and rebalancing. Neither
    // receives reuse credit even when an individual code matches.
    var owners: std.AutoHashMapUnmanaged(u64, u64) = .empty;
    defer owners.deinit(alloc);
    var old = prior.iterator();
    while (old.next()) |kv| for (kv.value_ptr.member_ids) |id| {
        const g = try owners.getOrPut(alloc, id);
        if (g.found_existing) return error.AmbiguousSourceMembership;
        g.value_ptr.* = kv.key_ptr.*;
    };
    var structural: Set = .empty;
    defer structural.deinit(alloc);
    var destinations: std.AutoHashMapUnmanaged(u64, u64) = .empty;
    defer destinations.deinit(alloc);
    var splits: Set = .empty;
    defer splits.deinit(alloc);
    var members: Set = .empty;
    defer members.deinit(alloc);
    var leaves = next.iterator();
    while (leaves.next()) |kv| {
        const v = kv.value_ptr.*;
        if (v.member_ids.len != v.count or v.count == 0 or v.ex_bits != 4) return error.ExpectedFourBitLeaf;
        for (v.member_ids) |id| {
            if ((try members.getOrPut(alloc, id)).found_existing) return error.DuplicateMember;
            const src = owners.get(id) orelse continue;
            const dest = try destinations.getOrPut(alloc, src);
            if (!dest.found_existing) {
                dest.value_ptr.* = kv.key_ptr.*;
            } else if (dest.value_ptr.* != kv.key_ptr.*) try splits.put(alloc, src, {});
            if (src != kv.key_ptr.*) {
                try structural.put(alloc, src, {});
                try structural.put(alloc, kv.key_ptr.*, {});
            }
        }
    }
    stats.split_sources = splits.count();
    var keys = changed.keyIterator();
    while (keys.next()) |id| if (!next.contains(id.*)) {
        if (prior.remove(id.*)) stats.missing_directory += 1;
    };
    if (stats.missing_directory < stats.tombstones) return error.ConflictingTombstone;
    stats.missing_directory -= stats.tombstones;
    leaves = next.iterator();
    while (leaves.next()) |kv| {
        const id = kv.key_ptr.*;
        const view = kv.value_ptr.*;
        for (view.member_ids) |member| {
            const source = owners.get(member) orelse continue;
            if (splits.contains(source)) {
                stats.split_children += 1;
                break;
            }
        }
        const before = stats.small_append_code_bytes;
        try stats.observe(prior.get(id), view, structural.contains(id));
        if (stats.small_append_code_bytes > before) try stats.measure(alloc, id, prior.get(id).?, view, sizes.get(id).?);
        try prior.put(alloc, id, view);
    }
    return stats;
}

pub fn main(init: std.process.Init) !void {
    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, init.gpa);
    defer args.deinit();
    _ = args.next();
    // A single CURRENT binds every file to one immutable generation.
    const root = args.next() orelse return error.ExpectedPostingSegmentDirectory;
    if (args.next() != null) return error.ExpectedPostingSegmentDirectory;
    var dir = try std.Io.Dir.cwd().openDir(init.io, root, .{});
    defer dir.close(init.io);
    const alloc = init.arena.allocator();
    const checkpoint = vi.posting_wal.Checkpoint;
    const manifest = try dir.readFileAlloc(init.io, "CURRENT", alloc, .limited(checkpoint.encoded_len + 1));
    const chain = try checkpoint.decode(manifest);
    if (chain.segmentCount() < 2) return error.ExpectedDelta;
    // The prior views borrow leaf storage across deltas. Bound the total
    // number of retained buffers by the on-disk manifest capacity.
    var buffers: [1 + checkpoint.max_delta_segments]?[]u8 = @splat(null);
    defer for (buffers) |maybe| {
        if (maybe) |buf| std.heap.page_allocator.free(buf);
    };
    var prior: Rows = .empty;
    defer prior.deinit(init.gpa);
    for (0..chain.segmentCount()) |n| {
        const descriptor = chain.segment(n);
        const file = try std.fmt.allocPrint(alloc, "segment-{d}.afps", .{descriptor.generation});
        const bytes = try dir.readFileAlloc(init.io, file, std.heap.page_allocator, .limited(2 << 30));
        buffers[n] = bytes;
        var reader = try vi.posting_segment.VerifiedReader.init(init.gpa, bytes);
        defer reader.deinit();
        if (descriptor.admission_checksum != 0) {
            if (reader.reader.admissionChecksum() != descriptor.admission_checksum) return error.BadSegmentAdmission;
        } else if (@import("antfly_hash").Crc32.hash(bytes) != descriptor.checksum) return error.BadSegmentChecksum;
        const stats = try account(init.gpa, &prior, &reader, n == 0);
        std.debug.print("segment={} {s}\n", .{ descriptor.generation, try std.json.Stringify.valueAlloc(alloc, stats, .{}) });
    }
    const after = try dir.readFileAlloc(init.io, "CURRENT", alloc, .limited(checkpoint.encoded_len + 1));
    if (!std.mem.eql(u8, manifest, after)) return error.CheckpointChanged;
}

fn sample(n: usize) View {
    const Fixture = struct {
        const ids = [_]u64{ 1, 2, 3, 4, 5, 6 };
        const origin: [64]f32 = @splat(0);
        const floats: [12]f32 = @splat(1);
        const counts: [6]u32 = @splat(1);
        const bits: [24]u64 = @splat(1);
    };
    return .{
        .count = n,
        .width = 1,
        .metric = 1,
        .member_ids = Fixture.ids[0..n],
        .centroid = &Fixture.origin,
        .centroid_norm = 0,
        .codes = Fixture.bits[0..n],
        .code_counts = Fixture.counts[0..n],
        .centroid_distances = Fixture.floats[0..n],
        .quantized_dot_products = Fixture.floats[0..n],
        .centroid_dot_products = Fixture.floats[0..n],
        .ex_bits = 4,
        .ex_codes = Fixture.bits[0 .. 4 * n],
        .ex_factors = Fixture.floats[0 .. 2 * n],
        .projections = null,
    };
}

test "reuse is restricted to matching origins and exact scoring rows" {
    var s: Stats = .{};
    const old = sample(4);
    try s.observe(null, old, false);
    try s.observe(old, old, false);
    try s.observe(old, sample(5), false);
    try s.observe(old, sample(6), false);
    try s.observe(old, sample(5), true);
    var changed = sample(5);
    changed.ex_factors = &.{ 0, 1, 1, 1, 1, 1, 1, 1, 1, 1 };
    try s.observe(old, changed, false);
    try std.testing.expectError(error.ChangedScoringRow, s.measure(std.testing.allocator, 1, old, changed, 512));
    changed = sample(5);
    changed.centroid_norm = 1;
    try s.observe(old, changed, false);
    try std.testing.expectError(error.PostingScoringOriginMismatch, s.measure(std.testing.allocator, 1, old, changed, 512));
    try std.testing.expectEqual(@as(usize, 1), s.new);
    try std.testing.expectEqual(@as(usize, 1), s.unchanged);
    try std.testing.expectEqual(@as(usize, 2), s.append_only);
    try std.testing.expectEqual(@as(usize, 1), s.partial);
    try std.testing.expectEqual(@as(usize, 1), s.requantized);
    try std.testing.expectEqual(@as(usize, 1), s.moved);
    try std.testing.expectEqual(@as(usize, 160), s.small_append_code_bytes);
    try s.measure(std.testing.allocator, 1, old, sample(5), 512);
    try std.testing.expectEqual(@as(usize, 1), s.encoded_leaves);
    try std.testing.expect(s.delta_chunk_bytes + s.manifest_bytes < 512);
}
