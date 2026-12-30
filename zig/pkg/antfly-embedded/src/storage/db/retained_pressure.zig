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

//! Private, read-only DB probe. The observer owns the process and the
//! disposable volume. Never print request fields, paths, IDs or projections.
const std = @import("std");
const platform = @import("antfly_platform");
const types = @import("types.zig");
const Device = @import("../benchmark_device_io.zig").Device;
const SearchIo = @import("../benchmark_device_io.zig").SearchIo;
const now = platform.time.monotonicNs;
const Allocator = std.mem.Allocator;

const Query = struct {
    vector: [768]f32,
    filter: []const u8,
    eligible: []const []const u8,
    expected: []const []const u8,
};

const Pages = struct {
    seen: std.StringHashMapUnmanaged(void) = .empty,
    matched: bool = true,

    fn observe(self: *Pages, a: Allocator, page: []const u8, eligible: []const []const u8, expected: []const []const u8) !void {
        const split = std.mem.lastIndexOf(u8, page, "#page=") orelse return error.InvalidPage;
        for (eligible) |allowed| {
            if (std.mem.eql(u8, allowed, page[0..split])) break;
        } else return error.IneligiblePage;
        // The paper adapter deduplicates page projections in hit order.
        if (self.seen.count() == expected.len) return;
        const i = self.seen.count();
        if (!(try self.seen.getOrPut(a, page)).found_existing and !std.mem.eql(u8, expected[i], page))
            self.matched = false;
    }
};

pub fn checkPages() !void {
    try SearchIo.checkAccounting();
    const a = std.testing.allocator;
    var pages: Pages = .{};
    defer pages.seen.deinit(a);
    const allowed = &.{"a"};
    const expected = &.{ "a#page=3", "a#page=2" };
    try pages.observe(a, "a#page=3", allowed, expected);
    try pages.observe(a, "a#page=3", allowed, expected);
    try pages.observe(a, "a#page=2", allowed, expected);
    try std.testing.expect(pages.matched and pages.seen.count() == 2);
    try std.testing.expectError(error.IneligiblePage, pages.observe(a, "ab#page=4", allowed, expected));
    pages.seen.clearRetainingCapacity();
    try pages.observe(a, "a#page=2", allowed, expected);
    try std.testing.expect(!pages.matched);
}

// The observer reads mincore only while the worker is at a boundary, so
// observer work is outside request latency. A closed pipe cancels the run.
fn fence() !void {
    if (comptime @import("builtin").os.tag != .linux) return error.LinuxOnly;
    var b: [1]u8 = undefined;
    if (std.os.linux.read(0, &b, 1) != 1 or b[0] != '+') return error.ObserverGone;
}

fn probe(db: anytype, text: []const u8, q: Query) !bool {
    var arena = std.heap.ArenaAllocator.init(db.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    if (q.expected.len != 20 or q.eligible.len == 0 or q.filter.len == 0) return error.InvalidQuery;
    const request: types.SearchRequest = .{
        .index_name = "vec",
        .primary_text_index_name = text,
        .limit = 100,
        .dense = .{ .vector = &q.vector, .k = 100 },
        .filter_query_json = q.filter,
        .fields = &.{"page"},
        .search_effort = 0.50,
        .include_all_fields = false,
        .profile = true,
    };
    const before = try Device.baseline() orelse return error.MissingBenchmarkDevice;
    var meter: SearchIo = .{ .last = before };
    const trace = platform.env.getenvBool("ANTFLY_BENCH_RETAINED_STAGE_IO");
    if (trace) try meter.attach();
    defer if (trace) meter.detach();
    const start = now();
    var result = try db.searchWithDenseProfile(db.alloc, request);
    const duration = now() -| start;
    defer result.result.deinit();
    const after = try Device.sample() orelse return error.MissingBenchmarkDevice;
    const profile = result.dense_profile orelse return error.MissingProfile;
    const hits = result.result.hits;
    if (hits.len == 0 or hits.len > 100) return error.InvalidHitCount;
    var digest = std.crypto.hash.sha2.Sha256.init(.{});
    var pages: Pages = .{};
    var ids: std.StringHashMapUnmanaged(void) = .empty;
    for (hits) |hit| {
        if ((try ids.getOrPut(a, hit.id)).found_existing) return error.DuplicateResult;
        const doc = try std.json.parseFromSliceLeaky(std.json.Value, a, hit.stored_data orelse return error.MissingProjection, .{});
        if (doc != .object or doc.object.count() != 1) return error.InvalidProjection;
        const value = doc.object.get("page") orelse return error.MissingPage;
        if (value != .string) return error.BadPage;
        try pages.observe(a, value.string, q.eligible, q.expected);
        const score = hit.score orelse return error.MissingScore;
        for ([_][]const u8{ hit.id, value.string, std.mem.asBytes(&score) }) |part| {
            const len: u64 = part.len;
            digest.update(std.mem.asBytes(&len));
            digest.update(part);
        }
    }
    const matched = pages.matched and pages.seen.count() == q.expected.len;
    // Digests remain in the private observer and are compared across passes.
    std.debug.print("retained_query {f}\n", .{std.json.fmt(.{
        .digest = std.fmt.bytesToHex(digest.finalResult(), .lower),
        .matched = matched,
        .elapsed_ns = duration,
        .io = try after.difference(before),
        .stage_io = if (trace) try meter.finish(after) else null,
        .leaves = profile.hbc_leaves_explored,
        .reranked = profile.hbc_rerank_candidate_count,
        .leaf_ns = profile.hbc_leaf_score_ns,
        .metadata_ns = profile.hbc_rerank_metadata_lookup_ns,
        .artifact_ns = profile.hbc_rerank_artifact_read_ns,
        .projection_ns = profile.load_projected_document_ns,
    }, .{})});
    return matched;
}

pub fn run(comptime DB: type, path: []const u8) !void {
    const a = platform.allocator.processAllocator(std.heap.page_allocator);
    var inputs = std.heap.ArenaAllocator.init(a);
    defer inputs.deinit();
    const mem = inputs.allocator();
    const manifest = platform.env.getenv("ANTFLY_BENCH_RETAINED_PLAN") orelse return error.MissingPlan;
    const raw = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, manifest, mem, .limited(64 * 1024 * 1024));
    const all = try std.json.parseFromSliceLeaky([]const Query, mem, raw, .{});
    const count = platform.env.getenvUsize("ANTFLY_BENCH_RETAINED_QUERIES") orelse all.len;
    const passes = platform.env.getenvUsize("ANTFLY_BENCH_RETAINED_PASSES") orelse 2;
    if (count == 0 or count > all.len or all.len > 4096 or passes == 0 or passes > 8) return error.InvalidSample;
    const start = now();
    const db = try DB.openOwned(a, path, .{
        .open_mode = .query_readonly,
        .start_optional_runtimes = false,
        .start_index_workers = false,
        .prefer_existing_identity_namespace = true,
        .ttl_cleanup = .{ .enabled = false },
    });
    defer db.closeOwned();
    const configs = try db.listIndexes(a);
    defer types.freeIndexConfigs(a, configs);
    var text: ?[]const u8 = null;
    for (configs) |cfg| {
        if (cfg.kind != .full_text) continue;
        if (text != null) return error.AmbiguousTextIndex;
        text = cfg.name;
    }
    const text_name = text orelse return error.MissingTextIndex;
    std.debug.print("retained_open {d}\n", .{now() -| start});
    try fence();
    var changed: usize = 0;
    for (0..passes) |_| {
        for (0..count) |i| {
            if (!try probe(db, text_name, all[i * all.len / count])) changed += 1;
            try fence();
        }
    }
    if (changed != 0) return error.ArchivedOrderingMismatch;
}
