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
const record_reader = @import("antfly-json").records;
const filter_predicate = @import("predicate.zig");
const member_identity = @import("member_identity.zig");
const Allocator = std.mem.Allocator;
const types = @import("../types.zig");
const doc_set = @import("../doc_set.zig");
const artifact_ids = @import("../artifact_ids.zig");
const internal_keys = @import("../../internal_keys.zig");
const hierarchy_navigation = @import("../../hierarchy_navigation.zig");
const graph_exec = @import("graph_exec.zig");
const PublicPlan = @import("../document_query.zig").PublicPlan;

pub const VisibleHitEvaluator = struct {
    worker_stop: ?*const std.atomic.Value(bool) = null,
    ctx: ?*anyopaque,
    filter_many_ctx: ?*anyopaque = null,
    filter_many_controlled: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        hits: []const types.SearchHit,
        stop: *const std.atomic.Value(bool),
    ) anyerror![]bool = null,
    func: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        hit: types.SearchHit,
    ) anyerror!bool,
    filter_many: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        hits: []const types.SearchHit,
    ) anyerror![]bool = null,
};

pub const ChunkParentResultShaper = struct {
    /// A native provider can read just the unit markers for a ranked
    /// window. Each populated output belongs to the caller, even on error.
    resolve_unit_identities: ?*const fn (?*anyopaque, Allocator, []const types.SearchHit, []?ChunkUnitIdentity) anyerror!void = null,
    ctx: ?*anyopaque,
    worker_stop: ?*const std.atomic.Value(bool) = null,
    resolve_parent_id: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        hit: types.SearchHit,
    ) anyerror![]u8,
    load_parent_stored: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        parent_id: []const u8,
    ) anyerror!?[]u8,
    load_parent_stored_many: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        parent_ids: []const []const u8,
    ) anyerror![]?[]u8 = null,
    load_stored: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        key: []const u8,
    ) anyerror!?[]u8 = null,
    /// Resolve derivation identity using the same pinned storage view as the
    /// member payload. External stores need not expose native DB state keys.
    artifact_derivation_digest: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        ref: types.ArtifactRef,
        payload: []const u8,
    ) anyerror!?[32]u8 = null,
    load_many_stored: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        keys: []const []const u8,
    ) anyerror![]?[]u8 = null,
    load_projected_stored: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        key: []const u8,
    ) anyerror!?[]u8 = null,
    load_many_projected_stored: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        keys: []const []const u8,
    ) anyerror![]?[]u8 = null,
};

pub const ChunkParentResolver = struct {
    ctx: ?*anyopaque,
    load_stored: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        key: []const u8,
    ) anyerror!?[]u8,
};

pub const SearchHitVisibilityEvaluator = struct {
    ctx: ?*anyopaque,
    load_stored: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        key: []const u8,
    ) anyerror!?[]u8,
    is_expired_key: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        key: []const u8,
    ) anyerror!bool,
};

pub const StoredPatternFilterExecutor = struct {
    /// When present, the payload and parent callbacks share a read view
    /// across batches. Visibility and ordinal lookups keep their own context.
    pinned_read_ctx: ?*anyopaque = null,
    worker_stop: ?*const std.atomic.Value(bool) = null,
    ctx: ?*anyopaque,
    load_stored: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        key: []const u8,
    ) anyerror!?[]u8,
    load_many_stored: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        keys: []const []const u8,
    ) anyerror![]?[]u8 = null,
    resolve_doc_set_doc_ids: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        set: *const doc_set.ResolvedDocSet,
        generation: ?u64,
    ) anyerror!?[]const []const u8 = null,
    resolve_doc_ids_to_doc_set: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        doc_ids: []const []const u8,
        generation: ?u64,
    ) anyerror!doc_set.ResolvedDocSet = null,
    // Member/chunk-mode hits are separate full-text/vector documents from
    // their parent row and never carry the parent's own fields in their own
    // stored payload. When set, `filter_query`/`exclusion_query` match member
    // hits against the resolved parent row instead (issue #931).
    resolve_parent_id: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        hit: types.SearchHit,
    ) anyerror![]u8 = null,
    load_parent_stored: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        parent_id: []const u8,
    ) anyerror!?[]u8 = null,
    load_parent_stored_many: @FieldType(ChunkParentResultShaper, "load_parent_stored_many") = null,
};

pub const SearchResultPostprocessor = struct {
    resolve_unit_identities: @FieldType(ChunkParentResultShaper, "resolve_unit_identities") = null,
    /// When present, the payload and parent callbacks share a read view
    /// across batches. Visibility and ordinal lookups keep their own context.
    pinned_read_ctx: ?*anyopaque = null,
    visibility_proven: bool = false,
    worker_stop: ?*const std.atomic.Value(bool) = null,
    ctx: ?*anyopaque,
    filter_visible_many_ctx: ?*anyopaque = null,
    filter_visible_many_controlled: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        hits: []const types.SearchHit,
        stop: *const std.atomic.Value(bool),
    ) anyerror![]bool = null,
    is_visible: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        hit: types.SearchHit,
    ) anyerror!bool,
    filter_visible_many: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        hits: []const types.SearchHit,
    ) anyerror![]bool = null,
    resolve_parent_id: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        hit: types.SearchHit,
    ) anyerror![]u8,
    load_parent_stored: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        parent_id: []const u8,
    ) anyerror!?[]u8,
    load_stored: *const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        key: []const u8,
    ) anyerror!?[]u8,
    /// Resolve derivation identity using the same pinned storage view as the
    /// member payload. External stores need not expose native DB state keys.
    artifact_derivation_digest: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        ref: types.ArtifactRef,
        payload: []const u8,
    ) anyerror!?[32]u8 = null,
    load_many_stored: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        keys: []const []const u8,
    ) anyerror![]?[]u8 = null,
    load_projected_stored: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        key: []const u8,
    ) anyerror!?[]u8 = null,
    load_many_projected_stored: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        keys: []const []const u8,
    ) anyerror![]?[]u8 = null,
    resolve_doc_set_doc_ids: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        set: *const doc_set.ResolvedDocSet,
        generation: ?u64,
    ) anyerror!?[]const []const u8 = null,
    resolve_doc_ids_to_doc_set: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        doc_ids: []const []const u8,
        generation: ?u64,
    ) anyerror!doc_set.ResolvedDocSet = null,
    load_many_parent_stored: ?*const fn (
        ctx: ?*anyopaque,
        alloc: Allocator,
        req: types.SearchRequest,
        parent_ids: []const []const u8,
    ) anyerror![]?[]u8 = null,
};

pub fn externalizeSearchResultArtifactIds(alloc: Allocator, result: *types.SearchResult) !void {
    for (result.hits) |*hit| {
        try externalizeSearchHitIdentity(alloc, hit);
    }
    for (result.graph_results) |*graph_result| {
        for (graph_result.hits) |*hit| {
            try externalizeSearchHitIdentity(alloc, hit);
        }
    }
}

fn resultCoversCompleteCandidateSet(result: types.SearchResult, original_hits_len: usize) bool {
    return result.total_hits_relation == .exact and @as(usize, result.total_hits) == original_hits_len;
}

fn relationForRewrittenLocalTotal(source: types.SearchResult, original_hits_len: usize) types.TotalHitsRelation {
    return if (resultCoversCompleteCandidateSet(source, original_hits_len)) .exact else .gte;
}

fn rewriteLocalTotal(result: *types.SearchResult, source: types.SearchResult, original_hits_len: usize, local_total: usize) void {
    result.total_hits = @intCast(local_total);
    result.total_hits_relation = relationForRewrittenLocalTotal(source, original_hits_len);
}

fn rewriteLocalTotalAfterObservedDrop(result: *types.SearchResult, source: types.SearchResult, original_hits_len: usize, local_total: usize) void {
    if (local_total == original_hits_len) return;
    // Dropping a selected hit may have hidden a candidate beyond this
    // page. The original sorter did not prove the shortened window.
    result.ordered_window_complete = false;
    rewriteLocalTotal(result, source, original_hits_len, local_total);
}

/// Drops hits whose `stored_data` is still `null` after a projected-source
/// hydration pass (issue #929: an orphaned full-text/sparse/dense posting
/// pointing at a stored document row that no longer exists). Callers must
/// only invoke this immediately after a hydration pass that is expected to
/// have populated every hit's `stored_data` when present; any hit still
/// carrying a `null` at that point is treated as a permanently missing
/// stored document rather than a transient/uninitialized state, and is
/// dropped from the result (with `total_hits` adjusted the same way
/// `filterVisibleSearchResult` and the dedupe helpers already do). Returns
/// the number of hits dropped so callers can log it once per query.
pub fn dropSearchHitsWithMissingStoredData(alloc: Allocator, result: *types.SearchResult) !usize {
    var dropped: usize = 0;
    for (result.hits) |hit| {
        if (hit.stored_data == null) dropped += 1;
    }
    if (dropped == 0) return 0;

    const source = result.*;
    const original_hits_len = result.hits.len;
    var kept = try std.ArrayListUnmanaged(types.SearchHit).initCapacity(alloc, original_hits_len - dropped);
    errdefer {
        for (kept.items) |*hit| hit.deinit(alloc);
        kept.deinit(alloc);
    }

    for (result.hits) |*hit| {
        if (hit.stored_data == null) {
            hit.deinit(alloc);
        } else {
            kept.appendAssumeCapacity(hit.*);
        }
    }

    alloc.free(result.hits);
    result.hits = try kept.toOwnedSlice(alloc);
    rewriteLocalTotalAfterObservedDrop(result, source, original_hits_len, result.hits.len);
    return dropped;
}

pub fn dedupeSearchHitsById(alloc: Allocator, result: *types.SearchResult) !void {
    if (allHitsHaveDocOrdinals(result.hits)) return try dedupeSearchHitsByOrdinal(alloc, result);

    return try dedupeSearchHitsByExactId(alloc, result);
}

fn dedupeSearchHitsByExactId(alloc: Allocator, result: *types.SearchResult) !void {
    return dedupeSearchHits(alloc, result, .id);
}

fn dedupeSearchHitsByMemberIdentity(alloc: Allocator, result: *types.SearchResult) !void {
    return dedupeSearchHits(alloc, result, .member);
}

fn dedupeSearchHitsByOrdinal(alloc: Allocator, result: *types.SearchResult) !void {
    return dedupeSearchHits(alloc, result, .ordinal);
}

// Store positions instead of copying identities and payloads. The first hit
// wins. In the common unique case we never replace the result's hit buffer.
fn dedupeSearchHits(alloc: Allocator, result: *types.SearchResult, comptime by: enum { id, member, ordinal }) !void {
    if (result.hits.len < 2) return;
    const Context = struct {
        hits: []const types.SearchHit,

        pub fn hash(self: @This(), i: usize) u64 {
            const hit = &self.hits[i];
            return switch (by) {
                .id => std.hash.Wyhash.hash(0, hit.id),
                .member => member_identity.HitContext.hash(.{}, hit),
                .ordinal => std.hash.Wyhash.hash(0, std.mem.asBytes(&hit.doc_ordinal.?)),
            };
        }
        pub fn eql(self: @This(), i: usize, j: usize) bool {
            const l = &self.hits[i];
            const r = &self.hits[j];
            return switch (by) {
                .id => std.mem.eql(u8, l.id, r.id),
                .member => member_identity.HitContext.eql(.{}, l, r),
                .ordinal => l.doc_ordinal.? == r.doc_ordinal.?,
            };
        }
    };
    const scratch = @import("antfly_platform").allocator.reclaimingScratch(alloc);
    const ctx = Context{ .hits = result.hits };
    var seen = std.HashMapUnmanaged(usize, void, Context, std.hash_map.default_max_load_percentage).empty;
    defer seen.deinit(scratch);
    try seen.ensureTotalCapacityContext(scratch, @intCast(result.hits.len), ctx);
    var keep: ?[]bool = null;
    defer if (keep) |mask| scratch.free(mask);
    for (0..result.hits.len) |i| {
        const gop = try seen.getOrPutContext(scratch, i, ctx);
        if (!gop.found_existing) continue;
        if (keep == null) {
            keep = try scratch.alloc(bool, result.hits.len);
            @memset(keep.?, true);
        }
        keep.?[i] = false;
    }
    if (keep) |mask| {
        const source = result.*;
        try retainSearchHits(result, mask, seen.count());
        rewriteLocalTotal(result, source, source.hits.len, result.hits.len);
    }
}

/// Allocate before moving anything. On failure every hit remains owned by
/// the input, including bodies owned by a separate hydration allocator.
fn retainSearchHits(result: *types.SearchResult, mask: []const bool, count: usize) !void {
    if (count == result.hits.len) return;
    const kept = try result.alloc.alloc(types.SearchHit, count);
    var output: usize = 0;
    for (result.hits, mask) |*hit, keep| {
        if (keep) {
            kept[output] = hit.*;
            output += 1;
        } else result.deinitHit(hit);
    }
    result.alloc.free(result.hits);
    result.hits = kept;
}

pub fn filterVisibleSearchResult(
    alloc: Allocator,
    raw: types.SearchResult,
    evaluator: VisibleHitEvaluator,
) !types.SearchResult {
    var owned = raw;
    errdefer owned.deinit();
    const control: @import("../../../search/query.zig").ExecutionControl = .{ .worker_stop = evaluator.worker_stop };
    try control.check();

    const keep_mask = mask: {
        const ctx = evaluator.filter_many_ctx orelse evaluator.ctx;
        if (evaluator.worker_stop) |stop| {
            if (evaluator.filter_many_controlled) |filter| break :mask try filter(ctx, alloc, owned.hits, stop);
        }
        if (evaluator.filter_many) |filter| break :mask try filter(ctx, alloc, owned.hits);
        const mask = try alloc.alloc(bool, owned.hits.len);
        errdefer alloc.free(mask);
        for (owned.hits, mask, 0..) |hit, *keep, i| {
            if (i % 256 == 0) try control.check();
            keep.* = try evaluator.func(evaluator.ctx, alloc, hit);
        }
        break :mask mask;
    };
    defer alloc.free(keep_mask);
    try control.check();

    if (keep_mask.len != owned.hits.len) return error.InvalidArgument;
    const kept_len = std.mem.count(bool, keep_mask, &.{true});
    try retainSearchHits(&owned, keep_mask, kept_len);
    rewriteLocalTotalAfterObservedDrop(&owned, raw, raw.hits.len, kept_len);
    return owned;
}

test "visible search filtering releases untouched candidate ownership on late error or worker stop" {
    const alloc = std.testing.allocator;
    const Evaluator = struct {
        visited: usize = 0,
        cancel: bool,
        stop: std.atomic.Value(bool) = .init(false),

        fn eval(raw: ?*anyopaque, _: Allocator, _: types.SearchHit) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.visited += 1;
            if (self.visited == 2) {
                if (!self.cancel) return error.TestVisibilityFailed;
                self.stop.store(true, .release);
            }
            return true;
        }
    };

    for ([_]bool{ false, true }) |cancel| {
        var state: Evaluator = .{ .cancel = cancel };
        const hits = try alloc.alloc(types.SearchHit, 300);
        for (hits) |*hit| hit.* = .{ .id = try alloc.dupe(u8, "candidate"), .score = 1 };
        try std.testing.expectError(if (cancel) error.Cancelled else error.TestVisibilityFailed, filterVisibleSearchResult(
            alloc,
            .{ .alloc = alloc, .hits = hits, .total_hits = @intCast(hits.len) },
            .{ .ctx = &state, .func = Evaluator.eval, .worker_stop = &state.stop },
        ));
        try std.testing.expectEqual(@as(usize, if (cancel) 256 else 2), state.visited);
    }
}

pub fn isVisibleSearchHit(
    alloc: Allocator,
    hit: types.SearchHit,
    evaluator: SearchHitVisibilityEvaluator,
) !bool {
    if (resolveChunkParentId(alloc, hit, .{
        .ctx = @constCast(&evaluator),
        .load_stored = loadStoredForVisibleHit,
    })) |parent_id| {
        defer alloc.free(parent_id);
        return !(try evaluator.is_expired_key(evaluator.ctx, alloc, parent_id));
    } else |err| switch (err) {
        error.InvalidChunkArtifact, error.StoredDocMissing => {},
        else => return err,
    }
    return !(try evaluator.is_expired_key(evaluator.ctx, alloc, hit.id));
}

pub fn reshapeChunkBackedResult(
    alloc: Allocator,
    req: types.SearchRequest,
    raw: types.SearchResult,
    shaper: ChunkParentResultShaper,
) !types.SearchResult {
    if (req.return_mode == .member or req.return_mode == .chunk) {
        var direct = raw;
        errdefer direct.deinit();
        if (req.hierarchy_unit_keys.len != 0) try selectUnitDescendants(req, &direct, shaper);
        try hydrateDirectMemberPage(req, &direct, .{
            .ctx = shaper.ctx,
            .worker_stop = shaper.worker_stop,
            .load_stored = shaper.load_stored,
            .load_many_stored = shaper.load_many_stored,
            .artifact_derivation_digest = shaper.artifact_derivation_digest,
        });
        return direct;
    }

    var input = raw;
    defer input.deinit();
    const group_by_unit = req.return_mode == .unit or req.return_mode == .unit_with_chunks;
    const with_children = req.limit != 0 and (req.return_mode == .parent_with_chunks or req.return_mode == .unit_with_chunks);
    const defer_unit = group_by_unit and req.defer_hierarchy_child_hydration;
    const control = @import("../../../search/query.zig").ExecutionControl{
        .cancellation = req.cancellation,
        .deadline_ns = req.execution_deadline_ns,
        .worker_stop = shaper.worker_stop,
    };
    try control.check();
    const scratch = @import("antfly_platform").allocator.reclaimingScratch(alloc);
    var groups: ChunkGroups = .empty;
    defer {
        for (groups.keys(), groups.values()) |key, group| {
            scratch.free(key);
            if (group.fingerprint) |fp| scratch.free(fp);
        }
        groups.deinit(scratch);
    }
    // One backward link per candidate replaces a growing array per parent.
    // A capped group keeps its first N children while later hits still
    // contribute to its best score and revision check.
    const previous = try scratch.alloc(u32, if (with_children) raw.hits.len else 0);
    defer scratch.free(previous);
    const native = if (group_by_unit) shaper.resolve_unit_identities else null;
    // Native marker reads also bind direct groups to one unit revision.
    // Legacy direct groups can be entirely unversioned.
    const check_revisions = defer_unit or native != null;
    const buffer = try scratch.alloc(?ChunkUnitIdentity, if (native != null) @min(raw.hits.len, member_batch_size) else 0);
    defer scratch.free(buffer);
    var start: usize = 0;
    while (start < raw.hits.len) : (start += member_batch_size) {
        try control.check();
        const window = raw.hits[start..@min(start + member_batch_size, raw.hits.len)];
        const identities = buffer[0..@min(buffer.len, window.len)];
        @memset(identities, null);
        defer for (identities) |*slot| if (slot.*) |*identity| identity.deinit(scratch);
        if (native) |resolve| try resolve(shaper.ctx, scratch, window, identities);
        const payloads = if (group_by_unit and native == null)
            try loadMissingUnitChunkPayloads(scratch, window, shaper)
        else
            null;
        defer if (payloads) |values| freeOptionalOwnedBytes(scratch, values);

        for (window, 0..) |hit, local| {
            const index: u32 = @intCast(start + local);
            var identity = if (!group_by_unit)
                ChunkUnitIdentity{ .key = try shaper.resolve_parent_id(shaper.ctx, scratch, hit) }
            else if (native != null) take: {
                const row = identities[local] orelse return error.StoredDocMissing;
                identities[local] = null;
                break :take row;
            } else try resolveHitUnitIdentity(scratch, hit, hit.stored_data orelse payloads.?[local] orelse return error.StoredDocMissing);
            defer identity.deinit(scratch);
            // Intersect the shard's ranked units with the globally selected
            // keys before paging. A second unit of the same source must
            // never displace a selected unit or contribute its revision.
            if (req.hierarchy_unit_keys.len != 0 and !selectedUnit(req.hierarchy_unit_keys, identity.key)) continue;
            if (defer_unit and identity.fingerprint == null) return error.StorageReadTemporarilyUnavailable;
            const entry = try groups.getOrPut(scratch, identity.key);
            const group = entry.value_ptr;
            if (!entry.found_existing) {
                group.* = .{ .best = index };
                identity.key = &.{};
                if (check_revisions) {
                    group.fingerprint = identity.fingerprint;
                    identity.fingerprint = null;
                }
            } else if (check_revisions and !std.mem.eql(u8, group.fingerprint orelse "", identity.fingerprint orelse "")) {
                return error.StorageReadTemporarilyUnavailable;
            }
            if (group.doc_ordinal == null) group.doc_ordinal = hit.doc_ordinal;
            const best = raw.hits[group.best].score;
            if (best == null or (hit.score != null and hit.score.? > best.?)) group.best = index;
            if (!with_children or (!group_by_unit and !hitHasChunkIdentity(hit))) continue;
            if (req.max_chunks_per_parent != 0 and group.count >= req.max_chunks_per_parent) continue;
            previous[index] = group.last;
            group.last = index;
            group.count += 1;
        }
    }

    const parent_count: u32 = @intCast(groups.count());
    const first = @min(parent_count, req.offset);
    const end = @min(parent_count, first +| req.limit);
    if (first == end) return .{
        .alloc = alloc,
        .hits = &.{},
        .total_hits = parent_count,
        .total_hits_relation = relationForRewrittenLocalTotal(raw, raw.hits.len),
    };
    const order = try groupedPageOrder(scratch, &groups, raw.hits, first, end);
    defer scratch.free(order);
    var parents = try std.ArrayListUnmanaged(types.SearchHit).initCapacity(alloc, end - first);
    errdefer {
        for (parents.items) |*hit| hit.deinit(alloc);
        parents.deinit(alloc);
    }
    const move_children = raw.alloc.ptr == alloc.ptr and raw.alloc.vtable == alloc.vtable and raw.stored_data_allocator == null;
    for (order[first..end]) |slot| {
        try control.check();
        const group = groups.values()[slot];
        const best = &raw.hits[group.best];
        const key = groups.keys()[slot];
        parents.appendAssumeCapacity(.{
            .id = try alloc.dupe(u8, key),
            .doc_ordinal = group.doc_ordinal,
            .score = best.score,
            .distance = best.distance,
        });
        const parent = &parents.items[parents.items.len - 1];
        parent.artifact_ref = if (group_by_unit)
            try artifact_ids.decodeArtifactRefAlloc(alloc, key)
        else if (best.artifact_ref) |ref| try ref.clone(alloc) else null;
        if (defer_unit) parent.stored_data = try groupedUnitRevisionEnvelopeAlloc(alloc, group.fingerprint.?);
        if (group.count != 0) parent.chunk_hits = try group.takeChildren(alloc, input.hits, previous, move_children, control);
    }

    if (parents.items.len > 0) {
        if (group_by_unit) {
            if (!req.defer_hierarchy_child_hydration) {
                const shared = req.include_stored and req.hierarchy_include_unit and sameUnitProjection(&req);
                if (req.include_stored) {
                    try loadGroupedUnitProjection(alloc, req, parents.items, shaper, control, if (shared) .both else .hit);
                }
                if (req.hierarchy_include_unit and !shared) {
                    const projection = hierarchyAncestorProjectionRequest(req, req.hierarchy_unit_fields, req.hierarchy_unit_include_all_fields);
                    try loadGroupedUnitProjection(alloc, projection, parents.items, shaper, control, .ancestor);
                }
                if (req.hierarchy_include_source) try loadGroupedSourceAncestors(alloc, req, parents.items, shaper, control);
                try control.check();
            }
        } else if (req.include_stored) {
            try loadParentStoredForGroupedHits(alloc, req, &parents, shaper);
        }
    }
    return .{
        .alloc = alloc,
        .hits = try parents.toOwnedSlice(alloc),
        .total_hits = parent_count,
        .total_hits_relation = relationForRewrittenLocalTotal(raw, raw.hits.len),
    };
}

const ChunkGroups = std.StringArrayHashMapUnmanaged(ChunkGroup);

const ChunkGroup = struct {
    best: u32,
    doc_ordinal: ?u32 = null,
    fingerprint: ?[]u8 = null,
    last: u32 = 0,
    count: u32 = 0,

    fn takeChildren(self: @This(), alloc: Allocator, hits: []types.SearchHit, previous: []const u32, move: bool, control: @import("../../../search/query.zig").ExecutionControl) ![]types.ChunkHit {
        const children = try alloc.alloc(types.ChunkHit, self.count);
        var remaining: usize = children.len;
        errdefer {
            for (children[remaining..]) |*child| child.deinit(alloc);
            alloc.free(children);
        }
        var index = self.last;
        while (remaining != 0) {
            if (remaining % 256 == 0) try control.check();
            const hit = &hits[index];
            const child: types.ChunkHit = .{
                .id = hit.id,
                .score = hit.score,
                .distance = hit.distance,
                .stored_data = hit.stored_data,
                .ancestor_source_data = hit.ancestor_source_data,
                .ancestor_unit_data = hit.ancestor_unit_data,
                .unit_metadata_json = hit.unit_metadata_json,
                .projected_ancestors = hit.projected_ancestors,
                .artifact_ref = hit.artifact_ref,
                .highlights = hit.highlights,
            };
            children[remaining - 1] = if (move) child else try child.clone(alloc);
            if (move) {
                hit.id = &.{};
                hit.stored_data = null;
                hit.ancestor_source_data = null;
                hit.ancestor_unit_data = null;
                hit.unit_metadata_json = "";
                hit.projected_ancestors = .{};
                hit.artifact_ref = null;
                hit.highlights = &.{};
            }
            remaining -= 1;
            index = previous[index];
        }
        return children;
    }
};

/// Preserve encounter order between unequal scores. Only tie runs that
/// intersect the page need to be ordered by ID. Sort compact positions
/// instead of repeatedly moving hydrated parents and their children.
fn groupedPageOrder(alloc: Allocator, groups: *const ChunkGroups, hits: []const types.SearchHit, first: u32, end: u32) ![]u32 {
    const order = try alloc.alloc(u32, groups.count());
    var start: usize = 0;
    while (start < end) {
        var stop = start + 1;
        const score = hits[groups.values()[start].best].score;
        while (stop < groups.count() and searchHitScoresEqual(score, hits[groups.values()[stop].best].score)) stop += 1;
        if (stop > first) {
            for (order[start..stop], start..) |*slot, i| slot.* = @intCast(i);
            if (stop - start > 1) std.mem.sortUnstable(u32, order[start..stop], groups.keys(), struct {
                fn less(keys: []const []const u8, l: u32, r: u32) bool {
                    return std.mem.order(u8, keys[l], keys[r]) == .lt;
                }
            }.less);
        }
        start = stop;
    }
    return order;
}

pub const ChunkUnitIdentity = struct {
    key: []u8,
    fingerprint: ?[]u8 = null,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.key);
        if (self.fingerprint) |fingerprint| alloc.free(fingerprint);
        self.* = undefined;
    }
};

/// Only decode the requested markers. Logical unit keys contain escaped
/// separators, so they cannot be compared as raw JSON. The caller's
/// scratch outlives every borrowed string. Arrays of bytes are not strings.
pub fn chunkMarkers(
    scratch: Allocator,
    payload: []const u8,
    comptime names: []const []const u8,
    comptime non_string: enum { reject, ignore },
) ![names.len]?[]const u8 {
    var fields: [names.len]?[]const u8 = undefined;
    @import("antfly-json").objectFields(@import("antfly_platform").allocator.reclaimingScratch(scratch), payload, names, &fields) catch |err| switch (err) {
        error.UnexpectedToken => return error.InvalidChunkArtifact,
        else => return err,
    };
    for (&fields) |*field| {
        const raw = field.* orelse continue;
        if (raw.len == 0 or raw[0] != '"') {
            if (non_string == .reject) return error.InvalidChunkArtifact;
            field.* = null;
            continue;
        }
        field.* = try std.json.parseFromSliceLeaky([]const u8, scratch, raw, .{ .allocate = .alloc_if_needed });
    }
    return fields;
}

pub fn resolveHitUnitIdentity(
    alloc: Allocator,
    hit: types.SearchHit,
    stored: []const u8,
) !ChunkUnitIdentity {
    var buf: [4096]u8 align(@alignOf(std.c.max_align_t)) = undefined;
    var stack: std.heap.BufferFirstAllocator = .init(&buf, @import("antfly_platform").allocator.reclaimingScratch(alloc));
    var arena = std.heap.ArenaAllocator.init(stack.allocator());
    defer arena.deinit();
    const markers = try chunkMarkers(arena.allocator(), stored, &.{ "_parent_unit_key", hierarchy_navigation.unit_fingerprint_field }, .reject);
    const fingerprint = markers[1];
    if (fingerprint) |value| if (value.len == 0) return error.InvalidChunkArtifact;

    const unit_key = if (markers[0]) |key| blk: {
        if (!internal_keys.isDocumentUnitArtifactRecordKey(key)) return error.InvalidChunkArtifact;
        break :blk try alloc.dupe(u8, key);
    } else if (hit.artifact_ref) |artifact_ref| blk: {
        if (artifact_ref.kind == .asset) {
            const unit_id = artifact_ref.unit_id orelse return error.UnsupportedHierarchyGrouping;
            break :blk try internal_keys.documentUnitArtifactKeyAlloc(
                alloc,
                artifact_ref.document_id,
                artifact_ref.name,
                unit_id,
            );
        }
        if (artifact_ref.source) |source| {
            if (source.kind == .asset) {
                const unit_id = source.unit_id orelse return error.UnsupportedHierarchyGrouping;
                break :blk try internal_keys.documentUnitArtifactKeyAlloc(
                    alloc,
                    artifact_ref.document_id,
                    source.name,
                    unit_id,
                );
            }
        }
        return error.UnsupportedHierarchyGrouping;
    } else return error.UnsupportedHierarchyGrouping;

    errdefer alloc.free(unit_key);
    return .{
        .key = unit_key,
        .fingerprint = if (fingerprint) |value| try alloc.dupe(u8, value) else null,
    };
}

test "unit identity resolves direct document extraction unit artifacts" {
    const alloc = std.testing.allocator;
    const hit = types.SearchHit{
        .id = @constCast("opaque"),
        .artifact_ref = .{
            .document_id = @constCast("doc:a"),
            .name = @constCast("document_units_v1"),
            .kind = .asset,
            .unit_id = @constCast("page:000001"),
        },
    };
    var identity = try resolveHitUnitIdentity(
        alloc,
        hit,
        "{\"_artifact_unit_fingerprint\":\"fingerprint-v1\"}",
    );
    defer identity.deinit(alloc);

    const expected = try internal_keys.documentUnitArtifactKeyAlloc(
        alloc,
        "doc:a",
        "document_units_v1",
        "page:000001",
    );
    defer alloc.free(expected);
    try std.testing.expectEqualStrings(expected, identity.key);
    try std.testing.expectEqualStrings("fingerprint-v1", identity.fingerprint.?);
}

test "unit identity fails closed for ordinary chunks" {
    const hit = types.SearchHit{
        .id = @constCast("opaque"),
        .artifact_ref = .{
            .document_id = @constCast("doc:a"),
            .name = @constCast("body_chunks_v1"),
            .kind = .chunk,
            .chunk_id = 0,
        },
    };
    try std.testing.expectError(
        error.UnsupportedHierarchyGrouping,
        resolveHitUnitIdentity(std.testing.allocator, hit, "{\"_parent_doc_key\":\"doc:a\"}"),
    );
}

fn groupedUnitRevisionEnvelopeAlloc(alloc: Allocator, fingerprint: []const u8) ![]u8 {
    if (fingerprint.len == 0) return error.StorageReadTemporarilyUnavailable;
    return try std.json.Stringify.valueAlloc(alloc, .{
        ._hierarchy_unit_revision_token = fingerprint,
    }, .{});
}

pub fn groupedUnitRevisionEnvelopeFingerprint(alloc: Allocator, stored: []const u8) ![]u8 {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, stored, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.StorageReadTemporarilyUnavailable;
    const value = parsed.value.object.get(hierarchy_navigation.grouped_unit_revision_envelope_field) orelse
        return error.StorageReadTemporarilyUnavailable;
    if (value != .string or value.string.len == 0) return error.StorageReadTemporarilyUnavailable;
    return try alloc.dupe(u8, value.string);
}

/// Skip the text, dense vectors and provenance when only membership
/// matters. The private key identifies the document, producer and unit.
pub fn chunkBelongsToUnit(alloc: Allocator, unit: []const u8, payload: []const u8) !bool {
    const UnitKey = struct {
        bytes: []const u8,

        // []const u8 alone would also accept a JSON array of integers.
        pub fn jsonParse(a: Allocator, scanner: anytype, options: std.json.ParseOptions) !@This() {
            if (try scanner.peekNextTokenType() != .string) return error.UnexpectedToken;
            return .{ .bytes = try std.json.innerParse([]const u8, a, scanner, options) };
        }
    };
    var buf: [512]u8 align(@alignOf(std.c.max_align_t)) = undefined;
    var stack: std.heap.BufferFirstAllocator = .init(&buf, alloc);
    var arena = std.heap.ArenaAllocator.init(stack.allocator());
    defer arena.deinit();
    const marker = record_reader.parseFromSliceLeaky(struct { _parent_unit_key: UnitKey }, arena.allocator(), payload, .{
        .ignore_unknown_fields = true,
        .allocate = .alloc_if_needed,
    }) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.MissingField => return error.UnsupportedHierarchyGrouping,
        else => return error.InvalidChunkArtifact,
    };
    const key = marker._parent_unit_key.bytes;
    if (!internal_keys.isDocumentUnitArtifactRecordKey(key)) return error.InvalidChunkArtifact;
    return std.mem.eql(u8, key, unit);
}

fn selectedUnit(keys: []const []const u8, key: []const u8) bool {
    return std.sort.binarySearch([]const u8, keys, key, struct {
        fn compare(needle: []const u8, candidate: []const u8) std.math.Order {
            return std.mem.order(u8, needle, candidate);
        }
    }.compare) != null;
}

/// Expand one unit in score order. The public filter has already checked
/// the source. Member keys carry the unit ID, but only the stored chunk
/// names the extraction producer. Reject other pages without loading them
/// and check the remaining identities in bounded batches before paging.
fn selectUnitDescendants(req: types.SearchRequest, result: *types.SearchResult, shaper: ChunkParentResultShaper) !void {
    if (req.hierarchy_unit_keys.len != 1 or req.hierarchy_group_level != .unit) return error.InvalidQueryRequest;
    const scratch = @import("antfly_platform").allocator.reclaimingScratch(result.alloc);
    const unit_key = req.hierarchy_unit_keys[0];
    var selected = (try artifact_ids.decodeArtifactRefAlloc(scratch, unit_key)) orelse return error.InvalidChunkArtifact;
    defer selected.deinit(scratch);
    const unit = selected.unit_id orelse return error.InvalidChunkArtifact;
    const control: @import("../../../search/query.zig").ExecutionControl = .{
        .cancellation = req.cancellation,
        .deadline_ns = req.execution_deadline_ns,
        .worker_stop = shaper.worker_stop,
    };
    try control.check();
    const mask = try scratch.alloc(bool, result.hits.len);
    defer scratch.free(mask);
    @memset(mask, false);
    const loader = DirectMemberLoader{ .ctx = shaper.ctx, .load_stored = shaper.load_stored, .load_many_stored = shaper.load_many_stored };
    var count: usize = 0;
    var start: usize = 0;
    while (start < result.hits.len) : (start += member_batch_size) {
        try control.check();
        const window = result.hits[start..@min(start + member_batch_size, result.hits.len)];
        var keys: [member_batch_size][]const u8 = undefined;
        var positions: [member_batch_size]u8 = undefined;
        var pending: usize = 0;
        defer for (keys[0..pending]) |key| scratch.free(key);
        for (window, 0..) |hit, i| {
            if (hit.artifact_ref) |ref| {
                const id = ref.unit_id orelse if (ref.source) |source| source.unit_id else null;
                if (id) |value| if (!std.mem.eql(u8, unit, value)) continue;
                if (!std.mem.eql(u8, selected.document_id, ref.document_id)) continue;
            }
            const key = try chunkStorageKeyForHitAlloc(scratch, hit) orelse continue;
            if (internal_keys.isDocumentUnitArtifactRecordKey(key)) {
                defer scratch.free(key);
                if (std.mem.eql(u8, unit_key, key)) {
                    mask[start + i] = true;
                    count += 1;
                }
                continue;
            }
            keys[pending] = key;
            positions[pending] = @intCast(i);
            pending += 1;
        }
        if (pending == 0) continue;
        if (loader.load_many_stored == null and loader.load_stored == null) return error.StoredDocMissing;
        const payloads = try loader.read(scratch, keys[0..pending]);
        defer freeOptionalOwnedBytes(scratch, payloads);
        for (positions[0..pending], payloads) |pos, payload| {
            var identity = try resolveHitUnitIdentity(scratch, window[pos], payload orelse return error.StoredDocMissing);
            defer identity.deinit(scratch);
            if (!std.mem.eql(u8, unit_key, identity.key)) continue;
            mask[start + pos] = true;
            count += 1;
        }
    }
    try control.check();
    const original = result.*;
    try retainSearchHits(result, mask, count);
    rewriteLocalTotal(result, original, original.hits.len, count);
}

fn loadMissingUnitChunkPayloads(
    alloc: Allocator,
    hits: []const types.SearchHit,
    shaper: ChunkParentResultShaper,
) ![]?[]u8 {
    const loaded = try alloc.alloc(?[]u8, hits.len);
    errdefer freeOptionalOwnedBytes(alloc, loaded);
    @memset(loaded, null);

    var missing_keys = std.ArrayListUnmanaged([]const u8).empty;
    defer missing_keys.deinit(alloc);
    for (hits) |hit| {
        if (hit.stored_data == null) try missing_keys.append(alloc, hit.id);
    }
    if (missing_keys.items.len == 0) return loaded;

    if (shaper.load_many_stored) |load_many| {
        var many = try load_many(shaper.ctx, alloc, missing_keys.items);
        defer {
            for (many) |value| if (value) |bytes| alloc.free(bytes);
            if (many.len > 0) alloc.free(many);
        }
        if (many.len != missing_keys.items.len) return error.InvalidChunkArtifact;
        var missing_index: usize = 0;
        for (hits, 0..) |hit, hit_index| {
            if (hit.stored_data != null) continue;
            loaded[hit_index] = many[missing_index] orelse return error.StoredDocMissing;
            many[missing_index] = null;
            missing_index += 1;
        }
        return loaded;
    }

    const load_one = shaper.load_stored orelse return error.StoredDocMissing;
    for (hits, 0..) |hit, i| {
        if (hit.stored_data != null) continue;
        loaded[i] = (try load_one(shaper.ctx, alloc, hit.id)) orelse return error.StoredDocMissing;
    }
    return loaded;
}

const GroupedUnitTarget = enum { hit, ancestor, both };

fn sameUnitProjection(req: *const types.SearchRequest) bool {
    if (req.defer_stored_projection or req.include_all_fields != req.hierarchy_unit_include_all_fields or
        req.fields.len != req.hierarchy_unit_fields.len) return false;
    for (req.fields, req.hierarchy_unit_fields) |field, ancestor| {
        if (!std.mem.eql(u8, field, ancestor)) return false;
    }
    return true;
}

fn loadGroupedUnitProjection(
    alloc: Allocator,
    req: types.SearchRequest,
    units: []types.SearchHit,
    shaper: ChunkParentResultShaper,
    control: @import("../../../search/query.zig").ExecutionControl,
    target: GroupedUnitTarget,
) !void {
    const many = shaper.load_many_projected_stored != null or shaper.load_many_stored != null;
    const projected = if (many) shaper.load_many_projected_stored != null else shaper.load_projected_stored != null;
    if (!many and !projected and shaper.load_stored == null) return;

    // Sanitizing a unit always emits new bytes. The read buffers must be
    // reclaimable between windows, even if the hit lives in an arena.
    const scratch = @import("antfly_platform").allocator.reclaimingScratch(alloc);
    const batch: usize = if (many) member_batch_size else 1;
    var start: usize = 0;
    while (start < units.len) : (start += batch) {
        try control.check();
        const window = units[start..@min(start + batch, units.len)];
        var keys: [member_batch_size][]const u8 = undefined;
        for (window, 0..) |hit, i| keys[i] = hit.id;
        var single: [1]?[]u8 = undefined;
        const rows = if (shaper.load_many_projected_stored) |load_many|
            try load_many(shaper.ctx, scratch, req, keys[0..window.len])
        else if (shaper.load_many_stored) |load_many|
            try load_many(shaper.ctx, scratch, keys[0..window.len])
        else blk: {
            single[0] = if (shaper.load_projected_stored) |load_one|
                try load_one(shaper.ctx, scratch, req, keys[0])
            else
                try shaper.load_stored.?(shaper.ctx, scratch, keys[0]);
            break :blk single[0..];
        };
        defer {
            for (rows) |row| if (row) |value| scratch.free(value);
            if (many) scratch.free(rows);
        }
        if (rows.len != window.len) return error.InvalidChunkArtifact;
        try control.check();
        for (window, rows) |*hit, row| {
            const stored = row orelse return error.StoredDocMissing;
            const clean = try hierarchy_navigation.stripUnitFingerprintWithOptions(alloc, stored, .{ .parse_numbers = !req.preserve_json_numbers });
            if (target != .ancestor) hit.stored_data = clean;
            if (target != .hit) {
                hit.ancestor_unit_data = if (target == .both) try alloc.dupe(u8, clean) else clean;
                hit.projected_ancestors.unit = projected;
            }
        }
    }
}

fn hierarchyAncestorProjectionRequest(
    req: types.SearchRequest,
    fields: []const []const u8,
    include_all_fields: bool,
) types.SearchRequest {
    var projection = req;
    projection.fields = fields;
    projection.include_all_fields = include_all_fields;
    projection.include_stored = true;
    projection.defer_stored_projection = false;
    return projection;
}

fn loadGroupedSourceAncestors(
    alloc: Allocator,
    req: types.SearchRequest,
    units: []types.SearchHit,
    shaper: ChunkParentResultShaper,
    control: @import("../../../search/query.zig").ExecutionControl,
) !void {
    const projection = hierarchyAncestorProjectionRequest(
        req,
        req.hierarchy_source_fields,
        req.hierarchy_source_include_all_fields,
    );
    // Deduplicate across the full page. Keep only a link per unit and
    // borrow source IDs from the hits while reading bounded batches.
    const scratch = @import("antfly_platform").allocator.reclaimingScratch(alloc);
    var groups: std.StringArrayHashMapUnmanaged(struct { first: u32, last: u32 }) = .empty;
    defer groups.deinit(scratch);
    const next = try scratch.alloc(u32, units.len);
    defer scratch.free(next);
    for (units, 0..) |hit, i| {
        if (i % member_batch_size == 0) try control.check();
        const key = (hit.artifact_ref orelse return error.InvalidChunkArtifact).document_id;
        const pos: u32 = @intCast(i);
        const entry = try groups.getOrPut(scratch, key);
        if (entry.found_existing) {
            next[entry.value_ptr.last] = pos;
            entry.value_ptr.last = pos;
        } else entry.value_ptr.* = .{ .first = pos, .last = pos };
    }

    const batch: usize = if (shaper.load_parent_stored_many != null) member_batch_size else 1;
    var start: usize = 0;
    var visited: usize = 0;
    while (start < groups.count()) : (start += batch) {
        try control.check();
        const end = @min(start + batch, groups.count());
        const keys = groups.keys()[start..end];
        var single: [1]?[]u8 = undefined;
        const rows = if (shaper.load_parent_stored_many) |load_many|
            try load_many(shaper.ctx, scratch, projection, keys)
        else blk: {
            single[0] = try shaper.load_parent_stored(shaper.ctx, scratch, projection, keys[0]);
            break :blk single[0..];
        };
        defer {
            for (rows) |row| if (row) |value| scratch.free(value);
            if (shaper.load_parent_stored_many != null) scratch.free(rows);
        }
        if (rows.len != keys.len) return error.InvalidChunkArtifact;
        try control.check();
        for (groups.values()[start..end], rows) |group, *row| {
            const stored = row.* orelse continue;
            const value = try retainLoadedBody(scratch, alloc, row, stored);
            units[group.first].ancestor_source_data = value;
            units[group.first].projected_ancestors.source = true;
            var pos = group.first;
            while (pos != group.last) {
                pos = next[pos];
                visited += 1;
                if (visited % member_batch_size == 0) try control.check();
                units[pos].ancestor_source_data = try alloc.dupe(u8, value);
                units[pos].projected_ancestors.source = true;
            }
        }
    }
}

const ChunkAncestorInfo = struct {
    parent_doc_key: []u8,
    unit_key: ?[]u8 = null,

    pub fn deinit(self: *ChunkAncestorInfo, alloc: Allocator) void {
        alloc.free(self.parent_doc_key);
        if (self.unit_key) |key| alloc.free(key);
        self.* = undefined;
    }
};

fn chunkStorageKeyForArtifactRefAlloc(alloc: Allocator, artifact_ref: types.ArtifactRef) !?[]u8 {
    if (artifact_ref.kind == .chunk or artifact_ref.kind == .asset) return try artifact_ids.internalKeyForArtifactRefAlloc(alloc, artifact_ref);
    if (artifact_ref.kind != .embedding) return null;
    const source = artifact_ref.source orelse return null;
    if (source.kind != .chunk and !(source.kind == .asset and source.unit_id != null)) return null;
    const chunk_ref = types.ArtifactRef{
        .document_id = artifact_ref.document_id,
        .name = source.name,
        .kind = source.kind,
        .chunk_id = source.chunk_id,
        .window_index = source.window_index,
        .unit_id = source.unit_id,
    };
    return try artifact_ids.internalKeyForArtifactRefAlloc(alloc, chunk_ref);
}

// An untyped hit id can be an ordinary document even if it spells a
// valid public artifact id. Only physical keys carry structural provenance.
fn chunkStorageKeyForHitAlloc(alloc: Allocator, hit: anytype) !?[]u8 {
    if (hit.artifact_ref) |ref| return chunkStorageKeyForArtifactRefAlloc(alloc, ref);
    const base = internal_keys.derivedEmbeddingBaseKey(hit.id) orelse hit.id;
    if (internal_keys.isChunkArtifactRecordKey(base) or
        internal_keys.isDocumentUnitArtifactRecordKey(base) or
        (base.len == hit.id.len and internal_keys.isAssetArtifactKey(base))) return try alloc.dupe(u8, base);
    return null;
}

fn hitHasChunkIdentity(hit: types.SearchHit) bool {
    if (hit.artifact_ref) |ref| {
        if (ref.kind == .chunk) return true;
        return ref.kind == .embedding and ref.source != null and ref.source.?.kind == .chunk;
    }
    return internal_keys.isChunkArtifactRecordKey(internal_keys.derivedEmbeddingBaseKey(hit.id) orelse hit.id);
}

/// The result owns hit bodies. Work buffers and producer state only live
/// through this page, including when the caller retains an output arena.
pub const DirectMemberLoader = struct {
    ctx: ?*anyopaque,
    /// Mixed native vector indexes also return whole-document embeddings.
    /// Fingerprint their unprojected source in the same bounded batch.
    load_primary_embeddings: bool = false,
    /// Named traversal reports content and producer revisions even on ID-only pages.
    require_revisions: bool = false,
    /// Project from the same complete body used for the revision and
    /// ancestry. The returned bytes belong to the supplied output allocator.
    project: ?*const fn (?*anyopaque, Allocator, types.SearchRequest, []const u8, []const u8) anyerror![]u8 = null,
    worker_stop: ?*const std.atomic.Value(bool) = null,
    load_stored: @FieldType(ChunkParentResultShaper, "load_stored"),
    load_many_stored: @FieldType(ChunkParentResultShaper, "load_many_stored"),
    artifact_derivation_digest: @FieldType(ChunkParentResultShaper, "artifact_derivation_digest") = null,
    load_state_digests: ?*const fn (?*anyopaque, Allocator, []const MemberProducer, []?[32]u8) anyerror!void = null,

    fn read(self: @This(), alloc: Allocator, keys: []const []const u8) ![]?[]u8 {
        if (self.load_many_stored) |load| {
            const values = try load(self.ctx, alloc, keys);
            errdefer freeOptionalOwnedBytes(alloc, values);
            if (values.len != keys.len) return error.InvalidChunkArtifact;
            return values;
        }
        const values = try alloc.alloc(?[]u8, keys.len);
        @memset(values, null);
        errdefer freeOptionalOwnedBytes(alloc, values);
        for (keys, values) |key, *value| value.* = try self.load_stored.?(self.ctx, alloc, key);
        return values;
    }
};

pub const member_batch_size = 256;

/// Borrow immutable IDs from the result. A page with many siblings
/// encodes the state key once, regardless of how many batches it spans.
pub const MemberProducer = struct {
    document_id: []const u8,
    name: []const u8,

    fn fromRef(ref: *const types.ArtifactRef) MemberProducer {
        // Embeddings report the revision of the member they represent.
        const name = if (ref.kind == .chunk and ref.source != null and ref.source.?.kind == .asset)
            ref.source.?.name
        else if (ref.kind == .embedding and ref.source != null and (ref.source.?.kind == .chunk or (ref.source.?.kind == .asset and ref.source.?.unit_id != null)))
            ref.source.?.name
        else
            ref.name;
        return .{ .document_id = ref.document_id, .name = name };
    }

    pub fn stateKey(self: MemberProducer, alloc: Allocator) ![]u8 {
        return internal_keys.assetStateKeyAlloc(alloc, self.document_id, self.name);
    }

    const Context = struct {
        pub fn hash(_: @This(), p: MemberProducer) u32 {
            return @truncate(std.hash.Wyhash.hash(std.hash.Wyhash.hash(0, p.document_id), p.name));
        }
        pub fn eql(_: @This(), x: MemberProducer, y: MemberProducer, _: usize) bool {
            return std.mem.eql(u8, x.document_id, y.document_id) and std.mem.eql(u8, x.name, y.name);
        }
    };
};

const ProducerDigests = std.ArrayHashMapUnmanaged(MemberProducer, ?[32]u8, MemberProducer.Context, true);

/// The caller retains ownership on success and failure. The same digest
/// cache covers every batch, even for thousands of chunks of one source.
pub fn hydrateDirectMemberPage(req: types.SearchRequest, result: *types.SearchResult, loader: DirectMemberLoader) !void {
    return hydrateMemberRows(req, result.alloc, result.stored_data_allocator orelse result.alloc, result.hits, loader);
}

/// Borrow matches across groups in rank order. Each selected child retains
/// ownership of its fields, including on a failed read or projection.
pub fn hydrateGroupedMemberBatch(req: types.SearchRequest, alloc: Allocator, hits: []const *types.ChunkHit, loader: DirectMemberLoader) !void {
    std.debug.assert(hits.len <= member_batch_size);
    try hydrateMemberRows(req, alloc, alloc, hits, loader);
}

fn memberAt(hits: anytype, index: usize) if (@TypeOf(hits) == []types.SearchHit) *types.SearchHit else *types.ChunkHit {
    return if (@TypeOf(hits) == []types.SearchHit) &hits[index] else hits[index];
}

fn hydrateMemberRows(req: types.SearchRequest, alloc: Allocator, stored_alloc: Allocator, hits: anytype, loader: DirectMemberLoader) !void {
    if (!loader.require_revisions and !req.include_stored and !req.hierarchy_include_source and !req.hierarchy_include_unit) return;
    if (hits.len == 0 or (loader.load_stored == null and loader.load_many_stored == null)) return;
    const control = @import("../../../search/query.zig").ExecutionControl{
        .cancellation = req.cancellation,
        .deadline_ns = req.execution_deadline_ns,
        .worker_stop = loader.worker_stop,
    };
    const scratch = @import("antfly_platform").allocator.reclaimingScratch(alloc);
    const project = if (req.include_stored and !req.defer_stored_projection and @import("projection.zig").shouldProjectSearchStored(req))
        loader.project
    else
        null;
    var states: ProducerDigests = .empty;
    defer states.deinit(scratch);
    const source_projection = if (req.hierarchy_include_source and !req.hierarchy_source_include_all_fields and loader.project != null)
        hierarchyAncestorProjectionRequest(req, req.hierarchy_source_fields, false)
    else
        null;
    // Project the unit's own public fields without resolving synthetic
    // document fields or compacting arrays a second time in the response
    // encoder. Reuse the plan across windows.
    var unit_projection = if (req.hierarchy_include_unit and !req.hierarchy_unit_include_all_fields)
        try PublicPlan.init(scratch, .{
            .fields = req.hierarchy_unit_fields,
            .include_all_fields = false,
            .preserve_json_numbers = req.preserve_json_numbers,
            .output_exact = true,
        })
    else
        null;
    defer if (unit_projection) |*plan| plan.deinit();
    const unit_plan = if (unit_projection) |*plan| plan else null;

    var first: usize = 0;
    while (first < hits.len) : (first += member_batch_size) {
        try control.check();
        const window = hits[first..@min(hits.len, first + member_batch_size)];
        // Typed embeddings can share both a source and its public ID.
        // Borrow a whole-document source key, own physical member keys.
        var keys: [member_batch_size][]const u8 = undefined;
        var positions: [member_batch_size]u8 = undefined;
        var rows: [member_batch_size]u8 = undefined;
        var unique: usize = 0;
        var count: usize = 0;
        var keep_all = req.include_stored and project == null;
        var repeated: usize = 0;
        var primaries: PrimaryMembers = .empty;
        defer primaries.deinit(scratch);
        var primary_rows = std.StaticBitSet(member_batch_size).empty;
        defer for (keys[0..unique], 0..) |key, i| {
            if (!primary_rows.isSet(i)) scratch.free(key);
        };
        for (0..window.len) |i| {
            const hit = memberAt(window, i);
            const key = try chunkStorageKeyForHitAlloc(scratch, hit.*) orelse blk: {
                // A whole-document embedding is its own source. Its
                // ancestor can request fields omitted from the hit, even
                // when the hit itself is identity-only.
                if (loader.load_primary_embeddings and (req.include_stored or req.hierarchy_include_source)) {
                    if (hit.artifact_ref) |ref| if (ref.kind == .embedding) {
                        const entry = try primaries.getOrPut(scratch, ref.document_id);
                        if (entry.found_existing) {
                            if (hit.stored_data != null) keep_all = false;
                            if (entry.value_ptr.shared_index == null) {
                                entry.value_ptr.shared_index = @intCast(repeated);
                                repeated += 1;
                            }
                            entry.value_ptr.last = @intCast(i);
                            rows[count] = entry.value_ptr.row;
                            positions[count] = @intCast(i);
                            count += 1;
                            continue;
                        }
                        entry.value_ptr.* = .{ .row = @intCast(unique), .last = @intCast(i) };
                        primary_rows.set(unique);
                        break :blk ref.document_id;
                    };
                }
                if (hit.stored_data) |payload| try hydrateArtifactRevision(alloc, scratch, hit, payload, loader, &states, null);
                continue;
            };
            if (hit.stored_data != null) keep_all = false;
            keys[unique] = key;
            rows[count] = @intCast(unique);
            unique += 1;
            positions[count] = @intCast(i);
            count += 1;
        }
        if (count == 0) continue;

        const shared = try scratch.alloc(SharedPrimary, repeated);
        defer scratch.free(shared);
        @memset(shared, .{});
        const ancestors = req.hierarchy_include_source or req.hierarchy_include_unit;
        const infos = try scratch.alloc(?ChunkAncestorInfo, if (ancestors) count else 0);
        @memset(infos, null);
        defer {
            for (infos) |*maybe| if (maybe.*) |*info| info.deinit(scratch);
            scratch.free(infos);
        }
        // Load a page of missing bodies directly into their final owner.
        // Projected and ancestor-only pages discard full chunks, so their
        // windows must be reclaimable even when the result uses an arena.
        const body_alloc = if (keep_all) stored_alloc else scratch;
        const payloads = try loader.read(body_alloc, keys[0..unique]);
        defer freeOptionalOwnedBytes(body_alloc, payloads);
        try control.check();
        if (loader.load_state_digests) |load| {
            // Insertion order keeps all new producers contiguous. A
            // missing state is a cached result too.
            const start = states.count();
            for (positions[0..count], rows[0..count]) |pos, row| {
                const hit = memberAt(window, pos);
                if (payloads[row] == null and hit.stored_data == null) continue;
                if (hit.artifact_ref) |*ref| _ = try states.getOrPutValue(scratch, MemberProducer.fromRef(ref), null);
            }
            if (start < states.count()) {
                try load(loader.ctx, scratch, states.keys()[start..], states.values()[start..]);
                try control.check();
            }
        }
        for (positions[0..count], rows[0..count], 0..) |pos, row, i| {
            const hit = memberAt(window, pos);
            const key = keys[row];
            const primary = if (primary_rows.isSet(row)) primaries.get(key).? else null;
            const full = payloads[row];
            const common = if (primary != null and primary.?.shared_index != null and full != null)
                &shared[primary.?.shared_index.?]
            else
                null;
            // A later producer still needs these bytes to hash its own
            // revision. Only the last producer can take the allocation.
            const stored = if (primary == null or primary.?.last == pos) &payloads[row] else null;
            if (req.include_stored and hit.stored_data == null) {
                if (full) |bytes| {
                    hit.stored_data = if (project != null)
                        try SharedPrimary.project(common, .stored, loader, stored_alloc, req, key, bytes)
                    else
                        try retainLoadedBody(body_alloc, stored_alloc, stored, bytes);
                    if (comptime @TypeOf(hit) == *types.ChunkHit) hit.projected_match = project != null;
                }
            }
            if (full) |bytes| {
                if (primary == null and hit.unit_metadata_json.len == 0 and
                    (!req.include_stored or !req.include_all_fields or project != null) and
                    internal_keys.isChunkArtifactRecordKey(key))
                {
                    hit.unit_metadata_json = try hierarchy_navigation.unitMetadataAlloc(alloc, bytes);
                }
            }
            const payload = full orelse hit.stored_data;
            if (payload) |bytes| try hydrateArtifactRevision(alloc, scratch, hit, bytes, loader, &states, common);
            if (!ancestors) continue;
            if (primary != null) {
                if (req.hierarchy_include_source and hit.ancestor_source_data == null) {
                    const bytes = full orelse continue;
                    // Reuse the unprojected body and retain only the
                    // requested fields when both projections are narrow.
                    hit.ancestor_source_data = if (source_projection) |projection|
                        try SharedPrimary.project(common, .source, loader, alloc, projection, key, bytes)
                    else
                        try retainLoadedBody(body_alloc, alloc, stored, bytes);
                    hit.projected_ancestors.source = source_projection != null;
                }
                continue;
            }
            // The member key alone names its source, including legacy
            // plain-text chunks with no JSON producer metadata.
            if (!req.hierarchy_include_unit or hit.ancestor_unit_data != null) {
                if (req.hierarchy_include_source and hit.ancestor_source_data == null) {
                    const parent = artifact_ids.memberDocumentIdAlloc(scratch, key) catch |err| switch (err) {
                        error.InvalidInternalUserKey => continue,
                        else => return err,
                    };
                    infos[i] = .{ .parent_doc_key = parent orelse continue };
                }
                continue;
            }
            const info = parseChunkAncestorInfoAlloc(scratch, key, payload) catch |err| switch (err) {
                error.InvalidChunkArtifact, error.InvalidInternalUserKey => continue,
                else => return err,
            };
            infos[i] = info;
            const unit = info.unit_key orelse continue;
            if (!std.mem.eql(u8, key, unit)) continue;
            // A unit member and its ancestor share a key. Reuse the full
            // payload even if the hit already holds a narrower projection.
            if (full) |bytes| {
                hit.ancestor_unit_data = if (unit_plan) |plan|
                    (try plan.apply(scratch, alloc, bytes)).json
                else
                    try retainLoadedBody(body_alloc, alloc, stored, bytes);
                hit.projected_ancestors.unit = unit_plan != null;
            }
            // This key was already read, including a definitive miss.
            scratch.free(unit);
            infos[i].?.unit_key = null;
        }
        if (req.hierarchy_include_source) {
            try control.check();
            try hydrateDirectAncestors(.source, alloc, window, positions[0..count], infos, loader, &primaries, if (source_projection) |*projection| projection else null);
        }
        if (req.hierarchy_include_unit) {
            try control.check();
            try hydrateDirectAncestors(.unit, alloc, window, positions[0..count], infos, loader, &primaries, unit_plan);
        }
    }
    try control.check();
}

// Each target owns independent bytes. Only the final consumer may take
// the original, at most once and only through its owning allocator.
fn retainLoadedBody(from: Allocator, to: Allocator, slot: ?*?[]u8, bytes: []u8) ![]u8 {
    if (slot) |owner| {
        if (owner.* != null and from.ptr == to.ptr and from.vtable == to.vtable) {
            owner.* = null;
            return bytes;
        }
    }
    return to.dupe(u8, bytes);
}

const PrimaryMembers = std.StringHashMapUnmanaged(struct { row: u8, last: u8, shared_index: ?u8 = null });

// Only repeated whole-document embeddings need this scratch space. Borrow
// projections from their first output owner. Hash the full source once,
// then append the distinct producer digest to each copy of the hash state.
const SharedPrimary = struct {
    stored: ?[]const u8 = null,
    source: ?[]const u8 = null,
    content: ?std.crypto.hash.sha2.Sha256 = null,

    fn project(
        self: ?*@This(),
        comptime field: enum { source, stored },
        loader: DirectMemberLoader,
        a: Allocator,
        req: types.SearchRequest,
        key: []const u8,
        bytes: []const u8,
    ) ![]u8 {
        if (self) |cache| if (@field(cache, @tagName(field))) |value| return a.dupe(u8, value);
        const value = try loader.project.?(loader.ctx, a, req, key, bytes);
        if (self) |cache| @field(cache, @tagName(field)) = value;
        return value;
    }
};

fn hydrateDirectAncestors(
    comptime level: enum { source, unit },
    alloc: Allocator,
    hits: anytype,
    positions: []const u8,
    infos: []const ?ChunkAncestorInfo,
    loader: DirectMemberLoader,
    primaries: *const PrimaryMembers,
    projection: if (level == .source) ?*const types.SearchRequest else ?*const PublicPlan,
) !void {
    // Adjacent or interleaved siblings can share one physical ancestor.
    // Keep references only through this bounded window. SearchHit still
    // owns its own result bytes after the window is released.
    const scratch = @import("antfly_platform").allocator.reclaimingScratch(alloc);
    const field = if (level == .source) "ancestor_source_data" else "ancestor_unit_data";
    var pending: std.StringArrayHashMapUnmanaged(struct { first: u8, last: u8 }) = .empty;
    defer pending.deinit(scratch);
    var next: [member_batch_size]u8 = undefined;
    for (positions, infos) |pos, maybe_info| {
        const info = maybe_info orelse continue;
        const hit = memberAt(hits, pos);
        const target = &@field(hit.*, field);
        if (target.* != null) continue;
        const key = if (level == .source) info.parent_doc_key else info.unit_key orelse continue;
        if (level == .source) {
            if (primaries.get(key)) |primary| {
                const source = memberAt(hits, primary.last);
                if (source.ancestor_source_data) |bytes| {
                    target.* = try alloc.dupe(u8, bytes);
                    hit.projected_ancestors.source = source.projected_ancestors.source;
                }
                continue;
            }
        }
        const entry = try pending.getOrPut(scratch, key);
        if (entry.found_existing) {
            next[entry.value_ptr.last] = pos;
            entry.value_ptr.last = pos;
        } else entry.value_ptr.* = .{ .first = pos, .last = pos };
    }
    if (pending.count() == 0) return;
    const read_alloc = if (projection != null) scratch else alloc;
    const values = try loader.read(read_alloc, pending.keys());
    defer freeOptionalOwnedBytes(read_alloc, values);
    for (pending.keys(), pending.values(), values) |key, group, *value| {
        const bytes = value.* orelse continue;
        const first = memberAt(hits, group.first);
        const target = &@field(first.*, field);
        if (projection) |req| {
            target.* = if (level == .source)
                try loader.project.?(loader.ctx, alloc, req.*, key, bytes)
            else
                (try req.apply(scratch, alloc, bytes)).json;
            @field(first.projected_ancestors, @tagName(level)) = true;
        } else {
            target.* = bytes;
            value.* = null;
        }
        var pos = group.first;
        while (pos != group.last) {
            pos = next[pos];
            const sibling = memberAt(hits, pos);
            @field(sibling.*, field) = try alloc.dupe(u8, target.*.?);
            @field(sibling.projected_ancestors, @tagName(level)) = projection != null;
        }
    }
}

pub fn memberStateDigest(raw: []const u8) [32]u8 {
    var bytes: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(raw, &bytes, .{});
    return bytes;
}

// Content and derivation identity come from the same pinned storage view.
fn hydrateArtifactRevision(
    alloc: Allocator,
    scratch: Allocator,
    hit: anytype,
    payload: []const u8,
    loader: DirectMemberLoader,
    states: *ProducerDigests,
    common: ?*SharedPrimary,
) !void {
    if (loader.load_stored == null and loader.load_state_digests == null and loader.artifact_derivation_digest == null) return;
    const ref = if (hit.artifact_ref) |*ref| ref else return;
    const state_digest: ?[32]u8 = if (loader.artifact_derivation_digest) |resolve|
        // Source units can have different inputs under the same parent and
        // producer. The storage port owns its derivation/cache identity.
        try resolve(loader.ctx, scratch, ref.*, payload)
    else native_state: {
        const producer = MemberProducer.fromRef(ref);
        if (states.get(producer)) |digest| break :native_state digest;
        const load = loader.load_stored orelse break :native_state null;
        const key = try producer.stateKey(scratch);
        defer scratch.free(key);
        const state = try load(loader.ctx, scratch, key);
        defer if (state) |value| scratch.free(value);
        const digest = if (state) |value| memberStateDigest(value) else null;
        try states.put(scratch, producer, digest);
        break :native_state digest;
    };
    var hash = content: {
        if (common) |cache| if (cache.content) |state| break :content state;
        var state = std.crypto.hash.sha2.Sha256.init(.{});
        state.update("antfly-artifact-member-revision-v1");
        var length: [8]u8 = undefined;
        std.mem.writeInt(u64, &length, payload.len, .little);
        state.update(&length);
        state.update(payload);
        if (common) |cache| cache.content = state;
        break :content state;
    };
    if (state_digest) |value| {
        hash.update(&.{1});
        hash.update(&value);
    } else hash.update(&.{0});
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    const revision = try std.fmt.allocPrint(alloc, "sha256:{s}", .{std.fmt.bytesToHex(&digest, .lower)});
    errdefer alloc.free(revision);
    const derivation = if (state_digest) |value|
        try std.fmt.allocPrint(alloc, "sha256:{s}", .{std.fmt.bytesToHex(&value, .lower)})
    else
        null;
    // Commit the pair only after every fallible allocation succeeds.
    if (ref.revision) |old| alloc.free(old);
    if (ref.derivation_revision) |old| alloc.free(old);
    ref.revision = revision;
    ref.derivation_revision = derivation;
}

fn parseChunkAncestorInfoAlloc(alloc: Allocator, chunk_key: []const u8, payload: ?[]const u8) !ChunkAncestorInfo {
    var decoded = (try artifact_ids.decodeArtifactRefAlloc(alloc, chunk_key)) orelse return error.InvalidChunkArtifact;
    defer decoded.deinit(alloc);
    // Native keys own source identity. Generic asset payloads are application
    // data and may legitimately contain fields named parent_doc_key.
    const parent_doc_key = decoded.document_id;
    decoded.document_id = &.{};
    errdefer alloc.free(parent_doc_key);
    if (decoded.kind == .asset) return .{
        .parent_doc_key = parent_doc_key,
        .unit_key = if (decoded.unit_id) |unit| try internal_keys.documentUnitArtifactKeyAlloc(alloc, parent_doc_key, decoded.name, unit) else null,
    };
    // Ordinary chunks have no unit. Their payload can be plain text.
    const unit_id = decoded.unit_id orelse return .{ .parent_doc_key = parent_doc_key };
    var buf: [4096]u8 align(@alignOf(std.c.max_align_t)) = undefined;
    var stack: std.heap.BufferFirstAllocator = .init(&buf, @import("antfly_platform").allocator.reclaimingScratch(alloc));
    var arena = std.heap.ArenaAllocator.init(stack.allocator());
    defer arena.deinit();
    const markers = try chunkMarkers(arena.allocator(), payload orelse return error.InvalidChunkArtifact, &.{"_source_artifact_name"}, .ignore);
    const producer = markers[0] orelse if (decoded.source) |source| source.name else return .{ .parent_doc_key = parent_doc_key };
    return .{
        .parent_doc_key = parent_doc_key,
        .unit_key = try internal_keys.documentUnitArtifactKeyAlloc(alloc, parent_doc_key, producer, unit_id),
    };
}

fn searchHitScoresEqual(left: ?f32, right: ?f32) bool {
    if (left == null and right == null) return true;
    if (left == null or right == null) return false;
    return left.? == right.?;
}

// The key domain is chosen by each gate. A shared document operand
// resolves and matches source keys, while explicit hit gates use hit IDs.
// Keys borrow either the operand, a live hit or the parent memo.
const ResolvedPatternDocIds = struct {
    keys: std.StringHashMapUnmanaged(void) = .empty,
    ordinals: ?*const doc_set.ResolvedDocSet = null,
    all: bool = false,

    fn deinit(self: *@This(), alloc: Allocator) void {
        self.keys.deinit(alloc);
    }

    fn contains(self: *const @This(), ordinal: ?doc_set.DocOrdinal, key: []const u8) bool {
        if (self.all) return true;
        if (self.ordinals) |set| {
            if (ordinal) |value| return set.containsOrdinal(value);
        }
        return self.keys.contains(key);
    }
};

fn freeResolvedDocIds(alloc: Allocator, ids: []const []const u8) void {
    for (ids) |id| alloc.free(@constCast(id));
    if (ids.len > 0) alloc.free(@constCast(ids));
}

fn patternKeyMembershipAlloc(
    alloc: Allocator,
    set: *const doc_set.ResolvedDocSet,
    control: @import("../../../search/query.zig").ExecutionControl,
) !std.StringHashMapUnmanaged(void) {
    var membership: std.StringHashMapUnmanaged(void) = .empty;
    errdefer membership.deinit(alloc);
    if (set.* == .doc_keys) {
        for (set.doc_keys) |key| {
            try control.check();
            try membership.put(alloc, key, {});
        }
    }
    return membership;
}

const PatternParentMemo = struct {
    parents: std.StringHashMapUnmanaged(?[]u8) = .empty,

    fn deinit(self: *@This(), alloc: Allocator) void {
        var values = self.parents.valueIterator();
        while (values.next()) |value| if (value.*) |parent| alloc.free(parent);
        self.parents.deinit(alloc);
    }

    fn get(self: *@This(), alloc: Allocator, executor: StoredPatternFilterExecutor, hit: types.SearchHit) !?[]const u8 {
        // A typed member already owns its authoritative source. Borrow it
        // for this pass without ever indexing the member by its public ID,
        // which can equal a separate literal document ID.
        if (hit.artifact_ref) |artifact| return artifact.document_id;
        if (self.parents.get(hit.id)) |value| return value;
        const parent = executor.resolve_parent_id.?(executor.pinned_read_ctx orelse executor.ctx, alloc, hit) catch |err| switch (err) {
            error.InvalidChunkArtifact, error.StoredDocMissing => null,
            else => return err,
        };
        errdefer if (parent) |id| alloc.free(id);
        try self.parents.put(alloc, hit.id, parent);
        return parent;
    }
};

// One memo per result pass. All operands use the same read generation,
// and the hit IDs and resolved parent keys outlive the memo.
const PatternOrdinalMemo = struct {
    sets: std.StringHashMapUnmanaged(doc_set.ResolvedDocSet) = .empty,

    fn deinit(self: *@This(), alloc: Allocator) void {
        var values = self.sets.valueIterator();
        while (values.next()) |value| value.deinit(alloc);
        self.sets.deinit(alloc);
    }

    fn get(
        self: *@This(),
        alloc: Allocator,
        executor: anytype,
        key: []const u8,
        generation: ?u64,
    ) !?*const doc_set.ResolvedDocSet {
        const resolve = executor.resolve_doc_ids_to_doc_set orelse return null;
        if (self.sets.getPtr(key)) |set| return set;
        var set = try resolve(executor.ctx, alloc, &.{key}, generation);
        errdefer set.deinit(alloc);
        const slot = try self.sets.getOrPut(alloc, key);
        slot.value_ptr.* = set;
        return slot.value_ptr;
    }
};

fn resolvePatternDocIdsAlloc(
    alloc: Allocator,
    set: *const doc_set.ResolvedDocSet,
    legacy: *const std.StringHashMapUnmanaged(void),
    hits: []const types.SearchHit,
    keep: ?[]const bool,
    generation: ?u64,
    executor: StoredPatternFilterExecutor,
    parents: ?*PatternParentMemo,
    ordinal_memo: *PatternOrdinalMemo,
    control: @import("../../../search/query.zig").ExecutionControl,
) !ResolvedPatternDocIds {
    return switch (set.*) {
        .all => .{ .all = true },
        .none => .{},
        .doc_keys => .{ .keys = try patternKeyMembershipAlloc(alloc, set, control) },
        .ordinals, .ordinal_bitmap => try resolvePatternOrdinalHitsAlloc(alloc, set, legacy, hits, keep, generation, executor, null, parents, ordinal_memo, control),
    };
}

// On old stores a missing forward mapping may need the reverse directory.
// Continue one bounded projection across count windows. Stop indexing at
// the byte budget and stream any remaining suffix through batch scratch.
const ReverseProjection = struct {
    const Cursor = struct {
        bitmap: ?@import("../../../encoding/roaring.zig").Iterator,
        probes: usize = 0,

        fn init(set: *const doc_set.ResolvedDocSet) Cursor {
            return .{ .bitmap = if (set.* == .ordinal_bitmap) set.ordinal_bitmap.iterator() else null };
        }

        fn next(self: *Cursor, set: *const doc_set.ResolvedDocSet, batch: []doc_set.DocOrdinal) ![]const doc_set.DocOrdinal {
            const ordinals = if (self.bitmap) |*it| blk: {
                var n: usize = 0;
                while (n < batch.len) : (n += 1) batch[n] = it.next() orelse break;
                break :blk batch[0..n];
            } else set.ordinals[self.probes..][0..@min(batch.len, set.ordinals.len - self.probes)];
            self.probes += ordinals.len;
            if (self.probes > 65_536) return error.QueryCandidateBudgetExceeded;
            return ordinals;
        }
    };

    arena: Allocator,
    cursor: Cursor,
    keys: std.StringHashMapUnmanaged(void) = .empty,
    remaining: usize = 8 << 20,

    fn remember(self: *@This(), cursor: Cursor, keys: []const []const u8) !void {
        if (self.remaining == 0) return;
        for (keys) |key| {
            if (key.len > self.remaining) {
                self.remaining = 0;
                return;
            }
            self.remaining -= key.len;
        }
        for (keys) |key| try self.keys.put(self.arena, try self.arena.dupe(u8, key), {});
        self.cursor = cursor;
    }
};

fn resolvePatternOrdinalHitsAlloc(
    alloc: Allocator,
    set: *const doc_set.ResolvedDocSet,
    legacy: *const std.StringHashMapUnmanaged(void),
    hits: anytype,
    keep: ?[]const bool,
    generation: ?u64,
    executor: anytype,
    reverse: ?*ReverseProjection,
    parents: ?*PatternParentMemo,
    ordinal_memo: *PatternOrdinalMemo,
    control: @import("../../../search/query.zig").ExecutionControl,
) !ResolvedPatternDocIds {
    var matched = ResolvedPatternDocIds{ .ordinals = set };
    errdefer matched.deinit(alloc);

    var unresolved: std.StringHashMapUnmanaged(void) = .empty;
    defer unresolved.deinit(alloc);
    for (hits, 0..) |*hit, i| {
        if (i % member_batch_size == 0) try control.check();
        if (keep) |mask| if (!mask[i]) continue;
        if (hit.doc_ordinal != null) continue;
        try control.check();
        const parent = if (comptime @TypeOf(hit.*) == types.SearchHit)
            if (parents) |memo| try memo.get(alloc, executor, hit.*) else null
        else
            @as(?[]const u8, null);
        const key = parent orelse hit.id;
        if (legacy.contains(key) or matched.keys.contains(key) or unresolved.contains(key)) continue;
        if (try ordinal_memo.get(alloc, executor, key, generation)) |hit_set| {
            if (hit_set.* == .none) continue;
            if (hit_set.* == .ordinals) {
                for (hit_set.ordinals) |ordinal| {
                    if (!set.containsOrdinal(ordinal)) continue;
                    try matched.keys.put(alloc, key, {});
                    break;
                }
                continue;
            }
        }
        if (reverse) |cache| {
            if (cache.keys.contains(key)) {
                try matched.keys.put(alloc, key, {});
                continue;
            }
        }
        try unresolved.put(alloc, key, {});
    }

    if (unresolved.count() != 0) {
        const project = executor.resolve_doc_set_doc_ids orelse return error.UnsupportedQueryRequest;
        var cursor = if (reverse) |cache| cache.cursor else ReverseProjection.Cursor.init(set);
        const temp = @import("antfly_platform").allocator.reclaimingScratch(alloc);
        while (unresolved.count() != 0) {
            try control.check();
            var batch: [256]doc_set.DocOrdinal = undefined;
            const ordinals = try cursor.next(set, &batch);
            if (ordinals.len == 0) break;
            const batch_set = doc_set.ResolvedDocSet{ .ordinals = ordinals };
            const keys = (try project(executor.ctx, temp, &batch_set, generation)) orelse return error.UnsupportedQueryRequest;
            defer freeResolvedDocIds(temp, keys);
            if (reverse) |cache| try cache.remember(cursor, keys);
            for (keys) |key| if (unresolved.fetchRemove(key)) |entry| {
                // The projection batch is released below. Retain the
                // original key from the candidate set, never its alias.
                try matched.keys.put(alloc, entry.key, {});
            };
        }
    }
    return matched;
}

fn allHitsHaveDocOrdinals(hits: []const types.SearchHit) bool {
    for (hits) |hit| {
        if (hit.doc_ordinal == null) return false;
    }
    return true;
}

/// A count has no result hits. Compile the borrowed document constraints
/// once and recover missing ordinals only for the visible source keys in
/// this window, through the same generation-aware resolver as a normal page.
pub const CountSourceFilter = struct {
    const Gate = struct {
        set: *const doc_set.ResolvedDocSet,
        keys: std.StringHashMapUnmanaged(void),
        reverse: ReverseProjection,

        fn init(arena: Allocator, set: *const doc_set.ResolvedDocSet, legacy: *const doc_set.ResolvedDocSet, control: Control) !Gate {
            var keys = try patternKeyMembershipAlloc(arena, legacy, control);
            if (set.* == .doc_keys) {
                for (set.doc_keys) |key| {
                    try control.check();
                    try keys.put(arena, key, {});
                }
            }
            return .{ .set = set, .keys = keys, .reverse = .{ .arena = arena, .cursor = .init(set) } };
        }

        fn usesOrdinals(self: *const Gate) bool {
            return self.set.* == .ordinals or self.set.* == .ordinal_bitmap;
        }

        fn match(self: *const Gate, row: Row) ?bool {
            if (self.set.* == .all or self.keys.contains(row.id)) return true;
            if (!self.usesOrdinals()) return false;
            return self.set.containsOrdinal(row.doc_ordinal orelse return null);
        }
    };

    const Control = @import("../../../search/query.zig").ExecutionControl;
    pub const Row = struct { id: []const u8, doc_ordinal: ?doc_set.DocOrdinal = null };
    pub const Resolver = struct {
        ctx: ?*anyopaque,
        resolve_doc_ids_to_doc_set: @FieldType(StoredPatternFilterExecutor, "resolve_doc_ids_to_doc_set"),
        resolve_doc_set_doc_ids: @FieldType(StoredPatternFilterExecutor, "resolve_doc_set_doc_ids"),
    };
    include: Gate,
    exclude: Gate,

    pub fn init(arena: Allocator, req: types.SearchRequest, control: Control) !?@This() {
        const filter = resolvedDocFilterFromRequest(req) orelse return null;
        return .{
            .include = try Gate.init(arena, &filter.include, &filter.legacy_include, control),
            .exclude = try Gate.init(arena, &filter.exclude, &filter.legacy_exclude, control),
        };
    }

    pub fn usesOrdinals(self: *const @This()) bool {
        return self.include.usesOrdinals() or self.exclude.usesOrdinals();
    }

    pub fn apply(self: *@This(), scratch: Allocator, rows: []const Row, keep: []bool, generation: ?u64, executor: Resolver, control: Control) !void {
        // Membership settled by a known ordinal or exceptional key wins
        // before any reverse lookup, including a definitive exclusion.
        var unresolved = false;
        for (rows, keep) |row, *live| {
            if (!live.*) continue;
            const included = self.include.match(row);
            const excluded = self.exclude.match(row);
            if (included == false or excluded == true) live.* = false else if (included == null or excluded == null) {
                unresolved = true;
            }
        }
        if (!unresolved) return;
        var memo = PatternOrdinalMemo{};
        defer memo.deinit(scratch);
        const unknown = try scratch.alloc(Row, rows.len);
        defer scratch.free(unknown);
        for ([_]*Gate{ &self.include, &self.exclude }, 0..) |gate, i| {
            if (!gate.usesOrdinals()) continue;
            var n: usize = 0;
            for (rows, keep) |row, live| {
                if (!live or gate.match(row) != null) continue;
                unknown[n] = row;
                n += 1;
            }
            if (n == 0) continue;
            var projected = try resolvePatternOrdinalHitsAlloc(scratch, gate.set, &gate.keys, unknown[0..n], null, generation, executor, &gate.reverse, null, &memo, control);
            defer projected.deinit(scratch);
            for (rows, keep) |row, *live| {
                if (!live.* or gate.match(row) != null) continue;
                if (projected.contains(null, row.id) == (i == 1)) live.* = false;
            }
        }
    }
};

fn resolvedDocFilterFromRequest(req: types.SearchRequest) ?*const doc_set.ResolvedDocFilter {
    const ptr = req.resolved_doc_filter orelse return null;
    return @ptrCast(@alignCast(ptr));
}

fn loadParentStoredForGroupedHits(
    alloc: Allocator,
    req: types.SearchRequest,
    parents: *std.ArrayListUnmanaged(types.SearchHit),
    shaper: ChunkParentResultShaper,
) !void {
    const parent_ids = try alloc.alloc([]const u8, parents.items.len);
    defer alloc.free(parent_ids);
    for (parents.items, 0..) |hit, i| parent_ids[i] = hit.id;

    if (shaper.load_parent_stored_many) |load_many| {
        var loaded = try load_many(shaper.ctx, alloc, req, parent_ids);
        defer freeOptionalOwnedBytes(alloc, loaded);
        if (loaded.len != parent_ids.len) return error.InvalidChunkArtifact;
        for (parents.items, 0..) |*hit, i| {
            if (loaded[i]) |stored| {
                hit.stored_data = stored;
                loaded[i] = null;
            }
        }
        return;
    }

    for (parents.items) |*hit| {
        hit.stored_data = try shaper.load_parent_stored(shaper.ctx, alloc, req, hit.id);
    }
}

/// A scan waiver requires an exact identity match. Its key budget applies
/// across the entire request, including verification in multiple windows.
pub fn knownVerificationKey(req: *const types.SearchRequest, id: []const u8, count: usize) bool {
    var single: [1][]const u8 = undefined;
    const keys = if (req.value_search_candidate_keys.len != 0)
        req.value_search_candidate_keys
    else if (req.filter_doc_ids_positive or req.filter_doc_ids.len != 0)
        req.filter_doc_ids
    else if (req.hierarchy_children) |children| blk: {
        if (children.artifact_name == null or req.hierarchy_parent_admitted) return false;
        single[0] = children.parent_id;
        break :blk if (children.parent_ids.len != 0) children.parent_ids else &single;
    } else return false;
    if (keys.len > types.max_canonical_hierarchy_groups) return false;
    if (count > keys.len) return false;
    for (keys) |key| if (std.mem.eql(u8, id, key)) return true;
    return false;
}

fn storedValueVerificationInput(req: types.SearchRequest, hits: []const types.SearchHit, keep: []const bool) graph_exec.CompiledPatternFilter.VerificationInput {
    var count: usize = 0;
    for (hits, keep) |hit, survives| {
        if (!survives) continue;
        count += 1;
        if (!knownVerificationKey(&req, hit.id, count)) return .scan;
    }
    return .known_keys;
}

/// The caller's arena owns the parsed expressions and compiled matchers.
/// Page filtering and streaming counts share number handling, logical-value
/// budgets and the same positive and negative predicate semantics.
pub const StoredPatterns = struct {
    const Filter = graph_exec.CompiledPatternFilter;
    const values = @import("../../../search/value_query.zig");

    const Clause = struct {
        filter: Filter,
        needs_stored: bool,

        fn matches(self: *const @This(), arena: Allocator, key: []const u8, root: std.json.Value, preserve: bool) !bool {
            if (!self.needs_stored) return self.filter.matches(arena, key, .null);
            if (preserve) return self.filter.matchesPreservedNumbers(arena, key, root);
            return self.filter.matches(arena, key, root);
        }
    };
    positive: ?Clause = null,
    negative: ?Clause = null,
    needs_stored: bool = false,
    logical: bool = false,
    exact_numbers: bool = false,

    fn compile(arena: Allocator, cached: ?*const filter_predicate.Parsed, raw: []const u8) !?Clause {
        if (raw.len == 0) return null;
        const tree = try filter_predicate.patternTreeFor(arena, cached, raw);
        const filter = try graph_exec.compilePatternFilter(arena, tree);
        return .{ .filter = filter, .needs_stored = filter.needsStoredDoc() };
    }

    pub fn init(arena: Allocator, req: *const types.SearchRequest) !@This() {
        var self = @This(){
            .positive = try compile(arena, req.parsed_filter, req.filter_query_json),
            .negative = try compile(arena, req.parsed_exclusion, req.exclusion_query_json),
        };
        for ([_]?Clause{ self.positive, self.negative }) |maybe| {
            const filter = (maybe orelse continue).filter;
            self.needs_stored = self.needs_stored or filter.needsStoredDoc();
            self.logical = self.logical or filter.hasLogicalValues();
            self.exact_numbers = self.exact_numbers or filter.hasStandardRange();
        }
        return self;
    }

    pub fn bind(self: *const @This(), work: *values.Work, policy: values.Policy, input: Filter.VerificationInput) !void {
        if (self.positive) |clause| try clause.filter.bindValueWork(work, policy, input);
        if (self.negative) |clause| try clause.filter.bindValueWork(work, policy, input);
    }

    pub fn matches(self: *const @This(), arena: Allocator, key: []const u8, bytes: ?[]const u8, work: *values.Work, policy: values.Policy) !bool {
        const root = if (self.needs_stored) blk: {
            const stored = bytes orelse return false;
            if (self.logical) {
                try values.Work.charge(&work.documents, 1, policy.max_documents);
                try values.Work.charge(&work.bytes, @intCast(stored.len), policy.max_bytes);
            }
            break :blk try std.json.parseFromSliceLeaky(std.json.Value, arena, stored, .{
                .parse_numbers = !self.exact_numbers,
                .allocate = .alloc_always,
            });
        } else std.json.Value.null;
        if (self.positive) |*clause| if (!try clause.matches(arena, key, root, self.exact_numbers)) return false;
        if (self.negative) |*clause| if (try clause.matches(arena, key, root, self.exact_numbers)) return false;
        return true;
    }
};

/// A residual parent predicate sees the full row even when the response
/// selects a subset of fields. Group positions, then release each batch of
/// bodies as soon as its decisions have been recorded in the original order.
fn filterParentFields(
    alloc: Allocator,
    req: types.SearchRequest,
    executor: StoredPatternFilterExecutor,
    parents: *PatternParentMemo,
    patterns: *const StoredPatterns,
    work: *@import("../../../search/value_query.zig").Work,
    hits: []const types.SearchHit,
    keep: []bool,
    control: @import("../../../search/query.zig").ExecutionControl,
) !void {
    const Members = struct { first: u32, last: u32 };
    var groups: std.StringArrayHashMapUnmanaged(Members) = .empty;
    defer groups.deinit(alloc);
    const next = try alloc.alloc(u32, hits.len);
    defer alloc.free(next);
    for (hits, keep, 0..) |hit, *live, i| {
        if (i % member_batch_size == 0) try control.check();
        if (!live.*) continue;
        const key = try parents.get(alloc, executor, hit) orelse {
            live.* = false;
            continue;
        };
        const pos = std.math.cast(u32, i) orelse return error.QueryCandidateBudgetExceeded;
        const gop = try groups.getOrPut(alloc, key);
        if (gop.found_existing) {
            next[gop.value_ptr.last] = pos;
            gop.value_ptr.last = pos;
        } else gop.value_ptr.* = .{ .first = pos, .last = pos };
    }

    var unprojected = req;
    unprojected.fields = &.{};
    unprojected.include_all_fields = true;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const batch_size: usize = if (executor.load_parent_stored_many != null) member_batch_size else 1;
    var start: usize = 0;
    var visited: usize = 0;
    while (start < groups.count()) : (start += batch_size) {
        try control.check();
        const end = @min(start + batch_size, groups.count());
        const keys = groups.keys()[start..end];
        var single: [1]?[]u8 = undefined;
        const rows = if (executor.load_parent_stored_many) |read|
            try read(executor.pinned_read_ctx orelse executor.ctx, alloc, unprojected, keys)
        else blk: {
            single[0] = try executor.load_parent_stored.?(executor.pinned_read_ctx orelse executor.ctx, alloc, unprojected, keys[0]);
            break :blk single[0..];
        };
        defer {
            for (rows) |row| if (row) |bytes| alloc.free(bytes);
            if (executor.load_parent_stored_many != null) alloc.free(rows);
        }
        if (rows.len != keys.len) return error.InvalidSearchResult;
        try control.check();
        for (keys, rows, groups.values()[start..end]) |key, row, members| {
            var pos = members.first;
            var accepted = false;
            while (true) {
                visited += 1;
                if (visited % member_batch_size == 0) try control.check();
                // Logical-value verification charges each candidate, even
                // when non-adjacent siblings can share the same body.
                if (row != null and (pos == members.first or patterns.logical)) {
                    _ = arena.reset(.retain_capacity);
                    accepted = try patterns.matches(arena.allocator(), key, row, work, req.value_search_execution);
                }
                keep[pos] = accepted;
                if (pos == members.last) break;
                pos = next[pos];
            }
        }
    }
}

pub fn hasStoredSearchPatternFilters(req: *const types.SearchRequest) bool {
    return req.filter_query_json.len != 0 or req.exclusion_query_json.len != 0 or req.filter_doc_ids_positive or
        req.filter_doc_ids.len != 0 or req.exclude_doc_ids.len != 0 or req.resolved_doc_filter != null;
}

pub fn applyStoredSearchPatternFilters(
    output_alloc: Allocator,
    req: types.SearchRequest,
    result: types.SearchResult,
    executor: StoredPatternFilterExecutor,
) !types.SearchResult {
    if (!hasStoredSearchPatternFilters(&req)) return result;
    const alloc = @import("antfly_platform").allocator.reclaimingScratch(output_alloc);
    const keep_hits = try alloc.alloc(bool, result.hits.len);
    defer alloc.free(keep_hits);
    @memset(keep_hits, true);
    try filterStoredSearchPatternMask(alloc, req, result.hits, keep_hits, executor);
    const kept_len = std.mem.count(bool, keep_hits, &.{true});
    var owned = result;
    try retainSearchHits(&owned, keep_hits, kept_len);
    rewriteLocalTotal(&owned, result, result.hits.len, kept_len);
    return owned;
}

/// Narrow a caller-owned visibility mask without taking ownership of
/// any hit. Missing or expired rows must never trigger a payload read.
pub fn filterStoredSearchPatternMask(
    alloc: Allocator,
    req: types.SearchRequest,
    hits: []const types.SearchHit,
    keep_hits: []bool,
    executor: StoredPatternFilterExecutor,
) !void {
    std.debug.assert(hits.len == keep_hits.len);
    const has_positive_doc_ids = req.filter_doc_ids_positive or req.filter_doc_ids.len > 0;
    const has_native_doc_ids = has_positive_doc_ids or req.exclude_doc_ids.len > 0;
    const resolved_filter = resolvedDocFilterFromRequest(req);

    // The executor describes the input candidates. A grouped response
    // still contains raw members until the grouping pass selects its page.
    const parent_aware = executor.resolve_parent_id != null and executor.load_parent_stored != null;

    var parents: PatternParentMemo = .{};
    defer parents.deinit(alloc);
    var ordinals: PatternOrdinalMemo = .{};
    defer ordinals.deinit(alloc);

    const control = @import("../../../search/query.zig").ExecutionControl{ .cancellation = req.cancellation, .deadline_ns = req.execution_deadline_ns, .worker_stop = executor.worker_stop };
    try control.check();
    var include_keys: std.StringHashMapUnmanaged(void) = .empty;
    defer include_keys.deinit(alloc);
    var exclude_keys: std.StringHashMapUnmanaged(void) = .empty;
    defer exclude_keys.deinit(alloc);
    if (resolved_filter) |filter| {
        include_keys = try patternKeyMembershipAlloc(alloc, &filter.legacy_include, control);
        exclude_keys = try patternKeyMembershipAlloc(alloc, &filter.legacy_exclude, control);
    }

    if (has_native_doc_ids or resolved_filter != null) {
        // Keep hits in their original slots until all gates succeed. A
        // single mask also lets ordinal recovery skip every rejected hit.
        var candidate_len = std.mem.count(bool, keep_hits, &.{true});
        if ((has_positive_doc_ids and req.filter_doc_ids.len == 0) or
            (if (resolved_filter) |filter| filter.exclude == .all or (filter.include == .none and include_keys.count() == 0) else false))
        {
            @memset(keep_hits, false);
            candidate_len = 0;
        }
        var owned_explicit_include: ?doc_set.ResolvedDocSet = null;
        defer if (owned_explicit_include) |*set| set.deinit(alloc);
        var owned_explicit_exclude: ?doc_set.ResolvedDocSet = null;
        defer if (owned_explicit_exclude) |*set| set.deinit(alloc);
        const raw_explicit_include = doc_set.ResolvedDocSet{ .doc_keys = req.filter_doc_ids };
        const raw_explicit_exclude = doc_set.ResolvedDocSet{ .doc_keys = req.exclude_doc_ids };
        if (candidate_len != 0) {
            if (executor.resolve_doc_ids_to_doc_set) |resolve| {
                if (has_positive_doc_ids) owned_explicit_include = try resolve(executor.ctx, alloc, req.filter_doc_ids, req.identity_read_generation);
                if (req.exclude_doc_ids.len != 0) owned_explicit_exclude = try resolve(executor.ctx, alloc, req.exclude_doc_ids, req.identity_read_generation);
            }
        }
        const no_legacy: std.StringHashMapUnmanaged(void) = .empty;
        const Gate = struct {
            operand: ?*const doc_set.ResolvedDocSet,
            legacy: *const std.StringHashMapUnmanaged(void),
            shared: bool = false,
            exclude: bool = false,
        };
        const gates = [_]Gate{
            .{ .operand = if (resolved_filter) |filter| &filter.include else null, .legacy = &include_keys, .shared = true },
            .{ .operand = if (has_positive_doc_ids) if (owned_explicit_include) |*set| set else &raw_explicit_include else null, .legacy = &no_legacy },
            .{ .operand = if (resolved_filter) |filter| &filter.exclude else null, .legacy = &exclude_keys, .shared = true, .exclude = true },
            .{ .operand = if (req.exclude_doc_ids.len != 0) if (owned_explicit_exclude) |*set| set else &raw_explicit_exclude else null, .legacy = &no_legacy, .exclude = true },
        };
        // First apply key-only gates and ordinal gates to hits whose ordinal
        // is already known. Only surviving unresolved hits need rebuilding.
        for ([_]bool{ true, false }) |cheap| {
            for (gates) |gate| {
                if (candidate_len == 0) break;
                const operand = gate.operand orelse continue;
                const key_only = operand.* != .ordinals and operand.* != .ordinal_bitmap;
                if ((!cheap and key_only) or
                    (!gate.exclude and operand.* == .all) or
                    (gate.exclude and operand.* == .none and gate.legacy.count() == 0)) continue;
                var resolved = if (cheap and !key_only)
                    ResolvedPatternDocIds{ .ordinals = operand }
                else
                    try resolvePatternDocIdsAlloc(alloc, operand, gate.legacy, hits, keep_hits, req.identity_read_generation, executor, if (gate.shared and parent_aware) &parents else null, &ordinals, control);
                defer resolved.deinit(alloc);
                for (keep_hits, 0..) |*live, index| {
                    if (index % member_batch_size == 0) try control.check();
                    if (!live.*) continue;
                    const hit = &hits[index];
                    // Legacy exclusions settle membership even when the hit
                    // has no ordinal and the gate also has an ordinal arm.
                    if (cheap and gate.exclude and gate.legacy.count() != 0 and hit.doc_ordinal == null) {
                        const parent = if (gate.shared and parent_aware) try parents.get(alloc, executor, hit.*) else null;
                        if (gate.legacy.contains(parent orelse hit.id)) {
                            live.* = false;
                            candidate_len -= 1;
                            continue;
                        }
                    }
                    if (!key_only and (cheap == (hit.doc_ordinal == null))) continue;
                    const needs_parent = gate.shared and parent_aware and (key_only or hit.doc_ordinal == null or gate.legacy.count() != 0);
                    const parent = if (needs_parent) try parents.get(alloc, executor, hit.*) else null;
                    const match_id = parent orelse hit.id;
                    const matches = gate.legacy.contains(match_id) or resolved.contains(hit.doc_ordinal, match_id);
                    if (matches == gate.exclude) {
                        live.* = false;
                        candidate_len -= 1;
                    }
                }
            }
        }
    }

    var matcher_arena = std.heap.ArenaAllocator.init(alloc);
    defer matcher_arena.deinit();
    const patterns = try StoredPatterns.init(matcher_arena.allocator(), &req);
    var local_value_work: @import("../../../search/value_query.zig").Work = .{};
    defer local_value_work.deinit(alloc);
    const value_work = req.value_search_work orelse &local_value_work;
    if (patterns.logical and std.mem.indexOfScalar(bool, keep_hits, true) != null) {
        try patterns.bind(value_work, req.value_search_execution, storedValueVerificationInput(req, hits, keep_hits));
    }
    if (patterns.needs_stored and parent_aware) {
        try filterParentFields(alloc, req, executor, &parents, &patterns, value_work, hits, keep_hits, control);
    } else if (patterns.positive != null or patterns.negative != null) {
        // A native read view spans every window. External bulk loaders
        // without that guarantee must still get a single call.
        const read_ctx = executor.pinned_read_ctx orelse executor.ctx;
        const window_size = if (executor.pinned_read_ctx != null) member_batch_size else hits.len;
        var missing: std.ArrayListUnmanaged([]const u8) = .empty;
        defer missing.deinit(alloc);
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        var start: usize = 0;
        while (start < hits.len) : (start += window_size) {
            const end = @min(start + window_size, hits.len);
            missing.clearRetainingCapacity();
            if (patterns.needs_stored and executor.load_many_stored != null) {
                for (hits[start..end], keep_hits[start..end], 0..) |hit, live, i| {
                    if (i % member_batch_size == 0) try control.check();
                    if (live and hit.stored_data == null) try missing.append(alloc, hit.id);
                }
            }
            const loaded = if (missing.items.len > 0)
                try executor.load_many_stored.?(read_ctx, alloc, missing.items)
            else
                null;
            defer if (loaded) |rows| freeOptionalOwnedBytes(alloc, rows);
            if (loaded) |rows| if (rows.len != missing.items.len) return error.InvalidSearchResult;
            var cursor: usize = 0;
            for (hits[start..end], keep_hits[start..end], 0..) |hit, *live, i| {
                if (i % member_batch_size == 0) try control.check();
                if (!live.*) continue;
                // ID-only clauses on a member still address the source (#957).
                const parent = if (parent_aware) try parents.get(alloc, executor, hit) else null;
                const stored = if (!patterns.needs_stored) null else if (hit.stored_data) |bytes| bytes else if (loaded) |rows| blk: {
                    defer cursor += 1;
                    break :blk rows[cursor];
                } else try executor.load_stored(read_ctx, alloc, hit.id);
                defer if (hit.stored_data == null and loaded == null) {
                    if (stored) |bytes| alloc.free(bytes);
                };
                _ = arena.reset(.retain_capacity);
                live.* = try patterns.matches(arena.allocator(), parent orelse hit.id, stored, value_work, req.value_search_execution);
            }
        }
    }
    // No candidate changes ownership until every load and match succeeds.
    try control.check();
}

fn freeOptionalOwnedBytes(alloc: Allocator, values: []?[]u8) void {
    for (values) |value| {
        if (value) |bytes| alloc.free(bytes);
    }
    alloc.free(values);
}

fn stripCountOnlySearchHits(result: types.SearchResult) types.SearchResult {
    var owned = result;
    for (owned.hits) |*hit| owned.deinitHit(hit);
    if (owned.hits.len > 0) owned.alloc.free(owned.hits);
    owned.hits = &.{};
    return owned;
}

fn candidateFilters(processor: SearchResultPostprocessor, chunk_backed: bool) StoredPatternFilterExecutor {
    return .{
        .ctx = processor.ctx,
        .pinned_read_ctx = processor.pinned_read_ctx,
        .worker_stop = processor.worker_stop,
        .load_stored = processor.load_stored,
        .load_many_stored = processor.load_many_stored,
        .resolve_doc_set_doc_ids = processor.resolve_doc_set_doc_ids,
        .resolve_doc_ids_to_doc_set = processor.resolve_doc_ids_to_doc_set,
        .resolve_parent_id = if (chunk_backed) processor.resolve_parent_id else null,
        .load_parent_stored = if (chunk_backed) processor.load_parent_stored else null,
        .load_parent_stored_many = if (chunk_backed) processor.load_many_parent_stored else null,
    };
}

fn candidateShaper(processor: SearchResultPostprocessor) ChunkParentResultShaper {
    return .{
        .ctx = processor.pinned_read_ctx orelse processor.ctx,
        .resolve_unit_identities = processor.resolve_unit_identities,
        .resolve_parent_id = processor.resolve_parent_id,
        .worker_stop = processor.worker_stop,
        .load_parent_stored = processor.load_parent_stored,
        .load_parent_stored_many = processor.load_many_parent_stored,
        .load_stored = processor.load_stored,
        .load_many_stored = processor.load_many_stored,
        .artifact_derivation_digest = processor.artifact_derivation_digest,
        .load_projected_stored = processor.load_projected_stored,
        .load_many_projected_stored = processor.load_many_projected_stored,
    };
}

pub fn postprocessTextSearchResult(
    alloc: Allocator,
    req: types.SearchRequest,
    raw: types.SearchResult,
    chunk_backed: bool,
    processor: SearchResultPostprocessor,
) !types.SearchResult {
    if (req.hierarchy_group_level == .unit and !chunk_backed) {
        var owned = raw;
        owned.deinit();
        return error.UnsupportedQueryRequest;
    }
    var filtered = if (processor.visibility_proven) raw else try filterVisibleSearchResult(alloc, raw, .{
        .ctx = processor.ctx,
        .worker_stop = processor.worker_stop,
        .func = processor.is_visible,
        .filter_many_controlled = processor.filter_visible_many_controlled,
        .filter_many = processor.filter_visible_many,
        .filter_many_ctx = processor.filter_visible_many_ctx,
    });
    var owns_filtered = true;
    errdefer if (owns_filtered) filtered.deinit();
    if (processor.visibility_proven) try (@import("../../../search/query.zig").ExecutionControl{ .worker_stop = processor.worker_stop }).check();
    filtered = try applyStoredSearchPatternFilters(alloc, req, filtered, candidateFilters(processor, chunk_backed));
    try (@import("../../../search/query.zig").ExecutionControl{ .worker_stop = processor.worker_stop }).check();
    if (chunk_backed) {
        // Siblings can share an ordinal, and a literal primary key can
        // coincide with the public spelling of an unrelated artifact.
        try dedupeSearchHitsByMemberIdentity(alloc, &filtered);
    } else {
        try dedupeSearchHitsById(alloc, &filtered);
    }
    if (chunk_backed) {
        owns_filtered = false;
        // Visibility and residual filters have already run. A count needs
        // distinct identities, never projected parents, ancestors or children.
        var shape_req = req;
        if (req.count_only) {
            if (req.return_mode == .member or req.return_mode == .chunk) return stripCountOnlySearchHits(filtered);
            shape_req.limit = 0;
        }
        return reshapeChunkBackedResult(alloc, shape_req, filtered, candidateShaper(processor));
    }
    if (req.count_only) return stripCountOnlySearchHits(filtered);
    return filtered;
}

pub fn postprocessVectorSearchResult(
    alloc: Allocator,
    req: types.SearchRequest,
    raw: types.SearchResult,
    chunk_backed: bool,
    processor: SearchResultPostprocessor,
) !types.SearchResult {
    if (req.hierarchy_group_level == .unit and !chunk_backed) {
        var owned = raw;
        owned.deinit();
        return error.UnsupportedQueryRequest;
    }
    var filtered = try filterVisibleSearchResult(alloc, raw, .{
        .ctx = processor.ctx,
        .func = processor.is_visible,
        .filter_many = processor.filter_visible_many,
        .filter_many_ctx = processor.filter_visible_many_ctx,
    });
    var owns_filtered = true;
    errdefer if (owns_filtered) filtered.deinit();
    // Preserve complete member identity before hierarchy grouping. Raw modes
    // expose each member; source/unit modes subsequently fold all members
    // sharing that hierarchy identity and keep the best relevance score.
    if (req.return_mode == .member or req.return_mode == .chunk or chunk_backed) {
        try dedupeSearchHitsByMemberIdentity(alloc, &filtered);
    } else {
        try dedupeSearchHitsById(alloc, &filtered);
    }
    filtered = try applyStoredSearchPatternFilters(alloc, req, filtered, candidateFilters(processor, chunk_backed));
    if (chunk_backed) {
        owns_filtered = false;
        return reshapeChunkBackedResult(alloc, req, filtered, candidateShaper(processor));
    }
    return filtered;
}

pub fn resolveChunkParentId(
    alloc: Allocator,
    hit: types.SearchHit,
    resolver: ChunkParentResolver,
) ![]u8 {
    if (hit.artifact_ref) |artifact_ref| {
        return try alloc.dupe(u8, artifact_ref.document_id);
    }

    if (try artifact_ids.memberDocumentIdAlloc(alloc, hit.id)) |id| return id;
    // Native text members carry a typed reference or a physical member key.
    // User fields on a primary document cannot change its identity.
    if (hit.native_text_doc_id != null) return alloc.dupe(u8, hit.id);

    const stored = if (hit.stored_data) |stored_data|
        stored_data
    else
        (try resolver.load_stored(resolver.ctx, alloc, hit.id)) orelse return error.StoredDocMissing;
    defer if (hit.stored_data == null) alloc.free(stored);

    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, stored, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return try alloc.dupe(u8, hit.id);
    const parent = parsed.value.object.get("_parent_doc_key") orelse parsed.value.object.get("parent_doc_key") orelse return try alloc.dupe(u8, hit.id);
    if (parent != .string) return error.InvalidChunkArtifact;
    return try alloc.dupe(u8, parent.string);
}

test "source grouping resolves native text primaries without loading or parsing their values" {
    const loader = struct {
        fn load(_: ?*anyopaque, _: Allocator, _: []const u8) anyerror!?[]u8 {
            return error.UnexpectedDocumentRead;
        }
    };
    const a = std.testing.allocator;
    var hit: types.SearchHit = .{ .id = @constCast("primary"), .native_text_doc_id = 0 };
    for ([_]?[]u8{ null, @constCast("{\"parent_doc_key\":\"other\"}"), @constCast("{\"_parent_doc_key\":12}") }) |payload| {
        hit.stored_data = payload;
        const parent = try resolveChunkParentId(a, hit, .{ .ctx = null, .load_stored = loader.load });
        defer a.free(parent);
        try std.testing.expectEqualStrings("primary", parent);
    }
}

test "source grouping trusts a whole document embedding in a mixed page index" {
    const a = std.testing.allocator;
    const loader = struct {
        fn load(_: ?*anyopaque, _: Allocator, _: []const u8) anyerror!?[]u8 {
            return error.UnexpectedDocumentRead;
        }
    };
    var hit: types.SearchHit = .{
        .id = @constCast("doc"),
        .artifact_ref = .{ .kind = .embedding, .name = @constCast("text"), .document_id = @constCast("doc") },
    };
    for ([_]?[]u8{ null, @constCast("{\"parent_doc_key\":\"other\"}") }) |payload| {
        hit.stored_data = payload;
        const parent = try resolveChunkParentId(a, hit, .{ .ctx = null, .load_stored = loader.load });
        defer a.free(parent);
        try std.testing.expectEqualStrings("doc", parent);
    }
}

const ArtifactIdentityMatch = enum {
    /// The hit already carries exactly the resolved artifact.
    same,
    /// The hit carries the embedding it matched, whose source is the resolved
    /// artifact (a dense hit on a chunk): report the source artifact.
    embedding_of_resolved,
};

fn verifyArtifactIdentity(alloc: Allocator, existing: types.ArtifactRef, resolved: types.ArtifactRef) !ArtifactIdentityMatch {
    const b = try artifact_ids.internalKeyForArtifactRefAlloc(alloc, resolved);
    defer alloc.free(b);
    const a = try artifact_ids.internalKeyForArtifactRefAlloc(alloc, existing);
    defer alloc.free(a);
    if (std.mem.eql(u8, a, b)) return .same;
    if (existing.kind == .embedding and resolved.kind != .embedding) if (existing.source) |source| {
        const base = try artifact_ids.internalKeyForArtifactRefAlloc(alloc, .{
            .document_id = existing.document_id,
            .name = source.name,
            .kind = source.kind,
            .chunk_id = source.chunk_id,
            .unit_id = source.unit_id,
            .window_index = source.window_index,
        });
        defer alloc.free(base);
        if (std.mem.eql(u8, base, b)) return .embedding_of_resolved;
    };
    return error.InvalidChunkArtifact;
}

/// Keep a hit's artifact reference when it names the resolved artifact; use
/// the resolved one when the hit carried that artifact's embedding.
fn reconcileArtifactRef(alloc: Allocator, slot: *?types.ArtifactRef, resolved: types.ArtifactRef) !void {
    if (slot.*) |*existing| {
        switch (try verifyArtifactIdentity(alloc, existing.*, resolved)) {
            .same => return,
            .embedding_of_resolved => {
                var replacement = try resolved.clone(alloc);
                // Member hydration computed both revisions for the source
                // artifact (its payload and its producer's state): they
                // describe the reported artifact. Move them across.
                if (replacement.revision) |value| alloc.free(value);
                if (replacement.derivation_revision) |value| alloc.free(value);
                replacement.revision = existing.revision;
                replacement.derivation_revision = existing.derivation_revision;
                existing.revision = null;
                existing.derivation_revision = null;
                existing.deinit(alloc);
                slot.* = replacement;
            },
        }
    } else slot.* = try resolved.clone(alloc);
}

/// The physical key distinguishes an artifact from a document whose literal
/// key is also a public artifact ID. Transfer both owned values in one pass.
fn externalizeInternalIdentity(alloc: Allocator, hit: anytype) !bool {
    var resolved = try artifact_ids.resolvePublicHitIdentityAlloc(alloc, hit.id);
    defer resolved.deinit(alloc);
    const member = resolved.artifact_ref != null;
    if (resolved.artifact_ref) |ref| {
        if (hit.artifact_ref == null) {
            hit.artifact_ref = ref;
            resolved.artifact_ref = null;
        } else try reconcileArtifactRef(alloc, &hit.artifact_ref, ref);
    }
    alloc.free(hit.id);
    hit.id = resolved.id;
    resolved.id = &.{};
    return member;
}

pub fn externalizeSearchHitIdentity(alloc: Allocator, hit: *types.SearchHit) !void {
    if (internal_keys.isInternalUserKey(hit.id)) _ = try externalizeInternalIdentity(alloc, hit);
    for (hit.chunk_hits) |*chunk_hit| {
        // A source-only lexical match is its own evidence. A literal
        // document key may spell an unrelated public artifact ID. Keep
        // its primary identity across every externalization pass.
        if (hit.artifact_ref == null and chunk_hit.artifact_ref == null and std.mem.eql(u8, hit.id, chunk_hit.id)) continue;
        try externalizeChunkHitIdentity(alloc, chunk_hit);
    }
}

fn externalizeChunkHitIdentity(alloc: Allocator, hit: *types.ChunkHit) !void {
    if (internal_keys.isInternalUserKey(hit.id)) {
        if (try externalizeInternalIdentity(alloc, hit)) return;
    } else {
        // A shard may already have externalized a grouped member. Validate
        // its typed reference on subsequent passes. A source match (including
        // a document matched by its own embedding) can have any literal ID.
        const ref = hit.artifact_ref orelse return;
        if (!std.mem.eql(u8, ref.document_id, hit.id)) {
            if (try artifact_ids.decodeArtifactPublicIdAlloc(alloc, hit.id)) |decoded| {
                var public = decoded;
                defer public.deinit(alloc);
                return reconcileArtifactRef(alloc, &hit.artifact_ref, public);
            }
        }
    }
    if (hit.artifact_ref) |*ref| ref.deinit(alloc);
    hit.artifact_ref = null;
}

fn loadStoredForVisibleHit(
    ctx: ?*anyopaque,
    alloc: Allocator,
    key: []const u8,
) anyerror!?[]u8 {
    const evaluator: *const SearchHitVisibilityEvaluator = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
    return try evaluator.load_stored(evaluator.ctx, alloc, key);
}

const TestStoredLoader = struct {
    single_calls: usize = 0,
    many_calls: usize = 0,
    resolve_calls: usize = 0,
    doc_id_resolve_calls: usize = 0,
    seen_generation: ?u64 = null,

    fn loadStored(ctx: ?*anyopaque, alloc: Allocator, key: []const u8) !?[]u8 {
        const loader: *TestStoredLoader = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
        loader.single_calls += 1;
        if (std.mem.eql(u8, key, "doc:a")) return try alloc.dupe(u8, "{\"title\":\"alpha\"}");
        if (std.mem.eql(u8, key, "doc:b")) return try alloc.dupe(u8, "{\"title\":\"beta\"}");
        return null;
    }

    fn loadManyStored(ctx: ?*anyopaque, alloc: Allocator, keys: []const []const u8) ![]?[]u8 {
        const loader: *TestStoredLoader = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
        loader.many_calls += 1;
        const values = try alloc.alloc(?[]u8, keys.len);
        errdefer {
            for (values) |value| if (value) |bytes| alloc.free(bytes);
            alloc.free(values);
        }
        for (keys, 0..) |key, i| {
            values[i] = try loadStored(ctx, alloc, key);
            loader.single_calls -= 1;
        }
        return values;
    }

    fn resolveDocSetDocIds(
        ctx: ?*anyopaque,
        alloc: Allocator,
        set: *const doc_set.ResolvedDocSet,
        generation: ?u64,
    ) !?[]const []const u8 {
        const loader: *TestStoredLoader = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
        loader.resolve_calls += 1;
        loader.seen_generation = generation;
        var out = std.ArrayListUnmanaged([]const u8).empty;
        errdefer {
            for (out.items) |id| alloc.free(@constCast(id));
            out.deinit(alloc);
        }
        switch (set.*) {
            .ordinals => |ordinals| {
                for (ordinals) |ordinal| {
                    const id: []const u8 = switch (ordinal) {
                        1 => "doc:a",
                        2 => "doc:b",
                        3 => "doc:c",
                        else => return error.InvalidArgument,
                    };
                    try out.append(alloc, try alloc.dupe(u8, id));
                }
                return try out.toOwnedSlice(alloc);
            },
            else => return null,
        }
    }

    fn resolveDocSetDocIdsUnsupported(
        ctx: ?*anyopaque,
        _: Allocator,
        _: *const doc_set.ResolvedDocSet,
        _: ?u64,
    ) !?[]const []const u8 {
        const loader: *TestStoredLoader = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
        loader.resolve_calls += 1;
        return null;
    }

    fn resolveDocIdsToDocSet(
        ctx: ?*anyopaque,
        alloc: Allocator,
        doc_ids: []const []const u8,
        generation: ?u64,
    ) !doc_set.ResolvedDocSet {
        const loader: *TestStoredLoader = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
        loader.doc_id_resolve_calls += 1;
        loader.seen_generation = generation;
        var ordinals = std.ArrayListUnmanaged(doc_set.DocOrdinal).empty;
        defer ordinals.deinit(alloc);
        for (doc_ids) |doc_id| {
            const ordinal: doc_set.DocOrdinal = if (std.mem.eql(u8, doc_id, "doc:a"))
                1
            else if (std.mem.eql(u8, doc_id, "doc:b"))
                2
            else if (std.mem.eql(u8, doc_id, "doc:c"))
                3
            else
                return try doc_set.cloneDocKeysAlloc(alloc, doc_ids);
            try ordinals.append(alloc, ordinal);
        }
        return try doc_set.fromOrdinalsAlloc(alloc, ordinals.items);
    }
};

test "dedupeSearchHitsById uses ordinals when hit page is complete" {
    const alloc = std.testing.allocator;

    var result = types.SearchResult{
        .alloc = alloc,
        .hits = try alloc.alloc(types.SearchHit, 3),
        .total_hits = 3,
    };
    defer result.deinit();

    result.hits[0] = .{
        .id = try alloc.dupe(u8, "doc:a"),
        .doc_ordinal = 1,
    };
    result.hits[1] = .{
        .id = try alloc.dupe(u8, "alias:a"),
        .doc_ordinal = 1,
    };
    result.hits[2] = .{
        .id = try alloc.dupe(u8, "doc:b"),
        .doc_ordinal = 2,
    };

    try dedupeSearchHitsById(alloc, &result);

    try std.testing.expectEqual(@as(u32, 2), result.total_hits);
    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
    try std.testing.expectEqualStrings("doc:a", result.hits[0].id);
    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 1), result.hits[0].doc_ordinal);
    try std.testing.expectEqualStrings("doc:b", result.hits[1].id);
    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 2), result.hits[1].doc_ordinal);
}

test "dropSearchHitsWithMissingStoredData drops orphaned postings and rewrites total_hits" {
    const alloc = std.testing.allocator;

    var result = types.SearchResult{
        .alloc = alloc,
        .hits = try alloc.alloc(types.SearchHit, 3),
        .total_hits = 3,
    };
    defer result.deinit();
    result.hits[0] = .{ .id = try alloc.dupe(u8, "doc:a"), .stored_data = try alloc.dupe(u8, "{}") };
    // Issue #929: the posting for doc:b survived an orphaned chunk delete
    // but its stored row is gone, so the hydration pass leaves stored_data
    // null for it.
    result.hits[1] = .{ .id = try alloc.dupe(u8, "doc:b"), .stored_data = null };
    result.hits[2] = .{ .id = try alloc.dupe(u8, "doc:c"), .stored_data = try alloc.dupe(u8, "{}") };

    const dropped = try dropSearchHitsWithMissingStoredData(alloc, &result);

    try std.testing.expectEqual(@as(usize, 1), dropped);
    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
    try std.testing.expectEqual(@as(u32, 2), result.total_hits);
    try std.testing.expectEqual(types.TotalHitsRelation.exact, result.total_hits_relation);
    try std.testing.expectEqualStrings("doc:a", result.hits[0].id);
    try std.testing.expectEqualStrings("doc:c", result.hits[1].id);
}

test "dropSearchHitsWithMissingStoredData is a no-op when nothing is missing" {
    const alloc = std.testing.allocator;

    var result = types.SearchResult{
        .alloc = alloc,
        .hits = try alloc.alloc(types.SearchHit, 2),
        .total_hits = 2,
    };
    defer result.deinit();
    result.hits[0] = .{ .id = try alloc.dupe(u8, "doc:a"), .stored_data = try alloc.dupe(u8, "{}") };
    result.hits[1] = .{ .id = try alloc.dupe(u8, "doc:b"), .stored_data = try alloc.dupe(u8, "{}") };
    const hits_ptr = result.hits.ptr;

    const dropped = try dropSearchHitsWithMissingStoredData(alloc, &result);

    try std.testing.expectEqual(@as(usize, 0), dropped);
    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
    try std.testing.expectEqual(@as(u32, 2), result.total_hits);
    try std.testing.expectEqual(hits_ptr, result.hits.ptr);
}

test "dropSearchHitsWithMissingStoredData keeps an approximate total approximate" {
    const alloc = std.testing.allocator;

    var result = types.SearchResult{
        .alloc = alloc,
        .hits = try alloc.alloc(types.SearchHit, 2),
        .total_hits = 100,
        .total_hits_relation = .gte,
    };
    defer result.deinit();
    result.hits[0] = .{ .id = try alloc.dupe(u8, "doc:a"), .stored_data = null };
    result.hits[1] = .{ .id = try alloc.dupe(u8, "doc:b"), .stored_data = try alloc.dupe(u8, "{}") };

    const dropped = try dropSearchHitsWithMissingStoredData(alloc, &result);

    try std.testing.expectEqual(@as(usize, 1), dropped);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqual(types.TotalHitsRelation.gte, result.total_hits_relation);
}

test "exact-id dedupe preserves distinct chunks sharing a parent ordinal" {
    const alloc = std.testing.allocator;
    var result = types.SearchResult{
        .alloc = alloc,
        .hits = try alloc.alloc(types.SearchHit, 3),
        .total_hits = 3,
    };
    defer result.deinit();
    result.hits[0] = .{ .id = try alloc.dupe(u8, "chunk:0"), .doc_ordinal = 1 };
    result.hits[1] = .{ .id = try alloc.dupe(u8, "chunk:1"), .doc_ordinal = 1 };
    result.hits[2] = .{ .id = try alloc.dupe(u8, "chunk:0"), .doc_ordinal = 1 };

    try dedupeSearchHitsByExactId(alloc, &result);

    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
    try std.testing.expectEqualStrings("chunk:0", result.hits[0].id);
    try std.testing.expectEqualStrings("chunk:1", result.hits[1].id);
}

test "vector dedupe preserves the highest-ranked source artifact" {
    const alloc = std.testing.allocator;
    var result = types.SearchResult{
        .alloc = alloc,
        .hits = try alloc.alloc(types.SearchHit, 2),
        .total_hits = 2,
    };
    defer result.deinit();
    result.hits[0] = .{
        .id = try alloc.dupe(u8, "doc:a"),
        .score = 0.9,
        .artifact_ref = .{
            .document_id = try alloc.dupe(u8, "doc:a"),
            .name = try alloc.dupe(u8, "title_dense_v1"),
            .kind = .embedding,
        },
    };
    result.hits[1] = .{
        .id = try alloc.dupe(u8, "doc:a"),
        .score = 0.8,
        .artifact_ref = .{
            .document_id = try alloc.dupe(u8, "doc:a"),
            .name = try alloc.dupe(u8, "body_dense_v1"),
            .kind = .embedding,
        },
    };

    try dedupeSearchHitsById(alloc, &result);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqualStrings("title_dense_v1", result.hits[0].artifact_ref.?.name);
}

test "vector member mode preserves document members from distinct embedding artifacts" {
    const alloc = std.testing.allocator;
    var hits = try alloc.alloc(types.SearchHit, 3);
    hits[0] = .{
        .id = try alloc.dupe(u8, "doc:a"),
        .doc_ordinal = 1,
        .score = 0.9,
        .artifact_ref = .{
            .document_id = try alloc.dupe(u8, "doc:a"),
            .name = try alloc.dupe(u8, "title_dense_v1"),
            .kind = .embedding,
        },
    };
    hits[1] = .{
        .id = try alloc.dupe(u8, "doc:a"),
        .doc_ordinal = 1,
        .score = 0.8,
        .artifact_ref = .{
            .document_id = try alloc.dupe(u8, "doc:a"),
            .name = try alloc.dupe(u8, "summary_dense_v1"),
            .kind = .embedding,
        },
    };
    // Repeated delivery of the same backend member remains idempotent.
    hits[2] = try hits[1].clone(alloc);

    var loader = TestStoredLoader{};
    var result = try postprocessVectorSearchResult(alloc, .{
        .return_mode = .member,
    }, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 3,
    }, false, .{
        .ctx = &loader,
        .is_visible = TestPostprocessor.isVisible,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
        .load_parent_stored = TestChunkParentShaper.loadParentStored,
        .load_stored = TestStoredLoader.loadStored,
        .load_many_stored = TestStoredLoader.loadManyStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
    try std.testing.expectEqual(@as(u32, 2), result.total_hits);
    try std.testing.expectEqualStrings("title_dense_v1", result.hits[0].artifact_ref.?.name);
    try std.testing.expectEqualStrings("summary_dense_v1", result.hits[1].artifact_ref.?.name);
}

test "applyStoredSearchPatternFilters skips stored loads for doc_id-only filters" {
    const alloc = std.testing.allocator;

    var hits = try alloc.alloc(types.SearchHit, 2);
    hits[0] = .{ .id = try alloc.dupe(u8, "doc:a") };
    hits[1] = .{ .id = try alloc.dupe(u8, "doc:b") };

    var loader = TestStoredLoader{};
    var result = try applyStoredSearchPatternFilters(alloc, .{
        .filter_query_json = "{\"doc_id\":{\"ids\":[\"doc:b\"]}}",
    }, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 2,
    }, .{
        .ctx = &loader,
        .load_stored = TestStoredLoader.loadStored,
        .load_many_stored = TestStoredLoader.loadManyStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 0), loader.single_calls);
    try std.testing.expectEqual(@as(usize, 0), loader.many_calls);
    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqualStrings("doc:b", result.hits[0].id);
}

test "optional numeric range result membership keeps exceptional keys without reverse projection" {
    const alloc = std.testing.allocator;
    const Harness = struct {
        calls: usize = 0,
        fn failReverse(_: ?*anyopaque, _: Allocator, _: *const doc_set.ResolvedDocSet, _: ?u64) anyerror!?[]const []const u8 {
            return error.UnexpectedReverseProjection;
        }

        fn resolve(ctx: ?*anyopaque, a: Allocator, keys: []const []const u8, _: ?u64) anyerror!doc_set.ResolvedDocSet {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.calls += 1;
            try std.testing.expectEqualSlices(u8, "recoverable", keys[0]);
            return try doc_set.fromOrdinalsAlloc(a, &.{7});
        }
    };
    var primary = try doc_set.fromOrdinalsAlloc(alloc, &.{ 4, 7 });
    defer primary.deinit(alloc);
    var legacy = try doc_set.cloneDocKeysAlloc(alloc, &.{"legacy"});
    defer legacy.deinit(alloc);
    const hits: []const types.SearchHit = &.{
        .{ .id = @constCast("legacy") },
        .{ .id = @constCast("recoverable") },
        .{ .id = @constCast("mapped"), .doc_ordinal = 4 },
    };
    var membership = try patternKeyMembershipAlloc(alloc, &legacy, .{});
    defer membership.deinit(alloc);
    var memo: PatternOrdinalMemo = .{};
    defer memo.deinit(alloc);
    var harness: Harness = .{};
    const executor: StoredPatternFilterExecutor = .{
        .ctx = &harness,
        .load_stored = TestStoredLoader.loadStored,
        .resolve_doc_set_doc_ids = Harness.failReverse,
        .resolve_doc_ids_to_doc_set = Harness.resolve,
    };
    for (0..2) |_| {
        var resolved = try resolvePatternDocIdsAlloc(alloc, &primary, &membership, hits, null, null, executor, null, &memo, .{});
        defer resolved.deinit(alloc);
        try std.testing.expect(resolved.contains(hits[1].doc_ordinal, hits[1].id));
        try std.testing.expect(resolved.contains(hits[2].doc_ordinal, hits[2].id));
    }
    try std.testing.expectEqual(@as(usize, 1), harness.calls);
}

test "optional numeric range skips reverse exclusions for rejected hits" {
    const alloc = std.testing.allocator;
    const Harness = struct {
        fn failReverse(_: ?*anyopaque, _: Allocator, _: *const doc_set.ResolvedDocSet, _: ?u64) anyerror!?[]const []const u8 {
            return error.UnexpectedReverseProjection;
        }
    };
    var filter = doc_set.ResolvedDocFilter{ .include = try doc_set.cloneDocKeysAlloc(alloc, &.{"allowed"}) };
    defer filter.deinit(alloc);
    filter.exclude = try doc_set.fromOrdinalsAlloc(alloc, &.{9});
    var raw = types.SearchResult{ .alloc = alloc, .hits = &.{}, .total_hits = 1 };
    errdefer raw.deinit();
    const key = try alloc.dupe(u8, "rejected");
    const hits = alloc.alloc(types.SearchHit, 1) catch |err| {
        alloc.free(key);
        return err;
    };
    hits[0] = .{ .id = key };
    raw.hits = hits;
    var result = try applyStoredSearchPatternFilters(alloc, .{ .resolved_doc_filter = &filter }, raw, .{
        .ctx = null,
        .load_stored = TestStoredLoader.loadStored,
        .resolve_doc_set_doc_ids = Harness.failReverse,
    });
    defer result.deinit();
    raw.hits = &.{};
    try std.testing.expectEqual(@as(usize, 0), result.hits.len);
}

test "optional numeric range applies legacy exclusions before reverse inclusion" {
    const alloc = std.testing.allocator;
    const Harness = struct {
        fn failReverse(_: ?*anyopaque, _: Allocator, _: *const doc_set.ResolvedDocSet, _: ?u64) anyerror!?[]const []const u8 {
            return error.UnexpectedReverseProjection;
        }
    };
    var filter = doc_set.ResolvedDocFilter{ .include = try doc_set.fromOrdinalsAlloc(alloc, &.{7}) };
    defer filter.deinit(alloc);
    filter.exclude = try doc_set.fromOrdinalsAlloc(alloc, &.{9});
    filter.legacy_exclude = try doc_set.cloneDocKeysAlloc(alloc, &.{"rejected"});
    var raw = types.SearchResult{ .alloc = alloc, .hits = &.{}, .total_hits = 1 };
    errdefer raw.deinit();
    const key = try alloc.dupe(u8, "rejected");
    const hits = alloc.alloc(types.SearchHit, 1) catch |err| {
        alloc.free(key);
        return err;
    };
    hits[0] = .{ .id = key };
    raw.hits = hits;
    var result = try applyStoredSearchPatternFilters(alloc, .{ .resolved_doc_filter = &filter }, raw, .{
        .ctx = null,
        .load_stored = TestStoredLoader.loadStored,
        .resolve_doc_set_doc_ids = Harness.failReverse,
    });
    defer result.deinit();
    raw.hits = &.{};
    try std.testing.expectEqual(@as(usize, 0), result.hits.len);
}

test "applyStoredSearchPatternFilters applies native doc id constraints without stored loads" {
    const alloc = std.testing.allocator;

    var hits = try alloc.alloc(types.SearchHit, 3);
    hits[0] = .{ .id = try alloc.dupe(u8, "doc:a") };
    hits[1] = .{ .id = try alloc.dupe(u8, "doc:b") };
    hits[2] = .{ .id = try alloc.dupe(u8, "doc:c") };

    var loader = TestStoredLoader{};
    var result = try applyStoredSearchPatternFilters(alloc, .{
        .filter_doc_ids = &.{ "doc:a", "doc:b" },
        .filter_doc_ids_positive = true,
        .exclude_doc_ids = &.{"doc:a"},
    }, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 3,
    }, .{
        .ctx = &loader,
        .load_stored = TestStoredLoader.loadStored,
        .load_many_stored = TestStoredLoader.loadManyStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 0), loader.single_calls);
    try std.testing.expectEqual(@as(usize, 0), loader.many_calls);
    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqualStrings("doc:b", result.hits[0].id);
}

test "applyStoredSearchPatternFilters resolves native doc id constraints to hit ordinals" {
    const alloc = std.testing.allocator;

    var hits = try alloc.alloc(types.SearchHit, 3);
    hits[0] = .{ .id = try alloc.dupe(u8, "doc:a"), .doc_ordinal = 1 };
    hits[1] = .{ .id = try alloc.dupe(u8, "doc:b"), .doc_ordinal = 2 };
    hits[2] = .{ .id = try alloc.dupe(u8, "doc:c"), .doc_ordinal = 3 };

    var loader = TestStoredLoader{};
    var result = try applyStoredSearchPatternFilters(alloc, .{
        .filter_doc_ids = &.{ "doc:a", "doc:b" },
        .filter_doc_ids_positive = true,
        .exclude_doc_ids = &.{"doc:a"},
        .identity_read_generation = 9,
    }, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 3,
    }, .{
        .ctx = &loader,
        .load_stored = TestStoredLoader.loadStored,
        .load_many_stored = TestStoredLoader.loadManyStored,
        .resolve_doc_set_doc_ids = TestStoredLoader.resolveDocSetDocIdsUnsupported,
        .resolve_doc_ids_to_doc_set = TestStoredLoader.resolveDocIdsToDocSet,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 0), loader.single_calls);
    try std.testing.expectEqual(@as(usize, 0), loader.many_calls);
    try std.testing.expectEqual(@as(usize, 0), loader.resolve_calls);
    try std.testing.expectEqual(@as(usize, 2), loader.doc_id_resolve_calls);
    try std.testing.expectEqual(@as(?u64, 9), loader.seen_generation);
    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqualStrings("doc:b", result.hits[0].id);
}

test "applyStoredSearchPatternFilters applies resolved doc filters without stored loads" {
    const alloc = std.testing.allocator;

    var hits = try alloc.alloc(types.SearchHit, 3);
    hits[0] = .{ .id = try alloc.dupe(u8, "doc:a") };
    hits[1] = .{ .id = try alloc.dupe(u8, "doc:b") };
    hits[2] = .{ .id = try alloc.dupe(u8, "doc:c") };

    var filter = doc_set.ResolvedDocFilter{
        .include = try doc_set.fromOrdinalsAlloc(alloc, &.{ 1, 2 }),
        .exclude = try doc_set.fromOrdinalsAlloc(alloc, &.{1}),
    };
    defer filter.deinit(alloc);

    var loader = TestStoredLoader{};
    var result = try applyStoredSearchPatternFilters(alloc, .{
        .resolved_doc_filter = &filter,
        .identity_read_generation = 7,
    }, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 3,
    }, .{
        .ctx = &loader,
        .load_stored = TestStoredLoader.loadStored,
        .load_many_stored = TestStoredLoader.loadManyStored,
        .resolve_doc_set_doc_ids = TestStoredLoader.resolveDocSetDocIds,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 0), loader.single_calls);
    try std.testing.expectEqual(@as(usize, 0), loader.many_calls);
    try std.testing.expectEqual(@as(usize, 2), loader.resolve_calls);
    try std.testing.expectEqual(@as(?u64, 7), loader.seen_generation);
    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqualStrings("doc:b", result.hits[0].id);
}

test "applyStoredSearchPatternFilters keeps shared source gates compact for native members" {
    const Harness = struct {
        fn parent(_: ?*anyopaque, a: Allocator, hit: types.SearchHit) ![]u8 {
            return resolveChunkParentId(a, hit, .{ .ctx = null, .load_stored = TestStoredLoader.loadStored });
        }
        fn forward(_: ?*anyopaque, a: Allocator, keys: []const []const u8, _: ?u64) !doc_set.ResolvedDocSet {
            try std.testing.expectEqual(1, keys.len);
            try std.testing.expectEqualStrings("source", keys[0]);
            return doc_set.fromOrdinalsAlloc(a, &.{9});
        }
    };
    const count = 4096;
    for ([_]doc_set.ResolvedDocSet{ .{ .doc_keys = &.{"source"} }, .{ .ordinals = &.{9} } }) |gate| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const hits = try a.alloc(types.SearchHit, count);
        for (hits, 0..) |*hit, i| {
            hit.* = .{
                .id = try std.fmt.allocPrint(a, "af1:chunk:c291cmNl:cGFydHM:{d}", .{i}),
                .native_text_doc_id = @intCast(i),
                .doc_ordinal = if (i % 2 == 0) 9 else null,
                .artifact_ref = .{ .kind = .chunk, .document_id = try a.dupe(u8, "source"), .name = try a.dupe(u8, "parts"), .chunk_id = @intCast(i) },
            };
        }
        var budget = @import("../../lite/test_allocator.zig").BudgetAllocator{ .backing = std.testing.allocator };
        const filter = doc_set.ResolvedDocFilter{ .include = gate };
        var result = try applyStoredSearchPatternFilters(budget.allocator(), .{
            .return_mode = .member,
            .resolved_doc_filter = &filter,
        }, .{ .alloc = a, .hits = hits, .total_hits = count }, .{
            .ctx = null,
            .load_stored = TestStoredLoader.loadStored,
            .resolve_parent_id = Harness.parent,
            .load_parent_stored = TestChunkParentShaper.loadParentStored,
            .resolve_doc_ids_to_doc_set = Harness.forward,
        });
        defer result.deinit();
        try std.testing.expectEqual(count, result.hits.len);
        try std.testing.expectEqual(hits.ptr, result.hits.ptr);
        // Gates can borrow the typed source and filter in place with one
        // decision per hit, even when some ordinals need to be recovered.
        try std.testing.expectEqual(0, budget.live);
        try std.testing.expect(budget.peak < 128 * 1024);
        try std.testing.expect(budget.alloc_calls < 128);
    }
}

test "applyStoredSearchPatternFilters keeps shared source identities distinct when public IDs collide" {
    const Harness = struct {
        const literal = "af1:chunk:c291cmNl:cGFydHM:0";
        const Mode = enum { forward, reverse, keys, legacy };

        fn parent(_: ?*anyopaque, a: Allocator, hit: types.SearchHit) ![]u8 {
            return resolveChunkParentId(a, hit, .{ .ctx = null, .load_stored = TestStoredLoader.loadStored });
        }

        fn forward(_: ?*anyopaque, a: Allocator, keys: []const []const u8, _: ?u64) !doc_set.ResolvedDocSet {
            return doc_set.fromOrdinalsAlloc(a, if (std.mem.eql(u8, keys[0], literal)) &.{7} else &.{9});
        }

        fn reverse(_: ?*anyopaque, a: Allocator, set: *const doc_set.ResolvedDocSet, _: ?u64) !?[]const []const u8 {
            const keys = try doc_set.cloneDocKeysAlloc(a, if (set.containsOrdinal(7)) &.{literal} else &.{"source"});
            return keys.doc_keys;
        }

        fn run(a: Allocator, mode: Mode, exclude: bool, select_member: bool) !void {
            var raw: types.SearchResult = .{ .alloc = a, .hits = &.{}, .total_hits = 2 };
            errdefer raw.deinit();
            raw.hits = try a.alloc(types.SearchHit, 2);
            @memset(raw.hits, .{ .id = &.{} });
            for (raw.hits, 0..) |*hit, i| {
                hit.id = try a.dupe(u8, literal);
                hit.native_text_doc_id = @intCast(i);
            }
            raw.hits[1].artifact_ref = (try artifact_ids.decodeArtifactPublicIdAlloc(a, literal)).?;
            const keys: doc_set.ResolvedDocSet = .{ .doc_keys = if (select_member) &.{"source"} else &.{literal} };
            const gate: doc_set.ResolvedDocSet = switch (mode) {
                .forward, .reverse => .{ .ordinals = if (select_member) &.{9} else &.{7} },
                .keys => keys,
                .legacy => .none,
            };
            var filter = doc_set.ResolvedDocFilter{};
            if (exclude) filter.exclude = gate else filter.include = gate;
            if (mode == .legacy) {
                if (exclude) filter.legacy_exclude = keys else filter.legacy_include = keys;
            }
            var result = try applyStoredSearchPatternFilters(a, .{
                .return_mode = .member,
                .resolved_doc_filter = &filter,
            }, raw, .{
                .ctx = null,
                .load_stored = TestStoredLoader.loadStored,
                .resolve_parent_id = parent,
                .load_parent_stored = TestChunkParentShaper.loadParentStored,
                .resolve_doc_ids_to_doc_set = if (mode == .forward) forward else null,
                .resolve_doc_set_doc_ids = if (mode == .reverse) reverse else null,
            });
            raw.hits = &.{};
            defer result.deinit();
            try std.testing.expectEqual(1, result.total_hits);
            try std.testing.expectEqual(1, result.hits.len);
            try std.testing.expectEqual(select_member != exclude, result.hits[0].artifact_ref != null);

            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            var compiled = (try CountSourceFilter.init(arena.allocator(), .{ .resolved_doc_filter = &filter }, .{})).?;
            const rows = [_]CountSourceFilter.Row{
                .{ .id = literal },                   .{ .id = "source" },
                .{ .id = literal, .doc_ordinal = 7 }, .{ .id = "source", .doc_ordinal = 9 },
            };
            var keep = [_]bool{ true, true, true, true };
            try compiled.apply(a, &rows, &keep, null, .{
                .ctx = null,
                .resolve_doc_ids_to_doc_set = if (mode == .forward) forward else null,
                .resolve_doc_set_doc_ids = if (mode == .reverse) reverse else null,
            }, .{});
            const selected = select_member != exclude;
            try std.testing.expectEqualSlices(bool, &.{ !selected, selected, !selected, selected }, &keep);
        }
    };
    inline for (std.meta.tags(Harness.Mode)) |mode| {
        for ([_]bool{ true, false }) |exclude| {
            for ([_]bool{ true, false }) |member| try Harness.run(std.testing.allocator, mode, exclude, member);
        }
    }
    // Arena padding and in-place growth must not change the failure
    // index as the backing allocator reuses blocks between runs.
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{ Harness.Mode.reverse, false, true });
}

test "applyStoredSearchPatternFilters advances reverse membership once across count windows" {
    const Harness = struct {
        projected: usize = 0,
        fn reverse(ctx: ?*anyopaque, alloc: Allocator, set: *const doc_set.ResolvedDocSet, _: ?u64) !?[]const []const u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.projected += set.ordinals.len;
            try std.testing.expect(set.ordinals.len <= 256);
            var keys: std.ArrayListUnmanaged([]const u8) = .empty;
            errdefer {
                for (keys.items) |key| alloc.free(key);
                keys.deinit(alloc);
            }
            try keys.ensureTotalCapacity(alloc, set.ordinals.len);
            for (set.ordinals) |ordinal| keys.appendAssumeCapacity(try std.fmt.allocPrint(alloc, "source-{d}", .{ordinal}));
            return try keys.toOwnedSlice(alloc);
        }
    };
    const a = std.testing.allocator;
    var ordinals: [513]doc_set.DocOrdinal = undefined;
    for (&ordinals, 1..) |*slot, i| slot.* = @intCast(i);
    var bitmap = @import("../../../encoding/roaring.zig").RoaringBitmap.init(a);
    defer bitmap.deinit();
    try bitmap.addSortedAscending(&ordinals);
    for ([_]doc_set.ResolvedDocSet{ .{ .ordinals = &ordinals }, .{ .ordinal_bitmap = bitmap } }) |set| {
        const by_source = doc_set.ResolvedDocFilter{ .include = set };
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var filter = (try CountSourceFilter.init(arena.allocator(), .{ .resolved_doc_filter = &by_source }, .{})).?;
        var harness = Harness{};
        const executor: CountSourceFilter.Resolver = .{ .ctx = &harness, .resolve_doc_ids_to_doc_set = null, .resolve_doc_set_doc_ids = Harness.reverse };
        for ([_][]const u8{ "source-1", "source-3", "source-500", "source-1", "absent", "source-513" }, [_]usize{ 256, 256, 512, 512, 513, 513 }) |key, probes| {
            var keep = [_]bool{true};
            try filter.apply(a, &.{.{ .id = key }}, &keep, null, executor, .{});
            try std.testing.expectEqual(!std.mem.eql(u8, key, "absent"), keep[0]);
            try std.testing.expectEqual(probes, harness.projected);
        }
    }
}

test "applyStoredSearchPatternFilters uses hit ordinals for resolved doc filters" {
    const alloc = std.testing.allocator;

    var hits = try alloc.alloc(types.SearchHit, 3);
    hits[0] = .{ .id = try alloc.dupe(u8, "doc:a"), .doc_ordinal = 1 };
    hits[1] = .{ .id = try alloc.dupe(u8, "doc:b"), .doc_ordinal = 2 };
    hits[2] = .{ .id = try alloc.dupe(u8, "doc:c"), .doc_ordinal = 3 };

    var filter = doc_set.ResolvedDocFilter{
        .include = try doc_set.fromOrdinalsAlloc(alloc, &.{ 1, 2 }),
        .exclude = try doc_set.fromOrdinalsAlloc(alloc, &.{1}),
    };
    defer filter.deinit(alloc);

    var loader = TestStoredLoader{};
    var result = try applyStoredSearchPatternFilters(alloc, .{
        .resolved_doc_filter = &filter,
    }, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 3,
    }, .{
        .ctx = &loader,
        .load_stored = TestStoredLoader.loadStored,
        .load_many_stored = TestStoredLoader.loadManyStored,
        .resolve_doc_set_doc_ids = TestStoredLoader.resolveDocSetDocIdsUnsupported,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 0), loader.single_calls);
    try std.testing.expectEqual(@as(usize, 0), loader.many_calls);
    try std.testing.expectEqual(@as(usize, 0), loader.resolve_calls);
    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqualStrings("doc:b", result.hits[0].id);
}

test "applyStoredSearchPatternFilters fails closed without resolved ordinal projection" {
    const alloc = std.testing.allocator;

    var hits = try alloc.alloc(types.SearchHit, 2);
    hits[0] = .{ .id = try alloc.dupe(u8, "doc:a") };
    hits[1] = .{ .id = try alloc.dupe(u8, "doc:b") };

    var filter = doc_set.ResolvedDocFilter{
        .include = try doc_set.fromOrdinalsAlloc(alloc, &.{1}),
    };
    defer filter.deinit(alloc);

    var loader = TestStoredLoader{};
    var result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 2,
    };
    errdefer result.deinit();

    try std.testing.expectError(error.UnsupportedQueryRequest, applyStoredSearchPatternFilters(alloc, .{
        .resolved_doc_filter = &filter,
    }, result, .{
        .ctx = &loader,
        .load_stored = TestStoredLoader.loadStored,
        .load_many_stored = TestStoredLoader.loadManyStored,
    }));
    result.deinit();

    try std.testing.expectEqual(@as(usize, 0), loader.single_calls);
    try std.testing.expectEqual(@as(usize, 0), loader.many_calls);
    try std.testing.expectEqual(@as(usize, 0), loader.resolve_calls);
}

test "applyStoredSearchPatternFilters fails closed when ordinal projection is unsupported" {
    const alloc = std.testing.allocator;

    var hits = try alloc.alloc(types.SearchHit, 2);
    hits[0] = .{ .id = try alloc.dupe(u8, "doc:a") };
    hits[1] = .{ .id = try alloc.dupe(u8, "doc:b") };

    var filter = doc_set.ResolvedDocFilter{
        .exclude = try doc_set.fromOrdinalsAlloc(alloc, &.{1}),
    };
    defer filter.deinit(alloc);

    var loader = TestStoredLoader{};
    var result = types.SearchResult{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 2,
    };
    errdefer result.deinit();

    try std.testing.expectError(error.UnsupportedQueryRequest, applyStoredSearchPatternFilters(alloc, .{
        .resolved_doc_filter = &filter,
    }, result, .{
        .ctx = &loader,
        .load_stored = TestStoredLoader.loadStored,
        .load_many_stored = TestStoredLoader.loadManyStored,
        .resolve_doc_set_doc_ids = TestStoredLoader.resolveDocSetDocIdsUnsupported,
    }));
    result.deinit();

    try std.testing.expectEqual(@as(usize, 0), loader.single_calls);
    try std.testing.expectEqual(@as(usize, 0), loader.many_calls);
    try std.testing.expectEqual(@as(usize, 1), loader.resolve_calls);
}

test "applyStoredSearchPatternFilters batch-loads only missing stored docs" {
    const alloc = std.testing.allocator;

    var hits = try alloc.alloc(types.SearchHit, 2);
    hits[0] = .{
        .id = try alloc.dupe(u8, "doc:a"),
        .stored_data = try alloc.dupe(u8, "{\"title\":\"alpha\"}"),
    };
    hits[1] = .{ .id = try alloc.dupe(u8, "doc:b") };

    var loader = TestStoredLoader{};
    var result = try applyStoredSearchPatternFilters(alloc, .{
        .filter_query_json = "{\"term\":{\"title\":\"beta\"}}",
    }, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 2,
    }, .{
        .ctx = &loader,
        .load_stored = TestStoredLoader.loadStored,
        .load_many_stored = TestStoredLoader.loadManyStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 0), loader.single_calls);
    try std.testing.expectEqual(@as(usize, 1), loader.many_calls);
    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqual(types.TotalHitsRelation.exact, result.total_hits_relation);
    try std.testing.expectEqualStrings("doc:b", result.hits[0].id);
}

test "applyStoredSearchPatternFilters reports lower-bound total for filtered page window" {
    const alloc = std.testing.allocator;

    // An unresolved predicate cannot certify unseen matches, even when the
    // whole materialized page passes. Its total must remain a lower bound.
    for ([_][]const u8{ "{\"title\":\"alpha\"}", "{\"title\":\"beta\"}" }, 1..) |first_document, kept| {
        var hits = try alloc.alloc(types.SearchHit, 2);
        hits[0] = .{
            .id = try alloc.dupe(u8, "doc:a"),
            .stored_data = try alloc.dupe(u8, first_document),
        };
        hits[1] = .{
            .id = try alloc.dupe(u8, "doc:b"),
            .stored_data = try alloc.dupe(u8, "{\"title\":\"beta\"}"),
        };

        var loader = TestStoredLoader{};
        var result = try applyStoredSearchPatternFilters(alloc, .{
            .filter_query_json = "{\"term\":{\"title\":\"beta\"}}",
        }, .{
            .alloc = alloc,
            .hits = hits,
            .total_hits = 10,
            .total_hits_relation = .exact,
        }, .{
            .ctx = &loader,
            .load_stored = TestStoredLoader.loadStored,
            .load_many_stored = TestStoredLoader.loadManyStored,
        });
        defer result.deinit();

        try std.testing.expectEqual(@as(u32, @intCast(kept)), result.total_hits);
        try std.testing.expectEqual(types.TotalHitsRelation.gte, result.total_hits_relation);
        try std.testing.expectEqualStrings("doc:b", result.hits[kept - 1].id);
    }
}

const TestParentFieldFilterLoader = struct {
    load_stored_calls: usize = 0,
    load_parent_calls: usize = 0,

    fn resolveParentId(_: ?*anyopaque, alloc: Allocator, hit: types.SearchHit) ![]u8 {
        const sep = std.mem.indexOfScalar(u8, hit.id, '#') orelse return error.InvalidChunkArtifact;
        return try alloc.dupe(u8, hit.id[0..sep]);
    }

    fn loadParentStored(ctx: ?*anyopaque, alloc: Allocator, _: types.SearchRequest, parent_id: []const u8) !?[]u8 {
        const self: *TestParentFieldFilterLoader = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
        self.load_parent_calls += 1;
        if (std.mem.eql(u8, parent_id, "doc:a")) return try alloc.dupe(u8, "{\"category\":\"garden\"}");
        if (std.mem.eql(u8, parent_id, "doc:b")) return try alloc.dupe(u8, "{\"category\":\"finance\"}");
        return null;
    }

    fn loadStored(ctx: ?*anyopaque, _: Allocator, _: []const u8) !?[]u8 {
        // A member-mode chunk hit's own payload never carries a parent field
        // like `category`; parent-aware filtering must never consult it.
        const self: *TestParentFieldFilterLoader = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
        self.load_stored_calls += 1;
        return error.TestUnexpectedResult;
    }
};

test "applyStoredSearchPatternFilters matches member-mode chunk hits against the parent row (#931)" {
    const alloc = std.testing.allocator;
    var hits = try alloc.alloc(types.SearchHit, 2);
    hits[0] = .{ .id = try alloc.dupe(u8, "doc:a#0") };
    hits[1] = .{ .id = try alloc.dupe(u8, "doc:b#0") };

    var loader = TestParentFieldFilterLoader{};
    var result = try applyStoredSearchPatternFilters(alloc, .{
        .return_mode = .member,
        .filter_query_json = "{\"term\":{\"category\":\"garden\"}}",
    }, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 2,
    }, .{
        .ctx = &loader,
        .load_stored = TestParentFieldFilterLoader.loadStored,
        .resolve_parent_id = TestParentFieldFilterLoader.resolveParentId,
        .load_parent_stored = TestParentFieldFilterLoader.loadParentStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("doc:a#0", result.hits[0].id);
    try std.testing.expectEqual(@as(usize, 0), loader.load_stored_calls);
}

test "db source visibility chooses a grouped vector page after testing the full parent" {
    const a = std.testing.allocator;
    var hits = try a.alloc(types.SearchHit, 3);
    hits[0] = .{ .id = try a.dupe(u8, "doc:b#0"), .score = 0.9 };
    hits[1] = .{ .id = try a.dupe(u8, "doc:a#0"), .score = 0.8 };
    hits[2] = .{ .id = try a.dupe(u8, "doc:a#1"), .score = 0.7 };
    var loader: TestParentFieldFilterLoader = .{};
    var result = try postprocessVectorSearchResult(a, .{
        .return_mode = .parent,
        .limit = 1,
        .include_stored = false,
        .filter_query_json = "{\"term\":{\"category\":\"garden\"}}",
    }, .{ .alloc = a, .hits = hits, .total_hits = 3 }, true, .{
        .ctx = &loader,
        .is_visible = TestPostprocessor.isVisible,
        .load_stored = TestParentFieldFilterLoader.loadStored,
        .resolve_parent_id = TestParentFieldFilterLoader.resolveParentId,
        .load_parent_stored = TestParentFieldFilterLoader.loadParentStored,
    });
    defer result.deinit();
    try std.testing.expectEqual(1, result.total_hits);
    try std.testing.expectEqual(1, result.hits.len);
    try std.testing.expectEqualStrings("doc:a", result.hits[0].id);
    try std.testing.expectEqual(0, loader.load_stored_calls);
    try std.testing.expectEqual(2, loader.load_parent_calls);
}

test "native member logical filters use parent values and shared verification budgets" {
    const alloc = std.testing.allocator;
    for ([_]u64{ 1, 10 }) |limit| {
        var hits = try alloc.alloc(types.SearchHit, 2);
        hits[0] = .{ .id = try alloc.dupe(u8, "doc:a#0") };
        hits[1] = .{ .id = try alloc.dupe(u8, "doc:b#0") };
        var loader = TestParentFieldFilterLoader{};
        const filtered = applyStoredSearchPatternFilters(alloc, .{
            .return_mode = .member,
            .value_search_execution = .{ .allow_scan = true, .max_documents = limit },
            .filter_query_json = "{\"value\":{\"kind\":\"equals\",\"field\":\"category\",\"text\":\"garden\"}}",
        }, .{ .alloc = alloc, .hits = hits, .total_hits = 2 }, .{
            .ctx = &loader,
            .load_stored = TestParentFieldFilterLoader.loadStored,
            .resolve_parent_id = TestParentFieldFilterLoader.resolveParentId,
            .load_parent_stored = TestParentFieldFilterLoader.loadParentStored,
        });
        if (limit == 1) {
            try std.testing.expectError(error.ValueSearchLimitExceeded, filtered);
            var original: types.SearchResult = .{ .alloc = alloc, .hits = hits, .total_hits = 2 };
            original.deinit();
        } else {
            var result = try filtered;
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 1), result.hits.len);
            try std.testing.expectEqualStrings("doc:a#0", result.hits[0].id);
        }
    }
}

test "applyStoredSearchPatternFilters drops member-mode chunk hits via parent-row exclusion_query (#931)" {
    const alloc = std.testing.allocator;
    var hits = try alloc.alloc(types.SearchHit, 2);
    hits[0] = .{ .id = try alloc.dupe(u8, "doc:a#0") };
    hits[1] = .{ .id = try alloc.dupe(u8, "doc:b#0") };

    var loader = TestParentFieldFilterLoader{};
    var result = try applyStoredSearchPatternFilters(alloc, .{
        .return_mode = .member,
        .exclusion_query_json = "{\"term\":{\"category\":\"garden\"}}",
    }, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 2,
    }, .{
        .ctx = &loader,
        .load_stored = TestParentFieldFilterLoader.loadStored,
        .resolve_parent_id = TestParentFieldFilterLoader.resolveParentId,
        .load_parent_stored = TestParentFieldFilterLoader.loadParentStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("doc:b#0", result.hits[0].id);
    try std.testing.expectEqual(@as(usize, 0), loader.load_stored_calls);
}

test "applyStoredSearchPatternFilters caches parent row loads across chunks of the same parent (#931)" {
    const alloc = std.testing.allocator;
    var hits = try alloc.alloc(types.SearchHit, 3);
    hits[0] = .{ .id = try alloc.dupe(u8, "doc:a#0") };
    hits[1] = .{ .id = try alloc.dupe(u8, "doc:a#1") };
    hits[2] = .{ .id = try alloc.dupe(u8, "doc:b#0") };

    var loader = TestParentFieldFilterLoader{};
    var result = try applyStoredSearchPatternFilters(alloc, .{
        .return_mode = .member,
        .filter_query_json = "{\"term\":{\"category\":\"garden\"}}",
    }, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 3,
    }, .{
        .ctx = &loader,
        .load_stored = TestParentFieldFilterLoader.loadStored,
        .resolve_parent_id = TestParentFieldFilterLoader.resolveParentId,
        .load_parent_stored = TestParentFieldFilterLoader.loadParentStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
    // doc:a is the parent of two hits but must only be loaded once.
    try std.testing.expectEqual(@as(usize, 2), loader.load_parent_calls);
}

test "applyStoredSearchPatternFilters evaluates filters against the hit's own payload without parent callbacks" {
    const alloc = std.testing.allocator;
    var hits = try alloc.alloc(types.SearchHit, 2);
    hits[0] = .{ .id = try alloc.dupe(u8, "doc:a"), .stored_data = try alloc.dupe(u8, "{\"title\":\"alpha\"}") };
    hits[1] = .{ .id = try alloc.dupe(u8, "doc:b"), .stored_data = try alloc.dupe(u8, "{\"title\":\"beta\"}") };

    var loader = TestStoredLoader{};
    var result = try applyStoredSearchPatternFilters(alloc, .{
        .filter_query_json = "{\"term\":{\"title\":\"beta\"}}",
    }, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 2,
    }, .{
        .ctx = &loader,
        .load_stored = TestStoredLoader.loadStored,
        .load_many_stored = TestStoredLoader.loadManyStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("doc:b", result.hits[0].id);
}

const TestPostprocessor = struct {
    fn isVisible(_: ?*anyopaque, _: Allocator, _: types.SearchHit) !bool {
        return true;
    }
};

test "postprocessTextSearchResult preserves exact upstream total when page is unchanged" {
    const alloc = std.testing.allocator;

    var hits = try alloc.alloc(types.SearchHit, 2);
    hits[0] = .{ .id = try alloc.dupe(u8, "doc:a") };
    hits[1] = .{ .id = try alloc.dupe(u8, "doc:b") };

    var loader = TestStoredLoader{};
    var result = try postprocessTextSearchResult(alloc, .{}, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 100,
        .total_hits_relation = .exact,
    }, false, .{
        .ctx = &loader,
        .is_visible = TestPostprocessor.isVisible,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
        .load_parent_stored = TestChunkParentShaper.loadParentStored,
        .load_stored = TestStoredLoader.loadStored,
        .load_many_stored = TestStoredLoader.loadManyStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 100), result.total_hits);
    try std.testing.expectEqual(types.TotalHitsRelation.exact, result.total_hits_relation);
    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
}

test "unit relevance grouping rejects source-backed text and vector results" {
    const alloc = std.testing.allocator;
    var loader = TestStoredLoader{};
    const processor = SearchResultPostprocessor{
        .ctx = &loader,
        .is_visible = TestPostprocessor.isVisible,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
        .load_parent_stored = TestChunkParentShaper.loadParentStored,
        .load_stored = TestStoredLoader.loadStored,
        .load_many_stored = TestStoredLoader.loadManyStored,
    };
    const request = types.SearchRequest{ .hierarchy_group_level = .unit };

    try std.testing.expectError(error.UnsupportedQueryRequest, postprocessTextSearchResult(alloc, request, .{
        .alloc = alloc,
        .hits = &.{},
        .total_hits = 0,
    }, false, processor));
    try std.testing.expectError(error.UnsupportedQueryRequest, postprocessVectorSearchResult(alloc, request, .{
        .alloc = alloc,
        .hits = &.{},
        .total_hits = 0,
    }, false, processor));
}

test "postprocessTextSearchResult forwards batch stored loader to pattern filters" {
    const alloc = std.testing.allocator;

    var hits = try alloc.alloc(types.SearchHit, 2);
    hits[0] = .{
        .id = try alloc.dupe(u8, "doc:a"),
        .stored_data = try alloc.dupe(u8, "{\"title\":\"alpha\"}"),
    };
    hits[1] = .{ .id = try alloc.dupe(u8, "doc:b") };

    var loader = TestStoredLoader{};
    var result = try postprocessTextSearchResult(alloc, .{
        .filter_query_json = "{\"term\":{\"title\":\"beta\"}}",
    }, .{
        .alloc = alloc,
        .hits = hits,
        .total_hits = 2,
    }, false, .{
        .ctx = &loader,
        .is_visible = TestPostprocessor.isVisible,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
        .load_parent_stored = TestChunkParentShaper.loadParentStored,
        .load_stored = TestStoredLoader.loadStored,
        .load_many_stored = TestStoredLoader.loadManyStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 0), loader.single_calls);
    try std.testing.expectEqual(@as(usize, 1), loader.many_calls);
    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqual(types.TotalHitsRelation.exact, result.total_hits_relation);
    try std.testing.expectEqualStrings("doc:b", result.hits[0].id);
}

test "search result postprocessing releases owned hits when stored filtering fails" {
    const alloc = std.testing.allocator;
    const Failure = struct {
        fn loadStored(_: ?*anyopaque, _: Allocator, _: []const u8) !?[]u8 {
            return error.TestStoredLoadFailure;
        }
    };
    const processor = SearchResultPostprocessor{
        .ctx = null,
        .is_visible = TestPostprocessor.isVisible,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
        .load_parent_stored = TestChunkParentShaper.loadParentStored,
        .load_stored = Failure.loadStored,
    };
    const request = types.SearchRequest{ .filter_query_json = "{\"term\":{\"title\":\"alpha\"}}" };

    var text_hits = try alloc.alloc(types.SearchHit, 1);
    text_hits[0] = .{ .id = try alloc.dupe(u8, "doc:a") };
    try std.testing.expectError(error.TestStoredLoadFailure, postprocessTextSearchResult(alloc, request, .{
        .alloc = alloc,
        .hits = text_hits,
        .total_hits = 1,
    }, false, processor));

    var vector_hits = try alloc.alloc(types.SearchHit, 1);
    vector_hits[0] = .{ .id = try alloc.dupe(u8, "doc:a") };
    try std.testing.expectError(error.TestStoredLoadFailure, postprocessVectorSearchResult(alloc, request, .{
        .alloc = alloc,
        .hits = vector_hits,
        .total_hits = 1,
    }, false, processor));
}

fn groupingCandidates(alloc: Allocator) !types.SearchResult {
    const hits = try alloc.alloc(types.SearchHit, 3);
    var count: usize = 0;
    errdefer {
        for (hits[0..count]) |*hit| hit.deinit(alloc);
        alloc.free(hits);
    }
    for ([_][]const u8{ "z#0", "z#1", "a#0" }, hits, 0..) |key, *hit, i| {
        const template: types.SearchHit = .{
            .id = @constCast(key),
            .doc_ordinal = if (i == 0) 17 else null,
            .score = if (i == 0) 1 else 2,
            .distance = if (i == 0) 5 else 1,
            .stored_data = @constCast("{\"_artifact_unit_fingerprint\":\"v1\"}"),
            .ancestor_source_data = @constCast("source"),
            .ancestor_unit_data = @constCast("unit"),
            .unit_metadata_json = "{\"artifact_name\":\"pages\"}",
            .artifact_ref = .{
                .kind = .chunk,
                .document_id = @constCast(key[0..1]),
                .name = @constCast("chunks"),
                .chunk_id = if (i == 1) 1 else 0,
                .source = .{ .kind = .asset, .name = @constCast("pages"), .unit_id = @constCast("first") },
            },
        };
        hit.* = try template.clone(alloc);
        count += 1;
    }
    return .{ .alloc = alloc, .hits = hits, .total_hits = 3 };
}

test "reshapeChunkBackedResult owns grouped hits on every allocation failure" {
    const Harness = struct {
        fn run(alloc: Allocator, by_unit: bool, separate: bool) !void {
            const raw = try groupingCandidates(if (separate) std.testing.allocator else alloc);
            var result = try reshapeChunkBackedResult(alloc, .{
                .return_mode = if (by_unit) .unit_with_chunks else .parent_with_chunks,
                .defer_hierarchy_child_hydration = by_unit,
                .offset = 1,
                .limit = 1,
            }, raw, .{ .ctx = null, .resolve_parent_id = TestChunkParentShaper.resolveParentId, .load_parent_stored = TestChunkParentShaper.loadParentStored });
            defer result.deinit();
            try std.testing.expectEqual(2, result.total_hits);
            try std.testing.expectEqual(1, result.hits.len);
            const selected = result.hits[0];
            try std.testing.expectEqual(@as(?u32, 17), selected.doc_ordinal);
            try std.testing.expectEqual(@as(?f32, 2), selected.score);
            try std.testing.expectEqual(@as(?f32, 1), selected.distance);
            try std.testing.expectEqualStrings("z", selected.artifact_ref.?.document_id);
            if (by_unit) {
                try std.testing.expectEqualStrings("{\"_hierarchy_unit_revision_token\":\"v1\"}", selected.stored_data.?);
            } else {
                try std.testing.expectEqualStrings("z", selected.id);
                try std.testing.expectEqual(@as(?u32, 1), selected.artifact_ref.?.chunk_id);
            }
            try std.testing.expectEqual(2, selected.chunk_hits.len);
            try std.testing.expectEqualStrings("z#0", selected.chunk_hits[0].id);
            try std.testing.expectEqualStrings("z#1", selected.chunk_hits[1].id);
            try std.testing.expectEqualStrings("source", selected.chunk_hits[0].ancestor_source_data.?);
            try std.testing.expectEqualStrings("unit", selected.chunk_hits[1].ancestor_unit_data.?);
            try std.testing.expectEqualStrings("{\"artifact_name\":\"pages\"}", selected.chunk_hits[1].unit_metadata_json);
        }
    };
    const check = @import("antfly_platform").allocator.checkAllAllocationFailures;
    try check(std.testing.allocator, Harness.run, .{ false, false });
    try check(std.testing.allocator, Harness.run, .{ true, true });
}

test "reshapeChunkBackedResult hydrates only the selected page and validates batch size" {
    const alloc = std.testing.allocator;
    const Loader = struct {
        short: bool = false,

        fn load(ctx: ?*anyopaque, a: Allocator, _: types.SearchRequest, keys: []const []const u8) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            try std.testing.expectEqual(1, keys.len);
            try std.testing.expectEqualStrings("z", keys[0]);
            if (self.short) return &.{};
            const result = try a.alloc(?[]u8, 1);
            errdefer a.free(result);
            result[0] = try a.dupe(u8, "payload");
            return result;
        }
    };
    var loader = Loader{};
    const shaper: ChunkParentResultShaper = .{ .ctx = &loader, .resolve_parent_id = TestChunkParentShaper.resolveParentId, .load_parent_stored = TestChunkParentShaper.loadParentStored, .load_parent_stored_many = Loader.load };
    const req: types.SearchRequest = .{ .return_mode = .parent_with_chunks, .offset = 1, .limit = std.math.maxInt(u32), .max_chunks_per_parent = 1 };
    var result = try reshapeChunkBackedResult(alloc, req, try groupingCandidates(alloc), shaper);
    defer result.deinit();
    try std.testing.expectEqual(2, result.total_hits);
    try std.testing.expectEqual(1, result.hits.len);
    const parent = result.hits[0];
    try std.testing.expectEqualStrings("payload", parent.stored_data.?);
    try std.testing.expectEqual(@as(?f32, 2), parent.score);
    try std.testing.expectEqual(1, parent.chunk_hits.len);
    try std.testing.expectEqualStrings("z#0", parent.chunk_hits[0].id);
    loader.short = true;
    try std.testing.expectError(error.InvalidChunkArtifact, reshapeChunkBackedResult(alloc, req, try groupingCandidates(alloc), shaper));

    // The same loader would fail if counting tried to hydrate the page.
    var count_req = req;
    count_req.count_only = true;
    var count = try postprocessTextSearchResult(alloc, count_req, try groupingCandidates(alloc), true, .{
        .ctx = &loader,
        .is_visible = TestPostprocessor.isVisible,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
        .load_parent_stored = TestChunkParentShaper.loadParentStored,
        .load_many_parent_stored = Loader.load,
        .load_stored = TestStoredLoader.loadStored,
    });
    defer count.deinit();
    try std.testing.expectEqual(2, count.total_hits);
    try std.testing.expectEqual(types.TotalHitsRelation.exact, count.total_hits_relation);
    try std.testing.expectEqual(0, count.hits.len);
}

test "reshapeChunkBackedResult bounds unit lookups and checks revisions past the chunk limit" {
    const a = std.testing.allocator;
    const Loader = struct {
        calls: usize = 0,
        mismatch: bool,
        fn load(ctx: ?*anyopaque, alloc: Allocator, keys: []const []const u8) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            try std.testing.expectEqual(@as(usize, if (self.calls == 0) 256 else 1), keys.len);
            self.calls += 1;
            const revision = if (self.mismatch and self.calls > 1) "b" else "a";
            const out = try alloc.alloc(?[]u8, keys.len);
            @memset(out, null);
            errdefer freeOptionalOwnedBytes(alloc, out);
            for (out) |*payload| payload.* = try std.json.Stringify.valueAlloc(alloc, .{ ._artifact_unit_fingerprint = revision }, .{});
            return out;
        }
    };
    for ([_]bool{ false, true }) |mismatch| {
        var loader = Loader{ .mismatch = mismatch };
        const hits = try a.alloc(types.SearchHit, 257);
        for (hits, 0..) |*hit, i| {
            const source: types.SearchHit = .{ .id = @constCast("page"), .score = @floatFromInt(i), .artifact_ref = .{ .kind = .chunk, .document_id = @constCast("doc"), .name = @constCast("chunks"), .chunk_id = @intCast(i), .source = .{ .kind = .asset, .name = @constCast("pages"), .unit_id = @constCast("one") } } };
            hit.* = try source.clone(a);
        }
        const grouped = reshapeChunkBackedResult(a, .{ .return_mode = .unit_with_chunks, .max_chunks_per_parent = 1, .defer_hierarchy_child_hydration = true }, .{ .alloc = a, .hits = hits, .total_hits = 257 }, .{
            .ctx = &loader,
            .resolve_parent_id = TestChunkParentShaper.resolveParentId,
            .load_parent_stored = TestChunkParentShaper.loadParentStored,
            .load_many_stored = Loader.load,
        });
        if (mismatch) {
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, grouped);
        } else {
            var result = try grouped;
            defer result.deinit();
            try std.testing.expectEqual(1, result.hits.len);
            try std.testing.expectEqual(@as(?f32, 256), result.hits[0].score);
            try std.testing.expectEqual(1, result.hits[0].chunk_hits.len);
            try std.testing.expectEqual(@as(?u32, 0), result.hits[0].chunk_hits[0].artifact_ref.?.chunk_id);
        }
        try std.testing.expectEqual(2, loader.calls);
    }
}

test "dedupeSearchHitsByMemberIdentity retains owned payloads across allocation failures" {
    const Harness = struct {
        fn run(alloc: Allocator) !void {
            var raw = try groupingCandidates(alloc);
            defer raw.deinit();
            raw.hits[1].artifact_ref.?.chunk_id = 0;
            const first_ptr = raw.hits[0].stored_data.?.ptr;
            try dedupeSearchHitsByMemberIdentity(alloc, &raw);
            try std.testing.expectEqual(2, raw.hits.len);
            try std.testing.expectEqual(2, raw.total_hits);
            try std.testing.expectEqualStrings("z#0", raw.hits[0].id);
            try std.testing.expectEqualStrings("a#0", raw.hits[1].id);
            try std.testing.expectEqual(first_ptr, raw.hits[0].stored_data.?.ptr);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

const TestChunkParentShaper = struct {
    fn resolveParentId(_: ?*anyopaque, alloc: Allocator, hit: types.SearchHit) ![]u8 {
        const sep = std.mem.indexOfScalar(u8, hit.id, '#') orelse return error.InvalidChunkArtifact;
        return try alloc.dupe(u8, hit.id[0..sep]);
    }

    fn loadParentStored(_: ?*anyopaque, _: Allocator, _: types.SearchRequest, _: []const u8) !?[]u8 {
        return null;
    }
};

const TestDirectChunkAncestorLoader = struct {
    chunk_key: []const u8,
    unit_key: []const u8,

    fn loadParentStored(_: ?*anyopaque, alloc: Allocator, _: types.SearchRequest, parent_id: []const u8) !?[]u8 {
        if (!std.mem.eql(u8, parent_id, "doc:a")) return null;
        return try alloc.dupe(u8, "{\"title\":\"source\"}");
    }

    fn loadStored(ctx: ?*anyopaque, alloc: Allocator, key: []const u8) !?[]u8 {
        const self: *const TestDirectChunkAncestorLoader = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
        if (std.mem.eql(u8, key, "doc:a")) {
            return try alloc.dupe(u8, "{\"title\":\"source\"}");
        }
        if (std.mem.eql(u8, key, self.chunk_key)) {
            return try alloc.dupe(u8,
                \\{"text":"chunk text","_parent_doc_key":"doc:a","_parent_unit_id":"page:000001","_source_artifact_name":"document_units_v1"}
            );
        }
        if (std.mem.eql(u8, key, self.unit_key)) {
            return try alloc.dupe(u8, "{\"unit_id\":\"page:000001\",\"text\":\"unit text\"}");
        }
        return null;
    }
};

test "reshapeChunkBackedResult hydrates direct chunk ancestors" {
    const alloc = std.testing.allocator;

    const chunk_key = try internal_keys.documentUnitChunkArtifactKeyAlloc(alloc, "doc:a", "document_chunks_v1", "page:000001", 0);
    defer alloc.free(chunk_key);
    const unit_key = try internal_keys.documentUnitArtifactKeyAlloc(alloc, "doc:a", "document_units_v1", "page:000001");
    defer alloc.free(unit_key);

    var loader = TestDirectChunkAncestorLoader{
        .chunk_key = chunk_key,
        .unit_key = unit_key,
    };

    var raw_hits = try alloc.alloc(types.SearchHit, 1);
    raw_hits[0] = .{
        .id = try alloc.dupe(u8, chunk_key),
        .score = 0.4,
    };

    var result = try reshapeChunkBackedResult(alloc, .{
        .return_mode = .chunk,
        .limit = 1,
        .include_stored = false,
        .hierarchy_include_source = true,
        .hierarchy_include_unit = true,
    }, .{
        .alloc = alloc,
        .hits = raw_hits,
        .total_hits = 1,
    }, .{
        .ctx = &loader,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
        .load_parent_stored = TestDirectChunkAncestorLoader.loadParentStored,
        .load_stored = TestDirectChunkAncestorLoader.loadStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings(chunk_key, result.hits[0].id);
    try std.testing.expect(result.hits[0].stored_data == null);
    try std.testing.expectEqualStrings("{\"artifact_name\":\"document_units_v1\"}", result.hits[0].unit_metadata_json);
    try std.testing.expectEqualStrings("{\"title\":\"source\"}", result.hits[0].ancestor_source_data.?);
    try std.testing.expectEqualStrings("{\"unit_id\":\"page:000001\",\"text\":\"unit text\"}", result.hits[0].ancestor_unit_data.?);
}

test "reshapeChunkBackedResult orders equal-score parent hits by doc id" {
    const alloc = std.testing.allocator;

    var raw_hits = try alloc.alloc(types.SearchHit, 2);
    raw_hits[0] = .{
        .id = try alloc.dupe(u8, "doc:b#0"),
        .score = 0,
    };
    raw_hits[1] = .{
        .id = try alloc.dupe(u8, "doc:a#0"),
        .score = 0,
    };

    var result = try reshapeChunkBackedResult(alloc, .{
        .return_mode = .parent,
        .limit = 2,
        .include_stored = false,
    }, .{
        .alloc = alloc,
        .hits = raw_hits,
        .total_hits = 2,
    }, .{
        .ctx = null,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
        .load_parent_stored = TestChunkParentShaper.loadParentStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 2), result.total_hits);
    try std.testing.expectEqual(@as(usize, 2), result.hits.len);
    try std.testing.expectEqualStrings("doc:a", result.hits[0].id);
    try std.testing.expectEqualStrings("doc:b", result.hits[1].id);
}

test "reshapeChunkBackedResult uses the best descendant relevance score and distance" {
    const alloc = std.testing.allocator;

    var raw_hits = try alloc.alloc(types.SearchHit, 2);
    raw_hits[0] = .{
        .id = try alloc.dupe(u8, "doc:a#0"),
        .doc_ordinal = 7,
        .score = 0.6,
        .distance = 0.4,
        .artifact_ref = .{ .document_id = try alloc.dupe(u8, "doc:a"), .name = try alloc.dupe(u8, "chunks_v1"), .kind = .chunk, .chunk_id = 0 },
    };
    raw_hits[1] = .{
        .id = try alloc.dupe(u8, "doc:a#1"),
        .doc_ordinal = 7,
        .score = 0.4,
        .distance = 0.6,
        .artifact_ref = .{ .document_id = try alloc.dupe(u8, "doc:a"), .name = try alloc.dupe(u8, "chunks_v1"), .kind = .chunk, .chunk_id = 1 },
    };

    var result = try reshapeChunkBackedResult(alloc, .{
        .return_mode = .parent,
        .limit = 1,
        .include_stored = false,
    }, .{
        .alloc = alloc,
        .hits = raw_hits,
        .total_hits = 2,
    }, .{
        .ctx = null,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
        .load_parent_stored = TestChunkParentShaper.loadParentStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 1), result.total_hits);
    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqualStrings("doc:a", result.hits[0].id);
    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 7), result.hits[0].doc_ordinal);
    try std.testing.expectEqual(@as(?f32, 0.6), result.hits[0].score);
    try std.testing.expectEqual(@as(?f32, 0.4), result.hits[0].distance);
}

test "reshapeChunkBackedResult expands only the selected unit and producer" {
    const Harness = struct {
        keys: [2][]const u8,
        rows: usize = 0,
        broken: bool,

        fn load(ctx: ?*anyopaque, a: Allocator, keys: []const []const u8) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            try std.testing.expect(keys.len > 0 and keys.len <= member_batch_size);
            const out = try a.alloc(?[]u8, keys.len);
            @memset(out, null);
            errdefer freeOptionalOwnedBytes(a, out);
            for (keys, out) |key, *slot| {
                var ref = (try artifact_ids.decodeArtifactRefAlloc(a, key)) orelse return error.InvalidChunkArtifact;
                defer ref.deinit(a);
                const index = ref.chunk_id.?;
                if (self.broken and index == 2) return error.StoredDocMissing;
                const producer = if (index > 1) self.keys[1] else self.keys[0];
                slot.* = try std.json.Stringify.valueAlloc(a, .{ ._parent_unit_key = producer }, .{});
                self.rows += 1;
            }
            return out;
        }

        fn check(a: Allocator, broken: bool, n: usize) !void {
            const wrong = try internal_keys.documentUnitArtifactKeyAlloc(a, "doc", "other", "one");
            defer a.free(wrong);
            const selected = try internal_keys.documentUnitArtifactKeyAlloc(a, "doc", "book", "one");
            defer a.free(selected);
            var self = @This(){ .keys = .{ wrong, selected }, .broken = broken };
            const hits = try a.alloc(types.SearchHit, n);
            @memset(hits, .{ .id = &.{} });
            var result: types.SearchResult = .{ .alloc = a, .hits = hits, .total_hits = @intCast(n) };
            defer result.deinit();
            for (hits, 0..) |*hit, i| {
                // All public aliases collide. The physical producer, page
                // and chunk must still be used to load the member.
                const template: types.SearchHit = .{
                    .id = @constCast("alias"),
                    .artifact_ref = .{
                        .kind = .chunk,
                        .document_id = @constCast("doc"),
                        .name = @constCast("passages"),
                        .unit_id = @constCast(if (i == 0) "two" else "one"),
                        .chunk_id = @intCast(i),
                    },
                };
                hit.* = try template.clone(a);
            }
            const request: types.SearchRequest = .{
                .return_mode = .chunk,
                .hierarchy_group_level = .unit,
                .hierarchy_unit_keys = &.{selected},
                .include_stored = false,
            };
            const shaper = ChunkParentResultShaper{
                .ctx = &self,
                .resolve_parent_id = TestChunkParentShaper.resolveParentId,
                .load_parent_stored = TestChunkParentShaper.loadParentStored,
                .load_many_stored = load,
            };
            selectUnitDescendants(request, &result, shaper) catch |err| {
                if (err != error.StoredDocMissing or !broken) return err;
                try std.testing.expectEqual(n, result.hits.len);
                return;
            };
            try std.testing.expect(!broken);
            try std.testing.expectEqual(n - 1, self.rows);
            try std.testing.expectEqual(n - 2, result.hits.len);
            for (result.hits, 2..) |hit, i| try std.testing.expectEqual(i, hit.artifact_ref.?.chunk_id.?);
        }
    };
    try Harness.check(std.testing.allocator, true, 4);
    try Harness.check(std.testing.allocator, false, member_batch_size + 1);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Harness.check, .{ false, 4 });
}

test "reshapeChunkBackedResult groups matching chunks by unit" {
    const alloc = std.testing.allocator;
    const unit_a = try internal_keys.documentUnitArtifactKeyAlloc(alloc, "doc:a", "document_units_v1", "page:000001");
    defer alloc.free(unit_a);
    const unit_b = try internal_keys.documentUnitArtifactKeyAlloc(alloc, "doc:a", "document_units_v1", "page:000002");
    defer alloc.free(unit_b);

    var raw_hits = try alloc.alloc(types.SearchHit, 3);
    raw_hits[0] = .{
        .id = try alloc.dupe(u8, "chunk:a:0"),
        .score = 0.9,
        .stored_data = try std.fmt.allocPrint(alloc, "{{\"_parent_unit_key\":{f},\"text\":\"best\"}}", .{std.json.fmt(unit_a, .{})}),
    };
    raw_hits[1] = .{
        .id = try alloc.dupe(u8, "chunk:a:1"),
        .score = 0.7,
        .stored_data = try std.fmt.allocPrint(alloc, "{{\"_parent_unit_key\":{f},\"text\":\"second\"}}", .{std.json.fmt(unit_a, .{})}),
    };
    raw_hits[2] = .{
        .id = try alloc.dupe(u8, "chunk:b:0"),
        .score = 0.8,
        .stored_data = try std.fmt.allocPrint(alloc, "{{\"_parent_unit_key\":{f},\"text\":\"other\"}}", .{std.json.fmt(unit_b, .{})}),
    };

    var result = try reshapeChunkBackedResult(alloc, .{
        .return_mode = .unit_with_chunks,
        .limit = 2,
        .max_chunks_per_parent = 1,
        .include_stored = false,
    }, .{
        .alloc = alloc,
        .hits = raw_hits,
        .total_hits = 3,
    }, .{
        .ctx = null,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
        .load_parent_stored = TestChunkParentShaper.loadParentStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(u32, 2), result.total_hits);
    try std.testing.expectEqualStrings(unit_a, result.hits[0].id);
    try std.testing.expectEqual(@as(?f32, 0.9), result.hits[0].score);
    try std.testing.expectEqual(@as(usize, 1), result.hits[0].chunk_hits.len);
    try std.testing.expectEqualStrings("chunk:a:0", result.hits[0].chunk_hits[0].id);
    const artifact_ref = result.hits[0].artifact_ref orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(types.ArtifactKind.asset, artifact_ref.kind);
    try std.testing.expectEqualStrings("page:000001", artifact_ref.unit_id.?);
}

test "unit grouping bounds hydration windows and shares only identical projections" {
    const Harness = struct {
        units: usize = 0,
        sources: usize = 0,
        max_batch: usize = 0,
        stop: std.atomic.Value(bool) = .init(false),
        mode: Mode,

        const Mode = enum { same, wide, different, deferred, cancel, short, missing };

        fn load(ctx: ?*anyopaque, a: Allocator, req: types.SearchRequest, keys: []const []const u8) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.max_batch = @max(self.max_batch, keys.len);
            const out = try a.alloc(?[]u8, if (self.mode == .short) keys.len - 1 else keys.len);
            @memset(out, null);
            errdefer freeOptionalOwnedBytes(a, out);
            for (keys[0..out.len], out) |key, *slot| {
                if (internal_keys.isDocumentUnitArtifactRecordKey(key)) {
                    self.units += 1;
                    if (self.mode == .missing) continue;
                    slot.* = try a.dupe(u8, if (self.mode == .wide)
                        "{\"page\":1,\"_artifact_unit_fingerprint\":\"" ++ @as([16384]u8, @splat('f')) ++ "\"}"
                    else if (req.defer_stored_projection or req.include_all_fields)
                        "{\"page\":1,\"_artifact_unit_fingerprint\":\"private\"}"
                    else
                        "{\"title\":\"page\"}");
                } else {
                    self.sources += 1;
                    slot.* = try std.fmt.allocPrint(a, "{{\"doc\":{f}}}", .{std.json.fmt(key, .{})});
                }
            }
            if (self.mode == .cancel) self.stop.store(true, .release);
            return out;
        }

        fn run(a: Allocator, n: usize, mode: Mode) !void {
            var input = std.heap.ArenaAllocator.init(std.testing.allocator);
            defer input.deinit();
            const temp = input.allocator();
            const hits = try temp.alloc(types.SearchHit, n);
            // The last unit repeats the first source across a window boundary.
            for (hits, 0..) |*hit, i| {
                const source = try std.fmt.allocPrint(temp, "s{d}", .{i % (n - 1)});
                const page = try std.fmt.allocPrint(temp, "p{d}", .{i});
                const key = try internal_keys.documentUnitArtifactKeyAlloc(temp, source, "units", page);
                hit.* = .{
                    .id = key,
                    .score = @floatFromInt(n - i),
                    .stored_data = try std.fmt.allocPrint(temp, "{{\"_parent_unit_key\":{f}}}", .{std.json.fmt(key, .{})}),
                };
            }
            const narrow = mode == .different or mode == .deferred;
            var loader = @This(){ .mode = mode };
            var result = try reshapeChunkBackedResult(a, .{
                .return_mode = .unit,
                .limit = @intCast(n),
                .include_stored = true,
                .include_all_fields = mode != .deferred,
                .fields = if (mode == .deferred) &.{"title"} else &.{},
                .defer_stored_projection = mode == .deferred,
                .hierarchy_include_unit = true,
                .hierarchy_unit_include_all_fields = !narrow,
                .hierarchy_unit_fields = if (narrow) &.{"title"} else &.{},
                .hierarchy_include_source = true,
            }, .{
                .alloc = temp,
                .hits = hits,
                .total_hits = @intCast(n),
            }, .{
                .ctx = &loader,
                .worker_stop = &loader.stop,
                .resolve_parent_id = TestChunkParentShaper.resolveParentId,
                .load_parent_stored = TestChunkParentShaper.loadParentStored,
                .load_parent_stored_many = load,
                .load_many_projected_stored = load,
            });
            defer result.deinit();
            try std.testing.expectEqual(n, result.hits.len);
            try std.testing.expect(loader.max_batch <= member_batch_size);
            try std.testing.expectEqual(if (narrow) 2 * n else n, loader.units);
            try std.testing.expectEqual(n - 1, loader.sources);
            for (result.hits, 0..) |hit, i| {
                try std.testing.expectEqualStrings("{\"page\":1}", hit.stored_data.?);
                try std.testing.expectEqualStrings(if (narrow) "{\"title\":\"page\"}" else "{\"page\":1}", hit.ancestor_unit_data.?);
                try std.testing.expect(hit.stored_data.?.ptr != hit.ancestor_unit_data.?.ptr);
                try std.testing.expect(hit.projected_ancestors.source and hit.projected_ancestors.unit);
                var buf: [64]u8 = undefined;
                const expected = try std.fmt.bufPrint(&buf, "{{\"doc\":\"s{d}\"}}", .{i % (n - 1)});
                try std.testing.expectEqualStrings(expected, hit.ancestor_source_data.?);
            }
            try std.testing.expect(result.hits[0].ancestor_source_data.?.ptr != result.hits[n - 1].ancestor_source_data.?.ptr);
        }
    };
    const a = std.testing.allocator;
    // Final results are tiny. Only one 1 MiB window of unsanitized
    // payloads should count against this arena's quota.
    var budget: @import("../../../sql/memory_budget.zig") = .{ .backing = a, .limit = 1536 * 1024 };
    var output = std.heap.ArenaAllocator.init(budget.allocator());
    defer output.deinit();
    try Harness.run(output.allocator(), 64, .wide);
    try std.testing.expect(!budget.exhausted);
    try Harness.run(a, member_batch_size + 2, .same);
    try Harness.run(a, 3, .different);
    try Harness.run(a, 3, .deferred);
    try std.testing.expectError(error.Cancelled, Harness.run(a, 3, .cancel));
    try std.testing.expectError(error.InvalidChunkArtifact, Harness.run(a, 3, .short));
    try std.testing.expectError(error.StoredDocMissing, Harness.run(a, 3, .missing));
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Harness.run, .{ 3, Harness.Mode.same });
}

test "unit grouping independently batch-hydrates projected unit and deduplicated source ancestors" {
    const alloc = std.testing.allocator;
    const unit_a = try internal_keys.documentUnitArtifactKeyAlloc(alloc, "doc:a", "document_units_v1", "page:000001");
    defer alloc.free(unit_a);
    const unit_b = try internal_keys.documentUnitArtifactKeyAlloc(alloc, "doc:a", "document_units_v1", "page:000002");
    defer alloc.free(unit_b);
    const Loader = struct {
        unit_batches: usize = 0,
        source_batches: usize = 0,

        fn loadParent(_: ?*anyopaque, _: Allocator, _: types.SearchRequest, _: []const u8) !?[]u8 {
            return error.TestUnexpectedSingleLoad;
        }

        fn loadParents(
            ctx: ?*anyopaque,
            inner_alloc: Allocator,
            req: types.SearchRequest,
            keys: []const []const u8,
        ) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            self.source_batches += 1;
            try std.testing.expectEqual(@as(usize, 1), keys.len);
            try std.testing.expectEqualStrings("doc:a", keys[0]);
            try std.testing.expect(!req.include_all_fields);
            try std.testing.expectEqualStrings("title", req.fields[0]);
            const out = try inner_alloc.alloc(?[]u8, 1);
            out[0] = try inner_alloc.dupe(u8, "{\"title\":\"source\"}");
            return out;
        }

        fn loadUnits(
            ctx: ?*anyopaque,
            inner_alloc: Allocator,
            req: types.SearchRequest,
            keys: []const []const u8,
        ) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            self.unit_batches += 1;
            try std.testing.expectEqual(@as(usize, 2), keys.len);
            try std.testing.expect(!req.include_all_fields);
            try std.testing.expectEqualStrings("text", req.fields[0]);
            const out = try inner_alloc.alloc(?[]u8, keys.len);
            for (out, 0..) |*value, i| {
                value.* = try std.fmt.allocPrint(
                    inner_alloc,
                    "{{\"text\":\"unit-{d}\",\"_artifact_unit_fingerprint\":\"private\"}}",
                    .{i + 1},
                );
            }
            return out;
        }
    };

    var raw_hits = try alloc.alloc(types.SearchHit, 2);
    raw_hits[0] = .{
        .id = try alloc.dupe(u8, "chunk:a"),
        .score = 0.9,
        .stored_data = try std.fmt.allocPrint(alloc, "{{\"_parent_unit_key\":{f}}}", .{std.json.fmt(unit_a, .{})}),
    };
    raw_hits[1] = .{
        .id = try alloc.dupe(u8, "chunk:b"),
        .score = 0.8,
        .stored_data = try std.fmt.allocPrint(alloc, "{{\"_parent_unit_key\":{f}}}", .{std.json.fmt(unit_b, .{})}),
    };
    var loader = Loader{};
    var result = try reshapeChunkBackedResult(alloc, .{
        .return_mode = .unit,
        .limit = 2,
        .include_stored = false,
        .include_all_fields = false,
        .hierarchy_include_source = true,
        .hierarchy_source_include_all_fields = false,
        .hierarchy_source_fields = &.{"title"},
        .hierarchy_include_unit = true,
        .hierarchy_unit_include_all_fields = false,
        .hierarchy_unit_fields = &.{"text"},
    }, .{
        .alloc = alloc,
        .hits = raw_hits,
        .total_hits = 2,
    }, .{
        .ctx = &loader,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
        .load_parent_stored = Loader.loadParent,
        .load_parent_stored_many = Loader.loadParents,
        .load_many_projected_stored = Loader.loadUnits,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), loader.unit_batches);
    try std.testing.expectEqual(@as(usize, 1), loader.source_batches);
    for (result.hits) |hit| {
        try std.testing.expect(hit.stored_data == null);
        try std.testing.expectEqualStrings("{\"title\":\"source\"}", hit.ancestor_source_data.?);
        try std.testing.expect(hit.projected_ancestors.source and hit.projected_ancestors.unit);
        try std.testing.expect(std.mem.indexOf(u8, hit.ancestor_unit_data.?, "\"text\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, hit.ancestor_unit_data.?, hierarchy_navigation.unit_fingerprint_field) == null);
    }
}

test "unit grouping batch-loads candidates and uses sanitized projected unit payloads" {
    const alloc = std.testing.allocator;
    const unit_a = try internal_keys.documentUnitArtifactKeyAlloc(alloc, "doc:a", "document_units_v1", "page:000001");
    defer alloc.free(unit_a);
    const unit_b = try internal_keys.documentUnitArtifactKeyAlloc(alloc, "doc:a", "document_units_v1", "page:000002");
    defer alloc.free(unit_b);

    const Loader = struct {
        unit_a: []const u8,
        unit_b: []const u8,
        single_calls: usize = 0,
        candidate_batch_calls: usize = 0,
        projected_batch_calls: usize = 0,

        fn isVisible(_: ?*anyopaque, _: Allocator, _: types.SearchHit) !bool {
            return true;
        }

        fn loadStored(ctx: ?*anyopaque, _: Allocator, _: []const u8) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            self.single_calls += 1;
            return error.TestUnexpectedSingleLoad;
        }

        fn loadManyStored(ctx: ?*anyopaque, inner_alloc: Allocator, keys: []const []const u8) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            self.candidate_batch_calls += 1;
            const out = try inner_alloc.alloc(?[]u8, keys.len);
            var initialized: usize = 0;
            errdefer {
                for (out[0..initialized]) |value| if (value) |bytes| inner_alloc.free(bytes);
                inner_alloc.free(out);
            }
            for (keys, 0..) |_, i| {
                out[i] = try std.fmt.allocPrint(
                    inner_alloc,
                    "{{\"_parent_unit_key\":{f},\"text\":\"candidate\"}}",
                    .{std.json.fmt(if (i == 0) self.unit_a else self.unit_b, .{})},
                );
                initialized += 1;
            }
            return out;
        }

        fn loadManyProjectedStored(
            ctx: ?*anyopaque,
            inner_alloc: Allocator,
            req: types.SearchRequest,
            keys: []const []const u8,
        ) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            self.projected_batch_calls += 1;
            try std.testing.expect(!req.defer_stored_projection);
            try std.testing.expectEqualStrings("_embeddings", req.fields[0]);
            const out = try inner_alloc.alloc(?[]u8, keys.len);
            var initialized: usize = 0;
            errdefer {
                for (out[0..initialized]) |value| if (value) |bytes| inner_alloc.free(bytes);
                inner_alloc.free(out);
            }
            for (keys, 0..) |_, i| {
                out[i] = try std.fmt.allocPrint(
                    inner_alloc,
                    "{{\"_embeddings\":{{\"semantic\":[{d}.00]}},\"_artifact_unit_fingerprint\":\"internal\"}}",
                    .{i + 1},
                );
                initialized += 1;
            }
            return out;
        }
    };

    var loader = Loader{ .unit_a = unit_a, .unit_b = unit_b };
    var raw_hits = try alloc.alloc(types.SearchHit, 2);
    raw_hits[0] = .{ .id = try alloc.dupe(u8, "chunk:a"), .score = 0.9 };
    raw_hits[1] = .{ .id = try alloc.dupe(u8, "chunk:b"), .score = 0.8 };
    var result = try postprocessVectorSearchResult(alloc, .{
        .return_mode = .unit,
        .preserve_json_numbers = true,
        .limit = 2,
        .include_stored = true,
        .include_all_fields = false,
        .fields = &.{"_embeddings"},
        .defer_stored_projection = false,
    }, .{
        .alloc = alloc,
        .hits = raw_hits,
        .total_hits = 2,
    }, true, .{
        .ctx = &loader,
        .is_visible = Loader.isVisible,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
        .load_parent_stored = TestChunkParentShaper.loadParentStored,
        .load_stored = Loader.loadStored,
        .load_many_stored = Loader.loadManyStored,
        .load_many_projected_stored = Loader.loadManyProjectedStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 0), loader.single_calls);
    try std.testing.expectEqual(@as(usize, 1), loader.candidate_batch_calls);
    try std.testing.expectEqual(@as(usize, 1), loader.projected_batch_calls);
    for (result.hits) |hit| {
        const stored = hit.stored_data orelse return error.TestUnexpectedResult;
        try std.testing.expect(std.mem.indexOf(u8, stored, "\"_embeddings\":{\"semantic\":[") != null);
        try std.testing.expect(std.mem.indexOf(u8, stored, ".00]") != null);
        try std.testing.expect(std.mem.indexOf(u8, stored, hierarchy_navigation.unit_fingerprint_field) == null);
    }
}

test "distributed unit grouping defers payloads owned by another child range" {
    const alloc = std.testing.allocator;
    const unit_key = try internal_keys.documentUnitArtifactKeyAlloc(
        alloc,
        "doc:a",
        "document_units_v1",
        "page:000001",
    );
    defer alloc.free(unit_key);

    const Loader = struct {
        fn loadMissing(
            _: ?*anyopaque,
            inner_alloc: Allocator,
            _: types.SearchRequest,
            keys: []const []const u8,
        ) ![]?[]u8 {
            const out = try inner_alloc.alloc(?[]u8, keys.len);
            @memset(out, null);
            return out;
        }
    };

    var raw_hits = try alloc.alloc(types.SearchHit, 1);
    raw_hits[0] = .{
        .id = try alloc.dupe(u8, "chunk:a"),
        .score = 0.9,
        .stored_data = try std.fmt.allocPrint(
            alloc,
            "{{\"_parent_unit_key\":{f},\"_artifact_unit_fingerprint\":\"unit-fingerprint\"}}",
            .{std.json.fmt(unit_key, .{})},
        ),
    };
    var result = try reshapeChunkBackedResult(alloc, .{
        .return_mode = .unit,
        .limit = 1,
        .include_stored = true,
        .hierarchy_include_unit = true,
        .defer_hierarchy_child_hydration = true,
    }, .{
        .alloc = alloc,
        .hits = raw_hits,
        .total_hits = 1,
    }, .{
        .ctx = null,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
        .load_parent_stored = TestChunkParentShaper.loadParentStored,
        .load_many_projected_stored = Loader.loadMissing,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expect(std.mem.indexOf(
        u8,
        result.hits[0].stored_data orelse return error.TestUnexpectedResult,
        hierarchy_navigation.grouped_unit_revision_envelope_field,
    ) != null);
    try std.testing.expect(result.hits[0].ancestor_unit_data == null);
}

test "reshapeChunkBackedResult preserves nested chunk artifact refs" {
    const alloc = std.testing.allocator;

    var raw_hits = try alloc.alloc(types.SearchHit, 1);
    raw_hits[0] = .{
        .id = try alloc.dupe(u8, "doc:a#0"),
        .score = 0.4,
        .artifact_ref = .{
            .document_id = try alloc.dupe(u8, "doc:a"),
            .name = try alloc.dupe(u8, "document_chunks_v1"),
            .kind = .chunk,
            .chunk_id = 0,
            .unit_id = try alloc.dupe(u8, "page:000001"),
        },
    };

    var result = try reshapeChunkBackedResult(alloc, .{
        .return_mode = .parent_with_chunks,
        .limit = 1,
        .include_stored = false,
    }, .{
        .alloc = alloc,
        .hits = raw_hits,
        .total_hits = 1,
    }, .{
        .ctx = null,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
        .load_parent_stored = TestChunkParentShaper.loadParentStored,
    });
    defer result.deinit();

    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
    try std.testing.expectEqual(@as(usize, 1), result.hits[0].chunk_hits.len);
    const artifact_ref = result.hits[0].chunk_hits[0].artifact_ref orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("doc:a", artifact_ref.document_id);
    try std.testing.expectEqualStrings("document_chunks_v1", artifact_ref.name);
    try std.testing.expectEqual(types.ArtifactKind.chunk, artifact_ref.kind);
    try std.testing.expectEqual(@as(?u32, 0), artifact_ref.chunk_id);
    try std.testing.expectEqualStrings("page:000001", artifact_ref.unit_id.?);
}

test "externalizeSearchResultArtifactIds preserves hit ordinals" {
    const alloc = std.testing.allocator;

    const top_ref = types.ArtifactRef{
        .document_id = @constCast("doc:a"),
        .name = @constCast("body_chunks_v1"),
        .kind = .chunk,
        .chunk_id = 0,
    };
    const graph_ref = types.ArtifactRef{
        .document_id = @constCast("doc:b"),
        .name = @constCast("body_chunks_v1"),
        .kind = .chunk,
        .chunk_id = 1,
    };

    var result = types.SearchResult{
        .alloc = alloc,
        .hits = try alloc.alloc(types.SearchHit, 1),
        .total_hits = 1,
        .graph_results = try alloc.alloc(types.GraphSearchResult, 1),
    };
    defer result.deinit();

    result.hits[0] = .{
        .id = try artifact_ids.internalKeyForArtifactRefAlloc(alloc, top_ref),
        .doc_ordinal = 17,
        .score = 1.0,
    };
    result.graph_results[0] = .{
        .name = try alloc.dupe(u8, "neighbors"),
        .hits = try alloc.alloc(types.SearchHit, 1),
        .total_hits = 1,
    };
    result.graph_results[0].hits[0] = .{
        .id = try artifact_ids.internalKeyForArtifactRefAlloc(alloc, graph_ref),
        .doc_ordinal = 23,
        .score = 0.5,
    };

    try externalizeSearchResultArtifactIds(alloc, &result);

    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 17), result.hits[0].doc_ordinal);
    try std.testing.expectEqualStrings("af1:chunk:ZG9jOmE:Ym9keV9jaHVua3NfdjE:0", result.hits[0].id);
    try std.testing.expectEqual(@as(?doc_set.DocOrdinal, 23), result.graph_results[0].hits[0].doc_ordinal);
    try std.testing.expectEqualStrings("af1:chunk:ZG9jOmI:Ym9keV9jaHVua3NfdjE:1", result.graph_results[0].hits[0].id);
}

test "externalizeSearchResultArtifactIds externalizes nested unit chunk hits" {
    const alloc = std.testing.allocator;

    const unit_chunk_ref = types.ArtifactRef{
        .document_id = @constCast("doc:a"),
        .name = @constCast("document_chunks_v1"),
        .kind = .chunk,
        .chunk_id = 0,
        .unit_id = @constCast("page:000001"),
    };

    var result = types.SearchResult{
        .alloc = alloc,
        .hits = try alloc.alloc(types.SearchHit, 1),
        .total_hits = 1,
    };
    defer result.deinit();

    result.hits[0] = .{
        .id = try alloc.dupe(u8, "doc:a"),
        .chunk_hits = try alloc.alloc(types.ChunkHit, 1),
    };
    result.hits[0].chunk_hits[0] = .{
        .id = try artifact_ids.internalKeyForArtifactRefAlloc(alloc, unit_chunk_ref),
    };

    try externalizeSearchResultArtifactIds(alloc, &result);

    try std.testing.expectEqualStrings("doc:a", result.hits[0].id);
    try std.testing.expectEqual(@as(usize, 1), result.hits[0].chunk_hits.len);
    try std.testing.expectEqualStrings(
        "af1:chunk:ZG9jOmE:ZG9jdW1lbnRfY2h1bmtzX3Yx:0:unit:cGFnZTowMDAwMDE",
        result.hits[0].chunk_hits[0].id,
    );
    const artifact_ref = result.hits[0].chunk_hits[0].artifact_ref orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("doc:a", artifact_ref.document_id);
    try std.testing.expectEqualStrings("document_chunks_v1", artifact_ref.name);
    try std.testing.expectEqual(types.ArtifactKind.chunk, artifact_ref.kind);
    try std.testing.expectEqual(@as(?u32, 0), artifact_ref.chunk_id);
    try std.testing.expectEqualStrings("page:000001", artifact_ref.unit_id.?);
}

test "externalizeSearchResultArtifactIds preserves public nested identity and revisions across coordinator passes" {
    const Harness = struct {
        fn run(a: Allocator) !void {
            const ref: types.ArtifactRef = .{
                .document_id = @constCast("doc:a"),
                .name = @constCast("chunks"),
                .kind = .chunk,
                .chunk_id = 3,
                .unit_id = @constCast("page:1"),
                .revision = @constCast("payload-cut"),
                .derivation_revision = @constCast("producer-cut"),
            };
            var hit: types.ChunkHit = .{ .id = try artifact_ids.internalKeyForArtifactRefAlloc(a, ref) };
            defer hit.deinit(a);
            hit.artifact_ref = try ref.clone(a);
            for (0..3) |_| {
                try externalizeChunkHitIdentity(a, &hit);
                const actual = hit.artifact_ref orelse return error.TestUnexpectedResult;
                try std.testing.expectEqualStrings("doc:a", actual.document_id);
                try std.testing.expectEqualStrings("chunks", actual.name);
                try std.testing.expectEqualStrings("page:1", actual.unit_id.?);
                try std.testing.expectEqual(@as(?u32, 3), actual.chunk_id);
                try std.testing.expectEqualStrings("payload-cut", actual.revision.?);
                try std.testing.expectEqualStrings("producer-cut", actual.derivation_revision.?);
            }
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

test "externalizeSearchResultArtifactIds preserves source-only evidence at a literal public artifact ID" {
    const a = std.testing.allocator;
    const literal = "af1:chunk:c291cmNl:cGFydHM:0";
    var hit = types.SearchHit{ .id = try a.dupe(u8, literal) };
    defer hit.deinit(a);
    hit.chunk_hits = try a.alloc(types.ChunkHit, 1);
    hit.chunk_hits[0] = .{ .id = &.{} };
    hit.chunk_hits[0].id = try a.dupe(u8, literal);
    for (0..2) |_| {
        try externalizeSearchHitIdentity(a, &hit);
        try std.testing.expect(hit.artifact_ref == null);
        try std.testing.expect(hit.chunk_hits[0].artifact_ref == null);
        try std.testing.expectEqualStrings(literal, hit.chunk_hits[0].id);
    }
}

test "externalizeSearchResultArtifactIds leaves literal nested source IDs untyped" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "af1:chunk:ZG9j:Ym9keV9jaHVua3M:0", "af1:bad" }) |literal| {
        const embedding: types.ArtifactRef = .{ .document_id = @constCast(literal), .name = @constCast("vectors"), .kind = .embedding };
        for (0..3) |variant| {
            var hit: types.ChunkHit = .{ .id = if (variant == 0)
                try internal_keys.documentKeyAlloc(a, literal)
            else
                try a.dupe(u8, literal) };
            defer hit.deinit(a);
            if (variant == 2) hit.artifact_ref = try embedding.clone(a);
            for (0..2) |_| {
                try externalizeChunkHitIdentity(a, &hit);
                try std.testing.expect(hit.artifact_ref == null);
                try std.testing.expectEqualStrings(literal, hit.id);
            }
        }
    }
}

test "externalizeSearchResultArtifactIds rejects mismatched public nested provenance" {
    const a = std.testing.allocator;
    const ref: types.ArtifactRef = .{ .document_id = @constCast("doc:a"), .name = @constCast("chunks"), .kind = .chunk, .chunk_id = 0 };
    var hit: types.ChunkHit = .{ .id = try artifact_ids.artifactPublicIdAlloc(a, ref) };
    defer hit.deinit(a);
    hit.artifact_ref = try ref.clone(a);
    hit.artifact_ref.?.chunk_id = 1;
    try std.testing.expectError(error.InvalidChunkArtifact, externalizeChunkHitIdentity(a, &hit));
}

test "reshapeChunkBackedResult source grouping folds assets embeddings and mixed members before paging" {
    const alloc = std.testing.allocator;
    for (0..3) |variant| {
        for ([_]types.ReturnMode{ .parent, .parent_with_chunks, .member, .chunk }) |mode| {
            for (0..2) |offset| {
                const hits = try alloc.alloc(types.SearchHit, 3);
                for (hits, 0..) |*hit, i| {
                    const document_id: []const u8 = if (i == 1) "doc:b" else "doc:a";
                    hit.* = .{
                        .id = try std.fmt.allocPrint(alloc, "{s}#{d}", .{ document_id, i }),
                        .doc_ordinal = if (i == 1) 8 else 7,
                        .score = if (i == 0) 0.2 else if (i == 1) 0.7 else 0.9,
                        .distance = if (i == 0) 0.8 else if (i == 1) 0.3 else 0.1,
                        .artifact_ref = .{
                            .document_id = try alloc.dupe(u8, document_id),
                            .name = try alloc.dupe(u8, if (i == 0) "first" else "second"),
                            .kind = if (variant == 0) .asset else if (variant == 1 or i == 0) .embedding else .chunk,
                            .unit_id = if (variant == 0) try std.fmt.allocPrint(alloc, "page:{d}", .{i}) else null,
                            .chunk_id = if (variant == 2 and i != 0) @intCast(i) else null,
                        },
                    };
                }
                var result = try reshapeChunkBackedResult(alloc, .{
                    .return_mode = mode,
                    .offset = if (mode == .member or mode == .chunk) 0 else @intCast(offset),
                    .limit = if (mode == .member or mode == .chunk) 3 else 1,
                    .include_stored = false,
                }, .{ .alloc = alloc, .hits = hits, .total_hits = 3 }, .{
                    .ctx = null,
                    .resolve_parent_id = TestChunkParentShaper.resolveParentId,
                    .load_parent_stored = TestChunkParentShaper.loadParentStored,
                });
                defer result.deinit();
                if (mode == .member or mode == .chunk) {
                    // Raw modes retain every distinct source/unit identity.
                    try std.testing.expectEqual(@as(u32, 3), result.total_hits);
                    try std.testing.expectEqual(@as(usize, 3), result.hits.len);
                } else {
                    try std.testing.expectEqual(@as(u32, 2), result.total_hits);
                    try std.testing.expectEqual(@as(usize, 1), result.hits.len);
                    const hit = result.hits[0];
                    try std.testing.expectEqualStrings(if (offset == 0) "doc:a" else "doc:b", hit.id);
                    try std.testing.expectEqual(@as(?f32, if (offset == 0) 0.9 else 0.7), hit.score);
                    try std.testing.expectEqual(@as(?f32, if (offset == 0) 0.1 else 0.3), hit.distance);
                    if (mode == .parent_with_chunks) {
                        try std.testing.expectEqual(@as(usize, if (variant == 2) 1 else 0), hit.chunk_hits.len);
                    }
                }
            }
        }
    }
}

test "parent field filter cache releases full rows before the next batch and the output arena" {
    const Fixture = struct {
        const count = 513;
        reads: usize = 0,
        batches: usize = 0,
        fn one(ctx: ?*anyopaque, a: Allocator, req: types.SearchRequest, key: []const u8) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            try std.testing.expect(req.include_all_fields and req.fields.len == 0);
            self.reads += 1;
            const value = try a.alloc(u8, 16 * 1024);
            @memset(value, ' ');
            const category: []const u8 = if (std.mem.eql(u8, key, "doc:0")) "garden" else "office";
            _ = std.fmt.bufPrint(value, "{{\"category\":\"{s}\"}}", .{category}) catch unreachable;
            return value;
        }
        fn many(ctx: ?*anyopaque, a: Allocator, req: types.SearchRequest, keys: []const []const u8) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.batches += 1;
            try std.testing.expect(keys.len != 0 and keys.len <= 256);
            const result = try a.alloc(?[]u8, keys.len);
            @memset(result, null);
            errdefer freeOptionalOwnedBytes(a, result);
            for (result, keys) |*slot, key| slot.* = try one(ctx, a, req, key);
            return result;
        }
    };
    for ([_]bool{ false, true }) |batched| {
        var fixture = Fixture{};
        var budget = @import("../../lite/test_allocator.zig").BudgetAllocator{ .backing = std.testing.allocator };
        var arena = std.heap.ArenaAllocator.init(budget.allocator());
        defer arena.deinit();
        const a = arena.allocator();
        const hits = try a.alloc(types.SearchHit, Fixture.count + 1);
        for (hits, 0..) |*hit, i| hit.* = .{ .id = try std.fmt.allocPrint(a, "doc:{d}#{d}", .{ i % Fixture.count, i }) };
        const before = budget.live;
        var output = try applyStoredSearchPatternFilters(a, .{
            .return_mode = .member,
            .fields = &.{"body"},
            .filter_query_json = "{\"term\":{\"category\":\"garden\"}}",
        }, .{ .alloc = a, .hits = hits, .total_hits = @intCast(hits.len) }, .{
            .ctx = &fixture,
            .load_stored = TestStoredLoader.loadStored,
            .resolve_parent_id = TestParentFieldFilterLoader.resolveParentId,
            .load_parent_stored = Fixture.one,
            .load_parent_stored_many = if (batched) Fixture.many else null,
        });
        defer output.deinit();
        try std.testing.expectEqual(2, output.hits.len);
        try std.testing.expectEqualStrings("doc:0#0", output.hits[0].id);
        try std.testing.expectEqualStrings("doc:0#513", output.hits[1].id);
        try std.testing.expectEqual(Fixture.count, fixture.reads);
        // All 513 parent values cross the loader. Only a single batch
        // may be live at once and none may escape into the result arena.
        try std.testing.expect(budget.peak - before < 6 * 1024 * 1024);
        try std.testing.expect(budget.live - before < 1024 * 1024);
        try std.testing.expectEqual(@as(usize, if (batched) 3 else 0), fixture.batches);
    }
}

test "parent field filter cache preserves hits on late batch failure or cancellation" {
    const a = std.testing.allocator;
    const Mode = enum { short, long, failed, cancelled };
    const Loader = struct {
        mode: Mode,
        calls: usize = 0,
        stop: std.atomic.Value(bool) = .init(false),
        fn read(raw: ?*anyopaque, alloc: Allocator, _: types.SearchRequest, keys: []const []const u8) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            var n = keys.len;
            if (self.calls == 2) switch (self.mode) {
                .short => n -= 1,
                .long => n += 1,
                .failed => return error.InjectedFailure,
                .cancelled => self.stop.store(true, .release),
            };
            const rows = try alloc.alloc(?[]u8, n);
            @memset(rows, null);
            errdefer freeOptionalOwnedBytes(alloc, rows);
            for (rows) |*row| row.* = try alloc.dupe(u8, "{}");
            return rows;
        }
    };
    const hits = try a.alloc(types.SearchHit, 257);
    var raw = types.SearchResult{ .alloc = a, .hits = hits, .total_hits = @intCast(hits.len) };
    defer raw.deinit();
    @memset(hits, .{ .id = &.{} });
    for (hits, 0..) |*hit, i| hit.id = try std.fmt.allocPrint(a, "row:{d}#0", .{i});
    for (std.meta.tags(Mode)) |mode| {
        var loader = Loader{ .mode = mode };
        const expected: anyerror = switch (mode) {
            .short, .long => error.InvalidSearchResult,
            .failed => error.InjectedFailure,
            .cancelled => error.Cancelled,
        };
        try std.testing.expectError(expected, applyStoredSearchPatternFilters(a, .{
            .return_mode = .member,
            .filter_query_json = "{\"term\":{\"category\":\"garden\"}}",
        }, raw, .{
            .ctx = &loader,
            .worker_stop = &loader.stop,
            .load_stored = TestStoredLoader.loadStored,
            .resolve_parent_id = TestParentFieldFilterLoader.resolveParentId,
            .load_parent_stored = TestChunkParentShaper.loadParentStored,
            .load_parent_stored_many = Loader.read,
        }));
        try std.testing.expectEqual(2, loader.calls);
        try std.testing.expectEqualStrings("row:0#0", raw.hits[0].id);
        try std.testing.expectEqualStrings("row:256#0", raw.hits[256].id);
    }
}

test "parent field filter cache charges logical verification per member" {
    const a = std.testing.allocator;
    var loader = TestParentFieldFilterLoader{};
    const hits = try a.alloc(types.SearchHit, 2);
    var raw = types.SearchResult{ .alloc = a, .hits = hits, .total_hits = 2 };
    defer raw.deinit();
    @memset(hits, .{ .id = &.{} });
    hits[0].id = try a.dupe(u8, "doc:a#0");
    hits[1].id = try a.dupe(u8, "doc:a#1");
    try std.testing.expectError(error.ValueSearchLimitExceeded, applyStoredSearchPatternFilters(a, .{
        .return_mode = .member,
        .filter_query_json = "{\"value\":{\"kind\":\"equals\",\"field\":\"category\",\"text\":\"garden\"}}",
        .value_search_execution = .{ .allow_scan = true, .max_documents = 1 },
    }, raw, .{
        .ctx = &loader,
        .load_stored = TestParentFieldFilterLoader.loadStored,
        .resolve_parent_id = TestParentFieldFilterLoader.resolveParentId,
        .load_parent_stored = TestParentFieldFilterLoader.loadParentStored,
    }));
    try std.testing.expectEqual(1, loader.load_parent_calls);
}

test "parent field filter cache owns allocation failures and preserves input" {
    const Harness = struct {
        fn run(alloc: Allocator) !void {
            const ids = [_][]const u8{ "doc:a#0", "doc:a#1", "doc:b#0", "doc:c#0", "doc:c#1" };
            var raw = types.SearchResult{ .alloc = alloc, .hits = &.{}, .total_hits = ids.len };
            defer raw.deinit();
            raw.hits = try alloc.alloc(types.SearchHit, ids.len);
            for (raw.hits) |*hit| hit.* = .{ .id = &.{} };
            for (raw.hits, ids) |*hit, id| hit.id = try alloc.dupe(u8, id);
            var loader = TestParentFieldFilterLoader{};
            var result = applyStoredSearchPatternFilters(alloc, .{
                .return_mode = .member,
                .filter_query_json = "{\"term\":{\"category\":\"garden\"}}",
            }, raw, .{
                .ctx = &loader,
                .load_stored = TestParentFieldFilterLoader.loadStored,
                .resolve_parent_id = TestParentFieldFilterLoader.resolveParentId,
                .load_parent_stored = TestParentFieldFilterLoader.loadParentStored,
            }) catch |err| {
                // A failed cache/load/filter operation must leave the input
                // owned by the caller, including every member identity.
                try std.testing.expectEqual(@as(usize, ids.len), raw.hits.len);
                for (raw.hits, ids) |hit, id| try std.testing.expectEqualStrings(id, hit.id);
                return err;
            };
            raw = .{ .alloc = alloc, .hits = &.{}, .total_hits = 0 };
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 2), result.hits.len);
            try std.testing.expectEqual(@as(usize, 3), loader.load_parent_calls);
            try std.testing.expectEqual(@as(usize, 0), loader.load_stored_calls);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

test "external lake chunk postprocessing owns parent and member hydration failures exactly once" {
    const a = std.testing.allocator;
    const Failure = struct {
        fn parent(_: ?*anyopaque, alloc: Allocator, _: types.SearchHit) ![]u8 {
            return alloc.dupe(u8, "doc:a");
        }
        fn stored(_: ?*anyopaque, _: Allocator, _: []const u8) !?[]u8 {
            return error.TestStoredLoadFailure;
        }
        fn parentStored(_: ?*anyopaque, _: Allocator, _: types.SearchRequest, _: []const u8) !?[]u8 {
            return error.TestStoredLoadFailure;
        }
    };
    const processor: SearchResultPostprocessor = .{
        .ctx = null,
        .is_visible = TestPostprocessor.isVisible,
        .resolve_parent_id = Failure.parent,
        .load_parent_stored = Failure.parentStored,
        .load_stored = Failure.stored,
    };
    for ([_]bool{ false, true }) |vector| for ([_]types.ReturnMode{ .parent, .member }) |mode| {
        const hits = try a.alloc(types.SearchHit, 1);
        hits[0] = .{ .id = try internal_keys.chunkArtifactKeyAlloc(a, "doc:a", "chunks", 0) };
        const raw: types.SearchResult = .{ .alloc = a, .hits = hits, .total_hits = 1 };
        const req: types.SearchRequest = .{ .return_mode = mode, .include_stored = true };
        if (vector) try std.testing.expectError(error.TestStoredLoadFailure, postprocessVectorSearchResult(a, req, raw, true, processor)) else try std.testing.expectError(error.TestStoredLoadFailure, postprocessTextSearchResult(a, req, raw, true, processor));
    };
}

test "reshapeChunkBackedResult reads unit metadata within a fixed scratch budget" {
    const a = std.testing.allocator;
    const unit = try internal_keys.documentUnitArtifactKeyAlloc(a, "doc", "pages", "page");
    defer a.free(unit);
    const chunk = try internal_keys.documentUnitChunkArtifactKeyAlloc(a, "doc", "parts", "page", 1);
    defer a.free(chunk);
    // Older chunks can lack a producer. That must not erase the source.
    var legacy = try parseChunkAncestorInfoAlloc(a, chunk, "{\"_source_artifact_name\":null}");
    defer legacy.deinit(a);
    try std.testing.expectEqualStrings("doc", legacy.parent_doc_key);
    try std.testing.expect(legacy.unit_key == null);
    var raw: std.ArrayList(u8) = .empty;
    defer raw.deinit(a);
    try raw.appendSlice(a, "{\"boxes\":[");
    for (0..1024) |_| try raw.appendSlice(a, "[2,1,2,1],");
    try raw.print(a, "null],\"_parent_\\u0075nit_key\":{f},", .{std.json.fmt(unit, .{})});
    try raw.appendSlice(a, "\"_artifact_unit_fingerprint\":\"r\\u0031\",\"_source_artifact_name\":\"p\\u0061ges\"}");
    for ([_]bool{ false, true }) |group| {
        var budget: @import("../../../sql/memory_budget.zig") = .{ .backing = a, .limit = 64 * 1024 };
        const work = budget.allocator();
        if (group) {
            var identity = try resolveHitUnitIdentity(work, .{ .id = chunk }, raw.items);
            defer identity.deinit(work);
            try std.testing.expectEqualStrings(unit, identity.key);
            try std.testing.expectEqualStrings("r1", identity.fingerprint.?);
        } else {
            var info = try parseChunkAncestorInfoAlloc(work, chunk, raw.items);
            defer info.deinit(work);
            try std.testing.expectEqualStrings("doc", info.parent_doc_key);
            try std.testing.expectEqualStrings(unit, info.unit_key.?);
        }
        try std.testing.expect(!budget.exhausted);
        try std.testing.expectEqual(0, budget.live);
    }
}

test "reshapeChunkBackedResult requires unambiguous string unit markers" {
    const a = std.testing.allocator;
    const unit = try internal_keys.documentUnitArtifactKeyAlloc(a, "doc", "pages", "page");
    defer a.free(unit);
    const hit: types.SearchHit = .{ .id = @constCast("chunk") };
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(a);
    try bytes.appendSlice(a, "{\"_parent_unit_key\":[");
    for (unit, 0..) |byte, i| {
        if (i != 0) try bytes.append(a, ',');
        try bytes.print(a, "{d}", .{byte});
    }
    try bytes.appendSlice(a, "]}");
    try std.testing.expectError(error.InvalidChunkArtifact, resolveHitUnitIdentity(a, hit, bytes.items));
    try std.testing.expectError(error.InvalidChunkArtifact, chunkBelongsToUnit(a, unit, bytes.items));
    const malformed = try std.fmt.allocPrint(a, "{{\"_parent_unit_key\":{f},\"data\":{{\"a\":1,\"a\":2}}}}", .{std.json.fmt(unit, .{})});
    defer a.free(malformed);
    try std.testing.expectError(error.DuplicateField, resolveHitUnitIdentity(a, hit, malformed));
    const duplicate = try std.fmt.allocPrint(a, "{{\"_parent_unit_key\":{f},\"_parent_unit_\\u006bey\":{f}}}", .{ std.json.fmt(unit, .{}), std.json.fmt(unit, .{}) });
    defer a.free(duplicate);
    try std.testing.expectError(error.DuplicateField, resolveHitUnitIdentity(a, hit, duplicate));
    try std.testing.expectError(error.InvalidChunkArtifact, chunkBelongsToUnit(a, unit, duplicate));
}

test "reshapeChunkBackedResult projects one unit before distributing it to siblings" {
    const Test = struct {
        body: []const u8,
        units: usize = 0,

        fn many(raw: ?*anyopaque, a: Allocator, keys: []const []const u8) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            const values = try a.alloc(?[]u8, keys.len);
            @memset(values, null);
            errdefer freeOptionalOwnedBytes(a, values);
            for (keys, values) |key, *slot| {
                if (internal_keys.isDocumentUnitArtifactRecordKey(key)) {
                    self.units += 1;
                    slot.* = try a.dupe(u8, self.body);
                } else {
                    slot.* = try a.dupe(u8, "{\"_source_artifact_name\":\"units\"}");
                }
            }
            return values;
        }
    };
    const a = std.testing.allocator;
    const pad = try a.alloc(u8, 32 * 1024);
    defer a.free(pad);
    @memset(pad, 'a');
    const raw = try std.mem.concat(a, u8, &.{ "{\"text\":\"", pad, "\",\"spans\":[3,7.00000000000000001],\"_artifact_unit_fingerprint\":\"private\"}" });
    defer a.free(raw);
    for ([_]bool{ false, true }) |unit| {
        var test_loader: Test = .{ .body = raw };
        var budget: @import("../../../sql/memory_budget.zig") = .{ .backing = a, .limit = 256 * 1024 };
        var output = std.heap.ArenaAllocator.init(budget.allocator());
        defer output.deinit();
        const out = output.allocator();
        const hits = try out.alloc(types.SearchHit, if (unit) 1 else 32);
        for (hits, 0..) |*hit, i| hit.* = .{
            .id = if (unit)
                try internal_keys.documentUnitArtifactKeyAlloc(out, "doc", "units", "page")
            else
                try internal_keys.documentUnitChunkArtifactKeyAlloc(out, "doc", "parts", "page", @intCast(i)),
        };
        var result: types.SearchResult = .{ .alloc = out, .hits = hits, .total_hits = @intCast(hits.len) };
        defer result.deinit();
        try hydrateDirectMemberPage(.{
            .return_mode = .member,
            .include_stored = false,
            .hierarchy_include_unit = true,
            .preserve_json_numbers = true,
            .hierarchy_unit_include_all_fields = false,
            .hierarchy_unit_fields = &.{ "spans.1", "_artifact_unit_fingerprint" },
        }, &result, .{ .ctx = &test_loader, .load_stored = null, .load_many_stored = Test.many });
        try std.testing.expectEqual(1, test_loader.units);
        try std.testing.expect(!budget.exhausted);
        for (hits, 0..) |hit, i| {
            try std.testing.expect(hit.stored_data == null and hit.projected_ancestors.unit);
            try std.testing.expectEqualStrings("{\"spans\":[7.00000000000000001]}", hit.ancestor_unit_data.?);
            if (i != 0) try std.testing.expect(hit.ancestor_unit_data.?.ptr != hits[0].ancestor_unit_data.?.ptr);
        }
    }
}

test "reshapeChunkBackedResult releases discarded member bodies outside the result arena" {
    const Loader = struct {
        fn many(_: ?*anyopaque, a: Allocator, keys: []const []const u8) ![]?[]u8 {
            try std.testing.expect(keys.len <= member_batch_size);
            const values = try a.alloc(?[]u8, keys.len);
            @memset(values, null);
            errdefer freeOptionalOwnedBytes(a, values);
            for (keys, values) |key, *slot| {
                if (internal_keys.isDocumentUnitArtifactRecordKey(key)) {
                    // All members in this window refer to the same unit.
                    try std.testing.expectEqual(1, keys.len);
                    slot.* = try a.dupe(u8, "unit");
                    continue;
                }
                const bytes = try a.alloc(u8, 16 * 1024);
                @memset(bytes, ' ');
                const json = "{\"_source_artifact_name\":\"units\"}";
                @memcpy(bytes[0..json.len], json);
                slot.* = bytes;
            }
            return values;
        }
    };
    for ([_]bool{ false, true }) |projected| {
        var output = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer output.deinit();
        const a = output.allocator();
        const hits = try a.alloc(types.SearchHit, member_batch_size + 1);
        for (hits, 0..) |*hit, i| hit.* = .{
            .id = try internal_keys.documentUnitChunkArtifactKeyAlloc(a, "doc", "chunks", "page:000001", @intCast(i)),
            .stored_data = if (projected and i != 0) try a.dupe(u8, "projection") else null,
        };
        const before = output.queryCapacity();
        var result: types.SearchResult = .{ .alloc = a, .hits = hits, .total_hits = @intCast(hits.len) };
        defer result.deinit();
        try hydrateDirectMemberPage(.{
            .return_mode = .member,
            .include_stored = projected,
            .hierarchy_include_unit = true,
        }, &result, .{ .ctx = null, .load_stored = null, .load_many_stored = Loader.many });
        // Only one missing projection can retain a full chunk. More than
        // 4 MiB cross the loader over two windows but the rest is scratch.
        try std.testing.expect(output.queryCapacity() - before < 1024 * 1024);
        for (hits, 0..) |hit, i| {
            try std.testing.expectEqualStrings("unit", hit.ancestor_unit_data.?);
            if (!projected) {
                try std.testing.expect(hit.stored_data == null);
            } else if (i == 0) {
                try std.testing.expectEqual(16 * 1024, hit.stored_data.?.len);
            } else try std.testing.expectEqualStrings("projection", hit.stored_data.?);
        }
    }
}

test "db source visibility grouped member pointers own projected bodies and revisions" {
    const Loader = struct {
        reads: usize = 0,
        calls: usize = 0,
        const body = "{\"text\":\"chunk\",\"_source_artifact_name\":\"pages\"}";

        fn read(ctx: ?*anyopaque, a: Allocator, keys: []const []const u8) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.reads += keys.len;
            self.calls += 1;
            const rows = try a.alloc(?[]u8, keys.len);
            @memset(rows, null);
            errdefer freeOptionalOwnedBytes(a, rows);
            for (keys, rows) |key, *row| row.* = try a.dupe(u8, if (internal_keys.isChunkArtifactRecordKey(key))
                body
            else if (internal_keys.isDocumentUnitArtifactRecordKey(key))
                "{\"n\":2,\"hidden\":1}"
            else
                "{\"title\":\"doc\",\"hidden\":2}");
            return rows;
        }
        fn project(_: ?*anyopaque, a: Allocator, req: types.SearchRequest, _: []const u8, raw: []const u8) ![]u8 {
            return (try @import("../document_query.zig").lookupJsonWithOutput(a, a, raw, .{ .fields = req.fields, .include_all_fields = false })).json;
        }
        fn digest(_: ?*anyopaque, _: Allocator, _: types.ArtifactRef, payload: []const u8) !?[32]u8 {
            try std.testing.expectEqualStrings(body, payload);
            return @as([32]u8, @splat(7));
        }
        fn run(a: Allocator) !void {
            var loader: @This() = .{};
            var pair: [2]types.ChunkHit = @splat(.{ .id = &.{} });
            defer for (&pair) |*hit| hit.deinit(a);
            for (&pair, 0..) |*hit, i| {
                hit.id = try internal_keys.documentUnitChunkArtifactKeyAlloc(a, "doc", "chunks", "p1", @intCast(i));
                hit.artifact_ref = try artifact_ids.decodeArtifactRefAlloc(a, hit.id);
            }
            const selected = [_]*types.ChunkHit{ &pair[1], &pair[0] };
            try hydrateGroupedMemberBatch(.{
                .include_stored = true,
                .include_all_fields = false,
                .fields = &.{"text"},
                .hierarchy_include_source = true,
                .hierarchy_source_include_all_fields = false,
                .hierarchy_source_fields = &.{"title"},
                .hierarchy_include_unit = true,
                .hierarchy_unit_include_all_fields = false,
                .hierarchy_unit_fields = &.{"n"},
            }, a, &selected, .{ .ctx = &loader, .load_stored = null, .load_many_stored = read, .project = project, .artifact_derivation_digest = digest });
            try std.testing.expectEqual(3, loader.calls);
            try std.testing.expectEqual(4, loader.reads);
            for (pair) |hit| {
                try std.testing.expect(hit.projected_match and hit.projected_ancestors.source and hit.projected_ancestors.unit);
                try std.testing.expectEqualStrings("{\"text\":\"chunk\"}", hit.stored_data.?);
                try std.testing.expectEqualStrings("{\"n\":2}", hit.ancestor_unit_data.?);
                try std.testing.expectEqualStrings("{\"title\":\"doc\"}", hit.ancestor_source_data.?);
                try std.testing.expect(hit.artifact_ref.?.revision != null and hit.artifact_ref.?.derivation_revision != null);
            }
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Loader.run, .{});
}

test "direct member batches share source reads without sharing result ownership" {
    const Harness = struct {
        reads: usize = 0,
        projections: usize = 0,

        fn project(ctx: ?*anyopaque, a: Allocator, _: types.SearchRequest, _: []const u8, bytes: []const u8) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.projections += 1;
            return a.dupe(u8, bytes);
        }

        fn read(ctx: ?*anyopaque, a: Allocator, keys: []const []const u8) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.reads += keys.len;
            const out = try a.alloc(?[]u8, keys.len);
            @memset(out, null);
            errdefer freeOptionalOwnedBytes(a, out);
            for (keys, out) |key, *body| body.* = try a.dupe(u8, if (internal_keys.isChunkArtifactRecordKey(key)) "{}" else key);
            return out;
        }

        fn run(a: Allocator, stored: bool) !void {
            var self: @This() = .{};
            const docs = [_][]const u8{ "a", "b", "a", "b", "a" };
            const hits = try a.alloc(types.SearchHit, docs.len);
            @memset(hits, .{ .id = &.{} });
            var result: types.SearchResult = .{ .alloc = a, .hits = hits, .total_hits = docs.len };
            defer result.deinit();
            for (hits, docs, 0..) |*hit, id, i| {
                const primary = i == 0 or i == 4;
                const template: types.SearchHit = .{
                    .id = @constCast(id),
                    .artifact_ref = .{
                        .document_id = @constCast(id),
                        .kind = if (primary) .embedding else .chunk,
                        .name = @constCast(if (i == 0) "x" else "y"),
                        .chunk_id = if (primary) null else @intCast(i),
                    },
                };
                hit.* = try template.clone(a);
            }
            try hydrateDirectMemberPage(.{
                .include_stored = stored,
                .hierarchy_include_source = true,
                .hierarchy_source_include_all_fields = stored,
                .hierarchy_source_fields = if (stored) &.{} else &.{"title"},
            }, &result, .{ .ctx = &self, .project = project, .load_primary_embeddings = true, .load_stored = null, .load_many_stored = read });
            // Three chunks, one body per distinct source. The first
            // source was already in the member read for both producers.
            try std.testing.expectEqual(5, self.reads);
            // A projection can read auxiliary rows, e.g. _chunks. Run
            // it only once per document within the batch.
            try std.testing.expectEqual(@as(usize, if (stored) 0 else 2), self.projections);
            for (hits, docs) |hit, id| {
                try std.testing.expectEqualStrings(id, hit.ancestor_source_data.?);
                try std.testing.expectEqual(stored, hit.stored_data != null);
                try std.testing.expectEqual(!stored, hit.projected_ancestors.source);
            }
        }
    };
    for ([_]bool{ false, true }) |stored| try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{stored});
}

test "reshapeChunkBackedResult validates direct member and ancestor batches and releases partial results" {
    const a = std.testing.allocator;
    const Loader = struct {
        calls: usize = 0,
        fail_at: usize,
        cancel: bool,
        stop: std.atomic.Value(bool) = .init(false),

        fn read(raw: ?*anyopaque, alloc: Allocator, keys: []const []const u8) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            const fail = self.calls == self.fail_at;
            if (fail and self.cancel) self.stop.store(true, .release);
            const out = try alloc.alloc(?[]u8, keys.len + @as(usize, @intFromBool(fail and !self.cancel)));
            @memset(out, null);
            errdefer freeOptionalOwnedBytes(alloc, out);
            for (out) |*value| value.* = try alloc.dupe(u8, "{\"_source_artifact_name\":\"units\"}");
            return out;
        }
    };

    for ([_]bool{ false, true }) |cancel| for (1..4) |fail_at| {
        var loader: Loader = .{ .cancel = cancel, .fail_at = fail_at };
        const hits = try a.alloc(types.SearchHit, 1);
        hits[0] = .{ .id = try internal_keys.documentUnitChunkArtifactKeyAlloc(a, "doc", "chunks", "page:000001", 0) };
        const result = reshapeChunkBackedResult(a, .{
            .return_mode = .member,
            .include_stored = true,
            .hierarchy_include_source = true,
            .hierarchy_include_unit = true,
        }, .{ .alloc = a, .hits = hits, .total_hits = 1 }, .{
            .ctx = &loader,
            .worker_stop = &loader.stop,
            .resolve_parent_id = TestChunkParentShaper.resolveParentId,
            .load_parent_stored = TestChunkParentShaper.loadParentStored,
            .load_many_stored = Loader.read,
        });
        if (result) |value| {
            var unexpected = value;
            unexpected.deinit();
            return error.TestUnexpectedResult;
        } else |err| {
            try std.testing.expectEqual(@as(anyerror, if (cancel) error.Cancelled else error.InvalidChunkArtifact), err);
        }
        try std.testing.expectEqual(fail_at, loader.calls);
    };
}

test "native asset members hydrate source authority and revision identity" {
    const Runner = struct {
        fn run(alloc: Allocator) !void {
            const Loader = struct {
                key: []const u8,
                state: []const u8,
                state_reads: usize = 0,
                fn load(raw: ?*anyopaque, a: Allocator, key: []const u8) !?[]u8 {
                    const self: *@This() = @ptrCast(@alignCast(raw.?));
                    if (std.mem.eql(u8, key, self.key)) return try a.dupe(u8, "{\"text\":\"generated summary\"}");
                    if (std.mem.eql(u8, key, self.state)) {
                        self.state_reads += 1;
                        return try a.dupe(u8, "producer-and-input-state");
                    }
                    if (std.mem.eql(u8, key, "doc:a")) return try parent(raw, a, .{}, key);
                    return null;
                }
                fn parent(_: ?*anyopaque, a: Allocator, _: types.SearchRequest, key: []const u8) !?[]u8 {
                    if (!std.mem.eql(u8, key, "doc:a")) return error.TestUnexpectedResult;
                    return try a.dupe(u8, "{\"permissions\":{\"public\":false,\"readers\":[\"user:self\"]}}");
                }
            };
            const key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "summary");
            defer alloc.free(key);
            var state = std.ArrayListUnmanaged(u8).empty;
            defer state.deinit(alloc);
            try internal_keys.appendDocumentPrefix(&state, alloc, "doc:a");
            try state.append(alloc, internal_keys.asset_state_kind);
            try internal_keys.appendEncodedComponent(&state, alloc, "summary");
            var loader = Loader{ .key = key, .state = state.items };
            const hits = try alloc.alloc(types.SearchHit, 2);
            var initialized: usize = 0;
            var owns_hits = true;
            errdefer if (owns_hits) {
                for (hits[0..initialized]) |*hit| hit.deinit(alloc);
                alloc.free(hits);
            };
            for (hits) |*hit| {
                const id = try alloc.dupe(u8, key);
                errdefer alloc.free(id);
                const ref = try artifact_ids.decodeArtifactRefAlloc(alloc, key);
                hit.* = .{ .id = id, .artifact_ref = ref };
                initialized += 1;
            }
            owns_hits = false;
            var result = try reshapeChunkBackedResult(alloc, .{ .return_mode = .member, .include_stored = true, .hierarchy_include_source = true }, .{ .alloc = alloc, .hits = hits, .total_hits = 2 }, .{ .ctx = &loader, .load_stored = Loader.load, .load_parent_stored = Loader.parent, .resolve_parent_id = TestChunkParentShaper.resolveParentId });
            defer result.deinit();
            try externalizeSearchResultArtifactIds(alloc, &result);
            try std.testing.expectEqual(@as(usize, 1), loader.state_reads);
            try std.testing.expectEqualStrings(result.hits[0].artifact_ref.?.revision.?, result.hits[1].artifact_ref.?.revision.?);
            try std.testing.expect(result.hits[0].ancestor_source_data != null);
            try std.testing.expectEqual(@as(usize, 71), result.hits[0].artifact_ref.?.revision.?.len);
            try std.testing.expectEqual(@as(usize, 71), result.hits[0].artifact_ref.?.derivation_revision.?.len);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "direct PDF member preserves stored page metadata with independent ancestor projection" {
    const alloc = std.testing.allocator;
    const Loader = struct {
        unit: []const u8,
        reads: usize = 0,
        missing: bool = false,
        const page = "{\"unit_id\":\"page:000001\",\"text\":\"extracted text\",\"provenance\":{\"page_number\":1,\"width\":612}}";
        fn load(raw: ?*anyopaque, a: Allocator, key: []const u8) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (!std.mem.eql(u8, key, self.unit)) return null;
            self.reads += 1;
            return if (self.missing) null else try a.dupe(u8, page);
        }
    };
    const unit = try internal_keys.documentUnitArtifactKeyAlloc(alloc, "doc", "pages", "page:000001");
    defer alloc.free(unit);
    const embedding = try internal_keys.derivedEmbeddingArtifactKeyAlloc(alloc, unit, "visual");
    defer alloc.free(embedding);
    const projected_page = "{\"unit_id\":\"page:000001\"}";
    for ([_]bool{ false, true }) |split| for ([_]bool{ true, false, false }, [_]bool{ false, false, true }) |projected, missing| {
        var buffer: [4096]u8 = undefined;
        var bodies = std.heap.FixedBufferAllocator.init(&buffer);
        const body_alloc = if (split) bodies.allocator() else alloc;
        const hits = try alloc.alloc(types.SearchHit, 1);
        hits[0] = .{
            .id = try alloc.dupe(u8, unit),
            .artifact_ref = try artifact_ids.decodeArtifactRefAlloc(alloc, embedding),
            .stored_data = if (projected) try body_alloc.dupe(u8, projected_page) else null,
        };
        var loader: Loader = .{ .unit = unit, .missing = missing };
        var result = try reshapeChunkBackedResult(alloc, .{ .return_mode = .member, .include_stored = true, .hierarchy_include_unit = true }, .{ .alloc = alloc, .stored_data_allocator = if (split) body_alloc else null, .hits = hits, .total_hits = 1 }, .{ .ctx = &loader, .load_stored = Loader.load, .resolve_parent_id = TestChunkParentShaper.resolveParentId, .load_parent_stored = TestChunkParentShaper.loadParentStored });
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), loader.reads);
        if (missing) {
            try std.testing.expect(result.hits[0].stored_data == null);
            try std.testing.expect(result.hits[0].ancestor_unit_data == null);
            continue;
        }
        try std.testing.expectEqualStrings(if (projected) projected_page else Loader.page, result.hits[0].stored_data.?);
        try std.testing.expectEqualStrings(Loader.page, result.hits[0].ancestor_unit_data.?);
        try std.testing.expectEqual(split, bodies.ownsSlice(result.hits[0].stored_data.?));
        try std.testing.expect(!bodies.ownsSlice(result.hits[0].ancestor_unit_data.?));
    };
}

test "direct PDF member and page embedding share the page producer derivation" {
    const a = std.testing.allocator;
    const page = try internal_keys.documentUnitArtifactKeyAlloc(a, "doc", "pages", "page:000001");
    defer a.free(page);
    const embedding = try internal_keys.derivedEmbeddingArtifactKeyAlloc(a, page, "visual");
    defer a.free(embedding);
    var state: std.ArrayList(u8) = .empty;
    defer state.deinit(a);
    try internal_keys.appendDocumentPrefix(&state, a, "doc");
    try state.append(a, internal_keys.asset_state_kind);
    try internal_keys.appendEncodedComponent(&state, a, "pages");
    const Loader = struct {
        key: []const u8,
        reads: usize = 0,
        batches: usize = 0,
        fn many(raw: ?*anyopaque, alloc: Allocator, keys: []const []const u8) ![]?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            try std.testing.expect(keys.len <= 256);
            self.batches += 1;
            const values = try alloc.alloc(?[]u8, keys.len);
            @memset(values, null);
            return values;
        }
        fn load(raw: ?*anyopaque, alloc: Allocator, key: []const u8) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            try std.testing.expectEqualStrings(self.key, key);
            self.reads += 1;
            return try alloc.dupe(u8, "page producer state");
        }
    };
    var loader: Loader = .{ .key = state.items };
    const hits = try a.alloc(types.SearchHit, 257);
    for (hits, 0..) |*hit, i| hit.* = .{ .id = try a.dupe(u8, page), .artifact_ref = try artifact_ids.decodeArtifactRefAlloc(a, if (i == 0) page else embedding), .stored_data = try a.dupe(u8, "{}") };
    var result = try reshapeChunkBackedResult(a, .{ .return_mode = .member, .include_stored = true }, .{
        .alloc = a,
        .hits = hits,
        .total_hits = @intCast(hits.len),
    }, .{
        .ctx = &loader,
        .load_stored = Loader.load,
        .load_many_stored = Loader.many,
        .load_parent_stored = TestChunkParentShaper.loadParentStored,
        .resolve_parent_id = TestChunkParentShaper.resolveParentId,
    });
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 2), loader.batches);
    try std.testing.expectEqual(@as(usize, 1), loader.reads);
    try std.testing.expectEqualStrings(hits[0].artifact_ref.?.revision.?, hits[hits.len - 1].artifact_ref.?.revision.?);
    try std.testing.expectEqualStrings(hits[0].artifact_ref.?.derivation_revision.?, hits[hits.len - 1].artifact_ref.?.derivation_revision.?);
}

test "a dense chunk member reports its chunk with the chunk's revisions" {
    const alloc = std.testing.allocator;
    const Loader = struct {
        chunk: []const u8,
        state: []const u8,
        fn load(raw: ?*anyopaque, a: Allocator, key: []const u8) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (std.mem.eql(u8, key, self.chunk)) return try a.dupe(u8, "{\"_parent_doc_key\":\"doc:a\",\"text\":\"chunk words\"}");
            if (std.mem.eql(u8, key, self.state)) return try a.dupe(u8, "chunk-producer-state");
            if (std.mem.eql(u8, key, "doc:a")) return try a.dupe(u8, "{}");
            return null;
        }
        fn parent(_: ?*anyopaque, a: Allocator, _: types.SearchRequest, key: []const u8) !?[]u8 {
            if (!std.mem.eql(u8, key, "doc:a")) return error.TestUnexpectedResult;
            return try a.dupe(u8, "{}");
        }
    };
    const chunk_key = try internal_keys.chunkArtifactKeyAlloc(alloc, "doc:a", "body_chunks_v1", 0);
    defer alloc.free(chunk_key);
    var state = std.ArrayListUnmanaged(u8).empty;
    defer state.deinit(alloc);
    try internal_keys.appendDocumentPrefix(&state, alloc, "doc:a");
    try state.append(alloc, internal_keys.asset_state_kind);
    try internal_keys.appendEncodedComponent(&state, alloc, "body_chunks_v1");
    var loader = Loader{ .chunk = chunk_key, .state = state.items };

    // The same chunk, once as a text member and once as the dense member that
    // carries the embedding it matched.
    const hits = try alloc.alloc(types.SearchHit, 2);
    hits[0] = .{ .id = try alloc.dupe(u8, chunk_key), .artifact_ref = try artifact_ids.decodeArtifactRefAlloc(alloc, chunk_key) };
    hits[1] = .{ .id = try alloc.dupe(u8, chunk_key), .artifact_ref = .{
        .document_id = try alloc.dupe(u8, "doc:a"),
        .name = try alloc.dupe(u8, "body_dense_v1"),
        .kind = .embedding,
        .source = .{ .kind = .chunk, .name = try alloc.dupe(u8, "body_chunks_v1"), .chunk_id = 0 },
    } };
    var result = try reshapeChunkBackedResult(alloc, .{ .return_mode = .member, .include_stored = true }, .{ .alloc = alloc, .hits = hits, .total_hits = 2 }, .{ .ctx = &loader, .load_stored = Loader.load, .load_parent_stored = Loader.parent, .resolve_parent_id = TestChunkParentShaper.resolveParentId });
    defer result.deinit();
    try externalizeSearchResultArtifactIds(alloc, &result);
    for (result.hits) |hit| try std.testing.expectEqual(types.ArtifactKind.chunk, hit.artifact_ref.?.kind);
    const text_ref = result.hits[0].artifact_ref.?;
    const dense_ref = result.hits[1].artifact_ref.?;
    try std.testing.expect(text_ref.derivation_revision != null);
    try std.testing.expectEqualStrings(text_ref.revision.?, dense_ref.revision.?);
    try std.testing.expectEqualStrings(text_ref.derivation_revision.?, dense_ref.derivation_revision.?);
}

test "native unit ancestry uses its configured producer name" {
    const alloc = std.testing.allocator;
    const key = try internal_keys.documentUnitArtifactKeyAlloc(alloc, "doc:a", "interview_transcripts", "speech:1");
    defer alloc.free(key);
    var info = try parseChunkAncestorInfoAlloc(alloc, key, "{\"_parent_doc_key\":\"doc:a\",\"text\":\"spoken words\"}");
    defer info.deinit(alloc);
    try std.testing.expectEqualStrings(key, info.unit_key.?);
}

test "native member value verification retains scan policy and work budgets" {
    const alloc = std.testing.allocator;
    const Loader = struct {
        fn unused(_: ?*anyopaque, _: Allocator, _: []const u8) !?[]u8 {
            return error.TestUnexpectedLoad;
        }
    };
    for ([_]enum { keys, provenance, parent, unbounded, outside, survivors, budget }{ .keys, .provenance, .parent, .unbounded, .outside, .survivors, .budget }) |mode| {
        const hits = try alloc.alloc(types.SearchHit, if (mode == .survivors) 2 else 1);
        hits[0] = .{ .id = try alloc.dupe(u8, if (mode == .outside) "outside" else "doc"), .stored_data = try alloc.dupe(u8, "{\"source_id\":\"selected\"}") };
        if (mode == .survivors) hits[1] = .{ .id = try alloc.dupe(u8, "outside") };
        var result: types.SearchResult = .{ .alloc = alloc, .hits = hits, .total_hits = @intCast(hits.len) };
        defer result.deinit();
        var req: types.SearchRequest = .{ .filter_query_json = "{\"value\":{\"kind\":\"equals\",\"field\":\"source_id\",\"text\":\"selected\"}}" };
        if (mode == .provenance) {
            req.value_search_candidate_keys = &.{"doc"};
        } else if (mode == .parent) {
            req.hierarchy_children = .{ .parent_id = "doc", .artifact_name = "summary" };
            req.return_mode = .member;
        } else if (mode != .unbounded) {
            req.filter_doc_ids = &.{"doc"};
            req.filter_doc_ids_positive = true;
        }
        if (mode == .budget) req.value_search_execution.max_bytes = 1;
        const executor: StoredPatternFilterExecutor = .{ .ctx = null, .load_stored = Loader.unused };
        if (mode == .unbounded) {
            try std.testing.expectError(error.ValueSearchRequiresScan, applyStoredSearchPatternFilters(alloc, req, result, executor));
        } else if (mode == .budget) {
            try std.testing.expectError(error.ValueSearchLimitExceeded, applyStoredSearchPatternFilters(alloc, req, result, executor));
        } else {
            result = try applyStoredSearchPatternFilters(alloc, req, result, executor);
            try std.testing.expectEqual(@as(usize, if (mode == .outside) 0 else 1), result.hits.len);
        }
        try std.testing.expect(!req.value_search_execution.allow_scan);
    }
}

test "native member ancestry ignores payload source and unit identities" {
    const a = std.testing.allocator;
    const payload = "{\"_parent_doc_key\":\"secret\",\"parent_doc_key\":\"secret\",\"_parent_unit_id\":\"wrong-unit\",\"_source_artifact_name\":\"wrong-producer\"}";
    const asset = try internal_keys.documentUnitArtifactKeyAlloc(a, "allowed", "speech", "segment-1");
    defer a.free(asset);
    var info = try parseChunkAncestorInfoAlloc(a, asset, payload);
    defer info.deinit(a);
    try std.testing.expectEqualStrings("allowed", info.parent_doc_key);
    try std.testing.expectEqualStrings(asset, info.unit_key.?);
    const root = try internal_keys.artifactNamedPrefixAlloc(a, "allowed", "asset", "summary");
    defer a.free(root);
    var scalar = try parseChunkAncestorInfoAlloc(a, root, payload);
    defer scalar.deinit(a);
    try std.testing.expectEqualStrings("allowed", scalar.parent_doc_key);
    try std.testing.expect(scalar.unit_key == null);
}

test "artifact identity reports the source of a dense hit's embedding and keeps its revisions" {
    const alloc = std.testing.allocator;
    const chunk = struct {
        fn ref(a: Allocator, doc: []const u8) !types.ArtifactRef {
            return .{ .document_id = try a.dupe(u8, doc), .name = try a.dupe(u8, "body_chunks_v1"), .kind = .chunk, .chunk_id = 0 };
        }
    }.ref;
    var resolved = try chunk(alloc, "doc:a");
    defer resolved.deinit(alloc);

    // A dense hit carries its embedding, sourced from the resolved chunk, with
    // revisions that member hydration computed from the chunk payload.
    var slot: ?types.ArtifactRef = .{
        .document_id = try alloc.dupe(u8, "doc:a"),
        .name = try alloc.dupe(u8, "body_dense_v1"),
        .kind = .embedding,
        .source = .{ .kind = .chunk, .name = try alloc.dupe(u8, "body_chunks_v1"), .chunk_id = 0 },
        .revision = try alloc.dupe(u8, "sha256:member"),
        .derivation_revision = try alloc.dupe(u8, "sha256:state"),
    };
    defer if (slot) |*ref| ref.deinit(alloc);
    try reconcileArtifactRef(alloc, &slot, resolved);
    try std.testing.expectEqual(types.ArtifactKind.chunk, slot.?.kind);
    try std.testing.expectEqualStrings("body_chunks_v1", slot.?.name);
    try std.testing.expectEqualStrings("sha256:member", slot.?.revision.?);
    try std.testing.expectEqualStrings("sha256:state", slot.?.derivation_revision.?);

    // An exact match is kept as is.
    try reconcileArtifactRef(alloc, &slot, resolved);
    try std.testing.expectEqualStrings("sha256:member", slot.?.revision.?);

    // Anything else is still refused.
    var other: ?types.ArtifactRef = try chunk(alloc, "doc:b");
    defer if (other) |*ref| ref.deinit(alloc);
    try std.testing.expectError(error.InvalidChunkArtifact, reconcileArtifactRef(alloc, &other, resolved));
}

test "external lake archive and pending members use pinned derivation port without native state reads" {
    const a = std.testing.allocator;
    const Loader = struct {
        keys: [2][]const u8,
        derivation_calls: usize = 0,
        fn load(raw: ?*anyopaque, alloc: Allocator, key: []const u8) !?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            for (self.keys, 0..) |candidate, i| if (std.mem.eql(u8, key, candidate)) {
                return try alloc.dupe(u8, if (i == 0) "{\"text\":\"archive chunk\"}" else "{\"text\":\"pending chunk\"}");
            };
            // Lake stores support row/artifact identities, never native DB's
            // synthesized document-prefix/asset-state key namespace.
            return error.TestUnexpectedNativeStateLookup;
        }
        fn parent(_: ?*anyopaque, alloc: Allocator, _: types.SearchRequest, _: []const u8) !?[]u8 {
            return try alloc.dupe(u8, "{}");
        }
        fn resolve(_: ?*anyopaque, alloc: Allocator, hit: types.SearchHit) ![]u8 {
            return alloc.dupe(u8, hit.artifact_ref.?.document_id);
        }
        fn derivation(raw: ?*anyopaque, _: Allocator, ref: types.ArtifactRef, payload: []const u8) !?[32]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.derivation_calls += 1;
            const pending = std.mem.startsWith(u8, ref.document_id, "wal1:");
            if (std.mem.indexOf(u8, payload, if (pending) "pending chunk" else "archive chunk") == null) return error.TestWrongPinnedPayload;
            return @as([32]u8, @splat(if (pending) 2 else 1));
        }
    };
    const archive = try internal_keys.chunkArtifactKeyAlloc(a, "lake1:archive-parent", "body_chunks", 0);
    defer a.free(archive);
    const pending = try internal_keys.chunkArtifactKeyAlloc(a, "wal1:pending-parent", "body_chunks", 0);
    defer a.free(pending);
    var loader = Loader{ .keys = .{ archive, pending } };
    var previous: [2]?[]u8 = @splat(null);
    defer for (previous) |revision| if (revision) |bytes| a.free(bytes);
    // Text and vector paths must both propagate the port; repeated hydration
    // produces identical revisions from the same pinned view.
    for ([_]bool{ false, true }) |vector| {
        const hits = try a.alloc(types.SearchHit, 2);
        var initialized: usize = 0;
        var transferred = false;
        errdefer if (!transferred) {
            for (hits[0..initialized]) |*hit| hit.deinit(a);
            a.free(hits);
        };
        for (loader.keys, hits) |key, *hit| {
            const id = try a.dupe(u8, key);
            errdefer a.free(id);
            hit.* = .{ .id = id, .artifact_ref = try artifact_ids.decodeArtifactRefAlloc(a, key) };
            initialized += 1;
        }
        const processor: SearchResultPostprocessor = .{
            .ctx = &loader,
            .is_visible = TestPostprocessor.isVisible,
            .resolve_parent_id = Loader.resolve,
            .load_parent_stored = Loader.parent,
            .load_stored = Loader.load,
            .artifact_derivation_digest = Loader.derivation,
        };
        const raw: types.SearchResult = .{ .alloc = a, .hits = hits, .total_hits = 2 };
        const req: types.SearchRequest = .{ .return_mode = .member, .include_stored = true };
        transferred = true;
        var result = if (vector) try postprocessVectorSearchResult(a, req, raw, true, processor) else try postprocessTextSearchResult(a, req, raw, true, processor);
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 2), result.hits.len);
        for (result.hits, 0..) |hit, i| {
            try std.testing.expect(std.mem.indexOf(u8, hit.stored_data.?, if (i == 0) "archive chunk" else "pending chunk") != null);
            const ref = hit.artifact_ref.?;
            try std.testing.expectEqualStrings(if (i == 0) "lake1:archive-parent" else "wal1:pending-parent", ref.document_id);
            try std.testing.expectEqual(@as(usize, 71), ref.revision.?.len);
            try std.testing.expectEqual(@as(usize, 71), ref.derivation_revision.?.len);
            if (previous[i]) |revision| try std.testing.expectEqualStrings(revision, ref.revision.?) else previous[i] = try a.dupe(u8, ref.revision.?);
        }
        try std.testing.expect(!std.mem.eql(u8, result.hits[0].artifact_ref.?.derivation_revision.?, result.hits[1].artifact_ref.?.derivation_revision.?));
    }
    try std.testing.expectEqual(@as(usize, 4), loader.derivation_calls);
}
