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

//! Durable dependency state for context-source enrichments.
//!
//! Authority vs. hints
//! -------------------
//! Everything authoritative is *document scoped* (keyed under the dependent
//! document prefix) so it moves with the row through splits, merges, restore,
//! and replication without bespoke handling:
//!
//! * `State` (one per dependent document and artifact): dependency
//!   generation, freshness, the registered subscription set, the last
//!   published input fingerprint/frontier, and bounded invalidation reasons.
//! * `Manifest` history (one per published artifact version): the immutable
//!   consumed-input lineage of that version.
//!
//! Two *global* families are verified hints that make the authoritative state
//! reachable by input identity without scanning dependents:
//!
//! * subscription hints `(spec, tuple) -> (artifact, doc)`, read when an input
//!   row changes (indexed invalidation);
//! * impact hints `(input table, input key, revision) -> (artifact, doc,
//!   version)`, read by reverse lineage queries.
//!
//! A hint is only acted on after the authoritative record confirms it (the
//! state still lists the tuple; the manifest version still exists and names
//! the input). Stale hints are therefore harmless and collected lazily, while
//! a *missing* hint would lose invalidation, so every authoritative write
//! writes its hints in the same atomic batch, and range moves copy hints for
//! the moved documents (`copyHintsForRange`).
//!
//! Lost-change protocol
//! --------------------
//! `planRegister` runs *before* context is read. It registers the bound
//! tuples (unioned with whatever is already registered) and captures the
//! dependency generation. Any input change committed after the read is
//! delivered after the registration is durable and therefore finds the
//! subscription and bumps the generation. `planPublish` fences on the
//! captured generation, so a computation that raced with an invalidation can
//! never overwrite a newer dependency generation; the invalidation has
//! already re-queued the document. Rebinding (a source row now references a
//! different organization) keeps the old tuples registered until the new
//! publication commits, then removes exactly the tuples no longer bound.
//!
//! All operations are *planners*: they read through a `Reader` and append the
//! required puts/deletes to a `Plan` that the caller commits atomically with
//! its own artifact writes under the runtime's write fence.

const std = @import("std");
const stable_sort = @import("../../../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const Allocator = std.mem.Allocator;
const Sha256 = std.crypto.hash.sha2.Sha256;
const ctx = @import("context_sources.zig");

pub const Digest = ctx.Digest;
pub const StatementAudience = @import("statement_audience.zig").StatementAudience;

const replay_keys = @import("../../internal_keys.zig");
pub const user_namespace = replay_keys.user_namespace;
pub const replay_namespace = replay_keys.replay_namespace;
pub const state_kind: u8 = 0x5c;
pub const history_kind: u8 = 0x5d;
pub const global_kind: u8 = @backingInt(replay_keys.GlobalReplayKind.context_dependency);
pub const subscription_family: u8 = 0x01;
pub const impact_family: u8 = 0x02;
pub const debounce_family: u8 = 0x03;
/// Per-spec pivot vectors for cosine `similar` subscriptions (append-only).
pub const pivot_family: u8 = 0x06;
/// Cumulative source identities of successfully published context assets.
pub const publication_audience_family: u8 = 0x0b;
pub const publication_audience_prefix = familyPrefix(publication_audience_family);
/// Passive output-bound archive evidence. The normal read path never uses
/// these records for authorization or freshness.
pub const archived_lineage_prefix = familyPrefix(0x0c);
pub const max_archived_lineage_key_bytes: usize = 1024 * 1024;
pub const max_archived_lineage_record_bytes: usize = 8 * 1024 * 1024;
pub const max_archived_lineage_batch_bytes: usize = 16 * 1024 * 1024;
pub const restored_audience_identity_prefix = "restore:";
/// This producer was restored without historical access records. A later
/// publication cannot establish which source data entered the older index.
pub const missing_restored_audience = restored_audience_identity_prefix ++ "missing";
pub const incomplete_inherited_audience = restored_audience_identity_prefix ++ "inherited";

pub fn isUnqualifiedRestoredAudience(identity: []const u8) bool {
    return std.mem.startsWith(u8, identity, restored_audience_identity_prefix);
}

pub const max_reasons: usize = 8;
pub const default_retain_versions: u32 = 16;
pub const state_format: u8 = 1;
pub const manifest_format: u32 = 1;
pub const manifest_format_with_inherited_audience: u32 = 2;
pub const manifest_format_with_row_digests: u32 = 3;
pub const manifest_format_with_inherited_rows: u32 = 4;

pub const Error = error{
    DependencyGenerationSuperseded,
    InvalidDependencyState,
    OutOfMemory,
};

// ---------------------------------------------------------------------------
// Keys
// ---------------------------------------------------------------------------

fn appendComponent(list: *std.ArrayListUnmanaged(u8), alloc: Allocator, bytes: []const u8) !void {
    for (bytes) |b| {
        if (b == 0) {
            try list.appendSlice(alloc, &.{ 0, 0xff });
        } else try list.append(alloc, b);
    }
    try list.appendSlice(alloc, &.{ 0, 0 });
}

/// Decode one escaped component starting at `start`. Returns the decoded
/// bytes (owned) and the index just past the terminator.
fn decodeComponentAlloc(alloc: Allocator, key: []const u8, start: usize) !?struct { bytes: []u8, end: usize } {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    var i = start;
    while (i + 1 < key.len) : (i += 1) {
        if (key[i] != 0) {
            try out.append(alloc, key[i]);
            continue;
        }
        if (key[i + 1] == 0) return .{ .bytes = try out.toOwnedSlice(alloc), .end = i + 2 };
        if (key[i + 1] != 0xff) break;
        try out.append(alloc, 0);
        i += 1;
    }
    out.deinit(alloc);
    return null;
}

fn appendDocPrefix(list: *std.ArrayListUnmanaged(u8), alloc: Allocator, doc_key: []const u8) !void {
    try list.append(alloc, user_namespace);
    try appendComponent(list, alloc, doc_key);
}

pub fn stateKeyAlloc(alloc: Allocator, doc_key: []const u8, artifact: []const u8) ![]u8 {
    var list = try std.ArrayListUnmanaged(u8).initCapacity(alloc, 6 + doc_key.len + artifact.len);
    errdefer list.deinit(alloc);
    try appendDocPrefix(&list, alloc, doc_key);
    try list.append(alloc, state_kind);
    try appendComponent(&list, alloc, artifact);
    return try list.toOwnedSlice(alloc);
}

pub fn historyPrefixAlloc(alloc: Allocator, doc_key: []const u8, artifact: []const u8) ![]u8 {
    var list = std.ArrayListUnmanaged(u8).empty;
    errdefer list.deinit(alloc);
    try appendDocPrefix(&list, alloc, doc_key);
    try list.append(alloc, history_kind);
    try appendComponent(&list, alloc, artifact);
    return try list.toOwnedSlice(alloc);
}

pub fn historyKeyAlloc(alloc: Allocator, doc_key: []const u8, artifact: []const u8, version: u64) ![]u8 {
    var list = try std.ArrayListUnmanaged(u8).initCapacity(alloc, 6 + doc_key.len + artifact.len + 8);
    errdefer list.deinit(alloc);
    try appendDocPrefix(&list, alloc, doc_key);
    try list.append(alloc, history_kind);
    try appendComponent(&list, alloc, artifact);
    var be: [8]u8 = undefined;
    std.mem.writeInt(u64, &be, version, .big);
    try list.appendSlice(alloc, &be);
    return try list.toOwnedSlice(alloc);
}

pub fn globalRootPrefix() [3]u8 {
    return replay_keys.globalReplayPrefix(.context_dependency);
}

pub fn familyPrefix(family: u8) [4]u8 {
    return globalRootPrefix() ++ [_]u8{family};
}

pub fn subscriptionTuplePrefix(spec: Digest, tuple: Digest) [4 + 64]u8 {
    var out: [4 + 64]u8 = undefined;
    @memcpy(out[0..4], &familyPrefix(subscription_family));
    @memcpy(out[4..36], &spec);
    @memcpy(out[36..68], &tuple);
    return out;
}

pub fn pivotKey(spec: Digest) [4 + 32]u8 {
    var out: [4 + 32]u8 = undefined;
    @memcpy(out[0..4], &familyPrefix(pivot_family));
    @memcpy(out[4..36], &spec);
    return out;
}

/// Pivots of `spec` (`u32` dims, then each pivot as little-endian `f32`s).
pub fn loadPivotsAlloc(a: Allocator, reader: Reader, plan: ?*const Plan, spec: Digest) ![]const []const f32 {
    const key = pivotKey(spec);
    var owned: ?[]u8 = null;
    defer if (owned) |raw| a.free(raw);
    const raw: []const u8 = blk: {
        if (plan) |p| switch (p.pending(&key)) {
            .put => |v| break :blk v,
            .deleted => return &.{},
            .untouched => {},
        };
        owned = (try reader.get(a, &key)) orelse return &.{};
        break :blk owned.?;
    };
    if (raw.len < 4) return &.{};
    const dims = std.mem.readInt(u32, raw[0..4], .little);
    if (dims == 0 or (raw.len - 4) % (@as(usize, dims) * 4) != 0) return &.{};
    const count = (raw.len - 4) / (@as(usize, dims) * 4);
    const out = try a.alloc([]const f32, count);
    for (out, 0..) |*pivot, i| {
        const v = try a.alloc(f32, dims);
        for (v, 0..) |*x, d| x.* = @bitCast(std.mem.readInt(u32, raw[4 + (i * dims + d) * 4 ..][0..4], .little));
        pivot.* = v;
    }
    return out;
}

fn encodePivotsAlloc(alloc: Allocator, pivots: []const []const f32) ![]u8 {
    const dims = pivots[0].len;
    const out = try alloc.alloc(u8, 4 + pivots.len * dims * 4);
    std.mem.writeInt(u32, out[0..4], @intCast(dims), .little);
    for (pivots, 0..) |p, i| for (p, 0..) |x, d| std.mem.writeInt(u32, out[4 + (i * dims + d) * 4 ..][0..4], @bitCast(x), .little);
    return out;
}

/// Replace pivot carriers with each dependent's pivot-distance blocks. A
/// dependent with no pivot within its radius contributes its own query as a
/// new pivot while the spec has fewer than `max_pivots`; pivots never change
/// once written, so registered blocks stay valid as the set grows. The
/// returned tuples borrow residual bytes from `tuples`; `arena` owns the rest.
pub fn expandPivotTuplesAlloc(arena: Allocator, reader: Reader, plan: *Plan, tuples: []const ctx.SubscriptionTuple) ![]const ctx.SubscriptionTuple {
    var any = false;
    for (tuples) |t| if (t.pivot != null) {
        any = true;
    };
    if (!any) return tuples;
    var out = std.ArrayListUnmanaged(ctx.SubscriptionTuple).empty;
    for (tuples) |t| {
        const pq = t.pivot orelse {
            try out.append(arena, t);
            continue;
        };
        var pivots = std.ArrayListUnmanaged([]const f32).empty;
        try pivots.appendSlice(arena, try loadPivotsAlloc(arena, reader, plan, t.spec));
        var best: ?usize = null;
        var best_d: f64 = std.math.inf(f64);
        for (pivots.items, 0..) |p, j| {
            if (p.len != pq.unit.len) continue;
            const d = ctx.pivotDistance(pq.unit, p);
            if (d < best_d) {
                best = j;
                best_d = d;
            }
        }
        const same_dims = pivots.items.len == 0 or pivots.items[0].len == pq.unit.len;
        if ((best == null or best_d > pq.radius) and pivots.items.len < ctx.max_pivots and same_dims) {
            try pivots.append(arena, pq.unit);
            const key = pivotKey(t.spec);
            const encoded = try encodePivotsAlloc(plan.alloc, pivots.items);
            errdefer plan.alloc.free(encoded);
            const owned_key = try plan.alloc.dupe(u8, &key);
            errdefer plan.alloc.free(owned_key);
            try plan.putOwned(owned_key, encoded);
            best = pivots.items.len - 1;
            best_d = 0;
        }
        const blocks: []const Digest = if (best) |j| try ctx.pivotBoundTuplesAlloc(arena, t.tuple, j, best_d, pq.radius) else &.{t.tuple};
        for (blocks) |b| try out.append(arena, .{ .spec = t.spec, .tuple = b, .residual = t.residual });
    }
    ctx.sortUniqueTuples(&out);
    return out.items;
}

pub fn subscriptionSpecPrefix(spec: Digest) [4 + 32]u8 {
    var out: [4 + 32]u8 = undefined;
    @memcpy(out[0..4], &familyPrefix(subscription_family));
    @memcpy(out[4..36], &spec);
    return out;
}

pub fn subscriptionKeyAlloc(alloc: Allocator, spec: Digest, tuple: Digest, artifact: []const u8, doc_key: []const u8) ![]u8 {
    var list = try std.ArrayListUnmanaged(u8).initCapacity(alloc, 68 + 4 + artifact.len + doc_key.len);
    errdefer list.deinit(alloc);
    try list.appendSlice(alloc, &subscriptionTuplePrefix(spec, tuple));
    try appendComponent(&list, alloc, artifact);
    try appendComponent(&list, alloc, doc_key);
    return try list.toOwnedSlice(alloc);
}

pub const SubscriptionHint = struct {
    spec: Digest,
    tuple: Digest,
    artifact: []u8,
    doc_key: []u8,

    pub fn deinit(self: *SubscriptionHint, alloc: Allocator) void {
        alloc.free(self.artifact);
        alloc.free(self.doc_key);
        self.* = undefined;
    }
};

pub fn parseSubscriptionKeyAlloc(alloc: Allocator, key: []const u8) !?SubscriptionHint {
    if (key.len < 68 or !std.mem.eql(u8, key[0..4], &familyPrefix(subscription_family))) return null;
    const artifact = (try decodeComponentAlloc(alloc, key, 68)) orelse return null;
    errdefer alloc.free(artifact.bytes);
    const doc = (try decodeComponentAlloc(alloc, key, artifact.end)) orelse {
        alloc.free(artifact.bytes);
        return null;
    };
    if (doc.end != key.len) {
        alloc.free(artifact.bytes);
        alloc.free(doc.bytes);
        return null;
    }
    return .{ .spec = key[4..36].*, .tuple = key[36..68].*, .artifact = artifact.bytes, .doc_key = doc.bytes };
}

pub fn impactInputPrefixAlloc(alloc: Allocator, table_id: []const u8, input_key: []const u8, revision: ?Digest) ![]u8 {
    var list = std.ArrayListUnmanaged(u8).empty;
    errdefer list.deinit(alloc);
    try list.appendSlice(alloc, &familyPrefix(impact_family));
    try appendComponent(&list, alloc, table_id);
    try appendComponent(&list, alloc, input_key);
    if (revision) |r| try list.appendSlice(alloc, &r);
    return try list.toOwnedSlice(alloc);
}

pub fn impactKeyAlloc(alloc: Allocator, table_id: []const u8, input_key: []const u8, revision: Digest, artifact: []const u8, doc_key: []const u8, version: u64) ![]u8 {
    var list = std.ArrayListUnmanaged(u8).empty;
    errdefer list.deinit(alloc);
    try list.appendSlice(alloc, &familyPrefix(impact_family));
    try appendComponent(&list, alloc, table_id);
    try appendComponent(&list, alloc, input_key);
    try list.appendSlice(alloc, &revision);
    try appendComponent(&list, alloc, artifact);
    try appendComponent(&list, alloc, doc_key);
    var be: [8]u8 = undefined;
    std.mem.writeInt(u64, &be, version, .big);
    try list.appendSlice(alloc, &be);
    return try list.toOwnedSlice(alloc);
}

pub const ImpactHint = struct {
    table_id: []u8,
    input_key: []u8,
    revision: Digest,
    artifact: []u8,
    doc_key: []u8,
    version: u64,

    pub fn deinit(self: *ImpactHint, alloc: Allocator) void {
        alloc.free(self.table_id);
        alloc.free(self.input_key);
        alloc.free(self.artifact);
        alloc.free(self.doc_key);
        self.* = undefined;
    }
};

pub fn parseImpactKeyAlloc(alloc: Allocator, key: []const u8) !?ImpactHint {
    if (key.len < 4 or !std.mem.eql(u8, key[0..4], &familyPrefix(impact_family))) return null;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const table = (try decodeComponentAlloc(a, key, 4)) orelse return null;
    const input = (try decodeComponentAlloc(a, key, table.end)) orelse return null;
    if (input.end + 32 > key.len) return null;
    const revision = key[input.end..][0..32].*;
    const artifact = (try decodeComponentAlloc(a, key, input.end + 32)) orelse return null;
    const doc = (try decodeComponentAlloc(a, key, artifact.end)) orelse return null;
    if (doc.end + 8 != key.len) return null;
    const table_id = try alloc.dupe(u8, table.bytes);
    errdefer alloc.free(table_id);
    const input_key = try alloc.dupe(u8, input.bytes);
    errdefer alloc.free(input_key);
    const artifact_name = try alloc.dupe(u8, artifact.bytes);
    errdefer alloc.free(artifact_name);
    return .{
        .table_id = table_id,
        .input_key = input_key,
        .revision = revision,
        .artifact = artifact_name,
        .doc_key = try alloc.dupe(u8, doc.bytes),
        .version = std.mem.readInt(u64, key[doc.end..][0..8], .big),
    };
}

/// Debounced refresh queue: `(due_ms, artifact, doc)`. Due-ordered so the
/// drain only ever reads the expired head.
pub fn debounceKeyAlloc(alloc: Allocator, due_ms: u64, artifact: []const u8, doc_key: []const u8) ![]u8 {
    var list = std.ArrayListUnmanaged(u8).empty;
    errdefer list.deinit(alloc);
    try list.appendSlice(alloc, &familyPrefix(debounce_family));
    var be: [8]u8 = undefined;
    std.mem.writeInt(u64, &be, due_ms, .big);
    try list.appendSlice(alloc, &be);
    try appendComponent(&list, alloc, artifact);
    try appendComponent(&list, alloc, doc_key);
    return try list.toOwnedSlice(alloc);
}

pub const DebounceEntry = struct {
    due_ms: u64,
    artifact: []u8,
    doc_key: []u8,

    pub fn deinit(self: *DebounceEntry, alloc: Allocator) void {
        alloc.free(self.artifact);
        alloc.free(self.doc_key);
        self.* = undefined;
    }
};

pub fn parseDebounceKeyAlloc(alloc: Allocator, key: []const u8) !?DebounceEntry {
    if (key.len < 12 or !std.mem.eql(u8, key[0..4], &familyPrefix(debounce_family))) return null;
    const artifact = (try decodeComponentAlloc(alloc, key, 12)) orelse return null;
    errdefer alloc.free(artifact.bytes);
    const doc = (try decodeComponentAlloc(alloc, key, artifact.end)) orelse {
        alloc.free(artifact.bytes);
        return null;
    };
    return .{ .due_ms = std.mem.readInt(u64, key[4..12], .big), .artifact = artifact.bytes, .doc_key = doc.bytes };
}

// ---------------------------------------------------------------------------
// Authoritative state record
// ---------------------------------------------------------------------------

pub const Freshness = enum(u8) {
    /// Registered but never successfully published.
    pending = 0,
    current = 1,
    stale = 2,
    /// The last rebuild failed; the last successful artifact (if any) is
    /// retained and still not current.
    failed = 3,
    /// Published from snapshot (ranked/unverifiable) context: retained and
    /// usable, but never claimed current.
    unverified = 4,
};

pub const Reason = struct {
    source: []const u8,
    change: ctx.ChangeKind,
    table_id: []const u8,
    key: []const u8,
};

pub const State = struct {
    /// Bumped by every invalidation; a publication must carry the generation
    /// it captured before reading context.
    generation: u64 = 1,
    /// Generation whose inputs the published artifact reflects (0 = none).
    published_generation: u64 = 0,
    /// Monotone version counter of published artifact manifests.
    published_version: u64 = 0,
    freshness: Freshness = .pending,
    /// A rebuild has been scheduled (journaled or debounced) and not yet run.
    rebuild_queued: bool = false,
    input_fingerprint: Digest = @splat(0),
    config_digest: Digest = @splat(0),
    /// Opaque per-source frontier (JSON) the published inputs were validated
    /// through.
    frontier: []const u8 = "",
    failure: []const u8 = "",
    /// Registered subscription set, sorted and unique.
    tuples: []const ctx.SubscriptionTuple = &.{},
    reasons: []const Reason = &.{},
    /// Reasons dropped beyond `max_reasons` since the last publication.
    dropped_reasons: u32 = 0,
    /// Wall-clock time the published inputs were read (ms since epoch).
    validated_at_ms: u64 = 0,

    /// Owned decode result; free with `deinit`.
    pub fn deinit(self: *State, alloc: Allocator) void {
        alloc.free(self.frontier);
        alloc.free(self.failure);
        alloc.free(self.tuples);
        for (self.reasons) |r| {
            alloc.free(r.source);
            alloc.free(r.table_id);
            alloc.free(r.key);
        }
        alloc.free(self.reasons);
        self.* = undefined;
    }

    pub fn clone(self: State, alloc: Allocator) !State {
        var out = self;
        out.frontier = try alloc.dupe(u8, self.frontier);
        errdefer alloc.free(out.frontier);
        out.failure = try alloc.dupe(u8, self.failure);
        errdefer alloc.free(out.failure);
        out.tuples = try alloc.dupe(ctx.SubscriptionTuple, self.tuples);
        errdefer alloc.free(out.tuples);
        const reasons = try alloc.alloc(Reason, self.reasons.len);
        var n: usize = 0;
        errdefer {
            for (reasons[0..n]) |r| {
                alloc.free(r.source);
                alloc.free(r.table_id);
                alloc.free(r.key);
            }
            alloc.free(reasons);
        }
        for (self.reasons, 0..) |r, i| {
            const source = try alloc.dupe(u8, r.source);
            errdefer alloc.free(source);
            const table_id = try alloc.dupe(u8, r.table_id);
            errdefer alloc.free(table_id);
            reasons[i] = .{ .source = source, .change = r.change, .table_id = table_id, .key = try alloc.dupe(u8, r.key) };
            n += 1;
        }
        out.reasons = reasons;
        return out;
    }

    pub fn hasTuple(self: State, tuple: ctx.SubscriptionTuple) bool {
        var lo: usize = 0;
        var hi: usize = self.tuples.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            if (self.tuples[mid].eql(tuple)) return true;
            if (ctx.SubscriptionTuple.lessThan({}, self.tuples[mid], tuple)) lo = mid + 1 else hi = mid;
        }
        return false;
    }
};

fn writeU64(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, v: u64) !void {
    var b: [8]u8 = undefined;
    std.mem.writeInt(u64, &b, v, .little);
    try out.appendSlice(alloc, &b);
}

fn writeBytes(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, bytes: []const u8) !void {
    var b: [4]u8 = undefined;
    std.mem.writeInt(u32, &b, @intCast(bytes.len), .little);
    try out.appendSlice(alloc, &b);
    try out.appendSlice(alloc, bytes);
}

pub fn encodeStateAlloc(alloc: Allocator, state: State) ![]u8 {
    // Fixed fields, two string lengths, tuple and reason counts. Reserve
    // the whole record so even a wide subscription set is copied once.
    const fixed_size = 1 + 3 * 8 + 2 + 64 + 2 * 4 + 2 * 4 + 4 + 8;
    var size = fixed_size + state.frontier.len + state.failure.len + 64 * state.tuples.len;
    for (state.reasons) |r| size += 3 * 4 + 1 + r.source.len + r.table_id.len + r.key.len;
    var out = try std.ArrayListUnmanaged(u8).initCapacity(alloc, size);
    errdefer out.deinit(alloc);
    try out.append(alloc, state_format);
    try writeU64(&out, alloc, state.generation);
    try writeU64(&out, alloc, state.published_generation);
    try writeU64(&out, alloc, state.published_version);
    try out.append(alloc, @backingInt(state.freshness));
    try out.append(alloc, @intFromBool(state.rebuild_queued));
    try out.appendSlice(alloc, &state.input_fingerprint);
    try out.appendSlice(alloc, &state.config_digest);
    try writeBytes(&out, alloc, state.frontier);
    try writeBytes(&out, alloc, state.failure);
    var n: [4]u8 = undefined;
    std.mem.writeInt(u32, &n, @intCast(state.tuples.len), .little);
    try out.appendSlice(alloc, &n);
    for (state.tuples) |t| {
        try out.appendSlice(alloc, &t.spec);
        try out.appendSlice(alloc, &t.tuple);
    }
    std.mem.writeInt(u32, &n, @intCast(state.reasons.len), .little);
    try out.appendSlice(alloc, &n);
    for (state.reasons) |r| {
        try writeBytes(&out, alloc, r.source);
        try out.append(alloc, @backingInt(r.change));
        try writeBytes(&out, alloc, r.table_id);
        try writeBytes(&out, alloc, r.key);
    }
    std.mem.writeInt(u32, &n, state.dropped_reasons, .little);
    try out.appendSlice(alloc, &n);
    try writeU64(&out, alloc, state.validated_at_ms);
    return try out.toOwnedSlice(alloc);
}

const Cursor = struct {
    raw: []const u8,
    pos: usize = 0,

    fn take(self: *Cursor, n: usize) Error![]const u8 {
        if (n > self.raw.len - self.pos) return error.InvalidDependencyState;
        defer self.pos += n;
        return self.raw[self.pos..][0..n];
    }
    fn u8_(self: *Cursor) Error!u8 {
        return (try self.take(1))[0];
    }
    fn u32_(self: *Cursor) Error!u32 {
        return std.mem.readInt(u32, (try self.take(4))[0..4], .little);
    }
    fn u64_(self: *Cursor) Error!u64 {
        return std.mem.readInt(u64, (try self.take(8))[0..8], .little);
    }
    fn bytes(self: *Cursor) Error![]const u8 {
        return self.take(try self.u32_());
    }
};

/// A local consumer only needs the published input. Validate the entire
/// state without allocating or copying subscription tuples into its writer.
pub const PublishedInput = struct {
    config_digest: Digest,
    fingerprint: Digest,
};

pub fn publishedInput(raw: []const u8) Error!?PublishedInput {
    var reasons: [max_reasons]Reason = undefined;
    const state = (try decodeStateView(raw, &reasons)).fields;
    if (state.generation == 0 or state.published_generation != state.generation or
        state.published_version == 0 or state.rebuild_queued or
        (state.freshness != .current and state.freshness != .unverified)) return null;
    return .{ .config_digest = state.config_digest, .fingerprint = state.input_fingerprint };
}

pub fn decodeStateAlloc(alloc: Allocator, raw: []const u8) Error!State {
    var reasons: [max_reasons]Reason = undefined;
    const view = try decodeStateView(raw, &reasons);
    var result = try view.fields.clone(alloc);
    errdefer result.deinit(alloc);
    const tuples = try alloc.alloc(ctx.SubscriptionTuple, view.tuples.len / 64);
    for (tuples, 0..) |*t, i| {
        const bytes = view.tuples[i * 64 ..][0..64];
        t.* = .{ .spec = bytes[0..32].*, .tuple = bytes[32..64].* };
    }
    result.tuples = tuples;
    return result;
}

fn decodeStateView(raw: []const u8, reasons: *[max_reasons]Reason) Error!struct { fields: State, tuples: []const u8 } {
    var c = Cursor{ .raw = raw };
    if (try c.u8_() != state_format) return error.InvalidDependencyState;
    var view = State{};
    view.generation = try c.u64_();
    view.published_generation = try c.u64_();
    view.published_version = try c.u64_();
    view.freshness = std.enums.fromInt(Freshness, try c.u8_()) orelse return error.InvalidDependencyState;
    view.rebuild_queued = (try c.u8_()) != 0;
    view.input_fingerprint = (try c.take(32))[0..32].*;
    view.config_digest = (try c.take(32))[0..32].*;
    view.frontier = try c.bytes();
    view.failure = try c.bytes();
    const tuple_count = try c.u32_();
    if (tuple_count > (raw.len - c.pos) / 64) return error.InvalidDependencyState;
    const tuples = try c.take(@as(usize, tuple_count) * 64);
    const reason_count = try c.u32_();
    if (reason_count > max_reasons) return error.InvalidDependencyState;
    for (reasons[0..reason_count]) |*r| {
        const source = try c.bytes();
        const change = std.enums.fromInt(ctx.ChangeKind, try c.u8_()) orelse return error.InvalidDependencyState;
        r.* = .{ .source = source, .change = change, .table_id = try c.bytes(), .key = try c.bytes() };
    }
    view.reasons = reasons[0..reason_count];
    view.dropped_reasons = try c.u32_();
    view.validated_at_ms = try c.u64_();
    if (c.pos != raw.len) return error.InvalidDependencyState;
    return .{ .fields = view, .tuples = tuples };
}

// ---------------------------------------------------------------------------
// Versioned manifests (lineage)
// ---------------------------------------------------------------------------

pub const ManifestInput = struct {
    source: []const u8,
    table_id: []const u8,
    key: []const u8,
    revision: Digest,
    /// Commits the source row before projection or generated inputs are
    /// attached. The projection revision alone omits row-policy fields.
    row_digest: ?Digest = null,
};

pub fn sourceRowDigest(raw: []const u8) Digest {
    var hash = Sha256.init(.{});
    hash.update("antfly-context-source-row-v1\x00");
    hash.update(raw);
    return hash.finalResult();
}

pub fn hasRowDigests(inputs: []const ManifestInput) bool {
    for (inputs) |input| if (input.row_digest != null) return true;
    return false;
}

/// Exact primary row consumed by an output-bound publication.
pub const BoundSourceRow = struct {
    table_id: []const u8,
    key: []const u8,
    row_digest: Digest,

    pub const Wire = struct {
        table_id: []const u8,
        key: []const u8,
        row_digest: [71]u8,

        pub fn fromBound(row: BoundSourceRow) Wire {
            var result: Wire = .{ .table_id = row.table_id, .key = row.key, .row_digest = undefined };
            _ = std.fmt.bufPrint(&result.row_digest, "sha256:{x}", .{&row.row_digest}) catch unreachable;
            return result;
        }
    };

    pub fn lessThan(_: void, lhs: BoundSourceRow, rhs: BoundSourceRow) bool {
        return switch (std.mem.order(u8, lhs.table_id, rhs.table_id)) {
            .lt => true,
            .gt => false,
            .eq => std.mem.lessThan(u8, lhs.key, rhs.key),
        };
    }

    pub fn sameKey(lhs: BoundSourceRow, rhs: BoundSourceRow) bool {
        return std.mem.eql(u8, lhs.table_id, rhs.table_id) and std.mem.eql(u8, lhs.key, rhs.key);
    }
};

/// Sort and deduplicate one requirement for each table/key pair. Two
/// different row images for a single key cannot share a row-scoped grant.
pub fn canonicalizeBoundSourceRows(rows: []BoundSourceRow) ?[]const BoundSourceRow {
    stable_sort.sort(BoundSourceRow, rows, {}, BoundSourceRow.lessThan);
    var count: usize = 0;
    for (rows) |row| {
        if (count != 0 and row.sameKey(rows[count - 1])) {
            if (!std.crypto.timing_safe.eql(Digest, row.row_digest, rows[count - 1].row_digest)) return null;
            continue;
        }
        rows[count] = row;
        count += 1;
    }
    return rows[0..count];
}

pub const max_inherited_rows: usize = 4096;
pub const max_inherited_row_key_bytes: usize = 1024 * 1024;

fn validateInheritedRows(rows: []const BoundSourceRow, identities: []const []const u8) !void {
    if (rows.len == 0) return;
    if (rows.len > max_inherited_rows or identities.len == 0) return error.InvalidDependencyState;
    // Each inherited table must be represented, in the same canonical order,
    // and each table/key pair must identify one image. A statement corpus
    // can never be certified by a subset of rows, even in a mixed manifest.
    var table: usize = 0;
    var size: usize = 0;
    for (rows, 0..) |row, i| {
        if (parseServerTableIdentity(row.table_id) == null or row.key.len == 0 or !std.unicode.utf8ValidateSlice(row.key))
            return error.InvalidDependencyState;
        if (i != 0 and !BoundSourceRow.lessThan({}, rows[i - 1], row)) return error.InvalidDependencyState;
        if (i != 0 and !std.mem.eql(u8, rows[i - 1].table_id, row.table_id)) table += 1;
        if (table >= identities.len or !std.mem.eql(u8, identities[table], row.table_id)) return error.InvalidDependencyState;
        size +|= row.key.len;
        if (size > max_inherited_row_key_bytes) return error.InvalidDependencyState;
    }
    if (table + 1 != identities.len) return error.InvalidDependencyState;
}

pub fn decodeInheritedRows(a: Allocator, rows: []const BoundSourceRow.Wire, identities: []const []const u8) ![]BoundSourceRow {
    if (rows.len == 0 or rows.len > max_inherited_rows) return error.InvalidDependencyState;
    const decoded = try a.alloc(BoundSourceRow, rows.len);
    errdefer a.free(decoded);
    for (rows, decoded) |row, *item| {
        if (!std.mem.startsWith(u8, &row.row_digest, "sha256:")) return error.InvalidDependencyState;
        const digest = parseRevision(&row.row_digest) orelse return error.InvalidDependencyState;
        const canonical = std.fmt.bytesToHex(digest, .lower);
        if (!std.mem.eql(u8, row.row_digest[7..], &canonical)) return error.InvalidDependencyState;
        item.* = .{ .table_id = row.table_id, .key = row.key, .row_digest = digest };
    }
    try validateInheritedRows(decoded, identities);
    return decoded;
}

/// Borrow the row keys from a verified manifest for a direct document
/// declaration. The caller has already matched the manifest to the output,
/// declaration digest and publication audience. A manifest with inherited
/// rows can also prove document inputs that projected generated values.
pub fn directDocumentRows(manifest: std.json.ObjectMap, frontier: std.json.ObjectMap, declaration: *const ctx.Config, own_table_id: u64, out: *[ctx.max_sources]BoundSourceRow) !?[]const BoundSourceRow {
    const exact_inheritance = manifest.contains("inherited_rows");
    if (manifest.contains("inherited_source_table_ids") and !exact_inheritance) return null;
    inline for (.{ "absent", "queries" }) |field| {
        const entries = manifest.get(field) orelse return error.InvalidDependencyState;
        if (entries != .array) return error.InvalidDependencyState;
        if (entries.array.items.len != 0) return null;
    }
    const inputs = manifest.get("inputs") orelse return error.InvalidDependencyState;
    if (inputs != .array) return error.InvalidDependencyState;
    if (inputs.array.items.len == 0 or inputs.array.items.len != declaration.sources.len) return null;
    if (declaration.sources.len > out.len) return error.InvalidDependencyState;
    var seen: std.StaticBitSet(ctx.max_sources) = .empty;
    for (inputs.array.items, 0..) |input, i| {
        const digest = (try manifestRowDigest(input)) orelse return null;
        const name = input.object.get("source") orelse return error.InvalidDependencyState;
        const table = input.object.get("table_id") orelse return error.InvalidDependencyState;
        const key = input.object.get("key") orelse return error.InvalidDependencyState;
        if (name != .string or table != .string or key != .string or key.string.len == 0)
            return error.InvalidDependencyState;
        for (declaration.sources, 0..) |source, source_index| {
            if (!std.mem.eql(u8, source.name, name.string)) continue;
            if (seen.isSet(source_index)) return error.InvalidDependencyState;
            if (source.kind != .document or (source.artifact_names.len != 0 and !exact_inheritance)) return null;
            var own_buf: [max_server_table_identity_len]u8 = undefined;
            const expected = if (source.table_id.len != 0) source.table_id else formatServerTableIdentity(&own_buf, own_table_id);
            if (parseServerTableIdentity(expected) == null or !std.mem.eql(u8, expected, table.string))
                return error.InvalidDependencyState;
            out[i] = .{ .table_id = table.string, .key = key.string, .row_digest = digest };
            seen.set(source_index);
            break;
        } else return error.InvalidDependencyState;
    }
    const rows = out[0..inputs.array.items.len];
    for (frontier.keys(), frontier.values()) |identity, position| {
        if (position != .string) return error.InvalidDependencyState;
        for (rows) |row| {
            if (std.mem.eql(u8, identity, row.table_id)) break;
        } else return null;
    }
    return rows;
}

/// Qualify a producer whose complete set of inputs can be authorized by row.
/// The caller has already joined the manifest to the output and declaration.
/// Unordered live queries either consume every match or fail in the resolver.
/// Ordered filters additionally require proof that the resolver retained
/// every match. Rankings and traversals require other evidence.
pub fn exactProducerRowsAlloc(a: Allocator, manifest: std.json.ObjectMap, frontier: std.json.ObjectMap, declaration: *const ctx.Config, own_table_id: u64) !?[]BoundSourceRow {
    for (declaration.sources) |source| {
        if (source.kind == .query) break;
    } else {
        var rows: [ctx.max_sources]BoundSourceRow = undefined;
        const direct = (try directDocumentRows(manifest, frontier, declaration, own_table_id, &rows)) orelse return null;
        return try a.dupe(BoundSourceRow, direct);
    }

    const exact_inheritance = manifest.contains("inherited_rows");
    if (manifest.contains("inherited_source_table_ids") and !exact_inheritance) return null;
    const absent = manifest.get("absent") orelse return error.InvalidDependencyState;
    const queries = manifest.get("queries") orelse return error.InvalidDependencyState;
    const inputs = manifest.get("inputs") orelse return error.InvalidDependencyState;
    if (absent != .array or queries != .array or inputs != .array) return error.InvalidDependencyState;
    if (absent.array.items.len != 0 or inputs.array.items.len == 0 or inputs.array.items.len > max_inherited_rows)
        return null;
    if (declaration.sources.len > ctx.max_sources or queries.array.items.len > declaration.sources.len)
        return error.InvalidDependencyState;

    const SourceProof = struct {
        table: []const u8 = "",
        expected: ?Digest = null,
        remaining: usize = 0,
        membership: Sha256 = Sha256.init(.{}),
        last_key: ?[]const u8 = null,
        ordered_keys: std.StringHashMapUnmanaged(void) = .empty,
    };
    var own_buf: [max_server_table_identity_len]u8 = undefined;
    const own = formatServerTableIdentity(&own_buf, own_table_id);
    var proofs: [ctx.max_sources]SourceProof = undefined;
    for (declaration.sources, proofs[0..declaration.sources.len]) |source, *proof| {
        switch (source.kind) {
            .document => if (source.artifact_names.len != 0 and !exact_inheritance) return null,
            .query => if (!supportsExactFilterQuery(source)) return null,
            else => return null,
        }
        proof.* = .{ .table = if (source.table_id.len == 0) own else source.table_id };
        if (parseServerTableIdentity(proof.table) == null or !frontier.contains(proof.table)) return null;
        if (source.kind == .document) proof.remaining = 1;
        if (source.order_by != null) proof.membership = orderedMembershipHasher(source.max_documents);
    }
    defer for (proofs[0..declaration.sources.len]) |*proof| proof.ordered_keys.deinit(a);
    for (frontier.keys(), frontier.values()) |table, position| {
        if (position != .string) return error.InvalidDependencyState;
        for (proofs[0..declaration.sources.len]) |proof| {
            if (std.mem.eql(u8, table, proof.table)) break;
        } else return null;
    }

    for (queries.array.items) |entry| {
        if (entry != .object) return error.InvalidDependencyState;
        const index = try manifestSourceIndex(entry.object, declaration.sources);
        const source = declaration.sources[index];
        const proof = &proofs[index];
        const count = entry.object.get("member_count") orelse return error.InvalidDependencyState;
        const complete = entry.object.get("complete") orelse return error.InvalidDependencyState;
        if (count != .integer or complete != .bool or source.kind != .query or proof.expected != null or
            !std.mem.eql(u8, try proofString(entry.object, "table_id"), proof.table))
            return error.InvalidDependencyState;
        if (!complete.bool or count.integer <= 0 or count.integer > source.max_documents) return null;
        _ = parseRevision(try proofString(entry.object, "query_identity")) orelse return error.InvalidDependencyState;
        proof.expected = parseRevision(try proofString(entry.object, "membership")) orelse return error.InvalidDependencyState;
        proof.remaining = @intCast(count.integer);
    }

    const rows = try a.alloc(BoundSourceRow, inputs.array.items.len);
    var qualified = false;
    defer if (!qualified) a.free(rows);
    var key_bytes: usize = 0;
    for (inputs.array.items, rows) |input, *row| {
        const digest = (try manifestRowDigest(input)) orelse return null;
        const index = try manifestSourceIndex(input.object, declaration.sources);
        const proof = &proofs[index];
        const table = try proofString(input.object, "table_id");
        const key = try proofString(input.object, "key");
        if (!std.mem.eql(u8, table, proof.table) or key.len == 0 or proof.remaining == 0) return null;
        key_bytes +|= key.len;
        if (key_bytes > max_inherited_row_key_bytes) return null;
        if (proof.expected != null) {
            if (declaration.sources[index].order_by != null) {
                // Rank order is independent of key order. Still require a
                // distinct, bounded set of keys for this source.
                if ((try proof.ordered_keys.getOrPut(a, key)).found_existing) return null;
            } else if (proof.last_key) |last| {
                if (!std.mem.lessThan(u8, last, key)) return null;
            }
            const revision = parseRevision(try proofString(input.object, "revision")) orelse return error.InvalidDependencyState;
            hashMembershipEntry(&proof.membership, key, revision);
            proof.last_key = key;
        }
        proof.remaining -= 1;
        row.* = .{ .table_id = table, .key = key, .row_digest = digest };
    }
    for (declaration.sources, proofs[0..declaration.sources.len]) |source, *proof| {
        if (proof.remaining != 0) return null;
        if (source.kind == .query) {
            const expected = proof.expected orelse return null;
            if (!std.mem.eql(u8, &expected, &proof.membership.finalResult())) return null;
        }
    }
    qualified = true;
    return rows;
}

pub fn supportsExactFilterQuery(source: ctx.Source) bool {
    return source.kind == .query and source.isLive() and source.artifact_names.len == 0;
}

fn proofString(object: std.json.ObjectMap, field: []const u8) ![]const u8 {
    const value = object.get(field) orelse return error.InvalidDependencyState;
    if (value != .string) return error.InvalidDependencyState;
    return value.string;
}

fn manifestSourceIndex(object: std.json.ObjectMap, sources: []const ctx.Source) !usize {
    const name = try proofString(object, "source");
    for (sources, 0..) |source, i| {
        if (std.mem.eql(u8, source.name, name)) return i;
    }
    return error.InvalidDependencyState;
}

test "restore remaps complete filter-query lineage only for the original bound predicate" {
    try checkFilterRestore(false);
    try checkFilterRestore(true);
}

fn checkFilterRestore(ordered: bool) !void {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var source = try ctx.parsePublicJson(a,
        \\{"matches":{"query":{"table":"articles","filter_query":{"field":"org","term":{"$source":"/org"}}},"fields":["title"]}}
    , "");
    defer source.deinit();
    @constCast(&source.sources[0]).table_id = "srv:10";
    if (ordered) @constCast(&source.sources[0]).order_by = .{ .field = "priority", .descending = true };
    const source_json = try source.canonicalJsonAlloc(a);
    var target = try ctx.parseStoredJson(a, source_json);
    defer target.deinit();
    @constCast(&target.sources[0]).table_id = "srv:200";
    const target_json = try target.canonicalJsonAlloc(a);
    const original = try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"org\":\"one\"}", .{});
    const changed = try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"org\":\"two\"}", .{});
    var original_binding = try ctx.bindForKeyAlloc(a, &source, "doc", original);
    defer original_binding.deinit();
    var target_binding = try ctx.bindForKeyAlloc(a, &target, "doc", original);
    defer target_binding.deinit();
    const original_id = original_binding.items[0].query_identity;
    const target_id = target_binding.items[0].query_identity;
    try testing.expect(!std.mem.eql(u8, &original_id, &target_id));
    const members = [_]ctx.ConsumedInput{
        .{ .key = "alpha", .projection = "{\"title\":\"alpha\"}" },
        .{ .key = "beta", .projection = "{\"title\":\"beta\"}" },
    };
    const inputs = [_]ManifestInput{
        .{ .source = "matches", .table_id = "srv:10", .key = members[0].key, .revision = members[0].revision(), .row_digest = @splat(8) },
        .{ .source = "matches", .table_id = "srv:10", .key = members[1].key, .revision = members[1].revision(), .row_digest = @splat(9) },
    };
    const output = "archived artifact";
    var output_digest: Digest = undefined;
    Sha256.hash(output, &output_digest, .{});
    const query = ManifestQuery{ .source = "matches", .table_id = "srv:10", .query_identity = original_id, .member_count = members.len, .membership = if (ordered) exhaustiveOrderedMembership(&inputs, source.sources[0].max_documents) else membershipDigest(&inputs) };
    var manifest: Manifest = .{
        .version = 2,
        .generation = 1,
        .input_fingerprint = @splat(1),
        .config_digest = source.digest(),
        .output_digest = output_digest,
        .frontier = "{\"srv:10\":\"archived position\"}",
        .inputs = &inputs,
        .queries = &.{query},
    };
    const archived = try encodeManifestAlloc(a, manifest);
    const restore = @import("../restore_staging_contract.zig");
    const scope: restore.Scope = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .source_artifact_digest = @splat(3),
        .source_descriptor_digest = @splat(4),
        .source_namespace = .{ .table_id = 20, .shard_id = 21, .range_id = 22 },
        .target_namespace = .{ .table_id = 300, .shard_id = 301, .range_id = 302 },
        .target_schema_digest = @splat(5),
        .preserve_artifacts = true,
        .audience_bindings = &.{ .{ .source_table = 10, .target_table = 200 }, .{ .source_table = 20, .target_table = 300 } },
    };
    var destination = MemoryStore{ .alloc = a };
    defer destination.deinit();
    var plan = Plan.init(a);
    defer plan.deinit();
    const reader = destination.reader();
    const prefix = try publicationAudiencePrefixAlloc(a, "brief");
    try planAudienceIdentity(a, reader, &plan, prefix, "srv:200");
    try commit(&destination, &plan);
    try testing.expect(!try planRestoreBoundManifest(a, reader, &plan, "doc", "brief", archived, output, source_json, target_json, scope, null));
    try testing.expect(!try planRestoreBoundManifest(a, reader, &plan, "doc", "brief", archived, output, source_json, target_json, scope, changed));
    manifest.inputs = inputs[0..1];
    try testing.expect(!try planRestoreBoundManifest(a, reader, &plan, "doc", "brief", try encodeManifestAlloc(a, manifest), output, source_json, target_json, scope, original));
    try testing.expectEqual(@as(usize, 0), plan.puts.count());
    try testing.expect(try planRestoreBoundManifest(a, reader, &plan, "doc", "brief", archived, output, source_json, target_json, scope, original));
    try commit(&destination, &plan);
    const history = (try reader.get(a, try historyKeyAlloc(a, "doc", "brief", 1))).?;
    var restored = try decodeManifestAlloc(a, history);
    defer restored.deinit();
    const fields = restored.value().object;
    const restored_query = fields.get("queries").?.array.items[0].object;
    try testing.expectEqualStrings("srv:200", try proofString(restored_query, "table_id"));
    try testing.expectEqual(target_id, parseRevision(try proofString(restored_query, "query_identity")).?);
    try testing.expectEqual(query.membership, parseRevision(try proofString(restored_query, "membership")).?);
    const frontier = try std.json.parseFromSliceLeaky(std.json.Value, a, try proofString(fields, "frontier"), .{});
    const rows = (try exactProducerRowsAlloc(a, fields, frontier.object, &target, 300)).?;
    try testing.expectEqual(@as(usize, 2), rows.len);
    try testing.expectEqualStrings("srv:200", rows[1].table_id);
    try testing.expectEqual(inputs[1].row_digest.?, rows[1].row_digest);
    const state = (try loadState(a, reader, null, "doc", "brief")).?;
    try testing.expectEqual(Freshness.stale, state.freshness);
    try testing.expectEqual(@as(usize, 0), state.tuples.len);
}

test "artifact producer row evidence requires exhaustive ordered proofs and unique keys" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const declaration: ctx.Config = .{ .arena = undefined, .refresh = .{}, .sources = &.{
        .{ .name = "q", .kind = .query, .table_id = "srv:2", .order_by = .{ .field = "priority" }, .max_documents = 2 },
    } };
    var inputs = [_]ManifestInput{
        .{ .source = "q", .table_id = "srv:2", .key = "b", .revision = @splat(1), .row_digest = @splat(4) },
        .{ .source = "q", .table_id = "srv:2", .key = "a", .revision = @splat(2), .row_digest = @splat(5) },
    };
    const frontier = try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"srv:2\":\"1\"}", .{});
    for (0..5) |case| {
        if (case == 4) inputs[1].key = "b";
        const query: ManifestQuery = .{
            .source = "q",
            .table_id = "srv:2",
            .query_identity = @splat(7),
            .member_count = 2,
            .complete = case != 3,
            .membership = if (case == 1) membershipDigest(&inputs) else exhaustiveOrderedMembership(&inputs, if (case == 2) 3 else 2),
        };
        const encoded = try encodeManifestAlloc(a, .{
            .version = 1,
            .generation = 1,
            .input_fingerprint = @splat(1),
            .config_digest = declaration.digest(),
            .output_digest = @splat(8),
            .published_at_ms = 1,
            .inputs = &inputs,
            .queries = &.{query},
        });
        var manifest = try decodeManifestAlloc(a, encoded);
        defer manifest.deinit();
        const rows = try exactProducerRowsAlloc(a, manifest.value().object, frontier.object, &declaration, 1);
        try testing.expectEqual(case == 0, rows != null);
    }
}

test "artifact producer row evidence verifies exhaustive query membership" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const declaration: ctx.Config = .{
        .arena = undefined,
        .refresh = .{},
        .sources = &.{
            .{ .name = "target", .kind = .document, .table_id = "srv:1" },
            .{ .name = "members", .kind = .query, .table_id = "srv:2" },
        },
    };
    const members = [_]ctx.ConsumedInput{
        .{ .key = "alpha", .projection = "{\"body\":\"one\"}" },
        .{ .key = "beta", .projection = "{\"body\":\"two\"}" },
    };
    const inputs = [_]ManifestInput{
        .{ .source = "target", .table_id = "srv:1", .key = "doc", .revision = @splat(9), .row_digest = @splat(3) },
        .{ .source = "members", .table_id = "srv:2", .key = members[0].key, .revision = members[0].revision(), .row_digest = @splat(4) },
        .{ .source = "members", .table_id = "srv:2", .key = members[1].key, .revision = members[1].revision(), .row_digest = @splat(5) },
    };
    const queries = [_]ManifestQuery{.{
        .source = "members",
        .table_id = "srv:2",
        .query_identity = @splat(7),
        .member_count = members.len,
        .membership = membershipDigest(inputs[1..]),
    }};
    const frontier = try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"srv:1\":\"1\",\"srv:2\":\"2\"}", .{});
    const original = try encodeManifestAlloc(a, .{
        .version = 1,
        .generation = 1,
        .input_fingerprint = @splat(1),
        .config_digest = declaration.digest(),
        .output_digest = @splat(8),
        .published_at_ms = 1,
        .inputs = &inputs,
        .queries = &queries,
    });
    var manifest = try decodeManifestAlloc(a, original);
    defer manifest.deinit();
    var fields = manifest.value().object;
    const rows = (try exactProducerRowsAlloc(a, fields, frontier.object, &declaration, 1)).?;
    try testing.expectEqual(@as(usize, 3), rows.len);
    try testing.expectEqualStrings("beta", rows[2].key);
    try testing.expectEqual(inputs[2].row_digest.?, rows[2].row_digest);

    const full = fields.get("inputs").?.array;
    var entries = full;
    entries.items = entries.items[0..2];
    try fields.put(a, "inputs", .{ .array = entries });
    try testing.expect((try exactProducerRowsAlloc(a, fields, frontier.object, &declaration, 1)) == null);

    try fields.put(a, "inputs", .{ .array = full });
    const query = fields.get("queries").?.array.items;
    try query[0].object.put(a, "complete", .{ .bool = false });
    try testing.expect((try exactProducerRowsAlloc(a, fields, frontier.object, &declaration, 1)) == null);
    try query[0].object.put(a, "complete", .{ .bool = true });
    const wrong_revision = "sha256:" ++ std.fmt.bytesToHex(@as(Digest, @splat(0)), .lower);
    try full.items[2].object.put(a, "revision", .{ .string = wrong_revision });
    try testing.expect((try exactProducerRowsAlloc(a, fields, frontier.object, &declaration, 1)) == null);
}

pub const ManifestQuery = struct {
    source: []const u8,
    table_id: []const u8,
    query_identity: Digest,
    member_count: u32,
    /// Membership fingerprint over (key, revision) pairs in result order.
    membership: Digest,
    complete: bool = true,
};

/// Immutable lineage of one published artifact version: the inputs actually
/// consumed (historical provenance) — never inputs that only became
/// applicable later, which live subscriptions cover.
pub const Manifest = struct {
    version: u64,
    generation: u64,
    input_fingerprint: Digest,
    config_digest: Digest,
    producer_recipe: []const u8 = "",
    /// SHA-256 of the exact stored output from the same publication.
    output_digest: ?Digest = null,
    frontier: []const u8 = "",
    /// Absolute source table identities inherited from generated inputs.
    /// The rows, when present, refine the full inherited audience.
    inherited_source_table_ids: []const []const u8 = &.{},
    inherited_rows: []const BoundSourceRow = &.{},
    published_at_ms: i64 = 0,
    inputs: []const ManifestInput = &.{},
    queries: []const ManifestQuery = &.{},
    /// Missing document references observed at capture (optional absent).
    absent: []const ManifestInput = &.{},
};

pub fn encodeManifestAlloc(alloc: Allocator, m: Manifest) ![]u8 {
    const row_digests = hasRowDigests(m.inputs);
    if (hasRowDigests(m.absent) or ((row_digests or m.inherited_rows.len != 0) and m.output_digest == null))
        return error.InvalidDependencyState;
    try validateInheritedRows(m.inherited_rows, m.inherited_source_table_ids);
    // Cover the fixed JSON fields and hashes without repeated growth.
    const estimate = 384 + m.producer_recipe.len + m.frontier.len +
        128 * (m.inputs.len + m.absent.len) + 256 * m.queries.len;
    var out = try std.ArrayListUnmanaged(u8).initCapacity(alloc, estimate);
    errdefer out.deinit(alloc);
    try out.print(alloc, "{{\"format\":{d},\"version\":{d},\"generation\":{d},\"input_fingerprint\":\"sha256:{x}\",\"config_digest\":\"sha256:{x}\",\"published_at_ms\":{d},\"producer_recipe\":", .{
        if (m.inherited_rows.len != 0) manifest_format_with_inherited_rows else if (row_digests) manifest_format_with_row_digests else if (m.inherited_source_table_ids.len == 0) manifest_format else manifest_format_with_inherited_audience,
        m.version,
        m.generation,
        &m.input_fingerprint,
        &m.config_digest,
        m.published_at_ms,
    });
    try ctx.appendJsonString(alloc, &out, m.producer_recipe);
    if (m.output_digest) |digest| try out.print(alloc, ",\"output_digest\":\"sha256:{x}\"", .{&digest});
    try out.appendSlice(alloc, ",\"frontier\":");
    try ctx.appendJsonString(alloc, &out, m.frontier);
    if (m.inherited_source_table_ids.len != 0) {
        try out.appendSlice(alloc, ",\"inherited_source_table_ids\":[");
        for (m.inherited_source_table_ids, 0..) |identity, i| {
            if (i != 0) try out.append(alloc, ',');
            try validateInheritedAudienceIdentity(identity);
            try ctx.appendJsonString(alloc, &out, identity);
        }
        try out.append(alloc, ']');
    }
    if (m.inherited_rows.len != 0) {
        try out.appendSlice(alloc, ",\"inherited_rows\":[");
        for (m.inherited_rows, 0..) |row, i| {
            if (i != 0) try out.append(alloc, ',');
            try out.print(alloc, "{f}", .{std.json.fmt(BoundSourceRow.Wire.fromBound(row), .{})});
        }
        try out.append(alloc, ']');
    }
    inline for (.{ "inputs", "absent" }) |name| {
        try out.appendSlice(alloc, ",\"" ++ name ++ "\":[");
        for (@field(m, name), 0..) |input, i| {
            if (i != 0) try out.append(alloc, ',');
            try out.appendSlice(alloc, "{\"source\":");
            try ctx.appendJsonString(alloc, &out, input.source);
            try out.appendSlice(alloc, ",\"table_id\":");
            try ctx.appendJsonString(alloc, &out, input.table_id);
            try out.appendSlice(alloc, ",\"key\":");
            try ctx.appendJsonString(alloc, &out, input.key);
            try out.print(alloc, ",\"revision\":\"sha256:{x}\"", .{&input.revision});
            if (input.row_digest) |digest| try out.print(alloc, ",\"row_digest\":\"sha256:{x}\"", .{&digest});
            try out.append(alloc, '}');
        }
        try out.append(alloc, ']');
    }
    try out.appendSlice(alloc, ",\"queries\":[");
    for (m.queries, 0..) |q, i| {
        if (i != 0) try out.append(alloc, ',');
        try out.appendSlice(alloc, "{\"source\":");
        try ctx.appendJsonString(alloc, &out, q.source);
        try out.appendSlice(alloc, ",\"table_id\":");
        try ctx.appendJsonString(alloc, &out, q.table_id);
        try out.print(alloc, ",\"query_identity\":\"sha256:{x}\",\"member_count\":{d},\"membership\":\"sha256:{x}\",\"complete\":{}}}", .{
            &q.query_identity, q.member_count, &q.membership, q.complete,
        });
    }
    try out.appendSlice(alloc, "]}");
    return try out.toOwnedSlice(alloc);
}

pub const DecodedManifest = struct {
    parsed: std.json.Parsed(std.json.Value),
    version: u64,
    generation: u64,

    pub fn deinit(self: *DecodedManifest) void {
        self.parsed.deinit();
        self.* = undefined;
    }

    pub fn value(self: *const DecodedManifest) std.json.Value {
        return self.parsed.value;
    }

    /// Whether this manifest consumed `(table_id, key[, revision])`.
    pub fn consumed(self: *const DecodedManifest, table_id: []const u8, key: []const u8, revision: ?Digest) bool {
        const inputs = self.parsed.value.object.get("inputs") orelse return false;
        if (inputs != .array) return false;
        var hex_buf: [7 + 64]u8 = undefined;
        const want_revision: ?[]const u8 = if (revision) |r| std.fmt.bufPrint(&hex_buf, "sha256:{x}", .{&r}) catch unreachable else null;
        for (inputs.array.items) |input| {
            if (input != .object) continue;
            const t = input.object.get("table_id") orelse continue;
            const k = input.object.get("key") orelse continue;
            if (t != .string or k != .string) continue;
            if (!std.mem.eql(u8, t.string, table_id) or !std.mem.eql(u8, k.string, key)) continue;
            if (want_revision) |w| {
                const rv = input.object.get("revision") orelse continue;
                if (rv != .string or !std.mem.eql(u8, rv.string, w)) continue;
            }
            return true;
        }
        return false;
    }
};

pub fn decodeManifestAlloc(alloc: Allocator, raw: []const u8) !DecodedManifest {
    var parsed = std.json.parseFromSlice(std.json.Value, alloc, raw, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidDependencyState,
    };
    errdefer parsed.deinit();
    if (parsed.value != .object) return error.InvalidDependencyState;
    const version = parsed.value.object.get("version") orelse return error.InvalidDependencyState;
    const generation = parsed.value.object.get("generation") orelse return error.InvalidDependencyState;
    if (version != .integer or generation != .integer or version.integer < 0 or generation.integer < 0)
        return error.InvalidDependencyState;
    return .{ .parsed = parsed, .version = @intCast(version.integer), .generation = @intCast(generation.integer) };
}

pub fn archivedLineageKeyAlloc(a: Allocator, doc: []const u8, artifact: []const u8) ![]u8 {
    if (doc.len == 0 or artifact.len == 0) return error.InvalidDependencyState;
    var key: std.ArrayListUnmanaged(u8) = .empty;
    errdefer key.deinit(a);
    try key.appendSlice(a, &archived_lineage_prefix);
    try appendComponent(&key, a, doc);
    try appendComponent(&key, a, artifact);
    return key.toOwnedSlice(a);
}

pub const ArchivedLineageKey = struct {
    doc: []const u8,
    artifact: []const u8,
};

/// Parse into the caller's restore or validation arena.
pub fn parseArchivedLineageKey(a: Allocator, key: []const u8) !ArchivedLineageKey {
    if (key.len > max_archived_lineage_key_bytes or !std.mem.startsWith(u8, key, &archived_lineage_prefix))
        return error.InvalidDependencyState;
    const doc = (try decodeComponentAlloc(a, key, archived_lineage_prefix.len)) orelse return error.InvalidDependencyState;
    const artifact = (try decodeComponentAlloc(a, key, doc.end)) orelse return error.InvalidDependencyState;
    if (doc.bytes.len == 0 or artifact.bytes.len == 0 or artifact.end != key.len) return error.InvalidDependencyState;
    return .{ .doc = doc.bytes, .artifact = artifact.bytes };
}

pub fn archivedManifestHasQueries(a: Allocator, value: []const u8) !bool {
    var decoded = try decodeManifestAlloc(a, value);
    defer decoded.deinit();
    const queries = decoded.value().object.get("queries") orelse return error.InvalidDependencyState;
    if (queries != .array) return error.InvalidDependencyState;
    return queries.array.items.len != 0;
}

pub fn validateArchivedLineageEntry(a: Allocator, key: []const u8, value: []const u8) !void {
    if (value.len == 0 or key.len +| value.len > max_archived_lineage_record_bytes)
        return error.InvalidDependencyState;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const arena = scratch.allocator();
    _ = try parseArchivedLineageKey(arena, key);
    var decoded = try decodeManifestAlloc(arena, value);
    defer decoded.deinit();
    if (decoded.version == 0 or decoded.generation == 0) return error.InvalidDependencyState;
    const fields = decoded.value().object;
    if (!(try manifestEvidence(arena, fields)).direct_rows) return error.InvalidDependencyState;
    const output = fields.get("output_digest") orelse return error.InvalidDependencyState;
    if (output != .string or !std.mem.startsWith(u8, output.string, "sha256:") or parseRevision(output.string) == null)
        return error.InvalidDependencyState;
}

/// Install the current archived lineage under a verified common-cut mapping.
/// The restore owner supplies the exact stored output and both declarations
/// from the admitted source and destination. Rebuilds re-register live
/// subscriptions and publish their own freshness after the restore.
pub fn planRestoreBoundManifest(
    alloc: Allocator,
    reader: Reader,
    plan: *Plan,
    doc_key: []const u8,
    artifact: []const u8,
    archived: []const u8,
    output: []const u8,
    source_config: []const u8,
    target_config: []const u8,
    scope: @import("../restore_staging_contract.zig").Scope,
    restored_document: ?std.json.Value,
) !bool {
    if (!scope.preserve_artifacts or scope.audience_bindings.len == 0 or source_config.len == 0 or target_config.len == 0)
        return false;
    try scope.validate();
    // Two archive identities must not acquire authority over the same
    // destination just because a row/key happens to be identical there.
    var destinations: std.AutoHashMapUnmanaged(u64, void) = .empty;
    defer destinations.deinit(alloc);
    for (scope.audience_bindings) |binding| {
        if ((try destinations.getOrPut(alloc, binding.target_table)).found_existing) return false;
    }

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var decoded = try decodeManifestAlloc(a, archived);
    defer decoded.deinit();
    if (decoded.version == 0 or decoded.generation == 0) return error.InvalidDependencyState;
    const fields = decoded.value().object;
    const evidence = try manifestEvidence(a, fields);
    if (!evidence.direct_rows or (fields.contains("inherited_source_table_ids") and !evidence.inherited_rows)) return false;
    const digest_field = fields.get("output_digest") orelse return error.InvalidDependencyState;
    if (digest_field != .string or !std.mem.startsWith(u8, digest_field.string, "sha256:")) return error.InvalidDependencyState;
    const archived_output = parseRevision(digest_field.string) orelse return error.InvalidDependencyState;
    var actual_output: Digest = undefined;
    Sha256.hash(output, &actual_output, .{});
    if (!std.crypto.timing_safe.eql(Digest, actual_output, archived_output)) return false;

    var old = try ctx.parseStoredJson(a, source_config);
    defer old.deinit();
    var target = try ctx.parseStoredJson(a, target_config);
    defer target.deinit();
    const config = fields.get("config_digest") orelse return error.InvalidDependencyState;
    if (config != .string) return error.InvalidDependencyState;
    const recorded = parseRevision(config.string) orelse return error.InvalidDependencyState;
    const source_digest = old.digest();
    if (!std.mem.eql(u8, &recorded, &source_digest)) return false;

    const frontier_field = fields.get("frontier") orelse return error.InvalidDependencyState;
    if (frontier_field != .string) return error.InvalidDependencyState;
    const frontier = try std.json.parseFromSliceLeaky(std.json.Value, a, frontier_field.string, .{});
    if (frontier != .object) return error.InvalidDependencyState;
    const archived_queries = fields.get("queries") orelse return error.InvalidDependencyState;
    if (archived_queries != .array) return error.InvalidDependencyState;
    const has_queries = archived_queries.array.items.len != 0;
    if (has_queries and restored_document == null) return false;
    const bound = (try exactProducerRowsAlloc(a, fields, frontier.object, &old, scope.source_namespace.table_id)) orelse return false;

    const config_sources = try a.dupe(ctx.Source, old.sources);
    for (config_sources) |*source| {
        if (source.table_id.len == 0) continue;
        source.table_id = (try restoreManifestIdentity(a, scope, source.table_id)) orelse return false;
    }
    var mapped_config = old;
    mapped_config.sources = config_sources;
    const mapped_digest = mapped_config.digest();
    const target_digest = target.digest();
    if (!std.mem.eql(u8, &mapped_digest, &target_digest)) return false;

    const queries = try a.alloc(ManifestQuery, archived_queries.array.items.len);
    if (has_queries) {
        const document = restored_document.?;
        var source_bindings = ctx.bindForKeyAlloc(a, &old, doc_key, document) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return false,
        };
        defer source_bindings.deinit();
        var target_bindings = try ctx.bindForKeyAlloc(a, &mapped_config, doc_key, document);
        defer target_bindings.deinit();
        for (archived_queries.array.items, queries) |entry, *query| {
            const index = try manifestSourceIndex(entry.object, old.sources);
            const original = source_bindings.items[index];
            const mapped = target_bindings.items[index];
            const identity = parseRevision(try proofString(entry.object, "query_identity")) orelse return error.InvalidDependencyState;
            if (original.unsatisfiable or !std.mem.eql(u8, &identity, &original.query_identity)) return false;
            query.* = .{
                .source = old.sources[index].name,
                .table_id = (try restoreManifestIdentity(a, scope, try proofString(entry.object, "table_id"))) orelse return false,
                .query_identity = mapped.query_identity,
                .member_count = @intCast(entry.object.get("member_count").?.integer),
                .membership = parseRevision(try proofString(entry.object, "membership")) orelse return error.InvalidDependencyState,
            };
        }
    }

    var target_frontier: std.json.ObjectMap = .empty;
    for (frontier.object.keys()) |identity| {
        const mapped = (try restoreManifestIdentity(a, scope, identity)) orelse return false;
        try target_frontier.put(a, mapped, .{ .string = "" });
    }
    const FrontierOrder = struct {
        keys: []const []const u8,
        pub fn lessThan(self: @This(), lhs: usize, rhs: usize) bool {
            return std.mem.lessThan(u8, self.keys[lhs], self.keys[rhs]);
        }
    };
    target_frontier.sort(FrontierOrder{ .keys = target_frontier.keys() });
    const encoded_frontier = try std.json.Stringify.valueAlloc(a, std.json.Value{ .object = target_frontier }, .{});
    const entries = fields.get("inputs").?.array.items;
    const input_rows = try a.alloc(ManifestInput, entries.len);
    for (entries, input_rows, bound) |entry, *input, row| {
        const revision = entry.object.get("revision") orelse return error.InvalidDependencyState;
        if (revision != .string) return error.InvalidDependencyState;
        input.* = .{
            .source = entry.object.get("source").?.string,
            .table_id = (try restoreManifestIdentity(a, scope, row.table_id)) orelse return false,
            .key = row.key,
            .revision = parseRevision(revision.string) orelse return error.InvalidDependencyState,
            .row_digest = row.row_digest,
        };
    }

    const inherited = try a.dupe(BoundSourceRow, try manifestInheritedRowsAlloc(a, fields));
    for (inherited) |*row| row.table_id = (try restoreManifestIdentity(a, scope, row.table_id)) orelse return false;
    stable_sort.sort(BoundSourceRow, inherited, {}, BoundSourceRow.lessThan);
    var inherited_ids: std.ArrayListUnmanaged([]const u8) = .empty;
    for (inherited) |row| {
        if (inherited_ids.items.len == 0 or !std.mem.eql(u8, inherited_ids.items[inherited_ids.items.len - 1], row.table_id))
            try inherited_ids.append(a, row.table_id);
    }
    // The archive evidence does not mint destination grants. The owner
    // must already have applied its independently admitted audience rows.
    if (!try publicationAudienceQualified(a, reader, artifact, target_frontier.keys()) or
        !try publicationAudienceQualified(a, reader, artifact, inherited_ids.items)) return false;

    const prior = fields.get("input_fingerprint") orelse return error.InvalidDependencyState;
    if (prior != .string) return error.InvalidDependencyState;
    const old_fingerprint = parseRevision(prior.string) orelse return error.InvalidDependencyState;
    var fingerprint = Sha256.init(.{});
    fingerprint.update("antfly-restore-artifact-lineage-v1\x00");
    fingerprint.update(&scope.digest());
    fingerprint.update(&old_fingerprint);
    const restored_fingerprint = fingerprint.finalResult();
    const time = fields.get("published_at_ms") orelse return error.InvalidDependencyState;
    const recipe = fields.get("producer_recipe") orelse return error.InvalidDependencyState;
    if (time != .integer or recipe != .string) return error.InvalidDependencyState;

    const generation = 1;
    const version = 1;
    const manifest = try encodeManifestAlloc(a, .{
        .version = version,
        .generation = generation,
        .input_fingerprint = restored_fingerprint,
        .config_digest = target_digest,
        .producer_recipe = recipe.string,
        .output_digest = actual_output,
        .frontier = encoded_frontier,
        .inherited_source_table_ids = inherited_ids.items,
        .inherited_rows = inherited,
        .published_at_ms = time.integer,
        .inputs = input_rows,
        .queries = queries,
    });
    const history_key = try historyKeyAlloc(a, doc_key, artifact, version);
    if (try loadState(a, reader, plan, doc_key, artifact)) |existing| {
        if (existing.published_version != version or !std.mem.eql(u8, &existing.input_fingerprint, &restored_fingerprint))
            return false;
        const prior_manifest = switch (plan.pending(history_key)) {
            .put => |value| value,
            .deleted => return false,
            .untouched => (try reader.get(a, history_key)) orelse return false,
        };
        return std.mem.eql(u8, prior_manifest, manifest);
    }
    // Import never copies a source subscription, intent or proof of a
    // current frontier. A new execution on the restored owner owns those.
    try storeState(plan, doc_key, artifact, .{
        .generation = generation,
        .published_generation = generation,
        .published_version = version,
        .freshness = .stale,
        .input_fingerprint = restored_fingerprint,
        .config_digest = target_digest,
        .frontier = encoded_frontier,
    });
    try plan.put(history_key, manifest);
    for (input_rows) |input| {
        const key = try impactKeyAlloc(a, input.table_id, input.key, input.revision, artifact, doc_key, version);
        try plan.put(key, "");
    }
    return true;
}

fn restoreManifestIdentity(a: Allocator, scope: @import("../restore_staging_contract.zig").Scope, identity: []const u8) !?[]const u8 {
    const original = parseServerTableIdentity(identity) orelse return null;
    const target = @import("../restore_staging_contract.zig").AudienceBinding.lookup(scope.audience_bindings, original) orelse return null;
    var buffer: [max_server_table_identity_len]u8 = undefined;
    return try a.dupe(u8, formatServerTableIdentity(&buffer, target));
}

/// Load the published lineage only when it identifies these exact artifact
/// bytes. The caller must read the bytes and the manifest from the same cut.
pub fn loadBoundManifest(
    alloc: Allocator,
    reader: Reader,
    doc_key: []const u8,
    artifact: []const u8,
    output: []const u8,
) !?[]u8 {
    const bound = (try loadBoundManifestEvidence(alloc, reader, doc_key, artifact, output)) orelse return null;
    return bound.encoded;
}

pub const BoundManifest = struct {
    encoded: []u8,
    evidence: ManifestEvidence,
};

pub fn loadBoundManifestEvidence(
    alloc: Allocator,
    reader: Reader,
    doc_key: []const u8,
    artifact: []const u8,
    output: []const u8,
) !?BoundManifest {
    var state = (try loadState(alloc, reader, null, doc_key, artifact)) orelse return null;
    defer state.deinit(alloc);
    if (state.published_version == 0) return null;
    const key = try historyKeyAlloc(alloc, doc_key, artifact, state.published_version);
    defer alloc.free(key);
    const raw = (try reader.get(alloc, key)) orelse return null;
    var transfer = false;
    defer if (!transfer) alloc.free(raw);
    var manifest = try decodeManifestAlloc(alloc, raw);
    defer manifest.deinit();
    if (manifest.version != state.published_version) return error.InvalidDependencyState;
    const object = manifest.value().object;
    const evidence = try manifestEvidence(alloc, object);
    const encoded = object.get("output_digest") orelse return null;
    if (encoded != .string or !std.mem.startsWith(u8, encoded.string, "sha256:")) return error.InvalidDependencyState;
    const expected = parseRevision(encoded.string) orelse return error.InvalidDependencyState;
    var actual: Digest = undefined;
    Sha256.hash(output, &actual, .{});
    if (!std.crypto.timing_safe.eql(Digest, expected, actual)) return null;
    if (!try manifestAudienceQualified(alloc, reader, artifact, object, evidence)) return null;
    transfer = true;
    return .{ .encoded = raw, .evidence = evidence };
}

/// Qualify the manifest identities in the same storage snapshot that
/// supplied its bytes. Restored or otherwise unresolved identities cannot
/// authorize access by matching a numerical ID in the current catalog.
pub fn manifestAudienceQualified(alloc: Allocator, reader: Reader, artifact: []const u8, object: std.json.ObjectMap, evidence: ManifestEvidence) !bool {
    const inherited = object.get("inherited_source_table_ids");
    if (inherited) |identities| {
        // Restore can rename or quarantine a source identity. A manifest
        // copied from an older namespace does not itself qualify its IDs.
        const ids = try alloc.alloc([]const u8, identities.array.items.len);
        defer alloc.free(ids);
        for (ids, identities.array.items) |*id, identity| id.* = identity.string;
        if (!try publicationAudienceQualified(alloc, reader, artifact, ids)) return false;
    }
    if (evidence.direct_rows or evidence.inherited_rows) {
        const frontier = object.get("frontier") orelse return error.InvalidDependencyState;
        if (frontier != .string) return error.InvalidDependencyState;
        var sources = try std.json.parseFromSlice(std.json.Value, alloc, frontier.string, .{});
        defer sources.deinit();
        if (sources.value != .object or sources.value.object.count() == 0) return error.InvalidDependencyState;
        if (!try publicationAudienceQualified(alloc, reader, artifact, sources.value.object.keys())) return false;
        for (object.get("inputs").?.array.items) |input| {
            if (try manifestRowDigest(input) == null) continue;
            const identity = input.object.get("table_id") orelse return error.InvalidDependencyState;
            if (identity != .string or !sources.value.object.contains(identity.string)) return error.InvalidDependencyState;
        }
    }
    return true;
}

/// Check the listed identities against the durable audience in the same cut.
/// A restored artifact with unresolved identity evidence cannot qualify a
/// capture, even if a later publication added the same numerical ID.
pub fn publicationAudienceQualified(alloc: Allocator, reader: Reader, artifact: []const u8, ids: []const []const u8) !bool {
    const prefix = try publicationAudiencePrefixAlloc(alloc, artifact);
    defer alloc.free(prefix);
    const unqualified_prefix = try std.mem.concat(alloc, u8, &.{ prefix, restored_audience_identity_prefix });
    defer alloc.free(unqualified_prefix);
    var unqualified = false;
    const Check = struct {
        fn visit(ptr: *anyopaque, _: []const u8, _: []const u8) anyerror!bool {
            const found: *bool = @ptrCast(@alignCast(ptr));
            found.* = true;
            return false;
        }
    };
    try reader.scanPrefix(alloc, unqualified_prefix, .{ .ptr = &unqualified, .visit_fn = Check.visit });
    if (unqualified) return false;
    for (ids) |identity| {
        try validatePublicationAudienceIdentity(identity);
        const key = try std.mem.concat(alloc, u8, &.{ prefix, identity });
        defer alloc.free(key);
        if (identity.len == 0 or parseServerTableIdentity(identity) != null) {
            const tagged = try std.mem.concat(alloc, u8, &.{ prefix, covered_publication_prefix, identity });
            defer alloc.free(tagged);
            if (try reader.get(alloc, tagged)) |value| {
                defer alloc.free(value);
                if (value.len != 0) return error.InvalidDependencyState;
                continue;
            }
        }
        const value = (try reader.get(alloc, key)) orelse return false;
        defer alloc.free(value);
        if (value.len != 0) return error.InvalidDependencyState;
    }
    return true;
}

// Older ordered manifests set complete even for a truncated result.
// Bind the scan outcome to a separate domain and the limit, which is
// intentionally absent from the subscription spec digest.
fn orderedMembershipHasher(limit: u32) Sha256 {
    var h = Sha256.init(.{});
    h.update("antfly-context-exhaustive-order-v1\x00");
    var encoded: [4]u8 = undefined;
    std.mem.writeInt(u32, &encoded, limit, .little);
    h.update(&encoded);
    return h;
}

pub fn exhaustiveOrderedMembership(members: []const ManifestInput, limit: u32) Digest {
    var h = orderedMembershipHasher(limit);
    for (members) |m| hashMembershipEntry(&h, m.key, m.revision);
    return h.finalResult();
}

pub fn membershipDigest(members: []const ManifestInput) Digest {
    var h = Sha256.init(.{});
    for (members) |m| hashMembershipEntry(&h, m.key, m.revision);
    return h.finalResult();
}

fn hashMembershipEntry(hash: *Sha256, key: []const u8, revision: Digest) void {
    hash.update(key);
    hash.update(&.{0});
    hash.update(&revision);
}

// ---------------------------------------------------------------------------
// Reader / Plan
// ---------------------------------------------------------------------------

pub const Entry = struct { key: []const u8, value: []const u8 };

/// Read access the planners need. `scan` visits keys in `[lower, upper)` in
/// order; the visitor returns false to stop. Values are borrowed for the
/// duration of the callback.
pub const Reader = struct {
    ptr: *anyopaque,
    view_fn: *const fn (ptr: *anyopaque, key: []const u8) anyerror!?[]const u8,
    scan_fn: *const fn (ptr: *anyopaque, lower: []const u8, upper: []const u8, visitor: Visitor) anyerror!void,
    /// Size of the recorded read set when this reader records one (replicated
    /// planning); null for plain readers.
    reads_fn: ?*const fn (ptr: *anyopaque) usize = null,

    pub const Visitor = struct {
        ptr: *anyopaque,
        visit_fn: *const fn (ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!bool,
    };

    /// Borrow until the next operation on this reader or its underlying
    /// transaction. Use get for values that must outlive that point.
    pub fn view(self: Reader, key: []const u8) !?[]const u8 {
        return self.view_fn(self.ptr, key);
    }

    pub fn get(self: Reader, alloc: Allocator, key: []const u8) !?[]u8 {
        const value = try self.view(key) orelse return null;
        return try alloc.dupe(u8, value);
    }

    pub fn readCount(self: Reader) usize {
        const f = self.reads_fn orelse return 0;
        return f(self.ptr);
    }

    pub fn scan(self: Reader, lower: []const u8, upper: []const u8, visitor: Visitor) !void {
        return self.scan_fn(self.ptr, lower, upper, visitor);
    }

    pub fn scanPrefix(self: Reader, alloc: Allocator, prefix: []const u8, visitor: Visitor) !void {
        const upper = try prefixUpperAlloc(alloc, prefix);
        defer alloc.free(upper);
        try self.scan(prefix, upper, visitor);
    }
};

/// `Reader` over any storage transaction/batch exposing `get(key) ![]const u8`
/// (`error.NotFound` when absent) and `openCursor()` with
/// `seekAtOrAfter`/`next`/`close`. Planning against the same write batch that
/// commits the plan makes the generation check and the publication atomic.
pub fn TxnReader(comptime Txn: type) type {
    return struct {
        txn: *Txn,

        pub fn reader(self: *@This()) Reader {
            return .{ .ptr = self, .view_fn = viewImpl, .scan_fn = scanImpl };
        }

        fn viewImpl(p: *anyopaque, key: []const u8) anyerror!?[]const u8 {
            const self: *@This() = @ptrCast(@alignCast(p));
            return self.txn.get(key) catch |err| switch (err) {
                error.NotFound => return null,
                else => return err,
            };
        }

        fn scanImpl(p: *anyopaque, lower: []const u8, upper: []const u8, visitor: Reader.Visitor) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(p));
            var cursor = try self.txn.openCursor();
            defer cursor.close();
            var entry = try cursor.seekAtOrAfter(lower);
            while (entry) |e| {
                if (!std.mem.lessThan(u8, e.key, upper)) return;
                if (!try visitor.visit_fn(visitor.ptr, e.key, e.value)) return;
                entry = try cursor.next();
            }
        }
    };
}

/// Apply a plan to a write transaction/batch with `put` and `delete`.
pub fn applyPlanToTxn(txn: anytype, plan: *const Plan) !void {
    for (plan.deletes.keys()) |key| txn.delete(key) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
    for (plan.puts.keys(), plan.puts.values()) |key, value| try txn.put(key, value);
}

pub fn prefixUpperAlloc(alloc: Allocator, prefix: []const u8) ![]u8 {
    var len = prefix.len;
    while (len > 0 and prefix[len - 1] == 0xff) len -= 1;
    if (len != 0) {
        const upper = try alloc.dupe(u8, prefix[0..len]);
        upper[len - 1] += 1;
        return upper;
    }
    return alloc.dupe(u8, "\xff\xff\xff\xff\xff\xff\xff\xff");
}

/// Writes for the caller to commit atomically. Later operations on the same
/// key win, so planners may be composed within one plan.
pub const Plan = struct {
    alloc: Allocator,
    // Preserve proposal order. Small plans stay linear and allocate no
    // index. Larger fan-outs use the array maps' key indexes.
    puts: std.StringArrayHashMapUnmanaged([]const u8) = .empty,
    deletes: std.StringArrayHashMapUnmanaged(void) = .empty,

    pub fn init(alloc: Allocator) Plan {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *Plan) void {
        for (self.puts.keys(), self.puts.values()) |key, value| {
            self.alloc.free(key);
            self.alloc.free(value);
        }
        self.puts.deinit(self.alloc);
        for (self.deletes.keys()) |k| self.alloc.free(k);
        self.deletes.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn isEmpty(self: *const Plan) bool {
        return self.puts.count() == 0 and self.deletes.count() == 0;
    }

    /// Transfer both allocations only on success. Reserve the new entry
    /// before removing an earlier mutation so a failed plan remains valid.
    pub fn putOwned(self: *Plan, key: []u8, value: []u8) !void {
        const entry = try self.puts.getOrPut(self.alloc, key);
        if (entry.found_existing) {
            self.alloc.free(entry.value_ptr.*);
            self.alloc.free(key);
        } else if (self.deletes.count() != 0) {
            if (self.deletes.fetchSwapRemove(key)) |removed| self.alloc.free(removed.key);
        }
        entry.value_ptr.* = value;
    }

    /// Consume an allocated key and copy the borrowed value.
    pub fn putOwnedKey(self: *Plan, key: []u8, value: []const u8) !void {
        errdefer self.alloc.free(key);
        const bytes = try self.alloc.dupe(u8, value);
        errdefer self.alloc.free(bytes);
        try self.putOwned(key, bytes);
    }

    pub fn put(self: *Plan, key: []const u8, value: []const u8) !void {
        try self.putOwnedKey(try self.alloc.dupe(u8, key), value);
    }

    pub fn deleteOwned(self: *Plan, key: []u8) !void {
        errdefer self.alloc.free(key);
        const entry = try self.deletes.getOrPut(self.alloc, key);
        if (entry.found_existing) {
            self.alloc.free(key);
        } else if (self.puts.fetchSwapRemove(key)) |removed| {
            self.alloc.free(removed.key);
            self.alloc.free(removed.value);
        }
    }

    pub fn delete(self: *Plan, key: []const u8) !void {
        try self.deleteOwned(try self.alloc.dupe(u8, key));
    }

    /// Pending value of a key within this plan, falling through to storage
    /// only when no mutation has been staged for it.
    pub fn pending(self: *const Plan, key: []const u8) union(enum) { put: []const u8, deleted, untouched } {
        if (self.isEmpty()) return .untouched;
        if (self.puts.get(key)) |value| return .{ .put = value };
        if (self.deletes.contains(key)) return .deleted;
        return .untouched;
    }
};

pub fn loadState(alloc: Allocator, reader: Reader, plan: ?*const Plan, doc_key: []const u8, artifact: []const u8) !?State {
    const key = try stateKeyAlloc(alloc, doc_key, artifact);
    defer alloc.free(key);
    if (plan) |p| switch (p.pending(key)) {
        .put => |raw| return try decodeStateAlloc(alloc, raw),
        .deleted => return null,
        .untouched => {},
    };
    const raw = (try reader.get(alloc, key)) orelse return null;
    defer alloc.free(raw);
    return try decodeStateAlloc(alloc, raw);
}

fn storeState(plan: *Plan, doc_key: []const u8, artifact: []const u8, state: State) !void {
    const key = try stateKeyAlloc(plan.alloc, doc_key, artifact);
    errdefer plan.alloc.free(key);
    const value = try encodeStateAlloc(plan.alloc, state);
    errdefer plan.alloc.free(value);
    try plan.putOwned(key, value);
}

// ---------------------------------------------------------------------------
// Planners
// ---------------------------------------------------------------------------

pub const Capture = struct {
    generation: u64,
    config_digest: Digest,
};

// Resolution and pivot expansion already supply sorted unique tuples.
// Normalize ad hoc and older replicated inputs only when necessary.
fn canonicalTuples(arena: Allocator, tuples: []const ctx.SubscriptionTuple, comptime keep: enum { first, last }) ![]const ctx.SubscriptionTuple {
    if (tuples.len < 2) return tuples;
    for (tuples[1..], 0..) |t, i| {
        if (ctx.SubscriptionTuple.lessThan({}, tuples[i], t)) continue;
        // Registration stages hints in order (last value wins). Publication
        // historically sorts and deduplicates first, keeping the first value.
        var sorted = std.ArrayList(ctx.SubscriptionTuple).fromOwnedSlice(try arena.dupe(ctx.SubscriptionTuple, tuples));
        if (keep == .last) std.mem.reverse(ctx.SubscriptionTuple, sorted.items);
        ctx.sortUniqueTuples(&sorted);
        return sorted.items;
    }
    return tuples;
}

/// Register `tuples` for `(doc, artifact)` before its context is read and
/// capture the dependency generation used to fence publication. Tuples
/// already registered (including a previous binding's) remain registered.
/// A configuration change (different digest) is itself an invalidation: the
/// generation advances so an in-flight computation under the old declaration
/// cannot publish.
pub fn planRegister(
    alloc: Allocator,
    reader: Reader,
    plan: *Plan,
    doc_key: []const u8,
    artifact: []const u8,
    raw_tuples: []const ctx.SubscriptionTuple,
    config_digest: Digest,
) !Capture {
    var pivot_arena = std.heap.ArenaAllocator.init(alloc);
    defer pivot_arena.deinit();
    const scratch = pivot_arena.allocator();
    const tuples = try canonicalTuples(scratch, try expandPivotTuplesAlloc(scratch, reader, plan, raw_tuples), .last);
    const existing = try loadState(alloc, reader, plan, doc_key, artifact);
    const loaded = existing != null;
    // Zero-length default slices make `deinit` safe for a fresh state too.
    var state = existing orelse State{};
    defer state.deinit(alloc);
    if (!loaded) try plan.puts.ensureUnusedCapacity(plan.alloc, tuples.len + 1);
    var existing_tuples = ctx.TupleCursor{ .remaining = state.tuples };
    var changed = false;
    for (tuples) |t| {
        if (existing_tuples.contains(t)) {
            try putSubscriptionValue(alloc, reader, plan, t, artifact, doc_key);
        } else {
            const key = try subscriptionKeyAlloc(alloc, t.spec, t.tuple, artifact, doc_key);
            try plan.putOwnedKey(key, t.residual);
            changed = true;
        }
    }
    const config_changed = !std.mem.eql(u8, &state.config_digest, &config_digest);
    if (config_changed and state.published_generation != 0) {
        state.generation += 1;
        if (state.freshness == .current) state.freshness = .stale;
    }
    state.config_digest = config_digest;
    if (changed or config_changed or !loaded) {
        const previous_tuples = state.tuples;
        if (changed) state.tuples = if (previous_tuples.len == 0) tuples else try ctx.unionTuplesAlloc(scratch, previous_tuples, tuples);
        defer state.tuples = previous_tuples;
        try storeState(plan, doc_key, artifact, state);
    }
    return .{ .generation = state.generation, .config_digest = config_digest };
}

pub const PublishInput = struct {
    capture: Capture,
    /// Exact tuples bound by the published computation.
    tuples: []const ctx.SubscriptionTuple,
    input_fingerprint: Digest,
    frontier: []const u8 = "",
    inherited_source_table_ids: []const []const u8 = &.{},
    inherited_rows: []const BoundSourceRow = &.{},
    producer_recipe: []const u8 = "",
    output_digest: ?Digest = null,
    record_publication_audience: bool = false,
    statement_coverage: bool = false,
    published_at_ms: i64 = 0,
    inputs: []const ManifestInput = &.{},
    queries: []const ManifestQuery = &.{},
    absent: []const ManifestInput = &.{},
    retain_versions: u32 = default_retain_versions,
    /// When false the artifact bytes were reused (skip state matched); only
    /// freshness advances and no new lineage version is minted.
    new_version: bool = true,
    /// Inputs include snapshot (ranked) sources: publish as `unverified`.
    snapshot: bool = false,
    /// Schedule the next snapshot rebuild at this time (0 = none).
    refresh_due_ms: u64 = 0,
};

/// Write (or refresh) a subscription hint with its residual value. Reads the
/// hint so an unchanged value costs no write.
fn putSubscriptionValue(alloc: Allocator, reader: Reader, plan: *Plan, t: ctx.SubscriptionTuple, artifact: []const u8, doc_key: []const u8) !void {
    const key = try subscriptionKeyAlloc(alloc, t.spec, t.tuple, artifact, doc_key);
    var key_owned = true;
    defer if (key_owned) alloc.free(key);
    const current: ?[]const u8 = switch (plan.pending(key)) {
        .put => |v| v,
        .deleted => null,
        .untouched => blk: {
            const raw = try reader.get(alloc, key);
            defer if (raw) |r| alloc.free(r);
            if (raw) |r| if (std.mem.eql(u8, r, t.residual)) return;
            break :blk null;
        },
    };
    if (current) |v| if (std.mem.eql(u8, v, t.residual)) return;
    key_owned = false;
    try plan.putOwnedKey(key, t.residual);
}

/// Publish intents (replicated owners): the leader records the dependency
/// publication for one exact output before submitting it through ordered
/// artifact publication; every replica promotes the intent inside the
/// publication's apply transaction, so the artifact and its dependency
/// state (freshness, subscriptions, lineage) commit together everywhere.
pub const intent_family: u8 = 0x09;

pub const IntentEvidence = struct {
    inherited_audience: bool = false,
    row_digests: bool = false,
    inherited_rows: bool = false,
    statement_audience: bool = false,

    pub fn include(self: *IntentEvidence, current: IntentEvidence) void {
        self.inherited_audience = self.inherited_audience or current.inherited_audience;
        self.row_digests = self.row_digests or current.row_digests;
        self.inherited_rows = self.inherited_rows or current.inherited_rows;
        self.statement_audience = self.statement_audience or current.statement_audience;
    }
};

pub fn intentEvidence(alloc: Allocator, key: []const u8, value: []const u8) !IntentEvidence {
    if (!std.mem.startsWith(u8, key, &familyPrefix(intent_family))) return .{};
    const Header = struct {
        const Input = struct { row_digest: ?[]const u8 = null };
        inherited_source_table_ids: ?[]const []const u8 = null,
        inherited_rows: ?[]const BoundSourceRow.Wire = null,
        statement_coverage: ?bool = null,
        inputs: []const Input = &.{},
        absent: []const Input = &.{},
    };
    var parsed = try record_reader.parseFromSlice(Header, alloc, value, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const ids = parsed.value.inherited_source_table_ids orelse &.{};
    if (parsed.value.statement_coverage == false) return error.InvalidContextIntent;
    var result: IntentEvidence = .{ .inherited_audience = ids.len != 0, .statement_audience = parsed.value.statement_coverage == true };
    for (ids) |identity| {
        try validateInheritedAudienceIdentity(identity);
        if (statementAudienceIdentity(identity)) result.statement_audience = true;
    }
    if (parsed.value.inherited_rows) |rows| {
        const decoded = try decodeInheritedRows(alloc, rows, ids);
        alloc.free(decoded);
        result.inherited_rows = true;
    }
    for (parsed.value.absent) |input| if (input.row_digest != null) return error.InvalidContextIntent;
    for (parsed.value.inputs) |input| if (input.row_digest) |digest| {
        _ = try digestOf(digest);
        result.row_digests = true;
    };
    return result;
}

/// Document key of a publish intent key (null when malformed).
pub fn intentDocKey(key: []const u8) ?[]const u8 {
    if (key.len < 8) return null;
    var pos: usize = 4;
    const artifact_len = std.mem.readInt(u32, key[pos..][0..4], .big);
    pos += 4 + artifact_len;
    if (pos + 4 > key.len) return null;
    const doc_len = std.mem.readInt(u32, key[pos..][0..4], .big);
    pos += 4;
    if (pos + doc_len != key.len) return null;
    return key[pos..];
}

pub fn intentKeyAlloc(alloc: Allocator, doc_key: []const u8, artifact: []const u8) ![]u8 {
    var list = std.ArrayListUnmanaged(u8).empty;
    errdefer list.deinit(alloc);
    try list.appendSlice(alloc, &familyPrefix(intent_family));
    try appendLenPrefixed(alloc, &list, artifact);
    try appendLenPrefixed(alloc, &list, doc_key);
    return list.toOwnedSlice(alloc);
}

fn appendLenPrefixed(alloc: Allocator, list: *std.ArrayListUnmanaged(u8), bytes: []const u8) !void {
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(bytes.len), .big);
    try list.appendSlice(alloc, &len);
    try list.appendSlice(alloc, bytes);
}

const WireInput = struct { source: []const u8, table_id: []const u8, key: []const u8, revision: []const u8, row_digest: ?[]const u8 = null };
const WireQuery = struct { source: []const u8, table_id: []const u8, query_identity: []const u8, member_count: u32, membership: []const u8, complete: bool };
const WireTuple = struct { spec: []const u8, tuple: []const u8, residual: []const u8 };
const WireIntent = struct {
    statement_coverage: ?bool = null,
    output_digest: []const u8,
    generation: u64,
    config_digest: []const u8,
    tuples: []const WireTuple,
    input_fingerprint: []const u8,
    frontier: []const u8,
    inherited_source_table_ids: ?[]const []const u8 = null,
    inherited_rows: ?[]const BoundSourceRow.Wire = null,
    producer_recipe: []const u8,
    published_at_ms: i64,
    inputs: []const WireInput,
    queries: []const WireQuery,
    absent: []const WireInput,
    retain_versions: u32,
    snapshot: bool,
    refresh_due_ms: u64,
};

fn hexOf(a: Allocator, d: []const u8) ![]const u8 {
    return std.fmt.allocPrint(a, "{x}", .{d});
}

fn digestOf(hex: []const u8) !Digest {
    var out: Digest = undefined;
    if (hex.len != 64) return error.InvalidContextIntent;
    _ = std.fmt.hexToBytes(&out, hex) catch return error.InvalidContextIntent;
    return out;
}

/// Plan the intent for `output_digest` (pivot carriers expanded against the
/// leader's pivots, so replicas promote plain tuples).
pub fn planPublishIntent(alloc: Allocator, reader: Reader, plan: *Plan, doc_key: []const u8, artifact: []const u8, output_digest: Digest, input: PublishInput) !void {
    if (input.statement_coverage and !input.record_publication_audience) return error.InvalidContextIntent;
    if (hasRowDigests(input.absent) or (hasRowDigests(input.inputs) and !input.record_publication_audience)) return error.InvalidContextIntent;
    if (input.inherited_source_table_ids.len != 0) {
        if (!input.record_publication_audience) return error.InvalidDependencyState;
        for (input.inherited_source_table_ids) |identity| try validateInheritedAudienceIdentity(identity);
    }
    try validateInheritedRows(input.inherited_rows, input.inherited_source_table_ids);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const tuples = try expandPivotTuplesAlloc(a, reader, plan, input.tuples);
    const wire_tuples = try a.alloc(WireTuple, tuples.len);
    for (tuples, wire_tuples) |t, *w| w.* = .{ .spec = try hexOf(a, &t.spec), .tuple = try hexOf(a, &t.tuple), .residual = t.residual };
    const Conv = struct {
        fn inputs(ca: Allocator, list: []const ManifestInput) ![]WireInput {
            const out = try ca.alloc(WireInput, list.len);
            for (list, out) |m, *w| w.* = .{
                .source = m.source,
                .table_id = m.table_id,
                .key = m.key,
                .revision = try hexOf(ca, &m.revision),
                .row_digest = if (m.row_digest) |digest| try hexOf(ca, &digest) else null,
            };
            return out;
        }
    };
    const queries = try a.alloc(WireQuery, input.queries.len);
    for (input.queries, queries) |q, *w| w.* = .{ .source = q.source, .table_id = q.table_id, .query_identity = try hexOf(a, &q.query_identity), .member_count = q.member_count, .membership = try hexOf(a, &q.membership), .complete = q.complete };
    const wire_rows = try a.alloc(BoundSourceRow.Wire, input.inherited_rows.len);
    for (input.inherited_rows, wire_rows) |row, *wire| wire.* = .fromBound(row);
    const intent = WireIntent{
        .output_digest = try hexOf(a, &output_digest),
        .generation = input.capture.generation,
        .config_digest = try hexOf(a, &input.capture.config_digest),
        .tuples = wire_tuples,
        .input_fingerprint = try hexOf(a, &input.input_fingerprint),
        .frontier = input.frontier,
        .inherited_source_table_ids = if (input.inherited_source_table_ids.len != 0) input.inherited_source_table_ids else null,
        .inherited_rows = if (wire_rows.len != 0) wire_rows else null,
        .statement_coverage = if (input.statement_coverage) true else null,
        .producer_recipe = input.producer_recipe,
        .published_at_ms = input.published_at_ms,
        .inputs = try Conv.inputs(a, input.inputs),
        .queries = queries,
        .absent = try Conv.inputs(a, input.absent),
        .retain_versions = input.retain_versions,
        .snapshot = input.snapshot,
        .refresh_due_ms = input.refresh_due_ms,
    };
    const encoded = try std.json.Stringify.valueAlloc(plan.alloc, intent, .{ .emit_null_optional_fields = false });
    errdefer plan.alloc.free(encoded);
    const key = try intentKeyAlloc(plan.alloc, doc_key, artifact);
    errdefer plan.alloc.free(key);
    try plan.putOwned(key, encoded);
}

/// Shared by producer tokens and ordered intent promotion.
pub fn contextExecutionIdentity(fingerprint: *const Digest) Digest {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly-context-sources-execution-v1\x00");
    hash.update(fingerprint);
    var out: Digest = undefined;
    hash.final(&out);
    return out;
}

pub const Promotion = enum { none, ordinary, inherited };

/// Promote the intent for `(doc_key, artifact)` when it was recorded for
/// exactly `output_digest` (inside the publication's apply). A superseded
/// generation drops the intent without publishing: the invalidation that
/// superseded it already re-queued the document.
pub fn planPromoteIntent(alloc: Allocator, reader: Reader, plan: *Plan, doc_key: []const u8, artifact: []const u8, output_digest: Digest, bind_output: bool, record_audience: bool, execution_identity: ?Digest) !Promotion {
    const key = try intentKeyAlloc(alloc, doc_key, artifact);
    defer alloc.free(key);
    const raw = (try reader.get(alloc, key)) orelse return .none;
    defer alloc.free(raw);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const intent = record_reader.parseFromSliceLeaky(WireIntent, a, raw, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => {
            try plan.delete(key);
            return .none;
        },
    };
    if (!std.mem.eql(u8, &(try digestOf(intent.output_digest)), &output_digest)) return .none;
    const input_fingerprint = try digestOf(intent.input_fingerprint);
    const inherited = intent.inherited_source_table_ids orelse &.{};
    const inherited_rows = if (intent.inherited_rows) |rows| try decodeInheritedRows(a, rows, inherited) else &.{};
    var row_digests = false;
    for (intent.absent) |input| if (input.row_digest != null) return error.InvalidContextIntent;
    for (intent.inputs) |input| if (input.row_digest != null) {
        row_digests = true;
        break;
    };
    if ((row_digests or inherited_rows.len != 0) and (!bind_output or !record_audience)) return error.InvalidContextIntent;
    if (intent.statement_coverage) |covered| {
        if (!covered or !bind_output or !record_audience) return error.InvalidContextIntent;
    }
    const requires_exact_replay = inherited.len != 0 or row_digests or intent.statement_coverage != null;
    if (requires_exact_replay) {
        // A newer resolution may generate the very same output bytes while
        // using a different set of sources. Only its own token can consume it.
        const identity = execution_identity orelse return error.EnrichmentSourceChanged;
        if (!std.mem.eql(u8, &identity, &contextExecutionIdentity(&input_fingerprint))) return error.EnrichmentSourceChanged;
    }
    try plan.delete(key);
    const tuples = try a.alloc(ctx.SubscriptionTuple, intent.tuples.len);
    for (intent.tuples, tuples) |w, *t| t.* = .{ .spec = try digestOf(w.spec), .tuple = try digestOf(w.tuple), .residual = w.residual };
    const Conv = struct {
        fn inputs(ca: Allocator, list: []const WireInput) ![]ManifestInput {
            const out = try ca.alloc(ManifestInput, list.len);
            for (list, out) |w, *m| m.* = .{
                .source = w.source,
                .table_id = w.table_id,
                .key = w.key,
                .revision = try digestOf(w.revision),
                .row_digest = if (w.row_digest) |digest| try digestOf(digest) else null,
            };
            return out;
        }
    };
    const queries = try a.alloc(ManifestQuery, intent.queries.len);
    for (intent.queries, queries) |w, *q| q.* = .{ .source = w.source, .table_id = w.table_id, .query_identity = try digestOf(w.query_identity), .member_count = w.member_count, .membership = try digestOf(w.membership), .complete = w.complete };
    _ = planPublish(alloc, reader, plan, doc_key, artifact, .{
        .capture = .{ .generation = intent.generation, .config_digest = try digestOf(intent.config_digest) },
        .tuples = tuples,
        .input_fingerprint = input_fingerprint,
        .frontier = intent.frontier,
        .inherited_source_table_ids = inherited,
        .inherited_rows = inherited_rows,
        .producer_recipe = intent.producer_recipe,
        .published_at_ms = intent.published_at_ms,
        .inputs = try Conv.inputs(a, intent.inputs),
        .queries = queries,
        .absent = try Conv.inputs(a, intent.absent),
        .retain_versions = intent.retain_versions,
        .output_digest = if (bind_output) output_digest else null,
        .record_publication_audience = record_audience,
        .statement_coverage = intent.statement_coverage orelse false,
        .snapshot = intent.snapshot,
        .refresh_due_ms = intent.refresh_due_ms,
    }) catch |err| switch (err) {
        error.DependencyGenerationSuperseded => return .none,
        else => return err,
    };
    return if (requires_exact_replay) .inherited else .ordinary;
}

pub const PublishResult = struct {
    version: u64,
};

/// Fence on the captured generation, mark the artifact current, replace the
/// subscription set with exactly the tuples now bound, and (for a new output
/// version) append an immutable manifest plus its impact hints while pruning
/// versions beyond retention.
pub fn planPublish(alloc: Allocator, reader: Reader, plan: *Plan, doc_key: []const u8, artifact: []const u8, raw_input: PublishInput) !PublishResult {
    var pivot_arena = std.heap.ArenaAllocator.init(alloc);
    defer pivot_arena.deinit();
    var input = raw_input;
    const scratch = pivot_arena.allocator();
    input.tuples = try canonicalTuples(scratch, try expandPivotTuplesAlloc(scratch, reader, plan, raw_input.tuples), .first);
    var state = (try loadState(alloc, reader, plan, doc_key, artifact)) orelse return error.DependencyGenerationSuperseded;
    defer state.deinit(alloc);
    if (state.generation != input.capture.generation or
        !std.mem.eql(u8, &state.config_digest, &input.capture.config_digest))
        return error.DependencyGenerationSuperseded;

    // Both sets are sorted. Visit each subscription at most once.
    var current = ctx.TupleCursor{ .remaining = input.tuples };
    for (state.tuples) |old| {
        if (current.contains(old)) continue;
        try plan.deleteOwned(try subscriptionKeyAlloc(alloc, old.spec, old.tuple, artifact, doc_key));
    }
    for (input.tuples) |t| try putSubscriptionValue(alloc, reader, plan, t, artifact, doc_key);

    var version = state.published_version;
    if (input.new_version or version == 0) {
        if (input.inherited_source_table_ids.len != 0 and (!input.record_publication_audience or input.output_digest == null))
            return error.InvalidDependencyState;
        if (input.record_publication_audience) {
            if (input.output_digest == null) return error.InvalidDependencyState;
            try planPublicationAudience(alloc, reader, plan, artifact, input.frontier, input.inherited_source_table_ids, input.statement_coverage);
        }
        version += 1;
        {
            const manifest = try encodeManifestAlloc(alloc, .{
                .version = version,
                .generation = state.generation,
                .input_fingerprint = input.input_fingerprint,
                .config_digest = input.capture.config_digest,
                .producer_recipe = input.producer_recipe,
                .output_digest = input.output_digest,
                .frontier = input.frontier,
                .inherited_source_table_ids = input.inherited_source_table_ids,
                .inherited_rows = input.inherited_rows,
                .published_at_ms = input.published_at_ms,
                .inputs = input.inputs,
                .queries = input.queries,
                .absent = input.absent,
            });
            errdefer alloc.free(manifest);
            const hkey = try historyKeyAlloc(alloc, doc_key, artifact, version);
            errdefer alloc.free(hkey);
            try plan.putOwned(hkey, manifest);
        }
        for (input.inputs) |in| {
            const ikey = try impactKeyAlloc(alloc, in.table_id, in.key, in.revision, artifact, doc_key, version);
            try plan.putOwnedKey(ikey, "");
        }
        const retain = @max(input.retain_versions, 1);
        if (version > retain) try planDropVersion(alloc, reader, plan, doc_key, artifact, version - retain);
    }

    if (input.refresh_due_ms != 0) try planQueueDebounced(plan, input.refresh_due_ms, artifact, doc_key);
    const next = State{
        .generation = state.generation,
        .published_generation = state.generation,
        .published_version = version,
        .freshness = if (input.snapshot) .unverified else .current,
        .rebuild_queued = false,
        .validated_at_ms = @intCast(@max(input.published_at_ms, 0)),
        .input_fingerprint = input.input_fingerprint,
        .config_digest = input.capture.config_digest,
        .frontier = input.frontier,
        .tuples = input.tuples,
    };
    try storeState(plan, doc_key, artifact, next);
    return .{ .version = version };
}

/// Record a failed (or budget-refused) rebuild. The last successful artifact
/// stays retained but is reported as failed rather than current; the
/// subscriptions registered for the attempt remain so a later input change
/// retries it.
pub fn planFailure(alloc: Allocator, reader: Reader, plan: *Plan, doc_key: []const u8, artifact: []const u8, capture: Capture, failure: []const u8) !void {
    var state = (try loadState(alloc, reader, plan, doc_key, artifact)) orelse return;
    defer state.deinit(alloc);
    if (state.generation != capture.generation) return error.DependencyGenerationSuperseded;
    const previous = state.failure;
    defer state.failure = previous;
    state.failure = failure[0..@min(failure.len, 512)];
    const previous_freshness = state.freshness;
    defer state.freshness = previous_freshness;
    state.freshness = .failed;
    const previous_queued = state.rebuild_queued;
    defer state.rebuild_queued = previous_queued;
    state.rebuild_queued = false;
    try storeState(plan, doc_key, artifact, state);
}

fn planDropVersion(alloc: Allocator, reader: Reader, plan: *Plan, doc_key: []const u8, artifact: []const u8, version: u64) !void {
    const hkey = try historyKeyAlloc(alloc, doc_key, artifact, version);
    defer alloc.free(hkey);
    const raw = (try reader.get(alloc, hkey)) orelse return;
    defer alloc.free(raw);
    var manifest = decodeManifestAlloc(alloc, raw) catch |err| switch (err) {
        error.InvalidDependencyState => return plan.delete(hkey),
        else => return err,
    };
    defer manifest.deinit();
    if (manifest.value().object.get("inputs")) |inputs| if (inputs == .array) for (inputs.array.items) |item| {
        if (item != .object) continue;
        const t = item.object.get("table_id") orelse continue;
        const k = item.object.get("key") orelse continue;
        const r = item.object.get("revision") orelse continue;
        if (t != .string or k != .string or r != .string) continue;
        const revision = parseRevision(r.string) orelse continue;
        try plan.deleteOwned(try impactKeyAlloc(alloc, t.string, k.string, revision, artifact, doc_key, version));
    };
    try plan.delete(hkey);
}

pub fn parseRevision(text: []const u8) ?Digest {
    const hex = if (std.mem.startsWith(u8, text, "sha256:")) text[7..] else text;
    if (hex.len != 64) return null;
    var out: Digest = undefined;
    _ = std.fmt.hexToBytes(&out, hex) catch return null;
    return out;
}

pub fn manifestRowDigest(input: std.json.Value) !?Digest {
    if (input != .object) return error.InvalidDependencyState;
    const value = input.object.get("row_digest") orelse return null;
    if (value != .string or !std.mem.startsWith(u8, value.string, "sha256:")) return error.InvalidDependencyState;
    return parseRevision(value.string) orelse return error.InvalidDependencyState;
}

fn hasManifestRowDigests(manifest: std.json.ObjectMap) !bool {
    var has_digests = false;
    inline for (.{ "inputs", "absent" }) |field| {
        const inputs = manifest.get(field) orelse return error.InvalidDependencyState;
        if (inputs != .array) return error.InvalidDependencyState;
        for (inputs.array.items) |input| {
            if (try manifestRowDigest(input) != null) {
                if (comptime std.mem.eql(u8, field, "absent")) return error.InvalidDependencyState;
                has_digests = true;
            }
        }
    }
    return has_digests;
}

pub const ManifestEvidence = struct {
    direct_rows: bool,
    inherited_rows: bool,

    pub fn hasRows(self: ManifestEvidence) bool {
        return self.direct_rows or self.inherited_rows;
    }
};

pub fn manifestEvidence(a: Allocator, manifest: std.json.ObjectMap) !ManifestEvidence {
    const version = manifest.get("format") orelse return error.InvalidDependencyState;
    if (version != .integer) return error.InvalidDependencyState;
    const direct_rows = try hasManifestRowDigests(manifest);
    const inherited = manifest.get("inherited_source_table_ids");
    const rows = manifest.get("inherited_rows");
    switch (version.integer) {
        manifest_format => if (inherited != null or direct_rows or rows != null) return error.InvalidDependencyState,
        manifest_format_with_inherited_audience => if (inherited == null or direct_rows or rows != null) return error.InvalidDependencyState,
        manifest_format_with_row_digests => if (!direct_rows or rows != null) return error.InvalidDependencyState,
        manifest_format_with_inherited_rows => if (inherited == null or rows == null) return error.InvalidDependencyState,
        else => return error.InvalidDependencyState,
    }
    if (inherited) |ids| {
        if (ids != .array or ids.array.items.len == 0) return error.InvalidDependencyState;
        for (ids.array.items) |id| {
            if (id != .string) return error.InvalidDependencyState;
            try validateInheritedAudienceIdentity(id.string);
        }
    }
    if (rows != null) {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        _ = try manifestInheritedRowsAlloc(arena.allocator(), manifest);
    }
    return .{ .direct_rows = direct_rows, .inherited_rows = rows != null };
}

/// A legacy search could execute SQL or Cypher and record just the
/// hydration table. A current declaration is evidence about that output
/// only if it is the one committed by the manifest. The selector markers
/// themselves are checked by each consumer, independently of this test.
pub fn requiresUnqualifiedStatementRead(a: Allocator, manifest: std.json.ObjectMap, declaration: ?*const ctx.Config) !bool {
    const queries = manifest.get("queries") orelse return error.InvalidDependencyState;
    if (queries != .array) return error.InvalidDependencyState;
    if (queries.array.items.len == 0) return false;
    if (manifest.get("inherited_source_table_ids")) |ids| {
        if (ids != .array) return error.InvalidDependencyState;
        for (ids.array.items) |id| {
            if (id != .string) return error.InvalidDependencyState;
            if (StatementAudience.matches(id.string)) {
                try StatementAudience.validateIdentity(id.string);
                return false;
            }
        }
    }
    for (queries.array.items) |query| {
        if (query != .object) return error.InvalidDependencyState;
        const complete = query.object.get("complete") orelse break;
        if (complete != .bool) return error.InvalidDependencyState;
        if (!complete.bool) break;
    } else return false; // Statement searches never attest exhaustiveness.
    const cfg = declaration orelse return true;
    const recorded = parseRevision(try proofString(manifest, "config_digest")) orelse return error.InvalidDependencyState;
    if (!std.mem.eql(u8, &recorded, &cfg.digest())) return true;
    for (cfg.sources) |source| {
        if (source.kind != .search or source.search.request.len == 0) continue;
        const shape = try ctx.boundRequestShape(a, source.search.request);
        if (shape.sql or shape.cypher) return true;
    }
    return false;
}

/// Read exactly the canonical inherited scope. Strings borrow the parsed
/// manifest or the caller's arena.
pub fn manifestInheritedRowsAlloc(a: Allocator, manifest: std.json.ObjectMap) ![]const BoundSourceRow {
    const value = manifest.get("inherited_rows") orelse return &.{};
    const inherited = manifest.get("inherited_source_table_ids") orelse return error.InvalidDependencyState;
    if (value != .array or value.array.items.len == 0 or value.array.items.len > max_inherited_rows or
        inherited != .array or inherited.array.items.len > value.array.items.len)
        return error.InvalidDependencyState;
    const out = manifest.get("output_digest") orelse return error.InvalidDependencyState;
    if (out != .string or !std.mem.startsWith(u8, out.string, "sha256:") or parseRevision(out.string) == null)
        return error.InvalidDependencyState;
    const identities = try a.alloc([]const u8, inherited.array.items.len);
    for (inherited.array.items, identities) |id, *entry| {
        if (id != .string) return error.InvalidDependencyState;
        entry.* = id.string;
    }
    const wire = record_reader.parseFromValueLeaky([]const BoundSourceRow.Wire, a, value, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidDependencyState,
    };
    return decodeInheritedRows(a, wire, identities);
}

pub const InvalidationTarget = struct {
    artifact: []const u8,
    doc_key: []const u8,
};

pub const Invalidated = struct {
    artifact: []u8,
    doc_key: []u8,
    /// Freshly marked stale by this change (false when already stale).
    newly_stale: bool,
};

pub const Relevance = struct {
    ptr: *anyopaque,
    relevant_fn: *const fn (ptr: *anyopaque, artifact: []const u8, residual: []const u8) anyerror!bool,
};

pub const InvalidateOptions = struct {
    source: []const u8,
    change: ctx.ChangeKind,
    table_id: []const u8,
    key: []const u8,
    /// Manual refresh only marks stale; background also queues a rebuild.
    queue_rebuild: bool = true,
    /// Restrict to documents inside this shard's range (lower inclusive,
    /// upper exclusive, empty = unbounded) so foreign hints left behind by a
    /// split are ignored.
    range_lower: []const u8 = "",
    range_upper: []const u8 = "",
    /// Resume after this subscription key (exclusive). Empty starts at the
    /// tuple prefix.
    resume_after: []const u8 = "",
    max_targets: usize = 1024,
    /// Per-subscriber filter over the subscription value (residual
    /// parameters). Subscribers it rejects are not invalidated.
    relevance: ?Relevance = null,
};

pub const InvalidatePage = struct {
    targets: std.ArrayListUnmanaged(Invalidated) = .empty,
    /// Non-null when the page budget stopped the scan; pass as `resume_after`.
    resume_after: ?[]u8 = null,
    /// Subscription hints examined (each costs at most a state read and one
    /// effect), counted against the caller's page budget.
    visited: usize = 0,

    pub fn deinit(self: *InvalidatePage, alloc: Allocator) void {
        for (self.targets.items) |t| {
            alloc.free(t.artifact);
            alloc.free(t.doc_key);
        }
        self.targets.deinit(alloc);
        if (self.resume_after) |r| alloc.free(r);
        self.* = undefined;
    }
};

/// Invalidate every dependent subscribed to `(spec, tuple)`, bounded by
/// `max_targets` per page. Each confirmed dependent's generation advances,
/// its freshness becomes stale with a bounded reason, and stale hints (the
/// authoritative state no longer lists the tuple) are deleted.
pub fn planInvalidateTuple(
    alloc: Allocator,
    reader: Reader,
    plan: *Plan,
    spec: Digest,
    tuple: Digest,
    options: InvalidateOptions,
) !InvalidatePage {
    const prefix = subscriptionTuplePrefix(spec, tuple);
    return planInvalidateRange(alloc, reader, plan, &prefix, spec, tuple, options);
}

/// Spec-wide invalidation for a row whose tuple expansion overflowed.
pub fn planInvalidateSpec(alloc: Allocator, reader: Reader, plan: *Plan, spec: Digest, options: InvalidateOptions) !InvalidatePage {
    const prefix = subscriptionSpecPrefix(spec);
    return planInvalidateRange(alloc, reader, plan, &prefix, spec, null, options);
}

fn planInvalidateRange(
    alloc: Allocator,
    reader: Reader,
    plan: *Plan,
    prefix: []const u8,
    spec: Digest,
    tuple: ?Digest,
    options: InvalidateOptions,
) !InvalidatePage {
    _ = spec;
    _ = tuple;
    if (options.max_targets == 0) return error.InvalidArgument;
    var page = InvalidatePage{};
    errdefer page.deinit(alloc);
    const upper = try prefixUpperAlloc(alloc, prefix);
    defer alloc.free(upper);
    const lower = if (options.resume_after.len != 0) try std.mem.concat(alloc, u8, &.{ options.resume_after, "\x00" }) else try alloc.dupe(u8, prefix);
    defer alloc.free(lower);

    var hints = std.ArrayListUnmanaged([]u8).empty;
    var values = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (hints.items) |h| alloc.free(h);
        hints.deinit(alloc);
        for (values.items) |v| alloc.free(v);
        values.deinit(alloc);
    }
    const Collect = struct {
        alloc: Allocator,
        hints: *std.ArrayListUnmanaged([]u8),
        values: *std.ArrayListUnmanaged([]u8),
        limit: usize,
        fn visit(p: *anyopaque, key: []const u8, value: []const u8) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(p));
            try self.hints.append(self.alloc, try self.alloc.dupe(u8, key));
            try self.values.append(self.alloc, try self.alloc.dupe(u8, value));
            return self.hints.items.len <= self.limit;
        }
    };
    var collect = Collect{ .alloc = alloc, .hints = &hints, .values = &values, .limit = options.max_targets };
    try reader.scan(lower, upper, .{ .ptr = &collect, .visit_fn = Collect.visit });
    const more = hints.items.len > options.max_targets;
    const visible = if (more) hints.items[0..options.max_targets] else hints.items;
    page.visited = visible.len;

    for (visible, values.items[0..visible.len]) |hint_key, hint_value| {
        var hint = (try parseSubscriptionKeyAlloc(alloc, hint_key)) orelse {
            try plan.delete(hint_key);
            continue;
        };
        defer hint.deinit(alloc);
        if (!inRange(hint.doc_key, options.range_lower, options.range_upper)) continue;
        var state = (try loadState(alloc, reader, plan, hint.doc_key, hint.artifact)) orelse {
            try plan.delete(hint_key);
            continue;
        };
        defer state.deinit(alloc);
        if (!state.hasTuple(.{ .spec = hint.spec, .tuple = hint.tuple })) {
            try plan.delete(hint_key);
            continue;
        }
        if (options.relevance) |filter| if (!try filter.relevant_fn(filter.ptr, hint.artifact, hint_value)) continue;
        const newly_stale = try applyInvalidation(alloc, plan, hint.doc_key, hint.artifact, &state, options);
        const artifact = try alloc.dupe(u8, hint.artifact);
        errdefer alloc.free(artifact);
        const doc_key = try alloc.dupe(u8, hint.doc_key);
        errdefer alloc.free(doc_key);
        try page.targets.append(alloc, .{ .artifact = artifact, .doc_key = doc_key, .newly_stale = newly_stale });
    }
    if (more) page.resume_after = try alloc.dupe(u8, visible[visible.len - 1]);
    return page;
}

/// Invalidate one known dependent directly (upstream artifact refresh,
/// administrative refresh, or access revocation).
pub fn planInvalidateDocument(alloc: Allocator, reader: Reader, plan: *Plan, doc_key: []const u8, artifact: []const u8, options: InvalidateOptions) !bool {
    var state = (try loadState(alloc, reader, plan, doc_key, artifact)) orelse return false;
    defer state.deinit(alloc);
    _ = try applyInvalidation(alloc, plan, doc_key, artifact, &state, options);
    return true;
}

fn applyInvalidation(alloc: Allocator, plan: *Plan, doc_key: []const u8, artifact: []const u8, state: *State, options: InvalidateOptions) !bool {
    const newly_stale = state.freshness == .current or state.freshness == .pending or state.freshness == .unverified;
    var reasons = std.ArrayListUnmanaged(Reason).empty;
    defer reasons.deinit(alloc);
    try reasons.appendSlice(alloc, state.reasons);
    var dropped = state.dropped_reasons;
    var duplicate = false;
    for (state.reasons) |r| {
        if (std.mem.eql(u8, r.source, options.source) and r.change == options.change and
            std.mem.eql(u8, r.table_id, options.table_id) and std.mem.eql(u8, r.key, options.key)) duplicate = true;
    }
    if (!duplicate) {
        if (reasons.items.len < max_reasons) {
            try reasons.append(alloc, .{ .source = options.source, .change = options.change, .table_id = options.table_id, .key = options.key });
        } else dropped +|= 1;
    }
    var next = state.*;
    next.generation = state.generation + 1;
    next.freshness = if (state.freshness == .pending) .pending else .stale;
    next.rebuild_queued = state.rebuild_queued or options.queue_rebuild;
    next.reasons = reasons.items;
    next.dropped_reasons = dropped;
    try storeState(plan, doc_key, artifact, next);
    return newly_stale;
}

/// Remove all live dependency state for `(doc, artifact)`: the state record,
/// its subscription hints, and (when `erase_history`) every retained manifest
/// and impact hint. Used when the dependent row or the enrichment is deleted.
pub fn planCleanup(alloc: Allocator, reader: Reader, plan: *Plan, doc_key: []const u8, artifact: []const u8, erase_history: bool) !void {
    if (try loadState(alloc, reader, plan, doc_key, artifact)) |loaded| {
        var state = loaded;
        defer state.deinit(alloc);
        for (state.tuples) |t| try plan.deleteOwned(try subscriptionKeyAlloc(alloc, t.spec, t.tuple, artifact, doc_key));
        if (erase_history) {
            var v: u64 = state.published_version;
            const floor = if (v > default_retain_versions * 4) v - default_retain_versions * 4 else 0;
            while (v > floor) : (v -= 1) try planDropVersion(alloc, reader, plan, doc_key, artifact, v);
        }
    }
    try plan.deleteOwned(try stateKeyAlloc(alloc, doc_key, artifact));
}

pub fn inRange(doc_key: []const u8, lower: []const u8, upper: []const u8) bool {
    if (lower.len != 0 and std.mem.lessThan(u8, doc_key, lower)) return false;
    if (upper.len != 0 and !std.mem.lessThan(u8, doc_key, upper)) return false;
    return true;
}

// ---------------------------------------------------------------------------
// Queries
// ---------------------------------------------------------------------------

pub const ImpactRow = struct {
    artifact: []u8,
    doc_key: []u8,
    version: u64,
    revision: Digest,
    /// The version is the artifact's latest publication.
    current_version: bool,
    freshness: Freshness,
    manifest: ?[]u8 = null,

    pub fn deinit(self: *ImpactRow, alloc: Allocator) void {
        alloc.free(self.artifact);
        alloc.free(self.doc_key);
        if (self.manifest) |raw| alloc.free(raw);
        self.* = undefined;
    }
};

pub const ImpactPage = struct {
    rows: std.ArrayListUnmanaged(ImpactRow) = .empty,
    resume_after: ?[]u8 = null,
    /// Hint rows examined (budget accounting, includes skipped stale hints).
    examined: usize = 0,
    evidence_truncated: bool = false,

    pub fn deinit(self: *ImpactPage, alloc: Allocator) void {
        for (self.rows.items) |*r| r.deinit(alloc);
        self.rows.deinit(alloc);
        if (self.resume_after) |r| alloc.free(r);
        self.* = undefined;
    }
};

/// Direct reverse lineage: retained artifact versions whose manifests
/// consumed `(table_id, key[, revision])`. Hints are confirmed against the
/// manifest so retention cleanup racing with a lookup can only omit a
/// version that no longer exists, never fabricate one.
pub fn queryImpact(
    alloc: Allocator,
    reader: Reader,
    table_id: []const u8,
    input_key: []const u8,
    revision: ?Digest,
    resume_after: []const u8,
    limit: usize,
    range_lower: []const u8,
    range_upper: []const u8,
) !ImpactPage {
    return queryImpactWithEvidence(alloc, reader, table_id, input_key, revision, resume_after, limit, range_lower, range_upper, null);
}

/// Retain the exact manifest already read to confirm the reverse index hint.
/// The optional byte budget bounds materialization before serialization.
pub fn queryImpactWithEvidence(
    alloc: Allocator,
    reader: Reader,
    table_id: []const u8,
    input_key: []const u8,
    revision: ?Digest,
    resume_after: []const u8,
    limit: usize,
    range_lower: []const u8,
    range_upper: []const u8,
    manifest_budget: ?usize,
) !ImpactPage {
    if (limit == 0) return error.InvalidArgument;
    var remaining = manifest_budget;
    var page = ImpactPage{};
    errdefer page.deinit(alloc);
    const prefix = try impactInputPrefixAlloc(alloc, table_id, input_key, revision);
    defer alloc.free(prefix);
    const upper = try prefixUpperAlloc(alloc, prefix);
    defer alloc.free(upper);
    const lower = if (resume_after.len != 0) try std.mem.concat(alloc, u8, &.{ resume_after, "\x00" }) else try alloc.dupe(u8, prefix);
    defer alloc.free(lower);
    var keys = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (keys.items) |k| alloc.free(k);
        keys.deinit(alloc);
    }
    const Collect = struct {
        alloc: Allocator,
        keys: *std.ArrayListUnmanaged([]u8),
        limit: usize,
        fn visit(p: *anyopaque, key: []const u8, _: []const u8) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(p));
            const owned = try self.alloc.dupe(u8, key);
            self.keys.append(self.alloc, owned) catch |err| {
                self.alloc.free(owned);
                return err;
            };
            return self.keys.items.len <= self.limit;
        }
    };
    var collect = Collect{ .alloc = alloc, .keys = &keys, .limit = limit };
    try reader.scan(lower, upper, .{ .ptr = &collect, .visit_fn = Collect.visit });
    const more = keys.items.len > limit;
    const visible = if (more) keys.items[0..limit] else keys.items;
    for (visible) |key| {
        page.examined += 1;
        var hint = (try parseImpactKeyAlloc(alloc, key)) orelse continue;
        defer hint.deinit(alloc);
        if (!inRange(hint.doc_key, range_lower, range_upper)) continue;
        const hkey = try historyKeyAlloc(alloc, hint.doc_key, hint.artifact, hint.version);
        defer alloc.free(hkey);
        const raw = (try reader.get(alloc, hkey)) orelse continue;
        var own_raw = true;
        defer if (own_raw) alloc.free(raw);
        var manifest = decodeManifestAlloc(alloc, raw) catch |err| switch (err) {
            error.InvalidDependencyState => continue,
            else => return err,
        };
        defer manifest.deinit();
        if (!manifest.consumed(table_id, input_key, hint.revision)) continue;
        if (remaining) |*bytes| {
            const object = manifest.value().object;
            if (object.contains("inherited_rows")) {
                const evidence = try manifestEvidence(alloc, object);
                if (!try manifestAudienceQualified(alloc, reader, hint.artifact, object, evidence)) {
                    page.evidence_truncated = true;
                    continue;
                }
            }
            if (raw.len > bytes.*) {
                page.evidence_truncated = true;
                break;
            }
            bytes.* -= raw.len;
        }
        var state = try loadState(alloc, reader, null, hint.doc_key, hint.artifact);
        defer if (state) |*s| s.deinit(alloc);
        const artifact = try alloc.dupe(u8, hint.artifact);
        errdefer alloc.free(artifact);
        const doc_key = try alloc.dupe(u8, hint.doc_key);
        errdefer alloc.free(doc_key);
        try page.rows.append(alloc, .{
            .artifact = artifact,
            .doc_key = doc_key,
            .version = hint.version,
            .revision = hint.revision,
            .current_version = if (state) |s| s.published_version == hint.version else false,
            .freshness = if (state) |s| s.freshness else .stale,
            .manifest = if (manifest_budget != null) raw else null,
        });
        own_raw = manifest_budget == null;
    }
    if (more) page.resume_after = try alloc.dupe(u8, visible[visible.len - 1]);
    return page;
}

pub const LiveDependent = struct {
    artifact: []u8,
    doc_key: []u8,
};

/// Live dependents of a subscription tuple, confirmed against authoritative
/// state. These are rebuild *candidates*, distinct from historical lineage.
pub fn liveDependentsAlloc(alloc: Allocator, reader: Reader, spec: Digest, tuple: Digest, limit: usize) ![]LiveDependent {
    var out = std.ArrayListUnmanaged(LiveDependent).empty;
    errdefer {
        for (out.items) |d| {
            alloc.free(d.artifact);
            alloc.free(d.doc_key);
        }
        out.deinit(alloc);
    }
    const prefix = subscriptionTuplePrefix(spec, tuple);
    var keys = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (keys.items) |k| alloc.free(k);
        keys.deinit(alloc);
    }
    const Collect = struct {
        alloc: Allocator,
        keys: *std.ArrayListUnmanaged([]u8),
        limit: usize,
        fn visit(p: *anyopaque, key: []const u8, _: []const u8) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(p));
            const owned = try self.alloc.dupe(u8, key);
            self.keys.append(self.alloc, owned) catch |err| {
                self.alloc.free(owned);
                return err;
            };
            return self.keys.items.len < self.limit;
        }
    };
    var collect = Collect{ .alloc = alloc, .keys = &keys, .limit = limit };
    try reader.scanPrefix(alloc, &prefix, .{ .ptr = &collect, .visit_fn = Collect.visit });
    for (keys.items) |key| {
        var hint = (try parseSubscriptionKeyAlloc(alloc, key)) orelse continue;
        var keep = false;
        defer if (!keep) hint.deinit(alloc);
        var state = (try loadState(alloc, reader, null, hint.doc_key, hint.artifact)) orelse continue;
        defer state.deinit(alloc);
        if (!state.hasTuple(.{ .spec = hint.spec, .tuple = hint.tuple })) continue;
        try out.append(alloc, .{ .artifact = hint.artifact, .doc_key = hint.doc_key });
        keep = true;
    }
    return try out.toOwnedSlice(alloc);
}

/// Kind byte following the document component of a document-scoped key
/// (`user_namespace`, escaped document key, terminator, kind), or null for
/// any other key. Dependency state, lineage history, and change shadows are
/// document-scoped; documents and their artifacts use other kinds.
pub fn docScopedKind(key: []const u8) ?u8 {
    if (key.len < 4 or key[0] != user_namespace) return null;
    var i: usize = 1;
    while (i + 1 < key.len) {
        if (key[i] == 0) {
            if (key[i + 1] == 0) return if (i + 2 < key.len) key[i + 2] else null;
            i += 2;
        } else i += 1;
    }
    return null;
}

/// Restored dependency keys can outlive the producer declaration. Keep only
/// distinct names and expected membership keys, never document keys, versions or archived payloads. A
/// missing audience must be checked after the entire image has arrived.
pub const RestoredProducers = struct {
    // The flag records a missing membership proven by retained history.
    names: std.StringArrayHashMapUnmanaged(bool) = .empty,
    expected: std.StringArrayHashMapUnmanaged(usize) = .empty,
    checked: usize = 0,
    history: ?usize = null,
    name_bytes: usize = 0,
    page_bytes: usize = 1024 * 1024,

    pub fn deinit(self: *RestoredProducers, alloc: Allocator) void {
        for (self.names.keys()) |name| alloc.free(name);
        self.names.deinit(alloc);
        for (self.expected.keys()) |key| alloc.free(key);
        self.expected.deinit(alloc);
    }

    /// False leaves the key unconsumed so an unpublished store can resume
    /// from it with a fresh page. Always admit one legal name.
    pub fn observe(self: *RestoredProducers, alloc: Allocator, key: []const u8) !bool {
        self.history = null;
        if (self.name_bytes > self.page_bytes) return false;
        const keys = @import("../../internal_keys.zig");
        if (key.len < 4 or key[0] != user_namespace) return true;
        const pos = (keys.findComponentTerminator(key, 1) orelse return true) + 2;
        if (pos >= key.len) return true;
        const suffix: usize = switch (key[pos]) {
            state_kind => 0,
            history_kind => 8,
            else => return true,
        };
        const start = pos + 1;
        const end = keys.findComponentTerminator(key, start) orelse return error.InvalidDependencyState;
        if (start == end or key.len - (end + 2) != suffix) return error.InvalidDependencyState;
        const body = key[start..end];
        if (body.len + 2 + publication_audience_prefix.len + missing_restored_audience.len > 1024 * 1024)
            return error.TransactionTooLarge;
        // Common names contain no escapes. Borrow them for the lookup so
        // every repeated history version is allocation-free.
        const escaped = std.mem.indexOfScalar(u8, body, 0) != null;
        const name = if (escaped) (try decodeComponentAlloc(alloc, key, start) orelse return error.InvalidDependencyState).bytes else body;
        defer if (escaped) alloc.free(name);
        return self.observeName(alloc, name, suffix != 0);
    }

    /// Portable decoders retain output-bound manifests in a separate
    /// namespace. A declaration is unnecessary to establish restrictions.
    pub fn observeArchived(self: *RestoredProducers, alloc: Allocator, key: []const u8) !bool {
        self.history = null;
        if (self.name_bytes > self.page_bytes) return false;
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const archived = try parseArchivedLineageKey(scratch.allocator(), key);
        return self.observeName(alloc, archived.artifact, true);
    }

    fn observeName(self: *RestoredProducers, alloc: Allocator, name: []const u8, has_history: bool) !bool {
        if (self.names.getIndex(name)) |index| {
            if (has_history) self.history = index;
            return true;
        }
        if (self.names.count() != 0 and self.name_bytes + name.len + 64 > self.page_bytes) return false;
        const owned = try alloc.dupe(u8, name);
        errdefer alloc.free(owned);
        try self.names.putNoClobber(alloc, owned, false);
        if (has_history) self.history = self.names.count() - 1;
        self.name_bytes += owned.len + 64;
        return true;
    }

    pub const Binding = union(enum) { original, unbound, archive: Digest };

    // A later publication may have added some memberships. Every retained
    // version contributes its own sources, even after a producer is renamed.
    pub fn recordHistory(self: *RestoredProducers, alloc: Allocator, raw: []const u8, binding: Binding) !void {
        const index = self.history orelse return;
        if (self.names.values()[index]) return;
        var manifest = try decodeManifestAlloc(alloc, raw);
        defer manifest.deinit();
        const fields = manifest.value().object;
        const prefix = try publicationAudiencePrefixAlloc(alloc, self.names.keys()[index]);
        defer alloc.free(prefix);
        if (fields.get("frontier")) |frontier| {
            if (frontier != .string) return error.InvalidDependencyState;
            if (frontier.string.len != 0) {
                var parsed = try std.json.parseFromSlice(std.json.Value, alloc, frontier.string, .{});
                defer parsed.deinit();
                if (parsed.value != .object) return error.InvalidDependencyState;
                for (parsed.value.object.keys()) |id| try self.expectSource(alloc, index, prefix, id, binding);
            }
        }
        for ([_][]const u8{ "inputs", "absent", "queries", "inherited_source_table_ids" }) |field| {
            const items = fields.get(field) orelse continue;
            if (items != .array) return error.InvalidDependencyState;
            for (items.array.items) |item| {
                const id = if (std.mem.eql(u8, field, "inherited_source_table_ids")) item else switch (item) {
                    .object => |obj| obj.get("table_id") orelse return error.InvalidDependencyState,
                    else => return error.InvalidDependencyState,
                };
                if (id != .string) return error.InvalidDependencyState;
                try self.expectSource(alloc, index, prefix, id.string, binding);
            }
        }
    }

    fn expectSource(self: *RestoredProducers, alloc: Allocator, index: usize, prefix: []const u8, id: []const u8, binding: Binding) !void {
        const raw = try std.mem.concat(alloc, u8, &.{ prefix, id });
        defer alloc.free(raw);
        const key = switch (binding) {
            .original => raw,
            .unbound => (try unbindRestoredServerAudienceKeyAlloc(alloc, raw, "")) orelse raw,
            .archive => |digest| try rebindPublicationAudienceToArchive(alloc, raw, digest),
        };
        defer if (key.ptr != raw.ptr) alloc.free(key);
        if (self.expected.contains(key)) return;
        if (key.len > 1024 * 1024 or self.name_bytes + key.len + 64 > self.page_bytes + 16 * 1024 * 1024)
            return error.TransactionTooLarge;
        const owned = try alloc.dupe(u8, key);
        errdefer alloc.free(owned);
        try self.expected.putNoClobber(alloc, owned, index);
        self.name_bytes += key.len + 64;
    }

    /// Only use a completed immutable source. Embedded images can deliver
    /// membership keys in a later write batch than their history.
    pub fn checkHistory(self: *RestoredProducers, read: anytype) !void {
        if (self.checked == self.expected.count()) return;
        var cursor = try read.openCursor();
        defer cursor.close();
        while (self.checked < self.expected.count()) : (self.checked += 1) {
            const index = self.expected.values()[self.checked];
            if (self.names.values()[index]) continue;
            const key = self.expected.keys()[self.checked];
            const first = try cursor.seekAtOrAfter(key);
            if (first == null or !std.mem.eql(u8, first.?.key, key)) {
                self.names.values()[index] = true;
            } else if (first.?.value.len != 0) return error.InvalidDependencyState;
        }
    }

    pub fn observeFenceAlloc(self: *RestoredProducers, alloc: Allocator, read: anytype, previous: usize) !?[]u8 {
        try self.checkHistory(read);
        if (self.history) |index| {
            if (self.names.values()[index]) return try missingFenceAlloc(alloc, self.names.keys()[index]);
        }
        if (previous == self.names.count()) return null;
        var cursor = try read.openCursor();
        defer cursor.close();
        return missingAudienceFenceAlloc(alloc, &cursor, self.names.keys()[previous]);
    }
};

pub fn missingFenceAlloc(alloc: Allocator, name: []const u8) ![]u8 {
    const prefix = try publicationAudiencePrefixAlloc(alloc, name);
    defer alloc.free(prefix);
    if (prefix.len + missing_restored_audience.len > 1024 * 1024) return error.TransactionTooLarge;
    return std.mem.concat(alloc, u8, &.{ prefix, missing_restored_audience });
}

test "document-scoped kinds follow the escaped document key" {
    const alloc = testing.allocator;
    const state = try stateKeyAlloc(alloc, "doc\x00a", "brief");
    defer alloc.free(state);
    try testing.expectEqual(@as(?u8, state_kind), docScopedKind(state));
    const history = try historyKeyAlloc(alloc, "d", "brief", 3);
    defer alloc.free(history);
    try testing.expectEqual(@as(?u8, history_kind), docScopedKind(history));
    try testing.expectEqual(@as(?u8, null), docScopedKind(&familyPrefix(subscription_family)));
}

pub fn publicationAudiencePrefixAlloc(alloc: Allocator, artifact: []const u8) ![]u8 {
    var key: std.ArrayListUnmanaged(u8) = .empty;
    errdefer key.deinit(alloc);
    try key.appendSlice(alloc, &publication_audience_prefix);
    try appendComponent(&key, alloc, artifact);
    return key.toOwnedSlice(alloc);
}

/// Check the immutable source before replay can add new memberships.
/// The caller owns the returned fence key, if any.
pub fn missingAudienceFenceAlloc(alloc: Allocator, cursor: anytype, name: []const u8) !?[]u8 {
    const prefix = try publicationAudiencePrefixAlloc(alloc, name);
    defer alloc.free(prefix);
    if (prefix.len + missing_restored_audience.len > 1024 * 1024) return error.TransactionTooLarge;
    if (try cursor.seekAtOrAfter(prefix)) |first| {
        if (std.mem.startsWith(u8, first.key, prefix)) return null;
    }
    return try std.mem.concat(alloc, u8, &.{ prefix, missing_restored_audience });
}

pub fn validatePublicationAudienceEntry(key: []const u8, value: []const u8) !void {
    if (value.len != 0) return error.InvalidDependencyState;
    _ = try publicationAudienceIdentityOffset(key);
}

pub fn publicationAudienceIdentityOffset(key: []const u8) !usize {
    if (!std.mem.startsWith(u8, key, &publication_audience_prefix)) return error.InvalidDependencyState;
    const start = publication_audience_prefix.len;
    var i = start;
    while (i + 1 < key.len) : (i += 1) {
        if (key[i] != 0) continue;
        if (key[i + 1] == 0 and i != start) {
            try validatePublicationAudienceIdentity(key[i + 2 ..]);
            return i + 2;
        }
        if (key[i + 1] != 0xff) break;
        i += 1;
    }
    return error.InvalidDependencyState;
}

/// Server table IDs and statement bindings have authority only within
/// their metadata incarnation. Neither can survive a raw database import.
pub fn unbindRestoredServerAudienceKeyAlloc(alloc: Allocator, key: []const u8, value: []const u8) !?[]const u8 {
    const offset = try publicationAudienceIdentityOffset(key);
    if (value.len != 0) return error.InvalidDependencyState;
    const identity = key[offset..];
    if (parseServerTableIdentity(identity) == null and !isCoveredPublicationIdentity(identity) and !StatementAudience.matches(identity)) return null;
    const unbound = restored_audience_identity_prefix ++ "unbound:";
    if (key.len + unbound.len > 1024 * 1024) return error.TransactionTooLarge;
    return try std.mem.concat(alloc, u8, &.{ key[0..offset], unbound, identity });
}

/// Keep the original source identity under its archive's manifest digest.
/// Re-exporting a restored record preserves its original qualification scope.
pub fn rebindPublicationAudienceToArchive(alloc: Allocator, key: []const u8, manifest_digest: Digest) ![]const u8 {
    const offset = try publicationAudienceIdentityOffset(key);
    const identity = key[offset..];
    if (isUnqualifiedRestoredAudience(identity)) return key;
    const hex = std.fmt.bytesToHex(manifest_digest, .lower);
    return std.mem.concat(alloc, u8, &.{ key[0..offset], restored_audience_identity_prefix, &hex, ":", identity });
}

pub const max_server_table_identity_len = 4 + 20;

pub fn formatServerTableIdentity(buffer: *[max_server_table_identity_len]u8, table_id: u64) []const u8 {
    return std.fmt.bufPrint(buffer, "srv:{d}", .{table_id}) catch unreachable;
}

pub fn parseServerTableIdentity(identity: []const u8) ?u64 {
    if (!std.mem.startsWith(u8, identity, "srv:") or identity.len > max_server_table_identity_len) return null;
    const table = std.fmt.parseInt(u64, identity[4..], 10) catch return null;
    var canonical: [max_server_table_identity_len]u8 = undefined;
    return if (table != 0 and std.mem.eql(u8, identity, formatServerTableIdentity(&canonical, table))) table else null;
}

// A later publication with complete selector evidence cannot attest
// earlier contributions to the same index. Keep their keys distinct,
// including through prefix copies, merges and backup rebinding.
const covered_publication_prefix = "covered:v1:";

pub fn isCoveredPublicationIdentity(identity: []const u8) bool {
    return std.mem.startsWith(u8, identity, covered_publication_prefix);
}

pub fn publicationTableIdentity(identity: []const u8) ![]const u8 {
    if (!std.mem.startsWith(u8, identity, "covered:")) return identity;
    if (!isCoveredPublicationIdentity(identity)) return error.InvalidDependencyState;
    const raw = identity[covered_publication_prefix.len..];
    if (raw.len != 0 and parseServerTableIdentity(raw) == null) return error.InvalidDependencyState;
    return raw;
}

pub fn coveredPublicationIdentityAlloc(alloc: Allocator, raw: []const u8) ![]u8 {
    if (raw.len != 0 and parseServerTableIdentity(raw) == null) return error.InvalidDependencyState;
    return std.mem.concat(alloc, u8, &.{ covered_publication_prefix, raw });
}

// Local source IDs, including Lite identities, otherwise remain opaque.
fn validatePublicationAudienceIdentity(identity: []const u8) !void {
    _ = try publicationTableIdentity(identity);
    if (StatementAudience.matches(identity)) try StatementAudience.validateIdentity(identity);
}

fn validateInheritedAudienceIdentity(identity: []const u8) !void {
    if (StatementAudience.matches(identity)) return StatementAudience.validateIdentity(identity);
    if (parseServerTableIdentity(identity) == null and !isUnqualifiedRestoredAudience(identity))
        return error.InvalidDependencyState;
}

pub fn statementAudienceIdentity(id: []const u8) bool {
    if (StatementAudience.matches(id) or std.mem.startsWith(u8, id, "covered:")) return true;
    return isUnqualifiedRestoredAudience(id) and
        (std.mem.indexOf(u8, id, ":statement:") != null or std.mem.indexOf(u8, id, ":covered:") != null);
}

pub fn statementAudienceKey(key: []const u8) !bool {
    if (!std.mem.startsWith(u8, key, &publication_audience_prefix)) return false;
    const offset = try publicationAudienceIdentityOffset(key);
    return statementAudienceIdentity(key[offset..]);
}

/// The cumulative key may be present only on the first publication. Check
/// each subsequent history write independently, including a transferred
/// manifest. Ordinary history and deletion of old history keep their format.
pub fn statementPublicationEffect(a: Allocator, key: []const u8, value: ?[]const u8) !bool {
    if (std.mem.startsWith(u8, key, &publication_audience_prefix)) {
        if (value) |bytes| if (bytes.len != 0) return error.InvalidDependencyState;
        return statementAudienceKey(key);
    }
    const bytes = value orelse return false;
    if (docScopedKind(key) != history_kind and !std.mem.startsWith(u8, key, &archived_lineage_prefix)) return false;
    const Header = struct {
        format: ?u32 = null,
        inherited_source_table_ids: ?[]const []const u8 = null,
        inherited_rows: ?[]const struct {} = null,
    };
    var parsed = try record_reader.parseFromSlice(Header, a, bytes, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const ids = parsed.value.inherited_source_table_ids orelse return false;
    var required = false;
    for (ids) |id| {
        try validateInheritedAudienceIdentity(id);
        if (statementAudienceIdentity(id)) required = true;
    }
    if (required and (parsed.value.inherited_rows != null or
        (parsed.value.format != manifest_format_with_inherited_audience and parsed.value.format != manifest_format_with_row_digests)))
        return error.InvalidDependencyState;
    return required;
}

/// A proven owner and other selected tables from its common cut may follow
/// their destination. An earlier archive retains its original scope.
pub fn rebindRestoredAudience(alloc: Allocator, key: []const u8, scope: @import("../restore_staging_contract.zig").Scope, archive_scope: ?Digest) ![]const u8 {
    const offset = try publicationAudienceIdentityOffset(key);
    const identity = key[offset..];
    const local_identity = if (archive_scope) |digest| local: {
        const hex = std.fmt.bytesToHex(digest, .lower);
        const start = restored_audience_identity_prefix.len;
        const end = start + hex.len;
        if (!isUnqualifiedRestoredAudience(identity) or identity.len <= end or identity[end] != ':' or
            !std.mem.eql(u8, identity[start..end], &hex)) return rebindPublicationAudienceToArchive(alloc, key, scope.source_artifact_digest);
        break :local identity[end + 1 ..];
    } else identity;
    // A physical table mapping proves neither SQL scope nor a graph binding.
    // Retain archive evidence until the producer is rebuilt and requalified.
    if (StatementAudience.matches(local_identity)) return rebindPublicationAudienceToArchive(alloc, key, scope.source_artifact_digest);
    const raw = try publicationTableIdentity(local_identity);
    const source_table = if (raw.len == 0) scope.source_namespace.table_id else parseServerTableIdentity(raw) orelse
        return rebindPublicationAudienceToArchive(alloc, key, scope.source_artifact_digest);
    const target_table = if (source_table == scope.source_namespace.table_id) scope.target_namespace.table_id else @import("../restore_staging_contract.zig").AudienceBinding.lookup(scope.audience_bindings, source_table) orelse
        return rebindPublicationAudienceToArchive(alloc, key, scope.source_artifact_digest);
    var to_buf: [max_server_table_identity_len]u8 = undefined;
    const covered = if (isCoveredPublicationIdentity(local_identity)) covered_publication_prefix else "";
    return std.mem.concat(alloc, u8, &.{ key[0..offset], covered, formatServerTableIdentity(&to_buf, target_table) });
}

/// The frontier includes every declared source, even an empty result.
/// Keep one row per source table and artifact across replacements. Old
/// index entries can still contain effects of earlier publications.
fn planPublicationAudience(alloc: Allocator, reader: Reader, plan: *Plan, artifact: []const u8, frontier: []const u8, inherited: []const []const u8, coverage: bool) !void {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, frontier, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidDependencyState;
    const prefix = try publicationAudiencePrefixAlloc(alloc, artifact);
    defer alloc.free(prefix);
    for (parsed.value.object.keys(), parsed.value.object.values()) |table_id, position| {
        if (position != .string) return error.InvalidDependencyState;
        if (StatementAudience.matches(table_id) or std.mem.startsWith(u8, table_id, "covered:")) return error.InvalidDependencyState;
        try planPublicationSource(alloc, reader, plan, prefix, table_id, coverage);
    }
    for (inherited) |identity| {
        try validateInheritedAudienceIdentity(identity);
        if (!parsed.value.object.contains(identity)) try planPublicationSource(alloc, reader, plan, prefix, identity, coverage);
    }
}

fn planPublicationSource(alloc: Allocator, reader: Reader, plan: *Plan, prefix: []const u8, id: []const u8, coverage: bool) !void {
    if (!coverage or (id.len != 0 and parseServerTableIdentity(id) == null)) return planAudienceIdentity(alloc, reader, plan, prefix, id);
    const tagged = try coveredPublicationIdentityAlloc(alloc, id);
    defer alloc.free(tagged);
    return planAudienceIdentity(alloc, reader, plan, prefix, tagged);
}

fn planAudienceIdentity(alloc: Allocator, reader: Reader, plan: *Plan, prefix: []const u8, table_id: []const u8) !void {
    try validatePublicationAudienceIdentity(table_id);
    const key = try std.mem.concat(alloc, u8, &.{ prefix, table_id });
    defer alloc.free(key);
    if (try reader.get(alloc, key)) |existing| {
        alloc.free(existing);
        return;
    }
    try plan.put(key, "");
}

/// Read the union of recorded source identities for these artifacts. The
/// caller supplies a single snapshot for all prefixes. A null selection
/// includes historical producers no longer present in the catalog.
pub fn publicationAudienceAlloc(alloc: Allocator, reader: Reader, artifacts: ?[]const []const u8) ![][]const u8 {
    const Collect = struct {
        alloc: Allocator,
        tables: std.StringArrayHashMapUnmanaged(void) = .empty,

        fn visit(ptr: *anyopaque, identity: []const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.tables.contains(identity)) return;
            const table = try self.alloc.dupe(u8, identity);
            errdefer self.alloc.free(table);
            try self.tables.put(self.alloc, table, {});
        }
    };
    var collect: Collect = .{ .alloc = alloc };
    defer collect.tables.deinit(alloc);
    errdefer for (collect.tables.keys()) |table| alloc.free(table);
    try visitPublicationAudience(alloc, reader, artifacts, &collect, Collect.visit);
    return alloc.dupe([]const u8, collect.tables.keys());
}

/// Check membership without allocating an audience list or inspecting any
/// document rows. The caller validates the scope and pins the snapshot used
/// by the index read.
pub fn requirePublicationAudience(
    alloc: Allocator,
    reader: Reader,
    artifacts: ?[]const []const u8,
    allowed_source_ids: []const []const u8,
) !void {
    const Check = struct {
        allowed: []const []const u8,

        fn compare(needle: []const u8, candidate: []const u8) std.math.Order {
            return std.mem.order(u8, needle, candidate);
        }

        fn visit(ptr: *anyopaque, identity: []const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (isUnqualifiedRestoredAudience(identity) or std.sort.binarySearch([]const u8, self.allowed, identity, compare) == null)
                return error.Forbidden;
        }
    };
    var check: Check = .{ .allowed = allowed_source_ids };
    try visitPublicationAudience(alloc, reader, artifacts, &check, Check.visit);
}

fn visitPublicationAudience(
    alloc: Allocator,
    reader: Reader,
    artifacts: ?[]const []const u8,
    ctx_ptr: *anyopaque,
    visit_fn: *const fn (*anyopaque, []const u8) anyerror!void,
) !void {
    const Scan = struct {
        prefix_len: usize = 0,
        ctx_ptr: *anyopaque,
        visit_fn: *const fn (*anyopaque, []const u8) anyerror!void,

        fn visit(ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (key.len < self.prefix_len or value.len != 0) return error.InvalidDependencyState;
            const offset = if (self.prefix_len == 0) try publicationAudienceIdentityOffset(key) else self.prefix_len;
            if (self.prefix_len != 0) try validatePublicationAudienceIdentity(key[offset..]);
            try self.visit_fn(self.ctx_ptr, key[offset..]);
            return true;
        }
    };
    var scan: Scan = .{ .ctx_ptr = ctx_ptr, .visit_fn = visit_fn };
    const names = artifacts orelse return reader.scanPrefix(alloc, &publication_audience_prefix, .{ .ptr = &scan, .visit_fn = Scan.visit });
    for (names) |artifact| {
        const prefix = try publicationAudiencePrefixAlloc(alloc, artifact);
        defer alloc.free(prefix);
        scan.prefix_len = prefix.len;
        try reader.scanPrefix(alloc, prefix, .{ .ptr = &scan, .visit_fn = Scan.visit });
    }
}

/// Copy subscription and impact hints for documents in `[lower, upper)` from
/// `source` into a plan or bounded transfer writer via `put`. Hints
/// are a pure function of document-scoped state, so copying the subset of
/// hints is equivalent to rebuilding them and never scans document rows.
pub fn copyHintsForRange(alloc: Allocator, source: Reader, destination: anytype, lower: []const u8, upper: []const u8) !usize {
    const Copy = struct {
        alloc: Allocator,
        plan: @TypeOf(destination),
        lower: []const u8,
        upper: []const u8,
        copied: usize = 0,
        fn visit(p: *anyopaque, key: []const u8, value: []const u8) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(p));
            const doc_key: []u8 = blk: {
                if (key.len >= 4 and key[3] == subscription_family) {
                    const hint = (try parseSubscriptionKeyAlloc(self.alloc, key)) orelse return true;
                    self.alloc.free(hint.artifact);
                    break :blk hint.doc_key;
                } else if (key.len >= 4 and key[3] == impact_family) {
                    const hint = (try parseImpactKeyAlloc(self.alloc, key)) orelse return true;
                    self.alloc.free(hint.table_id);
                    self.alloc.free(hint.input_key);
                    self.alloc.free(hint.artifact);
                    break :blk hint.doc_key;
                } else if (key.len >= 4 and key[3] == debounce_family) {
                    const entry = (try parseDebounceKeyAlloc(self.alloc, key)) orelse return true;
                    self.alloc.free(entry.artifact);
                    break :blk entry.doc_key;
                } else if (key.len >= 4 and (key[3] == pivot_family or key[3] == 0x07 or key[3] == publication_audience_family)) {
                    // Spec-wide pivots, and delivered notices not yet applied
                    // (inbox): every group applies a notice to the dependents
                    // in its own range, so each destination needs them all.
                    // Historical audiences also follow every child because
                    // index effects may outlive the original document.
                    if (key[3] == publication_audience_family) try validatePublicationAudienceEntry(key, value);
                    try self.plan.put(key, value);
                    self.copied += 1;
                    return true;
                } else if (key.len >= 4 and key[3] == intent_family) {
                    const doc = intentDocKey(key) orelse return true;
                    if (!inRange(doc, self.lower, self.upper)) return true;
                    try self.plan.put(key, value);
                    self.copied += 1;
                    return true;
                } else return true;
            };
            defer self.alloc.free(doc_key);
            if (!inRange(doc_key, self.lower, self.upper)) return true;
            try self.plan.put(key, value);
            self.copied += 1;
            return true;
        }
    };
    var copy = Copy{ .alloc = alloc, .plan = destination, .lower = lower, .upper = upper };
    try source.scanPrefix(alloc, &globalRootPrefix(), .{ .ptr = &copy, .visit_fn = Copy.visit });
    return copy.copied;
}

// ---------------------------------------------------------------------------
// Debounced refresh queue
// ---------------------------------------------------------------------------

pub fn planQueueDebounced(plan: *Plan, due_ms: u64, artifact: []const u8, doc_key: []const u8) !void {
    try plan.putOwnedKey(try debounceKeyAlloc(plan.alloc, due_ms, artifact, doc_key), "");
}

/// Pop up to `limit` debounced refreshes due at or before `now_ms`.
/// Coalesces repeated entries for the same document.
pub fn planDrainDebounced(alloc: Allocator, reader: Reader, plan: *Plan, now_ms: u64, limit: usize) ![]InvalidationTarget {
    var out = std.ArrayListUnmanaged(InvalidationTarget).empty;
    errdefer {
        for (out.items) |t| {
            alloc.free(t.artifact);
            alloc.free(t.doc_key);
        }
        out.deinit(alloc);
    }
    const lower = familyPrefix(debounce_family);
    var upper_buf: [12]u8 = undefined;
    @memcpy(upper_buf[0..4], &lower);
    std.mem.writeInt(u64, upper_buf[4..12], now_ms +| 1, .big);
    var keys = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (keys.items) |k| alloc.free(k);
        keys.deinit(alloc);
    }
    const Collect = struct {
        alloc: Allocator,
        keys: *std.ArrayListUnmanaged([]u8),
        limit: usize,
        fn visit(p: *anyopaque, key: []const u8, _: []const u8) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(p));
            const owned = try self.alloc.dupe(u8, key);
            self.keys.append(self.alloc, owned) catch |err| {
                self.alloc.free(owned);
                return err;
            };
            return self.keys.items.len < self.limit;
        }
    };
    var collect = Collect{ .alloc = alloc, .keys = &keys, .limit = limit };
    try reader.scan(&lower, &upper_buf, .{ .ptr = &collect, .visit_fn = Collect.visit });
    for (keys.items) |key| {
        try plan.delete(key);
        var entry = (try parseDebounceKeyAlloc(alloc, key)) orelse continue;
        var dup = false;
        for (out.items) |t| if (std.mem.eql(u8, t.artifact, entry.artifact) and std.mem.eql(u8, t.doc_key, entry.doc_key)) {
            dup = true;
        };
        if (dup) {
            entry.deinit(alloc);
            continue;
        }
        out.append(alloc, .{ .artifact = entry.artifact, .doc_key = entry.doc_key }) catch |err| {
            entry.deinit(alloc);
            return err;
        };
    }
    return try out.toOwnedSlice(alloc);
}

pub fn freeTargets(alloc: Allocator, targets: []InvalidationTarget) void {
    for (targets) |t| {
        alloc.free(t.artifact);
        alloc.free(t.doc_key);
    }
    alloc.free(targets);
}

// ---------------------------------------------------------------------------
// Inspection JSON
// ---------------------------------------------------------------------------

/// Public `freshness` object for artifact inspection.
pub fn freshnessJsonAlloc(alloc: Allocator, state: State) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.appendSlice(alloc, "{\"state\":");
    try ctx.appendJsonString(alloc, &out, @tagName(state.freshness));
    try out.print(alloc, ",\"generation\":{d},\"published_generation\":{d},\"version\":{d}", .{ state.generation, state.published_generation, state.published_version });
    if (state.frontier.len != 0) {
        try out.appendSlice(alloc, ",\"validated_through\":");
        try ctx.appendJsonString(alloc, &out, state.frontier);
    }
    if (state.validated_at_ms != 0) try out.print(alloc, ",\"validated_at_ms\":{d}", .{state.validated_at_ms});
    if (state.published_generation != 0)
        try out.print(alloc, ",\"input_fingerprint\":\"sha256:{x}\"", .{&state.input_fingerprint});
    const rebuild: []const u8 = switch (state.freshness) {
        .current, .unverified => "idle",
        .failed => "failed",
        else => if (state.rebuild_queued) "queued" else "manual",
    };
    try out.appendSlice(alloc, ",\"rebuild\":{\"state\":");
    try ctx.appendJsonString(alloc, &out, rebuild);
    if (state.failure.len != 0) {
        try out.appendSlice(alloc, ",\"error\":");
        try ctx.appendJsonString(alloc, &out, state.failure);
    }
    try out.appendSlice(alloc, "},\"reasons\":[");
    for (state.reasons, 0..) |r, i| {
        if (i != 0) try out.append(alloc, ',');
        try out.appendSlice(alloc, "{\"context_source\":");
        try ctx.appendJsonString(alloc, &out, r.source);
        try out.appendSlice(alloc, ",\"change\":");
        try ctx.appendJsonString(alloc, &out, r.change.jsonName());
        try out.appendSlice(alloc, ",\"table_id\":");
        try ctx.appendJsonString(alloc, &out, r.table_id);
        try out.appendSlice(alloc, ",\"key\":");
        try ctx.appendJsonString(alloc, &out, r.key);
        try out.append(alloc, '}');
    }
    try out.print(alloc, "],\"reasons_truncated\":{d}}}", .{state.dropped_reasons});
    return try out.toOwnedSlice(alloc);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

/// Ordered in-memory store implementing `Reader` and applying plans.
pub const MemoryStore = struct {
    alloc: Allocator,
    map: std.ArrayListUnmanaged(Entry) = .empty,

    pub fn deinit(self: *MemoryStore) void {
        for (self.map.items) |e| {
            self.alloc.free(e.key);
            self.alloc.free(e.value);
        }
        self.map.deinit(self.alloc);
    }

    fn find(self: *const MemoryStore, key: []const u8) struct { index: usize, found: bool } {
        var lo: usize = 0;
        var hi: usize = self.map.items.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            switch (std.mem.order(u8, self.map.items[mid].key, key)) {
                .eq => return .{ .index = mid, .found = true },
                .lt => lo = mid + 1,
                .gt => hi = mid,
            }
        }
        return .{ .index = lo, .found = false };
    }

    pub fn apply(self: *MemoryStore, plan: *const Plan) !void {
        for (plan.deletes.keys()) |key| {
            const at = self.find(key);
            if (at.found) {
                const e = self.map.orderedRemove(at.index);
                self.alloc.free(e.key);
                self.alloc.free(e.value);
            }
        }
        for (plan.puts.keys(), plan.puts.values()) |key, bytes| {
            const at = self.find(key);
            const value = try self.alloc.dupe(u8, bytes);
            errdefer self.alloc.free(value);
            if (at.found) {
                self.alloc.free(self.map.items[at.index].value);
                self.map.items[at.index].value = value;
            } else {
                const owned = try self.alloc.dupe(u8, key);
                errdefer self.alloc.free(owned);
                try self.map.insert(self.alloc, at.index, .{ .key = owned, .value = value });
            }
        }
    }

    pub fn reader(self: *MemoryStore) Reader {
        return .{ .ptr = self, .view_fn = viewImpl, .scan_fn = scanImpl };
    }

    fn viewImpl(p: *anyopaque, key: []const u8) anyerror!?[]const u8 {
        const self: *MemoryStore = @ptrCast(@alignCast(p));
        const at = self.find(key);
        if (!at.found) return null;
        return self.map.items[at.index].value;
    }

    fn scanImpl(p: *anyopaque, lower: []const u8, upper: []const u8, visitor: Reader.Visitor) anyerror!void {
        const self: *MemoryStore = @ptrCast(@alignCast(p));
        var i = self.find(lower).index;
        while (i < self.map.items.len) : (i += 1) {
            const e = self.map.items[i];
            if (!std.mem.lessThan(u8, e.key, upper)) return;
            if (!try visitor.visit_fn(visitor.ptr, e.key, e.value)) return;
        }
    }

    pub fn countPrefix(self: *const MemoryStore, prefix: []const u8) usize {
        var n: usize = 0;
        for (self.map.items) |e| {
            if (std.mem.startsWith(u8, e.key, prefix)) n += 1;
        }
        return n;
    }
};

fn testTuple(byte: u8) ctx.SubscriptionTuple {
    return .{ .spec = @splat(0xaa), .tuple = @splat(byte) };
}

fn commit(store: *MemoryStore, plan: *Plan) !void {
    try store.apply(plan);
    plan.deinit();
    plan.* = Plan.init(store.alloc);
}

test "state record round trips" {
    const alloc = testing.allocator;
    const reasons = [_]Reason{.{ .source = "policies", .change = .member_added, .table_id = "t7", .key = "p-1" }};
    const tuples = [_]ctx.SubscriptionTuple{ testTuple(1), testTuple(2) };
    const raw = try encodeStateAlloc(alloc, .{ .generation = 9, .published_generation = 8, .published_version = 3, .freshness = .stale, .rebuild_queued = true, .frontier = "{\"t7\":\"42\"}", .tuples = &tuples, .reasons = &reasons, .dropped_reasons = 2 });
    defer alloc.free(raw);
    var state = try decodeStateAlloc(alloc, raw);
    defer state.deinit(alloc);
    try testing.expectEqual(@as(u64, 9), state.generation);
    try testing.expectEqual(Freshness.stale, state.freshness);
    try testing.expect(state.rebuild_queued);
    try testing.expectEqualStrings("p-1", state.reasons[0].key);
    try testing.expect(state.hasTuple(testTuple(2)));
    try testing.expect(!state.hasTuple(testTuple(3)));
    try testing.expectError(error.InvalidDependencyState, decodeStateAlloc(alloc, raw[0 .. raw.len - 1]));
    try testing.expect(try publishedInput(raw) == null);
    for (0..raw.len) |n| try testing.expectError(error.InvalidDependencyState, publishedInput(raw[0..n]));
    const Decode = struct {
        fn run(a: Allocator, bytes: []const u8) !void {
            var decoded = try decodeStateAlloc(a, bytes);
            defer decoded.deinit(a);
            const encoded = try encodeStateAlloc(a, decoded);
            defer a.free(encoded);
            try testing.expectEqualSlices(u8, bytes, encoded);
        }
    };
    try testing.checkAllAllocationFailures(alloc, Decode.run, .{raw});
}

test "context receipt subscriptions preserve legacy filters for repeated bindings" {
    const a = testing.allocator;
    var store = MemoryStore{ .alloc = a };
    defer store.deinit();
    var plan = Plan.init(a);
    defer plan.deinit();
    var updated = testTuple(2);
    updated.residual = "last";
    const tuples = [_]ctx.SubscriptionTuple{ testTuple(2), testTuple(1), updated };
    const capture = try planRegister(a, store.reader(), &plan, "doc\x00", "x", &tuples, @splat(1));
    const key = try subscriptionKeyAlloc(a, updated.spec, updated.tuple, "x", "doc\x00");
    defer a.free(key);
    try testing.expectEqualStrings("last", plan.pending(key).put);
    _ = try planPublish(a, store.reader(), &plan, "doc\x00", "x", .{
        .capture = capture,
        .tuples = &tuples,
        .input_fingerprint = @splat(1),
    });
    try testing.expectEqualStrings(tuples[0].residual, plan.pending(key).put);
    var state = (try loadState(a, store.reader(), &plan, "doc\x00", "x")).?;
    defer state.deinit(a);
    try testing.expectEqual(@as(usize, 2), state.tuples.len);
    try testing.expect(state.tuples[0].eql(testTuple(1)));
    try testing.expect(state.tuples[1].eql(testTuple(2)));
}

test "context receipt planning handles growth and replacement on allocation failure" {
    const Case = struct {
        fn run(a: Allocator) !void {
            var plan = Plan.init(a);
            defer plan.deinit();
            for (0..20) |i| try plan.put(&.{@intCast(i)}, "a");
            for (0..20) |i| try plan.delete(&.{@intCast(i)});
            try testing.expectEqual(@as(usize, 0), plan.puts.count());
            try testing.expectEqual(@as(usize, 20), plan.deletes.count());
            for (0..20) |i| {
                const key = [_]u8{@intCast(i)};
                try testing.expect(plan.pending(&key) == .deleted);
                try plan.put(&key, "b");
                try plan.put(&key, "c");
                try testing.expectEqualStrings("c", plan.pending(&key).put);
            }
            try testing.expectEqual(@as(usize, 0), plan.deletes.count());
        }
    };
    try testing.checkAllAllocationFailures(testing.allocator, Case.run, .{});
}

test "context receipt planning releases every mutation on allocation failure" {
    const Case = struct {
        fn run(a: Allocator, reader: Reader) !void {
            var plan = Plan.init(a);
            defer plan.deinit();
            var updated = testTuple(1);
            updated.residual = "new filter";
            const tuples = [_]ctx.SubscriptionTuple{ updated, testTuple(2), testTuple(3) };
            const capture = try planRegister(a, reader, &plan, "doc", "x", &tuples, @splat(1));
            const inputs = [_]ManifestInput{.{ .source = "policies", .table_id = "policy", .key = "a", .revision = @splat(3) }};
            const input = PublishInput{
                .capture = capture,
                .tuples = tuples[0..2],
                .input_fingerprint = @splat(2),
                .inputs = &inputs,
                .refresh_due_ms = 3,
            };
            try planPublishIntent(a, reader, &plan, "doc", "x", @splat(4), input);
            _ = try planPublish(a, reader, &plan, "doc", "x", input);
            try testing.expectEqual(@as(usize, 1), plan.deletes.count());
        }
    };
    const a = testing.allocator;
    var store = MemoryStore{ .alloc = a };
    defer store.deinit();
    var seed = Plan.init(a);
    defer seed.deinit();
    _ = try planRegister(a, store.reader(), &seed, "doc", "x", &.{testTuple(1)}, @splat(1));
    try store.apply(&seed);
    try testing.checkAllAllocationFailures(a, Case.run, .{store.reader()});
}

test "register, invalidate, and fence publication on dependency generation" {
    const alloc = testing.allocator;
    var store = MemoryStore{ .alloc = alloc };
    defer store.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    const digest: Digest = @splat(7);
    const t1 = testTuple(1);

    const capture = try planRegister(alloc, store.reader(), &plan, "doc-a", "summary", &.{t1}, digest);
    try commit(&store, &plan);
    try testing.expectEqual(@as(usize, 1), store.countPrefix(&subscriptionTuplePrefix(t1.spec, t1.tuple)));

    // An input change lands between the context read and publication.
    var page = try planInvalidateTuple(alloc, store.reader(), &plan, t1.spec, t1.tuple, .{ .source = "policies", .change = .member_added, .table_id = "t7", .key = "p-9" });
    defer page.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), page.targets.items.len);
    try testing.expectEqualStrings("doc-a", page.targets.items[0].doc_key);
    try commit(&store, &plan);

    // The superseded computation cannot publish.
    try testing.expectError(error.DependencyGenerationSuperseded, planPublish(alloc, store.reader(), &plan, "doc-a", "summary", .{ .capture = capture, .tuples = &.{t1}, .input_fingerprint = @splat(1) }));

    // The re-queued computation re-registers (idempotent) and publishes.
    const capture2 = try planRegister(alloc, store.reader(), &plan, "doc-a", "summary", &.{t1}, digest);
    try testing.expectEqual(capture.generation + 1, capture2.generation);
    try commit(&store, &plan);
    const inputs = [_]ManifestInput{.{ .source = "policies", .table_id = "t7", .key = "p-9", .revision = @splat(3) }};
    const result = try planPublish(alloc, store.reader(), &plan, "doc-a", "summary", .{ .capture = capture2, .tuples = &.{t1}, .input_fingerprint = @splat(1), .inputs = &inputs, .frontier = "{\"t7\":\"5\"}" });
    try testing.expectEqual(@as(u64, 1), result.version);
    try commit(&store, &plan);
    var state = (try loadState(alloc, store.reader(), null, "doc-a", "summary")).?;
    defer state.deinit(alloc);
    try testing.expectEqual(Freshness.current, state.freshness);
    try testing.expectEqual(@as(usize, 0), state.reasons.len);
    const fresh = try freshnessJsonAlloc(alloc, state);
    defer alloc.free(fresh);
    try testing.expect(std.mem.indexOf(u8, fresh, "\"state\":\"current\"") != null);
}

test "rebinding keeps old subscriptions until publication replaces them" {
    const alloc = testing.allocator;
    var store = MemoryStore{ .alloc = alloc };
    defer store.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    const digest: Digest = @splat(7);
    const old_t = testTuple(1);
    const new_t = testTuple(2);
    const c1 = try planRegister(alloc, store.reader(), &plan, "doc", "a", &.{old_t}, digest);
    try commit(&store, &plan);
    _ = try planPublish(alloc, store.reader(), &plan, "doc", "a", .{ .capture = c1, .tuples = &.{old_t}, .input_fingerprint = @splat(1) });
    try commit(&store, &plan);

    // Source row now binds a different organization.
    const c2 = try planRegister(alloc, store.reader(), &plan, "doc", "a", &.{new_t}, digest);
    try commit(&store, &plan);
    // While in flight, both old and new tuples deliver invalidations.
    try testing.expectEqual(@as(usize, 1), store.countPrefix(&subscriptionTuplePrefix(old_t.spec, old_t.tuple)));
    try testing.expectEqual(@as(usize, 1), store.countPrefix(&subscriptionTuplePrefix(new_t.spec, new_t.tuple)));
    _ = try planPublish(alloc, store.reader(), &plan, "doc", "a", .{ .capture = c2, .tuples = &.{new_t}, .input_fingerprint = @splat(2) });
    try commit(&store, &plan);
    try testing.expectEqual(@as(usize, 0), store.countPrefix(&subscriptionTuplePrefix(old_t.spec, old_t.tuple)));
    try testing.expectEqual(@as(usize, 1), store.countPrefix(&subscriptionTuplePrefix(new_t.spec, new_t.tuple)));

    // A stale hint (left behind by a crash or split) is verified and collected.
    try plan.putOwnedKey(try subscriptionKeyAlloc(alloc, old_t.spec, old_t.tuple, "a", "doc"), "");
    try commit(&store, &plan);
    var page = try planInvalidateTuple(alloc, store.reader(), &plan, old_t.spec, old_t.tuple, .{ .source = "s", .change = .member_changed, .table_id = "t", .key = "k" });
    defer page.deinit(alloc);
    try testing.expectEqual(@as(usize, 0), page.targets.items.len);
    try commit(&store, &plan);
    try testing.expectEqual(@as(usize, 0), store.countPrefix(&subscriptionTuplePrefix(old_t.spec, old_t.tuple)));
}

test "fan-out invalidation is paged, range-filtered, and coalesces reasons" {
    const alloc = testing.allocator;
    var store = MemoryStore{ .alloc = alloc };
    defer store.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    const t = testTuple(9);
    var buf: [16]u8 = undefined;
    for (0..25) |i| {
        const doc = try std.fmt.bufPrint(&buf, "doc-{d:0>3}", .{i});
        _ = try planRegister(alloc, store.reader(), &plan, doc, "a", &.{t}, @splat(1));
    }
    try commit(&store, &plan);
    var total: usize = 0;
    var resume_key: ?[]u8 = null;
    defer if (resume_key) |r| alloc.free(r);
    var pages: usize = 0;
    while (true) {
        var page = try planInvalidateTuple(alloc, store.reader(), &plan, t.spec, t.tuple, .{
            .source = "s",
            .change = .member_added,
            .table_id = "t",
            .key = "k",
            .max_targets = 10,
            .resume_after = resume_key orelse "",
            .range_upper = "doc-020",
        });
        defer page.deinit(alloc);
        total += page.targets.items.len;
        pages += 1;
        try commit(&store, &plan);
        if (resume_key) |r| alloc.free(r);
        resume_key = page.resume_after;
        page.resume_after = null;
        if (resume_key == null) break;
    }
    try testing.expectEqual(@as(usize, 20), total);
    try testing.expectEqual(@as(usize, 3), pages);
    // Identical reasons coalesce; distinct ones are bounded.
    for (0..12) |i| {
        var kb: [8]u8 = undefined;
        _ = try planInvalidateDocument(alloc, store.reader(), &plan, "doc-001", "a", .{ .source = "s", .change = .member_changed, .table_id = "t", .key = try std.fmt.bufPrint(&kb, "k{d}", .{i}) });
        try commit(&store, &plan);
    }
    var state = (try loadState(alloc, store.reader(), null, "doc-001", "a")).?;
    defer state.deinit(alloc);
    try testing.expectEqual(@as(usize, max_reasons), state.reasons.len);
    try testing.expect(state.dropped_reasons >= 4);
}

test "context receipt manifest pruning and reverse lookup propagate allocation failures" {
    const alloc = testing.allocator;
    var store = MemoryStore{ .alloc = alloc };
    defer store.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    const t = testTuple(1);
    const capture = try planRegister(alloc, store.reader(), &plan, "doc", "summary", &.{t}, @splat(1));
    try commit(&store, &plan);
    _ = try planPublish(alloc, store.reader(), &plan, "doc", "summary", .{
        .capture = capture,
        .tuples = &.{t},
        .input_fingerprint = @splat(3),
        .inputs = &.{.{ .source = "items", .table_id = "t", .key = "input", .revision = @splat(2) }},
    });
    try commit(&store, &plan);

    const Case = struct {
        fn drop(a: Allocator, reader: Reader) !void {
            var pending = Plan.init(a);
            defer pending.deinit();
            try planDropVersion(a, reader, &pending, "doc", "summary", 1);
            try testing.expectEqual(@as(usize, 2), pending.deletes.count());
        }
        fn lookup(a: Allocator, reader: Reader) !void {
            var page = try queryImpact(a, reader, "t", "input", null, "", 1, "", "");
            defer page.deinit(a);
            try testing.expectEqual(@as(usize, 1), page.rows.items.len);
        }
        fn lookupEvidence(a: Allocator, reader: Reader) !void {
            var page = try queryImpactWithEvidence(a, reader, "t", "input", null, "", 1, "", "", 4096);
            defer page.deinit(a);
            try testing.expectEqual(@as(usize, 1), page.rows.items.len);
            try testing.expect(page.rows.items[0].manifest != null);
        }
    };
    try testing.expectError(error.InvalidArgument, planInvalidateTuple(alloc, store.reader(), &plan, t.spec, t.tuple, .{ .source = "items", .change = .member_changed, .table_id = "t", .key = "input", .max_targets = 0 }));
    try testing.expectError(error.InvalidArgument, queryImpact(alloc, store.reader(), "t", "input", null, "", 0, "", ""));
    try testing.expectError(error.InvalidArgument, queryImpactWithEvidence(alloc, store.reader(), "t", "input", null, "", 0, "", "", 4096));
    try testing.expectError(error.InvalidDependencyState, decodeManifestAlloc(alloc, "{\"version\":1,\"generation\":-1}"));
    const check = @import("antfly_platform").allocator.checkAllAllocationFailures;
    try check(alloc, Case.drop, .{store.reader()});
    try check(alloc, Case.lookup, .{store.reader()});
    try check(alloc, Case.lookupEvidence, .{store.reader()});
}

test "versioned manifests are retained, pruned with their impact hints, and confirmed on lookup" {
    const alloc = testing.allocator;
    var store = MemoryStore{ .alloc = alloc };
    defer store.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    const t = testTuple(4);
    var revisions: [5]Digest = undefined;
    for (&revisions, 0..) |*r, i| r.* = @splat(@intCast(i + 10));
    for (revisions) |rev| {
        const c = try planRegister(alloc, store.reader(), &plan, "doc", "summary", &.{t}, @splat(1));
        try commit(&store, &plan);
        const inputs = [_]ManifestInput{.{ .source = "policies", .table_id = "t7", .key = "p-1", .revision = rev }};
        _ = try planPublish(alloc, store.reader(), &plan, "doc", "summary", .{ .capture = c, .tuples = &.{t}, .input_fingerprint = rev, .inputs = &inputs, .retain_versions = 3 });
        try commit(&store, &plan);
        _ = try planInvalidateDocument(alloc, store.reader(), &plan, "doc", "summary", .{ .source = "policies", .change = .member_changed, .table_id = "t7", .key = "p-1" });
        try commit(&store, &plan);
    }
    const hprefix = try historyPrefixAlloc(alloc, "doc", "summary");
    defer alloc.free(hprefix);
    try testing.expectEqual(@as(usize, 3), store.countPrefix(hprefix));

    // Pruned revision: no rows. Retained revision: exactly its version.
    var pruned = try queryImpact(alloc, store.reader(), "t7", "p-1", revisions[0], "", 100, "", "");
    defer pruned.deinit(alloc);
    try testing.expectEqual(@as(usize, 0), pruned.rows.items.len);
    var retained = try queryImpact(alloc, store.reader(), "t7", "p-1", revisions[3], "", 100, "", "");
    defer retained.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), retained.rows.items.len);
    try testing.expectEqual(@as(u64, 4), retained.rows.items[0].version);
    try testing.expect(!retained.rows.items[0].current_version);
    try testing.expect(retained.rows.items[0].manifest == null);
    const manifest_key = try historyKeyAlloc(alloc, "doc", "summary", 4);
    defer alloc.free(manifest_key);
    const expected = (try store.reader().get(alloc, manifest_key)).?;
    defer alloc.free(expected);
    var evidence = try queryImpactWithEvidence(alloc, store.reader(), "t7", "p-1", revisions[3], "", 100, "", "", expected.len);
    defer evidence.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), evidence.rows.items.len);
    try testing.expectEqualStrings(expected, evidence.rows.items[0].manifest.?);
    try testing.expect(!evidence.evidence_truncated);
    var bounded = try queryImpactWithEvidence(alloc, store.reader(), "t7", "p-1", revisions[3], "", 100, "", "", expected.len - 1);
    defer bounded.deinit(alloc);
    try testing.expectEqual(@as(usize, 0), bounded.rows.items.len);
    try testing.expect(bounded.evidence_truncated);
    var all = try queryImpact(alloc, store.reader(), "t7", "p-1", null, "", 2, "", "");
    defer all.deinit(alloc);
    try testing.expectEqual(@as(usize, 2), all.rows.items.len);
    try testing.expect(all.resume_after != null);
    var rest = try queryImpact(alloc, store.reader(), "t7", "p-1", null, all.resume_after.?, 2, "", "");
    defer rest.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), rest.rows.items.len);
    try testing.expect(rest.resume_after == null);
    try testing.expect(rest.rows.items[0].current_version);
    try testing.expectEqual(Freshness.stale, rest.rows.items[0].freshness);

    // A fabricated impact hint without a confirming manifest is ignored.
    try plan.putOwnedKey(try impactKeyAlloc(alloc, "t7", "p-1", @splat(0x99), "summary", "doc", 2), "");
    try commit(&store, &plan);
    var fabricated = try queryImpact(alloc, store.reader(), "t7", "p-1", @as(Digest, @splat(0x99)), "", 100, "", "");
    defer fabricated.deinit(alloc);
    try testing.expectEqual(@as(usize, 0), fabricated.rows.items.len);

    // Cleanup with erasure removes state, subscriptions, manifests, and hints.
    try planCleanup(alloc, store.reader(), &plan, "doc", "summary", true);
    try commit(&store, &plan);
    try testing.expectEqual(@as(usize, 0), store.countPrefix(hprefix));
    try testing.expectEqual(@as(usize, 0), store.countPrefix(&subscriptionTuplePrefix(t.spec, t.tuple)));
    var after = try queryImpact(alloc, store.reader(), "t7", "p-1", null, "", 100, "", "");
    defer after.deinit(alloc);
    try testing.expectEqual(@as(usize, 0), after.rows.items.len);
}

test "failure keeps the last artifact non-current and configuration changes advance the generation" {
    const alloc = testing.allocator;
    var store = MemoryStore{ .alloc = alloc };
    defer store.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    const t = testTuple(5);
    const c1 = try planRegister(alloc, store.reader(), &plan, "doc", "a", &.{t}, @splat(1));
    try commit(&store, &plan);
    _ = try planPublish(alloc, store.reader(), &plan, "doc", "a", .{ .capture = c1, .tuples = &.{t}, .input_fingerprint = @splat(1) });
    try commit(&store, &plan);
    _ = try planInvalidateDocument(alloc, store.reader(), &plan, "doc", "a", .{ .source = "s", .change = .document_changed, .table_id = "t", .key = "k" });
    try commit(&store, &plan);
    const c2 = try planRegister(alloc, store.reader(), &plan, "doc", "a", &.{t}, @splat(1));
    try commit(&store, &plan);
    try planFailure(alloc, store.reader(), &plan, "doc", "a", c2, "ContextBudgetExceeded");
    try commit(&store, &plan);
    var state = (try loadState(alloc, store.reader(), null, "doc", "a")).?;
    defer state.deinit(alloc);
    try testing.expectEqual(Freshness.failed, state.freshness);
    try testing.expectEqual(@as(u64, 1), state.published_version);
    try testing.expectEqualStrings("ContextBudgetExceeded", state.failure);

    // A new declaration supersedes in-flight work under the old one.
    const c3 = try planRegister(alloc, store.reader(), &plan, "doc", "a", &.{t}, @splat(2));
    try commit(&store, &plan);
    try testing.expect(c3.generation > c2.generation);
    try testing.expectError(error.DependencyGenerationSuperseded, planPublish(alloc, store.reader(), &plan, "doc", "a", .{ .capture = c2, .tuples = &.{t}, .input_fingerprint = @splat(1) }));
}

test "range hint copy and debounced refresh queue" {
    const alloc = testing.allocator;
    var store = MemoryStore{ .alloc = alloc };
    defer store.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    const t = testTuple(6);
    for ([_][]const u8{ "a", "m", "z" }) |doc| {
        const c = try planRegister(alloc, store.reader(), &plan, doc, "x", &.{t}, @splat(1));
        try commit(&store, &plan);
        const inputs = [_]ManifestInput{.{ .source = "s", .table_id = "t", .key = "k", .revision = @splat(1) }};
        _ = try planPublish(alloc, store.reader(), &plan, doc, "x", .{ .capture = c, .tuples = &.{t}, .input_fingerprint = @splat(1), .inputs = &inputs });
        try commit(&store, &plan);
    }
    var dest = MemoryStore{ .alloc = alloc };
    defer dest.deinit();
    var dest_plan = Plan.init(alloc);
    defer dest_plan.deinit();
    const copied = try copyHintsForRange(alloc, store.reader(), &dest_plan, "m", "");
    try testing.expectEqual(@as(usize, 4), copied); // 2 subscriptions + 2 impact hints
    try dest.apply(&dest_plan);
    try testing.expectEqual(@as(usize, 2), dest.countPrefix(&subscriptionTuplePrefix(t.spec, t.tuple)));

    try planQueueDebounced(&plan, 1000, "x", "a");
    try planQueueDebounced(&plan, 1500, "x", "a");
    try planQueueDebounced(&plan, 5000, "x", "m");
    try commit(&store, &plan);
    const due = try planDrainDebounced(alloc, store.reader(), &plan, 2000, 16);
    defer freeTargets(alloc, due);
    try testing.expectEqual(@as(usize, 1), due.len);
    try testing.expectEqualStrings("a", due[0].doc_key);
    try commit(&store, &plan);
    try testing.expectEqual(@as(usize, 1), store.countPrefix(&familyPrefix(debounce_family)));
}

test "subscription and impact key parsing round trips escaped components" {
    const alloc = testing.allocator;
    const doc = "doc\x00with\x00nul";
    const key = try subscriptionKeyAlloc(alloc, @splat(1), @splat(2), "art\x00", doc);
    defer alloc.free(key);
    var hint = (try parseSubscriptionKeyAlloc(alloc, key)).?;
    defer hint.deinit(alloc);
    try testing.expectEqualStrings(doc, hint.doc_key);
    try testing.expectEqualStrings("art\x00", hint.artifact);
    const ikey = try impactKeyAlloc(alloc, "t\x00", "in", @splat(3), "art", doc, 77);
    defer alloc.free(ikey);
    var impact = (try parseImpactKeyAlloc(alloc, ikey)).?;
    defer impact.deinit(alloc);
    try testing.expectEqual(@as(u64, 77), impact.version);
    try testing.expectEqualStrings("t\x00", impact.table_id);
    try testing.expectEqualStrings(doc, impact.doc_key);
}

test "residual subscription values filter invalidation per subscriber and snapshots publish unverified" {
    const alloc = testing.allocator;
    var store = MemoryStore{ .alloc = alloc };
    defer store.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    const near = ctx.SubscriptionTuple{ .spec = @splat(0xaa), .tuple = @splat(1), .residual = "near" };
    const far = ctx.SubscriptionTuple{ .spec = @splat(0xaa), .tuple = @splat(1), .residual = "far" };
    _ = try planRegister(alloc, store.reader(), &plan, "a", "x", &.{near}, @splat(1));
    _ = try planRegister(alloc, store.reader(), &plan, "b", "x", &.{far}, @splat(1));
    try commit(&store, &plan);
    const Filter = struct {
        fn relevant(_: *anyopaque, _: []const u8, residual: []const u8) anyerror!bool {
            return std.mem.eql(u8, residual, "near");
        }
    };
    var dummy: u8 = 0;
    var page = try planInvalidateTuple(alloc, store.reader(), &plan, near.spec, near.tuple, .{ .source = "s", .change = .member_added, .table_id = "t", .key = "k", .relevance = .{ .ptr = &dummy, .relevant_fn = Filter.relevant } });
    defer page.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), page.targets.items.len);
    try testing.expectEqualStrings("a", page.targets.items[0].doc_key);
    try commit(&store, &plan);

    const c = try planRegister(alloc, store.reader(), &plan, "s", "x", &.{}, @splat(2));
    try commit(&store, &plan);
    _ = try planPublish(alloc, store.reader(), &plan, "s", "x", .{ .capture = c, .tuples = &.{}, .input_fingerprint = @splat(3), .snapshot = true, .published_at_ms = 5000, .refresh_due_ms = 9000 });
    try commit(&store, &plan);
    var state = (try loadState(alloc, store.reader(), null, "s", "x")).?;
    defer state.deinit(alloc);
    try testing.expectEqual(Freshness.unverified, state.freshness);
    try testing.expectEqual(@as(u64, 5000), state.validated_at_ms);
    const due = try planDrainDebounced(alloc, store.reader(), &plan, 9000, 4);
    defer freeTargets(alloc, due);
    try testing.expectEqual(@as(usize, 1), due.len);
}

test "context output manifest binds exact bytes and cannot certify a legacy output on reuse" {
    const alloc = testing.allocator;
    var store = MemoryStore{ .alloc = alloc };
    defer store.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    const capture = try planRegister(alloc, store.reader(), &plan, "doc", "summary", &.{}, @splat(1));
    try commit(&store, &plan);
    const output = "captured source content";
    var digest: Digest = undefined;
    Sha256.hash(output, &digest, .{});
    var input: PublishInput = .{ .capture = capture, .tuples = &.{}, .input_fingerprint = @splat(2) };
    _ = try planPublish(alloc, store.reader(), &plan, "doc", "summary", input);
    try commit(&store, &plan);
    try testing.expect((try loadBoundManifest(alloc, store.reader(), "doc", "summary", output)) == null);

    input.output_digest = digest;
    input.new_version = false;
    _ = try planPublish(alloc, store.reader(), &plan, "doc", "summary", input);
    try commit(&store, &plan);
    try testing.expect((try loadBoundManifest(alloc, store.reader(), "doc", "summary", output)) == null);

    input.new_version = true;
    _ = try planPublish(alloc, store.reader(), &plan, "doc", "summary", input);
    try commit(&store, &plan);
    const manifest = (try loadBoundManifest(alloc, store.reader(), "doc", "summary", output)).?;
    defer alloc.free(manifest);
    try testing.expect((try loadBoundManifest(alloc, store.reader(), "doc", "summary", "different bytes")) == null);
    try testing.expect((try loadBoundManifest(alloc, store.reader(), "other", "summary", output)) == null);
}

test "publish intents promote only for the recorded output and generation" {
    const alloc = testing.allocator;
    var s = MemoryStore{ .alloc = alloc };
    defer s.deinit();
    const t1 = ctx.SubscriptionTuple{ .spec = @splat(7), .tuple = @splat(8), .residual = "{}" };
    var plan = Plan.init(alloc);
    defer plan.deinit();
    const capture = try planRegister(alloc, s.reader(), &plan, "doc", "summary", &.{t1}, @splat(1));
    try commit(&s, &plan);
    const inputs = [_]ManifestInput{.{ .source = "peers", .table_id = "t", .key = "p:1", .revision = @splat(3) }};
    try planPublishIntent(alloc, s.reader(), &plan, "doc", "summary", @splat(0xaa), .{ .capture = capture, .tuples = &.{t1}, .input_fingerprint = @splat(9), .inputs = &inputs, .frontier = &@as([4096]u8, @splat('\n')), .published_at_ms = 5 });
    const wire_len = plan.puts.values()[0].len;
    try commit(&s, &plan);
    // A small deletion may fit after a larger parse allocation failed.
    // Never confuse a valid intent with malformed input on that path.
    {
        const memory = try alloc.alloc(u8, wire_len + 2048);
        defer alloc.free(memory);
        var fixed = std.heap.FixedBufferAllocator.init(memory);
        var pending = Plan.init(fixed.allocator());
        defer pending.deinit();
        try testing.expectError(error.OutOfMemory, planPromoteIntent(fixed.allocator(), s.reader(), &pending, "doc", "summary", @splat(0xaa), false, false, null));
        try testing.expect(pending.isEmpty());
    }
    // Another output (or none) leaves the intent pending.
    try testing.expectEqual(Promotion.none, try planPromoteIntent(alloc, s.reader(), &plan, "doc", "summary", @splat(0xbb), false, false, null));
    try testing.expectEqual(@as(usize, 1), s.countPrefix(&familyPrefix(intent_family)));
    try testing.expectEqual(Promotion.ordinary, try planPromoteIntent(alloc, s.reader(), &plan, "doc", "summary", @splat(0xaa), false, false, null));
    try commit(&s, &plan);
    try testing.expectEqual(@as(usize, 0), s.countPrefix(&familyPrefix(intent_family)));
    var state = (try loadState(alloc, s.reader(), null, "doc", "summary")).?;
    defer state.deinit(alloc);
    try testing.expectEqual(Freshness.current, state.freshness);
    try testing.expectEqual(@as(u64, 1), state.published_version);
    try testing.expect((try loadBoundManifest(alloc, s.reader(), "doc", "summary", "legacy")) == null);

    const output = "protected output";
    var digest: Digest = undefined;
    Sha256.hash(output, &digest, .{});
    try planPublishIntent(alloc, s.reader(), &plan, "doc", "summary", digest, .{ .capture = capture, .tuples = &.{t1}, .input_fingerprint = @splat(9), .inputs = &inputs, .published_at_ms = 6 });
    try commit(&s, &plan);
    try testing.expect((try loadBoundManifest(alloc, s.reader(), "doc", "summary", output)) == null);
    try testing.expectEqual(Promotion.none, try planPromoteIntent(alloc, s.reader(), &plan, "doc", "summary", @splat(0xbb), true, false, null));
    try testing.expectEqual(Promotion.ordinary, try planPromoteIntent(alloc, s.reader(), &plan, "doc", "summary", digest, true, false, null));
    try commit(&s, &plan);
    const bound = (try loadBoundManifest(alloc, s.reader(), "doc", "summary", output)).?;
    defer alloc.free(bound);
    try testing.expect((try loadBoundManifest(alloc, s.reader(), "doc", "summary", "replacement")) == null);

    // A superseded intent is dropped without publishing.
    _ = try planRegister(alloc, s.reader(), &plan, "doc", "summary", &.{t1}, @splat(2));
    try commit(&s, &plan);
    try planPublishIntent(alloc, s.reader(), &plan, "doc", "summary", @splat(0xcc), .{ .capture = capture, .tuples = &.{t1}, .input_fingerprint = @splat(9), .published_at_ms = 6 });
    try commit(&s, &plan);
    try testing.expectEqual(Promotion.none, try planPromoteIntent(alloc, s.reader(), &plan, "doc", "summary", @splat(0xcc), true, false, null));
    try commit(&s, &plan);
    try testing.expectEqual(@as(usize, 0), s.countPrefix(&familyPrefix(intent_family)));
}

test "publication audience survives replacement and split without recording rejected intents" {
    const alloc = testing.allocator;
    var source = MemoryStore{ .alloc = alloc };
    defer source.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    const capture = try planRegister(alloc, source.reader(), &plan, "a", "summary", &.{}, @splat(3));
    try commit(&source, &plan);

    const first: Digest = @splat(9);
    const second: Digest = @splat(10);
    var input: PublishInput = .{
        .capture = capture,
        .tuples = &.{},
        .input_fingerprint = @splat(11),
        .frontier = "{\"t:1\":\"\",\"t:2\":\"42\"}",
    };
    try planPublishIntent(alloc, source.reader(), &plan, "a", "summary", first, input);
    try commit(&source, &plan);
    try testing.expectEqual(Promotion.none, try planPromoteIntent(alloc, source.reader(), &plan, "a", "summary", second, true, true, null));
    try testing.expectEqual(@as(usize, 0), source.countPrefix(&familyPrefix(publication_audience_family)));
    try testing.expectEqual(Promotion.ordinary, try planPromoteIntent(alloc, source.reader(), &plan, "a", "summary", first, true, true, null));
    try commit(&source, &plan);

    input.frontier = "{\"t:3\":\"43\"}";
    input.retain_versions = 1;
    try planPublishIntent(alloc, source.reader(), &plan, "a", "summary", second, input);
    try commit(&source, &plan);
    try testing.expectEqual(Promotion.ordinary, try planPromoteIntent(alloc, source.reader(), &plan, "a", "summary", second, true, true, null));
    try commit(&source, &plan);
    const pruned = try historyKeyAlloc(alloc, "a", "summary", 1);
    defer alloc.free(pruned);
    try testing.expect((try source.reader().get(alloc, pruned)) == null);

    try planPublicationAudience(alloc, source.reader(), &plan, "second", "{\"t:3\":\"43\",\"t:4\":\"44\"}", &.{}, false);
    try planPublicationAudience(alloc, source.reader(), &plan, "unselected", "{\"t:5\":\"45\"}", &.{}, false);
    try commit(&source, &plan);
    var child = MemoryStore{ .alloc = alloc };
    defer child.deinit();
    _ = try copyHintsForRange(alloc, source.reader(), &plan, "m", "z");
    try commit(&child, &plan);
    const audience = try publicationAudienceAlloc(alloc, child.reader(), &.{ "summary", "second", "missing" });
    defer {
        for (audience) |table| alloc.free(table);
        alloc.free(audience);
    }
    const all = try publicationAudienceAlloc(alloc, child.reader(), null);
    defer {
        for (all) |table| alloc.free(table);
        alloc.free(all);
    }
    try testing.expectEqual(@as(usize, 5), all.len);
    try testing.expectError(error.Forbidden, requirePublicationAudience(alloc, child.reader(), null, audience));
    try requirePublicationAudience(alloc, child.reader(), null, &.{ "t:1", "t:2", "t:3", "t:4", "t:5" });
    try testing.expectEqual(@as(usize, 4), audience.len);
    for (audience, &[_][]const u8{ "t:1", "t:2", "t:3", "t:4" }) |actual, expected| try testing.expectEqualStrings(expected, actual);
    try requirePublicationAudience(alloc, child.reader(), &.{ "summary", "second" }, audience);
    try testing.expectError(error.Forbidden, requirePublicationAudience(alloc, child.reader(), &.{ "summary", "second" }, audience[0..3]));
}

test "a revised source row requires its own publication intent even for identical output" {
    const alloc = testing.allocator;
    var source = MemoryStore{ .alloc = alloc };
    defer source.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    const capture = try planRegister(alloc, source.reader(), &plan, "doc", "summary", &.{}, @splat(1));
    try commit(&source, &plan);

    const output = "unchanged generated result";
    var output_digest: Digest = undefined;
    Sha256.hash(output, &output_digest, .{});
    var inputs = [_]ManifestInput{.{
        .source = "source",
        .table_id = "srv:20",
        .key = "row:1",
        .revision = @splat(4),
        .row_digest = sourceRowDigest("{\"title\":\"same\",\"layout\":1}"),
    }};
    var input: PublishInput = .{
        .capture = capture,
        .tuples = &.{},
        .input_fingerprint = @splat(2),
        .frontier = "{\"srv:20\":\"43\"}",
        .inputs = &inputs,
        .record_publication_audience = true,
    };
    try planPublishIntent(alloc, source.reader(), &plan, "doc", "summary", output_digest, input);
    try commit(&source, &plan);
    const first_execution = contextExecutionIdentity(&input.input_fingerprint);
    inputs[0].row_digest = sourceRowDigest("{\"title\":\"same\",\"layout\":2}");
    input.input_fingerprint = @splat(3);
    const second_execution = contextExecutionIdentity(&input.input_fingerprint);
    try planPublishIntent(alloc, source.reader(), &plan, "doc", "summary", output_digest, input);
    try commit(&source, &plan);

    const intent_key = try intentKeyAlloc(alloc, "doc", "summary");
    defer alloc.free(intent_key);
    const raw_intent = (try source.reader().get(alloc, intent_key)).?;
    defer alloc.free(raw_intent);
    const evidence = try intentEvidence(alloc, intent_key, raw_intent);
    try testing.expect(evidence.row_digests);
    try testing.expect(!evidence.inherited_audience);

    try testing.expectError(error.InvalidContextIntent, planPromoteIntent(alloc, source.reader(), &plan, "doc", "summary", output_digest, true, false, second_execution));
    try testing.expectError(error.EnrichmentSourceChanged, planPromoteIntent(alloc, source.reader(), &plan, "doc", "summary", output_digest, true, true, first_execution));
    try testing.expectEqual(@as(usize, 0), plan.deletes.count());
    try testing.expectEqual(@as(usize, 0), plan.puts.count());

    try testing.expectEqual(Promotion.inherited, try planPromoteIntent(alloc, source.reader(), &plan, "doc", "summary", output_digest, true, true, second_execution));
    try commit(&source, &plan);
    const raw = (try loadBoundManifest(alloc, source.reader(), "doc", "summary", output)).?;
    defer alloc.free(raw);
    var manifest = try decodeManifestAlloc(alloc, raw);
    defer manifest.deinit();
    const fields = manifest.value().object;
    try testing.expectEqual(@as(i64, manifest_format_with_row_digests), fields.get("format").?.integer);
    const witnessed = fields.get("inputs").?.array.items[0];
    try testing.expectEqual(inputs[0].row_digest, try manifestRowDigest(witnessed));
    try testing.expectEqual(inputs[0].revision, parseRevision(witnessed.object.get("revision").?.string).?);
}

test "inherited publication audience binds to the output without changing the source frontier" {
    const alloc = testing.allocator;
    var source = MemoryStore{ .alloc = alloc };
    defer source.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    const capture = try planRegister(alloc, source.reader(), &plan, "doc", "summary", &.{}, @splat(1));
    try commit(&source, &plan);

    const output = "generated result";
    var digest: Digest = undefined;
    Sha256.hash(output, &digest, .{});
    var input: PublishInput = .{
        .capture = capture,
        .tuples = &.{},
        .input_fingerprint = @splat(2),
        .frontier = "{\"srv:20\":\"43\"}",
    };
    try planPublishIntent(alloc, source.reader(), &plan, "doc", "summary", digest, input);
    try commit(&source, &plan);
    const intent_key = try intentKeyAlloc(alloc, "doc", "summary");
    defer alloc.free(intent_key);
    const legacy_intent = (try source.reader().get(alloc, intent_key)).?;
    defer alloc.free(legacy_intent);
    try testing.expect(std.mem.indexOf(u8, legacy_intent, "inherited_source_table_ids") == null);

    input.inherited_source_table_ids = &.{ "srv:10", "srv:20" };
    try testing.expectError(error.InvalidDependencyState, planPublishIntent(alloc, source.reader(), &plan, "doc", "summary", digest, input));
    input.record_publication_audience = true;
    try planPublishIntent(alloc, source.reader(), &plan, "doc", "summary", digest, input);
    try commit(&source, &plan);
    try testing.expectEqual(Promotion.none, try planPromoteIntent(alloc, source.reader(), &plan, "doc", "summary", @splat(0), true, true, null));
    // Another execution for the same bytes must neither publish nor consume
    // the newer intent. Missing execution authority is also rejected.
    try testing.expectError(error.EnrichmentSourceChanged, planPromoteIntent(alloc, source.reader(), &plan, "doc", "summary", digest, true, true, null));
    const other_fingerprint: Digest = @splat(3);
    try testing.expectError(error.EnrichmentSourceChanged, planPromoteIntent(alloc, source.reader(), &plan, "doc", "summary", digest, true, true, contextExecutionIdentity(&other_fingerprint)));
    try testing.expectEqual(@as(usize, 0), plan.deletes.count());
    try testing.expectEqual(@as(usize, 0), plan.puts.count());
    try testing.expectEqual(@as(usize, 0), source.countPrefix(&publication_audience_prefix));
    try testing.expectEqual(Promotion.inherited, try planPromoteIntent(alloc, source.reader(), &plan, "doc", "summary", digest, true, true, contextExecutionIdentity(&input.input_fingerprint)));
    try commit(&source, &plan);
    try testing.expectEqual(@as(usize, 2), source.countPrefix(&publication_audience_prefix));

    const raw = (try loadBoundManifest(alloc, source.reader(), "doc", "summary", output)).?;
    defer alloc.free(raw);
    var manifest = try decodeManifestAlloc(alloc, raw);
    defer manifest.deinit();
    const object = manifest.value().object;
    try testing.expectEqual(@as(i64, manifest_format_with_inherited_audience), object.get("format").?.integer);
    try testing.expectEqualStrings(input.frontier, object.get("frontier").?.string);
    const inherited = object.get("inherited_source_table_ids").?.array.items;
    try testing.expectEqual(input.inherited_source_table_ids.len, inherited.len);
    for (input.inherited_source_table_ids, inherited) |expected, item| try testing.expectEqualStrings(expected, item.string);
    try requirePublicationAudience(alloc, source.reader(), &.{"summary"}, &.{ "srv:10", "srv:20" });
    try testing.expectError(error.Forbidden, requirePublicationAudience(alloc, source.reader(), &.{"summary"}, &.{"srv:20"}));
    try testing.expect((try loadBoundManifest(alloc, source.reader(), "doc", "summary", "different result")) == null);
    const prefix = try publicationAudiencePrefixAlloc(alloc, "summary");
    defer alloc.free(prefix);
    const inherited_key = try std.mem.concat(alloc, u8, &.{ prefix, "srv:10" });
    defer alloc.free(inherited_key);
    try plan.delete(inherited_key);
    try commit(&source, &plan);
    try testing.expect((try loadBoundManifest(alloc, source.reader(), "doc", "summary", output)) == null);
    try planAudienceIdentity(alloc, source.reader(), &plan, prefix, "srv:10");
    try planAudienceIdentity(alloc, source.reader(), &plan, prefix, missing_restored_audience);
    try commit(&source, &plan);
    try testing.expect((try loadBoundManifest(alloc, source.reader(), "doc", "summary", output)) == null);
}

test "statement audience does not borrow a later grant for an earlier query" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var sql = try ctx.parsePublicJson(a,
        \\{"s":{"query":{"table":"hydration","sql":{"statement":"SELECT _id FROM membership"},"limit":2},"fields":["title"]}}
    , "");
    defer sql.deinit();
    var graph = try ctx.parsePublicJson(a,
        \\{"s":{"query":{"table":"hydration","cypher":{"graph":"refs","query":"MATCH (n) RETURN n"},"limit":2},"fields":["title"]}}
    , "");
    defer graph.deinit();
    var direct = try ctx.parsePublicJson(a,
        \\{"s":{"document":{"table":"hydration","key_from":"/membership"},"fields":["title"]}}
    , "");
    defer direct.deinit();
    var manifest = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"queries":[{"source":"s","complete":false,"member_count":0}],"inherited_source_table_ids":["srv:20"]}
    , .{});
    for ([_]*const ctx.Config{ &sql, &graph }) |decl| {
        const digest = try std.fmt.allocPrint(a, "{x}", .{&decl.digest()});
        try manifest.object.put(a, "config_digest", .{ .string = digest });
        try testing.expect(try requiresUnqualifiedStatementRead(a, manifest.object, decl));
        try testing.expect(try requiresUnqualifiedStatementRead(a, manifest.object, &direct));
        try testing.expect(try requiresUnqualifiedStatementRead(a, manifest.object, null));
    }
    const marker = try (StatementAudience{ .source_id = 20, .sql_table_id = 10 }).encode(a);
    manifest.object.getPtr("inherited_source_table_ids").?.array.items[0] = .{ .string = marker };
    try testing.expect(!try requiresUnqualifiedStatementRead(a, manifest.object, null));
    manifest.object.getPtr("inherited_source_table_ids").?.array.items[0] = .{ .string = "statement:v1:?" };
    try testing.expectError(error.InvalidDependencyState, requiresUnqualifiedStatementRead(a, manifest.object, null));
}

test "statement audience survives publication and split but never certifies row-only access" {
    const a = testing.allocator;
    var source = MemoryStore{ .alloc = a };
    defer source.deinit();
    var plan = Plan.init(a);
    defer plan.deinit();
    const capture = try planRegister(a, source.reader(), &plan, "doc", "summary", &.{}, @splat(1));
    try commit(&source, &plan);
    const id = try (StatementAudience{ .source_id = 20, .sql_table_id = 10 }).encode(a);
    defer a.free(id);
    const ids = [_][]const u8{ "srv:20", id };
    const output = "statement result";
    var digest: Digest = undefined;
    Sha256.hash(output, &digest, .{});
    var input: PublishInput = .{
        .capture = capture,
        .tuples = &.{},
        .input_fingerprint = @splat(2),
        .frontier = "{\"srv:20\":\"43\"}",
        .inherited_source_table_ids = &ids,
        .inherited_rows = &.{.{ .table_id = "srv:20", .key = "ordinary", .row_digest = sourceRowDigest("{}") }},
        .record_publication_audience = true,
        .statement_coverage = true,
    };
    try testing.expectError(error.InvalidDependencyState, planPublishIntent(a, source.reader(), &plan, "doc", "summary", digest, input));
    input.inherited_rows = &.{};
    try planPublishIntent(a, source.reader(), &plan, "doc", "summary", digest, input);
    try commit(&source, &plan);
    try testing.expectEqual(Promotion.inherited, try planPromoteIntent(a, source.reader(), &plan, "doc", "summary", digest, true, true, contextExecutionIdentity(&input.input_fingerprint)));
    try commit(&source, &plan);
    const bound = (try loadBoundManifestEvidence(a, source.reader(), "doc", "summary", output)).?;
    defer a.free(bound.encoded);
    try testing.expect(!bound.evidence.hasRows());
    var manifest = try decodeManifestAlloc(a, bound.encoded);
    defer manifest.deinit();
    try testing.expectEqualStrings(id, manifest.value().object.get("inherited_source_table_ids").?.array.items[1].string);
    try testing.expect(try publicationAudienceQualified(a, source.reader(), "summary", &ids));
    var child = MemoryStore{ .alloc = a };
    defer child.deinit();
    _ = try copyHintsForRange(a, source.reader(), &plan, "m", "z");
    try commit(&child, &plan);
    const covered = try coveredPublicationIdentityAlloc(a, "srv:20");
    defer a.free(covered);
    try requirePublicationAudience(a, child.reader(), &.{"summary"}, &.{ covered, id });
    try testing.expectError(error.Forbidden, requirePublicationAudience(a, child.reader(), &.{"summary"}, &ids));
    // A range merge or retained publication introduces an earlier
    // contribution from the same hydration table. The covered grant
    // must no longer authorize the entire index.
    try planPublicationAudience(a, child.reader(), &plan, "summary", input.frontier, &.{}, false);
    try commit(&child, &plan);
    try testing.expectError(error.Forbidden, requirePublicationAudience(a, child.reader(), null, &.{ covered, id }));
    try requirePublicationAudience(a, child.reader(), null, &.{ covered, "srv:20", id });
    try testing.expectError(error.Forbidden, requirePublicationAudience(a, child.reader(), null, &.{ "srv:10", "srv:20" }));
}

test "statement audience stays unqualified on raw restore and common-cut rebinding" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const scope: @import("../restore_staging_contract.zig").Scope = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .source_artifact_digest = @splat(3),
        .source_namespace = .{ .table_id = 20, .shard_id = 21, .range_id = 22 },
        .target_namespace = .{ .table_id = 300, .shard_id = 301, .range_id = 302 },
        .target_schema_digest = @splat(6),
        .preserve_artifacts = true,
        .audience_bindings = &.{ .{ .source_table = 10, .target_table = 200 }, .{ .source_table = 20, .target_table = 300 } },
    };
    const prefix = try publicationAudiencePrefixAlloc(a, "summary");
    for ([_][]const u8{ "covered:", "covered:v2:srv:5", "covered:v1:srv:01", "covered:v1:covered:v1:", "covered:v1:restore:inherited" }) |invalid| {
        try testing.expectError(error.InvalidDependencyState, publicationTableIdentity(invalid));
    }
    for ([_][]const u8{ "", "srv:20", "srv:10" }, [_][]const u8{ "srv:300", "srv:300", "srv:200" }) |from, to| {
        const covered = try coveredPublicationIdentityAlloc(a, from);
        const key = try std.mem.concat(a, u8, &.{ prefix, covered });
        try validatePublicationAudienceEntry(key, "");
        const raw = (try unbindRestoredServerAudienceKeyAlloc(a, key, "")).?;
        try testing.expect(isUnqualifiedRestoredAudience(raw[prefix.len..]));
        const rebound = try rebindRestoredAudience(a, key, scope, null);
        const expected = try coveredPublicationIdentityAlloc(a, to);
        try testing.expectEqualStrings(expected, rebound[prefix.len..]);
        const archived = try rebindPublicationAudienceToArchive(a, key, scope.source_artifact_digest);
        try testing.expectEqualStrings(rebound, try rebindRestoredAudience(a, archived, scope, scope.source_artifact_digest));
    }
    for ([_]StatementAudience{
        .{ .source_id = 20 },
        .{ .source_id = 20, .sql_table_id = 10 },
        .{ .source_id = 20, .graph = .{ .name = "graph", .graph_id = 8, .graph_revision = 9, .sources = &.{ 10, 20 }, .binding_digest = @splat(2) } },
    }) |statement| {
        const id = try statement.encode(a);
        const key = try std.mem.concat(a, u8, &.{ prefix, id });
        try validatePublicationAudienceEntry(key, "");
        const raw = (try unbindRestoredServerAudienceKeyAlloc(a, key, "")).?;
        const archived = try rebindPublicationAudienceToArchive(a, key, scope.source_artifact_digest);
        const remapped = try rebindRestoredAudience(a, key, scope, null);
        try testing.expectEqualStrings(archived, remapped);
        try testing.expectEqualStrings(archived, try rebindRestoredAudience(a, archived, scope, scope.source_artifact_digest));
        for ([_][]const u8{ raw, archived }) |denied| {
            const restored = denied[prefix.len..];
            try testing.expect(isUnqualifiedRestoredAudience(restored));
            var store = MemoryStore{ .alloc = a };
            defer store.deinit();
            var plan = Plan.init(a);
            defer plan.deinit();
            try plan.put(denied, "");
            try commit(&store, &plan);
            try testing.expectError(error.Forbidden, requirePublicationAudience(a, store.reader(), &.{"summary"}, &.{restored}));
            try testing.expect(!try publicationAudienceQualified(a, store.reader(), "summary", &.{restored}));
        }
    }
    const ordinary = try std.mem.concat(a, u8, &.{ prefix, "srv:10" });
    try testing.expectEqualStrings("srv:200", (try rebindRestoredAudience(a, ordinary, scope, null))[prefix.len..]);
}

test "statement audience rejects malformed inherited intents and cumulative records" {
    const a = testing.allocator;
    var store = MemoryStore{ .alloc = a };
    defer store.deinit();
    var plan = Plan.init(a);
    defer plan.deinit();
    const prefix = try publicationAudiencePrefixAlloc(a, "summary");
    defer a.free(prefix);
    const malformed = "statement:v2:AAAAAAAAABEA";
    try testing.expectError(error.InvalidDependencyState, validateInheritedAudienceIdentity(malformed));
    try testing.expectError(error.InvalidDependencyState, validateInheritedAudienceIdentity("unknown:20"));
    const intent = try intentKeyAlloc(a, "doc", "summary");
    defer a.free(intent);
    try testing.expectError(error.InvalidDependencyState, intentEvidence(a, intent, "{\"inherited_source_table_ids\":[\"statement:v1:?\"]}"));
    try testing.expectError(error.InvalidDependencyState, planAudienceIdentity(a, store.reader(), &plan, prefix, malformed));
    const key = try std.mem.concat(a, u8, &.{ prefix, malformed });
    defer a.free(key);
    try testing.expectError(error.InvalidDependencyState, validatePublicationAudienceEntry(key, ""));
    try testing.expectError(error.InvalidDependencyState, unbindRestoredServerAudienceKeyAlloc(a, key, ""));
    try plan.put(key, "");
    try commit(&store, &plan);
    try testing.expectError(error.InvalidDependencyState, publicationAudienceAlloc(a, store.reader(), null));
    try testing.expectError(error.InvalidDependencyState, requirePublicationAudience(a, store.reader(), &.{"summary"}, &.{malformed}));
    try testing.expectError(error.InvalidDependencyState, publicationAudienceQualified(a, store.reader(), "summary", &.{malformed}));
    try testing.expectError(error.InvalidDependencyState, copyHintsForRange(a, store.reader(), &plan, "", ""));
}

test "inherited row manifest binds sorted exact rows to an accepted publication" {
    const alloc = testing.allocator;
    var source = MemoryStore{ .alloc = alloc };
    defer source.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    const capture = try planRegister(alloc, source.reader(), &plan, "doc", "summary", &.{}, @splat(1));
    try commit(&source, &plan);

    const output = "same bytes from upstream";
    var output_digest: Digest = undefined;
    Sha256.hash(output, &output_digest, .{});
    const row = BoundSourceRow{ .table_id = "srv:10", .key = "captured:1", .row_digest = sourceRowDigest("{\"value\":1}") };
    const another = BoundSourceRow{ .table_id = "srv:11", .key = "captured:1", .row_digest = sourceRowDigest("{\"value\":2}") };
    var input: PublishInput = .{
        .capture = capture,
        .tuples = &.{},
        .input_fingerprint = @splat(3),
        .frontier = "{\"srv:20\":\"43\"}",
        .inherited_source_table_ids = &.{ "srv:10", "srv:11" },
        .inputs = &.{.{
            .source = "parent",
            .table_id = "srv:20",
            .key = "parent:1",
            .revision = @splat(4),
            .row_digest = sourceRowDigest("{}"),
        }},
        .record_publication_audience = true,
    };
    input.inherited_rows = &.{row};
    try testing.expectError(error.InvalidDependencyState, planPublishIntent(alloc, source.reader(), &plan, "doc", "summary", output_digest, input));
    input.inherited_rows = &.{ another, row };
    try testing.expectError(error.InvalidDependencyState, planPublishIntent(alloc, source.reader(), &plan, "doc", "summary", output_digest, input));
    input.inherited_rows = &.{ row, row, another };
    try testing.expectError(error.InvalidDependencyState, planPublishIntent(alloc, source.reader(), &plan, "doc", "summary", output_digest, input));

    input.inherited_rows = &.{ row, another };
    try planPublishIntent(alloc, source.reader(), &plan, "doc", "summary", output_digest, input);
    try commit(&source, &plan);
    const intent_key = try intentKeyAlloc(alloc, "doc", "summary");
    defer alloc.free(intent_key);
    const intent = (try source.reader().get(alloc, intent_key)).?;
    defer alloc.free(intent);
    const intent_evidence = try intentEvidence(alloc, intent_key, intent);
    try testing.expect(intent_evidence.inherited_audience);
    try testing.expect(intent_evidence.inherited_rows);
    try testing.expect(intent_evidence.row_digests);
    try testing.expectError(error.EnrichmentSourceChanged, planPromoteIntent(alloc, source.reader(), &plan, "doc", "summary", output_digest, true, true, contextExecutionIdentity(&@as(Digest, @splat(2)))));
    try testing.expectEqual(@as(usize, 0), plan.deletes.count());
    try testing.expectEqual(Promotion.inherited, try planPromoteIntent(alloc, source.reader(), &plan, "doc", "summary", output_digest, true, true, contextExecutionIdentity(&input.input_fingerprint)));
    try commit(&source, &plan);

    const raw = (try loadBoundManifest(alloc, source.reader(), "doc", "summary", output)).?;
    defer alloc.free(raw);
    var manifest = try decodeManifestAlloc(alloc, raw);
    defer manifest.deinit();
    const object = manifest.value().object;
    const evidence = try manifestEvidence(alloc, object);
    try testing.expect(evidence.inherited_rows);
    try testing.expect(evidence.direct_rows);
    try testing.expectEqual(@as(i64, manifest_format_with_inherited_rows), object.get("format").?.integer);
    const rows = object.get("inherited_rows").?.array.items;
    try testing.expectEqual(@as(usize, 2), rows.len);
    try testing.expectEqual(row.row_digest, (try manifestRowDigest(rows[0])).?);
    try testing.expectEqual(another.row_digest, (try manifestRowDigest(rows[1])).?);
    try testing.expect((try loadBoundManifest(alloc, source.reader(), "doc", "summary", "different output")) == null);
    var impact = try queryImpactWithEvidence(alloc, source.reader(), "srv:20", "parent:1", null, "", 8, "", "", 4096);
    defer impact.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), impact.rows.items.len);
    try testing.expectEqualStrings(raw, impact.rows.items[0].manifest.?);
    try testing.expect(!impact.evidence_truncated);
    const prefix = try publicationAudiencePrefixAlloc(alloc, "summary");
    defer alloc.free(prefix);
    try planAudienceIdentity(alloc, source.reader(), &plan, prefix, missing_restored_audience);
    try commit(&source, &plan);
    try testing.expect((try loadBoundManifest(alloc, source.reader(), "doc", "summary", output)) == null);
    var quarantined = try queryImpactWithEvidence(alloc, source.reader(), "srv:20", "parent:1", null, "", 8, "", "", 4096);
    defer quarantined.deinit(alloc);
    try testing.expectEqual(@as(usize, 0), quarantined.rows.items.len);
    try testing.expect(quarantined.evidence_truncated);
}

test "archived lineage uses passive scoped keys and requires output-bound row evidence" {
    const a = testing.allocator;
    const key = try archivedLineageKeyAlloc(a, "doc\x00one", "brief");
    defer a.free(key);
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const parsed = try parseArchivedLineageKey(scratch.allocator(), key);
    try testing.expectEqualStrings("doc\x00one", parsed.doc);
    try testing.expectEqualStrings("brief", parsed.artifact);
    try testing.expectError(error.InvalidDependencyState, parseArchivedLineageKey(scratch.allocator(), key[0 .. key.len - 1]));
    const runtime = try stateKeyAlloc(a, "doc\x00one", "brief");
    defer a.free(runtime);
    try testing.expectError(error.InvalidDependencyState, parseArchivedLineageKey(scratch.allocator(), runtime));
    var manifest: Manifest = .{ .version = 1, .generation = 1, .input_fingerprint = @splat(1), .config_digest = @splat(2) };
    const legacy = try encodeManifestAlloc(a, manifest);
    defer a.free(legacy);
    try testing.expectError(error.InvalidDependencyState, validateArchivedLineageEntry(a, key, legacy));
    manifest.output_digest = sourceRowDigest("output");
    manifest.inputs = &.{.{
        .source = "source",
        .table_id = "srv:20",
        .key = "parent:1",
        .revision = @splat(3),
        .row_digest = sourceRowDigest("{}"),
    }};
    const bound = try encodeManifestAlloc(a, manifest);
    defer a.free(bound);
    try validateArchivedLineageEntry(a, key, bound);
}

test "restore remaps a bound manifest without carrying old subscriptions or freshness" {
    const alloc = testing.allocator;
    var destination = MemoryStore{ .alloc = alloc };
    defer destination.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    var old = try ctx.parsePublicJson(alloc,
        \\{"peer":{"document":{"table":"parent","key_from":"/parent"},"fields":["_artifacts.summary"]}}
    , "");
    defer old.deinit();
    @constCast(&old.sources[0]).table_id = "srv:10";
    const old_declaration = try old.canonicalJsonAlloc(alloc);
    defer alloc.free(old_declaration);
    var target = try ctx.parseStoredJson(alloc, old_declaration);
    defer target.deinit();
    @constCast(&target.sources[0]).table_id = "srv:200";
    const target_declaration = try target.canonicalJsonAlloc(alloc);
    defer alloc.free(target_declaration);

    const output = "bound archived output";
    var output_digest: Digest = undefined;
    Sha256.hash(output, &output_digest, .{});
    const ancestor1 = sourceRowDigest("{\"title\":\"ancestor 1\"}");
    const ancestor2 = sourceRowDigest("{\"title\":\"ancestor 2\"}");
    const archived = try encodeManifestAlloc(alloc, .{
        .version = 17,
        .generation = 8,
        .input_fingerprint = @splat(5),
        .config_digest = old.digest(),
        .output_digest = output_digest,
        .frontier = "{\"srv:10\":\"old applied position\"}",
        .inherited_source_table_ids = &.{ "srv:30", "srv:31" },
        .inherited_rows = &.{
            .{ .table_id = "srv:30", .key = "ancestor:1", .row_digest = ancestor1 },
            .{ .table_id = "srv:31", .key = "ancestor:2", .row_digest = ancestor2 },
        },
        .inputs = &.{.{
            .source = "peer",
            .table_id = "srv:10",
            .key = "parent:1",
            .revision = @splat(4),
            .row_digest = sourceRowDigest("{}"),
        }},
    });
    defer alloc.free(archived);
    const restore = @import("../restore_staging_contract.zig");
    var bindings = [_]restore.AudienceBinding{
        .{ .source_table = 10, .target_table = 200 },
        .{ .source_table = 20, .target_table = 300 },
        .{ .source_table = 30, .target_table = 500 },
        .{ .source_table = 31, .target_table = 400 },
    };
    var scope: restore.Scope = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .source_artifact_digest = @splat(3),
        .source_descriptor_digest = @splat(4),
        .source_namespace = .{ .table_id = 20, .shard_id = 21, .range_id = 22 },
        .target_namespace = .{ .table_id = 300, .shard_id = 301, .range_id = 302 },
        .target_schema_digest = @splat(6),
        .preserve_artifacts = true,
        .audience_bindings = &bindings,
    };
    try testing.expect(!try planRestoreBoundManifest(alloc, destination.reader(), &plan, "doc", "brief", archived, output, old_declaration, target_declaration, scope, null));
    try testing.expectEqual(@as(usize, 0), plan.puts.count());
    const prefix = try publicationAudiencePrefixAlloc(alloc, "brief");
    defer alloc.free(prefix);
    for ([_][]const u8{ "srv:200", "srv:400", "srv:500" }) |id| {
        try planAudienceIdentity(alloc, destination.reader(), &plan, prefix, id);
    }
    try commit(&destination, &plan);

    const reader = destination.reader();
    try testing.expect(!try planRestoreBoundManifest(alloc, reader, &plan, "doc", "brief", archived, "replaced output", old_declaration, target_declaration, scope, null));
    try testing.expect(!try planRestoreBoundManifest(alloc, reader, &plan, "doc", "brief", archived, output, old_declaration, old_declaration, scope, null));
    scope.audience_bindings = bindings[0..3];
    try testing.expect(!try planRestoreBoundManifest(alloc, reader, &plan, "doc", "brief", archived, output, old_declaration, target_declaration, scope, null));
    scope.audience_bindings = &bindings;
    bindings[3].target_table = 500;
    try testing.expect(!try planRestoreBoundManifest(alloc, reader, &plan, "doc", "brief", archived, output, old_declaration, target_declaration, scope, null));
    bindings[3].target_table = 400;
    try testing.expectEqual(@as(usize, 0), plan.puts.count());
    try testing.expect(try planRestoreBoundManifest(alloc, reader, &plan, "doc", "brief", archived, output, old_declaration, target_declaration, scope, null));
    try testing.expect(try planRestoreBoundManifest(alloc, reader, &plan, "doc", "brief", archived, output, old_declaration, target_declaration, scope, null));
    try commit(&destination, &plan);
    try testing.expect(try planRestoreBoundManifest(alloc, reader, &plan, "doc", "brief", archived, output, old_declaration, target_declaration, scope, null));
    try testing.expectEqual(@as(usize, 0), plan.puts.count());

    var state = (try loadState(alloc, reader, null, "doc", "brief")).?;
    defer state.deinit(alloc);
    try testing.expectEqual(Freshness.stale, state.freshness);
    try testing.expectEqual(@as(usize, 0), state.tuples.len);
    try testing.expectEqualStrings("{\"srv:200\":\"\"}", state.frontier);
    const raw = (try loadBoundManifest(alloc, reader, "doc", "brief", output)).?;
    defer alloc.free(raw);
    var manifest = try decodeManifestAlloc(alloc, raw);
    defer manifest.deinit();
    try testing.expect(manifest.consumed("srv:200", "parent:1", @splat(4)));
    try testing.expect(!manifest.consumed("srv:10", "parent:1", null));
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const rows = try manifestInheritedRowsAlloc(arena.allocator(), manifest.value().object);
    try testing.expectEqualStrings("srv:400", rows[0].table_id);
    try testing.expectEqual(ancestor2, rows[0].row_digest);
    try testing.expectEqualStrings("srv:500", rows[1].table_id);
    try testing.expectEqual(ancestor1, rows[1].row_digest);
    var impact = try queryImpactWithEvidence(alloc, reader, "srv:200", "parent:1", null, "", 8, "", "", 4096);
    defer impact.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), impact.rows.items.len);
    try testing.expectEqual(Freshness.stale, impact.rows.items[0].freshness);
    try testing.expectEqualStrings(raw, impact.rows.items[0].manifest.?);
}

test "split copies delivered inbox notices and publish intents for the moved range" {
    const alloc = testing.allocator;
    var src = MemoryStore{ .alloc = alloc };
    defer src.deinit();
    var plan = Plan.init(alloc);
    defer plan.deinit();
    // An inbox notice (every group applies it to its own range) and intents
    // for documents inside and outside the moved range.
    var inbox_key: [36]u8 = undefined;
    @memcpy(inbox_key[0..4], &familyPrefix(0x07));
    @memset(inbox_key[4..], 0xab);
    try plan.put(&inbox_key, "notice");
    const capture = Capture{ .generation = 0, .config_digest = @splat(1) };
    try planPublishIntent(alloc, src.reader(), &plan, "m:1", "summary", @splat(1), .{ .capture = capture, .tuples = &.{}, .input_fingerprint = @splat(2) });
    try planPublishIntent(alloc, src.reader(), &plan, "z:9", "summary", @splat(1), .{ .capture = capture, .tuples = &.{}, .input_fingerprint = @splat(2) });
    try commit(&src, &plan);
    const key = try intentKeyAlloc(alloc, "m:1", "summary");
    defer alloc.free(key);
    try testing.expectEqualStrings("m:1", intentDocKey(key).?);
    var dest_plan = Plan.init(alloc);
    defer dest_plan.deinit();
    _ = try copyHintsForRange(alloc, src.reader(), &dest_plan, "m", "n");
    var dest = MemoryStore{ .alloc = alloc };
    defer dest.deinit();
    try dest.apply(&dest_plan);
    try testing.expectEqual(@as(usize, 1), dest.countPrefix(&familyPrefix(0x07)));
    try testing.expectEqual(@as(usize, 1), dest.countPrefix(&familyPrefix(intent_family)));
}
