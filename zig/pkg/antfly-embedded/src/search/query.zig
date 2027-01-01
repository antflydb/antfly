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

//! Query filters for bitmap-based document filtering.
//!
//! Filters produce RoaringBitmaps of matching doc IDs without scoring.
//! This separates filtering from scoring — the key improvement over bleve
//! which intermixes the two.
//!
//! Filters compose via bitmap AND/OR/ANDNOT (SIMD-accelerated):
//!   - TermFilter: exact term match from inverted index
//!   - BoolFilter: AND/OR/NOT composition of sub-filters
//!   - PrefixFilter: prefix match via FST range iteration
//!   - MatchAll: matches all documents in the segment

const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const Allocator = std.mem.Allocator;
const wildcard_mod = @import("wildcard.zig");
const roaring = @import("../encoding/roaring.zig");
const inverted = @import("../section/inverted.zig");
const segment_mod = @import("../segment.zig");
const index_mod = @import("../index.zig");
const fst = @import("antfly_fst");
const levenshtein = @import("levenshtein.zig");
const regex_mod = @import("regex.zig");
const typed_dv = @import("../section/typed_doc_values.zig");
const geo = @import("geo.zig");
const synonyms_mod = @import("../section/synonyms.zig");

// Range-backed codecs propagate storage failures as well as decode failures.
// A failed read must never be converted into an empty filter result.
pub const FilterError = anyerror;

pub const ExecutionControl = @import("execution_control.zig").ExecutionControl;

const geo_filter_earth_radius_meters: f64 = 6371008.8;

/// A filter that produces a bitmap of matching document IDs.
pub const Filter = union(enum) {
    term: TermFilter,
    bool_filter: BoolFilter,
    prefix: PrefixFilter,
    phrase: PhraseFilter,
    fuzzy: FuzzyFilter,
    range: RangeFilter,
    geo_distance: GeoDistanceFilter,
    geo_bbox: GeoBBoxFilter,
    wildcard: WildcardFilter,
    doc_id: DocIdFilter,
    doc_num: DocNumFilter,
    bool_field: BoolFieldFilter,
    multi_phrase: MultiPhraseFilter,
    date_range: DateRangeFilter,
    regexp: RegexpFilter,
    term_range: TermRangeFilter,
    ip_range: IPRangeFilter,
    geo_shape: GeoShapeFilter,
    match_none: void,
    match_all: void,

    pub fn withControl(self: Filter, control: ExecutionControl) Filter {
        var result = self;
        switch (result) {
            .bool_filter => |*f| f.control = control,
            .prefix => |*f| f.control = control,
            .fuzzy => |*f| f.control = control,
            .wildcard => |*f| f.control = control,
            .regexp => |*f| f.control = control,
            .term_range => |*f| f.control = control,
            inline .range, .date_range, .bool_field => |*f| f.control = control,
            else => {},
        }
        return result;
    }

    /// Execute this filter against a single segment, returning matching doc IDs.
    pub fn execute(self: Filter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        seg.beginAccess();
        defer seg.endAccess();
        switch (self) {
            inline .prefix, .wildcard, .regexp, .fuzzy => |filter| if (filter.control.pattern_cache) |cache| return cache.execute(alloc, self, seg, filter.control),
            else => {},
        }
        return switch (self) {
            .term => |f| f.execute(alloc, seg),
            .bool_filter => |f| f.execute(alloc, seg),
            .prefix => |f| f.execute(alloc, seg),
            .phrase => |f| f.execute(alloc, seg),
            .fuzzy => |f| f.execute(alloc, seg),
            .range => |f| f.execute(alloc, seg),
            .geo_distance => |f| f.execute(alloc, seg),
            .geo_bbox => |f| f.execute(alloc, seg),
            .wildcard => |f| f.execute(alloc, seg),
            .doc_id => |f| f.execute(alloc, seg),
            .doc_num => |f| f.executeWithOffset(alloc, seg, 0),
            .bool_field => |f| f.execute(alloc, seg),
            .multi_phrase => |f| f.execute(alloc, seg),
            .date_range => |f| f.execute(alloc, seg),
            .regexp => |f| f.execute(alloc, seg),
            .term_range => |f| f.execute(alloc, seg),
            .ip_range => |f| f.execute(alloc, seg),
            .geo_shape => |f| f.execute(alloc, seg),
            .match_none => matchNone(alloc),
            .match_all => matchAll(alloc, seg),
        };
    }

    pub fn executeWithOffset(self: Filter, alloc: Allocator, seg: *const index_mod.SegmentEntry, doc_offset: u32) FilterError!roaring.RoaringBitmap {
        return switch (self) {
            .bool_filter => |f| f.executeWithOffset(alloc, seg, doc_offset),
            .doc_num => |f| f.executeWithOffset(alloc, seg, doc_offset),
            else => self.execute(alloc, seg),
        };
    }

    pub fn executeWithinScope(self: Filter, alloc: Allocator, seg: *const index_mod.SegmentEntry, offset: u32, scope: *const roaring.RoaringBitmap, control: ExecutionControl) FilterError!roaring.RoaringBitmap {
        try control.check();
        if (scope.cardinality() == 0) return roaring.RoaringBitmap.init(alloc);
        return switch (self.withControl(control)) {
            .match_all => scope.cloneExact(alloc),
            .match_none => roaring.RoaringBitmap.init(alloc),
            .bool_filter => |f| f.executeWithScope(alloc, seg, offset, scope),
            .doc_num => |f| f.refine(alloc, seg, offset, scope),
            .term => |f| f.executeWithScope(alloc, seg, scope, control),
            .phrase => |f| f.executeWithScope(alloc, seg, scope, control),
            .multi_phrase => |f| f.executeWithScope(alloc, seg, scope, control),
            .prefix => |f| f.executeInternal(alloc, seg, false, null, scope),
            .fuzzy => |f| f.executeInternal(alloc, seg, false, null, scope),
            .regexp => |f| f.executeInternal(alloc, seg, false, null, scope),
            .term_range => |f| f.executeWithScope(alloc, seg, scope),
            .wildcard => |f| f.executeInternal(alloc, seg, false, null, scope),
            inline .range, .date_range, .bool_field => |f| f.executeWithScope(alloc, seg, scope),
            else => {
                var rows = try self.withControl(control).executeWithOffset(alloc, seg, offset);
                rows.andWith(scope);
                return rows;
            },
        };
    }

    fn matchNone(alloc: Allocator) roaring.RoaringBitmap {
        return roaring.RoaringBitmap.init(alloc);
    }

    fn matchAll(alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        var bm = roaring.RoaringBitmap.init(alloc);
        errdefer bm.deinit();
        try bm.addRange(0, seg.reader.doc_count);
        return bm;
    }
};

/// Exact header-only counts for unmasked segments. Unsupported Boolean,
/// synonym, positional and predicate cases retain ordinary bitmap execution.
pub fn exactSegmentCardinality(a: Allocator, input: Filter, seg: *const index_mod.SegmentEntry) !?u32 {
    var filter = input;
    for (0..32) |_| {
        if (filter != .bool_filter) break;
        const boolean = filter.bool_filter;
        try boolean.control.check();
        if (boolean.should.len != 0 or boolean.must_not.len != 0) return null;
        if (boolean.must.len == 0) return 0;
        var child: ?Filter = null;
        for (boolean.must) |required| {
            if (required == .match_all) continue;
            if (child != null) return null;
            child = required;
        }
        filter = child orelse .{ .match_all = {} };
    }
    return switch (filter) {
        .match_all => seg.reader.doc_count,
        .match_none => 0,
        .term => |term| blk: {
            if (try seg.reader.getSection(term.field, .synonym) != null) break :blk null;
            var inverted_reader = (try seg.reader.invertedIndexScoped(a, term.field)) orelse break :blk 0;
            defer inverted_reader.deinit();
            const found = (try inverted_reader.lookup(term.term)) orelse break :blk 0;
            break :blk found.docFreq();
        },
        else => null,
    };
}

/// Header-count-compatible term membership, retaining a single chunk rather
/// than expanding all postings. The lease keeps borrowed segment bytes valid.
pub const ExactTermProbe = struct {
    lease: index_mod.IndexSnapshot.SegmentLease,
    reader: inverted.ScopedInvertedIndexReader,
    postings: inverted.PostingsIterator,
    pub fn init(a: Allocator, input: Filter, snapshot: *const index_mod.IndexSnapshot, ordinal: usize) !?ExactTermProbe {
        var filter = input;
        for (0..32) |_| {
            if (filter != .bool_filter) break;
            const boolean = filter.bool_filter;
            try boolean.control.check();
            if (boolean.should.len != 0 or boolean.must_not.len != 0) return null;
            var child: ?Filter = null;
            for (boolean.must) |required| {
                if (required == .match_all) continue;
                if (child != null) return null;
                child = required;
            }
            filter = child orelse return null;
        }
        if (filter != .term) return null;
        var lease = try snapshot.leaseSegment(ordinal);
        errdefer lease.deinit();
        if (try lease.entry.reader.getSection(filter.term.field, .synonym) != null) {
            lease.deinit();
            return null;
        }
        var reader = (try lease.entry.reader.invertedIndexScoped(a, filter.term.field)) orelse {
            lease.deinit();
            return null;
        };
        errdefer reader.deinit();
        const found = (try reader.lookup(filter.term.term)) orelse {
            reader.deinit();
            lease.deinit();
            return null;
        };
        return .{ .lease = lease, .reader = reader, .postings = try found.iterator(a) };
    }
    pub fn contains(self: *@This(), doc: u32) !bool {
        return self.postings.containsDoc(doc);
    }
    pub fn deinit(self: *@This()) void {
        self.postings.deinit();
        self.reader.deinit();
        self.lease.deinit();
    }
};

/// Immutable bounded Boolean program. Segment cursors are separate owners;
/// missing terms are false and unsupported leaves decline before execution.
pub const PredicateProbePlan = struct {
    const Boolean = struct { start: u8, must: u8, should: u8, excluded: u8, minimum: u32, control: ExecutionControl };
    const Node = union(enum) { constant: bool, term: u8, range: u8, doc_num: DocNumFilter, boolean: Boolean };
    nodes: [128]Node = undefined,
    children: [128]u8 = undefined,
    terms: [32]Filter = undefined,
    node_count: usize = 0,
    child_count: usize = 0,
    term_count: usize = 0,
    ranges: [16]RangeFilter = undefined,
    range_count: usize = 0,
    has_batch_producer: bool = false,
    control: ExecutionControl = .{},
    pub fn compile(filter: Filter) !?PredicateProbePlan {
        var self: PredicateProbePlan = .{};
        _ = self.append(filter, 0) catch |err| switch (err) {
            error.UnsupportedPredicateProbe => return null,
            else => return err,
        };
        return self;
    }
    /// Conservative segment-local ceiling, without opening postings. Finite
    /// required selections remain useful even when term membership is lazy.
    pub fn candidateUpperBound(self: *const PredicateProbePlan, offset: u32, count: u32) !usize {
        return self.nodeUpperBound(0, offset, count);
    }
    fn nodeUpperBound(self: *const PredicateProbePlan, index: u8, offset: u32, count: u32) anyerror!usize {
        try self.control.check();
        return switch (self.nodes[index]) {
            .constant => |value| if (value) count else 0,
            .term, .range => count,
            .doc_num => |filter| blk: {
                if (filter.producer != null) break :blk count;
                const end = @as(u64, offset) + count;
                if (filter.bitmap) |bitmap| break :blk bitmap.rangeCardinality(offset, end);
                var total: usize = 0;
                // Duplicates may overestimate, but can never exclude a match.
                for (filter.doc_nums) |doc| if (doc >= offset and doc < end) {
                    total += 1;
                };
                break :blk @min(count, total);
            },
            .boolean => |b| blk: {
                try b.control.check();
                if (b.must == 0 and b.should == 0) break :blk 0;
                var upper: usize = count;
                var at: usize = b.start;
                for (0..b.must) |_| {
                    upper = @min(upper, try self.nodeUpperBound(self.children[at], offset, count));
                    at += 1;
                }
                const required = if (b.must == 0 and b.minimum == 0) 1 else b.minimum;
                if (b.should != 0 and required != 0) {
                    if (required > b.should) break :blk 0;
                    // Each matching row consumes at least `required` child
                    // memberships. Do not cap the sum before dividing.
                    var sum: u64 = 0;
                    for (0..b.should) |i| sum += try self.nodeUpperBound(self.children[at + i], offset, count);
                    upper = @min(upper, sum / required);
                }
                // Exclusions cannot increase the result cardinality.
                break :blk upper;
            },
        };
    }
    fn append(self: *@This(), filter: Filter, depth: usize) anyerror!u8 {
        if (depth == 32 or self.node_count == self.nodes.len) return error.UnsupportedPredicateProbe;
        const index: u8 = @intCast(self.node_count);
        self.node_count += 1;
        self.nodes[index] = switch (filter) {
            .match_all => .{ .constant = true },
            .match_none => .{ .constant = false },
            .term => |term| value: {
                for (self.terms[0..self.term_count], 0..) |existing, i| {
                    if (std.mem.eql(u8, existing.term.field, term.field) and std.mem.eql(u8, existing.term.term, term.term)) break :value .{ .term = @intCast(i) };
                }
                if (self.term_count == self.terms.len) return error.UnsupportedPredicateProbe;
                const i: u8 = @intCast(self.term_count);
                self.terms[i] = filter;
                self.term_count += 1;
                break :value .{ .term = i };
            },
            .range => |range| value: {
                if (self.range_count == self.ranges.len) return error.UnsupportedPredicateProbe;
                const i: u8 = @intCast(self.range_count);
                self.ranges[i] = range;
                self.range_count += 1;
                break :value .{ .range = i };
            },
            .doc_num => |filter_| value: {
                if (filter_.producer) |producer| {
                    self.has_batch_producer = self.has_batch_producer or producer.contains_many != null;
                    if ((producer.contains == null and producer.contains_many == null) or filter_.bitmap != null or filter_.doc_nums.len != 0) return error.UnsupportedPredicateProbe;
                }
                if (filter_.bitmap == null and filter_.producer == null and filter_.doc_nums.len > 128) return error.UnsupportedPredicateProbe;
                break :value .{ .doc_num = filter_ };
            },
            .bool_filter => |b| value: {
                try b.control.check();
                // Preserve the query control on every point evaluation.
                self.control = b.control;
                const count = b.must.len + b.should.len + b.must_not.len;
                if (count > self.children.len - self.child_count) return error.UnsupportedPredicateProbe;
                const start = self.child_count;
                self.child_count += count;
                var next = start;
                for (b.must) |child| {
                    self.children[next] = try self.append(child, depth + 1);
                    next += 1;
                }
                for (b.should) |child| {
                    self.children[next] = try self.append(child, depth + 1);
                    next += 1;
                }
                for (b.must_not) |child| {
                    self.children[next] = try self.append(child, depth + 1);
                    next += 1;
                }
                break :value .{ .boolean = .{ .start = @intCast(start), .must = @intCast(b.must.len), .should = @intCast(b.should.len), .excluded = @intCast(b.must_not.len), .minimum = b.min_should_match, .control = b.control } };
            },
            else => return error.UnsupportedPredicateProbe,
        };
        return index;
    }
};
/// All mutable posting chunks and segment leases belong to a bounded query LRU.
pub const ExactPredicateProbe = struct {
    a: Allocator,
    plan: *const PredicateProbePlan,
    terms: [32]?ExactTermProbe = @splat(null),
    opened: [32]bool = @splat(false),
    range_readers: [16]?*typed_dv.TypedDocValuesReader = @splat(null),
    ranges_opened: [16]bool = @splat(false),
    range_lease: ?index_mod.IndexSnapshot.SegmentLease = null,
    range_cache: ?*typed_dv.TypedDocValuesReader.PointCache = null,
    range_cache_attempted: bool = false,
    snapshot: *const index_mod.IndexSnapshot,
    ordinal: usize,
    offset: u32,
    pub fn create(a: Allocator, plan: *const PredicateProbePlan, snapshot: *const index_mod.IndexSnapshot, ordinal: usize, offset: u32) !?*ExactPredicateProbe {
        var lease = try snapshot.leaseSegment(ordinal);
        var transfer = false;
        defer if (!transfer) lease.deinit();
        for (plan.terms[0..plan.term_count]) |term| if (try lease.entry.reader.getSection(term.term.field, .synonym) != null) return null;
        const self = try a.create(ExactPredicateProbe);
        self.* = .{ .a = a, .plan = plan, .snapshot = snapshot, .ordinal = ordinal, .offset = offset };
        if (plan.range_count != 0) {
            self.range_lease = lease;
            transfer = true;
        }
        return self;
    }
    pub fn destroy(self: *@This()) void {
        for (&self.terms) |*term| if (term.*) |*probe| probe.deinit();
        if (self.range_cache) |cache| {
            cache.deinit();
            self.a.destroy(cache);
        }
        for (self.range_readers) |optional| if (optional) |reader| {
            reader.deinit();
            self.a.destroy(reader);
        };
        if (self.range_lease) |*lease| lease.deinit();
        self.a.destroy(self);
    }
    pub fn contains(self: *@This(), doc: u32) !bool {
        try self.plan.control.check();
        return self.evaluate(0, doc);
    }
    /// Evaluate at most 64 candidates with masks through the Boolean program.
    /// Only surviving candidates reach a producer; no partial result escapes.
    pub fn containsMany(self: *@This(), docs: []const u32, allowed: []bool) !void {
        if (docs.len != allowed.len or docs.len > 64) return error.InvalidQueryRequest;
        try self.plan.control.check();
        const active = @as(u64, std.math.maxInt(u64)) >> @as(u6, @intCast(64 - @max(1, docs.len)));
        const result = if (docs.len == 0) 0 else try self.evaluateMany(0, docs, active);
        for (allowed, 0..) |*keep, i| keep.* = result & (@as(u64, 1) << @as(u6, @intCast(i))) != 0;
    }
    fn evaluateMany(self: *@This(), index: u8, docs: []const u32, active: u64) anyerror!u64 {
        if (active == 0) return 0;
        try self.plan.control.check();
        return switch (self.plan.nodes[index]) {
            .constant => |value| if (value) active else 0,
            .term, .range => blk: {
                var result: u64 = 0;
                var remaining = active;
                while (remaining != 0) {
                    const i: u6 = @intCast(@ctz(remaining));
                    remaining &= remaining - 1;
                    if (try self.evaluate(index, docs[i])) result |= @as(u64, 1) << i;
                }
                break :blk result;
            },
            .doc_num => |filter_| blk: {
                var globals: [64]u32 = undefined;
                var positions: [64]u6 = undefined;
                var allowed: [64]bool = undefined;
                var count: usize = 0;
                var remaining = active;
                while (remaining != 0) {
                    const i: u6 = @intCast(@ctz(remaining));
                    remaining &= remaining - 1;
                    globals[count] = try std.math.add(u32, self.offset, docs[i]);
                    positions[count] = i;
                    count += 1;
                }
                if (filter_.producer) |producer| {
                    if (producer.contains_many) |check| {
                        try check(producer.ptr, self.a, globals[0..count], allowed[0..count]);
                    } else for (globals[0..count], allowed[0..count]) |doc, *keep| {
                        keep.* = try producer.contains.?(producer.ptr, self.a, doc);
                    }
                } else for (globals[0..count], allowed[0..count]) |doc, *keep| {
                    keep.* = if (filter_.bitmap) |bitmap| bitmap.contains(doc) else std.mem.indexOfScalar(u32, filter_.doc_nums, doc) != null;
                }
                var result: u64 = 0;
                for (positions[0..count], allowed[0..count]) |i, keep| if (keep) {
                    result |= @as(u64, 1) << i;
                };
                break :blk result;
            },
            .boolean => |b| blk: {
                try b.control.check();
                if (b.must == 0 and b.should == 0) break :blk 0;
                var live = active;
                var at: usize = b.start;
                for (0..b.must) |_| {
                    live &= try self.evaluateMany(self.plan.children[at], docs, live);
                    at += 1;
                    if (live == 0) break :blk 0;
                }
                const required = if (b.must == 0 and b.minimum == 0) 1 else b.minimum;
                if (b.should != 0 and required != 0) {
                    var counts: [64]u32 = @splat(0);
                    var pending = live;
                    var satisfied: u64 = 0;
                    for (0..b.should) |child| {
                        const matches = try self.evaluateMany(self.plan.children[at + child], docs, pending);
                        var left = pending;
                        while (left != 0) {
                            const i: u6 = @intCast(@ctz(left));
                            const bit = @as(u64, 1) << i;
                            left &= left - 1;
                            if (matches & bit != 0) counts[i] += 1;
                            if (counts[i] >= required) {
                                satisfied |= bit;
                                pending &= ~bit;
                            } else if (counts[i] + b.should - child - 1 < required) pending &= ~bit;
                        }
                        if (pending == 0) break;
                    }
                    live = satisfied;
                }
                at += b.should;
                for (0..b.excluded) |_| {
                    live &= ~try self.evaluateMany(self.plan.children[at], docs, live);
                    at += 1;
                    if (live == 0) break;
                }
                break :blk live;
            },
        };
    }
    fn evaluate(self: *@This(), index: u8, doc: u32) anyerror!bool {
        return switch (self.plan.nodes[index]) {
            .constant => |value| value,
            .term => |i| value: {
                if (!self.opened[i]) {
                    self.terms[i] = try ExactTermProbe.init(self.a, self.plan.terms[i], self.snapshot, self.ordinal);
                    self.opened[i] = true;
                }
                break :value if (self.terms[i]) |*term| try term.contains(doc) else false;
            },
            .range => |i| value: {
                const range = self.plan.ranges[i];
                try range.control.check();
                if (!self.ranges_opened[i]) {
                    if (try self.range_lease.?.entry.reader.typedDocValuesScoped(self.a, range.field)) |opened| {
                        var reader = opened;
                        errdefer reader.deinit();
                        if (!self.range_cache_attempted) {
                            self.range_cache_attempted = true;
                            if (self.a.create(typed_dv.TypedDocValuesReader.PointCache)) |cache| {
                                cache.* = .{ .allocator = self.a, .byte_budget = 64 * 1024 };
                                self.range_cache = cache;
                            } else |_| {}
                        }
                        if (self.range_cache) |cache| {
                            reader.point_cache = cache;
                            reader.owns_point_cache = false;
                            reader.optional_point_cache = true;
                        }
                        const owned = try self.a.create(typed_dv.TypedDocValuesReader);
                        owned.* = reader;
                        self.range_readers[i] = owned;
                    }
                    self.ranges_opened[i] = true;
                }
                const reader = self.range_readers[i] orelse break :value false;
                break :value try range.matchesDocument(reader, doc);
            },
            .doc_num => |filter_| value: {
                const global = try std.math.add(u32, self.offset, doc);
                if (filter_.producer) |producer| {
                    if (producer.contains) |check| break :value try check(producer.ptr, self.a, global);
                    var allowed: [1]bool = undefined;
                    try producer.contains_many.?(producer.ptr, self.a, &.{global}, &allowed);
                    break :value allowed[0];
                }
                if (filter_.bitmap) |bitmap| break :value bitmap.contains(global);
                break :value std.mem.indexOfScalar(u32, filter_.doc_nums, global) != null;
            },
            .boolean => |b| value: {
                try b.control.check();
                if (b.must == 0 and b.should == 0) break :value false;
                var at: usize = b.start;
                for (0..b.must) |_| {
                    if (!try self.evaluate(self.plan.children[at], doc)) break :value false;
                    at += 1;
                }
                const required = if (b.must == 0 and b.minimum == 0) 1 else b.minimum;
                var matched: u32 = 0;
                if (b.should != 0 and required != 0) {
                    for (0..b.should) |i| {
                        if (try self.evaluate(self.plan.children[at + i], doc)) matched += 1;
                        if (matched >= required) break;
                        if (matched + b.should - i - 1 < required) break :value false;
                    }
                    if (matched < required) break :value false;
                }
                at += b.should;
                for (0..b.excluded) |_| {
                    if (try self.evaluate(self.plan.children[at], doc)) break :value false;
                    at += 1;
                }
                break :value true;
            },
        };
    }
};

/// Query-owned immutable programs. Only compilation runs under the lock;
/// dictionary I/O and private DFA execution never hold it. Full/oversized
/// caches decline reuse and preserve the ordinary per-consumer execution path.
pub const PatternPrograms = struct {
    const Kind = enum { regexp, wildcard, fuzzy };
    const Entry = struct {
        key: [32]u8,
        pattern: []u8,
        program: union(Kind) { regexp: regex_mod.RegexAutomaton, wildcard: wildcard_mod.SearchPlan, fuzzy: levenshtein.LevenshteinAutomaton },
        executions: [4]?*Execution = @splat(null),
    };
    const Execution = struct {
        budget: @import("../sql/memory_budget.zig"),
        program: union(enum) { regexp: regex_mod.RegexAutomaton, fuzzy: levenshtein.LevenshteinAutomaton },
        busy: bool = false,
        fn deinit(self: *@This()) void {
            switch (self.program) {
                inline else => |*program| program.deinit(),
            }
            std.debug.assert(self.budget.live == 0);
        }
    };
    const ExecutionLease = struct {
        owner: *PatternPrograms,
        execution: *Execution,
        fn release(self: @This()) void {
            @import("antfly_platform").sync.lockYielding(&self.owner.mutex);
            defer self.owner.mutex.unlock();
            self.execution.busy = false;
            // A parent allocator can refuse growth without exhausting the
            // child budget. Failed DFA tables are never reusable, regardless
            // of which admission owner rejected their allocation.
            const failed = switch (self.execution.program) {
                inline else => |program| program.allocation_failed,
            };
            if (failed or self.execution.budget.isLocallyExhausted()) {
                for (self.owner.entries) |entry| if (entry) |held| {
                    for (&held.executions) |*slot| if (slot.* == self.execution) {
                        slot.* = null;
                        self.execution.deinit();
                        self.owner.budget.allocator().destroy(self.execution);
                        return;
                    };
                };
                unreachable;
            }
        }
    };
    /// Mutable DFA tables are exclusive to one traversal, but survive between
    /// segments. Slots and their allocations belong to this bounded query owner.
    fn checkout(self: *@This(), entry: *Entry, control: ExecutionControl) !?ExecutionLease {
        try control.check();
        @import("antfly_platform").sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        for (entry.executions) |slot| if (slot) |execution| if (!execution.busy and !execution.budget.isLocallyExhausted()) {
            execution.busy = true;
            self.execution_hits += 1;
            return .{ .owner = self, .execution = execution };
        };
        const slot = for (&entry.executions) |*candidate| {
            if (candidate.* == null) break candidate;
        } else return null;
        const a = self.budget.allocator();
        const execution = a.create(Execution) catch |err| {
            if (self.budget.isExhausted()) return null;
            return err;
        };
        execution.* = .{ .budget = .{ .backing = a, .limit = @min(256 * 1024, self.budget.limit / 4) }, .program = undefined, .busy = true };
        execution.program = switch (entry.program) {
            .regexp => |*program| .{ .regexp = program.fork(execution.budget.allocator()) },
            .fuzzy => |program| .{ .fuzzy = .{ .term = program.term, .max_distance = program.max_distance, .alloc = execution.budget.allocator() } },
            .wildcard => unreachable,
        };
        slot.* = execution;
        self.execution_builds += 1;
        return .{ .owner = self, .execution = execution };
    }
    budget: @import("../sql/memory_budget.zig"),
    entries: [16]?*Entry = @splat(null),
    mutex: std.atomic.Mutex = .unlocked,
    builds: usize = 0,
    hits: usize = 0,
    execution_builds: usize = 0,
    execution_hits: usize = 0,
    pub fn init(a: Allocator, bytes: usize) @This() {
        return .{ .budget = .{ .backing = a, .limit = bytes } };
    }
    pub fn deinit(self: *@This()) void {
        const a = self.budget.allocator();
        for (self.entries) |entry| if (entry) |held| {
            for (held.executions) |slot| if (slot) |execution| {
                std.debug.assert(!execution.busy);
                execution.deinit();
                a.destroy(execution);
            };
            switch (held.program) {
                .regexp => |*program| program.deinit(),
                .wildcard => |*program| program.deinit(a),
                .fuzzy => |*program| program.deinit(),
            }
            a.free(held.pattern);
            a.destroy(held);
        };
        std.debug.assert(self.budget.live == 0);
    }
    fn get(self: *@This(), kind: Kind, pattern: []const u8, control: ExecutionControl) !?*Entry {
        return self.getDistance(kind, pattern, 0, control);
    }
    fn getDistance(self: *@This(), kind: Kind, pattern: []const u8, distance: u8, control: ExecutionControl) !?*Entry {
        try control.check();
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        hasher.update(@tagName(kind));
        if (kind == .fuzzy) hasher.update(&.{distance});
        hasher.update(pattern);
        var key: [32]u8 = undefined;
        hasher.final(&key);
        @import("antfly_platform").sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        for (self.entries) |entry| if (entry) |held| if (std.mem.eql(u8, &held.key, &key)) {
            self.hits += 1;
            return held;
        };
        const slot = for (&self.entries) |*entry| {
            if (entry.* == null) break entry;
        } else return null;
        const built = self.build(kind, pattern, key, distance) catch |err| {
            if (err == error.OutOfMemory and self.budget.isExhausted()) return null;
            return err;
        };
        slot.* = built;
        self.builds += 1;
        try control.check();
        return built;
    }
    fn build(self: *@This(), kind: Kind, pattern: []const u8, key: [32]u8, distance: u8) !*Entry {
        const a = self.budget.allocator();
        const entry = try a.create(Entry);
        errdefer a.destroy(entry);
        const owned = try a.dupe(u8, pattern);
        errdefer a.free(owned);
        entry.* = .{ .key = key, .pattern = owned, .program = switch (kind) {
            .regexp => .{ .regexp = try regex_mod.compile(a, owned) },
            .wildcard => .{ .wildcard = try wildcard_mod.searchPlanAlloc(a, owned) },
            .fuzzy => .{ .fuzzy = .{ .term = owned, .max_distance = distance } },
        } };
        return entry;
    }
};

/// Bounded query-owned pattern leaves for one immutable corpus/pack. Keys own
/// only digests; encoded segments and request syntax are never retained. Each
/// mutable caller receives a private bitmap. Scorers can instead pin immutable
/// membership until their independent iterators close, preventing eviction.
pub const PatternMembership = struct {
    const Bitmap = roaring.RoaringBitmap;
    const Entry = struct { key: [32]u8, bitmap: Bitmap, age: u64, pins: usize = 0 };
    /// Cache lifetime encloses every scorer. Pinned slots cannot be evicted;
    /// consumers own independent iterators over immutable segment-local IDs.
    pub const Pin = struct {
        cache: *PatternMembership,
        slot: usize,
        pub fn bitmap(self: Pin) *const Bitmap {
            return &self.cache.entries[self.slot].?.bitmap;
        }
        pub fn release(self: Pin) void {
            self.cache.lock();
            defer self.cache.mutex.unlock();
            std.debug.assert(self.cache.entries[self.slot].?.pins != 0);
            self.cache.entries[self.slot].?.pins -= 1;
        }
    };
    budget: @import("../sql/memory_budget.zig"),
    entries: [32]?Entry = @splat(null),
    mutex: std.atomic.Mutex = .unlocked,
    tick: u64 = 0,
    hits: usize = 0,
    builds: usize = 0,
    pub fn init(a: Allocator, bytes: usize) PatternMembership {
        return .{ .budget = .{ .backing = a, .limit = bytes } };
    }
    fn lock(self: *@This()) void {
        @import("antfly_platform").sync.lockYielding(&self.mutex);
    }
    fn evict(self: *@This()) bool {
        var oldest: ?usize = null;
        for (self.entries, 0..) |entry, i| if (entry) |held| {
            if (held.pins != 0) continue;
            if (oldest == null or held.age < self.entries[oldest.?].?.age) oldest = i;
        };
        const index = oldest orelse return false;
        self.entries[index].?.bitmap.deinit();
        self.entries[index] = null;
        return true;
    }
    pub fn deinit(self: *@This()) void {
        while (self.evict()) {}
        for (self.entries) |entry| std.debug.assert(entry == null);
        std.debug.assert(self.budget.live == 0);
    }
    pub fn pin(self: *@This(), filter: Filter, seg: *const index_mod.SegmentEntry, control: ExecutionControl) !?Pin {
        switch (filter) {
            .prefix, .wildcard, .regexp, .fuzzy => {},
            else => return null,
        }
        try control.check();
        const key = identity(filter, seg);
        self.lock();
        defer self.mutex.unlock();
        self.tick +%= 1;
        for (&self.entries, 0..) |*entry, i| if (entry.*) |*held| if (std.mem.eql(u8, &held.key, &key)) {
            held.pins += 1;
            held.age = self.tick;
            self.hits += 1;
            return .{ .cache = self, .slot = i };
        };
        return null;
    }
    fn identity(filter: Filter, seg: *const index_mod.SegmentEntry) [32]u8 {
        var buffer: [1024]u8 = undefined;
        var writer: std.Io.Writer.Hashing(std.crypto.hash.sha2.Sha256) = .init(&buffer);
        std.json.Stringify.value(.{ seg.id, seg.reader.doc_count, @tagName(filter) }, .{}, &writer.writer) catch unreachable;
        switch (filter) {
            inline .prefix, .wildcard, .regexp, .fuzzy => |value| inline for (@typeInfo(@TypeOf(value)).@"struct".field_names) |name| {
                if (comptime !std.mem.eql(u8, name, "control")) {
                    std.json.Stringify.value(@field(value, name), .{}, &writer.writer) catch unreachable;
                    writer.writer.writeByte(0) catch unreachable;
                }
            },
            else => unreachable,
        }
        writer.writer.flush() catch unreachable;
        var digest: [32]u8 = undefined;
        writer.hasher.final(&digest);
        return digest;
    }
    fn execute(self: *@This(), a: Allocator, filter: Filter, seg: *const index_mod.SegmentEntry, control: ExecutionControl) !Bitmap {
        try control.check();
        const key = identity(filter, seg);
        self.lock();
        self.tick +%= 1;
        for (&self.entries) |*entry| if (entry.*) |*held| if (std.mem.eql(u8, &held.key, &key)) {
            held.age = self.tick;
            const result = held.bitmap.clone(a);
            self.hits += 1;
            self.mutex.unlock();
            var owned = try result;
            errdefer owned.deinit();
            try control.check();
            return owned;
        };
        self.mutex.unlock();
        var uncached = control;
        uncached.pattern_cache = null;
        var result = try filter.withControl(uncached).execute(a, seg);
        errdefer result.deinit();
        try control.check();
        self.lock();
        defer self.mutex.unlock();
        self.builds += 1;
        while (true) {
            var free: ?usize = null;
            for (self.entries, 0..) |entry, i| if (entry == null) {
                free = i;
                break;
            };
            if (free == null) {
                if (!self.evict()) return result;
                continue;
            }
            const copy = result.clone(self.budget.allocator()) catch {
                if (!self.evict()) return result;
                continue;
            };
            self.entries[free.?] = .{ .key = key, .bitmap = copy, .age = self.tick };
            return result;
        }
    }
};

/// Exact term match: extracts the posting bitmap for a single term.
/// If the segment has a synonym section for the field, synonyms are automatically expanded.
pub const TermFilter = struct {
    field: []const u8,
    term: []const u8,
    boost: f32 = 1.0,

    pub fn execute(self: TermFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        return self.executeWithScope(alloc, seg, null, .{});
    }

    fn executeWithScope(self: TermFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry, scope: ?*const roaring.RoaringBitmap, control: ExecutionControl) FilterError!roaring.RoaringBitmap {
        var inv_reader = (try seg.reader.invertedIndexScoped(alloc, self.field)) orelse
            return roaring.RoaringBitmap.init(alloc);
        defer inv_reader.deinit();

        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();

        // Look up the primary term
        if ((try inv_reader.lookup(self.term))) |lookup_result| {
            try addTermMembership(alloc, &result, lookup_result, scope, control);
        }

        // Synonym expansion: check if field has a synonym section
        if (try seg.reader.getSection(self.field, .synonym)) |syn_data| {
            var syn_reader = synonyms_mod.SynonymReader.init(alloc, syn_data) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return result,
            };
            defer syn_reader.deinit();

            const expanded = syn_reader.expandTerm(alloc, self.term) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return result,
            };
            if (expanded) |terms| {
                defer {
                    for (terms) |t| alloc.free(t);
                    alloc.free(terms);
                }
                for (terms) |syn_term| {
                    if (std.mem.eql(u8, syn_term, self.term)) continue; // skip primary
                    if ((try inv_reader.lookup(syn_term))) |syn_result| {
                        try addTermMembership(alloc, &result, syn_result, scope, control);
                    }
                }
            }
        }

        return result;
    }
};

/// Boolean composition of sub-filters.
///
/// Semantics:
///   - must: AND — all must match (intersect bitmaps)
///   - should: OR — at least min_should_match must match (union bitmaps)
///   - must_not: NOT — none may match (remove from result)
///
/// If both must and should are empty, matches nothing.
/// If must is empty but should is non-empty, should results are the base.
pub const BoolFilter = struct {
    control: ExecutionControl = .{},
    must: []const Filter,
    should: []const Filter,
    must_not: []const Filter,
    min_should_match: u32 = 1,
    boost: f32 = 1.0,

    pub fn execute(self: BoolFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        return self.executeWithOffset(alloc, seg, 0);
    }

    pub fn executeWithOffset(self: BoolFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry, doc_offset: u32) FilterError!roaring.RoaringBitmap {
        return self.executeWithScope(alloc, seg, doc_offset, null);
    }

    fn executeWithScope(self: BoolFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry, doc_offset: u32, scope: ?*const roaring.RoaringBitmap) FilterError!roaring.RoaringBitmap {
        var result: ?roaring.RoaringBitmap = null;
        errdefer if (result) |*r| r.deinit();

        // Process must clauses (AND)
        for (self.must) |clause| {
            try self.control.check();
            var clause_bm = if (scope) |domain|
                try clause.executeWithinScope(alloc, seg, doc_offset, if (result) |*rows| rows else domain, self.control)
            else if (clause == .doc_num)
                try clause.doc_num.refine(alloc, seg, doc_offset, if (result) |*r| r else null)
            else
                try clause.withControl(self.control).executeWithOffset(alloc, seg, doc_offset);
            if (result) |*r| {
                r.andWith(&clause_bm);
                clause_bm.deinit();
            } else {
                result = clause_bm;
            }
        }

        // Process should clauses (OR)
        if (self.should.len > 0) {
            const required_should: u32 = if (self.min_should_match == 0 and result == null) 1 else self.min_should_match;
            if (required_should > 0) {
                var should_bm = try executeShouldClauses(alloc, self.should, required_should, seg, doc_offset, self.control, if (scope != null and result != null) &result.? else scope);
                errdefer should_bm.deinit();
                if (result) |*r| {
                    r.andWith(&should_bm);
                    should_bm.deinit();
                } else {
                    result = should_bm;
                }
            }
        }

        // If no must or should, return empty
        if (result == null) {
            return roaring.RoaringBitmap.init(alloc);
        }

        // Process must_not clauses (ANDNOT)
        for (self.must_not) |clause| {
            try self.control.check();
            var clause_bm = if (scope != null)
                try clause.executeWithinScope(alloc, seg, doc_offset, &result.?, self.control)
            else if (clause == .doc_num)
                try clause.doc_num.refine(alloc, seg, doc_offset, &result.?)
            else
                try clause.withControl(self.control).executeWithOffset(alloc, seg, doc_offset);
            defer clause_bm.deinit();
            result.?.andNotWith(&clause_bm);
        }

        return result.?;
    }
};

fn executeShouldClauses(
    alloc: Allocator,
    should: []const Filter,
    min_should_match: u32,
    seg: *const index_mod.SegmentEntry,
    doc_offset: u32,
    control: ExecutionControl,
    scope: ?*const roaring.RoaringBitmap,
) FilterError!roaring.RoaringBitmap {
    if (min_should_match > should.len) {
        return roaring.RoaringBitmap.init(alloc);
    }

    if (min_should_match <= 1) {
        // The query compiler may already have folded the whole disjunction
        // into one point set. Avoid regrouping it for every segment.
        if (should.len == 1 and should[0] == .range) {
            if (scope) |domain| return should[0].executeWithinScope(alloc, seg, doc_offset, domain, control);
            return should[0].withControl(control).executeWithOffset(alloc, seg, doc_offset);
        }
        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();
        // Ranges over one column share a single scan instead of one per clause.
        var ranges_by_field: std.StringArrayHashMapUnmanaged(std.ArrayListUnmanaged(RangeFilter)) = .empty;
        defer {
            for (ranges_by_field.values()) |*ranges| ranges.deinit(alloc);
            ranges_by_field.deinit(alloc);
        }
        for (should) |clause| {
            try control.check();
            if (clause == .range) {
                const entry = try ranges_by_field.getOrPut(alloc, clause.range.field);
                if (!entry.found_existing) entry.value_ptr.* = .empty;
                try entry.value_ptr.append(alloc, clause.range);
                continue;
            }
            var clause_bm = if (scope) |domain| try clause.executeWithinScope(alloc, seg, doc_offset, domain, control) else try clause.withControl(control).executeWithOffset(alloc, seg, doc_offset);
            defer clause_bm.deinit();
            try result.orWith(&clause_bm);
        }
        for (ranges_by_field.values()) |ranges| {
            var range_bm = try RangeFilter.executeAny(ranges.items, alloc, seg, scope, control);
            defer range_bm.deinit();
            try result.orWith(&range_bm);
        }
        return result;
    }

    var counts = std.AutoHashMapUnmanaged(u32, u32).empty;
    defer counts.deinit(alloc);

    for (should) |clause| {
        try control.check();
        var clause_bm = if (scope) |domain| try clause.executeWithinScope(alloc, seg, doc_offset, domain, control) else try clause.withControl(control).executeWithOffset(alloc, seg, doc_offset);
        defer clause_bm.deinit();

        var iter = clause_bm.iterator();
        var visited: usize = 0;
        while (iter.next()) |doc_id| {
            if (visited % 256 == 0) try control.check();
            visited += 1;
            const entry = try counts.getOrPut(alloc, doc_id);
            if (!entry.found_existing) entry.value_ptr.* = 0;
            entry.value_ptr.* += 1;
        }
    }

    var result = roaring.RoaringBitmap.init(alloc);
    errdefer result.deinit();
    var iter = counts.iterator();
    var visited: usize = 0;
    while (iter.next()) |entry| {
        if (visited % 256 == 0) try control.check();
        visited += 1;
        if (entry.value_ptr.* >= min_should_match) {
            try result.add(entry.key_ptr.*);
        }
    }
    return result;
}

/// Prefix match: finds all terms starting with a prefix via FST range iteration.
/// Returns the union of posting bitmaps for all matching terms.
pub const PrefixFilter = struct {
    control: ExecutionControl = .{},
    field: []const u8,
    prefix: []const u8,
    indexed_field: ?[]const u8 = null,
    boost: f32 = 1.0,

    pub const ExecutionStats = struct {
        dictionary_terms_decoded: u64 = 0,
        matching_terms: u64 = 0,
    };

    pub fn execute(self: PrefixFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        return self.executeInternal(alloc, seg, false, null, null);
    }

    pub fn executeWithStats(
        self: PrefixFilter,
        alloc: Allocator,
        seg: *const index_mod.SegmentEntry,
        stats: *ExecutionStats,
    ) FilterError!roaring.RoaringBitmap {
        stats.* = .{};
        return self.executeInternal(alloc, seg, true, stats, null);
    }

    fn executeInternal(
        self: PrefixFilter,
        alloc: Allocator,
        seg: *const index_mod.SegmentEntry,
        comptime collect_stats: bool,
        stats: ?*ExecutionStats,
        scope: ?*const roaring.RoaringBitmap,
    ) FilterError!roaring.RoaringBitmap {
        if (self.indexed_field) |indexed_field| {
            if (try seg.reader.invertedIndexScoped(alloc, indexed_field)) |opened| {
                var indexed_reader = opened;
                defer indexed_reader.deinit();
                var exact = roaring.RoaringBitmap.init(alloc);
                errdefer exact.deinit();
                if ((try indexed_reader.lookup(self.prefix))) |lookup| {
                    if (comptime collect_stats) stats.?.matching_terms = 1;
                    try addTermMembership(alloc, &exact, lookup, scope, self.control);
                }
                return exact;
            }
        }
        var inv_reader = (try seg.reader.invertedIndexScoped(alloc, self.field)) orelse
            return roaring.RoaringBitmap.init(alloc);
        defer inv_reader.deinit();

        // Seek to the first dictionary block that can contain the prefix.
        // Starting from termIterator() makes every prefix query decode all
        // lexicographically earlier terms, which turns type-ahead queries into
        // a full term-dictionary scan as the corpus vocabulary grows.
        var term_iter = try inv_reader.rangeTermIterator(self.prefix, null);
        term_iter.setControl(self.control);
        defer term_iter.deinit();

        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();

        while (true) {
            const next_entry = if (comptime collect_stats)
                try term_iter.nextWithDecodedCount(&stats.?.dictionary_terms_decoded)
            else
                try term_iter.next();
            const entry = next_entry orelse break;
            if (entry.term.len < self.prefix.len) continue;
            if (!std.mem.startsWith(u8, entry.term, self.prefix)) {
                // FST terms are sorted; if we've passed the prefix range, stop
                if (std.mem.order(u8, entry.term[0..self.prefix.len], self.prefix) == .gt) break;
                continue;
            }
            if (comptime collect_stats) stats.?.matching_terms += 1;
            try self.control.check();
            if (try addPatternMembership(alloc, &result, entry, scope, self.control)) break;
        }

        return result;
    }
};

/// Phrase match: finds documents where all terms appear at adjacent positions.
/// Optionally allows `slop` positions of gap between terms.
pub const PhraseFilter = struct {
    field: []const u8,
    terms: []const []const u8,
    slop: u32 = 0,
    max_edits: u8 = 0,
    auto_fuzzy: bool = false,
    boost: f32 = 1.0,

    pub fn execute(self: PhraseFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        return self.executeWithScope(alloc, seg, null, .{});
    }

    fn executeWithScope(self: PhraseFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry, scope: ?*const roaring.RoaringBitmap, control: ExecutionControl) FilterError!roaring.RoaringBitmap {
        if (self.terms.len == 0) return roaring.RoaringBitmap.init(alloc);
        if (self.terms.len == 1) {
            // Single-term phrase is just a term filter
            if (!self.auto_fuzzy and self.max_edits == 0) {
                const tf = TermFilter{ .field = self.field, .term = self.terms[0] };
                return tf.executeWithScope(alloc, seg, scope, control);
            }
        }

        if (self.auto_fuzzy or self.max_edits > 0) {
            var alternatives = try alloc.alloc([]const []const u8, self.terms.len);
            var initialized: usize = 0;
            defer {
                for (alternatives[0..initialized]) |position| alloc.free(position);
                alloc.free(alternatives);
            }
            for (self.terms, 0..) |term, i| {
                const one = try alloc.alloc([]const u8, 1);
                one[0] = term;
                alternatives[i] = one;
                initialized = i + 1;
            }
            const multi = MultiPhraseFilter{
                .field = self.field,
                .term_alternatives = alternatives,
                .slop = self.slop,
                .max_edits = self.max_edits,
                .auto_fuzzy = self.auto_fuzzy,
            };
            return multi.executeWithScope(alloc, seg, scope, control);
        }

        var inv_reader = (try seg.reader.invertedIndexScoped(alloc, self.field)) orelse
            return roaring.RoaringBitmap.init(alloc);
        defer inv_reader.deinit();

        // Step 1: Intersect posting bitmaps of all terms to get candidate docs
        var candidate_bm: ?roaring.RoaringBitmap = null;
        defer if (candidate_bm) |*bm| bm.deinit();

        // Collect lookup results for all terms
        var lookups = std.ArrayListUnmanaged(inverted.LookupResult).empty;
        defer lookups.deinit(alloc);

        for (self.terms) |term| {
            const lr = (try inv_reader.lookup(term)) orelse {
                // Term not found — no phrase match possible
                return roaring.RoaringBitmap.init(alloc);
            };
            try lookups.append(alloc, lr);

            if (scope != null) continue;
            switch (lr) {
                .postings => |p| {
                    var bm = try p.docBitmap(alloc);
                    if (candidate_bm) |*cb| {
                        cb.andWith(&bm);
                        bm.deinit();
                    } else {
                        candidate_bm = bm;
                    }
                },
                .one_hit => |h| {
                    var bm = roaring.RoaringBitmap.init(alloc);
                    try bm.add(h.doc_num);
                    if (candidate_bm) |*cb| {
                        cb.andWith(&bm);
                        bm.deinit();
                    } else {
                        candidate_bm = bm;
                    }
                },
            }
        }

        const candidates = scope orelse if (candidate_bm) |*bitmap| bitmap else return roaring.RoaringBitmap.init(alloc);

        // Step 2: Seek each term iterator in candidate order. Packed position
        // records for non-candidates are skipped without unpacking their
        // deltas; positions are decoded only for the current candidate.
        // This is a true two-phase shape: bitmap conjunction first, positional
        // verification only while walking the candidate frontier.
        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();

        const PhraseTermState = struct {
            iter: inverted.PostingsIterator,
            current: ?inverted.PostingsIterator.Hit = null,
        };
        var states = try alloc.alloc(PhraseTermState, lookups.items.len);
        var initialized: usize = 0;
        defer {
            for (states[0..initialized]) |*state| state.iter.deinit();
            alloc.free(states);
        }
        for (lookups.items, 0..) |lr, i| {
            states[i] = .{ .iter = try lr.iterator(alloc) };
            initialized = i + 1;
        }

        // Step 3: Align each positional iterator to the candidate and verify
        // adjacency/slop directly from the iterators' reusable buffers.
        var cand_iter = candidates.iterator();
        while (cand_iter.next()) |doc_id| {
            try control.check();
            var aligned = true;
            for (states) |*state| {
                if (state.current == null or state.current.?.doc_id < doc_id) {
                    state.current = try state.iter.advanceToWithPositions(doc_id);
                }
                if (state.current == null or state.current.?.doc_id != doc_id) {
                    aligned = false;
                    break;
                }
            }
            if (aligned and self.checkPhraseMatchCurrent(states)) try result.add(doc_id);
        }

        return result;
    }

    fn checkPhraseMatchCurrent(self: PhraseFilter, states: anytype) bool {
        const first_positions = states[0].current.?.positions;
        if (first_positions.len == 0) return false;

        // For each starting position in term[0], check if subsequent terms
        // appear at position+1, position+2, etc. (within slop)
        for (first_positions) |start_pos| {
            var matched = true;
            for (1..self.terms.len) |ti| {
                const positions = states[ti].current.?.positions;
                if (positions.len == 0) {
                    matched = false;
                    break;
                }
                const expected: u32 = start_pos + @as(u32, @intCast(ti));
                if (!positionWithinSlop(positions, expected, self.slop)) {
                    matched = false;
                    break;
                }
            }
            if (matched) return true;
        }
        return false;
    }
};

fn positionWithinSlop(positions: []const u32, expected: u32, slop: u32) bool {
    for (positions) |pos| {
        const diff = if (pos >= expected) pos - expected else expected - pos;
        if (diff <= slop) return true;
    }
    return false;
}

pub fn positionWithinSlopForScoring(positions: []const u32, expected: u32, slop: u32) bool {
    return positionWithinSlop(positions, expected, slop);
}

/// Execution diagnostics shared by the automaton-driven dictionary filters.
pub const AutomatonExecutionStats = struct {
    /// Terms decoded from the dictionary, matching or not.
    dictionary_terms_decoded: u64 = 0,
    /// Dictionary blocks skipped without decoding because their shared
    /// prefix could not lead to a match.
    blocks_pruned: u64 = 0,
    matching_terms: u64 = 0,
};

/// Union the postings of one dictionary entry into `result`.
fn addTermMembership(alloc: Allocator, result: *roaring.RoaringBitmap, lookup: inverted.LookupResult, scope: ?*const roaring.RoaringBitmap, control: ExecutionControl) FilterError!void {
    if (scope) |domain| {
        switch (lookup) {
            .postings => |p| {
                var postings = try p.iterator(alloc);
                defer postings.deinit();
                var docs = domain.iterator();
                while (docs.next()) |doc| {
                    try control.check();
                    if (!result.contains(doc) and try postings.containsDoc(doc)) try result.add(doc);
                }
            },
            .one_hit => |hit| if (domain.contains(hit.doc_num)) try result.add(hit.doc_num),
        }
        return;
    }
    switch (lookup) {
        .postings => |p| {
            var bitmap = try p.docBitmap(alloc);
            defer bitmap.deinit();
            try result.orWith(&bitmap);
        },
        .one_hit => |hit| try result.add(hit.doc_num),
    }
}

fn unionTermEntry(alloc: Allocator, result: *roaring.RoaringBitmap, entry: inverted.TermIterator.Entry, control: ExecutionControl) FilterError!void {
    try control.check();
    switch (entry.result) {
        .postings => |p| {
            var postings = try p.iterator(alloc);
            defer postings.deinit();
            postings.decode_positions = false;
            var visited: usize = 0;
            while (try postings.next()) |hit| {
                if (visited % 256 == 0) try control.check();
                visited += 1;
                try result.add(hit.doc_id);
            }
        },
        .one_hit => |h| {
            try result.add(h.doc_num);
        },
    }
}

/// Drain an automaton term iterator into `result`, optionally recording
/// diagnostics. `accept` gets a final say on each automaton-accepted term.
fn addPatternMembership(alloc: Allocator, result: *roaring.RoaringBitmap, entry: inverted.TermIterator.Entry, scope: ?*const roaring.RoaringBitmap, control: ExecutionControl) FilterError!bool {
    if (scope) |domain| {
        try addTermMembership(alloc, result, entry.result, domain, control);
        return result.cardinality() == domain.cardinality();
    }
    try unionTermEntry(alloc, result, entry, control);
    return false;
}

fn collectAutomatonTerms(
    alloc: Allocator,
    term_iter: *inverted.ScopedInvertedIndexReader.Iterator,
    result: *roaring.RoaringBitmap,
    context: anytype,
    comptime accept: fn (@TypeOf(context), []const u8) bool,
    comptime collect_stats: bool,
    stats: ?*AutomatonExecutionStats,
    scope: ?*const roaring.RoaringBitmap,
) FilterError!void {
    term_iter.setControl(context.control);
    while (true) {
        try context.control.check();
        const next_entry = if (comptime collect_stats)
            try term_iter.nextWithDecodedCount(&stats.?.dictionary_terms_decoded)
        else
            try term_iter.next();
        const entry = next_entry orelse break;
        if (!accept(context, entry.term)) continue;
        if (comptime collect_stats) stats.?.matching_terms += 1;
        if (try addPatternMembership(alloc, result, entry, scope, context.control)) break;
    }
    if (comptime collect_stats) stats.?.blocks_pruned = term_iter.blocksPruned();
}

/// Fuzzy match: finds all terms within Levenshtein edit distance via FST automaton search.
pub const FuzzyFilter = struct {
    control: ExecutionControl = .{},
    field: []const u8,
    term: []const u8,
    max_edits: u8 = 1,
    prefix_len: u8 = 0,
    boost: f32 = 1.0,

    pub const ExecutionStats = AutomatonExecutionStats;

    pub fn execute(self: FuzzyFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        return self.executeInternal(alloc, seg, false, null, null);
    }

    pub fn executeWithStats(
        self: FuzzyFilter,
        alloc: Allocator,
        seg: *const index_mod.SegmentEntry,
        stats: *ExecutionStats,
    ) FilterError!roaring.RoaringBitmap {
        stats.* = .{};
        return self.executeInternal(alloc, seg, true, stats, null);
    }

    fn acceptTerm(self: FuzzyFilter, term: []const u8) bool {
        return fuzzyPrefixMatches(self.term, term, self.prefix_len);
    }

    fn executeInternal(self: FuzzyFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry, comptime collect_stats: bool, stats: ?*ExecutionStats, scope: ?*const roaring.RoaringBitmap) FilterError!roaring.RoaringBitmap {
        const original_stats = if (stats) |value| value.* else null;
        return self.executeAttempt(alloc, seg, collect_stats, stats, scope) catch |err| switch (err) {
            error.PatternProgramBudgetExceeded => blk: {
                // The failed attempt has released its reader, iterator and
                // execution lease before the private traversal starts.
                var fallback = self;
                fallback.control.pattern_programs = null;
                if (stats) |value| value.* = original_stats.?;
                break :blk fallback.executeAttempt(alloc, seg, collect_stats, stats, scope) catch |failure| switch (failure) {
                    error.PatternProgramBudgetExceeded => unreachable,
                    else => return failure,
                };
            },
            else => return err,
        };
    }

    fn executeAttempt(
        self: FuzzyFilter,
        alloc: Allocator,
        seg: *const index_mod.SegmentEntry,
        comptime collect_stats: bool,
        stats: ?*ExecutionStats,
        scope: ?*const roaring.RoaringBitmap,
    ) (FilterError || error{PatternProgramBudgetExceeded})!roaring.RoaringBitmap {
        var inv_reader = (try seg.reader.invertedIndexScoped(alloc, self.field)) orelse
            return roaring.RoaringBitmap.init(alloc);
        defer inv_reader.deinit();

        // The Levenshtein automaton drives the dictionary walk: blocks whose
        // shared prefix is already more than `max_edits` away are skipped
        // without decoding, and each decoded term only feeds its front-coded
        // leaf bytes through the DFA.
        const cached = if (self.control.pattern_programs) |programs| try programs.getDistance(.fuzzy, self.term, self.max_edits, self.control) else null;
        const execution = if (cached) |entry| try self.control.pattern_programs.?.checkout(entry, self.control) else null;
        defer if (execution) |lease| lease.release();
        var local = levenshtein.LevenshteinAutomaton{ .term = self.term, .max_distance = self.max_edits, .alloc = alloc };
        defer local.deinit();
        const lev = if (execution) |lease| &lease.execution.program.fuzzy else &local;
        var term_iter = try inv_reader.fstSearchIterator(lev.automaton());
        defer term_iter.deinit();

        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();
        try collectAutomatonTerms(alloc, &term_iter, &result, self, acceptTerm, collect_stats, stats, scope);
        if (lev.allocation_failed) {
            if (execution) |lease| if (lease.execution.budget.isExhausted() or lease.owner.budget.isExhausted()) {
                return error.PatternProgramBudgetExceeded;
            };
            return error.OutOfMemory;
        }
        return result;
    }
};

/// Compute Levenshtein edit distance between two strings.
fn editDistance(a: []const u8, b: []const u8) u32 {
    if (a.len == 0) return @intCast(b.len);
    if (b.len == 0) return @intCast(a.len);
    if (a.len > 64 or b.len > 64) return @intCast(@max(a.len, b.len)); // bail on very long strings

    // Use two rows of the DP matrix
    var prev: [65]u32 = undefined;
    var curr: [65]u32 = undefined;
    for (0..b.len + 1) |j| prev[j] = @intCast(j);

    for (a, 0..) |ca, i| {
        curr[0] = @intCast(i + 1);
        for (b, 0..) |cb, j| {
            const cost: u32 = if (ca == cb) 0 else 1;
            curr[j + 1] = @min(@min(curr[j] + 1, prev[j + 1] + 1), prev[j] + cost);
        }
        prev = curr;
    }
    return prev[b.len];
}

/// Regex filter: matches terms against a regular expression using FST automaton search.
pub const RegexpFilter = struct {
    control: ExecutionControl = .{},
    field: []const u8,
    pattern: []const u8,
    boost: f32 = 1.0,

    pub const ExecutionStats = AutomatonExecutionStats;

    pub fn execute(self: RegexpFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        return self.executeInternal(alloc, seg, false, null, null);
    }

    pub fn executeWithStats(
        self: RegexpFilter,
        alloc: Allocator,
        seg: *const index_mod.SegmentEntry,
        stats: *ExecutionStats,
    ) FilterError!roaring.RoaringBitmap {
        stats.* = .{};
        return self.executeInternal(alloc, seg, true, stats, null);
    }

    fn acceptTerm(_: RegexpFilter, _: []const u8) bool {
        return true;
    }

    fn executeInternal(self: RegexpFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry, comptime collect_stats: bool, stats: ?*ExecutionStats, scope: ?*const roaring.RoaringBitmap) FilterError!roaring.RoaringBitmap {
        const original_stats = if (stats) |value| value.* else null;
        return self.executeAttempt(alloc, seg, collect_stats, stats, scope) catch |err| switch (err) {
            error.PatternProgramBudgetExceeded => blk: {
                // The failed attempt has released its reader, iterator and
                // execution lease before the private traversal starts.
                var fallback = self;
                fallback.control.pattern_programs = null;
                if (stats) |value| value.* = original_stats.?;
                break :blk fallback.executeAttempt(alloc, seg, collect_stats, stats, scope) catch |failure| switch (failure) {
                    error.PatternProgramBudgetExceeded => unreachable,
                    else => return failure,
                };
            },
            else => return err,
        };
    }

    fn executeAttempt(
        self: RegexpFilter,
        alloc: Allocator,
        seg: *const index_mod.SegmentEntry,
        comptime collect_stats: bool,
        stats: ?*ExecutionStats,
        scope: ?*const roaring.RoaringBitmap,
    ) (FilterError || error{PatternProgramBudgetExceeded})!roaring.RoaringBitmap {
        var inv_reader = (try seg.reader.invertedIndexScoped(alloc, self.field)) orelse
            return roaring.RoaringBitmap.init(alloc);
        defer inv_reader.deinit();

        // Compile regex → automaton; the dictionary walk prunes whole blocks
        // whose shared prefix cannot reach an accepting state.
        const cached = if (self.control.pattern_programs) |programs| programs.get(.regexp, self.pattern, self.control) catch |err| switch (err) {
            error.InvalidRegex => return roaring.RoaringBitmap.init(alloc),
            else => return err,
        } else null;
        const execution = if (cached) |entry| try self.control.pattern_programs.?.checkout(entry, self.control) else null;
        defer if (execution) |lease| lease.release();
        var local = if (execution != null) null else if (cached) |entry| entry.program.regexp.fork(alloc) else regex_mod.compile(alloc, self.pattern) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return roaring.RoaringBitmap.init(alloc),
        };
        defer if (local) |*program| program.deinit();
        const regex = if (execution) |lease| &lease.execution.program.regexp else &local.?;

        var term_iter = try inv_reader.fstSearchIterator(regex.automaton());
        defer term_iter.deinit();

        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();
        try collectAutomatonTerms(alloc, &term_iter, &result, self, acceptTerm, collect_stats, stats, scope);
        if (regex.allocation_failed) {
            if (execution) |lease| if (lease.execution.budget.isExhausted() or lease.owner.budget.isExhausted()) {
                return error.PatternProgramBudgetExceeded;
            };
            return error.OutOfMemory;
        }
        return result;
    }
};

/// Lexicographic term range filter: matches docs containing any term in [min, max].
/// Unlike RangeFilter (numeric on doc values), this operates on FST term strings.
pub const TermRangeFilter = struct {
    control: ExecutionControl = .{},
    field: []const u8,
    min: ?[]const u8 = null,
    max: ?[]const u8 = null,
    inclusive_min: bool = true,
    inclusive_max: bool = false,
    boost: f32 = 1.0,

    pub fn execute(self: TermRangeFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        return self.executeWithScope(alloc, seg, null);
    }

    fn executeWithScope(self: TermRangeFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry, scope: ?*const roaring.RoaringBitmap) FilterError!roaring.RoaringBitmap {
        var inv_reader = (try seg.reader.invertedIndexScoped(alloc, self.field)) orelse
            return roaring.RoaringBitmap.init(alloc);
        defer inv_reader.deinit();

        // Compute FST bounds: iterator uses [start, end) half-open interval.
        // `max ++ "\x00"` is the first byte string after `max` itself and
        // before every longer string with `max` as a prefix.
        const start = self.min;
        var owned_end: ?[]u8 = null;
        defer if (owned_end) |end| alloc.free(end);
        const end: ?[]const u8 = if (self.max) |m| blk: {
            if (self.inclusive_max) {
                owned_end = try inclusiveTermUpperBoundAlloc(alloc, m);
                break :blk owned_end.?;
            } else {
                break :blk m;
            }
        } else null;

        var term_iter = try inv_reader.rangeTermIterator(start, end);
        term_iter.setControl(self.control);
        defer term_iter.deinit();

        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();

        while (try term_iter.next()) |entry| {
            // Handle exclusive min: skip the min term itself
            if (!self.inclusive_min) {
                if (self.min) |m| {
                    if (std.mem.eql(u8, entry.term, m)) continue;
                }
            }
            if (try addPatternMembership(alloc, &result, entry, scope, self.control)) break;
        }

        return result;
    }
};

fn inclusiveTermUpperBoundAlloc(alloc: Allocator, max: []const u8) FilterError![]u8 {
    if (max.len == std.math.maxInt(usize)) return error.OutOfMemory;
    const end = try alloc.alloc(u8, max.len + 1);
    @memcpy(end[0..max.len], max);
    end[max.len] = 0;
    return end;
}

/// CIDR-based IP range filter. Matches docs with IP address terms in the given subnet.
/// IPs must be indexed as dotted-quad strings (e.g. "192.168.1.1").
pub const IPRangeFilter = struct {
    field: []const u8,
    cidr: []const u8,

    pub fn execute(self: IPRangeFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        const parsed = parseCIDR(self.cidr);
        const exact_ip = if (parsed == null) parseIPv4(self.cidr) else null;
        if (parsed == null and exact_ip == null) return roaring.RoaringBitmap.init(alloc);

        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();

        if (try seg.reader.invertedIndexScoped(alloc, self.field)) |opened| {
            var inv_reader = opened;
            defer inv_reader.deinit();
            var term_iter = try inv_reader.termIterator();
            defer term_iter.deinit();

            while (try term_iter.next()) |entry| {
                const ip = parseIPv4(entry.term) orelse continue;
                const matched = if (parsed) |cidr|
                    ipInRange(ip, cidr.network, cidr.prefix_len)
                else if (exact_ip) |wanted|
                    std.mem.eql(u8, wanted[0..], ip[0..])
                else
                    false;
                if (matched) {
                    switch (entry.result) {
                        .postings => |p| {
                            var bm = try p.docBitmap(alloc);
                            defer bm.deinit();
                            try result.orWith(&bm);
                        },
                        .one_hit => |h| try result.add(h.doc_num),
                    }
                }
            }
        }

        return result;
    }

    const CIDRParsed = struct { network: [4]u8, prefix_len: u8 };

    fn parseCIDR(cidr: []const u8) ?CIDRParsed {
        // Split on '/'
        const slash_pos = std.mem.indexOfScalar(u8, cidr, '/') orelse return null;
        const ip = parseIPv4(cidr[0..slash_pos]) orelse return null;
        const prefix_len = std.fmt.parseInt(u8, cidr[slash_pos + 1 ..], 10) catch return null;
        if (prefix_len > 32) return null;
        // Apply mask to get network address
        const mask = ipMask(prefix_len);
        return .{
            .network = .{ ip[0] & mask[0], ip[1] & mask[1], ip[2] & mask[2], ip[3] & mask[3] },
            .prefix_len = prefix_len,
        };
    }

    fn parseIPv4(s: []const u8) ?[4]u8 {
        var octets: [4]u8 = undefined;
        var it = std.mem.splitScalar(u8, s, '.');
        for (&octets) |*o| {
            const part = it.next() orelse return null;
            o.* = std.fmt.parseInt(u8, part, 10) catch return null;
        }
        if (it.next() != null) return null; // extra parts
        return octets;
    }

    fn ipMask(prefix_len: u8) [4]u8 {
        if (prefix_len == 0) return .{ 0, 0, 0, 0 };
        if (prefix_len >= 32) return .{ 0xff, 0xff, 0xff, 0xff };
        const shift: u5 = @intCast(32 - prefix_len);
        const mask: u32 = ~(@as(u32, 0)) << shift;
        return .{
            @intCast((mask >> 24) & 0xff),
            @intCast((mask >> 16) & 0xff),
            @intCast((mask >> 8) & 0xff),
            @intCast(mask & 0xff),
        };
    }

    fn ipInRange(ip: [4]u8, network: [4]u8, prefix_len: u8) bool {
        const mask = ipMask(prefix_len);
        return (ip[0] & mask[0]) == network[0] and
            (ip[1] & mask[1]) == network[1] and
            (ip[2] & mask[2]) == network[2] and
            (ip[3] & mask[3]) == network[3];
    }
};

/// GeoShape filter: point-in-polygon test on geo_point typed doc values.
pub const GeoShapeRelation = enum {
    intersects,
    within,
    contains,
};

pub const GeoShapeFilter = struct {
    field: []const u8,
    relation: GeoShapeRelation = .intersects,
    polygons: []const []const geo.GeoPoint,

    pub fn execute(self: GeoShapeFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        // Indexed geo values are points. A point cannot contain a non-empty
        // polygon, so this relation has a known empty result and must not scan
        // the segment or decode its typed doc values.
        if (self.relation == .contains) return roaring.RoaringBitmap.init(alloc);

        var reader = (try seg.reader.typedDocValuesScoped(alloc, self.field)) orelse return roaring.RoaringBitmap.init(alloc);
        defer reader.deinit();
        if (reader.value_type != .geo_point) return roaring.RoaringBitmap.init(alloc);

        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();

        var cursor = typed_dv.TypedDocValuesReader.Cursor.init(&reader);
        defer cursor.deinit();
        while (try cursor.next()) |entry| {
            if (entry.doc_id >= seg.reader.doc_count) return error.InvalidSegment;
            const doc_id = entry.doc_id;
            const point = entry.value.geo_point;
            for (self.polygons) |polygon| {
                if (geo.pointInPolygon(.{ .lat = point.lat, .lon = point.lon }, polygon)) {
                    try result.add(@intCast(doc_id));
                    break;
                }
            }
        }

        return result;
    }
};

pub threadlocal var test_range_scans: ?*usize = null;

/// Numeric range filter: matches documents with f64 typed doc values in a range.
/// Default: [min, max) — inclusive min, exclusive max.
pub const RangeFilter = struct {
    pub const ExactBounds = struct {
        min: ?typed_dv.NumericValue,
        max: ?typed_dv.NumericValue,
    };

    field: []const u8,
    min_val: ?f64 = null,
    max_val: ?f64 = null,
    exact_bounds: ?ExactBounds = null,
    // A compiled OR of closed points uses the same cursor and scoped probes
    // as a single range. exact_bounds selects typed vs legacy f64 comparison.
    points: []const typed_dv.NumericValue = &.{},
    require_numeric_column: bool = false,
    inclusive_min: bool = true,
    inclusive_max: bool = false,
    boost: f32 = 1.0,
    control: ExecutionControl = .{},

    pub fn execute(self: RangeFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        return scan(.{ .ranges = &.{self} }, alloc, seg, self.control);
    }

    fn executeWithScope(self: RangeFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry, scope: *const roaring.RoaringBitmap) FilterError!roaring.RoaringBitmap {
        return probe(.{ .ranges = &.{self} }, alloc, seg, scope, self.control);
    }

    /// Matches documents in any of `ranges`, which must all name the same field. Reorders `ranges`.
    fn executeAny(ranges: []RangeFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry, scope: ?*const roaring.RoaringBitmap, control: ExecutionControl) FilterError!roaring.RoaringBitmap {
        try control.check();
        const set: Set = .{ .ranges = ranges, .disjoint = Set.sortDisjoint(ranges) };
        if (scope) |domain| {
            if (domain.cardinality() == 0) return roaring.RoaringBitmap.init(alloc);
            return probe(set, alloc, seg, domain, control);
        }
        seg.beginAccess();
        defer seg.endAccess();
        return scan(set, alloc, seg, control);
    }

    fn scan(set: Set, alloc: Allocator, seg: *const index_mod.SegmentEntry, control: ExecutionControl) FilterError!roaring.RoaringBitmap {
        try control.check();
        const require_numeric_column = set.requiresNumericColumn();
        var reader = (try seg.reader.typedDocValuesScoped(alloc, set.ranges[0].field)) orelse {
            if (require_numeric_column) return error.InvalidSegment;
            return roaring.RoaringBitmap.init(alloc);
        };
        defer reader.deinit();

        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();

        switch (reader.value_type) {
            .u64_val, .i64_val, .f64_val, .numeric_val => {},
            else => {
                if (require_numeric_column) return error.InvalidSegment;
                return result;
            },
        }
        var cursor = typed_dv.TypedDocValuesReader.Cursor.init(&reader);
        defer cursor.deinit();
        if (@import("builtin").is_test) if (test_range_scans) |n| {
            n.* += 1;
        };
        var visited: usize = 0;
        while (try cursor.next()) |entry| : (visited += 1) {
            if ((visited & 1023) == 0) try control.check();
            if (entry.doc_id >= seg.reader.doc_count) return error.InvalidSegment;
            const doc_id = entry.doc_id;
            const value: typed_dv.NumericValue = switch (entry.value) {
                inline .f64_val, .i64_val, .u64_val => |number, tag| @unionInit(typed_dv.NumericValue, @tagName(tag), number),
                .numeric_val => |number| number,
                else => continue,
            };
            if (set.matches(value)) try result.add(@intCast(doc_id));
        }

        return result;
    }

    fn probe(set: Set, alloc: Allocator, seg: *const index_mod.SegmentEntry, scope: *const roaring.RoaringBitmap, control: ExecutionControl) FilterError!roaring.RoaringBitmap {
        const require_numeric_column = set.requiresNumericColumn();
        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();
        var reader = (try seg.reader.typedDocValuesScoped(alloc, set.ranges[0].field)) orelse {
            if (require_numeric_column) return error.InvalidSegment;
            return result;
        };
        defer reader.deinit();
        if (scope.cardinality() > 1) reader.enableOptionalPointCache(64 * 1024);
        var docs = scope.iterator();
        while (docs.next()) |doc| {
            try control.check();
            const value = (try readNumeric(&reader, doc, require_numeric_column)) orelse continue;
            if (set.matches(value)) try result.add(doc);
        }
        return result;
    }

    /// Non-empty ranges over one field.
    const Set = struct {
        ranges: []const RangeFilter,
        /// Ascending and non-overlapping, so at most one range can match a value.
        disjoint: bool = false,

        fn sortDisjoint(ranges: []RangeFilter) bool {
            // A point set's first original bound does not describe its extent.
            for (ranges) |range| if (range.exact_bounds == null or range.points.len != 0) return false;
            stable_sort.sort(RangeFilter, ranges, {}, startsBefore);
            for (ranges[0 .. ranges.len - 1], ranges[1..]) |range, next| {
                const max = range.exact_bounds.?.max orelse return false;
                const next_min = next.exact_bounds.?.min orelse return false;
                if (typed_dv.compareNumericValues(max, next_min) != .lt) return false;
            }
            return true;
        }

        fn startsBefore(_: void, a: RangeFilter, b: RangeFilter) bool {
            const b_min = b.exact_bounds.?.min orelse return false;
            const a_min = a.exact_bounds.?.min orelse return true;
            return typed_dv.compareNumericValues(a_min, b_min) == .lt;
        }

        fn requiresNumericColumn(self: Set) bool {
            for (self.ranges) |range| if (range.require_numeric_column) return true;
            return false;
        }

        fn matches(self: Set, value: typed_dv.NumericValue) bool {
            if (!self.disjoint) {
                for (self.ranges) |range| if (range.matchesNumeric(value)) return true;
                return false;
            }
            var low: usize = 0;
            var high = self.ranges.len;
            while (low < high) {
                const mid = low + (high - low) / 2;
                const starts_after = if (self.ranges[mid].exact_bounds.?.min) |min| typed_dv.compareNumericValues(min, value) == .gt else false;
                if (starts_after) high = mid else low = mid + 1;
            }
            return low != 0 and self.ranges[low - 1].matchesNumeric(value);
        }
    };

    fn matchesDocument(self: RangeFilter, reader: *const typed_dv.TypedDocValuesReader, doc: u32) !bool {
        return self.matchesNumeric((try readNumeric(reader, doc, self.require_numeric_column)) orelse return false);
    }

    fn readNumeric(reader: *const typed_dv.TypedDocValuesReader, doc: u32, require_numeric_column: bool) !?typed_dv.NumericValue {
        return switch (reader.value_type) {
            .f64_val => .{ .f64_val = (try reader.getF64(doc)) orelse return null },
            .i64_val => .{ .i64_val = (try reader.getI64(doc)) orelse return null },
            .u64_val => .{ .u64_val = (try reader.getU64(doc)) orelse return null },
            .numeric_val => try reader.getNumeric(doc),
            else => if (require_numeric_column) error.InvalidSegment else null,
        };
    }

    fn closedPoint(self: RangeFilter) ?typed_dv.NumericValue {
        if (!self.inclusive_min or !self.inclusive_max or self.points.len != 0) return null;
        if (self.exact_bounds) |bounds| {
            const min = bounds.min orelse return null;
            const max = bounds.max orelse return null;
            if (typed_dv.compareNumericValues(min, max) != .eq) return null;
            return min;
        }
        const min = self.min_val orelse return null;
        if (!std.math.isFinite(min) or min != (self.max_val orelse return null)) return null;
        return .{ .f64_val = min };
    }

    fn pointLess(_: void, a: typed_dv.NumericValue, b: typed_dv.NumericValue) bool {
        return typed_dv.compareNumericValues(a, b) == .lt;
    }

    fn sortedUniquePoints(points: []typed_dv.NumericValue) []const typed_dv.NumericValue {
        std.sort.pdq(typed_dv.NumericValue, points, {}, pointLess);
        var len: usize = 0;
        for (points) |point| {
            if (len != 0 and typed_dv.compareNumericValues(points[len - 1], point) == .eq) continue;
            points[len] = point;
            len += 1;
        }
        return points[0..len];
    }

    /// Only membership with one required vote may discard duplicate clauses.
    /// Retain the first slot of each group so unrelated clauses stay in order.
    pub fn fusePointsArena(arena: Allocator, clauses: []Filter) ![]Filter {
        if (clauses.len < 2) return clauses;
        // A plain list needs just one allocation and no grouping table.
        if (clauses[0] == .range) {
            const first = clauses[0].range;
            for (clauses) |clause| {
                if (clause != .range or clause.range.closedPoint() == null or
                    !std.mem.eql(u8, first.field, clause.range.field) or
                    (first.exact_bounds != null) != (clause.range.exact_bounds != null) or
                    first.require_numeric_column != clause.range.require_numeric_column) break;
            } else {
                const points = try arena.alloc(typed_dv.NumericValue, clauses.len);
                for (clauses, points) |clause, *point| point.* = clause.range.closedPoint().?;
                clauses[0].range.points = sortedUniquePoints(points);
                return clauses[0..1];
            }
        }

        const Group = struct {
            slot: usize,
            points: std.ArrayListUnmanaged(typed_dv.NumericValue) = .empty,
        };
        // Legacy numeric ranges round stored integers to f64. They must never
        // share a lookup with exact bounds, even on the same column.
        var legacy: std.StringArrayHashMapUnmanaged(Group) = .empty;
        var exact: std.StringArrayHashMapUnmanaged(Group) = .empty;
        var kept: usize = 0;
        for (clauses, 0..) |clause, i| {
            if (clause == .range) {
                const range = clause.range;
                if (range.closedPoint()) |point| {
                    const groups = if (range.exact_bounds != null) &exact else &legacy;
                    const entry = try groups.getOrPut(arena, range.field);
                    const group = entry.value_ptr;
                    if (entry.found_existing) {
                        const first = &clauses[group.slot].range;
                        if (group.points.items.len == 0) try group.points.append(arena, first.closedPoint().?);
                        try group.points.append(arena, point);
                        first.require_numeric_column = first.require_numeric_column or range.require_numeric_column;
                        continue;
                    }
                    group.* = .{ .slot = kept };
                }
            }
            if (kept != i) clauses[kept] = clause;
            kept += 1;
        }
        for ([_][]Group{ legacy.values(), exact.values() }) |groups| {
            for (groups) |group| {
                if (group.points.items.len != 0) clauses[group.slot].range.points = sortedUniquePoints(group.points.items);
            }
        }
        return clauses[0..kept];
    }

    fn matchesNumeric(self: RangeFilter, value: typed_dv.NumericValue) bool {
        if (self.points.len != 0) {
            const key: typed_dv.NumericValue = if (self.exact_bounds != null) value else .{ .f64_val = typed_dv.numericValueAsF64(value) };
            if (key == .f64_val and std.math.isNan(key.f64_val)) return false;
            return std.sort.binarySearch(typed_dv.NumericValue, self.points, key, typed_dv.compareNumericValues) != null;
        }
        return if (self.exact_bounds) |bounds|
            self.matchesExact(value, bounds)
        else
            self.matches(typed_dv.numericValueAsF64(value));
    }

    fn matchesExact(self: RangeFilter, value: typed_dv.NumericValue, bounds: ExactBounds) bool {
        if (bounds.min) |min| {
            const order = typed_dv.compareNumericValues(value, min);
            if (order == .lt or (order == .eq and !self.inclusive_min)) return false;
        }
        if (bounds.max) |max| {
            const order = typed_dv.compareNumericValues(value, max);
            if (order == .gt or (order == .eq and !self.inclusive_max)) return false;
        }
        return true;
    }

    fn matches(self: RangeFilter, value: f64) bool {
        const above_min = if (self.min_val) |min|
            (if (self.inclusive_min) value >= min else value > min)
        else
            true;
        const below_max = if (self.max_val) |max|
            (if (self.inclusive_max) value <= max else value < max)
        else
            true;
        return above_min and below_max;
    }
};

/// Geo distance filter: finds docs within radius_meters of center point.
pub const GeoDistanceFilter = struct {
    field: []const u8,
    center: geo.GeoPoint,
    radius_meters: f64,

    pub fn execute(self: GeoDistanceFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        var reader = (try seg.reader.typedDocValuesScoped(alloc, self.field)) orelse return roaring.RoaringBitmap.init(alloc);
        defer reader.deinit();
        if (reader.value_type != .geo_point) return roaring.RoaringBitmap.init(alloc);

        var candidate_bm: ?roaring.RoaringBitmap = try self.candidateBitmapAlloc(alloc, seg);
        defer if (candidate_bm) |*bm| bm.deinit();

        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();

        if (candidate_bm) |*candidates| {
            var it = candidates.iterator();
            while (it.next()) |doc_id| {
                const point = (try reader.getGeoPoint(doc_id));
                if (point) |p| {
                    const gp = geo.GeoPoint{ .lat = p.lat, .lon = p.lon };
                    if (geo.haversineDistance(self.center, gp) <= self.radius_meters) {
                        try result.add(doc_id);
                    }
                }
            }
            return result;
        }

        var cursor = typed_dv.TypedDocValuesReader.Cursor.init(&reader);
        defer cursor.deinit();
        while (try cursor.next()) |entry| {
            if (entry.doc_id >= seg.reader.doc_count) return error.InvalidSegment;
            const doc_id = entry.doc_id;
            const point = @as(?@TypeOf(entry.value.geo_point), entry.value.geo_point);
            if (point) |p| {
                const gp = geo.GeoPoint{ .lat = p.lat, .lon = p.lon };
                if (geo.haversineDistance(self.center, gp) <= self.radius_meters) {
                    try result.add(@intCast(doc_id));
                }
            }
        }

        return result;
    }

    fn candidateBitmapAlloc(self: GeoDistanceFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!?roaring.RoaringBitmap {
        const lat_delta = (self.radius_meters / geo_filter_earth_radius_meters) * (180.0 / std.math.pi);
        const cos_lat = @cos(self.center.lat * std.math.pi / 180.0);
        if (!std.math.isFinite(lat_delta) or @abs(cos_lat) < 0.000001) return null;
        const lon_delta = lat_delta / cos_lat;
        if (!std.math.isFinite(lon_delta)) return null;

        const min_lat = @max(self.center.lat - lat_delta, -90.0);
        const max_lat = @min(self.center.lat + lat_delta, 90.0);
        const min_lon = if (lon_delta >= 180.0) -180.0 else normalizeLongitude(self.center.lon - lon_delta);
        const max_lon = if (lon_delta >= 180.0) 180.0 else normalizeLongitude(self.center.lon + lon_delta);

        return geoCandidateBitmapForBBoxAlloc(alloc, seg, self.field, min_lat, min_lon, max_lat, max_lon);
    }
};

/// Geo bounding box filter: finds docs within a lat/lon rectangle.
pub const GeoBBoxFilter = struct {
    field: []const u8,
    min_lat: f64,
    min_lon: f64,
    max_lat: f64,
    max_lon: f64,

    pub fn execute(self: GeoBBoxFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        var reader = (try seg.reader.typedDocValuesScoped(alloc, self.field)) orelse return roaring.RoaringBitmap.init(alloc);
        defer reader.deinit();
        if (reader.value_type != .geo_point) return roaring.RoaringBitmap.init(alloc);

        var candidate_bm: ?roaring.RoaringBitmap = try geoCandidateBitmapForBBoxAlloc(
            alloc,
            seg,
            self.field,
            self.min_lat,
            self.min_lon,
            self.max_lat,
            self.max_lon,
        );
        defer if (candidate_bm) |*bm| bm.deinit();

        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();

        if (candidate_bm) |*candidates| {
            var it = candidates.iterator();
            while (it.next()) |doc_id| {
                const point = (try reader.getGeoPoint(doc_id));
                if (point) |p| {
                    if (p.lat >= self.min_lat and p.lat <= self.max_lat and
                        geoLongitudeInRange(p.lon, self.min_lon, self.max_lon))
                    {
                        try result.add(doc_id);
                    }
                }
            }
            return result;
        }

        var cursor = typed_dv.TypedDocValuesReader.Cursor.init(&reader);
        defer cursor.deinit();
        while (try cursor.next()) |entry| {
            if (entry.doc_id >= seg.reader.doc_count) return error.InvalidSegment;
            const doc_id = entry.doc_id;
            const point = @as(?@TypeOf(entry.value.geo_point), entry.value.geo_point);
            if (point) |p| {
                if (p.lat >= self.min_lat and p.lat <= self.max_lat and
                    geoLongitudeInRange(p.lon, self.min_lon, self.max_lon))
                {
                    try result.add(@intCast(doc_id));
                }
            }
        }

        return result;
    }
};

const GeoLongitudeRange = struct {
    min: f64,
    max: f64,
};

const GeoLongitudeRanges = struct {
    items: [2]GeoLongitudeRange,
    len: usize,
};

const GeoCandidateProfile = struct {
    cells: usize = 0,
    direct_lookups: usize = 0,
    prefix_range_scans: usize = 0,
    expanded_terms: usize = 0,
    candidate_doc_budget: usize = 0,
};

const geo_filter_max_expanded_terms: usize = 8192;
const geo_filter_min_candidate_doc_budget: usize = 4096;
const geo_filter_max_candidate_doc_budget: usize = 262_144;

fn geoCandidateBitmapForBBoxAlloc(
    alloc: Allocator,
    seg: *const index_mod.SegmentEntry,
    field: []const u8,
    min_lat: f64,
    min_lon: f64,
    max_lat: f64,
    max_lon: f64,
) FilterError!?roaring.RoaringBitmap {
    const lon_ranges = geoSplitLongitudeRanges(min_lon, max_lon);
    const precision = geoCandidatePrecisionForBBox(min_lat, max_lat, lon_ranges) orelse return null;
    return try geoCandidateBitmapForRangesAlloc(alloc, seg, field, min_lat, max_lat, lon_ranges, precision);
}

fn geoCandidateBitmapForBoxAlloc(
    alloc: Allocator,
    seg: *const index_mod.SegmentEntry,
    field: []const u8,
    min_lat: f64,
    min_lon: f64,
    max_lat: f64,
    max_lon: f64,
) FilterError!?roaring.RoaringBitmap {
    return try geoCandidateBitmapForBBoxAlloc(alloc, seg, field, min_lat, min_lon, max_lat, max_lon);
}

fn geoCandidatePrecisionForBBox(min_lat: f64, max_lat: f64, lon_ranges: GeoLongitudeRanges) ?u8 {
    var precision = geo.max_index_geohash_precision;
    while (true) {
        if (geoEstimatedCellCountForBBox(min_lat, max_lat, lon_ranges, precision, geo.max_filter_geohash_cells)) |count| {
            if (count <= geo.max_filter_geohash_cells) return precision;
        }
        if (precision == geo.min_index_geohash_precision) break;
        precision -= 1;
    }
    return null;
}

fn geoEstimatedCellCountForBBox(
    min_lat: f64,
    max_lat: f64,
    lon_ranges: GeoLongitudeRanges,
    precision: u8,
    max_cells: usize,
) ?usize {
    if (min_lat > max_lat) return null;
    var total: usize = 0;
    for (lon_ranges.items[0..lon_ranges.len]) |range| {
        const estimate = geo.estimateBoundingBoxCellCount(min_lat, range.min, max_lat, range.max, precision) orelse return null;
        if (estimate > max_cells - @min(total, max_cells)) return max_cells + 1;
        total += estimate;
    }
    return total;
}

fn geoCandidateBitmapForRangesAlloc(
    alloc: Allocator,
    seg: *const index_mod.SegmentEntry,
    field: []const u8,
    min_lat: f64,
    max_lat: f64,
    lon_ranges: GeoLongitudeRanges,
    precision: u8,
) FilterError!?roaring.RoaringBitmap {
    var inv_reader = (try seg.reader.invertedIndexScoped(alloc, field)) orelse
        return null;
    defer inv_reader.deinit();

    var result = roaring.RoaringBitmap.init(alloc);
    errdefer result.deinit();

    var profile = GeoCandidateProfile{};
    profile.candidate_doc_budget = geoCandidateExpansionCandidateBudget(seg.reader.doc_count);
    var remaining_cells = geo.max_filter_geohash_cells;
    for (lon_ranges.items[0..lon_ranges.len]) |range| {
        const cells = (try geo.coverBoundingBoxBudgeted(alloc, min_lat, range.min, max_lat, range.max, precision, remaining_cells)) orelse return null;
        defer alloc.free(cells);
        remaining_cells -= cells.len;
        profile.cells += cells.len;
        for (cells) |cell| {
            if (!(try addGeoCellCandidatesToBitmap(alloc, &inv_reader, &result, cell[0..precision], &profile))) {
                const candidates = result.cardinality();
                std.log.debug(
                    "antfly_geo_filter_candidates field={s} precision={d} ranges={d} cells={d} direct_lookups={d} prefix_range_scans={d} expanded_terms={d} candidate_doc_budget={d} candidates={d} fallback=typed_doc_values",
                    .{
                        field,
                        precision,
                        lon_ranges.len,
                        profile.cells,
                        profile.direct_lookups,
                        profile.prefix_range_scans,
                        profile.expanded_terms,
                        profile.candidate_doc_budget,
                        candidates,
                    },
                );
                result.deinit();
                return null;
            }
        }
    }
    std.log.debug(
        "antfly_geo_filter_candidates field={s} precision={d} ranges={d} cells={d} direct_lookups={d} prefix_range_scans={d} expanded_terms={d} candidate_doc_budget={d} candidates={d} fallback=none",
        .{
            field,
            precision,
            lon_ranges.len,
            profile.cells,
            profile.direct_lookups,
            profile.prefix_range_scans,
            profile.expanded_terms,
            profile.candidate_doc_budget,
            result.cardinality(),
        },
    );
    return result;
}

fn geoCandidateExpansionCandidateBudget(doc_count: u32) usize {
    const half_segment = @as(usize, doc_count) / 2;
    return @min(
        geo_filter_max_candidate_doc_budget,
        @max(geo_filter_min_candidate_doc_budget, half_segment),
    );
}

fn geoSplitLongitudeRanges(min_lon: f64, max_lon: f64) GeoLongitudeRanges {
    if (min_lon <= max_lon) {
        return .{ .items = .{ .{ .min = min_lon, .max = max_lon }, undefined }, .len = 1 };
    }
    return .{
        .items = .{
            .{ .min = min_lon, .max = 180.0 },
            .{ .min = -180.0, .max = max_lon },
        },
        .len = 2,
    };
}

fn geoLongitudeInRange(lon: f64, min_lon: f64, max_lon: f64) bool {
    if (min_lon <= max_lon) return lon >= min_lon and lon <= max_lon;
    return lon >= min_lon or lon <= max_lon;
}

fn normalizeLongitude(value: f64) f64 {
    var lon = value;
    while (lon > 180.0) lon -= 360.0;
    while (lon < -180.0) lon += 360.0;
    return lon;
}

fn addLookupResultToBitmap(alloc: Allocator, result: *roaring.RoaringBitmap, lookup_result: inverted.LookupResult) FilterError!void {
    switch (lookup_result) {
        .postings => |p| {
            var bm = try p.docBitmap(alloc);
            defer bm.deinit();
            try result.orWith(&bm);
        },
        .one_hit => |h| try result.add(h.doc_num),
    }
}

fn addGeoCellCandidatesToBitmap(
    alloc: Allocator,
    inv_reader: *const inverted.ScopedInvertedIndexReader,
    result: *roaring.RoaringBitmap,
    cell_prefix: []const u8,
    profile: *GeoCandidateProfile,
) FilterError!bool {
    if (cell_prefix.len >= geo.index_geohash_precision) {
        profile.direct_lookups += 1;
        if ((try inv_reader.lookup(cell_prefix[0..geo.index_geohash_precision]))) |lookup_result| {
            try addLookupResultToBitmap(alloc, result, lookup_result);
        }
        return result.cardinality() <= profile.candidate_doc_budget;
    }

    profile.prefix_range_scans += 1;
    var end_buf: [13]u8 = undefined;
    if (cell_prefix.len + 1 > end_buf.len) return error.InvalidData;
    @memcpy(end_buf[0..cell_prefix.len], cell_prefix);
    end_buf[cell_prefix.len] = 0xff;

    var term_iter = try inv_reader.rangeTermIterator(cell_prefix, end_buf[0 .. cell_prefix.len + 1]);
    defer term_iter.deinit();

    while (try term_iter.next()) |entry| {
        if (!std.mem.startsWith(u8, entry.term, cell_prefix)) break;
        profile.expanded_terms += 1;
        if (profile.expanded_terms > geo_filter_max_expanded_terms) return false;
        try addLookupResultToBitmap(alloc, result, entry.result);
        if (result.cardinality() > profile.candidate_doc_budget) return false;
    }
    return true;
}

/// Multi-phrase filter: like PhraseFilter but allows alternative terms at each position.
/// e.g., [["hello","hi"], ["world","earth"]] matches "hello world" or "hi earth" etc.
fn rememberPhraseTerm(alloc: Allocator, terms: *std.StringHashMapUnmanaged(void), term: []const u8) !bool {
    if (terms.contains(term)) return false;
    const owned = try alloc.dupe(u8, term);
    errdefer alloc.free(owned);
    try terms.put(alloc, owned, {});
    return true;
}

pub const MultiPhraseFilter = struct {
    field: []const u8,
    term_alternatives: []const []const []const u8,
    slop: u32 = 0,
    max_edits: u8 = 0,
    auto_fuzzy: bool = false,

    pub fn execute(self: MultiPhraseFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        return self.executeWithScope(alloc, seg, null, .{});
    }

    fn executeWithScope(self: MultiPhraseFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry, scope: ?*const roaring.RoaringBitmap, control: ExecutionControl) FilterError!roaring.RoaringBitmap {
        if (self.term_alternatives.len == 0) return roaring.RoaringBitmap.init(alloc);

        var inv_reader = (try seg.reader.invertedIndexScoped(alloc, self.field)) orelse
            return roaring.RoaringBitmap.init(alloc);
        defer inv_reader.deinit();

        // Step 1: For each position, collect all alternative terms' postings and intersect candidates
        var candidate_bm: ?roaring.RoaringBitmap = null;
        defer if (candidate_bm) |*bm| bm.deinit();

        // Collect all lookups grouped by position
        const num_positions = self.term_alternatives.len;
        var position_lookups = try alloc.alloc(std.ArrayListUnmanaged(inverted.LookupResult), num_positions);
        defer {
            for (position_lookups) |*pl| pl.deinit(alloc);
            alloc.free(position_lookups);
        }
        for (position_lookups) |*pl| pl.* = .empty;

        for (self.term_alternatives, 0..) |alternatives, pos_idx| {
            var pos_bm = roaring.RoaringBitmap.init(alloc);
            errdefer pos_bm.deinit();
            var any_found = false;
            var seen_terms: std.StringHashMapUnmanaged(void) = .empty;
            defer {
                var keys = seen_terms.keyIterator();
                while (keys.next()) |key| alloc.free(key.*);
                seen_terms.deinit(alloc);
            }

            for (alternatives) |term| {
                const fuzziness = if (self.auto_fuzzy) autoFuzziness(term) else self.max_edits;
                if (fuzziness == 0) {
                    try control.check();
                    if (!try rememberPhraseTerm(alloc, &seen_terms, term)) continue;
                    const lr = (try inv_reader.lookup(term)) orelse continue;
                    try position_lookups[pos_idx].append(alloc, lr);
                    any_found = true;
                    try addTermMembership(alloc, &pos_bm, lr, if (candidate_bm) |*existing| if (scope != null) existing else null else scope, control);
                    continue;
                }

                const expanded_terms = try collectFuzzyCandidateTerms(alloc, inv_reader, term, fuzziness, 0);
                defer {
                    for (expanded_terms) |expanded_term| alloc.free(expanded_term);
                    alloc.free(expanded_terms);
                }
                for (expanded_terms) |expanded_term| {
                    try control.check();
                    if (!try rememberPhraseTerm(alloc, &seen_terms, expanded_term)) continue;
                    const lr = (try inv_reader.lookup(expanded_term)) orelse continue;
                    try position_lookups[pos_idx].append(alloc, lr);
                    any_found = true;
                    try addTermMembership(alloc, &pos_bm, lr, if (candidate_bm) |*existing| if (scope != null) existing else null else scope, control);
                }
            }

            if (!any_found) {
                pos_bm.deinit();
                return roaring.RoaringBitmap.init(alloc);
            }

            if (candidate_bm) |*cb| {
                cb.andWith(&pos_bm);
                pos_bm.deinit();
            } else {
                candidate_bm = pos_bm;
            }
        }

        const candidates = if (candidate_bm) |*bitmap| bitmap else return roaring.RoaringBitmap.init(alloc);

        // Step 2: Build position maps for each lookup
        const all_position_maps = try alloc.alloc(std.ArrayListUnmanaged(std.AutoHashMapUnmanaged(u32, []const u32)), num_positions);
        defer {
            for (all_position_maps) |*pos_maps| {
                for (pos_maps.items) |*pm| {
                    var vit = pm.valueIterator();
                    while (vit.next()) |v| alloc.free(v.*);
                    pm.deinit(alloc);
                }
                pos_maps.deinit(alloc);
            }
            alloc.free(all_position_maps);
        }

        @memset(all_position_maps, .empty);
        for (all_position_maps, 0..) |*pos_maps, pos_idx| {
            for (position_lookups[pos_idx].items) |lr| {
                const pm = try pos_maps.addOne(alloc);
                pm.* = .empty;
                var post_iter = try lr.iterator(alloc);
                defer post_iter.deinit();
                if (scope != null) {
                    var docs = candidates.iterator();
                    var current: ?inverted.PostingsIterator.Hit = null;
                    while (docs.next()) |doc| {
                        try control.check();
                        if (current == null or current.?.doc_id < doc) current = try post_iter.advanceToWithPositions(doc);
                        const hit = current orelse break;
                        if (hit.doc_id != doc) continue;
                        const copy = try alloc.dupe(u32, hit.positions);
                        errdefer alloc.free(copy);
                        try pm.put(alloc, doc, copy);
                    }
                } else while (try post_iter.next()) |hit| {
                    if (!candidates.contains(hit.doc_id)) continue;
                    const copy = try alloc.dupe(u32, hit.positions);
                    errdefer alloc.free(copy);
                    try pm.put(alloc, hit.doc_id, copy);
                }
            }
        }

        // Step 3: Check phrase adjacency for each candidate
        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();

        var cand_iter = candidates.iterator();
        while (cand_iter.next()) |doc_id| {
            if (self.checkMultiPhraseMatch(all_position_maps, doc_id)) {
                try result.add(doc_id);
            }
        }

        return result;
    }

    fn checkMultiPhraseMatch(
        self: MultiPhraseFilter,
        all_position_maps: []const std.ArrayListUnmanaged(std.AutoHashMapUnmanaged(u32, []const u32)),
        doc_id: u32,
    ) bool {
        // Get all starting positions from position 0's alternatives
        const first_maps = all_position_maps[0].items;
        for (first_maps) |pm| {
            const first_positions = pm.get(doc_id) orelse continue;
            for (first_positions) |start_pos| {
                if (self.matchFromStart(all_position_maps, doc_id, start_pos)) return true;
            }
        }
        return false;
    }

    fn matchFromStart(
        self: MultiPhraseFilter,
        all_position_maps: []const std.ArrayListUnmanaged(std.AutoHashMapUnmanaged(u32, []const u32)),
        doc_id: u32,
        start_pos: u32,
    ) bool {
        for (1..self.term_alternatives.len) |ti| {
            const expected: u32 = start_pos + @as(u32, @intCast(ti));
            var found = false;
            for (all_position_maps[ti].items) |pm| {
                const positions = pm.get(doc_id) orelse continue;
                if (positionWithinSlop(positions, expected, self.slop)) {
                    found = true;
                    break;
                }
            }
            if (!found) return false;
        }
        return true;
    }
};

fn autoFuzziness(term: []const u8) u8 {
    const len = term.len;
    if (len > 5) return 2;
    if (len > 2) return 1;
    return 0;
}

fn fuzzyPrefixMatches(term: []const u8, candidate: []const u8, prefix_len: u8) bool {
    if (prefix_len == 0) return true;
    const prefix: usize = @intCast(prefix_len);
    if (term.len < prefix or candidate.len < prefix) return false;
    return std.mem.eql(u8, term[0..prefix], candidate[0..prefix]);
}

fn collectFuzzyCandidateTerms(
    alloc: Allocator,
    inv_reader: inverted.ScopedInvertedIndexReader,
    term: []const u8,
    max_edits: u8,
    prefix_len: u8,
) FilterError![]const []const u8 {
    if (max_edits == 0) {
        const out = try alloc.alloc([]const u8, 1);
        out[0] = try alloc.dupe(u8, term);
        return out;
    }

    var lev = levenshtein.LevenshteinAutomaton{ .term = term, .max_distance = max_edits, .alloc = alloc };
    defer lev.deinit();
    var term_iter = try inv_reader.fstSearchIterator(lev.automaton());
    defer term_iter.deinit();

    var out = std.ArrayListUnmanaged([]const u8).empty;
    errdefer {
        for (out.items) |text| alloc.free(text);
        out.deinit(alloc);
    }

    while (try term_iter.next()) |entry| {
        if (!fuzzyPrefixMatches(term, entry.term, prefix_len)) continue;
        var seen = false;
        for (out.items) |existing| {
            if (std.mem.eql(u8, existing, entry.term)) {
                seen = true;
                break;
            }
        }
        if (!seen) {
            try out.ensureUnusedCapacity(alloc, 1);
            out.appendAssumeCapacity(try alloc.dupe(u8, entry.term));
        }
    }

    if (lev.allocation_failed) return error.OutOfMemory;
    if (out.items.len == 0) {
        try out.ensureUnusedCapacity(alloc, 1);
        out.appendAssumeCapacity(try alloc.dupe(u8, term));
    }
    return out.toOwnedSlice(alloc);
}

/// Date range filter: matches documents by u64 timestamp in typed doc values.
/// Start/end are unix nanoseconds (caller parses ISO8601 before constructing).
pub const DateRangeFilter = struct {
    field: []const u8,
    start_ns: ?i128 = null,
    end_ns: ?i128 = null,
    inclusive_start: bool = true,
    inclusive_end: bool = false,
    boost: f32 = 1.0,
    control: ExecutionControl = .{},

    pub fn execute(self: DateRangeFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        return self.executeWithScope(alloc, seg, null);
    }

    fn executeWithScope(self: DateRangeFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry, scope: ?*const roaring.RoaringBitmap) FilterError!roaring.RoaringBitmap {
        try self.control.check();
        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();
        var reader = (try seg.reader.typedDocValuesScoped(alloc, self.field)) orelse return result;
        defer reader.deinit();
        if (reader.value_type != .u64_val and reader.value_type != .datetime_ns) return result;
        if (scope) |domain| {
            if (domain.cardinality() > 1) reader.enableOptionalPointCache(64 * 1024);
            var docs = domain.iterator();
            while (docs.next()) |doc| {
                try self.control.check();
                const value = (try reader.getDateTimeNs(doc)) orelse continue;
                if (self.matches(value)) try result.add(doc);
            }
        } else {
            var cursor = typed_dv.TypedDocValuesReader.Cursor.init(&reader);
            defer cursor.deinit();
            var visited: usize = 0;
            while (try cursor.next()) |entry| : (visited += 1) {
                if (visited % 256 == 0) try self.control.check();
                if (entry.doc_id >= seg.reader.doc_count) return error.InvalidSegment;
                const value: i128 = if (entry.value == .datetime_ns) entry.value.datetime_ns else entry.value.u64_val;
                if (self.matches(value)) try result.add(@intCast(entry.doc_id));
            }
        }
        return result;
    }

    fn matches(self: DateRangeFilter, value: i128) bool {
        if (self.start_ns) |start| if (value < start or (!self.inclusive_start and value == start)) return false;
        if (self.end_ns) |end| if (value > end or (!self.inclusive_end and value == end)) return false;
        return true;
    }
};

/// Wildcard match: glob-style `*` (any chars) and `?` (single char) matching.
/// Iterates FST terms and matches against the pattern.
pub const WildcardFilter = struct {
    control: ExecutionControl = .{},
    field: []const u8,
    pattern: []const u8,
    boost: f32 = 1.0,

    pub const ExecutionStats = struct {
        dictionary_terms_decoded: u64 = 0,
        matching_terms: u64 = 0,
        /// The pattern had no operators, so it was served by one exact lookup.
        exact_lookup: bool = false,
    };

    pub fn execute(self: WildcardFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        return self.executeInternal(alloc, seg, false, null, null);
    }

    pub fn executeWithStats(
        self: WildcardFilter,
        alloc: Allocator,
        seg: *const index_mod.SegmentEntry,
        stats: *ExecutionStats,
    ) FilterError!roaring.RoaringBitmap {
        stats.* = .{};
        return self.executeInternal(alloc, seg, true, stats, null);
    }

    fn executeInternal(
        self: WildcardFilter,
        alloc: Allocator,
        seg: *const index_mod.SegmentEntry,
        comptime collect_stats: bool,
        stats: ?*ExecutionStats,
        scope: ?*const roaring.RoaringBitmap,
    ) FilterError!roaring.RoaringBitmap {
        var inv_reader = (try seg.reader.invertedIndexScoped(alloc, self.field)) orelse
            return roaring.RoaringBitmap.init(alloc);
        defer inv_reader.deinit();

        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();

        // The literal bytes before the first `*` or `?` bound the dictionary
        // range that can match. A pattern without operators is one exact
        // lookup; otherwise seek to the literal prefix and stop as soon as
        // the sorted dictionary leaves it. Only a leading operator still has
        // to walk the whole dictionary.
        const cached = if (self.control.pattern_programs) |programs| try programs.get(.wildcard, self.pattern, self.control) else null;
        var plan = if (cached) |entry| entry.program.wildcard else try wildcard_mod.searchPlanAlloc(alloc, self.pattern);
        defer if (cached == null) plan.deinit(alloc);
        const literal_prefix = plan.literal_prefix;

        if (plan.exact) {
            if (comptime collect_stats) stats.?.exact_lookup = true;
            if ((try inv_reader.lookup(literal_prefix))) |lookup| {
                if (comptime collect_stats) stats.?.matching_terms = 1;
                _ = try addPatternMembership(alloc, &result, .{ .term = literal_prefix, .result = lookup }, scope, self.control);
            }
            return result;
        }

        var term_iter = if (literal_prefix.len > 0)
            try inv_reader.rangeTermIterator(literal_prefix, null)
        else
            try inv_reader.termIterator();
        term_iter.setControl(self.control);
        defer term_iter.deinit();

        while (true) {
            const next_entry = if (comptime collect_stats)
                try term_iter.nextWithDecodedCount(&stats.?.dictionary_terms_decoded)
            else
                try term_iter.next();
            const entry = next_entry orelse break;
            if (literal_prefix.len > 0 and !std.mem.startsWith(u8, entry.term, literal_prefix)) {
                // Terms are sorted, so once a term sorts after the prefix
                // range no later term can start with the prefix either.
                if (std.mem.order(u8, entry.term, literal_prefix) == .gt) break;
                continue;
            }
            try self.control.check();
            if (!wildcardMatch(self.pattern, entry.term)) continue;
            if (comptime collect_stats) stats.?.matching_terms += 1;
            try self.control.check();
            if (try addPatternMembership(alloc, &result, entry, scope, self.control)) break;
        }

        return result;
    }
};

/// Match a glob pattern against a string.
/// `*` matches zero or more characters, `?` matches exactly one character.
fn wildcardMatch(pattern: []const u8, text: []const u8) bool {
    return wildcard_mod.match(pattern, text);
}

/// Document ID filter: matches documents by their stored document ID.
pub const DocIdFilter = struct {
    doc_ids: []const []const u8,

    pub fn execute(self: DocIdFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();

        if (self.doc_ids.len == 0) return result;
        var wanted = std.StringHashMapUnmanaged(void).empty;
        defer wanted.deinit(alloc);
        for (self.doc_ids) |id| try wanted.put(alloc, id, {});
        var identities = @import("../segment_source.zig").Scratch.init(alloc, 64 * 1024);
        defer identities.deinit();
        for (0..seg.reader.doc_count) |doc_num| {
            identities.reset();
            const id = (try seg.reader.storedIdAlloc(identities.allocator(), @intCast(doc_num))) orelse continue;
            if (wanted.contains(id)) try result.add(@intCast(doc_num));
        }

        return result;
    }
};

/// Request-owned exact membership producer. A required Boolean clause may
/// supply its already-matched local candidates; the producer returns only
/// matching local ordinals in an owned bitmap. Its owner outlives every
/// synchronous filter pass.
pub const DocNumProducer = struct {
    /// Exact candidate-local membership, with the same bounded fallback owner
    /// as produce(). Never advertises a partial bitmap as complete coverage.
    contains: ?*const fn (*anyopaque, Allocator, u32) anyerror!bool = null,
    /// Exact arbitrary-order candidate tile. Results preserve duplicates and order.
    contains_many: ?*const fn (*anyopaque, Allocator, []const u32, []bool) anyerror!void = null,
    ptr: *anyopaque,
    produce: *const fn (*anyopaque, Allocator, u32, u32, ?*const roaring.RoaringBitmap) anyerror!roaring.RoaringBitmap,
    /// Optional complete segment-local membership. The consumer releases its
    /// pin after synchronous use; a miss must not evaluate or read sources.
    borrow: ?*const fn (*anyopaque, u32, u32) anyerror!?roaring.BorrowedBitmap = null,
    /// Borrow a complete global membership after adaptive materialization.
    /// The borrowed bitmap stays immutable and valid until the owner is released.
    /// Candidate-local answers must never be exposed through this hook.
    materialized: ?*const fn (*anyopaque) ?*const roaring.RoaringBitmap = null,
};

/// A consumer that only reads membership can retain the producer's immutable
/// pin. Mutation-oriented filter APIs continue to return independent bitmaps.
/// Handles move by value; only their final owner calls deinit.
pub const SegmentMembership = union(enum) {
    owned: roaring.RoaringBitmap,
    borrowed: roaring.BorrowedBitmap,

    pub fn execute(a: Allocator, filter: Filter, seg: *const index_mod.SegmentEntry, offset: u32) !SegmentMembership {
        var effective = filter;
        // Lowering may wrap a single leaf in required match-all clauses.
        // Preserve controls while peeling only proven identity operations.
        for (0..32) |_| {
            if (effective != .bool_filter) break;
            const boolean = effective.bool_filter;
            try boolean.control.check();
            if (boolean.should.len != 0 or boolean.must_not.len != 0) break;
            var child: ?Filter = null;
            var multiple = false;
            for (boolean.must) |required| {
                if (required == .match_all) continue;
                if (child != null) {
                    multiple = true;
                    break;
                }
                child = required;
            }
            if (multiple or child == null) break;
            effective = child.?;
        }
        if (effective == .doc_num) if (effective.doc_num.producer) |producer| {
            if (effective.doc_num.bitmap != null or effective.doc_num.doc_nums.len != 0) return error.InvalidArgument;
            if (producer.borrow) |borrow| if (try borrow(producer.ptr, offset, seg.reader.doc_count)) |pin| return .{ .borrowed = pin };
        };
        return .{ .owned = try filter.executeWithOffset(a, seg, offset) };
    }
    pub fn bitmap(self: *const @This()) *const roaring.RoaringBitmap {
        return switch (self.*) {
            .owned => |*value| value,
            .borrowed => |value| value.bitmap,
        };
    }
    pub fn cardinality(self: *const @This()) usize {
        return switch (self.*) {
            .owned => |*value| value.cardinality(),
            .borrowed => |value| value.cached_cardinality orelse value.bitmap.cardinality(),
        };
    }
    pub fn deinit(self: *@This()) void {
        switch (self.*) {
            .owned => |*value| value.deinit(),
            .borrowed => |*value| value.deinit(),
        }
        self.* = undefined;
    }
};

pub threadlocal var test_number_visits: ?*usize = null;

/// Global numeric document filter: matches documents by snapshot-global doc ID.
pub const DocNumFilter = struct {
    doc_nums: []const u32,
    bitmap: ?*const roaring.RoaringBitmap = null,
    producer: ?DocNumProducer = null,
    sorted: bool = false,

    /// Classify a borrowed list once during query lowering. A raw filter
    /// literal may contain numbers in any order and keeps the scan fallback.
    pub fn init(ids: []const u32, bitmap: ?*const roaring.RoaringBitmap, producer: ?DocNumProducer) DocNumFilter {
        return .{ .doc_nums = ids, .bitmap = bitmap, .producer = producer, .sorted = std.sort.isSorted(u32, ids, {}, std.sort.asc(u32)) };
    }

    fn compare(a: u32, b: u32) std.math.Order {
        return std.math.order(a, b);
    }

    fn segmentNumbers(self: DocNumFilter, lower: u32, upper: u32) []const u32 {
        const ids = self.doc_nums;
        if (!self.sorted or ids.len == 0) return ids;
        if (ids[0] >= upper or ids[ids.len - 1] < lower) return &.{};
        const begin = if (ids[0] >= lower) 0 else std.sort.lowerBound(u32, ids, lower, compare);
        const end = if (ids[ids.len - 1] < upper) ids.len else begin + std.sort.lowerBound(u32, ids[begin..], upper, compare);
        return ids[begin..end];
    }

    // Rebase and deduplicate before bulk insertion. Keep the previous value
    // across tiles so duplicates on a tile boundary are also coalesced.
    fn appendSegment(result: *roaring.RoaringBitmap, numbers: []const u32, offset: u32) !void {
        var batch: [256]u32 = undefined;
        var used: usize = 0;
        for (numbers, 0..) |id, i| {
            if (i != 0 and id == numbers[i - 1]) continue;
            batch[used] = id - offset;
            used += 1;
            if (used == batch.len) {
                try result.addSortedAscending(&batch);
                used = 0;
            }
        }
        if (used != 0) try result.addSortedAscending(batch[0..used]);
    }

    pub fn executeWithOffset(self: DocNumFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry, doc_offset: u32) FilterError!roaring.RoaringBitmap {
        return self.refine(alloc, seg, doc_offset, null);
    }
    pub fn refine(self: DocNumFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry, doc_offset: u32, candidates: ?*const roaring.RoaringBitmap) FilterError!roaring.RoaringBitmap {
        if (self.producer) |producer| {
            if (self.bitmap != null or self.doc_nums.len != 0) return error.InvalidArgument;
            return producer.produce(producer.ptr, alloc, doc_offset, seg.reader.doc_count, candidates);
        }
        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();

        const upper = doc_offset + seg.reader.doc_count;
        if (self.bitmap) |bitmap| {
            result.deinit();
            result = roaring.RoaringBitmap.init(alloc);
            result = try bitmap.sliceRebased(alloc, doc_offset, upper);
        }
        const numbers = self.segmentNumbers(doc_offset, upper);
        if (@import("builtin").is_test) if (test_number_visits) |n| {
            n.* += numbers.len;
        };
        if (self.sorted) {
            try appendSegment(&result, numbers, doc_offset);
        } else for (numbers) |doc_num| {
            if (doc_num < doc_offset or doc_num >= upper) continue;
            try result.add(doc_num - doc_offset);
        }

        return result;
    }
};

/// Boolean field filter: matches documents by a boolean typed doc value.
pub const BoolFieldFilter = struct {
    field: []const u8,
    value: bool,
    control: ExecutionControl = .{},

    pub fn execute(self: BoolFieldFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry) FilterError!roaring.RoaringBitmap {
        return self.executeWithScope(alloc, seg, null);
    }

    fn executeWithScope(self: BoolFieldFilter, alloc: Allocator, seg: *const index_mod.SegmentEntry, scope: ?*const roaring.RoaringBitmap) FilterError!roaring.RoaringBitmap {
        try self.control.check();
        var result = roaring.RoaringBitmap.init(alloc);
        errdefer result.deinit();
        var reader = (try seg.reader.typedDocValuesScoped(alloc, self.field)) orelse return result;
        defer reader.deinit();
        if (reader.value_type != .bool_val) return result;
        if (scope) |domain| {
            if (domain.cardinality() > 1) reader.enableOptionalPointCache(64 * 1024);
            var docs = domain.iterator();
            while (docs.next()) |doc| {
                try self.control.check();
                const value = (try reader.getBool(doc)) orelse continue;
                if (value == self.value) try result.add(doc);
            }
        } else {
            var cursor = typed_dv.TypedDocValuesReader.Cursor.init(&reader);
            defer cursor.deinit();
            var visited: usize = 0;
            while (try cursor.next()) |entry| : (visited += 1) {
                if (visited % 256 == 0) try self.control.check();
                if (entry.doc_id >= seg.reader.doc_count) return error.InvalidSegment;
                if (entry.value.bool_val == self.value) try result.add(@intCast(entry.doc_id));
            }
        }
        return result;
    }
};

// ============================================================================
// Multi-segment filter execution
// ============================================================================

/// Return owned local matches. Release both the deletion lock and the
/// segment lease before callers run predicates that can re-enter storage.
pub fn liveSegmentMatches(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    filter: Filter,
    segment_idx: usize,
    doc_offset: u32,
) !roaring.RoaringBitmap {
    var lease = try snap.leaseSegment(segment_idx);
    defer lease.deinit();
    const seg = lease.entry;
    var matches = try filter.executeWithOffset(alloc, seg, doc_offset);
    seg.shared.lockDeletionShared();
    defer seg.shared.unlockDeletionShared();
    if (seg.shared.deleted) |*deleted| matches.andNotWith(deleted);
    return matches;
}

/// Execute a filter across all segments in a snapshot.
/// Returns matching global doc IDs (with per-segment offsets applied).
pub fn executeFilter(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    filter: Filter,
) ![]u32 {
    var all_ids = std.ArrayListUnmanaged(u32).empty;
    defer all_ids.deinit(alloc);

    var doc_offset: u32 = 0;
    for (snap.segments, 0..) |*physical, segment_idx| {
        const next_offset = std.math.add(u32, doc_offset, physical.reader.doc_count) catch return error.CountOverflow;
        var bm = try liveSegmentMatches(alloc, snap, filter, segment_idx, doc_offset);
        defer bm.deinit();

        try all_ids.ensureUnusedCapacity(alloc, bm.cardinality());
        var iter = bm.iterator();
        while (iter.next()) |doc_id| {
            all_ids.appendAssumeCapacity(doc_id + doc_offset);
        }

        doc_offset = next_offset;
    }

    return try all_ids.toOwnedSlice(alloc);
}

/// Execute a filter into one global bitmap without first materializing an
/// intermediate array of document IDs.
pub fn executeFilterBitmap(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    filter: Filter,
) !roaring.RoaringBitmap {
    var result = roaring.RoaringBitmap.init(alloc);
    errdefer result.deinit();

    var doc_offset: u32 = 0;
    var has_result = false;
    for (snap.segments, 0..) |*physical, segment_idx| {
        const next_offset = std.math.add(u32, doc_offset, physical.reader.doc_count) catch return error.CountOverflow;
        defer doc_offset = next_offset;
        if (physical.liveDocCount() == 0) continue;
        var local = try liveSegmentMatches(alloc, snap, filter, segment_idx, doc_offset);
        defer local.deinit();

        var shifted = try local.addOffset(doc_offset);
        defer shifted.deinit();
        if (!has_result) {
            result.deinit();
            result = shifted;
            shifted = roaring.RoaringBitmap.init(alloc);
            has_result = true;
        } else {
            try result.orWith(&shifted);
        }
    }
    return result;
}

/// Probe a substring dictionary only while all matching term postings fit the
/// caller's budget. Charge document frequencies before opening posting lists,
/// including duplicates and tombstones. A broad prefix returns no proof.
pub fn boundedPrefixDocs(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    field: []const u8,
    prefix: []const u8,
    control: ExecutionControl,
    buffer: []u32,
) !?[]const u32 {
    var remaining = buffer.len;
    var count: usize = 0;
    var offset: u32 = 0;
    for (snap.segments, 0..) |*physical, ordinal| {
        try control.check();
        const next_offset = try std.math.add(u32, offset, physical.reader.doc_count);
        defer offset = next_offset;
        if (physical.liveDocCount() == 0) continue;
        var lease = try snap.leaseSegment(ordinal);
        defer lease.deinit();
        var dictionary = (try lease.entry.reader.invertedIndexScoped(alloc, field)) orelse continue;
        defer dictionary.deinit();
        var terms = try dictionary.rangeTermIterator(prefix, null);
        defer terms.deinit();
        terms.setControl(control);
        var local = roaring.RoaringBitmap.init(alloc);
        defer local.deinit();
        while (try terms.next()) |entry| {
            if (!std.mem.startsWith(u8, entry.term, prefix)) break;
            const frequency = entry.result.docFreq();
            if (frequency > remaining) return null;
            remaining -= frequency;
            try unionTermEntry(alloc, &local, entry, control);
        }
        lease.entry.shared.lockDeletionShared();
        defer lease.entry.shared.unlockDeletionShared();
        if (lease.entry.shared.deleted) |d| local.andNotWith(&d);
        var docs = local.iterator();
        while (docs.next()) |id| {
            if (count == buffer.len or id >= physical.reader.doc_count) return error.InvalidData;
            buffer[count] = offset + id;
            count += 1;
        }
    }
    return buffer[0..count];
}

/// Count filter matches that also occur in a global document bitmap. Memory is
/// bounded by one segment posting bitmap rather than global posting cardinality.
pub fn countFilterIntersection(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    filter: Filter,
    global_docs: *const roaring.RoaringBitmap,
) !usize {
    var total: usize = 0;
    var doc_offset: u32 = 0;
    for (snap.segments, 0..) |_, segment_idx| {
        var segment_lease = try snap.leaseSegment(segment_idx);
        defer segment_lease.deinit();
        const seg = segment_lease.entry;
        var local = try filter.executeWithOffset(alloc, seg, doc_offset);
        defer local.deinit();
        {
            seg.shared.lockDeletionShared();
            defer seg.shared.unlockDeletionShared();
            if (seg.shared.deleted) |d| local.andNotWith(&d);
        }

        const next_offset = std.math.add(u32, doc_offset, seg.reader.doc_count) catch
            return error.CountOverflow;
        var selected = try global_docs.sliceRebased(alloc, doc_offset, next_offset);
        defer selected.deinit();
        local.andWith(&selected);
        total = std.math.add(usize, total, local.cardinality()) catch return error.CountOverflow;
        doc_offset = next_offset;
    }
    return total;
}

/// A bounded postfix program over immutable word streams. Dense words use
/// bitwise operations; sparse inputs skip absent words. Optional cache misses,
/// oversized expressions and unsupported leaves use the ordinary executor.
const BorrowedCount = struct {
    const Op = union(enum) { input: usize, all, none, intersect, subtract, threshold: struct { count: usize, required: u32 } };
    ops: [128]Op = undefined,
    op_count: usize = 0,
    pins: [64]roaring.BorrowedBitmap = undefined,
    pin_count: usize = 0,
    controls: [32]ExecutionControl = undefined,
    control_count: usize = 0,
    word_steps: ?*usize = null, // Test instrumentation; no production increments.
    fn deinit(self: *@This()) void {
        for (self.pins[0..self.pin_count]) |*pin| pin.deinit();
    }
    fn append(self: *@This(), op: Op) !void {
        if (self.op_count == self.ops.len) return error.BorrowedCountUnavailable;
        self.ops[self.op_count] = op;
        self.op_count += 1;
    }
    fn compile(self: *@This(), filter: Filter, offset: u32, count: u32, depth: usize) anyerror!void {
        if (depth == 32) return error.BorrowedCountUnavailable;
        switch (filter) {
            .match_all => try self.append(.all),
            .match_none => try self.append(.none),
            .doc_num => |f| {
                const producer = f.producer orelse return error.BorrowedCountUnavailable;
                if (f.bitmap != null or f.doc_nums.len != 0) return error.InvalidArgument;
                const borrow = producer.borrow orelse return error.BorrowedCountUnavailable;
                if (self.pin_count == self.pins.len) return error.BorrowedCountUnavailable;
                const pin = try borrow(producer.ptr, offset, count) orelse return error.BorrowedCountUnavailable;
                self.pins[self.pin_count] = pin;
                self.pin_count += 1;
                try self.append(.{ .input = self.pin_count - 1 });
            },
            .bool_filter => |f| {
                try f.control.check();
                if (self.control_count == self.controls.len) return error.BorrowedCountUnavailable;
                self.controls[self.control_count] = f.control;
                self.control_count += 1;
                var positive = false;
                for (f.must, 0..) |child, i| {
                    if (child == .match_all and (positive or i + 1 < f.must.len)) continue;
                    try self.compile(child.withControl(f.control), offset, count, depth + 1);
                    if (positive) try self.append(.intersect);
                    positive = true;
                }
                if (f.should.len != 0) {
                    const required = if (f.min_should_match == 0 and !positive) 1 else f.min_should_match;
                    if (required != 0) {
                        if (required > f.should.len) {
                            try self.append(.none);
                        } else {
                            for (f.should) |child| try self.compile(child.withControl(f.control), offset, count, depth + 1);
                            try self.append(.{ .threshold = .{ .count = f.should.len, .required = required } });
                        }
                        if (positive) try self.append(.intersect);
                        positive = true;
                    }
                }
                // Match the ordinary executor's empty-positive semantics.
                if (!positive) {
                    try self.append(.none);
                    return;
                }
                for (f.must_not) |child| {
                    try self.compile(child.withControl(f.control), offset, count, depth + 1);
                    try self.append(.subtract);
                }
            },
            else => return error.BorrowedCountUnavailable,
        }
    }
    fn evaluate(self: *const @This(), inputs: []const u64) u64 {
        var stack: [128]u64 = undefined;
        var length: usize = 0;
        for (self.ops[0..self.op_count]) |op| switch (op) {
            .input => |i| {
                stack[length] = inputs[i];
                length += 1;
            },
            .all => {
                stack[length] = ~@as(u64, 0);
                length += 1;
            },
            .none => {
                stack[length] = 0;
                length += 1;
            },
            .intersect, .subtract => {
                length -= 1;
                stack[length - 1] &= if (op == .subtract) ~stack[length] else stack[length];
            },
            .threshold => |threshold| {
                const start = length - threshold.count;
                var bits: u64 = 0;
                if (threshold.required == 1) {
                    for (stack[start..length]) |value| bits |= value;
                } else {
                    // Bit-sliced counters evaluate 64 document thresholds at
                    // once, without per-document hash maps or counter arrays.
                    var planes: [8]u64 = @splat(0);
                    for (stack[start..length]) |value| {
                        var carry = value;
                        for (&planes) |*plane| {
                            const next = plane.* & carry;
                            plane.* ^= carry;
                            carry = next;
                        }
                    }
                    var equal: u64 = ~@as(u64, 0);
                    var greater: u64 = 0;
                    var index: usize = planes.len;
                    while (index != 0) {
                        index -= 1;
                        if (threshold.required & (@as(u32, 1) << @intCast(index)) == 0) {
                            greater |= equal & planes[index];
                            equal &= ~planes[index];
                        } else equal &= planes[index];
                    }
                    bits = greater | equal;
                }
                stack[start] = bits;
                length = start + 1;
            },
        };
        std.debug.assert(length == 1);
        return stack[0];
    }
    fn cardinality(self: *const @This(), count: u32, deleted: ?*const roaring.RoaringBitmap) !usize {
        for (self.controls[0..self.control_count]) |control| try control.check();
        // The common binary operations use compressed container kernels. The
        // general word program remains for nested and threshold expressions.
        if (self.op_count == 3 and self.ops[0] == .input and self.ops[1] == .input) {
            const left = self.pins[self.ops[0].input].bitmap;
            const right = self.pins[self.ops[1].input].bitmap;
            const op = self.ops[2];
            const conjunction = op == .intersect or (op == .threshold and op.threshold.required == 2);
            const disjunction = op == .threshold and op.threshold.required == 1;
            if ((conjunction or disjunction or op == .subtract) and (left.maximum() orelse 0) < count and (right.maximum() orelse 0) < count) {
                // Producer contracts are segment-local; no range rebasing is
                // necessary on this complete immutable membership path.
                const left_count = self.pins[self.ops[0].input].cached_cardinality;
                if (left == right) {
                    if (op == .subtract) return 0;
                    return (left_count orelse left.cardinality()) - (if (deleted) |d| left.intersectionCardinality(d) else 0);
                }
                const intersection = left.intersectionCardinalityExcluding(right, deleted);
                if (conjunction) return intersection;
                const left_live = (left_count orelse left.cardinality()) - (if (deleted) |d| left.intersectionCardinality(d) else 0);
                if (op == .subtract) return left_live - intersection;
                const right_live = (self.pins[self.ops[1].input].cached_cardinality orelse right.cardinality()) - (if (deleted) |d| right.intersectionCardinality(d) else 0);
                return left_live - intersection + right_live;
            }
        }
        // Boolean operations are bitwise: outside the input union their
        // value equals evaluation on zero inputs. Count a true default from
        // the live-document cardinality and subtract only sparse exceptions.
        // Complements therefore never walk absent document-number words.
        const empty_inputs: [64]u64 = @splat(0);
        const universe = self.evaluate(empty_inputs[0..self.pin_count]) != 0;
        if (self.op_count == 1 and self.ops[0] == .all) return count - (if (deleted) |d| d.rangeCardinality(0, count) else 0);
        if (self.pin_count == 1) {
            const pin = self.pins[0];
            if ((pin.bitmap.maximum() orelse 0) < count) {
                const present = self.evaluate(&.{~@as(u64, 0)}) != 0;
                const live: usize = if (universe) count - (if (deleted) |d| d.rangeCardinality(0, count) else 0) else 0;
                // A one-variable Boolean expression is constant, the input,
                // or its complement. Reuse publication-time cardinality.
                if (universe == present) return if (universe) live else 0;
                const matched = (pin.cached_cardinality orelse pin.bitmap.cardinality()) - (if (deleted) |d| pin.bitmap.intersectionCardinality(d) else 0);
                return if (universe) live - matched else matched;
            }
        }
        var iterators: [64]roaring.RoaringBitmap.WordIterator = undefined;
        var current: [64]?roaring.RoaringBitmap.Word = @splat(null);
        for (self.pins[0..self.pin_count], 0..) |pin, i| {
            iterators[i] = pin.bitmap.wordIterator();
            current[i] = iterators[i].next();
        }
        var deleted_iterator = if (deleted) |d| d.wordIterator() else null;
        var deleted_word = if (deleted_iterator) |*it| it.next() else null;
        var total: usize = 0;
        var steps: usize = 0;
        while (true) {
            var next: u64 = count;
            for (current[0..self.pin_count]) |word| if (word) |value| {
                next = @min(next, value.base);
            };
            if (next >= count) break;
            if (steps % 256 == 0) for (self.controls[0..self.control_count]) |control| try control.check();
            steps += 1;
            if (@import("builtin").is_test) if (self.word_steps) |counter| {
                counter.* += 1;
            };
            var inputs: [64]u64 = @splat(0);
            for (current[0..self.pin_count], 0..) |word, i| if (word) |value| {
                if (value.base == next) {
                    inputs[i] = value.bits;
                    current[i] = iterators[i].next();
                }
            };
            const result = self.evaluate(inputs[0..self.pin_count]);
            var bits = if (universe) ~result else result;
            while (deleted_word != null and deleted_word.?.base < next) deleted_word = deleted_iterator.?.next();
            if (deleted_word) |word| if (word.base == next) {
                bits &= ~word.bits;
            };
            if (count - next < 64) bits &= (@as(u64, 1) << @intCast(count - next)) - 1;
            total += @popCount(bits);
        }
        return if (universe) (count - (if (deleted) |d| d.rangeCardinality(0, count) else 0)) - total else total;
    }
};

fn countBorrowedBoolean(seg: *index_mod.SegmentEntry, filter: Filter, offset: u32) !?usize {
    var program: BorrowedCount = .{};
    defer program.deinit();
    program.compile(filter, offset, seg.reader.doc_count, 0) catch |err| switch (err) {
        error.BorrowedCountUnavailable => return null,
        else => return err,
    };
    seg.shared.lockDeletionShared();
    defer seg.shared.unlockDeletionShared();
    return try program.cardinality(seg.reader.doc_count, if (seg.shared.deleted) |*d| d else null);
}

/// Count a filter across all segments without materializing matching document IDs.
///
/// The filter implementation still builds its per-segment bitmap, which is also
/// required for positional and compound-query verification.  Counting consumes
/// only the bitmap cardinality after applying the live-doc mask, so memory does
/// not grow with the number of matches across the snapshot.
pub fn countFilter(
    alloc: Allocator,
    snap: *const index_mod.IndexSnapshot,
    filter: Filter,
) !usize {
    var total: usize = 0;
    var doc_offset: u32 = 0;
    for (snap.segments, 0..) |_, segment_idx| {
        var seg = &snap.segments[segment_idx];
        const next_offset = std.math.add(u32, doc_offset, seg.reader.doc_count) catch return error.CountOverflow;
        if (filter == .bool_filter) if (try countBorrowedBoolean(seg, filter, doc_offset)) |count| {
            total = std.math.add(usize, total, count) catch return error.CountOverflow;
            doc_offset = next_offset;
            continue;
        };
        if (filter == .doc_num and filter.doc_num.producer != null) {
            if (filter.doc_num.bitmap != null or filter.doc_num.doc_nums.len != 0) return error.InvalidArgument;
            const producer = filter.doc_num.producer.?;
            if (producer.borrow) |borrow| if (try borrow(producer.ptr, doc_offset, seg.reader.doc_count)) |view| {
                var held = view;
                defer held.deinit();
                seg.shared.lockDeletionShared();
                defer seg.shared.unlockDeletionShared();
                var count = held.cached_cardinality orelse held.bitmap.cardinality();
                if (seg.shared.deleted) |*deleted| count -= held.bitmap.intersectionCardinality(deleted);
                total = std.math.add(usize, total, count) catch return error.CountOverflow;
                doc_offset = next_offset;
                continue;
            };
        }
        if (filter == .doc_num and filter.doc_num.bitmap != null and filter.doc_num.producer == null and filter.doc_num.doc_nums.len == 0) {
            seg.shared.lockDeletionShared();
            defer seg.shared.unlockDeletionShared();
            if (seg.shared.deleted == null) {
                total = std.math.add(usize, total, filter.doc_num.bitmap.?.rangeCardinality(doc_offset, next_offset)) catch return error.CountOverflow;
                doc_offset = next_offset;
                continue;
            }
        }
        var segment_lease = try snap.leaseSegment(segment_idx);
        defer segment_lease.deinit();
        seg = segment_lease.entry;
        var bm = try filter.executeWithOffset(alloc, seg, doc_offset);
        defer bm.deinit();

        {
            seg.shared.lockDeletionShared();
            defer seg.shared.unlockDeletionShared();
            if (seg.shared.deleted) |d| bm.andNotWith(&d);
        }
        total = std.math.add(usize, total, bm.cardinality()) catch return error.CountOverflow;
        doc_offset = std.math.add(u32, doc_offset, seg.reader.doc_count) catch
            return error.CountOverflow;
    }
    return total;
}

// ============================================================================
// Tests
// ============================================================================

const testing = std.testing;

const TestTermDocument = struct { terms: []const inverted.InvertedIndexBuilder.TermHit };
const NamedTestTermField = struct {
    name: []const u8,
    docs: []const TestTermDocument,
};

fn buildTestSegmentWithTerms(alloc: Allocator, docs: []const TestTermDocument) ![]u8 {
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();

    for (docs, 0..) |doc, i| {
        try inv_builder.addDocument(@intCast(i), doc.terms);
    }
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("body");
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);

    for (0..docs.len) |i| {
        var id_buf: [16]u8 = undefined;
        const id_str = std.fmt.bufPrint(&id_buf, "{d}", .{i}) catch unreachable;
        try seg_writer.addStoredDoc(id_str, "{}");
    }

    return seg_writer.build();
}

fn buildTestSegmentWithNamedTermFields(
    alloc: Allocator,
    fields: []const NamedTestTermField,
) ![]u8 {
    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();

    var doc_count: usize = 0;
    for (fields) |field| {
        if (doc_count == 0) doc_count = field.docs.len else if (field.docs.len != doc_count) return error.InvalidData;
        var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
        defer inv_builder.deinit();
        for (field.docs, 0..) |doc, i| try inv_builder.addDocument(@intCast(i), doc.terms);
        const inv_data = try inv_builder.build();
        defer alloc.free(inv_data);
        const field_idx = try seg_writer.addField(field.name);
        try seg_writer.addSection(field_idx, .inverted_text, inv_data);
    }

    for (0..doc_count) |i| {
        var id_buf: [16]u8 = undefined;
        const id_str = std.fmt.bufPrint(&id_buf, "{d}", .{i}) catch unreachable;
        try seg_writer.addStoredDoc(id_str, "{}");
    }
    return seg_writer.build();
}

fn buildGeoTestSegment(alloc: Allocator, points: []const typed_dv.GeoPoint) ![]u8 {
    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .geo_point, 128);
    defer dv_writer.deinit();
    for (points, 0..) |point, doc_id| {
        try dv_writer.add(@intCast(doc_id), .{ .geo_point = point });
    }
    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    for (points, 0..) |point, doc_id| {
        const hash = geo.encode(.{ .lat = point.lat, .lon = point.lon }, geo.index_geohash_precision);
        const hits = [_]inverted.InvertedIndexBuilder.TermHit{.{
            .term = hash[0..geo.index_geohash_precision],
            .freq = 1,
        }};
        try inv_builder.addDocument(@intCast(doc_id), &hits);
    }
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("location");
    try seg_writer.addSection(field_idx, .typed_doc_values, dv_data);
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);

    for (points, 0..) |_, i| {
        var id_buf: [16]u8 = undefined;
        const id_str = std.fmt.bufPrint(&id_buf, "{d}", .{i}) catch unreachable;
        try seg_writer.addStoredDoc(id_str, "{}");
    }

    return seg_writer.build();
}

test "term filter finds matching docs" {
    const alloc = testing.allocator;

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{ .{ .term = "hello", .freq = 2, .norm = 15 }, .{ .term = "world", .freq = 1, .norm = 15 } } },
        .{ .terms = &.{.{ .term = "world", .freq = 1, .norm = 8 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // Filter for "hello" — should match docs 0, 1
    const filter = Filter{ .term = .{ .field = "body", .term = "hello" } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expectEqual(@as(usize, 2), bm.cardinality());
    try testing.expect(bm.contains(0));
    try testing.expect(bm.contains(1));
    try testing.expect(!bm.contains(2));
}

test "bool filter AND" {
    const alloc = testing.allocator;

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{ .{ .term = "hello", .freq = 1, .norm = 10 }, .{ .term = "world", .freq = 1, .norm = 10 } } },
        .{ .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "world", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // AND: "hello" AND "world" — only doc 0
    const filter = Filter{ .bool_filter = .{
        .must = &.{
            .{ .term = .{ .field = "body", .term = "hello" } },
            .{ .term = .{ .field = "body", .term = "world" } },
        },
        .should = &.{},
        .must_not = &.{},
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expectEqual(@as(usize, 1), bm.cardinality());
    try testing.expect(bm.contains(0));
}

test "bool filter OR" {
    const alloc = testing.allocator;

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "world", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "other", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // OR: "hello" OR "world" — docs 0, 1
    const filter = Filter{ .bool_filter = .{
        .must = &.{},
        .should = &.{
            .{ .term = .{ .field = "body", .term = "hello" } },
            .{ .term = .{ .field = "body", .term = "world" } },
        },
        .must_not = &.{},
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expectEqual(@as(usize, 2), bm.cardinality());
    try testing.expect(bm.contains(0));
    try testing.expect(bm.contains(1));
}

test "bool filter respects min_should_match" {
    const alloc = testing.allocator;

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{ .{ .term = "alpha", .freq = 1, .norm = 10 }, .{ .term = "beta", .freq = 1, .norm = 10 } } },
        .{ .terms = &.{ .{ .term = "alpha", .freq = 1, .norm = 10 }, .{ .term = "gamma", .freq = 1, .norm = 10 } } },
        .{ .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    const filter = Filter{ .bool_filter = .{
        .must = &.{},
        .should = &.{
            .{ .term = .{ .field = "body", .term = "alpha" } },
            .{ .term = .{ .field = "body", .term = "beta" } },
            .{ .term = .{ .field = "body", .term = "gamma" } },
        },
        .must_not = &.{},
        .min_should_match = 2,
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expectEqual(@as(usize, 2), bm.cardinality());
    try testing.expect(bm.contains(0));
    try testing.expect(bm.contains(1));
    try testing.expect(!bm.contains(2));
}

test "bool filter treats should clauses as optional when must matches and min_should_match is zero" {
    const alloc = testing.allocator;

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{ .{ .term = "alpha", .freq = 1, .norm = 10 }, .{ .term = "beta", .freq = 1, .norm = 10 } } },
        .{ .terms = &.{.{ .term = "alpha", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "beta", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    const filter = Filter{ .bool_filter = .{
        .must = &.{.{ .term = .{ .field = "body", .term = "alpha" } }},
        .should = &.{.{ .term = .{ .field = "body", .term = "beta" } }},
        .must_not = &.{},
        .min_should_match = 0,
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expectEqual(@as(usize, 2), bm.cardinality());
    try testing.expect(bm.contains(0));
    try testing.expect(bm.contains(1));
    try testing.expect(!bm.contains(2));
}

test "bool filter NOT" {
    const alloc = testing.allocator;

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{ .{ .term = "hello", .freq = 1, .norm = 10 }, .{ .term = "world", .freq = 1, .norm = 10 } } },
        .{ .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "world", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // "hello" AND NOT "world" — only doc 1
    const filter = Filter{ .bool_filter = .{
        .must = &.{
            .{ .term = .{ .field = "body", .term = "hello" } },
        },
        .should = &.{},
        .must_not = &.{
            .{ .term = .{ .field = "body", .term = "world" } },
        },
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expectEqual(@as(usize, 1), bm.cardinality());
    try testing.expect(bm.contains(1));
}

test "match all filter" {
    const alloc = testing.allocator;

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "world", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    const filter = Filter{ .match_all = {} };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expectEqual(@as(usize, 2), bm.cardinality());
    try testing.expect(bm.contains(0));
    try testing.expect(bm.contains(1));
}

test "prefix filter" {
    const alloc = testing.allocator;

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{.{ .term = "apple", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "application", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "banana", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // Prefix "app" — should match docs 0 (apple) and 1 (application)
    const filter = Filter{ .prefix = .{ .field = "body", .prefix = "app" } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expectEqual(@as(usize, 2), bm.cardinality());
    try testing.expect(bm.contains(0));
    try testing.expect(bm.contains(1));
    try testing.expect(!bm.contains(2));

    var ids: [2]u32 = undefined;
    try testing.expectEqualSlices(u32, &.{ 0, 1 }, (try boundedPrefixDocs(alloc, snap, "body", "app", .{}, &ids)).?);
    try testing.expect(try boundedPrefixDocs(alloc, snap, "body", "app", .{}, ids[0..1]) == null);
    try testing.expectEqual(@as(usize, 0), (try boundedPrefixDocs(alloc, snap, "body", "absent", .{}, &ids)).?.len);
}

test "prefix filter seeks late range in large term dictionary" {
    const alloc = testing.allocator;

    var hits = std.ArrayListUnmanaged(inverted.InvertedIndexBuilder.TermHit).empty;
    defer hits.deinit(alloc);
    var owned_terms = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (owned_terms.items) |term| alloc.free(term);
        owned_terms.deinit(alloc);
    }
    for (0..4_096) |i| {
        const term = try std.fmt.allocPrint(alloc, "catalog-{d:0>5}", .{i});
        owned_terms.append(alloc, term) catch |err| {
            alloc.free(term);
            return err;
        };
        try hits.append(alloc, .{ .term = term, .freq = 1, .norm = 10 });
    }
    try hits.append(alloc, .{ .term = "zz-target", .freq = 1, .norm = 10 });

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{.{ .terms = hits.items }});
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const seg = &writer.snapshot().segments[0];
    const filter = Filter{ .prefix = .{ .field = "body", .prefix = "zz-" } };
    var stats: PrefixFilter.ExecutionStats = .{};
    var bm = try filter.prefix.executeWithStats(alloc, seg, &stats);
    defer bm.deinit();
    try testing.expectEqual(@as(usize, 1), bm.cardinality());
    try testing.expect(bm.contains(0));
    try testing.expectEqual(@as(u64, 1), stats.matching_terms);
    // The late seek may decode the tail of one dictionary block, but it must
    // not revisit the thousands of lexicographically earlier entries.
    try testing.expect(stats.dictionary_terms_decoded < 128);
}

test "prefix filter uses a materialized companion with old-segment fallback" {
    const alloc = testing.allocator;
    const source_docs = &[_]TestTermDocument{
        .{ .terms = &.{.{ .term = "apple", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "application", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "banana", .freq = 1, .norm = 10 }} },
    };
    const companion_docs = &[_]TestTermDocument{
        .{ .terms = &.{.{ .term = "app", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "app", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{} },
    };
    const new_segment = try buildTestSegmentWithNamedTermFields(alloc, &.{
        .{ .name = "body", .docs = source_docs },
        .{ .name = "body._root_prefix", .docs = companion_docs },
    });
    defer alloc.free(new_segment);
    const old_segment = try buildTestSegmentWithTerms(alloc, source_docs);
    defer alloc.free(old_segment);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(new_segment);
    try writer.addSegment(old_segment);
    const filter = PrefixFilter{
        .field = "body",
        .prefix = "app",
        .indexed_field = "body._root_prefix",
    };

    var new_stats: PrefixFilter.ExecutionStats = .{};
    var new_matches = try filter.executeWithStats(alloc, &writer.snapshot().segments[0], &new_stats);
    defer new_matches.deinit();
    try testing.expectEqual(@as(usize, 2), new_matches.cardinality());
    try testing.expectEqual(@as(u64, 0), new_stats.dictionary_terms_decoded);

    var old_stats: PrefixFilter.ExecutionStats = .{};
    var old_matches = try filter.executeWithStats(alloc, &writer.snapshot().segments[1], &old_stats);
    defer old_matches.deinit();
    try testing.expectEqual(@as(usize, 2), old_matches.cardinality());
    try testing.expect(old_stats.dictionary_terms_decoded > 0);
    try testing.expectEqual(@as(u64, 2), old_stats.matching_terms);
}

test "multi-segment filter execution" {
    const alloc = testing.allocator;

    const seg1 = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "world", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg1);

    const seg2 = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "other", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg2);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg1);
    try writer.addSegment(seg2);

    const snap = writer.snapshot();
    const filter = Filter{ .term = .{ .field = "body", .term = "hello" } };
    const results = try executeFilter(alloc, snap, filter);
    defer alloc.free(results);

    // Doc 0 from seg1, doc 0 from seg2 (offset by 2)
    try testing.expectEqual(@as(usize, 2), results.len);
    try testing.expectEqual(@as(u32, 0), results[0]);
    try testing.expectEqual(@as(u32, 2), results[1]);
    try testing.expectEqual(@as(usize, 2), try countFilter(alloc, snap, filter));

    var bitmap = try executeFilterBitmap(alloc, snap, filter);
    defer bitmap.deinit();
    try testing.expectEqual(@as(usize, 2), bitmap.cardinality());
    try testing.expect(bitmap.contains(0));
    try testing.expect(bitmap.contains(2));

    var intersection = roaring.RoaringBitmap.init(alloc);
    defer intersection.deinit();
    try intersection.add(2);
    try testing.expectEqual(@as(usize, 1), try countFilterIntersection(alloc, snap, filter, &intersection));
}

test "fuzzy filter finds similar terms" {
    const alloc = testing.allocator;

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{.{ .term = "hello", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "world", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "hallo", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // Fuzzy "helo" with distance 1 should match "hello" (substitution l→o)
    const filter = Filter{ .fuzzy = .{ .field = "body", .term = "helo", .max_edits = 1 } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    // Should find "hello" (edit distance 1 from "helo")
    try testing.expect(bm.contains(0));
    // "world" is too far
    try testing.expect(!bm.contains(1));
}

test "edit distance computation" {
    try testing.expectEqual(@as(u32, 0), editDistance("hello", "hello"));
    try testing.expectEqual(@as(u32, 1), editDistance("hello", "helo"));
    try testing.expectEqual(@as(u32, 1), editDistance("hello", "hallo"));
    try testing.expectEqual(@as(u32, 1), editDistance("hello", "helloo"));
    try testing.expectEqual(@as(u32, 2), editDistance("hello", "haxlo"));
    try testing.expectEqual(@as(u32, 4), editDistance("hello", "world"));
}

test "range filter on typed doc values" {
    const alloc = testing.allocator;

    // Build a segment with typed doc values
    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();

    // Create typed doc values for "price" field
    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .numeric_val, 128);
    defer dv_writer.deinit();
    try dv_writer.add(0, .{ .numeric_val = .{ .i64_val = 10 } });
    try dv_writer.add(1, .{ .numeric_val = .{ .f64_val = 25.0 } });
    try dv_writer.add(2, .{ .numeric_val = .{ .u64_val = 50 } });

    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    const field_idx = try seg_writer.addField("price");
    try seg_writer.addSection(field_idx, .typed_doc_values, dv_data);

    // Add stored docs
    try seg_writer.addStoredDoc("a", "{}");
    try seg_writer.addStoredDoc("b", "{}");
    try seg_writer.addStoredDoc("c", "{}");

    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // Range [15, 40) should match doc 1 (price=25)
    const filter = Filter{ .range = .{ .field = "price", .min_val = 15.0, .max_val = 40.0 } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expectEqual(@as(usize, 1), bm.cardinality());
    try testing.expect(bm.contains(1));

    // Range [0, 100) should match all
    const filter2 = Filter{ .range = .{ .field = "price", .min_val = 0.0, .max_val = 100.0 } };
    var bm2 = try filter2.execute(alloc, seg);
    defer bm2.deinit();
    try testing.expectEqual(@as(usize, 3), bm2.cardinality());
}

test "geo distance filter" {
    const alloc = testing.allocator;

    const seg_bytes = try buildGeoTestSegment(alloc, &.{
        .{ .lat = 37.7749, .lon = -122.4194 }, // San Francisco
        .{ .lat = 40.7128, .lon = -74.0060 }, // New York
        .{ .lat = 37.8044, .lon = -122.2712 }, // Oakland
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // 20km radius from SF center — should match SF and Oakland, not NYC
    const filter = Filter{ .geo_distance = .{
        .field = "location",
        .center = .{ .lat = 37.7749, .lon = -122.4194 },
        .radius_meters = 20_000,
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0)); // SF
    try testing.expect(!bm.contains(1)); // NYC is far
    try testing.expect(bm.contains(2)); // Oakland is close
}

test "geo bbox filter refines indexed geohash candidates" {
    const alloc = testing.allocator;

    const seg_bytes = try buildGeoTestSegment(alloc, &.{
        .{ .lat = 37.7749, .lon = -122.4194 }, // inside
        .{ .lat = 40.7128, .lon = -74.0060 }, // outside
        .{ .lat = 37.8044, .lon = -122.2712 }, // outside exact bbox
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    var candidates = (try geoCandidateBitmapForBoxAlloc(alloc, seg, "location", 37.70, -122.50, 37.80, -122.30)) orelse
        return error.TestExpectedEqual;
    defer candidates.deinit();
    try testing.expect(candidates.contains(0));
    try testing.expect(!candidates.contains(1));

    const filter = Filter{ .geo_bbox = .{
        .field = "location",
        .min_lat = 37.70,
        .min_lon = -122.50,
        .max_lat = 37.80,
        .max_lon = -122.30,
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0));
    try testing.expect(!bm.contains(1));
    try testing.expect(!bm.contains(2));
}

test "geo filter candidate precision adapts to selective boxes" {
    const tiny_ranges = geoSplitLongitudeRanges(-122.4195, -122.4190);
    const tiny_precision = geoCandidatePrecisionForBBox(37.7745, 37.7750, tiny_ranges) orelse return error.TestExpectedEqual;
    try testing.expect(tiny_precision >= 8);

    const regional_ranges = geoSplitLongitudeRanges(-123.0, -121.0);
    const regional_precision = geoCandidatePrecisionForBBox(37.0, 38.0, regional_ranges) orelse return error.TestExpectedEqual;
    try testing.expect(regional_precision < tiny_precision);
}

test "geo bbox coarse candidates expand max precision geohash terms" {
    const alloc = testing.allocator;

    const seg_bytes = try buildGeoTestSegment(alloc, &.{
        .{ .lat = 37.7749, .lon = -122.4194 }, // San Francisco
        .{ .lat = 40.7128, .lon = -74.0060 }, // New York
        .{ .lat = 37.8044, .lon = -122.2712 }, // Oakland
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    const ranges = geoSplitLongitudeRanges(-123.0, -121.0);
    const precision = geoCandidatePrecisionForBBox(37.0, 38.0, ranges) orelse return error.TestExpectedEqual;
    try testing.expect(precision < geo.index_geohash_precision);

    var candidates = (try geoCandidateBitmapForRangesAlloc(alloc, seg, "location", 37.0, 38.0, ranges, precision)) orelse
        return error.TestExpectedEqual;
    defer candidates.deinit();

    try testing.expect(candidates.contains(0));
    try testing.expect(!candidates.contains(1));
    try testing.expect(candidates.contains(2));
}

test "geo bbox dense coarse candidates fall back to exact doc values" {
    const alloc = testing.allocator;

    const point_count = geo_filter_min_candidate_doc_budget + 1;
    const points = try alloc.alloc(typed_dv.GeoPoint, point_count);
    defer alloc.free(points);
    for (points, 0..) |*point, i| {
        const offset = @as(f64, @floatFromInt(i % 16)) * 0.000001;
        point.* = .{ .lat = 37.7749 + offset, .lon = -122.4194 - offset };
    }

    const seg_bytes = try buildGeoTestSegment(alloc, points);
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];
    const ranges = geoSplitLongitudeRanges(-123.0, -121.0);
    const precision = geoCandidatePrecisionForBBox(37.0, 38.0, ranges) orelse return error.TestExpectedEqual;
    try testing.expect(precision < geo.index_geohash_precision);

    var maybe_candidates = try geoCandidateBitmapForRangesAlloc(alloc, seg, "location", 37.0, 38.0, ranges, precision);
    defer if (maybe_candidates) |*candidates| candidates.deinit();
    try testing.expect(maybe_candidates == null);

    const filter = Filter{ .geo_bbox = .{
        .field = "location",
        .min_lat = 37.0,
        .min_lon = -123.0,
        .max_lat = 38.0,
        .max_lon = -121.0,
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();
    try testing.expectEqual(point_count, bm.cardinality());
}

test "geo bbox filter supports antimeridian wrapped longitude ranges" {
    const alloc = testing.allocator;

    const seg_bytes = try buildGeoTestSegment(alloc, &.{
        .{ .lat = 0.0, .lon = 179.8 },
        .{ .lat = 0.0, .lon = -179.8 },
        .{ .lat = 0.0, .lon = 0.0 },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    const filter = Filter{ .geo_bbox = .{
        .field = "location",
        .min_lat = -1.0,
        .min_lon = 179.5,
        .max_lat = 1.0,
        .max_lon = -179.5,
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0));
    try testing.expect(bm.contains(1));
    try testing.expect(!bm.contains(2));
}

test "geo distance filter uses indexed candidates across antimeridian" {
    const alloc = testing.allocator;

    const seg_bytes = try buildGeoTestSegment(alloc, &.{
        .{ .lat = 0.0, .lon = 179.9 },
        .{ .lat = 0.0, .lon = -179.9 },
        .{ .lat = 0.0, .lon = 170.0 },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    const filter = Filter{ .geo_distance = .{
        .field = "location",
        .center = .{ .lat = 0.0, .lon = 179.95 },
        .radius_meters = 30_000,
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0));
    try testing.expect(bm.contains(1));
    try testing.expect(!bm.contains(2));
}

test "phrase filter exact adjacency" {
    const alloc = testing.allocator;

    // Doc 0: "hello world" — hello@0, world@1
    // Doc 1: "world hello" — world@0, hello@1
    // Doc 2: "hello foo world" — hello@0, foo@1, world@2
    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10, .positions = &.{0} },
            .{ .term = "world", .freq = 1, .norm = 10, .positions = &.{1} },
        } },
        .{ .terms = &.{
            .{ .term = "world", .freq = 1, .norm = 10, .positions = &.{0} },
            .{ .term = "hello", .freq = 1, .norm = 10, .positions = &.{1} },
        } },
        .{ .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10, .positions = &.{0} },
            .{ .term = "foo", .freq = 1, .norm = 10, .positions = &.{1} },
            .{ .term = "world", .freq = 1, .norm = 10, .positions = &.{2} },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // Phrase "hello world" (slop=0) — only doc 0
    const filter = Filter{ .phrase = .{
        .field = "body",
        .terms = &.{ "hello", "world" },
        .slop = 0,
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0)); // hello@0, world@1 ✓
    try testing.expect(!bm.contains(1)); // world@0, hello@1 — wrong order
    try testing.expect(!bm.contains(2)); // hello@0, world@2 — gap too big
}

test "phrase filter with slop" {
    const alloc = testing.allocator;

    // Doc 0: "hello foo world" — hello@0, foo@1, world@2
    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10, .positions = &.{0} },
            .{ .term = "foo", .freq = 1, .norm = 10, .positions = &.{1} },
            .{ .term = "world", .freq = 1, .norm = 10, .positions = &.{2} },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // Phrase "hello world" slop=0 — should NOT match (gap of 1)
    const filter0 = Filter{ .phrase = .{
        .field = "body",
        .terms = &.{ "hello", "world" },
        .slop = 0,
    } };
    var bm0 = try filter0.execute(alloc, seg);
    defer bm0.deinit();
    try testing.expect(!bm0.contains(0));

    // Phrase "hello world" slop=1 — should match (world@2 is 1 away from expected@1)
    const filter1 = Filter{ .phrase = .{
        .field = "body",
        .terms = &.{ "hello", "world" },
        .slop = 1,
    } };
    var bm1 = try filter1.execute(alloc, seg);
    defer bm1.deinit();
    try testing.expect(bm1.contains(0));
}

test "wildcard filter with prefix star" {
    const alloc = testing.allocator;

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{.{ .term = "foobar", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "foobaz", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "barfoo", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // "foo*" matches foobar and foobaz
    const filter = Filter{ .wildcard = .{ .field = "body", .pattern = "foo*" } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0));
    try testing.expect(bm.contains(1));
    try testing.expect(!bm.contains(2));
}

test "wildcard filter with suffix star" {
    const alloc = testing.allocator;

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{.{ .term = "foobar", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "bazbar", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "foobaz", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // "*bar" matches foobar and bazbar
    const filter = Filter{ .wildcard = .{ .field = "body", .pattern = "*bar" } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0));
    try testing.expect(bm.contains(1));
    try testing.expect(!bm.contains(2));
}

test "wildcard filter with question mark" {
    const alloc = testing.allocator;

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{.{ .term = "foo", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "fao", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "fooo", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // "f?o" matches foo and fao (single char wildcard), not fooo (too long)
    const filter = Filter{ .wildcard = .{ .field = "body", .pattern = "f?o" } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0)); // foo
    try testing.expect(bm.contains(1)); // fao
    try testing.expect(!bm.contains(2)); // fooo — too long
}

fn buildLargeDictionarySegmentForTest(alloc: Allocator, extra_terms: []const []const u8) ![]u8 {
    var hits = std.ArrayListUnmanaged(inverted.InvertedIndexBuilder.TermHit).empty;
    defer hits.deinit(alloc);
    var owned_terms = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (owned_terms.items) |term| alloc.free(term);
        owned_terms.deinit(alloc);
    }
    for (0..4_096) |i| {
        const term = try std.fmt.allocPrint(alloc, "catalog-{d:0>5}", .{i});
        owned_terms.append(alloc, term) catch |err| {
            alloc.free(term);
            return err;
        };
        try hits.append(alloc, .{ .term = term, .freq = 1, .norm = 10 });
    }
    for (extra_terms) |term| {
        try hits.append(alloc, .{ .term = term, .freq = 1, .norm = 10 });
    }
    return buildTestSegmentWithTerms(alloc, &.{.{ .terms = hits.items }});
}

test "dictionary expansion cancels during nonmatching scans and nested boolean evaluation" {
    const alloc = testing.allocator;
    const bytes = try buildLargeDictionarySegmentForTest(alloc, &.{"zz-target"});
    defer alloc.free(bytes);
    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const snapshot = writer.snapshot();
    const Cancel = struct {
        calls: usize = 0,
        fn check(ptr: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
            self.calls += 1;
            return self.calls >= 20;
        }
    };
    const filters = [_]Filter{
        .{ .wildcard = .{ .field = "body", .pattern = "*never-present" } },
        .{ .regexp = .{ .field = "body", .pattern = ".*never-present" } },
        .{ .prefix = .{ .field = "body", .prefix = "catalog" } },
        .{ .fuzzy = .{ .field = "body", .term = "catalog-00000", .max_edits = 2 } },
        .{ .term_range = .{ .field = "body", .min = "catalog" } },
    };
    for (filters) |filter| {
        var cancel = Cancel{};
        const control: ExecutionControl = .{ .cancellation = .{ .ptr = &cancel, .is_cancelled_fn = Cancel.check } };
        const clauses = [_]Filter{filter};
        const nested: Filter = .{ .bool_filter = .{ .must = &clauses, .should = &.{}, .must_not = &.{} } };
        try testing.expectError(error.Canceled, nested.withControl(control).execute(alloc, &snapshot.segments[0]));
        try testing.expect(cancel.calls <= 22);
    }
}

test "wildcard filter seeks by literal prefix in large term dictionary" {
    const alloc = testing.allocator;

    const seg_bytes = try buildLargeDictionarySegmentForTest(alloc, &.{ "zz-other", "zz-target", "zz-tarpit" });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);
    const seg = &writer.snapshot().segments[0];

    const filter = Filter{ .wildcard = .{ .field = "body", .pattern = "zz-ta*t" } };
    var stats: WildcardFilter.ExecutionStats = .{};
    var bm = try filter.wildcard.executeWithStats(alloc, seg, &stats);
    defer bm.deinit();
    try testing.expectEqual(@as(usize, 1), bm.cardinality());
    try testing.expect(bm.contains(0));
    try testing.expectEqual(@as(u64, 2), stats.matching_terms);
    try testing.expect(!stats.exact_lookup);
    // The literal prefix seeks past the thousands of catalog terms; only the
    // tail of one block plus the zz- range is decoded.
    try testing.expect(stats.dictionary_terms_decoded < 128);

    // A quoted operator still counts as literal prefix bytes.
    const escaped = Filter{ .wildcard = .{ .field = "body", .pattern = "zz\\-t*" } };
    var escaped_stats: WildcardFilter.ExecutionStats = .{};
    var escaped_bm = try escaped.wildcard.executeWithStats(alloc, seg, &escaped_stats);
    defer escaped_bm.deinit();
    try testing.expectEqual(@as(usize, 1), escaped_bm.cardinality());
    try testing.expectEqual(@as(u64, 2), escaped_stats.matching_terms);
    try testing.expect(escaped_stats.dictionary_terms_decoded < 128);
}

test "wildcard filter without operators uses one exact lookup" {
    const alloc = testing.allocator;

    const seg_bytes = try buildLargeDictionarySegmentForTest(alloc, &.{"zz-target"});
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);
    const seg = &writer.snapshot().segments[0];

    const filter = Filter{ .wildcard = .{ .field = "body", .pattern = "catalog-00042" } };
    var stats: WildcardFilter.ExecutionStats = .{};
    var bm = try filter.wildcard.executeWithStats(alloc, seg, &stats);
    defer bm.deinit();
    try testing.expectEqual(@as(usize, 1), bm.cardinality());
    try testing.expect(stats.exact_lookup);
    try testing.expectEqual(@as(u64, 1), stats.matching_terms);
    try testing.expectEqual(@as(u64, 0), stats.dictionary_terms_decoded);

    const missing = Filter{ .wildcard = .{ .field = "body", .pattern = "catalog-99999" } };
    var missing_stats: WildcardFilter.ExecutionStats = .{};
    var missing_bm = try missing.wildcard.executeWithStats(alloc, seg, &missing_stats);
    defer missing_bm.deinit();
    try testing.expectEqual(@as(usize, 0), missing_bm.cardinality());
    try testing.expect(missing_stats.exact_lookup);
    try testing.expectEqual(@as(u64, 0), missing_stats.matching_terms);
}

test "wildcard filter with leading operator still scans the whole dictionary" {
    const alloc = testing.allocator;

    const seg_bytes = try buildLargeDictionarySegmentForTest(alloc, &.{"zz-target"});
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);
    const seg = &writer.snapshot().segments[0];

    const filter = Filter{ .wildcard = .{ .field = "body", .pattern = "*-target" } };
    var stats: WildcardFilter.ExecutionStats = .{};
    var bm = try filter.wildcard.executeWithStats(alloc, seg, &stats);
    defer bm.deinit();
    try testing.expectEqual(@as(usize, 1), bm.cardinality());
    try testing.expectEqual(@as(u64, 1), stats.matching_terms);
    try testing.expectEqual(@as(u64, 4_097), stats.dictionary_terms_decoded);
}

test "fuzzy filter prunes dead dictionary prefixes without decoding them" {
    const alloc = testing.allocator;

    const seg_bytes = try buildLargeDictionarySegmentForTest(alloc, &.{ "schedule", "schedules", "scheduling" });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);
    const seg = &writer.snapshot().segments[0];

    const filter = Filter{ .fuzzy = .{ .field = "body", .term = "schdule", .max_edits = 1 } };
    var stats: FuzzyFilter.ExecutionStats = .{};
    var bm = try filter.fuzzy.executeWithStats(alloc, seg, &stats);
    defer bm.deinit();
    try testing.expectEqual(@as(usize, 1), bm.cardinality());
    try testing.expect(bm.contains(0));
    try testing.expectEqual(@as(u64, 1), stats.matching_terms);
    // Every catalog block shares a prefix that is already two edits away, so
    // the walk seeks past all of them instead of decoding 4,096 terms.
    try testing.expect(stats.blocks_pruned > 0);
    try testing.expect(stats.dictionary_terms_decoded < 64);
}

test "fuzzy filter pruning matches the unpruned reference on a mixed dictionary" {
    const alloc = testing.allocator;

    // Vocabulary chosen so several blocks share prefixes that die at
    // different depths, including one block that stays alive throughout.
    var hits = std.ArrayListUnmanaged(inverted.InvertedIndexBuilder.TermHit).empty;
    defer hits.deinit(alloc);
    var owned_terms = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (owned_terms.items) |term| alloc.free(term);
        owned_terms.deinit(alloc);
    }
    const stems = [_][]const u8{ "hell", "help", "hallo", "jello", "shell", "yellow", "he", "hello" };
    for (stems) |stem| {
        for (0..96) |i| {
            const term = try std.fmt.allocPrint(alloc, "{s}{d:0>3}", .{ stem, i });
            owned_terms.append(alloc, term) catch |err| {
                alloc.free(term);
                return err;
            };
            try hits.append(alloc, .{ .term = term, .freq = 1, .norm = 10 });
        }
        try hits.append(alloc, .{ .term = stem, .freq = 1, .norm = 10 });
    }
    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{.{ .terms = hits.items }});
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);
    const seg = &writer.snapshot().segments[0];
    const inv_reader = (try seg.reader.invertedIndex("body")).?;

    for ([_]u8{ 1, 2 }) |max_edits| {
        var expected: u64 = 0;
        var term_iter = try inv_reader.termIterator();
        defer term_iter.deinit();
        while (try term_iter.next()) |entry| {
            if (editDistance("hello", entry.term) <= max_edits) expected += 1;
        }

        const filter = Filter{ .fuzzy = .{ .field = "body", .term = "hello", .max_edits = max_edits } };
        var stats: FuzzyFilter.ExecutionStats = .{};
        var bm = try filter.fuzzy.executeWithStats(alloc, seg, &stats);
        defer bm.deinit();
        try testing.expectEqual(expected, stats.matching_terms);
        try testing.expect(expected > 0);
    }
}

test "regexp filter prunes dead dictionary prefixes without decoding them" {
    const alloc = testing.allocator;

    const seg_bytes = try buildLargeDictionarySegmentForTest(alloc, &.{ "schedule", "schedules", "scheduling", "zz-tail" });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);
    const seg = &writer.snapshot().segments[0];

    const filter = Filter{ .regexp = .{ .field = "body", .pattern = "sched[a-z]+s" } };
    var stats: RegexpFilter.ExecutionStats = .{};
    var bm = try filter.regexp.executeWithStats(alloc, seg, &stats);
    defer bm.deinit();
    try testing.expectEqual(@as(usize, 1), bm.cardinality());
    try testing.expect(bm.contains(0));
    try testing.expectEqual(@as(u64, 1), stats.matching_terms);
    try testing.expect(stats.blocks_pruned > 0);
    try testing.expect(stats.dictionary_terms_decoded < 64);
}

test "doc_id filter finds specific documents" {
    const alloc = testing.allocator;

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{.{ .term = "a", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "b", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "c", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // Docs are stored with IDs "0", "1", "2" (from buildTestSegmentWithTerms)
    const filter = Filter{ .doc_id = .{ .doc_ids = &.{ "0", "2" } } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0));
    try testing.expect(!bm.contains(1));
    try testing.expect(bm.contains(2));
}

test "doc_num filter matches snapshot global document numbers" {
    const alloc = testing.allocator;

    const seg_a = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{.{ .term = "a", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "b", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_a);
    const seg_b = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{.{ .term = "c", .freq = 1, .norm = 10 }} },
        .{ .terms = &.{.{ .term = "d", .freq = 1, .norm = 10 }} },
    });
    defer alloc.free(seg_b);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_a);
    try writer.addSegment(seg_b);

    const doc_ids = try writer.snapshot().executeFilter(alloc, .{ .doc_num = .{ .doc_nums = &.{ 1, 2 } } });
    defer alloc.free(doc_ids);

    try testing.expectEqual(@as(usize, 2), doc_ids.len);
    try testing.expectEqual(@as(u32, 1), doc_ids[0]);
    try testing.expectEqual(@as(u32, 2), doc_ids[1]);
}

test "bool_field filter matches true/false" {
    const alloc = testing.allocator;

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();

    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .bool_val, 128);
    defer dv_writer.deinit();
    try dv_writer.add(0, .{ .bool_val = true });
    try dv_writer.add(1, .{ .bool_val = false });
    try dv_writer.add(2, .{ .bool_val = true });

    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    const field_idx = try seg_writer.addField("active");
    try seg_writer.addSection(field_idx, .typed_doc_values, dv_data);

    try seg_writer.addStoredDoc("a", "{}");
    try seg_writer.addStoredDoc("b", "{}");
    try seg_writer.addStoredDoc("c", "{}");

    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // Filter for active=true
    const filter_true = Filter{ .bool_field = .{ .field = "active", .value = true } };
    var bm_true = try filter_true.execute(alloc, seg);
    defer bm_true.deinit();

    try testing.expect(bm_true.contains(0));
    try testing.expect(!bm_true.contains(1));
    try testing.expect(bm_true.contains(2));

    // Filter for active=false
    const filter_false = Filter{ .bool_field = .{ .field = "active", .value = false } };
    var bm_false = try filter_false.execute(alloc, seg);
    defer bm_false.deinit();

    try testing.expect(!bm_false.contains(0));
    try testing.expect(bm_false.contains(1));
    try testing.expect(!bm_false.contains(2));
}

test "wildcard match function" {
    // Basic patterns
    try testing.expect(wildcardMatch("foo*", "foobar"));
    try testing.expect(wildcardMatch("foo*", "foo"));
    try testing.expect(!wildcardMatch("foo*", "bar"));
    try testing.expect(wildcardMatch("*bar", "foobar"));
    try testing.expect(wildcardMatch("*bar", "bar"));
    try testing.expect(!wildcardMatch("*bar", "baz"));
    try testing.expect(wildcardMatch("f?o", "foo"));
    try testing.expect(wildcardMatch("f?o", "fao"));
    try testing.expect(!wildcardMatch("f?o", "fooo"));
    try testing.expect(wildcardMatch("*", "anything"));
    try testing.expect(wildcardMatch("*", ""));
    try testing.expect(wildcardMatch("a*b*c", "abc"));
    try testing.expect(wildcardMatch("a*b*c", "aXbYc"));
    try testing.expect(!wildcardMatch("a*b*c", "aXbY"));
}

test "ranges on one field in a disjunction share a scan" {
    const alloc = testing.allocator;
    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();

    const doc_count = 300;
    var group_writer = typed_dv.TypedDocValuesWriter.init(alloc, .numeric_val, 128);
    defer group_writer.deinit();
    var price_writer = typed_dv.TypedDocValuesWriter.init(alloc, .numeric_val, 128);
    defer price_writer.deinit();
    for (0..doc_count) |doc| {
        // Every seventh document has no group.
        if (doc % 7 != 0) try group_writer.add(@intCast(doc), .{ .numeric_val = switch (doc % 3) {
            0 => .{ .i64_val = @intCast(doc % 50) },
            1 => .{ .u64_val = doc % 50 },
            else => .{ .f64_val = @floatFromInt(doc % 50) },
        } });
        try price_writer.add(@intCast(doc), .{ .numeric_val = .{ .i64_val = @intCast(doc) } });
        var key: [8]u8 = undefined;
        try seg_writer.addStoredDoc(try std.fmt.bufPrint(&key, "{d}", .{doc}), "{}");
    }
    const group_data = try group_writer.build();
    defer alloc.free(group_data);
    const price_data = try price_writer.build();
    defer alloc.free(price_data);
    try seg_writer.addSection(try seg_writer.addField("group"), .typed_doc_values, group_data);
    try seg_writer.addSection(try seg_writer.addField("price"), .typed_doc_values, price_data);
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);
    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);
    const seg = &writer.snapshot().segments[0];

    const clauses = [_]Filter{
        .{ .range = .{ .field = "group", .min_val = 3, .max_val = 3, .inclusive_max = true } },
        .{ .range = .{ .field = "price", .min_val = 290 } },
        .{ .range = .{ .field = "group", .exact_bounds = .{ .min = .{ .i64_val = 10 }, .max = .{ .i64_val = 12 } }, .inclusive_min = false } },
        .match_none,
        // Overlaps the previous group range.
        .{ .range = .{ .field = "group", .min_val = 11, .max_val = 14 } },
        .{ .range = .{ .field = "missing", .min_val = 0 } },
    };
    const disjunction = Filter{ .bool_filter = .{ .must = &.{}, .should = &clauses, .must_not = &.{} } };

    var expected = roaring.RoaringBitmap.init(alloc);
    defer expected.deinit();
    for (0..doc_count) |doc| {
        const group = doc % 50;
        const in_group = doc % 7 != 0 and (group == 3 or (group >= 11 and group < 14));
        if (in_group or doc >= 290) try expected.add(@intCast(doc));
    }

    var scans: usize = 0;
    test_range_scans = &scans;
    defer test_range_scans = null;
    var actual = try disjunction.execute(alloc, seg);
    defer actual.deinit();
    try testing.expectEqual(@as(usize, 2), scans);
    try testing.expectEqual(expected.cardinality(), actual.cardinality());
    var it = expected.iterator();
    while (it.next()) |doc| try testing.expect(actual.contains(doc));

    var scope = roaring.RoaringBitmap.init(alloc);
    defer scope.deinit();
    for (0..doc_count) |doc| if (doc % 2 == 0) try scope.add(@intCast(doc));
    var scoped = try disjunction.executeWithinScope(alloc, seg, 0, &scope, .{});
    defer scoped.deinit();
    expected.andWith(&scope);
    try testing.expectEqual(expected.cardinality(), scoped.cardinality());
    it = expected.iterator();
    while (it.next()) |doc| try testing.expect(scoped.contains(doc));

    // Every matching range counts toward min_should_match.
    const overlapping = [_]Filter{
        .{ .range = .{ .field = "price", .min_val = 100 } },
        .{ .range = .{ .field = "price", .max_val = 200 } },
        .match_none,
    };
    var both = try (Filter{ .bool_filter = .{ .must = &.{}, .should = &overlapping, .must_not = &.{}, .min_should_match = 2 } }).execute(alloc, seg);
    defer both.deinit();
    try testing.expectEqual(@as(usize, 100), both.cardinality());
    try testing.expect(both.contains(100) and both.contains(199));

    const bad = [_]Filter{
        .{ .range = .{ .field = "missing", .min_val = 0 } },
        .{ .range = .{ .field = "missing", .min_val = 5, .require_numeric_column = true } },
    };
    const strict = Filter{ .bool_filter = .{ .must = &.{}, .should = &bad, .must_not = &.{} } };
    try testing.expectError(error.InvalidSegment, strict.execute(alloc, seg));
}

test "range sets agree with checking every range" {
    const Bounds = struct { ?i64, ?i64, bool, bool };
    const cases = [_]struct { bounds: []const Bounds, disjoint: bool }{
        .{ .bounds = &.{ .{ 7, 7, true, true }, .{ 1, 1, true, true }, .{ 4, 4, true, true } }, .disjoint = true },
        .{ .bounds = &.{ .{ 8, null, false, true }, .{ null, 2, true, false }, .{ 4, 6, false, true } }, .disjoint = true },
        // Inverted ranges match nothing.
        .{ .bounds = &.{ .{ 5, 3, true, true }, .{ 5, 6, true, true } }, .disjoint = true },
        .{ .bounds = &.{ .{ 3, 3, true, true }, .{ 3, 3, true, true } }, .disjoint = false },
        .{ .bounds = &.{ .{ 1, 5, true, false }, .{ 5, 7, false, true } }, .disjoint = false },
        .{ .bounds = &.{ .{ 2, 8, true, true }, .{ 4, 5, true, true } }, .disjoint = false },
        .{ .bounds = &.{ .{ null, 3, true, true }, .{ null, 5, true, true } }, .disjoint = false },
    };
    for (cases) |case| {
        var buffer: [3]RangeFilter = undefined;
        for (case.bounds, 0..) |b, i| buffer[i] = .{
            .field = "group",
            .exact_bounds = .{
                .min = if (b[0]) |min| .{ .i64_val = min } else null,
                .max = if (b[1]) |max| .{ .f64_val = @floatFromInt(max) } else null,
            },
            .inclusive_min = b[2],
            .inclusive_max = b[3],
        };
        const ranges = buffer[0..case.bounds.len];
        const set: RangeFilter.Set = .{ .ranges = ranges, .disjoint = RangeFilter.Set.sortDisjoint(ranges) };
        try testing.expectEqual(case.disjoint, set.disjoint);
        for (0..20) |half| {
            const value: typed_dv.NumericValue = .{ .f64_val = @as(f64, @floatFromInt(half)) / 2 };
            const linear: RangeFilter.Set = .{ .ranges = ranges };
            try testing.expectEqual(linear.matches(value), set.matches(value));
        }
    }
}

test "range filter inclusive_max includes boundary" {
    const alloc = testing.allocator;

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();

    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .f64_val, 128);
    defer dv_writer.deinit();
    try dv_writer.add(0, .{ .f64_val = 10.0 });
    try dv_writer.add(1, .{ .f64_val = 50.0 }); // boundary value

    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    const field_idx = try seg_writer.addField("price");
    try seg_writer.addSection(field_idx, .typed_doc_values, dv_data);
    try seg_writer.addStoredDoc("a", "{}");
    try seg_writer.addStoredDoc("b", "{}");

    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // Default: [0, 50) exclusive max — should NOT include 50
    const filter_excl = Filter{ .range = .{ .field = "price", .min_val = 0.0, .max_val = 50.0 } };
    var bm1 = try filter_excl.execute(alloc, seg);
    defer bm1.deinit();
    try testing.expect(bm1.contains(0));
    try testing.expect(!bm1.contains(1)); // 50 excluded

    // inclusive_max=true: [0, 50] — should include 50
    const filter_incl = Filter{ .range = .{ .field = "price", .min_val = 0.0, .max_val = 50.0, .inclusive_max = true } };
    var bm2 = try filter_incl.execute(alloc, seg);
    defer bm2.deinit();
    try testing.expect(bm2.contains(0));
    try testing.expect(bm2.contains(1)); // 50 included
}

test "range filter inclusive_min false excludes boundary" {
    const alloc = testing.allocator;

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();

    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .f64_val, 128);
    defer dv_writer.deinit();
    try dv_writer.add(0, .{ .f64_val = 10.0 }); // boundary value
    try dv_writer.add(1, .{ .f64_val = 20.0 });

    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    const field_idx = try seg_writer.addField("price");
    try seg_writer.addSection(field_idx, .typed_doc_values, dv_data);
    try seg_writer.addStoredDoc("a", "{}");
    try seg_writer.addStoredDoc("b", "{}");

    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // inclusive_min=false: (10, 100) — 10 excluded
    const filter = Filter{ .range = .{ .field = "price", .min_val = 10.0, .max_val = 100.0, .inclusive_min = false } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();
    try testing.expect(!bm.contains(0)); // 10 excluded
    try testing.expect(bm.contains(1)); // 20 included
}

test "multi phrase filter matches alternatives" {
    const alloc = testing.allocator;

    // Doc 0: "hello world" — hello@0, world@1
    // Doc 1: "hi earth" — hi@0, earth@1
    // Doc 2: "hello earth" — hello@0, earth@1
    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10, .positions = &.{0} },
            .{ .term = "world", .freq = 1, .norm = 10, .positions = &.{1} },
        } },
        .{ .terms = &.{
            .{ .term = "hi", .freq = 1, .norm = 10, .positions = &.{0} },
            .{ .term = "earth", .freq = 1, .norm = 10, .positions = &.{1} },
        } },
        .{ .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10, .positions = &.{0} },
            .{ .term = "earth", .freq = 1, .norm = 10, .positions = &.{1} },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // Multi-phrase: [["hello","hi"], ["world","earth"]] — should match all 3
    const filter = Filter{ .multi_phrase = .{
        .field = "body",
        .term_alternatives = &.{
            &.{ "hello", "hi" },
            &.{ "world", "earth" },
        },
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0)); // hello world
    try testing.expect(bm.contains(1)); // hi earth
    try testing.expect(bm.contains(2)); // hello earth
}

test "phrase filter supports fuzzy alternatives" {
    const alloc = testing.allocator;

    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{
            .{ .term = "alpha", .freq = 1, .norm = 10, .positions = &.{0} },
            .{ .term = "beta", .freq = 1, .norm = 10, .positions = &.{1} },
        } },
        .{ .terms = &.{
            .{ .term = "alphi", .freq = 1, .norm = 10, .positions = &.{0} },
            .{ .term = "beta", .freq = 1, .norm = 10, .positions = &.{1} },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    const filter = Filter{ .phrase = .{
        .field = "body",
        .terms = &.{ "alpha", "beta" },
        .max_edits = 1,
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0));
    try testing.expect(bm.contains(1));
}

test "multi phrase filter rejects non-matching position" {
    const alloc = testing.allocator;

    // Doc 0: "hello foo" — hello@0, foo@1 (no world/earth at position 1)
    const seg_bytes = try buildTestSegmentWithTerms(alloc, &.{
        .{ .terms = &.{
            .{ .term = "hello", .freq = 1, .norm = 10, .positions = &.{0} },
            .{ .term = "foo", .freq = 1, .norm = 10, .positions = &.{1} },
        } },
    });
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    const filter = Filter{ .multi_phrase = .{
        .field = "body",
        .term_alternatives = &.{
            &.{ "hello", "hi" },
            &.{ "world", "earth" },
        },
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(!bm.contains(0)); // no world/earth at pos 1
}

test "date range filter on u64 timestamps" {
    const alloc = testing.allocator;

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();

    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .u64_val, 128);
    defer dv_writer.deinit();
    try dv_writer.add(0, .{ .u64_val = 1_000_000_000 }); // 1s
    try dv_writer.add(1, .{ .u64_val = 5_000_000_000 }); // 5s
    try dv_writer.add(2, .{ .u64_val = 10_000_000_000 }); // 10s

    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    const field_idx = try seg_writer.addField("timestamp");
    try seg_writer.addSection(field_idx, .typed_doc_values, dv_data);
    try seg_writer.addStoredDoc("a", "{}");
    try seg_writer.addStoredDoc("b", "{}");
    try seg_writer.addStoredDoc("c", "{}");

    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // [3s, 8s) — should match doc 1 (5s)
    const filter = Filter{ .date_range = .{
        .field = "timestamp",
        .start_ns = 3_000_000_000,
        .end_ns = 8_000_000_000,
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(!bm.contains(0)); // 1s < 3s
    try testing.expect(bm.contains(1)); // 5s in [3s, 8s)
    try testing.expect(!bm.contains(2)); // 10s >= 8s
}

test "term range filter [b, d)" {
    const alloc = testing.allocator;
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "apple", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "banana", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(2, &.{.{ .term = "cherry", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(3, &.{.{ .term = "date", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(4, &.{.{ .term = "elderberry", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("fruit");
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);
    for (0..5) |_| try seg_writer.addStoredDoc("d", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // [banana, date) → matches banana(1), cherry(2)
    const filter = Filter{ .term_range = .{
        .field = "fruit",
        .min = "banana",
        .max = "date",
        .inclusive_min = true,
        .inclusive_max = false,
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(!bm.contains(0)); // apple
    try testing.expect(bm.contains(1)); // banana
    try testing.expect(bm.contains(2)); // cherry
    try testing.expect(!bm.contains(3)); // date (exclusive)
    try testing.expect(!bm.contains(4)); // elderberry
}

test "term range filter inclusive max [b, d]" {
    const alloc = testing.allocator;
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "banana", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "cherry", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(2, &.{.{ .term = "date", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(3, &.{.{ .term = "date\x00suffix", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("fruit");
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);
    for (0..4) |_| try seg_writer.addStoredDoc("d", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // [banana, date] inclusive_max → matches all three
    const filter = Filter{ .term_range = .{
        .field = "fruit",
        .min = "banana",
        .max = "date",
        .inclusive_min = true,
        .inclusive_max = true,
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0)); // banana
    try testing.expect(bm.contains(1)); // cherry
    try testing.expect(bm.contains(2)); // date (inclusive)
    try testing.expect(!bm.contains(3)); // lexicographically greater prefixed term
}

test "term range inclusive upper bound is exact and unbounded in length" {
    const alloc = testing.allocator;
    const max = try alloc.alloc(u8, 4096);
    defer alloc.free(max);
    @memset(max, 'x');

    const end = try inclusiveTermUpperBoundAlloc(alloc, max);
    defer alloc.free(end);
    try testing.expectEqual(max.len + 1, end.len);
    try testing.expectEqualSlices(u8, max, end[0..max.len]);
    try testing.expectEqual(@as(u8, 0), end[max.len]);
}

test "term range filter unbounded lower" {
    const alloc = testing.allocator;
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "apple", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "banana", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(2, &.{.{ .term = "cherry", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("fruit");
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);
    for (0..3) |_| try seg_writer.addStoredDoc("d", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // [null, cherry) → matches apple, banana
    const filter = Filter{ .term_range = .{
        .field = "fruit",
        .min = null,
        .max = "cherry",
        .inclusive_max = false,
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0)); // apple
    try testing.expect(bm.contains(1)); // banana
    try testing.expect(!bm.contains(2)); // cherry (exclusive)
}

test "IP range filter /24 subnet" {
    const alloc = testing.allocator;
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "192.168.1.1", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "192.168.1.100", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(2, &.{.{ .term = "192.168.2.1", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(3, &.{.{ .term = "10.0.0.1", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("ip");
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);
    for (0..4) |_| try seg_writer.addStoredDoc("d", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    const filter = Filter{ .ip_range = .{ .field = "ip", .cidr = "192.168.1.0/24" } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0)); // 192.168.1.1
    try testing.expect(bm.contains(1)); // 192.168.1.100
    try testing.expect(!bm.contains(2)); // 192.168.2.1
    try testing.expect(!bm.contains(3)); // 10.0.0.1
}

test "IP range filter /32 single host" {
    const alloc = testing.allocator;
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "10.0.0.1", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "10.0.0.2", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("ip");
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);
    for (0..2) |_| try seg_writer.addStoredDoc("d", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    const filter = Filter{ .ip_range = .{ .field = "ip", .cidr = "10.0.0.1/32" } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0)); // exact match
    try testing.expect(!bm.contains(1)); // different host
}

test "IP range filter does not scan stored JSON when native terms are absent" {
    const alloc = testing.allocator;

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    _ = try seg_writer.addField("ip");
    try seg_writer.addStoredDoc("doc:1", "{\"ip\":\"10.0.0.1\"}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    const filter = Filter{ .ip_range = .{ .field = "ip", .cidr = "10.0.0.1/32" } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.isEmpty());
}

test "geo shape filter point in polygon" {
    const alloc = testing.allocator;

    // Build geo_point doc values
    var dv_writer = typed_dv.TypedDocValuesWriter.init(alloc, .geo_point, 128);
    defer dv_writer.deinit();
    try dv_writer.add(0, .{ .geo_point = .{ .lat = 5.0, .lon = 5.0 } }); // inside
    try dv_writer.add(1, .{ .geo_point = .{ .lat = 15.0, .lon = 5.0 } }); // outside
    try dv_writer.add(2, .{ .geo_point = .{ .lat = 3.0, .lon = 3.0 } }); // inside
    const dv_data = try dv_writer.build();
    defer alloc.free(dv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("location");
    try seg_writer.addSection(field_idx, .typed_doc_values, dv_data);
    for (0..3) |_| try seg_writer.addStoredDoc("d", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // Rectangle polygon: (0,0)-(0,10)-(10,10)-(10,0)-(0,0)
    const filter = Filter{ .geo_shape = .{
        .field = "location",
        .polygons = &.{&.{
            .{ .lat = 0, .lon = 0 },
            .{ .lat = 0, .lon = 10 },
            .{ .lat = 10, .lon = 10 },
            .{ .lat = 10, .lon = 0 },
            .{ .lat = 0, .lon = 0 },
        }},
    } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0)); // (5,5) inside
    try testing.expect(!bm.contains(1)); // (15,5) outside
    try testing.expect(bm.contains(2)); // (3,3) inside

    const contains_filter = Filter{ .geo_shape = .{
        .field = "location",
        .relation = .contains,
        .polygons = filter.geo_shape.polygons,
    } };
    var contains = try contains_filter.execute(alloc, seg);
    defer contains.deinit();
    try testing.expect(contains.isEmpty());
}

test "external lake metadata navigation term filter keeps synonym membership complete under pressure" {
    const alloc = testing.allocator;

    // Build inverted index: doc0 has "fast", doc1 has "quick"
    var inv_builder = inverted.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    try inv_builder.addDocument(0, &.{.{ .term = "fast", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(1, &.{.{ .term = "quick", .freq = 1, .norm = 10 }});
    try inv_builder.addDocument(2, &.{.{ .term = "slow", .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    // Build synonym section: "fast" and "quick" are synonyms
    var syn_writer = synonyms_mod.SynonymWriter.init(alloc);
    defer syn_writer.deinit();
    try syn_writer.addGroup(&.{ "fast", "quick" }, &.{ 0, 1 });
    const syn_data = try syn_writer.build();
    defer alloc.free(syn_data);

    // Build segment with both sections
    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("text");
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);
    try seg_writer.addSection(field_idx, .synonym, syn_data);
    for (0..3) |_| try seg_writer.addStoredDoc("d", "{}");
    const seg_bytes = try seg_writer.build();
    defer alloc.free(seg_bytes);

    var writer = try index_mod.IndexWriter.init(alloc);
    defer writer.deinit();
    try writer.addSegment(seg_bytes);

    const snap = writer.snapshot();
    const seg = &snap.segments[0];

    // Search for "fast" — should also match "quick" via synonym expansion
    const filter = Filter{ .term = .{ .field = "text", .term = "fast" } };
    var bm = try filter.execute(alloc, seg);
    defer bm.deinit();

    try testing.expect(bm.contains(0)); // "fast" — direct match
    try testing.expect(bm.contains(1)); // "quick" — synonym expansion
    try testing.expect(!bm.contains(2)); // "slow" — not a synonym
    const Checked = struct {
        fn run(a: Allocator, segment: *const index_mod.SegmentEntry) !void {
            var matches = try (Filter{ .term = .{ .field = "text", .term = "fast" } }).execute(a, segment);
            defer matches.deinit();
            try testing.expectEqual(@as(usize, 2), matches.cardinality());
            try testing.expect(matches.contains(0) and matches.contains(1));
        }
    };
    try testing.checkAllAllocationFailures(alloc, Checked.run, .{seg});
}

test "external lake metadata navigation pattern leaves reuse immutable membership and honor controls" {
    const a = testing.allocator;
    const bytes = try buildTestSegmentWithTerms(a, &.{
        .{ .terms = &.{ .{ .term = "alpine", .freq = 1, .norm = 2 }, .{ .term = "common", .freq = 1, .norm = 2 } } },
        .{ .terms = &.{.{ .term = "beta", .freq = 1, .norm = 1 }} },
    });
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const segment = &writer.snapshot().segments[0];
    var memo = PatternMembership.init(a, 1024 * 1024);
    defer memo.deinit();
    const leaves = [_]Filter{
        .{ .prefix = .{ .field = "body", .prefix = "alp" } },
        .{ .wildcard = .{ .field = "body", .pattern = "alp*" } },
        .{ .regexp = .{ .field = "body", .pattern = "alp.*" } },
        .{ .fuzzy = .{ .field = "body", .term = "alpine" } },
    };
    for (leaves) |leaf| {
        const filter = leaf.withControl(.{ .pattern_cache = &memo });
        var first = try filter.execute(a, segment);
        defer first.deinit();
        try first.remove(0);
        var second = try filter.execute(a, segment);
        defer second.deinit();
        try testing.expectEqual(@as(usize, 1), second.cardinality());
        try testing.expect(second.contains(0));
        try testing.expectError(error.Timeout, leaf.withControl(.{ .pattern_cache = &memo, .deadline_ns = 0 }).execute(a, segment));
    }
    try testing.expectEqual(@as(usize, 4), memo.builds);
    try testing.expectEqual(@as(usize, 4), memo.hits);
    const pin = (try memo.pin(leaves[0], segment, .{})).?;
    const immutable = pin.bitmap();
    try testing.expect(immutable.contains(0));
    while (memo.evict()) {}
    try testing.expect(pin.bitmap() == immutable and immutable.contains(0));
    try testing.expect(!memo.evict());
    pin.release();
    try testing.expect(memo.evict());
    try testing.expectError(error.Timeout, memo.pin(leaves[0], segment, .{ .deadline_ns = 0 }));
    var pressure = PatternMembership.init(a, 1);
    defer pressure.deinit();
    for (0..2) |_| {
        var result = try leaves[0].withControl(.{ .pattern_cache = &pressure }).execute(a, segment);
        defer result.deinit();
        try testing.expect(result.contains(0));
    }
    try testing.expectEqual(@as(usize, 2), pressure.builds);
    try testing.expectEqual(@as(usize, 0), pressure.budget.live);
    const Failure = struct {
        fn run(alloc: Allocator, seg: *const index_mod.SegmentEntry, leaf: Filter) !void {
            var local = PatternMembership.init(alloc, 1024 * 1024);
            defer local.deinit();
            for (0..2) |_| {
                var matches = try leaf.withControl(.{ .pattern_cache = &local }).execute(alloc, seg);
                defer matches.deinit();
                try testing.expect(matches.contains(0));
            }
        }
    };
    try testing.checkAllAllocationFailures(a, Failure.run, .{ segment, leaves[0] });
}

test "external lake metadata navigation compiled programs share immutable plans across segments" {
    const a = std.testing.allocator;
    const data = try buildTestSegmentWithTerms(a, &.{
        .{ .terms = &.{.{ .term = "alpine", .freq = 1, .norm = 1 }} },
        .{ .terms = &.{.{ .term = "beta", .freq = 1, .norm = 1 }} },
    });
    defer a.free(data);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    for (0..4) |_| try writer.addSegment(data);
    var programs = PatternPrograms.init(a, 1024 * 1024);
    defer programs.deinit();
    const leaves = [_]Filter{
        .{ .regexp = .{ .field = "body", .pattern = "alp.*" } },
        .{ .wildcard = .{ .field = "body", .pattern = "al\\p*" } },
        .{ .fuzzy = .{ .field = "body", .term = "alpina", .max_edits = 1 } },
    };
    const Worker = struct {
        fn run(alloc: Allocator, leaf: Filter, segment: *const index_mod.SegmentEntry) anyerror!void {
            var matches = try leaf.execute(alloc, segment);
            defer matches.deinit();
            try testing.expect(matches.contains(0));
            try testing.expect(!matches.contains(1));
        }
    };
    for (leaves) |leaf| {
        const controlled = leaf.withControl(.{ .pattern_programs = &programs });
        var futures: [4]std.Io.Future(anyerror!void) = undefined;
        for (&futures, 0..) |*future, index| future.* = std.Io.async(std.testing.io, Worker.run, .{ a, controlled, &writer.snapshot().segments[index] });
        var failure: ?anyerror = null;
        for (&futures) |*future| future.await(std.testing.io) catch |err| {
            failure = failure orelse err;
        };
        if (failure) |err| return err;
        try testing.expectError(error.Timeout, leaf.withControl(.{ .pattern_programs = &programs, .deadline_ns = 0 }).execute(a, &writer.snapshot().segments[0]));
    }
    try testing.expectEqual(@as(usize, 3), programs.builds);
    try testing.expectEqual(@as(usize, 9), programs.hits);
    const built = programs.execution_builds;
    for (leaves) |leaf| for (writer.snapshot().segments) |*segment| try Worker.run(a, leaf.withControl(.{ .pattern_programs = &programs }), segment);
    try testing.expectEqual(built, programs.execution_builds);
    try testing.expect(programs.execution_hits >= 8);
    const entry = (try programs.get(.regexp, "alp.*", .{})).?;
    var leases: [4]?PatternPrograms.ExecutionLease = @splat(null);
    defer for (leases) |lease| if (lease) |held| held.release();
    for (&leases) |*lease| lease.* = (try programs.checkout(entry, .{})).?;
    try testing.expect((try programs.checkout(entry, .{})) == null);
    try Worker.run(a, leaves[0].withControl(.{ .pattern_programs = &programs }), &writer.snapshot().segments[0]);
    for (&leases) |*lease| {
        lease.*.?.release();
        lease.* = null;
    }
    for ([_]bool{ false, true }) |fuzzy| {
        var bounded = PatternPrograms.init(a, 1024 * 1024);
        defer bounded.deinit();
        const plan = (try bounded.getDistance(if (fuzzy) .fuzzy else .regexp, if (fuzzy) "alpina" else "alp.*", if (fuzzy) 1 else 0, .{})).?;
        const lease = (try bounded.checkout(plan, .{})).?;
        lease.execution.budget.limit = 0;
        lease.release();
        try Worker.run(a, leaves[if (fuzzy) 2 else 0].withControl(.{ .pattern_programs = &bounded }), &writer.snapshot().segments[0]);
        try testing.expect(plan.executions[0] == null);
    }
    for ([_]bool{ false, true }) |fuzzy| {
        var pressure = PatternPrograms.init(a, 1024 * 1024);
        defer pressure.deinit();
        const plan = (try pressure.getDistance(if (fuzzy) .fuzzy else .regexp, if (fuzzy) "alpina" else "alp.*", if (fuzzy) 1 else 0, .{})).?;
        const lease = (try pressure.checkout(plan, .{})).?;
        const initial_live = pressure.budget.live;
        pressure.budget.limit = initial_live;
        lease.release();
        try Worker.run(a, leaves[if (fuzzy) 2 else 0].withControl(.{ .pattern_programs = &pressure }), &writer.snapshot().segments[0]);
        try testing.expect(pressure.budget.isExhausted());
        try testing.expect(plan.executions[0] == null);
        try testing.expect(pressure.budget.live < initial_live);
        // Restoring headroom builds a healthy execution, then reuses it.
        pressure.budget.limit = 1024 * 1024;
        try Worker.run(a, leaves[if (fuzzy) 2 else 0].withControl(.{ .pattern_programs = &pressure }), &writer.snapshot().segments[0]);
        const builds = pressure.execution_builds;
        try Worker.run(a, leaves[if (fuzzy) 2 else 0].withControl(.{ .pattern_programs = &pressure }), &writer.snapshot().segments[1]);
        try testing.expectEqual(builds, pressure.execution_builds);
        try testing.expect(pressure.execution_hits > 0);
    }
    // Optional cache admission never makes a valid pattern disappear.
    var tiny = PatternPrograms.init(a, 0);
    defer tiny.deinit();
    try Worker.run(a, leaves[0].withControl(.{ .pattern_programs = &tiny }), &writer.snapshot().segments[0]);
    const Failure = struct {
        fn run(alloc: Allocator, segment: *const index_mod.SegmentEntry) !void {
            var cache = PatternPrograms.init(alloc, 1024 * 1024);
            defer cache.deinit();
            var matches = try (Filter{ .regexp = .{ .field = "body", .pattern = "alp.*", .control = .{ .pattern_programs = &cache } } }).execute(alloc, segment);
            defer matches.deinit();
            try testing.expect(matches.contains(0));
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Failure.run, .{&writer.snapshot().segments[0]});
}

test "logical value borrowed counts allocate nothing and respect deletions and errors" {
    const a = testing.allocator;
    const bytes = try buildTestSegmentWithTerms(a, &.{ .{ .terms = &.{} }, .{ .terms = &.{} }, .{ .terms = &.{} } });
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const State = struct {
        bitmap: roaring.RoaringBitmap,
        releases: usize = 0,
        cancel: bool = false,
        fn borrow(raw: *anyopaque, _: u32, _: u32) anyerror!?roaring.BorrowedBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.cancel) return error.Canceled;
            return .{ .bitmap = &self.bitmap, .context = .{ self, self }, .release = release };
        }
        fn release(context: [2]*anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(context[0]));
            self.releases += 1;
        }
        fn produce(_: *anyopaque, _: Allocator, _: u32, _: u32, _: ?*const roaring.RoaringBitmap) anyerror!roaring.RoaringBitmap {
            return error.UnexpectedMaterialization;
        }
    };
    var state: State = .{ .bitmap = roaring.RoaringBitmap.init(a) };
    defer state.bitmap.deinit();
    try state.bitmap.addRange(0, 3);
    var empty: [0]u8 = .{};
    var no_alloc = std.heap.FixedBufferAllocator.init(&empty);
    const filter: Filter = .{ .doc_num = .{ .doc_nums = &.{}, .producer = .{ .ptr = &state, .produce = State.produce, .borrow = State.borrow } } };
    try testing.expectEqual(@as(usize, 3), try countFilter(no_alloc.allocator(), writer.snapshot(), filter));
    try testing.expect(try writer.deleteById("1"));
    try testing.expectEqual(@as(usize, 2), try countFilter(no_alloc.allocator(), writer.snapshot(), filter));
    try testing.expectEqual(@as(usize, 2), state.releases);
    state.cancel = true;
    try testing.expectError(error.Canceled, countFilter(no_alloc.allocator(), writer.snapshot(), filter));
    try testing.expectEqual(@as(usize, 2), state.releases);
}

test "logical value borrowed boolean words agree with owned execution without allocations" {
    const a = testing.allocator;
    var docs: [127]TestTermDocument = @splat(.{ .terms = &.{} });
    const bytes = try buildTestSegmentWithTerms(a, &docs);
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const State = struct {
        bitmap: roaring.RoaringBitmap,
        releases: usize = 0,
        missing: bool = false,
        fn borrow(raw: *anyopaque, _: u32, _: u32) anyerror!?roaring.BorrowedBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.missing) return null;
            return .{ .bitmap = &self.bitmap, .context = .{ self, self }, .release = release };
        }
        fn release(context: [2]*anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(context[0]));
            self.releases += 1;
        }
        fn produce(raw: *anyopaque, alloc: Allocator, _: u32, _: u32, _: ?*const roaring.RoaringBitmap) anyerror!roaring.RoaringBitmap {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.bitmap.cloneExact(alloc);
        }
        fn filter(self: *@This()) Filter {
            return .{ .doc_num = .{ .doc_nums = &.{}, .producer = .{ .ptr = self, .produce = produce, .borrow = borrow } } };
        }
    };
    var states: [3]State = undefined;
    for (&states) |*state| state.* = .{ .bitmap = roaring.RoaringBitmap.init(a) };
    defer for (&states) |*state| state.bitmap.deinit();
    for (0..docs.len) |i| {
        if (i % 2 == 0) try states[0].bitmap.add(@intCast(i));
        if (i % 3 == 0) try states[1].bitmap.add(@intCast(i));
        if (i % 5 == 0) try states[2].bitmap.add(@intCast(i));
    }
    try testing.expect(try writer.deleteById("6"));
    const leaves = [_]Filter{ states[0].filter(), states[1].filter(), states[2].filter() };
    var empty: [0]u8 = .{};
    var no_alloc = std.heap.FixedBufferAllocator.init(&empty);
    for (0..5) |minimum| {
        for ([_]bool{ false, true }) |with_must| {
            const inner: Filter = .{ .bool_filter = .{ .must = if (with_must) leaves[0..1] else &.{}, .should = &leaves, .must_not = leaves[2..], .min_should_match = @intCast(minimum) } };
            const filter: Filter = .{ .bool_filter = .{ .must = &.{.match_all}, .should = &.{inner}, .must_not = &.{}, .min_should_match = 1 } };
            var owned = try filter.executeWithOffset(a, &writer.snapshot().segments[0], 0);
            defer owned.deinit();
            if (writer.snapshot().segments[0].shared.deleted) |*deleted| owned.andNotWith(deleted);
            try testing.expectEqual(owned.cardinality(), try countFilter(no_alloc.allocator(), writer.snapshot(), filter));
        }
    }
    // A miss releases every already acquired pin and uses the owned executor.
    states[1].missing = true;
    const before = states[0].releases;
    const filter: Filter = .{ .bool_filter = .{ .must = leaves[0..2], .should = &.{}, .must_not = &.{} } };
    try testing.expectEqual(@as(usize, 21), try countFilter(a, writer.snapshot(), filter));
    try testing.expectEqual(before + 1, states[0].releases);
}

test "logical value borrowed boolean dense threshold and sparse high words" {
    const a = testing.allocator;
    var first = roaring.RoaringBitmap.init(a);
    defer first.deinit();
    var second = roaring.RoaringBitmap.init(a);
    defer second.deinit();
    var deleted = roaring.RoaringBitmap.init(a);
    defer deleted.deinit();
    try first.addRange(1000, 90000);
    try second.addRange(40000, 130000);
    try deleted.addRange(50000, 55000);
    try first.add(0xffff_fffe);
    const Release = struct {
        fn call(_: [2]*anyopaque) void {}
    };
    var program: BorrowedCount = .{};
    program.pin_count = 2;
    program.pins[0] = .{ .bitmap = &first, .context = .{ &first, &first }, .release = Release.call };
    program.pins[1] = .{ .bitmap = &second, .context = .{ &second, &second }, .release = Release.call };
    defer program.deinit();
    try program.append(.{ .input = 0 });
    try program.append(.{ .input = 1 });
    try program.append(.{ .threshold = .{ .count = 2, .required = 2 } });
    try testing.expectEqual(@as(usize, 45000), try program.cardinality(140003, &deleted));
    program.ops[2] = .{ .threshold = .{ .count = 2, .required = 1 } };
    try testing.expectEqual(@as(usize, 124000), try program.cardinality(140003, &deleted));
    try testing.expectEqual(@as(usize, 129001), try program.cardinality(std.math.maxInt(u32), null));
    try first.remove(0xffff_fffe);
    program.ops[2] = .intersect;
    try testing.expectEqual(@as(usize, 45000), try program.cardinality(140003, &deleted));
    program.ops[2] = .subtract;
    try testing.expectEqual(@as(usize, 39000), try program.cardinality(140003, &deleted));
    program.ops[2] = .{ .threshold = .{ .count = 2, .required = 1 } };
    try testing.expectEqual(@as(usize, 124000), try program.cardinality(140003, &deleted));
}

test "logical value borrowed sparse conjunction skips absent universe words" {
    var bitmap = roaring.RoaringBitmap.init(testing.allocator);
    defer bitmap.deinit();
    try bitmap.add(3);
    const Release = struct {
        fn call(_: [2]*anyopaque) void {}
    };
    var steps: usize = 0;
    var program: BorrowedCount = .{ .word_steps = &steps };
    program.pin_count = 1;
    program.pins[0] = .{ .bitmap = &bitmap, .context = .{ &bitmap, &bitmap }, .release = Release.call };
    defer program.deinit();
    try program.append(.all);
    try program.append(.{ .input = 0 });
    try program.append(.intersect);
    try testing.expectEqual(@as(usize, 1), try program.cardinality(std.math.maxInt(u32), null));
    try testing.expectEqual(@as(usize, 0), steps);
    program.ops[2] = .subtract;
    steps = 0;
    try testing.expectEqual(@as(usize, 126), try program.cardinality(127, null));
    try testing.expectEqual(@as(usize, 0), steps);
    steps = 0;
    const started = @import("antfly_platform").time.monotonicNs();
    try testing.expectEqual(@as(usize, std.math.maxInt(u32) - 1), try program.cardinality(std.math.maxInt(u32), null));
    std.debug.print("SPARSE_COMPLEMENT words={d} elapsed_ns={d}\n", .{ steps, @import("antfly_platform").time.monotonicNs() - started });
    try testing.expectEqual(@as(usize, 0), steps);
}

test "logical value borrowed sparse complement counts exceptions and clips deleted ranges" {
    var left = roaring.RoaringBitmap.init(testing.allocator);
    defer left.deinit();
    var right = roaring.RoaringBitmap.init(testing.allocator);
    defer right.deinit();
    var deleted = roaring.RoaringBitmap.init(testing.allocator);
    defer deleted.deinit();
    for ([_]u32{ 3, 65 }) |id| try left.add(id);
    for ([_]u32{ 3, 128 }) |id| try right.add(id);
    for ([_]u32{ 7, 126, 127, std.math.maxInt(u32) }) |id| try deleted.add(id);
    const Release = struct {
        fn call(_: [2]*anyopaque) void {}
    };
    var steps: usize = 0;
    var program: BorrowedCount = .{ .word_steps = &steps };
    program.pin_count = 2;
    program.pins[0] = .{ .bitmap = &left, .context = .{ &left, &left }, .release = Release.call };
    program.pins[1] = .{ .bitmap = &right, .context = .{ &right, &right }, .release = Release.call };
    defer program.deinit();
    try program.append(.all);
    try program.append(.{ .input = 0 });
    try program.append(.{ .input = 1 });
    try program.append(.intersect);
    try program.append(.subtract);
    // NOT(left AND right): absent words match by default; only the
    // intersection at document 3 differs, even across the full u32 domain.
    const started = @import("antfly_platform").time.monotonicNs();
    try testing.expectEqual(@as(usize, std.math.maxInt(u32) - 4), try program.cardinality(std.math.maxInt(u32), &deleted));
    std.debug.print("SPARSE_BOOLEAN_COMPLEMENT words={d} elapsed_ns={d}\n", .{ steps, @import("antfly_platform").time.monotonicNs() - started });
    try testing.expectEqual(@as(usize, 3), steps);
    steps = 0;
    try testing.expectEqual(@as(usize, 124), try program.cardinality(127, &deleted));
    try testing.expectEqual(@as(usize, 2), steps);
    try deleted.add(3);
    try testing.expectEqual(@as(usize, 124), try program.cardinality(127, &deleted));
    // Exercise the one-input cached-cardinality fast path with deletions,
    // including deletion IDs outside the current segment's document domain.
    program.pins[1].deinit();
    program.pin_count = 1;
    program.op_count = 3;
    program.ops[2] = .subtract;
    program.pins[0].cached_cardinality = 2;
    steps = 0;
    try testing.expectEqual(@as(usize, 123), try program.cardinality(127, &deleted));
    try testing.expectEqual(@as(usize, 0), steps);
}

test "producer top k finite Boolean ceilings preserve segment offsets and minimum should match" {
    const finite: Filter = .{ .doc_num = .{ .doc_nums = &.{ 1, 100, 103, 103, 200 } } };
    const required = (try PredicateProbePlan.compile(.{ .bool_filter = .{ .must = &.{ finite, .{ .term = .{ .field = "body", .term = "star" } } }, .should = &.{}, .must_not = &.{finite} } })).?;
    try testing.expectEqual(@as(usize, 3), try required.candidateUpperBound(100, 10));
    try testing.expectEqual(@as(usize, 0), try required.candidateUpperBound(110, 10));
    // Two match-all children and minimum=2 still permit the entire segment.
    // Capping their sum to count before division would incorrectly halve it.
    const both = (try PredicateProbePlan.compile(.{ .bool_filter = .{ .must = &.{}, .should = &.{ .match_all, .match_all }, .must_not = &.{}, .min_should_match = 2 } })).?;
    try testing.expectEqual(@as(usize, 10), try both.candidateUpperBound(100, 10));
    const either = (try PredicateProbePlan.compile(.{ .bool_filter = .{ .must = &.{}, .should = &.{ finite, finite }, .must_not = &.{}, .min_should_match = 2 } })).?;
    try testing.expectEqual(@as(usize, 3), try either.candidateUpperBound(100, 10));
    var bitmap = roaring.RoaringBitmap.init(testing.allocator);
    defer bitmap.deinit();
    for ([_]u32{ 99, 100, 109, 110 }) |doc| try bitmap.add(doc);
    const mapped = (try PredicateProbePlan.compile(.{ .doc_num = .{ .doc_nums = &.{}, .bitmap = &bitmap } })).?;
    try testing.expectEqual(@as(usize, 2), try mapped.candidateUpperBound(100, 10));
}

test "producer top k probes exact metadata without materializing a segment" {
    const a = testing.allocator;
    const bytes = try buildTestSegmentWithTerms(a, &@as([127]TestTermDocument, @splat(.{ .terms = &.{.{ .term = "star", .freq = 1, .norm = 10 }} })));
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    try writer.addSegment(bytes);
    const State = struct {
        points: usize = 0,
        fn produce(_: *anyopaque, _: Allocator, _: u32, _: u32, _: ?*const roaring.RoaringBitmap) anyerror!roaring.RoaringBitmap {
            return error.TestUnexpectedResult;
        }
        fn contains(raw: *anyopaque, _: Allocator, doc: u32) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.points += 1;
            return doc % 3 == 0;
        }
    };
    var state: State = .{};
    const leaves = [_]Filter{ .{ .term = .{ .field = "body", .term = "star" } }, .{ .doc_num = .{ .doc_nums = &.{}, .producer = .{ .ptr = &state, .produce = State.produce, .contains = State.contains } } } };
    const plan = (try PredicateProbePlan.compile(.{ .bool_filter = .{ .must = &leaves, .should = &.{}, .must_not = &.{} } })).?;
    const probe = (try ExactPredicateProbe.create(a, &plan, writer.snapshot(), 0, 0)).?;
    defer probe.destroy();
    for ([_]u32{ 126, 0, 7, 6, 9 }) |doc| try testing.expectEqual(doc % 3 == 0, try probe.contains(doc));
    try testing.expectEqual(@as(usize, 5), state.points);
    // The caller already owns every segment base. Offset membership must use
    // that base without reopening/walking earlier snapshot segments.
    const shifted = (try ExactPredicateProbe.create(a, &plan, writer.snapshot(), 1, 127)).?;
    defer shifted.destroy();
    try testing.expect(!try shifted.contains(0));
    try testing.expect(try shifted.contains(2));
    try testing.expectEqual(@as(usize, 7), state.points);
}

test "producer top k batches metadata masks with Boolean short circuit and arbitrary order" {
    const a = testing.allocator;
    const bytes = try buildTestSegmentWithTerms(a, &@as([127]TestTermDocument, @splat(.{ .terms = &.{.{ .term = "star", .freq = 1, .norm = 10 }} })));
    defer a.free(bytes);
    var writer = try index_mod.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegment(bytes);
    const State = struct {
        modulus: u32,
        points: usize = 0,
        batches: usize = 0,
        candidates: usize = 0,
        fn produce(_: *anyopaque, _: Allocator, _: u32, _: u32, _: ?*const roaring.RoaringBitmap) anyerror!roaring.RoaringBitmap {
            return error.TestUnexpectedResult;
        }
        fn contains(raw: *anyopaque, _: Allocator, doc: u32) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.points += 1;
            return doc % self.modulus == 0;
        }
        fn many(raw: *anyopaque, _: Allocator, docs: []const u32, out: []bool) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.batches += 1;
            self.candidates += docs.len;
            for (docs, out) |doc, *keep| keep.* = doc % self.modulus == 0;
        }
        fn filter(self: *@This()) Filter {
            return .{ .doc_num = .{ .doc_nums = &.{}, .producer = .{ .ptr = self, .produce = produce, .contains = contains, .contains_many = many } } };
        }
    };
    var even: State = .{ .modulus = 2 };
    var thirds: State = .{ .modulus = 3 };
    var fifths: State = .{ .modulus = 5 };
    var docs: [64]u32 = undefined;
    for (&docs, 0..) |*doc, i| doc.* = @intCast((63 - i) * 3 % 127);
    docs[63] = docs[0];
    var allowed: [64]bool = undefined;
    const must = [_]Filter{ .{ .term = .{ .field = "body", .term = "star" } }, even.filter() };
    const simple = (try PredicateProbePlan.compile(.{ .bool_filter = .{ .must = &must, .should = &.{}, .must_not = &.{} } })).?;
    const probe = (try ExactPredicateProbe.create(a, &simple, writer.snapshot(), 0, 0)).?;
    defer probe.destroy();
    try probe.containsMany(&docs, &allowed);
    for (docs, allowed) |doc, keep| try testing.expectEqual(doc % 2 == 0, keep);
    try testing.expectEqual(@as(usize, 0), even.points);
    try testing.expectEqual(@as(usize, 1), even.batches);
    try testing.expectEqual(@as(usize, 64), even.candidates);
    std.debug.print("METADATA_BATCH candidates=64 point_calls=0 batch_calls={d}\n", .{even.batches});
    for ([_]u32{ 0, 1, 2, 3 }) |minimum| {
        const should = [_]Filter{ even.filter(), thirds.filter() };
        const excluded = [_]Filter{fifths.filter()};
        const plan = (try PredicateProbePlan.compile(.{ .bool_filter = .{ .must = must[0..1], .should = &should, .must_not = &excluded, .min_should_match = minimum } })).?;
        const compound = (try ExactPredicateProbe.create(a, &plan, writer.snapshot(), 0, 0)).?;
        defer compound.destroy();
        var expected: [64]bool = undefined;
        for (docs, &expected) |doc, *keep| keep.* = try compound.contains(doc);
        try compound.containsMany(&docs, &allowed);
        try testing.expectEqualDeep(expected, allowed);
        try compound.containsMany(&.{}, &.{});
    }
    try testing.expectError(error.InvalidQueryRequest, probe.containsMany(&docs, allowed[0..1]));
}
