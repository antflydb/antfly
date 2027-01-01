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

//! Bounded, occurrence-preserving search over one passage at a time.
const std = @import("std");
const span = @import("memorilla_span.zig");
const copy = @import("gemmarilla_span.zig");
const A = std.mem.Allocator;

pub const limit = 32;
pub const Features = [18]f64;
pub const Reranker = struct {
    top_k: usize,
    weights: Features,

    pub fn validate(self: Reranker) !void {
        if (self.top_k == 0 or self.top_k > limit) return error.InvalidSpanTopK;
        for (self.weights) |w| if (!std.math.isFinite(w)) return error.InvalidSpanReranker;
    }

    pub fn score(self: Reranker, x: Features) !f64 {
        var z: f64 = 0;
        for (x, self.weights) |feature, w| z += feature * w;
        if (!std.math.isFinite(z)) return error.InvalidSpanReranker;
        return z;
    }
};

pub const Proposal = struct {
    document: usize,
    rank: usize,
    offset: usize,
    answer: []const u8,
    best: span.Span,
    features: Features,
    rerank_score: ?f64 = null,

    pub fn support(self: Proposal) [9]f64 {
        return self.features[0..9].*;
    }
};

/// Optional wall-clock trace for the dev evaluator. Timestamps are only
/// taken at host-visible phase boundaries, without device synchronizations.
pub const Timing = struct {
    encoding_ms: f64 = 0,
    context_ms: f64 = 0,
    head_ms: f64 = 0,
    ranking_ms: f64 = 0,
    verification_ms: f64 = 0,
    total_ms: f64 = 0,

    pub fn lap(io: std.Io, last: *std.Io.Timestamp) f64 {
        const now = std.Io.Clock.awake.now(io);
        defer last.* = now;
        return @as(f64, @floatFromInt(last.durationTo(now).nanoseconds)) / std.time.ns_per_ms;
    }
};

pub const Pool = struct {
    timing: ?*Timing = null,
    top_k: usize,
    documents: [2]?usize = .{ null, null },
    docs: [2][]const Proposal = .{ &.{}, &.{} },

    pub fn winner(self: Pool, i: usize) ?Proposal {
        var best: ?Proposal = null;
        for (self.docs[i]) |p| {
            if (best == null or (p.rerank_score orelse p.best.score) > (best.?.rerank_score orelse best.?.best.score)) best = p;
        }
        return best;
    }
};

/// A byte fallback can span several tokens. Mark only complete scalar
/// boundaries, and require a literal reconstruction of the original text.
fn boundaries(a: A, sp: anytype, source: []const u8, ids: []const i32) ![]?usize {
    const offsets = try a.alloc(?usize, ids.len + 1);
    @memset(offsets, null);
    offsets[0] = 0;
    var pos: usize = 0;
    var first: usize = 0;
    for (1..ids.len + 1) |stop| {
        const text = try sp.decode(a, ids[first..stop]);
        if (!std.mem.startsWith(u8, source[pos..], text)) {
            if (stop - first >= 4) return error.NonLiteralSpan;
            continue;
        }
        pos += text.len;
        offsets[stop] = pos;
        first = stop;
    }
    if (pos != source.len or first != ids.len) return error.NonLiteralSpan;
    return offsets;
}

const Hit = struct {
    best: span.Span,
    at: usize,
    value: []const u8,
};

/// Equal F32 sums keep row-major order. Overlapping spans are allowed,
/// but whitespace variants of the same byte range occupy just one slot.
fn insert(hits: []Hit, used: *usize, hit: Hit) void {
    var n = used.*;
    var where: usize = 0;
    for (hits[0..n], 0..) |old, i| {
        if (old.best.score >= hit.best.score) where += 1;
        if (hit.at == old.at and hit.value.len == old.value.len) {
            if (old.best.score >= hit.best.score) return;
            n -= 1;
            std.mem.copyForwards(Hit, hits[i..n], hits[i + 1 .. n + 1]);
            break;
        }
    }
    if (where == hits.len) return;
    used.* = @min(n + 1, hits.len);
    std.mem.copyBackwards(Hit, hits[where + 1 .. used.*], hits[where .. used.* - 1]);
    hits[where] = hit;
}

fn features(q: []const u8, doc: []const u8, hit: Hit, similarity: f64, start: []const f32, end: []const f32) Features {
    const b = hit.best;
    const value = hit.value;
    const support = copy.supportFeatures(q, doc, hit.at, value, b.score - b.null_score, similarity);
    const digit = std.mem.indexOfAny(u8, value, "0123456789") != null;
    const numeric = std.ascii.startsWithIgnoreCase(q, "when ") or std.ascii.startsWithIgnoreCase(q, "how many ") or
        std.ascii.startsWithIgnoreCase(q, "how much ") or copy.containsWord(q, "year");
    var words = std.mem.tokenizeAny(u8, value, " \r\t\n");
    var count: usize = 0;
    while (words.next() != null) count += 1;
    return support ++ [9]f64{
        @as(f64, start[b.start + 1]) - start[0],
        @as(f64, end[b.end + 1]) - end[0],
        @log(1 + @as(f64, @floatFromInt(value.len))),
        @log(1 + @as(f64, @floatFromInt(count))),
        if (std.ascii.isUpper(value[0])) 1 else 0,
        if (digit) 1 else 0,
        if (numeric and digit) 1 else 0,
        if (std.mem.indexOfScalar(u8, ".,;:!?", value[value.len - 1]) != null) 1 else 0,
        if (std.mem.indexOfAny(u8, value, ",;:()") != null) 1 else 0,
    };
}

/// Request arena owns the bounded output. Source text is borrowed.
pub fn extract(a: A, sp: anytype, texts: []const []const u8, vectors: []const f32, input: copy.Prepared, bounds: []const span.Bound, scores: span.Logits, k: usize, model: ?Reranker) !Pool {
    if (k == 0 or k > limit or (model != null and model.?.top_k != k)) return error.InvalidSpanTopK;
    if (bounds.len == 0 or bounds.len > 2 or scores.start.len != input.ids.len + 1 or scores.end.len != scores.start.len) return error.InvalidMemorillaStates;
    for (scores.start, scores.end) |s, e| if (!std.math.isFinite(s) or !std.math.isFinite(e)) return error.InvalidMemorillaStates;
    const null_score = scores.start[0] + scores.end[0];
    if (!std.math.isFinite(null_score)) return error.InvalidMemorillaStates;
    var pool = Pool{ .top_k = k };
    for (bounds, 0..) |bound, index| {
        const doc = input.ranking[index];
        const source = texts[doc + 1];
        const offsets = try boundaries(a, sp, source, input.ids[bound.lo..bound.hi]);
        var storage: [limit]Hit = undefined;
        const hits = storage[0..k];
        var n: usize = 0;
        for (bound.lo..bound.hi) |i| {
            const lo = offsets[i - bound.lo] orelse continue;
            for (i..@min(bound.hi, i + 30)) |j| {
                const hi = offsets[j + 1 - bound.lo] orelse continue;
                const score = scores.start[i + 1] + scores.end[j + 1];
                if (!std.math.isFinite(score)) return error.InvalidMemorillaStates;
                if (n == k and score <= hits[k - 1].best.score) continue;
                const literal = source[lo..hi];
                const value = std.mem.trim(u8, literal, " \r\t\n");
                if (value.len == 0) continue;
                const at = hi - std.mem.trimStart(u8, literal, " \r\t\n").len;
                if (!copy.whole(source, at, at + value.len) or copy.crossesBoundary(value)) continue;
                insert(hits, &n, .{ .at = at, .value = value, .best = .{ .start = i, .end = j, .score = score, .null_score = null_score } });
            }
        }
        const proposals = try a.alloc(Proposal, n);
        const similarity = copy.dot(vectors, doc);
        for (hits[0..n], proposals, 1..) |hit, *p, rank| {
            const x = features(texts[0], source, hit, similarity, scores.start, scores.end);
            p.* = .{ .document = doc, .rank = rank, .offset = hit.at, .answer = hit.value, .best = hit.best, .features = x, .rerank_score = if (model) |r| try r.score(x) else null };
        }
        pool.documents[index] = doc;
        pool.docs[index] = proposals;
    }
    return pool;
}
