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

//! Optional Gemmarilla evidence selector. Only the bidirectional head and
//! span search are shared with Qwen. The encoder, ID space and profile differ.
const std = @import("std");
const verification = @import("gemmarilla_verifier.zig");
const neural = @import("gemmarilla_reranker.zig");
const candidates = @import("gemmarilla_candidates.zig");
const plans = @import("../plan/root.zig");

const span = @import("memorilla_span.zig");
const encoder = @import("../architectures/embedding_gemma2.zig");
const model = @import("../models/memorilla.zig");
const file = @import("../util/c_file.zig");
const Processor = @import("inference_tokenizer").sentencepiece.Processor;
const CB = @import("../ops/ops.zig").ComputeBackend;
const A = std.mem.Allocator;

pub const Policy = enum { learned, always, gain, required, verified };

pub const Evidence = struct {
    policy: Policy,
    verification: ?Check = null,
    expected_gain: ?f64 = null,
    open: bool,
    margin: f64,
    threshold: f64,
    document: usize,
    token_start: usize,
    token_end: usize,
    span_text: []const u8,
    window_start: usize,
    window_ids: []const i32,
    window_text: []const u8,
};

const Config = struct {
    schema: []const u8,
    encoder_sha256: []const u8,
    tokenizer_sha256: []const u8,
    weights_sha256: []const u8,
    threshold: f64,
    head: struct { width: usize, hidden: usize, layers: usize, heads: usize, max_positions: usize, max_documents: usize, dropout: f64 },
};

fn protocol(config: Config) !span.Protocol {
    const h = config.head;
    const dual = std.mem.eql(u8, config.schema, "antfly.gemmarilla.span-window.dual16.v2");
    if ((!dual and !std.mem.eql(u8, config.schema, "antfly.gemmarilla.span-window.v1")) or
        !std.mem.eql(u8, config.encoder_sha256, "197a32965d4b1105faf060417baa899e193fb73cd401f42ec9295234d5553d79") or
        !std.mem.eql(u8, config.tokenizer_sha256, "e594c8a90eb08d8bda498ff4747977dc827ae0c3c56b5c0d41a605a22d02ef03") or
        !std.math.isFinite(config.threshold) or h.layers != 2 or
        (if (dual) (h.width != 1024 or h.hidden != 512 or h.heads != 8) else (h.width != 768 or h.hidden != 256 or h.heads != 4)) or h.max_documents != 2 or h.max_positions != 2048) return error.UnsupportedGemmarillaSpanProfile;
    return .{ .width = h.width, .hidden = h.hidden, .layers = h.layers, .heads = h.heads, .max_documents = h.max_documents, .max_positions = h.max_positions, .window_tokens = 32, .left_fraction = 0.65, .max_span_tokens = 30, .gate_policy = .learned, .gate_threshold = config.threshold };
}

fn read(a: A, root: []const u8, name: []const u8, limit: usize) ![]u8 {
    const path = try std.fs.path.join(a, &.{ root, name });
    defer a.free(path);
    return file.readFileMax(a, path, limit);
}

// Pooled vectors are unit normalized before fp16 rounding. Prefer earlier
// documents on ties. The pooled reader still sees the entire collection.
fn topTwo(vectors: []const f32) ![2]usize {
    var best: [2]usize = .{ 0, 0 };
    var scores: [2]f64 = @splat(-std.math.inf(f64));
    for (0..vectors.len / 768 - 1) |i| {
        const score = dot(vectors, i);
        if (!std.math.isFinite(score)) return error.InvalidMemorillaInput;
        if (score > scores[0]) {
            best[1] = best[0];
            scores[1] = scores[0];
            best[0] = i;
            scores[0] = score;
        } else if (score > scores[1]) {
            best[1] = i;
            scores[1] = score;
        }
    }
    return best;
}

pub fn dot(vectors: []const f32, i: usize) f64 {
    var score: f64 = 0;
    for (vectors[0..768], vectors[(1 + i) * 768 ..][0..768]) |q, d| score += @as(f64, q) * d;
    return score;
}

fn expectedGain(a: A, root: []const u8, head_hash: []const u8, ranking: [2]usize, vectors: []const f32, record: Evidence) !f64 {
    const Gate = struct { schema: []const u8, head_sha256: []const u8, reader_sha256: []const u8, intercept: f64, weights: [8]f64 };
    const gate = try std.json.parseFromSliceLeaky(Gate, a, try read(a, root, "gain.json", 4096), .{});
    if (!std.mem.eql(u8, gate.schema, "antfly.gemmarilla.gain.v1") or
        !std.mem.eql(u8, gate.head_sha256, head_hash) or
        !std.mem.eql(u8, gate.reader_sha256, "cbb1dc04720766a67ea1e009dd00012c2308d90290ce5ce7b7e530aade72092f")) return error.InvalidSpanGate;
    const first = dot(vectors, ranking[0]);
    const x = [8]f64{ record.margin, first, first - dot(vectors, ranking[1]), dot(vectors, record.document), @floatFromInt(record.token_end - record.token_start), @floatFromInt(record.window_ids.len), if (std.mem.indexOfAny(u8, record.span_text, "0123456789") != null) 1 else 0, if (vectors.len == 2 * 768) 1 else 0 };
    var gain = gate.intercept;
    for (x, gate.weights) |value, w| gain += value * w;
    if (!std.math.isFinite(gain)) return error.InvalidSpanGate;
    return gain;
}

fn normalizeRows(dest: []f32, values: []const f32, offset: usize, width: usize, stride: usize, channel: usize) !void {
    for (0..dest.len / stride) |i| {
        const row = values[(offset + i) * width ..][0..width];
        var sum: f64 = 0;
        for (row) |v| sum += @as(f64, v) * v;
        if (!(sum > 0) or !std.math.isFinite(sum)) return error.InvalidMemorillaStates;
        const scale: f32 = @floatCast(1 / @sqrt(sum));
        for (dest[i * stride + channel ..][0..width], row) |*out, v| out.* = @floatCast(@as(f16, @floatCast(v * scale)));
    }
}

fn tokenFeatures(a: A, cache: *plans.Cache, cb: *const CB, cfg: encoder.Config, ids: []const i64, offset: usize, dest: []f32, width: usize) !void {
    const mask = try a.alloc(i64, ids.len);
    defer a.free(mask);
    @memset(mask, 1);
    const dual = width == 1024;
    const tap = try a.alloc(f32, if (dual) ids.len * 512 else 0);
    defer a.free(tap);
    const channels: usize = if (dual) 512 else 768;
    const States = struct {
        allocator: A,
        config: encoder.Config,
        ids: []const i64,
        mask: []const i64,
        tap: []f32,
        pub fn run(f: @This(), backend: *const CB) !@import("../ops/ops.zig").CT {
            if (f.tap.len != 0) return encoder.tokenStatesCT(backend, f.allocator, f.config, f.ids, f.mask, 16, f.tap);
            return encoder.forwardCT(backend, f.allocator, f.config, f.ids, f.mask, 1, f.ids.len);
        }
    };
    var scalars: [encoder.Config.max_layers]f32 = undefined;
    try encoder.prepareBackend(cb, cfg, ids.len, &scalars);
    var config = cfg;
    config.layer_scalars = &scalars;
    const f = States{ .allocator = a, .config = config, .ids = ids, .mask = mask, .tap = tap };
    const key = plans.key("embedding_gemma2:span", &.{ ids.len, width });
    const states = try plans.runDetached(a, cb.*, cache, key, .hidden, States, f) orelse return error.PlanUnsupportedOp;
    defer cb.free(states);
    const values = try cb.toFloat32(states, a);
    defer a.free(values);
    if (values.len != ids.len * channels) return error.InvalidMemorillaStates;
    try normalizeRows(dest, values, offset, channels, width, 0);
    if (dual) try normalizeRows(dest, tap, offset, 512, width, 512);
}

// Reject control IDs before any source tokens enter the decoder's chat frame.
fn checkToken(id: i32) !void {
    if (id < 107 or id == 255999 or id == 256000 or (id >= 258880 and id <= 258884)) return error.InvalidEvidenceToken;
}

pub const Verifier = struct {
    schema: []const u8,
    head_sha256: []const u8,
    weights: [9]f64,
    reranker: ?candidates.Reranker = null,
    neural_sha256: ?[]const u8 = null,
    verification_sha256: ?[]const u8 = null,
    linear_threshold: ?f64 = null,
    intercept: f64,
    threshold: f64,

    fn load(a: A, root: []const u8, hash: []const u8) !Verifier {
        const v = try std.json.parseFromSliceLeaky(Verifier, a, try read(a, root, "verifier.json", 4096), .{});
        if ((v.neural_sha256 != null or v.verification_sha256 != null) and v.reranker == null) return error.InvalidSpanVerifier;
        if ((v.linear_threshold != null) != (v.verification_sha256 != null)) return error.InvalidSpanVerifier;
        if (v.linear_threshold) |threshold| if (!std.math.isFinite(threshold)) return error.InvalidSpanVerifier;
        const schema = if (v.verification_sha256 != null) "antfly.gemmarilla.evidence.v4" else if (v.neural_sha256 != null) "antfly.gemmarilla.evidence.v3" else if (v.reranker != null) "antfly.gemmarilla.evidence.v2" else "antfly.gemmarilla.evidence.v1";
        if (v.reranker) |r| try r.validate();
        if (!std.mem.eql(u8, v.schema, schema) or !std.mem.eql(u8, hash, v.head_sha256) or !std.math.isFinite(v.threshold) or !std.math.isFinite(v.intercept)) return error.InvalidSpanVerifier;
        for (v.weights) |w| if (!std.math.isFinite(w)) return error.InvalidSpanVerifier;
        return v;
    }

    pub fn score(self: Verifier, x: [9]f64) !f64 {
        var z = self.intercept;
        for (x, self.weights) |feature, w| z += feature * w;
        if (!std.math.isFinite(z)) return error.InvalidSpanVerifier;
        return z;
    }
};

const Check = struct {
    score: f64,
    threshold: f64,
    alternative_score: ?f64 = null,
    candidate_rank: ?usize = null,
    rerank_score: ?f64 = null,
    decision: enum { supported, insufficient, conflict, fragment, multiple_sentences },
};

const Words = struct {
    rest: []const u8,
    fn next(self: *Words) ?[]const u8 {
        while (self.rest.len > 0 and !wordByte(self.rest[0])) self.rest = self.rest[1..];
        if (self.rest.len == 0) return null;
        var n: usize = 1;
        while (n < self.rest.len and wordByte(self.rest[n])) n += 1;
        const w = self.rest[0..n];
        self.rest = self.rest[n..];
        return w;
    }
};

pub fn containsWord(text: []const u8, target: []const u8) bool {
    var it = Words{ .rest = text };
    while (it.next()) |w| if (std.ascii.eqlIgnoreCase(w, target)) return true;
    return false;
}

fn ratio(n: usize, d: usize, empty: f64) f64 {
    return if (d == 0) empty else @as(f64, @floatFromInt(n)) / @as(f64, @floatFromInt(d));
}

fn hasDigit(w: []const u8) bool {
    return std.mem.indexOfAny(u8, w, "0123456789") != null;
}

// The trained verifier expects these byte boundaries and this feature order.
pub fn supportFeatures(q: []const u8, doc: []const u8, offset: usize, answer: []const u8, margin: f64, similarity: f64) [9]f64 {
    const separators = ".!?;\n";
    const begin = if (std.mem.lastIndexOfAny(u8, doc[0..offset], separators)) |pos| pos + 1 else 0;
    const end = offset + answer.len;
    const stop = if (std.mem.indexOfAnyPos(u8, doc, end, separators)) |pos| pos else doc.len;
    const sentence = doc[begin..stop];
    var count: usize = 0;
    var names: usize = 0;
    var matches: usize = 0;
    var local: usize = 0;
    var named: usize = 0;
    var nearby: usize = 0;
    var overlap: usize = 0;
    var it = Words{ .rest = q };
    var first = true;
    while (it.next()) |w| {
        const entity = hasDigit(w) or (!first and std.ascii.isUpper(w[0]));
        first = false;
        if (!entity and (w.len < 3 or containsWord("who what when which how where why the for was were did does has have and from are that this give its with held hosted city number", w))) continue;
        count += 1;
        const present = containsWord(doc, w);
        const close = containsWord(sentence, w);
        matches += @intFromBool(present);
        local += @intFromBool(close);
        overlap += @intFromBool(containsWord(answer, w));
        if (entity) {
            names += 1;
            named += @intFromBool(present);
            nearby += @intFromBool(close);
        }
    }
    return .{ std.math.clamp(margin, -16, 16), similarity, ratio(matches, count, 0), ratio(local, count, 0), ratio(named, names, 1), ratio(nearby, names, 1), if (named < names) 1 else 0, if (count > 0 and count == local) 1 else 0, ratio(overlap, count, 0) };
}

pub fn crossesBoundary(value: []const u8) bool {
    for (value, 0..) |c, i| {
        if (c == '\n' or c == '\r') return true;
        if (i + 1 < value.len and (c == '.' or c == '!' or c == '?' or c == ';') and (value[i + 1] == ' ' or value[i + 1] == '\t')) return true;
    }
    return false;
}

const Ranked = struct {
    best: span.Span,
    check: Check,
    answer: []const u8,
    valid: bool,
};

pub const Candidate = struct {
    best: span.Span,
    answer: []const u8,
    valid: bool,
    offset: usize,
    features: [9]f64,
};

/// Verification training uses the very same per-document proposals as serving.
pub fn candidate(a: A, sp: *Processor, texts: []const []const u8, vectors: []const f32, ranking: [2]usize, ids: []const i32, bounds: []const span.Bound, start: []const f32, end: []const f32, i: usize) !Candidate {
    const bound = bounds[i];
    const best = try span.bestSpan(start, end, bounds[i..][0..1], 30);
    const before = try sp.decode(a, ids[bound.lo..best.start]);
    const literal = try sp.decode(a, ids[best.start .. best.end + 1]);
    const source = texts[ranking[i] + 1];
    if (!std.mem.startsWith(u8, source, before) or !std.mem.startsWith(u8, source[before.len..], literal)) return error.NonLiteralSpan;
    const value = std.mem.trim(u8, literal, " \t\r\n");
    const at = before.len + literal.len - std.mem.trimStart(u8, literal, " \t\r\n").len;
    const valid = value.len > 0 and whole(source, at, at + value.len);
    return .{ .best = best, .answer = value, .valid = valid, .offset = at, .features = supportFeatures(texts[0], source, at, value, best.score - best.null_score, dot(vectors, ranking[i])) };
}

fn verify(a: A, sp: *Processor, v: Verifier, texts: []const []const u8, vectors: []const f32, ranking: [2]usize, ids: []const i32, bounds: []const span.Bound, start: []const f32, end: []const f32) !Ranked {
    var options: [2]Ranked = undefined;
    for (0..bounds.len) |i| {
        const c = try candidate(a, sp, texts, vectors, ranking, ids, bounds, start, end, i);
        const score = try v.score(c.features);
        options[i] = .{ .best = c.best, .answer = c.answer, .valid = c.valid, .check = .{ .score = score, .threshold = v.threshold, .decision = if (!c.valid) .fragment else if (score < v.threshold) .insufficient else .supported } };
    }
    return decide(options[0..bounds.len]);
}

/// Only the highest ranked candidate in each passage is verified. Other
/// spans in the same passage are alternatives, never independent witnesses.
pub fn verifyPool(v: Verifier, pool: candidates.Pool) !?Ranked {
    return verifyScores(v, pool, null);
}

pub fn verifyScores(v: Verifier, pool: candidates.Pool, scores: ?[]const f32) !?Ranked {
    if ((v.verification_sha256 != null) != (scores != null)) return error.InvalidSpanVerifier;
    var options: [2]Ranked = undefined;
    var linear_support = true;
    var n: usize = 0;
    for (0..2) |i| {
        const p = pool.winner(i) orelse continue;
        const score: f64 = if (scores) |values| blk: {
            if (n >= values.len or !std.math.isFinite(values[n])) return error.InvalidSpanVerifier;
            if (try v.score(p.support()) < (v.linear_threshold orelse return error.InvalidSpanVerifier)) linear_support = false;
            break :blk values[n];
        } else try v.score(p.support());
        options[n] = .{ .best = p.best, .answer = p.answer, .valid = true, .check = .{
            .score = score,
            .threshold = v.threshold,
            .candidate_rank = p.rank,
            .rerank_score = p.rerank_score,
            .decision = if (score >= v.threshold) .supported else .insufficient,
        } };
        n += 1;
    }
    if (scores) |values| if (values.len != n) return error.InvalidSpanVerifier;
    if (n == 0) return null;
    var result = decide(options[0..n]);
    // Keep the original policy's conflict veto. A stricter acceptance
    // cutoff must also preserve conflicts seen at the neutral neural logit.
    if (scores != null and n == 2 and result.check.decision == .supported and
        (linear_support or result.check.alternative_score.? >= 0) and
        !std.ascii.eqlIgnoreCase(options[0].answer, options[1].answer))
    {
        result.check.decision = .conflict;
    }
    return result;
}

fn decide(options: []Ranked) Ranked {
    if (options.len == 2) {
        const first = options[0].check;
        const second = options[1].check;
        if (options[1].valid and (!options[0].valid or (second.rerank_score orelse second.score) > (first.rerank_score orelse first.score))) std.mem.swap(Ranked, &options[0], &options[1]);
        options[0].check.alternative_score = options[1].check.score;
        if (options[0].check.decision == .supported and options[1].check.decision == .supported and !std.ascii.eqlIgnoreCase(options[0].answer, options[1].answer)) options[0].check.decision = .conflict;
    }
    // A short answer must not stitch facts across a sentence boundary.
    // Abstain instead of falling back to a less supported alternative.
    if (options[0].check.decision == .supported and crossesBoundary(options[0].answer)) options[0].check.decision = .multiple_sentences;
    return options[0];
}

/// Use a request arena for returned strings and token buffers. All ranges
/// refer to a single original document, zero based and half open.
/// Immutable head and verifier. The allocator passed to load must be a
/// session arena. Request buffers are allocated separately by select.
pub const Loaded = struct {
    path: []const u8,
    config: Config,
    spec: span.Protocol,
    policy: Policy,
    verifier: ?Verifier,
    contextual: ?neural.Weights = null,
    network: ?neural.Network = null,
    support_weights: ?neural.Weights = null,
    support_network: ?neural.Network = null,
    head: span.Head,
    device: ?@import("gemmarilla_span_device.zig").DeviceHead = null,

    pub fn prepare(self: *Loaded, a: A, cb: *const CB) !void {
        self.device = try @import("gemmarilla_span_device.zig").DeviceHead.init(a, cb, &self.head);
        if (self.contextual) |weights| self.network = try neural.Network.init(cb, weights);
        if (self.support_weights) |weights| self.support_network = try neural.Network.init(cb, weights);
    }

    pub fn deinit(self: *Loaded) void {
        if (self.support_network) |net| net.deinit();
        if (self.network) |net| net.deinit();
        if (self.device) |*dev| dev.deinit();
        self.head.deinit();
    }

    pub fn load(a: A, path: []const u8, policy: Policy) !Loaded {
        const config = try std.json.parseFromSliceLeaky(Config, a, try read(a, path, "span.json", 4096), .{});
        const spec = try protocol(config);
        const verifier = if (policy == .verified) try Verifier.load(a, path, config.weights_sha256) else null;
        const support_hash = if (verifier) |v| v.verification_sha256 else null;
        const support_weights = if (support_hash) |hash| try neural.Weights.parseWidth(a, try read(a, path, verification.filename, neural.max_bytes), hash, spec.hidden * 3 + verification.extra) else null;
        const neural_hash = if (verifier) |v| v.neural_sha256 else null;
        const contextual = if (neural_hash) |hash| try neural.Weights.parse(a, try read(a, path, neural.filename, neural.max_bytes), hash, spec.hidden) else null;
        const weights = try read(std.heap.page_allocator, path, "span-head.safetensors", 40 * 1024 * 1024);
        defer std.heap.page_allocator.free(weights);
        if (!std.mem.eql(u8, &model.digest(weights), config.weights_sha256)) return error.BadGemmarillaSpanDigest;
        return .{ .path = path, .config = config, .spec = spec, .policy = policy, .verifier = verifier, .contextual = contextual, .support_weights = support_weights, .head = try span.Head.fromBytes(a, weights, spec) };
    }
};

pub const Prepared = struct {
    ranking: [2]usize,
    counts: []const usize,
    ids: []const i32,
    continues: []const bool,
    features: []const f32,
};

pub fn prepareInputs(a: A, cache: *plans.Cache, loaded: *const Loaded, sp: *Processor, cb: *const CB, cfg: encoder.Config, texts: []const []const u8, vectors: []const f32) !Prepared {
    if (texts.len < 2 or vectors.len != texts.len * 768) return error.InvalidMemorillaInput;
    const spec = loaded.spec;
    const question = try std.mem.concat(a, u8, &.{ "Question: ", texts[0], "\nPassage:\n" });
    const prefix = try sp.encode(a, question);
    if (prefix.len > 256) return error.SpanQuestionTooLong;
    const ranking = try topTwo(vectors);
    const n: usize = @min(2, texts.len - 1);
    const counts = try a.alloc(usize, n);
    const doc_ids = try a.alloc(i32, 512 * n);
    const continues = try a.alloc(bool, 512 * n);
    const features = try a.alloc(f32, 512 * n * spec.width);
    var total: usize = 0;
    for (ranking[0..n], counts) |index, *count| {
        const doc = try sp.encode(a, texts[index + 1]);
        if (doc.len == 0 or doc.len > 512) return error.InvalidSpanDocumentLength;
        count.* = doc.len;
        const ids = try a.alloc(i64, 2 + prefix.len + doc.len);
        ids[0] = 2;
        for (prefix, 1..) |token, i| ids[i] = token.id;
        for (doc, 0..) |token, i| {
            try checkToken(token.id);
            ids[1 + prefix.len + i] = token.id;
            doc_ids[total + i] = token.id;
            const piece = try sp.decode(a, &.{token.id});
            continues[total + i] = i > 0 and piece.len != 0 and !std.ascii.isWhitespace(piece[0]);
        }
        ids[ids.len - 1] = 1;
        try tokenFeatures(a, cache, cb, cfg, ids, prefix.len + 1, features[total * spec.width ..][0 .. doc.len * spec.width], spec.width);
        total += doc.len;
    }
    return .{ .ranking = ranking, .counts = counts, .ids = doc_ids[0..total], .continues = continues[0..total], .features = features[0 .. total * spec.width] };
}

pub fn select(a: A, io: std.Io, cache: *plans.Cache, loaded: *const Loaded, sp: *Processor, cb: *const CB, cfg: encoder.Config, texts: []const []const u8, vectors: []const f32, trace: ?*candidates.Pool) !Evidence {
    const timing = if (trace) |p| p.timing else null;
    var last: std.Io.Timestamp = if (timing != null) std.Io.Clock.awake.now(io) else undefined;
    const policy = loaded.policy;
    const spec = loaded.spec;
    const input = try prepareInputs(a, cache, loaded, sp, cb, cfg, texts, vectors);
    const ranking = input.ranking;
    const counts = input.counts;
    const doc_ids = input.ids;
    const continues = input.continues;
    const features = input.features;
    const retain = loaded.contextual != null or loaded.support_weights != null;
    if ((loaded.contextual != null and loaded.network == null) or (loaded.support_weights != null and loaded.support_network == null)) return error.UnpreparedSpanReranker;
    if (timing) |t| t.context_ms = candidates.Timing.lap(io, &last);
    const head = if (loaded.device) |*dev| dev else return error.MissingSpanHead;
    var logits = try head.forwardWithContext(cache, a, &loaded.head, features, counts, retain);
    defer logits.deinit();
    for (logits.start, logits.end) |s, e| if (!std.math.isFinite(s) or !std.math.isFinite(e)) return error.InvalidMemorillaStates;
    if (timing) |t| t.head_ms = candidates.Timing.lap(io, &last);
    const bounds = try span.docBounds(a, counts);
    const reranker = if (loaded.verifier) |v| v.reranker else null;
    const k = if (trace) |p| p.top_k else if (reranker) |m| m.top_k else 0;
    const pool = if (k != 0) blk: {
        const proposals = try candidates.extract(a, sp, texts, vectors, input, bounds, logits, k, reranker);
        break :blk if (loaded.network) |net| try net.rerank(cache, a, logits.context.?, proposals) else proposals;
    } else null;
    if (trace) |p| {
        if (pool) |items| p.* = items;
        p.timing = timing;
    }
    if (timing) |t| t.ranking_ms = candidates.Timing.lap(io, &last);
    const ranked = if (loaded.verifier) |v| blk: {
        defer if (timing) |t| {
            t.verification_ms = candidates.Timing.lap(io, &last);
        };
        if (reranker == null) break :blk try verify(a, sp, v, texts, vectors, ranking, doc_ids, bounds, logits.start, logits.end);
        const ranked_pool = pool orelse return error.InvalidSpanTopK;
        const scores: ?[]const f32 = if (loaded.support_network) |network| predict: {
            const batch = try verification.prepare(a, loaded.head.hidden, logits.context.?, ranked_pool);
            if (batch.values.len == 0) break :predict &.{};
            break :predict try network.forward(cache, a, batch.values);
        } else null;
        break :blk try verifyScores(v, ranked_pool, scores) orelse return .{
            .policy = policy,
            .open = false,
            .margin = 0,
            .threshold = spec.gate_threshold,
            .verification = .{ .decision = .fragment, .score = 0, .threshold = v.threshold },
            .document = ranking[0],
            .token_start = 0,
            .token_end = 0,
            .span_text = "",
            .window_start = 0,
            .window_ids = &.{},
            .window_text = "",
        };
    } else null;
    const best = if (ranked) |r| r.best else try span.bestSpan(logits.start, logits.end, bounds, spec.max_span_tokens);
    const window = try span.evidenceWindow(continues, best.start, best.end, bounds, spec.window_tokens, spec.left_fraction);
    const which = @as(usize, @intFromBool(best.start >= counts[0]));
    const origin = bounds[which].lo;
    const document = ranking[which];
    const chosen = doc_ids[window.lo..window.hi];
    const excerpt = try sp.decode(a, chosen);
    const answer = try sp.decode(a, doc_ids[best.start .. best.end + 1]);
    const source = texts[document + 1];
    const before = try sp.decode(a, doc_ids[origin..window.lo]);
    if (!std.mem.startsWith(u8, source, before) or !std.mem.startsWith(u8, source[before.len..], excerpt) or std.mem.indexOf(u8, excerpt, answer) == null) return error.NonLiteralSpan;
    const margin = best.score - best.null_score;
    var result = Evidence{ .policy = policy, .open = margin >= spec.gate_threshold, .margin = margin, .threshold = spec.gate_threshold, .document = document, .token_start = best.start - origin, .token_end = best.end + 1 - origin, .span_text = std.mem.trim(u8, answer, " \t\r\n"), .window_start = window.lo - origin, .window_ids = chosen, .window_text = excerpt };
    switch (policy) {
        .learned => {},
        .verified => {
            result.verification = ranked.?.check;
            result.open = ranked.?.check.decision == .supported;
        },
        .required => {
            // A permissive recall threshold can accept a span even when the
            // head prefers null. Require a strict win over null for abstention.
            result.open = result.open and margin > 0;
        },
        .always => result.open = true,
        .gain => {
            const value = try expectedGain(a, loaded.path, loaded.config.weights_sha256, ranking, vectors, result);
            result.expected_gain = value;
            result.open = value > 0;
        },
    }
    return result;
}

/// Require a whole, verbatim phrase. Do not match a digit inside a larger number.
pub fn supported(window: []const u8, answer: []const u8) bool {
    if (answer.len == 0) return false;
    var pos: usize = 0;
    while (std.mem.indexOfPos(u8, window, pos, answer)) |start| {
        const end = start + answer.len;
        if (whole(window, start, end)) return true;
        pos = start + 1;
    }
    return false;
}

pub fn whole(window: []const u8, start: usize, end: usize) bool {
    return (start == 0 or !wordByte(window[start - 1])) and (end == window.len or !wordByte(window[end])) and
        !(start >= 2 and numericJoin(window[start - 1]) and std.ascii.isDigit(window[start - 2]) and std.ascii.isDigit(window[start])) and
        !(end + 1 < window.len and numericJoin(window[end]) and std.ascii.isDigit(window[end + 1]) and std.ascii.isDigit(window[end - 1]));
}

fn numericJoin(byte: u8) bool {
    return byte == ',' or byte == '.' or byte == '-';
}

fn wordByte(byte: u8) bool {
    return byte >= 128 or std.ascii.isAlphanumeric(byte) or byte == '_';
}
