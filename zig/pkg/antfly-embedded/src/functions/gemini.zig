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

//! Gemini Decisions wire format, shared by the Gemini API (`gemini`) and
//! Vertex AI (`vertex`). Allocations belong to a request arena.
const std = @import("std");
const d = @import("decisions.zig");
const evidence = @import("decision_input.zig");

pub const default_location = "global";

/// Decisions are served from the global and multi-region locations only.
pub fn validLocation(location: []const u8) bool {
    return std.mem.eql(u8, location, "global") or std.mem.eql(u8, location, "us") or std.mem.eql(u8, location, "eu");
}

/// A project identifier becomes a URL path segment.
pub fn validProject(project: []const u8) bool {
    if (project.len == 0 or project.len > 128) return false;
    for (project) |c| if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_' and c != '.' and c != ':') return false;
    return true;
}

pub fn vertexBase(location: []const u8) []const u8 {
    if (std.mem.eql(u8, location, "us")) return "https://aiplatform.us.rep.googleapis.com/v1beta1";
    if (std.mem.eql(u8, location, "eu")) return "https://aiplatform.eu.rep.googleapis.com/v1beta1";
    return "https://aiplatform.googleapis.com/v1beta1";
}

/// `project` is required for Vertex AI and ignored for the Gemini API.
pub fn endpoint(a: std.mem.Allocator, cfg: d.DeciderConfig, project: ?[]const u8) ![]const u8 {
    const base = std.mem.trimEnd(u8, cfg.baseUrl(), "/");
    if (cfg.provider == .gemini) return std.fmt.allocPrint(a, "{s}/decisions", .{base});
    const id = project orelse return error.InvalidDeciderConfig;
    const location = cfg.location orelse default_location;
    if (!validProject(id) or !validLocation(location)) return error.InvalidDeciderConfig;
    return std.fmt.allocPrint(a, "{s}/projects/{s}/locations/{s}/decisions", .{ base, id, location });
}

/// Upstream question keys are restricted to `[A-Za-z0-9_-]{1,64}` and are not
/// shown to the model, so questions travel under positional keys.
fn wireKey(a: std.mem.Allocator, index: usize) ![]const u8 {
    return std.fmt.allocPrint(a, "q{d}", .{index});
}

fn validOptionKey(key: []const u8) bool {
    if (key.len == 0 or key.len > 512 or (std.unicode.utf8CountCodepoints(key) catch return false) > 128) return false;
    if (key[0] == ' ' or key[key.len - 1] == ' ') return false;
    for (key) |c| if (std.ascii.isControl(c)) return false;
    return true;
}

fn block(a: std.mem.Allocator, kind: []const u8) !d.Json {
    var out = d.jsonObject();
    try d.put(a, &out, "type", .{ .string = kind });
    return out;
}

fn inputValue(a: std.mem.Allocator, input: d.Input) !d.Json {
    if (input == .text) return .{ .string = input.text };
    var blocks: std.array_list.Managed(d.Json) = .init(a);
    // Adjacent upstream text blocks are concatenated without a separator.
    var text_tail = false;
    for (input.messages) |message| {
        const content = message.object.get("content").?;
        const parts: []const d.Json = if (content == .string) &.{} else content.array.items;
        var index: usize = 0;
        while (index < @max(parts.len, 1)) : (index += 1) {
            const text: ?[]const u8 = if (content == .string) content.string else if (std.mem.eql(u8, parts[index].object.get("type").?.string, "input_text")) parts[index].object.get("text").?.string else null;
            if (text) |value| {
                if (text_tail) {
                    const previous = &blocks.items[blocks.items.len - 1];
                    try d.put(a, previous, "text", .{ .string = try std.fmt.allocPrint(a, "{s}\n{s}", .{ previous.object.get("text").?.string, value }) });
                } else {
                    var out = try block(a, "text");
                    try d.put(a, &out, "text", .{ .string = value });
                    try blocks.append(out);
                }
                text_tail = true;
                continue;
            }
            // A remote URL carries no trustworthy media type, which the API requires.
            const image = try evidence.inlineImage(parts[index].object.get("image_url").?.string);
            var out = try block(a, "image");
            try d.put(a, &out, "data", .{ .string = image.encoded });
            try d.put(a, &out, "mime_type", .{ .string = image.mime });
            if (parts[index].object.get("detail")) |detail| {
                if (!std.mem.eql(u8, detail.string, "auto")) try d.put(a, &out, "resolution", detail);
            }
            try blocks.append(out);
            text_tail = false;
        }
    }
    return .{ .array = blocks };
}

pub fn request(a: std.mem.Allocator, cfg: d.DeciderConfig, input: d.Input, questions: d.Json) !d.WirePayload {
    try input.validate();
    try d.validateQuestions(questions, d.capabilities(cfg.provider));
    var wire = d.jsonObject();
    for (questions.object.values(), 0..) |raw, index| {
        var question = d.jsonObject();
        for (raw.object.keys(), raw.object.values()) |key, value| {
            // Public score labels are response metadata, restored by normalization.
            if (!std.mem.eql(u8, key, "level_labels")) try d.put(a, &question, key, value);
        }
        if (std.mem.eql(u8, raw.object.get("type").?.string, "choice")) {
            for (raw.object.get("criteria").?.object.keys()) |option| if (!validOptionKey(option)) return error.InvalidDecisionSpecification;
        }
        try d.put(a, &wire, try wireKey(a, index), question);
    }
    const model = cfg.modelName();
    var root = d.jsonObject();
    try d.put(a, &root, "model", .{ .string = if (std.mem.startsWith(u8, model, "models/")) model["models/".len..] else model });
    try d.put(a, &root, "input", try inputValue(a, input));
    try d.put(a, &root, "questions", wire);
    return .{ .body = try std.json.Stringify.valueAlloc(a, root, .{}), .image_bytes = input.inlineImageBytes() };
}

fn count(value: ?d.Json) ?i64 {
    const v = value orelse return null;
    return if (v == .integer and v.integer >= 0) v.integer else null;
}

/// Token usage in the shared `usage.input_tokens`/`usage.output_tokens` form.
/// Returns null when the response reports none.
pub fn usage(a: std.mem.Allocator, source: d.Json) !?d.Json {
    if (source != .object) return null;
    const reported = source.object.get("usage") orelse return null;
    if (reported != .object) return null;
    var out = d.jsonObject();
    try d.put(a, &out, "input_tokens", .{ .integer = count(reported.object.get("total_input_tokens")) orelse return null });
    // No text is generated, so an omitted output count is zero.
    try d.put(a, &out, "output_tokens", .{ .integer = count(reported.object.get("total_output_tokens")) orelse 0 });
    return out;
}

/// Input rejected by the provider's safety systems: an API-key error body, or
/// a successful Vertex AI response carrying `prompt_feedback.block_reason`.
pub fn blocked(source: d.Json) bool {
    if (source != .object) return false;
    if (source.object.get("prompt_feedback")) |feedback| {
        if (feedback == .object and feedback.object.get("block_reason") != null) return true;
    }
    const failure = source.object.get("error") orelse return false;
    if (failure != .object) return false;
    const code = failure.object.get("code") orelse return false;
    if (code != .string) return false;
    for ([_][]const u8{ "safety", "prohibited_content", "blocklist", "image_safety", "content_blocked" }) |name| {
        if (std.mem.eql(u8, code.string, name)) return true;
    }
    return false;
}

fn probability(value: ?d.Json) !f64 {
    const n: f64 = switch (value orelse return error.InvalidDecisionOutput) {
        .integer => |v| @floatFromInt(v),
        .float => |v| v,
        else => return error.InvalidDecisionOutput,
    };
    if (!std.math.isFinite(n) or n < 0 or n > 1) return error.InvalidDecisionOutput;
    return n;
}

/// Reported probabilities are rounded, so a complete distribution can sum
/// slightly away from one. Rescale it instead of rejecting the answer.
fn distribution(a: std.mem.Allocator, source: ?d.Json, labels: []const []const u8) !d.Json {
    const reported = source orelse return error.InvalidDecisionOutput;
    if (reported != .object or reported.object.count() != labels.len) return error.InvalidDecisionOutput;
    var total: f64 = 0;
    for (labels) |label| total += try probability(reported.object.get(label));
    if (@abs(total - 1) > 0.05) return error.InvalidDecisionOutput;
    var out = d.jsonObject();
    for (labels) |label| try d.put(a, &out, label, .{ .float = (try probability(reported.object.get(label))) / total });
    return out;
}

pub fn response(a: std.mem.Allocator, model: []const u8, questions: d.Json, source: d.Json) !d.Json {
    if (source != .object) return error.InvalidDecisionOutput;
    if (blocked(source)) return error.DecisionRefused;
    const reported = source.object.get("answers") orelse return error.InvalidDecisionOutput;
    if (reported != .object or reported.object.count() != questions.object.count()) return error.InvalidDecisionOutput;
    var answers = d.jsonObject();
    for (questions.object.keys(), questions.object.values(), 0..) |name, question, index| {
        const wire = reported.object.get(try wireKey(a, index)) orelse return error.InvalidDecisionOutput;
        if (wire != .object) return error.InvalidDecisionOutput;
        const kind = std.meta.stringToEnum(d.Kind, question.object.get("type").?.string).?;
        const actual = wire.object.get("type") orelse return error.InvalidDecisionOutput;
        if (actual != .string or !std.mem.eql(u8, actual.string, @tagName(kind))) return error.InvalidDecisionOutput;
        var answer = try block(a, @tagName(kind));
        switch (kind) {
            .multi_choice => return error.InvalidDecisionOutput,
            .noul => try d.put(a, &answer, "noul", .{ .float = try probability(wire.object.get("noul")) }),
            .choice => {
                const labels = question.object.get("criteria").?.object.keys();
                const probabilities = try distribution(a, wire.object.get("probabilities"), labels);
                var best: f64 = 0;
                var best_label = labels[0];
                for (labels) |label| {
                    const p = probabilities.object.get(label).?.float;
                    if (p > best) {
                        best = p;
                        best_label = label;
                    }
                }
                try d.put(a, &answer, "choice", .{ .string = best_label });
                try d.put(a, &answer, "probabilities", probabilities);
                // The upstream choice confidence is the winning probability.
                try d.put(a, &answer, "confidence", .{ .float = best });
                try d.put(a, &answer, "confidence_method", .{ .string = "max_probability" });
            },
            .score => {
                const levels = question.object.get("criteria").?.array.items.len;
                const labels = try a.alloc([]const u8, levels);
                for (labels, 0..) |*label, level| label.* = try std.fmt.allocPrint(a, "{d}", .{level});
                // The shared normalizer derives the expected score and its own
                // confidence; the upstream spread-aware value has no shared name.
                try d.put(a, &answer, "score", .{ .float = 0 });
                try d.put(a, &answer, "probabilities", try distribution(a, wire.object.get("probabilities"), labels));
            },
        }
        try d.put(a, &answers, name, answer);
    }
    var result = d.jsonObject();
    const resolved = source.object.get("model");
    try d.put(a, &result, "model", .{ .string = if (resolved != null and resolved.? == .string and resolved.?.string.len != 0) resolved.?.string else model });
    try d.put(a, &result, "answers", answers);
    try d.put(a, &result, "usage", (try usage(a, source)) orelse return error.InvalidDecisionOutput);
    return d.normalizeResponse(a, questions, result);
}

const test_questions =
    \\{"is damaged":{"type":"noul","instructions":"Did the item arrive damaged?"},"team":{"type":"choice","instructions":"Which team?","criteria":{"billing":"Payments and refunds","support":""}},"urgency":{"type":"score","instructions":"How urgent?","criteria":["Routine","Soon","Immediate"],"level_labels":["low","mid","high"]}}
;
const test_response =
    \\{"answers":{"q0":{"type":"noul","noul":0.97,"confidence":0.97},"q1":{"type":"choice","choice":"billing","probabilities":{"billing":0.99,"support":0.01},"confidence":0.99},"q2":{"type":"score","score":1.12,"legend":{"0":"Routine","1":"Soon","2":"Immediate"},"probabilities":{"0":0.03,"1":0.83,"2":0.15},"confidence":0.73}},"usage":{"total_input_tokens":100,"input_tokens_by_modality":[{"modality":"text","tokens":100}],"total_output_tokens":0,"total_tokens":100}}
;

test "decision functions Gemini request uses positional question keys and typed content blocks" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const questions = try std.json.parseFromSliceLeaky(d.Json, a, test_questions, .{});
    const cfg: d.DeciderConfig = .{ .provider = .gemini, .model = "models/gemini-decision-2" };
    const text = try std.json.parseFromSliceLeaky(d.Json, a, (try request(a, cfg, .{ .text = "The mug arrived cracked." }, questions)).body, .{});
    try std.testing.expectEqualStrings("gemini-decision-2", text.object.get("model").?.string);
    try std.testing.expectEqualStrings("The mug arrived cracked.", text.object.get("input").?.string);
    const wire = text.object.get("questions").?.object;
    try std.testing.expectEqual(@as(usize, 3), wire.count());
    try std.testing.expectEqualStrings("Did the item arrive damaged?", wire.get("q0").?.object.get("instructions").?.string);
    try std.testing.expectEqualStrings("", wire.get("q1").?.object.get("criteria").?.object.get("support").?.string);
    try std.testing.expectEqualStrings("Immediate", wire.get("q2").?.object.get("criteria").?.array.items[2].string);
    try std.testing.expect(!wire.get("q2").?.object.contains("level_labels"));

    const messages = try std.json.parseFromSliceLeaky(d.Json, a,
        \\[{"role":"user","content":"Order 12"},{"role":"user","content":[{"type":"input_text","text":"Photo follows"},{"type":"input_image","image_url":"data:image/png;base64,iVBORw0KGgo=","detail":"low"},{"type":"input_image","image_url":"data:image/jpeg;base64,AAAA","detail":"auto"},{"type":"input_text","text":"End"}]}]
    , .{});
    const payload = try request(a, cfg, try d.Input.fromJson(messages), questions);
    try std.testing.expectEqual(@as(usize, 16), payload.image_bytes);
    const blocks = (try std.json.parseFromSliceLeaky(d.Json, a, payload.body, .{})).object.get("input").?.array.items;
    try std.testing.expectEqual(@as(usize, 4), blocks.len);
    try std.testing.expectEqualStrings("Order 12\nPhoto follows", blocks[0].object.get("text").?.string);
    try std.testing.expectEqualStrings("image", blocks[1].object.get("type").?.string);
    try std.testing.expectEqualStrings("iVBORw0KGgo=", blocks[1].object.get("data").?.string);
    try std.testing.expectEqualStrings("image/png", blocks[1].object.get("mime_type").?.string);
    try std.testing.expectEqualStrings("low", blocks[1].object.get("resolution").?.string);
    try std.testing.expect(!blocks[2].object.contains("resolution"));
    try std.testing.expectEqualStrings("End", blocks[3].object.get("text").?.string);

    const remote = try std.json.parseFromSliceLeaky(d.Json, a,
        \\[{"role":"user","content":[{"type":"input_image","image_url":"https://example.com/a.png"}]}]
    , .{});
    try std.testing.expectError(error.UnsupportedInferenceFeature, request(a, cfg, try d.Input.fromJson(remote), questions));
    const padded = try std.json.parseFromSliceLeaky(d.Json, a,
        \\{"team":{"type":"choice","instructions":"Which team?","criteria":{" billing":"Payments","support":"Help"}}}
    , .{});
    try std.testing.expectError(error.InvalidDecisionSpecification, request(a, cfg, .{ .text = "refund" }, padded));
}

test "decision functions Gemini response restores question names and rescales rounded distributions" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const questions = try std.json.parseFromSliceLeaky(d.Json, a, test_questions, .{});
    const result = try response(a, "gemini-decision-2", questions, try std.json.parseFromSliceLeaky(d.Json, a, test_response, .{}));
    try std.testing.expectEqualStrings("gemini-decision-2", result.object.get("model").?.string);
    try std.testing.expectEqual(@as(i64, 100), result.object.get("usage").?.object.get("input_tokens").?.integer);
    const answers = result.object.get("answers").?.array.items;
    try std.testing.expectEqualStrings("is damaged", answers[0].object.get("name").?.string);
    try std.testing.expectApproxEqAbs(@as(f64, 0.97), answers[0].object.get("probability").?.float, 1e-9);
    try std.testing.expectEqualStrings("billing", answers[1].object.get("choice").?.string);
    try std.testing.expectApproxEqAbs(@as(f64, 0.99), answers[1].object.get("confidence").?.float, 1e-9);
    try std.testing.expectEqualStrings("max_probability", answers[1].object.get("confidence_method").?.string);
    // 0.03 + 0.83 + 0.15 sums to 1.01; the expected score uses the rescaled distribution.
    try std.testing.expectApproxEqAbs(@as(f64, (0.83 + 2 * 0.15) / 1.01), answers[2].object.get("score").?.float, 1e-9);
    try std.testing.expectEqualStrings("high", answers[2].object.get("probabilities").?.array.items[2].object.get("label").?.string);
}

test "decision functions Gemini refuses blocked input and rejects incomplete answers" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const predicate = try d.questionsFor(a, .ai_probability, &.{ .{ .string = "context" }, .{ .string = "Safe?" }, .{ .string = "gemini" } });
    const choice = try d.questionsFor(a, .ai_choice, &.{ .{ .string = "context" }, .{ .string = "Intent?" }, .{ .string = "{\"read\":\"Read\",\"write\":\"Write\"}" }, .{ .string = "gemini" } });
    const Case = struct { questions: d.Json, body: []const u8, expected: anyerror = error.InvalidDecisionOutput };
    const usage_json = "\"usage\":{\"total_input_tokens\":3}";
    for ([_]Case{
        .{ .questions = predicate, .body = "{\"error\":{\"code\":\"safety\",\"message\":\"blocked\"}}", .expected = error.DecisionRefused },
        .{ .questions = predicate, .body = "{\"prompt_feedback\":{\"block_reason\":\"safety\"}," ++ usage_json ++ "}", .expected = error.DecisionRefused },
        .{ .questions = predicate, .body = "{\"answers\":{}," ++ usage_json ++ "}" },
        .{ .questions = predicate, .body = "{\"answers\":{\"answer\":{\"type\":\"noul\",\"noul\":0.9}}," ++ usage_json ++ "}" },
        .{ .questions = predicate, .body = "{\"answers\":{\"q0\":{\"type\":\"noul\",\"noul\":1.1}}," ++ usage_json ++ "}" },
        .{ .questions = predicate, .body = "{\"answers\":{\"q0\":{\"type\":\"choice\",\"choice\":\"yes\"}}," ++ usage_json ++ "}" },
        .{ .questions = predicate, .body = "{\"answers\":{\"q0\":{\"type\":\"noul\",\"noul\":0.9}}}" },
        .{ .questions = choice, .body = "{\"answers\":{\"q0\":{\"type\":\"choice\",\"choice\":\"read\",\"probabilities\":{\"read\":1}}}," ++ usage_json ++ "}" },
        .{ .questions = choice, .body = "{\"answers\":{\"q0\":{\"type\":\"choice\",\"choice\":\"read\",\"probabilities\":{\"read\":0.3,\"write\":0.3}}}," ++ usage_json ++ "}" },
        .{ .questions = choice, .body = "{\"answers\":{\"q0\":{\"type\":\"choice\",\"choice\":\"read\",\"probabilities\":{\"read\":0.5,\"other\":0.5}}}," ++ usage_json ++ "}" },
    }) |case| {
        try std.testing.expectError(case.expected, response(a, "gemini-decision-2", case.questions, try std.json.parseFromSliceLeaky(d.Json, a, case.body, .{})));
    }
    const accepted = try response(a, "configured", predicate, try std.json.parseFromSliceLeaky(d.Json, a, "{\"model\":\"resolved\",\"answers\":{\"q0\":{\"type\":\"noul\",\"noul\":0.9}}," ++ usage_json ++ "}", .{}));
    try std.testing.expectEqualStrings("resolved", accepted.object.get("model").?.string);
    try std.testing.expectEqual(@as(i64, 0), accepted.object.get("usage").?.object.get("output_tokens").?.integer);
    // A standard Google error envelope is an upstream failure, not a refusal.
    try std.testing.expect(!blocked(try std.json.parseFromSliceLeaky(d.Json, a, "{\"error\":{\"code\":400,\"status\":\"INVALID_ARGUMENT\"}}", .{})));
}

test "decision functions Gemini and Vertex endpoints follow the configured location" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try std.testing.expectEqualStrings("https://generativelanguage.googleapis.com/v1beta/decisions", try endpoint(a, .{ .provider = .gemini, .model = "gemini-decision-2" }, null));
    try std.testing.expectEqualStrings("https://aiplatform.googleapis.com/v1beta1/projects/my-project/locations/global/decisions", try endpoint(a, .{ .provider = .vertex, .model = "gemini-decision-2" }, "my-project"));
    try std.testing.expectEqualStrings("https://aiplatform.eu.rep.googleapis.com/v1beta1/projects/my-project/locations/eu/decisions", try endpoint(a, .{ .provider = .vertex, .model = "gemini-decision-2", .location = "eu" }, "my-project"));
    try std.testing.expectEqualStrings("https://proxy.internal/v1/projects/p/locations/us/decisions", try endpoint(a, .{ .provider = .vertex, .model = "gemini-decision-2", .location = "us", .url = "https://proxy.internal/v1/" }, "p"));
    try std.testing.expectError(error.InvalidDeciderConfig, endpoint(a, .{ .provider = .vertex, .model = "gemini-decision-2" }, null));
    try std.testing.expectError(error.InvalidDeciderConfig, endpoint(a, .{ .provider = .vertex, .model = "gemini-decision-2" }, "../other"));
}
