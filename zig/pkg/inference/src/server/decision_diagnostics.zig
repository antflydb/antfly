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
const V = std.json.Value;
const A = std.mem.Allocator;
const Problem = struct {
    @"error": []const u8 = "INVALID_REQUEST",
    message: []const u8,
    path: []const u8,
    model: ?[]const u8 = null,
    reserved: ?[]const u8 = null,
};

fn fieldPath(a: A, base: []const u8, field: []const u8) ![]const u8 {
    const escaped = try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, field, "~", "~0"), "/", "~1");
    return std.mem.concat(a, u8, &.{ base, "/", escaped });
}

// Only run on a failed request. Do not inspect the input text for schema markers.
pub fn diagnose(a: A, bytes: []const u8, err: anyerror) !?Problem {
    const root = std.json.parseFromSliceLeaky(V, a, bytes, .{}) catch return null;
    if (root != .object) return null;
    if (root.object.get("decision_method")) |method| {
        if (method != .string or !std.mem.eql(u8, method.string, "typed")) return null;
    }
    const questions = root.object.get("questions") orelse V.null;
    if (questions != .array or questions.array.items.len == 0) return .{ .path = "/questions", .message = "Expected a non-empty array of questions" };
    if (questions.array.items.len > 64) return null;
    for (questions.array.items, 0..) |question, n| {
        const base = try std.fmt.allocPrint(a, "/questions/{d}", .{n});
        if (question != .object) return .{ .path = base, .message = "Expected a question object" };
        for (question.object.keys(), question.object.values()) |field, value| {
            for ([_][]const u8{ "name", "type", "instructions", "choices", "levels", "embedding_options", "similarity_thresholds" }) |allowed| {
                if (std.mem.eql(u8, field, allowed)) break;
            } else return .{ .path = try fieldPath(a, base, field), .message = "Unknown question field" };
            if (err == error.ReservedExtractionMarker and value == .string) {
                if (@import("../pipelines/extraction_schema.zig").reservedMarker(value.string, true)) |marker|
                    return .{ .path = try fieldPath(a, base, field), .message = "Reserved GLiNER schema marker", .reserved = marker };
            }
        }
        for ([_][]const u8{ "name", "type", "instructions" }) |field| {
            const val = question.object.get(field) orelse V.null;
            if (val != .string or std.mem.trim(u8, val.string, " \r\t\n").len == 0)
                return .{ .path = try fieldPath(a, base, field), .message = "Expected a non-empty string" };
        }
        const kind = question.object.get("type").?.string;
        const choice = std.mem.eql(u8, kind, "choice") or std.mem.eql(u8, kind, "multi_choice");
        const score = std.mem.eql(u8, kind, "score");
        if (!choice and !score and !std.mem.eql(u8, kind, "predicate"))
            return .{ .path = try fieldPath(a, base, "type"), .message = "Unknown question type" };
        for ([_][]const u8{ "choices", "levels" }) |group| {
            const choices = std.mem.eql(u8, group, "choices");
            if (if (choices) !choice else !score) {
                if (question.object.contains(group)) return .{ .path = try fieldPath(a, base, group), .message = "Unexpected field for question type" };
                continue;
            }
            const options = question.object.get(group) orelse V.null;
            if (options != .array or options.array.items.len < 2) return .{ .path = try fieldPath(a, base, group), .message = "Expected at least two options" };
            if (options.array.items.len > 64) return null;
            const required = if (choices) "value" else "label";
            for (options.array.items, 0..) |option, j| {
                const path = try std.fmt.allocPrint(a, "{s}/{s}/{d}", .{ base, group, j });
                if (option != .object) return .{ .path = path, .message = if (choices) "Expected an object with a value field" else "Expected an object with a label field" };
                for (option.object.keys()) |field| {
                    if (std.mem.eql(u8, field, required) or std.mem.eql(u8, field, "description") or (choices and std.mem.eql(u8, field, "examples"))) continue;
                    return .{ .path = try fieldPath(a, path, field), .message = "Unknown option field" };
                }
                if (option.object.get("description")) |description| {
                    if (description != .string or std.mem.trim(u8, description.string, " \r\n\t").len == 0)
                        return .{ .path = try fieldPath(a, path, "description"), .message = "Expected a non-empty string" };
                }
                const label = option.object.get(required) orelse V.null;
                if (label != .string or std.mem.trim(u8, label.string, " \r\n\t").len == 0)
                    return .{ .path = try fieldPath(a, path, required), .message = "Expected a non-empty string" };
                if (err == error.UnsupportedDecideExamples and option.object.contains("examples")) {
                    const model = root.object.get("model") orelse return null;
                    return .{ .@"error" = "UNSUPPORTED_FEATURE", .path = try fieldPath(a, path, "examples"), .message = "This model does not support choice examples", .model = if (model == .string) model.string else null };
                }
                if (err == error.ReservedExtractionMarker) for (option.object.keys(), option.object.values()) |field, value| {
                    if (value == .string) if (@import("../pipelines/extraction_schema.zig").reservedMarker(value.string, true)) |marker|
                        return .{ .path = try fieldPath(a, path, field), .message = "Reserved GLiNER schema marker", .reserved = marker };
                };
            }
        }
    }
    return null;
}

test "decision diagnostics report schema paths without scanning input text" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const bytes =
        \\{"model":"trained","input":"(OK)","questions":[{"name":"vote","type":"choice","instructions":"Vote?","choices":[{"value":"yes","description":"yes (in favor)","examples":["yes"]},{"value":"no"}]}]}
    ;
    const marker = (try diagnose(arena.allocator(), bytes, error.ReservedExtractionMarker)).?;
    try std.testing.expectEqualStrings("/questions/0/choices/0/description", marker.path);
    try std.testing.expectEqualStrings("(", marker.reserved.?);
    try std.testing.expect(try diagnose(arena.allocator(), bytes, error.UnsupportedDecideModel) == null);
    const feature = (try diagnose(arena.allocator(), bytes, error.UnsupportedDecideExamples)).?;
    try std.testing.expectEqualStrings("UNSUPPORTED_FEATURE", feature.@"error");
    try std.testing.expectEqualStrings("/questions/0/choices/0/examples", feature.path);
}
