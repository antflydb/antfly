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
const A = std.mem.Allocator;
const V = std.json.Value;
const invalid = error.InvalidExtractionConfig;

pub const Gate = struct {
    model: []const u8,
    question: V,
    value: []const u8,
    min_probability: f64,
    pub fn accepts(self: Gate, a: A, raw: []const u8) !bool {
        const Response = struct { answers: []const struct { probabilities: []const struct { value: []const u8, probability: f64 } } };
        const result = try record_reader.parseFromSliceLeaky(Response, a, raw, .{ .ignore_unknown_fields = true });
        if (result.answers.len != 1) return error.InvalidDecisionResponse;
        for (result.answers[0].probabilities) |item| if (std.mem.eql(u8, item.value, self.value)) return item.probability >= self.min_probability;
        return error.InvalidDecisionResponse;
    }
};
pub const Plan = struct {
    split: enum { sentence, line },
    strip_prefix: []const u8 = "",
    gate: ?Gate = null,

    pub fn next(self: Plan, text: []const u8, cursor: *usize) ?usize {
        while (cursor.* < text.len) {
            var start = cursor.*;
            while (cursor.* < text.len) {
                const ch = text[cursor.*];
                cursor.* += 1;
                if (ch == '\n' or (self.split == .sentence and (ch == '.' or ch == '?' or ch == '!') and (cursor.* == text.len or std.ascii.isWhitespace(text[cursor.*])))) break;
            }
            while (start < cursor.* and std.ascii.isWhitespace(text[start])) start += 1;
            if (std.mem.startsWith(u8, text[start..cursor.*], self.strip_prefix)) start += self.strip_prefix.len;
            while (start < cursor.* and std.ascii.isWhitespace(text[start])) start += 1;
            if (start < cursor.*) return start;
        }
        return null;
    }
};

fn shift(a: A, obj: *V, start: usize, len: usize, base: usize, count: usize) !void {
    if (obj.* == .string) {
        obj.* = .{ .string = try std.fmt.allocPrint(a, "{d}/{s}", .{ start, obj.string }) };
        return;
    }
    if (obj.* != .object) return invalid;
    for ([_][]const u8{ "start", "end", "entity_index" }) |key| {
        const value = obj.object.getPtr(key) orelse continue;
        if (value.* == .null) continue;
        if (value.* != .integer or value.integer < 0) return invalid;
        const index = std.mem.eql(u8, key, "entity_index");
        if (if (index) value.integer >= count else value.integer > len) return invalid;
        value.integer += @intCast(if (index) base else start);
    }
    for ([_][]const u8{ "id", "local_id", "entity_id" }) |key| {
        const id = obj.object.getPtr(key) orelse continue;
        if (id.* != .string) return invalid;
        try shift(a, id, start, len, base, count);
    }
}

pub const Output = struct {
    entities: std.ArrayList(V) = .empty,
    relations: std.ArrayList(V) = .empty,

    pub fn append(self: *Output, a: A, raw: []const u8, start: usize, len: usize) !void {
        const Result = struct { entities: []V = &.{}, relations: []V = &.{}, offset_unit: []const u8 = "utf8_bytes" };
        const result = try record_reader.parseFromSliceLeaky(Result, a, raw, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
        if (!std.mem.eql(u8, result.offset_unit, "utf8_bytes")) return invalid;
        const base = self.entities.items.len;
        for (result.entities) |*entity| {
            if (entity.* != .object) return invalid;
            try shift(a, entity, start, len, base, result.entities.len);
            try annotate(a, entity, start, len);
            try self.entities.append(a, entity.*);
        }
        for (result.relations) |*relation| {
            if (relation.* != .object) return invalid;
            for ([_][]const u8{ "source", "target" }) |key| try shift(a, relation.object.getPtr(key) orelse return invalid, start, len, base, result.entities.len);
            try annotate(a, relation, start, len);
            try self.relations.append(a, relation.*);
        }
    }

    fn annotate(a: A, obj: *V, start: usize, len: usize) !void {
        try obj.object.put(a, "unit_start", .{ .integer = @intCast(start) });
        try obj.object.put(a, "unit_end", .{ .integer = @intCast(start + len) });
    }
};

test "unit extraction preserves byte offsets and remaps endpoints" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const text = "É. Chair: Ada!";
    const plan: Plan = .{ .split = .sentence, .strip_prefix = "Chair:" };
    var cursor: usize = 0;
    try std.testing.expectEqual(0, plan.next(text, &cursor).?);
    const start = plan.next(text, &cursor).?;
    try std.testing.expectEqualStrings("Ada!", text[start..cursor]);
    var output: Output = .{};
    const raw =
        \\{"entities":[{"id":"a","start":0,"end":3}],"relations":[{"source":"a","target":{"entity_index":0}}]}
    ;
    try output.append(a, raw, 0, 3);
    try output.append(a, raw, start, 4);
    try std.testing.expectEqual(@as(i64, @intCast(start)), output.entities.items[1].object.get("start").?.integer);
    try std.testing.expectEqual(1, output.relations.items[1].object.get("target").?.object.get("entity_index").?.integer);
    try std.testing.expectEqualStrings("11/a", output.relations.items[1].object.get("source").?.string);
}

test "unit decision gates compare the selected probability inclusively" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const gate: Gate = .{ .model = "test", .question = .null, .value = "yes", .min_probability = 0.4 };
    try std.testing.expect(try gate.accepts(a,
        \\{"answers":[{"choice":"no","probabilities":[{"value":"no","probability":0.6},{"value":"yes","probability":0.4}]}]}
    ));
    try std.testing.expect(!try gate.accepts(a,
        \\{"answers":[{"probabilities":[{"value":"yes","probability":0.3}]}]}
    ));
}
