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
const Allocator = std.mem.Allocator;

const ExecutionModelName = @import("../types.zig").ExecutionModelName;

pub const ExecutionPolicy = struct {
    ocr_reader_model: ?ExecutionModelName = null,
    ocr_recovery_model: ?ExecutionModelName = null,
    ocr_detector_model: ?ExecutionModelName = null,
    invocation_model: ?ExecutionModelName = null,
    model_generation: ?u64 = null,
    max_encoded_bytes_per_attachment: ?usize = null,
    max_output_tokens_per_item: ?u32 = null,
    batch_items: ?usize = null,
    batch_bytes: ?usize = null,
    max_document_pages: ?usize = null,
    max_ocr_recovery_regions: ?u8 = null,
};

const model_fields = .{ "ocr_reader_model", "ocr_recovery_model", "ocr_detector_model", "invocation_model" };

/// Validated execution JSON only has numeric budgets and model names.
/// The catalog writer omits absent names. Decode escaped legacy keys on
/// the slow path and fail closed if their reader requirement is unknown.
pub fn requiresModelReader(a: Allocator, raw: []const u8) bool {
    if (raw.len == 0) return false;
    if (std.mem.indexOfScalar(u8, raw, '\\') != null) {
        const policy = parseExecutionPolicyJson(a, raw) catch return true;
        inline for (model_fields) |field| if (@field(policy, field) != null) return true;
        return policy.model_generation != null;
    }
    return std.mem.indexOf(u8, raw, "_model\"") != null or std.mem.indexOf(u8, raw, "\"model_generation\"") != null;
}

fn modelField(policy: *ExecutionPolicy, key: []const u8) ?*?ExecutionModelName {
    inline for (model_fields) |field| {
        if (std.mem.eql(u8, key, field)) return &@field(policy, field);
    }
    return null;
}

pub fn parseExecutionPolicyJson(alloc: Allocator, execution_json: []const u8) !ExecutionPolicy {
    if (execution_json.len == 0) return .{};
    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, execution_json, .{});
    defer parsed.deinit();
    return try parseExecutionPolicyValue(parsed.value);
}

pub fn parseExecutionPolicyValue(value: std.json.Value) !ExecutionPolicy {
    if (value != .object) return error.InvalidEnrichmentExecutionConfig;
    var out = ExecutionPolicy{};
    var iter = value.object.iterator();
    while (iter.next()) |entry| {
        if (modelField(&out, entry.key_ptr.*)) |dest| {
            const raw = entry.value_ptr.*;
            if (raw != .string or !@import("../../../common/model_replacement.zig").validName(raw.string)) return error.InvalidEnrichmentExecutionConfig;
            dest.* = ExecutionModelName.init(raw.string);
        } else if (std.mem.eql(u8, entry.key_ptr.*, "model_generation")) {
            const number = entry.value_ptr.*;
            if (number != .integer or number.integer <= 0) return error.InvalidEnrichmentExecutionConfig;
            out.model_generation = @intCast(number.integer);
        } else if (std.mem.eql(u8, entry.key_ptr.*, "max_output_tokens_per_item")) {
            if (entry.value_ptr.* == .null) continue;
            out.max_output_tokens_per_item = std.math.cast(u32, try parsePositiveExecutionInteger(entry.value_ptr.*)) orelse return error.InvalidEnrichmentExecutionConfig;
        } else if (std.mem.eql(u8, entry.key_ptr.*, "max_encoded_bytes_per_attachment")) {
            if (entry.value_ptr.* == .null) continue;
            out.max_encoded_bytes_per_attachment = try parsePositiveExecutionInteger(entry.value_ptr.*);
        } else if (std.mem.eql(u8, entry.key_ptr.*, "max_ocr_recovery_regions")) {
            if (entry.value_ptr.* == .null) continue;
            const limit = try parsePositiveExecutionInteger(entry.value_ptr.*);
            out.max_ocr_recovery_regions = try validateOcrRecoveryLimit(limit);
        } else if (std.mem.eql(u8, entry.key_ptr.*, "batch_items")) {
            if (entry.value_ptr.* == .null) continue;
            out.batch_items = try parsePositiveExecutionInteger(entry.value_ptr.*);
        } else if (std.mem.eql(u8, entry.key_ptr.*, "batch_bytes")) {
            if (entry.value_ptr.* == .null) continue;
            out.batch_bytes = try parsePositiveExecutionInteger(entry.value_ptr.*);
        } else if (std.mem.eql(u8, entry.key_ptr.*, "max_document_pages")) {
            if (entry.value_ptr.* == .null) continue;
            out.max_document_pages = try parsePositiveExecutionInteger(entry.value_ptr.*);
        } else {
            return error.InvalidEnrichmentExecutionConfig;
        }
    }
    return out;
}

pub fn validateOcrRecoveryLimit(limit: usize) !u8 {
    if (limit == 0 or limit > @import("ocr_region_recovery.zig").max_regions) return error.InvalidEnrichmentExecutionConfig;
    return @intCast(limit);
}

fn parsePositiveExecutionInteger(value: std.json.Value) !usize {
    const raw = switch (value) {
        .integer => |n| n,
        else => return error.InvalidEnrichmentExecutionConfig,
    };
    if (raw <= 0) return error.InvalidEnrichmentExecutionConfig;
    return std.math.cast(usize, raw) orelse error.InvalidEnrichmentExecutionConfig;
}

pub fn executionBatchItemsOrDefault(alloc: Allocator, execution_json: []const u8, default_value: usize) usize {
    const policy = parseExecutionPolicyJson(alloc, execution_json) catch return default_value;
    return policy.batch_items orelse default_value;
}

pub fn executionBatchBytesOrDefault(alloc: Allocator, execution_json: []const u8, default_value: usize) usize {
    const policy = parseExecutionPolicyJson(alloc, execution_json) catch return default_value;
    return policy.batch_bytes orelse default_value;
}

test "execution policy admits a positive PDF document page ceiling" {
    const policy = try parseExecutionPolicyJson(
        std.testing.allocator,
        "{\"batch_items\":4,\"batch_bytes\":1024,\"max_document_pages\":200}",
    );
    try std.testing.expectEqual(@as(?usize, 200), policy.max_document_pages);
    try std.testing.expectError(
        error.InvalidEnrichmentExecutionConfig,
        parseExecutionPolicyJson(std.testing.allocator, "{\"max_document_pages\":0}"),
    );
}

/// Materialize an invocation-only generation budget. The caller retains the
/// original producer JSON for fingerprints; this allocation is never a recipe.
pub fn withGenerationBudgetAlloc(alloc: Allocator, config_json: []const u8, execution_json: []const u8) !?[]u8 {
    return withOutputTokenBudgetAlloc(alloc, config_json, (try parseExecutionPolicyJson(alloc, execution_json)).max_output_tokens_per_item);
}

pub const OutputAdapter = enum {
    reader,
    generator,

    /// Match generatorConfigFromValue in generating/producer_config.zig.
    /// Only a generator producer can contain a nested dispatch adapter.
    pub fn nested(self: OutputAdapter, config: *std.json.Value) ?*std.json.Value {
        if (self != .generator or config.* != .object) return null;
        return config.object.getPtr("generator");
    }

    pub fn target(self: OutputAdapter, config: *std.json.Value) *std.json.Value {
        return self.nested(config) orelse config;
    }

    /// Apply before taking any model pointer since a put can grow the object.
    /// Readers only consume max_tokens. They also accept unknown provider
    /// options, so the presence of a generator field cannot select the adapter.
    pub fn setBudget(self: OutputAdapter, arena: Allocator, adapter: *std.json.Value, budget: u32) !void {
        if (adapter.* != .object) return error.InvalidEnrichmentExecutionConfig;
        if (self == .generator) {
            // OpenAI forbids sending both token fields.
            if (adapter.object.getPtr("max_completion_tokens")) |completion| {
                if (completion.* != .null) {
                    completion.* = .{ .integer = budget };
                    return;
                }
            }
        }
        try adapter.object.put(arena, "max_tokens", .{ .integer = budget });
    }

    pub fn withBudgetAlloc(self: OutputAdapter, alloc: Allocator, config_json: []const u8, max_tokens: ?u32) !?[]u8 {
        const budget = max_tokens orelse return null;
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, config_json, .{ .parse_numbers = false });
        defer parsed.deinit();
        try self.setBudget(parsed.arena.allocator(), self.target(&parsed.value), budget);
        return try std.json.Stringify.valueAlloc(alloc, parsed.value, .{});
    }
};

pub fn withOutputTokenBudgetAlloc(alloc: Allocator, config_json: []const u8, max_tokens: ?u32) !?[]u8 {
    return OutputAdapter.generator.withBudgetAlloc(alloc, config_json, max_tokens);
}

test "execution output budget overrides only invocation configuration" {
    const a = std.testing.allocator;
    const recipe = "{\"provider\":\"antfly\",\"model\":\"reader@revision\",\"max_tokens\":512}";
    const invocation = (try withGenerationBudgetAlloc(a, recipe, "{\"max_output_tokens_per_item\":8192}")).?;
    defer a.free(invocation);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, invocation, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(i64, 8192), parsed.value.object.get("max_tokens").?.integer);
    try std.testing.expect(std.mem.indexOf(u8, recipe, "512") != null);
    try std.testing.expectEqual(@as(?[]u8, null), try withGenerationBudgetAlloc(a, recipe, "{}"));
    inline for (.{ "{\"max_output_tokens_per_item\":0}", "{\"max_output_tokens_per_item\":-1}", "{\"max_output_tokens_per_item\":4294967296}" }) |invalid|
        try std.testing.expectError(error.InvalidEnrichmentExecutionConfig, parseExecutionPolicyJson(a, invalid));
}

test "region recovery execution policy is opt-in and bounded" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?u8, null), (try parseExecutionPolicyJson(a, "{}")).max_ocr_recovery_regions);
    try std.testing.expectEqual(@as(?u8, 8), (try parseExecutionPolicyJson(a, "{\"max_ocr_recovery_regions\":8}")).max_ocr_recovery_regions);
    inline for (.{ "{\"max_ocr_recovery_regions\":0}", "{\"max_ocr_recovery_regions\":9}", "{\"max_ocr_recovery_regions\":1.5}" }) |invalid|
        try std.testing.expectError(error.InvalidEnrichmentExecutionConfig, parseExecutionPolicyJson(a, invalid));
}

test "content aware OCR reader floor recognizes encoded model keys but ignores ordinary budgets" {
    try std.testing.expect(!requiresModelReader(std.testing.allocator, "{\"batch_i\\u0074ems\":3}"));
    try std.testing.expect(!requiresModelReader(std.testing.allocator, "{\"max_output_tokens_per_item\":42}"));
    try std.testing.expect(requiresModelReader(std.testing.allocator, "{\"model_generation\":2}"));
    try std.testing.expect(requiresModelReader(std.testing.allocator, "{\"model_gener\\u0061tion\":2}"));
    try std.testing.expectError(error.InvalidEnrichmentExecutionConfig, parseExecutionPolicyJson(std.testing.allocator, "{\"model_generation\":0}"));
    try std.testing.expect(requiresModelReader(std.testing.allocator, "{\"invocation_m\\u006fdel\":\"new\"}"));
    try std.testing.expect(requiresModelReader(std.testing.allocator, "{\"ocr_reader_model\":\"new\"}"));
}
