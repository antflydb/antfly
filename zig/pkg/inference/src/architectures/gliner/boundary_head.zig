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

//! GLiNER2.5 boundary head admission: its limits and the padded-geometry
//! plan (`planShape`) that serving, PJRT and browser requests check before
//! the planned boundary forward (`boundary_device.zig`) runs, and the span
//! routes the task decoders hand to it.

const std = @import("std");
const boundary = @import("../../models/gliner_boundary.zig");
const primitives = @import("boundary_ops.zig");

pub const Limits = struct {
    max_batch: usize = 8,
    /// Total routed words, including synthetic enum choices. The engine
    /// independently applies config.max_len to body words before that prefix.
    max_text_words: usize = 8192,
    max_queries: usize = 256,
    max_explicit_candidates: usize = 4096,
    /// Bounds retained host intermediates. Caller admission must independently
    /// reserve backend compute workspace and model-weight residency.
    max_intermediate_bytes: usize = 256 * 1024 * 1024,
    max_pool_pair_elements: usize = 1024 * 1024,
};

/// Head admission needs only padded geometry, not encoder tensors.
pub const Shape = struct { batch: usize, text_length: usize, queries: usize };
pub const Plan = struct { intermediate_bytes: usize };

const Charges = struct {
    bytes: usize = 0,
    limit: usize,
    fn add(self: *Charges, comptime T: type, elements: usize) !void {
        const size = std.math.mul(usize, @sizeOf(T), elements) catch return error.ResourceLimitExceeded;
        const next = std.math.add(usize, self.bytes, size) catch return error.ResourceLimitExceeded;
        if (next > self.limit) return error.ResourceLimitExceeded;
        self.bytes = next;
    }
    fn floats(self: *Charges, dimensions: []const usize) !void {
        var elements: usize = 1;
        for (dimensions) |value| elements = try product(elements, value);
        try self.add(f32, elements);
    }
};

/// Cumulative host intermediate charges of the head, including optional
/// content/record/count/abstention paths. Shared-pool scratch has its own cap.
/// No allocations, model reads, or backend dispatch occur during planning.
pub fn planShape(config: *const boundary.Config, shape: Shape, limits: Limits) !Plan {
    return planShapeChecked(config, shape, limits) catch |err| switch (err) {
        error.Overflow => error.ResourceLimitExceeded,
        else => err,
    };
}

fn planShapeChecked(config: *const boundary.Config, shape: Shape, limits: Limits) !Plan {
    try validateShape(config, shape, limits);
    const settings = config.head;
    const b = shape.batch;
    const l = shape.text_length;
    const q = shape.queries;
    const n = try std.math.add(usize, l, 1);
    const h: usize = config.encoder.hidden_size;
    const d: usize = settings.boundary_dim;
    const p: usize = settings.pair_dim;
    const rows = try product(b, n);
    const words = try product(b, l);
    const bq = try product(b, q);
    const bc = try product(b, settings.pool_size);
    const scores = try product(bc, q);
    var charges = Charges{ .limit = limits.max_intermediate_bytes };
    // Boundary encoding: BOS/EOS, left/right states, and projections.
    try charges.floats(&.{ 2, h });
    try charges.floats(&.{ 2, rows, h });
    try charges.add(bool, rows);
    try charges.add(usize, b);
    try charges.floats(&.{ 6, rows, d });
    try charges.floats(&.{ settings.boundary_attention_layers, 9, rows, d });
    const ffn: usize = @intFromFloat(@as(f64, @floatFromInt(d)) * settings.boundary_ffn_multiplier);
    try charges.floats(&.{ settings.boundary_refinement_layers, rows, try std.math.add(usize, try product(2, d), try product(3, ffn)) });
    // Marginal boundary/text/query projections and logits/prefix storage.
    try charges.floats(&.{ 2, rows, d });
    try charges.floats(&.{ 3, bq, d });
    try charges.floats(&.{ words, d });
    try charges.floats(&.{ 3, bq, n });
    try charges.floats(&.{ bq, l });
    try charges.add(bool, try product(bq, l));
    try charges.floats(&.{bq});
    // Pool projections, retained proposals, and the primitive's scratch cap.
    try charges.floats(&.{ 2, rows, d });
    try charges.add(primitives.Span, bc);
    try charges.add(bool, bc);
    try charges.floats(&.{ 2, bc });
    const k = @min(n, settings.pool_boundary_top_k);
    const pairs = try product(k, k);
    const entries = try std.math.add(usize, try product(q, @min(settings.min_pool_per_query, pairs)), pairs);
    if (pairs > limits.max_pool_pair_elements or entries > limits.max_pool_pair_elements) return error.ResourceLimitExceeded;
    // Shared scorer: projections, priors, candidate features and FiLM scores.
    try charges.floats(&.{ 2, rows, p });
    try charges.floats(&.{ 3, bc });
    try charges.floats(&.{ 4, bc, p });
    if (settings.enable_span_content) {
        const content: usize = settings.content_dim;
        try charges.floats(&.{ words, content });
        try charges.floats(&.{ b, n, content });
        try charges.floats(&.{ 2, bc, content });
        try charges.floats(&.{ bc, p });
    }
    try charges.floats(&.{ 3, bq, p });
    try charges.floats(&.{ scores, try std.math.add(usize, p, 130) });
    if (settings.enable_records) {
        try charges.floats(&.{ 2, bc, d });
        try charges.floats(&.{ bc, h });
    }
    if (settings.enable_abstention) try charges.floats(&.{bq});
    if (settings.enable_count_head) try charges.floats(&.{bq});
    return .{ .intermediate_bytes = charges.bytes };
}

pub const SignedSpan = struct { start: i64, end: i64 };

pub const ExplicitInput = struct {
    capacity: usize,
    indices: []const SignedSpan, // [B,Q,C]
    valid_mask: ?[]const bool = null,
};

fn product(a: usize, b: usize) !usize {
    return std.math.mul(usize, a, b);
}

fn validateShape(config: *const boundary.Config, input: Shape, limits: Limits) !void {
    try config.head.validate();
    if (config.version != boundary.config_version or config.architecture_version != boundary.architecture_version)
        return error.UnsupportedGlinerBoundaryVersion;
    if (config.head.candidate_pool != .shared or config.head.content_soft_max_pool or
        config.head.candidate_attention_layers != 0 or config.head.query_attention_layers != 0)
        return error.UnsupportedGlinerBoundaryConfiguration;
    if (input.batch == 0 or input.queries == 0 or config.encoder.hidden_size == 0) return error.InvalidInputShape;
    if (input.batch > limits.max_batch or input.queries > limits.max_queries or input.text_length > limits.max_text_words)
        return error.ResourceLimitExceeded;
}

test "boundary head scalar admission checks exact and pool limits" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    const fixtures = @import("boundary_parity_test.zig");
    const config_bytes = try fixtures.fixtureBytes(a, "models/base/config.json");
    defer a.free(config_bytes);
    const encoder_bytes = try fixtures.fixtureBytes(a, "models/base/encoder_config.json");
    defer a.free(encoder_bytes);
    const config = try boundary.parseConfig(a, config_bytes, encoder_bytes);
    const shape = Shape{ .batch = 2, .text_length = 4096, .queries = 1 };
    const planned = try planShape(&config, shape, .{});
    try std.testing.expect(planned.intermediate_bytes <= (Limits{}).max_intermediate_bytes);
    _ = try planShape(&config, shape, .{ .max_intermediate_bytes = planned.intermediate_bytes });
    try std.testing.expectError(error.ResourceLimitExceeded, planShape(&config, shape, .{ .max_intermediate_bytes = planned.intermediate_bytes - 1 }));
    try std.testing.expectError(error.ResourceLimitExceeded, planShape(&config, shape, .{ .max_pool_pair_elements = 1023 }));
    try std.testing.expectError(error.ResourceLimitExceeded, planShape(&config, .{ .batch = 4, .text_length = 4096, .queries = 1 }, .{}));
    try std.testing.expectError(error.ResourceLimitExceeded, planShape(&config, .{ .batch = std.math.maxInt(usize), .text_length = 4096, .queries = 1 }, .{}));
}

const built_architectures = @import("../../architectures/built.zig");
