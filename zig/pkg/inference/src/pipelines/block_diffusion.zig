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

// Request-local token decisions for the 256-position DiffusionGemma canvas.
// Intermediate canvas IDs never enter the encoder cache. The caller encodes
// the final argmax IDs once and supplies a fresh canvas for the next block.
const std = @import("std");

pub const model = @import("../architectures/diffusion_gemma.zig");

pub const canvas_length = 256;
pub const Tokens = [canvas_length]u32;
pub const Entropies = [canvas_length]f32;

/// Compute categorical statistics for one position. Reuse one vocabulary row
/// of scratch for the entire canvas. Keep the full self-conditioning tensor
/// in BF16, as the next decoder pass reads the processed logits at that dtype.
pub const Position = struct {
    argmax: u32,
    sampled: u32,
    entropy: f32,

    pub fn fromLogits(
        logits: []const f32,
        temperature_value: f32,
        uniform: f32,
        weights: []f32,
        conditioning: []u16,
    ) !Position {
        if (logits.len == 0 or logits.len > std.math.maxInt(u32) or weights.len != logits.len or
            conditioning.len != logits.len or !std.math.isFinite(temperature_value) or temperature_value <= 0 or
            !(uniform >= 0 and uniform < 1)) return error.InvalidSamplingParameters;
        var peak: f32 = -std.math.inf(f32);
        var best: u32 = 0;
        for (logits, weights, conditioning, 0..) |logit, *processed, *signal, index| {
            const value = logit / temperature_value;
            if (!std.math.isFinite(value)) return error.InvalidLogits;
            processed.* = value;
            const bits: u32 = @bitCast(value);
            signal.* = @truncate((bits +% 0x7fff +% ((bits >> 16) & 1)) >> 16);
            if (value > peak) {
                peak = value;
                best = @intCast(index);
            }
        }
        var sum: f64 = 0;
        var weighted_delta: f64 = 0;
        for (weights) |*weight| {
            const delta = weight.* - peak;
            weight.* = @exp(delta);
            sum += weight.*;
            if (weight.* > 0) weighted_delta += @as(f64, weight.*) * delta;
        }
        const threshold = uniform * sum;
        var cumulative: f64 = 0;
        for (weights, 0..) |weight, index| {
            cumulative += weight;
            if (cumulative > threshold) return .{
                .argmax = best,
                .sampled = @intCast(index),
                .entropy = @floatCast(@log(sum) - weighted_delta / sum),
            };
        }
        unreachable; // uniform < 1 and the peak contributes unit mass
    }
};

pub const Refinement = struct {
    previous_argmax: ?Tokens = null,
    completed_steps: u32 = 0,
    committed: bool = false,

    // Number of consecutive transitions with identical argmax IDs across
    // every position. Comparing this count also supports stability > 1.
    stable_transitions: u32 = 0,

    pub const Config = struct {
        max_steps: u32 = 48,
        entropy_bound: f32 = 0.1,
        confidence_threshold: f32 = 0.005,
        stability_threshold: u32 = 1,
        temperature_max: f32 = 0.8,
        temperature_min: f32 = 0.4,
    };

    pub fn temperature(self: Refinement, config: Config) f32 {
        const remaining: f32 = @floatFromInt(config.max_steps - self.completed_steps);
        return config.temperature_min + (config.temperature_max - config.temperature_min) *
            (remaining / @as(f32, @floatFromInt(config.max_steps)));
    }

    pub const Decision = enum { refine, commit };

    pub fn advance(
        self: *Refinement,
        config: Config,
        entropy: *const Entropies,
        argmax: *const Tokens,
        sampled: *const Tokens,
        noise: *const Tokens,
        canvas: *Tokens,
    ) !Decision {
        if (self.committed or self.completed_steps >= config.max_steps) return error.RefinementExhausted;
        var total: f64 = 0;
        var order: [canvas_length]u8 = undefined;
        for (entropy, &order, 0..) |value, *index, i| {
            if (!std.math.isFinite(value) or value < 0) return error.InvalidEntropy;
            index.* = @intCast(i);
            total += value;
        }
        self.stable_transitions = if (self.previous_argmax) |*prev|
            if (std.mem.eql(u32, prev, argmax)) self.stable_transitions + 1 else 0
        else
            0;
        self.previous_argmax = argmax.*;
        self.completed_steps += 1;
        if (self.completed_steps == config.max_steps or
            (self.stable_transitions >= config.stability_threshold and total / canvas_length < config.confidence_threshold))
        {
            self.committed = true;
            canvas.* = argmax.*;
            return .commit;
        }
        std.mem.sort(u8, &order, entropy, struct {
            fn less(values: *const Entropies, a: u8, b: u8) bool {
                return values[a] < values[b];
            }
        }.less);
        // The largest selected entropy is excluded from the cumulative bound.
        // Acceptance is recomputed from scratch on every pass.
        var cumulative: f64 = 0;
        for (order) |i| {
            cumulative += entropy[i];
            const others = @as(f32, @floatCast(cumulative)) - entropy[i];
            canvas[i] = if (others <= config.entropy_bound) sampled[i] else noise[i];
        }
        return .refine;
    }
};

pub const Pass = struct {
    entropy: Entropies,
    argmax: Tokens,
    sampled: Tokens,
    noise: Tokens,
};

pub const Generation = struct {
    emitted_tokens: usize = 0,
    committed_blocks: usize = 0,
    decoder_passes: usize = 0,
    reason: enum { length, eos } = .length,
};

/// The request owns its encoder cache and conditioning scratch until return.
/// encodePrompt may include projected media. Only encodeBlock extends that
/// cache after prefill. beginCanvas resets previous-pass conditioning.
pub fn generate(request: anytype, max_new_tokens: usize, eos_ids: []const u32, config: Refinement.Config) !Generation {
    if (config.max_steps == 0 or !std.math.isFinite(config.temperature_max) or
        !std.math.isFinite(config.temperature_min) or config.temperature_min <= 0 or
        config.temperature_max < config.temperature_min or !std.math.isFinite(config.entropy_bound) or
        config.entropy_bound < 0 or !std.math.isFinite(config.confidence_threshold) or
        config.confidence_threshold < 0) return error.InvalidSamplingParameters;
    var result: Generation = .{};
    try request.check();
    if (max_new_tokens == 0) return result;
    try request.encodePrompt();
    var canvas: Tokens = undefined;
    var pass: Pass = undefined;
    while (result.emitted_tokens < max_new_tokens) {
        try request.check();
        try request.beginCanvas(&canvas);
        var refinement: Refinement = .{};
        while (true) {
            try request.check();
            try request.decodePass(&canvas, refinement.temperature(config), &pass);
            result.decoder_passes += 1;
            if (try refinement.advance(config, &pass.entropy, &pass.argmax, &pass.sampled, &pass.noise, &canvas) == .commit) break;
        }
        try request.check();
        const remaining = max_new_tokens - result.emitted_tokens;
        var count: usize = @min(remaining, canvas_length);
        for (canvas[0..count], 0..) |token, i| {
            if (std.mem.indexOfScalar(u32, eos_ids, token) != null) {
                count = i;
                result.reason = .eos;
                break;
            }
        }
        if (count != 0) try request.emitCommitted(canvas[0..count]);
        result.emitted_tokens += count;
        result.committed_blocks += 1;
        if (result.reason == .eos or result.emitted_tokens == max_new_tokens) break;
        try request.check();
        try request.encodeBlock(&canvas);
    }
    return result;
}

test "generation encodes committed context once and only publishes final bounded tokens" {
    const Fixture = struct {
        prompt: bool = false,
        cached_blocks: usize = 0,
        canvases: usize = 0,
        passes: usize = 0,
        published: usize = 0,
        eos: bool = false,
        cancel: bool = false,

        fn check(self: *@This()) !void {
            if (self.cancel and self.passes == 1) return error.Cancelled;
        }
        fn encodePrompt(self: *@This()) !void {
            try std.testing.expect(!self.prompt);
            self.prompt = true;
        }
        fn beginCanvas(self: *@This(), canvas: *Tokens) !void {
            try std.testing.expect(self.prompt);
            try std.testing.expectEqual(self.canvases, self.cached_blocks);
            self.canvases += 1;
            canvas.* = @splat(0);
        }
        fn decodePass(self: *@This(), canvas: *const Tokens, _: f32, pass: *Pass) !void {
            try std.testing.expectEqual(self.cached_blocks * canvas_length, self.published);
            if (self.passes % 2 == 0) try std.testing.expectEqual(0, canvas[0]);
            self.passes += 1;
            const token: u32 = @intCast(10 + self.cached_blocks);
            pass.* = .{ .entropy = @splat(1), .argmax = @splat(token), .sampled = @splat(99), .noise = @splat(88) };
            if (self.eos and self.cached_blocks == 1) pass.argmax[2] = 3;
        }
        fn emitCommitted(self: *@This(), ids: []const u32) !void {
            for (ids) |id| try std.testing.expectEqual(10 + self.cached_blocks, id);
            self.published += ids.len;
        }
        fn encodeBlock(self: *@This(), ids: *const Tokens) !void {
            for (ids) |id| try std.testing.expectEqual(10 + self.cached_blocks, id);
            self.cached_blocks += 1;
            try std.testing.expectEqual(self.cached_blocks * canvas_length, self.published);
        }
    };
    const cfg: Refinement.Config = .{ .max_steps = 2 };
    var request: Fixture = .{};
    const two = try generate(&request, 512, &.{3}, cfg);
    try std.testing.expectEqual(512, two.emitted_tokens);
    try std.testing.expectEqual(4, two.decoder_passes);
    try std.testing.expectEqual(2, two.committed_blocks);
    try std.testing.expectEqual(1, request.cached_blocks);
    request = .{ .eos = true };
    const stopped = try generate(&request, 512, &.{ 1, 3 }, cfg);
    try std.testing.expectEqual(.eos, stopped.reason);
    try std.testing.expectEqual(258, request.published);
    request = .{};
    try std.testing.expectEqual(1, (try generate(&request, 1, &.{}, cfg)).emitted_tokens);
    try std.testing.expectEqual(0, request.cached_blocks);
    request = .{ .cancel = true };
    try std.testing.expectError(error.Cancelled, generate(&request, 512, &.{}, cfg));
    try std.testing.expectEqual(0, request.published);
    try std.testing.expectEqual(0, request.cached_blocks);
}

test "entropy bound, stability and final argmax govern canvas refinement" {
    const sampled = @as(Tokens, @splat(10));
    const noise = @as(Tokens, @splat(20));
    const argmax = @as(Tokens, @splat(30));
    var entropies = @as(Entropies, @splat(2));
    entropies[73] = 0.0625;
    entropies[22] = 0.125;
    var canvas: Tokens = undefined;
    var state: Refinement = .{};
    const config: Refinement.Config = .{ .stability_threshold = 2 };
    try std.testing.expectApproxEqAbs(@as(f32, 0.8), state.temperature(config), 0.00001);
    try std.testing.expectEqual(.refine, try state.advance(config, &entropies, &argmax, &sampled, &noise, &canvas));
    for (canvas, 0..) |token, i| try std.testing.expectEqual(if (i == 73 or i == 22) sampled[i] else noise[i], token);
    entropies = @splat(0);
    try std.testing.expectEqual(.refine, try state.advance(config, &entropies, &argmax, &sampled, &noise, &canvas));
    try std.testing.expectEqual(.commit, try state.advance(config, &entropies, &argmax, &sampled, &noise, &canvas));
    try std.testing.expectEqualSlices(u32, &argmax, &canvas);
    try std.testing.expectError(error.RefinementExhausted, state.advance(config, &entropies, &argmax, &sampled, &noise, &canvas));
}

test "step limit commits even with high entropy and invalid entropies do not advance" {
    const ids = @as(Tokens, @splat(8));
    const noise = @as(Tokens, @splat(22));
    var entropy = @as(Entropies, @splat(3));
    var canvas: Tokens = undefined;
    var state: Refinement = .{};
    const config: Refinement.Config = .{ .max_steps = 1 };
    entropy[10] = std.math.nan(f32);
    try std.testing.expectError(error.InvalidEntropy, state.advance(config, &entropy, &ids, &ids, &noise, &canvas));
    try std.testing.expectEqual(0, state.completed_steps);
    entropy[10] = 3;
    try std.testing.expectEqual(.commit, try state.advance(config, &entropy, &ids, &ids, &noise, &canvas));
    try std.testing.expectEqualSlices(u32, &ids, &canvas);
    try std.testing.expectError(error.RefinementExhausted, state.advance(config, &entropy, &ids, &ids, &noise, &canvas));
}

test "canvas sampling keeps scaled BF16 conditioning and samples the categorical CDF" {
    var scratch: [3]f32 = undefined;
    var signal: [3]u16 = undefined;
    const logits = [_]f32{ 0, 1, 1 };
    const result = try Position.fromLogits(&logits, 0.5, 0.75, &scratch, &signal);
    try std.testing.expectEqual(1, result.argmax);
    try std.testing.expectEqual(2, result.sampled);
    try std.testing.expectApproxEqAbs(@as(f32, 0.88538155), result.entropy, 1e-6);
    try std.testing.expectEqualSlices(u16, &.{ 0, 0x4000, 0x4000 }, &signal);
}
