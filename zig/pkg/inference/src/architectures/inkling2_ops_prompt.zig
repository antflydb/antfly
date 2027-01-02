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

//! An Inkling 2 chat prompt (`inkling2_chat.Prompt`: text with images) as
//! decoder input rows, appended to an ops sequence in wide chunks: each
//! image through the ops vision tower (`inkling2_vision.zig` on `vision_encoder_ops.zig`), each
//! text run through its embedding rows, the whole prompt joined into one
//! row tensor and appended `chunk_rows` rows at a time
//! (`inkling2_ops.append`). Chunks cross text and image boundaries.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const chat = @import("inkling2_chat.zig");
const inkling2 = @import("inkling2_ops.zig");
const vision_ops = @import("inkling2_vision.zig");
const plan_mod = @import("../plan/root.zig");
const dspark = @import("inkling2_dspark_ops.zig");
const image_decode = @import("../pipelines/inkling2_image.zig");
const ComputeBackend = ops.ComputeBackend;
const CT = ops.CT;

pub const Timing = struct {
    /// Image decoding and the vision tower, ns.
    encode_ns: u64 = 0,
    /// Decoder appends, ns.
    append_ns: u64 = 0,
    image_rows: usize = 0,
    appends: usize = 0,
};

/// Every row of the prompt, BF16 `[prompt.count(), hidden]`. The caller
/// frees the rows on `cb`. Null rows when there are none.
fn promptRows(cb: *const ComputeBackend, plan: ?*plan_mod.PlanCompute, allocator: std.mem.Allocator, model: *const inkling2.Model, tower: ?*const vision_ops.Vision, towers: ?*vision_ops.TowerPlans, prompt: chat.Prompt, timing: *Timing) !?CT {
    var parts: std.ArrayList(CT) = .empty;
    defer {
        for (parts.items) |t| cb.free(t);
        parts.deinit(allocator);
    }
    var counts: std.ArrayList(u32) = .empty;
    defer counts.deinit(allocator);
    const tokens = struct {
        fn add(c: *const ComputeBackend, a: std.mem.Allocator, m: *const inkling2.Model, list: *std.ArrayList(CT), rows: *std.ArrayList(u32), ids: []const i32) !void {
            if (ids.len == 0) return;
            const unsigned = try a.alloc(u32, ids.len);
            defer a.free(unsigned);
            for (ids, unsigned) |id, *out| out.* = std.math.cast(u32, id) orelse return error.InvalidInkling2Token;
            try list.ensureUnusedCapacity(a, 1);
            try rows.append(a, @intCast(ids.len));
            list.appendAssumeCapacity(try inkling2.embedTokens(c, m, unsigned));
        }
    }.add;
    const clock = @import("antfly_platform").time;
    const previous_site = inkling2.memory_site.enterSite(.media_encoder);
    defer _ = inkling2.memory_site.enterSite(previous_site);
    for (prompt.media) |item| {
        try tokens(cb, allocator, model, &parts, &counts, item.prefix);
        const encode_started = clock.monotonicNs();
        const rgb = try image_decode.decodeRgb(allocator, item.image.bytes);
        defer rgb.deinit(allocator);
        if (rgb.width != item.image.width or rgb.height != item.image.height) return error.InvalidInkling2Image;
        const encoder = tower orelse return error.InvalidInkling2Image;
        const rows = if (plan) |p| try vision_ops.encodePlanned(cb, p, encoder, rgb.data, rgb.width, rgb.height) else try vision_ops.encode(cb, encoder, rgb.data, rgb.width, rgb.height);
        // Each image shape records its own tower plan. The caller's
        // `TowerPlans` keeps the last few shapes for replay; without one the
        // plan goes at once, keeping device memory at one image's
        // activations.
        if (plan) |p| {
            const key = vision_ops.planKey(rgb.width, rgb.height);
            if (towers) |kept| kept.touch(p, key) else p.forget(key);
        }
        // Under the stage profile, the tower's time is its device time.
        if (inkling2.Profile.on()) try cb.synchronize();
        timing.encode_ns += clock.monotonicNs() - encode_started;
        try parts.ensureUnusedCapacity(allocator, 1);
        parts.appendAssumeCapacity(rows);
        try counts.append(allocator, @intCast(item.image.rows()));
        timing.image_rows += item.image.rows();
    }
    try tokens(cb, allocator, model, &parts, &counts, prompt.suffix);
    if (parts.items.len == 0) return null;
    if (parts.items.len == 1) {
        const only = parts.items[0];
        parts.clearRetainingCapacity();
        return only;
    }
    return try inkling2.joinRows(cb, allocator, model, parts.items, counts.items);
}

/// Append the prompt to `seq` (empty) and return the logits after its last
/// token, F32 `[1, unpadded_vocab_size]` on `cb`. The prompt runs in
/// appends of up to `chunk_rows` rows (at most the sequence's
/// `max_append_rows`), and the last append's logits are the result. With
/// `plan`, appends and the tower run through it. With `draft` (a request
/// begun with feature planes of at least `chunk_rows` rows), every append
/// also captures the drafter's target features and stages them as its
/// context, the last token's with them. (The last token used to be a
/// decode step of its own, one more forward a request: about a decode step
/// of time-to-first-token.) With `between`, it runs before every append
/// and caps that append's rows.
pub fn prefill(cb: *const ComputeBackend, plan: ?*plan_mod.PlanCompute, allocator: std.mem.Allocator, model: *const inkling2.Model, tower: ?*const vision_ops.Vision, towers: ?*vision_ops.TowerPlans, seq: *inkling2.Sequence, prompt: chat.Prompt, chunk_rows: u32, timing: *Timing, draft: ?*dspark.Draft) !CT {
    return prefillBetween(cb, plan, allocator, model, tower, towers, seq, prompt, chunk_rows, timing, draft, null);
}

/// Called before each of a prompt's appends with the rows committed so
/// far; returns the most rows that append may take. A serving session uses
/// it to let other requests' decode steps run between appends.
pub const Between = struct {
    ctx: *anyopaque,
    func: *const fn (ctx: *anyopaque, committed: u32) anyerror!u32,
};

pub fn prefillBetween(cb: *const ComputeBackend, plan: ?*plan_mod.PlanCompute, allocator: std.mem.Allocator, model: *const inkling2.Model, tower: ?*const vision_ops.Vision, towers: ?*vision_ops.TowerPlans, seq: *inkling2.Sequence, prompt: chat.Prompt, chunk_rows: u32, timing: *Timing, draft: ?*dspark.Draft, between: ?Between) !CT {
    const clock = @import("antfly_platform").time;
    const chunk = @max(1, @min(chunk_rows, seq.max_append_rows));
    const previous_site = inkling2.memory_site.enterSite(.prompt_prefill);
    defer _ = inkling2.memory_site.enterSite(previous_site);
    if (try promptRows(cb, plan, allocator, model, tower, towers, prompt, timing)) |rows| {
        defer cb.free(rows);
        const total: u32 = @intCast(prompt.count());
        var final: ?CT = null;
        errdefer if (final) |t| cb.free(t);
        const hidden: usize = model.text.hidden_size;
        const started = clock.monotonicNs();
        defer timing.append_ns += clock.monotonicNs() - started;
        // Append widths recorded so far; each recording (and its device
        // arena) is released once the prompt is past it.
        var widths: [4]u32 = undefined;
        var width_count: usize = 0;
        defer if (plan) |p| for (widths[0..width_count]) |width| {
            p.forget(inkling2.appendKeyCapturing(width, true, draft != null));
            if (draft != null) p.forget(plan_mod.key("inkling2-dspark-context", &.{width}));
        };
        var offset: u32 = 0;
        while (offset < total) {
            const cap = if (between) |hook| @max(1, @min(chunk, try hook.func(hook.ctx, offset))) else chunk;
            const count = @min(cap, total - offset);
            if (std.mem.indexOfScalar(u32, widths[0..width_count], count) == null) {
                if (width_count == widths.len) {
                    // Forget the oldest width before recording another.
                    if (plan) |p| {
                        p.forget(inkling2.appendKeyCapturing(widths[0], true, draft != null));
                        if (draft != null) p.forget(plan_mod.key("inkling2-dspark-context", &.{widths[0]}));
                    }
                    std.mem.copyForwards(u32, widths[0 .. widths.len - 1], widths[1..]);
                    width_count -= 1;
                }
                widths[width_count] = count;
                width_count += 1;
            }
            const part = (try cb.elementView(&.{ .tensor = rows, .first = @as(usize, offset) * hidden, .rows = count, .cols = model.text.hidden_size })) orelse return error.UnsupportedOperation;
            defer cb.free(part);
            const input: inkling2.Input = .{ .rows = .{ .tensor = part, .count = count } };
            const features: ?*const inkling2.Features = if (draft) |d| &d.features.? else null;
            const logits = if (plan) |p| try inkling2.appendPlannedCapturing(cb, p, allocator, model, seq, input, features) else try inkling2.appendCapturing(cb, allocator, model, seq, input, features);
            if (offset + count >= total) final = logits else cb.free(logits);
            if (draft) |d| try d.stageContextOn(cb, plan, offset, count);
            offset += count;
            timing.appends += 1;
        }
        return final orelse error.InvalidInkling2Context;
    }
    // A prompt has at least one row.
    return error.InvalidInkling2Context;
}
