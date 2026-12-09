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
const EagerGemmRows = @import("../ops/cuda/recurrent_device_policy.zig").EagerGemmRows;

/// Retain two stream-ordered working sets, but only for pages that can actually
/// join the admitted cohort. The epoch owns the resulting high-water lease;
/// departing pages never shrink it while queued work or cached buffers exist.
pub const Decoder = struct {
    per_item: usize = 0,
    decode_row_bytes: usize = 0,
    packed_mixed: bool = false,
    verified_attention_per_page: usize = 0,
    scheduled_query_rows: usize = std.math.maxInt(usize),
    // Nonzero only for the optional eager CUDA padded BF16 GEMM. A partially
    // consumed prefix can reach a bucket even if its original prompt was long.
    bucket_query_rows: usize = 0,
    // Bytes for one physical vocabulary row.
    head: usize = 0,
    max_items: usize = 1,
    max_decode_rows: usize = 1,

    pub fn forPrefill(working_bytes: usize, working_rows: usize, max_decode_rows: usize, logits_bytes: usize, max_items: usize, packed_mixed: bool, bucket_gemm: bool) !Decoder {
        const per_item = try std.math.mul(usize, 2, working_bytes);
        const row_bytes = if (max_decode_rows > 1 or bucket_gemm)
            try std.math.divCeil(usize, per_item, @max(1, working_rows))
        else
            0;
        return .{
            .per_item = per_item,
            .decode_row_bytes = row_bytes,
            .packed_mixed = packed_mixed,
            .bucket_query_rows = if (bucket_gemm) @max(1, working_rows) else 0,
            .head = logits_bytes,
            .max_items = max_items,
            .max_decode_rows = max_decode_rows,
        };
    }

    pub fn requiredBytes(self: Decoder, active_pages: usize) !usize {
        if (active_pages == 0 or self.max_items == 0 or self.max_decode_rows == 0) return error.ResourceLimitExceeded;
        const items = @min(active_pages, self.max_items);
        const decode_rows = @min(active_pages, self.max_decode_rows);
        // One claim per page. Replacing a prefix by one decode row never
        // increases its working bytes, so the peak uses every eligible prefix.
        const peers = if (self.packed_mixed) decode_rows -| items else 0;
        const prefix_bytes = try std.math.mul(usize, self.per_item, items);
        var mixed_bytes = try std.math.add(usize, prefix_bytes, try std.math.mul(usize, self.decode_row_bytes, peers));
        if (self.scheduled_query_rows != std.math.maxInt(usize) and self.decode_row_bytes != 0) {
            // claimStep admits an oversized leader alone. Otherwise the sum
            // of all prefix and decode rows is bounded by the scheduler.
            // Keep both working sets of page-local vocabulary scratch even
            // for a short chunk. The physical batch head is additional below.
            const row_bytes = self.scheduled_query_rows *| self.decode_row_bytes;
            const per_page_logits = @max(items, decode_rows) *| self.head *| 2;
            mixed_bytes = @min(mixed_bytes, @max(self.per_item, row_bytes +| per_page_logits));
        }
        const decode_bytes = try std.math.mul(usize, self.decode_row_bytes, decode_rows);
        var working = @max(mixed_bytes, decode_bytes);
        const head_rows = if (self.bucket_query_rows != 0) blk: {
            // Dense heads emit one row per selected page, even when projections
            // use a longer packed prefix. Their backing buffer uses the eager
            // physical GEMM width. Graph and fused heads may use fewer bytes.
            const query_limit = @max(decode_rows, items *| self.bucket_query_rows +| peers);
            const pad = EagerGemmRows.maxPadding(query_limit);
            working = try std.math.add(usize, working, try std.math.mul(usize, self.decode_row_bytes, pad));
            break :blk EagerGemmRows.physical(decode_rows);
        } else decode_rows;
        const ordinary = try std.math.add(usize, working, try std.math.mul(usize, self.head, head_rows));
        if (self.verified_attention_per_page == 0) return ordinary;
        // Both positions are live together. Wider epochs can still form a
        // claim of at most max_pages and must preserve that peak.
        const pages: usize = @min(decode_rows, @import("../ops/cuda/paged_attention_bf16.zig").max_verified_pair_pages);
        const pair_rows = 2 * pages;
        const physical_rows = if (self.bucket_query_rows != 0) EagerGemmRows.physical(pair_rows) else pair_rows;
        const head_bytes = try std.math.mul(usize, self.head, physical_rows);
        const attention_bytes = try std.math.mul(usize, self.verified_attention_per_page, pages);
        const pair_working = try std.math.add(usize, try std.math.mul(usize, self.decode_row_bytes, physical_rows), @max(head_bytes, attention_bytes));
        return @max(ordinary, pair_working);
    }

    pub fn peak(self: Decoder, active_pages: usize) !usize {
        const target = try self.requiredBytes(active_pages);
        // CUDA scratch buffers grow to the requested size; a second geometric
        // lease rounding is unnecessary. Keep a device-page alignment margin.
        return (try std.math.add(usize, target, 65535)) & ~@as(usize, 65535);
    }

    pub fn merge(self: Decoder, next: Decoder) !Decoder {
        if (self.max_items != next.max_items or self.max_decode_rows != next.max_decode_rows) return error.InvalidBatchDecodeState;
        return .{
            .per_item = @max(self.per_item, next.per_item),
            .decode_row_bytes = @max(self.decode_row_bytes, next.decode_row_bytes),
            .packed_mixed = self.packed_mixed or next.packed_mixed,
            .verified_attention_per_page = @max(self.verified_attention_per_page, next.verified_attention_per_page),
            .scheduled_query_rows = @max(self.scheduled_query_rows, next.scheduled_query_rows),
            .bucket_query_rows = @max(self.bucket_query_rows, next.bucket_query_rows),
            .head = @max(self.head, next.head),
            .max_items = self.max_items,
            .max_decode_rows = self.max_decode_rows,
        };
    }
};

/// A wide page can leave its packed QKV banks alive while a narrower page
/// uses more blocks in one frame. Both maxima coexist on one Metal runtime.
pub const MetalVisionPeak = struct {
    bank_bytes: usize = 0,
    frame_bytes: usize = 0,

    pub fn including(self: @This(), total_bytes: usize, bank_bytes: usize) !@This() {
        const frame_bytes = std.math.sub(usize, total_bytes, bank_bytes) catch return error.InvalidVisionWorkspace;
        return .{ .bank_bytes = @max(self.bank_bytes, bank_bytes), .frame_bytes = @max(self.frame_bytes, frame_bytes) };
    }

    pub fn bytes(self: @This()) !usize {
        return std.math.add(usize, self.bank_bytes, self.frame_bytes);
    }
};

test "Metal reader epoch retains wider packed banks across narrower grouped vision frames" {
    var peak = MetalVisionPeak{};
    peak = try peak.including(1050, 200); // full-width page with one block
    try std.testing.expectEqual(@as(usize, 1050), try peak.bytes());
    peak = try peak.including(1030, 100); // narrower page with three blocks
    try std.testing.expectEqual(@as(usize, 1130), try peak.bytes());
    const unchanged = try peak.including(100, 40);
    try std.testing.expectEqualDeep(peak, unchanged);
    try std.testing.expectError(error.InvalidVisionWorkspace, peak.including(10, 20));
}

pub fn batchPeak(per_item: usize, active_pages: usize, max_items: usize) !usize {
    if (active_pages == 0 or max_items == 0) return error.ResourceLimitExceeded;
    return std.math.mul(usize, per_item, @min(active_pages, max_items));
}

test "reader workspace grows with available cohort and preserves both queued sets" {
    const plan = Decoder{ .per_item = 2 * 100 * 1024 * 1024, .head = 64 * 1024 * 1024, .max_items = 4 };
    try std.testing.expectEqual(@as(usize, 264 * 1024 * 1024), try plan.peak(1));
    try std.testing.expectEqual(@as(usize, 864 * 1024 * 1024), try plan.peak(4));
    try std.testing.expectEqual(try plan.peak(4), try plan.peak(64));
    const grown = try plan.merge(.{ .per_item = 400 * 1024 * 1024, .head = 32 * 1024 * 1024, .max_items = 4 });
    try std.testing.expect(grown.head == plan.head and grown.per_item > plan.per_item);
    try std.testing.expectEqual(@as(usize, 2 * 123), try batchPeak(123, 2, 8));
    try std.testing.expectError(error.Overflow, (Decoder{ .per_item = std.math.maxInt(usize), .max_items = 4 }).peak(4));

    const short = try Decoder.forPrefill(129, 2, 4, 12, 4, true, false);
    const long = try Decoder.forPrefill(240, 8, 4, 16, 4, true, false);
    const mixed = try short.merge(long);
    try std.testing.expectEqual(@as(usize, 129), mixed.decode_row_bytes);
    try std.testing.expectEqual(@as(usize, 496), try mixed.requiredBytes(1));
    try std.testing.expectEqual(@as(usize, 992), try mixed.requiredBytes(2));
    try std.testing.expectEqual(@as(usize, 1984), try mixed.requiredBytes(4));
    try std.testing.expectEqual(try mixed.requiredBytes(4), try mixed.requiredBytes(128));
}

test "reader admission funds one vocabulary row per live decoder page" {
    const logits = 248320 * @sizeOf(f32);
    const working = 16 * 1024 * 1024;
    const width = 128;
    const plan = try Decoder.forPrefill(working, 256, width, logits, 16, true, false);
    try std.testing.expectEqual(2 * working + logits, try plan.requiredBytes(1));
    const two = 4 * working + 2 * logits;
    try std.testing.expectEqual(two, try plan.requiredBytes(2));
    const full = 16 * 2 * working + width * logits + (width - 16) * 2 * working / 256;
    try std.testing.expectEqual(full, try plan.requiredBytes(width));
    try std.testing.expectEqual(full, try plan.requiredBytes(256));
}

test "scheduled CUDA decoder scratch bounds dense prefixes by actual packed query rows" {
    const logits = 1024;
    const activation_per_row = 128;
    const capacity = @import("../execution/decoder_routes.zig").max_positioned_prefill_rows;
    const rows = 4029;
    var plan = try Decoder.forPrefill(rows * activation_per_row + logits, rows, 128, logits, 16, true, false);
    const full_sixteen = try plan.requiredBytes(16);
    plan.scheduled_query_rows = capacity;
    const bounded = try plan.requiredBytes(16);
    try std.testing.expect(bounded < full_sixteen);
    // Every possible split into one or many short prefixes gets its fixed
    // logits as well as both complete sets of activations and the final head.
    try std.testing.expect(bounded >= 2 * (capacity * activation_per_row + 16 * logits) + 16 * logits);
    try std.testing.expectEqual(plan.per_item + logits, try plan.requiredBytes(1));

    var wide = try Decoder.forPrefill(16384 * activation_per_row + logits, 16384, 128, logits, 16, true, false);
    wide.scheduled_query_rows = capacity;
    const combined = try plan.merge(wide);
    try std.testing.expect(try combined.requiredBytes(16) >= wide.per_item + 16 * logits);
    wide.scheduled_query_rows = std.math.maxInt(usize);
    try std.testing.expectEqual(std.math.maxInt(usize), (try plan.merge(wide)).scheduled_query_rows);
}

test "eager decoder admission covers bucketed heads and partial packed projections" {
    const plan = try Decoder.forPrefill(120, 3, 17, 1000, 2, true, true);
    // One 3-row prefix can execute a 4-row projection. Its head is a singleton.
    try std.testing.expectEqual(@as(usize, 240 + 80 + 1000), try plan.requiredBytes(1));
    // Two prefixes and one decode peer can submit 7 query rows.
    // A 5-row command may pad three rows. The 3-page head pads to four.
    try std.testing.expectEqual(@as(usize, 480 + 80 + 240 + 4000), try plan.requiredBytes(3));
    // Neither physical allocation is capped at the 17 logical decode lanes.
    // Packed commands can have 21 query rows, with up to 15 rows' padding.
    try std.testing.expectEqual(@as(usize, 480 + 1200 + 1200 + 32000), try plan.requiredBytes(17));
}

test "verified pair admission covers both positions and retained cohorts" {
    const plan = Decoder{ .per_item = 12, .head = 1000, .decode_row_bytes = 8, .max_decode_rows = 64, .verified_attention_per_page = 16 };
    try std.testing.expectEqual(@as(usize, 2016), try plan.requiredBytes(1));
    var ordinary = plan;
    ordinary.verified_attention_per_page = 0;
    try std.testing.expectEqual(@as(usize, 1012), try ordinary.requiredBytes(1));
    try std.testing.expectEqual(@as(usize, 2 * 5 * 1008), try plan.requiredBytes(5));
    for ([_]usize{ 16, 17, 31, 32 }) |pages| {
        try std.testing.expectEqual(@as(usize, 32 * 1008), try plan.requiredBytes(pages));
    }
    var padded = plan;
    var long = plan;
    long.verified_attention_per_page = 3000;
    try std.testing.expectEqual(@as(usize, 5 * 3000 + 10 * 8), try (try plan.merge(long)).requiredBytes(5));
    padded.bucket_query_rows = 4;
    try std.testing.expectEqual(@as(usize, 16 * 1008), try padded.requiredBytes(5));
}
