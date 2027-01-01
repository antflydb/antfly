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
/// Retain two stream-ordered working sets, but only for pages that can actually
/// join the admitted cohort. The epoch owns the resulting high-water lease;
/// departing pages never shrink it while queued work or cached buffers exist.
pub const Decoder = struct {
    per_item: usize = 0,
    decode_row_bytes: usize = 0,
    packed_mixed: bool = false,
    // Bytes for one physical vocabulary row.
    head: usize = 0,
    max_items: usize = 1,
    max_decode_rows: usize = 1,

    pub fn forPrefill(working_bytes: usize, working_rows: usize, max_decode_rows: usize, logits_bytes: usize, max_items: usize, packed_mixed: bool) !Decoder {
        const per_item = try std.math.mul(usize, 2, working_bytes);
        const row_bytes = if (max_decode_rows > 1)
            try std.math.divCeil(usize, per_item, @max(1, working_rows))
        else
            0;
        return .{
            .per_item = per_item,
            .decode_row_bytes = row_bytes,
            .packed_mixed = packed_mixed,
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
        const mixed_bytes = try std.math.add(usize, prefix_bytes, try std.math.mul(usize, self.decode_row_bytes, peers));
        const decode_bytes = try std.math.mul(usize, self.decode_row_bytes, decode_rows);
        const working = @max(mixed_bytes, decode_bytes);
        return std.math.add(usize, working, try std.math.mul(usize, self.head, decode_rows));
    }

    pub fn merge(self: Decoder, next: Decoder) !Decoder {
        if (self.max_items != next.max_items or self.max_decode_rows != next.max_decode_rows) return error.InvalidBatchDecodeState;
        return .{
            .per_item = @max(self.per_item, next.per_item),
            .decode_row_bytes = @max(self.decode_row_bytes, next.decode_row_bytes),
            .packed_mixed = self.packed_mixed or next.packed_mixed,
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

test "reader workspace merges prefixes and preserves both queued sets" {
    const plan = Decoder{ .per_item = 2 * 100 * 1024 * 1024, .head = 64 * 1024 * 1024, .max_items = 4 };
    const grown = try plan.merge(.{ .per_item = 400 * 1024 * 1024, .head = 32 * 1024 * 1024, .max_items = 4 });
    try std.testing.expect(grown.head == plan.head and grown.per_item > plan.per_item);

    const short = try Decoder.forPrefill(129, 2, 4, 12, 4, true);
    const long = try Decoder.forPrefill(240, 8, 4, 16, 4, true);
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
    const plan = try Decoder.forPrefill(working, 256, width, logits, 16, true);
    try std.testing.expectEqual(2 * working + logits, try plan.requiredBytes(1));
    const two = 4 * working + 2 * logits;
    try std.testing.expectEqual(two, try plan.requiredBytes(2));
    const full = 16 * 2 * working + width * logits + (width - 16) * 2 * working / 256;
    try std.testing.expectEqual(full, try plan.requiredBytes(width));
    try std.testing.expectEqual(full, try plan.requiredBytes(256));
}
