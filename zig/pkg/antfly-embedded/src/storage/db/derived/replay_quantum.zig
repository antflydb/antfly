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

// Reduce the background dispatch quantum under foreground pressure. This
// never sleeps on a cursor, delays an explicit catch-up barrier, or splits a
// durable record. The existing builder admits the first oversized record.
pub fn quantum(normal_bytes: u64, normal_windows: usize, foreground: bool, forced: bool) struct { bytes: u64, windows: usize } {
    if (!foreground or forced) return .{ .bytes = normal_bytes, .windows = normal_windows };
    return .{ .bytes = if (normal_bytes == 0) 1024 * 1024 else @min(normal_bytes, 1024 * 1024), .windows = 1 };
}

test "interactive replay always grants a window and preserves smaller envelopes and forced drains" {
    const std = @import("std");
    const full = 64 * 1024 * 1024;
    try std.testing.expectEqual(full, quantum(full, 4, false, false).bytes);
    try std.testing.expectEqual(4, quantum(full, 4, false, false).windows);
    try std.testing.expectEqual(1, quantum(full, 4, true, false).windows);
    try std.testing.expectEqual(1024 * 1024, quantum(full, 4, true, false).bytes);
    try std.testing.expectEqual(4096, quantum(4096, 1, true, false).bytes);
    try std.testing.expectEqual(full, quantum(full, 0, true, true).bytes);
    try std.testing.expectEqual(0, quantum(full, 0, true, true).windows);
}
