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

pub const max_advice_bytes = 256 * 1024;

/// Only for bytes from a pinned immutable file mapping. A checksum consumes
/// every requested byte. Submit a bounded prefix in one read-ahead request
/// instead of taking a synchronous fault for each page on MADV_RANDOM maps.
pub fn advise(bytes: []const u8) void {
    if (comptime @import("builtin").os.tag != .linux) return;
    const page = std.heap.pageSize();
    if (bytes.len < page) return;
    const start = std.mem.alignBackward(usize, @intFromPtr(bytes.ptr), page);
    const len = @intFromPtr(bytes.ptr) - start + @min(bytes.len, max_advice_bytes);
    std.posix.madvise(@ptrFromInt(start), len, std.posix.MADV.WILLNEED) catch {};
}
