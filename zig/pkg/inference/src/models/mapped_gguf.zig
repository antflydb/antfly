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
const format = @import("../gguf/format.zig");
const c_file = @import("../util/c_file.zig");

pub const MappedGguf = struct {
    region: c_file.MmapRegion,
    parsed: format.File,

    pub fn open(allocator: std.mem.Allocator, path: []const u8) !MappedGguf {
        var mmap_region = try c_file.MmapRegion.init(allocator, path);
        errdefer mmap_region.deinit();

        // A mapped model keeps this header for its lifetime. The tokenizer
        // loader parses its vocabulary arrays from the file itself, so the
        // retained copy skips them (a 262k-piece vocabulary with 515k merges
        // is about 90 MB of small allocations) and keeps scalar tokenizer
        // keys such as special-token ids and the chat template.
        var parsed = try format.parseWithExternalTokenizer(allocator, mmap_region.data);
        errdefer parsed.deinit(allocator);
        try format.validateTensorDataRanges(&parsed, mmap_region.data.len);

        // Mark the tensor data region as random-access to prevent kernel
        // readahead from faulting the entire file into RAM. Header/metadata
        // was already read sequentially by parse().
        mmap_region.adviseSequentialPrefix(parsed.data_region_offset);

        return .{ .region = mmap_region, .parsed = parsed };
    }

    pub fn deinit(self: *MappedGguf, allocator: std.mem.Allocator) void {
        self.parsed.deinit(allocator);
        self.region.deinit();
    }
};
