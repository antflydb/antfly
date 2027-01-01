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

//! Production instances use the qualified native schedules. The semantic tile
//! primitives remain shared by CPU, Metal, CUDA and the OpenCL test dialect.
const r = @import("region.zig");
pub const Region = r.Region;
pub const regions = @import("families/native.zig").regions;
/// Regions whose text is rendered at run time (zig fmt-formatted CPU owners).
pub const rendered_regions = @import("families/rendered.zig").regions;

/// Every region with its text: the compile-time regions, then the rendered ones.
pub fn allRegions(allocator: @import("std").mem.Allocator) ![]Region {
    const result = try allocator.alloc(Region, regions.len + rendered_regions.len);
    errdefer allocator.free(result);
    @memcpy(result[0..regions.len], &regions);
    var done: usize = 0;
    errdefer for (result[regions.len..][0..done]) |region| allocator.free(region.data);
    for (rendered_regions, result[regions.len..]) |rendered, *region| {
        region.* = .{ .path = rendered.path, .begin = rendered.begin, .end = rendered.end, .data = try rendered.render(allocator) };
        done += 1;
    }
    return result;
}

pub fn freeRegions(allocator: @import("std").mem.Allocator, all: []Region) void {
    for (all[regions.len..]) |region| allocator.free(region.data);
    allocator.free(all);
}
