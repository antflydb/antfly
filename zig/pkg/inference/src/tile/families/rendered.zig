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

//! Tile regions rendered at run time (formerly quant-kernel-codegen regions):
//! the CPU quant projection owners in src/ops/native_compute.zig, whose Zig
//! text is formatted with zig fmt (family `quant_cpu.<owner>`), and the GPU
//! owners whose native text is lowered or quoted for its backend (boundary
//! operators, training attention replay, Metal attention phase macros). Each
//! region keeps its owner's indentation.

const std = @import("std");
const r = @import("../region.zig");

pub const Rendered = struct {
    path: []const u8,
    begin: []const u8,
    end: []const u8,
    family: []const u8,
    render: *const fn (std.mem.Allocator) anyerror![]u8,
};

const native_compute = "src/ops/native_compute.zig";
const owner_prefix = "// quant-kernel-codegen:begin CPU ";

fn familyName(comptime begin: []const u8) []const u8 {
    comptime {
        const at = std.mem.indexOf(u8, begin, owner_prefix) orelse @compileError("CPU owner marker: " ++ begin);
        const label = begin[at + owner_prefix.len ..];
        var name: [label.len]u8 = undefined;
        for (label, 0..) |c, i| name[i] = if (c == ' ') '_' else c;
        const result = name;
        return "quant_cpu." ++ &result;
    }
}

fn indentOf(comptime begin: []const u8) []const u8 {
    return begin[0 .. std.mem.indexOfNone(u8, begin, " ") orelse 0];
}

pub const regions = blk: {
    @setEvalBranchQuota(1_000_000);
    const owners = @import("antfly_tile").quant_cpu.owners;
    const gpu_owners = @import("antfly_tile").gpu_rendered_owners;
    var result: [owners.len + gpu_owners.len]Rendered = undefined;
    for (owners, 0..) |Owner, i| {
        const family = familyName(Owner.begin);
        if (!r.operationFamilyName(family)) @compileError("CPU owner family must use an operation name: " ++ family);
        const marked = r.region(native_compute, indentOf(Owner.begin), family, "");
        result[i] = .{ .path = native_compute, .begin = marked.begin, .end = marked.end, .family = family, .render = Owner.render };
    }
    for (gpu_owners, owners.len..) |Owner, i| {
        if (!r.operationFamilyName(Owner.family)) @compileError("GPU owner family must use an operation name: " ++ Owner.family);
        const marked = r.region(Owner.path, Owner.indent, Owner.family, "");
        result[i] = .{ .path = Owner.path, .begin = marked.begin, .end = marked.end, .family = Owner.family, .render = Owner.render };
    }
    break :blk result;
};
