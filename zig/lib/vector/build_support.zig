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

pub const Options = struct {
    /// Package directory: `lib/vector` from the repository's Zig root.
    root: std.Build.LazyPath,
    /// `lib/tile/src/mod.zig`; each kernel object compiles its own copy.
    tile_root: std.Build.LazyPath,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
};

/// Links the AVX2 and AVX-512 scoring objects that `src/x86.zig` selects at
/// run time. Optional instructions stay in distinct objects, so importers
/// remain compatible with the x86-64 baseline. FMA is deliberately absent:
/// certified float16 bounds assume separately rounded products and sums.
pub fn addX86Kernels(b: *std.Build, module: *std.Build.Module, options: Options) void {
    const target = options.target.result;
    if (target.os.tag != .linux or target.cpu.arch != .x86_64) return;
    // Matches `x86.enabled`: these targets already compile the kernels inline.
    if (target.cpu.hasAll(.x86, &.{ .avx2, .f16c, .popcnt })) return;
    const Feature = std.Target.x86.Feature;
    const avx2 = [_]Feature{ .avx, .avx2, .f16c, .popcnt };
    addObject(b, module, options, "avx2", &avx2);
    addObject(b, module, options, "avx512", &(avx2 ++ [_]Feature{ .avx512f, .avx512bw, .avx512dq, .avx512vl, .avx512vpopcntdq }));
}

fn addObject(b: *std.Build, module: *std.Build.Module, options: Options, comptime isa: []const u8, features: []const std.Target.x86.Feature) void {
    var query = options.target.query;
    query.cpu_model = .baseline;
    query.cpu_features_add = std.Target.x86.featureSet(features);
    query.cpu_features_sub = .empty;
    const target = b.resolveTargetQuery(query);
    const root = b.createModule(.{
        .root_source_file = options.root.path(b, "src/x86_" ++ isa ++ ".zig"),
        .target = target,
        .optimize = options.optimize,
        .pic = true,
    });
    root.addImport("antfly_tile", b.createModule(.{
        .root_source_file = options.tile_root,
        .target = target,
        .optimize = options.optimize,
    }));
    module.addObject(b.addObject(.{ .name = "antfly-vector-" ++ isa, .root_module = root }));
}
