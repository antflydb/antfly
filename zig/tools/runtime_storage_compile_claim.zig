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

//! Evaluate the production reservation rather than parsing its source layout.
const std = @import("std");
const memory = @import("profiles").runtime;
const embedded = @import("profiles").embedded;

pub fn main(init: std.process.Init) !void {
    const linux = try std.zig.system.resolveTargetQuery(init.io, .{
        .cpu_arch = .x86_64,
        .cpu_model = .baseline,
        .os_tag = .linux,
        .abi = .gnu,
    });
    var required: usize = 0;
    // CI builds both measured CPU releases and conservative test profiles.
    for ([_]std.lang.Optimize{ .debug, .fast, .safe }) |optimize| {
        for ([_]bool{ false, true }) |cpu_inference| {
            required = @max(required, memory.runtimeCompileMaxRss(.storage_kernel, .{
                .host = linux,
                .target = linux,
                .optimize = optimize,
                .strip = true,
                .cpu_inference = cpu_inference,
            }));
        }
    }
    var target = linux;
    target.cpu.features.addFeature(@backingInt(std.Target.x86.Feature.cx16));
    const adapter = memory.runtimeCompileMaxRss(.storage_kernel, .{
        .host = linux,
        .target = target,
        .optimize = .debug,
        .strip = true,
        .cpu_inference = true,
        .linux_cpu_debug_archives = true,
    });
    const fallback = embedded.storageCompileMaxRss(.linux, false, false, false);
    const engine = embedded.nativeStorageCompileMaxRss(linux, target, .debug, true, fallback);
    std.debug.print("{d} {d}\n", .{ required, @max(adapter, engine) });
}
