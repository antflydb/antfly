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

pub fn build(b: *std.Build) void {
    const optimize = b.standardOptimizeOption(.{});
    const baseline = b.option(bool, "baseline", "Use reference types and std.json parsing") orelse false;
    const write = b.option(bool, "write", "Measure serialization") orelse false;
    const strip = b.option(bool, "strip", "Strip executable") orelse true;
    const root = b.createModule(.{
        .root_source_file = b.path("lib/json/bench/wire.zig"),
        .target = b.graph.host,
        .optimize = optimize,
        .strip = strip,
    });
    const opts = b.addOptions();
    opts.addOption(u64, "revision", b.option(u64, "revision", "Force an options module edit") orelse 0);
    opts.addOption(bool, "baseline", baseline);
    opts.addOption(bool, "write", write);
    root.addOptions("options", opts);
    root.addImport("json", b.createModule(.{ .root_source_file = b.path("lib/json/src/mod.zig") }));
    root.addImport("api", b.createModule(.{ .root_source_file = b.path(if (baseline) ".zig-cache/json-wire-reference/types.zig" else "pkg/antfly-server-api/src/openapi/generated/antfly_admin_openapi/types.zig") }));
    const exe = b.addExecutable(.{ .name = "json-wire", .root_module = root });
    b.installArtifact(exe);
}
