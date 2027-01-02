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

pub fn add(b: *std.Build, module: *std.Build.Module, name: []const u8, filter: []const u8) void {
    const pairs = b.createModule(.{
        .root_source_file = b.path("tools/operation_pairs.zig"),
        .target = module.resolved_target,
        .optimize = module.optimize,
    });
    pairs.addImport("antfly_platform", module.import_table.get("antfly_platform").?);
    module.addImport("operation_pairs", pairs);
    const tests = b.addTest(.{
        .name = name,
        .root_module = module,
        .use_llvm = @import("../../../build_support/embedded/shared_library.zig").llvmBackend(module.resolved_target.?.result),
        .filters = &.{filter},
        .test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple },
    });
    const run = b.addRunArtifact(tests);
    run.stdio = .inherit;
    run.has_side_effects = true;
    b.step(name, filter).dependOn(&run.step);
    b.top_level_steps.get("operation-tests").?.step.dependOn(&run.step);
}
