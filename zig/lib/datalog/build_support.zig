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

/// Adds the rule grammar's regeneration and provenance steps and the library
/// tests. Returns the test run so an aggregate step can depend on it.
pub fn addSteps(b: *std.Build, options: struct { root: std.Build.LazyPath, target: std.Build.ResolvedTarget, optimize: std.lang.Optimize, codegen: *std.Build.Step.Compile, compare_tool: *std.Build.Step.Compile, test_runner: ?std.Build.Step.Compile.TestRunner = null }) *std.Build.Step.Run {
    const generate = b.addRunArtifact(options.codegen);
    generate.addFileArg2(options.root.path(b, "src/grammar/datalog.y"), .{ .make_absolute = true });
    const output = generate.addOutputFileArg2("datalog_grammar.zig", .{ .make_absolute = true });
    generate.addArg("lib/datalog/src/grammar/datalog.y");
    const checked = options.root.path(b, "src/grammar/generated/root.zig");
    const update = b.addUpdateSourceFiles();
    update.addCopyFileToSource(output, checked.src_path.sub_path);
    b.step("regen-datalog-grammar", "Regenerate the rule language parser").dependOn(&update.step);
    const compare = b.addRunArtifact(options.compare_tool);
    compare.addFileArg2(output, .{ .make_absolute = true });
    compare.addFileArg2(checked, .{ .make_absolute = true });
    const check = b.step("datalog-grammar-generated-check", "Verify rule grammar provenance and generated output");
    check.dependOn(&compare.step);
    const module = b.createModule(.{ .root_source_file = options.root.path(b, "src/root.zig"), .target = options.target, .optimize = options.optimize });
    const tests = b.addRunArtifact(b.addTest(.{ .root_module = module, .test_runner = options.test_runner }));
    b.step("lib-datalog-test", "Run rule language parsing, admission, and lowering tests").dependOn(&tests.step);
    check.dependOn(&tests.step);
    return tests;
}
