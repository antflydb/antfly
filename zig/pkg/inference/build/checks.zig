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
const Context = @import("context.zig").Context;
const runtime_build = @import("runtime.zig");

pub const CreateCodegenResult = struct {
    tile_kernel_codegen_exe: *std.Build.Step.Compile,
    tile_kernel_codegen_check: *std.Build.Step.Run,
};

/// The one kernel generator, tile-kernel-codegen: a Debug host tool over the
/// shared Tile library, independent of the product target and backends.
pub fn createCodegen(ctx: Context) CreateCodegenResult {
    const b = ctx.b;
    const tile_kernel_codegen_exe = b.addExecutable(.{
        .name = "antfly-tile-kernel-codegen",
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/tile/codegen_main.zig"),
            .target = b.graph.host,
            .optimize = .debug,
        }),
    });
    tile_kernel_codegen_exe.root_module.addImport("antfly_tile", b.createModule(.{
        .root_source_file = b.path(b.pathJoin(&.{ ctx.paths.shared_lib_root, "lib/tile/src/mod.zig" })),
        .target = b.graph.host,
        .optimize = .debug,
    }));
    const tile_kernel_codegen_check = ctx.addRunArtifact(tile_kernel_codegen_exe);
    tile_kernel_codegen_check.addArg("--check");
    return .{
        .tile_kernel_codegen_exe = tile_kernel_codegen_exe,
        .tile_kernel_codegen_check = tile_kernel_codegen_check,
    };
}

pub const CreateMetalRuntimeTestsResult = struct {
    run_quant_kernel_metal_runtime_check_tests: *std.Build.Step.Run,
};

pub fn createMetalRuntimeTests(ctx: Context) CreateMetalRuntimeTestsResult {
    const b = ctx.b;
    const quant_kernel_metal_runtime_check_tests = b.addTest(.{
        // ReleaseFast reaches 1.15 GB on Linux; reserve compiler headroom.
        .max_rss = 2 * 1024 * 1024 * 1024,
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/quant_kernel_metal_runtime_check.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
        .filters = &.{"quant kernel metal runtime"},
    });
    quant_kernel_metal_runtime_check_tests.root_module.addImport("antfly_tile", ctx.graph.tile_mod);
    const run_quant_kernel_metal_runtime_check_tests = ctx.addRunArtifact(quant_kernel_metal_runtime_check_tests);
    // The ReleaseFast source-validation test peaks at 103 MB on macOS arm64.
    run_quant_kernel_metal_runtime_check_tests.step.max_rss = 128 * 1024 * 1024;
    return .{
        .run_quant_kernel_metal_runtime_check_tests = run_quant_kernel_metal_runtime_check_tests,
    };
}

pub const CreateCudaSourceCheckResult = struct {
    cuda_artifact_source_policy_check: *std.Build.Step.Run,
};

pub fn createCudaSourceCheck(ctx: Context) CreateCudaSourceCheckResult {
    const b = ctx.b;
    const cuda_artifact_source_policy_check = b.addSystemCommand(&.{
        "bash",
        "scripts/regen-cuda-artifacts.sh",
        "--check-source-policy",
    });
    cuda_artifact_source_policy_check.setCwd(ctx.path("."));
    return .{
        .cuda_artifact_source_policy_check = cuda_artifact_source_policy_check,
    };
}
