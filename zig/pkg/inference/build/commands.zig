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

/// Fails the build on `arch_config != .tag`, which Zig 0.17 miscompiles for a
/// family a `-Ddev-architectures` build excludes; see tools/arch_config_audit.zig.
pub fn addArchConfigAudit(ctx: Context) *std.Build.Step.Run {
    const b = ctx.b;
    const audit = b.addExecutable(.{
        .name = "antfly-arch-config-audit",
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("tools/arch_config_audit.zig"),
            .target = b.graph.host,
            .optimize = .safe,
        }),
    });
    const run = ctx.addRunArtifact(audit);
    run.addArgs(&.{ "src/architectures/model_definition.zig", "src" });
    return run;
}

pub fn addCommands(ctx: Context, install_default: bool) *std.Build.Step.Compile {
    const b = ctx.b;
    if (ctx.backend.enable_cuda) {
        const qualification = b.createModule(.{ .root_source_file = ctx.path("src/qualify_resident_decode.zig"), .target = ctx.target, .optimize = ctx.optimize, .link_libc = true });
        var imports = ctx.graph.inference_internal_mod.import_table.iterator();
        while (imports.next()) |entry| qualification.addImport(entry.key_ptr.*, entry.value_ptr.*);
        const runner = b.addExecutable(.{ .name = "qualify-resident-decode", .root_module = qualification });
        ctx.step("qualify-resident-decode-build", "Build the CUDA resident decode benchmark and query-trace collector").dependOn(&b.addInstallArtifact(runner, .{}).step);
    }
    const exe = runtime_build.addStandaloneExecutable(b, ctx.graph, ctx.target, ctx.optimize, ctx.paths.inference_root, ctx.backend.link_libc, .{ .strip = ctx.strip, .enable_metal = ctx.backend.enable_metal, .enable_cuda = ctx.backend.enable_cuda, .enable_pjrt = ctx.backend.enable_pjrt });
    const install_exe = b.addInstallArtifact(exe, .{
        .dest_sub_path = "antfly-inference-dev",
    });
    if (install_default) b.getInstallStep().dependOn(&install_exe.step);
    // `-Ddev-architectures=inkling2,...` narrows this binary to those
    // architectures' subcommands; see src/dev/root.zig.
    const dev_cli = ctx.step("dev-cli", "Install only antfly-inference-dev (honors -Ddev-architectures)");
    dev_cli.dependOn(&install_exe.step);
    dev_cli.dependOn(&addArchConfigAudit(ctx).step);

    const run_exe = ctx.addRunArtifact(exe);
    run_exe.step.dependOn(&install_exe.step);
    run_exe.addPassthruArgs();
    const run_step = ctx.step("run", "Run the Antfly inference server");
    run_step.dependOn(&run_exe.step);

    const run_finetune = ctx.addRunArtifact(exe);
    run_finetune.step.dependOn(&install_exe.step);
    run_finetune.addArg("finetune");
    run_finetune.addPassthruArgs();
    const finetune_step = ctx.step("finetune", "Run Antfly inference finetune");
    finetune_step.dependOn(&run_finetune.step);

    const measured_cuda_pjrt = runtime_build.measuredCudaPjrtCompileMemory(b.graph.host, ctx.target, ctx.optimize, .{
        .strip = ctx.strip,
        .enable_cuda = ctx.backend.enable_cuda,
        .enable_pjrt = ctx.backend.enable_pjrt,
        .enable_metal = ctx.backend.enable_metal,
    });
    const previous_bench_memory_mb = @as(usize, if (ctx.target.result.os.tag == .macos and ctx.backend.enable_metal) 24 else if (ctx.backend.enable_cuda) 26 else 12) * 1024;
    const bench_memory_mb = if (measured_cuda_pjrt) |profile| profile.bench_server_mib orelse previous_bench_memory_mb else previous_bench_memory_mb;
    const bench_server = b.addExecutable(.{
        .name = "antfly-inference-bench-server",
        // Whole-model server builds measured 22.44 GiB on Darwin/Metal and
        // 24.3 GiB on Linux/CUDA. Reserve headroom for scheduling, while
        // retaining the explicit override for smaller configurations.
        .max_rss = std.math.mul(usize, b.option(usize, "bench-server-compile-memory-mb", "Declared HTTP benchmark server compiler memory bound in MiB") orelse
            bench_memory_mb, 1024 * 1024) catch @panic("benchmark server compiler memory bound overflows"),
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/benchmark_server.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
    });
    ctx.graph.linkBuildInfo(bench_server.root_module);
    bench_server.root_module.strip = ctx.strip;
    bench_server.root_module.addImport("inference", ctx.graph.inference_mod);
    bench_server.root_module.addImport("build_options", ctx.graph.build_options_mod);
    bench_server.root_module.addImport("structlog", ctx.graph.structlog_mod);
    bench_server.root_module.addImport("antfly_platform", ctx.graph.platform_mod);
    bench_server.root_module.link_libc = ctx.backend.link_libc;
    const install_bench_server = b.addInstallArtifact(bench_server, .{});
    const bench_server_step = ctx.step("bench-server", "Build the production HTTP server without the other CLI commands");
    bench_server_step.dependOn(&install_bench_server.step);

    const http_baseline_cpu = switch (ctx.target.query.cpu_model) {
        .baseline => true,
        else => false,
    };
    const native_cpu_http_release = ctx.b.graph.host.result.os.tag == .linux and
        ctx.b.graph.host.result.cpu.arch == .x86_64 and ctx.target.result.os.tag == .linux and
        ctx.target.result.cpu.arch == .x86_64 and ctx.target.result.abi == .gnu and
        http_baseline_cpu and ctx.optimize == .fast and ctx.strip and !ctx.hasAccelerator();
    // CI's pinned Nix/glibc compiler measured 3,174,465,536 bytes for this
    // stripped CPU profile. Peak + 25%, rounded up to 64 MiB, is 3,840 MiB.
    // That fits beside two 8 GiB steps inside the existing 22 GiB budget.
    // Other host/target, backend and optimization profiles keep their claims.
    // HTTP-only ReleaseSmall with Metal measured a 4.46 GiB build-tree
    // peak on an M4, under a 10 GiB watchdog with no additional swap.
    // Native unstripped ReleaseFast with Metal peaked at 22.16 GB on
    // arm64 macOS during LightOnOCR qualification. Reserve 26 GiB with
    // 25 percent headroom. Other Metal profiles retain their claims.
    const native_metal_http_unstripped = ctx.b.graph.host.result.os.tag == .macos and
        ctx.b.graph.host.result.cpu.arch == .aarch64 and ctx.target.result.os.tag == .macos and
        ctx.target.result.cpu.arch == .aarch64 and ctx.backend.enable_metal and ctx.optimize == .fast and !ctx.strip;
    const http_default_memory_gib: usize = if (native_metal_http_unstripped)
        26
    else if (ctx.target.result.os.tag == .macos and ctx.backend.enable_metal)
        (if (ctx.optimize == .small) 10 else 14)
    else if (ctx.hasAccelerator()) 8 else 6;
    // GB10/aarch64 ReleaseFast with stripping peaked at 15.05 GB in
    // the current CUDA reader build. Keep the measured x86_64/L4 claim.
    const aarch64_cuda_http_stripped = ctx.target.result.os.tag == .linux and
        ctx.target.result.cpu.arch == .aarch64 and ctx.backend.enable_cuda and
        ctx.optimize == .fast and ctx.strip;
    const x86_cuda_http_release = ctx.target.result.os.tag == .linux and
        ctx.target.result.cpu.arch == .x86_64 and ctx.backend.enable_cuda and ctx.optimize == .fast;
    // Native F32 HTTP-only ReleaseFast/strip on GB10/aarch64 measured a
    // 10.84 GB compiler peak. ReleaseSmall/strip also measured 9.55 GB
    // on ARM64 Linux; its old 6 GiB claim rejected successful compilation.
    // 13 GiB covers both profiles with at least 25% headroom; the smaller
    // x86_64 baseline claim above remains independently qualified.
    const aarch64_cpu_http_release = ctx.target.result.os.tag == .linux and
        ctx.target.result.cpu.arch == .aarch64 and !ctx.hasAccelerator() and
        (ctx.optimize == .fast or ctx.optimize == .small) and ctx.strip;
    // GB10/aarch64 CUDA ReleaseFast without stripping measured 26.84 GB.
    const aarch64_cuda_http_unstripped = ctx.target.result.os.tag == .linux and
        ctx.target.result.cpu.arch == .aarch64 and ctx.backend.enable_cuda and
        ctx.optimize == .fast and !ctx.strip;
    const http_compile_memory_mb: usize = if (native_cpu_http_release) 3840 else if (aarch64_cuda_http_unstripped) 32 * 1024 else if (aarch64_cuda_http_stripped) 15 * 1024 else if (x86_cuda_http_release) 14 * 1024 else if (aarch64_cpu_http_release) 13 * 1024 else http_default_memory_gib * 1024;
    const http_server = b.addExecutable(.{
        .name = "antfly-inference-http-server",
        .max_rss = http_compile_memory_mb * 1024 * 1024,
        .root_module = b.createModule(.{
            .root_source_file = ctx.path("src/http_server.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
        }),
    });
    ctx.graph.linkBuildInfo(http_server.root_module);
    http_server.root_module.strip = ctx.strip;
    http_server.root_module.addImport("inference", ctx.graph.inference_mod);
    http_server.root_module.addImport("build_options", ctx.graph.build_options_mod);
    http_server.root_module.addImport("structlog", ctx.graph.structlog_mod);
    http_server.root_module.addImport("antfly_platform", ctx.graph.platform_mod);
    http_server.root_module.link_libc = ctx.backend.link_libc;
    const install_http_server = b.addInstallArtifact(http_server, .{});
    const http_server_step = ctx.step("http-server", "Build the constrained production HTTP-only server");
    http_server_step.dependOn(&install_http_server.step);

    if (ctx.backend.enable_cuda) {
        const inkling_root = b.createModule(.{
            .root_source_file = ctx.path("src/inkling2_generate.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
            .link_libc = ctx.backend.link_libc,
        });
        var imports = ctx.graph.inference_mod.import_table.iterator();
        while (imports.next()) |entry| inkling_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        const inkling = b.addExecutable(.{ .name = "antfly-inference-inkling2-cuda", .root_module = inkling_root });
        const install_inkling = b.addInstallArtifact(inkling, .{});
        ctx.step("inkling2-cuda", "Build the native CUDA Inkling 2 generator").dependOn(&install_inkling.step);

        const smoke_root = b.createModule(.{
            .root_source_file = ctx.path("src/cuda_collective_smoke.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
            .link_libc = true,
        });
        imports = ctx.graph.inference_mod.import_table.iterator();
        while (imports.next()) |entry| smoke_root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        const smoke = b.addExecutable(.{ .name = "cuda-collective-smoke", .root_module = smoke_root });
        ctx.step("cuda-collective-smoke", "Build the multi-rank training collective probe").dependOn(&b.addInstallArtifact(smoke, .{}).step);

        inline for (.{
            .{ "inkling2-train-cuda", "src/inkling2_train.zig", "Build the native CUDA Inkling 2 attention and vocabulary LoRA trainer" },
            .{ "qwen4-train-cuda", "src/qwen4_train.zig", "Build the native CUDA Qwen4 vocabulary LoRA trainer" },
            .{ "qwen4-training-features", "src/qwen4_training_features.zig", "Capture Qwen4 supervised text features on CUDA" },
        }) |command| {
            const root = b.createModule(.{
                .root_source_file = ctx.path(command[1]),
                .target = ctx.target,
                .optimize = ctx.optimize,
                .link_libc = ctx.backend.link_libc,
            });
            imports = ctx.graph.inference_mod.import_table.iterator();
            while (imports.next()) |entry| root.addImport(entry.key_ptr.*, entry.value_ptr.*);
            const executable = b.addExecutable(.{ .name = "antfly-inference-" ++ command[0], .root_module = root });
            ctx.step(command[0], command[2]).dependOn(&b.addInstallArtifact(executable, .{}).step);
        }
    }

    if (ctx.backend.enable_cuda or ctx.backend.enable_metal) {
        const root = b.createModule(.{
            .root_source_file = ctx.path("src/inkling2_logits.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
            .link_libc = ctx.backend.link_libc,
        });
        var imports = ctx.graph.inference_mod.import_table.iterator();
        while (imports.next()) |entry| root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        const logits = b.addExecutable(.{ .name = "antfly-inference-inkling2-logits", .root_module = root });
        ctx.step("inkling2-logits", "Build the Inkling 2 teacher-forced logits dump for KL divergence").dependOn(&b.addInstallArtifact(logits, .{}).step);
        const tests = b.addTest(.{ .root_module = root, .filters = &.{"Inkling logits"} });
        ctx.step("test-inkling2-logits", "Check the Inkling 2 logits dump format and chunking").dependOn(&ctx.addRunArtifact(tests).step);
    }

    if (ctx.backend.enable_metal) {
        const root = b.createModule(.{
            .root_source_file = ctx.path("src/gemma4_logits.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
            .link_libc = ctx.backend.link_libc,
        });
        var imports = ctx.graph.inference_mod.import_table.iterator();
        while (imports.next()) |entry| root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        const logits = b.addExecutable(.{ .name = "antfly-inference-gemma4-logits", .root_module = root });
        ctx.step("gemma4-logits", "Build the Gemma 4 teacher-forced Metal prefill logits dump for KL divergence").dependOn(&b.addInstallArtifact(logits, .{}).step);
        const tests = b.addTest(.{ .root_module = root, .filters = &.{"Gemma 4 logits file"} });
        ctx.step("test-gemma4-logits", "Check the Gemma 4 logits dump format").dependOn(&ctx.addRunArtifact(tests).step);
    }

    if (ctx.backend.enable_metal) {
        const root = b.createModule(.{
            .root_source_file = ctx.path("src/inkling2_train_metal.zig"),
            .target = ctx.target,
            .optimize = ctx.optimize,
            .link_libc = ctx.backend.link_libc,
        });
        var imports = ctx.graph.inference_mod.import_table.iterator();
        while (imports.next()) |entry| root.addImport(entry.key_ptr.*, entry.value_ptr.*);
        const train = b.addExecutable(.{ .name = "antfly-inference-inkling2-train-metal", .root_module = root });
        ctx.step("inkling2-train-metal", "Build the native Metal attention and vocabulary LoRA trainer").dependOn(&b.addInstallArtifact(train, .{}).step);
        const tests = b.addTest(.{ .root_module = root, .filters = &.{ "Inkling score receipt", "Metal softcapped vocabulary LoRA", "Metal training weight mapping", "Metal sequence tape", "Metal routed block-scaled projection handles two-route", "Metal dense BF16 projection preserves short", "Metal BF16 residual mixing matches two-source", "Metal paged relative attention resolves shuffled pages", "Metal short paged attention", "Inkling Metal resident decoder executes the full visit schedule" } });
        ctx.step("test-inkling2-train-metal", "Check native Metal sequence and vocabulary training").dependOn(&ctx.addRunArtifact(tests).step);
    }
    return exe;
}
