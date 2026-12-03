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

//! Inspect production module profiles before fixtures substitute entry bodies.
const std = @import("std");

/// Tiny entry bodies still consume the production owner's observability inputs.
pub fn addObservabilityProbe(root: *std.Build.Module, owner: *std.Build.Module) void {
    root.addImport("cache_prometheus", owner.import_table.get("prometheus") orelse
        @panic("inference owner is missing prometheus"));
    root.addImport("cache_structlog", owner.import_table.get("structlog") orelse
        @panic("inference owner is missing structlog"));
}

pub const observability_probe_source =
    \\fn observabilityRevision(comptime module: type) u64 {
    \\    return if (@hasDecl(module, "cache_test_observability_revision"))
    \\        module.cache_test_observability_revision
    \\    else 0;
    \\}
    \\
;

pub const owner_probe_source =
    \\fn ownerRevision(comptime module: type) u64 {
    \\    return if (@hasDecl(module, "cache_test_owner_revision"))
    \\        module.cache_test_owner_revision
    \\    else 0;
    \\}
    \\
;

// Canonicalizing a resolved CPU expands its feature dependencies. Modules are
// shared by many artifacts; their configured target remains fixed while probes
// replace source bodies, so compute that projection once per module.
var target_queries: std.AutoHashMapUnmanaged(*std.Build.Module, std.Target.Query) = .empty;

fn targetQuery(module: *std.Build.Module) std.Target.Query {
    const entry = target_queries.getOrPut(module.owner.allocator, module) catch @panic("OOM");
    if (!entry.found_existing)
        entry.value_ptr.* = std.Target.Query.fromTarget(&module.resolved_target.?.result);
    return entry.value_ptr.*;
}

pub fn check(artifact: *std.Build.Step.Compile) void {
    var seen = std.AutoHashMap(*std.Build.Module, void).init(artifact.step.owner.allocator);
    inspect(artifact, artifact.root_module, &seen);
}

fn inspect(artifact: *std.Build.Step.Compile, module: *std.Build.Module, seen: *std.AutoHashMap(*std.Build.Module, void)) void {
    if ((seen.getOrPut(module) catch @panic("OOM")).found_existing) return;
    const root = artifact.root_module;
    if (module.resolved_target != null) {
        if (!targetQuery(module).eql(targetQuery(root)))
            std.debug.panic("{s}: runtime dependency has a different target", .{artifact.name});
    }
    if (module.optimize) |optimize| {
        if (optimize != (root.optimize orelse .debug))
            std.debug.panic("{s}: runtime dependency uses {s}, expected {s}: {s}", .{
                artifact.name,                                                                                 @tagName(optimize), @tagName(root.optimize orelse .debug),
                if (module.root_source_file) |source| sourcePath(artifact.step.owner, source) else "C module",
            });
    }
    for (module.link_objects.items) |object| switch (object) {
        .system_lib => |lib| {
            for ([_][]const u8{ "avformat", "avcodec", "avutil", "swresample" }) |name| {
                if (std.mem.eql(u8, lib.name, name)) @panic("runtime links an unused external FFmpeg library");
            }
        },
        // Linked artifacts and generated-source host tools own separate profiles.
        else => {},
    };
    for (module.import_table.values()) |dependency| inspect(artifact, dependency, seen);
}

/// Preserve the browser dependency graph while avoiding unrelated baseline
/// runtime compilation failures. Real supported options affect the emitted code.
pub fn addInferenceWasmProbe(b: *std.Build, artifact: *std.Build.Step.Compile) void {
    if (!std.mem.startsWith(u8, artifact.name, "antfly-inference-wasm")) return;
    artifact.root_module.root_source_file = b.addWriteFiles().add("inference_wasm_profile.zig",
        \\export fn browser_capabilities() u32 {
        \\    const options = @import("build_options");
        \\    comptime {
        \\        if (options.enable_native or options.link_libc or options.enable_native_quant_dispatch_stats or options.skip_openapi)
        \\            @compileError("browser profile inherits native/server configuration");
        \\    }
        \\    return @intFromBool(options.enable_webgpu) + @as(u32, @intFromBool(@import("builtin").cpu.arch == .wasm64)) * 2;
        \\}
    );
    b.step("cache-inference-wasm", "Check the actual inference browser profile").dependOn(&artifact.step);
}

/// Exercise real CPU benchmark bodies; use small profile probes for audio/linalg.
pub fn addBenchmarkProbe(b: *std.Build, artifact: *std.Build.Step.Compile) void {
    const training = std.mem.eql(u8, artifact.name, "antfly-inference-training-bench");
    if (training or std.mem.eql(u8, artifact.name, "antfly-inference-paged-attention-bench")) {
        const run = b.addRunArtifact(artifact);
        run.addArgs(if (training) &.{
            "--mode",        "both", "--optimizer-len",       "64", "--optimizer-steps", "2",
            "--graph-batch", "2",    "--graph-width",         "8",  "--graph-depth",     "2",
            "--graph-steps", "2",    "--checkpoint-interval", "1",
        } else &.{
            "--backend",   "native", "--prompt-len",   "4", "--decode-steps",  "2",
            "--page-size", "4",      "--num-heads",    "2", "--num-kv-heads",  "1",
            "--head-dim",  "32",     "--warmup-iters", "0", "--measure-iters", "1",
        });
        b.step(b.fmt("cache-{s}", .{artifact.name}), "Run an actual bounded CPU benchmark workload").dependOn(&run.step);
        return;
    }
    const dependency: []const u8 = if (std.mem.eql(u8, artifact.name, "antfly-inference-audio-bench")) "inference_audio" else if (std.mem.eql(u8, artifact.name, "antfly-inference-linalg-bench")) "inference_linalg" else return;
    const files = b.addWriteFiles();
    artifact.root_module.root_source_file = files.add(b.fmt("{s}.zig", .{artifact.name}), b.fmt("const std = @import(\"std\"); pub fn main() void {{ std.debug.print(\"BENCH_PROFILE {{s}} {{s}}\\n\", .{{ @tagName(@import(\"builtin\").mode), @tagName(@import(\"{s}\").cache_test_profile) }}); }}", .{dependency}));
    b.step(b.fmt("cache-{s}", .{artifact.name}), "Read the actual benchmark/library profile").dependOn(&b.addRunArtifact(artifact).step);
}

/// Run the real text and multimodal data pipeline with two examples each.
pub fn addDataToolChecks(b: *std.Build, steps: *std.AutoHashMap(*std.Build.Step, void)) void {
    const names = [_][]const u8{
        "generate-gemma4-pilot-dataset", "generate-gemma4-multimodal-pilot-dataset",
        "prepare-gemma4-text-dataset",   "prepare-gemma4-multimodal-dataset",
    };
    var artifacts: [names.len]?*std.Build.Step.Compile = @splat(null);
    var iterator = steps.keyIterator();
    while (iterator.next()) |entry| {
        const artifact = entry.*.cast(std.Build.Step.Compile) orelse continue;
        for (names, 0..) |name, index| {
            if (std.mem.eql(u8, artifact.name, name)) artifacts[index] = artifact;
        }
    }
    const data_check = b.step("cache-finetune-data", "Run actual bounded finetune data pipelines");
    for ([_][]const u8{ "text", "multimodal" }, 0..) |kind, index| {
        const generator = artifacts[index] orelse @panic("missing registered data generator");
        const converter = artifacts[index + 2] orelse @panic("missing registered data converter");
        for ([_]*std.Build.Step.Compile{ generator, converter }) |artifact| {
            if (artifact.root_module.import_table.contains("inference_internal") or
                artifact.root_module.import_table.contains("build_options"))
                @panic("data tools depend on inference runtime settings");
        }
        const generate = b.addRunArtifact(generator);
        const data = generate.addOutputFileArg2(b.fmt("{s}-pilot.jsonl", .{kind}), .{ .make_absolute = true });
        generate.addArg("2");
        if (index == 1) generate.addFileArg2(b.addWriteFiles().add("image.ppm", "P3\n1 1\n255\n0 0 0\n"), .{ .make_absolute = true });
        const convert = b.addRunArtifact(converter);
        // The legacy text CSV converter accepts prompt/response records; the
        // chat pilot generator is used directly by the chat training workflow.
        convert.addFileArg2(if (index == 0) b.addWriteFiles().add("instructions.jsonl", "{\"prompt\":\"first\",\"response\":\"one\"}\n{\"prompt\":\"second\",\"response\":\"two\"}\n") else data, .{ .make_absolute = true });
        convert.addArg("train");
        _ = convert.addOutputFileArg2(b.fmt("{s}-pilot.csv", .{kind}), .{ .make_absolute = true });
        _ = convert.addOutputFileArg2(b.fmt("{s}-summary.json", .{kind}), .{ .make_absolute = true });
        data_check.dependOn(&convert.step);
        data_check.dependOn(&generate.step);
    }
}

/// Exercise the actual offline I/O consumers; inspect every registered asset
/// command so a newly added one cannot silently acquire runtime dependencies.
pub fn addAssetToolChecks(b: *std.Build, steps: *std.AutoHashMap(*std.Build.Step, void)) void {
    var assets = std.StringHashMap(*std.Build.Step.Compile).init(b.allocator);
    var iterator = steps.keyIterator();
    while (iterator.next()) |entry| {
        const artifact = entry.*.cast(std.Build.Step.Compile) orelse continue;
        if (!artifact.root_module.import_table.contains("inference_finetune_assets")) continue;
        // Grouped entrypoint checks combine multiple source owners. They are
        // inspected by check(), but are not individual offline I/O commands.
        if (std.mem.startsWith(u8, artifact.name, "finetune-command-check-")) continue;
        var seen = std.AutoHashMap(*std.Build.Module, void).init(b.allocator);
        checkAssetModule(b, artifact.root_module, &seen);
        assets.put(artifact.name, artifact) catch @panic("OOM");
    }
    if (assets.count() == 0) @panic("no offline asset commands registered");
    const check_step = b.step("cache-finetune-assets", "Run actual bounded offline checkpoint operations");
    // One real executable per source owner exercises every extracted boundary.
    // Reuse the commands with bounded I/O workloads below. Other owners
    // choose a deterministic representative from the production registry.
    var owners = std.StringHashMap(*std.Build.Step.Compile).init(b.allocator);
    var asset_iterator = assets.valueIterator();
    while (asset_iterator.next()) |entry| {
        const artifact = entry.*;
        const source = sourcePath(b, artifact.root_module.import_table.get("inference_finetune_assets").?.root_source_file.?);
        const owner = owners.getOrPut(source) catch @panic("OOM");
        if (!owner.found_existing or std.mem.lessThan(u8, artifact.name, owner.value_ptr.*.name)) owner.value_ptr.* = artifact;
    }
    for ([_][]const u8{ "compose-lora-adapters", "inspect-reranker-lora-bundle", "materialize-reranker-head" }) |name| {
        const artifact = assets.get(name).?;
        const source = sourcePath(b, artifact.root_module.import_table.get("inference_finetune_assets").?.root_source_file.?);
        owners.put(source, artifact) catch @panic("OOM");
    }
    var checked = std.AutoHashMap(*std.Build.Step.Compile, void).init(b.allocator);
    var owner_iterator = owners.valueIterator();
    while (owner_iterator.next()) |entry| checked.put(entry.*, {}) catch @panic("OOM");
    // Both consumers of the cleanup owner have actual I/O workloads below.
    checked.put(assets.get("train-eval-entity-cleanup-head").?, {}) catch @panic("OOM");
    var checked_iterator = checked.keyIterator();
    while (checked_iterator.next()) |entry| {
        const artifact = entry.*;
        const report = b.addSystemCommand(&.{ "/bin/echo", "ASSET_COMMAND", artifact.name });
        check_step.dependOn(&report.step);
        check_step.dependOn(&artifact.step);
    }
    const compose = b.addRunArtifact(assets.get("compose-lora-adapters").?);
    compose.addArg("--out");
    _ = compose.addOutputFileArg2("composed-adapter.safetensors", .{ .make_absolute = true });
    compose.addFileArg2(b.path("cache_asset_inputs/adapter/adapter_model.safetensors"), .{ .make_absolute = true });
    check_step.dependOn(&compose.step);

    const inspect_run = b.addRunArtifact(assets.get("inspect-reranker-lora-bundle").?);
    inspect_run.addDirectoryArg2(b.path("cache_asset_inputs/base"), .{ .make_absolute = true });
    inspect_run.addDirectoryArg2(b.path("cache_asset_inputs/adapter"), .{ .make_absolute = true });
    _ = inspect_run.captureStdOut(.{ .basename = "asset-inspection.json" });
    check_step.dependOn(&inspect_run.step);

    const materialize = b.addRunArtifact(assets.get("materialize-reranker-head").?);
    materialize.addDirectoryArg2(b.path("cache_asset_inputs/base"), .{ .make_absolute = true });
    materialize.addFileArg2(b.path("cache_asset_inputs/head.safetensors"), .{ .make_absolute = true });
    _ = materialize.addOutputDirectoryArg2("materialized-head", .{ .make_absolute = true });
    check_step.dependOn(&materialize.step);
    const bundle_report = b.addRunArtifact(assets.get("inspect-layoutlmv3-bundle").?);
    bundle_report.addDirectoryArg2(b.path("cache_asset_inputs/base"), .{ .make_absolute = true });
    _ = bundle_report.captureStdOut(.{ .basename = "bundle-inspection.json" });
    check_step.dependOn(&bundle_report.step);

    var cleanup_inputs: [2]std.Build.LazyPath = undefined;
    for ([_][]const u8{ "train", "eval" }, &cleanup_inputs) |split, *input| {
        const prepare = b.addRunArtifact(assets.get("prepare-entity-cleanup-cache").?);
        prepare.addFileArg2(b.path("cache_asset_inputs/cleanup.jsonl"), .{ .make_absolute = true });
        input.* = prepare.addOutputFileArg2(b.fmt("cleanup-{s}.json", .{split}), .{ .make_absolute = true });
        prepare.addArgs(&.{ split, "16", "4" });
    }
    const train_cleanup = b.addRunArtifact(assets.get("train-eval-entity-cleanup-head").?);
    for (cleanup_inputs) |input| train_cleanup.addFileArg2(input, .{ .make_absolute = true });
    _ = train_cleanup.addOutputDirectoryArg2("cleanup-head", .{ .make_absolute = true });
    train_cleanup.addArgs(&.{ "--epochs", "1", "--embedding-dim", "4" });
    _ = train_cleanup.captureStdOut(.{ .basename = "cleanup-training.json" });
    check_step.dependOn(&train_cleanup.step);

    const rejected = b.addRunArtifact(assets.get("compose-lora-adapters").?);
    rejected.addArgs(&.{ "--out", "unused.safetensors" });
    rejected.addFileArg2(b.path("cache_asset_inputs/adapter/adapter_model.safetensors"), .{ .make_absolute = true });
    rejected.addArg("cache_asset_inputs/missing.safetensors");
    rejected.expectExitCode(1);
    _ = rejected.captureStdErr(.{});
    b.step("cache-finetune-assets-error", "Reject an unreadable adapter without corrupting cleanup").dependOn(&rejected.step);
}

fn checkAssetModule(b: *std.Build, module: *std.Build.Module, seen: *std.AutoHashMap(*std.Build.Module, void)) void {
    if ((seen.getOrPut(module) catch @panic("OOM")).found_existing) return;
    var imports = module.import_table.iterator();
    while (imports.next()) |entry| {
        const name = entry.key_ptr.*;
        if (std.mem.eql(u8, name, "inference_internal") or std.mem.eql(u8, name, "build_info") or
            std.mem.endsWith(u8, name, "jit_identity")) @panic("offline assets import runtime dependencies");
        if (std.mem.eql(u8, name, "ml") or std.mem.eql(u8, name, "onnx_graph"))
            @panic("offline assets import graph conversion or training");
        if (std.mem.eql(u8, name, "build_options")) {
            const source = sourcePath(b, entry.value_ptr.*.root_source_file.?);
            if (!std.mem.endsWith(u8, source, "/finetune/assets_options.zig"))
                @panic("offline assets inherit product build options");
        }
        checkAssetModule(b, entry.value_ptr.*, seen);
    }
    for (module.link_objects.items) |object| switch (object) {
        .system_lib => @panic("offline assets link an optional native library"),
        .other_step => @panic("offline assets link a runtime artifact"),
        else => {},
    };
    if (module.frameworks.count() != 0) @panic("offline assets link native frameworks");
}

/// Keep the actual inference qualification test's imports and runner.
pub fn addPjrtQualificationProbe(b: *std.Build, artifact: *std.Build.Step.Compile) bool {
    if (!artifact.kind.isTest() or artifact.test_runner == null) return false;
    // The hardware gate shares this module. Select the ordinary test artifact
    // deterministically before replacing the shared source, regardless of map order.
    if (!std.mem.eql(u8, artifact.name, "test")) return false;
    const source = artifact.root_module.root_source_file orelse return false;
    switch (source) {
        .src_path => |path| if (!std.mem.eql(u8, path.sub_path, "src/inference.zig") and
            !std.mem.endsWith(u8, path.sub_path, "/src/inference.zig")) return false,
        else => return false,
    }
    artifact.root_module.root_source_file = b.addWriteFiles().add("pjrt_test.zig",
        \\test "PJRT cache probe" {
        \\    const revision = @import("pjrt").cache_test_revision;
        \\    try @import("std").testing.expect(revision > 0);
        \\    @import("std").debug.print("PJRT_REVISION {d}\n", .{revision});
        \\}
    );
    artifact.filters = &.{"PJRT cache probe"};
    b.step("cache-pjrt-tests", "Exercise actual PJRT qualification imports").dependOn(&b.addRunArtifact(artifact).step);
    return true;
}

// Follow generated sources as well as explicit steps, without freezing module
// graphs before the fixture replaces the expensive compilation bodies.
pub fn collectSteps(step: *std.Build.Step, steps: *std.AutoHashMap(*std.Build.Step, void), modules: *std.AutoHashMap(*std.Build.Module, void)) void {
    if ((steps.getOrPut(step) catch @panic("OOM")).found_existing) return;
    for (step.dependencies.items) |dependency| collectSteps(dependency, steps, modules);
    if (step.cast(std.Build.Step.Compile)) |artifact| collectModules(artifact.root_module, steps, modules);
}

fn collectModules(module: *std.Build.Module, steps: *std.AutoHashMap(*std.Build.Step, void), modules: *std.AutoHashMap(*std.Build.Module, void)) void {
    if ((modules.getOrPut(module) catch @panic("OOM")).found_existing) return;
    // Zig adds these implicit edges when serializing a configured graph. The
    // audit inspects it earlier, while generated inputs are still lazy paths.
    if (module.root_source_file) |source| collectGeneratedInput(module, source, steps, modules);
    for (module.link_objects.items) |object| switch (object) {
        .other_step => |artifact| collectSteps(&artifact.step, steps, modules),
        .static_path, .assembly_file => |path| collectGeneratedInput(module, path, steps, modules),
        .c_source_file => |source| collectGeneratedInput(module, source.file, steps, modules),
        .c_source_files => |sources| collectGeneratedInput(module, sources.root, steps, modules),
        .win32_resource_file => |source| {
            collectGeneratedInput(module, source.file, steps, modules);
            for (source.include_paths) |path| collectGeneratedInput(module, path, steps, modules);
        },
        .system_lib => {},
    };
    for (module.include_dirs.items) |dir| switch (dir) {
        .other_step => |artifact| collectSteps(&artifact.step, steps, modules),
        .config_header_step => |header| collectSteps(&header.step, steps, modules),
        inline else => |path| collectGeneratedInput(module, path, steps, modules),
    };
    for (module.lib_paths.items) |path| collectGeneratedInput(module, path, steps, modules);
    for (module.rpaths.items) |rpath| if (rpath == .lazy_path) collectGeneratedInput(module, rpath.lazy_path, steps, modules);
    for (module.import_table.values()) |dependency| collectModules(dependency, steps, modules);
}

fn collectGeneratedInput(module: *std.Build.Module, path: std.Build.LazyPath, steps: *std.AutoHashMap(*std.Build.Step, void), modules: *std.AutoHashMap(*std.Build.Module, void)) void {
    if (path == .generated) collectSteps(module.owner.graph.generated_files.items[@backingInt(path.generated.index)], steps, modules);
}

/// Check the actual parser test run remains reachable from normal entrypoints.
pub fn addOnnxTestChecks(b: *std.Build) void {
    const owner = b.top_level_steps.get("lib-onnx-test") orelse b.top_level_steps.get("test-onnx-graph") orelse return;
    var steps = std.AutoHashMap(*std.Build.Step, void).init(b.allocator);
    var modules = std.AutoHashMap(*std.Build.Module, void).init(b.allocator);
    collectSteps(&owner.step, &steps, &modules);
    var data_run: ?*std.Build.Step.Run = null;
    var iterator = steps.keyIterator();
    while (iterator.next()) |entry| {
        const run = entry.*.cast(std.Build.Step.Run) orelse continue;
        for (run.step.dependencies.items) |dependency| {
            const artifact = dependency.cast(std.Build.Step.Compile) orelse continue;
            const source = artifact.root_module.root_source_file orelse continue;
            if (artifact.kind.isTest() and std.mem.endsWith(u8, sourcePath(b, source), "/onnx/src/data.zig")) data_run = run;
        }
    }
    const run = data_run orelse @panic("ONNX aggregate omits its data tests");
    if (b.top_level_steps.get("lib-test")) |libraries| {
        var library_steps = std.AutoHashMap(*std.Build.Step, void).init(b.allocator);
        var library_modules = std.AutoHashMap(*std.Build.Module, void).init(b.allocator);
        collectSteps(&libraries.step, &library_steps, &library_modules);
        if (!library_steps.contains(&run.step)) @panic("library aggregate omits ONNX data tests");
    }
    b.step("cache-onnx-tests", "Run the parser tests from the actual ONNX aggregate").dependOn(&run.step);
}

fn sourcePath(b: *std.Build, path: std.Build.LazyPath) []const u8 {
    return switch (path) {
        .src_path => |source| source.owner.root.joinString(b.allocator, source.sub_path) catch @panic("OOM"),
        .dependency => |dependency| dependency.dependency.builder.root.joinString(b.allocator, dependency.sub_path) catch @panic("OOM"),
        .cwd_relative => |relative| relative,
        else => @panic("fixture expected a source file path"),
    };
}

/// Call only after auditing the complete production graph. Cache fixtures need
/// its construction and assertions, but serializing unrelated install/test
/// targets on every mutation probe dominates their configuration time.
/// Retained steps still traverse their real production dependencies.
pub fn retainCacheTargets(b: *std.Build, default_name: []const u8) void {
    const requested = b.option([]const u8, "cache-steps", "Serialize only these comma-separated fixture execution roots after auditing");
    b.default_step = &b.top_level_steps.get(default_name).?.step;
    if (requested) |names| {
        var selected = std.mem.splitScalar(u8, names, ',');
        while (selected.next()) |name| {
            if (b.top_level_steps.get(name)) |step| {
                b.default_step = &step.step;
                break;
            }
        }
    }
    var index = b.top_level_steps.count();
    while (index > 0) {
        index -= 1;
        const name = b.top_level_steps.keys()[index];
        var retain = std.mem.startsWith(u8, name, "cache-") or std.mem.startsWith(u8, name, "runtime-unit-");
        // These production commands have their own input-discovery contracts
        // in test_runtime_cache.py; retain the actual steps, not copies.
        for ([_][]const u8{ "lib-hash-test", "sql-grammar-generated-check", "regen-sql-grammar", "check-snowball", "regen-snowball" }) |contract| {
            if (std.mem.eql(u8, name, contract)) retain = true;
        }
        if (requested) |names| {
            retain = &b.top_level_steps.values()[index].step == b.default_step;
            var selected = std.mem.splitScalar(u8, names, ',');
            while (selected.next()) |wanted| {
                if (std.mem.eql(u8, name, wanted)) retain = true;
            }
        }
        if (!retain) b.top_level_steps.swapRemoveAt(index);
    }
}
