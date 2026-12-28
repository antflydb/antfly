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

pub const ModuleOptions = struct {
    root_source_file: std.Build.LazyPath,
    filesystem_capacity_source_file: std.Build.LazyPath,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    link_libc: bool,
    single_threaded: ?bool = null,
};

pub fn createModule(b: *std.Build, options: ModuleOptions) *std.Build.Module {
    return configureModule(b.createModule(createOptions(options)), options);
}

pub fn addModule(b: *std.Build, name: []const u8, options: ModuleOptions) *std.Build.Module {
    return configureModule(b.addModule(name, createOptions(options)), options);
}

fn createOptions(options: ModuleOptions) std.Build.Module.CreateOptions {
    return .{
        .root_source_file = options.root_source_file,
        .target = options.target,
        .optimize = options.optimize,
        .link_libc = options.link_libc,
        .single_threaded = options.single_threaded,
    };
}

pub fn addFilesystemCapacitySource(
    module: *std.Build.Module,
    source_file: std.Build.LazyPath,
    target: std.Build.ResolvedTarget,
) void {
    if (!filesystemCapacitySupported(target)) return;
    module.addCSourceFile(.{
        .file = source_file,
        .flags = &.{"-std=c11"},
    });
}

fn filesystemCapacitySupported(target: std.Build.ResolvedTarget) bool {
    return switch (target.result.os.tag) {
        .linux, .macos, .freebsd, .netbsd, .openbsd, .dragonfly, .illumos => true,
        else => false,
    };
}

pub fn addNativeFdCacheSource(module: *std.Build.Module, filesystem_source: std.Build.LazyPath, target: std.Build.ResolvedTarget) void {
    if (!filesystemCapacitySupported(target)) return;
    module.addCSourceFile(.{
        .file = filesystem_source.dirname().path(module.owner, "native_fd_cache.c"),
        .flags = &.{ "-std=c11", "-ffreestanding" },
    });
}

fn configureModule(module: *std.Build.Module, options: ModuleOptions) *std.Build.Module {
    if (options.link_libc) {
        addFilesystemCapacitySource(module, options.filesystem_capacity_source_file, options.target);
    }
    if (options.target.result.os.tag == .linux or options.link_libc) {
        addNativeFdCacheSource(module, options.filesystem_capacity_source_file, options.target);
    }
    return module;
}

/// Register the same unit and process-lifecycle checks in either build graph.
pub fn addTests(b: *std.Build, options: struct {
    root: std.Build.LazyPath,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    link_libc: bool,
}) struct {
    unit: *std.Build.Step.Run,
    process: ?*std.Build.Step,
    one_shot_unit: *std.Build.Step.Run,
    one_shot_process: ?*std.Build.Step,
} {
    const target = options.target;
    const optimize = options.optimize;
    const link_libc = options.link_libc;
    const supervisor = b.createModule(.{
        .root_source_file = options.root.path(b, "src/inference_process_supervisor.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = link_libc,
    });
    const unit = b.addTest(.{ .root_module = supervisor });
    const atomic_tests = b.addTest(.{ .root_module = b.createModule(.{
        .root_source_file = options.root.path(b, "src/atomic.zig"),
        .target = target,
        .optimize = optimize,
    }) });
    const run_atomic_tests = b.addRunArtifact(atomic_tests);
    const entropy_tests = b.addTest(.{ .root_module = b.createModule(.{
        .root_source_file = options.root.path(b, "src/entropy.zig"),
        .target = target,
        .optimize = optimize,
    }) });
    const run_entropy_tests = b.addRunArtifact(entropy_tests);
    const resource_policy_tests = b.addTest(.{ .root_module = b.createModule(.{
        .root_source_file = options.root.path(b, "src/resource_policy.zig"),
        .target = target,
        .optimize = optimize,
    }) });
    const run_resource_policy_tests = b.addRunArtifact(resource_policy_tests);
    const run_unit = b.addRunArtifact(unit);
    run_unit.step.dependOn(&run_resource_policy_tests.step);
    for ([_][]const u8{ "src/allocator.zig", "src/process_memory.zig" }) |source| {
        const tests = b.addTest(.{ .root_module = b.createModule(.{
            .root_source_file = options.root.path(b, source),
            .target = target,
            .optimize = optimize,
            .link_libc = link_libc,
        }) });
        run_unit.step.dependOn(&b.addRunArtifact(tests).step);
    }
    run_unit.step.dependOn(&run_atomic_tests.step);
    run_unit.step.dependOn(&run_entropy_tests.step);
    const one_shot = b.createModule(.{
        .root_source_file = options.root.path(b, "src/one_shot_process.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = link_libc,
    });
    const one_shot_unit = b.addTest(.{ .root_module = one_shot });
    var process: ?*std.Build.Step = null;
    var one_shot_process: ?*std.Build.Step = null;
    if (target.result.os.tag == .linux or target.result.os.tag == .macos) {
        const fixture = b.addExecutable(.{
            .name = "inference-supervisor-fixture",
            .root_module = b.createModule(.{
                .root_source_file = options.root.path(b, "tests/inference_supervisor_fixture.zig"),
                .target = target,
                .optimize = optimize,
                .link_libc = link_libc,
                .imports = &.{.{ .name = "supervisor", .module = supervisor }},
            }),
        });
        process = addNativeProcessTest(b, fixture, options.root.path(b, "tests/test_inference_supervisor.py"));
        const platform = createModule(b, .{
            .root_source_file = options.root.path(b, "src/root.zig"),
            .filesystem_capacity_source_file = options.root.path(b, "src/filesystem_capacity.c"),
            .target = target,
            .optimize = optimize,
            .link_libc = link_libc,
        });
        const one_shot_fixture = b.addExecutable(.{
            .name = "one-shot-process-fixture",
            .root_module = b.createModule(.{
                .root_source_file = options.root.path(b, "tests/one_shot_process_fixture.zig"),
                .target = target,
                .optimize = optimize,
                .link_libc = link_libc,
                .imports = &.{.{ .name = "platform", .module = platform }},
            }),
        });
        one_shot_process = addNativeProcessTest(b, one_shot_fixture, options.root.path(b, "tests/test_one_shot_process.py"));
    }
    return .{
        .unit = run_unit,
        .process = process,
        .one_shot_unit = b.addRunArtifact(one_shot_unit),
        .one_shot_process = one_shot_process,
    };
}

/// Fixtures that spawn target executables directly require a native executor.
/// Ordinary unit tests retain std.Build.addRunArtifact emulator support.
pub fn canRunNativeProcess(b: *std.Build, fixture: *std.Build.Step.Compile) bool {
    const target = fixture.root_module.resolved_target.?.result;
    // Static libc does not require the target's dynamic linker to be installed
    // on the host. Zig defaults musl executables to static linkage.
    const dynamic_libc = (fixture.root_module.link_libc orelse false) and
        fixture.linkage != .static and (!target.isMuslLibC() or fixture.linkage == .dynamic);
    const executor = std.zig.system.getExternalExecutor(b.graph.io, &target, .{
        .link_libc = dynamic_libc,
        .link_mode = fixture.linkage orelse if (target.isMuslLibC()) .static else .dynamic,
        .host_cpu_arch = b.graph.host.result.cpu.arch,
        .host_os_tag = b.graph.host.result.os.tag,
    });
    return executor == .native;
}

pub fn addNativeProcessTest(b: *std.Build, fixture: *std.Build.Step.Compile, script: std.Build.LazyPath) *std.Build.Step {
    if (canRunNativeProcess(b, fixture)) {
        const run = b.addSystemCommand(&.{"python3"});
        run.addFileArg2(script, .{ .make_absolute = true });
        run.addArtifactArg2(fixture, .{ .make_absolute = true });
        return &run.step;
    }
    const skipped = b.step(b.fmt("skip {s} process checks (requires a native host target)", .{fixture.name}), "Requires a native executor");
    skipped.dependOn(&fixture.step);
    return skipped;
}

pub fn addMacosSdkPaths(b: *std.Build, module: *std.Build.Module, target: std.Build.ResolvedTarget) void {
    if (target.result.os.tag != .macos) return;
    const sdk_root = macosSdkRoot(b, target) orelse return;
    module.addSystemIncludePath(sdk_root.path(b, "usr/include"));
    module.addLibraryPath(sdk_root.path(b, "usr/lib"));
    // SDK headers are system headers even with an explicit older deployment
    // target. Keep their legacy declarations out of consumers' -Werror policy.
    module.addSystemFrameworkPath(sdk_root.path(b, "System/Library/Frameworks"));
}

fn macosSdkRoot(b: *std.Build, target: std.Build.ResolvedTarget) ?std.Build.LazyPath {
    const key = "antfly_macos_sdk_root";
    if (b.named_lazy_paths.get(key)) |root| return root;
    // Declare once even when discovery fails and another owner retries it.
    const explicit = if (!b.available_options_map.contains("macos-sdk"))
        b.option([]const u8, "macos-sdk", "Explicit macOS SDK root (otherwise SDK_PATH or xcrun)")
    else
        null;
    const sdk_root = explicit orelse b.graph.environ_map.get("SDK_PATH") orelse sdk: {
        // Automatic selection depends on Xcode's external configuration. Keep
        // rediscovering it; explicit SDK inputs can reuse configure results.
        b.graph.poisonCache();
        break :sdk std.zig.system.darwin.getSdk(b.allocator, b.graph.io, &target.result) orelse return null;
    };
    const root = b.graph.cwdRelativePath(sdk_root);
    b.dependOnDirectoryMetadata(root);
    b.addNamedLazyPath(key, root);
    return root;
}

/// Pass the selected SDK to the compiler and translator, rather than adding
/// fallback search paths behind Zig's automatically discovered libc.
pub fn macosSdkLibCFile(b: *std.Build, target: std.Build.ResolvedTarget) ?std.Build.LazyPath {
    if (target.result.os.tag != .macos) return null;
    const key = "antfly_macos_sdk_libc";
    if (b.named_lazy_paths.get(key)) |file| return file;
    const root = macosSdkRoot(b, target) orelse return null;
    const sdk = std.Io.Dir.cwd().realPathFileAlloc(b.graph.io, root.relative.sub_path, b.allocator) catch |err|
        std.debug.panic("cannot resolve macOS SDK: {t}", .{err});
    const file = b.addWriteFiles().add("macos-sdk-libc.txt", b.fmt(
        "include_dir={s}/usr/include\nsys_include_dir={s}/usr/include\ncrt_dir={s}/usr/lib\ncc_dir=\nmsvc_lib_dir=\nkernel32_lib_dir=\ndarwin_sdk_dir={s}\n",
        .{ sdk, sdk, sdk, sdk },
    ));
    b.addNamedLazyPath(key, file);
    return file;
}

/// Match the selected SDK, including an explicit -Dmacos-sdk-root override.
/// Unknown SDK metadata must not select measured compiler admission claims.
pub fn macosSdkMatchesVersion(b: *std.Build, target: std.Build.ResolvedTarget, version: []const u8) bool {
    const root = macosSdkRoot(b, target) orelse return false;
    const settings = root.path(b, "SDKSettings.json");
    if (settings != .relative) return false;
    if (settings.relative.base != .cwd) return false;
    b.dependOnFileContents(settings);
    const path = settings.relative;
    const bytes = std.Io.Dir.cwd().readFileAlloc(b.graph.io, path.sub_path, b.allocator, .limited(4 * 1024 * 1024)) catch return false;
    defer b.allocator.free(bytes);
    const parsed = std.json.parseFromSlice(struct { Version: []const u8 }, b.allocator, bytes, .{ .ignore_unknown_fields = true }) catch return false;
    defer parsed.deinit();
    return std.mem.eql(u8, parsed.value.Version, version);
}

/// Configure every macOS artifact after its owners have constructed the graph,
/// including linked libraries and generated host tools.
pub fn finalizeMacosSdk(b: *std.Build) void {
    // Host generators can target macOS even when the product targets Linux or
    // wasm. Select the SDK lazily for those artifacts too, so their libc input
    // does not change with the product target.
    if (!b.named_lazy_paths.contains("antfly_macos_sdk_root") and b.graph.host.result.os.tag != .macos) return;
    var steps: std.AutoHashMap(*std.Build.Step, void) = .init(b.allocator);
    var modules: std.AutoHashMap(*std.Build.Module, void) = .init(b.allocator);
    for (b.top_level_steps.values()) |top| visitSdkStep(b, &top.step, &steps, &modules);
}

fn visitSdkStep(b: *std.Build, step: *std.Build.Step, steps: *std.AutoHashMap(*std.Build.Step, void), modules: *std.AutoHashMap(*std.Build.Module, void)) void {
    if ((steps.getOrPut(step) catch @panic("OOM")).found_existing) return;
    // setLibCFile adds a dependency; traverse existing dependencies first.
    for (step.dependencies.items) |dependency| visitSdkStep(b, dependency, steps, modules);
    if (step.cast(std.Build.Step.Compile)) |artifact| {
        if (artifact.root_module.resolved_target) |target| {
            if (target.result.os.tag == .macos and artifact.libc_file == null)
                artifact.setLibCFile(macosSdkLibCFile(b, target));
        }
        visitSdkModule(b, artifact.root_module, steps, modules);
    }
}

fn visitSdkModule(b: *std.Build, module: *std.Build.Module, steps: *std.AutoHashMap(*std.Build.Step, void), modules: *std.AutoHashMap(*std.Build.Module, void)) void {
    if ((modules.getOrPut(module) catch @panic("OOM")).found_existing) return;
    if (module.root_source_file) |source| switch (source) {
        .generated => |generated| visitSdkStep(b, b.graph.generated_files.items[@backingInt(generated.index)], steps, modules),
        else => {},
    };
    for (module.link_objects.items) |object| switch (object) {
        .other_step => |artifact| visitSdkStep(b, &artifact.step, steps, modules),
        else => {},
    };
    for (module.import_table.values()) |dependency| visitSdkModule(b, dependency, steps, modules);
}
