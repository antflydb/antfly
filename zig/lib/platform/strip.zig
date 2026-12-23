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

pub fn option(b: *std.Build) ?bool {
    return b.option(bool, "strip", "Omit debug information from binaries, benchmarks and tests (default on for native release modes)");
}

pub fn resolve(optimize: std.lang.Optimize, override: ?bool) bool {
    return override orelse (optimize != .debug);
}

test "strip follows the build mode unless explicitly overridden" {
    try std.testing.expect(!resolve(.debug, null));
    try std.testing.expect(resolve(.safe, null));
    try std.testing.expect(resolve(.fast, null));
    try std.testing.expect(resolve(.small, null));
    inline for (.{ .debug, .safe, .fast, .small }) |mode| {
        try std.testing.expect(resolve(mode, true));
        try std.testing.expect(!resolve(mode, false));
    }
}

pub fn setStripRecursively(module: *std.Build.Module, visited: *std.AutoHashMap(*std.Build.Module, void)) void {
    const result = visited.getOrPut(module) catch @panic("OOM");
    if (result.found_existing) return;

    module.strip = true;
    // Zig test roots otherwise retain error tracing while stripped provider
    // archives disable it. Io futures contain trace-dependent native state;
    // make that ABI choice explicit for every participant in this profile.
    module.error_tracing = false;
    for (module.import_table.values()) |imported_module| {
        setStripRecursively(imported_module, visited);
    }
}

pub fn isStrippedArm64LinuxDebug(target: std.Target, optimize: ?std.lang.Optimize, strip: bool) bool {
    return target.cpu.arch == .aarch64 and target.os.tag == .linux and target.abi == .gnu and optimize == .debug and strip;
}

test "stripped ARM64 Linux Debug settings apply only to the GNU Debug target" {
    const arm = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .gnu });
    try std.testing.expect(isStrippedArm64LinuxDebug(arm, .debug, true));
    try std.testing.expect(!isStrippedArm64LinuxDebug(arm, .fast, true));
    try std.testing.expect(!isStrippedArm64LinuxDebug(arm, .debug, false));
    var other = arm;
    other.abi = .musl;
    try std.testing.expect(!isStrippedArm64LinuxDebug(other, .debug, true));
    other = arm;
    other.cpu.arch = .x86_64;
    try std.testing.expect(!isStrippedArm64LinuxDebug(other, .debug, true));
}

/// Shared imports must use the same debug-information profile as every
/// consumer. LLVM can crash when an unstripped test references declarations
/// from a module stripped by a production archive in the same build graph.
pub fn apply(b: *std.Build, strip: bool) void {
    // Keep the default Debug path cheap. An explicit opt-out must also
    // reach modules whose optimization differs from the product mode.
    if (!strip and !b.user_input_options.contains("strip")) return;
    var steps = std.AutoHashMap(*std.Build.Step, void).init(b.allocator);
    defer steps.deinit();
    var modules = std.AutoHashMap(*std.Build.Module, void).init(b.allocator);
    defer modules.deinit();
    for (b.top_level_steps.values()) |root| stripStep(&root.step, strip, &steps, &modules);
}

fn stripStep(step: *std.Build.Step, strip: bool, steps: *std.AutoHashMap(*std.Build.Step, void), modules: *std.AutoHashMap(*std.Build.Module, void)) void {
    if ((steps.getOrPut(step) catch @panic("OOM")).found_existing) return;
    if (step.cast(std.Build.Step.Compile)) |artifact| native: {
        // Browser and serverless builds own their debug profiles. Still visit
        // step dependencies so host-side tools are handled independently.
        if (artifact.rootModuleTarget().cpu.arch.isWasm()) break :native;
        if (strip) setStripRecursively(artifact.root_module, modules);
        // Public API and CAPI test objects exceed AArch64 branch range in a
        // single text section. The final ELF link can thunk between sections.
        if (strip and artifact.kind == .test_obj) {
            const target = (artifact.root_module.resolved_target orelse step.owner.graph.host).result;
            if (isStrippedArm64LinuxDebug(target, artifact.root_module.optimize, true)) artifact.link_function_sections = true;
        }
        // Library dependencies are added by Build.Serialize after build()
        // returns. Follow the authored links now so their roots receive the
        // same profile as the consumer rather than retaining debug tracing.
        for (artifact.root_module.getGraph().modules) |module| {
            // Only Small implicitly strips when this setting is unset.
            if (!strip and module.optimize == .small and module.strip == null) module.strip = false;
            for (module.link_objects.items) |link| if (link == .other_step)
                stripStep(&link.other_step.step, strip, steps, modules);
        }
    }
    // Host generators own their compilation profile. Changing their binary
    // changes generated source paths even when the output bytes are identical.
    // Skip just the generator edge, so installed products and test runs still
    // receive the native policy through their own steps.
    const generator = if (step.cast(std.Build.Step.Run)) |run| hostGenerator(run) else null;
    for (step.dependencies.items) |dependency| {
        if (dependency != generator) stripStep(dependency, strip, steps, modules);
    }
}

fn hostGenerator(run: *std.Build.Step.Run) ?*std.Build.Step {
    const exe = run.producer orelse return null;
    if (exe.kind != .exe or exe.root_module.optimize != .safe or
        !exe.root_module.resolved_target.?.query.eql(run.step.owner.graph.host.query)) return null;
    // A generator can also run in check-only mode without output arguments.
    // Respect a pinned host profile on those runs. Source-less test linkers
    // also start with strip=false, but must follow their test objects.
    if (exe.root_module.root_source_file != null and exe.root_module.strip == false) return &exe.step;
    for (run.argv.items) |arg| switch (arg) {
        .output_file, .output_directory, .output_file_dep => return &exe.step,
        else => {},
    };
    return null;
}
