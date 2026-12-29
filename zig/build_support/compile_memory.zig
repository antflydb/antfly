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

pub fn linuxBaselineCx16(target: std.Target) bool {
    if (target.os.tag != .linux or target.cpu.arch != .x86_64 or target.abi != .gnu) return false;
    const baseline = std.Target.Cpu.baseline(.x86_64, target.os);
    var features = baseline.features;
    features.addFeature(@backingInt(std.Target.x86.Feature.cx16));
    return target.cpu.model == baseline.model and target.cpu.features.eql(features);
}

/// Stripped remote-only servers. Linux CI job 161941604148 reported 12G
/// for each storage compiler (less than 13 decimal GB). On Apple Silicon
/// the adapter and engine peaked at 9.66 and 7.96 GiB. Two 14 GiB claims
/// fit the bounded wrapper's 28.8 GiB budget on a 36 GiB host.
pub const StrippedRemoteDebug = struct {
    pub const storage = 14 * 1024 * 1024 * 1024;

    pub fn matches(host: std.Target, target: std.Target, optimize: std.lang.Optimize, strip: bool, local_inference: bool, sanitize_thread: bool) bool {
        if (!std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0") or
            optimize != .debug or !strip or local_inference or sanitize_thread or
            host.os.tag != target.os.tag or host.cpu.arch != target.cpu.arch) return false;
        return switch (host.os.tag) {
            .macos => host.cpu.arch == .aarch64 and target.cpu.model == host.cpu.model and
                target.cpu.features.eql(host.cpu.features),
            .linux => host.abi == .gnu and linuxBaselineCx16(target),
            else => false,
        };
    }
};

/// Compiler reservations from the native GNU ARM64 Nix release build on the Spark.
pub const Arm64GnuRelease = struct {
    const gib = 1024 * 1024 * 1024;
    pub const inference = 16 * gib;
    pub const storage = 20 * gib;
    pub const api = 22 * gib;
    pub const distributed = 14 * gib;

    pub fn matches(host: std.Target, target: std.Target, optimize: std.lang.Optimize, strip: bool) bool {
        return host.os.tag == .linux and host.cpu.arch == .aarch64 and target.os.tag == .linux and
            target.cpu.arch == .aarch64 and target.abi == .gnu and optimize == .fast and strip;
    }
};

// Match the dependencies std.Build.Serialize creates after build() returns.
// Generated roots,
// include files, and static-path objects can all introduce compiler dependencies.
fn moduleDependencies(artifact: *std.Build.Step.Compile, step: *std.Build.Step) void {
    for (artifact.root_module.getGraph().modules) |module| {
        if (module.root_source_file) |path| path.addStepDependencies(step);
        for (module.include_dirs.items) |include| switch (include) {
            .path, .path_system, .path_after, .framework_path, .framework_path_system, .embed_path => |path| path.addStepDependencies(step),
            .other_step => |other| {
                other.getEmittedIncludeTree().addStepDependencies(step);
                step.dependOn(&other.step);
            },
            .config_header_step => |other| step.dependOn(&other.step),
        };
        for (module.lib_paths.items) |path| path.addStepDependencies(step);
        for (module.rpaths.items) |rpath| switch (rpath) {
            .lazy_path => |path| path.addStepDependencies(step),
            .special => {},
        };
        for (module.link_objects.items) |link| switch (link) {
            .static_path, .assembly_file => |path| path.addStepDependencies(step),
            .other_step => |other| step.dependOn(&other.step),
            .system_lib => {},
            .c_source_file => |source| source.file.addStepDependencies(step),
            .c_source_files => |sources| sources.root.addStepDependencies(step),
            .win32_resource_file => |source| {
                source.file.addStepDependencies(step);
                for (source.include_paths) |path| path.addStepDependencies(step);
            },
        };
    }
}

pub fn collectSteps(step: *std.Build.Step, steps: *std.AutoHashMap(*std.Build.Step, void), comptime materialize: bool) void {
    if ((steps.getOrPut(step) catch @panic("OOM")).found_existing) return;
    if (step.cast(std.Build.Step.Compile)) |artifact| {
        if (materialize) {
            moduleDependencies(artifact, step);
        } else {
            // Inspect implied dependencies without changing the configured build graph.
            var implied = step.*;
            implied.dependencies = .empty;
            moduleDependencies(artifact, &implied);
            for (implied.dependencies.items) |dep| collectSteps(dep, steps, false);
        }
    }
    for (step.dependencies.items) |dep| collectSteps(dep, steps, materialize);
}

const Claim = struct { bytes: usize, matches: std.ArrayList(*std.Build.Step.Compile) = .empty };
const Claims = std.StringHashMap(Claim);

pub fn applyMemoryOverrides(b: *std.Build) void {
    const value = b.option([]const u8, "memory-overrides", "Override compiler reservations, e.g. inference=36GiB,antfly-storage-engine=24GiB") orelse return;
    var claims = Claims.init(b.allocator);
    defer claims.deinit();
    var entries = std.mem.splitScalar(u8, value, ',');
    while (entries.next()) |entry| {
        const split = std.mem.indexOfScalar(u8, entry, '=') orelse
            std.process.fatal("invalid -Dmemory-overrides entry '{s}'; expected NAME=SIZE", .{entry});
        const name = entry[0..split];
        const bytes = std.fmt.parseIntSizeSuffix(entry[split + 1 ..], 10) catch
            std.process.fatal("invalid memory reservation '{s}' for '{s}'", .{ entry[split + 1 ..], name });
        if (name.len == 0 or bytes == 0) std.process.fatal("compiler reservation requires a name and a positive size: '{s}'", .{entry});
        // The Zig scheduler stores the reservation in 256-byte units in a u32.
        const units = @divCeil(bytes, 256);
        if (units > std.math.maxInt(u32) or units > std.math.maxInt(usize) / 256)
            std.process.fatal("memory reservation exceeds the scheduler limit: '{s}'", .{entry});
        const artifact = if (std.mem.eql(u8, name, "inference")) "antfly-inference-core" else name;
        const result = claims.getOrPut(artifact) catch @panic("OOM");
        if (result.found_existing) std.process.fatal("duplicate memory override for '{s}'", .{artifact});
        result.value_ptr.* = .{ .bytes = units * 256 };
    }
    var steps = std.AutoHashMap(*std.Build.Step, void).init(b.allocator);
    defer steps.deinit();
    for (b.top_level_steps.values()) |root| collectSteps(&root.step, &steps, false);
    var compilers = steps.keyIterator();
    while (compilers.next()) |step| {
        const artifact = step.*.cast(std.Build.Step.Compile) orelse continue;
        if (claims.getPtr(artifact.name)) |claim| claim.matches.append(b.allocator, artifact) catch @panic("OOM");
    }
    var iter = claims.iterator();
    while (iter.next()) |entry| {
        const name = entry.key_ptr.*;
        const claim = entry.value_ptr;
        switch (claim.matches.items.len) {
            0 => std.process.fatal("no compiler artifact named '{s}' for -Dmemory-overrides", .{name}),
            1 => claim.matches.items[0].step.max_rss = claim.bytes,
            else => reportAmbiguousOverride(b, name, claim.matches.items),
        }
    }
}

fn reportAmbiguousOverride(b: *std.Build, name: []const u8, matches: []const *std.Build.Step.Compile) noreturn {
    const descriptions = b.allocator.alloc([]const u8, matches.len) catch @panic("OOM");
    for (matches, descriptions) |artifact, *description| {
        const root = if (artifact.root_module.root_source_file) |path| b.fmt("{f}", .{path}) else "link";
        const filter = if (artifact.filters.len > 0) b.fmt(" (filter: {s})", .{artifact.filters[0]}) else "";
        description.* = b.fmt("{s} [{s}]{s}", .{ artifact.step.name, root, filter });
    }
    std.mem.sortUnstable([]const u8, descriptions, {}, descriptionLessThan);

    std.log.err("ambiguous -Dmemory-overrides name '{s}' matches {d} compiler steps:", .{ name, matches.len });
    var remaining = descriptions;
    while (remaining.len > 0) {
        const description = remaining[0];
        var count: usize = 1;
        while (count < remaining.len and std.mem.eql(u8, remaining[count], description)) count += 1;
        const suffix = if (count > 1) b.fmt(" ({d} steps)", .{count}) else "";
        std.debug.print("  {s}{s}\n", .{ description, suffix });
        remaining = remaining[count..];
    }
    std.process.fatal("use a unique compiler artifact name for -Dmemory-overrides", .{});
}

fn descriptionLessThan(_: void, a: []const u8, b: []const u8) bool {
    return std.mem.lessThan(u8, a, b);
}
