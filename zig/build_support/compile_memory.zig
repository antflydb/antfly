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

/// Reserve 20% above peak, rounded up to Zig's 256-byte units.
pub fn reservationForPeak(peak: u64) u64 {
    return @divCeil(peak * 6, 5 * 256) * 256;
}

/// One row per compiler in the remote-only server link. Each peak is
/// bytes, never a sum of process peaks. A missing observation preserves
/// the existing reservation. See COMPILATION.md for the measurement runs.
pub const StrippedRemote = enum {
    darwin_debug,
    linux_debug,
    darwin_fast,
    linux_fast,

    pub fn select(host: std.Target, target: std.Target, optimize: std.lang.Optimize, strip: bool, local_inference: bool, sanitize_thread: bool) ?StrippedRemote {
        if (!std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0") or
            (optimize != .debug and optimize != .fast) or !strip or local_inference or sanitize_thread or
            host.os.tag != target.os.tag or host.cpu.arch != target.cpu.arch) return null;
        if (host.os.tag == .macos and host.cpu.arch == .aarch64 and target.cpu.model == host.cpu.model and
            target.cpu.features.eql(host.cpu.features)) return if (optimize == .debug) .darwin_debug else .darwin_fast;
        if (host.abi == .gnu and linuxBaselineCx16(target)) return if (optimize == .debug) .linux_debug else .linux_fast;
        return null;
    }

    const Measurement = struct {
        name: []const u8,
        darwin_debug: ?u64 = null,
        darwin_debug_timed: ?u64 = null,
        linux_debug_timed: ?u64 = null,
        linux_debug: ?u64 = null,
        darwin_fast: ?u64 = null,
        linux_fast: ?u64 = null,
    };
    // Zig 0.17 truncates MaxRSS to decimal G/M. Use the next whole
    // unit when the only reading is truncated or it exceeds the RSS sampler.
    const MB = 1_000_000;
    const GB = 1_000_000_000;
    const measurements = [_]Measurement{
        // Linux Fast API at e4ef519022. Keep larger historical consumer peaks.
        // Linux Fast storage kernel and serverless from jobs in 53072200036.
        // Use the larger of sampled RSS and the single-job process high water mark.
        .{ .name = "antfly-runtime-api_kernel", .darwin_debug = 11_895_603_200, .linux_debug = 15 * GB, .darwin_fast = 25_219_956_736, .linux_fast = 11_310_477_312 },
        // Short-lived operation owners use the next MB above Zig's MaxRSS.
        .{ .name = "antfly-restore-coordinator", .darwin_debug = 100 * MB, .linux_debug = 125 * MB, .darwin_fast = 111 * MB, .linux_fast = 134 * MB },
        .{ .name = "antfly-backup-coordinator", .darwin_debug = 102 * MB, .linux_debug = 125 * MB, .darwin_fast = 109 * MB, .linux_fast = 132 * MB },
        .{ .name = "antfly-query-coordinator", .darwin_debug = 100 * MB, .linux_debug = 125 * MB, .darwin_fast = 109 * MB, .linux_fast = 133 * MB },
        // Cold, isolated frontend compiles. Rebuilding the grammar with
        // cached dependencies takes considerably less memory.
        .{ .name = "antfly-sql-compiler", .darwin_debug = 1_146_028_032, .linux_debug = 1_239_732_224, .darwin_fast = 1_162_100_736 },
        .{ .name = "antfly-storage-kernel", .darwin_debug_timed = 13_207_764_992, .darwin_debug = 11_249_745_920, .linux_debug = 13 * GB, .darwin_fast = 23_827_415_040, .linux_fast = 11_237_855_232 },
        // Opt-in staging. Backend peaks include the concurrent Clang child.
        .{ .name = "antfly-runtime-api_kernel-bc", .linux_debug = 6_038_634_496, .linux_debug_timed = 8_516_177_920, .darwin_debug = 6_318_620_672, .darwin_debug_timed = 10 * GB },
        .{ .name = "antfly-storage-kernel-bc", .linux_debug = 7_393_394_688, .linux_debug_timed = 9_030_660_096, .darwin_debug = 6_684_786_688, .darwin_debug_timed = 9_647_112_192 },
        .{ .name = "antfly-runtime-api_kernel-codegen", .linux_debug = 7_474_970_624, .darwin_debug = 8_252_112_896 },
        .{ .name = "antfly-storage-kernel-codegen", .linux_debug = 7_994_195_968, .darwin_debug = 8_414_674_944 },
        .{ .name = "antfly-storage-engine", .darwin_debug = 11 * GB, .linux_debug = 13 * GB, .darwin_fast = 22_377_906_176, .linux_fast = 8 * GB },
        .{ .name = "antfly-runtime-distributed", .darwin_debug = 8_763_883_520, .linux_debug = 10 * GB, .darwin_fast = 19_417_579_520, .linux_fast = 8_901_222_400 },
        .{ .name = "antfly-runtime-serverless", .darwin_debug_timed = 6_541_869_056, .darwin_debug = 4_777_213_952, .linux_debug = 6 * GB, .darwin_fast = 7_719_124_992, .linux_fast = 4_531_306_496 },
        .{ .name = "antfly-runtime-cli", .darwin_debug = 2_443_919_360, .linux_debug = 3 * GB, .darwin_fast = 3_580_870_656 },
        .{ .name = "antfly-runtime-local_query", .darwin_debug = 174 * MB, .linux_debug = 187 * MB, .darwin_fast = 145 * MB },
        .{ .name = "antfly-runtime-enrichment_compute", .darwin_debug = 1_322_975_232, .linux_debug = 2 * GB, .darwin_fast = 1_461_878_784, .linux_fast = 707 * MB },
        .{ .name = "antfly-storage-ordinals", .linux_debug_timed = 306_208_768, .darwin_debug_timed = 306_200_576, .darwin_debug = 140 * MB, .linux_debug = 161 * MB, .darwin_fast = 121 * MB, .linux_fast = 138 * MB },
        .{ .name = "antfly-unicode-slug-tables", .linux_debug_timed = 285_327_360, .darwin_debug_timed = 292_405_248, .darwin_debug = 117 * MB, .linux_debug = 133 * MB, .darwin_fast = 115 * MB, .linux_fast = 132 * MB },
        .{ .name = "antfly-runtime-tables", .linux_debug_timed = 386_269_184, .darwin_debug_timed = 413_204_480, .darwin_debug = 231 * MB, .linux_debug = 226 * MB, .darwin_fast = 242 * MB, .linux_fast = 224 * MB },
        .{ .name = "antfly-pdf-font-assets", .linux_debug_timed = 331_649_024, .darwin_debug_timed = 336_691_200, .darwin_debug = 170 * MB, .linux_debug = 183 * MB, .darwin_fast = 146 * MB, .linux_fast = 157 * MB },
        .{ .name = "antfly-build-info", .darwin_debug = 98 * MB, .linux_debug = 94 * MB, .darwin_fast = 103 * MB, .linux_fast = 123 * MB },
        .{ .name = "antfly-debug-entry", .darwin_debug = 442 * MB },
        .{ .name = "antfly-server-entry", .darwin_fast = 471 * MB },
        // Both Darwin profiles compile the same fast ubsan_rt root with
        // bundled compiler-rt. A cold ARM64 build peaked at 228,212,736 B.
        .{ .name = "antfly-native-executable-runtime", .darwin_debug = 228_212_736, .darwin_fast = 228_212_736 },
        .{ .name = "antfly", .linux_debug = 4 * GB, .darwin_fast = 1_871_790_080 },
    };

    pub fn reservation(self: StrippedRemote, name: []const u8, optimize: ?std.lang.Optimize) ?u64 {
        return self.compilerReservation(name, optimize, false);
    }

    pub fn compilerReservation(self: StrippedRemote, name: []const u8, optimize: ?std.lang.Optimize, time_report: bool) ?u64 {
        // Darwin's Debug entry links a separate fast compiler runtime.
        const mode: std.lang.Optimize = switch (self) {
            .darwin_debug => if (std.mem.eql(u8, name, "antfly-native-executable-runtime")) .fast else .debug,
            .linux_debug => .debug,
            .darwin_fast, .linux_fast => .fast,
        };
        if (optimize != mode) return null;
        for (measurements) |row| {
            if (!std.mem.eql(u8, row.name, name)) continue;
            // Timing instrumentation retains per-declaration data until exit.
            const timed_peak = if (time_report) switch (self) {
                .darwin_debug => row.darwin_debug_timed,
                .linux_debug => row.linux_debug_timed,
                else => null,
            } else null;
            const peak = timed_peak orelse switch (self) {
                inline else => |profile| @field(row, @tagName(profile)),
            } orelse return null;
            return reservationForPeak(peak);
        }
        return null;
    }

    /// The focused runtime-unit steps depend on these same compile nodes.
    /// Limit the walk to the actual server link to avoid matching tests,
    /// independently composed providers or the shared library named antfly.
    pub fn apply(self: StrippedRemote, b: *std.Build, server: *std.Build.Step, timed: bool) void {
        var steps = std.AutoHashMap(*std.Build.Step, void).init(b.allocator);
        defer steps.deinit();
        collectSteps(server, &steps, false);
        var it = steps.keyIterator();
        while (it.next()) |step| {
            const artifact = step.*.cast(std.Build.Step.Compile) orelse continue;
            if (artifact.root_module.strip != true) continue;
            const name = if (artifact.root_module.import_table.contains("antfly_archive_source"))
                b.fmt("{s}-codegen", .{artifact.name})
            else
                artifact.name;
            if (self.compilerReservation(name, artifact.root_module.optimize, timed)) |bytes|
                artifact.step.max_rss = bytes;
        }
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
