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

//! Final shared-library exports belong to the public header, never to linked archives.
const std = @import("std");
const Arm64GnuRelease = @import("../compile_memory.zig").Arm64GnuRelease;

/// Executor owners and provider archives must share the internal Zig callback ABI.
pub const llvmBackend = @import("source_owner.zig").llvmBackend;

/// Only share the native frontend on profiles qualified by the paired
/// workloads. Linux x86_64 Fast loses more to the call than it saves.
pub fn sharedSqlCompiler(os: std.Target.Os.Tag, arch: std.Target.Cpu.Arch, optimize: std.lang.Optimize) bool {
    return switch (os) {
        .macos => arch == .aarch64 and (optimize == .debug or optimize == .fast),
        .linux => arch == .x86_64 and optimize == .debug,
        else => false,
    };
}

test "native SQL sharing is limited to measured profiles" {
    try std.testing.expect(sharedSqlCompiler(.macos, .aarch64, .debug));
    try std.testing.expect(sharedSqlCompiler(.macos, .aarch64, .fast));
    try std.testing.expect(sharedSqlCompiler(.linux, .x86_64, .debug));
    try std.testing.expect(!sharedSqlCompiler(.linux, .x86_64, .fast));
    try std.testing.expect(!sharedSqlCompiler(.linux, .aarch64, .debug));
    try std.testing.expect(!sharedSqlCompiler(.macos, .x86_64, .debug));
    try std.testing.expect(!sharedSqlCompiler(.wasi, .wasm32, .debug));
}

pub fn inferenceCompileMaxRss(os: std.Target.Os.Tag, shared: bool, measured_darwin: bool, measured_cross: bool) u64 {
    const gib = 1024 * 1024 * 1024;
    // Linux -> macOS SDK 26.1: 11G rounded MaxRSS, plus a GiB and 10%.
    if (os == .macos and shared and measured_cross) return 14 * gib;
    // Native SDK 26.6.2 / Zig 0.17 cold fast build: 24,912,183,296 bytes.
    // Keep more than 10% margin on unqualified native Darwin SDKs.
    if (os == .macos and shared) return (if (measured_darwin) @as(u64, 12) else 26) * gib;
    return (if (os == .macos and measured_darwin) @as(u64, 8) else 12) * gib;
}

// The server's symbol link is built separately from the stripped C ABI.
fn nativeLinuxSymbols(host: std.Target, target: std.Target, optimize: std.lang.Optimize, strip: bool) bool {
    return !strip and optimize == .fast and host.os.tag == .linux and host.cpu.arch == target.cpu.arch and
        target.os.tag == .linux and target.abi == .gnu;
}

pub fn nativeInferenceCompileMaxRss(host: std.Target, target: std.Target, profile: struct {
    optimize: std.lang.Optimize,
    inference_optimize: std.lang.Optimize,
    strip: bool,
    sanitize_thread: bool = false,
}, fallback: u64) u64 {
    if (nativeLinuxSymbols(host, target, profile.optimize, profile.strip)) {
        if (target.cpu.arch == .x86_64) return @max(fallback, 14 * 1024 * 1024 * 1024);
        // ARM64 keeps the larger native fast reservation below.
    }
    if (profile.inference_optimize == .fast and !profile.sanitize_thread and
        Arm64GnuRelease.matches(host, target, profile.optimize, profile.strip))
        return @max(fallback, Arm64GnuRelease.inference);
    // Apple Silicon to ARM64 Linux musl peaked at 14,183,366,656 bytes.
    if (host.os.tag == .macos and host.cpu.arch == .aarch64 and
        target.os.tag == .linux and target.cpu.arch == .aarch64 and target.abi == .musl and
        profile.strip and profile.optimize == .fast and profile.inference_optimize == .fast and !profile.sanitize_thread)
        return @max(fallback, 17 * 1024 * 1024 * 1024);
    // Native x86_64 unstripped Debug peaked at 15,781,371,904 bytes.
    if (!profile.strip and nativeLinuxX86Debug(host, target, profile.optimize)) return @max(fallback, 17 * 1024 * 1024 * 1024);
    if (host.os.tag != .linux or host.cpu.arch != .aarch64 or
        target.os.tag != .linux or target.cpu.arch != .aarch64 or target.abi != .gnu)
        return fallback;
    // Other native Debug/fast profiles retain their existing reservations.
    const measured_gib: u64 = switch (profile.optimize) {
        .debug => 17,
        .fast => 36,
        else => return fallback,
    };
    return @max(fallback, measured_gib * 1024 * 1024 * 1024);
}

test "Apple Silicon static Linux inference archive reserves measured peak" {
    const host = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos });
    const target = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .musl });
    const gib = 1024 * 1024 * 1024;
    const storage_peak = 20_788_314_112;
    try std.testing.expect(nativeStorageCompileMaxRss(host, target, .fast, true, 16 * gib) >= storage_peak + storage_peak / 4);
    try std.testing.expectEqual(16 * gib, nativeStorageCompileMaxRss(host, target, .fast, false, 16 * gib));
    const peak = 14_183_366_656;
    const claim = nativeInferenceCompileMaxRss(host, target, .{ .optimize = .fast, .inference_optimize = .fast, .strip = true }, 12 * gib);
    try std.testing.expect(claim >= peak + peak / 4);
    try std.testing.expectEqual(20 * gib, nativeInferenceCompileMaxRss(host, target, .{ .optimize = .fast, .inference_optimize = .fast, .strip = true }, 20 * gib));
    try std.testing.expectEqual(12 * gib, nativeInferenceCompileMaxRss(host, target, .{ .optimize = .fast, .inference_optimize = .debug, .strip = true }, 12 * gib));
}

test "native ARM64 GNU release archives use the same defaults for both products" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .gnu });
    const gib = 1024 * 1024 * 1024;
    try std.testing.expectEqual(16 * gib, nativeInferenceCompileMaxRss(linux, linux, .{ .optimize = .fast, .inference_optimize = .fast, .strip = true }, 12 * gib));
    try std.testing.expectEqual(36 * gib, nativeInferenceCompileMaxRss(linux, linux, .{ .optimize = .fast, .inference_optimize = .fast, .strip = true, .sanitize_thread = true }, 12 * gib));
    for ([_]std.lang.Optimize{ .debug, .safe, .small }) |mode|
        try std.testing.expectEqual(36 * gib, nativeInferenceCompileMaxRss(linux, linux, .{ .optimize = .fast, .inference_optimize = mode, .strip = true }, 12 * gib));
    try std.testing.expectEqual(20 * gib, nativeStorageCompileMaxRss(linux, linux, .fast, true, 16 * gib));
    try std.testing.expect(!Arm64GnuRelease.matches(linux, linux, .debug, true));
    try std.testing.expect(!Arm64GnuRelease.matches(linux, linux, .fast, false));
}

test "qualified inference core keeps peak margin and fits beside API compilation" {
    const gib = 1024 * 1024 * 1024;
    const claim = inferenceCompileMaxRss(.macos, true, true, false);
    // Fresh merged-main MaxRSS 9G upper bound, plus at least 25%.
    try std.testing.expect(claim >= 9 * gib + 9 * gib / 4);
    try std.testing.expect(claim + 14 * gib <= 28 * gib);
    try std.testing.expect(inferenceCompileMaxRss(.macos, true, false, false) + 14 * gib > 28 * gib);
    try std.testing.expectEqual(12 * gib, inferenceCompileMaxRss(.linux, true, false, false));
}

pub fn storageCompileMaxRss(os: std.Target.Os.Tag, measured_sdk27: bool, measured_darwin: bool, measured_cross: bool) u64 {
    const gib = 1024 * 1024 * 1024;
    // Linux -> macOS SDK 26.1: 13G rounded MaxRSS, plus a GiB and 10%.
    return @as(u64, if (os == .macos and measured_cross) 16 else if (measured_sdk27) 14 else if (os == .macos and !measured_darwin) 24 else 16) * gib;
}

fn nativeLinuxX86Debug(host: std.Target, target: std.Target, optimize: std.lang.Optimize) bool {
    return std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0") and
        host.os.tag == .linux and host.cpu.arch == .x86_64 and
        target.os.tag == .linux and target.cpu.arch == .x86_64 and target.abi == .gnu and
        optimize == .debug;
}

pub const linux_storage_bitcode_rss: u64 = 14 * 1024 * 1024 * 1024;
pub const linux_engine_archive_rss: u64 = 18 * 1024 * 1024 * 1024;

test "staged Linux storage owners reserve headroom for bitcode and physical codegen" {
    const bitcode_peaks = [_]u64{ 13_560_905_728, 13_395_902_464 };
    const archive_peak: u64 = 17_075_957_760;
    for (bitcode_peaks) |peak| try std.testing.expect(linux_storage_bitcode_rss >= peak + peak / 10);
    try std.testing.expect(linux_engine_archive_rss >= archive_peak + archive_peak / 10);
    try std.testing.expect(linux_engine_archive_rss < 19 * 1024 * 1024 * 1024);
}

pub const linuxBaselineCx16 = @import("../compile_memory.zig").linuxBaselineCx16;

pub fn nativeStorageCompileMaxRss(host: std.Target, target: std.Target, optimize: std.lang.Optimize, strip: bool, fallback: u64) u64 {
    // The Linux to Darwin release with symbols peaked at 32,173,969,408 bytes.
    if (!strip and optimize == .fast and host.os.tag == .linux and host.cpu.arch == .x86_64 and
        target.os.tag == .macos and target.cpu.arch == .aarch64)
        return @max(fallback, 33 * 1024 * 1024 * 1024);
    if (nativeLinuxSymbols(host, target, optimize, strip)) {
        if (target.cpu.arch == .x86_64) return @max(fallback, 19 * 1024 * 1024 * 1024);
        if (target.cpu.arch == .aarch64) return @max(fallback, 34 * 1024 * 1024 * 1024);
    }
    // Stripped Apple Silicon to Linux musl storage reached 20,788,314,112 bytes.
    if (strip and optimize == .fast and host.os.tag == .macos and host.cpu.arch == .aarch64 and
        target.os.tag == .linux and target.cpu.arch == .aarch64 and target.abi == .musl)
        return @max(fallback, 25 * 1024 * 1024 * 1024);
    if (Arm64GnuRelease.matches(host, target, optimize, strip)) return @max(fallback, Arm64GnuRelease.storage);
    // Wolfspider's native ReleaseFast storage provider peaked at 26,524,614,656
    // bytes. Keep the stripped, baseline and cross-target claims independent.
    if (!strip and optimize == .fast and host.os.tag == .macos and target.os.tag == .macos and
        host.cpu.arch == .aarch64 and target.cpu.arch == .aarch64 and
        target.cpu.model != std.Target.Cpu.baseline(.aarch64, target.os).model and
        target.cpu.model == host.cpu.model and target.cpu.features.eql(host.cpu.features))
        return @max(fallback, 28 * 1024 * 1024 * 1024);
    if (!nativeLinuxX86Debug(host, target, optimize)) return fallback;
    const gib: u64 = 1024 * 1024 * 1024;
    if (strip) return @max(fallback, 18 * gib);
    // Production baseline + CX16 peaked at 19,831,230,464 bytes.
    const claim = if (linuxBaselineCx16(target))
        19 * gib + 768 * 1024 * 1024
    else
        20 * gib;
    return @max(fallback, claim);
}

test "native M4 storage archive reserves its measured ReleaseFast compiler peak" {
    const m4 = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos, .cpu_model = .{ .explicit = &std.Target.aarch64.cpu.apple_m4 } });
    const gib: u64 = 1024 * 1024 * 1024;
    const peak: u64 = 26_524_614_656;
    try std.testing.expect(nativeStorageCompileMaxRss(m4, m4, .fast, false, 24 * gib) >= peak + peak / 10);
    try std.testing.expectEqual(24 * gib, nativeStorageCompileMaxRss(m4, m4, .fast, true, 24 * gib));
}

test "native Linux Debug provider claims cover archive peaks and fit the heavy runner" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .gnu });
    const gib: u64 = 1024 * 1024 * 1024;
    const peak: u64 = 19_831_230_464;
    var production = linux;
    production.cpu = std.Target.Cpu.baseline(.x86_64, linux.os);
    production.cpu.features.addFeature(@backingInt(std.Target.x86.Feature.cx16));
    const claim = nativeStorageCompileMaxRss(linux, production, .debug, false, 16 * gib);
    try std.testing.expect(claim >= peak + gib);
    try std.testing.expect(claim < 20 * gib);
    production.cpu.features.addFeature(@backingInt(std.Target.x86.Feature.avx2));
    try std.testing.expectEqual(20 * gib, nativeStorageCompileMaxRss(linux, production, .debug, false, 16 * gib));
    const inference = nativeInferenceCompileMaxRss(linux, linux, .{ .optimize = .debug, .inference_optimize = .debug, .strip = false }, 12 * gib);
    try std.testing.expect(inference >= 15_781_371_904 + gib);
    try std.testing.expect(inference <= 20 * gib);
    try std.testing.expectEqual(12 * gib, nativeInferenceCompileMaxRss(linux, linux, .{ .optimize = .debug, .inference_optimize = .debug, .strip = true }, 12 * gib));
    try std.testing.expectEqual(18 * gib, nativeStorageCompileMaxRss(linux, linux, .debug, true, 16 * gib));
    try std.testing.expectEqual(19 * gib, nativeStorageCompileMaxRss(linux, linux, .fast, false, 16 * gib));
    try std.testing.expectEqual(16 * gib, nativeStorageCompileMaxRss(linux, linux, .safe, false, 16 * gib));
    try std.testing.expectEqual(24 * gib, nativeStorageCompileMaxRss(linux, linux, .debug, false, 24 * gib));
}

test "cross Darwin provider claims retain peak margins and admit storage with inference" {
    const gib = 1024 * 1024 * 1024;
    const storage = storageCompileMaxRss(.macos, false, false, true);
    const inference = inferenceCompileMaxRss(.macos, true, false, true);
    try std.testing.expect(storage >= 14 * gib + 14 * gib / 10);
    try std.testing.expect(inference >= 12 * gib + 12 * gib / 10);
    try std.testing.expect(storage + inference <= 32 * gib);
    try std.testing.expectEqual(24 * gib, storageCompileMaxRss(.macos, false, false, false));
    const native_peak: u64 = 24_912_183_296;
    const native_inference = inferenceCompileMaxRss(.macos, true, false, false);
    try std.testing.expect(native_inference >= native_peak + native_peak / 10);
    try std.testing.expect(native_inference <= 28 * gib);
    try std.testing.expectEqual(12 * gib, inferenceCompileMaxRss(.linux, true, false, true));
    try std.testing.expectEqual(16 * gib, storageCompileMaxRss(.linux, false, false, true));
}

/// Finish semantic analysis in one process and emit native code in another.
/// Consumers still link the same archive, including its transitive C inputs.
pub fn stageArchive(b: *std.Build, archive: *std.Build.Step.Compile, bitcode_name: []const u8, bitcode_max_rss: u64) *std.Build.Step.Compile {
    const source = archive.root_module;
    const bitcode = b.addLibrary(.{
        .name = bitcode_name,
        .root_module = source,
        .linkage = .static,
        .use_llvm = true,
        .max_rss = bitcode_max_rss,
    });
    bitcode.link_function_sections = archive.link_function_sections;
    bitcode.link_data_sections = archive.link_data_sections;
    archive.root_module = b.createModule(.{
        // With no explicit root Zig would compile the first imported provider again.
        .root_source_file = b.addWriteFiles().add("archive.zig", ""),
        .target = source.resolved_target,
        .optimize = source.optimize,
        .pic = source.pic,
        .link_libc = source.link_libc,
    });
    archive.root_module.addImport("antfly_archive_source", source);
    archive.root_module.addObjectFile(bitcode.getEmittedLlvmBc());
    // Read-session binding walks compiler steps before Zig materializes lazy
    // object-file edges. The frontend owns the real storage module graph.
    archive.step.dependOn(&bitcode.step);
    archive.use_llvm = true;
    return bitcode;
}

/// Provider archives borrow std.Io executors from the C API and Lite CLI. Internal Zig
/// callbacks must use the same backend calling convention as their owner.
pub fn addProviderArchive(b: *std.Build, module: *std.Build.Module, name: []const u8, max_rss: u64) *std.Build.Step.Compile {
    return b.addLibrary(.{
        .name = name,
        .linkage = .static,
        .root_module = module,
        .use_llvm = llvmBackend(module.resolved_target.?.result),
        .max_rss = max_rss,
    });
}

pub const Library = struct {
    binary: std.Build.LazyPath,
    compile: ?*std.Build.Step.Compile,
    install: *std.Build.Step,
    check: *std.Build.Step.Run,

    pub fn link(self: Library, module: *std.Build.Module) void {
        if (self.compile) |compile| module.linkLibrary(compile) else {
            module.addObjectFile(self.binary);
            module.addRPath(self.binary.dirname());
        }
    }
};

pub fn add(b: *std.Build, module: *std.Build.Module, providers: []const *std.Build.Step.Compile) Library {
    return addWithStorageOwner(b, module, providers, null);
}

pub fn addWithStorageOwner(b: *std.Build, module: *std.Build.Module, providers: []const *std.Build.Step.Compile, storage_owner: ?*std.Build.Step.Compile) Library {
    const target = module.resolved_target.?.result;
    const macho = target.os.tag == .macos;
    const elf = target.ofmt == .elf;
    // Mach-O archives compile without provider inputs. Only the final link
    // needs their emitted code, so LLVM owners can run independently.
    // The caller supplies the source-less final consumer when using an owner.
    // Keep its metadata and native link inputs on that final module.
    const link_module = module;
    if (!macho) {
        if (storage_owner) |owner| link_module.linkLibrary(owner);
        for (providers) |provider| link_module.linkLibrary(provider);
    }
    const header = b.path("pkg/antfly-embedded/include/antfly.h");
    var exports: ?std.Build.LazyPath = null;
    if (macho or elf) {
        const generate = command(b, "manifest");
        generate.addArgs(&.{ "--format", if (macho) "macho" else "elf", "--header" });
        generate.addFileArg(header);
        generate.addArg("--output");
        exports = generate.addOutputFileArg(if (macho) "antfly.exports" else "antfly.map");
    }
    const compile = if (macho and storage_owner != null) storage_owner.? else b.addLibrary(.{
        .linkage = if (macho) .static else .dynamic,
        .name = if (macho) "antfly-capi-objects" else "antfly",
        .root_module = link_module,
        // ELF version scripts must also hide compiler-provided Debug UBSan
        // symbols. Use the linker that applies the final export boundary to
        // every linked object, including those runtime objects.
        .use_lld = if (elf) true else null,
        // Zig's Debug self-hosted backend cannot link through LLD. Keep the
        // code generator compatible with the required ELF export linker.
        .use_llvm = llvmBackend(target),
        // Mach-O ReleaseSafe codegen measured 12.92 GB; match the C API
        // test estimate so fresh builds can schedule the complete archive.
        .max_rss = @as(usize, if (macho) 14 else 12) * 1024 * 1024 * 1024,
    });
    const binary = if (macho) blk: {
        module.pic = true;
        compile.bundle_compiler_rt = true;
        // The external Mach-O linker cannot add Zig's C/ObjC sanitizer
        // runtime. Own it in the final archive alongside compiler-rt.
        compile.bundle_ubsan_rt = true;
        const linker = macosLinker(b);
        const run = command(b, "link-macho");
        const deployment = target.os.version_range.semver.min;
        run.addArgs(&.{ "--linker", linker, "--arch", if (target.cpu.arch == .aarch64) "arm64" else "x86_64", "--deployment", b.fmt("{d}.{d}.{d}", .{ deployment.major, deployment.minor, deployment.patch }), "--sdk" });
        run.addDirectoryArg(b.named_lazy_paths.get("antfly_macos_sdk_root") orelse @panic("macOS C API requires a selected SDK"));
        run.addArg("--exports");
        run.addFileArg(exports.?);
        run.addArg("--archive");
        run.addFileArg(compile.getEmittedBin());
        run.addArg("--output");
        const output = run.addOutputFileArg("libantfly.dylib");
        // Retain atom sizes and archive owners alongside the cached binary.
        // Release archives contain only the library, not this diagnostic map.
        if (module.strip == true) run.addArg("--strip");
        run.addArg("--map");
        _ = run.addOutputFileArg("libantfly.map");
        var bundled: BundledInputs = .{ .modules = .init(b.allocator) };
        bundled.collect(b, compile.root_module);
        for (providers) |provider| bundled.collect(b, provider.root_module);
        var visited: std.AutoHashMap(*std.Build.Module, void) = .init(b.allocator);
        var libraries: std.AutoHashMap(*std.Build.Step.Compile, void) = .init(b.allocator);
        // A source-less facade owns inputs which no archive compiled. Preserve
        // them explicitly; archive-owned objects remain deduplicated below.
        addFinalObjects(b, run, module, &bundled, &visited, &libraries);
        visited.clearRetainingCapacity();
        run.addArg("--");
        // Traverse imports without caching Module.getGraph: composition owners
        // still add build-info imports after this helper returns.
        addLinks(b, run, module, &visited, &libraries, &bundled);
        if (storage_owner) |owner| {
            // The owner is already force-loaded above. Its imported native
            // dependencies still belong to this final dynamic image.
            libraries.put(owner, {}) catch @panic("OOM");
            addLinks(b, run, owner.root_module, &visited, &libraries, &bundled);
        }
        for (providers) |provider| {
            if (!(libraries.getOrPut(provider) catch @panic("OOM")).found_existing) {
                run.addFileArg(provider.getEmittedBin());
                addLinks(b, run, provider.root_module, &visited, &libraries, &bundled);
            }
        }
        break :blk output;
    } else blk: {
        compile.link_gc_sections = true;
        if (storage_owner != null) forcePublicSymbols(b, compile);
        if (exports) |map| compile.setVersionScript(map);
        break :blk compile.getEmittedBin();
    };
    const check = command(b, "check");
    if (macho or elf) {
        check.addArgs(&.{ "--format", if (macho) "macho" else "elf", "--header" });
        check.addFileArg(header);
        check.addArg("--library");
        check.addFileArg(binary);
    }
    if ((macho or elf) and target.os.tag == b.graph.host.result.os.tag and target.cpu.arch == b.graph.host.result.cpu.arch and target.abi == b.graph.host.result.abi) {
        const consumer = command(b, "consumer-test");
        consumer.addArgs(&.{ "--format", if (macho) "macho" else "elf", "--header" });
        consumer.addFileArg(header);
        consumer.addArg("--library");
        consumer.addFileArg(binary);
        consumer.addArg("--source");
        consumer.addFileArg(b.path("pkg/antfly-embedded/tests/capi_link_consumer.c"));
        consumer.addArg("--work");
        _ = consumer.addOutputDirectoryArg("consumer-linkage");
        // Also run under ordinary C API smoke validation, without making the
        // release library require a host executable or host compiler.
        const linkage_step = if (b.top_level_steps.get("capi-linkage-test")) |existing|
            &existing.step
        else
            b.step("capi-linkage-test", "Link executable and shared-library consumers with local constructor handles");
        linkage_step.dependOn(&consumer.step);
    }
    const install = if (macho) &b.addInstallFileWithDir(binary, .lib, "libantfly.dylib").step else &b.addInstallArtifact(compile, .{}).step;
    if (macho or elf) install.dependOn(&check.step);
    return .{ .binary = binary, .compile = if (macho) null else compile, .install = install, .check = check };
}

var macos_linkers: std.AutoHashMapUnmanaged(*std.Build, []const u8) = .empty;

fn macosLinker(b: *std.Build) []const u8 {
    if (macos_linkers.get(b)) |linker| return linker;
    const linker = b.option([]const u8, "macos-linker", "Mach-O linker executable (ld on macOS, ld64.lld for cross builds)") orelse
        if (b.graph.host.result.os.tag == .macos) "/usr/bin/ld" else "ld64.lld";
    macos_linkers.put(b.allocator, b, linker) catch @panic("OOM");
    return linker;
}

fn command(b: *std.Build, operation: []const u8) *std.Build.Step.Run {
    const run = b.addSystemCommand(&.{"python3"});
    run.addFileArg(b.path("tools/capi_exports.py"));
    run.addArg(operation);
    return run;
}

// Follow authored imports without freezing Module.getGraph during composition.
const BundledInputs = struct {
    modules: std.AutoHashMap(*std.Build.Module, void),
    paths: std.ArrayListUnmanaged(std.Build.LazyPath) = .empty,

    fn hasPath(self: *const BundledInputs, path: std.Build.LazyPath) bool {
        for (self.paths.items) |owned| if (samePath(owned, path)) return true;
        return false;
    }

    fn samePath(a: std.Build.LazyPath, b: std.Build.LazyPath) bool {
        if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
        return switch (a) {
            .src_path => |path| path.owner == b.src_path.owner and std.mem.eql(u8, path.sub_path, b.src_path.sub_path),
            .generated => |path| path.index == b.generated.index and path.up == b.generated.up and std.mem.eql(u8, path.sub_path, b.generated.sub_path),
            .cwd_relative => |path| std.mem.eql(u8, path, b.cwd_relative),
            .dependency => |path| path.dependency == b.dependency.dependency and std.mem.eql(u8, path.sub_path, b.dependency.sub_path),
            .relative => |path| path.eql(b.relative),
        };
    }

    fn collect(self: *BundledInputs, b: *std.Build, module: *std.Build.Module) void {
        if ((self.modules.getOrPut(module) catch @panic("OOM")).found_existing) return;
        for (module.import_table.values()) |import| self.collect(b, import);
        for (module.link_objects.items) |input| switch (input) {
            .other_step => |object| self.collect(b, object.root_module),
            .static_path => |path| if (!self.hasPath(path)) self.paths.append(b.allocator, path) catch @panic("OOM"),
            else => {},
        };
    }
};

fn addFinalObjects(b: *std.Build, run: *std.Build.Step.Run, module: *std.Build.Module, bundled: *BundledInputs, visited: *std.AutoHashMap(*std.Build.Module, void), libraries: *std.AutoHashMap(*std.Build.Step.Compile, void)) void {
    if (bundled.modules.contains(module) or (visited.getOrPut(module) catch @panic("OOM")).found_existing) return;
    for (module.link_objects.items) |input| switch (input) {
        .other_step => |object| {
            if (object.kind != .obj or bundled.modules.contains(object.root_module)) continue;
            if ((libraries.getOrPut(object) catch @panic("OOM")).found_existing) continue;
            run.addArg("--object");
            run.addFileArg(object.getEmittedBin());
            bundled.collect(b, object.root_module);
        },
        .static_path => |path| {
            if (bundled.hasPath(path)) continue;
            bundled.paths.append(b.allocator, path) catch @panic("OOM");
            run.addArg("--object");
            run.addFileArg(path);
        },
        else => {},
    };
    for (module.import_table.values()) |import| addFinalObjects(b, run, import, bundled, visited, libraries);
}

fn addLinks(b: *std.Build, run: *std.Build.Step.Run, module: *std.Build.Module, visited: *std.AutoHashMap(*std.Build.Module, void), libraries: *std.AutoHashMap(*std.Build.Step.Compile, void), bundled: ?*const BundledInputs) void {
    if ((visited.getOrPut(module) catch @panic("OOM")).found_existing) return;
    for (module.lib_paths.items) |path| {
        run.addArg("-L");
        run.addDirectoryArg(path);
    }
    for (module.include_dirs.items) |dir| switch (dir) {
        .framework_path, .framework_path_system => |path| {
            run.addArg("-F");
            run.addDirectoryArg(path);
        },
        else => {},
    };
    for (module.rpaths.items) |rpath| {
        run.addArg("-rpath");
        switch (rpath) {
            .lazy_path => |path| run.addDirectoryArg(path),
            .special => |path| run.addArg(path),
        }
    }
    var frameworks = module.frameworks.iterator();
    while (frameworks.next()) |entry| run.addArgs(&.{ if (entry.value_ptr.weak) "-weak_framework" else "-framework", entry.key_ptr.* });
    if (module.link_libcpp orelse false) run.addArg("-lc++");
    for (module.link_objects.items) |object| switch (object) {
        .other_step => |library| {
            if (!(libraries.getOrPut(library) catch @panic("OOM")).found_existing) {
                run.addFileArg(library.getEmittedBin());
            }
            addLinks(b, run, library.root_module, visited, libraries, bundled);
        },
        .static_path => |path| if (bundled == null or bundled.?.modules.contains(module)) run.addFileArg(path),
        .system_lib => |lib| run.addArg(b.fmt("{s}{s}", .{ if (lib.weak) "-weak-l" else "-l", lib.name })),
        else => {}, // C/ObjC sources are compiled into their owning archive.
    };
    for (module.import_table.values()) |import| addLinks(b, run, import, visited, libraries, bundled);
}

// A source-less ELF facade must root the public header symbols in its provider
// archive. Version-script entries alone do not cause archive extraction.
fn forcePublicSymbols(b: *std.Build, artifact: *std.Build.Step.Compile) void {
    const path = b.root.join(b.allocator, "pkg/antfly-embedded/include/antfly.h") catch @panic("OOM");
    b.dependOnFileContents(b.path("pkg/antfly-embedded/include/antfly.h"));
    const source = path.root_dir.handle.readFileAlloc(b.graph.io, path.sub_path, b.allocator, .limited(256 * 1024)) catch @panic("unable to read antfly.h");
    var index: usize = 0;
    while (index < source.len) {
        if (std.mem.startsWith(u8, source[index..], "/*")) {
            index += 2;
            while (index + 1 < source.len and !std.mem.startsWith(u8, source[index..], "*/")) : (index += 1) {}
            index = @min(index + 2, source.len);
            continue;
        }
        if (std.mem.startsWith(u8, source[index..], "//")) {
            while (index < source.len and source[index] != '\n') : (index += 1) {}
            continue;
        }
        if (std.ascii.isAlphabetic(source[index]) or source[index] == '_') {
            const start = index;
            while (index < source.len and (std.ascii.isAlphanumeric(source[index]) or source[index] == '_')) : (index += 1) {}
            const name = source[start..index];
            var after = index;
            while (after < source.len and std.ascii.isWhitespace(source[after])) : (after += 1) {}
            if (std.mem.startsWith(u8, name, "antfly_") and after < source.len and source[after] == '(') artifact.forceUndefinedSymbol(name);
        } else index += 1;
    }
}

/// Native providers already bundle the C/ObjC inputs from this composition.
/// A source consumer needs their declarations, but linking the same objects
/// again confuses the Mach-O linker. Clone rather than mutating shared modules.
pub fn storageConsumerModule(b: *std.Build, original: *std.Build.Module) *std.Build.Module {
    var copies: std.AutoHashMap(*std.Build.Module, *std.Build.Module) = .init(b.allocator);
    return cloneStorageConsumer(b, original, &copies, false);
}
/// A relocatable entry object must not partially link provider archives.
/// Their original graph is supplied separately to addNativeExecutableLinks.
/// Keep compile-time imports/includes, but leave all physical link inputs to
/// the final native linker; Zig's Mach-O -r path cannot preserve ObjC metadata.
pub fn nativeExecutableEntryModule(b: *std.Build, original: *std.Build.Module) *std.Build.Module {
    var copies: std.AutoHashMap(*std.Build.Module, *std.Build.Module) = .init(b.allocator);
    return cloneStorageConsumer(b, original, &copies, true);
}
fn cloneStorageConsumer(b: *std.Build, original: *std.Build.Module, copies: *std.AutoHashMap(*std.Build.Module, *std.Build.Module), native_entry: bool) *std.Build.Module {
    if (copies.get(original)) |existing| return existing;
    const copy = @import("source_owner.zig").cloneModule(b, original);
    copy.import_table = .empty;
    copy.link_objects = .empty;
    copy.cached_graph = .{ .modules = &.{}, .names = &.{} };
    copies.put(original, copy) catch @panic("OOM");
    if (!native_entry) for (original.link_objects.items) |input| switch (input) {
        .c_source_file, .c_source_files, .assembly_file => {},
        else => copy.link_objects.append(b.allocator, input) catch @panic("OOM"),
    };
    for (original.import_table.keys(), original.import_table.values()) |name, imported|
        copy.addImport(name, cloneStorageConsumer(b, imported, copies, native_entry));
    @import("source_owner.zig").adopt(copy);
    return copy;
}

/// Large Debug archive probes exceed the Zig Mach-O linker's relocation range.
/// Emit an entry object and use the C API's system linker for the final image.
pub fn addStorageProbe(b: *std.Build, module: *std.Build.Module, name: []const u8) *std.Build.Step.Run {
    const target = module.resolved_target.?.result;
    if (target.os.tag != .macos) {
        // Linux x86_64 stripped ReleaseFast storage owner-linkage probes
        // peaked at 5,472,174,080 bytes (5.10 GiB); 7 GiB keeps >=25% headroom.
        const executable = b.addExecutable(.{ .name = name, .root_module = module, .use_llvm = llvmBackend(target), .max_rss = 7 * 1024 * 1024 * 1024 });
        return b.addRunArtifact(executable);
    }
    module.link_libc = true;
    // Expanded Debug native-state probes measured 4.47 decimal GB.
    const object = b.addObject(.{ .name = name, .root_module = module, .use_llvm = true, .max_rss = @as(u64, if (module.optimize == .debug) 6 else 4) * 1024 * 1024 * 1024 });
    object.entry = .enabled;
    object.bundle_compiler_rt = false;
    object.bundle_ubsan_rt = false;
    const image = nativeExecutableLink(b, object, name);
    const link = image.link;
    var modules: std.AutoHashMap(*std.Build.Module, void) = .init(b.allocator);
    var libraries: std.AutoHashMap(*std.Build.Step.Compile, void) = .init(b.allocator);
    addLinks(b, link, module, &modules, &libraries, null);
    const run = std.Build.Step.Run.create(b, name);
    run.addFileArg(image.binary);
    return run;
}

pub const NativeExecutable = struct {
    link: *std.Build.Step.Run,
    binary: std.Build.LazyPath,
    map: ?std.Build.LazyPath = null,
    analysis: ?std.Build.LazyPath = null,
    runtime: ?std.Build.LazyPath = null,
};

fn analysisMap(link: *std.Build.Step.Run, enabled: bool) ?std.Build.LazyPath {
    if (!enabled) return null;
    link.addArg("--analysis-map");
    return link.addOutputFileArg("antfly.analysis.map");
}

pub fn nativeExecutableLink(b: *std.Build, object: *std.Build.Step.Compile, name: []const u8) NativeExecutable {
    return executableLink(b, object, name, false, false);
}

pub fn executableLink(b: *std.Build, object: *std.Build.Step.Compile, name: []const u8, emit_map: bool, analysis: bool) NativeExecutable {
    const resolved = object.root_module.resolved_target.?;
    const target = resolved.result;
    if (target.os.tag == .linux) {
        const link = b.addSystemCommand(&.{"python3"});
        link.addFileArg(b.path("tools/linux_executable_link.py"));
        link.addFileInput(b.path("tools/server_link_map.py"));
        link.addFileArg(.zig_exe);
        link.addArg(resolved.query.zigTriple(b.allocator) catch @panic("OOM"));
        link.addArg(@tagName(object.root_module.optimize.?));
        const binary = link.addOutputFileArg(name);
        const map = link.addOutputFileArg("antfly.map");
        const raw = analysisMap(link, analysis);
        link.addFileArg(object.getEmittedBin());
        link.step.max_rss = 7 * 1024 * 1024 * 1024;
        return .{ .link = link, .binary = binary, .map = map, .analysis = raw };
    }
    std.debug.assert(target.os.tag == .macos);
    const link = b.addSystemCommand(&.{"python3"});
    link.addFileArg(b.path("tools/native_executable_link.py"));
    link.addFileInput(b.path("tools/server_link_map.py"));
    link.addFileInput(b.path("tools/macho_merged_globals.py"));
    const deployment = target.os.version_range.semver.min;
    link.addArgs(&.{ "--arch", if (target.cpu.arch == .aarch64) "arm64" else "x86_64", "--deployment", b.fmt("{d}.{d}.{d}", .{ deployment.major, deployment.minor, deployment.patch }), "--sdk" });
    link.addDirectoryArg(b.named_lazy_paths.get("antfly_macos_sdk_root").?);
    link.addArg("--object");
    link.addFileArg(object.getEmittedBin());
    link.addArg("--output");
    const binary = link.addOutputFileArg(name);
    const map = if (emit_map) blk: {
        link.addArgs(&.{ "--linker", macosLinker(b), "--map" });
        link.step.max_rss = 6 * 1024 * 1024 * 1024;
        break :blk link.addOutputFileArg("antfly.map");
    } else null;
    const raw = analysisMap(link, analysis);
    link.addArg("--");
    // Relocatable Mach-O entry objects localize bundled private runtime
    // symbols. Keep the toolchain's runtimes in a separate archive so Debug
    // checks in C/ObjC provider archives resolve at the final native link.
    const runtime = b.addLibrary(.{
        .name = "antfly-native-executable-runtime",
        .root_module = b.createModule(.{
            .root_source_file = std.Build.LazyPath.zig_lib.path(b, "ubsan_rt.zig"),
            .target = object.root_module.resolved_target.?,
            .optimize = .fast,
            .link_libc = true,
        }),
        .use_llvm = true,
    });
    runtime.bundle_compiler_rt = true;
    runtime.bundle_ubsan_rt = false; // The root already defines the handlers.
    // Providers may already supply UBSan. Search the fallback archive last
    // so ld64.lld does not pull a second definition into the mapped server.
    if (emit_map) return .{ .link = link, .binary = binary, .map = map, .analysis = raw, .runtime = runtime.getEmittedBin() };
    link.addFileArg(runtime.getEmittedBin());
    return .{ .link = link, .binary = binary };
}

pub fn addNativeExecutableLinks(b: *std.Build, image: NativeExecutable, object: *std.Build.Step.Compile, module: *std.Build.Module) void {
    var modules: std.AutoHashMap(*std.Build.Module, void) = .init(b.allocator);
    var libraries: std.AutoHashMap(*std.Build.Step.Compile, void) = .init(b.allocator);
    // The entry object is already the --object argument. Its imported modules
    // can still contribute frameworks and provider archives.
    libraries.put(object, {}) catch @panic("OOM");
    addLinks(b, image.link, object.root_module, &modules, &libraries, null);
    addLinks(b, image.link, module, &modules, &libraries, null);
    if (image.runtime) |runtime| image.link.addFileArg(runtime);
}

const strip_policy = @import("antfly_platform").strip_policy;
pub const setStripRecursively = strip_policy.setStripRecursively;
pub const isStrippedArm64LinuxDebug = strip_policy.isStrippedArm64LinuxDebug;
