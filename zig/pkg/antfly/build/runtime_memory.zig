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
const reservationForPeak = @import("../../../build_support/compile_memory.zig").reservationForPeak;
const Arm64GnuRelease = @import("../../../build_support/compile_memory.zig").Arm64GnuRelease;
const test_owner_names = @import("test_owner_names.zig");

pub const RuntimeLibraryUnit = enum {
    api_kernel,
    distributed,
    storage_kernel,
    local_query,
    enrichment_compute,
    // Serverless/lake execution is a large, independently deployable graph.
    // Keep it out of the PIC storage kernel so LLVM never has to optimize the
    // two closures as one ARM64 ReleaseFast compilation unit.
    serverless,
    inference,
    // Remote/client commands do not own storage or server runtimes.
    cli,
};

/// Measured admission envelopes are scoped to the host and product profile.
/// Other configurations retain their established conservative reservations.
pub const CompileMemoryProfile = struct {
    host: std.Target,
    target: std.Target,
    optimize: std.lang.Optimize,
    strip: bool,
    cpu_inference: bool,
    sanitize_thread: bool = false,
    // The builder verifies target, backend settings and any required SDK.
    linux_cpu_debug_archives: bool = false,
    macos_metal_blas_release: bool = false,
    macos_shared_storage_sdk27: bool = false,
    linux_macos_sdk26_release: bool = false,
};

pub const api_bitcode_max_rss: usize = 17 * 1024 * 1024 * 1024;

/// Emit the unstripped ELF API in two compiler processes on this production target.
pub fn separateApiCodegen(profile: CompileMemoryProfile) bool {
    return !profile.strip and baselineLinuxDebug(profile);
}

fn baselineLinuxDebug(profile: CompileMemoryProfile) bool {
    const target = profile.target;
    if (target.cpu.arch != .x86_64 or target.os.tag != .linux or target.abi != .gnu or
        profile.optimize != .debug or !profile.cpu_inference or profile.sanitize_thread or
        !std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0")) return false;
    return @import("../../../build_support/compile_memory.zig").linuxBaselineCx16(target);
}

pub fn runtimeCompileMaxRss(unit: RuntimeLibraryUnit, profile: CompileMemoryProfile) usize {
    // The release server retains symbols for diagnostics. Size its fast
    // compilers separately from stripped products and native Darwin builds.
    if (profile.host.os.tag == .linux and profile.optimize == .fast and !profile.strip) {
        const gib = 1024 * 1024 * 1024;
        const native_gnu = profile.target.os.tag == .linux and profile.target.abi == .gnu and
            profile.host.cpu.arch == profile.target.cpu.arch;
        if (native_gnu and profile.target.cpu.arch == .aarch64) {
            // Run 51164809789, attempt 2. Leave at least 10% above each
            // peak and keep distributed + serverless + CLI within 36 GiB.
            switch (unit) {
                .api_kernel => return 36 * gib,
                .distributed => return 19 * gib,
                .serverless => return 12 * gib,
                .cli => return 5 * gib,
                else => {},
            }
        }
        if (profile.host.cpu.arch == .x86_64) {
            if (native_gnu and unit == .api_kernel) return 20 * gib;
            if (profile.target.os.tag == .macos and profile.target.cpu.arch == .aarch64) {
                if (unit == .api_kernel) return 35 * gib;
                if (unit == .cli) return 5 * gib;
            }
        }
    }
    if (Arm64GnuRelease.matches(profile.host, profile.target, profile.optimize, profile.strip)) {
        // The cold Spark builds peaked at 20.44 GiB for API and
        // 13,106,491,392 bytes for the distributed runtime.
        if (unit == .api_kernel) return Arm64GnuRelease.api;
        if (unit == .distributed) return Arm64GnuRelease.distributed;
    }
    // Stripped ARM64 musl builds on Apple Silicon peaked at 14.39 GB
    // for distributed and 19.48 GB for API. Reserve 25% headroom.
    if (profile.host.os.tag == .macos and profile.host.cpu.arch == .aarch64 and
        profile.target.os.tag == .linux and profile.target.cpu.arch == .aarch64 and profile.target.abi == .musl and
        profile.optimize == .fast and profile.strip)
    {
        if (unit == .distributed) return 17 * 1024 * 1024 * 1024;
        if (unit == .api_kernel) return 23 * 1024 * 1024 * 1024;
    }
    // New operation owner: retain conservative admission until matched profiles
    // measure it. Historical seven-unit samples do not qualify this archive.
    if (unit == .local_query) return @as(usize, if (profile.optimize == .debug) 8 else 12) * 1024 * 1024 * 1024;
    const target = profile.target;
    const baseline_cpu = std.Target.Cpu.baseline(target.cpu.arch, target.os);
    if ((unit == .api_kernel or unit == .distributed) and std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0") and
        profile.host.os.tag == .macos and profile.host.cpu.arch == .aarch64 and
        target.os.tag == .linux and target.cpu.arch == .aarch64 and target.abi == .musl and
        target.cpu.model == baseline_cpu.model and target.cpu.features.eql(baseline_cpu.features) and
        profile.optimize == .fast and profile.strip and profile.cpu_inference and !profile.sanitize_thread)
    {
        // ARM64 macOS cross-build peaks: API 18,141,855,744 bytes, distributed
        // 11,879,612,416 bytes. Keep at least 10% headroom in both steps.
        const gib = 1024 * 1024 * 1024;
        return if (unit == .api_kernel) 20 * gib else 13 * gib;
    }
    // Native Linux shared-owner CI peaked at 10,896,760,832 bytes.
    if (unit == .serverless and profile.host.os.tag == .linux and !profile.strip and baselineLinuxDebug(profile)) return 12 * 1024 * 1024 * 1024;
    if (profile.linux_cpu_debug_archives and baselineLinuxDebug(profile)) {
        // The stripped adapter peaked at 10.80 GiB across both CI graphs.
        if (unit == .storage_kernel) {
            if (profile.strip) return 13 * 1024 * 1024 * 1024;
            return (17 * 1024 + 512) * 1024 * 1024;
        }
        // Shared-lake unstripped API machine code peaked at 17.02 GiB.
        if (unit == .api_kernel and !profile.strip) return 19 * 1024 * 1024 * 1024;
    }
    if (separateApiCodegen(profile)) {
        if (unit == .api_kernel) return (19 * 1024 + 512) * 1024 * 1024;
        // Zig reported 19G (below 20 billion bytes) for the adapter in run 46516018421.
        if (unit == .storage_kernel) return (19 * 1024 + 768) * 1024 * 1024;
        if (unit == .distributed and profile.host.cpu.arch == .x86_64 and profile.host.os.tag == .linux)
            return 15 * 1024 * 1024 * 1024;
    }
    if (profile.linux_macos_sdk26_release and
        std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0") and
        profile.host.os.tag == .linux and profile.host.cpu.arch == .x86_64 and profile.host.abi == .gnu and
        target.os.tag == .macos and target.cpu.arch == .aarch64 and
        target.cpu.model == baseline_cpu.model and target.cpu.features.eql(baseline_cpu.features) and
        profile.optimize == .fast and profile.strip and !profile.cpu_inference and !profile.sanitize_thread)
    {
        // Run 40791025212, Nix glibc Zig 0.17.0, SDK 26.1, Metal/BLAS.
        // Round each reported MaxRSS up by another GiB, add 10%, then round
        // up to GiB. API/adapter claims now overlap within 32 GiB instead of
        // reserving 28 GiB each. See COMPILATION.md for the complete sample.
        const gib: usize = switch (unit) {
            .api_kernel => 17,
            .distributed => 10,
            .local_query => unreachable,
            .storage_kernel => 11,
            .enrichment_compute => 3,
            .serverless => 6,
            .inference => 3,
            .cli => 4,
        };
        return gib * 1024 * 1024 * 1024;
    }
    if (profile.macos_metal_blas_release and
        std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0") and
        profile.host.os.tag == .macos and profile.host.cpu.arch == .aarch64 and
        target.os.tag == .macos and target.cpu.arch == .aarch64 and
        target.cpu.model == baseline_cpu.model and target.cpu.features.eql(baseline_cpu.features) and
        profile.optimize == .fast and profile.strip and !profile.sanitize_thread)
    {
        // SDK 26.4; SDK 27.0 is qualified only with both shared owners.
        // SDK 27.0 shared storage adapter rounded MaxRSS: 9G. Reserve
        // 14 GiB (over 50% headroom), allowing API and adapter to overlap.
        if (profile.macos_shared_storage_sdk27) {
            if (unit == .storage_kernel) return 14 * 1024 * 1024 * 1024;
            // Overlap qualification rounded CLI MaxRSS to 2G.
            if (unit == .cli) return 4 * 1024 * 1024 * 1024;
        }
        // Stripped Metal/Accelerate ReleaseFast.
        // Claims include >=25% above each rounded MaxRSS upper bound. The
        // paired cold build and overlap qualification live in COMPILATION.md.
        const gib: usize = switch (unit) {
            .api_kernel => 14,
            .distributed => 10,
            .local_query => unreachable,
            .storage_kernel => 18,
            .enrichment_compute => 3,
            .serverless => 7,
            .inference => 12,
            .cli => 3,
        };
        return gib * 1024 * 1024 * 1024;
    }
    if (unit == .api_kernel and
        std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0") and
        profile.host.os.tag == .linux and profile.host.cpu.arch == .aarch64 and
        target.os.tag == .linux and target.cpu.arch == .aarch64 and target.abi == .gnu and
        target.cpu.model == baseline_cpu.model and target.cpu.features.eql(baseline_cpu.features) and
        profile.optimize == .debug and !profile.strip and profile.cpu_inference and !profile.sanitize_thread)
    {
        // Native Glowworm qualification at 8a674eebe7 peaked at
        // 15,947,554,816 bytes, exceeding the fallback 12 GiB claim.
        // Reserve 20 GiB for >=25% headroom; other units retain their claims.
        return 20 * 1024 * 1024 * 1024;
    }
    if (std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0") and
        profile.host.os.tag == .linux and profile.host.cpu.arch == .x86_64 and
        target.os.tag == .linux and target.cpu.arch == .x86_64 and target.abi == .gnu and
        target.cpu.model == baseline_cpu.model and target.cpu.features.eql(baseline_cpu.features) and
        profile.optimize == .debug and !profile.strip and profile.cpu_inference and !profile.sanitize_thread)
    {
        if (unit == .api_kernel) {
            // Main run 42491033320, native GNU LLVM Debug: 18,744,197,120
            // bytes. Add 10% and round to 128 MiB (19.25 GiB), rather than
            // rounding to a whole GiB and consuming the entire 20 GiB lane.
            const peak: usize = 18_744_197_120;
            const quantum: usize = 128 * 1024 * 1024;
            return (std.math.divCeil(usize, peak + peak / 10, quantum) catch unreachable) * quantum;
        }
        // Native LLVM Debug, run 38693574492: distributed/CLI summaries
        // rounded to 8G/2G;
        // bound rounding with another GiB before adding 25%. Keep the other
        // units' conservative claims; cross-host measurements are not native
        // Linux evidence and must not lower admission reservations.
        const gib: usize = switch (unit) {
            .api_kernel => unreachable, // Qualified above against the newer peak.
            .distributed => 12,
            .local_query => unreachable,
            .storage_kernel => 20,
            .enrichment_compute => 4,
            .serverless => 10,
            .inference => 16,
            .cli => 4,
        };
        return gib * 1024 * 1024 * 1024;
    }
    if (unit == .api_kernel and
        std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0") and
        profile.host.os.tag == .linux and profile.host.cpu.arch == .x86_64 and
        target.os.tag == .linux and target.cpu.arch == .x86_64 and target.abi == .gnu and
        target.cpu.model == baseline_cpu.model and target.cpu.features.eql(baseline_cpu.features) and
        profile.optimize == .debug and !profile.strip and !profile.cpu_inference and !profile.sanitize_thread)
    {
        // Production archive ownership, PR #1734 run 44161718346 (native
        // GNU LLVM Debug, no CPU inference): 17,568,182,272 bytes against
        // the 12 GiB fallback. Add 10% and round to 128 MiB, as above.
        const peak: usize = 17_568_182_272;
        const quantum: usize = 128 * 1024 * 1024;
        return (std.math.divCeil(usize, peak + peak / 10, quantum) catch unreachable) * quantum;
    }
    if (unit == .api_kernel and
        std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0") and
        profile.host.os.tag == .linux and profile.host.cpu.arch == .x86_64 and profile.host.abi == .gnu and
        target.os.tag == .linux and target.cpu.arch == .x86_64 and target.abi == .gnu and
        target.cpu.model == baseline_cpu.model and target.cpu.features.eql(baseline_cpu.features) and
        profile.optimize == .fast and profile.strip and profile.cpu_inference and !profile.sanitize_thread)
    {
        // Better Auth run 40820082669: Nix/glibc LLVM API peaked at
        // 6,698,409,984 bytes against the old 5 GiB claim. Cold builds of
        // origin/main 1e032ed8 now peak at 11,522,453,504 bytes, and with
        // context sources at up to 12,886,036,480 bytes. Peak + 10%, rounded
        // up to whole GiB.
        return 14 * 1024 * 1024 * 1024;
    }
    if (profile.host.os.tag == .linux and profile.host.cpu.arch == .x86_64 and
        target.os.tag == .linux and target.cpu.arch == .x86_64 and target.abi == .gnu and
        target.cpu.model == baseline_cpu.model and target.cpu.features.eql(baseline_cpu.features) and
        (profile.optimize == .fast or profile.optimize == .safe) and
        profile.strip and profile.cpu_inference and !profile.sanitize_thread)
    {
        // Cold Zig 0.16 x86_64 Linux CPU ReleaseFast, stripped, with empty
        // local/global caches. See COMPILATION.md for measurements and the
        // matched 22 GiB scheduler experiment. Preserve headroom above peaks;
        // storage and inference must be able to overlap on a normal runner.
        // Run 36903575966 also measured this exact ReleaseSafe profile.
        // Its archives compiled successfully but conservative admission
        // serialized the build until the E2E job's 90-minute deadline.
        // Retain margins above rounded Zig MaxRSS and allow the two largest
        // units to overlap within the existing 22 GiB aggregate budget.
        const gib: usize = if (profile.optimize == .safe) switch (unit) {
            .api_kernel => 7,
            .distributed => 8,
            .local_query => unreachable,
            .storage_kernel => 12,
            .enrichment_compute => 3,
            .serverless => 5,
            .inference => 8,
            .cli => 3,
        } else switch (unit) {
            .api_kernel => 5,
            // Zig 0.17.0 cold build peaked at 6,841,577,472 bytes (6.37 GiB),
            // over the old 5 GiB claim; 8 GiB keeps >=25% headroom.
            .distributed => 8,
            .local_query => unreachable,
            // Zig 0.17.0 cold build with context sources peaked at
            // 8,626,855,936 bytes, over the old 8 GiB claim. Peak + 10%.
            .storage_kernel => 10,
            .enrichment_compute => 2,
            // Same build: serverless peaked at 4,377,563,136 bytes. Peak + 10%.
            .serverless => 5,
            .inference => 8,
            // Zig 0.17.0 cold build of origin/main 1e032ed8 peaked at
            // 2,149,195,776 bytes, just over the old 2 GiB claim.
            .cli => 3,
        };
        return gib * 1024 * 1024 * 1024;
    }
    if (unit == .api_kernel and
        std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0") and
        profile.host.os.tag == .linux and profile.host.cpu.arch == .x86_64 and
        target.os.tag == .linux and target.cpu.arch == .aarch64 and
        (target.abi == .gnu or target.abi == .musl) and
        target.cpu.model == baseline_cpu.model and target.cpu.features.eql(baseline_cpu.features) and
        profile.optimize == .fast and profile.strip and !profile.sanitize_thread)
    {
        // Run 40426894698, glibc-linked Zig 0.17.0: ARM64 GNU/musl
        // API archives peaked at 14,346,383,360/13,929,717,760 bytes.
        // 15 GiB covers the larger peak plus 10% while still admitting
        // the 4 GiB enrichment owner within a 20 GiB scheduler budget.
        // Do not transfer these cross-target measurements to native x86,
        // Debug, sanitizers or other runtime units.
        return 15 * 1024 * 1024 * 1024;
    }
    if (unit == .api_kernel and
        std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0") and
        profile.host.os.tag == .linux and profile.host.cpu.arch == .aarch64 and
        target.os.tag == .linux and target.cpu.arch == .aarch64 and target.abi == .gnu and
        profile.optimize == .debug)
    {
        // CUDA Debug on a Grace host peaked at 15,747,330,048 bytes, the same on
        // main as with media changes. 18 GiB retains about 20% headroom.
        return 18 * 1024 * 1024 * 1024;
    }
    if (profile.host.os.tag == .macos and profile.host.cpu.arch == .aarch64 and
        target.os.tag == .macos and target.cpu.arch == .aarch64 and target.cpu.model != baseline_cpu.model and
        target.cpu.model == profile.host.cpu.model and target.cpu.features.eql(profile.host.cpu.features) and
        profile.optimize == .fast and !profile.cpu_inference and !profile.sanitize_thread)
    {
        // Wolfspider native ReleaseFast peaks: CLI 5,142,413,312 bytes, serverless
        // 13,228,752,896, distributed 26,296,090,624. The distributed claim
        // fits the 36 GiB host while reserving more than 10% over its peak.
        if (unit == .distributed) return 28 * 1024 * 1024 * 1024;
        if (unit == .cli) return 6 * 1024 * 1024 * 1024;
        if (unit == .serverless) return 16 * 1024 * 1024 * 1024;
    }
    return switch (unit) {
        // Claims conservatively cover clean production ReleaseFast
        // peaks measured for both aarch64-linux-musl and explicit
        // aarch64-macos (including Metal and Accelerate). They are
        // scheduling reservations, not hard process limits. A larger
        // budget can overlap more units while a smaller cgroup
        // automatically schedules only the subset that fits.
        // aarch64-macOS ReleaseFast codegen reached 9.95 GB with
        // platform frameworks. Linux ARM64 reached 4.99 GB in the
        // v0.2.1-rc0 release build, while the integrated HA API kernel
        // reached 8.10 GB in a clean aarch64-linux-musl ReleaseFast
        // build. The v0.3 RC ARM64 GNU API peaked at 10,983,571,456 bytes;
        // reserve 12 GiB on Linux, retaining about 17% headroom. Native x86
        // API builds now reach 12,886,036,480 bytes; unmeasured Linux
        // profiles reserve 15 GiB so they stay above that peak. October's
        // native lake codegen reached 27,085,701,120 bytes on macOS with
        // logical input commitments. Reserve 28 GiB, over 10% above that
        // measured peak, while fitting a 36 GiB host's 28.8 GiB compiler
        // budget. Further headroom requires partitioning the API owner;
        // overlapping this unit with another large compile is unsafe.
        .api_kernel => @as(usize, if (target.os.tag == .macos) 28 else 15) * 1024 * 1024 * 1024,
        // September's macOS 20 GiB claim is below the reported 22–23 GB
        // compiler peak. 28 GiB includes >=25% headroom at 23 decimal GB.
        // Keep the measured Linux profiles separate. The other macOS bumps
        // below are provisional 25% margins over claims reported as exceeded;
        // replace them with cold-build evidence before lowering them.
        .local_query => unreachable,
        .storage_kernel => @as(usize, if (target.os.tag == .macos) 28 else 20) * 1024 * 1024 * 1024,
        // Hosted object-table integration raised the measured aarch64-macOS
        // ReleaseFast distributed peak to 15.41 GB. Reserve >=25% headroom
        // without reducing Linux runner concurrency.
        .distributed => @as(usize, if (target.os.tag == .macos) 18 else 11) * 1024 * 1024 * 1024,
        .enrichment_compute => 4 * 1024 * 1024 * 1024,
        // This is deliberately a separate non-PIC product unit. The
        // cold aarch64-macOS ReleaseFast build peaks near 2 GiB;
        // the 10 GiB reservation keeps it serialized with the macOS
        // storage kernel until both release runners confirm that.
        .serverless => 10 * 1024 * 1024 * 1024,
        // The broad aarch64-macOS ReleaseFast inference root
        // previously reached roughly 13.6 GB after storage integration;
        // the 16 GiB claim has since been reported as exceeded on macOS.
        // Add provisional headroom for mode-dependent IR; the build
        // scheduler can overlap whichever roots fit without forcing
        // callers to serialize the whole build.
        .inference => @as(usize, if (target.os.tag == .macos) 20 else 16) * 1024 * 1024 * 1024,
        // Stripped ARM64 Linux ReleaseFast CLI peaked at 3.52 GB during the logical
        // query API qualification; 4 GiB retains headroom above that peak.
        // macOS CLI exceeded the newer 3 GiB claim too; provision 4 GiB
        // pending a fresh cold-build trace.
        .cli => 4 * 1024 * 1024 * 1024,
    };
}

/// Linked test consumers can omit DWARF without changing Debug safety or test
/// selection. Symbol mode is part of this measured profile, never inferred from
/// the optimization level. Unmeasured hosts retain the authored fallback.
pub fn linkedTestCompileMaxRss(name: []const u8, host: std.Target, target: std.Target, optimize: ?std.lang.Optimize, stripped_default_selection: bool, authored: usize) usize {
    const public_contract = std.mem.eql(u8, name, "public-api-parity");
    const public_integration = std.mem.eql(u8, name, "public-api-integration");
    if (!public_contract and !public_integration)
        return testCompileMaxRss(name, host, target, optimize, authored);
    const gib = 1024 * 1024 * 1024;
    const baseline = std.Target.Cpu.baseline(target.cpu.arch, target.os);
    var baseline_cx16 = baseline.features;
    if (target.cpu.arch == .x86_64) baseline_cx16.addFeature(@backingInt(std.Target.x86.Feature.cx16));
    if (stripped_default_selection and optimize == .debug and
        std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0") and
        host.os.tag == .linux and host.cpu.arch == .x86_64 and host.abi == .gnu and
        target.os.tag == .linux and target.cpu.arch == .x86_64 and target.abi == .gnu and
        target.cpu.model == baseline.model and (target.cpu.features.eql(baseline.features) or target.cpu.features.eql(baseline_cx16)))
    {
        // Native Nix glibc Zig, run 43621672224: 11,473,981,440 and
        // 11,961,499,648 bytes. Peak + 10%, rounded up to whole GiB.
        return @max(authored, @as(usize, if (public_contract) 12 else 13) * gib);
    }
    return testCompileMaxRss(name, host, target, optimize, @max(authored, 15 * gib));
}

/// Test objects have different working sets from runtime archives. Keep
/// measured floors at their compilation boundary.
pub fn testCompileMaxRss(name: []const u8, host: std.Target, target: std.Target, optimize: ?std.lang.Optimize, authored: usize) usize {
    // Native Apple Silicon CPU Debug qualification (SDK 26.3.1, Zig 0.17):
    // public-api-parity/api-docid-tests/api-auth-tests/api-derived-coverage-tests
    // peaked at 18,029,035,520/14,373,978,112/13,895,155,712/14,097,039,360
    // bytes respectively; raft-unit-tests peaked at 14,420,606,976 bytes.
    // api-table-write-implementation-tests peaked at 13,252,476,928 bytes.
    // secret-backends-tests peaked at 15,418,605,568 bytes.
    // Hosted truncate recovery/data implementation peaked at
    // 12,111,249,408/13,980,401,664 bytes.
    // Earlier owners retain their existing >25% margins below. Expanded
    // owners use separately measured floors without changing other hosts.
    if (host.os.tag == .macos and host.cpu.arch == .aarch64 and
        target.os.tag == .macos and target.cpu.arch == .aarch64 and optimize == .debug)
    {
        // Stripped Debug reports 13G and 14G. Cover the whole displayed
        // bucket before adding headroom to each independent compilation.
        if (std.mem.eql(u8, name, "operation_sql_requests")) return @max(authored, reservationForPeak(14_000_000_000));
        if (std.mem.eql(u8, name, "operation_sql_lite")) return @max(authored, reservationForPeak(15_000_000_000));

        // Zig 0.17.0, SDK 27.0, baseline CPU, CPU inference dependencies in
        // ReleaseFast. Complete cold compiler peaks were 17,932,107,776 and
        // 14,813,134,848 bytes; the external-transaction Debug correctness
        // gate reached 20,858,257,408 bytes in the data implementation.
        // Add 10%, rounding up to 128 MiB so useful
        // pairs still fit the host-aware budget. See COMPILATION.md.
        const measured = [_]struct { name: []const u8, mib: usize }{
            // Native index/portable restore Debug closure: 18,387,369,984
            // bytes on Zig 0.17/macOS arm64; +10%, rounded to 128 MiB.
            .{ .name = "api-derived-coverage-tests", .mib = 19_328 },
            .{ .name = test_owner_names.root_unit, .mib = 18_816 },
            // Stripped backup and storage authority tests peaked at
            // 14,983,462,912 bytes. Use the operation owners' 20% margin.
            .{ .name = test_owner_names.api_storage_authority, .mib = 17_152 },
            // Native SDK 26.6.2 cold contracts reached 19,145,900,032 bytes
            // locally and 18,984,730,624 bytes in the consumer. Reserve the
            // larger peak plus 10%, rounded up to 128 MiB. Qualified local
            // SDK profiles retain their independent claims below.
            .{ .name = test_owner_names.capi_contract, .mib = 20_096 },
            // Complete native Debug unit gate on SDK 27.0 reached
            // 19,627,360,256 bytes; apply the same 10% / 128 MiB rule.
            .{ .name = "api-docid-tests", .mib = 21_888 },
            .{ .name = "data-runtime-tests", .mib = 15_616 },
            .{ .name = "data-runtime-implementation-tests", .mib = 21_888 },
        };
        for (measured) |sample| if (std.mem.eql(u8, name, sample.name))
            return @max(authored, sample.mib * 1024 * 1024);
        // Media-output profile qualification: metadata lanes peaked at
        // 17,925,062,656 and 18,131,681,280 bytes on native Apple Silicon.
        // 22 GiB retains at least 25% above the measured upper bound.
        const floors = [_]struct { name: []const u8, gib: usize }{
            .{ .name = "metadata-unit-lane-a-tests", .gib = 22 },
            .{ .name = "metadata-unit-lane-b-tests", .gib = 22 },
            // Native SQL parity compilation needs the measured 28GiB floor.
            .{ .name = "public-api-parity", .gib = 28 },
            .{ .name = "api-docid-tests", .gib = 18 },
            // Keep the integration subset at its mainline measured parent floor.
            .{ .name = "public-api-integration", .gib = 22 },
            .{ .name = "api-auth-tests", .gib = 17 },
            .{ .name = "api-derived-coverage-tests", .gib = 17 },
            .{ .name = "raft-unit-tests", .gib = 17 },
            .{ .name = "api-table-write-implementation-tests", .gib = 16 },
            .{ .name = "secret-backends-tests", .gib = 19 },
            .{ .name = "antfly-hosted-truncate-fk-recovery", .gib = 15 },
            .{ .name = "antfly-hosted-self-fk-recovery", .gib = 14 },
            .{ .name = "antfly-hosted-initial-fk-recovery", .gib = 14 },
            .{ .name = "hosted-public-api", .gib = 14 },
        };
        for (floors) |floor| if (std.mem.eql(u8, name, floor.name))
            return @max(authored, floor.gib * 1024 * 1024 * 1024);
        return authored;
    }
    if (host.os.tag != .linux or host.cpu.arch != .x86_64 or
        target.os.tag != .linux or target.cpu.arch != .x86_64 or target.abi != .gnu or optimize != .debug)
        return authored;
    // Stripped x86-64 GNU runs 53274554731 and 53276627007. The LLVM
    // write tests exceeded 8 GiB and Zig compiled them twice.
    if (std.mem.eql(u8, name, "api-table-write-implementation-tests")) return @max(authored, reservationForPeak(11_897_327_616));
    if (std.mem.eql(u8, name, "operation_sql_requests")) return @max(authored, reservationForPeak(11_448_709_120));
    if (std.mem.eql(u8, name, "operation_sql_lite")) return @max(authored, reservationForPeak(12_880_146_432));
    // Run 38693574492: 16,964,825,088 and 11,133,898,752 bytes.
    // Each floor includes >=25% headroom and fits CI's 22 GiB budget alone.
    // Native Nix glibc-linked Zig 0.17.0, baseline x86_64 GNU Debug:
    // run 40093707715 independently measured each compiler process. These
    // are distinct test closures, not the runtime archive reservations above.
    // Round each peak + 10% to whole GiB rather than applying a blanket bump
    // that would suppress unrelated compilation parallelism. See COMPILATION.md.
    const floors = [_]struct { name: []const u8, gib: usize }{
        // Run 40624165216: native Nix glibc Zig 0.17.0 GNU Debug CAPI
        // consumer object peaked at 17,141,358,592 bytes. Peak + 10%,
        // rounded to whole GiB, fits the 20 GiB scheduler with room for
        // small compilers instead of forcing a failed-claim recompilation.
        .{ .name = test_owner_names.capi_contract, .gib = 18 },
        // The physical C API partition peaked at 12.92 GB in Linux Debug CI.
        .{ .name = test_owner_names.capi_contract ++ "-local", .gib = 14 },
        // Unstripped native Debug, run 43624778060. These peaks must not
        // be replaced by the stripped CI profile above.
        .{ .name = "public-api-parity", .gib = 23 },
        .{ .name = "public-api-integration", .gib = 22 },
        .{ .name = "data-runtime-tests", .gib = 14 },
        .{ .name = "standalone-runtime-owner-tests", .gib = 16 },
        .{ .name = "data-runtime-implementation-tests", .gib = 18 },
        .{ .name = "antfly-hosted-initial-fk-recovery", .gib = 14 },
        .{ .name = "hosted-public-api", .gib = 14 },
        .{ .name = "sql-tests-local", .gib = 9 },
        // Run 40586926751: native Nix Zig 0.17.0 GNU Debug auth compiler
        // reached 15,804,899,328 bytes. Peak + 10%, rounded to whole GiB.
        .{ .name = "api-auth-tests", .gib = 17 },
    };
    const gib: usize = for (floors) |floor| {
        if (std.mem.eql(u8, name, floor.name)) break floor.gib;
    } else return authored;
    return @max(authored, gib * 1024 * 1024 * 1024);
}

pub const TestPartitionProfile = struct {
    /// Caller verified SDK, backend, dependency optimization and instrumentation.
    native_darwin_cpu_debug: bool = false,
};

/// A consumer's measured floor is not the local partition's authored claim.
/// Qualified physical closures have independent measurements; unqualified
/// profiles retain the existing inherited fallback.
pub fn testPartitionCompileMaxRss(name: []const u8, host: std.Target, target: std.Target, optimize: ?std.lang.Optimize, inherited: usize, profile: TestPartitionProfile) usize {
    // The stripped Zig 0.17.0 Linux arm64 owner run peaked at
    // 9,821,401,088 bytes in the physical mutation tests. Reserve the
    // measured peak plus 20%, rounded up to a whole GiB.
    if (host.os.tag == .linux and host.cpu.arch == .aarch64 and
        target.os.tag == .linux and target.cpu.arch == .aarch64 and target.abi == .gnu and
        optimize == .debug and std.mem.eql(u8, name, "mutation-resource-frame-tests-local"))
        return @max(inherited, 11 * 1024 * 1024 * 1024);

    if (profile.native_darwin_cpu_debug and
        host.os.tag == .macos and host.cpu.arch == .aarch64 and
        target.os.tag == .macos and target.cpu.arch == .aarch64 and optimize == .debug)
    {
        const baseline = std.Target.Cpu.baseline(target.cpu.arch, target.os);
        if (target.cpu.model == baseline.model and target.cpu.features.eql(baseline.features) and
            target.os.version_range.semver.min.order(host.os.version_range.semver.min) == .eq)
        {
            // Two cold --listen compiler-protocol trials, including fresh
            // global caches: 10,826,579,968 and 2,270,003,200 bytes. Retain
            // 10% headroom rounded up to 128 MiB, independently of consumers.
            if (std.mem.eql(u8, name, test_owner_names.root_unit ++ "-local")) return 11_392 * 1024 * 1024;
            if (std.mem.eql(u8, name, "data-runtime-tests-local")) return 2_432 * 1024 * 1024;
            // Cold CAPI-local physical footprint reached 16,587,454,216
            // bytes under compression (RSS was only 4,302,651,392).
            // Apply the same 10% / 128 MiB policy to the larger measure.
            if (std.mem.eql(u8, name, test_owner_names.capi_contract ++ "-local")) return 17 * 1024 * 1024 * 1024;
        }
    }
    return testCompileMaxRss(name, host, target, optimize, inherited);
}

test "native Linux arm64 mutation partition reserves its measured Debug footprint" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .gnu });
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos });
    const musl = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .musl });
    const name = "mutation-resource-frame-tests-local";
    const gib = 1024 * 1024 * 1024;
    const peak: usize = 9_821_401_088;
    const claim = testPartitionCompileMaxRss(name, linux, linux, .debug, 8 * gib, .{});
    try std.testing.expect(claim >= peak + peak / 5);
    try std.testing.expect(claim <= 12 * gib);
    try std.testing.expectEqual(16 * gib, testPartitionCompileMaxRss(name, linux, linux, .debug, 16 * gib, .{}));
    try std.testing.expectEqual(8 * gib, testPartitionCompileMaxRss(name, linux, linux, .fast, 8 * gib, .{}));
    try std.testing.expectEqual(8 * gib, testPartitionCompileMaxRss(name, macos, linux, .debug, 8 * gib, .{}));
    try std.testing.expectEqual(8 * gib, testPartitionCompileMaxRss(name, linux, musl, .debug, 8 * gib, .{}));
    try std.testing.expectEqual(8 * gib, testPartitionCompileMaxRss("mutation-resource-frame-tests", linux, linux, .debug, 8 * gib, .{}));
}

test "native M4 ReleaseFast claims cover the public Metal compiler peaks" {
    const m4 = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos, .cpu_model = .{ .explicit = &std.Target.aarch64.cpu.apple_m4 } });
    const profile: CompileMemoryProfile = .{ .host = m4, .target = m4, .optimize = .fast, .strip = false, .cpu_inference = false };
    var cpu_only = profile;
    cpu_only.cpu_inference = true;
    try std.testing.expectEqual(@as(usize, 4 * 1024 * 1024 * 1024), runtimeCompileMaxRss(.cli, cpu_only));
    const units = [_]RuntimeLibraryUnit{ .cli, .serverless, .distributed };
    const peaks = [_]usize{ 5_142_413_312, 13_228_752_896, 26_296_090_624 };
    for (units, peaks) |unit, peak| {
        const claim = runtimeCompileMaxRss(unit, profile);
        try std.testing.expect(claim >= peak + peak / 10);
        try std.testing.expect(claim <= 28 * 1024 * 1024 * 1024);
    }
}

test "native ARM64 GNU symbol builds cover the CLI peak without losing storage overlap" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .gnu });
    var profile: CompileMemoryProfile = .{ .host = linux, .target = linux, .optimize = .fast, .strip = false, .cpu_inference = false };
    const gib = 1024 * 1024 * 1024;
    const peak = 4_645_871_616;
    const claim = runtimeCompileMaxRss(.cli, profile);
    try std.testing.expect(claim >= peak + peak / 10);
    try std.testing.expect(claim + runtimeCompileMaxRss(.storage_kernel, profile) <= 25 * gib);

    profile.strip = true;
    try std.testing.expectEqual(4 * gib, runtimeCompileMaxRss(.cli, profile));
    profile.strip = false;
    profile.optimize = .debug;
    try std.testing.expectEqual(4 * gib, runtimeCompileMaxRss(.cli, profile));
    profile.optimize = .fast;
    profile.target.abi = .musl;
    try std.testing.expectEqual(4 * gib, runtimeCompileMaxRss(.cli, profile));
    profile.target = linux;
    profile.host = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .gnu });
    try std.testing.expectEqual(4 * gib, runtimeCompileMaxRss(.cli, profile));
}

test "macOS reservations cover reported storage peak and prevent unsafe overlap" {
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos });
    const profile: CompileMemoryProfile = .{ .host = macos, .target = macos, .optimize = .fast, .strip = false, .cpu_inference = true };
    const reported_api_bytes: usize = 19_808_337_920;
    try std.testing.expect(runtimeCompileMaxRss(.api_kernel, profile) >= reported_api_bytes + reported_api_bytes / 4);
    const reported_storage_bytes: usize = 23_000_000_000;
    const storage = runtimeCompileMaxRss(.storage_kernel, profile);
    try std.testing.expect(storage >= reported_storage_bytes + reported_storage_bytes / 4);
    // A 48 GiB developer host with 8 GiB reserved for other work cannot
    // admit storage and inference simultaneously under the revised claims.
    try std.testing.expect(storage + runtimeCompileMaxRss(.inference, profile) > 40 * 1024 * 1024 * 1024);
}

test "macOS default API admission covers the native lake peak within the local compiler budget" {
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos });
    const profile: CompileMemoryProfile = .{ .host = macos, .target = macos, .optimize = .fast, .strip = false, .cpu_inference = true };
    const peak: usize = 27_085_701_120;
    const gib = 1024 * 1024 * 1024;
    const budget = 36 * gib * 4 / 5;
    const claim = runtimeCompileMaxRss(.api_kernel, profile);
    try std.testing.expect(claim >= peak + peak / 10);
    try std.testing.expect(claim <= budget);
    try std.testing.expect(claim + runtimeCompileMaxRss(.distributed, profile) > budget);
}

test "Apple Silicon static Linux compilation fits measured peaks" {
    const host = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos });
    const target = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .musl });
    const profile: CompileMemoryProfile = .{
        .host = host,
        .target = target,
        .optimize = .fast,
        .strip = true,
        .cpu_inference = false,
    };
    const distributed_peak = 14_389_723_136;
    const api_peak = 19_482_738_688;
    try std.testing.expect(runtimeCompileMaxRss(.distributed, profile) >= distributed_peak + distributed_peak / 4);
    try std.testing.expect(runtimeCompileMaxRss(.api_kernel, profile) >= api_peak + api_peak / 4);
}

test "measured release reservations admit storage with inference and preserve unmeasured profiles" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .cpu_model = .baseline, .os_tag = .linux, .abi = .gnu });
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos });
    const measured: CompileMemoryProfile = .{ .host = linux, .target = linux, .optimize = .fast, .strip = true, .cpu_inference = true };
    const budget = 22 * 1024 * 1024 * 1024;
    const hosted_distributed_peak: usize = 15_407_759_360;
    try std.testing.expect(runtimeCompileMaxRss(.distributed, .{
        .host = macos,
        .target = macos,
        .optimize = .safe,
        .strip = false,
        .cpu_inference = true,
    }) >= hosted_distributed_peak + hosted_distributed_peak / 4);
    try std.testing.expect(runtimeCompileMaxRss(.storage_kernel, measured) + runtimeCompileMaxRss(.inference, measured) <= budget);
    var conservative = measured;
    conservative.cpu_inference = false;
    try std.testing.expect(runtimeCompileMaxRss(.storage_kernel, conservative) + runtimeCompileMaxRss(.inference, conservative) > budget);
    // The local-query owner has no qualified reduction yet.
    inline for (.{ RuntimeLibraryUnit.api_kernel, .distributed, .storage_kernel, .enrichment_compute, .serverless, .inference, .cli }) |unit| {
        try std.testing.expect(runtimeCompileMaxRss(unit, measured) < runtimeCompileMaxRss(unit, conservative));
        var profile = measured;
        profile.host = macos;
        try std.testing.expectEqual(runtimeCompileMaxRss(unit, conservative), runtimeCompileMaxRss(unit, profile));
        profile = measured;
        profile.optimize = .small;
        try std.testing.expectEqual(runtimeCompileMaxRss(unit, conservative), runtimeCompileMaxRss(unit, profile));
        profile = measured;
        profile.target.cpu.features.addFeature(@backingInt(std.Target.x86.Feature.avx2));
        try std.testing.expectEqual(runtimeCompileMaxRss(unit, conservative), runtimeCompileMaxRss(unit, profile));
        profile = measured;
        profile.strip = false;
        if (unit == .api_kernel) {
            try std.testing.expectEqual(20 * 1024 * 1024 * 1024, runtimeCompileMaxRss(unit, profile));
        } else {
            try std.testing.expectEqual(runtimeCompileMaxRss(unit, conservative), runtimeCompileMaxRss(unit, profile));
        }
        profile = measured;
        profile.sanitize_thread = true;
        try std.testing.expectEqual(runtimeCompileMaxRss(unit, conservative), runtimeCompileMaxRss(unit, profile));
        inline for (.{
            std.Target.Query{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .gnu },
            std.Target.Query{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .musl },
            std.Target.Query{ .cpu_arch = .aarch64, .os_tag = .macos },
        }) |query| {
            profile = measured;
            profile.target = try std.zig.system.resolveTargetQuery(std.testing.io, query);
            var fallback = profile;
            fallback.cpu_inference = false;
            try std.testing.expectEqual(runtimeCompileMaxRss(unit, fallback), runtimeCompileMaxRss(unit, profile));
        }
    }
}

test "measured ReleaseSafe CPU archives overlap within the E2E runner budget" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .cpu_model = .baseline, .os_tag = .linux, .abi = .gnu });
    const measured: CompileMemoryProfile = .{ .host = linux, .target = linux, .optimize = .safe, .strip = true, .cpu_inference = true };
    const gib = 1024 * 1024 * 1024;
    // Zig's summary rounds MaxRSS. Add a whole GiB to each reported peak
    // before requiring headroom, rather than treating 8G as an exact sample.
    const peak_upper_bounds = [_]usize{ 5, 6, 9, 2, 4, 6, 2 };
    // These measurements predate the independent local-query owner.
    const units = [_]RuntimeLibraryUnit{ .api_kernel, .distributed, .storage_kernel, .enrichment_compute, .serverless, .inference, .cli };
    for (units, peak_upper_bounds) |unit, upper| {
        try std.testing.expect(runtimeCompileMaxRss(unit, measured) > upper * gib);
        var fallback = measured;
        fallback.cpu_inference = false;
        try std.testing.expect(runtimeCompileMaxRss(unit, measured) <= runtimeCompileMaxRss(unit, fallback));
        var unstripped = measured;
        unstripped.strip = false;
        try std.testing.expectEqual(runtimeCompileMaxRss(unit, fallback), runtimeCompileMaxRss(unit, unstripped));
        var sanitized = measured;
        sanitized.sanitize_thread = true;
        try std.testing.expectEqual(runtimeCompileMaxRss(unit, fallback), runtimeCompileMaxRss(unit, sanitized));
    }
    try std.testing.expect(runtimeCompileMaxRss(.storage_kernel, measured) + runtimeCompileMaxRss(.inference, measured) <= 22 * gib);
}

test "opt-in Darwin claims retain margins and reject unmeasured profiles" {
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos, .cpu_model = .baseline });
    const profile: CompileMemoryProfile = .{ .host = macos, .target = macos, .optimize = .fast, .strip = true, .cpu_inference = false, .macos_metal_blas_release = true };
    const gib = 1024 * 1024 * 1024;
    const units = [_]RuntimeLibraryUnit{ .api_kernel, .distributed, .storage_kernel, .enrichment_compute, .serverless, .inference, .cli };
    const rounded_peak_upper_bounds = [_]usize{ 11, 8, 14, 2, 5, 9, 2 };
    for (units, rounded_peak_upper_bounds) |unit, peak| {
        try std.testing.expect(runtimeCompileMaxRss(unit, profile) >= peak * gib + peak * gib / 4);
        var fallback = profile;
        fallback.macos_metal_blas_release = false;
        try std.testing.expect(runtimeCompileMaxRss(unit, profile) < runtimeCompileMaxRss(unit, fallback));
        var unstripped = profile;
        unstripped.strip = false;
        try std.testing.expectEqual(runtimeCompileMaxRss(unit, fallback), runtimeCompileMaxRss(unit, unstripped));
        var sanitized = profile;
        sanitized.sanitize_thread = true;
        try std.testing.expectEqual(runtimeCompileMaxRss(unit, fallback), runtimeCompileMaxRss(unit, sanitized));
        inline for (.{ .debug, .safe, .small }) |mode| {
            var unmeasured = profile;
            unmeasured.optimize = mode;
            try std.testing.expectEqual(runtimeCompileMaxRss(unit, fallback), runtimeCompileMaxRss(unit, unmeasured));
        }
    }
    try std.testing.expect(runtimeCompileMaxRss(.storage_kernel, profile) + runtimeCompileMaxRss(.distributed, profile) <= 28 * gib);
}

test "Linux cross Darwin release claims cover peaks and preserve useful overlap" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .gnu });
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos, .cpu_model = .baseline });
    const profile: CompileMemoryProfile = .{ .host = linux, .target = macos, .optimize = .fast, .strip = true, .cpu_inference = false, .linux_macos_sdk26_release = true };
    const gib = 1024 * 1024 * 1024;
    const upper_bounds = [_]usize{ 15, 9, 10, 2, 5, 2, 3 };
    // These measurements predate the independent local-query owner.
    const units = [_]RuntimeLibraryUnit{ .api_kernel, .distributed, .storage_kernel, .enrichment_compute, .serverless, .inference, .cli };
    for (units, upper_bounds) |unit, upper| {
        const claim = runtimeCompileMaxRss(unit, profile);
        try std.testing.expect(claim >= upper * gib + upper * gib / 10);
        var fallback = profile;
        fallback.linux_macos_sdk26_release = false;
        const conservative = runtimeCompileMaxRss(unit, fallback);
        try std.testing.expect(claim <= conservative);
        inline for (.{ .debug, .safe, .small }) |mode| {
            var unmeasured = profile;
            unmeasured.optimize = mode;
            try std.testing.expectEqual(conservative, runtimeCompileMaxRss(unit, unmeasured));
        }
        var other = profile;
        other.strip = false;
        try std.testing.expectEqual(switch (unit) {
            .api_kernel => 35 * gib,
            .cli => 5 * gib,
            else => conservative,
        }, runtimeCompileMaxRss(unit, other));
        other = profile;
        other.sanitize_thread = true;
        try std.testing.expectEqual(conservative, runtimeCompileMaxRss(unit, other));
        other = profile;
        other.cpu_inference = true;
        try std.testing.expectEqual(conservative, runtimeCompileMaxRss(unit, other));
        other = profile;
        other.host = macos;
        try std.testing.expectEqual(conservative, runtimeCompileMaxRss(unit, other));
        other = profile;
        other.target.cpu.features.removeFeature(@backingInt(std.Target.aarch64.Feature.neon));
        try std.testing.expectEqual(conservative, runtimeCompileMaxRss(unit, other));
    }
    const api = runtimeCompileMaxRss(.api_kernel, profile);
    try std.testing.expect(api + runtimeCompileMaxRss(.storage_kernel, profile) <= 32 * gib);
    try std.testing.expect(api + runtimeCompileMaxRss(.distributed, profile) <= 32 * gib);
}

test "default Linux CPU enrichment fits a three GiB build budget" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .cpu_model = .baseline, .os_tag = .linux, .abi = .gnu });
    const gib = 1024 * 1024 * 1024;
    var profile: CompileMemoryProfile = .{ .host = linux, .target = linux, .optimize = .fast, .strip = true, .cpu_inference = true };
    try std.testing.expectEqual(2 * gib, runtimeCompileMaxRss(.enrichment_compute, profile));
    profile.optimize = .safe;
    try std.testing.expectEqual(3 * gib, runtimeCompileMaxRss(.enrichment_compute, profile));
    profile.sanitize_thread = true;
    try std.testing.expect(runtimeCompileMaxRss(.enrichment_compute, profile) > 3 * gib);
}

test "SDK 27 shared adapter retains peak margin and overlaps the API" {
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .cpu_model = .baseline, .os_tag = .macos });
    var profile: CompileMemoryProfile = .{ .host = macos, .target = macos, .optimize = .fast, .strip = true, .cpu_inference = false, .macos_metal_blas_release = true, .macos_shared_storage_sdk27 = true };
    const gib = 1024 * 1024 * 1024;
    const adapter = runtimeCompileMaxRss(.storage_kernel, profile);
    try std.testing.expect(adapter >= 10 * gib + 10 * gib / 4);
    try std.testing.expect(adapter + runtimeCompileMaxRss(.api_kernel, profile) <= 28 * gib);
    try std.testing.expect(runtimeCompileMaxRss(.cli, profile) >= 3 * gib + 3 * gib / 4);
    profile.sanitize_thread = true;
    try std.testing.expectEqual(28 * gib, runtimeCompileMaxRss(.storage_kernel, profile));
}

test "native Linux LLVM Debug claims cover measured peaks and account for overlap" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .cpu_model = .baseline, .os_tag = .linux, .abi = .gnu });
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos });
    const profile: CompileMemoryProfile = .{ .host = linux, .target = linux, .optimize = .debug, .strip = false, .cpu_inference = true };
    const gib = 1024 * 1024 * 1024;
    const api_peak: usize = 18_744_197_120;
    const api = runtimeCompileMaxRss(.api_kernel, profile);
    try std.testing.expect(api >= api_peak + api_peak / 10);
    try std.testing.expect(runtimeCompileMaxRss(.distributed, profile) >= 9 * gib + 9 * gib / 4);
    try std.testing.expect(runtimeCompileMaxRss(.cli, profile) >= 3 * gib + 3 * gib / 4);
    // The measured API no longer safely overlaps a 3 GiB CLI in 22 GiB.
    // Retain bounded tool overlap in the actual 20 GiB lane, without pretending
    // two large compilations fit by understating either reservation.
    try std.testing.expect(api + runtimeCompileMaxRss(.distributed, profile) > 22 * gib);
    try std.testing.expect(api + runtimeCompileMaxRss(.storage_kernel, profile) > 22 * gib);
    try std.testing.expect(api + 512 * 1024 * 1024 <= 20 * gib);
    try std.testing.expect(api <= api_peak + api_peak / 10 + 128 * 1024 * 1024);
    var fallback = profile;
    fallback.host = macos;
    try std.testing.expectEqual(15 * gib, runtimeCompileMaxRss(.api_kernel, fallback));
    fallback = profile;
    fallback.target = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .musl });
    try std.testing.expectEqual(15 * gib, runtimeCompileMaxRss(.api_kernel, fallback));
    fallback = profile;
    fallback.strip = true;
    try std.testing.expectEqual(15 * gib, runtimeCompileMaxRss(.api_kernel, fallback));
    // Without CPU inference this is the production-archive build, which
    // claims its own measured peak instead of the fallback.
    fallback = profile;
    fallback.cpu_inference = false;
    const archive_peak: usize = 17_568_182_272;
    const archive = runtimeCompileMaxRss(.api_kernel, fallback);
    try std.testing.expect(archive >= archive_peak + archive_peak / 10);
    try std.testing.expect(archive <= archive_peak + archive_peak / 10 + 128 * 1024 * 1024);
    fallback = profile;
    fallback.sanitize_thread = true;
    try std.testing.expectEqual(15 * gib, runtimeCompileMaxRss(.api_kernel, fallback));
    fallback = profile;
    fallback.target.cpu.features.addFeature(@backingInt(std.Target.x86.Feature.avx2));
    try std.testing.expectEqual(15 * gib, runtimeCompileMaxRss(.api_kernel, fallback));
}

test "production x86_64 baseline with cx16 stages unstripped API codegen below 20 GiB" {
    const target = try std.zig.system.resolveTargetQuery(std.testing.io, .{
        .cpu_arch = .x86_64,
        .cpu_model = .baseline,
        .cpu_features_add = std.Target.x86.featureSet(&.{.cx16}),
        .os_tag = .linux,
        .abi = .gnu,
    });
    var profile: CompileMemoryProfile = .{ .host = target, .target = target, .optimize = .debug, .strip = false, .cpu_inference = true };
    const gib = 1024 * 1024 * 1024;
    try std.testing.expect(separateApiCodegen(profile));
    const api = runtimeCompileMaxRss(.api_kernel, profile);
    // Higher of the shared-lake production and default inline-lake CI samples.
    const bitcode_peak: usize = 15_614_926_848;
    const api_peak: usize = 18_935_136_256;
    try std.testing.expect(api_bitcode_max_rss >= bitcode_peak + bitcode_peak / 10);
    try std.testing.expect(api_bitcode_max_rss < api);
    try std.testing.expect(api >= api_peak + api_peak / 10);
    try std.testing.expect(api < 20 * gib);
    const adapter = runtimeCompileMaxRss(.storage_kernel, profile);
    try std.testing.expect(adapter >= 20_000_000_000 + gib);
    try std.testing.expect(adapter < 20 * gib);
    try std.testing.expect(runtimeCompileMaxRss(.distributed, profile) >= 14_297_915_392 + gib);
    var shared = profile;
    shared.linux_cpu_debug_archives = true;
    const shared_api_peak: usize = 17 * gib + 32 * 1024 * 1024; // Upper bound for 17.02 GiB.
    const shared_adapter_peak: usize = 16_293_109_760;
    const shared_api = runtimeCompileMaxRss(.api_kernel, shared);
    const shared_adapter = runtimeCompileMaxRss(.storage_kernel, shared);
    try std.testing.expect(shared_api >= shared_api_peak + shared_api_peak / 10);
    try std.testing.expect(shared_adapter >= shared_adapter_peak + shared_adapter_peak / 10);
    try std.testing.expect(shared_api <= 19 * gib);
    try std.testing.expect(shared_adapter <= 18 * gib);
    shared.strip = true;
    const stripped_adapter = runtimeCompileMaxRss(.storage_kernel, shared);
    const stripped_adapter_peak: usize = 11_592_916_992;
    try std.testing.expect(stripped_adapter >= stripped_adapter_peak + stripped_adapter_peak / 5);
    try std.testing.expect(stripped_adapter < shared_adapter);
    shared.linux_cpu_debug_archives = false;
    try std.testing.expectEqual(20 * gib, runtimeCompileMaxRss(.storage_kernel, shared));
    profile.strip = true;
    try std.testing.expect(!separateApiCodegen(profile));
    profile.strip = false;
    profile.sanitize_thread = true;
    try std.testing.expect(!separateApiCodegen(profile));
    profile.sanitize_thread = false;
    profile.cpu_inference = false;
    try std.testing.expect(!separateApiCodegen(profile));
    profile.cpu_inference = true;
    profile.optimize = .fast;
    try std.testing.expect(!separateApiCodegen(profile));
    profile.optimize = .debug;
    profile.target.cpu.features.addFeature(@backingInt(std.Target.x86.Feature.avx2));
    try std.testing.expectEqual(15 * gib, runtimeCompileMaxRss(.api_kernel, profile));
}

test "native aarch64 Linux Debug API claim covers the measured CUDA build peak" {
    if (!std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0")) return error.SkipZigTest;
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .cpu_model = .baseline, .os_tag = .linux, .abi = .gnu });
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos });
    const profile: CompileMemoryProfile = .{ .host = linux, .target = linux, .optimize = .debug, .strip = false, .cpu_inference = false };
    const peak: usize = 15_747_330_048;
    const claim = runtimeCompileMaxRss(.api_kernel, profile);
    try std.testing.expectEqual(@as(usize, 18 * 1024 * 1024 * 1024), claim);
    try std.testing.expect(claim >= peak + peak / 5);
    var cross = profile;
    cross.host = macos;
    try std.testing.expectEqual(@as(usize, 15 * 1024 * 1024 * 1024), runtimeCompileMaxRss(.api_kernel, cross));
}

test "linked LLVM Debug test reservations cover native peaks without lowering authored claims" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .gnu });
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos });
    const gib = 1024 * 1024 * 1024;
    const names = [_][]const u8{"data-runtime-tests"};
    const peaks = [_]usize{11_133_898_752};
    for (names, peaks) |name, peak| {
        const claim = testCompileMaxRss(name, linux, linux, .debug, 7 * gib);
        try std.testing.expect(claim >= peak + peak / 4);
        try std.testing.expect(claim <= 22 * gib);
        try std.testing.expectEqual(24 * gib, testCompileMaxRss(name, linux, linux, .debug, 24 * gib));
        try std.testing.expectEqual(7 * gib, testCompileMaxRss(name, macos, linux, .debug, 7 * gib));
        try std.testing.expectEqual(7 * gib, testCompileMaxRss(name, linux, macos, .debug, 7 * gib));
        try std.testing.expectEqual(7 * gib, testCompileMaxRss(name, linux, linux, .safe, 7 * gib));
    }
    try std.testing.expectEqual(7 * gib, testCompileMaxRss("unmeasured", linux, linux, .debug, 7 * gib));
}

test "native Linux Debug auth admission covers measured peak and retains small-owner overlap" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .gnu });
    const musl = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .musl });
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos });
    const gib = 1024 * 1024 * 1024;
    const peak: usize = 15_804_899_328;
    const claim = testCompileMaxRss("api-auth-tests", linux, linux, .debug, 7 * gib);
    const required = peak + (peak + 9) / 10;
    try std.testing.expect(claim >= required and claim < required + gib);
    // Auth cannot safely overlap the 12 GiB inference owner under CI's
    // unchanged 20 GiB budget; small compiles still use the remaining space.
    try std.testing.expect(claim + 12 * gib > 20 * gib);
    try std.testing.expect(claim + 3 * gib <= 20 * gib);
    try std.testing.expectEqual(24 * gib, testCompileMaxRss("api-auth-tests", linux, linux, .debug, 24 * gib));
    try std.testing.expectEqual(7 * gib, testCompileMaxRss("api-auth-tests", linux, linux, .safe, 7 * gib));
    try std.testing.expectEqual(7 * gib, testCompileMaxRss("api-auth-tests", linux, musl, .debug, 7 * gib));
    try std.testing.expectEqual(7 * gib, testCompileMaxRss("api-auth-tests", macos, linux, .debug, 7 * gib));
    try std.testing.expectEqual(7 * gib, testCompileMaxRss("api-derived-coverage-tests", linux, linux, .debug, 7 * gib));
}

test "SQL request test compilers reserve native Debug peaks independently" {
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos });
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .gnu });
    for ([_][]const u8{ "operation_sql_requests", "operation_sql_lite" }, [_]u64{ 14_000_000_000, 15_000_000_000 }, [_]u64{ 11_448_709_120, 12_880_146_432 }) |name, mac_peak, linux_peak| {
        try std.testing.expectEqual(reservationForPeak(mac_peak), testCompileMaxRss(name, macos, macos, .debug, 0));
        try std.testing.expectEqual(reservationForPeak(linux_peak), testCompileMaxRss(name, linux, linux, .debug, 0));
        try std.testing.expectEqual(0, testCompileMaxRss(name, macos, linux, .debug, 0));
        try std.testing.expectEqual(0, testCompileMaxRss(name, linux, linux, .fast, 0));
        try std.testing.expectEqual(20_000_000_000, testCompileMaxRss(name, linux, linux, .debug, 20_000_000_000));
    }
}

test "native Darwin Debug test reservations cover measured peaks without unsafe overlap" {
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos });
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .gnu });
    const gib = 1024 * 1024 * 1024;
    const peak: usize = 23_968_071_680;
    const claim = testCompileMaxRss("public-api-parity", macos, macos, .debug, 15 * gib);
    try std.testing.expect(claim >= peak + peak / 4);
    // A 30 GiB local compiler budget cannot overlap this object with another
    // 15 GiB API compile. Smaller work can still use the remaining capacity.
    try std.testing.expect(claim + 15 * gib > 30 * gib);
    try std.testing.expect(claim + 2 * gib <= 30 * gib);
    try std.testing.expectEqual(32 * gib, testCompileMaxRss("public-api-parity", macos, macos, .debug, 32 * gib));
    try std.testing.expectEqual(15 * gib, testCompileMaxRss("public-api-parity", macos, macos, .safe, 15 * gib));
    try std.testing.expectEqual(15 * gib, testCompileMaxRss("public-api-parity", macos, linux, .debug, 15 * gib));
    try std.testing.expectEqual(15 * gib, testCompileMaxRss("public-api-parity", linux, macos, .debug, 15 * gib));
    try std.testing.expectEqual(15_616 * 1024 * 1024, testCompileMaxRss("data-runtime-tests", macos, macos, .debug, 7 * gib));
    try std.testing.expectEqual(7 * gib, testCompileMaxRss("unmeasured", macos, macos, .debug, 7 * gib));
    const identity_peak: usize = 14_373_978_112;
    const identity_claim = testCompileMaxRss("api-docid-tests", macos, macos, .debug, 12 * gib);
    try std.testing.expect(identity_claim >= identity_peak + identity_peak / 4);
    try std.testing.expect(identity_claim + claim > 30 * gib);
    try std.testing.expectEqual(24 * gib, testCompileMaxRss("api-docid-tests", macos, macos, .debug, 24 * gib));
    // The linked split and non-host API fixture exceeded the generic 10 GiB reservation.
    try std.testing.expect(testCompileMaxRss("hosted-public-api", macos, macos, .debug, 0) > 10_869_882_880);
    try std.testing.expect(testCompileMaxRss("hosted-public-api", linux, linux, .debug, 0) > 10_869_882_880);
    try std.testing.expectEqual(12 * gib, testCompileMaxRss("api-docid-tests", macos, macos, .safe, 12 * gib));
    try std.testing.expectEqual(12 * gib, testCompileMaxRss("api-docid-tests", macos, linux, .debug, 12 * gib));
    try std.testing.expectEqual(12 * gib, testCompileMaxRss("api-docid-tests", linux, macos, .debug, 12 * gib));
    try std.testing.expectEqual(7 * gib, testCompileMaxRss("api-docid-tests", linux, linux, .debug, 7 * gib));
    const names = [_][]const u8{ "api-auth-tests", "api-derived-coverage-tests", "raft-unit-tests", "api-table-write-implementation-tests", "secret-backends-tests", "antfly-hosted-truncate-fk-recovery", "data-runtime-implementation-tests", "antfly-hosted-self-fk-recovery", "antfly-hosted-initial-fk-recovery" };
    const peaks = [_]usize{ 13_895_155_712, 18_387_369_984, 14_420_606_976, 13_252_476_928, 15_418_605_568, 12_111_249_408, 18_268_717_056, 11_942_445_056, 11_940_200_448 };
    for (names, peaks) |name, measured| {
        const floor = testCompileMaxRss(name, macos, macos, .debug, 12 * gib);
        // Data implementation and derived coverage have independently measured
        // 10%/128-MiB envelopes. Other owners retain
        // their existing 25% floors and every authored/cross-host assertion.
        const margin = if (std.mem.eql(u8, name, "data-runtime-implementation-tests") or std.mem.eql(u8, name, "api-derived-coverage-tests")) measured / 10 else measured / 4;
        try std.testing.expect(floor >= measured + margin);
        try std.testing.expect(floor + identity_claim > 30 * gib);
        try std.testing.expectEqual(24 * gib, testCompileMaxRss(name, macos, macos, .debug, 24 * gib));
        try std.testing.expectEqual(12 * gib, testCompileMaxRss(name, macos, macos, .safe, 12 * gib));
        try std.testing.expectEqual(12 * gib, testCompileMaxRss(name, macos, linux, .debug, 12 * gib));
        try std.testing.expectEqual(12 * gib, testCompileMaxRss(name, linux, macos, .debug, 12 * gib));
        // Some implementation closures now have independent Linux evidence.
        const linux_floor: usize = if (std.mem.eql(u8, name, "data-runtime-implementation-tests"))
            18 * gib
        else if (std.mem.eql(u8, name, "antfly-hosted-initial-fk-recovery"))
            14 * gib
        else if (std.mem.eql(u8, name, "api-auth-tests"))
            17 * gib
        else if (std.mem.eql(u8, name, "api-table-write-implementation-tests"))
            reservationForPeak(11_897_327_616)
        else
            7 * gib;
        try std.testing.expectEqual(linux_floor, testCompileMaxRss(name, linux, linux, .debug, 7 * gib));
    }
}

test "native ARM64 GNU release reservations cover compiler peaks" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .gnu });
    const profile: CompileMemoryProfile = .{ .host = linux, .target = linux, .optimize = .fast, .strip = true, .cpu_inference = false };
    const peak: usize = 13_106_491_392;
    const measured = runtimeCompileMaxRss(.distributed, profile);
    try std.testing.expect(measured >= peak + peak / 10);
    try std.testing.expect(measured + runtimeCompileMaxRss(.serverless, profile) < 25 * 1024 * 1024 * 1024);
    try std.testing.expectEqual(22 * 1024 * 1024 * 1024, runtimeCompileMaxRss(.api_kernel, profile));
}

test "macOS cross-compiled Linux recovery reservations cover observed compiler peaks" {
    const host = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos });
    const target = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .musl, .cpu_model = .baseline });
    var profile: CompileMemoryProfile = .{ .host = host, .target = target, .optimize = .fast, .strip = true, .cpu_inference = true };
    const peak: usize = 18_141_855_744;
    try std.testing.expect(runtimeCompileMaxRss(.api_kernel, profile) >= peak + peak / 10);
    const distributed_peak: usize = 11_879_612_416;
    try std.testing.expect(runtimeCompileMaxRss(.distributed, profile) >= distributed_peak + distributed_peak / 10);
    profile.strip = false;
    try std.testing.expectEqual(15 * 1024 * 1024 * 1024, runtimeCompileMaxRss(.api_kernel, profile));
}

test "Linux release API reservations cover ARM64 GNU and musl peaks within the release budget" {
    const host = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux });
    const gib = 1024 * 1024 * 1024;
    for ([_]std.Target.Abi{ .gnu, .musl }) |abi| {
        const target = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = abi });
        const profile: CompileMemoryProfile = .{ .host = host, .target = target, .optimize = .fast, .strip = true, .cpu_inference = abi == .musl };
        const claim = runtimeCompileMaxRss(.api_kernel, profile);
        const peak: usize = if (abi == .gnu) 14_346_383_360 else 13_929_717_760;
        try std.testing.expectEqual(15 * gib, claim);
        try std.testing.expect(claim >= peak + peak / 10);
        try std.testing.expect(claim + runtimeCompileMaxRss(.enrichment_compute, profile) <= 20 * gib);
        var unmeasured = profile;
        unmeasured.optimize = .debug;
        try std.testing.expectEqual(15 * gib, runtimeCompileMaxRss(.api_kernel, unmeasured));
        unmeasured = profile;
        unmeasured.strip = false;
        try std.testing.expectEqual(15 * gib, runtimeCompileMaxRss(.api_kernel, unmeasured));
        unmeasured = profile;
        unmeasured.sanitize_thread = true;
        try std.testing.expectEqual(15 * gib, runtimeCompileMaxRss(.api_kernel, unmeasured));
        try std.testing.expectEqual(20 * gib, runtimeCompileMaxRss(.storage_kernel, profile));
    }
}

test "native Linux implementation reservations retain useful overlap within CI admission" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .gnu });
    const gib: usize = 1024 * 1024 * 1024;
    const measurements = [_]struct { name: []const u8, peak: usize }{
        .{ .name = "standalone-runtime-owner-tests", .peak = 15_286_923_264 },
        .{ .name = "data-runtime-implementation-tests", .peak = 17_153_777_664 },
        .{ .name = "antfly-hosted-initial-fk-recovery", .peak = 13_219_102_720 },
        .{ .name = "sql-tests-local", .peak = 8_168_538_112 },
    };
    for (measurements) |sample| {
        const claim = testCompileMaxRss(sample.name, linux, linux, .debug, 0);
        try std.testing.expect(claim >= sample.peak + sample.peak / 10);
        // Every measured root can overlap a 2 GiB compiler within the actual
        // main unit runner's 20 GiB aggregate budget. Smaller roots can also
        // overlap ordinary 7 GiB tests instead of serializing the whole gate.
        try std.testing.expect(claim + 2 * gib <= 20 * gib);
        try std.testing.expectEqual(24 * gib, testCompileMaxRss(sample.name, linux, linux, .debug, 24 * gib));
        try std.testing.expectEqual(7 * gib, testCompileMaxRss(sample.name, linux, linux, .fast, 7 * gib));
    }
    try std.testing.expect(testCompileMaxRss("sql-tests-local", linux, linux, .debug, 0) + 7 * gib <= 20 * gib);
    try std.testing.expect(testCompileMaxRss("antfly-hosted-initial-fk-recovery", linux, linux, .debug, 0) + 6 * gib <= 20 * gib);
}

test "expanded Darwin Debug claims cover complete peaks with bounded headroom" {
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .cpu_model = .baseline, .os_tag = .macos });
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .gnu });
    const gib = 1024 * 1024 * 1024;
    const quantum = 128 * 1024 * 1024;
    for ([_]struct { name: []const u8, peak: usize, margin_percent: usize = 10 }{
        .{ .name = test_owner_names.root_unit, .peak = 17_932_107_776 },
        .{ .name = test_owner_names.api_storage_authority, .peak = 14_983_462_912, .margin_percent = 20 },
        .{ .name = test_owner_names.capi_contract, .peak = 19_145_900_032 },
        .{ .name = "api-docid-tests", .peak = 20_845_002_752 },
        .{ .name = "data-runtime-tests", .peak = 14_813_134_848 },
        .{ .name = "data-runtime-implementation-tests", .peak = 20_858_257_408 },
    }) |sample| {
        const claim = testCompileMaxRss(sample.name, macos, macos, .debug, 0);
        const required = sample.peak + @divCeil(sample.peak * sample.margin_percent, 100);
        try std.testing.expect(claim >= required and claim < required + quantum);
        try std.testing.expectEqual(@as(usize, 0), claim % quantum);
        try std.testing.expectEqual(24 * gib, testCompileMaxRss(sample.name, macos, macos, .debug, 24 * gib));
        try std.testing.expectEqual(7 * gib, testCompileMaxRss(sample.name, macos, macos, .safe, 7 * gib));
        try std.testing.expectEqual(7 * gib, testCompileMaxRss(sample.name, linux, macos, .debug, 7 * gib));
        try std.testing.expectEqual(7 * gib, testCompileMaxRss(sample.name, macos, linux, .debug, 7 * gib));
    }
    const budget = 36 * gib * 4 / 5;
    try std.testing.expect(testCompileMaxRss("api-docid-tests", macos, macos, .debug, 0) + 7 * gib <= budget);
    try std.testing.expectEqual(7 * gib, testCompileMaxRss("api-docid-tests", linux, linux, .debug, 7 * gib));
    try std.testing.expect(testCompileMaxRss("root-unit-tests", macos, macos, .debug, 0) + 10 * gib <= budget);
    // The expanded data graph can still overlap a seven-GiB owner. Its
    // measured footprint no longer permits the old nine-GiB pairing.
    try std.testing.expect(testCompileMaxRss("data-runtime-implementation-tests", macos, macos, .debug, 0) + 7 * gib <= budget);
    try std.testing.expect(testCompileMaxRss("data-runtime-implementation-tests", macos, macos, .debug, 0) + 9 * gib > budget);
    // These newly measured consumers must serialize on a 36 GiB host.
    try std.testing.expect(testCompileMaxRss(test_owner_names.capi_contract, macos, macos, .debug, 0) + testCompileMaxRss(test_owner_names.api_storage_authority, macos, macos, .debug, 0) > budget);
}

test "qualified local claims are independent of consumers and preserve three compiler overlap" {
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .cpu_model = .baseline, .os_tag = .macos });
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .gnu });
    const gib = 1024 * 1024 * 1024;
    const quantum = 128 * 1024 * 1024;
    const profile: TestPartitionProfile = .{ .native_darwin_cpu_debug = true };
    for ([_]struct { name: []const u8, peak: usize }{
        .{ .name = "root-unit-tests-local", .peak = 10_826_579_968 },
        .{ .name = "data-runtime-tests-local", .peak = 2_270_003_200 },
        .{ .name = test_owner_names.capi_contract ++ "-local", .peak = 16_587_454_216 },
    }) |sample| {
        const claim = testPartitionCompileMaxRss(sample.name, macos, macos, .debug, 20 * gib, profile);
        const required = sample.peak + (sample.peak + 9) / 10;
        try std.testing.expect(claim >= required and claim < required + quantum);
        try std.testing.expectEqual(claim, testPartitionCompileMaxRss(sample.name, macos, macos, .debug, 28 * gib, profile));
        try std.testing.expectEqual(20 * gib, testPartitionCompileMaxRss(sample.name, macos, macos, .debug, 20 * gib, .{}));
        try std.testing.expectEqual(20 * gib, testPartitionCompileMaxRss(sample.name, macos, macos, .safe, 20 * gib, profile));
        try std.testing.expectEqual(20 * gib, testPartitionCompileMaxRss(sample.name, linux, macos, .debug, 20 * gib, profile));
        try std.testing.expectEqual(20 * gib, testPartitionCompileMaxRss(sample.name, macos, linux, .debug, 20 * gib, profile));
        var other_cpu = macos;
        other_cpu.cpu.features.addFeature(@backingInt(std.Target.aarch64.Feature.sve));
        try std.testing.expectEqual(20 * gib, testPartitionCompileMaxRss(sample.name, macos, other_cpu, .debug, 20 * gib, profile));
        var other_os = macos;
        other_os.os.version_range.semver.min.major += 1;
        try std.testing.expectEqual(20 * gib, testPartitionCompileMaxRss(sample.name, macos, other_os, .debug, 20 * gib, profile));
    }
    try std.testing.expectEqual(20 * gib, testPartitionCompileMaxRss("unmeasured-local", macos, macos, .debug, 20 * gib, profile));
    const consumer = testCompileMaxRss("data-runtime-tests", macos, macos, .debug, 13 * gib);
    const root_local = testPartitionCompileMaxRss("root-unit-tests-local", macos, macos, .debug, 24 * gib, profile);
    const data_local = testPartitionCompileMaxRss("data-runtime-tests-local", macos, macos, .debug, consumer, profile);
    // 28.75 GiB fits this host's 28.8 GiB compiler budget. Rounding each
    // claim to a whole GiB, or inheriting the consumer claim, prevents it.
    try std.testing.expect(consumer + root_local + data_local <= 36 * gib * 4 / 5);
}

test "native Linux CAPI test reservation covers the measured compiler without consuming the whole budget" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .gnu });
    const peak: usize = 17_141_358_592;
    const claim = testCompileMaxRss(test_owner_names.capi_contract, linux, linux, .debug, 7 * 1024 * 1024 * 1024);
    try std.testing.expect(claim >= peak + peak / 10);
    try std.testing.expect(claim + 2 * 1024 * 1024 * 1024 <= 20 * 1024 * 1024 * 1024);
    try std.testing.expectEqual(@as(usize, 7 * 1024 * 1024 * 1024), testCompileMaxRss(test_owner_names.capi_contract, linux, linux, .fast, 7 * 1024 * 1024 * 1024));
}

test "native Linux LLVM fast API covers measured peak and preserves overlap" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .cpu_model = .baseline, .os_tag = .linux, .abi = .gnu });
    const gib = 1024 * 1024 * 1024;
    var profile: CompileMemoryProfile = .{ .host = linux, .target = linux, .optimize = .fast, .strip = true, .cpu_inference = true };
    const peak: usize = 12_886_036_480;
    const claim = runtimeCompileMaxRss(.api_kernel, profile);
    try std.testing.expectEqual(14 * gib, claim);
    try std.testing.expect(claim >= peak + peak / 10);
    // The measured API no longer overlaps storage in a 20 GiB lane; the
    // scheduler serializes them rather than understating either claim.
    try std.testing.expect(claim + runtimeCompileMaxRss(.storage_kernel, profile) > 20 * gib);
    try std.testing.expect(claim + runtimeCompileMaxRss(.cli, profile) <= 20 * gib);
    try std.testing.expect(runtimeCompileMaxRss(.cli, profile) >= 2_149_195_776 + 2_149_195_776 / 10);
    const distributed_peak: usize = 6_841_577_472;
    try std.testing.expect(runtimeCompileMaxRss(.distributed, profile) >= distributed_peak + distributed_peak / 4);
    profile.optimize = .safe;
    try std.testing.expectEqual(7 * gib, runtimeCompileMaxRss(.api_kernel, profile));
    profile.optimize = .fast;
    profile.strip = false;
    try std.testing.expect(runtimeCompileMaxRss(.api_kernel, profile) > claim);
    profile.strip = true;
    profile.sanitize_thread = true;
    try std.testing.expect(runtimeCompileMaxRss(.api_kernel, profile) > claim);
}

test "native Linux ARM64 CPU Debug API claim covers its measured peak" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .cpu_model = .baseline, .os_tag = .linux, .abi = .gnu });
    const profile: CompileMemoryProfile = .{ .host = linux, .target = linux, .optimize = .debug, .strip = false, .cpu_inference = true };
    const gib = 1024 * 1024 * 1024;
    const peak: usize = 15_947_554_816;
    const api = runtimeCompileMaxRss(.api_kernel, profile);
    try std.testing.expect(api >= peak + peak / 4);
    try std.testing.expect(api + runtimeCompileMaxRss(.distributed, profile) <= 32 * gib);
    try std.testing.expect(api + runtimeCompileMaxRss(.storage_kernel, profile) > 32 * gib);
    for (0..7) |i| {
        var fallback = profile;
        switch (i) {
            0 => fallback.strip = true,
            1 => fallback.cpu_inference = false,
            2 => fallback.sanitize_thread = true,
            3 => fallback.optimize = .fast,
            4 => fallback.host.cpu.arch = .x86_64,
            5 => fallback.target.abi = .musl,
            6 => fallback.target.cpu.features.removeFeature(@backingInt(std.Target.aarch64.Feature.neon)),
            else => unreachable,
        }
        // Other native GNU Debug profiles retain main's measured CUDA
        // reservation; this CPU qualification must not lower that floor.
        const expected_gib: usize = switch (i) {
            0, 1, 2, 6 => 18,
            3 => 36, // Native GNU fast with symbols.
            else => 15,
        };
        try std.testing.expectEqual(expected_gib * gib, runtimeCompileMaxRss(.api_kernel, fallback));
    }
}

test "public API test claims distinguish measured symbol profiles and retain small-owner overlap" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .gnu });
    const macos = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .os_tag = .macos });
    const gib = 1024 * 1024 * 1024;
    const names = [_][]const u8{ "public-api-parity", "public-api-integration" };
    const production = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .gnu, .cpu_features_add = std.Target.x86.featureSet(&.{.cx16}) });
    const stripped_peaks = [_]usize{ 11_473_981_440, 11_961_499_648 };
    const unstripped_peaks = [_]usize{ 21_511_946_240, 21_357_522_944 };
    for (names, stripped_peaks, unstripped_peaks) |name, stripped_peak, unstripped_peak| {
        const stripped = linkedTestCompileMaxRss(name, linux, linux, .debug, true, 0);
        try std.testing.expectEqual(stripped, linkedTestCompileMaxRss(name, linux, production, .debug, true, 0));
        const unstripped = linkedTestCompileMaxRss(name, linux, linux, .debug, false, 0);
        const required = stripped_peak + (stripped_peak + 9) / 10;
        try std.testing.expect(stripped >= required and stripped < required + gib);
        try std.testing.expect(unstripped >= unstripped_peak + (unstripped_peak + 9) / 10);
        try std.testing.expect(stripped + 7 * gib <= 20 * gib);
        try std.testing.expect(linkedTestCompileMaxRss(name, macos, macos, .debug, false, 0) >=
            testCompileMaxRss(name, macos, macos, .debug, 15 * gib));
        try std.testing.expectEqual(24 * gib, linkedTestCompileMaxRss(name, linux, linux, .debug, true, 24 * gib));
        try std.testing.expectEqual(15 * gib, linkedTestCompileMaxRss(name, macos, linux, .debug, true, 0));
        try std.testing.expectEqual(15 * gib, linkedTestCompileMaxRss(name, linux, linux, .safe, true, 0));
    }
}
