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
pub const runtime = @import("pkg/antfly/build/runtime_memory.zig");
pub const embedded = @import("build_support/embedded/shared_library.zig");

const gib = 1024 * 1024 * 1024;
const release_budget = 36 * gib;

test "native ARM64 GNU server symbol build fits the release budget without overlapping large compilers" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .cpu_model = .baseline, .os_tag = .linux, .abi = .gnu });
    const profile: runtime.CompileMemoryProfile = .{ .host = linux, .target = linux, .optimize = .fast, .strip = false, .cpu_inference = false };
    const api = runtime.runtimeCompileMaxRss(.api_kernel, profile);
    const distributed = runtime.runtimeCompileMaxRss(.distributed, profile);
    const serverless = runtime.runtimeCompileMaxRss(.serverless, profile);
    const storage = embedded.nativeStorageCompileMaxRss(linux, linux, .fast, false, 16 * gib);
    const inference = embedded.nativeInferenceCompileMaxRss(linux, linux, .{ .optimize = .fast, .inference_optimize = .fast, .strip = false }, 12 * gib);
    // Exact peaks from run 51164809789, attempt 2.
    try std.testing.expect(api >= 34_633_441_280 * 11 / 10);
    try std.testing.expect(storage >= 32_262_537_216 * 11 / 10);
    try std.testing.expect(inference >= 23_401_312_256 * 11 / 10);
    try std.testing.expect(distributed >= 18_105_298_944 * 11 / 10);
    try std.testing.expect(serverless >= 11_042_729_984 * 11 / 10);
    try std.testing.expect(@max(api, storage, inference, distributed, serverless) <= release_budget);
    try std.testing.expect(@min(api, storage) + @min(inference, distributed) > release_budget);
    try std.testing.expect(inference + distributed > release_budget);
    try std.testing.expect(distributed + serverless + runtime.runtimeCompileMaxRss(.cli, profile) <= release_budget);
    try std.testing.expectEqual(20 * gib, embedded.nativeStorageCompileMaxRss(linux, linux, .fast, true, 16 * gib));
    try std.testing.expectEqual(16 * gib, embedded.nativeInferenceCompileMaxRss(linux, linux, .{ .optimize = .fast, .inference_optimize = .fast, .strip = true }, 12 * gib));
    try std.testing.expectEqual(40 * gib, embedded.nativeStorageCompileMaxRss(linux, linux, .fast, false, 40 * gib));
    try std.testing.expectEqual(40 * gib, embedded.nativeInferenceCompileMaxRss(linux, linux, .{ .optimize = .fast, .inference_optimize = .fast, .strip = false }, 40 * gib));
}

test "Linux to Darwin server symbol build covers measured peaks within the release runner budget" {
    const host = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .gnu });
    const target = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .cpu_model = .baseline, .os_tag = .macos });
    const profile: runtime.CompileMemoryProfile = .{ .host = host, .target = target, .optimize = .fast, .strip = false, .cpu_inference = false };
    const api = runtime.runtimeCompileMaxRss(.api_kernel, profile);
    const storage = embedded.nativeStorageCompileMaxRss(host, target, .fast, false, 24 * gib);
    const cli = runtime.runtimeCompileMaxRss(.cli, profile);
    try std.testing.expect(api >= 34_062_696_448 * 11 / 10);
    try std.testing.expect(storage >= 32_173_969_408 * 11 / 10);
    try std.testing.expect(cli >= 4_358_946_816 * 11 / 10);
    try std.testing.expect(@max(api, storage) <= release_budget);
    try std.testing.expect(@min(api, storage) + cli > release_budget);
    try std.testing.expectEqual(16 * gib, embedded.nativeStorageCompileMaxRss(host, target, .fast, true, 16 * gib));
    try std.testing.expectEqual(24 * gib, embedded.nativeStorageCompileMaxRss(target, target, .fast, false, 24 * gib));
}

test "native Linux x86_64 symbol build covers observed peaks and preserves overlap" {
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .cpu_model = .baseline, .os_tag = .linux, .abi = .gnu });
    const profile: runtime.CompileMemoryProfile = .{ .host = linux, .target = linux, .optimize = .fast, .strip = false, .cpu_inference = true };
    const api = runtime.runtimeCompileMaxRss(.api_kernel, profile);
    const storage = embedded.nativeStorageCompileMaxRss(linux, linux, .fast, false, 16 * gib);
    const inference = embedded.nativeInferenceCompileMaxRss(linux, linux, .{ .optimize = .fast, .inference_optimize = .fast, .strip = false }, 12 * gib);
    // RC.2 run 51164809789. Reserve at least 10% above each actual peak.
    try std.testing.expect(api >= 19_511_058_432 * 11 / 10);
    try std.testing.expect(storage >= 18_458_963_968 * 11 / 10);
    try std.testing.expect(inference >= 12_960_313_344 * 11 / 10);
    try std.testing.expect(@max(api, storage, inference) + runtime.runtimeCompileMaxRss(.distributed, profile) <= 32 * gib);
    try std.testing.expect(api + storage > release_budget);
    try std.testing.expectEqual(16 * gib, embedded.nativeStorageCompileMaxRss(linux, linux, .fast, true, 16 * gib));
    try std.testing.expectEqual(12 * gib, embedded.nativeInferenceCompileMaxRss(linux, linux, .{ .optimize = .fast, .inference_optimize = .fast, .strip = true }, 12 * gib));
}

test {
    _ = runtime;
    _ = embedded;
    _ = @import("lib/platform/strip.zig");
}

const Remote = @import("build_support/compile_memory.zig").StrippedRemote;

test "stripped remote reservations require matching native profiles" {
    if (!std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0")) return error.SkipZigTest;
    const mac = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .cpu_model = .baseline, .os_tag = .macos });
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .cpu_model = .baseline, .os_tag = .linux, .abi = .gnu });
    var target = linux;
    target.cpu.features.addFeature(@backingInt(std.Target.x86.Feature.cx16));
    try std.testing.expect(Remote.select(mac, mac, .debug, true, false, false) == .darwin_debug);
    try std.testing.expect(Remote.select(mac, mac, .fast, true, false, false) == .darwin_fast);
    try std.testing.expect(Remote.select(linux, target, .debug, true, false, false) == .linux_debug);
    try std.testing.expect(Remote.select(linux, target, .fast, true, false, false) == .linux_fast);
    inline for (.{ .debug, .fast }) |mode| {
        try std.testing.expect(Remote.select(linux, target, mode, false, false, false) == null);
        try std.testing.expect(Remote.select(mac, mac, mode, true, true, false) == null);
        try std.testing.expect(Remote.select(linux, target, mode, true, false, true) == null);
        try std.testing.expect(Remote.select(mac, target, mode, true, false, false) == null);
    }
    try std.testing.expect(Remote.select(mac, mac, .safe, true, false, false) == null);
    target.abi = .musl;
    try std.testing.expect(Remote.select(linux, target, .debug, true, false, false) == null);
    target.abi = .gnu;
    target.cpu.features.addFeature(@backingInt(std.Target.x86.Feature.avx2));
    try std.testing.expect(Remote.select(linux, target, .debug, true, false, false) == null);
}

fn expectReservation(profile: Remote, name: []const u8, mode: std.lang.Optimize, peak: u64) !void {
    const claim = profile.reservation(name, mode) orelse return error.MissingReservation;
    try std.testing.expectEqual(0, claim % 256);
    try std.testing.expect(claim * 5 >= peak * 6);
    try std.testing.expect((claim - 256) * 5 < peak * 6);
}

test "stripped server compilers reserve twenty percent rounded to scheduler units" {
    try expectReservation(.darwin_debug, "antfly-runtime-api_kernel", .debug, 11_895_603_200);
    try expectReservation(.darwin_debug, "antfly-runtime-serverless", .debug, 4_777_213_952);
    try expectReservation(.darwin_debug, "antfly-runtime-distributed", .debug, 8_763_883_520);
    try expectReservation(.darwin_debug, "antfly-storage-kernel", .debug, 11_249_745_920);
    try expectReservation(.darwin_debug, "antfly-runtime-api_kernel-bc", .debug, 6_318_620_672);
    try expectReservation(.darwin_debug, "antfly-storage-kernel-bc", .debug, 6_684_786_688);
    try expectReservation(.darwin_debug, "antfly-runtime-api_kernel-codegen", .debug, 8_252_112_896);
    try expectReservation(.darwin_debug, "antfly-storage-kernel-codegen", .debug, 8_414_674_944);
    try std.testing.expectEqual(@as(u64, 10_219_413_504), Remote.linux_debug.compilerReservation("antfly-runtime-api_kernel-bc", .debug, true).?);
    try std.testing.expectEqual(@as(u64, 10_836_792_320), Remote.linux_debug.compilerReservation("antfly-storage-kernel-bc", .debug, true).?);
    try std.testing.expect(Remote.darwin_debug.compilerReservation("antfly-runtime-api_kernel-bc", .debug, true).? > Remote.darwin_debug.reservation("antfly-runtime-api_kernel-bc", .debug).?);
    try std.testing.expect(Remote.darwin_fast.reservation("antfly-runtime-api_kernel-bc", .fast) == null);
    try expectReservation(.darwin_debug, "antfly-storage-engine", .debug, 11_000_000_000);
    try expectReservation(.darwin_debug, "antfly-unicode-slug-tables", .debug, 117_000_000);
    try expectReservation(.darwin_fast, "antfly-unicode-slug-tables", .fast, 115_000_000);
    try expectReservation(.darwin_debug, "antfly-runtime-tables", .debug, 231_000_000);
    try expectReservation(.darwin_fast, "antfly-runtime-tables", .fast, 242_000_000);
    try expectReservation(.darwin_debug, "antfly-debug-entry", .debug, 442_000_000);
    try expectReservation(.darwin_debug, "antfly-native-executable-runtime", .fast, 228_212_736);
    try expectReservation(.darwin_fast, "antfly-runtime-api_kernel", .fast, 25_219_956_736);
    try expectReservation(.darwin_fast, "antfly-storage-engine", .fast, 22_377_906_176);
    try expectReservation(.darwin_fast, "antfly-runtime-distributed", .fast, 19_417_579_520);
    try expectReservation(.darwin_fast, "antfly-runtime-serverless", .fast, 7_719_124_992);
    try expectReservation(.darwin_fast, "antfly-storage-kernel", .fast, 23_827_415_040);
    try expectReservation(.darwin_fast, "antfly-server-entry", .fast, 471_000_000);
    try expectReservation(.darwin_fast, "antfly-native-executable-runtime", .fast, 228_212_736);
    try expectReservation(.darwin_fast, "antfly-runtime-local_query", .fast, 145_000_000);
    try expectReservation(.darwin_fast, "antfly", .fast, 1_871_790_080);
    try expectReservation(.linux_debug, "antfly-runtime-api_kernel-bc", .debug, 6_038_634_496);
    try expectReservation(.linux_debug, "antfly-storage-kernel-bc", .debug, 7_393_394_688);
    try expectReservation(.linux_debug, "antfly-runtime-api_kernel-codegen", .debug, 7_474_970_624);
    try expectReservation(.linux_debug, "antfly-storage-kernel-codegen", .debug, 7_994_195_968);
    try expectReservation(.linux_debug, "antfly-runtime-local_query", .debug, 187_000_000);
    try expectReservation(.linux_debug, "antfly-runtime-cli", .debug, 3_000_000_000);
    try expectReservation(.linux_debug, "antfly-storage-kernel", .debug, 13_000_000_000);
    try expectReservation(.linux_fast, "antfly-storage-engine", .fast, 8_000_000_000);
    try expectReservation(.linux_fast, "antfly-pdf-font-assets", .fast, 157_000_000);
    try expectReservation(.linux_fast, "antfly-storage-ordinals", .fast, 138_000_000);
    try expectReservation(.linux_fast, "antfly-build-info", .fast, 123_000_000);
    try expectReservation(.linux_fast, "antfly-runtime-enrichment_compute", .fast, 707_000_000);
    try expectReservation(.linux_fast, "antfly-runtime-api_kernel", .fast, 11_310_477_312);
    try expectReservation(.linux_fast, "antfly-storage-kernel", .fast, 11_237_855_232);
    try expectReservation(.linux_fast, "antfly-runtime-serverless", .fast, 4_531_306_496);
    try expectReservation(.linux_fast, "antfly-unicode-slug-tables", .fast, 132_000_000);
    try expectReservation(.linux_fast, "antfly-runtime-tables", .fast, 224_000_000);
    try expectReservation(.linux_debug, "antfly-unicode-slug-tables", .debug, 133_000_000);
    try expectReservation(.linux_debug, "antfly-runtime-tables", .debug, 226_000_000);
    try expectReservation(.linux_debug, "antfly-storage-ordinals", .debug, 161_000_000);
    try expectReservation(.linux_debug, "antfly-pdf-font-assets", .debug, 183_000_000);
    try expectReservation(.linux_fast, "antfly-runtime-distributed", .fast, 8_901_222_400);
    try std.testing.expect(Remote.linux_fast.reservation("antfly-runtime-cli", .fast) == null);
    try std.testing.expect(Remote.darwin_debug.reservation("antfly-runtime-cli", .fast) == null);
    try std.testing.expect(Remote.darwin_debug.reservation("antfly-inference-core", .debug) == null);
}

test "native SQL compiler keeps twenty percent over cold peaks in each stripped profile" {
    try expectReservation(.darwin_debug, "antfly-sql-compiler", .debug, 1_146_028_032);
    try expectReservation(.linux_debug, "antfly-sql-compiler", .debug, 1_239_732_224);
    try expectReservation(.darwin_fast, "antfly-sql-compiler", .fast, 1_162_100_736);
    try std.testing.expect(Remote.linux_fast.reservation("antfly-sql-compiler", .fast) == null);
    try std.testing.expect(Remote.linux_fast.reservation("antfly-sql-compiler", .debug) == null);
}

test "operation coordinators have independent reservations in all stripped profiles" {
    for ([_]struct { profile: Remote, mode: std.lang.Optimize, restore: u64, backup: u64, query: u64 }{
        .{ .profile = .darwin_debug, .mode = .debug, .restore = 100, .backup = 102, .query = 100 },
        .{ .profile = .linux_debug, .mode = .debug, .restore = 125, .backup = 124, .query = 125 },
        .{ .profile = .darwin_fast, .mode = .fast, .restore = 111, .backup = 109, .query = 109 },
        .{ .profile = .linux_fast, .mode = .fast, .restore = 134, .backup = 132, .query = 133 },
    }) |case| {
        try expectReservation(case.profile, "antfly-restore-coordinator", case.mode, case.restore * 1_000_000);
        try expectReservation(case.profile, "antfly-backup-coordinator", case.mode, case.backup * 1_000_000);
        try expectReservation(case.profile, "antfly-query-coordinator", case.mode, case.query * 1_000_000);
    }
}

test "stripped Linux Fast can pair serverless with either large compiler under 20 GiB" {
    const profile = Remote.linux_fast;
    const api = profile.reservation("antfly-runtime-api_kernel", .fast).?;
    const storage = profile.reservation("antfly-storage-kernel", .fast).?;
    const serverless = profile.reservation("antfly-runtime-serverless", .fast).?;
    try std.testing.expect(@max(api, storage) + serverless <= 20 * gib);
    try std.testing.expect(api + storage > 20 * gib);
}
