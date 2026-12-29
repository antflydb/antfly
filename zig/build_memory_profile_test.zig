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

test "stripped native Apple Silicon remote Debug permits two large server compilers" {
    if (!std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0")) return error.SkipZigTest;
    const policy = @import("build_support/compile_memory.zig").StrippedRemoteDebug;
    const mac = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .cpu_model = .baseline, .os_tag = .macos });
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .aarch64, .cpu_model = .baseline, .os_tag = .linux });
    const measured = policy.matches(mac, mac, .debug, true, false, false);
    try std.testing.expect(measured);
    try std.testing.expect(!policy.matches(mac, mac, .debug, false, false, false));
    try std.testing.expect(!policy.matches(mac, mac, .debug, true, true, false));
    try std.testing.expect(!policy.matches(mac, mac, .debug, true, false, true));
    try std.testing.expect(!policy.matches(mac, mac, .fast, true, false, false));
    try std.testing.expect(!policy.matches(mac, linux, .debug, true, false, false));
    try std.testing.expect(!policy.matches(linux, mac, .debug, true, false, false));
    var profile: runtime.CompileMemoryProfile = .{ .host = mac, .target = mac, .optimize = .debug, .strip = true, .cpu_inference = true, .stripped_remote_debug = measured };
    const api = runtime.runtimeCompileMaxRss(.api_kernel, profile);
    try std.testing.expectEqual(14 * gib, api);
    try std.testing.expectEqual(api, runtime.runtimeCompileMaxRss(.storage_kernel, profile));
    try std.testing.expect(api + policy.storage <= 36 * gib * 8 / 10);
    try std.testing.expectEqual(11 * gib, runtime.runtimeCompileMaxRss(.distributed, profile));
    try std.testing.expectEqual(7 * gib, runtime.runtimeCompileMaxRss(.serverless, profile));
    profile.stripped_remote_debug = false;
    try std.testing.expectEqual(28 * gib, runtime.runtimeCompileMaxRss(.api_kernel, profile));
}

test "stripped GNU Linux remote Debug covers CI peaks and admits both storage compilers in 28 GiB" {
    if (!std.mem.eql(u8, @import("builtin").zig_version_string, "0.17.0")) return error.SkipZigTest;
    const policy = @import("build_support/compile_memory.zig").StrippedRemoteDebug;
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{
        .cpu_arch = .x86_64,
        .cpu_model = .baseline,
        .os_tag = .linux,
        .abi = .gnu,
    });
    var target = linux;
    target.cpu.features.addFeature(@backingInt(std.Target.x86.Feature.cx16));
    const measured = policy.matches(linux, target, .debug, true, false, false);
    try std.testing.expect(measured);
    try std.testing.expect(!policy.matches(linux, target, .fast, true, false, false));
    try std.testing.expect(!policy.matches(linux, target, .debug, false, false, false));
    try std.testing.expect(!policy.matches(linux, target, .debug, true, true, false));
    try std.testing.expect(!policy.matches(linux, target, .debug, true, false, true));
    const profile: runtime.CompileMemoryProfile = .{ .host = linux, .target = target, .optimize = .debug, .strip = true, .cpu_inference = true, .stripped_remote_debug = measured };
    // MaxRSS is truncated to decimal GB. Use the next GB as an upper bound.
    const adapter = runtime.runtimeCompileMaxRss(.storage_kernel, profile);
    try std.testing.expect(adapter >= 13_000_000_000 * 11 / 10);
    try std.testing.expect(policy.storage >= 13_000_000_000 * 11 / 10);
    try std.testing.expect(adapter + policy.storage <= 28 * gib);
    try std.testing.expect(runtime.runtimeCompileMaxRss(.api_kernel, profile) >= 15_000_000_000 * 11 / 10);
    try std.testing.expect(runtime.runtimeCompileMaxRss(.distributed, profile) >= 10_000_000_000 * 11 / 10);
    try std.testing.expect(runtime.runtimeCompileMaxRss(.serverless, profile) >= 6_000_000_000 * 11 / 10);
    target.abi = .musl;
    try std.testing.expect(!policy.matches(linux, target, .debug, true, false, false));
    target.abi = .gnu;
    target.cpu.features.addFeature(@backingInt(std.Target.x86.Feature.avx2));
    try std.testing.expect(!policy.matches(linux, target, .debug, true, false, false));
}
