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

pub const runtime = @import("pkg/antfly/build/runtime_memory.zig");
pub const embedded = @import("build_support/embedded/shared_library.zig");

const std = @import("std");

test "native Linux x86_64 symbol build covers observed peaks and preserves overlap" {
    const runtime_memory = @import("pkg/antfly/build/runtime_memory.zig");
    const providers = @import("build_support/embedded/shared_library.zig");
    const linux = try std.zig.system.resolveTargetQuery(std.testing.io, .{ .cpu_arch = .x86_64, .cpu_model = .baseline, .os_tag = .linux, .abi = .gnu });
    const gib = 1024 * 1024 * 1024;
    const profile: runtime_memory.CompileMemoryProfile = .{ .host = linux, .target = linux, .optimize = .fast, .strip = false, .cpu_inference = true };
    const api = runtime_memory.runtimeCompileMaxRss(.api_kernel, profile);
    const storage = providers.nativeStorageCompileMaxRss(linux, linux, .fast, false, 16 * gib);
    const inference = providers.nativeInferenceCompileMaxRss(linux, linux, .{ .optimize = .fast, .inference_optimize = .fast, .strip = false }, 12 * gib);
    // RC.2 run 51164809789. Reserve at least 10% above each actual peak.
    try std.testing.expect(api >= 19_511_058_432 * 11 / 10);
    try std.testing.expect(storage >= 18_458_963_968 * 11 / 10);
    try std.testing.expect(inference >= 12_960_313_344 * 11 / 10);
    try std.testing.expect(@max(api, storage, inference) + runtime_memory.runtimeCompileMaxRss(.distributed, profile) <= 32 * gib);
    try std.testing.expect(api + storage > 32 * gib);
    try std.testing.expectEqual(16 * gib, providers.nativeStorageCompileMaxRss(linux, linux, .fast, true, 16 * gib));
    try std.testing.expectEqual(12 * gib, providers.nativeInferenceCompileMaxRss(linux, linux, .{ .optimize = .fast, .inference_optimize = .fast, .strip = true }, 12 * gib));
}

test {
    _ = runtime;
    _ = embedded;
    _ = @import("lib/platform/strip.zig");
}
