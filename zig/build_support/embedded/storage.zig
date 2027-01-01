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
pub fn makeRootBuildOptions(
    b: *std.Build,
    storage_sim_soak: bool,
    with_tla: bool,
    link_libc: bool,
    standalone_runtime_focused_test: bool,
    linked_storage: bool,
) *std.Build.Step.Options {
    const options = b.addOptions();
    options.addOption(bool, "storage_sim_soak", storage_sim_soak);
    options.addOption(bool, "with_tla", with_tla);
    options.addOption(bool, "link_libc", link_libc);
    options.addOption(bool, "standalone_runtime_focused_test", standalone_runtime_focused_test);
    options.addOption(bool, "bench_minimal_deps", false);
    options.addOption(bool, "linked_storage", linked_storage);
    return options;
}

/// Share the linked runtime capability across server, storage and Lite consumers.
pub fn createBuildCapabilities(b: *std.Build, local_inference_runtime: bool) *std.Build.Module {
    const options = b.addOptions();
    options.addOption(bool, "local_inference_runtime", local_inference_runtime);
    return options.createModule();
}

fn addMacosSdkPaths(b: *std.Build, module: *std.Build.Module, target: std.Build.ResolvedTarget) void {
    @import("antfly_platform").addMacosSdkPaths(b, module, target);
}

pub fn makeStorageModule(
    b: *std.Build,
    root_path: []const u8,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    build_options: *std.Build.Step.Options,
    platform_mod: *std.Build.Module,
    hash_mod: *std.Build.Module,
) *std.Build.Module {
    const mod = b.createModule(.{
        .root_source_file = b.path(root_path),
        .target = target,
        .optimize = optimize,
    });
    @import("source_owner.zig").attach(mod);
    mod.addImport("antfly_source_root", mod);
    mod.addOptions("build_options", build_options);
    mod.addImport("antfly_platform", platform_mod);
    mod.addImport("antfly_hash", hash_mod);
    mod.link_libc = true;
    addMacosSdkPaths(b, mod, target);
    return mod;
}
