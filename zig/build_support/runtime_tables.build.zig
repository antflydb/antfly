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

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const mode = b.standardOptimizeOption(.{});
    const functions = b.option(bool, "functions", "Measure shared native functions instead of tables") orelse false;
    const codec = b.option(bool, "aacplus", "Measure the shared AAC enhancement decoder") orelse false;
    const mp3 = b.option(bool, "mp3", "Measure shared MP3 synthesis") orelse false;
    const sql = b.option(bool, "sql", "Compare SQL rules and shared function metadata") orelse false;
    if ((functions and codec) or (mp3 and (functions or codec)) or (sql and (functions or codec or mp3))) @panic("choose one runtime probe");
    const source = if (sql)
        "../pkg/antfly-embedded/src/sql_metadata_probe.zig"
    else if (mp3)
        "../lib/runtime_mp3_probe.zig"
    else if (codec)
        "../lib/runtime_aacplus_probe.zig"
    else if (functions)
        "../pkg/antfly-embedded/src/runtime_functions_probe.zig"
    else
        "../lib/runtime_tables_probe.zig";
    const tls = b.createModule(.{ .root_source_file = b.path("../lib/httpx/src/tls_prefix_root.zig") });
    const shared = b.option(bool, "shared", "Link one copy of the generated tables") orelse true;
    const root = b.createModule(.{ .root_source_file = b.path("../lib/runtime_tables_bench.zig"), .target = target, .optimize = mode, .strip = true });
    // The x86_64 self-hosted linker keeps a symbol table even with strip enabled.
    const llvm: ?bool = if (target.result.os.tag == .linux) true else null;
    const exe = b.addExecutable(.{ .name = "table-probe", .root_module = root, .use_llvm = llvm, .use_lld = llvm });
    const grapheme = b.createModule(.{ .root_source_file = b.path("../lib/tokenizer/src/grapheme.zig") });
    const archives = b.step("archives", "Install the static libraries for cost comparisons");
    inline for (0..5) |id| {
        const options = b.addOptions();
        options.addOption(usize, "id", id);
        options.addOption(bool, "shared", shared);
        const unit = b.createModule(.{ .root_source_file = b.path(source), .target = target, .optimize = mode, .pic = true, .strip = true });
        unit.addOptions("options", options);
        if (functions) unit.addImport("tls_prefix", tls) else if (!codec and !mp3 and !sql) unit.addImport("antfly_grapheme", grapheme);
        const library = b.addLibrary(.{ .name = b.fmt("table-user-{d}", .{id}), .linkage = .static, .use_llvm = llvm, .root_module = unit });
        root.linkLibrary(library);
        archives.dependOn(&b.addInstallArtifact(library, .{}).step);
    }
    if (shared and !functions and !codec and !mp3 and !sql) {
        const owner = b.createModule(.{ .root_source_file = b.path("../lib/runtime_tables_owner.zig"), .target = target, .optimize = mode, .pic = true, .strip = true });
        const library = b.addLibrary(.{ .name = "table-owner", .linkage = .static, .use_llvm = llvm, .root_module = owner });
        root.linkLibrary(library);
        archives.dependOn(&b.addInstallArtifact(library, .{}).step);
    }
    b.installArtifact(exe);
}
