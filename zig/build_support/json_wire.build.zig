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

const Sample = enum { flat, client, server, mixed, populated };
const Reader = enum { standard, indexed, descriptor, handler, check };

// There is one generator in the standalone probe, so no module registry is needed.
fn createDecisionApi(b: *std.Build, root: std.Build.LazyPath, generator: *std.Build.Module) *std.Build.Module {
    const module = b.createModule(.{ .root_source_file = root });
    module.addImport("antfly_generating_openapi", generator);
    return module;
}

pub fn build(b: *std.Build) void {
    // This build root has no package dependencies. The probes consume only
    // committed sources and the reference files staged by measure_json_wire.
    const workspace = b.path("..");
    const optimize = b.standardOptimizeOption(.{});
    const tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = workspace.path(b, "lib/json/src/mod.zig"),
            .target = b.graph.host,
            .optimize = optimize,
        }),
    });
    const test_step = b.step("test", "Check JSON, stable sorting and pointer maps on the benchmark host");
    test_step.dependOn(&b.addRunArtifact(tests).step);
    const stable = b.createModule(.{
        .root_source_file = workspace.path(b, "pkg/antfly-embedded/src/common/stable_sort.zig"),
        .target = b.graph.host,
        .optimize = optimize,
    });
    test_step.dependOn(&b.addRunArtifact(b.addTest(.{ .root_module = stable })).step);
    const pointer_map = b.createModule(.{
        .root_source_file = workspace.path(b, "pkg/antfly-embedded/src/common/string_pointer_map.zig"),
        .target = b.graph.host,
        .optimize = optimize,
    });
    test_step.dependOn(&b.addRunArtifact(b.addTest(.{ .root_module = pointer_map })).step);
    const constant_map = b.createModule(.{
        .root_source_file = workspace.path(b, "pkg/antfly-embedded/src/sql/constant_map.zig"),
        .target = b.graph.host,
        .optimize = optimize,
    });
    test_step.dependOn(&b.addRunArtifact(b.addTest(.{ .root_module = constant_map })).step);
    inline for (.{ "pkg/antfly-embedded/src/common/full_text_projection.zig", "lib/httpx/src/tls_prefix_root.zig" }) |path| {
        const unit = b.createModule(.{ .root_source_file = workspace.path(b, path), .target = b.graph.host, .optimize = optimize });
        const check = b.addTest(.{ .root_module = unit, .filters = &.{ "full text projection", "HTTP ALPN" } });
        test_step.dependOn(&b.addRunArtifact(check).step);
    }
    const baseline = b.option(bool, "baseline", "Use reference types and std.json parsing") orelse false;
    const existing = b.option(bool, "existing", "Use reference antfly-json instead of std.json") orelse false;
    const components = b.option(bool, "components", "Isolate SIMD indexing and typed decoding") orelse false;
    const corpus = b.option(bool, "corpus", "Measure generated OpenAI object writers") orelse false;
    const write = b.option(bool, "write", "Measure serialization") orelse false;
    const strip = b.option(bool, "strip", "Strip executable") orelse true;
    const internal = b.option(bool, "internal", "Compare internal JSON payloads with std.json") orelse false;
    const reader = b.option(Reader, "reader", "Compare generated record readers");
    const root = b.createModule(.{
        .root_source_file = workspace.path(b, if (internal) "lib/json/bench/internal.zig" else if (reader != null) "lib/json/bench/records.zig" else "lib/json/bench/wire.zig"),
        .target = b.graph.host,
        .optimize = optimize,
        .strip = strip,
    });
    const opts = b.addOptions();
    opts.addOption(u64, "revision", b.option(u64, "revision", "Force an options module edit") orelse 0);
    opts.addOption(bool, "baseline", baseline and !existing);
    opts.addOption(bool, "write", write);
    opts.addOption(bool, "corpus", corpus);
    opts.addOption(bool, "components", components);
    opts.addOption(bool, "collections", b.option(bool, "collections", "Compare generated collection readers") orelse false);
    opts.addOption(bool, "structures", b.option(bool, "structures", "Measure metadata maps and stable sorts") orelse false);
    const cache_wire = b.option(bool, "cache-wire", "Compare borrowed cache maps and replication envelope writers") orelse false;
    opts.addOption(bool, "cache_wire", cache_wire);
    if (cache_wire) {
        root.addImport("pointer_map", pointer_map);
        root.addImport("constant_map", constant_map);
    }
    root.addOptions("options", opts);
    root.addImport("stable", stable);
    if (internal) {
        root.addImport("json", b.createModule(.{ .root_source_file = workspace.path(b, "lib/json/src/mod.zig") }));
    } else if (reader) |variant| {
        opts.addOption(Reader, "reader", variant);
        opts.addOption(bool, "responses", b.option(bool, "responses", "Use the small client response corpus") orelse false);
        const sample = b.option(Sample, "sample", "Generated API corpus") orelse .flat;
        opts.addOption(Sample, "sample", sample);
        const source = workspace.path(b, b.option([]const u8, "reader-source", "Reference reader and generated modules") orelse ".");
        const probe = b.createModule(.{ .root_source_file = source.path(b, "lib/json/src/wire_probe.zig") });
        const httpx = b.createModule(.{ .root_source_file = workspace.path(b, "lib/httpx/src/httpx.zig") });
        root.addImport("httpx", httpx);
        const api = @import("openapi.zig").createCommittedModules(b, .{
            .create_decision_api = createDecisionApi,
            .root = source.path(b, "pkg/antfly-embedded/src/openapi/generated"),
            .client_root = source.path(b, "pkg/antfly-client/src/openapi/generated"),
            .server_root = source.path(b, "pkg/antfly-server-api/src/openapi/generated"),
            .target = b.graph.host,
            .optimize = optimize,
            .httpx = httpx,
            .json = probe,
        });
        root.addImport("antfly-json", probe);
        root.addImport("client", api.client);
        root.addImport("server", api.public_server);
        if (variant == .check and sample == .server) root.addImport("metadata", api.metadata);
    } else {
        if (!components) root.addImport("json", b.createModule(.{ .root_source_file = workspace.path(b, if (baseline and existing) ".zig-cache/json-wire-reference/src/mod.zig" else "lib/json/src/mod.zig") }));
        root.addImport("api", b.createModule(.{ .root_source_file = workspace.path(b, if (baseline) ".zig-cache/json-wire-reference/types.zig" else "pkg/antfly-server-api/src/openapi/generated/antfly_admin_openapi/types.zig") }));
        if (corpus) root.addImport("corpus", b.createModule(.{ .root_source_file = workspace.path(b, if (baseline) ".zig-cache/json-wire-reference/openai/types.zig" else "pkg/antfly-embedded/src/openapi/generated/openai_api/types.zig") }));
        if (components) root.addImport("probe", b.createModule(.{ .root_source_file = workspace.path(b, if (baseline) ".zig-cache/json-wire-reference/src/wire_probe.zig" else "lib/json/src/wire_probe.zig") }));
    }
    const exe = b.addExecutable(.{ .name = "json-wire", .root_module = root });
    b.installArtifact(exe);
}
