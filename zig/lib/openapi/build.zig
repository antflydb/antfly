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
pub const addGeneratedDirectory = @import("build_support.zig").addGeneratedDirectory;

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const exe = addCompiler(b, b.path("."), target, optimize);
    b.installArtifact(exe);

    const run_exe = b.addRunArtifact(exe);
    run_exe.step.dependOn(b.getInstallStep());
    run_exe.addPassthruArgs();
    const run_step = b.step("run", "Run the openapi-zig code generator");
    run_step.dependOn(&run_exe.step);

    // Tests
    const tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/openapi.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    const run_tests = b.addRunArtifact(tests);
    const test_step = b.step("test", "Run unit tests");
    test_step.dependOn(&run_tests.step);

    // Compile and execute freshly generated multi-status response parsers.
    // A small owned response fixture exercises the real client wrapper without
    // a network listener or a dependency on the application's HTTP runtime.
    const generate_fixture = b.addRunArtifact(exe);
    generate_fixture.addArg("--spec");
    generate_fixture.addFileArg2(b.path("test/fixtures/multi-success.json"), .{ .make_absolute = true });
    generate_fixture.addArg("--output");
    const fixture = generate_fixture.addOutputDirectoryArg2("multi-success", .{ .make_absolute = true });
    generate_fixture.addArgs(&.{ "--package", "multi_success", "--generate", "types,client,server" });
    const http_fixture = b.createModule(.{
        .root_source_file = b.path("test/multi_success_httpx.zig"),
        .target = target,
        .optimize = optimize,
    });
    http_fixture.addAnonymousImport("encoding", .{ .root_source_file = b.path("../httpx/src/util/encoding.zig") });
    const generated_client = b.createModule(.{
        .root_source_file = fixture.path(b, "client.zig"),
        .target = target,
        .optimize = optimize,
    });
    generated_client.addImport("httpx", http_fixture);
    const response_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/multi_success_runtime.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    response_tests.root_module.addImport("client", generated_client);
    response_tests.root_module.addImport("httpx", http_fixture);
    const run_response_tests = b.addRunArtifact(response_tests);
    test_step.dependOn(&run_response_tests.step);

    const httpx = b.createModule(.{
        .root_source_file = b.path("../httpx/src/httpx.zig"),
        .target = target,
        .optimize = optimize,
    });
    httpx.addAnonymousImport("antfly-json", .{ .root_source_file = b.path("../json/src/mod.zig") });
    const generated_server = b.createModule(.{
        .root_source_file = fixture.path(b, "server.zig"),
        .target = target,
        .optimize = optimize,
    });
    generated_server.addImport("httpx", httpx);
    const router_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/server_runtime.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    router_tests.root_module.addImport("server", generated_server);
    router_tests.root_module.addImport("httpx", httpx);
    test_step.dependOn(&b.addRunArtifact(router_tests).step);

    // Required camelCase/hyphenated properties must keep their JSON names even
    // when no optional/null field would otherwise require custom JSON methods.
    const wire_fixture = b.addRunArtifact(exe);
    wire_fixture.addArg("--spec");
    wire_fixture.addFileArg2(b.path("test/fixtures/required-wire-names.json"), .{ .make_absolute = true });
    wire_fixture.addArg("--output");
    const wire_directory = wire_fixture.addOutputDirectoryArg2("wire-names", .{ .make_absolute = true });
    wire_fixture.addArgs(&.{ "--package", "wire_names", "--generate", "types" });
    const wire_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/required_wire_names_runtime.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    wire_tests.root_module.addImport("wire_types", b.createModule(.{
        .root_source_file = wire_directory.path(b, "types.zig"),
        .target = target,
        .optimize = optimize,
    }));
    test_step.dependOn(&b.addRunArtifact(wire_tests).step);

    // E2E test for modular code generation
    const e2e_modular = b.addSystemCommand(&.{"bash"});
    e2e_modular.addFileArg2(b.path("test/e2e_modular.sh"), .{ .make_absolute = true });
    e2e_modular.step.dependOn(b.getInstallStep());
    const e2e_step = b.step("e2e", "Run end-to-end tests");
    e2e_step.dependOn(&e2e_modular.step);
    e2e_step.dependOn(&run_tests.step);
}

/// Construct the generator with paths and dependencies resolved by its caller.
pub fn addCompiler(
    b: *std.Build,
    root: std.Build.LazyPath,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
) *std.Build.Step.Compile {
    // Main library module
    const openapi_mod = b.createModule(.{
        .root_source_file = root.path(b, "src/openapi.zig"),
        .target = target,
        .optimize = optimize,
    });

    // CLI executable
    const exe = b.addExecutable(.{
        .name = "openapi-zig",
        .root_module = b.createModule(.{
            .root_source_file = root.path(b, "src/main.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    exe.root_module.addImport("openapi", openapi_mod);
    return exe;
}

// ─── Build helper for consumers ──────────────────────────────────────────────
//
// Usage in consumer build.zig:
//
//   const openapi_dep = b.dependency("openapi_zig", .{});
//
//   // Generate types-only module from a library spec:
//   const schema_mod = openapi_dep.builder.addOpenApiModule(b, .{
//       .spec = b.path("lib/schema/openapi.json"),
//       .package_name = "schema",
//       .generate = .{ .types = true },
//   });
//
//   // Generate types+server from the main API spec with import mappings:
//   const api_mod = openapi_dep.builder.addOpenApiModule(b, .{
//       .spec = b.path("src/api.json"),
//       .package_name = "api",
//       .generate = .{ .types = true, .server = true },
//       .import_mappings = &.{
//           .{ "schema.json", "schema" },
//           .{ "embeddings.json", "embeddings" },
//       },
//   });
//   api_mod.addImport("schema", schema_mod);
//   api_mod.addImport("embeddings", embeddings_mod);
//   api_mod.addImport("httpx", httpx_mod);
//
//   // Application-specific x-zig-type values are mapped and wired explicitly:
//   const raw_api_mod = openapi_dep.builder.addOpenApiModule(b, .{
//       .spec = b.path("src/raw-api.json"),
//       .package_name = "raw_api",
//       .zig_type_mappings = &.{.{ "raw_json_object", "@import(\"json-runtime\").RawObject" }},
//       .module_imports = &.{.{ .name = "json-runtime", .module = json_runtime_mod }},
//   });

pub const ModuleImport = struct {
    name: []const u8,
    module: *std.Build.Module,
};

pub const OpenApiModuleOptions = struct {
    spec: std.Build.LazyPath,
    package_name: []const u8 = "api",
    external_types_module: ?[]const u8 = null,
    generate: struct {
        types: bool = true,
        client: bool = false,
        server: bool = false,
    } = .{},
    import_mappings: []const struct { []const u8, []const u8 } = &.{},
    zig_type_mappings: []const struct { []const u8, []const u8 } = &.{},
    module_imports: []const ModuleImport = &.{},
};

/// Create a Zig module from an OpenAPI spec using the openapi-zig code generator.
///
/// This runs the openapi-zig CLI as a build step, captures the generated output
/// directory, and creates a module rooted at the generated root.zig.
///
/// The caller is responsible for httpx, external type modules referenced via
/// import_mappings, and runtime modules referenced by zig_type_mappings.
pub fn addOpenApiModule(dep: *std.Build.Dependency, b: *std.Build, opts: OpenApiModuleOptions) *std.Build.Module {
    const codegen = b.addRunArtifact(dep.artifact("openapi-zig"));

    codegen.addArgs(&.{"--spec"});
    codegen.addFileArg2(opts.spec, .{ .make_absolute = true });
    codegen.addArgs(&.{ "--package", opts.package_name });
    if (opts.external_types_module) |module_name|
        codegen.addArgs(&.{ "--external-types-module", module_name });

    // Build --generate flag
    var gen_parts = std.ArrayListUnmanaged(u8).empty;
    var need_comma = false;
    if (opts.generate.types) {
        gen_parts.appendSlice(b.allocator, "types") catch @panic("OOM");
        need_comma = true;
    }
    if (opts.generate.client) {
        if (need_comma) gen_parts.append(b.allocator, ',') catch @panic("OOM");
        gen_parts.appendSlice(b.allocator, "client") catch @panic("OOM");
        need_comma = true;
    }
    if (opts.generate.server) {
        if (need_comma) gen_parts.append(b.allocator, ',') catch @panic("OOM");
        gen_parts.appendSlice(b.allocator, "server") catch @panic("OOM");
    }
    if (gen_parts.items.len > 0) {
        codegen.addArgs(&.{ "--generate", gen_parts.items });
    }

    // Add import mappings
    for (opts.import_mappings) |mapping| {
        const arg = std.fmt.allocPrint(b.allocator, "{s}={s}", .{ mapping[0], mapping[1] }) catch @panic("OOM");
        codegen.addArgs(&.{ "--import-mapping", arg });
    }
    for (opts.zig_type_mappings) |mapping| {
        const arg = std.fmt.allocPrint(b.allocator, "{s}={s}", .{ mapping[0], mapping[1] }) catch @panic("OOM");
        codegen.addArgs(&.{ "--zig-type-mapping", arg });
    }

    codegen.addArgs(&.{"--output"});
    const gen_dir = codegen.addOutputDirectoryArg2(opts.package_name, .{ .make_absolute = true });

    const module = b.addModule(opts.package_name, .{
        .root_source_file = gen_dir.path(b, "root.zig"),
    });
    for (opts.module_imports) |module_import|
        module.addImport(module_import.name, module_import.module);
    return module;
}
